//! Card A-7d-C: pass 1 of an open and the truncation, on crafted WALs. The
//! crash runs over the real writer are in `recover_crash.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod recover_support;

use nucleus_store::StoreError;
use nucleus_store::meta::Meta;
use nucleus_store::poison::Sqlstate;
use nucleus_store::recover::scan::{Cause, Pass1, pass1};
use nucleus_store::recover::truncate::WriterStart;
use nucleus_store::wal::Op;
use nucleus_store::wal::append::{Appender, Resume};
use recover_support::{
    Disk, FILE, KEY, Kept, Kind, Put, Rng, S, Stream, dir, filler, meta0, reseal, seg,
};

const NO_LIMIT: u64 = u64::MAX;

/// Meta `ckpt_id` at `T` = `t`, with its replay start at record `from` and its
/// flip behind record `upto - 1`.
fn meta_at(s: &Stream, ckpt_id: u64, boot_id: u32, t: u64, from: usize, upto: usize) -> Meta {
    let mut m = meta0();
    m.ckpt_id = ckpt_id;
    m.epoch = ckpt_id as u32;
    m.boot_id = boot_id;
    m.t = t;
    if from > 0 {
        let before = s.puts[from - 1];
        m.wal_start_lsn = before.next;
        m.wal_start_prev = before.lsn;
        m.wal_start_prev_crc = before.crc;
    }
    m.wal_ckpt_end = s.puts[..upto].last().map_or(0, |p| p.end);
    let hi = s.puts[..upto].iter().filter_map(|p| p.ts).max();
    m.ts_ckpt_hi = hi.unwrap_or(0).max(t);
    m
}

/// The facts of the records below `cut`, from what the test wrote.
fn judge(p: &Pass1, puts: &[Put], cut: u64) {
    let m = &p.meta;
    let kept: Vec<&Put> = puts
        .iter()
        .filter(|r| r.lsn >= m.wal_start_lsn && r.lsn < cut)
        .collect();
    assert_eq!(p.end, cut, "the end");
    assert_eq!(p.records, kept.len() as u64, "how many records");
    let last = kept.last().map(|r| (r.lsn, r.crc, r.boot));
    assert_eq!(
        p.last.map(|l| (l.lsn, l.crc, l.boot)),
        last,
        "the last record"
    );
    assert_eq!(p.newest_boot, last.map(|l| l.2), "the newest boot");
    let markers: Vec<_> = kept
        .iter()
        .filter(|r| r.kind == Kind::Marker && r.ts.unwrap() > m.t)
        .map(|r| ((r.boot, r.n), r.ts.unwrap()))
        .collect();
    let mut found: Vec<_> = p.markers.iter().map(|(k, v)| (*k, *v)).collect();
    found.sort_by_key(|(_, ts)| *ts);
    assert_eq!(found, markers, "the markers above T");
    let largest = kept.iter().filter_map(|r| r.ts).max();
    assert_eq!(p.largest_ts, largest, "the largest ts");
    assert_eq!(p.frontier(), largest.unwrap_or(0).max(m.t));
    let head = last.map_or((m.wal_start_prev, m.wal_start_prev_crc), |l| (l.0, l.1));
    assert_eq!(p.chain_head(), head, "the chain head");
}

/// Pass 1 finds exactly `causes`, keeps what is below `cut`, refuses a
/// read-write open with `class`, and leaves the disk as it was.
fn refused(disk: &Disk, m: &Meta, puts: &[Put], cut: u64, causes: &[Cause], class: Sqlstate) {
    let (before, acts) = (disk.snapshot(), disk.acts());
    let p = pass1(disk, m, &[], NO_LIMIT).unwrap();
    assert_eq!(p.causes(), causes);
    judge(&p, puts, cut);
    assert!(!p.proves(m), "damage proves nothing");
    let e = p.whole().unwrap_err();
    assert_eq!(e.sqlstate(), class, "{e}");
    if class == Sqlstate::DataCorrupted {
        for c in causes {
            assert!(e.to_string().contains(&c.to_string()), "{e}: lacks {c}");
        }
    }
    assert_eq!(disk.snapshot(), before, "a refusal wrote");
    assert_eq!(disk.acts(), acts, "a refusal wrote");
}

/// The one cause is a loss behind `cut`, which a record above it proves.
fn lost(disk: &Disk, m: &Meta, puts: &[Put], cut: u64) {
    let p = pass1(disk, m, &[], NO_LIMIT).unwrap();
    let [Cause::Lost { end, witness }] = p.causes() else {
        panic!("{}", p.report());
    };
    assert_eq!((*end, witness.boot), (cut, 1));
    assert!(puts.iter().any(|r| r.lsn == witness.lsn));
    assert!(witness.lsn >= witness.stamped && witness.stamped > cut);
    corrupt(disk, m, puts, cut, p.causes());
}

fn corrupt(disk: &Disk, m: &Meta, puts: &[Put], cut: u64, causes: &[Cause]) {
    refused(disk, m, puts, cut, causes, Sqlstate::DataCorrupted);
}

/// A pass 1 without a cause, which ends behind every record.
fn whole(s: &Stream, m: &Meta) -> Pass1 {
    let acts = s.disk.acts();
    let p = pass1(&s.disk, m, &[], NO_LIMIT).unwrap();
    assert_eq!(p.causes(), []);
    judge(&p, &s.puts, s.puts.last().map_or(0, |r| r.next));
    assert!(p.whole().is_ok());
    assert_eq!(s.disk.acts(), acts, "pass 1 wrote");
    p
}

/// `n` commits of `len` bytes, with ts 1 to `n`.
fn commits(n: u64, len: usize) -> Stream {
    let mut s = Stream::new();
    for ts in 1..=n {
        s.commit(1, ts, len);
    }
    s
}

const fn create(tree_id: u64) -> Op<'static> {
    Op::CreateTree { tree_id, kind: 1 }
}

const fn drop_at(w: u64) -> Op<'static> {
    Op::DropTree { tree_id: 9, w }
}

const fn needs(ckpt_id: u64) -> Op<'static> {
    Op::RequireCkpt { ckpt_id }
}

fn flip_byte(disk: &Disk, lsn: u64) {
    disk.forge(&seg(lsn - lsn % S), |b| b[(lsn % S) as usize] ^= 0x40);
}

#[test]
fn the_facts_of_a_whole_wal() {
    let empty = Stream::new();
    empty.disk.plant(&seg(0), vec![0; S as usize]);
    let p = whole(&empty, &meta0());
    assert_eq!((p.records, p.frontier(), p.charged), (0, 0, 0));

    let mut s = Stream::new();
    s.commit_of(1, 1, &[create(11)]);
    s.chunk(1, 1, 0, &[create(12), filler(100, 0)]);
    s.chunk(1, 2, 0, &[needs(99), create(13), drop_at(50)]); // never committed
    s.commit(1, 2, 200);
    s.marker(1, 1, 3, 1); // at T
    s.chunk(1, 3, 0, &[create(14)]);
    s.commit_of(2, 4, &[needs(5), create(15), drop_at(3)]);
    s.chunk(2, 3, 0, &[drop_at(4), filler(200, 0)]); // the same n, another boot
    s.chunk(1 << 20, 3, 0, &[]);
    s.commit(1 << 20, 5, 256);
    let end = s.puts.len();
    // The walk accepts no older boot, so the last markers are of the newest.
    s.marker(1 << 20, 3, 7, 1);
    let m = meta_at(&s, 5, 1, 3, 0, end);
    let p = whole(&s, &m);
    assert_eq!(p.creates, [15], "of what pass 2 applies alone");
    assert!(p.markers.contains_key(&(1 << 20, 3)) && p.markers.len() == 1);
    // From a later start: the pair is the meta's, and nothing below it counts.
    for from in 1..s.puts.len() {
        whole(&s, &meta_at(&s, 5, 1, 3, from, end));
    }
}

#[test]
fn a_missing_start_segment() {
    let s = commits(20, 200);
    for from in [0, 7] {
        let t = s.puts[..from]
            .iter()
            .filter_map(|r| r.ts)
            .max()
            .unwrap_or(0);
        let m = meta_at(&s, 1, 1, t, from, from);
        let disk = s.disk.restart();
        disk.lose(&seg(m.wal_start_lsn - m.wal_start_lsn % S));
        corrupt(
            &disk,
            &m,
            &s.puts,
            m.wal_start_lsn,
            &[Cause::StartSegmentMissing],
        );
    }
}

/// Row A-6b-F1: the read cut in the four places a read can fail.
#[test]
fn the_read_cut() {
    let s = commits(20, 200);
    let hops = |r: &Put| r.kind == Kind::SegmentEnd;
    let hop = s.puts.iter().position(hops).unwrap();
    let after = s.puts[hop].next;
    let m = meta_at(&s, 1, 1, 0, 0, 0);
    let mid = s.puts[hop + 2];
    for (op, path, from, cut) in [
        ("open", seg(0), 0, 0),
        ("open", seg(after), 0, after),
        ("read_at", seg(after), 0, after),
        // The header of a record, and its body.
        ("read_at", seg(after), mid.lsn % S + 56, mid.lsn),
        ("read_at", seg(after), mid.lsn % S + 57, mid.lsn),
        ("read_at", seg(0), s.puts[hop].lsn % S, s.puts[hop].lsn),
    ] {
        let disk = s.disk.restart();
        disk.spoil(op, &path, from);
        let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
        let [Cause::ReadError { at, error }] = p.causes() else {
            panic!("{:?}", p.causes());
        };
        assert_eq!((*at, error.to_string().is_empty()), (cut, false));
        refused(&disk, &m, &s.puts, cut, p.causes(), Sqlstate::IoError);
        // The next open reads: nothing happened.
        let again = pass1(&disk.restart(), &m, &[], NO_LIMIT).unwrap();
        assert!(again.whole().is_ok());
        // Below the flip the salvage is short as well; the class stays 58030.
        let low = meta_at(&s, 1, 1, 0, 0, s.puts.len());
        let p = pass1(&disk, &low, &[], NO_LIMIT).unwrap();
        assert_eq!(p.causes().len(), 2);
        assert_eq!(p.causes()[1], Cause::WalLoss);
        refused(&disk, &low, &s.puts, cut, p.causes(), Sqlstate::IoError);
    }
}

/// Records `over..` of `s` written again over the same places with other
/// content, up to record `keep`, which stays.
fn overwritten(s: &Stream, over: usize, keep: usize, lens: &[usize]) -> Disk {
    let before = s.puts[over - 1];
    let mut other = Stream {
        disk: s.disk.restart(),
        at: Resume {
            append_pos: before.next,
            prev_lsn: before.lsn,
            prev_crc: before.crc,
            durable_end: before.next,
        },
        puts: Vec::new(),
    };
    for (i, len) in lens.iter().enumerate() {
        // Another ts, so other bytes at the same length.
        other.commit(1, 100 + i as u64, *len);
    }
    assert_eq!(
        other.at.append_pos, s.puts[keep].lsn,
        "they end where it starts"
    );
    other.disk
}

#[test]
fn a_splice_and_its_cut() {
    let s = commits(9, 100);
    let splice = |keep: usize, want: (u64, u32)| Cause::Splice {
        lsn: s.puts[keep].lsn,
        prev_lsn: s.puts[keep - 1].lsn,
        prev_crc: s.puts[keep - 1].crc,
        want_prev_lsn: want.0,
        want_prev_crc: want.1,
    };
    let found = |disk: &Disk, m: &Meta| pass1(disk, m, &[], NO_LIMIT).unwrap().causes().to_vec();
    let last_crc = |c: &[Cause]| match c {
        [
            Cause::Splice {
                want_prev_lsn,
                want_prev_crc,
                ..
            },
            ..,
        ] => (*want_prev_lsn, *want_prev_crc),
        c => panic!("{c:?}"),
    };
    for flip in [0, 9] {
        let m = meta_at(&s, 1, 1, 0, 0, flip);
        let loss = (flip == 9).then_some(Cause::WalLoss);
        // One record instead of two: the splice names the second, which starts
        // above the walk's last. The cut takes the overwriting record.
        let disk = overwritten(&s, 3, 5, &[200]);
        let want = last_crc(&found(&disk, &m));
        assert_eq!(want.0, s.puts[3].lsn);
        let causes: Vec<_> = [splice(5, want)].into_iter().chain(loss.clone()).collect();
        corrupt(&disk, &m, &s.puts[..3], s.puts[3].lsn, &causes);
        // The same start: another content of the same length. The cut is that
        // record, though the walk accepted it.
        let disk = overwritten(&s, 3, 4, &[100]);
        let want = last_crc(&found(&disk, &m));
        let causes: Vec<_> = [splice(4, want)].into_iter().chain(loss.clone()).collect();
        corrupt(&disk, &m, &s.puts, s.puts[3].lsn, &causes);
    }
    // Two records instead of one: the splice names the lower.
    let mut t = commits(3, 100);
    t.commit(1, 4, 200);
    t.commit(1, 5, 100);
    let disk = overwritten(&t, 3, 4, &[100, 100]);
    let m = meta_at(&t, 1, 1, 0, 0, 0);
    let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
    assert_eq!(p.causes().len(), 1);
    corrupt(&disk, &m, &t.puts, t.puts[3].lsn, p.causes());
    // At the walk's first record nothing was accepted.
    let mut m = meta_at(&s, 1, 1, 4, 4, 4);
    m.wal_start_prev_crc ^= 1;
    let p = pass1(&s.disk, &m, &[], NO_LIMIT).unwrap();
    assert!(matches!(p.causes(), [Cause::Splice { .. }]));
    corrupt(&s.disk, &m, &s.puts, s.puts[4].lsn, p.causes());
    let names = |prev_lsn: u64| {
        let forged = s.disk.restart();
        let at = (s.puts[6].lsn % S) as usize;
        forged.forge(&seg(0), |b| {
            b[at + 20..at + 28].copy_from_slice(&prev_lsn.to_le_bytes());
            reseal(&mut b[at..at + 100], &FILE);
        });
        forged
    };
    // A record that names none, as the first of another history does, itself, or
    // one above it: the cut is the walk's last.
    let m = meta_at(&s, 1, 1, 0, 0, 0);
    for prev_lsn in [u64::MAX, s.puts[6].lsn, s.puts[7].lsn] {
        let forged = names(prev_lsn);
        let p = pass1(&forged, &m, &[], NO_LIMIT).unwrap();
        assert!(matches!(p.causes(), [Cause::Splice { .. }]));
        corrupt(&forged, &m, &s.puts, s.puts[5].lsn, p.causes());
    }
    // A record that names one from before the walk's start.
    let mut m = meta_at(&s, 1, 1, 4, 4, 4);
    let mut forged = names(7);
    let p = pass1(&forged, &m, &[], NO_LIMIT).unwrap();
    corrupt(&forged, &m, &s.puts, s.puts[4].lsn, p.causes());
    m.wal_start_lsn = 0;
    m.wal_start_prev = u64::MAX;
    m.wal_start_prev_crc = 0;
    forged = forged.restart();
    let p = pass1(&forged, &m, &[], NO_LIMIT).unwrap();
    corrupt(&forged, &m, &s.puts, 0, p.causes());
}

/// A marker between the cut and the splice: its chunks lie below the cut and
/// are not applied, and what it needs refuses nothing (§14.1).
#[test]
fn a_marker_past_the_cut() {
    let mut s = Stream::new();
    s.commit(1, 1, 100);
    s.chunk(1, 1, 0, &[needs(9), create(5)]);
    s.commit(1, 2, 100);
    let cut = s.commit(1, 3, 100);
    s.marker(1, 1, 4, 1);
    s.commit(1, 5, 100);
    let m = meta_at(&s, 1, 1, 0, 0, 0);
    // Without the splice the marker's transaction is refused.
    let commit_lsn = s.puts[4].lsn;
    let dep = Cause::Dependency {
        lsn: s.puts[1].lsn,
        ckpt_id: 9,
        commit_lsn,
    };
    corrupt(&s.disk, &m, &s.puts, commit_lsn, std::slice::from_ref(&dep));
    // The last record names ts 3's place as its predecessor.
    let disk = s.disk.restart();
    let at = (s.puts[5].lsn % S) as usize;
    disk.forge(&seg(0), |b| {
        b[at + 20..at + 28].copy_from_slice(&cut.lsn.to_le_bytes());
        reseal(&mut b[at..at + 100], &FILE);
    });
    let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
    assert!(
        matches!(p.causes(), [Cause::Splice { .. }]),
        "{:?}",
        p.causes()
    );
    assert_eq!(p.creates, []);
    corrupt(&disk, &m, &s.puts, cut.lsn, p.causes());
}

#[test]
fn malformed_records() {
    let s = commits(9, 100);
    for (i, flip) in [(4, 0), (4, 9), (0, 0)] {
        let m = meta_at(&s, 1, 1, 0, 0, flip);
        let disk = s.disk.restart();
        let r = s.puts[i];
        disk.forge(&seg(0), |b| {
            let at = r.lsn as usize;
            b[at + 57] = 77; // no op has this tag
            reseal(&mut b[at..at + 100], &FILE);
        });
        let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
        assert!(matches!(p.causes()[0], Cause::Malformed { lsn, .. } if lsn == r.lsn));
        assert_eq!(p.causes().len(), if flip == 0 { 1 } else { 2 });
        corrupt(&disk, &m, &s.puts, r.lsn, p.causes());
    }
}

/// A `Close` is a bare header with stamp 0 (§12.2 "The close record"): any other form
/// is damage, not a clean end (mutant CLOSE-FORM-UNCHECKED).
#[test]
fn a_malformed_close() {
    let s = commits(4, 100);
    let at = s.at.append_pos;
    let mut a = Appender::new(&s.disk, dir(), S, 1, s.at).unwrap();
    assert_eq!(a.close().unwrap(), Some(at));
    drop(a);
    let m = meta_at(&s, 1, 1, 0, 0, 0);
    whole(&s, &m);
    // The stamp, `n` and the `commit_ts`; each alone.
    for (byte, name) in [(32, "stamp"), (41, "n"), (49, "commit_ts")] {
        let disk = s.disk.restart();
        disk.forge(&seg(0), |b| {
            let o = at as usize;
            assert_eq!((b[o + 36], b[o + byte]), (5, 0));
            b[o + byte] = 1;
            reseal(&mut b[o..o + 57], &FILE);
        });
        let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
        assert!(
            matches!(p.causes(), [Cause::Malformed { lsn, .. }] if *lsn == at),
            "{name}: {}",
            p.report()
        );
        corrupt(&disk, &m, &s.puts, at, p.causes());
    }
}

/// Pass 2 could not tell at which ts to apply the chunks.
#[test]
fn a_transaction_goes_on_behind_its_marker() {
    for again in [false, true] {
        let mut s = Stream::new();
        s.chunk(1, 1, 0, &[create(3)]);
        s.marker(1, 1, 5, 1);
        let bad = if again {
            s.marker(1, 1, 6, 1)
        } else {
            s.chunk(1, 1, 1, &[create(4)])
        };
        s.commit(1, 7, 100);
        let m = meta_at(&s, 1, 1, 0, 0, 0);
        let p = pass1(&s.disk, &m, &[], NO_LIMIT).unwrap();
        assert!(matches!(p.causes(), [Cause::Malformed { lsn, .. }] if *lsn == bad.lsn));
        assert_eq!(p.creates, [3]);
        corrupt(&s.disk, &m, &s.puts, bad.lsn, p.causes());
    }
    // The same n of two boots is two transactions.
    let mut s = Stream::new();
    for boot in [1, 2] {
        s.chunk(boot, 1, 0, &[create(3)]);
        s.marker(boot, 1, 5 + u64::from(boot), 1);
    }
    whole(&s, &meta_at(&s, 1, 1, 0, 0, 0));
}

#[test]
fn short_segments() {
    let s = commits(20, 200);
    let hop = s
        .puts
        .iter()
        .position(|r| r.kind == Kind::SegmentEnd)
        .unwrap();
    let next = s.puts[hop].next;
    let second = s.puts[hop + 2];
    // Damage: in the start segment, behind an accepted record, in a body.
    for (segment, len, cut) in [
        (0, 0, 0),
        (0, 210, s.puts[1].lsn),
        (0, 300, s.puts[1].lsn),
        (next, 60, next),
        (next, second.lsn % S, second.lsn),
        (next, second.lsn % S + 30, second.lsn),
        (next, second.lsn % S + 60, second.lsn),
    ] {
        for flip in [0, s.puts.len()] {
            let m = meta_at(&s, 1, 1, 0, 0, flip);
            let disk = s.disk.restart();
            disk.forge(&seg(segment), |b| b.truncate(len as usize));
            let mut causes = vec![Cause::ShortSegment {
                lsn: cut,
                segment,
                file_len: len,
            }];
            causes.extend((flip > 0).then_some(Cause::WalLoss));
            corrupt(&disk, &m, &s.puts, cut, &causes);
        }
    }
    // An end: a segment entered by a hop that is not there or holds no header.
    for len in [None, Some(0), Some(56)] {
        let disk = s.disk.restart();
        match len {
            None => disk.lose(&seg(next)),
            Some(n) => disk.forge(&seg(next), |b| b.truncate(n)),
        }
        // What lay behind it had been synced, and there are records that say so.
        let above = meta_at(&s, 1, 1, 0, 0, hop + 1);
        lost(&disk, &above, &s.puts, next);
        // With none left it is the end that a crash leaves.
        for r in s.puts.iter().filter(|r| r.lsn % S == 0 && r.lsn > next) {
            disk.lose(&seg(r.lsn));
        }
        let p = pass1(&disk, &above, &[], NO_LIMIT).unwrap();
        judge(&p, &s.puts, next);
        assert!(p.whole().is_ok(), "{}", p.report());
        // Below the flip it is loss.
        let m = meta_at(&s, 1, 1, 0, 0, hop + 2);
        corrupt(&disk, &m, &s.puts, next, &[Cause::WalLoss]);
    }
}

/// The coverage check, by position and by ts (§14 step 3a).
#[test]
fn coverage() {
    let s = commits(9, 100);
    for lost_at in 0..9 {
        for flip in 0..=9 {
            let disk = s.disk.restart();
            flip_byte(&disk, s.puts[lost_at].lsn + 60);
            let m = meta_at(&s, 1, 1, 0, 0, flip);
            let cut = s.puts[lost_at].lsn;
            if lost_at < flip {
                corrupt(&disk, &m, &s.puts, cut, &[Cause::WalLoss]);
            } else if lost_at < 8 {
                // Behind the flip the next record names the loss.
                lost(&disk, &m, &s.puts, cut);
            } else {
                let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
                judge(&p, &s.puts, cut);
                assert!(p.whole().is_ok());
            }
        }
    }
    // The end is reached and a ts is not: one above every record's.
    let mut m = meta_at(&s, 1, 1, 0, 0, 9);
    m.ts_ckpt_hi = 10;
    corrupt(&s.disk, &m, &s.puts, s.puts[8].end, &[Cause::WalLoss]);
    // T alone may reach it.
    m.t = 10;
    whole(&s, &m);
    // The end of the file is above the flip, the walk's is not.
    let m = meta_at(&s, 1, 1, 0, 0, 4);
    let disk = s.disk.restart();
    disk.forge(&seg(0), |b| {
        b[320] ^= 1;
        b.truncate(450);
    });
    corrupt(&disk, &m, &s.puts, s.puts[3].lsn, &[Cause::WalLoss]);
}

#[test]
fn dependencies() {
    let build = |second: u64| {
        let mut s = Stream::new();
        s.commit_of(1, 1, &[needs(99)]); // at T
        s.chunk(1, 1, 0, &[needs(99)]); // no marker
        s.commit_of(1, 2, &[needs(4), filler(100, 0)]);
        s.chunk(1, 2, 0, &[needs(4)]);
        s.chunk(1, 2, 1, &[needs(second)]);
        s.commit(1, 3, 100);
        s.marker(1, 2, 4, 2);
        s.commit_of(1, 5, &[needs(second)]);
        s
    };
    let s = build(4);
    whole(&s, &meta_at(&s, 4, 1, 1, 0, 0));
    let s = build(5);
    whole(&s, &meta_at(&s, 5, 1, 1, 0, 0));
    let chunked = Cause::Dependency {
        lsn: s.puts[4].lsn,
        ckpt_id: 5,
        commit_lsn: s.puts[6].lsn,
    };
    let m = meta_at(&s, 4, 1, 1, 0, 0);
    corrupt(&s.disk, &m, &s.puts, s.puts[6].lsn, &[chunked]);
    // From behind the marker the plain commit is the first.
    let m = meta_at(&s, 4, 1, 4, 7, 7);
    let plain = Cause::Dependency {
        lsn: s.puts[7].lsn,
        ckpt_id: 5,
        commit_lsn: s.puts[7].lsn,
    };
    corrupt(&s.disk, &m, &s.puts, s.puts[7].lsn, &[plain]);
    // The cut may lie below the flip: then that is reported too.
    let m = meta_at(&s, 4, 1, 1, 0, 8);
    let p = pass1(&s.disk, &m, &[], NO_LIMIT).unwrap();
    assert!(matches!(
        p.causes(),
        [Cause::Dependency { .. }, Cause::WalLoss]
    ));
    corrupt(&s.disk, &m, &s.puts, s.puts[6].lsn, p.causes());
}

/// A read error or damage above a failing dependency: the lower cut wins, and
/// a read error keeps the class.
#[test]
fn the_lowest_cut_applies() {
    let mut s = Stream::new();
    s.commit(1, 1, 100);
    let dep = s.commit_of(1, 2, &[needs(7)]);
    s.commit(1, 3, 100);
    s.commit(1, 4, 100);
    let m = meta_at(&s, 1, 1, 0, 0, 0);
    let disk = s.disk.restart();
    disk.spoil("read_at", &seg(0), s.puts[3].lsn + 60);
    let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
    assert!(matches!(
        p.causes(),
        [Cause::ReadError { .. }, Cause::Dependency { .. }]
    ));
    refused(&disk, &m, &s.puts, dep.lsn, p.causes(), Sqlstate::IoError);
    let disk = s.disk.restart();
    disk.forge(&seg(0), |b| b.truncate(s.puts[3].lsn as usize + 60));
    let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
    assert!(matches!(
        p.causes(),
        [Cause::ShortSegment { .. }, Cause::Dependency { .. }]
    ));
    corrupt(&disk, &m, &s.puts, dep.lsn, p.causes());
}

/// A `DropTree`'s `w` is below the ts it is applied at (§10.5 "Bound").
#[test]
fn the_bound_of_a_drop() {
    for (w, ok) in [
        (0, true),
        (6, true),
        (7, false),
        (8, false),
        (u64::MAX, false),
    ] {
        let mut plain = Stream::new();
        plain.commit(1, 1, 100);
        plain.commit_of(1, 7, &[drop_at(2), drop_at(w), drop_at(1)]);
        plain.commit(1, 9, 100);
        let mut chunked = Stream::new();
        chunked.chunk(1, 1, 0, &[drop_at(w)]);
        chunked.chunk(1, 1, 1, &[drop_at(1)]);
        chunked.marker(1, 1, 7, 2);
        chunked.commit(1, 9, 100);
        for (s, at, by) in [(&plain, 1, 1), (&chunked, 0, 2)] {
            let m = meta_at(s, 1, 1, 0, 0, 0);
            if ok {
                whole(s, &m);
                continue;
            }
            let cause = Cause::DropBound {
                lsn: s.puts[at].lsn,
                w,
                commit_ts: 7,
                commit_lsn: s.puts[by].lsn,
            };
            corrupt(&s.disk, &m, &s.puts, s.puts[by].lsn, &[cause]);
            // At T it is in the image.
            whole(s, &meta_at(s, 1, 1, 7, 0, 0));
        }
    }
}

/// The set is charged before it grows, and what is let go is credited.
#[test]
fn the_limit() {
    let mut s = Stream::new();
    for n in 1..=5 {
        s.chunk(1, n, 0, &[create(n), create(n + 10)]);
    }
    s.chunk(1, 6, 0, &[filler(200, 0)]);
    for n in 1..=6 {
        s.marker(1, n, n, 1);
    }
    let acts = s.disk.acts();
    // At T = 6 nothing stays but the longest record.
    let longest = s.puts.iter().map(|r| r.end - r.lsn).max().unwrap();
    assert_eq!(whole(&s, &meta_at(&s, 1, 1, 6, 0, 0)).charged, longest);
    let m = meta_at(&s, 1, 1, 0, 0, 0);
    let p = whole(&s, &m);
    assert_eq!(p.charged, longest + 6 * 48 + 10 * 8);
    let enough = (0..4096)
        .find(|l| pass1(&s.disk, &m, &[], *l).is_ok())
        .unwrap();
    assert!(enough >= p.charged && enough < 2 * p.charged, "{enough}");
    for limit in 0..enough {
        let e = pass1(&s.disk, &m, &[], limit).unwrap_err();
        assert!(matches!(e, StoreError::OutOfMemory(_)), "{e}");
    }
    assert_eq!(s.disk.acts(), acts);
}

#[test]
fn a_start_that_no_segment_holds() {
    let mut m = meta0();
    m.wal_start_lsn = u64::MAX - 5;
    m.wal_ckpt_end = u64::MAX - 5;
    let e = pass1(&Disk::default(), &m, &[], NO_LIMIT).unwrap_err();
    assert_eq!(e.sqlstate(), Sqlstate::DataCorrupted);
}

/// The proof of a fall-back (§14 step 4a item 3) needs both of meta `k`'s
/// values, and a pass 1 without a cause.
#[test]
fn the_proof_of_a_fall_back() {
    let s = commits(9, 100);
    let from = meta_at(&s, 1, 1, 2, 2, 4);
    let p = whole(&s, &from);
    let k = meta_at(&s, 2, 1, 7, 7, 9);
    assert!(p.proves(&k));
    for (end, hi) in [(1, 0), (0, 1), (1, 1)] {
        let mut k = k.clone();
        k.wal_ckpt_end += end;
        k.ts_ckpt_hi += hi;
        assert!(!p.proves(&k), "{end} {hi}");
    }
    // A commit lost between the two flips, behind the previous one's.
    let disk = s.disk.restart();
    flip_byte(&disk, s.puts[5].lsn + 60);
    lost(&disk, &from, &s.puts, s.puts[5].lsn);
    let behind = s.puts[6].lsn as usize;
    disk.forge(&seg(0), |b| b[behind..].fill(0));
    let p = pass1(&disk, &from, &[], NO_LIMIT).unwrap();
    assert!(p.whole().is_ok() && !p.proves(&k));
    // Damage behind `k`'s flip refuses, though `k` is reached.
    let disk = s.disk.restart();
    let k = meta_at(&s, 2, 1, 6, 6, 7);
    disk.forge(&seg(0), |b| b.truncate(s.puts[8].lsn as usize + 60));
    let p = pass1(&disk, &from, &[], NO_LIMIT).unwrap();
    assert!(p.reaches(&k) && !p.proves(&k));
}

// ------------------------------------------------------------ the truncation

/// How the record at the valid end came to be no record.
#[derive(Debug, Clone, Copy, PartialEq)]
enum End {
    Zeros,
    Crc,
    /// Its zeros are missing: old bytes stand there.
    Torn,
    /// The same in the high bytes of its `lsn`.
    TornLsn,
    Length,
    OldPlace,
    OldBoot,
}

const ENDS: [End; 7] = [
    End::Zeros,
    End::Crc,
    End::Torn,
    End::TornLsn,
    End::Length,
    End::OldPlace,
    End::OldBoot,
];

/// The bytes of a record that [`End::TornLsn`] leaves old: of an `lsn` this small
/// they are zero.
const TORN_LSN: std::ops::Range<usize> = 14..20;

/// A WAL whose valid end is behind `n` commits, for reason `end`, with `later`
/// segments of old bytes above it. The answer is the valid end.
fn cut_wal(n: u64, end: End, later: u64) -> (Stream, u64) {
    let mut s = commits(n, 200);
    let at = s.at.append_pos;
    let zeros = [0u8; 150];
    let op = Op::Ddl { bytes: &zeros };
    s.commit_of(1, n + 1, &[op]);
    let r = *s.puts.last().unwrap();
    let valid = if r.lsn == at { at } else { r.lsn };
    let first = valid - valid % S;
    let o = (valid % S) as usize;
    let len = (r.end - r.lsn) as usize;
    s.disk.forge(&seg(first), |b| {
        for x in &mut b[o + len..] {
            *x = 0x5a;
        }
        match end {
            End::Zeros => b[o..].fill(0),
            End::Crc => b[o + 60] ^= 1,
            End::Torn => b[o + 100..o + 148].fill(0x33),
            End::TornLsn => b[o + TORN_LSN.start..o + TORN_LSN.end].fill(0x33),
            End::Length => b[o + 4..o + 8].copy_from_slice(&5000u32.to_le_bytes()),
            End::OldPlace => {
                b[o + 12..o + 20].copy_from_slice(&(valid + 5 * S).to_le_bytes());
                reseal(&mut b[o..o + len], &FILE);
            }
            End::OldBoot => {
                b[o + 37..o + 41].copy_from_slice(&u32::MAX.to_le_bytes());
                reseal(&mut b[o..o + len], &FILE);
            }
        }
    });
    for i in 1..=later {
        s.disk.plant(&seg(first + i * S), vec![0x77; S as usize]);
    }
    s.puts.retain(|r| r.lsn < valid);
    s.disk = s.disk.restart();
    (s, valid)
}

/// What [`Whole::truncate`] must answer, from what the test wrote.
fn start_of(s: &Stream, m: &Meta, valid: u64) -> WriterStart {
    let last = s.puts.last();
    WriterStart {
        at: Resume {
            append_pos: valid,
            prev_lsn: last.map_or(u64::MAX, |r| r.lsn),
            prev_crc: last.map_or(0, |r| r.crc),
            durable_end: m.wal_start_lsn,
        },
        frontier: s.puts.iter().filter_map(|r| r.ts).max().unwrap_or(0),
        boot: last.map_or(1, |r| r.boot + 1),
    }
}

/// The files hold every byte below the valid end and nothing above it.
fn truncated(before: &Disk, after: &Disk, start: u64, valid: u64) {
    let (was, is) = (before.snapshot(), after.snapshot());
    let first = valid - valid % S;
    let kept = |name: &String| {
        let at = |lsn: u64| *name == seg(lsn);
        at(start - start % S) || (0..=first).step_by(S as usize).any(|l| at(l) && l < valid)
    };
    for (name, bytes) in &was {
        if !name.ends_with(".log") || !name.starts_with(&dir().path()) {
            assert_eq!(is.get(name), Some(bytes), "{name} is no segment");
        } else if kept(name) {
            let mut want = bytes.clone();
            if *name == seg(first) {
                want[(valid % S) as usize..].fill(0);
            }
            assert_eq!(is.get(name), Some(&want), "{name}");
        } else {
            assert_eq!(is.get(name), None, "{name} must go");
        }
    }
    assert!(is.len() <= was.len());
}

#[test]
fn what_a_truncation_leaves() {
    for end in ENDS {
        for (n, later) in [(0, 0), (0, 2), (2, 0), (2, 3), (4, 2), (7, 1), (8, 0)] {
            let (s, valid) = cut_wal(n, end, later);
            let m = meta0();
            let names = [format!("{}/notes", dir().path()), "pages".into()];
            for name in &names {
                s.disk.plant(name, vec![1, 2, 3]);
            }
            let before = s.disk.restart();
            let p = pass1(&s.disk, &m, &[], NO_LIMIT).unwrap();
            judge(&p, &s.puts, valid);
            let got = p.whole().unwrap().truncate_for_tests(&s.disk).unwrap();
            assert_eq!(got, start_of(&s, &m, valid), "{end:?} {n} {later}");
            assert_eq!(s.disk.loose(), 0, "{end:?}: not synced");
            truncated(&before, &s.disk, 0, valid);
            // Zeros are written over zeros too, and every length stays.
            let acts = s.disk.acts();
            let mut wrote = 0;
            for a in &acts {
                assert!(!a.starts_with("set_len"), "{acts:?}");
                wrote += usize::from(a.starts_with("write_at"));
            }
            let zeroed = valid % S > 0 || valid == 0;
            assert_eq!(wrote > 0, zeroed, "{end:?} {n}: {acts:?}");
            // The next open ends at the same place, for the magic.
            let again = pass1(&s.disk.restart(), &m, &[], NO_LIMIT).unwrap();
            judge(&again, &s.puts, valid);
        }
    }
}

/// Valid ends at a segment's first LSN: the start segment stays, any other
/// goes, whatever it holds.
#[test]
fn a_valid_end_at_a_segments_start() {
    let mut s = Stream::new();
    for ts in 1..=4 {
        s.commit(1, ts, 256);
    }
    assert_eq!(
        s.at.append_pos, S,
        "the last record ends at the segment's end"
    );
    for (from, there) in [
        (0, None),
        (0, Some(1024)),
        (0, Some(20)),
        (4, Some(1024)),
        (4, Some(700)),
    ] {
        let disk = s.disk.restart();
        for i in 1..3 {
            if i > 1 || there.is_some() {
                disk.plant(
                    &seg(i * S),
                    vec![0x44; if i == 1 { there.unwrap() } else { 1024 }],
                );
            }
        }
        let m = meta_at(&s, 1, 1, 4, from, 4);
        let before = disk.restart();
        let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
        judge(&p, &s.puts, S);
        let got = p.whole().unwrap().truncate_for_tests(&disk).unwrap();
        assert_eq!(got, start_of(&s, &m, S));
        assert_eq!(disk.loose(), 0);
        truncated(&before, &disk, m.wal_start_lsn, S);
        assert_eq!(disk.snapshot().contains_key(&seg(S)), from == 4);
    }
}

/// A truncation cut before each of its acts, with every choice of 60 of what a
/// power cut keeps, and the next one cut again: the valid end never moves.
#[test]
fn a_truncation_cut_and_cut_again() {
    let (mut states, mut moved) = (0u64, 0u64);
    for end in ENDS {
        for (n, later) in [(0, 2), (2, 2), (4, 1)] {
            let (s, valid) = cut_wal(n, end, later);
            let m = meta0();
            let mut rng = Rng(end as u64 * 100 + n);
            for cut in 0.. {
                let disk = s.disk.restart();
                disk.die_in(cut);
                let p = pass1(&disk, &m, &[], NO_LIMIT).unwrap();
                let done = p.whole().unwrap().truncate_for_tests(&disk);
                assert_eq!(done.is_err(), disk.is_dead());
                for turn in 0..60 {
                    let left = disk.cut(|_, _| keep(&mut rng, turn));
                    states += 1;
                    let p = pass1(&left, &m, &[], NO_LIMIT).unwrap();
                    moved += u64::from(p.end != valid);
                    left.die_in(rng.below(9) as usize);
                    let _ = p.whole().unwrap().truncate_for_tests(&left);
                    let last = left.cut(|_, _| keep(&mut rng, turn));
                    let p = pass1(&last, &m, &[], NO_LIMIT).unwrap();
                    moved += u64::from(p.end != valid);
                    if p.end == valid {
                        let before = last.restart();
                        judge(&p, &s.puts, valid);
                        let got = p.whole().unwrap().truncate_for_tests(&last).unwrap();
                        assert_eq!(got, start_of(&s, &m, valid));
                        truncated(&before, &last, 0, valid);
                    }
                }
                if done.is_ok() {
                    break;
                }
            }
        }
    }
    println!("{states} states");
    assert_eq!(moved, 0, "the valid end moved");
}

fn keep(rng: &mut Rng, turn: u64) -> Kept {
    match turn {
        0 => Kept::No,
        1 => Kept::Yes,
        _ => match rng.below(4) {
            0 => Kept::No,
            1 => Kept::Yes,
            _ => Kept::Pieces(rng.next()),
        },
    }
}

/// A record torn over old bytes, where it has zeros of its own: the zeros of
/// the truncation, if just those reach the device, complete it.
#[test]
fn zeros_complete_no_torn_record() {
    for cut in 0.. {
        let (s, valid) = cut_wal(2, End::Torn, 2);
        let torn = (valid % S) as usize + 100;
        let pieces = (torn / 16..=(torn + 47) / 16).fold(0, |bits, i| bits | 1u64 << (i % 64));
        // The fixture: those pieces alone do complete it.
        let whole = s.disk.restart();
        whole.forge(&seg(valid - valid % S), |b| b[torn..torn + 48].fill(0));
        assert!(pass1(&whole, &meta0(), &[], NO_LIMIT).unwrap().end > valid);

        s.disk.die_in(cut);
        let p = pass1(&s.disk, &meta0(), &[], NO_LIMIT).unwrap();
        let done = p.whole().unwrap().truncate_for_tests(&s.disk);
        let left = s.disk.cut(|_, _| Kept::Pieces(pieces));
        let p = pass1(&left, &meta0(), &[], NO_LIMIT).unwrap();
        judge(&p, &s.puts, valid);
        if done.is_ok() {
            break;
        }
    }
}

/// A record that is whole and has the magic of its place, but for the high bytes
/// of its `lsn`, where old bytes stand and it has zeros: the walk takes its magic
/// for a wrong one, and zeros on those bytes alone would complete it (§14 step 5,
/// ruling 6 of card A-7d-W1; mutant TRUNC-MAGIC-TRUSTED).
#[test]
fn zeros_mend_no_torn_lsn() {
    let mut rng = Rng(0xA7D);
    for cut in 0.. {
        let (s, valid) = cut_wal(2, End::TornLsn, 2);
        let o = valid % S;
        // The fixture: a wrong magic by the walk's measure, and those zeros alone
        // make it a record.
        let bytes = s.disk.snapshot()[&seg(valid - o)].clone();
        let own = KEY.marks(valid).magic;
        assert_eq!(bytes[o as usize..o as usize + 4], own);
        assert!(
            nucleus_store::wal::read_frame(&bytes[o as usize..], &KEY)
                .is_err_and(|e| { e == nucleus_store::wal::FrameError::Magic })
        );
        let whole = s.disk.restart();
        whole.forge(&seg(valid - o), |b| {
            b[o as usize + TORN_LSN.start..o as usize + TORN_LSN.end].fill(0);
        });
        assert!(pass1(&whole, &meta0(), &[], NO_LIMIT).unwrap().end > valid);

        s.disk.die_in(cut);
        let p = pass1(&s.disk, &meta0(), &[], NO_LIMIT).unwrap();
        let done = p.whole().unwrap().truncate_for_tests(&s.disk);
        // Of what is not synced the device keeps those bytes, then any choice of
        // the header's.
        let torn = TORN_LSN.fold(0, |bits, i| bits | 1u64 << i);
        for turn in 0..200 {
            let bits = match turn {
                0 => torn,
                1..100 => torn | rng.next(),
                _ => rng.next(),
            };
            let left = s.disk.cut(|_, _| Kept::Bytes(o, bits));
            let p = pass1(&left, &meta0(), &[], NO_LIMIT).unwrap();
            assert_eq!(p.end, valid, "cut {cut}, bytes {bits:#x}");
            judge(&p, &s.puts, valid);
        }
        if done.is_ok() {
            break;
        }
    }
}

/// Any act fails: the truncation says so and gives no start.
#[test]
fn a_failed_act_gives_no_start() {
    for end in [End::Zeros, End::Crc] {
        for n in 0.. {
            let (s, valid) = cut_wal(2, end, 2);
            s.disk.fail_in(n);
            let p = pass1(&s.disk, &meta0(), &[], NO_LIMIT).unwrap();
            let done = p.whole().unwrap().truncate_for_tests(&s.disk);
            let acts = s.disk.acts();
            if acts.len() <= n {
                assert!(done.is_ok());
                // The magic goes first, with a sync of its own, after zeros too.
                assert_eq!(n, 7, "{acts:?}");
                break;
            }
            assert_eq!(done.unwrap_err().sqlstate(), Sqlstate::IoError);
            assert_eq!(acts.len(), n + 1, "nothing after the failure: {acts:?}");
            let p = pass1(&s.disk.restart(), &meta0(), &[], NO_LIMIT).unwrap();
            judge(&p, &s.puts, valid);
        }
    }
    // The listing fails: nothing was written.
    let (s, _) = cut_wal(2, End::Crc, 2);
    s.disk.spoil("list_dir", &dir().path(), 0);
    let p = pass1(&s.disk, &meta0(), &[], NO_LIMIT).unwrap();
    assert!(p.whole().unwrap().truncate_for_tests(&s.disk).is_err());
    assert_eq!(s.disk.acts(), Vec::<String>::new());
}

/// A file shorter than its segment is zeroed to its end and no further.
#[test]
fn a_short_file_keeps_its_length() {
    let (s, valid) = cut_wal(2, End::Crc, 0);
    s.disk.forge(&seg(0), |b| b.truncate(valid as usize + 300));
    let p = pass1(&s.disk, &meta0(), &[], NO_LIMIT).unwrap();
    let before = s.disk.restart();
    p.whole().unwrap().truncate_for_tests(&s.disk).unwrap();
    truncated(&before, &s.disk, 0, valid);
}

/// A tail in which no record fits: the store's writer leaves none, and a commit
/// may stand behind it. Nothing is written.
#[test]
fn a_tail_too_short_for_a_record() {
    let mut s = Stream::new();
    for ts in 1..=3 {
        s.commit(1, ts, 256);
    }
    let r = s.commit(1, 4, 199);
    // Its length grows by 17 with zeros that belong to it.
    s.disk.forge(&seg(0), |b| {
        let at = r.lsn as usize;
        b[at + 4..at + 8].copy_from_slice(&216u32.to_le_bytes());
        b[at + 58..at + 62].copy_from_slice(&154u32.to_le_bytes());
        b[at + 199..at + 216].fill(0);
        reseal(&mut b[at..at + 216], &FILE);
    });
    let (before, acts) = (s.disk.snapshot(), s.disk.acts());
    let p = pass1(&s.disk, &meta0(), &[], NO_LIMIT).unwrap();
    assert_eq!((p.end, p.causes()), (S - 40, &[][..]));
    let e = p.whole().err().unwrap();
    assert_eq!(e.sqlstate(), Sqlstate::DataCorrupted);
    assert!(e.to_string().contains("leaves 40 bytes"), "{e}");
    assert_eq!((s.disk.snapshot(), s.disk.acts()), (before, acts));
}

/// The boot id's three terms, in serial order (§14 step 8).
#[test]
fn the_boot_id() {
    let top = u32::MAX;
    for (ckpt_id, meta_boot, record, want) in [
        (0, 0, None, 1),
        (8, 3, None, 9),
        (8, 9, None, 10),
        (8, 9, Some(12), 13),
        (8, 9, Some(9), 10),
        (20, 9, Some(12), 21),
        // Past the end of u32.
        (u64::from(top) - 1, top - 3, None, top),
        (4, top, None, 5),
        (4, top - 1, Some(6), 7),
        (u64::from(top) - 9, top, None, 0),
        (u64::from(top) - 9, top - 4, Some(top), 0),
        (u64::from(top) - 9, top - 4, Some(2), 3),
    ] {
        let mut s = Stream::new();
        s.disk.plant(&seg(0), vec![0; S as usize]);
        if let Some(boot) = record {
            s.commit(boot, 1, 100);
        }
        let mut m = meta0();
        m.ckpt_id = ckpt_id;
        m.epoch = ckpt_id as u32;
        m.boot_id = meta_boot;
        let p = pass1(&s.disk, &m, &[], NO_LIMIT).unwrap();
        let start = p.whole().unwrap().truncate_for_tests(&s.disk).unwrap();
        assert_eq!(start.boot, want, "{ckpt_id} {meta_boot} {record:?}");
    }
}
