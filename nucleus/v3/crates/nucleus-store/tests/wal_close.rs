//! Card A-7d-W2: `t_wal_close`, the `Close` record and the clean close (S-STORE
//! §12.2 "The close record", §12.4 "A clean close", §15 I-WAL-CLOSE). A `Close`
//! saves an open its look behind the end and changes no verdict; no record comes
//! after it, and the next life overwrites it.
//!
//! The close beside an append is in `wal_race.rs`; closes in random lives are in
//! `recover_crash.rs`, `open_store.rs` and `open_process.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod ckpt_support;
mod open_support;
mod recover_support;

use std::sync::Arc;

use ckpt_support::{in_parallel, judge};
use nucleus_store::StoreError;
use nucleus_store::ckpt::PAGE_FILE;
use nucleus_store::meta::Meta;
use nucleus_store::poison::Sqlstate;
use nucleus_store::recover::look::Witness;
use nucleus_store::recover::scan::{Cause, Pass1, pass1};
use nucleus_store::wal::append::{Appended, Resume};
use nucleus_store::wal::segment::{WalDir, segment_path};
use nucleus_store::wal::writer::{CommitMode, Writer};
use nucleus_store::wal::{Body, Record, TxnId};
use open_support::{Act, Past, Session, Shape, disk_of, new_store, options};
use recover_support::{Disk, FILE, Kept, Rng, S, Stream, dir, filler, meta0, reseal, seg};

const NO_LIMIT: u64 = u64::MAX;
/// The boot that closes, in the tests over the bare writer.
const BOOT: u32 = 2;
const CLOSE: usize = 57;

/// What the closing life has appended.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Did {
    /// A commit, acked `on`.
    Commit,
    /// A commit that nobody waited for.
    Off,
    /// A chunk whose transaction has no marker.
    Chunk,
    Nothing,
}

const ALL: [Did; 4] = [Did::Commit, Did::Off, Did::Chunk, Did::Nothing];

/// A WAL before its close: the last record is `did`'s, those before it are an
/// earlier boot's.
struct Life {
    disk: Disk,
    writer: Writer<&'static Disk>,
    /// The append position, and the record before it.
    end: u64,
    last: (u64, u32),
    /// The commits below the end, and those acked for a power cut.
    commits: u64,
    acked: u64,
}

fn body(did: Did, len: usize) -> Body<'static> {
    let commit_ts = 1;
    match did {
        Did::Chunk => Body::Chunk {
            seq: 0,
            ops: vec![filler(len - 4, 0)],
        },
        _ => Body::Commit {
            commit_ts,
            ops: vec![filler(len, 0)],
        },
    }
}

fn append(
    w: &Writer<&Disk>,
    n: u64,
    did: Did,
    len: usize,
    ts: u64,
) -> Result<Appended, StoreError> {
    let txn = TxnId { boot: BOOT, n };
    let record = Record {
        txn,
        body: body(did, len),
    };
    if did == Did::Chunk {
        return w.append_chunk(&record);
    }
    w.append_commit(&record, || Ok(ts)).map(|(a, _)| a)
}

/// Records of these lengths, with `later` more segments of old bytes behind.
fn life(lens: &[usize], did: Did, later: u64) -> Life {
    let mut s = Stream::new();
    let (mine, before) = match did {
        Did::Nothing => (None, lens),
        _ => (lens.last(), &lens[..lens.len() - 1]),
    };
    for (i, len) in before.iter().enumerate() {
        s.commit(1, i as u64 + 1, *len);
    }
    let at = Resume {
        durable_end: 0,
        ..s.at
    };
    // The writer borrows its disk for as long as the test runs.
    let disk: &'static Disk = Box::leak(Box::new(s.disk.clone()));
    let first = at.append_pos.next_multiple_of(S);
    for i in 0..later {
        if !disk.snapshot().contains_key(&seg(first + i * S)) {
            disk.plant(&seg(first + i * S), vec![0x77; S as usize]);
        }
    }
    let ts = before.len() as u64;
    let writer = Writer::new(disk, dir(), S, BOOT, at, ts, 4096).unwrap();
    let mut out = Life {
        disk: disk.clone(),
        writer,
        end: at.append_pos,
        last: (at.prev_lsn, at.prev_crc),
        commits: ts,
        acked: ts,
    };
    if let Some(len) = mine {
        let a = append(&out.writer, 1, did, *len, ts + 1).unwrap();
        (out.end, out.last) = (a.end, (a.lsn, a.crc));
        out.commits += u64::from(did != Did::Chunk);
        if did == Did::Commit {
            out.writer.commit(a.end, CommitMode::On).unwrap();
            out.acked += 1;
        }
    }
    out
}

/// Changes the bytes of the file at LSN `at`.
fn change(disk: &Disk, at: u64, f: impl FnOnce(&mut [u8])) {
    disk.forge(&seg(at - at % S), |b| f(&mut b[(at % S) as usize..]));
}

fn bytes_at(disk: &Disk, at: u64, len: usize) -> Vec<u8> {
    let file = &disk.snapshot()[&seg(at - at % S)];
    let o = (at % S) as usize;
    file[o..o + len].to_vec()
}

fn whole(disk: &Disk, m: &Meta, boots: &[u32]) -> Pass1 {
    let p = pass1(disk, m, boots, NO_LIMIT).unwrap();
    assert_eq!(p.causes(), []);
    p
}

/// Every place a `Close` can have in its segment: the lengths of the records before
/// it, its start, and whether the segment must be there before the close.
const PLACES: [(&str, &[usize], u64); 6] = [
    ("inside", &[200, 200, 200], 600),
    (
        "inside the next segment",
        &[256, 200, 200, 200, 200],
        S + 200,
    ),
    ("up to the segment's end", &[256, 256, 256, 199], S - 57),
    (
        "less than a header behind it",
        &[256, 256, 256, 162],
        S - 94,
    ),
    ("alone in its segment", &[256, 256, 256, 256], S),
    ("first of all", &[], 0),
];

/// The file as closed, with the `Close` torn, and with it zeroed: one valid end, one
/// state, and the same bytes behind the next open's truncation. Behind the `Close`
/// nothing is read; without it the look reads there.
#[test]
fn t_wal_close() {
    let mut looks = 0;
    for (place, lens, at) in PLACES {
        for did in ALL {
            if lens.is_empty() && did != Did::Nothing {
                continue;
            }
            let what = format!("{place}, {did:?}");
            // `life` makes the end's segment too if the records end before it.
            let l = life(lens, did, 3);
            assert_eq!(l.end, at, "{what}");
            if lens.is_empty() {
                // The creating session made segment 0.
                assert!(l.disk.snapshot().contains_key(&seg(0)));
            }
            assert_eq!(l.writer.close().unwrap(), Some(at), "{what}");
            // It is synced, and so is all before it.
            let closed = l.disk.cut(|_, _| Kept::No);
            assert_eq!(bytes_at(&closed, at, CLOSE), bytes_at(&l.disk, at, CLOSE));
            let mut metas = vec![meta0()];
            let mut here = meta0();
            here.wal_start_lsn = at;
            (here.wal_start_prev, here.wal_start_prev_crc) = l.last;
            here.wal_ckpt_end = at;
            metas.extend((at > 0).then_some(here));
            for m in &metas {
                let mut after = Vec::new();
                for form in 0..4 {
                    let disk = closed.restart();
                    change(&disk, at, |b| match form {
                        0 => {}
                        1 => b[20..CLOSE].fill(0),
                        2 => b[50..CLOSE].fill(0x33),
                        _ => b[..CLOSE].fill(0),
                    });
                    let p = whole(&disk, m, &[m.boot_id]);
                    assert_eq!((p.end, p.unread.len()), (at, 0), "{what}");
                    let from = if m.wal_start_lsn == at { 0 } else { l.commits };
                    assert_eq!(p.frontier(), from, "{what}");
                    let facts = (p.last, p.records, p.markers.clone(), p.newest_boot);
                    // What lies behind the `Close` cannot be read.
                    let blind = disk.restart();
                    let own = seg(at - at % S);
                    blind.spoil("read_at", &own, at % S + CLOSE as u64);
                    for i in 1..4 {
                        blind.spoil("open", &seg(at - at % S + i * S), 0);
                    }
                    blind.spoil("list_dir", &dir().path(), 0);
                    let b = whole(&blind, m, &[m.boot_id]);
                    assert_eq!(b.end, at);
                    assert_eq!(b.unread.is_empty(), form == 0, "{what}: {:?}", b.unread);
                    looks += u64::from(form > 0);

                    let start = p.whole().unwrap().truncate_for_tests(&disk).unwrap();
                    if form == 0 {
                        assert!(start.boot > BOOT, "{what}: the next boot is {}", start.boot);
                    }
                    assert_eq!(disk.loose(), 0);
                    after.push((facts, start.at, start.frontier, disk.snapshot()));
                }
                for a in &after[1..] {
                    assert_eq!(a, &after[0], "{what}");
                }
                let left = bytes_at(&disk_with(&after[0].3), at, CLOSE);
                assert_eq!(left, [0; CLOSE], "{what}: the Close is there");
            }
        }
    }
    println!("{looks} looks");
    assert_eq!(looks, 3 * (5 * 4 * 2 + 1));
}

/// Two rooms (card T-0) held over a clean close: it waits for neither, and what they
/// were given for never comes behind it.
#[test]
fn a_room_held_over_the_close() {
    let l = life(&[200, 200], Did::Commit, 1);
    let admit = |n| {
        let txn = TxnId { boot: BOOT, n };
        let body = body(Did::Commit, 150);
        l.writer.admit(&Record { txn, body }).unwrap()
    };
    let (one, two) = (admit(2), admit(3));
    assert_eq!(l.writer.close().unwrap(), Some(l.end));
    let closed = l.disk.snapshot();
    let ts = l.commits + 1;
    let e = l.writer.append_admitted(one, || Ok(ts)).unwrap_err();
    assert!(matches!(&e, StoreError::Invalid(s) if s.contains("clean close")));
    drop(two);
    assert_eq!(l.writer.position().unwrap(), l.end);
    assert_eq!(l.disk.snapshot(), closed);
    let p = whole(&l.disk, &meta0(), &[0]);
    assert_eq!((p.end, p.frontier()), (l.end, l.commits));
}

fn disk_with(files: &ckpt_support::disk::Files) -> Disk {
    let mut files = files.clone();
    // A valid end at a segment's start leaves no file for it.
    for first in 0..3 {
        files
            .entry(seg(first * S))
            .or_insert_with(|| vec![0; S as usize]);
    }
    disk_of(&files)
}

/// A `Close` waives no check: not the coverage, by position or by ts, and it is
/// itself the witness of a loss before it.
#[test]
fn no_check_is_waived() {
    for (place, lens, at) in PLACES {
        if lens.is_empty() {
            continue;
        }
        let l = life(lens, Did::Commit, 2);
        l.writer.close().unwrap();
        for (end, ts, ok) in [(0, 0, true), (1, 0, false), (0, 1, false), (57, 0, false)] {
            let mut m = meta0();
            m.wal_ckpt_end = at + end;
            m.ts_ckpt_hi = l.commits + ts;
            let p = pass1(&l.disk, &m, &[0], NO_LIMIT).unwrap();
            let want = if ok { vec![] } else { vec![Cause::WalLoss] };
            assert_eq!(p.causes(), want, "{place}: {end} {ts}");
        }
        // The last commit does not read back.
        let disk = l.disk.restart();
        change(&disk, l.last.0 + 60, |b| b[0] ^= 1);
        let p = pass1(&disk, &meta0(), &[0], NO_LIMIT).unwrap();
        let witness = Witness {
            lsn: at,
            boot: BOOT,
            stamped: at,
        };
        let end = l.last.0;
        assert_eq!(p.causes(), [Cause::Lost { end, witness }], "{place}");
        assert_eq!((p.end, p.frontier()), (end, l.commits - 1));
        let e = p.whole().unwrap_err();
        assert_eq!(e.sqlstate(), Sqlstate::DataCorrupted);
        assert!(!p.proves(&meta0()));
    }
}

/// A `Close` whose boot id is older than another's of this file: the walk's last
/// record's, or that of a meta copy that the open has read. It stands where a newer
/// life's record was, and that life's next one is the witness.
#[test]
fn a_close_of_an_older_boot() {
    let old = life(&[200, 200], Did::Commit, 0);
    old.writer.close().unwrap();
    let close = bytes_at(&old.disk, 400, CLOSE);
    let p = whole(&old.disk, &meta0(), &[0]);
    let start = p.whole().unwrap().truncate_for_tests(&old.disk).unwrap();
    assert_eq!(start.boot, BOOT + 1);
    let mut s = Stream {
        disk: old.disk.clone(),
        at: start.at,
        puts: Vec::new(),
    };
    for ts in 3..=5 {
        s.commit(start.boot, ts, 150);
    }
    let after = s.puts[1];
    let lost = |end| Cause::Lost {
        end,
        witness: Witness {
            lsn: after.lsn,
            boot: start.boot,
            stamped: after.lsn,
        },
    };
    let back = s.disk.restart();
    change(&back, 400, |b| b[..CLOSE].copy_from_slice(&close));
    let causes = |boots: &[u32]| {
        let p = pass1(&back, &meta0(), boots, NO_LIMIT).unwrap();
        assert_eq!(p.end, 400);
        p.causes().to_vec()
    };
    // The newer life's meta is in hand, wherever in the list.
    assert_eq!(causes(&[0, start.boot]), [lost(400)]);
    assert_eq!(causes(&[start.boot, 0]), [lost(400)]);
    // No meta knows of that life: then the `Close` counts. Older ones, in serial
    // order, do not speak against it.
    assert_eq!(causes(&[0]), []);
    assert_eq!(causes(&[BOOT, u32::MAX, (1 << 31) + 3]), []);

    // The same against the record before it: the walk's last is the newer life's.
    let mut at_last = close;
    at_last[12..20].copy_from_slice(&after.lsn.to_le_bytes());
    at_last[20..28].copy_from_slice(&s.puts[0].lsn.to_le_bytes());
    at_last[28..32].copy_from_slice(&s.puts[0].crc.to_le_bytes());
    reseal(&mut at_last, &FILE);
    let back = s.disk.restart();
    change(&back, after.lsn, |b| b[..CLOSE].copy_from_slice(&at_last));
    let p = pass1(&back, &meta0(), &[0], NO_LIMIT).unwrap();
    let last = s.puts[2];
    let witness = Witness {
        lsn: last.lsn,
        boot: start.boot,
        stamped: last.lsn,
    };
    let end = after.lsn;
    assert_eq!(p.causes(), [Cause::Lost { end, witness }]);
}

/// Whether a `Close` stands at `at`, whole.
fn is_closed(disk: &Disk, at: u64) -> bool {
    let files = disk.snapshot();
    let Some(file) = files.get(&seg(at - at % S)) else {
        return false;
    };
    let mut want = file.get((at % S) as usize..).unwrap_or(&[]).to_vec();
    want.truncate(CLOSE);
    let have = want.clone();
    if want.len() < CLOSE || want[36] != 5 || want[12..20] != at.to_le_bytes() {
        return false;
    }
    reseal(&mut want, &FILE);
    want == have
}

/// Each act of a close fails, or the process dies in it: the error, no `Close` if
/// that was before its write, no second try; and what a power cut leaves then opens
/// with every acked commit.
#[test]
fn a_close_that_fails() {
    let mut rng = Rng(77);
    let mut states = 0;
    for (place, lens, at) in PLACES {
        for did in ALL {
            if lens.is_empty() && did != Did::Nothing {
                continue;
            }
            for dies in [false, true] {
                for n in 0.. {
                    let what = format!("{place}, {did:?}, act {n}, dies {dies}");
                    let l = life(lens, did, 2);
                    let before = l.disk.acts().len();
                    if dies {
                        l.disk.die_in(n);
                    } else {
                        l.disk.fail_in(n);
                    }
                    let done = l.writer.close();
                    let acts = l.disk.acts()[before..].to_vec();
                    if let Ok(got) = done {
                        assert_eq!((got, acts.len()), (Some(at), n), "{what}");
                        // The write of the `Close` and its sync end it.
                        assert!(acts[n - 2].starts_with("write_at"), "{acts:?}");
                        assert!(acts[n - 1].starts_with("sync_data"), "{acts:?}");
                        break;
                    }
                    let e = done.unwrap_err();
                    assert_eq!(e.sqlstate(), Sqlstate::IoError, "{what}: {e}");
                    let e = l.writer.close().unwrap_err();
                    assert_eq!(e.sqlstate(), Sqlstate::IoError, "{what}, again: {e}");
                    let e = append(&l.writer, 9, Did::Commit, 100, 99).unwrap_err();
                    assert_eq!(e.sqlstate(), Sqlstate::IoError, "{what}, an append: {e}");
                    let tried = l.disk.acts()[before..].len();
                    assert!(tried <= n + 1, "{what}: went on");
                    // The `Close` is written last.
                    let written = is_closed(&l.disk, at);
                    let wrote = acts.iter().filter(|a| a.starts_with("write_at")).count();
                    let own = usize::from(did != Did::Nothing && did != Did::Commit);
                    assert!(!written || wrote > own, "{what}: {acts:?}");
                    for keep in 0..6 {
                        states += 1;
                        let left = l.disk.cut(|_, _| match keep {
                            0 => Kept::No,
                            1 => Kept::Yes,
                            _ => Kept::Pieces(rng.next()),
                        });
                        let p = whole(&left, &meta0(), &[0]);
                        assert!(p.frontier() >= l.acked, "{what}: an ack is lost");
                        assert!(p.end <= at);
                        p.whole().unwrap().truncate_for_tests(&left).unwrap();
                        let again = whole(&left.restart(), &meta0(), &[0]);
                        assert_eq!(again.end, p.end, "{what}");
                    }
                }
            }
        }
    }
    println!("{states} states");
    assert!(states > 1000);
}

/// After a sync that failed there is no `Close`, and none is tried.
#[test]
fn a_stopped_writer_closes_nothing() {
    let l = life(&[200, 200], Did::Off, 0);
    // The segment's making is done: the write, then the sync that fails.
    l.writer.commit(400, CommitMode::Off).unwrap();
    l.disk.fail_in(0);
    assert!(l.writer.commit(400, CommitMode::On).is_err());
    let acts = l.disk.acts();
    let e = l.writer.close().unwrap_err();
    assert_eq!(e.sqlstate(), Sqlstate::IoError);
    assert_eq!(l.disk.acts(), acts);
    assert!(!is_closed(&l.disk, 400));
}

/// The end's segment has no file, or a short one: no `Close`, no error, and nothing
/// is made or lengthened. After it nothing is taken, as after any close.
#[test]
fn no_segment_for_the_close() {
    for did in ALL {
        for short in [None, Some(0), Some(57), Some(S as usize - 1)] {
            let l = life(&[256; 4], did, 0);
            if let Some(len) = short {
                l.disk.plant(&seg(S), vec![0; len]);
            }
            assert_eq!(l.writer.close().unwrap(), None, "{did:?} {short:?}");
            let files = l.disk.snapshot();
            assert_eq!(files.get(&seg(S)).map(Vec::len), short, "{did:?}");
            let e = append(&l.writer, 9, Did::Commit, 100, 99).unwrap_err();
            assert!(matches!(e, StoreError::Invalid(_)), "{e}");
            // Every commit was made durable all the same.
            let p = whole(&l.disk.cut(|_, _| Kept::No), &meta0(), &[0]);
            assert_eq!((p.end, p.frontier()), (S, l.commits));
        }
    }
}

/// The first writer of this boot in a segment syncs its file and its name before the
/// `Close` (§12.5); a second close, an append and a recycling are refused.
#[test]
fn a_life_that_appended_nothing() {
    let l = life(&[200, 200, 200], Did::Nothing, 0);
    let before = l.disk.acts().len();
    assert_eq!(l.writer.close().unwrap(), Some(600));
    let acts = l.disk.acts()[before..].to_vec();
    let write = acts.iter().position(|a| a.starts_with("write_at")).unwrap();
    for sync in [
        format!("sync_all {}", seg(0)),
        format!("sync_dir {}", dir().path()),
    ] {
        assert!(acts[..write].contains(&sync), "{acts:?}");
    }
    let count = l.disk.acts().len();
    for e in [
        l.writer.close().map(drop).unwrap_err(),
        append(&l.writer, 1, Did::Commit, 100, 9)
            .map(drop)
            .unwrap_err(),
        append(&l.writer, 1, Did::Chunk, 100, 9)
            .map(drop)
            .unwrap_err(),
    ] {
        assert!(matches!(e, StoreError::Invalid(_)), "{e}");
    }
    assert_eq!(l.disk.acts().len(), count);
}

// ------------------------------------------------------------ through an open

const SHAPE: Shape = Shape {
    seg: 4096,
    users: 30,
    writes: 6,
    prune: false,
};
const ON: Option<CommitMode> = Some(CommitMode::On);

fn open(disk: &Disk, past: &Past) -> Result<Session<Disk>, StoreError> {
    Session::open(&Arc::new(disk.clone()), SHAPE, &options(SHAPE.seg), past)
}

/// A store of a few commits that was closed, and its `Close`.
fn closed() -> (Disk, Past, u64) {
    let disk = disk_of(&new_store(SHAPE.seg));
    let s = Arc::new(open(&disk, &Past::default()).unwrap());
    s.commit(vec![Act::Make(1)], ON).unwrap();
    for i in 0..12 {
        let act = Act::Put(1, vec![i], false, vec![i; 120]);
        s.commit(vec![act], Some(CommitMode::Off)).unwrap();
        s.apply(false).unwrap();
        if i == 5 {
            s.checkpoint(|_, _| Ok(())).unwrap();
        }
    }
    let (past, at) = s.close();
    let at = at.unwrap().unwrap();
    // The power goes behind the close: every commit is there.
    (disk.cut(|_, _| Kept::No), past, at)
}

/// Both copies of the newest meta are damaged.
fn lose_newest_meta(disk: &Disk) {
    let k = judge::select(&disk.snapshot()).unwrap().0.ckpt_id;
    let places = [(1 + k % 2) * 4096, [1_048_576, 1_052_672][(k % 2) as usize]];
    disk.forge(PAGE_FILE, |b| {
        for at in places {
            b[at as usize + 9] ^= 1;
        }
    });
    assert!(judge::select(&disk.snapshot()).unwrap().0.ckpt_id < k);
}

/// The life after a close is cut at every write and sync of its open and its
/// commits, and may lose both copies of its boot checkpoint's meta: every open
/// succeeds, with every acked commit.
#[test]
fn the_next_life() {
    let (disk, before, at) = closed();
    let run = |i: usize| {
        let d = disk.restart();
        d.die_in(i);
        let mut past = before.clone();
        let mut booted = false;
        match open(&d, &before) {
            Err(e) => assert!(d.is_dead(), "{e}"),
            Ok(s) => {
                booted = true;
                assert_eq!(s.store.report.valid_end, at);
                s.judge(&before, true).unwrap();
                for n in 0..4 {
                    let act = Act::Put(1, vec![n], false, vec![n + 100; 90]);
                    if s.commit(vec![act], ON).is_err() {
                        break;
                    }
                }
                past = s.past();
            }
        }
        let acts = d.acts().len();
        let mut rng = Rng(i as u64);
        for keep in 0..4 {
            let left = d.cut(|_, _| match keep {
                0 => Kept::No,
                1 => Kept::Yes,
                _ => Kept::Pieces(rng.next()),
            });
            for lost in [false, true] {
                if lost && !booted {
                    continue;
                }
                let left = left.restart();
                if lost {
                    lose_newest_meta(&left);
                }
                let s = open(&left, &past)
                    .unwrap_or_else(|e| panic!("cut at act {i}, {keep}, {lost}: {e}"));
                assert_eq!(s.store.report.unread_wal.len(), 0);
                s.judge(&past, false).unwrap();
            }
        }
        acts
    };
    let acts = run(1 << 30);
    println!("{acts} acts, each the last");
    assert!(acts > 20);
    in_parallel(acts, run);
}

/// The `Close` comes back under the records of the life after it: XX001 with the
/// place, and nothing is written.
#[test]
fn an_old_close_comes_back() {
    let (disk, past, at) = closed();
    let s = open(&disk, &past).unwrap();
    let id = s.store.report.meta.identity;
    let first = at - at % u64::from(SHAPE.seg);
    let path = segment_path(WalDir::of(&id), first);
    let o = (at - first) as usize;
    // The store was cut behind the close, so its `Close` was there until this open.
    let old = closed_bytes(&closed().0, &path, o, &id);
    for n in 0..3 {
        let act = Act::Put(1, vec![n], false, vec![n + 100; 90]);
        s.commit(vec![act], ON).unwrap();
    }
    let past = s.past();
    drop(s);
    let sound = disk.restart();
    disk.forge(&path, |b| b[o..o + CLOSE].copy_from_slice(&old));
    let disk = disk.restart();
    let before = disk.snapshot();
    let e = open(&disk, &past).err().expect("it opened");
    assert_eq!(e.sqlstate().code(), "XX001", "{e}");
    let what = format!("synced records are lost behind the valid end {at}:");
    assert!(e.to_string().contains(&what), "{e}");
    assert_eq!(disk.acts(), [""; 0]);
    assert_eq!(disk.snapshot(), before);
    // Without it the store is sound.
    open(&sound, &past).unwrap().judge(&past, true).unwrap();
}

/// The `Close` at offset `o` of the segment file `path`.
fn closed_bytes(disk: &Disk, path: &str, o: usize, id: &nucleus_store::meta::Identity) -> Vec<u8> {
    let bytes = disk.snapshot()[path][o..o + CLOSE].to_vec();
    let mut again = bytes.clone();
    reseal(&mut again, id);
    assert_eq!((bytes[36], &again), (5, &bytes), "no Close");
    bytes
}

/// A store that a failure has poisoned writes no `Close`, whichever call failed.
#[test]
fn a_poisoned_store_closes_nothing() {
    let mut poisoned = 0;
    for n in 0.. {
        let (disk, past, _) = closed();
        let s = Arc::new(open(&disk, &past).unwrap());
        let act = Act::Put(1, vec![1], false, vec![9; 90]);
        s.commit(vec![act], ON).unwrap();
        s.apply(false).unwrap();
        disk.fail_in(n);
        if s.checkpoint(|_, _| Ok(())).is_ok() {
            break;
        }
        poisoned += 1;
        let at = s.store.checkpointer.side().writer().position().unwrap();
        let acts = disk.acts().len();
        let id = s.store.report.meta.identity;
        let (past, done) = s.close();
        assert!(done.is_err(), "act {n}");
        assert_eq!(
            disk.acts().len(),
            acts,
            "act {n}: a write after the failure"
        );
        let first = at - at % u64::from(SHAPE.seg);
        let file = &disk.snapshot()[&segment_path(WalDir::of(&id), first)];
        let there = file.get((at - first) as usize + 36);
        assert_ne!(there, Some(&5), "act {n}: a Close");
        let left = disk.cut(|_, _| Kept::No);
        open(&left, &past).unwrap().judge(&past, false).unwrap();
    }
    println!("{poisoned} failures");
    assert!(poisoned > 5);
}
