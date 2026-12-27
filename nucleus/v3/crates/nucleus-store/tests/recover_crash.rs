//! Card A-7d-C: lives of a WAL over the store's own writer. Each life opens by
//! pass 1, truncates, runs the boot checkpoint's part of the WAL, commits, and
//! ends in a crash; the next one must find every acked commit, in order, and
//! nothing that an earlier open had given up.
//!
//! The page file is a value here: a meta, and the commits its image holds.
//! A checkpoint is `flip`, `make_durable`, the new meta, `recycle_below`. Some lives
//! end in a clean close. Every one of these stores is sound, so no pass 1 of theirs
//! finds a witness behind its end (card A-7d-W2, I-WAL-WITNESS "the guard").
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod recover_support;

use std::collections::BTreeMap;

use nucleus_store::StoreError;
use nucleus_store::meta::Meta;
use nucleus_store::recover::scan::{Cause, Pass1, pass1};
use nucleus_store::recover::truncate::WriterStart;
use nucleus_store::wal::segment::create_wal;
use nucleus_store::wal::walk::{WalkStart, walk};
use nucleus_store::wal::writer::{CommitMode, Writer};
use nucleus_store::wal::{Body, Op, Record, TxnId};
use recover_support::{Disk, Kept, Rng, S, dir, meta0, seg};

/// A commit as the test made it: its content has a number of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Commit {
    ts: u64,
    id: u64,
    /// 0 for a `Commit`, else its chunks.
    chunks: u32,
    end: u64,
}

/// A meta with what its image holds.
#[derive(Clone)]
struct Image {
    meta: Meta,
    holds: Vec<Commit>,
}

/// What the runs did.
#[derive(Debug, Default)]
struct Seen {
    lives: u64,
    power_cuts: u64,
    cut_opens: u64,
    failed_acts: u64,
    rollbacks: u64,
    acked: u64,
    chunked: u64,
    crossed: u64,
    recycled: u64,
    hops: u64,
    /// Lives that ended in a `Close`, and pass 1s that ended at one.
    closes: u64,
    /// Of these, those with no segment for a `Close`.
    no_close: u64,
    at_close: u64,
    /// Pass 1s that met bytes of a record behind their end.
    tails: u64,
    /// Values that hold what a former life had at their very place.
    old_values: u64,
}

struct World {
    rng: Rng,
    disk: Disk,
    /// The WAL's files as the last open found them, given-up records included.
    old: BTreeMap<String, Vec<u8>>,
    /// The newest meta and the one before it.
    images: Vec<Image>,
    /// Every commit appended that no open has given up, by ts.
    truth: Vec<Commit>,
    /// The highest ts acked for a crash of any kind, and for one that leaves
    /// the page cache.
    on: u64,
    off: u64,
    /// What the next open must find.
    need: u64,
    next_id: u64,
    /// The end of the last walk, if the disk has not changed below it since.
    end: Option<u64>,
    /// A sync has failed: what an older meta's walk needs may be gone (§14,
    /// "Residual").
    lost: bool,
    seen: Seen,
}

/// The commits pass 2 would apply, read again by the test's own rules.
fn replay(disk: &Disk, p: &Pass1) -> Vec<Commit> {
    let mut out = Vec::new();
    let mut chunks: BTreeMap<(u32, u64), Vec<(u64, u32)>> = BTreeMap::new();
    let put = |ops: &[Op<'_>]| match ops {
        [Op::Put { key, .. }] => u64::from_le_bytes((*key).try_into().unwrap()),
        o => panic!("{o:?}"),
    };
    let start = WalkStart::from_meta(&p.meta);
    let w = walk(disk, dir(), S, &start, &mut |a| {
        let txn = (a.frame.txn.boot, a.frame.txn.n);
        let end = a.frame.lsn + u64::from(a.frame.len);
        match &a.record.body {
            Body::Commit { commit_ts, ops } if *commit_ts > p.meta.t => out.push(Commit {
                ts: *commit_ts,
                id: put(ops),
                chunks: 0,
                end,
            }),
            Body::Chunk { seq, ops } => chunks.entry(txn).or_default().push((put(ops), *seq)),
            Body::CommitMarker { commit_ts, nchunks } if *commit_ts > p.meta.t => {
                assert_eq!(p.markers.get(&txn), Some(commit_ts), "a marker is missing");
                let parts = chunks.remove(&txn).unwrap_or_default();
                let id = parts.first().expect("a marker without a chunk").0;
                // Every chunk, in order, of this transaction alone.
                let want: Vec<_> = (0..*nchunks).map(|seq| (id, seq)).collect();
                assert_eq!(parts, want, "transaction {txn:?} at {commit_ts}");
                out.push(Commit {
                    ts: *commit_ts,
                    id,
                    chunks: *nchunks,
                    end,
                });
            }
            _ => {}
        }
        Ok(())
    })
    .unwrap();
    assert_eq!((w.valid_end(), w.last), (Some(p.end), p.last));
    assert_eq!(
        out.last().map_or(p.meta.t, |c| c.ts).max(p.meta.t),
        p.frontier()
    );
    out
}

impl World {
    fn new(seed: u64) -> World {
        let disk = Disk::default();
        create_wal(&disk, dir(), S).unwrap();
        World {
            rng: Rng(seed),
            disk,
            old: BTreeMap::new(),
            images: vec![Image {
                meta: meta0(),
                holds: Vec::new(),
            }],
            truth: Vec::new(),
            on: 0,
            off: 0,
            need: 0,
            next_id: 1,
            end: None,
            lost: false,
            seen: Seen::default(),
        }
    }

    /// Pass 1 from the newest meta: whole, and the commits it gives are the
    /// truth up to some ts at or above every acked one.
    fn recover(&mut self) -> Pass1 {
        let image = self.images.last().unwrap().clone();
        let boots: Vec<u32> = self.images.iter().map(|i| i.meta.boot_id).collect();
        let p = pass1(&self.disk, &image.meta, &boots, u64::MAX).unwrap();
        assert!(p.whole().is_ok(), "no damage was done: {}", p.report());
        assert_eq!(p.unread, []);
        self.behind(p.end);
        self.old = self.disk.snapshot();
        if let Some(end) = self.end {
            assert_eq!(p.end, end, "the valid end moved");
        }
        let mut found: BTreeMap<u64, Commit> = image.holds.iter().map(|c| (c.ts, *c)).collect();
        for c in replay(&self.disk, &p) {
            // §9.1: one key and ts, one value.
            let had = found.insert(c.ts, c);
            assert!(had.is_none_or(|h| h == c), "{had:?} and {c:?}");
        }
        let found: Vec<Commit> = found.into_values().collect();
        assert!(found.len() <= self.truth.len(), "a commit came back");
        assert_eq!(found, self.truth[..found.len()], "not a prefix");
        let last = found.last().map_or(0, |c| c.ts);
        assert!(
            last >= self.need,
            "acked {} and recovered to {last}",
            self.need
        );
        assert_eq!(p.frontier(), last);
        self.truth = found;
        p
    }

    /// Counts what lies at the valid end and behind it.
    fn behind(&mut self, end: u64) {
        let files = self.disk.snapshot();
        let Some(bytes) = files.get(&seg(end - end % S)) else {
            return;
        };
        let Some(rest) = bytes.get((end % S) as usize..) else {
            return;
        };
        let close = rest.len() >= 57 && rest[36] == 5 && rest[12..20] == end.to_le_bytes();
        self.seen.at_close += u64::from(close);
        self.seen.tails += u64::from(!close && rest.iter().any(|b| *b != 0));
    }

    /// A crash; half of them cut the power.
    fn crash(&mut self) {
        if self.rng.one_in(2) {
            self.seen.power_cuts += 1;
            // What an `off` ack said holds for the page cache alone.
            self.off = 0;
            self.need = self.on;
            let style = self.rng.below(4);
            let rng = &mut self.rng;
            self.disk = self.disk.cut(|_, _| match (style, rng.below(3)) {
                (0, _) | (1, 0) => Kept::No,
                (2, _) | (1, 1) => Kept::Yes,
                _ => Kept::Pieces(rng.next()),
            });
        } else {
            self.disk = self.disk.restart();
            self.need = self.on.max(self.off);
        }
    }

    fn life(&mut self, opens_cut: bool) {
        self.seen.lives += 1;
        // Both copies of the newest meta are lost: the one before it opens.
        if self.images.len() > 1 && !self.lost && self.rng.one_in(6) {
            self.images.pop();
            self.end = None;
            self.seen.rollbacks += 1;
        }
        let mut start = None;
        while start.is_none() {
            let p = self.recover();
            if p.meta.boot_id < p.newest_boot.unwrap_or(0) {
                self.seen.crossed += 1;
            }
            // Nothing is loose: from here on no cut moves the end.
            self.end = (self.disk.loose() == 0 && !self.lost).then_some(p.end);
            if opens_cut && self.rng.one_in(2) {
                self.disk.die_in(self.rng.below(8) as usize);
            } else if self.rng.one_in(12) {
                self.disk.fail_in(self.rng.below(6) as usize);
            }
            match p.whole().unwrap().truncate_for_tests(&self.disk) {
                Ok(s) => start = Some(s),
                Err(e) => {
                    assert!(matches!(e, StoreError::Env(_)), "{e}");
                    self.seen.cut_opens += 1;
                    self.lost |= !self.disk.is_dead();
                    self.crash();
                }
            }
        }
        self.end = None;
        let acts = 5 + self.rng.below(120) as usize;
        match self.rng.below(8) {
            0 => self.disk.fail_in(acts),
            _ => self.disk.die_in(acts),
        }
        if let Err(e) = self.session(start.unwrap()) {
            assert!(matches!(e, StoreError::Env(_)), "{e}");
            if !self.disk.is_dead() {
                self.lost = true;
                self.seen.failed_acts += 1;
            }
        }
        self.crash();
    }

    fn session(&mut self, start: WriterStart) -> Result<(), StoreError> {
        let disk = self.disk.clone();
        let w: Writer<&Disk> =
            Writer::new(&disk, dir(), S, start.boot, start.at, start.frontier, 2048)?;
        self.checkpoint(&w, start.boot, start.frontier)?;
        let mut open: Vec<(u64, u64, u32)> = Vec::new();
        let mut n = 0;
        loop {
            match self.rng.below(16) {
                0..=5 => {
                    n += 1;
                    let id = self.id();
                    let end = self.commit(&w, start.boot, n, id, None)?;
                    self.ack(&w, end)?;
                }
                6 | 7 if open.len() < 3 => {
                    n += 1;
                    let id = self.id();
                    self.chunk(&w, start.boot, n, id, 0)?;
                    open.push((n, id, 1));
                }
                8..=10 if !open.is_empty() => {
                    let i = self.rng.below(open.len() as u64) as usize;
                    let (n, id, seq) = open[i];
                    self.chunk(&w, start.boot, n, id, seq)?;
                    open[i].2 += 1;
                }
                11 | 12 if !open.is_empty() => {
                    let i = self.rng.below(open.len() as u64) as usize;
                    let (n, id, chunks) = open.remove(i);
                    let end = self.commit(&w, start.boot, n, id, Some(chunks))?;
                    self.seen.chunked += 1;
                    self.ack(&w, end)?;
                }
                13 => {
                    w.write_ready()?;
                }
                14 => {
                    // Any T that is applied: a commit's, or the last flip's.
                    let least = self.images.last().unwrap().meta.t;
                    let at = self.truth.iter().map(|c| c.ts).filter(|t| *t >= least);
                    let at: Vec<u64> = at.collect();
                    if !at.is_empty() {
                        let t = at[self.rng.below(at.len() as u64) as usize];
                        self.checkpoint(&w, start.boot, t)?;
                    }
                }
                15 if self.rng.one_in(4) => {
                    // The clean close: every commit is durable, and nothing more is
                    // taken.
                    let at = w.position()?;
                    let closed = w.close()?;
                    // Only at a segment's start can the file be missing.
                    assert!(closed == Some(at) || closed.is_none() && at % S == 0);
                    self.seen.no_close += u64::from(closed.is_none());
                    self.on = self.truth.last().map_or(0, |c| c.ts);
                    self.seen.closes += 1;
                    let late = self.truth.len();
                    let id = self.id();
                    let e = self.commit(&w, start.boot, n + 1, id, None).unwrap_err();
                    assert!(matches!(e, StoreError::Invalid(_)), "{e}");
                    assert_eq!(self.truth.len(), late);
                    return Ok(());
                }
                _ => {}
            }
        }
    }

    fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    /// A value whose record is short, middling, or as long as one may be; the record
    /// goes to `at` or, by a hop, to the next segment. One in three holds the bytes
    /// that stood at the value's own place when the last open came: there a torn
    /// write leaves a former life's records behind the end, each in its right place.
    fn value(&mut self, at: u64) -> Vec<u8> {
        let len = match self.rng.below(4) {
            0 => 0,
            1 => 150,
            _ => self.rng.below(151),
        };
        if len > 0 && self.rng.one_in(3) {
            // The header, the op's fields and an 8-byte key lie before the value.
            let hops = at % S + 83 + len + 58 > S;
            let from = if hops { at - at % S + S } else { at } + 83;
            let file = self.old.get(&seg(from - from % S));
            let o = (from % S) as usize;
            if let Some(old) = file.and_then(|f| f.get(o..o + len as usize)) {
                self.seen.old_values += u64::from(old.iter().any(|b| *b != 0));
                return old.to_vec();
            }
        }
        let fill = if self.rng.one_in(3) {
            0
        } else {
            self.rng.next() as u8
        };
        vec![fill; len as usize]
    }

    fn chunk(
        &mut self,
        w: &Writer<&Disk>,
        boot: u32,
        n: u64,
        id: u64,
        seq: u32,
    ) -> Result<(), StoreError> {
        let (key, value) = (id.to_le_bytes(), self.value(w.position()? + 4));
        let ops = vec![put(&key, &value)];
        let body = Body::Chunk { seq, ops };
        let txn = TxnId { boot, n };
        w.append_chunk(&Record { txn, body })?;
        Ok(())
    }

    fn commit(
        &mut self,
        w: &Writer<&Disk>,
        boot: u32,
        n: u64,
        id: u64,
        chunks: Option<u32>,
    ) -> Result<u64, StoreError> {
        let (key, value) = (id.to_le_bytes(), self.value(w.position()?));
        let commit_ts = 1;
        let body = match chunks {
            None => Body::Commit {
                commit_ts,
                ops: vec![put(&key, &value)],
            },
            Some(nchunks) => Body::CommitMarker { commit_ts, nchunks },
        };
        let txn = TxnId { boot, n };
        let ts = self.truth.last().map_or(0, |c| c.ts) + 1 + self.rng.below(3);
        let (done, ts) = w.append_commit(&Record { txn, body }, || Ok(ts))?;
        self.seen.hops += u64::from(done.segment_end.is_some());
        self.truth.push(Commit {
            ts,
            id,
            chunks: chunks.unwrap_or(0),
            end: done.end,
        });
        Ok(done.end)
    }

    /// Asks for an ack now and then. A commit that is acked acks those before
    /// it, for what the frontier says.
    fn ack(&mut self, w: &Writer<&Disk>, end: u64) -> Result<(), StoreError> {
        let mode = match self.rng.below(3) {
            0 => return Ok(()),
            1 => CommitMode::Off,
            _ => CommitMode::On,
        };
        w.commit(end, mode)?;
        let ts = self.truth.last().unwrap().ts;
        match mode {
            CommitMode::On => self.on = ts,
            CommitMode::Off => self.off = ts,
        }
        self.seen.acked += 1;
        Ok(())
    }

    fn checkpoint(&mut self, w: &Writer<&Disk>, boot: u32, t: u64) -> Result<(), StoreError> {
        w.flip_begins()?;
        let cut = w.flip(t)?;
        w.make_durable(&cut)?;
        // The meta's own write: the disk may die in it.
        nucleus_env::Env::sync_dir(&self.disk, "")?;
        let before = self.images.last().unwrap().meta.clone();
        let mut meta = before.clone();
        meta.ckpt_id += 1;
        meta.epoch += 1;
        meta.boot_id = boot;
        meta.t = t;
        meta.wal_start_lsn = cut.start;
        meta.wal_start_prev = cut.start_prev;
        meta.wal_start_prev_crc = cut.start_prev_crc;
        meta.wal_ckpt_end = cut.ckpt_end;
        meta.ts_ckpt_hi = cut.ts_hi;
        // The image: all up to T, and some of what is above it (I-CKPT-AT-T).
        let mut holds = self.truth.clone();
        holds.retain(|c| c.ts <= t || self.rng.one_in(2));
        self.images.push(Image { meta, holds });
        if self.images.len() > 2 {
            self.images.remove(0);
        }
        // Every byte below the cut is durable, so its commits are as good as
        // acked.
        self.on = self.on.max(cut.ts_hi);
        let names = self.disk.acts().len();
        w.recycle_below(before.wal_start_lsn)?;
        self.seen.recycled += (self.disk.acts().len() - names) as u64 / 2;
        Ok(())
    }
}

fn put<'a>(key: &'a [u8], value: &'a [u8]) -> Op<'a> {
    Op::Put {
        tree_id: 1,
        key,
        key_changed: false,
        value,
        before: None,
    }
}

/// How many worlds each test runs, if `CRASH_WORLDS` does not say.
const WORLDS: u64 = 3000;

fn number() -> u64 {
    std::env::var("CRASH_WORLDS").map_or(WORLDS, |n| n.parse().unwrap())
}

fn worlds(part: u64, opens_cut: bool) {
    let mut sum = Seen::default();
    for seed in 0..number() {
        let mut w = World::new(part << 32 | seed);
        for _ in 0..7 {
            w.life(opens_cut);
        }
        w.recover();
        sum.lives += w.seen.lives;
        sum.power_cuts += w.seen.power_cuts;
        sum.cut_opens += w.seen.cut_opens;
        sum.failed_acts += w.seen.failed_acts;
        sum.rollbacks += w.seen.rollbacks;
        sum.acked += w.seen.acked;
        sum.chunked += w.seen.chunked;
        sum.crossed += w.seen.crossed;
        sum.recycled += w.seen.recycled;
        sum.hops += w.seen.hops;
        sum.closes += w.seen.closes;
        sum.no_close += w.seen.no_close;
        sum.at_close += w.seen.at_close;
        sum.tails += w.seen.tails;
        sum.old_values += w.seen.old_values;
    }
    println!("{sum:?}");
    let all = [
        sum.power_cuts,
        sum.failed_acts,
        sum.rollbacks,
        sum.acked,
        sum.chunked,
        sum.crossed,
        sum.recycled,
        sum.hops,
        sum.closes,
        sum.at_close,
        sum.tails,
        sum.old_values,
    ];
    assert!(all.iter().all(|n| *n > WORLDS / 20), "too tame: {sum:?}");
}

#[test]
fn no_acked_commit_is_lost() {
    worlds(1, false);
}

#[test]
fn nor_when_opens_are_cut() {
    worlds(2, true);
}

/// Damage of a synced WAL, after such lives: below the flip it is always
/// refused; nothing a salvage serves is wrong, and nothing is written. Behind the
/// flip a witness names it, if a record is left that can (card A-7d-W2); the counts
/// say how many acked commits went in silence, before that card and now.
#[test]
fn damage_is_named_or_behind_the_flip() {
    let (mut refused, mut short, mut same) = (0u64, 0u64, 0u64);
    // Damages behind the flip that lost an acked commit: named, and silent.
    let mut acks = [0u64; 2];
    let (mut lost, mut healed) = (0u64, 0u64);
    let mut kinds: BTreeMap<&'static str, u64> = BTreeMap::new();
    let worlds = number();
    for seed in 0..worlds {
        let mut w = World::new(3 << 32 | seed);
        for _ in 0..3 {
            w.life(false);
        }
        w.disk = w.disk.cut(|_, _| Kept::Yes);
        w.need = w.on;
        let good = w.recover();
        let all = replay(&w.disk, &good);
        for _ in 0..8 {
            let disk = w.disk.restart();
            let names: Vec<String> = disk.snapshot().into_keys().collect();
            let name = &names[w.rng.below(names.len() as u64) as usize];
            let (at, len) = (w.rng.below(S) as usize, 1 + w.rng.below(200) as usize);
            let from = w.rng.below(S) as usize;
            let how = w.rng.below(6);
            match how {
                0 => disk.lose(name),
                1 => disk.forge(name, |b| b.truncate(at)),
                2 => disk.forge(name, |b| {
                    let to = b.len().min(at + len);
                    b[at.min(to)..to].fill(0);
                }),
                3 => disk.forge(name, |b| {
                    if at < b.len() {
                        b[at] ^= 1 << (len % 8);
                    }
                }),
                // Bytes of the same file, moved: old records among them.
                4 => disk.forge(name, |b| {
                    if at.max(from) + len < b.len() {
                        b.copy_within(from..from + len, at);
                    }
                }),
                // Another segment's bytes.
                _ => {
                    let other = &names[w.rng.below(names.len() as u64) as usize];
                    let bytes = disk.snapshot()[other].clone();
                    disk.forge(name, |b| *b = bytes);
                }
            }
            let before = disk.snapshot();
            let p = pass1(&disk, &good.meta, &[], u64::MAX).unwrap();
            assert_eq!(disk.snapshot(), before);
            assert_eq!(disk.acts(), Vec::<String>::new());
            if p.end > good.end {
                // A power cut had torn the last record and left old bytes where it has
                // zeros: zeros there complete it. It is the writer's own, and no ack
                // was given for it.
                let last = p.last.map(|l| l.lsn);
                let what = format!("seed {seed}, damage {how}: from {} to {}", good.end, p.end);
                assert_eq!((how, last), (2, Some(good.end)), "{what}");
                assert_eq!(p.records, good.records + 1, "{what}");
                healed += 1;
                continue;
            }
            for c in p.causes() {
                let kind = match c {
                    Cause::StartSegmentMissing => "start",
                    Cause::ShortSegment { .. } => "short",
                    Cause::Splice { .. } => "splice",
                    Cause::Malformed { .. } => "malformed",
                    Cause::WalLoss => "loss",
                    Cause::Lost { end, .. } => {
                        assert_eq!((*end, p.causes().len()), (p.end, 1));
                        "witness"
                    }
                    c => panic!("{c:?}"),
                };
                *kinds.entry(kind).or_default() += 1;
            }
            // What is served is a prefix, whatever was found.
            let kept: Vec<&Commit> = all.iter().filter(|c| c.end <= p.end).collect();
            let markers = kept.iter().filter(|c| c.chunks > 0).count();
            assert_eq!(p.markers.len(), markers);
            assert_eq!(p.frontier(), kept.last().map_or(good.meta.t, |c| c.ts));
            let witness = matches!(p.causes(), [Cause::Lost { .. }]);
            if p.reaches(&good.meta) && p.end < good.end && (witness || p.causes().is_empty()) {
                acks[usize::from(!witness)] += u64::from(p.frontier() < w.need);
            }
            lost += u64::from(witness);
            if p.whole().is_err() {
                refused += 1;
                continue;
            }
            assert!(p.reaches(&good.meta), "below the flip: {}", p.report());
            if p.end == good.end {
                same += 1;
            } else {
                short += 1;
            }
        }
    }
    println!(
        "{refused} refused {kinds:?}, {short} cut behind the flip, {same} untouched; behind the \
         flip, with an acked commit lost: {} named by a witness, {} in silence; {healed} torn records completed",
        acks[0], acks[1]
    );
    assert!(refused > worlds && short + lost > worlds / 10);
    assert!(short > worlds / 40 && acks[0] > acks[1]);
}
