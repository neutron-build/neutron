//! Card A-7d-E: the read-write open over a real store. Lives of a store of several
//! trees, over the store's own writer and checkpointer, end in a close, a dead
//! process, a failed call or a power cut, at any call, those of the open itself
//! among them; what comes back is held to the history and read twice, through the
//! store and from the bytes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod ckpt_support;
mod open_support;
mod recover_support;

use std::sync::Arc;

use ckpt_support::disk::Files;
use ckpt_support::{in_parallel, judge};
use nucleus_store::wal::writer::CommitMode;
use open_support::{Act, Past, Session, Shape, both_whole, disk_of, new_store, options};
use recover_support::{Disk, Kept, Loose, Rng};

/// An act that no run reaches.
const NEVER: usize = 1 << 40;

const SMALL: Shape = Shape {
    seg: 4096,
    users: 30,
    writes: 6,
    prune: false,
};

fn open(disk: &Disk, shape: Shape, past: &Past) -> Result<Session<Disk>, String> {
    let env = Arc::new(disk.clone());
    Session::open(&env, shape, &options(shape.seg), past).map_err(|e| format!("{e:?}"))
}

/// What the device holds, whatever the process sees.
fn held(disk: &Disk) -> Files {
    disk.cut(|_, _| Kept::No).snapshot()
}

/// The first store of all: made, closed, opened, used, closed and opened.
#[test]
fn close_and_open() {
    let mut disk = disk_of(&new_store(16384));
    let shape = Shape {
        seg: 16384,
        ..SMALL
    };
    let mut rng = Rng(1);
    let mut past = Past::default();
    let mut n = 0;
    let (mut chains, mut pages) = (0, 0);
    for round in 0..12 {
        let s = Arc::new(open(&disk, shape, &past).unwrap());
        s.judge(&past, true).unwrap();
        assert_eq!(s.store.report.frontier, past.history.len() as u64);
        let i = s.judge_bytes(&held(&disk), &past, true).unwrap();
        (chains, pages) = (i.chains, i.pages);
        for _ in 0..25 {
            n += 1;
            s.commit(s.draw(&mut rng, n), Some(CommitMode::On)).unwrap();
            s.apply(false).unwrap();
        }
        if round % 3 == 1 {
            s.checkpoint(|_, _| Ok(())).unwrap();
        }
        let (closed, at) = s.close();
        at.unwrap().unwrap();
        past = closed;
        disk = disk.restart();
    }
    println!(
        "{chains} chains, {pages} pages, {} commits",
        past.history.len()
    );
    assert!(chains > 20 && pages > 100);
}

/// Which way a session ended, and the disk the next one finds.
fn after(disk: &Disk, rng: &mut Rng, power: bool) -> Disk {
    if !power {
        return disk.restart();
    }
    match rng.below(4) {
        0 => disk.cut(|_, _| Kept::No),
        1 => disk.cut(|_, _| Kept::Yes),
        _ => disk.cut(|_, _| match rng.below(4) {
            0 => Kept::Pieces(rng.next()),
            1 => Kept::No,
            _ => Kept::Yes,
        }),
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct Seen {
    lives: u64,
    opens: u64,
    cut_opens: u64,
    failed_calls: u64,
    power_cuts: u64,
    kills: u64,
    /// Restarts after a failed call, with no power cut between.
    lies: u64,
    closes: u64,
    /// Lives that ended in a `Close`, and tries of one that failed.
    clean: u64,
    not_closed: u64,
    commits: u64,
    replayed: u64,
    lost: u64,
    checkpoints: u64,
    chains: u64,
    most_pages: u64,
}

impl Seen {
    fn add(&mut self, o: &Seen) {
        self.lives += o.lives;
        self.opens += o.opens;
        self.cut_opens += o.cut_opens;
        self.failed_calls += o.failed_calls;
        self.power_cuts += o.power_cuts;
        self.kills += o.kills;
        self.lies += o.lies;
        self.closes += o.closes;
        self.clean += o.clean;
        self.not_closed += o.not_closed;
        self.commits += o.commits;
        self.replayed += o.replayed;
        self.lost += o.lost;
        self.checkpoints += o.checkpoints;
        self.chains += o.chains;
        self.most_pages = self.most_pages.max(o.most_pages);
    }
}

/// A store's lives.
struct World {
    rng: Rng,
    shape: Shape,
    disk: Disk,
    past: Past,
    /// The disk kept its page cache since `past` was written down.
    cached: bool,
    /// A call failed, a sync perhaps, and no power cut came since: the device may
    /// lack what the process reads.
    lied: bool,
    n: u64,
    /// The WAL's bytes as the last open found them.
    old: Vec<u8>,
    seen: Seen,
}

/// Fills one long value in three of `acts` with whole records of the store's own WAL.
fn with_old_records(acts: &mut [Act], old: &[u8], rng: &mut Rng) {
    for act in acts {
        if let Act::Put(_, _, _, value) = act
            && value.len() > 80
            && old.len() > value.len()
            && rng.one_in(3)
        {
            let from = rng.below((old.len() - value.len()) as u64) as usize;
            // The first bytes number the value.
            let len = value.len() - 8;
            value[8..].copy_from_slice(&old[from..from + len]);
        }
    }
}

impl World {
    fn new(seed: u64, shape: Shape, files: &Files) -> World {
        World {
            rng: Rng(seed),
            shape,
            disk: disk_of(files),
            past: Past::default(),
            cached: true,
            lied: false,
            n: seed << 24,
            old: Vec::new(),
            seen: Seen::default(),
        }
    }

    /// The session on `self.disk` has ended, by an error if `failed`. What a failed
    /// sync covered is on no device, and after a mere restart the next open still
    /// reads it (S-STORE §14, "What an open may trust").
    fn end(&mut self, failed: bool) {
        let lied = failed && !self.disk.is_dead();
        let power = self.rng.one_in(2);
        self.seen.lies += u64::from(lied && !power);
        self.lied = !power && (lied || self.lied);
        if power {
            self.seen.power_cuts += 1;
            self.cached = false;
        } else if failed {
            self.seen.kills += 1;
        } else {
            self.seen.closes += 1;
        }
        self.disk = after(&self.disk, &mut self.rng, power);
    }

    /// Trouble within the next `n` acts, or none; the act it comes at.
    fn trouble(&mut self, n: u64) -> usize {
        let at = self.rng.below(n) as usize;
        match self.rng.below(4) {
            0 | 1 => self.disk.die_in(at),
            2 => self.disk.fail_in(at),
            _ => return NEVER,
        }
        self.disk.acts().len() + at
    }

    /// Opens until an open succeeds, and judges what it gave.
    fn open(&mut self) -> Result<Arc<Session<Disk>>, String> {
        self.old.clear();
        for (name, bytes) in self.disk.snapshot() {
            if name.ends_with(".log") {
                self.old.extend(bytes);
            }
        }
        for tries in 0.. {
            let trouble = if tries < 6 && self.rng.one_in(2) {
                self.trouble(60)
            } else {
                NEVER
            };
            match open(&self.disk, self.shape, &self.past) {
                Ok(s) => {
                    if self.disk.acts().len() > trouble {
                        return Err("it returned, and a call of its own failed".into());
                    }
                    self.disk.die_in(NEVER);
                    self.disk.fail_in(NEVER);
                    self.seen.opens += 1;
                    self.seen.replayed += s.store.report.replayed.commits;
                    s.judge(&self.past, self.cached)
                        .map_err(|e| format!("an open: {e}"))?;
                    let i = s
                        .judge_bytes(&held(&self.disk), &self.past, !self.lied)
                        .map_err(|e| format!("its image: {e}"))?;
                    self.lied = false;
                    self.seen.chains += i.chains as u64;
                    self.seen.most_pages = self.seen.most_pages.max(i.pages as u64);
                    self.seen.lost += self.past.history.len() as u64 - s.store.report.frontier;
                    return Ok(Arc::new(s));
                }
                Err(e) if e.contains("injected") || e.contains("Stopped") => {
                    self.seen.cut_opens += 1;
                    if !self.disk.is_dead() {
                        self.seen.failed_calls += 1;
                    }
                    self.end(true);
                    both_whole(&self.disk.snapshot())?;
                }
                Err(e) => return Err(format!("the open: {e}")),
            }
        }
        unreachable!()
    }

    /// One life: an open, a run of commits, applies and checkpoints, an end.
    fn life(&mut self, steps: u64) -> Result<(), String> {
        let s = self.open()?;
        self.seen.lives += 1;
        if self.rng.below(4) > 0 {
            self.trouble(steps * 6);
        }
        let mut run = || -> Result<(), nucleus_store::StoreError> {
            for _ in 0..1 + self.rng.below(steps) {
                match self.rng.below(12) {
                    0..=5 => {
                        self.n += 1;
                        let mut acts = s.draw(&mut self.rng, self.n);
                        with_old_records(&mut acts, &self.old, &mut self.rng);
                        let mode = match self.rng.below(4) {
                            0 => None,
                            1 => Some(CommitMode::Off),
                            _ => Some(CommitMode::On),
                        };
                        s.commit(acts, mode)?;
                        self.seen.commits += 1;
                    }
                    6..=9 => drop(s.apply(self.rng.one_in(3))?),
                    10 => while s.apply(false)? {},
                    _ => {
                        let (seed, n) = (self.rng.next(), self.n);
                        self.n += 20;
                        s.checkpoint(move |s, at| {
                            let mut rng = Rng(seed ^ at as u64);
                            if rng.one_in(2) {
                                s.apply(rng.one_in(2))?;
                            }
                            if rng.one_in(2) {
                                let acts = s.draw(&mut rng, n + 1 + at as u64);
                                let mode = [None, Some(CommitMode::On)][rng.below(2) as usize];
                                s.commit(acts, mode)?;
                            }
                            Ok(())
                        })?;
                        self.seen.checkpoints += 1;
                    }
                }
            }
            Ok(())
        };
        let mut out = run();
        self.past = s.past();
        self.cached = true;
        // Two lives in three end in a clean close, or try to after a failure.
        if self.rng.below(3) > 0 {
            let was = out.is_ok();
            let seg = u64::from(self.shape.seg);
            let end = s.store.checkpointer.side().writer().position();
            // Only a WAL that ends with its segment can have no place for a `Close`.
            let full = end.is_ok_and(|end| end % seg == 0);
            let (past, closed) = s.close();
            match closed {
                Ok(at) if !was || (at.is_none() && !full) => {
                    return Err(format!("a close after {out:?}: {at:?}"));
                }
                Ok(_) => self.seen.clean += 1,
                Err(e) => {
                    self.seen.not_closed += 1;
                    out = Err(e);
                }
            }
            self.past = past;
        }
        if let Err(e) = &out {
            let said = format!("{e:?}");
            if !said.contains("injected") && !said.contains("Stopped") {
                return Err(format!("a life: {said}"));
            }
        }
        self.end(out.is_err());
        Ok(())
    }
}

impl World {
    /// One life of `n` commits, applied and never checkpointed, that ends with a
    /// dead process: more for pass 2 than the pool holds.
    fn commits(&mut self, n: u64) -> Result<(), String> {
        let s = self.open()?;
        let mut writes = 0;
        for i in 0..n {
            let acts = s.draw(&mut self.rng, self.n + i);
            writes += acts.len();
            s.commit(acts, Some(CommitMode::On)).unwrap();
            s.apply(false).unwrap();
        }
        assert!(writes > 4 * n as usize);
        self.past = s.past();
        self.cached = true;
        drop(s);
        self.disk = self.disk.restart();
        Ok(())
    }
}

/// The shapes of the lives, by seed.
fn shape(seed: u64) -> Shape {
    Shape {
        seg: [4096, 16384, 32768, 1024][seed as usize % 4],
        users: [12, 60, 400][seed as usize % 3],
        writes: [4, 12][seed as usize / 2 % 2],
        prune: seed % 5 < 2,
    }
}

fn runs(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

/// Random lives: any mix of commits, applies out of order, checkpoints with
/// commits beside them, clean closes, failed calls, dead processes and power cuts,
/// the opens' and the closes' own calls included. Not one open finds a witness: each
/// of these stores is sound (I-WAL-WITNESS, "the guard"; mutant
/// STAMP-OLD-BOOT-COUNTS).
#[test]
fn lives() {
    let n = runs("OPEN_LIVES", 120);
    let stores: Vec<Files> = (0..4).map(|s| new_store(shape(s).seg)).collect();
    let got = in_parallel(n, |seed| {
        let mut w = World::new(seed as u64, shape(seed as u64), &stores[seed % 4]);
        for life in 0..12 {
            w.life(40)
                .map_err(|e| format!("seed {seed}, life {life}: {e}"))?;
        }
        Ok::<_, String>(w.seen)
    });
    let mut all = Seen::default();
    let mut wrong = Vec::new();
    for g in got {
        match g {
            Ok(s) => all.add(&s),
            Err(e) => wrong.push(e),
        }
    }
    println!("lives: {all:?}; wrong {}", wrong.len());
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(8)]);
    assert!(all.clean > 2 * n as u64 && all.not_closed > n as u64);
}

/// Every act of an open is its last, or fails; then the machine stops, by a dead
/// process or a power cut that keeps none, all or some of what was loose; the next
/// open is cut too, and the third gives everything back (I-REPLAY-IDEM). The base
/// disks are lives that ended.
#[test]
fn every_act_of_an_open() {
    let n = runs("OPEN_BASES", 6);
    let stores: Vec<Files> = (0..4).map(|s| new_store(shape(s).seg)).collect();
    let got = in_parallel(n, |seed| {
        let seed = seed as u64;
        let big = seed % 6 == 5;
        let like = if big { 1 } else { seed };
        let mut w = World::new(seed + 7000, shape(like), &stores[like as usize % 4]);
        if big {
            w.shape.users = 400;
            w.shape.writes = 12;
            w.commits(90)?;
        } else {
            // A base has something to replay.
            while w.seen.lives < 2 || replays(&w) < 8 {
                w.life(30)?;
            }
        }
        first_open(&w).map(|n| (w, n))
    });
    let mut bases = Vec::new();
    let mut wrong = Vec::new();
    for (seed, base) in got.into_iter().enumerate() {
        match base {
            Ok((w, n)) => bases.push((seed, w, n)),
            Err(e) => wrong.push(format!("seed {seed}: {e}")),
        }
    }
    let mut sum = [0u64; 5];
    let mut cuts = Vec::new();
    for (seed, w, n) in &bases {
        (0..5).for_each(|i| sum[i] += n[i]);
        cuts.extend((0..n[0]).map(|act| (seed, w, act, n[0])));
    }
    // Side by side by act, since the bases differ in size.
    let got = in_parallel(cuts.len(), |i| {
        let (seed, w, act, acts) = &cuts[i];
        cut_at(w, *act, *acts).map_err(|e| format!("seed {seed}: {e}"))
    });
    for g in got {
        match g {
            Ok(n) => (0..5).for_each(|i| sum[i] += n[i]),
            Err(e) => wrong.push(e),
        }
    }
    println!(
        "every act: {n} bases, {} acts, {} second opens judged, {} cut in turn, {} commits \
         replayed and {} pages evicted by the first opens; wrong {}",
        sum[0],
        sum[1],
        sum[2],
        sum[3],
        sum[4],
        wrong.len()
    );
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(8)]);
    assert!(sum[4] > 100);
}

/// How many commits the next open of `w`'s disk replays.
fn replays(w: &World) -> u64 {
    let d = w.disk.restart();
    open(&d, w.shape, &w.past)
        .unwrap()
        .store
        .report
        .replayed
        .commits
}

/// The acts of the next open of `w`'s disk, the commits it replays and the pages
/// that its pass 2 evicts, in their places of the sum.
fn first_open(w: &World) -> Result<[u64; 5], String> {
    let whole = w.disk.restart();
    let s = open(&whole, w.shape, &w.past)?;
    let acts = whole.acts().len();
    let mut n = [acts as u64, 0, 0, s.store.report.replayed.commits, 0];
    // Pass 2 evicted pages: they were written before the WAL was cut.
    let cut = whole
        .acts()
        .iter()
        .position(|a| a.contains(".log"))
        .unwrap();
    n[4] = whole.acts()[..cut].len().saturating_sub(5) as u64;
    Ok(n)
}

/// Act `i` of the `acts` of that open dies or fails, and what comes after it.
fn cut_at(w: &World, i: u64, acts: u64) -> Result<[u64; 5], String> {
    let (shape, past) = (w.shape, w.past.clone());
    let mut rng = Rng(w.rng.0 ^ (i << 32));
    let mut n = [0; 5];
    let judged = |d: &Disk, cached: bool, past: &Past, log: bool| -> Result<Past, String> {
        both_whole(&d.snapshot())?;
        let s = open(d, shape, past)?;
        let bytes = held(d);
        s.judge(past, cached)?;
        s.judge_bytes(&bytes, past, log)?;
        Ok(s.past())
    };
    for fails in [false, true] {
        let d = w.disk.restart();
        if fails {
            d.fail_in(i as usize);
        } else {
            d.die_in(i as usize);
        }
        if open(&d, shape, &past).is_ok() {
            return Err(format!("act {i} failed ({fails}), and the open did not"));
        }
        for how in 0..5 {
            let next = match how {
                0 => d.restart(),
                1 => d.cut(|_, _| Kept::No),
                2 => d.cut(|_, _| Kept::Yes),
                _ => after(&d, &mut rng, true),
            };
            let cached = w.cached && how == 0;
            let at = || format!("act {i} of {acts}, fails {fails}, kept {how}");
            let d = next.restart();
            let log = !w.lied && !(fails && how == 0);
            let now = judged(&d, cached, &past, log).map_err(|e| format!("{}: {e}", at()))?;
            n[1] += 1;
            if how == 0 {
                // What an open gave back stays, whatever it read from a page
                // cache that the device never got.
                judged(&d.cut(|_, _| Kept::No), false, &now, true)
                    .map_err(|e| format!("{}, then a power cut: {e}", at()))?;
            }
            if fails || how == 2 {
                continue;
            }
            let j = rng.below(acts) as usize;
            next.die_in(j);
            if open(&next, shape, &past).is_err() {
                let power = rng.one_in(2);
                let third = after(&next, &mut rng, power);
                judged(&third, cached && !power, &past, !w.lied)
                    .map_err(|e| format!("{}, then act {j}: {e}", at()))?;
                n[2] += 1;
            }
        }
    }
    Ok(n)
}

/// Whether a loose change writes a meta place.
fn is_meta(l: &Loose) -> bool {
    matches!(l, Loose::Write(_, at, bytes) if bytes.len() == 4096
        && [4096, 8192, 1_048_576, 1_052_672].contains(at))
}

/// A process dies between the writes of meta `k + 1` and their sync, so the next
/// open reads it from the page cache alone. That open is cut at every act, and the
/// device keeps every page it wrote, and no meta that was not synced: the image
/// before the newest meta there is whole all the same (I-FREE-SAFE, I-TWO-GEN;
/// mutant FENCE-COPIES-UNSYNCED).
#[test]
fn a_newest_meta_that_was_only_read() {
    let shape = Shape {
        seg: 16384,
        users: 60,
        writes: 12,
        prune: false,
    };
    let files = new_store(shape.seg);
    let life = |dies: usize| {
        let disk = disk_of(&files);
        let s = Arc::new(open(&disk, shape, &Past::default()).unwrap());
        let mut rng = Rng(3);
        for n in 0..160 {
            s.commit(s.draw(&mut rng, n), Some(CommitMode::On)).unwrap();
            // The last ones are above `T`: the next open replays them.
            if n < 100 {
                s.apply(false).unwrap();
            }
            if n < 100 && n % 20 == 19 {
                s.checkpoint(|_, _| Ok(())).unwrap();
            }
        }
        s.apply(false).unwrap();
        let from = disk.acts().len();
        disk.die_in(dies.saturating_sub(from));
        assert_eq!(s.checkpoint(|_, _| Ok(())).is_ok(), dies == NEVER);
        (disk, s.past(), from)
    };
    let (whole, _, from) = life(NEVER);
    let is_sync = |a: &String| a == "sync_all pages";
    let sync = from + 1 + whole.acts()[from + 1..].iter().rposition(is_sync).unwrap();
    let (disk, past, _) = life(sync);
    let newest = |files: &Files| judge::select(files).unwrap().0.ckpt_id;
    let k = newest(&held(&disk));
    assert_eq!(newest(&disk.snapshot()), k + 1);
    let second = disk.restart();
    let s = open(&second, shape, &past).unwrap();
    assert_eq!(s.store.report.meta.ckpt_id, k + 1);
    let evicted = second
        .acts()
        .into_iter()
        .take_while(|a| !a.contains(".log"));
    let evicted = evicted.count();
    assert!(evicted > 20, "{evicted}");
    let acts = second.acts().len();
    let found = in_parallel(acts, |i| {
        let d = disk.restart();
        d.die_in(i);
        assert!(open(&d, shape, &past).is_err());
        let left = d.cut(|_, l| if is_meta(l) { Kept::No } else { Kept::Yes });
        let k = newest(&left.snapshot());
        both_whole(&left.snapshot()).map_err(|e| format!("act {i} of {acts}: {e}"))?;
        let s = open(&left, shape, &past).map_err(|e| format!("act {i}: {e}"))?;
        s.judge(&past, false)?;
        Ok::<_, String>(k)
    });
    let wrong: Vec<_> = found.iter().filter_map(|f| f.as_ref().err()).collect();
    println!(
        "only read: {acts} acts, {evicted} before the WAL's; wrong {}",
        wrong.len()
    );
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(8)]);
    // The first cuts leave meta `k`, the later ones `k + 1`.
    let old = found.iter().filter(|f| **f == Ok(k)).count();
    assert!(0 < old && old < 5, "{old}");
}

/// The last record before the end of a segment ends at every distance from it that
/// a writer leaves (§12.2), and the store opens from there and goes on (§15.1's
/// `t_wal_exact_segment_end`): the next record, of this boot or the next, lies
/// where a walk finds it.
#[test]
fn a_valid_end_near_the_end_of_a_segment() {
    let shape = Shape { seg: 1024, ..SMALL };
    let files = new_store(1024);
    let mut left = std::collections::BTreeSet::new();
    for len in 0..200usize {
        let disk = disk_of(&files);
        let mut past = Past::default();
        for round in 0..4u8 {
            let s = Arc::new(open(&disk, shape, &past).unwrap());
            s.judge(&past, true).unwrap();
            s.judge_bytes(&held(&disk), &past, true).unwrap();
            let r = &s.store.report;
            if round == 1 {
                left.insert((1024 - r.valid_end % 1024) % 1024);
            }
            let put = |key: u8, len: usize| Act::Put(1, vec![key], false, vec![round; len]);
            let mode = Some(CommitMode::On);
            let mut acts = vec![put(0, 150)];
            if round == 0 {
                acts.insert(0, Act::Make(1));
            }
            s.commit(acts, mode).unwrap();
            if round == 0 {
                s.commit(vec![put(1, 150)], mode).unwrap();
                s.commit(vec![put(2, 150)], mode).unwrap();
                s.commit(vec![put(3, len / 2)], mode).unwrap();
                s.commit(vec![put(4, len.div_ceil(2))], mode).unwrap();
            }
            past = s.past();
        }
    }
    println!(
        "{} distances, {:?}..{:?}",
        left.len(),
        left.first(),
        left.last()
    );
    assert!(left.contains(&57) && left.contains(&0) && !(1..57).any(|d| left.contains(&d)));
    assert!((58..100).all(|d| left.contains(&d)), "{left:?}");
}
