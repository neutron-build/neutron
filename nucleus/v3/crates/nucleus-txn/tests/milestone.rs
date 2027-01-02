//! MILESTONE 1 (card B-1c-C): two sessions on two threads run random transactions (get,
//! scan, insert, put, delete, lock; commit or rollback) over few keys, with checkpoints beside
//! them. Each read and each scan was exactly the state at its snapshot plus its own earlier
//! writes. No update was lost, no live row was inserted over, and each refusal had its reason.
//! Then the power goes at every call of the disk, and after the reopening, read through a
//! session, the store holds exactly the commits 1 to its frontier: every commit that was
//! acked, and every one that a snapshot had seen, is there; nothing is there by half, and
//! nothing else.
//!
//! The judge builds the states from the acked history alone and calls nothing of `ops.rs` or
//! `commit.rs`: a plain map, the ts from the disk's log, and the store's own open and a
//! session's scan. `t_history` is the same run and judge without the power cut. What runs in
//! the suite is a fixed, seeded part; the whole of each is an ignored test beside it.
#![allow(clippy::indexing_slicing)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod kit;

use std::collections::BTreeMap;
use std::ops::{Bound, ControlFlow};
use std::sync::{Arc, Mutex};
use std::thread::scope;
use std::time::{Duration, Instant};

use nucleus_store::sync::StdPrimitives as Std;
use nucleus_store_testkit::disk::Op;
use nucleus_txn::TxnError;
use nucleus_txn::commit::{CommitError, Txns};
use nucleus_txn::ops::{Done, Locked, Scan, Write};
use nucleus_txn::row_locks::{Otherwise, RowMode};

use kit::{Disk, KEYS, Note};

type Key = (u64, Vec<u8>);
type State = BTreeMap<Key, Vec<u8>>;

/// A generator (xorshift64): each value is a function of the seed alone.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// What one operation did, as the judge reads it.
#[derive(Debug, Clone, PartialEq)]
enum Ev {
    /// A read of a key: what it gave.
    Get(Key, Option<Vec<u8>>),
    /// A scan of a tree between two bounds: the rows it gave, in order.
    Scan(u64, Bound<Vec<u8>>, Bound<Vec<u8>>, Vec<(Vec<u8>, Vec<u8>)>),
    /// A put (a value and its `key_changed`) or a delete (`None`), applied.
    Wrote(Key, Option<Vec<u8>>, bool),
    /// An insert, applied.
    Inserted(Key, Vec<u8>),
    /// A lock held in its mode.
    Locked(Key, RowMode),
    /// A refusal: the key, the SQLSTATE, `visible_ts` just before the operation and just after
    /// it, and whether the operation was a KEY SHARE lock.
    Refused(Key, &'static str, u64, u64, bool),
}

/// One transaction of the run: whether REPEATABLE READ, `visible_ts` before each statement,
/// each statement's snapshot and what its operations did, and its commit's ts, if it committed.
#[derive(Debug, Clone)]
struct Tx {
    rr: bool,
    low: Vec<u64>,
    stmts: Vec<(u64, Vec<Ev>)>,
    end: Option<u64>,
}

/// The most rows one scan of the workload may give before the test calls it endless (mutant
/// SCAN-RESUMES-AT).
const CAP: usize = 100;

/// One session's work: `txns` transactions at random, as the card describes. `id` is 1 or 2;
/// the seed decides everything. The history goes to `out`; the disk's log gets the notes.
fn session(
    t: &Arc<Txns<Disk, Std>>,
    env: &Disk,
    id: u64,
    seed: u64,
    txns: u64,
    out: &Mutex<Vec<Tx>>,
) {
    let mut r = Rng(seed.wrapping_mul(2).wrapping_add(id * 77 + 1));
    for _ in 0..9 {
        r.below(2);
    }
    let mut s = t.session().unwrap();
    let visible = |t: &Arc<Txns<Disk, Std>>| t.timeline().visible_ts();
    for n in 0..txns {
        let rr = r.below(2) == 0;
        let mut x = t.begin(&mut s, &kit::simple(kit::isolation(rr))).unwrap();
        let mut tx = Tx {
            rr,
            low: Vec::new(),
            stmts: Vec::new(),
            end: None,
        };
        // A REPEATABLE READ transaction has more statements, so that its one snapshot grows old
        // while it writes: 40001.
        'txn: for i in 0..if rr { 2 + r.below(4) } else { 1 + r.below(4) } {
            tx.low.push(visible(t));
            let st = x.statement().unwrap();
            env.note(Note::Seen(st.snapshot()));
            tx.stmts.push((st.snapshot(), Vec::new()));
            // One statement in three waits a moment after its snapshot, so that the other
            // session's commit falls between what it saw and what it writes: 40001 and 0A000.
            let mut meets = r.below(3) == 0;
            if meets {
                std::thread::sleep(Duration::from_millis(1));
            }
            // One READ COMMITTED transaction in four waits longer after its first snapshot and
            // then puts the hot key first: 0A000, which needs a snapshot older than another
            // session's commit on the key it writes.
            if !rr && i == 0 && r.below(4) == 0 {
                std::thread::sleep(Duration::from_millis(2));
                meets = true;
            } else {
                meets &= !rr || i > 0;
            }
            for j in 0..1 + r.below(4) {
                if r.below(3) == 0 {
                    std::thread::sleep(Duration::from_micros(r.below(300)));
                }
                // Two operations in three fall on one hot key, where the two sessions meet.
                let k: Key = if (meets && j == 0) || r.below(3) != 0 {
                    (1, b"a".to_vec())
                } else {
                    (1 + r.below(2), KEYS[r.below(5) as usize].to_vec())
                };
                let mut v = format!("{id}.{n}.{i}.{j}").into_bytes();
                if r.below(6) == 0 {
                    v.resize(700, b'x');
                }
                // The operation that meets the other session is a put of the hot key.
                let what = if meets && j == 0 { 6 } else { r.below(9) };
                let kc = r.below(3) == 0;
                let m = [
                    RowMode::KeyShare,
                    RowMode::Share,
                    RowMode::NoKeyUpdate,
                    RowMode::Update,
                ][r.below(4) as usize];
                let pre = visible(t);
                let refused = |k: &Key, e: &TxnError, ks: bool| {
                    Ev::Refused(k.clone(), e.sqlstate(), pre, visible(t), ks)
                };
                let ev = match what {
                    0 | 1 => match x.get(&st, k.0, &k.1) {
                        Ok(got) => Ev::Get(k, got),
                        Err(e) => refused(&k, &e, false),
                    },
                    2 | 3 => {
                        let bound = |r: &mut Rng| {
                            let k = KEYS[r.below(5) as usize].to_vec();
                            match r.below(3) {
                                0 => Bound::Included(k),
                                1 => Bound::Excluded(k),
                                _ => Bound::Unbounded,
                            }
                        };
                        let (from, to) = (bound(&mut r), bound(&mut r));
                        let most = 1 + r.below(3) as usize;
                        let mut scan =
                            Scan::new(k.0, from.as_ref().map(|k| &**k), to.as_ref().map(|k| &**k));
                        let mut rows = Vec::new();
                        loop {
                            let mut given = 0;
                            match x.scan(&st, &mut scan, |k, v| {
                                rows.push((k.to_vec(), v.to_vec()));
                                given += 1;
                                if given == most {
                                    ControlFlow::Break(())
                                } else {
                                    ControlFlow::Continue(())
                                }
                            }) {
                                Ok(true) => {
                                    assert!(rows.len() <= CAP, "a scan never ends: {rows:?}");
                                }
                                Ok(false) => break Ev::Scan(k.0, from, to, rows),
                                Err(e) => break refused(&k, &e, false),
                            }
                        }
                    }
                    4 | 5 => match x.write(&st, k.0, &k.1, Write::Insert { value: &v }) {
                        Ok(Done::Applied) => Ev::Inserted(k, v),
                        // Not reached: an insert is never `Revisited`.
                        Ok(Done::Revisited) => panic!("an insert was Revisited"),
                        Err(e) => refused(&k, &e, false),
                    },
                    6 => match x.write(
                        &st,
                        k.0,
                        &k.1,
                        Write::Put {
                            value: &v,
                            key_changed: kc,
                        },
                    ) {
                        Ok(Done::Applied) => Ev::Wrote(k, Some(v), kc),
                        Ok(Done::Revisited) => continue,
                        Err(e) => refused(&k, &e, false),
                    },
                    7 => match x.write(&st, k.0, &k.1, Write::Delete { moved: false }) {
                        Ok(Done::Applied) => Ev::Wrote(k, None, true),
                        Ok(Done::Revisited) => continue,
                        Err(e) => refused(&k, &e, false),
                    },
                    _ => {
                        let o = [Otherwise::Wait, Otherwise::NoWait, Otherwise::SkipLocked]
                            [r.below(3) as usize];
                        match x.lock(&st, k.0, &k.1, m, o) {
                            Ok(Locked::Held) => Ev::Locked(k, m),
                            Ok(Locked::Skipped) => continue,
                            Err(e) => refused(&k, &e, m == RowMode::KeyShare),
                        }
                    }
                };
                let refused = matches!(ev, Ev::Refused(..));
                tx.stmts.last_mut().unwrap().1.push(ev);
                if refused {
                    // K-1: the error ended the transaction.
                    break 'txn;
                }
            }
        }
        let ended_by_error = tx
            .stmts
            .iter()
            .any(|(_, evs)| evs.iter().any(|ev| matches!(ev, Ev::Refused(..))));
        if r.below(6) != 0 {
            match x.commit() {
                Ok(ts) => {
                    if let Some(ts) = ts {
                        env.note(Note::Committed(ts));
                    }
                    tx.end = ts;
                }
                Err(CommitError::Aborted(e)) => {
                    assert_eq!((e.sqlstate(), ended_by_error), ("25P02", true), "{e}");
                }
                Err(e) => panic!("a commit said unknown: {e}"),
            }
        } else {
            x.rollback();
        }
        out.lock().unwrap().push(tx);
        if id == 1 && n % 4 == 3 {
            t.store().checkpointer.checkpoint().unwrap();
        }
    }
}

/// Whether the user key `k` lies in the range, by its bytes.
fn within(k: &[u8], from: &Bound<Vec<u8>>, to: &Bound<Vec<u8>>) -> bool {
    let after = match from {
        Bound::Unbounded => true,
        Bound::Included(f) => k >= &f[..],
        Bound::Excluded(f) => k > &f[..],
    };
    let before = match to {
        Bound::Unbounded => true,
        Bound::Included(t) => k <= &t[..],
        Bound::Excluded(t) => k < &t[..],
    };
    after && before
}

/// The states 1 to the last commit, from the acked history alone: `all[ts]` is what the trees
/// hold once the commits at or below `ts` are there. Every ts from 2 has exactly one commit.
fn states(h: &[Tx]) -> Result<Vec<State>, String> {
    let mut by: BTreeMap<u64, &Tx> = BTreeMap::new();
    for t in h {
        if let Some(ts) = t.end
            && by.insert(ts, t).is_some()
        {
            return Err(format!("two commits at {ts}"));
        }
    }
    let mut all = vec![State::new(), State::new()];
    for (ts, t) in by {
        if ts != all.len() as u64 {
            return Err(format!("no commit at {}", all.len()));
        }
        let mut s = all.last().unwrap().clone();
        for (_, evs) in &t.stmts {
            for e in evs {
                match e {
                    Ev::Wrote(k, Some(v), _) | Ev::Inserted(k, v) => {
                        s.insert(k.clone(), v.clone());
                    }
                    Ev::Wrote(k, None, _) => {
                        s.remove(k);
                    }
                    _ => {}
                }
            }
        }
        all.push(s);
    }
    Ok(all)
}

/// The keys a committed transaction wrote.
fn touched(t: &Tx) -> Vec<&Key> {
    t.stmts
        .iter()
        .flat_map(|s| &s.1)
        .filter_map(|e| match e {
            Ev::Wrote(k, _, _) | Ev::Inserted(k, _) => Some(k),
            _ => None,
        })
        .collect()
}

/// What the run counted: each kind of operation, and each refusal by its SQLSTATE.
type Count = BTreeMap<String, usize>;

/// The judge. It holds: each read and each scan was the state at its snapshot plus the
/// transaction's own earlier writes; no update was lost (a put or a delete of a key the
/// transaction had not written was not committed over another commit's write to it between the
/// statement's snapshot and its own commit); no live row was inserted over; a row under KEY
/// SHARE was neither ended nor key-changed until the holder's commit, and one under a stronger
/// lock not written at all; 40001 at RR only and 0A000 at RC only, each with a commit that
/// explains it; a 23505 had a live row, the transaction's own or the store's; RC's snapshots,
/// and RR's first, are not below a `visible_ts` read before the statement; RR has one
/// snapshot; and every ts has one commit.
fn judge(h: &[Tx], count: &mut Count) -> Result<Vec<State>, String> {
    let all = states(h)?;
    // The commits in (lo, hi) that wrote `k`, and those that ended it, moved it or changed its key.
    let writers = |k: &Key, lo: u64, hi: u64| {
        h.iter()
            .filter(|t| t.end.is_some_and(|c| c > lo && c < hi) && touched(t).contains(&k))
            .count()
    };
    let changers = |k: &Key, lo: u64, hi: u64| {
        h.iter()
            .filter(|t| {
                t.end.is_some_and(|c| c > lo && c < hi) && {
                    t.stmts
                        .iter()
                        .flat_map(|s| &s.1)
                        .any(|e| matches!(e, Ev::Wrote(x, _, true) if *x == *k))
                }
            })
            .count()
    };
    for t in h {
        if t.stmts
            .iter()
            .zip(&t.low)
            .enumerate()
            .any(|(i, ((s, _), low))| (i == 0 || !t.rr) && *s < *low)
        {
            return Err(format!("a stale snapshot: {t:?}"));
        }
        if t.rr && t.stmts.windows(2).any(|w| w[0].0 != w[1].0) {
            return Err(format!("RR with two snapshots: {t:?}"));
        }
        let hi = t.end.unwrap_or(0);
        if hi > 0 {
            *count.entry("commits".into()).or_default() += 1;
            if !touched(t).is_empty() {
                *count.entry("commits that wrote".into()).or_default() += 1;
            }
        }
        let mut own: BTreeMap<Key, Option<Vec<u8>>> = BTreeMap::new();
        for (s, evs) in &t.stmts {
            let mut view = all[*s as usize].clone();
            for (k, v) in &own {
                match v {
                    Some(v) => {
                        view.insert(k.clone(), v.clone());
                    }
                    None => {
                        view.remove(k);
                    }
                }
            }
            for e in evs {
                let kind = match e {
                    Ev::Refused(_, c, ..) => c.to_string(),
                    Ev::Get(..) => "get".into(),
                    Ev::Scan(..) => "scan".into(),
                    Ev::Wrote(_, Some(_), _) => "put".into(),
                    Ev::Wrote(_, None, _) => "delete".into(),
                    Ev::Inserted(..) => "insert".into(),
                    Ev::Locked(..) => "lock".into(),
                };
                *count.entry(kind).or_default() += 1;
                match e {
                    Ev::Get(k, got) => {
                        if view.get(k) != got.as_ref() {
                            return Err(format!(
                                "get {k:?} at {s}: {got:?}, not {:?}",
                                view.get(k).map(|v| v.len())
                            ));
                        }
                    }
                    Ev::Scan(tr, from, to, rows) => {
                        let want: Vec<_> = view
                            .iter()
                            .filter(|((x, k), _)| *x == *tr && within(k, from, to))
                            .map(|((_, k), v)| (k.clone(), v.clone()))
                            .collect();
                        if want != *rows {
                            return Err(format!(
                                "scan {tr} {from:?} {to:?} at {s}: {} rows, not {}",
                                rows.len(),
                                want.len()
                            ));
                        }
                    }
                    Ev::Wrote(k, v, _) => {
                        if !own.contains_key(k) && hi > 0 && writers(k, *s, hi) > 0 {
                            return Err(format!("lost update of {k:?} between {s} and {hi}"));
                        }
                        own.insert(k.clone(), v.clone());
                    }
                    Ev::Inserted(k, v) => {
                        if own.get(k).is_some_and(|v| v.is_some())
                            || (hi > 0
                                && !own.contains_key(k)
                                && all[hi as usize - 1].contains_key(k))
                        {
                            return Err(format!("insert over a live {k:?} at {hi}"));
                        }
                        own.insert(k.clone(), Some(v.clone()));
                    }
                    Ev::Locked(k, RowMode::KeyShare) => {
                        if hi > 0 && !own.contains_key(k) && changers(k, *s, hi) > 0 {
                            return Err(format!("{k:?} went under KEY SHARE"));
                        }
                    }
                    Ev::Locked(k, m) => {
                        if !own.contains_key(k) && hi > 0 && writers(k, *s, hi) > 0 {
                            return Err(format!("{k:?} changed under its lock {m:?}"));
                        }
                    }
                    Ev::Refused(k, c, pre, post, ks) => {
                        let live = |at: u64| all[at as usize].contains_key(k);
                        let ok = match *c {
                            "23505" => {
                                own.get(k).is_some_and(|v| v.is_some()) || live(*pre) || live(*post)
                            }
                            "40001" | "0A000" => {
                                (if *ks {
                                    changers(k, *s, post + 1)
                                } else {
                                    writers(k, *s, post + 1)
                                }) > 0
                                    && (*c == "40001") == t.rr
                            }
                            "40P01" | "55P03" => true,
                            _ => false,
                        };
                        if !ok {
                            return Err(format!("{c} for {k:?} at {s}, seen {pre} to {post}"));
                        }
                    }
                }
            }
        }
    }
    Ok(all)
}

/// A moment in each call that acts on the disk, as on a real one (`LogEnv::pausing`): with it,
/// the other session has time to take a snapshot while a commit's record is written and not
/// yet synced. A commit made visible before its sync (mutant DONE-BEFORE-SYNC) is then seen by
/// a snapshot before the sync, and the cut before the sync loses what was seen.
fn slow() {
    std::thread::sleep(Duration::from_micros(300));
}

/// One seed: the two sessions' work and its log. With `slow_disk`, each call that acts on the
/// disk takes a moment.
fn run(seed: u64, txns: u64, slow_disk: bool) -> (Vec<Tx>, Vec<Op<Note>>) {
    let (env, t) = kit::open(kit::base()).unwrap();
    if slow_disk {
        env.pausing(slow);
    }
    env.note(Note::Opened);
    let out = Mutex::new(Vec::new());
    scope(|s| {
        for id in 1..=2 {
            let (t, env, out) = (&t, &env, &out);
            s.spawn(move || session(t, env, id, seed, txns, out));
        }
    });
    (out.into_inner().unwrap(), env.ops())
}

/// How many transactions a session of the workload makes, and how many threads walk in parallel.
const TXNS: u64 = 12;
const WORKERS: usize = 4;

/// A number a probe may give in the environment, as the prototype's runs did: `B1CC_SEEDS`,
/// `B1CC_FIRST` and `B1CC_EVERY` say which seeds the suite's part runs and how it thins the
/// states. Unset, the part is fixed.
fn var(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// The same run and judge, no power cut: `runs` seeds on four threads. A scan's rows are
/// capped (mutant SCAN-RESUMES-AT never ends).
fn history(name: &str, runs: u64) {
    let runs = var("B1CC_RUNS", runs);
    let at = Instant::now();
    let count = Mutex::new(Count::new());
    let bad = Mutex::new((0usize, String::new()));
    scope(|sc| {
        for w in 0..WORKERS as u64 {
            let (count, bad) = (&count, &bad);
            sc.spawn(move || {
                for seed in (100 + w..100 + runs).step_by(WORKERS) {
                    let r = std::panic::catch_unwind(|| {
                        let mut m = Count::new();
                        let r = judge(&run(seed, TXNS, false).0, &mut m);
                        (m, r.err())
                    });
                    let (m, e) =
                        r.unwrap_or_else(|p| (Count::new(), Some(format!("a panic: {p:?}"))));
                    for (k, v) in m {
                        *count.lock().unwrap().entry(k).or_default() += v;
                    }
                    if let Some(e) = e {
                        let mut b = bad.lock().unwrap();
                        b.0 += 1;
                        if b.1.is_empty() {
                            b.1 = format!("seed {seed}: {e}");
                        }
                    }
                }
            });
        }
    });
    let (failed, first) = bad.into_inner().unwrap();
    let count = count.into_inner().unwrap();
    println!(
        "{name}: {runs} runs, {failed} bad, {count:?}, {:?}",
        at.elapsed()
    );
    assert_eq!(failed, 0, "{name}: {first}");
}

/// The suite's part: 400 seeds.
#[test]
fn t_history() {
    history("t_history", 400);
}

/// The whole: 2,000 seeds.
#[test]
#[ignore = "the whole of t_history: 2,000 runs; the suite's part runs 400"]
fn t_history_full() {
    history("t_history_full", 2000);
}

/// The smallest seed's log has an `Opened` note and commits: what the sweep needs.
#[test]
fn a_seed_makes_a_log() {
    let (h, ops) = run(1, 2, false);
    assert!(h.len() >= 4);
    assert!(ops.contains(&Op::Note(Note::Opened)));
    assert!(
        ops.iter()
            .any(|o| matches!(o, Op::Note(Note::Committed(_))))
    );
    let mut count = Count::new();
    let all = judge(&h, &mut count).unwrap();
    assert!(all.len() >= 2);
}
/// How many seeds the milestone's parts run.
const SUITE_SEEDS: u64 = 4;
const FULL_SEEDS: u64 = 8;

use nucleus_store_testkit::disk::{Crash, Keep};
use nucleus_txn::ops::Isolation;
use std::sync::atomic::{AtomicUsize, Ordering};

/// What the store holds, read through a session: one REPEATABLE READ transaction, one scan of
/// each tree.
fn read_all(t: &Arc<Txns<Disk, Std>>) -> Result<State, String> {
    let mut s = t.session().map_err(|e| e.to_string())?;
    let mut x = t
        .begin(&mut s, &kit::simple(Isolation::RepeatableRead))
        .map_err(|e| e.to_string())?;
    let st = x.statement().map_err(|e| e.to_string())?;
    let mut out = State::new();
    for tr in [1, 2] {
        let mut scan = Scan::new(tr, Bound::Unbounded, Bound::Unbounded);
        x.scan(&st, &mut scan, |k, v| {
            out.insert((tr, k.to_vec()), v.to_vec());
            ControlFlow::Continue(())
        })
        .map_err(|e| e.to_string())?;
    }
    Ok(out)
}

/// What one judged state was.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Kinds {
    plain: usize,
    sets: usize,
    torn: usize,
    heads: usize,
    random: usize,
    /// The states where one commit more was made and the second open had it.
    again: usize,
}

/// The crash states of a cut: `choices`', with the seeded random ones where the loose
/// operations are too many for every set; with `whole`, every set (`subsets`), as the ignored
/// wholes judge them (card B-1c-E, B-1c-B-F3).
fn keeps(crash: &Crash, fresh: bool, whole: bool) -> Vec<Keep> {
    if whole {
        return crash.subsets();
    }
    if crash.loose() > 7 {
        return crash.subsets_with(4);
    }
    crash.choices(fresh)
}

/// One crash state: the store opens; its frontier is at least every ts that was told or seen;
/// read through a session it is exactly the state at its frontier; and in one state of 20 one
/// commit more is made, and a second open has it.
fn judge_state(
    files: &nucleus_store_testkit::disk::Files,
    all: &[State],
    told: u64,
    n: usize,
) -> Result<bool, String> {
    let (env, t) = kit::open(files)?;
    let f = t.store().report.frontier;
    if f < told {
        return Err(format!("{told} was told, {f} is there"));
    }
    let want = all
        .get(f as usize)
        .ok_or_else(|| format!("{f}: a commit nobody made"))?;
    let got = read_all(&t)?;
    if got != *want {
        return Err(format!(
            "not the state at {f}: {} rows, not {}",
            got.len(),
            want.len()
        ));
    }
    let mut again = false;
    if n.is_multiple_of(20) {
        let mut s = t.session().map_err(|e| e.to_string())?;
        let mut x = t
            .begin(&mut s, &kit::simple(Isolation::ReadCommitted))
            .map_err(|e| e.to_string())?;
        let st = x.statement().map_err(|e| e.to_string())?;
        let _ = x
            .write(&st, 1, b"z", Write::Insert { value: b"again" })
            .map_err(|e| e.to_string())?;
        x.commit().map_err(|e| e.to_string())?;
        drop(s);
        drop(t);
        let (_env, t) = kit::open(&env.now_there())?;
        let mut want = want.clone();
        want.insert((1, b"z".to_vec()), b"again".to_vec());
        let got = read_all(&t)?;
        if got != want {
            return Err("the second open does not have the commit more".into());
        }
        again = true;
    }
    Ok(again)
}

/// The power goes at every call of the disk after the open, at every state the disk allows
/// there. The log is walked once in each thread, and no list of `Crash` is kept: each thread
/// steps its own. `every` thins the states the suite judges; `workers` walk in parallel.
fn sweep(
    ops: &[Op<Note>],
    all: &[State],
    every: usize,
    whole: bool,
    workers: usize,
) -> Result<(usize, Kinds), String> {
    let from = ops
        .iter()
        .position(|o| *o == Op::Note(Note::Opened))
        .ok_or("the log has no Opened")?;
    let next = AtomicUsize::new(0);
    let total = AtomicUsize::new(0);
    let kinds = Mutex::new(Kinds::default());
    let bad: Mutex<Option<String>> = Mutex::new(None);
    scope(|sc| {
        for w in 0..workers {
            let (next, total, kinds, bad) = (&next, &total, &kinds, &bad);
            sc.spawn(move || {
                let mut crash = Crash::default();
                let mut told = 1;
                for (i, op) in ops.iter().enumerate() {
                    let was = crash.loose();
                    crash.step(op);
                    if let Op::Note(Note::Committed(ts) | Note::Seen(ts)) = op {
                        told = told.max(*ts);
                    }
                    if i < from || !(op.acts() || matches!(op, Op::Note(_))) {
                        continue;
                    }
                    for keep in keeps(&crash, crash.loose() > was, whole) {
                        let n = next.fetch_add(1, Ordering::Relaxed);
                        if n % workers != w || !(n / workers).is_multiple_of(every) {
                            continue;
                        }
                        if bad.lock().unwrap().is_some() {
                            return;
                        }
                        let kind = match keep {
                            Keep::None | Keep::All | Keep::AllBut(_) | Keep::Only(_) => "plain",
                            Keep::AllTorn(_) | Keep::OnlyTorn(_) => "torn",
                            Keep::AllHead(..) | Keep::OnlyHead(..) => "heads",
                            Keep::Random { .. } => "random",
                            Keep::These(_) => "sets",
                        };
                        total.fetch_add(1, Ordering::Relaxed);
                        match judge_state(&crash.files(keep), all, told, n) {
                            Ok(again) => {
                                let mut k = kinds.lock().unwrap();
                                match kind {
                                    "plain" => k.plain += 1,
                                    "torn" => k.torn += 1,
                                    "heads" => k.heads += 1,
                                    "random" => k.random += 1,
                                    _ => k.sets += 1,
                                }
                                k.again += usize::from(again);
                            }
                            Err(e) => {
                                *bad.lock().unwrap() = Some(format!("op {i} {keep:?}: {e}"));
                                return;
                            }
                        }
                    }
                }
            });
        }
    });
    let bad = bad.into_inner().unwrap();
    match bad {
        Some(e) => Err(e),
        None => Ok((total.into_inner(), kinds.into_inner().unwrap())),
    }
}

/// What a run must reach (the card): commits that wrote, each kind of operation, and 23505,
/// 40001 and 0A000 at least once.
fn reached(count: &Count, states: usize) -> Result<(), String> {
    let get = |what: &str| count.get(what).copied().unwrap_or(0);
    let least = [
        ("commits that wrote", 20),
        ("get", 1),
        ("scan", 1),
        ("insert", 1),
        ("put", 1),
        ("delete", 1),
        ("lock", 1),
        ("23505", 1),
        ("40001", 1),
        ("0A000", 1),
    ];
    let mut missing = Vec::new();
    for (what, n) in least {
        if get(what) < n {
            missing.push(format!("{what}: {} < {n}", get(what)));
        }
    }
    if states == 0 {
        missing.push("no state judged".into());
    }
    if missing.is_empty() {
        Ok(())
    } else {
        Err(format!("not reached: {}", missing.join("; ")))
    }
}

/// MILESTONE 1, the suite's part: four fixed seeds, every third state of each cut as the
/// disk's `choices` give them, with four seeded random states where the loose operations are
/// many (about 30 s on a loaded machine; the whole is the ignored test beside it).
#[test]
fn t_milestone_1() {
    let (seeds, first, every) = (
        var("B1CC_SEEDS", SUITE_SEEDS),
        var("B1CC_FIRST", 1),
        usize::try_from(var("B1CC_EVERY", 3)).unwrap_or(3),
    );
    milestone("t_milestone_1", seeds, first, every, false);
}

/// MILESTONE 1 whole: the card's 8 seeds, and every set of the loose operations at every cut
/// with something loose.
#[test]
#[ignore = "the whole of t_milestone_1: 8 seeds and every set of the loose operations; the suite's part judges fixed seeds with the disk's choices"]
fn t_milestone_1_full() {
    milestone("t_milestone_1_full", FULL_SEEDS, 1, 1, true);
}

fn milestone(name: &str, seeds: u64, first: u64, every: usize, whole: bool) {
    let at = Instant::now();
    let mut count = Count::new();
    let mut kinds = Kinds::default();
    let mut states = 0;
    for seed in first..first + seeds {
        let began = Instant::now();
        let (h, ops) = run(seed, TXNS, true);
        let ran = began.elapsed();
        let all = judge(&h, &mut count).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let (n, k) =
            sweep(&ops, &all, every, whole, WORKERS).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        println!(
            "{name}: seed {seed}: {} commits, {} ops, run {ran:?}, {n} states {:?}, {:?} in all",
            all.len() - 2,
            ops.len(),
            k,
            began.elapsed()
        );
        states += n;
        kinds.plain += k.plain;
        kinds.sets += k.sets;
        kinds.torn += k.torn;
        kinds.heads += k.heads;
        kinds.random += k.random;
        kinds.again += k.again;
    }
    println!(
        "{name}: {states} states {:?}, {count:?}, {:?}",
        kinds,
        at.elapsed()
    );
    reached(&count, states).unwrap_or_else(|e| panic!("{name}: {e}"));
    assert!(kinds.again > 0, "{name}: no state went on to a second open");
    // Every kind of state the run makes is judged at least once: the disk's plain states, its
    // torn writes, the heads of its writes, and the seeded random ones where the loose
    // operations are many. Every set of the loose operations is the whole's alone.
    assert!(
        kinds.plain > 0 && kinds.torn > 0 && kinds.heads > 0 && kinds.random > 0,
        "{name}: kinds judged: {kinds:?}"
    );
    if whole {
        assert!(kinds.sets > 0, "{name}: no set judged: {kinds:?}");
    } else {
        assert_eq!(kinds.sets, 0, "{name}: the part judges no set: {kinds:?}");
    }
}
