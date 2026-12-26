//! A checkpoint's calls on the WAL against committing groups, segment makings,
//! recycling renames and a failure of each, under A-4c0's interleaving harness
//! (card A-7c-B; S-STORE §12.4, §13, §9.2). The harness reports a deadlock.
//!
//! The disk is `ckpt_support`'s: a failed sync loses what it covered, and each
//! call that acts yields.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ckpt_support;
use nucleus_store_testkit as harness;
mod wal_common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};

use ckpt_support::disk::{Crash, Keep, LogEnv, Note, Op as Did};
use ckpt_support::judge::Tree;
use ckpt_support::known::check_log;
use ckpt_support::work::{Work, oracle};
use ckpt_support::{lock, said};
use harness::{
    Bounds, EXHAUSTIVE_CAP, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, check,
};
use nucleus_env::{Env, EnvError, File, MemEnv, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::ckpt::{CkptPoint, WalCut};
use nucleus_store::poison::{Context, Poison};
use nucleus_store::sync::{Condvar, Mutex};
use nucleus_store::wal::append::{Appended, Resume};
use nucleus_store::wal::segment::WalDir;
use nucleus_store::wal::writer::{CommitMode, Writer};
use nucleus_store::wal::{Body, Op, PREV_NONE, Record, TxnId};
use wal_common::{S, Seen, collect, commit, ddl_payload, start};

type W<H> = Arc<Writer<Arc<LogEnv>, H>>;

fn sampled(seed: u64, steps: usize) -> [Bounds; 2] {
    let random = Explore::Random {
        seed,
        executions: FLOOR_EXECUTIONS,
    };
    let pct = Explore::Pct {
        seed,
        depth: FLOOR_PCT_DEPTH,
        executions: FLOOR_EXECUTIONS,
    };
    [random, pct].map(|explore| Bounds {
        explore,
        max_steps: steps,
    })
}

fn all(
    bounds: &[Bounds],
    what: &str,
    f: impl Fn() -> Result<(), String> + Send + Sync + Copy + 'static,
) {
    for b in bounds {
        if let Err(failure) = check(*b, f) {
            panic!("{what}: {failure}");
        }
    }
}

/// The first error of the threads, after all have ended.
fn joined<H: Harness>(threads: Vec<H::Handle<Result<(), String>>>) -> Result<(), String> {
    let mut out = Ok(());
    for t in threads {
        let r = H::join(t).and_then(|r| r);
        out = out.and(r);
    }
    out
}

fn writer<H: Harness>(env: &LogEnv, w_buf: u64) -> Result<W<H>, String> {
    let at = Resume {
        append_pos: 0,
        prev_lsn: PREV_NONE.0,
        prev_crc: PREV_NONE.1,
        durable_end: 0,
    };
    let w = Writer::new(Arc::new(env.clone()), WalDir::PLAIN, S, 1, at, 0, w_buf).map_err(said)?;
    Ok(Arc::new(w))
}

/// The commits' ts source.
#[derive(Clone, Default)]
struct Ts(Arc<StdMutex<u64>>);

impl Ts {
    fn next(&self) -> Result<u64, StoreError> {
        let mut g = lock(&self.0);
        *g += 1;
        Ok(*g)
    }
}

fn put<H: Harness>(w: &W<H>, ts: &Ts, n: u64, len: u64) -> Result<Appended, StoreError> {
    let p = ddl_payload(len, n);
    w.append_commit(&commit(1, n, 1, &p), || ts.next())
        .map(|(a, _)| a)
}

fn chunk<H: Harness>(w: &W<H>, n: u64) -> Result<Appended, StoreError> {
    let bytes = [n as u8; 60];
    w.append_chunk(&Record {
        txn: TxnId { boot: 1, n },
        body: Body::Chunk {
            seq: 0,
            ops: vec![Op::Ddl { bytes: &bytes }],
        },
    })
}

/// A flag of the model's.
struct Flag<H: Harness>(Mutex<H, bool>, Condvar<H>);

impl<H: Harness> Flag<H> {
    fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(false), Condvar::new()))
    }

    fn set(&self) {
        if let Ok(mut g) = self.0.lock() {
            *g = true;
        }
        self.1.notify_all();
    }

    fn wait(&self) {
        let mut g = self.0.lock().unwrap();
        while !*g {
            g = self.1.wait(g).unwrap();
        }
    }
}

fn wal_env() -> LogEnv {
    let env = LogEnv::new(None);
    env.create_dir("wal").unwrap();
    env.sync_dir("").unwrap();
    env
}

/// The records a walk accepts from `from` in what a power cut leaves now that
/// keeps nothing unsynced, and where it ends.
fn on_disk(env: &LogEnv, from: &WalCut) -> Result<(u64, Vec<Seen>), String> {
    after(&env.ops(), from)
}

/// [`on_disk`] after `ops`.
fn after(ops: &[Did], from: &WalCut) -> Result<(u64, Vec<Seen>), String> {
    let mut crash = Crash::default();
    ops.iter().for_each(|o| crash.step(o));
    let disk = MemEnv::new(1);
    disk.create_dir("wal").map_err(said)?;
    for (name, bytes) in crash.files(Keep::None) {
        let f = disk.open(&name, OpenMode::CreateNew).map_err(said)?;
        f.write_at(0, &bytes).map_err(said)?;
    }
    let from = start(from.start, (from.start_prev, from.start_prev_crc), 0);
    let (walk, seen) = collect(&disk, &from).map_err(said)?;
    let end = walk.valid_end().ok_or(format!("{:?}", walk.end))?;
    Ok((end, seen))
}

// ---------------------------------------------------------------------
// The flip
// ---------------------------------------------------------------------

/// Who reserves beside a flip.
#[derive(Clone, Copy, PartialEq, Eq)]
enum By {
    Commit,
    Marker,
    Both,
}

/// `t_ckpt_pair_one_point`, and §12.6 beside it: a flip at `t` against a commit
/// or the marker of a chunked transaction, or both, whose reservations fall
/// anywhere around it. All it says is of one point of the stream.
fn flip_is_one_point<H: Harness>(by: By, t: u64) -> Result<(), String> {
    let env = wal_env();
    let w = writer::<H>(&env, 4096)?;
    let ts = Ts::default();
    put(&w, &ts, 1, 100).map_err(said)?;
    chunk(&w, 2).map_err(said)?;
    let mut threads = Vec::new();
    if by != By::Marker {
        let (w, ts) = (Arc::clone(&w), ts.clone());
        threads.push(H::spawn(move || {
            put(&w, &ts, 3, 100).map(|_| ()).map_err(said)
        }));
    }
    if by != By::Commit {
        let w = Arc::clone(&w);
        threads.push(H::spawn(move || {
            let marker = Record {
                txn: TxnId { boot: 1, n: 2 },
                body: Body::CommitMarker {
                    commit_ts: 1,
                    nchunks: 1,
                },
            };
            w.append_commit(&marker, || ts.next())
                .map(|_| ())
                .map_err(said)
        }));
    }
    w.flip_begins().map_err(said)?;
    let cut = w.flip(t).map_err(said)?;
    joined::<H>(threads)?;
    w.commit(w.position().map_err(said)?, CommitMode::On)
        .map_err(said)?;
    let zero = WalCut {
        ckpt_end: 0,
        ts_hi: 0,
        start: 0,
        start_prev: PREV_NONE.0,
        start_prev_crc: PREV_NONE.1,
    };
    let (_, seen) = on_disk(&env, &zero)?;
    let below: Vec<&Seen> = seen
        .iter()
        .take_while(|s| s.lsn + u64::from(s.len) <= cut.ckpt_end)
        .collect();
    let end = below.last().map_or(0, |s| s.lsn + u64::from(s.len));
    let hi = below.iter().map(|s| s.commit_ts).max().unwrap_or(0);
    let decided = |n| {
        below
            .iter()
            .any(|s| s.n == n && (1..=t).contains(&s.commit_ts))
    };
    let first = below
        .iter()
        .find(|s| s.n > 0 && !decided(s.n))
        .map_or(end, |s| s.lsn);
    if (end, hi, first) != (cut.ckpt_end, cut.ts_hi, cut.start) {
        return Err(format!("{cut:?}, and the stream: {end}, {hi}, {first}"));
    }
    // The pair is the start's: the walk would find a splice.
    on_disk(&env, &cut).map(|_| ())
}

#[test]
fn t_ckpt_pair_one_point() {
    let exhaustive = Bounds {
        explore: Explore::Exhaustive {
            max_executions: EXHAUSTIVE_CAP,
        },
        max_steps: 10_000,
    };
    for t in [0, 1] {
        for by in [By::Commit, By::Marker] {
            all(&[exhaustive], "one reservation", move || {
                flip_is_one_point::<Shuttle>(by, t)
            });
        }
        all(&sampled(0xA7CB_0001, 10_000), "both", move || {
            flip_is_one_point::<Shuttle>(By::Both, t)
        });
    }
}

/// `t_append_section_leaf`, the flip's form: a hop's segment is being created
/// for as long as the flip has not returned, and a commit waits for it.
fn flip_beside_a_creation<H: Harness>() -> Result<(), String> {
    let env = wal_env();
    let w = writer::<H>(&env, 4096)?;
    let ts = Ts::default();
    for n in 1..=4 {
        put(&w, &ts, n, 200).map_err(said)?;
    }
    w.commit(800, CommitMode::On).map_err(said)?;
    let flipped = Flag::<H>::new();
    let until = Arc::clone(&flipped);
    env.during(env.next("open", 1), move || until.wait());
    let threads = (5..=6)
        .map(|n| {
            let (w, ts) = (Arc::clone(&w), ts.clone());
            H::spawn(move || {
                put(&w, &ts, n, 200)
                    .and_then(|a| w.commit(a.end, CommitMode::On))
                    .map_err(said)
            })
        })
        .collect();
    w.flip_begins().map_err(said)?;
    let cut = w.flip(4).map_err(said)?;
    flipped.set();
    joined::<H>(threads)?;
    let end = w.make_durable(&cut).map_err(said)?;
    if end < cut.ckpt_end {
        return Err(format!("step 1 ends at {end}: {cut:?}"));
    }
    on_disk(&env, &cut).map(|_| ())
}

#[test]
fn t_append_section_leaf() {
    let bounds = sampled(0xA7CB_0002, 10_000);
    all(&bounds, "a flip", flip_beside_a_creation::<Shuttle>);
}

// ---------------------------------------------------------------------
// The turns
// ---------------------------------------------------------------------

/// The log as far as it can prove an ack: up to the first call of the making or
/// the rename that failed, if one has. A sync that ends later proves nothing
/// (§12.4): it looks after its last `sync_data`, and waits for the turn that
/// runs. What it covers is acknowledged by nobody, though the disk has it.
fn proven(env: &LogEnv) -> Vec<Did> {
    let mut ops = env.ops();
    let failed = |o: &Did| match o {
        Did::Failed(op, _) => !matches!(*op, "write_at" | "sync_data"),
        _ => false,
    };
    if let Some(at) = ops.iter().position(failed) {
        // Turns run one at a time, and each begins with one of these, which may
        // be the call that failed.
        let begins = |o: &Did| {
            matches!(
                o,
                Did::Quiet("list_dir" | "open") | Did::Failed("list_dir" | "open", false)
            )
        };
        let from = ops[..=at].iter().rposition(begins).unwrap_or(at);
        ops.truncate(from);
    }
    ops
}

/// `t_ack_prefix`'s failed-making form with a recycling rename that fails
/// (A-6c-F3): step 1 waits for a commit that is written, beside step 6.
fn sync_beside_a_failing_rename<H: Harness>(op: &'static str) -> Result<(), String> {
    let env = wal_env();
    let w = writer::<H>(&env, 4096)?;
    let ts = Ts::default();
    for n in 1..=8 {
        put(&w, &ts, n, 240).map_err(said)?;
    }
    let end = w.position().map_err(said)?;
    w.commit(end, CommitMode::On).map_err(said)?;
    w.flip_begins().map_err(said)?;
    let from = w.flip(8).map_err(said)?;
    let last = put(&w, &ts, 9, 100).map_err(said)?;
    w.commit(last.end, CommitMode::Off).map_err(said)?;
    env.fail_next(op, 0);
    // The sync ends after the turn has begun, so its look must wait for it.
    let turn = Flag::<H>::new();
    let begun = Arc::clone(&turn);
    env.during(env.next("list_dir", 0), move || begun.set());
    env.during(env.next("sync_data", 0), move || turn.wait());
    let (a, b, disk) = (Arc::clone(&w), Arc::clone(&w), env.clone());
    let threads = vec![
        H::spawn(move || match a.commit(last.end, CommitMode::On) {
            Err(StoreError::Env(_)) => Ok(()),
            Err(e) => Err(said(e)),
            Ok(()) => match after(&proven(&disk), &from)? {
                (got, _) if got >= last.end => Ok(()),
                (got, _) => Err(format!("acked at {}, proven to {got}", last.end)),
            },
        }),
        H::spawn(move || match b.recycle_below(from.start) {
            Err(StoreError::Env(_)) => Ok(()),
            other => Err(format!("a failing {op}: {other:?}")),
        }),
    ];
    joined::<H>(threads)
}

#[test]
fn t_ack_prefix() {
    // Its kill of SYNC-IGNORES-FAILED-MAKING needs the sync to run on between
    // the turn's end and the stop: 27 % of the PCT executions, 0.2 % of the
    // random ones.
    let bounds = sampled(0xA7CB_000C, 10_000);
    all(&bounds, "rename", || {
        sync_beside_a_failing_rename::<Shuttle>("rename")
    });
    all(&bounds, "sync_dir", || {
        sync_beside_a_failing_rename::<Shuttle>("sync_dir")
    });
}

/// Two committing threads whose records cross into new segments, beside a
/// recycling of two; with `fail`, one call fails. No ack is given over a
/// byte that a power cut would take, or that only a sync ended after a failed
/// turn covers; no making and no rename is begun after one
/// of them has failed; and without a failure all of the stream is there.
fn turns<H: Harness>(fail: Option<(&'static str, usize)>) -> Result<(), String> {
    let env = wal_env();
    let w = writer::<H>(&env, 4096)?;
    let ts = Ts::default();
    let mut end = 0;
    for n in 1..=12 {
        end = put(&w, &ts, n, 240).map_err(said)?.end;
    }
    w.commit(end, CommitMode::On).map_err(said)?;
    w.flip_begins().map_err(said)?;
    let from = w.flip(8).map_err(said)?;
    if from.start < 2 * S || from.start >= 3 * S {
        return Err(format!("the test's own arithmetic: {from:?}"));
    }
    if let Some((op, n)) = fail {
        env.fail_next(op, n);
    }
    let began = env.ops().len();
    env.pausing(H::yield_now);
    let mut threads: Vec<_> = (0..2u64)
        .map(|i| {
            let (w, ts, env) = (Arc::clone(&w), ts.clone(), env.clone());
            H::spawn(move || {
                for j in 0..2 {
                    let r = put(&w, &ts, 20 + 2 * i + j, 256)
                        .and_then(|a| w.commit(a.end, CommitMode::On).map(|()| a.end));
                    match r {
                        Ok(end) => {
                            let (got, _) = after(&proven(&env), &from)?;
                            if got < end {
                                return Err(format!("acked at {end} over {got}"));
                            }
                        }
                        Err(StoreError::Env(_)) if fail.is_some() => return Ok(()),
                        Err(e) => return Err(said(e)),
                    }
                }
                Ok(())
            })
        })
        .collect();
    let by = Arc::clone(&w);
    threads.push(H::spawn(move || match by.recycle_below(from.start) {
        Err(StoreError::Env(_)) if fail.is_some() => Ok(()),
        r => r.map_err(said),
    }));
    joined::<H>(threads)?;
    let ops = &env.ops()[began..];
    let failed = ops.iter().position(|o| matches!(o, Did::Failed(..)));
    if let Some(at) = failed {
        let turn = |o: &&Did| {
            matches!(
                o,
                Did::Create(..)
                    | Did::SetLen(..)
                    | Did::SyncAll(..)
                    | Did::Rename(..)
                    | Did::SyncDir(..)
            )
        };
        // A write or a sync that fails is not of a turn, and one may be running.
        let of_a_turn = !matches!(ops[at], Did::Failed("write_at" | "sync_data", _));
        if let Some(o) = ops[at..].iter().find(turn).filter(|_| of_a_turn) {
            return Err(format!("{o:?} after {:?}", ops[at]));
        }
        return match w.commit(0, CommitMode::On) {
            Err(StoreError::Env(_)) => Ok(()),
            other => Err(format!("the stop: {other:?}")),
        };
    }
    // The call to fail may not have been reached.
    let end = w.position().map_err(said)?;
    let (got, seen) = on_disk(&env, &from)?;
    let commits = seen.iter().filter(|s| s.n >= 20).count();
    if (got, commits) != (end, 4) {
        return Err(format!("{commits} commits to {got}, of 4 to {end}"));
    }
    match ops.iter().filter(|o| matches!(o, Did::Rename(..))).count() {
        2 => Ok(()),
        n => Err(format!("{n} renames")),
    }
}

/// §12.4 "The stop": makings and renames one at a time, each choosing its
/// target in its turn.
#[test]
fn turns_without_a_failure() {
    let bounds = sampled(0xA7CB_0003, 20_000);
    all(&bounds, "no failure", || turns::<Shuttle>(None));
}

/// `t_ack_prefix`'s failed-making form with a recycling rename that fails
/// (A-6c-F3), and with its sync of `wal/`; and each call of a making.
#[test]
fn turns_with_a_failing_rename() {
    let bounds = sampled(0xA7CB_0004, 20_000);
    all(&bounds, "rename 0", || {
        turns::<Shuttle>(Some(("rename", 0)))
    });
    all(&bounds, "rename 1", || {
        turns::<Shuttle>(Some(("rename", 1)))
    });
    all(&bounds, "sync_dir 0", || {
        turns::<Shuttle>(Some(("sync_dir", 0)))
    });
    all(&bounds, "sync_dir 1", || {
        turns::<Shuttle>(Some(("sync_dir", 1)))
    });
    all(&bounds, "list_dir 1", || {
        turns::<Shuttle>(Some(("list_dir", 1)))
    });
}

#[test]
fn turns_with_a_failing_making() {
    let bounds = sampled(0xA7CB_0005, 20_000);
    all(&bounds, "open 0", || turns::<Shuttle>(Some(("open", 0))));
    all(&bounds, "sync_all 0", || {
        turns::<Shuttle>(Some(("sync_all", 0)))
    });
    all(&bounds, "write_at 1", || {
        turns::<Shuttle>(Some(("write_at", 1)))
    });
    all(&bounds, "sync_data 0", || {
        turns::<Shuttle>(Some(("sync_data", 0)))
    });
}

/// §9.2 item 5 after a wait for the turn: inside a recycling's listing, which
/// holds the turn, a commit starts that needs it, for its sync or, if `making`,
/// for the making of its segment. Then the store fails elsewhere. The commit
/// can have the turn only after that, so it begins no call at all.
fn turn_after_a_failure<H: Harness>(making: bool) -> Result<(), String> {
    let env = wal_env();
    let mark = Arc::new(Poison::<H>::new());
    let at = Resume {
        append_pos: 0,
        prev_lsn: PREV_NONE.0,
        prev_crc: PREV_NONE.1,
        durable_end: 0,
    };
    let w = Writer::<_, H>::new(Arc::new(env.clone()), WalDir::PLAIN, S, 1, at, 0, 4096)
        .map_err(said)?;
    let w = Arc::new(w.in_store(Arc::clone(&mark)));
    let ts = Ts::default();
    // Four records fill segment 0 exactly, so a fifth begins segment 1.
    let mut end = 0;
    for n in 1..=4 {
        end = put(&w, &ts, n, S / 4).map_err(said)?.end;
    }
    w.commit(end, CommitMode::Off).map_err(said)?;
    if making {
        end = put(&w, &ts, 5, S / 4).map_err(said)?.end;
    }
    let turn = Flag::<H>::new();
    let failed_at = Arc::new(AtomicUsize::new(usize::MAX));
    {
        let (turn, at, disk) = (Arc::clone(&turn), Arc::clone(&failed_at), env.clone());
        env.during(env.next("list_dir", 0), move || {
            turn.set();
            (0..20).for_each(|_| H::yield_now());
            mark.raise(failure(), Context::Operation);
            at.store(disk.ops().len(), Ordering::Relaxed);
        });
    }
    let by = Arc::clone(&w);
    let commits = H::spawn(move || {
        turn.wait();
        match by.commit(end, CommitMode::On) {
            Err(StoreError::Stopped(_)) => Ok(()),
            other => Err(format!("a commit answers {other:?}")),
        }
    });
    // Nothing lies below 0: the turn is all this takes.
    let recycled = w.recycle_below(0);
    joined::<H>(vec![commits])?;
    recycled.map_err(said)?;
    let ops = env.ops();
    let late = ops.iter().skip(failed_at.load(Ordering::Relaxed));
    match late
        .into_iter()
        .find(|o| !matches!(o, Did::Quiet("list_dir")))
    {
        None => Ok(()),
        Some(o) => Err(format!("{o:?} after the failure")),
    }
}

#[test]
fn a_wait_for_the_turn_sees_a_failure() {
    let bounds = sampled(0xA7CB_000D, 10_000);
    all(&bounds, "a sync", || turn_after_a_failure::<Shuttle>(false));
    all(&bounds, "a making", || {
        turn_after_a_failure::<Shuttle>(true)
    });
}

// ---------------------------------------------------------------------
// The whole store
// ---------------------------------------------------------------------

fn failure() -> StoreError {
    StoreError::Env(EnvError::Io {
        op: "read_at",
        path: "the test's".into(),
        kind: std::io::ErrorKind::Other,
        detail: String::new(),
    })
}

/// §9.2 items 3 and 4, from the pool to the WAL: a commit waits for a batch whose
/// write ends only once that commit has returned.
fn pool_wakes_the_wal<H: Harness>() -> Result<(), String> {
    let env = LogEnv::new(None);
    let (work, _ckpt) = Work::<_, H>::create_in(&env, 4, Arc::new(|_| {})).map_err(said)?;
    let (writing, returned) = (Flag::<H>::new(), Flag::<H>::new());
    {
        let (writing, returned) = (Arc::clone(&writing), Arc::clone(&returned));
        env.during(env.next("write_at", 0), move || {
            writing.set();
            returned.wait();
        });
    }
    let stopped = |r: Result<(), StoreError>| match r {
        Err(StoreError::Stopped(_)) => Ok(()),
        other => Err(format!("a commit answers {other:?}")),
    };
    let a = Arc::clone(&work);
    let held = H::spawn(move || stopped(a.commit(true)));
    writing.wait();
    let b = Arc::clone(&work);
    let waits = H::spawn(move || {
        let r = b.commit(true);
        returned.set();
        stopped(r)
    });
    let c = Arc::clone(&work);
    let fails = H::spawn(move || {
        c.pool.fail_stop(failure(), ());
        Ok(())
    });
    joined::<H>(vec![held, waits, fails])
}

/// The other way: a thread waits for the gate, which another gives back only
/// once the first has returned; a commit's sync fails.
fn wal_wakes_the_pool<H: Harness>() -> Result<(), String> {
    let env = LogEnv::new(None);
    let (work, _ckpt) = Work::<_, H>::create_in(&env, 4, Arc::new(|_| {})).map_err(said)?;
    env.fail_next("sync_data", 0);
    let (gated, returned) = (Flag::<H>::new(), Flag::<H>::new());
    let holds = {
        let (work, gated, returned) =
            (Arc::clone(&work), Arc::clone(&gated), Arc::clone(&returned));
        H::spawn(move || {
            let gate = work.pool.gate_exclusive().map_err(said)?;
            gated.set();
            returned.wait();
            drop(gate);
            Ok(())
        })
    };
    gated.wait();
    let by = Arc::clone(&work);
    let waits = H::spawn(move || {
        let r = by.pool.gate_shared().map(|_| ());
        returned.set();
        match r {
            Err(StoreError::Stopped(_)) => Ok(()),
            other => Err(format!("the gate answers {other:?}")),
        }
    });
    let by = Arc::clone(&work);
    let fails = H::spawn(move || match by.commit(true) {
        Err(StoreError::Env(_)) => Ok(()),
        other => Err(format!("{other:?} from a failed sync")),
    });
    joined::<H>(vec![holds, waits, fails])
}

#[test]
fn one_failure_wakes_both() {
    let bounds = sampled(0xA7CB_0006, 50_000);
    all(&bounds, "pool to WAL", pool_wakes_the_wal::<Shuttle>);
    all(&bounds, "WAL to pool", wal_wakes_the_pool::<Shuttle>);
}

/// The segments recycled in the executions without a failure, and the workload's states.
static RENAMES: AtomicUsize = AtomicUsize::new(0);
static ORACLE: OnceLock<Vec<Tree>> = OnceLock::new();

/// Two committing threads, one of which applies, beside two checkpoints; with
/// `fail`, one call fails. What a power cut leaves at every ack, at every step 5
/// and at the end opens, and has every acknowledged commit.
fn store<H: Harness>(fail: Option<(&'static str, usize)>) -> Result<(), String> {
    let env = LogEnv::new(None);
    let to = env.clone();
    let say: Arc<dyn Fn(Note) + Send + Sync> = Arc::new(move |n| to.note(n));
    let (work, ckpt) = Work::<_, H>::create_in(&env, 3, Arc::clone(&say)).map_err(said)?;
    ckpt.set_hook(Some(Arc::new(move |at, m| say(Note::Point(at, m.clone())))));
    for _ in 0..5 {
        work.commit(false).map_err(said)?;
        work.apply().map_err(said)?;
    }
    // Meta 1 starts past segment 0, so the second checkpoint after it recycles.
    ckpt.checkpoint().map_err(said)?;
    if let Some((op, n)) = fail {
        env.fail_next(op, n);
    }
    env.pausing(H::yield_now);
    let ends = move |r: Result<(), StoreError>| match r {
        Err(StoreError::Env(_) | StoreError::Stopped(_)) if fail.is_some() => Ok(()),
        r => r.map_err(said),
    };
    let (a, b) = (Arc::clone(&work), Arc::clone(&work));
    let threads = vec![
        H::spawn(move || {
            ends((0..3).try_for_each(|_| {
                a.commit(true)?;
                a.apply().map(|_| ())
            }))
        }),
        H::spawn(move || ends((0..3).try_for_each(|i| b.commit(i == 2)))),
        H::spawn(move || ends((0..2).try_for_each(|_| ckpt.checkpoint().map(|_| ())))),
    ];
    joined::<H>(threads)?;
    let ops = env.ops();
    let renames = ops.iter().filter(|o| matches!(o, Did::Rename(..))).count();
    if fail.is_none() {
        RENAMES.fetch_add(renames, Ordering::Relaxed);
    }
    check_log(&ops, ORACLE.get_or_init(|| oracle(20)), |_, op| {
        matches!(
            op,
            Did::Note(Note::Acked(_) | Note::Point(CkptPoint::MetaSynced, _))
        )
    })
}

/// One test for each call that fails, so that they run at once.
macro_rules! stores {
    ($($name:ident: $seed:expr, $fail:expr;)*) => {$(
        #[test]
        fn $name() {
            let began = std::time::Instant::now();
            // Without a failure the runs are longest and all of them end: both
            // schedulers. With one, the random one.
            let bounds = sampled($seed, 200_000);
            let fail: Option<(&'static str, usize)> = $fail;
            let most = if fail.is_some() { 1 } else { 2 };
            all(&bounds[..most], "a store", move || store::<Shuttle>(fail));
            println!("{fail:?}: {:?}", began.elapsed());
            if fail.is_none() {
                let renames = RENAMES.load(Ordering::Relaxed);
                println!("{renames} renames");
                assert!(renames > 1000, "{renames} renames");
            }
        }
    )*};
}

stores! {
    a_store_without_a_failure: 0xA7CB_0007, None;
    a_store_whose_rename_fails: 0xA7CB_0008, Some(("rename", 0));
    a_store_whose_sync_dir_fails: 0xA7CB_0009, Some(("sync_dir", 0));
    a_store_whose_sync_data_fails: 0xA7CB_000A, Some(("sync_data", 1));
    a_store_whose_sync_all_fails: 0xA7CB_000B, Some(("sync_all", 1));
}
