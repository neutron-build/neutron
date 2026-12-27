//! A checkpoint over the group-commit writer (card A-7c-B; S-STORE §13 steps 0,
//! 1 and 6, §12.4, §12.6, §9.2): what the flip reads, what step 1 waits for,
//! what a recycling shares with the makings, and one failure for the pool and
//! the WAL.
//!
//! [`every_call_beside`] is the matrix: every call a run of checkpoints makes,
//! times everything that another thread may do inside it. The interleavings
//! that no call marks are `ckpt_wal_race`'s.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ckpt_support;
mod wal_common;

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Barrier;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::ThreadId;
use std::time::Duration;

use ckpt_support::disk::{LogEnv, Note, Op as Did, When};
use ckpt_support::known::{Known, check_log};
use ckpt_support::work::{BOOT, Ckpt, SEG, W_BUF, Work, oracle};
use ckpt_support::{in_parallel, lock, said};
use nucleus_env::{EnvError, MemEnv};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::buf::{Hold, Restart};
use nucleus_store::ckpt::{CkptPoint, CommitSide, WalCut};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use nucleus_store::wal::append::{Appended, Resume};
use nucleus_store::wal::segment::WalDir;
use nucleus_store::wal::writer::{CommitMode, Writer};
use nucleus_store::wal::{Body, Op, PREV_NONE, Record, RecordKind, TxnId};
use wal_common::{S, collect, start, wal_dir};

/// Longer than any step here takes; its end is a thread that never returns.
const LONG: Duration = Duration::from_secs(60);

/// Run `f` on a thread of its own; its answer comes through the channel.
fn aside<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Receiver<T> {
    let (to, from) = channel();
    std::thread::spawn(move || to.send(f()));
    from
}

/// What a thread of [`aside`] answers.
fn answer<T>(what: &str, from: &Receiver<T>) -> T {
    from.recv_timeout(LONG)
        .unwrap_or_else(|e| panic!("{what}: {e}"))
}

fn store(callers: u32) -> (LogEnv, Arc<Work<LogEnv>>, Ckpt<LogEnv>) {
    let env = LogEnv::new(None);
    let to = env.clone();
    let (work, ckpt) = Work::create_for(&env, callers, Arc::new(move |n| to.note(n))).unwrap();
    (env, work, ckpt)
}

fn chunk(n: u64, bytes: &[u8]) -> Record<'_> {
    Record {
        txn: TxnId { boot: BOOT, n },
        body: Body::Chunk {
            seq: 0,
            ops: vec![Op::Ddl { bytes }],
        },
    }
}

fn commit(n: u64, bytes: &[u8]) -> Record<'_> {
    Record {
        txn: TxnId { boot: BOOT, n },
        body: Body::Commit {
            commit_ts: 1,
            ops: vec![Op::Ddl { bytes }],
        },
    }
}

// ---------------------------------------------------------------------
// The flip
// ---------------------------------------------------------------------

/// A record of the model's stream.
#[derive(Debug, Clone, Copy)]
struct Rec {
    lsn: u64,
    /// The record before it.
    prev: (u64, u32),
    kind: RecordKind,
    n: u64,
    ts: u64,
}

/// §12.6's replay start, from the whole stream: the lowest of the first commit
/// above `t`, the first `Chunk` of each transaction that has no marker at or
/// below `t`, and the append position, with the record before it.
fn start_of(stream: &[Rec], end: (u64, (u64, u32)), t: u64) -> (u64, (u64, u32)) {
    let decided = |n: u64| {
        stream
            .iter()
            .any(|r| r.kind == RecordKind::CommitMarker && r.n == n && r.ts <= t)
    };
    stream
        .iter()
        .find(|r| match r.kind {
            RecordKind::Chunk => !decided(r.n),
            RecordKind::SegmentEnd => false,
            _ => r.ts > t,
        })
        .map_or(end, |r| (r.lsn, r.prev))
}

/// §13 step 0 item 2 and §12.6: random streams of chunked and whole commits,
/// with flips between them at frontiers that lag, each held to [`start_of`];
/// and the walk from each start finds the chain unbroken.
#[test]
fn flip_against_a_model() {
    let mut rng = 0x0A7C_B001_u64;
    let mut next = move |n: u64| {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng % n
    };
    let (mut flips, mut chunks_first, mut commits_first, mut at_end) = (0, 0, 0, 0);
    for round in 0..400 {
        let env = MemEnv::new(7);
        wal_dir(&env);
        let at = Resume {
            append_pos: 0,
            prev_lsn: PREV_NONE.0,
            prev_crc: PREV_NONE.1,
            durable_end: 0,
        };
        let w: Writer<_, StdPrimitives> =
            Writer::new(&env, WalDir::PLAIN, S, BOOT, at, 0, 1 << 20).unwrap();
        let mut stream: Vec<Rec> = Vec::new();
        let mut end = (0, PREV_NONE);
        let (mut ts, mut frontier, mut txn) = (0, 0, 0);
        let mut open: Vec<u64> = Vec::new();
        let mut cuts: Vec<WalCut> = Vec::new();
        let bytes = [7; 200];
        for _ in 0..40 {
            let len = 10 + next(180) as usize;
            let mut put = |kind, n, ts, a: Appended| {
                if let Some(hop) = a.segment_end {
                    stream.push(Rec {
                        lsn: hop.0,
                        prev: end.1,
                        kind: RecordKind::SegmentEnd,
                        n: 0,
                        ts: 0,
                    });
                    end.1 = hop;
                }
                stream.push(Rec {
                    lsn: a.lsn,
                    prev: end.1,
                    kind,
                    n,
                    ts,
                });
                end = (a.end, (a.lsn, a.crc));
            };
            match next(8) {
                0..=2 => {
                    txn += 1;
                    ts += 1 + next(3);
                    let (a, _) = w
                        .append_commit(&commit(txn, &bytes[..len]), || Ok(ts))
                        .unwrap();
                    put(RecordKind::Commit, txn, ts, a);
                }
                3 => {
                    // A transaction's first chunk, or another of one that is open.
                    let n = if open.is_empty() || next(2) == 0 {
                        txn += 1;
                        open.push(txn);
                        txn
                    } else {
                        open[next(open.len() as u64) as usize]
                    };
                    put(
                        RecordKind::Chunk,
                        n,
                        0,
                        w.append_chunk(&chunk(n, &bytes[..len])).unwrap(),
                    );
                }
                4 if !open.is_empty() => {
                    let n = open.remove(next(open.len() as u64) as usize);
                    ts += 1;
                    let marker = Record {
                        txn: TxnId { boot: BOOT, n },
                        body: Body::CommitMarker {
                            commit_ts: 1,
                            nchunks: 1,
                        },
                    };
                    let (a, _) = w.append_commit(&marker, || Ok(ts)).unwrap();
                    put(RecordKind::CommitMarker, n, ts, a);
                }
                5 => {
                    frontier += next(ts - frontier + 1);
                    w.applied(frontier).unwrap();
                }
                6 | 7 => {
                    // The frontier may move between the read of T and the flip.
                    w.flip_begins().unwrap();
                    let t = frontier;
                    frontier += next(ts - frontier + 1);
                    w.applied(frontier).unwrap();
                    let cut = w.flip(t).unwrap();
                    let want = start_of(&stream, end, t);
                    let got = (cut.start, (cut.start_prev, cut.start_prev_crc));
                    assert_eq!(got, want, "round {round}, T = {t}: {stream:#?}");
                    assert_eq!((cut.ckpt_end, cut.ts_hi), (end.0, ts), "round {round}");
                    let first = stream.iter().find(|r| r.lsn == cut.start).map(|r| r.kind);
                    match first {
                        Some(RecordKind::Chunk) => chunks_first += 1,
                        Some(_) => commits_first += 1,
                        None => at_end += 1,
                    }
                    flips += 1;
                    cuts.push(cut);
                }
                _ => {}
            }
        }
        w.commit(end.0, CommitMode::Off).unwrap();
        for c in cuts {
            let from = start(c.start, (c.start_prev, c.start_prev_crc), BOOT);
            let (walk, _) = collect(&env, &from).unwrap();
            assert_eq!(walk.valid_end(), Some(end.0), "{c:?}: {:?}", walk.end);
        }
    }
    println!(
        "{flips} flips: {chunks_first} at a chunk, {commits_first} at a commit, {at_end} at the end"
    );
    assert!(chunks_first > 500 && commits_first > 500 && at_end > 100);
}

/// A commit that was forgotten though the flip's `T` is below it is an engine
/// bug, never a start past it.
#[test]
fn a_forgotten_commit_is_an_error() {
    let (_, work, _) = store(1);
    for _ in 0..3 {
        work.commit(false).unwrap();
    }
    work.side.wal.applied(2).unwrap();
    let e = work.side.wal.cut(1).unwrap_err();
    assert_eq!(e.sqlstate(), Sqlstate::InternalError, "{e:?}");
}

/// The flip ends its announcement: a commit appended after it, once the
/// frontier has passed it, is forgotten again, as a flip below it shows. Else
/// each commit would stay, about 40 bytes, until the next flip (card
/// A-7c-B-F2; mutant FLIPPING-STAYS).
#[test]
fn applied_forgets_again_after_a_flip() {
    let (_, work, _) = store(1);
    let wal = &work.side.wal;
    for _ in 0..3 {
        work.commit(false).unwrap();
    }
    wal.writer().flip_begins().unwrap();
    // Announced: nothing is forgotten, so the flip can name commit 3.
    wal.applied(3).unwrap();
    wal.cut(2).unwrap();
    for _ in 0..2 {
        work.commit(false).unwrap();
    }
    wal.applied(5).unwrap();
    let e = wal.cut(3).unwrap_err();
    assert_eq!(e.sqlstate(), Sqlstate::InternalError, "{e:?}");
}

/// With two committers an ack may be reported after a later one's: what was
/// acknowledged is the highest, not the last (card A-7c-B-F2; mutant
/// KNOWN-LAST-ACK).
#[test]
fn the_judge_keeps_the_highest_ack() {
    let mut known = Known::default();
    for ts in [1, 3, 2] {
        known.step(&Did::Note(Note::Acked(ts)));
    }
    assert_eq!(known.acked, 3);
}

// ---------------------------------------------------------------------
// The matrix
// ---------------------------------------------------------------------

/// What another thread does inside a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Beside {
    /// A flip: under every call it returns at once, whatever that call is part
    /// of (§12.4: the append section is a leaf, and nobody holds the
    /// I-WAL-TS-ORDER section over a call; `t_append_section_leaf`'s flip form).
    Flip,
    /// A commit, acknowledged: it may wait for the call to end.
    Commit,
    /// A gated operation that appends a chunk, as a materialise step does.
    Chunk,
    /// A failure of the pool's: nothing is begun after it.
    Fail,
}

/// The calls that go on with a making or a rename that has begun, and the ones
/// that follow each in its turn (§12.4 "The stop": the turn is one step).
fn ends_the_turn(first: &Did, op: &Did) -> bool {
    let making = matches!(first, Did::Quiet(_) | Did::Create(..) | Did::SetLen(..));
    match op {
        Did::Create(..) => matches!(first, Did::Quiet(_)),
        Did::SetLen(..) | Did::SyncAll(..) => making,
        Did::SyncDir(d, _) => {
            d.starts_with("wal-") && (making || matches!(first, Did::SyncAll(..) | Did::Rename(..)))
        }
        _ => false,
    }
}

/// How the thread beside ends.
type Answer = Receiver<Result<(), String>>;

/// One run of the matrix.
fn beside(n: usize, what: Beside) -> Result<(), String> {
    let env = LogEnv::new(None);
    let made: Arc<OnceLock<Arc<Work<LogEnv>>>> = Arc::default();
    let done: Arc<Mutex<Option<Answer>>> = Arc::default();
    let logged: Arc<Mutex<usize>> = Arc::default();
    {
        let (made, done, disk) = (Arc::clone(&made), Arc::clone(&done), env.clone());
        let logged = Arc::clone(&logged);
        env.during(When::Call(n), move || {
            let Some(work) = made.get().cloned() else {
                return;
            };
            let act = aside(move || match what {
                Beside::Flip => {
                    let t = CommitSide::applied(&work.side.wal).map_err(said)?;
                    let cut = work.side.wal.cut(t).map_err(said)?;
                    (cut.start <= cut.ckpt_end)
                        .then_some(())
                        .ok_or(format!("{cut:?}"))
                }
                Beside::Commit => work.commit(true).map_err(said),
                Beside::Chunk => {
                    let gate = work.pool.gate_shared().map_err(said)?;
                    let rec = chunk(1_000_000, &[1; 100]);
                    let r = work.side.wal.append_chunk(&rec, &Hold::gated(&gate));
                    r.map(|_| ()).map_err(said)
                }
                Beside::Fail => {
                    let e = EnvError::Io {
                        op: "read_at",
                        path: "the test's".into(),
                        kind: std::io::ErrorKind::Other,
                        detail: String::new(),
                    };
                    work.pool.fail_stop(StoreError::Env(e), ());
                    Ok(())
                }
            });
            // A flip and a failure wait for nothing that a call can hold up.
            let at_once = matches!(what, Beside::Flip | Beside::Fail);
            let wait = if at_once {
                LONG
            } else {
                Duration::from_millis(4)
            };
            let early = act.recv_timeout(wait);
            *lock(&logged) = disk.ops().len();
            *lock(&done) = Some(match early {
                Ok(r) => aside(move || r),
                Err(_) if at_once => aside(move || Err(format!("{what:?} waits"))),
                Err(_) => act,
            });
        });
    }
    let run = {
        let (env, to) = (env.clone(), env.clone());
        aside(move || {
            let say = Arc::new(move |n| to.note(n));
            Work::run_beside(&env, 2, 3, say, |w| {
                made.set(Arc::clone(w)).ok().unwrap();
            })
            .map_err(said)
        })
    };
    let out = run.recv_timeout(LONG).map_err(|_| "the run hangs")?;
    let Some(act) = lock(&done).take() else {
        // The call is of the store's creation, which nothing runs beside.
        return out;
    };
    let act = act
        .recv_timeout(LONG)
        .map_err(|_| "the thread beside hangs")?;
    act?;
    let (ops, from) = (env.ops(), *lock(&logged));
    if what == Beside::Fail {
        if out.is_ok() {
            return Err("the run goes on".into());
        }
        let mut after = ops[from..].iter().filter(|o| !matches!(o, Did::Note(_)));
        // The call itself, whose thread had looked before the failure.
        let first = after.next().ok_or("the call is not there")?;
        if let Some(op) = after.find(|o| o.acts() && !ends_the_turn(first, o)) {
            let short = |o: &Did| format!("{o:?}").chars().take(40).collect::<String>();
            return Err(format!(
                "{} after a failure inside {}",
                short(op),
                short(first)
            ));
        }
    } else {
        out?;
    }
    let oracle = oracle(200);
    check_log(&ops, &oracle, |i, op| {
        (from..from + 6).contains(&i)
            || matches!(op, Did::Note(Note::Point(CkptPoint::MetaSynced, _)))
    })
}

fn matrix_of(what: Beside) {
    let env = LogEnv::new(None);
    Work::run_beside(&env, 2, 3, Arc::new(|_| {}), |_| {}).unwrap();
    let calls = env.calls();
    // A wrong one may be a wait to its limit: a few are enough.
    let many = AtomicUsize::new(0);
    let found = in_parallel(calls, |n| {
        if many.load(Ordering::Relaxed) >= 8 {
            return Ok(());
        }
        beside(n, what).map_err(|e| {
            many.fetch_add(1, Ordering::Relaxed);
            format!("call {n}: {e}")
        })
    });
    let wrong: Vec<String> = found.into_iter().filter_map(Result::err).collect();
    println!(
        "{what:?} inside each of {calls} calls: {} wrong",
        wrong.len()
    );
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(8)]);
}

#[test]
fn every_call_beside_a_flip() {
    matrix_of(Beside::Flip);
}

#[test]
fn every_call_beside_a_commit() {
    matrix_of(Beside::Commit);
}

#[test]
fn every_call_beside_a_chunk() {
    matrix_of(Beside::Chunk);
}

#[test]
fn every_call_beside_a_failure() {
    matrix_of(Beside::Fail);
}

// ---------------------------------------------------------------------
// Step 1
// ---------------------------------------------------------------------

/// `t_wal_start` on step 1: the flip lies at a segment's first LSN, all of the
/// WAL is applied, and a power cut after step 5 loses all that was not synced:
/// the start segment is there, with its length.
#[test]
fn t_wal_start() {
    let (env, work, ckpt) = store(1);
    let seg = u64::from(SEG);
    // A record's bytes around its op's.
    let (_, at) = work.append(100).unwrap();
    let around = at.end - at.lsn - 100;
    loop {
        let room = seg - work.side.wal.writer().position().unwrap() % seg;
        // Another record of 100 bytes must leave more than `around`, or the next
        // one hops and the search never ends.
        if room > around && room - around <= 100 + around {
            work.append((room - around) as usize).unwrap();
            break;
        }
        // Not so long that what is left is shorter than a SegmentEnd.
        work.append(100).unwrap();
    }
    let pos = work.side.wal.writer().position().unwrap();
    assert_eq!(pos % seg, 0, "the test's own arithmetic");
    while work.apply().unwrap() {}
    let to = env.clone();
    ckpt.set_hook(Some(Arc::new(move |at, m| {
        to.note(Note::Point(at, m.clone()))
    })));
    ckpt.checkpoint().unwrap();
    let ops = env.ops();
    let meta = ops.iter().rev().find_map(|o| match o {
        Did::Note(Note::Point(CkptPoint::Done, m)) => Some(m.clone()),
        _ => None,
    });
    let meta = meta.unwrap();
    assert_eq!((meta.wal_start_lsn, meta.wal_ckpt_end), (pos, pos));
    check_log(&ops, &oracle(200), |_, _| true).unwrap();
}

/// `t_ckpt_sync_prefix`: one batch is written and not synced, the next one is
/// not written, and a third is written past it. Step 1 waits for the hole, and
/// what it covers is durable at step 5.
#[test]
fn t_ckpt_sync_prefix() {
    let (env, work, ckpt) = store(3);
    work.commit(false).unwrap();
    let synced = Arc::new(Mutex::new(false));
    let to = env.clone();
    let seen = Arc::clone(&synced);
    ckpt.set_hook(Some(Arc::new(move |at, m| {
        to.note(Note::Point(at, m.clone()));
        *lock(&seen) |= at == CkptPoint::WalSynced;
    })));
    let ckpt = Arc::new(ckpt);
    let run = Arc::new(Mutex::new(None));
    {
        let (work, run, synced) = (Arc::clone(&work), Arc::clone(&run), Arc::clone(&synced));
        env.during(env.next("write_at", 0), move || {
            // The hole: this batch's write has not happened.
            let (_, third) = work.append(130).unwrap();
            let w = work.side.wal.writer();
            assert!(w.write_ready().unwrap());
            assert!(w.frontiers().unwrap().0 < third.lsn);
            *lock(&run) = Some(aside(move || ckpt.checkpoint()));
            std::thread::sleep(Duration::from_millis(100));
            assert!(!*lock(&synced), "step 1 has passed a hole");
        });
    }
    work.commit(false).unwrap();
    let run = lock(&run).take().unwrap();
    answer("the checkpoint", &run).unwrap();
    assert!(*lock(&synced));
    check_log(&env.ops(), &oracle(200), |_, _| true).unwrap();
}

// ---------------------------------------------------------------------
// The turn
// ---------------------------------------------------------------------

/// Commit until the first `n` segments are full, and make all of it durable.
fn fill(work: &Work<LogEnv>, n: u64) {
    while work.side.wal.writer().position().unwrap() < n * u64::from(SEG) + 200 {
        work.commit(true).unwrap();
    }
}

fn renames(ops: &[Did]) -> usize {
    let segment = |o: &&Did| matches!(o, Did::Rename(_, to) if to.starts_with("wal-"));
    ops.iter().filter(segment).count()
}

/// `t_gated_xx001_poisons`' turn variant, its first half: while a making has
/// not synced `wal/`, no recycling renames.
#[test]
fn a_rename_waits_for_a_making() {
    let (env, work, _) = store(2);
    fill(&work, 3);
    // The next record that crosses into a segment makes it.
    let (disk, by) = (env.clone(), Arc::clone(&work));
    let run = Arc::new(Mutex::new(None));
    let to = Arc::clone(&run);
    let end = Arc::new(Mutex::new(0));
    let reached = Arc::clone(&end);
    env.during(env.next("sync_dir", 0), move || {
        let bound = 2 * u64::from(SEG);
        let goes = Arc::clone(&by);
        *lock(&to) = Some(aside(move || goes.side.wal.recycle_below(bound)));
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(renames(&disk.ops()), 0, "a rename beside a making");
        // Meanwhile the append position passes two segments nobody has made.
        while by.side.wal.writer().position().unwrap() < 6 * u64::from(SEG) {
            by.append(130).unwrap();
        }
        *lock(&reached) = by.side.wal.writer().position().unwrap();
    });
    fill(&work, 4);
    let run = lock(&run).take().unwrap();
    answer("the recycling", &run).unwrap();
    assert_eq!(renames(&env.ops()), 2);
    // §12.1: a target lies above the append position's segment.
    for op in env.ops() {
        if let Did::Rename(_, to) = op {
            // The page file gets its name by a rename too.
            let Some((_, at)) = to.split_once('/') else {
                continue;
            };
            let at = at.trim_end_matches(".log");
            let at = u64::from_str_radix(at, 16).unwrap();
            assert!(at > *lock(&end), "{to} is not above {}", lock(&end));
        }
    }
    // The writer goes on into the segments that were recycled.
    fill(&work, 8);
}

/// Its second half: a rename's sync of `wal/` fails while a batch waits to make
/// its segment. Nothing is made after that, and the batch's commit fails.
#[test]
fn no_making_after_a_failed_rename() {
    for op in ["rename", "sync_dir"] {
        let (env, work, _) = store(2);
        fill(&work, 3);
        // Up to where the next commit crosses into a segment.
        while work.side.wal.writer().position().unwrap() % u64::from(SEG) < 850 {
            work.commit(true).unwrap();
        }
        let when = env.fail_next(op, 0);
        let by = Arc::clone(&work);
        let run = Arc::new(Mutex::new(None));
        let to = Arc::clone(&run);
        env.during(when, move || {
            *lock(&to) = Some(aside(move || by.commit(true)));
            std::thread::sleep(Duration::from_millis(100));
        });
        let e = work.side.wal.recycle_below(2 * u64::from(SEG)).unwrap_err();
        assert!(matches!(e, StoreError::Env(_)), "{op}: {e:?}");
        let run = lock(&run).take().unwrap();
        answer("the batch", &run).unwrap_err();
        let ops = env.ops();
        let failed = ops.iter().position(|o| matches!(o, Did::Failed(..)));
        let after = ops[failed.unwrap()..].iter().find(|o| o.acts());
        assert!(matches!(after, Some(Did::Failed(..))), "{op}: {after:?}");
        let more = ops[failed.unwrap() + 1..].iter().find(|o| o.acts());
        assert_eq!(more, None, "{op}");
    }
}

/// Step 6 recycles below a durable meta's start, which `durable_end` has
/// passed: a bound above it is an engine bug, and nothing is renamed.
#[test]
fn no_recycling_above_durable_end() {
    let (env, work, _) = store(1);
    while work.side.wal.writer().position().unwrap() < 2 * u64::from(SEG) + 200 {
        work.commit(false).unwrap();
    }
    let from = env.ops().len();
    let e = work.side.wal.recycle_below(u64::from(SEG)).unwrap_err();
    assert_eq!(e.sqlstate(), Sqlstate::InternalError, "{e:?}");
    assert!(!env.ops()[from..].iter().any(Did::acts));
}

// ---------------------------------------------------------------------
// One failure
// ---------------------------------------------------------------------

/// Every later call into the store fails, with the class of the first failure.
fn all_refused(work: &Arc<Work<LogEnv>>, ckpt: &Ckpt<LogEnv>, class: Sqlstate, what: &str) {
    assert_eq!(work.pool.poison().class(), Some(class), "{what}: the mark");
    let wal = &work.side.wal;
    // The read comes first: nothing of the checkpoint's has run since.
    let read = BTree::at(&work.pool, work.root).pages().map(|_| ());
    let calls = [
        ("a read", read),
        ("an append", wal.admit(&commit(999, &[1; 9])).map(drop)),
        (
            "a chunk",
            wal.append_chunk(&chunk(998, &[1; 9]), &Hold::nothing())
                .map(|_| ()),
        ),
        ("an ack of what was durable", wal.commit(0, CommitMode::On)),
        ("an ack of what was written", wal.commit(0, CommitMode::Off)),
        ("step 1", wal.writer().sync_ready().map(|_| ())),
        ("step 6", wal.recycle_below(0)),
        ("a checkpoint", ckpt.checkpoint().map(|_| ())),
    ];
    for (call, r) in calls {
        match r {
            Err(e) if e.sqlstate() == class => {}
            other => panic!("{what}: {call} answers {other:?}"),
        }
    }
}

/// Card FLAKE-3: how many writes begun after the failure, with the store not
/// stopped, the held failing thread waits for: past the two that a count of
/// the calls after the failure let.
const MORE: usize = 4;

/// What a thread that had looked before the store stopped may still begin
/// (§9.2 item 5; §12.4 "The stop": one that looked before the stop may finish
/// that one step): the rest of a segment's making and the write that asked for
/// it, one write, or one `sync_data`.
fn rest_of_a_step(begins: &[&'static str]) -> bool {
    const MAKING: [&str; 4] = ["open", "set_len", "sync_all", "sync_dir"];
    let (mut i, mut next) = (0, 0);
    while i < begins.len()
        && let Some(k) = MAKING[next..].iter().position(|m| *m == begins[i])
    {
        (next, i) = (next + k + 1, i + 1);
    }
    let (making, rest) = begins.split_at(i);
    (making.is_empty() || making.last() == Some(&"sync_dir"))
        && matches!(rest, [] | ["write_at"] | ["sync_data"])
}

/// Writes whose beginning was noted after the failure, with the store not
/// stopped when they began.
fn fresh(ops: &[Did]) -> usize {
    let at = ops
        .iter()
        .rposition(|o| matches!(o, Did::Failed(..)))
        .unwrap();
    ops[at + 1..]
        .iter()
        .filter(|o| matches!(o, Did::Note(Note::Began("write_at", false, _))))
        .count()
}

/// What was begun from the failure on, each call with the thread that made
/// it, a star once the store had stopped: for an assertion's message.
fn begun_from(ops: &[Did], at: usize) -> String {
    ops[at..]
        .iter()
        .filter_map(|o| match o {
            Did::Failed(op, _) => Some(format!(" {op} FAILED")),
            Did::Note(Note::Began(op, stopped, t)) => {
                Some(format!(" {op}{}({t:?})", if *stopped { "*" } else { "" }))
            }
            _ => None,
        })
        .collect()
}

/// `t_gated_xx001_poisons`, the WAL variant, for each call of the WAL path: it
/// fails with 58030 under a commit or a checkpoint; every thread that waits for
/// a frontier or for room returns, every later call into the store fails, and
/// nothing is begun once the store has stopped.
///
/// What may follow the failure is judged by when each call began, not by where
/// it ended in the log. The failing thread stops the writer and makes the mark
/// after the environment has noted the failure (§9.2 item 5: the mark takes no
/// lock, "so a write whose thread checked the mark before it was made may
/// complete"), and until then the threads beside go on beginning calls, as
/// many as they have time for; a call the failure overtook ends after it. So
/// the two rows of the WAL's own calls, the only ones beside which a thread
/// can write while the failing call has not returned, run three times: as
/// load makes them; with the failing thread held after the failure is in the
/// log until the threads beside have written past it; and with a thread
/// beside held inside the end of a segment's making, which it entered past
/// its look, until the store has stopped, so that only the look it takes
/// again before its write keeps it from writing (card FLAKE-3: counts of the
/// calls that ended after the failure failed under load).
#[test]
fn t_gated_xx001_poisons() {
    // What fails, and whether a checkpoint's step 6 makes the call.
    let rows = [
        ("write_at", false),
        ("sync_data", false),
        ("open", false),
        ("set_len", false),
        ("sync_all", false),
        ("sync_dir", false),
        ("list_dir", true),
        ("rename", true),
        ("sync_dir", true),
    ];
    const SAID: [&str; 3] = ["", ", the failing thread held", ", a making in progress"];
    for (op, step_6, pass) in rows
        .iter()
        .flat_map(|&(op, step_6)| [(op, step_6, 0), (op, step_6, 1), (op, step_6, 2)])
    {
        let (held, making) = (pass == 1, pass == 2);
        if pass > 0 && (step_6 || !matches!(op, "write_at" | "sync_data")) {
            continue;
        }
        let what = format!("{op}, step 6: {step_6}{}", SAID[pass]);
        let (env, work, ckpt) = store(5);
        fill(&work, 3);
        while work.apply().unwrap() {}
        let to = env.clone();
        let note = move |at, m: &_| to.note(Note::Point(at, nucleus_store::meta::Meta::clone(m)));
        let say = note.clone();
        ckpt.set_hook(Some(Arc::new(move |at, m| say(at, m))));
        if step_6 {
            // The next checkpoint's step 6 recycles below this one's start.
            ckpt.checkpoint().unwrap();
        }
        // Up to where the next commit crosses into a segment, which it makes.
        while !step_6 && work.side.wal.writer().position().unwrap() % u64::from(SEG) < 850 {
            work.commit(true).unwrap();
        }
        // Each call that acts notes its beginning, with whether the store had
        // stopped then, by the writer's stop or by the mark. The probe holds
        // the store weakly: the store's writer holds the environment, which
        // holds the probe.
        {
            let work = Arc::downgrade(&work);
            env.begins(move || {
                work.upgrade()
                    .is_none_or(|work| work.side.wal.writer().commit(0, CommitMode::On).is_err())
            });
        }
        let failed: Arc<Mutex<Option<ThreadId>>> = Arc::new(Mutex::new(None));
        // Held: the two threads beside wait in their first write until the
        // failing thread comes here, after the failure is in the log. A making
        // in progress: the one that makes a segment waits in the making's end
        // until the failing call has returned.
        let meet = Arc::new(Barrier::new(if making { 2 } else { 3 }));
        let maker: Arc<Mutex<Option<ThreadId>>> = Arc::new(Mutex::new(None));
        let (arrived_to, arrived) = channel();
        {
            let (log, work, failed, meet, what) = (
                env.clone(),
                Arc::clone(&work),
                Arc::clone(&failed),
                Arc::clone(&meet),
                what.clone(),
            );
            let after = move || {
                *lock(&failed) = Some(std::thread::current().id());
                if !held {
                    return;
                }
                meet.wait();
                let from = std::time::Instant::now();
                while fresh(&log.ops()) < MORE {
                    assert!(
                        from.elapsed() < LONG,
                        "{what}: too little written after the failure"
                    );
                    std::thread::sleep(Duration::from_millis(10));
                }
                assert!(
                    work.pool.poison().class().is_none()
                        && work.side.wal.writer().commit(0, CommitMode::On).is_ok(),
                    "{what}: the store stopped while the failing thread was held"
                );
            };
            env.after_failure(after);
        }
        let waiters = Arc::new(Mutex::new(Vec::new()));
        let hold = {
            let (work, waiters, env, meet, maker, arrived_to, what) = (
                Arc::clone(&work),
                Arc::clone(&waiters),
                env.clone(),
                Arc::clone(&meet),
                Arc::clone(&maker),
                arrived_to,
                what.clone(),
            );
            move || {
                if held {
                    // The next two writes are the first of the two threads
                    // beside.
                    for k in 0..2 {
                        let meet = Arc::clone(&meet);
                        env.during(env.next("write_at", k), move || {
                            meet.wait();
                        });
                    }
                }
                if making {
                    // The next sync of `wal/` ends a segment's making.
                    let (meet, maker, arrived_to) =
                        (Arc::clone(&meet), Arc::clone(&maker), arrived_to.clone());
                    env.during(env.next("sync_dir", 0), move || {
                        *lock(&maker) = Some(std::thread::current().id());
                        arrived_to.send(()).unwrap();
                        meet.wait();
                    });
                }
                let by = Arc::clone(&work);
                lock(&waiters).push(("a commit", aside(move || by.commit(true))));
                // Appends until the buffer has no room.
                let by = Arc::clone(&work);
                let fills = move || {
                    for _ in 0..2 * W_BUF / 130 {
                        by.append(130)?;
                    }
                    by.commit(true)
                };
                lock(&waiters).push(("an append", aside(fills)));
                if making {
                    answer(
                        &format!("{what}: a thread beside comes to its making's end"),
                        &arrived,
                    );
                } else {
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        };
        if step_6 {
            // Armed at step 6, past the calls of the steps before it.
            let hold = Mutex::new(Some(hold));
            let to = env.clone();
            ckpt.set_hook(Some(Arc::new(move |at, m| {
                note(at, m);
                if at == CkptPoint::SlotsReleased
                    && let Some(hold) = lock(&hold).take()
                {
                    to.during(to.fail_next(op, 0), hold);
                }
            })));
            ckpt.checkpoint().unwrap_err();
            ckpt.set_hook(None);
        } else {
            env.during(env.fail_next(op, 0), hold);
            work.commit(true).unwrap_err();
            // The store has stopped and marked: the making in progress may end.
            if making {
                meet.wait();
            }
        }
        for (who, w) in lock(&waiters).drain(..) {
            let r = answer(&format!("{what}: {who}"), &w);
            assert_eq!(
                r.unwrap_err().sqlstate(),
                Sqlstate::IoError,
                "{what}: {who}"
            );
        }
        all_refused(&work, &ckpt, Sqlstate::IoError, &what);
        // The writer's own stop: a call that would ack from a frontier already
        // reached returns the environment's error, the first stop's, not the
        // mark's refusal (§12.4 "The stop").
        assert!(
            matches!(
                work.side.wal.writer().commit(0, CommitMode::On),
                Err(StoreError::Env(_))
            ),
            "{what}: the writer's stop"
        );
        let ops = env.ops();
        let at = ops
            .iter()
            .position(|o| matches!(o, Did::Failed(..)))
            .unwrap();
        let after = &ops[at + 1..];
        let told = format!("{what}:{}", begun_from(&ops, at));
        // No recycling after the failure, and after a failed turn no making:
        // one that failed keeps every other out before the failing call
        // returned (§12.4 "The stop").
        let turn = !matches!(op, "write_at" | "sync_data");
        let of_a_making = |o: &Did| {
            matches!(
                o,
                Did::Create(..) | Did::SetLen(..) | Did::SyncAll(..) | Did::SyncDir(..)
            )
        };
        assert!(
            !after
                .iter()
                .any(|o| matches!(o, Did::Rename(..)) || turn && of_a_making(o)),
            "{told}"
        );
        // No commit is acknowledged after the failure: the threads beside
        // answered above.
        assert!(
            !after.iter().any(|o| matches!(o, Did::Note(Note::Acked(_)))),
            "{told}"
        );
        // Nothing is begun once the store has stopped, but the rest of one
        // step of a thread that had looked before it. The failing thread began
        // nothing.
        let failed = *lock(&failed);
        let mut late: HashMap<ThreadId, Vec<&'static str>> = HashMap::new();
        for o in after {
            if let Did::Note(Note::Began(op, true, t)) = o {
                assert_ne!(Some(*t), failed, "{told}");
                late.entry(*t).or_default().push(*op);
            }
        }
        assert!(
            late.values().all(|b| rest_of_a_step(b)),
            "{what}: {late:?}: {told}"
        );
        // Held: the window was there.
        assert!(!held || fresh(&ops) >= MORE, "{told}");
        // A making in progress: its end lies after the failure, and whoever
        // made the segment, having looked before the making, began nothing
        // once let go: it looks at the mark again before its write (§9.2
        // item 5).
        let maker = *lock(&maker);
        assert!(
            !making || (maker.is_some() && after.iter().any(|o| matches!(o, Did::SyncDir(..)))),
            "{told}"
        );
        assert!(
            after
                .iter()
                .all(|o| !matches!(o, Did::Note(Note::Began(_, _, t)) if Some(*t) == maker)),
            "{told}"
        );
        check_log(&ops, &oracle(400), |i, _| i == at).unwrap();
    }
}

/// A failure of the pool's stops the writer, and a commit that waits for a
/// batch still being written returns before that write does.
#[test]
fn a_failure_of_the_pool_reaches_the_waiters() {
    let (env, work, ckpt) = store(4);
    let by = Arc::clone(&work);
    env.during(env.next("write_at", 0), move || {
        let (w, x) = (Arc::clone(&by), Arc::clone(&by));
        let waits = aside(move || w.commit(true));
        std::thread::sleep(Duration::from_millis(50));
        let e = StoreError::Internal("the test's".into());
        x.pool.fail_stop(e, ());
        let r = answer("a commit behind a held write", &waits);
        assert_eq!(r.unwrap_err().sqlstate(), Sqlstate::InternalError);
    });
    work.commit(true).unwrap_err();
    all_refused(&work, &ckpt, Sqlstate::InternalError, "the pool's failure");
    assert!(!env.ops().iter().any(|o| matches!(o, Did::SyncData(..))));
}

/// Card S-TAU: a panic that leaves a call of the WAL, in the environment or in the
/// ts source, leaves the mark.
#[test]
fn a_panic_leaves_the_mark() {
    for op in ["next_ts", "write_at", "sync_data"] {
        let (env, work, ckpt) = store(1);
        work.commit(true).unwrap();
        let from = env.ops().len();
        let r = catch_unwind(AssertUnwindSafe(|| match op {
            "next_ts" => {
                let rec = commit(99, &[1; 9]);
                let room = work.side.wal.admit(&rec).unwrap();
                let r = work
                    .side
                    .wal
                    .append_commit(room, (), |()| panic!("the test's"));
                drop(r);
            }
            _ => {
                env.during(env.next(op, 0), || panic!("the test's"));
                drop(work.commit(true));
            }
        }));
        assert!(r.is_err(), "{op}");
        assert_eq!(
            work.pool.poison().class(),
            Some(Sqlstate::InternalError),
            "{op}"
        );
        assert!(work.pool.broadcast_count() > 0, "{op}: no broadcast");
        work.commit(true).unwrap_err();
        ckpt.checkpoint().unwrap_err();
        let more = env.ops()[from..].iter().filter(|o| o.acts()).count();
        assert!(more <= 1, "{op}: {more} calls after a panic");
    }
}

/// §9.2 "No logical failures": whatever the ts source fails with, the store has
/// failed once `append_commit` returns, as its text says. A class that marks
/// nothing (22023, 54000, 55000) and a restart become XX000; the others keep
/// their class (card A-7c-B-F1). Mutants TS-ERROR-UNMARKED, TS-STOP-UNMARKED,
/// TS-RESTART-UNMARKED.
#[test]
fn any_error_of_the_ts_source_stops_the_store() {
    use Sqlstate::{DiskFull, InternalError, OutOfMemory};
    use StoreError::Stopped;
    type Error = fn() -> StoreError;
    let errors: [(Error, Sqlstate); 9] = [
        (|| StoreError::Parameter("x".into()), InternalError),
        (|| StoreError::KeyTooLarge(1), InternalError),
        (|| Stopped(Sqlstate::InvalidParameterValue), InternalError),
        (|| Stopped(Sqlstate::ProgramLimitExceeded), InternalError),
        (
            || Stopped(Sqlstate::ObjectNotInPrerequisiteState),
            InternalError,
        ),
        (|| StoreError::Restart(Restart::FlipPending), InternalError),
        (|| StoreError::Internal("x".into()), InternalError),
        (|| StoreError::OutOfMemory("x".into()), OutOfMemory),
        (|| Stopped(DiskFull), DiskFull),
    ];
    for (error, class) in errors {
        let (env, work, ckpt) = store(1);
        work.commit(true).unwrap();
        let (from, before) = (env.ops().len(), work.pool.broadcast_count());
        let rec = commit(99, &[1; 9]);
        let room = work.side.wal.admit(&rec).unwrap();
        let e = work.side.wal.append_commit(room, (), |()| Err(error()));
        let e = e.expect_err("the ts source failed");
        assert_eq!(e.sqlstate(), class, "{e:?}");
        assert_eq!(work.pool.poison().class(), Some(class), "{e:?}");
        assert!(work.pool.broadcast_count() > before, "{e:?}: no broadcast");
        all_refused(&work, &ckpt, class, &format!("{e:?}"));
        let acts = env.ops()[from..].iter().filter(|o| o.acts()).count();
        assert_eq!(acts, 0, "{e:?}: calls after the failure");
    }
}

/// What a caller holds around an append: it notes the mark and the broadcasts there
/// are when it is dropped.
struct Held<'a> {
    work: &'a Work<LogEnv>,
    seen: &'a Mutex<Vec<(Option<Sqlstate>, u64)>>,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        let pool = &self.work.pool;
        lock(self.seen).push((pool.poison().class(), pool.broadcast_count()));
    }
}

/// Card T-0; S-STORE §9.2 item 4: what the caller holds around a commit's append is
/// released after the mark and before the broadcast, by an error and by a panic, and
/// is the caller's again after a success. Mutants BROADCAST-WHILE-HELD,
/// RELEASE-BEFORE-MARK, RELEASE-BEFORE-MARK-PANIC.
#[test]
fn an_append_releases_between_mark_and_broadcast() {
    for fails in ["no", "error", "panic"] {
        let (_env, work, _ckpt) = store(1);
        let seen = Mutex::new(Vec::new());
        let before = work.pool.broadcast_count();
        let room = work.side.wal.admit(&commit(1, &[1; 9])).unwrap();
        let held = Held {
            work: &work,
            seen: &seen,
        };
        let r = catch_unwind(AssertUnwindSafe(|| {
            let next_ts = |_: &mut Held<'_>| match fails {
                "no" => Ok(1),
                "error" => Err(StoreError::Internal("the test's".into())),
                _ => panic!("the test's"),
            };
            work.side.wal.append_commit(room, held, next_ts)
        }));
        let after = work.pool.broadcast_count();
        if fails == "no" {
            let (_, ts, held) = r.unwrap().unwrap();
            assert_eq!((ts, after), (1, before));
            assert!(lock(&seen).is_empty(), "dropped behind the caller's back");
            drop(held);
            continue;
        }
        assert!(!matches!(r, Ok(Ok(_))), "{fails}");
        let marked = (Some(Sqlstate::InternalError), before);
        assert_eq!(*lock(&seen), [marked], "{fails}");
        assert!(after > before, "{fails}: no broadcast");
    }
}

/// Card T-0: an admission that is refused has failed the store, as an append that is
/// refused has. Mutant ADMIT-UNRAISED.
#[test]
fn a_refused_admission_stops_the_store() {
    let (_env, work, ckpt) = store(1);
    let before = work.pool.broadcast_count();
    let long = vec![1; SEG as usize / 4];
    let e = work
        .side
        .wal
        .admit(&commit(1, &long))
        .map(drop)
        .unwrap_err();
    assert_eq!(e.sqlstate(), Sqlstate::InternalError);
    assert!(work.pool.broadcast_count() > before, "no broadcast");
    all_refused(&work, &ckpt, Sqlstate::InternalError, "an admission");
}

/// Card T-0; S-STORE §9.2 item 2: a room does not outlive the store's mark: no ts is
/// drawn and nothing is reserved. Mutant ROOM-PAST-MARK.
#[test]
fn a_room_is_refused_after_the_mark() {
    let (_env, work, ckpt) = store(1);
    let wal = &work.side.wal;
    let room = wal.admit(&commit(1, &[1; 9])).unwrap();
    let e = StoreError::Internal("the test's".into());
    work.pool.fail_stop(e, ());
    let pos = wal.writer().position().unwrap();
    let r = wal.append_commit(room, (), |()| panic!("a ts after the mark"));
    assert!(matches!(
        r,
        Err(StoreError::Stopped(Sqlstate::InternalError))
    ));
    assert_eq!(wal.writer().position().unwrap(), pos);
    all_refused(&work, &ckpt, Sqlstate::InternalError, "a held room");
}
