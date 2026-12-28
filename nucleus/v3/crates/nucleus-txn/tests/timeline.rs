//! Card B-1c-A: the timeline by its public names, on real stores. The sequencer's section
//! around the WAL's `append_commit` (C-T0 §3.1 step 1), the order of a failure's mark and
//! broadcast, timestamps in WAL order, and the frontier `M` that a checkpoint takes. Card
//! B-1c-D: a section that is lost after its append stops the store. Card B-1c-E: the checkpoint's
//! pair, `wal_ckpt_end` and `ts_ckpt_hi`, names one point of the stream.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::sync::mpsc::channel;
use std::time::{Duration, Instant};

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::buf::{Pool, PoolConfig};
use nucleus_store::ckpt::{CommitSide, CreateOptions, create};
use nucleus_store::key::WalKey;
use nucleus_store::meta::{CHECKSUM_CRC32C, FORMAT_VERSION, Identity};
use nucleus_store::poison::ENGINE_INVARIANT;
use nucleus_store::recover::open::{OpenOptions, open};
use nucleus_store::sync::{Primitives, StdPrimitives};
use nucleus_store::wal::append::{Appended, Resume};
use nucleus_store::wal::segment::{WalDir, create_wal};
use nucleus_store::wal::store::{Room, StoreWal, WalOptions};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId};
use nucleus_store_testkit::{Bounds, Explore, FLOOR_EXECUTIONS, Harness, Shuttle, census, check};
use nucleus_txn::TxnError;
use nucleus_txn::timeline::{Marks, Ticket, Timeline};
use nucleus_txn::wait::{Owner, Session, Waits};

/// The harness's segment, and the least buffer for it.
const SMALL: u32 = 1024;
const fn buffer(seg: u32) -> u64 {
    seg as u64 / 4 + 57
}

/// `create`'s least segment, as `tests/store_seams.rs` opens a store with.
const SEG: u32 = 8 << 20;

fn said(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// A pool and a WAL of small segments, as `tests/store_seams.rs` makes them: no store is
/// created or opened, so commits are the test's to make through the timeline.
struct Small<P: Primitives> {
    env: Arc<MemEnv>,
    pool: Arc<Pool<<MemEnv as Env>::File, P>>,
    wal: StoreWal<MemEnv, P>,
}

impl<P: Primitives> Small<P> {
    fn new() -> Result<Self, StoreError> {
        Self::with_frontier(0)
    }

    /// The same, with a WAL that starts after `frontier`, the last ts it was given.
    fn with_frontier(frontier: u64) -> Result<Self, StoreError> {
        let env = Arc::new(MemEnv::new(7));
        let wal_key = WalKey::new([7; 16]);
        let dir = WalDir::of(&Identity {
            format_version: FORMAT_VERSION,
            page_size: 4096,
            checksum_alg: CHECKSUM_CRC32C,
            wal_seg_size: SMALL,
            creation_uuid: [7; 16],
            key_check: wal_key.check(),
            wal_key,
        });
        create_wal(&*env, dir, u64::from(SMALL))?;
        let file = Arc::new(env.open("pages", OpenMode::CreateNew)?);
        let pool = Arc::new(Pool::new_with(
            file,
            PoolConfig {
                frames: 128,
                page_size: 4096,
                callers: 4,
            },
        )?);
        let opts = WalOptions {
            dir,
            seg_size: u64::from(SMALL),
            boot: 1,
            at: Resume {
                append_pos: 0,
                prev_lsn: u64::MAX,
                prev_crc: 0,
                durable_end: 0,
            },
            frontier,
            w_buf: buffer(SMALL),
        };
        let wal = StoreWal::new(
            Arc::clone(&env),
            Arc::clone(&pool),
            &opts,
            Arc::new(|| Ok(0)),
        )?;
        Ok(Small { env, pool, wal })
    }
}

/// What B-1c-A makes over a small pool and WAL: the timeline, and the waits it needs.
struct Txns<P: Primitives> {
    small: Small<P>,
    /// The boot id of its records.
    boot: u32,
    waits: Arc<Waits<MemEnv, P>>,
    timeline: Arc<Timeline<MemEnv, P>>,
}

impl<P: Primitives> Txns<P> {
    fn new() -> Result<Self, String> {
        Self::over(Small::new().map_err(said)?)
    }

    /// The timeline and the waits over `small`, as the store's open makes them: the timeline
    /// starts at the recovered frontier, here 0.
    fn over(small: Small<P>) -> Result<Self, String> {
        let waits =
            Waits::new(Arc::clone(&small.env), Arc::clone(&small.pool), 4, 2).map_err(said)?;
        let marks: Arc<Marks<P>> = Marks::new();
        // What `open` does with the marks: the recovered frontier, here 0.
        let _ = (marks.frontier())(0);
        let timeline = Timeline::new(Arc::clone(&waits), marks, 0).map_err(said)?;
        Ok(Txns {
            small,
            boot: 1,
            waits,
            timeline,
        })
    }

    /// A session in a transaction.
    fn session(&self) -> Result<Session<MemEnv, P>, String> {
        let mut session = self.waits.session().map_err(said)?;
        session.begin().map_err(said)?;
        Ok(session)
    }
}

/// `outer` as a probe: its `Drop` notes, at the moment the section lets it go, whether the
/// store is marked already and how many broadcasts the pool has made (S-STORE §9.2 item 4).
struct Probe {
    pool: Arc<Pool<<MemEnv as Env>::File, StdPrimitives>>,
    seen: Arc<std::sync::Mutex<Vec<(bool, u64)>>>,
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.seen.lock().unwrap().push((
            self.pool.poison().class().is_some(),
            self.pool.broadcast_count(),
        ));
    }
}

/// How long a test of real threads gives a call that returns at once in a correct build.
const LIMIT: Duration = Duration::from_secs(20);

/// Runs `body` on a thread of its own and fails, naming `what`, if it has not returned in
/// [`LIMIT`].
fn in_time<R: Send + 'static>(what: &'static str, body: impl FnOnce() -> R + Send + 'static) -> R {
    let (to, from) = channel();
    std::thread::spawn(move || {
        let _ = to.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)));
    });
    match from.recv_timeout(LIMIT) {
        Ok(Ok(back)) => back,
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(_) => panic!("{what}: its thread did not return in {LIMIT:?}"),
    }
}

/// C-T0 §3.1 step 1 ends by a failure: once an append whose `next_ts` answers an error, once
/// a panic while the section is held. Both times `outer` is let go after the mark and before
/// the broadcast, and one broadcast or more follows (S-STORE §9.2 item 4; mutants
/// SECTION-BROADCASTS-FIRST, SECTION-MARKS-LATE).
#[test]
fn t_section_order_of_a_failure() {
    in_time("t_section_order_of_a_failure", || {
        // The append fails: the store marks, drops the section (the sequencer, then `outer`),
        // then broadcasts.
        {
            let txns = Txns::<StdPrimitives>::new().unwrap();
            let session = txns.session().unwrap();
            let rec = Record {
                txn: TxnId { boot: 1, n: 1 },
                body: Body::Commit {
                    commit_ts: 1,
                    ops: Vec::new(),
                },
            };
            let room = txns.small.wal.admit(&rec).unwrap();
            let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
            let probe = Probe {
                pool: Arc::clone(&txns.small.pool),
                seen: Arc::clone(&seen),
            };
            let before = txns.small.pool.broadcast_count();
            let section = txns.timeline.section(probe).unwrap();
            let failed = txns.small.wal.append_commit(room, section, |_| {
                Err::<u64, StoreError>(StoreError::Internal("the test's own".into()))
            });
            let failed = failed.err();
            assert!(
                matches!(failed, Some(StoreError::Internal(_))),
                "{failed:?}"
            );
            assert_eq!(
                (
                    seen.lock().unwrap().clone(),
                    txns.small.pool.poison().class()
                ),
                (vec![(true, before)], Some(ENGINE_INVARIANT))
            );
            assert!(
                txns.small.pool.broadcast_count() > before,
                "no broadcast followed"
            );
            // The store is stopped: a new section is refused, and the owner was never committed.
            assert!(matches!(
                txns.timeline.section(()),
                Err(TxnError::Stopped(ENGINE_INVARIANT))
            ));
            assert_eq!(session.owner().commit_ts(), None);
        }
        // A panic while the section is held: the section's own guards do the same three, by
        // the order of its fields.
        {
            let txns = Arc::new(Txns::<StdPrimitives>::new().unwrap());
            let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
            let before = txns.small.pool.broadcast_count();
            let (dies, looks) = (Arc::clone(&txns), Arc::clone(&seen));
            let died = std::thread::spawn(move || {
                let probe = Probe {
                    pool: Arc::clone(&dies.small.pool),
                    seen: Arc::clone(&looks),
                };
                let _section = dies.timeline.section(probe).unwrap();
                panic!("the test's own, while the section is held");
            });
            assert!(died.join().is_err());
            assert_eq!(
                (
                    seen.lock().unwrap().clone(),
                    txns.small.pool.poison().class()
                ),
                (vec![(true, before)], Some(ENGINE_INVARIANT))
            );
            assert!(
                txns.small.pool.broadcast_count() > before,
                "no broadcast followed"
            );
            // The sequencer's mutex was let go by a panic: a thread that takes it answers the
            // poison's error, and acts on nothing it guards (S-STORE §9.2).
            assert!(matches!(
                txns.timeline.section(()),
                Err(TxnError::Stopped(ENGINE_INVARIANT))
            ));
        }
    });
}

/// C-T0 §3.1 step 1 through the timeline (card B-1c-A "`append_commit` and what is held"):
/// the room first, holding nothing; then the section, the ts drawn in it and the record
/// appended in it, the owner's state, and the sequencer let go. The record is a `Commit` with
/// one `Op::Ddl`: there is no large transaction yet, and nothing here needs a tree.
fn step_one<P: Primitives>(
    wal: &StoreWal<MemEnv, P>,
    timeline: &Arc<Timeline<MemEnv, P>>,
    session: &mut Session<MemEnv, P>,
    boot: u32,
    n: u64,
    ddl: &[u8],
) -> Result<(Ticket<MemEnv, P>, Appended), String> {
    let rec = Record {
        txn: TxnId { boot, n },
        body: Body::Commit {
            commit_ts: 1,
            ops: vec![Op::Ddl { bytes: ddl }],
        },
    };
    let room = wal.admit(&rec).map_err(said)?;
    let section = timeline.section(()).map_err(said)?;
    let (done, ts, section) = wal
        .append_commit(room, section, |s| s.next_ts())
        .map_err(said)?;
    let (ticket, ()) = section.committed(session.owner()).map_err(said)?;
    if ticket.ts() != ts {
        return Err("the ticket's ts is not the appended one".into());
    }
    Ok((ticket, done))
}

/// How a section is lost after its append (card B-1c-D; follow-up B-1c-A-F1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum How {
    /// Dropped where `append_commit` handed it back.
    Dropped,
    /// A step between the append and `committed` answers an error, and the caller returns on
    /// it with a `?`.
    QuestionMark,
}
use How::{Dropped, QuestionMark};

/// The commit path from the append to `committed`, as B-1c-B will write it, with the step
/// between failing: the `?` returns with the section, which is dropped with the frame.
fn through_a_question_mark<G>(
    wal: &StoreWal<MemEnv, StdPrimitives>,
    timeline: &Arc<Timeline<MemEnv, StdPrimitives>>,
    room: Room<'_, MemEnv>,
    outer: G,
    owner: &Owner<StdPrimitives>,
) -> Result<(Ticket<MemEnv, StdPrimitives>, u64), String> {
    let section = timeline.section(outer).map_err(said)?;
    let (_done, ts, section) = wal
        .append_commit(room, section, |s| s.next_ts())
        .map_err(said)?;
    // The step between: the SSI map's insert, one day. It fails here.
    Err::<(), String>("the test's own, after the append".into())?;
    let (ticket, _outer) = section.committed(owner).map_err(said)?;
    Ok((ticket, ts))
}

/// A section that drew a ts and is lost after its append stops the store (card B-1c-D;
/// follow-up B-1c-A-F1; mutants SECTION-LOST-SILENT, SECTION-LOST-NO-BROADCAST). Commit 1 is
/// given and not done, so a waiter for 1 sleeps. Commit 2's record is appended through the
/// sequencer, and the caller goes away with the section. The store is marked with XX000; one
/// broadcast follows, and the waiter comes back with the mark's error; a later section and a
/// snapshot are refused. `outer` is let go after the mark and before the broadcast, as in
/// `t_section_order_of_a_failure`.
fn lost_after_append(how: How) {
    let txns = Txns::<StdPrimitives>::new().unwrap();
    let mut session = txns.session().unwrap();
    let (wal, timeline, pool) = (&txns.small.wal, &txns.timeline, &txns.small.pool);
    let (first, _done) = step_one(wal, timeline, &mut session, txns.boot, 1, b"one").unwrap();
    assert_eq!(first.ts(), 1);
    let mut w = txns.session().unwrap();
    let before = pool.broadcast_count();
    let for_w = Arc::clone(timeline);
    let waiter = std::thread::spawn(move || (for_w.wait_visible(&mut w, 1), w));
    // Until it sleeps. Were it slower than this, it would see the mark before it sleeps, which
    // a correct build answers in the same way.
    std::thread::sleep(Duration::from_millis(300));
    let rec = Record {
        txn: TxnId {
            boot: txns.boot,
            n: 2,
        },
        body: Body::Commit {
            commit_ts: 1,
            ops: vec![Op::Ddl { bytes: b"two" }],
        },
    };
    let room = wal.admit(&rec).unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let probe = Probe {
        pool: Arc::clone(pool),
        seen: Arc::clone(&seen),
    };
    match how {
        Dropped => {
            let section = timeline.section(probe).unwrap();
            let (_done, ts, section) = wal.append_commit(room, section, |s| s.next_ts()).unwrap();
            assert_eq!(ts, 2);
            drop(section);
        }
        QuestionMark => {
            let failed = through_a_question_mark(wal, timeline, room, probe, session.owner());
            assert_eq!(
                failed.err(),
                Some("the test's own, after the append".into())
            );
        }
    }
    let stopped = Err(TxnError::Stopped(ENGINE_INVARIANT));
    assert_eq!(
        pool.poison().class(),
        Some(ENGINE_INVARIANT),
        "the store runs on"
    );
    assert_eq!(
        (seen.lock().unwrap().clone(), pool.broadcast_count()),
        (vec![(true, before)], before + 1),
        "the mark and the broadcast about `outer`"
    );
    assert_eq!(waiter.join().unwrap().0, stopped, "the waiter");
    assert!(matches!(
        timeline.section(()),
        Err(TxnError::Stopped(ENGINE_INVARIANT))
    ));
    assert!(matches!(
        timeline.snapshot(),
        Err(TxnError::Stopped(ENGINE_INVARIANT))
    ));
    assert!(matches!(
        timeline.snapshot_at(0),
        Err(TxnError::Stopped(ENGINE_INVARIANT))
    ));
    // The ticket of commit 1 stops nothing twice.
    drop(first);
    assert_eq!(pool.broadcast_count(), before + 1, "a second broadcast");
}

/// The section is dropped after the append: the store stops, and the waiter wakes.
#[test]
fn a_section_lost_after_its_append_stops_the_store() {
    in_time("a_section_lost_after_its_append_stops_the_store", || {
        lost_after_append(Dropped)
    });
}

/// The same when the caller returns on a `?` between the append and `committed`.
#[test]
fn a_section_lost_to_a_question_mark_stops_the_store() {
    in_time("a_section_lost_to_a_question_mark_stops_the_store", || {
        lost_after_append(QuestionMark)
    });
}

/// A section that is dropped before its draw marks nothing: the sequencer is let go and the
/// store runs on, and the next commit takes the ts the section would have drawn (C-7; mutant
/// SECTION-ALWAYS-STOPS).
#[test]
fn a_section_that_drew_nothing_marks_nothing() {
    in_time("a_section_that_drew_nothing_marks_nothing", || {
        let txns = Txns::<StdPrimitives>::new().unwrap();
        let mut session = txns.session().unwrap();
        let pool = &txns.small.pool;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let before = pool.broadcast_count();
        drop(
            txns.timeline
                .section(Probe {
                    pool: Arc::clone(pool),
                    seen: Arc::clone(&seen),
                })
                .unwrap(),
        );
        assert_eq!(
            (
                seen.lock().unwrap().clone(),
                pool.poison().class(),
                pool.broadcast_count()
            ),
            (vec![(false, before)], None, before)
        );
        let (ticket, _done) = step_one(
            &txns.small.wal,
            &txns.timeline,
            &mut session,
            txns.boot,
            1,
            b"one",
        )
        .unwrap();
        assert_eq!(ticket.ts(), 1);
        assert!(txns.timeline.snapshot().is_ok());
    });
}

/// The append fails after the draw (card B-1c-D): the WAL refuses the ts, as it does when its
/// last ts and the timeline's do not start from one frontier. The append's failure has marked
/// the store already: the class is its error's, the error is the append's, and one broadcast
/// follows, after `outer`.
#[test]
fn a_failed_append_after_a_draw_keeps_its_own_mark() {
    in_time("a_failed_append_after_a_draw_keeps_its_own_mark", || {
        let txns = Txns::<StdPrimitives>::over(Small::with_frontier(1).unwrap()).unwrap();
        let session = txns.session().unwrap();
        let pool = &txns.small.pool;
        let rec = Record {
            txn: TxnId {
                boot: txns.boot,
                n: 1,
            },
            body: Body::Commit {
                commit_ts: 1,
                ops: Vec::new(),
            },
        };
        let room = txns.small.wal.admit(&rec).unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let before = pool.broadcast_count();
        let section = txns
            .timeline
            .section(Probe {
                pool: Arc::clone(pool),
                seen: Arc::clone(&seen),
            })
            .unwrap();
        let failed = txns
            .small
            .wal
            .append_commit(room, section, |s| s.next_ts())
            .err();
        // The WAL's own refusal, whose class is XX000: it marked the store before the section
        // was dropped.
        assert!(matches!(failed, Some(StoreError::Invalid(_))), "{failed:?}");
        assert_eq!(
            (
                seen.lock().unwrap().clone(),
                pool.poison().class(),
                pool.broadcast_count()
            ),
            (vec![(true, before)], Some(ENGINE_INVARIANT), before + 1)
        );
        assert!(matches!(
            txns.timeline.section(()),
            Err(TxnError::Stopped(ENGINE_INVARIANT))
        ));
        assert_eq!(session.owner().commit_ts(), None);
    });
}

/// C-T0 §11's `t_wal_ts_order` (I-WAL-TS-ORDER; S-STORE §12.4; mutant TS-AFTER-APPEND): two
/// threads commit through `section` and `append_commit`, then `done`. Both succeed, the
/// timestamps are the next two, the record that ends later has the greater one, and
/// `visible_ts` is the last.
fn ts_order<H: Harness + Primitives>(txns: Arc<Txns<H>>) -> Result<(), String> {
    let of = |n: u64, ddl: &'static [u8]| {
        let txns = Arc::clone(&txns);
        H::spawn(move || {
            let mut session = txns.session()?;
            let (ticket, done) = step_one(
                &txns.small.wal,
                &txns.timeline,
                &mut session,
                txns.boot,
                n,
                ddl,
            )
            .map_err(said)?;
            let ts = ticket.ts();
            ticket.done(&mut session).map_err(said)?;
            Ok::<_, String>((ts, done.end))
        })
    };
    let first = of(1, b"one");
    let second = of(2, b"two");
    let mut got = [H::join(first)??, H::join(second)??];
    got.sort_unstable();
    if got.iter().map(|(ts, _)| *ts).collect::<Vec<_>>() != [1, 2] {
        return Err(format!("the commits got {got:?}"));
    }
    let [(ts, end), (later_ts, later_end)] = got;
    if later_end <= end {
        return Err(format!("both records end at {end}: {got:?}"));
    }
    if ts > later_ts {
        return Err(format!(
            "the record that ends later ({later_end}) has the smaller ts ({later_ts} < {ts})"
        ));
    }
    if txns.timeline.visible_ts() != 2 {
        return Err(format!("visible_ts is {}", txns.timeline.visible_ts()));
    }
    Ok(())
}

/// I-WAL-TS-ORDER through the sequencer (mutant TS-AFTER-APPEND), under the harness at PCT,
/// depth 3, 1,000 schedules, a fixed seed, on a pool and a WAL of small segments.
#[test]
fn t_ts_order() {
    let bounds = Bounds {
        explore: Explore::Pct {
            seed: 0xB1C0_0003,
            depth: 3,
            executions: FLOOR_EXECUTIONS,
        },
        max_steps: 100_000,
    };
    let report = check(bounds, || {
        let txns = Txns::<Shuttle>::new()?;
        ts_order(Arc::new(txns))
    })
    .unwrap_or_else(|f| panic!("{f}"));
    println!("t_ts_order: {} executions", report.executions);
}

/// I-CKPT-AT-T and I-M on a real store (C-T0 §3.5; S-STORE §13 step 0; mutant
/// CKPT-T-VISIBLE): commit 1 is done and commit 2 is flipped and not finalized, each durable
/// and told to the WAL as applied through `M`; the checkpoint takes `T := M`, which is 1. The
/// store is dropped as a killed one and opened again: the meta it recovers from has `t` one
/// above the first frontier, not two, and its frontier is two above.
#[test]
fn the_frontier_of_a_real_store() {
    in_time("the_frontier_of_a_real_store", || {
        let env = Arc::new(MemEnv::new(7));
        create::<_, StdPrimitives>(
            &*env,
            &CreateOptions {
                page_size: 4096,
                wal_seg_size: SEG,
                frames: 128,
                callers: 4,
            },
        )
        .unwrap();
        let opts = OpenOptions {
            frames: 128,
            callers: 4,
            recovery_bytes: u64::from(SEG),
            table_bytes: 1 << 20,
            wal_buffer: buffer(SEG),
        };
        let marks: Arc<Marks<StdPrimitives>> = Marks::new();
        let store = open(&env, &opts, marks.frontier()).unwrap();
        let first = store.report.frontier;
        assert_eq!((first, store.report.gc_w), (0, 0));
        // The records carry the boot the open gave the store.
        let boot = store.report.boot;
        let waits = Waits::new(Arc::clone(&env), Arc::clone(&store.pool), 2, 1).unwrap();
        let timeline = Timeline::new(Arc::clone(&waits), marks, store.report.gc_w).unwrap();
        let mut session = waits.session().unwrap();
        session.begin().unwrap();
        let wal = store.checkpointer.side();

        // Commit 1, a small one: appended, durable, done, and applied through `M`.
        let (ticket, done) = step_one(wal, &timeline, &mut session, boot, 1, b"one").unwrap();
        wal.commit(done.end, CommitMode::On).unwrap();
        ticket.done(&mut session).unwrap();
        wal.applied(timeline.materialized()).unwrap();
        assert_eq!((timeline.visible_ts(), timeline.materialized()), (1, 1));

        // Commit 2, flipped and not finalized: visible, and `M` stays below it.
        let (ticket, done) = step_one(wal, &timeline, &mut session, boot, 2, b"two").unwrap();
        wal.commit(done.end, CommitMode::On).unwrap();
        let unfinalized = ticket.flipped(&mut session).unwrap();
        wal.applied(timeline.materialized()).unwrap();
        assert_eq!((timeline.visible_ts(), timeline.materialized()), (2, 1));

        // The checkpoint takes T := M, not visible_ts.
        store.checkpointer.checkpoint().unwrap();

        // Everything is dropped, as a killed store: the unfinalized commit's handle included,
        // which stops the store in memory and writes nothing.
        drop(unfinalized);
        drop(session);
        drop(waits);
        drop(timeline);
        drop(store);

        let again = open::<_, StdPrimitives>(&env, &opts, |ts| Arc::new(move || Ok(ts))).unwrap();
        let report = &again.report;
        assert_eq!(
            (report.frontier, report.meta.t),
            (first + 2, first + 1),
            "frontier and the recovered meta's t"
        );
        assert_ne!(
            report.meta.t,
            first + 2,
            "the checkpoint took visible_ts for T"
        );
        let _ = again.close().unwrap();
    });
}

/// Card B-1c-E: S-STORE §13 step 0 item 2, I-WAL-TS-ORDER (mutant CKPT-PAIR-SPLIT-READ).
/// `committers` threads commit `times` times each through `Section` and `append_commit`, noting
/// each record's ts and end; beside them a thread cuts `times` times, `CommitSide::applied`,
/// then `cut` with its answer, noting `ckpt_end` and `ts_hi`. Once all have ended, each cut
/// names one point of the stream: `ts_hi` is the number of records that end at or below
/// `ckpt_end`, and no record at or below `ts_hi` ends above it (S-STORE §13: "`ts_ckpt_hi` is
/// then the commit_ts of the last `Commit` or `CommitMarker` that ends at or below its
/// `wal_ckpt_end`"). The race is between the commit's entry to the I-WAL-TS-ORDER section and
/// the flip's: the hooks of a checkpoint's step 0 are `test-hooks`, which this crate may not
/// use (card B-1c-E, E-4), so the store's own two calls are what race here.
fn one_point<H: Harness + Primitives>(committers: usize, times: usize) -> Result<(), String> {
    let txns = Arc::new(Txns::<H>::new()?);
    let notes: Arc<std::sync::Mutex<Vec<(u64, u64)>>> = Arc::default();
    let cuts: Arc<std::sync::Mutex<Vec<(u64, u64)>>> = Arc::default();
    let mut threads = Vec::new();
    for i in 0..committers {
        let (txns, notes) = (Arc::clone(&txns), Arc::clone(&notes));
        threads.push(H::spawn(move || -> Result<(), String> {
            let mut session = txns.session()?;
            for j in 0..times {
                let (ticket, done) = step_one(
                    &txns.small.wal,
                    &txns.timeline,
                    &mut session,
                    txns.boot,
                    (i * 100 + j) as u64 + 1,
                    b"x",
                )?;
                notes.lock().unwrap().push((ticket.ts(), done.end));
                ticket.done(&mut session).map_err(said)?;
            }
            Ok(())
        }));
    }
    {
        let (txns, cuts) = (Arc::clone(&txns), Arc::clone(&cuts));
        threads.push(H::spawn(move || -> Result<(), String> {
            for _ in 0..times {
                let t = CommitSide::applied(&txns.small.wal).map_err(said)?;
                let cut = txns.small.wal.cut(t).map_err(said)?;
                cuts.lock().unwrap().push((cut.ckpt_end, cut.ts_hi));
            }
            Ok(())
        }));
    }
    for thread in threads {
        H::join(thread).map_err(said)??;
    }
    let notes = notes.lock().unwrap().clone();
    let cuts = cuts.lock().unwrap().clone();
    if notes.len() != committers * times || cuts.len() != times {
        return Err(format!("{} notes and {} cuts", notes.len(), cuts.len()));
    }
    for (ckpt_end, ts_hi) in cuts {
        let below = notes.iter().filter(|(_, end)| *end <= ckpt_end).count() as u64;
        if ts_hi != below {
            return Err(format!(
                "the cut names two points: ckpt_end {ckpt_end}, ts_hi {ts_hi}, and {below} \
                 records end at or below it (ts, end): {notes:?}"
            ));
        }
        if let Some((ts, end)) = notes
            .iter()
            .find(|(ts, end)| *ts <= ts_hi && *end > ckpt_end)
        {
            return Err(format!(
                "the cut names two points: ckpt_end {ckpt_end}, ts_hi {ts_hi}, and the record \
                 {ts} ends at {end}, above it: {notes:?}"
            ));
        }
    }
    Ok(())
}

/// The PCT bounds of `t_ckpt_pair_one_point`: depth 3, 1,000 executions, a fixed seed.
const PAIR: Bounds = Bounds {
    explore: Explore::Pct {
        seed: 0xB1CE_0004,
        depth: 3,
        executions: FLOOR_EXECUTIONS,
    },
    max_steps: 100_000,
};

/// The search that must end: every schedule, once (S-STORE §15).
const EVERY: Bounds = Bounds {
    explore: Explore::Exhaustive {
        max_executions: 100_000_000,
    },
    max_steps: 10_000,
};

/// S-STORE §13 step 0 item 2, I-WAL-TS-ORDER, through this crate's own sequencer (card B-1c-E;
/// mutant CKPT-PAIR-SPLIT-READ: `flip` reads `ts_hi`, lets `order` go and takes it again, so a
/// commit's reservation falls between the two reads). Under the harness at PCT, depth 3, 1,000
/// executions: first one committing thread and one that cuts, four times each; then two
/// committing threads, sampled, twice each.
#[test]
fn t_ckpt_pair_one_point() {
    let report = check(PAIR, || one_point::<Shuttle>(1, 4))
        .unwrap_or_else(|f| panic!("t_ckpt_pair_one_point, one committing thread: {f}"));
    println!(
        "t_ckpt_pair_one_point, one committing thread: {} executions",
        report.executions
    );
    let report = check(PAIR, || one_point::<Shuttle>(2, 2))
        .unwrap_or_else(|f| panic!("t_ckpt_pair_one_point, two committing threads: {f}"));
    println!(
        "t_ckpt_pair_one_point, two committing threads: {} executions",
        report.executions
    );
}

/// `t_ckpt_pair_one_point`'s first form over every schedule (S-STORE §15): one commit and one
/// cut, two threads, each schedule once. It passes only if the search ends.
#[test]
#[ignore = "every schedule"]
fn t_ckpt_pair_one_point_every_schedule() {
    let begun = Instant::now();
    let report = check(EVERY, || one_point::<Shuttle>(1, 1))
        .unwrap_or_else(|f| panic!("t_ckpt_pair_one_point, every schedule: {f}"));
    println!(
        "t_ckpt_pair_one_point, every schedule: {} executions in {:?}",
        report.executions,
        begun.elapsed()
    );
}

/// The share of 1,000 of `t_ckpt_pair_one_point`'s two forms (S-STORE §15: "how many of the
/// executions fail"), printed: 0 of 1,000 on a correct build.
#[test]
#[ignore = "the census of the mutants' runs"]
fn t_ckpt_pair_one_point_census() {
    for (name, committers, times) in [
        ("one committing thread", 1, 4),
        ("two committing threads", 2, 2),
    ] {
        let said = census(PAIR, move || one_point::<Shuttle>(committers, times))
            .unwrap_or_else(|f| panic!("{f}"));
        println!("t_ckpt_pair_one_point, {name}: {said:?}");
    }
}

/// A mutant's share of 1,000 where the testkit's census cannot count (S-STORE §15): with
/// `NV3_FORM` (`pair_one` or `pair_two`) and `NV3_SEED` set, one PCT execution, depth 3, of that
/// form under that seed. A shell runs it once per seed and counts.
#[test]
#[ignore = "the census of the mutants' runs: one execution of one form, by NV3_FORM and NV3_SEED"]
fn t_pct_one_seed() {
    let Ok(form) = std::env::var("NV3_FORM") else {
        return;
    };
    let seed: u64 = std::env::var("NV3_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let bounds = Bounds {
        explore: Explore::Pct {
            seed,
            depth: 3,
            executions: 1,
        },
        max_steps: 100_000,
    };
    let said = match form.as_str() {
        "pair_one" => check(bounds, || one_point::<Shuttle>(1, 4)),
        "pair_two" => check(bounds, || one_point::<Shuttle>(2, 2)),
        other => panic!("no such form: {other}"),
    };
    if let Err(f) = said {
        panic!("{form}, seed {seed}: {f}");
    }
}
