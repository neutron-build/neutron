//! Card B-1c-A: the timeline by its public names, on real stores. The sequencer's section
//! around the WAL's `append_commit` (C-T0 §3.1 step 1), the order of a failure's mark and
//! broadcast, timestamps in WAL order, and the frontier `M` that a checkpoint takes.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::sync::mpsc::channel;
use std::time::Duration;

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::buf::{Pool, PoolConfig};
use nucleus_store::ckpt::{CreateOptions, create};
use nucleus_store::key::WalKey;
use nucleus_store::meta::{CHECKSUM_CRC32C, FORMAT_VERSION, Identity};
use nucleus_store::poison::ENGINE_INVARIANT;
use nucleus_store::recover::open::{OpenOptions, open};
use nucleus_store::sync::{Primitives, StdPrimitives};
use nucleus_store::wal::append::{Appended, Resume};
use nucleus_store::wal::segment::{WalDir, create_wal};
use nucleus_store::wal::store::{StoreWal, WalOptions};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId};
use nucleus_store_testkit::{Bounds, Explore, FLOOR_EXECUTIONS, Harness, Shuttle, check};
use nucleus_txn::TxnError;
use nucleus_txn::timeline::{Marks, Ticket, Timeline};
use nucleus_txn::wait::{Session, Waits};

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
            frontier: 0,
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
        let small = Small::new().map_err(said)?;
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
