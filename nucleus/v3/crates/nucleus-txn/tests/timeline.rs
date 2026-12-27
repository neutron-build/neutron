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
use nucleus_store::key::WalKey;
use nucleus_store::meta::{CHECKSUM_CRC32C, FORMAT_VERSION, Identity};
use nucleus_store::poison::ENGINE_INVARIANT;
use nucleus_store::sync::StdPrimitives;
use nucleus_store::wal::append::Resume;
use nucleus_store::wal::segment::{WalDir, create_wal};
use nucleus_store::wal::store::{StoreWal, WalOptions};
use nucleus_store::wal::{Body, Record, TxnId};
use nucleus_txn::TxnError;
use nucleus_txn::timeline::{Marks, Timeline};
use nucleus_txn::wait::{Session, Waits};

/// The harness's segment, and the least buffer for it.
const SMALL: u32 = 1024;
const fn buffer(seg: u32) -> u64 {
    seg as u64 / 4 + 57
}

fn said(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// A pool and a WAL of small segments, as `tests/store_seams.rs` makes them: no store is
/// created or opened, so commits are the test's to make through the timeline.
struct Small {
    env: Arc<MemEnv>,
    pool: Arc<Pool<<MemEnv as Env>::File, StdPrimitives>>,
    wal: StoreWal<MemEnv, StdPrimitives>,
}

impl Small {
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
struct Txns {
    small: Small,
    waits: Arc<Waits<MemEnv, StdPrimitives>>,
    timeline: Arc<Timeline<MemEnv, StdPrimitives>>,
}

impl Txns {
    fn new() -> Result<Self, String> {
        let small = Small::new().map_err(said)?;
        let waits =
            Waits::new(Arc::clone(&small.env), Arc::clone(&small.pool), 4, 2).map_err(said)?;
        let marks: Arc<Marks<StdPrimitives>> = Marks::new();
        // What `open` does with the marks: the recovered frontier, here 0.
        let _ = (marks.frontier())(0);
        let timeline = Timeline::new(Arc::clone(&waits), marks, 0).map_err(said)?;
        Ok(Txns {
            small,
            waits,
            timeline,
        })
    }

    /// A session in a transaction.
    fn session(&self) -> Result<Session<MemEnv, StdPrimitives>, String> {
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
            let txns = Txns::new().unwrap();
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
            let txns = Arc::new(Txns::new().unwrap());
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
