//! Card T-0: what the transaction layer calls of the store, from outside the store's
//! crate and by its public names alone. The types here are the least that make the
//! calls: the wait of C-T0 §6.3 (card B-2b) and the critical section of §3.1 step 1
//! (card B-1c). They run on real threads, on a store that was created and opened as any
//! store is, and under the interleaving harness, on a pool and a WAL of small segments.
#![allow(missing_docs)]

use std::sync::Arc;
use std::sync::mpsc::channel;
use std::time::Duration;

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::buf::{Joiner, Pool, PoolConfig, Waiters};
use nucleus_store::ckpt::{CreateOptions, create};
use nucleus_store::key::WalKey;
use nucleus_store::meta::{CHECKSUM_CRC32C, FORMAT_VERSION, Identity};
use nucleus_store::poison::{Poison, Sqlstate};
use nucleus_store::recover::open::{OpenOptions, Store, open};
use nucleus_store::sync::{Condvar, Mutex, MutexGuard, Primitives, StdPrimitives};
use nucleus_store::wal::append::Resume;
use nucleus_store::wal::segment::{WalDir, create_wal};
use nucleus_store::wal::store::{StoreWal, WalOptions};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId};
use nucleus_store_testkit::disk::LogEnv;
use nucleus_store_testkit::{Bounds, Explore, FLOOR_EXECUTIONS, Harness, Shuttle, check};

/// The least segment that `create` takes, and the least buffer for it: one record of
/// the largest size and its hop.
const SEG: u32 = 8 << 20;
/// The harness's segment.
const SMALL: u32 = 1024;
const fn buffer(seg: u32) -> u64 {
    seg as u64 / 4 + 57
}

/// What B-2b makes: a fixed set of parking places, which join the broadcast.
struct Parking<P: Primitives> {
    mark: Arc<Poison<P>>,
    places: [(Mutex<P, bool>, Condvar<P>); 2],
}

impl<P: Primitives> Parking<P> {
    /// C-T0 §6.3 step 2, without its timed terms.
    fn park(&self, place: usize) -> Result<(), StoreError> {
        let (woken, signal) = &self.places[place];
        let mut woken = woken.lock()?;
        while !*woken {
            self.mark.check()?;
            woken = signal.wait(woken)?;
        }
        Ok(())
    }

    fn signal(&self, place: usize) -> Result<(), StoreError> {
        let (woken, signal) = &self.places[place];
        *woken.lock()? = true;
        signal.notify_all();
        Ok(())
    }
}

impl<P: Primitives> Waiters for Parking<P> {
    fn wake(&self) {
        for (woken, signal) in &self.places {
            signal.notify_all_under(woken);
        }
    }
}

/// A store, or as much of one as holds a WAL.
enum Base<P: Primitives> {
    Opened(Box<Store<MemEnv, P>>),
    Small(Arc<Pool<<MemEnv as Env>::File, P>>, StoreWal<MemEnv, P>),
}

impl<P: Primitives> Base<P> {
    fn opened() -> Result<Self, StoreError> {
        let env = Arc::new(MemEnv::new(7));
        let made = create::<_, P>(
            &*env,
            &CreateOptions {
                page_size: 4096,
                wal_seg_size: SEG,
                frames: 128,
                callers: 4,
            },
        )?;
        drop(made);
        let opts = OpenOptions {
            frames: 128,
            callers: 4,
            recovery_bytes: u64::from(SEG),
            table_bytes: 1 << 20,
            wal_buffer: buffer(SEG),
        };
        let store = open(&env, &opts, |ts| Arc::new(move || Ok(ts)))?;
        Ok(Base::Opened(Box::new(store)))
    }

    fn small() -> Result<Self, StoreError> {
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
        let wal = StoreWal::new(env, Arc::clone(&pool), &opts, Arc::new(|| Ok(0)))?;
        Ok(Base::Small(pool, wal))
    }

    fn pool(&self) -> &Pool<<MemEnv as Env>::File, P> {
        match self {
            Base::Opened(store) => &store.pool,
            Base::Small(pool, _) => pool,
        }
    }

    fn wal(&self) -> &StoreWal<MemEnv, P> {
        match self {
            Base::Opened(store) => store.checkpointer.side(),
            Base::Small(_, wal) => wal,
        }
    }

    /// The boot id, the last commit before this session, and a segment's bytes.
    fn start(&self) -> (u32, u64, u32) {
        match self {
            Base::Opened(store) => (store.report.boot, store.report.frontier, SEG),
            Base::Small(..) => (1, 0, SMALL),
        }
    }
}

/// What B-1c makes: a sequencer behind one short mutex, whose value is the last ts.
struct Txns<P: Primitives> {
    base: Base<P>,
    last: Mutex<P, u64>,
    parking: Arc<Parking<P>>,
}

impl<P: Primitives> Txns<P> {
    fn new(base: Base<P>) -> Result<Self, StoreError> {
        let parking = Arc::new(Parking {
            mark: Arc::clone(base.pool().poison()),
            places: std::array::from_fn(|_| (Mutex::new(false), Condvar::new())),
        });
        let waiters = Arc::clone(&parking) as Arc<dyn Waiters>;
        base.pool().join_broadcast(Joiner::Txn, waiters)?;
        Ok(Txns {
            last: Mutex::new(base.start().1),
            parking,
            base,
        })
    }

    /// C-T0 §3.1 step 1: the room, the critical section, the ts and the append in it.
    /// A transaction that is found doomed there has no ts and gives the room back.
    fn commit(&self, n: u64, doomed: bool) -> Result<Option<u64>, StoreError> {
        let (boot, _, seg) = self.base.start();
        // The buffer has room for one of these at a time.
        let big = vec![7; seg as usize / 7];
        let rec = Record {
            txn: TxnId { boot, n },
            body: Body::Commit {
                commit_ts: 1,
                ops: vec![Op::Ddl { bytes: &big }],
            },
        };
        let wal = self.base.wal();
        let room = wal.admit(&rec)?;
        let last = self.last.lock()?;
        if doomed {
            return Ok(None);
        }
        let next = |last: &mut MutexGuard<'_, P, u64>| {
            **last += 1;
            Ok(**last)
        };
        let (done, ts, last) = wal.append_commit(room, last, next)?;
        // Here come the owner state and the SSI writer map, in the same section.
        drop(last);
        wal.commit(done.end, CommitMode::On)?;
        Ok(Some(ts))
    }

    /// A commit whose append fails inside the critical section.
    fn fail(&self, n: u64) -> Result<(), StoreError> {
        let rec = Record {
            txn: TxnId {
                boot: self.base.start().0,
                n,
            },
            body: Body::Commit {
                commit_ts: 1,
                ops: Vec::new(),
            },
        };
        let wal = self.base.wal();
        let room = wal.admit(&rec)?;
        let last = self.last.lock()?;
        let next = |_: &mut _| Err(StoreError::Internal("the test's own".into()));
        wal.append_commit(room, last, next).map(drop)
    }
}

/// Two commits and a doomed one, with room in the buffer for one of them at a time;
/// one waiter that a commit wakes; and one that nothing but the poison wakes.
fn seams<H: Harness>(base: fn() -> Result<Base<H>, StoreError>) -> Result<(), String> {
    let said = |e: StoreError| e.to_string();
    let txns = Arc::new(Txns::new(base().map_err(said)?).map_err(said)?);
    let from = txns.base.start().1;
    let waits = [0, 1].map(|place| {
        let parking = Arc::clone(&txns.parking);
        H::spawn(move || parking.park(place))
    });
    let commits = [(1, false), (2, true), (3, false)].map(|(n, doomed)| {
        let txns = Arc::clone(&txns);
        H::spawn(move || {
            let ts = txns.commit(n, doomed)?;
            if n == 1 {
                txns.parking.signal(0)?;
            }
            Ok::<_, StoreError>(ts)
        })
    });
    let mut given = Vec::new();
    for c in commits {
        given.extend(H::join(c)?.map_err(said)?);
    }
    given.sort_unstable();
    if given != [from + 1, from + 2] {
        return Err(format!("the commits got {given:?} after {from}"));
    }
    let failed = txns.fail(4);
    if !matches!(failed, Err(StoreError::Internal(_))) {
        return Err(format!("the failing append answered {failed:?}"));
    }
    let [woken, poisoned] = waits;
    H::join(woken)?.map_err(said)?;
    let r = H::join(poisoned)?;
    if !matches!(r, Err(StoreError::Stopped(Sqlstate::InternalError))) {
        return Err(format!("the waiter returned {r:?}"));
    }
    // Every later call is refused.
    match txns.commit(5, false) {
        Err(StoreError::Stopped(_)) => Ok(()),
        r => Err(format!("a commit after the poison: {r:?}")),
    }
}

#[test]
fn the_seams_of_an_opened_store() {
    // A thread that nobody wakes ends the test, not the test run.
    let (to, from) = channel();
    std::thread::spawn(move || to.send(seams::<StdPrimitives>(Base::opened)));
    from.recv_timeout(Duration::from_secs(60))
        .expect("the calls end")
        .unwrap();
}

#[test]
fn the_seams_under_the_harness() {
    let bounds = Bounds {
        explore: Explore::Pct {
            seed: 0x7000_0001,
            depth: 3,
            executions: FLOOR_EXECUTIONS,
        },
        max_steps: 100_000,
    };
    let report = check(bounds, || seams::<Shuttle>(Base::small)).unwrap_or_else(|f| panic!("{f}"));
    println!("the seams: {} executions", report.executions);
}

/// The options of a second WAL for the store that is open, as its own were.
fn again(store: &Store<LogEnv<()>, StdPrimitives>) -> WalOptions {
    WalOptions {
        dir: WalDir::of(&store.report.meta.identity),
        seg_size: u64::from(SEG),
        boot: store.report.boot,
        at: Resume {
            append_pos: 0,
            prev_lsn: u64::MAX,
            prev_crc: 0,
            durable_end: 0,
        },
        frontier: store.report.frontier,
        w_buf: buffer(SEG),
    }
}

/// T-0-F1 (card B-1c-B; mutant OWN-SECOND-WAL): a second [`StoreWal`] on one pool would have
/// waiters that no broadcast of the store reaches. It is `Invalid`, and the first one's waiters
/// are woken as before. One record is appended and not synced; two threads commit for it. The
/// one that claims the sync is held inside its `sync_data` until the main thread lets it go,
/// and the other sleeps for the frontier. The store stops: the sleeper returns the poison's
/// error, and the held one returns it once its call ends.
#[test]
fn a_second_wal_is_refused() {
    let env = Arc::new(LogEnv::<()>::new(None));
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
    let store = Arc::new(open(&env, &opts, |ts| Arc::new(move || Ok(ts))).unwrap());
    let second = StoreWal::new(
        Arc::clone(&env),
        Arc::clone(&store.pool),
        &again(&store),
        Arc::new(|| Ok(0)),
    )
    .err();
    assert!(
        matches!(second, Some(StoreError::Invalid(_))),
        "a second WAL on one pool: {second:?}"
    );
    let rec = Record {
        txn: TxnId {
            boot: store.report.boot,
            n: 7,
        },
        body: Body::Commit {
            commit_ts: 1,
            ops: Vec::new(),
        },
    };
    let wal = store.checkpointer.side();
    let end = wal
        .append_commit(wal.admit(&rec).unwrap(), (), |_| Ok(1))
        .unwrap()
        .0
        .end;
    // The next `sync_data` is the commit's: it is held inside its call.
    let (go, held) = channel();
    let go = std::sync::Mutex::new(go);
    env.during(env.next("sync_data", 0), move || {
        held.recv().unwrap();
    });
    fn commit(store: &Store<LogEnv<()>, StdPrimitives>, end: u64) -> Result<(), StoreError> {
        store.checkpointer.side().commit(end, CommitMode::On)
    }
    let (to, from) = channel();
    for _ in 0..2 {
        let (store, to) = (Arc::clone(&store), to.clone());
        std::thread::spawn(move || {
            let _ = to.send(commit(&store, end));
        });
    }
    // One is held in its sync and the other sleeps. Were the other slower than this, it would
    // see the mark before it sleeps, which a correct build answers in the same way.
    std::thread::sleep(Duration::from_millis(300));
    store
        .pool
        .poison()
        .mark(nucleus_store::poison::Sqlstate::InternalError);
    store.pool.broadcast();
    // The sleeper is woken by the broadcast and returns before the held call ends. A thread
    // that panics drops its sender, and the test fails by name.
    let woke = from.recv_timeout(Duration::from_secs(20));
    go.lock().unwrap().send(()).unwrap();
    let ended = from.recv_timeout(Duration::from_secs(20));
    for (what, got) in [("the sleeper", woke), ("the held sync", ended)] {
        let got = got.unwrap_or_else(|e| panic!("{what}: no answer within 20 s: {e}"));
        assert!(
            matches!(got, Err(StoreError::Stopped(Sqlstate::InternalError))),
            "{what}: {got:?}"
        );
    }
}
