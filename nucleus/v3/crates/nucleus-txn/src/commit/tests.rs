//! The tests of the commit path (card B-1c-B). They are in the crate since they read its
//! state and set its hook.
//!
//! A commit of these tests has three rows in two trees: a key that every commit writes, an own
//! key, and one that odd commits delete. One value has 700 bytes, which goes to an overflow
//! chain and makes the record longer than a sector. Both flags are on the rows (card B-1c-E,
//! B-1c-B-F2): the 700-byte put is a key-changed one, so the apply stores tag 5, and the delete
//! is a moved one, tag 3. The model of every judge is a plain map in the test: it calls nothing
//! of `commit`.
#![allow(clippy::indexing_slicing)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use super::{At, CommitError, Txn, Txns};
use crate::TxnError;
use crate::ops::{How, Isolation};
use crate::row_locks::{Got, Otherwise, RowMode, Taken, Want};
use crate::wait::tests::{NEVER, PCT, Said, acquire, in_time, run, text};
use crate::wait::{Cancel, Owner, Session};
use crate::write_set::{At as Write, Change, Limits};
use nucleus_env::{Env, File, MemEnv, OpenMode};
use nucleus_mem::{Account, Capped, Refused};
use nucleus_store::btree::{LiveTree, Rooted, TreeKind};
use nucleus_store::ckpt::{CreateOptions, create};
use nucleus_store::entry::{Tag, decode_key, decode_value, entry_key};
use nucleus_store::page::v_inline;
use nucleus_store::poison::{ENGINE_INVARIANT, Sqlstate};
use nucleus_store::recover::open::OpenOptions;
use nucleus_store::sync::{Primitives, StdPrimitives, yield_now};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId, max_record_len};
use nucleus_store_testkit::clock::ModelEnv;
use nucleus_store_testkit::disk::{self as kit, Crash, Files, Keep, disk};
use nucleus_store_testkit::{Harness, Shuttle, check};

/// The least segment that `create` takes, and the least buffer for it: one record of the
/// largest size and its hop.
const SEG: u32 = 8 << 20;

pub(crate) fn opts() -> OpenOptions {
    OpenOptions {
        frames: 128,
        callers: 4,
        recovery_bytes: 8 << 20,
        table_bytes: 1 << 20,
        wal_buffer: u64::from(SEG / 4 + 57),
    }
}

/// What a small transaction of these tests may hold.
pub(crate) fn limits() -> Limits {
    Limits {
        page_size: 4096,
        rows: 1000,
        bytes: 1 << 20,
        record: max_record_len(u64::from(SEG)),
    }
}

/// More `ws_mem` and `lock_mem` than any test here needs, unless a test wants a cap.
pub(crate) fn mem() -> Arc<dyn Account> {
    Capped::new(1 << 24, None)
}

/// How the tests of the commit path begin a transaction (card B-1c-C): READ COMMITTED, `On`,
/// these tests' limits and the two accounts. The tests go on as they did; only the call changed.
pub(crate) fn how(ws_mem: &Arc<dyn Account>, lock_mem: &Arc<dyn Account>) -> How {
    how_with(limits(), ws_mem, lock_mem)
}

/// [`how`] with other limits.
pub(crate) fn how_with(
    limits: Limits,
    ws_mem: &Arc<dyn Account>,
    lock_mem: &Arc<dyn Account>,
) -> How {
    How {
        isolation: Isolation::ReadCommitted,
        mode: CommitMode::On,
        lock_timeout: None,
        deadlock_timeout: Duration::ZERO,
        limits,
        ws_mem: Arc::clone(ws_mem),
        lock_mem: Arc::clone(lock_mem),
    }
}

type Std = StdPrimitives;

/// A store with two relation trees, 1 and 2: made by a commit at the first ts and put into
/// the image by a checkpoint. What every test begins from. The transaction of that commit is
/// `n` 1000, which no test's transaction reaches.
pub(crate) fn two_trees<E, P>(
    env: &Arc<E>,
    sessions: u32,
    places: u32,
) -> Result<Arc<Txns<E, P>>, String>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    create::<E, P>(
        &**env,
        &CreateOptions {
            page_size: 4096,
            wal_seg_size: SEG,
            frames: 128,
            callers: 4,
        },
    )
    .map_err(text)?;
    let t = Txns::<E, P>::open(env, &opts(), sessions, places).map_err(text)?;
    let mut s = t.session().map_err(text)?;
    let owner = Arc::clone(s.begin().map_err(text)?);
    let ops = [1, 2]
        .map(|tree_id| Op::CreateTree {
            tree_id,
            kind: TreeKind::Relation as u8,
        })
        .to_vec();
    let wal = t.store().checkpointer.side();
    let rec = Record {
        txn: TxnId {
            boot: t.store().report.boot,
            n: 1000,
        },
        body: Body::Commit { commit_ts: 1, ops },
    };
    let section = t.timeline().section(()).map_err(text)?;
    let (appended, _ts, section) = wal
        .append_commit(wal.admit(&rec).map_err(text)?, section, |s| s.next_ts())
        .map_err(text)?;
    let (ticket, ()) = section.committed(&owner).map_err(text)?;
    for id in [1, 2] {
        t.store()
            .directory
            .create_tree(&t.store().pool, id, TreeKind::Relation)
            .map_err(text)?;
    }
    wal.commit(appended.end, CommitMode::On).map_err(text)?;
    ticket.done(&mut s).map_err(text)?;
    s.end().map_err(text)?;
    drop(s);
    t.store().checkpointer.checkpoint().map_err(text)?;
    Ok(t)
}

/// What a row of [`rows`] writes: a put, with its `key_changed`, or a delete, with its `moved`
/// (S-STORE §7.3, §9.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Written {
    /// A put of `value`.
    Put {
        /// The value.
        value: Vec<u8>,
        /// Whether the write changed the key.
        key_changed: bool,
    },
    /// A delete.
    Delete {
        /// Whether the delete moved the row.
        moved: bool,
    },
}

/// What commit `k` writes: a key that every commit writes (tree 1, `a`), an own key (tree 1,
/// `b`, `k`), and one that odd commits delete (tree 2, `c`). The own key's put has
/// `key_changed`, on the 700-byte value that goes to a chain, and the delete has `moved` (card
/// B-1c-E, B-1c-B-F2): the apply stores tags 5 and 3 for them, and a lost flag shows.
fn rows(k: u64) -> Vec<(u64, Vec<u8>, Written)> {
    vec![
        (
            1,
            b"a".to_vec(),
            Written::Put {
                value: vec![k as u8; 30],
                key_changed: false,
            },
        ),
        (
            1,
            vec![b'b', k as u8],
            Written::Put {
                value: vec![k as u8; 700],
                key_changed: true,
            },
        ),
        (
            2,
            b"c".to_vec(),
            if k.is_multiple_of(2) {
                Written::Put {
                    value: vec![k as u8; 9],
                    key_changed: false,
                }
            } else {
                Written::Delete { moved: true }
            },
        ),
    ]
}

/// The change of one row of [`rows`].
pub(crate) fn change(written: &Written) -> Change<'_> {
    match written {
        Written::Put { value, key_changed } => Change::Write {
            value,
            key_changed: *key_changed,
        },
        Written::Delete { moved } => Change::Delete { moved: *moved },
    }
}

/// What the trees hold for one row's write at its ts, as [`entries`] reads it: the tag the apply
/// gives it (S-STORE §9.1, §7.3), a chain by its bytes.
fn kept(written: &Written) -> (u8, Vec<u8>) {
    match written {
        Written::Put { value, key_changed } => {
            let tag = match (value.len() > v_inline(4096), key_changed) {
                (false, false) => Tag::Live,
                (false, true) => Tag::LiveKeyChanged,
                (true, false) => Tag::Chain,
                (true, true) => Tag::ChainKeyChanged,
            };
            (tag as u8, value.clone())
        }
        Written::Delete { moved } => (
            if *moved {
                Tag::MovedTombstone as u8
            } else {
                Tag::Tombstone as u8
            },
            Vec::new(),
        ),
    }
}

/// The transaction takes `mode` on `key` of `tree`, as an operation that writes it would, so
/// that `set_data` may follow. NOWAIT: the test fails if it is not held.
pub(crate) fn lock<E, P>(
    txn: &mut Txn<'_, E, P>,
    tree: u64,
    key: &[u8],
    mode: RowMode,
) -> Result<Taken, TxnError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let want = Want {
        tree,
        key,
        mode,
        seq: 1,
        writes: true,
    };
    match txn.locks.acquire(
        txn.session,
        want,
        Otherwise::NoWait,
        &mut acquire(None, NEVER),
        |_| Ok(()),
    )? {
        Got::Held(taken) => Ok(taken),
        Got::Skipped => Err(TxnError::Limits("NOWAIT does not skip")),
    }
}

/// Puts one row into the transaction: its key's lock, its data flag and its write set's layer.
pub(crate) fn put<E, P>(
    txn: &mut Txn<'_, E, P>,
    tree: u64,
    key: &[u8],
    with: Change<'_>,
) -> Result<(), TxnError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let taken = lock(txn, tree, key, RowMode::of(&with))?;
    txn.locks.set_data(&taken, 1)?;
    drop(taken);
    txn.writes.change(tree, key, Write::command(1), with)
}

/// Puts the rows of commit `k` into the transaction.
fn write_rows<E, P>(txn: &mut Txn<'_, E, P>, k: u64) -> Result<(), TxnError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    for (tree, key, value) in rows(k) {
        put(txn, tree, &key, change(&value))?;
    }
    Ok(())
}

/// Begins a transaction in `session` and puts the rows of commit `k` into it.
fn begin<'s, E, P>(
    t: &Arc<Txns<E, P>>,
    session: &'s mut Session<E, P>,
    k: u64,
) -> Result<Txn<'s, E, P>, TxnError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let mut txn = t.begin(session, &how(&mem(), &mem()))?;
    write_rows(&mut txn, k)?;
    Ok(txn)
}

/// What the trees hold: every entry by its entry key, with its tag and its value, a chain read.
type Kept = BTreeMap<(u64, Vec<u8>), (u8, Vec<u8>)>;

/// What the trees hold, every entry by its entry key, chains read: the judge's view.
fn entries<E, P>(t: &Txns<E, P>) -> Result<Kept, String>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let mut out = BTreeMap::new();
    for id in [1, 2] {
        let tree = t
            .store()
            .directory
            .tree(id)
            .map_err(text)?
            .ok_or("no tree")?;
        let live = LiveTree::new(&t.store().pool, &tree);
        let mut from = Vec::new();
        while let Rooted::Live(Some((key, value))) = live.seek_ge(&from).map_err(text)? {
            let e = decode_value(&value).map_err(text)?;
            // A chain reads as the value it holds, with its own tag, 4 or 5 (card B-1c-B-F2).
            let it = if e.holds_chain() {
                (e.tag as u8, live.read_chain(&value).map_err(text)?)
            } else {
                (e.tag as u8, e.body.to_vec())
            };
            from = key.clone();
            from.push(0);
            out.insert((id, key), it);
        }
    }
    Ok(out)
}

/// What the crash tests note between two calls of the disk.
#[derive(Debug, Clone, PartialEq)]
enum Note {
    /// The store is open: the cuts of the tests begin here.
    Opened,
    /// Transaction `n` has its ts: the judge takes who has which ts from these, in the whole log.
    Stamped(u64, u64),
    /// Transaction `n` was told `word`.
    Said(u64, &'static str),
    /// `visible_ts` as it stood.
    Seen(u64),
    /// The beginning of a call that acts: whether the store had stopped then.
    Began(bool),
}

impl From<kit::Began> for Note {
    fn from(b: kit::Began) -> Note {
        Note::Began(b.stopped)
    }
}

type Disk = kit::LogEnv<Note>;
type Did = kit::Op<Note>;

/// The files of a store with its two trees, all durable: what a crash test opens.
fn base() -> &'static Files {
    static BASE: OnceLock<Files> = OnceLock::new();
    BASE.get_or_init(|| {
        let env = Arc::new(Disk::new(None));
        let t = two_trees::<Disk, Std>(&env, 4, 2).unwrap();
        drop(t);
        env.now_there()
    })
}

/// What the trees hold once the commits at or below `frontier` are there, each at its ts: the
/// plain model. `all` says which transaction has which ts; a tombstone is tag 1, a value tag 0.
fn model(all: &BTreeMap<u64, u64>, frontier: u64) -> Kept {
    let mut want = BTreeMap::new();
    for (ts, k) in all {
        if *ts <= frontier {
            for (tree, key, written) in rows(*k) {
                want.insert((tree, entry_key(&key, *ts)), kept(&written));
            }
        }
    }
    want
}

/// The 14 places of [`At`], with the ts and the indexes a commit of these tests has: the
/// first commit after the trees' is at ts 2, and has three ops.
const PLACES: [At; 14] = [
    At::Begun,
    At::Admitted,
    At::Sectioned,
    At::Stamped(2),
    At::Applying(0),
    At::Applying(1),
    At::Applying(2),
    At::Applied,
    At::Synced,
    At::Done,
    At::Told,
    At::Visible,
    At::Ended,
    At::Purged,
];

/// The answer of a test body: an error is printed before it fails the test, since the model
/// checker's panic hook swallows a panic's text.
fn done(answer: Result<(), TxnError>) {
    if let Err(e) = answer {
        eprintln!("the body answered {e:?}");
        panic!("the body answered {e:?}");
    }
}

/// An account that refuses every charge once it is told to: the ops' `Vec`'s charge is refused
/// while the write set's own stands (C-13).
#[derive(Debug)]
struct Tight {
    used: std::sync::atomic::AtomicUsize,
    refuse: std::sync::atomic::AtomicBool,
}

impl Account for Tight {
    fn charge(&self, bytes: usize) -> Result<(), Refused> {
        if self.refuse.load(Ordering::SeqCst) {
            return Err(Refused { wanted: bytes });
        }
        self.used.fetch_add(bytes, Ordering::SeqCst);
        Ok(())
    }

    fn credit(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::SeqCst);
    }
}

/// No data layer: no ts and no record (C-T0 §3.1 step 0; card B-1c-B, C-3). A transaction that
/// holds locks only, and one that holds nothing at all, commit with `None`: the WAL has not
/// moved, no ts was taken, and whoever waited for its locks is granted.
#[test]
fn t_no_data_no_record() {
    in_time("t_no_data_no_record", || -> Result<(), TxnError> {
        let env = Arc::new(MemEnv::new(7));
        let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
        let wal = t.store().checkpointer.side();
        let before = wal.writer().position().unwrap();
        // A holds a lock and writes nothing.
        let mut a = t.session()?;
        let owner = Arc::clone(a.owner());
        let mut txn = t.begin(&mut a, &how(&mem(), &mem()))?;
        let taken = lock(&mut txn, 1, b"k", RowMode::Update)?;
        drop(taken);
        assert_eq!(txn.writes.rows(), 0);
        // B waits for A's lock.
        let (to, from) = mpsc::channel();
        let waiter = {
            let (t, to) = (Arc::clone(&t), to.clone());
            std::thread::spawn(move || {
                let mut b = t.session().unwrap();
                let mut txn = t.begin(&mut b, &how(&mem(), &mem())).unwrap();
                let want = Want {
                    tree: 1,
                    key: b"k",
                    mode: RowMode::NoKeyUpdate,
                    seq: 1,
                    writes: true,
                };
                let _ = to.send(());
                let got = txn.locks.acquire(
                    txn.session,
                    want,
                    Otherwise::Wait,
                    &mut acquire(None, NEVER),
                    |_| Ok(()),
                );
                matches!(got, Ok(Got::Held(_)))
            })
        };
        from.recv_timeout(Duration::from_secs(20)).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        // A commits: nothing was written, and it is committed.
        assert_eq!(txn.commit_as(CommitMode::On), Ok(None));
        assert!(owner.has_ended());
        assert!(owner.commit_ts().is_none());
        assert_eq!(wal.writer().position().unwrap(), before);
        assert!(waiter.join().unwrap(), "B was not granted A's lock");
        // Nothing at all.
        let mut c = t.session()?;
        let txn = t.begin(&mut c, &how(&mem(), &mem()))?;
        assert_eq!(txn.commit_as(CommitMode::Off), Ok(None));
        assert!(c.owner().has_ended());
        assert!(c.owner().commit_ts().is_none());
        assert_eq!(wal.writer().position().unwrap(), before);
        assert_eq!(t.locks.entries(), 0);
        assert!(t.locks.directory().is_empty(), "{:?}", t.locks.directory());
        Ok(())
    })
    .unwrap();
}

/// A transaction that does not commit leaves nothing (C-T0 §7.1): dropped, rolled back, and
/// dropped by a panic. Nothing is left in the lock table, the accounts are at 0, the WAL has
/// not moved, and a panic in phase `Open` marks nothing. One that commits leaves the accounts
/// at 0 too: the ops' charge goes back with the transaction's end (C-13; mutants
/// ABORT-KEEPS-LOCKS, OPS-KEPT).
#[test]
fn a_transaction_dropped_is_an_abort() {
    in_time(
        "a_transaction_dropped_is_an_abort",
        || -> Result<(), TxnError> {
            let env = Arc::new(MemEnv::new(7));
            let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
            let wal = t.store().checkpointer.side();
            let before = wal.writer().position().unwrap();
            let clean = |ws: &Capped, lm: &Capped| {
                assert_eq!((ws.used(), lm.used()), (0, 0));
                assert_eq!(t.locks.entries(), 0);
                assert!(t.locks.directory().is_empty(), "{:?}", t.locks.directory());
                assert_eq!(wal.writer().position().unwrap(), before);
                assert_eq!(t.store().pool.poison().class(), None);
            };
            // Dropped.
            let (ws, lm) = (Capped::new(1 << 20, None), Capped::new(1 << 20, None));
            {
                let mut s = t.session()?;
                let mut txn = t.begin(
                    &mut s,
                    &how_with(
                        limits(),
                        &(Arc::clone(&ws) as Arc<dyn Account>),
                        &(Arc::clone(&lm) as Arc<dyn Account>),
                    ),
                )?;
                put(&mut txn, 1, b"k", change(&rows(2)[0].2))?;
                assert!(ws.used() > 0 && lm.used() > 0);
                drop(txn);
                assert!(s.owner().has_ended());
            }
            clean(&ws, &lm);
            // Rolled back.
            {
                let mut s = t.session()?;
                let mut txn = t.begin(
                    &mut s,
                    &how_with(
                        limits(),
                        &(Arc::clone(&ws) as Arc<dyn Account>),
                        &(Arc::clone(&lm) as Arc<dyn Account>),
                    ),
                )?;
                put(&mut txn, 1, b"k", change(&rows(2)[0].2))?;
                txn.rollback();
                assert!(s.owner().has_ended());
            }
            clean(&ws, &lm);
            // Dropped by a panic.
            let t2 = Arc::clone(&t);
            let (ws2, lm2) = (Arc::clone(&ws), Arc::clone(&lm));
            let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let mut s = t2.session()?;
                let mut txn = t2.begin(
                    &mut s,
                    &how_with(
                        limits(),
                        &(ws2 as Arc<dyn Account>),
                        &(lm2 as Arc<dyn Account>),
                    ),
                )?;
                put(&mut txn, 1, b"k", change(&rows(2)[0].2))?;
                panic!("the test's own, in phase Open");
                #[allow(unreachable_code)]
                Ok::<_, TxnError>(())
            }));
            assert!(panic.is_err());
            clean(&ws, &lm);
            // A transaction that commits gives the ops' charge back too, with its end (C-13;
            // mutant OPS-KEPT: the charge outlives the commit).
            {
                let mut s = t.session()?;
                let mut txn = t.begin(
                    &mut s,
                    &how_with(
                        limits(),
                        &(Arc::clone(&ws) as Arc<dyn Account>),
                        &(Arc::clone(&lm) as Arc<dyn Account>),
                    ),
                )?;
                put(&mut txn, 1, b"k", change(&rows(2)[0].2))?;
                assert_eq!(txn.commit_as(CommitMode::On), Ok(Some(2)));
                assert!(wal.writer().position().unwrap() > before);
                assert_eq!(
                    (ws.used(), lm.used()),
                    (0, 0),
                    "a charge outlived the commit"
                );
                assert_eq!(t.locks.entries(), 0);
            }
            Ok(())
        },
    )
    .unwrap();
}

/// Every refusal before the append is an abort, and only those (the one rule; mutants
/// ADMIT-UNCHECKED, OPS-UNCHARGED, CANCEL-AFTER-APPEND): a cancel (57014), a record longer than
/// the WAL's longest (54000), a refused charge for the ops (53200), and a stopped store, where a
/// transaction with no data is aborted too (C-3). Each time nothing changed: the WAL's position,
/// `visible_ts` and the lock table are as before, and the next commit takes the ts the refused
/// one did not. A cancel set from `Admitted` on changes nothing: the commit is told committed.
#[test]
fn t_every_refusal_is_an_abort() {
    done(in_time(
        "t_every_refusal_is_an_abort",
        || -> Result<(), TxnError> {
            let untouched = |t: &Txns<MemEnv, Std>, before: u64, visible: u64| {
                assert_eq!(
                    t.store().checkpointer.side().writer().position().unwrap(),
                    before
                );
                assert_eq!(t.timeline().visible_ts(), visible);
                assert_eq!(t.locks.entries(), 0);
                assert!(t.locks.directory().is_empty());
            };
            // A cancel.
            {
                let env = Arc::new(MemEnv::new(7));
                let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
                let (before, visible) = (
                    t.store().checkpointer.side().writer().position().unwrap(),
                    t.timeline().visible_ts(),
                );
                let mut s = t.session()?;
                let canceller = s.canceller();
                let txn = begin(&t, &mut s, 2)?;
                canceller.cancel(Cancel::Request)?;
                let answer = txn.commit_as(CommitMode::On);
                assert_eq!(
                    answer,
                    Err(CommitError::Aborted(TxnError::Canceled(Cancel::Request)))
                );
                assert_eq!(answer.err().unwrap().sqlstate(), "57014");
                assert!(s.owner().has_ended());
                s.clear_cancelled();
                untouched(&t, before, visible);
                let mut next = t.session()?;
                let txn = begin(&t, &mut next, 3)?;
                assert_eq!(txn.commit_as(CommitMode::On), Ok(Some(2)));
            }
            // A record too long: limits that allow more than a segment's longest record.
            {
                let env = Arc::new(MemEnv::new(7));
                let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
                let (before, visible) = (
                    t.store().checkpointer.side().writer().position().unwrap(),
                    t.timeline().visible_ts(),
                );
                let mut s = t.session()?;
                // The write set counts a value twice, as the layer's copy and as the op's bytes, so
                // its bound is above two values; the record is one value and its op.
                let roomy = Limits {
                    page_size: 4096,
                    rows: 1000,
                    bytes: 6 << 20,
                    record: 6 << 20,
                };
                let mut txn = t.begin(&mut s, &how_with(roomy, &mem(), &mem()))?;
                let big = vec![7u8; 2_500_000];
                put(
                    &mut txn,
                    1,
                    b"big",
                    Change::Write {
                        value: &big,
                        key_changed: false,
                    },
                )?;
                assert!(txn.writes.record_len() > max_record_len(u64::from(SEG)));
                let answer = txn.commit_as(CommitMode::On);
                assert!(
                    matches!(
                        answer,
                        Err(CommitError::Aborted(TxnError::WriteTooLong { max, .. }))
                        if max == max_record_len(u64::from(SEG))
                    ),
                    "{answer:?}"
                );
                assert_eq!(answer.err().unwrap().sqlstate(), "54000");
                untouched(&t, before, visible);
                let mut next = t.session()?;
                let txn = begin(&t, &mut next, 3)?;
                assert_eq!(txn.commit_as(CommitMode::On), Ok(Some(2)));
            }
            // A refused charge for the ops.
            {
                let env = Arc::new(MemEnv::new(7));
                let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
                let (before, visible) = (
                    t.store().checkpointer.side().writer().position().unwrap(),
                    t.timeline().visible_ts(),
                );
                let mut s = t.session()?;
                let tight = Arc::new(Tight {
                    used: std::sync::atomic::AtomicUsize::new(0),
                    refuse: std::sync::atomic::AtomicBool::new(false),
                });
                let ws: Arc<dyn Account> = tight.clone();
                let mut txn = t.begin(&mut s, &how_with(limits(), &ws, &mem()))?;
                write_rows(&mut txn, 2)?;
                // The write set's own charge stands, and it is this account's: at least what the
                // set counts, which leaves the key log's spare room out.
                assert!(txn.writes.bytes() > 0);
                assert!(tight.used.load(Ordering::SeqCst) >= txn.writes.bytes());
                // The account refuses from now on: the ops' Vec's charge, and nothing before it.
                tight.refuse.store(true, Ordering::SeqCst);
                let answer = txn.commit_as(CommitMode::On);
                assert_eq!(
                    answer,
                    Err(CommitError::Aborted(TxnError::OutOfMemory(Refused {
                        wanted: 3 * size_of::<Op<'static>>()
                    })))
                );
                assert_eq!(answer.err().unwrap().sqlstate(), "53200");
                assert_eq!(tight.used.load(Ordering::SeqCst), 0);
                untouched(&t, before, visible);
                let mut next = t.session()?;
                let txn = begin(&t, &mut next, 3)?;
                assert_eq!(txn.commit_as(CommitMode::On), Ok(Some(2)));
            }
            // A stopped store: aborted, with no data too (C-3); and the next commit as well. The
            // sessions are made before the stop, since the stop refuses a new session.
            {
                let env = Arc::new(MemEnv::new(7));
                let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
                let (before, visible) = (
                    t.store().checkpointer.side().writer().position().unwrap(),
                    t.timeline().visible_ts(),
                );
                let (mut s, mut none, mut next) = (t.session()?, t.session()?, t.session()?);
                // Begun before the stop: a stopped store refuses a session and a begin, and what
                // has begun is aborted by its commit.
                let (with, nothing, mut again) = (
                    begin(&t, &mut s, 2)?,
                    t.begin(&mut none, &how(&mem(), &mem()))?,
                    t.begin(&mut next, &how(&mem(), &mem()))?,
                );
                // A key of its own: `with` holds the keys of commit 2.
                put(&mut again, 1, b"again", change(&rows(2)[0].2))?;
                t.store().pool.poison().mark(Sqlstate::IoError);
                t.store().pool.broadcast();
                let stopped = Err(CommitError::Aborted(TxnError::Stopped(Sqlstate::IoError)));
                assert_eq!(with.commit_as(CommitMode::On), stopped);
                assert_eq!(stopped.as_ref().err().unwrap().sqlstate(), "58030");
                assert_eq!(nothing.commit_as(CommitMode::Off), stopped);
                assert_eq!(again.commit_as(CommitMode::On), stopped);
                assert_eq!(t.store().pool.poison().class(), Some(Sqlstate::IoError));
                untouched(&t, before, visible);
            }
            // A cancel set at `Admitted` or later changes nothing.
            for place in PLACES.into_iter().filter(|p| *p >= At::Admitted) {
                let env = Arc::new(MemEnv::new(7));
                let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
                let mut s = t.session()?;
                let canceller = s.canceller();
                let txn = begin(&t, &mut s, 2)?;
                let a_n = txn.id.n;
                {
                    let canceller = canceller.clone();
                    *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
                        if n == a_n && at == place {
                            let _ = canceller.cancel(Cancel::Request);
                        }
                    }));
                }
                let answer = txn.commit_as(CommitMode::On);
                *t.hook.lock().unwrap() = None;
                assert_eq!(answer, Ok(Some(2)), "a cancel set at {place:?}");
                // The flag stands: the commit never looked at it again.
                assert_eq!(
                    s.check_cancelled(),
                    Err(TxnError::Canceled(Cancel::Request))
                );
                s.clear_cancelled();
            }
            Ok(())
        },
    ));
}

/// The store is marked while A stands at `Admitted`: `section` refuses, and the answer is
/// aborted, since nothing was appended. Marked at `Sectioned`, between `section` and the phase
/// (the hook only makes the mark, under the sequencer): `append_commit` refuses, and the answer
/// is unknown (C-10; mutant PHASE-LATE: `Sent` set after the append returned, which tells the
/// second case aborted). After both the store opens again and A is not there.
#[test]
fn t_stopped_before_the_append() {
    done(in_time(
        "t_stopped_before_the_append",
        || -> Result<(), TxnError> {
            for (place, unknown) in [(At::Admitted, false), (At::Sectioned, true)] {
                let env = Arc::new(MemEnv::new(7));
                let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
                let before = t.store().checkpointer.side().writer().position().unwrap();
                let mut s = t.session()?;
                let txn = begin(&t, &mut s, 2)?;
                let a_n = txn.id.n;
                {
                    let pool = Arc::clone(&t.store().pool);
                    *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
                        if n == a_n && at == place {
                            pool.poison().mark(Sqlstate::IoError);
                        }
                    }));
                }
                let answer = txn.commit_as(CommitMode::On);
                *t.hook.lock().unwrap() = None;
                assert_eq!(t.store().pool.poison().class(), Some(Sqlstate::IoError));
                assert_eq!(
                    t.store().checkpointer.side().writer().position().unwrap(),
                    before
                );
                // Aborted: the transaction has ended. Unknown: its thread left in phase `Sent`, and
                // the session is not ended by that; nothing waits for its locks in a stopped store.
                assert_eq!(s.owner().has_ended(), !unknown, "{place:?}");
                // The entries of an owner that lives stay in the table, free as it is not.
                assert_eq!(t.locks.entries(), if unknown { 3 } else { 0 }, "{place:?}");
                let inner = TxnError::Stopped(Sqlstate::IoError);
                let want = if unknown {
                    CommitError::Unknown(inner)
                } else {
                    CommitError::Aborted(inner)
                };
                assert_eq!(answer, Err(want.clone()), "{place:?}");
                assert_eq!(answer.err().unwrap().sqlstate(), "58030");
                // The store opens again, and A is not there.
                drop(s);
                drop(t);
                let t = Txns::<MemEnv, Std>::open(&env, &opts(), 4, 2).unwrap();
                assert_eq!(t.store().report.frontier, 1);
                assert!(entries(&t).unwrap().is_empty());
            }
            Ok(())
        },
    ));
}

/// A panic at each place of [`At`] (C-T0 §3.1 "No abort, no skipping"; mutants PHASE-SILENT,
/// PHASE-OVER-EARLY, END-BEFORE-MARK, ROOM-KEPT). Before the append the transaction has ended
/// and left nothing: the store is not marked (at `Sectioned` the sequencer's own guard marks it,
/// as a panic under the sequencer must), another transaction gets A's locks, and another commit
/// gets the room A held: a filler leaves the buffer room for one record of A's size, and B's
/// commit goes through. From the append on the store is marked, at XX000, and A's session has
/// not ended before the panic until `Ended`: a session that sleeps on A's lock gets the poison's
/// error from `Stamped` to `Visible`. At `Sectioned`, where the sequencer's guard marks, and
/// from `Ended` on, the end and the mark race, so the waiter is granted or poisoned. `visible_ts` stays below A until `Done`
/// and is A's from there; the WAL has A's record from `Stamped` on; and the next commit in that
/// store is refused.
#[test]
fn t_a_panic_at_every_step() {
    done(in_time(
        "t_a_panic_at_every_step",
        || -> Result<(), TxnError> {
            for place in PLACES {
                let env = Arc::new(MemEnv::new(7));
                let t = two_trees::<MemEnv, Std>(&env, 8, 2).unwrap();
                let wal = t.store().checkpointer.side();
                let before = wal.writer().position().unwrap();
                let mut a = t.session()?;
                let txn = begin(&t, &mut a, 2)?;
                let a_n = txn.id.n;
                let owner = Arc::clone(txn.session.owner());
                // The other sessions, and what they have begun, before the panic: a stopped store
                // refuses a session and a begin.
                let (mut b, mut c, mut d) = (t.session()?, t.session()?, t.session()?);
                let (next, mut taker) = (
                    t.begin(&mut c, &how(&mem(), &mem()))?,
                    t.begin(&mut d, &how(&mem(), &mem()))?,
                );
                // The filler: the buffer has room for one more record the size of A's, and no more.
                let w_buf = u64::from(SEG) / 4 + 57;
                let len_f = w_buf - txn.writes.record_len() - 115 - 1;
                let bytes = vec![0u8; usize::try_from(len_f - 62).unwrap()];
                let filler = wal
                    .admit(&Record {
                        txn: TxnId {
                            boot: t.store().report.boot,
                            n: 999,
                        },
                        body: Body::Commit {
                            commit_ts: 1,
                            ops: vec![Op::Ddl { bytes: &bytes }],
                        },
                    })
                    .unwrap();
                // A waiter on A's own key: it sleeps while A lives.
                let (to, from) = mpsc::channel();
                let waiter = {
                    let (t, to) = (Arc::clone(&t), to.clone());
                    std::thread::spawn(move || {
                        let mut w = t.session().unwrap();
                        let mut txn = t.begin(&mut w, &how(&mem(), &mem())).unwrap();
                        let want = Want {
                            tree: 1,
                            key: &[b'b', 2],
                            mode: RowMode::NoKeyUpdate,
                            seq: 1,
                            writes: true,
                        };
                        let _ = to.send(());
                        txn.locks
                            .acquire(
                                txn.session,
                                want,
                                Otherwise::Wait,
                                &mut acquire(None, NEVER),
                                |_| Ok(()),
                            )
                            .map(|_| ())
                    })
                };
                drop(to);
                from.recv_timeout(Duration::from_secs(20)).unwrap();
                std::thread::sleep(Duration::from_millis(100));
                // The hook: at `place`, note A's session and the mark as they stand, then panic.
                let seen: Arc<std::sync::Mutex<Option<(bool, bool)>>> =
                    Arc::new(std::sync::Mutex::new(None));
                {
                    let (pool, owner, seen) = (
                        Arc::clone(&t.store().pool),
                        Arc::clone(&owner),
                        Arc::clone(&seen),
                    );
                    *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
                        if n == a_n && at == place {
                            *seen.lock().unwrap() =
                                Some((owner.has_ended(), pool.poison().class().is_some()));
                            panic!("the test's own, at {at:?}");
                        }
                    }));
                }
                let answer = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    txn.commit_as(CommitMode::On)
                }));
                *t.hook.lock().unwrap() = None;
                assert!(answer.is_err(), "{place:?}: the hook did not panic");
                let (ended, marked) = seen.lock().unwrap().unwrap();
                let position = wal.writer().position().unwrap();
                let class = t.store().pool.poison().class();
                let appended = place >= At::Stamped(2);
                assert_eq!(position > before, appended, "{place:?}: the WAL");
                assert!(!marked, "{place:?}: marked before the panic came");
                assert_eq!(
                    ended,
                    place >= At::Ended,
                    "{place:?}: A's session, at the panic"
                );
                if place < At::Stamped(2) {
                    // A aborted: ended, its locks free, nothing appended; the store lives, but for
                    // the sequencer's own mark at `Sectioned`.
                    assert!(owner.has_ended(), "{place:?}");
                    assert_eq!(t.locks.entries(), 0, "{place:?}");
                    assert_eq!(t.timeline().visible_ts(), 1, "{place:?}");
                    if place == At::Sectioned {
                        assert_eq!(class, Some(ENGINE_INVARIANT), "{place:?}");
                    } else {
                        assert_eq!(class, None, "{place:?}");
                        // Another gets the room A held: B's commit, the size of A's, goes through.
                        let b_txn = begin(&t, &mut b, 4)?;
                        assert_eq!(b_txn.commit_as(CommitMode::On), Ok(Some(2)), "{place:?}");
                    }
                    // Another gets A's locks: a free lock is granted with no look at the mark.
                    let taken = lock(&mut taker, 1, b"a", RowMode::NoKeyUpdate)?;
                    drop(taken);
                    drop(taker);
                    drop(next);
                } else {
                    assert_eq!(
                        class,
                        Some(ENGINE_INVARIANT),
                        "{place:?}: the store is not marked"
                    );
                    assert_eq!(
                        owner.has_ended(),
                        place >= At::Ended,
                        "{place:?}: A's session"
                    );
                    assert_eq!(
                        t.timeline().visible_ts(),
                        if place >= At::Done { 2 } else { 1 },
                        "{place:?}: visible_ts"
                    );
                    // The next commit is refused: the store has stopped.
                    assert!(
                        matches!(
                            next.commit_as(CommitMode::On),
                            Err(CommitError::Aborted(TxnError::Stopped(ENGINE_INVARIANT)))
                        ),
                        "{place:?}: a commit in the stopped store"
                    );
                    drop(taker);
                }
                // Only now is the filler's room given back: B had to do with what A left.
                drop(filler);
                // The waiter: the poison's error from the append to `Ended`; granted by A's end
                // before the append, and by the release at `Ended` and `Purged`.
                let (to, joined) = mpsc::channel();
                std::thread::spawn(move || {
                    let _ = to.send(waiter.join());
                });
                let got = joined
                    .recv_timeout(Duration::from_secs(20))
                    .unwrap()
                    .unwrap();
                // Before the append A aborted, and the end granted the waiter. At `Sectioned`,
                // and from `Ended` on, the end and the mark race: the waiter is granted if it
                // looked before the mark, and gets the poison's error if the mark came first.
                match (place, got) {
                    (p, Err(TxnError::Stopped(ENGINE_INVARIANT)))
                        if p > At::Sectioned && p < At::Ended => {}
                    (p, Ok(())) if p < At::Sectioned => {}
                    (p, Ok(())) | (p, Err(TxnError::Stopped(ENGINE_INVARIANT)))
                        if p == At::Sectioned || p >= At::Ended => {}
                    (p, got) => {
                        eprintln!("{p:?}: the waiter got {got:?}");
                        panic!("{p:?}: the waiter got {got:?}")
                    }
                }
            }
            Ok(())
        },
    ));
}

/// Begins a transaction in `session` whose write set holds the rows of commit `k` and whose
/// locks are none: for a commit that runs beside another which holds the keys.
fn begin_unlocked<'s, E, P>(
    t: &Arc<Txns<E, P>>,
    session: &'s mut Session<E, P>,
    k: u64,
) -> Result<Txn<'s, E, P>, TxnError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let mut txn = t.begin(session, &how(&mem(), &mem()))?;
    for (tree, key, value) in rows(k) {
        txn.writes
            .change(tree, &key, Write::command(1), change(&value))?;
    }
    Ok(txn)
}

/// How many entries of ts `ts` the trees hold.
fn at_ts<E, P>(t: &Txns<E, P>, ts: u64) -> usize
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let mut n = 0;
    for id in [1, 2] {
        let Ok(Some(tree)) = t.store().directory.tree(id) else {
            continue;
        };
        let live = LiveTree::new(&t.store().pool, &tree);
        let mut from = Vec::new();
        while let Rooted::Live(Some((key, _))) = live.seek_ge(&from).unwrap_or(Rooted::Gone) {
            if decode_key(&key).is_ok_and(|(_, at)| at == ts) {
                n += 1;
            }
            from = key;
            from.push(0);
        }
    }
    n
}

/// A test body's answer as a [`TxnError`]: the text is printed, since a `TxnError` carries a
/// static text only.
fn said(e: String) -> TxnError {
    eprintln!("{e}");
    TxnError::Limits("a round failed; its text is above")
}

/// The ts a commit was told, if it was told one.
fn ts_of(r: &Result<Option<u64>, CommitError>) -> Option<u64> {
    r.as_ref().ok().copied().flatten()
}

/// What a commit was told, as the judge reads it.
fn tell(env: &Disk, n: u64, mode: CommitMode, answer: &Result<Option<u64>, CommitError>) {
    let word = match answer {
        Ok(_) if mode == CommitMode::On => "committed",
        Ok(_) => "off",
        Err(CommitError::Aborted(_)) => "aborted",
        Err(CommitError::Unknown(_)) => "unknown",
    };
    env.note(Note::Said(n, word));
}

/// What runs beside A at one of its places.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Beside {
    Nothing,
    /// A whole checkpoint.
    Image,
    /// A whole commit B on another thread.
    Commit,
    Both,
}

/// The transactions of the crash tests: A is the first of its store, B the second. Each
/// commits the rows of [`rows`] at its own number plus one, which the judge knows.
const A: u64 = 1;
const B: u64 = 2;
const fn rows_of(n: u64) -> u64 {
    n + 1
}

/// A case that is reached in the run itself, which no state can show.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Reached {
    /// A checkpoint ran while A stood between its inserts, with `M` below A: its image holds a
    /// part of A above its `T`.
    image_part: usize,
    /// B's record was durable while none of A's entries were in the trees.
    b_durable_a_unapplied: usize,
}

/// One run of [`beside`]: its log, and what the judge and the tests read of it.
struct Run {
    /// The log, every call and every note.
    ops: Vec<Did>,
    /// The calls made after the open: the range of a failing call's number.
    calls: usize,
    /// Whether a call was made to fail and did.
    failed: bool,
    /// What each transaction was told, in order.
    said: Vec<(u64, &'static str)>,
    /// Whether the store was marked when the run ended.
    marked: bool,
    /// The cases reached in the run itself.
    reached: Reached,
    /// The checkpoint's answer, if one ran.
    image: Option<Result<(), String>>,
    /// A's and B's answers.
    a: Result<Option<u64>, CommitError>,
    b: Option<Result<Option<u64>, CommitError>>,
}

/// Commit A, stopped at `place` by the hook; there, in turn, a whole checkpoint, a whole commit
/// B (`on`) on another thread, or both. A goes on once B is at `Told` or has ended; the wait for
/// B is capped at 60 s. The disk logs every call, and notes each call's beginning with whether
/// the store had stopped then; call number `fail`, if given, fails.
fn beside(place: At, what: Beside, mode: CommitMode, fail: Option<usize>) -> Run {
    let env = Arc::new(disk::<Note>(base()));
    let t = Txns::<Disk, Std>::open(&env, &opts(), 4, 2).unwrap();
    env.note(Note::Opened);
    {
        let pool = Arc::clone(&t.store().pool);
        env.begins(move || pool.poison().class().is_some());
    }
    env.fail_after(fail);
    let reached = Arc::new(std::sync::Mutex::new(Reached::default()));
    let image: Arc<std::sync::Mutex<Option<Result<(), String>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let (at_told, told) = mpsc::channel::<()>();
    let at_told = Arc::new(std::sync::Mutex::new(at_told));
    let told = std::sync::Mutex::new(told);
    let other: Arc<std::sync::Mutex<Option<std::thread::JoinHandle<_>>>> =
        Arc::new(std::sync::Mutex::new(None));
    {
        let (weak, env, reached, at_told, other, image) = (
            Arc::downgrade(&t),
            Arc::clone(&env),
            Arc::clone(&reached),
            Arc::clone(&at_told),
            Arc::clone(&other),
            Arc::clone(&image),
        );
        *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
            let Some(t) = weak.upgrade() else {
                return;
            };
            if at >= At::Done {
                env.note(Note::Seen(t.timeline().visible_ts()));
            }
            if let At::Stamped(ts) = at {
                env.note(Note::Stamped(rows_of(n), ts));
            }
            if n == B && at == At::Told {
                // B's sync is over. With A stopped from its stamp on, and before its apply,
                // both records are durable and none of A's entries are in the trees.
                let (written, durable) =
                    t.store().checkpointer.side().writer().frontiers().unwrap();
                let stopped_early = place > At::Stamped(2) && place < At::Applied;
                if durable == written && stopped_early && at_ts(&t, 2) == 0 {
                    reached.lock().unwrap().b_durable_a_unapplied += 1;
                }
                let _ = at_told.lock().unwrap().send(());
            }
            if n != A || at != place {
                return;
            }
            if matches!(what, Beside::Commit | Beside::Both) {
                let (t, env, at_told) = (Arc::clone(&t), Arc::clone(&env), Arc::clone(&at_told));
                {
                    let mut other = other.lock().unwrap();
                    assert!(other.is_none(), "B was spawned twice");
                    *other = Some(std::thread::spawn(move || {
                        let answer = match t.session() {
                            Ok(mut s) => match begin_unlocked(&t, &mut s, rows_of(B)) {
                                Ok(txn) => txn.commit_as(CommitMode::On),
                                Err(e) => Err(CommitError::Aborted(e)),
                            },
                            Err(e) => Err(CommitError::Aborted(e)),
                        };
                        tell(&env, B, CommitMode::On, &answer);
                        // A goes on: B is at its end, told or not.
                        let _ = at_told.lock().unwrap().send(());
                        answer
                    }));
                }
                // A goes on once B is at Told or has ended; the wait is capped at 60 s.
                if told
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(60))
                    .is_err()
                {
                    eprintln!("at {place:?} {what:?}: B did not reach Told in 60 s");
                    panic!("B did not reach Told");
                }
            }
            if matches!(what, Beside::Image | Beside::Both) {
                let before = t.timeline().materialized();
                let mine = at_ts(&t, 2);
                let made = t
                    .store()
                    .checkpointer
                    .checkpoint()
                    .map(|_| ())
                    .map_err(|e| e.to_string());
                if made.is_ok()
                    && matches!(place, At::Applying(1) | At::Applying(2))
                    && before < 2
                    && mine > 0
                {
                    reached.lock().unwrap().image_part += 1;
                }
                *image.lock().unwrap() = Some(made);
            }
        }));
    }
    let mut s = t.session().unwrap();
    let txn = begin(&t, &mut s, rows_of(A)).unwrap();
    let answer = txn.commit_as(mode);
    tell(&env, A, mode, &answer);
    let other = other.lock().unwrap().take().map(|h| h.join().unwrap());
    *t.hook.lock().unwrap() = None;
    let marked = t.store().pool.poison().class().is_some();
    drop(s);
    drop(t);
    let ops = env.ops();
    let opened = ops
        .iter()
        .position(|o| *o == Did::Note(Note::Opened))
        .unwrap_or(0);
    Run {
        calls: ops[opened..]
            .iter()
            .filter(|o| !matches!(o, Did::Note(_)))
            .count(),
        failed: ops.iter().any(|o| matches!(o, Did::Failed(..))),
        said: ops
            .iter()
            .filter_map(|o| {
                if let Did::Note(Note::Said(n, word)) = o {
                    Some((*n, *word))
                } else {
                    None
                }
            })
            .collect(),
        marked,
        reached: Arc::try_unwrap(reached)
            .map(|r| r.into_inner().unwrap())
            .unwrap_or_default(),
        image: Arc::try_unwrap(image)
            .ok()
            .and_then(|i| i.into_inner().unwrap()),
        a: answer,
        b: other,
        ops,
    }
}

/// The counts of one judged log.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Counts {
    /// The states judged, by the kind of their keep.
    plain: usize,
    sets: usize,
    torn: usize,
    heads: usize,
    random: usize,
    /// The cuts at which B's record was durable and B was not yet told.
    before_ack: usize,
    /// The states in which B's record is cut behind its header and A's is lost, both unsynced.
    head: usize,
    /// The states whose image has a `T` below A's ts while A is replayed.
    part: usize,
    /// The second opens, each after one commit more.
    again: usize,
}

/// How many bytes of a write of `len` bytes at `off` the first `s` sectors of the file's grid
/// keep, as the disk counts them.
fn head(off: u64, len: usize, s: usize) -> usize {
    let end = ((off / 512 + s as u64) * 512).min(off + len as u64);
    end.saturating_sub(off) as usize
}

/// The log's operations up to a cut, each on a line: its name, file, offset and length.
fn print_ops(ops: &[Did]) -> String {
    let mut out = String::new();
    for (i, op) in ops.iter().enumerate() {
        let line = match op {
            Did::CreateDir(d) => format!("create_dir {d}"),
            Did::Create(name, id) => format!("create {name} as {id}"),
            Did::Rename(from, to) => format!("rename {from} to {to}"),
            Did::Remove(name) => format!("remove {name}"),
            Did::SyncDir(d, from) => format!("sync_dir {d} (log {from})"),
            Did::Write(id, off, bytes) => format!("write {id} at {off}, {} bytes", bytes.len()),
            Did::SetLen(id, len) => format!("set_len {id} to {len}"),
            Did::SyncData(id, from) => format!("sync_data {id} (log {from})"),
            Did::SyncAll(id, from) => format!("sync_all {id} (log {from})"),
            Did::Lost(inside) => format!("lost: {inside:?}"),
            Did::Lock(id, taken) => format!("lock {id} {taken}"),
            Did::Shared(id) => format!("shared {id}"),
            Did::Quiet(name) => (*name).to_string(),
            Did::Failed(name, acts) => format!("FAILED {name} (acts: {acts})"),
            Did::Note(note) => format!("note {note:?}"),
        };
        out.push_str(&format!("  {i}: {line}\n"));
    }
    out
}

/// The entries as a line: the tree, the key, the tag and the value's length.
fn brief(k: &Kept) -> Vec<(u64, Vec<u8>, u8, usize)> {
    k.iter()
        .map(|((tree, key), (tag, value))| (*tree, key.clone(), *tag, value.len()))
        .collect()
}

/// Judges one state: it opens; every entry of every tree, chains read, is what the commits at
/// or below the frontier write; what was told committed is there, no aborted is; with all of
/// the unsynced kept, each `off` is there too; each `on` commit at or below `on_seen`, the
/// newest `on` ts that was visible, is there; and in one state of 20, a commit more, `on`, and
/// a second open that has it.
/// A disk that holds `files`, all of it durable, as a plain `MemEnv` with no log: the judge
/// writes nothing that a later cut depends on, and every byte a logged disk copies twice.
fn plain(files: &Files) -> Arc<MemEnv> {
    let env = Arc::new(MemEnv::new(7));
    let mut dirs = BTreeSet::from([String::new()]);
    for (name, bytes) in files {
        if let Some((dir, _)) = name.split_once('/')
            && dirs.insert(dir.to_string())
        {
            env.create_dir(dir).unwrap();
        }
        let file = env.open(name, OpenMode::CreateNew).unwrap();
        file.write_at(0, bytes).unwrap();
        file.sync_all().unwrap();
    }
    for dir in &dirs {
        env.sync_dir(dir).unwrap();
    }
    env
}

fn judge(
    files: &Files,
    all: &BTreeMap<u64, u64>,
    said: &[(u64, &'static str)],
    on_seen: u64,
    all_kept: bool,
    again: bool,
    counts: &mut Counts,
) -> Result<(), String> {
    let env = plain(files);
    let t = Txns::<MemEnv, Std>::open(&env, &opts(), 4, 2).map_err(|e| format!("the open: {e}"))?;
    let f = t.store().report.frontier;
    // Each `on` commit at or below a `visible_ts` that was noted is there: a reader may have
    // told somebody of it (C-T0 §3.1 step 3, §3.5). An `off` commit is visible before it is
    // written, and may be lost by the power cut.
    if f < on_seen {
        return Err(format!(
            "{on_seen}, an on commit, was visible, and the frontier is {f}"
        ));
    }
    let have = entries(&t).map_err(|e| format!("the trees: {e}"))?;
    let want = model(all, f);
    if have != want {
        return Err(format!(
            "not the state at {f}: {:?} for {:?}",
            brief(&have),
            brief(&want)
        ));
    }
    let there = |n: u64| all.iter().any(|(ts, k)| *k == rows_of(n) && *ts <= f);
    for (n, word) in said {
        let wrong = match *word {
            "committed" => !there(*n),
            "aborted" => there(*n),
            "off" => all_kept && !there(*n),
            _ => false,
        };
        if wrong {
            return Err(format!("{n} was told {word}, and the frontier is {f}"));
        }
    }
    if t.store().report.meta.t < 2 && f >= 2 {
        counts.part += 1;
    }
    if again {
        // One commit more, told committed with `on`; then the process dies, and the next open
        // has it.
        let k = 10 + (counts.again % 40) as u64;
        let mut s = t.session().map_err(|e| format!("a session: {e}"))?;
        let txn = begin(&t, &mut s, k).map_err(|e| format!("the begin: {e}"))?;
        let ts = match txn.commit_as(CommitMode::On) {
            Ok(Some(ts)) => ts,
            other => return Err(format!("the commit more: {other:?}")),
        };
        let mut all = all.clone();
        all.insert(ts, k);
        // The process dies with the ack: no close, and the next open has the commit.
        drop(s);
        drop(t);
        let t = Txns::<MemEnv, Std>::open(&env, &opts(), 4, 2)
            .map_err(|e| format!("the second open: {e}"))?;
        let f = t.store().report.frontier;
        if f < ts {
            return Err(format!(
                "the second open lost the commit at {ts}: frontier {f}"
            ));
        }
        let have = entries(&t).map_err(|e| format!("the trees, again: {e}"))?;
        let want = model(&all, f);
        if have != want {
            return Err(format!(
                "the second open is not the state at {f}: {:?} for {:?}",
                brief(&have),
                brief(&want)
            ));
        }
        counts.again += 1;
    }
    Ok(())
}

/// Judges every cut of one log after the open, at every state the disk allows there, against
/// the plain model: the one rule. `a_is_off` says whether A commits `off` in this log. Where more than 7 operations are loose the states are
/// `Crash::subsets`', elsewhere `Crash::choices`'. With `whole`, the ignored wholes,
/// `Crash::subsets`' at every cut with something loose, 1 to 7 loose included (card B-1c-E,
/// B-1c-B-F3). A failure comes back with the log's operations up to its cut, beside the keep.
fn sweep_of(ops: &[Did], a_is_off: bool, whole: bool) -> Result<Counts, String> {
    let from = ops
        .iter()
        .position(|o| *o == Did::Note(Note::Opened))
        .ok_or("the log has no Opened")?;
    let all: BTreeMap<u64, u64> = ops
        .iter()
        .filter_map(|o| {
            if let Did::Note(Note::Stamped(n, ts)) = o {
                Some((*ts, *n))
            } else {
                None
            }
        })
        .collect();
    let wal: BTreeSet<usize> = ops
        .iter()
        .filter_map(|o| match o {
            Did::Create(name, id) if name.starts_with("wal-") => Some(*id),
            _ => None,
        })
        .collect();
    let mut crash = Crash::default();
    let (mut said, mut seen) = (Vec::new(), 0u64);
    // The ts of A if it commits `off`, once it has one.
    let mut off = None;
    // The WAL writes that are loose, in their order, as the disk has them: A's record, then
    // B's, then whatever else; a sync of the file settles them.
    let mut loose: Vec<(usize, u64, usize)> = Vec::new();
    let mut writes = 0usize;
    let (mut b_durable, mut b_told) = (false, false);
    let mut counts = Counts::default();
    for (i, op) in ops.iter().enumerate() {
        let was = crash.loose();
        match op {
            Did::Write(id, off, bytes) if wal.contains(id) => {
                loose.push((*id, *off, bytes.len()));
                writes += usize::from(i >= from);
            }
            Did::SyncData(id, _) | Did::SyncAll(id, _) => {
                loose.retain(|(file, ..)| file != id);
                // A sync of the WAL's file settles every record written before it: B's is the second.
                if writes >= 2 {
                    b_durable = true;
                }
            }
            _ => {}
        }
        crash.step(op);
        match op {
            Did::Note(Note::Said(n, word)) => said.push((*n, *word)),
            Did::Note(Note::Seen(v)) => seen = seen.max(*v),
            Did::Note(Note::Stamped(k, ts)) if *k == rows_of(A) && a_is_off => off = Some(*ts),
            _ => {}
        }
        if *op == Did::Note(Note::Said(B, "committed")) {
            b_told = true;
        }
        // The disk's own notes of a call's beginning are no cut of their own: the call is.
        let begun = matches!(op, Did::Note(Note::Began(_)));
        if i < from || begun || !(op.acts() || matches!(op, Did::Note(_))) {
            continue;
        }
        if b_durable && !b_told {
            counts.before_ack += 1;
        }
        let fresh = crash.loose() > was;
        let keeps: Vec<Keep> = if crash.loose() == 0 {
            // Nothing is loose: every keep leaves the same files, so one state stands for all.
            // It is `All`, since what that keep means is judged too: an `off` commit told must
            // be there when the process dies (mutant OFF-NOT-WRITTEN).
            vec![Keep::All]
        } else if whole || crash.loose() > 7 {
            crash.subsets()
        } else {
            crash.choices(fresh)
        };
        for keep in keeps {
            match keep {
                Keep::These(_) => counts.sets += 1,
                Keep::AllTorn(_) | Keep::OnlyTorn(_) => counts.torn += 1,
                Keep::AllHead(..) | Keep::OnlyHead(..) => counts.heads += 1,
                Keep::Random { .. } => counts.random += 1,
                _ => counts.plain += 1,
            }
            // A's record whole and B's cut behind its header, both unsynced: B's write is the
            // second loose one, and the head keeps its first sector and no more.
            if let Keep::AllHead(j, s) | Keep::OnlyHead(j, s) = keep
                && let Some(&(_, off, len)) = loose.get(j)
                && loose.len() == 2
                && j == 1
                && len > 512
            {
                let kept = head(off, len, s);
                if kept >= 57 && kept < len && matches!(keep, Keep::AllHead(..)) {
                    counts.head += 1;
                }
            }
            let all_kept = matches!(keep, Keep::All)
                || matches!(keep, Keep::These(m) if m == (1u64 << crash.loose()) - 1);
            let every = counts.plain + counts.sets + counts.torn + counts.heads + counts.random;
            let on_seen = all
                .iter()
                .filter(|(ts, _)| **ts <= seen && Some(**ts) != off)
                .map(|(ts, _)| *ts)
                .max()
                .unwrap_or(0);
            let judged = judge(
                &crash.files(keep),
                &all,
                &said,
                on_seen,
                all_kept,
                every % 20 == 0,
                &mut counts,
            );
            if let Err(e) = judged {
                return Err(format!(
                    "op {i}, {keep:?} ({} loose): {e}\nthe log up to the cut:\n{}\nand the next 12 operations:\n{}",
                    crash.loose(),
                    print_ops(&ops[..=i]),
                    print_ops(
                        ops.get(i + 1..)
                            .map_or(&[], |rest| &rest[..rest.len().min(12)])
                    )
                ));
            }
        }
    }
    Ok(counts)
}

/// The 13 places of the crash tests.
const STEPS: [At; 13] = [
    At::Begun,
    At::Admitted,
    At::Stamped(2),
    At::Applying(0),
    At::Applying(1),
    At::Applying(2),
    At::Applied,
    At::Synced,
    At::Done,
    At::Told,
    At::Visible,
    At::Ended,
    At::Purged,
];

/// Every run: at each of the 13 places nothing (at `Begun` alone), a whole checkpoint, a whole
/// commit B, and both: 40.
fn all_runs() -> Vec<(At, Beside)> {
    let runs: Vec<(At, Beside)> = STEPS
        .iter()
        .flat_map(|s| {
            [Beside::Nothing, Beside::Image, Beside::Commit, Beside::Both].map(|w| (*s, w))
        })
        .filter(|(s, w)| *w != Beside::Nothing || *s == At::Begun)
        .collect();
    assert_eq!(runs.len(), 40);
    runs
}

/// The runs the suite makes, a fixed third of them, chosen so that every mutant the card lists
/// for this test fails in them and every state it names is reached: A alone (the record's own
/// way); B beside A from A's stamp to its sync, where a checkpoint finds what `applied` forgot
/// and B is durable while A is not applied, and where B's record is cut behind its header while
/// A's is lost; a checkpoint while A stands between its inserts; B at A's `Begun`, the lower ts;
/// B at A's `Done`, a cut between B's sync and its ack; a checkpoint at A's `Begun` and at its
/// `Purged`; and B at A's `Applying(1)`.
fn suite_runs() -> Vec<(At, Beside)> {
    use Beside::*;
    vec![
        (At::Begun, Nothing),
        (At::Begun, Commit),
        (At::Begun, Image),
        (At::Stamped(2), Both),
        (At::Applying(0), Both),
        (At::Applying(1), Both),
        (At::Applying(1), Commit),
        (At::Applying(2), Both),
        (At::Applied, Both),
        (At::Synced, Both),
        (At::Done, Commit),
        (At::Visible, Image),
        (At::Purged, Commit),
    ]
}

/// The runs of `runs` for `mode`, each judged at every cut, on four threads; and the counts
/// summed. Then what the card asks to be reached is asserted.
fn judge_runs(name: &str, mode: CommitMode, runs: &[(At, Beside)], whole: bool) -> Duration {
    let next = AtomicUsize::new(0);
    let out = std::sync::Mutex::new(Vec::new());
    let begun = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while let Some((place, what)) = runs.get(next.fetch_add(1, Ordering::SeqCst)) {
                    let run = beside(*place, *what, mode, None);
                    // B at A's Begun is the lower ts; from A's stamp on it is the higher.
                    let told_committed = matches!(
                        (ts_of(&run.a), run.b.as_ref().and_then(ts_of)),
                        (Some(2), None) | (Some(2), Some(3)) | (Some(3), Some(2))
                    );
                    if !told_committed || run.image.as_ref().is_some_and(|r| r.is_err()) {
                        eprintln!(
                            "at {place:?} {what:?}: A {:?}, B {:?}, checkpoint {:?}",
                            run.a, run.b, run.image
                        );
                        panic!("a commit or the checkpoint failed at {place:?} {what:?}");
                    }
                    let counted = match sweep_of(&run.ops, mode == CommitMode::Off, whole) {
                        Ok(c) => c,
                        Err(e) => {
                            eprintln!("at {place:?} {what:?}, {mode:?}: {e}");
                            panic!("the judge at {place:?} {what:?}");
                        }
                    };
                    out.lock().unwrap().push((counted, run.reached));
                }
            });
        }
    });
    let time = begun.elapsed();
    let mut total = Counts::default();
    let mut reached = Reached::default();
    for (c, r) in out.into_inner().unwrap() {
        total.plain += c.plain;
        total.sets += c.sets;
        total.torn += c.torn;
        total.heads += c.heads;
        total.random += c.random;
        total.before_ack += c.before_ack;
        total.head += c.head;
        total.part += c.part;
        total.again += c.again;
        reached.image_part += r.image_part;
        reached.b_durable_a_unapplied += r.b_durable_a_unapplied;
    }
    let c = &total;
    let states = c.plain + c.sets + c.torn + c.heads + c.random;
    println!(
        "{name}, {mode:?}: {} runs, {states} states in {time:?} (plain {}, sets {}, torn {}, heads {}, random {}); cuts between B's sync and its ack {}; B cut behind its header with A lost {}; images with a part of A above their T {}; second opens {}; reached in the runs: an image with a part of A {}, B durable and A unapplied {}",
        runs.len(),
        c.plain,
        c.sets,
        c.torn,
        c.heads,
        c.random,
        c.before_ack,
        c.head,
        c.part,
        c.again,
        reached.image_part,
        reached.b_durable_a_unapplied
    );
    assert!(
        c.head > 0,
        "{mode:?}: A's record whole and B's cut behind its header, both unsynced, was never judged"
    );
    assert!(
        c.before_ack > 0,
        "{mode:?}: no cut between B's sync and its ack"
    );
    assert!(c.again > 0, "{mode:?}: no second open");
    assert!(
        reached.image_part > 0,
        "{mode:?}: no image with a part of A above its T"
    );
    assert!(
        reached.b_durable_a_unapplied > 0,
        "{mode:?}: B was never durable while A was unapplied"
    );
    time
}

/// Runs `body` on a thread of its own and fails, naming `what`, if it has not returned in
/// `limit`: a hang is a failure with a name.
fn within<T: Send + 'static>(
    what: &'static str,
    limit: Duration,
    body: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (to, from) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = to.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)));
    });
    match from.recv_timeout(limit) {
        Ok(Ok(back)) => back,
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(_) => panic!("{what}: its thread did not return in {limit:?}"),
    }
}

/// Two sessions commit at once beside a checkpoint, the power goes at any call, and the rule
/// holds (the one rule; mutants ACK-NO-SYNC, DONE-BEFORE-SYNC, APPLIED-OWN-TS, DONE-BEFORE-APPLY,
/// OFF-NOT-WRITTEN, MODE-SWAPPED, APPLY-SKIPS-LAST, APPLY-WRONG-TAG). Commit A stops at a place
/// of [`At`]; there, nothing, a whole checkpoint, a whole commit B on another thread, or both;
/// on real threads, where no sleep decides anything. Every cut of each log is judged at every
/// state the disk allows. No call fails here, so every commit is told committed and every
/// checkpoint succeeds. Reached, and asserted: an image that holds a part of A above its `T`; B
/// durable and A not applied; a cut between B's sync and its ack; and A's record whole with B's
/// cut behind its header, both unsynced.
///
/// The suite makes a fixed third of the runs ([`suite_runs`]), which catch every mutant the card
/// lists and reach every state it names; [`t_power_cut_at_every_call_every_run`] makes all 40
/// for each mode, and is ignored: the whole takes minutes, and every later check of the
/// repository pays them.
#[test]
fn t_power_cut_at_every_call() {
    for mode in [CommitMode::On, CommitMode::Off] {
        within(
            "t_power_cut_at_every_call",
            Duration::from_secs(600),
            move || judge_runs("t_power_cut_at_every_call", mode, &suite_runs(), false),
        );
    }
}

/// [`t_power_cut_at_every_call`] over all 40 runs for each mode, and at every cut with something
/// loose every set of the loose operations (card B-1c-E, B-1c-B-F3).
#[ignore = "every run, every set of the loose operations: about 105 s for the two modes; the suite judges a fixed third of the runs, which catch every mutant and reach every state the card names"]
#[test]
fn t_power_cut_at_every_call_every_run() {
    for mode in [CommitMode::On, CommitMode::Off] {
        within(
            "t_power_cut_at_every_call_every_run",
            Duration::from_secs(900),
            move || {
                judge_runs(
                    "t_power_cut_at_every_call_every_run",
                    mode,
                    &all_runs(),
                    true,
                )
            },
        );
    }
}

/// The same, with call `n` of the environment failing, in three arrangements:
/// (`Applying(1)`, both), (`Begun`, B) and (`Begun`, checkpoint). Every cut of each log is
/// judged. What was said is counted: committed, aborted and unknown all occur (mutants
/// APPLY-ERROR-ABORTS, PHASE-LATE). A commit told unknown leaves the store marked. In phase
/// `Sent` the store has stopped: no call that acts begins after the mark (the disk notes each
/// beginning with whether the store had stopped then). With `every_call`, each call of each
/// arrangement fails in a run of its own; else a fixed part: each read, which is where an apply
/// or a checkpoint fails from a page it cannot read; each write to and sync of the WAL's
/// segment, which is where a commit is told though its record may not be there; and every
/// fourth of the other calls.
fn failing(name: &'static str, every_call: bool) {
    within(name, Duration::from_secs(1500), move || {
        let arrangements = [
            (At::Applying(1), Beside::Both),
            (At::Begun, Beside::Commit),
            (At::Begun, Beside::Image),
        ];
        // What each arrangement does when no call fails: how many calls it makes, and that
        // its commits are told committed and its checkpoint succeeds.
        let jobs: Vec<(At, Beside, usize)> = arrangements
            .iter()
            .flat_map(|(place, what)| {
                let run = beside(*place, *what, CommitMode::On, None);
                assert!(
                    matches!(
                        (ts_of(&run.a), run.b.as_ref().and_then(ts_of)),
                        (Some(2), None) | (Some(2), Some(3)) | (Some(3), Some(2))
                    ),
                    "{place:?} {what:?}: A {:?}, B {:?}",
                    run.a,
                    run.b
                );
                if matches!(what, Beside::Image | Beside::Both) {
                    assert!(
                        run.image.as_ref().is_some_and(|r| r.is_ok()),
                        "{place:?}: the checkpoint"
                    );
                }
                let opened = run
                    .ops
                    .iter()
                    .position(|o| *o == Did::Note(Note::Opened))
                    .unwrap_or(0);
                let calls: Vec<&Did> = run.ops[opened + 1..]
                    .iter()
                    .filter(|o| !matches!(o, Did::Note(_)))
                    .collect();
                assert_eq!(calls.len(), run.calls);
                let wal: BTreeSet<usize> = run
                    .ops
                    .iter()
                    .filter_map(|o| match o {
                        Did::Create(name, id) if name.starts_with("wal-") => Some(*id),
                        _ => None,
                    })
                    .collect();
                let chosen: Vec<usize> = calls
                    .iter()
                    .enumerate()
                    .filter(|(n, op)| {
                        let on_wal = matches!(op, Did::Write(id, ..) | Did::SyncData(id, ..) if wal.contains(id));
                        every_call
                            || matches!(op, Did::Quiet("read_at"))
                            || on_wal
                            || n % 4 == 2
                    })
                    .map(|(n, _)| n)
                    .collect();
                chosen.into_iter().map(move |n| (*place, *what, n))
            })
            .collect();
        let next = AtomicUsize::new(0);
        let out = std::sync::Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    while let Some((place, what, n)) = jobs.get(next.fetch_add(1, Ordering::SeqCst))
                    {
                        let run = beside(*place, *what, CommitMode::On, Some(*n));
                        let counted = match sweep_of(&run.ops, false, every_call) {
                            Ok(c) => c,
                            Err(e) => {
                                eprintln!("at {place:?} {what:?}, call {n}: {e}");
                                panic!("the judge at {place:?} {what:?}, call {n}");
                            }
                        };
                        out.lock().unwrap().push((run, counted));
                    }
                });
            }
        });
        let (mut said, mut states, mut after_mark, mut runs, mut failed) =
            (BTreeMap::new(), 0, 0, 0, 0);
        for (run, counted) in out.into_inner().unwrap() {
            runs += 1;
            states += counted.plain + counted.sets + counted.torn + counted.heads + counted.random;
            failed += usize::from(run.failed);
            let mut unknown = false;
            for (_, word) in &run.said {
                *said.entry(*word).or_insert(0usize) += 1;
                unknown |= *word == "unknown";
            }
            // A commit told unknown: the store has stopped.
            if unknown {
                assert!(
                    run.marked,
                    "told unknown with the store alive: {:?}",
                    run.said
                );
            }
            // No call that acts begins after the mark.
            after_mark += run
                .ops
                .iter()
                .filter(|op| **op == Did::Note(Note::Began(true)))
                .count();
        }
        println!(
            "{name}: {runs} runs with a failing call ({failed} of them failed a call), {states} states; said {said:?}; calls that began after the mark: {after_mark}"
        );
        assert!(
            said.get("committed").is_some_and(|n| *n > 0),
            "nobody was told committed"
        );
        assert!(
            said.get("aborted").is_some_and(|n| *n > 0),
            "nobody was told aborted"
        );
        assert!(
            said.get("unknown").is_some_and(|n| *n > 0),
            "nobody was told unknown"
        );
        assert_eq!(after_mark, 0, "calls that began after the mark");
    });
}

/// A fixed part of the failing calls ([`failing`]): each read, each write and sync of the
/// WAL's segment, and every fourth other call.
#[test]
fn t_power_cut_after_a_failed_call() {
    failing("t_power_cut_after_a_failed_call", false);
}

/// [`t_power_cut_after_a_failed_call`] with every call of each arrangement failing.
#[ignore = "every call, and every set of the loose operations (card B-1c-E, B-1c-B-F3): about 20 s; the suite fails each read and every fourth other call, which catches every mutant the card names"]
#[test]
fn t_power_cut_after_every_failed_call() {
    failing("t_power_cut_after_every_failed_call", true);
}

/// Two sessions with two commits each and a checkpoint, under the harness at PCT (1,000
/// executions, depth 3): each log that differs from the earlier ones in its calls and notes is
/// judged at every cut, as the real threads' logs are. How many differ is printed: in a first
/// try 40 schedules gave 4, so this is the lesser half of the evidence.
fn under_the_harness<H: Harness>(logs: &Arc<std::sync::Mutex<Logs>>) -> Said {
    let env = Arc::new(disk::<Note>(base()));
    let t = Txns::<Disk, H>::open(&env, &opts(), 4, 3).map_err(text)?;
    env.note(Note::Opened);
    {
        let env = Arc::clone(&env);
        *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
            if let At::Stamped(ts) = at {
                env.note(Note::Stamped(rows_of(n), ts));
            }
        }));
    }
    let one = || {
        let (t, env) = (Arc::clone(&t), Arc::clone(&env));
        H::spawn(move || -> Result<(), String> {
            let mut s = t.session().map_err(text)?;
            for _ in 0..2 {
                let mut txn = t.begin(&mut s, &how(&mem(), &mem())).map_err(text)?;
                for (tree, key, value) in rows(rows_of(txn.id.n)) {
                    txn.writes
                        .change(tree, &key, Write::command(1), change(&value))
                        .map_err(text)?;
                }
                let n = txn.id.n;
                let answer = txn.commit_as(CommitMode::On);
                tell(&env, n, CommitMode::On, &answer);
                answer.map_err(text)?.ok_or("no ts")?;
            }
            Ok(())
        })
    };
    let image = {
        let t = Arc::clone(&t);
        H::spawn(move || {
            t.store()
                .checkpointer
                .checkpoint()
                .map(|_| ())
                .map_err(text)
        })
    };
    let (a, b, c) = (one(), one(), image);
    H::join(a)?.map_err(text)?;
    H::join(b)?.map_err(text)?;
    H::join(c).map_err(text)??;
    *t.hook.lock().unwrap() = None;
    let ops = env.ops();
    let at = ops
        .iter()
        .position(|o| *o == Did::Note(Note::Opened))
        .ok_or("no Opened")?;
    logs.lock().unwrap().add(&ops[..=at], &ops[at + 1..]);
    Ok(())
}

/// The logs of the harness's executions, kept once each. The calls before the open's note are
/// the same in every execution, the restore of the store and the open; the rest is what the
/// schedule made, and a log differs from another only there.
#[derive(Default)]
struct Logs {
    /// The calls up to and including the `Opened` note, once.
    prefix: Option<Vec<Did>>,
    /// Each distinct rest, in the order met.
    suffixes: Vec<Vec<Did>>,
    /// The executions.
    logs: usize,
}

impl Logs {
    fn add(&mut self, prefix: &[Did], suffix: &[Did]) {
        self.logs += 1;
        match &self.prefix {
            Some(kept) if kept != prefix => panic!("the open's calls differ between executions"),
            None => self.prefix = Some(prefix.to_vec()),
            Some(_) => {}
        }
        if !self.suffixes.iter().any(|kept| kept == suffix) {
            self.suffixes.push(suffix.to_vec());
        }
    }

    /// The `n`-th distinct log, whole.
    fn log(&self, n: usize) -> Vec<Did> {
        let mut ops = self.prefix.clone().unwrap_or_default();
        ops.extend_from_slice(&self.suffixes[n]);
        ops
    }
}

/// [`t_power_cut_under_the_harness`]: `logs` of the distinct logs are judged, spread evenly
/// over them, or all when `None`.
fn harness(name: &'static str, logs: Option<usize>) {
    let kept: Arc<std::sync::Mutex<Logs>> = Arc::default();
    let report = {
        let kept = Arc::clone(&kept);
        check(PCT, move || under_the_harness::<Shuttle>(&kept))
            .unwrap_or_else(|f| panic!("{name}: {f}"))
    };
    let kept = kept.lock().unwrap();
    let distinct = kept.suffixes.len();
    let chosen: Vec<usize> = match logs {
        Some(n) => (0..n.min(distinct))
            .map(|k| k * distinct / n.max(1))
            .collect(),
        None => (0..distinct).collect(),
    };
    let next = AtomicUsize::new(0);
    let out = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while let Some(n) = chosen.get(next.fetch_add(1, Ordering::SeqCst)) {
                    match sweep_of(&kept.log(*n), false, logs.is_none()) {
                        Ok(c) => out.lock().unwrap().push(c),
                        Err(e) => {
                            eprintln!("{name}, log {n}: {e}");
                            panic!("the judge under the harness");
                        }
                    }
                }
            });
        }
    });
    let mut total = Counts::default();
    for c in out.into_inner().unwrap() {
        total.plain += c.plain;
        total.sets += c.sets;
        total.torn += c.torn;
        total.heads += c.heads;
        total.random += c.random;
    }
    let states = total.plain + total.sets + total.torn + total.heads + total.random;
    println!(
        "{name}: {} executions, {} logs of which {} differ, {} judged, {states} states (plain {}, sets {}, torn {}, heads {}, random {})",
        report.executions,
        kept.logs,
        distinct,
        chosen.len(),
        total.plain,
        total.sets,
        total.torn,
        total.heads,
        total.random
    );
    assert!(distinct >= 2, "every schedule made the same log");
}

/// Two sessions with two commits each and a checkpoint, under the harness at PCT (1,000
/// executions, depth 3); 12 of the logs that differ from the earlier ones, spread evenly over
/// them, are judged at every cut, as the real threads' logs are. How many differ is printed: in
/// a first try 40 schedules gave 4, so this is the lesser half of the evidence.
#[test]
fn t_power_cut_under_the_harness() {
    harness("t_power_cut_under_the_harness", Some(12));
}

/// [`t_power_cut_under_the_harness`] with every log that differs judged.
#[ignore = "every distinct log, and every set of the loose operations (card B-1c-E, B-1c-B-F3); the suite's part judges a fixed twelfth of the logs, spread over them"]
#[test]
fn t_power_cut_under_the_harness_every_log() {
    harness("t_power_cut_under_the_harness_every_log", None);
}

/// The counters of the lock table on this thread (card B-1c-B, I-RELEASE-O1): how many times a
/// partition's mutex was taken, and how many keys' holders were visited by a purge.
fn partitions() -> usize {
    crate::row_locks::PARTITIONS.with(|c| c.get())
}

fn visits() -> usize {
    crate::row_locks::VISITS.with(|c| c.get())
}

/// A commit with one lock and one with 1,000 (I-RELEASE-O1; mutant RELEASE-OKEYS: the purge
/// before the end): between `Visible` and `Ended` the lock table's two counters stand still,
/// and at `Purged` they have moved, by the locks there are.
#[test]
fn t_release_o1_counter() {
    done(in_time(
        "t_release_o1_counter",
        || -> Result<(), TxnError> {
            let env = Arc::new(MemEnv::new(7));
            let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
            for locks in [1usize, 1000] {
                let mut s = t.session()?;
                let mut txn = t.begin(&mut s, &how(&mem(), &mem()))?;
                for i in 0..locks {
                    let key = format!("k{i}");
                    put(
                        &mut txn,
                        1,
                        key.as_bytes(),
                        Change::Write {
                            value: b"v",
                            key_changed: false,
                        },
                    )?;
                }
                let a_n = txn.id.n;
                let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
                {
                    let seen = Arc::clone(&seen);
                    *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
                        if n == a_n && matches!(at, At::Visible | At::Ended | At::Purged) {
                            seen.lock().unwrap().push((at, partitions(), visits()));
                        }
                    }));
                }
                let answer = txn.commit_as(CommitMode::On);
                *t.hook.lock().unwrap() = None;
                assert_eq!(answer, Ok(Some(1 + a_n)), "{locks} locks");
                let seen = seen.lock().unwrap();
                let at = |want: At| {
                    seen.iter()
                        .find(|(at, ..)| *at == want)
                        .copied()
                        .unwrap_or_else(|| panic!("{locks} locks: {want:?} was not reached"))
                };
                let (p_v, s_v) = (at(At::Visible).1, at(At::Visible).2);
                let (p_e, s_e) = (at(At::Ended).1, at(At::Ended).2);
                let (p_p, s_p) = (at(At::Purged).1, at(At::Purged).2);
                // The end is one bump and one walk over the waiters: nothing of the table moves.
                assert_eq!(
                    (p_v, s_v),
                    (p_e, s_e),
                    "{locks} locks: the end touched the table"
                );
                // The purge takes each key's partition once and visits each key once.
                assert_eq!(
                    (p_p - p_e, s_p - s_e),
                    (locks, locks),
                    "{locks} locks: the purge"
                );
            }
            Ok(())
        },
    ));
}

/// 1,000 commits and no checkpoint: the WAL's section forgets each commit as it is told
/// (C-12; mutants M-STALE, NEVER-TOLD). `Snapshot::above` is 0 after each commit, and with two
/// sessions committing beside each other at most the number of commits that are open.
#[test]
fn t_the_section_forgets() {
    done(in_time(
        "t_the_section_forgets",
        || -> Result<(), TxnError> {
            let env = Arc::new(MemEnv::new(7));
            let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
            let wal = t.store().checkpointer.side();
            let mut s = t.session()?;
            for k in 2..1002u64 {
                let txn = begin(&t, &mut s, k)?;
                txn.commit_as(CommitMode::On).unwrap();
                assert_eq!(
                    wal.writer().snapshot().unwrap().above,
                    0,
                    "after commit {k}"
                );
            }
            // Two sessions, each committing 200 times beside the other: at most two commits are
            // open at once, so the section keeps at most two.
            let most = Arc::new(AtomicUsize::new(0));
            let run = |first: u64| {
                let t = Arc::clone(&t);
                let most = Arc::clone(&most);
                std::thread::spawn(move || -> Result<(), TxnError> {
                    let mut s = t.session()?;
                    for k in first..first + 200 {
                        let txn = begin_unlocked(&t, &mut s, k)?;
                        txn.commit_as(CommitMode::On).unwrap();
                        let above = t
                            .store()
                            .checkpointer
                            .side()
                            .writer()
                            .snapshot()
                            .unwrap()
                            .above;
                        most.fetch_max(above, Ordering::SeqCst);
                        assert!(above <= 2, "{above} commits kept by the section");
                    }
                    Ok(())
                })
            };
            let (a, b) = (run(2000), run(3000));
            a.join().unwrap()?;
            b.join().unwrap()?;
            println!(
                "t_the_section_forgets: at most {} commits kept by the section with two sessions",
                most.load(Ordering::SeqCst)
            );
            assert_eq!(wal.writer().snapshot().unwrap().above, 0);
            Ok(())
        },
    ));
}

/// One commit's room is all the buffer has left (a filler holds the rest), and commits still
/// return (I-COMMIT-ROOM; mutants ROOM-ACROSS-WAIT, ROOM-TWICE). (a) A stands at `Begun`, where
/// step 0's waits would be, until B has ended; (b) A and B commit at once. Under the harness at
/// PCT, and 200 rounds on real threads.
fn commit_room<H: Harness + Primitives>(wait: bool, rounds: usize) -> Result<(), String> {
    for _ in 0..rounds {
        let env = Arc::new(MemEnv::new(7));
        let t = two_trees::<MemEnv, H>(&env, 4, 2).map_err(text)?;
        let wal = t.store().checkpointer.side();
        let len_a = {
            let mut s = t.session().map_err(text)?;
            let txn = begin_unlocked::<MemEnv, H>(&t, &mut s, 2).map_err(text)?;
            txn.writes.record_len()
        };
        // The filler leaves room for one record the size of a commit's, and no more.
        let w_buf = u64::from(SEG) / 4 + 57;
        let len_f = w_buf - len_a - 115 - 1;
        let bytes = vec![0u8; usize::try_from(len_f - 62).unwrap()];
        let filler = wal
            .admit(&Record {
                txn: TxnId {
                    boot: t.store().report.boot,
                    n: 999,
                },
                body: Body::Commit {
                    commit_ts: 1,
                    ops: vec![Op::Ddl { bytes: &bytes }],
                },
            })
            .map_err(text)?;
        let b_ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // A's number, which A's thread writes once it has begun: the transaction that measured
        // the record took the first.
        let a_n = Arc::new(std::sync::atomic::AtomicU64::new(0));
        if wait {
            let (b_ended, a_n) = (Arc::clone(&b_ended), Arc::clone(&a_n));
            *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
                // A at Begun, before it asks for room, waits until B has ended: a step 0
                // that waits for a transaction.
                if n == a_n.load(Ordering::SeqCst) && at == At::Begun {
                    while !b_ended.load(Ordering::SeqCst) {
                        yield_now::<H>();
                    }
                }
            }));
        }
        let b = {
            let t = Arc::clone(&t);
            let b_ended = Arc::clone(&b_ended);
            H::spawn(move || -> Result<Option<u64>, String> {
                let mut s = t.session().map_err(text)?;
                let txn = begin_unlocked::<MemEnv, H>(&t, &mut s, 4).map_err(text)?;
                let answer = txn.commit_as(CommitMode::On).map_err(text)?;
                b_ended.store(true, Ordering::SeqCst);
                Ok(answer)
            })
        };
        let a = {
            let (t, a_n) = (Arc::clone(&t), Arc::clone(&a_n));
            H::spawn(move || -> Result<Option<u64>, String> {
                let mut s = t.session().map_err(text)?;
                let txn = begin_unlocked::<MemEnv, H>(&t, &mut s, 2).map_err(text)?;
                a_n.store(txn.id.n, Ordering::SeqCst);
                txn.commit_as(CommitMode::On).map_err(text)
            })
        };
        let (a, b) = (H::join(a).map_err(text)??, H::join(b).map_err(text)??);
        *t.hook.lock().unwrap() = None;
        drop(filler);
        if a.is_none() || b.is_none() {
            return Err("a commit got no ts".into());
        }
    }
    Ok(())
}

#[test]
fn t_commit_room() {
    run(
        "t_commit_room, a step 0 that waits, under the harness",
        PCT,
        || commit_room::<Shuttle>(true, 1),
    );
    run("t_commit_room, at once, under the harness", PCT, || {
        commit_room::<Shuttle>(false, 1)
    });
    done(in_time(
        "t_commit_room, real threads",
        || -> Result<(), TxnError> {
            commit_room::<Std>(true, 60).map_err(said)?;
            commit_room::<Std>(false, 60).map_err(said)?;
            Ok(())
        },
    ));
}

/// A, the lower, stops at `Applying(1)` until B sleeps for its visibility (B-1c-A's count of
/// sleeps) or has ended; A goes on; after B's return a snapshot at once reads B (I-ACK; mutant
/// ACK-BEFORE-VISIBLE: B is told committed before it is visible). `rounds` rounds on one store.
fn ack_after_visible<H: Harness + Primitives>(rounds: usize) -> Result<(), String> {
    let env = Arc::new(MemEnv::new(7));
    let t = two_trees::<MemEnv, H>(&env, 4, 2).map_err(text)?;
    for _ in 0..rounds {
        let mut sa = t.session().map_err(text)?;
        let sb = t.session().map_err(text)?;
        let b_slot = sb.slot();
        let slept = t.waits.slept(b_slot);
        // B's owner, once B has begun: the session's owner before that is its last one, ended.
        let b_owner: Arc<std::sync::OnceLock<Arc<Owner<H>>>> = Arc::default();
        let txn = begin::<MemEnv, H>(&t, &mut sa, 2).map_err(text)?;
        let a_n = txn.id.n;
        {
            let (waits, b_owner) = (Arc::clone(&t.waits), Arc::clone(&b_owner));
            *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
                if n == a_n && at == At::Applying(1) {
                    while waits.slept(b_slot) == slept
                        && b_owner.get().is_none_or(|owner| !owner.has_ended())
                    {
                        yield_now::<H>();
                    }
                }
            }));
        }
        // A is the lower: B does not append before A has its ts.
        let a_owner = Arc::clone(txn.session.owner());
        let b = {
            let (t, b_owner, a_owner) =
                (Arc::clone(&t), Arc::clone(&b_owner), Arc::clone(&a_owner));
            H::spawn(move || -> Result<u64, String> {
                while a_owner.commit_ts().is_none() {
                    yield_now::<H>();
                }
                let mut sb = sb;
                let txn = begin_unlocked::<MemEnv, H>(&t, &mut sb, 3).map_err(text)?;
                let _ = b_owner.set(Arc::clone(txn.session.owner()));
                let ts_b = txn
                    .commit_as(CommitMode::On)
                    .map_err(text)?
                    .ok_or("B got no ts")?;
                // A snapshot at once reads B.
                let snap = t.timeline().snapshot().map_err(text)?;
                if snap.ts() < ts_b {
                    return Err(format!(
                        "B was told committed at {ts_b} with visible_ts {}",
                        snap.ts()
                    ));
                }
                let tree = t
                    .store()
                    .directory
                    .tree(1)
                    .map_err(text)?
                    .ok_or("no tree")?;
                let got = LiveTree::new(&t.store().pool, &tree)
                    .get(&entry_key(b"a", ts_b))
                    .map_err(text)?;
                match got {
                    Rooted::Live(Some(_)) => Ok(ts_b),
                    Rooted::Live(None) => Err("the snapshot does not read B".into()),
                    Rooted::Gone => Err("tree 1 is gone".into()),
                }
            })
        };
        let ts_a = txn
            .commit_as(CommitMode::On)
            .map_err(text)?
            .ok_or("A got no ts")?;
        *t.hook.lock().unwrap() = None;
        let ts_b = H::join(b).map_err(text)??;
        if ts_a >= ts_b {
            return Err(format!("A, the lower, got {ts_a} and B {ts_b}"));
        }
        if t.waits.slept(b_slot) == slept {
            return Err("B did not sleep for its visibility".into());
        }
    }
    Ok(())
}

/// `t_ack_after_visible`: at PCT under the harness, and 1,000 rounds on real threads.
#[test]
fn t_ack_after_visible() {
    run("t_ack_after_visible, under the harness", PCT, || {
        ack_after_visible::<Shuttle>(1)
    });
    done(in_time(
        "t_ack_after_visible, real threads",
        || -> Result<(), TxnError> {
            ack_after_visible::<Std>(1000).map_err(said)?;
            Ok(())
        },
    ));
}

/// The same arrangement, with B holding a lock of its own: while B sleeps for its visibility, a
/// NOWAIT acquire of B's key gets 55P03, and one that waits is granted only with `visible_ts`
/// at or above B's ts (C-T0 §3.3 "When"; mutants RELEASE-BEFORE-VISIBLE, END-BEFORE-MARK).
fn release_after_visible<E, H>(rounds: usize, env: impl Fn() -> Arc<E>) -> Result<(), String>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    H: Harness + Primitives,
{
    let env = env();
    let t = two_trees::<E, H>(&env, 6, 3).map_err(text)?;
    for _ in 0..rounds {
        let (mut sa, sb, sc) = (
            t.session().map_err(text)?,
            t.session().map_err(text)?,
            t.session().map_err(text)?,
        );
        let b_slot = sb.slot();
        let slept = t.waits.slept(b_slot);
        // B's owner, once B has begun: the session's owner before that is its last one, ended.
        let b_owner: Arc<std::sync::OnceLock<Arc<Owner<H>>>> = Arc::default();
        // Set once C has looked at B's lock while B slept: until then A stands still, so that
        // B stays asleep and its lock held for the look.
        let looked = Arc::new(AtomicBool::new(false));
        let txn = begin::<E, H>(&t, &mut sa, 2).map_err(text)?;
        let a_n = txn.id.n;
        {
            let looked = Arc::clone(&looked);
            *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
                if n == a_n && at == At::Applying(1) {
                    while !looked.load(Ordering::SeqCst) {
                        yield_now::<H>();
                    }
                }
            }));
        }
        // A is the lower: B does not append before A has its ts.
        let a_owner = Arc::clone(txn.session.owner());
        let b = {
            let (t, b_owner, a_owner) =
                (Arc::clone(&t), Arc::clone(&b_owner), Arc::clone(&a_owner));
            H::spawn(move || -> Result<u64, String> {
                while a_owner.commit_ts().is_none() {
                    yield_now::<H>();
                }
                let mut sb = sb;
                let mut txn = t.begin(&mut sb, &how(&mem(), &mem())).map_err(text)?;
                let _ = b_owner.set(Arc::clone(txn.session.owner()));
                put(
                    &mut txn,
                    1,
                    b"kb",
                    Change::Write {
                        value: b"b",
                        key_changed: false,
                    },
                )
                .map_err(text)?;
                txn.commit_as(CommitMode::On)
                    .map_err(text)?
                    .ok_or("B got no ts".into())
            })
        };
        let c = {
            let (t, waits, b_owner, looked) = (
                Arc::clone(&t),
                Arc::clone(&t.waits),
                Arc::clone(&b_owner),
                Arc::clone(&looked),
            );
            let mut sc = sc;
            H::spawn(move || -> Result<u64, String> {
                while waits.slept(b_slot) == slept
                    && b_owner.get().is_none_or(|owner| !owner.has_ended())
                {
                    yield_now::<H>();
                }
                let mut txn = t.begin(&mut sc, &how(&mem(), &mem())).map_err(text)?;
                let want = Want {
                    tree: 1,
                    key: b"kb",
                    mode: RowMode::NoKeyUpdate,
                    seq: 1,
                    writes: false,
                };
                // B sleeps for its visibility: its lock is held until then.
                let nowait = txn.locks.acquire(
                    txn.session,
                    want,
                    Otherwise::NoWait,
                    &mut acquire(None, NEVER),
                    |_| Ok(()),
                );
                looked.store(true, Ordering::SeqCst);
                if !matches!(nowait, Err(TxnError::LockNotAvailable)) {
                    return Err(format!(
                        "B's lock before B is visible: {nowait:?}, visible_ts {}",
                        t.timeline().visible_ts()
                    ));
                }
                // One that waits is granted only once visible_ts is at or above B's ts.
                let got = txn.locks.acquire(
                    txn.session,
                    want,
                    Otherwise::Wait,
                    &mut acquire(None, NEVER),
                    |_| Ok(()),
                );
                let visible = t.timeline().visible_ts();
                match got {
                    Ok(Got::Held(_)) => Ok(visible),
                    other => Err(format!("the waiter: {other:?}")),
                }
            })
        };
        let ts_a = txn
            .commit_as(CommitMode::On)
            .map_err(text)?
            .ok_or("A got no ts")?;
        *t.hook.lock().unwrap() = None;
        let ts_b = H::join(b).map_err(text)??;
        let visible = H::join(c).map_err(text)??;
        if ts_a >= ts_b {
            return Err(format!("A, the lower, got {ts_a} and B {ts_b}"));
        }
        if visible < ts_b {
            return Err(format!(
                "the waiter was granted with visible_ts {visible} below B's {ts_b}"
            ));
        }
        if t.waits.slept(b_slot) == slept {
            return Err("B did not sleep for its visibility".into());
        }
    }
    Ok(())
}

/// `t_release_after_visible`: at PCT under the harness, and 1,000 rounds on real threads.
#[test]
fn t_release_after_visible() {
    run("t_release_after_visible, under the harness", PCT, || {
        // C's wait is timed: under the harness it needs the model clock.
        release_after_visible::<ModelEnv, Shuttle>(1, ModelEnv::new)
    });
    done(in_time(
        "t_release_after_visible, real threads",
        || -> Result<(), TxnError> {
            release_after_visible::<MemEnv, Std>(1000, || Arc::new(MemEnv::new(7)))
                .map_err(said)?;
            Ok(())
        },
    ));
}

/// A sync that is held inside its call serves every commit written before it: four commits come
/// to `Applied` and wait for it; let go, and at most two more syncs are made for the four, all
/// told committed.
#[test]
fn t_syncs_are_shared() {
    done(in_time("t_syncs_are_shared", || -> Result<(), TxnError> {
        let env = Arc::new(disk::<Note>(base()));
        let t = Txns::<Disk, Std>::open(&env, &opts(), 8, 4).unwrap();
        let at_applied = Arc::new(AtomicUsize::new(0));
        {
            let at_applied = Arc::clone(&at_applied);
            *t.hook.lock().unwrap() = Some(Arc::new(move |_, at| {
                if at == At::Applied {
                    at_applied.fetch_add(1, Ordering::SeqCst);
                }
            }));
        }
        // The next `sync_data` is held inside its call until the gate opens.
        let (go, held) = mpsc::channel();
        let go = std::sync::Mutex::new(go);
        env.during(env.next("sync_data", 0), move || {
            held.recv().unwrap();
        });
        let before = env.ops().len();
        let threads: Vec<_> = (0..4)
            .map(|i| {
                let t = Arc::clone(&t);
                std::thread::spawn(move || -> Result<Option<u64>, String> {
                    let mut s = t.session().map_err(text)?;
                    let txn = begin_unlocked(&t, &mut s, 2 + 2 * i).map_err(text)?;
                    txn.commit_as(CommitMode::On).map_err(text)
                })
            })
            .collect();
        // The four come to Applied; none passes its sync while one is held.
        let begun = Instant::now();
        while at_applied.load(Ordering::SeqCst) < 4 {
            if begun.elapsed() > Duration::from_secs(20) {
                return Err(TxnError::Limits("not all four reached Applied"));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        // The held sync's call is logged once it returns: nothing has synced yet.
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            !env.ops()[before..]
                .iter()
                .any(|op| matches!(op, Did::SyncData(..))),
            "a sync returned while one was held"
        );
        go.lock().unwrap().send(()).unwrap();
        for thread in threads {
            let answer = thread.join().unwrap();
            assert!(matches!(answer, Ok(Some(_))), "{answer:?}");
        }
        *t.hook.lock().unwrap() = None;
        let syncs = env.ops()[before..]
            .iter()
            .filter(|op| matches!(op, Did::SyncData(..)))
            .count();
        println!("t_syncs_are_shared: {syncs} syncs in all for four commits, one of them held");
        assert!(
            syncs <= 3,
            "{syncs} syncs for four commits: the held one and two more"
        );
        Ok(())
    }));
}

/// Card B-1c-E's tests, in files of their own: children of this module, for its fixtures and
/// `commit`'s private fields, declared here so that `commit.rs` is not touched. The newest
/// probe; the damaged leaf and the commit path that meets it; the wake-up race and the unique
/// entry.
#[path = "newest_tests.rs"]
mod newest_tests;
#[path = "poison_tests.rs"]
mod poison_tests;
#[path = "stop_tests.rs"]
mod stop_tests;

#[path = "ops_tests.rs"]
mod ops_tests;
