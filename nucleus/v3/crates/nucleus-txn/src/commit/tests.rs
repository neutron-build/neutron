//! The tests of the commit path (card B-1c-B). They are in the crate since they read its
//! state and set its hook.
//!
//! A commit of these tests has three rows in two trees: a key that every commit writes, an own
//! key, and one that odd commits delete. One value has 700 bytes, which goes to an overflow
//! chain and makes the record longer than a sector. The model of every judge is a plain map in
//! the test: it calls nothing of `commit`.
#![allow(clippy::indexing_slicing)]

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use super::{At, CommitError, Txn, Txns};
use crate::TxnError;
use crate::row_locks::{Got, Otherwise, RowMode, Taken, Want};
use crate::wait::Cancel;
use crate::wait::Session;
use crate::wait::tests::{NEVER, acquire, in_time, text};
use crate::write_set::{At as Write, Change, Limits};
use nucleus_env::{Env, MemEnv};
use nucleus_mem::{Account, Capped, Refused};
use nucleus_store::btree::{LiveTree, Rooted, TreeKind};
use nucleus_store::ckpt::{CreateOptions, create};
use nucleus_store::entry::{Tag, decode_value};
use nucleus_store::poison::{ENGINE_INVARIANT, Sqlstate};
use nucleus_store::recover::open::OpenOptions;
use nucleus_store::sync::{Primitives, StdPrimitives};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId, max_record_len};

/// The least segment that `create` takes, and the least buffer for it: one record of the
/// largest size and its hop.
const SEG: u32 = 8 << 20;

fn opts() -> OpenOptions {
    OpenOptions {
        frames: 128,
        callers: 4,
        recovery_bytes: 8 << 20,
        table_bytes: 1 << 20,
        wal_buffer: u64::from(SEG / 4 + 57),
    }
}

/// What a small transaction of these tests may hold.
fn limits() -> Limits {
    Limits {
        page_size: 4096,
        rows: 1000,
        bytes: 1 << 20,
        record: max_record_len(u64::from(SEG)),
    }
}

/// More `ws_mem` and `lock_mem` than any test here needs, unless a test wants a cap.
fn mem() -> Arc<dyn Account> {
    Capped::new(1 << 24, None)
}

type Std = StdPrimitives;

/// A store with two relation trees, 1 and 2: made by a commit at the first ts and put into
/// the image by a checkpoint. What every test begins from. The transaction of that commit is
/// `n` 1000, which no test's transaction reaches.
fn two_trees<E, P>(env: &Arc<E>, sessions: u32, places: u32) -> Result<Arc<Txns<E, P>>, String>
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

/// What commit `k` writes: a key that every commit writes (tree 1, `a`), an own key (tree 1,
/// `b`, `k`), and one that odd commits delete (tree 2, `c`).
fn rows(k: u64) -> Vec<(u64, Vec<u8>, Option<Vec<u8>>)> {
    vec![
        (1, b"a".to_vec(), Some(vec![k as u8; 30])),
        (1, vec![b'b', k as u8], Some(vec![k as u8; 700])),
        (
            2,
            b"c".to_vec(),
            if k.is_multiple_of(2) {
                Some(vec![k as u8; 9])
            } else {
                None
            },
        ),
    ]
}

/// The change of one row of [`rows`].
fn change(value: &Option<Vec<u8>>) -> Change<'_> {
    match value {
        Some(value) => Change::Write {
            value,
            key_changed: false,
        },
        None => Change::Delete { moved: false },
    }
}

/// The transaction takes `mode` on `key` of `tree`, as an operation that writes it would, so
/// that `set_data` may follow. NOWAIT: the test fails if it is not held.
fn lock<E, P>(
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
fn put<E, P>(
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
    let mut txn = t.begin(session, limits(), &mem(), &mem())?;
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
            let it = if e.holds_chain() {
                (Tag::Chain as u8, live.read_chain(&value).map_err(text)?)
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
        let mut txn = t.begin(&mut a, limits(), &mem(), &mem())?;
        let taken = lock(&mut txn, 1, b"k", RowMode::Update)?;
        drop(taken);
        assert_eq!(txn.writes.rows(), 0);
        // B waits for A's lock.
        let (to, from) = mpsc::channel();
        let waiter = {
            let (t, to) = (Arc::clone(&t), to.clone());
            std::thread::spawn(move || {
                let mut b = t.session().unwrap();
                let mut txn = t.begin(&mut b, limits(), &mem(), &mem()).unwrap();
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
        assert_eq!(txn.commit(CommitMode::On), Ok(None));
        assert!(owner.has_ended());
        assert!(owner.commit_ts().is_none());
        assert_eq!(wal.writer().position().unwrap(), before);
        assert!(waiter.join().unwrap(), "B was not granted A's lock");
        // Nothing at all.
        let mut c = t.session()?;
        let txn = t.begin(&mut c, limits(), &mem(), &mem())?;
        assert_eq!(txn.commit(CommitMode::Off), Ok(None));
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
/// not moved, and a panic in phase `Open` marks nothing.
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
                    limits(),
                    &(Arc::clone(&ws) as Arc<dyn Account>),
                    &(Arc::clone(&lm) as Arc<dyn Account>),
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
                    limits(),
                    &(Arc::clone(&ws) as Arc<dyn Account>),
                    &(Arc::clone(&lm) as Arc<dyn Account>),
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
                    limits(),
                    &(ws2 as Arc<dyn Account>),
                    &(lm2 as Arc<dyn Account>),
                )?;
                put(&mut txn, 1, b"k", change(&rows(2)[0].2))?;
                panic!("the test's own, in phase Open");
                #[allow(unreachable_code)]
                Ok::<_, TxnError>(())
            }));
            assert!(panic.is_err());
            clean(&ws, &lm);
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
                let answer = txn.commit(CommitMode::On);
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
                assert_eq!(txn.commit(CommitMode::On), Ok(Some(2)));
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
                let mut txn = t.begin(&mut s, roomy, &mem(), &mem())?;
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
                let answer = txn.commit(CommitMode::On);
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
                assert_eq!(txn.commit(CommitMode::On), Ok(Some(2)));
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
                let mut txn = t.begin(&mut s, limits(), &ws, &mem())?;
                write_rows(&mut txn, 2)?;
                // The write set's own charge stands, and it is this account's: at least what the
                // set counts, which leaves the key log's spare room out.
                assert!(txn.writes.bytes() > 0);
                assert!(tight.used.load(Ordering::SeqCst) >= txn.writes.bytes());
                // The account refuses from now on: the ops' Vec's charge, and nothing before it.
                tight.refuse.store(true, Ordering::SeqCst);
                let answer = txn.commit(CommitMode::On);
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
                assert_eq!(txn.commit(CommitMode::On), Ok(Some(2)));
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
                    t.begin(&mut none, limits(), &mem(), &mem())?,
                    t.begin(&mut next, limits(), &mem(), &mem())?,
                );
                // A key of its own: `with` holds the keys of commit 2.
                put(&mut again, 1, b"again", change(&rows(2)[0].2))?;
                t.store().pool.poison().mark(Sqlstate::IoError);
                t.store().pool.broadcast();
                let stopped = Err(CommitError::Aborted(TxnError::Stopped(Sqlstate::IoError)));
                assert_eq!(with.commit(CommitMode::On), stopped);
                assert_eq!(stopped.as_ref().err().unwrap().sqlstate(), "58030");
                assert_eq!(nothing.commit(CommitMode::Off), stopped);
                assert_eq!(again.commit(CommitMode::On), stopped);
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
                let answer = txn.commit(CommitMode::On);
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
                let answer = txn.commit(CommitMode::On);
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
                    t.begin(&mut c, limits(), &mem(), &mem())?,
                    t.begin(&mut d, limits(), &mem(), &mem())?,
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
                        let mut txn = t.begin(&mut w, limits(), &mem(), &mem()).unwrap();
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
                    txn.commit(CommitMode::On)
                }));
                *t.hook.lock().unwrap() = None;
                assert!(answer.is_err(), "{place:?}: the hook did not panic");
                let (ended, marked) = seen.lock().unwrap().unwrap();
                drop(filler);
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
                        assert_eq!(b_txn.commit(CommitMode::On), Ok(Some(2)), "{place:?}");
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
                            next.commit(CommitMode::On),
                            Err(CommitError::Aborted(TxnError::Stopped(ENGINE_INVARIANT)))
                        ),
                        "{place:?}: a commit in the stopped store"
                    );
                    drop(taker);
                }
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
