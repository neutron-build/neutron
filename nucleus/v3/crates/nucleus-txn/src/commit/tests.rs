//! The tests of the commit path (card B-1c-B). They are in the crate since they read its
//! state and set its hook.
//!
//! A commit of these tests has three rows in two trees: a key that every commit writes, an own
//! key, and one that odd commits delete. One value has 700 bytes, which goes to an overflow
//! chain and makes the record longer than a sector. The model of every judge is a plain map in
//! the test: it calls nothing of `commit`.
#![allow(clippy::indexing_slicing)]

use std::sync::{Arc, mpsc};
use std::time::Duration;

use super::{Txn, Txns};
use crate::TxnError;
use crate::row_locks::{Got, Otherwise, RowMode, Taken, Want};
use crate::wait::tests::{NEVER, acquire, in_time, text};
use crate::write_set::{At as Write, Change, Limits};
use nucleus_env::{Env, MemEnv};
use nucleus_mem::{Account, Capped};
use nucleus_store::btree::TreeKind;
use nucleus_store::ckpt::{CreateOptions, create};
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
