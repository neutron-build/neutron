//! The directed tests of a transaction's operations (card B-1c-C), each with its own store,
//! through public names only: `begin`, `statement`, `get`, `scan`, `write`, `lock`, `commit`.
//! What needs the commit path's hook or `step` itself is in the crate (`src/commit/ops_tests.rs`).
//!
//! Keys: tree 1 and 2, with the empty key, `a` and `a\0` among them. Time stands still in
//! these tests (rule 9): a deadlock search falls due at the first wait, and no `lock_timeout`.
#![allow(clippy::indexing_slicing)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod kit;

use std::ops::{Bound, ControlFlow};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use nucleus_env::MemEnv;
use nucleus_mem::Account;
use nucleus_store::poison::{ENGINE_INVARIANT, Sqlstate};
use nucleus_store::sync::StdPrimitives as Std;
use nucleus_store::wal::writer::CommitMode;
use nucleus_txn::TxnError;
use nucleus_txn::commit::{CommitError, Txns};
use nucleus_txn::ops::{Done, Isolation, Locked, Scan, Write};
use nucleus_txn::row_locks::{Otherwise, RowMode};
use nucleus_txn::wait::Cancel;
use nucleus_txn::write_set::{At, Change, WriteSet};

use kit::{KEYS, V, code};

/// What is not built yet is 0A000 at `begin`, and the session works afterwards. A key of
/// 9,000 bytes: get gives none, writes 54000. A missing tree is `Read` XX001, and the store
/// goes on. A statement of another transaction stops the store.
#[test]
fn t_not_yet() {
    let t = kit::store(8, 4);
    let mut s = t.session().unwrap();
    let mut off = kit::simple(Isolation::ReadCommitted);
    off.mode = CommitMode::Off;
    for how in [kit::simple(Isolation::Serializable), off] {
        let e = kit::refused(t.begin(&mut s, &how), "it was begun");
        assert!(matches!(e, TxnError::NotYet(_)), "{e:?}");
        assert_eq!(e.sqlstate(), "0A000");
    }
    // The session is as it was: it begins and reads.
    let mut x = t
        .begin(&mut s, &kit::simple(Isolation::ReadCommitted))
        .unwrap();
    let mut st = x.statement().unwrap();
    // A key of 9,000 bytes: get gives none, and no write takes it. Each error ends the
    // transaction (K-1), so each kind gets a new one.
    let long = vec![b'k'; 9_000];
    assert_eq!(x.get(&st, 1, &long), Ok(None));
    for w in [
        Write::Insert { value: b"" },
        V,
        Write::Delete { moved: false },
        Write::DeleteEntry,
    ] {
        assert_eq!(code(x.write(&st, 1, &long, w)), "54000", "{w:?}");
        assert_eq!(x.commit().err().map(|c| c.sqlstate()), Some("25P02"));
        x = t
            .begin(&mut s, &kit::simple(Isolation::ReadCommitted))
            .unwrap();
        st = x.statement().unwrap();
    }
    // A missing tree: `Read`, XX001, and the store goes on.
    let e = kit::refused(x.get(&st, 9, b"a"), "a tree that is not there was read");
    assert!(
        matches!(
            &e,
            TxnError::Read {
                class: Sqlstate::DataCorrupted,
                ..
            }
        ),
        "{e:?}"
    );
    assert_eq!(e.sqlstate(), "XX001");
    assert_eq!(
        t.store().pool.poison().class(),
        None,
        "the read marked the store"
    );
    // K-1: the error ended the transaction.
    assert_eq!(x.commit().err().map(|c| c.sqlstate()), Some("25P02"));
    assert!(s.owner().has_ended());
    // The store goes on.
    kit::put1(&t, &mut s, b"a", V);
    // A statement of another transaction stops the store.
    let mut a = t.session().unwrap();
    let mut x = t
        .begin(&mut a, &kit::simple(Isolation::ReadCommitted))
        .unwrap();
    let foreign = x.statement().unwrap();
    x.rollback();
    let mut b = t.session().unwrap();
    let mut y = t
        .begin(&mut b, &kit::simple(Isolation::ReadCommitted))
        .unwrap();
    let e = kit::refused(y.get(&foreign, 1, b"a"), "the foreign statement was taken");
    assert_eq!(e, TxnError::Stopped(ENGINE_INVARIANT));
    assert_eq!(e.sqlstate(), "XX000");
    assert_eq!(t.store().pool.poison().class(), Some(ENGINE_INVARIANT));
    assert_eq!(y.commit().err().map(|c| c.sqlstate()), Some("25P02"));
}

/// A cancel set before each operation, and from inside a scan's callback: 57014, and the
/// transaction is ended (K-1); the session begins anew once the flag is cleared.
#[test]
fn t_cancel() {
    let t = kit::store(8, 4);
    let mut s = t.session().unwrap();
    for key in KEYS {
        kit::put1(&t, &mut s, key, V);
    }
    let ended = |s: &mut nucleus_txn::wait::Session<_, _>, e: TxnError| {
        assert_eq!(e, TxnError::Canceled(Cancel::Request));
        assert_eq!(e.sqlstate(), "57014");
        assert!(s.owner().has_ended(), "the transaction was not ended");
    };
    // Before each operation.
    for op in 0..5 {
        let mut s = t.session().unwrap();
        let canceller = s.canceller();
        let mut x = t
            .begin(&mut s, &kit::simple(Isolation::ReadCommitted))
            .unwrap();
        let st = x.statement().unwrap();
        canceller.cancel(Cancel::Request).unwrap();
        let e = match op {
            0 => kit::refused(x.statement(), "statement did not see the cancel"),
            1 => kit::refused(x.get(&st, 1, b"a"), "get did not see the cancel"),
            2 => x
                .scan(
                    &st,
                    &mut Scan::new(1, Bound::Unbounded, Bound::Unbounded),
                    |_, _| ControlFlow::Continue(()),
                )
                .err()
                .unwrap_or_else(|| panic!("scan did not see the cancel")),
            3 => kit::refused(x.write(&st, 1, b"a", V), "write did not see the cancel"),
            _ => x
                .lock(&st, 1, b"a", RowMode::Update, Otherwise::Wait)
                .err()
                .unwrap_or_else(|| panic!("lock did not see the cancel")),
        };
        assert_eq!(x.commit().err().map(|c| c.sqlstate()), Some("25P02"));
        ended(&mut s, e);
        s.clear_cancelled();
        t.begin(&mut s, &kit::simple(Isolation::ReadCommitted))
            .unwrap()
            .rollback();
    }
    // From inside the callback: the first row is given, and the next step into the store ends
    // the scan (mutant CANCEL-UNSEEN).
    {
        let mut s = t.session().unwrap();
        let canceller = s.canceller();
        let mut x = t
            .begin(&mut s, &kit::simple(Isolation::ReadCommitted))
            .unwrap();
        let st = x.statement().unwrap();
        let mut given = 0;
        let mut scan = Scan::new(1, Bound::Unbounded, Bound::Unbounded);
        let e = x
            .scan(&st, &mut scan, |_, _| {
                given += 1;
                let _ = canceller.cancel(Cancel::Request);
                ControlFlow::Continue(())
            })
            .err()
            .unwrap_or_else(|| panic!("the scan went on past the cancel"));
        assert_eq!(given, 1, "rows given before the cancel was seen");
        assert_eq!(x.commit().err().map(|c| c.sqlstate()), Some("25P02"));
        ended(&mut s, e);
    }
}

/// A second write by one statement is `Revisited`, and no lock is kept beyond the first
/// write's: another transaction still gets what the first lock allows (I-UNDO-ACQUIRE; mutants
/// REVISIT-WRITES, ACQUIRE-LEAK). An outer statement that writes what an inner, later one
/// wrote: 27000 (mutant TRIGGER-UNSEEN). An own delete lets an insert go on.
#[test]
fn t_revisit() {
    let t = kit::store(4, 2);
    let (mut a, mut b) = (t.session().unwrap(), t.session().unwrap());
    kit::put1(&t, &mut a, b"a", V);
    let mut x = kit::begin(&t, &mut a, false);
    let st = x.statement().unwrap();
    assert_eq!(x.write(&st, 1, b"a", V), Ok(Done::Applied));
    // The same statement deletes the row it put: nothing done, and the UPDATE the delete's
    // acquire added is given back.
    assert_eq!(
        x.write(&st, 1, b"a", Write::Delete { moved: false }),
        Ok(Done::Revisited),
        "a second write by one statement"
    );
    let mut y = kit::begin(&t, &mut b, false);
    let s2 = y.statement().unwrap();
    assert_eq!(
        y.lock(&s2, 1, b"a", RowMode::KeyShare, Otherwise::NoWait),
        Ok(Locked::Held),
        "a lock was kept beyond the first write's"
    );
    y.rollback();
    assert_eq!(x.get(&st, 1, b"a"), Ok(Some(b"v".to_vec())));
    // A trigger's statement, with a later number, writes the row; the outer statement's write,
    // after it, is 27000.
    let later = x.statement().unwrap();
    assert_eq!(
        x.write(
            &later,
            1,
            b"a",
            Write::Put {
                value: b"w",
                key_changed: false
            }
        ),
        Ok(Done::Applied)
    );
    assert_eq!(code(x.write(&st, 1, b"a", V)), "27000");
    x.rollback();
    // An own delete lets an insert go on: the transaction's own layer says the row is gone
    // (C-T0 §5.3: the unique check on the own top layer).
    let mut z = kit::begin(&t, &mut a, false);
    let sz = z.statement().unwrap();
    assert_eq!(
        z.write(&sz, 1, b"a", Write::Delete { moved: false }),
        Ok(Done::Applied)
    );
    assert_eq!(
        z.write(&sz, 1, b"a", Write::Insert { value: b"again" }),
        Ok(Done::Applied)
    );
    z.rollback();
}

/// KEY SHARE conflicts only with a version above S that ended the row, moved it or changed
/// its key (K-8), at both levels: a plain update above S lets KEY SHARE through; a key change
/// with a plain update over it does not (40001; 0A000). Mutants KEYSHARE-NEWEST-ONLY,
/// KEYSHARE-AS-SHARE.
#[test]
fn t_key_share() {
    for rr in [true, false] {
        let t = kit::store(4, 2);
        let (mut a, mut b) = (t.session().unwrap(), t.session().unwrap());
        kit::put1(&t, &mut a, b"a", V);
        // A plain update above S.
        let mut x = kit::begin(&t, &mut b, rr);
        let st = x.statement().unwrap();
        kit::put1(&t, &mut a, b"a", V);
        assert_eq!(
            x.lock(&st, 1, b"a", RowMode::KeyShare, Otherwise::Wait),
            Ok(Locked::Held),
            "RR {rr}: a plain update was refused"
        );
        x.rollback();
        // A key change, then a plain update over it: both above S.
        let mut x = kit::begin(&t, &mut b, rr);
        let st = x.statement().unwrap();
        kit::put1(
            &t,
            &mut a,
            b"a",
            Write::Put {
                value: b"w",
                key_changed: true,
            },
        );
        kit::put1(&t, &mut a, b"a", V);
        assert_eq!(
            code(x.lock(&st, 1, b"a", RowMode::KeyShare, Otherwise::Wait)),
            if rr { "40001" } else { "0A000" },
            "RR {rr}: a key change under a plain update"
        );
        x.rollback();
        // A delete above S: the tombstone is seen too.
        let mut x = kit::begin(&t, &mut b, rr);
        let st = x.statement().unwrap();
        kit::put1(&t, &mut a, b"b", Write::Delete { moved: false });
        assert_eq!(
            code(x.lock(&st, 1, b"b", RowMode::KeyShare, Otherwise::Wait)),
            if rr { "40001" } else { "0A000" },
            "RR {rr}: a tombstone"
        );
    }
}

/// An error ends the transaction (K-1; mutants ERROR-GOES-ON, ENDING-KEEPS-WRITES): after a
/// 23505 another session gets the locks with NOWAIT; get, scan, statement, write and lock say
/// 25P02; commit is `Aborted(25P02)`; `visible_ts` stands still; both accounts are at 0; the
/// session begins anew.
#[test]
fn t_error_ends_it() {
    let t = kit::store(4, 2);
    let (ws, lm) = (kit::account(), kit::account());
    let (mut a, mut b) = (t.session().unwrap(), t.session().unwrap());
    let mut x = t
        .begin(&mut a, &kit::how_on(Isolation::ReadCommitted, &ws, &lm))
        .unwrap();
    let st = x.statement().unwrap();
    assert_eq!(
        x.write(&st, 1, b"a", Write::Insert { value: b"1" }),
        Ok(Done::Applied)
    );
    assert_eq!(
        code(x.write(&st, 1, b"a", Write::Insert { value: b"2" })),
        "23505"
    );
    // The locks are gone: B gets UPDATE with NOWAIT.
    let mut y = t
        .begin(&mut b, &kit::simple(Isolation::ReadCommitted))
        .unwrap();
    let s2 = y.statement().unwrap();
    assert_eq!(
        y.lock(&s2, 1, b"a", RowMode::Update, Otherwise::NoWait),
        Ok(Locked::Held),
        "the locks stayed after the error"
    );
    y.rollback();
    // The write set is empty while the transaction still stands: `ws_mem` holds what an empty
    // write set's key log holds, no more. The reference is the same write, rolled back.
    let reference = kit::account();
    let set_account = Arc::clone(&reference) as Arc<dyn Account>;
    let mut set = WriteSet::new(kit::limits(), &set_account).unwrap();
    set.change(
        1,
        b"a",
        At::command(st.seq()),
        Change::Write {
            value: b"1",
            key_changed: false,
        },
    )
    .unwrap();
    set.rollback_to(1);
    assert_eq!(
        ws.used(),
        reference.used(),
        "the write set was not rolled back"
    );
    // Every operation says 25P02.
    assert_eq!(code(x.get(&st, 1, b"a")), "25P02");
    assert_eq!(
        code(x.scan(
            &st,
            &mut Scan::new(1, Bound::Unbounded, Bound::Unbounded),
            |_, _| { ControlFlow::Continue(()) }
        )),
        "25P02"
    );
    assert_eq!(code(x.statement()), "25P02");
    assert_eq!(code(x.write(&st, 1, b"a", V)), "25P02");
    assert_eq!(
        code(x.lock(&st, 1, b"a", RowMode::Share, Otherwise::Wait)),
        "25P02"
    );
    let visible = t.timeline().visible_ts();
    let e = x.commit().unwrap_err();
    assert!(matches!(e, CommitError::Aborted(TxnError::Failed)), "{e:?}");
    assert_eq!(e.sqlstate(), "25P02");
    assert_eq!(t.timeline().visible_ts(), visible);
    assert_eq!(
        (ws.used(), lm.used()),
        (0, 0),
        "a charge outlived the transaction"
    );
    // The session begins anew.
    kit::put1(&t, &mut a, b"b", V);
    assert_eq!(t.timeline().visible_ts(), visible + 1);
}

/// What [`inserter`] gives: the channel the thread tells through, and the thread.
type Inserter = (
    mpsc::Receiver<Result<(), &'static str>>,
    std::thread::JoinHandle<Result<Done, TxnError>>,
);

/// Another session inserts `key` with `value`, on its own thread, and tells what its write said.
fn inserter(t: &Arc<Txns<MemEnv, Std>>, key: &'static [u8], value: &'static [u8]) -> Inserter {
    let (tx, rx) = mpsc::channel();
    let t = Arc::clone(t);
    let joined = std::thread::spawn(move || {
        let mut own = t.session().unwrap();
        let mut y = kit::begin(&t, &mut own, false);
        let s = y.statement().unwrap();
        let wrote = y.write(&s, 1, key, Write::Insert { value });
        let _ = tx.send(wrote.as_ref().map(|_| ()).map_err(|e| e.sqlstate()));
        wrote
    });
    (rx, joined)
}

/// B inserts over a live row that A holds locked only: 23505 at once, without a wait (K-6;
/// mutant BUSY-WAITS). A row that A has deleted: B waits, and succeeds after the commit, 23505
/// after a rollback (mutant NO-DATA-FLAG: the wait is not made).
#[test]
fn t_insert_meets() {
    let t = kit::store(4, 2);
    let mut a = t.session().unwrap();
    kit::put1(&t, &mut a, b"a", V);
    // The row is live and only locked.
    let mut x = kit::begin(&t, &mut a, false);
    let st = x.statement().unwrap();
    assert_eq!(
        x.lock(&st, 1, b"a", RowMode::Share, Otherwise::Wait),
        Ok(Locked::Held)
    );
    let (rx, joined) = inserter(&t, b"a", b"2");
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(5))
            .expect("B waited for a lock-only holder"),
        Err("23505")
    );
    assert_eq!(joined.join().unwrap().map(|_| ()), Err(TxnError::Duplicate));
    // Its holder has deleted it: B waits, and succeeds after the commit.
    assert_eq!(
        x.write(&st, 1, b"a", Write::Delete { moved: false }),
        Ok(Done::Applied)
    );
    let (rx, joined) = inserter(&t, b"a", b"3");
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "the insert did not wait for the delete"
    );
    x.commit().unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), Ok(()));
    assert_eq!(joined.join().unwrap(), Ok(Done::Applied));
    // 23505 after a rollback: the row is live again first, then its holder deletes it and
    // rolls back, so the insert that waited finds it live.
    kit::put1(&t, &mut a, b"a", V);
    let mut x = kit::begin(&t, &mut a, false);
    let st = x.statement().unwrap();
    assert_eq!(
        x.write(&st, 1, b"a", Write::Delete { moved: false }),
        Ok(Done::Applied)
    );
    let (rx, joined) = inserter(&t, b"a", b"4");
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "the insert did not wait"
    );
    x.rollback();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        Err("23505")
    );
    assert_eq!(joined.join().unwrap().map(|_| ()), Err(TxnError::Duplicate));
    // A row that is not there, locked only: B waits for the holder, and succeeds after its
    // rollback. The early 23505 needs a live row.
    let mut x = kit::begin(&t, &mut a, false);
    let st = x.statement().unwrap();
    assert_eq!(
        x.lock(&st, 1, b"b", RowMode::Share, Otherwise::Wait),
        Ok(Locked::Held)
    );
    let (rx, joined) = inserter(&t, b"b", b"5");
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "the insert did not wait for the lock"
    );
    x.rollback();
    assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), Ok(()));
    assert_eq!(joined.join().unwrap(), Ok(Done::Applied));
}

/// A commit whose sync fails is `Unknown`, 58030, and says the transaction may have committed
/// (C-T0 §3.4; the one rule; mutant UNKNOWN-AS-ABORTED); the next `begin` is refused with
/// 58030.
#[test]
fn t_unknown_is_said() {
    let (env, t) = kit::open(kit::base()).unwrap();
    let mut a = t.session().unwrap();
    let mut x = kit::begin(&t, &mut a, false);
    let st = x.statement().unwrap();
    assert_eq!(x.write(&st, 1, b"a", V), Ok(Done::Applied));
    // The next sync of the WAL's data fails.
    env.fail_next("sync_data", 0);
    let e = x.commit().unwrap_err();
    assert!(matches!(e, CommitError::Unknown(_)), "{e:?}");
    assert_eq!(e.sqlstate(), "58030");
    assert!(e.to_string().contains("may have committed"), "{e}");
    assert_eq!(
        code(t.begin(&mut a, &kit::simple(Isolation::ReadCommitted))),
        "58030"
    );
}
