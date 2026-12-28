//! The directed tests of a transaction's operations (card B-1c-C), each with its own store,
//! through public names only: `begin`, `statement`, `get`, `scan`, `write`, `lock`, `commit`.
//! What needs the commit path's hook or `step` itself is in the crate (`src/commit/ops_tests.rs`).
//!
//! Keys: tree 1 and 2, with the empty key, `a` and `a\0` among them. Time stands still in
//! these tests (rule 9): a deadlock search falls due at the first wait, and no `lock_timeout`.
#![allow(clippy::indexing_slicing)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod kit;

use nucleus_store::poison::{ENGINE_INVARIANT, Sqlstate};
use nucleus_store::wal::writer::CommitMode;
use nucleus_txn::TxnError;
use nucleus_txn::ops::{Isolation, Scan};
use nucleus_txn::wait::Cancel;
use std::ops::{Bound, ControlFlow};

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
    let st = x.statement().unwrap();
    // A key of 9,000 bytes: get gives none.
    let long = vec![b'k'; 9_000];
    assert_eq!(x.get(&st, 1, &long), Ok(None));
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
    let mut x = t
        .begin(&mut s, &kit::simple(Isolation::ReadCommitted))
        .unwrap();
    let st = x.statement().unwrap();
    assert_eq!(x.get(&st, 1, b"a"), Ok(None));
    assert_eq!(x.commit(), Ok(None));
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

/// A cancel set before each operation: 57014, and the transaction is ended (K-1); the
/// session begins anew once the flag is cleared.
#[test]
fn t_cancel() {
    let t = kit::store(8, 4);
    for op in 0..3 {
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
            _ => x
                .scan(
                    &st,
                    &mut Scan::new(1, Bound::Unbounded, Bound::Unbounded),
                    |_, _| ControlFlow::Continue(()),
                )
                .err()
                .unwrap_or_else(|| panic!("scan did not see the cancel")),
        };
        assert_eq!(e, TxnError::Canceled(Cancel::Request));
        assert_eq!(e.sqlstate(), "57014");
        assert_eq!(x.commit().err().map(|c| c.sqlstate()), Some("25P02"));
        assert!(s.owner().has_ended(), "the transaction was not ended");
        s.clear_cancelled();
        t.begin(&mut s, &kit::simple(Isolation::ReadCommitted))
            .unwrap()
            .rollback();
    }
}
