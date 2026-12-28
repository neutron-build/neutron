//! The tests of card B-1b-A: the four modes and their conflicts, what each change asks for, and,
//! as the card's steps add them, the table, the acquire with its waits and ways out, the undo,
//! the rollback to a savepoint, the purge, and the plain model of all of it. They share the
//! harness helpers of `wait`'s tests.
#![allow(clippy::indexing_slicing)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_mem::{Account, Capped};
use nucleus_store::buf::{Pool, PoolConfig};
use nucleus_store::poison::ENGINE_INVARIANT;
use nucleus_store::sync::{Primitives, StdPrimitives};
use nucleus_store_testkit::clock::ModelEnv;
use nucleus_store_testkit::{Bounds, EXHAUSTIVE, Harness, Shuttle, census};
use proptest::prelude::*;
use proptest::test_runner::{Config as ProptestConfig, RngSeed, TestRunner};

use super::{
    Entry, Got, Holders, Holds, Otherwise, PURGE, Purge, RowLocks, TREE, Taken, TxnLocks, Want,
};
use crate::Seq;
use crate::TxnError;
use crate::row_locks::RowMode;
use crate::wait::tests::{
    EVERY, Fewer, NEVER, NOW, PCT, Said, acquire, expect, in_time, ms, run, sessions, step, text,
    waits,
};
use crate::wait::{Blocker, Cancel, Owner, Session, Waits};
use crate::write_set::{Change, Exclusive};

const KS: RowMode = RowMode::KeyShare;
const S: RowMode = RowMode::Share;
const NKU: RowMode = RowMode::NoKeyUpdate;
const U: RowMode = RowMode::Update;

/// The four, weakest first.
const MODES: [RowMode; 4] = [KS, S, NKU, U];

/// C-T0 §6.1's table of conflicts, as the pairs (requested, held) that conflict. KEY SHARE
/// conflicts with UPDATE only; SHARE with NO KEY UPDATE and UPDATE; NO KEY UPDATE with SHARE, NO
/// KEY UPDATE and UPDATE; UPDATE with all (mutant KEYSHARE-VS-NOKEY: an FK check would block a
/// parent's non-key update).
const CONFLICTS: [(RowMode, RowMode); 10] = [
    (KS, U),
    (S, NKU),
    (S, U),
    (NKU, S),
    (NKU, NKU),
    (NKU, U),
    (U, KS),
    (U, S),
    (U, NKU),
    (U, U),
];

fn conflicts(asked: RowMode, held: RowMode) -> bool {
    asked.against() & (held as u8) != 0
}

/// The changes of the write set, each with the mode it asks for (C-T0 §6.1).
const CHANGES: [(&str, Change<'static>, RowMode); 6] = [
    (
        "a write that changes no key column",
        Change::Write {
            value: b"v",
            key_changed: false,
        },
        NKU,
    ),
    (
        "a write that changes a key column",
        Change::Write {
            value: b"v",
            key_changed: true,
        },
        U,
    ),
    ("a delete", Change::Delete { moved: false }, U),
    (
        "an update that moves the row",
        Change::Delete { moved: true },
        U,
    ),
    (
        "FOR NO KEY UPDATE",
        Change::Lock(Exclusive::NoKeyUpdate),
        NKU,
    ),
    ("FOR UPDATE", Change::Lock(Exclusive::Update), U),
];

/// The conflicts of the four row modes are PostgreSQL's, over the 16 pairs, and symmetric
/// (C-T0 §6.1 "Row-lock modes").
#[test]
fn the_four_row_modes_conflict_as_postgresql_s() {
    for asked in MODES {
        let mut want = 0;
        for held in MODES {
            if CONFLICTS.contains(&(asked, held)) {
                want |= held as u8;
            }
        }
        assert_eq!(asked.against(), want, "{asked:?}");
    }
    for asked in MODES {
        for held in MODES {
            assert_eq!(
                conflicts(asked, held),
                CONFLICTS.contains(&(asked, held)),
                "{asked:?} against {held:?}"
            );
            assert_eq!(
                conflicts(asked, held),
                conflicts(held, asked),
                "{asked:?} and {held:?}"
            );
        }
    }
    // Weakest first, and a mode's number is its bit.
    assert!(KS < S && S < NKU && NKU < U);
    assert_eq!(
        MODES.map(|mode| mode as u8),
        [1, 2, 4, 8],
        "a mode's number is its bit"
    );
    // The masks the card names.
    assert_eq!(
        [KS.against(), S.against(), NKU.against(), U.against()],
        [8, 12, 14, 15]
    );
}

/// Each change asks for the mode C-T0 §6.1 names, and that mode against each held mode is the
/// table's answer (mutant KEY-UPDATE-AS-NOKEY: a key-changing UPDATE that requests NO KEY
/// UPDATE passes a held KEY SHARE).
#[test]
fn each_change_asks_for_its_mode() {
    for (what, change, mode) in CHANGES {
        assert_eq!(RowMode::of(&change), mode, "{what}");
        for held in MODES {
            assert_eq!(
                conflicts(RowMode::of(&change), held),
                CONFLICTS.contains(&(mode, held)),
                "{what} against {held:?}"
            );
        }
    }
    assert_eq!(RowMode::from(Exclusive::NoKeyUpdate), NKU);
    assert_eq!(RowMode::from(Exclusive::Update), U);
}

/// `run`, with the time the search took, for the card's "a form under 2 s goes into the suite".
fn timed(name: &str, bounds: Bounds, body: impl Fn() -> Said + Send + Sync + 'static) {
    let begun = Instant::now();
    run(name, bounds, body);
    println!("{name}: {:?} on this host", begun.elapsed());
}

/// More `lock_mem` than any test here needs.
const BIG: usize = 1 << 22;

/// A store for a test: its pool (for the poison), its waits, `N` sessions each in a transaction,
/// and the table.
type Store<E, P, const N: usize> = (
    Arc<Pool<<E as Env>::File, P>>,
    Arc<Waits<E, P>>,
    [Session<E, P>; N],
    Arc<RowLocks<E, P>>,
);

/// A store for a test, as `wait`'s tests build theirs, with the pool kept.
fn rig<E: Env, P: Primitives, const N: usize>(env: Arc<E>, places: u32) -> Store<E, P, N> {
    let file = Arc::new(env.open("pages", OpenMode::CreateNew).unwrap());
    let config = PoolConfig {
        frames: 34,
        page_size: 4096,
        callers: 1,
    };
    let pool = Arc::new(Pool::new_with(file, config).unwrap());
    let waits = Waits::new(Arc::clone(&env), Arc::clone(&pool), N as u32, places).unwrap();
    let sessions = sessions(&waits);
    let table = RowLocks::new(Arc::clone(&waits));
    (pool, waits, sessions, table)
}

/// One transaction of a test: its session, its locks and its `lock_mem`.
struct Txn<E: Env, P: Primitives> {
    session: Session<E, P>,
    locks: TxnLocks<E, P>,
    memory: Arc<Capped>,
}

impl<E: Env, P: Primitives> Txn<E, P> {
    /// The session's transaction, which has begun, with `cap` bytes of `lock_mem`.
    fn new(session: Session<E, P>, table: &Arc<RowLocks<E, P>>, cap: usize) -> Self {
        let memory = Capped::new(cap, None);
        let locks = TxnLocks::new(
            table,
            session.owner(),
            &(Arc::clone(&memory) as Arc<dyn Account>),
        );
        Txn {
            session,
            locks,
            memory,
        }
    }

    /// The session's next transaction, with a fresh account. The one before has ended.
    fn begin(&mut self, table: &Arc<RowLocks<E, P>>, cap: usize) -> Result<(), TxnError> {
        self.session.begin()?;
        let memory = Capped::new(cap, None);
        self.locks = TxnLocks::new(
            table,
            self.session.owner(),
            &(Arc::clone(&memory) as Arc<dyn Account>),
        );
        self.memory = memory;
        Ok(())
    }

    /// What the transaction asks of `key`.
    fn want<'a>(&self, tree: u64, key: &'a [u8], mode: RowMode, seq: Seq) -> Want<'a> {
        Want {
            tree,
            key,
            mode,
            seq,
            writes: false,
        }
    }

    /// Take the lock with NOWAIT. The test fails if it is not held.
    fn take(&mut self, tree: u64, key: &[u8], mode: RowMode, seq: Seq) -> Taken {
        let want = self.want(tree, key, mode, seq);
        let got = self.locks.acquire(
            &mut self.session,
            want,
            Otherwise::NoWait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        match got {
            Ok(Got::Held(taken)) => taken,
            other => panic!("{mode:?} of {key:?} was not granted: {other:?}"),
        }
    }

    /// Take the lock for a write, so `set_data` may follow. The test fails if it is not held.
    fn take_writing(&mut self, tree: u64, key: &[u8], mode: RowMode, seq: Seq) -> Taken {
        let mut want = self.want(tree, key, mode, seq);
        want.writes = true;
        let got = self.locks.acquire(
            &mut self.session,
            want,
            Otherwise::NoWait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        match got {
            Ok(Got::Held(taken)) => taken,
            other => panic!("{mode:?} of {key:?} was not granted: {other:?}"),
        }
    }

    /// Ask with NOWAIT: whether the row was locked.
    fn refused(&mut self, tree: u64, key: &[u8], mode: RowMode, seq: Seq) -> bool {
        let want = self.want(tree, key, mode, seq);
        matches!(
            self.locks.acquire(
                &mut self.session,
                want,
                Otherwise::NoWait,
                &mut acquire(None, NEVER),
                |_| Ok(())
            ),
            Err(TxnError::LockNotAvailable)
        )
    }

    /// The transaction ends.
    fn end(&mut self) {
        self.session.end().unwrap();
    }

    /// The transaction begins again with `cap` bytes of `lock_mem`: for a cap computed from
    /// what the lists and the entries cost.
    fn recap(&mut self, table: &Arc<RowLocks<E, P>>, cap: usize) {
        self.session.end().unwrap();
        self.locks.purge().unwrap();
        self.begin(table, cap).unwrap();
    }

    /// The transaction has ended: its entries are purged, and nothing is charged but for the
    /// lists' buffers, which go with the locks.
    fn purge(&mut self) {
        self.locks.purge().unwrap();
        assert_eq!(self.locks.account(), 0);
    }

    /// End and purge, then the session's next transaction.
    fn next(&mut self, table: &Arc<RowLocks<E, P>>) -> Result<(), TxnError> {
        self.end();
        self.purge();
        self.begin(table, BIG)
    }
}

/// What `owner` holds on `key` of `tree`, as a bit for each mode.
fn held_of<E: Env, P: Primitives>(
    table: &RowLocks<E, P>,
    tree: u64,
    key: &[u8],
    owner: &Arc<Owner<P>>,
) -> Option<u8> {
    table.held(tree, key, owner).map(|holds| holds.modes())
}

/// Whether `owner` has data on `key` of `tree`, if it holds it.
fn data_of<E: Env, P: Primitives>(
    table: &RowLocks<E, P>,
    tree: u64,
    key: &[u8],
    owner: &Arc<Owner<P>>,
) -> Option<bool> {
    table.held(tree, key, owner).map(|holds| holds.has_data())
}

/// An owner as the plain table names it.
fn who<P: Primitives>(owner: &Arc<Owner<P>>) -> usize {
    Arc::as_ptr(owner) as usize
}

/// The 16 pairs through the table, two transactions with NOWAIT: 55P03, and `busy(false)`, iff
/// C-T0 §6.1's table, written out here, says so; each change's mode against each held mode; a
/// mode taken again is granted; and after each pair's end and purge no key and no tree is left
/// (mutants KEYSHARE-VS-NOKEY, KEY-UPDATE-AS-NOKEY). The oracle is the table as it is written
/// out, not the code's own `against`: a test that asked the code would move with a mutant.
#[test]
fn t_lock_modes_rows() {
    in_time("t_lock_modes_rows", || -> Result<(), TxnError> {
        let (_pool, _waits, [a, b], table) =
            rig::<MemEnv, StdPrimitives, 2>(Arc::new(MemEnv::new(7)), 1);
        let (mut a, mut b) = (Txn::new(a, &table, BIG), Txn::new(b, &table, BIG));
        // Each mode, and each change's mode as the code reads it, asked against each held mode:
        // (what is asked, the mode C-T0 §6.1 says it is).
        let mut asked_all: Vec<(RowMode, RowMode)> = MODES.iter().map(|m| (*m, *m)).collect();
        asked_all.extend(
            CHANGES
                .iter()
                .map(|(_, change, mode)| (RowMode::of(change), *mode)),
        );
        let mut n = 0;
        for held in MODES {
            for (asked, mode) in asked_all.iter().copied() {
                n += 1;
                let name = format!("k{n}");
                let key = name.as_bytes();
                a.take(1, key, held, 1);
                // Each begin makes a new owner, so they are taken anew for each pair.
                let owner_of_a = Arc::clone(a.session.owner());
                let owner_of_b = Arc::clone(b.session.owner());
                assert_eq!(held_of(&table, 1, key, &owner_of_a), Some(held as u8));
                // B asks with NOWAIT: busy runs first, with the flag an entry without data gives.
                let mut seen = Vec::new();
                let want = b.want(1, key, asked, 1);
                let got = b.locks.acquire(
                    &mut b.session,
                    want,
                    Otherwise::NoWait,
                    &mut acquire(None, NEVER),
                    |data| {
                        seen.push(data);
                        Ok(())
                    },
                );
                // The table as it is written out says whether the pair conflicts.
                if CONFLICTS.contains(&(mode, held)) {
                    assert_eq!(
                        got.err(),
                        Some(TxnError::LockNotAvailable),
                        "{asked:?} ({mode:?}) against {held:?}"
                    );
                    assert_eq!(seen, [false], "{asked:?} against {held:?}");
                    assert_eq!(held_of(&table, 1, key, &owner_of_b), None);
                    // B used the tree for its look, so it keeps the tree in its list until it ends.
                    b.next(&table)?;
                } else {
                    assert!(
                        matches!(got, Ok(Got::Held(_))),
                        "{asked:?} ({mode:?}) against {held:?}: {got:?}"
                    );
                    assert!(seen.is_empty(), "{asked:?} against {held:?}");
                    assert_eq!(held_of(&table, 1, key, &owner_of_b), Some(asked as u8));
                    b.next(&table)?;
                }
                // A mode taken again is granted, whatever another held beside it.
                a.take(1, key, held, 2);
                a.take(1, key, held, 3);
                assert_eq!(held_of(&table, 1, key, &owner_of_a), Some(held as u8));
                a.next(&table)?;
                // Nothing is left of the pair.
                assert!(
                    table.plain().is_empty(),
                    "{asked:?} against {held:?}: {:?}",
                    table.plain()
                );
                assert!(
                    table.directory().is_empty(),
                    "{asked:?} against {held:?}: {:?}",
                    table.directory()
                );
            }
        }
        Ok(())
    })
    .unwrap();
}

/// The two shapes of `t_trees_come_and_go`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// (a) A purge beside an acquire in the same tree.
    PurgeBesideTake,
    /// (b) Two transactions with two trees each purge together.
    TwoPurgeTogether,
}

/// (a) One purges its last key of a tree while another takes a key there: a third finds that
/// key held, and after all have purged no key and no tree is left (mutant TREE-LOST: the tree is
/// removed from the directory without the count, so the taker's key is lost with it). (b) Two
/// transactions, two trees each, purge together: no tree is left (mutant LIST-DROPPED-LAST: the
/// list of trees is emptied after the loop, so each purge counts the other's `Arc`, and the
/// trees stay for ever). With one tree each (b) reaches nothing: the search switches threads
/// only at the mutexes and atomics of `Primitives`, and `Arc`'s count is none.
fn trees_come_and_go<P: Primitives>(shape: Shape) -> Said {
    let env = ModelEnv::new();
    match shape {
        Shape::PurgeBesideTake => {
            let (_pool, _waits, [h, a, c], table) = rig::<ModelEnv, P, 3>(Arc::clone(&env), 2);
            // H holds k1 of tree 7, and has ended.
            let mut h = Txn::new(h, &table, BIG);
            h.take(7, b"k1", U, 1);
            h.end();
            let mut a = Txn::new(a, &table, BIG);
            // Its purge runs beside A's acquire of k2 there.
            let want = a.want(7, b"k2", U, 1);
            let mut h_locks = h.locks;
            let purger = Shuttle::spawn(move || h_locks.purge());
            let taker = Shuttle::spawn(move || {
                let got = a.locks.acquire(
                    &mut a.session,
                    want,
                    Otherwise::NoWait,
                    &mut acquire(None, NEVER),
                    |_| Ok(()),
                );
                got.map(|_| a)
            });
            expect("the purge", Shuttle::join(purger)?, Ok(()))?;
            let mut a = Shuttle::join(taker)?.map_err(text)?;
            // A third finds that key held, and k1 free.
            let mut c = Txn::new(c, &table, BIG);
            assert!(c.refused(7, b"k2", U, 1));
            c.take(7, b"k1", S, 1);
            assert_eq!(table.plain().len(), 2, "{:?}", table.plain());
            assert_eq!(table.directory(), [7]);
            // Everything ends: no key and no tree is left.
            a.end();
            a.purge();
            c.end();
            c.purge();
            assert!(table.directory().is_empty(), "{:?}", table.directory());
            assert!(table.plain().is_empty(), "{:?}", table.plain());
        }
        Shape::TwoPurgeTogether => {
            let (_pool, _waits, [x, y], table) = rig::<ModelEnv, P, 2>(Arc::clone(&env), 2);
            // Two transactions, two trees each: trees 1 and 2 lie in shards 1 and 2.
            let (mut x, mut y) = (Txn::new(x, &table, BIG), Txn::new(y, &table, BIG));
            for (txn, name) in [(&mut x, "x"), (&mut y, "y")] {
                for (tree, key) in [(1, "1"), (2, "2")] {
                    let key = format!("{name}{key}");
                    txn.take(tree, key.as_bytes(), S, 1);
                }
            }
            x.end();
            y.end();
            // The purges run together.
            let purger = Shuttle::spawn(move || x.locks.purge());
            let other = Shuttle::spawn(move || y.locks.purge());
            expect("x's purge", Shuttle::join(purger)?, Ok(()))?;
            expect("y's purge", Shuttle::join(other)?, Ok(()))?;
            // No tree is left, and nothing is charged.
            assert!(
                table.directory().is_empty(),
                "left: {:?}",
                table.directory()
            );
            assert!(table.plain().is_empty(), "{:?}", table.plain());
            assert_eq!((x.memory.used(), y.memory.used()), (0, 0));
        }
    }
    Ok(())
}

#[test]
fn t_trees_come_and_go() {
    run(
        "t_trees_come_and_go (a), a purge beside an acquire",
        PCT,
        || trees_come_and_go::<Shuttle>(Shape::PurgeBesideTake),
    );
    run("t_trees_come_and_go (b), two purges together", PCT, || {
        trees_come_and_go::<Shuttle>(Shape::TwoPurgeTogether)
    });
}

/// The every-schedule form of `t_trees_come_and_go` (a), on `Fewer` with `EVERY`.
#[test]
fn t_trees_come_and_go_every_schedule() {
    timed("t_trees_come_and_go (a), every schedule", EVERY, || {
        trees_come_and_go::<Fewer>(Shape::PurgeBesideTake)
    });
}

/// The every-schedule form of (b), two purges together, on `Fewer` with `EVERY`. It ends, in
/// 82,235 schedules on a test machine, and takes 6.6 s there: too long for the suite, which
/// samples it. It must end green on the commit that is handed over.
#[test]
#[ignore = "every schedule"]
fn t_trees_come_and_go_b_every_schedule() {
    timed("t_trees_come_and_go (b), every schedule", EVERY, || {
        trees_come_and_go::<Fewer>(Shape::TwoPurgeTogether)
    });
}

/// The owner has ended; its purge runs beside another's acquire of the key. A third then finds
/// the key held, by the acquirer and nobody else (C-T0 §3.3 "Purge"; mutant PURGE-TAKES-OTHERS:
/// `remove` without the pointer comparison).
fn purge_beside_an_acquire<P: Primitives>() -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, [h, a, c], table) = rig::<ModelEnv, P, 3>(Arc::clone(&env), 2);
    let mut h = Txn::new(h, &table, BIG);
    h.take(1, b"k", U, 1);
    h.end();
    let mut a = Txn::new(a, &table, BIG);
    // The owner has ended: its purge runs beside A's acquire of the key.
    let want = a.want(1, b"k", U, 1);
    let mut h_locks = h.locks;
    let purger = Shuttle::spawn(move || h_locks.purge());
    let taker = Shuttle::spawn(move || {
        let got = a.locks.acquire(
            &mut a.session,
            want,
            Otherwise::NoWait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        got.map(|_| a)
    });
    expect("the purge", Shuttle::join(purger)?, Ok(()))?;
    let a = Shuttle::join(taker)?.map_err(text)?;
    // A third then finds the key held: by A, and by nobody else.
    let mut c = Txn::new(c, &table, BIG);
    assert!(c.refused(1, b"k", U, 1));
    let plain = table.plain();
    assert_eq!(plain.len(), 1, "{plain:?}");
    assert_eq!(plain[0].2, who(a.session.owner()));
    // A paid for the tree and one entry, and H's price went back with its purge.
    assert_eq!(a.locks.account(), TREE + super::Tree::<P>::ENTRY + 1);
    Ok(())
}

#[test]
fn t_purge_beside_an_acquire() {
    run(
        "t_purge_beside_an_acquire",
        PCT,
        purge_beside_an_acquire::<Shuttle>,
    );
}

/// The every-schedule form of `t_purge_beside_an_acquire`, on `Fewer` with `EVERY`.
#[test]
fn t_purge_beside_an_acquire_every_schedule() {
    timed(
        "t_purge_beside_an_acquire, every schedule",
        EVERY,
        purge_beside_an_acquire::<Fewer>,
    );
}

/// `purge` before `end`, and dropping with entries before `end`: each stops the store, and the
/// entries stay (card B-1b-A, L-12; mutant PURGE-BEFORE-END). Dropping during a panic after
/// `Session::end` purges: the guards arm nothing on a thread that unwinds already.
#[test]
fn a_live_owner_does_not_purge() {
    in_time("a_live_owner_does_not_purge", || {
        // (1) A purge before the end.
        let (pool, _waits, [a], table) =
            rig::<MemEnv, StdPrimitives, 1>(Arc::new(MemEnv::new(7)), 1);
        let mut a = Txn::new(a, &table, BIG);
        a.take(1, b"k", U, 1);
        assert_eq!(a.locks.purge(), Err(TxnError::Stopped(ENGINE_INVARIANT)));
        assert_eq!(pool.poison().class(), Some(ENGINE_INVARIANT));
        // The entry stays: its owner lives.
        assert_eq!(table.plain().len(), 1);
        // (2) Dropped with entries before the end.
        let (pool, _waits, [a], table) =
            rig::<MemEnv, StdPrimitives, 1>(Arc::new(MemEnv::new(7)), 1);
        let mut a = Txn::new(a, &table, BIG);
        a.take(1, b"k", U, 1);
        drop(a.locks);
        assert_eq!(pool.poison().class(), Some(ENGINE_INVARIANT));
        assert_eq!(table.plain().len(), 1);
        // (3) Dropped during a panic, after the end.
        let (pool, _waits, [a], table) =
            rig::<MemEnv, StdPrimitives, 1>(Arc::new(MemEnv::new(7)), 1);
        let mut a = Txn::new(a, &table, BIG);
        a.take(1, b"k", U, 1);
        a.end();
        let memory = Arc::clone(&a.memory);
        let locks = a.locks;
        let died = std::thread::spawn(move || {
            let _locks = locks;
            panic!("the test's own, after the end");
        });
        assert!(died.join().is_err());
        assert_eq!(pool.poison().class(), None);
        assert!(table.plain().is_empty(), "{:?}", table.plain());
        assert!(table.directory().is_empty(), "{:?}", table.directory());
        assert_eq!(memory.used(), 0);
    });
}

/// What the holder of `acquire_waits` does while the waiter waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holder {
    /// It ends, and nothing else.
    Open,
    /// Its record is appended, so it is `Committed(5)`, before the waiter comes; then it ends.
    Committed,
    /// Its thread ends it and purges its entries beside the waiter.
    EndsAndPurges,
}

/// One holds, one waits, the holder ends: the waiter gets the lock (C-T0 §6.3 "The wait"). With
/// `Committed`, a holder whose record is appended is still waited on until it ends (C-T0 §2.2 "a
/// committed owner that is not yet released is a live holder"; mutant COMMITTED-IS-FREE). The
/// waiter sleeps before the holder ends in every schedule: `await_waiting` returns only once a
/// timed wait is registered, so a waiter granted at once leaves the harness with a deadlock.
fn acquire_waits<P: Primitives>(holder: Holder) -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, [h, w], table) = rig::<ModelEnv, P, 2>(Arc::clone(&env), 2);
    let mut h = Txn::new(h, &table, BIG);
    h.take(1, b"k", U, 1);
    if holder == Holder::Committed {
        h.session.owner().set_committed(5);
    }
    let mut w = Txn::new(w, &table, BIG);
    let want = w.want(1, b"k", U, 1);
    let waiter = Shuttle::spawn(move || {
        let got = w.locks.acquire(
            &mut w.session,
            want,
            Otherwise::Wait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        got.map(|_| w)
    });
    // Until the waiter sleeps.
    env.await_waiting(1)?;
    // The holder goes to its thread in the third form, and is waited for here otherwise.
    let mut h = Some(h);
    match holder {
        Holder::EndsAndPurges => {
            let mut h = h.take().unwrap();
            let ender = Shuttle::spawn(move || {
                h.session.end()?;
                h.locks.purge()
            });
            expect("the holder", Shuttle::join(ender)?, Ok(()))?;
        }
        _ => h.as_mut().unwrap().end(),
    }
    let mut w = Shuttle::join(waiter)?.map_err(text)?;
    assert_eq!(held_of(&table, 1, b"k", w.session.owner()), Some(U as u8));
    // The waiter paid for the tree and one entry.
    assert_eq!(w.locks.account(), TREE + super::Tree::<P>::ENTRY + 1);
    w.end();
    w.purge();
    if let Some(mut h) = h {
        h.end();
        h.purge();
    }
    assert!(table.directory().is_empty(), "{:?}", table.directory());
    assert!(table.plain().is_empty(), "{:?}", table.plain());
    Ok(())
}

/// One holds, one waits, the holder ends, and the waiter gets the lock: at PCT, depth 3, 1,000
/// schedules, a fixed seed, in three forms. The third has the holder's end and purge in its own
/// thread, beside the waiter: its every-schedule search does not end within the cap, so it is
/// sampled only.
#[test]
fn t_acquire_waits() {
    run("t_acquire_waits", PCT, || {
        acquire_waits::<Shuttle>(Holder::Open)
    });
    run(
        "t_acquire_waits, a holder that is Committed first",
        PCT,
        || acquire_waits::<Shuttle>(Holder::Committed),
    );
    run(
        "t_acquire_waits, the holder's end and purge in its thread",
        PCT,
        || acquire_waits::<Shuttle>(Holder::EndsAndPurges),
    );
}

/// The every-schedule form of `t_acquire_waits`, the holder only ends, on `Fewer` with `EVERY`.
#[test]
fn t_acquire_waits_every_schedule() {
    timed("t_acquire_waits, every schedule", EVERY, || {
        acquire_waits::<Fewer>(Holder::Open)
    });
    timed(
        "t_acquire_waits, a holder that is Committed first, every schedule",
        EVERY,
        || acquire_waits::<Fewer>(Holder::Committed),
    );
}

/// SHARE held by two, or by three: the waiter for UPDATE proceeds only after all of them have
/// ended (C-T0 §6.3 "The wait"; mutant GRANT-AFTER-WAIT: after `wait_for` the lock is taken
/// without a look at the others). After each holder but the last the waiter wakes, looks, finds
/// the rest and sleeps again: the clock's entry of its first sleep is taken before the second is
/// registered, so `await_waiting` returns only once it sleeps the second time. With three
/// holders and an empty blockers list the waiter's first busy look ends in `More`: counted over
/// the run, and it must be reached. Sampled only: its every-schedule search does not end.
fn two_holders<P: Primitives>(holders: usize, more: &AtomicUsize) -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, sessions, table) = rig::<ModelEnv, P, 4>(Arc::clone(&env), holders as u32);
    let mut sessions = sessions.into_iter();
    let mut held: Vec<Txn<ModelEnv, P>> = (0..holders)
        .map(|_| {
            let mut h = Txn::new(sessions.next().unwrap(), &table, BIG);
            h.take(1, b"k", S, 1);
            h
        })
        .collect();
    let mut w = Txn::new(sessions.next().unwrap(), &table, BIG);
    let want = w.want(1, b"k", U, 1);
    let waiter = Shuttle::spawn(move || {
        let got = w.locks.acquire(
            &mut w.session,
            want,
            Otherwise::Wait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        got.map(|_| w)
    });
    // Until the waiter sleeps on all of them.
    env.await_waiting(1)?;
    while held.len() > 1 {
        let mut h = held.pop().unwrap();
        h.end();
        env.await_waiting(1)?;
    }
    held.pop().unwrap().end();
    let mut w = Shuttle::join(waiter)?.map_err(text)?;
    assert_eq!(held_of(&table, 1, b"k", w.session.owner()), Some(U as u8));
    let reached = w.locks.mores();
    more.fetch_add(reached.min(1), Ordering::SeqCst);
    w.end();
    w.purge();
    assert!(table.directory().is_empty(), "{:?}", table.directory());
    Ok(())
}

#[test]
fn t_two_holders() {
    for holders in [2, 3] {
        let more = Arc::new(AtomicUsize::new(0));
        let for_run = Arc::clone(&more);
        run(
            &format!("t_two_holders, {holders} holders"),
            PCT,
            move || two_holders::<Shuttle>(holders, &for_run),
        );
        let more = more.load(Ordering::SeqCst);
        println!("t_two_holders, {holders} holders: More reached in {more} schedules");
        assert!(
            more > 0,
            "{holders} holders: in no schedule was More reached"
        );
    }
}

/// Two hold `k` in SHARE. The waiter holds `k0`, asks for `k` with UPDATE and waits for both.
/// Its second blocker then waits for the waiter: it asks for `k0`, its search is due at once,
/// and it finds the cycle through itself: 40P01, with no step of the clock (C-T0 §6.3
/// "Deadlock"; mutants MORE-GOES-ON and WAIT-ONE-BLOCKER: the second blocker is not waited for,
/// no cycle is found, and the second holder sleeps for ever). The waiter still waits, for the
/// first holder and then for the second alone, and it gets `k` once both have ended.
///
/// Sampled, at PCT: its every-schedule search reached the harness's cap of 100,000 executions
/// without ending.
fn a_cycle_through_the_second_holder<P: Primitives>() -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, [first, second, w], table) = rig::<ModelEnv, P, 3>(Arc::clone(&env), 3);
    let mut first = Txn::new(first, &table, BIG);
    first.take(1, b"k", S, 1);
    let mut second = Txn::new(second, &table, BIG);
    second.take(1, b"k", S, 1);
    let mut w = Txn::new(w, &table, BIG);
    w.take(1, b"k0", U, 1);
    let want = w.want(1, b"k", U, 1);
    let waiter = Shuttle::spawn(move || {
        let got = w.locks.acquire(
            &mut w.session,
            want,
            Otherwise::Wait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        got.map(|_| w)
    });
    env.await_waiting(1)?;
    // The waiter's second blocker waits for the waiter.
    let want = second.want(1, b"k0", U, 1);
    let got = second.locks.acquire(
        &mut second.session,
        want,
        Otherwise::Wait,
        &mut acquire(None, NOW),
        |_| Ok(()),
    );
    assert_eq!(got.err(), Some(TxnError::Deadlock));
    // The waiter goes on waiting, and gets k once both have ended.
    first.end();
    env.await_waiting(1)?;
    second.end();
    let mut w = Shuttle::join(waiter)?.map_err(text)?;
    assert_eq!(held_of(&table, 1, b"k", w.session.owner()), Some(U as u8));
    assert_eq!(held_of(&table, 1, b"k0", w.session.owner()), Some(U as u8));
    w.end();
    w.purge();
    first.purge();
    second.purge();
    assert!(table.plain().is_empty(), "{:?}", table.plain());
    Ok(())
}

#[test]
fn t_a_cycle_through_the_second_holder() {
    run(
        "t_a_cycle_through_the_second_holder",
        PCT,
        a_cycle_through_the_second_holder::<Shuttle>,
    );
}

/// One asleep in `acquire` and one beginning, while the test marks and broadcasts, as a poisoner
/// does (S-STORE §9.2 item 4): both get the mark's error (C-T0 §6.3 "A poisoned store"; mutants
/// POISON-WAITER-PARKED and POISON-LOST-WAKEUP, in `wait`: one of them stays asleep, and the
/// harness reports a deadlock).
fn poisoned_lock_waiters<P: Primitives>() -> Said {
    let env = ModelEnv::new();
    let (pool, _waits, [h, a, b], table) = rig::<ModelEnv, P, 3>(Arc::clone(&env), 2);
    let mut h = Txn::new(h, &table, BIG);
    h.take(1, b"k", U, 1);
    // One asleep in `acquire`.
    let mut a = Txn::new(a, &table, BIG);
    let want = a.want(1, b"k", U, 1);
    let asleep = Shuttle::spawn(move || {
        let got = a.locks.acquire(
            &mut a.session,
            want,
            Otherwise::Wait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        got.map(|_| ())
    });
    env.await_waiting(1)?;
    // One beginning: it races its look and its wait against the mark.
    let mut b = Txn::new(b, &table, BIG);
    let want = b.want(1, b"k", U, 1);
    let beginning = Shuttle::spawn(move || {
        let got = b.locks.acquire(
            &mut b.session,
            want,
            Otherwise::Wait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        got.map(|_| ())
    });
    pool.poison().mark(ENGINE_INVARIANT);
    pool.broadcast();
    let stopped = Err(TxnError::Stopped(ENGINE_INVARIANT));
    assert_eq!(Shuttle::join(asleep)?, stopped);
    assert_eq!(Shuttle::join(beginning)?, stopped);
    Ok(())
}

/// PCT, depth 3, 1,000 schedules, a fixed seed: the mark and its broadcast reach a waiter asleep
/// in `acquire` and one beginning. Then on real threads, within a time limit: a thread panics
/// while it holds a partition's mutex, taken as the table's own code takes it; the mark is made
/// before the mutex is let go and the broadcast follows it, so the waiter gets XX000 and not a
/// sleep for ever.
#[test]
fn t_gated_xx001_poisons_lock_waiter() {
    run(
        "t_gated_xx001_poisons_lock_waiter",
        PCT,
        poisoned_lock_waiters::<Shuttle>,
    );
    in_time(
        "t_gated_xx001_poisons_lock_waiter, a panic under a partition's mutex",
        || {
            let (pool, waits, [h, w, c], table) =
                rig::<MemEnv, StdPrimitives, 3>(Arc::new(MemEnv::new(7)), 1);
            let mut h = Txn::new(h, &table, BIG);
            h.take(1, b"k", U, 1);
            // The tree's partition, as the directory holds it.
            let tree = table.partition_of(1).unwrap();
            let mut w = Txn::new(w, &table, BIG);
            let want = w.want(1, b"k", U, 1);
            let waiter = StdPrimitives::spawn(move || {
                w.locks
                    .acquire(
                        &mut w.session,
                        want,
                        Otherwise::Wait,
                        &mut acquire(None, NEVER),
                        |_| Ok(()),
                    )
                    .map(|_| ())
            });
            // Until it sleeps. Were it slower than this, it would see the mark before it sleeps,
            // which a correct build answers in the same way.
            std::thread::sleep(ms(300));
            let dies = StdPrimitives::spawn(move || {
                let _held = tree.partition(&waits).unwrap();
                panic!("the test's own, under a partition's mutex");
            });
            assert!(dies.join().is_err());
            assert_eq!(
                waiter.join().unwrap(),
                Err(TxnError::Stopped(ENGINE_INVARIANT))
            );
            assert_eq!(pool.poison().class(), Some(ENGINE_INVARIANT));
            // One broadcast, the panicking thread's.
            assert_eq!(pool.broadcast_count(), 1);
            // A look that finds the partition's mutex poisoned answers the poison's error and
            // gives the price back (the card's rule 5): the tree stays in the asker's list, and
            // it has no entry.
            let mut c = Txn::new(c, &table, BIG);
            let want = c.want(1, b"k", U, 1);
            let got = c.locks.acquire(
                &mut c.session,
                want,
                Otherwise::NoWait,
                &mut acquire(None, NEVER),
                |_| Ok(()),
            );
            assert_eq!(got.err(), Some(TxnError::Stopped(ENGINE_INVARIANT)));
            assert_eq!(c.locks.account(), TREE);
            assert!(c.locks.held.is_empty());
            assert_eq!(pool.broadcast_count(), 1);
        },
    );
}

/// One holds, one waits, and the holder's operation ends with no write and no lock: undo-
/// acquire, while the holder lives on. The waiter gets the lock (C-T0 §5.1 "Undo-acquire";
/// mutants ACQUIRE-LEAK, UNDO-NO-WAKE, GEN-BUMP-BEFORE-RELEASE: the waiter sleeps for ever,
/// and the harness reports a deadlock). With `parked`, the holder waits until the waiter sleeps:
/// every schedule then has the waiter asleep when the entry changes, and the wake is what
/// ends it. Without, the undo races the acquire from the start, and in some schedules the
/// waiter finds the key free and never sleeps.
fn undo_wakes<P: Primitives>(parked: bool) -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, [h, w], table) = rig::<ModelEnv, P, 2>(Arc::clone(&env), 2);
    let mut h = Txn::new(h, &table, BIG);
    let taken = h.take(1, b"k", U, 1);
    let mut w = Txn::new(w, &table, BIG);
    let want = w.want(1, b"k", U, 1);
    let waiter = Shuttle::spawn(move || {
        let got = w.locks.acquire(
            &mut w.session,
            want,
            Otherwise::Wait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        got.map(|_| w)
    });
    // Until the waiter sleeps.
    if parked {
        env.await_waiting(1)?;
    }
    h.locks.undo(&mut h.session, taken).map_err(text)?;
    let mut w = Shuttle::join(waiter)?.map_err(text)?;
    assert!(!h.session.owner().has_ended());
    assert_eq!(held_of(&table, 1, b"k", w.session.owner()), Some(U as u8));
    assert_eq!(held_of(&table, 1, b"k", h.session.owner()), None);
    // The holder paid for the tree alone: the entry's price went back with the undo.
    assert_eq!(h.locks.account(), TREE);
    w.end();
    w.purge();
    h.end();
    h.purge();
    assert!(table.directory().is_empty(), "{:?}", table.directory());
    Ok(())
}

/// A wait of `w` on `blocker`, a word read before: it must sleep, since the word still stands.
/// The waiter is cancelled and the session comes back.
fn sleeps_on<P: Primitives>(
    env: &ModelEnv,
    blocker: Blocker<P>,
    mut w: Session<ModelEnv, P>,
) -> Result<Session<ModelEnv, P>, String> {
    let canceller = w.canceller();
    let waiting = Shuttle::spawn(move || {
        let waited = w.wait_for(&mut acquire(None, NEVER), &[blocker]);
        (waited, w)
    });
    env.await_waiting(1)?;
    canceller.cancel(Cancel::Request).map_err(text)?;
    let (waited, w) = Shuttle::join(waiting)?;
    expect(
        "the waiter",
        waited,
        Err(TxnError::Canceled(Cancel::Request)),
    )?;
    w.clear_cancelled();
    Ok(w)
}

/// One thread, for `undo`: an acquire that changed nothing leaves the wake generation as it was,
/// so a waiter that read the holder's word before the undo still sleeps on it (mutant
/// UNDO-BUMPS-UNCHANGED: the word is bumped, the waiter returns at once, nothing registers on the
/// clock, and the harness reports a deadlock); the undo of a strengthening gives the old mode
/// back; and the undo after a second use of the key keeps the lock (mutant UNDO-IGNORES-USES:
/// the lock goes), and bumps nothing then either. The record of an acquisition that was undone
/// goes with it, and the undo of a receipt whose entry is gone changes nothing and bumps
/// nothing. Sampled: its waits keep its search of every schedule from ending in the cap.
fn undo_one_thread<P: Primitives>() -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, [h, o, w], table) = rig::<ModelEnv, P, 3>(Arc::clone(&env), 3);
    let mut h = Txn::new(h, &table, BIG);
    let owner_of_h = Arc::clone(h.session.owner());
    let mut w = w;
    // (a) An acquire that changed nothing: one record, since the second acquire noted none.
    h.take(1, b"a", U, 1);
    let again = h.take(1, b"a", U, 2);
    assert_eq!(h.locks.held.len(), 1);
    // The word a waiter would read now.
    let blocker = h.session.owner().blocker().ok_or("the holder ended")?;
    h.locks.undo(&mut h.session, again).map_err(text)?;
    assert_eq!(held_of(&table, 1, b"a", &owner_of_h), Some(U as u8));
    assert_eq!(h.locks.account(), TREE + super::Tree::<P>::ENTRY + 1);
    // The word still stands: a wait on the holder sleeps.
    w = sleeps_on(&env, blocker, w)?;
    // (b) The undo of a strengthening gives the old mode back, and the record of the
    // acquisition that was undone goes.
    h.take(1, b"b", KS, 1);
    let stronger = h.take(1, b"b", NKU, 2);
    assert_eq!(h.locks.held.len(), 3);
    h.locks.undo(&mut h.session, stronger).map_err(text)?;
    assert_eq!(h.locks.held.len(), 2);
    let mut o = Txn::new(o, &table, BIG);
    assert!(o.refused(1, b"b", U, 1), "KEY SHARE is held");
    o.take(1, b"b", NKU, 1);
    assert_eq!(held_of(&table, 1, b"b", o.session.owner()), Some(NKU as u8));
    // (c) The undo after a second use of the key keeps the lock (card B-1b-A, L-8), and the
    // word read before it still stands.
    let used = h.take(1, b"c", U, 1);
    h.take(1, b"c", U, 2);
    assert_eq!(h.locks.held.len(), 3, "a re-take notes no record");
    let later = h.take(1, b"c", S, 3);
    assert_eq!(h.locks.held.len(), 4);
    let blocker = h.session.owner().blocker().ok_or("the holder ended")?;
    h.locks.undo(&mut h.session, used).map_err(text)?;
    assert_eq!(
        held_of(&table, 1, b"c", &owner_of_h),
        Some(U as u8 | S as u8)
    );
    assert_eq!(h.locks.held.len(), 4, "a kept entry keeps its records");
    assert!(o.refused(1, b"c", KS, 1));
    w = sleeps_on(&env, blocker, w)?;
    // The undo of the last acquire, with no use since, restores what the use before left.
    h.locks.undo(&mut h.session, later).map_err(text)?;
    assert_eq!(held_of(&table, 1, b"c", &owner_of_h), Some(U as u8));
    assert_eq!(h.locks.held.len(), 3);
    // (d) A receipt whose entry is gone: the rollback took the lock of 3, and the undo of its
    // acquire changes nothing and bumps nothing, so a waiter that read the word after the
    // rollback still sleeps on it.
    let stale = h.take_writing(1, b"d", U, 3);
    assert!(h.locks.rollback_to(2).map_err(text)?);
    // The caller bumps once, after its last release (card B-1b-A, L-9).
    h.session.unblocked().map_err(text)?;
    assert_eq!(held_of(&table, 1, b"d", &owner_of_h), None);
    assert_eq!(h.locks.held.len(), 3);
    let blocker = h.session.owner().blocker().ok_or("the holder ended")?;
    h.locks.undo(&mut h.session, stale).map_err(text)?;
    assert_eq!(held_of(&table, 1, b"d", &owner_of_h), None);
    sleeps_on(&env, blocker, w)?;
    Ok(())
}

/// A `Taken` whose entry is gone is a caller's mistake that would set the data flag on
/// somebody else's lock: `set_data` with it stops the store (S-STORE §9.2), as a purge before
/// the end does, and marks nothing of another's entry.
#[test]
fn a_stale_taken_stops_the_store() {
    in_time("a_stale_taken_stops_the_store", || {
        let (pool, _waits, [a, c], table) =
            rig::<MemEnv, StdPrimitives, 2>(Arc::new(MemEnv::new(7)), 1);
        let mut a = Txn::new(a, &table, BIG);
        let taken = a.take_writing(1, b"k", U, 7);
        // ROLLBACK TO 3: the lock of 7 goes, and with it the entry.
        assert!(a.locks.rollback_to(3).unwrap());
        assert_eq!(held_of(&table, 1, b"k", a.session.owner()), None);
        // Another takes the key. The stale receipt must not reach that entry.
        let mut c = Txn::new(c, &table, BIG);
        c.take_writing(1, b"k", U, 1);
        let error = a.locks.set_data(&taken, 7).unwrap_err();
        assert_eq!(error, TxnError::Stopped(ENGINE_INVARIANT));
        assert_eq!(pool.poison().class(), Some(ENGINE_INVARIANT));
        assert_eq!(data_of(&table, 1, b"k", c.session.owner()), Some(false));
    });
}

/// One holds, one waits, the holder's operation ends with no write and no lock, and the holder
/// lives on: at PCT, depth 3, 1,000 schedules, a fixed seed; and its one-thread forms.
#[test]
fn t_undo_wakes() {
    run("t_undo_wakes", PCT, || undo_wakes::<Shuttle>(true));
    // Its one-thread form has two waits in it: its search of every schedule reached the
    // harness's cap of 100,000 executions, so it is sampled. What it holds is the same in
    // every schedule.
    run("t_undo_wakes, one thread", PCT, undo_one_thread::<Shuttle>);
}

/// The every-schedule form of `t_undo_wakes`, the waiter parked first, on `Fewer` with `EVERY`:
/// 1,960 schedules, 0.13 s on a test machine, so it is in the suite.
#[test]
fn t_undo_wakes_every_schedule() {
    timed("t_undo_wakes, every schedule", EVERY, || {
        undo_wakes::<Fewer>(true)
    });
}

/// The every-schedule form of the whole race, the undo against the acquire from the start, on
/// `Fewer` with `EVERY`. It takes longer than the suite has time for, so the suite samples it.
/// It must end green on the commit that is handed over.
#[test]
#[ignore = "every schedule"]
fn t_undo_wakes_the_whole_race_every_schedule() {
    timed(
        "t_undo_wakes, the whole race, every schedule",
        EVERY,
        || undo_wakes::<Fewer>(false),
    );
}

/// The waiter sleeps first; then the lock that was strengthened is taken back to its weaker
/// mode, and the waiter is granted (card B-1c-B, F3; verdict B-1b-A-F3; mutant
/// UNDO-RESTORE-NO-WAKE: the undo of a strengthening does not bump and wake). H holds KEY SHARE,
/// strengthens it to UPDATE, and W waits for SHARE, which UPDATE is in the way of. H's operation
/// ends with no write and no lock: the undo gives KEY SHARE back. The entry is changed under the
/// partition's mutex, and the bump and the wake follow it (the wake rule); without the wake, W
/// sleeps for ever and the harness reports a deadlock.
fn undo_of_a_stronger_mode_wakes<P: Primitives>() -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, [h, w], table) = rig::<ModelEnv, P, 2>(Arc::clone(&env), 2);
    let mut h = Txn::new(h, &table, BIG);
    // KEY SHARE at 1, strengthened to UPDATE at 2.
    h.take(1, b"k", KS, 1);
    let stronger = h.take(1, b"k", U, 2);
    let owner_of_h = Arc::clone(h.session.owner());
    // A mode taken again is kept beside the first: H holds KEY SHARE and UPDATE.
    assert_eq!(
        held_of(&table, 1, b"k", &owner_of_h),
        Some(KS as u8 | U as u8)
    );
    let mut w = Txn::new(w, &table, BIG);
    let want = w.want(1, b"k", S, 1);
    let waiter = Shuttle::spawn(move || {
        let got = w.locks.acquire(
            &mut w.session,
            want,
            Otherwise::Wait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        got.map(|_| w)
    });
    // Until the waiter sleeps: every schedule then has it asleep when the entry changes.
    env.await_waiting(1)?;
    h.locks.undo(&mut h.session, stronger).map_err(text)?;
    let mut w = Shuttle::join(waiter)?.map_err(text)?;
    assert!(!h.session.owner().has_ended());
    // H is back at KEY SHARE, and W holds SHARE beside it.
    assert_eq!(held_of(&table, 1, b"k", &owner_of_h), Some(KS as u8));
    assert_eq!(held_of(&table, 1, b"k", w.session.owner()), Some(S as u8));
    w.end();
    w.purge();
    h.end();
    h.purge();
    assert!(table.directory().is_empty(), "{:?}", table.directory());
    Ok(())
}

/// At PCT, depth 3, 1,000 schedules, a fixed seed.
#[test]
fn t_undo_of_a_stronger_mode_wakes() {
    run("t_undo_of_a_stronger_mode_wakes", PCT, || {
        undo_of_a_stronger_mode_wakes::<Shuttle>()
    });
}

/// Two transactions purge one tree at once, on real threads (card B-1c-B, F1; verdict
/// B-1b-A-F1; mutant PURGE-CLONE-LAST: the clone is dropped after the shard's mutex is let
/// go). The harness switches threads only at `Primitives`, so it cannot see an `Arc`'s count:
/// here the two purges wait for each other, at every tree, at the two points of [`Purge`]. At
/// `Cloned` both hold a clone before either takes the shard's mutex, and at `Let` the first to
/// let go waits until the other has looked: the one meeting in which the old order left the
/// tree in the directory, uncharged, for ever. With the clone gone under the mutex, whoever
/// looks last sees the true count and takes the tree out. After both purges the directory is
/// empty, no key is left, and the accounts are at 0.
#[test]
fn t_two_purges_leave_no_tree() {
    /// One purge on a thread of its own: the hook at the two points of each tree, then the
    /// purge; the locks come back, with the purge's answer.
    fn purge(
        mut locks: TxnLocks<MemEnv, StdPrimitives>,
        gates: &Arc<Vec<Arc<Barrier>>>,
    ) -> (TxnLocks<MemEnv, StdPrimitives>, Result<(), TxnError>) {
        // How many trees this purge has come to: the `n`-th from the end of its list.
        let mut seen = 0usize;
        let gates = Arc::clone(gates);
        PURGE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |at: Purge| {
                let gate = match at {
                    Purge::Cloned => {
                        let n = seen;
                        seen += 1;
                        2 * n
                    }
                    Purge::Let => 2 * (seen - 1) + 1,
                };
                gates.get(gate).unwrap().wait();
            }));
        });
        let done = locks.purge();
        (locks, done)
    }

    in_time("t_two_purges_leave_no_tree", || -> Result<(), TxnError> {
        const TREES: usize = 256;
        let (_pool, _waits, [x, y], table) =
            rig::<MemEnv, StdPrimitives, 2>(Arc::new(MemEnv::new(7)), 2);
        let (mut x, mut y) = (Txn::new(x, &table, BIG), Txn::new(y, &table, BIG));
        // Each holds one key of every tree, using them in the same order, so that both lists
        // are the same and both purges walk them together.
        for tree in 0..TREES as u64 {
            x.take(tree, b"x", S, 1);
            y.take(tree, b"y", S, 1);
        }
        x.end();
        y.end();
        assert_eq!(table.directory().len(), TREES);
        // A barrier for each point of each tree. A purge takes its trees from the end of its
        // list, so the `n`-th `Cloned` of a purge is the `n`-th tree from the end, for both.
        let gates: Arc<Vec<Arc<Barrier>>> =
            Arc::new((0..2 * TREES).map(|_| Arc::new(Barrier::new(2))).collect());
        let begun = Instant::now();
        let ((x, x_done), (y, y_done)) = std::thread::scope(|scope| {
            let a = scope.spawn(|| purge(x.locks, &gates));
            let b = scope.spawn(|| purge(y.locks, &gates));
            (a.join().unwrap(), b.join().unwrap())
        });
        println!(
            "t_two_purges_leave_no_tree: two purges of {TREES} trees met at every tree in {:?}",
            begun.elapsed()
        );
        x_done?;
        y_done?;
        assert!(
            table.directory().is_empty(),
            "{} trees stay in the directory: {:?}",
            table.directory().len(),
            table.directory()
        );
        assert!(table.plain().is_empty(), "{:?}", table.plain());
        // Nothing is charged: the trees' price and the entries' are back.
        assert_eq!((x.account(), y.account()), (0, 0));
        Ok(())
    })
    .unwrap();
}

/// One holds a key taken after a savepoint, one waits for it, and the holder rolls back to the
/// savepoint: the lock goes, the caller bumps once after the release and wakes its waiter, and
/// the waiter gets the lock while the holder lives on (C-T0 §5.5 step 3 and "Waking"; mutants
/// ROLLBACK-BY-DATA-ONLY and GEN-BUMP-BEFORE-RELEASE: the waiter sleeps for ever). `parked` as
/// in `undo_wakes`.
fn rollback_wakes<P: Primitives>(parked: bool) -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, [h, w], table) = rig::<ModelEnv, P, 2>(Arc::clone(&env), 2);
    let mut h = Txn::new(h, &table, BIG);
    // The holder locked k0 at 1 and takes k at 7, after a savepoint at 6.
    h.take(1, b"k0", U, 1);
    h.take(1, b"k", U, 7);
    let mut w = Txn::new(w, &table, BIG);
    let want = w.want(1, b"k", U, 1);
    let waiter = Shuttle::spawn(move || {
        let got = w.locks.acquire(
            &mut w.session,
            want,
            Otherwise::Wait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        );
        got.map(|_| w)
    });
    // Until the waiter sleeps.
    if parked {
        env.await_waiting(1)?;
    }
    // ROLLBACK TO 6 releases k and keeps k0. The holder, which lives on, bumps once, after the
    // release, and wakes its waiter (card B-1b-A, L-9).
    if h.locks.rollback_to(6).map_err(text)? {
        h.session.unblocked().map_err(text)?;
    }
    let mut w = Shuttle::join(waiter)?.map_err(text)?;
    assert!(!h.session.owner().has_ended());
    assert_eq!(held_of(&table, 1, b"k", w.session.owner()), Some(U as u8));
    assert_eq!(held_of(&table, 1, b"k", h.session.owner()), None);
    assert_eq!(held_of(&table, 1, b"k0", h.session.owner()), Some(U as u8));
    w.end();
    w.purge();
    h.end();
    h.purge();
    assert!(table.directory().is_empty(), "{:?}", table.directory());
    Ok(())
}

/// One thread, for `rollback_to`: a rollback to a savepoint after which nothing was acquired
/// releases nothing, answers `false`, and leaves the wake generation alone, so a waiter that read
/// the holder's word before it still sleeps (C-T0 §5.5 "Waking": a rollback that released
/// nothing does not bump). One that releases something answers `true`.
fn rollback_nothing<P: Primitives>() -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, [h, w], table) = rig::<ModelEnv, P, 2>(Arc::clone(&env), 2);
    let mut h = Txn::new(h, &table, BIG);
    let owner_of_h = Arc::clone(h.session.owner());
    h.take(1, b"k0", U, 1);
    h.take(1, b"k1", S, 2);
    let blocker = h.session.owner().blocker().ok_or("the holder ended")?;
    // Nothing was acquired at or after 5.
    assert!(!h.locks.rollback_to(5).map_err(text)?);
    assert_eq!(held_of(&table, 1, b"k1", &owner_of_h), Some(S as u8));
    // The word still stands: a wait on the holder sleeps.
    let mut w = Txn::new(w, &table, BIG);
    let canceller = w.session.canceller();
    let waiting = Shuttle::spawn(move || {
        let waited = w.session.wait_for(&mut acquire(None, NEVER), &[blocker]);
        (waited, w)
    });
    env.await_waiting(1)?;
    canceller.cancel(Cancel::Request).map_err(text)?;
    let (waited, _w) = Shuttle::join(waiting)?;
    expect(
        "the waiter",
        waited,
        Err(TxnError::Canceled(Cancel::Request)),
    )?;
    // A rollback to 2 lets k1 go and keeps k0.
    assert!(h.locks.rollback_to(2).map_err(text)?);
    assert_eq!(held_of(&table, 1, b"k1", &owner_of_h), None);
    assert_eq!(held_of(&table, 1, b"k0", &owner_of_h), Some(U as u8));
    Ok(())
}

/// One holds a key taken after a savepoint, one waits, the holder rolls back and bumps: at PCT,
/// depth 3, 1,000 schedules, a fixed seed; and the one-thread form.
#[test]
fn t_rollback_wakes() {
    run("t_rollback_wakes", PCT, || rollback_wakes::<Shuttle>(true));
    run(
        "t_rollback_wakes, one thread",
        EXHAUSTIVE,
        rollback_nothing::<Shuttle>,
    );
}

/// The every-schedule form of `t_rollback_wakes`, the waiter parked first, on `Fewer` with
/// `EVERY`: 1,960 schedules, 0.12 s on a test machine, so it is in the suite.
#[test]
fn t_rollback_wakes_every_schedule() {
    timed("t_rollback_wakes, every schedule", EVERY, || {
        rollback_wakes::<Fewer>(true)
    });
}

/// The every-schedule form of the whole race, the rollback against the acquire from the start,
/// on `Fewer` with `EVERY`. It takes longer than the suite has time for, so the suite samples
/// it. It must end green on the commit that is handed over.
#[test]
#[ignore = "every schedule"]
fn t_rollback_wakes_the_whole_race_every_schedule() {
    timed(
        "t_rollback_wakes, the whole race, every schedule",
        EVERY,
        || rollback_wakes::<Fewer>(false),
    );
}

/// The trap in ROLLBACK TO (card B-1b-A; C-T0 §5.5 "Why step 3 does not ask the layers"): a
/// transaction takes NO KEY UPDATE at 5 for an UPDATE that has pushed no layer yet, takes UPDATE
/// with data at 7, as a BEFORE trigger's exception block would, and rolls back to 6. The lock of
/// 5 is held, without data: another's KEY SHARE is granted and its SHARE gets 55P03 with
/// `busy(false)`, and the charge is as after 5 (mutants ROLLBACK-BY-DATA-ONLY, ROLLBACK-KEEPS-
/// DATA). And a mode taken again at a lower seq gets the lower one (card B-1b-A, L-5), so a
/// rollback between the two keeps the lock.
#[test]
fn t_rollback_keeps_the_operations_lock() {
    in_time("t_rollback_keeps_the_operations_lock", || {
        let (_pool, _waits, [h, o], table) =
            rig::<MemEnv, StdPrimitives, 2>(Arc::new(MemEnv::new(7)), 1);
        let (mut h, mut o) = (Txn::new(h, &table, BIG), Txn::new(o, &table, BIG));
        let owner_of_h = Arc::clone(h.session.owner());
        h.take(1, b"k", NKU, 5);
        let after_5 = h.locks.account();
        let taken = h.take_writing(1, b"k", U, 7);
        h.locks.set_data(&taken, 7).unwrap();
        assert_eq!(data_of(&table, 1, b"k", &owner_of_h), Some(true));
        assert!(h.locks.rollback_to(6).unwrap());
        // The mode of 5 is held, without data.
        assert_eq!(held_of(&table, 1, b"k", &owner_of_h), Some(NKU as u8));
        assert_eq!(data_of(&table, 1, b"k", &owner_of_h), Some(false));
        // Another's KEY SHARE is granted, and its SHARE is not: busy runs first, with the flag.
        o.take(1, b"k", KS, 1);
        let want = o.want(1, b"k", S, 2);
        let mut seen = Vec::new();
        let got = o.locks.acquire(
            &mut o.session,
            want,
            Otherwise::NoWait,
            &mut acquire(None, NEVER),
            |data| {
                seen.push(data);
                Ok(())
            },
        );
        assert_eq!(got.err(), Some(TxnError::LockNotAvailable));
        assert_eq!(seen, [false]);
        // The charge is as after 5.
        assert_eq!(h.locks.account(), after_5);
        // A trigger's command takes a lock at 9; the operation that goes on after it takes it
        // again at 4: its first seq is 4, so ROLLBACK TO 6 releases nothing on that key and
        // ROLLBACK TO 3 takes the lock.
        h.take(1, b"t", U, 9);
        h.take(1, b"t", U, 4);
        assert!(!h.locks.rollback_to(6).unwrap());
        assert_eq!(held_of(&table, 1, b"t", &owner_of_h), Some(U as u8));
        assert!(h.locks.rollback_to(3).unwrap());
        assert_eq!(held_of(&table, 1, b"t", &owner_of_h), None);
    });
}

/// What one owner holds on one key, as the plain model keeps it: the first seq of each of the
/// four modes, and of the data flag. 0 is not held.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
struct Plain {
    first: [Seq; 4],
    data: Seq,
}

impl Plain {
    /// From what the table shows.
    fn of(holds: Holds) -> Plain {
        Plain {
            first: holds.first,
            data: holds.data,
        }
    }

    /// A bit for each mode held.
    fn modes(self) -> u8 {
        MODES.iter().zip(self.first).fold(0, |modes, (mode, seq)| {
            modes | (u8::from(seq != 0) * (*mode as u8))
        })
    }

    /// Whether it has data.
    fn has_data(self) -> bool {
        self.data != 0
    }

    /// The rule of a seq that may come again: kept if it is held, at the lower of the two.
    fn least(held: Seq, seq: Seq) -> Seq {
        match held {
            0 => seq,
            _ => held.min(seq),
        }
    }

    fn with(self, mode: RowMode, seq: Seq) -> Plain {
        let mut plain = self;
        for (m, first) in MODES.iter().zip(plain.first.iter_mut()) {
            if *m == mode {
                *first = Plain::least(*first, seq);
            }
        }
        plain
    }

    fn with_data(self, seq: Seq) -> Plain {
        Plain {
            data: Plain::least(self.data, seq),
            ..self
        }
    }

    /// Whether a holder of this stands in the way of `mode`: C-T0 §6.1's table as it is
    /// written out, never the code's own `against`.
    fn in_the_way_of(self, mode: RowMode) -> bool {
        MODES
            .iter()
            .any(|held_mode| CONFLICTS.contains(&(mode, *held_mode)) && held(self, *held_mode))
    }

    /// What `ROLLBACK TO s` leaves: the first seqs below `s`, the data flag too.
    fn left(self, s: Seq) -> Plain {
        Plain {
            first: self.first.map(|seq| if seq >= s { 0 } else { seq }),
            data: if self.data >= s { 0 } else { self.data },
        }
    }
}

/// What one acquire told its transaction, as the model keeps it for an undo: the receipt, and
/// what the table gave for it.
#[derive(Debug)]
struct Receipt {
    key: Vec<u8>,
    tree: u64,
    /// What the transaction held before; `None` if it had no entry.
    before: Option<Plain>,
    /// How many acquires of the key the transaction had made, this one included.
    uses: u32,
    /// Whether the acquire changed the entry.
    changed: bool,
}

/// One transaction's own bookkeeping, as the model keeps it.
#[derive(Debug, Default)]
struct One {
    /// Its transaction has begun and not ended.
    live: bool,
    /// It has ended, and nothing has purged it.
    ended: bool,
    /// The next command's seq. It never goes back (C-T0 §5.5).
    next: Seq,
    /// The live savepoints, each the seq of its command.
    savepoints: Vec<Seq>,
    /// What it is charged for once it has ended, until its purge: the entries it had then and
    /// its trees, which stay charged though another's acquire may replace them.
    frozen: usize,
    /// The trees it has used, charged until its purge.
    trees: BTreeSet<u64>,
    /// Another's acquire replaced an entry of it on a key: its purge then finds nothing there.
    replaced: bool,
}

/// The plain model: a list of (owner, tree, key, what is held), with what each transaction
/// knows of its own. Its conflicts are C-T0 §6.1's table as it is written out in
/// [`CONFLICTS`], never the code's `against`: a model that asked the code would move with a
/// mutant.
#[derive(Debug, Default)]
struct Model {
    entries: BTreeMap<(usize, u64, Vec<u8>), Plain>,
    uses: BTreeMap<(usize, u64, Vec<u8>), u32>,
    ones: [One; 4],
}

/// The number of the first command.
const FIRST: Seq = 1;

impl Model {
    /// Four transactions, each begun.
    fn new() -> Model {
        let mut model = Model::default();
        for one in &mut model.ones {
            one.live = true;
            one.next = FIRST;
        }
        model
    }

    /// The seq of an acquire: the next command's, or, as the operation that goes on after a
    /// BEFORE trigger does (C-T0 §2.1), a lower one that was used already.
    fn seq_of(&mut self, who: usize, lower: bool, pick: usize) -> Seq {
        let one = &mut self.ones[who];
        if lower && one.next > FIRST + 1 {
            FIRST + (pick as Seq) % (one.next - 1 - FIRST)
        } else {
            one.next += 1;
            one.next - 1
        }
    }

    /// A savepoint: its command's seq, live from now on.
    fn savepoint(&mut self, who: usize) -> Seq {
        let seq = self.seq_of(who, false, 0);
        self.ones[who].savepoints.push(seq);
        seq
    }

    /// An acquire with NOWAIT: whether it is granted; the flag `busy` gets; and what it tells
    /// the transaction. A live holder in the way refuses it with 55P03. Otherwise the own entry
    /// takes the mode, or a new one is made, and the ended entries on the key give way to it
    /// (C-T0 §2.2 "an acquirer replaces it").
    fn ask(
        &mut self,
        who: usize,
        tree: u64,
        key: &[u8],
        mode: RowMode,
        seq: Seq,
    ) -> (bool, bool, Receipt) {
        let at = (who, tree, key.to_vec());
        // The tree is in the transaction's list from the first look on, whatever the acquire
        // answers, and is paid for until the purge (card B-1b-A: the tree's charge stays).
        self.ones[who].trees.insert(tree);
        let in_the_way: Vec<Plain> = self
            .entries
            .iter()
            .filter(|((owner, at, k), _)| {
                *owner != who && *at == tree && k.as_slice() == key && self.ones[*owner].live
            })
            .map(|(_, plain)| *plain)
            .filter(|plain| plain.in_the_way_of(mode))
            .collect();
        if !in_the_way.is_empty() {
            return (
                false,
                in_the_way.iter().any(|plain| plain.has_data()),
                Receipt {
                    key: key.to_vec(),
                    tree,
                    before: None,
                    uses: 0,
                    changed: false,
                },
            );
        }
        let own = self.entries.get(&at).copied();
        if own.is_none() {
            let ended: Vec<usize> = self
                .entries
                .iter()
                .filter(|((owner, at, k), _)| {
                    *at == tree && k.as_slice() == key && self.ones[*owner].ended
                })
                .map(|((owner, _, _), _)| *owner)
                .collect();
            for owner in ended {
                self.entries.remove(&(owner, tree, key.to_vec()));
                self.ones[owner].replaced = true;
            }
        }
        let after = own.unwrap_or_default().with(mode, seq);
        self.entries.insert(at.clone(), after);
        let uses = self.uses.get(&at).copied().unwrap_or(0) + 1;
        self.uses.insert(at, uses);
        (
            true,
            false,
            Receipt {
                key: key.to_vec(),
                tree,
                before: own,
                uses,
                changed: Some(after) != own,
            },
        )
    }

    /// The data flag is set at `seq` on the key the transaction holds.
    fn set_data(&mut self, who: usize, tree: u64, key: &[u8], seq: Seq) {
        if let Some(plain) = self.entries.get_mut(&(who, tree, key.to_vec())) {
            *plain = plain.with_data(seq);
        }
    }

    /// An undo-acquire of a receipt (C-T0 §5.1): whether something was released. One that
    /// changed nothing undoes nothing; one whose key was used since stays (card B-1b-A, L-8).
    fn undo(&mut self, who: usize, receipt: &Receipt) -> bool {
        let at = (who, receipt.tree, receipt.key.clone());
        if !self.entries.contains_key(&at) {
            return false;
        }
        if !receipt.changed || self.uses.get(&at).copied() != Some(receipt.uses) {
            return false;
        }
        match receipt.before {
            Some(before) => {
                self.entries.insert(at, before);
            }
            None => {
                self.entries.remove(&at);
            }
        }
        true
    }

    /// `ROLLBACK TO s`: whether something was released. Every mode, and the data flag, first
    /// held at a seq `≥ s` goes from each of the transaction's keys; an entry with no mode left
    /// goes. The savepoints after `s` are destroyed; the earlier records stay.
    fn rollback_to(&mut self, who: usize, s: Seq) -> bool {
        let mine: Vec<_> = self
            .entries
            .iter()
            .filter(|((owner, _, _), _)| *owner == who)
            .map(|(at, plain)| (at.clone(), *plain))
            .collect();
        let mut released = false;
        for (at, plain) in mine {
            let left = plain.left(s);
            if left == plain {
                continue;
            }
            released = true;
            if left.modes() == 0 {
                self.entries.remove(&at);
            } else {
                self.entries.insert(at, left);
            }
        }
        self.ones[who]
            .savepoints
            .retain(|savepoint| *savepoint <= s);
        released
    }

    /// The transaction ends: its entries stay where they are, and nobody waits on them.
    fn end(&mut self, who: usize, charged: usize) {
        let one = &mut self.ones[who];
        one.live = false;
        one.ended = true;
        one.frozen = charged;
        one.savepoints.clear();
    }

    /// What has ended is purged: its entries and trees go, and its charge with them.
    fn purge(&mut self, who: usize) {
        self.entries.retain(|(owner, _, _), _| *owner != who);
        self.ones[who].trees.clear();
        self.ones[who].ended = false;
    }

    /// The session's next transaction.
    fn begin(&mut self, who: usize) {
        self.ones[who] = One {
            live: true,
            next: FIRST,
            ..One::default()
        };
    }

    /// I-LOCK: no two live holders of one key hold modes that conflict.
    fn lock_holds(&self) -> Result<(), TestCaseError> {
        let live: Vec<((u64, Vec<u8>), Plain)> = self
            .entries
            .iter()
            .filter(|((who, _, _), _)| self.ones[*who].live)
            .map(|((_, tree, key), plain)| ((*tree, key.clone()), *plain))
            .collect();
        for a in 0..live.len() {
            for b in a + 1..live.len() {
                if live[a].0 != live[b].0 {
                    continue;
                }
                for mode_a in MODES {
                    for mode_b in MODES {
                        prop_assert!(
                            !held(live[a].1, mode_a)
                                || !held(live[b].1, mode_b)
                                || !CONFLICTS.contains(&(mode_a, mode_b)),
                            "two live holders of {:?}: {:?} and {:?}",
                            live[a].0,
                            live[a].1,
                            live[b].1
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// How many live holders a key has, at the most.
    fn most_holders(&self) -> usize {
        let mut by_key: BTreeMap<(u64, Vec<u8>), usize> = BTreeMap::new();
        for (who, tree, key) in self.entries.keys() {
            if self.ones[*who].live {
                *by_key.entry((*tree, key.clone())).or_default() += 1;
            }
        }
        by_key.into_values().max().unwrap_or(0)
    }
}

/// Whether `plain` holds `mode`.
fn held(plain: Plain, mode: RowMode) -> bool {
    let at = MODES.iter().position(|m| *m == mode).unwrap();
    plain.first[at] != 0
}

/// What the run reached, over all its cases (the harness's threads share one).
static TWO_HOLDERS: AtomicUsize = AtomicUsize::new(0);
static THREE_HOLDERS: AtomicUsize = AtomicUsize::new(0);
static REPLACED_PURGED: AtomicUsize = AtomicUsize::new(0);
static DATA_SEEN: AtomicUsize = AtomicUsize::new(0);
static LOWER_SEQ: AtomicUsize = AtomicUsize::new(0);

/// The table, the accounts and I-LOCK against the plain model, after a step.
fn check_plain(
    table: &RowLocks<MemEnv, StdPrimitives>,
    txns: &[Txn<MemEnv, StdPrimitives>],
    model: &Model,
) -> Result<(), TestCaseError> {
    let entry = super::Tree::<StdPrimitives>::ENTRY;
    // The table is the plain one, an ended owner's entries included until its purge.
    let want: Vec<(u64, Vec<u8>, usize, Plain)> = model
        .entries
        .iter()
        .map(|((owner, tree, key), plain)| {
            (
                *tree,
                key.clone(),
                who(txns[*owner].session.owner()),
                *plain,
            )
        })
        .collect();
    let mut got: Vec<(u64, Vec<u8>, usize, Plain)> = table
        .plain()
        .into_iter()
        .map(|(tree, key, owner, holds)| (tree, key.to_vec(), owner, Plain::of(holds)))
        .collect();
    got.sort();
    let mut want = want;
    want.sort();
    prop_assert_eq!(got, want, "the table");
    model.lock_holds()?;
    // Each account shows exactly the entries and the trees there are: an ended transaction's
    // stays as it was at its end until its purge, since a replaced entry is paid until then.
    for (who, txn) in txns.iter().enumerate() {
        let one = &model.ones[who];
        let expected = if one.ended {
            one.frozen
        } else if one.live {
            model
                .entries
                .iter()
                .filter(|((owner, _, _), _)| *owner == who)
                .map(|((_, _, key), _)| entry + key.len())
                .sum::<usize>()
                + TREE * one.trees.len()
        } else {
            0
        };
        prop_assert_eq!(txn.locks.account(), expected, "{}'s account", who);
    }
    Ok(())
}

/// A call of the table that failed, as a failing case.
fn failed(error: impl std::fmt::Display) -> TestCaseError {
    TestCaseError::fail(error.to_string())
}

/// One run: random acquires with NOWAIT, `set_data`, undoes, savepoints, `ROLLBACK TO`, ends,
/// purges and begins of four transactions over two trees and four keys, in one thread, against
/// the plain model (C-T0 §2.2 I-LOCK, §5.1, §5.5; card B-1b-A, L-3 to L-8). The seqs also go
/// back, as after a trigger.
fn plain_round(steps: &[(u8, u8, u8, u8, u8, u8, bool)]) -> Result<(), TestCaseError> {
    let (_pool, _waits, sessions, table) =
        rig::<MemEnv, StdPrimitives, 4>(Arc::new(MemEnv::new(7)), 1);
    let mut txns: Vec<Txn<MemEnv, StdPrimitives>> = sessions
        .into_iter()
        .map(|session| Txn::new(session, &table, BIG))
        .collect();
    // Each transaction's receipts, with what the table gave for them.
    let mut receipts: [Vec<(Taken, Receipt)>; 4] = Default::default();
    let mut model = Model::new();
    let (mut two, mut three, mut replaced) = (false, false, false);
    for (who, action, tree, key, mode, pick, lower) in steps {
        let who = usize::from(*who % 4);
        let tree = u64::from(*tree % 2);
        let key = [*key % 4];
        let mode = MODES[usize::from(*mode % 4)];
        let pick = usize::from(*pick);
        let txn = txns.get_mut(who).unwrap();
        let live = model.ones[who].live;
        match action % 8 {
            // An acquire, with NOWAIT; half of them for a write, whose data flag is set.
            0 | 1 if live => {
                let writes = action % 8 == 1;
                let seq = model.seq_of(who, *lower, pick);
                if seq < model.ones[who].next - 1 {
                    LOWER_SEQ.fetch_add(1, Ordering::SeqCst);
                }
                let (granted, data, receipt) = model.ask(who, tree, &key, mode, seq);
                let mut want = txn.want(tree, &key, mode, seq);
                want.writes = writes;
                let mut seen = Vec::new();
                let got = txn.locks.acquire(
                    &mut txn.session,
                    want,
                    Otherwise::NoWait,
                    &mut acquire(None, NEVER),
                    |data| {
                        seen.push(data);
                        Ok(())
                    },
                );
                if granted {
                    prop_assert!(
                        matches!(got, Ok(Got::Held(_))),
                        "{} asks {:?} of {:?} at {}: {:?}",
                        who,
                        mode,
                        key,
                        seq,
                        got
                    );
                    prop_assert!(seen.is_empty());
                    if let Ok(Got::Held(taken)) = got {
                        if writes {
                            let at = seq.saturating_sub(pick as Seq % 3).max(FIRST);
                            model.set_data(who, tree, &key, at);
                            txn.locks.set_data(&taken, at).map_err(failed)?;
                        }
                        receipts.get_mut(who).unwrap().push((taken, receipt));
                    }
                } else {
                    prop_assert_eq!(
                        got.err(),
                        Some(TxnError::LockNotAvailable),
                        "{} asks {:?} of {:?} at {}",
                        who,
                        mode,
                        key,
                        seq
                    );
                    prop_assert_eq!(seen, [data], "{} asks {:?} of {:?}", who, mode, key);
                    if data {
                        DATA_SEEN.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
            // The undo of one of the transaction's receipts.
            2 if live && !receipts[who].is_empty() => {
                let at = pick % receipts[who].len();
                let (taken, receipt) = receipts.get_mut(who).unwrap().swap_remove(at);
                let released = model.undo(who, &receipt);
                txn.locks.undo(&mut txn.session, taken).map_err(failed)?;
                if released {
                    txn.session.unblocked().map_err(failed)?;
                }
            }
            // A savepoint.
            3 if live => {
                model.savepoint(who);
            }
            // ROLLBACK TO one of the live savepoints.
            4 if live && !model.ones[who].savepoints.is_empty() => {
                let at = pick % model.ones[who].savepoints.len();
                let s = model.ones[who].savepoints[at];
                let released = model.rollback_to(who, s);
                let got = txn.locks.rollback_to(s).map_err(failed)?;
                prop_assert_eq!(got, released, "{} rolls back to {}", who, s);
                if released {
                    txn.session.unblocked().map_err(failed)?;
                }
                // The receipts before it are spent: no operation undoes across a rollback.
                receipts.get_mut(who).unwrap().clear();
            }
            // The transaction ends.
            5 if live => {
                txn.end();
                let charged = txn.locks.account();
                model.end(who, charged);
                receipts.get_mut(who).unwrap().clear();
            }
            // What has ended is purged.
            6 if model.ones[who].ended => {
                txn.purge();
                model.purge(who);
                if model.ones[who].replaced {
                    replaced = true;
                }
            }
            // The session's next transaction.
            7 if !live && !model.ones[who].ended => {
                txn.begin(&table, BIG).map_err(failed)?;
                model.begin(who);
            }
            _ => {}
        }
        check_plain(&table, &txns, &model)?;
        match model.most_holders() {
            n if n >= 3 => three = true,
            2 => two = true,
            _ => {}
        }
    }
    // All end and purge: no key, no tree and no charge is left.
    for who in 0..4 {
        if model.ones[who].live {
            txns.get_mut(who).unwrap().end();
            let charged = txns[who].locks.account();
            model.end(who, charged);
        }
        if model.ones[who].ended {
            txns.get_mut(who).unwrap().purge();
            model.purge(who);
        }
    }
    check_plain(&table, &txns, &model)?;
    prop_assert!(table.plain().is_empty(), "{:?}", table.plain());
    prop_assert!(table.directory().is_empty(), "{:?}", table.directory());
    if two {
        TWO_HOLDERS.fetch_add(1, Ordering::SeqCst);
    }
    if three {
        THREE_HOLDERS.fetch_add(1, Ordering::SeqCst);
    }
    if replaced {
        REPLACED_PURGED.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

/// The table is the plain one (card B-1b-A): in one thread, four transactions over two trees
/// and four keys make random acquires with NOWAIT, set data flags, undo, take savepoints, roll
/// back, end, purge and begin again, with seqs that also go back. After each step who is
/// granted and who gets 55P03 is the model's, `busy`'s flag is the model's, no two live holders
/// conflict (I-LOCK), and each account shows exactly the entries and the trees there are; at
/// the end all is purged. Seeded: 1,000 cases. The run must have reached a case with two and
/// one with three live holders on a key, one with `busy(true)`, one with a purge after a
/// replacement, and one with a seq that went back (mutants ENDED-STILL-BLOCKS, ACQUIRE-LEAK,
/// RESEQ-ON-RETAKE, SEQ-FIRST-NOT-LEAST, ROLLBACK-BY-DATA-ONLY, ROLLBACK-KEEPS-DATA,
/// DATA-FLAG-LOST, PURGE-TAKES-OTHERS, TREE-LOST, PRICE-KEPT, REMOVED-NOT-CREDITED,
/// UNDO-IGNORES-USES).
#[test]
fn the_table_is_the_plain_one() {
    for count in [
        &TWO_HOLDERS,
        &THREE_HOLDERS,
        &REPLACED_PURGED,
        &DATA_SEEN,
        &LOWER_SEQ,
    ] {
        count.store(0, Ordering::SeqCst);
    }
    let config = ProptestConfig {
        cases: 1_000,
        failure_persistence: None,
        rng_seed: RngSeed::Fixed(0xB1B0_0001),
        ..ProptestConfig::default()
    };
    let mut runner = TestRunner::new(config);
    let steps = prop::collection::vec(
        (
            0u8..4,
            0u8..8,
            0u8..2,
            0u8..4,
            0u8..4,
            0u8..8,
            any::<bool>(),
        ),
        1..120,
    );
    let ran = runner.run(&steps, |steps| plain_round(&steps));
    if let Err(e) = ran {
        panic!("{e}");
    }
    let (two, three, replaced, data, lower) = (
        TWO_HOLDERS.load(Ordering::SeqCst),
        THREE_HOLDERS.load(Ordering::SeqCst),
        REPLACED_PURGED.load(Ordering::SeqCst),
        DATA_SEEN.load(Ordering::SeqCst),
        LOWER_SEQ.load(Ordering::SeqCst),
    );
    println!(
        "the_table_is_the_plain_one: 1,000 cases; two live holders on a key in {two}, three in {three}, a purge after a replacement in {replaced}; busy(true) {data} times, a seq that went back {lower} times"
    );
    assert!(two > 0, "in no case did two live holders share a key");
    assert!(three > 0, "in no case did three live holders share a key");
    assert!(replaced > 0, "in no case did a purge follow a replacement");
    assert!(data > 0, "in no case did busy get true");
    assert!(lower > 0, "in no case did a seq go back");
}

/// Holders keep their shape (C-T0 §2.2 "an acquirer replaces it"; mutant ONE-STAYS-MANY): a
/// `Many` with one entry left is a `One`; one with more room than twice its length and two
/// gives it back; the `One` that is the owner's says so and stays for the caller, who takes the
/// key out; and a new entry takes the place of the ended ones.
#[test]
fn holders_lose_one_and_keep_their_shape() {
    let store: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 4, 1);
    let [a, b, c, gone] = sessions(&store);
    // Three transactions live on, and the fourth ends with its session.
    let (a, b, c) = (
        Arc::clone(a.owner()),
        Arc::clone(b.owner()),
        Arc::clone(c.owner()),
    );
    let d = Arc::clone(gone.owner());
    drop(gone);
    let entry = |owner: &Arc<Owner<StdPrimitives>>| Entry {
        owner: Arc::clone(owner),
        holds: Holds::default(),
        uses: 1,
    };
    // Two: one left is a One, and it is the other's.
    let mut holders = Holders::Many(vec![entry(&a), entry(&b)]);
    assert!(holders.remove(&a));
    assert!(matches!(holders, Holders::One(_)));
    assert!(holders.mine(&a).is_none() && holders.mine(&b).is_some());
    assert!(!holders.remove(&a), "nothing of a's was there to go");
    // Three: two left stay Many, and room nobody needs is given back.
    let mut many = Vec::with_capacity(20);
    many.extend([entry(&a), entry(&b), entry(&c)]);
    let mut holders = Holders::Many(many);
    assert!(holders.remove(&a));
    let Holders::Many(many) = &holders else {
        panic!("two left is still a Many");
    };
    assert_eq!(many.len(), 2);
    assert!(
        many.capacity() <= 2 * many.len() + 2,
        "capacity {} is more than the entries need",
        many.capacity()
    );
    assert!(holders.mine(&b).is_some() && holders.mine(&c).is_some());
    // The One that is the owner's says so, and stays: the caller takes the key out.
    let mut holders = Holders::One(entry(&b));
    assert!(!holders.remove(&a));
    assert!(holders.remove(&b));
    assert!(holders.mine(&b).is_some(), "a One is the key's last holder");
    // A new entry takes the place of the ended ones, and stays beside the live ones.
    assert!(d.has_ended(), "a session that goes ends its transaction");
    let holders = Holders::replace(
        Some(Holders::Many(vec![entry(&d), entry(&b)])),
        Arc::clone(&c),
        Holds::default(),
    );
    assert!(holders.mine(&d).is_none(), "the ended one gave way");
    assert!(holders.mine(&b).is_some() && holders.mine(&c).is_some());
    assert_eq!(holders.entries().count(), 2);
    let holders = Holders::replace(
        Some(Holders::One(entry(&d))),
        Arc::clone(&c),
        Holds::default(),
    );
    assert!(matches!(holders, Holders::One(_)) && holders.mine(&c).is_some());
    let holders = Holders::replace(None, Arc::clone(&d), Holds::default());
    assert!(matches!(holders, Holders::One(_)) && holders.mine(&d).is_some());
    // The room of the ended ones goes back with them (card B-1c-B, F2): 62 ended among 64, two
    // live and the new one, and the list keeps at most twice its length and two (L-7).
    let mut many = Vec::with_capacity(64);
    many.extend((0..62).map(|_| entry(&d)));
    many.extend([entry(&b), entry(&c)]);
    assert_eq!(many.capacity(), 64);
    let Holders::Many(many) =
        Holders::replace(Some(Holders::Many(many)), Arc::clone(&a), Holds::default())
    else {
        panic!("three live holders are a Many");
    };
    assert_eq!(many.len(), 3);
    assert!(
        many.capacity() <= 2 * many.len() + 2,
        "capacity {} is more than the entries need",
        many.capacity()
    );
}

/// A replace on the table gives back the room of the ended holders (card B-1c-B, F2; verdict
/// B-1b-A-F2; L-7). 64 holders share a key. All but two end, and their entries stay in the table
/// until somebody replaces them: a new one acquires the key, the ended entries give way, and
/// the key's list keeps the room of those that are left, not the room of 64. The accounts are
/// those of the live holders alone: the new one pays as if it were alone on its key, the same
/// as the first of the 64 did, and each ended one gives back at its purge just what it paid.
#[test]
fn a_replace_gives_the_ended_ones_room_back() {
    in_time(
        "a_replace_gives_the_ended_ones_room_back",
        || -> Result<(), TxnError> {
            const HELD: usize = 64;
            let (_pool, _waits, sessions, table) =
                rig::<MemEnv, StdPrimitives, { HELD + 1 }>(Arc::new(MemEnv::new(7)), 1);
            let mut all: Vec<Txn<MemEnv, StdPrimitives>> = sessions
                .into_iter()
                .map(|session| Txn::new(session, &table, BIG))
                .collect();
            let mut new = all.pop().unwrap();
            let holders = &mut all[..];
            for holder in &mut *holders {
                holder.take(1, b"k", S, 1);
            }
            let alone = holders[0].locks.account();
            match table.room(1, b"k") {
                Some((HELD, room)) if room >= HELD => {}
                other => panic!("64 holders keep the room of 64: {other:?}"),
            }
            // All but two end. Their locks stay, so nothing purges their entries yet.
            let mut paid = Vec::new();
            for holder in &mut holders[2..] {
                holder.end();
                paid.push(holder.locks.account());
            }
            // The new one acquires the key: the ended entries give way.
            new.take(1, b"k", S, 1);
            // The two that live and the new one; the list keeps the room of these alone.
            let Some((n, room)) = table.room(1, b"k") else {
                panic!("the key is held");
            };
            assert_eq!(n, 3);
            assert!(
                room <= 2 * n + 2,
                "room for {room} entries, {n} held: L-7 allows {}",
                2 * n + 2
            );
            // The new one pays as if it were alone on its key: what the first of the 64 paid.
            assert_eq!(new.locks.account(), alone);
            // Each ended one finds nothing of its own on the key, and gives back what it paid.
            for (holder, was) in holders[2..].iter_mut().zip(paid) {
                assert_eq!(holder.locks.account(), was);
                holder.purge();
            }
            assert_eq!(table.room(1, b"k").map(|(n, _)| n), Some(3));
            for holder in &mut holders[..2] {
                holder.end();
            }
            for holder in &mut holders[..2] {
                holder.purge();
            }
            new.end();
            new.purge();
            assert!(table.directory().is_empty(), "{:?}", table.directory());
            assert!(table.plain().is_empty(), "{:?}", table.plain());
            Ok(())
        },
    )
    .unwrap();
}

/// How an acquire ended, for `t_every_way_out`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    /// A wait, ended by a cancel request.
    Cancel,
    /// A wait, ended by 40P01: the holder had come to wait for the asker.
    Deadlock,
    /// A wait, ended by `lock_timeout`.
    LockTimeout,
    /// NOWAIT.
    NoWait,
    /// SKIP LOCKED.
    SkipLocked,
    /// `busy`'s error, here with SKIP LOCKED, which it comes before.
    Busy,
    /// A wait, ended by the poison's mark and broadcast.
    Poison,
}

/// Each way out of an acquire that found the key held (C-T0 §6.3 "The wait", "NOWAIT, SKIP
/// LOCKED, `lock_timeout`", "Cancellation", "A poisoned store"; mutants NOWAIT-WAITS,
/// SKIP-BEFORE-BUSY, BLOCKERS-KEPT, PRICE-KEPT). Each time: no entry of the asker on the key,
/// its blockers empty, its account as before, and after the holder's end another gets the key.
/// The asker holds another key of the tree first, so that its tree and its lists are paid for
/// before the acquire that fails.
fn way_out<P: Primitives>(way: Way) -> Said {
    let env = ModelEnv::new();
    let (pool, _waits, [h, a, c], table) = rig::<ModelEnv, P, 3>(Arc::clone(&env), 3);
    let mut h = Txn::new(h, &table, BIG);
    h.take(1, b"k", U, 1);
    let mut a = Txn::new(a, &table, BIG);
    a.take(1, b"k0", U, 1);
    let owner_of_a = Arc::clone(a.session.owner());
    let before = a.locks.account();
    let want = a.want(1, b"k", U, 1);
    let canceller = a.session.canceller();
    // The holder's wait for the asker, in the form of the cycle.
    let mut holder = None;
    let mut h = Some(h);
    let (got, mut a): (Result<Got, TxnError>, Txn<ModelEnv, P>) = match way {
        Way::NoWait => {
            let got = a.locks.acquire(
                &mut a.session,
                want,
                Otherwise::NoWait,
                &mut acquire(None, NEVER),
                |_| Ok(()),
            );
            (got, a)
        }
        Way::SkipLocked | Way::Busy => {
            // A key-existence operation's `busy` answers 23505 (here any error) for a holder
            // without data: before SKIP LOCKED is looked at (C-T0 §5.1).
            let error =
                (way == Way::Busy).then_some(TxnError::Limits("23505, as the SQL layer says"));
            let got = a.locks.acquire(
                &mut a.session,
                want,
                Otherwise::SkipLocked,
                &mut acquire(None, NEVER),
                move |data| {
                    assert!(!data, "the holder has no data on the key");
                    match &error {
                        Some(error) => Err(error.clone()),
                        None => Ok(()),
                    }
                },
            );
            (got, a)
        }
        Way::Cancel | Way::LockTimeout | Way::Poison => {
            let mut timed = match way {
                Way::LockTimeout => acquire(Some(ms(100)), NEVER),
                _ => acquire(None, NEVER),
            };
            let asker = Shuttle::spawn(move || {
                let got = a.locks.acquire(
                    &mut a.session,
                    want,
                    Otherwise::Wait,
                    &mut timed,
                    |_| Ok(()),
                );
                (got, a)
            });
            // Until the asker sleeps: the key is held, so it must.
            env.await_waiting(1)?;
            match way {
                Way::Cancel => canceller.cancel(Cancel::Request).map_err(text)?,
                Way::LockTimeout => step(&env, 1, ms(100))?,
                _ => {
                    pool.poison().mark(ENGINE_INVARIANT);
                    pool.broadcast();
                }
            }
            Shuttle::join(asker)?
        }
        Way::Deadlock => {
            // The holder comes to wait for the asker: for k0, which the asker holds.
            let mut h = h.take().unwrap();
            let want_h = h.want(1, b"k0", U, 1);
            let waits_for = Shuttle::spawn(move || {
                let got = h.locks.acquire(
                    &mut h.session,
                    want_h,
                    Otherwise::Wait,
                    &mut acquire(None, NEVER),
                    |_| Ok(()),
                );
                (got, h)
            });
            env.await_waiting(1)?;
            // The asker asks for k with its search due at once: it finds the cycle through the
            // holder (C-T0 §6.3 "Deadlock").
            let got = a.locks.acquire(
                &mut a.session,
                want,
                Otherwise::Wait,
                &mut acquire(None, NOW),
                |_| Ok(()),
            );
            holder = Some(waits_for);
            (got, a)
        }
    };
    // What it answered.
    let expected: Result<(), TxnError> = match way {
        Way::Cancel => Err(TxnError::Canceled(Cancel::Request)),
        Way::Deadlock => Err(TxnError::Deadlock),
        Way::LockTimeout => Err(TxnError::LockTimeout),
        Way::NoWait => Err(TxnError::LockNotAvailable),
        Way::SkipLocked => Ok(()),
        Way::Busy => Err(TxnError::Limits("23505, as the SQL layer says")),
        Way::Poison => Err(TxnError::Stopped(ENGINE_INVARIANT)),
    };
    if way == Way::SkipLocked {
        assert!(matches!(got, Ok(Got::Skipped)), "{way:?}: {got:?}");
    } else {
        assert_eq!(got.err(), expected.err(), "{way:?}");
    }
    // No entry of the asker on the key, its blockers are empty, and its account is as before.
    assert_eq!(held_of(&table, 1, b"k", &owner_of_a), None, "{way:?}");
    assert!(a.locks.blockers.is_empty(), "{way:?}: blockers are kept");
    assert_eq!(a.locks.account(), before, "{way:?}: the price stayed");
    assert_eq!(a.locks.held.len(), 1, "{way:?}");
    // The asker ends, which lets the holder go where it waited for the asker.
    a.session.clear_cancelled();
    a.end();
    a.purge();
    drop(a);
    let mut h = match holder {
        Some(waits_for) => {
            let (got, h) = Shuttle::join(waits_for)?;
            assert!(got.is_ok(), "{way:?}: the holder did not get k0: {got:?}");
            h
        }
        None => h.take().unwrap(),
    };
    // Another finds the key held while the holder lives, and gets it once the holder has ended.
    let mut c = Txn::new(c, &table, BIG);
    assert!(c.refused(1, b"k", U, 1), "{way:?}");
    h.end();
    c.take(1, b"k", U, 1);
    assert_eq!(held_of(&table, 1, b"k", c.session.owner()), Some(U as u8));
    h.purge();
    c.end();
    c.purge();
    assert!(
        table.directory().is_empty(),
        "{way:?}: {:?}",
        table.directory()
    );
    Ok(())
}

/// Each charge of an acquire refused in turn (the tree, the room for a `Held` record, the
/// entry's price, the room for the blockers), with the key free or held as that charge needs:
/// 53200, nothing changed, and the key free for another afterwards (C-T0 §6.1 "Memory"; card
/// B-1b-A L-6, rule 5). The price is charged before the look and given back before the blockers'
/// room is asked, so that room is refused only where it is more than the price: six live
/// holders, whose twelve places cost more than a 1-byte key's entry. And a strengthening whose
/// entry's price is refused still succeeds, while a re-take that needs no price gives it back
/// (mutant PRICE-KEPT, on an own entry).
fn refused_charges() {
    let entry = super::Tree::<StdPrimitives>::ENTRY;
    let one = size_of::<super::Held>();
    let slot = size_of::<Arc<super::Tree<StdPrimitives>>>();
    let price = |key: &[u8]| entry + key.len();
    let refused = |got: Result<Got, TxnError>| {
        assert!(matches!(got, Err(TxnError::OutOfMemory(_))), "{got:?}");
        assert_eq!(got.err().unwrap().sqlstate(), "53200");
    };
    // (1) The tree's charge: nothing of the asker's is made.
    {
        let (_pool, _waits, [a, _h, c], table) =
            rig::<MemEnv, StdPrimitives, 3>(Arc::new(MemEnv::new(7)), 1);
        let mut a = Txn::new(a, &table, TREE - 1);
        let want = a.want(1, b"k", U, 1);
        refused(a.locks.acquire(
            &mut a.session,
            want,
            Otherwise::NoWait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        ));
        assert_eq!(a.locks.account(), 0);
        assert!(a.locks.trees.is_empty());
        assert!(a.locks.held.is_empty() && a.locks.blockers.is_empty());
        let mut c = Txn::new(c, &table, BIG);
        c.take(1, b"k", U, 1);
    }
    // (2) The room for a second Held record: the asker holds one key, its list has one place,
    // and the cap stops one byte short of the second.
    {
        let (_pool, _waits, [a, _h, c], table) =
            rig::<MemEnv, StdPrimitives, 3>(Arc::new(MemEnv::new(7)), 1);
        let mut a = Txn::new(a, &table, slot + TREE + one + price(b"k0") + one - 1);
        a.take(1, b"k0", U, 1);
        let before = a.locks.account();
        let want = a.want(1, b"k", U, 1);
        refused(a.locks.acquire(
            &mut a.session,
            want,
            Otherwise::NoWait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        ));
        assert_eq!(a.locks.account(), before);
        assert_eq!(a.locks.held.len(), 1);
        assert!(a.locks.blockers.is_empty());
        let mut c = Txn::new(c, &table, BIG);
        c.take(1, b"k", U, 1);
    }
    // (3) The entry's price: the asker holds three keys, so its list has room for a fourth.
    {
        let (_pool, _waits, [a, _h, c], table) =
            rig::<MemEnv, StdPrimitives, 3>(Arc::new(MemEnv::new(7)), 1);
        let paid = price(b"k0") + price(b"k1") + price(b"k2");
        let mut a = Txn::new(a, &table, slot + TREE + 4 * one + paid + price(b"k") - 1);
        a.take(1, b"k0", KS, 1);
        a.take(1, b"k1", U, 1);
        a.take(1, b"k2", U, 1);
        let before = a.locks.account();
        assert_eq!(before, TREE + paid);
        let want = a.want(1, b"k", U, 1);
        refused(a.locks.acquire(
            &mut a.session,
            want,
            Otherwise::NoWait,
            &mut acquire(None, NEVER),
            |_| Ok(()),
        ));
        assert_eq!(a.locks.account(), before);
        assert_eq!(a.locks.held.len(), 3);
        // A strengthening when the entry's price is refused still succeeds.
        let taken = a.take(1, b"k0", NKU, 2);
        assert_eq!(
            held_of(&table, 1, b"k0", a.session.owner()),
            Some(KS as u8 | NKU as u8)
        );
        assert_eq!(a.locks.account(), before);
        drop(taken);
        let mut c = Txn::new(c, &table, BIG);
        c.take(1, b"k", U, 1);
    }
    // (4) The room for the blockers: six live holders have the key, so the asker's look finds
    // more of them than its blockers' list has room for, and the room costs more than the
    // price, which was charged and given back first. `busy` never runs.
    {
        let (_pool, _waits, sessions, table) =
            rig::<MemEnv, StdPrimitives, 8>(Arc::new(MemEnv::new(7)), 1);
        let mut sessions = sessions.into_iter();
        let mut next = || Txn::new(sessions.next().unwrap(), &table, BIG);
        let mut holders: Vec<_> = (0..6)
            .map(|_| {
                let mut h = next();
                h.take(1, b"k", S, 1);
                h
            })
            .collect();
        let mut a = next();
        let before = a.locks.account();
        assert_eq!(before, 0);
        a.recap(&table, slot + TREE + one + price(b"k"));
        let want = a.want(1, b"k", U, 1);
        let mut asked = false;
        refused(a.locks.acquire(
            &mut a.session,
            want,
            Otherwise::Wait,
            &mut acquire(None, NEVER),
            |_data| {
                asked = true;
                Ok(())
            },
        ));
        assert!(
            !asked,
            "the room is asked before the holders are shown to busy"
        );
        // The tree stays in the asker's list, as after any acquire; the price went back.
        assert_eq!(a.locks.account(), before + TREE);
        assert!(a.locks.blockers.is_empty());
        assert!(a.locks.held.is_empty());
        // After the holders' end another gets the key.
        let mut c = next();
        assert!(c.refused(1, b"k", U, 1));
        for h in &mut holders {
            h.end();
        }
        c.take(1, b"k", U, 1);
    }
    // (5) A re-take that needs no price gives it back: the asker's list has room, and the key
    // is its own.
    {
        let (_pool, _waits, [_a, _h, _c], table) =
            rig::<MemEnv, StdPrimitives, 3>(Arc::new(MemEnv::new(7)), 1);
        let mut a = Txn::new(_a, &table, BIG);
        a.take(1, b"k0", U, 1);
        a.take(1, b"k1", U, 1);
        a.take(1, b"k2", U, 1);
        let before = a.locks.account();
        a.take(1, b"k0", U, 2);
        assert_eq!(a.locks.account(), before);
    }
}

/// Each way out of an acquire: NOWAIT, SKIP LOCKED, `busy`'s error, a cancel and `lock_timeout`,
/// each over every schedule of its fixture; 40P01 and the poison, sampled; and, on one thread,
/// each charge refused in turn and the strengthening whose price is refused.
#[test]
fn t_every_way_out() {
    for way in [
        Way::NoWait,
        Way::SkipLocked,
        Way::Busy,
        Way::Cancel,
        Way::LockTimeout,
    ] {
        run(
            &format!("t_every_way_out, {way:?}"),
            EXHAUSTIVE,
            move || way_out::<Shuttle>(way),
        );
    }
    // The cycle and the mark beside a thread that begins have a thread more, and their search
    // of every schedule reached the harness's cap of 100,000 executions: sampled.
    for way in [Way::Deadlock, Way::Poison] {
        run(&format!("t_every_way_out, {way:?}"), PCT, move || {
            way_out::<Shuttle>(way)
        });
    }
    in_time("t_every_way_out, a refused charge", refused_charges);
}

/// The sizes the card's prices rest on (card B-1b-A "Memory"): on a 64-bit host an `Entry`, a
/// `Holders` and a `Held` are 32 bytes each, so an entry pays 176 bytes and a lock on a 40-byte
/// key 216, beside its 32-byte record. R-1-memory counts a lock entry as 128 (C-T0 §6.1).
#[test]
fn the_sizes_the_prices_rest_on() {
    let entry = super::Tree::<StdPrimitives>::ENTRY;
    println!(
        "sizes: Entry {} bytes, Holders {} bytes, Held {} bytes, Blocker {} bytes, a tree's table {TREE} bytes; a lock on a 40-byte key {} bytes and its {}-byte record",
        size_of::<Entry<StdPrimitives>>(),
        size_of::<Holders<StdPrimitives>>(),
        size_of::<super::Held>(),
        size_of::<crate::wait::Blocker<StdPrimitives>>(),
        entry + 40,
        size_of::<super::Held>(),
    );
    assert_eq!(
        entry,
        3 * size_of::<(Arc<[u8]>, Holders<StdPrimitives>)>() + 32
    );
    if size_of::<usize>() == 8 {
        assert_eq!(
            (
                size_of::<Entry<StdPrimitives>>(),
                size_of::<Holders<StdPrimitives>>(),
                size_of::<super::Held>()
            ),
            (32, 32, 32)
        );
        assert_eq!(entry, 176);
        assert_eq!(entry + 40, 216);
    }
}

/// A measurement (card B-1b-A, L-1: what a hot table costs is UNMEASURED): 1, 2, 4 and 8 real
/// threads, each locking its own 50,000 keys with NOWAIT, all in one tree, so on one shard and
/// one partition, and then in one tree each; it prints acquires per second and judges nothing.
/// Run it with `--ignored --nocapture`. A timing on a shared host is not evidence (COMMON).
#[test]
#[ignore = "a measurement"]
fn contention() {
    const KEYS: usize = 50_000;
    for threads in [1usize, 2, 4, 8] {
        for one_tree in [true, false] {
            let waits: Arc<Waits<MemEnv, StdPrimitives>> =
                waits(Arc::new(MemEnv::new(7)), threads as u32, 4);
            let table = RowLocks::new(Arc::clone(&waits));
            let begun = Instant::now();
            let handles: Vec<_> = (0..threads)
                .map(|t| {
                    let (table, waits) = (Arc::clone(&table), Arc::clone(&waits));
                    std::thread::spawn(move || {
                        let mut session = waits.session().unwrap();
                        session.begin().unwrap();
                        let account: Arc<dyn Account> = Capped::new(usize::MAX, None);
                        let mut locks = TxnLocks::new(&table, session.owner(), &account);
                        let mut acquire = acquire(None, NEVER);
                        for i in 0..KEYS {
                            let key = [
                                t as u8,
                                (i >> 24) as u8,
                                (i >> 16) as u8,
                                (i >> 8) as u8,
                                i as u8,
                            ];
                            let want = Want {
                                tree: if one_tree { 1 } else { t as u64 + 1 },
                                key: &key,
                                mode: U,
                                seq: 1,
                                writes: false,
                            };
                            match locks.acquire(
                                &mut session,
                                want,
                                Otherwise::NoWait,
                                &mut acquire,
                                |_| Ok(()),
                            ) {
                                Ok(Got::Held(taken)) => drop(taken),
                                other => panic!("a free key was not granted: {other:?}"),
                            }
                        }
                        session.end().unwrap();
                        locks.purge().unwrap();
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
            let secs = begun.elapsed().as_secs_f64();
            let n = (KEYS * threads) as f64;
            println!(
                "contention: {threads} threads, {}: {:.0} acquires per second ({:.2} us each; {} acquires in {:.2} s)",
                if one_tree {
                    "one tree"
                } else {
                    "one tree each"
                },
                n / secs,
                secs / n * 1e6,
                KEYS * threads,
                secs
            );
        }
    }
}

/// A place for `two_holders` to count into.
static MORE: AtomicUsize = AtomicUsize::new(0);

/// A measurement for a mutant run (card B-1b-A, "RESULT must say": for PCT, its share of
/// 1,000): one sampled form of the suite over `census`, which runs all 1,000 executions and
/// counts the failing ones by class. In a correct build every line says 0 of 1,000. Run the
/// `share_` tests with `--ignored --nocapture`; a mutant run names the forms it needs.
fn share(name: &str, body: impl Fn() -> Said + Send + Sync + 'static) {
    let count = census(PCT, body).unwrap_or_else(|failure| panic!("{name}: {failure}"));
    println!(
        "share: {name}: {} of {} fail (violation {}, deadlock {}, step_limit {}, panic {}), meets the 5% share: {}",
        count.failing,
        count.executions,
        count.violation,
        count.deadlock,
        count.step_limit,
        count.panic,
        count.meets_share()
    );
}

/// A share measurement.
macro_rules! measured {
    ($($fn:ident: $name:literal => $body:expr),* $(,)?) => {
        $(
            #[test]
            #[ignore = "a measurement"]
            fn $fn() {
                share($name, $body);
            }
        )*
    };
}

measured! {
    share_t_trees_come_and_go_a: "t_trees_come_and_go (a)" =>
        || trees_come_and_go::<Shuttle>(Shape::PurgeBesideTake),
    share_t_trees_come_and_go_b: "t_trees_come_and_go (b)" =>
        || trees_come_and_go::<Shuttle>(Shape::TwoPurgeTogether),
    share_t_purge_beside_an_acquire: "t_purge_beside_an_acquire" =>
        purge_beside_an_acquire::<Shuttle>,
    share_t_acquire_waits: "t_acquire_waits" => || acquire_waits::<Shuttle>(Holder::Open),
    share_t_acquire_waits_committed: "t_acquire_waits, Committed" =>
        || acquire_waits::<Shuttle>(Holder::Committed),
    share_t_acquire_waits_ends_and_purges: "t_acquire_waits, end and purge" =>
        || acquire_waits::<Shuttle>(Holder::EndsAndPurges),
    share_t_two_holders_2: "t_two_holders, 2" => || two_holders::<Shuttle>(2, &MORE),
    share_t_two_holders_3: "t_two_holders, 3" => || two_holders::<Shuttle>(3, &MORE),
    share_t_a_cycle_through_the_second_holder: "t_a_cycle_through_the_second_holder" =>
        a_cycle_through_the_second_holder::<Shuttle>,
    share_t_gated_xx001_poisons_lock_waiter: "t_gated_xx001_poisons_lock_waiter" =>
        poisoned_lock_waiters::<Shuttle>,
    share_t_undo_wakes: "t_undo_wakes" => || undo_wakes::<Shuttle>(true),
    share_t_undo_wakes_one_thread: "t_undo_wakes, one thread" => undo_one_thread::<Shuttle>,
    share_t_rollback_wakes: "t_rollback_wakes" => || rollback_wakes::<Shuttle>(true),
    share_t_rollback_wakes_one_thread: "t_rollback_wakes, one thread" =>
        rollback_nothing::<Shuttle>,
    share_t_every_way_out_deadlock: "t_every_way_out, Deadlock" =>
        || way_out::<Shuttle>(Way::Deadlock),
    share_t_every_way_out_poison: "t_every_way_out, Poison" => || way_out::<Shuttle>(Way::Poison),
}
