//! The tests of card B-1b-A: the four modes and their conflicts, what each change asks for, and,
//! as the card's steps add them, the table, the acquire with its waits and ways out, the undo,
//! the rollback to a savepoint, the purge, and the plain model of all of it. They share the
//! harness helpers of `wait`'s tests.
#![allow(clippy::indexing_slicing)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_mem::{Account, Capped};
use nucleus_store::buf::{Pool, PoolConfig};
use nucleus_store::poison::ENGINE_INVARIANT;
use nucleus_store::sync::{Primitives, StdPrimitives};
use nucleus_store_testkit::clock::ModelEnv;
use nucleus_store_testkit::{Bounds, EXHAUSTIVE, Harness, Shuttle};

use super::{Got, Otherwise, RowLocks, TREE, Taken, TxnLocks, Want};
use crate::Seq;
use crate::TxnError;
use crate::row_locks::RowMode;
use crate::wait::tests::{
    EVERY, Fewer, NEVER, NOW, PCT, Said, acquire, expect, in_time, ms, run, sessions, text,
};
use crate::wait::{Cancel, Owner, Session, Waits};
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
/// C-T0 §6.1's table says so; each change's mode against each held mode; a mode taken again is
/// granted; and after each pair's end and purge no key and no tree is left (mutants
/// KEYSHARE-VS-NOKEY, KEY-UPDATE-AS-NOKEY).
#[test]
fn t_lock_modes_rows() {
    in_time("t_lock_modes_rows", || -> Result<(), TxnError> {
        let (_pool, _waits, [a, b], table) =
            rig::<MemEnv, StdPrimitives, 2>(Arc::new(MemEnv::new(7)), 1);
        let (mut a, mut b) = (Txn::new(a, &table, BIG), Txn::new(b, &table, BIG));
        // Each mode, and each change's, asked against each held mode.
        let mut asked_all: Vec<RowMode> = MODES.to_vec();
        asked_all.extend(CHANGES.iter().map(|(_, change, _)| RowMode::of(change)));
        let mut n = 0;
        for held in MODES {
            for asked in asked_all.iter().copied() {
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
                if conflicts(asked, held) {
                    assert_eq!(
                        got.err(),
                        Some(TxnError::LockNotAvailable),
                        "{asked:?} against {held:?}"
                    );
                    assert_eq!(seen, [false], "{asked:?} against {held:?}");
                    assert_eq!(held_of(&table, 1, key, &owner_of_b), None);
                    // B used the tree for its look, so it keeps the tree in its list until it ends.
                    b.next(&table)?;
                } else {
                    assert!(
                        matches!(got, Ok(Got::Held(_))),
                        "{asked:?} against {held:?}: {got:?}"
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
            let (pool, waits, [h, w], table) =
                rig::<MemEnv, StdPrimitives, 2>(Arc::new(MemEnv::new(7)), 1);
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

/// One thread, for `undo`: an acquire that changed nothing leaves the wake generation as it was,
/// so a waiter that read the holder's word before the undo still sleeps on it (mutant
/// UNDO-BUMPS-UNCHANGED: the word is bumped, the waiter returns at once, nothing registers on the
/// clock, and the harness reports a deadlock); the undo of a strengthening gives the old mode
/// back; and the undo after a second use of the key keeps the lock (mutant UNDO-IGNORES-USES:
/// the lock goes).
fn undo_one_thread<P: Primitives>() -> Said {
    let env = ModelEnv::new();
    let (_pool, _waits, [h, o, w], table) = rig::<ModelEnv, P, 3>(Arc::clone(&env), 3);
    let mut h = Txn::new(h, &table, BIG);
    let owner_of_h = Arc::clone(h.session.owner());
    // (a) An acquire that changed nothing.
    h.take(1, b"a", U, 1);
    let again = h.take(1, b"a", U, 2);
    // The word a waiter would read now.
    let blocker = h.session.owner().blocker().ok_or("the holder ended")?;
    h.locks.undo(&mut h.session, again).map_err(text)?;
    assert_eq!(held_of(&table, 1, b"a", &owner_of_h), Some(U as u8));
    assert_eq!(h.locks.account(), TREE + super::Tree::<P>::ENTRY + 1);
    // A wait on the holder sleeps: the word still stands.
    let mut w = Txn::new(w, &table, BIG);
    let canceller = w.session.canceller();
    let waiting = Shuttle::spawn(move || {
        let waited = w.session.wait_for(&mut acquire(None, NEVER), &[blocker]);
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
    w.session.clear_cancelled();
    // (b) The undo of a strengthening gives the old mode back.
    h.take(1, b"b", KS, 1);
    let stronger = h.take(1, b"b", NKU, 2);
    h.locks.undo(&mut h.session, stronger).map_err(text)?;
    let mut o = Txn::new(o, &table, BIG);
    assert!(o.refused(1, b"b", U, 1), "KEY SHARE is held");
    o.take(1, b"b", NKU, 1);
    assert_eq!(held_of(&table, 1, b"b", o.session.owner()), Some(NKU as u8));
    // (c) The undo after a second use of the key keeps the lock (card B-1b-A, L-8).
    let used = h.take(1, b"c", U, 1);
    h.take(1, b"c", U, 2);
    let later = h.take(1, b"c", S, 3);
    h.locks.undo(&mut h.session, used).map_err(text)?;
    assert_eq!(
        held_of(&table, 1, b"c", &owner_of_h),
        Some(U as u8 | S as u8)
    );
    assert!(o.refused(1, b"c", KS, 1));
    // The undo of the last acquire, with no use since, restores what the use before left.
    h.locks.undo(&mut h.session, later).map_err(text)?;
    assert_eq!(held_of(&table, 1, b"c", &owner_of_h), Some(U as u8));
    Ok(())
}

/// One holds, one waits, the holder's operation ends with no write and no lock, and the holder
/// lives on: at PCT, depth 3, 1,000 schedules, a fixed seed; and its one-thread forms.
#[test]
fn t_undo_wakes() {
    run("t_undo_wakes", PCT, || undo_wakes::<Shuttle>(true));
    run(
        "t_undo_wakes, one thread",
        EXHAUSTIVE,
        undo_one_thread::<Shuttle>,
    );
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
