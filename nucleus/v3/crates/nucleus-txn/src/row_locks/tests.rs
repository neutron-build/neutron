//! The tests of card B-1b-A: the four modes and their conflicts, what each change asks for, and,
//! as the card's steps add them, the table, the acquire with its waits and ways out, the undo,
//! the rollback to a savepoint, the purge, and the plain model of all of it. They share the
//! harness helpers of `wait`'s tests.
#![allow(clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::Instant;

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_mem::{Account, Capped};
use nucleus_store::buf::{Pool, PoolConfig};
use nucleus_store::poison::ENGINE_INVARIANT;
use nucleus_store::sync::{Primitives, StdPrimitives};
use nucleus_store_testkit::clock::ModelEnv;
use nucleus_store_testkit::{Bounds, Harness, Shuttle};

use super::{Got, Otherwise, RowLocks, TREE, Taken, TxnLocks, Want};
use crate::Seq;
use crate::TxnError;
use crate::row_locks::RowMode;
use crate::wait::tests::{EVERY, Fewer, PCT, Said, expect, in_time, run, sessions, text};
use crate::wait::{Owner, Session, Waits};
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
        let got = self
            .locks
            .acquire(&mut self.session, want, Otherwise::NoWait, |_| Ok(()));
        match got {
            Ok(Got::Held(taken)) => taken,
            other => panic!("{mode:?} of {key:?} was not granted: {other:?}"),
        }
    }

    /// Ask with NOWAIT: whether the row was locked.
    fn refused(&mut self, tree: u64, key: &[u8], mode: RowMode, seq: Seq) -> bool {
        let want = self.want(tree, key, mode, seq);
        matches!(
            self.locks
                .acquire(&mut self.session, want, Otherwise::NoWait, |_| Ok(())),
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
                let got = b
                    .locks
                    .acquire(&mut b.session, want, Otherwise::NoWait, |data| {
                        seen.push(data);
                        Ok(())
                    });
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
                let got = a
                    .locks
                    .acquire(&mut a.session, want, Otherwise::NoWait, |_| Ok(()));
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
        let got = a
            .locks
            .acquire(&mut a.session, want, Otherwise::NoWait, |_| Ok(()));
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
