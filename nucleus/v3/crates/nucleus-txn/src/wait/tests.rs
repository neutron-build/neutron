//! The tests of C-T0 §6.3 for card B-2b-A. They are in the crate since two of them panic while
//! they hold one of its mutexes.
//!
//! A holder here is a session's owner that the test ends or bumps, as the lock tables will.

use std::any::type_name;
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::mpsc::channel;
use std::time::Duration;

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_mem::{Account, Capped, List};
use nucleus_store::buf::{Joiner, Pool, PoolConfig, Waiters};
use nucleus_store::poison::ENGINE_INVARIANT;
use nucleus_store::sync::{Mutex, Poisoned, Primitives, StdPrimitives, WaitEnd, yield_now};
use nucleus_store_testkit::clock::ModelEnv;
use nucleus_store_testkit::{
    Bounds, EXHAUSTIVE, Explore, FLOOR_EXECUTIONS, Harness, Shuttle, check,
};
use proptest::prelude::*;

use super::graph::{Edge, Graph};
use super::{Acquire, Blocker, Cancel, Owner, Session, Waits};
use crate::TxnError;

pub(crate) const NEVER: Duration = Duration::from_secs(1 << 30);
pub(crate) const NOW: Duration = Duration::ZERO;
pub(crate) const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// The harness's PCT preset with room for the broadcast's walk over the pool.
pub(crate) const PCT: Bounds = Bounds {
    explore: Explore::Pct {
        seed: 0xB2B0_0001,
        depth: 3,
        executions: FLOOR_EXECUTIONS,
    },
    max_steps: 100_000,
};

/// For a scenario whose every schedule is more than a suite's run has time for. It passes only if
/// the search ends. The suite samples the same scenario.
pub(crate) const EVERY: Bounds = Bounds {
    explore: Explore::Exhaustive {
        max_executions: 100_000_000,
    },
    max_steps: 10_000,
};

/// The smaller model of the searches that go through every schedule: the harness's primitives,
/// but reading an atomic is no scheduling point. The model's threads take turns on one thread of
/// the machine, so a plain atomic is sound here. It leaves out the schedules in which another
/// thread runs just before such a read and not already before the lock, the wait, the notify or
/// the atomic write that this thread made last. A write must stay a point: without it a thread's
/// first write came before anything that the thread it had just begun could do.
pub(crate) struct Fewer;

impl Primitives for Fewer {
    type RawMutex<T: Send> = <Shuttle as Primitives>::RawMutex<T>;
    type RawGuard<'a, T: Send + 'a> = <Shuttle as Primitives>::RawGuard<'a, T>;
    type RawCondvar = <Shuttle as Primitives>::RawCondvar;
    type RawAtomicU64 = <StdPrimitives as Primitives>::RawAtomicU64;
    type RawRwCell<T: Send + Sync> = <Shuttle as Primitives>::RawRwCell<T>;
    type RawReadGuard<'a, T: Send + Sync + 'a> = <Shuttle as Primitives>::RawReadGuard<'a, T>;
    type RawWriteGuard<'a, T: Send + Sync + 'a> = <Shuttle as Primitives>::RawWriteGuard<'a, T>;

    fn mutex_new<T: Send>(value: T) -> Self::RawMutex<T> {
        Shuttle::mutex_new(value)
    }
    fn mutex_lock<T: Send>(m: &Self::RawMutex<T>) -> Result<Self::RawGuard<'_, T>, Poisoned> {
        Shuttle::mutex_lock(m)
    }
    fn mutex_try_lock<T: Send>(
        m: &Self::RawMutex<T>,
    ) -> Result<Option<Self::RawGuard<'_, T>>, Poisoned> {
        Shuttle::mutex_try_lock(m)
    }
    fn condvar_new() -> Self::RawCondvar {
        Shuttle::condvar_new()
    }
    fn condvar_wait<'a, T: Send>(
        c: &Self::RawCondvar,
        g: Self::RawGuard<'a, T>,
    ) -> Result<Self::RawGuard<'a, T>, Poisoned> {
        Shuttle::condvar_wait(c, g)
    }
    fn condvar_wait_timeout<'a, T: Send>(
        c: &Self::RawCondvar,
        g: Self::RawGuard<'a, T>,
        left: Duration,
    ) -> Result<(Self::RawGuard<'a, T>, WaitEnd), Poisoned> {
        Shuttle::condvar_wait_timeout(c, g, left)
    }
    fn condvar_notify_one(c: &Self::RawCondvar) {
        Shuttle::condvar_notify_one(c);
    }
    fn condvar_notify_all(c: &Self::RawCondvar) {
        Shuttle::condvar_notify_all(c);
    }
    fn atomic_u64_new(v: u64) -> Self::RawAtomicU64 {
        StdPrimitives::atomic_u64_new(v)
    }
    fn atomic_u64_load(a: &Self::RawAtomicU64) -> u64 {
        StdPrimitives::atomic_u64_load(a)
    }
    fn atomic_u64_store(a: &Self::RawAtomicU64, v: u64) {
        Shuttle::yield_now();
        StdPrimitives::atomic_u64_store(a, v);
    }
    fn atomic_u64_fetch_add(a: &Self::RawAtomicU64, v: u64) -> u64 {
        Shuttle::yield_now();
        StdPrimitives::atomic_u64_fetch_add(a, v)
    }
    fn atomic_u64_fetch_sub(a: &Self::RawAtomicU64, v: u64) -> u64 {
        Shuttle::yield_now();
        StdPrimitives::atomic_u64_fetch_sub(a, v)
    }
    fn atomic_u64_compare_exchange(
        a: &Self::RawAtomicU64,
        current: u64,
        new: u64,
    ) -> Result<u64, u64> {
        Shuttle::yield_now();
        StdPrimitives::atomic_u64_compare_exchange(a, current, new)
    }
    fn rwcell_new<T: Send + Sync>(value: T) -> Self::RawRwCell<T> {
        Shuttle::rwcell_new(value)
    }
    fn rwcell_try_read<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawReadGuard<'_, T>>, Poisoned> {
        Shuttle::rwcell_try_read(c)
    }
    fn rwcell_try_write<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawWriteGuard<'_, T>>, Poisoned> {
        Shuttle::rwcell_try_write(c)
    }
    fn yield_now() {
        Shuttle::yield_now();
    }
}

pub(crate) type Said = Result<(), String>;

pub(crate) fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

pub(crate) fn memory(cap: usize) -> Arc<dyn Account> {
    Capped::new(cap, None)
}

pub(crate) fn acquire(lock_timeout: Option<Duration>, deadlock_timeout: Duration) -> Acquire {
    Acquire::new(lock_timeout, deadlock_timeout, &memory(1 << 20))
}

pub(crate) fn waits<E: Env, P: Primitives>(
    env: Arc<E>,
    sessions: u32,
    places: u32,
) -> Arc<Waits<E, P>> {
    let file = Arc::new(env.open("pages", OpenMode::CreateNew).unwrap());
    let config = PoolConfig {
        frames: 34,
        page_size: 4096,
        callers: 1,
    };
    let pool = Arc::new(Pool::new_with(file, config).unwrap());
    Waits::new(env, pool, sessions, places).unwrap()
}

/// `N` sessions, each in a transaction.
pub(crate) fn sessions<E: Env, P: Primitives, const N: usize>(
    waits: &Arc<Waits<E, P>>,
) -> [Session<E, P>; N] {
    std::array::from_fn(|_| {
        let mut session = waits.session().unwrap();
        session.begin().unwrap();
        session
    })
}

pub(crate) fn model<P: Primitives, const N: usize>(
    places: u32,
) -> (Arc<ModelEnv>, [Session<ModelEnv, P>; N]) {
    let env = ModelEnv::new();
    let waits = waits(Arc::clone(&env), N as u32, places);
    (env, sessions(&waits))
}

/// Wait for `on` until it has ended, as an acquire does that finds the same holder each time.
pub(crate) fn until_ended<E: Env, P: Primitives>(
    session: &mut Session<E, P>,
    mut acquire: Acquire,
    on: &Arc<Owner<P>>,
) -> Result<(), TxnError> {
    while let Some(blocker) = on.blocker() {
        session.wait_for(&mut acquire, &[blocker])?;
    }
    Ok(())
}

pub(crate) fn run(name: &str, bounds: Bounds, body: impl Fn() -> Said + Send + Sync + 'static) {
    let report = check(bounds, body).unwrap_or_else(|f| panic!("{name}: {f}"));
    println!("{name}: {} executions", report.executions);
}

pub(crate) fn expect(what: &str, got: Result<(), TxnError>, want: Result<(), TxnError>) -> Said {
    if got == want {
        return Ok(());
    }
    Err(format!("{what}: {got:?}, not {want:?}"))
}

/// How long a test of real threads gives a call that returns at once in a correct build.
pub(crate) const LIMIT: Duration = Duration::from_secs(20);

/// Runs `body` on a thread of its own and fails, naming `what`, if it has not returned in
/// [`LIMIT`]: a wait that never returns on real threads is then a failure with a name, and not a
/// suite that hangs. A panic of the body is unwound again here with its own text.
pub(crate) fn in_time<R: Send + 'static>(
    what: &'static str,
    body: impl FnOnce() -> R + Send + 'static,
) -> R {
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

fn gen_recheck<P: Primitives>(ends: bool) -> Said {
    let (_env, [mut w, mut h]) = model::<P, 2>(2);
    // Stands for a partition's mutex and `h`'s entry under it.
    let held = Arc::new(Mutex::<P, bool>::new(true));
    let (entry, holder) = (Arc::clone(&held), Arc::clone(h.owner()));
    let waiter = Shuttle::spawn(move || {
        let blocker = {
            let held = entry.lock().map_err(text)?;
            holder.blocker().filter(|_| *held)
        };
        if let Some(blocker) = blocker {
            let r = w.wait_for(&mut acquire(None, NOW), &[blocker]);
            expect("the waiter", r, Ok(()))?;
        }
        Ok::<_, String>(w)
    });
    if ends {
        h.end().map_err(text)?;
    } else {
        *held.lock().map_err(text)? = false;
        h.unblocked().map_err(text)?;
    }
    Shuttle::join(waiter)?.map(drop)
}

#[test]
fn t_wait_gen_recheck() {
    run("t_wait_gen_recheck, an end", EXHAUSTIVE, || {
        gen_recheck::<Shuttle>(true)
    });
    run("t_wait_gen_recheck, a bump", PCT, || {
        gen_recheck::<Shuttle>(false)
    });
}

#[test]
#[ignore = "every schedule"]
fn t_wait_gen_recheck_every_schedule() {
    run("t_wait_gen_recheck, a bump", EVERY, || {
        gen_recheck::<Shuttle>(false)
    });
}

fn wake_removes_edges<P: Primitives>() -> Said {
    let (_env, [mut w, mut h]) = model::<P, 2>(2);
    let blocker = [h.owner().blocker().ok_or("ended")?];
    let waiting = Arc::clone(w.owner());
    let waiter = Shuttle::spawn(move || {
        let r = w.wait_for(&mut acquire(None, NOW), &blocker);
        w.end().map_err(text)?;
        expect("the waiter", r, Ok(())).map(|()| w)
    });
    h.unblocked().map_err(text)?;
    // Its waiter is not one any more, whether it has run since or not.
    let r = until_ended(&mut h, acquire(None, NOW), &waiting);
    expect("the holder", r, Ok(()))?;
    Shuttle::join(waiter)?.map(drop)
}

#[test]
fn t_wake_removes_edges() {
    run("t_wake_removes_edges", PCT, wake_removes_edges::<Shuttle>);
}

#[test]
#[ignore = "every schedule"]
fn t_wake_removes_edges_every_schedule() {
    run("t_wake_removes_edges", EVERY, wake_removes_edges::<Fewer>);
}

/// A session that is dropped gives its slot back only once its transaction has ended: the next
/// session in that slot inherits none of its edges (B-2b-A-F1).
#[test]
fn slot_has_no_edge_of_its_last_session() {
    run("slot", PCT, || {
        let (_env, [mut w, h]) = model::<Shuttle, _>(2);
        let waits = Arc::clone(&w.waits);
        let (on, waiting) = (Arc::clone(h.owner()), Arc::clone(w.owner()));
        let waiter = Shuttle::spawn(move || {
            let r = until_ended(&mut w, acquire(None, NOW), &on);
            w.end().map(|()| (r, w))
        });
        let drops = Shuttle::spawn(move || drop(h));
        let mut next = loop {
            match waits.session() {
                Ok(s) => break s,
                Err(TxnError::TooManySessions) => yield_now::<Shuttle>(),
                Err(e) => return Err(text(e)),
            }
        };
        next.begin().map_err(text)?;
        let r = until_ended(&mut next, acquire(None, NOW), &waiting);
        expect("the next session", r, Ok(()))?;
        Shuttle::join(drops)?;
        expect(
            "the waiter",
            Shuttle::join(waiter)?.map_err(text)?.0,
            Ok(()),
        )
    });
}

/// One member of a cycle: it waits for the next one until that has ended, and ends. With what it
/// got and when.
fn member<P: Primitives>(
    env: &ModelEnv,
    mut session: Session<ModelEnv, P>,
    next: &Arc<Owner<P>>,
    deadlock_timeout: Duration,
) -> Result<(Session<ModelEnv, P>, bool, Duration), String> {
    let r = until_ended(&mut session, acquire(None, deadlock_timeout), next);
    let at = env.now();
    session.end().map_err(text)?;
    match r {
        Ok(()) => Ok((session, false, at)),
        Err(TxnError::Deadlock) => Ok((session, true, at)),
        Err(e) => Err(text(e)),
    }
}

/// A cycle of `N`, each with its search due at once. In the `small` form the last member runs on
/// the thread that begins the others, so there is one thread less.
fn one_victim<P: Primitives, const N: usize>(small: bool) -> Said {
    let (env, all) = model::<P, N>(N as u32);
    let mut nexts: Vec<_> = all.iter().map(|s| Arc::clone(s.owner())).collect();
    nexts.rotate_left(1);
    let mut all: Vec<_> = all.into_iter().zip(nexts).collect();
    let last = if small { all.pop() } else { None };
    let mut members = Vec::new();
    for (session, next) in all {
        let env = Arc::clone(&env);
        members.push(Shuttle::spawn(move || member(&env, session, &next, NOW)));
    }
    let last = last.map(|(session, next)| member(&env, session, &next, NOW));
    let mut done = Vec::from_iter(last.transpose()?);
    for member in members {
        done.push(Shuttle::join(member)??);
    }
    let victims = done.iter().filter(|(_, victim, _)| *victim).count();
    if victims == 1 {
        return Ok(());
    }
    Err(format!("{victims} members got 40P01"))
}

#[test]
fn t_deadlock_one_victim() {
    run("t_deadlock_one_victim, two", PCT, || {
        one_victim::<Shuttle, 2>(false)
    });
    run("t_deadlock_one_victim, three", PCT, || {
        one_victim::<Shuttle, 3>(false)
    });
}

#[test]
#[ignore = "every schedule"]
fn t_deadlock_one_victim_every_schedule() {
    run("t_deadlock_one_victim, two", EVERY, || {
        one_victim::<Fewer, 2>(true)
    });
}

/// A wait for two owners of which one ends: the waiter goes on, whichever of the two is named
/// first (B-2b-A-F1).
#[test]
fn two_blockers_one_ends() {
    for first in [true, false] {
        run("two_blockers", PCT, move || {
            let (_env, [mut w, mut a, b]) = model::<Shuttle, _>(3);
            let mut on = [&a, &b].map(|s| s.owner().blocker().unwrap());
            if !first {
                on.reverse();
            }
            let waiter = Shuttle::spawn(move || (w.wait_for(&mut acquire(None, NEVER), &on), w));
            a.end().map_err(text)?;
            expect("the waiter", Shuttle::join(waiter)?.0, Ok(()))
        });
    }
}

/// Two waiters on one owner that ends: both go on, wherever they park (B-2b-A-F1).
#[test]
fn two_waiters_one_end() {
    for places in [1, 2, 3] {
        run("two_waiters", PCT, move || {
            let (_env, [mut h, w, v]) = model::<Shuttle, _>(places);
            let ws = [w, v].map(|mut s| {
                let on = Arc::clone(h.owner());
                Shuttle::spawn(move || (until_ended(&mut s, acquire(None, NOW), &on), s))
            });
            h.end().map_err(text)?;
            for w in ws {
                expect("a waiter", Shuttle::join(w)?.0, Ok(()))?;
            }
            Ok(())
        });
    }
}

/// `w` and `v` wait for `h` and share a parking place; the one or the other is cancelled.
fn cancelled(second: bool) -> Said {
    let (_env, [mut h, w, v]) = model::<Shuttle, _>(1);
    let holder = Arc::clone(h.owner());
    let (mut hit, mut other) = if second { (v, w) } else { (w, v) };
    let (canceller, owner) = (hit.canceller(), Arc::clone(hit.owner()));
    let on = Arc::clone(&holder);
    let hit = Shuttle::spawn(move || (until_ended(&mut hit, acquire(None, NOW), &on), hit));
    let other =
        Shuttle::spawn(move || (until_ended(&mut other, acquire(None, NOW), &holder), other));
    canceller.cancel(Cancel::StatementTimeout).map_err(text)?;
    canceller.cancel(Cancel::Request).map_err(text)?;
    let (r, mut hit) = Shuttle::join(hit)?;
    let first = Err(TxnError::Canceled(Cancel::StatementTimeout));
    expect("the cancelled one", r, first)?;
    // Its transaction is not over, but it waits for nobody.
    let back = Shuttle::spawn(move || (until_ended(&mut h, acquire(None, NOW), &owner), h));
    hit.end().map_err(text)?;
    let (r, mut h) = Shuttle::join(back)?;
    expect("the holder", r, Ok(()))?;
    h.end().map_err(text)?;
    let (r, _other) = Shuttle::join(other)?;
    expect("the other one", r, Ok(()))
}

#[test]
fn t_cancel_wakes_waiter() {
    run("t_cancel_wakes_waiter, alone", EXHAUSTIVE, || {
        let (_env, [mut w, h]) = model::<Shuttle, _>(2);
        let (canceller, on) = (w.canceller(), Arc::clone(h.owner()));
        let waiter = Shuttle::spawn(move || (until_ended(&mut w, acquire(None, NOW), &on), w));
        canceller.cancel(Cancel::Request).map_err(text)?;
        let (r, w) = Shuttle::join(waiter)?;
        expect("cancelled", r, Err(TxnError::Canceled(Cancel::Request)))?;
        w.clear_cancelled();
        expect("cleared", w.check_cancelled(), Ok(()))
    });
    run("t_cancel_wakes_waiter, first", PCT, || cancelled(false));
    run("t_cancel_wakes_waiter, second", PCT, || cancelled(true));
}

#[test]
fn t_wait_poison() {
    run("t_wait_poison", PCT, || {
        let (_env, [w, r, h]) = model::<Shuttle, _>(3);
        let waiters = [w, r].map(|mut session| {
            let on = Arc::clone(h.owner());
            Shuttle::spawn(move || {
                let r = until_ended(&mut session, acquire(None, NOW), &on);
                (r, session)
            })
        });
        let pool = &h.waits.pool;
        pool.poison().mark(ENGINE_INVARIANT);
        pool.broadcast();
        let mut kept = Vec::new();
        for waiter in waiters {
            let (r, session) = Shuttle::join(waiter)?;
            expect("a waiter", r, Err(TxnError::Stopped(ENGINE_INVARIANT)))?;
            kept.push(session);
        }
        let mut left = 0;
        let count = |g: &mut Graph| {
            left = g.waiters(h.slot);
            Ok(())
        };
        h.waits.on_graph(count).map_err(text)?;
        if left == 0 {
            Ok(())
        } else {
            Err(format!("{left} edges are left"))
        }
    });
}

/// A graph that is not as this module left it stops the store and wakes those who wait: the one
/// that finds it and a waiter parked beside it get the poison's error (B-2b-A-F2).
#[test]
fn broken_graph_stops_and_wakes() {
    run("broken", PCT, || {
        let (_env, [mut w, h]) = model::<Shuttle, _>(2);
        let on = Arc::clone(h.owner());
        let waiter = Shuttle::spawn(move || (until_ended(&mut w, acquire(None, NOW), &on), w));
        let stopped = Err(TxnError::Stopped(ENGINE_INVARIANT));
        expect(
            "the finder",
            h.waits.on_graph(|_| Err::<(), _>(super::graph::Broken)),
            stopped.clone(),
        )?;
        expect("the waiter", Shuttle::join(waiter)?.0, stopped)
    });
}

/// One waiter is parked, and a thread panics while it holds the graph's mutex, or that of the
/// waiter's place.
fn panics(under_graph: bool) {
    let (to, from) = channel();
    std::thread::spawn(move || {
        let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 2, 2);
        let [mut w, h] = sessions(&waits);
        let (slot, on) = (w.slot, Arc::clone(h.owner()));
        let waiter = std::thread::spawn(move || until_ended(&mut w, acquire(None, NOW), &on));
        // Until it sleeps. Were it slower than this, it would see the mark before it sleeps,
        // which a correct build answers in the same way.
        std::thread::sleep(ms(300));
        let dies = Arc::clone(&waits);
        let died = std::thread::spawn(move || {
            if under_graph {
                let _held = dies.hold(&dies.graph).unwrap();
                panic!("the test's own, under the graph's mutex");
            }
            let _held = dies.hold(&dies.place(slot).unwrap().0.woken).unwrap();
            panic!("the test's own, under a place's mutex");
        });
        assert!(died.join().is_err());
        let r = waiter.join().unwrap();
        // The broadcast is the panicking thread's, and nobody makes a second one.
        to.send((r, waits.pool.broadcast_count(), h.waits.session().map(drop)))
    });
    let (r, broadcasts, later) = from
        .recv_timeout(Duration::from_secs(20))
        .expect("the waiter returns");
    let stopped = Err(TxnError::Stopped(ENGINE_INVARIANT));
    assert_eq!((&r, broadcasts, &later), (&stopped, 1, &stopped));
}

#[test]
fn t_wait_poison_by_a_panic_under_the_graph() {
    panics(true);
}

#[test]
fn t_wait_poison_by_a_panic_under_the_place() {
    panics(false);
}

/// A test's own `Waiters` in the broadcast: what it saw when it was woken.
struct Sees(
    Arc<Waits<MemEnv, StdPrimitives>>,
    std::sync::Mutex<Vec<(bool, bool)>>,
);

impl Waiters for Sees {
    fn wake(&self) {
        // Marked already, and the mutex let go: a poisoned one is refused at once, a held one
        // blocks.
        let marked = self.0.pool.poison().class().is_some();
        let free = !matches!(self.0.graph.try_lock(), Ok(None));
        self.1.lock().unwrap().push((marked, free));
    }
}

/// A panic under the graph's mutex makes the mark before it broadcasts (B-2b-A-F2): the probe
/// is woken by the broadcast itself.
#[test]
fn a_panic_marks_before_it_broadcasts() {
    let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 1, 1);
    let sees = Arc::new(Sees(Arc::clone(&waits), std::sync::Mutex::new(Vec::new())));
    waits
        .pool
        .join_broadcast(Joiner::Wal, Arc::clone(&sees) as Arc<dyn Waiters>)
        .unwrap();
    let dies = Arc::clone(&waits);
    assert!(
        std::thread::spawn(move || {
            let _h = dies.hold(&dies.graph).unwrap();
            panic!("the test's own, under the graph's mutex");
        })
        .join()
        .is_err()
    );
    assert_eq!(*sees.1.lock().unwrap(), [(true, true)]);
}

/// [`StdPrimitives`] with one difference, for tests of the order of `Held`'s drops: a guard,
/// once it has let its mutex go, calls the hook of the dropping thread. So a test sees the
/// store's mark at the release itself. A thread blocked on that mutex cannot: the release and
/// the next drop are a few instructions apart, and no schedule of the harness may panic.
/// Card B-2b-C's tests of `Both`'s order use it too, and card B-1c-D's of a lost section's.
pub(crate) struct Released;

/// A guard of [`Released`]: the platform's, then the hook.
pub(crate) struct Then<'a, T: Send + 'a>(Option<std::sync::MutexGuard<'a, T>>);

/// What runs on this thread after a guard of [`Released`] has let its mutex go: it gets the
/// name of the type the mutex held, as `type_name` gives it, so that a test can tell one
/// release from another.
pub(crate) type After = Box<dyn FnMut(&'static str)>;

thread_local! {
    /// The hook of the thread for the guards of [`Released`], if it has one.
    pub(crate) static AFTER: RefCell<Option<After>> = const { RefCell::new(None) };
}

impl<T: Send> Deref for Then<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0.as_deref().unwrap()
    }
}

impl<T: Send> DerefMut for Then<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.0.as_deref_mut().unwrap()
    }
}

impl<T: Send> Drop for Then<'_, T> {
    fn drop(&mut self) {
        // A guard whose mutex the wait has taken is no release.
        if self.0.take().is_some() {
            AFTER.with(|hook| {
                if let Some(hook) = hook.borrow_mut().as_mut() {
                    hook(std::any::type_name::<T>());
                }
            });
        }
    }
}

impl Primitives for Released {
    type RawMutex<T: Send> = <StdPrimitives as Primitives>::RawMutex<T>;
    type RawGuard<'a, T: Send + 'a> = Then<'a, T>;
    type RawCondvar = <StdPrimitives as Primitives>::RawCondvar;
    type RawAtomicU64 = <StdPrimitives as Primitives>::RawAtomicU64;
    type RawRwCell<T: Send + Sync> = <StdPrimitives as Primitives>::RawRwCell<T>;
    type RawReadGuard<'a, T: Send + Sync + 'a> = <StdPrimitives as Primitives>::RawReadGuard<'a, T>;
    type RawWriteGuard<'a, T: Send + Sync + 'a> =
        <StdPrimitives as Primitives>::RawWriteGuard<'a, T>;

    fn mutex_new<T: Send>(value: T) -> Self::RawMutex<T> {
        StdPrimitives::mutex_new(value)
    }

    fn mutex_lock<T: Send>(m: &Self::RawMutex<T>) -> Result<Self::RawGuard<'_, T>, Poisoned> {
        StdPrimitives::mutex_lock(m).map(|guard| Then(Some(guard)))
    }

    fn mutex_try_lock<T: Send>(
        m: &Self::RawMutex<T>,
    ) -> Result<Option<Self::RawGuard<'_, T>>, Poisoned> {
        StdPrimitives::mutex_try_lock(m).map(|guard| guard.map(|guard| Then(Some(guard))))
    }

    fn condvar_new() -> Self::RawCondvar {
        StdPrimitives::condvar_new()
    }

    fn condvar_wait<'a, T: Send>(
        c: &Self::RawCondvar,
        mut g: Self::RawGuard<'a, T>,
    ) -> Result<Self::RawGuard<'a, T>, Poisoned> {
        let held = g.0.take().unwrap();
        drop(g);
        StdPrimitives::condvar_wait(c, held).map(|guard| Then(Some(guard)))
    }

    fn condvar_wait_timeout<'a, T: Send>(
        c: &Self::RawCondvar,
        mut g: Self::RawGuard<'a, T>,
        left: Duration,
    ) -> Result<(Self::RawGuard<'a, T>, WaitEnd), Poisoned> {
        let held = g.0.take().unwrap();
        drop(g);
        StdPrimitives::condvar_wait_timeout(c, held, left)
            .map(|(guard, end)| (Then(Some(guard)), end))
    }

    fn condvar_notify_one(c: &Self::RawCondvar) {
        StdPrimitives::condvar_notify_one(c);
    }

    fn condvar_notify_all(c: &Self::RawCondvar) {
        StdPrimitives::condvar_notify_all(c);
    }

    fn atomic_u64_new(v: u64) -> Self::RawAtomicU64 {
        StdPrimitives::atomic_u64_new(v)
    }

    fn atomic_u64_load(a: &Self::RawAtomicU64) -> u64 {
        StdPrimitives::atomic_u64_load(a)
    }

    fn atomic_u64_store(a: &Self::RawAtomicU64, v: u64) {
        StdPrimitives::atomic_u64_store(a, v);
    }

    fn atomic_u64_fetch_add(a: &Self::RawAtomicU64, v: u64) -> u64 {
        StdPrimitives::atomic_u64_fetch_add(a, v)
    }

    fn atomic_u64_fetch_sub(a: &Self::RawAtomicU64, v: u64) -> u64 {
        StdPrimitives::atomic_u64_fetch_sub(a, v)
    }

    fn atomic_u64_compare_exchange(
        a: &Self::RawAtomicU64,
        current: u64,
        new: u64,
    ) -> Result<u64, u64> {
        StdPrimitives::atomic_u64_compare_exchange(a, current, new)
    }

    fn rwcell_new<T: Send + Sync>(value: T) -> Self::RawRwCell<T> {
        StdPrimitives::rwcell_new(value)
    }

    fn rwcell_try_read<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawReadGuard<'_, T>>, Poisoned> {
        StdPrimitives::rwcell_try_read(c)
    }

    fn rwcell_try_write<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawWriteGuard<'_, T>>, Poisoned> {
        StdPrimitives::rwcell_try_write(c)
    }

    fn yield_now() {
        StdPrimitives::yield_now();
    }
}

/// A panic under one of this module's mutexes makes the mark before it lets the mutex go
/// (I-FAIL-STOP). [`Released`]'s hook looks at the mark at the release itself.
#[test]
fn a_release_follows_the_mark() {
    let waits: Arc<Waits<MemEnv, Released>> = waits(Arc::new(MemEnv::new(7)), 1, 1);
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (dies, looks) = (Arc::clone(&waits), Arc::clone(&seen));
    let died = std::thread::spawn(move || {
        let pool = Arc::clone(&dies.pool);
        AFTER.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |_held: &'static str| {
                looks.lock().unwrap().push(pool.poison().class().is_some());
            }));
        });
        let _held = dies.hold(&dies.graph).unwrap();
        panic!("the test's own, under the graph's mutex");
    });
    assert!(died.join().is_err());
    let seen = seen.lock().unwrap();
    assert!(!seen.is_empty(), "the hook did not run");
    assert!(
        seen.iter().all(|marked| *marked),
        "a mutex was let go before the mark: {seen:?}"
    );
}

/// The clock's next step reaches `want`, once `parked` waits have a deadline.
pub(crate) fn step(env: &ModelEnv, parked: usize, want: Duration) -> Said {
    env.await_waiting(parked)?;
    let at = env.step()?;
    if at == Some(want) {
        return Ok(());
    }
    Err(format!("the clock went to {at:?}, not to {want:?}"))
}

fn lock_timeout<P: Primitives>(search: Duration) -> Said {
    let (env, [mut w, mut h]) = model::<P, 2>(2);
    let (clock, on) = (Arc::clone(&env), Arc::clone(h.owner()));
    let waiting = Arc::clone(w.owner());
    let waiter = Shuttle::spawn(move || {
        let r = until_ended(&mut w, acquire(Some(ms(100)), search), &on);
        (r, clock.now(), w)
    });
    if search < ms(100) {
        step(&env, 1, search)?;
    }
    step(&env, 1, ms(100))?;
    let (r, at, mut w) = Shuttle::join(waiter)?;
    expect("the waiter", r, Err(TxnError::LockTimeout))?;
    if at != ms(100) {
        return Err(format!("it returned at {at:?}"));
    }
    // It waits for nobody now.
    let back = Shuttle::spawn(move || {
        let r = until_ended(&mut h, acquire(None, NOW), &waiting);
        (r, h)
    });
    w.end().map_err(text)?;
    expect("the holder", Shuttle::join(back)?.0, Ok(()))
}

#[test]
fn t_park_timed_a_lock_timeout() {
    // The search falls due after `lock_timeout`, or before it, and finds nothing.
    for search in [ms(500), ms(40)] {
        run("t_park_timed (a)", PCT, move || {
            lock_timeout::<Shuttle>(search)
        });
    }
}

#[test]
#[ignore = "every schedule"]
fn t_park_timed_a_every_schedule() {
    // Not the case with a search on the way: the suite samples it, and `one_victim` and (b) go
    // through a search's schedules.
    run("t_park_timed (a)", EVERY, || lock_timeout::<Fewer>(ms(500)));
}

#[test]
fn t_park_timed_a_keeps_its_deadline() {
    run("t_park_timed (a), woken on the way", PCT, || {
        let (env, [mut w, mut h]) = model::<Shuttle, _>(2);
        let on = Arc::clone(h.owner());
        let waiter =
            Shuttle::spawn(move || (until_ended(&mut w, acquire(Some(ms(100)), NEVER), &on), w));
        env.await_waiting(1)?;
        let clock = Arc::clone(&env);
        let bumps = Shuttle::spawn(move || {
            clock.sleep(ms(50));
            h.unblocked().map(|()| h)
        });
        step(&env, 2, ms(50))?;
        let _h = Shuttle::join(bumps)?.map_err(text)?;
        step(&env, 1, ms(100))?;
        let (r, _w) = Shuttle::join(waiter)?;
        expect("the waiter", r, Err(TxnError::LockTimeout))
    });
}

/// In the `small` form the second member begins once the first is parked, and its own search is
/// due later. That leaves out how their first steps mix, and two searches due at once: both are
/// in `one_victim`.
fn deadlock_timeout<P: Primitives>(small: bool) -> Said {
    let (env, all) = model::<P, 2>(2);
    let mut nexts: Vec<_> = all.iter().map(|s| Arc::clone(s.owner())).collect();
    nexts.rotate_left(1);
    let mut members = Vec::new();
    let due = [ms(100), if small { ms(500) } else { ms(100) }];
    for ((session, next), due) in all.into_iter().zip(nexts).zip(due) {
        let clock = Arc::clone(&env);
        members.push(Shuttle::spawn(move || member(&clock, session, &next, due)));
        if small {
            env.await_waiting(members.len())?;
        }
    }
    step(&env, 2, ms(100))?;
    let mut done = Vec::new();
    for member in members {
        done.push(Shuttle::join(member)??);
    }
    if let Some((_, _, at)) = done.iter().find(|(_, _, at)| *at < ms(100)) {
        return Err(format!("a member returned at {at:?}"));
    }
    let victims = done.iter().filter(|(_, victim, _)| *victim).count();
    if victims == 1 {
        return Ok(());
    }
    Err(format!("{victims} members got 40P01"))
}

#[test]
fn t_park_timed_b_deadlock_timeout() {
    run("t_park_timed (b)", PCT, || {
        deadlock_timeout::<Shuttle>(false)
    });
}

#[test]
#[ignore = "every schedule"]
fn t_park_timed_b_every_schedule() {
    run("t_park_timed (b)", EVERY, || {
        deadlock_timeout::<Fewer>(true)
    });
}

#[test]
fn t_park_timed_c_a_waiter_that_others_wake_still_searches() {
    run("t_park_timed (c)", PCT, || {
        let (env, [mut w1, mut w2, mut third]) = model::<Shuttle, _>(3);
        let [o1, o2, o3] = [&w1, &w2, &third].map(|s| Arc::clone(s.owner()));
        let waits = Arc::clone(&w1.waits);
        let first = Arc::clone(&o1);
        let second =
            Shuttle::spawn(move || (until_ended(&mut w2, acquire(None, ms(100)), &first), w2));
        step(&env, 1, ms(100))?;
        // Its search has run, and found nothing.
        while waits.on_graph(|g| Ok(g.searches())).map_err(text)? == 0 {
            yield_now::<Shuttle>();
        }
        let clock = Arc::clone(&env);
        let closes = Shuttle::spawn(move || {
            let mut acquire = acquire(None, ms(100));
            let r = loop {
                let on: Vec<Blocker<_>> = [&o2, &o3].iter().filter_map(|o| o.blocker()).collect();
                if let Err(e) = w1.wait_for(&mut acquire, &on) {
                    break e;
                }
            };
            let at = clock.now();
            w1.end().map(|()| (r, at, w1))
        });
        env.await_waiting(1)?;
        let clock = Arc::clone(&env);
        let bumps = Shuttle::spawn(move || {
            for _ in 0..2 {
                clock.sleep(ms(50));
                third.unblocked()?;
            }
            Ok::<_, TxnError>(third)
        });
        step(&env, 2, ms(150))?;
        step(&env, 2, ms(200))?;
        // Nothing moves the clock any more, so a search that is due later never comes.
        let (r, at, _w1) = Shuttle::join(closes)?.map_err(text)?;
        if (&r, at) != (&TxnError::Deadlock, ms(200)) {
            return Err(format!("{r:?} at {at:?}"));
        }
        let _third = Shuttle::join(bumps)?.map_err(text)?;
        let (r, _w2) = Shuttle::join(second)?;
        expect("the other member", r, Ok(()))
    });
}

/// On real threads and within a time limit: each of these waits returns at once in a correct
/// build, and one that does not is a failure by name.
#[test]
fn what_a_session_is_refused() {
    in_time("what_a_session_is_refused", || {
        let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 2, 1);
        let [mut a, b] = sessions(&waits);
        assert_eq!(a.begin().err(), Some(TxnError::Begun));
        assert_eq!(waits.session().err(), Some(TxnError::TooManySessions));
        let again = Waits::new(Arc::clone(&waits.env), Arc::clone(&waits.pool), 1, 1);
        assert!(matches!(again, Err(TxnError::Limits(_))));
        for (sessions, places) in [(0, 1), (1, 0), (u32::MAX, 1)] {
            let r = Waits::new(
                Arc::clone(&waits.env),
                Arc::clone(&waits.pool),
                sessions,
                places,
            );
            assert!(matches!(r, Err(TxnError::Limits(_))));
        }

        // Without memory for its edges nobody waits, and nothing is left behind.
        let mut poor = Acquire::new(None, NEVER, &memory(0));
        let on = [b.owner().blocker().unwrap()];
        assert_eq!(a.wait_for(&mut poor, &on).unwrap_err().sqlstate(), "53200");
        assert_eq!(waits.on_graph(|g| Ok(g.waiters(b.slot))), Ok(0));
        // Nobody to wait for is nothing to wait for.
        assert_eq!(a.wait_for(&mut acquire(None, NEVER), &[]), Ok(()));

        // A session that goes ends its transaction and gives its slot back.
        let owner = Arc::clone(b.owner());
        drop(b);
        assert!(owner.has_ended() && owner.blocker().is_none());
        assert_eq!(a.wait_for(&mut acquire(None, NEVER), &on), Ok(()));
        a.end().unwrap();
        a.end().unwrap();
        a.begin().unwrap();
        let _b = waits.session().unwrap();
        assert_eq!(waits.pool.poison().class(), None);
    });
}

/// The order of the answers at the end of a wait (C-T0 §6.3 step 3): the poison, a cycle, the
/// cancel, and then 55P03 (B-2b-A-F2).
#[test]
fn order_of_errors() {
    run("order", PCT, || {
        let (env, [mut a, b]) = model::<Shuttle, _>(2);
        let on = Arc::clone(b.owner());
        let waiter = Shuttle::spawn(move || {
            let mut late = acquire(Some(ms(1)), NEVER);
            let r = a.wait_for(&mut late, &[on.blocker().unwrap()]);
            (r, late, on, a)
        });
        step(&env, 1, ms(1))?;
        let (r, mut late, on, mut a) = Shuttle::join(waiter)?;
        expect("late", r, Err(TxnError::LockTimeout))?;
        a.canceller().cancel(Cancel::Request).map_err(text)?;
        let r = a.wait_for(&mut late, &[on.blocker().unwrap()]);
        expect(
            "late and cancelled",
            r,
            Err(TxnError::Canceled(Cancel::Request)),
        )?;
        a.waits.pool.poison().mark(ENGINE_INVARIANT);
        let r = a.wait_for(&mut late, &[on.blocker().unwrap()]);
        expect("and poisoned", r, Err(TxnError::Stopped(ENGINE_INVARIANT)))
    });
}

#[test]
fn the_causes_of_a_cancel_have_the_errors_of_postgresql() {
    let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 1, 1);
    let [a] = sessions(&waits);
    for (why, state) in [
        (Cancel::Request, "57014"),
        (Cancel::StatementTimeout, "57014"),
        (Cancel::TransactionTimeout, "25P04"),
        (Cancel::IdleInTransaction, "25P03"),
    ] {
        a.canceller().cancel(why).unwrap();
        let e = a.check_cancelled().unwrap_err();
        assert_eq!((&e, e.sqlstate()), (&TxnError::Canceled(why), state));
        a.clear_cancelled();
    }
}

/// `Shuttle` in every call but one (S-STORE §15, SF-B9: a backend does under the harness what a
/// test there must not panic for). Once a test has armed it in the current execution, the `n`th
/// take of the graph's mutex from then on marks the store first, as a poisoner does that ran
/// between two takes of it, and then takes the mutex as `Shuttle` does. `type_name` finds the
/// graph's mutex, as the store's `TablePoison` does the page table's.
struct Arm;

/// What is armed: the takes of the graph's mutex still to count, and what marks the store at
/// the next.
type Armed = Option<(usize, Box<dyn Fn()>)>;

thread_local! {
    /// What is armed in this execution. The harness runs an execution's tasks on one thread.
    static ARMED: Cell<Armed> = const { Cell::new(None) };
}

/// The name `std::any::type_name` gives the graph.
const GRAPH: &str = "nucleus_txn::wait::graph::Graph";

impl Arm {
    /// The execution's first line: nothing is armed.
    fn disarm() {
        ARMED.with(|armed| armed.set(None));
    }

    /// From now on, in this execution: the `n`th take of the graph's mutex marks the store
    /// first, by `marks`.
    fn arm(n: usize, marks: impl Fn() + 'static) {
        ARMED.with(|armed| armed.set(Some((n, Box::new(marks)))));
    }

    /// Whether this take of a mutex holding `T` is the one: it marks the store then.
    fn marks<T: ?Sized>() -> bool {
        if type_name::<T>() != GRAPH {
            return false;
        }
        match ARMED.with(Cell::take) {
            Some((0, marks)) => {
                marks();
                true
            }
            Some((n, marks)) => {
                ARMED.with(|armed| armed.set(Some((n - 1, marks))));
                false
            }
            None => false,
        }
    }
}

impl Primitives for Arm {
    type RawMutex<T: Send> = <Shuttle as Primitives>::RawMutex<T>;
    type RawGuard<'a, T: Send + 'a> = <Shuttle as Primitives>::RawGuard<'a, T>;
    type RawCondvar = <Shuttle as Primitives>::RawCondvar;
    type RawAtomicU64 = <Shuttle as Primitives>::RawAtomicU64;
    type RawRwCell<T: Send + Sync> = <Shuttle as Primitives>::RawRwCell<T>;
    type RawReadGuard<'a, T: Send + Sync + 'a> = <Shuttle as Primitives>::RawReadGuard<'a, T>;
    type RawWriteGuard<'a, T: Send + Sync + 'a> = <Shuttle as Primitives>::RawWriteGuard<'a, T>;

    fn mutex_new<T: Send>(value: T) -> Self::RawMutex<T> {
        Shuttle::mutex_new(value)
    }

    fn mutex_lock<T: Send>(m: &Self::RawMutex<T>) -> Result<Self::RawGuard<'_, T>, Poisoned> {
        Self::marks::<T>();
        Shuttle::mutex_lock(m)
    }

    fn mutex_try_lock<T: Send>(
        m: &Self::RawMutex<T>,
    ) -> Result<Option<Self::RawGuard<'_, T>>, Poisoned> {
        Shuttle::mutex_try_lock(m)
    }

    fn condvar_new() -> Self::RawCondvar {
        Shuttle::condvar_new()
    }

    fn condvar_wait<'a, T: Send>(
        c: &Self::RawCondvar,
        g: Self::RawGuard<'a, T>,
    ) -> Result<Self::RawGuard<'a, T>, Poisoned> {
        Shuttle::condvar_wait(c, g)
    }

    fn condvar_wait_timeout<'a, T: Send>(
        c: &Self::RawCondvar,
        g: Self::RawGuard<'a, T>,
        left: Duration,
    ) -> Result<(Self::RawGuard<'a, T>, WaitEnd), Poisoned> {
        Shuttle::condvar_wait_timeout(c, g, left)
    }

    fn condvar_notify_one(c: &Self::RawCondvar) {
        Shuttle::condvar_notify_one(c);
    }

    fn condvar_notify_all(c: &Self::RawCondvar) {
        Shuttle::condvar_notify_all(c);
    }

    fn atomic_u64_new(v: u64) -> Self::RawAtomicU64 {
        Shuttle::atomic_u64_new(v)
    }

    fn atomic_u64_load(a: &Self::RawAtomicU64) -> u64 {
        Shuttle::atomic_u64_load(a)
    }

    fn atomic_u64_store(a: &Self::RawAtomicU64, v: u64) {
        Shuttle::atomic_u64_store(a, v);
    }

    fn atomic_u64_fetch_add(a: &Self::RawAtomicU64, v: u64) -> u64 {
        Shuttle::atomic_u64_fetch_add(a, v)
    }

    fn atomic_u64_fetch_sub(a: &Self::RawAtomicU64, v: u64) -> u64 {
        Shuttle::atomic_u64_fetch_sub(a, v)
    }

    fn atomic_u64_compare_exchange(
        a: &Self::RawAtomicU64,
        current: u64,
        new: u64,
    ) -> Result<u64, u64> {
        Shuttle::atomic_u64_compare_exchange(a, current, new)
    }

    fn rwcell_new<T: Send + Sync>(value: T) -> Self::RawRwCell<T> {
        Shuttle::rwcell_new(value)
    }

    fn rwcell_try_read<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawReadGuard<'_, T>>, Poisoned> {
        Shuttle::rwcell_try_read(c)
    }

    fn rwcell_try_write<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawWriteGuard<'_, T>>, Poisoned> {
        Shuttle::rwcell_try_write(c)
    }

    fn yield_now() {
        Shuttle::yield_now();
    }
}

/// The poison comes before a cycle that was found (C-T0 §6.3 step 3): a mark that falls between
/// a member's search and its last look gives the poison's error, and not 40P01 (B-2b-A-F2).
/// [`Arm`] places the mark before the finder's take of the graph's mutex for its search: the
/// park before it has looked at the poison already, and the finder's last look is still to
/// come. So the mark falls there in every schedule.
#[test]
fn a_cycle_found_gives_way_to_the_poison() {
    // Sampled: the fixture's every schedule is more than the harness's cap (its search reached
    // 100,000 executions without ending), and the mark falls where it does in each of them.
    run("a cycle, then the poison", PCT, || {
        Arm::disarm();
        let (env, [mut b, mut c]) = model::<Arm, 2>(2);
        let waits = Arc::clone(&b.waits);
        // `c` waits for `b` through `wait_for`, with a long time to its own search.
        let (on_b, on_c) = (Arc::clone(b.owner()), Arc::clone(c.owner()));
        let other =
            Shuttle::spawn(move || (until_ended(&mut c, acquire(None, ms(10_000)), &on_b), c));
        // It is parked, so its edge is in: the clock says so, and no thread spins.
        env.await_waiting(1)?;
        // `b` then waits for `c`, and searches at once: it finds their cycle. The mark is made
        // before its next take of the graph's mutex, the search's: the park has looked at the
        // poison already, and the finder's last look is still to come.
        let marks = Arc::clone(&waits);
        Arm::arm(1, move || {
            marks.pool.poison().mark(ENGINE_INVARIANT);
        });
        let finder = Shuttle::spawn(move || (until_ended(&mut b, acquire(None, NOW), &on_c), b));
        expect(
            "the finder",
            Shuttle::join(finder)?.0,
            Err(TxnError::Stopped(ENGINE_INVARIANT)),
        )?;
        waits.pool.broadcast();
        expect(
            "the other member",
            Shuttle::join(other)?.0,
            Err(TxnError::Stopped(ENGINE_INVARIANT)),
        )
    });
}

proptest! {
    /// The intrusive lists and the search against a plain set of edges.
    #[test]
    fn the_graph_is_a_set_of_edges(
        steps in prop::collection::vec((0u32..6, prop::collection::vec(0u32..6, 0..4), 0u8..3), 1..60)
    ) {
        let memory = memory(1 << 20);
        let (mut graph, mut plain) = (Graph::new(6), BTreeSet::new());
        let mut waiting = BTreeSet::new();
        for (slot, to, what) in steps {
            match what {
                0 if waiting.insert(slot) => {
                    let mut edges = List::new(&memory);
                    for to in to.into_iter().filter(|to| *to != slot) {
                        edges.push(Edge::to(to)).unwrap();
                        plain.insert((slot, to));
                    }
                    graph.insert(slot, edges).unwrap();
                }
                0 | 1 => {
                    prop_assert_eq!(graph.remove(slot).unwrap().is_some(), waiting.remove(&slot));
                    plain.retain(|(from, _)| *from != slot);
                }
                _ => {
                    let mut woken = BTreeSet::new();
                    graph.unblock(slot, |w| { woken.insert(w); }).unwrap();
                    let want = plain.iter().filter(|(_, to)| *to == slot).map(|(from, _)| *from);
                    prop_assert_eq!(woken, want.collect());
                    plain.retain(|(_, to)| *to != slot);
                }
            }
            for from in 0..6 {
                let mut reached = BTreeSet::new();
                let mut todo = vec![from];
                while let Some(at) = todo.pop() {
                    let next = plain.iter().filter(|(f, _)| *f == at).map(|(_, to)| *to);
                    todo.extend(next.filter(|to| reached.insert(*to)));
                }
                prop_assert_eq!(graph.on_cycle(from).unwrap(), reached.contains(&from));
            }
        }
    }
}
