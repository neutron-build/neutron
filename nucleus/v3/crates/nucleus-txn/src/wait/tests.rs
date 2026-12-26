//! The tests of C-T0 §6.3 for card B-2b-A. They are in the crate since two of them panic while
//! they hold one of its mutexes.
//!
//! A holder here is a session's owner that the test ends or bumps, as the lock tables will.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::mpsc::channel;
use std::time::Duration;

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_mem::{Account, Capped, List};
use nucleus_store::buf::{Pool, PoolConfig};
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

const NEVER: Duration = Duration::from_secs(1 << 30);
const NOW: Duration = Duration::ZERO;
const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// The harness's PCT preset with room for the broadcast's walk over the pool.
const PCT: Bounds = Bounds {
    explore: Explore::Pct {
        seed: 0xB2B0_0001,
        depth: 3,
        executions: FLOOR_EXECUTIONS,
    },
    max_steps: 100_000,
};

/// For a scenario whose every schedule is more than a suite's run has time for. It passes only if
/// the search ends. The suite samples the same scenario.
const EVERY: Bounds = Bounds {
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
struct Fewer;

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

type Said = Result<(), String>;

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn memory(cap: usize) -> Arc<dyn Account> {
    Capped::new(cap, None)
}

fn acquire(lock_timeout: Option<Duration>, deadlock_timeout: Duration) -> Acquire {
    Acquire::new(lock_timeout, deadlock_timeout, &memory(1 << 20))
}

fn waits<E: Env, P: Primitives>(env: Arc<E>, sessions: u32, places: u32) -> Arc<Waits<E, P>> {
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
fn sessions<E: Env, P: Primitives, const N: usize>(waits: &Arc<Waits<E, P>>) -> [Session<E, P>; N] {
    std::array::from_fn(|_| {
        let mut session = waits.session().unwrap();
        session.begin().unwrap();
        session
    })
}

fn model<P: Primitives, const N: usize>(places: u32) -> (Arc<ModelEnv>, [Session<ModelEnv, P>; N]) {
    let env = ModelEnv::new();
    let waits = waits(Arc::clone(&env), N as u32, places);
    (env, sessions(&waits))
}

/// Wait for `on` until it has ended, as an acquire does that finds the same holder each time.
fn until_ended<E: Env, P: Primitives>(
    session: &mut Session<E, P>,
    mut acquire: Acquire,
    on: &Arc<Owner<P>>,
) -> Result<(), TxnError> {
    while let Some(blocker) = on.blocker() {
        session.wait_for(&mut acquire, &[blocker])?;
    }
    Ok(())
}

fn run(name: &str, bounds: Bounds, body: impl Fn() -> Said + Send + Sync + 'static) {
    let report = check(bounds, body).unwrap_or_else(|f| panic!("{name}: {f}"));
    println!("{name}: {} executions", report.executions);
}

fn expect(what: &str, got: Result<(), TxnError>, want: Result<(), TxnError>) -> Said {
    if got == want {
        return Ok(());
    }
    Err(format!("{what}: {got:?}, not {want:?}"))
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

/// The clock's next step reaches `want`, once `parked` waits have a deadline.
fn step(env: &ModelEnv, parked: usize, want: Duration) -> Said {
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

#[test]
fn what_a_session_is_refused() {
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
