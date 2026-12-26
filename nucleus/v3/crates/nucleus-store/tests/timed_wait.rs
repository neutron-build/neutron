//! `t_timed_wait`: the sync layer's timed wait (card A-4c0-T Work 4;
//! S-STORE §15 "Timed waits", I-TIMED-WAIT; verdict S-XI, follow-up S-XI-F1
//! (a), (b), (d) and (e)).
//!
//! - **The harness form**, on the model clock of
//!   [`harness::clock::ModelEnv`]: `t_timed_wait_harness_steps`
//!   (I-TIMED-WAIT's text, with the second timed waiter of S-XI-F1 (d),
//!   which is what makes "a step below `D`" exist),
//!   `t_timed_wait_harness_notify`, `t_timed_wait_harness_ties` (S-XI-F1
//!   (b)) and `t_timed_wait_harness_sleep` (only a clock step moves the
//!   clock).
//! - **The rework** (verdict A-4c0-T): `t_timed_wait_harness_rewait`
//!   (RW-2 (a): TIMED-EARLY for a wait that begins after a clock step),
//!   `t_timed_wait_harness_notify_then_step` (RW-2 (b): TIMED-NOTIFY-LOST
//!   by a step that reaches the deadline after the notify, before the
//!   waiter returns), `t_timed_wait_harness_step_then_notify` (RW-2 (c): a
//!   notify that lands after the step reached the deadline, before the
//!   waiter returns) and `t_timed_wait_harness_no_clock` (RW-1: T1's
//!   misuse check).
//!   The two middle ones hold the wakes ([`harness::clock::ModelEnv`]'s
//!   T9): the model checker fills the window between a waiter's wake and
//!   its return by a scheduling choice, so a sampled run reaches it in
//!   some executions only, and a test that holds the wakes puts the second
//!   event inside it in every execution.
//! - **A-4c0-T-F1**, the rules of the backend that no test of the first
//!   pass reached: `t_timed_wait_harness_zero` (T2's zero wait),
//!   `t_timed_wait_harness_notify_untimed` (T4's `notify_one` beside an
//!   untimed waiter: alone, and with a timed waiter parked first),
//!   `t_timed_wait_harness_notify_one_timed` (T4: `notify_one` wakes the
//!   earliest-registered of two timed waiters and no other) and
//!   `t_timed_wait_harness_notify_all_timed` (T4: `notify_all` reaches
//!   both). The rework's exact checks also make every return say the same
//!   through `WaitEnd::timed_out()` as through its `WaitEnd`, and end with
//!   a step that finds nothing waiting.
//! - **A-4c0-T-F1's remainder** (the confirming verdict's OWN-3): T6's order
//!   inside T5, `t_timed_wait_harness_lock_order`: two timed waiters on one
//!   mutex, one registering while the other returns.
//! - **A-4c0-T-F2** (the GLM gate's verdict on that card): T6's order at the
//!   zero wait's own return, `t_timed_wait_harness_zero_lock_order`: a
//!   waiter of zero and a timed waiter on one mutex, explored exhaustively;
//!   and at the return of a wait that a notify ended (verdict A-4c0-T-F3,
//!   NIT-3), `t_timed_wait_harness_woken_lock_order`.
//! - **The OS-thread form**, on `StdPrimitives` with `StdEnv` (unix only):
//!   `t_timed_wait_os_timeout` and `t_timed_wait_os_notify`.
//! - **F8 and F5**: `sync_condvar_timed_poison_std` and
//!   `sync_condvar_timed_poison_model`, a mutex poisoned while a thread
//!   waits on it in a timed wait (the NIT of verdict S-XI).
//!
//! In every harness case main is the clock thread. Only the OS-thread form
//! and the `std` poison case wait on the platform clock, and only the
//! OS-thread form reads it and runs a watchdog: a wait of `d` that has not
//! returned by `max(10 d, WATCHDOG_FLOOR)` fails its test. That bound is on
//! failure only, and the watchdog is `Receiver::recv_timeout`, which is not
//! the sync layer under test.
//!
//! TIMED-EARLY (a wait returns timed-out before its deadline), TIMED-NEVER
//! (a wait never times out) and TIMED-NOTIFY-LOST (a notify during a timed
//! wait is not seen until the deadline) fail these tests (card A-4c0-T,
//! Mutation evidence); OWN-3 (T5 takes `m` back before releasing the clock's
//! mutex: T6 inverted) fails `t_timed_wait_harness_lock_order` by a deadlock
//! (card A-4c0-T-F1; verdict A-4c0-T); T6-ZERO-INVERTED (the zero wait takes
//! `m` back under the clock's mutex) fails
//! `t_timed_wait_harness_zero_lock_order` by a deadlock in every run (card
//! A-4c0-T-F2; verdict A-4c0-T-F1); OWN3-WOKEN-ONLY (OWN-3 on the notified
//! ending alone) fails `t_timed_wait_harness_woken_lock_order` likewise.
//!
//! Every helper returns `Result`: the workspace lints deny `unwrap`, `expect`
//! and `panic!` outside `#[test]` functions.

use nucleus_store_testkit as harness;

use std::sync::Arc;
use std::time::Duration;

use harness::clock::ModelEnv;
use harness::{Class, EXHAUSTIVE, EXHAUSTIVE_CAP, Harness, PCT, RANDOM, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::sync::{Condvar, Mutex, WaitEnd};

#[cfg(unix)]
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::mpsc::{Receiver, Sender, channel};

#[cfg(unix)]
use nucleus_env::{Env, StdEnv};
#[cfg(unix)]
use nucleus_store::sync::StdPrimitives;

/// The floor of the OS form's watchdog (S-XI-F1 (e)): a wait of `d` that has
/// not returned by `max(10 d, WATCHDOG_FLOOR)` fails its test. The floor is
/// seconds, since `10 d` of a small `d` is below the wake lateness a loaded
/// host adds to a correct build (verdict S-XI measured 337.7 ms).
const WATCHDOG_FLOOR: Duration = Duration::from_secs(60);

/// The OS form's waits: 1 ms, 100 ms and 1 s.
#[cfg(unix)]
const OS_WAITS: [Duration; 3] = [
    Duration::from_millis(1),
    Duration::from_millis(100),
    Duration::from_secs(1),
];

/// The OS form's notify case: `W` waits for this long, and `N` notifies it.
#[cfg(unix)]
const NOTIFY_LEFT: Duration = Duration::from_secs(60);

/// 4.1: `A`'s wait, whose deadline is `D`.
const A_LEFT: Duration = Duration::from_millis(10);
/// 4.1: `B`'s wait, the deadline below `D` that makes a step below `D`
/// exist (S-XI-F1 (d)).
const B_LEFT: Duration = Duration::from_millis(4);
/// 4.2 and 4.7's model form: the notified waiter's wait.
const NOTIFY_D: Duration = Duration::from_millis(10);
/// 4.3: the one deadline of the two tied waiters.
const TIED: Duration = Duration::from_millis(6);
/// 4.4: how long `S` sleeps.
const SLEEP_D: Duration = Duration::from_millis(5);
/// RW-2 (a): the second wait of the waiter that waits again. It begins once
/// the first step has moved the clock to 4 ms, so its deadline is 14 ms.
const AGAIN_LEFT: Duration = Duration::from_millis(10);
/// RW-1: T1's text in `Shuttle::condvar_wait_timeout`
/// (`nucleus-store-testkit`), which the no-clock case pins.
const NO_CLOCK: &str =
    "a Shuttle timed wait with no live clock: ModelEnv::new() runs inside the execution first (T1)";

/// A check that answers with its text instead of panicking.
fn require(condition: bool, what: impl Into<String>) -> Result<(), String> {
    if condition { Ok(()) } else { Err(what.into()) }
}

// ------------------------------------------------------- the harness form

/// A waiter of `left` on `c` (card A-4c0-T Work 4): locks the shared mutex,
/// reads the clock, calls `c.wait_timeout(guard, left)`, reads the clock
/// again under the returned guard and releases. Answers how the wait ended
/// and the two reads.
fn waiter(
    env: &ModelEnv,
    mutex: &Mutex<Shuttle, ()>,
    c: &Condvar<Shuttle>,
    left: Duration,
) -> Result<(WaitEnd, Duration, Duration), String> {
    let guard = mutex
        .lock()
        .map_err(|e| format!("the waiter's lock answered {e:?}"))?;
    let before = env.now();
    let (end, after) = {
        let (_guard, end) = c
            .wait_timeout(guard, left)
            .map_err(|e| format!("the waiter's timed wait answered {e:?}"))?;
        (end, env.now())
    };
    Ok((end, before, after))
}

/// Two waiters of one mutex, each on a condition variable of its own.
type Pair = (Mutex<Shuttle, ()>, Condvar<Shuttle>, Condvar<Shuttle>);

/// One waiter of one mutex, on its one condition variable.
type One = (Mutex<Shuttle, ()>, Condvar<Shuttle>);

/// What `waiter` answers, with what the test requires of it.
type Waited = (WaitEnd, Duration, Duration);

/// Whether a waiter ended as the tests require of a waiter that is timed
/// out by a step: `TimedOut`, with the clock at zero when it registered and
/// at least `left` when it returned.
fn timed_out_at(waited: &Waited, left: Duration, who: &str) -> Result<(), String> {
    let (end, before, after) = waited;
    require(
        *end == WaitEnd::TimedOut && *before == Duration::ZERO && *after >= left,
        format!(
            "{who} ended {end:?} with the clock at {before:?} before and {after:?} after, \
             where TimedOut, zero and at least {left:?} are required"
        ),
    )
}

/// Whether a waiter ended exactly as a test requires: with the `WaitEnd`
/// `end`, the clock at `before` when it registered and at `after` when it
/// returned. The tests that use it state the three exactly, because between
/// a waiter's registration and its return only the steps the test names can
/// move the clock. The return's `timed_out()` must also say the same as its
/// `WaitEnd`: `Woken` is not timed out, and `TimedOut` is.
fn ended(
    waited: &Waited,
    end: WaitEnd,
    before: Duration,
    after: Duration,
    who: &str,
) -> Result<(), String> {
    let (got, got_before, got_after) = *waited;
    require(
        (got, got_before, got_after) == (end, before, after),
        format!(
            "{who} ended {got:?} with the clock at {got_before:?} before and {got_after:?} after, \
             where {end:?}, {before:?} and {after:?} are required"
        ),
    )?;
    require(
        got.timed_out() == (got == WaitEnd::TimedOut),
        format!(
            "{who}'s return {got:?} says timed_out() is {}, where {} is required",
            got.timed_out(),
            got == WaitEnd::TimedOut
        ),
    )
}

/// 4.1's scenario, I-TIMED-WAIT's harness form (S-XI-F1 (d) and (a)): `A`
/// waits 10 ms on `ca` and `B` waits 4 ms on `cb`. Main waits until both
/// are parked, steps the clock twice, and reads the clock before the first
/// step and after each.
fn steps() -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<Pair> = Arc::new((Mutex::new(()), Condvar::new(), Condvar::new()));
    let a = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.1, A_LEFT)
    });
    let b = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.2, B_LEFT)
    });
    env.await_waiting(2)?;
    let before_s1 = env.now();
    let s1 = env.step()?;
    let after_s1 = env.now();
    let s2 = env.step()?;
    let after_s2 = env.now();
    let a = Shuttle::join(a)??;
    let b = Shuttle::join(b)??;
    let end = env.now();
    require(
        s1 == Some(B_LEFT) && s2 == Some(A_LEFT),
        format!(
            "the steps answered {s1:?} and {s2:?}, where Some({B_LEFT:?}) then Some({A_LEFT:?}) \
             are required: the step below D, then the step that reaches it"
        ),
    )?;
    require(
        before_s1 <= after_s1 && after_s1 <= after_s2 && after_s2 <= end,
        format!(
            "the clock reads {before_s1:?}, {after_s1:?}, {after_s2:?} and {end:?}: \
             it must never decrease"
        ),
    )?;
    timed_out_at(&b, B_LEFT, "B")?;
    timed_out_at(&a, A_LEFT, "A")?;
    require(
        end == A_LEFT,
        format!("the clock reads {end:?} at the end, where {A_LEFT:?} is required"),
    )
}

/// 4.1: `check(PCT, ..)` and `check(RANDOM, ..)`.
#[test]
fn t_timed_wait_harness_steps() {
    let pct = check(PCT, steps).unwrap();
    println!(
        "t_timed_wait_harness_steps: {:?}, {} executions",
        PCT.explore, pct.executions
    );
    let random = check(RANDOM, steps).unwrap();
    println!(
        "t_timed_wait_harness_steps: {:?}, {} executions",
        RANDOM.explore, random.executions
    );
}

/// The flag of 4.2 under its mutex, and the condition variable `A` waits on.
type Flag = (Mutex<Shuttle, bool>, Condvar<Shuttle>);

/// 4.2's scenario, "a notify before `D` ends its wait not timed-out": `A`
/// waits 10 ms on `c`; `N` waits until `A` is parked, sets the flag and
/// notifies. No step runs anywhere.
fn notified(all: bool) -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<Flag> = Arc::new((Mutex::new(false), Condvar::new()));
    let a = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || -> Result<(WaitEnd, bool, Duration, Duration), String> {
            let (mutex, c) = &*shared;
            let guard = mutex
                .lock()
                .map_err(|e| format!("A's lock answered {e:?}"))?;
            let before = env.now();
            let (end, flag, after) = {
                let (guard, end) = c
                    .wait_timeout(guard, NOTIFY_D)
                    .map_err(|e| format!("A's timed wait answered {e:?}"))?;
                (end, *guard, env.now())
            };
            Ok((end, flag, before, after))
        }
    });
    let n = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || -> Result<(), String> {
            env.await_waiting(1)?;
            let (mutex, c) = &*shared;
            let mut guard = mutex
                .lock()
                .map_err(|e| format!("N's lock answered {e:?}"))?;
            *guard = true;
            if all {
                c.notify_all();
            } else {
                c.notify_one();
            }
            Ok(())
        }
    });
    let (end, flag, before, after) = Shuttle::join(a)??;
    Shuttle::join(n)??;
    require(
        end == WaitEnd::Woken && flag && before == Duration::ZERO && after == Duration::ZERO,
        format!(
            "A ended {end:?} with the flag {flag} and the clock at {before:?} before and \
             {after:?} after, where Woken, true, zero and zero are required"
        ),
    )
}

/// 4.2: `check(EXHAUSTIVE, ..)` for `notified(false)` and for
/// `notified(true)`, each ending within the cap.
#[test]
fn t_timed_wait_harness_notify() {
    let one = check(EXHAUSTIVE, || notified(false)).unwrap();
    println!(
        "t_timed_wait_harness_notify: {:?}, notified(false), {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, one.executions
    );
    let all = check(EXHAUSTIVE, || notified(true)).unwrap();
    println!(
        "t_timed_wait_harness_notify: {:?}, notified(true), {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, all.executions
    );
    assert!(
        one.executions < EXHAUSTIVE_CAP && all.executions < EXHAUSTIVE_CAP,
        "the search reached the cap: {one:?}, {all:?}"
    );
}

/// 4.3's scenario (S-XI-F1 (b)): `T1` and `T2` wait 6 ms, on `c1` and on
/// `c2`. Main waits until both are parked and steps the clock exactly once:
/// the step must wake every tied waiter.
fn ties() -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<Pair> = Arc::new((Mutex::new(()), Condvar::new(), Condvar::new()));
    let t1 = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.1, TIED)
    });
    let t2 = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.2, TIED)
    });
    env.await_waiting(2)?;
    let s = env.step()?;
    let t1 = Shuttle::join(t1)??;
    let t2 = Shuttle::join(t2)??;
    require(
        s == Some(TIED),
        format!("the step answered {s:?}, where Some({TIED:?}) is required"),
    )?;
    timed_out_at(&t1, TIED, "T1")?;
    timed_out_at(&t2, TIED, "T2")
}

/// 4.3: `check(PCT, ..)` and `check(RANDOM, ..)`.
#[test]
fn t_timed_wait_harness_ties() {
    let pct = check(PCT, ties).unwrap();
    println!(
        "t_timed_wait_harness_ties: {:?}, {} executions",
        PCT.explore, pct.executions
    );
    let random = check(RANDOM, ties).unwrap();
    println!(
        "t_timed_wait_harness_ties: {:?}, {} executions",
        RANDOM.explore, random.executions
    );
}

/// 4.4's scenario (T1 and T7: only a clock step moves the clock): `S` reads
/// the clock, sleeps 5 ms and reads it again. Main waits until `S` is
/// parked and steps the clock once.
fn slept() -> Result<(), String> {
    let env = ModelEnv::new();
    let s = Shuttle::spawn({
        let env = Arc::clone(&env);
        move || -> Result<(Duration, Duration), String> {
            let before = env.now();
            env.sleep(SLEEP_D);
            Ok((before, env.now()))
        }
    });
    env.await_waiting(1)?;
    let step = env.step()?;
    let (before, after) = Shuttle::join(s)??;
    require(
        step == Some(SLEEP_D) && before == Duration::ZERO && after >= SLEEP_D,
        format!(
            "the step answered {step:?} and S read the clock at {before:?} before its sleep and \
             {after:?} after, where Some({SLEEP_D:?}), zero and at least {SLEEP_D:?} are required"
        ),
    )
}

/// 4.4: `check(EXHAUSTIVE, ..)`.
#[test]
fn t_timed_wait_harness_sleep() {
    let report = check(EXHAUSTIVE, slept).unwrap();
    println!(
        "t_timed_wait_harness_sleep: {:?}, {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, report.executions
    );
    assert!(
        report.executions < EXHAUSTIVE_CAP,
        "the search reached the cap"
    );
}

// ------------------------------------------------ the rework (verdict A-4c0-T)

/// RW-2 (a)'s scenario, TIMED-EARLY for a wait that begins after a clock
/// step: `A` waits 4 ms, is timed out by the first step, and waits again,
/// 10 ms. Its second wait begins with the clock at 4 ms, so its deadline is
/// 14 ms: a deadline counted from zero instead of from the clock would end
/// it at 10 ms. Main steps the clock to each deadline, then once more with
/// nothing waiting.
fn rewait() -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<One> = Arc::new((Mutex::new(()), Condvar::new()));
    let a = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || -> Result<(Waited, Waited), String> {
            let first = waiter(&env, &shared.0, &shared.1, B_LEFT)?;
            let second = waiter(&env, &shared.0, &shared.1, AGAIN_LEFT)?;
            Ok((first, second))
        }
    });
    env.await_waiting(1)?;
    let s1 = env.step()?;
    env.await_waiting(1)?;
    let s2 = env.step()?;
    let s3 = env.step()?;
    let (first, second) = Shuttle::join(a)??;
    let end = env.now();
    let again = B_LEFT + AGAIN_LEFT;
    require(
        (s1, s2, s3) == (Some(B_LEFT), Some(again), None),
        format!(
            "the steps answered {s1:?}, {s2:?} and {s3:?}, where Some({B_LEFT:?}), Some({again:?}) \
             and None are required"
        ),
    )?;
    ended(
        &first,
        WaitEnd::TimedOut,
        Duration::ZERO,
        B_LEFT,
        "A's first wait",
    )?;
    ended(
        &second,
        WaitEnd::TimedOut,
        B_LEFT,
        again,
        "A's second wait, begun after a step",
    )?;
    require(
        end == again,
        format!("the clock reads {end:?} at the end, where {again:?} is required"),
    )
}

/// RW-2 (a): `check(PCT, ..)` and `check(RANDOM, ..)`. The exhaustive search
/// of this fixture went past 400,000 executions in the rework's probe, on
/// shuttle-engine 0.1.8 with shuttle-std 0.1.5. On the pinned model checker
/// (card A-4c0-T-F3) it ends at 113,825 executions, past the harness's
/// cap, so the test stays sampled.
#[test]
fn t_timed_wait_harness_rewait() {
    let pct = check(PCT, rewait).unwrap();
    println!(
        "t_timed_wait_harness_rewait: {:?}, {} executions",
        PCT.explore, pct.executions
    );
    let random = check(RANDOM, rewait).unwrap();
    println!(
        "t_timed_wait_harness_rewait: {:?}, {} executions",
        RANDOM.explore, random.executions
    );
}

/// RW-2 (b)'s scenario, a notify that a later step overrides (a
/// TIMED-NOTIFY-LOST form): `A` and `B` wait 10 ms, on `ca` and on `cb`.
/// Main waits until both are parked, holds the wakes (T9), notifies `A`,
/// steps the clock to their deadline, and releases the wakes. So the step
/// runs after the notify and before `A` returns, in every execution, and
/// `A` must still end `Woken`: T3 marks only entries that are still waiting.
fn notify_then_step() -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<Pair> = Arc::new((Mutex::new(()), Condvar::new(), Condvar::new()));
    let a = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.1, A_LEFT)
    });
    let b = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.2, A_LEFT)
    });
    env.await_waiting(2)?;
    env.hold_wakes()?;
    shared.1.notify_one();
    let s = env.step()?;
    env.release_wakes()?;
    let a = Shuttle::join(a)??;
    let b = Shuttle::join(b)??;
    let end = env.now();
    require(
        s == Some(A_LEFT),
        format!("the step answered {s:?}, where Some({A_LEFT:?}) is required"),
    )?;
    ended(
        &a,
        WaitEnd::Woken,
        Duration::ZERO,
        A_LEFT,
        "A, notified before the step",
    )?;
    ended(&b, WaitEnd::TimedOut, Duration::ZERO, A_LEFT, "B")?;
    require(
        end == A_LEFT,
        format!("the clock reads {end:?} at the end, where {A_LEFT:?} is required"),
    )
}

/// RW-2 (b): `check(PCT, ..)` and `check(RANDOM, ..)`. The exhaustive search
/// of this fixture went past 400,000 executions in the rework's probe, so it
/// is sampled.
#[test]
fn t_timed_wait_harness_notify_then_step() {
    let pct = check(PCT, notify_then_step).unwrap();
    println!(
        "t_timed_wait_harness_notify_then_step: {:?}, {} executions",
        PCT.explore, pct.executions
    );
    let random = check(RANDOM, notify_then_step).unwrap();
    println!(
        "t_timed_wait_harness_notify_then_step: {:?}, {} executions",
        RANDOM.explore, random.executions
    );
}

/// RW-2 (c)'s scenario, a notify that overrides an earlier timeout: `A`
/// waits 10 ms. Main waits until it is parked, holds the wakes (T9), steps
/// the clock to its deadline, notifies `A`, and releases the wakes. So the
/// notify lands after the step and before `A` returns, in every execution,
/// and `A` must still end `TimedOut`: T4 marks only entries that are still
/// waiting, so a notify for an entry that a step already timed out reaches
/// no timed waiter.
fn step_then_notify() -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<One> = Arc::new((Mutex::new(()), Condvar::new()));
    let a = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.1, A_LEFT)
    });
    env.await_waiting(1)?;
    env.hold_wakes()?;
    let s = env.step()?;
    shared.1.notify_one();
    env.release_wakes()?;
    let a = Shuttle::join(a)??;
    let end = env.now();
    require(
        s == Some(A_LEFT),
        format!("the step answered {s:?}, where Some({A_LEFT:?}) is required"),
    )?;
    ended(
        &a,
        WaitEnd::TimedOut,
        Duration::ZERO,
        A_LEFT,
        "A, timed out before the notify",
    )?;
    require(
        end == A_LEFT,
        format!("the clock reads {end:?} at the end, where {A_LEFT:?} is required"),
    )
}

/// RW-2 (c): `check(EXHAUSTIVE, ..)`, ending within the cap.
#[test]
fn t_timed_wait_harness_step_then_notify() {
    let report = check(EXHAUSTIVE, step_then_notify).unwrap();
    println!(
        "t_timed_wait_harness_step_then_notify: {:?}, {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, report.executions
    );
    assert!(
        report.executions < EXHAUSTIVE_CAP,
        "the search reached the cap"
    );
}

/// RW-1's scenario (T1): a timed wait in an execution that built no clock.
/// The execution must fail inside the wait, so the body returns only when
/// the wait answered instead.
fn no_clock() -> Result<(), String> {
    let mutex: Mutex<Shuttle, ()> = Mutex::new(());
    let c: Condvar<Shuttle> = Condvar::new();
    let guard = mutex
        .lock()
        .map_err(|e| format!("the lock answered {e:?}"))?;
    match c.wait_timeout(guard, NOTIFY_D) {
        Ok((_guard, end)) => Err(format!(
            "a Shuttle timed wait with no live clock returned Ok({end:?})"
        )),
        Err(error) => Err(format!(
            "a Shuttle timed wait with no live clock returned {error:?}"
        )),
    }
}

/// RW-1: a `Shuttle` timed wait with no live clock fails its execution by
/// `assert!`, as a panic with T1's text, at the first execution. A returned
/// `Poisoned` would be a violation instead, since the body then returns its
/// `Err`.
#[test]
fn t_timed_wait_harness_no_clock() {
    let failure = check(EXHAUSTIVE, no_clock)
        .expect_err("a Shuttle timed wait with no live clock passed its execution");
    println!(
        "t_timed_wait_harness_no_clock: {:?}, the execution fails as {}: {}",
        EXHAUSTIVE.explore,
        failure.class.name(),
        failure.message
    );
    assert_eq!(
        failure.class,
        Class::Panic,
        "the execution failed as {:?} ({}), where a panic is required",
        failure.class,
        failure.message
    );
    assert_eq!(
        failure.execution, 0,
        "the execution failed at {}, where the first execution is required",
        failure.execution
    );
    assert_eq!(
        failure.message, NO_CLOCK,
        "the execution failed with another text than T1's"
    );
}

// --------------------------------- A-4c0-T-F1 (the rules that no test reached)

/// F1's scenario, T2's zero wait: `A` waits 4 ms, is timed out by the step,
/// and then waits for no time at all. A deadline that is not later than the
/// clock is not registered: the wait answers `TimedOut` at once, with the
/// clock where it was, and the next step finds nothing waiting.
fn zero_wait() -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<One> = Arc::new((Mutex::new(()), Condvar::new()));
    let a = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || -> Result<(Waited, Waited), String> {
            let first = waiter(&env, &shared.0, &shared.1, B_LEFT)?;
            let guard = shared
                .0
                .lock()
                .map_err(|e| format!("A's lock answered {e:?}"))?;
            let before = env.now();
            let (end, after) = {
                let (_guard, end) = shared
                    .1
                    .wait_timeout(guard, Duration::ZERO)
                    .map_err(|e| format!("A's timed wait answered {e:?}"))?;
                (end, env.now())
            };
            Ok((first, (end, before, after)))
        }
    });
    env.await_waiting(1)?;
    let s1 = env.step()?;
    let (first, zero) = Shuttle::join(a)??;
    let s2 = env.step()?;
    require(
        (s1, s2) == (Some(B_LEFT), None),
        format!(
            "the steps answered {s1:?} and {s2:?}, where Some({B_LEFT:?}) and None are required"
        ),
    )?;
    ended(
        &first,
        WaitEnd::TimedOut,
        Duration::ZERO,
        B_LEFT,
        "A's first wait",
    )?;
    ended(&zero, WaitEnd::TimedOut, B_LEFT, B_LEFT, "A's wait of zero")
}

/// F1: `check(EXHAUSTIVE, ..)`, ending within the cap.
#[test]
fn t_timed_wait_harness_zero() {
    let report = check(EXHAUSTIVE, zero_wait).unwrap();
    println!(
        "t_timed_wait_harness_zero: {:?}, {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, report.executions
    );
    assert!(
        report.executions < EXHAUSTIVE_CAP,
        "the search reached the cap"
    );
}

/// The state of the `notify_one` scenarios under its mutex, (flag, parked):
/// `U` sets parked before it waits, and ends its waits once the flag is set;
/// `ready`, which main waits on until then; and `c`, the condition variable
/// of every waiter.
type Untimed = (
    Mutex<Shuttle, (bool, bool)>,
    Condvar<Shuttle>,
    Condvar<Shuttle>,
);

/// F1's scenario, T4's `notify_one` beside an untimed waiter: `U` waits on
/// `c`, and counts its returns from the wait. With `timed`, `A` is a timed
/// waiter on the same condition variable, on a mutex of its own, parked
/// first, and `U` keeps waiting until the flag is set. Main waits until `U`
/// is parked (it holds the mutex, which `U` released only by waiting), then
/// notifies once.
///
/// `notify_one` wakes no untimed waiter while a timed one is waiting, and
/// one otherwise. So alone, `U`'s one wait ends at the `notify_one`; beside
/// `A`, only the `notify_all` that follows the flag can end it. Either way
/// `U` returns once.
fn notify_one_untimed(timed: bool) -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<Untimed> =
        Arc::new((Mutex::new((false, false)), Condvar::new(), Condvar::new()));
    let a = if timed {
        let own: Mutex<Shuttle, ()> = Mutex::new(());
        let a = Shuttle::spawn({
            let env = Arc::clone(&env);
            let shared = Arc::clone(&shared);
            move || waiter(&env, &own, &shared.2, A_LEFT)
        });
        env.await_waiting(1)?;
        Some(a)
    } else {
        None
    };
    let u = Shuttle::spawn({
        let shared = Arc::clone(&shared);
        move || -> Result<usize, String> {
            let (mutex, ready, c) = &*shared;
            let mut guard = mutex
                .lock()
                .map_err(|e| format!("U's lock answered {e:?}"))?;
            guard.1 = true;
            ready.notify_all();
            // Alone, one wait, which only a notify on `c` can end. Beside
            // `A`, a re-test after every return, until the flag is set.
            let mut returns = 1;
            guard = c
                .wait(guard)
                .map_err(|e| format!("U's wait answered {e:?}"))?;
            while timed && !guard.0 {
                returns += 1;
                guard = c
                    .wait(guard)
                    .map_err(|e| format!("U's wait answered {e:?}"))?;
            }
            Ok(returns)
        }
    });
    let (mutex, ready, c) = &*shared;
    let mut guard = mutex
        .lock()
        .map_err(|e| format!("main's lock answered {e:?}"))?;
    while !guard.1 {
        guard = ready
            .wait(guard)
            .map_err(|e| format!("main's wait answered {e:?}"))?;
    }
    c.notify_one();
    drop(guard);
    match a {
        Some(a) => {
            let a = Shuttle::join(a)??;
            let mut guard = mutex
                .lock()
                .map_err(|e| format!("main's lock answered {e:?}"))?;
            guard.0 = true;
            c.notify_all();
            drop(guard);
            let returns = Shuttle::join(u)??;
            require(
                returns == 1,
                format!(
                    "U returned {returns} times from its wait beside the timed waiter, \
                     where 1 is required: `notify_one` wakes no untimed waiter then"
                ),
            )?;
            ended(&a, WaitEnd::Woken, Duration::ZERO, Duration::ZERO, "A")
        }
        None => {
            let returns = Shuttle::join(u)??;
            require(
                returns == 1,
                format!("U returned {returns} times from its wait, where 1 is required"),
            )
        }
    }
}

/// F1: `check(EXHAUSTIVE, ..)` for `notify_one_untimed(false)` and for
/// `notify_one_untimed(true)`, each ending within the cap.
#[test]
fn t_timed_wait_harness_notify_untimed() {
    let alone = check(EXHAUSTIVE, || notify_one_untimed(false)).unwrap();
    println!(
        "t_timed_wait_harness_notify_untimed: {:?}, notify_one_untimed(false), \
         {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, alone.executions
    );
    let beside = check(EXHAUSTIVE, || notify_one_untimed(true)).unwrap();
    println!(
        "t_timed_wait_harness_notify_untimed: {:?}, notify_one_untimed(true), \
         {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, beside.executions
    );
    assert!(
        alone.executions < EXHAUSTIVE_CAP && beside.executions < EXHAUSTIVE_CAP,
        "the search reached the cap: {alone:?}, {beside:?}"
    );
}

/// F1's scenario, T4 with two timed waiters on one condition variable:
/// `A1` parks first and `A2` second, both waiting 10 ms on `c`. A
/// `notify_one` wakes the earliest-registered waiting timed waiter and no
/// other: `A1` ends `Woken`, and `A2` is still waiting for the step that
/// times it out. A `notify_all` reaches both.
fn notify_timed(all: bool) -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<One> = Arc::new((Mutex::new(()), Condvar::new()));
    let a1 = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.1, A_LEFT)
    });
    env.await_waiting(1)?;
    let a2 = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.1, A_LEFT)
    });
    env.await_waiting(2)?;
    if all {
        shared.1.notify_all();
    } else {
        shared.1.notify_one();
    }
    let a1 = Shuttle::join(a1)??;
    if all {
        let a2 = Shuttle::join(a2)??;
        ended(&a1, WaitEnd::Woken, Duration::ZERO, Duration::ZERO, "A1")?;
        ended(&a2, WaitEnd::Woken, Duration::ZERO, Duration::ZERO, "A2")
    } else {
        env.await_waiting(1)?;
        let s = env.step()?;
        let a2 = Shuttle::join(a2)??;
        require(
            s == Some(A_LEFT),
            format!("the step answered {s:?}, where Some({A_LEFT:?}) is required"),
        )?;
        ended(
            &a1,
            WaitEnd::Woken,
            Duration::ZERO,
            Duration::ZERO,
            "A1, the earliest registered",
        )?;
        ended(&a2, WaitEnd::TimedOut, Duration::ZERO, A_LEFT, "A2")
    }
}

/// F1: `check(EXHAUSTIVE, ..)` for `notify_timed(false)`, ending within the
/// cap.
#[test]
fn t_timed_wait_harness_notify_one_timed() {
    let report = check(EXHAUSTIVE, || notify_timed(false)).unwrap();
    println!(
        "t_timed_wait_harness_notify_one_timed: {:?}, {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, report.executions
    );
    assert!(
        report.executions < EXHAUSTIVE_CAP,
        "the search reached the cap"
    );
}

/// F1: `check(PCT, ..)` and `check(RANDOM, ..)` for `notify_timed(true)`. The
/// exhaustive search of that fixture went past 400,000 executions in the
/// rework's probe, so it is sampled.
#[test]
fn t_timed_wait_harness_notify_all_timed() {
    let pct = check(PCT, || notify_timed(true)).unwrap();
    println!(
        "t_timed_wait_harness_notify_all_timed: {:?}, {} executions",
        PCT.explore, pct.executions
    );
    let random = check(RANDOM, || notify_timed(true)).unwrap();
    println!(
        "t_timed_wait_harness_notify_all_timed: {:?}, {} executions",
        RANDOM.explore, random.executions
    );
}

// ------------------------------ A-4c0-T-F1 (verdict A-4c0-T's OWN-3: T6 inside T5)

/// A-4c0-T-F1's scenario, T6's order inside T5 (verdict A-4c0-T's OWN-3): `A`
/// waits 4 ms on `ca` and `B` waits 10 ms on `cb`, on one mutex. Main waits
/// until `A` is parked, spawns `B`, steps the clock to `A`'s deadline, joins
/// `A`, waits until `B` is parked and steps once more. In some schedules `B`
/// holds `m` for its registration, which takes the clock's mutex under `m`
/// (T2), while `A`, woken by the step, returns: `A` takes `m` back only once
/// the clock's mutex is released (T6), so `B`'s registration goes on, `B`
/// sleeps and `A` returns. A build that takes `m` back under the clock's
/// mutex has `A` wait for `m` and `B` wait for the clock, a deadlock the
/// harness reports.
fn lock_order() -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<Pair> = Arc::new((Mutex::new(()), Condvar::new(), Condvar::new()));
    let a = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.1, B_LEFT)
    });
    env.await_waiting(1)?;
    let b = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.2, A_LEFT)
    });
    let s1 = env.step()?;
    let a = Shuttle::join(a)??;
    env.await_waiting(1)?;
    let s2 = env.step()?;
    let b = Shuttle::join(b)??;
    let end = env.now();
    require(
        s1 == Some(B_LEFT),
        format!("the first step answered {s1:?}, where Some({B_LEFT:?}) is required"),
    )?;
    ended(&a, WaitEnd::TimedOut, Duration::ZERO, B_LEFT, "A")?;
    // `B` registers before the first step or after it, and its read of the
    // clock and its registration, which reads the clock again, may have the
    // step between them: so `B` reads zero or 4 ms before, and returns at
    // 10 ms or at 14 ms, its deadline counted from where it registered.
    let again = B_LEFT + A_LEFT;
    let (end_b, before_b, after_b) = b;
    require(
        end_b == WaitEnd::TimedOut
            && end_b.timed_out()
            && (before_b == Duration::ZERO || before_b == B_LEFT)
            && (after_b == A_LEFT || after_b == again)
            && after_b >= before_b + A_LEFT,
        format!(
            "B ended {end_b:?} with the clock at {before_b:?} before and {after_b:?} after, where \
             TimedOut, zero or {B_LEFT:?} before, {A_LEFT:?} or {again:?} after, and at least \
             {A_LEFT:?} between them are required"
        ),
    )?;
    require(
        s2 == Some(after_b) && end == after_b,
        format!(
            "the second step answered {s2:?} and the clock reads {end:?} at the end, where \
             Some({after_b:?}) is required"
        ),
    )
}

/// A-4c0-T-F1, made exhaustive by A-4c0-T-F3: `check(EXHAUSTIVE, ..)`, ending
/// within the cap. On the pinned model checker (shuttle 0.9.10 with
/// shuttle-engine 0.1.10, shuttle-schedulers 0.1.1 and shuttle-std 0.1.7) the
/// search of this fixture ends at 81,400 executions; on shuttle-engine
/// 0.1.8 with shuttle-std 0.1.5, which a fresh checkout resolved until
/// 2026-12-18, it reached the cap, and the test was sampled.
#[test]
fn t_timed_wait_harness_lock_order() {
    let report = check(EXHAUSTIVE, lock_order).unwrap();
    println!(
        "t_timed_wait_harness_lock_order: {:?}, {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, report.executions
    );
    assert!(
        report.executions < EXHAUSTIVE_CAP,
        "the search reached the cap"
    );
}

// ------------------------------------ A-4c0-T-F2 (T6 at the other returns)

/// A-4c0-T-F2's scenario, T6's order at the zero wait's own return (the GLM
/// gate's verdict on A-4c0-T-F1, Ruling 2): `A` waits for no time at all on
/// `ca` and `B` waits 10 ms on `cb`, on one mutex. `A` holds `m` and the
/// clock's mutex, which it takes to read the clock, and releases `m`; in some
/// schedules `B` takes `m` then, to register, which takes the clock's mutex
/// under `m` (T2), while `A` takes `m` back. `A` releases the clock's mutex
/// before it takes `m` back (T6), so `B`'s registration goes on, `B` sleeps,
/// and `A` returns at once, timed out. A build that takes `m` back under the
/// clock's mutex has `A` wait for `m` and `B` wait for the clock, a deadlock
/// the harness reports. The fixture's search ends within the cap, so every
/// schedule of it is explored.
fn zero_lock_order() -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<Pair> = Arc::new((Mutex::new(()), Condvar::new(), Condvar::new()));
    let a = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.1, Duration::ZERO)
    });
    let b = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.2, A_LEFT)
    });
    let a = Shuttle::join(a)??;
    env.await_waiting(1)?;
    let s1 = env.step()?;
    let b = Shuttle::join(b)??;
    let s2 = env.step()?;
    let end = env.now();
    require(
        (s1, s2) == (Some(A_LEFT), None),
        format!(
            "the steps answered {s1:?} and {s2:?}, where Some({A_LEFT:?}) and None are required"
        ),
    )?;
    ended(
        &a,
        WaitEnd::TimedOut,
        Duration::ZERO,
        Duration::ZERO,
        "A, the waiter of zero",
    )?;
    ended(&b, WaitEnd::TimedOut, Duration::ZERO, A_LEFT, "B")?;
    require(
        end == A_LEFT,
        format!("the clock reads {end:?} at the end, where {A_LEFT:?} is required"),
    )
}

/// A-4c0-T-F2: `check(EXHAUSTIVE, ..)`, ending within the cap.
#[test]
fn t_timed_wait_harness_zero_lock_order() {
    let report = check(EXHAUSTIVE, zero_lock_order).unwrap();
    println!(
        "t_timed_wait_harness_zero_lock_order: {:?}, {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, report.executions
    );
    assert!(
        report.executions < EXHAUSTIVE_CAP,
        "the search reached the cap"
    );
}

/// A-4c0-T-F2's second scenario, T6's order at the return of a wait that a
/// notify ended (verdict A-4c0-T-F3, NIT-3): `A` waits 10 ms on `ca`; once it
/// is parked, `B` comes to wait 10 ms on `cb`, on the same mutex, while main
/// notifies `ca`. In some schedules `B` takes `m` to register, which takes the
/// clock's mutex under `m` (T2), while `A`, woken, takes `m` back. A build
/// that takes `m` back under the clock's mutex on this ending is a deadlock.
fn woken_lock_order() -> Result<(), String> {
    let env = ModelEnv::new();
    let shared: Arc<Pair> = Arc::new((Mutex::new(()), Condvar::new(), Condvar::new()));
    let a = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.1, A_LEFT)
    });
    env.await_waiting(1)?;
    let b = Shuttle::spawn({
        let env = Arc::clone(&env);
        let shared = Arc::clone(&shared);
        move || waiter(&env, &shared.0, &shared.2, A_LEFT)
    });
    shared.1.notify_one();
    let a = Shuttle::join(a)??;
    env.await_waiting(1)?;
    let s1 = env.step()?;
    let b = Shuttle::join(b)??;
    let s2 = env.step()?;
    require(
        (s1, s2) == (Some(A_LEFT), None),
        format!(
            "the steps answered {s1:?} and {s2:?}, where Some({A_LEFT:?}) and None are required"
        ),
    )?;
    ended(&a, WaitEnd::Woken, Duration::ZERO, Duration::ZERO, "A")?;
    ended(&b, WaitEnd::TimedOut, Duration::ZERO, A_LEFT, "B")
}

/// A-4c0-T-F2: `check(EXHAUSTIVE, ..)`, ending within the cap.
#[test]
fn t_timed_wait_harness_woken_lock_order() {
    let report = check(EXHAUSTIVE, woken_lock_order).unwrap();
    println!(
        "t_timed_wait_harness_woken_lock_order: {:?}, {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, report.executions
    );
    assert!(
        report.executions < EXHAUSTIVE_CAP,
        "the search reached the cap"
    );
}

// -------------------------------------------------------- the OS-thread form

/// A scratch directory under `CARGO_TARGET_TMPDIR`, one per test, created
/// and removed by the test, as `crates/nucleus-env/tests/std_env.rs`'s
/// `Scratch`. Removing it in `Drop` keeps the tree clean even when a test
/// fails.
#[cfg(unix)]
struct Scratch {
    /// The directory.
    dir: PathBuf,
}

#[cfg(unix)]
impl Drop for Scratch {
    fn drop(&mut self) {
        // Best effort: a panic in `drop` during unwinding would abort.
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A `StdEnv` over a fresh empty scratch directory, and the scratch itself.
#[cfg(unix)]
fn std_env(name: &str) -> Result<(StdEnv, Scratch), String> {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "nucleus-store-timed-wait-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir); // a previous aborted run's leftovers
    std::fs::create_dir_all(&dir).map_err(|e| format!("create scratch {dir:?}: {e}"))?;
    let env = StdEnv::new(&dir).map_err(|e| format!("StdEnv::new {dir:?}: {e:?}"))?;
    Ok((env, Scratch { dir }))
}

/// The OS form's watchdog for a wait of `d` (I-TIMED-WAIT; S-XI-F1 (e)):
/// `max(10 d, WATCHDOG_FLOOR)`, a bound on failure only.
#[cfg(unix)]
fn watchdog(d: Duration) -> Duration {
    d.saturating_mul(10).max(WATCHDOG_FLOOR)
}

/// What the OS form's waiter answers for one wait of `d`: how long `StdEnv`
/// took from the wait's start to its end, and how many `Woken` returns it
/// re-tested on the way.
#[cfg(unix)]
struct OsWait {
    /// `after − start` on `StdEnv::now`.
    elapsed: Duration,
    /// The `Woken` returns, each a spurious wake, since nobody notifies.
    woken: usize,
}

/// 4.5's waiter for one `d`: locks, and waits in `c` for the time left until
/// `d` has passed on `StdEnv::now`. A `Woken` return is spurious, since
/// nobody notifies `c`: the time left is computed again and the wait goes
/// on. A `TimedOut` return must have taken at least the time left that was
/// passed.
#[cfg(unix)]
fn os_wait(
    env: &StdEnv,
    mutex: &Mutex<StdPrimitives, ()>,
    c: &Condvar<StdPrimitives>,
    d: Duration,
) -> Result<OsWait, String> {
    let guard = mutex
        .lock()
        .map_err(|e| format!("the waiter's lock answered {e:?}"))?;
    let start = env.now();
    let (elapsed, woken) = {
        let mut guard = guard;
        let mut left = d;
        let mut woken = 0;
        loop {
            let before = env.now();
            let (back, end) = c
                .wait_timeout(guard, left)
                .map_err(|e| format!("the waiter's timed wait of {d:?} answered {e:?}"))?;
            guard = back;
            let after = env.now();
            if end.timed_out() {
                let waited = after.saturating_sub(before);
                if waited < left {
                    return Err(format!(
                        "TIMED-EARLY: the timed wait of {d:?} returned {end:?} after {waited:?}, \
                         where {left:?} was left"
                    ));
                }
                break (after.saturating_sub(start), woken);
            }
            woken += 1;
            left = d.saturating_sub(after.saturating_sub(start));
        }
    };
    Ok(OsWait { elapsed, woken })
}

/// 4.5's spawned waiter: takes each `d` of `OS_WAITS` in order and sends
/// each one's result, or its failure, over the channel.
#[cfg(unix)]
fn os_waiter(
    env: Arc<StdEnv>,
    shared: Arc<(Mutex<StdPrimitives, ()>, Condvar<StdPrimitives>)>,
    tx: Sender<Result<OsWait, String>>,
) -> Result<(), String> {
    let send = |result| {
        tx.send(result)
            .map_err(|_| "the channel closed".to_string())
    };
    for d in OS_WAITS {
        let result = os_wait(&env, &shared.0, &shared.1, d);
        let failed = result.is_err();
        send(result)?;
        if failed {
            return Ok(());
        }
    }
    Ok(())
}

/// 4.5 (I-TIMED-WAIT's OS form): a wait of `d` returns `TimedOut` with
/// `StdEnv::now` at least `d` later. Main receives each `d`'s result with a
/// watchdog of `max(10 d, WATCHDOG_FLOOR)` and prints its line.
#[cfg(unix)]
#[test]
fn t_timed_wait_os_timeout() {
    let (env, _scratch) = std_env("os_timeout").unwrap();
    let shared: Arc<(Mutex<StdPrimitives, ()>, Condvar<StdPrimitives>)> =
        Arc::new((Mutex::new(()), Condvar::new()));
    let (tx, rx) = channel();
    let waiter = StdPrimitives::spawn({
        let env = Arc::new(env);
        let shared = Arc::clone(&shared);
        move || os_waiter(env, shared, tx)
    });
    for d in OS_WAITS {
        let bound = watchdog(d);
        let result = received(&rx, d, bound).unwrap();
        println!(
            "t_timed_wait_os_timeout: d {d:?}: TimedOut, StdEnv::now {:?} later, \
             {} Woken returns; watchdog {bound:?}",
            result.elapsed, result.woken
        );
    }
    StdPrimitives::join(waiter).unwrap().unwrap();
}

/// The result of the wait of `d`, or why the test fails: the watchdog, a
/// waiter that ended without a result, or the waiter's own failure.
#[cfg(unix)]
fn received(
    rx: &Receiver<Result<OsWait, String>>,
    d: Duration,
    bound: Duration,
) -> Result<OsWait, String> {
    match rx.recv_timeout(bound) {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(text)) => Err(format!("the wait of {d:?} failed: {text}")),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            Err(format!("the wait of {d:?} has not returned by {bound:?}"))
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            Err(format!("the waiter of {d:?} ended without a result"))
        }
    }
}

/// The state of 4.6 under its mutex, (ready, notified); `ready_cv`, which
/// `N` waits on; and `c`, which `W` waits on.
type OsFlags<H> = (Mutex<H, (bool, bool)>, Condvar<H>, Condvar<H>);

/// 4.6's waiter `W`: locks, sets ready and notifies `ready_cv`; then waits
/// in `c` until `N` has set notified, each time for the time left of
/// `NOTIFY_LEFT`. Answers the `WaitEnd` of the return that saw notified. A
/// `TimedOut` before then is a failure.
#[cfg(unix)]
fn os_notify_waiter(env: &StdEnv, shared: &OsFlags<StdPrimitives>) -> Result<WaitEnd, String> {
    let (state, ready, c) = shared;
    let mut guard = state
        .lock()
        .map_err(|e| format!("W's lock answered {e:?}"))?;
    guard.0 = true;
    ready.notify_all();
    let start = env.now();
    loop {
        let left = NOTIFY_LEFT.saturating_sub(env.now().saturating_sub(start));
        let (back, end) = c
            .wait_timeout(guard, left)
            .map_err(|e| format!("W's timed wait answered {e:?}"))?;
        guard = back;
        if guard.1 {
            return Ok(end);
        }
        if end.timed_out() {
            return Err(format!(
                "TIMED-NOTIFY-LOST: W's timed wait returned {end:?} before N notified it"
            ));
        }
        // A spurious wake: N has not notified yet, so the wait goes on.
    }
}

/// 4.6's notifier `N`: locks, and waits on `ready_cv` until ready; sets
/// notified, notifies `c` once, and releases.
#[cfg(unix)]
fn os_notifier(shared: &OsFlags<StdPrimitives>) -> Result<(), String> {
    let (state, ready, c) = shared;
    let mut guard = state
        .lock()
        .map_err(|e| format!("N's lock answered {e:?}"))?;
    while !guard.0 {
        guard = ready
            .wait(guard)
            .map_err(|e| format!("N's wait on ready answered {e:?}"))?;
    }
    guard.1 = true;
    c.notify_one();
    Ok(())
}

/// 4.6 ("a notify made once the waiter is parked (a hook reports it) ends
/// the wait not timed-out"): `W` set ready and released the mutex only by
/// sleeping in `wait_timeout`, so `N` holding the lock is the hook that
/// reports `W` parked. Main only receives, with a watchdog of
/// `max(10 × NOTIFY_LEFT, WATCHDOG_FLOOR)`.
#[cfg(unix)]
#[test]
fn t_timed_wait_os_notify() {
    let (env, _scratch) = std_env("os_notify").unwrap();
    let shared: Arc<OsFlags<StdPrimitives>> =
        Arc::new((Mutex::new((false, false)), Condvar::new(), Condvar::new()));
    let (tx, rx) = channel();
    let w = StdPrimitives::spawn({
        let env = Arc::new(env);
        let shared = Arc::clone(&shared);
        move || -> Result<(), String> {
            let end = os_notify_waiter(&env, &shared);
            tx.send(end).map_err(|_| "the channel closed".to_string())
        }
    });
    let n = StdPrimitives::spawn({
        let shared = Arc::clone(&shared);
        move || os_notifier(&shared)
    });
    let bound = watchdog(NOTIFY_LEFT);
    let got = match rx.recv_timeout(bound) {
        Ok(got) => got,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("W has not returned by {bound:?}")
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            panic!("W ended without a result")
        }
    };
    let end = got.unwrap();
    println!("t_timed_wait_os_notify: W sent {end:?}");
    assert_eq!(
        end,
        WaitEnd::Woken,
        "W sent {end:?}, where Woken is required"
    );
    StdPrimitives::join(w).unwrap().unwrap();
    StdPrimitives::join(n).unwrap().unwrap();
}

// ------------------------------------------------------------- F8 and F5

/// What a poison scenario's thread answers: `Ok` once its panic was caught,
/// the text of anything that went wrong before it (`tests/latch.rs`'s
/// `caught_panic`).
fn caught_panic(caught: std::thread::Result<Result<(), String>>) -> Result<(), String> {
    match caught {
        // The closure ends by unwinding, so it never returns `Ok`.
        Ok(Ok(())) => Err("the closure returned where it unwinds".to_string()),
        Ok(Err(text)) => Err(text),
        Err(_) => Ok(()),
    }
}

/// The state `timed_poison` shares: main is ready to wait, and the other
/// thread has notified it.
type PoisonSignals<H> = (Mutex<H, (bool, bool)>, Condvar<H>, Condvar<H>);

/// `sync_condvar_timed_poison_std` and `sync_condvar_timed_poison_model`
/// (F8 and F5; the NIT of verdict S-XI): `tests/latch.rs`'s `condvar_poison`
/// with main's wait replaced by a timed wait of `left`. The other thread
/// takes the mutex once main waits, notifies, and unwinds while holding it,
/// which poisons it. Main's timed wait must answer `StoreError::Poisoned`,
/// never the guard, and so must a later `lock()`. The panic is caught inside
/// the thread, so it does not fail a model execution.
fn timed_poison<H: Harness>(left: Duration) -> Result<(), String> {
    let shared: Arc<PoisonSignals<H>> =
        Arc::new((Mutex::new((false, false)), Condvar::new(), Condvar::new()));
    let theirs = Arc::clone(&shared);
    let handle = H::spawn(move || {
        let (mutex, ready, wake) = &*theirs;
        caught_panic(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || -> Result<(), String> {
                let mut guard = mutex.lock().map_err(|e| e.to_string())?;
                while !guard.0 {
                    guard = ready.wait(guard).map_err(|e| e.to_string())?;
                }
                guard.1 = true;
                wake.notify_all();
                // The guard drops as this unwinds, which poisons the mutex
                // with main waiting on it.
                std::panic::resume_unwind(Box::new("a panic under the mutex, a waiter woken"));
            },
        )))
    });
    let (mutex, ready, wake) = &*shared;
    let mut guard = mutex.lock().map_err(|e| e.to_string())?;
    guard.0 = true;
    ready.notify_all();
    loop {
        match wake.wait_timeout(guard, left) {
            Err(StoreError::Poisoned(_)) => break,
            Err(error) => {
                return Err(format!(
                    "a timed wait on a poisoned mutex answered {error:?}"
                ));
            }
            Ok((_, WaitEnd::TimedOut)) => {
                return Err(
                    "a timed wait returned TimedOut where the poison's error was required"
                        .to_string(),
                );
            }
            Ok((back, WaitEnd::Woken)) => {
                if back.1 {
                    return Err(
                        "a timed wait answered the guard of a mutex poisoned while it waited"
                            .to_string(),
                    );
                }
                // A spurious wakeup (the platform's backend may have them):
                // the other thread has not notified yet, so wait again.
                guard = back;
            }
        }
    }
    H::join(handle)??;
    match mutex.lock() {
        Err(StoreError::Poisoned(_)) => Ok(()),
        Ok(_) => Err("lock() after the poisoned wait answered the guard".to_string()),
        Err(error) => Err(format!("lock() after the poisoned wait answered {error:?}")),
    }
}

/// 4.7's `std` form: `timed_poison::<StdPrimitives>(WATCHDOG_FLOOR)`, once.
#[test]
fn sync_condvar_timed_poison_std() {
    timed_poison::<StdPrimitives>(WATCHDOG_FLOOR).unwrap();
}

/// 4.7's model execution: the clock is built first, then the scenario runs
/// with a timed wait of 10 ms. No step runs, so the wait ends by the notify.
fn timed_poison_model() -> Result<(), String> {
    let _env = ModelEnv::new();
    timed_poison::<Shuttle>(NOTIFY_D)
}

/// 4.7's model form: `check(EXHAUSTIVE, ..)`, ending within the cap.
#[test]
fn sync_condvar_timed_poison_model() {
    let report = check(EXHAUSTIVE, timed_poison_model).unwrap();
    println!(
        "sync_condvar_timed_poison_model: {:?}, {} executions (cap {EXHAUSTIVE_CAP})",
        EXHAUSTIVE.explore, report.executions
    );
    assert!(
        report.executions < EXHAUSTIVE_CAP,
        "the search reached the cap"
    );
}
