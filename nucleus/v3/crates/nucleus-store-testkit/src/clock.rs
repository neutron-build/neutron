//! The harness's model clock and its test `Env` (card A-4c0-T Work 3;
//! S-STORE §15 "Timed waits", the harness bullet; verdict S-XI, follow-up
//! S-XI-F1 (a) and (b)).
//!
//! The model checker has no time: its own `Condvar::wait_timeout` never
//! times out, and a task it parks stays a scheduling candidate at every
//! step, so a park loop's exhaustive search never ends (T8). So the harness
//! models time itself. [`ModelEnv`] is a clock that starts at zero and that
//! only a test's clock steps, [`ModelEnv::step`], move; it is also the `Env`
//! a model test reads the time from. A timed waiter stays parked until a
//! step reaches its deadline or a notify ends its wait, and a waiter that
//! ignores its deadline stays parked for good, "which the harness reports
//! as a deadlock".
//!
//! The clock is harness state, not store code: F2's complete mediation binds
//! store code, and no store build compiles this module.
//!
//! # The rules (T1 to T9; S-STORE §15 "Timed waits", S-XI-F1 (a), (b))
//!
//! - **T1, one clock per execution.** [`ModelEnv::new`] is called inside an
//!   execution. It builds a clock at zero with no waiter and makes it the
//!   clock that the execution's [`Shuttle`](super::Shuttle) timed waits
//!   use: the clock sits in a thread-local [`Weak`] slot that `new`
//!   replaces, and all model threads share one OS thread. A `Shuttle` timed
//!   wait with no live clock fails the execution by `assert!`. Only
//!   [`ModelEnv::step`] moves the clock; [`ModelEnv::sleep`] is a timed
//!   wait (T7).
//! - **T2, registration** ([`ModelEnv::timed_wait`]). Holding its mutex
//!   `m`, a timed waiter takes the clock's mutex. In that one critical
//!   section it reads the clock, sets `deadline = now + left` (saturating)
//!   and, the deadline being later than the clock, registers an entry that
//!   is *waiting*, with its deadline and a condition variable of its own,
//!   adds the entry's id to its condition variable's ids, and notifies
//!   `await_waiting`'s condition variable. It then releases `m` and waits
//!   on its own condition variable, which releases the clock's mutex. So
//!   the clock's mutex is held from the registration until the waiter
//!   sleeps, and no step or notify is lost. If the deadline is not later
//!   than the clock (`left` is zero), the waiter releases and takes back
//!   `m`, and returns [`WaitEnd::TimedOut`] without registering.
//! - **T3, a clock step** ([`ModelEnv::step`]) takes the clock's mutex.
//!   With no waiting entry it changes nothing. Otherwise it sets the clock
//!   to the later of the clock and the earliest waiting deadline (S-XI-F1
//!   (a): forward only), marks *timed out* every waiting entry whose
//!   deadline is at or below the new clock, every tied entry included
//!   (S-XI-F1 (b)), notifies each, and returns the new clock.
//! - **T4, notifies** are the backend's: [`Shuttle`]'s
//!   `condvar_notify_one` and `condvar_notify_all`, which call
//!   [`ModelEnv::notify`].
//! - **T5, the return** ([`ModelEnv::timed_wait`]). The waiter waits on its
//!   own condition variable until its entry is no longer *waiting*, and
//!   then, while wakes are held (T9), on [`ModelEnv::release_wakes`]'s
//!   condition variable. It then removes its entry and its id, releases
//!   the clock's mutex, takes back `m` (a poisoned `m` is [`Poisoned`],
//!   never the guard), and returns [`WaitEnd::TimedOut`] if and only if
//!   its entry was marked *timed out*. There is no spurious return: the
//!   model checker has no spurious wakeups.
//! - **T6, lock order.** `m` comes first, then the clock's mutex, which is
//!   a leaf: nothing takes `m` while holding it. A notify takes the clock's
//!   mutex after `m`, whether or not it holds the waiter's `m`;
//!   [`ModelEnv::step`], [`ModelEnv::await_waiting`], [`ModelEnv::hold_wakes`]
//!   and [`ModelEnv::release_wakes`] hold nothing else. The ids of a
//!   condition variable live in a [`std::sync::Mutex`] that is never held
//!   across a call to the model checker.
//! - **T7, the `Env`.** [`Env::now`] reads a copy of the clock that only
//!   [`ModelEnv::step`] writes, under the clock's mutex, through an
//!   [`AtomicU64`]: reading the time is not a scheduling point and never
//!   blocks. [`Env::sleep`] makes timed waits on a mutex and a condition
//!   variable of its own until `now` has advanced by `d`; a poisoned mutex
//!   ends it. [`Env::rand`] and every file method delegate to a [`MemEnv`]
//!   built with a fixed seed.
//! - **T8, what is not used.** The model checker's `Condvar::wait_timeout`
//!   (it never times out) and its thread park (a parked task stays a
//!   spuriously wakeable scheduling candidate at every step).
//! - **T9, held wakes** (a seam for tests; verdict A-4c0-T, RW-2; the
//!   hook-steered form of S-STORE §15, card S-KAPPA). While
//!   [`ModelEnv::hold_wakes`] is in force, a waiter whose wake has come
//!   does not take its entry: it stays parked, with the entry still in the
//!   clock, until [`ModelEnv::release_wakes`]. S-STORE §15: "a deadline may
//!   pass at any point of an execution". Between a waiter's wake and its
//!   return the model checker offers only a scheduling choice, so a sampled
//!   run reaches that window in some executions only; a test that holds the
//!   wakes runs a step, or a notify, inside it in every execution. T3 marks
//!   only *waiting* entries, and so does T4: whichever of a notify and the
//!   step that reaches the deadline comes first decides how the wait ends,
//!   and the other one changes nothing. The seam is off unless a test turns
//!   it on, so no other test's schedules change.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;

use nucleus_env::{Env, EnvError, MemEnv, MemFile, OpenMode};
use nucleus_store::sync::{Condvar, Mutex, Poisoned, WaitEnd};
use shuttle::sync::{Condvar as ModelCondvar, Mutex as ModelMutex, MutexGuard as ModelMutexGuard};

use super::Shuttle;

/// The fixed seed of the [`MemEnv`] that [`Env::rand`] and every file
/// method delegate to (T7).
const MEM_SEED: u64 = 0xA4C0_C10C;

/// Why a step, a wait or an `await_waiting` on the clock cannot go on.
const CLOCK_POISONED: &str = "the model clock is poisoned: a task panicked while holding its mutex";

thread_local! {
    /// T1's slot: the clock that [`ModelEnv::new`] last built on this OS
    /// thread, which every model thread shares.
    static CLOCK: RefCell<Weak<ModelEnv>> = const { RefCell::new(Weak::new()) };
}

/// What says whether a registered waiter's entry is still waiting, and what
/// ended it (T2, T3, T4, T5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
    /// Parked: neither a step nor a notify has ended its wait.
    Waiting,
    /// Ended by a notify (T4); its waiter has not taken the entry out yet.
    Notified,
    /// Ended by a step that reached its deadline (T3); likewise.
    TimedOut,
}

/// One registered timed waiter, under the clock's mutex (T2).
struct Entry {
    /// When the wait ends on the clock: `now + left` at the registration.
    deadline: Duration,
    /// Whether it is still waiting, and otherwise what ended it.
    wait: Wait,
    /// The waiter's own condition variable, waited on under the clock's
    /// mutex (T2, T5).
    mine: Arc<ModelCondvar>,
}

/// The clock's state, under the clock's mutex.
struct Clock {
    /// The model clock.
    now: Duration,
    /// The registered entries, by id.
    entries: BTreeMap<u64, Entry>,
    /// The next entry's id.
    next_id: u64,
    /// T9: whether wakes are held.
    held: bool,
}

impl Clock {
    /// T2: registers an entry that is waiting, with `deadline` and the
    /// condition variable `mine`, and returns its id.
    fn register(&mut self, deadline: Duration, mine: Arc<ModelCondvar>) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        self.entries.insert(
            id,
            Entry {
                deadline,
                wait: Wait::Waiting,
                mine,
            },
        );
        id
    }

    /// T5: takes the entry `id` out, answering what ended its wait.
    fn take(&mut self, id: u64) -> Option<Wait> {
        self.entries.remove(&id).map(|entry| entry.wait)
    }

    /// T5: whether the entry `id` is still waiting.
    fn is_waiting(&self, id: u64) -> bool {
        self.entries
            .get(&id)
            .is_some_and(|entry| entry.wait == Wait::Waiting)
    }

    /// The waiting entries.
    fn waiting(&self) -> impl Iterator<Item = &Entry> {
        self.entries
            .values()
            .filter(|entry| entry.wait == Wait::Waiting)
    }

    /// T3: the earliest deadline among the waiting entries.
    fn earliest_waiting(&self) -> Option<Duration> {
        self.waiting().map(|entry| entry.deadline).min()
    }

    /// T3, with the clock at `now`: marks *timed out* every waiting entry
    /// whose deadline is at or below `now`, and returns their condition
    /// variables.
    fn time_out(&mut self, now: Duration) -> Vec<Arc<ModelCondvar>> {
        let mut ended = Vec::new();
        for entry in self.entries.values_mut() {
            if entry.wait == Wait::Waiting && entry.deadline <= now {
                entry.wait = Wait::TimedOut;
                ended.push(Arc::clone(&entry.mine));
            }
        }
        ended
    }

    /// T4: marks the entry `id` *notified* if it is waiting, and returns
    /// its condition variable.
    fn notify(&mut self, id: u64) -> Option<Arc<ModelCondvar>> {
        match self.entries.get_mut(&id) {
            Some(entry) if entry.wait == Wait::Waiting => {
                entry.wait = Wait::Notified;
                Some(Arc::clone(&entry.mine))
            }
            _ => None,
        }
    }
}

/// A timed waiter registered on a condition variable (T2, T4): its clock,
/// and the id of its entry on that clock.
#[derive(Clone)]
pub struct Registration {
    /// The clock the waiter registered on.
    pub clock: Arc<ModelEnv>,
    /// Its entry's id on that clock.
    pub id: u64,
}

/// The timed waiters registered on one condition variable, in registration
/// order (T6): a mutex that is never held across a call to the model
/// checker.
pub type Registrations = StdMutex<Vec<Registration>>;

/// The harness's model clock and its test `Env` (T1, T7): the time a model
/// test reads, moved only by its clock steps.
///
/// A build makes one per execution, with [`ModelEnv::new`], inside the
/// execution. The clock's mutex is a mutex of the model checker and a leaf
/// of the lock order (T6).
pub struct ModelEnv {
    /// The clock's state, under the clock's mutex.
    clock: ModelMutex<Clock>,
    /// `await_waiting`'s condition variable (T2), notified at every
    /// registration and waited on under the clock's mutex.
    changed: Arc<ModelCondvar>,
    /// T9's condition variable: the waiters whose wake is held wait on it
    /// under the clock's mutex, and [`ModelEnv::release_wakes`] notifies it.
    released: Arc<ModelCondvar>,
    /// A copy of the clock that `now` reads with no scheduling point; only
    /// [`ModelEnv::step`] writes it, under the clock's mutex (T7).
    copy: AtomicU64,
    /// The mutex of [`Env::sleep`]'s timed wait (T7).
    sleep_mutex: Mutex<Shuttle, ()>,
    /// The condition variable of [`Env::sleep`]'s timed wait (T7).
    sleep_condvar: Condvar<Shuttle>,
    /// The `Env` that [`Env::rand`] and every file method delegate to,
    /// built with a fixed seed (T7).
    files: MemEnv,
}

/// A duration as whole nanoseconds, saturating.
fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// T1: the clock of the execution that is running, if it is live: the one
/// [`ModelEnv::new`] last built on this OS thread.
pub fn current() -> Option<Arc<ModelEnv>> {
    CLOCK.with(|slot| slot.borrow().upgrade())
}

impl ModelEnv {
    /// T1: builds a clock at zero with no waiter, and makes it the clock
    /// that this execution's [`Shuttle`] timed waits use. Called inside an
    /// execution.
    pub fn new() -> Arc<ModelEnv> {
        let env = Arc::new(ModelEnv {
            clock: ModelMutex::new(Clock {
                now: Duration::ZERO,
                entries: BTreeMap::new(),
                next_id: 0,
                held: false,
            }),
            changed: Arc::new(ModelCondvar::new()),
            released: Arc::new(ModelCondvar::new()),
            copy: AtomicU64::new(0),
            sleep_mutex: Mutex::new(()),
            sleep_condvar: Condvar::new(),
            files: MemEnv::new(MEM_SEED),
        });
        CLOCK.with(|slot| *slot.borrow_mut() = Arc::downgrade(&env));
        env
    }

    /// Whether this is the clock that [`ModelEnv::new`] last put in the
    /// slot (T1).
    fn is_current(&self) -> bool {
        current().is_some_and(|clock| std::ptr::eq(Arc::as_ptr(&clock), self))
    }

    /// T2, T5 and T9, for a waiter that holds `guard` of `m` and waits for
    /// at most `left`: parks it on a condition variable of its own until a
    /// step times its entry out or a notify marks it, and, while the wakes
    /// are held, until they are released; then it takes `m` back.
    /// `ids` is the list of the condition variable the waiter waits on;
    /// the entry's id is added to it and taken out again here.
    ///
    /// A poisoned `m`, or a poisoned clock, is [`Poisoned`], never a guard.
    pub fn timed_wait<'a, T: Send + 'a>(
        self: &Arc<Self>,
        m: &'a ModelMutex<T>,
        guard: ModelMutexGuard<'a, T>,
        left: Duration,
        ids: &Registrations,
    ) -> Result<(ModelMutexGuard<'a, T>, WaitEnd), Poisoned> {
        // T6: `m` is held here. The clock's mutex comes after it, and
        // nothing takes `m` while holding it.
        let mut clock = self.clock.lock().map_err(|_| Poisoned)?;
        let deadline = clock.now.saturating_add(left);
        let (id, mine) = if deadline > clock.now {
            let mine = Arc::new(ModelCondvar::new());
            let id = clock.register(deadline, Arc::clone(&mine));
            let added = ids.lock().map(|mut list| {
                list.push(Registration {
                    clock: Arc::clone(self),
                    id,
                })
            });
            if added.is_err() {
                clock.entries.remove(&id);
                return Err(Poisoned);
            }
            // `await_waiting`'s condition variable: from here a step or a
            // notify sees the entry, and neither can run until this waiter
            // sleeps, since the clock's mutex is held until then.
            self.changed.notify_all();
            (id, mine)
        } else {
            // T2: `left` is zero, so the deadline is not later than the
            // clock. Nothing is registered: `m` is released and taken back,
            // with the clock's mutex released first (T6).
            drop(clock);
            drop(guard);
            let again = m.lock().map_err(|_| Poisoned)?;
            return Ok((again, WaitEnd::TimedOut));
        };
        drop(guard);
        // T5: asleep on the condition variable of its own, under the clock's
        // mutex, until the entry is no longer waiting.
        while clock.is_waiting(id) {
            clock = match mine.wait(clock) {
                Ok(clock) => clock,
                Err(_) => return Err(Poisoned),
            };
        }
        // T9: a held wake waits here, with its entry still in the clock and
        // marked as the step or the notify left it, until the wakes are
        // released.
        while clock.held {
            clock = match self.released.wait(clock) {
                Ok(clock) => clock,
                Err(_) => return Err(Poisoned),
            };
        }
        let end = match clock.take(id) {
            Some(Wait::TimedOut) => WaitEnd::TimedOut,
            Some(Wait::Notified) => WaitEnd::Woken,
            // Not reached: the loop above ends only once the entry is no
            // longer waiting.
            Some(Wait::Waiting) | None => return Err(Poisoned),
        };
        if let Ok(mut list) = ids.lock() {
            list.retain(|registration| {
                registration.id != id || !Arc::ptr_eq(&registration.clock, self)
            });
        }
        drop(clock);
        // T5: `m` is taken back only now, with the clock's mutex released
        // (T6). A poisoned `m` is `Poisoned`, never the guard.
        let again = m.lock().map_err(|_| Poisoned)?;
        Ok((again, end))
    }

    /// T3: a clock step. With no waiting entry it changes nothing and
    /// answers `None`. Otherwise it moves the clock to the later of the
    /// clock and the earliest waiting deadline, wakes every waiting entry
    /// whose deadline that reaches, timed out, and answers the new clock.
    ///
    /// # Errors
    ///
    /// The clock's mutex is poisoned.
    pub fn step(&self) -> Result<Option<Duration>, String> {
        let mut clock = self.clock.lock().map_err(|_| CLOCK_POISONED.to_string())?;
        let Some(earliest) = clock.earliest_waiting() else {
            return Ok(None);
        };
        // S-XI-F1 (a): forward only, to the later of the clock and the
        // earliest waiting deadline.
        let now = clock.now.max(earliest);
        clock.now = now;
        self.copy.store(nanos(now), Ordering::SeqCst);
        // S-XI-F1 (b): every entry whose deadline the new clock reaches,
        // tied entries included.
        for mine in clock.time_out(now) {
            mine.notify_one();
        }
        Ok(Some(now))
    }

    /// T4: marks the entry `id` *notified* if it is waiting, notifies its
    /// waiter, and answers whether it did. An entry that a step already
    /// timed out, or a notify already marked, is not waiting.
    pub fn notify(&self, id: u64) -> bool {
        let Ok(mut clock) = self.clock.lock() else {
            return false;
        };
        match clock.notify(id) {
            Some(mine) => {
                mine.notify_one();
                true
            }
            None => false,
        }
    }

    /// The hook that reports a parked timed waiter: waits on the clock's
    /// condition variable until at least `n` entries are waiting. It never
    /// spins: the exhaustive search of a spin never ends.
    ///
    /// # Errors
    ///
    /// The clock's mutex is poisoned.
    pub fn await_waiting(&self, n: usize) -> Result<(), String> {
        let mut clock = self.clock.lock().map_err(|_| CLOCK_POISONED.to_string())?;
        while clock.waiting().count() < n {
            clock = self
                .changed
                .wait(clock)
                .map_err(|_| CLOCK_POISONED.to_string())?;
        }
        Ok(())
    }

    /// T9: holds every wake from now on. A waiter that a step or a notify
    /// wakes while the wakes are held stays parked, with its entry in the
    /// clock, until [`ModelEnv::release_wakes`]. A test holds the wakes to
    /// run a clock step, or a notify, between a waiter's wake and its
    /// return. A test that never releases them leaves its waiter parked,
    /// which the harness reports as a deadlock.
    ///
    /// # Errors
    ///
    /// The clock's mutex is poisoned.
    pub fn hold_wakes(&self) -> Result<(), String> {
        let mut clock = self.clock.lock().map_err(|_| CLOCK_POISONED.to_string())?;
        clock.held = true;
        Ok(())
    }

    /// T9: releases the wakes. Every waiter that a step or a notify woke
    /// while the wakes were held then takes its entry, as the first of the
    /// two left it marked, and returns.
    ///
    /// # Errors
    ///
    /// The clock's mutex is poisoned.
    pub fn release_wakes(&self) -> Result<(), String> {
        let mut clock = self.clock.lock().map_err(|_| CLOCK_POISONED.to_string())?;
        clock.held = false;
        self.released.notify_all();
        Ok(())
    }
}

impl Env for ModelEnv {
    type File = MemFile;

    fn open(&self, path: &str, mode: OpenMode) -> Result<MemFile, EnvError> {
        self.files.open(path, mode)
    }

    fn create_dir(&self, path: &str) -> Result<(), EnvError> {
        self.files.create_dir(path)
    }

    fn sync_dir(&self, path: &str) -> Result<(), EnvError> {
        self.files.sync_dir(path)
    }

    fn rename(&self, from: &str, to: &str) -> Result<(), EnvError> {
        self.files.rename(from, to)
    }

    fn remove(&self, path: &str) -> Result<(), EnvError> {
        self.files.remove(path)
    }

    fn exists(&self, path: &str) -> Result<bool, EnvError> {
        self.files.exists(path)
    }

    fn list_dir(&self, path: &str) -> Result<Vec<String>, EnvError> {
        self.files.list_dir(path)
    }

    fn now(&self) -> Duration {
        Duration::from_nanos(self.copy.load(Ordering::SeqCst))
    }

    fn sleep(&self, d: Duration) {
        // T1: the timed wait below takes its clock from the slot, so this
        // must be the clock `new` last put there.
        assert!(
            self.is_current(),
            "ModelEnv::sleep on a clock that ModelEnv::new has replaced: one clock per execution (T1)"
        );
        let target = self.now().saturating_add(d);
        // T7: a poisoned mutex ends the sleep.
        let Ok(mut guard) = self.sleep_mutex.lock() else {
            return;
        };
        while self.now() < target {
            let left = target.saturating_sub(self.now());
            match self.sleep_condvar.wait_timeout(guard, left) {
                // Each wait ends at a clock step that reaches its deadline
                // (T3); nothing else can notify this condition variable.
                Ok((back, _)) => guard = back,
                Err(_) => return,
            }
        }
    }

    fn rand(&self) -> u64 {
        self.files.rand()
    }

    fn secret(&self, buf: &mut [u8]) -> Result<(), EnvError> {
        self.files.secret(buf)
    }
}
