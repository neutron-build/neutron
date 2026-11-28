//! Fail-stop support (card A-3c-B, Work 15): what a stopped call's error must
//! be, a place for a thread to park until the controller releases it by name,
//! the `PauseOnDrop` that parks a failing operation once its guards are gone,
//! and `TablePoison`, a backend that reports the page table's mutex as a
//! panic left it, without a panic.
//!
//! Every wait here is on an event a hook or a thread sends; every bound is a
//! count. Nothing reads a clock. Outside `#[test]` functions the helpers
//! return `Result` and never unwrap. The file names neither a timed wait nor
//! the other way to say that a thread parks (card A-3c-B, Limit 8).
//!
//! `TablePoison` exists for the card's Notes SF-B9: no test panics under the
//! interleaving harness, since its tasks share one OS thread and a panicking
//! task switched out mid-unwind makes every other task's thread look
//! panicking. So the mutex clause of S-STORE §9.2 (a thread that takes a
//! mutex a panic poisoned returns the poison's error) is reached there through
//! this backend, which answers as the platform's mutex does once its holder's
//! panic released it: the mutex is acquired, released at once and reported
//! `Poisoned` (the sync layer's F5: "a lock of a poisoned mutex ... acquires
//! it before it reports").

use std::any::type_name;
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use super::yield_like_shuttle;
use nucleus_store::StoreError;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::{Condvar, Mutex, Poisoned, Primitives, StdPrimitives, WaitEnd};
use shuttle::sync::atomic::AtomicU64 as ModelAtomicU64;
use shuttle::sync::atomic::Ordering;
use shuttle::sync::{
    Condvar as ModelCondvar, Mutex as ModelMutex, MutexGuard as ModelMutexGuard,
    RwLock as ModelRwLock, RwLockReadGuard as ModelRwLockReadGuard,
    RwLockWriteGuard as ModelRwLockWriteGuard, TryLockError as ModelTryLockError,
};

/// The name a report or a release goes by.
pub type Name = &'static str;

/// How a thread tells its controller something by name: the controller's own
/// way to send an event (A-3a's `Pauser::done`, A-3c's `ModelPauser::done`).
pub type Tell = Arc<dyn Fn(Name) + Send + Sync>;

/// The name a failing operation reports once its guards are gone
/// ([`PauseOnDrop`]).
pub const RELEASED: Name = "released";

/// The class of a call's error (card A-3c-B, Work 15): `Some` for an `Err`,
/// by [`StoreError::sqlstate`], and `None` for an `Ok`.
pub fn class_of<T>(r: &Result<T, StoreError>) -> Option<Sqlstate> {
    r.as_ref().err().map(StoreError::sqlstate)
}

/// Whether `r` is the error of an acquisition on a poisoned store,
/// `Err(StoreError::Stopped(class))` (S-STORE §9.2 item 2), and nothing else.
pub fn is_stopped<T>(r: &Result<T, StoreError>, class: Sqlstate) -> bool {
    matches!(r, Err(StoreError::Stopped(c)) if *c == class)
}

/// Fail unless `r` is `Err(StoreError::Stopped(class))`: the answer of every
/// acquisition on a poisoned store (card A-3c-B, Work 5).
///
/// # Errors
///
/// A message naming `what` and what came instead.
pub fn assert_stopped<T>(
    what: &str,
    r: &Result<T, StoreError>,
    class: Sqlstate,
) -> Result<(), String> {
    match r {
        Err(StoreError::Stopped(c)) if *c == class => Ok(()),
        Err(e) => Err(format!(
            "{what} answered {e:?} (SQLSTATE {}), where Stopped({class:?}) was expected",
            e.sqlstate().code()
        )),
        Ok(_) => Err(format!(
            "{what} succeeded, where Stopped({class:?}) was expected"
        )),
    }
}

/// Fail unless `r` is an `Err` of `class` (card A-3c-B, Work 15): the failing
/// call's own error, whatever variant carries the class.
///
/// # Errors
///
/// A message naming `what` and what came instead.
pub fn assert_class<T>(
    what: &str,
    r: &Result<T, StoreError>,
    class: Sqlstate,
) -> Result<(), String> {
    match r {
        Err(e) if e.sqlstate() == class => Ok(()),
        Err(e) => Err(format!(
            "{what} answered {e:?} (SQLSTATE {}), where the class {class:?} ({}) was expected",
            e.sqlstate().code(),
            class.code()
        )),
        Ok(_) => Err(format!(
            "{what} succeeded, where an error of class {class:?} was expected"
        )),
    }
}

/// A place for threads to park by name (card A-3c-B, Work 15): one per
/// controller, on the sync facade, so the model checker schedules every park
/// and every release, and on OS threads it is the platform's.
pub struct Holds<P: Primitives = StdPrimitives> {
    /// Each name told, and whether it was released.
    held: Mutex<P, Vec<(Name, bool)>>,
    /// Woken by every release.
    wake: Condvar<P>,
}

impl<P: Primitives> Holds<P> {
    /// Nothing told and nothing released.
    pub fn new() -> Self {
        Holds {
            held: Mutex::new(Vec::new()),
            wake: Condvar::new(),
        }
    }

    /// Park the calling thread until [`Holds::release`] names `name`. A name
    /// released before it is parked on is not parked on.
    ///
    /// # Errors
    ///
    /// What the facade gives: a mutex a panic poisoned.
    pub fn park(&self, name: Name) -> Result<(), StoreError> {
        let mut held = self.held.lock()?;
        if !held.iter().any(|(told, _)| *told == name) {
            held.push((name, false));
        }
        while held
            .iter()
            .any(|(told, released)| *told == name && !*released)
        {
            held = self.wake.wait(held)?;
        }
        Ok(())
    }

    /// Let every thread parked on `name` go, now or later.
    ///
    /// # Errors
    ///
    /// What the facade gives: a mutex a panic poisoned.
    pub fn release(&self, name: Name) -> Result<(), StoreError> {
        let mut held = self.held.lock()?;
        match held.iter_mut().find(|(told, _)| *told == name) {
            Some(place) => place.1 = true,
            None => held.push((name, true)),
        }
        self.wake.notify_all();
        Ok(())
    }
}

impl<P: Primitives> Default for Holds<P> {
    fn default() -> Self {
        Self::new()
    }
}

/// `hold_here` (card A-3c-B, Work 15): tell the controller `name` through
/// `tell`, then park on `holds` until the controller releases `name`. The
/// thread holds what its caller holds, nothing more.
///
/// # Errors
///
/// What the facade gives: a mutex a panic poisoned.
pub fn hold_here<P: Primitives>(
    holds: &Holds<P>,
    tell: &Tell,
    name: Name,
) -> Result<(), StoreError> {
    tell(name);
    holds.park(name)
}

/// Reports [`RELEASED`] and parks there when it drops (card A-3c-B, Work
/// 15): the last element of the `held` a failing operation hands
/// `Pool::fail_stop`, after its latch, its pin and its gate. So the
/// controller's `Done("released")` says the operation has released
/// everything and made its mark, and holds nothing of the store; its own
/// `Done` under its thread's name still comes when its closure ends.
pub struct PauseOnDrop<P: Primitives = StdPrimitives> {
    holds: Arc<Holds<P>>,
    tell: Tell,
}

impl<P: Primitives> PauseOnDrop<P> {
    /// A `PauseOnDrop` on `holds`, telling through `tell`.
    pub fn new(holds: Arc<Holds<P>>, tell: Tell) -> PauseOnDrop<P> {
        PauseOnDrop { holds, tell }
    }
}

impl<P: Primitives> Drop for PauseOnDrop<P> {
    /// Tell "released", then park until the controller releases it.
    fn drop(&mut self) {
        let _ = hold_here(&self.holds, &self.tell, RELEASED);
    }
}

/// The backend `TablePoison` (card A-3c-B, Work 15.3; Notes SF-B9): A-4c0's
/// `Shuttle` in every call, except that once the test has called
/// [`TablePoison::poison_table`] in the current execution, a `mutex_lock`, a
/// `mutex_try_lock` or a `condvar_wait` on the mutex that guards
/// `nucleus_store::buf::table::Table` (by `std::any::type_name`) does what
/// `Shuttle` does, then releases and reports `Poisoned`.
///
/// Its `Harness` implementation, which needs the harness's trait, is in the
/// one test binary that includes the harness (`fs_harness.rs`).
pub struct TablePoison;

thread_local! {
    /// Whether the table's mutex is reported poisoned in this execution: the
    /// switch each execution's first line clears ([`TablePoison::clear`]).
    /// The harness runs an execution's tasks on one OS thread.
    static TABLE_POISONED: Cell<bool> = const { Cell::new(false) };
}

/// The name `std::any::type_name` gives the page table's type.
const TABLE: &str = "nucleus_store::buf::table::Table";

impl TablePoison {
    /// Clear the switch: the execution's first line.
    pub fn clear() {
        TABLE_POISONED.with(|on| on.set(false));
    }

    /// From now on, in this execution, the table's mutex answers as a panic
    /// left it.
    pub fn poison_table() {
        TABLE_POISONED.with(|on| on.set(true));
    }

    /// The name the backend matches the page table's type by, for a test to
    /// state against `std::any::type_name`.
    pub fn table_type_name() -> &'static str {
        TABLE
    }

    /// Whether a take of a mutex holding `T` is reported poisoned.
    fn reports<T: ?Sized>() -> bool {
        TABLE_POISONED.with(Cell::get) && type_name::<T>() == TABLE
    }
}

impl Primitives for TablePoison {
    type RawMutex<T: Send> = ModelMutex<T>;
    type RawGuard<'a, T: Send + 'a> = ModelMutexGuard<'a, T>;
    type RawCondvar = ModelCondvar;
    type RawAtomicU64 = ModelAtomicU64;
    type RawRwCell<T: Send + Sync> = ModelRwLock<T>;
    type RawReadGuard<'a, T: Send + Sync + 'a> = ModelRwLockReadGuard<'a, T>;
    type RawWriteGuard<'a, T: Send + Sync + 'a> = ModelRwLockWriteGuard<'a, T>;

    fn mutex_new<T: Send>(value: T) -> Self::RawMutex<T> {
        ModelMutex::new(value)
    }

    fn mutex_lock<T: Send>(m: &Self::RawMutex<T>) -> Result<Self::RawGuard<'_, T>, Poisoned> {
        // As A-4c0's `Shuttle` does, on the table's mutex once the switch is
        // on: acquired, then released at once and reported, which is how the
        // platform's mutex acquires a poisoned one.
        if TablePoison::reports::<T>() {
            drop(m.lock());
            return Err(Poisoned);
        }
        m.lock().map_err(|_| Poisoned)
    }

    fn mutex_try_lock<T: Send>(
        m: &Self::RawMutex<T>,
    ) -> Result<Option<Self::RawGuard<'_, T>>, Poisoned> {
        match m.try_lock() {
            // Acquired on the table's mutex once the switch is on: released
            // at once and reported.
            Ok(guard) if TablePoison::reports::<T>() => {
                drop(guard);
                Err(Poisoned)
            }
            Ok(guard) => Ok(Some(guard)),
            Err(ModelTryLockError::WouldBlock) => Ok(None),
            Err(ModelTryLockError::Poisoned(_)) => Err(Poisoned),
        }
    }

    fn condvar_new() -> Self::RawCondvar {
        ModelCondvar::new()
    }

    fn condvar_wait<'a, T: Send>(
        c: &Self::RawCondvar,
        g: Self::RawGuard<'a, T>,
    ) -> Result<Self::RawGuard<'a, T>, Poisoned> {
        // What `Shuttle` does: the thread parks on the condition variable
        // until it is woken. Then, on the table's mutex once the switch is
        // on, the guard it would hand back is released and the poison is
        // reported, as the platform's `Condvar::wait` reports a mutex a
        // panic poisoned while its caller waited.
        let waited = c.wait(g).map_err(|_| Poisoned);
        if TablePoison::reports::<T>() {
            drop(waited);
            Err(Poisoned)
        } else {
            waited
        }
    }

    /// The timed wait this backend has (card A-4c0-T, Work 8; ORCHESTRATOR
    /// AMENDMENT 1). `Shuttle`'s timed wait is out of reach here: this file
    /// is compiled by binaries that do not include the harness, and this
    /// backend's guard and condition variable are the model checker's own.
    /// So the call is exactly `condvar_wait`, `TablePoison`'s poison report
    /// included, answered `WaitEnd::Woken`; the time left is not read.
    ///
    /// `TablePoison` has no model clock, so a timed wait on it never times
    /// out. No test may use a timed wait on `TablePoison` (none does: it
    /// serves only A-3c-B's poison tests). A test that did would hang the
    /// model checker, which reports it as a deadlock: so the misuse fails
    /// loudly, never silently.
    fn condvar_wait_timeout<'a, T: Send>(
        c: &Self::RawCondvar,
        g: Self::RawGuard<'a, T>,
        _left: Duration,
    ) -> Result<(Self::RawGuard<'a, T>, WaitEnd), Poisoned> {
        TablePoison::condvar_wait(c, g).map(|guard| (guard, WaitEnd::Woken))
    }

    fn condvar_notify_one(c: &Self::RawCondvar) {
        c.notify_one();
    }

    fn condvar_notify_all(c: &Self::RawCondvar) {
        c.notify_all();
    }

    fn atomic_u64_new(v: u64) -> Self::RawAtomicU64 {
        ModelAtomicU64::new(v)
    }

    fn atomic_u64_load(a: &Self::RawAtomicU64) -> u64 {
        a.load(Ordering::SeqCst)
    }

    fn atomic_u64_store(a: &Self::RawAtomicU64, v: u64) {
        a.store(v, Ordering::SeqCst);
    }

    fn atomic_u64_fetch_add(a: &Self::RawAtomicU64, v: u64) -> u64 {
        a.fetch_add(v, Ordering::SeqCst)
    }

    fn atomic_u64_fetch_sub(a: &Self::RawAtomicU64, v: u64) -> u64 {
        a.fetch_sub(v, Ordering::SeqCst)
    }

    fn atomic_u64_compare_exchange(
        a: &Self::RawAtomicU64,
        current: u64,
        new: u64,
    ) -> Result<u64, u64> {
        a.compare_exchange(current, new, Ordering::SeqCst, Ordering::SeqCst)
    }

    fn rwcell_new<T: Send + Sync>(value: T) -> Self::RawRwCell<T> {
        ModelRwLock::new(value)
    }

    fn rwcell_try_read<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawReadGuard<'_, T>>, Poisoned> {
        match c.try_read() {
            Ok(guard) => Ok(Some(guard)),
            Err(ModelTryLockError::WouldBlock) => Ok(None),
            Err(ModelTryLockError::Poisoned(_)) => Err(Poisoned),
        }
    }

    fn rwcell_try_write<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawWriteGuard<'_, T>>, Poisoned> {
        match c.try_write() {
            Ok(guard) => Ok(Some(guard)),
            Err(ModelTryLockError::WouldBlock) => Ok(None),
            Err(ModelTryLockError::Poisoned(_)) => Err(Poisoned),
        }
    }

    // The one method whose name this file may not spell (card A-3c-B, Limit
    // 8): its definition is a macro the support module exports.
    yield_like_shuttle!();
}
