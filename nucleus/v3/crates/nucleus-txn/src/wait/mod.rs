//! Waiting for another transaction (C-T0 §6.3): the wait-for graph, the parking places, the
//! deadlock search, `lock_timeout`, the cancel flag, the poison's broadcast, and the queue of
//! relation and advisory locks.
//!
//! Card B-2b-A builds [`Session::wait_for`], the wait of row locks, prefix ranges and
//! `wait_for_lockers`. Card B-2b-B builds `queue` (queue.rs): the queue of relation and
//! advisory locks ([`Session::acquire`], [`Session::release`]) over a table of conflicts and a
//! rule that a test brings. The lock tables themselves come with B-1b and B-2a.
//!
//! Invariants owned:
//! - **I-LIVE**: (a) nobody stays asleep once the one who blocked it has unblocked its waiters
//!   or, for a request in a queue, once a walk has granted it; (b) one member of a cycle, and
//!   one only, gets 40P01, a cycle through queues included; (c) nobody gets it without a cycle
//!   of current waits, the edges a queued request stands for included; (d) a waiter returns
//!   once it is cancelled or its `lock_timeout` has passed, and searches once its acquire has
//!   waited for `deadlock_timeout`, however often it was woken; a queued request is granted by
//!   its look before any of these is answered.
//! - **I-FAIL-STOP** (docs/S-STORE.md §9.2), this layer's part: every wait has the poison mark in
//!   its predicate and wakes at the broadcast. A panic under one of this module's mutexes makes
//!   the mark before the mutex is released, and broadcasts after; so does a panic between a
//!   walk and the signals of those it granted.
//!
//! Card B-1c-A's [`timeline`](crate::timeline) uses the same parking places for a commit's wait
//! for its visibility (`Session::park_until_woken`: woken or poisoned, no cancel and no
//! deadline), the same guards for a panic (`MarkOnPanic`, `BroadcastOnPanic`, `Held`) and the
//! same `stop`, so that it has no joiner and no condition variable of its own.
//!
//! **Order.** The mutex of the graph and that of a place are leaves: neither is held while
//! anything else is taken, the other one included. One exception, for an object that has a
//! queue (C-T0 §2.6, §6.3 "Queueing"): a table's mutex, then the graph's, in this order and
//! never two tables'; what holds both may read and change the object's holders and its queue
//! (`queue`'s invariants). The graph's alone still serves a search.
//!
//! **A signal is never lost.** Whoever wakes a session sets something that its predicate reads
//! (its woken flag, its cancel flag, the mark) and then takes the mutex of its place and
//! notifies. The session tests its predicate under that mutex and gives it up only by sleeping.

mod graph;
mod queue;
#[cfg(test)]
mod queue_tests;
#[cfg(test)]
pub(crate) mod tests;

use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use nucleus_env::Env;
use nucleus_mem::{Account, List};
use nucleus_store::StoreError;
use nucleus_store::buf::{Joiner, Pool, Waiters};
use nucleus_store::poison::{ENGINE_INVARIANT, Sqlstate};
use nucleus_store::sync::{AtomicU64, Condvar, Mutex, MutexGuard, Primitives};

use crate::TxnError;
use graph::{Broken, Edge, Graph};
#[cfg(test)]
pub(crate) use queue::Hook;
#[cfg(test)]
use queue::Hooks;
pub use queue::{Answer, Lock, Mode, Modes, Object, Table};

/// Why a session's work is to stop (C-T0 §6.3 "Cancellation").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u64)]
pub enum Cancel {
    /// A cancel request.
    Request = 1,
    /// `statement_timeout`.
    StatementTimeout,
    /// `transaction_timeout`.
    TransactionTimeout,
    /// `idle_in_transaction_session_timeout`.
    IdleInTransaction,
}

impl Cancel {
    fn of(flag: u64) -> Option<Cancel> {
        use Cancel::{IdleInTransaction, Request, StatementTimeout, TransactionTimeout};
        [
            Request,
            StatementTimeout,
            TransactionTimeout,
            IdleInTransaction,
        ]
        .into_iter()
        .find(|c| *c as u64 == flag)
    }

    /// PostgreSQL 17's SQLSTATE for it.
    pub(crate) fn sqlstate(self) -> &'static str {
        match self {
            Cancel::Request | Cancel::StatementTimeout => "57014",
            Cancel::TransactionTimeout => "25P04",
            Cancel::IdleInTransaction => "25P03",
        }
    }

    /// PostgreSQL 17's words for it.
    pub(crate) fn message(self) -> &'static str {
        match self {
            Cancel::Request => "canceling statement due to user request",
            Cancel::StatementTimeout => "canceling statement due to statement timeout",
            Cancel::TransactionTimeout => "terminating connection due to transaction timeout",
            Cancel::IdleInTransaction => {
                "terminating connection due to idle-in-transaction timeout"
            }
        }
    }
}

/// What the holders of a transaction's locks and those who wait for them share of it (C-T0
/// §2.2). It outlives the transaction for as long as somebody has a handle.
pub struct Owner<P: Primitives> {
    slot: Slot,
    /// The wake generation in the upper bits, and 1 in the lowest once the transaction has
    /// ended. One word, so that one read tells both.
    word: AtomicU64<P>,
    /// The ts of its commit, or 0 (card B-1c-A, C-6): set by the sequencer's section once its
    /// record is appended, before anything makes that ts visible (C-T0 §3.1 step 1, I-VIS).
    committed: AtomicU64<P>,
}

const ENDED: u64 = 1;
const BUMP: u64 = 2;

/// A session's number, which its transaction has for as long as it lives.
pub(crate) type Slot = graph::Slot;

/// Somebody to wait for, as it was when its lock was found to be in the way. It must be read
/// under the mutex that guards that lock (C-T0 §6.3, WAIT-NO-GEN-RECHECK).
pub struct Blocker<P: Primitives> {
    owner: Arc<Owner<P>>,
    seen: u64,
}

impl<P: Primitives> Owner<P> {
    /// Whether the transaction has ended, so that its row locks are free.
    pub fn has_ended(&self) -> bool {
        self.word.load() & ENDED != 0
    }

    /// The owner as somebody to wait for, or `None` once it has ended.
    pub fn blocker(self: &Arc<Self>) -> Option<Blocker<P>> {
        let seen = self.word.load();
        (seen & ENDED == 0).then(|| Blocker {
            owner: Arc::clone(self),
            seen,
        })
    }

    /// The ts at which the transaction committed; `None` until it has, after an abort, and for
    /// a commit without data layers (C-T0 §3.1 step 0).
    pub fn commit_ts(&self) -> Option<u64> {
        let ts = self.committed.load();
        (ts != 0).then_some(ts)
    }

    /// The record is appended: from here on the owner is `Committed(ts)` (C-T0 §3.1 step 1).
    /// It has not ended: its locks count until [`Session::end`], since nothing visible may be
    /// released before it is (C-COMMIT-ORDER).
    pub(crate) fn set_committed(&self, ts: u64) {
        self.committed.store(ts);
    }
}

/// One acquire of a lock, over all its retries: when it gives up, and when it looks for a
/// deadlock. Both times count from its first wait.
pub struct Acquire {
    lock_timeout: Option<Duration>,
    deadlock_timeout: Duration,
    /// `lock_mem` of the transaction, which pays for the edges.
    memory: Arc<dyn Account>,
    first_wait: Option<Duration>,
}

impl Acquire {
    /// An acquire that has not waited yet. A `lock_timeout` of `None`
    /// or zero never passes.
    pub fn new(
        lock_timeout: Option<Duration>,
        deadlock_timeout: Duration,
        memory: &Arc<dyn Account>,
    ) -> Acquire {
        Acquire {
            lock_timeout: lock_timeout.filter(|t| !t.is_zero()),
            deadlock_timeout,
            memory: Arc::clone(memory),
            first_wait: None,
        }
    }

    /// When the acquire gives up, and when it looks for a deadlock: both from its first wait,
    /// which is now if it had none, and kept over all its retries (C-T0 §6.3 "Deadlock",
    /// "NOWAIT, SKIP LOCKED, `lock_timeout`"). The one wait of a queued request is made by the
    /// same rule.
    fn deadlines(&mut self, now: Duration) -> (Option<Duration>, Option<Duration>) {
        let begun = *self.first_wait.get_or_insert(now);
        (
            self.lock_timeout.and_then(|t| begun.checked_add(t)),
            begun.checked_add(self.deadlock_timeout),
        )
    }
}

/// A parking place: the woken flags of its sessions, and what they sleep on.
struct Place<P: Primitives> {
    woken: Mutex<P, Box<[bool]>>,
    signal: Condvar<P>,
}

/// The places are a fixed set, so that the broadcast reaches every waiter without a look at
/// anything that a mutex guards, which a panic can make unreadable.
struct Places<P: Primitives>(Box<[Place<P>]>);

impl<P: Primitives> Waiters for Places<P> {
    fn wake(&self) {
        for place in &self.0 {
            place.signal.notify_all_under(&place.woken);
        }
    }
}

/// The waits of a store's transactions.
pub struct Waits<E: Env, P: Primitives> {
    env: Arc<E>,
    pool: Arc<Pool<E::File, P>>,
    graph: Mutex<P, Graph>,
    places: Arc<Places<P>>,
    /// The slots that no session has.
    free: Mutex<P, Vec<Slot>>,
    sessions: u32,
    /// For tests (card B-1c-A): how often each slot slept in [`Session::park_until_woken`]. A
    /// plain atomic, and not the sync layer's: it adds no scheduling point.
    #[cfg(test)]
    slept: Box<[std::sync::atomic::AtomicUsize]>,
    /// For tests (S-STORE §15): whether a hook is set. A plain atomic, and not the sync
    /// layer's: a hook must not add a scheduling point to the schedules of the tests that set
    /// none.
    #[cfg(test)]
    hooked: std::sync::atomic::AtomicBool,
    /// For tests: what runs at the hooks.
    #[cfg(test)]
    hooks: Mutex<P, Hooks>,
}

/// The store, if this thread began to panic after the value was made. A guard that is taken
/// while a panic unwinds guards nothing that the panic can have left half done.
pub(crate) struct OnPanic<'a, E: Env, P: Primitives>(pub(crate) Option<&'a Waits<E, P>>);

impl<'a, E: Env, P: Primitives> OnPanic<'a, E, P> {
    pub(crate) fn new(waits: &'a Waits<E, P>) -> Self {
        OnPanic((!std::thread::panicking()).then_some(waits))
    }

    fn store(&self) -> Option<&'a Pool<E::File, P>> {
        self.0
            .filter(|_| std::thread::panicking())
            .map(|w| &*w.pool)
    }
}

/// Makes the mark. It goes before the mutex is released.
pub(crate) struct MarkOnPanic<'a, E: Env, P: Primitives>(pub(crate) OnPanic<'a, E, P>);
/// Broadcasts. It goes after the mutex is released.
pub(crate) struct BroadcastOnPanic<'a, E: Env, P: Primitives>(pub(crate) OnPanic<'a, E, P>);

impl<E: Env, P: Primitives> Drop for MarkOnPanic<'_, E, P> {
    fn drop(&mut self) {
        if let Some(pool) = self.0.store() {
            pool.poison().mark(ENGINE_INVARIANT);
        }
    }
}

impl<E: Env, P: Primitives> Drop for BroadcastOnPanic<'_, E, P> {
    fn drop(&mut self) {
        if let Some(pool) = self.0.store() {
            pool.broadcast();
        }
    }
}

/// One of this module's mutexes, held. The fields drop in this order.
pub(crate) struct Held<'a, E: Env, P: Primitives, T: Send> {
    mark: MarkOnPanic<'a, E, P>,
    guard: MutexGuard<'a, P, T>,
    broadcast: BroadcastOnPanic<'a, E, P>,
}

impl<E: Env, P: Primitives, T: Send> Deref for Held<'_, E, P, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<E: Env, P: Primitives, T: Send> DerefMut for Held<'_, E, P, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

impl<E: Env, P: Primitives, T: Send> Held<'_, E, P, T> {
    /// Sleep under this mutex until somebody notifies, or for at most `left`.
    fn sleep(self, signal: &Condvar<P>, left: Option<Duration>) -> Result<Self, StoreError> {
        // Bound in the reverse of `Held`'s order. Locals drop in the reverse of theirs, so the
        // mark goes before the broadcast here as the struct's own drops do, if the wait itself
        // panics; the guard is the wait's by then, and is let go there.
        let Held {
            broadcast,
            guard,
            mark,
        } = self;
        let guard = match left {
            None => signal.wait(guard)?,
            Some(left) => signal.wait_timeout(guard, left)?.0,
        };
        Ok(Held {
            mark,
            guard,
            broadcast,
        })
    }
}

impl<E: Env, P: Primitives> Waits<E, P> {
    /// The waits of the store of `pool`, for at most `sessions` sessions at a time, which share
    /// `places` parking places. It joins the poison's broadcast, so a store has one, and it is
    /// made where the store is opened, before any other thread has the pool.
    ///
    /// # Errors
    /// 22023 without a session or a place, or if the store has its waits already.
    pub fn new(
        env: Arc<E>,
        pool: Arc<Pool<E::File, P>>,
        sessions: u32,
        places: u32,
    ) -> Result<Arc<Waits<E, P>>, TxnError> {
        if sessions == 0 || sessions == u32::MAX || places == 0 {
            return Err(TxnError::Limits("no session, or no parking place"));
        }
        let place = || Place {
            woken: Mutex::new(vec![false; sessions.div_ceil(places) as usize].into()),
            signal: Condvar::new(),
        };
        let made = std::iter::repeat_with(place).take(places as usize);
        let places = Arc::new(Places(made.collect()));
        pool.join_broadcast(Joiner::Txn, Arc::clone(&places) as Arc<dyn Waiters>)
            .map_err(|_| TxnError::Limits("the store has its waits already"))?;
        Ok(Arc::new(Waits {
            env,
            pool,
            graph: Mutex::new(Graph::new(sessions as usize)),
            places,
            free: Mutex::new((0..sessions).rev().collect()),
            sessions,
            #[cfg(test)]
            slept: (0..sessions)
                .map(|_| std::sync::atomic::AtomicUsize::new(0))
                .collect(),
            #[cfg(test)]
            hooked: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            hooks: Mutex::new(Hooks(None, None)),
        }))
    }

    /// A new session, with a place to park for its whole life.
    ///
    /// # Errors
    /// 53300 when there are as many as may be; the poison's error.
    pub fn session(self: &Arc<Self>) -> Result<Session<E, P>, TxnError> {
        self.check()?;
        let slot = self.hold(&self.free)?.pop();
        let slot = slot.ok_or(TxnError::TooManySessions)?;
        Ok(Session {
            waits: Arc::clone(self),
            slot,
            cancelled: Arc::new(AtomicU64::new(0)),
            owner: Arc::new(Owner {
                slot,
                word: AtomicU64::new(ENDED),
                committed: AtomicU64::new(0),
            }),
            to_wake: vec![0; self.sessions.div_ceil(u64::BITS) as usize].into(),
        })
    }

    /// Take one of this module's mutexes. The caller holds none of them.
    pub(crate) fn hold<'a, T: Send>(
        &'a self,
        mutex: &'a Mutex<P, T>,
    ) -> Result<Held<'a, E, P, T>, TxnError> {
        let broadcast = BroadcastOnPanic(OnPanic::new(self));
        let guard = mutex.lock().map_err(|_| self.stop())?;
        Ok(Held {
            mark: MarkOnPanic(OnPanic::new(self)),
            guard,
            broadcast,
        })
    }

    /// The poison's error, after making the mark if nobody has, and a broadcast at once.
    /// The caller holds no mutex.
    pub(crate) fn stop(&self) -> TxnError {
        self.stopped(ENGINE_INVARIANT)
    }

    /// The poison's error for a failure `e` of the store that this layer met on the commit
    /// path (card B-1c-B): as [`Self::stop`], with the class of `e` if that class poisons in an
    /// operation (docs/S-STORE.md §9.2), and XX000 otherwise. An error of a class that marks
    /// nothing, met where only a failing store can answer, is an engine invariant violation
    /// there, as the WAL's own `fail` has it. A mark made already stays, with its class: the
    /// failing call has marked and broadcast, and this makes neither a second mark nor a second
    /// broadcast. The caller holds no mutex.
    pub(crate) fn stop_with(&self, e: &StoreError) -> TxnError {
        let class = e.sqlstate();
        let class = if class.poisons_in_operation() {
            class
        } else {
            ENGINE_INVARIANT
        };
        self.stopped(class)
    }

    /// The mark with `class` if nobody has made it, the broadcast then, and the error of the
    /// mark that stands.
    fn stopped(&self, class: Sqlstate) -> TxnError {
        if self.pool.poison().mark(class) {
            self.broadcast();
        }
        TxnError::Stopped(self.pool.poison().class().unwrap_or(ENGINE_INVARIANT))
    }

    /// The mark alone, XX000, for a stop whose broadcast is to follow the releases of what its
    /// thread holds, as a panic's guards order them (card B-1c-D: a section of the sequencer
    /// that is lost). `true` iff this call made the store's mark; a mark made already stays,
    /// with its class, and the broadcast is then its maker's.
    pub(crate) fn mark(&self) -> bool {
        self.pool.poison().mark(ENGINE_INVARIANT)
    }

    /// The broadcast of a mark that [`Self::mark`] made, once nothing is held.
    pub(crate) fn broadcast(&self) {
        self.pool.broadcast();
    }

    /// The poison's error, if the store has stopped (S-STORE §9.2 item 2).
    pub(crate) fn check(&self) -> Result<(), TxnError> {
        let class = self.pool.poison().class();
        class.map_or(Ok(()), |c| Err(TxnError::Stopped(c)))
    }

    /// Run `f` under the graph's mutex. A graph that is not as this module left it stops the
    /// store.
    fn on_graph<T>(&self, f: impl FnOnce(&mut Graph) -> Result<T, Broken>) -> Result<T, TxnError> {
        let done = f(&mut *self.hold(&self.graph)?);
        done.map_err(|_| self.stop())
    }

    /// The place of a slot, and the number of its flag there.
    fn place(&self, slot: Slot) -> Result<(&Place<P>, usize), TxnError> {
        let (slot, places) = (slot as usize, self.places.0.len());
        let place = self
            .places
            .0
            .get(slot % places)
            .ok_or_else(|| self.stop())?;
        Ok((place, slot / places))
    }

    /// For tests (card B-1c-A): how often `slot` slept in [`Session::park_until_woken`].
    #[cfg(test)]
    pub(crate) fn slept(&self, slot: Slot) -> usize {
        self.slept
            .get(slot as usize)
            .map_or(0, |slept| slept.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// Set a session's woken flag. With `true`, signal it as well.
    pub(crate) fn set_woken(&self, slot: Slot, to: bool) -> Result<(), TxnError> {
        let (place, flag) = self.place(slot)?;
        let mut woken = self.hold(&place.woken)?;
        if let Some(woken) = woken.get_mut(flag) {
            *woken = to;
        }
        if to {
            // All of them: the place may be another session's too.
            place.signal.notify_all();
        }
        Ok(())
    }
}

/// Note in `to_wake` that `waiter` is to be woken: one bit for each slot, as [`Session`] keeps
/// them. Whoever filled `to_wake` under its mutex calls [`Session::signal`] once it is let go.
pub(crate) fn wake(to_wake: &mut [u64], waiter: Slot) {
    if let Some(word) = to_wake.get_mut((waiter / u64::BITS) as usize) {
        *word |= 1 << (waiter % u64::BITS);
    }
}

/// A session's part in the waits: its parking place, its cancel flag and its transaction.
///
/// A session has one transaction at a time. Work that needs a second one beside it, as a
/// sequence's reservation does, takes a second session.
pub struct Session<E: Env, P: Primitives> {
    waits: Arc<Waits<E, P>>,
    slot: Slot,
    cancelled: Arc<AtomicU64<P>>,
    /// The transaction, or the last one, which has ended.
    owner: Arc<Owner<P>>,
    /// One bit for each slot: whom a release has to wake. Empty outside
    /// [`Session::wake_waiters`]; made once, so that a release allocates nothing.
    to_wake: Box<[u64]>,
}

/// Cancels a session's work from another thread.
pub struct Canceller<E: Env, P: Primitives> {
    waits: Arc<Waits<E, P>>,
    slot: Slot,
    cancelled: Arc<AtomicU64<P>>,
}

impl<E: Env, P: Primitives> Clone for Canceller<E, P> {
    fn clone(&self) -> Self {
        Canceller {
            waits: Arc::clone(&self.waits),
            slot: self.slot,
            cancelled: Arc::clone(&self.cancelled),
        }
    }
}

impl<E: Env, P: Primitives> Canceller<E, P> {
    /// Set the cancel flag and wake the session if it is parked. A cause that is set already
    /// stays. Once the session is gone this does nothing.
    ///
    /// # Errors
    /// The poison's error.
    pub fn cancel(&self, why: Cancel) -> Result<(), TxnError> {
        // A failure says that the flag is set, and then so is the signal, or it will be.
        let _ = self.cancelled.compare_exchange(0, why as u64);
        // Not the woken flag: the wait is not over because the holder let go.
        let (place, _) = self.waits.place(self.slot)?;
        let _held = self.waits.hold(&place.woken)?;
        place.signal.notify_all();
        Ok(())
    }
}

impl<E: Env, P: Primitives> Session<E, P> {
    /// Begin the session's next transaction.
    ///
    /// # Errors
    /// 25001 while it has one; the poison's error.
    pub fn begin(&mut self) -> Result<&Arc<Owner<P>>, TxnError> {
        self.waits.check()?;
        if !self.owner.has_ended() {
            return Err(TxnError::Begun);
        }
        self.owner = Arc::new(Owner {
            slot: self.slot,
            word: AtomicU64::new(0),
            committed: AtomicU64::new(0),
        });
        Ok(&self.owner)
    }

    /// The session's transaction, or its last one, which has ended.
    pub fn owner(&self) -> &Arc<Owner<P>> {
        &self.owner
    }

    /// The session's number: its place's, and what a waker names in [`Session::to_wake`].
    pub(crate) fn slot(&self) -> Slot {
        self.slot
    }

    /// The bits of those whom the caller has to wake, one for each slot (C-T0 §6.3 "Waking",
    /// "The releaser grants"). Whoever sets them under a mutex calls [`Session::signal`] once it
    /// has let go of every mutex. The name is the field's, not a conversion.
    #[allow(
        clippy::wrong_self_convention,
        reason = "the card's name for the field's bits"
    )]
    pub(crate) fn to_wake(&mut self) -> &mut [u64] {
        &mut self.to_wake
    }

    /// The transaction let go of something and lives on: wake those who wait for it, so that
    /// they try again. The caller has made the change under the mutex that guards it, and holds
    /// no latch, pin or mutex.
    ///
    /// # Errors
    /// The poison's error.
    pub fn unblocked(&mut self) -> Result<(), TxnError> {
        self.owner.word.fetch_add(BUMP);
        self.wake_waiters()
    }

    /// The transaction ends, by commit or by abort: whoever finds one of its row locks from
    /// here on passes it, and those who wait for it wake. The caller holds no latch, pin or
    /// mutex. Again after the end it does nothing.
    ///
    /// # Errors
    /// The poison's error. The transaction has ended then too.
    pub fn end(&mut self) -> Result<(), TxnError> {
        if self.owner.has_ended() {
            return Ok(());
        }
        // The session alone writes the word.
        self.owner.word.fetch_add(ENDED);
        self.wake_waiters()
    }

    fn wake_waiters(&mut self) -> Result<(), TxnError> {
        let Session {
            waits,
            slot,
            to_wake,
            ..
        } = self;
        waits.on_graph(|graph| graph.unblock(*slot, |waiter| wake(to_wake, waiter)))?;
        self.signal()
    }

    /// Wake those whom `to_wake` names, and empty it (C-T0 §6.3 "Waking", "The releaser
    /// grants"). The caller has made the change under the mutex that guards it, has let go of
    /// every mutex, and holds no latch or pin: a place's mutex is taken with nothing else held.
    ///
    /// # Errors
    /// The poison's error.
    pub(crate) fn signal(&mut self) -> Result<(), TxnError> {
        let Session { waits, to_wake, .. } = self;
        for (n, word) in to_wake.iter_mut().enumerate() {
            while *word != 0 {
                let waiter = n as u32 * u64::BITS + word.trailing_zeros();
                *word &= *word - 1;
                waits.set_woken(waiter, true)?;
            }
        }
        Ok(())
    }

    /// What cancels this session's work from another thread.
    pub fn canceller(&self) -> Canceller<E, P> {
        Canceller {
            waits: Arc::clone(&self.waits),
            slot: self.slot,
            cancelled: Arc::clone(&self.cancelled),
        }
    }

    /// A check point (C-T0 §6.3 "Cancellation").
    ///
    /// # Errors
    /// The error of the cancel's cause, for as long as the flag is set.
    pub fn check_cancelled(&self) -> Result<(), TxnError> {
        Cancel::of(self.cancelled.load()).map_or(Ok(()), |c| Err(TxnError::Canceled(c)))
    }

    /// The session has acted on its cancel flag.
    pub fn clear_cancelled(&self) {
        self.cancelled.store(0);
    }

    /// Wait until one of `blockers` has ended or let go of something (C-T0 §6.3). `Ok` says that
    /// the acquire is to try again, not that the lock is free. The caller holds no latch, pin or
    /// mutex.
    ///
    /// # Errors
    /// In this order: the poison's error; 40P01 for the member of a cycle that finds it; the
    /// cancel's error; 55P03 once `lock_timeout` has passed. Also 53200 if the transaction may
    /// not have the memory for its edges.
    pub fn wait_for(
        &mut self,
        acquire: &mut Acquire,
        blockers: &[Blocker<P>],
    ) -> Result<(), TxnError> {
        let waits = &*self.waits;
        let (lock_at, search_at) = acquire.deadlines(waits.env.now());

        let mut edges = List::new(&acquire.memory);
        edges.room(blockers.len())?;
        for blocker in blockers {
            edges.push(Edge::to(blocker.owner.slot))?;
        }
        // Taken out where the wait begins. What stays goes outside the graph's mutex, since its
        // account may take one of its own.
        let mut edges = Some(edges);
        // Before the edges are in: a wake after that is for this wait.
        waits.set_woken(self.slot, false)?;
        let waiting = waits.on_graph(|graph| {
            // Under the mutex under which a waker looks for waiters: it has either changed the
            // word already, or will find the edge.
            let stands = |b: &Blocker<P>| b.owner.word.load() == b.seen;
            if blockers.is_empty()
                || waits.check().is_err()
                || self.cancelled.load() != 0
                || !blockers.iter().all(stands)
            {
                return Ok(false);
            }
            edges
                .take()
                .map_or(Ok(()), |e| graph.insert(self.slot, e))?;
            Ok(true)
        })?;
        let mut cycle = Ok(false);
        if waiting {
            cycle = self.sleep(lock_at, search_at);
            drop(waits.on_graph(|graph| graph.remove(self.slot))?);
        }
        waits.check()?;
        if cycle? {
            return Err(TxnError::Deadlock);
        }
        self.check_cancelled()?;
        if lock_at.is_some_and(|at| at <= waits.env.now()) {
            return Err(TxnError::LockTimeout);
        }
        Ok(())
    }

    /// Sleep until the wait is over, and search once on the way if it lasts until `search_at`.
    /// `true` if that search found a cycle, which it has then broken.
    fn sleep(
        &self,
        lock_at: Option<Duration>,
        mut search_at: Option<Duration>,
    ) -> Result<bool, TxnError> {
        while self.park(lock_at, search_at)? {
            search_at = None;
            let found = self.waits.on_graph(|graph| {
                let cycle = graph.on_cycle(self.slot)?;
                // Before the mutex is released, so that no other member finds this cycle.
                let edges = if cycle {
                    graph.remove(self.slot)?
                } else {
                    None
                };
                Ok((cycle, edges))
            })?;
            if found.0 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Sleep until woken, or until the store stops (card B-1c-A: the wait of a commit for
    /// `visible_ts`, C-T0 §3.4). Under the place's mutex, it returns if the woken flag is set
    /// or the store is marked, and otherwise sleeps untimed; the flag is what [`Self::signal`]
    /// sets, and the poison's broadcast reaches the place (S-STORE §9.2 items 3 and 4). No
    /// cancel and no deadline end it: after §3.1 step 1 a commit never aborts. The caller holds
    /// no latch, pin, room or mutex.
    ///
    /// # Errors
    /// The poison's error.
    pub(crate) fn park_until_woken(&self) -> Result<(), TxnError> {
        let waits = &*self.waits;
        let (place, flag) = waits.place(self.slot)?;
        let mut woken = waits.hold(&place.woken)?;
        while woken.get(flag).is_none_or(|w| !*w) && waits.check().is_ok() {
            #[cfg(test)]
            if let Some(slept) = waits.slept.get(self.slot as usize) {
                slept.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            woken = woken.sleep(&place.signal, None).map_err(|_| waits.stop())?;
        }
        waits.check()
    }

    /// Park until the wait is over (`false`) or the search is due (`true`).
    fn park(
        &self,
        lock_at: Option<Duration>,
        search_at: Option<Duration>,
    ) -> Result<bool, TxnError> {
        let waits = &*self.waits;
        let (place, flag) = waits.place(self.slot)?;
        let mut woken = waits.hold(&place.woken)?;
        loop {
            let now = waits.env.now();
            let passed = |at: Option<Duration>| at.is_some_and(|at| at <= now);
            if woken.get(flag).is_none_or(|w| *w)
                || waits.check().is_err()
                || self.cancelled.load() != 0
                || passed(lock_at)
            {
                return Ok(false);
            }
            if passed(search_at) {
                return Ok(true);
            }
            let next = lock_at.into_iter().chain(search_at).min();
            let left = next.map(|at| at.saturating_sub(now));
            woken = woken.sleep(&place.signal, left).map_err(|_| waits.stop())?;
        }
    }
}

impl<E: Env, P: Primitives> Drop for Session<E, P> {
    fn drop(&mut self) {
        // An error is the poison's, and then nobody waits any more.
        let _ = self.end();
        if let Ok(mut free) = self.waits.hold(&self.waits.free) {
            free.push(self.slot);
        }
    }
}
