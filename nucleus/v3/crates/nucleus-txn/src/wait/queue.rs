//! The queue of relation and advisory locks (C-T0 §6.3 "Queueing"; card B-2b-B): what a lock
//! is, the object that holds the locks on one key and the requests that wait for it, the table
//! of a kind of lock, and how a request joins, waits and leaves.
//!
//! Card B-2a builds the two tables on this: the rule for where a request goes, with the early
//! 40P01 of C-T0 §6.3 "Queueing", the charge to `lock_mem`, and the calls at commit, abort and
//! `ROLLBACK TO`. Nobody calls [`Session::acquire`] and [`Session::release`] yet but tests.
//!
//! Invariants owned:
//! - **The order of the mutexes** (C-T0 §2.6 "Short internal mutexes"; §6.3 "Queueing"). A
//!   table's mutex, then the graph's; never the other way, and never two tables' at once. A
//!   place's mutex is taken with neither held. [`Waits::stop`] and every broadcast run with no
//!   mutex of this module held: on a panic, mark, release the graph, release the table,
//!   broadcast, which is the order in which [`Both`]'s fields drop.
//! - **One without a queue is in its table**, under the table's mutex alone, and changes there;
//!   one with a queue lies in the graph's slab and changes only under both mutexes, so whoever
//!   holds either may read its holders and its queue (a search begun by `wait_for` holds the
//!   graph's alone, C-T0 §2.6).
//! - **Room before change.** [`Object::make_room`] runs before anything is changed, and the
//!   holders always have room for every request: a grant is a push into room that is there. So
//!   the walk allocates nothing, charges nothing, waits for nothing, and has no error.
//! - **`request` is the grant.** Only the walk and the request's own session write a node's
//!   request; `None` says that the request is a holder now, whatever its session has seen.
//! - **A grant beats the clock.** A woken request looks at its request before it looks at its
//!   search, its cancel flag or its `lock_timeout` (C-T0 §6.3 "The wait").

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use std::time::Duration;

use nucleus_env::Env;
use nucleus_store::sync::{AtomicU64, Mutex, MutexGuard, Primitives};

use super::graph::{Broken, Graph, Slot};
use super::{Acquire, BroadcastOnPanic, Cancel, MarkOnPanic, OnPanic, Session, Waits, wake};
use crate::TxnError;

/// A lock mode: 0 to 7. [`Mode::new`] answers `None` above 7.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mode(u8);

impl Mode {
    /// The mode number `n`, or `None` if there are but eight.
    pub const fn new(n: u8) -> Option<Mode> {
        if n < 8 { Some(Mode(n)) } else { None }
    }

    /// Its bit in a mask of modes.
    pub(super) fn bit(self) -> u8 {
        1 << self.0
    }

    /// Its number, as a place in an array of eight.
    pub(super) fn index(self) -> usize {
        usize::from(self.0)
    }
}

/// For each mode, the modes it conflicts with, one bit each. Symmetric (C-T0 §6.1 "Relation
/// locks", "Advisory locks").
#[derive(Debug)]
pub struct Modes(pub [u8; 8]);

impl Modes {
    /// The mask of the modes that conflict with `mode`.
    pub fn conflicts(&self, mode: Mode) -> u8 {
        // A mode is below eight, so its mask is there; a `get` keeps the crate free of indexing.
        self.0.get(mode.index()).copied().unwrap_or(0)
    }
}

/// A held lock, or a request. One for each transaction, object and mode.
#[derive(Debug, Clone, Copy)]
pub struct Lock {
    slot: Slot,
    mode: Mode,
    own: u8,
}

impl Lock {
    /// A lock that `slot` holds in `mode`.
    pub(super) fn held(slot: Slot, mode: Mode) -> Lock {
        Lock { slot, mode, own: 0 }
    }

    /// A request of `slot` for `mode`, whose transaction holds `own` on the object.
    pub(super) fn request(slot: Slot, mode: Mode, own: u8) -> Lock {
        Lock { slot, mode, own }
    }

    /// The mode.
    pub fn mode(&self) -> Mode {
        self.mode
    }

    /// The modes the request's transaction holds on the object; zero for a held lock.
    pub fn own(&self) -> u8 {
        self.own
    }

    /// The session that holds or asks.
    pub(super) fn slot(&self) -> Slot {
        self.slot
    }
}

/// What one deadlock search has expanded already in one object (C-T0 §6.3 "Deadlock"): the
/// search's number, so that the marks of an older search count for nothing; the modes the
/// searcher itself holds there, which stand outside the marks; which modes' holders were
/// expanded; and, for each mode, from which place on its requests still have to be looked at.
#[derive(Debug, Default)]
pub(super) struct Marks {
    pub(super) search: u64,
    pub(super) mine: u8,
    pub(super) holders: u8,
    pub(super) requests: [u32; 8],
}

/// One lockable object of a table: who holds it and who asks for it. Its holders and its queue
/// are two lists of the same small record (Q-3): a walk is one pass over them, and a grant
/// moves a record from the queue to the end of the holders.
#[derive(Debug)]
pub struct Object {
    /// The conflicts of the table the object is in.
    pub(super) modes: &'static Modes,
    /// The holders, and then room for every request.
    pub(super) holders: Vec<Lock>,
    /// The requests, the front first.
    pub(super) queue: Vec<Lock>,
    /// How many holders for each mode.
    pub(super) held: [u32; 8],
    /// What the last search expanded here.
    pub(super) marks: Marks,
}

impl Object {
    /// What a record pays for, as B-2a charges `lock_mem` (C-T0 §6.1 "Memory"): the object's
    /// header, and its room, as if it were alone there.
    pub const RECORD_BYTES: usize = size_of::<Object>() + 8 * size_of::<Lock>();

    /// An object nobody holds and nobody asks for, with the conflicts of `modes`.
    pub(super) fn new(modes: &'static Modes) -> Object {
        Object {
            modes,
            holders: Vec::new(),
            queue: Vec::new(),
            held: [0; 8],
            marks: Marks::default(),
        }
    }

    /// Its queue, the front first.
    pub fn queue(&self) -> &[Lock] {
        &self.queue
    }

    /// The modes held on it by anybody but the transaction whose modes here are `own`.
    pub fn held_by_others(&self, own: u8) -> u8 {
        self.held.iter().enumerate().fold(0, |modes, (k, n)| {
            if *n > u32::from(own >> k & 1) {
                modes | 1 << k
            } else {
                modes
            }
        })
    }

    /// The modes that conflict with `mode`.
    pub fn conflicts(&self, mode: Mode) -> u8 {
        self.modes.conflicts(mode)
    }

    /// The modes `slot` holds on it.
    pub(super) fn own(&self, slot: Slot) -> u8 {
        self.holders
            .iter()
            .filter(|h| h.slot == slot)
            .fold(0, |modes, h| modes | h.mode.bit())
    }

    /// Whether `slot` holds a lock on it. For tests, until B-2a asks.
    #[cfg(test)]
    pub(super) fn holds(&self, slot: Slot) -> bool {
        self.holders.iter().any(|h| h.slot == slot)
    }

    /// A bit for each mode that has a holder.
    pub(super) fn held_modes(&self) -> u8 {
        self.held.iter().enumerate().fold(
            0,
            |modes, (k, n)| if *n > 0 { modes | 1 << k } else { modes },
        )
    }

    /// The modes asked for by the requests before place `at`.
    pub(super) fn asked_before(&self, at: usize) -> u8 {
        self.queue
            .iter()
            .take(at)
            .fold(0, |modes, q| modes | q.mode.bit())
    }

    /// Whether nobody holds it and nobody asks for it.
    pub(super) fn is_empty(&self) -> bool {
        self.holders.is_empty() && self.queue.is_empty()
    }

    /// Room for one more request, and for it as a holder: before anything is changed, so that
    /// the change itself cannot fail.
    pub(super) fn make_room(&mut self) {
        self.holders.reserve(self.queue.len() + 1);
        self.queue.reserve(1);
    }

    /// A holder. The room is made already.
    pub(super) fn add(&mut self, lock: Lock) {
        if let Some(n) = self.held.get_mut(lock.mode.index()) {
            *n += 1;
        }
        self.holders.push(lock);
    }

    /// Take out the locks `slot` holds on it whose modes are in `modes`.
    pub(super) fn drop_holds(&mut self, slot: Slot, modes: u8) {
        let held = &mut self.held;
        self.holders.retain(|h| {
            let go = h.slot == slot && h.mode.bit() & modes != 0;
            if go && let Some(n) = held.get_mut(h.mode.index()) {
                *n -= 1;
            }
            !go
        });
    }

    /// A request at place `at`; the places behind it move back. The room is made already.
    pub(super) fn push_request(&mut self, at: usize, request: Lock) {
        self.queue.insert(at, request);
    }

    /// The request at place `at`, out of the queue.
    pub(super) fn pull_request(&mut self, at: usize) -> Option<Lock> {
        if at < self.queue.len() {
            Some(self.queue.remove(at))
        } else {
            None
        }
    }
}

/// In a graph's node, beside `edges`: the request the session has in a queue. `None`: it does
/// not queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Request {
    pub(super) object: u32,
    pub(super) mode: Mode,
    pub(super) place: u32,
}

/// Where the object of a key is: in the table, or in the graph's slab, at that place, once it
/// has a queue.
#[derive(Debug)]
enum Home {
    Here(Box<Object>),
    Queued(u32),
}

/// One kind of lock: the objects somebody holds or asks for, by key.
pub struct Table<K: Ord + Copy + Send, P: Primitives> {
    modes: &'static Modes,
    objects: Mutex<P, BTreeMap<K, Home>>,
}

impl<K: Ord + Copy + Send, P: Primitives> Table<K, P> {
    /// A table of locks that conflict as `modes` say.
    pub fn new(modes: &'static Modes) -> Self {
        Table {
            modes,
            objects: Mutex::new(BTreeMap::new()),
        }
    }

    /// For tests: whether the table's mutex is free, as a probe in the broadcast sees it. A
    /// poisoned one is let go too: it is refused at once, and a held one blocks.
    #[cfg(test)]
    pub(super) fn is_free(&self) -> bool {
        !matches!(self.objects.try_lock(), Ok(None))
    }

    /// For tests: whether `slot` holds a lock on `key`, and whether it asks for one. The
    /// table's mutex, then the graph's.
    #[cfg(test)]
    pub(super) fn state(
        &self,
        graph: &Mutex<P, Graph>,
        key: K,
        slot: Slot,
    ) -> Result<(bool, bool), TxnError> {
        let objects = self
            .objects
            .lock()
            .map_err(|_| TxnError::Limits("poisoned"))?;
        match objects.get(&key) {
            None => Ok((false, false)),
            Some(Home::Here(object)) => Ok((object.holds(slot), false)),
            Some(Home::Queued(place)) => {
                let graph = graph.lock().map_err(|_| TxnError::Limits("poisoned"))?;
                let object = graph
                    .object(*place)
                    .map_err(|_| TxnError::Limits("no object"))?;
                Ok((
                    object.holds(slot),
                    object.queue().iter().any(|q| q.slot() == slot),
                ))
            }
        }
    }
}

/// What a table's rule says of a request (C-T0 §6.3 "Queueing"). Card B-2a brings
/// PostgreSQL's; a test brings its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    /// Hold the lock at once.
    Hold,
    /// Join the queue at this place; 0 is the front.
    Join(usize),
    /// Do not wait, and return this error.
    Refuse(TxnError),
}

/// How a join ended.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Joined {
    /// The lock is held.
    Holds,
    /// The request is in the queue: its session has to wait.
    Waits,
}

/// What a look at a queued request found.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Look {
    /// The wait is over: the request was granted, and answers `Ok`, or the cancel's error with
    /// the lock kept; or the store is poisoned, and it answers the poison's error.
    Done(Result<(), TxnError>),
    /// No answer: the session sleeps on, in the same wait.
    Sleeps,
    /// The request left the queue with this error, and those its leaving granted wait for their
    /// signals.
    Left(TxnError),
}

/// What stage B of a join did.
enum Entered {
    /// As [`Joined::Holds`].
    Holds,
    /// As [`Joined::Waits`].
    Waits,
    /// As [`Answer::Refuse`].
    Refused(TxnError),
}

/// A table's mutex and the graph's, held. The fields drop in this order: the mark, the graph,
/// the table, the broadcast.
struct Both<'a, E: Env, P: Primitives, K: Ord + Copy + Send> {
    mark: MarkOnPanic<'a, E, P>,
    graph: MutexGuard<'a, P, Graph>,
    table: MutexGuard<'a, P, BTreeMap<K, Home>>,
    broadcast: BroadcastOnPanic<'a, E, P>,
}

impl<E: Env, P: Primitives, K: Ord + Copy + Send> Both<'_, E, P, K> {
    /// The place in the slab of the object of `key`, which has a queue.
    fn place(&self, key: K) -> Result<u32, Broken> {
        match self.table.get(&key) {
            Some(Home::Queued(place)) => Ok(*place),
            _ => Err(Broken),
        }
    }

    /// Change the object at `place`: out of the slab for the change, and back on every path.
    fn change(&mut self, place: u32, change: impl FnOnce(&mut Object)) -> Result<(), Broken> {
        let mut object = self.graph.take(place)?;
        change(&mut object);
        self.graph.put(place, object)
    }

    /// Walk the queue of the object at `place`, putting those the walk grants into `to_wake`,
    /// and then see to its home: back into the table once its queue is empty, and away once
    /// nobody holds it (C-T0 §6.3 "The releaser grants").
    fn settle(&mut self, key: K, place: u32, to_wake: &mut Box<[u64]>) -> Result<(), Broken> {
        self.graph.walk(place, &mut |slot| wake(to_wake, slot))?;
        if self.graph.requests(place)? != 0 {
            return Ok(());
        }
        let object = self.graph.take(place)?;
        self.graph.unplace(place)?;
        let home = self
            .table
            .get_mut(&key)
            .filter(|home| matches!(home, Home::Queued(there) if *there == place))
            .ok_or(Broken)?;
        if object.is_empty() {
            self.table.remove(&key);
        } else {
            *home = Home::Here(object);
        }
        Ok(())
    }
}

impl<E: Env, P: Primitives> Waits<E, P> {
    /// Take a table's mutex, then the graph's, in this order and no other (C-T0 §2.6 "Short
    /// internal mutexes"). The caller holds neither, and no other table's.
    fn both<'a, K: Ord + Copy + Send>(
        &'a self,
        table: &'a Table<K, P>,
    ) -> Result<Both<'a, E, P, K>, TxnError> {
        let broadcast = BroadcastOnPanic(OnPanic::new(self));
        let table = table.objects.lock().map_err(|_| self.stop())?;
        let Ok(graph) = self.graph.lock() else {
            drop(table); // stop() broadcasts, so no mutex may be held
            return Err(self.stop());
        };
        let both = Both {
            mark: MarkOnPanic(OnPanic::new(self)),
            graph,
            table,
            broadcast,
        };
        // Both guards are armed when the section begins on a thread that is not panicking, so
        // the store is held here: each gives it up if nothing came of it, and each acts if a
        // panic begins before the section ends. That panic's mark is made before the mutexes
        // are let go, and its broadcast follows, by the order of the fields. A thread that is
        // unwinding already arms neither (decision D-6 of card B-2b-A): that panic's own
        // guards have acted, and a guard taken while a panic unwinds marks nothing and
        // broadcasts nothing, so a session that goes in somebody else's panic lets its locks
        // go without stopping the store.
        debug_assert!(
            std::thread::panicking() || (both.mark.0.0.is_some() && both.broadcast.0.0.is_some())
        );
        #[cfg(test)]
        {
            self.fire(Hook::InBoth);
        }
        Ok(both)
    }
}

impl<E: Env, P: Primitives> Session<E, P> {
    /// Take a lock: join the object's queue if the rule says so, and wait for the grant (C-T0
    /// §6.3 "Queueing"). `rule` gets the object and the modes this transaction holds on it,
    /// and says whether to hold, where to join, or to refuse; it runs under the table's mutex.
    ///
    /// A mode is held once, however often the transaction asks for it (C-T0 §6.1: a
    /// transaction's own modes never conflict with each other). Asked for again, it is held
    /// already: the rule is not asked, nothing is added, and a queue of others on the object
    /// does not make the holder wait for what it has. So one [`Session::release`] lets it go;
    /// a count of how often it was taken, as a session-level advisory lock needs, is the
    /// caller's.
    ///
    /// # Errors
    ///
    /// In this order: the poison's error; what [`Answer::Refuse`] gave; then from the wait, as
    /// `Session::wait_queued` answers. The poison's error and the cancel's error come from
    /// stage B of the join, and so may a refusal: a lock that is free, or held already in this
    /// mode, is granted by stage A, which looks at neither the poison mark nor the cancel
    /// flag.
    pub fn acquire<K: Ord + Copy + Send>(
        &mut self,
        table: &Table<K, P>,
        key: K,
        mode: Mode,
        acquire: &mut Acquire,
        rule: impl Fn(&Object, u8) -> Answer,
    ) -> Result<(), TxnError> {
        match self.join(table, key, mode, rule)? {
            Joined::Holds => Ok(()),
            Joined::Waits => self.wait_queued(table, key, acquire),
        }
    }

    /// Look for the conflict, and hold the lock or join the queue. Two stages: under the
    /// table's mutex alone while the object has no queue, since a lock without a conflict never
    /// takes the graph's mutex (Q-1); then, if the rule says join or the object has a queue
    /// already, under both, where the rule is asked again on the object as it is now. In both,
    /// a mode the transaction holds on the object already is held at once, and the rule is not
    /// asked. Nothing is changed before both are held and the poison and the cancel flag are
    /// found clear, as `wait_for`'s step 1 finds them.
    ///
    /// # Errors
    ///
    /// In this order: the poison's error; the cancel's error; what [`Answer::Refuse`] gave.
    /// These are stage B's, where nothing has changed yet: a lock that is free, or held already
    /// in this mode, is granted by stage A, which looks at neither the poison mark nor the
    /// cancel flag.
    pub(super) fn join<K: Ord + Copy + Send>(
        &mut self,
        table: &Table<K, P>,
        key: K,
        mode: Mode,
        rule: impl Fn(&Object, u8) -> Answer,
    ) -> Result<Joined, TxnError> {
        let waits = &*self.waits;
        // A. The table's mutex alone.
        {
            let mut objects = waits.hold(&table.objects)?;
            if matches!(objects.get(&key), None | Some(Home::Here(_))) {
                objects
                    .entry(key)
                    .or_insert_with(|| Home::Here(Box::new(Object::new(table.modes))));
                let Some(Home::Here(object)) = objects.get_mut(&key) else {
                    drop(objects);
                    return Err(waits.stop());
                };
                let own = object.own(self.slot);
                // Held already: held once, however often it is asked for (C-T0 §6.1).
                if own & mode.bit() != 0 {
                    return Ok(Joined::Holds);
                }
                match rule(object, own) {
                    Answer::Hold => {
                        object.make_room();
                        object.add(Lock::held(self.slot, mode));
                        return Ok(Joined::Holds);
                    }
                    Answer::Refuse(error) => {
                        let empty = object.is_empty();
                        if empty {
                            objects.remove(&key);
                        }
                        return Err(error);
                    }
                    Answer::Join(_) => {}
                }
            }
        }
        // B. Both mutexes. Nothing has changed yet.
        let mut both = waits.both(table)?;
        waits.check().and_then(|()| self.check_cancelled())?;
        let done = Self::enter(self.slot, &mut both, table.modes, key, mode, &rule);
        drop(both);
        match done {
            Ok(Entered::Holds) => Ok(Joined::Holds),
            Ok(Entered::Waits) => Ok(Joined::Waits),
            Ok(Entered::Refused(error)) => Err(error),
            Err(Broken) => Err(waits.stop()),
        }
    }

    /// Stage B of [`Session::join`], under both mutexes: the rule again on the object as it is,
    /// and, if it says join, the request into the queue at its place. A request that would
    /// wait for nobody, by the walk's test on what stands before its place, is `Broken`: the
    /// rule and the walk disagree. (`both` holds the session's `waits`: the session's slot is
    /// all of it that comes in here.)
    fn enter<K: Ord + Copy + Send>(
        slot: Slot,
        both: &mut Both<'_, E, P, K>,
        modes: &'static Modes,
        key: K,
        mode: Mode,
        rule: &impl Fn(&Object, u8) -> Answer,
    ) -> Result<Entered, Broken> {
        // A session waits once at a time.
        if both.graph.request(slot)?.is_some() || both.graph.is_waiting(slot)? {
            return Err(Broken);
        }
        // Find or make the object, and ask the rule.
        let home = match both.table.entry(key) {
            Entry::Vacant(vacant) => vacant.insert(Home::Here(Box::new(Object::new(modes)))),
            Entry::Occupied(taken) => taken.into_mut(),
        };
        let asked = |object: &Object| {
            let own = object.own(slot);
            (own, rule(object, own))
        };
        // A mode the transaction holds already is held, as in stage A: the rule is not asked,
        // and a queue of others does not make a holder wait for what it has (C-T0 §6.1).
        let (own, answer) = match home {
            Home::Here(object) if object.own(slot) & mode.bit() != 0 => {
                return Ok(Entered::Holds);
            }
            Home::Here(object) => asked(object),
            Home::Queued(place) => {
                let object = both.graph.object(*place)?;
                if object.own(slot) & mode.bit() != 0 {
                    return Ok(Entered::Holds);
                }
                asked(object)
            }
        };
        let holds = mode;
        let hold = |object: &mut Object| {
            object.make_room();
            object.add(Lock::held(slot, holds));
        };
        match (answer, home) {
            (Answer::Hold, Home::Here(object)) => {
                hold(object);
                Ok(Entered::Holds)
            }
            (Answer::Hold, Home::Queued(there)) => {
                let there = *there;
                both.change(there, hold)?;
                Ok(Entered::Holds)
            }
            (Answer::Refuse(error), home) => {
                // Forget an empty object, as stage A does.
                if matches!(home, Home::Here(object) if object.is_empty()) {
                    both.table.remove(&key);
                }
                Ok(Entered::Refused(error))
            }
            (Answer::Join(at), home) => {
                // What the request would wait for: the holders that are not its own, and the
                // requests before its place. An object in the table has no places.
                let (there, len, waits_for) = match home {
                    Home::Here(object) => (
                        None,
                        0,
                        object.conflicts(mode) & object.held_by_others(own) != 0,
                    ),
                    Home::Queued(place) => {
                        let object = both.graph.object(*place)?;
                        (
                            Some(*place),
                            object.queue().len(),
                            object.conflicts(mode)
                                & (object.held_by_others(own) | object.asked_before(at))
                                != 0,
                        )
                    }
                };
                if at > len || !waits_for {
                    return Err(Broken);
                }
                let place = match there {
                    Some(place) => {
                        both.change(place, Object::make_room)?;
                        place
                    }
                    None => {
                        // Into the slab: a free place, which the graph has had from the start.
                        let place = both.graph.place()?;
                        let moved = std::mem::replace(home, Home::Queued(place));
                        let Home::Here(mut object) = moved else {
                            return Err(Broken);
                        };
                        object.make_room();
                        both.graph.put(place, object)?;
                        place
                    }
                };
                both.graph.join(place, at, Lock::request(slot, mode, own))?;
                Ok(Entered::Waits)
            }
        }
    }

    /// Wait for the grant of the request this session has in the queue of `key` (C-T0 §6.3
    /// "The wait"). The deadlines come from `acquire`, and are made once for the whole wait:
    /// the request is one wait from its joining to its end.
    ///
    /// # Errors
    ///
    /// In this order: the poison's error; 40P01 if the search finds a cycle; the cancel's
    /// error; 55P03 once `lock_timeout` has passed and the request is still waiting.
    pub(super) fn wait_queued<K: Ord + Copy + Send>(
        &mut self,
        table: &Table<K, P>,
        key: K,
        acquire: &mut Acquire,
    ) -> Result<(), TxnError> {
        let waits = Arc::clone(&self.waits);
        let (lock_at, mut search_at) = acquire.deadlines(waits.env.now());
        // The walk that follows a leave grants, and its signals follow the walk: a panic from
        // here to after them stops the store (C-T0 §6.3 "Who grants if the releaser dies").
        let _broadcast = BroadcastOnPanic(OnPanic::new(&waits));
        let _mark = MarkOnPanic(OnPanic::new(&waits));
        loop {
            // 1. The predicate of `wait_for`: woken, the poison, the cancel, `lock_timeout`, and
            //    the search due. Whatever ends the park, the request decides.
            self.park(lock_at, search_at)?;
            // 2. The flag is cleared under its place's mutex, with no other held, and before
            //    the look: a signal made after the look is kept for the next park.
            waits.set_woken(self.slot, false)?;
            // 3. One section of both mutexes.
            match self.look(table, key, lock_at, &mut search_at)? {
                Look::Done(done) => return done,
                Look::Sleeps => {}
                Look::Left(why) => {
                    // 4. The mutexes are let go: those the walk granted are woken now.
                    #[cfg(test)]
                    {
                        waits.fire(Hook::BeforeSignal);
                    }
                    self.signal()?;
                    return Err(why);
                }
            }
        }
    }

    /// Step 3 of the wait, in one section of both mutexes, in this order (C-T0 §6.3 "The
    /// wait"): poisoned; granted; the search, once; the cancel; `lock_timeout`; or sleep on in
    /// the same wait. A request that leaves takes its request out and walks the queue before
    /// the mutexes go, so that a grant and a found cycle never meet. Tests call it on a request
    /// whose session nothing wakes.
    pub(super) fn look<K: Ord + Copy + Send>(
        &mut self,
        table: &Table<K, P>,
        key: K,
        lock_at: Option<Duration>,
        search_at: &mut Option<Duration>,
    ) -> Result<Look, TxnError> {
        let mut both = self.waits.both(table)?;
        let found = Self::look_under(
            &self.waits,
            self.slot,
            &self.cancelled,
            &mut self.to_wake,
            &mut both,
            key,
            lock_at,
            search_at,
        );
        drop(both);
        match found {
            Ok(look) => Ok(look),
            Err(Broken) => Err(self.waits.stop()),
        }
    }

    /// [`Session::look`] with both mutexes held. (`both` holds the session's `waits`: the
    /// session's other parts come in on their own.)
    #[allow(clippy::too_many_arguments)]
    fn look_under<K: Ord + Copy + Send>(
        waits: &Waits<E, P>,
        slot: Slot,
        cancelled: &AtomicU64<P>,
        to_wake: &mut Box<[u64]>,
        both: &mut Both<'_, E, P, K>,
        key: K,
        lock_at: Option<Duration>,
        search_at: &mut Option<Duration>,
    ) -> Result<Look, Broken> {
        // a. The poison.
        if let Err(error) = waits.check() {
            return Ok(Look::Done(Err(error)));
        }
        // b. The grant comes before everything else, and the lock stays held whatever follows.
        if both.graph.request(slot)?.is_none() {
            return Ok(Look::Done(cancel_of(cancelled)));
        }
        let now = waits.env.now();
        let mut why = None;
        // c. The search, once, and in this section.
        if search_at.is_some_and(|at| at <= now) {
            *search_at = None;
            if both.graph.on_cycle(slot)? {
                why = Some(TxnError::Deadlock);
            }
        }
        // d. The cancel, and e. `lock_timeout`.
        if why.is_none() {
            why = cancel_of(cancelled).err();
        }
        if why.is_none() && lock_at.is_some_and(|at| at <= now) {
            why = Some(TxnError::LockTimeout);
        }
        // f. Still no answer: sleep on, in the same wait, with no new search and no new deadline.
        let Some(why) = why else {
            #[cfg(test)]
            {
                both.graph.count_slept(slot)?;
            }
            return Ok(Look::Sleeps);
        };
        // g. Leave, and walk: who leaves may let others go.
        let place = both.place(key)?;
        both.graph.leave(slot)?;
        both.settle(key, place, to_wake)?;
        Ok(Look::Left(why))
    }

    /// Let go of this transaction's locks on `key` whose modes are in `modes` (C-T0 §6.1
    /// "Release"). As in `Session::join`, first under the table's mutex alone if the object
    /// has no queue; else under both, where the queue is walked and those who can go now are
    /// granted, and woken once the mutexes are let go. Bumps nothing: B-2a does.
    ///
    /// # Errors
    ///
    /// The poison's error.
    pub fn release<K: Ord + Copy + Send>(
        &mut self,
        table: &Table<K, P>,
        key: K,
        modes: u8,
    ) -> Result<(), TxnError> {
        let waits = Arc::clone(&self.waits);
        // A. The table's mutex alone.
        {
            let mut objects = waits.hold(&table.objects)?;
            match objects.get_mut(&key) {
                None => return Ok(()),
                Some(Home::Here(object)) => {
                    object.drop_holds(self.slot, modes);
                    if object.is_empty() {
                        objects.remove(&key);
                    }
                    return Ok(());
                }
                Some(Home::Queued(_)) => {}
            }
        }
        // B. The walk grants, and its signals follow the walk: a panic from here to after them
        // stops the store.
        let _broadcast = BroadcastOnPanic(OnPanic::new(&waits));
        let _mark = MarkOnPanic(OnPanic::new(&waits));
        {
            let mut both = waits.both(table)?;
            let done = match both.table.get_mut(&key) {
                None => Ok(()),
                Some(Home::Here(object)) => {
                    object.drop_holds(self.slot, modes);
                    if object.is_empty() {
                        both.table.remove(&key);
                    }
                    Ok(())
                }
                // Looked at again: it may have gone back into the table since stage A.
                Some(Home::Queued(place)) => {
                    let (slot, place) = (self.slot, *place);
                    both.change(place, move |object| object.drop_holds(slot, modes))
                        .and_then(|()| both.settle(key, place, &mut self.to_wake))
                }
            };
            drop(both);
            done.map_err(|_| waits.stop())?;
        }
        #[cfg(test)]
        {
            waits.fire(Hook::BeforeSignal);
        }
        self.signal()
    }
}

/// Where a test may stand (S-STORE §15: no test panics under the harness, and the way from a
/// walk to its signals is a few instructions that no schedule of the harness can hold open).
#[cfg(test)]
pub(crate) enum Hook {
    /// Inside a section of both mutexes, before anything in it changed.
    InBoth,
    /// After a walk, before the signals of those it granted; and, in the timeline, after a
    /// commit has landed, before the signals of those it woke (card B-1c-D).
    BeforeSignal,
}

/// What a test's hook is.
#[cfg(test)]
pub(crate) type HookFn = Box<dyn Fn() + Send>;

#[cfg(test)]
impl<E: Env, P: Primitives> Waits<E, P> {
    /// For a test: what runs at `hook` from now on. A hook that panicked is not run again.
    pub(crate) fn set_hook(&self, hook: Hook, runs: HookFn) {
        let mut hooks = self.hooks.lock().unwrap();
        *match hook {
            Hook::InBoth => &mut hooks.0,
            Hook::BeforeSignal => &mut hooks.1,
        } = Some(runs);
        self.hooked.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Run the hook at `hook`, if a test set one.
    pub(crate) fn fire(&self, hook: Hook) {
        // A plain atomic, and not the sync layer's: a hook must not add a scheduling point to
        // the schedules of the tests that set none.
        if !self.hooked.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        // A hook that panicked left this mutex poisoned: it is not to run again.
        if let Ok(Some(mut hooks)) = self.hooks.try_lock() {
            let runs = match hook {
                Hook::InBoth => &mut hooks.0,
                Hook::BeforeSignal => &mut hooks.1,
            };
            if let Some(runs) = runs.as_ref() {
                runs();
            }
        }
    }
}

/// The session's cancel flag, as [`Session::check_cancelled`] answers it.
fn cancel_of<P: Primitives>(cancelled: &AtomicU64<P>) -> Result<(), TxnError> {
    Cancel::of(cancelled.load()).map_or(Ok(()), |c| Err(TxnError::Canceled(c)))
}

/// For tests: where [`Hook`]`s` are.
#[cfg(test)]
pub(super) struct Hooks(pub(super) Option<HookFn>, pub(super) Option<HookFn>);
