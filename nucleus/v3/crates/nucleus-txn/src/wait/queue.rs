//! The queue of relation and advisory locks (C-T0 §6.3 "Queueing"; card B-2b-B): what a lock
//! is, the object that holds the locks on one key and the requests that wait for it, and what
//! a node of the wait-for graph keeps of a request.
//!
//! Card B-2a builds the two tables on this: the rule for where a request goes, with the early
//! 40P01 of C-T0 §6.3 "Queueing", the charge to `lock_mem`, and the calls at commit, abort and
//! `ROLLBACK TO`.
//!
//! Invariants owned:
//! - **Room before change.** [`Object::make_room`] runs before anything is changed, and the
//!   holders always have room for every request: a grant is a push into room that is there. So
//!   the walk allocates nothing, charges nothing, waits for nothing, and has no error.

use super::graph::Slot;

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

/// In a graph's node, beside `edges`: the request the session has in a queue. `None`: it does
/// not queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Request {
    /// The place of its object in the graph's slab.
    pub(super) object: u32,
    /// The mode it asks for.
    pub(super) mode: Mode,
    /// Its place in the object's queue.
    pub(super) place: u32,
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
/// The marks lie in the object and carry the search's number, so that a search allocates
/// nothing.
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
