//! The operation context of one gated operation and its restart (S-STORE §5.6
//! "Acquisition" and "Restart"; card A-4a-B, Work 4).
//!
//! Invariants owned here:
//! - **Release order** (§5.6 "Acquisition": "An operation acquires the gate
//!   before its first latch, never twice, and releases it after its last
//!   latch"; §9.2 item 1: "The failing operation makes [the mark] before it
//!   releases its first latch, the gate or a pin"): an [`Op`]'s fields drop in
//!   the order a release must take, every latch before its pin, every pin
//!   before the reserved frames, and the gate last; so [`Pool::fail_stop`],
//!   which marks before it drops the context it is given, and the context's
//!   own drop release in that order. A guard the operation holds is never a
//!   local when an error can arise: it is in the context, so the mark comes
//!   first. Tests `create_exists_is_damage`, `create_restart_meets_poison`;
//!   mutants POISON-AFTER-RELEASE.
//! - **A restart only before the first mutation** (§5.6 "Restart": "An
//!   operation restarts only before its first mutation; an LPID allocation
//!   counts as one"; "After its first mutation an operation never restarts and
//!   never releases the gate before its end"): `Op::restart` while `mutated`
//!   is an engine invariant violation, XX000 through `fail_stop`. Test
//!   `create_makes_empty_leaf_root` (every `Restart` has `mutated` false).
//! - **A restart keeps no pin but what it needs** (§5.6 "Restart": "pins what
//!   it needs, keeping no pin but the page it found cold, its reservation's
//!   pages and MapLeafs"; "Each such restart drops the pin of every MapLeaf
//!   left with no free LPID before it pins another"): the restart keeps the
//!   reserved frames and the held MapLeaf pins, drops the emptied ones before
//!   it pins another, and pins what its cause needs before the operation
//!   takes the gate again. Tests `create_restart_bound`,
//!   `restart_drops_emptied_mapleaf`;
//!   `restart_drops_emptied_pin_before_pinning_another` (card A-4a-B's
//!   rework: the order, read at the pool's `CreateReady` for the MapLeaf the
//!   restart makes, and the reserved frame, read at each `Restart`); mutants
//!   RESTART-KEEPS-EMPTY-MAPLEAF, ALLOC-RETRY-LOWEST (both in `alloc.rs`'s
//!   arm and A-3c's allocator).
//! - **A restart for a frame reserves holding nothing** (§5.3: "with no
//!   evictable frame it releases its latches and restarts"; §5.4: "A thread
//!   that cannot pin a frame because every frame is pinned waits for an
//!   unpin"; §5.6 "Restart": the restart "reserves holding nothing"): the
//!   gate is released, [`Pool::reserve_with`] is made with [`Hold::nothing`]
//!   and may wait, and the frame it gives is the operation's across the
//!   retry, which then takes no second one. Test
//!   `create_restarts_for_no_frame` (card A-4a-B's rework).
//! - **The bound** (§5.6 "Restart": "with no concurrent allocation and no
//!   change to its path, an allocation restarts at most once in all; each
//!   further restart is charged to LPIDs another operation took or to a change
//!   another operation made to its path"): the engine counts restarts and
//!   enforces no bound, since only the caller knows what changed; the tests
//!   count them through `Restart` events and bound them with a `Steer`
//!   budget. Test `create_restart_bound`.
//! - **A `Stopped` is an end, not a restart** (§9.2 item 2: "every call into
//!   the store returns the error"; a restart made on it would loop). Test
//!   `create_restart_meets_poison`; mutant RESTART-ON-STOPPED.

use nucleus_env::File;

use super::alloc;
use super::{Events, fire};
use crate::buf::{AllocRestart, CreatedPage, FrameReservation, GateHold, Hold, Pin, Pool};
use crate::store::StoreError;
use crate::sync::Primitives;

/// How one attempt of an operation ended (card A-4a-B, Work 4).
pub(crate) enum Progress {
    /// The operation is done: at this card, with the page it made, whose LPID
    /// this carries.
    Done(u64),
    /// It restarted, and starts again at its gate acquisition.
    Retry,
}

/// What one gated operation of the tree holds (card A-4a-B, Work 4), its
/// fields in release order: the page it created (its exclusive latch, then its
/// pin), the MapLeaf pins the arm keeps from its restarts, the MapLeaf pins
/// the allocation took, the reserved frames, and the gate; then what it has
/// done. A struct's fields drop in declaration order, so dropping an `Op`, or
/// giving it to [`Pool::fail_stop`], releases every latch before its pin,
/// every pin before the reserved frames, and the gate last.
pub(crate) struct Op<'o, H: File, P: Primitives> {
    /// The pool the operation runs on.
    pub(crate) pool: &'o Pool<H, P>,
    /// The page the operation created, its exclusive latch and its pin.
    pub(super) created: Option<CreatedPage<'o, H, P>>,
    /// The MapLeaf pins the arm keeps from its restarts: `(MapLeaf index,
    /// pin)`.
    pub(super) held: Vec<(u64, Pin<'o, H, P>)>,
    /// The MapLeaf pins the allocation took under the free-set lock (§5.6).
    pub(super) alloc_pins: Vec<Pin<'o, H, P>>,
    /// The frames the operation reserved (§5.4's second term), kept across a
    /// restart.
    pub(super) reserved: Vec<FrameReservation<'o, H, P>>,
    /// The gate, from the attempt's acquisition to its end or its restart.
    gate: Option<GateHold<'o, H, P>>,
    /// Whether the operation has mutated: its first mutation is its
    /// allocation (§5.6).
    pub(super) mutated: bool,
    /// How many frames the attempt wants reserved before its first mutation:
    /// one for `create`, the pages of a split for card A-4a-C's writer.
    frames_wanted: usize,
    /// How many restarts the operation has made.
    restarts: u32,
}

impl<'o, H: File, P: Primitives> Op<'o, H, P> {
    /// An operation on `pool` that has done nothing, holding nothing.
    pub(crate) fn new(pool: &'o Pool<H, P>, frames_wanted: usize) -> Self {
        Op {
            pool,
            created: None,
            held: Vec::new(),
            alloc_pins: Vec::new(),
            reserved: Vec::new(),
            gate: None,
            mutated: false,
            frames_wanted,
            restarts: 0,
        }
    }

    /// Take the gate shared (§5.6 "Acquisition"): the first thing an attempt
    /// does. A call made holding nothing of the pool but the pins and frames a
    /// restart kept, so its error needs no broadcast here: the caller ends
    /// the operation through `run`.
    pub(super) fn take_gate(&mut self) -> Result<(), StoreError> {
        self.gate = Some(self.pool.gate_shared()?);
        Ok(())
    }

    /// The gate the attempt holds: an engine invariant violation if it holds
    /// none, which ends the operation through `run`.
    pub(super) fn gate(&self) -> Result<&GateHold<'o, H, P>, StoreError> {
        self.gate.as_ref().ok_or_else(|| {
            StoreError::Internal(
                "a gated operation holds no gate (S-STORE §5.6: it acquires the gate before its \
                 first latch)"
                    .into(),
            )
        })
    }

    /// Run the operation (card A-4a-B, Work 4): `attempt` is one attempt,
    /// from its gate acquisition to its end or its restart. A restart starts
    /// a new attempt; the operation ends when an attempt answers `Done`, and
    /// then everything it holds is released (`finish`). Every error, a lower
    /// layer's included, ends it through [`Pool::fail_stop`] with the whole
    /// context, so the mark comes before the first release and the broadcast
    /// after the last (§9.2 items 1 and 4).
    pub(crate) fn run(
        mut self,
        events: Events<'_>,
        mut attempt: impl FnMut(&mut Self, Events<'_>) -> Result<Progress, StoreError>,
    ) -> Result<u64, StoreError> {
        loop {
            match attempt(&mut self, events) {
                Ok(Progress::Done(made)) => {
                    self.finish(events);
                    return Ok(made);
                }
                Ok(Progress::Retry) => {}
                Err(e) => {
                    let pool = self.pool;
                    return Err(pool.fail_stop(e, self));
                }
            }
        }
    }

    /// The operation's end: everything it holds is released in its order, the
    /// latch before its pin and the pins before the frames, then
    /// `GateReleased` fires and the gate goes (§5.6 "Acquisition": "releases
    /// it after its last latch").
    fn finish(mut self, events: Events<'_>) {
        self.created = None;
        self.held.clear();
        self.alloc_pins.clear();
        self.reserved.clear();
        fire!(
            events,
            GateReleased {
                mutated: self.mutated
            }
        );
        self.gate = None;
    }

    /// The restart (S-STORE §5.6 "Restart"; card A-4a-B, Work 4). It is legal
    /// only while the operation has not mutated; otherwise it is an engine
    /// invariant violation, which ends the operation through `run`. In order:
    /// `GateReleased { mutated: false }` fires, the gate is released, the
    /// reserved frames and the held MapLeaf pins are kept, `Restart` fires,
    /// and then, by cause:
    /// - `mapleafs` is `None` (no frame could be taken): frames are reserved
    ///   with [`Pool::reserve_with`] made holding nothing, one at a time, until
    ///   the context holds as many as its attempt wanted; that call may wait
    ///   for an unpin or a pending flip, holding nothing (§5.4, §5.2);
    /// - `mapleafs` is `Some`: the pin of every MapLeaf in `emptied` is
    ///   dropped, then the arm's A4 makes `leaf` resident and its pin is kept.
    ///
    /// Then `RestartPinned` fires, and the operation starts again at its gate
    /// acquisition.
    pub(super) fn restart(
        &mut self,
        events: Events<'_>,
        mapleafs: Option<&AllocRestart>,
    ) -> Result<Progress, StoreError> {
        if self.mutated {
            return Err(StoreError::Internal(format!(
                "restart number {} after the operation's first mutation: an operation restarts \
                 only before its first mutation (S-STORE §5.6)",
                self.restarts.saturating_add(1)
            )));
        }
        self.restarts = self.restarts.saturating_add(1);
        fire!(events, GateReleased { mutated: false });
        self.gate = None;
        match mapleafs {
            None => {
                fire!(
                    events,
                    Restart {
                        cause: super::RestartCause::NoFrame,
                        mutated: false,
                    }
                );
                while self.reserved.len() < self.frames_wanted {
                    // The waiting form, made holding nothing: the pool itself
                    // ends its load, waits for a pending flip and loads again
                    // (§5.4 "The load"), and broadcasts for its own errors.
                    let res = self.pool.reserve_with(&Hold::nothing())?;
                    self.reserved.push(res);
                }
            }
            Some(r) => {
                fire!(
                    events,
                    Restart {
                        cause: super::restart_cause(r),
                        mutated: false,
                    }
                );
                // "Each such restart drops the pin of every MapLeaf left with
                // no free LPID before it pins another" (§5.6).
                self.held.retain(|(leaf, _)| !r.emptied.contains(leaf));
                let pin = alloc::pin_mapleaf(self.pool, r.leaf)?;
                self.held.push((r.leaf, pin));
            }
        }
        fire!(events, RestartPinned);
        Ok(Progress::Retry)
    }
}
