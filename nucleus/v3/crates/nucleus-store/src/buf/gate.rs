//! The epoch gate (card A-3c, Work 2; S-STORE §5.6 "The epoch gate", §13
//! step 0 item 1; §15 "Stand-ins" S1 for the flip): shared holds for gated
//! operations, a non-blocking `try_shared`, the flip's exclusive hold, the
//! epoch `e`, the image root a flip records, `wait_for_flip`, and the two
//! hooks of its test seam (§5.4's pool-floor variant).
//!
//! Invariants owned here, each rule quoting S-STORE §5.6 or §13:
//! - **G1, shared grant.** "It is held **shared** by every gated operation"
//!   and "The checkpoint's flip takes the gate **exclusively**": a shared
//!   request is granted iff `!exclusive && waiting_exclusive == 0`. A flip
//!   that has asked for the gate therefore blocks new shared holders, which
//!   is what makes §5.2's try fail "because a flip is pending" and lets the
//!   flip drain the current holders.
//! - **G2, exclusive grant.** "Take the epoch gate exclusively. No gated
//!   operation is now in flight" (§13 step 0 item 1) and "At most one
//!   checkpoint runs at a time" (§13): an exclusive request registers at
//!   once and is granted iff `shared == 0 && !exclusive`.
//! - **G3, release** (card SCALE-3A; S-STORE §5.6 "The epoch gate"). Each
//!   release changes the state under the mutex, and wakes the waiters, in the
//!   same hold, only if it can let one in: "A shared holder that leaves wakes
//!   the waiters only if it is the last one and an exclusive request waits",
//!   since a shared request waits only for a flip (G1); a flip that leaves
//!   wakes them all, as does an exclusive request that leaves on the mark.
//!   Tests `t_gate_wakes_steered`, `t_gate_wakes_ops`, `t_gate_wakes_flips`,
//!   `t_gate_wakes_pair`; mutants GATE-LAST-OUT-SILENT, GATE-WAKES-ALWAYS.
//! - **G8, the probe** (card SCALE-3A; §5.6 "Acquisition"): the probe hears of
//!   every grant ([`HookPoint::GateGranted`]), release
//!   ([`HookPoint::GateReleased`]) and wake-up ([`HookPoint::GateWaking`]),
//!   each under the gate's mutex, so in the order the state changed. The
//!   latch-scope tracker judges by them that a thread never takes the gate
//!   twice, "releases it after its last latch" and keeps none past its call;
//!   mutants GATE-BEFORE-LATCHES, GATE-TWICE, GATE-ESCAPES.
//! - **G4, waits.** "Every wait releases its mutex and sleeps in one step
//!   ... and re-tests its predicate on every wake" (§9.2 item 3): each wait
//!   is a facade condition-variable loop. A-3c-B adds the poison mark to
//!   these predicates (§9.2 item 3, "gate and pin waiters"), tested under
//!   the gate's mutex on every wake, and a park report under that mutex
//!   immediately before each wait (Work 6 and 11; tests `gate_wait_wakeups`,
//!   `poison_wait_gate_shared`, `poison_wait_gate_exclusive`,
//!   `poison_wait_flip`; mutants GATE-SHARED-NO-RETEST,
//!   GATE-EXCL-NO-RETEST, WAIT-NO-MARK-GATE, GATEHOLD-NO-NOTIFY,
//!   FLIPGUARD-NO-NOTIFY).
//! - **The gate checks the mark before and after each grant** (card A-3c-B,
//!   Work 5; §9.2 item 2: "every gate and pin acquisition checks the mark"):
//!   a shared hold or the exclusive one granted on a marked store is given
//!   back under the same hold of the mutex, an exclusive waiter leaving on
//!   the mark deregisters and wakes the others, and the answer is
//!   [`StoreError::Stopped`] (test `poison_checks_every_acquisition`; mutant
//!   GATE-TRY-NO-CHECK).
//! - **G5, the epoch.** `epoch` starts at 1 when the pool is built (§1: "a
//!   counter that starts at 1 when the file is created") and changes only
//!   under the exclusive hold, by [`FlipGuard::advance_epoch`]: `e + 1` in
//!   checked arithmetic, `Invalid` at `u32::MAX` (meta's `epoch` is a `u32`,
//!   and a content epoch that wrapped would compare wrongly).
//! - **G6, the image root.** [`FlipGuard::record_image_root`] stores
//!   `ImageRoot { image: e, level }`; S1 and A-7c's step 0 call it before
//!   `advanceEpoch` (§13 step 0 item 2: "record the map's root and its level
//!   as image `k`'s (§4.1), and set `e := k+1`").
//! - **The epoch cannot move under a shared hold** (G2), so the epoch
//!   [`GateHold::epoch`] read at its grant is the gate's for the hold's life.
//! - **G7, the list opens** (card A-3c-C, Work 5; §13 step 0 item 2: "open
//!   image `k`'s image-record list (step 2; card S-MU), and set `e := k+1`";
//!   §15's stand-in S1): the flip opens the image-record list for image `k`,
//!   the epoch before the advance, under the gate's mutex and after G5's
//!   refusal; a list open with records refuses it (XX000) and the epoch does
//!   not move, since "At most one checkpoint runs at a time" (§13). The
//!   list's mutex nests inside the gate's. Tests `image_list_rules`,
//!   `flip_refuses_open_list`; mutants FLIP-NO-LIST,
//!   ADVANCE-EPOCH-OVER-RECORDS.
//!
//! - **G8, the image's watermark** (card A-7c; §10.5): `gc_w_used` only rises,
//!   and only under a shared hold ([`GateHold::raise_gc_w`]), so the value that
//!   the flip reads ([`FlipGuard::gc_w`]) bounds every GC mutation in the image
//!   it closes.
//!
//! Tests `gate_rules`, `s1_records_root`, `gate_try_table`, `evict_holds_gate`,
//! `t_pin_load_race_k`; mutants WB-GATE-WRITER-STARVE, WB-EPOCH-NOT-ADVANCED,
//! WB-ROOT-NOT-RECORDED, WB-GATE-BLOCKING, FLIP-NO-LIST,
//! ADVANCE-EPOCH-OVER-RECORDS.

use nucleus_env::File;

use super::frame::FrameId;
use super::pool::{HookPoint, Pool};
use super::sync::{Arc, Condvar, Mutex, MutexGuard, Primitives, StdPrimitives};
use super::wb::{NO_FRAME, NO_KEY};
use crate::poison::{self, ENGINE_INVARIANT, Poison};
use crate::store::StoreError;

/// The map's root as a flip records it for an image (S-STORE §13 step 0
/// item 2; §4.1: "The root is always a MapInner, at level 1 or above").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageRoot {
    /// The epoch `k` that the recording flip closed: image `k`'s.
    pub image: u32,
    /// The root's level: the root is always the MapInner at index 0 of its
    /// level (§4.1), so its level names it.
    pub level: u8,
}

/// What the gate holds, under its mutex (card A-3c, Work 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GateState {
    /// Shared holders.
    pub(crate) shared: u64,
    /// Whether the flip holds the gate exclusively.
    pub(crate) exclusive: bool,
    /// Exclusive requests registered and not yet granted.
    pub(crate) waiting_exclusive: u32,
    /// `e`: the checkpoint epoch (§1).
    pub(crate) epoch: u32,
    /// The root the last flip recorded for its image (G6).
    pub(crate) image_root: Option<ImageRoot>,
    /// `gc_w_used` (§10.5; G8).
    pub(crate) gc_w: u64,
}

/// The gate: its state and the variable every waiter sleeps on.
pub(crate) struct Gate<P: Primitives> {
    /// The state, under one mutex.
    pub(crate) state: Mutex<P, GateState>,
    /// Signalled when a change of the state may let a waiter in (G3).
    pub(crate) changed: Condvar<P>,
    /// The pool's poison mark (card A-3c-B, Work 3.1): the pool's own, handed
    /// to the gate at construction. The gate's acquisitions and waits read
    /// it.
    pub(crate) poison: Arc<Poison<P>>,
}

impl<P: Primitives> Gate<P> {
    /// A gate at `epoch`, open, with nothing recorded, reading the pool's
    /// mark `poison`.
    pub(crate) fn new(epoch: u32, poison: Arc<Poison<P>>) -> Gate<P> {
        Gate {
            state: Mutex::new(GateState {
                shared: 0,
                exclusive: false,
                waiting_exclusive: 0,
                epoch,
                image_root: None,
                gc_w: 0,
            }),
            changed: Condvar::new(),
            poison,
        }
    }

    /// G1: whether a shared request is granted now.
    pub(crate) fn shared_grantable(s: &GateState) -> bool {
        !s.exclusive && s.waiting_exclusive == 0
    }

    /// G2: whether the registered exclusive request is granted now.
    pub(crate) fn exclusive_grantable(s: &GateState) -> bool {
        s.shared == 0 && !s.exclusive
    }

    /// G3: whether a shared holder that has just left may have let a waiter
    /// in: it was the last, and an exclusive request waits.
    fn last_out(s: &GateState) -> bool {
        s.shared == 0 && s.waiting_exclusive > 0
    }
}

/// A shared hold of the gate (S-STORE §5.6: a gated operation "holds the
/// gate from its first page mutation to its last"), from
/// [`Pool::gate_shared`] or [`Pool::gate_try_shared`]. Dropping it releases
/// it (G3).
pub struct GateHold<'p, H: File, P: Primitives = StdPrimitives> {
    pool: &'p Pool<H, P>,
    epoch: u32,
}

/// The flip's exclusive hold (S-STORE §13 step 0 item 1), from
/// [`Pool::gate_exclusive`]: no gated operation is in flight while it lives.
/// Dropping it is step 0 item 3, "Release the gate".
pub struct FlipGuard<'p, H: File, P: Primitives = StdPrimitives> {
    pool: &'p Pool<H, P>,
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// The gate's mutex, or the error a panic left, raised (card A-3c-B,
    /// Work 4: XX000 marks).
    pub(super) fn gate_lock(&self) -> Result<MutexGuard<'_, P, GateState>, StoreError> {
        self.gate().state.lock().map_err(|_| {
            self.raise_own(StoreError::Poisoned(
                "the epoch gate's mutex was poisoned by a panic".into(),
            ))
        })
    }

    /// Wake every waiter of the gate (G3). The caller holds the gate's mutex.
    fn gate_wake(&self) {
        self.probe(HookPoint::GateWaking, NO_KEY, NO_FRAME);
        self.gate().changed.notify_all();
    }

    /// Grant a shared hold of the state `s` (G1), which the caller holds.
    /// Card A-3c-B, Work 5: once the hold is taken the mark is checked again,
    /// under the same hold of the mutex, and the hold is given back on a
    /// mark made since the entry's check.
    fn grant_shared(
        &self,
        s: &mut MutexGuard<'_, P, GateState>,
    ) -> Result<GateHold<'_, H, P>, StoreError> {
        s.shared =
            self.own(s.shared.checked_add(1).ok_or_else(|| {
                StoreError::Invalid("the gate's shared count is at u64::MAX".into())
            }))?;
        if let Err(stopped) = self.gate().poison.check() {
            s.shared = s.shared.saturating_sub(1);
            return Err(stopped);
        }
        self.probe(HookPoint::GateGranted, NO_KEY, FrameId(0));
        Ok(GateHold {
            pool: self,
            epoch: s.epoch,
        })
    }

    /// Grant the exclusive hold of the state `s` (G2), which the caller
    /// holds: the registration ends and the flip holds the gate. Card
    /// A-3c-B, Work 5: on a mark made since the entry's check the gate is
    /// given back under the same hold, and every waiter is woken, since the
    /// state they wait on changed (G3).
    fn grant_exclusive(
        &self,
        s: &mut MutexGuard<'_, P, GateState>,
    ) -> Result<FlipGuard<'_, H, P>, StoreError> {
        s.waiting_exclusive = self.own(s.waiting_exclusive.checked_sub(1).ok_or_else(|| {
            StoreError::Invalid("the gate has no exclusive request to grant".into())
        }))?;
        if s.exclusive {
            // Raised under the gate's mutex, which the caller releases as the
            // error goes back.
            return Err(self.raise_own(StoreError::Invalid(
                "the gate is already held exclusively while a second flip is granted".into(),
            )));
        }
        s.exclusive = true;
        if let Err(stopped) = self.gate().poison.check() {
            s.exclusive = false;
            self.gate_wake();
            return Err(stopped);
        }
        self.probe(HookPoint::GateGranted, NO_KEY, FrameId(1));
        Ok(FlipGuard { pool: self })
    }

    /// Take the gate shared, blocking until G1 grants it (S-STORE §5.6
    /// "Acquisition": "An operation acquires the gate before its first
    /// latch, never twice").
    ///
    /// This is the seam of §5.4's pool-floor variant: "its shared acquire
    /// tries the gate first and, when it finds the gate held exclusively,
    /// calls the hook before it blocks". [`HookPoint::GateSharedBlocking`]
    /// fires whenever the acquire is about to block, with frame
    /// `FrameId(0)` when the gate is held exclusively and `FrameId(1)` when
    /// an exclusive request only waits (Work 10's sentinel rule), so a test
    /// can tell the two; it fires holding no part of the gate.
    ///
    /// Card A-3c-B, Work 5 and 6: the mark is checked on entry and again
    /// once the hold is granted, and it is in the wait's predicate, tested
    /// under the gate's mutex on every wake; [`HookPoint::GateParked`] fires
    /// under that mutex immediately before each wait, with frame 0.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn gate_shared(&self) -> Result<GateHold<'_, H, P>, StoreError> {
        // Work 5: before.
        self.gate().poison.check()?;
        let mut s = self.gate_lock()?;
        if Gate::<P>::shared_grantable(&s) {
            return self.grant_shared(&mut s);
        }
        let frame = if s.exclusive { FrameId(0) } else { FrameId(1) };
        drop(s);
        self.fire(HookPoint::GateSharedBlocking, NO_KEY, frame);
        let mut s = self.gate_lock()?;
        // Work 6: the mark is in the predicate, read once per round under
        // the mutex, and the park report fires under it, immediately before
        // the wait. A shared waiter leaving on the mark holds nothing to
        // undo. The park report's frame is the wait's own (Work 11: 0 for a
        // shared wait), not `GateSharedBlocking`'s, which tells why the
        // gate is not grantable.
        while !Gate::<P>::shared_grantable(&s) {
            if let Some(class) = self.gate().poison.class() {
                return Err(StoreError::Stopped(class));
            }
            self.fire_wb(HookPoint::GateParked, NO_KEY, FrameId(0));
            s = self.gate().changed.wait(s).map_err(|e| self.raise_own(e))?;
        }
        self.grant_shared(&mut s)
    }

    /// Take the gate shared only if that does not block (S-STORE §5.2: an
    /// eviction outside a gated operation "only *tries* to take the gate
    /// shared"): `Ok(None)` while a flip holds the gate or waits for it. It
    /// never waits. Card A-3c-B, Work 5: the mark is checked before and
    /// after the hold.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn gate_try_shared(&self) -> Result<Option<GateHold<'_, H, P>>, StoreError> {
        // Work 5: before.
        self.gate().poison.check()?;
        let mut s = self.gate_lock()?;
        if Gate::<P>::shared_grantable(&s) {
            return self.grant_shared(&mut s).map(Some);
        }
        Ok(None)
    }

    /// Take the gate exclusively, as the checkpoint's flip does (S-STORE
    /// §13 step 0 item 1; §5.6: "The checkpoint's flip takes the gate
    /// **exclusively**"). The request registers at once (G2), so every
    /// later `gate_try_shared` fails until the flip ends; then, if it is not
    /// granted at once, [`HookPoint::GateExclusiveWaiting`] fires holding
    /// the registration and no gate, and it waits per G4.
    ///
    /// Card A-3c-B, Work 5 and 6: the mark is checked on entry and again
    /// once the hold is granted; it is in the wait's predicate, under the
    /// gate's mutex on every wake, and an exclusive waiter that leaves on
    /// the mark deregisters (`waiting_exclusive −= 1`) and wakes every
    /// waiter, since G1 reads that count. [`HookPoint::GateParked`] fires
    /// under the mutex immediately before each wait, with frame 1.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn gate_exclusive(&self) -> Result<FlipGuard<'_, H, P>, StoreError> {
        // Work 5: before.
        self.gate().poison.check()?;
        let mut s = self.gate_lock()?;
        s.waiting_exclusive = self.own(s.waiting_exclusive.checked_add(1).ok_or_else(|| {
            StoreError::Invalid("the gate's exclusive requests passed u32".into())
        }))?;
        if Gate::<P>::exclusive_grantable(&s) {
            return self.grant_exclusive(&mut s);
        }
        drop(s);
        self.fire(HookPoint::GateExclusiveWaiting, NO_KEY, NO_FRAME);
        let mut s = self.gate_lock()?;
        // Work 6: the mark is in the predicate, read once per round under
        // the mutex, and the park report fires under it, immediately before
        // the wait.
        while !Gate::<P>::exclusive_grantable(&s) {
            if let Some(class) = self.gate().poison.class() {
                // The exclusive waiter deregisters and wakes every waiter:
                // G1 reads that count.
                s.waiting_exclusive = s.waiting_exclusive.saturating_sub(1);
                self.gate_wake();
                return Err(StoreError::Stopped(class));
            }
            self.fire_wb(HookPoint::GateParked, NO_KEY, FrameId(1));
            s = self.gate().changed.wait(s).map_err(|e| self.raise_own(e))?;
        }
        self.grant_exclusive(&mut s)
    }

    /// Wait until no flip holds the gate or waits for it: `gate_shared()`,
    /// then drop the hold (S-STORE §5.4 "The load": the thread "loads the
    /// page again only once the flip has run"). It fires
    /// [`HookPoint::GateSharedBlocking`] before it blocks. Card A-3c-B: this
    /// is the gateless flip waiter's wait of S-STORE §9.2 item 3 ("a thread
    /// that holds no gate and waits for a pending flip to run before it
    /// loads a page again"), and it is the gate's own wait, so it takes the
    /// mark and the broadcast like any other (test `poison_wait_flip`;
    /// mutants FLIP-WAITER-UNWOKEN, FLIP-WAIT-NO-MARK).
    ///
    /// # Errors
    /// As [`Pool::gate_shared`].
    pub fn wait_for_flip(&self) -> Result<(), StoreError> {
        let hold = self.gate_shared()?;
        drop(hold);
        Ok(())
    }

    /// The epoch `e`, read under the gate's mutex (§1).
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned.
    pub fn epoch(&self) -> Result<u32, StoreError> {
        Ok(self.gate_lock()?.epoch)
    }

    /// The root the last flip recorded for its image (G6), read under the
    /// gate's mutex.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned.
    pub fn image_root(&self) -> Result<Option<ImageRoot>, StoreError> {
        Ok(self.gate_lock()?.image_root)
    }
}

impl<H: File, P: Primitives> GateHold<'_, H, P> {
    /// The epoch at the hold's grant (§1). It cannot change while any shared
    /// hold exists (G2).
    pub fn epoch(&self) -> u32 {
        self.epoch
    }

    /// G8: this gated operation is a GC mutation or a DropTree mark at `w`
    /// (S-STORE §10.5): called before its first mutation. An open calls it with
    /// the `gc_w` of the meta it opened.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned.
    pub fn raise_gc_w(&self, w: u64) -> Result<(), StoreError> {
        let mut s = self.pool.gate_lock()?;
        s.gc_w = s.gc_w.max(w);
        Ok(())
    }
}

impl<H: File, P: Primitives> Drop for GateHold<'_, H, P> {
    /// G3: lower the shared count under the mutex and, if this hold was the
    /// last and an exclusive request waits, wake every waiter.
    ///
    /// On a mutex a panic poisoned nothing can be released: the count stays
    /// and the gate stays blocked. Card A-3c-B: that poison's error is
    /// raised (XX000, the mark made if none was: §9.2's mutex clause) and
    /// the broadcast is made (Work 3.8; follow-up A-3b-F5); a thread that is
    /// panicking makes the mark before this release and broadcasts after it
    /// (Work 7). Never panics.
    fn drop(&mut self) {
        let panicking = poison::thread_panicking();
        if panicking {
            self.pool.poison.mark(ENGINE_INVARIANT);
        }
        match self.pool.gate_lock() {
            Ok(mut s) => {
                self.pool.probe(HookPoint::GateReleased, NO_KEY, FrameId(0));
                s.shared = s.shared.saturating_sub(1);
                if Gate::<P>::last_out(&s) {
                    self.pool.gate_wake();
                }
            }
            Err(_raised) => self.pool.broadcast(),
        }
        if panicking {
            self.pool.broadcast();
        }
    }
}

impl<H: File, P: Primitives> FlipGuard<'_, H, P> {
    /// The epoch `e` now, read under the gate's mutex: the same as
    /// [`GateHold::epoch`] gives, since no other thread can move it while
    /// the flip holds the gate.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned.
    pub fn epoch(&self) -> Result<u32, StoreError> {
        self.pool.gate_lock().map(|s| s.epoch)
    }

    /// G8: `gc_w_used` at the flip, meta `k`'s `gc_w` (S-STORE §10.5).
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned.
    pub fn gc_w(&self) -> Result<u64, StoreError> {
        self.pool.gate_lock().map(|s| s.gc_w)
    }

    /// G5: `e := e + 1` (S-STORE §13 step 0 item 2, "set `e := k+1`"), and
    /// the new epoch.
    ///
    /// Card A-3c-C (Work 5; §13 step 0 item 2: "open image `k`'s image-record
    /// list (step 2; card S-MU), and set `e := k+1`"; §15's stand-in S1; §13:
    /// "At most one checkpoint runs at a time"). On a write-back pool, under
    /// the gate's mutex and in this order: the `u32::MAX` refusal, changing
    /// nothing; then the image-record list opens for image `k`, the epoch
    /// before the advance; then the epoch moves. A list that is open and
    /// holds records refuses the flip (XX000) and the epoch does not move.
    /// The list's mutex nests inside the gate's: the list is a leaf, and the
    /// flip holds the gate exclusively, so no gated operation runs between
    /// the refusal and the advance. A pool built with `Pool::new` has no
    /// list, and nothing changes for it. The list's own rule is
    /// `imagelist`'s (`ImageList::open_for`); tests `image_list_rules`,
    /// `flip_refuses_open_list`; mutants FLIP-NO-LIST,
    /// ADVANCE-EPOCH-OVER-RECORDS.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] at `u32::MAX`, with the epoch unchanged (a
    /// flip that would carry the epoch past `2^32 − 1` is an engine
    /// invariant violation; meta's `epoch` is a `u32`), raised under the
    /// gate's mutex before it is released (card A-3c-B, Work 4: G5);
    /// [`StoreError::Internal`] for a list open with records, raised, the
    /// epoch unchanged (card A-3c-C);
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned.
    pub fn advance_epoch(&mut self) -> Result<u32, StoreError> {
        let mut s = self.pool.gate_lock()?;
        let Some(next) = s.epoch.checked_add(1) else {
            let e = self.pool.raise_own(StoreError::Invalid(
                "the epoch is at u32::MAX and cannot advance".into(),
            ));
            drop(s);
            return Err(e);
        };
        // The image the flip closes is the epoch before the advance: the
        // list opens for it, under the gate's mutex, before the epoch moves.
        if let Some(wb) = self.pool.wb() {
            wb.list.open_for(&self.pool.poison, s.epoch)?;
        }
        s.epoch = next;
        Ok(s.epoch)
    }

    /// G6: record the map's root and its level as the closing epoch's image
    /// root (S-STORE §13 step 0 item 2), with `level` the root's
    /// ([`super::MapShape::root_level`]).
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the gate's mutex was poisoned.
    pub fn record_image_root(&mut self, level: u8) -> Result<(), StoreError> {
        let mut s = self.pool.gate_lock()?;
        s.image_root = Some(ImageRoot {
            image: s.epoch,
            level,
        });
        Ok(())
    }
}

impl<H: File, P: Primitives> Drop for FlipGuard<'_, H, P> {
    /// G3, and §13 step 0 item 3 ("Release the gate"): clear `exclusive`
    /// under the mutex, then wake every waiter. As [`GateHold`]'s on a
    /// poisoned mutex (raised, then broadcast; the panic protocol around
    /// it). Never panics.
    fn drop(&mut self) {
        let panicking = poison::thread_panicking();
        if panicking {
            self.pool.poison.mark(ENGINE_INVARIANT);
        }
        match self.pool.gate_lock() {
            Ok(mut s) => {
                self.pool.probe(HookPoint::GateReleased, NO_KEY, FrameId(1));
                s.exclusive = false;
                self.pool.gate_wake();
            }
            Err(_raised) => self.pool.broadcast(),
        }
        if panicking {
            self.pool.broadcast();
        }
    }
}

impl<H: File, P: Primitives> core::fmt::Debug for GateHold<'_, H, P> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("GateHold")
            .field("epoch", &self.epoch)
            .finish()
    }
}

impl<H: File, P: Primitives> core::fmt::Debug for FlipGuard<'_, H, P> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("FlipGuard").finish()
    }
}
