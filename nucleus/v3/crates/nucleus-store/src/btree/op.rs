//! The operation context of one gated operation and its restart (S-STORE §5.6
//! "Acquisition" and "Restart"; card A-4a-B, Work 4; card A-4a-C, Work 2).
//!
//! Invariants owned here:
//! - **Release order** (§5.6 "Acquisition": "An operation acquires the gate
//!   before its first latch, never twice, and releases it after its last
//!   latch"; §9.2 item 1: "The failing operation makes [the mark] before it
//!   releases its first latch, the gate or a pin"): an [`Op`]'s fields drop in
//!   the order a release must take, every latch before its pin, every pin
//!   before the reserved frames, and the gate last; so [`Pool::fail_stop`],
//!   which marks before it drops the context it is given, and the context's
//!   own drop release in that order, and so does a restart: the path's
//!   latches go before the gate, and `GateReleased` fires holding the gate
//!   and no latch, as the event says. A guard the operation holds is never a
//!   local when an error can arise: it is in the context, so the mark comes
//!   first. Tests `create_exists_is_damage`, `create_restart_meets_poison`,
//!   `restart_releases_its_latches_before_its_gate` (card A-4a-C's rework),
//!   `insert_marks_before_releasing_a_damaged_child` (the same, with
//!   `write.rs`'s W4), `insert_refuses_a_cell_naming_lpid_zero` (the same);
//!   mutants POISON-AFTER-RELEASE, RESTART-GATE-BEFORE-PATH,
//!   W4-SAFE-ON-A-LOCAL. A chain's build keeps its page and its MapLeaf pins
//!   here too ([`ChainHeld`], card A-5-B), between the pages the split made
//!   and the path: test `chain_reinsert_is_refused`; mutant
//!   BUILD-RELEASES-FIRST.
//! - **A restart only before the first mutation** (§5.6 "Restart": "An
//!   operation restarts only before its first mutation; an LPID allocation
//!   counts as one"; "After its first mutation an operation never restarts and
//!   never releases the gate before its end"): `Op::restart` while `mutated`
//!   is an engine invariant violation, XX000 through `fail_stop`. Test
//!   `create_makes_empty_leaf_root` (every `Restart` has `mutated` false);
//!   card A-4a-C's `t_split_reserve_order` (mutant SPLIT-RESERVE-AFTER-PRUNE:
//!   the `Restart` and `GateReleased` events report the flag as it is, so a
//!   restart after the prune shows `mutated: true`).
//! - **A restart keeps no pin but what it needs** (§5.6 "Restart": "pins what
//!   it needs, keeping no pin but the page it found cold, its reservation's
//!   pages and MapLeafs, and the MapLeafs of the pages it will dirty"; "Each
//!   such restart drops the pin of every MapLeaf left with no free LPID before
//!   it pins another"): the restart keeps the reserved frames, the held
//!   MapLeaf pins, the cold page's pin and the dirty-MapLeaf pins, drops the
//!   emptied ones before it pins another, and pins what its cause needs
//!   before the operation takes the gate again. Tests `create_restart_bound`,
//!   `restart_drops_emptied_mapleaf`, `restart_drops_emptied_pin_before_pinning_another`
//!   (card A-4a-B's rework), card A-4a-C's `t_alloc_restart_progress_dirty`
//!   (mutant DIRTY-MAPLEAF-PIN-DROPPED), `t_split_reserve_order`'s dirty
//!   variant; mutants RESTART-KEEPS-EMPTY-MAPLEAF, ALLOC-RETRY-LOWEST (both
//!   in `alloc.rs`'s arm and A-3c's allocator).
//! - **The cold page's pin lasts until the retry's descent reaches or passes
//!   it** (§5.4's path term: "plus the one page a restart pinned cold ..., which
//!   its retry's descent reaches or releases: at most `h + 2`"): the writer
//!   drops the kept cold pin once its descent has latched a page at that depth
//!   ([`Op::passed`]), and a restart for another cold page replaces it, so a
//!   thread holds at most one. Tests `reader_keeps_its_cold_pin` (card
//!   A-4a-B's rework), `writer_restarts_on_cold_child` (card A-4a-C's
//!   rework: at the cold child's first `Unpinned` it is latched) and
//!   `writer_drops_the_cold_pin_its_descent_passes` (the same: the descent
//!   routes past it, and no pin is left by the first mutation); mutants
//!   PASSED-NEVER, PASSED-DEPTH-LT, W4-PASSED-OFF.
//! - **A restart for a frame reserves holding nothing** (§5.3: "with no
//!   evictable frame it releases its latches and restarts"; §5.4: "A thread
//!   that cannot pin a frame because every frame is pinned waits for an
//!   unpin"; §5.6 "Restart": the restart "reserves holding nothing"): the
//!   gate is released, [`Pool::reserve_with`] is made with [`Hold::nothing`]
//!   and may wait, and the frame it gives is the operation's across the
//!   retry, which then takes no second one. Test
//!   `create_restarts_for_no_frame` (card A-4a-B's rework).
//! - **A cold page is pinned holding nothing** (§5.3: "An operation that needs
//!   a non-resident page releases its latches, pins the page (loading it), and
//!   restarts from the root"; §5.4 "What a pin finds": "a pin that finds a
//!   referenced LPID unmapped has found damage (XX001, §9.2)"): the restart
//!   releases the path's latches and the gate, then `pin_page`s the page with
//!   [`Hold::nothing`], which may load or wait for a pending flip itself; an
//!   LPID that is unmapped is judged by the retry, under the parent's latch
//!   (`lpid.rs`, N5; card A-7b-N-COLD). Tests `reader_restarts_on_cold_child` (the
//!   reader's), `writer_restarts_on_cold_child` (card A-4a-C's rework: the
//!   root is free at the load the restart publishes, and the kept pin holds
//!   the page at `RestartPinned`), `insert_refuses_an_unmapped_cold_child`
//!   (the same); mutants COLD-PAGE-PIN-UNDER-LATCH, COLDPAGE-NOT-KEPT,
//!   COLD-UNMAPPED-NOT-DAMAGE, COUPLING-EARLY-RELEASE's reads under a latch.
//! - **A cold MapLeaf of a page to dirty is pinned holding nothing** (§5.6
//!   "Restart": "the operation pins it before its first mutation, reading a
//!   cold one in place only where §5.3 lets it read, with no inner page's
//!   exclusive latch held, and otherwise restarting to pin it"; card S-MU):
//!   the same release, then `pin_page(MapLeaf(i))`, and the pin stays with the
//!   dirty-MapLeaf pins across the retry. Tests `t_split_reserve_order`'s
//!   dirty variant and `t_alloc_restart_progress_dirty` (the probes at each
//!   load); mutants DIRTY-MAPLEAF-UNDER-P, DIRTY-MAPLEAF-PIN-DROPPED,
//!   DIRTY-MAPLEAF-UNPINNED (with L5, in `write.rs`).
//! - **The bound** (§5.6 "Restart": "with no concurrent allocation and no
//!   change to its path, an allocation restarts at most once in all, however
//!   many MapLeafs its LPIDs lie under, since its one restart pins them all;
//!   each further restart is charged to LPIDs another operation took or to a
//!   change another operation made to its path"): the engine counts restarts
//!   and enforces no bound, since only the caller knows what changed; the
//!   tests count them through `Restart` events and bound them with a `Steer`
//!   budget. Test `create_restart_bound`; and, for an allocation whose LPIDs
//!   lie under several MapLeafs, whose one restart pins them all because the
//!   `Cause::Alloc` arm pins every MapLeaf of `AllocRestart::leaves` (card
//!   A-4a-F), `alloc_straddle_restarts_once` and
//!   `alloc_restarts_once_for_k_mapleafs`; mutant RESTART-PINS-FIRST-ONLY.
//! - **A `Stopped` is an end, not a restart** (§9.2 item 2: "every call into
//!   the store returns the error"; a restart made on it would loop). Test
//!   `create_restart_meets_poison`; mutant RESTART-ON-STOPPED.
//! - **A background step's skip is no failure** (§9.2 "A tree too tall for a
//!   background step": "it releases its latches, pins and the gate and ends
//!   without the mark"; card A-4b-B-F1): through [`Op::run_skipping`] an
//!   error its caller's predicate names, met before the operation's first
//!   mutation, ends the operation as a `Done` does and is answered to the
//!   caller; every other error ends it through [`Pool::fail_stop`], as in
//!   [`Op::run`]. Tests `sweep_step_skips_a_tree_past_the_height_bound`,
//!   `sweep_step_marks_on_its_rules_error`; mutants HEIGHT-SKIP-POISONS,
//!   SWEEP-ERRORS-UNMARKED, HEIGHT-SKIP-BY-CLASS, SKIP-NO-RELEASE.

use nucleus_env::File;

use super::roots::{Root, Rooted};
use super::{Events, fire};
use super::{alloc, lpid};
use crate::buf::{
    AllocRestart, CreatedPage, FrameReservation, GateHold, HeldPage, Hold, PageKey, Pin,
    PinOutcome, Pool,
};
use crate::poison::Context;
use crate::store::StoreError;
use crate::sync::Primitives;

/// How one attempt of an operation ended (card A-4a-B, Work 4). `T` is what
/// the operation answers: the root's LPID for `create`, [`super::Inserted`]
/// for `insert` (card A-4a-C, Work 1).
pub(crate) enum Progress<T = u64> {
    /// The operation is done, with what it answers.
    Done(T),
    /// It restarted, and starts again at its gate acquisition.
    Retry,
    /// Its tree is not `live`: it ends having mutated nothing (S-STORE §6.8
    /// "Root names"; card A-7b-N).
    Gone,
}

impl<T> Progress<T> {
    /// What an attempt answers when this step of it did not end `Done`.
    pub(super) fn ends<U>(&self) -> Option<Progress<U>> {
        match self {
            Progress::Done(_) => None,
            Progress::Retry => Some(Progress::Retry),
            Progress::Gone => Some(Progress::Gone),
        }
    }
}

/// One page of the writer's latched path (card A-4a-C, Work 2): the page's
/// exclusive latch with its pin, as [`Pin::into_exclusive`] gives them, and
/// the page's LPID and depth from the root (the root is depth 1).
pub(crate) struct Held<'o, H: File, P: Primitives> {
    /// The latched page and its pin.
    pub(super) page: HeldPage<'o, H, P>,
    /// The page's LPID.
    pub(super) lpid: u64,
    /// The page's depth from the root, the root being 1.
    pub(super) depth: u32,
}

/// The page a restart found cold (card A-4a-C, Work 2; §5.4's path term): its
/// pin, or its MapLeaf's if it was unmapped then ([`lpid::Cold`]; card
/// A-7b-N-COLD), and the depth the descent found it at; the pin lasts until the
/// retry's descent has latched a page at that depth.
pub(crate) struct Cold<'o, H: File, P: Primitives> {
    /// The depth the descent found the page at.
    pub(super) depth: u32,
    /// The cold page.
    pub(super) page: lpid::Cold<'o, H, P>,
}

impl<H: File, P: Primitives> Cold<'_, H, P> {
    /// The cold page's key.
    pub(super) fn key(&self) -> PageKey {
        self.page.key()
    }
}

/// Why an operation restarts (card A-4a-C, Work 2): the arms of
/// [`Op::restart`]. A-4a-B's two are reached from its `Option<&AllocRestart>`
/// as before.
pub(crate) enum Cause<'a> {
    /// No frame could be taken where the caller may not block (§5.3).
    NoFrame,
    /// A-4a-B's allocation arm: nothing was taken, and the restart makes
    /// every MapLeaf of the restart's `leaves` resident (§5.6 "Restart",
    /// S-STORE 7.28).
    Alloc(&'a AllocRestart),
    /// The page `key`, a child the latched path referenced at `depth`, is not
    /// resident (§5.3: no I/O under an inner page's exclusive latch).
    ColdPage {
        /// The cold page.
        key: PageKey,
        /// Its depth from the root.
        depth: u32,
    },
    /// MapLeaf `index`, of a clean page the operation will dirty, is not
    /// resident (§5.6 "Restart", card S-MU).
    ColdMapLeaf(u64),
}

impl<'a> From<Option<&'a AllocRestart>> for Cause<'a> {
    /// A-4a-B's arms: `None` is a restart for a frame, `Some` the allocation's.
    fn from(mapleafs: Option<&'a AllocRestart>) -> Self {
        match mapleafs {
            None => Cause::NoFrame,
            Some(r) => Cause::Alloc(r),
        }
    }
}

/// The error of a caller's bug: an engine invariant violation (XX000).
pub(super) fn internal(what: &str) -> StoreError {
    StoreError::Internal(what.to_string())
}

/// What a chain's build or free holds (S-STORE §6.7; cards A-5-B, A-5-C), in
/// release order: at most one chain page, then the pins of the MapLeafs its
/// LPIDs lie under.
pub(crate) struct ChainHeld<'o, H: File, P: Primitives> {
    /// The page the build is writing.
    pub(super) made: Option<CreatedPage<'o, H, P>>,
    /// The page the free is freeing.
    pub(super) freeing: Option<HeldPage<'o, H, P>>,
    /// The MapLeafs pinned, by index.
    pub(super) maps: Vec<(u64, Pin<'o, H, P>)>,
}

impl<H: File, P: Primitives> ChainHeld<'_, H, P> {
    /// Release everything, in the fields' order.
    fn release(&mut self) {
        self.made = None;
        self.freeing = None;
        self.maps.clear();
    }
}

/// What one gated operation of the tree holds (card A-4a-B, Work 4; card
/// A-4a-C, Work 2), its fields in release order: the page `create` made (its
/// exclusive latch, then its pin), the pages the writer made, what a chain's
/// build holds (card A-5-B), the latched path, top-down, the restart's cold
/// pin, the MapLeaf pins of the pages the writer will dirty, the MapLeaf pins
/// the arm keeps from its restarts, the MapLeaf pins the allocation took, the
/// reserved frames, and the gate; then what it has done. A struct's fields
/// drop in declaration order, so dropping an `Op`, or giving it to
/// [`Pool::fail_stop`], releases every latch before its pin, every pin before
/// the reserved frames, and the gate last.
pub(crate) struct Op<'o, H: File, P: Primitives> {
    /// The pool the operation runs on.
    pub(crate) pool: &'o Pool<H, P>,
    /// The page `create` made, its exclusive latch and its pin (card
    /// A-4a-B).
    pub(super) created: Option<CreatedPage<'o, H, P>>,
    /// The pages the writer's split made, in the order their LPIDs were
    /// taken (card A-4a-C): each its exclusive latch, then its pin.
    pub(super) new_pages: Vec<CreatedPage<'o, H, P>>,
    /// What a chain's build or free holds (S-STORE §6.7; cards A-5-B, A-5-C).
    pub(super) chain: ChainHeld<'o, H, P>,
    /// The writer's latched path, top-down; its last page is the leaf.
    pub(super) path: Vec<Held<'o, H, P>>,
    /// The page a restart pinned cold, kept until the retry's descent
    /// reaches or passes it.
    pub(super) cold: Option<Cold<'o, H, P>>,
    /// The pins on the MapLeafs of the clean pages the writer will dirty
    /// `(MapLeaf index, pin)`, kept across a restart (card S-MU).
    pub(super) dirty_pins: Vec<(u64, Pin<'o, H, P>)>,
    /// The MapLeaf pins the arm keeps from its restarts: `(MapLeaf index,
    /// pin)`.
    pub(super) held: Vec<(u64, Pin<'o, H, P>)>,
    /// The MapLeaf pins the allocation took under the free-set lock (§5.6).
    pub(super) alloc_pins: Vec<Pin<'o, H, P>>,
    /// The frames the operation reserved (§5.4's second term), kept across a
    /// restart.
    pub(super) reserved: Vec<FrameReservation<'o, H, P>>,
    /// The root's name that the attempt's descent goes by, and the LPID it gave
    /// (S-STORE §6.8 "Root names"; card A-7b-N).
    pub(super) root: Option<(Root<'o, P>, u64)>,
    /// The gate, from the attempt's acquisition to its end or its restart.
    pub(super) gate: Option<GateHold<'o, H, P>>,
    /// Whether the operation has mutated: its first mutation is its
    /// allocation, or the first page it dirties (§5.6).
    pub(super) mutated: bool,
    /// How many frames the attempt wants reserved before its first mutation:
    /// one for `create`, the pages of a split for the writer (card A-4a-C
    /// sets it from its plan).
    pub(super) frames_wanted: usize,
    /// How many restarts the operation has made.
    restarts: u32,
}

impl<'o, H: File, P: Primitives> Op<'o, H, P> {
    /// An operation on `pool` that has done nothing, holding nothing.
    pub(crate) fn new(pool: &'o Pool<H, P>, frames_wanted: usize) -> Self {
        Op {
            pool,
            created: None,
            new_pages: Vec::new(),
            chain: ChainHeld {
                made: None,
                freeing: None,
                maps: Vec::new(),
            },
            path: Vec::new(),
            cold: None,
            dirty_pins: Vec::new(),
            held: Vec::new(),
            alloc_pins: Vec::new(),
            reserved: Vec::new(),
            root: None,
            gate: None,
            mutated: false,
            frames_wanted,
            restarts: 0,
        }
    }

    /// N3 of [`lpid`] for the page under `pin`, which `by` named. A refusal is
    /// raised here: `pin` is the caller's local, and the mark comes before
    /// its release (§9.2 item 1).
    pub(super) fn look(
        &self,
        pin: &Pin<'_, H, P>,
        by: impl FnOnce() -> String,
    ) -> Result<(), StoreError> {
        match lpid::look(pin, by) {
            Ok(()) => Ok(()),
            Err(e) => {
                let hold = Hold::gated_latched(self.gate()?);
                Err(self.pool.raise(e, Context::from(&hold)))
            }
        }
    }

    /// N4 of [`lpid`] for `key`, a named page that is on the path now.
    pub(super) fn named_live(&self, key: PageKey) -> Result<(), StoreError> {
        let named = self
            .path
            .iter()
            .rfind(|h| h.page.key() == key)
            .ok_or_else(|| internal("a named page that was latched is not on the path"))?;
        lpid::live(named.page.is_freed(), key, || {
            "a cell beside or above it".into()
        })
    }

    /// The key of the page `x` that `by`, bytes from the device, names, for
    /// this operation, which holds its path latched ([`lpid::key`]).
    pub(super) fn named(&self, x: u64, by: impl FnOnce() -> String) -> Result<PageKey, StoreError> {
        lpid::key(self.pool, x, self.path.iter().map(|h| h.page.key()), by)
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

    /// Note that the descent latched the page `key` at `depth` (card
    /// A-4a-C, Work 2): the cold page a restart pinned is then pinned by the
    /// path, if it is that page, or passed, once the descent is at or below
    /// its depth, so its kept pin goes (§5.4's path term: "which its retry's
    /// descent reaches or releases").
    pub(super) fn passed(&mut self, key: PageKey, depth: u32) {
        if let Some(cold) = self.cold.as_ref()
            && (cold.key() == key || cold.depth <= depth)
        {
            self.cold = None;
        }
    }

    /// Run the operation (card A-4a-B, Work 4): `attempt` is one attempt,
    /// from its gate acquisition to its end or its restart. A restart starts
    /// a new attempt; the operation ends when an attempt answers `Done`, and
    /// then everything it holds is released (`finish`). Every error, a lower
    /// layer's included, ends it through [`Pool::fail_stop`] with the whole
    /// context, so the mark comes before the first release and the broadcast
    /// after the last (§9.2 items 1 and 4).
    pub(crate) fn run<T>(
        mut self,
        events: Events<'_>,
        mut attempt: impl FnMut(&mut Self, Events<'_>) -> Result<Progress<T>, StoreError>,
    ) -> Result<Rooted<T>, StoreError> {
        loop {
            match attempt(&mut self, events) {
                Ok(Progress::Done(made)) => {
                    self.finish(events);
                    return Ok(Rooted::Live(made));
                }
                Ok(Progress::Gone) => {
                    self.finish(events);
                    return Ok(Rooted::Gone);
                }
                Ok(Progress::Retry) => {}
                Err(e) => {
                    let pool = self.pool;
                    return Err(pool.fail_stop(e, self));
                }
            }
        }
    }

    /// Run the operation as [`Self::run`] does, except that an error for
    /// which `skip` answers true, met before the operation's first mutation,
    /// ends it as a `Done` does (through `finish`, `GateReleased` fired),
    /// marks nothing and is answered to the caller as it is (§9.2 "A tree
    /// too tall for a background step"; card A-4b-B-F1). Every other error
    /// ends it through [`Pool::fail_stop`]. Only `BTree::sweep_step` and
    /// `DropWalk::step` pass a predicate that can answer true, for a
    /// [`StoreError::HeightBound`].
    pub(crate) fn run_skipping<T>(
        mut self,
        events: Events<'_>,
        mut attempt: impl FnMut(&mut Self, Events<'_>) -> Result<Progress<T>, StoreError>,
        skip: impl Fn(&StoreError) -> bool,
    ) -> Result<Rooted<T>, StoreError> {
        loop {
            match attempt(&mut self, events) {
                Ok(Progress::Done(made)) => {
                    self.finish(events);
                    return Ok(Rooted::Live(made));
                }
                Ok(Progress::Gone) => {
                    self.finish(events);
                    return Ok(Rooted::Gone);
                }
                Ok(Progress::Retry) => {}
                Err(e) if skip(&e) && !self.mutated => {
                    self.finish(events);
                    return Err(e);
                }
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
        self.new_pages.clear();
        self.chain.release();
        self.path.clear();
        self.cold = None;
        self.dirty_pins.clear();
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

    /// The restart (S-STORE §5.6 "Restart"; card A-4a-B, Work 4; card
    /// A-4a-C, Work 2). It is legal only while the operation has not mutated;
    /// otherwise it is an engine invariant violation, which ends the operation
    /// through `run`. In order: the path's latches go, each its latch then its
    /// pin (§5.6 "Acquisition": the gate is "release[d] ... after its last
    /// latch"), `GateReleased` fires with the flag as it is, the thread then
    /// holding the gate and no latch, the gate is released, the reserved
    /// frames, the held MapLeaf pins, the cold pin and the dirty-MapLeaf pins
    /// are kept, `Restart` fires, and then, by cause:
    /// - `NoFrame`: frames are reserved with [`Pool::reserve_with`] made
    ///   holding nothing, one at a time, until the context holds as many as
    ///   its attempt wanted; that call may wait for an unpin or a pending
    ///   flip, holding nothing (§5.4, §5.2);
    /// - `Alloc(r)`: the pin of every MapLeaf in `r.emptied` is dropped, then
    ///   the arm's A4 makes each MapLeaf of `r.leaves` resident, one at a
    ///   time, each in its own gated operation, and keeps its pin (S-STORE
    ///   7.28: one restart pins every MapLeaf its retry needs);
    /// - `ColdPage`: the page is pinned with [`Pool::pin_page`] made holding
    ///   nothing, which may load it or wait for a pending flip itself, and
    ///   the pin is kept as the cold pin, replacing any it kept. An unmapped
    ///   root is damage (XX001) if its name still holds, and otherwise the
    ///   retry finds the tree gone (§6.8 "Root names"; card A-7b-N). Another
    ///   unmapped page may have been merged away: the retry judges it, here,
    ///   before the path is let go, if its parent still names it and it is not
    ///   resident (`lpid.rs`, N5; card A-7b-N-COLD);
    /// - `ColdMapLeaf(i)`: the same for `MapLeaf(i)`, its pin kept with the
    ///   dirty-MapLeaf pins; a MapLeaf of an existing page that was never
    ///   made is an engine invariant violation.
    ///
    /// Then `RestartPinned` fires, and the operation starts again at its gate
    /// acquisition. The `Retry` it answers is the caller's `Progress<T>`, so
    /// a caller returns it as it is.
    pub(super) fn restart<'a, T>(
        &mut self,
        events: Events<'_>,
        cause: impl Into<Cause<'a>>,
    ) -> Result<Progress<T>, StoreError> {
        if self.mutated {
            return Err(StoreError::Internal(format!(
                "restart number {} after the operation's first mutation: an operation restarts \
                 only before its first mutation (S-STORE §5.6)",
                self.restarts.saturating_add(1)
            )));
        }
        let cause = cause.into();
        // Before the parent that names the page is let go (`lpid.rs`, N5).
        if let (Cause::ColdPage { key, .. }, Some(cold)) = (&cause, self.cold.as_ref()) {
            cold.page.judge(self.pool, *key)?;
        }
        self.restarts = self.restarts.saturating_add(1);
        // The path first, so the gate goes after the last latch (§5.6
        // "Acquisition") and `GateReleased` finds the thread holding the
        // gate and no latch, as its doc says (card A-4a-C's rework, R1).
        self.path.clear();
        fire!(
            events,
            GateReleased {
                mutated: self.mutated
            }
        );
        self.gate = None;
        #[cfg(feature = "test-hooks")]
        let reported = reported(&cause);
        fire!(
            events,
            Restart {
                cause: reported,
                mutated: self.mutated,
            }
        );
        match cause {
            Cause::NoFrame => {
                while self.reserved.len() < self.frames_wanted {
                    // The waiting form, made holding nothing: the pool itself
                    // ends its load, waits for a pending flip and loads again
                    // (§5.4 "The load"), and broadcasts for its own errors.
                    let res = self.pool.reserve_with(&Hold::nothing())?;
                    self.reserved.push(res);
                }
            }
            Cause::Alloc(r) => {
                // "Each such restart drops the pin of every MapLeaf left with
                // no free LPID before it pins another" (§5.6).
                self.held.retain(|(leaf, _)| !r.emptied.contains(leaf));
                // "The restart pins every MapLeaf under which its retry will
                // take an LPID and whose pin it does not hold, resident or
                // not, one at a time, each in a gated operation of its own"
                // (§5.6 "Restart", S-STORE 7.28; card A-4a-F): in `leaves`
                // order, and each pin goes into the context before the next
                // step, so a failure finds the ones already taken in
                // `self.held` and `fail_stop` releases them.
                for &leaf in &r.leaves {
                    let pin = alloc::pin_mapleaf(self.pool, leaf)?;
                    self.held.push((leaf, pin));
                }
            }
            Cause::ColdPage { key, depth } => {
                // Holding nothing: the pin may load the page, and waits for a
                // pending flip itself (§5.4 "The load").
                // The one cold pin a thread keeps (§5.4's path term): the
                // last one goes before the next is taken.
                self.cold = None;
                let page = lpid::Cold::pin(self.pool, key)?;
                // A root has no parent to ask again: its name says whether a
                // drop has freed it (§6.8 "Root names").
                if let (lpid::Cold::Unmapped { .. }, Some((root, x))) = (&page, self.root)
                    && key == PageKey::Lpid(x)
                {
                    if root.still(x) {
                        return Err(lpid::unmapped(key));
                    }
                    return Ok(Progress::Retry);
                }
                self.cold = Some(Cold { depth, page });
            }
            Cause::ColdMapLeaf(index) => {
                let key = PageKey::MapLeaf(index);
                let pin = match self.pool.pin_page(key, &Hold::nothing())? {
                    PinOutcome::Pinned(p) => p,
                    PinOutcome::Unmapped => {
                        return Err(StoreError::Internal(format!(
                            "MapLeaf {index}, of a page the operation will dirty, was never \
                             made (S-STORE §4.1, §5.6)"
                        )));
                    }
                };
                self.dirty_pins.push((index, pin));
            }
        }
        fire!(events, RestartPinned);
        Ok(Progress::Retry)
    }
}

/// What the `Restart` event reports for a cause (card A-4a-C, Work 1): in a
/// `test-hooks` build the matching [`super::RestartCause`]; nothing without
/// the feature, since the type does not exist then.
#[cfg(feature = "test-hooks")]
fn reported(cause: &Cause<'_>) -> super::RestartCause {
    match cause {
        Cause::NoFrame => super::RestartCause::NoFrame,
        Cause::Alloc(r) => super::restart_cause(r),
        Cause::ColdPage { key, .. } => super::RestartCause::ColdPage(*key),
        Cause::ColdMapLeaf(index) => super::RestartCause::ColdMapLeaf(*index),
    }
}
