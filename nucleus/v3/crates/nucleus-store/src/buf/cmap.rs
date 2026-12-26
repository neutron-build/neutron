//! The current page map (card A-3c, Work 3; S-STORE §4.1, §5.4 "What a pin
//! finds", §5.6 "Restart"): MapInners outside the pool and always resident,
//! MapLeafs through the pool under `PageKey::MapLeaf`, the real
//! [`CurrentRef`], MapLeaf entries and MapInner refs set in memory, and
//! growth by levels and MapInners, one map latch at a time, top-down.
//!
//! Invariants owned here, each rule quoting S-STORE:
//! - **MapInners are always resident, outside the pool** (§4.1 "Residency";
//!   §5.7): a MapInner is a node of this module in the pool's node list,
//!   which only grows, and "making one obtains no frame, evicts nothing and
//!   reads nothing" (§4.1 "Growth").
//! - **A MapInner's body mutex is its map latch**: exclusive only. It is a
//!   latch that hands its content to the holder ([`BodyCell`]): whoever
//!   holds the body holds the latch, and drops it back into the cell to
//!   release, which wakes the next waiter. So the latch has an owned guard
//!   with no lifetime ([`LeafParent`]), which §5.6's restart needs, since it
//!   holds the MapInner's latch across `create`. The code here holds it only
//!   for the body it reads or changes, never across I/O, a frame
//!   acquisition, a frame-latch wait, a hook or another MapInner's latch
//!   (§4.1: "it holds one map latch at a time, top-down"; §5.3 "Order": map
//!   pages rank after every tree page, and the page table after them, A-3a's
//!   BUF-TABLE-LEAF). The one nesting is the growth's: the root's latch,
//!   then the root pointer, then the node list, each released before
//!   anything below is latched.
//! - **Level 1 holds the MapLeafs' refs** (§4.1): `refs[j]` of the MapInner
//!   at `(1, index)` is the current ref of the MapLeaf at `index·f + j`: its
//!   home, or `Ref::NULL` "from its making (§5.6 "Restart") until a write of
//!   its frame gives it one". At level ≥ 2 `children[j]` names the child
//!   MapInner "from its making", and `refs[j]` is that child's image ref
//!   (below).
//! - **A MapInner carries neither `content_epoch` nor `dirty`** (card
//!   A-3c-C-C, Work 1; verdict A-3c's NIT): §5.6 "When it copies" says of
//!   the map phase's parents "It never copies a MapInner", and §13 step 2
//!   builds each MapInner "from its children's image refs (§4.1), never from
//!   a MapInner's epoch-`k` content", so no reader of a MapInner needs either
//!   (card A-3c wrote both and read neither).
//! - **The image refs** (§4.1: "Every map page also has an **image ref**, the
//!   ref with which the newest image names it, kept in memory beside the
//!   current map ... a MapLeaf's in its MapInner beside its current ref, 16
//!   bytes a MapLeaf (R-1-memory §5.2), and a MapInner's with the MapInners.
//!   Only step 2's map phase sets an image ref, for a page once it has
//!   written it for image `k` (§13 step 2), and the open sets every one from
//!   the image it opens (§14 step 2); a page made since the newest image has
//!   none, and no pin or load reads one"): a level-1 MapInner's
//!   [`InnerBody::image_refs`]`[c]` is MapLeaf `index·f + c`'s image ref,
//!   `Ref::NULL` at the MapInner's making, allocated with it (growth, which
//!   may allocate: §4.1, R-1-memory §5.2); at level ≥ 2 `refs[c]` is child
//!   MapInner `c`'s image ref, `Ref::NULL` at making; the root's image ref
//!   is the root tuple's third field ([`CurrentMap::root`]). "A new MapInner
//!   has no image ref; checkpoint `k+1` builds a level added in epoch `k+1`
//!   from its children's image refs, the old root's among them" (§4.1
//!   "Growth"): so **a new level moves the old root's image ref**
//!   ([`Pool::grow_map`]): the new root is made with `refs[0]` equal to it
//!   and the root tuple's image becomes `Ref::NULL`. The map phase sets an
//!   image ref where it lives ([`Pool::set_image_ref`]: a root's in the root
//!   tuple, under its own latch and the root mutex, so a growth cannot move
//!   it meanwhile; any other MapInner's in its parent's `refs[c]`, under the
//!   parent's latch) and [`Pool::image_ref`] is its diagnostic. Tests
//!   `image_refs_set`, `root_image_moves`, `map_inner_from_image_refs`
//!   (`tests/ck_map.rs`); mutants IMAGE-REF-UNSET, ROOT-IMAGE-NOT-MOVED,
//!   GROW-NO-MOVE, INNER-FROM-CURRENT.
//! - **Growth** (§4.1 "Growth", I-MAP-GROW): "a new level under the current
//!   root's exclusive latch, made only if the root is unchanged and still
//!   lacks the index; a MapInner under its parent's exclusive latch, made
//!   only if the ref is still null; neither obtains a frame or reads a
//!   page". Positions count from the leaf level, so a new level changes no
//!   page's id (card A-2's `position_id`).
//! - **Writes are copy-on-write** (§4.1: "Map pages are mutated through
//!   `write_guard` like every other page"; card A-7a): a MapLeaf's entries
//!   are mutated through [`Pool::write_guard`] (§4.1; §5.6 "When it
//!   copies"): a dirty MapLeaf at content epoch `e − 1` whose content the map
//!   phase has not taken, read under the MapLeaf's own latch
//!   ([`ImageList::taken`]), is copied at its first mutation in `e`; a clean
//!   one is not, since its home holds the content and
//!   [`CurrentMap::set_mapleaf_ref`] keeps that home for the map phase (card
//!   A-7b-F1, [`InnerBody::kept`]); a MapInner is never copied ("It never
//!   copies a MapInner"), so its refs and children are set with no check.
//!   Test `touch_check_table` (`tests/wb_unit.rs`); mutants
//!   WRITE-GUARD-SKIP-MAP, TAKEN-NEVER, COPY-CLEAN-MAPLEAF (through
//!   `write_guard`'s W2).
//! - **A load reads the map holding no map latch while it pins or waits**
//!   (§5.4: "No thread waits for a load while it holds a map latch"; §4.2).
//!
//! Tests `cmap_growth`, `entry_roundtrip`, `growth_race_level`,
//! `growth_race_inner`, `taken_rules` (`tests/ck_map.rs`),
//! `touch_check_table` (`tests/wb_unit.rs`); mutants
//! MAPINNER-CREATE-UNCONDITIONAL, LEVEL-GROW-UNCONDITIONAL,
//! WB-GROW-INDEX-FROM-ROOT, WRITE-GUARD-SKIP-MAP, TAKEN-NEVER,
//! COPY-CLEAN-MAPLEAF.
//!
//! Card A-3c-B (fail-stop, S-STORE §9.2): the map and every cell share the
//! pool's poison mark. A map latch's wait has the mark in its predicate,
//! tested under the cell's mutex on every wake; a waiter leaving on the mark
//! undoes its registration (`waiters −= 1`), and [`HookPoint::MapLatchParked`]
//! fires under that mutex immediately before each wait, naming the MapLeaf
//! the caller acts for (Work 6 and 11). Every take checks the mark again
//! once it holds the body and leaves it there on one (Work 5). Every error
//! is raised before the body, the cell's mutex or the root's is released
//! (Work 4), a growth's `OutOfMemory` as an operation's. A released
//! [`LeafParent`] marks first when its thread is panicking (Work 7). Tests
//! `map_latch_wakeups`, `poison_wait_map_latch`, `poison_checks_every_acquisition`,
//! `refusals_poison`; mutants MAPLATCH-NO-RETEST, MAPLATCH-UNCOUNTED,
//! MAPLATCH-NO-NOTIFY, MAPLATCH-NOTIFY-PAST-ONE, WAIT-NO-MARK-MAPLATCH,
//! BROADCAST-SKIPS-MAPLATCH, MAPLATCH-NO-CHECK.

use nucleus_env::File;

use super::frame::FrameId;
use super::gate::GateHold;
use super::imagelist::ImageList;
use super::key::PageKey;
use super::pool::{CurrentRef, HookPoint, PinOutcome, Pool};
use super::sync::{Arc, Condvar, Mutex, Primitives, StdPrimitives};
use super::wb::{Hold, NO_FRAME, NO_KEY};
use crate::map::{self, MapGeometry};
use crate::meta::Ref;
use crate::poison::{self, Context, ENGINE_INVARIANT, Poison};
use crate::store::StoreError;

/// The report a map latch's wait makes under its cell's mutex immediately
/// before each of its condition-variable waits (card A-3c-B, Work 11): the
/// pool's hook for [`HookPoint::MapLatchParked`], which every caller of a
/// cell passes down with the MapLeaf it acts for. Card A-4c: the same closure
/// carries the latch's request, grant and release to the pool's probe, so it
/// takes the point too ([`Pool::map_seam`]).
pub(crate) type Parked<'a> = &'a dyn Fn(HookPoint, PageKey);

/// An index into the map's node list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InnerId(pub(crate) u32);

/// A MapInner's content: what its map latch guards.
#[derive(Debug)]
pub(crate) struct InnerBody {
    /// At level 1, the current refs of the MapLeafs it covers (§4.1); at
    /// level ≥ 2, child MapInner `c`'s image ref (§4.1; the module doc's
    /// rule on image refs), `Ref::NULL` at the MapInner's making.
    pub(crate) refs: Box<[Ref]>,
    /// At level 1, the image refs of the MapLeafs it covers, one per slot
    /// (§4.1; R-1-memory §5.2: "16 bytes a MapLeaf"), `Ref::NULL` at the
    /// MapInner's making and set only by the map phase and the open; empty at
    /// level ≥ 2, where `refs` carries the children's image refs.
    pub(crate) image_refs: Box<[Ref]>,
    /// At level 1, the kept homes of the MapLeafs it covers, one per slot
    /// (card A-7b-F1; §4.1, §4.4; R-1-memory §5.2); empty at level ≥ 2. While
    /// image `k` is being built, a MapLeaf's home of epoch `k` that a write of
    /// its frame has replaced since the flip: it holds the epoch-`k` content
    /// that no copy was made of. E6 sets it ([`CurrentMap::set_mapleaf_ref`]),
    /// M4 reads the MapLeaf from it, and M5 frees its slot and clears it, so
    /// each is null while no checkpoint runs. A place per MapLeaf, since more
    /// MapLeafs than the pool has frames can pass through it during one
    /// checkpoint.
    pub(crate) kept: Box<[Ref]>,
    /// The children MapInners, set from each one's making; at level 1, all
    /// `None`.
    pub(crate) children: Box<[Option<InnerId>]>,
}

impl InnerBody {
    /// The body a released [`LeafParent`] leaves in its place while it gives
    /// the real one back: no refs and no children, which allocates nothing.
    fn empty() -> InnerBody {
        InnerBody {
            refs: Vec::new().into_boxed_slice(),
            image_refs: Vec::new().into_boxed_slice(),
            kept: Vec::new().into_boxed_slice(),
            children: Vec::new().into_boxed_slice(),
        }
    }

    /// Whether `r` is a ref of this body's: `refs` at level ≥ 2 (a child's
    /// image ref), `image_refs` at level 1 (a MapLeaf's image ref). The
    /// map phase's M3.1 reads a level-1 MapInner's MapLeafs' image refs
    /// "never from a level-1 MapInner's current refs" (§13 step 2; mutant
    /// INNER-FROM-CURRENT).
    pub(crate) fn image_ref_at(&self, level: u8, slot: usize) -> Ref {
        let refs = if level == 1 {
            &self.image_refs
        } else {
            &self.refs
        };
        refs.get(slot).copied().unwrap_or(Ref::NULL)
    }
}

/// What a cell holds under its mutex: the body, unless a holder has it, and
/// how many latch requests wait for it.
struct Slot {
    body: Option<InnerBody>,
    waiters: u32,
}

/// A MapInner's map latch and what it guards (card A-3c, Work 3.1): the
/// holder takes the body out and holds it by value, and puts it back to
/// release; a request that finds the body taken waits on `wake`, counted
/// under the same mutex, and is woken when the body returns. No wake-up can
/// be lost: the count, the wait and the return all happen under one mutex.
///
/// Card A-3c-B: the cell holds the pool's poison mark, reads it in its
/// wait's predicate under that mutex and at its after-check, and raises its
/// own errors (XX000) before the mutex is released. The cell has no pool
/// reference, so its wait's park report is a closure the caller passes down
/// ([`Parked`]).
pub(crate) struct BodyCell<P: Primitives> {
    /// The pool's poison mark (Work 3.1), handed to each cell as it is made.
    poison: Arc<Poison<P>>,
    slot: Mutex<P, Slot>,
    wake: Condvar<P>,
}

impl<P: Primitives> BodyCell<P> {
    /// A cell holding `body`, latched by nobody, reading the pool's mark.
    fn new(body: InnerBody, poison: Arc<Poison<P>>) -> BodyCell<P> {
        BodyCell {
            poison,
            slot: Mutex::new(Slot {
                body: Some(body),
                waiters: 0,
            }),
            wake: Condvar::new(),
        }
    }

    /// Raise an error of the cell's with the mark it holds (card A-3c-B,
    /// Work 4). Every error a cell gives is XX000, which marks in every
    /// context, so the context named here is immaterial.
    fn raise(&self, e: StoreError) -> StoreError {
        self.poison.raise(e, Context::ClientRead)
    }

    /// [`BodyCell::raise`] over a result.
    fn own<T>(&self, out: Result<T, StoreError>) -> Result<T, StoreError> {
        out.map_err(|e| self.raise(e))
    }

    /// Take the latch (blocking): the holder owns the body until it gives it
    /// back with [`BodyCell::give_back`]. The latch acts for MapLeaf `leaf`,
    /// which its park report names.
    fn take(&self, leaf: PageKey, parked: Parked<'_>) -> Result<InnerBody, StoreError> {
        self.take_then(leaf, || {}, parked)
    }

    /// [`BodyCell::take`] for a read-only diagnostic (card A-3c-B, Work 5:
    /// "the read-only report and test seams" are not checked): A-3c's take,
    /// with no mark in its wait's predicate and no after-check, so a
    /// diagnostic answers on a poisoned store as on a sound one. Its errors
    /// are raised (Work 4).
    fn take_unchecked(&self) -> Result<InnerBody, StoreError> {
        let mut s = self.own(self.slot.lock().map_err(|_| poisoned("map latch")))?;
        if s.body.is_none() {
            s.waiters =
                self.own(s.waiters.checked_add(1).ok_or_else(|| {
                    StoreError::Invalid("a map latch's waiters passed u32".into())
                }))?;
            while s.body.is_none() {
                s = self.own(self.wake.wait(s).map_err(|_| poisoned("map latch")))?;
            }
            s.waiters = s.waiters.saturating_sub(1);
        }
        let body = s.body.take().ok_or_else(no_body);
        self.own(body)
    }

    /// [`BodyCell::take`], calling `before_wait` once if the body is taken:
    /// after the request is counted, with the cell's mutex released, so a
    /// hook it fires holds no mutex (card A-3c, Work 10). The wait then
    /// re-tests under the mutex, so a give-back in between is not lost: it
    /// finds the count raised and notifies, or the waiter finds the body.
    ///
    /// Card A-3c-B, Work 5 and 6 (S-STORE §9.2 items 2–3): the mark is in the
    /// wait's predicate, tested under the cell's mutex on every wake, and
    /// `parked` is called under that mutex immediately before each wait. On
    /// the mark the waiter undoes its registration (`waiters −= 1`) and
    /// returns [`StoreError::Stopped`]; a re-take that meets a mutex a panic
    /// poisoned is raised and returned, the registration left in a store
    /// whose every later call is refused. Once the body is here it is
    /// checked again: on a mark made meanwhile it is left in its cell and
    /// nothing is held.
    fn take_then(
        &self,
        leaf: PageKey,
        before_wait: impl FnOnce(),
        parked: Parked<'_>,
    ) -> Result<InnerBody, StoreError> {
        parked(HookPoint::MapLatching, leaf);
        let mut s = self.own(self.slot.lock().map_err(|_| poisoned("map latch")))?;
        if s.body.is_some() {
            // Work 5: after the body is here.
            self.poison.check()?;
            let body = s.body.take().ok_or_else(no_body);
            return self.own(body);
        }
        s.waiters = self.own(
            s.waiters
                .checked_add(1)
                .ok_or_else(|| StoreError::Invalid("a map latch's waiters passed u32".into())),
        )?;
        drop(s);
        before_wait();
        let mut s = self.own(self.slot.lock().map_err(|_| poisoned("map latch")))?;
        // Work 6: the mark is read once per round, under the mutex, before
        // the park report and the wait.
        loop {
            if let Some(class) = self.poison.class() {
                // The waiter undoes its registration and returns the error;
                // its count goes under the same hold.
                s.waiters = s.waiters.saturating_sub(1);
                return Err(StoreError::Stopped(class));
            }
            if s.body.is_some() {
                break;
            }
            parked(HookPoint::MapLatchParked, leaf);
            s = self.own(self.wake.wait(s).map_err(|_| poisoned("map latch")))?;
        }
        s.waiters = s.waiters.saturating_sub(1);
        let body = s.body.take().ok_or_else(no_body);
        self.own(body)
    }

    /// Release the latch: the body returns, and a waiter is woken. Every
    /// waiter is woken, and always: a woken waiter re-tests, and a second
    /// waiter must find for itself that the body is gone again (card
    /// A-3c-B, follow-up A-3c-F4; test `map_latch_wakeups`).
    fn give_back(&self, body: InnerBody) -> Result<(), StoreError> {
        let mut s = self.own(self.slot.lock().map_err(|_| poisoned("map latch")))?;
        if s.body.is_some() {
            let e = self.raise(StoreError::Invalid(
                "a MapInner's body was given back while another holder had it".into(),
            ));
            drop(s);
            return Err(e);
        }
        s.body = Some(body);
        if s.waiters > 0 {
            self.wake.notify_all();
        }
        Ok(())
    }

    /// Latch, change or read the body through `f`, and release: the form for
    /// a hold that ends before the call returns. The body is given back
    /// whatever `f` answers; an error of the give-back or of `f` is raised
    /// (card A-3c-B).
    ///
    /// `checked` is false only for a read-only diagnostic, whose take is
    /// [`BodyCell::take_unchecked`] (card A-3c-B, Work 5). The map phase
    /// (card A-3c-C-C) holds a MapInner's latch through this: one latch at
    /// a time, and under it the page table's, the reserve's and the list's
    /// mutexes, each a leaf, and the [`HookPoint::MapNullBase`] and
    /// [`HookPoint::MapRecheckLooked`] reports, under none of them.
    pub(crate) fn with<R>(
        &self,
        leaf: PageKey,
        parked: Parked<'_>,
        checked: bool,
        f: impl FnOnce(&mut InnerBody) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let mut body = if checked {
            self.take(leaf, parked)?
        } else {
            self.take_unchecked()?
        };
        parked(HookPoint::MapLatched, leaf);
        let answer = f(&mut body).map_err(|e| self.raise(e));
        let back = self.give_back(body);
        parked(HookPoint::MapUnlatched, leaf);
        match (back, answer) {
            (Ok(()), answer) => answer,
            (Err(e), _) => Err(e),
        }
    }

    /// The broadcast's reach into this cell (card A-3c-B, Work 3.6): wake
    /// every waiter queued under its mutex, taking the mutex in turn through
    /// the sync layer's [`Condvar::notify_all_under`], poisoned or not. The
    /// cell's mutex is never held by `buf` code across a wait, so no
    /// waiter's predicate test is missed.
    pub(crate) fn broadcast(&self) {
        self.wake.notify_all_under(&self.slot);
    }
}

/// A MapInner page, always resident (S-STORE §4.1 "Residency"): its position
/// and its body behind the map latch.
pub(crate) struct MapInner<P: Primitives> {
    /// The level, counted from the leaf level (0).
    pub(crate) level: u8,
    /// The index at that level.
    pub(crate) index: u64,
    /// The body and its latch.
    pub(crate) cell: Arc<BodyCell<P>>,
}

/// The current page map (S-STORE §4.1): its geometry, its root and every
/// MapInner it holds. The node list only grows, so an id read from the root
/// stays valid while its `Arc` is fetched.
pub(crate) struct CurrentMap<P: Primitives> {
    /// The store's page size and fanout.
    pub(crate) geom: MapGeometry,
    /// The root's id and level, and **the root's image ref**
    /// (`root_image`, §4.1: the ref with which the newest image names the
    /// root; `Ref::NULL` for a fresh map, and A-7d's open sets it), under
    /// their own mutex. The image is the tuple's third field because a new
    /// level moves it ([`Pool::grow_map`]) and the map phase sets it there
    /// ([`Pool::set_image_ref`]), both under the old root's latch and this
    /// mutex, the growth's nesting.
    root: Mutex<P, (InnerId, u8, Ref)>,
    /// Every MapInner, by `InnerId`.
    inners: Mutex<P, Vec<Arc<MapInner<P>>>>,
    /// The pool's poison mark (card A-3c-B, Work 3.1), handed to each
    /// MapInner's cell as the map makes it.
    poison: Arc<Poison<P>>,
}

/// The map's shape (the diagnostics of Work 3.7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapShape {
    /// The root's level, counted from the leaf level (§4.1).
    pub root_level: u8,
    /// How many MapInners the map holds.
    pub inners: u32,
}

/// The level-1 MapInner that holds a MapLeaf's ref, latched (card A-3c,
/// Work 3.8): the form §5.6's restart latches before it creates a MapLeaf.
/// The holder owns the MapInner's body; dropping the guard gives the body
/// back, which releases the latch. It borrows the pool for the broadcast its
/// `Drop` may owe (card A-4c-F1). Hold no
/// other map latch with it, and release it before any load or wait (§5.3,
/// §5.4).
pub struct LeafParent<'p, H: File, P: Primitives = StdPrimitives> {
    /// The pool whose map this is.
    pool: &'p Pool<H, P>,
    /// The cell the body goes back to, in `drop`.
    cell: Arc<BodyCell<P>>,
    /// The MapInner's body, held for the latch's life.
    body: InnerBody,
    level: u8,
    index: u64,
    j: usize,
    /// The MapLeaf the latch acts for, which its reports name (card A-4c).
    leaf: PageKey,
}

impl<H: File, P: Primitives> LeafParent<'_, H, P> {
    /// The MapInner's level: 1.
    pub fn level(&self) -> u8 {
        self.level
    }

    /// The MapInner's index at its level.
    pub fn index(&self) -> u64 {
        self.index
    }

    /// The MapLeaf's current ref: its home, or `Ref::NULL` while no write of
    /// its frame has given it one (§4.1).
    pub fn leaf_ref(&self) -> Ref {
        self.body.refs.get(self.j).copied().unwrap_or(Ref::NULL)
    }
}

impl<H: File, P: Primitives> Drop for LeafParent<'_, H, P> {
    /// Release the latch: the body returns to its cell, waking a waiter. On
    /// a mutex a panic poisoned it cannot, and the body is lost with the
    /// store (S-STORE §9.2). Never panics.
    ///
    /// Card A-3c-B: a thread that is panicking makes the mark before this
    /// release (Work 7); a give-back that fails, the mutex a panic poisoned or
    /// a body already there, makes it too (Work 3.8). Card A-4c-F1: either is
    /// followed by a broadcast, once the cell's mutex is free, since this
    /// answers no error another could broadcast for.
    fn drop(&mut self) {
        let panicking = poison::thread_panicking();
        if panicking {
            self.pool.poison.mark(ENGINE_INVARIANT);
        }
        let body = core::mem::replace(&mut self.body, InnerBody::empty());
        // Its error was raised where it was found, under the cell's mutex.
        let failed = self.cell.give_back(body).is_err();
        self.pool
            .probe(HookPoint::MapUnlatched, self.leaf, NO_FRAME);
        if panicking || failed {
            self.pool.broadcast();
        }
    }
}

impl<H: File, P: Primitives> core::fmt::Debug for LeafParent<'_, H, P> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("LeafParent")
            .field("level", &self.level)
            .field("index", &self.index)
            .finish()
    }
}

/// The error of a holder that finds no body in its cell.
fn no_body() -> StoreError {
    StoreError::Invalid("a map latch holder found no body to hold".into())
}

/// The error of a map mutex a panic poisoned.
fn poisoned(what: &str) -> StoreError {
    StoreError::Poisoned(format!("the page map's {what} was poisoned by a panic"))
}

/// The error of a failed reservation (N16: 53200).
fn oom(what: &str, e: std::collections::TryReserveError) -> StoreError {
    StoreError::OutOfMemory(format!("page map {what}: {e}"))
}

impl<P: Primitives> CurrentMap<P> {
    /// A fresh map (S-STORE §2.3 step 3: "a page map whose root is one empty
    /// MapInner at level 1"): one MapInner at level 1, index 0, every ref
    /// null and no image ref (§4.1: "A new MapInner has no image ref"). Every
    /// cell is given the pool's poison mark (card A-3c-B, Work 3.1).
    pub(crate) fn fresh(
        geom: MapGeometry,
        poison: Arc<Poison<P>>,
    ) -> Result<CurrentMap<P>, StoreError> {
        let root = Arc::new(Self::make_inner(&geom, 1, 0, Arc::clone(&poison), |_| {})?);
        let mut inners = Vec::new();
        inners.try_reserve_exact(1).map_err(|e| oom("nodes", e))?;
        inners.push(root);
        Ok(CurrentMap {
            geom,
            root: Mutex::new((InnerId(0), 1, Ref::NULL)),
            inners: Mutex::new(inners),
            poison,
        })
    }

    /// The map of the image whose root is named by `root` at `level` (card
    /// A-7d-A; S-STORE §14 step 2, §4.1): every MapInner the image has, each made
    /// from the refs that `read(ref, level, index, refs)` gives for it, a parent
    /// before its children. A ref is the image ref of what it names, and a
    /// MapLeaf's current home too.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] for a root at level 0 or at one whose cover no
    /// `u64` holds; [`StoreError::OutOfMemory`]; and `read`'s.
    pub(crate) fn opened(
        geom: MapGeometry,
        poison: Arc<Poison<P>>,
        root: Ref,
        level: u8,
        mut read: impl FnMut(Ref, u8, u64, &mut [Ref]) -> Result<(), StoreError>,
    ) -> Result<CurrentMap<P>, StoreError> {
        if level == 0 || geom.leaf_cover(level).is_none() {
            return Err(StoreError::Corrupt(format!("a map root at level {level}")));
        }
        let f = usize::try_from(geom.fanout())
            .map_err(|_| StoreError::Invalid("a map fanout past usize".into()))?;
        let mut refs = Vec::new();
        refs.try_reserve_exact(f).map_err(|e| oom("refs", e))?;
        refs.resize(f, Ref::NULL);
        // Node `n` of the map is the `n`-th found, so a child's id is known when
        // its parent is made. Each was read from a slot of its own, so there are
        // fewer than the file has slots.
        let mut found = Vec::new();
        found.try_reserve(1).map_err(|e| oom("nodes", e))?;
        found.push((root, level, 0));
        let mut inners: Vec<Arc<MapInner<P>>> = Vec::new();
        while let Some(&(r, level, index)) = found.get(inners.len()) {
            read(r, level, index, &mut refs)?;
            let first = found.len();
            if level > 1 {
                for (c, r) in (0..).zip(&refs) {
                    if !r.is_null() {
                        let (below, at) = geom.child(level, index, c)?;
                        found.try_reserve(1).map_err(|e| oom("nodes", e))?;
                        found.push((*r, below, at));
                    }
                }
            }
            let mut ids = u32::try_from(first)
                .ok()
                .filter(|_| u32::try_from(found.len()).is_ok())
                .ok_or_else(|| StoreError::Corrupt("more map nodes than a u32 names".into()))?..;
            let made = Self::make_inner(&geom, level, index, Arc::clone(&poison), |body| {
                body.refs.copy_from_slice(&refs);
                body.image_refs
                    .iter_mut()
                    .zip(&refs)
                    .for_each(|(to, r)| *to = *r);
                if level > 1 {
                    for (child, r) in body.children.iter_mut().zip(&refs) {
                        if !r.is_null() {
                            *child = ids.next().map(InnerId);
                        }
                    }
                }
            })?;
            inners.try_reserve(1).map_err(|e| oom("nodes", e))?;
            inners.push(Arc::new(made));
        }
        Ok(CurrentMap {
            geom,
            root: Mutex::new((InnerId(0), level, root)),
            inners: Mutex::new(inners),
            poison,
        })
    }

    /// A clone of the pool's poison mark, for a MapInner the map makes
    /// (card A-3c-B, Work 3.1).
    pub(crate) fn poison_clone(&self) -> Arc<Poison<P>> {
        Arc::clone(&self.poison)
    }

    /// Raise an error of the map's own with the pool's mark (card A-3c-B,
    /// Work 4): the map's helpers give XX000 only (`Invalid`, `Poisoned`),
    /// which marks in every context, so the context named here is
    /// immaterial; a caller raises them before it releases what it holds.
    fn raise(&self, e: StoreError) -> StoreError {
        self.poison.raise(e, Context::ClientRead)
    }

    /// The broadcast's reach into the map's cells (card A-3c-B, Work 3.6):
    /// by index over the node list, the list's mutex is taken to clone index
    /// `i`'s `Arc` and released before the cell's is taken, so no two of
    /// these mutexes are held at once. The walk ends at the first index the
    /// list does not hold, or at a node list a panic poisoned: no `buf` code
    /// can panic under it, and a map latch's holder never waits while it
    /// holds it (§5.3), so its give-back wakes that cell's waiters.
    pub(crate) fn broadcast_cells(&self) {
        let mut at = 0u32;
        loop {
            let cell = {
                let Ok(inners) = self.inners.lock() else {
                    return;
                };
                let Some(node) = usize::try_from(at).ok().and_then(|i| inners.get(i)) else {
                    return;
                };
                Arc::clone(&node.cell)
            };
            cell.broadcast();
            let Some(next) = at.checked_add(1) else {
                return;
            };
            at = next;
        }
    }

    /// The fanout `f`.
    pub(crate) fn fanout(&self) -> u64 {
        self.geom.fanout()
    }

    /// Make a MapInner at `(level, index)`, every ref null and no child,
    /// with `init` to set its children and refs, a new root's first one
    /// (the old root's image ref, moved: the module doc's rule). At level 1
    /// the MapLeafs' image refs are allocated with it, one per slot, null
    /// (§4.1; R-1-memory §5.2: "16 bytes a MapLeaf"), which is the growth's
    /// own allocation; at level ≥ 2 there are none. Every allocation is
    /// fallible but the `Arc`s, which std makes abort on failure (it has no
    /// fallible `Arc::new` on this toolchain).
    fn make_inner(
        geom: &MapGeometry,
        level: u8,
        index: u64,
        poison: Arc<Poison<P>>,
        init: impl FnOnce(&mut InnerBody),
    ) -> Result<MapInner<P>, StoreError> {
        let f = usize::try_from(geom.fanout())
            .map_err(|_| StoreError::Invalid("a map fanout past usize".into()))?;
        let mut refs = Vec::new();
        refs.try_reserve_exact(f).map_err(|e| oom("refs", e))?;
        refs.resize(f, Ref::NULL);
        let mut image_refs = Vec::new();
        let mut kept = Vec::new();
        if level == 1 {
            kept.try_reserve_exact(f)
                .map_err(|e| oom("kept homes", e))?;
            kept.resize(f, Ref::NULL);
            image_refs
                .try_reserve_exact(f)
                .map_err(|e| oom("image refs", e))?;
            image_refs.resize(f, Ref::NULL);
        }
        let mut children = Vec::new();
        children
            .try_reserve_exact(f)
            .map_err(|e| oom("children", e))?;
        children.resize(f, None);
        let mut body = InnerBody {
            refs: refs.into_boxed_slice(),
            image_refs: image_refs.into_boxed_slice(),
            kept: kept.into_boxed_slice(),
            children: children.into_boxed_slice(),
        };
        init(&mut body);
        Ok(MapInner {
            level,
            index,
            cell: Arc::new(BodyCell::new(body, poison)),
        })
    }

    /// The root's id, level and image ref.
    pub(crate) fn root(&self) -> Result<(InnerId, u8, Ref), StoreError> {
        self.root.lock().map(|r| *r).map_err(|_| poisoned("root"))
    }

    /// Set the root: its id, its level and its image ref.
    fn set_root(&self, id: InnerId, level: u8, image: Ref) -> Result<(), StoreError> {
        self.root
            .lock()
            .map(|mut r| *r = (id, level, image))
            .map_err(|_| poisoned("root"))
    }

    /// Node `id`: a clone of its `Arc`, which keeps it alive whatever the
    /// node list does. The map phase (card A-3c-C-C) reaches a child
    /// MapInner by the id its parent's `children` names.
    pub(crate) fn inner(&self, id: InnerId) -> Result<Arc<MapInner<P>>, StoreError> {
        let inners = self.inners.lock().map_err(|_| poisoned("node list"))?;
        inners
            .get(
                usize::try_from(id.0)
                    .map_err(|_| StoreError::Invalid("a map node id past usize".into()))?,
            )
            .cloned()
            .ok_or_else(|| StoreError::Invalid(format!("map node {} does not exist", id.0)))
    }

    /// Append `made` to the node list and return its id. Its place is
    /// reserved first, so a failed reservation changes nothing.
    fn push(&self, made: MapInner<P>) -> Result<InnerId, StoreError> {
        let mut inners = self.inners.lock().map_err(|_| poisoned("node list"))?;
        inners.try_reserve(1).map_err(|e| oom("nodes", e))?;
        let at = u32::try_from(inners.len()).map_err(|_| {
            StoreError::Invalid("the page map holds more nodes than a u32 names".into())
        })?;
        inners.push(Arc::new(made));
        Ok(InnerId(at))
    }

    /// `f^(level − 1)`: the MapLeaf indexes one child of a level-`level`
    /// node covers.
    fn span(&self, level: u8) -> Result<u64, StoreError> {
        self.geom
            .leaf_cover(
                level
                    .checked_sub(1)
                    .ok_or_else(|| StoreError::Invalid("a MapLeaf has no span".into()))?,
            )
            .ok_or_else(|| StoreError::Invalid("a map level past u64's cover".into()))
    }

    /// The slot of the MapInner at `level` on the path to `leaf`.
    fn slot(&self, leaf: u64, level: u8) -> Result<usize, StoreError> {
        let span = self.span(level)?;
        usize::try_from((leaf / span) % self.fanout())
            .map_err(|_| StoreError::Invalid("a map slot past usize".into()))
    }

    /// The MapInner at `stop` on the path to MapLeaf `i`, or `None` if the
    /// map does not cover `i`, the path to it lacks a MapInner, or the root
    /// is below `stop`. Work 3.4's `leaf_parent` is this at `stop` 1; card
    /// A-3c-C-C's map phase and image refs use it for a MapInner's parent
    /// and for the recorded root (`children[0]` from the current root). One
    /// map latch at a time, none held while another is taken.
    /// `parked` is each latch's park report (card A-3c-B, Work 11), and every
    /// error is raised before a body is given back (Work 4). `checked` is
    /// false only for a read-only diagnostic, which is not checked against
    /// the mark (Work 5).
    pub(crate) fn ancestor(
        &self,
        i: u64,
        stop: u8,
        parked: Parked<'_>,
        checked: bool,
    ) -> Result<Option<Arc<MapInner<P>>>, StoreError> {
        let (mut id, level, _) = self.root().map_err(|e| self.raise(e))?;
        match self.geom.leaf_cover(level) {
            Some(cover) if i < cover => {}
            _ => return Ok(None),
        }
        if stop > level {
            return Ok(None);
        }
        let mut level = level;
        while level > stop {
            let node = self.inner(id).map_err(|e| self.raise(e))?;
            let slot = self.slot(i, level).map_err(|e| self.raise(e))?;
            let child = node
                .cell
                .with(PageKey::MapLeaf(i), parked, checked, |body| {
                    Ok(body.children.get(slot).copied().flatten())
                })?;
            match child {
                Some(c) => {
                    id = c;
                    level -= 1;
                }
                None => return Ok(None),
            }
        }
        self.inner(id).map(Some).map_err(|e| self.raise(e))
    }

    /// Work 3.4: the level-1 MapInner that holds the MapLeaf `i`'s ref, or
    /// `None` if the map does not cover `i` or the path to it lacks a
    /// MapInner: [`Self::ancestor`] at level 1.
    fn leaf_parent(
        &self,
        i: u64,
        parked: Parked<'_>,
        checked: bool,
    ) -> Result<Option<Arc<MapInner<P>>>, StoreError> {
        self.ancestor(i, 1, parked, checked)
    }

    /// Work 3.5, the second step of §4.1's two-step write: set the MapLeaf
    /// `i`'s ref to `r` in its parent, and the ref it replaces. The latch
    /// acts for MapLeaf `i`; `parked` is its park report (card A-3c-B).
    ///
    /// Card A-3c-C-C, Work 5 (§4.4's last paragraph; S-STORE 7.26 §13 step
    /// 2 and §4.4 item 3; Notes OP-C3): in the same hold of the MapInner's
    /// latch that sets the ref, under the list's mutex (which nests inside
    /// it), the call reads whether the list still names the superseded home
    /// (`listed`, [`ImageList::names`]: the map phase's M5 decides a record
    /// slot's release under this same latch, so a slot is freed once, by one
    /// of them) and clears the pending mark of the list's records for the
    /// MapLeaf ([`ImageList::clear_pending`]: the home a §5.2 write made and
    /// whose ref it had yet to set is now the current home, which §4.4 item
    /// 3 counts with the current map). The caller frees the old home by
    /// [`SlotAlloc::supersede_mapleaf`]`(old, e, listed)`.
    ///
    /// Card A-7b-F1: in the same hold, if the superseded home holds the
    /// MapLeaf's content for the image being built ([`ImageList::keeps`]), it
    /// is put in [`InnerBody::kept`], and the answer is `true` as for a listed
    /// one: the map phase frees both. A place that already holds a kept home,
    /// of whatever epoch, is an engine invariant violation (§4.4; S-CHI-F2):
    /// written over, that home's slot would be lost. The question is whether
    /// the place is null, not its epoch, which a null ref has too: 0, that of
    /// image 0's homes. Tests `kept_place_taken`, `kept_home_of_epoch_zero`;
    /// mutants KEPT-WRITES-OVER, KEPT-EPOCH-COMPARED. `latching` is
    /// called once, after the MapInner is found and before its latch is
    /// taken (card A-3c-C-G: E6's `MapLeafRefLatching`).
    pub(crate) fn set_mapleaf_ref(
        &self,
        i: u64,
        r: Ref,
        parked: Parked<'_>,
        latching: &dyn Fn(),
        list: &ImageList<P>,
        poison: &Poison<P>,
    ) -> Result<(Ref, bool), StoreError> {
        let key = PageKey::MapLeaf(i);
        let parent = self.leaf_parent(i, parked, true)?.ok_or_else(|| {
            self.raise(StoreError::Invalid(format!(
                "MapLeaf {i} exists but its MapInner path does not"
            )))
        })?;
        let j = usize::try_from(i % self.fanout())
            .map_err(|_| self.raise(StoreError::Invalid("a map slot past usize".into())))?;
        latching();
        // No touch check: a MapInner is never copied (§5.6 "When it
        // copies"). So nothing here can refuse once E6 has marked the
        // MapLeaf written, except engine damage (a missing path or ref) or
        // the list's own refusals, each raised under the latch.
        parent.cell.with(key, parked, true, |body| {
            let old = body
                .refs
                .get(j)
                .copied()
                .ok_or_else(|| StoreError::Invalid("a map ref past the fanout".into()))?;
            let place = body
                .refs
                .get_mut(j)
                .ok_or_else(|| StoreError::Invalid("a map ref past the fanout".into()))?;
            *place = r;
            let listed = list.names(poison, i, old.slot)?;
            let keep = list.keeps(poison, i, old)?;
            if keep {
                let kept = body
                    .kept
                    .get_mut(j)
                    .ok_or_else(|| StoreError::Invalid("a kept home past the fanout".into()))?;
                // One MapLeaf has one home of the image's epoch at the flip,
                // and M5 cleared the place for the image before.
                if !kept.is_null() {
                    return Err(StoreError::Internal(format!(
                        "MapLeaf {i} has a second kept home: {kept:?} and {old:?} (S-STORE §4.4)"
                    )));
                }
                *kept = old;
            }
            list.clear_pending(poison, i)?;
            Ok((old, listed || keep))
        })
    }
}

impl<H: File, P: Primitives> CurrentRef<H, P> for CurrentMap<P> {
    fn current_ref(&self, pool: &Pool<H, P>, key: PageKey) -> Result<Ref, StoreError> {
        self.current_ref_with(pool, key, &Hold::nothing())
    }

    fn current_ref_with(
        &self,
        pool: &Pool<H, P>,
        key: PageKey,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<Ref, StoreError> {
        // The map's park reports go through the pool's hook (card A-3c-B).
        let parked = |point: HookPoint, leaf: PageKey| pool.map_seam(point, leaf);
        match key {
            // A MapLeaf's ref is in its parent, always resident: no frame is
            // pinned for it.
            PageKey::MapLeaf(i) => match self.leaf_parent(i, &parked, true)? {
                None => Ok(Ref::NULL),
                Some(parent) => {
                    let j = usize::try_from(i % self.fanout()).map_err(|_| {
                        pool.raise_own(StoreError::Invalid("a map slot past usize".into()))
                    })?;
                    parent.cell.with(key, &parked, true, |body| {
                        Ok(body.refs.get(j).copied().unwrap_or(Ref::NULL))
                    })
                }
            },
            // An LPID's entry is in its MapLeaf's frame, which the load pins
            // through the pool under the loader's hold, marked in a load; it
            // never pins `key` itself (A-3a OBL-3) and holds no map latch
            // while it pins or waits.
            PageKey::Lpid(x) => {
                let (i, j) = self.geom.lpid_entry(x);
                match pool.pin_with(PageKey::MapLeaf(i), self, &hold.in_load())? {
                    PinOutcome::Unmapped => Ok(Ref::NULL),
                    PinOutcome::Pinned(p) => {
                        let g = p.latch_shared()?;
                        let entry = u64::try_from(j).map_err(|_| {
                            pool.raise_own(StoreError::Invalid("a map entry past u64".into()))
                        })?;
                        // Raised while the MapLeaf's latch and pin are held
                        // (card A-3c-B, Work 4), with the pin's context.
                        let r = map::map_ref(&g, &self.geom, entry)
                            .map_err(|e| pool.raise(e, Context::from(hold)));
                        drop(g);
                        drop(p);
                        r
                    }
                }
            }
        }
    }
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// The map's shape (the diagnostics of Work 3.7). Not checked against
    /// the mark (card A-3c-B, Work 5); its errors are raised.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back;
    /// [`StoreError::Poisoned`] if a mutex was poisoned.
    pub fn map_shape(&self) -> Result<MapShape, StoreError> {
        let cmap = self.cmap()?;
        let (_, root_level, _) = cmap.root().map_err(|e| self.raise_own(e))?;
        let inners = cmap
            .inners
            .lock()
            .map_err(|_| self.raise_own(poisoned("node list")))?;
        let inners = u32::try_from(inners.len()).map_err(|_| {
            self.raise_own(StoreError::Invalid(
                "the page map holds more nodes than a u32 names".into(),
            ))
        })?;
        Ok(MapShape { root_level, inners })
    }

    /// The position of the level-1 MapInner that holds MapLeaf `leaf`'s ref,
    /// its index at level 1 (`leaf / f`), or `None` if the map does not cover
    /// `leaf` (the diagnostics of Work 3.7): a position no later growth
    /// changes, since positions count from the leaf level. Not checked
    /// against the mark (card A-3c-B, Work 5); its errors are raised.
    ///
    /// # Errors
    /// As [`Pool::map_shape`].
    pub fn leaf_parent_id(&self, leaf: u64) -> Result<Option<u32>, StoreError> {
        let cmap = self.cmap()?;
        Ok(cmap
            .leaf_parent(leaf, &|_, _| {}, false)?
            .map(|node| u32::try_from(node.index).unwrap_or(u32::MAX)))
    }

    /// Work 3.8: latch the level-1 MapInner that holds MapLeaf `leaf`'s ref
    /// (§5.6 "Restart": "does it latch exclusively the MapInner that holds
    /// the MapLeaf's ref"), for the caller that creates the MapLeaf in a
    /// frame it obtained first. `Invalid` if the map does not cover `leaf`
    /// or the path to it lacks a MapInner. Hold no other map latch, and
    /// release this one before any load or wait (§5.3, §5.4).
    ///
    /// If another thread holds that MapInner's latch,
    /// [`HookPoint::MapLatchWaiting`] fires before this one waits, with the
    /// MapLeaf's key and no frame, holding nothing.
    ///
    /// Card A-3c-B: the mark is checked on entry and by every map latch the
    /// call takes, in its wait's predicate and once it holds the body
    /// (Work 5–6); the wait reports its park under the cell's mutex before
    /// each of its waits ([`HookPoint::MapLatchParked`], with the MapLeaf's
    /// key). The [`LeafParent`] the call returns is checked once more and
    /// given back on a mark.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back or for a missing
    /// path; [`StoreError::Poisoned`] if a mutex was poisoned; each raised;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn latch_leaf_parent(&self, leaf: u64) -> Result<LeafParent<'_, H, P>, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let cmap = self.cmap()?;
        let parked = |point: HookPoint, at: PageKey| self.map_seam(point, at);
        let node = cmap.leaf_parent(leaf, &parked, true)?.ok_or_else(|| {
            self.raise_own(StoreError::Invalid(format!(
                "the page map has no MapInner above MapLeaf {leaf}"
            )))
        })?;
        let j = usize::try_from(leaf % cmap.fanout())
            .map_err(|_| self.raise_own(StoreError::Invalid("a map slot past usize".into())))?;
        let key = PageKey::MapLeaf(leaf);
        let before_wait = || self.fire(HookPoint::MapLatchWaiting, key, NO_FRAME);
        // Work 5's after-check is the cell's own, once it holds the body.
        let body = node.cell.take_then(key, before_wait, &parked)?;
        parked(HookPoint::MapLatched, key);
        Ok(LeafParent {
            pool: self,
            cell: Arc::clone(&node.cell),
            body,
            level: node.level,
            index: node.index,
            j,
            leaf: key,
        })
    }

    /// Put an empty body into the cell of MapLeaf `leaf`'s MapInner while a
    /// [`LeafParent`] holds its own: fault injection for a give-back that
    /// finds a body there, which no caller can reach (card A-4c-F1; test
    /// `drop_marks_reach`; `test-hooks` only).
    ///
    /// # Errors
    /// As [`Pool::latch_leaf_parent`]'s before its latch.
    #[cfg(feature = "test-hooks")]
    pub fn fill_map_latch_for_tests(&self, leaf: u64) -> Result<(), StoreError> {
        let parked = |point: HookPoint, at: PageKey| self.map_seam(point, at);
        let node = self.cmap()?.leaf_parent(leaf, &parked, true)?;
        if let Some(node) = node {
            let slot = node.cell.slot.lock().map_err(|_| poisoned("map latch"));
            self.own(slot)?.body = Some(InnerBody::empty());
        }
        Ok(())
    }

    /// Work 3.7, growth (S-STORE §4.1 "Growth", I-MAP-GROW): grow the map
    /// until the path to MapLeaf `leaf` exists, in the caller's own gated
    /// operation `g`, before it makes the MapLeaf. A new level is made
    /// under the current root's latch only if the root is unchanged and
    /// still does not cover `leaf`; a MapInner is made under its parent's
    /// latch only if the parent's child is still null. One map latch at a
    /// time, top-down; no frame, no page read, no wait.
    ///
    /// Card A-3c-C-C, Work 1 (§4.1 "Growth": "A new MapInner has no image
    /// ref; checkpoint `k+1` builds a level added in epoch `k+1` from its
    /// children's image refs, the old root's among them"): **a new level
    /// moves the old root's image ref**. Under the old root's latch and the
    /// root mutex, the existing nesting, the new root is made with
    /// `refs[0]` equal to the old root's image ref, whatever it is, and the
    /// root tuple's image becomes `Ref::NULL`: the new root has none until
    /// a map phase writes it, and the old root's, once set, lives in the new
    /// root's first ref. A level-1 MapInner made here gets its MapLeafs'
    /// image refs with it, null.
    ///
    /// [`HookPoint::GrowLocking`] fires before each MapInner's latch is
    /// taken, with the MapLeaf's key and no frame.
    ///
    /// Card A-3c-B: the mark is checked on entry and by every map latch the
    /// growth takes; every error is raised as an operation's before the
    /// latch it was found under is released (Work 4: a growth is made in a
    /// gated operation, so its `OutOfMemory` poisons).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back;
    /// [`StoreError::OutOfMemory`] if a node or its image refs cannot
    /// be allocated, nothing changed; [`StoreError::Poisoned`] if a mutex
    /// was poisoned; [`StoreError::Stopped`] once a failure was marked.
    /// Test `root_image_moves` (`tests/ck_map.rs`); mutants
    /// ROOT-IMAGE-NOT-MOVED, GROW-NO-MOVE.
    ///
    /// `_g` is the caller's gate hold, under which the growth runs ("in that
    /// restart's own gated operation", §4.1 "Growth"): since a MapInner
    /// carries no content epoch (the module doc), nothing here reads its
    /// epoch, and the parameter stays for the call's shape.
    pub fn grow_map(&self, leaf: u64, _g: &GateHold<'_, H, P>) -> Result<(), StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let cmap = self.cmap()?;
        let key = PageKey::MapLeaf(leaf);
        let parked = |point: HookPoint, at: PageKey| self.map_seam(point, at);

        // A new level, repeated until the root covers `leaf`.
        loop {
            let (rid, level, _) = cmap.root().map_err(raise)?;
            match cmap.geom.leaf_cover(level) {
                Some(cover) if leaf < cover => break,
                Some(_) => {}
                None => {
                    return Err(raise(StoreError::Invalid(
                        "the page map's root covers more than a u64 index".into(),
                    )));
                }
            }
            let r = cmap.inner(rid).map_err(raise)?;
            // Holding no map latch: the thread has read the root and not yet
            // locked it.
            self.fire(HookPoint::GrowLocking, key, NO_FRAME);
            r.cell.with(key, &parked, true, |_body| {
                // The root again, under the root's latch: whoever changed it
                // held this same latch to.
                let now = cmap.root().map_err(raise)?;
                if (now.0, now.1) != (rid, level) {
                    // Another thread grew the map first: go on from the new
                    // root.
                    return Ok(());
                }
                if level == u8::MAX {
                    return Err(raise(StoreError::Invalid(
                        "the page map's root is at the top level".into(),
                    )));
                }
                let made =
                    CurrentMap::make_inner(&cmap.geom, level + 1, 0, cmap.poison_clone(), |body| {
                        // The new level moves the old root's image ref
                        // (§4.1): the new root's first ref is it.
                        if let Some(first) = body.refs.first_mut() {
                            *first = now.2;
                        }
                        if let Some(first) = body.children.first_mut() {
                            *first = Some(rid);
                        }
                    })
                    .map_err(raise)?;
                let new = cmap.push(made).map_err(raise)?;
                cmap.set_root(new, level + 1, Ref::NULL).map_err(raise)
            })?;
        }

        // A MapInner, from the root down to level 2.
        let (mut id, mut level, _) = cmap.root().map_err(raise)?;
        while level >= 2 {
            let node = cmap.inner(id).map_err(raise)?;
            let slot = cmap.slot(leaf, level).map_err(raise)?;
            self.fire(HookPoint::GrowLocking, key, NO_FRAME);
            let made = node
                .cell
                .with(key, &parked, true, |body| {
                    // The decision is made under the latch it changes, after the
                    // hook.
                    if let Some(child) = body.children.get(slot).copied().flatten() {
                        return Ok(child);
                    }
                    // No touch check: a MapInner is never copied (§5.6 "When
                    // it copies"; §4.1 "Growth": "The parent a new MapInner
                    // changes is changed through `write_guard`, which copies no
                    // MapInner").
                    let span = cmap.span(level).map_err(raise)?;
                    let made = CurrentMap::make_inner(
                        &cmap.geom,
                        level - 1,
                        leaf / span,
                        cmap.poison_clone(),
                        |_| {},
                    )
                    .map_err(raise)?;
                    let new = cmap.push(made).map_err(raise)?;
                    if let Some(place) = body.children.get_mut(slot) {
                        *place = Some(new);
                    }
                    Ok(new)
                })
                .map_err(raise)?;
            id = made;
            level -= 1;
        }
        Ok(())
    }

    /// Set LPID `lpid`'s entry to `r`, the slot image `e − 1` names for it, iff
    /// the entry names another slot with a ref of an epoch below `e` (card
    /// A-7b-E; S-STORE §4.4 "No current home is freed under its page"): the
    /// answer is the ref it replaced, whose slot the caller supersedes.
    ///
    /// The check and the change are one hold of the MapLeaf's latch, taken
    /// with no other latch held. An entry that is null or of epoch `e` stays:
    /// the page was freed, or written since the flip. Otherwise the page is
    /// dirty in its frame, so nobody reads it through its entry, and its MapLeaf
    /// is resident (§4.1); hence nothing is to be done if the MapLeaf is not.
    /// Either it was changed since the flip, or an eviction has written its
    /// epoch-`e − 1` content, listed it, and has yet to set the entry (§5.2):
    /// that one then sets the entry to the same `r`, and supersedes `r`, which
    /// is held in doubt, named by image `e − 1`, until a settling passes it by.
    ///
    /// # Errors
    /// As [`Pool::set_entry_locked`], but for the MapLeaf that is not resident.
    pub(crate) fn set_older_entry(
        &self,
        lpid: u64,
        r: Ref,
        e: u32,
    ) -> Result<Option<Ref>, StoreError> {
        let raise = |er: StoreError| self.raise(er, Context::Operation);
        let cmap = self.cmap()?;
        let (i, j) = cmap.geom.lpid_entry(lpid);
        let Some(p) = self.pin_resident_internal(PageKey::MapLeaf(i))? else {
            return Ok(None);
        };
        let mut g = p.latch_exclusive()?;
        let entry = u64::try_from(j)
            .map_err(|_| raise(StoreError::Invalid("a map entry past u64".into())))?;
        let old = map::map_ref(&g, &cmap.geom, entry).map_err(raise)?;
        if old.is_null() || old.epoch >= e || old.slot == r.slot {
            return Ok(None);
        }
        // The map phase has taken the MapLeaf's content for image `e − 1`, so
        // this makes no epoch copy.
        self.write_guard(&mut g, e)?;
        map::set_map_ref(&mut g, &cmap.geom, entry, r).map_err(raise)?;
        Ok(Some(old))
    }

    /// Work 3.6: set LPID `lpid`'s entry to `r` in its MapLeaf, in epoch
    /// `e`, and the entry it replaces. The caller holds the page's exclusive
    /// latch (the eviction's victim guard, Work 7, or the free's guard,
    /// through [`Pool::set_entry`]), which is what keeps the reference
    /// moving "only under a frame" (S-STORE §5.4, I-PIN-CURRENT).
    ///
    /// The MapLeaf must be resident (its page is pinned or holds §4.1's pin
    /// for this page), and its latch is taken blocking: a map latch under at
    /// most one frame latch, the caller's.
    ///
    /// Card A-7a: the mutation goes through [`Pool::write_guard`], as every
    /// page's does (§5.6 "When it copies": "Map pages are mutated through
    /// `write_guard` like every other page"): where the MapLeaf's content
    /// epoch is `e − 1` and the map phase has not taken its content, its
    /// epoch copy is made first, by a draw or a claim that takes no map
    /// latch and blocks on nothing (R-1-memory §4.3: "A dirty eviction sets
    /// its victim's map entry through `write_guard` on the victim's
    /// MapLeaf"), and then the MapLeaf is marked dirty at `e`. The three
    /// callers are the eviction's E5 (`evict`), step 2's D1, its adoption
    /// (`step2`), and [`Pool::set_entry`]. Mutant WRITE-GUARD-SKIP-MAP (the
    /// call replaced by the mark alone, which copies nothing); test
    /// `touch_check_table` (`tests/wb_unit.rs`).
    ///
    /// Card A-3c-B: every error is raised while the MapLeaf's latch is held,
    /// before it is released (Work 4).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if the MapLeaf is not resident, or as
    /// [`Pool::write_guard`] answers (a claim's failed write, an install's
    /// refusal, a freed page); [`StoreError::Poisoned`] if a mutex was
    /// poisoned; [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn set_entry_locked(&self, lpid: u64, r: Ref, e: u32) -> Result<Ref, StoreError> {
        let raise = |er: StoreError| self.raise(er, Context::Operation);
        let cmap = self.cmap()?;
        let (i, j) = cmap.geom.lpid_entry(lpid);
        let Some(p) = self.pin_resident_internal(PageKey::MapLeaf(i))? else {
            return Err(raise(StoreError::Invalid(format!(
                "LPID {lpid}'s MapLeaf {i} is not resident: its entry is set only for a page \
                 whose MapLeaf a pin already holds (S-STORE §4.1, §5.6)"
            ))));
        };
        let mut g = p.latch_exclusive()?;
        // §5.6 "When it copies": "Map pages are mutated through `write_guard`
        // like every other page". Raised under the MapLeaf's latch, before it
        // is released. The check the card A-3c-C-C made here, the touch
        // check, named the MapLeaf's index: the list's mutex is taken under
        // this latch, which is a leaf's nest, as `write_guard`'s take of it
        // is (card A-7a).
        self.write_guard(&mut g, e)?;
        let entry = u64::try_from(j)
            .map_err(|_| raise(StoreError::Invalid("a map entry past u64".into())))?;
        let old = map::map_ref(&g, &cmap.geom, entry).map_err(raise)?;
        map::set_map_ref(&mut g, &cmap.geom, entry, r).map_err(raise)?;
        drop(g);
        drop(p);
        Ok(old)
    }

    /// The image ref of the map page at `(level, index)` (card A-3c-C-C, Work
    /// 1; §4.1: "the ref with which the newest image names it"): level 0 from
    /// its level-1 parent's image refs, `image_refs[index mod f]`; level ≥ 1
    /// from its parent's `refs[index mod f]`, or the root tuple's for the
    /// root; [`Ref::NULL`] for a page that does not exist (a MapLeaf beyond
    /// the root's cover or under no MapInner, a MapInner the map does not
    /// hold) and for one the map phase has not written. A diagnostic, not
    /// checked against the mark (card A-3c-B, Work 5); its errors are raised.
    /// Test `image_refs_set` (`tests/ck_map.rs`); mutants IMAGE-REF-UNSET,
    /// ROOT-IMAGE-NOT-MOVED, GROW-NO-MOVE.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back or for a position
    /// past a `u64`; [`StoreError::Poisoned`] if a mutex was poisoned; each
    /// raised.
    pub fn image_ref(&self, level: u8, index: u64) -> Result<Ref, StoreError> {
        let none = |_point: HookPoint, _at: PageKey| {};
        self.image_ref_with(level, index, &none, false)
    }

    /// [`Pool::image_ref`] as store code reads it (card A-3c-C-C, Work 6's
    /// M3.3 and M6): checked against the mark by every map latch it takes,
    /// with the pool's park report, and raised as a checkpoint step's.
    pub(crate) fn image_ref_checked(&self, level: u8, index: u64) -> Result<Ref, StoreError> {
        let parked = |point: HookPoint, at: PageKey| self.map_seam(point, at);
        self.image_ref_with(level, index, &parked, true)
            .map_err(|e| self.raise(e, Context::Operation))
    }

    /// [`Pool::image_ref`]'s body, with the latch takes checked or not.
    fn image_ref_with(
        &self,
        level: u8,
        index: u64,
        none: Parked<'_>,
        checked: bool,
    ) -> Result<Ref, StoreError> {
        let raise = |er: StoreError| self.raise_own(er);
        let cmap = self.cmap()?;
        if level == 0 {
            let parent = cmap.ancestor(index, 1, none, checked).map_err(raise)?;
            return match parent {
                None => Ok(Ref::NULL),
                Some(parent) => {
                    let j = usize::try_from(index % cmap.fanout())
                        .map_err(|_| raise(StoreError::Invalid("a map slot past usize".into())))?;
                    parent
                        .cell
                        .with(PageKey::MapLeaf(index), none, checked, |body| {
                            Ok(body.image_refs.get(j).copied().unwrap_or(Ref::NULL))
                        })
                }
            };
        }
        let (_, root_level, root_image) = cmap.root().map_err(raise)?;
        if level == root_level {
            // The root is the MapInner at index 0 of its level.
            return Ok(if index == 0 { root_image } else { Ref::NULL });
        }
        if level > root_level {
            return Ok(Ref::NULL);
        }
        let span = cmap
            .geom
            .leaf_cover(level)
            .ok_or_else(|| raise(StoreError::Invalid("a map level past u64's cover".into())))?;
        // The first MapLeaf the MapInner covers is on the path to its parent.
        let leaf = index
            .checked_mul(span)
            .ok_or_else(|| raise(StoreError::Invalid("a map index past u64".into())))?;
        let parent = cmap
            .ancestor(leaf, level + 1, none, checked)
            .map_err(raise)?;
        match parent {
            None => Ok(Ref::NULL),
            Some(parent) => {
                let c = usize::try_from(index % cmap.fanout())
                    .map_err(|_| raise(StoreError::Invalid("a map slot past usize".into())))?;
                parent
                    .cell
                    .with(PageKey::MapLeaf(leaf), none, checked, |body| {
                        Ok(body.refs.get(c).copied().unwrap_or(Ref::NULL))
                    })
            }
        }
    }

    /// Set the image ref of the MapInner at `(level, index)`, `level ≥ 1`, to
    /// `r` (card A-3c-C-C, Work 6's M3.3; §13 step 2: "Once it has written a
    /// page, the map phase sets the page's image ref to the new ref"): where
    /// it lives (§4.1; the module doc's rule on image refs). The root's is
    /// set in the root tuple under the root mutex, and that hold is taken
    /// under the root's own latch after the root was re-read to be that
    /// MapInner, since a growth moves a root's image ref under the same two
    /// (the existing nesting); a growth that added a level meanwhile has
    /// moved it into the new root's `refs[0]`, and this goes there instead.
    /// Any other MapInner's is set in its parent's `refs[index mod f]` under
    /// the parent's latch, since positions count from the leaf level and
    /// never change. One map latch at a time.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] or [`StoreError::Internal`] where the map holds
    /// no such MapInner or its parent (engine damage); [`StoreError::Poisoned`]
    /// if a mutex was poisoned; each raised as a checkpoint step's before the
    /// latch it was found under is released; [`StoreError::Stopped`] once a
    /// failure was marked.
    pub(crate) fn set_image_ref(&self, level: u8, index: u64, r: Ref) -> Result<(), StoreError> {
        let raise = |er: StoreError| self.raise(er, Context::Operation);
        let cmap = self.cmap()?;
        let parked = |point: HookPoint, at: PageKey| self.map_seam(point, at);
        loop {
            let (rid, root_level, _) = cmap.root().map_err(raise)?;
            if level == root_level {
                if index != 0 {
                    return Err(raise(StoreError::Internal(format!(
                        "the page map's root is at level {level} and no MapInner of that level \
                         has index {index} (S-STORE §4.1)"
                    ))));
                }
                let node = cmap.inner(rid).map_err(raise)?;
                let mut set = false;
                self.fire_wb(
                    HookPoint::MapRootLatching,
                    NO_KEY,
                    FrameId(u32::from(level)),
                );
                node.cell
                    .with(PageKey::MapLeaf(0), &parked, true, |_body| {
                        // The root again, under its latch.
                        let now = cmap.root().map_err(raise)?;
                        if (now.0, now.1) == (rid, level) {
                            cmap.set_root(rid, level, r).map_err(raise)?;
                            set = true;
                        }
                        Ok(())
                    })?;
                if set {
                    return Ok(());
                }
                // The root moved under the latch request: the image ref now
                // lives in the new root's first ref.
                continue;
            }
            if level > root_level {
                return Err(raise(StoreError::Internal(format!(
                    "no MapInner of the page map is at level {level}: the root is at {root_level}"
                ))));
            }
            let span = cmap
                .geom
                .leaf_cover(level)
                .ok_or_else(|| raise(StoreError::Invalid("a map level past u64's cover".into())))?;
            let leaf = index
                .checked_mul(span)
                .ok_or_else(|| raise(StoreError::Invalid("a map index past u64".into())))?;
            let parent = cmap
                .ancestor(leaf, level + 1, &parked, true)?
                .ok_or_else(|| {
                    raise(StoreError::Internal(format!(
                        "the MapInner at ({level}, {index}) has no parent in the page map \
                         (S-STORE §4.1)"
                    )))
                })?;
            let c = usize::try_from(index % cmap.fanout())
                .map_err(|_| raise(StoreError::Invalid("a map slot past usize".into())))?;
            return parent
                .cell
                .with(PageKey::MapLeaf(leaf), &parked, true, |body| {
                    let place = body
                        .refs
                        .get_mut(c)
                        .ok_or_else(|| StoreError::Invalid("a map ref past the fanout".into()))?;
                    *place = r;
                    Ok(())
                })
                .map_err(raise);
        }
    }

    /// Give MapLeaf `i` the current home an open would (`test-hooks` only; card
    /// A-7b-E): A-7d's open is the first code to set one (§14 step 2). The
    /// MapLeaf's MapInner path exists.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if the path does not exist, and the list's and
    /// the map's own, each raised.
    #[cfg(feature = "test-hooks")]
    pub fn set_open_home_for_tests(&self, i: u64, home: Ref) -> Result<(), StoreError> {
        let parked = |point: HookPoint, at: PageKey| self.map_seam(point, at);
        let list = &self.own(self.writeback())?.list;
        self.cmap()?
            .set_mapleaf_ref(i, home, &parked, &|| {}, list, &self.poison)?;
        Ok(())
    }

    /// [`Pool::set_entry_locked`] for A-4b's free (§4.2 "Freeing"; A-3a
    /// OBL-5) and for the tests' S3 drivers: under the caller's gate hold
    /// `g`, whose epoch `write_guard` takes. The caller holds the page's
    /// exclusive latch. Card A-3c-B, Work 5: the mark is checked before
    /// anything is touched.
    ///
    /// # Errors
    /// As [`Pool::set_entry_locked`].
    pub fn set_entry(&self, lpid: u64, r: Ref, g: &GateHold<'_, H, P>) -> Result<Ref, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        self.set_entry_locked(lpid, r, g.epoch())
    }
}
