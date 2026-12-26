//! Slot allocation (card A-3c, Work 4; S-STORE §4.3, §4.4, §4.5, §2.4 and
//! §13 step 6): the in-memory slot bitmap, lowest free first, file growth,
//! the reserved slots that are never free, the superseded home, and the
//! two-generation pending frees, with step 6's release as one call.
//!
//! Invariants owned here, each rule quoting S-STORE:
//! - **S1, lowest free first** (§4.5: "Slots are allocated lowest-free-first,
//!   which keeps the file dense and reuses freed space before the file
//!   grows"): `alloc` takes the lowest free slot of `[3, slot_count)`.
//! - **S2, growth** (§4.5: "When no slot is free, the file grows by
//!   `max(1 MiB, file_len / 16)`, rounded down to a whole number of slots
//!   ... The new slots are free"): one `set_len` under the allocator's own
//!   mutex, so two allocators never grow twice. "A failed extension ... is
//!   fail-stop" (§4.5): card A-3c-B raises the error under that mutex, with
//!   the allocator's context (an allocation is made inside a dirty eviction
//!   or a checkpoint step), so it marks, and the allocator's state is
//!   unchanged (test `evict_error_poisons`; mutant GROWTH-ERR-UNMARKED).
//! - **S3, reserved slots are never free** (§2.4: "reserved: never a page
//!   home ..., and referenced by every image, so never free in a slot
//!   bitmap"; §4.3): no path sets one's bit, and `supersede` and
//!   `release_step6` refuse one.
//! - **S4, the superseded home** (§4.4: "A slot that only the current map
//!   referenced is reusable as soon as the page's new home is written ...
//!   a writer tells by its ref's epoch, the current one"): a superseded home
//!   is freed iff its entry's epoch is `e`. Every other home may be
//!   referenced by an image: it is held in doubt until step 2 has built an
//!   image, when [`SlotAlloc::settle`] frees it if no image names it and else
//!   leaves it to step 6 (§4.4 "Homes in doubt"; card A-7b-E, tests
//!   `homes_no_image_took`, `hot_pages_keep_no_stale_home` in
//!   `tests/free_set.rs`; mutants DOUBT-NEVER-FREED, DOUBT-FREES-NAMED,
//!   DOUBT-FREES-SUPERSEDED, and DOUBT-FREES-PENDING, LISTED-HOME-LOOKED-AT
//!   in `tests/home_race.rs`). **S4's MapLeaf clause**
//!   (card A-3c-C-C, Work 5; §4.4's last paragraph: "or an eviction home of a
//!   MapLeaf that no image-record list names, whatever epoch its ref carries,
//!   since no image names one"): [`SlotAlloc::supersede_mapleaf`] also frees
//!   a home the list does not name, and a listed one stays for the map
//!   phase, whose M5 releases each slot the list recorded for a map page it
//!   rewrote through [`SlotAlloc::free_rewritten`] once, never the MapLeaf's
//!   current home nor a pending record's.
//! - **S5, two-generation pending frees** (§13 step 6; I-TWO-GEN): "move to
//!   free the slots pending since the previous step 6 ... make pending the
//!   slots that image `k−1` references and image `k` does not".
//! - **A leaf lock** (R-1-memory §4.3 item 1: "Slot allocation takes no
//!   free-set lock and obtains no frame"; §4.2: "slot allocation ... does
//!   not take it"): under the allocator's mutex no other lock is taken,
//!   nothing waits and no hook fires; the slot hook fires after it is
//!   released.
//!
//! Tests `slot_table`, `slot_growth`, `slot_given_init`, `row_i_no_inplace`,
//! `row_i_free_safe`, `t_two_gen`, `t_replica_region`, `evict_steps`;
//! `mapleaf_home_freed`, `listed_home_kept`, `map_frees_rewritten_list_slot`
//! (card A-3c-C-C, `tests/ck_map.rs`); mutants WB-SLOT-NOT-LOWEST,
//! WB-GROW-ONE-SLOT, WB-SUPERSEDE-NEVER, WB-PENDING-NEVER-FREED, FREE-EARLY,
//! FREE-ONE-GEN, REPLICA-SLOT-FREE, S4-MAPLEAF-NEVER,
//! S4-MAPLEAF-IGNORES-LIST, MAP-LIST-SLOT-NOT-FREED, MAP-HOME-SLOT-FREED.
//!
//! Card A-3c-B (fail-stop, S-STORE §9.2): the allocator shares the pool's
//! poison mark. Every call that takes a slot or changes a set checks the
//! mark before it and again once it holds its mutex (§9.2 item 2; Work 5);
//! a growth checks it again immediately before `set_len` (§9.2 item 5); every
//! error is raised with the allocator's context, an operation's (§9.2 lists a
//! dirty eviction and a checkpoint step), before the mutex is released
//! (Work 4). A constructor marks nothing (Work 3.7). Tests `slot_table`,
//! `refusals_poison`, `poison_checks_every_acquisition`; mutants
//! SLOT-ALLOC-NO-CHECK, REFUSAL-ACCEPTED.

use core::ops::Range;

use nucleus_env::File;

use super::bitmap::Bitmap;
use super::sync::{Arc, Mutex, MutexGuard, Primitives, StdPrimitives};
use crate::meta::Ref;
use crate::poison::{Context, Poison};
use crate::store::StoreError;

/// The lowest slot that can be a page's home: slots 0–2 are page 0 and the
/// two meta slots (S-STORE §1, §2, §4.4).
const FIRST_PAGE_SLOT: u64 = 3;

/// The growth floor of S-STORE §4.5: `max(1 MiB, file_len / 16)`.
const GROWTH_FLOOR: u64 = 1 << 20;

/// A hook called with every slot `alloc` hands out (card A-3c, Work 10; the
/// seam of S-STORE §4.4's `t_two_gen`, "with an allocation hook").
pub type SlotHook = Arc<dyn Fn(u64) + Send + Sync>;

/// What a new allocator's bitmaps hold (card A-3c, Work 4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotInit {
    /// A fresh file (§2.3): every slot of `[3, slot_count)` is free but the
    /// reserved ones, and nothing is pending.
    Fresh,
    /// The open's state (A-7d; §14 step 2): the free slots and the slots
    /// pending since the previous step 6. Validated: every slot in
    /// `[3, slot_count)`, none reserved, the two lists disjoint, no
    /// duplicate.
    Given {
        /// The slots the image's bitmap marks free.
        free: Vec<u64>,
        /// The slots pending since the previous step 6 (§14 step 2).
        pending: Vec<u64>,
    },
}

/// What a slot is, to the allocator (the diagnostics of Work 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotUse {
    /// Slots 0–2: page 0 and the two meta slots (§2).
    Fixed,
    /// A slot of the replica region (§2.4): never a home, never free.
    Reserved,
    /// Allocatable now.
    Free,
    /// Referenced by the previous image and not the current one, until the
    /// next step 6 frees it (§13 step 6).
    Pending,
    /// Some page's home.
    Used,
    /// At or past `slot_count`.
    PastEnd,
}

/// The allocator's counters (the diagnostics of Work 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotStats {
    /// The file's length in slots.
    pub slot_count: u64,
    /// How many slots are free.
    pub free: u64,
    /// How many slots are pending.
    pub pending: u64,
    /// How many times the file grew (S2).
    pub growths: u64,
}

/// The allocator's state, under its one mutex.
#[derive(Debug)]
struct SlotState {
    slot_count: u64,
    free: Bitmap,
    pending: Bitmap,
    /// The homes in doubt (§4.4): superseded in a later epoch than their own,
    /// so an image may name them or not ([`SlotAlloc::settle`]).
    doubt: Bitmap,
    growths: u64,
}

/// The slot allocator of a write-back pool (S-STORE §4.3, §4.4, §4.5): one
/// bit per slot of `[3, slot_count)`, `set = free`, and the pending
/// generation's bitmap. Public so that this crate's tests drive it alone.
pub struct SlotAlloc<P: Primitives = StdPrimitives> {
    page_size: u32,
    /// The reserved slots of the replica region (§2.4), never free.
    reserved: Range<u64>,
    /// The image the file was opened from (§14 step 2), 0 for a new file: a
    /// MapLeaf's home of an epoch up to it is that image's slot, not an
    /// eviction's (§4.4; card A-7b-E).
    opened: u32,
    state: Mutex<P, SlotState>,
    /// The pool's poison mark (card A-3c-B, Work 3.1): the pool's own, or
    /// one a test hands a standalone allocator.
    poison: Arc<Poison<P>>,
    /// The slot hook (card A-3c, `test-hooks`).
    #[cfg(feature = "test-hooks")]
    hook: Mutex<P, Option<SlotHook>>,
}

/// What becomes of a superseded home whose epoch is below the current one.
#[derive(Debug, Clone, Copy)]
enum Kept {
    /// An LPID page's: in doubt until [`SlotAlloc::settle`].
    Doubt,
    /// A MapLeaf's that is another's to free: the map phase frees one that the
    /// image-record list names, step 6 one that the open gave.
    Elsewhere,
    /// A MapLeaf's that no list names: no image does either.
    Never,
}

/// The error a poisoned mutex gives.
fn poisoned() -> StoreError {
    StoreError::Poisoned("the slot allocator's mutex was poisoned by a panic".into())
}

/// Whether `slot` can be a page's home at all (§4.4: "Slots 0–2 and the
/// reserved slots (§2.4) are never page homes").
pub(super) fn is_page_slot(slot: u64, reserved: &Range<u64>) -> bool {
    slot >= FIRST_PAGE_SLOT && !reserved.contains(&slot)
}

impl<P: Primitives> SlotAlloc<P> {
    /// An allocator for `page_size`-byte slots, `slot_count` of them, with
    /// `reserved` the reserved slots of the replica region (the pool passes
    /// `meta::reserved_slots(page_size)`), holding what `init` says.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if the page size is not allowed, the reserved
    /// range is empty or lies past `slot_count` (§2.4: "the reserved slots
    /// always lie in `[3, slot_count)`"), or `init` names a slot outside
    /// `[3, slot_count)`, a reserved one, one in both lists or one twice;
    /// [`StoreError::OutOfMemory`] if a bitmap cannot be allocated. Card
    /// A-3c-B, Work 3.7: each is returned unraised; a failed construction
    /// marks nothing, and `poison` is left as it was.
    pub fn new(
        page_size: u32,
        slot_count: u64,
        reserved: Range<u64>,
        init: SlotInit,
        poison: Arc<Poison<P>>,
    ) -> Result<SlotAlloc<P>, StoreError> {
        let bad = |what: &str| StoreError::Invalid(format!("slot allocator: {what}"));
        if !crate::meta::is_page_size(page_size) {
            return Err(bad("the page size is not one of S-STORE §2.1's"));
        }
        if reserved.is_empty() || reserved.start < FIRST_PAGE_SLOT || slot_count < reserved.end {
            return Err(bad(
                "the reserved slots do not lie in [3, slot_count) (S-STORE §2.4)",
            ));
        }
        let mut free = Bitmap::with_len(slot_count)?;
        let mut pending = Bitmap::with_len(slot_count)?;
        match init {
            SlotInit::Fresh => {
                for s in FIRST_PAGE_SLOT..slot_count {
                    if !reserved.contains(&s) {
                        free.set(s, true)?;
                    }
                }
            }
            SlotInit::Given {
                free: given_free,
                pending: given_pending,
            } => {
                // A scratch bitmap tells a repeated slot and one in both
                // lists; it is dropped before the allocator is returned.
                let mut seen = Bitmap::with_len(slot_count)?;
                for (list, what) in [(&given_free, "free"), (&given_pending, "pending")] {
                    for &s in list {
                        if s >= slot_count || !is_page_slot(s, &reserved) {
                            return Err(bad(&format!(
                                "a {what} slot {s} is not a page slot of [3, {slot_count})"
                            )));
                        }
                        if seen.get(s) {
                            return Err(bad(&format!(
                                "slot {s} is listed twice, or in both the free and the pending list"
                            )));
                        }
                        seen.set(s, true)?;
                    }
                }
                for &s in &given_free {
                    free.set(s, true)?;
                }
                for &s in &given_pending {
                    pending.set(s, true)?;
                }
            }
        }
        Self::with_bits(page_size, slot_count, reserved, (free, pending), poison)
    }

    /// An allocator whose free and pending slots are the two bitmaps, each of
    /// `slot_count` bits, disjoint, and clear at every slot that is no page's
    /// home (card A-7d-A: the open's, which would need 8 bytes a slot as lists).
    ///
    /// # Errors
    /// [`StoreError::OutOfMemory`] if a bitmap cannot be allocated.
    pub(super) fn with_bits(
        page_size: u32,
        slot_count: u64,
        reserved: Range<u64>,
        (free, pending): (Bitmap, Bitmap),
        poison: Arc<Poison<P>>,
    ) -> Result<SlotAlloc<P>, StoreError> {
        let doubt = Bitmap::with_len(slot_count)?;
        Ok(SlotAlloc {
            page_size,
            reserved,
            opened: 0,
            state: Mutex::new(SlotState {
                slot_count,
                free,
                pending,
                doubt,
                growths: 0,
            }),
            poison,
            #[cfg(feature = "test-hooks")]
            hook: Mutex::new(None),
        })
    }

    /// The allocator of a file opened from image `k` (card A-7b-E; §4.4 "The
    /// home a MapLeaf had from the open"); 0 for a new file. `k` is the image
    /// the open ends on: after a fall-back to image `k−1` (§14 step 4a), with
    /// `k` left here, no eviction home of epoch `k` would be freed.
    pub(crate) fn opened_from(mut self, k: u32) -> SlotAlloc<P> {
        self.opened = k;
        self
    }

    /// The state, under its mutex.
    fn lock(&self) -> Result<MutexGuard<'_, P, SlotState>, StoreError> {
        self.state.lock().map_err(|_| poisoned())
    }

    /// Raise `e` with the allocator's context (card A-3c-B, Work 2.4 and 4).
    /// A slot is allocated and a set is changed inside a dirty eviction
    /// (§5.6 lists "every dirty eviction" as a gated operation) or a
    /// checkpoint step, both contexts S-STORE §9.2 lists for its physical
    /// failures, so the allocator's errors poison as an operation's: a
    /// failed `set_len` (58030 or 53100) and a bitmap that cannot grow
    /// (53200) mark, and every refusal, XX000, marks wherever it is raised.
    fn raise(&self, e: StoreError) -> StoreError {
        self.poison.raise(e, Context::Operation)
    }

    /// [`SlotAlloc::raise`] over a result.
    fn own<T>(&self, out: Result<T, StoreError>) -> Result<T, StoreError> {
        out.map_err(|e| self.raise(e))
    }

    /// The lowest free slot, cleared (S1), or `None` when none is free.
    fn take_lowest(s: &mut SlotState) -> Result<Option<u64>, StoreError> {
        let Some(slot) = s.free.first_set_in(FIRST_PAGE_SLOT, s.slot_count) else {
            return Ok(None);
        };
        s.free.set(slot, false)?;
        Ok(Some(slot))
    }

    /// S2: grow the file by `max(1 MiB, file_len / 16)` rounded down to
    /// whole slots, and mark the new slots free. Called with no slot free
    /// and the mutex held.
    fn grow<H: File>(&self, s: &mut SlotState, file: &H) -> Result<(), StoreError> {
        let ps = u64::from(self.page_size);
        let past = || StoreError::Invalid("the page file's length passed u64".into());
        let old = s.slot_count.checked_mul(ps).ok_or_else(past)?;
        let grow_bytes = old.checked_div(16).ok_or_else(past)?.max(GROWTH_FLOOR);
        // No allowed page size is above 1 MiB, so the floor alone is at
        // least 16 slots; a quotient of 0 would never end a retry.
        let grow_slots = grow_bytes
            .checked_div(ps)
            .filter(|g| *g > 0)
            .ok_or_else(|| StoreError::Invalid("a file growth shorter than one slot".into()))?;
        let new_count = s.slot_count.checked_add(grow_slots).ok_or_else(past)?;
        let new_len = new_count.checked_mul(ps).ok_or_else(past)?;
        // The bitmap's words are reserved before the one I/O call, so a
        // failed reservation changes nothing; a failed `set_len` then leaves
        // only clear bits past `slot_count`, which no reader can see.
        s.free.grow_to(new_count)?;
        s.pending.grow_to(new_count)?;
        s.doubt.grow_to(new_count)?;
        file.set_len(new_len).map_err(StoreError::Env)?;
        // None of the new slots is reserved, since `reserved.end` was at or
        // below the old `slot_count`.
        for slot in s.slot_count..new_count {
            s.free.set(slot, true)?;
        }
        s.slot_count = new_count;
        s.growths = s.growths.saturating_add(1);
        Ok(())
    }

    /// Allocate a slot (S-STORE §4.4: "Every page write (eviction or
    /// checkpoint) goes to a fresh slot"): the lowest free one (S1), growing
    /// the file first if none is free (S2). The slot hook fires with the
    /// slot after the mutex is released and before the slot is returned.
    ///
    /// Card A-3c-B: the mark is checked before the call, again immediately
    /// before the growth's `set_len` (§9.2 item 5) and again once the slot
    /// is taken (the call's one after-check), when it is given back on a
    /// mark.
    ///
    /// # Errors
    /// [`StoreError::Env`] (58030, 53100) if `set_len` fails;
    /// [`StoreError::OutOfMemory`] if the bitmap cannot grow: the
    /// allocator's state is then unchanged;
    /// [`StoreError::Poisoned`] if the mutex was poisoned; each raised under
    /// the allocator's mutex (fail-stop, §4.5);
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn alloc<H: File>(&self, file: &H) -> Result<u64, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let slot = {
            let mut s = self.own(self.lock())?;
            let taken = match Self::take_lowest(&mut s).map_err(|e| self.raise(e))? {
                Some(slot) => slot,
                None => {
                    // Work 5: the growth is a write, so the mark is checked
                    // immediately before it, under the allocator's mutex.
                    self.poison.check()?;
                    self.grow(&mut s, file).map_err(|e| self.raise(e))?;
                    Self::take_lowest(&mut s)
                        .map_err(|e| self.raise(e))?
                        .ok_or_else(|| {
                            StoreError::Invalid("a grown slot allocator has no free slot".into())
                        })
                        .map_err(|e| self.raise(e))?
                }
            };
            // Work 5: after the slot is taken. On a mark made meanwhile the
            // slot is free again under the same hold, and nothing was had.
            if let Err(stopped) = self.poison.check() {
                s.free.set(taken, true).map_err(|e| self.raise(e))?;
                return Err(stopped);
            }
            taken
        };
        self.fire(slot);
        Ok(slot)
    }

    /// S4: a page's home `old` is superseded, its new home written (Work 7)
    /// or its mapping removed (A-4b's free), in the epoch `e` the caller
    /// holds the gate for. S-STORE §4.4: "A slot that only the current map
    /// referenced is reusable as soon as the page's new home is written ...
    /// which a writer tells by its ref's epoch, the current one, since every
    /// image is built from content of an earlier epoch".
    ///
    /// Why `old.epoch == e` decides it: an entry's epoch is the content
    /// epoch of the bytes at that home, and image `k` holds only epoch-`≤ k`
    /// content (§1, §13 step 2), so a home whose entry carries the current
    /// epoch was written in this epoch with this epoch's content and no
    /// image references it. Every other home may be referenced by an image:
    /// it is held in doubt until [`Self::settle`].
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `old.slot` is fixed, reserved, past
    /// `slot_count` or already free, or if `old.epoch > e`; nothing changes.
    /// Card A-3c-B: each refusal is an engine invariant violation (XX000),
    /// raised under the mutex before it is released, so it poisons (test
    /// `refusals_poison`); [`StoreError::Stopped`] once a failure was
    /// marked, before anything is read or after the mutex is held.
    pub fn supersede(&self, old: Ref, e: u32) -> Result<(), StoreError> {
        self.supersede_home(old, e, Kept::Doubt)
    }

    /// [`Self::supersede`] and [`Self::supersede_mapleaf`]'s body: the four
    /// refusals, then the slot is freed if its entry's epoch is `e`, and else
    /// goes by `kept`.
    fn supersede_home(&self, old: Ref, e: u32, kept: Kept) -> Result<(), StoreError> {
        // Work 5: before.
        self.poison.check()?;
        if old.slot == 0 {
            return Ok(());
        }
        let bad = |what: &str| StoreError::Invalid(format!("superseded home {old:?}: {what}"));
        let mut s = self.own(self.lock())?;
        // Work 5: after the mutex is held.
        self.poison.check()?;
        if !is_page_slot(old.slot, &self.reserved) {
            return Err(self.raise(bad("its slot is fixed or reserved (S-STORE §4.4)")));
        }
        if old.slot >= s.slot_count {
            return Err(self.raise(bad("its slot is past slot_count")));
        }
        // Another frees this one, and may have done so by now: M5 a listed
        // home since the caller asked the list, step 6 the open's while the
        // MapLeaf stayed resident, dirty or clean. The slot may be free, or
        // another page's, so it is not looked at.
        if matches!(kept, Kept::Elsewhere) && old.epoch < e {
            return Ok(());
        }
        if s.free.get(old.slot) {
            return Err(self.raise(bad("its slot is already free")));
        }
        let free = |s: &mut SlotState| -> Result<(), StoreError> {
            // A freed slot is no longer pending either: a slot is in at
            // most one of the two sets.
            s.pending
                .set(old.slot, false)
                .map_err(|_| self.raise(bad("not a slot")))?;
            s.free
                .set(old.slot, true)
                .map_err(|_| self.raise(bad("not a slot")))
        };
        match old.epoch.cmp(&e) {
            core::cmp::Ordering::Greater => {
                Err(self.raise(bad("its epoch is above the current one")))
            }
            core::cmp::Ordering::Equal => free(&mut s),
            // S4's MapLeaf clause: a home no list names, whatever epoch its
            // ref carries.
            core::cmp::Ordering::Less => match kept {
                Kept::Never => free(&mut s),
                Kept::Elsewhere => Ok(()),
                Kept::Doubt => s
                    .doubt
                    .set(old.slot, true)
                    .map_err(|_| self.raise(bad("not a slot"))),
            },
        }
    }

    /// S4's MapLeaf clause (card A-3c-C-C, Work 5; A-3c-F2 item 3; §4.4's
    /// last paragraph: "A slot that only the current map referenced is
    /// reusable as soon as the page's new home is written ... or an eviction
    /// home of a MapLeaf that no image-record list names, whatever epoch its
    /// ref carries, since no image names one: step 2 writes each MapLeaf it
    /// changes in image `k` to a slot of its own and names every other by
    /// its image ref"): the MapLeaf's home `old` is superseded by a write of
    /// its frame in the epoch `e` the caller holds the gate for, and `listed`
    /// says whether the image-record list still names it
    /// ([`super::imagelist::ImageList::names`], read by E6 in the same hold
    /// of the MapInner's latch that set the new ref). The home is freed iff
    /// `old.epoch == e` (as [`Self::supersede`]: written in this epoch with
    /// this epoch's content, which no image references) or `!listed` (an
    /// eviction home no list names: the map phase does not name it, since it
    /// never makes a slot a map page's current home, §13 step 2, and writes
    /// each MapLeaf it changes to a slot of its own). A listed home is kept
    /// for the map phase's M5, which decides its release under that same
    /// latch, so a slot is freed once (Notes OP-C3). `listed` is `true` too for
    /// a kept home ([`super::cmap::InnerBody::kept`], card A-7b-F1), which M5
    /// frees likewise. The refusals and the
    /// poison rules are [`Self::supersede`]'s. A home that the open gave
    /// is never freed here (§4.4: "The home a MapLeaf had from the open is an
    /// image's slot, which step 6 frees"; card A-7b-E): its epoch is at most
    /// the opened image's, and every eviction home's is above it. Tests
    /// `mapleaf_home_freed`, `listed_home_kept` (`tests/ck_map.rs`),
    /// `open_home_left_to_step6` (`tests/home_race.rs`); mutants
    /// S4-MAPLEAF-NEVER, S4-MAPLEAF-IGNORES-LIST, OPEN-HOME-FREED.
    ///
    /// # Errors
    ///
    /// As [`Self::supersede`].
    pub fn supersede_mapleaf(&self, old: Ref, e: u32, listed: bool) -> Result<(), StoreError> {
        let elsewhere = listed || old.epoch <= self.opened;
        let kept = if elsewhere {
            Kept::Elsewhere
        } else {
            Kept::Never
        };
        self.supersede_home(old, e, kept)
    }

    /// A slot the image-record list recorded for a map page that the map
    /// phase rewrote (card A-3c-C-C, Work 5 and Work 6's M5; §13 step 2: "A
    /// slot the list records for a map page it rewrites leaves §4.4 item 2
    /// once the new one is written; it is reusable only if no other reference
    /// of §4.4 holds it, since it may be the page's current home, or the home
    /// that a §5.2 write of the page's frame has made and whose parent ref
    /// that write has yet to set"): the caller, holding the MapInner's latch,
    /// has decided that `slot` is neither (M5 skips the MapLeaf's current ref
    /// and a pending record's home), and this sets it free. [`Self::alloc`]
    /// may hand it out again at once. An engine invariant violation (XX000,
    /// raised under the mutex, so it poisons) if `slot` is fixed, reserved,
    /// past `slot_count`, already free or pending: the map phase releases
    /// each recorded slot once, and only a slot the list's write allocated.
    /// Tests `map_frees_rewritten_list_slot`, `mapleaf_home_freed`
    /// (`tests/ck_map.rs`); mutants MAP-LIST-SLOT-NOT-FREED,
    /// MAP-HOME-SLOT-FREED, KEPT-HOME-LOST.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] as above, nothing changing;
    /// [`StoreError::Poisoned`] if the mutex was poisoned;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn free_rewritten(&self, slot: u64) -> Result<(), StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let bad = |what: &str| {
            StoreError::Invalid(format!(
                "a rewritten map page's recorded slot {slot}: {what}"
            ))
        };
        let mut s = self.own(self.lock())?;
        // Work 5: after the mutex is held.
        self.poison.check()?;
        if !is_page_slot(slot, &self.reserved) {
            return Err(self.raise(bad("it is fixed or reserved (S-STORE §4.4)")));
        }
        if slot >= s.slot_count {
            return Err(self.raise(bad("it is past slot_count")));
        }
        if s.free.get(slot) {
            return Err(self.raise(bad("it is already free")));
        }
        if s.pending.get(slot) {
            return Err(self.raise(bad(
                "it is pending, which only step 6 frees (S-STORE §13 step 6)",
            )));
        }
        s.free
            .set(slot, true)
            .map_err(|_| self.raise(bad("not a slot")))
    }

    /// Settle the homes in doubt (card A-7b-E; S-STORE §4.4 "Homes in doubt"):
    /// free each that neither the image just built nor the one before it names,
    /// as `named` answers; step 6 frees the others in its turn. None stays in
    /// doubt.
    ///
    /// The answer is final: a home in doubt has an epoch of at most that
    /// image's, so no later image takes it.
    ///
    /// **A home in doubt may be pending**, and step 6 frees that one too. A
    /// writer replaces a page's entry first and supersedes the old home after
    /// it, and the settling and step 6 of checkpoint `k` can run between the
    /// two: image `k−1` names the slot, image `k` does not, so step 6 makes it
    /// pending, and the writer then puts it in doubt. Checkpoint `k+1` settles
    /// before its step 6, and image `k−1` is protected until that step 6
    /// (I-TWO-GEN). The writer holds the gate throughout, so no second flip,
    /// and no second step 6, falls into its window: the slot is not free yet.
    ///
    /// # Errors
    /// [`StoreError::Internal`] (XX000) if a home in doubt is free;
    /// [`StoreError::Poisoned`] if the mutex was poisoned; both raised.
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn settle(&self, named: impl Fn(u64) -> bool) -> Result<(), StoreError> {
        self.poison.check()?;
        let mut s = self.own(self.lock())?;
        self.poison.check()?;
        let mut at = s.doubt.first_set_in(0, s.slot_count);
        while let Some(slot) = at {
            if s.free.get(slot) {
                return Err(self.raise(StoreError::Internal(format!(
                    "slot {slot} is in doubt and free (S-STORE §4.4 I-FREE-SAFE)"
                ))));
            }
            s.doubt.set(slot, false).map_err(|e| self.raise(e))?;
            if !named(slot) && !s.pending.get(slot) {
                s.free.set(slot, true).map_err(|e| self.raise(e))?;
            }
            at = s.doubt.first_set_in(slot.saturating_add(1), s.slot_count);
        }
        Ok(())
    }

    /// S5 with a list in place of a bitmap, for the tests that stand in for a
    /// checkpoint (`test-hooks` only).
    ///
    /// # Errors
    /// As [`Self::release_superseded`], and [`StoreError::Invalid`], raised, for a
    /// slot listed twice or past the file.
    #[cfg(feature = "test-hooks")]
    pub fn release_step6(&self, newly_pending: &[u64]) -> Result<(), StoreError> {
        self.poison.check()?;
        let mut set = Bitmap::with_len(self.slot_count()?)?;
        for &slot in newly_pending {
            if set.get(slot) || slot >= set.len() {
                return Err(self.raise(StoreError::Invalid(format!(
                    "step 6's release: slot {slot} is listed twice, or past slot_count"
                ))));
            }
            self.own(set.set(slot, true))?;
        }
        self.release_superseded(&mut set)
    }

    /// S5: step 6's release (S-STORE §13 step 6; card A-7c). `superseded` holds
    /// the slots that image `k−1` names and image `k` does not. The slots pending
    /// since the last step 6 become free, those of `superseded` become pending,
    /// and `superseded` comes back empty: the two bitmaps change places, so no
    /// third one is needed (R-1-memory §5.2).
    ///
    /// **A pending slot may have been in doubt** ([`Self::settle`]): superseded
    /// after the step 6 that made it pending. The settling of the checkpoint that
    /// calls this ended the doubt and left the slot pending, so it is freed
    /// here, and only here. No slot this frees is still in doubt: an entry is
    /// replaced and its old home superseded in one hold of the gate, and no
    /// entry named the slot any more at the last flip (§4.4 "No current home is
    /// freed under its page"), which the settling followed.
    ///
    /// # Errors
    /// [`StoreError::Invalid`], changing nothing, if a slot of `superseded` is
    /// fixed, reserved, past the file, free or pending: an image names it, so
    /// each is an engine invariant violation (XX000); [`StoreError::OutOfMemory`]
    /// if `superseded` cannot cover the file, which others may have grown;
    /// [`StoreError::Poisoned`]; each raised. [`StoreError::Stopped`] once a
    /// failure was marked, looked at before the mutex and under it.
    pub(crate) fn release_superseded(&self, superseded: &mut Bitmap) -> Result<(), StoreError> {
        self.poison.check()?;
        let mut held = self.own(self.lock())?;
        self.poison.check()?;
        let s = &mut *held;
        let bad = |slot: u64, what: &str| {
            StoreError::Invalid(format!(
                "step 6's release: slot {slot} {what} (S-STORE §13)"
            ))
        };
        self.own(superseded.grow_to(s.slot_count))?;
        let mut at = superseded.first_set_in(0, superseded.len());
        while let Some(slot) = at {
            let wrong = if !is_page_slot(slot, &self.reserved) {
                Some("is fixed or reserved")
            } else if slot >= s.slot_count {
                Some("is past slot_count")
            } else if s.free.get(slot) {
                Some("is free")
            } else if s.pending.get(slot) {
                Some("is already pending")
            } else {
                None
            };
            if let Some(what) = wrong {
                return Err(self.raise(bad(slot, what)));
            }
            at = superseded.first_set_in(slot.saturating_add(1), superseded.len());
        }
        let mut at = s.pending.first_set_in(0, s.slot_count);
        while let Some(slot) = at {
            self.own(s.free.set(slot, true))?;
            at = s.pending.first_set_in(slot.saturating_add(1), s.slot_count);
        }
        s.pending.clear();
        core::mem::swap(&mut s.pending, superseded);
        Ok(())
    }

    /// What slot `s` is (the diagnostics of Work 4).
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the mutex was poisoned (raised: XX000).
    pub fn state(&self, s: u64) -> Result<SlotUse, StoreError> {
        let held = self.own(self.lock())?;
        Ok(if s < FIRST_PAGE_SLOT {
            SlotUse::Fixed
        } else if self.reserved.contains(&s) {
            SlotUse::Reserved
        } else if s >= held.slot_count {
            SlotUse::PastEnd
        } else if held.free.get(s) {
            SlotUse::Free
        } else if held.pending.get(s) {
            SlotUse::Pending
        } else {
            SlotUse::Used
        })
    }

    /// The file's length in slots (§4.5), which step 2's free set covers (card
    /// A-7b).
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the mutex was poisoned (raised: XX000).
    pub(crate) fn slot_count(&self) -> Result<u64, StoreError> {
        Ok(self.own(self.lock())?.slot_count)
    }

    /// The counters (the diagnostics of Work 4).
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the mutex was poisoned (raised: XX000).
    pub fn stats(&self) -> Result<SlotStats, StoreError> {
        let held = self.own(self.lock())?;
        Ok(SlotStats {
            slot_count: held.slot_count,
            free: held.free.count_ones(),
            pending: held.pending.count_ones(),
            growths: held.growths,
        })
    }

    /// Install or remove the slot hook (`test-hooks` only; Work 10).
    #[cfg(feature = "test-hooks")]
    pub fn set_hook(&self, hook: Option<SlotHook>) {
        if let Ok(mut slot) = self.hook.lock() {
            *slot = hook;
        }
    }

    /// Fire the slot hook with `slot`, if one is set (`test-hooks` only).
    fn fire(&self, slot: u64) {
        #[cfg(feature = "test-hooks")]
        {
            // Card A-3c-B, Work 7: no hook fires while its thread is
            // panicking.
            if crate::poison::thread_panicking() {
                return;
            }
            let hook = self.hook.lock().ok().and_then(|s| s.clone());
            if let Some(hook) = hook {
                hook(slot);
            }
        }
        #[cfg(not(feature = "test-hooks"))]
        let _ = slot;
    }
}

impl<P: Primitives> core::fmt::Debug for SlotAlloc<P> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        // The state is not shown: reading it takes the mutex.
        f.debug_struct("SlotAlloc")
            .field("page_size", &self.page_size)
            .field("reserved", &self.reserved)
            .finish_non_exhaustive()
    }
}
