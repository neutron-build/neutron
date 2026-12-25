//! The epoch-copy reserve (card A-3c-C-B, Work 1–4; S-STORE §5.6 "Reserve";
//! R-1-memory §4.3): the table that says what each of the reserve's frames
//! holds, the draw that takes a free frame, the claim that writes the oldest
//! epoch copy to a fresh slot and lists its record so that its frame can be
//! reused, and the install that makes a drawn or claimed frame a page's epoch
//! copy. The frames are card A-3c-C's, set apart at construction
//! (BUF-RESERVE-APART, the module doc of `buf`): the reserve's index `i` is
//! the pool's frame `N + i`, with `N = F − R_EPOCH`.
//!
//! Invariants owned here, each rule quoting S-STORE §5.6 "Reserve" or
//! R-1-memory §4.3:
//! - **A leaf lock.** Under the reserve's one facade mutex nothing is
//!   latched (not even with a try), no hook fires, nothing is read or
//!   written, nothing waits: a thread under it touches the table's own
//!   arrays and the poison mark, "one atomic store that takes no lock"
//!   (§9.2 item 1), and nothing else. The reserve's mutex is never held with
//!   the image-record list's, nor with the gate's.
//! - **At most one copy per key** (§5.6 "When it copies": "a page has one
//!   epoch copy"): the index, a chain per bucket of `next_power_of_two(2R)`
//!   heads by [`ImageKey::hash64`], holds a key once, in a `Copy` or a
//!   `Claiming` slot, and [`ReserveFrame::install`] refuses a key it holds.
//!   The copies form a doubly linked list in install order, `oldest` first.
//!   Test `reserve_table`; mutant INSTALL-OVER-COPY.
//! - **The draw never waits** ("`write_guard` draws a frame from the reserve
//!   with `try_latch` too, passing over one whose latch is not free, so the
//!   draw never waits, and a reserve whose free frames are all latched counts
//!   as exhausted"): [`Pool::reserve_draw`], DR1–DR4, whose re-check under the
//!   mutex finds a frame taken meanwhile and passes on. Tests
//!   `reserve_table`, `reserve_draw_stale`; mutants DRAW-NO-RECHECK,
//!   DRAW-TAKES-COPY.
//! - **The claim never waits, and takes the oldest copy** ("dirty-evicts the
//!   oldest epoch copy it can claim ... claims a copy with `try_latch` ...
//!   moves to the next-oldest copy if that latch is not free ... re-checks
//!   under it that the frame is still the epoch copy it chose"):
//!   [`Pool::reserve_claim`], K1–K11. Test `reserve_table`; mutants
//!   CLAIM-NOT-OLDEST, CLAIM-NO-RECHECK (this card's evidence for S-STORE's
//!   EXHAUST-DOUBLE-EVICT).
//! - **A claimed copy stays findable until its record is in the list**
//!   ("Until that record is in the list, the claimed copy stays findable as
//!   its page's epoch copy, latched by the claim ...: the claim appends the
//!   record before it makes the copy unfindable, so that at every instant the
//!   page's epoch-`k` content is in a copy that a lookup finds or in a
//!   record"): K6 takes the copy out of the copies' list and leaves it in the
//!   index as `Claiming`; K10, after the append, makes it `Taken` and removes
//!   the entry. Tests `claim_record_under_latch`, `claim_stale_candidate`;
//!   mutants CLAIM-RECORD-AFTER-RELEASE (IMAGE-RECORD-AFTER-RELEASE),
//!   CLAIM-NOT-REGISTERED, CLAIM-UNLINK-BEFORE-RECORD.
//! - **No thread returns a frame to the reserve while it holds the frame's
//!   latch** (§5.6: "so a reserve frame's latch is held only by such a
//!   re-check or by a draw, briefly and waiting on nothing"): a frame goes
//!   back as `Detached` under the mutex, then its latch is released, then it
//!   becomes `Free`. A slot a draw is re-checking stays `Free` only while
//!   that draw holds its latch, so a second draw passes it on.
//! - **The claim depth is 1** (R-1-memory §4.3): a draw or a claim latches one
//!   frame, and "nothing a draw or claim does while it holds its frame's
//!   latch draws or claims another". A claim "takes no map latch and calls no
//!   `write_guard`", because it records into the image-record list.
//! - **Neither blocks, and a pass that finds nothing starts again** ("A draw
//!   and a claim each try every candidate once, and a candidate latched when
//!   tried may be free a moment later, so a pass of both may find no frame:
//!   the writer then starts again from the draw, and neither ever blocks"):
//!   [`Pool::reserve_acquire`].
//! - **Allocated at construction, never after** (§5.7: "reserved at open
//!   (R-1), so a checkpoint allocates none of it"; BUF-FIXED): the two arrays
//!   are made through the allocation seam in the write-back constructors, and
//!   nothing here allocates but an error's message.
//! - **Fail-stop** (card A-3c-B; S-STORE §9.2): the draw and the claim, the
//!   two acquisitions, check the mark before anything and again in the hold
//!   of the mutex that takes the slot, and give the latch back on one; every
//!   error of the claim from K6 on is raised with [`Context::Operation`]
//!   before the latch is released, and [`ReserveFrame::install`]'s refusal
//!   before the latch is released.
//!   The three diagnostics are reports, not checked against the mark; their
//!   errors are raised. Nothing here waits on a condition variable.
//!
//! Tests `reserve_table`, `claim_record_under_latch`, `claim_stale_candidate`,
//! `reserve_draw_stale`.

use core::fmt;

use nucleus_env::File;

use super::alloc::{AllocSeam, boxed_slice};
use super::frame::{FrameId, LatchExclusive};
use super::imagelist::{ImageKey, InFlight};
use super::key::PageKey;
use super::pool::{HookPoint, Pool};
use super::sizing::PoolSizing;
use super::sync::{Mutex, MutexGuard, Primitives, StdPrimitives};
use super::wb::NO_KEY;
use crate::meta::Ref;
use crate::page;
use crate::poison::Context;
use crate::store::StoreError;

/// What one reserve frame holds (Work 1). The five states partition the
/// reserve's slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotState {
    /// On no page's account: the next draw may take it.
    Free,
    /// A page's epoch copy, among the copies in install order.
    Copy {
        /// The page copied, as the image-record list keys it.
        key: ImageKey,
        /// The content epoch of the bytes: the epoch the page was in when it
        /// was copied (§5.6 "When it copies").
        content_epoch: u32,
        /// The install's sequence number: the copies' order.
        seq: u64,
    },
    /// A copy a claim has latched and taken out of the list, still in the
    /// index until its record is in the image-record list (S-STORE §5.6
    /// "Reserve": "the claim appends the record before it makes the copy
    /// unfindable").
    Claiming {
        /// The page copied.
        key: ImageKey,
        /// The content epoch of the bytes.
        content_epoch: u32,
        /// The install's sequence number.
        seq: u64,
    },
    /// Drawn or claimed with its latch held by its caller: no page's copy
    /// until the install.
    Taken,
    /// Out of use while its latch is still held, on its way back to `Free`
    /// ("No thread returns a frame to the reserve while it holds the frame's
    /// latch").
    Detached,
}

/// One slot of the table (Work 1): the frame's state, its link in its
/// bucket's chain and its two links in the copies' list.
#[derive(Debug, Clone, Copy)]
struct RSlot {
    /// What the frame holds.
    state: SlotState,
    /// The next indexed slot of this slot's bucket.
    next_in_bucket: Option<u32>,
    /// The copy installed before this one.
    older: Option<u32>,
    /// The copy installed after this one.
    newer: Option<u32>,
}

impl RSlot {
    /// A `Free` slot on no chain.
    const FREE: RSlot = RSlot {
        state: SlotState::Free,
        next_in_bucket: None,
        older: None,
        newer: None,
    };
}

/// The table under the reserve's mutex (Work 1): all of it, and nothing that
/// latches, fires, reads a file or waits.
struct ReserveState {
    /// One slot per reserve frame, by reserve index.
    slots: Box<[RSlot]>,
    /// The index's bucket heads: a slot's reserve index, `None` for none.
    buckets: Box<[Option<u32>]>,
    /// The oldest copy, the first installed.
    oldest: Option<u32>,
    /// The newest copy, the last installed.
    newest: Option<u32>,
    /// The sequence number the next install takes.
    next_seq: u64,
    /// `buckets.len() − 1`: the hash's mask.
    mask: u64,
}

impl ReserveState {
    /// A link of the table that does not name a slot the table holds: an
    /// engine invariant violation (§9.2: XX000).
    fn broken(what: &str) -> StoreError {
        StoreError::Internal(format!("the epoch-copy reserve's table is broken: {what}"))
    }

    /// Reserve index `i` as an index into the slots.
    fn at(i: u32) -> Result<usize, StoreError> {
        usize::try_from(i).map_err(|_| Self::broken("a reserve index past usize"))
    }

    /// Slot `i`.
    fn slot(&self, i: u32) -> Result<&RSlot, StoreError> {
        self.slots
            .get(Self::at(i)?)
            .ok_or_else(|| Self::broken("a reserve index out of range"))
    }

    /// Slot `i`, to change.
    fn slot_mut(&mut self, i: u32) -> Result<&mut RSlot, StoreError> {
        self.slots
            .get_mut(Self::at(i)?)
            .ok_or_else(|| Self::broken("a reserve index out of range"))
    }

    /// The bucket `key` hashes to.
    fn bucket(&self, key: ImageKey) -> Result<usize, StoreError> {
        usize::try_from(key.hash64() & self.mask).map_err(|_| Self::broken("a bucket past usize"))
    }

    /// The head of `key`'s bucket.
    fn head(&self, key: ImageKey) -> Result<Option<u32>, StoreError> {
        self.buckets
            .get(self.bucket(key)?)
            .copied()
            .ok_or_else(|| Self::broken("a bucket out of range"))
    }

    /// Set the head of `key`'s bucket.
    fn set_head(&mut self, key: ImageKey, head: Option<u32>) -> Result<(), StoreError> {
        let b = self.bucket(key)?;
        let place = self
            .buckets
            .get_mut(b)
            .ok_or_else(|| Self::broken("a bucket out of range"))?;
        *place = head;
        Ok(())
    }

    /// The slot the index holds for `key`, if it holds one: a `Copy` or a
    /// `Claiming` one. A chain holds one link per indexed slot, so more links
    /// than slots is a cycle, which stops here rather than loops.
    fn find(&self, key: ImageKey) -> Result<Option<u32>, StoreError> {
        let mut cur = self.head(key)?;
        for _ in 0..=self.slots.len() {
            match cur {
                None => return Ok(None),
                Some(i) => {
                    let slot = self.slot(i)?;
                    let holds = matches!(
                        slot.state,
                        SlotState::Copy { key: k, .. } | SlotState::Claiming { key: k, .. }
                            if k == key
                    );
                    if holds {
                        return Ok(Some(i));
                    }
                    cur = slot.next_in_bucket;
                }
            }
        }
        Err(Self::broken("a bucket chain with more links than slots"))
    }

    /// Put slot `i`, which holds `key`, at the head of `key`'s bucket.
    fn index_insert(&mut self, key: ImageKey, i: u32) -> Result<(), StoreError> {
        let old = self.head(key)?;
        self.slot_mut(i)?.next_in_bucket = old;
        self.set_head(key, Some(i))
    }

    /// Take slot `i` out of `key`'s bucket: the entry named this slot.
    fn index_remove(&mut self, key: ImageKey, i: u32) -> Result<(), StoreError> {
        let mut cur = self.head(key)?;
        let mut prev: Option<u32> = None;
        for _ in 0..=self.slots.len() {
            match cur {
                Some(j) if j == i => break,
                Some(j) => {
                    prev = Some(j);
                    cur = self.slot(j)?.next_in_bucket;
                }
                None => {
                    return Err(Self::broken("an index entry that is not in its bucket"));
                }
            }
        }
        let next = self.slot(i)?.next_in_bucket;
        match prev {
            None => self.set_head(key, next)?,
            Some(p) => self.slot_mut(p)?.next_in_bucket = next,
        }
        self.slot_mut(i)?.next_in_bucket = None;
        Ok(())
    }

    /// Link slot `i` as the newest copy.
    fn link_newest(&mut self, i: u32) -> Result<(), StoreError> {
        self.slot_mut(i)?.older = self.newest;
        self.slot_mut(i)?.newer = None;
        match self.newest {
            None => self.oldest = Some(i),
            Some(n) => self.slot_mut(n)?.newer = Some(i),
        }
        self.newest = Some(i);
        Ok(())
    }

    /// Take slot `i` out of the copies' list.
    fn unlink(&mut self, i: u32) -> Result<(), StoreError> {
        let (older, newer) = {
            let s = self.slot(i)?;
            (s.older, s.newer)
        };
        match older {
            None => self.oldest = newer,
            Some(o) => self.slot_mut(o)?.newer = newer,
        }
        match newer {
            None => self.newest = older,
            Some(n) => self.slot_mut(n)?.older = older,
        }
        let s = self.slot_mut(i)?;
        s.older = None;
        s.newer = None;
        Ok(())
    }

    /// K2's choice: the oldest `Copy` whose `seq` is above `last`, walking
    /// from `oldest`; its index, key, `seq` and content epoch.
    fn oldest_after(
        &self,
        last: Option<u64>,
    ) -> Result<Option<(u32, ImageKey, u64, u32)>, StoreError> {
        let mut cur = self.oldest;
        for _ in 0..=self.slots.len() {
            match cur {
                None => return Ok(None),
                Some(i) => {
                    let s = self.slot(i)?;
                    match s.state {
                        SlotState::Copy {
                            key,
                            content_epoch,
                            seq,
                        } if last.is_none_or(|l| seq > l) => {
                            return Ok(Some((i, key, seq, content_epoch)));
                        }
                        // Only copies are linked.
                        SlotState::Copy { .. } => {}
                        _ => {
                            return Err(Self::broken(
                                "a slot that is no copy is in the copies' list",
                            ));
                        }
                    }
                    cur = s.newer;
                }
            }
        }
        Err(Self::broken("a copies' list with more links than slots"))
    }
}

/// The epoch-copy reserve's table (card A-3c-C-B, Work 1; §5.6 "Reserve"),
/// under one facade mutex that is a leaf (the module doc's first rule).
pub(crate) struct Reserve<P: Primitives> {
    /// The table, under its mutex.
    state: Mutex<P, ReserveState>,
}

impl<P: Primitives> Reserve<P> {
    /// Build the table of a pool with `sizing` (Work 1; §5.7: "reserved at
    /// open (R-1)"): `R_EPOCH` slots and an index of `next_power_of_two(2R)`
    /// bucket heads, each through a seam of its own whose flag is clear, the
    /// pool not existing yet. Nothing here marks (card A-3c-B, Work 3.7).
    ///
    /// # Errors
    ///
    /// [`StoreError::OutOfMemory`] (53200) if an allocation fails;
    /// [`StoreError::Invalid`] if a size does not fit this target.
    pub(crate) fn new(sizing: &PoolSizing) -> Result<Reserve<P>, StoreError> {
        let seam: AllocSeam<P> = AllocSeam::new();
        let invalid = |what: &str| StoreError::Invalid(format!("epoch-copy reserve: {what}"));
        let slots = usize::try_from(sizing.r_epoch)
            .map_err(|_| invalid("R_EPOCH is not a frame count this build takes"))?;
        let heads = slots
            .checked_mul(2)
            .and_then(|twice| twice.checked_next_power_of_two())
            .ok_or_else(|| invalid("a bucket count past usize"))?;
        let slots = boxed_slice(slots, RSlot::FREE, &seam)?;
        let buckets = boxed_slice(heads, None, &seam)?;
        // `heads` is a power of two, so the mask is exact.
        let mask = u64::try_from(
            heads
                .checked_sub(1)
                .ok_or_else(|| invalid("a bucket count of 0"))?,
        )
        .map_err(|_| invalid("a bucket count past u64"))?;
        Ok(Reserve {
            state: Mutex::new(ReserveState {
                slots,
                buckets,
                oldest: None,
                newest: None,
                next_seq: 0,
                mask,
            }),
        })
    }
}

/// The reserve's counters (card A-3c-C-B, Work 4; a report, which
/// [`Pool::reserve_info`] answers and may be stale once returned).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReserveInfo {
    /// `R_EPOCH`, the reserve's frame count.
    pub frames: u32,
    /// Slots that are `Free`.
    pub free: u32,
    /// Slots that hold a copy.
    pub copies: u32,
    /// Slots a draw or a claim holds, a copy being claimed included.
    pub taken: u32,
    /// Slots on their way back to `Free`.
    pub detached: u32,
}

/// What one reserve frame holds (card A-3c-C-B, Work 4), as
/// [`Pool::reserve_slot`] reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReserveSlotInfo {
    /// On no page's account.
    Free,
    /// A page's epoch copy, among the copies.
    Copy {
        /// The page copied.
        key: ImageKey,
        /// The content epoch of the copy's bytes.
        content_epoch: u32,
        /// The install's sequence number.
        seq: u64,
    },
    /// A copy a claim has latched and not yet recorded.
    Claiming {
        /// The page copied.
        key: ImageKey,
        /// The content epoch of the copy's bytes.
        content_epoch: u32,
        /// The install's sequence number.
        seq: u64,
    },
    /// Drawn or claimed, its latch held by its caller.
    Taken,
    /// Out of use while its latch is still held.
    Detached,
}

/// The first field of a [`ReserveFrame`] (card A-3c-C-B, Work 2): when the
/// frame is dropped unconsumed, the slot becomes `Detached` under the
/// reserve's mutex, before the latch (the field after the pool) is released.
/// "No thread returns a frame to the reserve while it holds the frame's
/// latch" (§5.6).
struct DetachOnDrop<'p, H: File, P: Primitives> {
    /// The pool.
    pool: &'p Pool<H, P>,
    /// The reserve index.
    index: u32,
}

impl<H: File, P: Primitives> Drop for DetachOnDrop<'_, H, P> {
    /// `Detached`, out of the copies' list and the index. An error was raised
    /// and goes no further, so the broadcast is made here (card A-4c-F1): the
    /// frame's latch is still held, and a broadcast takes no latch.
    fn drop(&mut self) {
        if self.pool.reserve_detach(self.index).is_err() {
            self.pool.broadcast();
        }
    }
}

/// The last field of a [`ReserveFrame`] (card A-3c-C-B, Work 2): once the
/// latch is released it fires `ReserveUnlatched`, then makes the slot `Free`
/// under the reserve's mutex.
struct FreeOnDrop<'p, H: File, P: Primitives> {
    /// The pool.
    pool: &'p Pool<H, P>,
    /// The reserve index.
    index: u32,
}

impl<H: File, P: Primitives> Drop for FreeOnDrop<'_, H, P> {
    /// `ReserveUnlatched`, then `Free`; the broadcast after an error, as
    /// [`DetachOnDrop`]'s.
    fn drop(&mut self) {
        self.pool.fire_wb(
            HookPoint::ReserveUnlatched,
            NO_KEY,
            self.pool.reserve_id(self.index),
        );
        if self.pool.reserve_free(self.index).is_err() {
            self.pool.broadcast();
        }
    }
}

/// A reserve frame in state `Taken`, owned by its caller with its exclusive
/// latch held (card A-3c-C-B, Work 2; S-STORE §5.6 "Reserve"): what
/// [`Pool::reserve_draw`] and [`Pool::reserve_claim`] answer and
/// [`Pool::reserve_acquire`] hands on. The caller either installs a page's
/// epoch copy into it, under the latch of the page it preserves, or releases
/// it unused; dropped with neither, it is released unused. Its fields drop in
/// the release's order: `Detached`, the latch, `ReserveUnlatched`, then
/// `Free`.
pub struct ReserveFrame<'p, H: File, P: Primitives = StdPrimitives> {
    // Declared first, so it drops first: the slot leaves use before the latch
    // is let go.
    detach: DetachOnDrop<'p, H, P>,
    /// The reserve index.
    index: u32,
    /// The pool.
    pool: &'p Pool<H, P>,
    /// The frame's exclusive latch, from the draw or the claim.
    held: LatchExclusive<'p, H, P>,
    // Declared after the latch, so it drops after it.
    free: FreeOnDrop<'p, H, P>,
}

impl<'p, H: File, P: Primitives> ReserveFrame<'p, H, P> {
    /// A frame `index` of `pool` under `held`, its exclusive latch, which the
    /// caller made `Taken`.
    fn taken(
        pool: &'p Pool<H, P>,
        index: u32,
        held: LatchExclusive<'p, H, P>,
    ) -> ReserveFrame<'p, H, P> {
        ReserveFrame {
            detach: DetachOnDrop { pool, index },
            index,
            pool,
            held,
            free: FreeOnDrop { pool, index },
        }
    }

    /// The frame's reserve index: the `i` of [`Pool::reserve_frame`], so the
    /// frame is `N + i`.
    pub fn index(&self) -> u32 {
        self.index
    }

    /// The frame (§5.6: one of the `R_EPOCH` reserve's).
    pub fn frame(&self) -> FrameId {
        self.pool.reserve_id(self.index)
    }

    /// The frame's bytes: an epoch copy's once installed, until then whatever
    /// the frame last held.
    pub fn bytes(&self) -> &[u8] {
        &self.held.bytes
    }

    /// The frame's bytes, to copy a page into (§5.6 "When it copies": "it
    /// first copies the bytes into an epoch-copy frame").
    pub fn bytes_mut(&mut self) -> &mut [u8] {
        &mut self.held.bytes
    }

    /// Make the frame the epoch copy of `key`'s page, whose content epoch is
    /// `content_epoch` (card A-3c-C-B, Work 2; §5.6 "Reserve": "The copy's
    /// install is under the latch of the page it preserves", so the caller
    /// holds that page's latch): under the reserve's mutex the slot becomes
    /// `Copy { key, content_epoch, seq }` with the next sequence number,
    /// linked as the newest copy and indexed, unless the index already holds
    /// `key` ("a page has one epoch copy"), which is refused before the latch
    /// is released. Then the latch is released and `ReserveUnlatched` fires.
    /// A refused frame goes back to the reserve as a dropped one does.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`], raised, if `key` already has a copy, if the
    /// sequence number passed `u64`, or if the table is broken (each an
    /// engine invariant violation, XX000);
    /// [`StoreError::Poisoned`], raised, if a mutex was poisoned.
    pub fn install(self, key: ImageKey, content_epoch: u32) -> Result<(), StoreError> {
        let Self {
            detach,
            index,
            pool,
            held,
            free,
        } = self;
        let out = pool.reserve_install(index, key, content_epoch);
        if out.is_err() {
            // The refusal was raised under the mutex; the frame now goes back
            // as one dropped unconsumed does.
            drop(detach);
            drop(held);
            drop(free);
            return out;
        }
        // The slot is a copy, not free: both halves of a release are spent.
        core::mem::forget(detach);
        core::mem::forget(free);
        pool.reserve_unlatch(index, held)
    }

    /// Give the frame back to the reserve unused (card A-3c-C-B, Work 2):
    /// `Detached` under the mutex, the latch released, `ReserveUnlatched`,
    /// then `Free` under the mutex ("No thread returns a frame to the reserve
    /// while it holds the frame's latch"). An error of a step is raised, and
    /// the steps go on.
    pub fn release_unused(self) {
        // Each field is dropped where the release needs it.
        let Self {
            detach, held, free, ..
        } = self;
        drop(detach);
        drop(held);
        drop(free);
    }
}

impl<H: File, P: Primitives> fmt::Debug for ReserveFrame<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReserveFrame")
            .field("index", &self.index)
            .field("frame", &self.frame())
            .finish()
    }
}

/// K3's page of a copy's key, as the pool keys the page (§5.1, §13 step 2):
/// `Lpid(x)` for `Lpid(x)` and the MapLeaf at `index` for a map key at the
/// leaf level. A map key at another level is no page's copy ("It never
/// copies a MapInner", §5.6 "When it copies"): a reserve that holds one is an
/// engine invariant violation.
fn page_of(key: ImageKey) -> Result<PageKey, StoreError> {
    match key {
        ImageKey::Lpid(x) => Ok(PageKey::Lpid(x)),
        ImageKey::Map { level: 0, index } => Ok(PageKey::MapLeaf(index)),
        ImageKey::Map { level, index } => Err(StoreError::Internal(format!(
            "the epoch-copy reserve holds a copy of the map page at level {level}, index {index}, \
             and a MapInner is never copied (S-STORE §5.6)"
        ))),
    }
}

/// What K2 chose and K6 made `Claiming`: the slot and its copy.
struct Chosen {
    /// The reserve index.
    index: u32,
    /// The page copied.
    key: ImageKey,
    /// The copy's content epoch.
    content_epoch: u32,
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// The pool's reserve, or the refusal of a pool built with [`Pool::new`]
    /// (Notes OP-8), raised.
    fn epoch_reserve(&self) -> Result<&Reserve<P>, StoreError> {
        Ok(&self.writeback()?.reserve)
    }

    /// The reserve's mutex, held: not checked against the mark, since an
    /// acquisition checks the mark itself on either side of the hold that
    /// takes a slot, and the diagnostics are reports. A mutex a panic
    /// poisoned is raised as an operation's.
    fn reserve_lock(&self) -> Result<MutexGuard<'_, P, ReserveState>, StoreError> {
        self.epoch_reserve()?
            .state
            .lock()
            .map_err(|e| self.raise(e, Context::Operation))
    }

    /// The pool's frame of the reserve's index `index`, which is below the
    /// reserve's frame count: `N + index`.
    pub(crate) fn reserve_id(&self, index: u32) -> FrameId {
        let frames = self.reserve_frames();
        FrameId(frames.start.saturating_add(index))
    }

    /// How many frames the reserve has, `R_EPOCH`: 0 in a pool built with
    /// [`Pool::new`].
    fn reserve_len(&self) -> u32 {
        let frames = self.reserve_frames();
        frames.end.saturating_sub(frames.start)
    }

    /// Make slot `index` `Detached` under the reserve's mutex, out of the
    /// copies' list and of the index if it was in either: the first step of a
    /// frame's return, made while its latch is still held. The slot may be
    /// `Taken` (a drawn or claimed frame given back) or a `Copy` (a copy step
    /// 2 wrote, unlinked by this).
    pub(crate) fn reserve_detach(&self, index: u32) -> Result<(), StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let mut s = self.reserve_lock()?;
        let was = s.slot(index).map_err(raise)?.state;
        match was {
            SlotState::Taken => {}
            SlotState::Copy { key, .. } => {
                s.unlink(index).map_err(raise)?;
                s.index_remove(key, index).map_err(raise)?;
            }
            _ => {
                return Err(raise(ReserveState::broken(
                    "a slot set apart for return that is neither Taken nor a copy",
                )));
            }
        }
        s.slot_mut(index).map_err(raise)?.state = SlotState::Detached;
        Ok(())
    }

    /// Make slot `index` `Free` under the reserve's mutex: the last step of a
    /// frame's return, made once its latch is released. A slot that is not
    /// `Detached` is an engine invariant violation, raised (XX000).
    pub(crate) fn reserve_free(&self, index: u32) -> Result<(), StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let mut s = self.reserve_lock()?;
        if !matches!(s.slot(index).map_err(raise)?.state, SlotState::Detached) {
            return Err(raise(ReserveState::broken(
                "a slot made free that is not Detached",
            )));
        }
        s.slot_mut(index).map_err(raise)?.state = SlotState::Free;
        Ok(())
    }

    /// Set slot `index`'s state to `Detached` or `Free`, whatever it was: fault
    /// injection for a state no caller can reach (card A-4c-F1; test
    /// `drop_marks_reach`; `test-hooks` only).
    ///
    /// # Errors
    /// [`StoreError::Internal`], raised, if there is no such slot.
    #[cfg(feature = "test-hooks")]
    pub fn force_reserve_slot(&self, index: u32, detached: bool) -> Result<(), StoreError> {
        let mut s = self.reserve_lock()?;
        let slot = s.slot_mut(index).map_err(|e| self.raise_own(e))?;
        slot.state = if detached {
            SlotState::Detached
        } else {
            SlotState::Free
        };
        Ok(())
    }

    /// Release a reserve frame's latch and fire `ReserveUnlatched` (card
    /// A-3c-C-B, Work 2 and Work 6): the second step of a return, or the end
    /// of an install.
    pub(crate) fn reserve_unlatch(
        &self,
        index: u32,
        held: LatchExclusive<'_, H, P>,
    ) -> Result<(), StoreError> {
        if let Err(e) = held.release() {
            return Err(self.raise_own(e));
        }
        self.fire_wb(HookPoint::ReserveUnlatched, NO_KEY, self.reserve_id(index));
        Ok(())
    }

    /// The copy slot `index` holds, if it holds the epoch copy of an LPID
    /// page: the LPID and the copy's content epoch (card A-3c-C-B, Work 6's
    /// D2, which reads it under the slot's latch, so that it cannot change
    /// meanwhile). A map page's copy answers `None`: it is the map phase's
    /// (A-3c-C-C).
    pub(crate) fn reserve_lpid_copy(&self, index: u32) -> Result<Option<(u64, u32)>, StoreError> {
        let s = self.reserve_lock()?;
        Ok(match s.slot(index).map_err(|e| self.raise_own(e))?.state {
            SlotState::Copy {
                key: ImageKey::Lpid(x),
                content_epoch,
                ..
            } => Some((x, content_epoch)),
            _ => None,
        })
    }

    /// [`ReserveFrame::install`]'s change under the reserve's mutex: slot
    /// `index`, which is `Taken`, becomes the newest copy of `key`, indexed;
    /// a key the index already holds is refused, raised before the mutex, and
    /// so the caller's latch, is released.
    fn reserve_install(
        &self,
        index: u32,
        key: ImageKey,
        content_epoch: u32,
    ) -> Result<(), StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let mut s = self.reserve_lock()?;
        if s.find(key).map_err(raise)?.is_some() {
            return Err(raise(StoreError::Internal(format!(
                "an install of a second epoch copy of {key:?} (S-STORE §5.6: a page has one epoch \
                 copy)"
            ))));
        }
        if !matches!(s.slot(index).map_err(raise)?.state, SlotState::Taken) {
            return Err(raise(ReserveState::broken(
                "an install into a slot that is not Taken",
            )));
        }
        let seq = s.next_seq;
        s.next_seq = seq.checked_add(1).ok_or_else(|| {
            raise(StoreError::Internal(
                "the epoch-copy reserve's install count passed u64".into(),
            ))
        })?;
        s.slot_mut(index).map_err(raise)?.state = SlotState::Copy {
            key,
            content_epoch,
            seq,
        };
        s.index_insert(key, index).map_err(raise)?;
        s.link_newest(index).map_err(raise)?;
        Ok(())
    }

    /// The draw (card A-3c-C-B, Work 3.1; S-STORE §5.6 "Reserve": "`write_guard`
    /// draws a frame from the reserve with `try_latch` too, passing over one
    /// whose latch is not free, so the draw never waits, and a reserve whose
    /// free frames are all latched counts as exhausted"), for `write_guard`
    /// (A-7a); S3 at card A-3c-C-B:
    /// - **DR1.** The mark is checked.
    /// - **DR2.** For each reserve index ascending: under the mutex a slot
    ///   that is not `Free` is passed; the mutex is let go;
    ///   [`HookPoint::DrawCandidate`] fires; the frame's latch is tried, and
    ///   a refused one is passed.
    /// - **DR3.** A granted latch fires [`HookPoint::ReserveLatched`]; under
    ///   the mutex the slot is re-checked `Free` (else the latch is released
    ///   and the draw passes on) and, unless the mark was made meanwhile, made
    ///   `Taken`; the frame is answered.
    /// - **DR4.** No index left answers `Ok(None)`: the reserve is exhausted.
    ///
    /// The caller may hold a page's latch: the draw blocks on nothing.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] on a pool built with [`Pool::new`], raised;
    /// [`StoreError::Poisoned`] if the mutex or the latch was poisoned,
    /// raised; [`StoreError::Stopped`] once a failure was marked.
    pub fn reserve_draw(&self) -> Result<Option<ReserveFrame<'_, H, P>>, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        // DR1.
        self.poison.check()?;
        self.epoch_reserve().map_err(raise)?;
        // DR2.
        for i in 0..self.reserve_len() {
            let free = {
                let s = self.reserve_lock()?;
                matches!(s.slot(i).map_err(raise)?.state, SlotState::Free)
            };
            if !free {
                continue;
            }
            let f = self.reserve_id(i);
            self.fire_wb(HookPoint::DrawCandidate, NO_KEY, f);
            let tried = self.own(
                self.latch(f)
                    .and_then(|l| l.try_exclusive(self, (NO_KEY, f))),
            )?;
            let Some(held) = tried else {
                continue;
            };
            // DR3.
            self.fire_wb(HookPoint::ReserveLatched, NO_KEY, f);
            let mut s = self.reserve_lock()?;
            let still_free = matches!(s.slot(i).map_err(raise)?.state, SlotState::Free);
            let marked = self.poison.class();
            if still_free && marked.is_none() {
                s.slot_mut(i).map_err(raise)?.state = SlotState::Taken;
            }
            drop(s);
            if still_free {
                if let Some(class) = marked {
                    // Work 5's after-check: the slot was left as it was.
                    drop(held);
                    self.fire_wb(HookPoint::ReserveUnlatched, NO_KEY, f);
                    return Err(StoreError::Stopped(class));
                }
                return Ok(Some(ReserveFrame::taken(self, i, held)));
            }
            // Stale: the frame was taken between the look and the latch.
            drop(held);
            self.fire_wb(HookPoint::ReserveUnlatched, NO_KEY, f);
        }
        // DR4.
        Ok(None)
    }

    /// The claim (card A-3c-C-B, Work 3.2; S-STORE §5.6 "Reserve": "When the
    /// reserve is exhausted, `write_guard` dirty-evicts the oldest epoch copy
    /// it can claim (§5.2) and reuses its frame. It claims a copy with
    /// `try_latch` on the frame's latch, never a blocking acquire (§5.2), and
    /// moves to the next-oldest copy if that latch is not free, so two writers
    /// never evict the same copy. A claim that wins a copy's latch re-checks
    /// under it that the frame is still the epoch copy it chose, and moves to
    /// the next-oldest copy if not, since its candidate may be stale: another
    /// claim may have reused the frame, or step 2's map phase may have
    /// detached the copy and returned the frame to the reserve (§13 step 2).
    /// ... The claim writes the copy to a fresh slot and appends its record to
    /// the image-record list (§13 step 2) before it releases the copy's latch.
    /// ... It takes no map latch and calls no `write_guard`"), for
    /// `write_guard` (A-7a); S3 at card A-3c-C-B. K1–K11 are the module doc's
    /// rules in their order; the frame answered is `Taken`, still latched,
    /// for its caller to install into or to release.
    ///
    /// The caller may hold a page's latch: the claim blocks on nothing.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] on a pool built with [`Pool::new`], raised;
    /// [`StoreError::Internal`] where K8's header check or the list refuses,
    /// or the reserve holds a copy of a map page that is no MapLeaf, each an
    /// engine invariant violation raised before the latch is released;
    /// [`StoreError::Env`] (58030) if the write fails, raised as an
    /// operation's; [`StoreError::OutOfMemory`] if the slot allocator cannot
    /// grow; [`StoreError::Poisoned`] if a mutex or the latch was poisoned;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn reserve_claim(&self) -> Result<Option<ReserveFrame<'_, H, P>>, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        // K1.
        self.poison.check()?;
        self.epoch_reserve().map_err(raise)?;
        let mut last: Option<u64> = None;
        // K2–K5, until a latched frame is still the copy K2 chose.
        let chosen = loop {
            let cand = self.reserve_lock()?.oldest_after(last).map_err(raise)?;
            // No copy is left to claim.
            let Some((index, key, seq, content_epoch)) = cand else {
                return Ok(None);
            };
            let f = self.reserve_id(index);
            // K3.
            let page = page_of(key).map_err(raise)?;
            self.fire_wb(HookPoint::ClaimCandidate, page, f);
            // K4.
            let tried = self.own(
                self.latch(f)
                    .and_then(|l| l.try_exclusive(self, (NO_KEY, f))),
            )?;
            let Some(held) = tried else {
                last = Some(seq);
                continue;
            };
            // K5.
            self.fire_wb(HookPoint::ReserveLatched, NO_KEY, f);
            self.fire_wb(HookPoint::ClaimLatched, page, f);
            let mut s = self.reserve_lock()?;
            let still_copy = matches!(
                s.slot(index).map_err(raise)?.state,
                SlotState::Copy { key: k, seq: q, .. } if k == key && q == seq
            );
            let marked = self.poison.class();
            if still_copy && marked.is_none() {
                // K6: out of the copies' list, kept in the index.
                s.slot_mut(index).map_err(raise)?.state = SlotState::Claiming {
                    key,
                    content_epoch,
                    seq,
                };
                s.unlink(index).map_err(raise)?;
            }
            drop(s);
            if still_copy {
                if let Some(class) = marked {
                    // Work 5's after-check: the copy was left as it was.
                    drop(held);
                    self.fire_wb(HookPoint::ReserveUnlatched, NO_KEY, f);
                    return Err(StoreError::Stopped(class));
                }
                break (
                    Chosen {
                        index,
                        key,
                        content_epoch,
                    },
                    page,
                    f,
                    held,
                );
            }
            // Stale: another claim reused the frame, or step 2's map phase
            // detached the copy. The next-oldest one is tried.
            drop(held);
            self.fire_wb(HookPoint::ReserveUnlatched, NO_KEY, f);
            last = Some(seq);
        };
        let (chosen, page, f, held) = chosen;
        // K7–K11.
        self.claim_recorded(&chosen, page, f, held)
    }

    /// K7–K11 of the claim (card A-3c-C-B, Work 3.2), on the copy K6 made
    /// `Claiming` in slot `chosen.index`, under its latch `held`:
    /// - **K7.** The frame is entered in the image-record list's register, as
    ///   an [`InFlight`] guard that leaves it on every path.
    /// - **K8.** The header, as E3: read, checked against the key, written
    ///   with the copy's content epoch, sealed; a fresh slot; the mark checked
    ///   immediately before the write; the write.
    /// - **K9.** [`HookPoint::ClaimWritten`] fires.
    /// - **K10.** The record is appended; [`HookPoint::ClaimAppended`] fires;
    ///   then, under the reserve's mutex, the slot is `Taken` and its index
    ///   entry gone; [`HookPoint::ImageAppended`] fires; the register is left;
    ///   [`HookPoint::ClaimRecorded`] fires.
    /// - **K11.** The frame is answered, `Taken` and still latched.
    ///
    /// Every error is raised with [`Context::Operation`] before the latch is
    /// released; a slot left `Claiming` by one is in a store whose every later
    /// call is refused.
    fn claim_recorded<'p>(
        &'p self,
        chosen: &Chosen,
        page: PageKey,
        f: FrameId,
        mut held: LatchExclusive<'p, H, P>,
    ) -> Result<Option<ReserveFrame<'p, H, P>>, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        // K7.
        let list = &self.writeback()?.list;
        let flight = InFlight::register(self, list, f)?;
        // K8.
        let id = page.header_id().map_err(raise)?;
        let h = page::read_header(&held.bytes).map_err(|err| {
            raise(StoreError::Internal(format!(
                "an epoch copy's header does not decode, which the engine made (S-STORE §9.2): \
                 {err}"
            )))
        })?;
        if !page.admits(h.kind) || h.id != id {
            return Err(raise(StoreError::Internal(format!(
                "the epoch copy of {:?} carries kind {:?} and id {:#x}, which its key does not \
                 admit (S-STORE §9.2)",
                chosen.key, h.kind, h.id
            ))));
        }
        page::write_header(&mut held.bytes, h.kind, h.id, chosen.content_epoch).map_err(raise)?;
        let crc = page::seal(&mut held.bytes).map_err(raise)?;
        let s = self.own(self.slots())?.alloc(self.file().as_ref())?;
        self.fire_wb(HookPoint::ClaimWrite, page, f);
        // Card A-3c-B, Work 5 (§9.2 item 5): the writer checks the mark again
        // immediately before it writes.
        self.poison.check()?;
        let ps = u64::from(self.page_size());
        let off = self.own(
            s.checked_mul(ps)
                .ok_or_else(|| StoreError::Invalid("a page write's offset passed u64".into())),
        )?;
        self.file()
            .write_at(off, &held.bytes)
            .map_err(|e| raise(StoreError::Env(e)))?;
        // K9.
        self.fire_wb(HookPoint::ClaimWritten, page, f);
        // K10.
        list.append(
            &self.poison,
            chosen.key,
            Ref {
                slot: s,
                epoch: chosen.content_epoch,
                crc,
            },
        )?;
        // Card A-3c-C-D, Limit 1 (ESCALATE E3, ruled 2026-11-29): K10's one
        // hook, where the record is in the list and the copy is still in the
        // index, so a concurrent observer finds both.
        self.fire_wb(HookPoint::ClaimAppended, page, f);
        {
            let mut st = self.reserve_lock()?;
            match st.slot(chosen.index).map_err(raise)?.state {
                SlotState::Claiming { key, .. } if key == chosen.key => {}
                _ => {
                    return Err(raise(ReserveState::broken(
                        "a claimed slot that is not the claim's copy",
                    )));
                }
            }
            st.slot_mut(chosen.index).map_err(raise)?.state = SlotState::Taken;
            st.index_remove(chosen.key, chosen.index).map_err(raise)?;
        }
        self.fire_wb(HookPoint::ImageAppended, page, f);
        drop(flight);
        self.fire_wb(HookPoint::ClaimRecorded, page, f);
        // K11.
        Ok(Some(ReserveFrame::taken(self, chosen.index, held)))
    }

    /// The draw, then the claim; if both find nothing, start again from the
    /// draw (card A-3c-C-B, Work 3.3; S-STORE §5.6 "Reserve": "A draw and a
    /// claim each try every candidate once, and a candidate latched when tried
    /// may be free a moment later, so a pass of both may find no frame: the
    /// writer then starts again from the draw, and neither ever blocks"), for
    /// `write_guard` (A-7a); S3 at card A-3c-C-B. Neither step blocks, and
    /// the loop has no yield, since its caller holds a page latch (§5.3); each
    /// try is a sync-layer operation, so a harness test's step budget bounds
    /// the loop. R-1-memory §4.3's bound makes the loop end: a draw or a
    /// claim by one thread finds an unlatched frame when `R_EPOCH` exceeds
    /// `threads + s`.
    ///
    /// # Errors
    ///
    /// As [`Pool::reserve_draw`] and [`Pool::reserve_claim`].
    pub fn reserve_acquire(&self) -> Result<ReserveFrame<'_, H, P>, StoreError> {
        loop {
            if let Some(frame) = self.reserve_draw()? {
                return Ok(frame);
            }
            if let Some(frame) = self.reserve_claim()? {
                return Ok(frame);
            }
        }
    }

    /// The reserve's counters (card A-3c-C-B, Work 4): a diagnostic, not
    /// checked against the mark. `taken` counts the slots a draw or a claim
    /// holds, a copy being claimed included. On a pool built with
    /// [`Pool::new`] every count is 0.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub fn reserve_info(&self) -> Result<ReserveInfo, StoreError> {
        let Some(wb) = self.wb() else {
            return Ok(ReserveInfo {
                frames: 0,
                free: 0,
                copies: 0,
                taken: 0,
                detached: 0,
            });
        };
        let s = wb.reserve.state.lock().map_err(|e| self.raise_own(e))?;
        let mut info = ReserveInfo {
            frames: 0,
            free: 0,
            copies: 0,
            taken: 0,
            detached: 0,
        };
        for slot in s.slots.iter() {
            info.frames = info.frames.saturating_add(1);
            let n = match slot.state {
                SlotState::Free => &mut info.free,
                SlotState::Copy { .. } => &mut info.copies,
                SlotState::Claiming { .. } | SlotState::Taken => &mut info.taken,
                SlotState::Detached => &mut info.detached,
            };
            *n = n.saturating_add(1);
        }
        Ok(info)
    }

    /// What the reserve's frame `i` holds (card A-3c-C-B, Work 4): a
    /// diagnostic, not checked against the mark. On a pool built with
    /// [`Pool::new`] every index is refused.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] on a pool without write-back or for `i` past
    /// the reserve; [`StoreError::Poisoned`] if the mutex was poisoned; each
    /// raised.
    pub fn reserve_slot(&self, i: u32) -> Result<ReserveSlotInfo, StoreError> {
        let count = self.reserve_len();
        if i >= count {
            return Err(self.raise_own(StoreError::Invalid(format!(
                "the epoch-copy reserve has {count} frames and none is number {i} (S-STORE §5.6)"
            ))));
        }
        let s = self.reserve_lock()?;
        Ok(match s.slot(i).map_err(|e| self.raise_own(e))?.state {
            SlotState::Free => ReserveSlotInfo::Free,
            SlotState::Copy {
                key,
                content_epoch,
                seq,
            } => ReserveSlotInfo::Copy {
                key,
                content_epoch,
                seq,
            },
            SlotState::Claiming {
                key,
                content_epoch,
                seq,
            } => ReserveSlotInfo::Claiming {
                key,
                content_epoch,
                seq,
            },
            SlotState::Taken => ReserveSlotInfo::Taken,
            SlotState::Detached => ReserveSlotInfo::Detached,
        })
    }

    /// The reserve index the index holds for `key` (card A-3c-C-B, Work 4):
    /// the frame that holds `key`'s epoch copy or the copy of it a claim is
    /// recording, or `None`. A diagnostic, not checked against the mark; on a
    /// pool built with [`Pool::new`] it is refused.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] on a pool without write-back;
    /// [`StoreError::Poisoned`] if the mutex was poisoned; an engine
    /// invariant violation of the index; each raised.
    pub fn reserve_find(&self, key: ImageKey) -> Result<Option<u32>, StoreError> {
        let s = self.reserve_lock()?;
        s.find(key).map_err(|e| self.raise_own(e))
    }
}
