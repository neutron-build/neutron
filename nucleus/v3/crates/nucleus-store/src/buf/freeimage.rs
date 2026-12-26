//! What the newest image names, and step 2's last phase, the free set (card
//! A-7b; S-STORE §4.3, §13 step 2: "then the free set **last**: allocate the
//! slots for the FreeSet pages first (growing the file first if needed), then
//! serialise both bitmaps of image `k`, with those slots marked used").
//!
//! # Invariants this module owns
//!
//! - **The bits are the built map's** (§13 step 2: "Image `k`'s slot bitmap is
//!   derived from its built map, not from the list"). [`FreeImage`] holds one
//!   bit per slot the newest image names and one per LPID it maps. The map
//!   phase changes them as it writes: a MapLeaf's old image page is compared
//!   with the page that takes its place, entry by entry, and a map page it does
//!   not write changes no bit. So a checkpoint reads at most one page more for
//!   each MapLeaf it writes, never the whole map. Current state is no source:
//!   an eviction home of epoch `k+1` or a home no image adopted is in use and
//!   not image `k`'s.
//! - **Exact both ways**: a slot is named by one reference at most, so naming a
//!   named slot, or dropping one that is not, is an engine invariant violation
//!   (XX000). The fixed and the reserved slots are named from the start.
//! - **What image `k` stopped naming** is kept until the next map phase
//!   starts: step 6 makes exactly those slots pending (§13 step 6, A-7c).
//! - **Convergence** (§13 step 2 "Sizing"). Slots are taken one at a time until
//!   there are as many as the FreeSet of the file as long as it now is has
//!   pages; the length is read again after each. A growth, this phase's or an
//!   eviction's, therefore only makes the loop longer, and each growth adds at
//!   least 16 slots, far more than the pages that cover them. The
//!   `slot_count` that ended the loop is image `k`'s.
//! - **The homes in doubt are settled first** (§4.4 "Homes in doubt"; card
//!   A-7b-E): what image `k` or image `k−1` names is exactly `used` and
//!   `superseded` once the map is built.
//! - **One latch at most**: the phase takes no frame and no map latch. It holds
//!   the map phase's buffers, which no other thread waits for.
//!
//! Every failure is a checkpoint step's: it poisons (§9.2).

use core::ops::Range;

use nucleus_env::File;

#[cfg(not(feature = "test-hooks"))]
use super::alloc::AllocSeam;
use super::alloc::reserve_exact;
use super::bitmap::Bitmap;
use super::pool::Pool;
use super::step2::MapBuffers;
use super::sync::Primitives;
use super::wb::Hold;
use crate::freeset::{self, FIRST_SLOT, FreeSetImage};
use crate::map::{self, MapGeometry};
use crate::meta::Ref;
use crate::poison::Context;
use crate::store::StoreError;

/// What [`Pool::step2_free`] returns: meta `k`'s `free_root`, `slot_count` and
/// `next_lpid` (§2.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageFreeRoot {
    /// The image, `k`.
    pub image: u32,
    /// The root FreeSetInner's ref.
    pub root: Ref,
    /// The slots the image's slot bitmap covers.
    pub slot_count: u64,
    /// One past the last LPID the image's LPID bitmap covers.
    pub next_lpid: u64,
}

/// What a slot is to the newest image step 2 has built (`test-hooks` only).
#[cfg(feature = "test-hooks")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImageSlot {
    /// The image names it, or it is a fixed or a reserved slot.
    Named,
    /// The image before it named it, and it does not.
    Superseded,
    /// Neither.
    Unnamed,
}

/// The bits of the newest image (the module doc).
#[derive(Debug)]
pub(crate) struct FreeImage {
    /// The slots the image names, with the fixed and the reserved ones.
    used: Bitmap,
    /// The slots the last image built stopped naming.
    superseded: Bitmap,
    /// The LPIDs the image maps, with LPID 0.
    mapped: Bitmap,
    /// The slots of the image's own FreeSet pages.
    pages: Vec<u64>,
    /// The image whose map is built and whose free set is not.
    built: Option<u32>,
}

/// An engine invariant violation of the image's bits.
fn broken(what: String) -> StoreError {
    StoreError::Internal(format!("{what} (S-STORE §4.3 I-FREE-EXACT)"))
}

impl FreeImage {
    /// The bits of no image: only the fixed and the reserved slots are named.
    ///
    /// # Errors
    /// [`StoreError::OutOfMemory`] if a bitmap cannot be allocated;
    /// [`StoreError::Invalid`] if the reserved slots lie past `slot_count`.
    pub(crate) fn new(
        slot_count: u64,
        next_lpid: u64,
        reserved: Range<u64>,
    ) -> Result<FreeImage, StoreError> {
        let mut used = Bitmap::with_len(slot_count)?;
        for s in (0..FIRST_SLOT).chain(reserved) {
            used.set(s, true)?;
        }
        let mut mapped = Bitmap::with_len(next_lpid)?;
        mapped.set(0, true)?;
        Ok(FreeImage {
            used,
            superseded: Bitmap::with_len(slot_count)?,
            mapped,
            pages: Vec::new(),
            built: None,
        })
    }

    /// The bits of the image whose free set is `set`, in a file of `slot_count`
    /// slots (card A-7d-A; S-STORE §14 step 2): the slots and the LPIDs that are
    /// not free in it, and its FreeSet pages, which the next image supersedes.
    ///
    /// # Errors
    /// [`StoreError::OutOfMemory`] if a bitmap or the list cannot be allocated.
    pub(crate) fn of(set: &FreeSetImage, slot_count: u64) -> Result<FreeImage, StoreError> {
        let mut pages = Vec::new();
        pages
            .try_reserve_exact(set.pages().len())
            .map_err(|e| StoreError::OutOfMemory(format!("the FreeSet pages' slots: {e}")))?;
        pages.extend_from_slice(set.pages());
        Ok(FreeImage {
            used: set.slot_bits().inverted(slot_count)?,
            superseded: Bitmap::with_len(slot_count)?,
            mapped: set.lpid_bits().inverted(set.next_lpid())?,
            pages,
            built: None,
        })
    }

    /// A map phase starts: no image is built, nothing is superseded, and the
    /// bitmaps cover the file and the LPIDs as they are now.
    fn start(&mut self, slot_count: u64, next_lpid: u64) -> Result<(), StoreError> {
        self.built = None;
        self.superseded.clear();
        self.cover(slot_count)?;
        self.mapped.grow_to(next_lpid)
    }

    /// Cover `slot_count` slots.
    fn cover(&mut self, slot_count: u64) -> Result<(), StoreError> {
        self.used.grow_to(slot_count)?;
        self.superseded.grow_to(slot_count)
    }

    /// The image names `slot`; `count` is the file's length in slots, asked for
    /// only when the bitmap does not cover the slot yet.
    fn name(
        &mut self,
        slot: u64,
        count: impl FnOnce() -> Result<u64, StoreError>,
    ) -> Result<(), StoreError> {
        if slot >= self.used.len() {
            self.cover(count()?)?;
        }
        if self.used.get(slot) {
            return Err(broken(format!("slot {slot} is named twice by one image")));
        }
        self.used.set(slot, true)
    }

    /// The image no longer names `slot`.
    fn unname(&mut self, slot: u64) -> Result<(), StoreError> {
        if !self.used.get(slot) {
            return Err(broken(format!(
                "slot {slot}, which the last image does not name, is superseded"
            )));
        }
        self.used.set(slot, false)?;
        self.superseded.set(slot, true)
    }

    /// The map page whose image ref was `old` now has the image ref `new`.
    fn moved(
        &mut self,
        old: Ref,
        new: Ref,
        count: impl FnOnce() -> Result<u64, StoreError>,
    ) -> Result<(), StoreError> {
        if !old.is_null() {
            self.unname(old.slot)?;
        }
        self.name(new.slot, count)
    }
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// The map phase starts (step 2, M0): [`FreeImage::start`].
    pub(crate) fn free_image_start(&self, free: &mut FreeImage) -> Result<(), StoreError> {
        let slot_count = self.slots()?.slot_count()?;
        let next_lpid = self.lock_freeset()?.next_lpid;
        self.step(free.start(slot_count, next_lpid))
    }

    /// The map phase has built image `k` (M6): its free set may be written.
    pub(crate) fn free_image_built(free: &mut FreeImage, k: u32) {
        free.built = Some(k);
    }

    /// A map page's image ref moved from `old` to `new` (M3.3, M5).
    pub(crate) fn free_image_moved(
        &self,
        free: &mut FreeImage,
        old: Ref,
        new: Ref,
    ) -> Result<(), StoreError> {
        let slots = self.slots()?;
        self.step(free.moved(old, new, || slots.slot_count()))
    }

    /// MapLeaf `i` goes from the content `old` in the last image to `new` in
    /// the one being built (M5): each entry that changed moves its two slots
    /// and its LPID's bit.
    pub(crate) fn free_image_leaf(
        &self,
        free: &mut FreeImage,
        geom: &MapGeometry,
        i: u64,
        old: &[u8],
        new: &[u8],
    ) -> Result<(), StoreError> {
        let slots = self.slots()?;
        for c in 0..geom.fanout() {
            let was = self.step(map::map_ref(old, geom, c))?;
            let is = self.step(map::map_ref(new, geom, c))?;
            if was.slot == is.slot {
                continue;
            }
            if !was.is_null() {
                self.step(free.unname(was.slot))?;
            }
            if !is.is_null() {
                self.step(free.name(is.slot, || slots.slot_count()))?;
            }
            if was.is_null() != is.is_null() {
                let x = i
                    .checked_mul(geom.fanout())
                    .and_then(|x| x.checked_add(c))
                    .ok_or_else(|| broken(format!("entry {c} of MapLeaf {i} is past u64")));
                let x = self.step(x)?;
                self.step(free.mapped.set(x, !is.is_null()))?;
            }
        }
        Ok(())
    }

    /// Step 2's **free set**, the last pages of image `k` (card A-7b; §13 step
    /// 2): run once by the checkpointer, holding nothing, after
    /// [`Pool::step2_map`] returned image `k`'s map. It takes the slots of the
    /// FreeSet pages, names them, and writes the radix of both bitmaps, leaves
    /// first. The answer is what meta `k` records.
    ///
    /// # Errors
    /// [`StoreError::Internal`] (XX000) unless image `k = epoch − 1`'s map is
    /// built and its free set not yet written; [`StoreError::Env`] if a write
    /// or a growth fails; [`StoreError::OutOfMemory`] if a bitmap or the list
    /// of slots cannot grow; [`StoreError::Poisoned`]; each raised as a
    /// checkpoint step's. [`StoreError::Stopped`] once a failure was marked.
    pub fn step2_free(&self) -> Result<ImageFreeRoot, StoreError> {
        let out = self.step2_free_inner();
        self.after_nothing(&Hold::nothing(), out)
    }

    /// [`Pool::step2_free`]'s body.
    fn step2_free_inner(&self) -> Result<ImageFreeRoot, StoreError> {
        self.poison.check()?;
        let e = self.step(self.epoch())?;
        let wb = self.step(self.writeback())?;
        let geom = wb.cmap.geom;
        let held = wb
            .map_buf
            .try_lock()
            .map_err(|p| StoreError::Poisoned(format!("the map phase's buffers: {p}")));
        let mut held = self.step(self.step(held)?.ok_or_else(|| {
            StoreError::Internal("the free set is written while a map phase runs".into())
        }))?;
        let buffers: &mut MapBuffers = &mut held;
        let k = e.wrapping_sub(1);
        // Taken, so that a second call is refused.
        let built = buffers.free.built.take();
        if e == 0 || built != Some(k) {
            return Err(self.raise_step(broken(format!(
                "image {k}'s free set is due while the built map is {built:?}'s"
            ))));
        }
        // Read once: every LPID image `k` maps was allocated before now, and
        // one allocated since the flip is not mapped in image `k`.
        let next_lpid = self.lock_freeset()?.next_lpid;
        self.step(buffers.free.mapped.grow_to(next_lpid))?;

        // Image `k`'s map is final, so the homes that no image took are known
        // (card A-7b-E; §4.4). First, so that this free set can use their slots.
        let free = &buffers.free;
        wb.slots
            .settle(|s| free.used.get(s) || free.superseded.get(s))?;

        // A test can make the one allocation below fail, as the list's own.
        #[cfg(feature = "test-hooks")]
        let seam = &wb.list.seam;
        #[cfg(not(feature = "test-hooks"))]
        let seam = &AllocSeam::<P>::new();

        // The slots first. The last image's FreeSet pages are its own.
        let mut pages = core::mem::take(&mut buffers.free.pages);
        for s in pages.drain(..) {
            self.step(buffers.free.unname(s))?;
        }
        let shape = loop {
            let count = wb.slots.slot_count()?;
            let len = usize::try_from(self.page_size()).unwrap_or(0);
            let shape = self.step(freeset::shape(len, &geom, count, next_lpid))?;
            if u64::try_from(pages.len()).is_ok_and(|n| n >= shape.pages) {
                self.step(buffers.free.cover(count))?;
                break shape;
            }
            // The list keeps its room from one checkpoint to the next.
            let more = usize::try_from(shape.pages).map(|n| n.saturating_sub(pages.len()));
            let more = more.unwrap_or(usize::MAX);
            if pages.capacity().saturating_sub(pages.len()) < more {
                self.step(reserve_exact(&mut pages, more, seam))?;
            }
            let s = wb.slots.alloc(self.file().as_ref())?;
            self.step(buffers.free.name(s, || wb.slots.slot_count()))?;
            pages.push(s);
        };

        // Then the pages, each after its children.
        let mut root = Ref::NULL;
        let mut slots = pages.iter();
        for leaf in 0..shape.leaves() {
            let mut level = 0u8;
            let mut index = leaf;
            {
                let (page, _, free) = self.step(buffers.leaf_parts())?;
                self.step(freeset::init_page(page, 0, leaf, k))?;
                let filled = freeset::fill_leaf(page, &shape, leaf, &free.used, &free.mapped);
                self.step(filled)?;
            }
            loop {
                let slot = slots.next().copied();
                let slot =
                    self.step(slot.ok_or_else(|| broken("fewer slots than FreeSet pages".into())))?;
                let page = self.step(buffers.page(level))?;
                let r = self.write_image_page(page, slot, k)?;
                if level == shape.level {
                    root = r;
                    break;
                }
                let cover = geom.leaf_cover(level).unwrap_or(u64::MAX);
                let last = shape.leaves().saturating_sub(1) / cover;
                let (up, at, c) = geom.parent(level, index);
                let page = self.step(buffers.page(up))?;
                if c == 0 {
                    self.step(freeset::init_page(page, up, at, k))?;
                }
                self.step(map::set_map_ref(page, &geom, c, r))?;
                if index != last && c.saturating_add(1) < geom.fanout() {
                    break;
                }
                (level, index) = (up, at);
            }
        }
        if root.is_null() || slots.next().is_some() {
            return Err(self.raise_step(broken("the FreeSet has no root or spare slots".into())));
        }
        buffers.free.pages = pages;
        Ok(ImageFreeRoot {
            image: k,
            root,
            slot_count: shape.slot_count,
            next_lpid,
        })
    }

    /// Step 6's slots (card A-7c; S-STORE §13 step 6), once meta `k` is synced:
    /// what image `k−2` named and image `k−1` does not becomes free, and what
    /// image `k−1` names and image `k` does not becomes pending.
    ///
    /// # Errors
    /// As [`super::slots::SlotAlloc::release_superseded`]; also
    /// [`StoreError::Internal`] while a phase of step 2 holds the bits or image
    /// `k`'s free set is not written.
    pub(crate) fn release_superseded(&self) -> Result<(), StoreError> {
        self.poison.check()?;
        let wb = self.step(self.writeback())?;
        let held = wb
            .map_buf
            .try_lock()
            .map_err(|p| StoreError::Poisoned(format!("the map phase's buffers: {p}")));
        let mut held = self.step(self.step(held)?.ok_or_else(|| {
            StoreError::Internal("step 6 runs while step 2 writes an image".into())
        }))?;
        if held.free.built.is_some() {
            return Err(
                self.raise_step(broken("step 6 runs before the free set is written".into()))
            );
        }
        wb.slots.release_superseded(&mut held.free.superseded)
    }

    /// What `slot` is to the newest image step 2 has built: what step 6 makes
    /// pending is [`ImageSlot::Superseded`] (§13 step 6). `None` while a phase
    /// of step 2 holds the bits. For tests only: a phase that starts while this
    /// call holds them would find a second checkpoint.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back;
    /// [`StoreError::Poisoned`] if the buffers' mutex was poisoned; both raised,
    /// and broadcast before this returns (card A-4c-F1).
    #[cfg(feature = "test-hooks")]
    pub fn image_slot(&self, slot: u64) -> Result<Option<ImageSlot>, StoreError> {
        let out = self.image_slot_inner(slot);
        self.after_nothing(&Hold::nothing(), out)
    }

    /// [`Pool::image_slot`]'s body.
    #[cfg(feature = "test-hooks")]
    fn image_slot_inner(&self, slot: u64) -> Result<Option<ImageSlot>, StoreError> {
        let wb = self.step(self.writeback())?;
        let held = wb
            .map_buf
            .try_lock()
            .map_err(|p| StoreError::Poisoned(format!("the map phase's buffers: {p}")));
        Ok(self.step(held)?.map(|held| {
            if held.free.used.get(slot) {
                ImageSlot::Named
            } else if held.free.superseded.get(slot) {
                ImageSlot::Superseded
            } else {
                ImageSlot::Unnamed
            }
        }))
    }

    /// An error of the free set's, raised as a checkpoint step's (§9.2): a
    /// failed write and an allocation that fails poison here.
    fn raise_step(&self, e: StoreError) -> StoreError {
        self.raise(e, Context::Operation)
    }

    /// [`Pool::raise_step`] over a result.
    fn step<T>(&self, out: Result<T, StoreError>) -> Result<T, StoreError> {
        out.map_err(|e| self.raise_step(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// §4.3: one image names a slot once and drops only what it names; anything
    /// else is an engine invariant violation (XX000) and changes no bit. No
    /// correct step 2 comes here. Mutants NAMED-TWICE-ACCEPTED,
    /// UNNAMED-DROP-ACCEPTED.
    #[test]
    fn a_slot_is_named_once() {
        let mut free = FreeImage::new(64, 1, 10..12).unwrap();
        let count = || Ok(64);
        let refused = |got: Result<(), StoreError>| matches!(got, Err(StoreError::Internal(_)));
        free.name(5, count).unwrap();
        for taken in [0, 5, 10] {
            assert!(refused(free.name(taken, count)), "slot {taken} named twice");
            assert!(free.used.get(taken) && !free.superseded.get(taken));
        }
        for unnamed in [6, 63] {
            assert!(refused(free.unname(unnamed)), "slot {unnamed} dropped");
            assert!(!free.superseded.get(unnamed));
        }
        free.unname(5).unwrap();
        assert!(refused(free.unname(5)), "slot 5 dropped twice");
        assert!(!free.used.get(5) && free.superseded.get(5));
    }
}
