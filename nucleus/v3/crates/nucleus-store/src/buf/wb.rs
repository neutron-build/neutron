//! The write-back pool (card A-3c, Work 8.1 and 9; S-STORE §4.1–§4.5, §5.2,
//! §5.6): what a caller holds while it pins or reserves, the restart a
//! pending flip asks for, the configuration a write-back pool is built with,
//! and the pool's write-back state (the current map, the slot allocator, the
//! LPID state and the write counter).
//!
//! Invariants owned here:
//! - **Write-back only in pools built with it** (Notes OP-8): a pool from
//!   [`Pool::new`] has a gate at epoch 1 and nothing else; its frame
//!   acquisition never writes, it takes no §4.1 pins, and every write-back
//!   call on it is `Invalid`. A-3a's and A-3b's suites run on such pools.
//! - **The flip's restart** (S-STORE §5.2: "If no victim is clean, the
//!   thread releases its latches and restarts ... a thread that has
//!   published a page as being loaded ends that load first, serving
//!   nothing, and loads the page again only once the flip has run"; §5.3):
//!   a pin whose caller holds nothing waits for the flip and loads again; a
//!   caller that holds latches, the gate or a page being loaded gets
//!   [`StoreError::Restart`] and restarts itself.
//! - **Construction is validated before it allocates** (card A-3c, Work 9):
//!   `Invalid` for epoch 0, a file whose length is not `slot_count ×
//!   page_size`, `next_lpid` 0, or a free LPID that is 0, at or past
//!   `next_lpid` or listed twice; and for a fanout outside
//!   `2..=max_fanout(page_size)` (§4.1).
//!
//! Tests `writeback_absent`, `evict_prev_epoch`, `t_pin_load_race_k`,
//! `t_pin_load_race_k_reload`; mutants WB-GATE-BLOCKING, RELOAD-BEFORE-FLIP.
//!
//! Card A-3c-B (fail-stop, S-STORE §9.2): a `Hold` names the context its
//! call's errors are raised with ([`Context`]), and every write-back call
//! checks the mark before it acts (Work 5) and raises each error before it
//! returns (Work 4), the refusals of a pool built with `Pool::new` included,
//! so they poison. [`Pool::pin_page`] and [`Pool::entry_of`] are the thin
//! wrappers of Work 3.5. A constructor marks nothing (Work 3.7). Tests
//! `writeback_absent`, `raise_contexts`, `refusals_poison`.
//!
//! Card A-3c-C (Work 1 and Work 4): a write-back pool sets its epoch-copy
//! reserve's frames apart (`R_EPOCH`, which its sizing gives to
//! [`Pool::build`]) and owns the image-record list ([`ImageList`], with the
//! module's own invariants), sized from the pool's sums and allocated
//! through the allocation seam (`alloc`) before the pool exists, so before
//! the seam's flag can be set. The write-back configuration's refusals still
//! come first, as at card A-3c: the pool's sums are taken before the state is
//! built, since the list is sized from them, and returned after it.
//!
//! Card A-3c-C-B (Work 1): the state also owns the epoch-copy reserve's table
//! ([`Reserve`], with the module's own invariants), made through the seam at
//! the same point, after the pool's sums; its draw, claim and install, §5.2's
//! previous-epoch write and step 2's data phase are in `reserve`, `evict`
//! and `step2`.

use core::ops::Range;

use nucleus_env::File;

use super::bitmap::Bitmap;
use super::cmap::CurrentMap;
use super::frame::FrameId;
use super::freeimage::FreeImage;
use super::gate::GateHold;
use super::imagelist::ImageList;
use super::key::PageKey;
use super::lpids::LpidState;
use super::pool::{PinOutcome, Pool, PoolConfig, Sizes};
use super::reserve::Reserve;
use super::sizing::{H_MIN, OWN_PINNING_THREADS, PoolSizing, STEP2_RESERVE_FRAMES};
use super::slots::{SlotAlloc, SlotInit, SlotStats, SlotUse};
use super::step2::MapBuffers;
use super::sync::{Arc, Mutex, Primitives, StdPrimitives};
use super::table::FrameMeta;
use crate::map::MapGeometry;
use crate::meta::Ref;
use crate::poison::{Context, Poison};
use crate::store::StoreError;

/// The key a hook fires with when it has no page (LPID 0 is null, §1).
pub(crate) const NO_KEY: PageKey = PageKey::Lpid(0);

/// The frame a hook fires with when it has none (no frame has it, since
/// `frames ≤ 2^31`).
pub(crate) const NO_FRAME: FrameId = FrameId(u32::MAX);

/// Why an operation must release what it holds and restart (card A-3c, Work
/// 11; never returned to a client).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restart {
    /// A flip is pending and no frame could be obtained without blocking
    /// where the caller may not block (S-STORE §5.2: "any other eviction ...
    /// only *tries* to take the gate shared. If the try fails because a flip
    /// is pending, the evictor takes a clean victim. If no victim is clean,
    /// the thread releases its latches and restarts (§5.3)").
    FlipPending,
}

/// What the caller of a pin or a reservation holds (card A-3c, Work 8.1):
/// whether an eviction it makes runs under the caller's gate hold, and
/// whether a restart for a pending flip is the caller's to make or the
/// pool's to wait out. Built only by its constructors, so that a caller
/// states what it holds in one word.
pub struct Hold<'a, 'p, H: File, P: Primitives = StdPrimitives> {
    /// The caller's gate hold, if any.
    pub(crate) gate: Option<&'a GateHold<'p, H, P>>,
    /// The caller holds frame latches.
    pub(crate) latched: bool,
    /// The caller is a gated operation past its first mutation.
    pub(crate) mutated: bool,
    /// The caller holds a page being loaded (a nested pin of a load).
    pub(crate) in_load: bool,
}

impl<'a, 'p, H: File, P: Primitives> Hold<'a, 'p, H, P> {
    /// The caller holds no latch, no gate and no page being loaded: a pin
    /// that must restart for a pending flip waits for the flip here and
    /// loads again (S-STORE §5.4 "The load").
    pub fn nothing() -> Hold<'a, 'p, H, P> {
        Hold {
            gate: None,
            latched: false,
            mutated: false,
            in_load: false,
        }
    }

    /// The caller holds frame latches and no gate, and may still restart: a
    /// pin that must restart returns [`StoreError::Restart`] to it
    /// (S-STORE §5.3: "with no evictable frame it releases its latches and
    /// restarts").
    pub fn latched() -> Hold<'a, 'p, H, P> {
        Hold {
            gate: None,
            latched: true,
            mutated: false,
            in_load: false,
        }
    }

    /// The caller holds the gate shared `g`, before its first mutation, and
    /// no latch: an eviction it makes runs under `g` (S-STORE §5.2).
    pub fn gated(g: &'a GateHold<'p, H, P>) -> Hold<'a, 'p, H, P> {
        Hold {
            gate: Some(g),
            latched: false,
            mutated: false,
            in_load: false,
        }
    }

    /// The caller holds the gate shared `g` and frame latches, before its
    /// first mutation.
    pub fn gated_latched(g: &'a GateHold<'p, H, P>) -> Hold<'a, 'p, H, P> {
        Hold {
            gate: Some(g),
            latched: true,
            mutated: false,
            in_load: false,
        }
    }

    /// The caller is a gated operation past its first mutation, holding `g`
    /// and maybe latches: it never restarts (S-STORE §5.6 "Restart"), and a
    /// frame acquisition it cannot complete waits for an unpin (§5.4).
    pub fn mutated(g: &'a GateHold<'p, H, P>) -> Hold<'a, 'p, H, P> {
        Hold {
            gate: Some(g),
            latched: true,
            mutated: true,
            in_load: false,
        }
    }

    /// The same holds, marked as made while the thread holds a page being
    /// loaded (Work 3.3, 8.4): a restart is returned to the outer load.
    pub(crate) fn in_load(&self) -> Hold<'a, 'p, H, P> {
        let mut hold = *self;
        hold.in_load = true;
        hold
    }

    /// Whether the caller holds nothing the pool must leave alone: no latch,
    /// no gate, no page being loaded.
    pub(crate) fn is_nothing(&self) -> bool {
        self.gate.is_none() && !self.latched && !self.in_load
    }
}

impl<H: File, P: Primitives> From<&Hold<'_, '_, H, P>> for Context {
    /// The context of a call made under `hold` (card A-3c-B, Work 3.2 and
    /// 3.4; S-STORE §9.2): [`Context::Operation`] iff the caller holds the
    /// gate. "An operation acquires the gate before its first latch, never
    /// twice" (§5.6) and every mutation of a gated operation runs under it,
    /// so a caller that holds the gate is one; a caller that holds latches
    /// and no gate mutates nothing, so its reads are a client's, whose XX001
    /// never poisons ("Client reads never poison").
    fn from(hold: &Hold<'_, '_, H, P>) -> Context {
        if hold.gate.is_some() {
            Context::Operation
        } else {
            Context::ClientRead
        }
    }
}

// `Copy` by hand: a derive would also ask `H` and `P` for `Clone`, and a
// pool is not clonable; the fields are a shared reference and three flags.
impl<H: File, P: Primitives> Clone for Hold<'_, '_, H, P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<H: File, P: Primitives> Copy for Hold<'_, '_, H, P> {}

impl<H: File, P: Primitives> core::fmt::Debug for Hold<'_, '_, H, P> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Hold")
            .field("gate", &self.gate.is_some())
            .field("latched", &self.latched)
            .field("mutated", &self.mutated)
            .field("in_load", &self.in_load)
            .finish()
    }
}

/// What a write-back pool is built with (card A-3c, Work 9). The pool of a file
/// that is opened is built from its image instead ([`Pool::open_image`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteBackConfig {
    /// The map's fanout `f` (§4.1): `2 ≤ f ≤ max_fanout(page_size)`.
    pub fanout: u64,
    /// The epoch `e` the pool starts at (§1: 1 for a new file); not 0.
    pub epoch: u32,
    /// The file's length in slots, which the file must already have.
    pub slot_count: u64,
    /// What the slot bitmaps hold.
    pub slots: SlotInit,
    /// One past the highest LPID ever allocated (§2.2).
    pub next_lpid: u64,
    /// The LPIDs that are free: each `1 ≤ x < next_lpid`, none twice.
    pub free_lpids: Vec<u64>,
}

impl WriteBackConfig {
    /// A fresh file's configuration at `page_size`: epoch 1, `SlotInit::Fresh`,
    /// `next_lpid` 1, no free LPID, and a fresh map (S-STORE §2.3 step 3:
    /// "a page map whose root is one empty MapInner at level 1").
    pub fn fresh(_page_size: u32, fanout: u64, slot_count: u64) -> WriteBackConfig {
        WriteBackConfig {
            fanout,
            epoch: 1,
            slot_count,
            slots: SlotInit::Fresh,
            next_lpid: 1,
            free_lpids: Vec::new(),
        }
    }
}

/// A frame's §4.1 pins (the diagnostics of Work 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapPinInfo {
    /// On a MapLeaf's frame: how many dirty pages it maps hold §4.1's pin on
    /// it; on any other frame, 0.
    pub dirty_pins: u64,
    /// On an LPID page's frame: whether the page is dirty and so holds §4.1's
    /// pin on its MapLeaf.
    pub holds_dirty_pin: bool,
}

/// The write-back state of a pool (card A-3c, Work 9), built at construction
/// and never replaced.
pub(crate) struct WriteBack<P: Primitives> {
    /// The current page map (Work 3).
    pub(crate) cmap: CurrentMap<P>,
    /// The slot allocator (Work 4).
    pub(crate) slots: SlotAlloc<P>,
    /// The LPID state, under the free-set lock (Work 5).
    pub(crate) lpids: Mutex<P, LpidState<P>>,
    /// How many page writes dirty evictions made (`wb_writes`).
    pub(crate) writes: Mutex<P, u64>,
    /// The image-record list and its register (card A-3c-C, Work 4.2),
    /// made through the allocation seam (`alloc`).
    pub(crate) list: ImageList<P>,
    /// The epoch-copy reserve's table (card A-3c-C-B, Work 1; `reserve`),
    /// made through the allocation seam (`alloc`) in the write-back
    /// constructors, as the list is.
    pub(crate) reserve: Reserve<P>,
    /// The map phase's buffers (card A-3c-C-C, Work 6 and Limit 5; `step2`),
    /// made through the seam at the same point, and held by the map phase
    /// for its life, under this mutex, which it tries and never waits for:
    /// at most one checkpoint runs at a time (§13), so a second map phase is
    /// an engine invariant violation. The free set's phase (card A-7b;
    /// `freeimage`) tries it too, and nothing else takes it, so it is on no
    /// cycle whatever the map phase holds it across.
    pub(crate) map_buf: Mutex<P, MapBuffers>,
}

/// What a pool starts with that a file's image gives (card A-7d-A).
pub(super) struct Parts<P: Primitives> {
    /// The file's length in slots.
    pub(super) slot_count: u64,
    /// The free slots and the pending ones.
    pub(super) slots: (Bitmap, Bitmap),
    /// One past the highest LPID ever allocated.
    pub(super) next_lpid: u64,
    /// The free LPIDs.
    pub(super) free_lpids: Bitmap,
    /// The bits of the image.
    pub(super) image: FreeImage,
    /// The map.
    pub(super) cmap: CurrentMap<P>,
}

/// The pool's sums of a configuration, as [`Pool::new_with`] takes them and
/// in its order: the validated sizes, the reserved slots and the sizing
/// (card A-3c-C, Work 1 and Work 4.2). Each is a sum that allocates nothing
/// (card A-3b-0, Work 2), so the write-back constructors take them before
/// the state is built, whose image-record list and reserve they size.
pub(super) type Sums = (Sizes, Range<u64>, PoolSizing);

/// The sums of `cfg`, with `size` as the pool's sizing:
/// [`PoolSizing::compute`], or its twin for a pool below the minimum.
pub(super) fn sums(
    cfg: &PoolConfig,
    size: fn(u32, u32, u32, u32, u32) -> Result<PoolSizing, StoreError>,
) -> Result<Sums, StoreError> {
    let s = super::pool::sizes(*cfg)?;
    let reserved = crate::meta::reserved_slots(s.page_size)?;
    let sizing = size(
        cfg.frames,
        cfg.callers,
        OWN_PINNING_THREADS,
        STEP2_RESERVE_FRAMES,
        H_MIN,
    )?;
    Ok((s, reserved, sizing))
}

/// What [`WriteBack::build`] hands its constructor (card A-3c-C): the
/// write-back state and the pool's sums it was given.
struct Built<P: Primitives> {
    /// The write-back state, its image-record list made.
    state: WriteBack<P>,
    /// The pool's validated sizes.
    s: Sizes,
    /// The reserved slots of the replica region.
    reserved: Range<u64>,
    /// The pool's sizing, whose `r_epoch` is the reserve [`Pool::build`] sets
    /// apart.
    sizing: PoolSizing,
}

impl<P: Primitives> WriteBack<P> {
    /// Build the state `wb` describes over `file`, validating it first
    /// (card A-3c, Work 9), and hand `poison`, the pool's mark, to the map,
    /// the slot allocator and the LPID state as each is made (card A-3c-B,
    /// Work 3.1). Nothing here marks: a failed construction is returned
    /// unraised (Work 3.7).
    ///
    /// Card A-3c-C: `sums`, the pool's sums, are returned once the write-back
    /// configuration's own refusals have had their turn, which keeps card
    /// A-3c's order of refusals; then the image-record list is allocated
    /// through the seam, before the map and the slot allocator, whose
    /// allocations follow as they did.
    fn build<H: File>(
        file: &H,
        page_size: u32,
        wb: &WriteBackConfig,
        poison: &Arc<Poison<P>>,
        sums: Result<Sums, StoreError>,
    ) -> Result<Built<P>, StoreError> {
        let invalid = |what: &str| StoreError::Invalid(format!("write-back pool: {what}"));
        let ps = u64::from(page_size);
        let want = wb
            .slot_count
            .checked_mul(ps)
            .ok_or_else(|| invalid("slot_count × page_size passed u64"))?;
        let len = file.len().map_err(StoreError::Env)?;
        if len != want {
            return Err(invalid(&format!(
                "the file is {len} bytes, not slot_count × page_size = {want}"
            )));
        }
        if wb.next_lpid == 0 {
            return Err(invalid("next_lpid is 0"));
        }
        let mut free = Bitmap::with_len(wb.next_lpid)?;
        for &x in &wb.free_lpids {
            if x == 0 || x >= wb.next_lpid {
                return Err(invalid(&format!(
                    "free LPID {x} is 0 or at or past next_lpid {}",
                    wb.next_lpid
                )));
            }
            if free.get(x) {
                return Err(invalid(&format!("free LPID {x} is listed twice")));
            }
            free.set(x, true)
                .map_err(|_| invalid("a free LPID past the bitmap"))?;
        }
        let page_len = usize::try_from(page_size).map_err(|_| invalid("a page size past usize"))?;
        let geom = MapGeometry::with_fanout(page_len, wb.fanout)?;
        // The pool's sums refuse here, after the write-back configuration's
        // own (card A-3c-C): card A-3c's constructor took them after this
        // state, and its order of refusals stands.
        let (s, reserved, sizing) = sums?;
        // The image-record list, allocated through the seam: the pool does not
        // exist yet, so the seam's flag cannot be set (Work 4.2, Limit 5).
        // Card A-3c-C-C, Work 2: it takes the fanout, which names a map
        // page's leaf-range end for the map phase's walk.
        let list = ImageList::new(&sizing, geom.fanout())?;
        // The epoch-copy reserve's table (card A-3c-C-B, Work 1), likewise:
        // sized from the reserve's frame count, before the pool exists.
        let reserve = Reserve::new(&sizing)?;
        // The map phase's buffers (card A-3c-C-C, Limit 5): one page per
        // radix level and the drain's copy of the register, likewise made
        // before the pool exists, so the seam's flag cannot be set.
        // Card A-7b: with them, the bits of the newest image; none yet.
        let image = FreeImage::new(wb.slot_count, wb.next_lpid, reserved.clone());
        let cmap = CurrentMap::fresh(geom, Arc::clone(poison))?;
        let slots = SlotAlloc::new(
            page_size,
            wb.slot_count,
            crate::meta::reserved_slots(page_size)?,
            wb.slots.clone(),
            Arc::clone(poison),
        )?
        // The epoch after image `k`'s is `k + 1` (§1).
        .opened_from(wb.epoch.saturating_sub(1));
        let buffers = MapBuffers::new(page_len, geom.fanout(), &sizing, image?)?;
        let map_buf = Mutex::new(buffers);
        Ok(Built {
            state: WriteBack {
                cmap,
                slots,
                lpids: Mutex::new(LpidState {
                    next_lpid: wb.next_lpid,
                    free,
                    poison: Arc::clone(poison),
                }),
                writes: Mutex::new(0),
                list,
                reserve,
                map_buf,
            },
            s,
            reserved,
            sizing,
        })
    }
}

/// The most callers a pool takes: `LatchCore::new_at`'s capacity domain,
/// which every frame latch's waiter queue is sized by (`callers` plus the
/// store's own pinning threads, at most 65,535).
pub(crate) const MAX_CALLERS: u32 = 65_535;

impl<H: File, P: Primitives> Pool<H, P> {
    /// A write-back pool (card A-3c, Work 9): A-3b's pool construction, with
    /// its minimum check, plus the gate at `wb.epoch`, a fresh current map
    /// (`MapGeometry::with_fanout(page_size, fanout)`), the slot allocator
    /// over `meta::reserved_slots(page_size)` and `wb.slots`, and the LPID
    /// state. Every pool allocation is made here (BUF-FIXED); the map's
    /// growth, the LPID vectors and a file growth are the write-back's own,
    /// each fallible.
    ///
    /// Card A-3c-C (Work 1 and Work 4): the pool's last `R_EPOCH` frames are
    /// set apart as the epoch-copy reserve (`Pool::reserve_frames`), and the
    /// image-record list is allocated here, through the allocation seam.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] as [`WriteBackConfig`] documents, and what
    /// [`Pool::new`] gives; [`StoreError::Env`] if the file's length cannot
    /// be read; [`StoreError::OutOfMemory`] (53200) if an allocation fails.
    pub fn with_writeback(
        file: Arc<H>,
        cfg: PoolConfig,
        wb: WriteBackConfig,
    ) -> Result<Pool<H, P>, StoreError> {
        if wb.epoch == 0 {
            return Err(StoreError::Invalid(
                "write-back pool: the epoch is 0 (S-STORE §1: it starts at 1)".into(),
            ));
        }
        Self::with_writeback_from(file, cfg, wb)
    }

    /// The pool in which a file is created (card A-7c; S-STORE §2.3 step 3):
    /// at epoch 0, whose closing image is image 0, over a file of `slot_count`
    /// slots that holds page 0 only. Epoch 1 begins at its first flip.
    ///
    /// # Errors
    /// As [`Pool::with_writeback`].
    pub(crate) fn for_creation(
        file: Arc<H>,
        cfg: PoolConfig,
        fanout: u64,
        slot_count: u64,
    ) -> Result<Pool<H, P>, StoreError> {
        let mut wb = WriteBackConfig::fresh(cfg.page_size, fanout, slot_count);
        wb.epoch = 0;
        Self::with_writeback_from(file, cfg, wb)
    }

    /// The pool of an opened file at `epoch`, with `poison` the mark that
    /// `parts` were made with (card A-7d-A; S-STORE §14 step 2).
    ///
    /// # Errors
    /// As [`Pool::with_writeback`].
    pub(super) fn from_parts(
        file: Arc<H>,
        (s, reserved, sizing): Sums,
        epoch: u32,
        parts: Parts<P>,
        poison: Arc<Poison<P>>,
    ) -> Result<Pool<H, P>, StoreError> {
        let geom = parts.cmap.geom;
        let page_len = usize::try_from(s.page_size)
            .map_err(|_| StoreError::Invalid("a page size past usize".into()))?;
        let slots = SlotAlloc::with_bits(
            s.page_size,
            parts.slot_count,
            reserved.clone(),
            parts.slots,
            Arc::clone(&poison),
        )?
        // The epoch after image `k`'s is `k + 1` (§1).
        .opened_from(epoch.saturating_sub(1));
        let buffers = MapBuffers::new(page_len, geom.fanout(), &sizing, parts.image)?;
        let state = WriteBack {
            list: ImageList::new(&sizing, geom.fanout())?,
            reserve: Reserve::new(&sizing)?,
            cmap: parts.cmap,
            slots,
            lpids: Mutex::new(LpidState {
                next_lpid: parts.next_lpid,
                free: parts.free_lpids,
                poison: Arc::clone(&poison),
            }),
            writes: Mutex::new(0),
            map_buf: Mutex::new(buffers),
        };
        Self::build(file, s, reserved, sizing, epoch, Some(state), poison)
    }

    /// [`Pool::with_writeback`]'s body, at any epoch.
    fn with_writeback_from(
        file: Arc<H>,
        cfg: PoolConfig,
        wb: WriteBackConfig,
    ) -> Result<Pool<H, P>, StoreError> {
        // The pool's poison mark (card A-3c-B): one per pool, made before
        // any of its parts and handed to each.
        let poison = Arc::new(Poison::new());
        // The pool's sums are taken before the state is built, since the
        // image-record list and the reserve are sized from them; they refuse
        // after the write-back configuration does (card A-3c's order).
        let built = WriteBack::build(
            &*file,
            cfg.page_size,
            &wb,
            &poison,
            sums(&cfg, PoolSizing::compute),
        )?;
        let Built {
            state,
            s,
            reserved,
            sizing,
        } = built;
        Self::build(file, s, reserved, sizing, wb.epoch, Some(state), poison)
    }

    /// [`Pool::with_writeback`] for a pool below its minimum (card A-3c;
    /// `test-hooks` only): the write-back twin of
    /// [`Pool::new_below_minimum_for_tests`], for this crate's own tests,
    /// which state pools of 18 or 46 frames at a lowered height floor. The
    /// same reach rule: no workspace crate other than nucleus-store may
    /// reference it.
    ///
    /// # Errors
    /// As [`Pool::with_writeback`], without the minimum.
    #[cfg(feature = "test-hooks")]
    pub fn with_writeback_below_minimum_for_tests(
        file: Arc<H>,
        cfg: PoolConfig,
        wb: WriteBackConfig,
    ) -> Result<Pool<H, P>, StoreError> {
        let poison = Arc::new(Poison::new());
        let built = WriteBack::build(
            &*file,
            cfg.page_size,
            &wb,
            &poison,
            sums(&cfg, PoolSizing::below_minimum),
        )?;
        let Built {
            state,
            s,
            reserved,
            sizing,
        } = built;
        Self::build(file, s, reserved, sizing, wb.epoch, Some(state), poison)
    }

    /// [`Pool::with_writeback`] with a lower height floor (card A-4a-B, Work
    /// 2; `test-hooks` only): R-1-memory §4.2's "A test build may lower
    /// `H_min`", as S-STORE §15 "Stand-ins" S3's `t_height_bound` (b) needs.
    /// It is `with_writeback` with `height_floor = h_min` in
    /// [`PoolSizing::compute`](super::sizing::PoolSizing::compute): the
    /// minimum is enforced at that floor, `F_min = 4n(h_min + 2) + 2(n + s +
    /// 1)`, and a pool at it reports `H = h_min` (R-1-memory §4.5). The pool's
    /// sums are that constructor's with `h_min` in place of `H_MIN`, so the
    /// image-record list and the reserve, which card A-3c-C sizes from them,
    /// are sized at that floor too. Nothing else changes: the same reach rule
    /// as [`Pool::with_writeback_below_minimum_for_tests`], and no store path
    /// calls it.
    ///
    /// # Errors
    ///
    /// As [`Pool::with_writeback`], its minimum taken at `h_min`.
    #[cfg(feature = "test-hooks")]
    pub fn with_writeback_at_floor_for_tests(
        file: Arc<H>,
        cfg: PoolConfig,
        wb: WriteBackConfig,
        h_min: u32,
    ) -> Result<Pool<H, P>, StoreError> {
        // The pool's poison mark (card A-3c-B): one per pool, made before
        // any of its parts and handed to each.
        let poison = Arc::new(Poison::new());
        // The pool's sums are taken before the state is built, as in
        // `with_writeback` (card A-3c-C: the image-record list and the reserve
        // are sized from them, and they refuse after the write-back
        // configuration does). [`sums`] builds `H_MIN` into its sizing and
        // takes no floor, so they are summed here in its order, at `h_min`.
        let sums = (|| -> Result<Sums, StoreError> {
            let s = super::pool::sizes(cfg)?;
            let reserved = crate::meta::reserved_slots(s.page_size)?;
            let sizing = super::sizing::PoolSizing::compute(
                cfg.frames,
                cfg.callers,
                super::sizing::OWN_PINNING_THREADS,
                super::sizing::STEP2_RESERVE_FRAMES,
                h_min,
            )?;
            Ok((s, reserved, sizing))
        })();
        let built = WriteBack::build(&*file, cfg.page_size, &wb, &poison, sums)?;
        let Built {
            state,
            s,
            reserved,
            sizing,
        } = built;
        Self::build(file, s, reserved, sizing, wb.epoch, Some(state), poison)
    }

    /// [`Pool::pin_with`] on the pool's own current page map (Work 8.5), the
    /// pin of a write-back pool; `Invalid` on a pool built with
    /// [`Pool::new`].
    ///
    /// Card A-3c-B, Work 3.5: the thin wrapper over
    /// [`Pool::pin_page_inner`], which broadcasts for a call made with
    /// [`Hold::nothing`] that fails on a marked store; Work 5: the mark is
    /// checked before anything is read.
    ///
    /// # Errors
    /// As [`Pool::pin_with`], and [`StoreError::Invalid`] on a pool without
    /// write-back, raised (XX000 marks); [`StoreError::Stopped`] once a
    /// failure was marked.
    pub fn pin_page(
        &self,
        key: PageKey,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<PinOutcome<'_, H, P>, StoreError> {
        let out = self.pin_page_inner(key, hold);
        self.after_nothing(hold, out)
    }

    /// [`Pool::pin_page`]'s body (card A-3c-B, Work 3.5's inner function).
    fn pin_page_inner(
        &self,
        key: PageKey,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<PinOutcome<'_, H, P>, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let map = self.cmap()?;
        self.pin_with_inner(key, map, hold)
    }

    /// [`Pool::supersede`] stands for S-STORE §4.4's superseded home: free
    /// `old` iff its entry's epoch is the epoch of the caller's gate hold
    /// (Work 4, S4). The decision is made under the gate, so no flip changes
    /// `e` between the write and the decision. Card A-3c-B: the mark is
    /// checked before anything is read.
    ///
    /// # Errors
    /// As [`SlotAlloc::supersede`]; [`StoreError::Invalid`] on a pool without
    /// write-back, raised; [`StoreError::Stopped`] once a failure was marked.
    pub fn supersede(&self, old: Ref, g: &GateHold<'_, H, P>) -> Result<(), StoreError> {
        // Work 5: before.
        self.poison.check()?;
        self.own(self.slots())?.supersede(old, g.epoch())
    }

    /// Step 6's release with a list ([`SlotAlloc::release_step6`]; `test-hooks`
    /// only). The checkpoint calls [`Pool::release_superseded`].
    ///
    /// # Errors
    /// As [`SlotAlloc::release_step6`]; [`StoreError::Invalid`] on a pool
    /// without write-back, raised; [`StoreError::Stopped`] once a failure was
    /// marked.
    #[cfg(feature = "test-hooks")]
    pub fn release_step6(&self, newly_pending: &[u64]) -> Result<(), StoreError> {
        self.poison.check()?;
        self.own(self.slots())?.release_step6(newly_pending)
    }

    /// Install or remove the slot hook (Work 10; `test-hooks` only). A pool
    /// without write-back has no slots: that refusal marks the store, and the
    /// mark is broadcast before this returns (card A-4c-F1-F2), since the
    /// caller is given no error to tell it by.
    #[cfg(feature = "test-hooks")]
    pub fn set_slot_hook(&self, hook: Option<super::slots::SlotHook>) {
        let out = self.slots().map(|slots| slots.set_hook(hook));
        let _ = self.after_nothing(&Hold::nothing(), out);
    }

    /// What slot `s` is (the diagnostics of Work 9).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back;
    /// [`StoreError::Poisoned`] if the mutex was poisoned. Card A-3c-B: not
    /// checked against the mark (a diagnostic); its errors are raised.
    pub fn slot_use(&self, s: u64) -> Result<SlotUse, StoreError> {
        self.own(self.slots())?.state(s)
    }

    /// The slot allocator's counters (the diagnostics of Work 9).
    ///
    /// # Errors
    /// As [`Pool::slot_use`].
    pub fn slot_stats(&self) -> Result<SlotStats, StoreError> {
        self.own(self.slots())?.stats()
    }

    /// LPID `lpid`'s current entry (the diagnostics of Work 9): the MapLeaf
    /// is pinned with [`Hold::nothing`], which may load it. `Ref::NULL` when
    /// the LPID is unmapped or the MapLeaf was never made (§4.1).
    ///
    /// Card A-3c-B, Work 3.5: the thin wrapper over
    /// [`Pool::entry_of_inner`], since it pins with [`Hold::nothing`]: a
    /// failure on a marked store broadcasts before it returns. Work 5: the
    /// mark is checked before anything is read.
    ///
    /// # Errors
    /// What the pin and the latch give; [`StoreError::Invalid`] on a pool
    /// without write-back, raised; [`StoreError::Stopped`] once a failure was
    /// marked.
    pub fn entry_of(&self, lpid: u64) -> Result<Ref, StoreError> {
        let out = self.entry_of_inner(lpid);
        self.after_nothing(&Hold::nothing(), out)
    }

    /// [`Pool::entry_of`]'s body (card A-3c-B, Work 3.5's inner function).
    fn entry_of_inner(&self, lpid: u64) -> Result<Ref, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let (i, _) = self.cmap()?.geom.lpid_entry(lpid);
        match self.pin_page_inner(PageKey::MapLeaf(i), &Hold::nothing())? {
            PinOutcome::Unmapped => Ok(Ref::NULL),
            PinOutcome::Pinned(p) => {
                let r = self.entry_in(&p, lpid);
                drop(p);
                self.own(r)
            }
        }
    }

    /// LPID `lpid`'s current entry, read in its MapLeaf, which the caller has
    /// pinned: no load, and no latch but the MapLeaf's, shared, for the read
    /// (S-STORE §5.3's order: a tree's pages first; card A-7b-N-COLD).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `leaf` is not the MapLeaf of `lpid`, and what
    /// the latch gives, unmarked: the caller's context decides.
    pub(crate) fn entry_in(
        &self,
        leaf: &super::Pin<'_, H, P>,
        lpid: u64,
    ) -> Result<Ref, StoreError> {
        let geom = &self.cmap()?.geom;
        let (i, j) = geom.lpid_entry(lpid);
        if leaf.key() != PageKey::MapLeaf(i) {
            return Err(StoreError::Invalid(
                "a map entry sought in another MapLeaf".into(),
            ));
        }
        let entry =
            u64::try_from(j).map_err(|_| StoreError::Invalid("a map entry past u64".into()))?;
        crate::map::map_ref(&leaf.latch_shared()?, geom, entry)
    }

    /// How many page writes dirty evictions made (the diagnostics of Work 9).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back;
    /// [`StoreError::Poisoned`] if the mutex was poisoned; raised.
    pub fn wb_writes(&self) -> Result<u64, StoreError> {
        let wb = self.writeback()?;
        let w = wb.writes.lock().map_err(|_| {
            self.raise_own(StoreError::Poisoned(
                "the write counter was poisoned by a panic".into(),
            ))
        })?;
        Ok(*w)
    }

    /// Frame `f`'s §4.1 pins (the diagnostics of Work 6): a table-only read,
    /// on any pool; a pool built with [`Pool::new`] takes none, so both are
    /// 0 there.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `f` is out of range;
    /// [`StoreError::Poisoned`] if the mutex was poisoned; raised.
    pub fn map_pin_info(&self, f: FrameId) -> Result<MapPinInfo, StoreError> {
        let t = self.own(self.lock_table())?;
        let m: FrameMeta = *self.own(t.meta(f))?;
        Ok(MapPinInfo {
            dirty_pins: m.dirty_pins,
            holds_dirty_pin: m.holds_dirty_pin,
        })
    }

    /// Count one page write of a dirty eviction (Work 7, E4). Card A-3c-B:
    /// raised (XX000) before the counter's mutex is released.
    pub(crate) fn count_wb_write(&self) -> Result<(), StoreError> {
        let wb = self.writeback()?;
        let mut w = wb.writes.lock().map_err(|_| {
            self.raise(
                StoreError::Poisoned("the write counter was poisoned by a panic".into()),
                Context::Operation,
            )
        })?;
        *w = w.saturating_add(1);
        Ok(())
    }
}
