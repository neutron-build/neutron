//! Step 2 (card A-3c-C-B, Work 6, and card A-3c-C-C, Work 6; S-STORE §13
//! step 2, its data phase and its map phase; §4.1; §5.3 "Why latching cannot
//! deadlock"; §4.4; §9.2): the phase of the checkpoint that writes every
//! page's epoch-`k` content that is not already at a slot the image map will
//! reference, lists each write in the image-record list, and then builds
//! image `k`'s map from that list and the image refs.
//!
//! Invariants owned here, each rule quoting S-STORE §13 step 2:
//! - **D1, the frames, first** ("every page other than a map page whose
//!   epoch-`k` content is not already at a slot the image map references: the
//!   dirty frames with content epoch `≤ k`, and the epoch copies (§5.6).
//!   Pages that eviction already wrote during epoch `k`, or wrote after the
//!   flip as epoch-`k` content (§5.2), are adopted as they are"): for each
//!   ordinary frame that is `Resident` with an LPID, the phase latches it,
//!   blocking and holding only its pin, and decides under the latch: a dirty
//!   page, not freed, whose content epoch is `≤ k` and whose page the list
//!   does not yet record is written and adopted; any other is left. The
//!   frames come before the copies so that every copy of a page with content
//!   epoch `≤ k` exists before D2 starts: after the flip a page reaches that
//!   state only before D1 passes it, and D1 latches a frame a first touch
//!   holds and waits for it. Tests `data_phase_writes_and_adopts`,
//!   `data_phase_skips_listed`; mutants DATA-PHASE-NO-ADOPT,
//!   DATA-PHASE-PICKS-CLEAN.
//! - **The adoption** ("when a written frame was not mutated in epoch `k+1`
//!   and its page was not already written for image `k` (the image-record
//!   list holds no earlier record for it), its new slot also becomes its
//!   current home. The data phase decides both under the frame's latch, and
//!   it does not write a page whose epoch-`k` content the list already
//!   records: adopting such a write anyway would treat the earlier write's
//!   slot as current-only and reusable (§4.4) while image `k`'s map still
//!   names it"): a written frame is not mutated in epoch `k+1` (its content
//!   epoch is `≤ k`) and not already written (no record), so each written
//!   frame is adopted: its entry is set at `e`, which "latches the MapLeaf
//!   only after a written frame's latch" (§5.3), the frame is marked written,
//!   which ends its §4.1 pin, and the old home is superseded at `e`, which
//!   keeps a home of epoch `≤ k`. A frame whose write is in flight (a
//!   previous-epoch victim's, §5.2) is passed over: its evictor records it.
//!   Tests `data_phase_writes_and_adopts`, `data_phase_skips_listed`.
//! - **D2, the copies** ("... and the epoch copies (§5.6)"): each reserve
//!   frame is latched, blocking and holding no other latch, so the phase
//!   waits for a claim or an install that holds it; a copy of an LPID page
//!   with content epoch `≤ k` is written and listed, and its frame goes back
//!   to the reserve. "A copy is never adopted (its page was mutated in epoch
//!   `k+1`)." A map page's copy is the map phase's (M4 (i)). Tests
//!   `data_phase_copies`; mutants DATA-PHASE-ADOPTS-COPY,
//!   DATA-PHASE-SKIPS-COPIES, DATA-PHASE-WRITES-MAP-COPY.
//! - **Every write of epoch-`k` content appends its record before the frame's
//!   latch is released** (§13 step 2's first paragraph), and every writer
//!   checks the mark immediately before it writes (§9.2 item 5).
//! - **The checkpointer holds nothing** when the phase runs, and takes "a
//!   current MapLeaf's latch only after a written frame's latch" (§5.3), so
//!   it is on no cycle.
//! - **Fail-stop** (card A-3c-B; S-STORE §9.2: "a checkpoint step" poisons):
//!   D0 checks the mark; every error is raised with [`Context::Operation`]
//!   before the latch or pin it occurs under is released; a call that fails
//!   broadcasts before it returns, since its thread then holds nothing.
//!
//! Tests `data_phase_writes_and_adopts`, `data_phase_copies`,
//! `data_phase_skips_listed`.
//!
//! # The map phase (card A-3c-C-C, Work 6)
//!
//! [`Pool::step2_map`], run by the checkpointer holding nothing after
//! [`Pool::step2_data`]. Each step quotes S-STORE §13 step 2:
//! - **M0, the drain.** "then the **map phase**, once the data phase has
//!   ended and no write of epoch-`k` content is in flight, whether a claim
//!   (§5.6), a §5.2 previous-epoch victim or a data-phase write: it waits on
//!   each such write's latched frame, holding no latch, so the list is
//!   complete when it starts, and an append for a page other than a map page
//!   after it has started is an engine invariant violation". The register is
//!   copied into the map phase's buffer ([`ImageList::begin_map_phase`]);
//!   each entry of the copy is visited, an empty one skipped, since a write
//!   that leaves empties its entry in place and a registration takes the
//!   first empty one; an ordinary frame is pinned and latched, blocking, and
//!   both dropped, and a reserve frame is latched, blocking, and released.
//!   Once every entry is drained the phase starts
//!   ([`ImageList::start_map`]), and only from there is an `Lpid` append
//!   refused: the append of a previous-epoch victim or a claim in flight at
//!   the drain is accepted (amendment RW-1). The checkpointer holds nothing
//!   but, briefly, one pin. Mutants DRAIN-STOPS-AT-HOLE,
//!   STARTED-BEFORE-DRAIN.
//! - **M1, the records.** [`ImageList::sort`].
//! - **M2, the root.** "The built page is written to a fresh slot, and that
//!   slot is recorded in its parent's buffer, up to the root that step 0
//!   recorded (§4.1 "Growth"); a level added in epoch `k+1` is not part of
//!   image `k`": from the current root, `children[0]` is followed down to
//!   `(L_k, 0)`.
//! - **M3, the walk.** "in post-order (children before their parent)": for
//!   a MapInner at level ≥ 2 each child MapInner the body names is walked; at
//!   level 1 each slot is a MapLeaf, M4 then M5. **M3.1**: under the
//!   MapInner's latch its buffer is initialised at `(L, j)` for image `k` and
//!   each ref is set "from its children's image refs (§4.1), never from a
//!   MapInner's epoch-`k` content", at level 1 the MapLeafs' image refs
//!   "never from a level-1 MapInner's current refs: those name its MapLeafs'
//!   current homes". **M3.3**: "each MapInner a child of which it writes" is
//!   written, and so is a MapInner with no image ref that is the recorded
//!   root or whose buffer holds a non-null ref (a level-1 MapInner with no
//!   image ref and only null children's refs is not written: its subtree
//!   maps nothing in image `k`; Notes OP-C4); "Once it has written a page,
//!   the map phase sets the page's image ref to the new ref; a page it does
//!   not write keeps its image ref, which image `k` names too". Written or
//!   not, the page is marked built ([`ImageList::mark_built`]).
//! - **M4, a MapLeaf's source.** "Its source is decided under that source's
//!   latch and re-checked": (i) its epoch copy, latched, re-checked under the
//!   reserve's mutex to be that key's `Copy`, read, detached under the copy's
//!   latch, the latch released, the frame returned to the reserve "only after
//!   it has released that latch and before it latches its next source"; (ii)
//!   its frame, latched, at content epoch `≤ k` read and taken under the
//!   latch, at `k+1` noted (`seen_newer`: "every later frame of it is at
//!   `k+1` or above"), a load in flight waited for holding nothing; (iii)
//!   the copy again, only after (ii) found `k+1`; (iv) the list's record for
//!   it; else (v) its epoch-`k` home (S-STORE 7.26, SF-C8): its kept home,
//!   where a write of its frame has replaced the home it had at the flip
//!   (card A-7b-F1; [`super::cmap::InnerBody::kept`]); else "its current
//!   home, if that home's ref carries an epoch at most `k` and the MapLeaf
//!   either has no image ref or has one whose epoch is lower than that home's
//!   ref's; otherwise its image ref's slot (§4.1)". (iv) and (v) are chosen
//!   under the MapInner's latch, with the MapLeaf out of the page table
//!   unless `seen_newer`; the slot is read holding no latch; and under that
//!   latch again the re-check is made in its order (S-STORE 7.26, SF-C9 with
//!   its gate's R-1 and R-2): the table holds no frame of the MapLeaf, the
//!   reserve's index no copy of it, [`HookPoint::MapRecheckLooked`], then
//!   unless the base is a record the list no record for it, and for a
//!   current-home base that the MapLeaf's ref is unchanged field for field;
//!   on any failure the read is discarded and the source decided again. The
//!   take is made under that latch once the re-check passes, and the read is
//!   `page::verify`ed with its position's id. A MapLeaf with no base is taken
//!   in the hold of the latch that chose, once the reserve's and the list's
//!   looks find nothing: "has no epoch-`k` content and is not part of image
//!   `k`". A kept home is freed by M5 alone, so its read needs no look at
//!   the refs; the looks for a frame, a copy and a record stay (S-CHI-F1).
//!   Mutants KEPT-HOME-UNREAD, KEPT-UNDER-NEWER, KEPT-NO-RECHECK,
//!   TAKEN-BEFORE-READ, SLOT-NO-RECHECK, RECHECK-IGNORES-RECORD,
//!   RECHECK-RECORD-FIRST, NULL-BASE-UNCHECKED, EPOCH-K-HOME-CURRENT.
//! - **The image's bits** (card A-7b; §13 step 2: "Image `k`'s slot bitmap is
//!   derived from its built map, not from the list (I-FREE-EXACT)"). For each
//!   page it writes, the map phase moves the bits of `freeimage` from the
//!   page's old image ref to its new one, and for a MapLeaf from the entries of
//!   its page in the last image to those it writes. That page is read, holding
//!   nothing and with §3.3's checks, unless it was the source; a read that
//!   fails is a checkpoint step's failure.
//! - **The current homes follow the image** (card A-7b-E; §4.4 "No current home
//!   is freed under its page"). A page changed again after every flip is never
//!   adopted, and step 6 goes by the images alone: it would free the slot the
//!   page's entry still names, for another page to take. So after the walk the
//!   entry of each page whose epoch copy was written is set to the slot image
//!   `k` names, if it still names a home of an earlier epoch. Tests
//!   `hot_pages_keep_no_stale_home`, `current_home_kept` in
//!   `tests/free_set.rs`; mutants STALE-HOME-KEPT, STALE-CLAIM-KEPT,
//!   HOME-OVER-NEWER, HOME-OVER-FREED.
//! - **M5, which MapLeafs are written.** "each MapLeaf whose epoch-`k`
//!   content has content epoch `k`, or for one of whose entries the list
//!   holds a record": built "from its epoch-`k` content, with the list's
//!   records for its entries applied", written to a fresh slot with header
//!   epoch `k`, and under the MapInner's latch its image ref is set, it is
//!   marked built, and "a slot the list records for a map page it rewrites
//!   leaves §4.4 item 2 once the new one is written; it is reusable only if
//!   no other reference of §4.4 holds it, since it may be the page's current
//!   home, or the home that a §5.2 write of the page's frame has made and
//!   whose parent ref that write has yet to set ... the map phase decides
//!   this under the MapInner's latch, which that write takes to set the ref,
//!   and frees no such home (mutant PENDING-HOME-FREED)": every record of the
//!   key that is neither the current ref, as a whole ref, nor pending is released
//!   through [`SlotAlloc::free_rewritten`]; so is the kept home, whose place
//!   is then null (card A-7b-F1). Mutants IMAGE-REF-UNSET,
//!   MAP-LIST-SLOT-NOT-FREED, MAP-HOME-SLOT-FREED, PENDING-HOME-FREED,
//!   KEPT-HOME-LOST, KEPT-NOT-CLEARED.
//! - **M6, the end.** "The map phase never makes a slot a map page's current
//!   home: only a write of the page's live frame does": no map page's current
//!   ref is changed, and up to here no frame's dirtiness and no LPID entry;
//!   the current homes, set last, change both. The recorded root's ref
//!   is its written ref or its image ref ("image `k` has no root" is an
//!   engine invariant violation), the list is closed, and
//!   [`ImageMapRoot`] is returned. The map phase "holds at most one latch at
//!   a time", and every error is raised before the latch, pin or mutex it
//!   occurs under is released.
//!
//! Tests in `tests/ck_map.rs`: `map_phase_basic`, `image_refs_set`,
//! `taken_rules`, `taken_after_read`, `map_dirty_mapleaf_home`,
//! `mapleaf_home_freed`, `listed_home_kept`, `map_frees_rewritten_list_slot`,
//! `root_image_moves`, `map_inner_from_image_refs`, `map_refuses_after_abandon`,
//! `recheck_sees_record`, `recheck_order`, `null_base_rechecked`,
//! `pending_home_kept`, `record_after_take_refused`,
//! `drain_waits_for_inflight_victim`.

use nucleus_env::File;

use super::alloc::{AllocSeam, boxed_slice, reserve_exact};
use super::cmap::{MapInner, Parked};
use super::frame::{FrameId, FrameState};
use super::freeimage::FreeImage;
use super::gate::ImageRoot;
use super::imagelist::ImageKey;
use super::key::PageKey;
use super::pool::{HookPoint, Pool};
use super::sizing::PoolSizing;
use super::sync::{Arc, Primitives, StdPrimitives};
use super::wb::{Hold, NO_FRAME, NO_KEY};
use crate::map::{self, Radix};
use crate::meta::Ref;
use crate::page::{self, Kind};
use crate::poison::Context;
use crate::store::StoreError;

/// What [`Pool::step2_data`] did (card A-3c-C-B, Work 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataPhase {
    /// The dirty frames D1 wrote.
    pub written: u64,
    /// The written frames D1 adopted, whose new slot became their home.
    pub adopted: u64,
    /// The epoch copies D2 wrote.
    pub copies_written: u64,
}

/// What [`Pool::step2_map`] returns (card A-3c-C-C, Work 6; §13 step 2:
/// "up to the root that step 0 recorded"): image `k`'s map root, as S2's
/// read-back reads the image from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageMapRoot {
    /// The image: `k`, the epoch the flip closed.
    pub image: u32,
    /// The root's level, which step 0 recorded (§13 step 0 item 2).
    pub level: u8,
    /// The root's ref in image `k`: the page the map phase wrote, or the
    /// root's image ref when it wrote none.
    pub root: Ref,
}

/// How many radix levels the deepest radix a `u64` LPID allows at `fanout`
/// has (card A-3c-C-C, Work 6's buffers; S-STORE §5.7: "one map page's
/// buffer per radix level, for the deepest radix a `u64` LPID allows";
/// R-1-memory §5.1: "`L` is the map's radix depth for a `u64` LPID: 9, 8,
/// 7, 6 and 6 at 4, 8, 16, 32 and 64 KiB pages"): the least `n ≥ 1` with
/// `fanout^n ≥ 2^64`, since a MapLeaf's index for a `u64` LPID is below
/// `2^64 / fanout` and a root at level `n − 1` covers `fanout^(n−1)` indexes.
/// The buffers are levels `0..n`.
pub(crate) fn map_levels(fanout: u64) -> usize {
    let mut n = 1usize;
    let mut cover = Some(fanout);
    while let Some(c) = cover {
        n += 1;
        cover = c.checked_mul(fanout);
    }
    n
}

/// What [`MapBuffers::leaf_parts`] lends.
type LeafParts<'a> = (&'a mut [u8], &'a mut [u8], &'a mut FreeImage);

/// The map phase's buffers (card A-3c-C-C, Work 6 and Limit 5; S-STORE §5.7:
/// "one map page's buffer per radix level, for the deepest radix a `u64`
/// LPID allows; reserved at open (R-1), so a checkpoint allocates none of
/// it"; R-1-memory §5.1): one page per level, `buf[L]`, made at construction
/// through the allocation seam in the write-back constructors, and the
/// drain's copy of the in-flight register (`threads + 1` entries, made the
/// same way). Nothing here allocates again.
pub(crate) struct MapBuffers {
    /// One page per radix level: the page at level `L` is built in
    /// `pages[L]`.
    pages: Vec<Box<[u8]>>,
    /// M0's copy of the register, which the drain walks.
    register: Box<[Option<FrameId>]>,
    /// The page a MapLeaf has in the last image, while M5 builds the one that
    /// takes its place (card A-7b).
    spare: Box<[u8]>,
    /// The bits of the newest image (card A-7b), which the map phase changes
    /// and the free set's phase writes.
    pub(crate) free: FreeImage,
}

impl MapBuffers {
    /// The buffers of a pool with `page_size`-byte pages, the map's fanout
    /// `fanout` and the sizing `sizing` (card A-3c-C-C, Limit 5): every
    /// page through [`boxed_slice`], so a failed reservation is 53200 and
    /// nothing is allocated while the seam's flag is set. The pool does not
    /// exist yet, so the flag cannot be. Nothing here marks.
    ///
    /// # Errors
    ///
    /// [`StoreError::OutOfMemory`] (53200) if an allocation fails;
    /// [`StoreError::Invalid`] if a size does not fit this target.
    pub(crate) fn new(
        page_size: usize,
        fanout: u64,
        sizing: &PoolSizing,
        free: FreeImage,
    ) -> Result<MapBuffers, StoreError> {
        let seam: AllocSeam<StdPrimitives> = AllocSeam::new();
        let invalid = |what: &str| StoreError::Invalid(format!("map phase's buffers: {what}"));
        let levels = map_levels(fanout);
        let mut pages: Vec<Box<[u8]>> = Vec::new();
        reserve_exact(&mut pages, levels, &seam)?;
        for _ in 0..levels {
            pages.push(boxed_slice(page_size, 0u8, &seam)?);
        }
        let entries = usize::try_from(sizing.threads)
            .map_err(|_| invalid("a thread count past usize"))?
            .checked_add(1)
            .ok_or_else(|| invalid("a register size past usize"))?;
        let register = boxed_slice(entries, None, &seam)?;
        let spare = boxed_slice(page_size, 0u8, &seam)?;
        Ok(MapBuffers {
            pages,
            register,
            spare,
            free,
        })
    }

    /// The level-0 buffer, the spare page and the image's bits together (card
    /// A-7b).
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] if there is no level 0.
    pub(crate) fn leaf_parts(&mut self) -> Result<LeafParts<'_>, StoreError> {
        let page = self
            .pages
            .first_mut()
            .ok_or_else(|| StoreError::Invalid("no buffer at level 0".into()))?;
        Ok((page.as_mut(), self.spare.as_mut(), &mut self.free))
    }

    /// The buffer of the page at `level`.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] if `level` is past the deepest radix.
    pub(crate) fn page(&mut self, level: u8) -> Result<&mut [u8], StoreError> {
        let levels = self.pages.len();
        self.pages
            .get_mut(usize::from(level))
            .map(|page| page.as_mut())
            .ok_or_else(|| {
                StoreError::Invalid(format!(
                    "a map page at level {level} has no buffer: the deepest radix a u64 LPID \
                     allows has {levels} levels (S-STORE §5.7)"
                ))
            })
    }

    /// The drain's copy of the register, which [`super::imagelist::ImageList::begin_map_phase`]
    /// fills.
    pub(crate) fn register(&mut self) -> &mut [Option<FrameId>] {
        self.register.as_mut()
    }
}

/// Where a MapLeaf's epoch-`k` content was read from (M4), into `buf[0]`,
/// and the content epoch it carries.
enum Source {
    /// Its frame, under the frame's latch, at content epoch `ce`.
    Frame { ce: u32 },
    /// Its epoch copy, under the copy's latch, at content epoch `ce`.
    Copy { ce: u32 },
    /// A slot the re-check passed: the list's record, its current home or
    /// its image ref, read and `page::verify`ed against `base`.
    Slot(Ref),
}

impl Source {
    /// The content epoch of the bytes in `buf[0]`.
    fn content_epoch(&self) -> u32 {
        match *self {
            Source::Frame { ce } | Source::Copy { ce } => ce,
            Source::Slot(base) => base.epoch,
        }
    }
}

/// Which slot M4 chose under the MapInner's latch (S-STORE 7.26 §13 step 2):
/// the re-check's looks depend on it ("then, unless the base is a record,
/// that the list holds no record for the MapLeaf ... and, for its current
/// home, that the MapLeaf's ref is unchanged, field for field").
#[derive(Clone, Copy)]
enum Base {
    /// The list's record for the MapLeaf (iv).
    Record,
    /// Its current home, which the re-check finds unchanged (v).
    Current(Ref),
    /// Its image ref's slot (v).
    Image,
    /// Its kept home (v; card A-7b-F1): only M5 clears it.
    Kept,
}

/// The walk's fixed inputs (M3): the image being built and the level its
/// root is at, which step 0 recorded (§13 step 0 item 2).
#[derive(Clone, Copy)]
struct Walk {
    /// The image: `k`, the epoch the flip closed.
    k: u32,
    /// The level step 0 recorded: the walk starts at the recorded root
    /// `(l_k, 0)`.
    l_k: u8,
}

/// A MapLeaf's place in the walk (M4 and M5): its level-1 MapInner, its
/// index and its slot there.
struct LeafSlot<'a, P: Primitives> {
    /// The level-1 MapInner that holds its refs.
    parent: &'a Arc<MapInner<P>>,
    /// The MapLeaf's index.
    i: u64,
    /// Its slot in the MapInner.
    c: usize,
}

/// What the hold of the MapInner's latch that chose a slot decided.
enum Choice {
    /// The table holds a frame of the MapLeaf: back to (ii).
    Frame,
    /// The source is decided again from (i).
    Again,
    /// The MapLeaf has no epoch-`k` content, and was taken.
    None,
    /// The slot `Ref` through `Base` is the source to read.
    Slot(Ref, Base),
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// Step 2's data phase (card A-3c-C-B, Work 6; S-STORE §13 step 2): run
    /// by the checkpointer holding nothing, after a flip opened the
    /// image-record list for image `k = epoch − 1`. D1 writes and adopts the
    /// dirty frames of content epoch `≤ k` whose page the list does not
    /// record; D2 writes the epoch copies of LPID pages. Each write appends
    /// its record before the written frame's latch is released. The module
    /// doc states the two steps' rules.
    ///
    /// Card A-3c-B, Work 3.5: the thin wrapper over
    /// [`Pool::step2_data_inner`]; a call that fails on a marked store
    /// broadcasts before it returns, since its thread then holds nothing.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] unless the image-record list is open for
    /// `k`, or where a header check fails (engine invariant violations);
    /// [`StoreError::Invalid`] on a pool built with [`Pool::new`], raised;
    /// [`StoreError::Env`] (58030) if a write fails, raised as a checkpoint
    /// step's; [`StoreError::OutOfMemory`] if the slot allocator cannot grow;
    /// [`StoreError::Poisoned`] if a mutex or a latch was poisoned;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn step2_data(&self) -> Result<DataPhase, StoreError> {
        let out = self.step2_data_inner();
        self.after_nothing(&Hold::nothing(), out)
    }

    /// [`Pool::step2_data`]'s body (card A-3c-B, Work 3.5's inner function):
    /// D0, then D1 over the ordinary frames `[0, N)`, then D2 over the
    /// reserve's. Every error is raised with [`Context::Operation`], a
    /// checkpoint step's (§9.2).
    fn step2_data_inner(&self) -> Result<DataPhase, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        // D0.
        self.poison.check()?;
        let e = self.epoch().map_err(raise)?;
        let k = e.checked_sub(1).ok_or_else(|| {
            raise(StoreError::Internal(
                "the epoch is 0, where §1 starts it at 1".into(),
            ))
        })?;
        let open_for = self.image_list_info().map_err(raise)?.image;
        if open_for != Some(k) {
            return Err(raise(StoreError::Internal(format!(
                "step 2's data phase run while the image-record list is open for {open_for:?}, \
                 not for image {k} (S-STORE §13 step 0 item 2 opens it)"
            ))));
        }
        let mut out = DataPhase {
            written: 0,
            adopted: 0,
            copies_written: 0,
        };
        // D1, the frames: the first, so that every copy exists before D2.
        let reserve = self.reserve_frames();
        for f in (0..reserve.start).map(FrameId) {
            self.step2_frame(f, k, e, &mut out)?;
        }
        // D2, the epoch copies.
        for index in 0..reserve.end.saturating_sub(reserve.start) {
            self.step2_copy(index, k, &mut out)?;
        }
        Ok(out)
    }

    /// D1 on one ordinary frame `f` (card A-3c-C-B, Work 6): a frame that is
    /// not `Resident` with an LPID is passed; the chosen one is pinned, and a
    /// frame whose write is in flight is passed with its pin released; then
    /// the frame is latched, blocking and holding only its pin, and both
    /// decisions are made under the latch.
    fn step2_frame(
        &self,
        f: FrameId,
        k: u32,
        e: u32,
        out: &mut DataPhase,
    ) -> Result<(), StoreError> {
        let raise = |er: StoreError| self.raise(er, Context::Operation);
        let info = self.frame_info(f).map_err(raise)?;
        if info.state != FrameState::Resident {
            return Ok(());
        }
        let Some(key @ PageKey::Lpid(_)) = info.key else {
            return Ok(());
        };
        // Holding nothing.
        self.fire_wb(HookPoint::Step2Picked, key, f);
        let Some(p) = self.pin_frame(f).map_err(raise)? else {
            return Ok(());
        };
        let PageKey::Lpid(_) = p.key() else {
            return Ok(());
        };
        // A previous-epoch victim's write in flight (§5.2): its evictor
        // records the page.
        if self
            .writeback()
            .map_err(raise)?
            .list
            .in_flight(&self.poison, f)?
        {
            return Ok(());
        }
        // "It waits on a latched frame holding no latch" (§5.3): the pin is
        // the only thing held.
        let mut g = p.latch_exclusive().map_err(raise)?;
        let PageKey::Lpid(x) = g.key() else {
            return Ok(());
        };
        let ce = g.content_epoch();
        let listed = self
            .writeback()
            .map_err(raise)?
            .list
            .get(&self.poison, ImageKey::Lpid(x))?;
        if !(g.is_dirty() && !g.is_freed() && ce <= k && listed.is_none()) {
            // Clean, freed, mutated in epoch `k+1`, or already written for
            // image `k`: left as it is.
            return Ok(());
        }
        // The write: the header, as E3 (the bytes are the engine's own), a
        // fresh slot (§4.4), and the record before the latch is released.
        let h = page::read_header(&g).map_err(|err| {
            raise(StoreError::Invalid(format!(
                "the header of a frame step 2 writes, {key:?}, does not decode, which the engine \
                 made (S-STORE §9.2): {err}"
            )))
        })?;
        if !key.admits(h.kind) || h.id != x {
            return Err(raise(StoreError::Invalid(format!(
                "a frame step 2 writes for {key:?} carries kind {:?} and id {:#x}, which its key \
                 does not admit (S-STORE §9.2)",
                h.kind, h.id
            ))));
        }
        page::write_header(&mut g, h.kind, h.id, ce).map_err(raise)?;
        let crc = page::seal(&mut g).map_err(raise)?;
        let s = self.own(self.slots())?.alloc(self.file().as_ref())?;
        self.fire_wb(HookPoint::Step2Write, key, f);
        // Card A-3c-B, Work 5 (§9.2 item 5): the writer checks the mark again
        // immediately before it writes.
        self.poison.check()?;
        let ps = u64::from(self.page_size());
        let off = self.own(
            s.checked_mul(ps)
                .ok_or_else(|| StoreError::Invalid("a page write's offset passed u64".into())),
        )?;
        self.file()
            .write_at(off, &g)
            .map_err(|er| raise(StoreError::Env(er)))?;
        let home = Ref {
            slot: s,
            epoch: ce,
            crc,
        };
        self.writeback()
            .map_err(raise)?
            .list
            .append(&self.poison, ImageKey::Lpid(x), home)?;
        self.fire_wb(HookPoint::ImageAppended, key, f);
        out.written = out.written.saturating_add(1);
        // The adoption: the frame's content epoch is `≤ k`, so it was not
        // mutated in epoch `k+1`, and no earlier record names its page.
        self.fire_wb(HookPoint::Adopting, key, f);
        // The MapLeaf's latch is taken only now, after the written frame's
        // (§5.3); the touch check applies.
        let old = self.set_entry_locked(x, home, e)?;
        // Ends the page's §4.1 pin.
        g.mark_written(home)?;
        // S4: the old home's epoch is `≤ ce < e`, so it is held in doubt.
        self.own(self.slots())?.supersede(old, e)?;
        out.adopted = out.adopted.saturating_add(1);
        drop(g);
        drop(p);
        Ok(())
    }

    /// D2 on one reserve frame, the reserve's index `index` (card A-3c-C-B,
    /// Work 6): its latch is taken, blocking and holding no other latch, so
    /// the phase waits for a claim or an install that holds it. A copy of an
    /// LPID page with content epoch `≤ k` is written, listed, and its frame
    /// goes back to the reserve, never adopted. A map page's copy, `Free`,
    /// `Claiming`, `Taken` or `Detached` is let go: it is the map phase's
    /// (M4 (i)) or another thread's.
    fn step2_copy(&self, index: u32, k: u32, out: &mut DataPhase) -> Result<(), StoreError> {
        let raise = |er: StoreError| self.raise(er, Context::Operation);
        let f = self.reserve_id(index);
        // A blocking request reports its queueing (card A-3c-B, Work 9), so a
        // test sees step 2 wait on a reserve frame.
        let mut held = self.own(self.latch(f))?.exclusive(self, (NO_KEY, f), || {
            self.fire_wb(HookPoint::LatchQueued, NO_KEY, f);
        })?;
        self.fire_wb(HookPoint::ReserveLatched, NO_KEY, f);
        let copy = self.reserve_lpid_copy(index)?;
        let Some((x, ce)) = copy.filter(|(_, ce)| *ce <= k) else {
            self.reserve_unlatch(index, held)?;
            return Ok(());
        };
        let key = PageKey::Lpid(x);
        // The write, as D1's: the copy's latch is held throughout.
        let h = page::read_header(&held.bytes).map_err(|err| {
            raise(StoreError::Invalid(format!(
                "the header of the epoch copy of {key:?} does not decode, which the engine made \
                 (S-STORE §9.2): {err}"
            )))
        })?;
        if !key.admits(h.kind) || h.id != x {
            return Err(raise(StoreError::Invalid(format!(
                "the epoch copy of {key:?} carries kind {:?} and id {:#x}, which its key does not \
                 admit (S-STORE §9.2)",
                h.kind, h.id
            ))));
        }
        page::write_header(&mut held.bytes, h.kind, h.id, ce).map_err(raise)?;
        let crc = page::seal(&mut held.bytes).map_err(raise)?;
        let s = self.own(self.slots())?.alloc(self.file().as_ref())?;
        self.fire_wb(HookPoint::Step2CopyWrite, key, f);
        // Card A-3c-B, Work 5 (§9.2 item 5).
        self.poison.check()?;
        let ps = u64::from(self.page_size());
        let off = self.own(
            s.checked_mul(ps)
                .ok_or_else(|| StoreError::Invalid("a page write's offset passed u64".into())),
        )?;
        self.file()
            .write_at(off, &held.bytes)
            .map_err(|er| raise(StoreError::Env(er)))?;
        self.writeback().map_err(raise)?.list.append(
            &self.poison,
            ImageKey::Lpid(x),
            Ref {
                slot: s,
                epoch: ce,
                crc,
            },
        )?;
        self.fire_wb(HookPoint::ImageAppended, key, f);
        // The frame goes back: `Detached` under the mutex while the latch is
        // still held, the latch, then `Free` (§5.6 "Reserve").
        self.reserve_detach(index)?;
        self.reserve_unlatch(index, held)?;
        self.reserve_free(index)?;
        out.copies_written = out.copies_written.saturating_add(1);
        Ok(())
    }

    /// Step 2's **map phase** (card A-3c-C-C, Work 6; S-STORE §13 step 2):
    /// run by the checkpointer holding nothing, after [`Pool::step2_data`],
    /// for image `k = epoch − 1`, the image the last flip opened the list
    /// for and recorded the root's level for. M0 drains the writes of
    /// epoch-`k` content in flight, M1 sorts the list, M2 finds the root
    /// step 0 recorded, M3 walks it in post-order (M4 decides each MapLeaf's
    /// source, M5 writes the MapLeafs and M3.3 the MapInners, setting image
    /// refs), and M6 sets the current homes, closes the list and returns the
    /// root's ref. The module doc states each step with its quote. The map
    /// phase never changes a map page's current ref; only the current homes
    /// change an LPID entry, and with it its MapLeaf's dirtiness (card
    /// A-7b-E). It holds at most one latch at a time.
    ///
    /// Card A-3c-B, Work 3.5: the thin wrapper over
    /// [`Pool::step2_map_inner`]; a call that fails on a marked store
    /// broadcasts before it returns, since its thread then holds nothing.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] unless the flip recorded image `k`'s root,
    /// the list is open for `k` and no stand-in flip abandoned an image
    /// (§15 S1), for two map phases at once, where a path of the map is
    /// missing or image `k` has no root, and for the list's refusals;
    /// [`StoreError::Invalid`] on a pool built with [`Pool::new`] or for a
    /// page whose position has no id;
    /// [`StoreError::Corrupt`] (XX001) for a source slot whose page fails
    /// §3.3, raised as a checkpoint step's, so it poisons;
    /// [`StoreError::Env`] (58030) if a read or a write fails, raised as a
    /// checkpoint step's; [`StoreError::OutOfMemory`] if the slot allocator
    /// cannot grow; [`StoreError::Poisoned`] if a mutex or a latch was
    /// poisoned; [`StoreError::Stopped`] once a failure was marked.
    pub fn step2_map(&self) -> Result<ImageMapRoot, StoreError> {
        let out = self.step2_map_inner();
        self.after_nothing(&Hold::nothing(), out)
    }

    /// [`Pool::step2_map`]'s body: M0 to M6. Every error is raised with
    /// [`Context::Operation`], a checkpoint step's (§9.2), before the latch,
    /// pin or mutex it occurs under is released.
    fn step2_map_inner(&self) -> Result<ImageMapRoot, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        // As D0: the mark, then the image and the list.
        self.poison.check()?;
        let e = self.epoch().map_err(raise)?;
        let k = e.checked_sub(1).ok_or_else(|| {
            raise(StoreError::Internal(
                "the epoch is 0, where §1 starts it at 1".into(),
            ))
        })?;
        let Some(ImageRoot { image, level }) = self.image_root().map_err(raise)? else {
            return Err(raise(StoreError::Internal(
                "step 2's map phase run while no flip recorded an image root (S-STORE §13 step 0 \
                 item 2)"
                    .into(),
            )));
        };
        if image != k {
            return Err(raise(StoreError::Internal(format!(
                "step 2's map phase run for image {k} while the last flip recorded image \
                 {image}'s root (S-STORE §13)"
            ))));
        }
        let wb = self.writeback().map_err(raise)?;
        let open_for = wb.list.info(&self.poison).map_err(raise)?.image;
        if open_for != Some(k) {
            return Err(raise(StoreError::Internal(format!(
                "step 2's map phase run while the image-record list is open for {open_for:?}, not \
                 for image {k} (S-STORE §13 step 0 item 2 opens it)"
            ))));
        }
        if wb.list.map_info(&self.poison).map_err(raise)?.abandoned {
            return Err(raise(StoreError::Internal(
                "step 2's map phase run in a store where a stand-in flip abandoned an image: an \
                 image after one a stand-in flip abandoned is never built (S-STORE §15 S1, §13 \
                 step 2's epoch-`k` home)"
                    .into(),
            )));
        }
        // The map phase's buffers, borrowed for the phase's life: at most one
        // checkpoint runs at a time (§13), so a second borrower is damage.
        let mut buffers = match wb.map_buf.try_lock().map_err(|p| {
            raise(StoreError::Poisoned(format!(
                "the map phase's buffers: {p}"
            )))
        })? {
            Some(buffers) => buffers,
            None => {
                return Err(raise(StoreError::Internal(
                    "two map phases at once (S-STORE §13: at most one checkpoint runs at a time)"
                        .into(),
                )));
            }
        };
        let parked = |point: HookPoint, at: PageKey| self.map_seam(point, at);

        // M0, the drain: the register is copied, then each frame whose
        // write of epoch-`k` content was in flight is latched, blocking, so
        // the write, whose record precedes its latch's release, is complete.
        // Every entry of the copy is visited, an empty one skipped: a write
        // that leaves empties its entry in place and a registration takes the
        // first empty one, so an in-flight write can sit past a hole
        // (amendment RW-1).
        wb.list
            .begin_map_phase(&self.poison, buffers.register())
            .map_err(raise)?;
        self.fire_wb(HookPoint::MapPhaseStarted, NO_KEY, NO_FRAME);
        let reserve = self.reserve_frames();
        // The register's copy is walked in place: the drain allocates nothing.
        for f in buffers.register().iter().flatten() {
            self.fire_wb(HookPoint::MapDrainWait, NO_KEY, *f);
            if reserve.contains(&f.0) {
                // A reserve frame: a claim's, whose latch it holds until its
                // record is appended and it answers the frame.
                let index = f.0 - reserve.start;
                let held = self
                    .own(self.latch(*f))?
                    .exclusive(self, (NO_KEY, *f), || {
                        self.fire_wb(HookPoint::LatchQueued, NO_KEY, *f)
                    })
                    .map_err(raise)?;
                self.fire_wb(HookPoint::ReserveLatched, NO_KEY, *f);
                self.reserve_unlatch(index, held)?;
            } else if let Some(p) = self.pin_frame(*f).map_err(raise)? {
                let g = p.latch_exclusive().map_err(raise)?;
                drop(g);
                drop(p);
            }
        }
        // Every entry is drained, so the list is complete: the map phase
        // starts here (amendment RW-1). An append in flight at the drain was
        // accepted; from here an `Lpid` append is an engine invariant
        // violation, and after the data phase no epoch-`k` LPID write can
        // begin: D1 left no dirty frame of content epoch `≤ k` not in
        // flight, and D2 left no LPID copy.
        wb.list.start_map(&self.poison).map_err(raise)?;

        // The image's bits cover the file and the LPIDs as they are now (card
        // A-7b): every LPID an epoch-`k` entry maps is below `next_lpid`.
        self.free_image_start(&mut buffers.free)?;

        // M1, the records.
        wb.list.sort(&self.poison).map_err(raise)?;

        // M2, the root step 0 recorded: `children[0]` from the current root
        // down `L − L_k` levels, which is the MapInner at `(L_k, 0)` on the
        // path to MapLeaf 0. A level added in epoch `k+1` is not walked.
        let recorded = wb
            .cmap
            .ancestor(0, level, &parked, true)
            .map_err(raise)?
            .ok_or_else(|| {
                raise(StoreError::Internal(format!(
                    "the page map's root is below level {level}, which the flip recorded for \
                     image {k} (S-STORE §13 step 0 item 2)"
                )))
            })?;

        // M3, the walk, in post-order, from the recorded root.
        let walk = Walk { k, l_k: level };
        self.map_walk(&recorded, level, 0, walk, &mut buffers, &parked)?;

        // M6, the end: the recorded root's ref, then the list closes.
        self.poison.check()?;
        let root = self.image_ref(level, 0).map_err(raise)?;
        if root.is_null() {
            return Err(raise(StoreError::Internal(format!(
                "image {k} has no root: the map phase wrote none at level {level} and the root \
                 has no image ref (S-STORE §13 step 2)"
            ))));
        }
        self.set_current_homes(e)?;
        wb.list.close(&self.poison).map_err(raise)?;
        Self::free_image_built(&mut buffers.free, k);
        Ok(ImageMapRoot {
            image: k,
            level,
            root,
        })
    }

    /// The current homes (card A-7b-E; S-STORE §4.4 "No current home is freed
    /// under its page"), once image `k = e − 1`'s root is written: a page that
    /// changed again after the flip kept its old home in its entry, while image
    /// `k` names the slot its epoch copy went to. Each such entry is set to
    /// that slot, which the image-record list holds, and the old home is
    /// superseded. The list is complete and sorted, and is emptied after this.
    /// Not at the copy's write: a claim takes no map latch (§5.6).
    fn set_current_homes(&self, e: u32) -> Result<(), StoreError> {
        let list = &self.own(self.writeback())?.list;
        for pos in list.lpid_records(&self.poison, 0, u64::MAX)? {
            let record = list.record_at(&self.poison, pos)?;
            let ImageKey::Lpid(x) = record.key else {
                continue;
            };
            if let Some(old) = self.set_older_entry(x, record.home, e)? {
                self.own(self.slots())?.supersede(old, e)?;
            }
        }
        Ok(())
    }

    /// M3 on the MapInner `node` at `(level, index)` (card A-3c-C-C, Work 6;
    /// §13 step 2: "in post-order (children before their parent)"): at level
    /// ≥ 2 each child MapInner the body names is walked first; at level 1
    /// each slot is a MapLeaf, M4 then M5. Then M3.1 fills `buf[level]` from
    /// the children's image refs under the node's latch, and M3.3 writes the
    /// page iff a child was written, or the node has no image ref and is the
    /// recorded root or its buffer holds a non-null ref. Written or not, the
    /// page is marked built. One latch at a time; nothing is held across a
    /// child's walk. The answer is whether the page was written.
    ///
    /// `walk.l_k` is the level step 0 recorded: the walk starts at the recorded
    /// root `(l_k, 0)` and only descends, so a page of the walk at `l_k` is
    /// that root, whether or not a growth in epoch `k+1` has put a new root
    /// above it (§4.1 "Growth": "a level added in epoch `k+1` is not part of
    /// image `k`").
    fn map_walk(
        &self,
        node: &Arc<MapInner<P>>,
        level: u8,
        index: u64,
        walk: Walk,
        buffers: &mut MapBuffers,
        parked: Parked<'_>,
    ) -> Result<bool, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let Walk { k, l_k } = walk;
        let wb = self.writeback().map_err(raise)?;
        let geom = wb.cmap.geom;
        let f = geom.fanout();
        let width = usize::try_from(f)
            .map_err(|_| raise(StoreError::Invalid("a map fanout past usize".into())))?;
        // The MapInner's first MapLeaf names its latch's park report.
        let span = geom
            .leaf_cover(level)
            .ok_or_else(|| raise(StoreError::Invalid("a map level past u64's cover".into())))?;
        let first = index
            .checked_mul(span)
            .ok_or_else(|| raise(StoreError::Invalid("a map index past u64".into())))?;
        let latch_key = PageKey::MapLeaf(first);
        let mut child_written = false;
        if level >= 2 {
            for c in 0..width {
                let c64 = u64::try_from(c)
                    .map_err(|_| raise(StoreError::Invalid("a map slot past u64".into())))?;
                // The child at `c`, read under the parent's latch and let go
                // before the child is walked.
                let child = node
                    .cell
                    .with(latch_key, parked, true, |body| {
                        Ok(body.children.get(c).copied().flatten())
                    })
                    .map_err(raise)?;
                if let Some(cid) = child {
                    let (cl, ci) = geom.child(level, index, c64).map_err(raise)?;
                    let child_node = wb.cmap.inner(cid).map_err(raise)?;
                    if self.map_walk(&child_node, cl, ci, walk, buffers, parked)? {
                        child_written = true;
                    }
                }
            }
        } else {
            for c in 0..width {
                let c64 = u64::try_from(c)
                    .map_err(|_| raise(StoreError::Invalid("a map slot past u64".into())))?;
                let (_, i) = geom.child(level, index, c64).map_err(raise)?;
                if self.map_leaf(&LeafSlot { parent: node, i, c }, k, buffers, parked)? {
                    child_written = true;
                }
            }
        }
        // M3.1: the page at `(level, index)` for image `k`, each ref from
        // the children's image refs, under the node's latch.
        let page = buffers.page(level).map_err(raise)?;
        node.cell
            .with(latch_key, parked, true, |body| {
                map::init_map_page(page, &geom, level, index, k).map_err(raise)?;
                for c in 0..f {
                    let r = body.image_ref_at(
                        level,
                        usize::try_from(c)
                            .map_err(|_| StoreError::Invalid("a map slot past usize".into()))?,
                    );
                    map::set_map_ref(page, &geom, c, r).map_err(raise)?;
                }
                Ok(())
            })
            .map_err(raise)?;
        // M3.3: whether to write it. The recorded root is the page of the
        // walk at `l_k`, not the map's current root, which a growth in epoch
        // `k+1` may have moved above it.
        let image = self.image_ref_checked(level, index)?;
        let any_ref = (0..f).any(|c| map::map_ref(page, &geom, c).is_ok_and(|r| !r.is_null()));
        let is_root = level == l_k;
        let write = child_written || (image.is_null() && (is_root || any_ref));
        if write {
            let r = self.map_write(page, k)?;
            // "Once it has written a page, the map phase sets the page's
            // image ref to the new ref", where it lives (§4.1).
            self.set_image_ref(level, index, r)?;
            self.free_image_moved(&mut buffers.free, image, r)?;
            self.fire_wb(HookPoint::MapBuilt, NO_KEY, NO_FRAME);
        }
        wb.list
            .mark_built(&self.poison, level, index)
            .map_err(raise)?;
        Ok(write)
    }

    /// Seal a built map page with header epoch `k`, write it to a fresh slot
    /// (§4.4) and answer its ref (M3.3 and M5's write): the mark is checked
    /// immediately before the write (§9.2 item 5).
    fn map_write(&self, page: &mut [u8], k: u32) -> Result<Ref, StoreError> {
        let s = self.own(self.slots())?.alloc(self.file().as_ref())?;
        self.write_image_page(page, s, k)
    }

    /// Seal `page` and write it to the slot `s` just allocated for it, and
    /// answer its ref in image `k`: a map page's write and a FreeSet page's
    /// (card A-7b).
    pub(crate) fn write_image_page(
        &self,
        page: &mut [u8],
        s: u64,
        k: u32,
    ) -> Result<Ref, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let crc = page::seal(page).map_err(raise)?;
        self.poison.check()?;
        let ps = u64::from(self.page_size());
        let off = self.own(
            s.checked_mul(ps)
                .ok_or_else(|| StoreError::Invalid("a page write's offset passed u64".into())),
        )?;
        self.file()
            .write_at(off, page)
            .map_err(|er| raise(StoreError::Env(er)))?;
        Ok(Ref {
            slot: s,
            epoch: k,
            crc,
        })
    }

    /// M4 and M5 on MapLeaf `i`, slot `c` of the level-1 MapInner `parent`
    /// (card A-3c-C-C, Work 6): its source is decided ([`Self::map_source`]),
    /// and it is written iff it has one and its content epoch is `k` or the
    /// list holds a record for one of its entries. The answer is whether it
    /// was written.
    fn map_leaf(
        &self,
        slot: &LeafSlot<'_, P>,
        k: u32,
        buffers: &mut MapBuffers,
        parked: Parked<'_>,
    ) -> Result<bool, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let wb = self.writeback().map_err(raise)?;
        let list = &wb.list;
        let geom = wb.cmap.geom;
        let f = geom.fanout();
        let LeafSlot { parent, i, c } = *slot;
        let key = PageKey::MapLeaf(i);
        let (page0, spare, free) = buffers.leaf_parts().map_err(raise)?;
        let mut seen_newer = false;
        let Some(source) = self.map_leaf_source(slot, k, page0, &mut seen_newer, parked)? else {
            // "A MapLeaf with no base ... has no epoch-`k` content and is not
            // part of image `k`": nothing to write; built all the same.
            parent
                .cell
                .with(key, parked, true, |_body| {
                    list.mark_built(&self.poison, 0, i).map_err(raise)
                })
                .map_err(raise)?;
            return Ok(false);
        };
        let lo = i
            .checked_mul(f)
            .ok_or_else(|| raise(StoreError::Invalid("a map index past u64".into())))?;
        let hi = lo
            .checked_add(f)
            .ok_or_else(|| raise(StoreError::Invalid("a map index past u64".into())))?;
        let records = list.lpid_records(&self.poison, lo, hi).map_err(raise)?;
        let listed = records.end > records.start;
        let write = source.content_epoch() == k || listed;
        // The MapLeaf's page in the last image: only the map phase sets it.
        let image = parent
            .cell
            .with(key, parked, true, |body| {
                Ok(body.image_refs.get(c).copied().unwrap_or(Ref::NULL))
            })
            .map_err(raise)?;
        if !write {
            // "a page it does not write keeps its image ref, which image `k`
            // names too": one whose content epoch is below `k` was written by
            // the map phase that took it, which set its image ref; a null one
            // here is damage.
            if image.is_null() {
                return Err(raise(StoreError::Internal(format!(
                    "MapLeaf {i}'s epoch-{k} content has content epoch {} and no record names \
                     an entry of it, and the MapLeaf has no image ref (S-STORE §13 step 2)",
                    source.content_epoch()
                ))));
            }
            parent
                .cell
                .with(key, parked, true, |_body| {
                    list.mark_built(&self.poison, 0, i).map_err(raise)
                })
                .map_err(raise)?;
            return Ok(false);
        }
        // The last image's page, which the bits of image `k` are taken from
        // (card A-7b): the source itself when it was that page, else read here,
        // holding nothing, with §3.3's checks; image `k−1` keeps its slot
        // (I-TWO-GEN).
        let id = map::position_id(Radix::Map, 0, i).map_err(raise)?;
        if image.is_null() {
            spare.fill(0);
        } else if matches!(source, Source::Slot(base) if base == image) {
            spare.copy_from_slice(page0);
        } else {
            self.map_read_slot(image.slot, spare)?;
            page::verify(spare, &image, id).map_err(raise)?;
        }
        // "built ... from its epoch-`k` content, with the list's records for
        // its entries applied".
        for pos in records {
            let record = list.record_at(&self.poison, pos).map_err(raise)?;
            let ImageKey::Lpid(x) = record.key else {
                return Err(raise(StoreError::Internal(
                    "a map record among the sorted prefix's Lpid records".into(),
                )));
            };
            map::set_map_ref(page0, &geom, x % f, record.home).map_err(raise)?;
        }
        page::write_header(page0, Kind::MapLeaf, id, k).map_err(raise)?;
        let r = self.map_write(page0, k)?;
        self.free_image_leaf(free, &geom, i, spare, page0)?;
        self.free_image_moved(free, image, r)?;
        // Under the MapInner's latch: the image ref, the mark, and the
        // release of the list's slots for the page, none the current home
        // nor a pending record's.
        let slots = self.own(self.slots())?;
        parent
            .cell
            .with(key, parked, true, |body| {
                let place = body
                    .image_refs
                    .get_mut(c)
                    .ok_or_else(|| StoreError::Invalid("a map slot past the fanout".into()))?;
                *place = r;
                list.mark_built(&self.poison, 0, i)?;
                let mut recorded = [(Ref::NULL, false); 1];
                let n = list.map_records(&self.poison, i, &mut recorded)?;
                let current = body.refs.get(c).copied().unwrap_or(Ref::NULL);
                for (home, pending) in recorded.iter().take(n) {
                    // The whole ref, not the slot: the home the open gave stays
                    // in `refs` after step 6 has freed its slot, and a record's
                    // write may since have taken that slot (card A-7b-E;
                    // mutant LISTED-HOME-BY-SLOT).
                    if *home != current && !*pending {
                        slots.free_rewritten(home.slot)?;
                    }
                }
                // The kept home has been read, and no image names it.
                if let Some(kept) = body.kept.get_mut(c)
                    && !kept.is_null()
                {
                    slots.free_rewritten(kept.slot)?;
                    *kept = Ref::NULL;
                }
                Ok(())
            })
            .map_err(raise)?;
        self.fire_wb(HookPoint::MapBuilt, key, NO_FRAME);
        Ok(true)
    }

    /// M4: decide MapLeaf `i`'s source (card A-3c-C-C, Work 6; §13 step 2:
    /// "Its source is decided under that source's latch and re-checked"),
    /// reading it into `page0` when one is found; `None` when the MapLeaf
    /// has no epoch-`k` content, once its take was made under the MapInner's
    /// latch. The steps (i) to (v) and the re-check are the module doc's.
    fn map_leaf_source(
        &self,
        slot: &LeafSlot<'_, P>,
        k: u32,
        page0: &mut [u8],
        seen_newer: &mut bool,
        parked: Parked<'_>,
    ) -> Result<Option<Source>, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let wb = self.writeback().map_err(raise)?;
        let list = &wb.list;
        let LeafSlot { parent, i, c } = *slot;
        let key = PageKey::MapLeaf(i);
        let ikey = ImageKey::map(0, i);
        // Whether (iii), the copy again, follows a frame found at `k+1`.
        let mut after_frame = false;
        loop {
            // (i), or (iii) after (ii) found the frame at `k+1`: the copy.
            if let Some(index) = self.reserve_find(ikey).map_err(raise)? {
                let f = self.reserve_id(index);
                let held = self
                    .own(self.latch(f))?
                    .exclusive(self, (key, f), || {
                        self.fire_wb(HookPoint::LatchQueued, key, f)
                    })
                    .map_err(raise)?;
                self.fire_wb(HookPoint::ReserveLatched, NO_KEY, f);
                let copy = match self.reserve_slot(index)? {
                    super::reserve::ReserveSlotInfo::Copy {
                        key: found,
                        content_epoch,
                        ..
                    } if found == ikey => Some(content_epoch),
                    _ => None,
                };
                if let Some(ce) = copy {
                    // Read under the copy's latch, then, still under it,
                    // `Detached` (unlinked); the latch is released; the frame
                    // is returned to the reserve only after that and before
                    // the next source is latched (§5.6 "Reserve").
                    page0.copy_from_slice(&held.bytes);
                    self.reserve_detach(index)?;
                    self.reserve_unlatch(index, held)?;
                    self.fire_wb(HookPoint::MapDetached, key, f);
                    self.reserve_free(index)?;
                    self.fire_wb(HookPoint::MapReturned, key, f);
                    list.take(&self.poison, i)?;
                    return Ok(Some(Source::Copy { ce }));
                }
                // Not that copy any more: go on.
                self.reserve_unlatch(index, held)?;
            }
            // (ii), the frame. A load in flight is waited for, holding
            // nothing, and the look made again.
            let mut frame: Option<Source> = None;
            loop {
                self.fire_wb(HookPoint::MapSourceFrame, key, NO_FRAME);
                if let Some(p) = self.pin_resident(key)? {
                    let g = p.latch_exclusive()?;
                    let ce = g.content_epoch();
                    if ce <= k {
                        page0.copy_from_slice(&g);
                        // The take from a frame is made under its latch.
                        list.take(&self.poison, i)?;
                        self.fire_wb(HookPoint::MapFrameUnlatched, key, p.frame());
                        drop(g);
                        drop(p);
                        frame = Some(Source::Frame { ce });
                        break;
                    }
                    // `k+1`: every later frame of the MapLeaf is at `k+1` or
                    // above.
                    drop(g);
                    drop(p);
                    *seen_newer = true;
                    break;
                }
                if self.frame_of(key)?.is_some() {
                    self.wait_settled(key)?;
                    continue;
                }
                break;
            }
            if let Some(source) = frame {
                return Ok(Some(source));
            }
            if *seen_newer && !after_frame {
                // (iii): the copy again, once, since one may have been
                // installed meanwhile.
                after_frame = true;
                continue;
            }
            // (iv)/(v): under the MapInner's latch, which holds the refs.
            let seen = *seen_newer;
            let choice = parent
                .cell
                .with(key, parked, true, |body| {
                    if !seen && self.frame_of(key)?.is_some() {
                        // A frame is back: (ii) decides.
                        return Ok(Choice::Frame);
                    }
                    let cr = body.refs.get(c).copied().unwrap_or(Ref::NULL);
                    let ir = body.image_refs.get(c).copied().unwrap_or(Ref::NULL);
                    let kept = body.kept.get(c).copied().unwrap_or(Ref::NULL);
                    let base = if let Some(home) = list.get(&self.poison, ikey)? {
                        Some((home, Base::Record))
                    } else if kept.epoch == k && !kept.is_null() {
                        // The home it had at the flip, replaced since.
                        Some((kept, Base::Kept))
                    } else if !cr.is_null()
                        && cr.epoch <= k
                        && (ir.is_null() || ir.epoch < cr.epoch)
                    {
                        // The epoch-`k` home is the current home only when
                        // it is the newer of the two (SF-C8).
                        Some((cr, Base::Current(cr)))
                    } else if !ir.is_null() {
                        Some((ir, Base::Image))
                    } else {
                        None
                    };
                    match base {
                        Some((home, base)) => Ok(Choice::Slot(home, base)),
                        None => {
                            // A null base: the re-check's looks, in their
                            // order, in the hold of the latch that chose.
                            self.fire_wb(HookPoint::MapNullBase, key, NO_FRAME);
                            if self.reserve_find(ikey)?.is_some() {
                                return Ok(Choice::Again);
                            }
                            self.fire_wb(HookPoint::MapRecheckLooked, key, NO_FRAME);
                            if list.get(&self.poison, ikey)?.is_some() {
                                return Ok(Choice::Again);
                            }
                            list.take(&self.poison, i)?;
                            Ok(Choice::None)
                        }
                    }
                })
                .map_err(raise)?;
            match choice {
                Choice::Frame => continue,
                Choice::Again => {
                    after_frame = false;
                    continue;
                }
                Choice::None => return Ok(None),
                Choice::Slot(base, kind) => {
                    // Holding nothing: the read, then the re-check under the
                    // MapInner's latch again.
                    self.fire_wb(HookPoint::MapSourceSlot, key, NO_FRAME);
                    self.map_read_slot(base.slot, page0)?;
                    let seen = *seen_newer;
                    let held = parent
                        .cell
                        .with(key, parked, true, |body| {
                            if !seen && self.frame_of(key)?.is_some() {
                                return Ok(false);
                            }
                            if self.reserve_find(ikey)?.is_some() {
                                return Ok(false);
                            }
                            self.fire_wb(HookPoint::MapRecheckLooked, key, NO_FRAME);
                            if !matches!(kind, Base::Record)
                                && list.get(&self.poison, ikey)?.is_some()
                            {
                                return Ok(false);
                            }
                            if let Base::Current(cr) = kind
                                && body.refs.get(c) != Some(&cr)
                            {
                                return Ok(false);
                            }
                            // The take from a slot is made here, under the
                            // MapInner's latch, with the re-check passed.
                            list.take(&self.poison, i)?;
                            Ok(true)
                        })
                        .map_err(raise)?;
                    if !held {
                        after_frame = false;
                        continue;
                    }
                    let id = map::position_id(Radix::Map, 0, i).map_err(raise)?;
                    // §3.3 on the bytes the device returned: XX001, which a
                    // checkpoint step raises, and so poisons (§9.2).
                    page::verify(page0, &base, id).map_err(raise)?;
                    return Ok(Some(Source::Slot(base)));
                }
            }
        }
    }

    /// Read the page at `slot` into `page` through the page file (M4's slot
    /// read), holding nothing: a read error is 58030 and a short read XX001,
    /// as a load's are.
    fn map_read_slot(&self, slot: u64, page: &mut [u8]) -> Result<(), StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let ps = u64::from(self.page_size());
        let off = slot.checked_mul(ps).ok_or_else(|| {
            raise(StoreError::Corrupt(format!(
                "slot {slot} has no offset in the page file (S-STORE §3.3)"
            )))
        })?;
        let n = self
            .file()
            .read_at(off, page)
            .map_err(|er| raise(StoreError::Env(er)))?;
        if n < page.len() {
            return Err(raise(StoreError::Corrupt(format!(
                "slot {slot} read {n} of {} bytes: the reference names a page past the end of the \
                 file (S-STORE §3.3)",
                page.len()
            ))));
        }
        Ok(())
    }
}
