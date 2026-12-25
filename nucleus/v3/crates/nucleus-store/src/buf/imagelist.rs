//! The image-record list (card A-3c-C, Work 4 and Work 5; S-STORE §13 step
//! 2, §5.6 "Reserve", §5.7; R-1-memory §4.1): the list of `(page, slot, crc)`
//! records that every write of epoch-`k` content made after the flip
//! appends to before it releases the written frame's latch, and the register
//! of the writes in flight that will append (a claim's and a previous-epoch
//! victim's, card A-3c-C-B), under one leaf mutex, reserved at open.
//!
//! Invariants owned here, each rule quoting S-STORE:
//! - **A leaf lock** (§13 step 2: "The list lives in memory outside the pool,
//!   reserved at open (§5.7), under a leaf lock: under it a thread only
//!   appends or reads records, with no I/O and no other lock taken"). Under
//!   the list's mutex a thread reads and writes the list's own arrays and
//!   nothing else: no latch is taken, no hook fires, no I/O is made and
//!   nothing waits. The one thing besides the arrays is the poison mark,
//!   which "is one atomic store that takes no lock" (§9.2 item 1). So the
//!   list's mutex nests inside the epoch gate's, never the reverse: the flip
//!   opens the list under the gate's mutex (`FlipGuard::advance_epoch`'s, in
//!   `gate.rs`, Work 5), and inside a MapInner's latch, which the map phase,
//!   E6 and the touch check take above it (card A-3c-C-C).
//! - **Keyed apart** (§13 step 2: "a page is an LPID, or a map page's
//!   position in image `k`'s radix, counted from the leaf level and keyed
//!   apart from LPIDs, so that no record for a map page can collide with one
//!   for an LPID"): [`ImageKey`]'s two variants never compare equal, although
//!   the MapLeaf at index `i` has the header id `i` the LPID `i` has too
//!   (§5.1), and they hash apart. A map key is made by [`ImageKey::map`]
//!   only, its level counted from the leaf level as `map::position_id`
//!   counts it, so "a radix level added in epoch `k+1` (§4.1 "Growth")
//!   changes no record's meaning". Test `image_list_rules`; mutant
//!   MAP-KEY-AS-LPID (this card's evidence for S-STORE's MAP-POSITION-AS-LPID,
//!   judged at A-3c-C-D).
//! - **One record per LPID page, at most two per map page, at most `F`**
//!   (§13 step 2: the data phase writes no page "the image-record list holds
//!   no earlier record for"; §5.7: "≤ F records, one per page whose epoch-`k`
//!   content was dirty at the flip"): `append` refuses, as an engine
//!   invariant violation, a second record for an `Lpid` key and an `F + 1`st
//!   record; the vector's capacity is `F` and nothing grows it. A map page's
//!   records are at most two (card A-3c-C-C, Work 6's M5; S-OMICRON's T-5):
//!   a §5.2 previous-epoch write's, which [`ImageList::append_pending`]
//!   marks pending until E6 sets the ref, and a claimed copy's, which arises
//!   when the MapLeaf is reloaded after that write and first-touched, since
//!   §5.6 copies a MapLeaf "whether or not its frame is dirty and whatever
//!   slot it was loaded from"; a third is refused. Tests `image_list_rules`,
//!   `map_frees_rewritten_list_slot` (its two-record case);
//!   mutants LIST-DUPLICATE-ALLOWED, LIST-OVERFLOW-ALLOWED, LIST-ALLOC-LAZY.
//! - **Reserved at open** (§5.7: "reserved at open (R-1), so a checkpoint
//!   allocates none of it"): the list's arrays are made by the write-back
//!   constructors through the allocation seam (`alloc`) and the list
//!   allocates never again, [`ImageList::sort`] included, which sorts in
//!   place. Test `list_reserved_at_open`.
//! - **The flip opens it** (§13 step 0 item 2: "open image `k`'s
//!   image-record list (step 2; card S-MU), and set `e := k+1`"; §15's
//!   stand-in S1; "At most one checkpoint runs at a time", §13): the flip
//!   opens the list for image `k` before the epoch moves; a list that is
//!   open and holds records refuses the flip, XX000, and the epoch does not
//!   move. A second stand-in flip over an open, empty list **abandons** the
//!   image before (§15 S1, card S-OMICRON's SF-C11: "a second stand-in flip
//!   before step 2 has built the image the first opened abandons that image
//!   if its list holds no record, and step 2's map phase then builds no later
//!   image in that store"): [`ImageList::abandoned`] stays set, and
//!   `step2_map` refuses on it. Tests `image_list_rules`,
//!   `flip_refuses_open_list`, `map_refuses_after_abandon` (card A-3c-C-C);
//!   mutants FLIP-NO-LIST, ADVANCE-EPOCH-OVER-RECORDS, MAP-ABANDON-UNCHECKED.
//! - **The register's guard** (card A-3c-C-B, Work 3.2's K7 and Work 5a): an
//!   [`InFlight`] holds a frame's entry from the moment its write of epoch-`k`
//!   content begins until the guard drops, on every path. Its leaving
//!   ([`ImageList::deregister_release`]) is a release, not checked against
//!   the mark (card A-3c-B, Work 5), since a write that failed appends no
//!   record; step 2's data phase asks [`ImageList::in_flight`] whether a
//!   frame's write is in flight, and the map phase's drain reads the register
//!   through [`ImageList::begin_map_phase`].
//! - **The map phase's state** (card A-3c-C-C, Work 2; S-STORE 7.26 §13 step
//!   2), under the list's mutex:
//!   - **`taken`** ("A map page whose epoch-`k` content it has taken counts
//!     as written for image `k`"; §5.6 "When it copies": "... unless the map
//!     phase has taken that content for image `e − 1`"; SF-C9): a MapLeaf's
//!     content is taken from its frame under the frame's latch, or from a
//!     slot, or with no base, under its MapInner's latch with the MapLeaf out
//!     of the page table, and only once the slot's re-check passed. So every
//!     reader of [`ImageList::taken`] decides under a latch that excludes the
//!     take: a writer's copy decision and the touch check under the frame's
//!     latch, an evictor's §5.2 record under the victim's, and a claim's
//!     append after its re-check found no take ([`ImageList::append`]'s
//!     refusal). `taken_to` is a prefix: the walk visits MapLeafs in index
//!     order and takes each it reaches, and `last_built` covers every
//!     MapLeaf of an image once the map phase closed the list. Tests
//!     `taken_rules`, `taken_after_read`; mutants TAKEN-NEVER,
//!     TAKEN-BEFORE-READ, E2-TAKEN-RECORDED.
//!   - **The map phase's refusals** (§13 step 2: "an append for a page other
//!     than a map page after it has started is an engine invariant
//!     violation"; S-STORE 7.26: "no record for a map page whose content the
//!     map phase has taken is appended later, whether or not it has built the
//!     page yet, and such an append is an engine invariant violation"; card
//!     S-OMICRON's C9b): `append` refuses an `Lpid` key once the map phase
//!     started, which is after its drain ([`ImageList::start_map`]; the
//!     drain's waits make the list complete, and the append of a write in
//!     flight at the drain is accepted), a `Map { 0, i }` key the walk took,
//!     and a `Map { level, index }` key whose page it built
//!     ([`ImageList::is_built`]). Tests `record_after_take_refused`,
//!     `drain_waits_for_inflight_victim`; mutants RECORD-AFTER-TAKE-ACCEPTED,
//!     STARTED-BEFORE-DRAIN.
//!   - **The pending mark** (S-OMICRON-F1; S-STORE 7.26 §13 step 2: "the
//!     home that a §5.2 write of the page's frame has made and whose parent
//!     ref that write has yet to set (§4.1's two-step write), which §4.4 item
//!     3 counts with the current map: the map phase decides this under the
//!     MapInner's latch, which that write takes to set the ref, and frees no
//!     such home"): a record appended by a previous-epoch write of a MapLeaf
//!     is pending until E6 sets the ref, in the same hold of the MapInner's
//!     latch in which the map phase decides a record slot's release
//!     ([`ImageList::clear_pending`], [`ImageList::names`]; Notes OP-C3), so
//!     a slot is freed once, by one of them. The mark is a per-record array
//!     beside the records, not a field of [`Record`]: 48 bytes a frame bound
//!     the record and its index share (R-1-memory §4.1; test
//!     `image_record_bytes_bound`), which a 40-byte record would pass. Test
//!     `pending_home_kept`; mutant PENDING-HOME-FREED.
//!   - **M1, the sort** (§13 step 2: "each MapLeaf ... with the list's
//!     records for its entries applied"): once the map phase started,
//!     [`ImageList::sort`] orders the records by key in place, a stable
//!     order on the positions, and rebuilds the index in place; `get` then
//!     searches the sorted prefix by binary search and the tail, what was
//!     appended since, by a scan, and [`ImageList::lpid_records`] is the
//!     sorted prefix's `Lpid` records of a range.
//! - **Fail-stop** (card A-3c-B; S-STORE §9.2): every refusal is an engine
//!   invariant violation, [`StoreError::Internal`] (XX000), raised with
//!   [`Context::Operation`] before the list's mutex is released (BUF-RAISE);
//!   a call that changes the list checks the mark before it takes the mutex
//!   and again under it (BUF-CHECK); the two diagnostics are reports, not
//!   checked against the mark; nothing here waits on a condition variable.
//!
//! Tests `image_list_rules`, `flip_refuses_open_list`,
//! `list_reserved_at_open`, `image_record_bytes_bound` (card A-3c-C), and
//! card A-3c-C-C's in `tests/ck_map.rs`.

use nucleus_env::File;

use super::alloc::{AllocSeam, boxed_slice, reserve_exact};
use super::frame::FrameId;
use super::pool::Pool;
use super::sizing::PoolSizing;
use super::sync::{Mutex, Primitives, StdPrimitives};
use crate::meta::Ref;
use crate::poison::{Context, Poison};
use crate::store::StoreError;

/// The tag an LPID's record carries before the hash's finaliser mixes it
/// (Work 4.1): the first 32 bits of MurmurHash3's 64-bit constant, which the
/// rotate below moves to the high half, where a map key's small tag never
/// reaches.
const LPID_TAG: u64 = 0x5bd1_e995;

/// A link of the index that names no next record: the end of a bucket's
/// chain (Work 2 of card A-3c-C-C: the links are `u32`, a record's position,
/// which is below the pool's `2^31` frames, and this value is none's).
const NO_LINK: u32 = u32::MAX;

/// A page as the image-record list keys it (S-STORE §13 step 2: "a page is
/// an LPID, or a map page's position in image `k`'s radix, counted from the
/// leaf level and keyed apart from LPIDs, so that no record for a map page
/// can collide with one for an LPID and a radix level added in epoch `k+1`
/// (§4.1 "Growth") changes no record's meaning"; §5.1, which keys the page
/// table apart the same way). The derived order puts every `Lpid` before
/// every `Map`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ImageKey {
    /// A page named by its LPID (§1).
    Lpid(u64),
    /// A map page named by its position in image `k`'s radix (§4.1).
    Map {
        /// The page's level, counted from the leaf level as `map::position_id`
        /// counts it: a MapLeaf's is 0, its parent's 1.
        level: u8,
        /// The page's index at that level (§4.1): the MapLeaf at index `i`
        /// maps LPIDs `[i·f, (i+1)·f)`.
        index: u64,
    },
}

impl ImageKey {
    /// The one constructor of a map key (card A-3c-C, Work 4.1): the map
    /// page at `level`, counted from the leaf level as `map::position_id`
    /// counts it, and `index`. Every map record is keyed through it, so
    /// none can be keyed as an LPID (S-STORE's MAP-POSITION-AS-LPID).
    pub fn map(level: u8, index: u64) -> ImageKey {
        ImageKey::Map { level, index }
    }

    /// The key's 64-bit hash, which places a record in the list's index and
    /// nothing more (equality is the enum's): the pair `(tag, value)` is
    /// `(0x5bd1_e995, x)` for `Lpid(x)` and `(level + 1, index)` for a map
    /// key; `value` xor the tag rotated left by 32 goes through MurmurHash3's
    /// 64-bit finaliser, wrapping. Pinned by the card, so the index's chains
    /// are the same on every target.
    pub fn hash64(&self) -> u64 {
        let (tag, value) = match *self {
            ImageKey::Lpid(x) => (LPID_TAG, x),
            ImageKey::Map { level, index } => (u64::from(level) + 1, index),
        };
        let mut h = value ^ tag.rotate_left(32);
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^= h >> 33;
        h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        h ^= h >> 33;
        h
    }
}

/// One record of the list (S-STORE §13 step 2: every write of epoch-`k`
/// content "appends `(page, slot, crc)` to the image-record list before it
/// releases the written frame's latch"): the page, by its [`ImageKey`], and
/// the home the write gave it. Whether the record is pending (S-OMICRON-F1)
/// is kept beside the records, not in them: the module doc's rule on the
/// pending mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Record {
    /// The page the write was of.
    pub key: ImageKey,
    /// Its epoch-`k` home: `(slot, epoch, crc)`.
    pub home: Ref,
}

/// The image-record list's counters (card A-3c-C, Work 4.3; a report, which
/// [`Pool::image_list_info`] answers and may be stale once returned).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageListInfo {
    /// The image the list is open for: `k` of the flip that opened it
    /// (§13 step 0 item 2), or `None` before any flip and after `close`.
    pub image: Option<u32>,
    /// How many records the list holds (at most `F`, §5.7).
    pub records: u32,
    /// How many writes are in the register: the epoch-`k` writes in flight
    /// that have yet to append (card A-3c-C-B).
    pub in_flight: u32,
}

/// The list's map-phase state (card A-3c-C-C, Work 2; a report, which
/// [`Pool::image_map_info`] answers and may be stale once returned).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageMapInfo {
    /// Whether the map phase started: [`ImageList::start_map`] ran, once the
    /// drain was done, and the list was not closed since.
    pub map_started: bool,
    /// Every MapLeaf with an index below this has had its epoch-`k` content
    /// taken (a prefix).
    pub taken_to: u64,
    /// The last page the walk completed, as its leaf-range end
    /// `(index + 1)·f^level` and its level.
    pub built: (u64, u8),
    /// How many records [`ImageList::sort`] ordered: the sorted prefix.
    pub sorted: u32,
    /// The image whose map phase last closed the list.
    pub last_built: Option<u32>,
    /// Whether a stand-in flip abandoned an image in this store (§15 S1).
    pub abandoned: bool,
}

/// The list under its mutex (Work 4.2): all of it, and nothing that latches,
/// fires, reads a file or waits.
struct State {
    /// The image the list is open for.
    image: Option<u32>,
    /// The map's fanout `f` (§4.1), which names a page's leaf-range end.
    fanout: u64,
    /// The records, in the order appended until the sort, by key after it;
    /// capacity `F`, never grown.
    records: Vec<Record>,
    /// `buckets.len() − 1`: the hash's mask.
    mask: u64,
    /// The index's bucket heads: a record's position, `None` for no record.
    buckets: Box<[Option<u32>]>,
    /// Each record's link to the next record of its bucket, `NO_LINK` at
    /// the chain's end.
    next: Box<[u32]>,
    /// Each record's pending mark (the module doc's rule on it), one per
    /// record, beside it so that the two move together.
    pending: Box<[bool]>,
    /// The in-flight register: the frames whose epoch-`k` writes have yet to
    /// append. `sizing().threads + 1` entries.
    in_flight: Box<[Option<FrameId>]>,
    /// The map phase's state (card A-3c-C-C, Work 2).
    map_started: bool,
    taken_to: u64,
    built: (u64, u8),
    sorted: u32,
    last_built: Option<u32>,
    abandoned: bool,
}

impl State {
    /// A link of the index that does not name a record the list holds: an
    /// engine invariant violation (§9.2: XX000).
    fn broken(what: &str) -> StoreError {
        StoreError::Internal(format!("the image-record list's index is broken: {what}"))
    }

    /// `pos` as an index into the per-record arrays.
    fn at(pos: u32) -> Result<usize, StoreError> {
        usize::try_from(pos).map_err(|_| Self::broken("a record position past usize"))
    }

    /// The bucket `key` hashes to.
    fn bucket(&self, key: ImageKey) -> Result<usize, StoreError> {
        usize::try_from(key.hash64() & self.mask).map_err(|_| Self::broken("a bucket past usize"))
    }

    /// The first record of `key`'s bucket.
    fn head(&self, key: ImageKey) -> Result<Option<u32>, StoreError> {
        self.buckets
            .get(self.bucket(key)?)
            .copied()
            .ok_or_else(|| Self::broken("a bucket out of range"))
    }

    /// Set the first record of `key`'s bucket.
    fn set_head(&mut self, key: ImageKey, pos: Option<u32>) -> Result<(), StoreError> {
        let b = self.bucket(key)?;
        let head = self
            .buckets
            .get_mut(b)
            .ok_or_else(|| Self::broken("a bucket out of range"))?;
        *head = pos;
        Ok(())
    }

    /// Record `pos`'s link.
    fn link(&self, pos: u32) -> Result<Option<u32>, StoreError> {
        self.next
            .get(Self::at(pos)?)
            .copied()
            .ok_or_else(|| Self::broken("a record position out of range"))
            .map(|l| (l != NO_LINK).then_some(l))
    }

    /// Set record `pos`'s link.
    fn set_link(&mut self, pos: u32, next: Option<u32>) -> Result<(), StoreError> {
        let place = self
            .next
            .get_mut(Self::at(pos)?)
            .ok_or_else(|| Self::broken("a record position out of range"))?;
        *place = next.unwrap_or(NO_LINK);
        Ok(())
    }

    /// Record `pos`.
    fn record(&self, pos: u32) -> Result<&Record, StoreError> {
        self.records
            .get(Self::at(pos)?)
            .ok_or_else(|| Self::broken("a record position out of range"))
    }

    /// Visit, in the order `key`'s bucket chain holds them, every record of
    /// the list for `key`: `f` with its position. A chain holds one link per
    /// record, so more links than records is a cycle, an engine invariant
    /// violation that stops here rather than loops.
    fn walk(
        &self,
        key: ImageKey,
        mut f: impl FnMut(u32) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut cur = self.head(key)?;
        for _ in 0..self.records.len() {
            match cur {
                None => return Ok(()),
                Some(pos) => {
                    if self.record(pos)?.key == key {
                        f(pos)?;
                    }
                    cur = self.link(pos)?;
                }
            }
        }
        match cur {
            None => Ok(()),
            Some(_) => Err(Self::broken("a bucket chain with more links than records")),
        }
    }

    /// The positions of the list's records for `key`, in the order its chain
    /// holds them, written into `out`: how many were written. A caller that
    /// changes the list by them does so once the walk is done.
    fn positions_of(&self, key: ImageKey, out: &mut [u32]) -> Result<usize, StoreError> {
        let mut n = 0usize;
        self.walk(key, |pos| {
            let place = out.get_mut(n).ok_or_else(|| {
                Self::broken("more records for a key than the caller has room for")
            })?;
            *place = pos;
            n += 1;
            Ok(())
        })?;
        Ok(n)
    }

    /// The position of the list's record for `key` if it holds one: the one
    /// appended first, the lowest position, whether the key has one record
    /// or two (a map page's), so that a read before [`Self::sort`] and the
    /// sorted prefix's binary search after it answer the same record.
    fn find(&self, key: ImageKey) -> Result<Option<u32>, StoreError> {
        let mut first = None;
        self.walk(key, |pos| {
            if first.is_none_or(|f| pos < f) {
                first = Some(pos);
            }
            Ok(())
        })?;
        Ok(first)
    }

    /// How many records the list holds for `key`.
    fn count(&self, key: ImageKey) -> Result<u32, StoreError> {
        let mut n = 0u32;
        self.walk(key, |_| {
            n = n.saturating_add(1);
            Ok(())
        })?;
        Ok(n)
    }

    /// The leaf-range end of the map page at `(level, index)` (card
    /// A-3c-C-C, Work 2; §4.1: "the MapInner at level `L` and index `j`
    /// covers MapLeaf indexes `[j·f^L, (j+1)·f^L)`"): `(index + 1)·f^level`.
    fn end(&self, level: u8, index: u64) -> Result<u64, StoreError> {
        index
            .checked_add(1)
            .and_then(|e| {
                self.fanout
                    .checked_pow(u32::from(level))
                    .and_then(|p| e.checked_mul(p))
            })
            .ok_or_else(|| Self::broken("a map page's leaf-range end passed u64"))
    }

    /// Whether the map phase completed the page at `(level, index)`: its
    /// range end is below the last completed page's, or equal to it with the
    /// page's level at most that page's (post-order completes pages in order
    /// of the end, a descendant before its ancestor, whose end is the same).
    fn is_built(&self, level: u8, index: u64) -> Result<bool, StoreError> {
        let end = self.end(level, index)?;
        Ok(end < self.built.0 || (end == self.built.0 && level <= self.built.1))
    }

    /// Whether the map phase took MapLeaf `i`'s content for image `k` (card
    /// A-3c-C-C, Work 2; the module doc's rule on `taken`): open for `k`,
    /// started (after its drain), and `i < taken_to`; or `k` the image whose
    /// map phase closed the list, which took every MapLeaf of it.
    fn taken(&self, i: u64, k: u32) -> bool {
        (self.image == Some(k) && self.map_started && i < self.taken_to)
            || self.last_built == Some(k)
    }

    /// Take `f` out of the register (card A-3c-C-B): under the list's mutex.
    fn leave(s: &mut State, f: FrameId) -> Result<(), StoreError> {
        let taken = s
            .in_flight
            .iter_mut()
            .find(|e| **e == Some(f))
            .ok_or_else(|| {
                StoreError::Internal(format!(
                    "frame {} is not in the image-record list's register",
                    f.0
                ))
            })?;
        *taken = None;
        Ok(())
    }
}

/// The image-record list and the register (card A-3c-C, Work 4), under one
/// facade mutex that is a leaf (the module doc's rule).
pub(crate) struct ImageList<P: Primitives> {
    /// The seam the list was made through, kept for the `test-hooks` seam
    /// `Pool::set_fail_alloc_after_open`, whose flag it carries (card
    /// A-3c-C, Work 3). It is test-seam state, as `Pool`'s hook and fault
    /// are, so it exists under `test-hooks` only: on a correct build nothing
    /// allocates through it again (§5.7), and the next cards' tables and
    /// buffers are made, as this list is, through a seam of their own at
    /// construction.
    #[cfg(feature = "test-hooks")]
    pub(crate) seam: AllocSeam<P>,
    /// The list, under its mutex.
    state: Mutex<P, State>,
}

/// Whether a call into the list takes its mutex as an acquisition or as a
/// report (card A-3c-B, Work 5: "The releases, the guards' methods on what a
/// thread holds and the read-only report and test seams are not checked").
#[derive(Clone, Copy)]
enum Entry {
    /// A call that changes the list: it checks the mark before the mutex and
    /// again under it (BUF-CHECK, §9.2 item 2).
    Acquire,
    /// A call that only reads: not checked against the mark.
    Report,
}

impl<P: Primitives> ImageList<P> {
    /// Build the list of a pool with `sizing` and the map's fanout `fanout`
    /// (Work 4.2; §5.7: "reserved at open"): `F` records with room for `F`
    /// and no more, their links and pending marks, an index of
    /// `next_power_of_two(2F)` bucket heads, and a register of
    /// `sizing().threads + 1` entries, each through a seam whose flag is
    /// clear: the pool does not exist yet, so none can be set. Nothing here
    /// marks (card A-3c-B, Work 3.7).
    ///
    /// # Errors
    ///
    /// [`StoreError::OutOfMemory`] (53200) if an allocation fails;
    /// [`StoreError::Invalid`] if a size does not fit this target.
    pub(crate) fn new(sizing: &PoolSizing, fanout: u64) -> Result<ImageList<P>, StoreError> {
        let seam: AllocSeam<P> = AllocSeam::new();
        let too_wide = || StoreError::Invalid("image-record list: a size past usize".into());
        let frames = usize::try_from(sizing.frames).map_err(|_| too_wide())?;
        let heads = frames
            .checked_mul(2)
            .and_then(|twice| twice.checked_next_power_of_two())
            .ok_or_else(too_wide)?;
        let entries = usize::try_from(sizing.threads)
            .map_err(|_| too_wide())?
            .checked_add(1)
            .ok_or_else(too_wide)?;
        let mut records: Vec<Record> = Vec::new();
        reserve_exact(&mut records, frames, &seam)?;
        let buckets = boxed_slice(heads, None, &seam)?;
        let next = boxed_slice(frames, NO_LINK, &seam)?;
        let pending = boxed_slice(frames, false, &seam)?;
        let in_flight = boxed_slice(entries, None, &seam)?;
        // `heads` is a power of two of at least 2, so the mask is exact.
        let mask = u64::try_from(heads - 1).map_err(|_| too_wide())?;
        Ok(ImageList {
            #[cfg(feature = "test-hooks")]
            seam,
            state: Mutex::new(State {
                image: None,
                fanout,
                records,
                mask,
                buckets,
                next,
                pending,
                in_flight,
                map_started: false,
                taken_to: 0,
                built: (0, 0),
                sorted: 0,
                last_built: None,
                abandoned: false,
            }),
        })
    }

    /// Run `f` under the list's mutex, with `entry`'s checks (card A-3c-B,
    /// Work 8: BUF-CHECK and BUF-RAISE). An error `f` finds is raised before
    /// the mutex is released: the guard is still held while the mark is made.
    /// Nothing else happens under the mutex, which is a leaf.
    fn under<R>(
        &self,
        poison: &Poison<P>,
        entry: Entry,
        f: impl FnOnce(&mut State) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        if let Entry::Acquire = entry {
            // Before anything is touched.
            poison.check()?;
        }
        let mut s = self
            .state
            .lock()
            .map_err(|e| poison.raise(e, Context::Operation))?;
        if let Entry::Acquire = entry
            && let Err(stopped) = poison.check()
        {
            // The mark was made since: the mutex, just taken, is given back.
            drop(s);
            return Err(stopped);
        }
        f(&mut s).map_err(|e| poison.raise(e, Context::Operation))
    }

    /// Open the list for `image` (card A-3c-C, Work 5; §13 step 0 item 2):
    /// a list never opened, closed, or open with no record opens for it;
    /// a list open with a record refuses, XX000, since its image's records
    /// await step 2's map phase and "At most one checkpoint runs at a time"
    /// (§13). A list re-opened while empty abandons the image before, which
    /// no step 2 built (§15 S1; card S-OMICRON's SF-C11): the store builds
    /// no later image, and `step2_map` refuses.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] for a list that holds records, raised;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn open_for(&self, poison: &Poison<P>, image: u32) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| match s.image {
            None => {
                s.image = Some(image);
                Ok(())
            }
            Some(_) if s.records.is_empty() => {
                s.image = Some(image);
                s.abandoned = true;
                Ok(())
            }
            Some(k) => Err(StoreError::Internal(format!(
                "a flip while image {k}'s records await step 2's map phase: two checkpoints \
                 at once (S-STORE §13)"
            ))),
        })
    }

    /// The refusals `append` makes for a map page's record once the map
    /// phase started, after its drain (card A-3c-C-C, Work 2; §13 step 2:
    /// "an append for a page other than a map page after it has started is
    /// an engine invariant violation"; S-STORE 7.26 §13 step 2: "no record
    /// for a map page whose content the map phase has taken is appended
    /// later, whether or not it has built the page yet, and such an append
    /// is an engine invariant violation"): under the mutex, which the caller
    /// holds.
    fn refuse_taken(s: &State, key: ImageKey) -> Result<(), StoreError> {
        match key {
            ImageKey::Lpid(x) => {
                if s.map_started {
                    return Err(StoreError::Internal(format!(
                        "a record for LPID {x} appended to the image-record list after the map \
                         phase began (S-STORE §13 step 2)"
                    )));
                }
                Ok(())
            }
            ImageKey::Map { level: 0, index } => {
                if s.image.is_some_and(|k| s.taken(index, k)) {
                    return Err(StoreError::Internal(format!(
                        "a record for MapLeaf {index} appended after the map phase took its \
                         content (S-STORE §13 step 2)"
                    )));
                }
                Ok(())
            }
            ImageKey::Map { level, index } => {
                if s.is_built(level, index)? {
                    return Err(StoreError::Internal(format!(
                        "a record for the map page at ({level}, {index}) appended after the map \
                         phase built it (S-STORE §13 step 2)"
                    )));
                }
                Ok(())
            }
        }
    }

    /// Append the record of a write of epoch-`k` content (Work 4.3; §13
    /// step 2): `key`'s page was written to `home`, and the record is not
    /// pending ([`Self::append_pending`] appends one that is).
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`], raised, if the list is not open, if it
    /// holds `F` records (§5.7: "≤ F records"), if the map phase started
    /// and `key` is an `Lpid`'s or a map page's it took or built, if it holds a
    /// record for an `Lpid` key (one record per page, §13 step 2), or if it
    /// holds two for a map key (the module doc's rule);
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn append(
        &self,
        poison: &Poison<P>,
        key: ImageKey,
        home: Ref,
    ) -> Result<(), StoreError> {
        self.append_with(poison, key, home, false)
    }

    /// Append a **pending** record for the map page `key` (card A-3c-C-C,
    /// Work 4; S-OMICRON-F1; S-STORE 7.26 §13 step 2): the record of a §5.2
    /// previous-epoch write of a MapLeaf, made under the victim's latch
    /// before the evictor sets the MapLeaf's ref, so the home is one "whose
    /// parent ref that write has yet to set (§4.1's two-step write)". The
    /// map phase frees no pending home (M5), and E6 clears the mark
    /// ([`Self::clear_pending`]) in the hold that sets the ref.
    ///
    /// # Errors
    ///
    /// As [`Self::append`], and [`StoreError::Internal`] for an `Lpid` key,
    /// which no two-step write makes.
    pub(crate) fn append_pending(
        &self,
        poison: &Poison<P>,
        key: ImageKey,
        home: Ref,
    ) -> Result<(), StoreError> {
        self.append_with(poison, key, home, true)
    }

    /// [`Self::append`] and [`Self::append_pending`]: one append, with the
    /// record pending iff `pending` and `key` a map page's.
    fn append_with(
        &self,
        poison: &Poison<P>,
        key: ImageKey,
        home: Ref,
        pending: bool,
    ) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            if s.image.is_none() {
                return Err(StoreError::Internal(
                    "an append to the image-record list, which is open for no image (S-STORE \
                     §13 step 0 item 2 opens it)"
                        .into(),
                ));
            }
            if pending && !matches!(key, ImageKey::Map { .. }) {
                return Err(StoreError::Internal(format!(
                    "a pending record for {key:?}: only a MapLeaf's two-step write makes one \
                     (S-STORE §4.1, §13 step 2)"
                )));
            }
            Self::refuse_taken(s, key)?;
            // The links are one per record, so their count is the list's `F`.
            if s.records.len() >= s.next.len() {
                return Err(StoreError::Internal(format!(
                    "an append to the image-record list, which holds {} records, all of its F \
                     (S-STORE §5.7: \"≤ F records\")",
                    s.records.len()
                )));
            }
            match key {
                // One record per LPID page (§13 step 2: the data phase writes
                // no page "the image-record list holds no earlier record
                // for").
                ImageKey::Lpid(_) => {
                    if s.find(key)?.is_some() {
                        return Err(StoreError::Internal(format!(
                            "a second record for {key:?} in the image-record list (S-STORE §13 \
                             step 2: the list holds at most one record per page)"
                        )));
                    }
                }
                // A map page's: at most two, a §5.2 write's and a claimed
                // copy's (the module doc's rule; S-OMICRON's T-5).
                ImageKey::Map { .. } => {
                    if s.count(key)? >= 2 {
                        return Err(StoreError::Internal(format!(
                            "a third record for {key:?} in the image-record list (S-STORE §13 \
                             step 2, §5.6: a map page has a §5.2 write's record and a claimed \
                             copy's)"
                        )));
                    }
                }
            }
            let pos = u32::try_from(s.records.len())
                .map_err(|_| State::broken("a record position past u32"))?;
            // Pushed before it is linked, so that a list which lost its
            // bound above grows here, where `image_list_rules` counts it,
            // and not only in the index's own refusal.
            s.records.push(Record { key, home });
            let old = s.head(key)?;
            s.set_link(pos, old)?;
            *s.pending
                .get_mut(State::at(pos)?)
                .ok_or_else(|| State::broken("a record position out of range"))? = pending;
            s.set_head(key, Some(pos))?;
            Ok(())
        })
    }

    /// The home the list records for `key`, if it holds a record for it
    /// (Work 4.3; card A-3c-C-C, Work 2's M1): the key's record appended
    /// first, the lowest position, before and after [`Self::sort`] alike. After [`Self::sort`] the sorted prefix is
    /// searched by binary search and the tail by a scan; before it the
    /// index's chain is walked. A report, not checked against the mark.
    ///
    /// # Errors
    ///
    /// An engine invariant violation of the index, raised;
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn get(&self, poison: &Poison<P>, key: ImageKey) -> Result<Option<Ref>, StoreError> {
        self.under(poison, Entry::Report, |s| {
            if s.sorted == 0 {
                return Ok(match s.find(key)? {
                    Some(pos) => Some(s.record(pos)?.home),
                    None => None,
                });
            }
            let sorted =
                usize::try_from(s.sorted).map_err(|_| State::broken("a count past usize"))?;
            let prefix = s
                .records
                .get(..sorted)
                .ok_or_else(|| State::broken("a sorted count past the records"))?;
            if let Ok(at) = prefix.binary_search_by(|r| r.key.cmp(&key)) {
                // The first of the key's records: the sort is stable.
                let mut at = at;
                while at > 0
                    && prefix
                        .get(at - 1)
                        .ok_or_else(|| State::broken("a position out of range"))?
                        .key
                        == key
                {
                    at -= 1;
                }
                return Ok(Some(
                    prefix
                        .get(at)
                        .ok_or_else(|| State::broken("a position out of range"))?
                        .home,
                ));
            }
            let tail = s
                .records
                .get(sorted..)
                .ok_or_else(|| State::broken("a sorted count past the records"))?;
            Ok(tail.iter().find(|r| r.key == key).map(|r| r.home))
        })
    }

    /// The sorted prefix's `Lpid` records for LPIDs in `[lo, hi)`, as the
    /// range of their positions (card A-3c-C-C, Work 2's M5; §13 step 2:
    /// "each MapLeaf from its epoch-`k` content with the list's records for
    /// its entries applied"): since the derived order of [`ImageKey`] puts
    /// every `Lpid` before every `Map` and LPIDs in order, and an `Lpid` key
    /// has one record, they are contiguous. Read each with
    /// [`Self::record_at`]. Empty if [`Self::sort`] did not run. A report.
    ///
    /// # Errors
    ///
    /// An engine invariant violation of a count, raised;
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn lpid_records(
        &self,
        poison: &Poison<P>,
        lo: u64,
        hi: u64,
    ) -> Result<core::ops::Range<u32>, StoreError> {
        self.under(poison, Entry::Report, |s| {
            let sorted =
                usize::try_from(s.sorted).map_err(|_| State::broken("a count past usize"))?;
            let prefix = s
                .records
                .get(..sorted)
                .ok_or_else(|| State::broken("a sorted count past the records"))?;
            if lo >= hi {
                return Ok(0..0);
            }
            let start = prefix.partition_point(|r| r.key < ImageKey::Lpid(lo));
            let end = prefix.partition_point(|r| r.key <= ImageKey::Lpid(hi - 1));
            Ok(
                u32::try_from(start).map_err(|_| State::broken("a position past u32"))?
                    ..u32::try_from(end).map_err(|_| State::broken("a position past u32"))?,
            )
        })
    }

    /// Record `pos` of the sorted prefix (card A-3c-C-C, Work 2): a report.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] if `pos` is past the sorted prefix, raised.
    pub(crate) fn record_at(&self, poison: &Poison<P>, pos: u32) -> Result<Record, StoreError> {
        self.under(poison, Entry::Report, |s| {
            if pos >= s.sorted {
                return Err(State::broken("a record read past the sorted prefix"));
            }
            Ok(*s.record(pos)?)
        })
    }

    /// Every record the list holds for MapLeaf `i` (card A-3c-C-C, Work 6's
    /// M5; "for every record the list holds for the key (there may be two:
    /// a §5.2 write's and a claimed copy's, T-5)"): each home and whether it
    /// is pending, written into `out` in the list's order; how many were
    /// written. A report.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] if the list holds more than `out.len()`,
    /// raised; [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn map_records(
        &self,
        poison: &Poison<P>,
        i: u64,
        out: &mut [(Ref, bool)],
    ) -> Result<usize, StoreError> {
        let mut n = 0usize;
        self.under(poison, Entry::Report, |s| {
            s.walk(ImageKey::map(0, i), |pos| {
                let place = out.get_mut(n).ok_or_else(|| {
                    State::broken("more records for a map page than any write makes")
                })?;
                *place = (
                    s.record(pos)?.home,
                    *s.pending
                        .get(State::at(pos)?)
                        .ok_or_else(|| State::broken("a record position out of range"))?,
                );
                n += 1;
                Ok(())
            })
        })?;
        Ok(n)
    }

    /// Enter `f` in the register: an epoch-`k` write in flight that has yet
    /// to append its record (card A-3c-C-B's claim and previous-epoch
    /// victim; §5.6 "Reserve", §5.2).
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] if every entry is taken, raised;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn register(&self, poison: &Poison<P>, f: FrameId) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            let entries = s.in_flight.len();
            let free = s
                .in_flight
                .iter_mut()
                .find(|e| e.is_none())
                .ok_or_else(|| {
                    StoreError::Internal(format!(
                        "a registration in the image-record list's register, whose {entries} \
                         entries are all taken (R-1-memory §4.3)"
                    ))
                })?;
            *free = Some(f);
            Ok(())
        })
    }

    /// Leave the register: `f`'s write has appended its record (card
    /// A-3c-C-B).
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] if `f` is not registered, raised;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn deregister(&self, poison: &Poison<P>, f: FrameId) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| State::leave(s, f))
    }

    /// Leave the register as a release: [`Self::deregister`]'s effect with no
    /// check of the mark (card A-3c-B, Work 5: "The releases, the guards'
    /// methods on what a thread holds and the read-only report and test seams
    /// are not checked"). It is the `Drop` of an [`InFlight`] guard, whose
    /// thread may be leaving a path that failed and marked the store: that
    /// write appends no record, so its entry goes whatever the mark says.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] if `f` is not registered, raised;
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn deregister_release(
        &self,
        poison: &Poison<P>,
        f: FrameId,
    ) -> Result<(), StoreError> {
        self.under(poison, Entry::Report, |s| State::leave(s, f))
    }

    /// Whether the register holds `f`: a write of epoch-`k` content by that
    /// frame is in flight and has yet to append its record (card A-3c-C-B,
    /// Work 6's D1; §5.2, §13 step 2). A report, not checked against the
    /// mark.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn in_flight(&self, poison: &Poison<P>, f: FrameId) -> Result<bool, StoreError> {
        self.under(poison, Entry::Report, |s| {
            Ok(s.in_flight.contains(&Some(f)))
        })
    }

    /// Close the list (Work 4.3; §5.7: "emptied once the map phase has
    /// applied them"; A-3c-C-C's map phase calls it): records, index, the
    /// pending marks and register emptied, open for no image, the map
    /// phase's prefix, walk and sort cleared, and `last_built` the image
    /// whose map phase closed it, so every MapLeaf of that image counts as
    /// taken for it (the module doc's rule on `taken`). `abandoned` stays
    /// what it was: a store whose stand-in flip abandoned an image builds no
    /// later one.
    ///
    /// # Errors
    ///
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn close(&self, poison: &Poison<P>) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            let image = s.image;
            s.records.clear();
            s.buckets.fill(None);
            s.next.fill(NO_LINK);
            s.pending.fill(false);
            s.in_flight.fill(None);
            s.image = None;
            s.map_started = false;
            s.taken_to = 0;
            s.built = (0, 0);
            s.sorted = 0;
            if let Some(k) = image {
                s.last_built = Some(k);
            }
            Ok(())
        })
    }

    /// The counters of the list (Work 4.3): a report.
    ///
    /// # Errors
    ///
    /// An engine invariant violation of a count past `u32`, raised;
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn info(&self, poison: &Poison<P>) -> Result<ImageListInfo, StoreError> {
        self.under(poison, Entry::Report, |s| {
            let in_flight = s.in_flight.iter().filter(|e| e.is_some()).count();
            Ok(ImageListInfo {
                image: s.image,
                records: u32::try_from(s.records.len())
                    .map_err(|_| State::broken("a record count past u32"))?,
                in_flight: u32::try_from(in_flight)
                    .map_err(|_| State::broken("a register count past u32"))?,
            })
        })
    }

    /// The list's map-phase state (card A-3c-C-C, Work 2): a report.
    ///
    /// # Errors
    ///
    /// An engine invariant violation of a count past `u32`, raised;
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn map_info(&self, poison: &Poison<P>) -> Result<ImageMapInfo, StoreError> {
        self.under(poison, Entry::Report, |s| {
            Ok(ImageMapInfo {
                map_started: s.map_started,
                taken_to: s.taken_to,
                built: s.built,
                sorted: s.sorted,
                last_built: s.last_built,
                abandoned: s.abandoned,
            })
        })
    }

    // ---- The map phase's state (card A-3c-C-C, Work 2) ----

    /// **M0's first step**: the map phase's drain begins (card A-3c-C-C,
    /// Work 6; §13 step 2: "then the **map phase**, once the data phase has
    /// ended and no write of epoch-`k` content is in flight ... it waits on
    /// each such write's latched frame, holding no latch, so the list is
    /// complete when it starts"): the register is copied into `buf`, the map
    /// phase's own register buffer, which the drain then walks, every entry
    /// of it: a write that leaves empties its entry in place and a
    /// registration takes the first empty one, so a write in flight can sit
    /// past a hole. The copy changes nothing here (amendment RW-1): the
    /// phase starts at [`Self::start_map`], once the drain is done, so an
    /// `Lpid` append of a write in flight at the drain is still accepted.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] if the list is open for no image or `buf` is
    /// shorter than the register, raised;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn begin_map_phase(
        &self,
        poison: &Poison<P>,
        buf: &mut [Option<FrameId>],
    ) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            if s.image.is_none() {
                return Err(StoreError::Internal(
                    "the map phase began while the image-record list is open for no image \
                     (S-STORE §13 step 0 item 2 opens it)"
                        .into(),
                ));
            }
            if buf.len() < s.in_flight.len() {
                return Err(State::broken("a register buffer shorter than the register"));
            }
            let (dst, _) = buf.split_at_mut(s.in_flight.len());
            dst.copy_from_slice(&s.in_flight);
            Ok(())
        })
    }

    /// **M0's last step**: the map phase starts (card A-3c-C-C, Work 2 and
    /// Work 6; amendment RW-1; §13 step 2: "it waits on each such write's
    /// latched frame, holding no latch, so the list is complete when it
    /// starts, and an append for a page other than a map page after it has
    /// started is an engine invariant violation"): `map_started` is set,
    /// called by the checkpointer once its drain waited on every frame the
    /// register's copy held. Until here the append of a §5.2 previous-epoch
    /// victim or of a claim in flight at the drain is accepted; from here an
    /// `Lpid` append is an engine invariant violation ([`Self::append`]'s
    /// refusal), and a MapLeaf counts as taken from `taken_to` on
    /// ([`Self::taken`]).
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] if the list is open for no image, raised;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn start_map(&self, poison: &Poison<P>) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            if s.image.is_none() {
                return Err(StoreError::Internal(
                    "the map phase started while the image-record list is open for no image \
                     (S-STORE §13 step 0 item 2 opens it)"
                        .into(),
                ));
            }
            s.map_started = true;
            Ok(())
        })
    }

    /// The map phase took MapLeaf `i`'s content for image `k` (card
    /// A-3c-C-C, Work 2; §13 step 2: "A map page whose epoch-`k` content it
    /// has taken counts as written for image `k`"): every MapLeaf below `i`
    /// was taken before it, so `taken_to` is `max(taken_to, i + 1)`. The
    /// caller holds the latch the take is made under (the module doc's rule
    /// on `taken`).
    ///
    /// # Errors
    ///
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn take(&self, poison: &Poison<P>, i: u64) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            s.taken_to = s.taken_to.max(i.saturating_add(1));
            Ok(())
        })
    }

    /// Whether the map phase took MapLeaf `i`'s content for image `k` (card
    /// A-3c-C-C, Work 2; the module doc's rule on `taken`): the list is open
    /// for `k`, the map phase started and `i < taken_to`; or `k` is the image
    /// whose map phase last closed the list, which took every MapLeaf of it.
    /// A report.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn taken(&self, poison: &Poison<P>, i: u64, k: u32) -> Result<bool, StoreError> {
        self.under(poison, Entry::Report, |s| Ok(s.taken(i, k)))
    }

    /// The map phase completed the page at `(level, index)`, written or not
    /// (card A-3c-C-C, Work 2): the walk's last completed page is it, as its
    /// leaf-range end and its level. Post-order completes pages in order of
    /// that end, so [`Self::is_built`] reads one comparison.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] if the end passes a `u64`, raised;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn mark_built(
        &self,
        poison: &Poison<P>,
        level: u8,
        index: u64,
    ) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            let end = s.end(level, index)?;
            s.built = (end, level);
            Ok(())
        })
    }

    /// Whether the list still names MapLeaf `i`'s superseded home `slot`
    /// (card A-3c-C-C, Work 5; §4.4's last paragraph: "an eviction home of a
    /// MapLeaf that no image-record list names, whatever epoch its ref
    /// carries"): a record for `Map { 0, i }` with that slot exists and the
    /// map phase has not built the MapLeaf. Once it has, M5 decided that
    /// slot's release under the same MapInner latch (Notes OP-C3), so the
    /// evictor is the one to free it. A report.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] of the index or of a leaf-range end, raised;
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn names(&self, poison: &Poison<P>, i: u64, slot: u64) -> Result<bool, StoreError> {
        self.under(poison, Entry::Report, |s| {
            let mut named = false;
            s.walk(ImageKey::map(0, i), |pos| {
                if s.record(pos)?.home.slot == slot {
                    named = true;
                }
                Ok(())
            })?;
            Ok(named && !s.is_built(0, i)?)
        })
    }

    /// Clear the pending mark of every record the list holds for MapLeaf `i`
    /// (card A-3c-C-C, Work 5; S-OMICRON-F1): E6 calls it in the hold of the
    /// MapInner's latch that sets the ref, so the home is the current one,
    /// which §4.4 item 3 counts with the current map.
    ///
    /// # Errors
    ///
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn clear_pending(&self, poison: &Poison<P>, i: u64) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            // Two records at most for a map page (the module doc's rule).
            let mut positions = [0u32; 2];
            let n = s.positions_of(ImageKey::map(0, i), &mut positions)?;
            for pos in positions.iter().take(n) {
                if let Some(mark) = s.pending.get_mut(State::at(*pos)?) {
                    *mark = false;
                }
            }
            Ok(())
        })
    }

    /// **M1**: sort the records by key in place and rebuild the index in
    /// place, with no allocation (card A-3c-C-C, Work 2; §5.7: "reserved at
    /// open (R-1), so a checkpoint allocates none of it"; §13 step 2: "each
    /// MapLeaf from its epoch-`k` content with the list's records for its
    /// entries applied"). The order is stable, on the positions before the
    /// sort, so a key's records keep the order they were appended in. The
    /// index's own arrays are the scratch: its bucket heads, which the rebuild
    /// fills afresh, hold the positions being ordered, and its links the
    /// permutation; then the records and their pending marks move together by
    /// it. From here `get` searches the sorted prefix by binary search and
    /// the tail, appended since, by a scan.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] of the index, raised;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn sort(&self, poison: &Poison<P>) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            let n = s.records.len();
            let broken = |what: &str| State::broken(what);
            let n32 = u32::try_from(n).map_err(|_| broken("a record count past u32"))?;
            if n == 0 {
                s.sorted = 0;
                return Ok(());
            }
            let State {
                records,
                buckets,
                next,
                pending,
                ..
            } = s;
            // 1. The positions, in the bucket heads (scratch, which step 5
            //    fills afresh): `heads[at]` is the position of the record
            //    that belongs at `at`.
            let heads = buckets
                .get_mut(..n)
                .ok_or_else(|| broken("more records than the index holds heads for"))?;
            for (at, head) in heads.iter_mut().enumerate() {
                *head = Some(u32::try_from(at).map_err(|_| broken("a record position past u32"))?);
            }
            let key_at = |p: &Option<u32>| -> Result<ImageKey, StoreError> {
                let p = p.ok_or_else(|| broken("a position that is none"))?;
                records
                    .get(usize::try_from(p).map_err(|_| broken("a position past usize"))?)
                    .map(|r| r.key)
                    .ok_or_else(|| broken("a position past the records"))
            };
            // 2. Ordered by key, then by position: a stable order that
            //    `sort_unstable` gives with no allocation. A broken link is
            //    an engine invariant violation, kept and raised after the
            //    sort, since a comparator cannot answer one.
            let mut order_err: Option<StoreError> = None;
            heads.sort_unstable_by(|a, b| match (key_at(a), key_at(b)) {
                (Ok(ka), Ok(kb)) => ka.cmp(&kb).then(a.cmp(b)),
                (Err(e), _) | (_, Err(e)) => {
                    if order_err.is_none() {
                        order_err = Some(e);
                    }
                    core::cmp::Ordering::Equal
                }
            });
            if let Some(e) = order_err {
                return Err(e);
            }
            // 3. The destination of the record now at each position, in the
            //    links (scratch too): `dest[src] = at`.
            let dest = next
                .get_mut(..n)
                .ok_or_else(|| broken("more records than the index holds links for"))?;
            for (at, src) in heads.iter().enumerate() {
                let at = u32::try_from(at).map_err(|_| broken("a record position past u32"))?;
                let src = usize::try_from(src.ok_or_else(|| broken("a position that is none"))?)
                    .map_err(|_| broken("a position past usize"))?;
                *dest
                    .get_mut(src)
                    .ok_or_else(|| broken("a position past the links"))? = at;
            }
            // 4. The records and their pending marks move together, by the
            //    permutation's cycles: each swap puts one record where it
            //    belongs and marks the place fixed. Every place the loop
            //    reaches is checked against the arrays first, so no swap is
            //    out of range.
            if records.len() != n || pending.len() < n || dest.len() != n {
                return Err(broken(
                    "records, pending marks and links of different counts",
                ));
            }
            for i in 0..n {
                loop {
                    let d = dest
                        .get(i)
                        .copied()
                        .ok_or_else(|| broken("a position past the links"))?;
                    if usize::try_from(d).ok() == Some(i) {
                        break;
                    }
                    let j = usize::try_from(d).map_err(|_| broken("a position past usize"))?;
                    if j >= n {
                        return Err(broken("a permutation place past the records"));
                    }
                    records.swap(i, j);
                    pending.swap(i, j);
                    dest.swap(i, j);
                }
            }
            // 5. The index, rebuilt in place over the sorted records.
            s.buckets.fill(None);
            s.next.fill(NO_LINK);
            for pos in 0..n32 {
                let key = s
                    .records
                    .get(usize::try_from(pos).map_err(|_| broken("a position past usize"))?)
                    .map(|r| r.key)
                    .ok_or_else(|| broken("a record position past the records"))?;
                let old = s.head(key)?;
                s.set_link(pos, old)?;
                s.set_head(key, Some(pos))?;
            }
            s.sorted = n32;
            Ok(())
        })
    }
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// The home the image-record list records for `key`, if it holds a
    /// record for it (card A-3c-C, Work 4.3): a diagnostic, not checked
    /// against the mark.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] on a pool without write-back, raised;
    /// [`StoreError::Poisoned`] if the list's mutex was poisoned, raised.
    pub fn image_record(&self, key: ImageKey) -> Result<Option<Ref>, StoreError> {
        let wb = self.writeback()?;
        wb.list.get(&self.poison, key)
    }

    /// The image-record list's counters (card A-3c-C, Work 4.3): a
    /// diagnostic, not checked against the mark.
    ///
    /// # Errors
    ///
    /// As [`Pool::image_record`].
    pub fn image_list_info(&self) -> Result<ImageListInfo, StoreError> {
        let wb = self.writeback()?;
        wb.list.info(&self.poison)
    }

    /// The image-record list's map-phase state (card A-3c-C-C, Work 2):
    /// `taken_to`, the walk's last completed page, the sort and the
    /// abandoned mark. A diagnostic, not checked against the mark.
    ///
    /// # Errors
    ///
    /// As [`Pool::image_record`].
    pub fn image_map_info(&self) -> Result<ImageMapInfo, StoreError> {
        let wb = self.writeback()?;
        wb.list.map_info(&self.poison)
    }

    /// The test seam into the image-record list (`test-hooks` only; card
    /// A-3c-C, Work 4.3: A-3a's reach rule for test seams): a
    /// [`ListProbe`], whose calls are the list's own, unchanged. A test
    /// appends through it where no caller of the store does (card
    /// A-3c-C-C's `record_after_take_refused`: a forged append, fault
    /// injection). No workspace crate other than nucleus-store may reference
    /// it.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] on a pool without write-back, raised.
    #[cfg(feature = "test-hooks")]
    pub fn image_list_probe(&self) -> Result<ListProbe<'_, P>, StoreError> {
        let wb = self.writeback()?;
        Ok(ListProbe {
            list: &wb.list,
            poison: &self.poison,
        })
    }
}

/// A probe into a pool's image-record list (card A-3c-C, Work 4.3): the
/// list's calls, unchanged, for this card's list tests. It is made by
/// `Pool::image_list_probe` alone, which exists only under `test-hooks`;
/// the type is declared in every build, because the list's calls have no
/// other caller before cards A-3c-C-B and A-3c-C-C, and an unreachable
/// crate-private item is dead code in the crate's default build, which
/// clippy's `-D warnings` refuses and this card's Limit 6 gives no
/// `allow` for. Without its constructor the type is inert.
pub struct ListProbe<'p, P: Primitives = StdPrimitives> {
    /// The list.
    list: &'p ImageList<P>,
    /// The pool's mark, which the list's refusals are raised through.
    poison: &'p Poison<P>,
}

impl<P: Primitives> ListProbe<'_, P> {
    /// The list's `append`, unchanged.
    ///
    /// # Errors
    ///
    /// As the list's: [`StoreError::Internal`], raised, for a list that is
    /// not open, full, or already holding the key.
    pub fn append(&self, key: ImageKey, home: Ref) -> Result<(), StoreError> {
        self.list.append(self.poison, key, home)
    }

    /// The list's `get`, unchanged: a report.
    ///
    /// # Errors
    ///
    /// An engine invariant violation of the index, raised.
    pub fn get(&self, key: ImageKey) -> Result<Option<Ref>, StoreError> {
        self.list.get(self.poison, key)
    }

    /// The list's `close`, unchanged.
    ///
    /// # Errors
    ///
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn close(&self) -> Result<(), StoreError> {
        self.list.close(self.poison)
    }

    /// The list's `register`, unchanged: card A-3c-C-B's first call.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`], raised, if every entry is taken.
    pub fn register(&self, f: FrameId) -> Result<(), StoreError> {
        self.list.register(self.poison, f)
    }

    /// The list's `deregister`, unchanged: card A-3c-C-B's.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`], raised, if `f` is not registered.
    pub fn deregister(&self, f: FrameId) -> Result<(), StoreError> {
        self.list.deregister(self.poison, f)
    }
}

/// A frame's entry in the list's register, held as a guard (card A-3c-C-B,
/// Work 3.2's K7 and Work 5a): made by [`InFlight::register`] when a write of
/// epoch-`k` content begins that has yet to append its record, a claim's or a
/// previous-epoch victim's, so that step 2's data phase passes the frame
/// over (§5.2) and the map phase knows whose latch to wait on (§13 step 2).
/// Its `Drop` leaves the register on every path: a success, an error that
/// marked the store, or an unwinding. An error of the leaving is raised
/// (XX000), never returned: a frame that was not registered is an engine
/// invariant violation. So the broadcast is made here (card A-4c-F1).
pub(crate) struct InFlight<'a, H: File, P: Primitives> {
    /// The pool, whose mark the list's refusals are raised through.
    pool: &'a Pool<H, P>,
    /// The pool's list.
    list: &'a ImageList<P>,
    /// The frame whose write is in flight.
    frame: FrameId,
}

impl<'a, H: File, P: Primitives> InFlight<'a, H, P> {
    /// Enter `f` in the register and hold its entry (card A-3c-C-B): the
    /// list's `register`, with the mark checked before and under the mutex.
    ///
    /// # Errors
    ///
    /// As the list's `register`: [`StoreError::Internal`], raised, if every
    /// entry is taken; [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn register(
        pool: &'a Pool<H, P>,
        list: &'a ImageList<P>,
        f: FrameId,
    ) -> Result<InFlight<'a, H, P>, StoreError> {
        list.register(&pool.poison, f)?;
        Ok(InFlight {
            pool,
            list,
            frame: f,
        })
    }
}

impl<H: File, P: Primitives> Drop for InFlight<'_, H, P> {
    /// Leave the register, as a release: with no check of the mark.
    fn drop(&mut self) {
        let left = self.list.deregister_release(&self.pool.poison, self.frame);
        if left.is_err() {
            self.pool.broadcast();
        }
    }
}
