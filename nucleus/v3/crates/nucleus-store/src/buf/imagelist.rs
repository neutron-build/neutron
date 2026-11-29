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
//!   `gate.rs`, Work 5).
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
//! - **One record per page, at most `F`** (§13 step 2: the data phase writes
//!   no page "the image-record list holds no earlier record for"; §5.7:
//!   "≤ F records, one per page whose epoch-`k` content was dirty at the
//!   flip"): `append` refuses, as an engine invariant violation, a key the
//!   list already holds and an `F + 1`st record; the vector's capacity is
//!   `F` and nothing grows it. Tests `image_list_rules`,
//!   `list_reserved_at_open`; mutants LIST-DUPLICATE-ALLOWED,
//!   LIST-OVERFLOW-ALLOWED, LIST-ALLOC-LAZY.
//! - **Reserved at open** (§5.7: "reserved at open (R-1), so a checkpoint
//!   allocates none of it"): the four arrays are made by the write-back
//!   constructors through the allocation seam (`alloc`) and the list
//!   allocates never again. Test `list_reserved_at_open`.
//! - **The flip opens it** (§13 step 0 item 2: "open image `k`'s
//!   image-record list (step 2; card S-MU), and set `e := k+1`"; §15's
//!   stand-in S1; "At most one checkpoint runs at a time", §13): the flip
//!   opens the list for image `k` before the epoch moves; a list that is
//!   open and holds records refuses the flip, XX000, and the epoch does not
//!   move. Tests `image_list_rules`, `flip_refuses_open_list`; mutants
//!   FLIP-NO-LIST, ADVANCE-EPOCH-OVER-RECORDS.
//! - **Fail-stop** (card A-3c-B; S-STORE §9.2): every refusal is an engine
//!   invariant violation, [`StoreError::Internal`] (XX000), raised with
//!   [`Context::Operation`] before the list's mutex is released (BUF-RAISE);
//!   a call that changes the list checks the mark before it takes the mutex
//!   and again under it (BUF-CHECK); the two diagnostics are reports, not
//!   checked against the mark; nothing here waits on a condition variable.
//! - **The register's guard** (card A-3c-C-B, Work 3.2's K7 and Work 5a): an
//!   [`InFlight`] holds a frame's entry from the moment its write of epoch-`k`
//!   content begins until the guard drops, on every path. Its leaving
//!   ([`ImageList::deregister_release`]) is a release, not checked against
//!   the mark (card A-3c-B, Work 5), since a write that failed appends no
//!   record; step 2's data phase asks [`ImageList::in_flight`] whether a
//!   frame's write is in flight.
//!
//! Tests `image_list_rules`, `flip_refuses_open_list`,
//! `list_reserved_at_open`, `image_record_bytes_bound`.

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
/// the home the write gave it.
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

/// The list under its mutex (Work 4.2): all of it, and nothing that latches,
/// fires, reads a file or waits.
struct State {
    /// The image the list is open for.
    image: Option<u32>,
    /// The records, in the order appended; capacity `F`, never grown.
    records: Vec<Record>,
    /// `buckets.len() − 1`: the hash's mask.
    mask: u64,
    /// The index's bucket heads: a record's position, `None` for no record.
    buckets: Box<[Option<u32>]>,
    /// Each record's link to the next record of its bucket.
    next: Box<[Option<u32>]>,
    /// The in-flight register: the frames whose epoch-`k` writes have yet to
    /// append. `sizing().threads + 1` entries.
    in_flight: Box<[Option<FrameId>]>,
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
    }

    /// Record `pos`.
    fn record(&self, pos: u32) -> Result<&Record, StoreError> {
        self.records
            .get(Self::at(pos)?)
            .ok_or_else(|| Self::broken("a record position out of range"))
    }

    /// The position of the list's record for `key`, if it holds one: a walk
    /// of `key`'s bucket comparing whole keys. A chain holds one link per
    /// record, so more links than records is a cycle, an engine invariant
    /// violation that stops here rather than loops.
    fn find(&self, key: ImageKey) -> Result<Option<u32>, StoreError> {
        let mut cur = self.head(key)?;
        for _ in 0..self.records.len() {
            match cur {
                None => return Ok(None),
                Some(pos) => {
                    if self.record(pos)?.key == key {
                        return Ok(Some(pos));
                    }
                    cur = self.link(pos)?;
                }
            }
        }
        match cur {
            None => Ok(None),
            Some(_) => Err(Self::broken("a bucket chain with more links than records")),
        }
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
    /// Build the list of a pool with `sizing` (Work 4.2; §5.7: "reserved at
    /// open"): `F` records with room for `F` and no more, an index of
    /// `next_power_of_two(2F)` bucket heads and `F` links, and a register of
    /// `sizing().threads + 1` entries, each through a seam whose flag is
    /// clear: the pool does not exist yet, so none can be set. Nothing here
    /// marks (card A-3c-B, Work 3.7).
    ///
    /// # Errors
    ///
    /// [`StoreError::OutOfMemory`] (53200) if an allocation fails;
    /// [`StoreError::Invalid`] if a size does not fit this target.
    pub(crate) fn new(sizing: &PoolSizing) -> Result<ImageList<P>, StoreError> {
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
        let next = boxed_slice(frames, None, &seam)?;
        let in_flight = boxed_slice(entries, None, &seam)?;
        // `heads` is a power of two of at least 2, so the mask is exact.
        let mask = u64::try_from(heads - 1).map_err(|_| too_wide())?;
        Ok(ImageList {
            #[cfg(feature = "test-hooks")]
            seam,
            state: Mutex::new(State {
                image: None,
                records,
                mask,
                buckets,
                next,
                in_flight,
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
    /// no step 2 built (Notes, SF-C11).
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
                Ok(())
            }
            Some(k) => Err(StoreError::Internal(format!(
                "a flip while image {k}'s records await step 2's map phase: two checkpoints \
                 at once (S-STORE §13)"
            ))),
        })
    }

    /// Append the record of a write of epoch-`k` content (Work 4.3; §13
    /// step 2): `key`'s page was written to `home`.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`], raised, if the list is not open, if it
    /// holds `F` records (§5.7: "≤ F records"), or if it holds a record for
    /// `key` (one record per page, §13 step 2); [`StoreError::Stopped`] once
    /// a failure was marked.
    pub(crate) fn append(
        &self,
        poison: &Poison<P>,
        key: ImageKey,
        home: Ref,
    ) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            if s.image.is_none() {
                return Err(StoreError::Internal(
                    "an append to the image-record list, which is open for no image (S-STORE \
                     §13 step 0 item 2 opens it)"
                        .into(),
                ));
            }
            // The links are one per record, so their count is the list's `F`.
            if s.records.len() >= s.next.len() {
                return Err(StoreError::Internal(format!(
                    "an append to the image-record list, which holds {} records, all of its F \
                     (S-STORE §5.7: \"≤ F records\")",
                    s.records.len()
                )));
            }
            if s.find(key)?.is_some() {
                return Err(StoreError::Internal(format!(
                    "a second record for {key:?} in the image-record list (S-STORE §13 step 2: \
                     the list holds at most one record per page)"
                )));
            }
            let pos = u32::try_from(s.records.len())
                .map_err(|_| State::broken("a record position past u32"))?;
            // Pushed before it is linked, so that a list which lost its
            // bound above grows here, where `image_list_rules` counts it,
            // and not only in the index's own refusal.
            s.records.push(Record { key, home });
            let old = s.head(key)?;
            *s.next
                .get_mut(State::at(pos)?)
                .ok_or_else(|| State::broken("a record position out of range"))? = old;
            s.set_head(key, Some(pos))?;
            Ok(())
        })
    }

    /// The home the list records for `key`, if it holds a record for it
    /// (Work 4.3): a report, not checked against the mark.
    ///
    /// # Errors
    ///
    /// An engine invariant violation of the index, raised;
    /// [`StoreError::Poisoned`] if the mutex was poisoned, raised.
    pub(crate) fn get(&self, poison: &Poison<P>, key: ImageKey) -> Result<Option<Ref>, StoreError> {
        self.under(poison, Entry::Report, |s| {
            let home = match s.find(key)? {
                Some(pos) => Some(s.record(pos)?.home),
                None => None,
            };
            Ok(home)
        })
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
    /// applied them"; A-3c-C-C's map phase calls it): records, index and
    /// register emptied, open for no image.
    ///
    /// # Errors
    ///
    /// [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn close(&self, poison: &Poison<P>) -> Result<(), StoreError> {
        self.under(poison, Entry::Acquire, |s| {
            s.records.clear();
            s.buckets.fill(None);
            s.next.fill(None);
            s.in_flight.fill(None);
            s.image = None;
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

    /// The test seam into the image-record list (`test-hooks` only; card
    /// A-3c-C, Work 4.3: A-3a's reach rule for test seams): a
    /// [`ListProbe`], whose calls are the list's own, unchanged. Until card
    /// A-3c-C-B nothing but a probe appends to the list, so this is how this
    /// card's list tests reach it. No workspace crate other than
    /// nucleus-store may reference it.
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
/// invariant violation.
pub(crate) struct InFlight<'a, P: Primitives> {
    /// The list.
    list: &'a ImageList<P>,
    /// The pool's mark, which the list's refusals are raised through.
    poison: &'a Poison<P>,
    /// The frame whose write is in flight.
    frame: FrameId,
}

impl<'a, P: Primitives> InFlight<'a, P> {
    /// Enter `f` in the register and hold its entry (card A-3c-C-B): the
    /// list's `register`, with the mark checked before and under the mutex.
    ///
    /// # Errors
    ///
    /// As the list's `register`: [`StoreError::Internal`], raised, if every
    /// entry is taken; [`StoreError::Stopped`] once a failure was marked.
    pub(crate) fn register(
        list: &'a ImageList<P>,
        poison: &'a Poison<P>,
        f: FrameId,
    ) -> Result<InFlight<'a, P>, StoreError> {
        list.register(poison, f)?;
        Ok(InFlight {
            list,
            poison,
            frame: f,
        })
    }
}

impl<P: Primitives> Drop for InFlight<'_, P> {
    /// Leave the register, as a release: with no check of the mark.
    fn drop(&mut self) {
        let _ = self.list.deregister_release(self.poison, self.frame);
    }
}
