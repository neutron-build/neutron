//! The free set's pages (S-STORE §3.1, §4.3): the codec of FreeSetLeaf and
//! FreeSetInner (kinds 8 and 9), their positions, and the reader that loads a
//! persisted free set (card A-7b).
//!
//! # Invariants this module owns
//!
//! - **Two bitmaps in one radix** (§4.3: "two bitmaps, persisted with each
//!   image as a radix of physically addressed FreeSet pages (the same shape as
//!   the map)"). A FreeSetLeaf holds `b = 8·(page_size − 24)` bits after its
//!   header. Leaves `[0, A)`, `A = ⌈slot_count / b⌉`, hold the slot bitmap, and
//!   leaves `[A, A + B)`, `B = ⌈next_lpid / b⌉`, the LPID bitmap. Bit `i` of a
//!   bitmap is bit `i mod 8`, lowest first, of byte `(i mod b) / 8` of its leaf
//!   `⌊i / b⌋`. Set means free (a slot) or unmapped (an LPID).
//! - **The bits outside a bitmap's domain are clear**: slots 0–2, the reserved
//!   slots of the replica region (§2.4), LPID 0, and every bit at or past
//!   `slot_count` or `next_lpid`. [`read_free_set`] refuses any other page, so
//!   no open can hand such a slot out.
//! - **The root is a FreeSetInner**, at the smallest level `L ≥ 1` with
//!   `A + B ≤ f^L`, `f` the store's map fanout. Its level follows from
//!   `slot_count` and `next_lpid`, so the meta names none. A FreeSetInner holds
//!   its children's refs as a MapInner does (§4.1); a ref past the last leaf is
//!   null and every other is not.
//! - **No panic path**: every malformed byte sequence is XX001, a count of 0
//!   read from a meta included. A size no file can hold is refused before
//!   anything is allocated for it, and the root is read and checked before the
//!   bitmaps are: its level and its refs fix the number of leaves to within
//!   one child of the root, so counts that are not the root's own size
//!   nothing. Tests `reader_refuses`, `counts_are_checked_against_the_root`
//!   (mutants READER-SIZES-FIRST, READER-SIZES-BEFORE-ROOT,
//!   ZERO-COUNT-AS-INVARIANT).

use nucleus_env::File;

use crate::buf::bitmap::{Bitmap, below};
use crate::map::{self, MapGeometry, Radix, position_id};
use crate::meta::{self, Ref};
use crate::page::{self, Kind, PAGE_HEADER};
use crate::store::StoreError;

/// The bits of a word of [`Bitmap`].
const WORD: u64 = 64;

/// The first slot that can be a page's home (§2): slots 0–2 are fixed.
pub(crate) const FIRST_SLOT: u64 = 3;

/// The shape of one image's free set: what `slot_count` and `next_lpid` make
/// of it (the module doc's layout).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreeSetShape {
    /// The slots the slot bitmap covers, `[0, slot_count)`.
    pub slot_count: u64,
    /// The LPIDs the LPID bitmap covers, `[0, next_lpid)`.
    pub next_lpid: u64,
    /// `A`: the leaves of the slot bitmap.
    pub slot_leaves: u64,
    /// `B`: the leaves of the LPID bitmap.
    pub lpid_leaves: u64,
    /// The root's level.
    pub level: u8,
    /// Every page of the radix, root and leaves included.
    pub pages: u64,
}

/// The bits a FreeSetLeaf holds: `8·(page_size − 24)`, a whole number of words
/// at every allowed page size.
pub fn leaf_bits(page_size: usize) -> u64 {
    u64::try_from(page_size.saturating_sub(PAGE_HEADER)).map_or(0, |b| b.saturating_mul(8))
}

/// The shape of the free set over `slot_count` slots and `next_lpid` LPIDs
/// in a store of `page_size` pages whose map geometry is `geom`.
///
/// # Errors
/// [`StoreError::Invalid`] if either count is 0 or the page size holds no bits.
pub fn shape(
    page_size: usize,
    geom: &MapGeometry,
    slot_count: u64,
    next_lpid: u64,
) -> Result<FreeSetShape, StoreError> {
    let bits = leaf_bits(page_size);
    if bits == 0 || slot_count == 0 || next_lpid == 0 {
        return Err(StoreError::Invalid(format!(
            "no free set covers {slot_count} slots and {next_lpid} LPIDs at {page_size}-byte pages"
        )));
    }
    let slot_leaves = slot_count.div_ceil(bits);
    let lpid_leaves = next_lpid.div_ceil(bits);
    // Each is at most 2^64 / 32,576, so nothing below overflows.
    let leaves = slot_leaves.saturating_add(lpid_leaves);
    let level = geom.root_level_for(leaves.saturating_sub(1));
    let mut pages = leaves;
    let mut width = leaves;
    for _ in 0..level {
        width = width.div_ceil(geom.fanout());
        pages = pages.saturating_add(width);
    }
    Ok(FreeSetShape {
        slot_count,
        next_lpid,
        slot_leaves,
        lpid_leaves,
        level,
        pages,
    })
}

impl FreeSetShape {
    /// How many leaves the radix has.
    pub fn leaves(&self) -> u64 {
        self.slot_leaves.saturating_add(self.lpid_leaves)
    }

    /// The bitmap leaf `index` belongs to: whether it is the slot bitmap's,
    /// its index within that bitmap, and the bitmap's length in bits.
    fn part(&self, index: u64) -> (bool, u64, u64) {
        match index.checked_sub(self.slot_leaves) {
            None => (true, index, self.slot_count),
            Some(i) => (false, i, self.next_lpid),
        }
    }
}

/// The kind of a FreeSet page at `level` (§3.1).
fn kind(level: u8) -> Kind {
    if level == 0 {
        Kind::FreeSetLeaf
    } else {
        Kind::FreeSetInner
    }
}

/// Make `page` an empty FreeSet page at `(level, index)` with content epoch
/// `epoch`: every bit clear, or every ref null.
///
/// # Errors
/// [`StoreError::Invalid`] if the position has no id or the page no header.
pub(crate) fn init_page(
    page: &mut [u8],
    level: u8,
    index: u64,
    epoch: u32,
) -> Result<(), StoreError> {
    let id = position_id(Radix::FreeSet, level, index)?;
    page.fill(0);
    page::write_header(page, kind(level), id, epoch)
}

/// Fill the body of FreeSetLeaf `index` of `shape` from the bitmaps of what
/// image `k` uses: `used`, the slots it references with the fixed and the
/// reserved ones, and `mapped`, the LPIDs its map maps, with LPID 0. A bit
/// neither covers is not used; the bits past the bitmap's end stay clear.
///
/// # Errors
/// [`StoreError::Invalid`] if an offset leaves the page or `u64`.
pub(crate) fn fill_leaf(
    page: &mut [u8],
    shape: &FreeSetShape,
    index: u64,
    used: &Bitmap,
    mapped: &Bitmap,
) -> Result<(), StoreError> {
    let past = || StoreError::Invalid(format!("free-set leaf {index} is past u64"));
    let words = leaf_bits(page.len()) / WORD;
    let (is_slots, i, len) = shape.part(index);
    let from = if is_slots { used } else { mapped };
    let mut w = i.checked_mul(words).ok_or_else(past)?;
    let body = page.get_mut(PAGE_HEADER..).ok_or_else(past)?;
    for chunk in body.as_chunks_mut::<8>().0 {
        *chunk = (!from.word(w) & below(w, len)).to_le_bytes();
        w = w.checked_add(1).ok_or_else(past)?;
    }
    Ok(())
}

/// A persisted free set, read back (§4.3; §14 step 2's input, and amcheck's).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreeSetImage {
    /// The free slots.
    slots: Bitmap,
    /// The unmapped LPIDs.
    lpids: Bitmap,
    /// The slots of the FreeSet pages themselves, in the order read.
    pages: Vec<u64>,
}

impl FreeSetImage {
    /// Whether the image's slot bitmap marks `slot` free.
    pub fn slot_free(&self, slot: u64) -> bool {
        self.slots.get(slot)
    }

    /// Whether the image's LPID bitmap marks `lpid` unmapped.
    pub fn lpid_free(&self, lpid: u64) -> bool {
        self.lpids.get(lpid)
    }

    /// One past the last slot the slot bitmap covers.
    pub fn slot_count(&self) -> u64 {
        self.slots.len()
    }

    /// One past the last LPID the LPID bitmap covers.
    pub fn next_lpid(&self) -> u64 {
        self.lpids.len()
    }

    /// The slots of the FreeSet pages.
    pub fn pages(&self) -> &[u64] {
        &self.pages
    }

    /// The slot bitmap, set = free.
    pub(crate) fn slot_bits(&self) -> &Bitmap {
        &self.slots
    }

    /// The LPID bitmap, set = unmapped.
    pub(crate) fn lpid_bits(&self) -> &Bitmap {
        &self.lpids
    }

    /// [`FreeSetImage::lpid_bits`], kept.
    pub(crate) fn into_lpid_bits(self) -> Bitmap {
        self.lpids
    }
}

/// Read the free set whose root is `root` from `file`: the free set a meta
/// with this `free_root`, `slot_count` and `next_lpid` names (§2.2). Each page
/// passes §3.3's four checks and the module doc's layout. It holds one page a
/// level and never recurses.
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) for a page that fails a check, a short
/// read, a count of 0, or counts no file of this length can have; [`StoreError::Env`] if a
/// read fails; [`StoreError::OutOfMemory`] if an allocation does.
pub fn read_free_set<H: File>(
    file: &H,
    page_size: u32,
    geom: &MapGeometry,
    root: Ref,
    slot_count: u64,
    next_lpid: u64,
) -> Result<FreeSetImage, StoreError> {
    let corrupt = |what: String| StoreError::Corrupt(format!("the free set: {what}"));
    let oom = |e| StoreError::OutOfMemory(format!("the free set's reader: {e}"));
    let len = usize::try_from(page_size)
        .map_err(|_| StoreError::Invalid("a page size past usize".into()))?;
    let reserved = meta::reserved_slots(page_size)?;
    // The counts are a meta's, so what the device returned (§9.2).
    if slot_count == 0 || next_lpid == 0 {
        return Err(corrupt(format!(
            "it covers {slot_count} slots and {next_lpid} LPIDs"
        )));
    }
    let shape = shape(len, geom, slot_count, next_lpid)?;
    let have = file.len().map_err(StoreError::Env)?;
    let end = slot_count.checked_mul(u64::from(page_size));
    if end.is_none_or(|e| e > have) {
        return Err(corrupt(format!("{slot_count} slots are past the file")));
    }
    // Each page has a slot, which bounds `next_lpid` before it sizes a bitmap.
    if shape.pages > slot_count || slot_count < reserved.end {
        return Err(corrupt(format!("{shape:?} does not fit its own file")));
    }
    // The page last read at each level, with its index, the root's last.
    let mut path: Vec<(Option<u64>, Vec<u8>)> = Vec::new();
    path.try_reserve_exact(usize::from(shape.level) + 1)
        .map_err(oom)?;
    for _ in 0..=shape.level {
        let mut page = Vec::new();
        page.try_reserve_exact(len).map_err(oom)?;
        page.resize(len, 0);
        path.push((None, page));
    }
    // The root first, before a bitmap is sized by counts that are not its own.
    let mut pages = Vec::new();
    pages.try_reserve(1).map_err(oom)?;
    if let Some((at, page)) = path.last_mut() {
        read_page(file, page_size, page, &root, shape.level, 0)?;
        check_inner(page, geom, &shape, shape.level, 0)?;
        *at = Some(0);
        pages.push(root.slot);
    }
    let mut out = FreeSetImage {
        slots: Bitmap::with_len(slot_count)?,
        lpids: Bitmap::with_len(next_lpid)?,
        pages,
    };
    let words = leaf_bits(len) / WORD;
    for leaf in 0..shape.leaves() {
        // From the root down: at each level the page over `leaf`.
        let mut r = root;
        for level in (0..=shape.level).rev() {
            let span = geom
                .leaf_cover(level)
                .ok_or_else(|| corrupt("a level past u64's cover".into()))?;
            let index = leaf / span;
            let (at, page) = path
                .get_mut(usize::from(level))
                .ok_or_else(|| corrupt("a level past the root".into()))?;
            if *at != Some(index) {
                read_page(file, page_size, page, &r, level, index)?;
                if level > 0 {
                    check_inner(page, geom, &shape, level, index)?;
                }
                *at = Some(index);
                out.pages.try_reserve(1).map_err(oom)?;
                out.pages.push(r.slot);
            }
            if level > 0 {
                let below = geom.leaf_cover(level - 1).unwrap_or(1);
                r = map::map_ref(page, geom, (leaf / below) % geom.fanout())?;
            }
        }
        let (is_slots, i, _) = shape.part(leaf);
        let to = if is_slots {
            &mut out.slots
        } else {
            &mut out.lpids
        };
        let body = path
            .first()
            .and_then(|(_, p)| p.get(PAGE_HEADER..))
            .unwrap_or_default();
        let first = i.saturating_mul(words);
        for (w, chunk) in (first..).zip(body.as_chunks::<8>().0) {
            let bits = u64::from_le_bytes(*chunk);
            if bits != 0 {
                to.set_word(w, bits)
                    .map_err(|_| corrupt(format!("leaf {leaf} has a bit past its bitmap")))?;
            }
        }
    }
    if let Some(s) = (0..FIRST_SLOT)
        .chain(reserved.clone())
        .find(|s| out.slots.get(*s))
    {
        return Err(corrupt(format!("slot {s}, no page's home, is free")));
    }
    if out.lpids.get(0) {
        return Err(corrupt("LPID 0 is free".into()));
    }
    if let Some(s) = out.pages.iter().find(|s| {
        **s < FIRST_SLOT || **s >= slot_count || reserved.contains(s) || out.slots.get(**s)
    }) {
        return Err(corrupt(format!("its own page's slot {s} is not in use")));
    }
    Ok(out)
}

/// Read the FreeSet page at `(level, index)` through `r` into `page`, with
/// §3.3's checks and its kind.
fn read_page<H: File>(
    file: &H,
    page_size: u32,
    page: &mut [u8],
    r: &Ref,
    level: u8,
    index: u64,
) -> Result<(), StoreError> {
    let bad = |what: &str| {
        StoreError::Corrupt(format!(
            "the free set's page {index} at level {level}, slot {}: {what}",
            r.slot
        ))
    };
    if r.is_null() {
        return Err(bad("its ref is null"));
    }
    let off = r
        .slot
        .checked_mul(u64::from(page_size))
        .ok_or_else(|| bad("its slot has no offset"))?;
    let n = file.read_at(off, page).map_err(StoreError::Env)?;
    if n < page.len() {
        return Err(bad("it runs past the file"));
    }
    let id = position_id(Radix::FreeSet, level, index)?;
    let h = page::verify(page, r, id)?;
    if h.kind != kind(level) {
        return Err(bad("its kind is not its level's"));
    }
    Ok(())
}

/// The body check of the FreeSetInner at `(level, index)`: a ref is null
/// exactly when the child it is for lies past the last leaf, and nothing
/// follows the refs.
fn check_inner(
    page: &[u8],
    geom: &MapGeometry,
    shape: &FreeSetShape,
    level: u8,
    index: u64,
) -> Result<(), StoreError> {
    let bad = |what: String| {
        StoreError::Corrupt(format!(
            "the free set's inner page {index} at level {level}: {what}"
        ))
    };
    let span = geom.leaf_cover(level.saturating_sub(1)).unwrap_or(u64::MAX);
    for c in 0..geom.fanout() {
        let (_, child) = geom.child(level, index, c)?;
        let r = map::map_ref(page, geom, c)?;
        let covers = child.checked_mul(span).is_some_and(|l| l < shape.leaves());
        if covers == r.is_null() || (r.is_null() && r != Ref::NULL) {
            return Err(bad(format!("child {c} is {r:?}")));
        }
    }
    let refs = usize::try_from(geom.fanout())
        .ok()
        .and_then(|f| f.checked_mul(map::REF_LEN))
        .and_then(|n| n.checked_add(PAGE_HEADER))
        .ok_or_else(|| bad("its refs overflow".into()))?;
    if page.get(refs..).unwrap_or_default().iter().any(|b| *b != 0) {
        return Err(bad("a byte after its refs is not zero".into()));
    }
    Ok(())
}
