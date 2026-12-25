//! Card A-3c-C-B's checkpoint support (Work 8): S3's first touch, making the
//! epoch copy itself where the page needs it, as `Pool::write_guard` does
//! since card A-7a (S-STORE §15 S3, §5.6 "When it copies" and "Reserve"), and
//! the checkpoint fixture its tests start from (§13 step 2). Each driver is
//! doc-commented with the card it stands for. Nothing here is store code: a
//! driver calls the pool the way its card says that caller will. The card's
//! rework adds one fixture,
//! [`ckpt_fixture_full`], whose last dirty page sits in the pool's last
//! ordinary frame (verdict A-3c-C-B-F1 (d)).
//!
//! Card A-3c-C-C adds (Work 7 and Work 8): the stand-ins' pre-touch of
//! MapLeafs ([`s3_touch_leaves`]), step 2 called whole after a flip
//! ([`s1_checkpoint`]), and S2's read-back ([`EpochOracle`], written from
//! S-STORE §1 and §13; [`s2_read_image`], through the file and A-2's codecs
//! and never the pool; [`s2_check`]).
//!
//! Card A-3c-C-D adds (Work 12, and the slot oracles of Work 4, 14 and the
//! reload run): the two-checkpoint fixture ([`two_ckpt_fixture`]), kept in
//! step with both oracles, and [`slot_taken`], a map phase's or a copy's
//! write in the slot oracle.
//!
//! Card A-3c-C-E adds (Work 4 and Work 5; Limit 2) the three helpers its two
//! harness files share, each written where `tests/ck_map.rs` and
//! `tests/ck_step2.rs` keep their own copies: [`fixture_oracle`], the oracle
//! of a `ckpt_fixture` state at its flip; [`geom`], the fixtures' geometry;
//! and [`check_image`], S2's read-back and comparison on any backend, so a
//! scenario under the interleaving harness runs it on the model checker's.
//!
//! Every wait is on an event a hook or a thread sends; every bound is a
//! count. Nothing reads a clock. Outside `#[test]` functions the helpers
//! return `Result` and never unwrap.

use std::sync::{Arc, Mutex, PoisonError};

use std::collections::{BTreeMap, BTreeSet};

use nucleus_store::StoreError;
use nucleus_store::buf::{
    Hold, Hook, HookPoint, ImageKey, ImageMapRoot, PageKey, Pin, Pool, SlotUse,
};
use nucleus_store::map::{self, MapGeometry};
use nucleus_store::meta::Ref;
use nucleus_store::sync::{Primitives, StdPrimitives};

use super::drive::{evict_if_resident, evict_out, s1_flip, s3_new_page, s3_touch};
use super::file::WbFile;
use super::oracle::WbOracle;
use super::{H_MIN_TEST, MARK, min_f, pin, said, wb_pool};

/// An `Invalid` error with `what`: the form a driver's own refusals take.
fn invalid(what: &str) -> StoreError {
    StoreError::Invalid(what.to_string())
}

/// S3, a first touch (card A-3c-C-B, Work 8; S-STORE §15 S3's first case,
/// "`write_guard`'s first touch, copy and install, which call the reserve's
/// draw and claim"; §5.6 "When it copies"), as `Pool::write_guard` does where
/// the copy is needed (card A-7a built it; a page this function touched is at
/// content epoch `e`, so the store's `write_guard` on it copies nothing):
/// `g = pin.latch_exclusive()`; if
/// `pool.needs_epoch_copy(&g)`, a reserve frame is acquired holding `g`
/// ("The copy's install is under the latch of the page it preserves", and "a
/// writer that holds a MapLeaf's latch in `write_guard` can claim a copy"),
/// `g`'s bytes are copied into it and it is installed as the epoch copy of
/// the page's key at `g`'s content epoch, `ImageKey::Lpid(x)` or
/// `ImageKey::map(0, i)`; then `g.mark_dirty(pool.epoch())` and, for an LPID
/// page, `marker` at `MARK`, the new epoch's mutation. Where no copy is
/// needed this is [`super::drive::s3_touch`].
pub fn s3_first_touch<P: Primitives>(
    pool: &Pool<WbFile, P>,
    p: &Pin<'_, WbFile, P>,
    marker: u8,
) -> Result<(), StoreError> {
    let mut g = p.latch_exclusive()?;
    if pool.needs_epoch_copy(&g)? {
        let key = match g.key() {
            PageKey::Lpid(x) => ImageKey::Lpid(x),
            PageKey::MapLeaf(i) => ImageKey::map(0, i),
        };
        let mut rf = pool.reserve_acquire()?;
        rf.bytes_mut().copy_from_slice(&g);
        rf.install(key, g.content_epoch())?;
    }
    let e = pool.epoch()?;
    g.mark_dirty(e)?;
    if let PageKey::Lpid(_) = p.key() {
        *g.get_mut(MARK)
            .ok_or_else(|| invalid("a page shorter than the marker's byte"))? = marker;
    }
    Ok(())
}

/// The marker of page `x` as the fixture makes it (card A-3c-C-B, Work 8):
/// `0x10 + x % 0x30`, distinct for every `x` below 49.
fn made_marker(x: u64) -> Result<u8, String> {
    u8::try_from(0x10 + x % 0x30).map_err(|_| format!("page {x} has no marker byte"))
}

/// The checkpoint fixture (card A-3c-C-B, Work 8; S-STORE §13 step 2, §5.2,
/// §5.6): `n` 3, `F` 46 (`R` 5, `N` 41), fanout 4, `slot_count` 600 and
/// epoch 1, in which LPIDs `1..=lpids` are made by `s3_new_page` (marker
/// `0x10 + x % 0x30`), every pin dropped; every page is evicted, then every
/// MapLeaf (each clean, its home entry at epoch 1). For each `x` in
/// `dirty_pages`: pin `Lpid(x)`, touch it with [`s3_touch`] at the marker
/// `0x80` plus `x % 0x40`, and drop the pin (dirty at the flip, content
/// epoch 1; its MapLeaf resident and clean). For each MapLeaf `i` in
/// `dirty_mapleafs`: pin `Lpid(4i + 1)` (LPID 1 for MapLeaf 0), touch it at
/// the marker `0x40` plus `i`, drop, evict it (its entry set leaves MapLeaf
/// `i` dirty, unpinned, content epoch 1). With `fail_alloc`, the call
/// `set_fail_alloc_after_open(true)` comes right after the pool is built.
/// Then `s1_flip` (image 1; `e` = 2; the list open). The pool and its file.
/// With `lpids` 31 the map is MapLeafs 0..7 under a root at level 2.
pub fn ckpt_fixture<P: Primitives>(
    lpids: u64,
    dirty_pages: &[u64],
    dirty_mapleafs: &[u64],
    fail_alloc: bool,
) -> Result<(Arc<WbFile>, Pool<WbFile, P>), String> {
    assert_eq!(super::min_f(3), 46);
    let (file, pool) = wb_pool::<P>(46, 4, 600, 1, H_MIN_TEST)?;
    if fail_alloc {
        pool.set_fail_alloc_after_open(true).map_err(said)?;
    }
    let mut made = Vec::new();
    for x in 1..=lpids {
        let (x, p) = s3_new_page(&pool, made_marker(x)?).map_err(said)?;
        made.push(x);
        drop(p);
    }
    for &x in &made {
        evict_out(&pool, PageKey::Lpid(x)).map_err(said)?;
    }
    // LPIDs `1..=lpids` lie under MapLeafs `0..=(lpids − 1) / 4`.
    for i in 0..=lpids.saturating_sub(1) / 4 {
        evict_out(&pool, PageKey::MapLeaf(i)).map_err(said)?;
    }
    for &x in dirty_pages {
        let p = pin(&pool, PageKey::Lpid(x), &Hold::nothing()).map_err(said)?;
        let marker = u8::try_from(0x80 + x % 0x40).map_err(|_| format!("page {x}"))?;
        s3_touch(&pool, &p, marker).map_err(said)?;
        drop(p);
    }
    for &i in dirty_mapleafs {
        let x = 4 * i + 1;
        let p = pin(&pool, PageKey::Lpid(x), &Hold::nothing()).map_err(said)?;
        let marker = u8::try_from(0x40 + i).map_err(|_| format!("MapLeaf {i}"))?;
        s3_touch(&pool, &p, marker).map_err(said)?;
        drop(p);
        evict_out(&pool, PageKey::Lpid(x)).map_err(said)?;
    }
    let e = s1_flip(&pool).map_err(said)?;
    if e != 2 {
        return Err(format!("the fixture's flip gave epoch {e}, not 2"));
    }
    Ok((file, pool))
}

/// The fixture of `data_phase_first_and_last_frame` (card A-3c-C-B's rework;
/// verdict A-3c-C-B-F1 (d); S-STORE §13 step 2: "the dirty frames with
/// content epoch `≤ k`"): `n` 3, `F` 46 (`R` 5, `N` 41), fanout 4,
/// `slot_count` 600, epoch 1. LPIDs `1..=32` are made by `s3_new_page`
/// (marker `0x10 + x % 0x30`), every pin dropped, and none is evicted: a
/// fresh pool's free stack pops frame 0, 1, 2, …, and with their nine
/// MapLeafs the pages take all 41 ordinary frames, so LPID 32 sits in frame
/// `N − 1`, the last one D1 passes. Every page is dirty since its creation,
/// at content epoch 1. Then `s1_flip` runs (image 1; `e` 2; the list open),
/// and each MapLeaf, resident and dirty since its creation, is pre-touched
/// through [`s3_first_touch`] (§5.6's MapLeaf sentence, card A-3c-C-C's Work
/// 3: D1's adoptions set an entry in it; since card A-7a that entry set goes
/// through `Pool::write_guard`, which would copy it at content epoch `e − 1`
/// itself, so the pre-touch stays only to make the nine copies before step
/// 2's first adoption).
/// The reserve's five frames take the first five copies, and the next four
/// first touches claim the oldest ones, whose four records are listed. The
/// pool and its file.
pub fn ckpt_fixture_full<P: Primitives>() -> Result<(Arc<WbFile>, Pool<WbFile, P>), String> {
    if min_f(3) != 46 {
        return Err(format!("F_min(3) is {}, not 46", min_f(3)));
    }
    let (file, pool) = wb_pool::<P>(46, 4, 600, 1, H_MIN_TEST)?;
    let frames = pool.reserve_frames();
    if frames != (41..46) {
        return Err(format!("the reserve is {frames:?}, not 41..46"));
    }
    let mut made = Vec::new();
    for x in 1..=32u64 {
        let (got, p) = s3_new_page(&pool, made_marker(x)?).map_err(said)?;
        made.push(got);
        drop(p);
    }
    if made != (1..=32).collect::<Vec<u64>>() {
        return Err(format!("the pages made are {made:?}, not LPIDs 1..=32"));
    }
    let stats = pool.stats().map_err(said)?;
    if (stats.free, stats.evictions) != (0, 0) {
        return Err(format!(
            "after 32 pages {} frame(s) are free and {} eviction(s) ran, not none of either",
            stats.free, stats.evictions
        ));
    }
    let e = s1_flip(&pool).map_err(said)?;
    if e != 2 {
        return Err(format!("the fixture's flip gave epoch {e}, not 2"));
    }
    // LPIDs `1..=32` lie under MapLeafs `0..=8`, each resident: a resident
    // hit needs no free frame.
    for i in 0..=8u64 {
        let p = pin(&pool, PageKey::MapLeaf(i), &Hold::nothing()).map_err(said)?;
        s3_first_touch(&pool, &p, 0).map_err(said)?;
    }
    let listed = pool.image_list_info().map_err(said)?;
    if (listed.image, listed.records, listed.in_flight) != (Some(1), 4, 0) {
        return Err(format!(
            "after the nine pre-touches the list is {listed:?}, not image 1 with four records \
             and nothing in flight"
        ));
    }
    Ok((file, pool))
}

/// Pin `Lpid(x)` holding nothing and drop the pin (card A-3c-C-B, Work 9.5):
/// a page evicted is reloaded, clean.
pub fn pin_and_drop<P: Primitives>(pool: &Pool<WbFile, P>, x: u64) -> Result<(), StoreError> {
    let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
    drop(p);
    Ok(())
}

/// Pin `key` and give `s3_first_touch` its first touch with `marker` (card
/// A-3c-C-B, Work 9.2, 9.6 and 9.8): the pin is dropped afterwards.
pub fn first_touch<P: Primitives>(
    pool: &Pool<WbFile, P>,
    key: PageKey,
    marker: u8,
) -> Result<(), StoreError> {
    let p = pin(pool, key, &Hold::nothing())?;
    s3_first_touch(pool, &p, marker)?;
    drop(p);
    Ok(())
}

/// S3, the pre-touch of the S3 row PLAN-v3 names for A-3c (card A-3c-C-C,
/// Work 7 and Work 8; S-STORE §5.6 "When it copies": a dirty MapLeaf whose
/// content epoch is `e − 1` is copied at its first mutation in epoch `e`,
/// unless the map phase has taken that content; a clean one is not, card
/// A-7b-F1): for each MapLeaf of
/// `leaves`, ascending, pin it and give it [`s3_first_touch`]'s first touch,
/// which makes the epoch copy where [`Pool::needs_epoch_copy`] says so. A
/// test calls it right after its flip, before a mutation of those MapLeafs'
/// entries in the new epoch (the data phase's adoption of a page it maps, an
/// eviction's entry set), which since card A-7a goes through
/// `Pool::write_guard` and makes the copy itself where §5.6 says so: after
/// the pre-touch the MapLeaf is at content epoch `e`, so the store's call on
/// it copies nothing, and the copy is made before the first store call that
/// needs it. The copies stay in the reserve until
/// a claim or the map phase takes them: at `F` 18 (`R` 3) at most three are
/// made without a claim, at `F` 46 (`R` 5) at most five.
pub fn s3_touch_leaves<P: Primitives>(
    pool: &Pool<WbFile, P>,
    leaves: &[u64],
) -> Result<(), StoreError> {
    let mut order = leaves.to_vec();
    order.sort_unstable();
    for &i in &order {
        let p = pin(pool, PageKey::MapLeaf(i), &Hold::nothing())?;
        s3_first_touch(pool, &p, 0)?;
        drop(p);
    }
    Ok(())
}

/// S3, step 2 "called after an S1 flip as A-7c's checkpoint will call it"
/// (card A-3c-C-C, Work 7; S-STORE §15 S3: "step 2 (§13 step 2), its data
/// phase and then its map phase"): [`Pool::step2_data`], then
/// [`Pool::step2_map`], whose image root this answers. Run it after a flip
/// the test made.
pub fn s1_checkpoint<P: Primitives>(
    pool: &Pool<WbFile, P>,
) -> Result<nucleus_store::buf::ImageMapRoot, StoreError> {
    pool.step2_data()?;
    pool.step2_map()
}

/// A hook that bounds the map phase's looks for one MapLeaf's content (card
/// A-7b-F1), for a checkpoint on the test's own thread: a loop that restarts
/// with nothing changed fails the test, where it would else hang it.
pub fn looks_bounded() -> Hook {
    let last = Mutex::new((None, 0u32));
    Arc::new(move |point, key, _| {
        if matches!(point, HookPoint::MapSourceSlot) {
            let mut last = last.lock().unwrap_or_else(PoisonError::into_inner);
            let n = if last.0 == Some(key) { last.1 + 1 } else { 1 };
            *last = (Some(key), n);
            assert!(n <= 16, "{n} looks for the content of {key:?}");
        }
    })
}

/// The oracle of the page map and every page at the end of each epoch (card
/// A-3c-C-C, Work 7; S-STORE §1: an image is "the state of the page map and
/// every page at the end of epoch `k`"; §13: "Pages created or mutated only
/// after the flip are not part of the image"), written from those sentences
/// and from nothing in `step2.rs`. A test keeps it in step with the pool: a
/// page made or mutated in the current epoch is [`Self::wrote`], a freed one
/// [`Self::freed`], and each flip is [`Self::flip`], which freezes the
/// markers and the mapped set as the closing epoch's image.
#[derive(Debug, Clone)]
pub struct EpochOracle {
    /// The current epoch `e` (§1: it starts at 1).
    pub e: u32,
    /// Each mapped LPID's marker in the current epoch, as of now.
    now: BTreeMap<u64, u8>,
    /// Each closed image `k`: its mapped LPIDs and their markers.
    images: BTreeMap<u32, BTreeMap<u64, u8>>,
}

impl EpochOracle {
    /// A fresh file's oracle at epoch 1 (§1): nothing mapped, no image.
    pub fn new() -> EpochOracle {
        EpochOracle {
            e: 1,
            now: BTreeMap::new(),
            images: BTreeMap::new(),
        }
    }

    /// Page `x` was made or mutated in the current epoch with `marker`.
    pub fn wrote(&mut self, x: u64, marker: u8) {
        self.now.insert(x, marker);
    }

    /// Page `x` was freed (§4.2): unmapped from now on.
    pub fn freed(&mut self, x: u64) {
        self.now.remove(&x);
    }

    /// The flip that closes epoch `k = e` and opens `e + 1` (§13 step 0):
    /// the markers and the mapped set as they are now are image `k`'s.
    pub fn flip(&mut self) {
        let k = self.e;
        self.images.insert(k, self.now.clone());
        self.e += 1;
    }

    /// Image `k`'s page map and pages: each mapped LPID's marker, and the
    /// mapped set. `None` if no flip closed image `k`.
    pub fn image(&self, k: u32) -> Option<(BTreeMap<u64, u8>, BTreeSet<u64>)> {
        self.images
            .get(&k)
            .map(|m| (m.clone(), m.keys().copied().collect()))
    }
}

/// What [`s2_read_image`] read from an image (card A-3c-C-C, Work 7): the
/// image's page map and pages, as the file holds them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageRead {
    /// The LPIDs the image's map maps.
    pub mapped: BTreeSet<u64>,
    /// Each mapped LPID's marker, read from the slot the map names.
    pub markers: BTreeMap<u64, u8>,
    /// Every slot the image references: its map pages' and its pages'.
    pub slots: BTreeSet<u64>,
    /// How many map pages the image's map holds, root included.
    pub map_pages: u32,
}

/// S2, the read-back (card A-3c-C-C, Work 7; S-STORE §15 S2: "image `k`'s
/// map from the slot step 2 records for its root; each page from the slot
/// that map names, with its CRC checked and its content compared with the
/// oracle's epoch-`k` content"): through [`WbFile::peek`] and A-2's codecs
/// (`page::verify`, `map::check_map_page`), never the pool. From the root
/// [`nucleus_store::buf::ImageMapRoot`] names, at its level, each MapInner
/// and MapLeaf is read and verified with its position's id and checked as a
/// map page; each non-null MapLeaf entry `x` is read and verified with id
/// `x`. The answer is the mapped set, each page's marker, every slot
/// referenced and the map pages' count.
pub fn s2_read_image(
    file: &WbFile,
    root: ImageMapRoot,
    geom: &MapGeometry,
) -> Result<ImageRead, String> {
    let ps = u64::from(super::PS);
    let mut read = ImageRead {
        mapped: BTreeSet::new(),
        markers: BTreeMap::new(),
        slots: BTreeSet::new(),
        map_pages: 0,
    };
    // The page at `slot`, verified against `r` and `id`.
    type PageAt<'a> = &'a dyn Fn(u64, &Ref, u64) -> Result<Vec<u8>, String>;
    let page_at = |slot: u64, r: &Ref, id: u64| -> Result<Vec<u8>, String> {
        let bytes = file.peek(slot * ps, ps as usize).map_err(said)?;
        nucleus_store::page::verify(&bytes, r, id).map_err(said)?;
        Ok(bytes)
    };
    // The map page at `(level, index)` through `r`, walked.
    fn walk(
        geom: &MapGeometry,
        read: &mut ImageRead,
        level: u8,
        index: u64,
        r: Ref,
        page_at: PageAt<'_>,
    ) -> Result<(), String> {
        let bytes = page_at(
            r.slot,
            &r,
            map::position_id(map::Radix::Map, level, index).map_err(said)?,
        )?;
        map::check_map_page(&bytes, geom, level, index).map_err(said)?;
        read.slots.insert(r.slot);
        read.map_pages += 1;
        let f = geom.fanout();
        for c in 0..f {
            let cr = map::map_ref(&bytes, geom, c).map_err(said)?;
            if cr.is_null() {
                continue;
            }
            if level == 0 {
                let x = index * f + c;
                let page = page_at(cr.slot, &cr, x)?;
                let marker = page
                    .get(super::MARK)
                    .copied()
                    .ok_or("a page shorter than the marker")?;
                read.mapped.insert(x);
                read.markers.insert(x, marker);
                read.slots.insert(cr.slot);
            } else {
                let (cl, ci) = geom.child(level, index, c).map_err(said)?;
                walk(geom, read, cl, ci, cr, page_at)?;
            }
        }
        Ok(())
    }
    if root.root.is_null() {
        return Err("the image root is null".into());
    }
    walk(geom, &mut read, root.level, 0, root.root, &page_at)?;
    Ok(read)
}

/// S2's comparison (card A-3c-C-C, Work 7): the mapped set equals the
/// oracle's image-`k` set, field for field; each marker equals the oracle's;
/// `root.level` is `level`; and every slot the image references is `Used` in
/// the pool's slot allocator (§4.4 item 2: "the image being written").
pub fn s2_check<P: Primitives>(
    read: &ImageRead,
    root: ImageMapRoot,
    oracle: &EpochOracle,
    k: u32,
    pool: &Pool<WbFile, P>,
    level: u8,
) -> Result<(), String> {
    let Some((markers, mapped)) = oracle.image(k) else {
        return Err(format!("the oracle has no image {k}"));
    };
    if root.image != k {
        return Err(format!(
            "the root is image {}'s, not image {k}'s",
            root.image
        ));
    }
    if root.level != level {
        return Err(format!("the root is at level {}, not {level}", root.level));
    }
    if read.mapped != mapped {
        return Err(format!(
            "the image maps {:?}, the oracle {:?}",
            read.mapped, mapped
        ));
    }
    if read.markers != markers {
        return Err(format!(
            "the image's markers are {:?}, the oracle's {:?}",
            read.markers, markers
        ));
    }
    for slot in &read.slots {
        if pool.slot_use(*slot).map_err(said)? != SlotUse::Used {
            return Err(format!(
                "slot {slot}, which the image references, is not Used"
            ));
        }
    }
    Ok(())
}

/// The oracle of a `ckpt_fixture(lpids, dirty_pages, dirty_mapleafs, false)`
/// state at its flip (image 1), written from the fixture's card (A-3c-C-B,
/// Work 8): pages `1..=lpids` carry `0x10 + x % 0x30`, each dirty page
/// `0x80 + x % 0x40`, and the page `4i + 1` of each dirty MapLeaf `0x40 + i`
/// (card A-3c-C-E, Work 4: the copy `tests/ck_map.rs` and `tests/ck_step2.rs`
/// each keep, shared here; their copies stay).
pub fn fixture_oracle(
    lpids: u64,
    dirty_pages: &[u64],
    dirty_mapleafs: &[u64],
) -> Result<EpochOracle, String> {
    let byte = |v: u64| u8::try_from(v).map_err(|_| format!("no marker byte for {v}"));
    let mut oracle = EpochOracle::new();
    for x in 1..=lpids {
        oracle.wrote(x, byte(0x10 + x % 0x30)?);
    }
    for &x in dirty_pages {
        oracle.wrote(x, byte(0x80 + x % 0x40)?);
    }
    for &i in dirty_mapleafs {
        oracle.wrote(4 * i + 1, byte(0x40 + i)?);
    }
    oracle.flip();
    Ok(oracle)
}

/// The map's geometry as every fixture builds it (card A-3c-C-E, Work 4):
/// fanout 4 at [`super::PS`].
pub fn geom() -> Result<MapGeometry, String> {
    MapGeometry::with_fanout(usize::try_from(super::PS).map_err(|_| "PS past usize")?, 4)
        .map_err(|e| format!("the geometry: {e}"))
}

/// Read image `k` back through S2 and compare it with the oracle (card
/// A-3c-C-E, Work 4; S-STORE §15 S2): the mapped set, every marker, the
/// root's level `level`, and every slot referenced `Used`. The same check
/// `tests/ck_map.rs` and `tests/ck_step2.rs` make on the platform's
/// backend, on any backend `P`, so a scenario under the interleaving
/// harness makes it on the model checker's.
pub fn check_image<P: Primitives>(
    file: &WbFile,
    root: ImageMapRoot,
    oracle: &EpochOracle,
    k: u32,
    pool: &Pool<WbFile, P>,
    level: u8,
) -> Result<(), String> {
    let read = s2_read_image(file, root, &geom()?)?;
    s2_check(&read, root, oracle, k, pool, level)
}

/// A fresh slot `alloc` took for a write that moves no home (card A-3c-C-D;
/// S-STORE §4.4 "Every page write ... goes to a fresh slot", §4.5): the map
/// phase's write of a map page, which never makes a slot a current home, or
/// a copy's write, whose record names no home. Written into the oracle as a
/// page of no page's kind, so that only the slot's use changes: `Used`.
pub fn slot_taken(oracle: &mut WbOracle, slot: u64) {
    /// A kind no page has: the page kinds are below it.
    const NO_PAGE_KIND: u8 = 200;
    let e = oracle.e;
    // The slot is its own id, so no two such writes share a "home".
    oracle.wrote(NO_PAGE_KIND, slot, slot, e);
}

/// What [`two_ckpt_fixture`] answers: the pool, its file, and the two
/// oracles the fixture kept in step with every write it made.
pub struct TwoCkptFixture<P: Primitives = StdPrimitives> {
    /// The file.
    pub file: Arc<WbFile>,
    /// The pool, at epoch 2 with image 1 built and nothing resident.
    pub pool: Pool<WbFile, P>,
    /// The oracle of the page map at the end of each epoch (S-STORE §1),
    /// with image 1 closed.
    pub oracle: EpochOracle,
    /// The oracle of slots and homes (§4.3–§4.5), at epoch 2.
    pub slots: WbOracle,
}

/// The two-checkpoint fixture (card A-3c-C-D, Work 12; S-STORE §15
/// I-CKPT-AT-T's two-checkpoint variant: "MapLeafs M and N under one
/// level-1 MapInner P, the map's root, with page X under M and page Y under
/// N, all written by a checkpoint `k − 1`"): `n` 1, `F` 18 (`R` 3, `N` 15),
/// fanout 4, `slot_count` 600, epoch 1. LPIDs 1..=15 are made by
/// [`s3_new_page`] (marker `0x10 + x % 0x30`), each pin dropped and each
/// page evicted as it is made, so MapLeafs 0..3 lie under P = MapInner
/// `(1, 0)`, the root; then every MapLeaf still resident is evicted. Then
/// `s1_flip` (image 1; `e` = 2) and [`s1_checkpoint`]: image 1 writes the
/// four MapLeafs and P, so every map page has an image ref. The slot oracle
/// is kept in step: every eviction of epoch 1 wrote a page whose superseded
/// home carried the same epoch (freed, §4.4), and the map phase's writes
/// took fresh slots and moved no home. The pool, its file and the two
/// oracles.
pub fn two_ckpt_fixture<P: Primitives>() -> Result<TwoCkptFixture<P>, String> {
    if min_f(1) != 18 {
        return Err(format!("F_min(1) is {}, not 18", min_f(1)));
    }
    let (file, pool) = wb_pool::<P>(18, 4, 600, 1, H_MIN_TEST)?;
    if pool.reserve_frames().len() != 3 {
        return Err("the reserve is not three frames at F 18 and n 1".to_string());
    }
    let ps64 = u64::from(super::PS);
    let mut oracle = EpochOracle::new();
    for x in 1..=15u64 {
        let m = made_marker(x)?;
        let (got, p) = s3_new_page(&pool, m).map_err(said)?;
        drop(p);
        if got != x {
            return Err(format!("the page made is LPID {got}, not {x}"));
        }
        evict_out(&pool, PageKey::Lpid(x)).map_err(said)?;
        oracle.wrote(x, m);
    }
    for i in 0..4u64 {
        if !evict_if_resident(&pool, PageKey::MapLeaf(i)).map_err(said)?
            && pool.frame_of(PageKey::MapLeaf(i)).map_err(said)?.is_some()
        {
            return Err(format!("MapLeaf {i} did not leave the page table"));
        }
    }
    if pool.map_shape().map_err(said)?.root_level != 1 {
        return Err("the map's root is not the level-1 MapInner P".to_string());
    }
    let e = s1_flip(&pool).map_err(said)?;
    if e != 2 {
        return Err(format!("the fixture's flip gave epoch {e}, not 2"));
    }
    oracle.flip();
    // Every write so far is an eviction in epoch 1 of a page made in epoch 1:
    // its superseded home carried epoch 1, the current one, so §4.4 frees it
    // (`wrote`'s and `wrote_mapleaf`'s rule), and a MapLeaf's is unlisted.
    let mut slots = WbOracle::new(super::PS, 600, 1);
    for w in file.writes() {
        let slot = w.offset / ps64;
        match (w.kind, w.epoch) {
            (3, 1) => slots.wrote(3, w.id, slot, 1),
            (6, 1) => slots.wrote_mapleaf(w.id, slot, 1, false),
            (kind, epoch) => {
                return Err(format!(
                    "a write of kind {kind} at epoch {epoch} in the fixture's log, which only \
                     epoch-1 evictions make"
                ));
            }
        }
    }
    slots.flip();
    let before = file.writes().len();
    let root = s1_checkpoint(&pool).map_err(said)?;
    if (root.image, root.level) != (1, 1) || root.root.is_null() {
        return Err(format!("image 1's root is {root:?}, not a level-1 root"));
    }
    // The map phase's writes: fresh slots, no home moved.
    for w in &file.writes()[before..] {
        slot_taken(&mut slots, w.offset / ps64);
    }
    Ok(TwoCkptFixture {
        file,
        pool,
        oracle,
        slots,
    })
}
