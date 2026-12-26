//! The free set, persisted (card A-7b; S-STORE §4.3, §13 step 2 "then the free
//! set last"): rows I-FREE-EXACT ("full: FreeSet pages read back"),
//! `t_replica_region` ("persisted: the slot bitmaps of checkpoints through the
//! region, FreeSet pages read back") and I-NO-INPLACE ("write hook on step 2's
//! writes").
//!
//! The judge is written from §4.3 alone: a slot in `[3, slot_count)` is free in
//! image `k` exactly when S2's read-back of image `k` does not reach it, no
//! FreeSet page of the image lies there, and it is not reserved; an LPID is
//! free exactly when that read-back does not map it. The FreeSet pages are read
//! by this file's own walk ([`raw_free_set`]); the store's reader must agree.
//!
//! Card A-7b-E adds row I-FREE-SAFE's form for the homes (§4.4 "Homes in
//! doubt", "No current home is freed under its page"): `homes_no_image_took`,
//! `hot_pages_keep_no_stale_home` and `current_home_kept`.
//!
//! Card A-7b-F1 adds the kept homes of the MapLeafs (§4.4 "Kept homes"):
//! `clean_mapleafs_past_f`, `kept_home_places` and `home_replaced_after_take`.
//!
//! Card A-7b-F2 adds cases that the gates of A-7b and A-7b-E asked for:
//! `free_set_writes_beside_growth`, `stop_between_image_writes` and
//! `doubt_in_the_grown_file`.

mod wb_support;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use nucleus_env::{EnvError, File};
use nucleus_store::StoreError;
use nucleus_store::buf::{
    Hold, ImageFreeRoot, ImageMapRoot, ImageSlot, PageKey, Pool, PoolConfig, SlotInit, SlotUse,
    WriteBackConfig,
};
use nucleus_store::freeset::{FreeSetImage, leaf_bits, read_free_set, shape};
use nucleus_store::map::{self, MapGeometry, Radix, position_of};
use nucleus_store::meta::Ref;
use nucleus_store::page::{self, Kind};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::{
    EpochOracle, ImageRead, first_touch, looks_bounded, s2_check, s2_read_image,
};
use wb_support::drive::{evict_if_resident, s1_flip, s3_free, s3_new_page, s3_release};
use wb_support::fail::{assert_class, assert_stopped};
use wb_support::file::WbFile;
use wb_support::{H_MIN_TEST, PS, RESERVED, callers_for, min_f, pin, pin_read, said, wb_pool};

/// The bits a FreeSetLeaf holds at 4 KiB: `8·(4096 − 24)`.
const BITS: u64 = 32_576;

/// Lock a test mutex, recovering from poison.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What this file's own walk found in a free set.
struct Raw {
    /// The slots marked free.
    slots: BTreeSet<u64>,
    /// The LPIDs marked free.
    lpids: BTreeSet<u64>,
    /// The slots of the FreeSet pages.
    pages: BTreeSet<u64>,
}

/// The page at `r`, checked by §3.3 against the id its position must have.
fn page_at(file: &WbFile, r: &Ref, level: u8, index: u64) -> Result<Vec<u8>, String> {
    let bytes = file
        .peek(r.slot * u64::from(PS), PS as usize)
        .map_err(said)?;
    let id = map::position_id(Radix::FreeSet, level, index).map_err(said)?;
    let h = page::verify(&bytes, r, id).map_err(said)?;
    let kind = if level == 0 {
        Kind::FreeSetLeaf
    } else {
        Kind::FreeSetInner
    };
    if h.kind != kind {
        return Err(format!("kind {:?} at level {level}", h.kind));
    }
    Ok(bytes)
}

/// The free set at `free`, walked from the root by the ids the pages carry.
fn raw_free_set(file: &WbFile, free: &ImageFreeRoot, geom: &MapGeometry) -> Result<Raw, String> {
    let root = file
        .peek(free.root.slot * u64::from(PS), PS as usize)
        .map_err(said)?;
    let (radix, top, 0) = position_of(page::read_header(&root).map_err(said)?.id) else {
        return Err("the root is not at index 0".into());
    };
    if radix != Radix::FreeSet || top == 0 {
        return Err(format!("the root is {radix:?} at level {top}"));
    }
    let mut raw = Raw {
        slots: BTreeSet::new(),
        lpids: BTreeSet::new(),
        pages: BTreeSet::new(),
    };
    let slot_leaves = free.slot_count.div_ceil(BITS);
    let mut todo = vec![(top, 0u64, free.root)];
    while let Some((level, index, r)) = todo.pop() {
        let bytes = page_at(file, &r, level, index)?;
        if !raw.pages.insert(r.slot) {
            return Err(format!("slot {} holds two FreeSet pages", r.slot));
        }
        if level > 0 {
            for c in 0..geom.fanout() {
                let child = map::map_ref(&bytes, geom, c).map_err(said)?;
                if !child.is_null() {
                    todo.push((level - 1, index * geom.fanout() + c, child));
                }
            }
            continue;
        }
        for (at, byte) in bytes[24..].iter().enumerate() {
            for bit in 0..8 {
                if byte >> bit & 1 == 1 {
                    let i = index * BITS + at as u64 * 8 + bit;
                    if index < slot_leaves {
                        raw.slots.insert(i);
                    } else {
                        raw.lpids.insert(i - slot_leaves * BITS);
                    }
                }
            }
        }
    }
    Ok(raw)
}

/// The store's reader on `free`.
fn read(
    file: &WbFile,
    free: &ImageFreeRoot,
    geom: &MapGeometry,
) -> Result<FreeSetImage, StoreError> {
    read_free_set(file, PS, geom, free.root, free.slot_count, free.next_lpid)
}

/// A pool, its oracle, and the images its checkpoints built.
struct Rig {
    file: Arc<WbFile>,
    pool: Pool<WbFile, StdPrimitives>,
    geom: MapGeometry,
    oracle: EpochOracle,
    /// Every slot the last image names, and the one before it.
    images: [BTreeSet<u64>; 2],
    /// The last image's two roots.
    last: Option<(ImageMapRoot, ImageFreeRoot)>,
    /// What no write may touch: [`Rig::images`], shared with the write hook.
    protected: Arc<Mutex<BTreeSet<u64>>>,
}

impl Rig {
    /// A fresh pool of `frames` frames with map fanout `fanout`.
    fn new(frames: u32, fanout: u64, slots: u64) -> Result<Rig, String> {
        let (file, pool) = wb_pool::<StdPrimitives>(frames, fanout, slots, 1, H_MIN_TEST)?;
        Rig::over(file, pool, fanout)
    }

    /// A rig over a pool the test built, with I-NO-INPLACE's write hook: no
    /// page write lands in a fixed or a reserved slot, or in one that the last
    /// two images name.
    fn over(
        file: Arc<WbFile>,
        pool: Pool<WbFile, StdPrimitives>,
        fanout: u64,
    ) -> Result<Rig, String> {
        let protected: Arc<Mutex<BTreeSet<u64>>> = Arc::default();
        let seen = Arc::clone(&protected);
        file.set_on_write(Some(Arc::new(move |slot, _| {
            if slot < 3 || RESERVED.contains(&slot) || lock(&seen).contains(&slot) {
                return Err(format!("a page write at slot {slot}, which is not fresh"));
            }
            Ok(())
        })));
        Ok(Rig {
            geom: MapGeometry::with_fanout(PS as usize, fanout).map_err(said)?,
            file,
            pool,
            oracle: EpochOracle::new(),
            images: Default::default(),
            last: None,
            protected,
        })
    }

    /// A new page with `marker`.
    fn make(&mut self, marker: u8) -> Result<u64, String> {
        let (x, p) = s3_new_page(&self.pool, marker).map_err(said)?;
        drop(p);
        self.oracle.wrote(x, marker);
        Ok(x)
    }

    /// Page `x` written with `marker`.
    fn touch(&mut self, x: u64, marker: u8) -> Result<(), String> {
        // §5.6: an operation pins the MapLeaf of a page it changes first.
        let leaf = PageKey::MapLeaf(x / self.geom.fanout());
        let held = pin(&self.pool, leaf, &Hold::nothing()).map_err(said)?;
        first_touch(&self.pool, PageKey::Lpid(x), marker).map_err(said)?;
        drop(held);
        self.oracle.wrote(x, marker);
        Ok(())
    }

    /// Page `x` freed.
    fn free(&mut self, x: u64) -> Result<(), String> {
        s3_free(&self.pool, x, self.geom.fanout()).map_err(said)?;
        self.oracle.freed(x);
        Ok(())
    }

    /// Evict page `x`, and its MapLeaf with `leaf`.
    fn evict(&self, x: u64, leaf: bool) -> Result<(), String> {
        evict_if_resident(&self.pool, PageKey::Lpid(x)).map_err(said)?;
        if leaf {
            let i = x / self.geom.fanout();
            evict_if_resident(&self.pool, PageKey::MapLeaf(i)).map_err(said)?;
        }
        Ok(())
    }

    /// Flip; the two phases before the free set, with `between` after each.
    fn until_map(
        &mut self,
        mut between: impl FnMut(&mut Rig) -> Result<(), String>,
    ) -> Result<ImageMapRoot, String> {
        s1_flip(&self.pool).map_err(said)?;
        self.oracle.flip();
        between(self)?;
        self.pool.step2_data().map_err(said)?;
        between(self)?;
        self.pool.set_hook(Some(looks_bounded()));
        let root = self.pool.step2_map().map_err(said)?;
        self.pool.set_hook(None);
        between(self)?;
        Ok(root)
    }

    /// A whole step 2 and step 6, with every check of image `k`.
    fn checkpoint(
        &mut self,
        between: impl FnMut(&mut Rig) -> Result<(), String>,
    ) -> Result<ImageFreeRoot, String> {
        let root = self.until_map(between)?;
        let free = self.pool.step2_free().map_err(said)?;
        if free.image != root.image {
            return Err(format!("{free:?} is not image {}'s", root.image));
        }
        // Read after the free set is written, so a FreeSet page over a page of
        // the image is caught too.
        let image = s2_read_image(&self.file, root, &self.geom)?;
        s2_check(
            &image,
            root,
            &self.oracle,
            root.image,
            &self.pool,
            root.level,
        )?;
        let named = self.exact(&image, &free)?;
        // What a crash anywhere in step 2 leaves is the last image, whole.
        if let Some((root, free)) = &self.last {
            let image = s2_read_image(&self.file, *root, &self.geom)?;
            let raw = raw_free_set(&self.file, free, &self.geom)?;
            let names: BTreeSet<u64> = image.slots.union(&raw.pages).copied().collect();
            if !self.images[0].is_superset(&names) || names.len() + 2 != self.images[0].len() {
                return Err(format!("image {} changed after it was built", root.image));
            }
        }
        self.last = Some((root, free));
        self.release(named)?;
        Ok(free)
    }

    /// I-FREE-EXACT on the pages read back; the answer is every slot image `k`
    /// names.
    fn exact(&self, image: &ImageRead, free: &ImageFreeRoot) -> Result<BTreeSet<u64>, String> {
        let raw = raw_free_set(&self.file, free, &self.geom)?;
        let read = read(&self.file, free, &self.geom).map_err(said)?;
        let mut named: BTreeSet<u64> = image.slots.union(&raw.pages).copied().collect();
        if named.len() != image.slots.len() + raw.pages.len() {
            return Err("a FreeSet page lies on a page of the image".into());
        }
        let want: BTreeSet<u64> = (3..free.slot_count)
            .filter(|s| !named.contains(s) && !RESERVED.contains(s))
            .collect();
        if raw.slots != want {
            return Err(format!(
                "slots free but named {:?}, unnamed but not free {:?}",
                raw.slots.difference(&want).collect::<Vec<_>>(),
                want.difference(&raw.slots).collect::<Vec<_>>()
            ));
        }
        let want: BTreeSet<u64> = (1..free.next_lpid)
            .filter(|x| !image.mapped.contains(x))
            .collect();
        if raw.lpids != want {
            return Err(format!(
                "LPIDs free but mapped {:?}, unmapped but not free {:?}",
                raw.lpids.difference(&want).collect::<Vec<_>>(),
                want.difference(&raw.lpids).collect::<Vec<_>>()
            ));
        }
        if read.slot_count() != free.slot_count
            || read.next_lpid() != free.next_lpid
            || (0..=free.slot_count).any(|s| read.slot_free(s) != raw.slots.contains(&s))
            || (0..=free.next_lpid).any(|x| read.lpid_free(x) != raw.lpids.contains(&x))
            || read.pages().iter().copied().collect::<BTreeSet<_>>() != raw.pages
        {
            return Err("the store's reader disagrees with the pages".into());
        }
        named.extend(RESERVED);
        for s in 3..free.slot_count {
            let is = self
                .pool
                .image_slot(s)
                .map_err(said)?
                .ok_or("step 2 runs")?;
            let want = if named.contains(&s) {
                ImageSlot::Named
            } else if self.images[0].contains(&s) {
                ImageSlot::Superseded
            } else {
                ImageSlot::Unnamed
            };
            if is != want {
                return Err(format!("slot {s} is {is:?}, not {want:?}"));
            }
        }
        Ok(named)
    }

    /// Step 6, as A-7c's checkpoint runs it: the slots the last image names and
    /// this one does not become pending.
    fn release(&mut self, named: BTreeSet<u64>) -> Result<(), String> {
        let newly: Vec<u64> = self.images[0].difference(&named).copied().collect();
        s3_release(&self.pool, &newly).map_err(said)?;
        self.images.swap(0, 1);
        self.images[0] = named;
        *lock(&self.protected) = self.images.iter().flatten().copied().collect();
        Ok(())
    }

    /// No write broke I-NO-INPLACE, and every page reads its last marker.
    fn end(&self, pages: &[(u64, u8)]) -> Result<(), String> {
        let bad = self.file.violations();
        if !bad.is_empty() {
            return Err(format!("{bad:?}"));
        }
        for &(x, m) in pages {
            let got = pin_read(&self.pool, PageKey::Lpid(x)).map_err(said)?;
            if got != m {
                return Err(format!("page {x} reads {got}, not {m}"));
            }
        }
        Ok(())
    }

    /// Every slot in use that nothing names: neither of the last two images nor
    /// a current home.
    fn orphans(&self) -> Result<Vec<u64>, String> {
        let next = self.pool.lpid_stats().map_err(said)?.next_lpid;
        let leaves = next.div_ceil(self.geom.fanout());
        let mut held: BTreeSet<u64> = self.images.iter().flatten().copied().collect();
        for i in 0..leaves {
            let home = self.pool.latch_leaf_parent(i).map_err(said)?.leaf_ref();
            held.insert(home.slot);
            let p = pin(&self.pool, PageKey::MapLeaf(i), &Hold::nothing()).map_err(said)?;
            let g = p.latch_shared().map_err(said)?;
            for c in 0..self.geom.fanout() {
                held.insert(map::map_ref(&g, &self.geom, c).map_err(said)?.slot);
            }
        }
        let count = self.pool.slot_stats().map_err(said)?.slot_count;
        let mut out = Vec::new();
        for s in 3..count {
            if self.pool.slot_use(s).map_err(said)? == SlotUse::Used && !held.contains(&s) {
                out.push(s);
            }
        }
        Ok(out)
    }
}

/// Row I-FREE-EXACT (§4.3; "full: FreeSet pages read back"), and I-NO-INPLACE's
/// write hook on step 2's writes: eight checkpoints of a pool at its minimum
/// with pages made, changed, freed and evicted, before the flip and between and
/// after step 2's phases, so that current state differs from the image at each
/// (homes of epoch `k+1`, LPIDs allocated or freed since the flip, eviction
/// homes no image adopted). Mutants BITMAP-OMITS-FREESET-PAGES, INPLACE-EVICT,
/// INPLACE-STEP2, OLD-FREESET-KEPT, SLOTS-CURRENT, LPIDS-CURRENT, ENTRY-SLOT-KEPT,
/// BITS-AFTER-RECORDS, OLD-PAGE-FROM-SOURCE, SUPERSEDED-KEPT,
/// MAPLEAF-SLOT-KEPT, MAPINNER-SLOT-KEPT.
#[test]
fn row_i_free_exact() {
    let mut rig = Rig::new(min_f(3), 4, 600).unwrap();
    let mut live: Vec<(u64, u8)> = Vec::new();
    // A fixed sequence: the test takes no randomness from the system.
    let mut seed = 0x9E37_79B9u32;
    let mut pick = move |n: usize| {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (seed >> 16) as usize % n
    };
    for x in 0..40u8 {
        live.push((rig.make(x + 1).unwrap(), x + 1));
    }
    let mut mark = 50u8;
    for _ in 0..8 {
        let mut stir = |rig: &mut Rig, frees: bool| -> Result<(), String> {
            for _ in 0..12 {
                mark = mark.wrapping_add(1);
                let at = pick(live.len());
                match pick(5) {
                    0 if frees && live.len() > 20 => {
                        let (x, _) = live.swap_remove(at);
                        rig.free(x)?;
                    }
                    1 => live.push((rig.make(mark)?, mark)),
                    2 => rig.evict(live[at].0, true)?,
                    _ => {
                        live[at].1 = mark;
                        rig.touch(live[at].0, mark)?;
                        rig.evict(live[at].0, pick(2) == 0)?;
                    }
                }
            }
            Ok(())
        };
        stir(&mut rig, true).unwrap();
        // The flip's own dirty pages are written before one of them is freed.
        let mut phase = 0;
        rig.checkpoint(|rig| {
            phase += 1;
            stir(rig, phase > 1)
        })
        .unwrap();
        assert_eq!(rig.orphans().unwrap(), Vec::<u64>::new());
        assert!(
            rig.file.violations().is_empty(),
            "{:?}",
            rig.file.violations()
        );
    }
    rig.end(&live).unwrap();
}

/// `t_replica_region`, persisted (§2.4; row I-META-COPIES): "a store grows past
/// the region, with allocations and evictions through it, and at A-7b a
/// checkpoint after each growth. A hook on every page write asserts that none
/// lands in a reserved slot, and the persisted slot bitmaps mark the reserved
/// slots used." 258 slots hold the region's two and nothing after it. Mutant
/// REPLICA-SLOT-FREE.
#[test]
fn t_replica_region_persisted() {
    let mut rig = Rig::new(min_f(1), 254, 258).unwrap();
    let mut pages = Vec::new();
    let mut growths = Vec::new();
    for round in 0..6u8 {
        for i in 0..70u8 {
            let m = round * 40 + i % 40 + 1;
            let x = rig.make(m).unwrap();
            pages.push((x, m));
            rig.evict(x, false).unwrap();
        }
        let free = rig.checkpoint(|_| Ok(())).unwrap();
        growths.push((free.slot_count - 258) / 256);
        let read = read(&rig.file, &free, &rig.geom).unwrap();
        for s in RESERVED {
            assert!(!read.slot_free(s), "reserved slot {s} is free on file");
        }
        assert!(read.slot_free(255) || rig.images[0].contains(&255));
    }
    assert_eq!((growths[0], growths[5]), (0, 1), "{growths:?}");
    rig.end(&pages).unwrap();
}

/// A pool whose LPID bitmap has several leaves, over a file with `free` free
/// slots: every other slot is used by nothing this test reads.
fn wide(fanout: u64, slots: u64, free: Vec<u64>, next_lpid: u64) -> Result<Rig, String> {
    let file = Arc::new(WbFile::new().map_err(said)?);
    file.set_len(slots * u64::from(PS)).map_err(said)?;
    let frames = min_f(1);
    let cfg = PoolConfig {
        frames,
        page_size: PS,
        callers: callers_for(frames, H_MIN_TEST).ok_or("no callers")?,
    };
    let wb = WriteBackConfig {
        slots: SlotInit::Given {
            free,
            pending: Vec::new(),
        },
        next_lpid,
        ..WriteBackConfig::fresh(PS, fanout, slots)
    };
    let pool =
        Pool::with_writeback_below_minimum_for_tests(Arc::clone(&file), cfg, wb).map_err(said)?;
    Rig::over(file, pool, fanout)
}

/// §13 step 2 "Sizing" and "Convergence": the free set's own allocation grows
/// the file, for every number of free slots it can start with, and the bitmap
/// covers the grown file. Fanout 2 and five LPID leaves make a root at level 3
/// and 13 pages; at each of `0..=13` free slots left, image 1's free set is
/// exact and names its own pages. Mutants SIZE-BEFORE-GROWTH,
/// ROOT-LEVEL-ONE, PARENT-STALE.
#[test]
fn free_set_grows_the_file() {
    let want = shape(
        PS as usize,
        &MapGeometry::with_fanout(4096, 2).unwrap(),
        600,
        4 * BITS + 1,
    )
    .unwrap();
    assert_eq!((want.slot_leaves, want.lpid_leaves), (1, 5));
    assert_eq!((want.level, want.pages), (3, 6 + 3 + 2 + 1));
    for left in 0..=want.pages {
        // The map's root is the one page image 1 needs besides.
        let free: Vec<u64> = (300..301 + left).collect();
        let mut rig = wide(2, 600, free, 4 * BITS + 1).unwrap();
        let got = rig.checkpoint(|_| Ok(())).unwrap();
        let grown = if left < want.pages { 256 } else { 0 };
        assert_eq!(got.slot_count, 600 + grown, "{left} slots left");
        rig.end(&[]).unwrap();
    }
}

/// The growth that the free set's allocation makes puts the file past one
/// leaf's bits, so the slot bitmap needs a leaf more than when it was sized
/// first: "the checkpointer recomputes the number of FreeSet pages after the
/// growth and allocates the difference". Mutant SIZE-BEFORE-GROWTH.
#[test]
fn free_set_growth_crosses_a_leaf() {
    let slots = BITS - 100;
    let mut rig = wide(4, slots, vec![300, 301], 1).unwrap();
    let got = rig.checkpoint(|_| Ok(())).unwrap();
    assert_eq!(got.slot_count, slots + slots / 16);
    let read = read(&rig.file, &got, &rig.geom).unwrap();
    assert_eq!(
        read.pages().len(),
        4,
        "two slot leaves, an LPID leaf, the root"
    );
    assert!(read.slot_free(got.slot_count - 1));
}

/// An eviction between two of the free set's allocations takes the last free
/// slots and grows the file itself: the bitmap covers that growth, and the
/// eviction's slot, no part of image `k`, is free in it. The slot hook runs in
/// the checkpointer's own allocation, so the order is fixed. Mutant
/// SLOTS-CURRENT.
#[test]
fn eviction_inside_the_free_set() {
    let (file, pool) = wb_pool::<StdPrimitives>(min_f(1), 4, 600, 1, H_MIN_TEST).unwrap();
    let mut rig = Rig::over(file, pool, 4).unwrap();
    let x = rig.make(7).unwrap();
    let root = rig.until_map(|_| Ok(())).unwrap();
    rig.touch(x, 8).unwrap();
    let rig = Arc::new(rig);
    let took: Arc<Mutex<Vec<u64>>> = Arc::default();
    let (weak, seen) = (Arc::downgrade(&rig), Arc::clone(&took));
    rig.pool.set_slot_hook(Some(Arc::new(move |s| {
        let first = {
            let mut t = lock(&seen);
            t.push(s);
            t.len() == 1
        };
        if let (true, Some(rig)) = (first, weak.upgrade()) {
            evict_if_resident(&rig.pool, PageKey::Lpid(x)).unwrap();
        }
    })));
    let free = rig.pool.step2_free().unwrap();
    rig.pool.set_slot_hook(None);
    let image = s2_read_image(&rig.file, root, &rig.geom).unwrap();
    rig.exact(&image, &free).unwrap();
    let took = lock(&took).clone();
    assert_eq!(took.len(), 4, "the eviction's slot among the three pages'");
    let read = read(&rig.file, &free, &rig.geom).unwrap();
    assert!(
        read.slot_free(took[1]),
        "a home of epoch 2 is not image 1's"
    );
    assert_eq!(rig.pool.slot_use(took[1]).unwrap(), SlotUse::Used);
}

/// The free set is written once for each image, and only after its map.
/// Mutants FREESET-BEFORE-MAP, FREESET-TWICE.
#[test]
fn free_set_order() {
    let mut rig = Rig::new(min_f(1), 4, 600).unwrap();
    rig.make(1).unwrap();
    s1_flip(&rig.pool).unwrap();
    rig.pool.step2_data().unwrap();
    assert_class(
        "the free set",
        &rig.pool.step2_free(),
        Sqlstate::InternalError,
    )
    .unwrap();

    let mut rig = Rig::new(min_f(1), 4, 600).unwrap();
    rig.make(1).unwrap();
    rig.checkpoint(|_| Ok(())).unwrap();
    assert_class(
        "the free set",
        &rig.pool.step2_free(),
        Sqlstate::InternalError,
    )
    .unwrap();
}

/// Every failure of the free set, and of the page the map phase reads for it,
/// is a checkpoint step's and stops the store (§9.2): a failed write of a
/// FreeSet page, a failed growth or allocation, and an old MapLeaf that reads back with an
/// error or damaged. Mutants FREESET-ERROR-CLIENT,
/// OLD-PAGE-UNVERIFIED.
#[test]
fn free_set_failures_poison() {
    // Image 2's free set: the next free slot is known, so its write fails.
    let mut rig = Rig::new(min_f(1), 4, 600).unwrap();
    rig.make(1).unwrap();
    rig.until_map(|_| Ok(())).unwrap();
    let next = (3..600)
        .find(|s| rig.pool.slot_use(*s).unwrap() == SlotUse::Free)
        .unwrap();
    rig.file.fail_write_at(Some(next * u64::from(PS)));
    let got = rig.pool.step2_free();
    assert_class("a write", &got, Sqlstate::IoError).unwrap();
    assert_stopped("the next call", &rig.pool.step2_free(), Sqlstate::IoError).unwrap();

    // One free slot after the map's root, and the file cannot grow.
    let mut rig = wide(4, 600, vec![300, 301], 1).unwrap();
    rig.until_map(|_| Ok(())).unwrap();
    rig.file.fail_set_len(true);
    let got = rig.pool.step2_free();
    assert_class("a growth", &got, Sqlstate::IoError).unwrap();
    assert_stopped("the next call", &rig.pool.step2_free(), Sqlstate::IoError).unwrap();

    // No room for the list of its slots.
    let mut rig = Rig::new(min_f(1), 4, 600).unwrap();
    rig.until_map(|_| Ok(())).unwrap();
    rig.pool.set_fail_alloc_after_open(true).unwrap();
    let got = rig.pool.step2_free();
    assert_class("the list", &got, Sqlstate::OutOfMemory).unwrap();
    let again = rig.pool.step2_free();
    assert_stopped("the next call", &again, Sqlstate::OutOfMemory).unwrap();

    // MapLeaf 0's page in image 1, read when checkpoint 2 replaces it.
    for damage in [false, true] {
        let mut rig = Rig::new(min_f(1), 4, 600).unwrap();
        let x = rig.make(1).unwrap();
        rig.checkpoint(|_| Ok(())).unwrap();
        rig.touch(x, 2).unwrap();
        s1_flip(&rig.pool).unwrap();
        rig.pool.step2_data().unwrap();
        let at = rig.pool.image_ref(0, 0).unwrap().slot * u64::from(PS);
        let class = if damage {
            rig.file.poke(at + 50, &[0xFF]).unwrap();
            Sqlstate::DataCorrupted
        } else {
            rig.file.fail_read_at(Some(at));
            Sqlstate::IoError
        };
        assert_class("the map phase", &rig.pool.step2_map(), class).unwrap();
        assert_stopped("the free set", &rig.pool.step2_free(), class).unwrap();
    }
}

/// A page is made during the free set's first write: the `next_lpid` the meta gets
/// is the one the LPID bitmap covers, not the one of the end (§2.2, §4.3). Mutant
/// H-NEXT-LPID-AFTER-LOOP.
#[test]
fn new_page_beside_the_free_set() {
    let mut rig = wide(4, 600, (300..340).collect(), 1).unwrap();
    rig.make(7).unwrap();
    let root = rig.until_map(|_| Ok(())).unwrap();
    let rig = Arc::new(rig);
    let (weak, begun) = (Arc::downgrade(&rig), Arc::new(Mutex::new(false)));
    rig.file.set_on_write(Some(Arc::new(move |_, _| {
        let first = !std::mem::replace(&mut *lock(&begun), true);
        if let (true, Some(rig)) = (first, weak.upgrade()) {
            drop(s3_new_page(&rig.pool, 9).map_err(said)?);
        }
        Ok(())
    })));
    let free = rig.pool.step2_free().unwrap();
    rig.file.set_on_write(None);
    assert!(
        rig.file.violations().is_empty(),
        "{:?}",
        rig.file.violations()
    );
    let now = rig.pool.lpid_stats().unwrap().next_lpid;
    assert_eq!((now, free.next_lpid), (3, 2));
    let image = s2_read_image(&rig.file, root, &rig.geom).unwrap();
    rig.exact(&image, &free).unwrap();
}

/// §9.2 item 5: a failure elsewhere stops the store after a map page's slot was
/// taken, past the allocator's last look at the mark, and before the page's
/// write: it is not made. Mutant H-MARK-FREESET-ONLY.
#[test]
fn stop_after_a_map_pages_slot() {
    for at in 1..=4 {
        let mut rig = Rig::new(min_f(3), 4, 600).unwrap();
        for m in 1..=9 {
            let x = rig.make(m).unwrap();
            rig.evict(x, false).unwrap();
        }
        s1_flip(&rig.pool).unwrap();
        rig.pool.step2_data().unwrap();
        let poison = Arc::clone(rig.pool.poison());
        let before = rig.file.writes().len();
        let count = Arc::new(Mutex::new(0));
        rig.pool.set_slot_hook(Some(Arc::new(move |_| {
            *lock(&count) += 1;
            if *lock(&count) == at {
                poison.mark(Sqlstate::IoError);
            }
        })));
        let got = rig.pool.step2_map();
        assert_eq!(
            rig.file.writes().len() - before,
            at - 1,
            "a write after the stop"
        );
        assert_stopped("step 2", &got, Sqlstate::IoError).unwrap();
    }
}

/// A free set of one slot leaf, one LPID leaf and a root, and its file.
fn small() -> Result<(Rig, ImageFreeRoot), String> {
    let mut rig = Rig::new(min_f(1), 4, 600)?;
    for m in 1..=5 {
        rig.make(m)?;
    }
    let free = rig.checkpoint(|_| Ok(()))?;
    Ok((rig, free))
}

/// The reader refuses with XX001, never a panic, every page that passes its
/// checksum and is not a free set (§3.1: "every malformed byte sequence is
/// XX001"): a leaf or the root is changed and sealed again, its parent's ref
/// with it. Mutants READER-TRUSTS-TAIL, READER-TRUSTS-RESERVED,
/// READER-TRUSTS-OWN-PAGES, READER-TRUSTS-CHILDREN, READER-TRUSTS-KIND,
/// READER-SIZES-FIRST, ZERO-COUNT-AS-INVARIANT.
#[test]
fn reader_refuses() {
    type Change = fn(&mut [u8], &ImageFreeRoot);
    let bit = |i: u64| (24 + (i / 8) as usize, 1u8 << (i % 8));
    assert_eq!(bit(256), (56, 1));
    // (what, the child changed or `None` for the root, the change)
    let cases: [(&str, Option<u64>, Change); 12] = [
        ("slot 2 free", Some(0), |p, _| p[24] |= 4),
        ("a reserved slot free", Some(0), |p, _| p[56] |= 1),
        ("a slot past slot_count free", Some(0), |p, _| {
            p[24 + 75] |= 1
        }),
        ("the last bit of the leaf", Some(0), |p, _| p[4095] |= 0x80),
        ("the root's slot free", Some(0), |p, f| {
            p[24 + (f.root.slot / 8) as usize] |= 1 << (f.root.slot % 8);
        }),
        ("LPID 0 free", Some(1), |p, _| p[24] |= 1),
        ("an LPID past next_lpid free", Some(1), |p, _| {
            p[24 + 100] |= 1
        }),
        ("a leaf of the wrong kind", Some(0), |p, _| {
            p[4] = Kind::MapLeaf as u8
        }),
        ("a leaf at another position", Some(0), |p, _| p[8] = 9),
        ("no LPID leaf", None, |p, _| p[40..56].fill(0)),
        ("a third leaf", None, |p, _| p.copy_within(24..40, 56)),
        ("a byte after the refs", None, |p, _| p[24 + 64] = 1),
    ];
    let (rig, good) = small().unwrap();
    assert_eq!((good.slot_count, good.next_lpid), (600, 6));
    read(&rig.file, &good, &rig.geom).unwrap();
    let ps = u64::from(PS);
    for (what, child, change) in cases {
        let (rig, mut free) = small().unwrap();
        let mut root = rig.file.peek(free.root.slot * ps, 4096).unwrap();
        if let Some(c) = child {
            let mut r = map::map_ref(&root, &rig.geom, c).unwrap();
            let mut leaf = rig.file.peek(r.slot * ps, 4096).unwrap();
            change(&mut leaf, &free);
            r.crc = page::seal(&mut leaf).unwrap();
            rig.file.poke(r.slot * ps, &leaf).unwrap();
            map::set_map_ref(&mut root, &rig.geom, c, r).unwrap();
        } else {
            change(&mut root, &free);
        }
        free.root.crc = page::seal(&mut root).unwrap();
        rig.file.poke(free.root.slot * ps, &root).unwrap();
        let got = read(&rig.file, &free, &rig.geom);
        assert_class(what, &got, Sqlstate::DataCorrupted).unwrap();
    }
    // Counts that no such file has, refused before a bitmap is sized by them,
    // and refs that name no page.
    let wrong: [fn(&mut ImageFreeRoot); 10] = [
        |f| f.slot_count = 0,
        |f| f.next_lpid = 0,
        |f| f.slot_count = 601,
        |f| f.slot_count = u64::MAX,
        |f| f.slot_count = 257,
        |f| f.next_lpid = u64::MAX,
        |f| f.next_lpid = 6 + 2 * BITS,
        |f| f.root = Ref::NULL,
        |f| f.root.slot = u64::MAX,
        |f| f.root.epoch += 1,
    ];
    for (i, change) in wrong.iter().enumerate() {
        let mut free = good;
        change(&mut free);
        let got = read(&rig.file, &free, &rig.geom);
        assert_class(&format!("case {i}"), &got, Sqlstate::DataCorrupted).unwrap();
    }
}

/// A file that says it is as long as a file can be.
struct Long<'a>(&'a WbFile);

impl File for Long<'_> {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        self.0.read_at(off, buf)
    }
    fn write_at(&self, off: u64, buf: &[u8]) -> Result<(), EnvError> {
        self.0.write_at(off, buf)
    }
    fn sync_data(&self) -> Result<(), EnvError> {
        self.0.sync_data()
    }
    fn sync_all(&self) -> Result<(), EnvError> {
        self.0.sync_all()
    }
    fn len(&self) -> Result<u64, EnvError> {
        Ok(u64::MAX)
    }
    fn set_len(&self, len: u64) -> Result<(), EnvError> {
        self.0.set_len(len)
    }
    fn lock_exclusive(&self) -> Result<(), EnvError> {
        self.0.lock_exclusive()
    }
    fn lock_shared(&self) -> Result<(), EnvError> {
        self.0.lock_shared()
    }
    fn unlock(&self) -> Result<(), EnvError> {
        self.0.unlock()
    }
}

/// A-7b-F3 (b): counts that the file's length allows and the root does not are
/// refused by the root, before a bitmap is allocated for them. Allocated first,
/// these would fail as 53200: 2^51 bits are more than an address space holds.
/// Mutant READER-SIZES-BEFORE-ROOT.
#[test]
fn counts_are_checked_against_the_root() {
    let (rig, good) = small().unwrap();
    let file = Long(&rig.file);
    let read =
        |slots: u64, lpids: u64| read_free_set(&file, PS, &rig.geom, good.root, slots, lpids);
    read(good.slot_count, good.next_lpid).unwrap();
    for (slots, lpids) in [
        (1 << 51, good.next_lpid),
        (1 << 51, 1 << 51),
        // One leaf more than the root has refs, at its own level.
        (good.slot_count, BITS + 1),
        (BITS + 1, good.next_lpid),
    ] {
        let got = read(slots, lpids);
        assert_class(&format!("{slots}, {lpids}"), &got, Sqlstate::DataCorrupted).unwrap();
    }
}

/// The layout's numbers (`freeset`'s module doc), by hand.
#[test]
fn shapes() {
    for (ps, bits) in [
        (4096, BITS),
        (8192, 65_344),
        (16_384, 130_880),
        (32_768, 261_952),
        (65_536, 524_096),
    ] {
        assert_eq!(leaf_bits(ps), bits);
        assert_eq!(bits % 64, 0, "a leaf holds whole words");
    }
    let geom = MapGeometry::with_fanout(4096, 4).unwrap();
    // (slot_count, next_lpid) → (A, B, level, pages)
    for (s, l, want) in [
        (600, 1, (1, 1, 1, 3)),
        (BITS, BITS, (1, 1, 1, 3)),
        (BITS + 1, BITS, (2, 1, 1, 4)),
        (2 * BITS, 2 * BITS, (2, 2, 1, 5)),
        (2 * BITS, 2 * BITS + 1, (2, 3, 2, 8)),
        (16 * BITS, BITS, (16, 1, 3, 17 + 5 + 2 + 1)),
    ] {
        let got = shape(4096, &geom, s, l).unwrap();
        assert_eq!(
            (got.slot_leaves, got.lpid_leaves, got.level, got.pages),
            want
        );
    }
    assert!(shape(4096, &geom, 0, 1).is_err() && shape(4096, &geom, 1, 0).is_err());
    assert!(shape(4096, &geom, u64::MAX, u64::MAX).is_ok());
}

/// Row I-FREE-SAFE (§4.4 "Homes in doubt"): a home that no image took is free
/// once the map is built, and one that an image took is not. In each case page
/// `x` has home `a`, of epoch 1, when the flip comes, and `a` is superseded
/// after it:
/// 0. changed again in epoch 1 and written by the data phase;
/// 1. the same, written by an eviction after the flip;
/// 2. the same, changed in epoch 2 too: image 1 takes the epoch copy;
/// 3. clean at the flip, changed in epoch 2 and evicted: image 1 takes `a`;
/// 4. the same and freed in epoch 2.
///
/// `a` is the lowest slot, so in cases 0 to 2 image 1's own free set, which
/// takes its slots next and the lowest first, has a page there.
#[test]
fn homes_no_image_took() {
    for case in 0..5 {
        let mut rig = Rig::new(min_f(3), 4, 600).unwrap();
        let x = rig.make(1).unwrap();
        rig.evict(x, false).unwrap();
        let a = rig.pool.entry_of(x).unwrap();
        assert_eq!((a.slot, a.epoch), (3, 1));
        if case < 3 {
            rig.touch(x, 2).unwrap();
        }
        let mut phase = 0;
        let free = rig
            .checkpoint(|rig| {
                phase += 1;
                match (case, phase) {
                    (1, 1) => rig.evict(x, false),
                    (2 | 3, 1) => {
                        rig.touch(x, 3)?;
                        rig.evict(x, false)
                    }
                    (4, 2) => rig.free(x),
                    _ => Ok(()),
                }
            })
            .unwrap();
        let pages = raw_free_set(&rig.file, &free, &rig.geom).unwrap().pages;
        assert_eq!(pages.contains(&a.slot), case < 3, "case {case}");
        assert!(rig.images[0].contains(&a.slot), "case {case}");
        for _ in 0..3 {
            assert_eq!(rig.orphans().unwrap(), Vec::<u64>::new(), "case {case}");
            rig.checkpoint(|_| Ok(())).unwrap();
        }
        assert_eq!(rig.orphans().unwrap(), Vec::<u64>::new(), "case {case}");
        assert!(rig.file.violations().is_empty());
    }
}

/// Row I-FREE-SAFE (§4.4 "No current home is freed under its page"): pages
/// changed again after every flip, more of them than the reserve has frames, so
/// that claims write some of the copies. After each of seven checkpoints with
/// step 6, every page's current home is in use, by that page alone, and no
/// slot is lost.
#[test]
fn hot_pages_keep_no_stale_home() {
    let mut rig = Rig::new(min_f(3), 4, 900).unwrap();
    let mut pages: Vec<(u64, u8)> = Vec::new();
    for m in 1..=14 {
        let x = rig.make(m).unwrap();
        rig.evict(x, false).unwrap();
        pages.push((x, m));
    }
    assert!(pages.len() > rig.pool.reserve_frames().len());
    rig.checkpoint(|_| Ok(())).unwrap();
    for round in 0..7u8 {
        for (x, m) in &mut pages {
            *m += 14;
            rig.touch(*x, *m).unwrap();
        }
        let mut phase = 0;
        rig.checkpoint(|rig| {
            phase += 1;
            for &(x, m) in &pages {
                if phase == 1 {
                    rig.touch(x, m)?;
                } else if phase == 3 && round >= 2 && x % 5 == u64::from(round) % 5 {
                    rig.evict(x, false)?;
                }
            }
            Ok(())
        })
        .unwrap();
        let mut homes = BTreeSet::new();
        for &(x, _) in &pages {
            let home = rig.pool.entry_of(x).unwrap().slot;
            let is = rig.pool.slot_use(home).unwrap();
            assert_eq!(is, SlotUse::Used, "round {round}: page {x}'s home {home}");
            assert!(homes.insert(home), "round {round}: two pages at {home}");
        }
        assert_eq!(rig.orphans().unwrap(), Vec::<u64>::new(), "round {round}");
        rig.end(&pages).unwrap();
    }
}

/// §13 step 2, the current homes: page `x`, whose epoch copy the data phase
/// wrote for image 2, is then left in its frame, evicted, or freed, before the
/// map is built. Its entry becomes image 2's slot only in the first case; else
/// it stays the newer home, or null.
#[test]
fn current_home_kept() {
    for case in 0..3 {
        let mut rig = Rig::new(min_f(3), 4, 600).unwrap();
        let x = rig.make(1).unwrap();
        rig.checkpoint(|_| Ok(())).unwrap();
        let old = rig.pool.entry_of(x).unwrap();
        rig.touch(x, 2).unwrap();
        let mut phase = 0;
        let mut newer = old;
        rig.checkpoint(|rig| {
            phase += 1;
            match (case, phase) {
                (_, 1) => rig.touch(x, 3)?,
                (1, 2) => rig.evict(x, false)?,
                (2, 2) => rig.free(x)?,
                _ => {}
            }
            if phase == 2 {
                newer = rig.pool.entry_of(x).map_err(said)?;
            }
            Ok(())
        })
        .unwrap();
        let home = rig.pool.entry_of(x).unwrap();
        if case == 0 {
            assert_eq!(newer, old);
            assert!(home.slot != old.slot && home.epoch == 2, "{home:?}");
            assert!(rig.images[0].contains(&home.slot));
        } else {
            assert_eq!(home, newer, "case {case}");
            assert!(newer != old && newer.is_null() == (case == 2));
        }
        for _ in 0..3 {
            assert_eq!(rig.orphans().unwrap(), Vec::<u64>::new(), "case {case}");
            rig.checkpoint(|_| Ok(())).unwrap();
        }
        if case < 2 {
            rig.end(&[(x, 3)]).unwrap();
        }
    }
}

/// Row I-IMAGE-LIST (§5.7; from A-7b's gate): 40 MapLeafs, all written and out
/// of the pool, and a pool of 18 frames. While image 1 is pending, a page of
/// each is changed and evicted with its MapLeaf. Nothing was dirty at the flip,
/// so the list stays empty; image 1 is exact, and the kept homes are free once
/// it is built. Mutants COPY-CLEAN-MAPLEAF, KEPT-HOME-FREED, KEPT-HOME-UNREAD,
/// KEPT-HOME-LOST, KEPT-NOT-CLEARED.
#[test]
fn clean_mapleafs_past_f() {
    let frames = min_f(1);
    let mut rig = Rig::new(frames, 4, 2000).unwrap();
    for m in 0..160u8 {
        let x = rig.make(m).unwrap();
        rig.evict(x, false).unwrap();
    }
    for i in 0..=40 {
        evict_if_resident(&rig.pool, PageKey::MapLeaf(i)).unwrap();
    }
    for round in 0..3u8 {
        let mut phase = 0;
        rig.checkpoint(|rig| {
            phase += 1;
            for i in 0..40u64 {
                if phase == 1 {
                    let x = 4 * i + 1 + u64::from(round);
                    rig.touch(x, 200 + round)?;
                    rig.evict(x, true)?;
                }
            }
            let records = rig.pool.image_list_info().map_err(said)?.records;
            if round == 0 && records != 0 || records > frames {
                return Err(format!("{records} records in round {round}, phase {phase}"));
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(rig.orphans().unwrap(), Vec::<u64>::new(), "round {round}");
    }
    let last: Vec<(u64, u8)> = (0..40).map(|i| (4 * i + 3, 202)).collect();
    rig.end(&last).unwrap();
}

/// §4.4 "Kept homes", one MapLeaf, whose home `h` is of epoch 1 at the flip:
/// 0. its next home comes before the map phase: `h` is kept and read;
/// 1. two homes come: the second moves nothing, since the first is of epoch 2;
/// 2. it is changed and stays in its frame: `h` is still its current home;
/// 3. its next home comes after the map phase: nobody needs `h`;
/// 4. it was dirty at the flip: its record holds the content, not `h`;
/// 5. it was dirty at the flip, and its epoch copy is not yet written when its
///    next home comes: `h` is kept, but the copy is newer and is what the map
///    phase takes.
///
/// Slot `h` is in use while image 1 may need it, and free afterwards.
/// Mutants KEEPS-LISTED, KEPT-HOME-FREED, KEPT-UNDER-NEWER (case 5, preferred
/// to the copy).
#[test]
fn kept_home_places() {
    for case in 0..6 {
        let mut rig = Rig::new(min_f(3), 4, 600).unwrap();
        // Two more pages, whose homes take the slots that are free below.
        let x = rig.make(1).unwrap();
        let y = rig.make(2).unwrap();
        rig.evict(x, false).unwrap();
        rig.evict(y, true).unwrap();
        let h = rig.pool.latch_leaf_parent(0).unwrap().leaf_ref();
        assert_eq!(h.epoch, 1);
        if case >= 4 {
            rig.touch(y, 3).unwrap();
            rig.evict(y, false).unwrap();
        }
        let mut phase = 0;
        rig.checkpoint(|rig| {
            phase += 1;
            let used = rig.pool.slot_use(h.slot).map_err(said)?;
            match (case, phase) {
                (0 | 1 | 5, 1) | (3, 3) => {
                    rig.touch(x, 5)?;
                    rig.evict(x, true)?;
                    if case == 1 {
                        rig.touch(x, 6)?;
                        rig.evict(x, true)?;
                    }
                }
                (2, 1) => rig.touch(x, 5)?,
                (4, 1) => rig.evict(y, true)?,
                _ => {}
            }
            let after = rig.pool.slot_use(h.slot).map_err(said)?;
            // Once the map phase has freed it, its next page may take it.
            let want = match (case, phase) {
                (0 | 1 | 3 | 5, 1 | 2) | (2, _) => Some(SlotUse::Used),
                (3, 3) | (4, 1 | 2) => Some(SlotUse::Free),
                _ => None,
            };
            if want.is_some_and(|want| after != want) {
                return Err(format!(
                    "case {case}, phase {phase}: slot {} was {used:?} and is {after:?}",
                    h.slot
                ));
            }
            Ok(())
        })
        .unwrap();
        for _ in 0..3 {
            assert_eq!(rig.orphans().unwrap(), Vec::<u64>::new(), "case {case}");
            rig.checkpoint(|_| Ok(())).unwrap();
        }
        let m = [5, 6, 5, 5, 1, 5][case];
        rig.end(&[(x, m), (y, if case >= 4 { 3 } else { 2 })])
            .unwrap();
    }
}

/// §4.4 "Kept homes": the map phase has taken the MapLeaf and set its image ref,
/// and writes the MapInner with the list still open, when a write replaces the
/// home the MapLeaf had at the flip. Nobody needs it: it is free at once. Kept,
/// it would hold the place that the next image's kept home takes, and its slot
/// would be lost. Mutant KEEPS-AFTER-TAKE.
#[test]
fn home_replaced_after_take() {
    let (file, pool) = wb_pool::<StdPrimitives>(min_f(3), 4, 600, 1, H_MIN_TEST).unwrap();
    let pool = Arc::new(pool);
    let (x, p) = s3_new_page(&pool, 1).unwrap();
    drop(p);
    let evict = move |pool: &Pool<WbFile, StdPrimitives>| -> Result<(), StoreError> {
        evict_if_resident(pool, PageKey::Lpid(x))?;
        evict_if_resident(pool, PageKey::MapLeaf(0))?;
        Ok(())
    };
    evict(&pool).unwrap();
    let h = pool.latch_leaf_parent(0).unwrap().leaf_ref();
    s1_flip(&pool).unwrap();
    pool.step2_data().unwrap();
    first_touch(&pool, PageKey::Lpid(x), 2).unwrap();
    // The map phase's writes: MapLeaf 0, then the MapInner.
    let (weak, writes) = (Arc::downgrade(&pool), Arc::new(Mutex::new(0)));
    file.set_on_write(Some(Arc::new(move |_, _| {
        *lock(&writes) += 1;
        let second = *lock(&writes) == 2;
        if let (true, Some(pool)) = (second, weak.upgrade()) {
            evict(&pool).map_err(said)?;
        }
        Ok(())
    })));
    let root = pool.step2_map().unwrap();
    file.set_on_write(None);
    assert!(file.violations().is_empty(), "{:?}", file.violations());
    let now = pool.latch_leaf_parent(0).unwrap().leaf_ref();
    assert_eq!((h.epoch, now.epoch), (1, 2));
    assert_eq!(pool.slot_use(h.slot).unwrap(), SlotUse::Free);
    let geom = MapGeometry::with_fanout(PS as usize, 4).unwrap();
    let image = s2_read_image(&file, root, &geom).unwrap();
    assert_eq!(image.markers.get(&x), Some(&1));
}

/// §13 step 2 "Sizing": the file grows while the free set's pages are written,
/// after its size was settled. Six slots are free: a page's, its MapLeaf's, the
/// MapInner's and the three FreeSet pages'. An eviction in the first FreeSet
/// page's write finds none and grows the file. The answer keeps the count that
/// the bitmap covers. Mutant COUNT-READ-AFTER-LOOP.
#[test]
fn free_set_writes_beside_growth() {
    let mut rig = wide(4, 600, (300..306).collect(), 1).unwrap();
    let x = rig.make(7).unwrap();
    let root = rig.until_map(|_| Ok(())).unwrap();
    rig.touch(x, 8).unwrap();
    let rig = Arc::new(rig);
    let (weak, begun) = (Arc::downgrade(&rig), Arc::new(Mutex::new(false)));
    rig.file.set_on_write(Some(Arc::new(move |_, _| {
        let first = !std::mem::replace(&mut *lock(&begun), true);
        if let (true, Some(rig)) = (first, weak.upgrade()) {
            evict_if_resident(&rig.pool, PageKey::Lpid(x)).map_err(said)?;
        }
        Ok(())
    })));
    let free = rig.pool.step2_free().unwrap();
    rig.file.set_on_write(None);
    assert!(
        rig.file.violations().is_empty(),
        "{:?}",
        rig.file.violations()
    );
    let grown = rig.pool.slot_stats().unwrap().slot_count;
    assert_eq!((grown, free.slot_count), (856, 600));
    let image = s2_read_image(&rig.file, root, &rig.geom).unwrap();
    rig.exact(&image, &free).unwrap();
}

/// §9.2 item 5: the store is stopped during one of step 2's image writes, by a
/// failure elsewhere, and no further one is made: in the map phase and in the
/// free set, at each write. Mutant WRITE-NO-MARK-CHECK
/// (PRE-WRITE-CHECK-MISSING on this path).
#[test]
fn stop_between_image_writes() {
    for at in 1.. {
        let mut rig = Rig::new(min_f(3), 4, 600).unwrap();
        for m in 1..=9 {
            let x = rig.make(m).unwrap();
            rig.evict(x, false).unwrap();
        }
        s1_flip(&rig.pool).unwrap();
        rig.pool.step2_data().unwrap();
        let poison = Arc::clone(rig.pool.poison());
        let before = rig.file.writes().len();
        let count = Arc::new(Mutex::new(0));
        let seen = Arc::clone(&count);
        rig.file.set_on_write(Some(Arc::new(move |_, _| {
            *lock(&seen) += 1;
            if *lock(&seen) == at {
                poison.mark(Sqlstate::IoError);
            }
            Ok(())
        })));
        let got = rig.pool.step2_map().and_then(|_| rig.pool.step2_free());
        let made = rig.file.writes().len() - before;
        if let Ok(free) = got {
            // Three MapLeafs, the MapInner, and three FreeSet pages: no write
            // follows the last one, and step 4 checks before its own.
            assert_eq!((free.image, made, at), (1, 7, 7));
            return;
        }
        assert_eq!(made, at, "a write after the stop");
        assert_stopped("step 2", &got, Sqlstate::IoError).unwrap();
    }
}

/// §4.4 "Homes in doubt", in a part of the file that did not exist at the
/// start: page `x`'s home is the file's last slot, after a growth. It is
/// superseded after the flip, no image took it, and the settling frees it.
/// Mutants DOUBT-NO-GROW, SETTLE-SKIPS-LAST.
#[test]
fn doubt_in_the_grown_file() {
    let mut rig = wide(64, 600, Vec::new(), 1).unwrap();
    let mut others = Vec::new();
    let (x, last) = loop {
        let x = rig.make(1).unwrap();
        rig.evict(x, false).unwrap();
        let home = rig.pool.entry_of(x).unwrap().slot;
        if home + 1 == rig.pool.slot_stats().unwrap().slot_count {
            break (x, home);
        }
        others.push(x);
        assert!(others.len() < 1000, "no page came to the last slot");
    };
    assert!(last >= 600);
    // Free slots below, so that the checkpoint need not grow the file.
    for y in others.drain(..40) {
        rig.free(y).unwrap();
    }
    rig.touch(x, 2).unwrap();
    let free = rig.checkpoint(|_| Ok(())).unwrap();
    assert_eq!(free.slot_count, last + 1);
    assert_eq!(rig.pool.slot_use(last).unwrap(), SlotUse::Free);
    rig.end(&[(x, 2)]).unwrap();
}
