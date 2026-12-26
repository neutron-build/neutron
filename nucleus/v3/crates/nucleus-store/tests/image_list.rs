//! The image-record list's bound (card A-7b-F1; S-STORE §5.6 "When it copies",
//! §5.7, §13 step 2; row I-IMAGE-LIST): only a page that was dirty at the flip
//! gets a record, one, so the list never holds more than `F`, however many
//! MapLeafs pass through the pool while a checkpoint is pending. A MapLeaf that
//! was clean at the flip is changed with no epoch copy, and the home it had is
//! kept for the map phase (§4.4 "Kept homes").
//!
//! - `writers_past_f`: the store's own insert, over a tree with more MapLeafs
//!   than the pool has frames, at the smallest pool. Mutants
//!   COPY-CLEAN-MAPLEAF, KEPT-HOME-FREED.
//! - `kept_home_race`, under A-4c0's interleaving harness: two writers that
//!   change and evict pages and their MapLeafs beside step 2 and a second flip.
//!   No thread is paused. Mutants KEPT-HOME-FREED,
//!   KEPT-HOME-UNREAD, KEPT-HOME-LOST, KEPT-NOT-CLEARED.

mod btree_support;
mod btree_wb_support;
use nucleus_store_testkit as harness;
mod wb_support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use btree_support::{ek, live};
use btree_wb_support::{
    Cells, cells_in, evict_everything, geometry, s2_tree_pages, store_at_floor,
};
use harness::{Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::buf::{Hold, HookPoint, PageKey, Pool, SlotUse};
use nucleus_store::map;
use nucleus_store::sync::{Primitives, StdPrimitives};
use wb_support::ckpt::{EpochOracle, looks_bounded, s2_check, s2_read_image};
use wb_support::drive::{evict_if_resident, s1_flip, s3_new_page};
use wb_support::file::WbFile;
use wb_support::{H_MIN_TEST, MARK, min_f, pin, pin_read, said, wb_pool};

/// The map's fanout: a MapLeaf for every two LPIDs.
const FANOUT: u64 = 2;

/// Entries by key.
type Entries = BTreeMap<Vec<u8>, Vec<u8>>;

/// Row I-IMAGE-LIST through the store's write path. A tree of 900 entries of
/// 640 bytes, so more than 34 MapLeafs, in a pool of 26 frames, 3 of them the
/// reserve's; everything is written before the flip, so nothing is dirty at it.
/// Then, with the checkpoint pending, every entry gets a new version by
/// [`BTree::insert`], whose frames come from the pool's own evictions. The
/// list stays within the pages dirty at the flip, here none; image 1 is the
/// tree at the flip, entry for entry; and the store runs two more checkpoints.
#[test]
fn writers_past_f() {
    const FRAMES: u32 = 26;
    const ENTRIES: u64 = 900;
    let (file, pool) = store_at_floor::<StdPrimitives>(FRAMES, FANOUT, 1, 3).unwrap();
    let tree = BTree::create(&pool).unwrap();
    let value = |u: u64, ts: u64| live(&vec![(u % 250) as u8 + ts as u8; 640]).unwrap();
    let mut now = Entries::new();
    for u in 0..ENTRIES {
        tree.insert(&ek(u, 1), &value(u, 1), 0).unwrap();
        now.insert(ek(u, 1), value(u, 1));
    }
    evict_everything(&pool).unwrap();
    let leaves = pool.lpid_stats().unwrap().next_lpid / FANOUT;
    assert!(
        leaves > u64::from(FRAMES) + 8,
        "{leaves} MapLeafs are too few"
    );

    for image in 1..=3u32 {
        s1_flip(&pool).unwrap();
        let at_flip = now.clone();
        let ts = u64::from(image) + 1;
        let mut most = 0;
        for u in 0..ENTRIES {
            tree.insert(&ek(u, ts), &value(u, ts), 0)
                .unwrap_or_else(|e| panic!("image {image}, the insert of entry {u}: {e:?}"));
            now.insert(ek(u, ts), value(u, ts));
            most = most.max(pool.image_list_info().unwrap().records);
        }
        assert!(
            image > 1 || most == 0,
            "{most} records, none dirty at the flip"
        );
        assert!(most <= FRAMES, "{most} records");
        pool.step2_data().unwrap();
        pool.set_hook(Some(looks_bounded()));
        let root = pool.step2_map().unwrap();
        pool.set_hook(None);
        pool.step2_free().unwrap();
        let mut read = Entries::new();
        for bytes in s2_tree_pages(&file, root, &geometry(FANOUT).unwrap())
            .unwrap()
            .values()
        {
            if let Cells::Leaf(cells) = cells_in(bytes).unwrap() {
                read.extend(cells);
            }
        }
        assert!(read == at_flip, "image {image} is not the tree at its flip");
    }
    for (k, v) in &now {
        assert_eq!(tree.get(k).unwrap().as_ref(), Some(v));
    }
    tree.check().unwrap();
}

/// Change page `x` as the store does: a gated operation, its MapLeaf pinned,
/// through [`Pool::write_guard`].
fn change<P: Primitives>(pool: &Pool<WbFile, P>, x: u64, m: u8) -> Result<(), StoreError> {
    let g = pool.gate_shared()?;
    let leaf = pin(pool, PageKey::MapLeaf(x / FANOUT), &Hold::gated(&g))?;
    let page = pin(pool, PageKey::Lpid(x), &Hold::gated(&g))?;
    let mut guard = page.latch_exclusive()?;
    pool.write_guard(&mut guard, g.epoch())?;
    guard[MARK] = m;
    drop(guard);
    drop(page);
    drop(leaf);
    Ok(())
}

/// Every slot in use is a current home's or the image's, and no current home is
/// free.
fn no_slot_lost<P: Primitives>(
    pool: &Pool<WbFile, P>,
    named: &BTreeSet<u64>,
) -> Result<(), String> {
    let geom = geometry(FANOUT).map_err(said)?;
    let mut held = named.clone();
    for i in 0..pool.lpid_stats().map_err(said)?.next_lpid.div_ceil(FANOUT) {
        let mut refs = vec![pool.latch_leaf_parent(i).map_err(said)?.leaf_ref()];
        let p = pin(pool, PageKey::MapLeaf(i), &Hold::nothing()).map_err(said)?;
        let g = p.latch_shared().map_err(said)?;
        for c in 0..FANOUT {
            refs.push(map::map_ref(&g, &geom, c).map_err(said)?);
        }
        for r in refs.iter().filter(|r| !r.is_null()) {
            if pool.slot_use(r.slot).map_err(said)? != SlotUse::Used {
                return Err(format!("MapLeaf {i}: the current home {r:?} is not in use"));
            }
            held.insert(r.slot);
        }
    }
    for s in 3..pool.slot_stats().map_err(said)?.slot_count {
        if pool.slot_use(s).map_err(said)? == SlotUse::Used && !held.contains(&s) {
            return Err(format!("slot {s} is in use, and nothing names it"));
        }
    }
    Ok(())
}

/// The scenario of [`kept_home_race`]: pages 1 to 7 under MapLeafs 0 to 3, all
/// written. Page 7 is changed again before the flip, so that MapLeaf 3 is dirty
/// at it. Then step 2 runs beside two writers: one changes page 1 twice and
/// evicts it and MapLeaf 0 after each change, the other does so once for pages
/// 2 and 7. `seen` counts the executions in which MapLeaf 0 lost its home
/// before the map phase read it, and those in which it did not.
fn scenario<H: Harness>(seen: &[AtomicU32; 2]) -> Result<(), String> {
    let (file, pool) = wb_pool::<H>(min_f(3), FANOUT, 600, 1, H_MIN_TEST)?;
    let pool = Arc::new(pool);
    let mut oracle = EpochOracle::new();
    for x in 1..=7u64 {
        let (y, p) = s3_new_page(&pool, x as u8).map_err(said)?;
        drop(p);
        if y != x {
            return Err(format!("page {x} has another LPID"));
        }
        oracle.wrote(x, x as u8);
    }
    for x in 1..=7 {
        evict_if_resident(&pool, PageKey::Lpid(x)).map_err(said)?;
    }
    for i in 0..4 {
        evict_if_resident(&pool, PageKey::MapLeaf(i)).map_err(said)?;
    }
    change(&pool, 7, 0x17).map_err(said)?;
    oracle.wrote(7, 0x17);
    evict_if_resident(&pool, PageKey::Lpid(7)).map_err(said)?;
    s1_flip(&pool).map_err(said)?;
    oracle.flip();
    let moved = Arc::new(AtomicU32::new(0));
    pool.set_hook(Some(Arc::new({
        let moved = Arc::clone(&moved);
        // MapLeaf 0's home is replaced, and the map phase has taken nothing: 1;
        // it has begun to read: 2.
        move |point, key, _| match (point, key) {
            (HookPoint::EvictOldHome, PageKey::MapLeaf(0)) => {
                let _ = moved.compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst);
            }
            (HookPoint::MapSourceFrame, PageKey::MapLeaf(0)) => {
                let _ = moved.compare_exchange(0, 2, Ordering::SeqCst, Ordering::SeqCst);
            }
            _ => {}
        }
    })));
    let ckpt = H::spawn({
        let pool = Arc::clone(&pool);
        move || -> Result<_, StoreError> {
            pool.step2_data()?;
            let root = pool.step2_map()?;
            pool.step2_free()?;
            Ok(root)
        }
    });
    let round = |x: u64, m: u8| {
        let pool = Arc::clone(&pool);
        move || -> Result<(), StoreError> {
            change(&pool, x, m)?;
            evict_if_resident(&pool, PageKey::Lpid(x))?;
            evict_if_resident(&pool, PageKey::MapLeaf(x / FANOUT))?;
            Ok(())
        }
    };
    let (a1, a2) = (round(1, 0x21), round(1, 0x31));
    let (b1, b2) = (round(2, 0x22), round(7, 0x27));
    let a = H::spawn(move || a1().and_then(|()| a2()));
    let b = H::spawn(move || b1().and_then(|()| b2()));
    let (ckpt, a, b) = (H::join(ckpt), H::join(a), H::join(b));
    let root = ckpt?.map_err(|e| format!("the checkpointer: {e:?}"))?;
    a?.map_err(|e| format!("writer A: {e:?}"))?;
    b?.map_err(|e| format!("writer B: {e:?}"))?;
    pool.set_hook(None);
    if moved.load(Ordering::SeqCst) == 1 {
        seen[1].fetch_add(1, Ordering::SeqCst);
    } else {
        seen[0].fetch_add(1, Ordering::SeqCst);
    }
    let geom = geometry(FANOUT).map_err(said)?;
    let image = s2_read_image(&file, root, &geom)?;
    s2_check(&image, root, &oracle, 1, &pool, root.level)?;
    // A second image, of the pages as they are now; the first is not released.
    let markers = [
        (1, 0x31),
        (2, 0x22),
        (3, 3),
        (4, 4),
        (5, 5),
        (6, 6),
        (7, 0x27),
    ];
    for (x, m) in markers {
        oracle.wrote(x, m);
    }
    s1_flip(&pool).map_err(said)?;
    oracle.flip();
    pool.step2_data().map_err(said)?;
    let root = pool.step2_map().map_err(said)?;
    let second = s2_read_image(&file, root, &geom)?;
    s2_check(&second, root, &oracle, 2, &pool, root.level)?;
    let free = pool.step2_free().map_err(said)?;
    for (x, m) in markers {
        let got = pin_read(&pool, PageKey::Lpid(x)).map_err(said)?;
        if got != m {
            return Err(format!("page {x} reads {got:#x}, not {m:#x}"));
        }
    }
    // Image 1's FreeSet pages and image 2's are the only others in use.
    let mut named: BTreeSet<u64> = image.slots.union(&second.slots).copied().collect();
    for s in 3..free.slot_count {
        if pool.image_slot(s).map_err(said)? != Some(nucleus_store::buf::ImageSlot::Unnamed) {
            named.insert(s);
        }
    }
    no_slot_lost(&pool, &named)
}

/// Row I-IMAGE-LIST beside the map phase: the kept home is read or, once the
/// map phase has taken the MapLeaf, freed by the writer; never both, never
/// neither. In some executions the home is replaced before the map phase comes
/// to the MapLeaf, and in some after.
#[test]
fn kept_home_race() {
    let bounds = Bounds {
        explore: Explore::Pct {
            seed: 0xA7BF_0001,
            depth: FLOOR_PCT_DEPTH,
            executions: FLOOR_EXECUTIONS,
        },
        max_steps: 100_000,
    };
    let seen: Arc<[AtomicU32; 2]> = Arc::default();
    let counts = Arc::clone(&seen);
    if let Err(failure) = check(bounds, move || scenario::<Shuttle>(&counts)) {
        panic!("{failure}");
    }
    let [late, before] = [0, 1].map(|n: usize| seen[n].load(Ordering::SeqCst));
    println!("MapLeaf 0's home replaced before the map phase came: {before}; else: {late}");
    assert!(before > 0 && late > 0, "{before} and {late}");
}
