//! Card A-7a's tests of `write_guard` at the tree's mutation site (Work 2;
//! S-STORE §5.6 "When it copies", "After the call"; §4.1 "Writes are
//! copy-on-write"; R-1-memory §4.3): `btree::mutate`'s call, through
//! `HeldPage::write_guard`, on a page a tree reaches. PLAN row A-3c's
//! departure ("A-3c's own map-page writes after a flip first meet the real
//! `write_guard` here"), on the tree's own page.
//!
//! The store is `btree_wb_support::store_at_floor(34, FANOUT, 1, 3)`: a
//! `WbFile` pool, fanout 4, `PS` 4096, one caller, so the reserve holds 3
//! frames, which each test asserts. Everything runs on the platform's
//! backend, single-threaded, with no hook, no timed wait and no environment:
//! every bound is a count. The flip is S1's (`s1_flip`), the checkpoint S3's
//! (`s1_checkpoint`), and the image is read back through the file and A-2's
//! codecs (`s2_tree_pages`), never the pool.
//!
//! Mutants: COPY-SKIPPED and WRITE-GUARD-SKIP-TREE
//! (`insert_after_flip_copies_the_leaf`), COPY-ALWAYS
//! (`insert_into_a_clean_leaf_after_a_flip_copies_nothing`).

mod btree_support;
mod btree_wb_support;
mod wb_support;

use std::collections::BTreeMap;
use std::sync::Arc;

use btree_support::{FANOUT, ek, live};
use btree_wb_support::{
    Cells, cells_in, evict_everything, geometry, leak_check, pin, s2_tree_pages, store_at_floor,
};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Inserted};
use nucleus_store::buf::{Hold, ImageKey, PageKey, Pool, ReserveInfo, ReserveSlotInfo};
use nucleus_store::sync::StdPrimitives;
use wb_support::WbFile;
use wb_support::ckpt::s1_checkpoint;
use wb_support::drive::s1_flip;

/// The store of both tests (card A-7a, Work 2): 34 frames at the height
/// floor 3 for one caller, fanout 4, on `WbFile`; its reserve, the last
/// `R_EPOCH` frames, is 3 frames at rest, which is asserted.
fn store() -> Result<(Arc<WbFile>, Pool<WbFile, StdPrimitives>), StoreError> {
    let (file, pool) = store_at_floor::<StdPrimitives>(34, FANOUT, 1, 3)?;
    assert_eq!(
        pool.reserve_frames(),
        31..34,
        "the reserve is the last 3 of the 34 frames"
    );
    assert_eq!(
        pool.reserve_info()?,
        ReserveInfo {
            frames: 3,
            free: 3,
            copies: 0,
            taken: 0,
            detached: 0,
        },
        "the reserve at rest"
    );
    Ok((file, pool))
}

/// `live([u])` (§7.3): the value of `ek(u, 5)` in both tests.
fn value(u: u8) -> Result<Vec<u8>, StoreError> {
    live(&[u])
}

/// The tree of both tests (card A-7a, Work 2): created in epoch 1, with
/// three entries `ek(1..=3, 5)` whose values are `value(u)`, its root a
/// leaf. The tree and its root's LPID.
fn tree(
    pool: &Pool<WbFile, StdPrimitives>,
) -> Result<(BTree<'_, WbFile, StdPrimitives>, u64), StoreError> {
    let tree = BTree::create(pool)?;
    for u in 1..=3u8 {
        if !matches!(
            tree.insert(&ek(u64::from(u), 5), &value(u)?, 0),
            Ok(Inserted::New)
        ) {
            return Err(StoreError::Invalid(format!(
                "the insert of ek({u}, 5) did not answer New"
            )));
        }
    }
    let root = tree.root();
    Ok((tree, root))
}

/// An insert after a flip copies the dirty leaf it mutates (card A-7a,
/// Work 2; S-STORE §5.6 "When it copies": "It copies only if the frame's
/// content epoch `< e`, **and** that content is not yet at a slot the image
/// map references (the page is dirty with respect to image `k`)"; §15
/// I-CKPT-AT-T: "both copies reach the image"): a tree whose root is a
/// dirty leaf at content epoch 1; S1's flip makes `e` = 2; an insert that
/// fits. `mutate`'s call makes the root's epoch copy from a free reserve
/// frame, by a draw that evicts nothing, then marks the root at `e`. The
/// checkpoint's image 1 holds the three first entries, read back through the
/// file, while the tree answers the fourth in epoch 2. Mutants COPY-SKIPPED,
/// WRITE-GUARD-SKIP-TREE (the call replaced by `mark_dirty`), WG-NO-MARK
/// (the root at `e`), WG-COPY-KEY-WRONG, WG-COPY-EPOCH-WRONG (the copy's
/// slot).
#[test]
fn insert_after_flip_copies_the_leaf() {
    let (file, pool) = store().unwrap();
    let (tree, root) = tree(&pool).unwrap();
    let value = |u: u8| value(u).unwrap();
    {
        let p = pin(&pool, PageKey::Lpid(root), &Hold::nothing()).unwrap();
        let g = p.latch_shared().unwrap();
        assert!(g.is_dirty(), "the root is dirty since its creation");
        assert_eq!(g.content_epoch(), 1);
    }
    assert_eq!(s1_flip(&pool).unwrap(), 2, "S1's flip");
    assert!(
        matches!(tree.insert(&ek(4, 5), &value(4), 0), Ok(Inserted::New)),
        "an insert that fits"
    );
    // The copy: installed under the root's LPID, at the epoch it preserves,
    // from a free reserve frame.
    let i = pool
        .reserve_find(ImageKey::Lpid(root))
        .unwrap()
        .expect("the root's epoch copy in the reserve");
    assert_eq!(
        pool.reserve_slot(i).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(root),
            content_epoch: 1,
            seq: 0,
        },
        "the copy the tree's mutation made"
    );
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: 3,
            free: 2,
            copies: 1,
            taken: 0,
            detached: 0,
        },
        "one copy, drawn from a free frame: nothing was claimed"
    );
    {
        let p = pin(&pool, PageKey::Lpid(root), &Hold::nothing()).unwrap();
        let g = p.latch_shared().unwrap();
        assert!(g.is_dirty(), "the root is dirty");
        assert_eq!(g.content_epoch(), 2, "the root was marked at e");
    }
    assert_eq!(
        pool.stats().unwrap().resident,
        2,
        "no eviction: the copy came from a free reserve frame"
    );
    tree.check().unwrap();
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
    // The checkpoint, and image 1 through the file: the leaf's content at
    // the flip, the three first entries; the tree answers the fourth.
    let image = s1_checkpoint(&pool).unwrap();
    let pages: BTreeMap<u64, Vec<u8>> =
        s2_tree_pages(&file, image, &geometry(FANOUT).unwrap()).unwrap();
    assert_eq!(pages.keys().copied().collect::<Vec<_>>(), vec![root]);
    let cells = pages
        .get(&root)
        .map(|bytes| cells_in(bytes))
        .expect("image 1 maps the root")
        .unwrap();
    assert_eq!(
        cells,
        Cells::Leaf(vec![
            (ek(1, 5), value(1)),
            (ek(2, 5), value(2)),
            (ek(3, 5), value(3)),
        ]),
        "image 1's root holds the three entries of epoch 1"
    );
    assert_eq!(
        tree.get(&ek(4, 5)).unwrap(),
        Some(value(4)),
        "the fourth entry, in epoch 2"
    );
    for u in 1..=3u8 {
        assert_eq!(
            tree.get(&ek(u64::from(u), 5)).unwrap(),
            Some(value(u)),
            "ek({u}, 5) through the tree"
        );
    }
    leak_check(&pool, &[root]).unwrap();
}

/// An insert into a clean leaf after a flip copies nothing (card A-7a,
/// Work 2; §5.6 "When it copies": "It copies only if the frame's content
/// epoch `< e`, **and** that content is not yet at a slot the image map
/// references", the **and**): everything evicted before the flip, so the
/// root is clean at content epoch 1 and its content is at its home, a slot
/// the image map references. After the flip an insert that fits copies
/// nothing and marks the root at `e`. Mutant COPY-ALWAYS (the dirtiness
/// test dropped).
#[test]
fn insert_into_a_clean_leaf_after_a_flip_copies_nothing() {
    let (_file, pool) = store().unwrap();
    let (tree, root) = tree(&pool).unwrap();
    let value = |u: u8| value(u).unwrap();
    evict_everything(&pool).unwrap();
    assert_eq!(
        pool.stats().unwrap().resident,
        0,
        "everything was evicted before the flip"
    );
    assert_eq!(
        pool.reserve_info().unwrap().copies,
        0,
        "the evictions before the flip, at content epoch e, copied nothing"
    );
    {
        let p = pin(&pool, PageKey::Lpid(root), &Hold::nothing()).unwrap();
        let g = p.latch_shared().unwrap();
        assert!(!g.is_dirty(), "the root is clean after its eviction");
        assert_eq!(g.content_epoch(), 1);
    }
    assert_eq!(s1_flip(&pool).unwrap(), 2, "S1's flip");
    assert!(
        matches!(tree.insert(&ek(4, 5), &value(4), 0), Ok(Inserted::New)),
        "an insert that fits"
    );
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: 3,
            free: 3,
            copies: 0,
            taken: 0,
            detached: 0,
        },
        "a clean LPID page's content is at its home: no copy"
    );
    assert_eq!(
        pool.reserve_find(ImageKey::Lpid(root)).unwrap(),
        None,
        "the root has no epoch copy"
    );
    {
        let p = pin(&pool, PageKey::Lpid(root), &Hold::nothing()).unwrap();
        let g = p.latch_shared().unwrap();
        assert!(g.is_dirty(), "the root is dirty");
        assert_eq!(g.content_epoch(), 2, "the root was marked at e");
    }
    tree.check().unwrap();
    assert_eq!(
        tree.get(&ek(4, 5)).unwrap(),
        Some(value(4)),
        "the fourth entry"
    );
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
}
