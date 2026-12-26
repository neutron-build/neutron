//! Card A-4b-C-F1's tests (verdicts A-4b-C and A-4b-C-B, "Follow-ups"): the
//! epoch copy where a page's first change after a flip is of a kind no other
//! test makes it (S-STORE §5.6 "`write_guard(frame)` is the only way to mutate
//! a page"; §13: "Pages created or mutated only after the flip are not part of
//! the image"). A copy that is skipped, or made after the page has changed,
//! loses that page's content from image `k`: the data-loss class.
//!
//! The store is `btree_wb_support::store_at_floor(70, FANOUT, 1, 4)`: a
//! `WbFile` pool, `PS` 4096, fanout 4, one caller, and more frames than any
//! tree here needs, so nothing is evicted before the flip. `U` is 4052 and the
//! pack budget 3444 (§6.5); a leaf cell costs `10 + klen + vlen`, an inner cell
//! `14 + seplen`. Everything runs on one thread, with no timed wait and no
//! environment: every bound is a count. The image is read back through the
//! file and A-2's codecs (`s2_tree_pages`), never the pool, and is compared by
//! bytes past the header's 4-byte `crc`.
//!
//! Mutants: REDIST-L-INNER-NC, REDIST-R-INNER-NC, REDIST-P-INNER-NC and their
//! copy-after forms (`inner_redistribute_after_flip_copies_every_page`);
//! COLLAPSE-LEAF-NC, COLLAPSE-LEAF-CA
//! (`collapse_onto_a_leaf_after_flip_copies_the_root`);
//! COLLAPSE-PIN-CHILD-ONLY
//! (`collapse_pins_the_roots_cold_mapleaf_before_it_mutates`);
//! SPLIT-LEAFROOT-NC, SPLIT-LEAFROOT-CA
//! (`leaf_root_split_after_flip_copies_the_root`); FIT-CA-PRUNE
//! (`prune_that_makes_room_after_flip_copies_the_leaf_first`);
//! SPLIT-LEAF-CA-PRUNE, SPLIT-LEAF-MARKS-NC
//! (`prune_before_a_split_after_flip_copies_the_leaf_first`).

mod btree_support;
mod btree_wb_support;
mod wb_support;

use std::collections::BTreeMap;
use std::sync::Arc;

use btree_support::{Cell, FANOUT, Shape, Steer, invalid};
use btree_wb_support::{
    Cells, build, cell_of_cost, cells_of, evict_everything, evict_out, geometry, leak_check, pin,
    s2_tree_pages, store_at_floor,
};
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Cascade, GcStep, Inserted, Marks, PackOutcome, Position, RestartCause, SweepPos, Swept,
    TreeEvent,
};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::sync::StdPrimitives;
use wb_support::WbFile;
use wb_support::ckpt::s1_checkpoint;
use wb_support::drive::s1_flip;

/// The restarts an operation may make, and the calls a sweep may: more is a
/// loop, and the test fails.
const BUDGET: usize = 8;

/// A tree every page of which was dirty in epoch 1 when S1's flip made epoch
/// 2, with each page's bytes at the flip: what image 1 must hold.
struct Flipped {
    file: Arc<WbFile>,
    pool: Pool<WbFile, StdPrimitives>,
    root: u64,
    recorded: BTreeMap<u64, Vec<u8>>,
}

impl Flipped {
    /// Build `shape`, whose pages take the LPIDs `1..=root` in a fresh store,
    /// the root last; record every page, each asserted dirty in epoch 1; flip.
    fn new(shape: &Shape, root: u64) -> Result<Flipped, StoreError> {
        let (file, pool) = store_at_floor::<StdPrimitives>(70, FANOUT, 1, 4)?;
        assert_eq!(build(&pool, shape)?, root, "the root is allocated last");
        let mut recorded = BTreeMap::new();
        for x in 1..=root {
            let p = pin(&pool, PageKey::Lpid(x), &Hold::nothing())?;
            let g = p.latch_shared()?;
            assert_eq!(
                (g.is_dirty(), g.content_epoch()),
                (true, 1),
                "page {x} is dirty in epoch 1"
            );
            recorded.insert(x, g.to_vec());
        }
        assert_eq!(s1_flip(&pool)?, 2, "S1's flip");
        Ok(Flipped {
            file,
            pool,
            root,
            recorded,
        })
    }

    /// The tree is sound, with `pages` pages; then S1's checkpoint, whose
    /// image 1 maps exactly the pages of the flip, each with its bytes then.
    fn image_is_the_flips(&self, pages: usize) -> Result<(), StoreError> {
        let stats = BTree::at(&self.pool, self.root)
            .check()
            .map_err(|e| invalid(&e))?;
        assert_eq!(stats.pages, pages, "the tree's pages after the operation");
        let image = s1_checkpoint(&self.pool)?;
        let got = s2_tree_pages(&self.file, image, &geometry(FANOUT)?).map_err(|e| invalid(&e))?;
        assert_eq!(
            got.keys().collect::<Vec<_>>(),
            self.recorded.keys().collect::<Vec<_>>(),
            "image 1 maps exactly the pages of epoch 1"
        );
        for (x, bytes) in &got {
            assert!(
                self.recorded.get(x).and_then(|old| old.get(4..)) == bytes.get(4..),
                "image 1's page {x} holds its bytes of epoch 1, past the checksum"
            );
        }
        leak_check(&self.pool, &[self.root])?;
        assert_eq!(self.pool.poison().class(), None, "the store is unmarked");
        Ok(())
    }
}

/// A leaf of `n` cells of 100 bytes, user keys `side‖1` to `side‖n` at ts 5.
fn leaf(side: u8, n: u8) -> Result<Shape, StoreError> {
    let cells: Result<Vec<Cell>, StoreError> =
        (1..=n).map(|j| cell_of_cost(&[side, j], 5, 100)).collect();
    Ok(Shape::leaf(cells?))
}

/// A leaf 4000 of 4052 bytes full: 40 cells of 100 bytes, user key `1‖1` at
/// ts 10 and at ts 5, then `1‖2` to `1‖39` at ts 5. At the watermark 10 the
/// entry of `1‖1` at ts 5 is an older version, the one a prune removes
/// (§10.1); at the watermark 0 there is none.
fn versions() -> Result<Shape, StoreError> {
    let mut cells = vec![cell_of_cost(&[1, 1], 10, 100)?];
    for j in 1..40u8 {
        cells.push(cell_of_cost(&[1, j], 5, 100)?);
    }
    Ok(Shape::leaf(cells))
}

/// Insert `new` at the watermark `w`, which must answer `New`.
fn insert(tree: &BTree<'_, WbFile, StdPrimitives>, new: &Cell, w: u64) {
    let out = tree.insert(&new.key, &new.value, w);
    assert!(matches!(out, Ok(Inserted::New)), "the insert: {out:?}");
}

/// Whether the tree still holds the older version of [`versions`].
fn older_is_held(tree: &BTree<'_, WbFile, StdPrimitives>) -> Result<bool, StoreError> {
    Ok(tree.get(&cell_of_cost(&[1, 1], 5, 100)?.key)?.is_some())
}

/// A rule that marks nothing.
struct NoGc;

impl GcStep for NoGc {
    fn marks(&mut self, _: &[(&[u8], &[u8])], _: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        Ok(Marks {
            l: Vec::new(),
            r: Vec::new(),
        })
    }
}

/// A redistribute between two inner pages copies `L`, `R` and `P` before it
/// changes them (verdict A-4b-C's follow-up A-4b-C-F1; S-STORE §6.5
/// "Redistribute"). The other image tests' redistribute is between leaves.
/// `L` (3) is an inner page of one 330-byte separator, 344 bytes; `R` (15)
/// holds ten, 3440 bytes; the root `P` (16) separates them by one byte, a
/// cell of 15. A merge needs 344 + 15 + 3440 = 3799 > 3444. `P`'s separator
/// and `R`'s first eight fit, 344 + 15 + 8 × 344 = 3111, and a ninth does not
/// (3455), so nine children move. The pack is the operation's only change, so
/// it is the first of each of the three pages. Mutants REDIST-L-INNER-NC,
/// REDIST-R-INNER-NC and REDIST-P-INNER-NC (`mark_dirty` alone where the
/// cells are an inner page's: image 1 lacks 3, 15 or 16), and
/// REDIST-L-INNER-CA, REDIST-R-INNER-CA and REDIST-P-INNER-CA (the copy after
/// the change: that page's bytes differ).
#[test]
fn inner_redistribute_after_flip_copies_every_page() -> Result<(), StoreError> {
    let long_sep = |side: u8| {
        let mut s = vec![side];
        s.resize(330, 0x00);
        s
    };
    let l = Shape::inner(vec![(leaf(1, 1)?, long_sep(2))], leaf(2, 1)?);
    let mut ten = Vec::new();
    for side in 3..13u8 {
        ten.push((leaf(side, 1)?, long_sep(side + 1)));
    }
    let r = Shape::inner(ten, leaf(13, 1)?);
    let t = Flipped::new(&Shape::inner(vec![(l, vec![3])], r), 16)?;
    let steer = Steer::new();
    steer.restart_budget(BUDGET);
    let tree = BTree::at(&t.pool, t.root).with_hook(steer.hook());
    let moved = PackOutcome::Redistributed { moved: 9 };
    let out = tree.pack_for_tests(&cell_of_cost(&[1, 1], 5, 100)?.key, 2)?;
    assert_eq!(out, moved, "the pack");
    assert!(
        steer.log().contains(&TreeEvent::PackReady {
            parent: 16,
            left: 3,
            right: 15,
            outcome: moved,
        }),
        "the pack is of the inner pages 3 and 15 under the root"
    );
    for (x, n) in [(3u64, 10usize), (15, 1), (16, 1)] {
        match cells_of(&t.pool, x)? {
            Cells::Inner(cells, _) => assert_eq!(cells.len(), n, "page {x}'s separators after"),
            Cells::Leaf(_) => return Err(invalid("an inner page became a leaf")),
        }
    }
    t.image_is_the_flips(16)
}

/// A root that collapses onto a leaf is copied first (verdict A-4b-C's
/// follow-up A-4b-C-F1; S-STORE §6.3 "Root collapse"). In
/// `sweep_collapse_after_flip_copies_the_root` the first collapse, the only
/// one that finds the root unchanged in its epoch, is onto an inner page. A
/// root (2) with one child, a leaf (1) of three entries; a sweep whose rule
/// marks nothing changes nothing until `finish` collapses the root, which is
/// then a leaf of the three entries, and frees page 1. Image 1 holds both
/// pages as they were at the flip. Mutants COLLAPSE-LEAF-NC (`mark_dirty`
/// alone where the child is a leaf: image 1 lacks page 2), COLLAPSE-LEAF-CA
/// (the copy after the rebuild: page 2's bytes differ).
#[test]
fn collapse_onto_a_leaf_after_flip_copies_the_root() -> Result<(), StoreError> {
    let t = Flipped::new(&Shape::inner(vec![], leaf(1, 3)?), 2)?;
    let childs = cells_of(&t.pool, 1)?;
    let steer = Steer::new();
    steer.restart_budget(BUDGET);
    let tree = BTree::at(&t.pool, t.root).with_hook(steer.hook());
    let mut pos = SweepPos::start();
    let mut calls = 0;
    while !matches!(tree.sweep_step(&mut pos, &mut NoGc)?, Swept::Done { .. }) {
        calls += 1;
        assert!(calls < BUDGET, "the sweep does not end: {pos:?}");
    }
    let changes: Vec<TreeEvent> = steer
        .log()
        .into_iter()
        .filter(|e| {
            matches!(
                e,
                TreeEvent::PackReady { .. }
                    | TreeEvent::Freed { .. }
                    | TreeEvent::RootCollapsed { .. }
            )
        })
        .collect();
    assert_eq!(
        changes,
        vec![
            TreeEvent::Freed { lpid: 1 },
            TreeEvent::RootCollapsed { child: 1 },
        ],
        "the sweep's one change is the collapse"
    );
    assert_eq!(cells_of(&t.pool, 2)?, childs, "the root is the leaf now");
    t.image_is_the_flips(1)
}

/// A collapse pins the root's cold MapLeaf before its first mutation (verdict
/// A-4b-C's follow-up A-4b-C-F1; S-STORE §5.6 "Restart": an operation restarts
/// "only before its first mutation"). Case (d) of
/// `sweep_pins_a_cold_mapleaf_before_it_mutates` leaves the child's MapLeaf
/// cold; here it is the root's. Fanout 4, so MapLeaf 0 maps the leaves 1 and 2
/// and the only child (3), and MapLeaf 1 the root (4). Everything is evicted,
/// the pages of the call's descent are loaded again, and MapLeaf 1 alone is
/// evicted. The sweep's last call restarts once, for MapLeaf 1, before any
/// mutation, and then collapses the root. Mutant COLLAPSE-PIN-CHILD-ONLY
/// (`&[1]` for `&[0, 1]`: the root's mutation finds its MapLeaf cold, and the
/// step fails with `Invalid`).
#[test]
fn collapse_pins_the_roots_cold_mapleaf_before_it_mutates() -> Result<(), StoreError> {
    let (_file, pool) = store_at_floor::<StdPrimitives>(70, FANOUT, 1, 4)?;
    let only = Shape::inner(vec![(leaf(1, 3)?, vec![2])], leaf(2, 3)?);
    let root = build(&pool, &Shape::inner(vec![], only))?;
    assert_eq!(root, 4, "the root is allocated last");
    evict_everything(&pool)?;
    for x in [4, 3, 2] {
        drop(pin(&pool, PageKey::Lpid(x), &Hold::nothing())?);
    }
    evict_out(&pool, PageKey::MapLeaf(1))?;
    assert_eq!(
        (
            pool.frame_of(PageKey::MapLeaf(0))?.is_some(),
            pool.frame_of(PageKey::MapLeaf(1))?.is_some()
        ),
        (true, false),
        "the child's MapLeaf is resident and the root's is cold"
    );
    let steer = Steer::new();
    steer.restart_budget(BUDGET);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let mut pos = SweepPos {
        position: Position::After(cell_of_cost(&[2, 3], 5, 100)?.key),
        cascade: Some(Cascade {
            level: 3,
            junction: false,
            fence: None,
        }),
        skips: 0,
    };
    let answered = tree.sweep_step(&mut pos, &mut NoGc)?;
    assert_eq!(answered, Swept::Done { skips: 0 }, "the sweep's last call");
    let log = steer.log();
    let restarts: Vec<&TreeEvent> = log
        .iter()
        .filter(|e| matches!(e, TreeEvent::Restart { .. }))
        .collect();
    assert_eq!(
        restarts,
        vec![&TreeEvent::Restart {
            cause: RestartCause::ColdMapLeaf(1),
            mutated: false,
        }],
        "one restart, for the root's MapLeaf, before any mutation"
    );
    assert!(
        log.contains(&TreeEvent::RootCollapsed { child: 3 }),
        "the call collapses the root"
    );
    let stats = tree.check().map_err(|e| invalid(&e))?;
    assert_eq!((stats.height, stats.pages), (2, 3), "the tree after");
    leak_check(&pool, &[root])?;
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
    Ok(())
}

/// A leaf root that splits is copied before it is rewritten (verdict
/// A-4b-C-B's follow-up A-4b-C-B-F1; S-STORE §6.3: "move the root's cells into
/// two new pages and rewrite the root as an inner page with two children").
/// The root is the leaf of [`versions`]; at the watermark 0 nothing is pruned,
/// a 41st cell of 100 bytes does not fit (4100 > 4052), and the split is the
/// root's first change after the flip. Mutants SPLIT-LEAFROOT-NC (no copy
/// where the leaf is the root: image 1 lacks page 1), SPLIT-LEAFROOT-CA (the
/// copy after the rewrite: page 1's bytes differ).
#[test]
fn leaf_root_split_after_flip_copies_the_root() -> Result<(), StoreError> {
    let t = Flipped::new(&versions()?, 1)?;
    let tree = BTree::at(&t.pool, t.root);
    insert(&tree, &cell_of_cost(&[1, 60], 5, 100)?, 0);
    assert!(older_is_held(&tree)?, "nothing was pruned");
    t.image_is_the_flips(3)
}

/// A page-local prune that makes an insert fit removes nothing before the
/// leaf is copied (verdict A-4b-C-B's follow-up A-4b-C-B-F1; S-STORE §10.3).
/// The leaf of [`versions`], at the watermark 10: the prune removes the older
/// version and the new cell of 100 bytes takes its room, with no split. The
/// older version is gone from the tree, and image 1 still holds it. Mutant
/// FIT-CA-PRUNE (`fit`: the copy after the prune's removals: image 1's page 1
/// lacks the older version).
#[test]
fn prune_that_makes_room_after_flip_copies_the_leaf_first() -> Result<(), StoreError> {
    let t = Flipped::new(&versions()?, 1)?;
    let tree = BTree::at(&t.pool, t.root);
    insert(&tree, &cell_of_cost(&[1, 60], 20, 100)?, 10);
    assert!(
        !older_is_held(&tree)?,
        "the prune removed the older version"
    );
    t.image_is_the_flips(1)
}

/// A page-local prune before a split removes nothing before the leaf is
/// copied (verdict A-4b-C-B's follow-up A-4b-C-B-F1; S-STORE §10.3: the prune
/// "must run before a leaf split"). The leaf of [`versions`] (1) and a leaf of
/// one cell (2) under a root (3), at the watermark 10: the prune leaves 3900
/// bytes, the new cell costs 300, 4200 > 4052, so the leaf is pruned and then
/// splits, in one operation. Mutants SPLIT-LEAF-CA-PRUNE (`split`: the copy
/// after the prune's removals: image 1's page 1 lacks the older version),
/// SPLIT-LEAF-MARKS-NC (no copy where the prune marked a cell: image 1 lacks
/// page 1).
#[test]
fn prune_before_a_split_after_flip_copies_the_leaf_first() -> Result<(), StoreError> {
    let t = Flipped::new(&Shape::inner(vec![(versions()?, vec![2])], leaf(2, 1)?), 3)?;
    let tree = BTree::at(&t.pool, t.root);
    insert(&tree, &cell_of_cost(&[1, 60], 20, 300)?, 10);
    assert!(
        !older_is_held(&tree)?,
        "the prune removed the older version"
    );
    t.image_is_the_flips(4)
}
