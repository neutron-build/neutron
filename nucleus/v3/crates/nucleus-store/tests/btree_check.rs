//! S-STORE §6.1's I-TREE on `btree::BTree::check` (card A-4a-B, Work 10): the
//! seed's five check tests (`tests/check.rs`, cards X-0-F3 and X-0-F3-F1),
//! ported onto `build` and the new `check`, and this card's three.
//!
//! The trees are hand-built with `btree_support::build` over a write-back
//! pool, so each test damages exactly one rule and nothing can be masked by
//! an insert path. The seed's u16 keys become entry keys at one timestamp
//! (`ek(n, TS)`), which order as the u16s did (I-ENC-ORDER), since the new
//! `check` also decodes every entry.
//!
//! Mutants: CHILD0-LO-NONE (`check_rejects_key_below_leftmost_subtree_bound`),
//! SEP-HI-UNCHECKED (`check_rejects_separator_outside_inherited_bounds`),
//! G-SEP-LO-SKIPPED (`check_rejects_separator_below_inherited_bound`),
//! G-LO-PRECEDENCE
//! (`check_rejects_key_below_previous_separator_in_inner_page`),
//! CHECK-NO-DECODE (`check_rejects_undecodable_entry`,
//! `check_rejects_reserved_tag`), CHECK-NO-HEADER
//! (`check_rejects_wrong_kind_or_id`).

mod btree_support;

use btree_support::{Cell, FANOUT, Shape, TS, build, ek, live, store};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::buf::{Hold, PageKey, PinOutcome, Pool};
use nucleus_store::page;

/// The header's `kind` byte and `id` (S-STORE §3.1), as raw offsets: the test
/// writes them without `page`'s accessors, as `wb_support::file::WbFile` reads
/// them.
const KIND_AT: usize = 4;
const ID_AT: usize = 8;

/// A u16 key as the seed's tests used it, here the entry key of user key `n`
/// at `TS`: ascending `n` is ascending bytes.
fn k(n: u64) -> Vec<u8> {
    ek(n, TS)
}

/// The seed's value `b"v"`, here a live entry value holding it.
fn v() -> Result<Vec<u8>, StoreError> {
    live(b"v")
}

/// A leaf holding `keys` (the seed's `build_leaf`).
fn build_leaf(keys: &[u64]) -> Result<Shape, StoreError> {
    let mut cells: Vec<Cell> = Vec::new();
    for &n in keys {
        cells.push(Cell {
            key: k(n),
            value: v()?,
        });
    }
    Ok(Shape::leaf(cells))
}

/// An inner page with `(children[i], seps[i])` cells and `right` as its
/// right-most child (the seed's `build_inner`).
fn build_inner(children: Vec<Shape>, seps: &[u64], right: Shape) -> Result<Shape, StoreError> {
    let cells: Vec<(Shape, Vec<u8>)> = children
        .into_iter()
        .zip(seps.iter().map(|&s| k(s)))
        .collect();
    Ok(Shape::inner(cells, right))
}

/// The three-level tree of card X-0-F3 (root → 2 inner pages → 5 leaves), with
/// one knob per corruption (the seed's `three_level_tree`):
///
/// ```text
/// root (bounds open):        cell (A, 100), right = B
/// A (bounds (-inf, 100)):    cell (leaf0, 50), cell (leaf1, a_last), right = leaf2
/// B (bounds [100, +inf)):    cell (leaf3, 200), right = leaf4
/// leaf0: 10, 20, 30, 40      window (-inf, 50)
/// leaf1: 55, 60, 70          window [50, a_last)
/// leaf2: (empty leaf)        window [a_last, 100)
/// leaf3: 100, 120, 150, 180  (+ extra_leftmost when corrupting) window [100, 200)
/// leaf4: 200, 250, 300, 400  window [200, +inf)
/// ```
///
/// `a_last = 75` with `extra_leftmost = None` is the clean tree.
fn three_level_shape(a_last: u64, extra_leftmost: Option<u64>) -> Result<Shape, StoreError> {
    let leaf0 = build_leaf(&[10, 20, 30, 40])?;
    let leaf1 = build_leaf(&[55, 60, 70])?;
    let leaf2 = build_leaf(&[])?;
    let mut leaf3_keys = vec![100u64, 120, 150, 180];
    if let Some(extra) = extra_leftmost {
        leaf3_keys.push(extra);
        leaf3_keys.sort_unstable();
    }
    let leaf3 = build_leaf(&leaf3_keys)?;
    let leaf4 = build_leaf(&[200, 250, 300, 400])?;
    let a = build_inner(vec![leaf0, leaf1], &[50, a_last], leaf2)?;
    let b = build_inner(vec![leaf3], &[200], leaf4)?;
    build_inner(vec![a], &[100], b)
}

/// The three-level tree, built on `pool`.
fn three_level_tree(
    pool: &Pool<btree_support::TreeFile>,
    a_last: u64,
    extra_leftmost: Option<u64>,
) -> Result<BTree<'_, btree_support::TreeFile>, StoreError> {
    let shape = three_level_shape(a_last, extra_leftmost)?;
    let root = build(pool, &shape)?;
    Ok(BTree::at(pool, root))
}

/// The clean tree must pass the tightened `check`: the new rules have no false
/// positives on a well-formed three-level tree (card X-0-F3 Work 4).
#[test]
fn check_accepts_a_valid_three_level_tree() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let tree = three_level_tree(&pool, 75, None).expect("clean hand-built tree");
    let stats = tree.check().expect("clean tree passes the tightened check");
    assert_eq!(stats.height, 3, "root -> 2 inner pages -> leaves");
    assert_eq!(stats.pages, 8, "root + 2 inner pages + 5 leaves");
}

/// Pin 1 (finding 3, child 0; mutant CHILD0-LO-NONE): a key below the
/// separator above it must be rejected even when it sits in the leftmost leaf
/// of an inner page: that leaf's own parent supplies no separator below it, so
/// the bound has to arrive as the inner page's inherited `lo` (card X-0-F3
/// Work 1).
#[test]
fn check_rejects_key_below_leftmost_subtree_bound() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let tree = three_level_tree(&pool, 75, Some(90)).expect("damaged tree still builds");
    let err = tree
        .check()
        .expect_err("key 90 in leaf3 is below B's inherited bound 100");
    assert!(
        err.contains("key below the subtree bound"),
        "unexpected message: {err}"
    );
}

/// Pin 2 (finding 3, separators; mutant SEP-HI-UNCHECKED): a separator that
/// sits on or above its page's inherited upper bound (here the root separator
/// 100 above inner page A) must be rejected, even though every leaf key still
/// fits its own immediate bounds. `a_last = 150` covers `s > hi`; `a_last =
/// 100` covers `s == hi`, the boundary an `s <= hi` rule would wave through
/// (card X-0-F3 Work 2).
#[test]
fn check_rejects_separator_outside_inherited_bounds() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    for a_last in [150u64, 100] {
        let tree = three_level_tree(&pool, a_last, None).expect("damaged tree still builds");
        let err = tree
            .check()
            .expect_err("a separator must stay inside the inherited bounds");
        assert!(
            err.contains("separator at cell 1 above the subtree bound"),
            "a_last={a_last}: unexpected message: {err}"
        );
    }
}

/// The probe tree for X-0-F3's finding 1 (mutant G-SEP-LO-SKIPPED, which
/// drops only the `sep < lo` half of the separator rule): inner page B whose
/// cell-0 separator sits below B's inherited `lo` (the seed's
/// `separator_below_lo_tree`):
///
/// ```text
/// root (bounds open):     cell (A, 100), right = B
/// A (bounds (-inf, 100)): cell (leaf0, 50), right = leaf1
/// B (bounds [100, +inf)): cell (leaf_e, 90), cell (leaf95, 200), right = leaf_r
/// leaf0: 10, 20           window (-inf, 50)
/// leaf1: 60, 70           window [50, 100)
/// leaf_e: (empty)         window [100, 90) — inverted, but keyless
/// leaf95: 95, 120         window [90, 200)
/// leaf_r: 200, 300        window [200, +inf)
/// ```
///
/// Every key fits the window the separators immediately around it describe,
/// so no child-level rule can reject anything: only the separator rule itself
/// catches the page.
fn separator_below_lo_tree(
    pool: &Pool<btree_support::TreeFile>,
) -> Result<BTree<'_, btree_support::TreeFile>, StoreError> {
    let leaf0 = build_leaf(&[10, 20])?;
    let leaf1 = build_leaf(&[60, 70])?;
    let leaf_e = build_leaf(&[])?;
    let leaf95 = build_leaf(&[95, 120])?;
    let leaf_r = build_leaf(&[200, 300])?;
    let a = build_inner(vec![leaf0], &[50], leaf1)?;
    let b = build_inner(vec![leaf_e, leaf95], &[90, 200], leaf_r)?;
    let root_shape = build_inner(vec![a], &[100], b)?;
    let root = build(pool, &root_shape)?;
    Ok(BTree::at(pool, root))
}

/// Pin 3 (X-0-F3 verdict finding 1; mutant G-SEP-LO-SKIPPED): a separator
/// below its page's inherited lower bound must be rejected on its own merits
/// (card X-0-F3-F1 Work 1). The damage of such a separator widens the child's
/// window below `lo`, so the child-level key checks are what it subverts.
#[test]
fn check_rejects_separator_below_inherited_bound() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let tree = separator_below_lo_tree(&pool).expect("damaged tree still builds");
    let err = tree
        .check()
        .expect_err("B's cell-0 separator 90 is below B's inherited bound 100");
    assert!(
        err.contains("separator at cell 0 below the subtree bound"),
        "unexpected message: {err}"
    );
}

/// The probe tree for X-0-F3's finding 2 (mutant G-LO-PRECEDENCE, `lo.or(
/// prev_sep)`, which hands cells 1.. of a non-root inner page the page's own
/// `lo` instead of the previous separator; the seed's
/// `key_below_previous_separator_tree`): a key in a non-first child of a
/// non-root inner page, below that child's previous separator but at or above
/// the page's own `lo`:
///
/// ```text
/// root (bounds open):     cell (A, 100), right = B
/// A (bounds (-inf, 100)): cell (leaf0, 50), right = leaf1
/// B (bounds [100, +inf)): cell (leaf3, 200), cell (leaf3b, 300), right = leaf4
/// leaf0: 10, 20           window (-inf, 50)
/// leaf1: 60, 70           window [50, 100)
/// leaf3: 100, 120         window [100, 200)   (child 0: B's `lo`)
/// leaf3b: 150             window [200, 300)   (child 1: previous separator)
/// leaf4: 300, 400         window [300, +inf)
/// ```
///
/// Key 150 in leaf3b is below the previous separator 200, yet at or above B's
/// own `lo` of 100, so `lo.or(prev_sep)` accepts the whole tree. B has to be
/// non-root for the two operands to differ.
fn key_below_previous_separator_tree(
    pool: &Pool<btree_support::TreeFile>,
) -> Result<BTree<'_, btree_support::TreeFile>, StoreError> {
    let leaf0 = build_leaf(&[10, 20])?;
    let leaf1 = build_leaf(&[60, 70])?;
    let leaf3 = build_leaf(&[100, 120])?;
    let leaf3b = build_leaf(&[150])?;
    let leaf4 = build_leaf(&[300, 400])?;
    let a = build_inner(vec![leaf0], &[50], leaf1)?;
    let b = build_inner(vec![leaf3, leaf3b], &[200, 300], leaf4)?;
    let root_shape = build_inner(vec![a], &[100], b)?;
    let root = build(pool, &root_shape)?;
    Ok(BTree::at(pool, root))
}

/// Pin 4 (X-0-F3 verdict finding 2; mutant G-LO-PRECEDENCE): cells 1.. of an
/// inner page take the previous separator as their child's lower bound, not
/// the page's inherited `lo` (card X-0-F3-F1 Work 2).
#[test]
fn check_rejects_key_below_previous_separator_in_inner_page() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let tree = key_below_previous_separator_tree(&pool).expect("damaged tree still builds");
    let err = tree
        .check()
        .expect_err("key 150 in leaf3b is below its previous separator 200");
    assert!(
        err.contains("key below the subtree bound"),
        "unexpected message: {err}"
    );
}

/// A leaf root whose second cell's key fails §7.2's decoding: its escaped part
/// holds a `0x00` that is not followed by `0xFF`. It sorts below the first
/// cell's key, so the page's key order is intact and only the decode refuses.
fn undecodable_leaf() -> Result<Shape, StoreError> {
    let mut cells = Vec::new();
    let bad: Vec<u8> = vec![0x00, 0x01, 0x00, 0x00, 0, 0, 0, 0, 0, 0, 0, 9];
    cells.push(Cell {
        key: bad,
        value: v()?,
    });
    cells.push(Cell {
        key: k(1),
        value: v()?,
    });
    Ok(Shape::leaf(cells))
}

/// New (card A-4a-B, Work 10; mutant CHECK-NO-DECODE): a leaf cell whose key
/// does not decode is XX001 (S-STORE §7.2 "Decoding": "A key that does not
/// decode is XX001").
#[test]
fn check_rejects_undecodable_entry() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let shape = undecodable_leaf().expect("the damaged leaf's shape");
    let root = build(&pool, &shape).expect("damaged tree still builds");
    let tree = BTree::at(&pool, root);
    let err = tree
        .check()
        .expect_err("a cell whose key does not decode is damage");
    assert!(
        err.contains("the entry key at slot 0 does not decode"),
        "unexpected message: {err}"
    );
}

/// New (card A-4a-B, Work 10; mutant CHECK-NO-DECODE): a value with the
/// reserved tag 9 does not decode (S-STORE §7.3: "9–255 reserved"; I-TAG-
/// RESERVED).
#[test]
fn check_rejects_reserved_tag() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let shape = Shape::leaf(vec![Cell {
        key: k(1),
        value: vec![9],
    }]);
    let root = build(&pool, &shape).expect("damaged tree still builds");
    let tree = BTree::at(&pool, root);
    let err = tree
        .check()
        .expect_err("a value with a reserved tag does not decode");
    assert!(
        err.contains("the entry value at slot 0 does not decode"),
        "unexpected message: {err}"
    );
}

/// Rewrite a resident page's header bytes under its exclusive latch, as the
/// test's own damage.
fn damage_header(
    pool: &Pool<btree_support::TreeFile>,
    x: u64,
    write: impl FnOnce(&mut [u8]),
) -> Result<(), StoreError> {
    match pool.pin_page(PageKey::Lpid(x), &Hold::nothing())? {
        PinOutcome::Pinned(p) => {
            let mut g = p.latch_exclusive()?;
            write(&mut g);
            drop(g);
            drop(p);
            Ok(())
        }
        PinOutcome::Unmapped => Err(StoreError::Invalid(format!(
            "LPID {x} is unmapped where the test expected a page"
        ))),
    }
}

/// New (card A-4a-B, Work 10; mutant CHECK-NO-HEADER): a tree page read
/// through the pool carries header `kind` Leaf or Inner and `id` equal to the
/// LPID it was reached by (S-STORE §3.1, §3.3). Two fixtures: a leaf whose
/// header `id` names another LPID, and one whose header `kind` is a
/// MapLeaf's.
#[test]
fn check_rejects_wrong_kind_or_id() {
    // The id: the clean three-level tree's leftmost leaf, its header `id`
    // rewritten to another LPID.
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let start = pool.lpid_stats().expect("stats").next_lpid;
    let shape = three_level_shape(75, None).expect("the clean tree's shape");
    let root = build(&pool, &shape).expect("clean hand-built tree");
    let tree = BTree::at(&pool, root);
    tree.check().expect("clean tree passes");
    // The left-most leaf: the first page `build` allocated.
    let leaf0 = start + shape.leaf_position(0).expect("a leaf's position");
    let other = start + 1000;
    damage_header(&pool, leaf0, |g| {
        g.get_mut(ID_AT..ID_AT + 8)
            .expect("the header's id bytes")
            .copy_from_slice(&other.to_le_bytes());
    })
    .expect("the header rewritten");
    let err = tree
        .check()
        .expect_err("a leaf whose header id is not its LPID");
    assert!(err.contains("is not its LPID"), "unexpected message: {err}");

    // The kind: a separate fixture, a leaf root whose header `kind` byte is
    // MapLeaf's.
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let root = build(&pool, &build_leaf(&[7]).expect("a leaf's shape")).expect("a leaf root");
    let tree = BTree::at(&pool, root);
    tree.check().expect("clean tree passes");
    damage_header(&pool, root, |g| {
        let kind = g.get_mut(KIND_AT).expect("the header's kind byte");
        *kind = page::Kind::MapLeaf as u8;
    })
    .expect("the header rewritten");
    let err = tree
        .check()
        .expect_err("a leaf whose header kind is a MapLeaf's");
    assert!(
        err.contains("is not a tree page's"),
        "unexpected message: {err}"
    );
}
