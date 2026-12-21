//! S-STORE §6.1's I-TREE on `btree::BTree::check` (card A-4a-B, Work 10): the
//! seed's five check tests (`tests/check.rs`, cards X-0-F3 and X-0-F3-F1),
//! ported onto `build` and the new `check`, and this card's three; then, from
//! its rework (A-4a-B-F1 (e)), one test for each of `check`'s other
//! rejection rules.
//!
//! The trees are hand-built with `btree_support::build` over a write-back
//! pool, so each test damages exactly one rule and nothing can be masked by
//! an insert path. The seed's u16 keys become entry keys at one timestamp
//! (`ek(n, TS)`), which order as the u16s did (I-ENC-ORDER), since the new
//! `check` also decodes every entry. A damaged leaf's or inner page's own
//! cells are written with `btree_support::build_leaf_as_given` and
//! `build_inner_over`, which check nothing.
//!
//! Mutants: CHILD0-LO-NONE (`check_rejects_key_below_leftmost_subtree_bound`),
//! SEP-HI-UNCHECKED (`check_rejects_separator_outside_inherited_bounds`),
//! G-SEP-LO-SKIPPED (`check_rejects_separator_below_inherited_bound`),
//! G-LO-PRECEDENCE
//! (`check_rejects_key_below_previous_separator_in_inner_page`),
//! CHECK-NO-DECODE (`check_rejects_undecodable_entry`,
//! `check_rejects_reserved_tag`), CHECK-NO-HEADER
//! (`check_rejects_wrong_kind_or_id`); and, each rule made a pass-through:
//! keys out of order (`check_rejects_leaf_keys_out_of_order`), equal keys
//! (`check_rejects_equal_leaf_keys`), separators out of order
//! (`check_rejects_separators_out_of_order`), a page reached twice
//! (`check_rejects_page_reached_twice`), leaves at two depths
//! (`check_rejects_leaves_at_two_depths`), a null child
//! (`check_rejects_inner_child_lpid_zero`; an inner page with no cell is
//! legal since card A-4b, which replaced that page's empty-inner-page rule),
//! overlapping cells
//! (`check_rejects_overlapping_cells`), a leaf key at or above its `hi`
//! (`check_rejects_key_at_or_above_leaf_bound`), and the right-most child's
//! inherited `hi` (`check_rejects_key_above_rightmost_inherited_bound`).

mod btree_support;

use btree_support::{
    Cell, FANOUT, Shape, TS, build, build_inner_over, build_leaf_as_given, ek, invalid, live,
    rewrite, store,
};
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

/// The cells of `keys`, each with the seed's value: the leaf fixtures'.
fn cells_of(keys: &[u64]) -> Result<Vec<Cell>, StoreError> {
    let value = v()?;
    Ok(keys
        .iter()
        .map(|&n| Cell {
            key: k(n),
            value: value.clone(),
        })
        .collect())
}

/// The three-level tree's shape with two knobs (card A-4a-B's rework;
/// A-4a-B-F1 (e)): `leaf0`'s keys, in the left-most leaf, which lies under no
/// bound below and under separator 50 above, and `leaf2`'s keys, in inner
/// page A's right-most leaf, whose bounds are A's own, `[75, 100)`.
///
/// ```text
/// root (bounds open):        cell (A, 100), right = B
/// A (bounds (-inf, 100)):    cell (leaf0, 50), cell (leaf1, 75), right = leaf2
/// B (bounds [100, +inf)):    cell (leaf3, 200), right = leaf4
/// leaf1: 55, 60, 70          window [50, 75)
/// leaf3: 100, 120, 150, 180  window [100, 200)
/// leaf4: 200, 250, 300, 400  window [200, +inf)
/// ```
fn three_level_knobs(leaf0: &[u64], leaf2: &[u64]) -> Result<Shape, StoreError> {
    let leaf1 = build_leaf(&[55, 60, 70])?;
    let leaf3 = build_leaf(&[100, 120, 150, 180])?;
    let leaf4 = build_leaf(&[200, 250, 300, 400])?;
    let a = build_inner(
        vec![build_leaf(leaf0)?, leaf1],
        &[50, 75],
        build_leaf(leaf2)?,
    )?;
    let b = build_inner(vec![leaf3], &[200], leaf4)?;
    build_inner(vec![a], &[100], b)
}

/// Keys out of order in a leaf (card A-4a-B's rework; A-4a-B-F1 (e); S-STORE
/// §6.1: "Leaves hold entries with strictly ascending keys"): a leaf root
/// whose slots hold 10, 30, 20.
#[test]
fn check_rejects_leaf_keys_out_of_order() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let cells = cells_of(&[10, 30, 20]).expect("the damaged leaf's cells");
    let root = build_leaf_as_given(&pool, &cells).expect("damaged tree still builds");
    let tree = BTree::at(&pool, root);
    let err = tree
        .check()
        .expect_err("keys out of order in a leaf are damage");
    assert!(
        err.contains("keys out of order at slot 2"),
        "unexpected message: {err}"
    );
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's XX001 poisons nothing"
    );
}

/// Two equal keys in a leaf (card A-4a-B's rework; A-4a-B-F1 (e); S-STORE
/// §6.1: "strictly ascending"): the order rule refuses a key equal to the
/// one before it, so a rule that refuses only a smaller one is not the rule.
#[test]
fn check_rejects_equal_leaf_keys() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let cells = cells_of(&[7, 7]).expect("the damaged leaf's cells");
    let root = build_leaf_as_given(&pool, &cells).expect("damaged tree still builds");
    let tree = BTree::at(&pool, root);
    let err = tree
        .check()
        .expect_err("two equal keys in a leaf are damage");
    assert!(
        err.contains("keys out of order at slot 1"),
        "unexpected message: {err}"
    );
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's XX001 poisons nothing"
    );
}

/// Separators out of order in an inner page (card A-4a-B's rework;
/// A-4a-B-F1 (e); S-STORE §6.1): the root's cells are `(leaf_a, 200)` and
/// `(leaf_b, 100)`. `leaf_b`'s window, `[200, 100)`, is inverted, so it is
/// keyless: no child's rule can reject the tree, only the separators' order.
#[test]
fn check_rejects_separators_out_of_order() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let leaf_a =
        build(&pool, &build_leaf(&[10, 20]).expect("a leaf's shape")).expect("leaf a built");
    let leaf_b = build(&pool, &build_leaf(&[]).expect("a leaf's shape")).expect("leaf b built");
    let leaf_c =
        build(&pool, &build_leaf(&[150, 300]).expect("a leaf's shape")).expect("leaf c built");
    let root = build_inner_over(&pool, &[(leaf_a, k(200)), (leaf_b, k(100))], leaf_c)
        .expect("damaged tree still builds");
    let tree = BTree::at(&pool, root);
    let err = tree
        .check()
        .expect_err("separators out of order are damage");
    assert!(
        err.contains("separators out of order at cell 1"),
        "unexpected message: {err}"
    );
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's XX001 poisons nothing"
    );
}

/// A page reached twice (card A-4a-B's rework; A-4a-B-F1 (e); S-STORE §6.1:
/// every page reachable exactly once): the root's two cells name one keyless
/// leaf, so no key rule can reject the tree. `pages()` is the same walk
/// without the rules, and reaches no page twice either.
#[test]
fn check_rejects_page_reached_twice() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let twice = build(&pool, &build_leaf(&[]).expect("a leaf's shape")).expect("leaf built");
    let right = build(&pool, &build_leaf(&[150]).expect("a leaf's shape")).expect("leaf built");
    let root = build_inner_over(&pool, &[(twice, k(50)), (twice, k(100))], right)
        .expect("damaged tree still builds");
    let tree = BTree::at(&pool, root);
    let err = tree.check().expect_err("a page reached twice is damage");
    assert!(
        err.contains("is reachable more than once"),
        "unexpected message: {err}"
    );
    let said = tree
        .pages()
        .expect_err("pages() reaches no page twice either");
    assert!(
        format!("{said:?}").contains("is reachable more than once"),
        "unexpected message: {said:?}"
    );
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's XX001 poisons nothing"
    );
}

/// Leaves at two depths (card A-4a-B's rework; A-4a-B-F1 (e); S-STORE §6.1:
/// all leaves at one depth): the root's left child is a leaf and its
/// right-most child an inner page over two leaves. Every key fits the window
/// the separators around it describe.
///
/// ```text
/// root (bounds open):        cell (leaf0, 50), right = inner
/// inner (bounds [50, +inf)): cell (leaf1, 80), right = leaf2
/// leaf0: 10, 20              depth 1
/// leaf1: 60, 70              depth 3
/// leaf2: 90                  depth 3
/// ```
#[test]
fn check_rejects_leaves_at_two_depths() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let inner = build_inner(
        vec![build_leaf(&[60, 70]).expect("a leaf's shape")],
        &[80],
        build_leaf(&[90]).expect("a leaf's shape"),
    )
    .expect("the inner page's shape");
    let shape = build_inner(
        vec![build_leaf(&[10, 20]).expect("a leaf's shape")],
        &[50],
        inner,
    )
    .expect("the damaged tree's shape");
    let root = build(&pool, &shape).expect("damaged tree still builds");
    let tree = BTree::at(&pool, root);
    let err = tree.check().expect_err("leaves at two depths are damage");
    assert!(
        err.contains("leaves at different depths"),
        "unexpected message: {err}"
    );
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's XX001 poisons nothing"
    );
}

/// An inner page with no cell is legal (card A-4b, Work 3, in place of the
/// empty-inner-page rule of card A-4a-B's rework; S-STORE §6.3: the root is
/// "an inner page with one child" before its collapse; §6.5: a redistribute
/// "can always run" and leaves a two-child non-root page one child; §11
/// exempts "the rightmost child of each inner page" at any size): a root
/// with no cell and one leaf as its right-most child. `check()` accepts it:
/// `height` 2 and `pages` 2, the leaf's key answers, nothing poisoned.
/// Mutant CHECK-ONE-CHILD-REFUSED (the rule as it was).
#[test]
fn check_accepts_a_one_child_inner_page() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let leaf = build(&pool, &build_leaf(&[10]).expect("a leaf's shape")).expect("leaf built");
    let root = build_inner_over(&pool, &[], leaf).expect("the one-child root builds");
    let tree = BTree::at(&pool, root);
    let stats = tree
        .check()
        .expect("an inner page with one child passes check");
    assert_eq!(
        (stats.height, stats.pages),
        (2, 2),
        "the root and its one leaf"
    );
    assert_eq!(
        tree.get(&k(10)).expect("a get"),
        Some(v().expect("a value")),
        "the leaf's key answers"
    );
    assert_eq!(pool.poison().class(), None, "nothing poisoned");
}

/// A null child (card A-4b, Work 3; S-STORE §1: LPID 0 is null; §6.1): the
/// same root with its right-child field set to 0 (`page::set_right_child`).
/// The walk pushes the right-most child with the page's own bounds and
/// refuses the null name; `check()` is an error naming LPID 0, and nothing
/// is poisoned.
#[test]
fn check_rejects_inner_child_lpid_zero() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let leaf = build(&pool, &build_leaf(&[10]).expect("a leaf's shape")).expect("leaf built");
    let root = build_inner_over(&pool, &[], leaf).expect("the one-child root builds");
    rewrite(&pool, root, |g| {
        page::set_right_child(g, nucleus_store::PageId(0))
    })
    .expect("the right-most child set to LPID 0");
    let tree = BTree::at(&pool, root);
    let err = tree.check().expect_err("a null child is damage");
    assert!(err.contains("LPID 0"), "unexpected message: {err}");
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's XX001 poisons nothing"
    );
}

/// Make slot 1 of leaf `x` name slot 0's bytes (card A-4a-B's rework): two
/// slots over one span.
fn alias_slot1_to_slot0(pool: &Pool<btree_support::TreeFile>, x: u64) -> Result<(), StoreError> {
    rewrite(pool, x, |g| {
        let (off, len) = page::slot(g, 0)?;
        let off = u16::try_from(off).map_err(|_| invalid("a cell offset past u16"))?;
        let len = u16::try_from(len).map_err(|_| invalid("a cell length past u16"))?;
        // Slot `i` is `(offset u16, len u16)` after the header.
        let at = page::HEADER + page::SLOT;
        g.get_mut(at..at + 2)
            .ok_or_else(|| invalid("slot 1's offset bytes"))?
            .copy_from_slice(&off.to_le_bytes());
        g.get_mut(at + 2..at + 4)
            .ok_or_else(|| invalid("slot 1's length bytes"))?
            .copy_from_slice(&len.to_le_bytes());
        Ok(())
    })
}

/// Overlapping cells (card A-4a-B's rework; A-4a-B-F1 (e); S-STORE §3.1's
/// layout: cells never overlap): a leaf root of two cells whose second slot
/// names the first cell's bytes.
#[test]
fn check_rejects_overlapping_cells() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let root =
        build(&pool, &build_leaf(&[10, 20]).expect("a leaf's shape")).expect("the leaf built");
    alias_slot1_to_slot0(&pool, root).expect("slot 1 names cell 0");
    let tree = BTree::at(&pool, root);
    let err = tree.check().expect_err("overlapping cells are damage");
    assert!(err.contains("overlaps"), "unexpected message: {err}");
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's XX001 poisons nothing"
    );
}

/// A leaf key at or above the leaf's `hi` (card A-4a-B's rework; A-4a-B-F1
/// (e); S-STORE §6.1: "Every key below child `i` lies in `[sep(i−1), sep(i))`"):
/// the left-most leaf, whose window is `(-inf, 50)`, holds 50, which is at
/// the bound, and in a second tree 60, above it. Each is the tree's one
/// damage.
#[test]
fn check_rejects_key_at_or_above_leaf_bound() {
    for extra in [50u64, 60] {
        let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
        let shape =
            three_level_knobs(&[10, 20, 30, 40, extra], &[]).expect("the damaged tree's shape");
        let root = build(&pool, &shape).expect("damaged tree still builds");
        let tree = BTree::at(&pool, root);
        let err = tree
            .check()
            .expect_err("a leaf key at or above its bound is damage");
        assert!(
            err.contains("key above the subtree bound"),
            "extra key {extra}: unexpected message: {err}"
        );
        assert_eq!(
            pool.poison().class(),
            None,
            "a client read's XX001 poisons nothing"
        );
    }
}

/// A key at or above the right-most child's inherited `hi` (card A-4a-B's
/// rework; A-4a-B-F1 (e); S-STORE §6.1: an inner page's right-most child
/// keeps the page's own `hi`): inner page A's bounds are `(-inf, 100)`, so
/// its right-most leaf's are `[75, 100)`; the leaf holds 100, at the bound,
/// and in a second tree 150, above it. Each is the tree's one damage.
#[test]
fn check_rejects_key_above_rightmost_inherited_bound() {
    for keys in [vec![100u64], vec![150]] {
        let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
        let shape = three_level_knobs(&[10, 20, 30, 40], &keys).expect("the damaged tree's shape");
        let root = build(&pool, &shape).expect("damaged tree still builds");
        let tree = BTree::at(&pool, root);
        let err = tree
            .check()
            .expect_err("a key above the right-most child's bound is damage");
        assert!(
            err.contains("key above the subtree bound"),
            "leaf2 holding {keys:?}: unexpected message: {err}"
        );
        assert_eq!(
            pool.poison().class(),
            None,
            "a client read's XX001 poisons nothing"
        );
    }
}
