//! The split plan (card A-4a-C, Work 5; S-STORE §6.4 "Split", §6.3 "Root
//! split", §6.2's coupling, §5.4's reservation term): on owned copies of the
//! retained path, so the decision cannot drift from the code that executes
//! it (the seed's T-ATOMIC fit test, generalised).
//!
//! Invariants owned here:
//! - **The leaf's split point** (§6.4 "Split-point preference": a leaf split
//!   "should prefer a group boundary within the middle third of the page";
//!   P-SPLIT; open point OP-C1): over the leaf's cells minus the prune's
//!   marks plus the new cell, in key order, the byte-balanced point (least
//!   `|left − right|` of costs, ties to the left), unless a group boundary
//!   lies in the preference window, split points whose left share of the cost
//!   lies in `[⌈T/3⌉, ⌊2T/3⌋]` and that leave each half room for one more
//!   maximum-size cell, in which case the boundary nearest the byte midpoint,
//!   ties to the left. Tests `split_prefers_group_boundary`,
//!   `split_orders_exhaustive`; mutants SPLIT-IGNORES-GROUPS.
//! - **P-SEPARATOR** (§6.4: "the shortest byte string `s` with `last(left) <
//!   s ≤ first(right)`", which "may include ts bytes"): `s1` is
//!   [`page::shortest_separator`] of the cells either side of the point, and
//!   the execution refuses a leaf split whose separator differs. Tests
//!   `split_separator_shortest`, `split_orders_exhaustive`; mutants
//!   SEP-NOT-SHORTEST, SPLIT-OFF-BY-ONE.
//! - **The cascade** (§6.2: a retained top page that is not the root "was
//!   safe", so it absorbs a separator of at most `K_MAX` bytes; T-COUPLING:
//!   "a split never reaches past its retained path"): each retained ancestor
//!   takes its child's separator change, as the seed's `propagate_split` made
//!   it, and [`page::inner_rebuild`] on an owned copy says whether it fits;
//!   a page that does not fit splits by [`page::inner_split_list`] and its
//!   middle separator goes up. A cascade that must split the top retained
//!   page splits the root only if that page is the root, and is otherwise an
//!   engine invariant violation. Test `split_without_retained_ancestor_refused`
//!   (A-0-F4: the structure, not a message); mutants G-ERR-AS-ROOT,
//!   COUPLING-EARLY-RELEASE.
//! - **I-ROOT-STABLE's split half** (§6.3: "move the root's cells into two
//!   new pages and rewrite the root as an inner page with two children"): the
//!   plan counts two new pages for a root split, in LPID order after every
//!   other. Test `row_i_root_stable`; mutants ROOT-MOVES, ROOT-RESERVE-ONE.
//! - **The reservation is exact** (§6.4 "Atomicity": "Every page it needs is
//!   reserved before the first mutation"; open point OP-C2): `new_pages` is
//!   the non-root pages that split plus two for the root, one per page the
//!   execution links. Tests `split_boundaries_every_page_size`,
//!   `tree_model_exact` (`leak_check`); mutants RESERVE-OVER,
//!   SPLIT-RESERVE-ALWAYS.
//! - **The height bound's split half** (§5.4: "An operation whose reservation
//!   includes a root split of a tree of `H` levels raises 53200 before its
//!   first mutation"): the plan tells whether it splits the root and the
//!   tree's height, and `write.rs` checks it after `PlanReady` fires. Test
//!   `t_height_bound`; mutant HEIGHT-SPLIT-UNCHECKED.

use nucleus_env::File;

use super::op::{Held, internal};
use crate::entry;
use crate::page::{self, Body, PageKind};
use crate::store::{PageId, StoreError};
use crate::sync::Primitives;

/// A leaf's cells, each its entry key and entry value owned.
pub(crate) type Cells = Vec<(Vec<u8>, Vec<u8>)>;

/// An inner page's cells, each a child and its separator, as
/// [`page::inner_rebuild`] and [`page::inner_split_list`] take a list.
pub(crate) type InnerCells = Vec<(PageId, Vec<u8>)>;

/// The LPID a plan gives a page it does not allocate (its LPID comes at L7):
/// one no page has (§1: LPID 0 is null, and no page is `u64::MAX`).
const UNALLOCATED: u64 = u64::MAX;

/// The plan of one insert's split: what every level does and how many pages
/// it needs (card A-4a-C, Work 5, step 4).
#[derive(Debug)]
pub(crate) struct Plan {
    /// The leaf's split.
    pub(crate) leaf: LeafSplit,
    /// The retained ancestors that change, bottom-up from the leaf's parent:
    /// each absorbs its child's separator change, or splits.
    pub(crate) levels: Vec<Level>,
    /// The kinds of the new pages, in the order their LPIDs are taken: the
    /// leaf's right page first, then each splitting ancestor's right page,
    /// the root's two pages last.
    pub(crate) kinds: Vec<PageKind>,
    /// How many pages the split creates.
    pub(crate) new_pages: usize,
    /// Whether the root splits (§6.3).
    pub(crate) root_split: bool,
    /// The tree's height before the split: the leaf's depth.
    pub(crate) height: u32,
}

/// The leaf's split (Work 5, step 1).
#[derive(Debug)]
pub(crate) struct LeafSplit {
    /// How many cells, of the leaf's cells minus the marked ones plus the new
    /// one in key order, stay on the leaf.
    pub(crate) m: usize,
    /// The separator between the halves: the shortest one (§6.4).
    pub(crate) s1: Vec<u8>,
}

/// What one retained ancestor does (Work 5, step 2).
#[derive(Debug)]
pub(crate) struct Level {
    /// The page's index in the latched path.
    pub(crate) at: usize,
    /// Whether the page absorbs its child's separator change.
    pub(crate) absorbs: bool,
    /// When it splits: the separator that moves up to its parent, or into
    /// the rewritten root.
    pub(crate) up: Option<Vec<u8>>,
}

/// The leaf's split point and separator (Work 5, step 1) over `cells`, the
/// leaf's cells minus the marked ones plus the new one in key order: the
/// byte-balanced point (least `|left − right|` of the costs
/// [`page::leaf_cell_cost`] gives, ties to the left), unless a group boundary
/// ([`entry::same_group`] false) lies in the preference window, in which case
/// the boundary nearest the byte midpoint, ties to the left. The window holds
/// the split points whose left share of the total cost `T` lies in
/// `[⌈T/3⌉, ⌊2T/3⌋]` and that leave each half room for one more
/// maximum-size cell (`page::max_leaf_cost` of a page of `page_size` bytes).
/// The separator is [`page::shortest_separator`] of the cells either side.
pub(crate) fn leaf_point(cells: &Cells, page_size: usize) -> Result<(usize, Vec<u8>), StoreError> {
    let n = cells.len();
    if n < 2 {
        return Err(internal(
            "a leaf split needs two cells or more (S-STORE §6.4)",
        ));
    }
    let mut costs: Vec<usize> = Vec::with_capacity(n);
    for (k, v) in cells {
        costs.push(page::leaf_cell_cost(k.len(), v.len())?);
    }
    let total = costs.iter().try_fold(0usize, |sum, c| sum.checked_add(*c));
    let Some(total) = total else {
        return Err(internal(
            "a leaf's cells cost more bytes than a usize names",
        ));
    };
    // The cost of the `m` first cells.
    let left = |m: usize| costs.iter().take(m).sum::<usize>();
    // The byte-balanced point.
    let (mut balanced, mut best) = (1usize, usize::MAX);
    for m in 1..n {
        let diff = left(m).abs_diff(total - left(m));
        if diff < best {
            best = diff;
            balanced = m;
        }
    }
    // The preference window: §6.4's middle third, and P-SPLIT's room.
    let third_lo = total.div_ceil(3);
    let third_hi = total.saturating_mul(2) / 3;
    let usable = page::usable(page_size);
    let room = page::max_leaf_cost(page_size);
    let in_window = |m: usize| {
        let l = left(m);
        let r = total - l;
        third_lo <= l
            && l <= third_hi
            && l.saturating_add(room) <= usable
            && r.saturating_add(room) <= usable
    };
    // A group boundary in the window, nearest the byte midpoint (twice the
    // distance is `|2·left − T|`, which keeps the order), ties to the left.
    let (mut chosen, mut nearest) = (balanced, usize::MAX);
    for m in 1..n {
        let (Some(before), Some(after)) = (cells.get(m - 1), cells.get(m)) else {
            return Err(internal("a leaf split point names no cell"));
        };
        if in_window(m) && !entry::same_group(&before.0, &after.0) {
            let diff = left(m).saturating_mul(2).abs_diff(total);
            if diff < nearest {
                nearest = diff;
                chosen = m;
            }
        }
    }
    let (Some(before), Some(after)) = (cells.get(chosen.wrapping_sub(1)), cells.get(chosen)) else {
        return Err(internal("a leaf split point names no cell"));
    };
    let s1 = page::shortest_separator(&before.0, &after.0)?;
    Ok((chosen, s1))
}

/// The cells a parent holds after its child `child` split into `(child,
/// new)` at separator `sep` (Work 5, step 2: "the separator change the seed's
/// `propagate_split` made"): a right-most child becomes an ordinary cell
/// `(child, sep)` and `new` the right-most child; otherwise the child's cell
/// takes `sep` and `(new, old bound)` follows it. `buf` is the parent as
/// [`page::inner_cell`] reads it. The same function runs at the plan, on an
/// owned copy with [`UNALLOCATED`] for `new`, and at the execution, on the
/// page.
pub(crate) fn separator_change(
    buf: &[u8],
    child: u64,
    new: u64,
    sep: &[u8],
) -> Result<(InnerCells, PageId), StoreError> {
    let rightmost = page::right_child(buf)?;
    let body = Body::parse(buf)?;
    let nslots = body.header().nslots;
    let mut list: InnerCells = Vec::with_capacity(nslots);
    for i in 0..nslots {
        let (c, s) = body.inner_cell(i)?;
        list.push((c, s.to_vec()));
    }
    if rightmost.0 == child {
        list.push((PageId(child), sep.to_vec()));
        return Ok((list, PageId(new)));
    }
    let at = list
        .iter()
        .position(|(c, _)| c.0 == child)
        .ok_or_else(|| StoreError::Internal(format!("a parent holds no cell for child {child}")))?;
    let old = list
        .get(at)
        .map(|(_, s)| s.clone())
        .ok_or_else(|| StoreError::Internal(format!("a parent holds no cell {at}")))?;
    if let Some(cell) = list.get_mut(at) {
        cell.1 = sep.to_vec();
    }
    list.insert(at.saturating_add(1), (PageId(new), old));
    Ok((list, rightmost))
}

/// Make the plan (card A-4a-C, Work 5) for inserting `(key, value)` into
/// the leaf `path` ends with, whose prune marks are `marks`: the leaf splits
/// at [`leaf_point`]'s point, the cascade goes up through the retained
/// ancestors on owned copies, and a cascade past the top retained page splits
/// the root, or is refused.
pub(crate) fn make<H: File, P: Primitives>(
    path: &[Held<'_, H, P>],
    key: &[u8],
    value: &[u8],
    marks: &[usize],
) -> Result<Plan, StoreError> {
    let leaf = path
        .last()
        .ok_or_else(|| internal("the writer's path holds no leaf"))?;
    let page_size = leaf.page.len();
    // 1. The leaf, on an owned copy: its cells minus the marked ones, plus
    //    the new cell in key order.
    let mut copy = leaf.page.to_vec();
    for &i in marks.iter().rev() {
        page::leaf_remove(&mut copy, i)?;
    }
    let pos = match page::leaf_find(&copy, key)? {
        Ok(_) => return Err(internal("the leaf holds the key the plan inserts")),
        Err(pos) => pos,
    };
    let mut cells = leaf_cells(&copy)?;
    if pos > cells.len() {
        return Err(internal("the leaf's insertion position names no cell"));
    }
    cells.insert(pos, (key.to_vec(), value.to_vec()));
    let (m, s1) = leaf_point(&cells, page_size)?;
    let mut plan = Plan {
        leaf: LeafSplit { m, s1 },
        levels: Vec::new(),
        kinds: Vec::new(),
        new_pages: 0,
        root_split: false,
        height: leaf.depth,
    };
    if leaf.depth == 1 {
        // The leaf is the root: §6.3's root split, two new pages.
        plan.kinds.push(PageKind::Leaf);
        plan.kinds.push(PageKind::Leaf);
        plan.root_split = true;
    } else if path.len() == 1 {
        // 3. Past the retained path: the leaf's parent is not retained
        // (the test hook's shape, or a coupling bug), and no page above
        // the leaf can be changed.
        return Err(internal(
            "T-COUPLING: a split reached a page with no retained parent (S-STORE §6.2)",
        ));
    } else {
        plan.kinds.push(PageKind::Leaf);
        // 2. Upward: each retained ancestor from the leaf's parent, with
        //    its child's separator change.
        let mut child = (leaf.lpid, UNALLOCATED, plan.leaf.s1.clone());
        let mut at = path.len() - 2;
        loop {
            let page = path
                .get(at)
                .ok_or_else(|| internal("the writer's path names no ancestor"))?;
            let (list, rightmost) = separator_change(&page.page, child.0, child.1, &child.2)?;
            let mut copy = page.page.to_vec();
            if page::inner_rebuild(&mut copy, &list, rightmost)? {
                plan.levels.push(Level {
                    at,
                    absorbs: true,
                    up: None,
                });
                break;
            }
            let mut right = vec![0u8; page_size];
            let up = page::inner_split_list(&mut copy, &mut right, &list, rightmost)?;
            plan.levels.push(Level {
                at,
                absorbs: false,
                up: Some(up.clone()),
            });
            if page.depth == 1 {
                // The root splits (§6.3): two new pages, the last taken.
                plan.kinds.push(PageKind::Inner);
                plan.kinds.push(PageKind::Inner);
                plan.root_split = true;
                break;
            }
            // 3. Past the retained path.
            if at == 0 {
                return Err(internal(
                    "T-COUPLING: a split reached a page with no retained parent (S-STORE §6.2)",
                ));
            }
            plan.kinds.push(PageKind::Inner);
            child = (page.lpid, UNALLOCATED, up);
            at -= 1;
        }
    }
    // 4. The reservation term (§5.4).
    plan.new_pages = plan.kinds.len();
    Ok(plan)
}

/// The cells of a leaf page, in slot order.
fn leaf_cells(buf: &[u8]) -> Result<Cells, StoreError> {
    let body = Body::parse(buf)?;
    let nslots = body.header().nslots;
    let mut cells: Cells = Vec::with_capacity(nslots);
    for i in 0..nslots {
        let (k, v) = body.leaf_cell(i)?;
        cells.push((k.to_vec(), v.to_vec()));
    }
    Ok(cells)
}
