//! The pack step of S-STORE §6.5 and the root collapse of §6.3 (card A-4b,
//! Work 5): `pack(P, L, R)` as one gated operation's step, planned on owned
//! copies of the three pages and applied under their exclusive latches, and
//! the collapse that follows a merge leaving the root one child. The
//! `test-hooks` entry `BTree::pack_for_tests` runs a step on its own. Card
//! A-4b-B adds §10.4's traversal, the cascade and the skip count, and calls
//! [`step`] and [`collapse`] as this card's `delete` does; card B-3 the
//! sweep.
//!
//! Invariants owned here:
//! - **I-PACK** (§6.5: "The step preserves the multiset of entries, I-TREE
//!   and every key's subtree bound"; "merge iff it fits in `F_PACK·U`";
//!   "never splits"; §15: "entries preserved"): the plan, a pure function
//!   over the bytes of `P`, `L` and `R`, answers one of the three outcomes
//!   of §6.5 and the cell list each page will hold, and [`apply`] rebuilds
//!   each page from its list, so no cell is lost, none is duplicated and no
//!   page is past the budget. A merge moves all of `R` into `L`, an inner
//!   merge pulling `P`'s separator down between the two runs of cells; a
//!   redistribute moves the longest prefix of `R`'s cells that keeps `L`
//!   within the budget, and for inner pages `k` children through `P`'s
//!   separator. `F_PACK` is 85/100, rounded down. Tests `row_i_pack_leaf`,
//!   `row_i_pack_inner`, `tree_model_exact_delete`; mutants PACK-DROP-LAST,
//!   PACK-OVERFILL, MERGE-INNER-NO-SEP, MERGE-KEEPS-LEFT-SEP.
//! - **I-TREE after a redistribute** (§6.5: "Replace the separator in `P`
//!   with a new shortest separator"; "`R`'s `k`-th separator rises into `P`
//!   in its place"): `P`'s cell takes the shortest separator between the two
//!   new lists for leaves, `R`'s `k`-th separator for inner pages. Tests
//!   `row_i_pack_leaf`, `tree_model_exact_delete`; mutant PACK-SEP-STALE.
//! - **The parent-overflow skip** (§6.5 "Parent-overflow skip": "A
//!   redistribute whose new separator is longer than the old one by more
//!   than `P`'s free space is **skipped** instead, and nothing changes. A
//!   pack step never splits"): the plan tries the new separator on a copy of
//!   `P` through [`page::inner_replace_sep`]; its `false` is `Skipped`, and
//!   [`apply`] then writes nothing. The caller counts the skip (card
//!   A-4b-B). Test `pack_skip_changes_nothing`; mutant SKIP-APPLIED.
//! - **I-ROOT-STABLE's collapse half** (§6.3: "Root collapse: when the root
//!   is an inner page with one child, copy the child's content into the root
//!   and free the child"; "A tree's root LPID is fixed when the tree is
//!   created and never changes"): a merge that leaves the root no cell is
//!   followed by [`collapse`], which rewrites the root under its own LPID
//!   from the merged page's cells and frees that page. Tests
//!   `row_i_root_stable_collapse`, `row_i_lpid_exact_s2`,
//!   `tree_model_exact_delete`; mutants ROOT-MOVES (its collapse form),
//!   COLLAPSE-KEEPS-CHILD.
//! - **I-LINK-ATOMIC, the step's half** (§5.6: "An LPID becomes mapped in
//!   the same gated operation that inserts its first reference, and unmapped
//!   in the same gated operation that removes its last, after removing
//!   it"): the merged page is freed by [`free::lpid`] in this operation,
//!   after `P` no longer names it. Tests `row_i_lpid_exact_s2`,
//!   `tree_model_exact_delete`; mutant LEAK-ON-PACK.
//! - **The restart rule** (§5.6 "Restart": "An operation restarts only
//!   before its first mutation"; "the MapLeaf of each clean page it will
//!   dirty" is pinned before it): [`step`] pins the MapLeafs of every page
//!   the plan changes or frees before `PackReady` and before the caller's
//!   removal, and a cold one restarts; from the removal on no restart is
//!   made. Tests `t_delete_pins_freed_mapleaf_first`,
//!   `t_free_in_the_pack_s_operation`; mutant DELETE-RESTART-AFTER-MUTATION.
//! - **One mutation entry point** (§5.6; `write.rs`'s `mutate`, card A-7a):
//!   every page the step changes, and the page it frees (`free.rs`'s F1),
//!   goes through `mutate` before its first changed byte. Tests
//!   `free_after_flip_copies_the_page`, `delete_removes_and_absent_is_nothing`;
//!   mutant FREE-SKIPS-WRITE-GUARD.
//! - **The latch order** (§6.5's preconditions: "`P` is an inner page; `L`
//!   and `R` are adjacent children of `P`, with `R` immediately right of
//!   `L`; all three are pinned and resident ..., and exclusively latched in
//!   the order `P`, `L`, `R`"; §6.2): the step takes the three pages as
//!   indexes into the operation's latched path, in that order, and checks
//!   that `P` names `L` and, after it, `R`; an inner child of the path that
//!   is not `P`'s cell's child, or a right page that is not the next child,
//!   is an engine invariant violation. Tests `row_i_pack_leaf`,
//!   `row_i_pack_inner`.
//! - **`used` and the budget** (§1: "`used(p)` = the bytes of p's live cells
//!   plus its slot array"; §6.5's `F_PACK·U` and `U/4`; card A-4b's SF-4,
//!   the rounding unstated, is down): [`used`] is the page's slot and cell
//!   bytes, [`budget`] `⌊85·U/100⌋` and [`quarter`] `⌊U/4⌋`, over
//!   [`page::usable`], so that the fit tests of the plan and the tests'
//!   oracles, which write §6.5's text over `page::usable` themselves, agree
//!   without sharing code. Tests `row_i_pack_leaf`, `row_i_pack_inner`
//!   (`merge iff it fits` at the boundary).

use nucleus_env::File;

use super::free;
use super::op::{Cause, Held, Op, Progress, internal};
use super::plan::{Cells as LeafCells, InnerCells};
#[cfg(feature = "test-hooks")]
use super::roots::{Root, Rooted};
#[cfg(feature = "test-hooks")]
use super::write::descend;
use super::write::{drift, mutate, pin_mapleafs};
use super::{Events, PackOutcome, fire};
use crate::buf::HeldPage;
#[cfg(feature = "test-hooks")]
use crate::buf::Pool;
use crate::page::{self, Body, PageKind};
use crate::store::{PageId, StoreError};
use crate::sync::Primitives;

/// `F_PACK` (§6.5: "`F_PACK = 0.85` ... an engine constant, not a format
/// field"), as the two whole numbers the budget is multiplied by and
/// divided by: `usable × 85 / 100`, rounded down.
const F_PACK_OVER: usize = 85;
const F_PACK_UNDER: usize = 100;

/// `used(p)` (S-STORE §1: "the bytes of p's live cells plus its slot array";
/// card A-4b, Notes Q2): the page's usable bytes less what is free and what
/// is holes, so the slots' and the cells' bytes, 0 for an empty page. The
/// B+tree header itself is not counted: with it, a full page would pass `U`.
///
/// # Errors
/// [`StoreError::Corrupt`] as [`page::header`], [`page::free_bytes`] and
/// [`page::hole_bytes`] give it for bytes that are not a Leaf or Inner page.
pub(super) fn used(buf: &[u8]) -> Result<usize, StoreError> {
    Ok(page::usable(buf.len())
        .saturating_sub(page::free_bytes(buf)?)
        .saturating_sub(page::hole_bytes(buf)?))
}

/// `F_PACK·U` of a page of `len` bytes (§6.5; SF-4): `⌊85 × usable / 100⌋`,
/// 3444 at 4096 bytes.
pub(super) fn budget(len: usize) -> usize {
    page::usable(len).saturating_mul(F_PACK_OVER) / F_PACK_UNDER
}

/// `U/4` of a page of `len` bytes (§6.5 "when `used < U/4`"; §11), rounded
/// down: 1013 at 4096 bytes. "Under `U/4`" is `used < quarter`.
pub(super) fn quarter(len: usize) -> usize {
    page::usable(len) / 4
}

/// The three pages of one pack step (§6.5's `P`, `L`, `R`), each by its
/// index in the operation's latched path, which holds them in the order
/// `P`, `L`, `R` from [`step`]'s caller.
#[derive(Debug, Clone, Copy)]
pub(super) struct Sides {
    /// The parent `P`.
    pub p: usize,
    /// The left page `L`.
    pub l: usize,
    /// The right page `R`, which a merge frees.
    pub r: usize,
}

/// The cells a page holds once the step is applied: what the plan names for
/// `L` and `R`, and what [`apply`] and [`collapse`] rebuild a page from.
pub(super) enum Cells {
    /// A leaf's cells, in key order.
    Leaf(LeafCells),
    /// An inner page's cells, in separator order, and its right-most child.
    Inner(InnerCells, PageId),
}

/// What the step does to `P`.
pub(super) enum Parent {
    /// Nothing: `Full` or `Skipped`.
    Keep,
    /// The merge (§6.5: "Remove `R`'s separator and child pointer from
    /// `P`", which in this layout is `L`'s cell: the separator between the
    /// two pages lives in the cell whose child is the left one): the cells
    /// without it, the slot after it naming the merged page `L`, and the
    /// right-most child, which is `L` when the merged cell was the last.
    Without {
        /// `P`'s cells after the merge.
        cells: InnerCells,
        /// `P`'s right-most child after the merge.
        right: PageId,
    },
    /// The redistribute: the cell `at` takes the separator `sep`.
    Separator {
        /// The cell of `P` that names `L`.
        at: usize,
        /// The new separator.
        sep: Vec<u8>,
    },
}

/// What one pack step will do: [`make`]'s answer, all of it decided on
/// owned copies before any page is touched.
pub(super) struct Plan {
    /// The outcome (§6.5's three).
    pub outcome: PackOutcome,
    /// What `P` takes.
    pub parent: Parent,
    /// `L`'s cells after the step; `None` when `L` does not change.
    pub l: Option<Cells>,
    /// `R`'s cells after the step; `None` when `R` is merged away or does
    /// not change.
    pub r: Option<Cells>,
    /// Whether the root collapses after the merge (§6.3): `P` is the tree's
    /// root and the merge leaves it no cell.
    pub collapse: bool,
}

/// A page-parsing error of the plan, named as the pack's.
fn damage(what: &str, e: StoreError) -> StoreError {
    StoreError::Corrupt(format!("the pack step, {what}: {e}"))
}

/// A leaf's cells, each owned.
fn leaf_cells(buf: &[u8]) -> Result<LeafCells, StoreError> {
    let body = Body::parse(buf).map_err(|e| damage("a leaf", e))?;
    let nslots = body.header().nslots;
    let mut cells = Vec::with_capacity(nslots);
    for i in 0..nslots {
        let (key, value) = body.leaf_cell(i).map_err(|e| damage("a leaf", e))?;
        cells.push((key.to_vec(), value.to_vec()));
    }
    Ok(cells)
}

/// An inner page's cells, each owned, and its right-most child.
fn inner_cells(buf: &[u8]) -> Result<(InnerCells, PageId), StoreError> {
    let body = Body::parse(buf).map_err(|e| damage("an inner page", e))?;
    let h = body.header();
    let mut cells = Vec::with_capacity(h.nslots);
    for i in 0..h.nslots {
        let (child, sep) = body.inner_cell(i).map_err(|e| damage("an inner page", e))?;
        cells.push((child, sep.to_vec()));
    }
    Ok((cells, h.right_child))
}

/// `P` after a merge of its child `i`'s page with the next one, into the
/// page `merged` (§6.5: "Remove `R`'s separator and child pointer from
/// `P`"): the cells without `i`'s, the cell after it (was cell `i + 1`'s)
/// naming `merged`, and `merged` as the right-most child when there was no
/// cell after it. `n` is `P`'s cell count and `right` its right-most child.
fn parent_after_merge(
    p: &[u8],
    i: usize,
    n: usize,
    right: PageId,
    merged: PageId,
) -> Result<(InnerCells, PageId), StoreError> {
    let body = Body::parse(p).map_err(|e| damage("the parent", e))?;
    let mut cells: InnerCells = Vec::with_capacity(n.saturating_sub(1));
    for j in 0..n {
        if j < i || j > i.saturating_add(1) {
            let (child, sep) = body.inner_cell(j).map_err(|e| damage("the parent", e))?;
            cells.push((child, sep.to_vec()));
        }
    }
    if i.saturating_add(1) < n {
        let (_, sep) = body
            .inner_cell(i.saturating_add(1))
            .map_err(|e| damage("the parent", e))?;
        cells.insert(i, (merged, sep.to_vec()));
        Ok((cells, right))
    } else {
        Ok((cells, merged))
    }
}

/// The plan of one pack step (card A-4b, Work 5): a pure function of the
/// bytes of `P`, `L` and `R` (the caller's owned copies, the caller's
/// removals already made on them), the LPIDs of `L` and `R`, and whether `P`
/// is the tree's root. It changes nothing. `i` is the index of `L`'s cell in
/// `P` and `sepP` that cell's separator; `R` must be the child after `L`.
///
/// With `F_PACK = 0.85` (§6.5), by the kind of `L` and `R`, which must be
/// one:
///
/// | | Leaves | Inner pages |
/// |---|---|---|
/// | Merge iff | `used(L) + used(R) ≤ budget` | `used(L) + used(R) + 14 + len(sepP) ≤ budget` |
/// | `L` after a merge | `L`'s cells, then `R`'s | `L`'s cells, then `(L's right child, sepP)`, then `R`'s cells; right child `R`'s |
/// | The cells that can enter `L` | `R`'s, in order | `(L's right child, sepP)`, then `R`'s first `k − 1` cells in order |
/// | Redistribute `k` | the longest prefix with `used(L) ≤ budget` | the largest `k ≤ R`'s cell count with `used(L)` plus the costs of `sepP` and `R`'s first `k − 1` separators `≤ budget` |
/// | `L`, `R` after it | `L ++ R[..k]`; `R[k..]` | `L` gains those `k` cells, its right child is `R`'s `k`-th child; `R` loses its first `k` cells, its right child stays |
/// | `P`'s cell `i` | the shortest separator between `L`'s new last key and `R`'s new first | `R`'s `k`-th separator |
/// | Full | `k` = 0 | `k` = 0 |
///
/// `P` after a merge loses cell `i` and the slot after it names `L`, for
/// both kinds. A leaf redistribute never empties `R`, since all of `R`
/// fitting is the merge; an inner one may leave `R` its right child alone.
/// The new separator is tried by [`page::inner_replace_sep`] on a copy of
/// `P`: `false` is `Skipped`. `collapse` is true iff `P` is the root and the
/// merge leaves it no cell.
///
/// # Errors
///
/// [`StoreError::Corrupt`] (XX001) for bytes that are not tree pages, a `P`
/// that is not Inner, an `L` and an `R` of different kinds, or two leaves
/// whose keys do not order (a tree a correct engine never wrote, which the
/// caller's latches then hold until the mark); [`StoreError::Internal`]
/// (XX000) when `P` does not name `L` in a cell, or the child after `L` is
/// not `R`: the caller latched other pages, an engine bug.
pub(super) fn make(
    p: &[u8],
    l: &[u8],
    r: &[u8],
    l_lpid: u64,
    r_lpid: u64,
    p_is_root: bool,
) -> Result<Plan, StoreError> {
    let len = p.len();
    if l.len() != len || r.len() != len {
        return Err(internal(
            "the pack step's three pages are not of one size (S-STORE §6.5)",
        ));
    }
    let ph = page::header(p).map_err(|e| damage("the parent", e))?;
    if ph.kind != PageKind::Inner {
        return Err(StoreError::Corrupt(
            "the pack step's parent is not an Inner page (S-STORE §6.5: \"P is an inner page\")"
                .to_string(),
        ));
    }
    let lh = page::header(l).map_err(|e| damage("the left page", e))?;
    let rh = page::header(r).map_err(|e| damage("the right page", e))?;
    if lh.kind != rh.kind {
        return Err(StoreError::Corrupt(
            "the pack step's left and right pages are of different kinds (S-STORE §6.5)".into(),
        ));
    }
    let i = page::inner_child_index(p, PageId(l_lpid))
        .map_err(|e| damage("the parent", e))?
        .ok_or_else(|| internal("the pack step's left page is not a cell's child of its parent"))?;
    let after = if i.saturating_add(1) < ph.nslots {
        page::inner_cell(p, i.saturating_add(1))
            .map_err(|e| damage("the parent", e))?
            .0
            .0
    } else {
        ph.right_child.0
    };
    if after != r_lpid {
        return Err(internal(
            "the pack step's right page is not the child after its left page",
        ));
    }
    let fit = budget(len);
    let used_l = used(l)?;
    let used_r = used(r)?;
    let overflow = || StoreError::Invalid("the pack step's bytes passed usize".into());
    match lh.kind {
        PageKind::Leaf => {
            let lc = leaf_cells(l)?;
            let rc = leaf_cells(r)?;
            let both = used_l.checked_add(used_r).ok_or_else(overflow)?;
            if both <= fit {
                let (cells, right) =
                    parent_after_merge(p, i, ph.nslots, ph.right_child, PageId(l_lpid))?;
                let collapse = p_is_root && cells.is_empty();
                let mut all = lc;
                all.extend(rc);
                return Ok(Plan {
                    outcome: PackOutcome::Merged,
                    parent: Parent::Without { cells, right },
                    l: Some(Cells::Leaf(all)),
                    r: None,
                    collapse,
                });
            }
            // The longest prefix of `R`'s cells that keeps `used(L)` within
            // the budget.
            let mut k = 0usize;
            let mut acc = used_l;
            while let Some((key, value)) = rc.get(k) {
                let with = acc
                    .checked_add(page::leaf_cell_cost(key.len(), value.len())?)
                    .ok_or_else(overflow)?;
                if with > fit {
                    break;
                }
                acc = with;
                k = k.saturating_add(1);
            }
            if k == 0 {
                return Ok(Plan {
                    outcome: PackOutcome::Full,
                    parent: Parent::Keep,
                    l: None,
                    r: None,
                    collapse: false,
                });
            }
            let first_kept = rc.get(k).ok_or_else(|| {
                internal("a leaf redistribute empties its right page, which the merge was to take")
            })?;
            let mut l_new = lc;
            let moved = rc
                .get(..k)
                .ok_or_else(|| internal("a redistribute's prefix past its page"))?;
            let last_moved = moved
                .last()
                .ok_or_else(|| internal("a redistribute that moves no cell"))?;
            let sep = page::shortest_separator(&last_moved.0, &first_kept.0)
                .map_err(|e| damage("the leaves' new separator", e))?;
            let mut copy = p.to_vec();
            if !page::inner_replace_sep(&mut copy, i, &sep)
                .map_err(|e| damage("the parent's new separator", e))?
            {
                return Ok(Plan {
                    outcome: PackOutcome::Skipped,
                    parent: Parent::Keep,
                    l: None,
                    r: None,
                    collapse: false,
                });
            }
            l_new.extend(moved.iter().cloned());
            let kept = rc
                .get(k..)
                .ok_or_else(|| internal("a redistribute's suffix past its page"))?
                .to_vec();
            Ok(Plan {
                outcome: PackOutcome::Redistributed { moved: k },
                parent: Parent::Separator { at: i, sep },
                l: Some(Cells::Leaf(l_new)),
                r: Some(Cells::Leaf(kept)),
                collapse: false,
            })
        }
        PageKind::Inner => {
            let (lc, l_right) = inner_cells(l)?;
            let (rc, r_right) = inner_cells(r)?;
            let (_, sep_p) = page::inner_cell(p, i).map_err(|e| damage("the parent", e))?;
            let sep_p = sep_p.to_vec();
            let sep_cost = page::inner_cell_cost(sep_p.len())?;
            let all_three = used_l
                .checked_add(used_r)
                .and_then(|c| c.checked_add(sep_cost))
                .ok_or_else(overflow)?;
            if all_three <= fit {
                let (cells, right) =
                    parent_after_merge(p, i, ph.nslots, ph.right_child, PageId(l_lpid))?;
                let collapse = p_is_root && cells.is_empty();
                let mut all = lc;
                all.push((l_right, sep_p));
                all.extend(rc);
                return Ok(Plan {
                    outcome: PackOutcome::Merged,
                    parent: Parent::Without { cells, right },
                    l: Some(Cells::Inner(all, r_right)),
                    r: None,
                    collapse,
                });
            }
            // The largest `k ≤ R`'s cell count with `used(L)`, `sepP`'s cost
            // and `R`'s first `k − 1` separators within the budget.
            let mut k = 0usize;
            let mut acc = used_l.checked_add(sep_cost).ok_or_else(overflow)?;
            while k < rc.len() {
                if k >= 1 {
                    let before = rc
                        .get(k.saturating_sub(1))
                        .ok_or_else(|| internal("a separator past the right page"))?;
                    acc = acc
                        .checked_add(page::inner_cell_cost(before.1.len())?)
                        .ok_or_else(overflow)?;
                }
                if acc > fit {
                    break;
                }
                k = k.saturating_add(1);
            }
            if k == 0 {
                return Ok(Plan {
                    outcome: PackOutcome::Full,
                    parent: Parent::Keep,
                    l: None,
                    r: None,
                    collapse: false,
                });
            }
            // `R`'s `k`-th separator rises into `P`; the cell before it
            // names `R`'s `k`-th child, which becomes `L`'s right-most child.
            let riser = rc
                .get(k.saturating_sub(1))
                .ok_or_else(|| internal("a redistribute's separator past its page"))?;
            let sep = riser.1.clone();
            let mut copy = p.to_vec();
            if !page::inner_replace_sep(&mut copy, i, &sep)
                .map_err(|e| damage("the parent's new separator", e))?
            {
                return Ok(Plan {
                    outcome: PackOutcome::Skipped,
                    parent: Parent::Keep,
                    l: None,
                    r: None,
                    collapse: false,
                });
            }
            let mut l_new = lc;
            l_new.push((l_right, sep_p));
            let through = rc
                .get(..k.saturating_sub(1))
                .ok_or_else(|| internal("a redistribute's prefix past its page"))?;
            l_new.extend(through.iter().cloned());
            let kept = rc
                .get(k..)
                .ok_or_else(|| internal("a redistribute's suffix past its page"))?
                .to_vec();
            Ok(Plan {
                outcome: PackOutcome::Redistributed { moved: k },
                parent: Parent::Separator { at: i, sep },
                l: Some(Cells::Inner(l_new, riser.0)),
                r: Some(Cells::Inner(kept, r_right)),
                collapse: false,
            })
        }
    }
}

/// `mutate` the page at `at` (`write.rs`'s one mutation entry point): the
/// page's first changed byte comes after it (§5.6; card A-7a).
fn mutate_at<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    e: u32,
    at: usize,
) -> Result<(), StoreError> {
    let Op { mutated, path, .. } = op;
    let held = path
        .get_mut(at)
        .ok_or_else(|| internal("the pack step names no page of the path"))?;
    mutate(mutated, events, &mut held.page, e)
}

/// The latched page at `at`, for a rebuild.
fn held_mut<'a, 'o, H: File, P: Primitives>(
    op: &'a mut Op<'o, H, P>,
    at: usize,
) -> Result<&'a mut HeldPage<'o, H, P>, StoreError> {
    op.path
        .get_mut(at)
        .map(|held| &mut held.page)
        .ok_or_else(|| internal("the pack step names no page of the path"))
}

/// The cells of a latched page, owned, as [`Cells`].
fn cells_of(page: &[u8]) -> Result<Cells, StoreError> {
    let h = page::header(page).map_err(|e| damage("a page of the path", e))?;
    Ok(match h.kind {
        PageKind::Leaf => Cells::Leaf(leaf_cells(page)?),
        PageKind::Inner => {
            let (cells, right) = inner_cells(page)?;
            Cells::Inner(cells, right)
        }
    })
}

/// Rebuild `page` from `cells` ([`page::leaf_rebuild`] or
/// [`page::inner_rebuild`], which keep the page's identity); `false` is the
/// drift the caller names.
fn rebuild<H: File, P: Primitives>(
    page: &mut HeldPage<'_, H, P>,
    cells: &Cells,
) -> Result<bool, StoreError> {
    match cells {
        Cells::Leaf(list) => page::leaf_rebuild(page, list),
        Cells::Inner(list, right) => page::inner_rebuild(page, list, *right),
    }
}

/// Apply the plan to the latched pages (card A-4b, Work 5): from here no
/// restart; an error fails the operation, and a page routine that refuses
/// what the plan accepted is a drift (XX000). Each page it changes goes
/// through `mutate` first. Merge: `L` rebuilt, then `P`, then
/// [`free::lpid`] of `R`, which is mutated there and nowhere else.
/// Redistribute: `L`, `R`, then `P`'s cell. `Full` and `Skipped`: nothing at
/// all. Then, if the plan says so, the root collapses.
pub(super) fn apply<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    e: u32,
    plan: &Plan,
    sides: &Sides,
) -> Result<(), StoreError> {
    match plan.outcome {
        PackOutcome::Full | PackOutcome::Skipped => Ok(()),
        PackOutcome::Merged => {
            let merged = plan
                .l
                .as_ref()
                .ok_or_else(|| internal("a merge changes no left page"))?;
            let Parent::Without { cells, right } = &plan.parent else {
                return Err(drift("a merge leaves its parent as it was"));
            };
            mutate_at(op, events, e, sides.l)?;
            if !rebuild(held_mut(op, sides.l)?, merged)? {
                return Err(drift("the merged page refused the cells the plan accepted"));
            }
            mutate_at(op, events, e, sides.p)?;
            if !page::inner_rebuild(held_mut(op, sides.p)?, cells, *right)? {
                return Err(drift("the parent refused the cells the merge leaves it"));
            }
            free::lpid(op, events, e, sides.r)
        }
        PackOutcome::Redistributed { .. } => {
            let l_new = plan
                .l
                .as_ref()
                .ok_or_else(|| internal("a redistribute changes no left page"))?;
            let r_new = plan
                .r
                .as_ref()
                .ok_or_else(|| internal("a redistribute changes no right page"))?;
            let Parent::Separator { at, sep } = &plan.parent else {
                return Err(drift("a redistribute leaves its parent as it was"));
            };
            mutate_at(op, events, e, sides.l)?;
            if !rebuild(held_mut(op, sides.l)?, l_new)? {
                return Err(drift("the left page refused the cells the plan accepted"));
            }
            mutate_at(op, events, e, sides.r)?;
            if !rebuild(held_mut(op, sides.r)?, r_new)? {
                return Err(drift("the right page refused the cells the plan accepted"));
            }
            mutate_at(op, events, e, sides.p)?;
            if !page::inner_replace_sep(held_mut(op, sides.p)?, *at, sep)
                .map_err(|err| super::write::drift_from("the parent's separator", err))?
            {
                return Err(drift("the parent refused the separator its copy took"));
            }
            Ok(())
        }
    }?;
    if plan.collapse {
        collapse(op, events, e, sides.p, sides.l)?;
    }
    Ok(())
}

/// The root collapse (§6.3 "Root collapse": "when the root is an inner page
/// with one child, copy the child's content into the root and free the
/// child"; I-ROOT-STABLE): `root_at` is the tree's root on the path and
/// `child_at` its only child, both latched. In order: the root is mutated
/// and rebuilt from the child's cells, as a Leaf or an Inner page with the
/// child's right child, under its own LPID; the child is freed through
/// [`free::lpid`], after the root stopped naming it; `RootCollapsed` fires,
/// the thread holding the root's latch and the gate. A-4b-B calls it alone.
pub(super) fn collapse<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    e: u32,
    root_at: usize,
    child_at: usize,
) -> Result<(), StoreError> {
    #[cfg(feature = "test-hooks")]
    let child_lpid = op
        .path
        .get(child_at)
        .ok_or_else(|| internal("the collapse names no child of the path"))?
        .lpid;
    let cells = {
        let child = op
            .path
            .get(child_at)
            .ok_or_else(|| internal("the collapse names no child of the path"))?;
        cells_of(&child.page)?
    };
    mutate_at(op, events, e, root_at)?;
    if !rebuild(held_mut(op, root_at)?, &cells)? {
        return Err(drift("the root refused its child's cells"));
    }
    free::lpid(op, events, e, child_at)?;
    fire!(events, RootCollapsed { child: child_lpid });
    Ok(())
}

/// One pack step of a gated operation (card A-4b, Work 5): the one way the
/// store packs, which `delete` and `pack_for_tests` call here and A-4b-B's
/// traversal will. The caller holds the gate and `P`, `L`, `R` exclusively
/// at `sides` on the path, in that order, and has mutated nothing yet. In
/// order:
///
/// 1. **The plan**, by [`make`] over `bytes`, the caller's owned copies of
///    `P`, `L` and `R` with the caller's removals already made on them;
/// 2. **The MapLeafs** of every page the plan changes or frees, and of each
///    page of `also_dirty`, the callers' own, pinned through
///    `write.rs`'s `pin_mapleafs` before the first mutation, kept across a
///    restart (§5.6 "Restart"; §4.1): a cold one restarts the operation,
///    which pins it holding nothing, and the answer is the `Retry` the
///    caller returns;
/// 3. **`PackReady`**, once per operation: after the last restart and before
///    the first mutation;
/// 4. **The caller's own removals**, each through `mutate`, over the pages
///    it named;
/// 5. **[`apply`]**, from which no restart is made.
///
/// Answers the outcome in `Done`.
///
/// # Errors
///
/// [`make`]'s and [`apply`]'s, each ending the operation through
/// `Pool::fail_stop` in the caller's `run`.
pub(super) fn step<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    e: u32,
    sides: Sides,
    bytes: (&[u8], &[u8], &[u8]),
    also_dirty: &[usize],
    remove: impl FnOnce(&mut Op<'o, H, P>, Events<'_>) -> Result<(), StoreError>,
) -> Result<Progress<PackOutcome>, StoreError> {
    let Sides {
        p: p_at,
        l: l_at,
        r: r_at,
    } = sides;
    let (p_is_root, l_lpid, r_lpid) = {
        let name = |at: usize| {
            op.path
                .get(at)
                .map(|held| (held.lpid, held.depth))
                .ok_or_else(|| internal("the pack step names no page of the path"))
        };
        let (_, p_depth) = name(p_at)?;
        let (l_lpid, _) = name(l_at)?;
        let (r_lpid, _) = name(r_at)?;
        (p_depth == 1, l_lpid, r_lpid)
    };
    // 1. The plan.
    let plan = make(bytes.0, bytes.1, bytes.2, l_lpid, r_lpid, p_is_root)?;
    // 2. The MapLeafs of the pages the plan changes or frees.
    let mut to_dirty: Vec<usize> = Vec::with_capacity(also_dirty.len().saturating_add(3));
    match plan.outcome {
        PackOutcome::Merged => to_dirty.extend([l_at, p_at, r_at]),
        PackOutcome::Redistributed { .. } => to_dirty.extend([l_at, r_at, p_at]),
        PackOutcome::Full | PackOutcome::Skipped => {}
    }
    to_dirty.extend_from_slice(also_dirty);
    if !pin_mapleafs(op, events, &to_dirty)? {
        return Ok(Progress::Retry);
    }
    // 3. The event, before the first mutation.
    #[cfg(feature = "test-hooks")]
    let p_lpid = op
        .path
        .get(p_at)
        .ok_or_else(|| internal("the pack step names no page of the path"))?
        .lpid;
    fire!(
        events,
        PackReady {
            parent: p_lpid,
            left: l_lpid,
            right: r_lpid,
            outcome: plan.outcome,
        }
    );
    // 4. The caller's own removals.
    remove(op, events)?;
    // 5. The step.
    apply(op, events, e, &plan, &sides)?;
    Ok(Progress::Done(plan.outcome))
}

/// What names the page that [`latch_after`] is given, for a step that packs.
pub(super) const BESIDE: &str = "the parent's cell beside a page to pack";

/// Latch the page `l_lpid`, which `by` named, at the end of the path, after the
/// pages there (`delete`'s D5, `pack_for_tests`, and the drop's last step):
/// pinned only if resident, since the caller holds an inner page's exclusive
/// latch (§5.3), else the restart that pins it holding nothing, with `cold_depth` the depth its cause
/// reports, one past the depth `depth` the page is latched at, so that the
/// retry's own descent does not drop the pin before the page is reached
/// ([`Op::passed`]: the cold pin goes once a page of that depth or its own
/// is latched); looked at before its latch is asked for (`lpid.rs`);
/// latched, put on the path at `depth`. The `Retry` is
/// `op.restart`'s, which the caller returns.
pub(super) fn latch_after<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    l_lpid: u64,
    depth: u32,
    cold_depth: u32,
    by: &'static str,
) -> Result<Progress<()>, StoreError> {
    let key = op.named(l_lpid, || by.into())?;
    let Some(pin) = op.pool.pin_resident(key)? else {
        return op.restart(
            events,
            Cause::ColdPage {
                key,
                depth: cold_depth,
            },
        );
    };
    op.look(&pin, || by.into())?;
    let page = pin.into_exclusive()?;
    op.path.push(Held {
        page,
        lpid: l_lpid,
        depth,
    });
    op.named_live(key)?;
    op.passed(key, depth);
    Ok(Progress::Done(()))
}

/// `BTree::pack_for_tests` (card A-4b, Work 5; `test-hooks` only; Notes,
/// Q5): one gated operation that descends toward `key` with no release and
/// `stop: left_depth`, so the whole path stays latched; `L` is the page at
/// `left_depth`, a leaf or an inner page, `P` its parent, `R` `P`'s next
/// child, latched after `L` (pinned only if resident, else the restart
/// `ColdPage { key, depth: left_depth + 1 }`); then [`step`] with no
/// removal. Answers the step's outcome.
///
/// # Errors
///
/// [`StoreError::Invalid`] (XX000), through [`Pool::fail_stop`], before the
/// gate, for `left_depth < 2`: a left page needs a parent above it; and
/// inside, for a descent that met a leaf above `left_depth`, or an `L` that
/// is `P`'s right-most child, which has no right neighbour (§6.5: "`R`
/// immediately right of `L`"); otherwise as `delete`'s operation.
#[cfg(feature = "test-hooks")]
pub(super) fn for_tests<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    root: Root<'_, P>,
    key: &[u8],
    left_depth: u32,
    events: Events<'_>,
) -> Result<Rooted<PackOutcome>, StoreError> {
    pool.poison().check()?;
    if left_depth < 2 {
        return Err(pool.fail_stop(
            StoreError::Invalid(format!(
                "pack_for_tests: left_depth {left_depth} is below 2, so the left page has no \
                 parent to pack under (S-STORE §6.5)"
            )),
            (),
        ));
    }
    let op = Op::new(pool, 0);
    op.run(events, |op, events| {
        op.take_gate()?;
        fire!(events, GateAcquired);
        let e = op.gate()?.epoch();
        let h_max = op.pool.height_bound();
        if let Some(end) = descend(op, events, root, key, None, left_depth, h_max)?.ends() {
            return Ok(end);
        }
        let l_at = usize::try_from(left_depth)
            .ok()
            .and_then(|d| d.checked_sub(1))
            .ok_or_else(|| internal("a depth below 1"))?;
        let p_at = l_at
            .checked_sub(1)
            .ok_or_else(|| internal("a depth below 2"))?;
        let top_depth = op.path.last().map(|held| held.depth);
        if top_depth != Some(left_depth) {
            return Err(StoreError::Invalid(format!(
                "pack_for_tests: the descent met a leaf above left_depth {left_depth} (at depth \
                 {top_depth:?}), so there is no page to pack at that depth (S-STORE §6.5)"
            )));
        }
        // Under P's latch: L is one of P's cells' children, and R the child
        // after it.
        let r_lpid = {
            let parent = op
                .path
                .get(p_at)
                .ok_or_else(|| internal("the descent left no parent on the path"))?;
            let bytes: &[u8] = &parent.page;
            let named = parent.page.key();
            let l_lpid = op
                .path
                .get(l_at)
                .ok_or_else(|| internal("the descent left no left page on the path"))?
                .lpid;
            let h = page::header(bytes).map_err(|err| super::write::damaged(named, err))?;
            let i = page::inner_child_index(bytes, PageId(l_lpid))
                .map_err(|err| super::write::damaged(named, err))?
                .ok_or_else(|| {
                    StoreError::Invalid(
                        "pack_for_tests: the left page is its parent's right-most child, so it \
                         has no right neighbour (S-STORE §6.5: \"R immediately right of L\")"
                            .to_string(),
                    )
                })?;
            if i.saturating_add(1) < h.nslots {
                page::inner_cell(bytes, i.saturating_add(1))
                    .map_err(|err| super::write::damaged(named, err))?
                    .0
                    .0
            } else {
                h.right_child.0
            }
        };
        if matches!(
            latch_after(
                op,
                events,
                r_lpid,
                left_depth,
                left_depth.saturating_add(1),
                BESIDE
            )?,
            Progress::Retry
        ) {
            return Ok(Progress::Retry);
        }
        let sides = Sides {
            p: p_at,
            l: l_at,
            r: l_at.saturating_add(1),
        };
        // The plan's copies: the three pages as they are latched.
        let copy = |at: usize| -> Result<Vec<u8>, StoreError> {
            op.path
                .get(at)
                .map(|held| held.page.to_vec())
                .ok_or_else(|| internal("the pack step names no page of the path"))
        };
        let (p_bytes, l_bytes, r_bytes) = (copy(sides.p)?, copy(sides.l)?, copy(sides.r)?);
        step(
            op,
            events,
            e,
            sides,
            (&p_bytes, &l_bytes, &r_bytes),
            &[],
            |_op, _events| Ok(()),
        )
    })
}
