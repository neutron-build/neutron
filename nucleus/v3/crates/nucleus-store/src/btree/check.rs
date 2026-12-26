//! `check` and `pages` (card A-4a-B, Work 7): the seed's `check` (`tree.rs`,
//! card A-0), ported onto the pool, as cards X-0-F3 and X-0-F3-F1 tightened
//! its bounds rules.
//!
//! Invariants owned here (I-TREE, S-STORE §6.1):
//! - **T-ORDER's bound rules** (§6.1: "Every key below child `i` lies in
//!   `[sep(i−1), sep(i))`"): child 0 of an inner page inherits the page's own
//!   `lo` (X-0-F3), every separator lies inside the page's inherited bounds
//!   (X-0-F3), and later children take the previous separator as their `lo`
//!   (X-0-F3-F1, before `lo`). Tests
//!   `check_rejects_key_below_leftmost_subtree_bound` (CHILD0-LO-NONE),
//!   `check_rejects_separator_outside_inherited_bounds` (SEP-HI-UNCHECKED),
//!   `check_rejects_separator_below_inherited_bound` (G-SEP-LO-SKIPPED),
//!   `check_rejects_key_below_previous_separator_in_inner_page`
//!   (G-LO-PRECEDENCE).
//! - **A leaf's keys lie inside its bounds** (§6.1: "Every key below child
//!   `i` lies in `[sep(i−1), sep(i))`", the right-most child under the page's
//!   own `hi`): a key below `lo` and a key at or above `hi` are each damage.
//!   Tests `check_rejects_key_below_leftmost_subtree_bound` and
//!   `check_rejects_key_below_previous_separator_in_inner_page` (below `lo`),
//!   `check_rejects_key_at_or_above_leaf_bound`,
//!   `check_rejects_key_above_rightmost_inherited_bound`.
//! - **Shape**: keys strictly ascending in each leaf, separators strictly
//!   ascending in each inner page, every page reachable exactly once, no cell
//!   overlap, all leaves at one depth, no null child. An inner page with no
//!   cell is legal (card A-4b): §6.3 has the root be "an inner page with one
//!   child" before a collapse, §6.5's redistribute can leave a page one, and
//!   §11 exempts "the rightmost child of each inner page" at any size; the
//!   walk pushes that child with the page's own bounds, and a child field of
//!   0 is damage when it is read. One damage each: tests
//!   `check_rejects_leaf_keys_out_of_order`, `check_rejects_equal_leaf_keys`,
//!   `check_rejects_separators_out_of_order`, `check_rejects_page_reached_twice`,
//!   `check_rejects_overlapping_cells`, `check_rejects_leaves_at_two_depths`,
//!   `check_rejects_inner_child_lpid_zero`. No false positive: tests
//!   `check_accepts_a_valid_three_level_tree`,
//!   `check_accepts_a_one_child_inner_page`.
//! - **Every page is a tree page named by its LPID** (§3.1, §3.3; new): each
//!   page is read through the pool, so a load is checked (I-INTEGRITY), and a
//!   resident page's header `kind` is Leaf or Inner and its `id` is the LPID it
//!   was reached by. What a cell names goes through `lpid.rs` first: before
//!   the pool is asked for it, before its latch is, and under the latch. Test
//!   `check_rejects_wrong_kind_or_id`; mutant CHECK-NO-HEADER.
//! - **Every entry decodes** (§7.2 "Decoding": "A key that does not decode is
//!   XX001"; §7.3: a reserved tag is XX001; new). Tests
//!   `check_rejects_undecodable_entry`, `check_rejects_reserved_tag`; mutant
//!   CHECK-NO-DECODE.
//! - **Every chain is whole, and its pages are its own** (§6.7; cards A-5 and
//!   A-5-OWNER): the chain of each entry that names one is walked with
//!   `chain.rs`'s checks, its bytes are summed against the entry's check (test
//!   `t_chain_owner`; mutant AMCHECK-UNSUMMED), and each of its pages goes through the same set as the tree's pages, so
//!   a page that two chains, or a chain and the tree, reach is damage. The
//!   walk without the rules does this too, since `pages` answers the chains'
//!   pages: so it needs every entry value to decode. The shape's counts are
//!   the tree's pages alone (§11: I-SPACE is about the tree). Tests
//!   `chain_read_and_check`, `chain_damage_reads`; mutants CHECK-SKIPS-CHAINS,
//!   CHECK-NO-DUPLICATE, CHECK-CHAINS-AS-TREE-PAGES.
//! - **No depth passes the height bound** (§5.4; new): a tree of exactly
//!   `H` levels checks, and the walk of a taller one stops with 53200 before
//!   the page at depth `H + 1` is pinned. Tests `reader_height_bound`
//!   (a taller tree), `height_bound_admits_a_tree_of_h_levels` (card A-4a-B's
//!   rework: exactly `H`).
//! - **One latch at a time, quiescent use**: the walk pins, latches, reads and
//!   releases one page before the next, so it holds one page latch and one pin
//!   at a time and reads a page under no latch (§5.3). A leaf's chains are
//!   noted under its latch and walked after it is released, one page at a time
//!   as well (card A-5). It is a client read: a device error gives `Err`,
//!   never poison (§9.2).
//!
//! Tests are in `tests/btree_check.rs`, `tests/btree_read.rs`,
//! `tests/btree_chain.rs` and `tests/btree_lpid.rs`.

use nucleus_env::File;

use super::TreeStats;
use super::chain::{self, ChainRef};
use super::lpid;
use super::read::{damaged, pin};
use crate::buf::{PageKey, Pool};
use crate::entry;
use crate::page::{self, Kind, PageKind};
use crate::store::StoreError;
use crate::sync::Primitives;

use core::iter;
use std::collections::HashSet;

/// A page the walk has still to visit (the seed's `CheckEntry`): the bounds
/// are inclusive of `lo` and exclusive of `hi` (T-ORDER).
struct Visit {
    /// The page's LPID.
    id: u64,
    /// Its key, checked where it was named ([`lpid::key`]).
    named: PageKey,
    /// The least key the page may hold, if bounded.
    lo: Option<Vec<u8>>,
    /// The key past the greatest the page may hold, if bounded.
    hi: Option<Vec<u8>>,
    /// The page's depth from the root, the root being 1.
    depth: u32,
}

/// What a walk does with one entry of the directory: its page, key and value.
type DirectoryEntry<'a> = dyn FnMut(PageKey, &[u8], &[u8]) -> Result<(), StoreError> + 'a;

/// What a leaf's cells are to a walk.
pub(super) enum Entries<'a> {
    /// Versioned entries (§7), whose values may name chains; `true` checks
    /// every rule of the module doc, `false` only what the walk needs.
    Versioned(bool),
    /// The directory's entries (§6.8; card A-7b-B): each is given to the
    /// function with its page's key, under the page's latch, and every rule
    /// of the tree's shape and order is checked.
    Directory(&'a mut DirectoryEntry<'a>),
}

/// Walk the tree from `root` and answer its shape, of its Leaf and Inner
/// pages, and the LPIDs the walk reached, the pages of its entries' overflow
/// chains included (§6.7; card A-5), ascending. With the rules on, every rule
/// of the module doc is checked and a violation is a `Corrupt` naming it;
/// without it only what the walk needs to go on is checked (a page that is a
/// tree page named by its LPID, reachable once, no deeper than the height
/// bound; an entry value that decodes, and each page of its chain).
pub(super) fn walk<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    root: u64,
    mut entries: Entries<'_>,
) -> Result<(TreeStats, Vec<u64>), StoreError> {
    let rules = !matches!(entries, Entries::Versioned(false));
    let page_size = usize::try_from(pool.page_size())
        .map_err(|_| StoreError::Internal("a page size past usize (S-STORE §2.1)".to_string()))?;
    let h_max = pool.height_bound();
    let mut reached: Vec<u64> = Vec::new();
    let mut seen: HashSet<u64> = HashSet::new();
    // The chains' pages, apart from the tree's, which the shape counts.
    let mut chained: Vec<u64> = Vec::new();
    let mut stack: Vec<Visit> = vec![Visit {
        id: root,
        named: lpid::key(pool, root, iter::empty(), || "the tree's root".into())?,
        lo: None,
        hi: None,
        depth: 1,
    }];
    let mut height = 0usize;
    let mut occupied = 0usize;
    let mut leaf_depth: Option<u32> = None;
    while let Some(visit) = stack.pop() {
        let Visit {
            id,
            named,
            lo,
            hi,
            depth,
        } = visit;
        if !seen.insert(id) {
            return Err(StoreError::Corrupt(format!(
                "page {named:?} is reachable more than once"
            )));
        }
        reached.push(id);
        let mut chains: Vec<ChainRef> = Vec::new();
        // One page at a time: pinned holding nothing (the load is checked,
        // §3.3), latched shared, read, and both released before the next.
        let pin = pin(pool, named)?;
        // What names the root is not an inner page (§6.8).
        let by = || "the page that led here".to_string();
        if depth > 1 {
            lpid::look(&pin, by)?;
        }
        let g = pin.latch_shared()?;
        lpid::live(depth > 1 && g.is_freed(), named, by)?;
        // The header: a tree page named by the LPID it was reached by.
        let page_header = page::read_header(&g).map_err(|e| damaged(named, e))?;
        match page_header.kind {
            Kind::Leaf | Kind::Inner => {}
            other => {
                return Err(StoreError::Corrupt(format!(
                    "page {named:?}: header kind {} is not a tree page's, Leaf or Inner (S-STORE \
                     §3.1)",
                    other as u8
                )));
            }
        }
        if page_header.id != id {
            return Err(StoreError::Corrupt(format!(
                "page {named:?}: header id {} is not its LPID {id} (S-STORE §3.3)",
                page_header.id
            )));
        }
        let h = page::header(&g).map_err(|e| damaged(named, e))?;
        if h.nslots > 0 && page::slot(&g, 0).is_err() {
            return Err(StoreError::Corrupt(format!(
                "page {named:?}: first slot invalid"
            )));
        }
        // No cell overlaps: the cells live in `[free_end, page_size)`.
        let mut spans: Vec<(usize, usize)> = Vec::with_capacity(h.nslots);
        for i in 0..h.nslots {
            let s = page::slot(&g, i).map_err(|e| damaged(named, e))?;
            spans.push(s);
            occupied = occupied.saturating_add(page::SLOT + s.1);
        }
        spans.sort_unstable();
        let mut prev_end = h.free_end;
        for (off, len) in spans.iter() {
            if *off < prev_end || off.saturating_add(*len) > page_size {
                return Err(StoreError::Corrupt(format!(
                    "page {named:?}: cell at {off}+{len} overlaps (previous end {prev_end})"
                )));
            }
            prev_end = off.saturating_add(*len);
        }
        match h.kind {
            PageKind::Leaf => {
                let mut prev: Option<Vec<u8>> = None;
                for i in 0..h.nslots {
                    let (k, v) = page::leaf_cell(&g, i).map_err(|e| damaged(named, e))?;
                    if rules {
                        if let Some(p) = prev.as_deref()
                            && p >= k
                        {
                            return Err(StoreError::Corrupt(format!(
                                "page {named:?}: keys out of order at slot {i}"
                            )));
                        }
                        if let Some(l) = lo.as_deref()
                            && k < l
                        {
                            return Err(StoreError::Corrupt(format!(
                                "page {named:?}: key below the subtree bound"
                            )));
                        }
                        if let Some(hb) = hi.as_deref()
                            && k >= hb
                        {
                            return Err(StoreError::Corrupt(format!(
                                "page {named:?}: key above the subtree bound"
                            )));
                        }
                    }
                    if let Entries::Directory(entry) = &mut entries {
                        entry(named, k, v)?;
                        prev = Some(k.to_vec());
                        continue;
                    }
                    if rules {
                        // Every entry decodes (§7.2, §7.3).
                        if let Err(e) = entry::decode_key(k) {
                            return Err(StoreError::Corrupt(format!(
                                "page {named:?}: the entry key at slot {i} does not decode \
                                 (S-STORE §7.2): {e}"
                            )));
                        }
                        if let Err(e) = entry::decode_value(v) {
                            return Err(StoreError::Corrupt(format!(
                                "page {named:?}: the entry value at slot {i} does not decode \
                                 (S-STORE §7.3): {e}"
                            )));
                        }
                    }
                    if let Some(chain) = chain::of(v).map_err(|e| damaged(named, e))? {
                        chains.push(chain);
                    }
                    prev = Some(k.to_vec());
                }
                match leaf_depth {
                    None => leaf_depth = Some(depth),
                    Some(d) if rules && d != depth => {
                        return Err(StoreError::Corrupt(format!(
                            "leaves at different depths: {d} and {depth}"
                        )));
                    }
                    _ => {}
                }
                height = height.max(usize::try_from(depth).unwrap_or(usize::MAX));
            }
            PageKind::Inner => {
                // An inner page with no cell is legal (the module doc's
                // "Shape"): its right-most child is its only child, pushed
                // below with the page's own bounds.
                let next_depth = depth.saturating_add(1);
                if next_depth > h_max {
                    // No depth passes the height bound (§5.4).
                    return Err(StoreError::HeightBound {
                        depth: next_depth,
                        bound: h_max,
                    });
                }
                let mut prev_sep: Option<Vec<u8>> = None;
                for i in 0..h.nslots {
                    let (child, sep) = page::inner_cell(&g, i).map_err(|e| damaged(named, e))?;
                    if rules {
                        if let Some(p) = prev_sep.as_deref()
                            && p >= sep
                        {
                            return Err(StoreError::Corrupt(format!(
                                "page {named:?}: separators out of order at cell {i}"
                            )));
                        }
                        // A separator must also sit inside the bounds this
                        // page inherited from its own parent (X-0-F3): one
                        // outside `[lo, hi)` misroutes every lookup that
                        // passes through the page, and the child bounds
                        // derived from it would hide the damage a level
                        // further down.
                        if let Some(l) = lo.as_deref()
                            && sep < l
                        {
                            return Err(StoreError::Corrupt(format!(
                                "page {named:?}: separator at cell {i} below the subtree bound"
                            )));
                        }
                        if let Some(hb) = hi.as_deref()
                            && sep >= hb
                        {
                            return Err(StoreError::Corrupt(format!(
                                "page {named:?}: separator at cell {i} above the subtree bound"
                            )));
                        }
                    }
                    // Child 0 has no separator to its left, so it inherits the
                    // page's own lower bound (X-0-F3); later children take the
                    // previous separator, whose standing against `lo` the
                    // check above just established.
                    let child_lo = prev_sep.clone().or_else(|| lo.clone());
                    let child_hi = Some(sep.to_vec());
                    stack.push(Visit {
                        id: child.0,
                        named: lpid::key(pool, child.0, iter::once(named), || {
                            format!("page {named:?}: cell {i}")
                        })?,
                        lo: child_lo,
                        hi: child_hi,
                        depth: next_depth,
                    });
                    prev_sep = Some(sep.to_vec());
                }
                // The right-most child keeps the last separator as its lower
                // bound: the checks above already proved that separator
                // `>= lo`, so taking the max with `lo` would add nothing
                // (X-0-F3).
                stack.push(Visit {
                    id: h.right_child.0,
                    named: lpid::key(pool, h.right_child.0, iter::once(named), || {
                        format!("page {named:?}: its right-most child")
                    })?,
                    lo: prev_sep,
                    hi,
                    depth: next_depth,
                });
                height = height.max(usize::try_from(depth).unwrap_or(usize::MAX));
            }
        }
        // The leaf's chains, read without its latch (§6.7).
        drop(g);
        drop(pin);
        for chain in chains {
            chain::walk(pool, chain, |x| {
                if !seen.insert(x) {
                    return Err(StoreError::Corrupt(format!(
                        "LPID {x}, a page of an overflow chain of page {named:?}, is reachable \
                         more than once (S-STORE §6.7)"
                    )));
                }
                chained.push(x);
                Ok(())
            })?;
        }
    }
    let usable = page_size.saturating_sub(page::HEADER);
    let pages = reached.len();
    reached.append(&mut chained);
    reached.sort_unstable();
    let fill_factor = occupied as f64 / (pages.max(1) as f64 * usable as f64);
    Ok((
        TreeStats {
            height,
            pages,
            fill_factor,
        },
        reached,
    ))
}
