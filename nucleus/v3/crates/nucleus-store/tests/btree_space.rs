//! Card A-4b-B's tests of §10.4's sweep traversal and of a delete's inner
//! re-descent (Work 7; S-STORE §15.1's row I-SPACE at A-4b-B: "full (the
//! bound, trees of height ≥ 4 after a complete sweep, and a forced skip,
//! §6.5)"; §10.4 steps 1–5, `finish`, the junction walk and "After the
//! cascade"; §6.5 "Who calls pack", inner pages, and "Parent-overflow skip";
//! §5.6 "Restart"; §11).
//!
//! One store, at 4096 bytes with fanout 4, so `U` is 4052, the pack budget
//! 3444 and `U/4` 1013; a leaf cell costs `10 + klen + vlen` and an inner
//! cell `14 + seplen`. `btree_support::store_at_floor(4096, 34, FANOUT, 1,
//! 4)` over `TreeFile`, so that a tree of height 4 fits the pool's height
//! bound and a fixture of more pages than frames runs partly evicted; the
//! one test that reads the file back runs on `btree_wb_support`'s store over
//! `WbFile`. A fresh store per fixture, so that every case starts at LPID
//! 1: `build` allocates children first, left to right, then the page above
//! them. Cells cost 100 bytes unless said; a leaf's user keys start with its
//! own byte and ascend; a separator before a leaf is that byte alone, or
//! that byte then zeros. Every wait is on an event a hook or a thread sends,
//! and every bound is a count: the sweep's call budget. Nothing reads a
//! clock.
//!
//! The oracles are the test's own: §6.5's and §11's texts over
//! `page::usable`, `page::free_bytes` and `page::hole_bytes`, never
//! `pack.rs`; the sequences are §10.4's text followed by hand; `NoGc` and
//! `OldVersions` are this file's rules for §10.2, which is card B-3's.
//!
//! Mutants: PACK-OFF, SWEEP-DROPS-PARENT (`sweep_step_shape`); SWEEP-NO-
//! ADVANCE, FENCE-WRONG, SWEEP-PACK-LEFT (`sweep_visits_every_leaf_once`);
//! JUNCTION-SKIP (`sweep_resumes_mid_cascade`); SWEEP-NO-COLLAPSE
//! (`sweep_collapses_a_one_child_root`); COLLAPSE-ROOT-NO-COPY
//! (`sweep_collapse_after_flip_copies_the_root`, verdict A-4b's G9);
//! EMPTY-RIGHT-NO-ADVANCE (`sweep_passes_an_empty_leaf`); SWEEP-COLD-PIN-
//! DROPPED (`sweep_step_restarts_on_cold_page`); DELETE-NO-CASCADE
//! (`delete_cascades_to_the_root`); PACK-OFF, SWEEP-PACK-LEFT,
//! CASCADE-ONE-LEVEL, JUNCTION-SKIP (`row_i_space_height_4`);
//! SKIP-UNCOUNTED, PACK-OFF (`row_i_space_forced_skip`);
//! REMOVE-MARKS-NO-COPY, REMOVE-MARKS-COPY-AFTER-CHANGE
//! (`sweep_removal_after_flip_copies_the_leaf_root`,
//! `sweep_removal_after_flip_copies_the_right_leaf`; card A-4b-B-F2);
//! HEIGHT-SKIP-POISONS, SKIP-NO-RELEASE
//! (`sweep_step_skips_a_tree_past_the_height_bound`),
//! SWEEP-ERRORS-UNMARKED, HEIGHT-SKIP-BY-CLASS
//! (`sweep_step_marks_on_its_rules_error`; card A-4b-B-F1).

mod btree_support;
mod btree_wb_support;
mod wb_support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use btree_support::{
    Cell, FANOUT, Shape, Steer, TreeFile, build as build_tree, evict_all, evicted, invalid,
    leak_check, pin as pin_tree, pins_on, said, store_at_floor as store_tree_at_floor, walk,
};
use btree_wb_support::{
    Cells, build as build_wb, cells_in, cells_of, geometry, leak_check as leak_check_wb,
    pin as pin_wb, s2_tree_pages, store_at_floor as store_wb_at_floor,
};
use nucleus_env::File;
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Cascade, Deleted, GcStep, Marks, PackOutcome, Position, RestartCause, SweepPos, Swept,
    TreeEvent, TreeHook, TreeStats,
};
use nucleus_store::buf::{Hold, Hook, HookPoint, PageKey, Pool};
use nucleus_store::entry;
use nucleus_store::page::{self, PageKind};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::{Primitives, StdPrimitives};
use wb_support::WbFile;
use wb_support::ckpt::s1_checkpoint;
use wb_support::drive::s1_flip;

/// `U`, the usable bytes of the fixtures' 4096-byte pages (§1).
const U: usize = 4096 - 44;

/// `F_PACK·U` (§6.5), as the oracle computes it: `⌊85 × U / 100⌋`, 3444.
const BUDGET: usize = U * 85 / 100;

/// `U/4` (§6.5, §11), as the oracle computes it: 1013.
const QUARTER: usize = U / 4;

/// The timestamp of every entry but the merging fixture's older versions.
const TS: u64 = 5;

/// The call budget of [`sweep`]: a sweep that has not answered `Done` after
/// this many calls is looping, and the test fails.
const CALLS: usize = 64;

/// The key of LPID `x`.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of MapLeaf `i`.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// Lock a test mutex, recovering from poison.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A counter as one byte.
fn byte(j: usize) -> Result<u8, StoreError> {
    u8::try_from(j).map_err(|_| invalid("a fixture's index past 255"))
}

/// The fixture's cell of the entry `(user_key, ts)`, of `cost` bytes (§3.1's
/// layout: a 4-byte slot, the 6-byte `klen`/`vlen` header, the key and the
/// value), written here as `btree_wb_support::cell_of_cost` makes it and not
/// imported: the value is a live one (§7.3, tag 0) of `0x5A` bytes.
fn cell_ts(user_key: &[u8], ts: u64, cost: usize) -> Result<Cell, StoreError> {
    let key = entry::entry_key(user_key, ts);
    let vlen = cost
        .checked_sub(10)
        .and_then(|c| c.checked_sub(key.len()))
        .ok_or_else(|| invalid("a cell's cost is below its key's"))?;
    if vlen == 0 {
        return Err(invalid("a cell's value would have no tag byte"));
    }
    let value = entry::encode_value(entry::Tag::Live, &vec![0x5A; vlen - 1])?;
    Ok(Cell { key, value })
}

/// The fixture's cell of user key `user` at ts 5, of `cost` bytes.
fn cell(user: &[u8], cost: usize) -> Result<Cell, StoreError> {
    cell_ts(user, TS, cost)
}

/// The entry key of user key `side‖j` at ts 5.
fn side_key(side: u8, j: usize) -> Result<Vec<u8>, StoreError> {
    Ok(cell(&[side, byte(j)?], 100)?.key)
}

/// A leaf of `n` cells of `cost` bytes, user keys `side‖j` for `j < n`.
fn side_leaf(side: u8, n: usize, cost: usize) -> Result<Shape, StoreError> {
    let mut cells = Vec::with_capacity(n);
    for j in 0..n {
        cells.push(cell(&[side, byte(j)?], cost)?);
    }
    Ok(Shape::leaf(cells))
}

/// A leaf of the `n` user keys `side‖j`, each at ts 10 and at ts 5: two
/// versions of each, the newer first in the leaf (§7.2's order: ts
/// descending), every cell of cost 100.
fn versions_leaf(side: u8, n: usize) -> Result<Shape, StoreError> {
    let mut cells = Vec::with_capacity(2 * n);
    for j in 0..n {
        cells.push(cell_ts(&[side, byte(j)?], 10, 100)?);
        cells.push(cell_ts(&[side, byte(j)?], 5, 100)?);
    }
    Ok(Shape::leaf(cells))
}

/// The separator before the leaf whose user keys start with `side`: `[side]`,
/// above every key of the leaf before it, whose byte is less, and a prefix of
/// the leaf's first entry key, so below it.
fn sep(side: u8) -> Vec<u8> {
    vec![side]
}

/// The separator before the leaf whose user keys start with `side`, `len`
/// bytes: `[side]`, then zeros, still below the leaf's first entry key, whose
/// user key `side‖0` escapes its zero as `0x00 0xFF` (§7.2), and above the
/// leaf before it.
fn long_sep(side: u8, len: usize) -> Vec<u8> {
    let mut s = sep(side);
    s.resize(len, 0x00);
    s
}

/// A `TreeFile` pool: 34 frames at the height floor 4 for one caller, fanout
/// 4.
fn tree_store() -> Result<Pool<TreeFile>, StoreError> {
    Ok(store_tree_at_floor(4096, 34, FANOUT, 1, 4)?.1)
}

/// A `WbFile` pool of the same shape, with its file.
fn wb_store() -> Result<(Arc<WbFile>, Pool<WbFile, StdPrimitives>), StoreError> {
    store_wb_at_floor(34, FANOUT, 1, 4)
}

/// The bytes of page `x` of a `TreeFile` pool, read under a shared latch.
fn tree_bytes(pool: &Pool<TreeFile>, x: u64) -> Result<Vec<u8>, StoreError> {
    let p = pin_tree(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let out = g.to_vec();
    drop(g);
    drop(p);
    Ok(out)
}

/// The cells of page `x` of a `TreeFile` pool, read under a shared latch.
fn tree_cells(pool: &Pool<TreeFile>, x: u64) -> Result<Cells, StoreError> {
    cells_in(&tree_bytes(pool, x)?)
}

/// A leaf's `(key, value)` cells, in order.
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// A leaf's cells; a failure naming an Inner page where a leaf was looked for.
fn leaf_of(cells: &Cells, what: &str) -> Result<Pairs, StoreError> {
    match cells {
        Cells::Leaf(list) => Ok(list.clone()),
        Cells::Inner(..) => Err(invalid(&format!("{what} is an Inner page"))),
    }
}

/// A leaf's cell count, read through the pool.
fn count(pool: &Pool<TreeFile>, x: u64) -> Result<usize, StoreError> {
    Ok(leaf_of(&tree_cells(pool, x)?, "a leaf")?.len())
}

/// `used(p)`, written here from S-STORE §1's sentence ("the bytes of p's live
/// cells plus its slot array") over `page`'s readers and never from `pack.rs`:
/// the page's usable bytes less its free bytes and less its hole bytes.
fn own_used(bytes: &[u8]) -> Result<usize, StoreError> {
    Ok(page::usable(bytes.len())
        .saturating_sub(page::free_bytes(bytes)?)
        .saturating_sub(page::hole_bytes(bytes)?))
}

/// The LPIDs that are free (`lpid_is_free`).
fn freed(pool: &Pool<TreeFile>) -> Result<BTreeSet<u64>, StoreError> {
    let next = pool.lpid_stats()?.next_lpid;
    let mut out = BTreeSet::new();
    for x in 1..next {
        if pool.lpid_is_free(x)? {
            out.insert(x);
        }
    }
    Ok(out)
}

/// `out` is `Removed`.
fn is_removed(out: Result<Deleted, StoreError>, what: &str) {
    assert!(matches!(out, Ok(Deleted::Removed)), "{what}: {}", said(out));
}

/// `BTree::check`, its description of a violation made this file's error.
fn checked<H: File, P: Primitives>(tree: &BTree<'_, H, P>) -> Result<TreeStats, StoreError> {
    tree.check().map_err(|e| invalid(&e))
}

/// The rule that marks nothing (card A-4b-B, Work 7: "`NoGc` marks nothing"):
/// a sweep under it only packs, so every entry stays.
struct NoGc;

impl GcStep for NoGc {
    fn marks(&mut self, _: &[(&[u8], &[u8])], _: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        Ok(Marks {
            l: Vec::new(),
            r: Vec::new(),
        })
    }
}

/// §10.2's rule in the form the merging fixture needs (card A-4b-B, Work 7:
/// "`OldVersions` with `w` = 10, which marks every version but a key's newest
/// at or below `w` and keeps no state between calls (each key's versions lie
/// in one leaf)"): of each user key's group, every version at or below `w`
/// but the newest of them is an older version, marked.
struct OldVersions {
    /// The sweep's fixed `w`.
    w: u64,
}

impl GcStep for OldVersions {
    fn marks(&mut self, l: &[(&[u8], &[u8])], r: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        Ok(Marks {
            l: older_versions(l, self.w)?,
            r: older_versions(r, self.w)?,
        })
    }
}

/// The indexes, ascending, of the older versions among `cells`: a group is a
/// run of cells whose entry keys share a user key's prefix (§7.2), and a
/// version is older when another of its group at or below `w` has a greater
/// ts.
fn older_versions(cells: &[(&[u8], &[u8])], w: u64) -> Result<Vec<usize>, StoreError> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while let Some(first) = cells.get(i) {
        let group = entry::prefix(&entry::decode_key(first.0)?.0);
        let end = cells
            .iter()
            .skip(i)
            .position(|c| !c.0.starts_with(&group))
            .map_or(cells.len(), |run| i + run);
        let mut versions: Vec<(usize, u64)> = Vec::with_capacity(end - i);
        for k in i..end {
            if let Some(c) = cells.get(k) {
                versions.push((k, entry::decode_key(c.0)?.1));
            }
        }
        let newest = versions
            .iter()
            .map(|(_, ts)| *ts)
            .filter(|&ts| ts <= w)
            .max();
        if let Some(newest) = newest {
            out.extend(
                versions
                    .iter()
                    .filter(|(_, ts)| *ts <= w && *ts != newest)
                    .map(|(k, _)| *k),
            );
        }
        i = end;
    }
    Ok(out)
}

/// One call of `sweep_step` as [`sweep`] records it (card A-4b-B, Work 7:
/// it "records each call's `PackReady`, `RootCollapsed` and `pos`").
#[derive(Debug, Clone)]
struct Call {
    /// What the call answered.
    answered: Swept,
    /// The token after the call.
    pos: SweepPos,
    /// The call's `PackReady` and `RootCollapsed` events, in order.
    packs: Vec<TreeEvent>,
    /// Every event the call fired, in order.
    events: Vec<TreeEvent>,
}

impl Call {
    /// The call's restarts: each `Restart`'s cause, and whether every one of
    /// them reported `mutated: false` (§5.6 "Restart").
    fn restarts(&self) -> (Vec<RestartCause>, bool) {
        let mut causes = Vec::new();
        let mut before_any_mutation = true;
        for e in &self.events {
            if let TreeEvent::Restart { cause, mutated } = e {
                causes.push(*cause);
                before_any_mutation &= !*mutated;
            }
        }
        (causes, before_any_mutation)
    }
}

/// One call of `sweep_step` on `tree`, recorded.
fn one_call<H: File, P: Primitives>(
    tree: &BTree<'_, H, P>,
    steer: &Steer,
    pos: &mut SweepPos,
    gc: &mut dyn GcStep,
) -> Result<Call, StoreError> {
    let at = steer.log().len();
    let answered = tree.sweep_step(pos, gc)?;
    let events = steer.log()[at..].to_vec();
    let packs = events
        .iter()
        .filter(|e| {
            matches!(
                e,
                TreeEvent::PackReady { .. } | TreeEvent::RootCollapsed { .. }
            )
        })
        .cloned()
        .collect();
    Ok(Call {
        answered,
        pos: pos.clone(),
        packs,
        events,
    })
}

/// Call `sweep_step` until it answers `Done` and answer every call; a sweep
/// that has made `budget` calls without answering `Done` fails (card
/// A-4b-B, Work 7: "`sweep(tree, pos, gc, budget)` calls `sweep_step` until
/// `Done` and fails past `budget` calls (64)").
fn sweep<H: File, P: Primitives>(
    tree: &BTree<'_, H, P>,
    steer: &Steer,
    pos: &mut SweepPos,
    gc: &mut dyn GcStep,
    budget: usize,
) -> Result<Vec<Call>, StoreError> {
    let mut calls = Vec::new();
    loop {
        if calls.len() >= budget {
            return Err(invalid(&format!(
                "the sweep passed its budget of {budget} calls: the token is {pos:?}"
            )));
        }
        let call = one_call(tree, steer, pos, gc)?;
        let finished = matches!(call.answered, Swept::Done { .. });
        calls.push(call);
        if finished {
            return Ok(calls);
        }
    }
}

/// A `PackReady` event.
fn ready(parent: u64, left: u64, right: u64, outcome: PackOutcome) -> TreeEvent {
    TreeEvent::PackReady {
        parent,
        left,
        right,
        outcome,
    }
}

/// A `RootCollapsed` event.
fn collapsed(child: u64) -> TreeEvent {
    TreeEvent::RootCollapsed { child }
}

/// A `Freed` event.
fn freed_event(x: u64) -> TreeEvent {
    TreeEvent::Freed { lpid: x }
}

/// Each call's `PackReady` and `RootCollapsed` events, in order.
fn packs_of(calls: &[Call]) -> Vec<Vec<TreeEvent>> {
    calls.iter().map(|c| c.packs.clone()).collect()
}

/// The left page of every `PackReady` of the calls whose left page is one of
/// `leaves`, in order.
fn left_pages(calls: &[Call], leaves: &[u64]) -> Vec<u64> {
    calls
        .iter()
        .flat_map(|c| c.packs.iter())
        .filter_map(|e| match e {
            TreeEvent::PackReady { left, .. } if leaves.contains(left) => Some(*left),
            _ => None,
        })
        .collect()
}

/// A log's `PackReady`, `Freed` and `RootCollapsed` events, in order.
fn pack_events(log: &[TreeEvent]) -> Vec<TreeEvent> {
    log.iter()
        .filter(|e| {
            matches!(
                e,
                TreeEvent::PackReady { .. }
                    | TreeEvent::Freed { .. }
                    | TreeEvent::RootCollapsed { .. }
            )
        })
        .cloned()
        .collect()
}

/// How many gated operations a log holds: its `GateAcquired` events.
fn gates(log: &[TreeEvent]) -> usize {
    log.iter()
        .filter(|e| matches!(e, TreeEvent::GateAcquired))
        .count()
}

/// What the I-SPACE oracle found after a complete sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Space {
    /// `C_max`, the largest cell in the tree, any page's (§11: "`C_max` is
    /// the largest cell in the tree").
    c_max: usize,
    /// The largest cell of a leaf: what the fixture's leaf cells cost.
    c_max_leaf: usize,
    /// The pages that break a clause of §11: at most `skips` of them may.
    breakers: Vec<String>,
}

/// The I-SPACE oracle (card A-4b-B, Work 7; S-STORE §11 "I-SPACE
/// (quiescent)": "Take a complete sweep (§10.4) of a tree with `w` fixed and
/// no concurrent inserts, which reports `skips` parent-overflow skips
/// (§6.5). After it: **leaves:** every leaf has `used > F_PACK·U − C_max`,
/// where `C_max` is the largest cell in the tree, with two exceptions: the
/// rightmost child of each inner page, and the at most `skips` leaves whose
/// pack step was skipped; **inner pages:** no non-root inner page has `used <
/// U/4`, except the rightmost child of each inner page and the at most
/// `skips` pages whose pack was skipped"; "**root:** the root is a leaf, or
/// has at least 2 children"; "**LPIDs:** every LPID removed from the tree is
/// freed"), written from a walk of this test's own over the pages' headers,
/// `page::usable`, `free_bytes` and `hole_bytes`, never `pack.rs`. Answers
/// what it found; a clause broken by more than `skips` pages fails.
fn i_space(pool: &Pool<TreeFile>, root: u64, skips: u64) -> Result<Space, StoreError> {
    let usable = page::usable(4096);
    assert_eq!(
        (usable, usable * 85 / 100, usable / 4),
        (U, BUDGET, QUARTER),
        "U, F_PACK·U and U/4 at 4096 bytes"
    );
    /// One page as the walk read it.
    struct Read {
        lpid: u64,
        kind: PageKind,
        used: usize,
        rightmost: bool,
        root: bool,
        max_cell: usize,
    }
    let mut stack: Vec<(u64, bool, bool)> = vec![(root, true, true)];
    let mut read: Vec<Read> = Vec::new();
    while let Some((x, rightmost, is_root)) = stack.pop() {
        let bytes = tree_bytes(pool, x)?;
        let h = page::header(&bytes)?;
        let mut max_cell = 0usize;
        match h.kind {
            PageKind::Leaf => {
                for i in 0..h.nslots {
                    let (k, v) = page::leaf_cell(&bytes, i)?;
                    max_cell = max_cell.max(10 + k.len() + v.len());
                }
            }
            PageKind::Inner => {
                for i in 0..h.nslots {
                    let (child, s) = page::inner_cell(&bytes, i)?;
                    max_cell = max_cell.max(14 + s.len());
                    if child.0 == 0 {
                        return Err(invalid(&format!(
                            "page {x}: cell {i} names LPID 0 (S-STORE §1)"
                        )));
                    }
                    stack.push((child.0, false, false));
                }
                if h.right_child.0 == 0 {
                    return Err(invalid(&format!(
                        "page {x}: its right-most child is LPID 0 (S-STORE §1)"
                    )));
                }
                stack.push((h.right_child.0, true, false));
            }
        }
        read.push(Read {
            lpid: x,
            kind: h.kind,
            used: own_used(&bytes)?,
            rightmost,
            root: is_root,
            max_cell,
        });
    }
    let c_max = read.iter().map(|r| r.max_cell).max().unwrap_or(0);
    let c_max_leaf = read
        .iter()
        .filter(|r| r.kind == PageKind::Leaf)
        .map(|r| r.max_cell)
        .max()
        .unwrap_or(0);
    let mut breakers = Vec::new();
    for r in &read {
        if r.root || r.rightmost {
            continue;
        }
        match r.kind {
            PageKind::Leaf => {
                if r.used + c_max <= BUDGET {
                    breakers.push(format!(
                        "leaf {} has used {}, not over F_PACK·U − C_max = {}",
                        r.lpid,
                        r.used,
                        BUDGET - c_max
                    ));
                }
            }
            PageKind::Inner => {
                if r.used < QUARTER {
                    breakers.push(format!(
                        "inner page {} has used {}, under U/4 = {QUARTER}",
                        r.lpid, r.used
                    ));
                }
            }
        }
    }
    let root_read = read
        .iter()
        .find(|r| r.root)
        .ok_or_else(|| invalid("the walk reached no root"))?;
    if root_read.kind == PageKind::Inner {
        let Cells::Inner(cells, _) = tree_cells(pool, root)? else {
            return Err(invalid("the root is not an Inner page where one was read"));
        };
        let children = cells.len().saturating_add(1);
        if children < 2 {
            breakers.push(format!(
                "the root is an inner page with {children} children (S-STORE §11)"
            ));
        }
    }
    leak_check(pool, std::slice::from_ref(&BTree::at(pool, root)))?;
    assert!(
        breakers.len() <= usize::try_from(skips).unwrap_or(usize::MAX),
        "I-SPACE with {skips} skips: {}",
        breakers.join("; ")
    );
    Ok(Space {
        c_max,
        c_max_leaf,
        breakers,
    })
}

/// A root over three leaves of 20: the tree of `sweep_step_shape`, and of
/// `sweep_step_restarts_on_cold_page` (a); the leaves 1, 2, 3, then the root
/// 4.
fn three_leaves() -> Result<Shape, StoreError> {
    Ok(Shape::inner(
        vec![
            (side_leaf(0x01, 20, 100)?, sep(0x02)),
            (side_leaf(0x02, 20, 100)?, sep(0x03)),
        ],
        side_leaf(0x03, 20, 100)?,
    ))
}

/// The tree of eight leaves of 34 (card A-4b-B, Work 7): leaves 1–4 under 5,
/// 6–9 under 10, the root 11; `page_5_sep` makes page 5's separators, those
/// of the root and of page 10 being one byte.
fn eight_leaves(page_5_sep: impl Fn(u8) -> Vec<u8>) -> Result<Shape, StoreError> {
    let under_5 = Shape::inner(
        vec![
            (side_leaf(1, 34, 100)?, page_5_sep(2)),
            (side_leaf(2, 34, 100)?, page_5_sep(3)),
            (side_leaf(3, 34, 100)?, page_5_sep(4)),
        ],
        side_leaf(4, 34, 100)?,
    );
    let under_10 = Shape::inner(
        vec![
            (side_leaf(6, 34, 100)?, sep(7)),
            (side_leaf(7, 34, 100)?, sep(8)),
            (side_leaf(8, 34, 100)?, sep(9)),
        ],
        side_leaf(9, 34, 100)?,
    );
    Ok(Shape::inner(vec![(under_5, sep(6))], under_10))
}

/// A root with no cell over an inner page with no cell over one leaf of one
/// entry: the tree of `sweep_collapses_a_one_child_root` (the leaf 1, the
/// inner page 2, the root 3).
fn one_child_root() -> Result<Shape, StoreError> {
    Ok(Shape::inner(
        vec![],
        Shape::inner(vec![], Shape::leaf(vec![cell(&[0x01, 0x00], 100)?])),
    ))
}

/// What a complete sweep of [`one_child_root`] does (card A-4b-B, Work 7:
/// "Calls: the leaf step; `finish` goes up; one `RootCollapsed`; one more and
/// `Done`: 4 calls").
fn check_one_child_sweep(calls: &[Call]) -> Result<(), StoreError> {
    assert_eq!(calls.len(), 4, "4 calls: {calls:?}");
    assert_eq!(
        packs_of(calls),
        vec![vec![], vec![], vec![collapsed(2)], vec![collapsed(1)]],
        "one RootCollapsed on each of the last two calls"
    );
    assert_eq!(
        calls[0].pos,
        SweepPos {
            position: Position::After(side_key(0x01, 0)?),
            cascade: Some(Cascade {
                level: 2,
                junction: false
            }),
            skips: 0
        },
        "after the leaf step: the cascade starts at the leaf's parent"
    );
    assert_eq!(
        calls[1].pos.cascade,
        Some(Cascade {
            level: 3,
            junction: false
        }),
        "finish goes up to the root"
    );
    assert_eq!(
        calls[2].pos.cascade,
        Some(Cascade {
            level: 2,
            junction: false
        }),
        "the root is again an inner page with one child: one level down"
    );
    assert_eq!(
        calls[3].pos,
        SweepPos {
            position: Position::From(None),
            cascade: None,
            skips: 0
        },
        "the root is a leaf: tree end"
    );
    for call in calls.iter().take(3) {
        assert_eq!(call.answered, Swept::Step);
    }
    assert_eq!(calls[3].answered, Swept::Done { skips: 0 });
    Ok(())
}

/// The shape of `delete_cascades_to_the_root` (card A-4b-B, Work 7): height
/// 4, the root (15) over 7 and 14; 7 over 3 and 6, 14 over 10 and 13; each of
/// those over two leaves of ten user keys, `1‖j` to `12‖j`; `leaf` makes each
/// leaf from its byte.
fn tall_shape(leaf: impl Fn(u8) -> Result<Shape, StoreError>) -> Result<Shape, StoreError> {
    let pair = |a: u8, b: u8| Ok::<_, StoreError>(Shape::inner(vec![(leaf(a)?, sep(b))], leaf(b)?));
    let seven = Shape::inner(vec![(pair(1, 2)?, sep(4))], pair(4, 5)?);
    let fourteen = Shape::inner(vec![(pair(8, 9)?, sep(0x0B))], pair(0x0B, 0x0C)?);
    Ok(Shape::inner(vec![(seven, sep(8))], fourteen))
}

/// R's user key `j` of the skip fixture (card A-4b-B, Work 7: "`R` 10 cells
/// of cost 322 whose user keys share their first 300 bytes"): `0x02`, 299 ×
/// `0x01`, `j + 1`, 301 bytes.
fn long_key(j: usize) -> Result<Vec<u8>, StoreError> {
    let mut k = vec![0x02];
    k.extend(vec![0x01; 299]);
    k.push(byte(j)? + 1);
    Ok(k)
}

/// The eleven filler separators of the skip fixture's `P` (card A-4b-B, Work
/// 7: "separators `[0x02]`, then `[3 + f]` filled with `0x01`, eleven lengths
/// summing to 3584, none over 326"): `[3 + f]` filled with `0x01`, ten of 326
/// bytes and one of the rest of `sum`.
fn fillers(sum: usize) -> Result<Vec<Vec<u8>>, StoreError> {
    let last = sum
        .checked_sub(10 * 326)
        .ok_or_else(|| invalid("the separators' sum is below ten of 326 bytes"))?;
    assert!((2..=326).contains(&last), "a length of at most 326: {last}");
    let mut out = Vec::with_capacity(11);
    for f in 0..11usize {
        let len = if f < 10 { 326 } else { last };
        let mut s = vec![0x01; len];
        if let Some(first) = s.first_mut() {
            *first = byte(3 + f)?;
        }
        out.push(s);
    }
    Ok(out)
}

/// A filler leaf `f` of the skip fixture: 34 cells of cost 100, user keys
/// `[3 + f, 2, j]`.
fn filler_leaf(f: usize) -> Result<Shape, StoreError> {
    let mut cells = Vec::with_capacity(34);
    for j in 0..34 {
        cells.push(cell(&[byte(3 + f)?, 2, byte(j)?], 100)?);
    }
    Ok(Shape::leaf(cells))
}

/// The skip fixture's root over `l`, `r` and the eleven fillers, in order:
/// the separator `[0x02]` before `r`, then filler `f`'s before filler `f + 1`
/// and the last one's before the right-most filler.
fn skip_root(l: Shape, r: Shape, eleven: Vec<Shape>, sum: usize) -> Result<Shape, StoreError> {
    let fillers = fillers(sum)?;
    assert_eq!(eleven.len(), 11, "eleven children after R");
    let mut fillers = fillers.into_iter();
    let mut children = vec![
        (l, sep(0x02)),
        (
            r,
            fillers
                .next()
                .ok_or_else(|| invalid("a filler separator"))?,
        ),
    ];
    let mut eleven = eleven.into_iter();
    for s in fillers {
        let child = eleven.next().ok_or_else(|| invalid("eleven children"))?;
        children.push((child, s));
    }
    let right = eleven
        .next()
        .ok_or_else(|| invalid("the right-most child"))?;
    assert!(eleven.next().is_none(), "eleven children, no more");
    Ok(Shape::inner(children, right))
}

/// One step of the sweep (card A-4b-B, Work 7; S-STORE §10.4 "Per step": "one
/// gated operation; latches only top-down and left to right"; step 4 "Pack.
/// If `R` exists, run `pack(P, L, R)`"; §6.5's merge and redistribute): a
/// root (4) over three leaves of 20. Call 1: `GateAcquired`, `PackReady { 4,
/// 1, 2, Redistributed { moved: 14 } }`, `FirstMutation`, `GateReleased {
/// mutated: true }`, in that order; at `PackReady` `pins_on` of 4, 1 and 2 is
/// 1 each; leaves of 34 and 6; the position is after leaf 2's old last key.
/// Call 2: `(2, 3)` `Merged`, 26 cells. Call 3: no `PackReady`; `cascade` is
/// `{ level: 2, junction: false }`. Call 4: `Done { skips: 0 }`. Then height
/// 2, the 60 entries, one LPID freed. Mutants PACK-OFF (the leaf step packs
/// nothing), SWEEP-DROPS-PARENT (S1 releases `P` too: no `PackReady`).
#[test]
fn sweep_step_shape() -> Result<(), StoreError> {
    let pool = Arc::new(tree_store()?);
    let root = build_tree(&pool, &three_leaves()?)?;
    assert_eq!(root, 4, "the leaves 1, 2, 3, then the root");
    /// What the hook saw at a `PackReady` or a `FirstMutation`: the event, if
    /// a `PackReady`, and the pins on pages 4, 1 and 2.
    type Seen = Vec<(Option<TreeEvent>, [Result<u64, String>; 3])>;
    let seen: Arc<Mutex<Seen>> = Arc::new(Mutex::new(Vec::new()));
    let steer = Steer::new();
    steer.restart_budget(CALLS);
    let inner = steer.hook();
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let seen = Arc::clone(&seen);
        Arc::new(move |event: &TreeEvent| {
            if matches!(
                event,
                TreeEvent::PackReady { .. } | TreeEvent::FirstMutation
            ) {
                let pins = [4, 1, 2].map(|x| pins_on(&pool, lpid(x)).map_err(said));
                let pack = matches!(event, TreeEvent::PackReady { .. }).then(|| event.clone());
                lock(&seen).push((pack, pins));
            }
            inner(event);
        })
    };
    let tree = BTree::at(&pool, root).with_hook(hook);
    let mut pos = SweepPos::start();
    let ones: [Result<u64, String>; 3] = [Ok(1), Ok(1), Ok(1)];

    // Call 1.
    let call = one_call(&tree, &steer, &mut pos, &mut NoGc)?;
    let moved = ready(4, 1, 2, PackOutcome::Redistributed { moved: 14 });
    assert_eq!(call.answered, Swept::Step);
    assert_eq!(
        call.events,
        vec![
            TreeEvent::GateAcquired,
            moved.clone(),
            TreeEvent::FirstMutation,
            TreeEvent::GateReleased { mutated: true },
        ],
        "call 1's events, in order: {call:?}"
    );
    assert_eq!(
        std::mem::take(&mut *lock(&seen)),
        [(Some(moved.clone()), ones.clone()), (None, ones),],
        "at PackReady and at the first mutation the path holds P, L and R, a pin each"
    );
    assert_eq!(
        (count(&pool, 1)?, count(&pool, 2)?),
        (34, 6),
        "leaves of 34 and 6"
    );
    assert_eq!(
        pos,
        SweepPos {
            position: Position::After(side_key(0x02, 19)?),
            cascade: None,
            skips: 0
        },
        "after call 1: the position is after leaf 2's old last key"
    );

    // Call 2.
    let call = one_call(&tree, &steer, &mut pos, &mut NoGc)?;
    assert_eq!(
        call.packs,
        vec![ready(4, 2, 3, PackOutcome::Merged)],
        "call 2"
    );
    assert_eq!(call.answered, Swept::Step);
    assert_eq!(count(&pool, 2)?, 26, "leaf 2 holds 26 cells");
    assert_eq!(pos.position, Position::After(side_key(0x03, 19)?));
    assert_eq!((pos.cascade.clone(), pos.skips), (None, 0));

    // Call 3.
    let call = one_call(&tree, &steer, &mut pos, &mut NoGc)?;
    assert!(call.packs.is_empty(), "call 3: no PackReady: {call:?}");
    assert_eq!(call.answered, Swept::Step);
    assert_eq!(
        pos.cascade,
        Some(Cascade {
            level: 2,
            junction: false
        })
    );
    assert_eq!(pos.position, Position::After(side_key(0x03, 19)?));

    // Call 4.
    let call = one_call(&tree, &steer, &mut pos, &mut NoGc)?;
    assert!(
        call.packs.is_empty(),
        "call 4: the root has two children: {call:?}"
    );
    assert_eq!(call.answered, Swept::Done { skips: 0 });
    assert_eq!(
        call.events,
        vec![
            TreeEvent::GateAcquired,
            TreeEvent::GateReleased { mutated: false }
        ],
        "call 4's events"
    );
    assert_eq!(
        pos,
        SweepPos {
            position: Position::From(None),
            cascade: None,
            skips: 0
        }
    );

    // Tree end with no cascade: `Done` again, and no gate.
    let before = steer.log().len();
    assert_eq!(
        tree.sweep_step(&mut pos, &mut NoGc)?,
        Swept::Done { skips: 0 }
    );
    assert_eq!(steer.log().len(), before, "no event at tree end");

    // The tree: height 2, every entry, page 3 freed.
    let stats = checked(&tree)?;
    assert_eq!((stats.height, stats.pages), (2, 3), "{stats:?}");
    assert_eq!(tree.pages()?, vec![1, 2, 4]);
    assert_eq!(freed(&pool)?, BTreeSet::from([3]));
    let mut want: Pairs = Vec::new();
    for side in [0x01u8, 0x02, 0x03] {
        for j in 0..20 {
            let c = cell(&[side, byte(j)?], 100)?;
            want.push((c.key, c.value));
        }
    }
    assert_eq!(walk(&tree, 100)?, want, "the 60 entries, in key order");
    leak_check(&pool, std::slice::from_ref(&tree))?;
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
    Ok(())
}

/// Every leaf but the last is a pack's left page exactly once (card A-4b-B,
/// Work 7; S-STORE §10.4 step 5 "Advance": "the resume position becomes
/// 'after `R`'s last entry key'. The pack preserves entries, so the next
/// descent lands on the page that now holds that key ... and the sweep packs
/// that page with its right sibling"; step 1: "record the **fence** `f`: the
/// lowest separator to the right of the path"; step 5: "`X_r` is `X`'s
/// **right** neighbour (never its left one, §6.5)"; §11: "the rightmost child
/// of each inner page" is exempt). Two trees of eight leaves of 34: leaves
/// 1–4 under 5, 6–9 under 10, the root 11. (i) Short separators: the packs
/// are `(1,2)`, `(2,3)`, `(3,4)`, all `Full`; `(5,10)` `Merged` with
/// `RootCollapsed { child: 5 }`; `(4,6)`, `(6,7)`, `(7,8)`, `(8,9)`, all
/// `Full`; 12 calls; height 2, eight leaves. (ii) Page 5's three separators
/// 330 bytes each (`used` 1032 ≥ 1013): `(1,2)`, `(2,3)`, `(3,4)`, `(6,7)`,
/// `(7,8)`, `(8,9)`, all `Full`; 11 calls; nothing freed, height 3. In both
/// every leaf but the last is a pack's left page exactly once. Mutants
/// SWEEP-NO-ADVANCE (S6 leaves the position: the budget), FENCE-WRONG (the
/// fence is always "tree end": (ii) ends after 5 calls, leaves 6–9 never
/// swept), SWEEP-PACK-LEFT (`finish`'s item 2 packs a right-most `X` with its
/// left neighbour: (ii)'s pages 5 and 10 merge).
#[test]
fn sweep_visits_every_leaf_once() -> Result<(), StoreError> {
    let full = PackOutcome::Full;
    // (i) Short separators.
    {
        let pool = tree_store()?;
        let root = build_tree(&pool, &eight_leaves(sep)?)?;
        assert_eq!(
            root, 11,
            "leaves 1 to 4, page 5, leaves 6 to 9, page 10, the root"
        );
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let mut pos = SweepPos::start();
        let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
        assert_eq!(calls.len(), 12, "(i): 12 calls: {calls:?}");
        assert_eq!(
            packs_of(&calls),
            vec![
                vec![ready(5, 1, 2, full)],
                vec![ready(5, 2, 3, full)],
                vec![ready(5, 3, 4, full)],
                vec![],
                vec![ready(11, 5, 10, PackOutcome::Merged), collapsed(5)],
                vec![],
                vec![ready(11, 4, 6, full)],
                vec![ready(11, 6, 7, full)],
                vec![ready(11, 7, 8, full)],
                vec![ready(11, 8, 9, full)],
                vec![],
                vec![],
            ],
            "(i): the packs, call by call"
        );
        assert_eq!(calls[11].answered, Swept::Done { skips: 0 });
        assert_eq!(
            pos,
            SweepPos {
                position: Position::From(None),
                cascade: None,
                skips: 0
            },
            "(i): tree end, nothing skipped"
        );
        assert_eq!(
            left_pages(&calls, &[1, 2, 3, 4, 6, 7, 8, 9]),
            vec![1, 2, 3, 4, 6, 7, 8],
            "(i): every leaf but the last is a pack's left page exactly once"
        );
        let stats = checked(&tree)?;
        assert_eq!(
            (stats.height, stats.pages),
            (2, 9),
            "(i): height 2, eight leaves and the root"
        );
        assert_eq!(tree.pages()?, vec![1, 2, 3, 4, 6, 7, 8, 9, 11]);
        assert!(
            matches!(tree_cells(&pool, 11)?, Cells::Inner(..)),
            "(i): the root is an Inner page over eight leaves"
        );
        assert_eq!(
            tree_cells(&pool, 11)?,
            Cells::Inner(
                vec![
                    (1, sep(2)),
                    (2, sep(3)),
                    (3, sep(4)),
                    (4, sep(6)),
                    (6, sep(7)),
                    (7, sep(8)),
                    (8, sep(9))
                ],
                9
            ),
            "(i): the root took page 5's cells and page 10's"
        );
        for x in [1u64, 2, 3, 4, 6, 7, 8, 9] {
            assert_eq!(
                count(&pool, x)?,
                34,
                "(i): leaf {x} keeps its 34 cells under a Full pack"
            );
        }
        assert_eq!(
            freed(&pool)?,
            BTreeSet::from([5, 10]),
            "(i): the merged page and the collapsed child"
        );
        let mut want: Pairs = Vec::new();
        for side in [1u8, 2, 3, 4, 6, 7, 8, 9] {
            for j in 0..34 {
                let c = cell(&[side, byte(j)?], 100)?;
                want.push((c.key, c.value));
            }
        }
        assert_eq!(walk(&tree, 1000)?, want, "(i): the 272 entries");
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    // (ii) Page 5's separators 330 bytes each.
    {
        let pool = tree_store()?;
        let root = build_tree(&pool, &eight_leaves(|side| long_sep(side, 330))?)?;
        assert_eq!(root, 11);
        assert_eq!(
            own_used(&tree_bytes(&pool, 5)?)?,
            3 * (14 + 330),
            "(ii): page 5 is at 1032, at or over U/4"
        );
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let mut pos = SweepPos::start();
        let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
        assert_eq!(calls.len(), 11, "(ii): 11 calls: {calls:?}");
        assert_eq!(
            packs_of(&calls),
            vec![
                vec![ready(5, 1, 2, full)],
                vec![ready(5, 2, 3, full)],
                vec![ready(5, 3, 4, full)],
                vec![],
                vec![],
                vec![ready(10, 6, 7, full)],
                vec![ready(10, 7, 8, full)],
                vec![ready(10, 8, 9, full)],
                vec![],
                vec![],
                vec![],
            ],
            "(ii): the packs, call by call; no inner pack"
        );
        assert_eq!(
            left_pages(&calls, &(1..=9).collect::<Vec<u64>>()),
            vec![1, 2, 3, 6, 7, 8],
            "(ii): every leaf but the last is a pack's left page exactly once"
        );
        assert_eq!(
            calls[3].pos.cascade,
            Some(Cascade {
                level: 2,
                junction: false
            }),
            "(ii): leaf 4 is page 5's rightmost child"
        );
        assert_eq!(
            calls[4].pos,
            SweepPos {
                position: Position::From(Some(sep(6))),
                cascade: None,
                skips: 0
            },
            "(ii): page 5 is not under U/4: the cascade ends at the fence, the root's separator"
        );
        assert_eq!(
            calls[8].pos.cascade,
            Some(Cascade {
                level: 2,
                junction: false
            })
        );
        assert_eq!(
            calls[9].pos.cascade,
            Some(Cascade {
                level: 3,
                junction: false
            }),
            "(ii): page 10 is the root's rightmost child: finish goes up"
        );
        assert_eq!(calls[10].answered, Swept::Done { skips: 0 });
        assert_eq!(
            pos,
            SweepPos {
                position: Position::From(None),
                cascade: None,
                skips: 0
            }
        );
        let stats = checked(&tree)?;
        assert_eq!(
            (stats.height, stats.pages),
            (3, 11),
            "(ii): height 3, every page"
        );
        assert_eq!(tree.pages()?, (1..=11).collect::<Vec<u64>>());
        assert!(freed(&pool)?.is_empty(), "(ii): nothing freed");
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    Ok(())
}

/// The token after every call of a sweep that passes through a cascade (card
/// A-4b-B, Work 7; S-STORE §10.4: "The token records the cascade's progress
/// (`x`, the current level, and whether a junction walk is under way), so a
/// resumed sweep continues the cascade instead of starting it again"; "After
/// the cascade, ... if `L` now has a right sibling under its parent (the
/// junction walk reached `L`), the position stays 'after `x`', so the next
/// step packs `L` with that sibling"). Tree (i) of
/// `sweep_visits_every_leaf_once`; `pos` is checked after every call: no
/// cascade after calls 1–3; `{ 2, false }` after 4; `{ 2, true }` after 5 (the
/// merge); none after 6, with the position unchanged and no `PackReady` (the
/// walk met the leaf); call 7 packs `(4,6)`. A second complete sweep changes
/// no page and answers `Done { skips: 0 }`. Mutant JUNCTION-SKIP (a pack
/// that moved cells into `X` ends the cascade: after call 5 the cascade is
/// `None`, and call 7 packs `(6,7)`).
#[test]
fn sweep_resumes_mid_cascade() -> Result<(), StoreError> {
    let pool = tree_store()?;
    let root = build_tree(&pool, &eight_leaves(sep)?)?;
    assert_eq!(root, 11);
    let steer = Steer::new();
    steer.restart_budget(CALLS);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let mut pos = SweepPos::start();
    let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
    assert_eq!(calls.len(), 12, "{calls:?}");
    for (i, call) in calls.iter().enumerate().take(3) {
        assert_eq!(call.pos.cascade, None, "after call {}", i + 1);
    }
    let at_leaf_4 = Position::After(side_key(4, 33)?);
    assert_eq!(
        calls[3].pos,
        SweepPos {
            position: at_leaf_4.clone(),
            cascade: Some(Cascade {
                level: 2,
                junction: false
            }),
            skips: 0
        },
        "after call 4"
    );
    assert_eq!(
        calls[4].pos,
        SweepPos {
            position: at_leaf_4.clone(),
            cascade: Some(Cascade {
                level: 2,
                junction: true
            }),
            skips: 0
        },
        "after call 5, the merge: the junction walk is under way"
    );
    assert_eq!(
        calls[4].packs,
        vec![ready(11, 5, 10, PackOutcome::Merged), collapsed(5)]
    );
    assert_eq!(
        calls[5].pos,
        SweepPos {
            position: at_leaf_4,
            cascade: None,
            skips: 0
        },
        "after call 6: the walk met the leaf, the position unchanged"
    );
    assert!(calls[5].packs.is_empty(), "call 6: no PackReady");
    assert_eq!(calls[5].answered, Swept::Step);
    assert_eq!(
        calls[6].packs,
        vec![ready(11, 4, 6, PackOutcome::Full)],
        "call 7 packs (4, 6)"
    );
    assert_eq!(calls[11].answered, Swept::Done { skips: 0 });

    // A second complete sweep changes no page and answers Done { skips: 0 }.
    let pages = tree.pages()?;
    let before: BTreeMap<u64, Vec<u8>> = pages
        .iter()
        .map(|&x| Ok((x, tree_bytes(&pool, x)?)))
        .collect::<Result<_, StoreError>>()?;
    let mut again = SweepPos::start();
    let calls = sweep(&tree, &steer, &mut again, &mut NoGc, CALLS)?;
    assert_eq!(
        again,
        SweepPos {
            position: Position::From(None),
            cascade: None,
            skips: 0
        },
        "the second sweep answers Done {{ skips: 0 }}"
    );
    assert_eq!(
        calls.last().map(|c| c.answered),
        Some(Swept::Done { skips: 0 })
    );
    for (x, bytes) in &before {
        assert_eq!(
            &tree_bytes(&pool, *x)?,
            bytes,
            "the second sweep changed page {x}"
        );
    }
    assert_eq!(tree.pages()?, pages);
    Ok(())
}

/// A one-child root is collapsed, one collapse per call (card A-4b-B, Work 7;
/// S-STORE §10.4 step 5, item 1: "Root. If `X` is the root, collapse it
/// while it is an inner page with one child (§6.3). Stop"; §6.3 "Root
/// collapse: when the root is an inner page with one child, copy the child's
/// content into the root and free the child"; Notes Q5): a root with no cell
/// over an inner page with no cell over one leaf. Calls: the leaf step;
/// `finish` goes up; one `RootCollapsed`; one more and `Done`: 4 calls; the
/// root is a leaf with the entry, its LPID as before, two LPIDs freed. Mutant
/// SWEEP-NO-COLLAPSE (`finish`'s item 1 never collapses).
#[test]
fn sweep_collapses_a_one_child_root() -> Result<(), StoreError> {
    let pool = tree_store()?;
    let root = build_tree(&pool, &one_child_root()?)?;
    assert_eq!(root, 3, "the leaf 1, the inner page 2, then the root");
    let entry_cell = cell(&[0x01, 0x00], 100)?;
    let steer = Steer::new();
    steer.restart_budget(CALLS);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let mut pos = SweepPos::start();
    let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
    check_one_child_sweep(&calls)?;
    assert_eq!(tree.root(), root, "the root's LPID as before");
    assert_eq!(
        tree_cells(&pool, root)?,
        Cells::Leaf(vec![(entry_cell.key.clone(), entry_cell.value.clone())]),
        "the root is a leaf with the entry"
    );
    let stats = checked(&tree)?;
    assert_eq!((stats.height, stats.pages), (1, 1));
    assert_eq!(tree.pages()?, vec![root]);
    assert_eq!(freed(&pool)?, BTreeSet::from([1, 2]), "two LPIDs freed");
    assert_eq!(tree.get(&entry_cell.key)?, Some(entry_cell.value.clone()));
    assert_eq!(walk(&tree, 10)?, vec![(entry_cell.key, entry_cell.value)]);
    leak_check(&pool, std::slice::from_ref(&tree))?;
    Ok(())
}

/// A collapse that runs alone copies the root (card A-4b-B, Work 7; verdict
/// A-4b's G9 and its last Follow-ups line; S-STORE §5.6 "`write_guard(frame)`
/// is the only way to mutate a page": "It copies only if the frame's content
/// epoch `< e` ... In that case it first copies the bytes into an epoch-copy
/// frame"; §13: "Pages created or mutated only after the flip are not part of
/// the image"): in `pack.rs`'s `apply` a merge has already copied the root
/// when the collapse follows it, but `finish`'s item 1 calls `pack::collapse`
/// alone, so the root's first mutation of the epoch is the collapse's there.
/// The tree of `sweep_collapses_a_one_child_root`, built in the write-back
/// store of `tests/btree_wb_support` as `tests/btree_delete.rs`'s
/// `plain_delete_and_redistribute_after_flip_copy` builds its trees, so
/// every page is dirty at content epoch 1: each page's cells are recorded and
/// each is asserted dirty in epoch 1; `s1_flip` answers 2; the same four
/// calls, with the same events; then `s1_checkpoint`, and `s2_tree_pages` of
/// that image: its LPIDs are exactly the three of the tree before the flip,
/// and each page's cells are its recorded epoch-1 cells. Mutant
/// COLLAPSE-ROOT-NO-COPY (in `pack::collapse`, `mutate_at(op, events, e,
/// root_at)?;` becomes `held_mut(op, root_at)?.mark_dirty(e)?;`: image 1's
/// root does not hold its epoch-1 cells).
#[test]
fn sweep_collapse_after_flip_copies_the_root() -> Result<(), StoreError> {
    let (file, pool) = wb_store()?;
    let root = build_wb(&pool, &one_child_root()?)?;
    assert_eq!(root, 3, "the leaf 1, the inner page 2, then the root");
    let mut recorded: BTreeMap<u64, Cells> = BTreeMap::new();
    for x in 1..=root {
        let p = pin_wb(&pool, lpid(x), &Hold::nothing())?;
        let g = p.latch_shared()?;
        assert!(
            g.is_dirty() && g.content_epoch() == 1,
            "page {x} is dirty in epoch 1"
        );
        drop(g);
        drop(p);
        recorded.insert(x, cells_of(&pool, x)?);
    }
    assert_eq!(s1_flip(&pool)?, 2, "S1's flip");
    let steer = Steer::new();
    steer.restart_budget(CALLS);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let mut pos = SweepPos::start();
    let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
    check_one_child_sweep(&calls)?;
    let image = s1_checkpoint(&pool)?;
    let pages: BTreeMap<u64, Vec<u8>> =
        s2_tree_pages(&file, image, &geometry(FANOUT)?).map_err(|e| invalid(&e))?;
    assert_eq!(
        pages.keys().copied().collect::<Vec<_>>(),
        vec![1, 2, 3],
        "image 1 maps exactly the three pages of the tree before the flip"
    );
    for (x, bytes) in &pages {
        assert_eq!(
            cells_in(bytes)?,
            recorded
                .get(x)
                .cloned()
                .ok_or_else(|| invalid("a page the tree never held"))?,
            "image 1's page {x} holds its cells of epoch 1"
        );
    }
    leak_check_wb(&pool, &[root])?;
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
    Ok(())
}

/// An empty right sibling is passed (card A-4b-B, Work 7, Notes (i): "An
/// empty `R` has no last key; without `From(separator)` the sweep stays on an
/// `L` that is over the budget for ever (row 11)"; S-STORE §10.4 step 3: "a
/// leaf may be empty"; §6.5 "Full": "The cell that would enter `L` first ...
/// does not fit"). A root over leaves of 35, 0 and 10 cells (separators
/// explicit): `(1,2)` `Full` (35 is over the budget), then `(2,3)` `Merged`;
/// 4 calls. A root over 35 and 0: `(1,2)` `Full`; 3 calls. Mutant
/// EMPTY-RIGHT-NO-ADVANCE (with an empty `R`, S4 leaves the position as it
/// was: the first tree's sweep repeats its first call past the budget).
#[test]
fn sweep_passes_an_empty_leaf() -> Result<(), StoreError> {
    // A root over 35, 0 and 10 cells.
    {
        let pool = tree_store()?;
        let root = build_tree(
            &pool,
            &Shape::inner(
                vec![
                    (side_leaf(0x01, 35, 100)?, sep(0x02)),
                    (Shape::leaf(vec![]), sep(0x03)),
                ],
                side_leaf(0x03, 10, 100)?,
            ),
        )?;
        assert_eq!(root, 4, "the leaves 1, 2, 3, then the root");
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let mut pos = SweepPos::start();
        let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
        assert_eq!(calls.len(), 4, "{calls:?}");
        assert_eq!(
            packs_of(&calls),
            vec![
                vec![ready(4, 1, 2, PackOutcome::Full)],
                vec![ready(4, 2, 3, PackOutcome::Merged)],
                vec![],
                vec![]
            ],
            "the root is left two children: the cascade ends there, with no collapse"
        );
        assert_eq!(
            calls[0].pos.position,
            Position::From(Some(sep(2))),
            "an empty R: from the separator between L and R, which routes to R"
        );
        assert_eq!(
            calls[1].pos.position,
            Position::After(side_key(0x03, 9)?),
            "then past the page that took R's place"
        );
        assert_eq!(
            calls[2].pos.cascade,
            Some(Cascade {
                level: 2,
                junction: false
            })
        );
        assert_eq!(calls[3].answered, Swept::Done { skips: 0 });
        assert_eq!(pos.position, Position::From(None));
        assert_eq!(pos.cascade, None);
        let stats = checked(&tree)?;
        assert_eq!((stats.height, stats.pages), (2, 3));
        assert_eq!(
            tree_cells(&pool, root)?,
            Cells::Inner(vec![(1, sep(2))], 2),
            "the root over the 35 cells and the page that took R's place, of 10"
        );
        assert_eq!((count(&pool, 1)?, count(&pool, 2)?), (35, 10));
        assert_eq!(tree.pages()?, vec![1, 2, root]);
        assert_eq!(freed(&pool)?, BTreeSet::from([3]));
        assert_eq!(walk(&tree, 100)?.len(), 45, "35 + 10 entries");
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    // A root over 35 and 0.
    {
        let pool = tree_store()?;
        let root = build_tree(
            &pool,
            &Shape::inner(
                vec![(side_leaf(0x01, 35, 100)?, sep(0x02))],
                Shape::leaf(vec![]),
            ),
        )?;
        assert_eq!(root, 3, "the leaves 1 and 2, then the root");
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let mut pos = SweepPos::start();
        let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
        assert_eq!(calls.len(), 3, "{calls:?}");
        assert_eq!(
            packs_of(&calls),
            vec![vec![ready(3, 1, 2, PackOutcome::Full)], vec![], vec![]]
        );
        assert_eq!(
            calls[0].pos.position,
            Position::From(Some(sep(2))),
            "an empty R: from the separator"
        );
        assert_eq!(
            calls[1].pos,
            SweepPos {
                position: Position::From(Some(sep(2))),
                cascade: Some(Cascade {
                    level: 2,
                    junction: false
                }),
                skips: 0
            },
            "an empty L with no R keeps the position"
        );
        assert_eq!(
            calls[2].answered,
            Swept::Done { skips: 0 },
            "the root has two children"
        );
        assert_eq!(pos.position, Position::From(None));
        assert_eq!(tree.pages()?, vec![1, 2, 3]);
        assert_eq!((count(&pool, 1)?, count(&pool, 2)?), (35, 0));
        checked(&tree)?;
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    Ok(())
}

/// A cold sibling restarts, and its cold pin lasts until the path holds it
/// (card A-4b-B, Work 7; S-STORE §5.3: "A non-resident page makes the step
/// release everything, pin the page, and restart"; §5.4's path term: "plus the
/// one page a restart pinned cold ..., which its retry's descent reaches or
/// releases"; §5.6 "Restart": "An operation restarts only before its first
/// mutation"). (a) The tree of `sweep_step_shape`, `evict_all`, then the
/// root, leaf 1 and MapLeafs 0 and 1 reloaded, leaf 2 cold: call 1 has
/// exactly one `Restart { cause: ColdPage(Lpid(2)), mutated: false }` and the
/// same pack. (b) Tree (i) of `sweep_visits_every_leaf_once`, page 10
/// evicted before call 5: exactly one `Restart { cause: ColdPage(Lpid(10)),
/// mutated: false }` and the same merge; a pool hook reading
/// `frame_info(f).pins` at page 10's first `Unpinned` after `RestartPinned`
/// sees 1. Mutant SWEEP-COLD-PIN-DROPPED (a sibling's restart passes `X`'s
/// own depth plus one, not the path's length plus one: (b) reads 0).
#[test]
fn sweep_step_restarts_on_cold_page() -> Result<(), StoreError> {
    // (a) A leaf's sibling.
    {
        let pool = Arc::new(tree_store()?);
        let root = build_tree(&pool, &three_leaves()?)?;
        assert_eq!(root, 4);
        evict_all(&pool)?;
        for key in [lpid(4), lpid(1), mapleaf(0), mapleaf(1)] {
            drop(pin_tree(&pool, key, &Hold::nothing())?);
        }
        assert!(pool.frame_of(lpid(2))?.is_none(), "leaf 2 is cold");
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let mut pos = SweepPos::start();
        let call = one_call(&tree, &steer, &mut pos, &mut NoGc)?;
        assert_eq!(
            call.restarts(),
            (vec![RestartCause::ColdPage(lpid(2))], true),
            "call 1: exactly one restart, for leaf 2, before any mutation"
        );
        assert_eq!(
            call.packs,
            vec![ready(4, 1, 2, PackOutcome::Redistributed { moved: 14 })],
            "call 1: the same pack"
        );
        let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
        assert_eq!(
            calls.last().map(|c| c.answered),
            Some(Swept::Done { skips: 0 })
        );
        assert_eq!(pos.position, Position::From(None));
        let stats = checked(&tree)?;
        assert_eq!((stats.height, stats.pages), (2, 3));
        assert_eq!(tree.pages()?, vec![1, 2, 4]);
        assert_eq!((count(&pool, 1)?, count(&pool, 2)?), (34, 26));
        leak_check(&pool, std::slice::from_ref(&tree))?;
        assert_eq!(pool.poison().class(), None, "the store is unmarked");
    }
    // (b) An inner page's sibling.
    {
        let pool = Arc::new(tree_store()?);
        let root = build_tree(&pool, &eight_leaves(sep)?)?;
        assert_eq!(root, 11);
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let mut pos = SweepPos::start();
        for _ in 0..4 {
            drop(one_call(&tree, &steer, &mut pos, &mut NoGc)?);
        }
        assert_eq!(
            pos.cascade,
            Some(Cascade {
                level: 2,
                junction: false
            }),
            "four calls in: finish(page 5) is due"
        );
        assert!(
            evicted(&pool, lpid(10))?,
            "page 10 is evicted before call 5"
        );
        let after_restart = Arc::new(AtomicBool::new(false));
        let pins: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let hook: Hook = {
            let pool = Arc::clone(&pool);
            let pins = Arc::clone(&pins);
            let after_restart = Arc::clone(&after_restart);
            Arc::new(move |point, key, frame| {
                if point == HookPoint::Unpinned
                    && key == lpid(10)
                    && after_restart.load(Ordering::SeqCst)
                {
                    lock(&pins).push(pool.frame_info(frame).map_or(u64::MAX, |i| i.pins));
                }
            })
        };
        pool.set_hook(Some(hook));
        let inner = steer.hook();
        let flag = Arc::clone(&after_restart);
        let tree_hook: TreeHook = Arc::new(move |event: &TreeEvent| {
            if matches!(event, TreeEvent::RestartPinned) {
                flag.store(true, Ordering::SeqCst);
            }
            inner(event);
        });
        let tree = BTree::at(&pool, root).with_hook(tree_hook);
        let call = one_call(&tree, &steer, &mut pos, &mut NoGc)?;
        pool.set_hook(None);
        assert_eq!(
            call.restarts(),
            (vec![RestartCause::ColdPage(lpid(10))], true),
            "call 5: exactly one restart, for page 10, before any mutation"
        );
        assert_eq!(
            call.packs,
            vec![ready(11, 5, 10, PackOutcome::Merged), collapsed(5)],
            "call 5: the same merge"
        );
        let seen = lock(&pins).clone();
        assert_eq!(
            seen.first(),
            Some(&1),
            "at page 10's first Unpinned after RestartPinned the path holds it: {seen:?}"
        );
        let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
        assert_eq!(
            calls.last().map(|c| c.answered),
            Some(Swept::Done { skips: 0 })
        );
        assert_eq!(pos.position, Position::From(None));
        let stats = checked(&tree)?;
        assert_eq!((stats.height, stats.pages), (2, 9));
        assert_eq!(tree.pages()?, vec![1, 2, 3, 4, 6, 7, 8, 9, 11]);
        leak_check(&pool, std::slice::from_ref(&tree))?;
        assert_eq!(pool.poison().class(), None, "the store is unmarked");
    }
    Ok(())
}

/// A step on a poisoned store answers `Stopped` before anything (card
/// A-4b-B, Work 7; S-STORE §9.2 item 2: "every call into the store returns
/// the error"): a store poisoned by a `delete` of a key past `K_MAX`;
/// `sweep_step` answers `Stopped`, fires no event and leaves `pos` as it
/// was.
#[test]
fn sweep_step_poisoned_store() -> Result<(), StoreError> {
    let pool = tree_store()?;
    let steer = Steer::new();
    let tree = BTree::create_with_hook(&pool, steer.hook())?;
    let k_max = page::k_max(4096);
    let over = entry::entry_key(&vec![0x41; k_max - 9], TS);
    assert_eq!(over.len(), k_max + 1);
    let err = tree.delete(&over).expect_err("a key past K_MAX is refused");
    assert!(
        matches!(&err, StoreError::Invalid(what) if what.contains("K_MAX")),
        "{err:?}"
    );
    assert_eq!(pool.poison().class(), Some(Sqlstate::InternalError));
    let mut pos = SweepPos::start();
    let before = pos.clone();
    let at = steer.log().len();
    let err = tree
        .sweep_step(&mut pos, &mut NoGc)
        .expect_err("a step on a poisoned store answers Stopped");
    assert!(
        matches!(&err, StoreError::Stopped(class) if *class == Sqlstate::InternalError),
        "{err:?}"
    );
    assert_eq!(steer.log().len(), at, "no event fired");
    assert_eq!(pos, before, "the token as it was");
    assert_eq!(pool.poison().class(), Some(Sqlstate::InternalError));
    Ok(())
}

/// A delete's pack that merged re-descends for the inner pages the merge left
/// under `U/4` (card A-4b-B, Work 7; S-STORE §6.5 "Who calls pack", inner
/// pages: "Inner pages whose `used` falls below `U/4` after a pack removed a
/// child are packed under their parent, by a **re-descent** that latches the
/// parent first. Nothing ever latches a parent after its child (I-LATCH).
/// After a delete, they pack the same way as the leaf (the right neighbour,
/// or the left one for a rightmost child)"; §6.3's collapse). Height 4: the
/// root (15) over 7 and 14; 7 over 3 and 6, 14 over 10 and 13; each of those
/// over two leaves of 10 (1, 2; 4, 5; 8, 9; 11, 12). `delete` of leaf 1's
/// first key: `(1,2)` `Merged`; `(3,6)` `Merged`; `(7,14)` `Merged` with
/// `RootCollapsed { child: 7 }`; three gated operations, each `Restart` (if
/// any) with `mutated: false`. Then height 3: the root over 3, 10, 13; page
/// 3 over leaves of 19, 10 and 10; freed {2, 6, 7, 14}; every remaining key
/// reads. A second delete, of the tree's last key on a fresh tree: `(11,12)`,
/// `(10,13)`, `(7,14)`, each `Merged`, the left-neighbour form, then the
/// collapse. Pages 3, 10 and 13 may be under `U/4`: §6.5 packs an inner page
/// only after a pack removed a child of it, and §11 is a clause about sweeps.
/// Mutant DELETE-NO-CASCADE (`delete` runs no re-descent).
#[test]
fn delete_cascades_to_the_root() -> Result<(), StoreError> {
    let merged = PackOutcome::Merged;
    // The right-neighbour form.
    {
        let pool = tree_store()?;
        let root = build_tree(&pool, &tall_shape(|side| side_leaf(side, 10, 100))?)?;
        assert_eq!(root, 15, "the leaves, the pages above them, then the root");
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        is_removed(
            tree.delete(&side_key(0x01, 0)?),
            "the delete of leaf 1's first key",
        );
        assert_eq!(
            pack_events(&steer.log()),
            vec![
                ready(3, 1, 2, merged),
                freed_event(2),
                ready(7, 3, 6, merged),
                freed_event(6),
                ready(15, 7, 14, merged),
                freed_event(14),
                freed_event(7),
                collapsed(7),
            ],
            "the leaf's merge, then one inner merge per level, then the collapse"
        );
        assert_eq!(gates(&steer.log()), 3, "three gated operations");
        assert!(
            !steer
                .log()
                .iter()
                .any(|e| matches!(e, TreeEvent::Restart { mutated: true, .. })),
            "no restart after a mutation"
        );
        let stats = checked(&tree)?;
        assert_eq!(stats.height, 3, "height 3 after the collapse");
        assert_eq!(
            tree_cells(&pool, 15)?,
            Cells::Inner(vec![(3, sep(8)), (10, sep(0x0B))], 13),
            "the root over 3, 10 and 13"
        );
        assert_eq!(
            tree_cells(&pool, 3)?,
            Cells::Inner(vec![(1, sep(4)), (4, sep(5))], 5),
            "page 3 over leaves of 19, 10 and 10"
        );
        assert_eq!(
            (count(&pool, 1)?, count(&pool, 4)?, count(&pool, 5)?),
            (19, 10, 10)
        );
        assert_eq!(tree.pages()?, vec![1, 3, 4, 5, 8, 9, 10, 11, 12, 13, 15]);
        assert_eq!(freed(&pool)?, BTreeSet::from([2, 6, 7, 14]));
        let mut want: Pairs = Vec::new();
        for side in [1u8, 2, 4, 5, 8, 9, 0x0B, 0x0C] {
            for j in 0..10 {
                let c = cell(&[side, byte(j)?], 100)?;
                if side == 1 && j == 0 {
                    assert_eq!(tree.get(&c.key)?, None, "the deleted key is gone");
                    continue;
                }
                assert_eq!(
                    tree.get(&c.key)?,
                    Some(c.value.clone()),
                    "key {side}/{j} reads"
                );
                want.push((c.key, c.value));
            }
        }
        assert_eq!(walk(&tree, 200)?, want, "the 79 remaining entries");
        leak_check(&pool, std::slice::from_ref(&tree))?;
        assert_eq!(pool.poison().class(), None, "the store is unmarked");
    }
    // The left-neighbour form: the tree's last key.
    {
        let pool = tree_store()?;
        let root = build_tree(&pool, &tall_shape(|side| side_leaf(side, 10, 100))?)?;
        assert_eq!(root, 15);
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        is_removed(
            tree.delete(&side_key(0x0C, 9)?),
            "the delete of the tree's last key",
        );
        assert_eq!(
            pack_events(&steer.log()),
            vec![
                ready(13, 11, 12, merged),
                freed_event(12),
                ready(14, 10, 13, merged),
                freed_event(13),
                ready(15, 7, 14, merged),
                freed_event(14),
                freed_event(7),
                collapsed(7),
            ],
            "the leaf's merge with its left neighbour, then one inner merge per level, then the collapse"
        );
        assert_eq!(gates(&steer.log()), 3, "three gated operations");
        assert!(
            !steer
                .log()
                .iter()
                .any(|e| matches!(e, TreeEvent::Restart { mutated: true, .. })),
            "no restart after a mutation"
        );
        assert_eq!(checked(&tree)?.height, 3);
        assert_eq!(
            tree_cells(&pool, 15)?,
            Cells::Inner(vec![(3, sep(4)), (6, sep(8))], 10),
            "the root took page 7's cells: over 3, 6 and 10"
        );
        assert_eq!(
            tree_cells(&pool, 10)?,
            Cells::Inner(vec![(8, sep(9)), (9, sep(0x0B))], 11),
            "page 10 over leaves 8, 9 and 11, which holds 12's cells"
        );
        assert_eq!(count(&pool, 11)?, 19);
        assert_eq!(freed(&pool)?, BTreeSet::from([7, 12, 13, 14]));
        for side in [1u8, 2, 4, 5, 8, 9, 0x0B, 0x0C] {
            for j in 0..10 {
                let c = cell(&[side, byte(j)?], 100)?;
                if side == 0x0C && j == 9 {
                    assert_eq!(tree.get(&c.key)?, None, "the deleted key is gone");
                    continue;
                }
                assert_eq!(
                    tree.get(&c.key)?,
                    Some(c.value.clone()),
                    "key {side}/{j} reads"
                );
            }
        }
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    Ok(())
}

/// §15.1's row I-SPACE at A-4b-B (card A-4b-B, Work 7; S-STORE §11 "I-SPACE
/// (quiescent)": "**leaves:** every leaf has `used > F_PACK·U − C_max` ...
/// with two exceptions: the rightmost child of each inner page, and the at
/// most `skips` leaves whose pack step was skipped"; "**inner pages:** no
/// non-root inner page has `used < U/4`, except the rightmost child of each
/// inner page and the at most `skips` pages whose pack was skipped. This
/// holds at every tree height: the sweep's cascade recurses to every
/// ancestor, and its junction walk re-checks a page that has stopped being a
/// rightmost child (§10.4 step 5)"; §10.4 "Why the cascade reaches every
/// page, at every height"). Two fixtures, a complete sweep each, then the
/// oracle with `skips` 0 and `C_max` 100. (a) *The merging tree*: the shape
/// of `delete_cascades_to_the_root`; each leaf five user keys at ts 10 and 5;
/// the GC is `OldVersions` with `w` = 10. 20 calls: `(1,2)`; `(3,6)`; `(1,4)`,
/// `(1,5)`; `(7,14)` with a collapse; `(3,10)`, the junction walk's inner
/// pack; `(1,8)`, `(1,9)`; `(3,13)` with a collapse; `(1,11)` `Redistributed {
/// moved: 4 }`; `(11,12)`; the rest `Merged`. At the end: height 2, the root
/// over 1 (34 cells) and 11 (6 cells), twelve LPIDs freed. (b) *The junction
/// a left pack would spoil*, height 3: the root over `Big` and `X`, separated
/// by 32 bytes; `Big` over 36 leaves, 35 of 34 cells and a last one `c` of 10,
/// its 35 separators of 83 bytes each, so `used(Big)` is 3395; `X` over two
/// leaves of 34. 41 calls, every leaf pack `Full`, no inner pack; height 3;
/// `c` and `X`'s last leaf are exempt right-most children. Mutants PACK-OFF
/// (the leaf step packs nothing: (a)'s leaves of 5 cells), SWEEP-PACK-LEFT
/// (`finish`'s item 2 packs a right-most `X` under `U/4` with its left
/// neighbour: (b)'s `Big` takes one child of `X`, and `c`, 10 cells, is a
/// middle leaf), CASCADE-ONE-LEVEL (item 2 ends the cascade instead of going
/// up: (a)'s inner clause at level 3), JUNCTION-SKIP (a pack that moved cells
/// into `X` ends the cascade: (a)'s two clauses).
#[test]
fn row_i_space_height_4() -> Result<(), StoreError> {
    let merged = PackOutcome::Merged;
    // (a) The merging tree.
    {
        let pool = tree_store()?;
        let root = build_tree(&pool, &tall_shape(|side| versions_leaf(side, 5))?)?;
        assert_eq!(root, 15);
        assert_eq!(
            count(&pool, 1)?,
            10,
            "each leaf holds five keys' two versions"
        );
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let mut pos = SweepPos::start();
        let mut gc = OldVersions { w: 10 };
        let calls = sweep(&tree, &steer, &mut pos, &mut gc, CALLS)?;
        assert_eq!(calls.len(), 20, "(a): 20 calls: {calls:?}");
        assert_eq!(
            packs_of(&calls),
            vec![
                vec![ready(3, 1, 2, merged)],
                vec![],
                vec![ready(7, 3, 6, merged)],
                vec![],
                vec![ready(3, 1, 4, merged)],
                vec![ready(3, 1, 5, merged)],
                vec![],
                vec![],
                vec![ready(15, 7, 14, merged), collapsed(7)],
                vec![ready(15, 3, 10, merged)],
                vec![],
                vec![ready(3, 1, 8, merged)],
                vec![ready(3, 1, 9, merged)],
                vec![],
                vec![ready(15, 3, 13, merged), collapsed(3)],
                vec![],
                vec![ready(15, 1, 11, PackOutcome::Redistributed { moved: 4 })],
                vec![ready(15, 11, 12, merged)],
                vec![],
                vec![],
            ],
            "(a): the packs, call by call"
        );
        let cascade = |level: u32, junction: bool| Some(Cascade { level, junction });
        assert_eq!(calls[1].pos.cascade, cascade(2, false), "after call 2");
        assert_eq!(
            calls[2].pos.cascade,
            cascade(2, true),
            "after call 3: the inner pack (3,6) moved cells into 3"
        );
        assert_eq!(
            calls[3].pos.cascade, None,
            "after call 4: the walk met leaf 1"
        );
        assert_eq!(calls[4].pos.cascade, None, "after call 5");
        assert_eq!(calls[5].pos.cascade, None, "after call 6");
        assert_eq!(calls[6].pos.cascade, cascade(2, false), "after call 7");
        assert_eq!(
            calls[7].pos.cascade,
            cascade(3, false),
            "after call 8: 3 is 7's rightmost child"
        );
        assert_eq!(
            calls[8].pos.cascade,
            cascade(3, true),
            "after call 9: (7,14) merged and the root collapsed"
        );
        assert_eq!(
            calls[9].pos.cascade,
            cascade(2, true),
            "after call 10: the junction walk's inner pack (3,10)"
        );
        assert_eq!(
            calls[10].pos.cascade, None,
            "after call 11: the walk met leaf 1"
        );
        assert_eq!(calls[11].pos.cascade, None, "after call 12");
        assert_eq!(calls[12].pos.cascade, None, "after call 13");
        assert_eq!(calls[13].pos.cascade, cascade(2, false), "after call 14");
        assert_eq!(
            calls[14].pos.cascade,
            cascade(2, true),
            "after call 15: (3,13) merged and the root collapsed"
        );
        assert_eq!(
            calls[15].pos.cascade, None,
            "after call 16: the walk met leaf 1"
        );
        assert_eq!(calls[16].pos.cascade, None, "after call 17");
        assert_eq!(calls[17].pos.cascade, None, "after call 18");
        assert_eq!(calls[18].pos.cascade, cascade(2, false), "after call 19");
        assert_eq!(
            calls[19].pos.cascade, None,
            "after call 20: the root has two children"
        );
        assert_eq!(calls[19].answered, Swept::Done { skips: 0 });
        assert_eq!(
            pos,
            SweepPos {
                position: Position::From(None),
                cascade: None,
                skips: 0
            }
        );
        let stats = checked(&tree)?;
        assert_eq!((stats.height, stats.pages), (2, 3), "(a): height 2");
        assert_eq!(tree.pages()?, vec![1, 11, 15]);
        assert_eq!(
            (count(&pool, 1)?, count(&pool, 11)?),
            (34, 6),
            "(a): the root over 1 (34 cells) and 11 (6 cells)"
        );
        assert_eq!(
            freed(&pool)?,
            BTreeSet::from([2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 13, 14]),
            "(a): twelve LPIDs freed"
        );
        let mut want: Pairs = Vec::new();
        for side in [1u8, 2, 4, 5, 8, 9, 0x0B, 0x0C] {
            for j in 0..5 {
                let c = cell_ts(&[side, byte(j)?], 10, 100)?;
                want.push((c.key, c.value));
            }
        }
        assert_eq!(
            walk(&tree, 100)?,
            want,
            "(a): every key's version at ts 10, and nothing else"
        );
        let space = i_space(&pool, root, 0)?;
        assert_eq!(
            space,
            Space {
                c_max: 100,
                c_max_leaf: 100,
                breakers: Vec::new()
            },
            "(a): I-SPACE with 0 skips"
        );
    }
    // (b) The junction a left pack would spoil.
    {
        let pool = tree_store()?;
        let big = Shape::inner(
            (1..36)
                .map(|i| -> Result<(Shape, Vec<u8>), StoreError> {
                    Ok((side_leaf(byte(i)?, 34, 100)?, long_sep(byte(i + 1)?, 83)))
                })
                .collect::<Result<Vec<_>, StoreError>>()?,
            side_leaf(36, 10, 100)?,
        );
        let x = Shape::inner(
            vec![(side_leaf(38, 34, 100)?, sep(39))],
            side_leaf(39, 34, 100)?,
        );
        let root = build_tree(&pool, &Shape::inner(vec![(big, long_sep(37, 32))], x))?;
        assert_eq!(
            root, 41,
            "the 36 leaves, Big (37), X's two leaves, X (40), then the root"
        );
        assert_eq!(
            own_used(&tree_bytes(&pool, 37)?)?,
            35 * (14 + 83),
            "(b): used(Big) is 3395"
        );
        let Cells::Inner(root_cells, root_right) = tree_cells(&pool, root)? else {
            return Err(invalid("(b): the root is not an Inner page"));
        };
        assert_eq!(
            (root_cells.first().map(|c| c.0), root_right),
            (Some(37), 40),
            "(b): the root over Big and X"
        );
        assert_eq!(
            root_cells.first().map(|c| c.1.len()),
            Some(32),
            "(b): separated by 32 bytes"
        );
        let Cells::Inner(big_cells, big_right) = tree_cells(&pool, 37)? else {
            return Err(invalid("(b): Big is not an Inner page"));
        };
        assert_eq!(
            (
                big_cells.len(),
                big_cells.iter().map(|c| c.1.len()).collect::<BTreeSet<_>>(),
                big_right
            ),
            (35, BTreeSet::from([83]), 36),
            "(b): Big's 35 separators of 83 bytes, and c (36) its right-most child"
        );
        let Cells::Inner(x_cells, x_right) = tree_cells(&pool, 40)? else {
            return Err(invalid("(b): X is not an Inner page"));
        };
        assert_eq!(
            (x_cells.len(), x_right),
            (1, 39),
            "(b): X over two leaves, 39 its right-most"
        );
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let mut pos = SweepPos::start();
        let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
        assert_eq!(calls.len(), 41, "(b): 41 calls: {calls:?}");
        let mut lefts: Vec<u64> = Vec::new();
        let mut rights: Vec<u64> = Vec::new();
        let mut parents: Vec<u64> = Vec::new();
        for e in calls.iter().flat_map(|c| c.packs.iter()) {
            if let TreeEvent::PackReady {
                parent,
                left,
                right,
                outcome,
            } = e
            {
                assert_eq!(
                    *outcome,
                    PackOutcome::Full,
                    "(b): every leaf pack is Full: {e:?}"
                );
                lefts.push(*left);
                rights.push(*right);
                parents.push(*parent);
            }
        }
        assert_eq!(
            lefts,
            (1u64..=35).chain([38]).collect::<Vec<u64>>(),
            "(b): every leaf but c and X's last is a left page once"
        );
        assert_eq!(rights, (2u64..=36).chain([39]).collect::<Vec<u64>>());
        assert_eq!(
            parents,
            vec![37u64; 35]
                .into_iter()
                .chain([40])
                .collect::<Vec<u64>>(),
            "(b): no inner pack: every pack is a leaf's, under its parent"
        );
        assert!(
            !calls.iter().any(|c| c
                .packs
                .iter()
                .any(|e| matches!(e, TreeEvent::RootCollapsed { .. }))),
            "(b): no collapse"
        );
        assert!(
            !steer
                .log()
                .iter()
                .any(|e| matches!(e, TreeEvent::Freed { .. })),
            "(b): nothing freed"
        );
        assert_eq!(
            calls[35].pos.cascade,
            Some(Cascade {
                level: 2,
                junction: false
            }),
            "(b): after c, the leaf step, finish(Big) is due"
        );
        assert_eq!(
            calls[36].pos,
            SweepPos {
                position: Position::From(Some(long_sep(37, 32))),
                cascade: None,
                skips: 0
            },
            "(b): Big is at 3395, over U/4: the cascade ends at the fence, the root's separator"
        );
        assert_eq!(
            calls[38].pos.cascade,
            Some(Cascade {
                level: 2,
                junction: false
            }),
            "(b): after X's last leaf"
        );
        assert_eq!(
            calls[39].pos.cascade,
            Some(Cascade {
                level: 3,
                junction: false
            }),
            "(b): X is the root's rightmost child: finish goes up"
        );
        assert_eq!(calls[40].answered, Swept::Done { skips: 0 });
        assert_eq!(
            pos,
            SweepPos {
                position: Position::From(None),
                cascade: None,
                skips: 0
            }
        );
        let stats = checked(&tree)?;
        assert_eq!((stats.height, stats.pages), (3, 41), "(b): height 3");
        assert_eq!(tree.pages()?, (1..=41).collect::<Vec<u64>>());
        assert!(freed(&pool)?.is_empty(), "(b): nothing freed");
        assert_eq!(
            walk(&tree, 3000)?.len(),
            35 * 34 + 10 + 2 * 34,
            "(b): every entry"
        );
        let space = i_space(&pool, root, 0)?;
        assert_eq!(
            space,
            Space {
                c_max: 100,
                c_max_leaf: 100,
                breakers: Vec::new()
            },
            "(b): I-SPACE with 0 skips: c and X's last leaf are exempt"
        );
    }
    Ok(())
}

/// §15.1's row I-SPACE at A-4b-B, a forced skip (card A-4b-B, Work 7; S-STORE
/// §6.5 "Parent-overflow skip": "A redistribute whose new separator is longer
/// than the old one by more than `P`'s free space is **skipped** instead, and
/// nothing changes. ... The caller counts the skip (the sweep reports it,
/// §10.4), and I-SPACE excludes the skipped `L` (§11). The next sweep retries
/// it"; §11: "the at most `skips` leaves whose pack step was skipped"):
/// a root of 13 children with 299 bytes free, as A-4b's
/// `pack_skip_changes_nothing` sizes it (separators `[0x02]`, then `[3 + f]`
/// filled with `0x01`, eleven lengths summing to 3584, none over 326): `L` 15
/// cells of cost 100, `R` 10 cells of cost 322 whose user keys share their
/// first 300 bytes, eleven fillers of 34 cells with user keys `[3 + f, 2, j]`.
/// The sweep: call 1 is `Skipped` (`k` = 6, 1500 + 6 × 322 = 3432; a
/// separator of 301 bytes for one of 1) and changes nothing; the eleven packs
/// after it are `Redistributed { moved: 2 }`; 14 calls; `Done { skips: 1 }`;
/// the largest cell of a leaf is 322; only `L` breaks a clause, which `skips`
/// covers. A second sweep retries it (the parent's separators are short
/// now): call 1 is `Redistributed { moved: 6 }`, `Done { skips: 0 }`, and
/// every clause holds. Mutants SKIP-UNCOUNTED (`Skipped` adds nothing to the
/// skips: `Done { skips: 0 }`, and `L` breaks the clause uncounted), PACK-OFF
/// (the leaf step packs nothing: call 1 is not `Skipped`).
#[test]
fn row_i_space_forced_skip() -> Result<(), StoreError> {
    let pool = tree_store()?;
    let mut r_cells = Vec::new();
    for j in 0..10 {
        r_cells.push(cell(&long_key(j)?, 322)?);
    }
    let l = side_leaf(0x01, 15, 100)?;
    let r = Shape::leaf(r_cells);
    let eleven: Vec<Shape> = (0..11).map(filler_leaf).collect::<Result<_, _>>()?;
    let root = build_tree(&pool, &skip_root(l, r, eleven, 3584)?)?;
    assert_eq!(root, 14, "L 1, R 2, the fillers 3 to 13, then the root");
    let Cells::Inner(p_cells, _) = tree_cells(&pool, root)? else {
        return Err(invalid("the root is not an Inner page"));
    };
    assert_eq!(p_cells.len(), 12, "the root has 13 children");
    assert_eq!(
        page::free_bytes(&tree_bytes(&pool, root)?)?,
        299,
        "the root has 299 bytes free"
    );
    let steer = Steer::new();
    steer.restart_budget(CALLS);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let mut pos = SweepPos::start();

    // Call 1: skipped, and nothing changes.
    let before: BTreeMap<u64, Vec<u8>> = [1u64, 2, 14]
        .into_iter()
        .map(|x| Ok((x, tree_bytes(&pool, x)?)))
        .collect::<Result<_, StoreError>>()?;
    let call = one_call(&tree, &steer, &mut pos, &mut NoGc)?;
    assert_eq!(call.answered, Swept::Step);
    assert_eq!(
        call.packs,
        vec![ready(14, 1, 2, PackOutcome::Skipped)],
        "call 1"
    );
    assert_eq!(pos.skips, 1, "the skip is counted");
    assert_eq!(
        pos.position,
        Position::After(cell(&long_key(9)?, 322)?.key),
        "the position is after R's last entry key"
    );
    for (x, bytes) in &before {
        assert_eq!(&tree_bytes(&pool, *x)?, bytes, "call 1 changed page {x}");
    }
    assert!(
        !call
            .events
            .iter()
            .any(|e| matches!(e, TreeEvent::FirstMutation)),
        "call 1 mutates nothing: {:?}",
        call.events
    );

    // Calls 2 to 12: each leaf takes two cells from its right sibling; 13
    // and 14: the cascade, which ends at a root of 13 children.
    let calls = sweep(&tree, &steer, &mut pos, &mut NoGc, CALLS)?;
    assert_eq!(calls.len(), 13, "calls 2 to 14: {calls:?}");
    let moved = PackOutcome::Redistributed { moved: 2 };
    let mut want: Vec<Vec<TreeEvent>> = Vec::new();
    for i in 2..=12u64 {
        want.push(vec![ready(14, i, i + 1, moved)]);
    }
    want.push(vec![]);
    want.push(vec![]);
    assert_eq!(packs_of(&calls), want, "calls 2 to 14");
    assert_eq!(
        calls[11].pos.cascade,
        Some(Cascade {
            level: 2,
            junction: false
        }),
        "after call 13"
    );
    assert_eq!(calls[12].answered, Swept::Done { skips: 1 }, "call 14");
    assert_eq!(
        pos,
        SweepPos {
            position: Position::From(None),
            cascade: None,
            skips: 1
        }
    );
    assert_eq!(
        (
            count(&pool, 1)?,
            count(&pool, 2)?,
            count(&pool, 3)?,
            count(&pool, 13)?
        ),
        (15, 12, 34, 32),
        "L untouched, R took two, the fillers 3 to 12 at 34, the last at 32"
    );
    let space = i_space(&pool, root, 1)?;
    assert_eq!(space.c_max_leaf, 322, "the largest cell of a leaf is R's");
    assert_eq!(
        space.c_max, 322,
        "C_max 322: the sweep's eleven redistributions replaced every long separator of the root with a shortest one"
    );
    assert_eq!(
        tree_cells(&pool, root)?,
        Cells::Inner(
            vec![(1, sep(0x02))]
                .into_iter()
                .chain(
                    (2..=12u64)
                        .map(|i| {
                            let f = usize::try_from(i)
                                .map_err(|_| invalid("a cell index past usize"))?;
                            Ok((i, vec![byte(1 + f)?, 2, 2]))
                        })
                        .collect::<Result<Vec<_>, StoreError>>()?,
                )
                .collect::<Vec<_>>(),
            13
        ),
        "the root's separators are short now: the skipped pack left cell 0's as it was, and each redistribute replaced the next one with the shortest separator between the two cells it parted"
    );
    assert_eq!(
        space.breakers.len(),
        1,
        "only L breaks a clause, which the skip covers: {:?}",
        space.breakers
    );
    assert_eq!(
        space.breakers,
        vec!["leaf 1 has used 1500, not over F_PACK·U − C_max = 3122".to_string()],
        "only L breaks the leaf clause"
    );
    assert_eq!(walk(&tree, 2000)?.len(), 15 + 10 + 11 * 34, "every entry");

    // A second sweep retries the skipped pack: the root's separators are
    // short now.
    let mut again = SweepPos::start();
    let call = one_call(&tree, &steer, &mut again, &mut NoGc)?;
    assert_eq!(
        call.packs,
        vec![ready(14, 1, 2, PackOutcome::Redistributed { moved: 6 })],
        "the second sweep's call 1"
    );
    assert_eq!(again.skips, 0);
    let calls = sweep(&tree, &steer, &mut again, &mut NoGc, CALLS)?;
    assert_eq!(
        calls.last().map(|c| c.answered),
        Some(Swept::Done { skips: 0 })
    );
    assert_eq!(
        again,
        SweepPos {
            position: Position::From(None),
            cascade: None,
            skips: 0
        }
    );
    let space = i_space(&pool, root, 0)?;
    assert_eq!(space.breakers, Vec::<String>::new(), "every clause holds");
    checked(&tree)?;
    leak_check(&pool, std::slice::from_ref(&tree))?;
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
    Ok(())
}

// ---------------------------------------------- card A-4b-B-F2's tests

/// A leaf root whose older versions the sweep removes after a flip keeps
/// image 1's epoch-1 content of the leaf (card A-4b-B-F2, verdict A-4b-B's
/// follow-up A-4b-B-F2 (a), the gate's own G1; S-STORE §5.6:
/// "`write_guard(frame)` is the only way to mutate a page"; "It copies only if
/// the frame's content epoch `< e` ... In that case it first copies the bytes
/// into an epoch-copy frame"; §10.4 step 3: "Delete the marked entries, in
/// this step's mutation"; §13: "Pages created or mutated only after the flip
/// are not part of the image"). A leaf step without `R` removes its marks
/// through `sweep.rs`'s `remove_marks` once its MapLeaf is pinned and packs
/// nothing, so the root's first mutation of the new epoch is that removal's
/// `mutate`. On a `WbFile` pool: a leaf root (1) of the five user keys
/// `0x01‖j`, each at ts 10 and at ts 5, ten cells of cost 100, dirty in
/// epoch 1 when its cells are recorded; S1's flip makes epoch 2; a sweep
/// under `OldVersions { w: 10 }`, which marks the ts-5 version of each key,
/// answers `Done { skips: 0 }` in one call, with no `PackReady`: no `R`, so
/// no pack. The leaf then holds the five newest versions, one of each key.
/// After `s1_checkpoint` and `s2_tree_pages`: image 1 maps exactly {1} and
/// its page holds the ten recorded cells of epoch 1; `leak_check` holds and
/// the store is unmarked. Mutants REMOVE-MARKS-NO-COPY (in `remove_marks`,
/// `mutate(…)` becomes `mark_dirty`, `FirstMutation` kept: the page is
/// dirty in epoch 2 with no copy, so image 1 maps `[]`) and
/// REMOVE-MARKS-COPY-AFTER-CHANGE (`mutate(…)` after the removal loop: every
/// page is mapped, and image 1's page 1 holds 5 cells against the 10 of
/// epoch 1).
#[test]
fn sweep_removal_after_flip_copies_the_leaf_root() -> Result<(), StoreError> {
    let (file, pool) = wb_store()?;
    let root = build_wb(&pool, &versions_leaf(0x01, 5)?)?;
    assert_eq!(root, 1, "a fresh store's first page is the root");
    let mut recorded: BTreeMap<u64, Cells> = BTreeMap::new();
    for x in 1..=root {
        let p = pin_wb(&pool, lpid(x), &Hold::nothing())?;
        let g = p.latch_shared()?;
        assert!(
            g.is_dirty() && g.content_epoch() == 1,
            "page {x} is dirty in epoch 1"
        );
        drop(g);
        drop(p);
        recorded.insert(x, cells_of(&pool, x)?);
    }
    assert_eq!(s1_flip(&pool)?, 2, "S1's flip");
    let steer = Steer::new();
    steer.restart_budget(CALLS);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let mut pos = SweepPos::start();
    let calls = sweep(&tree, &steer, &mut pos, &mut OldVersions { w: 10 }, CALLS)?;
    assert_eq!(calls.len(), 1, "a leaf root: one call");
    assert_eq!(
        calls[0].answered,
        Swept::Done { skips: 0 },
        "a leaf root ends the sweep, and no pack was Skipped"
    );
    assert_eq!(
        packs_of(&calls),
        vec![vec![]],
        "no R, so the one call packs nothing"
    );
    let mut newest = Vec::with_capacity(5);
    for j in 0..5 {
        newest.push(cell_ts(&[0x01, byte(j)?], 10, 100)?.key);
    }
    let list = leaf_of(&cells_of(&pool, root)?, "the root")?;
    assert_eq!(list.len(), 5, "the five older versions removed");
    let keys: Vec<&[u8]> = list.iter().map(|c| c.0.as_slice()).collect();
    assert_eq!(keys, newest, "the five newest versions, one of each key");
    let image = s1_checkpoint(&pool)?;
    let pages: BTreeMap<u64, Vec<u8>> =
        s2_tree_pages(&file, image, &geometry(FANOUT)?).map_err(|e| invalid(&e))?;
    assert_eq!(
        pages.keys().copied().collect::<Vec<_>>(),
        vec![1],
        "image 1 maps the pages of the tree before the flip"
    );
    for (x, bytes) in &pages {
        assert_eq!(
            cells_in(bytes)?,
            recorded
                .get(x)
                .cloned()
                .ok_or_else(|| invalid("a page the tree never held"))?,
            "image 1's page {x} holds its cells of epoch 1"
        );
    }
    leak_check_wb(&pool, &[root])?;
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
    Ok(())
}

/// A root over a full leaf and a leaf of versions: the sweep's removal from
/// `R` under a `Full` pack keeps image 1's epoch-1 content of `R` (card
/// A-4b-B-F2, verdict A-4b-B's follow-up A-4b-B-F2 (b), the gate's own G1;
/// S-STORE §5.6: "`write_guard(frame)` is the only way to mutate a page"; "It
/// copies only if the frame's content epoch `< e` ... In that case it first
/// copies the bytes into an epoch-copy frame"; §6.5 "Full": "Otherwise, do
/// nothing"; §10.4 step 3: "Delete the marked entries, in this step's
/// mutation"; §13: "Pages created or mutated only after the flip are not part
/// of the image"). With `R`, the removals run in `pack::step`'s closure,
/// through `remove_marks`, before `apply`, and a `Full` pack changes nothing,
/// so `R`'s removal is `R`'s only mutation of the new epoch. On a `WbFile`
/// pool: a root (3) over `L` (1), a leaf of 34 cells of cost 100, and `R`
/// (2), a leaf of the ten user keys `0x02‖j`, each at ts 10 and at ts 5,
/// every page dirty in epoch 1 when its cells are recorded; S1's flip makes
/// epoch 2. A sweep under `OldVersions { w: 10 }` takes three calls: the
/// first packs `(1, 2)` and answers `Full`, since `L` is 3400 and `R`'s
/// copy, the removals made, 1000, are past the budget 3444 together, and the
/// first cell alone would make 3500; the second is the leaf step on `R`, the
/// rightmost child, with no mark past the position, so no removal and a
/// cascade at level 2; the third is `finish` at the root, which has two
/// children, and answers `Done { skips: 0 }`. `R` then holds the ten newest
/// versions, one of each key, and `L` is untouched: it has no mark, so
/// `remove_marks` returns at once. After `s1_checkpoint` and `s2_tree_pages`:
/// image 1 maps exactly {1, 2, 3} and each page holds its recorded cells of
/// epoch 1; `leak_check` holds and the store is unmarked. Mutants
/// REMOVE-MARKS-NO-COPY (in `remove_marks`, `mutate(…)` becomes `mark_dirty`,
/// `FirstMutation` kept: `R` is dirty in epoch 2 with no copy, so image 1
/// maps `[1, 3]`) and REMOVE-MARKS-COPY-AFTER-CHANGE (`mutate(…)` after the
/// removal loop: every page is mapped, and image 1's page 2 holds 10 cells
/// against the 20 of epoch 1).
#[test]
fn sweep_removal_after_flip_copies_the_right_leaf() -> Result<(), StoreError> {
    let (file, pool) = wb_store()?;
    let shape = Shape::inner(
        vec![(side_leaf(0x01, 34, 100)?, sep(0x02))],
        versions_leaf(0x02, 10)?,
    );
    let root = build_wb(&pool, &shape)?;
    assert_eq!(root, 3, "the leaves 1 and 2, then the root");
    let mut recorded: BTreeMap<u64, Cells> = BTreeMap::new();
    for x in 1..=root {
        let p = pin_wb(&pool, lpid(x), &Hold::nothing())?;
        let g = p.latch_shared()?;
        assert!(
            g.is_dirty() && g.content_epoch() == 1,
            "page {x} is dirty in epoch 1"
        );
        drop(g);
        drop(p);
        recorded.insert(x, cells_of(&pool, x)?);
    }
    assert_eq!(s1_flip(&pool)?, 2, "S1's flip");
    let steer = Steer::new();
    steer.restart_budget(CALLS);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let mut pos = SweepPos::start();
    let calls = sweep(&tree, &steer, &mut pos, &mut OldVersions { w: 10 }, CALLS)?;
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert_eq!(
        calls[0].packs,
        vec![ready(root, 1, 2, PackOutcome::Full)],
        "the first call's pack is Full"
    );
    assert_eq!(
        packs_of(&calls),
        vec![vec![ready(root, 1, 2, PackOutcome::Full)], vec![], vec![]],
        "the Full pack, then two calls that pack nothing"
    );
    assert_eq!(
        calls[2].answered,
        Swept::Done { skips: 0 },
        "the root has two children"
    );
    let mut newest = Vec::with_capacity(10);
    for j in 0..10 {
        newest.push(cell_ts(&[0x02, byte(j)?], 10, 100)?.key);
    }
    let list = leaf_of(&cells_of(&pool, 2)?, "R")?;
    assert_eq!(list.len(), 10, "R's older versions removed");
    let keys: Vec<&[u8]> = list.iter().map(|c| c.0.as_slice()).collect();
    assert_eq!(keys, newest, "R's ten newest versions, one of each key");
    assert_eq!(
        cells_of(&pool, 1)?,
        recorded[&1],
        "L is untouched: it has no mark"
    );
    let image = s1_checkpoint(&pool)?;
    let pages: BTreeMap<u64, Vec<u8>> =
        s2_tree_pages(&file, image, &geometry(FANOUT)?).map_err(|e| invalid(&e))?;
    assert_eq!(
        pages.keys().copied().collect::<Vec<_>>(),
        vec![1, 2, 3],
        "image 1 maps the pages of the tree before the flip"
    );
    for (x, bytes) in &pages {
        assert_eq!(
            cells_in(bytes)?,
            recorded
                .get(x)
                .cloned()
                .ok_or_else(|| invalid("a page the tree never held"))?,
            "image 1's page {x} holds its cells of epoch 1"
        );
    }
    leak_check_wb(&pool, &[root])?;
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
    Ok(())
}

// ---------------------------------------------- card A-4b-B-F1's tests

/// §10.2's rule failing on what it was given (card A-4b-B-F1: every error of a
/// sweep step but the height bound's still marks the store). `marks` runs under
/// `P`, `L` and `R` exclusively latched and the gate, so the rule waits on
/// nothing and does no I/O: it answers its error at once, whatever lists it is
/// given.
#[derive(Clone, Copy)]
enum FailingGc {
    /// XX001, a check of what the device returned (§9.2: "Physical failures
    /// poison the store").
    Corrupt,
    /// A 53200 from another source than the height bound (§9.2: "except a
    /// 53200 from the height bound").
    Starved,
}

impl GcStep for FailingGc {
    fn marks(&mut self, _: &[(&[u8], &[u8])], _: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        Err(match self {
            FailingGc::Corrupt => StoreError::Corrupt("the rule's own check".to_string()),
            FailingGc::Starved => StoreError::PoolStarved,
        })
    }
}

/// A sweep step whose descent passes the height bound skips the tree and marks
/// nothing (card A-4b-B-F1, verdict A-4b-B's src follow-up; S-STORE §9.2
/// "Physical failures poison the store": "a step of a background store job
/// (... the GC sweep, §10.4), except a 53200 from the height bound (§5.4), on
/// which the job skips the tree"; "A tree too tall for a background step": "it
/// releases its latches, pins and the gate and ends without the mark" and "a
/// sweep's token keeps its resume position"; §5.4: "except a GC sweep step's
/// or a drop-walk step's, whose job skips the tree"). Each case is on its own
/// `tree_store()`, whose own bound is 5, with a recording `Steer` and no pause.
/// (a) A leaf step: the tree of `delete_cascades_to_the_root` (height 4, the
/// root 15), then the bound lowered to 3 (S3). The step answers `HeightBound
/// { depth: 4, bound: 3 }`, 53200, and the store is unmarked; nothing was
/// broadcast; the step's events are the gate's acquire and release, nothing
/// mutated; the token is as it was; every page is as it was before the bound
/// was lowered, with nothing pinned on it; nothing is freed. A second tree is
/// created under the bound, and the gate is free for an exclusive taker. The
/// bound raised to 5 again (the pool's own), the same token's next call is
/// the leaf step as if nothing had happened: §6.5 merges `(1, 2)`, 1000 +
/// 1000 ≤ 3444, and the position moves past `R`. (b) A cascade step: the one
/// child root (the leaf 1, the inner page 2, the root 3), whose first call
/// does nothing and starts the cascade at level 2, then the bound lowered to
/// 2. The step answers `HeightBound { depth: 3, bound: 2 }` with the
/// token's cascade kept, the same events and nothing marked. The job that
/// skips the tree, reports each skip and keeps it is card B-3's. Mutants
/// HEIGHT-SKIP-POISONS (the height bound ends the step through `fail_stop`
/// again: the store is marked 53200), SKIP-NO-RELEASE (the skip answers
/// without `finish`: no `GateReleased`).
#[test]
fn sweep_step_skips_a_tree_past_the_height_bound() -> Result<(), StoreError> {
    let skip_events = vec![
        TreeEvent::GateAcquired,
        TreeEvent::GateReleased { mutated: false },
    ];
    // (a) A leaf step.
    {
        let pool = tree_store()?;
        assert_eq!(pool.height_bound(), 5, "A1: the pool's own H");
        let root = build_tree(&pool, &tall_shape(|side| side_leaf(side, 10, 100))?)?;
        assert_eq!(
            root, 15,
            "A2: the leaves, the pages above them, then the root"
        );
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let stats = checked(&tree)?;
        assert_eq!(
            (stats.height, stats.pages),
            (4, 15),
            "A2: height 4, 15 pages"
        );
        leak_check(&pool, std::slice::from_ref(&tree))?;
        assert!(freed(&pool)?.is_empty(), "A2: nothing freed");
        let recorded: Vec<(u64, Vec<u8>)> = (1..=root)
            .map(|x| Ok((x, tree_bytes(&pool, x)?)))
            .collect::<Result<_, StoreError>>()?;
        // A3: the bound lowered, as an open with the smaller pool sets it (S3).
        pool.lower_height_bound_for_tests(3)?;
        assert_eq!(pool.height_bound(), 3, "A3");
        // A4: the leaf step's descent would pin leaf 1 at depth 4.
        let mut pos = SweepPos::start();
        let token = pos.clone();
        let broadcasts = pool.broadcast_count();
        let Err(err) = tree.sweep_step(&mut pos, &mut NoGc) else {
            return Err(invalid("A4: a leaf step past the bound answered"));
        };
        assert!(
            matches!(&err, StoreError::HeightBound { depth: 4, bound: 3 }),
            "A4: {err:?}"
        );
        assert_eq!(err.sqlstate(), Sqlstate::OutOfMemory, "A4: 53200");
        // A5: nothing marked, broadcast or changed.
        assert_eq!(pool.poison().class(), None, "A5: the store is unmarked");
        assert_eq!(pool.broadcast_count(), broadcasts, "A5: nothing broadcast");
        assert_eq!(steer.log(), skip_events, "A5: the skip's events");
        assert_eq!(pos, token, "A5: the token as it was");
        for (x, bytes) in &recorded {
            assert_eq!(tree_bytes(&pool, *x)?, *bytes, "A5: page {x} unchanged");
            assert_eq!(
                pins_on(&pool, lpid(*x))?,
                0,
                "A5: nothing pinned on page {x}"
            );
        }
        assert!(freed(&pool)?.is_empty(), "A5: nothing freed");
        // A6: a later acquisition on the unmarked store, an exclusive one.
        let other = Steer::new();
        let second = BTree::create_with_hook(&pool, other.hook())?;
        assert_eq!(checked(&second)?.height, 1, "A6: a second tree");
        drop(pool.gate_exclusive()?);
        assert_eq!(pool.poison().class(), None, "A6: the store is unmarked");
        // A7: the bound raised again, to the pool's own.
        pool.lower_height_bound_for_tests(5)?;
        assert_eq!(pool.height_bound(), 5, "A7");
        let stats = checked(&tree)?;
        assert_eq!(
            (stats.height, stats.pages),
            (4, 15),
            "A7: the tree as it was"
        );
        // A8: the same token's next call, as if nothing had happened.
        let call = one_call(&tree, &steer, &mut pos, &mut NoGc)?;
        assert_eq!(call.answered, Swept::Step, "A8");
        assert_eq!(
            pack_events(&call.events),
            vec![ready(3, 1, 2, PackOutcome::Merged), freed_event(2)],
            "A8: §6.5 merges `(1, 2)`, then `R` is freed"
        );
        assert_eq!(
            pos.position,
            Position::After(side_key(0x02, 9)?),
            "A8: the position moves past `R`"
        );
        assert_eq!((pos.cascade.clone(), pos.skips), (None, 0), "A8");
        leak_check(&pool, &[tree, second])?;
        assert_eq!(pool.poison().class(), None, "A8: the store is unmarked");
    }
    // (b) A cascade step.
    {
        let pool = tree_store()?;
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let root = build_tree(&pool, &one_child_root()?)?;
        assert_eq!(root, 3, "B1: the leaf 1, the inner page 2, then the root");
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let cascade = Some(Cascade {
            level: 2,
            junction: false,
        });
        // B1: the leaf step, which has no `R` and no mark: nothing is done.
        let mut pos = SweepPos::start();
        let call = one_call(&tree, &steer, &mut pos, &mut NoGc)?;
        assert_eq!(call.answered, Swept::Step, "B1");
        assert_eq!(call.events, skip_events, "B1: no `R`, no mark");
        assert_eq!(pos.cascade, cascade, "B1: the cascade starts at level 2");
        let stats = checked(&tree)?;
        assert_eq!((stats.height, stats.pages), (3, 3), "B1");
        leak_check(&pool, std::slice::from_ref(&tree))?;
        // B2: the bound lowered below the cascade's descent.
        let recorded: Vec<(u64, Vec<u8>)> = (1..=root)
            .map(|x| Ok((x, tree_bytes(&pool, x)?)))
            .collect::<Result<_, StoreError>>()?;
        pool.lower_height_bound_for_tests(2)?;
        assert_eq!(pool.height_bound(), 2, "B2");
        let token = pos.clone();
        let broadcasts = pool.broadcast_count();
        let at = steer.log().len();
        let Err(err) = tree.sweep_step(&mut pos, &mut NoGc) else {
            return Err(invalid("B2: a cascade step past the bound answered"));
        };
        assert!(
            matches!(&err, StoreError::HeightBound { depth: 3, bound: 2 }),
            "B2: {err:?}"
        );
        // B3: nothing marked, broadcast or changed.
        assert_eq!(pool.poison().class(), None, "B3: the store is unmarked");
        assert_eq!(pool.broadcast_count(), broadcasts, "B3: nothing broadcast");
        assert_eq!(
            steer.log()[at..].to_vec(),
            skip_events,
            "B3: the skip's events"
        );
        assert_eq!(pos, token, "B3: the token as it was");
        assert_eq!(pos.cascade, cascade, "B3: its cascade kept");
        for (x, bytes) in &recorded {
            assert_eq!(tree_bytes(&pool, *x)?, *bytes, "B3: page {x} unchanged");
            assert_eq!(
                pins_on(&pool, lpid(*x))?,
                0,
                "B3: nothing pinned on page {x}"
            );
        }
        // B4: the gate is free, the store unmarked, and the tree as it was.
        drop(pool.gate_exclusive()?);
        assert_eq!(pool.poison().class(), None, "B4: the store is unmarked");
        pool.lower_height_bound_for_tests(5)?;
        let stats = checked(&tree)?;
        assert_eq!((stats.height, stats.pages), (3, 3), "B4");
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    Ok(())
}

/// Every other error of a sweep step still marks the store (card A-4b-B-F1;
/// S-STORE §9.2 "Physical failures poison the store": "a step of a background
/// store job (... the GC sweep, §10.4), except a 53200 from the height bound
/// (§5.4)", and "A tree too tall for a background step" exempts that one
/// alone, since "it has changed nothing"; item 1: "the failing operation makes
/// it before it releases its first latch, the gate or a pin"; item 4: the
/// broadcast after the release). On `three_leaves()`, a rule that fails
/// answers its own error as it is, XX001 or a 53200 that is not the height
/// bound's; the store is marked with its class, one broadcast is made, the
/// step fired `GateAcquired` alone (`fail_stop` drops the operation and fires
/// no `GateReleased`), the token is as it was, and a second step answers
/// `Stopped` with no event. Mutants SWEEP-ERRORS-UNMARKED (every error of a
/// step skips unmarked), HEIGHT-SKIP-BY-CLASS (a 53200 is skipped by its
/// class and not as the height bound's: `PoolStarved` goes unmarked).
#[test]
fn sweep_step_marks_on_its_rules_error() -> Result<(), StoreError> {
    for (gc, class, what) in [
        (FailingGc::Corrupt, Sqlstate::DataCorrupted, "XX001"),
        (
            FailingGc::Starved,
            Sqlstate::OutOfMemory,
            "a 53200 that is not the height bound's",
        ),
    ] {
        let pool = tree_store()?;
        let root = build_tree(&pool, &three_leaves()?)?;
        assert_eq!(root, 4, "C1: the leaves 1, 2, 3, then the root");
        let steer = Steer::new();
        steer.restart_budget(CALLS);
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let mut pos = SweepPos::start();
        let before = pos.clone();
        let broadcasts = pool.broadcast_count();
        // C1: the rule's error, as it is.
        let mut gc = gc;
        let Err(err) = tree.sweep_step(&mut pos, &mut gc) else {
            return Err(invalid("C1: a step under a failing rule answered"));
        };
        match (gc, &err) {
            (FailingGc::Corrupt, StoreError::Corrupt(text))
                if text.as_str() == "the rule's own check" => {}
            (FailingGc::Starved, StoreError::PoolStarved) => {}
            _ => {
                return Err(invalid(&format!(
                    "C1: {what}, but the step answered {err:?}"
                )));
            }
        }
        assert_eq!(err.sqlstate(), class, "C1: {what}");
        // C2: the mark, one broadcast, the gate's acquire alone, the token.
        assert_eq!(
            pool.poison().class(),
            Some(class),
            "C2 ({what}): the store is marked"
        );
        assert_eq!(
            pool.broadcast_count(),
            broadcasts + 1,
            "C2 ({what}): one broadcast"
        );
        assert_eq!(
            steer.log(),
            vec![TreeEvent::GateAcquired],
            "C2 ({what}): no GateReleased"
        );
        assert_eq!(pos, before, "C2 ({what}): the token as it was");
        // C3: a second step answers `Stopped` and fires no event.
        let Err(err) = tree.sweep_step(&mut pos, &mut NoGc) else {
            return Err(invalid("C3: a step on the marked store answered"));
        };
        assert!(
            matches!(&err, StoreError::Stopped(c) if *c == class),
            "C3 ({what}): {err:?}"
        );
        assert_eq!(
            steer.log(),
            vec![TreeEvent::GateAcquired],
            "C3 ({what}): no event fired"
        );
    }
    Ok(())
}
