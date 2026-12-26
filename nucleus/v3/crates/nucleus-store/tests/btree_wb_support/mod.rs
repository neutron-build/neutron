#![allow(dead_code)]
// Why: the three test binaries (btree_race, btree_floor and btree_harness)
// each declare `mod btree_wb_support;` and use a subset of it, so the rest
// would warn as dead code in each (card A-4a-E-B, Limit 7; the precedent is
// tests/wb_support/mod.rs, tests/btree_support/mod.rs and tests/harness).

//! The fixtures of card A-4a-E-B's tests of `btree` on `WbFile` (Work 5):
//! the store over a backend `P` at a height floor the test states, the pool
//! helpers `btree_support` has for `TreeFile`, the hand-built trees, S2's
//! walk of an image answering each mapped page's bytes, the map-latch probe
//! (Work 4), and the controller of hooks and tree events, written once on
//! the sync facade over `P` so that it runs on OS threads and under the
//! interleaving harness (`ModelSteer` is the harness's name for it).
//!
//! Every wait is on an event a hook or a thread sends, and every bound is a
//! count. Nothing reads a clock. Outside `#[test]` functions the helpers
//! return `Result` and never unwrap; no helper panics, so a harness test's
//! body may call any of them (SF-B9).
//!
//! # Why the store is not `wb_support::wb_pool`
//!
//! `wb_pool` opens a pool below the build's own minimum (at `H_MIN` = 5)
//! through `with_writeback_below_minimum_for_tests`, whose sizing reports
//! the minimum at that floor and a height bound of 0
//! (`sizing.rs`'s `PoolSizing::below_minimum`). A pool at `F_min(3, 3)`
//! frames for trees of height 2 and 3 needs the floor 3 enforced and the
//! height bound 3, which `Pool::with_writeback_at_floor_for_tests` gives
//! (`btree_support::store_at_floor`'s constructor, on `WbFile`). The tests
//! assert `sizing().minimum` against their own `F_min` either way.

use std::cell::Cell as ThreadCell;
use std::collections::VecDeque;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{Scope, ScopedJoinHandle};

use nucleus_env::File;
use nucleus_store::PageId;
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, TreeEvent, TreeHook};
use nucleus_store::buf::{
    FrameId, FrameState, Hold, Hook, HookPoint, ImageMapRoot, PageKey, Pin, Pool, PoolConfig,
    WriteBackConfig,
};
use nucleus_store::entry;
use nucleus_store::map::{self, MapGeometry};
use nucleus_store::meta::Ref;
use nucleus_store::page::{self, PageKind};
use nucleus_store::sync::{Condvar, Mutex, Primitives, StdPrimitives};

use super::btree_support::Shape;
use super::wb_support::file::WbFile;

/// The page size of every fixture (card A-4a-E-B, Work: "Stores are at 4096
/// bytes unless stated").
pub const PS: u32 = 4096;

/// How many slots a fixture's file has: no test fills it, so no slot
/// allocation grows the file.
pub const SLOTS: u64 = 600;

/// How many passes [`evict_everything`] may make: a count, never a clock.
const EVICT_PASSES: usize = 4;

/// `U`, the usable bytes of a page (§3.1's slotted body under the 44-byte
/// headers), as the fixture computes it.
pub fn usable() -> usize {
    page::usable(PS as usize)
}

/// `K_MAX` at the fixture's page size (§3.2): the largest encoded entry key.
pub fn k_max() -> usize {
    page::k_max(PS as usize)
}

/// `Q = ⌊U / 4⌋`: the cost of one maximum cell (§3.2).
pub fn quarter() -> usize {
    usable() / 4
}

/// An error as text.
pub fn said<E: std::fmt::Debug>(e: E) -> String {
    format!("{e:?}")
}

/// An `Invalid` error with `what`: the form a fixture's own refusals take.
pub fn invalid(what: &str) -> StoreError {
    StoreError::Invalid(what.to_string())
}

// ---------------------------------------------------------------- the store

/// The store over a backend `P` (card A-4a-E-B, Work 5): `btree_support`'s
/// `store_at_floor` on `WbFile`, a file `SLOTS` slots long, `frames` frames
/// at `PS`, fanout `fanout`, for `callers` calling threads, at the height
/// floor `h_min` (R-1-memory §4.2: "A test build may lower `H_min`"), so
/// that `sizing().minimum` is `F_min(callers, h_min)` and `height_bound()`
/// is what R-1-memory §4.5 derives from the frames. The pool and its file.
///
/// # Errors
///
/// What `Pool::with_writeback_at_floor_for_tests` and the file give.
pub fn store_at_floor<P: Primitives>(
    frames: u32,
    fanout: u64,
    callers: u32,
    h_min: u32,
) -> Result<(Arc<WbFile>, Pool<WbFile, P>), StoreError> {
    let file = Arc::new(WbFile::new().map_err(StoreError::Env)?);
    file.set_len(SLOTS * u64::from(PS))
        .map_err(StoreError::Env)?;
    let pool = Pool::<WbFile, P>::with_writeback_at_floor_for_tests(
        Arc::clone(&file),
        PoolConfig {
            frames,
            page_size: PS,
            callers,
        },
        WriteBackConfig::fresh(PS, fanout, SLOTS),
        h_min,
    )?;
    Ok((file, pool))
}

/// The map's geometry a fixture's fanout gives, as `wb_support`'s
/// `s2_read_image` takes it.
///
/// # Errors
///
/// [`StoreError::Invalid`] for a fanout outside `2..=max_fanout`.
pub fn geometry(fanout: u64) -> Result<MapGeometry, StoreError> {
    MapGeometry::with_fanout(PS as usize, fanout)
}

// ------------------------------------------------------------ pool helpers

/// Pin `key` through the pool's own map under `hold`; it must be mapped
/// (`wb_support::pin`).
///
/// # Errors
///
/// As the pool, and [`invalid`] for an unmapped key.
pub fn pin<'p, P: Primitives>(
    pool: &'p Pool<WbFile, P>,
    key: PageKey,
    hold: &Hold<'_, '_, WbFile, P>,
) -> Result<Pin<'p, WbFile, P>, StoreError> {
    super::wb_support::pin(pool, key, hold)
}

/// The frame holding `key` (`wb_support::frame_of`).
///
/// # Errors
///
/// As the pool, and [`invalid`] when none does.
pub fn frame_of<P: Primitives>(
    pool: &Pool<WbFile, P>,
    key: PageKey,
) -> Result<FrameId, StoreError> {
    super::wb_support::frame_of(pool, key)
}

/// How many pins the frame holding `key` has ([`Pool::frame_info`]'s count,
/// every holder's, §4.1's included).
///
/// # Errors
///
/// As the pool, and when no frame holds `key`.
pub fn pins_on<P: Primitives>(pool: &Pool<WbFile, P>, key: PageKey) -> Result<u64, StoreError> {
    let f = frame_of(pool, key)?;
    Ok(pool.frame_info(f)?.pins)
}

/// Evict the frame holding `key`: `wb_support::drive::evict_out`, which must
/// give `Obtained`.
///
/// # Errors
///
/// As the pool, and when the frame did not leave the page table.
pub fn evict_out<P: Primitives>(pool: &Pool<WbFile, P>, key: PageKey) -> Result<(), StoreError> {
    super::wb_support::drive::evict_out(pool, key)
}

/// Evict every resident LPID page, then every resident MapLeaf, until
/// nothing is resident (card A-4a-B's `evict_all`, on `WbFile`): a dirty
/// page is written to a fresh slot and its entry set first (§5.2), a
/// MapLeaf after the pages whose §4.1 pins it held are gone. The LPIDs are
/// `1..next_lpid`; a MapLeaf's index is below every LPID it maps, so
/// `0..next_lpid` covers them all.
///
/// # Errors
///
/// As the pool, and [`invalid`] when pages stay resident after
/// [`EVICT_PASSES`] passes.
pub fn evict_everything<P: Primitives>(pool: &Pool<WbFile, P>) -> Result<(), StoreError> {
    for _ in 0..EVICT_PASSES {
        let next = pool.lpid_stats()?.next_lpid;
        for x in 1..next {
            if pool.frame_of(PageKey::Lpid(x))?.is_some() {
                evict_out(pool, PageKey::Lpid(x))?;
            }
        }
        for i in 0..next {
            if pool.frame_of(PageKey::MapLeaf(i))?.is_some() {
                evict_out(pool, PageKey::MapLeaf(i))?;
            }
        }
        if pool.stats()?.resident == 0 {
            return Ok(());
        }
    }
    Err(invalid(&format!(
        "pages stayed resident after {EVICT_PASSES} passes of evict_everything"
    )))
}

/// The free (card A-4a-B, Work 8; S3, "as A-4b's free will make them";
/// `btree_support::free_lpid` on `WbFile`): `wb_support::drive::s3_free`'s
/// composition, in one gated operation. `g = gate_shared()`; pin
/// `MapLeaf(x / fanout)` and `Lpid(x)` under the gate; latch the page
/// exclusively; `old = set_entry(x, Ref::NULL, &g)`; `mark_freed()`; drop
/// the latch; `supersede(old, &g)`; `release_lpid(x)`; drop the pins and
/// `g`. Answers the entry the free replaced.
///
/// # Errors
///
/// As the pool.
pub fn free_lpid<P: Primitives>(
    pool: &Pool<WbFile, P>,
    x: u64,
    fanout: u64,
) -> Result<Ref, StoreError> {
    let g = pool.gate_shared()?;
    let leaf = pin(pool, PageKey::MapLeaf(x / fanout), &Hold::gated(&g))?;
    let page = pin(pool, PageKey::Lpid(x), &Hold::gated(&g))?;
    let mut guard = page.latch_exclusive()?;
    let old = pool.set_entry(x, Ref::NULL, &g)?;
    guard.mark_freed()?;
    drop(guard);
    pool.supersede(old, &g)?;
    pool.release_lpid(x)?;
    drop(page);
    drop(leaf);
    drop(g);
    Ok(old)
}

/// MapLeaf `m`'s current ref (§4.1): its home, or null while no write of its
/// frame has given it one. Read under its MapInner's latch, as
/// `latch_leaf_parent` takes it: a call that may wait for that latch, so
/// make it where no thread is paused holding it.
///
/// # Errors
///
/// As [`Pool::latch_leaf_parent`].
pub fn mapleaf_ref<P: Primitives>(pool: &Pool<WbFile, P>, m: u64) -> Result<Ref, StoreError> {
    let parent = pool.latch_leaf_parent(m)?;
    let r = parent.leaf_ref();
    drop(parent);
    Ok(r)
}

/// What the page table holds for `key`, and whether that frame's page is
/// dirty: `None` when no frame holds it; `Some((frame, None))` when one
/// does but is not `Resident` (a page being loaded); `Some((frame,
/// Some(dirty)))` for a resident one, read under a shared latch tried, never
/// waited for. A table-only read: no load, no wait.
///
/// # Errors
///
/// As the pool, and when the frame's latch was not free.
pub fn frame_state<P: Primitives>(
    pool: &Pool<WbFile, P>,
    key: PageKey,
) -> Result<Option<(FrameId, Option<bool>)>, StoreError> {
    let Some(f) = pool.frame_of(key)? else {
        return Ok(None);
    };
    if pool.frame_info(f)?.state != FrameState::Resident {
        return Ok(Some((f, None)));
    }
    let Some(pin) = pool.pin_frame(f)? else {
        return Ok(Some((f, None)));
    };
    let dirty = match pin.try_latch_shared()? {
        Some(g) => g.is_dirty(),
        None => {
            return Err(invalid(&format!(
                "{key:?}'s frame {f:?} has its latch held"
            )));
        }
    };
    Ok(Some((f, Some(dirty))))
}

/// The resident frames no thread pins whose page is clean (card A-4a-E-B,
/// Work 2's "every resident frame that no thread pins is dirty"): a frame's
/// count less its §4.1 pins is a thread's. Each is read through
/// [`Pool::frame_info`], [`Pool::map_pin_info`] and a latch tried, never
/// waited for. A frame whose latch is held is not a thread-unpinned frame
/// and is passed over.
///
/// # Errors
///
/// As the pool.
pub fn clean_unpinned<P: Primitives>(pool: &Pool<WbFile, P>) -> Result<Vec<FrameId>, StoreError> {
    let reserve = pool.reserve_frames();
    let mut out = Vec::new();
    for f in 0..reserve.start {
        let f = FrameId(f);
        let info = pool.frame_info(f)?;
        if info.state != FrameState::Resident {
            continue;
        }
        let key = info
            .key
            .ok_or_else(|| invalid("a resident frame has no key"))?;
        let dirty_pins = match key {
            PageKey::MapLeaf(_) => pool.map_pin_info(f)?.dirty_pins,
            PageKey::Lpid(_) => 0,
        };
        if info.pins > dirty_pins {
            continue;
        }
        let Some(pin) = pool.pin_frame(f)? else {
            continue;
        };
        if let Some(g) = pin.try_latch_shared()?
            && !g.is_dirty()
        {
            out.push(f);
        }
    }
    Ok(out)
}

/// The resident frames that hold §4.1 pins (card A-4a-E-B, Work 3: "the
/// MapLeafs §4.1's pins hold"), with how many each holds.
///
/// # Errors
///
/// As the pool.
pub fn dirty_pin_holders<P: Primitives>(
    pool: &Pool<WbFile, P>,
) -> Result<Vec<(FrameId, u64)>, StoreError> {
    let reserve = pool.reserve_frames();
    let mut out = Vec::new();
    for f in 0..reserve.start {
        let f = FrameId(f);
        let info = pool.frame_info(f)?;
        if info.state != FrameState::Resident || info.key.is_none() {
            continue;
        }
        let pins = pool.map_pin_info(f)?.dirty_pins;
        if pins > 0 {
            out.push((f, pins));
        }
    }
    Ok(out)
}

// ------------------------------------------------------------- tree fixtures

/// A fixture's leaf cell: an entry key and its entry value, as `Shape`
/// takes it.
pub type Cell = super::btree_support::Cell;

/// A cell of the entry `(user_key, ts)` whose live value fills it to `cost`
/// bytes: `cost − 10` split between the key the entry layout gives and the
/// value (the tag byte, then `0x5A` bytes), as `btree_spec`'s and
/// `btree_split`'s fixtures make theirs.
///
/// # Errors
///
/// [`invalid`] when no such cell exists.
pub fn cell_of_cost(user_key: &[u8], ts: u64, cost: usize) -> Result<Cell, StoreError> {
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

/// The cost of a leaf cell: a 4-byte slot, the 6-byte `klen`/`vlen` header,
/// the key and the value (§3.1's layout).
pub fn cell_cost(c: &Cell) -> usize {
    4 + 6 + c.key.len() + c.value.len()
}

/// A user key of `len` bytes: `byte`, then `len − 2` bytes of `fill`, then
/// `last`. No zero bytes, so its entry key is `len + 10` bytes (§7.2).
///
/// # Errors
///
/// [`invalid`] for `len` below 2.
pub fn user_key_ending(byte: u8, fill: u8, last: u8, len: usize) -> Result<Vec<u8>, StoreError> {
    if len < 2 {
        return Err(invalid("a user key of two bytes or more"));
    }
    let mut k = vec![fill; len];
    if let Some(first) = k.first_mut() {
        *first = byte;
    }
    if let Some(l) = k.last_mut() {
        *l = last;
    }
    Ok(k)
}

/// A user key of the fillers' length: `prefix`, then `0x01` bytes, then
/// `last` ([`filler_cells`]'s shape, for the cell a fixture inserts among
/// them).
///
/// # Errors
///
/// [`invalid`] when the prefix leaves no room.
pub fn user_key_like(prefix: &[u8], last: u8) -> Result<Vec<u8>, StoreError> {
    let len = k_max()
        .checked_sub(10)
        .ok_or_else(|| invalid("K_MAX below a user key's minimum"))?;
    if prefix.len() + 2 > len {
        return Err(invalid("the prefix leaves no room for the key"));
    }
    let mut user = prefix.to_vec();
    user.resize(len - 1, 0x01);
    user.push(last);
    Ok(user)
}

/// A leaf's cells that leave exactly `free` bytes free (card A-4a-C's
/// `target_cells`, with no prunable versions): four cells of maximum-size
/// keys whose user keys are `prefix`, then `0x01` bytes, then `1 + i`, so
/// they ascend and sort after every user key below `prefix`, each holding
/// one live version at `ts`. A leaf of them holds no dead entry: no user
/// key has a second version, so no prune marks anything whatever `w` is.
///
/// # Errors
///
/// [`invalid`] when the cells cannot be made, or leave more free.
pub fn filler_cells(prefix: &[u8], ts: u64, free: usize) -> Result<Vec<Cell>, StoreError> {
    let fill = usable()
        .checked_sub(free)
        .ok_or_else(|| invalid("the leaf's cells leave more than that free"))?;
    let per = fill.div_ceil(4);
    let mut cells = Vec::with_capacity(4);
    let mut left = fill;
    for i in 0..4u8 {
        let cost = left.min(per);
        left -= cost;
        cells.push(cell_of_cost(
            &user_key_like(prefix, i.saturating_add(1))?,
            ts,
            cost,
        )?);
    }
    cells.sort_by(|a, b| a.key.cmp(&b.key));
    let held: usize = cells.iter().map(cell_cost).sum();
    if held != fill {
        return Err(invalid(&format!(
            "the filler cells cost {held}, not the {fill} that leaves {free} free"
        )));
    }
    Ok(cells)
}

/// The cell a fixture inserts after [`filler_cells`] with prefix `[0x01]`:
/// the user key `[0xFF, 0x01 …, last]` at `ts`, of cost `Q` ([`quarter`]),
/// the largest key of a leaf whose fillers start with `0x01`
/// (`btree_split`'s `target_new_cell`).
///
/// # Errors
///
/// As [`cell_of_cost`].
pub fn new_cell(last: u8, ts: u64) -> Result<Cell, StoreError> {
    let len = k_max()
        .checked_sub(10)
        .ok_or_else(|| invalid("K_MAX below a user key's minimum"))?;
    cell_of_cost(&user_key_ending(0xFF, 0x01, last, len)?, ts, quarter())
}

/// A cell of user key `prefix ‖ … ‖ last` at `ts` whose value is `body`:
/// what a fixture inserts into a leaf of [`filler_cells`] with that prefix.
///
/// # Errors
///
/// As [`cell_of_cost`] and `entry::encode_value`.
pub fn small_cell(prefix: &[u8], last: u8, ts: u64, body: &[u8]) -> Result<Cell, StoreError> {
    let key = entry::entry_key(&user_key_like(prefix, last)?, ts);
    let value = entry::encode_value(entry::Tag::Live, body)?;
    Ok(Cell { key, value })
}

/// A fresh page of the pool: `BTree::create`'s empty leaf, its handle
/// dropped. `btree_support::build`'s first step, on `WbFile`.
///
/// # Errors
///
/// As [`BTree::create`].
pub fn fresh_page<P: Primitives>(pool: &Pool<WbFile, P>) -> Result<u64, StoreError> {
    let tree = BTree::create(pool)?;
    let x = tree.root();
    drop(tree);
    Ok(x)
}

/// Rewrite page `x` under its exclusive latch as a first touch does
/// (`btree_support::rewrite`): `mark_dirty(pool.epoch())`, then `body`.
///
/// # Errors
///
/// As the pool and `body`.
pub fn rewrite<P: Primitives>(
    pool: &Pool<WbFile, P>,
    x: u64,
    body: impl FnOnce(&mut [u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
    let mut g = p.latch_exclusive()?;
    let e = pool.epoch()?;
    g.mark_dirty(e)?;
    let out = body(&mut g);
    drop(g);
    drop(p);
    out
}

/// A hand-built inner page over pages the caller names
/// (`btree_support::build_inner_over`): one Inner page whose cells are
/// `(child LPID, separator)` in the order given, with `right` as its
/// right-most child. Answers the page's LPID.
///
/// # Errors
///
/// As the pool, and [`invalid`] when the page does not fit.
pub fn build_inner_over<P: Primitives>(
    pool: &Pool<WbFile, P>,
    cells: &[(u64, Vec<u8>)],
    right: u64,
) -> Result<u64, StoreError> {
    let x = fresh_page(pool)?;
    rewrite(pool, x, |g| {
        page::init_body(g, PageKind::Inner)?;
        for (child, sep) in cells {
            let pos = page::header(g)?.nslots;
            if !page::inner_insert(g, pos, PageId(*child), sep)? {
                return Err(invalid("the fixture's inner page does not fit its page"));
            }
        }
        page::set_right_child(g, PageId(right))?;
        Ok(())
    })?;
    Ok(x)
}

/// A hand-built tree (`btree_support::build`): each page is made by
/// `BTree::create`, then rewritten under its exclusive latch as a first
/// touch does, its cells by `page::leaf_insert` or `page::inner_rebuild`,
/// linked by LPID. Pages are allocated children first, left to right, then
/// the page above them. Answers the top page's LPID.
///
/// # Errors
///
/// As the pool, and [`invalid`] for a shape's page that does not fit.
pub fn build<P: Primitives>(pool: &Pool<WbFile, P>, shape: &Shape) -> Result<u64, StoreError> {
    match shape {
        Shape::Leaf(cells) => {
            let x = fresh_page(pool)?;
            rewrite(pool, x, |g| {
                page::init_body(g, PageKind::Leaf)?;
                for c in cells {
                    let pos = match page::leaf_find(g, &c.key)? {
                        Ok(_) => return Err(invalid("duplicate key in the shape's leaf")),
                        Err(p) => p,
                    };
                    if !page::leaf_insert(g, pos, &c.key, &c.value)? {
                        return Err(invalid("the shape's leaf does not fit its page"));
                    }
                }
                Ok(())
            })?;
            Ok(x)
        }
        Shape::Inner(children, right) => {
            let mut list: Vec<(PageId, Vec<u8>)> = Vec::new();
            for (child, sep) in children {
                let c = build(pool, child)?;
                list.push((PageId(c), sep.clone()));
            }
            let r = build(pool, right)?;
            let x = fresh_page(pool)?;
            rewrite(pool, x, |g| {
                page::init_body(g, PageKind::Inner)?;
                if !page::inner_rebuild(g, &list, PageId(r))? {
                    return Err(invalid("the shape's inner page does not fit its page"));
                }
                Ok(())
            })?;
            Ok(x)
        }
    }
}

/// An inner page over `children` and `right`, its separators sized so that
/// the page has exactly `free` bytes free (`btree_spec`'s
/// `inner_with_free`): each separator is `sep_prefix`, then `i + 1`, then
/// zeros, so that the separators ascend, each lies below every key of a
/// leaf whose cells start with `0x01`, and a page's separators all lie
/// above those of the page above it when `sep_prefix` is longer by one
/// byte per level (`[0x00]` at the root, `[0x00, 0xFF]` below, ...) and
/// that byte is above the index byte. Answers the page's LPID.
///
/// # Errors
///
/// [`invalid`] when the separators cannot be sized; as the pool.
pub fn inner_with_free<P: Primitives>(
    pool: &Pool<WbFile, P>,
    children: &[u64],
    right: u64,
    free: usize,
    sep_prefix: &[u8],
) -> Result<u64, StoreError> {
    let n = children.len();
    let overhead = 14 * n;
    let seps = usable()
        .checked_sub(free)
        .and_then(|u| u.checked_sub(overhead))
        .and_then(|u| u.checked_sub(n.saturating_mul(sep_prefix.len().saturating_add(1))))
        .ok_or_else(|| invalid("the fixture's inner page cannot leave that much free"))?;
    if n == 0 || seps < n || seps > n * k_max() {
        return Err(invalid(&format!(
            "the fixture's inner page needs {seps} zero bytes over {n} cells"
        )));
    }
    let (q, r) = (seps / n, seps % n);
    let mut cells: Vec<(u64, Vec<u8>)> = Vec::with_capacity(n);
    for (i, c) in children.iter().enumerate() {
        let len = q + usize::from(i < r);
        let mut sep = sep_prefix.to_vec();
        sep.push(u8::try_from(i + 1).map_err(|_| invalid("too many children"))?);
        sep.resize(sep.len() + len, 0x00);
        cells.push((*c, sep));
    }
    build_inner_over(pool, &cells, right)
}

/// The separator prefix of the inner page `levels` above the leaf, for
/// [`inner_with_free`]: `[0x00]` at the page above the leaf, then one more
/// `0xFF` byte per level, so that each page's separators lie above those
/// of the page above it.
pub fn sep_prefix(levels_above_leaf: u64) -> Vec<u8> {
    let mut out = vec![0x00];
    out.extend(std::iter::repeat_n(
        0xFF,
        usize::try_from(levels_above_leaf).unwrap_or(0),
    ));
    out
}

/// A leaf of [`filler_cells`] leaving `free` bytes free: the page's LPID.
///
/// # Errors
///
/// As [`filler_cells`] and [`build`].
pub fn full_leaf<P: Primitives>(
    pool: &Pool<WbFile, P>,
    prefix: &[u8],
    free: usize,
) -> Result<u64, StoreError> {
    build(pool, &Shape::leaf(filler_cells(prefix, 5, free)?))
}

/// What a tree of height 2 or 3 hands a test: the root, the full target
/// leaf, the other pages, and the inner page between them at height 3.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tall {
    /// The root's LPID.
    pub root: u64,
    /// The target leaf's LPID: the right-most leaf, full.
    pub target: u64,
    /// The filler leaves under the inner pages.
    pub fillers: Vec<u64>,
    /// The inner page between the root and the target: `Some` at height 3.
    pub parent: Option<u64>,
}

impl Tall {
    /// Every page of the tree, the root first.
    pub fn pages(&self) -> Vec<u64> {
        let mut out = vec![self.root];
        if let Some(p) = self.parent {
            out.push(p);
        }
        out.extend(self.fillers.iter().copied());
        out.push(self.target);
        out
    }
}

/// A tree of height 2 whose target leaf is full (card A-4a-E-B, Work 2's
/// trees `X` and `Y`): a root with room over one empty leaf and, as its
/// right-most child, a leaf of [`filler_cells`] leaving 30 bytes free, so
/// that [`new_cell`] (cost `Q`) does not fit and the leaf splits while the
/// root absorbs: one new LPID.
///
/// # Errors
///
/// As the pool and the fixtures.
pub fn tree_of_height_2<P: Primitives>(pool: &Pool<WbFile, P>) -> Result<Tall, StoreError> {
    let filler = fresh_page(pool)?;
    let target = full_leaf(pool, &[0x01], 30)?;
    let root = build_inner_over(pool, &[(filler, vec![0x00, 0x01])], target)?;
    Ok(Tall {
        root,
        target,
        fillers: vec![filler],
        parent: None,
    })
}

/// A tree of height 3 whose target leaf is full under a full parent under a
/// full root (card A-4a-E-B, Work 3's trees `X` and `Y`): the target leaf
/// leaves 30 bytes free, the parent and the root have no room
/// ([`inner_with_free`] at 0), each over `fillers` empty leaves with the
/// page below as its right-most child, so that an insert's split cascades
/// to the root and allocates `h + 1` = 4 LPIDs (§6.3: the root's split
/// makes two pages). The pool's height bound must admit the tree's fourth
/// level (§5.4: "no root split makes a tree taller than `H`").
///
/// # Errors
///
/// As the pool and the fixtures.
pub fn tree_of_height_3<P: Primitives>(
    pool: &Pool<WbFile, P>,
    fillers: usize,
) -> Result<Tall, StoreError> {
    let mut below = Vec::with_capacity(fillers);
    for _ in 0..fillers {
        below.push(fresh_page(pool)?);
    }
    let target = full_leaf(pool, &[0x01], 30)?;
    let parent = inner_with_free(pool, &below, target, 0, &[0x00, 0xFF])?;
    let mut above = Vec::with_capacity(fillers);
    for _ in 0..fillers {
        above.push(fresh_page(pool)?);
    }
    let root = inner_with_free(pool, &above, parent, 0, &[0x00])?;
    below.extend(above);
    Ok(Tall {
        root,
        target,
        fillers: below,
        parent: Some(parent),
    })
}

/// The pages of a tree, ascending ([`BTree::pages`]).
///
/// # Errors
///
/// As [`BTree::pages`].
pub fn pages_of<P: Primitives>(pool: &Pool<WbFile, P>, root: u64) -> Result<Vec<u64>, StoreError> {
    BTree::at(pool, root).pages()
}

/// A page's cells as `page`'s readers give them: a leaf's `(key, value)`
/// cells in slot order, or an inner page's `(child, separator)` cells and
/// its right-most child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cells {
    /// A Leaf page's cells.
    Leaf(Vec<(Vec<u8>, Vec<u8>)>),
    /// An Inner page's cells and its right-most child.
    Inner(Vec<(u64, Vec<u8>)>, u64),
}

/// The cells of the page in `bytes` (one page image, as a pin or S2's walk
/// gives it).
///
/// # Errors
///
/// [`StoreError::Corrupt`] for bytes that do not decode as a tree page.
pub fn cells_in(bytes: &[u8]) -> Result<Cells, StoreError> {
    let h = page::header(bytes)?;
    let mut out = match h.kind {
        PageKind::Leaf => Cells::Leaf(Vec::with_capacity(h.nslots)),
        PageKind::Inner => Cells::Inner(Vec::with_capacity(h.nslots), h.right_child.0),
    };
    for i in 0..h.nslots {
        match &mut out {
            Cells::Leaf(cells) => {
                let (k, v) = page::leaf_cell(bytes, i)?;
                cells.push((k.to_vec(), v.to_vec()));
            }
            Cells::Inner(cells, _) => {
                let (c, s) = page::inner_cell(bytes, i)?;
                cells.push((c.0, s.to_vec()));
            }
        }
    }
    Ok(out)
}

/// The cells of page `x`, read through the pool under a shared latch.
///
/// # Errors
///
/// As the pool and [`cells_in`].
pub fn cells_of<P: Primitives>(pool: &Pool<WbFile, P>, x: u64) -> Result<Cells, StoreError> {
    let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let out = cells_in(&g);
    drop(g);
    drop(p);
    out
}

/// The leak check (`btree_support::leak_check`, I-LPID-EXACT in memory,
/// §4.3): the LPIDs in `[1, next_lpid)` that `lpid_is_free` calls allocated
/// equal the union of every tree's `pages()`.
///
/// # Errors
///
/// As the pool, and [`invalid`] for a leak or a page two trees reach.
pub fn leak_check<P: Primitives>(pool: &Pool<WbFile, P>, trees: &[u64]) -> Result<(), StoreError> {
    let next = pool.lpid_stats()?.next_lpid;
    let mut allocated = Vec::new();
    for x in 1..next {
        if !pool.lpid_is_free(x)? {
            allocated.push(x);
        }
    }
    let mut reached = BTreeSet::new();
    for root in trees {
        for x in pages_of(pool, *root)? {
            if !reached.insert(x) {
                return Err(invalid(&format!("two of the trees reach LPID {x}")));
            }
        }
    }
    let reached: Vec<u64> = reached.into_iter().collect();
    if allocated != reached {
        return Err(invalid(&format!(
            "a leak: the allocated LPIDs are {allocated:?} and the pages reached are {reached:?}"
        )));
    }
    Ok(())
}

// ----------------------------------------------------------- S2's tree walk

/// S2's read-back of an image for a tree test (card A-4a-E-B, Work 5;
/// S-STORE §15 S2: "image `k`'s map from the slot step 2 records for its
/// root; each page from the slot that map names, with its CRC checked"):
/// the walk of `wb_support::ckpt::s2_read_image`, through `WbFile::peek`
/// and A-2's codecs (`page::verify`, `map::check_map_page`) and never the
/// pool, answering each mapped LPID's verified page bytes, by LPID. The map
/// pages are verified and walked; only the LPIDs are answered.
///
/// # Errors
///
/// The first read or check that fails, as text.
pub fn s2_tree_pages(
    file: &WbFile,
    root: ImageMapRoot,
    geom: &MapGeometry,
) -> Result<BTreeMap<u64, Vec<u8>>, String> {
    /// The page at `slot`, verified against `r` and `id`.
    fn page_at(file: &WbFile, slot: u64, r: &Ref, id: u64) -> Result<Vec<u8>, String> {
        let bytes = file.peek(slot * u64::from(PS), PS as usize).map_err(said)?;
        page::verify(&bytes, r, id).map_err(said)?;
        Ok(bytes)
    }
    /// The map page at `(level, index)` through `r`, walked.
    fn walk(
        file: &WbFile,
        geom: &MapGeometry,
        out: &mut BTreeMap<u64, Vec<u8>>,
        level: u8,
        index: u64,
        r: Ref,
    ) -> Result<(), String> {
        let id = map::position_id(map::Radix::Map, level, index).map_err(said)?;
        let bytes = page_at(file, r.slot, &r, id)?;
        map::check_map_page(&bytes, geom, level, index).map_err(said)?;
        let f = geom.fanout();
        for c in 0..f {
            let cr = map::map_ref(&bytes, geom, c).map_err(said)?;
            if cr.is_null() {
                continue;
            }
            if level == 0 {
                let x = index * f + c;
                out.insert(x, page_at(file, cr.slot, &cr, x)?);
            } else {
                let (cl, ci) = geom.child(level, index, c).map_err(said)?;
                walk(file, geom, out, cl, ci, cr)?;
            }
        }
        Ok(())
    }
    if root.root.is_null() {
        return Err("the image root is null".into());
    }
    let mut out = BTreeMap::new();
    walk(file, geom, &mut out, root.level, 0, root.root)?;
    Ok(out)
}

/// What [`image_check`] judges an image against (card A-4a-G).
pub struct ImageOf<'a> {
    /// The trees, each with its root LPID and its name.
    pub trees: &'a [(u64, &'static str)],
    /// The spares' roots: every LPID allocated, and mapped.
    pub spares: &'a [u64],
    /// The cell each insert added: `get` of its key answers its value.
    pub new: &'a Cell,
    /// The first LPID under `M`: it and `a + 1` are mapped.
    pub a: u64,
    /// The map's fanout, for the geometry the image's map pages are checked
    /// with.
    pub fanout: u64,
}

/// S2's image check (card A-4a-E-B, Work 2; card A-4a-G moves it here from
/// `btree_race.rs` so that the harness's run (3) makes it too): both trees'
/// `check()` and `get` of the new entries; every LPID allocated, as both
/// trees' `pages()` and the spares' roots give it; each mapped tree page's
/// cells as the controller reads them through the pool; then everything
/// evicted, one flip, step 2 whole, and the image read back through the file.
/// After the flip the controller loads nothing through the pool (Limit 5;
/// what does not hold is pushed on `problems`).
///
/// # Errors
///
/// As the pool, the file and step 2 give them: a fixture's refusal ends the
/// check; what was recorded on `problems` stays.
pub fn image_check<P: Primitives>(
    pool: &Pool<WbFile, P>,
    file: &WbFile,
    of: ImageOf<'_>,
    problems: &mut Vec<String>,
) -> Result<(), StoreError> {
    for (root, name) in of.trees {
        let tree = BTree::at(pool, *root);
        if let Err(e) = tree.check() {
            problems.push(format!("{name}.check(): {e}"));
        }
        match tree.get(&of.new.key) {
            Ok(Some(v)) if v == of.new.value => {}
            other => problems.push(format!(
                "{name}'s get of its new entry gave {}",
                said(other)
            )),
        }
    }
    let mut expected: BTreeSet<u64> = BTreeSet::new();
    for (root, _) in of.trees {
        match pages_of(pool, *root) {
            Ok(pages) => expected.extend(pages),
            Err(e) => problems.push(format!("the pages of {root}: {e:?}")),
        }
    }
    expected.extend(of.spares.iter().copied());
    let mut before: BTreeMap<u64, Cells> = BTreeMap::new();
    for &page in &expected {
        match cells_of(pool, page) {
            Ok(cells) => {
                before.insert(page, cells);
            }
            Err(e) => problems.push(format!("the cells of {page} through the pool: {e:?}")),
        }
    }
    // Nothing is mutated between: every dirty page is written in epoch 1, so
    // that no MapLeaf is dirty at the flip and step 2 adopts no entry.
    evict_everything(pool)?;
    let e = super::wb_support::drive::s1_flip(pool)?;
    if e != 2 {
        return Err(invalid(&format!("the flip gave epoch {e}, not 2")));
    }
    let root = super::wb_support::ckpt::s1_checkpoint(pool)?;
    if root.image != 1 {
        return Err(invalid(&format!(
            "step 2 built image {}, not 1",
            root.image
        )));
    }
    let pages = s2_tree_pages(file, root, &geometry(of.fanout)?).map_err(|e| invalid(&e))?;
    let mapped: BTreeSet<u64> = pages.keys().copied().collect();
    if mapped != expected {
        problems.push(format!(
            "the image maps {mapped:?}, where every LPID allocated is {expected:?}"
        ));
    }
    for page in [of.a, of.a + 1] {
        if !mapped.contains(&page) {
            problems.push(format!("the image does not map {page}"));
        }
    }
    for (page, bytes) in &pages {
        match (before.get(page), cells_in(bytes)) {
            (Some(cells), Ok(read)) if &read == cells => {}
            (Some(cells), Ok(read)) => problems.push(format!(
                "the image's page {page} holds {read:?}, where the pool held {cells:?}"
            )),
            (None, Ok(_)) => problems.push(format!(
                "the image maps {page}, which no tree's pages() reached"
            )),
            (_, Err(e)) => problems.push(format!("the image's page {page} does not decode: {e:?}")),
        }
    }
    Ok(())
}

// --------------------------------------------------------- the map-latch probe

/// The controller's report tag for the probe thread's `MapLatchWaiting`
/// (Work 4).
pub const PROBE_WAITING: &str = "probe waiting";

/// Arm the probe's report: every `MapLatchWaiting` for `MapLeaf(m)` on the
/// probe's thread.
///
/// # Errors
///
/// The facade's, as text.
pub fn arm_probe<P: Primitives>(ctl: &Ctl<Tag, P>, m: u64) -> Result<(), String> {
    ctl.report(PROBE_WAITING, move |msg| {
        matches!(
            msg,
            Msg::Pool {
                tag: Tag::Probe,
                point: HookPoint::MapLatchWaiting,
                key: PageKey::MapLeaf(i),
                ..
            } if *i == m
        )
    })
}

/// Dirty one spare (card A-4a-E-B, Work 2's "a pin and an insert that
/// fits"): a pin on the spare's page (a load), an insert that fits its
/// empty leaf root, the pin dropped.
///
/// # Errors
///
/// As the pool, and when the insert did not answer `New`.
pub fn dirty_spare<P: Primitives>(pool: &Pool<WbFile, P>, spare: u64) -> Result<(), StoreError> {
    let p = pin(pool, PageKey::Lpid(spare), &Hold::nothing())?;
    let prefix = [0x02, u8::try_from(spare % 251).unwrap_or(0)];
    let cell = small_cell(&prefix, 1, 5, &[0x5A; 8])?;
    let out = BTree::at(pool, spare).insert(&cell.key, &cell.value, 0);
    drop(p);
    match out {
        Ok(nucleus_store::btree::Inserted::New) => Ok(()),
        other => Err(invalid(&format!(
            "the spare {spare}'s insert that fits gave {other:?}"
        ))),
    }
}

/// The fill (card A-4a-E-B, Work 2): evict every clean page no thread pins
/// and dirty spares, each by a pin and an insert that fits, until no frame
/// is free and every resident frame no thread pins is dirty, so that the
/// next frame acquisition must evict a dirty page. A fixture states enough
/// spares, and the OS-thread variants assert that spares alone filled the
/// pool; when they run out first, the frames still free are taken by the
/// caller's own reservations, which it holds until its threads ended (the
/// harness's run (3), whose step budget admits one spare: RESULT, judgment
/// calls). Answers how many spares were dirtied and how many frames were
/// reserved.
///
/// # Errors
///
/// As the pool, and when a thread-unpinned frame stays clean.
pub fn fill<'p, P: Primitives>(
    pool: &'p Pool<WbFile, P>,
    spares: &[u64],
    reservations: &mut Vec<nucleus_store::buf::FrameReservation<'p, WbFile, P>>,
) -> Result<(usize, usize), StoreError> {
    let mut dirtied = 0;
    for &spare in spares {
        if pool.stats()?.free == 0 {
            break;
        }
        for f in clean_unpinned(pool)? {
            let key = pool
                .frame_info(f)?
                .key
                .ok_or_else(|| invalid("a resident frame has no key"))?;
            evict_out(pool, key)?;
        }
        if pool.stats()?.free == 0 {
            break;
        }
        dirty_spare(pool, spare)?;
        dirtied += 1;
    }
    let mut reserved = 0;
    while pool.stats()?.free > 0 {
        reservations.push(pool.reserve_with(&Hold::nothing())?);
        reserved += 1;
        if reserved > usize::try_from(pool.frames()).unwrap_or(usize::MAX) {
            return Err(invalid("the fill's reservations did not end"));
        }
    }
    let clean = clean_unpinned(pool)?;
    if !clean.is_empty() {
        return Err(invalid(&format!(
            "the fill left these thread-unpinned frames clean: {clean:?}"
        )));
    }
    Ok((dirtied, reserved))
}

/// The map-latch probe (card A-4a-E-B, Work 4): on scope `s`, a probe thread
/// named [`Tag::Probe`] calls `latch_leaf_parent(M)`, which takes no gate
/// (cmap.rs: it reads the map's node list and takes the MapInner's cell),
/// and drops the guard at once. The controller, having armed
/// [`arm_probe`], waits for `Done(Probe)` (the latch was free) or the
/// report (it was held); a probe that parks stays parked until the
/// controller's mark ends its wait. The join handle, for the controller to
/// join before it asserts.
pub fn spawn_probe<'scope, 'env, P: Primitives>(
    s: &'scope Scope<'scope, 'env>,
    ctl: &Ctl<Tag, P>,
    pool: &'scope Arc<Pool<WbFile, P>>,
    m: u64,
) -> ScopedJoinHandle<'scope, Result<(), StoreError>> {
    let ctl = ctl.clone();
    s.spawn(move || {
        set_tag(Tag::Probe);
        let _done = DoneOnDrop {
            ctl: ctl.clone(),
            tag: Tag::Probe,
        };
        let parent = pool.latch_leaf_parent(m)?;
        drop(parent);
        Ok(())
    })
}

// ---------------------------------------------------------------- the threads

/// Which OS thread a hook fires on, in the OS-thread tests: the controller's
/// own, A's and B's (the race variants), the two inserts I1 and I2, the
/// hook's thread Z and S1's flip thread (the pool-floor variant), and the
/// map-latch probe's.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Tag {
    /// The controller's tag, a thread's before it is named.
    #[default]
    Ctl,
    /// A, the insert into `X`.
    A,
    /// B, the insert into `Y`.
    B,
    /// I1, the insert into `X` of the pool-floor variant.
    I1,
    /// I2, the insert into `Y` of the pool-floor variant.
    I2,
    /// Z, the hook's thread, which inserts into the third tree.
    Z,
    /// S1's flip thread.
    Flip,
    /// The map-latch probe.
    Probe,
}

thread_local! {
    static TAG: ThreadCell<Tag> = const { ThreadCell::new(Tag::Ctl) };
}

/// Name the calling thread (card A-4a-E-B, Work 3's pin tracker: "a pool
/// hook on `Pinned` and `Unpinned`, keyed by a thread tag").
pub fn set_tag(t: Tag) {
    TAG.with(|c| c.set(t));
}

/// The calling thread's name.
pub fn tag() -> Tag {
    TAG.with(ThreadCell::get)
}

/// The model checker's identity of the running task: the harness tests'
/// thread tag, as `wb_harness.rs`'s `shuttle_tag` and `track::Tracker`'s.
pub fn shuttle_tag() -> usize {
    shuttle::current::get_current_task().map_or(usize::MAX, usize::from)
}

/// Run `f` on scope `s` as thread `which`, a thread the controller steers:
/// it is named before anything it does, and sends `Done(which)` when its
/// closure ends, by a panic included.
pub fn spawn<'scope, 'env, T: Send + 'scope>(
    s: &'scope Scope<'scope, 'env>,
    ctl: &Ctl<Tag, StdPrimitives>,
    which: Tag,
    f: impl FnOnce() -> T + Send + 'scope,
) -> ScopedJoinHandle<'scope, T> {
    let ctl = ctl.clone();
    s.spawn(move || {
        set_tag(which);
        let _done = DoneOnDrop { ctl, tag: which };
        f()
    })
}

// -------------------------------------------------------------- the controller

/// What the controller receives: a pool hook firing, or a tree event, each
/// with the tag of the thread it fired on.
#[derive(Debug, Clone, PartialEq)]
pub enum Msg<T: ThreadTag> {
    /// The pool's hook fired.
    Pool {
        /// The thread it fired on.
        tag: T,
        /// The point.
        point: HookPoint,
        /// The key.
        key: PageKey,
        /// The frame.
        frame: FrameId,
    },
    /// A tree's hook fired.
    Tree {
        /// The thread it fired on.
        tag: T,
        /// The event.
        event: TreeEvent,
    },
}

impl<T: ThreadTag> Msg<T> {
    /// The thread's tag.
    pub fn tag(&self) -> T {
        match self {
            Msg::Pool { tag, .. } | Msg::Tree { tag, .. } => *tag,
        }
    }

    /// The pool firing, if this is one.
    pub fn pool(&self) -> Option<(HookPoint, PageKey, FrameId)> {
        match self {
            Msg::Pool {
                point, key, frame, ..
            } => Some((*point, *key, *frame)),
            Msg::Tree { .. } => None,
        }
    }

    /// The tree event, if this is one.
    pub fn tree(&self) -> Option<&TreeEvent> {
        match self {
            Msg::Tree { event, .. } => Some(event),
            Msg::Pool { .. } => None,
        }
    }

    /// Whether this is a pool firing of `point` on `t`'s thread.
    pub fn is_pool(&self, t: T, point: HookPoint) -> bool
    where
        T: PartialEq,
    {
        matches!(self, Msg::Pool { tag, point: p, .. } if *tag == t && *p == point)
    }

    /// Whether this is a pool firing of `point` for `key`, on any thread.
    pub fn is_pool_at(&self, point: HookPoint, key: PageKey) -> bool {
        matches!(self, Msg::Pool { point: p, key: k, .. } if *p == point && *k == key)
    }

    /// Whether this is the tree event `event` on `t`'s thread.
    pub fn is_tree(&self, t: T, event: &TreeEvent) -> bool
    where
        T: PartialEq,
    {
        matches!(self, Msg::Tree { tag, event: e } if *tag == t && e == event)
    }
}

/// What the controller takes from its queue.
#[derive(Debug, Clone, PartialEq)]
pub enum Seen<T: ThreadTag> {
    /// A thread reached an armed pause and is blocked there until released.
    Arrived(&'static str, Msg<T>),
    /// A reported message fired, and the thread went on.
    Reported(&'static str, Msg<T>),
    /// A thread's closure ended (sent on its way out, even by a panic).
    Done(T),
    /// A note a thread sent in words ([`Ctl::note`]).
    Note(&'static str),
    /// No sender is left (never expected: the controller holds one).
    Disconnected,
}

impl<T: ThreadTag> Seen<T> {
    /// Whether this is `Reported(tag, ..)` for a pool firing of `point` on
    /// `t`'s thread.
    pub fn reported_pool(&self, tag: &str, t: T, point: HookPoint) -> bool
    where
        T: PartialEq,
    {
        matches!(self, Seen::Reported(at, msg) if *at == tag && msg.is_pool(t, point))
    }

    /// Whether this is `Reported(tag, ..)` for the tree event `event` on
    /// `t`'s thread.
    pub fn reported_tree(&self, tag: &str, t: T, event: &TreeEvent) -> bool
    where
        T: PartialEq,
    {
        matches!(self, Seen::Reported(at, msg) if *at == tag && msg.is_tree(t, event))
    }
}

/// A thread as the tracker sees it: its reader mark and the pins it holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Thread {
    /// The thread has taken a tree page's latch since its last
    /// `LatchTaking`, and released none by a restart (the reader's rule).
    pub marked: bool,
    /// The MapLeaf pins it holds.
    pub leaf_pins: Vec<PageKey>,
    /// The tree-page pins it holds.
    pub page_pins: Vec<PageKey>,
    /// The most MapLeaf pins it held at once.
    pub max_leaf_pins: usize,
    /// The most tree-page pins it held at once.
    pub max_page_pins: usize,
}

/// The controller's rules, each off until a test sets it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rules<T: ThreadTag> {
    /// No thread may hold more MapLeaf pins, or tree-page pins, than this:
    /// card A-4a-E-B, Work 3's `h + 2` and `2 × (h + 2)`.
    pub pin_limits: Option<(usize, usize)>,
    /// The reader's rule (§15 I-LATCH's cold variant): a violation at any
    /// `LoadPublished`, `LoadRead` or `LoadWaiting` on a marked thread.
    pub reader_rule: bool,
    /// The thread the reader's rule watches; `None` for every thread.
    pub reader_tag: Option<T>,
    /// The page whose latch marks the reader: the parent it holds while it
    /// meets the cold child. Its own load of the child takes that child's
    /// frame latch (§5.4 "The load", P8), which must not mark it.
    pub reader_latch_key: Option<PageKey>,
    /// A violation at any `UnpinWait` (§5.4: a pool at its minimum completes
    /// every operation).
    pub no_unpin_wait: bool,
    /// The restart budget: at the `(n + 1)`-th `Restart` every pause is
    /// disarmed and a violation is recorded, so a looping operation ends its
    /// test instead of hanging it. 0 is no budget.
    pub restart_budget: usize,
    /// How many `Restart` events were seen.
    pub restarts: usize,
    /// The MapLeaf keys whose pins the tracker does not count: a thread's
    /// L5 pin of the MapLeaf of a page it will dirty (§5.6: they are
    /// `R_MAP`'s, not a per-thread term).
    pub uncounted: std::collections::HashSet<PageKey>,
}

/// What a thread tag is: `Copy`, `Debug`, `Eq`, `Hash` and `Send`, so that a
/// controller can key its threads by it and its hooks can cross threads.
pub trait ThreadTag: Copy + Debug + Eq + Hash + Send + 'static {}

impl<T: Copy + Debug + Eq + Hash + Send + 'static> ThreadTag for T {}

impl<T: ThreadTag> Default for Rules<T> {
    fn default() -> Self {
        Rules {
            pin_limits: None,
            reader_rule: false,
            reader_tag: None,
            reader_latch_key: None,
            no_unpin_wait: false,
            restart_budget: 0,
            restarts: 0,
            uncounted: Default::default(),
        }
    }
}

/// A predicate on a message.
pub type Pred<T> = Arc<dyn Fn(&Msg<T>) -> bool + Send + Sync>;

struct Pause<T: ThreadTag> {
    tag: &'static str,
    pred: Pred<T>,
    once: bool,
    spent: bool,
    go: bool,
}

struct Shared<T: ThreadTag, P: Primitives> {
    /// The armed pauses, on the facade: a paused thread waits on `wake`.
    pauses: Mutex<P, Vec<Pause<T>>>,
    wake: Condvar<P>,
    /// Whether any pause was ever armed: nothing takes `pauses` before one
    /// is.
    armed: AtomicBool,
    /// The controller's queue, on the facade, so that its wait is a step
    /// the model checker schedules (a task blocked in a `std` wait never
    /// yields, and starves every other).
    events: Mutex<P, VecDeque<Seen<T>>>,
    woke: Condvar<P>,
    /// The tracker, the log and the reports: test code under `std` mutexes,
    /// as `track::Tracker`'s state is (card A-4c0's rule F2 does not apply
    /// to it), so that a firing costs the model checker one step at most.
    reports: StdMutex<Vec<(&'static str, Pred<T>)>>,
    log: StdMutex<Vec<Msg<T>>>,
    rules: StdMutex<Rules<T>>,
    threads: StdMutex<HashMap<T, Thread>>,
    violations: StdMutex<Vec<String>>,
}

impl<T: ThreadTag, P: Primitives> Shared<T, P> {
    /// Send `e` to the controller (it keeps the receiver for the whole
    /// test, so a closed channel is nothing).
    fn send(&self, e: Seen<T>) -> Result<(), StoreError> {
        let mut events = self.events.lock()?;
        events.push_back(e);
        self.woke.notify_all();
        Ok(())
    }

    /// The rules and the tracker: the budget, then the per-thread state a
    /// firing changes, and the violation any of them records. A hook fires
    /// holding no pool mutex, and this holds no controller mutex when it
    /// returns. `Ok(true)` when the restart budget was passed, so that the
    /// caller skips the pauses.
    fn track(&self, msg: &Msg<T>) -> bool {
        let over = {
            let mut rules = self
                .rules
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if matches!(
                msg,
                Msg::Tree {
                    event: TreeEvent::Restart { .. },
                    ..
                }
            ) {
                rules.restarts += 1;
                rules.restart_budget > 0 && rules.restarts > rules.restart_budget
            } else {
                false
            }
        };
        if over {
            let seen = self.rules.lock().map(|r| r.restarts).unwrap_or(0);
            self.violations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(format!(
                    "restart budget exceeded: this is Restart number {seen}"
                ));
            // Every pause is disarmed, so that the looping thread ends.
            if let Ok(mut pauses) = self.pauses.lock() {
                for p in pauses.iter_mut() {
                    p.spent = true;
                    p.go = true;
                }
            }
            self.wake.notify_all();
            return true;
        }
        let rules = self
            .rules
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let quiet = rules.pin_limits.is_none() && !rules.reader_rule && !rules.no_unpin_wait;
        if quiet {
            return false;
        }
        let mut threads = self
            .threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tag = msg.tag();
        let thread = threads.entry(tag).or_default();
        let mut violation: Option<String> = None;
        match msg {
            Msg::Pool { point, key, .. } => match *point {
                HookPoint::Pinned => {
                    let counted = match key {
                        PageKey::MapLeaf(_) => !rules.uncounted.contains(key),
                        PageKey::Lpid(_) => true,
                    };
                    if counted {
                        if matches!(key, PageKey::MapLeaf(_)) {
                            thread.leaf_pins.push(*key);
                            thread.max_leaf_pins = thread.max_leaf_pins.max(thread.leaf_pins.len());
                        } else {
                            thread.page_pins.push(*key);
                            thread.max_page_pins = thread.max_page_pins.max(thread.page_pins.len());
                        }
                        if let Some((leaves, pages)) = rules.pin_limits
                            && (thread.leaf_pins.len() > leaves || thread.page_pins.len() > pages)
                        {
                            violation = Some(format!(
                                "a thread holds {} MapLeaf pins and {} tree-page pins, past \
                                 {leaves} and {pages}: {msg:?}",
                                thread.leaf_pins.len(),
                                thread.page_pins.len()
                            ));
                        }
                    }
                }
                HookPoint::Unpinned => {
                    if matches!(key, PageKey::MapLeaf(_)) {
                        if let Some(at) = thread.leaf_pins.iter().position(|k| k == key) {
                            thread.leaf_pins.remove(at);
                        }
                    } else if let Some(at) = thread.page_pins.iter().position(|k| k == key) {
                        thread.page_pins.remove(at);
                    }
                }
                HookPoint::LatchTaking => {
                    if rules.reader_latch_key.is_none_or(|k| k == *key) {
                        thread.marked = true;
                    }
                }
                HookPoint::LoadPublished | HookPoint::LoadRead | HookPoint::LoadWaiting => {
                    if rules.reader_rule
                        && thread.marked
                        && rules.reader_tag.is_none_or(|t| t == tag)
                    {
                        violation = Some(format!(
                            "a marked thread reached {point:?} for {key:?}: {msg:?}"
                        ));
                    }
                }
                HookPoint::UnpinWait if rules.no_unpin_wait => {
                    violation = Some(format!("a frame acquisition waited for an unpin: {msg:?}"));
                }
                _ => {}
            },
            Msg::Tree {
                event: TreeEvent::ReaderRestart { .. },
                ..
            } => thread.marked = false,
            Msg::Tree { .. } => {}
        }
        if let Some(text) = violation {
            self.violations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(text);
            return true;
        }
        false
    }

    /// The hooks' body: the tracker, the log, then one armed pause whose
    /// predicate matches (it sends `Arrived` and blocks until released),
    /// else every report whose predicate matches. A pause waits on the
    /// condition variable with the pause list released, so no other
    /// thread's hook call is held by it. `Ok(true)` when this firing
    /// recorded a violation (the restart budget's included).
    fn fire(&self, msg: Msg<T>) -> Result<bool, StoreError> {
        let violated = self.track(&msg);
        if violated {
            return Ok(true);
        }
        self.log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(msg.clone());
        if self.armed.load(Ordering::SeqCst) {
            let mut pauses = self.pauses.lock()?;
            let armed = pauses.iter().position(|p| !p.spent && (p.pred)(&msg));
            if let Some(at) = armed {
                let tag = pauses.get(at).map_or("", |p| p.tag);
                if let Some(p) = pauses.get_mut(at)
                    && p.once
                {
                    p.spent = true;
                }
                drop(pauses);
                self.send(Seen::Arrived(tag, msg))?;
                let mut pauses = self.pauses.lock()?;
                while pauses.get(at).is_some_and(|p| !p.go) {
                    pauses = self.wake.wait(pauses)?;
                }
                if let Some(p) = pauses.get_mut(at) {
                    p.go = false;
                }
                return Ok(false);
            }
        }
        let tags: Vec<&'static str> = self
            .reports
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(_, pred)| pred(&msg))
            .map(|(tag, _)| *tag)
            .collect();
        for tag in tags {
            self.send(Seen::Reported(tag, msg.clone()))?;
        }
        Ok(false)
    }
}

/// The controller of hooks and tree events (card A-4a-E-B, Work 5's
/// `ModelSteer`, which is this on the harness's backend): `ModelPauser`'s
/// calls (`pause_at`, `report`, `next_event`, `release`, `release_all`,
/// `hook`) over [`Msg`], keyed by a thread tag `T` that `tag` answers for
/// the calling thread, on the sync facade over `P`, so that the model
/// checker schedules every pause. One-shot and recurring pauses by a
/// predicate on [`Msg`], reports, a log of every message, a per-thread
/// tracker (the reader's mark and the pins a thread holds) with the rules a
/// test sets, and a restart budget. No part panics: a facade error makes a
/// hook return, so a harness execution ends as its `Deadlock`, never as a
/// pass.
pub struct Ctl<T: ThreadTag, P: Primitives = StdPrimitives> {
    tag: fn() -> T,
    shared: Arc<Shared<T, P>>,
}

impl<T: ThreadTag, P: Primitives> Clone for Ctl<T, P> {
    fn clone(&self) -> Self {
        Ctl {
            tag: self.tag,
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T: ThreadTag, P: Primitives> Ctl<T, P> {
    /// A controller keyed by what `tag` answers for the calling thread.
    ///
    /// # Errors
    ///
    /// Never (nothing here can fail).
    pub fn new(tag: fn() -> T) -> Result<Ctl<T, P>, String> {
        Ok(Ctl {
            tag,
            shared: Arc::new(Shared {
                pauses: Mutex::new(Vec::new()),
                wake: Condvar::new(),
                armed: AtomicBool::new(false),
                events: Mutex::new(VecDeque::new()),
                woke: Condvar::new(),
                reports: StdMutex::new(Vec::new()),
                log: StdMutex::new(Vec::new()),
                rules: StdMutex::new(Rules::<T>::default()),
                threads: StdMutex::new(HashMap::new()),
                violations: StdMutex::new(Vec::new()),
            }),
        })
    }

    /// Set the rules (`f` edits them in place).
    ///
    /// # Errors
    ///
    /// A `std` mutex a panic poisoned, as text.
    pub fn rules(&self, f: impl FnOnce(&mut Rules<T>)) -> Result<(), String> {
        let mut rules = self
            .shared
            .rules
            .lock()
            .map_err(|_| said("the rules' mutex was poisoned"))?;
        f(&mut rules);
        Ok(())
    }

    /// The rules as they stand.
    ///
    /// # Errors
    ///
    /// A `std` mutex a panic poisoned, as text.
    pub fn rules_now(&self) -> Result<Rules<T>, String> {
        self.shared
            .rules
            .lock()
            .map(|r| r.clone())
            .map_err(|_| said("the rules' mutex was poisoned"))
    }

    /// Arm a one-shot pause: the first message for which `pred` answers
    /// true sends `Arrived(tag)` and blocks its thread until `release(tag)`.
    ///
    /// # Errors
    ///
    /// The facade's, as text.
    pub fn pause_when(
        &self,
        tag: &'static str,
        pred: impl Fn(&Msg<T>) -> bool + Send + Sync + 'static,
    ) -> Result<(), String> {
        self.push_pause(tag, pred, true)
    }

    /// Arm a recurring pause: every message for which `pred` answers true
    /// sends `Arrived(tag)` and blocks its thread until `release(tag)`.
    ///
    /// # Errors
    ///
    /// The facade's, as text.
    pub fn pause_each(
        &self,
        tag: &'static str,
        pred: impl Fn(&Msg<T>) -> bool + Send + Sync + 'static,
    ) -> Result<(), String> {
        self.push_pause(tag, pred, false)
    }

    fn push_pause(
        &self,
        tag: &'static str,
        pred: impl Fn(&Msg<T>) -> bool + Send + Sync + 'static,
        once: bool,
    ) -> Result<(), String> {
        self.shared.pauses.lock().map_err(said)?.push(Pause {
            tag,
            pred: Arc::new(pred),
            once,
            spent: false,
            go: false,
        });
        self.shared.armed.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Make every message for which `pred` answers true send
    /// `Reported(tag, msg)`.
    ///
    /// # Errors
    ///
    /// A `std` mutex a panic poisoned, as text.
    pub fn report(
        &self,
        tag: &'static str,
        pred: impl Fn(&Msg<T>) -> bool + Send + Sync + 'static,
    ) -> Result<(), String> {
        self.shared
            .reports
            .lock()
            .map_err(|_| said("the reports' mutex was poisoned"))?
            .push((tag, Arc::new(pred)));
        Ok(())
    }

    /// Disarm every pause named `tag`, releasing any thread held at one.
    ///
    /// # Errors
    ///
    /// The facade's, as text.
    pub fn disarm(&self, tag: &'static str) -> Result<(), String> {
        let mut pauses = self.shared.pauses.lock().map_err(said)?;
        for p in pauses.iter_mut() {
            if p.tag == tag {
                p.spent = true;
                p.go = true;
            }
        }
        drop(pauses);
        self.shared.wake.notify_all();
        Ok(())
    }

    /// The pool's hook, to install with `Pool::set_hook`.
    pub fn pool_hook(&self) -> Hook {
        let shared = Arc::clone(&self.shared);
        let tag = self.tag;
        Arc::new(move |point, key, frame| {
            let _ = shared.fire(Msg::Pool {
                tag: tag(),
                point,
                key,
                frame,
            });
        })
    }

    /// The pool's hook with the tracker's mark (card A-4a-E-B, Work 3: "it
    /// marks the store ... so that a wait the extra pins starve ends on the
    /// mark instead of hanging the test"): the controller's hook, then,
    /// when that firing recorded a violation and the store is not marked,
    /// `StoreError::Internal(mark)` through `Pool::fail_stop` (§9.2's S3).
    ///
    /// It holds the pool weakly: the pool holds its hook, so a strong
    /// reference would keep the pool and its file for the process's life, once
    /// for each execution of a harness test (card BTREE-HARNESS-MEM-1). While
    /// the hook runs the pool is alive, since the pool calls it.
    pub fn marking_hook(&self, pool: &Arc<Pool<WbFile, P>>, mark: &'static str) -> Hook {
        let shared = Arc::clone(&self.shared);
        let pool = Arc::downgrade(pool);
        let tag = self.tag;
        Arc::new(move |point, key, frame| {
            let violated = shared
                .fire(Msg::Pool {
                    tag: tag(),
                    point,
                    key,
                    frame,
                })
                .unwrap_or(false);
            if violated
                && let Some(pool) = pool.upgrade()
                && pool.poison().class().is_none()
            {
                let _ = pool.fail_stop(StoreError::Internal(mark.to_string()), ());
            }
        })
    }

    /// A tree's hook, as `BTree::with_hook` takes it.
    pub fn tree_hook(&self) -> TreeHook {
        let shared = Arc::clone(&self.shared);
        let tag = self.tag;
        Arc::new(move |event: &TreeEvent| {
            let _ = shared.fire(Msg::Tree {
                tag: tag(),
                event: event.clone(),
            });
        })
    }

    /// Send a note in words: the controller takes `Note(what)`.
    ///
    /// # Errors
    ///
    /// The facade's, as text.
    pub fn note(&self, what: &'static str) -> Result<(), String> {
        self.shared.send(Seen::Note(what)).map_err(said)
    }

    /// Send `Done(tag)`: a thread's closure ended.
    ///
    /// # Errors
    ///
    /// The facade's, as text.
    pub fn done(&self, tag: T) -> Result<(), String> {
        self.shared.send(Seen::Done(tag)).map_err(said)
    }

    /// The next event, waiting until one comes.
    ///
    /// # Errors
    ///
    /// The facade's, as text.
    pub fn next_event(&self) -> Result<Seen<T>, String> {
        let mut events = self.shared.events.lock().map_err(said)?;
        while events.is_empty() {
            events = self.shared.woke.wait(events).map_err(said)?;
        }
        Ok(events.pop_front().unwrap_or(Seen::Disconnected))
    }

    /// Every event sent and not yet taken, without blocking.
    ///
    /// # Errors
    ///
    /// The facade's, as text.
    pub fn drain(&self) -> Result<Vec<Seen<T>>, String> {
        let mut events = self.shared.events.lock().map_err(said)?;
        Ok(std::mem::take(&mut *events).into_iter().collect())
    }

    /// Unblock the thread paused at `tag`; a thread that reaches such a
    /// pause later passes it once.
    ///
    /// # Errors
    ///
    /// The facade's, as text.
    pub fn release(&self, tag: &'static str) -> Result<(), String> {
        let mut pauses = self.shared.pauses.lock().map_err(said)?;
        for p in pauses.iter_mut() {
            if p.tag == tag {
                p.go = true;
            }
        }
        drop(pauses);
        self.shared.wake.notify_all();
        Ok(())
    }

    /// Unblock every paused thread and disarm every pause and report.
    ///
    /// # Errors
    ///
    /// The facade's, as text.
    pub fn release_all(&self) -> Result<(), String> {
        let mut pauses = self.shared.pauses.lock().map_err(said)?;
        for p in pauses.iter_mut() {
            p.spent = true;
            p.go = true;
        }
        drop(pauses);
        self.shared
            .reports
            .lock()
            .map_err(|_| said("the reports' mutex was poisoned"))?
            .clear();
        self.shared.wake.notify_all();
        Ok(())
    }

    /// Every message the hooks have seen, in order.
    ///
    /// # Errors
    ///
    /// A `std` mutex a panic poisoned, as text.
    pub fn log(&self) -> Result<Vec<Msg<T>>, String> {
        self.shared
            .log
            .lock()
            .map(|log| log.clone())
            .map_err(|_| said("the log's mutex was poisoned"))
    }

    /// The violations recorded, in order.
    ///
    /// # Errors
    ///
    /// A `std` mutex a panic poisoned, as text.
    pub fn violations(&self) -> Result<Vec<String>, String> {
        self.shared
            .violations
            .lock()
            .map(|v| v.clone())
            .map_err(|_| said("the violations' mutex was poisoned"))
    }

    /// The tracker's view of the thread tagged `t`.
    ///
    /// # Errors
    ///
    /// A `std` mutex a panic poisoned, as text.
    pub fn thread(&self, t: T) -> Result<Thread, String> {
        self.shared
            .threads
            .lock()
            .map(|threads| threads.get(&t).cloned().unwrap_or_default())
            .map_err(|_| said("the threads' mutex was poisoned"))
    }
}

/// Sends `Done(tag)` when dropped: at the end of a thread's closure, and on
/// its way out of a panic. It is made after the thread is named, so it drops
/// last, after every latch and pin the closure held.
pub struct DoneOnDrop<T: ThreadTag, P: Primitives = StdPrimitives> {
    /// The controller.
    pub ctl: Ctl<T, P>,
    /// The thread.
    pub tag: T,
}

impl<T: ThreadTag, P: Primitives> Drop for DoneOnDrop<T, P> {
    fn drop(&mut self) {
        let _ = self.ctl.done(self.tag);
    }
}
