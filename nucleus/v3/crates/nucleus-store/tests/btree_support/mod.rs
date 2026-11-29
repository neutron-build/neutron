#![allow(dead_code)]
// Why: the three test binaries (btree_read, btree_check and btree_create)
// each declare `mod btree_support;` and use a subset of it, so the rest would
// warn as dead code in each (the precedent is tests/wb_support/mod.rs).

//! Shared fixtures for cards A-4a-B and A-4a-C's tests of `btree` (Work 8
//! of each): the page file with its one-shot faults, the store and its
//! lowered-floor twin, the entry helpers, hand-built trees, the test-only
//! free, the leak check and `Steer`, the controller for tree events; and, from
//! card A-4a-C, the stand-ins S1's flip and S3's empty MapLeaf.
//!
//! Every wait here is on an event a hook or a thread sends, and every bound is
//! a count. Nothing reads a clock. Outside `#[test]` functions the helpers
//! return `Result` and never unwrap, but `Steer`'s restart budget, whose
//! panic is the budget (it says so where it is made).

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{Scope, ScopedJoinHandle};

use nucleus_env::{Env, EnvError, File, MemEnv, MemFile, OpenMode};
use nucleus_store::PageId;
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, EntryPair, TreeEvent, TreeHook};
use nucleus_store::buf::{
    CreateOutcome, EvictOutcome, FrameId, Hold, PageKey, Pin, PinOutcome, Pool, PoolConfig,
    WriteBackConfig,
};
use nucleus_store::entry::{self, Tag};
use nucleus_store::meta::Ref;
use nucleus_store::page::{self, Kind, PageKind};

/// The page sizes every fixture runs at (S-STORE §2.1).
pub const PS: [u32; 5] = [4096, 8192, 16384, 32768, 65536];

/// The map's fanout of every fixture but `create_grows_map` (S-STORE §4.1: a
/// test may lower the fanout).
pub const FANOUT: u64 = 4;

/// How many slots a fixture's file has: no test fills it, so no slot
/// allocation grows the file.
pub const SLOTS: u64 = 600;

/// The timestamp of every entry a fixture writes.
pub const TS: u64 = 5;

/// `s`, the reserve frames step 2 holds at once (R-1-memory §4.3), as the
/// fixtures state it.
const S: u64 = 1;

/// The byte of a read's page that the flip fault changes (Work 8).
pub const FLIP_BYTE: usize = 100;

/// How many passes `evict_all` may make: a count, never a clock.
const EVICT_PASSES: usize = 4;

/// `F_min` as R-1-memory §4.2 states it, computed and not asked of the build:
/// `F_min = 4n(H_min + 2) + 2(n + s + 1)`, with `n = n_c + n_s`, `n_s = 0`
/// (the build's own pinning threads) so `n` is the callers' count, and
/// `s = 1` (the reserve frames step 2 holds at once).
pub fn f_min(n: u32, h_min: u32) -> u32 {
    let per_thread = u64::from(h_min) + 2;
    let n = u64::from(n);
    u32::try_from(4 * n * per_thread + 2 * (n + S + 1)).unwrap_or(u32::MAX)
}

/// The height bound a pool of `f` frames for `n` callers has at the height
/// floor `h_min`, as R-1-memory §4.3 and §4.5 derive it and not asked of the
/// build: `R_EPOCH = R_EPOCH_min + ⌊(F − F_min) / 32⌋`, with
/// `R_EPOCH_min = n + s + 1`, and `H = ⌊(F − 2 × R_EPOCH) / (4 × n)⌋ − 2`.
pub fn height_for(f: u32, n: u32, h_min: u32) -> u32 {
    let f = u64::from(f);
    let threads = u64::from(n);
    let r_epoch_min = threads + S + 1;
    let r_epoch = r_epoch_min + (f - u64::from(f_min(n, h_min))) / 32;
    u32::try_from((f - 2 * r_epoch) / (4 * threads) - 2).unwrap_or(u32::MAX)
}

/// Lock a test mutex, recovering from poison: a panicking test thread must
/// not turn a fixture's lock into a second panic.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The injected I/O error of a failed read or write.
fn injected(op: &'static str) -> EnvError {
    EnvError::Io {
        op,
        path: "data".into(),
        kind: ErrorKind::Other,
        detail: "injected".into(),
    }
}

/// The one-shot fault a test arms on the file (Work 8): each is taken by the
/// call it names, once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The n-th `read_at` fails with `EnvError::Io`.
    FailRead(u64),
    /// The n-th `write_at` fails with `EnvError::Io`.
    FailWrite(u64),
    /// Byte 100 of the n-th `read_at`'s bytes is flipped before its caller
    /// sees them, which breaks the page's CRC (§3.3).
    FlipRead(u64),
}

/// The file's counters and its armed fault.
#[derive(Default)]
struct FileState {
    reads: u64,
    writes: u64,
    fault: Option<Fault>,
}

/// What a call found armed for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hit {
    Nothing,
    Fail,
    Flip,
}

/// The page file of every fixture (card A-4a-B, Work 8): a `nucleus_env::File`
/// over a `MemEnv` `MemFile`, built as `wb_support::file::WbFile` is. It
/// counts its `read_at` and `write_at` calls, and a test can arm, one shot
/// each, a fault at the n-th of either (counting from the file's first call,
/// from 1): a failed `read_at`, a failed `write_at`, or a flipped byte 100 of
/// a read's bytes. Its own lock is held only inside one call, with no
/// operation of the pool inside it, so a model execution sees each call as
/// one step.
pub struct TreeFile {
    inner: MemFile,
    state: Mutex<FileState>,
}

impl TreeFile {
    /// A new, empty page file `data` in a fresh `MemEnv`.
    pub fn new() -> Result<TreeFile, EnvError> {
        Ok(TreeFile {
            inner: MemEnv::new(1).open("data", OpenMode::CreateNew)?,
            state: Mutex::new(FileState::default()),
        })
    }

    /// Give the file its length in bytes.
    pub fn set_len(&self, len: u64) -> Result<(), EnvError> {
        self.inner.set_len(len)
    }

    /// Arm: the n-th `read_at` fails with `EnvError::Io`, once.
    pub fn fail_read_at(&self, n: u64) {
        lock(&self.state).fault = Some(Fault::FailRead(n));
    }

    /// Arm: the n-th `write_at` fails with `EnvError::Io`, once.
    pub fn fail_write_at(&self, n: u64) {
        lock(&self.state).fault = Some(Fault::FailWrite(n));
    }

    /// Arm: byte 100 of the n-th `read_at`'s bytes is flipped, once.
    pub fn flip_read_at(&self, n: u64) {
        lock(&self.state).fault = Some(Fault::FlipRead(n));
    }

    /// How many `read_at` calls were made.
    pub fn reads(&self) -> u64 {
        lock(&self.state).reads
    }

    /// How many `write_at` calls were made.
    pub fn writes(&self) -> u64 {
        lock(&self.state).writes
    }
}

impl File for TreeFile {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        let hit = {
            let mut s = lock(&self.state);
            s.reads += 1;
            let hit = match s.fault {
                Some(Fault::FailRead(n)) if n == s.reads => Hit::Fail,
                Some(Fault::FlipRead(n)) if n == s.reads => Hit::Flip,
                _ => Hit::Nothing,
            };
            if hit != Hit::Nothing {
                s.fault = None;
            }
            hit
        };
        if hit == Hit::Fail {
            return Err(injected("read_at"));
        }
        let n = self.inner.read_at(off, buf)?;
        if hit == Hit::Flip
            && let Some(b) = buf.get_mut(FLIP_BYTE)
        {
            *b ^= 0xFF;
        }
        Ok(n)
    }

    fn write_at(&self, off: u64, buf: &[u8]) -> Result<(), EnvError> {
        let fail = {
            let mut s = lock(&self.state);
            s.writes += 1;
            let fail = matches!(s.fault, Some(Fault::FailWrite(n)) if n == s.writes);
            if fail {
                s.fault = None;
            }
            fail
        };
        if fail {
            return Err(injected("write_at"));
        }
        self.inner.write_at(off, buf)
    }

    fn sync_data(&self) -> Result<(), EnvError> {
        self.inner.sync_data()
    }

    fn sync_all(&self) -> Result<(), EnvError> {
        self.inner.sync_all()
    }

    fn len(&self) -> Result<u64, EnvError> {
        self.inner.len()
    }

    fn set_len(&self, len: u64) -> Result<(), EnvError> {
        self.inner.set_len(len)
    }

    fn lock_exclusive(&self) -> Result<(), EnvError> {
        self.inner.lock_exclusive()
    }

    fn lock_shared(&self) -> Result<(), EnvError> {
        self.inner.lock_shared()
    }

    fn unlock(&self) -> Result<(), EnvError> {
        self.inner.unlock()
    }
}

/// The store (card A-4a-B, Work 8): a write-back pool of `frames` frames at
/// `ps` bytes a page, fanout `fanout`, for `callers` calling threads, over a
/// file `SLOTS` slots long, at the build's own height floor.
pub fn store(
    ps: u32,
    frames: u32,
    fanout: u64,
    callers: u32,
) -> Result<(Arc<TreeFile>, Pool<TreeFile>), StoreError> {
    let file = Arc::new(TreeFile::new()?);
    file.set_len(SLOTS * u64::from(ps))?;
    let pool = Pool::with_writeback(
        Arc::clone(&file),
        PoolConfig {
            frames,
            page_size: ps,
            callers,
        },
        WriteBackConfig::fresh(ps, fanout, SLOTS),
    )?;
    Ok((file, pool))
}

/// [`store`] at the lowered height floor `h_min` (card A-4a-B, Work 2; R-1
/// memory §4.2's "A test build may lower `H_min`"), through the pool's
/// `test-hooks` constructor.
pub fn store_at_floor(
    ps: u32,
    frames: u32,
    fanout: u64,
    callers: u32,
    h_min: u32,
) -> Result<(Arc<TreeFile>, Pool<TreeFile>), StoreError> {
    let file = Arc::new(TreeFile::new()?);
    file.set_len(SLOTS * u64::from(ps))?;
    let pool = Pool::with_writeback_at_floor_for_tests(
        Arc::clone(&file),
        PoolConfig {
            frames,
            page_size: ps,
            callers,
        },
        WriteBackConfig::fresh(ps, fanout, SLOTS),
        h_min,
    )?;
    Ok((file, pool))
}

/// An `Invalid` error with `what`: the form a fixture's own refusals take.
pub fn invalid(what: &str) -> StoreError {
    StoreError::Invalid(what.to_string())
}

/// An error as text.
pub fn said<E: std::fmt::Debug>(e: E) -> String {
    format!("{e:?}")
}

/// Pin `key` through the pool's own map under `hold`; it must be mapped.
pub fn pin<'p>(
    pool: &'p Pool<TreeFile>,
    key: PageKey,
    hold: &Hold<'_, '_, TreeFile>,
) -> Result<Pin<'p, TreeFile>, StoreError> {
    match pool.pin_page(key, hold)? {
        PinOutcome::Pinned(p) => Ok(p),
        PinOutcome::Unmapped => Err(invalid(&format!(
            "{key:?} is unmapped where the test expected a page"
        ))),
    }
}

/// The frame holding `key`, or an error when none does.
pub fn frame_of(pool: &Pool<TreeFile>, key: PageKey) -> Result<FrameId, StoreError> {
    pool.frame_of(key)?.ok_or_else(|| {
        invalid(&format!(
            "no frame holds {key:?} where the test expected one"
        ))
    })
}

/// Whether some thread holds `pin`'s page in either mode (card A-4a-B, Work
/// 8): `try_latch_exclusive` dropped at once. `false` means a holder exists.
pub fn probe(pin: &Pin<'_, TreeFile>) -> Result<bool, StoreError> {
    let taken = pin.try_latch_exclusive()?;
    Ok(taken.is_some())
}

/// Evict the frame holding `key` (Work 8): `evict_frame(frame_of(key),
/// &Hold::nothing())`, which must be `Obtained`.
pub fn evict_out(pool: &Pool<TreeFile>, key: PageKey) -> Result<(), StoreError> {
    let f = frame_of(pool, key)?;
    match pool.evict_frame(f, &Hold::nothing())? {
        EvictOutcome::Obtained(res) => {
            drop(res);
            Ok(())
        }
        other => Err(invalid(&format!(
            "evicting {key:?} gave {other:?} where Obtained was expected"
        ))),
    }
}

/// Whether the frame holding `key` can be evicted as [`evict_out`] evicts
/// one (card A-4a-B's rework, for A-4a-B-F1 (h)): the same call, answering
/// `true` when it gave `Obtained`, and the frame went back to the free list.
/// `false` when the frame is pinned, latched or not resident, which answers
/// `NotVictim` and leaves it where it is.
pub fn evicted(pool: &Pool<TreeFile>, key: PageKey) -> Result<bool, StoreError> {
    let f = frame_of(pool, key)?;
    match pool.evict_frame(f, &Hold::nothing())? {
        EvictOutcome::Obtained(res) => {
            drop(res);
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// How many pins the frame holding `key` has ([`Pool::frame_info`]'s count,
/// every holder's): what a hook reads of what an operation holds.
pub fn pins_on(pool: &Pool<TreeFile>, key: PageKey) -> Result<u64, StoreError> {
    let f = frame_of(pool, key)?;
    Ok(pool.frame_info(f)?.pins)
}

/// Evict every resident LPID page, then every resident MapLeaf (Work 8), so
/// nothing is dirty or resident: a dirty page is written to a fresh slot and
/// its entry set first (§5.2), a MapLeaf after the pages whose §4.1 pins it
/// held are gone. The LPIDs are `1..next_lpid`; a MapLeaf's index is below
/// every LPID it maps, so `0..next_lpid` covers them all.
pub fn evict_all(pool: &Pool<TreeFile>) -> Result<(), StoreError> {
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
        "pages stayed resident after {EVICT_PASSES} passes of evict_all"
    )))
}

/// The free (card A-4a-B, Work 8; S3, "as A-4b's free will make them"):
/// `wb_support::drive::s3_free`'s composition, in one gated operation. `g =
/// gate_shared()`; pin `MapLeaf(x / fanout)` and `Lpid(x)` under the gate;
/// latch the page exclusively; `old = set_entry(x, Ref::NULL, &g)`;
/// `mark_freed()`; drop the latch; `supersede(old, &g)`; `release_lpid(x)`;
/// drop the pins and `g`. Answers the entry the free replaced.
pub fn free_lpid(pool: &Pool<TreeFile>, x: u64, fanout: u64) -> Result<Ref, StoreError> {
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

/// S1, the stand-in flip (card A-4a-C, Work 8; S-STORE §15 "Stand-ins" S1),
/// as `wb_support::drive::s1_flip`: `gate_exclusive()`;
/// `record_image_root(map_shape()?.root_level)`; `advance_epoch()`; drop the
/// guard; the new epoch. Nothing else of §13 step 0 item 2. A test makes one
/// flip per store and, after it, only the operation it judges (Limit 4): no
/// eviction of a dirty page, no free and no map entry, so no MapLeaf is
/// mutated in the new epoch.
pub fn s1_flip(pool: &Pool<TreeFile>) -> Result<u32, StoreError> {
    let mut flip = pool.gate_exclusive()?;
    let shape = pool.map_shape()?;
    flip.record_image_root(shape.root_level)?;
    flip.advance_epoch()?;
    drop(flip);
    pool.epoch()
}

/// S3, the restart's half that makes a MapLeaf resident, in a gated
/// operation of its own (card A-4a-C, Work 8; S-STORE §5.6 "Restart"), as
/// A-4a-B's A4 does it and `wb_support::drive::s3_mapleaf_pin` stands for it:
/// the frame first, holding no latch; the growth call; then
/// `latch_leaf_parent`, and the MapLeaf is created in that frame only if no
/// frame for it is in the page table and the ref is still null; else the
/// unused frame is given back and the MapLeaf pinned, the MapInner's latch
/// released before any load or wait (§5.3, §5.4). Answers the pin.
fn mapleaf_pin<'p>(pool: &'p Pool<TreeFile>, leaf: u64) -> Result<Pin<'p, TreeFile>, StoreError> {
    let g = pool.gate_shared()?;
    let key = PageKey::MapLeaf(leaf);
    let res = pool.reserve_with(&Hold::gated(&g))?;
    pool.grow_map(leaf, &g)?;
    let parent = pool.latch_leaf_parent(leaf)?;
    if let Some(p) = pool.pin_resident(key)? {
        drop(parent);
        drop(res);
        drop(g);
        return Ok(p);
    }
    let absent = pool.frame_of(key)?.is_none();
    if absent && parent.leaf_ref().is_null() {
        match pool.create(res, key, Kind::MapLeaf, g.epoch())? {
            CreateOutcome::Created(c) => {
                let p = c.release();
                drop(parent);
                drop(g);
                Ok(p)
            }
            // Another thread loads the MapLeaf: the latch goes before the
            // wait for that load.
            CreateOutcome::Loading(res) => {
                drop(res);
                drop(parent);
                pin(pool, key, &Hold::gated(&g))
            }
            // Another restart made it first: its pin.
            CreateOutcome::Exists(p, res) => {
                drop(res);
                drop(parent);
                drop(g);
                Ok(p)
            }
        }
    } else {
        drop(res);
        drop(parent);
        pin(pool, key, &Hold::gated(&g))
    }
}

/// S3, a MapLeaf made and left empty, dirty and unpinned (card A-4a-C, Work
/// 8; as `wb_support::drive::s3_make_mapleaf`): [`mapleaf_pin`]'s half with
/// the pin dropped.
pub fn make_mapleaf(pool: &Pool<TreeFile>, leaf: u64) -> Result<(), StoreError> {
    drop(mapleaf_pin(pool, leaf)?);
    Ok(())
}

/// A user key as the fixtures write them: `u` as 8 big-endian bytes, so that
/// ascending `u` is ascending bytes.
pub fn ukey(u: u64) -> Vec<u8> {
    u.to_be_bytes().to_vec()
}

/// The entry key of user key `u` at timestamp `ts` (§7.2).
pub fn ek(u: u64, ts: u64) -> Vec<u8> {
    entry::entry_key(&ukey(u), ts)
}

/// `prefix(u)` of user key `u` (§7.2): where `u`'s group starts.
pub fn prefix_of(u: u64) -> Vec<u8> {
    entry::prefix(&ukey(u))
}

/// `upper(u)` of user key `u` (§7.2): past `u`'s group.
pub fn upper_of(u: u64) -> Vec<u8> {
    entry::upper(&ukey(u))
}

/// The live value whose bytes are `bytes` (§7.3, tag 0), encoded by `entry`.
pub fn live(bytes: &[u8]) -> Result<Vec<u8>, StoreError> {
    entry::encode_value(Tag::Live, bytes)
}

/// A tombstone's value (§7.3, tag 1): the tag byte alone, encoded by `entry`.
pub fn tomb() -> Result<Vec<u8>, StoreError> {
    entry::encode_value(Tag::Tombstone, &[])
}

/// The value of the entry of user key `u` in the shapes of
/// `get_seek_on_built_trees`: `live([u % 251; u % 40])`, an array of `u % 40`
/// bytes each `u % 251`.
pub fn value_of(u: u64) -> Result<Vec<u8>, StoreError> {
    let byte = u8::try_from(u % 251).unwrap_or(0);
    let len = usize::try_from(u % 40).unwrap_or(usize::MAX);
    live(&vec![byte; len])
}

/// A leaf cell of a hand-built tree: its entry key and entry value as bytes,
/// valid or not.
pub struct Cell {
    /// The cell's key.
    pub key: Vec<u8>,
    /// The cell's value.
    pub value: Vec<u8>,
}

/// The cells of the entries `(u, ts)`, each with the value of its user key.
pub fn cells(entries: &[(u64, u64)]) -> Result<Vec<Cell>, StoreError> {
    entries
        .iter()
        .map(|&(u, ts)| {
            Ok(Cell {
                key: ek(u, ts),
                value: value_of(u)?,
            })
        })
        .collect()
}

/// The shape of a hand-built tree (card A-4a-B, Work 8): a leaf's cells, or
/// an inner page's `(child, separator)` cells, in the page's order, and its
/// right-most child. A shape may be invalid on purpose.
pub enum Shape {
    /// A leaf page holding these cells.
    Leaf(Vec<Cell>),
    /// An inner page holding `(child, separator)` cells and `right` as its
    /// right-most child.
    Inner(Vec<(Shape, Vec<u8>)>, Box<Shape>),
}

impl Shape {
    /// A leaf of `cells`.
    pub fn leaf(cells: Vec<Cell>) -> Shape {
        Shape::Leaf(cells)
    }

    /// An inner page of `(child, separator)` cells over `right`.
    pub fn inner(children: Vec<(Shape, Vec<u8>)>, right: Shape) -> Shape {
        Shape::Inner(children, Box::new(right))
    }

    /// How many pages the shape has.
    pub fn page_count(&self) -> u64 {
        match self {
            Shape::Leaf(_) => 1,
            Shape::Inner(children, right) => {
                1 + right.page_count()
                    + children
                        .iter()
                        .map(|(child, _)| child.page_count())
                        .sum::<u64>()
            }
        }
    }

    /// The n-th leaf's position in [`build`]'s allocation order, counting from
    /// 0: the leaves in left-to-right order, each before the page above it.
    pub fn leaf_position(&self, n: usize) -> Option<u64> {
        let mut position = 0u64;
        let mut leaf = 0usize;
        let found = self.find_leaf(n, &mut position, &mut leaf);
        found.then_some(position)
    }

    /// The walk of `leaf_position`: `true` when this is the leaf wanted, found
    /// at `position` before the page itself is counted.
    fn find_leaf(&self, want: usize, position: &mut u64, leaf: &mut usize) -> bool {
        match self {
            Shape::Leaf(_) => {
                if *leaf == want {
                    // Answered before the page is counted: its own position.
                    return true;
                }
                *leaf += 1;
                *position += 1;
                false
            }
            Shape::Inner(children, right) => {
                for (child, _) in children {
                    if child.find_leaf(want, position, leaf) {
                        return true;
                    }
                }
                if right.find_leaf(want, position, leaf) {
                    return true;
                }
                *position += 1;
                false
            }
        }
    }

    /// The first key of the shape's left-most leaf, if it has one: what the
    /// fixtures take as the separator of the page to its right.
    pub fn first_key(&self) -> Option<Vec<u8>> {
        match self {
            Shape::Leaf(cells) => cells.first().map(|c| c.key.clone()),
            Shape::Inner(children, right) => children
                .first()
                .map_or_else(|| right.first_key(), |(child, _)| child.first_key()),
        }
    }
}

/// A leaf of the entries `(u, ts)` with the value of each user key.
pub fn leaf(entries: &[(u64, u64)]) -> Result<Shape, StoreError> {
    Ok(Shape::leaf(cells(entries)?))
}

/// An inner page over `children`, each separator being the right page's first
/// key (the shapes of `get_seek_on_built_trees` state them so). `Err` for a
/// child that is an empty leaf, which has no first key.
pub fn over(children: Vec<Shape>) -> Result<Shape, StoreError> {
    let mut list: Vec<(Shape, Vec<u8>)> = Vec::new();
    let mut iter = children.into_iter();
    let Some(mut left) = iter.next() else {
        return Err(invalid("an inner page over no child"));
    };
    for right in iter {
        let Some(sep) = right.first_key() else {
            return Err(invalid("a child with no first key has no separator"));
        };
        list.push((left, sep));
        left = right;
    }
    Ok(Shape::inner(list, left))
}

/// A hand-built tree (card A-4a-B, Work 8): each page is made by
/// `BTree::create` (an empty leaf at a new LPID), then rewritten under its
/// exclusive latch as S3's first touch does: `mark_dirty(pool.epoch()?)`,
/// `page::init_body` with the node's kind, its cells by `page::leaf_insert` or
/// `page::inner_rebuild`, linked by LPID. Pages are allocated children first,
/// left to right, then the page above them. Answers the top page's LPID.
pub fn build(pool: &Pool<TreeFile>, shape: &Shape) -> Result<u64, StoreError> {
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

/// A hand-built inner page over pages the caller names (card A-4a-B's
/// rework, for A-4a-B-F1 (d) and (e)): unlike [`build`], which makes every
/// child of a shape, this writes one Inner page whose cells are
/// `(child LPID, separator)` in the order given, with no check of the
/// separators' order or of the children's names, and `right` as its
/// right-most child. A fixture can so name LPID 0, or one page twice.
/// Answers the page's LPID.
pub fn build_inner_over(
    pool: &Pool<TreeFile>,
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

/// A hand-built leaf whose slots hold `cells` in the order given, whatever
/// that order is (card A-4a-B's rework, for A-4a-B-F1 (e)): [`build`]
/// inserts each cell at its sorted position and refuses a duplicate key,
/// which a fixture of a damaged leaf must be allowed to hold. Answers the
/// page's LPID.
pub fn build_leaf_as_given(pool: &Pool<TreeFile>, cells: &[Cell]) -> Result<u64, StoreError> {
    let x = fresh_page(pool)?;
    rewrite(pool, x, |g| {
        page::init_body(g, PageKind::Leaf)?;
        // Each cell goes to slot 0, the last given first, so the page's slots
        // end in the order given.
        for c in cells.iter().rev() {
            if !page::leaf_insert(g, 0, &c.key, &c.value)? {
                return Err(invalid("the fixture's leaf does not fit its page"));
            }
        }
        Ok(())
    })?;
    Ok(x)
}

/// A fresh page of the pool: `BTree::create`'s empty leaf, its handle dropped.
fn fresh_page(pool: &Pool<TreeFile>) -> Result<u64, StoreError> {
    let tree = BTree::create(pool)?;
    let x = tree.root();
    drop(tree);
    Ok(x)
}

/// Rewrite page `x` under its exclusive latch as a first touch does: for
/// [`build`] and for a fixture's own damage to a page's bytes.
pub fn rewrite(
    pool: &Pool<TreeFile>,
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

/// Every entry of the tree in key order (Work 8): a `seek_ge` loop from the
/// empty key, re-seeking at each key's successor `key ‖ 0x00`, at most `bound`
/// entries, a count: more is a failure, not a wait.
pub fn walk(tree: &BTree<'_, TreeFile>, bound: usize) -> Result<Vec<EntryPair>, StoreError> {
    let mut out: Vec<EntryPair> = Vec::new();
    let mut from: Vec<u8> = Vec::new();
    loop {
        let Some((k, v)) = tree.seek_ge(&from)? else {
            return Ok(out);
        };
        if out.len() >= bound {
            return Err(invalid(&format!(
                "the walk passed its bound of {bound} entries"
            )));
        }
        out.push((k.clone(), v));
        from = k;
        from.push(0x00);
    }
}

/// The value of the newest entry of user key `u` at or below `s`, as test code
/// over `seek_ge` reads it (Work 8): `seek_ge(entry_key(u, s))`, and the value
/// if the entry starts with `prefix(u)` and decodes live, else absent. This is
/// not §8.1's read, which is card A-4e's.
pub fn newest_at(
    tree: &BTree<'_, TreeFile>,
    u: u64,
    s: u64,
) -> Result<Option<Vec<u8>>, StoreError> {
    let p = prefix_of(u);
    match tree.seek_ge(&entry::seek(&ukey(u), s))? {
        Some((k, v)) if k.starts_with(&p) => match entry::decode_value(&v) {
            Ok(view) if view.is_live() => Ok(Some(v)),
            _ => Ok(None),
        },
        _ => Ok(None),
    }
}

/// The leak check (Work 8; I-LPID-EXACT in memory, S-STORE §4.3): the LPIDs
/// in `[1, next_lpid)` that `lpid_is_free` calls allocated equal the union of
/// every tree's `pages()`. Two trees reaching one page is a failure too.
pub fn leak_check(pool: &Pool<TreeFile>, trees: &[BTree<'_, TreeFile>]) -> Result<(), StoreError> {
    let next = pool.lpid_stats()?.next_lpid;
    let mut allocated: Vec<u64> = Vec::new();
    for x in 1..next {
        if !pool.lpid_is_free(x)? {
            allocated.push(x);
        }
    }
    let mut reached: BTreeSet<u64> = BTreeSet::new();
    for tree in trees {
        for x in tree.pages()? {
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

/// What the controller of a `Steer` receives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SteerEvent {
    /// A thread reached an armed pause and is blocked there, until
    /// `release(tag)`.
    Arrived(&'static str),
    /// A reported event fired, and the thread went on.
    Seen(&'static str, TreeEvent),
    /// A thread spawned by [`Steer::spawn`] ended (sent on its way out,
    /// even by a panic): nothing it had to send can still come.
    Done(&'static str),
    /// No sender is left (never expected: the controller holds one).
    Disconnected,
}

impl SteerEvent {
    /// Whether the event says the thread that sent it can send no more: its
    /// closure ended, or no sender is left. A controller whose script waits
    /// for that thread's next event stops here, since `next_event` would
    /// otherwise wait for an event that will never be sent.
    pub fn is_end(&self) -> bool {
        matches!(self, SteerEvent::Done(_) | SteerEvent::Disconnected)
    }
}

/// A predicate on a tree event.
type Pred = Arc<dyn Fn(&TreeEvent) -> bool + Send + Sync>;

/// A pause's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PauseState {
    Armed,
    Paused,
    Released,
}

struct Pause {
    tag: &'static str,
    pred: Pred,
    state: PauseState,
}

struct Shared {
    pauses: Mutex<Vec<Pause>>,
    reports: Mutex<Vec<(&'static str, Pred)>>,
    wake: Condvar,
    tx: Mutex<Sender<SteerEvent>>,
    log: Mutex<Vec<TreeEvent>>,
    /// The restart budget and how many `Restart` events were seen under it.
    budget: Mutex<Option<(usize, usize)>>,
}

impl Shared {
    fn send(&self, e: SteerEvent) {
        // The controller keeps the receiver for the whole test.
        let _ = lock(&self.tx).send(e);
    }

    /// The hook: the budget first, then the log, then one armed pause whose
    /// predicate matches (one shot: it sends `Arrived` and blocks until
    /// released), else every report whose predicate matches. A pause waits on
    /// the condition variable with the pause list released, so no other
    /// thread's hook call is held by it.
    fn fire(&self, event: &TreeEvent) {
        {
            let mut budget = lock(&self.budget);
            if let Some((limit, seen)) = budget.as_mut()
                && matches!(event, TreeEvent::Restart { .. })
            {
                *seen += 1;
                // The budget is a panic: at the (limit + 1)-th `Restart` the
                // operation is looping, and the test must fail, not hang.
                assert!(
                    *seen <= *limit,
                    "restart budget {limit} exceeded: this is Restart number {seen}"
                );
            }
        }
        lock(&self.log).push(event.clone());
        let mut pauses = lock(&self.pauses);
        let armed = pauses
            .iter()
            .position(|p| p.state == PauseState::Armed && (p.pred)(event));
        if let Some(at) = armed
            && let Some(tag) = pauses.get(at).map(|p| p.tag)
        {
            if let Some(p) = pauses.get_mut(at) {
                p.state = PauseState::Paused;
            }
            self.send(SteerEvent::Arrived(tag));
            while pauses
                .get(at)
                .is_some_and(|p| p.state == PauseState::Paused)
            {
                pauses = self
                    .wake
                    .wait(pauses)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            return;
        }
        drop(pauses);
        let tags: Vec<&'static str> = lock(&self.reports)
            .iter()
            .filter(|(_, pred)| pred(event))
            .map(|(tag, _)| *tag)
            .collect();
        for tag in tags {
            self.send(SteerEvent::Seen(tag, event.clone()));
        }
    }
}

/// The controller for tree events (card A-4a-B, Work 8), written as
/// `buf_support::Pauser` is: one-shot pauses by a predicate on `TreeEvent`,
/// which send `Arrived(tag)` and block until `release(tag)`; reports, which
/// send `Seen(tag, event)`; a log of every event; and a restart budget. A
/// thread it steers is started by [`Steer::spawn`], which sends `Done(name)`
/// when the thread's closure ends, by a panic included, as
/// `buf_support::spawn` does for a `Pauser`. A predicate must not call the
/// `Steer` it belongs to: it runs under the `Steer`'s own lock, never a lock
/// of the pool's.
#[derive(Clone)]
pub struct Steer {
    shared: Arc<Shared>,
    rx: Arc<Mutex<Receiver<SteerEvent>>>,
}

impl Steer {
    /// A controller with nothing armed.
    pub fn new() -> Steer {
        let (tx, rx) = mpsc::channel();
        Steer {
            shared: Arc::new(Shared {
                pauses: Mutex::new(Vec::new()),
                reports: Mutex::new(Vec::new()),
                wake: Condvar::new(),
                tx: Mutex::new(tx),
                log: Mutex::new(Vec::new()),
                budget: Mutex::new(None),
            }),
            rx: Arc::new(Mutex::new(rx)),
        }
    }

    /// Arm a one-shot pause: the first event for which `pred` answers true
    /// sends `Arrived(tag)` and blocks its thread until `release(tag)`.
    pub fn pause_when(
        &self,
        tag: &'static str,
        pred: impl Fn(&TreeEvent) -> bool + Send + Sync + 'static,
    ) {
        lock(&self.shared.pauses).push(Pause {
            tag,
            pred: Arc::new(pred),
            state: PauseState::Armed,
        });
    }

    /// Make every event for which `pred` answers true send `Seen(tag, event)`.
    pub fn report(
        &self,
        tag: &'static str,
        pred: impl Fn(&TreeEvent) -> bool + Send + Sync + 'static,
    ) {
        lock(&self.shared.reports).push((tag, Arc::new(pred)));
    }

    /// Bound the restarts: at the `(n + 1)`-th `Restart` event the hook
    /// panics with "restart budget", so a runaway restart loop fails its test
    /// instead of hanging it.
    pub fn restart_budget(&self, n: usize) {
        *lock(&self.shared.budget) = Some((n, 0));
    }

    /// The hook to give the tree, as `BTree::with_hook` or
    /// `BTree::create_with_hook` takes it.
    pub fn hook(&self) -> TreeHook {
        let shared = Arc::clone(&self.shared);
        Arc::new(move |event: &TreeEvent| shared.fire(event))
    }

    /// Send `Done(name)`: [`Steer::spawn`] does, when its thread's closure
    /// ends.
    pub fn done(&self, name: &'static str) {
        self.shared.send(SteerEvent::Done(name));
    }

    /// Run `f` on scope `s` as thread `name`, a thread this controller
    /// steers: it sends `Done(name)` when its closure ends, by a panic
    /// included, so a controller that waits for an event of a thread which
    /// ended early gets that instead of waiting for ever.
    pub fn spawn<'scope, 'env, T: Send + 'scope>(
        &self,
        s: &'scope Scope<'scope, 'env>,
        name: &'static str,
        f: impl FnOnce() -> T + Send + 'scope,
    ) -> ScopedJoinHandle<'scope, T> {
        let steer = self.clone();
        s.spawn(move || {
            let _done = DoneOnDrop { steer, name };
            f()
        })
    }

    /// The next event, blocking until one comes.
    pub fn next_event(&self) -> SteerEvent {
        lock(&self.rx).recv().unwrap_or(SteerEvent::Disconnected)
    }

    /// Every event sent and not yet taken, without blocking: for a test that
    /// has joined its threads.
    pub fn drain(&self) -> Vec<SteerEvent> {
        let rx = lock(&self.rx);
        std::iter::from_fn(|| rx.try_recv().ok()).collect()
    }

    /// Unblock the thread paused at `tag`, or disarm the pause if no thread
    /// has reached it yet.
    pub fn release(&self, tag: &'static str) {
        self.release_where(|p| p.tag == tag);
    }

    /// `release` every armed or paused point.
    pub fn release_all(&self) {
        self.release_where(|_| true);
    }

    fn release_where(&self, which: impl Fn(&Pause) -> bool) {
        let mut pauses = lock(&self.shared.pauses);
        for p in pauses.iter_mut() {
            if which(p) {
                p.state = PauseState::Released;
            }
        }
        self.shared.wake.notify_all();
    }

    /// Every event the hook has seen, in order.
    pub fn log(&self) -> Vec<TreeEvent> {
        lock(&self.shared.log).clone()
    }

    /// How many `Restart` events the hook has seen.
    pub fn restarts(&self) -> usize {
        lock(&self.shared.log)
            .iter()
            .filter(|e| matches!(e, TreeEvent::Restart { .. }))
            .count()
    }
}

/// Sends `Done(name)` when dropped: at the end of a thread's closure, and on
/// its way out of a panic, as `buf_support`'s `DoneOnDrop` does for a
/// `Pauser`. It is made first in the closure, so it drops last, after every
/// latch and pin the closure held.
struct DoneOnDrop {
    steer: Steer,
    name: &'static str,
}

impl Drop for DoneOnDrop {
    fn drop(&mut self) {
        self.steer.done(self.name);
    }
}
