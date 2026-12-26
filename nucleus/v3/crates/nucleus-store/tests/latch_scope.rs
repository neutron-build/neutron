//! `t_latch_scope` (cards A-4c-B, A-4c-C; S-STORE §5.3, §15 I-LATCH, §15.1),
//! I-LATCH's row test on the tree's own writers, and the reader form of
//! `t_poison_before_unlatch` (§9.2, §15 I-FAIL-STOP), under the interleaving
//! harness, each judged by the latch-scope tracker of `scope_support`.
//!
//! - `t_latch_scope_two_leaves`: §15.1's two-leaf fixture, and before it the
//!   creation of a MapLeaf under its MapInner's latch. Mutants
//!   LATCH-ACROSS-YIELD, NESTED-READ-UNDER-LATCH.
//! - `t_latch_scope_map`: a MapLeaf's eviction paused in §4.1's window, while
//!   writers exhaust the epoch-copy reserve and a checkpoint runs. Mutants
//!   MAP-PARENT-UNDER-CHILD, MAP-DROP-BEFORE-REF, MAP-REF-SET-STALE.
//! - `t_latch_scope_load`: a MapLeaf's load nested in a page's. Mutant
//!   LOAD-ACROSS-YIELD.
//! - `t_latch_scope_checkpoint`: step 2 waits for a frame whose holder then
//!   records into a MapLeaf. Mutant CKPT-WAIT-HOLDING-MAP.
//! - `t_latch_scope_floor`: a split that finds no frame while a gated writer
//!   holds the pins that would free one. Mutant POOL-FLOOR-BLOCK.
//! - `row_i_latch_writers`: a split against an insert of the same leaf and two
//!   packing deletes. Mutant COUPLING-EARLY-RELEASE.
//! - `row_i_latch_paths`: every write path of one thread. Mutants
//!   PACK-RIGHT-FIRST, DELETE-LEFT-FIRST, FINISH-HOLD-DEEPER.
//! - `row_reservations_are_seen`: what the probe says of reserved frames, against
//!   the pool's own count. Mutants RESERVE-SILENT, RESERVE-END-SILENT. The rule
//!   it feeds is judged by the tests above: FRAME-ESCAPES.
//! - `t_poison_before_unlatch_reader`: a reader queued on a failing split's
//!   root. Mutant POISON-AFTER-UNLATCH.

mod btree_support;
mod btree_wb_support;
use nucleus_store_testkit as harness;
mod scope_support;
mod wb_support;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use btree_support::{Shape, f_min};
use btree_wb_support::{
    Ctl, DoneOnDrop, Msg, Seen, build, evict_out, filler_cells, new_cell, pages_of, pin, said,
    shuttle_tag, small_cell, store_at_floor, tree_of_height_3,
};
use harness::{Bounds, Explore, Harness, Shuttle, at_yield, check};
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Deleted, GcStep, Inserted, Marks, RestartCause, SweepPos, Swept, TreeEvent,
};
use nucleus_store::buf::{CreateOutcome, FrameId, Hold, HookPoint, PageKey, Pool};
use nucleus_store::meta::Ref;
use nucleus_store::page::Kind;
use nucleus_store::poison::Sqlstate::DataCorrupted;
use nucleus_store::sync::StdPrimitives;
use scope_support::Tracker;
use wb_support::ckpt::{check_image, ckpt_fixture, fixture_oracle, s1_checkpoint, s3_first_touch};
use wb_support::drive::{s1_flip, s3_new_page};
use wb_support::fail::{Holds, Tell, assert_stopped, hold_here};
use wb_support::{H_MIN_TEST, WbFile, pin_read, wb_pool};

use HookPoint::{
    EvictWrite, GateExclusiveWaiting, LatchParked, LatchQueued, MapLeafRefSetting, SweepEnded,
    Unpinned,
};

/// The executions of a sampled test: the harness's floor (§15).
const EXECUTIONS: usize = 1000;

/// How many events a wait may pass before it is an error: a count.
const EVENT_BOUND: usize = 4096;

fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

type Shared<H> = Arc<Pool<WbFile, H>>;

/// Runs `body` under PCT depth 3 with `seed`: its exhaustive search is out of
/// the harness's reach (card A-4c-B, "Exploration").
fn run(name: &str, seed: u64, body: fn() -> Result<(), String>) -> Result<(), String> {
    let explore = Explore::Pct {
        seed,
        depth: 3,
        executions: EXECUTIONS,
    };
    let bounds = Bounds {
        explore,
        max_steps: 400_000,
    };
    let report = check(bounds, body).map_err(|f| format!("{name}: {f}"))?;
    println!("{name}: {explore:?}, {} executions", report.executions);
    Ok(())
}

/// A tracker on `pool`, told of every yield.
fn tracked<H: Harness>(pool: &Shared<H>) -> Tracker {
    let tracker = Tracker::new(shuttle_tag);
    pool.set_probe(tracker.probe());
    let yields = tracker.clone();
    at_yield(Arc::new(move || yields.yields()));
    tracker
}

/// Runs `f` as a harness thread: `Done(tag)` is sent when it ends.
fn spawn<H: Harness, T: Send + 'static>(
    ctl: &Ctl<usize, H>,
    f: impl FnOnce() -> T + Send + 'static,
) -> H::Handle<T> {
    let ctl = ctl.clone();
    H::spawn(move || {
        let tag = shuttle_tag();
        let _done = DoneOnDrop { ctl, tag };
        f()
    })
}

/// Joins a thread that answers a store result.
fn joined<H: Harness, T: Send + 'static>(
    handle: H::Handle<Result<T, StoreError>>,
) -> Result<T, String> {
    H::join(handle)?.map_err(said)
}

/// Waits for the pause or the report `tag`, passing over the rest; the tag of
/// the thread it names.
fn until<H: Harness>(ctl: &Ctl<usize, H>, tag: &str) -> Result<usize, String> {
    for _ in 0..EVENT_BOUND {
        let seen = ctl.next_event()?;
        match seen {
            Seen::Arrived(at, msg) | Seen::Reported(at, msg) if at == tag => return Ok(msg.tag()),
            Seen::Arrived(at, msg) => {
                return Err(format!("waiting for {tag}: arrived at {at}: {msg:?}"));
            }
            _ => {}
        }
    }
    Err(format!("waiting for {tag}: {EVENT_BOUND} events passed"))
}

// ------------------------------------------------------------ two leaves

/// Two threads each write their own one-leaf tree and read the other's.
#[test]
fn t_latch_scope_two_leaves() {
    run(
        "t_latch_scope_two_leaves",
        0xA4CB_0001,
        two_leaves::<Shuttle>,
    )
    .unwrap();
}

fn two_leaves<H: Harness>() -> Result<(), String> {
    let (_file, pool) = store_at_floor::<H>(f_min(3, 3), 4, 3, 3).map_err(said)?;
    let pool = Arc::new(pool);
    let mut roots = [0; 2];
    for root in &mut roots {
        *root = BTree::create(&*pool).map_err(said)?.root();
    }
    if roots != [1, 2] {
        return Err(format!("the trees' roots are {roots:?}"));
    }
    let first = small_cell(&[0x01], 1, 5, &[1]).map_err(said)?;
    for root in roots {
        let tree = BTree::at(&*pool, root);
        tree.insert(&first.key, &first.value, 0).map_err(said)?;
    }
    let tracker = tracked(&pool);
    // Two more trees, made under the tracker: the second's page lies under
    // MapLeaf 1, which the restart's step makes under its MapInner's latch.
    for _ in 0..2 {
        BTree::create(&*pool).map_err(said)?;
        tracker.returned(0);
    }
    tracker.learn(&pool, &roots).map_err(said)?;
    let threads = [(0u8, 1), (1, 0)].map(|(mine, other)| {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        let first = first.key.clone();
        let mine = usize::from(mine);
        H::spawn(move || -> Result<bool, StoreError> {
            let own = small_cell(&[0x01], 2, 5, &[2])?;
            BTree::at(&*pool, roots[mine]).insert(&own.key, &own.value, 0)?;
            tracker.returned(0);
            let found = BTree::at(&*pool, roots[other]).get(&first)?;
            tracker.returned(0);
            Ok(found.is_some())
        })
    });
    for thread in threads {
        if !joined::<H, _>(thread)? {
            return Err("a read missed the other tree's entry".into());
        }
    }
    tracker.check()
}

// ------------------------------------------------------- the map variant

/// Two writers whose first touches of MapLeafs exhaust the epoch-copy reserve,
/// a checkpoint, and a lookup through a MapLeaf whose eviction is paused in
/// §4.1's two-step window.
#[test]
fn t_latch_scope_map() {
    run("t_latch_scope_map", 0xA4CB_0002, map_variant::<Shuttle>).unwrap();
}

/// MapLeaf `i`'s current ref.
fn home<H: Harness>(pool: &Pool<WbFile, H>, i: u64) -> Result<Ref, String> {
    Ok(pool.latch_leaf_parent(i).map_err(said)?.leaf_ref())
}

fn map_variant<H: Harness>() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<H>(31, &[29], &[0], false)?;
    let pool: Shared<H> = Arc::new(pool);
    let oracle = fixture_oracle(31, &[29], &[0])?;
    let tracker = tracked(&pool);
    // Three of the reserve's five frames hold copies before the writers start.
    let touch = |leaves: &'static [u64]| {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        move || -> Result<(), StoreError> {
            for &i in leaves {
                let p = pin(&pool, mapleaf(i), &Hold::nothing())?;
                s3_first_touch(&pool, &p, 0)?;
                drop(p);
                tracker.returned(0);
            }
            Ok(())
        }
    };
    touch(&[1, 2, 3])().map_err(said)?;
    let homes: Vec<Ref> = (0..8).map(|i| home(&pool, i)).collect::<Result<_, _>>()?;
    let ctl = Ctl::<usize, H>::new(shuttle_tag)?;
    pool.set_hook(Some(ctl.pool_hook()));
    ctl.pause_when("E", |msg| msg.is_pool_at(MapLeafRefSetting, mapleaf(0)))?;
    let frame = pool
        .frame_of(mapleaf(0))
        .map_err(said)?
        .ok_or("MapLeaf 0 is not resident")?;
    let evictor = {
        let pool = Arc::clone(&pool);
        spawn(&ctl, move || {
            pool.evict_frame(frame, &Hold::nothing()).map(|_| ())
        })
    };
    until(&ctl, "E")?;
    tracker.check()?;
    let lookup = {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        spawn(&ctl, move || {
            let found = pin_read(&pool, lpid(1));
            tracker.returned(0);
            found
        })
    };
    let writers = [spawn(&ctl, touch(&[4, 5])), spawn(&ctl, touch(&[6, 7]))];
    let checkpoint = {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        spawn(&ctl, move || {
            let root = s1_checkpoint(&pool);
            tracker.returned(0);
            root
        })
    };
    let found = joined::<H, _>(lookup)?;
    if found != 0x40 {
        return Err(format!("the lookup read {found:#x}, a stale home's page"));
    }
    for writer in writers {
        joined::<H, _>(writer)?;
    }
    let root = joined::<H, _>(checkpoint)?;
    for (i, was) in (0u64..).zip(&homes) {
        let now = home(&pool, i)?;
        if now != *was {
            return Err(format!("the map phase moved MapLeaf {i}'s home to {now:?}"));
        }
    }
    ctl.release("E")?;
    joined::<H, _>(evictor)?;
    check_image(&file, root, &oracle, 1, &pool, root.level)?;
    tracker.check()
}

// ------------------------------------------------------ the nested load

/// The load of an evicted MapLeaf, nested in a page's load, finds every frame
/// held but one, whose victim another evictor has latched: it looks again
/// without a yield, and never waits for an unpin.
#[test]
fn t_latch_scope_load() {
    run("t_latch_scope_load", 0xA4CB_0003, nested_load::<Shuttle>).unwrap();
}

fn nested_load<H: Harness>() -> Result<(), String> {
    let (_file, pool) = wb_pool::<H>(46, 4, 600, 1, H_MIN_TEST)?;
    let pool = Arc::new(pool);
    for x in 1..=9u64 {
        let (_, p) = s3_new_page(&pool, 0x40 + x as u8).map_err(said)?;
        drop(p);
    }
    for x in 1..=8 {
        evict_out(&pool, lpid(x)).map_err(said)?;
    }
    for i in 0..=1 {
        evict_out(&pool, mapleaf(i)).map_err(said)?;
    }
    let victim = pool
        .frame_of(lpid(9))
        .map_err(said)?
        .ok_or("page 9 is not resident")?;
    let mut held = Vec::new();
    while pool.stats().map_err(said)?.free > 1 {
        held.push(pool.reserve_with(&Hold::nothing()).map_err(said)?);
    }
    let tracker = tracked(&pool);
    let ctl = Ctl::<usize, H>::new(shuttle_tag)?;
    pool.set_hook(Some(ctl.pool_hook()));
    ctl.pause_when("E", |msg| msg.is_pool_at(EvictWrite, lpid(9)))?;
    ctl.pause_each("L", |msg| msg.is_pool_at(SweepEnded, mapleaf(0)))?;
    let evictor = {
        let pool = Arc::clone(&pool);
        spawn(&ctl, move || {
            pool.evict_frame(victim, &Hold::nothing()).map(|_| ())
        })
    };
    until(&ctl, "E")?;
    let load = {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        spawn(&ctl, move || {
            let found = pin_read(&pool, lpid(1));
            tracker.returned(0);
            found
        })
    };
    // Its first sweep met the latched victim; at its second it has looked
    // again. Only then does the victim's latch go.
    until(&ctl, "L")?;
    ctl.release("L")?;
    until(&ctl, "L")?;
    ctl.release("E")?;
    joined::<H, _>(evictor)?;
    ctl.disarm("L")?;
    ctl.release("L")?;
    let found = joined::<H, _>(load)?;
    if found != 0x41 {
        return Err(format!("page 1 reads {found:#x}"));
    }
    drop(held);
    tracker.check()
}

// ------------------------------------------------ the checkpoint variant

/// Step 2 waits for a frame whose holder then records into a MapLeaf.
#[test]
fn t_latch_scope_checkpoint() {
    run(
        "t_latch_scope_checkpoint",
        0xA4CB_0004,
        checkpoint_variant::<Shuttle>,
    )
    .unwrap();
}

fn checkpoint_variant<H: Harness>() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<H>(31, &[5], &[], false)?;
    let pool: Shared<H> = Arc::new(pool);
    let oracle = fixture_oracle(31, &[5], &[])?;
    let tracker = tracked(&pool);
    let ctl = Ctl::<usize, H>::new(shuttle_tag)?;
    pool.set_hook(Some(ctl.pool_hook()));
    ctl.report("C waits", |msg| msg.is_pool_at(LatchParked, lpid(5)))?;
    let holds = Arc::new(Holds::<H>::new());
    let tell: Tell = {
        let ctl = ctl.clone();
        Arc::new(move |name| {
            let _ = ctl.note(name);
        })
    };
    // W frees page 5 as the tree's free does.
    let writer = {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        let holds = Arc::clone(&holds);
        spawn(&ctl, move || -> Result<(), StoreError> {
            let g = pool.gate_shared()?;
            let leaf = pin(&pool, mapleaf(1), &Hold::gated(&g))?;
            let mut page = pin(&pool, lpid(5), &Hold::gated(&g))?.into_exclusive()?;
            hold_here(&holds, &tell, "W holds")?;
            page.write_guard(g.epoch())?;
            let old = pool.set_entry(5, Ref::NULL, &g)?;
            page.mark_freed()?;
            drop(page);
            pool.supersede(old, &g)?;
            pool.release_lpid(5)?;
            drop((leaf, g));
            tracker.returned(0);
            Ok(())
        })
    };
    match ctl.next_event()? {
        Seen::Note("W holds") => {}
        other => return Err(format!("W reached {other:?}")),
    }
    let checkpoint = {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        spawn(&ctl, move || {
            let root = s1_checkpoint(&pool);
            tracker.returned(0);
            root
        })
    };
    until(&ctl, "C waits")?;
    holds.release("W holds").map_err(said)?;
    joined::<H, _>(writer)?;
    let root = joined::<H, _>(checkpoint)?;
    check_image(&file, root, &oracle, 1, &pool, root.level)?;
    tracker.check()
}

// ----------------------------------------------------- the floor variant

/// Every frame is held; a split under the root needs one; the pins that would
/// free one belong to a gated writer queued on that root, behind which a flip
/// is pending.
#[test]
fn t_latch_scope_floor() {
    run("t_latch_scope_floor", 0xA4CB_0005, floor_variant::<Shuttle>).unwrap();
}

fn floor_variant<H: Harness>() -> Result<(), String> {
    let (_file, pool) = store_at_floor::<H>(f_min(3, 3), 4, 3, 3).map_err(said)?;
    let pool: Shared<H> = Arc::new(pool);
    let room = Shape::leaf(vec![small_cell(&[0x10], 1, 5, &[1]).map_err(said)?]);
    let full = Shape::leaf(filler_cells(&[0x40], 5, 30).map_err(said)?);
    let root = build(&pool, &Shape::inner(vec![(room, vec![0x18])], full)).map_err(said)?;
    let tracker = tracked(&pool);
    tracker.learn(&pool, &[root]).map_err(said)?;
    let mut pages = Vec::new();
    for x in pages_of(&pool, root).map_err(said)? {
        pages.push(pin(&pool, lpid(x), &Hold::nothing()).map_err(said)?);
    }
    let mut held = Vec::new();
    // W's own frames: two of the ones §5.4 counts for a thread's reservation.
    let frames = pool.stats().map_err(said)?.free;
    while pool.stats().map_err(said)?.free > 2 {
        held.push(pool.reserve_with(&Hold::nothing()).map_err(said)?);
    }
    if frames < 3 {
        return Err("the pool is full before the threads start".into());
    }
    let ctl = Ctl::<usize, H>::new(shuttle_tag)?;
    pool.set_hook(Some(ctl.pool_hook()));
    ctl.pause_when("A", |msg| {
        matches!(
            msg,
            Msg::Tree {
                event: TreeEvent::PlanReady { .. },
                ..
            }
        )
    })?;
    ctl.report("W queued", move |msg| {
        msg.is_pool_at(LatchQueued, lpid(root))
    })?;
    ctl.report("S1 waits", |msg| {
        msg.is_pool_at(GateExclusiveWaiting, lpid(0))
    })?;
    ctl.report("A restarts", |msg| {
        matches!(
            msg,
            Msg::Tree {
                event: TreeEvent::Restart {
                    cause: RestartCause::NoFrame,
                    ..
                },
                ..
            }
        )
    })?;
    let insert = |cell: btree_support::Cell, frames: usize| {
        let (pool, tracker, hook) = (Arc::clone(&pool), tracker.clone(), ctl.tree_hook());
        spawn(&ctl, move || -> Result<Inserted, StoreError> {
            let mut own = Vec::new();
            for _ in 0..frames {
                own.push(pool.reserve_with(&Hold::nothing())?);
            }
            let out = BTree::at(&*pool, root)
                .with_hook(hook)
                .insert(&cell.key, &cell.value, 0);
            tracker.returned_with(0, own.len());
            drop(own);
            out
        })
    };
    let a = insert(new_cell(5, 7).map_err(said)?, 0);
    until(&ctl, "A")?;
    let w = insert(small_cell(&[0x10], 2, 5, &[1]).map_err(said)?, 2);
    until(&ctl, "W queued")?;
    let flip = {
        let pool = Arc::clone(&pool);
        spawn(&ctl, move || s1_flip(&pool))
    };
    until(&ctl, "S1 waits")?;
    ctl.release("A")?;
    until(&ctl, "A restarts")?;
    joined::<H, _>(w)?;
    joined::<H, _>(a)?;
    joined::<H, _>(flip)?;
    drop((held, pages));
    BTree::at(&*pool, root).check().map_err(said)?;
    tracker.check()
}

// --------------------------------------------------- I-LATCH's row test

/// The rule that marks nothing.
struct NoGc;

impl GcStep for NoGc {
    fn marks(&mut self, _: &[(&[u8], &[u8])], _: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        Ok(Marks {
            l: Vec::new(),
            r: Vec::new(),
        })
    }
}

/// Two inserts, one of which splits the leaf the other goes to, and two
/// deletes that pack that parent's other leaves.
#[test]
fn row_i_latch_writers() {
    run("row_i_latch_writers", 0xA4CB_0006, writers::<Shuttle>).unwrap();
}

fn writers<H: Harness>() -> Result<(), String> {
    let (_file, pool) = store_at_floor::<H>(f_min(5, 3), 4, 5, 3).map_err(said)?;
    let pool: Shared<H> = Arc::new(pool);
    let cell = |p: u8, last: u8| small_cell(&[p], last, 5, &[last]);
    let leaf =
        |p: u8| -> Result<Shape, StoreError> { Ok(Shape::leaf(vec![cell(p, 1)?, cell(p, 2)?])) };
    let full = Shape::leaf(filler_cells(&[0x40], 5, 30).map_err(said)?);
    let shape = Shape::inner(
        vec![
            (leaf(0x10).map_err(said)?, vec![0x18]),
            (leaf(0x20).map_err(said)?, vec![0x28]),
            (leaf(0x30).map_err(said)?, vec![0x38]),
        ],
        full,
    );
    let root = build(&pool, &shape).map_err(said)?;
    let tracker = tracked(&pool);
    tracker.learn(&pool, &[root]).map_err(said)?;
    let deletes = [0x10u8, 0x20].map(|p| {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        H::spawn(move || -> Result<bool, StoreError> {
            let gone = BTree::at(&*pool, root).delete(&small_cell(&[p], 1, 5, &[1])?.key)?;
            tracker.returned(0);
            Ok(gone == Deleted::Removed)
        })
    });
    let inserts = [7u64, 9].map(|ts| {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        H::spawn(move || -> Result<bool, StoreError> {
            let new = small_cell(&[0x40, 0xFF], ts as u8, ts, &[0x5A; 64])?;
            let made = BTree::at(&*pool, root).insert(&new.key, &new.value, 0)?;
            tracker.returned(0);
            Ok(made == Inserted::New)
        })
    });
    for thread in deletes.into_iter().chain(inserts) {
        if !joined::<H, _>(thread)? {
            return Err("a write did not do its work".into());
        }
    }
    let tree = BTree::at(&*pool, root);
    tree.check().map_err(said)?;
    for ts in [7u64, 9] {
        let new = small_cell(&[0x40, 0xFF], ts as u8, ts, &[0x5A; 64]).map_err(said)?;
        if tree.get(&new.key).map_err(said)?.as_deref() != Some(&new.value) {
            return Err(format!("the entry of ts {ts} is lost"));
        }
    }
    tracker.check()
}

/// One thread's every write path, under the tracker: a split that cascades to
/// the root of a tree of height 3 and the delete of its key; on trees of
/// height 4 whose pages are all under `U/4`, a delete whose packs go to the
/// left at every level, and a whole sweep, whose `finish` and junction walk
/// pack inner pages. No interleaving: every rank rule is per thread.
#[test]
fn row_i_latch_paths() {
    paths().unwrap();
}

/// An inner node over `left` and `right`, whose keys start at `at` and past it.
fn over(left: Shape, at: u8, right: Shape) -> Shape {
    Shape::inner(vec![(left, vec![at])], right)
}

/// A tree of height 4 over eight leaves of two entries, whose keys start with
/// `0x10`, `0x20`, … `0x80`.
fn sparse() -> Result<Shape, StoreError> {
    let leaf = |p: u8| -> Result<Shape, StoreError> {
        Ok(Shape::leaf(vec![
            small_cell(&[p], 1, 5, &[1])?,
            small_cell(&[p], 2, 5, &[2])?,
        ]))
    };
    Ok(over(
        over(
            over(leaf(0x10)?, 0x18, leaf(0x20)?),
            0x28,
            over(leaf(0x30)?, 0x38, leaf(0x40)?),
        ),
        0x48,
        over(
            over(leaf(0x50)?, 0x58, leaf(0x60)?),
            0x68,
            over(leaf(0x70)?, 0x78, leaf(0x80)?),
        ),
    ))
}

fn paths() -> Result<(), String> {
    let (_file, pool) = store_at_floor::<StdPrimitives>(f_min(4, 5), 4, 4, 5).map_err(said)?;
    let pool = Arc::new(pool);
    let full = tree_of_height_3(&pool, 12).map_err(said)?.root;
    let left = build(&pool, &sparse().map_err(said)?).map_err(said)?;
    let swept = build(&pool, &sparse().map_err(said)?).map_err(said)?;
    let tracker = Tracker::new(|| 0);
    pool.set_probe(tracker.probe());
    let learn = || tracker.learn(&pool, &[full, left, swept]).map_err(said);
    // A step's end: nothing held, no violation, and the places learned again.
    let done = |what: &str| -> Result<(), String> {
        tracker.returned(0);
        tracker.check().map_err(|e| format!("{what}: {e}"))?;
        learn()
    };
    learn()?;
    let tree = BTree::at(&*pool, full);
    let new = new_cell(5, 7).map_err(said)?;
    tree.insert(&new.key, &new.value, 0).map_err(said)?;
    done("a cascading split")?;
    tree.delete(&new.key).map_err(said)?;
    done("a delete")?;
    let tree = BTree::at(&*pool, left);
    let last = small_cell(&[0x80], 2, 5, &[2]).map_err(said)?;
    tree.delete(&last.key).map_err(said)?;
    done("a delete that packs left")?;
    let tree = BTree::at(&*pool, swept);
    let mut pos = SweepPos::start();
    for step in 0..64 {
        let answer = tree.sweep_step(&mut pos, &mut NoGc).map_err(said)?;
        done(&format!("sweep step {step}, now at {pos:?}"))?;
        if answer == (Swept::Done { skips: 0 }) {
            let height = tree.check().map_err(said)?.height;
            // The 16 cells of about 346 bytes are more than one page holds:
            // the tree has lost two levels and keeps a root over its leaves.
            return if height == 2 {
                println!("row_i_latch_paths: {} sweep steps", step + 1);
                Ok(())
            } else {
                Err(format!("the swept tree ends at height {height}"))
            };
        }
    }
    Err("the sweep does not end in 64 steps".into())
}

/// The probe hears of every reservation and of its end (card A-4c-B-F2): after
/// each step the frames it was told of are as many as the pool counts. One
/// thread; the steps take a frame off the free list and from a victim, and end
/// a reservation by its drop, by a load, by a creation and by a creation that
/// finds its page there.
#[test]
fn row_reservations_are_seen() {
    reservations().unwrap();
}

#[derive(Default)]
struct Reservations {
    held: Vec<FrameId>,
    /// How many were made, and how many of a frame that a victim had just left.
    made: usize,
    victims: usize,
    left: Option<FrameId>,
    wrong: Option<String>,
}

impl Reservations {
    fn see(&mut self, point: HookPoint, frame: FrameId) {
        match point {
            HookPoint::RemoveLatched => self.left = Some(frame),
            HookPoint::FrameReserved => {
                self.made += 1;
                self.victims += usize::from(self.left.take() == Some(frame));
                if self.held.contains(&frame) {
                    self.wrong = Some(format!("{frame:?} is reserved twice"));
                }
                self.held.push(frame);
            }
            HookPoint::FrameUnreserved => match self.held.iter().position(|&f| f == frame) {
                Some(at) => drop(self.held.remove(at)),
                None => self.wrong = Some(format!("{frame:?} ends and was not reserved")),
            },
            // The load holds a page now, no reservation.
            HookPoint::LoadPublished if self.held.contains(&frame) => {
                self.wrong = Some(format!("{frame:?} is loaded into and still reserved"));
            }
            _ => {}
        }
    }
}

fn locked(seen: &Mutex<Reservations>) -> MutexGuard<'_, Reservations> {
    seen.lock().unwrap_or_else(PoisonError::into_inner)
}

fn reservations() -> Result<(), String> {
    let (_file, pool) = store_at_floor::<StdPrimitives>(f_min(4, 3), 4, 4, 3).map_err(said)?;
    let base = pool.stats().map_err(said)?.reserved;
    let seen = Arc::new(Mutex::new(Reservations::default()));
    let to = Arc::clone(&seen);
    pool.set_probe(Arc::new(move |point, _, frame| {
        locked(&to).see(point, frame);
    }));
    // After a step: `held` reservations live, `made` of them made in it.
    let step = |what: &str, held: usize, made: usize| -> Result<(), String> {
        let counted = pool.stats().map_err(said)?.reserved - base;
        let mut s = locked(&seen);
        if let Some(wrong) = s.wrong.take() {
            return Err(format!("{what}: {wrong}"));
        }
        let told = (s.held.len(), counted as usize, std::mem::take(&mut s.made));
        if told == (held, held, made) {
            Ok(())
        } else {
            Err(format!(
                "{what}: (told of, counted, made) is {told:?}, not {:?}",
                (held, held, made)
            ))
        }
    };
    let reserve = || pool.reserve_with(&Hold::nothing()).map_err(said);

    let one = reserve()?;
    step("a reservation", 1, 1)?;
    let two = pool.try_reserve().map_err(said)?.ok_or("no free frame")?;
    step("a second, by the form that never waits", 2, 1)?;
    drop(one);
    step("the first one's drop", 1, 0)?;
    drop(two);
    step("the second one's drop", 0, 0)?;

    // A tree of one leaf, and its MapLeaf, which the first creation makes.
    let root = BTree::create(&pool).map_err(said)?.root();
    let made = std::mem::take(&mut locked(&seen).made);
    if made < 2 {
        return Err(format!("a creation reserved {made} frames"));
    }
    step("a creation", 0, 0)?;
    let res = reserve()?;
    let g = pool.gate_shared().map_err(said)?;
    match pool.create(res, lpid(root), Kind::Leaf, g.epoch()) {
        Ok(CreateOutcome::Exists(there, res)) => {
            step("a creation that finds its page", 1, 1)?;
            drop((there, res));
        }
        Ok(_) => return Err("the root was made twice".into()),
        Err(e) => return Err(said(e)),
    }
    drop(g);
    step("the frame that found its page", 0, 0)?;

    evict_out(&pool, lpid(root)).map_err(said)?;
    locked(&seen).made = 0;
    step("an eviction", 0, 0)?;
    drop(pin(&pool, lpid(root), &Hold::nothing()).map_err(said)?);
    step("a load", 0, 1)?;

    // Every free frame, and one more, which a victim leaves.
    let mut held = Vec::new();
    while pool.stats().map_err(said)?.free > 0 {
        held.push(reserve()?);
        step("the free list", held.len(), 1)?;
    }
    locked(&seen).victims = 0;
    held.push(reserve()?);
    step("a victim's frame", held.len(), 1)?;
    if locked(&seen).victims != 1 {
        return Err("the last frame came from no victim".into());
    }
    drop(held);
    step("the end", 0, 0)
}

// ------------------------------------------ t_poison_before_unlatch, reader

/// A reader queued on the leaf root a failing split holds (§9.2 items 1 and
/// 2): the split fails with XX001 when a frame already holds the second page
/// it creates, and the reader gets the error.
#[test]
fn t_poison_before_unlatch_reader() {
    run(
        "t_poison_before_unlatch_reader",
        0xA4CB_0007,
        reader_and_split::<Shuttle>,
    )
    .unwrap();
}

fn reader_and_split<H: Harness>() -> Result<(), String> {
    let (_file, pool) = store_at_floor::<H>(f_min(3, 3), 4, 3, 3).map_err(said)?;
    let pool: Shared<H> = Arc::new(pool);
    let cells = filler_cells(&[0x01], 5, 30).map_err(said)?;
    let key = cells.first().ok_or("no cell")?.key.clone();
    let root = build(&pool, &Shape::leaf(cells)).map_err(said)?;
    // The damage: a live frame of an LPID the bitmap calls free.
    let next = pool.lpid_stats().map_err(said)?.next_lpid;
    let res = pool.reserve_with(&Hold::nothing()).map_err(said)?;
    let g = pool.gate_shared().map_err(said)?;
    match pool.create(res, lpid(next + 1), Kind::Leaf, g.epoch()) {
        Ok(CreateOutcome::Created(made)) => drop(made),
        Ok(_) => return Err("the damaged page was not made".into()),
        Err(e) => return Err(said(e)),
    }
    drop(g);
    let tracker = tracked(&pool);
    let ctl = Ctl::<usize, H>::new(shuttle_tag)?;
    pool.set_hook(Some(ctl.pool_hook()));
    ctl.pause_when("S", |msg| {
        matches!(
            msg,
            Msg::Tree {
                event: TreeEvent::Allocated { .. },
                ..
            }
        )
    })?;
    ctl.report("R waits", move |msg| {
        msg.is_pool_at(LatchParked, lpid(root))
    })?;
    let split = {
        let (pool, hook) = (Arc::clone(&pool), ctl.tree_hook());
        let new = new_cell(5, 7).map_err(said)?;
        spawn(&ctl, move || {
            BTree::at(&*pool, root)
                .with_hook(hook)
                .insert(&new.key, &new.value, 0)
        })
    };
    let s = until(&ctl, "S")?;
    let reader = {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        spawn(&ctl, move || {
            let found = BTree::at(&*pool, root).get(&key);
            tracker.returned(0);
            found
        })
    };
    until(&ctl, "R waits")?;
    // S stops once it has let the root go, until the reader has its answer.
    ctl.pause_when("S let go", move |msg| {
        msg.tag() == s && msg.is_pool_at(Unpinned, lpid(root))
    })?;
    ctl.release("S")?;
    until(&ctl, "S let go")?;
    let read = H::join(reader)?;
    ctl.release("S let go")?;
    let split = H::join(split)?;
    assert_stopped("the reader", &read, DataCorrupted)?;
    if !matches!(split, Err(StoreError::Corrupt(_))) {
        return Err(format!("the split ended with {split:?}"));
    }
    tracker.check()
}
