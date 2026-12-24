//! `t_latch_scope` (card A-4c-B; S-STORE §5.3, §15 I-LATCH, §15.1) and
//! I-LATCH's row test on the tree's own writers, under the interleaving
//! harness, each judged by the latch-scope tracker of `scope_support`.
//!
//! - `t_latch_scope_two_leaves`: §15.1's two-leaf fixture, and before it the
//!   creation of a MapLeaf under its MapInner's latch. Mutants
//!   LATCH-ACROSS-YIELD, NESTED-READ-UNDER-LATCH.
//! - `t_latch_scope_load`: a MapLeaf's load nested in a page's. Mutant
//!   LOAD-ACROSS-YIELD.
//! - `row_i_latch_writers`: a split against an insert of the same leaf and two
//!   packing deletes. Mutant COUPLING-EARLY-RELEASE.
//! - `row_i_latch_paths`: every write path of one thread. Mutants
//!   PACK-RIGHT-FIRST, DELETE-LEFT-FIRST, FINISH-HOLD-DEEPER.

mod btree_support;
mod btree_wb_support;
mod harness;
mod scope_support;
mod wb_support;

use std::sync::Arc;

use btree_support::{Shape, f_min};
use btree_wb_support::{
    Ctl, DoneOnDrop, Seen, build, evict_out, filler_cells, new_cell, said, shuttle_tag, small_cell,
    store_at_floor, tree_of_height_3,
};
use harness::{Bounds, Explore, Harness, Shuttle, at_yield, check};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Deleted, GcStep, Inserted, Marks, SweepPos, Swept};
use nucleus_store::buf::{Hold, HookPoint, PageKey, Pool};
use nucleus_store::sync::StdPrimitives;
use scope_support::Tracker;

use wb_support::drive::s3_new_page;

use wb_support::{H_MIN_TEST, WbFile, pin_read, wb_pool};

use HookPoint::{EvictWrite, SweepEnded};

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
