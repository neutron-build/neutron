//! CreateTree's races on the interleaving harness (S-STORE §6.8, §5.6; §15
//! "The interleaving harness"; card A-7b-B). No thread is paused: the schedule
//! alone places them.
//!
//! - `create_tree_race`, `create_tree_race_split`: two CreateTrees of one id, a third of another id in
//!   the same leaf, which `_split` starts full, and a reader that uses a name as soon as the table has
//!   it. Mutants NAME-BEFORE-ROOT, NAME-AFTER-GATE.
//! - `create_tree_beside_a_checkpoint`, and `_split`: three CreateTrees beside a flip and
//!   step 2; the image holds each tree whole or not at all. Mutant
//!   CREATE-TREE-SPLIT.
//!
//! Both run under A-4c's latch-scope tracker (§5.3): no call returns or yields
//! with a latch, and the directory's pages are latched in their order.

mod btree_support;
mod btree_wb_support;
mod dir_support;
use nucleus_store_testkit as harness;
mod scope_support;
mod wb_support;

use std::sync::Arc;

use btree_support::f_min;
use btree_wb_support::{pin, said, shuttle_tag, store_at_floor};
use dir_support::{BASE, FANOUT, Start, agrees, directory, image};
use harness::{
    Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, at_yield, check,
};
use nucleus_store::btree::{Created, TreeKind};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::page::{self, Kind};
use scope_support::Tracker;
use wb_support::WbFile;
use wb_support::drive::s1_flip;

/// PCT at the harness's floor.
const fn bounds(seed: u64) -> Bounds {
    Bounds {
        explore: Explore::Pct {
            seed,
            depth: FLOOR_PCT_DEPTH,
            executions: FLOOR_EXECUTIONS,
        },
        max_steps: 200_000,
    }
}

/// A tracker on `pool` that knows the directory's pages and every yield.
fn tracked<H: Harness>(pool: &Pool<WbFile, H>, dir_root: u64) -> Result<Tracker, String> {
    let tracker = Tracker::new(shuttle_tag);
    tracker.learn(pool, &[dir_root]).map_err(said)?;
    pool.set_probe(tracker.probe());
    let yields = tracker.clone();
    at_yield(Arc::new(move || yields.yields()));
    Ok(tracker)
}

/// Run `body` 1,000 times; every execution must pass.
fn explore(seed: u64, body: fn() -> Result<(), String>) -> Result<(), String> {
    let report = check(bounds(seed), body).map_err(|f| f.to_string())?;
    if report.executions != FLOOR_EXECUTIONS {
        return Err(format!("{report:?}"));
    }
    Ok(())
}

#[test]
fn create_tree_race() {
    explore(0xA7B0_0001, || race::<Shuttle>(Start::Empty)).unwrap();
}

#[test]
fn create_tree_race_split() {
    explore(0xA7B0_0002, || race::<Shuttle>(Start::FullLeaf)).unwrap();
}

fn race<H: Harness>(start: Start) -> Result<(), String> {
    let (_file, pool) = store_at_floor::<H>(f_min(5, 3), FANOUT, 5, 3).map_err(said)?;
    let (dir, mut model) = directory(&pool, start).map_err(said)?;
    let tracker = tracked(&pool, dir.root())?;
    let w = Arc::new((pool, dir));
    let ids = [BASE + 11, BASE + 11, BASE + 12];
    let makers = ids.map(|id| {
        let (w, tracker) = (Arc::clone(&w), tracker.clone());
        H::spawn(move || {
            let made = w.1.create_tree(&w.0, id, TreeKind::Relation);
            tracker.returned(0);
            made
        })
    });
    let reader = {
        let w = Arc::clone(&w);
        H::spawn(move || -> Result<(), String> {
            for _ in 0..40 {
                let Some(name) = w.1.tree(ids[0]).map_err(said)?.and_then(|t| t.name()) else {
                    H::yield_now();
                    continue;
                };
                // Root names, step (2): the pin holds nothing, then the latch.
                let p = pin(&w.0, PageKey::Lpid(name.root), &Hold::nothing()).map_err(said)?;
                let g = p.latch_shared().map_err(said)?;
                let h = page::read_header(&g).map_err(said)?;
                let slots = page::header(&g).map_err(said)?.nslots;
                if (h.kind, h.id, slots) != (Kind::Leaf, name.root, 0) {
                    return Err(format!("{name:?} names a {:?} page {}", h.kind, h.id));
                }
                return Ok(());
            }
            Ok(())
        })
    };
    let mut made = Vec::new();
    for m in makers {
        made.push(H::join(m).map_err(said)?.map_err(said)?);
    }
    H::join(reader).map_err(said)??;
    let one = made[..2].iter().filter(|c| **c == Created::New).count();
    if one != 1 || made[2] != Created::New {
        return Err(format!("the three gave {made:?}"));
    }
    for id in &ids[1..] {
        let name = w.1.tree(*id).map_err(said)?.and_then(|t| t.name());
        model.insert(*id, name.ok_or("a tree has no name")?);
    }
    tracker.check()?;
    agrees(&w.0, &w.1, &model).map_err(said)
}

#[test]
fn create_tree_beside_a_checkpoint() {
    explore(0xA7B0_0003, || checkpoint::<Shuttle>(Start::Empty)).unwrap();
}

#[test]
fn create_tree_beside_a_checkpoint_split() {
    explore(0xA7B0_0004, || checkpoint::<Shuttle>(Start::FullRoot)).unwrap();
}

fn checkpoint<H: Harness>(start: Start) -> Result<(), String> {
    let (file, pool) = store_at_floor::<H>(f_min(3, 3), FANOUT, 3, 3).map_err(said)?;
    let (dir, mut model) = directory(&pool, start).map_err(said)?;
    let before = model.len();
    let tracker = tracked(&pool, dir.root())?;
    let w = Arc::new((pool, dir));
    let maker = {
        let (w, tracker) = (Arc::clone(&w), tracker.clone());
        H::spawn(move || {
            (1..=3).try_for_each(|i| {
                let made = w.1.create_tree(&w.0, BASE + i, TreeKind::Relation);
                tracker.returned(0);
                made.map(|_| ())
            })
        })
    };
    let ckpt = {
        let w = Arc::clone(&w);
        H::spawn(move || {
            s1_flip(&w.0)?;
            w.0.step2_data()?;
            w.0.step2_map()
        })
    };
    H::join(maker).map_err(said)?.map_err(said)?;
    let at = H::join(ckpt).map_err(said)?.map_err(said)?;
    // `image` refuses a root without its entry and an entry without its root.
    let got = image(&file, &w.1, at).map_err(said)?;
    for i in 1..=3u64 {
        let there = got.contains_key(&(BASE + i));
        if there != (got.len() - before >= i as usize) {
            return Err(format!("the image's trees are not the first ones: {got:?}"));
        }
        let name = w.1.tree(BASE + i).map_err(said)?.and_then(|t| t.name());
        model.insert(BASE + i, name.ok_or("a tree has no name")?);
    }
    tracker.check()?;
    agrees(&w.0, &w.1, &model).map_err(said)
}
