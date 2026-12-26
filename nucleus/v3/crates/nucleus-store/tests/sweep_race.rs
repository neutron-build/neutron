//! Sweeps beside a merger and a writer on the interleaving harness (S-STORE
//! §10.4; I-GC-COMPLETE, §10.2; §15 "The interleaving harness"; card
//! A-4b-SWEEP). A tree of three levels: three inner pages of two leaves. Two
//! sweeps, one at the watermark and one below it, a thread whose deletes merge
//! the first inner page with the second and then their leaves, and one that
//! inserts and splits a leaf. Once all have ended, no entry at or below the
//! watermark is left, and every other one is as the merger and the writer left
//! it. No thread is paused: a sweep yields after each step that leaves a cascade
//! under way, holding nothing, so that the schedule often places the merge there.
//!
//! All run under A-4c's latch-scope tracker (§5.3). Mutant FENCE-REREAD.

mod btree_support;
mod btree_wb_support;
use nucleus_store_testkit as harness;
mod scope_support;
mod wb_support;

use std::sync::Arc;

use btree_support::{Cell, Shape, f_min};
use btree_wb_support::{build, cell_of_cost, leak_check, said, shuttle_tag, store_at_floor};
use harness::{
    Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, at_yield, check,
};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Deleted, GcStep, Inserted, Marks, SweepPos, Swept};
use nucleus_store::entry;
use scope_support::Tracker;

/// The watermark, and the ts of what stays.
const W: u64 = 10;
const NEW: u64 = 20;

/// The map's fanout.
const FANOUT: u64 = 4;

/// Every cell's cost: seven fill a leaf, and a pack fills six.
const COST: usize = 560;

/// PCT at the harness's floor.
const BOUNDS: Bounds = Bounds {
    explore: Explore::Pct {
        seed: 0xA4B5_0001,
        depth: FLOOR_PCT_DEPTH,
        executions: FLOOR_EXECUTIONS,
    },
    max_steps: 200_000,
};

#[test]
fn sweeps_beside_a_merger_and_a_writer() {
    let report = check(BOUNDS, race::<Shuttle>).unwrap();
    assert_eq!(report.executions, FLOOR_EXECUTIONS);
}

/// The rule of a sweep at this watermark: nothing at or below it stays.
struct Below(u64);

impl GcStep for Below {
    fn marks(&mut self, l: &[(&[u8], &[u8])], r: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        let of = |leaf: &[(&[u8], &[u8])]| -> Result<Vec<usize>, StoreError> {
            let mut marks = Vec::new();
            for (i, (k, _)) in leaf.iter().enumerate() {
                if entry::decode_key(k)?.1 <= self.0 {
                    marks.push(i);
                }
            }
            Ok(marks)
        };
        Ok(Marks {
            l: of(l)?,
            r: of(r)?,
        })
    }
}

/// Leaf `x`: user keys `[x, i]`, each with the ts named.
fn leaf(x: u8, ts: &[u64]) -> Result<Vec<Cell>, StoreError> {
    let cells = (0u8..).zip(ts);
    cells
        .map(|(i, ts)| cell_of_cost(&[x, i], *ts, COST))
        .collect()
}

fn race<H: Harness>() -> Result<(), String> {
    let (_file, pool) = store_at_floor::<H>(f_min(5, 4), FANOUT, 5, 4).map_err(said)?;
    // The first page keeps four entries, the second two; the rest keep one each
    // and lose one at 4 and one at 8.
    let old = [NEW, 8, 4];
    let leaves = [
        leaf(1, &[NEW, 8, NEW, NEW, NEW]).map_err(said)?,
        leaf(2, &[NEW, 4, NEW]).map_err(said)?,
        leaf(3, &old).map_err(said)?,
        leaf(4, &old).map_err(said)?,
        leaf(5, &old).map_err(said)?,
        leaf(6, &old).map_err(said)?,
    ];
    let mut want: Vec<Vec<u8>> = Vec::new();
    for c in leaves.iter().flatten() {
        if entry::decode_key(&c.key).map_err(said)?.1 > W {
            want.push(c.key.clone());
        }
    }
    let [a, b, c, d, e, f] = leaves.map(Shape::leaf);
    let two = |l: Shape, sep: u8, r: Shape| Shape::inner(vec![(l, vec![sep])], r);
    let shape = Shape::inner(
        vec![(two(a, 2, b), vec![3]), (two(c, 4, d), vec![5])],
        two(e, 6, f),
    );
    let root = build(&pool, &shape).map_err(said)?;
    // The merger deletes what the first two leaves keep, all but one entry.
    let doomed: Vec<Vec<u8>> = want[1..6].iter().rev().cloned().collect();
    want.drain(1..6);
    let mut fresh = Vec::new();
    for i in 0..4u8 {
        fresh.push(cell_of_cost(&[5, 0, i], NEW, COST).map_err(said)?);
    }
    want.extend(fresh.iter().map(|c| c.key.clone()));
    want.sort();

    let tracker = Tracker::new(shuttle_tag);
    tracker.learn(&pool, &[root]).map_err(said)?;
    pool.set_probe(tracker.probe());
    let yields = tracker.clone();
    at_yield(Arc::new(move || yields.yields()));
    let pool = Arc::new(pool);
    let sweeper = |at: u64| {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        H::spawn(move || -> Result<(), String> {
            let tree = BTree::at(&pool, root);
            let mut pos = SweepPos::start();
            loop {
                let step = tree.sweep_step(&mut pos, &mut Below(at)).map_err(said)?;
                tracker.returned(0);
                if step != Swept::Step {
                    return Ok(());
                }
                if pos.cascade.is_some() {
                    H::yield_now();
                }
            }
        })
    };
    let (at, below) = (sweeper(W), sweeper(5));
    let merger = {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        H::spawn(move || -> Result<(), String> {
            for k in &doomed {
                let gone = BTree::at(&pool, root).delete(k).map_err(said)?;
                tracker.returned(0);
                if gone != Deleted::Removed {
                    return Err(format!("deleted {gone:?}"));
                }
            }
            Ok(())
        })
    };
    let writer = {
        let (pool, tracker) = (Arc::clone(&pool), tracker.clone());
        H::spawn(move || -> Result<(), String> {
            for c in &fresh {
                let put = BTree::at(&pool, root).insert(&c.key, &c.value, 0);
                tracker.returned(0);
                if put.map_err(said)? != Inserted::New {
                    return Err("an entry was there".into());
                }
            }
            Ok(())
        })
    };
    for thread in [at, below, merger, writer] {
        H::join(thread).map_err(said)??;
    }
    tracker.check()?;
    if let Some(class) = pool.poison().class() {
        return Err(format!("the store is marked {class:?}"));
    }
    let tree = BTree::at(&pool, root);
    tree.check()?;
    leak_check(&pool, &[root]).map_err(said)?;
    let (mut held, mut from) = (Vec::new(), Vec::new());
    while let Some((k, _)) = tree.seek_ge(&from).map_err(said)? {
        from = [&k[..], &[0]].concat();
        held.push(k);
    }
    let mut left = 0;
    for k in &held {
        left += usize::from(entry::decode_key(k).map_err(said)?.1 <= W);
    }
    if left > 0 {
        return Err(format!("the pass left {left} entries below the watermark"));
    }
    if held != want {
        return Err(format!("{} entries, not {}", held.len(), want.len()));
    }
    Ok(())
}
