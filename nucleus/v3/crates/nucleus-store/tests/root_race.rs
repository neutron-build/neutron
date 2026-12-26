//! The races of a tree's operations with its drop on the interleaving harness
//! (S-STORE §6.8 "Root names"; §15 "The interleaving harness"; card A-7b-N). A
//! reader, a writer and a sweep of a tree run beside its drop
//! (`root_support::take_down`, card A-7b-C's) and a thread that gives the root's
//! LPID to another tree. Each answer is the live tree's or `Gone`, and after the
//! first `Gone` always `Gone`; no call fails; the other trees are as if alone.
//! No thread is paused: the schedule alone places them, helped in the cold cases
//! by a yield after each read of the name and after the drop. The cases one by
//! one are `root_names.rs`'s, but for case B, which is `drop_tree.rs`'s.
//!
//! - `a_drop_and_a_create`: the LPID becomes another tree's root (case A).
//! - `a_drop_and_a_split`: it becomes a leaf below another root (case D).
//! - `a_cold_root_and_a_drop`, `_split`: the same with the root in no frame at
//!   the start, so the writers restart.
//!
//! All run under A-4c's latch-scope tracker (§5.3). Mutants
//! ROOT-NAME-UNVALIDATED, ROOT-HEADER-MISMATCH-FATAL, ROOT-PIN-UNMAPPED-FATAL.

mod btree_support;
mod btree_wb_support;
use nucleus_store_testkit as harness;
mod root_ops;
mod root_support;
mod scope_support;
mod wb_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use btree_support::{ek, f_min, live};
use btree_wb_support::{Cells, cells_of, evict_out, said, shuttle_tag, store_at_floor, usable};
use harness::{
    Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, at_yield, check,
};
use nucleus_store::btree::{BTree, Directory, LiveTree, Rooted, TreeEvent, TreeHook};
use nucleus_store::buf::{PageKey, Pool};
use nucleus_store::page;
use root_ops::Do;
use root_support::{FANOUT, make, take_down};
use scope_support::Tracker;
use wb_support::WbFile;

/// The tree that is dropped, and the two others.
const X: u64 = 7;
const Y: u64 = 8;
const Z: u64 = 9;

/// Y's values, of which few fill a leaf.
const LONG: usize = 480;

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

/// How often, over a test's executions, an operation read a `live` entry and
/// answered `Gone`: the interleaving the test is about.
type Late = Arc<AtomicU64>;

/// What a test varies.
#[derive(Clone, Copy)]
struct Case {
    /// The LPID goes to a split of Y, not to a new tree.
    split: bool,
    /// The root starts in no frame.
    cold: bool,
}

/// 1,000 executions of `case`; each must pass, and some must be late.
fn explore(seed: u64, case: Case) -> Result<(), String> {
    let late = Late::default();
    let count = Arc::clone(&late);
    let report = check(bounds(seed), move || race::<Shuttle>(case, &count));
    let report = report.map_err(|f| f.to_string())?;
    if report.executions != FLOOR_EXECUTIONS {
        return Err(format!("{report:?}"));
    }
    match late.load(Ordering::Relaxed) {
        0 => Err("no operation lost its tree after it had read the name".into()),
        _ => Ok(()),
    }
}

#[test]
fn a_drop_and_a_create() {
    let (split, cold) = (false, false);
    explore(0xA7B0_0011, Case { split, cold }).unwrap();
}

#[test]
fn a_drop_and_a_split() {
    let (split, cold) = (true, false);
    explore(0xA7B0_0012, Case { split, cold }).unwrap();
}

#[test]
fn a_cold_root_and_a_drop() {
    let (split, cold) = (false, true);
    explore(0xA7B0_0013, Case { split, cold }).unwrap();
}

#[test]
fn a_cold_root_and_a_drop_split() {
    let (split, cold) = (true, true);
    explore(0xA7B0_0014, Case { split, cold }).unwrap();
}

/// The operations of `ops` on X in turn, each with the answer it has while X is
/// `live`. The tree goes once, so nothing answers after the first `Gone`.
fn ask<H: Harness>(
    pool: &Pool<WbFile, H>,
    dir: &Directory<H>,
    tracker: &Tracker,
    late: &Late,
    (cold, ops): (bool, &[(Do, u64, &str)]),
) -> Result<(), String> {
    let mut gone = false;
    for (op, u, want) in ops {
        let Some(tree) = dir.tree(X).map_err(said)? else {
            return Ok(());
        };
        let named = Arc::new(AtomicU64::new(0));
        let n = Arc::clone(&named);
        let hook: TreeHook = Arc::new(move |e: &TreeEvent| {
            if matches!(e, TreeEvent::RootRead { .. }) {
                n.fetch_add(1, Ordering::Relaxed);
                // So that the drop often falls between the name and the pin.
                if cold {
                    H::yield_now();
                }
            }
        });
        let got = op.run(&LiveTree::new(pool, &tree).with_hook(hook), *u);
        tracker.returned(0);
        match got.map_err(|e| format!("{op:?}: {e:?}"))? {
            Rooted::Gone => {
                gone = true;
                late.fetch_add(named.load(Ordering::Relaxed).min(1), Ordering::Relaxed);
            }
            Rooted::Live(got) if !gone && got.contains(want) => {}
            other => return Err(format!("{op:?} at {u}, gone {gone}: {other:?}")),
        }
    }
    Ok(())
}

fn race<H: Harness>(case: Case, late: &Late) -> Result<(), String> {
    let (_file, pool) = store_at_floor::<H>(f_min(5, 3), FANOUT, 5, 3).map_err(said)?;
    let dir = Directory::create(&pool).map_err(said)?;
    let r = make(&pool, &dir, X).map_err(said)?;
    let y = make(&pool, &dir, Y).map_err(said)?;
    let long = live(&[3; LONG]).map_err(said)?;
    for u in 1..=3 {
        let short = live(&[1; 9]).map_err(said)?;
        BTree::at(&pool, r)
            .insert(&ek(u, 5), &short, 0)
            .map_err(said)?;
    }
    // One entry short of a split, where the case wants one.
    let cost = page::leaf_cell_cost(ek(1, 5).len(), long.len()).map_err(said)?;
    let full = (usable() / cost) as u64;
    let before = if case.split { full } else { 1 };
    for u in 1..=before {
        BTree::at(&pool, y)
            .insert(&ek(u, 5), &long, 0)
            .map_err(said)?;
    }
    let tracker = Tracker::new(shuttle_tag);
    tracker.learn(&pool, &[dir.root(), r, y]).map_err(said)?;
    tracker.directory(dir.root());
    // After the tracker, which reads every page.
    if case.cold {
        evict_out(&pool, PageKey::Lpid(r)).map_err(said)?;
    }
    pool.set_probe(tracker.probe());
    let yields = tracker.clone();
    at_yield(Arc::new(move || yields.yields()));

    let w = Arc::new((pool, dir));
    let scripts: [&'static [(Do, u64, &'static str)]; 3] = [
        &[
            (Do::Get, 1, "Some"),
            (Do::Seek, 1, "Some"),
            (Do::Get, 1, "Some"),
        ],
        &[(Do::Insert, 20, "New"), (Do::Delete, 2, "Removed")],
        &[
            (Do::Put, 3, "Replaced"),
            (Do::Sweep, 3, ""),
            (Do::DeleteSame, 40, "Absent"),
        ],
    ];
    let users = scripts.map(|ops| {
        let (w, tracker, late) = (Arc::clone(&w), tracker.clone(), Arc::clone(late));
        H::spawn(move || ask(&w.0, &w.1, &tracker, &late, (case.cold, ops)))
    });
    let dropper = {
        let (w, tracker, long) = (Arc::clone(&w), tracker.clone(), long.clone());
        H::spawn(move || -> Result<(), String> {
            take_down(&w.0, &w.1, X).map_err(said)?;
            // Unmapped and in no frame, unless somebody has it pinned.
            if case.cold {
                let at = PageKey::Lpid(r);
                if let Some(f) = w.0.frame_of(at).map_err(said)?
                    && w.0.frame_info(f).map_err(said)?.pins == 0
                {
                    let _kept = evict_out(&w.0, at);
                }
                H::yield_now();
            }
            if case.split {
                let y = BTree::at(&w.0, y);
                y.insert(&ek(before + 1, 5), &long, 0).map_err(said)?;
            } else {
                let z = make(&w.0, &w.1, Z).map_err(said)?;
                if z != r {
                    return Err(format!("Z's root is {z}, not {r}"));
                }
                BTree::at(&w.0, z)
                    .insert(&ek(1, 5), &long, 0)
                    .map_err(said)?;
            }
            tracker.returned(0);
            Ok(())
        })
    };
    for user in users {
        H::join(user).map_err(said)??;
    }
    H::join(dropper).map_err(said)??;
    tracker.check()?;
    if let Some(class) = w.0.poison().class() {
        return Err(format!("the store is marked {class:?}"));
    }

    // The others hold what this body gave them and nothing of X's.
    let holds = |root: u64, n: u64| -> Result<(), String> {
        let t = BTree::at(&w.0, root);
        t.check()?;
        let mut from = Vec::new();
        for u in 1..=n {
            match t.seek_ge(&from).map_err(said)? {
                Some((k, v)) if k == ek(u, 5) && v == long => from = [&k[..], &[0]].concat(),
                other => return Err(format!("{root}: not key {u}: {other:?}")),
            }
        }
        match t.seek_ge(&from).map_err(said)? {
            None => Ok(()),
            Some((k, _)) => Err(format!("{root} holds a foreign key {k:?}")),
        }
    };
    if case.split {
        match cells_of(&w.0, y).map_err(said)? {
            Cells::Inner(kids, right) if right == r || kids.iter().any(|k| k.0 == r) => {}
            other => return Err(format!("Y's split did not take {r}: {other:?}")),
        }
        holds(y, before + 1)
    } else {
        holds(y, 1)?;
        holds(r, 1)
    }
}
