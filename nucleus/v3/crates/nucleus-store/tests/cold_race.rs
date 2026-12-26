//! The race of a restart for a cold page with the merge that frees the page, on
//! the interleaving harness (S-STORE §5.3, §5.4; §15 "The interleaving harness";
//! card A-7b-N-COLD). A tree of three leaves whose right-most leaf is in no
//! frame; a reader and a writer go to that leaf; a third thread deletes in the
//! leaf before it until a merge frees the page, then evicts it if nobody has it
//! pinned, and in `_reused` gives its LPID to a new tree. Every answer is the
//! one the entries demand, and nothing fails. No thread is paused; one that
//! restarts for that page yields first, holding nothing, so that the schedule
//! often places the merge there.
//!
//! All run under A-4c's latch-scope tracker (§5.3): no call returns or yields
//! with a latch or a pin. Mutants COLD-UNMAPPED-FATAL-R and -W.

mod btree_support;
mod btree_wb_support;
use nucleus_store_testkit as harness;
mod root_support;
mod scope_support;
mod wb_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use btree_support::{ek, f_min, live};
use btree_wb_support::{Cells, cells_of, evict_out, said, shuttle_tag, store_at_floor};
use harness::{
    Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, at_yield, check,
};
use nucleus_store::btree::{
    BTree, Deleted, Directory, Inserted, RestartCause, TreeEvent, TreeHook,
};
use nucleus_store::buf::PageKey;
use root_support::{FANOUT, make, take_down};
use scope_support::Tracker;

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

/// How often, over a test's executions, somebody restarted for the page and
/// went on once it was unmapped: the interleaving the test is about.
type Late = Arc<AtomicU64>;

/// 1,000 executions, each of which must pass, and some must be late.
fn explore(seed: u64, reused: bool) -> Result<(), String> {
    let late = Late::default();
    let count = Arc::clone(&late);
    let report = check(bounds(seed), move || race::<Shuttle>(reused, &count));
    let report = report.map_err(|f| f.to_string())?;
    if report.executions != FLOOR_EXECUTIONS {
        return Err(format!("{report:?}"));
    }
    match late.load(Ordering::Relaxed) {
        0 => Err("no page went between a restart and its pin".into()),
        _ => Ok(()),
    }
}

#[test]
fn a_cold_page_beside_its_merge() {
    explore(0xA7BC_0001, false).unwrap();
}

#[test]
fn a_cold_page_beside_its_merge_reused() {
    explore(0xA7BC_0002, true).unwrap();
}

fn race<H: Harness>(reused: bool, late: &Late) -> Result<(), String> {
    let (_file, pool) = store_at_floor::<H>(f_min(4, 3), FANOUT, 4, 3).map_err(said)?;
    let dir = Directory::create(&pool).map_err(said)?;
    let root = make(&pool, &dir, 7).map_err(said)?;
    let value = live(&[3; 600]).map_err(said)?;
    let x = BTree::at(&pool, root);
    let mut last = 0;
    let (left, cold) = loop {
        last += 1;
        x.insert(&ek(2 * last, 5), &value, 0).map_err(said)?;
        if let Cells::Inner(kids, right) = cells_of(&pool, root).map_err(said)?
            && let [_, (left, _)] = kids[..]
        {
            break (left, right);
        }
    };
    let Cells::Leaf(cells) = cells_of(&pool, left).map_err(said)? else {
        return Err("the tree has three levels".into());
    };
    // The page to go keeps two entries, so that the merge fits.
    let Cells::Leaf(kept) = cells_of(&pool, cold).map_err(said)? else {
        return Err("the tree has three levels".into());
    };
    let mut doomed: Vec<Vec<u8>> = kept.iter().rev().skip(2).map(|c| c.0.clone()).collect();
    for k in &doomed {
        x.delete(k).map_err(said)?;
    }
    let first = doomed.len();
    let doomed_later: Vec<Vec<u8>> = cells.into_iter().map(|c| c.0).collect();
    doomed.extend(doomed_later);
    let tracker = Tracker::new(shuttle_tag);
    tracker.learn(&pool, &[dir.root(), root]).map_err(said)?;
    tracker.directory(dir.root());
    // After the tracker, which reads every page.
    evict_out(&pool, PageKey::Lpid(cold)).map_err(said)?;
    pool.set_probe(tracker.probe());
    let yields = tracker.clone();
    at_yield(Arc::new(move || yields.yields()));

    let w = Arc::new((pool, dir));
    let beside: TreeHook = {
        let (w, late) = (Arc::downgrade(&w), Arc::clone(late));
        Arc::new(move |e: &TreeEvent| {
            let for_it = match e {
                TreeEvent::ReaderRestart { cold: at }
                | TreeEvent::Restart {
                    cause: RestartCause::ColdPage(at),
                    ..
                } => *at == PageKey::Lpid(cold),
                _ => false,
            };
            if for_it {
                H::yield_now();
                let gone = w.upgrade().is_some_and(|w| {
                    matches!(w.0.frame_of(PageKey::Lpid(cold)), Ok(None))
                        && matches!(w.0.lpid_is_free(cold), Ok(true))
                });
                late.fetch_add(u64::from(gone), Ordering::Relaxed);
            }
        })
    };
    let (new, held) = (ek(2 * last + 1, 5), ek(2 * last, 5));
    let reader = {
        let beside = Arc::clone(&beside);
        let (w, tracker, held, value) =
            (Arc::clone(&w), tracker.clone(), held.clone(), value.clone());
        H::spawn(move || -> Result<(), String> {
            let t = BTree::at(&w.0, root).with_hook(beside);
            let got = t.get(&held).map_err(said)?;
            tracker.returned(0);
            let next = t.seek_ge(&held).map_err(said)?;
            tracker.returned(0);
            if got.as_ref() != Some(&value) || next != Some((held, value)) {
                return Err(format!("read {got:?} and {next:?}"));
            }
            Ok(())
        })
    };
    let writer = {
        let (w, tracker, new, value) =
            (Arc::clone(&w), tracker.clone(), new.clone(), value.clone());
        H::spawn(move || -> Result<(), String> {
            let t = BTree::at(&w.0, root).with_hook(beside);
            let put = t.insert(&new, &value, 0).map_err(said)?;
            tracker.returned(0);
            let gone = t.delete(&new).map_err(said)?;
            tracker.returned(0);
            if put != Inserted::New || gone != Deleted::Removed {
                return Err(format!("wrote {put:?} and {gone:?}"));
            }
            Ok(())
        })
    };
    let merger = {
        let (w, tracker, doomed) = (Arc::clone(&w), tracker.clone(), doomed.clone());
        H::spawn(move || -> Result<(), String> {
            let t = BTree::at(&w.0, root);
            for k in &doomed[first..] {
                let gone = t.delete(k).map_err(said)?;
                tracker.returned(0);
                if gone != Deleted::Removed {
                    return Err(format!("deleted {gone:?}"));
                }
            }
            if !w.0.lpid_is_free(cold).map_err(said)? {
                return Err(format!(
                    "no merge freed the page {cold} after {left}: {:?}",
                    t.pages()
                ));
            }
            // A page somebody has pinned stays; that is another interleaving.
            let at = PageKey::Lpid(cold);
            if let Some(f) = w.0.frame_of(at).map_err(said)?
                && w.0.frame_info(f).map_err(said)?.pins == 0
            {
                let _kept = evict_out(&w.0, at);
            }
            if reused {
                let z = make(&w.0, &w.1, 9).map_err(said)?;
                tracker.returned(0);
                if z != cold {
                    return Err(format!("the new tree's root is {z}, not {cold}"));
                }
                take_down(&w.0, &w.1, 9).map_err(said)?;
            }
            Ok(())
        })
    };
    H::join(reader).map_err(said)??;
    H::join(writer).map_err(said)??;
    H::join(merger).map_err(said)??;
    tracker.check()?;
    if let Some(class) = w.0.poison().class() {
        return Err(format!("the store is marked {class:?}"));
    }
    let t = BTree::at(&w.0, root);
    t.check()?;
    for u in 1..=last {
        let k = ek(2 * u, 5);
        let want = (!doomed.contains(&k)).then_some(&value);
        if t.get(&k).map_err(said)?.as_ref() != want {
            return Err(format!("key {u} is not as the deletes left it"));
        }
    }
    match t.get(&new).map_err(said)? {
        None => Ok(()),
        Some(_) => Err("the writer's entry is still there".into()),
    }
}
