//! The tests of the timeline (card B-1c-A). They are in the crate since they read its state.
//!
//! The model is plain sets: it keeps every commit that was given, those done, those flipped, the
//! snapshots by ts, and `W`, and works `visible_ts`, `M` and what a caller-chosen ts is
//! admitted at out of all of them. It shares nothing with the code.
#![allow(clippy::indexing_slicing)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use nucleus_store::sync::StdPrimitives;
use proptest::prelude::*;
use proptest::test_runner::{RngSeed, TestRunner};

use super::{Marks, Prefix, Registry};
use crate::TxnError;

/// The cases, over one run of [`the_prefix_is_the_plain_one`], in which a hole stood: a commit
/// done above `visible_ts`, behind one that was not.
static HOLES: AtomicUsize = AtomicUsize::new(0);
/// The cases in which a flipped commit was not finalized while `visible_ts` had passed it.
static UNFINALIZED: AtomicUsize = AtomicUsize::new(0);
/// The cases in which `W` started above 0 (mutant W-FLOOR-ZERO needs them).
static FLOORED: AtomicUsize = AtomicUsize::new(0);

/// A commit that has its ts and is not over: a small one waiting to be done, or a large one
/// waiting to be finalized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Live {
    Ticket,
    Flipped,
}

#[derive(Debug, Clone)]
enum Step {
    /// The sequencer gives the next ts.
    Give,
    /// A ticket is done: among the live tickets.
    Done(prop::sample::Index),
    /// A ticket is flipped: among the live tickets.
    Flip(prop::sample::Index),
    /// A flipped commit is finalized: among them.
    Finalize(prop::sample::Index),
    /// A snapshot of `visible_ts`.
    Snapshot,
    /// A snapshot at a caller-chosen ts.
    At(u64),
    /// A snapshot is let go: among them.
    Drop(prop::sample::Index),
    /// The test publishes `W`.
    Publish,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        5 => Just(Step::Give),
        5 => any::<prop::sample::Index>().prop_map(Step::Done),
        3 => any::<prop::sample::Index>().prop_map(Step::Flip),
        2 => any::<prop::sample::Index>().prop_map(Step::Finalize),
        2 => Just(Step::Snapshot),
        3 => (0u64..14).prop_map(Step::At),
        3 => any::<prop::sample::Index>().prop_map(Step::Drop),
        1 => Just(Step::Publish),
    ]
}

/// The model.
struct Plain {
    /// The sequencer's last ts.
    last: u64,
    /// What has its ts and is not over.
    live: Vec<(u64, Live)>,
    done: BTreeSet<u64>,
    large: BTreeSet<u64>,
    held: BTreeMap<u64, u64>,
    watermark: u64,
}

impl Plain {
    /// `visible_ts`: the frontier, on over every commit done in a row.
    fn visible(&self, floor: u64) -> u64 {
        let mut v = floor;
        while self.done.contains(&(v + 1)) {
            v += 1;
        }
        v
    }

    /// `M`: the first flipped commit that is not finalized stops it.
    fn materialized(&self, floor: u64) -> u64 {
        let v = self.visible(floor);
        self.large.first().map_or(v, |&c| v.min(c - 1))
    }

    fn accepts(&self, t: u64, floor: u64) -> bool {
        self.watermark <= t && t <= self.visible(floor)
    }
}

/// The `at`th of `live`'s entries of `kind`, if any.
fn pick(live: &[(u64, Live)], at: prop::sample::Index, kind: Live) -> Option<usize> {
    let mine: Vec<usize> = live
        .iter()
        .enumerate()
        .filter(|(_, (_, k))| *k == kind)
        .map(|(n, _)| n)
        .collect();
    mine.get(at.index(mine.len().max(1))).copied()
}

fn plain(
    steps: Vec<Step>,
    frontier: u64,
    gc_w: u64,
    snapshots: Vec<prop::sample::Index>,
) -> Result<(), TestCaseError> {
    let marks: Arc<Marks<StdPrimitives>> = Marks::new();
    // What `open` does with the marks: both at the recovered frontier, and `M`'s reader.
    let read = (marks.frontier())(frontier);
    prop_assert_eq!(read().ok(), Some(frontier));
    prop_assert_eq!(
        (marks.visible.load(), marks.materialized.load()),
        (frontier, frontier)
    );
    let mut prefix = Prefix {
        done: BTreeSet::new(),
        large: BTreeSet::new(),
        waiting: BTreeSet::new(),
    };
    let mut registry = Registry {
        held: BTreeMap::new(),
        watermark: gc_w,
    };
    let mut to_wake = [0u64; 1];
    let mut model = Plain {
        last: frontier,
        live: Vec::new(),
        done: BTreeSet::new(),
        large: BTreeSet::new(),
        held: BTreeMap::new(),
        watermark: gc_w,
    };
    let mut held = Vec::new();
    let (mut was_v, mut was_m, mut was_w) = (frontier, frontier, gc_w);
    let (mut hole, mut unfinalized) = (false, false);
    for step in steps {
        match step {
            Step::Give => {
                model.last += 1;
                model.live.push((model.last, Live::Ticket));
            }
            Step::Done(at) => {
                if let Some(n) = pick(&model.live, at, Live::Ticket) {
                    let ts = model.live[n].0;
                    let landed = prefix.land(&marks, ts, false, &mut to_wake);
                    prop_assert!(landed.is_ok(), "a small commit's done was Broken");
                    model.done.insert(ts);
                    model.live.swap_remove(n);
                }
            }
            Step::Flip(at) => {
                if let Some(n) = pick(&model.live, at, Live::Ticket) {
                    let ts = model.live[n].0;
                    let landed = prefix.land(&marks, ts, true, &mut to_wake);
                    prop_assert!(landed.is_ok(), "a flip was Broken");
                    model.done.insert(ts);
                    model.large.insert(ts);
                    model.live[n].1 = Live::Flipped;
                }
            }
            Step::Finalize(at) => {
                if let Some(n) = pick(&model.live, at, Live::Flipped) {
                    let ts = model.live[n].0;
                    let finalized = prefix.finalize(&marks, ts);
                    prop_assert!(finalized.is_ok(), "a finalize was Broken");
                    model.large.remove(&ts);
                    model.live.swap_remove(n);
                }
            }
            Step::Snapshot => {
                let s = marks.visible.load();
                let got = registry.register(&marks, s);
                prop_assert!(got.is_ok(), "a snapshot of visible_ts was refused: {got:?}");
                *model.held.entry(s).or_default() += 1;
                held.push(s);
            }
            Step::At(t) => {
                let got = registry.register(&marks, t);
                if model.accepts(t, frontier) {
                    prop_assert!(
                        got.is_ok(),
                        "a ts between W and visible_ts was refused: {got:?}"
                    );
                    *model.held.entry(t).or_default() += 1;
                    held.push(t);
                } else {
                    prop_assert!(
                        matches!(got, Err(TxnError::NoSnapshot { ts, low, high })
                            if (ts, low, high) == (t, model.watermark, model.visible(frontier))),
                        "a ts outside W..=visible_ts: {got:?}"
                    );
                }
            }
            Step::Drop(at) => {
                if !held.is_empty() {
                    let n = at.index(held.len());
                    let ts = held.swap_remove(n);
                    registry.release(ts);
                    if let Some(at) = model.held.get_mut(&ts)
                        && *at > 1
                    {
                        *at -= 1;
                    } else {
                        model.held.remove(&ts);
                    }
                }
            }
            Step::Publish => {
                registry.publish_watermark(&marks);
                let least = model.held.keys().next().map_or(u64::MAX, |t| *t);
                let computed = least
                    .min(model.materialized(frontier))
                    .min(model.visible(frontier));
                model.watermark = model.watermark.max(computed);
            }
        }
        let (v, m, w) = (
            model.visible(frontier),
            model.materialized(frontier),
            model.watermark,
        );
        prop_assert_eq!(
            (marks.visible.load(), marks.materialized.load()),
            (v, m),
            "visible_ts and M after {:?}",
            step
        );
        prop_assert_eq!(registry.watermark, w, "W after {:?}", step);
        prop_assert_eq!(&registry.held, &model.held, "the registry after {:?}", step);
        prop_assert!(w <= m && m <= v, "W {w}, M {m}, visible_ts {v}");
        prop_assert!(
            v >= was_v && m >= was_m && w >= was_w,
            "a frontier fell: visible_ts {was_v} -> {v}, M {was_m} -> {m}, W {was_w} -> {w}"
        );
        (was_v, was_m, was_w) = (v, m, w);
        for t in 0..=frontier + 14 {
            prop_assert_eq!(
                registry.accepts(marks.visible.load(), t),
                model.accepts(t, frontier),
                "snapshot_at({}) after {:?}",
                t,
                step
            );
        }
        hole |= model.done.iter().any(|&t| t > v);
        unfinalized |= model.large.first().is_some_and(|&c| c <= v);
    }
    // The snapshots that were never dropped.
    for at in snapshots {
        if !held.is_empty() {
            let ts = held.swap_remove(at.index(held.len()));
            registry.release(ts);
            if let Some(at) = model.held.get_mut(&ts)
                && *at > 1
            {
                *at -= 1;
            } else {
                model.held.remove(&ts);
            }
            prop_assert_eq!(&registry.held, &model.held);
        }
    }
    if hole {
        HOLES.fetch_add(1, Ordering::SeqCst);
    }
    if unfinalized {
        UNFINALIZED.fetch_add(1, Ordering::SeqCst);
    }
    if gc_w > 0 {
        FLOORED.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

/// The prefix, `M` and the registry against the plain model, in one thread: every run of
/// commits done and flipped in any order, finalized, snapshots taken, let go, `W` published
/// (I-M, C-VISIBLE-PREFIX, I-SNAP-ORDER, I-W-FLOOR's bounds; mutants PREFIX-SKIPS-HOLE,
/// M-IGNORES-LARGE, M-AT-LARGE, LARGE-LATE, W-FLOOR-ZERO, SNAP-NOT-COUNTED). Seeded: 1,000
/// cases. The run must have reached a case with a hole and one with an unfinalized commit below
/// `visible_ts`, and one with `W` starting above 0.
#[test]
fn the_prefix_is_the_plain_one() {
    for c in [&HOLES, &UNFINALIZED, &FLOORED] {
        c.store(0, Ordering::SeqCst);
    }
    let config = ProptestConfig {
        cases: 1_000,
        failure_persistence: None,
        rng_seed: RngSeed::Fixed(0xB1C0_0001),
        ..ProptestConfig::default()
    };
    let mut runner = TestRunner::new(config);
    let cases = (
        prop::collection::vec(step(), 1..80),
        0u64..=6,
        prop::collection::vec(any::<prop::sample::Index>(), 0..6),
    );
    let ran = runner.run(&cases, |(steps, frontier, snapshots)| {
        let gc_w = frontier % 4;
        plain(steps, frontier, gc_w, snapshots)
    });
    if let Err(e) = ran {
        panic!("{e}");
    }
    let (holes, unfinalized, floored) = (
        HOLES.load(Ordering::SeqCst),
        UNFINALIZED.load(Ordering::SeqCst),
        FLOORED.load(Ordering::SeqCst),
    );
    println!(
        "the_prefix_is_the_plain_one: 1,000 cases; a hole stood in {holes}, a flipped commit was below visible_ts unfinalized in {unfinalized}, and W started above 0 in {floored}"
    );
    assert!(holes > 0, "in no case did a hole stand");
    assert!(
        unfinalized > 0,
        "in no case was a flipped commit below visible_ts unfinalized"
    );
    assert!(floored > 0, "in no case did W start above 0");
}
