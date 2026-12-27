//! The tests of the timeline (card B-1c-A). They are in the crate since they read its state.
//!
//! The model is plain sets: it keeps every commit that was given, those done, those flipped, the
//! snapshots by ts, and `W`, and works `visible_ts`, `M` and what a caller-chosen ts is
//! admitted at out of all of them. It shares nothing with the code.
#![allow(clippy::indexing_slicing)]

use std::any::type_name;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_store::buf::{Pool, PoolConfig};
use nucleus_store::poison::{ENGINE_INVARIANT, Sqlstate};
use nucleus_store::sync::{Primitives, StdPrimitives, yield_now};
use nucleus_store_testkit::clock::ModelEnv;
use nucleus_store_testkit::{Bounds, Harness, Shuttle};
use proptest::prelude::*;
use proptest::test_runner::{RngSeed, TestRunner};

use super::{Marks, Snapshot, Ticket, Timeline, Unfinalized};
use crate::TxnError;
use crate::wait::tests::{
    AFTER, EVERY, Fewer, NEVER, PCT, Released, Said, acquire, expect, in_time, ms, run, sessions,
    text, until_ended, waits,
};
use crate::wait::{Cancel, Hook, Owner, Session, Waits};

/// The cases, over one run of [`the_prefix_is_the_plain_one`], in which a hole stood: a commit
/// done above `visible_ts`, behind one that was not.
static HOLES: AtomicUsize = AtomicUsize::new(0);
/// The cases in which a flipped commit was not finalized while `visible_ts` had passed it.
static UNFINALIZED: AtomicUsize = AtomicUsize::new(0);
/// The cases in which `W` started above 0 (mutant W-FLOOR-ZERO needs them).
static FLOORED: AtomicUsize = AtomicUsize::new(0);

/// A timeline at `frontier` for `N` sessions over `places`, with its clock and its pool: the
/// marks as `open` leaves them, the waits and the timeline as the commit path makes them
/// after the open.
#[allow(clippy::type_complexity, reason = "a test's fixture, in one tuple")]
fn timeline<P: Primitives, const N: usize>(
    places: u32,
    frontier: u64,
    gc_w: u64,
) -> (
    Arc<ModelEnv>,
    Arc<Pool<<ModelEnv as Env>::File, P>>,
    Arc<Timeline<ModelEnv, P>>,
    [Session<ModelEnv, P>; N],
) {
    let env = ModelEnv::new();
    let file = Arc::new(env.open("pages", OpenMode::CreateNew).unwrap());
    let pool = Arc::new(
        Pool::new_with(
            file,
            PoolConfig {
                frames: 34,
                page_size: 4096,
                callers: 1,
            },
        )
        .unwrap(),
    );
    let waits: Arc<Waits<ModelEnv, P>> =
        Waits::new(Arc::clone(&env), Arc::clone(&pool), N as u32, places).unwrap();
    let marks: Arc<Marks<P>> = Marks::new();
    let _ = (marks.frontier())(frontier);
    let timeline = Timeline::new(Arc::clone(&waits), marks, gc_w).unwrap();
    (env, pool, timeline, sessions(&waits))
}

/// A pool and its waits, as `wait::tests::waits` makes them, on real threads: the pool is
/// kept, since only it tells the mark and the broadcasts.
#[allow(clippy::type_complexity, reason = "a test's fixture, in one tuple")]
fn own_waits(
    sessions: u32,
    places: u32,
) -> (
    Arc<Pool<<MemEnv as Env>::File, StdPrimitives>>,
    Arc<Waits<MemEnv, StdPrimitives>>,
) {
    on_real_threads(sessions, places)
}

/// What [`own_waits`] makes, on `P`: [`StdPrimitives`], or [`Released`] where a test looks at
/// the releases of the thread.
#[allow(clippy::type_complexity, reason = "a test's fixture, in one tuple")]
fn on_real_threads<P: Primitives>(
    sessions: u32,
    places: u32,
) -> (Arc<Pool<<MemEnv as Env>::File, P>>, Arc<Waits<MemEnv, P>>) {
    let env = Arc::new(MemEnv::new(7));
    let file = Arc::new(env.open("pages", OpenMode::CreateNew).unwrap());
    let pool = Arc::new(
        Pool::new_with(
            file,
            PoolConfig {
                frames: 34,
                page_size: 4096,
                callers: 1,
            },
        )
        .unwrap(),
    );
    let waits = Waits::new(env, Arc::clone(&pool), sessions, places).unwrap();
    (pool, waits)
}

/// C-T0 §3.1 step 1 without a WAL: the section, `next_ts`, and `committed`, which sets the
/// owner and lets the sequencer go.
fn give<E: Env, P: Primitives>(timeline: &Arc<Timeline<E, P>>, owner: &Owner<P>) -> Ticket<E, P> {
    let mut section = timeline.section(()).unwrap();
    let ts = section.next_ts().unwrap();
    let (ticket, ()) = section.committed(owner).unwrap();
    assert_eq!(ticket.ts(), ts);
    ticket
}

/// A commit that has its ts and is not over: what the code holds, and what kind the model
/// says it is.
struct Entry<E: Env, P: Primitives> {
    ts: u64,
    kind: Live,
    hold: Option<Held<E, P>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Live {
    Ticket,
    Flipped,
}

enum Held<E: Env, P: Primitives> {
    Ticket(Ticket<E, P>),
    Flipped(Unfinalized<E, P>),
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
fn pick<E: Env, P: Primitives>(
    live: &[Entry<E, P>],
    at: prop::sample::Index,
    kind: Live,
) -> Option<usize> {
    let mine: Vec<usize> = live
        .iter()
        .enumerate()
        .filter(|(_, e)| e.kind == kind)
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
    let env = MemEnv::new(7);
    let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(env), 1, 1);
    let made = Timeline::new(Arc::clone(&waits), marks, gc_w);
    prop_assert!(made.is_ok(), "the timeline was refused");
    let timeline = made.ok().unwrap();
    let [mut a] = sessions(&waits);
    let owner = Arc::clone(a.owner());
    let mut live: Vec<Entry<MemEnv, StdPrimitives>> = Vec::new();
    let mut model = Plain {
        last: frontier,
        done: BTreeSet::new(),
        large: BTreeSet::new(),
        held: BTreeMap::new(),
        watermark: gc_w,
    };
    let mut held: Vec<Snapshot<MemEnv, StdPrimitives>> = Vec::new();
    let (mut was_v, mut was_m, mut was_w) = (frontier, frontier, gc_w);
    let (mut hole, mut unfinalized) = (false, false);
    for step in steps {
        match step {
            Step::Give => {
                let section = timeline.section(());
                prop_assert!(section.is_ok(), "the section was refused");
                let mut section = section.ok().unwrap();
                // The owner is `Committed` by `committed` alone: neither the section nor the
                // ts changes it (I-VIS).
                let was = owner.commit_ts();
                // The sequencer is held from here to `committed`.
                prop_assert!(
                    matches!(timeline.last.try_lock(), Ok(None)),
                    "the sequencer was not held"
                );
                let ts = section.next_ts().ok();
                prop_assert_eq!(ts, Some(model.last + 1));
                prop_assert_eq!(owner.commit_ts(), was, "next_ts committed the owner");
                let committed = section.committed(&owner);
                prop_assert!(committed.is_ok(), "committed was refused");
                let (ticket, ()) = committed.ok().unwrap();
                prop_assert_eq!(ticket.ts(), model.last + 1);
                prop_assert_eq!(owner.commit_ts(), Some(model.last + 1));
                prop_assert!(
                    timeline.last.try_lock().is_ok_and(|held| held.is_some()),
                    "the sequencer was not let go"
                );
                prop_assert_eq!(*timeline.last.lock().unwrap(), model.last + 1);
                model.last += 1;
                live.push(Entry {
                    ts: model.last,
                    kind: Live::Ticket,
                    hold: Some(Held::Ticket(ticket)),
                });
            }
            Step::Done(at) => {
                if let Some(n) = pick(&live, at, Live::Ticket)
                    && let Some(Held::Ticket(ticket)) = live[n].hold.take()
                {
                    let ts = live[n].ts;
                    let done = ticket.done(&mut a);
                    prop_assert!(done.is_ok(), "a small commit's done was Broken");
                    model.done.insert(ts);
                    live.swap_remove(n);
                }
            }
            Step::Flip(at) => {
                if let Some(n) = pick(&live, at, Live::Ticket)
                    && let Some(Held::Ticket(ticket)) = live[n].hold.take()
                {
                    let ts = live[n].ts;
                    let flipped = ticket.flipped(&mut a);
                    prop_assert!(flipped.is_ok(), "a flip was Broken");
                    model.done.insert(ts);
                    model.large.insert(ts);
                    live[n].kind = Live::Flipped;
                    live[n].hold = Some(Held::Flipped(flipped.ok().unwrap()));
                }
            }
            Step::Finalize(at) => {
                if let Some(n) = pick(&live, at, Live::Flipped)
                    && let Some(Held::Flipped(unfinalized)) = live[n].hold.take()
                {
                    let ts = live[n].ts;
                    let finalized = unfinalized.finalized();
                    prop_assert!(finalized.is_ok(), "a finalize was Broken");
                    model.large.remove(&ts);
                    live.swap_remove(n);
                }
            }
            Step::Snapshot => {
                let got = timeline.snapshot();
                prop_assert!(got.is_ok(), "a snapshot of visible_ts was refused");
                let snap = got.ok().unwrap();
                let s = snap.ts();
                prop_assert_eq!(s, model.visible(frontier));
                *model.held.entry(s).or_default() += 1;
                held.push(snap);
            }
            Step::At(t) => {
                let got = timeline.snapshot_at(t);
                if model.accepts(t, frontier) {
                    prop_assert!(got.is_ok(), "a ts between W and visible_ts was refused");
                    *model.held.entry(t).or_default() += 1;
                    held.push(got.ok().unwrap());
                } else {
                    prop_assert!(
                        matches!(got, Err(TxnError::NoSnapshot { ts, low, high })
                            if (ts, low, high) == (t, model.watermark, model.visible(frontier))),
                        "a ts outside W..=visible_ts: {:?}",
                        got.as_ref().map(|_| ())
                    );
                }
            }
            Step::Drop(at) => {
                if !held.is_empty() {
                    let n = at.index(held.len());
                    let ts = held.swap_remove(n).ts();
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
                let published = timeline.publish_w();
                prop_assert!(published.is_ok());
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
            (timeline.visible_ts(), timeline.materialized()),
            (v, m),
            "visible_ts and M after {:?}",
            step
        );
        let registry = timeline.watermark().ok();
        prop_assert_eq!(registry, Some(w), "W after {:?}", step);
        {
            let registry = timeline.registry.lock().unwrap();
            prop_assert_eq!(&registry.held, &model.held, "the registry after {:?}", step);
            for t in 0..=frontier + 14 {
                prop_assert_eq!(
                    registry.accepts(timeline.visible_ts(), t),
                    model.accepts(t, frontier),
                    "snapshot_at({}) after {:?}",
                    t,
                    step
                );
            }
        }
        prop_assert!(w <= m && m <= v, "W {w}, M {m}, visible_ts {v}");
        prop_assert!(
            v >= was_v && m >= was_m && w >= was_w,
            "a frontier fell: visible_ts {was_v} -> {v}, M {was_m} -> {m}, W {was_w} -> {w}"
        );
        (was_v, was_m, was_w) = (v, m, w);
        hole |= model.done.iter().any(|&t| t > v);
        unfinalized |= model.large.first().is_some_and(|&c| c <= v);
    }
    // The snapshots that were never dropped.
    for at in snapshots {
        if !held.is_empty() {
            let n = at.index(held.len());
            let ts = held.swap_remove(n).ts();
            if let Some(at) = model.held.get_mut(&ts)
                && *at > 1
            {
                *at -= 1;
            } else {
                model.held.remove(&ts);
            }
            let registry = timeline.registry.lock().unwrap();
            prop_assert_eq!(&registry.held, &model.held);
        }
    }
    // What is left over would stop the store when dropped: it is the test's, not a commit's.
    for e in &mut live {
        e.hold = None;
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

/// The prefix, `M` and the registry against the plain model, in one thread, through the
/// timeline's own calls: every run of the sequencer's section, of commits done and flipped in
/// any order, finalized, snapshots taken, let go, `W` published (I-M, C-VISIBLE-PREFIX,
/// I-SNAP-ORDER, I-W-FLOOR's bounds, I-VIS; mutants PREFIX-SKIPS-HOLE, M-IGNORES-LARGE,
/// M-AT-LARGE, W-FLOOR-ZERO, SNAP-NOT-COUNTED). Seeded: 1,000 cases. The run must have reached
/// a case with a hole and one with an unfinalized commit below `visible_ts`, and one with `W`
/// starting above 0.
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

/// What the store does for a commit that has its ts and is lost, `case` by `case`, on real
/// threads: the mark, a broadcast, and a waiter asleep for a holder that lives on woken with
/// the mark's error.
fn lost(case: Case) {
    let (pool, waits) = own_waits(3, 1);
    let marks: Arc<Marks<StdPrimitives>> = Marks::new();
    let _ = (marks.frontier())(5);
    let timeline = Timeline::new(Arc::clone(&waits), marks, 0).unwrap();
    let [mut w, h, mut a] = sessions(&waits);
    let on = Arc::clone(h.owner());
    let waiter = std::thread::spawn(move || (until_ended(&mut w, acquire(None, NEVER), &on), w));
    // Until it sleeps. Were it slower than this, it would see the mark before it sleeps,
    // which a correct build answers in the same way.
    std::thread::sleep(ms(300));
    let stopped = Err(TxnError::Stopped(ENGINE_INVARIANT));
    match case {
        Case::Ticket => drop(give(&timeline, a.owner())),
        Case::Unfinalized => {
            let unfinalized = give(&timeline, a.owner()).flipped(&mut a).unwrap();
            drop(unfinalized);
        }
        Case::NoTs => {
            let committed = timeline.section(()).unwrap().committed(a.owner());
            expect(
                "committed without a ts",
                committed.map(|_| ()),
                stopped.clone(),
            )
            .unwrap();
            // The sequencer was let go: it is free, and not poisoned.
            assert!(timeline.last.try_lock().is_ok_and(|held| held.is_some()));
        }
        Case::Twice => {
            let ticket = give(&timeline, a.owner());
            let ts = ticket.ts();
            ticket.done(&mut a).unwrap();
            let again = Ticket {
                timeline: Some(Arc::clone(&timeline)),
                ts,
            };
            expect("done twice", again.done(&mut a), stopped.clone()).unwrap();
        }
    }
    assert_eq!(pool.poison().class(), Some(ENGINE_INVARIANT));
    assert!(pool.broadcast_count() >= 1, "nothing was broadcast");
    expect(
        "still stopped",
        timeline.snapshot().map(|_| ()),
        stopped.clone(),
    )
    .unwrap();
    let (r, _w) = waiter.join().unwrap();
    assert_eq!(r, stopped, "the waiter");
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Case {
    Ticket,
    Unfinalized,
    NoTs,
    Twice,
}

/// Two commits land at once: whatever the order, both marks end at 2 and none ever falls
/// (card B-1c-A's gate; mutant M-STORED-LATE: a stale `M` stored after the prefix's mutex is
/// let go; `M` falls, and a flip can then stop the store).
fn two_lands<P: Primitives>() -> Said {
    let (_env, _pool, timeline, [mut a, mut b]) = timeline::<P, 2>(2, 0, 0);
    let (first, second) = (give(&timeline, a.owner()), give(&timeline, b.owner()));
    let one = Shuttle::spawn(move || first.done(&mut a).map_err(text));
    let two = Shuttle::spawn(move || second.done(&mut b).map_err(text));
    Shuttle::join(one)??;
    Shuttle::join(two)??;
    let got = (timeline.visible_ts(), timeline.materialized());
    if got != (2, 2) {
        return Err(format!("the marks end at {got:?}"));
    }
    Ok(())
}

/// Two commits that land at once, sampled at PCT, depth 3, 1,000 schedules, a fixed seed.
#[test]
fn t_two_lands() {
    run("t_two_lands", PCT, two_lands::<Shuttle>);
}

/// The every-schedule form of `t_two_lands` (ruled 12-26): `Fewer` with `EVERY`; it passes
/// only if the search ended.
#[test]
#[ignore = "every schedule"]
fn t_two_lands_every_schedule() {
    run("t_two_lands, every schedule", EVERY, two_lands::<Fewer>);
}

/// A commit that has its ts must be made visible, or the store stops: a dropped ticket, a
/// dropped unfinalized commit, a section that ends without a ts, and a commit done twice each
/// stop the store with XX000 and wake a waiter (C-6, C-VISIBLE-PREFIX; mutant TICKET-LOST).
#[test]
fn a_lost_ticket_stops_the_store() {
    in_time("a_lost_ticket_stops_the_store", || {
        for case in [Case::Ticket, Case::Unfinalized, Case::NoTs, Case::Twice] {
            lost(case);
        }
    });
}

/// `outer` as a probe for a lost section: its `Drop` notes, at the moment the section lets it
/// go, whether the store is marked, whether the sequencer is free already, and how many
/// broadcasts the pool has made (S-STORE §9.2 item 4; card B-1c-D).
struct AtOuter {
    pool: Arc<Pool<<MemEnv as Env>::File, Released>>,
    timeline: Arc<Timeline<MemEnv, Released>>,
    seen: Arc<std::sync::Mutex<Vec<(bool, bool, u64)>>>,
}

impl Drop for AtOuter {
    fn drop(&mut self) {
        // The sequencer's guard, if it is free, is held while the note is made: its own
        // release is not one of the thread's before it.
        let sequencer = self.timeline.last.try_lock();
        self.seen.lock().unwrap().push((
            self.pool.poison().class().is_some(),
            matches!(sequencer, Ok(Some(_))),
            self.pool.broadcast_count(),
        ));
    }
}

/// A section that drew a ts and is dropped without `committed` stops the store in the order of
/// a panic (card B-1c-D; S-STORE §9.2 item 4). The mark is made before the sequencer is let
/// go, which [`Released`]'s hook sees at that release itself; `outer` is let go after the
/// sequencer and before the broadcast, with the mark made; one broadcast follows. Mutants
/// SECTION-LOST-SILENT, SECTION-MARK-LATE and SECTION-LOST-NO-BROADCAST.
#[test]
fn a_lost_section_marks_before_it_lets_go() {
    in_time("a_lost_section_marks_before_it_lets_go", || {
        let (pool, waits) = on_real_threads::<Released>(1, 1);
        let marks: Arc<Marks<Released>> = Marks::new();
        let _ = (marks.frontier())(0);
        let timeline = Timeline::new(Arc::clone(&waits), marks, 0).unwrap();
        let releases = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let before = pool.broadcast_count();
        let mut section = timeline
            .section(AtOuter {
                pool: Arc::clone(&pool),
                timeline: Arc::clone(&timeline),
                seen: Arc::clone(&seen),
            })
            .unwrap();
        assert_eq!(section.next_ts().unwrap(), 1);
        // From here on, every release of this thread notes the mark as it was then.
        let looks = Arc::clone(&releases);
        let marked = Arc::clone(&pool);
        AFTER.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |held: &'static str| {
                looks
                    .lock()
                    .unwrap()
                    .push((held, marked.poison().class().is_some()));
            }));
        });
        drop(section);
        let releases = releases.lock().unwrap();
        let sequencer = releases
            .iter()
            .find(|(held, _)| *held == type_name::<u64>());
        assert_eq!(
            sequencer,
            Some(&("u64", true)),
            "the sequencer was let go before the mark: {releases:?}"
        );
        assert_eq!(*seen.lock().unwrap(), vec![(true, true, before)]);
        assert_eq!(
            (pool.poison().class(), pool.broadcast_count()),
            (Some(ENGINE_INVARIANT), before + 1)
        );
    });
}

/// A mark made already stays, with its class, and its maker's broadcast is the one (card
/// B-1c-D): the store is stopped by an I/O error elsewhere while a drawn section is held, and
/// the section is dropped after it. The class is still 58030, the section broadcasts nothing,
/// and the waiter gets that mark's error.
#[test]
fn a_lost_section_after_another_mark_changes_nothing() {
    in_time("a_lost_section_after_another_mark_changes_nothing", || {
        let (pool, waits) = own_waits(2, 1);
        let marks: Arc<Marks<StdPrimitives>> = Marks::new();
        let _ = (marks.frontier())(0);
        let timeline = Timeline::new(Arc::clone(&waits), marks, 0).unwrap();
        let [mut w, a] = sessions(&waits);
        let first = give(&timeline, a.owner());
        let mut section = timeline.section(()).unwrap();
        assert_eq!(section.next_ts().unwrap(), 2);
        let before = pool.broadcast_count();
        let slot = w.slot();
        let for_w = Arc::clone(&timeline);
        let waiter = std::thread::spawn(move || (for_w.wait_visible(&mut w, 1), w));
        // Until it sleeps. Were it slower than this, it would see the mark before it sleeps,
        // which a correct build answers in the same way.
        while waits.slept(slot) == 0 {
            std::thread::sleep(ms(1));
        }
        // The store stops elsewhere, by an I/O error: the mark, and its broadcast once its
        // maker holds nothing more.
        assert!(pool.poison().mark(Sqlstate::IoError));
        drop(section);
        let stopped = Err(TxnError::Stopped(Sqlstate::IoError));
        assert_eq!(
            (pool.poison().class(), pool.broadcast_count()),
            (Some(Sqlstate::IoError), before),
            "the lost section marked or broadcast"
        );
        assert!(matches!(
            timeline.section(()),
            Err(TxnError::Stopped(Sqlstate::IoError))
        ));
        pool.broadcast();
        assert_eq!(waiter.join().unwrap().0, stopped);
        drop(first);
        assert_eq!(pool.broadcast_count(), before + 1);
    });
}

/// The end of the timestamps (card B-1c-A's gate; mutant TS-MAX-GIVEN: the draw gives
/// `u64::MAX` too): the last ts a commit may have, `u64::MAX − 1`, is given, flipped,
/// finalized and waited for; the next draw is refused, and nothing is marked.
#[test]
fn the_last_ts_is_given_and_no_more() {
    let (pool, waits) = own_waits(1, 1);
    let marks: Arc<Marks<StdPrimitives>> = Marks::new();
    let _ = (marks.frontier())(u64::MAX - 2);
    let timeline = Timeline::new(Arc::clone(&waits), marks, 0).unwrap();
    let [mut a] = sessions(&waits);
    let ticket = give(&timeline, a.owner());
    assert_eq!(ticket.ts(), u64::MAX - 1);
    ticket.flipped(&mut a).unwrap().finalized().unwrap();
    assert_eq!(
        (timeline.visible_ts(), timeline.materialized()),
        (u64::MAX - 1, u64::MAX - 1)
    );
    timeline.wait_visible(&mut a, u64::MAX - 1).unwrap();
    assert!(timeline.section(()).unwrap().next_ts().is_err());
    assert_eq!(pool.poison().class(), None);
}

/// A section that ends before it is `committed` draws nothing that the next one sees: no
/// hole (C-7; mutant DRAWN-COUNTS: the draw moves `last`).
#[test]
fn an_early_end_leaves_no_hole() {
    let (_pool, waits) = own_waits(1, 1);
    let marks: Arc<Marks<StdPrimitives>> = Marks::new();
    let timeline = Timeline::new(Arc::clone(&waits), marks, 0).unwrap();
    let [mut a] = sessions(&waits);
    drop(timeline.section(()).unwrap());
    let mut section = timeline.section(()).unwrap();
    assert_eq!(
        (section.next_ts().unwrap(), section.next_ts().unwrap()),
        (1, 1)
    );
    let (ticket, ()) = section.committed(a.owner()).unwrap();
    assert_eq!(ticket.ts(), 1);
    ticket.done(&mut a).unwrap();
}

/// `next_ts` alone moves nothing that the next section can see (card B-1c-A's gate; mutant
/// DRAWN-COUNTS).
#[test]
fn a_draw_is_not_given() {
    let (pool, waits) = own_waits(1, 1);
    let timeline = Timeline::new(Arc::clone(&waits), Marks::new(), 0).unwrap();
    let mut section = timeline.section(()).unwrap();
    assert_eq!(section.next_ts().unwrap(), 1);
    assert_eq!(*section.last, 0);
    // Lost, since it drew: the store stops (card B-1c-D), and nothing more is asked here.
    drop(section);
    assert_eq!(pool.poison().class(), Some(ENGINE_INVARIANT));
}

/// C-T0 §11's `t_snap_order` (I-SNAP-ORDER; mutant SNAP-TWO-STEP): the frontier is 5; one
/// thread takes a snapshot; the other finishes commit 6 and publishes
/// `W := max(W, min(registered, M, visible_ts))` under the registry's mutex. Then `W ≤ S`, and
/// `snapshot_at(S)` is accepted. The atomic counts, in plain `std` (the harness's model
/// threads share one), the schedules in which `W` had risen to 6 before the snapshot was
/// registered: the publisher was through, so nothing was registered when it published.
fn snap_order<P: Primitives>(rose: &Arc<AtomicUsize>) -> Said {
    let (_env, _pool, timeline, [s, mut w]) = timeline::<P, 2>(1, 5, 5);
    let ticket = give(&timeline, s.owner());
    let published = Arc::new(AtomicUsize::new(0));
    let (for_taker_flag, for_publisher_flag) = (Arc::clone(&published), Arc::clone(&published));
    let rose = Arc::clone(rose);
    let for_taker = Arc::clone(&timeline);
    let taker = Shuttle::spawn(move || {
        let late = for_taker_flag.load(Ordering::SeqCst);
        let snap = for_taker.snapshot().map_err(text)?;
        if late == 1 {
            rose.fetch_add(1, Ordering::SeqCst);
        }
        Ok::<_, String>(snap)
    });
    let for_publisher = Arc::clone(&timeline);
    let publisher = Shuttle::spawn(move || {
        ticket.done(&mut w).map_err(text)?;
        for_publisher.publish_w().map_err(text)?;
        for_publisher_flag.store(1, Ordering::SeqCst);
        Ok::<_, String>(())
    });
    Shuttle::join(publisher)?.map_err(text)?;
    let snap = Shuttle::join(taker)??;
    let (s, w) = (snap.ts(), timeline.watermark().map_err(text)?);
    if w > s {
        return Err(format!("W {w} is above the snapshot {s}"));
    }
    let at = timeline.snapshot_at(s);
    expect(
        "snapshot_at(S)",
        at.map(|at| assert_eq!(at.ts(), s)),
        Ok(()),
    )
}

fn snap_order_forms<P: Primitives>(bounds: Bounds, every: bool) {
    let rose = Arc::new(AtomicUsize::new(0));
    let for_run = Arc::clone(&rose);
    run("t_snap_order", bounds, move || snap_order::<P>(&for_run));
    let rose = rose.load(Ordering::SeqCst);
    println!(
        "t_snap_order{}: W had risen to 6 before the snapshot was registered in {rose} schedules",
        if every { ", every schedule" } else { "" }
    );
    assert!(
        rose > 0,
        "in no schedule did W rise before the snapshot was registered"
    );
}

/// C-T0 §11's `t_snap_order`, sampled at PCT, depth 3, 1,000 schedules, a fixed seed.
#[test]
fn t_snap_order() {
    snap_order_forms::<Shuttle>(PCT, false);
}

/// The every-schedule form of `t_snap_order` (ruled 12-26): `Fewer` with `EVERY`; it passes
/// only if the search ended.
#[test]
#[ignore = "every schedule"]
fn t_snap_order_every_schedule() {
    snap_order_forms::<Fewer>(EVERY, true);
}

/// I-M's other half: `M` never falls and never passes `visible_ts`, whoever reads it and
/// whenever (mutant LARGE-LATE: a flip's `large` is written in a second hold, after
/// `publish`, and `M` passes the flip for a moment). The frontier is 5; one thread flips
/// commit 6, finalizes it, and does commit 7, a small one; the other reads `M` and then
/// `visible_ts` six times, yielding between reads, and keeps the most of `M` it saw. `M` goes
/// from 5 to 5 (the flip: visible, not materialized), to 6 (the finalize) and to 7 (the small
/// commit), and never back; and it is never above `visible_ts` to the reader, which is why
/// the writer stores `visible_ts` first. The atomic counts, in plain `std`, the schedules in which the reader read
/// between the flip and the finalize: `visible_ts` 6 and `M` 5.
fn m_during_a_flip<P: Primitives>(between: &Arc<AtomicUsize>) -> Said {
    let (_env, _pool, timeline, [mut a, _r]) = timeline::<P, 2>(2, 5, 5);
    let (ticket, small) = (give(&timeline, a.owner()), give(&timeline, a.owner()));
    let for_reader = Arc::clone(&timeline);
    let seen = Arc::clone(between);
    let reader = Shuttle::spawn(move || {
        let (mut most, mut between) = (5u64, 0u32);
        for _ in 0..6 {
            // `M` first, then `visible_ts`: `M` is written after it and lags it, so a reader that
            // wants both reads the one that lags first, or it may pair an old `visible_ts` with
            // a new `M` (C-2).
            let (m, v) = (for_reader.materialized(), for_reader.visible_ts());
            if m < most {
                return Err(format!("M fell from {most} to {m}"));
            }
            if m > v {
                return Err(format!("M {m} is above visible_ts {v}"));
            }
            most = m;
            if (v, m) == (6, 5) {
                between += 1;
            }
            yield_now::<P>();
        }
        if between > 0 {
            seen.fetch_add(1, Ordering::SeqCst);
        }
        Ok::<_, String>(())
    });
    let unfinalized = ticket.flipped(&mut a).map_err(text)?;
    unfinalized.finalized().map_err(text)?;
    small.done(&mut a).map_err(text)?;
    Shuttle::join(reader)?.map_err(text)?;
    if (timeline.visible_ts(), timeline.materialized()) != (7, 7) {
        return Err(format!(
            "at the end visible_ts is {} and M {}",
            timeline.visible_ts(),
            timeline.materialized()
        ));
    }
    Ok(())
}

fn m_forms<P: Primitives>(bounds: Bounds, every: bool) {
    let between = Arc::new(AtomicUsize::new(0));
    let for_run = Arc::clone(&between);
    run("t_m_during_a_flip", bounds, move || {
        m_during_a_flip::<P>(&for_run)
    });
    let between = between.load(Ordering::SeqCst);
    println!(
        "t_m_during_a_flip{}: the reader read between the flip and the finalize in {between} schedules",
        if every { ", every schedule" } else { "" }
    );
    assert!(
        between > 0,
        "in no schedule did the reader read between the flip and the finalize"
    );
}

/// `M` as another thread reads it through a flip and its finalize (mutant LARGE-LATE),
/// sampled at PCT, depth 3, 1,000 schedules, a fixed seed.
#[test]
fn t_m_during_a_flip() {
    m_forms::<Shuttle>(PCT, false);
}

/// The every-schedule form of `t_m_during_a_flip`: `Fewer` with `EVERY`; it passes only if
/// the search ended.
#[test]
#[ignore = "every schedule"]
fn t_m_during_a_flip_every_schedule() {
    m_forms::<Fewer>(EVERY, true);
}

/// The forms of [`t_ack_waits_for_the_prefix`]: who waits, and for what.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ack {
    /// Two threads: `B` does 2 and waits for 2; `A` does 1 later.
    TwoThreads,
    /// As that, and then `B` waits again, for a commit `A` is yet to make: the flag of the
    /// first wait must not end the second.
    Again,
    /// As that, and `C` waits for 3 in `B`'s parking place: `B`'s signal wakes `C` without a
    /// grant, and `C` must sleep on until 3 is done.
    HigherInOnePlace,
    /// `B` and `C` both wait for 2, in one parking place: one advance wakes them both.
    BothInOnePlace,
}
use Ack::{Again, BothInOnePlace, HigherInOnePlace, TwoThreads};

/// I-ACK's wait and C-VISIBLE-PREFIX (C-T0 §11's `t_ack_after_visible`; I-ACK-PREFIX over
/// visibility): commits 1 and 2 are given, thread `B` does 2 and waits for 2, and thread `A`
/// does 1 later. `B` returns only with `visible_ts ≥ 2`, and always returns (mutants
/// PREFIX-SKIPS-HOLE, WAIT-NO-LOOK, CLEARED-AFTER-LOOK). The atomic counts, in plain `std`
/// (the harness's model threads share one), the schedules in which `B` slept.
fn ack_waits<P: Primitives>(form: Ack, slept: &Arc<AtomicUsize>) -> Said {
    match form {
        TwoThreads | Again => {
            let (_env, _pool, timeline, [mut a, mut b]) = timeline::<P, 2>(2, 0, 0);
            let (first, second) = (give(&timeline, a.owner()), give(&timeline, b.owner()));
            let (for_b, waits, slot) =
                (Arc::clone(&timeline), Arc::clone(&timeline.waits), b.slot());
            let of_b = Shuttle::spawn(move || {
                second.done(&mut b).map_err(text)?;
                let waited = for_b.wait_visible(&mut b, 2);
                Ok::<_, String>((waited, for_b.visible_ts(), b))
            });
            // A does 1 later.
            first.done(&mut a).map_err(text)?;
            let (waited, visible, mut b) = Shuttle::join(of_b)??;
            expect("B's wait", waited, Ok(()))?;
            if visible < 2 {
                return Err(format!("B returned with visible_ts {visible}"));
            }
            if waits.slept(slot) > 0 {
                slept.fetch_add(1, Ordering::SeqCst);
            }
            // A ts that is visible already is no wait at all.
            expect(
                "a ts that is visible already",
                timeline.wait_visible(&mut b, 1),
                Ok(()),
            )?;
            if form == Again {
                // B's second wait, for a commit that is given and not done: it must sleep,
                // whatever its flag was when the first wait ended (a flag left set by the
                // first would keep it awake, turning on the spot). Until it sleeps: no spin
                // without a yield, and this form is sampled only.
                let third = give(&timeline, a.owner());
                let slept_before = waits.slept(slot);
                let for_b = Arc::clone(&timeline);
                let again = Shuttle::spawn(move || {
                    let waited = for_b.wait_visible(&mut b, 3);
                    Ok::<_, String>((waited, for_b.visible_ts()))
                });
                while waits.slept(slot) == slept_before {
                    yield_now::<P>();
                }
                expect("3 is done", third.done(&mut a), Ok(()))?;
                let (waited, visible) = Shuttle::join(again)??;
                expect("B's second wait", waited, Ok(()))?;
                if visible < 3 {
                    return Err(format!(
                        "B came back from its second wait with visible_ts {visible}"
                    ));
                }
            }
        }
        HigherInOnePlace | BothInOnePlace => {
            let (_env, _pool, timeline, [mut a, mut b, mut c]) = timeline::<P, 3>(1, 0, 0);
            let (first, second, third) = (
                give(&timeline, a.owner()),
                give(&timeline, b.owner()),
                give(&timeline, c.owner()),
            );
            let (waits, slot, c_slot) = (Arc::clone(&timeline.waits), b.slot(), c.slot());
            let for_b = Arc::clone(&timeline);
            let of_b = Shuttle::spawn(move || {
                second.done(&mut b).map_err(text)?;
                let waited = for_b.wait_visible(&mut b, 2);
                Ok::<_, String>((waited, for_b.visible_ts(), b))
            });
            // Whether 3 was begun before `C` returned: a waiter that came back without a look
            // may still read a `visible_ts` that rose meanwhile.
            let third_begun = Arc::new(AtomicUsize::new(0));
            let (seen, for_c) = (Arc::clone(&third_begun), Arc::clone(&timeline));
            let for_what = if form == HigherInOnePlace { 3 } else { 2 };
            let of_c = Shuttle::spawn(move || {
                let waited = for_c.wait_visible(&mut c, for_what);
                Ok::<_, String>((waited, seen.load(Ordering::SeqCst), for_c.visible_ts(), c))
            });
            if form == HigherInOnePlace {
                // Until C sleeps, so that `B`'s signal finds it asleep in every schedule: the
                // case is the wake without a grant. It yields, and this form is sampled only.
                while waits.slept(c_slot) == 0 {
                    yield_now::<P>();
                }
            }
            // A does 1: `B`'s signal wakes `C` too, as both sleep in one place.
            first.done(&mut a).map_err(text)?;
            if form == HigherInOnePlace {
                // C is still asleep or back asleep: it can only return once 3 is done.
                third_begun.store(1, Ordering::SeqCst);
                third.done(&mut a).map_err(text)?;
            }
            let (waited, visible, _b) = Shuttle::join(of_b)??;
            expect("B's wait", waited, Ok(()))?;
            if visible < 2 {
                return Err(format!("B returned with visible_ts {visible}"));
            }
            let (waited, begun, visible, _c) = Shuttle::join(of_c)??;
            expect("C's wait", waited, Ok(()))?;
            if form == HigherInOnePlace && begun == 0 {
                return Err("C returned before 3 was done".into());
            }
            if visible < for_what {
                return Err(format!("C returned with visible_ts {visible}"));
            }
            if waits.slept(slot) > 0 {
                slept.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    Ok(())
}

fn ack_waits_forms<P: Primitives>(bounds: Bounds, every: bool) {
    // Every form must have reached its case: B slept in some schedule of each.
    for form in [TwoThreads, Again, HigherInOnePlace, BothInOnePlace] {
        let slept = Arc::new(AtomicUsize::new(0));
        let for_run = Arc::clone(&slept);
        run(
            &format!("t_ack_waits_for_the_prefix, {form:?}"),
            bounds,
            move || ack_waits::<P>(form, &for_run),
        );
        let slept = slept.load(Ordering::SeqCst);
        println!(
            "t_ack_waits_for_the_prefix, {form:?}{}: B slept in {slept} schedules",
            if every { ", every schedule" } else { "" }
        );
        assert!(slept > 0, "{form:?}: in no schedule did B sleep");
    }
}

/// C-T0 §11's `t_ack_after_visible` over the prefix: `B`'s wait for its own commit returns
/// only once the prefix reached it (I-ACK; I-ACK-PREFIX over visibility). Four forms at PCT,
/// depth 3, 1,000 schedules, a fixed seed: `TwoThreads`, `Again`, `HigherInOnePlace` and
/// `BothInOnePlace`, each of which must have reached its case.
#[test]
fn t_ack_waits_for_the_prefix() {
    ack_waits_forms::<Shuttle>(PCT, false);
}

/// The every-schedule form of `t_ack_waits_for_the_prefix` (ruled 12-26): the two threads
/// alone, on `Fewer` with `EVERY`. It leaves out the third session of the other two forms,
/// whose search does not end in the cap: a waiter woken without a grant in one place, and two
/// waiters for one ts. Both are sampled by the suite's form.
#[test]
#[ignore = "every schedule"]
fn t_ack_waits_for_the_prefix_every_schedule() {
    let slept = Arc::new(AtomicUsize::new(0));
    let for_run = Arc::clone(&slept);
    run("t_ack_waits_for_the_prefix, TwoThreads", EVERY, move || {
        ack_waits::<Fewer>(TwoThreads, &for_run)
    });
    let slept = slept.load(Ordering::SeqCst);
    println!(
        "t_ack_waits_for_the_prefix, TwoThreads, every schedule: B slept in {slept} schedules"
    );
    assert!(slept > 0, "in no schedule did B sleep");
}

/// A signal that was meant for an earlier wait of another kind reaches a commit's wait (card
/// B-1c-A's gate; mutant CLEAR-ONCE: the woken flag is cleared before the loop and not in each
/// turn, so a signal of an earlier lock wait that comes late makes the commit turn on the
/// spot until it is visible, which the step budget refuses). `B` sleeps for 1; the test sets
/// its flag without a grant, and `B` sleeps again; then `A` does 1, and `B` returns with
/// `visible_ts` 1.
fn stale_signal<P: Primitives>() -> Said {
    let (_env, _pool, timeline, [mut a, mut b]) = timeline::<P, 2>(2, 0, 0);
    let first = give(&timeline, a.owner());
    let (waits, slot) = (Arc::clone(&timeline.waits), b.slot());
    let for_b = Arc::clone(&timeline);
    let of_b = Shuttle::spawn(move || (for_b.wait_visible(&mut b, 1), for_b.visible_ts(), b));
    while waits.slept(slot) == 0 {
        yield_now::<P>();
    }
    waits.set_woken(slot, true).map_err(text)?;
    while waits.slept(slot) == 1 {
        yield_now::<P>();
    }
    first.done(&mut a).map_err(text)?;
    let (got, v, _b) = Shuttle::join(of_b)?;
    expect("B", got, Ok(()))?;
    if v != 1 {
        return Err(format!("B came back at {v}"));
    }
    Ok(())
}

/// A stale signal in a commit's wait, sampled at PCT, depth 3, 1,000 schedules, a fixed seed.
#[test]
fn t_stale_wake() {
    run("t_stale_wake", PCT, stale_signal::<Shuttle>);
}

/// I-ACK's wait looks at the mark before it looks at `visible_ts` (card B-1c-A's gate; mutant
/// WAIT-NO-POISON-LOOK): in a stopped store, `wait_visible` for a ts that is visible already
/// answers the mark's error, not `Ok`.
#[test]
fn t_wait_visible_poison_look() {
    let (pool, waits) = own_waits(1, 1);
    let marks: Arc<Marks<StdPrimitives>> = Marks::new();
    let _ = (marks.frontier())(0);
    let timeline = Timeline::new(Arc::clone(&waits), marks, 0).unwrap();
    let [mut a] = sessions(&waits);
    give(&timeline, a.owner()).done(&mut a).unwrap();
    // 1 is visible: no wait at all.
    timeline.wait_visible(&mut a, 1).unwrap();
    // The store stops elsewhere: the mark, then its broadcast.
    pool.poison().mark(ENGINE_INVARIANT);
    pool.broadcast();
    expect(
        "wait_visible(1) in a stopped store",
        timeline.wait_visible(&mut a, 1),
        Err(TxnError::Stopped(ENGINE_INVARIANT)),
    )
    .unwrap();
}

/// I-ACK: a commit that has its ts never aborts (C-T0 §3.1 "No abort, no skipping"; card
/// B-1c-A, C-5; mutant CANCEL-ENDS-COMMIT). `B`'s cancel flag is set before it waits, and
/// the canceller signals it again while it waits (a notify that sets no woken flag): `B`
/// returns `Ok` once 1 is done, and `check_cancelled` still says so after. The atomic counts,
/// in plain `std`, the schedules in which `B` slept before `A`'s commit was done.
fn cancel_does_not_end_a_commit<P: Primitives>(slept: &Arc<AtomicUsize>) -> Said {
    let (_env, _pool, timeline, [mut a, mut b]) = timeline::<P, 2>(1, 0, 0);
    let (first, second) = (give(&timeline, a.owner()), give(&timeline, b.owner()));
    let canceller = b.canceller();
    // Before: the flag is set.
    canceller.cancel(Cancel::Request).map_err(text)?;
    let (for_b, waits, slot) = (Arc::clone(&timeline), Arc::clone(&timeline.waits), b.slot());
    let of_b = Shuttle::spawn(move || {
        second.done(&mut b).map_err(text)?;
        let waited = for_b.wait_visible(&mut b, 2);
        Ok::<_, String>((waited, b))
    });
    // While: a cancel again, which notifies the place and leaves the cause as it was.
    canceller.cancel(Cancel::StatementTimeout).map_err(text)?;
    first.done(&mut a).map_err(text)?;
    let (waited, b) = Shuttle::join(of_b)??;
    expect("B's wait", waited, Ok(()))?;
    expect(
        "B's cancel flag",
        b.check_cancelled(),
        Err(TxnError::Canceled(Cancel::Request)),
    )?;
    if waits.slept(slot) > 0 {
        slept.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

/// A cancel does not end a commit's wait for its visibility (mutant CANCEL-ENDS-COMMIT).
#[test]
fn a_cancel_does_not_end_a_commit() {
    let slept = Arc::new(AtomicUsize::new(0));
    let for_run = Arc::clone(&slept);
    run("a_cancel_does_not_end_a_commit", PCT, move || {
        cancel_does_not_end_a_commit::<Shuttle>(&for_run)
    });
    let slept = slept.load(Ordering::SeqCst);
    println!("a_cancel_does_not_end_a_commit: B slept in {slept} of 1,000 schedules");
    assert!(slept > 0, "in no schedule did B sleep");
}

/// One waiter asleep and one beginning, while the test marks and broadcasts: both get the
/// mark's error (S-STORE §9.2 items 3 and 4; mutant POISON-LOST-WAKEUP).
fn commit_wait_poison<P: Primitives>() -> Said {
    let (env, pool, timeline, [a, mut b, mut c]) = timeline::<P, 3>(1, 0, 0);
    let (first, second, third) = (
        give(&timeline, a.owner()),
        give(&timeline, b.owner()),
        give(&timeline, c.owner()),
    );
    // 2 and 3 are done above a hole at 1: nobody's ts is visible.
    second.done(&mut b).map_err(text)?;
    third.done(&mut c).map_err(text)?;
    let (for_b, slot, waits) = (Arc::clone(&timeline), b.slot(), Arc::clone(&timeline.waits));
    let parked = Shuttle::spawn(move || (for_b.wait_visible(&mut b, 2), b));
    // Until it sleeps: no spin without a yield, and only under PCT.
    while waits.slept(slot) == 0 {
        yield_now::<P>();
    }
    let for_c = Arc::clone(&timeline);
    let beginning = Shuttle::spawn(move || (for_c.wait_visible(&mut c, 3), c));
    let _ = first;
    let _ = env;
    pool.poison().mark(ENGINE_INVARIANT);
    pool.broadcast();
    let stopped = Err(TxnError::Stopped(ENGINE_INVARIANT));
    expect("the parked one", Shuttle::join(parked)?.0, stopped.clone())?;
    expect("the beginning one", Shuttle::join(beginning)?.0, stopped)
}

/// C-T0 §6.3's `t_wait_poison` for the wait on `visible_ts`, and `t_poison_wakeup_race`
/// (POISON-LOST-WAKEUP): under PCT, one waiter asleep and one beginning while the test marks
/// and broadcasts, both get XX000; on real threads within a time limit, a panic while the
/// prefix mutex is held gives the waiter XX000.
#[test]
fn t_commit_wait_poison() {
    run("t_commit_wait_poison", PCT, || {
        commit_wait_poison::<Shuttle>()
    });
    in_time("t_commit_wait_poison, a panic under the prefix", || {
        let (pool, waits) = own_waits(2, 1);
        let marks: Arc<Marks<StdPrimitives>> = Marks::new();
        let _ = (marks.frontier())(0);
        let timeline = Timeline::new(Arc::clone(&waits), marks, 0).unwrap();
        let [a, mut b] = sessions(&waits);
        let (first, second) = (give(&timeline, a.owner()), give(&timeline, b.owner()));
        second.done(&mut b).unwrap();
        let for_b = Arc::clone(&timeline);
        let waiter = std::thread::spawn(move || (for_b.wait_visible(&mut b, 2), b));
        // Until it sleeps. Were it slower than this, it would see the mark before it sleeps,
        // which a correct build answers in the same way.
        std::thread::sleep(ms(300));
        let dies = Arc::clone(&timeline);
        let died = std::thread::spawn(move || {
            let _held = dies.waits.hold(&dies.prefix).unwrap();
            panic!("the test's own, under the prefix mutex");
        });
        assert!(died.join().is_err());
        assert_eq!(pool.poison().class(), Some(ENGINE_INVARIANT));
        // The broadcast is the panicking thread's, and nobody makes a second one.
        assert_eq!(
            (waiter.join().unwrap().0, pool.broadcast_count()),
            (Err(TxnError::Stopped(ENGINE_INVARIANT)), 1)
        );
        // Nothing more is done: the first commit's ticket would stop the store again, which
        // is no longer anyone's to judge.
        drop(first);
    });
}

/// A panic between the prefix's release and the signals of those it woke marks the store and
/// broadcasts after it, as a panic under the prefix does through `Held` (S-STORE §9.2 item 4;
/// card B-1c-A's gate, mutant LAND-PAIR-OUT: the two guards of `land` are taken out). No code
/// there panics today, so a hook panics for it. The waiter asleep for the commit comes back
/// with XX000, and one broadcast follows.
#[test]
fn land_panics_before_its_signal() {
    in_time("land_panics_before_its_signal", || {
        let (pool, waits) = own_waits(2, 1);
        let marks: Arc<Marks<StdPrimitives>> = Marks::new();
        let _ = (marks.frontier())(0);
        let timeline = Timeline::new(Arc::clone(&waits), marks, 0).unwrap();
        let [mut a, mut w] = sessions(&waits);
        let ticket = give(&timeline, a.owner());
        let before = pool.broadcast_count();
        let slot = w.slot();
        let for_w = Arc::clone(&timeline);
        let waiter = std::thread::spawn(move || (for_w.wait_visible(&mut w, 1), w));
        // Until it sleeps.
        while waits.slept(slot) == 0 {
            std::thread::sleep(ms(1));
        }
        waits.set_hook(
            Hook::BeforeSignal,
            Box::new(|| panic!("the test's own, between the land and its signals")),
        );
        let died = std::thread::spawn(move || ticket.done(&mut a));
        assert!(died.join().is_err());
        assert_eq!(pool.poison().class(), Some(ENGINE_INVARIANT));
        assert_eq!(pool.broadcast_count(), before + 1);
        expect(
            "the waiter",
            waiter.join().unwrap().0,
            Err(TxnError::Stopped(ENGINE_INVARIANT)),
        )
        .unwrap();
    });
}
