//! Card A-3c-C-E's tests of the map phase's take from a frame and of its
//! re-check's look at the page table, under A-4c0's interleaving harness
//! (Work 5; follow-up A-3c-C-C-F3, as verdict A-3c-C-D (7b2b0c24) §9 and §12
//! narrowed it; S-STORE §13 step 2, the map phase's M4 (ii) take "under its
//! latch" and the re-check's order; §15 "The interleaving harness"):
//! `map_take_under_latch` and `map_recheck_sees_frame`, each closing with
//! S2's image check of the checkpoint the scenario ran.
//!
//! The A-3c-C-C gate's sweep (`~/.cache/nv3-review/gate-A-3c-C-C/tools/spec_sweep.py`,
//! its table `sweep-table.md`) named six contention-only orders that no
//! `ck_step2` test placed: SS06, SS07, SS11, SS17, SE01 and SG02. This file
//! gives three of them a harness variant whose kill a pause forces, in every
//! execution: SS06 and SS07 (`map_take_under_latch`) and SS11
//! (`map_recheck_sees_frame`). The other three, SS17, SE01 and SG02, have no
//! such variant on this code: no hook lies where a pause must hold a thread
//! between the two steps each swaps, and only scheduling could place them,
//! which the card's Limit 4 forbids. Each needs a test hook under `src/` that
//! this card does not add (card A-3c-C-E, Notes "F3's remainder").
//!
//! Every test is a scenario generic over `H: Harness`, run through `check`
//! under `Explore::Pct { seed, depth: 3, executions: 1000 }` (the harness's
//! floor, `FLOOR_EXECUTIONS`) with a step budget of 100,000 ([`MAX_STEPS`]),
//! the seed its own. The body builds its fixture inside each execution, on
//! the model checker's backend, so the harness runs the pool's own code. A
//! pass needs every execution to pass and end within the budget; a `Failure`
//! of any class fails the test, `Deadlock` and `StepLimit` included.
//!
//! | Test | Seed | Step budget | Sweep edits judged here |
//! |---|---|---|---|
//! | `map_take_under_latch` | `0xA3CE_0011` | 100,000 | SS06, SS07 |
//! | `map_recheck_sees_frame` | `0xA3CE_0012` | 100,000 | SS11 |
//!
//! Each scenario is a controller: it records what each thread reports, lets
//! every thread end, and only then judges. A report is an event of A-3c's
//! `ModelPauser`: a hook's `Arrived` or `Seen`, or `Done(name)`. While a
//! thread is paused the controller calls the pool only in ways that cannot
//! wait on what that thread holds. When an event other than the expected one
//! comes, it is recorded, every pause is released and every thread joined,
//! and the test fails on it; no controller waits for a second expected event
//! after an unexpected one. Every wait is on an event a hook or a thread
//! sends; every bound is a count.

use nucleus_store_testkit as harness;
mod wb_support;

use std::sync::Arc;

use harness::{Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::buf::{FrameId, Hold, HookPoint, ImageKey, ImageMapRoot, PageKey, Pool};
use wb_support::ckpt::{
    EpochOracle, check_image, ckpt_fixture, first_touch, fixture_oracle, s1_checkpoint,
};
use wb_support::file::WbFile;
use wb_support::model::{Event, ModelPauser};
use wb_support::{min_f, pin, said};

use HookPoint::{DrawCandidate, LatchQueued, MapRecheckLooked, MapSourceSlot, Unpinned};

/// The key with no page: what a draw's hook fires with.
const NO_KEY: PageKey = PageKey::Lpid(0);

/// The step budget of every test (card A-3c-C-E, Limit 5 and its Notes "The
/// step budget"): at least four times what either form needs on a correct
/// build. S-STORE §15 "The step budget": a count, never a clock.
const MAX_STEPS: usize = 100_000;

/// The depth of every test's PCT exploration: the harness's floor.
const DEPTH: usize = 3;

/// The executions of every test's exploration: the harness's floor.
const EXECUTIONS: usize = 1000;

// The two counts above are the harness's floor, as its card states them.
const _: () = assert!(DEPTH == FLOOR_PCT_DEPTH && EXECUTIONS == FLOOR_EXECUTIONS);

/// The LPIDs every fixture of this file makes (`ckpt_fixture`'s `lpids`).
const LPIDS: u64 = 31;

/// The level of the image root every fixture's map has (`ckpt_fixture`'s
/// doc: "With `lpids` 31 the map is MapLeafs 0..7 under a root at level 2").
const ROOT_LEVEL: u8 = 2;

/// The key of a MapLeaf.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// A pool on the backend `H` behind an `Arc`, as every thread of a scenario
/// shares it.
type Shared<H> = Arc<Pool<WbFile, H>>;

/// The bounds of every test: PCT depth 3, 1,000 executions, the seed its own.
fn bounds(seed: u64) -> Bounds {
    Bounds {
        explore: Explore::Pct {
            seed,
            depth: DEPTH,
            executions: EXECUTIONS,
        },
        max_steps: MAX_STEPS,
    }
}

/// Sends `Done(name)` when dropped: at the end of a thread's closure, and on
/// its way out of a panic.
struct DoneOnDrop<H: Harness> {
    pz: Arc<ModelPauser<H>>,
    name: &'static str,
}

impl<H: Harness> Drop for DoneOnDrop<H> {
    fn drop(&mut self) {
        self.pz.done(self.name);
    }
}

/// Spawn a thread named `name` whose answer is `body()`'s, with `Done(name)`
/// sent when its closure ends.
fn spawn_as<H: Harness, T: Send + 'static, F>(
    pz: &Arc<ModelPauser<H>>,
    name: &'static str,
    body: F,
) -> <H as Harness>::Handle<Result<T, StoreError>>
where
    F: FnOnce() -> Result<T, StoreError> + Send + 'static,
{
    let pz = Arc::clone(pz);
    H::spawn(move || {
        let _done = DoneOnDrop { pz, name };
        body()
    })
}

/// Whether `e` is `Arrived(point, key, _)`.
fn arrived(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Arrived(p, k, _) if *p == point && *k == key)
}

/// Whether `e` is `Arrived(point, key, frame)`.
fn arrived_at(e: &Event, point: HookPoint, key: PageKey, frame: FrameId) -> bool {
    matches!(e, Event::Arrived(p, k, f) if *p == point && *k == key && *f == frame)
}

/// Whether `e` is `Seen(point, key, _)`.
fn seen(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Seen(p, k, _) if *p == point && *k == key)
}

/// Whether `e` is `Done(name)`.
fn ended(e: &Event, name: &str) -> bool {
    matches!(e, Event::Done(n) if *n == name)
}

/// The controller's next event, or `None` once a problem is recorded: a wait
/// that fails is recorded too, so that the controller still releases every
/// pause and joins every thread before the test fails.
fn next<H: Harness>(pz: &Arc<ModelPauser<H>>, problem: &mut Option<String>) -> Option<Event> {
    if problem.is_some() {
        return None;
    }
    match pz.next_event() {
        Ok(ev) => Some(ev),
        Err(e) => {
            *problem = Some(format!("the controller's wait failed: {e}"));
            None
        }
    }
}

/// Join a thread the controller may not have started, and flatten its answer:
/// a panic of its own, or a harness failure to join it, is an error of the
/// test; otherwise what the call answered.
fn joined<H: Harness, T: Send + 'static>(
    handle: Option<<H as Harness>::Handle<Result<T, StoreError>>>,
    what: &str,
) -> Result<Result<T, StoreError>, String> {
    let handle = handle.ok_or_else(|| format!("{what} was not started"))?;
    H::join(handle).map_err(|e| format!("{what}'s thread ended in a panic: {e}"))
}

/// A joined call's answer must be `Ok`: a test's own refusal otherwise.
fn was_ok<T>(what: &str, r: Result<T, StoreError>) -> Result<T, String> {
    r.map_err(|e| format!("{what} answered {e:?}"))
}

/// The store is unmarked, and the checkpoint's image `k` reads back through
/// S2 as the oracle has it: S1's checkpoint and S2's check on the backend
/// `H` ([`check_image`]).
fn image_as_oracle<H: Harness>(
    file: &WbFile,
    pool: &Shared<H>,
    oracle: &EpochOracle,
    root: ImageMapRoot,
) -> Result<(), String> {
    let class = pool.poison().class();
    if class.is_some() {
        return Err(format!(
            "the store is marked {class:?}, where no failure was made"
        ));
    }
    check_image(file, root, oracle, 1, pool, ROOT_LEVEL)
}

// ---------------------------------------------------------- map_take_under_latch

/// What `map_take_under_latch`'s controller recorded before it judged.
struct Take {
    /// C's first event.
    first: Option<Event>,
    /// W's first event after C's arrival.
    after: Option<Event>,
    /// The reserve's index for MapLeaf 1's copy once W had ended.
    found: Result<Option<u32>, String>,
    /// W's and C's calls.
    r_w: Result<Result<(), StoreError>, String>,
    r_c: Result<Result<ImageMapRoot, StoreError>, String>,
}

/// The scenario of [`map_take_under_latch`] (card A-3c-C-E, Work 5; S-STORE
/// §13 step 2: "It takes a MapLeaf's content from its frame under the frame's
/// latch ... So once the map phase has taken a MapLeaf's content, no writer
/// copies the MapLeaf ... each deciding under the latch of the MapLeaf's
/// frame"; `step2.rs`'s M4 (ii): "The take from a frame is made under its
/// latch"): MapLeaf 1 resident, dirty at content epoch 1, no copy. C's
/// checkpoint is paused at `Unpinned(MapLeaf(1))`: its M4 (ii) has read
/// MapLeaf 1 from its frame under its latch and dropped latch and pin, and
/// holds nothing. W's first touch of MapLeaf 1 then finds it taken and makes
/// no copy: the record is `None`. Sweep edits SS06 (the take dropped) and
/// SS07 (the take after the latch is released) each make W copy MapLeaf 1,
/// since it is not yet taken when W touches it, so the record is `Some(0)` in
/// every execution.
fn map_take<H: Harness>() -> Result<(), String> {
    const LEAVES: [u64; 1] = [1];
    // `F` is 46, so `N` is 41 and `R` 5. A refusal and never a panic, since
    // this runs inside a model execution (S-STORE §15 SF-B9; verdict
    // A-3c-C-E, NIT-3).
    if min_f(3) != 46 {
        return Err(format!("F_min(3) is {}, not 46", min_f(3)));
    }
    let (file, pool) = ckpt_fixture::<H>(LPIDS, &[], &LEAVES, false)?;
    let pool: Shared<H> = Arc::new(pool);
    let oracle = fixture_oracle(LPIDS, &[], &LEAVES)?;
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(Unpinned, mapleaf(1)).map_err(said)?;
    let mut problem = None;
    // C: the checkpoint; its map phase reads MapLeaf 1 from its frame.
    let c = spawn_as(&pz, "C", {
        let pool = Arc::clone(&pool);
        move || s1_checkpoint(&pool)
    });
    let mut first = None;
    if let Some(ev) = next(&pz, &mut problem) {
        first = Some(ev);
        if !arrived(&ev, Unpinned, mapleaf(1)) {
            problem = Some("C's first event was not the one expected".to_string());
        }
    }
    let mut after = None;
    let mut w = None;
    let mut found = Ok(None);
    if problem.is_none() {
        // W holds nothing of C's: its first touch finds MapLeaf 1 taken.
        w = Some(spawn_as(&pz, "W", {
            let pool = Arc::clone(&pool);
            move || first_touch(&pool, mapleaf(1), 0)
        }));
        if let Some(ev) = next(&pz, &mut problem) {
            after = Some(ev);
            if !ended(&ev, "W") {
                problem = Some("W's first event was not the one expected".to_string());
            }
        }
        if problem.is_none() {
            // The record: the reserve's index for MapLeaf 1's copy, read
            // while C is paused and holds nothing.
            found = pool.reserve_find(ImageKey::map(0, 1)).map_err(said);
        }
    }
    // Release everything, join, and only then judge.
    pz.release_all().map_err(said)?;
    let got = Take {
        first,
        after,
        found,
        r_w: joined::<H, _>(w, "W"),
        r_c: joined::<H, _>(Some(c), "C"),
    };
    // C arrived at its pin's end on MapLeaf 1, then W ended.
    if !matches!(&got.first, Some(ev) if arrived(ev, Unpinned, mapleaf(1))) {
        return Err(format!(
            "the controller saw {:?}, not Arrived(Unpinned, MapLeaf(1), _)",
            got.first
        ));
    }
    if got.after != Some(Event::Done("W")) {
        return Err(format!("the controller saw {:?}", got.after));
    }
    if let Some(problem) = problem {
        return Err(problem);
    }
    was_ok("W's first touch", got.r_w?)?;
    let root = was_ok("C's checkpoint", got.r_c?)?;
    // The map phase had taken MapLeaf 1's content, so `needs_epoch_copy`
    // answered `false` and W made no copy.
    let found = got.found?;
    if found.is_some() {
        return Err(format!(
            "the reserve holds a copy of MapLeaf 1 at index {found:?}, where W made none"
        ));
    }
    image_as_oracle(&file, &pool, &oracle, root)
}

/// `map_take_under_latch` (card A-3c-C-E, Work 5; A-3c-C-C-F3): the map
/// phase's take from a frame is made under the frame's latch. Sweep edits
/// SS06 and SS07 fail it in every execution: W copies MapLeaf 1 and the
/// record is `Some(0)`.
#[test]
fn map_take_under_latch() {
    let report = check(bounds(0xA3CE_0011), map_take::<Shuttle>)
        .map_err(|f| format!("map_take_under_latch: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

// -------------------------------------------------------- map_recheck_sees_frame

/// What `map_recheck_sees_frame`'s controller recorded before it judged.
struct Recheck {
    /// C's first event.
    first: Option<Event>,
    /// W's first event after C's arrival.
    w_at: Option<Event>,
    /// The event that ended the deciding wait.
    decided: Option<Event>,
    /// W's and C's calls.
    r_w: Result<Result<(), StoreError>, String>,
    r_c: Result<Result<ImageMapRoot, StoreError>, String>,
}

/// The scenario of [`map_recheck_sees_frame`] (card A-3c-C-E, Work 5;
/// S-STORE §13 step 2: "it takes the content only once it has re-checked,
/// under that latch and in this order, that this still holds": the re-check
/// of a slot base looks for a frame first, `step2.rs`'s re-check): every
/// MapLeaf evicted at epoch 1, its current home its base, no copy, a free
/// reserve. C's checkpoint is paused at `MapSourceSlot(MapLeaf(1))`, having
/// chosen MapLeaf 1's current home with no frame seen, holding nothing. W
/// then loads MapLeaf 1, latches it, and pauses at a draw from the reserve,
/// holding MapLeaf 1's exclusive latch, before it mutates it: the draw is only
/// the point at which the harness can hold W, since a clean MapLeaf is not
/// copied (card A-7b-F1). Released, C's re-check sees the frame, and C's (ii) queues
/// on the latch W holds. Sweep edit SS11 (that look dropped) makes the
/// re-check pass the frame, find no copy and fire `MapRecheckLooked`, the
/// deciding event, in every execution.
fn map_recheck<H: Harness>() -> Result<(), String> {
    // As `map_take`: a refusal and never a panic inside a model execution.
    if min_f(3) != 46 {
        return Err(format!("F_min(3) is {}, not 46", min_f(3)));
    }
    let (file, pool) = ckpt_fixture::<H>(LPIDS, &[], &[], false)?;
    let pool: Shared<H> = Arc::new(pool);
    let oracle = fixture_oracle(LPIDS, &[], &[])?;
    let f_n = FrameId(pool.reserve_frames().start);
    if f_n.0 != 41 || pool.reserve_frames().len() != 5 {
        return Err(format!(
            "the reserve is {:?}, not 41..46 at F 46 and R 5",
            pool.reserve_frames()
        ));
    }
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(MapSourceSlot, mapleaf(1)).map_err(said)?;
    pz.pause_at(DrawCandidate, NO_KEY).map_err(said)?;
    let mut problem = None;
    // C: the checkpoint; its map phase chose MapLeaf 1's current home.
    let c = spawn_as(&pz, "C", {
        let pool = Arc::clone(&pool);
        move || s1_checkpoint(&pool)
    });
    let mut first = None;
    if let Some(ev) = next(&pz, &mut problem) {
        first = Some(ev);
        if !arrived(&ev, MapSourceSlot, mapleaf(1)) {
            problem = Some("C's first event was not the one expected".to_string());
        }
    }
    let mut w_at = None;
    let mut w = None;
    let mut decided = None;
    if problem.is_none() {
        // W: loads MapLeaf 1, latches it, and draws a frame that it gives
        // back, before it mutates the MapLeaf.
        w = Some(spawn_as(&pz, "W", {
            let pool = Arc::clone(&pool);
            move || -> Result<(), StoreError> {
                let p = pin(&pool, mapleaf(1), &Hold::nothing())?;
                let mut g = p.latch_exclusive()?;
                drop(pool.reserve_acquire()?);
                g.mark_dirty(pool.epoch()?)
            }
        }));
        if let Some(ev) = next(&pz, &mut problem) {
            w_at = Some(ev);
            if !arrived_at(&ev, DrawCandidate, NO_KEY, f_n) {
                problem = Some("W's first event was not the one expected".to_string());
            }
        }
    }
    if problem.is_none() {
        if let Err(e) = pz.report(MapRecheckLooked, mapleaf(1)) {
            problem = Some(format!("the controller's pauser failed: {e}"));
        }
        if let Err(e) = pz.report(LatchQueued, mapleaf(1)) {
            problem = Some(format!("the controller's pauser failed: {e}"));
        }
    }
    if problem.is_none()
        && let Err(e) = pz.release(MapSourceSlot, mapleaf(1))
    {
        problem = Some(format!("the controller's pauser failed: {e}"));
    }
    if problem.is_none() {
        // The deciding wait: the first of C's two reports and C's end. Every
        // other event is an unexpected one, so one read decides.
        if let Some(ev) = next(&pz, &mut problem) {
            match ev {
                ev if seen(&ev, MapRecheckLooked, mapleaf(1))
                    || seen(&ev, LatchQueued, mapleaf(1))
                    || ended(&ev, "C") =>
                {
                    decided = Some(ev);
                }
                ev => problem = Some(format!("before the deciding event came {ev:?}")),
            }
        }
        if problem.is_none() && decided.is_none() {
            problem = Some("the controller's wait ended without an event".to_string());
        }
    }
    // Release W; join.
    pz.release_all().map_err(said)?;
    let got = Recheck {
        first,
        w_at,
        decided,
        r_w: joined::<H, _>(w, "W"),
        r_c: joined::<H, _>(Some(c), "C"),
    };
    // C arrived at its slot source for MapLeaf 1; W at its draw in frame N.
    if !matches!(&got.first, Some(ev) if arrived(ev, MapSourceSlot, mapleaf(1))) {
        return Err(format!(
            "the controller saw {:?}, not Arrived(MapSourceSlot, MapLeaf(1), _)",
            got.first
        ));
    }
    if got.w_at != Some(Event::Arrived(DrawCandidate, NO_KEY, f_n)) {
        return Err(format!("the controller saw {:?}", got.w_at));
    }
    if let Some(problem) = problem {
        return Err(problem);
    }
    // The re-check saw the frame, and C's (ii) queued on its latch, which W
    // holds.
    match got.decided {
        Some(ev) if seen(&ev, LatchQueued, mapleaf(1)) => {}
        other => {
            return Err(format!(
                "the deciding event was {other:?}, not Seen(LatchQueued, MapLeaf(1), _)"
            ));
        }
    }
    was_ok("W's first touch", got.r_w?)?;
    let root = was_ok("C's checkpoint", got.r_c?)?;
    // No copy was made; C went back to the current home, M4 (v).
    let found = pool.reserve_find(ImageKey::map(0, 1)).map_err(said)?;
    if found.is_some() {
        return Err(format!(
            "the reserve holds a copy of MapLeaf 1 at index {found:?} after the checkpoint"
        ));
    }
    image_as_oracle(&file, &pool, &oracle, root)
}

/// `map_recheck_sees_frame` (card A-3c-C-E, Work 5; A-3c-C-C-F3): the
/// re-check of a slot base looks for a frame first. Sweep edit SS11 fails it
/// in every execution: `MapRecheckLooked` is the deciding event.
#[test]
fn map_recheck_sees_frame() {
    let report = check(bounds(0xA3CE_0012), map_recheck::<Shuttle>)
        .map_err(|f| format!("map_recheck_sees_frame: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}
