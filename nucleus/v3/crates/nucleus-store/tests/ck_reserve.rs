//! Card A-3c-C-E's tests of the epoch-copy reserve's exhaustion under A-4c0's
//! interleaving harness (Work 1–4; S-STORE §5.6 "Reserve", §15 I-CKPT-AT-T
//! and §15.1's rows for `t_epoch_reserve_two_exhausters`; R-1-memory §4.3),
//! in the form card A-7a gives them (Work 4): `t_epoch_reserve_two_exhausters`
//! in its two forms, `t_epoch_reserve_cross` and `t_epoch_reserve_floor`,
//! each closing with S1's checkpoint and S2's image check. Since card A-7a
//! the touches under test are first touches through the store's own
//! `Pool::write_guard` ([`wg_first_touch`]), whose copy step draws or claims;
//! the setups' first touches stay S3's, by test-only callers of the reserve
//! ([`first_touch`], and the floor variant's [`install_held`]).
//!
//! Every test is a scenario generic over `H: Harness`, run through `check`
//! under `Explore::Pct { seed, depth: 3, executions: 1000 }` (the harness's
//! floor, `FLOOR_EXECUTIONS`) with a step budget of 100,000 ([`MAX_STEPS`]),
//! the seed its own, but Work 1's two direct tests of card A-7a and the four
//! direct tests of card A-7a-F1 (verdict A-7a's follow-up), which run on
//! `StdPrimitives`. The body builds its fixture inside each execution, on
//! the model checker's backend, so the harness runs the pool's own code: the
//! reserve's mutex, every frame latch, the page table's mutex, the gate and
//! the map's latches. A pass needs every execution to pass and end within the
//! budget; a `Failure` of any class fails the test, `Deadlock` and `StepLimit`
//! included. `WbFile`'s own locks are std's, held inside one call, so the
//! model checker sees each as one step.
//!
//! The rows, their forms, their seeds and their bounds (S-STORE §15.1: the
//! two rows `t_epoch_reserve_two_exhausters`, I-CKPT-AT-T, each judged with
//! A-4c0's harness and the floor variant included: A-3c's, on S1–S3 with
//! first touches by test-only callers of the reserve, the form this file ran
//! at that card, and A-7a's, the last form, with first touches through
//! `write_guard`, which this file runs since card A-7a):
//!
//! | Test | Seed | Step budget | Mutant judged here |
//! |---|---|---|---|
//! | `t_epoch_reserve_two_exhausters`, form (i), the stale candidate | `0xA3CE_0001` | 100,000 | EXHAUST-DOUBLE-EVICT |
//! | `t_epoch_reserve_two_exhausters`, form (ii), the latched candidate | `0xA3CE_0002` | 100,000 | EXHAUST-BLOCKING-CLAIM |
//! | `t_epoch_reserve_cross` | `0xA3CE_0003` | 100,000 | CLAIM-LATCHES-MAP |
//! | `t_epoch_reserve_floor` | `0xA3CE_0004` | 100,000 | RESERVE-PER-THREAD-ONLY, CLAIM-DEPTH-TWO |
//!
//! CLAIM-DEPTH-TWO is judged here since card A-7a (§15.1's row for A-7a, the
//! row below A-3c's; S-STORE §5.6 "Reserve": "`write_guard` draws or claims a
//! second reserve frame while it holds its first"; R-1-memory §4.3: "The
//! claim depth is 1"), through the count every hook of this file carries, the
//! floor variant's per-task count of the reserve frames' latches held (Work
//! 3; verdict A-3c-C-E's follow-up A-3c-C-E-F2; [`reserve_counter`]), which
//! [`held_one`] judges: no task holds two of them at once in any of the four
//! scenarios (S-STORE §5.6: "a reserve frame's latch is held only by such a
//! re-check or by a draw"). In form (i) and the cross variant a released
//! writer's claim meets a stale candidate, by the pause's order, so a claim
//! that keeps that candidate's latch while it takes the next copy (the
//! A-3c-C-E gate's OWN-B) holds two reserve latches there, and the count
//! reaches 2 in every execution; and a `write_guard` whose copy step draws or
//! claims a second frame before its install, holding its first
//! (CLAIM-DEPTH-TWO), holds two in form (i), form (ii) and the cross variant,
//! where `held_one` reads 2 once both calls have ended, and in the floor
//! variant, where the count read before any release is 2, not 1. The hooks
//! fire in the reserve's code, which `write_guard` calls from the store.
//!
//! Each scenario is a controller: it records what each thread reports, lets
//! every thread end, and only then judges. A report is an event of A-3c's
//! `ModelPauser`: a hook's `Arrived` or `Seen`, or `Done(name)`. While a
//! thread is paused the controller calls the pool only in ways that cannot
//! wait on what that thread holds. When an event other than the expected one
//! comes, it is recorded, every pause is released and every thread joined,
//! and the test fails on it; no controller waits for a second expected event
//! after an unexpected one. Every wait is on an event a hook or a thread
//! sends; every bound is a count. No thread identity reaches an outcome: a
//! check that needs "which thread" reads a per-task counter of the model
//! checker's, written by the hook on the firing task.
//!
//! The state a hook keeps outside the model checker (the cross variant's
//! latch counts, the held-latch count) is under std mutexes that no facade
//! operation runs inside, and that a hook never holds when it calls the
//! pauser. No controller holds one across a model operation either: each is
//! read in a statement of its own, after the joins. Every model task shares
//! one OS thread, so a guard held across a join is locked again by the hook
//! of a writer that join runs, and the run hangs where neither `Deadlock`
//! nor `StepLimit` can end it (verdict A-3c-C-E, RW-1).
//!
//! Mutants, each failing in every execution because a pause forces the order:
//! - **EXHAUST-DOUBLE-EVICT** (form (i)): the claim's re-check (K5) removed.
//!   B, released, takes frame `N` as page 1's copy while it holds page 6's:
//!   K8's header check is `Internal`, which marks XX000.
//! - **EXHAUST-BLOCKING-CLAIM** (form (ii)): K4 uses the blocking latch. B
//!   queues on frame `N`, which A holds paused: the deciding event is
//!   `Seen(LatchQueued, Lpid(0), N)` where `Done("B")` was owed.
//! - **CLAIM-LATCHES-MAP** (the cross variant): A's claim latches MapLeaf 2,
//!   which B holds paused (the deciding event is that queueing), and once B
//!   is released its claim latches MapLeaf 1, which A holds: `Deadlock`.
//! - **RESERVE-PER-THREAD-ONLY** (the floor variant): `R` is 3, W1, W2 and
//!   C hold all three reserve frames, and W3's draw and claim find nothing
//!   and start again until `StepLimit`.
//! - **CLAIM-DEPTH-TWO** (card A-7a; the floor variant, the named kill; also
//!   forms (i) and (ii) and the cross variant): `write_guard`'s copy step
//!   calls `reserve_acquire` a second time before its install, holding its
//!   first frame. In the floor variant W3, its claim of index 3 made, claims
//!   index 4 too while it holds index 3, and the count read before any
//!   release is 2, not 1; in the other three the count once both calls had
//!   ended is 2, not 1.

mod harness;
mod wb_support;

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError};

use harness::{Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::buf::{
    FrameId, Hold, Hook, HookPoint, ImageKey, ImageMapRoot, PageKey, Pin, Pool, ReserveFrame,
    ReserveInfo, ReserveSlotInfo,
};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::{Primitives, StdPrimitives};
use wb_support::ckpt::{
    EpochOracle, check_image, ckpt_fixture, first_touch, fixture_oracle, geom, s1_checkpoint,
    s2_read_image, s3_touch_leaves,
};
use wb_support::drive::slot_bytes;
use wb_support::fail::assert_stopped;
use wb_support::file::WbFile;
use wb_support::model::{Event, ModelPauser};
use wb_support::oracle::WbOracle;
use wb_support::{MARK, PS, min_f, pin, pin_read, said};

use HookPoint::{
    ClaimCandidate, ClaimLatched, ClaimWrite, LatchQueued, LatchTaking, ReserveLatched,
    ReserveUnlatched, Step2CopyWrite,
};

/// The key with no page: what a draw's hook, and step 2's reserve latches,
/// fire with.
const NO_KEY: PageKey = PageKey::Lpid(0);

/// The step budget of every test (card A-3c-C-E, Limit 5 and its Notes "The
/// step budget"): at least four times what any form needs on a correct
/// build. S-STORE §15 "The step budget": a count, never a clock.
const MAX_STEPS: usize = 100_000;

/// The depth of every test's PCT exploration: the harness's floor.
const DEPTH: usize = 3;

/// The executions of every test's exploration: the harness's floor.
const EXECUTIONS: usize = 1000;

// The two counts above are the harness's floor, as its card states them.
const _: () = assert!(DEPTH == FLOOR_PCT_DEPTH && EXECUTIONS == FLOOR_EXECUTIONS);

/// How many events a deciding wait reads past the one that ends it: a count.
const BOUND: usize = 16;

/// The LPIDs every fixture of this file makes (`ckpt_fixture`'s `lpids`).
const LPIDS: u64 = 31;

/// The level of the image root every fixture's map has (`ckpt_fixture`'s
/// doc: "With `lpids` 31 the map is MapLeafs 0..7 under a root at level 2").
const ROOT_LEVEL: u8 = 2;

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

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

/// Whether `e` is `Seen(point, key, _)`.
fn seen(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Seen(p, k, _) if *p == point && *k == key)
}

/// Whether `e` is `Arrived(point, key, frame)`.
fn arrived_at(e: &Event, point: HookPoint, key: PageKey, frame: FrameId) -> bool {
    matches!(e, Event::Arrived(p, k, f) if *p == point && *k == key && *f == frame)
}

/// Whether `e` is `Seen(point, key, frame)`.
fn seen_at(e: &Event, point: HookPoint, key: PageKey, frame: FrameId) -> bool {
    matches!(e, Event::Seen(p, k, f) if *p == point && *k == key && *f == frame)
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

/// Lock a test mutex, recovering from poison: a panicking test thread must
/// not turn a fixture's lock into a second panic.
fn lock<T>(m: &StdMutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A joined call's answer must be `Ok`: a test's own refusal otherwise.
fn was_ok<T>(what: &str, r: Result<T, StoreError>) -> Result<T, String> {
    r.map_err(|e| format!("{what} answered {e:?}"))
}

/// The first frame of the reserve, `N`: the reserve is `[N, F)`.
fn reserve_start<H: Harness>(pool: &Shared<H>) -> Result<FrameId, String> {
    Ok(FrameId(pool.reserve_frames().start))
}

/// The frame of the reserve's index `i`: `N + i`.
fn reserve_frame(n: FrameId, i: u32) -> FrameId {
    FrameId(n.0 + i)
}

/// The fixture of the two forms and the cross variant (card A-3c-C-E, Work
/// 1 and Work 2): `ckpt_fixture`, its pool shared, the oracle of its state at
/// the flip, and `N`, which is 41 at `F` 46 and `R` 5 on this code.
fn fixture<H: Harness>(
    dirty_pages: &[u64],
    dirty_mapleafs: &[u64],
) -> Result<(Arc<WbFile>, Shared<H>, EpochOracle, FrameId), String> {
    // `F` is 46, so `N` is 41 and `R` 5. A refusal and never a panic, since
    // this runs inside a model execution (S-STORE §15 SF-B9; verdict
    // A-3c-C-E, NIT-3).
    if min_f(3) != 46 {
        return Err(format!("F_min(3) is {}, not 46", min_f(3)));
    }
    let (file, pool) = ckpt_fixture::<H>(LPIDS, dirty_pages, dirty_mapleafs, false)?;
    let pool: Shared<H> = Arc::new(pool);
    let oracle = fixture_oracle(LPIDS, dirty_pages, dirty_mapleafs)?;
    let n = pool.reserve_frames().start;
    if n != 41 || pool.reserve_frames().len() != 5 {
        return Err(format!(
            "the reserve is {:?}, not 41..46 at F 46 and R 5",
            pool.reserve_frames()
        ));
    }
    Ok((file, pool, oracle, FrameId(n)))
}

/// The reserve holds `r` copies and nothing free, or an error saying what it
/// holds.
fn full<H: Primitives>(pool: &Pool<WbFile, H>, r: u32) -> Result<(), String> {
    let want = ReserveInfo {
        frames: r,
        free: 0,
        copies: r,
        taken: 0,
        detached: 0,
    };
    let got = pool.reserve_info().map_err(said)?;
    if got != want {
        return Err(format!("the reserve is {got:?}, not {want:?}"));
    }
    Ok(())
}

/// The record the list holds for `page` is at epoch 1, and the slot it names
/// carries `marker`: a claimed copy reached the list with its epoch-1
/// content (card A-3c-C-E, Work 1 and Work 2).
fn recorded<H: Primitives>(
    file: &WbFile,
    pool: &Pool<WbFile, H>,
    page: u64,
    marker: u8,
) -> Result<(), String> {
    let r = pool
        .image_record(ImageKey::Lpid(page))
        .map_err(said)?
        .ok_or_else(|| format!("page {page}'s copy is not recorded"))?;
    if r.epoch != 1 {
        return Err(format!(
            "page {page}'s record is at epoch {}, not 1",
            r.epoch
        ));
    }
    let bytes = slot_bytes(file, r.slot)?;
    let got = bytes.get(MARK).copied();
    if got != Some(marker) {
        return Err(format!(
            "page {page}'s recorded slot carries marker {got:?}, not {marker:#x}"
        ));
    }
    Ok(())
}

/// The reserve's index `i` holds the epoch copy of `key`, content epoch 1,
/// installed `seq`-th.
fn copy_at<H: Primitives>(
    pool: &Pool<WbFile, H>,
    i: u32,
    key: ImageKey,
    seq: u64,
) -> Result<(), String> {
    let got = pool.reserve_slot(i).map_err(said)?;
    let want = ReserveSlotInfo::Copy {
        key,
        content_epoch: 1,
        seq,
    };
    if got != want {
        return Err(format!("reserve slot {i} holds {got:?}, not {want:?}"));
    }
    Ok(())
}

/// No task held two reserve frames' latches at once: `highest`, the hook's
/// highest per-task count as the caller read it in a statement of its own,
/// is exactly 1 (card A-3c-C-E, Work 3; verdict A-3c-C-E's follow-up
/// A-3c-C-E-F2; S-STORE §5.6 "Reserve": "a reserve frame's latch is held
/// only by such a re-check or by a draw"). Exactly 1, since 0 would say the
/// hook saw no reserve latch at all.
fn held_one(highest: usize, when: &str) -> Result<(), String> {
    if highest != 1 {
        return Err(format!(
            "the highest count of reserve latches one task held {when} was {highest}, not 1"
        ));
    }
    Ok(())
}

shuttle::thread_local! {
    /// How many of the reserve's frames' latches the running task holds, as
    /// the hook of every scenario of this file counted them (card A-3c-C-E,
    /// Work 3; verdict A-3c-C-E's follow-up A-3c-C-E-F2): a counter of the
    /// model checker's, one per task, so that no thread identity reaches the
    /// outcome.
    static HELD_RESERVE: Cell<usize> = const { Cell::new(0) };
}

/// The hook of every scenario of this file (card A-3c-C-E, Work 3; verdict
/// A-3c-C-E's follow-up A-3c-C-E-F2): the hook it wraps, the pauser's,
/// wrapped in a per-task count of the reserve latches held (`ReserveLatched`
/// +1, `ReserveUnlatched` −1) that records the highest count any task
/// reached. The highest is under a std mutex that no facade operation runs
/// inside: test code, so A-4c0's rule F2 does not apply to it. The hook
/// holds that mutex for its one update and drops it before it calls the hook
/// it wraps, and a controller reads the highest in a statement of its own
/// after the joins (RW-1).
fn reserve_counter(inner: Hook, highest: &Arc<StdMutex<usize>>) -> Hook {
    let highest = Arc::clone(highest);
    Arc::new(move |point, key, frame| {
        if matches!(point, ReserveLatched | ReserveUnlatched) {
            let now = HELD_RESERVE.with(|held| {
                let n = if point == ReserveLatched {
                    held.get() + 1
                } else {
                    held.get().saturating_sub(1)
                };
                held.set(n);
                n
            });
            let mut max = lock(&highest);
            if now > *max {
                *max = now;
            }
        }
        inner(point, key, frame);
    })
}

/// The store is unmarked, and the checkpoint's image `k` reads back through
/// S2 as the oracle has it: S1's checkpoint ([`s1_checkpoint`]) and S2's
/// check ([`check_image`]) on the backend `H`.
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

// ------------------------------------------------------- card A-7a's direct tests

/// A first touch through the store's own `Pool::write_guard` (card A-7a,
/// Work 1 and Work 4): S3's `s3_first_touch` (`tests/wb_support/ckpt.rs`)
/// with its copy step, the lines that acquire a reserve frame, copy the bytes
/// and install them, made by store code. Pin `key` holding nothing, latch it
/// exclusively, read `e`, call `pool.write_guard(&mut g, e)`, which copies
/// where §5.6 "When it copies" says so and then marks the page dirty at `e`;
/// for an LPID page write `marker` at `MARK`, the new epoch's mutation, as
/// S3's does; then drop the latch and the pin. A test-only caller on raw pool
/// pages that no tree reaches (§15 S3), as [`first_touch`] is: no flip races
/// with its read of `e`.
fn wg_first_touch<P: Primitives>(
    pool: &Pool<WbFile, P>,
    key: PageKey,
    marker: u8,
) -> Result<(), StoreError> {
    let p = pin(pool, key, &Hold::nothing())?;
    let mut g = p.latch_exclusive()?;
    let e = pool.epoch()?;
    pool.write_guard(&mut g, e)?;
    if let PageKey::Lpid(_) = p.key() {
        *g.get_mut(MARK).ok_or_else(|| {
            StoreError::Invalid("a page shorter than the marker's byte".to_string())
        })? = marker;
    }
    drop(g);
    drop(p);
    Ok(())
}

/// `Pool::write_guard`'s three steps on raw pool pages (card A-7a, Work 1;
/// S-STORE §5.6 "When it copies", "After the call"; §4.1 "Writes are
/// copy-on-write"), each touch through [`wg_first_touch`], on the platform's
/// backend with no hook installed. The fixture: page 2 dirty at content
/// epoch 1, every other page and every MapLeaf clean at content epoch 1, and
/// `e` = 2 after the flip.
/// - (a) A clean LPID page is not copied (its content is at its home, a slot
///   the image map references), and it is dirty at content epoch 2.
/// - (b) A dirty LPID page's content epoch 1 is copied into a reserve frame
///   indexed under its LPID, and the page is dirty at content epoch 2.
/// - (c) The same calls again: a frame at `e` is not copied again, and
///   nothing is refused.
/// - (d) A MapLeaf at `e − 1` the map phase has not taken is copied, its
///   frame clean; after S3 pre-touched MapLeaf 1, the store's `write_guard`
///   on it copies nothing: one copy between them (Notes, Q3).
///
/// Then S1's checkpoint and S2's image check: image 1 reads page 1 at its
/// made marker `0x11` and page 2 at `0x82`, the markers of epoch 1, while
/// the pool answers the `0xC` markers of epoch 2. Mutants COPY-SKIPPED ((b),
/// the image), COPY-ALWAYS ((a)), COPY-SECOND ((c)), WG-COPY-KEY-WRONG
/// ((b), (d)), WG-COPY-EPOCH-WRONG ((b)), WG-NO-MARK ((a)).
#[test]
fn wg_first_touch_copies_and_marks() {
    let (file, pool, oracle, _f_n) = fixture::<StdPrimitives>(&[2], &[]).unwrap();
    assert_eq!(pool.epoch().unwrap(), 2, "the fixture's flip");
    // A page's (dirty, content epoch, marker at `MARK`), under a shared latch.
    let state = |key: PageKey| -> (bool, u32, u8) {
        let p = pin(&pool, key, &Hold::nothing()).unwrap();
        let g = p.latch_shared().unwrap();
        let at = (
            g.is_dirty(),
            g.content_epoch(),
            g.get(MARK).copied().unwrap(),
        );
        drop(g);
        drop(p);
        at
    };
    let empty = ReserveInfo {
        frames: 5,
        free: 5,
        copies: 0,
        taken: 0,
        detached: 0,
    };
    assert_eq!(pool.reserve_info().unwrap(), empty);
    // (a) A clean LPID page: no copy, marked at `e`.
    wg_first_touch(&pool, lpid(1), 0xC1).unwrap();
    assert_eq!(
        pool.reserve_info().unwrap(),
        empty,
        "(a): a clean LPID page is not copied"
    );
    assert_eq!(
        state(lpid(1)),
        (true, 2, 0xC1),
        "(a): dirty at content epoch 2, the marker written"
    );
    // (b) A dirty LPID page: its content epoch 1 is copied, then it is
    // marked at `e`.
    wg_first_touch(&pool, lpid(2), 0xC2).unwrap();
    let i = pool
        .reserve_find(ImageKey::Lpid(2))
        .unwrap()
        .expect("(b): page 2's epoch copy");
    assert_eq!(
        pool.reserve_slot(i).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(2),
            content_epoch: 1,
            seq: 0,
        },
        "(b): installed under the page's LPID at the epoch it preserves"
    );
    assert_eq!(
        state(lpid(2)),
        (true, 2, 0xC2),
        "(b): dirty at content epoch 2, the marker written"
    );
    // (c) Again: a frame at `e` is not copied again, and nothing is refused.
    wg_first_touch(&pool, lpid(2), 0xC2).unwrap();
    wg_first_touch(&pool, lpid(1), 0xC1).unwrap();
    assert_eq!(
        pool.reserve_info().unwrap().copies,
        1,
        "(c): a frame at e is not copied again"
    );
    assert_eq!(pool.poison().class(), None, "(c): no error");
    // (d) MapLeafs: S3 pre-touches MapLeaf 1, whose copy is S3's; the
    // store's call on it copies nothing, and on MapLeaf 0, clean at `e − 1`
    // and untaken, makes one.
    s3_touch_leaves(&pool, &[1]).unwrap();
    assert_eq!(
        pool.reserve_info().unwrap().copies,
        2,
        "S3's copy of MapLeaf 1"
    );
    wg_first_touch(&pool, mapleaf(1), 0).unwrap();
    assert_eq!(
        pool.reserve_info().unwrap().copies,
        2,
        "(d): the store's write_guard on a page S3 touched copies nothing"
    );
    wg_first_touch(&pool, mapleaf(0), 0).unwrap();
    assert_eq!(
        pool.reserve_info().unwrap().copies,
        3,
        "(d): a clean MapLeaf at e − 1 is copied"
    );
    for i in [0u64, 1] {
        let s = pool
            .reserve_find(ImageKey::map(0, i))
            .unwrap()
            .unwrap_or_else(|| panic!("(d): MapLeaf {i}'s epoch copy is not indexed"));
        assert!(
            matches!(
                pool.reserve_slot(s).unwrap(),
                ReserveSlotInfo::Copy {
                    key: ImageKey::Map { level: 0, index },
                    content_epoch: 1,
                    ..
                } if index == i
            ),
            "(d): MapLeaf {i}'s copy is indexed as its map position, at content epoch 1"
        );
    }
    assert_eq!(pool.poison().class(), None, "(d): the store is unmarked");
    // The checkpoint, then the image through the file: the markers of
    // epoch 1, as the oracle has them.
    let root = s1_checkpoint(&pool).unwrap();
    image_as_oracle(&file, &pool, &oracle, root).unwrap();
    let read = s2_read_image(&file, root, &geom().unwrap()).unwrap();
    assert_eq!(read.markers.get(&1), Some(&0x11), "image 1's page 1");
    assert_eq!(read.markers.get(&2), Some(&0x82), "image 1's page 2");
    assert_eq!(pin_read(&pool, lpid(1)).unwrap(), 0xC1, "page 1 in epoch 2");
    assert_eq!(pin_read(&pool, lpid(2)).unwrap(), 0xC2, "page 2 in epoch 2");
    assert_eq!(pool.poison().class(), None);
}

/// `Pool::write_guard`'s error is raised before the page's latch can go
/// (card A-7a, Work 1; S-STORE §9.2 "Physical failures poison the store",
/// item 1: "The failing operation makes it before it releases its first
/// latch, the gate or a pin"; R-1-memory §4.3: the claim depth is 1). The
/// reserve is full of copies of pages 1..5. The next claim's write, of page
/// 1's copy to the slot the oracle names, is made to fail. Holding page 6's
/// exclusive latch, dirty at content epoch 1, `write_guard(&mut g, 2)` draws
/// nothing and its claim fails at K8's `write_at`: the answer is 58030, the
/// mark is `IoError` while `g` is still held, the page is as it was, the
/// claimed slot stays `Claiming` in a store that is failed, and the next
/// acquisition answers `Stopped(IoError)`. Mutant CLAIM-ENV-UNRAISED (card
/// A-3c-C-B's raise site, the claim's write, re-judged through
/// `write_guard`).
#[test]
fn wg_claim_error_marks_under_latch() {
    let (file, pool, _oracle, _f_n) = fixture::<StdPrimitives>(&[1, 2, 3, 4, 5, 6], &[]).unwrap();
    for x in 1..=5u64 {
        let marker = u8::try_from(0xA0 + x).unwrap();
        first_touch(&pool, lpid(x), marker).unwrap();
    }
    full(&pool, 5).unwrap();
    // The slot the claim's write takes, as the oracle names it from the
    // writes the fixture made (`tests/ck_unit.rs`'s
    // `claim_record_under_latch`): the next write fails there.
    let mut oracle = WbOracle::new(PS, 600, 1);
    for w in file.writes() {
        oracle.wrote(w.kind, w.id, w.offset / u64::from(PS), w.epoch);
    }
    let slot = oracle.predict_alloc();
    file.fail_write_at(Some(slot * u64::from(PS)));

    let p = pin(&pool, lpid(6), &Hold::nothing()).unwrap();
    let mut g = p.latch_exclusive().unwrap();
    assert_eq!(
        (g.content_epoch(), g.is_dirty()),
        (1, true),
        "page 6 before the call"
    );
    let refused = pool.write_guard(&mut g, 2);
    assert_eq!(
        refused.as_ref().err().map(|e| e.sqlstate()),
        Some(Sqlstate::IoError),
        "{refused:?}"
    );
    // Under the page's latch, still held: the mark, the page as it was, and
    // the claimed slot.
    assert_eq!(
        pool.poison().class(),
        Some(Sqlstate::IoError),
        "the mark was made while the page's latch is held"
    );
    assert_eq!(
        (g.content_epoch(), g.is_dirty()),
        (1, true),
        "page 6 is as it was: not marked at e"
    );
    assert_eq!(
        pool.reserve_slot(0).unwrap(),
        ReserveSlotInfo::Claiming {
            key: ImageKey::Lpid(1),
            content_epoch: 1,
            seq: 0,
        },
        "page 1's copy, claimed and left"
    );
    drop(g);
    drop(p);
    let later = pool.pin_page(lpid(6), &Hold::nothing()).map(|_| ());
    assert_stopped(
        "pin_page after the failed write_guard",
        &later,
        Sqlstate::IoError,
    )
    .unwrap();
}

// ------------------------------------------------- t_epoch_reserve_two_exhausters

/// What form (i)'s controller recorded before it judged.
#[derive(Debug)]
struct Stale {
    /// B's first event.
    first: Option<Event>,
    /// A's first event after B's arrival.
    after: Option<Event>,
    /// The highest count of reserve latches one task held once both calls
    /// had ended.
    held: usize,
    /// A's and B's calls.
    r_a: Result<Result<(), StoreError>, String>,
    r_b: Result<Result<(), StoreError>, String>,
}

/// Form (i) of [`t_epoch_reserve_two_exhausters`], the stale candidate (card
/// A-3c-C-E, Work 1; S-STORE §5.6 "Reserve": "A claim that wins a copy's
/// latch re-checks under it that the frame is still the epoch copy it chose,
/// and moves to the next-oldest copy if not, since its candidate may be
/// stale: another claim may have reused the frame"; `ck_race.rs`'s
/// `claim_stale_candidate` under the harness): with the reserve full of
/// copies of pages 1..5, B's first touch of page 7 is paused at
/// `ClaimCandidate`, holding page 7's latch, its candidate page 1's copy in
/// frame `N`. A's first touch of page 6 then runs to its end: it claims page
/// 1's copy, whose latch is free, and installs page 6's in frame `N`.
/// Released, B's `try_exclusive` wins frame `N`, its re-check finds page 6's
/// copy, and it claims page 2's. Mutant EXHAUST-DOUBLE-EVICT: B takes page
/// 6's copy as page 1's, K8's header check is `Internal`, and B's call fails
/// in every execution.
///
/// The hook is also the floor variant's count of the reserve latches each
/// task holds (follow-up A-3c-C-E-F2): B's claim latches frame `N`, finds
/// it stale and releases it before it latches frame `N + 1`, so no task
/// holds two at once. A claim that keeps the stale candidate's latch while
/// it takes the next copy holds two, and the count reaches 2 in every
/// execution, since the pause makes B's candidate stale.
///
/// Card A-7a, Work 4: A's and B's first touches go through the store's
/// `write_guard` ([`wg_first_touch`]); the setup's five stay S3's.
fn stale_candidate<H: Harness>() -> Result<(), String> {
    const DIRTY: [u64; 7] = [1, 2, 3, 4, 5, 6, 7];
    let (file, pool, oracle, f_n) = fixture::<H>(&DIRTY, &[])?;
    // Copies of pages 1..5: the reserve is full, page 1's the oldest, in
    // frame `N`.
    for x in 1..=5u64 {
        let marker = u8::try_from(0xA0 + x).map_err(|_| "no marker byte")?;
        first_touch(&pool, lpid(x), marker).map_err(said)?;
    }
    full(&pool, 5)?;
    copy_at(&pool, 0, ImageKey::Lpid(1), 0)?;
    // The hook, after the five first touches, whose latches it does not
    // count.
    let highest: Arc<StdMutex<usize>> = Arc::new(StdMutex::new(0));
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(reserve_counter(pz.hook(), &highest)));
    pz.pause_at(ClaimCandidate, lpid(1)).map_err(said)?;
    let mut problem = None;
    // B: its first touch of page 7 claims the oldest copy, page 1's.
    let b = spawn_as(&pz, "B", {
        let pool = Arc::clone(&pool);
        move || wg_first_touch(&pool, lpid(7), 0xA7)
    });
    let mut first = None;
    if let Some(ev) = next(&pz, &mut problem) {
        first = Some(ev);
        if !arrived_at(&ev, ClaimCandidate, lpid(1), f_n) {
            problem = Some("B's first event was not the one expected".to_string());
        }
    }
    let mut after = None;
    let mut a = None;
    if problem.is_none() {
        // A holds nothing of B's: its first touch of page 6 runs to its end.
        a = Some(spawn_as(&pz, "A", {
            let pool = Arc::clone(&pool);
            move || wg_first_touch(&pool, lpid(6), 0xA6)
        }));
        if let Some(ev) = next(&pz, &mut problem) {
            after = Some(ev);
            if !ended(&ev, "A") {
                problem = Some("A's first event was not the one expected".to_string());
            }
        }
    }
    if problem.is_none() {
        kept(pz.release(ClaimCandidate, lpid(1)), &mut problem);
    }
    // Release everything, join, and only then judge.
    pz.release_all().map_err(said)?;
    let r_a = joined::<H, _>(a, "A");
    let r_b = joined::<H, _>(Some(b), "B");
    // Read after both joins, in a statement of its own: a guard held across
    // a join is locked again by the hook of a writer that join runs, on the
    // one OS thread every model task shares (RW-1).
    let held = *lock(&highest);
    let seen = Stale {
        first,
        after,
        held,
        r_a,
        r_b,
    };
    // B arrived at page 1's copy in frame `N`, then A ended.
    let want = [
        Event::Arrived(ClaimCandidate, lpid(1), f_n),
        Event::Done("A"),
    ];
    if [seen.first, seen.after] != [Some(want[0]), Some(want[1])] {
        return Err(format!(
            "the controller saw {:?}, not {want:?}",
            [seen.first, seen.after]
        ));
    }
    if let Some(problem) = problem {
        return Err(problem);
    }
    was_ok("A's first touch", seen.r_a?)?;
    was_ok("B's first touch", seen.r_b?)?;
    // B's claim latched frame `N`, found it stale and released it before it
    // latched frame `N + 1`: no task held two reserve latches at once.
    held_one(seen.held, "once both calls had ended")?;
    // Both claimed copies reached the list, each with its epoch-1 content.
    recorded(&file, &pool, 1, 0x81)?;
    recorded(&file, &pool, 2, 0x82)?;
    // Frame `N` holds page 6's copy, the next frame page 7's.
    copy_at(&pool, 0, ImageKey::Lpid(6), 5)?;
    copy_at(&pool, 1, ImageKey::Lpid(7), 6)?;
    full(&pool, 5)?;
    let root = s1_checkpoint(&pool).map_err(said)?;
    let through = *lock(&highest);
    held_one(through, "through the checkpoint")?;
    image_as_oracle(&file, &pool, &oracle, root)
}

/// Arm, report or release through the pauser once a thread has started: a
/// failure is recorded as the problem and never propagated, so the controller
/// still releases every pause and joins every thread.
fn kept(r: Result<(), String>, problem: &mut Option<String>) {
    if let Err(e) = r
        && problem.is_none()
    {
        *problem = Some(format!("the controller's pauser failed: {e}"));
    }
}

/// What form (ii)'s controller recorded before it judged.
#[derive(Debug)]
struct Latched {
    /// A's first event.
    first: Option<Event>,
    /// What reserve slot 0 held while A was paused.
    at_pause: Result<ReserveSlotInfo, String>,
    /// Whether B's `ClaimCandidate` on page 1's copy in frame `N` was seen.
    candidate: bool,
    /// The event that ended the deciding wait.
    decided: Option<Event>,
    /// The highest count of reserve latches one task held once both calls
    /// had ended.
    held: usize,
    /// A's and B's calls.
    r_a: Result<Result<(), StoreError>, String>,
    r_b: Result<Result<(), StoreError>, String>,
}

/// Form (ii) of [`t_epoch_reserve_two_exhausters`], the latched candidate
/// (card A-3c-C-E, Work 1; S-STORE §5.6 "Reserve": "It claims a copy with
/// `try_latch` on the frame's latch, never a blocking acquire (§5.2), and
/// moves to the next-oldest copy if that latch is not free"): A's first
/// touch of page 6 is paused at `ClaimLatched`, holding page 6's latch and
/// frame `N`'s, page 1's copy still a `Copy` in the list. B's first touch of
/// page 7 meets frame `N` latched, passes it (`Seen(ClaimCandidate, Lpid(1),
/// N)`), and claims page 2's copy without blocking: `Done("B")`. Mutant
/// EXHAUST-BLOCKING-CLAIM: B queues on frame `N`, which A holds paused, and
/// the deciding event is `Seen(LatchQueued, Lpid(0), N)` in every execution.
///
/// The hook is also the floor variant's count of the reserve latches each
/// task holds (follow-up A-3c-C-E-F2): A holds frame `N`'s latch and B
/// holds frame `N + 1`'s, one each, and B's failed try on frame `N` takes
/// no latch, so no task holds two at once.
///
/// Card A-7a, Work 4: A's and B's first touches go through the store's
/// `write_guard` ([`wg_first_touch`]); the setup's five stay S3's.
fn latched_candidate<H: Harness>() -> Result<(), String> {
    const DIRTY: [u64; 7] = [1, 2, 3, 4, 5, 6, 7];
    let (file, pool, oracle, f_n) = fixture::<H>(&DIRTY, &[])?;
    for x in 1..=5u64 {
        let marker = u8::try_from(0xA0 + x).map_err(|_| "no marker byte")?;
        first_touch(&pool, lpid(x), marker).map_err(said)?;
    }
    full(&pool, 5)?;
    // The hook, after the five first touches, whose latches it does not
    // count.
    let highest: Arc<StdMutex<usize>> = Arc::new(StdMutex::new(0));
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(reserve_counter(pz.hook(), &highest)));
    pz.pause_at(ClaimLatched, lpid(1)).map_err(said)?;
    let mut problem = None;
    // A: holds page 6's latch and frame `N`'s, before its re-check.
    let a = spawn_as(&pz, "A", {
        let pool = Arc::clone(&pool);
        move || wg_first_touch(&pool, lpid(6), 0xA6)
    });
    let mut first = None;
    if let Some(ev) = next(&pz, &mut problem) {
        first = Some(ev);
        if !arrived_at(&ev, ClaimLatched, lpid(1), f_n) {
            problem = Some("A's first event was not the one expected".to_string());
        }
    }
    // The pause holds the latch only: the copy is still a copy in the list.
    let at_pause = pool.reserve_slot(0).map_err(said);
    let mut b = None;
    let mut candidate = false;
    let mut decided = None;
    if problem.is_none() {
        kept(pz.report(ClaimCandidate, lpid(1)), &mut problem);
        kept(pz.report(LatchQueued, NO_KEY), &mut problem);
        b = Some(spawn_as(&pz, "B", {
            let pool = Arc::clone(&pool);
            move || wg_first_touch(&pool, lpid(7), 0xA7)
        }));
        // The deciding wait: the first of `Done("B")` and B's queueing on a
        // reserve frame; B's candidate on page 1's copy is collected on the
        // way.
        for _ in 0..BOUND {
            let Some(ev) = next(&pz, &mut problem) else {
                break;
            };
            match ev {
                ev if ended(&ev, "B") || seen(&ev, LatchQueued, NO_KEY) => {
                    decided = Some(ev);
                    break;
                }
                ev if seen_at(&ev, ClaimCandidate, lpid(1), f_n) => candidate = true,
                ev => {
                    problem = Some(format!("before the deciding event came {ev:?}"));
                    break;
                }
            }
        }
        if problem.is_none() && decided.is_none() {
            problem = Some(format!("{BOUND} events came and none of them decided"));
        }
    }
    // Release A; join.
    pz.release_all().map_err(said)?;
    let r_a = joined::<H, _>(Some(a), "A");
    let r_b = joined::<H, _>(b, "B");
    // Read after both joins, in a statement of its own (RW-1).
    let held = *lock(&highest);
    let seen = Latched {
        first,
        at_pause,
        candidate,
        decided,
        held,
        r_a,
        r_b,
    };
    // A arrived at its latched candidate, which was still page 1's copy.
    if seen.first != Some(Event::Arrived(ClaimLatched, lpid(1), f_n)) {
        return Err(format!(
            "the controller saw {:?}, not Arrived(ClaimLatched, Lpid(1), {f_n:?})",
            seen.first
        ));
    }
    let still = ReserveSlotInfo::Copy {
        key: ImageKey::Lpid(1),
        content_epoch: 1,
        seq: 0,
    };
    let got = seen.at_pause?;
    if got != still {
        return Err(format!(
            "at A's pause reserve slot 0 held {got:?}, not {still:?}"
        ));
    }
    if let Some(problem) = problem {
        return Err(problem);
    }
    // B's candidate on page 1's copy in frame `N` was seen, then B ended,
    // with no queueing on a reserve frame before it.
    if !seen.candidate {
        return Err("B's candidate on page 1's copy in frame N was not seen".to_string());
    }
    match seen.decided {
        Some(ev) if ended(&ev, "B") => {}
        other => {
            return Err(format!(
                "the deciding event was {other:?}, not Done(\"B\"): B did not pass frame N"
            ));
        }
    }
    was_ok("A's first touch", seen.r_a?)?;
    was_ok("B's first touch", seen.r_b?)?;
    // A held frame `N`'s latch and B frame `N + 1`'s, one each: no task held
    // two reserve latches at once.
    held_one(seen.held, "once both calls had ended")?;
    // Both claimed copies reached the list, each with its epoch-1 content.
    recorded(&file, &pool, 1, 0x81)?;
    recorded(&file, &pool, 2, 0x82)?;
    // Frame `N` holds page 6's copy, the next frame page 7's. B ended
    // before A was released, so page 7's copy is the older install.
    copy_at(&pool, 1, ImageKey::Lpid(7), 5)?;
    copy_at(&pool, 0, ImageKey::Lpid(6), 6)?;
    full(&pool, 5)?;
    let root = s1_checkpoint(&pool).map_err(said)?;
    let through = *lock(&highest);
    held_one(through, "through the checkpoint")?;
    image_as_oracle(&file, &pool, &oracle, root)
}

/// `t_epoch_reserve_two_exhausters` (S-STORE §15.1's row; §5.6 "Reserve":
/// "two first touches exhaust the reserve together; both copies reach the
/// image"), in its two forms, each its own exploration on a fresh fixture.
/// Mutant EXHAUST-DOUBLE-EVICT fails form (i) in every execution, at B's
/// call; EXHAUST-BLOCKING-CLAIM fails form (ii) in every execution, at the
/// deciding event.
#[test]
fn t_epoch_reserve_two_exhausters() {
    let report = check(bounds(0xA3CE_0001), stale_candidate::<Shuttle>)
        .map_err(|f| format!("t_epoch_reserve_two_exhausters, form (i): {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
    let report = check(bounds(0xA3CE_0002), latched_candidate::<Shuttle>)
        .map_err(|f| format!("t_epoch_reserve_two_exhausters, form (ii): {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

// ------------------------------------------------------------ t_epoch_reserve_cross

/// The outer hook of the cross variant (card A-3c-C-E, Work 2): the hook it
/// wraps, the pauser's inside the floor variant's held-latch count
/// ([`reserve_counter`]), wrapped in a count of `LatchTaking` firings per
/// page key. A count, so no thread identity reaches the outcome; the state
/// is under a std mutex that no facade operation runs inside (test code, so
/// A-4c0's rule F2 does not apply to it), as `wb_support::track`'s is. The
/// hook holds that mutex for the count alone, never across its call of the
/// hook it wraps, and the controller reads the count in a statement of its
/// own after both joins: every model task shares one OS thread, so a guard
/// kept across a join would be locked again by the hook of a released
/// writer, and the run would hang (verdict A-3c-C-E, RW-1).
fn latch_counts(inner: Hook, counts: &Arc<StdMutex<HashMap<PageKey, usize>>>) -> Hook {
    let counts = Arc::clone(counts);
    Arc::new(move |point, key, frame| {
        if point == LatchTaking {
            *lock(&counts).entry(key).or_default() += 1;
        }
        inner(point, key, frame);
    })
}

/// What the cross variant's controller recorded before it judged.
#[derive(Debug)]
struct Cross {
    /// B's first event.
    first: Option<Event>,
    /// The event that ended the deciding wait.
    decided: Option<Event>,
    /// The `LatchTaking` firings per key once both writers had ended.
    counts: HashMap<PageKey, usize>,
    /// The highest count of reserve latches one task held once both writers
    /// had ended.
    held: usize,
    /// A's and B's calls.
    r_a: Result<Result<(), StoreError>, String>,
    r_b: Result<Result<(), StoreError>, String>,
}

/// The scenario of [`t_epoch_reserve_cross`] (card A-3c-C-E, Work 2; S-STORE
/// §5.6 "Reserve": "It takes no map latch and calls no `write_guard`, because
/// only step 2 writes the image map. So a claim waits on no latch and claims
/// never nest: a writer that holds a MapLeaf's latch in `write_guard` can
/// claim a copy whichever MapLeaf maps the copy's page"): MapLeafs 1 and 2
/// dirty at content epoch 1, resident and unpinned; copies of pages 10, 6,
/// 11, 7 and 8, every one of a page under MapLeaf 1 or 2, the oldest page
/// 10's (under MapLeaf 2) in frame `N`, the next page 6's (under MapLeaf 1).
/// B's first touch of MapLeaf 2 is paused at `ClaimCandidate` inside its
/// claim, holding MapLeaf 2's latch. A's first touch of MapLeaf 1 then claims
/// page 10's copy, under MapLeaf 2, and installs MapLeaf 1's copy in frame
/// `N`: `Done("A")`. Released, B's re-check finds MapLeaf 1's copy and it
/// claims page 6's, under MapLeaf 1. The counter shows one `LatchTaking` on
/// each MapLeaf, each writer's own latch. Mutant CLAIM-LATCHES-MAP: A's
/// claim latches MapLeaf 2, which B holds paused (the deciding event is that
/// queueing), and once B is released its claim latches MapLeaf 1, which A
/// holds: `Deadlock`.
///
/// The hook is also the floor variant's count of the reserve latches each
/// task holds (follow-up A-3c-C-E-F2): B's claim latches frame `N`, finds
/// it stale and releases it before it latches frame `N + 1`, so no task
/// holds two at once. A claim that keeps the stale candidate's latch while
/// it takes the next copy holds two, and the count reaches 2 in every
/// execution, since the pause makes B's candidate stale.
///
/// Card A-7a, Work 4: A's and B's first touches go through the store's
/// `write_guard` ([`wg_first_touch`]), each a writer that holds its
/// MapLeaf's latch in `write_guard`; the setup's five stay S3's.
fn cross<H: Harness>() -> Result<(), String> {
    const PAGES: [u64; 5] = [6, 7, 8, 10, 11];
    const LEAVES: [u64; 2] = [1, 2];
    let (file, pool, oracle, f_n) = fixture::<H>(&PAGES, &LEAVES)?;
    for (x, marker) in [(10u64, 0xAAu8), (6, 0xA6), (11, 0xAB), (7, 0xA7), (8, 0xA8)] {
        first_touch(&pool, lpid(x), marker).map_err(said)?;
    }
    full(&pool, 5)?;
    copy_at(&pool, 0, ImageKey::Lpid(10), 0)?;
    copy_at(&pool, 1, ImageKey::Lpid(6), 1)?;
    // The hook is installed after the five first touches, whose latch
    // takings and reserve latches it does not count.
    let counts: Arc<StdMutex<HashMap<PageKey, usize>>> = Arc::default();
    let highest: Arc<StdMutex<usize>> = Arc::new(StdMutex::new(0));
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(latch_counts(
        reserve_counter(pz.hook(), &highest),
        &counts,
    )));
    pz.pause_at(ClaimCandidate, lpid(10)).map_err(said)?;
    let mut problem = None;
    // B: holds MapLeaf 2's exclusive latch, inside its claim, before its try.
    let b = spawn_as(&pz, "B", {
        let pool = Arc::clone(&pool);
        move || wg_first_touch(&pool, mapleaf(2), 0)
    });
    let mut first = None;
    if let Some(ev) = next(&pz, &mut problem) {
        first = Some(ev);
        if !arrived_at(&ev, ClaimCandidate, lpid(10), f_n) {
            problem = Some("B's first event was not the one expected".to_string());
        }
    }
    let mut a = None;
    let mut decided = None;
    if problem.is_none() {
        kept(pz.report(LatchQueued, mapleaf(2)), &mut problem);
        // A: holds MapLeaf 1's latch; its claim takes page 10's copy.
        a = Some(spawn_as(&pz, "A", {
            let pool = Arc::clone(&pool);
            move || wg_first_touch(&pool, mapleaf(1), 0)
        }));
        // The deciding wait: the first of `Done("A")` and A's queueing on
        // MapLeaf 2's latch. Every other event is an unexpected one, so one
        // read decides.
        if let Some(ev) = next(&pz, &mut problem) {
            match ev {
                ev if ended(&ev, "A") || seen(&ev, LatchQueued, mapleaf(2)) => {
                    decided = Some(ev);
                }
                ev => problem = Some(format!("before the deciding event came {ev:?}")),
            }
        }
        if problem.is_none() && decided.is_none() {
            problem = Some("the controller's wait ended without an event".to_string());
        }
    }
    if problem.is_none() {
        kept(pz.release(ClaimCandidate, lpid(10)), &mut problem);
    }
    // Release everything, join, and only then judge.
    pz.release_all().map_err(said)?;
    let r_a = joined::<H, _>(a, "A");
    let r_b = joined::<H, _>(Some(b), "B");
    // Both counts are read after both joins, each in a statement of its own
    // (Work 2: "when both writers have ended"). A guard held across a join
    // is locked again by the hook of a writer that join runs, on the one OS
    // thread every model task shares, and the run hangs where no step count
    // can end it (verdict A-3c-C-E, RW-1); and read before B's join, the
    // latch counts miss B's claim, which runs only once B is released.
    let counts = lock(&counts).clone();
    let held = *lock(&highest);
    let seen = Cross {
        first,
        decided,
        counts,
        held,
        r_a,
        r_b,
    };
    // B arrived inside its claim, at page 10's copy in frame `N`.
    if seen.first != Some(Event::Arrived(ClaimCandidate, lpid(10), f_n)) {
        return Err(format!(
            "the controller saw {:?}, not Arrived(ClaimCandidate, Lpid(10), {f_n:?})",
            seen.first
        ));
    }
    if let Some(problem) = problem {
        return Err(problem);
    }
    was_ok("A's first touch", seen.r_a?)?;
    was_ok("B's first touch", seen.r_b?)?;
    match seen.decided {
        Some(ev) if ended(&ev, "A") => {}
        other => {
            return Err(format!(
                "the deciding event was {other:?}, not Done(\"A\"): A's claim did not go on \
                 past B's MapLeaf"
            ));
        }
    }
    // Each writer took its own MapLeaf's latch once, and no claim took a map
    // latch: the counter, read before the checkpoint, whose map phase takes
    // them too.
    let want: HashMap<PageKey, usize> = [(mapleaf(1), 1usize), (mapleaf(2), 1)]
        .into_iter()
        .collect();
    if seen.counts != want {
        return Err(format!(
            "the latch takings per key were {:?}, not one on MapLeaf(1) and one on MapLeaf(2)",
            seen.counts
        ));
    }
    // B's claim latched frame `N`, found it stale and released it before it
    // latched frame `N + 1`: no task held two reserve latches at once.
    held_one(seen.held, "once both writers had ended")?;
    // Both claimed copies reached the list, each with its epoch-1 content.
    recorded(&file, &pool, 10, 0x8A)?;
    recorded(&file, &pool, 6, 0x86)?;
    // Frame `N` holds MapLeaf 1's copy, the next frame MapLeaf 2's.
    copy_at(&pool, 0, ImageKey::map(0, 1), 5)?;
    copy_at(&pool, 1, ImageKey::map(0, 2), 6)?;
    full(&pool, 5)?;
    let root = s1_checkpoint(&pool).map_err(said)?;
    let through = *lock(&highest);
    held_one(through, "through the checkpoint")?;
    image_as_oracle(&file, &pool, &oracle, root)
}

/// `t_epoch_reserve_cross` (S-STORE §5.6 "Reserve" and §15 I-CKPT-AT-T: "two
/// writers each hold a MapLeaf's latch in `write_guard`, A and B, and exhaust
/// the reserve together, every claimable copy being of a page that the
/// other's MapLeaf maps; both finish, both copies reach the image, and a hook
/// asserts that no claim takes a map latch"). Mutant CLAIM-LATCHES-MAP fails
/// it in every execution, at the deciding event.
#[test]
fn t_epoch_reserve_cross() {
    let report = check(bounds(0xA3CE_0003), cross::<Shuttle>)
        .map_err(|f| format!("t_epoch_reserve_cross: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

// ------------------------------------------------------------ t_epoch_reserve_floor

/// `s3_first_touch`'s first touch with a frame the caller holds in place of
/// `reserve_acquire`'s (card A-3c-C-E, Work 3: the floor variant's setup):
/// the page is pinned and latched, `needs_epoch_copy` must answer `true`, the
/// bytes are copied into the held frame and it is installed as the page's
/// epoch copy at `g`'s content epoch, `ImageKey::Lpid(x)` or
/// `ImageKey::map(0, i)`; then `mark_dirty(epoch)` and, for an LPID page,
/// `marker` at `MARK`, the new epoch's mutation.
fn install_held<P: Primitives>(
    pool: &Pool<WbFile, P>,
    p: &Pin<'_, WbFile, P>,
    mut frame: ReserveFrame<'_, WbFile, P>,
    marker: u8,
) -> Result<(), StoreError> {
    let mut g = p.latch_exclusive()?;
    if !pool.needs_epoch_copy(&g)? {
        return Err(StoreError::Invalid(
            "the setup's page needs no epoch copy".to_string(),
        ));
    }
    let key = match g.key() {
        PageKey::Lpid(x) => ImageKey::Lpid(x),
        PageKey::MapLeaf(i) => ImageKey::map(0, i),
    };
    frame.bytes_mut().copy_from_slice(&g);
    frame.install(key, g.content_epoch())?;
    let e = pool.epoch()?;
    g.mark_dirty(e)?;
    if let PageKey::Lpid(_) = p.key() {
        *g.get_mut(MARK).ok_or_else(|| {
            StoreError::Invalid("a page shorter than the marker's byte".to_string())
        })? = marker;
    }
    Ok(())
}

/// What the floor variant's controller recorded before it judged.
#[derive(Debug)]
struct Floor {
    /// The four arrivals, in the order the controller waited for them.
    arrivals: [Option<Event>; 4],
    /// The highest count any task had reached when W3 had ended, before any
    /// release.
    before_release: Option<usize>,
    /// W1's, W2's and W3's calls, and C's.
    r_w1: Result<Result<(), StoreError>, String>,
    r_w2: Result<Result<(), StoreError>, String>,
    r_w3: Result<Result<(), StoreError>, String>,
    r_c: Result<Result<ImageMapRoot, StoreError>, String>,
}

/// The scenario of [`t_epoch_reserve_floor`] (card A-3c-C-E, Work 3; S-STORE
/// §5.6 "Reserve": "a reserve of exactly `threads + s + 1` frames, each
/// holding a claimable copy; `threads − 1` writers are each held by a hook
/// inside a claim, after it has latched the copy it claims and before it
/// releases it, and step 2 by a hook inside a copy's write, holding its `s`
/// frames; one more first touch completes within the step budget, and a hook
/// on the reserve's latches sees no thread hold two reserve frames' latches
/// at once. The hooks release no one until that first touch completes";
/// R-1-memory §4.3: `R_EPOCH ≥ threads + s + 1`, here 3 + 1 + 1 = 5 on this
/// code).
///
/// The setup makes index 0 the youngest copy: `R` frames are drawn and held,
/// then page 2's copy is installed at index 1, page 3's at index 2, MapLeaf
/// 5's at index 3 and MapLeaf 6's at index 4 (the first `R − 1` of that
/// list), and page 1's at index 0. So every dirty LPID page has a copy (D1
/// adopts nothing), and a copy that does not fit the reserve is a MapLeaf's,
/// which D1 never reads. The hook is installed after the setup, whose own
/// holds it does not see. W1's first touch of MapLeaf 2 and W2's of MapLeaf
/// 3 are held at `ClaimWrite` in frames `N + 1` and `N + 2`, C's checkpoint
/// at `Step2CopyWrite` in frame `N`; W3's first touch of MapLeaf 4 then
/// completes, its claim taking index 3. Mutant RESERVE-PER-THREAD-ONLY: `R`
/// is 3, W1, W2 and C hold all three reserve frames, and W3's draw and claim
/// find nothing and start again until `StepLimit`. Mutant CLAIM-DEPTH-TWO
/// (card A-7a): W3's `write_guard` claims a second copy, at reserve index 4,
/// while it holds index 3, and the count read before any release is not 1.
///
/// Card A-7a, Work 4: W1's, W2's and W3's first touches go through the
/// store's `write_guard` ([`wg_first_touch`]); the setup's stay S3's
/// ([`install_held`] installs copies at chosen indices, which `write_guard`
/// cannot).
fn floor<H: Harness>() -> Result<(), String> {
    const PAGES: [u64; 3] = [1, 2, 3];
    const LEAVES: [u64; 5] = [2, 3, 4, 5, 6];
    // `F` is 46, so `N` is 41 and `R` 5. A refusal and never a panic, since
    // this runs inside a model execution (S-STORE §15 SF-B9; verdict
    // A-3c-C-E, NIT-3).
    if min_f(3) != 46 {
        return Err(format!("F_min(3) is {}, not 46", min_f(3)));
    }
    let (file, pool) = ckpt_fixture::<H>(LPIDS, &PAGES, &LEAVES, false)?;
    let pool: Shared<H> = Arc::new(pool);
    let oracle = fixture_oracle(LPIDS, &PAGES, &LEAVES)?;
    let f_n = reserve_start(&pool)?;
    let r = u32::try_from(pool.reserve_frames().len())
        .map_err(|_| "the reserve's frame count is past u32")?;
    // The copies the setup installs at indices 1..R, in order: the first
    // `R − 1` of these, each at the index of its place.
    let order = [
        (lpid(2), 0xB2u8),
        (lpid(3), 0xB3),
        (mapleaf(5), 0),
        (mapleaf(6), 0),
    ];
    if r == 0 || usize::try_from(r - 1).unwrap_or(usize::MAX) > order.len() {
        return Err(format!(
            "the reserve holds {r} frames, and this fixture fills index 0 and at most {} more",
            order.len()
        ));
    }
    // Draw `R` frames and hold them all.
    let mut held: Vec<Option<ReserveFrame<'_, WbFile, H>>> = Vec::new();
    for i in 0..r {
        let frame = pool
            .reserve_draw()
            .map_err(said)?
            .ok_or("the reserve's draw found no free frame in the setup")?;
        if frame.index() != i {
            return Err(format!(
                "the setup's draw {} gave reserve index {}, not {i}",
                i + 1,
                frame.index()
            ));
        }
        held.push(Some(frame));
    }
    for (i, (key, marker)) in order
        .iter()
        .enumerate()
        .take(usize::try_from(r - 1).unwrap_or(0))
    {
        let p = pin(&pool, *key, &Hold::nothing()).map_err(said)?;
        let frame = held[i + 1]
            .take()
            .ok_or("the setup spent a drawn frame twice")?;
        install_held(&pool, &p, frame, *marker).map_err(said)?;
        drop(p);
    }
    // Then page 1's copy at index 0: the youngest.
    {
        let p = pin(&pool, lpid(1), &Hold::nothing()).map_err(said)?;
        let frame = held[0]
            .take()
            .ok_or("the setup spent a drawn frame twice")?;
        install_held(&pool, &p, frame, 0xB1).map_err(said)?;
        drop(p);
    }
    if held.iter().any(Option::is_some) {
        return Err("the setup left a drawn frame unspent".to_string());
    }
    // Index 0 is the youngest copy, index 1 the oldest, and the reserve is
    // full.
    copy_at(&pool, 0, ImageKey::Lpid(1), u64::from(r - 1))?;
    copy_at(&pool, 1, ImageKey::Lpid(2), 0)?;
    full(&pool, r)?;

    // The hook, after the setup.
    let highest: Arc<StdMutex<usize>> = Arc::new(StdMutex::new(0));
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(reserve_counter(pz.hook(), &highest)));
    pz.pause_at(ClaimWrite, lpid(2)).map_err(said)?;
    pz.pause_at(ClaimWrite, lpid(3)).map_err(said)?;
    pz.pause_at(Step2CopyWrite, lpid(1)).map_err(said)?;
    let mut problem = None;
    let mut arrivals = [None; 4];
    // W1: its first touch of MapLeaf 2 claims index 1, the oldest, and is
    // held inside the claim, after its latch and before its release.
    let w1 = spawn_as(&pz, "W1", {
        let pool = Arc::clone(&pool);
        move || wg_first_touch(&pool, mapleaf(2), 0)
    });
    if let Some(ev) = next(&pz, &mut problem) {
        arrivals[0] = Some(ev);
        if !arrived_at(&ev, ClaimWrite, lpid(2), reserve_frame(f_n, 1)) {
            problem = Some("W1's first event was not the one expected".to_string());
        }
    }
    let mut w2 = None;
    if problem.is_none() {
        // W2: the same, with MapLeaf 3 and index 2.
        w2 = Some(spawn_as(&pz, "W2", {
            let pool = Arc::clone(&pool);
            move || wg_first_touch(&pool, mapleaf(3), 0)
        }));
        if let Some(ev) = next(&pz, &mut problem) {
            arrivals[1] = Some(ev);
            if !arrived_at(&ev, ClaimWrite, lpid(3), reserve_frame(f_n, 2)) {
                problem = Some("W2's first event was not the one expected".to_string());
            }
        }
    }
    let mut c = None;
    if problem.is_none() {
        // C: D1 passed every frame; D2 holds index 0's latch, inside its
        // write of page 1's copy.
        c = Some(spawn_as(&pz, "C", {
            let pool = Arc::clone(&pool);
            move || s1_checkpoint(&pool)
        }));
        if let Some(ev) = next(&pz, &mut problem) {
            arrivals[2] = Some(ev);
            if !arrived_at(&ev, Step2CopyWrite, lpid(1), f_n) {
                problem = Some("C's first event was not the one expected".to_string());
            }
        }
    }
    let mut w3 = None;
    let mut before_release = None;
    if problem.is_none() {
        // W3: its first touch of MapLeaf 4 claims index 3, MapLeaf 5's copy,
        // and completes while the other three are held.
        w3 = Some(spawn_as(&pz, "W3", {
            let pool = Arc::clone(&pool);
            move || wg_first_touch(&pool, mapleaf(4), 0)
        }));
        if let Some(ev) = next(&pz, &mut problem) {
            arrivals[3] = Some(ev);
            if !ended(&ev, "W3") {
                problem = Some("W3's first event was not the one expected".to_string());
            }
        }
        if problem.is_none() {
            before_release = Some(*lock(&highest));
        }
    }
    // Release everything, join, and only then judge.
    pz.release_all().map_err(said)?;
    let seen = Floor {
        arrivals,
        before_release,
        r_w1: joined::<H, _>(Some(w1), "W1"),
        r_w2: joined::<H, _>(w2, "W2"),
        r_w3: joined::<H, _>(w3, "W3"),
        r_c: joined::<H, _>(c, "C"),
    };
    // The four arrivals as stated: W1 in frame `N + 1`, W2 in `N + 2`, C in
    // `N`, then W3's end.
    let want = [
        Event::Arrived(ClaimWrite, lpid(2), reserve_frame(f_n, 1)),
        Event::Arrived(ClaimWrite, lpid(3), reserve_frame(f_n, 2)),
        Event::Arrived(Step2CopyWrite, lpid(1), f_n),
        Event::Done("W3"),
    ];
    if seen.arrivals != [Some(want[0]), Some(want[1]), Some(want[2]), Some(want[3])] {
        return Err(format!(
            "the controller saw {:?}, not {want:?}",
            seen.arrivals
        ));
    }
    if let Some(problem) = problem {
        return Err(problem);
    }
    was_ok("W1's first touch", seen.r_w1?)?;
    was_ok("W2's first touch", seen.r_w2?)?;
    was_ok("W3's first touch", seen.r_w3?)?;
    let root = was_ok("C's checkpoint", seen.r_c?)?;
    // No task held two reserve frames' latches at once: before any release,
    // and through the checkpoint.
    if seen.before_release != Some(1) {
        return Err(format!(
            "the highest count of reserve latches one task held was {:?}, not 1",
            seen.before_release
        ));
    }
    let after = *lock(&highest);
    if after != 1 {
        return Err(format!(
            "the highest count of reserve latches one task held through the checkpoint was \
             {after}, not 1"
        ));
    }
    image_as_oracle(&file, &pool, &oracle, root)
}

/// `t_epoch_reserve_floor` (S-STORE §5.6 "Reserve" and §15 I-CKPT-AT-T: "a
/// reserve of exactly `threads + s + 1` frames, each a claimable copy,
/// `threads − 1` writers held inside claims and step 2 inside a copy's write;
/// one more first touch completes within the step budget, and no thread holds
/// two reserve frames' latches at once"). Mutant RESERVE-PER-THREAD-ONLY
/// fails it in every execution with `StepLimit` at W3.
#[test]
fn t_epoch_reserve_floor() {
    let report = check(bounds(0xA3CE_0004), floor::<Shuttle>)
        .map_err(|f| format!("t_epoch_reserve_floor: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

// ---------------------------------------------- card A-7a-F1's direct tests

/// A dirty eviction's entry set copies the victim's MapLeaf before it
/// changes the entry (verdict A-7a's follow-up A-7a-F1, (a); the map site:
/// `set_entry_locked`, reached from the eviction's E5). S-STORE §4.1 "Map
/// pages are mutated through `write_guard` like every other page (§5.6)";
/// §5.6 "When it copies": "It copies only if the frame's content epoch
/// `< e`, **and** that content is not yet at a slot the image map
/// references (the page is dirty with respect to image `k`)" and "A MapLeaf
/// whose content epoch is `e − 1` is copied at its first mutation in epoch
/// `e`, whether or not its frame is dirty and whatever slot it was loaded
/// from, unless the map phase has taken that content for image `e − 1`";
/// R-1-memory §4.3 item 3: "A dirty eviction sets its victim's map entry
/// through `write_guard` on the victim's MapLeaf". Page 1 is first touched
/// in epoch 2, through the store's `write_guard`, under a MapLeaf at
/// content epoch 1 that the map phase has not taken; no MapLeaf is
/// pre-touched. The eviction writes page 1 to a new home, then sets its
/// entry in MapLeaf 0: `write_guard` copies MapLeaf 0's content-epoch-1
/// bytes, the entry still naming page 1's old home, into a free reserve
/// frame, and only then is the entry moved. S1's checkpoint and S2's image
/// read: image 1 holds page 1 at its epoch-1 content, `0x11`, while the
/// pool answers the epoch-2 marker. Mutant COPY-AFTER-ENTRY (the copy made
/// after the entry changed): the copy then holds the new home, and image 1
/// reads `0xC1`.
#[test]
fn eviction_copies_the_mapleaf_before_the_entry_changes() {
    // A1: every page and every MapLeaf clean at content epoch 1, e = 2.
    let (file, pool, oracle, _f_n) = fixture::<StdPrimitives>(&[], &[]).unwrap();
    assert_eq!(pool.epoch().unwrap(), 2, "the fixture's flip");
    // A2: page 1's first touch in epoch 2, through the store's write_guard;
    // a clean LPID page is at its home, so no copy.
    wg_first_touch(&pool, lpid(1), 0xC1).unwrap();
    assert_eq!(
        pool.reserve_find(ImageKey::Lpid(1)).unwrap(),
        None,
        "a clean LPID page is at its home: no copy"
    );
    // A3, A4: the eviction, and the store unmarked.
    let outcome = wb_support::drive::evict(&pool, lpid(1)).unwrap();
    assert!(
        matches!(outcome, nucleus_store::buf::EvictOutcome::Obtained(_)),
        "the eviction of page 1 answered {outcome:?}"
    );
    drop(outcome);
    assert_eq!(
        pool.poison().class(),
        None,
        "the store is unmarked after the eviction"
    );
    // A5, A6: the entry set's copy of MapLeaf 0, at the epoch it preserves.
    let i = pool
        .reserve_find(ImageKey::map(0, 0))
        .unwrap()
        .expect("MapLeaf 0's epoch copy, which the eviction's entry set made");
    assert_eq!(
        pool.reserve_slot(i).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::map(0, 0),
            content_epoch: 1,
            seq: 0,
        },
        "the entry set copied MapLeaf 0 at content epoch 1"
    );
    // A7: S1's checkpoint.
    let root = s1_checkpoint(&pool).unwrap();
    // A8: S2's image, through the file. The kill.
    let read = s2_read_image(&file, root, &geom().unwrap()).unwrap();
    assert_eq!(
        read.markers.get(&1),
        Some(&0x11),
        "image 1's page 1 is its epoch-1 content, not the epoch-2 marker the \
         eviction wrote: the entry set copied MapLeaf 0 after it changed the entry \
         (COPY-AFTER-ENTRY)"
    );
    // A9: the oracle's whole image.
    image_as_oracle(&file, &pool, &oracle, root).unwrap();
    // A10: the pool answers epoch 2.
    assert_eq!(pin_read(&pool, lpid(1)).unwrap(), 0xC1, "page 1 in epoch 2");
    // A11.
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
}

/// `write_guard` answers `Invalid` on a freed page, and marks (verdict
/// A-7a's follow-up A-7a-F1; W4, `mark_dirty`). S-STORE §4.2 "Nothing
/// mutates a freed page."; §9.2 "How a poisoned store ends", items 1 and 2:
/// "The failing operation makes it before it releases its first latch, the
/// gate or a pin" and "every call into the store returns the error". Page 1
/// is freed by S3's `s3_free` after the flip; `mark_freed` leaves its frame
/// in the page table, clean and freed, and a pin of a resident frame is
/// granted without reading a reference. Holding its exclusive latch,
/// `write_guard` copies nothing (W2: a freed page is clean) and W4 refuses.
/// The caller sees the error, not only the mark; the mark is made while the
/// latch is held; the page and the reserve are as they were; the next
/// acquisition answers `Stopped`. Mutant W4-ERROR-IGNORED.
#[test]
fn wg_freed_page_answers_invalid() {
    // C1.
    let (_file, pool, _oracle, _f_n) = fixture::<StdPrimitives>(&[], &[]).unwrap();
    // C2: S3's free of page 1, after the flip; the entry it replaced is
    // discarded.
    let freed = wb_support::drive::s3_free(&pool, 1, 4);
    assert!(freed.is_ok(), "S3's free of page 1 answered {freed:?}");
    // C3: the freed frame, resident.
    let p = pin(&pool, lpid(1), &Hold::nothing()).unwrap();
    let mut g = p.latch_exclusive().unwrap();
    assert_eq!(
        (g.is_freed(), g.is_dirty(), g.content_epoch()),
        (true, false, 1),
        "page 1 after the free: freed, clean, at content epoch 1"
    );
    // C4.
    let before = pool.reserve_info().unwrap();
    // C5: W2 answers false, W4 refuses. The kill. The answer is matched,
    // never compared: `StoreError` has no `PartialEq`.
    let refused = pool.write_guard(&mut g, pool.epoch().unwrap());
    assert!(
        matches!(
            &refused,
            Err(StoreError::Invalid(m)) if m.contains("was freed and is never mutated again")
        ),
        "write_guard answered {refused:?}, not Invalid for a freed page: W4's error must \
         reach the caller (W4-ERROR-IGNORED)"
    );
    assert_eq!(
        refused.as_ref().err().map(|e| e.sqlstate()),
        Some(Sqlstate::InternalError),
        "{refused:?}"
    );
    // C6, C7, C8: under the page's latch, still held.
    assert_eq!(
        pool.poison().class(),
        Some(Sqlstate::InternalError),
        "the mark was made while the page's latch is held"
    );
    assert_eq!(
        (g.content_epoch(), g.is_dirty(), g.is_freed()),
        (1, false, true),
        "page 1 is as it was"
    );
    assert_eq!(
        pool.reserve_info().unwrap(),
        before,
        "the reserve is as it was"
    );
    // C9: the next acquisition.
    drop(g);
    drop(p);
    let later = pool.pin_page(lpid(1), &Hold::nothing()).map(|_| ());
    assert_stopped(
        "pin_page after the refused write_guard",
        &later,
        Sqlstate::InternalError,
    )
    .unwrap();
}

/// `write_guard` answers `Internal` where the copy's install refuses a
/// second epoch copy of a page (verdict A-7a's follow-up A-7a-F1; W3's
/// `install`). S-STORE §5.6 "Reserve": "The copy's install is under the
/// latch of the page it preserves."; `ReserveFrame::install`: "a page has
/// one epoch copy"; §9.2 items 1 and 2. Page 2's first touch in epoch 2
/// installs its content-epoch-1 copy by a draw, which lists no record. Two
/// flips with no step 2 between are allowed while nothing is listed, so `e`
/// is 3 with the list open for image 2 and that copy still indexed. Holding
/// page 2's exclusive latch, dirty at content epoch 2, `write_guard(&mut g,
/// 3)` draws a free frame, copies the bytes, and `install` refuses, since
/// the index holds `Lpid(2)`. The caller sees the error; the mark is made
/// while the latch is held; the page is not marked at `e`, since its copy
/// was not installed; the refused frame goes back as a dropped one does; the
/// next acquisition answers `Stopped`. Mutant INSTALL-ERROR-IGNORED.
#[test]
fn wg_second_copy_refusal_answers_internal() {
    // E1: page 2 dirty at content epoch 1, e = 2.
    let (_file, pool, _oracle, _f_n) = fixture::<StdPrimitives>(&[2], &[]).unwrap();
    // E2: W3 draws a free frame and installs page 2's copy at content
    // epoch 1.
    wg_first_touch(&pool, lpid(2), 0xC2).unwrap();
    // E3.
    let before = pool.reserve_info().unwrap();
    assert_eq!(
        before,
        ReserveInfo {
            frames: 5,
            free: 4,
            copies: 1,
            taken: 0,
            detached: 0,
        },
        "page 2's copy, from a free reserve frame"
    );
    // E4, E5, E6: the reachability's preconditions, each asserted.
    assert_eq!(
        pool.image_list_info().unwrap().records,
        0,
        "a draw's install lists no record"
    );
    assert_eq!(
        wb_support::drive::s1_flip(&pool).unwrap(),
        3,
        "nothing is listed between two flips"
    );
    assert_eq!(
        pool.image_list_info().unwrap().image,
        Some(2),
        "the list is open for image 2"
    );
    // E7.
    let p = pin(&pool, lpid(2), &Hold::nothing()).unwrap();
    let mut g = p.latch_exclusive().unwrap();
    assert_eq!(
        (g.content_epoch(), g.is_dirty()),
        (2, true),
        "page 2 before the call"
    );
    // E8: W2 answers true, W3's install refuses. The kill.
    let refused = pool.write_guard(&mut g, 3);
    assert!(
        matches!(
            &refused,
            Err(StoreError::Internal(m))
                if m.contains("an install of a second epoch copy of Lpid(2)")
        ),
        "write_guard answered {refused:?}, not Internal for install's refusal: the error \
         must reach the caller (INSTALL-ERROR-IGNORED)"
    );
    // E9, E10, E11, E12: under the page's latch, still held.
    assert_eq!(
        pool.poison().class(),
        Some(Sqlstate::InternalError),
        "the mark was made while the page's latch is held"
    );
    assert_eq!(
        (g.content_epoch(), g.is_dirty()),
        (2, true),
        "page 2 is not marked at e: its copy was not installed"
    );
    assert_eq!(
        pool.reserve_info().unwrap(),
        before,
        "the refused frame went back as a dropped one does"
    );
    assert_eq!(
        pool.reserve_slot(0).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(2),
            content_epoch: 1,
            seq: 0,
        },
        "the first copy, alone"
    );
    // E13: the next acquisition.
    drop(g);
    drop(p);
    let later = pool.pin_page(lpid(2), &Hold::nothing()).map(|_| ());
    assert_stopped(
        "pin_page after the refused write_guard",
        &later,
        Sqlstate::InternalError,
    )
    .unwrap();
}

/// `write_guard` answers `Internal` where the page's content epoch is above
/// the `e` its caller passes (verdict A-7a's follow-up A-7a-F1; W2,
/// `needs_copy`). `Pool::needs_copy`'s doc: "[`StoreError::Internal`] if it
/// is above `e`: engine damage"; S-STORE §9.2 items 1 and 2. Page 1's first
/// touch in epoch 2 leaves it dirty at content epoch 2. `Pool::write_guard`
/// takes `e` from its caller, so a caller that passes the epoch before, 1,
/// reaches the refusal with no seam. The caller sees the error; the mark is
/// made while the latch is held; the page is as it was and W3 never ran;
/// the next acquisition answers `Stopped`. The message is matched exactly,
/// so that an install refusal, also `Internal`, cannot stand in for this
/// one. Mutants DECISION-ERROR-IGNORED (W2's error dropped) and
/// CE-ABOVE-NOT-REFUSED (the refusal removed).
#[test]
fn wg_epoch_above_e_answers_internal() {
    // F1.
    let (_file, pool, _oracle, _f_n) = fixture::<StdPrimitives>(&[], &[]).unwrap();
    // F2: a clean page, so no copy; dirty at content epoch 2.
    wg_first_touch(&pool, lpid(1), 0xC1).unwrap();
    // F3.
    let before = pool.reserve_info().unwrap();
    let p = pin(&pool, lpid(1), &Hold::nothing()).unwrap();
    let mut g = p.latch_exclusive().unwrap();
    assert_eq!(
        (g.content_epoch(), g.is_dirty()),
        (2, true),
        "page 1 before the call"
    );
    // F4: the epoch before the page's. The kill.
    let stale = pool.epoch().unwrap() - 1;
    let refused = pool.write_guard(&mut g, stale);
    assert!(
        matches!(
            &refused,
            Err(StoreError::Internal(m))
                if m.as_str() == "a page's content epoch 2 is above the current epoch 1"
        ),
        "write_guard answered {refused:?}, not Internal for a content epoch above e: the \
         refusal must reach the caller (DECISION-ERROR-IGNORED, CE-ABOVE-NOT-REFUSED)"
    );
    // F5, F6, F7: under the page's latch, still held.
    assert_eq!(
        pool.poison().class(),
        Some(Sqlstate::InternalError),
        "the mark was made while the page's latch is held"
    );
    assert_eq!(
        (g.content_epoch(), g.is_dirty()),
        (2, true),
        "page 1 is as it was"
    );
    assert_eq!(
        pool.reserve_info().unwrap(),
        before,
        "W3 never ran: no frame was drawn"
    );
    // F8: the next acquisition.
    drop(g);
    drop(p);
    let later = pool.pin_page(lpid(1), &Hold::nothing()).map(|_| ());
    assert_stopped(
        "pin_page after the refused write_guard",
        &later,
        Sqlstate::InternalError,
    )
    .unwrap();
}
