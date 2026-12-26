//! Whom a poison mark reaches, whoever makes it (card A-4c-F1 with A-4c-F2;
//! S-STORE §9.2 items 3 and 4, §15 I-FAIL-STOP): "After making the mark, the
//! poisoner releases ... and **then** broadcasts to every wait queue".
//!
//! Each form keeps its sleeper asleep by a holder that lets go only once the
//! sleeper has returned, so nothing but a broadcast ends the wait, and a
//! broadcast that is missing is a deadlock the harness reports.
//!
//! - `drop_marks_reach_*`: a mark that a guard's `Drop` makes, which answers no
//!   error for another to broadcast for: each of the six places, and a map
//!   latch dropped by a panicking thread. Mutants DROP-SILENT-PIN,
//!   -RESERVATION, -DETACH, -FREE, -INFLIGHT, -LEAFPARENT,
//!   -LEAFPARENT-PANIC.
//! - `refusal_covers_silent_mark`: a mark whose maker never broadcasts is
//!   covered by the next refused call. Mutants REFUSED-NEVER,
//!   TOLD-WITHOUT-MARK.
//! - `told_race`: that mark made while another thread's walk is under way.
//!   Mutant TOLD-READ-LATE.
//! - `refused_calls_walk_once`: after one whole walk no refused call walks
//!   again; and `image_slot` and `set_slot_hook` tell the mark they make, and
//!   the memory report the one it meets. Mutants REFUSED-ALWAYS, TOLD-NEVER,
//!   REFUSED-NEVER, IMAGE-SLOT-SILENT, SLOT-HOOK-SILENT, PAGE-LEN-SILENT.
//! - `broadcast_reaches_ordinary`, `broadcast_reaches_plain_pool`,
//!   `broadcast_reaches_reserve`: a sleeper on the first and the last ordinary
//!   frame's latch with write-back, on every frame's without, and step 2
//!   asleep on a reserve frame's.
//!   Mutants WALK-SKIPS-LAST-ORDINARY, WALK-ONLY-IN-WB, WALK-MISSES-RESERVE.
//! - `broadcast_reaches_map_phase`: step 2's map phase asleep on the
//!   MapInner's latch that it takes for the last image's ref (card A-7b).
//!   Mutants IMAGE-REF-UNCHECKED, WALK-MISSES-CELLS.
//! - `broadcast_reaches_each_joiner`: a waiter of each of the two joiners outside
//!   the pool (card T-0). Mutant JOINER-SKIPPED, for each of the two.

use nucleus_store_testkit as harness;
mod wb_support;

use std::cell::Cell;
use std::sync::Arc;

use harness::{Bounds, EXHAUSTIVE, Explore, FLOOR_EXECUTIONS, Harness, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::buf::{
    CreateOutcome, FrameId, FrameState, HeldPage, Hold, HookPoint, Joiner, PageKey, PinOutcome,
    Pool, PoolConfig, Waiters,
};
use nucleus_store::page::Kind;
use nucleus_store::poison::{Poison, Sqlstate};
use nucleus_store::sync::{Condvar, Mutex};
use wb_support::ckpt::ckpt_fixture;
use wb_support::drive::{s3_make_mapleaf, s3_new_page};
use wb_support::file::WbFile;
use wb_support::model::{Event, ModelPauser};
use wb_support::{H_MIN_TEST, PS, said, wb_pool};

type Shared<H> = Arc<Pool<WbFile, H>>;

const NO_KEY: PageKey = PageKey::Lpid(0);

/// The page whose latch a sleeper waits for.
const L: PageKey = PageKey::Lpid(2);

/// Runs `body` 1,000 times by PCT, depth 3, from `seed`.
fn run(
    name: &str,
    seed: u64,
    body: impl Fn() -> Result<(), String> + Send + Sync + 'static,
) -> Result<(), String> {
    let bounds = Bounds {
        explore: Explore::Pct {
            seed,
            depth: 3,
            executions: FLOOR_EXECUTIONS,
        },
        max_steps: 400_000,
    };
    let report = check(bounds, body).map_err(|f| format!("{name}: {f}"))?;
    println!("{name}: {} executions", report.executions);
    Ok(())
}

fn require(holds: bool, what: impl Into<String>) -> Result<(), String> {
    if holds { Ok(()) } else { Err(what.into()) }
}

/// Whether `r` is the refusal of a store marked with XX000.
fn refused<T>(what: &str, r: Result<T, StoreError>) -> Result<(), String> {
    match r {
        Err(StoreError::Stopped(Sqlstate::InternalError)) => Ok(()),
        Err(e) => Err(format!("{what} ended with {e:?}, not the mark")),
        Ok(_) => Err(format!("{what} was granted on a marked store")),
    }
}

/// `key`'s page, pinned and latched exclusively.
fn held<H: Harness>(
    pool: &Pool<WbFile, H>,
    key: PageKey,
) -> Result<HeldPage<'_, WbFile, H>, String> {
    match pool.pin_page(key, &Hold::nothing()).map_err(said)? {
        PinOutcome::Pinned(p) => p.into_exclusive().map_err(said),
        PinOutcome::Unmapped => Err(format!("{key:?} is unmapped")),
    }
}

/// A thread asleep on `L`'s latch, which the caller holds: it answers once
/// the thread has reported its sleep, made under the latch's own mutex. The
/// pool's hook is `also`, after the pauser's.
fn sleeper<H: Harness>(
    pool: &Shared<H>,
    also: impl Fn(HookPoint, FrameId) + Send + Sync + 'static,
) -> Result<<H as Harness>::Handle<Result<(), StoreError>>, String> {
    let pz = Arc::new(ModelPauser::<H>::new());
    let seen = pz.hook();
    pool.set_hook(Some(Arc::new(move |point, key, frame| {
        seen(point, key, frame);
        also(point, frame);
    })));
    pz.report(HookPoint::LatchParked, L)?;
    let w = {
        let pool = Arc::clone(pool);
        H::spawn(move || match pool.pin_page(L, &Hold::nothing())? {
            PinOutcome::Pinned(p) => p.latch_shared().map(drop),
            PinOutcome::Unmapped => Err(StoreError::Invalid("L is unmapped".into())),
        })
    };
    match pz.next_event()? {
        Event::Seen(HookPoint::LatchParked, ..) => Ok(w),
        ev => Err(format!("the sleeper met {ev:?}")),
    }
}

// ------------------------------------------------------ marks made in a Drop

shuttle::thread_local! {
    /// Whether this task stands in for a panicking thread (card A-3c-C-E's
    /// panic probe, as `tests/fs_harness.rs` uses it).
    static PANICKING: Cell<bool> = const { Cell::new(false) };
}

/// The guard whose `Drop` makes the mark, and how it is broken first.
#[derive(Debug, Clone, Copy)]
enum Broken {
    /// A pin whose count is 0 already.
    Pin,
    /// A reserved frame that has a pin.
    Reservation,
    /// A drawn reserve frame that is out of use already: `DetachOnDrop` fails
    /// and `FreeOnDrop` does not.
    Detach,
    /// One made free between the two: `FreeOnDrop` alone fails.
    Free,
    /// A victim's write whose register entry is gone.
    InFlight,
    /// A map latch whose cell has a body.
    LeafParent,
    /// A sound map latch, dropped by a panicking thread.
    LeafParentPanic,
}

/// Break `what`'s guard and drop it. The caller of the one pool call this
/// makes with something at stake, the eviction, holds the gate, so that
/// call's own refusal broadcasts nothing.
fn break_and_drop<H: Harness>(pool: &Shared<H>, what: Broken) -> Result<(), StoreError> {
    let unmapped = || StoreError::Invalid("page 3 is unmapped".into());
    match what {
        Broken::Pin => {
            let PinOutcome::Pinned(p) = pool.pin_page(PageKey::Lpid(3), &Hold::nothing())? else {
                return Err(unmapped());
            };
            pool.force_pins(p.frame(), 0)?;
            drop(p);
        }
        Broken::Reservation => {
            let r = pool.reserve()?;
            pool.force_pins(r.frame(), 1)?;
            drop(r);
        }
        Broken::Detach | Broken::Free => {
            let Some(r) = pool.reserve_draw()? else {
                return Err(StoreError::Invalid("the reserve is empty".into()));
            };
            if matches!(what, Broken::Detach) {
                pool.force_reserve_slot(r.index(), true)?;
            }
            // `Free`'s own break is the hook's, at `ReserveUnlatched`.
            drop(r);
        }
        Broken::InFlight => {
            // The hook takes the entry out at `VictimWritten`.
            let gate = pool.gate_shared()?;
            let Some(f) = pool.frame_of(PageKey::Lpid(1))? else {
                return Err(StoreError::Invalid("page 1 is not resident".into()));
            };
            let _ = pool.evict_frame(f, &Hold::gated(&gate));
        }
        Broken::LeafParent => {
            let lp = pool.latch_leaf_parent(0)?;
            pool.fill_map_latch_for_tests(0)?;
            drop(lp);
        }
        Broken::LeafParentPanic => {
            let lp = pool.latch_leaf_parent(0)?;
            PANICKING.with(|on| on.set(true));
            drop(lp);
            PANICKING.with(|on| on.set(false));
        }
    }
    Ok(())
}

fn drop_marks<H: Harness>(what: Broken) -> Result<(), String> {
    // Page 1 is dirty at the content epoch before the current one, so its
    // eviction registers an in-flight write.
    let (_file, pool) = ckpt_fixture::<H>(4, &[1], &[], false)?;
    let pool = Arc::new(pool);
    let mine = held(&pool, L)?;
    let acts = Arc::downgrade(&pool);
    let w = sleeper(&pool, move |point, frame| {
        let Some(pool) = acts.upgrade() else { return };
        match (what, point) {
            (Broken::Free, HookPoint::ReserveUnlatched) => {
                let index = frame.0.saturating_sub(pool.reserve_frames().start);
                let _ = pool.force_reserve_slot(index, false);
            }
            (Broken::InFlight, HookPoint::VictimWritten) => {
                let _ = pool.image_list_probe().and_then(|l| l.deregister(frame));
            }
            _ => {}
        }
    })?;
    require(pool.poison().class().is_none(), "marked too early")?;
    break_and_drop(&pool, what).map_err(said)?;
    require(
        pool.poison().class() == Some(Sqlstate::InternalError),
        format!("{what:?}: the drop marked {:?}", pool.poison().class()),
    )?;
    refused("the sleeper", H::join(w)?)?;
    require(
        pool.broadcast_count() == 1,
        format!("{what:?}: {} broadcasts", pool.broadcast_count()),
    )?;
    drop(mine);
    Ok(())
}

/// One form of `drop_marks`. The probe is the whole process's and reads a
/// task's own cell, so every test of this file runs in the model.
fn reach(what: Broken, seed: u64) -> Result<(), String> {
    nucleus_store::poison::set_panic_probe_for_tests(Some(|| PANICKING.with(Cell::get)));
    run(&format!("drop_marks_reach {what:?}"), seed, move || {
        drop_marks::<Shuttle>(what)
    })
}

#[test]
fn drop_marks_reach_pin() {
    reach(Broken::Pin, 0xA4F1_0001).unwrap();
}

#[test]
fn drop_marks_reach_reservation() {
    reach(Broken::Reservation, 0xA4F1_0002).unwrap();
}

#[test]
fn drop_marks_reach_detach() {
    reach(Broken::Detach, 0xA4F1_0003).unwrap();
}

#[test]
fn drop_marks_reach_free() {
    reach(Broken::Free, 0xA4F1_0004).unwrap();
}

#[test]
fn drop_marks_reach_in_flight() {
    reach(Broken::InFlight, 0xA4F1_0005).unwrap();
}

#[test]
fn drop_marks_reach_leaf_parent() {
    reach(Broken::LeafParent, 0xA4F1_0006).unwrap();
}

#[test]
fn drop_marks_reach_leaf_parent_panic() {
    reach(Broken::LeafParentPanic, 0xA4F1_0007).unwrap();
}

// ------------------------------------------------------------ refused calls

/// A pool with page 2 resident, for a sleeper on its latch.
fn small<H: Harness>() -> Result<Shared<H>, String> {
    let (_file, pool) = wb_pool::<H>(18, 4, 600, 1, H_MIN_TEST)?;
    for _ in 0..2 {
        drop(s3_new_page(&pool, 7).map_err(said)?);
    }
    Ok(Arc::new(pool))
}

/// A broadcast on the sound store first, which says nothing of a later mark;
/// then a report asked for a frame that is not there, whose caller drops the
/// error it marked with; then any refused call.
fn silent_mark<H: Harness>() -> Result<(), String> {
    let pool = small::<H>()?;
    let mine = held(&pool, L)?;
    let w = sleeper(&pool, |_, _| {})?;
    pool.broadcast();
    require(
        pool.frame_info(FrameId(u32::MAX)).is_err() && pool.poison().class().is_some(),
        "a report of no frame did not mark",
    )?;
    refused("the pin", pool.pin_page(L, &Hold::nothing()))?;
    refused("the sleeper", H::join(w)?)?;
    drop(mine);
    Ok(())
}

#[test]
fn refusal_covers_silent_mark() {
    run(
        "refusal_covers_silent_mark",
        0xA4F1_0011,
        silent_mark::<Shuttle>,
    )
    .unwrap();
}

/// A walk begun on a sound store, and the silent mark made at any moment of
/// it: if the walk passed the sleeper's queue before the mark, the refused
/// call must walk again.
fn told<H: Harness>() -> Result<(), String> {
    let pool = small::<H>()?;
    let mine = held(&pool, L)?;
    let w = sleeper(&pool, |_, _| {})?;
    let walker = {
        let pool = Arc::clone(&pool);
        H::spawn(move || pool.broadcast())
    };
    pool.poison().mark(Sqlstate::InternalError);
    H::join(walker)?;
    refused("the pin", pool.pin_page(L, &Hold::nothing()))?;
    refused("the sleeper", H::join(w)?)?;
    drop(mine);
    Ok(())
}

#[test]
fn told_race() {
    run("told_race", 0xA4F1_0012, told::<Shuttle>).unwrap();
}

/// A refused call of each kind that broadcasts for itself.
type Call<H> = fn(&Pool<WbFile, H>) -> Result<(), StoreError>;

fn calls<H: Harness>() -> [(&'static str, Call<H>); 10] {
    [
        ("pin_page", |p| p.pin_page(L, &Hold::nothing()).map(|_| ())),
        ("reserve_with", |p| {
            p.reserve_with(&Hold::nothing()).map(|_| ())
        }),
        ("try_reserve_with", |p| {
            p.try_reserve_with(&Hold::nothing()).map(|_| ())
        }),
        ("evict_frame", |p| {
            p.evict_frame(FrameId(0), &Hold::nothing()).map(|_| ())
        }),
        ("entry_of", |p| p.entry_of(1).map(|_| ())),
        ("step2_data", |p| p.step2_data().map(|_| ())),
        ("step2_map", |p| p.step2_map().map(|_| ())),
        ("step2_free", |p| p.step2_free().map(|_| ())),
        ("a read", |p| BTree::at(p, 1).get(b"k").map(|_| ())),
        ("fail_stop", |p| {
            Err(p.fail_stop(StoreError::Stopped(Sqlstate::InternalError), ()))
        }),
    ]
}

/// One thread, so one schedule.
fn walk_once<H: Harness>() -> Result<(), String> {
    let walks = |pool: &Shared<H>, n: u64, what: &str| {
        let made = pool.broadcast_count();
        require(made == n, format!("{what}: {made} broadcasts, not {n}"))
    };
    for (what, call) in calls::<H>() {
        // A mark nobody broadcast for: the first refused call does, no other.
        let pool = small::<H>()?;
        pool.poison().mark(Sqlstate::InternalError);
        for _ in 0..3 {
            refused(what, call(&pool))?;
            walks(&pool, 1, what)?;
        }
    }
    // One whole walk: no refused call walks again, and an error of the
    // caller's own still does.
    let pool = small::<H>()?;
    let own = || StoreError::Internal("the test's own".into());
    let _ = pool.fail_stop(own(), ());
    walks(&pool, 1, "the poisoner")?;
    for (what, call) in calls::<H>() {
        refused(what, call(&pool))?;
        walks(&pool, 1, what)?;
    }
    let _ = pool.fail_stop(own(), ());
    walks(&pool, 2, "an own error is told again")?;
    // A diagnostic of the free set's that marks (the second gate's NIT-5).
    let pool = Arc::new(plain_pool::<H>()?);
    require(
        pool.image_slot(3).is_err() && pool.poison().class().is_some(),
        "image_slot did not mark a pool without write-back",
    )?;
    walks(&pool, 1, "image_slot")?;
    // And the slot hook's setter, which answers no error (A-4c-F1-F1).
    let pool = Arc::new(plain_pool::<H>()?);
    pool.set_slot_hook(None);
    require(
        pool.poison().class().is_some(),
        "set_slot_hook did not mark a pool without write-back",
    )?;
    walks(&pool, 1, "set_slot_hook")?;
    // The memory report, which answers no error: refused at a latch it would
    // have to wait for, it owes the silent mark its broadcast, once.
    let pool = small::<H>()?;
    let mine = held(&pool, L)?;
    pool.poison().mark(Sqlstate::InternalError);
    for _ in 0..2 {
        let _ = pool.footprint();
        walks(&pool, 1, "footprint")?;
    }
    drop(mine);
    Ok(())
}

#[test]
fn refused_calls_walk_once() {
    let one = Bounds {
        explore: EXHAUSTIVE.explore,
        max_steps: 400_000,
    };
    let report = check(one, walk_once::<Shuttle>).unwrap();
    println!("refused_calls_walk_once: {} executions", report.executions);
}

// ------------------------------------------------------------ every frame

/// The latch of each of `frames` held by the caller, and a thread behind each,
/// all asleep if `parked` (a pool without write-back reports no sleep, so
/// there the schedules find it); then the poison.
fn asleep_on<H: Harness>(pool: &Shared<H>, frames: &[u32], parked: bool) -> Result<(), String> {
    let mut holds = Vec::new();
    let mut keys = Vec::new();
    for f in frames.iter().copied().map(FrameId) {
        let info = pool.frame_info(f).map_err(said)?;
        require(
            info.state == FrameState::Resident,
            format!("{f:?} is {:?}", info.state),
        )?;
        let p = pool.pin_frame(f).map_err(said)?;
        let p = p.ok_or_else(|| format!("no pin on {f:?}"))?;
        keys.push(p.key());
        holds.push(p.into_exclusive().map_err(said)?);
    }
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    for &key in &keys {
        pz.report(HookPoint::LatchParked, key)?;
    }
    let sleepers: Vec<_> = frames
        .iter()
        .map(|&f| {
            let pool = Arc::clone(pool);
            H::spawn(move || {
                let gone = || StoreError::Internal("the frame lost its page".into());
                let pin = pool.pin_frame(FrameId(f))?.ok_or_else(gone)?;
                pin.latch_shared().map(drop)
            })
        })
        .collect();
    for _ in keys.iter().filter(|_| parked) {
        let ev = pz.next_event()?;
        require(
            matches!(ev, Event::Seen(HookPoint::LatchParked, ..)),
            format!("a sleeper met {ev:?}"),
        )?;
    }
    let _ = pool.fail_stop(StoreError::Internal("the test's own".into()), ());
    for w in sleepers {
        refused("a sleeper", H::join(w)?)?;
    }
    drop(holds);
    Ok(())
}

fn ordinary<H: Harness>() -> Result<(), String> {
    let (_file, pool) = wb_pool::<H>(18, 4, 600, 1, H_MIN_TEST)?;
    let ordinary = pool.reserve_frames().start;
    require(ordinary < pool.frames(), "the pool has no reserve")?;
    // Pages until one frame is left, then MapLeafs, which take one each. A
    // pin on each keeps it from eviction.
    let mut pins = Vec::new();
    let mut leaf = 40;
    loop {
        match pool.stats().map_err(said)?.free {
            0 => break,
            1 => {
                s3_make_mapleaf(&pool, leaf).map_err(said)?;
                leaf += 1;
            }
            _ => pins.push(s3_new_page(&pool, 7).map_err(said)?.1),
        }
    }
    drop(pins);
    let last = ordinary.checked_sub(1).ok_or("no ordinary frame")?;
    asleep_on(&Arc::new(pool), &[0, last], true)
}

#[test]
fn broadcast_reaches_ordinary() {
    run(
        "broadcast_reaches_ordinary",
        0xA4F2_0001,
        ordinary::<Shuttle>,
    )
    .unwrap();
}

/// A pool without write-back, a page in each of its three frames.
fn plain_pool<H: Harness>() -> Result<Pool<WbFile, H>, String> {
    let cfg = PoolConfig {
        frames: 3,
        page_size: PS,
        callers: 4,
    };
    let file = Arc::new(WbFile::new().map_err(said)?);
    let pool = Pool::<WbFile, H>::new_with_below_minimum_for_tests(file, cfg).map_err(said)?;
    for x in 1..=3 {
        let res = pool.reserve().map_err(said)?;
        let made = pool
            .create(res, PageKey::Lpid(x), Kind::Leaf, 1)
            .map_err(said)?;
        require(
            matches!(made, CreateOutcome::Created(_)),
            "a fresh page had a frame",
        )?;
    }
    Ok(pool)
}

fn plain<H: Harness>() -> Result<(), String> {
    asleep_on(&Arc::new(plain_pool::<H>()?), &[0, 1, 2], false)
}

#[test]
fn broadcast_reaches_plain_pool() {
    run(
        "broadcast_reaches_plain_pool",
        0xA4F2_0002,
        plain::<Shuttle>,
    )
    .unwrap();
}

/// Step 2 asleep on a free reserve frame's latch, which the caller drew (the
/// gate of A-4c's `own_reserve_wait`).
fn reserve<H: Harness>() -> Result<(), String> {
    let (_file, pool) = ckpt_fixture::<H>(4, &[], &[], false)?;
    let pool = Arc::new(pool);
    let drawn = pool
        .reserve_draw()
        .map_err(said)?
        .ok_or("no reserve frame")?;
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(HookPoint::LatchParked, NO_KEY)?;
    let w = {
        let pool = Arc::clone(&pool);
        H::spawn(move || pool.step2_data().map(|_| ()))
    };
    let ev = pz.next_event()?;
    require(
        matches!(ev, Event::Seen(HookPoint::LatchParked, _, f) if f == drawn.frame()),
        format!("step 2 met {ev:?}, not {:?}'s latch", drawn.frame()),
    )?;
    let _ = pool.fail_stop(StoreError::Internal("the test's own".into()), ());
    refused("step 2", H::join(w)?)?;
    drop(drawn);
    Ok(())
}

#[test]
fn broadcast_reaches_reserve() {
    run("broadcast_reaches_reserve", 0xA4F2_0003, reserve::<Shuttle>).unwrap();
}

/// The map phase asleep on the latch of MapLeaf 1's MapInner, which it takes
/// for the MapLeaf's page in the last image, once it has the MapLeaf's content
/// (the second gate of A-4c's `image_ref_stop`). MapLeaf 1 is dirty at the
/// flip and page 6's entry in it changes after: its content is the reserve's
/// copy or the frame's, so the phase is met where it returns either. A clean
/// MapLeaf's would come from its slot (card A-7b-F1), past both points.
fn map_phase<H: Harness>() -> Result<(), String> {
    let (_file, pool) = ckpt_fixture::<H>(31, &[6], &[1], false)?;
    let pool = Arc::new(pool);
    let leaf = PageKey::MapLeaf(1);
    let taken = [HookPoint::MapReturned, HookPoint::MapFrameUnlatched];
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    for point in taken {
        pz.pause_at(point, leaf)?;
    }
    let w = {
        let pool = Arc::clone(&pool);
        H::spawn(move || {
            pool.step2_data()?;
            pool.step2_map().map(drop)
        })
    };
    let ev = pz.next_event()?;
    require(
        matches!(ev, Event::Arrived(point, _, _) if taken.contains(&point)),
        format!("the map phase met {ev:?}"),
    )?;
    let inner = pool.latch_leaf_parent(1).map_err(said)?;
    pz.report(HookPoint::MapLatchParked, leaf)?;
    pz.release_all()?;
    let ev = pz.next_event()?;
    require(
        matches!(ev, Event::Seen(HookPoint::MapLatchParked, ..)),
        format!("the map phase met {ev:?}, not the MapInner's latch"),
    )?;
    let _ = pool.fail_stop(StoreError::Internal("the test's own".into()), ());
    refused("the map phase", H::join(w)?)?;
    drop(inner);
    Ok(())
}

#[test]
fn broadcast_reaches_map_phase() {
    run(
        "broadcast_reaches_map_phase",
        0xA4F2_0004,
        map_phase::<Shuttle>,
    )
    .unwrap();
}

// -------------------------------------------------- the joiners of the broadcast

/// A wait queue outside the pool. Nothing but the broadcast ever ends a wait there.
struct Queue<H: Harness> {
    mark: Arc<Poison<H>>,
    asleep: Mutex<H, u32>,
    woken: Condvar<H>,
}

impl<H: Harness> Queue<H> {
    fn wait(&self) -> Result<(), StoreError> {
        let mut asleep = self.asleep.lock()?;
        *asleep += 1;
        loop {
            self.mark.check()?;
            asleep = self.woken.wait(asleep)?;
        }
    }
}

impl<H: Harness> Waiters for Queue<H> {
    fn wake(&self) {
        self.woken.notify_all_under(&self.asleep);
    }
}

/// A waiter of each joiner, which sleeps before the poison or races it.
fn joiners<H: Harness>() -> Result<(), String> {
    let pool = Arc::new(plain_pool::<H>()?);
    let queue = || {
        Arc::new(Queue::<H> {
            mark: Arc::clone(pool.poison()),
            asleep: Mutex::new(0),
            woken: Condvar::new(),
        })
    };
    let mut waiters = Vec::new();
    for who in [Joiner::Txn, Joiner::Wal] {
        let q = queue();
        pool.join_broadcast(who, Arc::clone(&q) as Arc<dyn Waiters>)
            .map_err(said)?;
        let again = pool.join_broadcast(who, queue());
        require(
            matches!(again, Err(StoreError::Invalid(_))),
            format!("{who:?} joined twice"),
        )?;
        waiters.push((who, H::spawn(move || q.wait())));
    }
    let _ = pool.fail_stop(StoreError::Internal("the test's own".into()), ());
    for (who, w) in waiters {
        refused(&format!("{who:?}'s waiter"), H::join(w)?)?;
    }
    Ok(())
}

#[test]
fn broadcast_reaches_each_joiner() {
    run(
        "broadcast_reaches_each_joiner",
        0xA4F2_0005,
        joiners::<Shuttle>,
    )
    .unwrap();
}
