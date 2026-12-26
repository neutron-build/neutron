//! Card A-3c-B's fail-stop tests under A-4c0's interleaving harness (Work
//! 15.3; S-STORE §15 I-FAIL-STOP, §9.2 items 1–5, and follow-ups A-3a-F3,
//! A-3b-F5 and A-3c-F4): `t_poison_before_unlatch`'s main form, every wait of
//! `buf` ending on the mark, `t_poison_wakeup_race`'s flip-waiter variant,
//! the mutex clause's pool-wait form without a panic, and the re-tests and
//! wake-ups of the gate's and the map latch's waits.
//!
//! Every test is a scenario generic over `H: Harness`, run through `check`
//! under `Explore::Pct { seed, depth: 3, executions: 1000 }` with a step
//! budget of 200,000 (the harness's floor), the seed its own. The body builds
//! its fixture inside each execution, on the model checker's backend, so the
//! harness runs the pool's own code: the page table's mutex and its two
//! condition variables, the gate, the map's latches, the free-set lock and
//! the mark's atomics. A pass needs every execution to pass and end within
//! the budget; a `Failure` of any class fails the test, `Deadlock` and
//! `StepLimit` included.
//!
//! Each scenario is a controller: it records what each thread reports, lets
//! every thread end, and only then judges. A report is an event of A-3c's
//! `ModelPauser`: a hook's `Arrived` or `Seen`, or `Done(name)`. A name
//! reaches the controller as `Done(name)`, since `ModelPauser::Event` has no
//! other form that carries one: `wb_support::fail`'s `hold_here` and
//! `PauseOnDrop` tell a name, and the card's `Arrived(name)` is that event
//! here. Every wait of the controller is on an event a hook or a thread
//! sends; every bound is a count.
//!
//! No test here panics under the harness (Notes SF-B9): the mutex clause runs
//! on `TablePoison`, the panic-free seam of `wb_support/fail.rs`, whose
//! `Harness` implementation is in this file, the one test binary that
//! includes the harness.
//!
//! Card A-3c-C-E adds (Work 6, Work 7 and Work 9; verdict A-3c-B's follow-up
//! A-3c-B-F2, items 1, 2 and 4): `poison_wait_map_latch_deep`, a map-latch
//! waiter on a MapInner past the node list's index 0; the six `panic_guard_*`
//! tests, the panic protocol one guard at a time, through the `test-hooks`
//! probe of `poison.rs` that stands in for a panic (no test panics: a task
//! sets its own flag immediately before one guard drops and clears it after,
//! and `poison::thread_panicking` answers `true` on that task only); and an
//! assertion in `poison_wait_load` that the load wait's exit on the mark
//! lowers its count.
//!
//! Mutants: POISON-AFTER-UNLATCH (`t_poison_before_unlatch`); POISON-LOST-
//! WAKEUP in its five wait forms, BROADCAST-SKIPS-TABLE / -UNHELD / -GATE /
//! -MAPLATCH, FLIP-WAITER-UNWOKEN and FLIP-WAIT-NO-MARK (`poison_wait_*`);
//! FLIP-WAITER-UNWOKEN's run (`t_poison_wakeup_race_flip`, ESCALATE E-1);
//! BROADCAST-SKIPS-POISONED and DROP-POISON-SILENT (`poison_mutex_waiters`);
//! GATE-SHARED-NO-RETEST, GATE-EXCL-NO-RETEST, GATEHOLD-NO-NOTIFY and
//! FLIPGUARD-NO-NOTIFY (`gate_wait_wakeups`); MAPLATCH-NO-RETEST,
//! MAPLATCH-UNCOUNTED, MAPLATCH-NO-NOTIFY and MAPLATCH-NOTIFY-PAST-ONE
//! (`map_latch_wakeups`). Card A-3c-C-E's: BROADCAST-FIRST-CELL-ONLY
//! (`poison_wait_map_latch_deep`); PANIC-NO-MARK-latch and
//! PANIC-NO-BROADCAST-latch (`panic_guard_exclusive_latch`); PANIC-GATEHOLD
//! and its halves (`panic_guard_gate_hold`); PANIC-FLIPGUARD and its halves
//! (`panic_guard_flip`); PANIC-LEAFPARENT (`panic_guard_map_latch`);
//! PANIC-PIN-WITH-TABLE (`panic_guard_pin`) and
//! PANIC-RESERVATION-WITH-TABLE (`panic_guard_reservation`), the joint forms
//! of the rows that `Pin::drop`'s and `FrameReservation::drop`'s own lines
//! are masked by `TableGuard`'s protocol; LOAD-WAIT-STOP-NO-LOWER
//! (`poison_wait_load`).
//!
//! Card A-4c adds the frame latch's forms: `poison_wait_latch` (the waiter
//! parked, by the hook in the latch's wait, before the mark; mutants
//! WAIT-NO-MARK-LATCH, BROADCAST-SKIPS-LATCH, BROADCAST-FIRST-LATCH) and
//! `t_poison_wakeup_race`'s latch and gate forms, in which nothing orders the
//! waiter against the poisoner (BROADCAST-BEFORE-MARK).
//!
//! Card A-4c-F1-F2 adds that race's other four forms, `_load`, `_settled`,
//! `_unheld` and `_map_latch`: the mark's test and the sleep lie under one
//! hold of the queue's mutex (LOAD-, SETTLED-, UNHELD- and
//! CELL-MARK-OUTSIDE).

mod harness;
mod wb_support;

use std::cell::Cell;
use std::sync::Arc;

use harness::{Bounds, Explore, Harness, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::buf::{
    Fault, FaultPoint, FrameId, Hold, Hook, HookPoint, PageKey, Pin, PinOutcome, Pool,
};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::{Condvar, Mutex};
use wb_support::drive::{evict_out, s1_flip, s3_make_mapleaf, s3_new_page};
use wb_support::fail::{
    Holds, PauseOnDrop, RELEASED, TablePoison, Tell, assert_stopped, class_of, hold_here,
};
use wb_support::file::WbFile;
use wb_support::model::{Event, ModelPauser};
use wb_support::{H_MIN_TEST, MARK, PS, min_f, pin, said, wb_pool};

use HookPoint::{
    GateExclusiveWaiting, GateParked, LatchParked, LoadParked, LoadPublished, LoadWaiting,
    MapLatchParked, MapLatchWaiting, MissReserved, Restarting, UnpinParked, UnpinWait,
};
use Sqlstate::{DataCorrupted, InternalError};

/// The byte of a half-done change (card A-3c-B, Work 15).
const HALF: u8 = 0x5A;

/// `X`'s marker in `t_poison_before_unlatch`, and page `L`'s in
/// `t_poison_wakeup_race_flip` (A-3c's `0x11`).
const M_X: u8 = 0x11;

/// `L`'s marker in `poison_wait_gate_shared`.
const M_L: u8 = 0x41;

/// The step budget of every test (card A-3c-B, Work 15.3).
const MAX_STEPS: usize = 200_000;

/// The executions of every test: the harness's floor.
const EXECUTIONS: usize = 1000;

/// The key with no page: what a hook for no page fires with.
const NO_KEY: PageKey = PageKey::Lpid(0);

/// The frame a shared gate wait's park report carries.
const SHARED_WAIT: FrameId = FrameId(0);

/// The frame an exclusive gate wait's park report carries.
const EXCLUSIVE_WAIT: FrameId = FrameId(1);

/// A bound on the events a controller reads past the ones it names: a count.
const BOUND: usize = 64;

/// The fanout of every fixture.
const FANOUT: u64 = 4;

/// The page file's slot count of every fixture.
const SLOTS: u64 = 600;

/// The last page of the pinned fixtures: LPIDs 1..=30 lie under MapLeafs
/// 0..=7.
const PAGES: u64 = 30;

/// The last MapLeaf the pinned fixtures pin. `PAGES` need MapLeafs 0..=7;
/// 8, 9 and 10 are made for the three frames left, so 30 pages and 11
/// MapLeafs fill the 41 ordinary frames of a pool of 46 (card A-3c-C, Work
/// 10: its other 5 frames are the epoch-copy reserve's; card A-3c's fixture
/// had 35 pages and MapLeafs 9 and 10 for 46 frames).
const LAST_LEAF: u64 = 10;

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
            depth: 3,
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

/// A tell through the pauser: `Done(name)`.
fn teller<H: Harness>(pz: &Arc<ModelPauser<H>>) -> Tell {
    let pz = Arc::clone(pz);
    Arc::new(move |name| pz.done(name))
}

/// Whether `e` is `Arrived(point, key, _)`.
fn arrived(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Arrived(p, k, _) if *p == point && *k == key)
}

/// Whether `e` is `Seen(point, key, _)`.
fn seen(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Seen(p, k, _) if *p == point && *k == key)
}

/// Whether `e` is a gate park report with `frame`.
fn gate_parked(e: &Event, frame: FrameId) -> bool {
    matches!(e, Event::Seen(p, _, f) if *p == GateParked && *f == frame)
}

/// Whether `e` is `Done(name)` for one of `names`.
fn ended(e: &Event, names: &[&'static str]) -> bool {
    matches!(e, Event::Done(n) if names.contains(n))
}

/// A refusal of the test's own, in the form an `Invalid` error takes.
fn invalid(what: &str) -> StoreError {
    StoreError::Invalid(what.to_string())
}

/// The card's "poison" (Work 15): S3's stand-in, whose operation holds
/// nothing when it fails, so its class is `DataCorrupted`. The error it was
/// given, which the caller checks.
fn poison<H: Harness>(pool: &Shared<H>) -> StoreError {
    pool.fail_stop(
        StoreError::Corrupt("S3: a stand-in gated operation".into()),
        (),
    )
}

/// Read a pinned page's marker under the shared latch.
fn marker_of<H: Harness>(p: &Pin<'_, WbFile, H>) -> Result<u8, StoreError> {
    let g = p.latch_shared()?;
    g.get(MARK)
        .copied()
        .ok_or_else(|| invalid("a page shorter than the marker's byte"))
}

/// Pin `key` through the pool under `hold` and read its marker:
/// `Ok(Some(marker))` when pinned, `Ok(None)` when `key` is unmapped, the
/// error otherwise.
fn read_key<H: Harness>(
    pool: &Shared<H>,
    key: PageKey,
    hold: &Hold<'_, '_, WbFile, H>,
) -> Result<Option<u8>, StoreError> {
    match pool.pin_page(key, hold)? {
        PinOutcome::Pinned(p) => marker_of(&p).map(Some),
        PinOutcome::Unmapped => Ok(None),
    }
}

/// A write-back pool of `frames` frames at the lowered height floor, epoch 1.
fn open_pool<H: Harness>(frames: u32) -> Result<Shared<H>, String> {
    let (_file, pool) = wb_pool::<H>(frames, FANOUT, SLOTS, 1, H_MIN_TEST)?;
    Ok(Arc::new(pool))
}

// ------------------------------------------------------ t_poison_before_unlatch

/// `t_poison_before_unlatch` (seed `0xA3CB_0001`; the main form: "a stand-in
/// failing gated operation; the evictor's `try_latch`"). Mutant
/// POISON-AFTER-UNLATCH (the held guards drop before the mark): at
/// `Done("released")` no mark is made, so E evicts `X`, which is dirty, and
/// writes it with `HALF`, and R reads `HALF`; it fails in every execution at
/// E's answer and the write log.
#[test]
fn t_poison_before_unlatch() {
    let report = check(bounds(0xA3CB_0001), before_unlatch::<Shuttle>)
        .map_err(|f| format!("t_poison_before_unlatch: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`t_poison_before_unlatch`]: `n` 3, `F` 46, fanout 4,
/// `slot_count` 600, epoch 1. Page `X` = LPID 1 by `s3_new_page` (marker
/// `M_X`), dropped, evicted to `s1`; MapLeaf 0 resident.
fn before_unlatch<H: Harness>() -> Result<(), String> {
    assert_eq!(min_f(3), 46);
    let (file, pool) = wb_pool::<H>(46, FANOUT, SLOTS, 1, H_MIN_TEST)?;
    let pool: Shared<H> = Arc::new(pool);
    let (x, p) = s3_new_page(&*pool, M_X).map_err(said)?;
    if x != 1 {
        return Err(format!("X is LPID {x}, not 1"));
    }
    drop(p);
    evict_out(&pool, lpid(1)).map_err(said)?;
    let writes = file.writes().len();
    if pool.frame_of(lpid(1)).map_err(said)?.is_some() {
        return Err("X is resident after its eviction".to_string());
    }
    let key = lpid(1);
    let pz = Arc::new(ModelPauser::<H>::new());
    let holds = Arc::new(Holds::<H>::new());
    // S: the stand-in, S3's gated operation made to fail with XX001. Its
    // half-done change is made under X's exclusive latch and the gate; it
    // fails through the pool's own fail-stop code, which owns the latch, the
    // pin and the gate, and parks S once they are gone.
    let s = {
        let pool = Arc::clone(&pool);
        let holds = Arc::clone(&holds);
        let tell = teller(&pz);
        let pz = Arc::clone(&pz);
        H::spawn(move || -> Result<(), StoreError> {
            let _done = DoneOnDrop { pz, name: "S" };
            let g = pool.gate_shared()?;
            let p = match pool.pin_page(key, &Hold::gated(&g))? {
                PinOutcome::Pinned(p) => p,
                PinOutcome::Unmapped => return Err(invalid("S found X unmapped")),
            };
            let mut hp = p.into_exclusive()?;
            hp.mark_dirty(g.epoch())?;
            match hp.get_mut(MARK) {
                Some(at) => *at = HALF,
                None => return Err(invalid("a page shorter than the marker's byte")),
            }
            Err(pool.fail_stop(
                StoreError::Corrupt("S3: stand-in failure".into()),
                (hp, g, PauseOnDrop::new(holds, tell)),
            ))
        })
    };
    // Done("released"): S has released X's latch, X's pin and the gate, and
    // has made the mark; S holds nothing of the store.
    let ev = pz.next_event()?;
    if ev != Event::Done(RELEASED) {
        return Err(format!(
            "S's first event was {ev:?}, not Done(\"{RELEASED}\")"
        ));
    }
    // X is resident again: S's pin loaded it.
    let f_x = pool
        .frame_of(lpid(1))
        .map_err(said)?
        .ok_or("X is not resident after S's pin")?;
    // E: the evictor's try_latch.
    let r_e = {
        let pool = Arc::clone(&pool);
        H::join(spawn_as(&pz, "E", move || {
            pool.evict_frame(f_x, &Hold::nothing()).map(|_| ())
        }))
        .map_err(said)?
    };
    // R: a reader.
    let r_r = {
        let pool = Arc::clone(&pool);
        H::join(spawn_as(&pz, "R", move || {
            read_key(&pool, key, &Hold::nothing())?.ok_or_else(|| invalid("R found X unmapped"))
        }))
        .map_err(said)?
    };
    holds.release(RELEASED).map_err(said)?;
    let r_s = H::join(s).map_err(said)?;
    assert_stopped("E", &r_e, DataCorrupted)?;
    assert_stopped("R", &r_r, DataCorrupted)?;
    let after = file.writes().len();
    if after != writes {
        return Err(format!(
            "{} page writes came after the setup",
            after - writes
        ));
    }
    match r_s {
        Err(StoreError::Corrupt(_)) => (),
        other => return Err(format!("S returned {other:?}, not Corrupt")),
    }
    let class = pool.poison().class();
    if class != Some(DataCorrupted) {
        return Err(format!("the class is {class:?}, not DataCorrupted"));
    }
    Ok(())
}

// ----------------------------------------------------------------- the waits

/// The fixture of the load and settled waits (card A-3c-B, Work 15.3: "the
/// load, settled and unpin waits `n` 3, `F` 46`"): page `L` = LPID 1
/// (marker `M_X`) by `s3_new_page`, its pin dropped, evicted: it is not
/// resident and it is mapped, so a pin of it loads it. LPID 2 is never
/// allocated: the settled wait's `K`.
fn load_fixture<H: Harness>() -> Result<Shared<H>, String> {
    let pool = open_pool::<H>(46)?;
    let (x, p) = s3_new_page(&*pool, M_X).map_err(said)?;
    if x != 1 {
        return Err(format!("page L got LPID {x}"));
    }
    drop(p);
    evict_out(&pool, lpid(1)).map_err(said)?;
    if pool.frame_of(lpid(1)).map_err(said)?.is_some() {
        return Err("LPID 1 is resident after its eviction".to_string());
    }
    Ok(pool)
}

/// `poison_wait_load` (seed `0xA3CB_0101`; §9.2 item 3): a waiter parked in
/// the load wait ends on the mark. Mutants WAIT-NO-MARK-LOAD and
/// BROADCAST-SKIPS-TABLE: `Deadlock` in every execution (`Done("W")` never
/// comes while T1 is paused).
#[test]
fn poison_wait_load() {
    let report = check(bounds(0xA3CB_0101), wait_load::<Shuttle>)
        .map_err(|f| format!("poison_wait_load: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`poison_wait_load`].
fn wait_load<H: Harness>() -> Result<(), String> {
    let pool = load_fixture::<H>()?;
    let l = lpid(1);
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(LoadPublished, l)?;
    pz.report(LoadParked, l)?;
    // T1 holds its count on L's Loading frame; no latch, no gate, no mutex.
    let t1 = spawn_as(&pz, "T1", {
        let pool = Arc::clone(&pool);
        move || pool.pin_page(l, &Hold::nothing()).map(|_| ())
    });
    let ev = pz.next_event()?;
    if !arrived(&ev, LoadPublished, l) {
        return Err(format!(
            "T1's first event was {ev:?}, not Arrived(LoadPublished)"
        ));
    }
    // Card A-3c-C-E, Work 9: L's `Loading` frame, whose count is read after
    // the joins.
    let f = match ev {
        Event::Arrived(_, _, f) => f,
        _ => FrameId(u32::MAX),
    };
    // W: its count on L's Loading frame, parked in the load wait.
    let w = spawn_as(&pz, "W", {
        let pool = Arc::clone(&pool);
        move || pool.pin_page(l, &Hold::nothing()).map(|_| ())
    });
    let ev = pz.next_event()?;
    if !seen(&ev, LoadParked, l) {
        return Err(format!(
            "W's first event was {ev:?}, not its park report LoadParked"
        ));
    }
    // The controller poisons, holding nothing: W must return before T1 is
    // released.
    if !matches!(poison(&pool), StoreError::Corrupt(_)) {
        return Err("the stand-in's error is not Corrupt".to_string());
    }
    let ev = pz.next_event()?;
    if ev != Event::Done("W") {
        return Err(format!(
            "after the mark the next event was {ev:?}, not Done(\"W\")"
        ));
    }
    let r_w = H::join(w).map_err(said)?;
    assert_stopped("W", &r_w, DataCorrupted)?;
    // T1 is released: its load stops at its next check with Stopped, and
    // its cleanup leaves `frame_of(L)` `None`.
    pz.release(LoadPublished, l)?;
    let r_t1 = H::join(t1).map_err(said)?;
    assert_stopped("T1", &r_t1, DataCorrupted)?;
    if pool.frame_of(l).map_err(said)?.is_some() {
        return Err("L's frame is still in the page table".to_string());
    }
    // Card A-3c-C-E, Work 9 (verdict A-3c-B's OWN-8): the load wait's exit
    // on the mark lowered W's count, and T1's cleanup its own, so L's old
    // frame counts none. Mutant LOAD-WAIT-STOP-NO-LOWER.
    let info = pool.frame_info(f).map_err(said)?;
    if info.pins != 0 {
        return Err(format!(
            "L's old frame {f:?} counts {} pin(s) after the joins, where the load wait's exit \
             lowers its own",
            info.pins
        ));
    }
    Ok(())
}

/// `poison_wait_settled` (seed `0xA3CB_0102`): a waiter parked in
/// `wait_settled` ends on the mark. Mutants WAIT-NO-MARK-SETTLED and
/// BROADCAST-SKIPS-TABLE: `Deadlock` in every execution.
#[test]
fn poison_wait_settled() {
    let report = check(bounds(0xA3CB_0102), wait_settled::<Shuttle>)
        .map_err(|f| format!("poison_wait_settled: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`poison_wait_settled`]: `K` = LPID 2, an LPID never
/// allocated (card A-3c-B, Work 15.3: "`K` an LPID never allocated"; the
/// load fixture allocates LPID 1 only). T1's pin of it publishes a
/// `Loading` frame for it at P4, before its load reads the map and finds no
/// entry, so T1 paused at `LoadPublished` keeps `K` loading.
fn wait_settled<H: Harness>() -> Result<(), String> {
    let pool = load_fixture::<H>()?;
    let k = lpid(2);
    if pool.lpid_stats().map_err(said)?.next_lpid != 2 {
        return Err("LPID 2 is not the next LPID of the load fixture".to_string());
    }
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(LoadPublished, k)?;
    pz.report(LoadParked, k)?;
    let t1 = spawn_as(&pz, "T1", {
        let pool = Arc::clone(&pool);
        move || pool.pin_page(k, &Hold::nothing()).map(|_| ())
    });
    let ev = pz.next_event()?;
    if !arrived(&ev, LoadPublished, k) {
        return Err(format!(
            "T1's first event was {ev:?}, not Arrived(LoadPublished)"
        ));
    }
    // W: no count, parked in wait_settled.
    let w = spawn_as(&pz, "W", {
        let pool = Arc::clone(&pool);
        move || pool.wait_settled(k)
    });
    let ev = pz.next_event()?;
    if !seen(&ev, LoadParked, k) {
        return Err(format!(
            "W's first event was {ev:?}, not its park report LoadParked"
        ));
    }
    poison(&pool);
    let ev = pz.next_event()?;
    if ev != Event::Done("W") {
        return Err(format!(
            "after the mark the next event was {ev:?}, not Done(\"W\")"
        ));
    }
    let r_w = H::join(w).map_err(said)?;
    assert_stopped("W", &r_w, DataCorrupted)?;
    pz.release(LoadPublished, k)?;
    let r_t1 = H::join(t1).map_err(said)?;
    assert_stopped("T1", &r_t1, DataCorrupted)?;
    Ok(())
}

/// `poison_wait_unpin` (seed `0xA3CB_0103`): A7's wait ends on the mark.
/// Mutants WAIT-NO-MARK-UNPIN and BROADCAST-SKIPS-UNHELD: `Deadlock` in
/// every execution.
#[test]
fn poison_wait_unpin() {
    let report = check(bounds(0xA3CB_0103), wait_unpin::<Shuttle>)
        .map_err(|f| format!("poison_wait_unpin: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The marker of page `m` of the pinned fixtures: `m` itself, a distinct
/// byte per page.
fn page_marker(m: u64) -> Result<u8, String> {
    u8::try_from(m).map_err(|_| format!("marker {m} is past a byte"))
}

/// Hold every ordinary frame of a 46-frame pool by a pin on a clean page,
/// in a pool that holds nothing (card A-3c-B, Work 15.3: "every ordinary
/// frame held by pins the controller took (pages and MapLeafs by `pin_page`,
/// none dirty)"). Pages 1..=30 are made dirty and MapLeafs 8..=10 with
/// them; every page and every MapLeaf is then written and evicted, and all
/// but the LPIDs in `absent` are loaded again and pinned. The pins are
/// returned in the order taken; the pool has `absent.len()` free ordinary
/// frames (card A-3c-C, Work 10: 41 ordinary frames; the 5 reserve frames
/// are never free).
fn pin_every_frame<'p, H: Harness>(
    pool: &'p Shared<H>,
    absent: &[u64],
) -> Result<Vec<Pin<'p, WbFile, H>>, String> {
    for m in 1..=PAGES {
        let (x, p) = s3_new_page(&**pool, page_marker(m)?).map_err(said)?;
        if x != m {
            return Err(format!("page {m} got LPID {x}"));
        }
        drop(p);
    }
    for i in 8..=LAST_LEAF {
        s3_make_mapleaf(&**pool, i).map_err(said)?;
    }
    for m in 1..=PAGES {
        evict_out(pool, lpid(m)).map_err(said)?;
    }
    for i in 0..=LAST_LEAF {
        evict_out(pool, mapleaf(i)).map_err(said)?;
    }
    let mut pins = Vec::new();
    for m in 1..=PAGES {
        if absent.contains(&m) {
            continue;
        }
        pins.push(pin(pool, lpid(m), &Hold::nothing()).map_err(said)?);
    }
    for i in 0..=LAST_LEAF {
        pins.push(pin(pool, mapleaf(i), &Hold::nothing()).map_err(said)?);
    }
    let st = pool.stats().map_err(said)?;
    let want = u32::try_from(absent.len()).map_err(|_| "too many absent pages".to_string())?;
    if st.free != want {
        return Err(format!(
            "the fixture's pool has {} free frames, not {want}",
            st.free
        ));
    }
    Ok(pins)
}

/// The scenario of [`poison_wait_unpin`].
fn wait_unpin<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(46)?;
    let pins = pin_every_frame(&pool, &[])?;
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(UnpinParked, NO_KEY)?;
    // W holds the gate and no frame; it is parked at A7.
    let w = {
        let pool = Arc::clone(&pool);
        let pz = Arc::clone(&pz);
        H::spawn(move || -> Result<(), StoreError> {
            let _done = DoneOnDrop { pz, name: "W" };
            let g = pool.gate_shared()?;
            pool.reserve_with(&Hold::mutated(&g)).map(|_| ())
        })
    };
    let ev = pz.next_event()?;
    if !matches!(ev, Event::Seen(UnpinParked, _, _)) {
        return Err(format!(
            "W's first event was {ev:?}, not its park report UnpinParked"
        ));
    }
    if pool.stats().map_err(said)?.unpin_waiters != 1 {
        return Err("W is not counted as an unpin waiter".to_string());
    }
    poison(&pool);
    let ev = pz.next_event()?;
    if ev != Event::Done("W") {
        return Err(format!(
            "after the mark the next event was {ev:?}, not Done(\"W\")"
        ));
    }
    let r_w = H::join(w).map_err(said)?;
    assert_stopped("W", &r_w, DataCorrupted)?;
    // W undid what it registered.
    if pool.stats().map_err(said)?.unpin_waiters != 0 {
        return Err("W is still counted as an unpin waiter".to_string());
    }
    // The controller then drops its pins.
    drop(pins);
    Ok(())
}

/// `poison_wait_latch` (card A-4c; seeds `0xA4C0_0101` and `0xA4C0_0102`):
/// a frame latch's wait, in either mode, ends on the mark while the holder
/// keeps the latch. Mutants WAIT-NO-MARK-LATCH and BROADCAST-SKIPS-LATCH: a
/// `Deadlock` in every execution.
#[test]
fn poison_wait_latch() {
    for (seed, shared) in [(0xA4C0_0101, true), (0xA4C0_0102, false)] {
        let report = check(bounds(seed), move || wait_latch::<Shuttle>(shared))
            .map_err(|f| format!("poison_wait_latch, shared {shared}: {f}"))
            .unwrap();
        assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
    }
}

/// The scenario of [`poison_wait_latch`]: main holds page `L`'s latch
/// exclusively until W, whose park report it waits for before it poisons,
/// has returned.
fn wait_latch<H: Harness>(shared: bool) -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    let (x, p) = s3_new_page(&*pool, M_L).map_err(said)?;
    let l = lpid(x);
    let held = p.latch_exclusive().map_err(said)?;
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(LatchParked, l)?;
    let w = spawn_as(&pz, "W", latch_l(&pool, l, shared));
    let ev = pz.next_event()?;
    if !seen(&ev, LatchParked, l) {
        return Err(format!("W's first event was {ev:?}, not its park report"));
    }
    let _ = poison(&pool);
    // A wake-up of W's between the report and the broadcast parks it again.
    loop {
        let ev = pz.next_event()?;
        if ended(&ev, &["W"]) {
            break;
        }
        if !seen(&ev, LatchParked, l) {
            return Err(format!("after the mark W reported {ev:?}"));
        }
    }
    assert_stopped("W", &H::join(w).map_err(said)?, DataCorrupted)?;
    let info = pool.latch_info(held.frame()).map_err(said)?;
    if info.waiting != 0 {
        return Err(format!("W left its request queued: {info:?}"));
    }
    drop(held);
    Ok(())
}

/// A thread's body: pin `l` and latch it in the mode asked for.
fn latch_l<H: Harness>(
    pool: &Shared<H>,
    l: PageKey,
    shared: bool,
) -> impl FnOnce() -> Result<(), StoreError> + Send + 'static {
    let pool = Arc::clone(pool);
    move || {
        let PinOutcome::Pinned(p) = pool.pin_page(l, &Hold::nothing())? else {
            return Err(invalid("L is unmapped"));
        };
        if shared {
            p.latch_shared().map(drop)
        } else {
            p.latch_exclusive().map(drop)
        }
    }
}

/// `t_poison_wakeup_race`, the latch form (card A-4c; seed `0xA4C0_0103`;
/// §15 I-FAIL-STOP: "a waiter tests its predicate concurrently with the
/// poisoner's mark and broadcast; under every schedule it returns the
/// error"): two waiters of either mode against the poisoner, no order placed,
/// under main's latch, which goes only once both have returned.
#[test]
fn t_poison_wakeup_race_latch() {
    let report = check(bounds(0xA4C0_0103), race_latch::<Shuttle>)
        .map_err(|f| format!("t_poison_wakeup_race_latch: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`t_poison_wakeup_race_latch`].
fn race_latch<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(46)?;
    let (x, p) = s3_new_page(&*pool, M_L).map_err(said)?;
    let held = p.latch_exclusive().map_err(said)?;
    let waiters = [true, false].map(|shared| H::spawn(latch_l(&pool, lpid(x), shared)));
    let _ = poison(&pool);
    for w in waiters {
        assert_stopped("a waiter", &H::join(w).map_err(said)?, DataCorrupted)?;
    }
    drop(held);
    Ok(())
}

/// `t_poison_wakeup_race`, the gate form (card A-4c; seed `0xA4C0_0104`): a
/// shared request under main's flip, and a flip under main's shared hold,
/// each against the poisoner, no order placed; main's hold goes only once the
/// waiter has returned.
#[test]
fn t_poison_wakeup_race_gate() {
    let report = check(bounds(0xA4C0_0104), || {
        race_gate::<Shuttle>(true)?;
        race_gate::<Shuttle>(false)
    })
    .map_err(|f| format!("t_poison_wakeup_race_gate: {f}"))
    .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`t_poison_wakeup_race_gate`], for a shared waiter or a
/// flip.
fn race_gate<H: Harness>(shared: bool) -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    let (flip, hold) = if shared {
        (Some(pool.gate_exclusive().map_err(said)?), None)
    } else {
        (None, Some(pool.gate_shared().map_err(said)?))
    };
    let w = {
        let pool = Arc::clone(&pool);
        H::spawn(move || -> Result<(), StoreError> {
            if shared {
                pool.gate_shared().map(drop)
            } else {
                pool.gate_exclusive().map(drop)
            }
        })
    };
    let _ = poison(&pool);
    assert_stopped("the waiter", &H::join(w).map_err(said)?, DataCorrupted)?;
    drop((flip, hold));
    Ok(())
}

/// The bounds of the four races below (card A-4c-F1-F2). Between a waiter's
/// test and its sleep the poisoner must make its mark and walk past the
/// waiter's queue, the map latches' after every frame's: PCT's few
/// preemptions reach that where a random choice at each step does not. Each
/// form's waiters and depth are those at which its mutant fails in at least
/// the harness's share of the executions (`harness::SHARE_PERCENT`).
fn race_bounds(seed: u64, depth: usize) -> Bounds {
    Bounds {
        explore: Explore::Pct {
            seed,
            depth,
            executions: EXECUTIONS,
        },
        max_steps: MAX_STEPS,
    }
}

/// One wait of the pool, as a thread of a race makes it.
type Wait<H> = fn(&Shared<H>) -> Result<(), StoreError>;

/// Where the waiters of a race line up: how many have come, and whether they
/// may go.
struct Line<H: Harness> {
    state: Mutex<H, (usize, bool)>,
    wake: Condvar<H>,
}

impl<H: Harness> Line<H> {
    /// A waiter's stop: it counts itself and sleeps until all may go.
    fn stop(&self) -> Result<(), StoreError> {
        let mut st = self.state.lock()?;
        st.0 += 1;
        self.wake.notify_all();
        while !st.1 {
            st = self.wake.wait(st)?;
        }
        Ok(())
    }
}

/// `n` threads that make `wait` against the poisoner. Each stops first in the
/// hook at `at`, which it fires holding nothing before it takes its queue's
/// mutex to test the mark and sleep; all are let go at once, and from there no
/// order is placed. The caller holds what they wait for until this returns, so
/// a broadcast wakes them or nothing does. `also` is the pool's other hook.
///
/// Main sleeps while a waiter comes to its stop: PCT places its preemptions
/// where two threads can run, so all of them fall into the race.
fn race<H: Harness>(
    pool: &Shared<H>,
    n: usize,
    at: HookPoint,
    also: Hook,
    wait: Wait<H>,
) -> Result<(), String> {
    let line = Arc::new(Line::<H> {
        state: Mutex::new((0, false)),
        wake: Condvar::new(),
    });
    let stop = Arc::clone(&line);
    pool.set_hook(Some(Arc::new(move |point, key, frame| {
        also(point, key, frame);
        if point == at {
            // An error leaves main asleep: the harness's `Deadlock`.
            let _ = stop.stop();
        }
    })));
    let mut waiters = Vec::new();
    let mut st = line.state.lock().map_err(said)?;
    for came in 1..=n {
        let (pool, turn) = (Arc::clone(pool), Arc::clone(&line));
        waiters.push(H::spawn(move || {
            drop(turn.state.lock()?);
            wait(&pool)
        }));
        while st.0 < came {
            st = line.wake.wait(st).map_err(said)?;
        }
    }
    st.1 = true;
    line.wake.notify_all();
    drop(st);
    let _ = poison(pool);
    for w in waiters {
        assert_stopped("a waiter", &H::join(w).map_err(said)?, DataCorrupted)?;
    }
    Ok(())
}

/// [`race`] for `wait` on LPID 1, whose loader is paused inside its load.
fn race_loading<H: Harness>(wait: Wait<H>) -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    let l = lpid(1);
    drop(s3_new_page(&*pool, M_X).map_err(said)?);
    evict_out(&pool, l).map_err(said)?;
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(LoadPublished, l)?;
    let loader = {
        let pool = Arc::clone(&pool);
        H::spawn(move || pool.pin_page(l, &Hold::nothing()).map(|_| ()))
    };
    let ev = pz.next_event()?;
    if !arrived(&ev, LoadPublished, l) {
        return Err(format!("the loader's first event was {ev:?}"));
    }
    race(&pool, 3, LoadWaiting, pz.hook(), wait)?;
    pz.release(LoadPublished, l)?;
    assert_stopped("the loader", &H::join(loader).map_err(said)?, DataCorrupted)
}

/// `t_poison_wakeup_race`, the load wait's form (card A-4c-F1-F2; seed
/// `0xA4C2_0001`). Mutant LOAD-MARK-OUTSIDE.
#[test]
fn t_poison_wakeup_race_load() {
    let report = check(race_bounds(0xA4C2_0001, 6), || {
        race_loading::<Shuttle>(|p| p.pin_page(lpid(1), &Hold::nothing()).map(|_| ()))
    })
    .map_err(|f| format!("t_poison_wakeup_race_load: {f}"))
    .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// `t_poison_wakeup_race`, `wait_settled`'s form (card A-4c-F1-F2; seed
/// `0xA4C2_0002`). Mutant SETTLED-MARK-OUTSIDE.
#[test]
fn t_poison_wakeup_race_settled() {
    let report = check(race_bounds(0xA4C2_0002, 6), || {
        race_loading::<Shuttle>(|p| p.wait_settled(lpid(1)))
    })
    .map_err(|f| format!("t_poison_wakeup_race_settled: {f}"))
    .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// `t_poison_wakeup_race`, the unpin wait's form (card A-4c-F1-F2; seed
/// `0xA4C2_0003`): every ordinary frame is pinned by main. Mutant
/// UNHELD-MARK-OUTSIDE.
#[test]
fn t_poison_wakeup_race_unheld() {
    let report = check(race_bounds(0xA4C2_0003, 6), race_unheld::<Shuttle>)
        .map_err(|f| format!("t_poison_wakeup_race_unheld: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`t_poison_wakeup_race_unheld`].
fn race_unheld<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    // Pages until one frame is left, then MapLeafs, which take one each.
    let mut leaf = LAST_LEAF;
    loop {
        match pool.stats().map_err(said)?.free {
            0 => break,
            1 => {
                s3_make_mapleaf(&*pool, leaf).map_err(said)?;
                leaf += 1;
            }
            _ => drop(s3_new_page(&*pool, M_X).map_err(said)?),
        }
    }
    let mut pins = Vec::new();
    for f in 0..pool.reserve_frames().start {
        let p = pool.pin_frame(FrameId(f)).map_err(said)?;
        pins.push(p.ok_or_else(|| format!("frame {f} holds no page"))?);
    }
    race(&pool, 3, UnpinWait, Arc::new(|_, _, _| {}), |p| {
        let gate = p.gate_shared()?;
        p.reserve_with(&Hold::mutated(&gate)).map(drop)
    })?;
    drop(pins);
    Ok(())
}

/// `t_poison_wakeup_race`, the map latch's form (card A-4c-F1-F2; seed
/// `0xA4C2_0004`): main holds MapLeaf 0's parent. Mutant CELL-MARK-OUTSIDE.
#[test]
fn t_poison_wakeup_race_map_latch() {
    let report = check(race_bounds(0xA4C2_0004, 8), race_map_latch::<Shuttle>)
        .map_err(|f| format!("t_poison_wakeup_race_map_latch: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`t_poison_wakeup_race_map_latch`].
fn race_map_latch<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    let lp = pool.latch_leaf_parent(0).map_err(said)?;
    race(&pool, 20, MapLatchWaiting, Arc::new(|_, _, _| {}), |p| {
        p.latch_leaf_parent(0).map(drop)
    })?;
    drop(lp);
    Ok(())
}

/// `poison_wait_gate_shared` (seed `0xA3CB_0104`): the gate's shared wait
/// ends on the mark, and the poisoner is a client read's `PinHit`, whose
/// wrapper broadcasts (Work 3.5). Mutants WAIT-NO-MARK-GATE,
/// BROADCAST-SKIPS-GATE and HOLD-NOTHING-NO-BROADCAST: `Deadlock` in every
/// execution.
#[test]
fn poison_wait_gate_shared() {
    let report = check(bounds(0xA3CB_0104), wait_gate_shared::<Shuttle>)
        .map_err(|f| format!("poison_wait_gate_shared: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`poison_wait_gate_shared`]: `n` 1, `F` 18; `L` = LPID 1
/// made by `s3_new_page` before the threads start, and resident.
fn wait_gate_shared<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    let (x, p) = s3_new_page(&*pool, M_L).map_err(said)?;
    if x != 1 {
        return Err(format!("L is LPID {x}, not 1"));
    }
    drop(p);
    let l = lpid(1);
    let holds = Arc::new(Holds::<H>::new());
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(GateParked, NO_KEY)?;
    // X holds the gate exclusively until the controller lets it go.
    let x_thread = {
        let pool = Arc::clone(&pool);
        let pz = Arc::clone(&pz);
        let holds = Arc::clone(&holds);
        let tell = teller(&pz);
        H::spawn(move || -> Result<(), StoreError> {
            let _done = DoneOnDrop { pz, name: "X" };
            let flip = pool.gate_exclusive()?;
            hold_here(&holds, &tell, "X holds")?;
            drop(flip);
            Ok(())
        })
    };
    let ev = pz.next_event()?;
    if ev != Event::Done("X holds") {
        return Err(format!("X's first event was {ev:?}, not Done(\"X holds\")"));
    }
    // W: no part of the gate, parked in the gate's shared wait.
    let w = {
        let pool = Arc::clone(&pool);
        let pz = Arc::clone(&pz);
        H::spawn(move || -> Result<(), StoreError> {
            let _done = DoneOnDrop { pz, name: "W" };
            let g = pool.gate_shared()?;
            drop(g);
            Ok(())
        })
    };
    let ev = pz.next_event()?;
    if !gate_parked(&ev, SHARED_WAIT) {
        return Err(format!(
            "W's first event was {ev:?}, not its park report GateParked with frame 0"
        ));
    }
    // The poisoner: a client read's pin fails with XX000 through the seam,
    // and its wrapper broadcasts.
    pool.set_fault(Some(Fault {
        point: FaultPoint::PinHit,
        key: l,
    }));
    let refused = pool.pin_page(l, &Hold::nothing()).map(|_| ());
    if class_of(&refused) != Some(InternalError) {
        return Err(format!(
            "the client read's pin answered {refused:?}, not an error of class XX000"
        ));
    }
    let ev = pz.next_event()?;
    if ev != Event::Done("W") {
        return Err(format!(
            "after the mark the next event was {ev:?}, not Done(\"W\")"
        ));
    }
    let r_w = H::join(w).map_err(said)?;
    assert_stopped("W", &r_w, InternalError)?;
    // Release X.
    holds.release("X holds").map_err(said)?;
    H::join(x_thread).map_err(said)?.map_err(said)?;
    Ok(())
}

/// `poison_wait_gate_exclusive` (seed `0xA3CB_0105`): the flip's wait ends on
/// the mark. Mutants WAIT-NO-MARK-GATE and BROADCAST-SKIPS-GATE: `Deadlock`
/// in every execution.
#[test]
fn poison_wait_gate_exclusive() {
    let report = check(bounds(0xA3CB_0105), move || {
        wait_gate_exclusive::<Shuttle>()
    })
    .map_err(|f| format!("poison_wait_gate_exclusive: {f}"))
    .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`poison_wait_gate_exclusive`].
fn wait_gate_exclusive<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    // The controller holds the gate shared.
    let hold = pool.gate_shared().map_err(said)?;
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(GateParked, NO_KEY)?;
    // X: its registration, parked in the gate's exclusive wait.
    let x = {
        let pool = Arc::clone(&pool);
        let pz = Arc::clone(&pz);
        H::spawn(move || -> Result<(), StoreError> {
            let _done = DoneOnDrop { pz, name: "X" };
            let flip = pool.gate_exclusive()?;
            drop(flip);
            Ok(())
        })
    };
    let ev = pz.next_event()?;
    if !gate_parked(&ev, EXCLUSIVE_WAIT) {
        return Err(format!(
            "X's first event was {ev:?}, not its park report GateParked with frame 1"
        ));
    }
    poison(&pool);
    let ev = pz.next_event()?;
    if ev != Event::Done("X") {
        return Err(format!(
            "after the mark the next event was {ev:?}, not Done(\"X\")"
        ));
    }
    let r_x = H::join(x).map_err(said)?;
    assert_stopped("X", &r_x, DataCorrupted)?;
    // Not blocked by a stale registration.
    let later = pool.gate_try_shared().map(|_| ());
    assert_stopped("gate_try_shared after", &later, DataCorrupted)?;
    drop(hold);
    Ok(())
}

/// `poison_wait_flip` (seed `0xA3CB_0106`; FLIP-WAITER-UNWOKEN's judge,
/// ESCALATE E-1): a thread that holds no gate and waits for a pending flip
/// ends on the mark, and the poisoner holds no part of the gate while the
/// controller keeps it: only the broadcast can have woken the two. Mutants
/// FLIP-WAITER-UNWOKEN, FLIP-WAIT-NO-MARK, WAIT-NO-MARK-GATE and
/// BROADCAST-SKIPS-GATE: `Deadlock` in every execution (FLIP-WAIT-NO-MARK:
/// W answers `Ok` once S1 leaves).
#[test]
fn poison_wait_flip() {
    let report = check(bounds(0xA3CB_0106), wait_flip::<Shuttle>)
        .map_err(|f| format!("poison_wait_flip: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`poison_wait_flip`].
fn wait_flip<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    // The controller holds the gate shared until both threads have returned.
    let hold = pool.gate_shared().map_err(said)?;
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(GateParked, NO_KEY)?;
    // S1: its registration, parked in the gate's exclusive wait: a flip is
    // pending.
    let s1 = spawn_as(&pz, "S1", {
        let pool = Arc::clone(&pool);
        move || s1_flip(&pool)
    });
    let ev = pz.next_event()?;
    if !gate_parked(&ev, EXCLUSIVE_WAIT) {
        return Err(format!(
            "S1's first event was {ev:?}, not its park report GateParked with frame 1"
        ));
    }
    // W: no part of the gate, parked in its wait for the flip.
    let w = spawn_as(&pz, "W", {
        let pool = Arc::clone(&pool);
        move || pool.wait_for_flip()
    });
    let ev = pz.next_event()?;
    if !gate_parked(&ev, SHARED_WAIT) {
        return Err(format!(
            "W's first event was {ev:?}, not its park report GateParked with frame 0"
        ));
    }
    poison(&pool);
    // Each leaves on the mark, in either order.
    let mut left = [false; 2];
    for _ in 0..2 {
        let ev = pz.next_event()?;
        match ev {
            Event::Done("W") => left[0] = true,
            Event::Done("S1") => left[1] = true,
            ev => {
                return Err(format!(
                    "after the mark an event was {ev:?}, not Done(\"W\") or Done(\"S1\")"
                ));
            }
        }
    }
    if left != [true; 2] {
        return Err("a thread left twice".to_string());
    }
    let r_w = H::join(w).map_err(said)?;
    let r_s1 = H::join(s1).map_err(said)?;
    assert_stopped("W", &r_w, DataCorrupted)?;
    assert_stopped("S1", &r_s1, DataCorrupted)?;
    drop(hold);
    Ok(())
}

/// `poison_wait_map_latch` (seed `0xA3CB_0107`): the map latch's wait ends on
/// the mark. Mutants WAIT-NO-MARK-MAPLATCH and BROADCAST-SKIPS-MAPLATCH:
/// `Deadlock` in every execution.
#[test]
fn poison_wait_map_latch() {
    let report = check(bounds(0xA3CB_0107), wait_map_latch::<Shuttle>)
        .map_err(|f| format!("poison_wait_map_latch: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`poison_wait_map_latch`].
fn wait_map_latch<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    // The controller holds the body of MapLeaf 0's parent.
    let lp = pool.latch_leaf_parent(0).map_err(said)?;
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(MapLatchParked, mapleaf(0))?;
    // W: its request counted, parked in the map latch's wait.
    let w = {
        let pool = Arc::clone(&pool);
        let pz = Arc::clone(&pz);
        H::spawn(move || -> Result<(), StoreError> {
            let _done = DoneOnDrop { pz, name: "W" };
            let lp = pool.latch_leaf_parent(0)?;
            drop(lp);
            Ok(())
        })
    };
    let ev = pz.next_event()?;
    if !seen(&ev, MapLatchParked, mapleaf(0)) {
        return Err(format!(
            "W's first event was {ev:?}, not its park report MapLatchParked"
        ));
    }
    poison(&pool);
    let ev = pz.next_event()?;
    if ev != Event::Done("W") {
        return Err(format!(
            "after the mark the next event was {ev:?}, not Done(\"W\")"
        ));
    }
    let r_w = H::join(w).map_err(said)?;
    assert_stopped("W", &r_w, DataCorrupted)?;
    drop(lp);
    Ok(())
}

// ------------------------------------------------------- t_poison_wakeup_race

/// The fixture of `t_poison_wakeup_race_flip`, as A-3c's `race_k_fixture`
/// builds its own (`n` 3, `F` 46, fanout 64, `slot_count` 600, epoch 1), with
/// `L`'s home slot read by `entry_of(1)` between `L`'s eviction and `M`'s:
/// page `L` = LPID 1 (marker `M_X`) evicted to its home; MapLeaf 0 = `M`
/// evicted; MapLeafs 1..=41 made, empty, dirty and unpinned, so that all 41
/// ordinary frames hold dirty pages and `L` and `M` are not resident (card
/// A-3c-C, Work 10: the pool's other 5 frames are the epoch-copy
/// reserve's). The pool and `L`'s home slot.
fn race_fixture<H: Harness>() -> Result<(Shared<H>, u64), String> {
    assert_eq!(min_f(3), 46);
    let (_file, pool) = wb_pool::<H>(46, 64, SLOTS, 1, H_MIN_TEST)?;
    let pool: Shared<H> = Arc::new(pool);
    let (l, p) = s3_new_page(&*pool, M_X).map_err(said)?;
    if l != 1 {
        return Err(format!("L is LPID {l}, not 1"));
    }
    drop(p);
    evict_out(&pool, lpid(1)).map_err(said)?;
    let home = pool.entry_of(1).map_err(said)?.slot;
    evict_out(&pool, mapleaf(0)).map_err(said)?;
    for i in 1..=41u64 {
        s3_make_mapleaf(&*pool, i).map_err(said)?;
    }
    if pool.frame_of(lpid(1)).map_err(said)?.is_some()
        || pool.frame_of(mapleaf(0)).map_err(said)?.is_some()
    {
        return Err("L or M is resident".to_string());
    }
    let st = pool.stats().map_err(said)?;
    if (st.resident, st.free) != (41, 0) {
        return Err(format!("the fixture's pool is {st:?}"));
    }
    Ok((pool, home))
}

/// `t_poison_wakeup_race_flip` (seed `0xA3CB_0201`; §15.1's flip-waiter
/// variant as §15 words it): T2 fails with XX001 inside a gated operation
/// while T1 is parked in its wait for the flip. It passes under
/// FLIP-WAITER-UNWOKEN, for the reason ESCALATE E-1 gives; that mutant is
/// judged on `poison_wait_flip`.
#[test]
fn t_poison_wakeup_race_flip() {
    let report = check(bounds(0xA3CB_0201), wakeup_race::<Shuttle>)
        .map_err(|f| format!("t_poison_wakeup_race_flip: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`t_poison_wakeup_race_flip`].
fn wakeup_race<H: Harness>() -> Result<(), String> {
    let (pool, home) = race_fixture::<H>()?;
    let l = lpid(1);
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(LoadPublished, l)?;
    pz.report(LoadWaiting, l)?;
    pz.report(GateExclusiveWaiting, NO_KEY)?;
    pz.report(Restarting, l)?;
    pz.report(GateParked, NO_KEY)?;
    // T1: holds its count on L's Loading frame, which it obtained by a dirty
    // eviction under a gate try; no latch, no gate, no mutex.
    let t1 = spawn_as(&pz, "T1", {
        let pool = Arc::clone(&pool);
        move || read_key(&pool, l, &Hold::nothing())?.ok_or_else(|| invalid("T1 found L unmapped"))
    });
    let ev = pz.next_event()?;
    if !arrived(&ev, LoadPublished, l) {
        return Err(format!(
            "T1's first event was {ev:?}, not Arrived(LoadPublished)"
        ));
    }
    // T1 is past its own MissReserved: the pause there is armed for T2's
    // second look.
    pz.pause_at(MissReserved, l)?;
    // T2: the gate shared and its count on L's frame; it is in the load wait.
    let t2 = {
        let pool = Arc::clone(&pool);
        let pz = Arc::clone(&pz);
        H::spawn(move || -> Result<u8, StoreError> {
            let _done = DoneOnDrop { pz, name: "T2" };
            let g = pool.gate_shared()?;
            match read_key(&pool, l, &Hold::gated(&g)) {
                Ok(Some(m)) => Ok(m),
                Ok(None) => Err(invalid("T2 found L unmapped")),
                // T2's pin error ends its operation through the pool's own
                // fail-stop code, which owns the gate hold.
                Err(e) => Err(pool.fail_stop(e, g)),
            }
        })
    };
    let ev = pz.next_event()?;
    if !seen(&ev, LoadWaiting, l) {
        return Err(format!(
            "T2's first event was {ev:?}, not Seen(LoadWaiting)"
        ));
    }
    // S1: its registration; the flip waits.
    let s1_thread = spawn_as(&pz, "S1", {
        let pool = Arc::clone(&pool);
        move || s1_flip(&pool)
    });
    let ev = pz.next_event()?;
    if !seen(&ev, GateExclusiveWaiting, NO_KEY) {
        return Err(format!(
            "S1's first event was {ev:?}, not Seen(GateExclusiveWaiting)"
        ));
    }
    // Damage L's home, so that T2's own load of L fails §3.3.
    pool.file()
        .poke(home * u64::from(PS) + 200, &[0xFF])
        .map_err(said)?;
    pz.release(LoadPublished, l)?;
    // T2's Arrived(MissReserved) (missed, when it looks again: T2 holds the
    // gate shared and its reservation) and T1's park report (frame 0: T1 is
    // parked in its wait for the flip), in either order; T1's Restarting is
    // reported and released at once.
    let mut got_miss = false;
    let mut got_park = false;
    for _ in 0..BOUND {
        let ev = pz.next_event()?;
        if arrived(&ev, MissReserved, l) {
            got_miss = true;
        } else if gate_parked(&ev, SHARED_WAIT) {
            got_park = true;
        }
        if got_miss && got_park {
            break;
        }
    }
    if !(got_miss && got_park) {
        return Err(format!(
            "the controller saw MissReserved {got_miss} and the park report {got_park}"
        ));
    }
    // T2 is released: its load of L fails, inside its gated operation.
    pz.release(MissReserved, l)?;
    let r_t2 = H::join(t2).map_err(said)?;
    let r_t1 = H::join(t1).map_err(said)?;
    let r_s1 = H::join(s1_thread).map_err(said)?;
    assert_stopped("T1", &r_t1, DataCorrupted)?;
    match r_t2 {
        Err(StoreError::Corrupt(_)) => (),
        other => return Err(format!("T2 returned {other:?}, not Corrupt")),
    }
    assert_stopped("S1", &r_s1, DataCorrupted)?;
    // No flip ran.
    let epoch = pool.epoch().map_err(said)?;
    if epoch != 1 {
        return Err(format!("the epoch is {epoch}, not 1: the flip ran"));
    }
    Ok(())
}

// --------------------------------------------------------- poison_mutex_waiters

/// `poison_mutex_waiters` (seed `0xA3CB_0202`; follow-up A-3b-F5's pool-wait
/// form of §9.2's mutex clause, and A-3a-F3's two paths): the pool runs on
/// `TablePoison`. Once the controller makes the page table's mutex answer as
/// a panic left it and drops a pin, that `Pin::drop` meets the poison, raises
/// it (XX000: the mark) and broadcasts (Work 3.8), and the waiters parked on
/// the table's condition variables end. Mutants BROADCAST-SKIPS-POISONED and
/// DROP-POISON-SILENT: `Deadlock` in every execution.
#[test]
fn poison_mutex_waiters() {
    let report = check(bounds(0xA3CB_0202), mutex_waiters::<TablePoison>)
        .map_err(|f| format!("poison_mutex_waiters: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// Whether `r` is an error of class XX000: the mutex's poison or the mark.
fn assert_xx000(what: &str, r: &Result<(), StoreError>) -> Result<(), String> {
    match class_of(r) {
        Some(InternalError) => Ok(()),
        _ => Err(format!(
            "{what} answered {r:?}, not an error of class XX000"
        )),
    }
}

/// The scenario of [`poison_mutex_waiters`].
fn mutex_waiters<H: Harness>() -> Result<(), String> {
    // The execution's first line clears the seam's switch.
    TablePoison::clear();
    let pool = open_pool::<H>(46)?;
    // 40 ordinary frames held by clean pins, `L`'s MapLeaf among them; one
    // free (card A-3c-C, Work 10: 41 ordinary frames; the 5 reserve frames
    // are never free).
    let mut pins = pin_every_frame(&pool, &[1])?;
    let l = lpid(1);
    if pool.frame_of(l).map_err(said)?.is_some() {
        return Err("L is resident in the fixture".to_string());
    }
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(LoadPublished, l)?;
    pz.report(LoadParked, l)?;
    pz.report(UnpinParked, NO_KEY)?;
    // T1's load takes the last free frame: every frame is held. T1 holds its
    // count on L's Loading frame.
    let t1 = spawn_as(&pz, "T1", {
        let pool = Arc::clone(&pool);
        move || pool.pin_page(l, &Hold::nothing()).map(|_| ())
    });
    let ev = pz.next_event()?;
    if !arrived(&ev, LoadPublished, l) {
        return Err(format!(
            "T1's first event was {ev:?}, not Arrived(LoadPublished)"
        ));
    }
    // W2: its count on L's Loading frame, parked in the load wait.
    let w2 = spawn_as(&pz, "W2", {
        let pool = Arc::clone(&pool);
        move || pool.pin_page(l, &Hold::nothing()).map(|_| ())
    });
    let ev = pz.next_event()?;
    if !seen(&ev, LoadParked, l) {
        return Err(format!(
            "W2's first event was {ev:?}, not its park report LoadParked"
        ));
    }
    // W1: no frame, parked at A7.
    let w1 = spawn_as(&pz, "W1", {
        let pool = Arc::clone(&pool);
        move || pool.reserve().map(|_| ())
    });
    let ev = pz.next_event()?;
    if !matches!(ev, Event::Seen(UnpinParked, _, _)) {
        return Err(format!(
            "W1's first event was {ev:?}, not its park report UnpinParked"
        ));
    }
    // The table's mutex answers as a panic left it, and one pin is dropped:
    // that Pin::drop meets the poison, raises it and broadcasts.
    TablePoison::poison_table();
    drop(pins.pop());
    // W1 and W2 return before T1 is released, in either order.
    let mut left = [false; 2];
    for _ in 0..2 {
        let ev = pz.next_event()?;
        match ev {
            Event::Done("W1") => left[0] = true,
            Event::Done("W2") => left[1] = true,
            ev => {
                return Err(format!(
                    "after the poison an event was {ev:?}, not Done(\"W1\") or Done(\"W2\")"
                ));
            }
        }
    }
    if left != [true; 2] {
        return Err("a waiter left twice".to_string());
    }
    let r_w1 = H::join(w1).map_err(said)?;
    let r_w2 = H::join(w2).map_err(said)?;
    assert_xx000("W1", &r_w1)?;
    assert_xx000("W2", &r_w2)?;
    // T1 is released: its load's next take of the table fails likewise.
    pz.release(LoadPublished, l)?;
    let r_t1 = H::join(t1).map_err(said)?;
    assert_xx000("T1", &r_t1)?;
    let class = pool.poison().class();
    if class != Some(InternalError) {
        return Err(format!("the class is {class:?}, not InternalError"));
    }
    drop(pins);
    Ok(())
}

/// `TablePoison`'s threads: the model checker's, as A-4c0's `Shuttle` spawns
/// them.
impl Harness for TablePoison {
    type Handle<T: Send + 'static> = shuttle::thread::JoinHandle<T>;

    fn spawn<F, T>(f: F) -> Self::Handle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        shuttle::thread::spawn(f)
    }

    fn join<T: Send + 'static>(handle: Self::Handle<T>) -> Result<T, String> {
        handle.join().map_err(|payload| {
            if let Some(text) = payload.downcast_ref::<String>() {
                text.clone()
            } else if let Some(text) = payload.downcast_ref::<&str>() {
                (*text).to_string()
            } else {
                "a panic whose payload is not a string".to_string()
            }
        })
    }
}

// ------------------------------------------------ the re-tests and wake-ups

/// `gate_wait_wakeups` (seed `0xA3CB_0301`; follow-up A-3c-F4: G4's re-test
/// on both gate waits, and G3's wake on both kinds of release). Mutants
/// GATE-SHARED-NO-RETEST and GATE-EXCL-NO-RETEST: in (1) `Done("W")` or
/// `Done("X holds")` comes in place of the second park report, in every
/// execution; GATEHOLD-NO-NOTIFY: `Deadlock` in (1); FLIPGUARD-NO-NOTIFY:
/// `Deadlock` in (2).
#[test]
fn gate_wait_wakeups() {
    let report = check(bounds(0xA3CB_0301), gate_wakeups::<Shuttle>)
        .map_err(|f| format!("gate_wait_wakeups: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// Count a gate park report of `ev`: X's (frame 1) or W's (frame 0).
fn count_parks(ev: &Event, park_x: &mut usize, park_w: &mut usize) {
    if gate_parked(ev, EXCLUSIVE_WAIT) {
        *park_x += 1;
    } else if gate_parked(ev, SHARED_WAIT) {
        *park_w += 1;
    }
}

/// The scenario of [`gate_wait_wakeups`]: `n` 1, `F` 18.
fn gate_wakeups<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    // The controller takes two shared holds.
    let h1 = pool.gate_shared().map_err(said)?;
    let h2 = pool.gate_shared().map_err(said)?;
    let holds = Arc::new(Holds::<H>::new());
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(GateParked, NO_KEY)?;
    // X: its registration; once granted, it holds the gate until the
    // controller lets it go.
    let x = {
        let pool = Arc::clone(&pool);
        let pz = Arc::clone(&pz);
        let holds = Arc::clone(&holds);
        let tell = teller(&pz);
        H::spawn(move || -> Result<(), StoreError> {
            let _done = DoneOnDrop { pz, name: "X" };
            let flip = pool.gate_exclusive()?;
            hold_here(&holds, &tell, "X holds")?;
            drop(flip);
            Ok(())
        })
    };
    let went_on = ["X", "W", "X holds"];
    // X registers before W asks: W's wait needs X's request, so the
    // controller has X's park report first.
    let ev = pz.next_event()?;
    if !gate_parked(&ev, EXCLUSIVE_WAIT) {
        return Err(format!(
            "X's first event was {ev:?}, not its park report GateParked with frame 1"
        ));
    }
    // W: no part of the gate.
    let w = {
        let pool = Arc::clone(&pool);
        let pz = Arc::clone(&pz);
        H::spawn(move || -> Result<(), StoreError> {
            let _done = DoneOnDrop { pz, name: "W" };
            let g = pool.gate_shared()?;
            drop(g);
            Ok(())
        })
    };
    let ev = pz.next_event()?;
    if !gate_parked(&ev, SHARED_WAIT) {
        return Err(format!(
            "W's first event was {ev:?}, not its park report GateParked with frame 0"
        ));
    }
    // (1) The controller has X's and W's park reports: frames 1 and 0.
    let (mut park_x, mut park_w) = (1, 1);
    // `h2` is dropped: X woke with a shared holder left and W with a flip
    // registered; each re-tested and parked again, and neither went on.
    drop(h2);
    let (base_x, base_w) = (park_x, park_w);
    for _ in 0..BOUND {
        let ev = pz.next_event()?;
        if ended(&ev, &went_on) {
            return Err(format!("in (1) a thread went on: {ev:?}"));
        }
        count_parks(&ev, &mut park_x, &mut park_w);
        if park_x > base_x && park_w > base_w {
            break;
        }
    }
    if park_x != base_x + 1 || park_w != base_w + 1 {
        return Err(format!(
            "in (1) the controller saw {} park reports from X and {} from W past the first, not one from each",
            park_x - base_x,
            park_w - base_w
        ));
    }
    // (2) `h1` is dropped: X is granted and holds the gate, and W, woken by
    // the same release, finds the gate held or a flip registered and parks
    // a third time, in either order.
    drop(h1);
    let mut x_held = false;
    let mut parks = 0;
    for _ in 0..BOUND {
        let ev = pz.next_event()?;
        if ev == Event::Done("X holds") {
            x_held = true;
        } else if gate_parked(&ev, SHARED_WAIT) {
            parks += 1;
        } else if ended(&ev, &["X", "W"]) {
            return Err(format!(
                "in (2), before X was released, a thread ended: {ev:?}"
            ));
        }
        if x_held && parks >= 1 {
            break;
        }
    }
    if !x_held || parks != 1 {
        return Err(format!(
            "in (2) X held the gate {x_held} and W parked {parks} times, not once"
        ));
    }
    // The controller releases X: W is granted once X's FlipGuard drops.
    holds.release("X holds").map_err(said)?;
    let mut dones = 0;
    for _ in 0..BOUND {
        let ev = pz.next_event()?;
        if ended(&ev, &["X", "W"]) {
            dones += 1;
        }
        if dones == 2 {
            break;
        }
    }
    if dones != 2 {
        return Err(format!("in (2) {dones} threads ended, not two"));
    }
    H::join(x).map_err(said)?.map_err(said)?;
    H::join(w).map_err(said)?.map_err(said)?;
    Ok(())
}

/// `map_latch_wakeups` (seed `0xA3CB_0302`; follow-up A-3c-F4: the map
/// latch's re-test and wake-ups). Mutant MAPLATCH-NO-RETEST: in (1) the
/// waiter that found no body answers `Invalid`, in every execution;
/// MAPLATCH-UNCOUNTED and MAPLATCH-NO-NOTIFY: `Deadlock` in (1);
/// MAPLATCH-NOTIFY-PAST-ONE: `Deadlock` in (2).
#[test]
fn map_latch_wakeups() {
    let report = check(bounds(0xA3CB_0302), map_latch_wake::<Shuttle>)
        .map_err(|f| format!("map_latch_wakeups: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The name a waiter of `map_latch_wakeups` reports once it holds the body.
fn holds_name(name: &'static str) -> &'static str {
    match name {
        "Wa" => "Wa holds",
        _ => "Wb holds",
    }
}

/// One of `map_latch_wakeups`' waiters: `latch_leaf_parent(0)`, then
/// `hold_here("<its name> holds")`, then its `LeafParent` is dropped.
fn spawn_latch_waiter<H: Harness>(
    pz: &Arc<ModelPauser<H>>,
    pool: &Shared<H>,
    holds: &Arc<Holds<H>>,
    name: &'static str,
) -> <H as Harness>::Handle<Result<(), StoreError>> {
    let pz = Arc::clone(pz);
    let pool = Arc::clone(pool);
    let holds = Arc::clone(holds);
    let tell = teller(&pz);
    let told = holds_name(name);
    H::spawn(move || -> Result<(), StoreError> {
        let _done = DoneOnDrop { pz, name };
        let lp = pool.latch_leaf_parent(0)?;
        hold_here(&holds, &tell, told)?;
        drop(lp);
        Ok(())
    })
}

/// The scenario of [`map_latch_wakeups`]: `n` 1, `F` 18.
fn map_latch_wake<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    // The controller holds the body of MapLeaf 0's parent.
    let lp = pool.latch_leaf_parent(0).map_err(said)?;
    let holds = Arc::new(Holds::<H>::new());
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(MapLatchParked, mapleaf(0))?;
    let wa = spawn_latch_waiter(&pz, &pool, &holds, "Wa");
    let wb = spawn_latch_waiter(&pz, &pool, &holds, "Wb");
    let went_on = ["Wa", "Wb", "Wa holds", "Wb holds"];
    // (1) Two park reports, one per waiter: a harness condition variable
    // never wakes a waiter that has not been notified.
    let mut parks = 0;
    for _ in 0..BOUND {
        let ev = pz.next_event()?;
        if ended(&ev, &went_on) {
            return Err(format!(
                "before the body was given back a waiter went on: {ev:?}"
            ));
        }
        if seen(&ev, MapLatchParked, mapleaf(0)) {
            parks += 1;
        }
        if parks == 2 {
            break;
        }
    }
    if parks != 2 {
        return Err(format!("the controller saw {parks} park reports, not two"));
    }
    // The body is given back: one waiter holds it and the other, woken while
    // the first holds the body, found none and parked again, in either
    // order, and neither ended.
    drop(lp);
    let mut again = 0;
    let mut first: Option<&'static str> = None;
    for _ in 0..BOUND {
        let ev = pz.next_event()?;
        match ev {
            Event::Done(n) if n == "Wa holds" || n == "Wb holds" => {
                if first.replace(n).is_some() {
                    return Err(format!("in (1) a second waiter holds the body: {ev:?}"));
                }
            }
            _ if seen(&ev, MapLatchParked, mapleaf(0)) => again += 1,
            _ if ended(&ev, &["Wa", "Wb"]) => {
                return Err(format!("in (1) a waiter ended: {ev:?}"));
            }
            _ => (),
        }
        if again == 1 && first.is_some() {
            break;
        }
    }
    let first = match (first, again) {
        (Some(name), 1) => name,
        (name, again) => {
            return Err(format!(
                "in (1) {again} more park reports came and the holder is {name:?}, not one and one"
            ));
        }
    };
    let second = if first == "Wa holds" {
        "Wb holds"
    } else {
        "Wa holds"
    };
    // (2) The first holder is released: the second then holds the body, is
    // released too, and both return Ok.
    holds.release(first).map_err(said)?;
    let mut second_seen = false;
    let mut dones = 0;
    for _ in 0..BOUND {
        let ev = pz.next_event()?;
        if ev == Event::Done(second) {
            second_seen = true;
            holds.release(second).map_err(said)?;
        } else if ended(&ev, &["Wa", "Wb"]) {
            dones += 1;
        }
        if dones == 2 {
            break;
        }
    }
    if !second_seen || dones != 2 {
        return Err(format!(
            "in (2) the second held the body {second_seen} and {dones} waiters ended, not two"
        ));
    }
    H::join(wa).map_err(said)?.map_err(said)?;
    H::join(wb).map_err(said)?.map_err(said)?;
    Ok(())
}

// ------------------------------------------- A-3c-B-F2 item 1: the walk past index 0

/// `poison_wait_map_latch_deep` (seed `0xA3CB_0108`; card A-3c-C-E, Work 6;
/// verdict A-3c-B's OWN-3, its follow-up A-3c-B-F2 item 1): a map-latch
/// waiter parked on a MapInner whose index in the node list is at least 1,
/// after a growth gave the map two levels, ends on the mark. Mutant
/// BROADCAST-FIRST-CELL-ONLY (`broadcast_cells` returns after index 0):
/// `Deadlock` in every execution.
#[test]
fn poison_wait_map_latch_deep() {
    let report = check(bounds(0xA3CB_0108), wait_map_latch_deep::<Shuttle>)
        .map_err(|f| format!("poison_wait_map_latch_deep: {f}"))
        .unwrap();
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
}

/// The scenario of [`poison_wait_map_latch_deep`]: `n` 1, `F` 18.
fn wait_map_latch_deep<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    // A growth gives the map two levels: MapLeaf 4 is past the cover of the
    // level-1 MapInner `(1, 0)`, the root from the open and node index 0, so
    // the map gains a level-2 root and `(1, 1)`, pushed to the node list at
    // indices 1 and 2 (`cmap.rs`'s `grow_map` pushes the root first).
    {
        let g = pool.gate_shared().map_err(said)?;
        pool.grow_map(4, &g).map_err(said)?;
    }
    let shape = pool.map_shape().map_err(said)?;
    if (shape.root_level, shape.inners) != (2, 3) {
        return Err(format!(
            "after the growth the map is {shape:?}, not a level-2 root over three nodes"
        ));
    }
    // The controller holds the body of `(1, 1)`, MapLeaf 4's parent.
    let lp = pool.latch_leaf_parent(4).map_err(said)?;
    if (lp.level(), lp.index()) != (1, 1) {
        return Err(format!(
            "MapLeaf 4's parent is ({}, {}), not (1, 1)",
            lp.level(),
            lp.index()
        ));
    }
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(MapLatchParked, mapleaf(4)).map_err(said)?;
    // W: its request counted, parked in the map latch's wait on `(1, 1)`.
    let w = {
        let pool = Arc::clone(&pool);
        let pz = Arc::clone(&pz);
        H::spawn(move || -> Result<(), StoreError> {
            let _done = DoneOnDrop { pz, name: "W" };
            let lp = pool.latch_leaf_parent(4)?;
            drop(lp);
            Ok(())
        })
    };
    let ev = pz.next_event()?;
    if !seen(&ev, MapLatchParked, mapleaf(4)) {
        return Err(format!(
            "W's first event was {ev:?}, not its park report MapLatchParked"
        ));
    }
    poison(&pool);
    let ev = pz.next_event()?;
    if ev != Event::Done("W") {
        return Err(format!(
            "after the mark the next event was {ev:?}, not Done(\"W\")"
        ));
    }
    let r_w = H::join(w).map_err(said)?;
    assert_stopped("W", &r_w, DataCorrupted)?;
    drop(lp);
    Ok(())
}

// ------------------------------------------- A-3c-B-F2 item 2: the panic protocol

shuttle::thread_local! {
    /// Whether the controller's next guard drop stands in for a panic (card
    /// A-3c-C-E, Work 7): the flag the panic probe reads, one per task of the
    /// model checker's, so that the probe answers `true` on one task only and
    /// no thread identity reaches an outcome.
    static PANICKING: Cell<bool> = const { Cell::new(false) };
}

/// The panic probe of this file's panic tests (card A-3c-C-E, Work 7), given
/// to `poison::set_panic_probe_for_tests`: the task's own flag.
fn panic_probe() -> bool {
    PANICKING.with(Cell::get)
}

/// Run `drop`, which drops one guard, as a panicking thread would (card
/// A-3c-C-E, Work 7): the task's flag is set immediately before it and
/// cleared after. While it is set `poison::thread_panicking` answers `true`
/// on this task, so the guard's two lines run as a panic's would, and no hook
/// fires on it (`Pool::fire` returns at once).
fn drop_as_panicking(drop: impl FnOnce()) {
    PANICKING.with(|on| on.set(true));
    drop();
    PANICKING.with(|on| on.set(false));
}

/// Which guard a panic test takes and drops (card A-3c-C-E, Work 7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Guard {
    /// An `ExclusiveGuard` on a page the test made resident beforehand: its
    /// `LatchExclusive` carries `MarkOnDrop` and `BroadcastOnDrop`.
    ExclusiveLatch,
    /// A `Pin` on such a page.
    Pin,
    /// A `FrameReservation` from `reserve()`.
    Reservation,
    /// A `GateHold` from `gate_shared()`.
    GateHold,
    /// A `FlipGuard` from `gate_exclusive()`.
    Flip,
    /// A `LeafParent` from `latch_leaf_parent(0)`; that its drop broadcasts is
    /// `tests/poison_reach.rs`'s (card A-4c-F1).
    MapLatch,
}

/// The marker of the page a panic test's guard is taken on.
const M_P: u8 = 0x42;

/// Take one of the five guards that need no map-latch waiter and drop it as
/// a panicking thread would (card A-3c-C-E, Work 7). Where the guard is on a
/// page, the page is one the test made resident beforehand, other than `L`.
fn take_and_drop<H: Harness>(pool: &Shared<H>, guard: Guard) -> Result<(), StoreError> {
    match guard {
        Guard::ExclusiveLatch => {
            let p = pin(pool, lpid(2), &Hold::nothing())?;
            let g = p.latch_exclusive()?;
            drop_as_panicking(|| drop(g));
            drop(p);
        }
        Guard::Pin => {
            let p = pin(pool, lpid(2), &Hold::nothing())?;
            drop_as_panicking(|| drop(p));
        }
        Guard::Reservation => {
            let held = pool.reserve()?;
            drop_as_panicking(|| drop(held));
        }
        Guard::GateHold => {
            let g = pool.gate_shared()?;
            drop_as_panicking(|| drop(g));
        }
        Guard::Flip => {
            let flip = pool.gate_exclusive()?;
            drop_as_panicking(|| drop(flip));
        }
        Guard::MapLatch => return Err(invalid("the map latch's form has no load waiter")),
    }
    Ok(())
}

/// The scenario of the five panic tests on the load wait (card A-3c-C-E,
/// Work 7; verdict A-3c-B's A-3c-B-F2 item 2; S-STORE §9.2 items 1 and 4:
/// "the panicking thread makes the mark before it releases any latch, pin or
/// the gate it holds", and "broadcasts after each latch, pin or the gate it
/// releases"), on `load_fixture` and a page `P` = LPID 2 made resident
/// beforehand: L pins page `L`, paused at `LoadPublished` (its count on the
/// `Loading` frame); W pins `L` and parks in the load wait (`Seen(LoadParked,
/// L, _)`), a queue that only the broadcast (`settled`) or the load's end
/// wakes; then the controller takes one guard, drops it as a panicking thread
/// would, and reads the next event. A guard's release never wakes `settled`
/// (a latch's queue, the gate's condition variable, or `unheld`). So a mark
/// without a broadcast leaves W parked, its wait's predicate now true with
/// no wake-up to re-test it: `Deadlock`. A broadcast without a mark wakes
/// W, which re-tests, finds the store unmarked, parks again and reports a
/// second `LoadParked` where `Done("W")` was owed: a `Violation` the
/// controller records (verdict A-3c-C-E, NIT-4).
fn panic_load_guard<H: Harness>(guard: Guard) -> Result<(), String> {
    let pool = load_fixture::<H>()?;
    let (x, p) = s3_new_page(&*pool, M_P).map_err(said)?;
    if x != 2 {
        return Err(format!("the guard's page got LPID {x}, not 2"));
    }
    drop(p);
    let l = lpid(1);
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(LoadPublished, l).map_err(said)?;
    pz.report(LoadParked, l).map_err(said)?;
    // L: holds its count on L's Loading frame; no latch, no gate, no mutex.
    let t1 = spawn_as(&pz, "L", {
        let pool = Arc::clone(&pool);
        move || pool.pin_page(l, &Hold::nothing()).map(|_| ())
    });
    let mut problem = match pz.next_event() {
        Ok(ev) if arrived(&ev, LoadPublished, l) => None,
        Ok(ev) => Some(format!(
            "L's first event was {ev:?}, not Arrived(LoadPublished)"
        )),
        Err(e) => Some(e),
    };
    let mut w = None;
    if problem.is_none() {
        // W: its count on L's Loading frame, parked in the load wait.
        w = Some(spawn_as(&pz, "W", {
            let pool = Arc::clone(&pool);
            move || pool.pin_page(l, &Hold::nothing()).map(|_| ())
        }));
        match pz.next_event() {
            Ok(ev) if seen(&ev, LoadParked, l) => {}
            Ok(ev) => {
                problem = Some(format!(
                    "W's first event was {ev:?}, not its park report LoadParked"
                ));
            }
            Err(e) => problem = Some(e),
        }
    }
    if problem.is_none()
        && let Err(e) = take_and_drop(&pool, guard)
    {
        problem = Some(format!("the guard could not be taken: {e:?}"));
    }
    if problem.is_none() {
        match pz.next_event() {
            Ok(Event::Done("W")) => {}
            Ok(ev) => {
                problem = Some(format!(
                    "after the guard's drop the next event was {ev:?}, not Done(\"W\")"
                ));
            }
            Err(e) => problem = Some(e),
        }
    }
    // L is released; both are joined; only then is the scenario judged.
    pz.release(LoadPublished, l).map_err(said)?;
    let r_w = w.map(H::join);
    let r_l = H::join(t1).map_err(said)?;
    if let Some(problem) = problem {
        return Err(problem);
    }
    let r_w = r_w
        .ok_or("W was not started")?
        .map_err(|e| format!("W's thread ended in a panic: {e}"))?;
    // W returned on the broadcast that followed the release, with the class
    // the mark made before it.
    assert_stopped("W", &r_w, InternalError)?;
    let class = pool.poison().class();
    if class != Some(InternalError) {
        return Err(format!("the class is {class:?}, not InternalError"));
    }
    // L: its load stops at its next check with the same class.
    assert_stopped("L", &r_l, InternalError)?;
    Ok(())
}

/// The scenario of [`panic_guard_map_latch`] (card A-3c-C-E, Work 7): a
/// `LeafParent`'s drop marks before it gives the body back, so here W is a
/// map-latch waiter on the same cell, as in `poison_wait_map_latch`, woken by
/// the give-back and turned away by the mark in its wait's predicate; no L.
fn panic_map_latch<H: Harness>() -> Result<(), String> {
    let pool = open_pool::<H>(18)?;
    // The controller holds the body of MapLeaf 0's parent.
    let mut lp = Some(pool.latch_leaf_parent(0).map_err(said)?);
    let pz = Arc::new(ModelPauser::<H>::new());
    pool.set_hook(Some(pz.hook()));
    pz.report(MapLatchParked, mapleaf(0)).map_err(said)?;
    // W: its request counted, parked in the map latch's wait.
    let w = spawn_as(&pz, "W", {
        let pool = Arc::clone(&pool);
        move || {
            let lp = pool.latch_leaf_parent(0)?;
            drop(lp);
            Ok(())
        }
    });
    let mut problem = match pz.next_event() {
        Ok(ev) if seen(&ev, MapLatchParked, mapleaf(0)) => None,
        Ok(ev) => Some(format!(
            "W's first event was {ev:?}, not its park report MapLatchParked"
        )),
        Err(e) => Some(e),
    };
    if problem.is_none() {
        drop_as_panicking(|| drop(lp.take()));
    }
    if problem.is_none() {
        match pz.next_event() {
            Ok(Event::Done("W")) => {}
            Ok(ev) => {
                problem = Some(format!(
                    "after the guard's drop the next event was {ev:?}, not Done(\"W\")"
                ));
            }
            Err(e) => problem = Some(e),
        }
    }
    let r_w = H::join(w).map_err(said)?;
    if let Some(problem) = problem {
        return Err(problem);
    }
    assert_stopped("W", &r_w, InternalError)?;
    let class = pool.poison().class();
    if class != Some(InternalError) {
        return Err(format!("the class is {class:?}, not InternalError"));
    }
    Ok(())
}

/// One panic test (card A-3c-C-E, Work 7): the probe is set, the same one
/// every panic test sets and none clears, and the scenario runs under its own
/// seed at the file's bounds.
fn panic_test(seed: u64, name: &str, guard: Guard) -> Result<(), String> {
    nucleus_store::poison::set_panic_probe_for_tests(Some(panic_probe));
    let report = check(bounds(seed), move || match guard {
        Guard::MapLatch => panic_map_latch::<Shuttle>(),
        _ => panic_load_guard::<Shuttle>(guard),
    })
    .map_err(|f| format!("{name}: {f}"))?;
    assert_eq!(report.executions, EXECUTIONS, "PCT's executions");
    Ok(())
}

/// `panic_guard_exclusive_latch` (seed `0xA3CB_0211`; card A-3c-C-E, Work 7;
/// the A-3c-B sweep's T001, T002 and B001): an `ExclusiveGuard`'s
/// `LatchExclusive` marks before its release and broadcasts after it.
/// Mutant PANIC-NO-MARK-latch: a second `LoadParked`, a `Violation`, in
/// every execution; PANIC-NO-BROADCAST-latch: `Deadlock` in every
/// execution.
#[test]
fn panic_guard_exclusive_latch() {
    panic_test(
        0xA3CB_0211,
        "panic_guard_exclusive_latch",
        Guard::ExclusiveLatch,
    )
    .unwrap();
}

/// `panic_guard_pin` (seed `0xA3CB_0212`; the sweep's T006 and B014): a
/// `Pin` marks before it lowers its count and broadcasts after. Rows
/// PANIC-PIN-OWN (T006) and PANIC-PIN-NO-BROADCAST (B014) alone are expected
/// to survive it, masked by the protocol of the `TableGuard` of the table
/// mutex `Pin::drop` takes, which marks before the mutex is released and
/// broadcasts after; row PANIC-PIN-WITH-TABLE, the two together with
/// `MarkOnDrop`'s mark removed, fails it in every execution (a second
/// `LoadParked`, a `Violation`: the broadcast wakes W and nothing marks).
#[test]
fn panic_guard_pin() {
    panic_test(0xA3CB_0212, "panic_guard_pin", Guard::Pin).unwrap();
}

/// `panic_guard_reservation` (seed `0xA3CB_0213`; the sweep's T007 and B015):
/// a `FrameReservation` marks before it returns its frame and broadcasts
/// after. Rows PANIC-RESERVATION-OWN and PANIC-RESERVATION-NO-BROADCAST
/// alone are masked as `panic_guard_pin`'s are; row
/// PANIC-RESERVATION-WITH-TABLE fails it in every execution (a second
/// `LoadParked`, a `Violation`, as that row does).
#[test]
fn panic_guard_reservation() {
    panic_test(0xA3CB_0213, "panic_guard_reservation", Guard::Reservation).unwrap();
}

/// `panic_guard_gate_hold` (seed `0xA3CB_0214`; the sweep's T004): a
/// `GateHold` marks before it lowers the shared count and broadcasts after.
/// Mutant PANIC-GATEHOLD (neither line runs): `Deadlock` in every
/// execution. Its halves alone: the mark removed, a second `LoadParked` (a
/// `Violation`) in every execution; the closing broadcast removed,
/// `Deadlock` in every execution.
#[test]
fn panic_guard_gate_hold() {
    panic_test(0xA3CB_0214, "panic_guard_gate_hold", Guard::GateHold).unwrap();
}

/// `panic_guard_flip` (seed `0xA3CB_0215`; the sweep's T005): a `FlipGuard`
/// marks before it clears `exclusive` and broadcasts after. Mutant
/// PANIC-FLIPGUARD (neither line runs): `Deadlock` in every execution. Its
/// halves alone: the mark removed, a second `LoadParked` (a `Violation`) in
/// every execution; the closing broadcast removed, `Deadlock` in every
/// execution.
#[test]
fn panic_guard_flip() {
    panic_test(0xA3CB_0215, "panic_guard_flip", Guard::Flip).unwrap();
}

/// `panic_guard_map_latch` (seed `0xA3CB_0216`; the sweep's T008): a
/// `LeafParent`'s drop marks before it gives the body back; the give-back
/// wakes the waiter, whom the mark turns away. Mutant PANIC-LEAFPARENT: W
/// takes the latch and returns `Ok` in every execution.
#[test]
fn panic_guard_map_latch() {
    panic_test(0xA3CB_0216, "panic_guard_map_latch", Guard::MapLatch).unwrap();
}
