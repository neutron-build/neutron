//! Card A-3c-B's fail-stop races on OS threads (Work 15.2; S-STORE §15
//! I-FAIL-STOP, its mutex variant of card S-KAPPA, and follow-ups A-3c-F4
//! and A-3c-F5): the mark before the first release, in an eviction's own
//! fail-stop code, in a panic, in a client read's pin and under the page
//! table's mutex; the check before an eviction's write; and A-3c's pending
//! flip, which restarts only after the acquisition's own pass.
//!
//! Each test: one fixture, `std::thread::scope`, A-3a's `Pauser` installed
//! with `set_hook`, so every pause names what each party holds there. The
//! controller records what it sees, releases every paused thread, joins, and
//! only then asserts; while a thread is paused it calls the pool only in
//! ways that cannot block on what that thread holds. Every wait is on an
//! event a hook or a thread sends; every bound is a count.
//!
//! Mutants: INVARIANT-NOT-POISON, LATCH-NO-POSTGRANT-CHECK
//! (`t_poison_before_unlatch_invariant`), PANIC-UNPOISONED,
//! PANIC-NO-BROADCAST (`t_poison_before_unlatch_panic`),
//! INVARIANT-NOT-POISON, HOLD-NOTHING-NO-BROADCAST
//! (`t_poison_before_unlatch_read`), MUTEX-POISON-IGNORED
//! (`t_poison_before_unlatch_mutex`), PRE-WRITE-CHECK-MISSING
//! (`poison_stops_eviction_write`), FLIP-EARLY-RETURN,
//! PASS-FLIP-AS-STARVED, PASS-NO-GEN (`flip_pending_needs_own_pass`).

mod buf_support;
mod wb_support;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use buf_support::{Event, Pauser, spawn};
use nucleus_store::StoreError;
use nucleus_store::buf::{
    Fault, FaultPoint, FrameId, FrameReservation, Hold, Hook, HookPoint, ImageKey, PageKey, Pin,
    Pool,
};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::s3_first_touch;
use wb_support::drive::{evict, evict_out, s1_flip, s3_new_page, s3_touch};
use wb_support::fail::{assert_class, assert_stopped, class_of, is_stopped};
use wb_support::file::WbFile;
use wb_support::{H_MIN_TEST, MARK, min_f, pin, wb_pool};

use HookPoint::{
    EvictWrite, EvictWritten, GateExclusiveWaiting, LatchQueued, PassEnded, Restarting, SweepEnded,
    SweepStep, TableLocked, TableLocking,
};
use Sqlstate::{DataCorrupted, InternalError};

/// The key with no page: what the gate's and the table's hooks fire with,
/// and the key of a plain reservation.
const NO_KEY: PageKey = PageKey::Lpid(0);

/// The first marker of page `L`.
const M1: u8 = 0x11;

/// The second marker of page `L`, once it is touched.
const M2: u8 = 0x12;

/// The marker of page `C`, the clean page of `flip_pending_needs_own_pass`.
const MC: u8 = 0x21;

/// The marker of page `V`, the dirty page of `flip_pending_needs_own_pass`.
const MV: u8 = 0x61;

/// A bound on events the controller skips or takes beyond the ones it
/// names: a count.
const BOUND: usize = 256;

/// The payload of the panic the panic and mutex variants raise: test code,
/// and the variant's subject (card A-3c-B, Limit 8).
struct InjectedPanic;

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of a MapLeaf.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// An error as text.
fn said<E: std::fmt::Debug>(e: E) -> String {
    format!("{e:?}")
}

/// Whether `e` is `Arrived(point, key, _)`.
fn arrived(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Arrived(p, k, _) if *p == point && *k == key)
}

/// Whether `e` is `Seen(point, key, _)`.
fn seen(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Seen(p, k, _) if *p == point && *k == key)
}

/// Whether `e` is `Done(name)`.
fn done(e: &Event, name: &str) -> bool {
    matches!(e, Event::Done(n) if *n == name)
}

/// The frame of an `Arrived` event.
fn frame_of_event(e: &Event) -> FrameId {
    match e {
        Event::Arrived(_, _, f) => *f,
        _ => FrameId(u32::MAX),
    }
}

/// The fixture of the invariant, panic, mutex and pre-write tests: the
/// file, the pool, page `L` and `L`'s frame.
type Fixture = (Arc<WbFile>, Pool<WbFile, StdPrimitives>, PageKey, FrameId);

/// A joined thread's answer: a panic of its own is an error of the test.
fn joined<T>(r: Result<T, Box<dyn std::any::Any + Send>>) -> Result<T, String> {
    r.map_err(|_| "a thread panicked".to_string())
}

/// The fixture of the invariant, panic, mutex and pre-write tests (Work
/// 15.2): `n` 3, `F` 46 (`min_f(3)`), fanout 4, `slot_count` 600, epoch 1.
/// Page `L` = LPID 1 by `s3_new_page` (marker `M1`), its pin dropped,
/// evicted to `s1`, pinned again and dropped: `L` is clean, resident and
/// unpinned. The file, the pool, `L` and `L`'s frame.
fn clean_resident() -> Result<Fixture, String> {
    assert_eq!(min_f(3), 46);
    let (file, pool) = wb_pool::<StdPrimitives>(46, 4, 600, 1, H_MIN_TEST)?;
    let (x, p) = s3_new_page(&pool, M1).map_err(said)?;
    if x != 1 {
        return Err(format!("L is LPID {x}, not 1"));
    }
    let l = lpid(x);
    drop(p);
    evict_out(&pool, l).map_err(said)?;
    {
        let p = pin(&pool, l, &Hold::nothing()).map_err(said)?;
        drop(p);
    }
    let f = pool.frame_of(l).map_err(said)?.ok_or("L is not resident")?;
    Ok((file, pool, l, f))
}

/// [`clean_resident`], then `L` pinned, touched to `M2` and dropped: `L` is
/// dirty, resident and unpinned.
fn dirty_resident() -> Result<Fixture, String> {
    let (file, pool, l, f) = clean_resident()?;
    {
        let p = pin(&pool, l, &Hold::nothing()).map_err(said)?;
        s3_touch(&pool, &p, M2).map_err(said)?;
    }
    Ok((file, pool, l, f))
}

/// The marker a pinned page carries, read under the shared latch.
fn marker_of(p: &Pin<'_, WbFile, StdPrimitives>) -> Result<u8, StoreError> {
    let g = p.latch_shared()?;
    g.get(MARK)
        .copied()
        .ok_or_else(|| StoreError::Invalid("a page shorter than the marker's byte".to_string()))
}

/// Run `body` and say whether it ended in the variant's panic, which its
/// test code catches (the panic and mutex variants' subject).
fn catches_injected(body: impl FnOnce()) -> Result<bool, String> {
    match catch_unwind(AssertUnwindSafe(body)) {
        // The panic payload is the test's own type or it is not; any other
        // is reported.
        Err(payload) => {
            if payload.downcast_ref::<InjectedPanic>().is_some() {
                Ok(true)
            } else if let Some(text) = payload.downcast_ref::<String>() {
                Err(format!("another panic: {text}"))
            } else if let Some(text) = payload.downcast_ref::<&str>() {
                Err(format!("another panic: {text}"))
            } else {
                Err("a panic whose payload is neither the test's nor text".to_string())
            }
        }
        Ok(()) => Ok(false),
    }
}

/// `t_poison_before_unlatch_invariant` (§15.1's I-FAIL-STOP row at A-3c;
/// S-STORE §15: "once a reader waits on the victim's latch (a hook in the
/// latch's wait reports it), a hook in the eviction raises an engine
/// invariant violation, as the eviction's own checks would"): the fault
/// seam of E5/E6 makes A-3c's own dirty eviction fail after its victim's
/// write, with its latch and the gate held. The reader queued on the latch
/// is granted at the release and turned away by the after-check: it gets
/// XX000 and reads no marker. Mutants INVARIANT-NOT-POISON (R is granted
/// and reads `m2`; the later calls succeed), LATCH-NO-POSTGRANT-CHECK (R
/// reads `m2`), POISON-AFTER-UNLATCH.
#[test]
fn t_poison_before_unlatch_invariant() {
    let (_file, pool, l, _f) = dirty_resident().unwrap_or_else(|e| panic!("{e}"));
    let pz = Pauser::new();
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(EvictWritten, l);
    pz.report(LatchQueued, l);
    let (first, second, r_e, m_r) = thread::scope(|s| {
        // E holds L's exclusive latch as its victim and its gate try-hold;
        // the page is written to a fresh slot; no map latch; no mutex.
        let e = spawn(s, &pz, "E", || evict(&pool, l));
        let first = pz.next_event();
        let mut second = Event::Disconnected;
        let mut r = None;
        if arrived(&first, EvictWritten, l) {
            r = Some(spawn(s, &pz, "R", || -> Result<u8, StoreError> {
                // R holds its pin on L (a count, no latch) and waits on L's
                // latch.
                let p = pin(&pool, l, &Hold::nothing())?;
                marker_of(&p)
            }));
            // R queued on L's latch, or R's end.
            second = pz.next_event();
        }
        // The fault is set, then E is released.
        pool.set_fault(Some(Fault {
            point: FaultPoint::EvictWritten,
            key: l,
        }));
        pz.release_all();
        let r_e = e.join();
        let m_r = r.map(|r| r.join());
        (first, second, r_e, m_r)
    });
    // The controller's later calls, after the joins.
    let later_gate = pool.gate_try_shared().map(|_| ());
    let later_pin = pool.pin_page(lpid(2), &Hold::nothing()).map(|_| ());
    assert!(arrived(&first, EvictWritten, l), "{first:?}");
    assert!(seen(&second, LatchQueued, l), "{second:?}");
    // E's error is `Internal`, XX000.
    let e = r_e.unwrap().unwrap_err();
    assert!(matches!(&e, StoreError::Internal(_)), "{e:?}");
    assert_eq!(class_of::<()>(&Err(e)), Some(InternalError));
    // R's result is `Stopped(InternalError)`: it read no marker.
    let r = m_r.unwrap().unwrap();
    assert_stopped("R", &r, InternalError).unwrap();
    assert_eq!(pool.poison().class(), Some(InternalError));
    assert!(is_stopped(&later_gate, InternalError), "{later_gate:?}");
    assert!(is_stopped(&later_pin, InternalError), "{later_pin:?}");
}

/// `t_poison_before_unlatch_panic` (§15: "or a panic, which the evicting
/// thread's test code catches"): the same fixture and events, but E's hook
/// panics once its pause is released, and the panicking thread's own guards
/// make the mark before they release the latch and the gate, then
/// broadcast. Mutants PANIC-UNPOISONED (R reads `m2`; the later calls
/// succeed), PANIC-NO-BROADCAST (the broadcast count does not move).
#[test]
fn t_poison_before_unlatch_panic() {
    let (_file, pool, l, _f) = dirty_resident().unwrap_or_else(|e| panic!("{e}"));
    let pz = Pauser::new();
    pz.pause_at(EvictWritten, l);
    pz.report(LatchQueued, l);
    let inner = pz.hook();
    // The hook is the pauser's, wrapped: once the pause at `EvictWritten`
    // is released it raises the variant's panic (test code; the subject).
    let hook: Hook = Arc::new(move |point, key, frame| {
        let at_pause = point == EvictWritten && key == l;
        inner(point, key, frame);
        if at_pause {
            std::panic::panic_any(InjectedPanic);
        }
    });
    pool.set_hook(Some(hook));
    let (first, second, r_e, m_r, before) = thread::scope(|s| {
        let e = spawn(s, &pz, "E", || {
            catches_injected(|| {
                let _ = evict(&pool, l);
            })
        });
        let first = pz.next_event();
        let mut second = Event::Disconnected;
        let mut r = None;
        let mut before = 0;
        if arrived(&first, EvictWritten, l) {
            r = Some(spawn(s, &pz, "R", || -> Result<u8, StoreError> {
                let p = pin(&pool, l, &Hold::nothing())?;
                marker_of(&p)
            }));
            second = pz.next_event();
            before = pool.broadcast_count();
            pz.release_all();
        }
        let r_e = e.join();
        let m_r = r.map(|r| r.join());
        (first, second, r_e, m_r, before)
    });
    // Read before any later call: a call made holding nothing that is
    // refused broadcasts on its own (Work 3.5), and would mask the answer.
    let after = pool.broadcast_count();
    let later_gate = pool.gate_try_shared().map(|_| ());
    let later_pin = pool.pin_page(lpid(2), &Hold::nothing()).map(|_| ());
    assert!(arrived(&first, EvictWritten, l), "{first:?}");
    assert!(seen(&second, LatchQueued, l), "{second:?}");
    // E caught `InjectedPanic`.
    assert!(r_e.unwrap().unwrap(), "E did not catch the injected panic");
    assert_stopped("R", &m_r.unwrap().unwrap(), InternalError).unwrap();
    assert_eq!(pool.poison().class(), Some(InternalError));
    assert!(
        after > before,
        "the broadcast count {after} did not rise past {before} during E's unwinding"
    );
    assert!(is_stopped(&later_gate, InternalError), "{later_gate:?}");
    assert!(is_stopped(&later_pin, InternalError), "{later_pin:?}");
}

/// `t_poison_before_unlatch_read` (§15: "a hook raises an engine invariant
/// violation in a client read's pin, and every later store call returns
/// XX000"): the `PinHit` seam, in a client read that holds nothing, so the
/// mark is made under the table's mutex and the wrapper broadcasts before
/// the error returns (Work 3.5). Mutants INVARIANT-NOT-POISON (a later call
/// succeeds), HOLD-NOTHING-NO-BROADCAST (the count does not move).
#[test]
fn t_poison_before_unlatch_read() {
    let (_file, pool, l, f) = clean_resident().unwrap_or_else(|e| panic!("{e}"));
    let pins_before = pool.frame_info(f).unwrap().pins;
    let before = pool.broadcast_count();
    pool.set_fault(Some(Fault {
        point: FaultPoint::PinHit,
        key: l,
    }));
    let refused = pool.pin_page(l, &Hold::nothing()).map(|_| ());
    assert!(
        matches!(&refused, Err(StoreError::Internal(_))),
        "{refused:?}"
    );
    assert_class("the client read's pin", &refused, InternalError).unwrap();
    assert_eq!(pool.poison().class(), Some(InternalError));
    assert_eq!(
        pool.broadcast_count(),
        before + 1,
        "the wrapper broadcast once"
    );
    let later_pin = pool.pin_page(lpid(2), &Hold::nothing()).map(|_| ());
    let later_gate = pool.gate_try_shared().map(|_| ());
    let later_reserve = pool.reserve().map(|_| ());
    assert_stopped("pin_page after", &later_pin, InternalError).unwrap();
    assert_stopped("gate_try_shared after", &later_gate, InternalError).unwrap();
    assert_stopped("reserve after", &later_reserve, InternalError).unwrap();
    assert_eq!(
        pool.frame_info(f).unwrap().pins,
        pins_before,
        "the count is unchanged"
    );
}

/// `t_poison_before_unlatch_mutex` (§15's mutex variant; card S-KAPPA): a
/// hook pauses A-3c's own code inside the page table's lock, and once a
/// second thread is about to take that lock (the sync layer's lock reports
/// it through `TableLocking`) the hook panics, and the panicking thread's
/// test code catches the panic. The `TableGuard` marks, releases the mutex
/// (which the panic poisons) and broadcasts; the second thread gets the
/// mutex's poison, XX000, and acts on nothing the lock guards (no
/// `TableLocked` of its own), and every later store call returns XX000.
/// MUTEX-POISON-IGNORED fails it: that hook fires, or a later call succeeds.
#[test]
fn t_poison_before_unlatch_mutex() {
    let (_file, pool, l, _f) = clean_resident().unwrap_or_else(|e| panic!("{e}"));
    let pz = Pauser::new();
    pz.pause_at(TableLocked, NO_KEY);
    let inner = pz.hook();
    let taken = Arc::new(AtomicBool::new(false));
    // The hook is the pauser's, wrapped: the first `TableLocked` is the
    // pause, and once it is released the hook raises the variant's panic
    // (test code; the subject), once.
    let hooked: Hook = {
        let taken = Arc::clone(&taken);
        Arc::new(move |point, key, frame| {
            if point == TableLocked && !taken.swap(true, Ordering::SeqCst) {
                inner(point, key, frame);
                std::panic::panic_any(InjectedPanic);
            }
            inner(point, key, frame);
        })
    };
    pool.set_hook(Some(hooked));
    let (first, locking, r_h, r_s) = thread::scope(|s| {
        // H holds the page table's mutex, inside P2, and nothing else.
        let h = spawn(s, &pz, "H", || {
            catches_injected(|| {
                let _ = pool.pin_page(l, &Hold::nothing());
            })
        });
        let first = pz.next_event();
        let mut locking = false;
        let mut s_thread = None;
        if arrived(&first, TableLocked, NO_KEY) {
            // Only now are the table's points reported.
            pz.report(TableLocking, NO_KEY);
            pz.report(TableLocked, NO_KEY);
            // S holds nothing and is about to take the mutex H holds: it
            // is blocked on that lock.
            s_thread = Some(spawn(s, &pz, "S", || pool.reserve().map(|_| ())));
            locking = seen(&pz.next_event(), TableLocking, NO_KEY);
            pz.release_all();
        }
        let r_h = h.join();
        let r_s = s_thread.map(|t| t.join());
        (first, locking, r_h, r_s)
    });
    // No `TableLocked` after H's: S acted on nothing the lock guards.
    let after = pz.drain();
    let later_gate = pool.gate_try_shared().map(|_| ());
    let later_pin = pool.pin_page(lpid(2), &Hold::nothing()).map(|_| ());
    let later_reserve = pool.reserve().map(|_| ());
    assert!(arrived(&first, TableLocked, NO_KEY), "{first:?}");
    assert!(locking, "S did not report TableLocking");
    assert!(r_h.unwrap().unwrap(), "H did not catch the injected panic");
    // S's result is an error of class XX000: the mutex's poison, from its
    // own take.
    let s_err = r_s.unwrap().unwrap().unwrap_err();
    assert!(matches!(&s_err, StoreError::Poisoned(_)), "{s_err:?}");
    assert_eq!(class_of::<()>(&Err(s_err)), Some(InternalError));
    assert!(
        after.iter().all(|e| !seen(e, TableLocked, NO_KEY)),
        "a TableLocked came after H's: {after:?}"
    );
    assert_eq!(pool.poison().class(), Some(InternalError));
    assert_stopped("gate_try_shared after", &later_gate, InternalError).unwrap();
    assert_stopped("pin_page after", &later_pin, InternalError).unwrap();
    assert_stopped("reserve after", &later_reserve, InternalError).unwrap();
}

/// `poison_stops_eviction_write` (Work 5's before-a-write check; §9.2 item
/// 5: "every writer checks the mark immediately before it writes"): the
/// evictor paused before `write_at`, the controller poisons, and the
/// evictor's own check stops the write. Mutant PRE-WRITE-CHECK-MISSING (E
/// writes).
#[test]
fn poison_stops_eviction_write() {
    let (file, pool, l, f) = dirty_resident().unwrap_or_else(|e| panic!("{e}"));
    let pz = Pauser::new();
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(EvictWrite, l);
    let (first, writes_at_pause, r_e) = thread::scope(|s| {
        // E holds L's latch and its gate try-hold, before `write_at`.
        let e = spawn(s, &pz, "E", || evict(&pool, l));
        let first = pz.next_event();
        let mut writes_at_pause = 0;
        if arrived(&first, EvictWrite, l) {
            writes_at_pause = file.writes().len();
            // The controller poisons: S3's stand-in, holding nothing.
            let _ = pool.fail_stop(
                StoreError::Corrupt("S3: a stand-in gated operation".into()),
                (),
            );
            pz.release_all();
        }
        let r_e = e.join();
        (first, writes_at_pause, r_e)
    });
    assert!(arrived(&first, EvictWrite, l), "{first:?}");
    let e = r_e.unwrap().unwrap_err();
    assert_stopped::<()>("E", &Err(e), DataCorrupted).unwrap();
    assert_eq!(
        file.writes().len(),
        writes_at_pause,
        "a write came after the pause"
    );
    assert_eq!(pool.frame_of(l).unwrap(), Some(f));
    assert!(
        pool.map_pin_info(f).unwrap().holds_dirty_pin,
        "L is still dirty"
    );
}

/// The fixture of `flip_pending_needs_own_pass` (A-3c's
/// `flip_pending_rechecks_free`'s): `n` 1, `F` 18, fanout 4, `slot_count`
/// 600, epoch 1. Page `V` by `s3_new_page`, dirty at epoch 1, its MapLeaf
/// held by V's §4.1 pin. The pool and V's LPID.
fn flip_fixture() -> Result<(Pool<WbFile, StdPrimitives>, u64), String> {
    assert_eq!(min_f(1), 18);
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST)?;
    let (v, p) = s3_new_page(&pool, MV).map_err(said)?;
    drop(p);
    let m0 = pool
        .frame_of(mapleaf(0))
        .map_err(said)?
        .ok_or("M is not resident")?;
    if pool.map_pin_info(m0).map_err(said)?.dirty_pins != 1
        || pool.frame_info(m0).map_err(said)?.pins != 1
    {
        return Err("only V's §4.1 pin holds M".to_string());
    }
    Ok((pool, v))
}

/// The other 13 ordinary frames of the fixture, reserved by the controller:
/// none is free (card A-3c-C, Work 10: 3 fewer than card A-3c's 16, the
/// pool's 3 last frames at `F` 18 being the epoch-copy reserve's, with two
/// ordinary frames in use).
fn all_reserved<'p>(
    pool: &'p Pool<WbFile, StdPrimitives>,
) -> Result<Vec<FrameReservation<'p, WbFile, StdPrimitives>>, String> {
    let mut reserved = Vec::new();
    for _ in 0..13 {
        reserved.push(pool.reserve().map_err(said)?);
    }
    if pool.stats().map_err(said)?.free != 0 {
        return Err("a frame is free in the fixture".to_string());
    }
    Ok(reserved)
}

/// Page `C` of `flip_pending_needs_own_pass` (a) and (b), in place of one
/// reservation: made by `s3_new_page`, evicted by `evict_out`, pinned again,
/// its pin dropped: clean, resident, unpinned. Its LPID and its frame.
fn clean_page(
    pool: &Pool<WbFile, StdPrimitives>,
    reserved: &mut Vec<FrameReservation<'_, WbFile, StdPrimitives>>,
) -> Result<(u64, FrameId), String> {
    drop(reserved.pop());
    let (c, p) = s3_new_page(pool, MC).map_err(said)?;
    drop(p);
    evict_out(pool, lpid(c)).map_err(said)?;
    {
        let p = pin(pool, lpid(c), &Hold::nothing()).map_err(said)?;
        drop(p);
    }
    let f_c = pool
        .frame_of(lpid(c))
        .map_err(said)?
        .ok_or("C is not resident")?;
    Ok((c, f_c))
}

/// `flip_pending_needs_own_pass` (Work 8; follow-up A-3c-F5): a pending
/// flip restarts only after the acquisition's own pass. Mutants
/// FLIP-EARLY-RETURN (a) and (b), PASS-FLIP-AS-STARVED (c), PASS-NO-GEN
/// (b).
#[test]
fn flip_pending_needs_own_pass() {
    flip_case_a().unwrap_or_else(|e| panic!("(a): {e}"));
    flip_case_b().unwrap_or_else(|e| panic!("(b): {e}"));
    flip_case_c().unwrap_or_else(|e| panic!("(c): {e}"));
}

/// How many passes T may end after the controller let go of C's latch in
/// `flip_pending_needs_own_pass` (a) before it takes C (card A-3c-C-C, Work
/// 10b: A-3c-C-B-F4): a count, with slack over the one pass a correct build
/// ends there.
const PASSES_AFTER_RELEASE: usize = 4;

/// The controller's reader of T's events in case (a): the next one past the
/// reported `SweepStep`s, which is the paused `SweepEnded` or a restart.
fn next_past_steps(pz: &Pauser) -> Result<Event, String> {
    for _ in 0..BOUND {
        let ev = pz.next_event();
        if seen(&ev, SweepStep, NO_KEY) {
            continue;
        }
        return Ok(ev);
    }
    Err("the step bound passed without an event past the steps".to_string())
}

/// The controller's reader of T's events: the next one that is neither a
/// `SweepStep` nor a `SweepEnded` (both reported, both many).
fn next_past_sweeps(pz: &Pauser) -> Result<Event, String> {
    for _ in 0..BOUND {
        let ev = pz.next_event();
        if seen(&ev, SweepStep, NO_KEY) || seen(&ev, SweepEnded, NO_KEY) {
            continue;
        }
        return Ok(ev);
    }
    Err("the step bound passed without an event past the sweeps".to_string())
}

/// (a) C's latch is held by the controller: T's sweep finds C busy and
/// passes V over for the flip; released at `SweepEnded`, T must look again
/// (a `SweepStep`), never restart; once the latch is let go, T takes C.
fn flip_case_a() -> Result<(), String> {
    let (pool, _v) = flip_fixture()?;
    let mut reserved = all_reserved(&pool)?;
    let (c, f_c) = clean_page(&pool, &mut reserved)?;
    // The controller holds C's latch, no pin.
    let victim = pool
        .try_victim(f_c)
        .map_err(said)?
        .ok_or("C's latch is not free for the controller")?;
    let hold = pool.gate_shared().map_err(said)?;
    let pz = Pauser::new();
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(SweepEnded, NO_KEY);
    pz.report(GateExclusiveWaiting, NO_KEY);
    pz.report(SweepStep, NO_KEY);
    pz.report(Restarting, NO_KEY);
    let (seen_x, first_t, next, after, r_t, r_x) = thread::scope(|s| -> Result<_, String> {
        // X holds its registration: every gate try now fails.
        let x = spawn(s, &pz, "X", || s1_flip(&pool).map_err(said));
        let seen_x = seen(&pz.next_event(), GateExclusiveWaiting, NO_KEY);
        // T has passed V over for the pending flip; it holds nothing.
        let t = spawn(s, &pz, "T", || {
            pool.reserve_with(&Hold::nothing())
                .map(|r| r.frame())
                .map_err(said)
        });
        // T's sweep, step by step, then its end, where it is paused.
        let first_t = next_past_steps(&pz)?;
        let mut next = Event::Disconnected;
        if arrived(&first_t, SweepEnded, NO_KEY) {
            pz.release_all();
            for _ in 0..BOUND {
                let ev = pz.next_event();
                if seen(&ev, SweepStep, NO_KEY) || seen(&ev, Restarting, NO_KEY) {
                    next = ev;
                    break;
                }
            }
        }
        // The controller lets go of C's latch, so that T's next look can take
        // it.
        drop(victim);
        // Card A-3c-C-B (Work 9.10): the gate stays held until T is done or
        // restarts. Before that card V, dirty from before the flip, was
        // passed over once the flip had run too, so the flip's timing did not
        // matter; the acquisition now writes it (§5.2's previous-epoch
        // write), and V, not C, could be the frame T takes. With the flip
        // still pending, T's second look passes V over as its first did and
        // takes C.
        let mut after = Event::Disconnected;
        if seen(&next, SweepStep, NO_KEY) {
            // Each of T's busy looks while C was latched reports its
            // `SweepStep`s, and how many looks it made is set by how long the
            // controller held the latch, not by any code: a controller
            // descheduled before `drop(victim)` lets them pass `BOUND`. They
            // are skipped without counting, so the bound stays on the events
            // a correct build bounds (card A-3c-C-B, RW-1). What is bounded
            // is the passes T ends once C's latch was let go (card
            // A-3c-C-C, Work 10b: A-3c-C-B-F4): each ends with a
            // `SweepEnded`, reported from here on, since the pause at it was
            // released above. A correct build ends at most the pass in
            // progress at the release before T's next look takes C; a T that
            // busy-retries forever ends pass after pass, and the count fails
            // the test instead of hanging it (the gate's G7).
            pz.report(SweepEnded, NO_KEY);
            let mut passes = 0;
            let mut others = 0;
            while others < BOUND && passes <= PASSES_AFTER_RELEASE {
                let ev = pz.next_event();
                if seen(&ev, SweepStep, NO_KEY) {
                    continue;
                }
                if seen(&ev, SweepEnded, NO_KEY) {
                    passes += 1;
                    if passes > PASSES_AFTER_RELEASE {
                        after = ev;
                        break;
                    }
                    continue;
                }
                others += 1;
                after = ev;
                break;
            }
        }
        // A T that waits for the flip ends once the gate is let go.
        drop(hold);
        pz.release_all();
        let r_t = t.join();
        let r_x = x.join();
        drop(reserved);
        Ok((seen_x, first_t, next, after, r_t, r_x))
    })?;
    let _ = c;
    assert!(seen_x, "X did not report GateExclusiveWaiting");
    assert!(arrived(&first_t, SweepEnded, NO_KEY), "{first_t:?}");
    assert!(
        seen(&next, SweepStep, NO_KEY),
        "T's next event was {next:?}, not SweepStep"
    );
    assert!(
        done(&after, "T"),
        "T's event after its second look was {after:?}, not its end"
    );
    let got = joined(r_t)??;
    if got != f_c {
        return Err(format!("T took {got:?}, not C's frame {f_c:?}"));
    }
    assert_eq!(joined(r_x)??, 2, "X's flip");
    Ok(())
}

/// (b) C is pinned by the controller: T's own pass finds C pinned and passes
/// V over for the flip, and T holds nothing at `PassEnded`. The pin is
/// dropped (an unheld event that frees no frame), then T is released: T
/// must look again, never restart, and takes C.
fn flip_case_b() -> Result<(), String> {
    let (pool, _v) = flip_fixture()?;
    let mut reserved = all_reserved(&pool)?;
    let (_c, f_c) = clean_page(&pool, &mut reserved)?;
    // The controller holds a pin on C.
    let c_pin = pin(&pool, lpid(_c), &Hold::nothing()).map_err(said)?;
    let mut hold = Some(pool.gate_shared().map_err(said)?);
    let pz = Pauser::new();
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(PassEnded, NO_KEY);
    pz.report(GateExclusiveWaiting, NO_KEY);
    pz.report(SweepStep, NO_KEY);
    pz.report(SweepEnded, NO_KEY);
    pz.report(Restarting, NO_KEY);
    let (seen_x, first_t, restarts, r_t, r_x) = thread::scope(|s| -> Result<_, String> {
        let x = spawn(s, &pz, "X", || s1_flip(&pool).map_err(said));
        let seen_x = seen(&pz.next_event(), GateExclusiveWaiting, NO_KEY);
        let t = spawn(s, &pz, "T", || {
            pool.reserve_with(&Hold::nothing())
                .map(|r| r.frame())
                .map_err(said)
        });
        let first_t = next_past_sweeps(&pz)?;
        let mut restarts = 0;
        if arrived(&first_t, PassEnded, NO_KEY) {
            // The unheld event that frees no frame, then T's release.
            drop(c_pin);
            pz.release_all();
            // Card A-3c-C-B (Work 9.10): the gate stays held while the
            // controller reads on, until T is done or restarts. Before that
            // card V, dirty from before the flip, was passed over once the
            // flip had run too; the acquisition now writes it (§5.2's
            // previous-epoch write), and V, not C, could be the frame T
            // takes. With the flip still pending, T's next look passes V
            // over as its first did and takes C.
            let mut restarted = false;
            for _ in 0..BOUND {
                let ev = pz.next_event();
                if seen(&ev, Restarting, NO_KEY) {
                    restarts += 1;
                    restarted = true;
                }
                if done(&ev, "T") || restarted {
                    break;
                }
            }
            // A T that waits for the flip ends once the gate is let go.
            drop(hold.take());
            pz.release_all();
        }
        let r_t = t.join();
        let r_x = x.join();
        drop(hold);
        drop(reserved);
        Ok((seen_x, first_t, restarts, r_t, r_x))
    })?;
    assert!(seen_x, "X did not report GateExclusiveWaiting");
    assert!(arrived(&first_t, PassEnded, NO_KEY), "{first_t:?}");
    assert_eq!(restarts, 0, "T restarted");
    let got = joined(r_t)??;
    if got != f_c {
        return Err(format!("T took {got:?}, not C's frame {f_c:?}"));
    }
    assert_eq!(joined(r_x)??, 2, "X's flip");
    Ok(())
}

/// (c) No C: T's own pass passes V over for the flip and T waits for it
/// holding nothing; the controller then lets the flip run, and T's
/// acquisition takes V's frame: V is now written as a previous-epoch victim
/// (S-STORE §5.2, card A-3c-C-B's Work 5a) where it was passed over before,
/// which answered `PoolStarved`. T is paused before that write, and the
/// controller pre-touches V's MapLeaf through S3's first touch, right after
/// the flip: the victim's entry set would otherwise meet the touch check,
/// which refuses a MapLeaf dirty in the pool at the flip.
fn flip_case_c() -> Result<(), String> {
    let (pool, v) = flip_fixture()?;
    let f_v = pool
        .frame_of(lpid(v))
        .map_err(said)?
        .ok_or("V has no frame")?;
    // The controller's pin on V's MapLeaf, for the pre-touch: a resident hit,
    // which no gate hold stands in the way of.
    let m0 = pin(&pool, mapleaf(0), &Hold::nothing()).map_err(said)?;
    let reserved = all_reserved(&pool)?;
    let hold = pool.gate_shared().map_err(said)?;
    let pz = Pauser::new();
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(EvictWrite, lpid(v));
    pz.report(GateExclusiveWaiting, NO_KEY);
    pz.report(SweepStep, NO_KEY);
    pz.report(SweepEnded, NO_KEY);
    pz.report(PassEnded, NO_KEY);
    pz.report(Restarting, NO_KEY);
    let (seen_x, first_t, next, at_write, epochs, r_t, r_x) =
        thread::scope(|s| -> Result<_, String> {
            let x = spawn(s, &pz, "X", || s1_flip(&pool).map_err(said));
            let seen_x = seen(&pz.next_event(), GateExclusiveWaiting, NO_KEY);
            let t = spawn(s, &pz, "T", || {
                pool.reserve_with(&Hold::nothing()).map(|r| r.frame())
            });
            let first_t = next_past_sweeps(&pz)?;
            let next = pz.next_event();
            // The controller lets the flip run.
            drop(hold);
            // Card A-3c-C-B (Work 9.10): after the flip T's acquisition writes
            // V. It is paused before the write, holding V's latch and the gate:
            // there the controller pre-touches V's MapLeaf, once the flip has
            // run.
            let mut at_write = Event::Disconnected;
            let mut epochs = (0u32, false);
            if seen(&next, Restarting, NO_KEY) {
                for _ in 0..BOUND {
                    let ev = pz.next_event();
                    if arrived(&ev, EvictWrite, lpid(v)) || done(&ev, "T") {
                        at_write = ev;
                        break;
                    }
                }
                if arrived(&at_write, EvictWrite, lpid(v)) {
                    epochs.0 = pool.epoch().map_err(said)?;
                    s3_first_touch(&pool, &m0, 0).map_err(said)?;
                    epochs.1 = true;
                }
            }
            pz.release_all();
            let r_t = t.join();
            let r_x = x.join();
            drop(reserved);
            Ok((seen_x, first_t, next, at_write, epochs, r_t, r_x))
        })?;
    drop(m0);
    assert!(seen_x, "X did not report GateExclusiveWaiting");
    assert!(seen(&first_t, PassEnded, NO_KEY), "{first_t:?}");
    assert!(seen(&next, Restarting, NO_KEY), "{next:?}");
    assert!(
        arrived(&at_write, EvictWrite, lpid(v)),
        "T's event after the flip was {at_write:?}, not its write of V"
    );
    assert_eq!(frame_of_event(&at_write), f_v, "the victim is V's frame");
    // The flip had run when T reached its write, and the MapLeaf was
    // pre-touched there.
    assert_eq!(epochs, (2, true));
    let got = match joined(r_t)? {
        Ok(got) => got,
        Err(e) => {
            return Err(format!(
                "T's acquisition answered {e:?} where V's frame {f_v:?} was expected"
            ));
        }
    };
    if got != f_v {
        return Err(format!("T took {got:?}, not V's frame {f_v:?}"));
    }
    assert_eq!(joined(r_x)??, 2, "X's flip");
    assert_eq!(pool.epoch().map_err(said)?, 2);
    // V's write is recorded for image 1 (§5.2), and nothing poisoned.
    let listed = pool
        .image_record(ImageKey::Lpid(v))
        .map_err(said)?
        .ok_or("V's previous-epoch write left no record")?;
    assert_eq!(listed.epoch, 1);
    assert_eq!(pool.poison().class(), None);
    Ok(())
}
