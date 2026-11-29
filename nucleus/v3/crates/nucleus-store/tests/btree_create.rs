//! `create` and §5.6's allocation arm on `btree` (card A-4a-B, Work 12;
//! S-STORE §5.6 "Restart", §4.1 "Growth", §5.4 "The load", §6.3, §6.8
//! "CreateTree", §9.2): the empty leaf root and its events, the map's growth,
//! the restart that finds its MapLeaf made, the emptied MapLeaf's dropped pin,
//! the restart bound, the creation's wait for a load, damage at a creation,
//! and the restart that meets a poisoned store; then, from the card's rework
//! (A-4a-B-F1 (b), (c) and (g)), the pins A2 keeps, the restart's order and
//! its kept frame, and the restart for a frame.
//!
//! Each threaded test: `std::thread::scope`; a `Pauser` on the pool for the
//! pool's own points and a `Steer` on the tree for its events.
//! `restart_drops_emptied_mapleaf` and `create_waits_for_load_unlatched` run
//! on a 128-frame store for two callers (`2 × F_min(2)`, `F_min(2)` = 64),
//! where a second thread runs, so no frame acquisition in them waits;
//! `create_restarts_for_no_frame` runs on a 34-frame store at the pool floor,
//! where the test holds every frame on purpose. The controller records what
//! it sees, releases every paused thread, joins, and only then asserts; while
//! a thread is paused the controller calls the pool only in ways that need
//! nothing the paused thread holds. No test waits on time: a runaway restart
//! loop fails its `Steer` budget, and a thread a `Steer` controls reports its
//! end to it (`Steer::spawn`), as one a `Pauser` controls does
//! (`buf_support::spawn`), so a changed event sequence fails the test instead
//! of hanging it.
//!
//! Mutants: MAPLEAF-CREATE-AGAIN (`restart_finds_mapleaf_made`), A4-NO-GROWTH
//! (`create_grows_map`), RESTART-KEEPS-EMPTY-MAPLEAF
//! (`restart_drops_emptied_mapleaf`), ALLOC-RETRY-LOWEST
//! (`create_restart_bound`), CREATE-WAIT-UNDER-MAPLEAF
//! (`create_waits_for_load_unlatched`), CREATE-EXISTS-ACCEPTED and
//! POISON-AFTER-RELEASE (`create_exists_is_damage`), RESTART-ON-STOPPED
//! (`create_restart_meets_poison`); and, each rule made a pass-through: A2's
//! kept pins (`create_keeps_the_mapleaf_pins_from_taken`), the emptied pin
//! dropped after the new one is pinned and the reserved frame dropped at a
//! restart (`restart_drops_emptied_pin_before_pinning_another`), and the
//! restart for a frame that reserves nothing, reserves by a try, or is
//! followed by a second reservation (`create_restarts_for_no_frame`).

mod btree_support;
mod buf_support;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;

use btree_support::{
    FANOUT, Steer, SteerEvent, TS, TreeFile, ek, evict_all, evict_out, frame_of, free_lpid,
    invalid, leak_check, pin, pins_on, probe, said, store,
};
use buf_support::{Event, Pauser, spawn};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, RestartCause, TreeEvent, TreeHook};
use nucleus_store::buf::{FrameId, FrameState, Hold, HookPoint, PageKey, Pin, PinOutcome, Pool};
use nucleus_store::page;
use nucleus_store::poison::Sqlstate;

/// Lock a test mutex, recovering from poison: a panicking test thread must
/// not turn a record into a second panic.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a hook of these tests records for the test's own thread (card
/// A-4a-B's rework): a list of readings, each an answer or its error as text.
type Readings<T> = Arc<Mutex<Vec<Result<T, String>>>>;

/// [`Readings`], each reading named by the tree event it was taken at.
type NamedReadings<T> = Arc<Mutex<Vec<(&'static str, Result<T, String>)>>>;

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of the MapLeaf at index `i`.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// A store for two threads: 128 frames, `2 × F_min(2)` with `F_min(2)` = 64.
fn two_caller_store() -> Result<(Arc<TreeFile>, Pool<TreeFile>), StoreError> {
    assert_eq!(btree_support::f_min(2, 5), 64);
    store(4096, 128, FANOUT, 2)
}

/// On a fresh store `create` returns a tree whose root is LPID 1, with the
/// events of one restart at the MapLeaf that does not exist yet; a second
/// `create` makes LPID 2 with no restart (card A-4a-B, Work 12; §6.3, §6.8).
#[test]
fn create_makes_empty_leaf_root() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a fresh store");
    let steer = Steer::new();
    steer.restart_budget(8);
    let tree = BTree::create_with_hook(&pool, steer.hook()).expect("create");
    assert_eq!(tree.root(), 1, "the root is LPID 1");
    assert_eq!(
        steer.log(),
        vec![
            TreeEvent::GateAcquired,
            TreeEvent::BeforeAlloc { lpids: 1 },
            TreeEvent::GateReleased { mutated: false },
            TreeEvent::Restart {
                cause: RestartCause::NeedMapLeaf(0),
                mutated: false,
            },
            TreeEvent::RestartPinned,
            TreeEvent::GateAcquired,
            TreeEvent::BeforeAlloc { lpids: 1 },
            TreeEvent::FirstMutation,
            TreeEvent::Allocated { lpids: vec![1] },
            TreeEvent::GateReleased { mutated: true },
        ],
        "the events of the creation, in order"
    );
    let stats = tree.check().expect("the new tree checks");
    assert_eq!((stats.height, stats.pages), (1, 1));
    assert_eq!(tree.pages().expect("pages"), vec![1]);
    assert_eq!(tree.get(&ek(1, TS)).expect("get"), None);
    assert_eq!(tree.seek_ge(&[]).expect("seek_ge"), None);
    // A second `create` makes LPID 2 with no restart.
    let seen = steer.log().len();
    let second = BTree::create_with_hook(&pool, steer.hook()).expect("the second create");
    assert_eq!(second.root(), 2);
    let later = steer.log()[seen..].to_vec();
    assert!(
        later
            .iter()
            .all(|e| !matches!(e, TreeEvent::Restart { .. })),
        "the second create restarted: {later:?}"
    );
    leak_check(&pool, &[tree, second]).expect("no leak");
}

/// With a test fanout of 2, 40 `create`s need MapLeafs past the map's first
/// level: the arm's restarts grow the map (§4.1 "Growth", I-MAP-GROW), every
/// tree is the LPID `create` returned, and no LPID leaks (card A-4a-B, Work
/// 12; mutant A4-NO-GROWTH).
#[test]
fn create_grows_map() {
    let (_file, pool) = store(4096, 128, 2, 1).expect("a store");
    let steer = Steer::new();
    steer.restart_budget(64);
    let mut trees: Vec<BTree<'_, TreeFile>> = Vec::new();
    for root in 1..=40u64 {
        let tree = BTree::create_with_hook(&pool, steer.hook()).expect("a create");
        assert_eq!(tree.root(), root, "the root is the LPID create returned");
        tree.check().expect("the new tree checks");
        trees.push(tree);
    }
    let shape = pool.map_shape().expect("the map's shape");
    assert!(
        shape.root_level > 1,
        "the arm's restarts did not grow the map"
    );
    assert_eq!(
        trees.iter().map(BTree::root).collect::<Vec<u64>>(),
        (1..=40).collect::<Vec<u64>>(),
        "the roots are 1 to 40"
    );
    leak_check(&pool, &trees).expect("no leak");
}

/// A4's exists branch (card A-4a-B, Work 12; §5.6 "Restart": "It looks in the
/// page table first, as a pin does"; mutant MAPLEAF-CREATE-AGAIN): three
/// `create`s take LPIDs 1–3, so MapLeaf 1 does not exist; tree A restarts for
/// it, and at that `Restart`, when A holds no latch and no gate, the hook on
/// the same thread makes tree B, whose own restart makes MapLeaf 1 and maps
/// B's root there; A's A4 then finds it, and `CreateReady` fired for the
/// MapLeaf exactly once.
#[test]
fn restart_finds_mapleaf_made() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a fresh store");
    let pool = Arc::new(pool);
    for _ in 0..3 {
        drop(BTree::create(&pool).expect("a create"));
    }
    assert_eq!(pool.lpid_stats().expect("stats").next_lpid, 4);
    assert_eq!(
        pool.frame_of(mapleaf(1)).expect("frame_of"),
        None,
        "MapLeaf 1 does not exist"
    );
    // The pool's hook counts `CreateReady` for MapLeaf 1.
    let ready = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&ready);
    pool.set_hook(Some(Arc::new(move |point, key, _frame| {
        if point == HookPoint::CreateReady && key == mapleaf(1) {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    })));
    // The tree's hook: at A's `Restart`, on the same thread, tree B.
    let once = Arc::new(AtomicBool::new(false));
    let made: Arc<Mutex<Option<Result<u64, StoreError>>>> = Arc::new(Mutex::new(None));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let once = Arc::clone(&once);
        let made = Arc::clone(&made);
        Arc::new(move |event: &TreeEvent| {
            if matches!(
                event,
                TreeEvent::Restart {
                    cause: RestartCause::NeedMapLeaf(1),
                    ..
                }
            ) && !once.swap(true, Ordering::SeqCst)
            {
                *lock(&made) = Some(BTree::create(&pool).map(|t| t.root()));
            }
        })
    };
    let a = BTree::create_with_hook(&pool, hook).expect("tree A");
    let b_root = match &*lock(&made) {
        Some(Ok(root)) => *root,
        other => panic!("tree B was not made at A's restart: {other:?}"),
    };
    assert_eq!(
        ready.load(Ordering::SeqCst),
        1,
        "CreateReady fired for MapLeaf 1 exactly once"
    );
    assert_eq!(a.root() / FANOUT, 1, "A's root is under MapLeaf 1");
    assert_eq!(b_root / FANOUT, 1, "B's root is under MapLeaf 1");
    let b = BTree::at(&pool, b_root);
    a.check().expect("A checks");
    b.check().expect("B checks");
    leak_check(
        &pool,
        &[
            a,
            b,
            BTree::at(&pool, 1),
            BTree::at(&pool, 2),
            BTree::at(&pool, 3),
        ],
    )
    .expect("no leak");
}

/// What the controller of `restart_drops_emptied_mapleaf` recorded, in the
/// order it saw it: each event it took, each of its `create`s' answer, and
/// what it read of `A`'s frame at T1's second `RestartPinned`.
#[derive(Debug, Default)]
struct Record {
    /// The events the controller took from the `Steer`, in order.
    events: Vec<SteerEvent>,
    /// The controller's `create`s of the trees that empty `A`, in order: the
    /// root each made, or its error as text.
    took: Vec<Result<u64, String>>,
    /// At T1's second `RestartPinned`, `A`'s frame through the pool: its pin
    /// count and its §4.1 pin count, or the error as text.
    a: Option<Result<(u64, u64), String>>,
}

impl Record {
    /// Take the next event of the `Steer` and keep it. `false` once one says
    /// T1 ended or no sender is left (nothing the script waits for can come
    /// from T1 any more), or once it is not an event `expected` names: a
    /// pause that arrives out of order holds T1, so the wait for the awaited
    /// event would never end (A-4a-B-F3). The record then fails the test.
    fn next(&mut self, steer: &Steer, expected: impl Fn(&SteerEvent) -> bool) -> bool {
        let event = steer.next_event();
        let going = !event.is_end() && expected(&event);
        self.events.push(event);
        going
    }

    /// Read `A`'s frame through the pool: its pin count and its §4.1 pin
    /// count, the answer kept as it came.
    fn read_a(&mut self, pool: &Pool<TreeFile>, a: PageKey) {
        self.a = Some(
            frame_of(pool, a)
                .and_then(|f| {
                    let pins = pool.frame_info(f).map(|i| i.pins)?;
                    let dirty_pins = pool.map_pin_info(f).map(|i| i.dirty_pins)?;
                    Ok((pins, dirty_pins))
                })
                .map_err(said),
        );
    }
}

/// The controller's script for `restart_drops_emptied_mapleaf`: a record and
/// nothing else, so the test asserts on it after T1 is released and joined
/// (card A-4a-B's "For the gate": a changed event sequence fails the test
/// instead of hanging it). It takes four events, each step the one it
/// awaits; at one that says T1 ended, or that is another event, it stops,
/// since the rest of the script waits for what T1, ended or held at a pause
/// that came out of order, cannot send (A-4a-B-F3).
fn script(steer: &Steer, pool: &Pool<TreeFile>, a: PageKey) -> Record {
    let mut record = Record::default();
    let restart = |e: &SteerEvent| matches!(e, SteerEvent::Seen("restart", _));
    let arrived = |tag: &'static str| move |e: &SteerEvent| matches!(e, SteerEvent::Arrived(at) if *at == tag);
    // 1. T1's first restart: for `A`, cold.
    if !record.next(steer, restart) {
        return record;
    }
    // 2. T1's retry, about to take its LPIDs under `A`, which it pins.
    if !record.next(steer, arrived("alloc")) {
        return record;
    }
    // The controller takes every LPID left under `A`, one at a time; T1
    // holds the gate shared, a frame and its pin on `A`, none of which a
    // `create` needs.
    for _ in 0..3 {
        record
            .took
            .push(BTree::create(pool).map(|t| t.root()).map_err(said));
    }
    steer.release("alloc");
    // 3. T1's second restart: `A` is emptied.
    if !record.next(steer, restart) {
        return record;
    }
    // 4. T1 pinned the next MapLeaf and dropped `A`'s pin: it is paused
    // there, holding no latch and nothing of the table's.
    if !record.next(steer, arrived("pinned")) {
        return record;
    }
    record.read_a(pool, a);
    steer.release("pinned");
    record
}

/// A restart drops an emptied MapLeaf's pin (card evidence for
/// RESTART-KEEPS-EMPTY-MAPLEAF; §5.6 "Restart": "Each such restart drops the
/// pin of every MapLeaf left with no free LPID before it pins another"; S-STORE
/// §15.1's pool-floor variant, judged at A-4a-E). Four `create`s take LPIDs
/// 1–4, so MapLeaf `A` = 1 exists and holds `next_lpid` 5; `evict_all` makes
/// `A` cold. T1's `create` restarts for `A` and pins it; at its retry's
/// `BeforeAlloc` the controller takes every LPID left under `A` with three
/// `create`s; T1 then restarts again with `EmptiedMapLeaf(A)`, and at its
/// `RestartPinned` no operation holds a pin on `A` but `A`'s own §4.1 pins.
/// The controller records all of that, releases T1, joins it, and only then
/// does the test assert.
#[test]
fn restart_drops_emptied_mapleaf() {
    let (_file, pool) = two_caller_store().expect("a store");
    for _ in 0..4 {
        drop(BTree::create(&pool).expect("a create"));
    }
    assert_eq!(pool.lpid_stats().expect("stats").next_lpid, 5);
    evict_all(&pool).expect("everything evicted");
    let a = mapleaf(1);
    let steer = Steer::new();
    steer.restart_budget(8);
    steer.report("restart", |e: &TreeEvent| {
        matches!(e, TreeEvent::Restart { .. })
    });
    // The retry's `BeforeAlloc` is T1's second; the pause after its second
    // restart is T1's second `RestartPinned`.
    let allocs = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&allocs);
    steer.pause_when("alloc", move |e: &TreeEvent| {
        matches!(e, TreeEvent::BeforeAlloc { .. }) && count.fetch_add(1, Ordering::SeqCst) == 1
    });
    let pinned = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&pinned);
    steer.pause_when("pinned", move |e: &TreeEvent| {
        matches!(e, TreeEvent::RestartPinned) && count.fetch_add(1, Ordering::SeqCst) == 1
    });
    let (t1_out, record) = thread::scope(|s| {
        // T1 runs `create` of tree U; its end, by a panic included, reaches
        // the controller as `Done("T1")`.
        let t1 = steer.spawn(s, "T1", || {
            BTree::create_with_hook(&pool, steer.hook()).map(|t| t.root())
        });
        let record = script(&steer, &pool, a);
        steer.release_all();
        let t1_out = t1.join();
        (t1_out, record)
    });
    let Record { events, took, a } = record;
    assert_eq!(
        events,
        vec![
            SteerEvent::Seen(
                "restart",
                TreeEvent::Restart {
                    cause: RestartCause::NeedMapLeaf(1),
                    mutated: false
                }
            ),
            SteerEvent::Arrived("alloc"),
            SteerEvent::Seen(
                "restart",
                TreeEvent::Restart {
                    cause: RestartCause::EmptiedMapLeaf(1),
                    mutated: false
                }
            ),
            SteerEvent::Arrived("pinned"),
        ],
        "the events of T1's two restarts, in order"
    );
    assert_eq!(took, vec![Ok(5), Ok(6), Ok(7)], "the LPIDs left under A");
    let (pins, dirty_pins) = a
        .expect("A's frame at T1's second RestartPinned")
        .expect("A's frame was read");
    assert_eq!(dirty_pins, 3, "one §4.1 pin per dirty root under A");
    assert_eq!(pins, dirty_pins, "an operation still holds a pin on A");
    let root = t1_out.expect("T1 did not panic").expect("T1's create");
    assert_eq!(root, 8, "U's root is under the next MapLeaf");
    assert_eq!(root / FANOUT, 2);
    assert_eq!(steer.restarts(), 2);
    let trees: Vec<BTree<'_, TreeFile>> = (1..=8).map(|x| BTree::at(&pool, x)).collect();
    leak_check(&pool, &trees).expect("no leak");
}

/// The restart bound (card evidence for ALLOC-RETRY-LOWEST, judged at
/// A-4a-C; §5.6 "Restart": "with no concurrent allocation and no change to its
/// path, an allocation restarts at most once in all; each further restart is
/// charged to LPIDs another operation took or to a change another operation
/// made to its path ... a free only adds LPIDs"). Five `create`s make spares
/// at LPIDs 1–5, whose handles are dropped; `evict_all`; so `next_lpid` is 6,
/// under MapLeaf 1, which is cold and maps spares 4 and 5. At each `Restart`
/// of the next `create`, a hook on the same thread frees the next of spares
/// 1, 2 and 3 and evicts MapLeaf 0, up to three times: a free takes no LPID
/// and changes no path, so one restart suffices.
#[test]
fn create_restart_bound() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a fresh store");
    let pool = Arc::new(pool);
    let spares: Vec<BTree<'_, TreeFile>> = (0..5)
        .map(|_| BTree::create(&pool).expect("a spare"))
        .collect();
    assert_eq!(
        spares.iter().map(BTree::root).collect::<Vec<u64>>(),
        vec![1, 2, 3, 4, 5]
    );
    drop(spares);
    evict_all(&pool).expect("everything evicted");
    assert_eq!(pool.lpid_stats().expect("stats").next_lpid, 6);
    let freed = Arc::new(AtomicUsize::new(0));
    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let steer = Steer::new();
    steer.restart_budget(4);
    let inner = steer.hook();
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let freed = Arc::clone(&freed);
        let errors = Arc::clone(&errors);
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            if !matches!(event, TreeEvent::Restart { .. }) {
                return;
            }
            // The same thread, holding no latch and no gate.
            let n = freed.fetch_add(1, Ordering::SeqCst);
            if n < 3 {
                let spare = u64::try_from(n).unwrap_or(u64::MAX) + 1;
                let out =
                    free_lpid(&pool, spare, FANOUT).and_then(|_old| evict_out(&pool, mapleaf(0)));
                if let Err(e) = out {
                    lock(&errors).push(format!("at restart {n}: {e:?}"));
                }
            }
        })
    };
    let tree = BTree::create_with_hook(&pool, hook).expect("create");
    assert!(
        lock(&errors).is_empty(),
        "the hook's free or eviction failed: {:?}",
        lock(&errors)
    );
    assert_eq!(tree.root(), 6, "the tree is rooted at 6 after one restart");
    assert_eq!(freed.load(Ordering::SeqCst), 1, "the hook ran once");
    assert_eq!(steer.restarts(), 1, "exactly one restart");
    assert!(
        !pool.lpid_is_free(6).expect("lpid_is_free"),
        "6 is allocated"
    );
    // Spares 2–5 are allocated and unreachable: counted as such.
    let trees: Vec<BTree<'_, TreeFile>> = (2..=5)
        .map(|x| BTree::at(&pool, x))
        .chain(std::iter::once(tree))
        .collect();
    leak_check(&pool, &trees).expect("no leak");
}

/// A creation waits for a load holding no map latch (card evidence for
/// CREATE-WAIT-UNDER-MAPLEAF on `create`'s creation; S-STORE §5.4 "The load":
/// "the creation waits for that load to end and looks again, holding no map
/// latch"; §15.1's case (l), judged at A-4a-E). The next LPID `K`, its MapLeaf
/// resident and made; T1, a test-only pin (S3), runs `pin_page(Lpid(K),
/// &Hold::nothing())`, paused at `LoadPublished`; T3 runs `create`, which
/// allocates `K`, finds it `Loading` and waits; at T3's `LoadWaiting` report
/// for `K` the controller pins `MapLeaf(K / 4)` and records `probe` of it,
/// then releases T1. A `false` probe poisons the store first, so every wait
/// ends and the test fails on its record instead of hanging.
#[test]
fn create_waits_for_load_unlatched() {
    let (_file, pool) = two_caller_store().expect("a store");
    let first = BTree::create(&pool).expect("a tree");
    let k = pool.lpid_stats().expect("stats").next_lpid;
    assert_eq!(first.root() + 1, k);
    assert!(
        pool.frame_of(mapleaf(k / FANOUT))
            .expect("frame_of")
            .is_some(),
        "K's MapLeaf is resident"
    );
    let pauser = Pauser::new();
    pool.set_hook(Some(pauser.hook()));
    pauser.pause_at(HookPoint::LoadPublished, lpid(k));
    pauser.report(HookPoint::LoadWaiting, lpid(k));
    let (arrived, seen, probe_at_report, t1_out, t3_out) = thread::scope(|s| {
        // T1, a test-only pin (S3), loads `K`, of which no page is mapped,
        // and is paused once its frame is published.
        let t1 = spawn(s, &pauser, "T1", || {
            pool.pin_page(lpid(k), &Hold::nothing())
                .map(|outcome| matches!(outcome, PinOutcome::Unmapped))
        });
        let arrived = pauser.next_event();
        // Then T3 runs `create`, which allocates `K`.
        let t3 = spawn(s, &pauser, "T3", || BTree::create(&pool).map(|t| t.root()));
        // T3's `LoadWaiting` for `K`: T1 is the loader and fires none.
        let seen = pauser.next_event();
        let probed: Option<Result<bool, String>> = match &seen {
            Event::Seen(point, at, _) if *point == HookPoint::LoadWaiting && *at == lpid(k) => {
                let out = pin(&pool, mapleaf(k / FANOUT), &Hold::nothing()).and_then(|p| probe(&p));
                Some(out.map_err(|e| format!("{e:?}")))
            }
            _ => None,
        };
        if probed == Some(Ok(false)) {
            // The creation holds the MapLeaf's latch while it waits: T1's
            // load needs that latch, so end every wait (§9.2) and let the
            // test fail on its record.
            let _ = pool.fail_stop(
                StoreError::Corrupt("S3: a stand-in gated operation".into()),
                (),
            );
        }
        pauser.release_all();
        let t1_out = t1.join();
        let t3_out = t3.join();
        (arrived, seen, probed, t1_out, t3_out)
    });
    assert!(
        matches!(arrived, Event::Arrived(point, at, _) if point == HookPoint::LoadPublished && at == lpid(k)),
        "T1 did not pause at K's LoadPublished: {arrived:?}"
    );
    assert!(
        matches!(seen, Event::Seen(point, at, _) if point == HookPoint::LoadWaiting && at == lpid(k)),
        "T3 did not report LoadWaiting for K: {seen:?}"
    );
    assert_eq!(
        probe_at_report,
        Some(Ok(true)),
        "the creation holds the MapLeaf's latch while it waits for the load"
    );
    assert!(
        t1_out.expect("T1 did not panic").expect("T1's pin"),
        "T1's pin is not Unmapped"
    );
    let root = t3_out.expect("T3 did not panic").expect("T3's create");
    assert_eq!(root, k, "T3's tree is rooted at K");
    let tree = BTree::at(&pool, root);
    // One frame holds `K`, with T3's page.
    let f = frame_of(&pool, lpid(k)).expect("K's frame");
    let p = pin(&pool, lpid(k), &Hold::nothing()).expect("K pinned");
    assert_eq!(p.frame(), f);
    let g = p.latch_exclusive().expect("K latched");
    let header = page::read_header(&g).expect("K's header");
    drop(g);
    drop(p);
    assert_eq!(
        (header.kind, header.id),
        (page::Kind::Leaf, k),
        "the frame holds T3's leaf page"
    );
    tree.check().expect("the new tree checks");
}

/// A creation that finds its LPID's page live is damage (S-STORE §5.4 "The
/// load": "A frame that holds an allocated LPID's page live is damage (XX001,
/// §9.2)"; mutants CREATE-EXISTS-ACCEPTED, POISON-AFTER-RELEASE): a live
/// root's LPID is released while its page is resident and not freed, so the
/// bitmap calls a live LPID free; the next `create` allocates it, and its
/// creation answers `Corrupt` with the mark made before its first release.
#[test]
fn create_exists_is_damage() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a fresh store");
    let first = BTree::create(&pool).expect("a tree");
    let r = first.root();
    drop(first);
    pool.release_lpid(r).expect("the live root's LPID released");
    // The pool's hook records, at the first `Unpinned` after A-3a's `Pinned`
    // of `Lpid(r)`, the mark's class.
    let seen_pinned = Arc::new(AtomicBool::new(false));
    let record: Arc<Mutex<Option<Option<Sqlstate>>>> = Arc::new(Mutex::new(None));
    let poison: Arc<nucleus_store::poison::Poison> = Arc::clone(pool.poison());
    let seen = Arc::clone(&seen_pinned);
    let rec = Arc::clone(&record);
    pool.set_hook(Some(Arc::new(move |point, key, _frame| {
        if point == HookPoint::Pinned && key == lpid(r) {
            seen.store(true, Ordering::SeqCst);
        } else if point == HookPoint::Unpinned && seen.load(Ordering::SeqCst) {
            let mut record = lock(&rec);
            if record.is_none() {
                *record = Some(poison.class());
            }
        }
    })));
    let before = pool.broadcast_count();
    let err = BTree::create(&pool).expect_err("a creation that finds its LPID live");
    assert!(matches!(err, StoreError::Corrupt(_)), "{err:?}");
    assert_eq!(
        *lock(&record),
        Some(Some(Sqlstate::DataCorrupted)),
        "the mark did not precede the first release"
    );
    assert!(
        pool.broadcast_count() > before,
        "the poison did not broadcast"
    );
    // Every later call returns it.
    let later = BTree::create(&pool).expect_err("create on a stopped store");
    assert!(
        matches!(later, StoreError::Stopped(Sqlstate::DataCorrupted)),
        "{later:?}"
    );
    let tree = BTree::at(&pool, r);
    let got = tree.get(&ek(1, TS)).expect_err("get on a stopped store");
    assert!(
        matches!(got, StoreError::Stopped(Sqlstate::DataCorrupted)),
        "{got:?}"
    );
    let said = tree.check().expect_err("check on a stopped store");
    assert!(said.contains("stopped by an earlier failure"), "{said}");
}

/// A restart that meets a poisoned store ends there (§9.2 item 2: "every call
/// into the store returns the error"; mutant RESTART-ON-STOPPED): the hook
/// poisons the store at `create`'s first `Restart`, and `create` returns
/// `Stopped(DataCorrupted)` after exactly one `Restart`, with no panic from
/// the restart budget.
#[test]
fn create_restart_meets_poison() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a fresh store");
    let pool = Arc::new(pool);
    let steer = Steer::new();
    steer.restart_budget(3);
    let inner = steer.hook();
    let once = Arc::new(AtomicBool::new(false));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let once = Arc::clone(&once);
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            if matches!(event, TreeEvent::Restart { .. }) && !once.swap(true, Ordering::SeqCst) {
                pool.fail_stop(
                    StoreError::Corrupt("S3: a stand-in gated operation".into()),
                    (),
                );
            }
        })
    };
    let err = BTree::create_with_hook(&pool, hook).expect_err("create meets a poisoned store");
    assert!(
        matches!(err, StoreError::Stopped(Sqlstate::DataCorrupted)),
        "{err:?}"
    );
    assert_eq!(steer.restarts(), 1, "exactly one Restart");
    assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
}

/// A frame's own pins (card A-4a-B's rework): how many pins it has, less the
/// §4.1 pins the dirty pages under it hold on it, which belong to no
/// operation (S-STORE §4.1: a dirty page pins its MapLeaf).
fn own_pins(pool: &Pool<TreeFile>, key: PageKey) -> Result<u64, StoreError> {
    let f = frame_of(pool, key)?;
    let pins = pool.frame_info(f)?.pins;
    let dirty = pool.map_pin_info(f)?.dirty_pins;
    Ok(pins.saturating_sub(dirty))
}

/// A2, the pins the operation keeps (card A-4a-B's rework; A-4a-B-F1 (b);
/// S-STORE §5.4's third term: "the MapLeafs one gated operation pins for the
/// LPIDs it allocates or frees, at most one per LPID"; §5.6 "Restart": "A
/// restarted allocation keeps the MapLeaf pins its restart took"): from
/// `Taken` to the creation the operation holds one pin of its own on its
/// LPID's MapLeaf, and A2 drops neither kind. On a fresh store the first
/// `create` restarts for MapLeaf 0, and its pin is the restart's: A-3c's
/// allocator pins, of the LPIDs' MapLeafs, only those the operation does not
/// already hold (its L3). The second `create` takes no restart, and its pin
/// is the allocation's own. The hook reads the frame's own pins at
/// `FirstMutation` and at `Allocated` of each.
#[test]
fn create_keeps_the_mapleaf_pins_from_taken() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a fresh store");
    let pool = Arc::new(pool);
    let pins_at: NamedReadings<u64> = Arc::new(Mutex::new(Vec::new()));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let pins_at = Arc::clone(&pins_at);
        Arc::new(move |event: &TreeEvent| match event {
            TreeEvent::FirstMutation => {
                // Before the allocation answers its LPIDs: MapLeaf 0's, under
                // which the store's first two LPIDs lie.
                let read = own_pins(&pool, mapleaf(0)).map_err(said);
                lock(&pins_at).push(("first", read));
            }
            TreeEvent::Allocated { lpids } => {
                let read = lpids
                    .first()
                    .ok_or_else(|| invalid("Allocated named no LPID"))
                    .and_then(|x| own_pins(&pool, mapleaf(x / FANOUT)));
                lock(&pins_at).push(("allocated", read.map_err(said)));
            }
            _ => {}
        })
    };
    let first = BTree::create_with_hook(&pool, hook.clone()).expect("the first create");
    let second = BTree::create_with_hook(&pool, hook).expect("the second create");
    assert_eq!((first.root(), second.root()), (1, 2));
    assert_eq!(
        *lock(&pins_at),
        vec![
            ("first", Ok(1)),
            ("allocated", Ok(1)),
            ("first", Ok(1)),
            ("allocated", Ok(1))
        ],
        "from Taken to the creation each operation holds one pin of its own on \
         its LPID's MapLeaf: the first create's is its restart's, the second's \
         its allocation's"
    );
    leak_check(&pool, &[first, second]).expect("no leak");
}

/// The restart drops an emptied MapLeaf's pin before it pins another
/// (§5.6 "Restart": "Each such restart drops the pin of every MapLeaf left
/// with no free LPID before it pins another"; card A-4a-B's rework;
/// A-4a-B-F1 (c)), and keeps the frame its attempt reserved across each
/// restart (§5.6 "Restart": it keeps "its reservation's pages"). The fixture
/// of `restart_drops_emptied_mapleaf` on one thread: at the first `Restart`
/// the hook, on the same thread, makes the three trees that empty `A`. The
/// pool's hook reads `A`'s frame when A4 is about to create the next
/// MapLeaf: `A` then holds its §4.1 pins and no operation's. The tree's hook
/// reads how many frames are reserved at each `Restart`: the first attempt's
/// frame is still one more than before the operation.
#[test]
fn restart_drops_emptied_pin_before_pinning_another() {
    let (_file, pool) = two_caller_store().expect("a store");
    let pool = Arc::new(pool);
    for _ in 0..4 {
        drop(BTree::create(&pool).expect("a create"));
    }
    assert_eq!(pool.lpid_stats().expect("stats").next_lpid, 5);
    evict_all(&pool).expect("everything evicted");
    let a = mapleaf(1);
    let b = mapleaf(2);
    // The pool's hook: `A`'s frame when A4 is about to create MapLeaf 2.
    let a_at_create: Readings<(u64, u64)> = Arc::new(Mutex::new(Vec::new()));
    pool.set_hook(Some(Arc::new({
        let pool = Arc::clone(&pool);
        let a_at_create = Arc::clone(&a_at_create);
        move |point, key, _frame| {
            if point == HookPoint::CreateReady && key == b {
                let read = pins_on(&pool, a).and_then(|pins| {
                    // What `A`'s frame must be left with: its §4.1 pins.
                    let dirty =
                        frame_of(&pool, a).and_then(|f| pool.map_pin_info(f).map(|i| i.dirty_pins));
                    dirty.map(|dirty_pins| (pins, dirty_pins))
                });
                lock(&a_at_create).push(read.map_err(said));
            }
        }
    })));
    // The tree's hook: the reserved frames at each `Restart`, and at the
    // first the three `create`s, on the same thread, which then holds no
    // latch and no gate.
    // How many frames are reserved before the operation. `stats()`'s count
    // holds A-3c-C's epoch-copy reserve too, `Reserved` from construction, so
    // each count below is read against this one.
    let base = pool.stats().expect("stats").reserved;
    let steer = Steer::new();
    steer.restart_budget(8);
    let inner = steer.hook();
    let reserved_at: Readings<u32> = Arc::new(Mutex::new(Vec::new()));
    let took: Arc<Mutex<Vec<Result<u64, String>>>> = Arc::new(Mutex::new(Vec::new()));
    let once = Arc::new(AtomicBool::new(false));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let reserved_at = Arc::clone(&reserved_at);
        let took = Arc::clone(&took);
        let once = Arc::clone(&once);
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            if let TreeEvent::Restart { cause, .. } = event {
                lock(&reserved_at).push(pool.stats().map(|s| s.reserved).map_err(said));
                if matches!(cause, RestartCause::NeedMapLeaf(1))
                    && !once.swap(true, Ordering::SeqCst)
                {
                    for _ in 0..3 {
                        lock(&took).push(BTree::create(&pool).map(|t| t.root()).map_err(said));
                    }
                }
            }
        })
    };
    let tree = BTree::create_with_hook(&pool, hook).expect("create");
    assert_eq!(
        *lock(&took),
        vec![Ok(5), Ok(6), Ok(7)],
        "the LPIDs left under A, taken by the hook"
    );
    let causes: Vec<RestartCause> = steer
        .log()
        .into_iter()
        .filter_map(|e| match e {
            TreeEvent::Restart { cause, .. } => Some(cause),
            _ => None,
        })
        .collect();
    assert_eq!(
        causes,
        vec![
            RestartCause::NeedMapLeaf(1),
            RestartCause::EmptiedMapLeaf(1)
        ],
        "the restarts, in order"
    );
    assert_eq!(
        *lock(&reserved_at),
        vec![Ok(base + 1), Ok(base + 1)],
        "at each Restart, the frames reserved before the operation and the one its \
         first attempt reserved"
    );
    assert_eq!(
        *lock(&a_at_create),
        vec![Ok((3, 3))],
        "A's frame when A4 made MapLeaf 2: its pins, and its §4.1 pins"
    );
    assert_eq!(tree.root(), 8, "the root is under the next MapLeaf");
    assert_eq!(tree.root() / FANOUT, 2);
    let trees: Vec<BTree<'_, TreeFile>> = (1..=8).map(|x| BTree::at(&pool, x)).collect();
    leak_check(&pool, &trees).expect("no leak");
}

/// A restart for a frame (card A-4a-B's rework; A-4a-B-F1 (g); S-STORE §5.3:
/// "with no evictable frame it releases its latches and restarts"; §5.4: "A
/// thread that cannot pin a frame because every frame is pinned waits for an
/// unpin"; §5.6 "Restart": the restart "reserves holding nothing"): every
/// frame that an acquisition can reach is resident and pinned, as holds at
/// the pool floor would hold them, so `create`'s try under the gate answers
/// `None`. The restart releases the gate, reserves holding nothing, and waits
/// for an unpin. At that wait the controller gives one pin back, and the
/// waiting reserve takes that frame, the only one it can take. The frame is
/// then the operation's: the retry reserves no second one.
///
/// T2 is a test-only pin (S3): it takes a pin on every page and ends once
/// they are made, the pins living on in a list the controller holds. The
/// pin given back is an LPID page's, whose eviction leaves every MapLeaf
/// resident, so the retry's allocation is the same whatever frame it is.
/// The controller keeps the other pins until T1 has ended, since T1's try
/// must still find no frame on its retry, and gives them all up if T1 waits
/// for an unpin a second time, so that no wait of T1's can outlive the
/// script.
///
/// The controller waits on the `Pauser` alone: T1's waits for an unpin and
/// both threads' `Done` come there, and it joins T1 only once T1's `Done`
/// has come and it holds nothing. So a T1 that ends early, by the restart
/// budget or by an error, ends the script instead of hanging it. It records,
/// joins, and only then does the test assert.
#[test]
fn create_restarts_for_no_frame() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let pool = Arc::new(pool);
    let frames = pool.frames();
    // More pages than frames, so that frames run out.
    for _ in 0..frames + 8 {
        drop(BTree::create(&pool).expect("a create"));
    }
    let x = pool.lpid_stats().expect("stats").next_lpid;
    // The next LPID's MapLeaf resident, then pages until no frame is free.
    drop(pin(&pool, mapleaf(x / FANOUT), &Hold::nothing()).expect("the MapLeaf pinned"));
    for page in 1..x {
        if pool.frame_of(lpid(page)).expect("frame_of").is_none() {
            drop(pin(&pool, lpid(page), &Hold::nothing()).expect("the page pinned"));
        }
    }
    // The frames that hold a page. The pool's last `R_EPOCH` frames are card
    // A-3c-C's epoch-copy reserve, `Reserved` from construction and beyond
    // every frame acquisition (S-STORE §5.6 "Reserve"), so they are none of
    // these, and the acquisitions above never reached them.
    let mut holders: Vec<(FrameId, PageKey)> = Vec::new();
    for f in 0..frames {
        let info = pool.frame_info(FrameId(f)).expect("a frame's info");
        if info.state == FrameState::Resident {
            holders.push((FrameId(f), info.key.expect("a resident frame holds a page")));
        }
    }
    let stats = pool.stats().expect("stats");
    assert_eq!(stats.free, 0, "no frame is free");
    assert_eq!(
        usize::try_from(stats.reserved).expect("a count past usize"),
        pool.reserve_frames().len(),
        "the reserved frames are the epoch-copy reserve's, and only those"
    );
    assert_eq!(
        usize::try_from(stats.resident).expect("a count past usize"),
        holders.len(),
        "every frame but the reserve's holds a page"
    );
    // How many frames are reserved before the operation. `stats()`'s count
    // holds A-3c-C's epoch-copy reserve too, so each count below is read
    // against this one.
    let base = stats.reserved;
    // The frame whose pin is given back.
    let (spare_frame, _spare) = holders
        .iter()
        .copied()
        .find(|(_, key)| matches!(key, PageKey::Lpid(_)))
        .expect("a frame holds an LPID page");
    // T2's pins, for the controller to give back.
    let held: Arc<Mutex<Vec<Pin<'_, TreeFile>>>> = Arc::new(Mutex::new(Vec::new()));
    let pauser = Pauser::new();
    pool.set_hook(Some(pauser.hook()));
    // A plain reservation's acquisition has no key: LPID 0, which is null.
    pauser.report(HookPoint::UnpinWait, lpid(0));
    // The tree's hook: the log, the budget, and how many frames are reserved
    // at the `Restart`, at the `RestartPinned` and at the retry's
    // `BeforeAlloc`, read on T1's own thread.
    let steer = Steer::new();
    steer.restart_budget(4);
    let inner = steer.hook();
    let reserved_at: NamedReadings<u32> = Arc::new(Mutex::new(Vec::new()));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let reserved_at = Arc::clone(&reserved_at);
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            let at = match event {
                TreeEvent::Restart { .. } => "restart",
                TreeEvent::RestartPinned => "pinned",
                TreeEvent::BeforeAlloc { .. } => "before_alloc",
                _ => return,
            };
            let read = pool.stats().map(|s| s.reserved).map_err(said);
            lock(&reserved_at).push((at, read));
        })
    };
    let (t2_out, t2_done, seen, at_wait, waits, t1_out) = thread::scope(|s| {
        // T2, a test-only pin (S3), takes a pin on every page; it ends once
        // they are made, and its pins live on in the controller's list.
        let t2 = spawn(s, &pauser, "T2", || {
            for (_, key) in &holders {
                let pin = match pool.pin_page(*key, &Hold::nothing())? {
                    PinOutcome::Pinned(p) => p,
                    PinOutcome::Unmapped => {
                        return Err(invalid("a page the test made resident is unmapped"));
                    }
                };
                lock(&held).push(pin);
            }
            Ok(())
        });
        let t2_out = t2.join();
        // T2's own `Done`, taken before T1 starts, so that every event the
        // script takes next is T1's or one of T1's waits.
        let t2_done = pauser.next_event();
        // T1 runs `create`.
        let t1 = spawn(s, &pauser, "T1", || {
            BTree::create_with_hook(&pool, hook).map(|t| t.root())
        });
        // T1's waits for an unpin, if it comes to any: T2 is gone, so T1 is
        // the only thread that can wait. At a wait T1 holds nothing and the
        // table's mutex is free.
        let mut at_wait: Option<Result<(u32, u32), String>> = None;
        let mut waits = 0usize;
        let seen = loop {
            let event = pauser.next_event();
            match &event {
                Event::Seen(point, at, _) if *point == HookPoint::UnpinWait && *at == lpid(0) => {
                    let mut held = lock(&held);
                    if waits == 0 {
                        at_wait = Some(
                            pool.stats()
                                .map(|s| (s.reserved, s.unpin_waiters))
                                .map_err(said),
                        );
                        // The one pin given back: T1's reserve takes that
                        // frame, the only one it can take.
                        if let Some(at) = held.iter().position(|p| p.frame() == spare_frame) {
                            drop(held.remove(at));
                        }
                    } else {
                        // A second wait: everything is given back.
                        held.clear();
                    }
                    waits += 1;
                }
                _ => break event,
            }
        };
        pauser.release_all();
        // From here the controller holds nothing of the pool's, so it can
        // join T1 whatever T1 waits for.
        lock(&held).clear();
        let t1_out = t1.join();
        (t2_out, t2_done, seen, at_wait, waits, t1_out)
    });
    t2_out
        .expect("T2 did not panic")
        .expect("T2's pins on every page");
    assert!(
        matches!(t2_done, Event::Done("T2")),
        "T2 did not end after its pins were made: {t2_done:?}"
    );
    assert!(
        matches!(seen, Event::Done("T1")),
        "T1 did not end while the controller held the other pins: {seen:?}"
    );
    assert_eq!(waits, 1, "T1's waits for an unpin");
    assert_eq!(
        at_wait,
        Some(Ok((base, 1))),
        "at its wait the restart holds no frame of its own, and it is the one waiter"
    );
    assert_eq!(
        steer.log(),
        vec![
            TreeEvent::GateAcquired,
            TreeEvent::GateReleased { mutated: false },
            TreeEvent::Restart {
                cause: RestartCause::NoFrame,
                mutated: false
            },
            TreeEvent::RestartPinned,
            TreeEvent::GateAcquired,
            TreeEvent::BeforeAlloc { lpids: 1 },
            TreeEvent::FirstMutation,
            TreeEvent::Allocated { lpids: vec![x] },
            TreeEvent::GateReleased { mutated: true },
        ],
        "one restart for a frame, then the creation"
    );
    assert_eq!(
        *lock(&reserved_at),
        vec![
            ("restart", Ok(base)),
            ("pinned", Ok(base + 1)),
            ("before_alloc", Ok(base + 1))
        ],
        "at the Restart the operation holds no frame of its own; at the RestartPinned \
         the one the restart reserved; at the retry's BeforeAlloc that one and no other"
    );
    let root = t1_out.expect("T1 did not panic").expect("T1's create");
    assert_eq!(root, x, "the root is the next LPID");
    assert_eq!(pool.stats().expect("stats").unpin_waiters, 0);
    let trees: Vec<BTree<'_, TreeFile>> = (1..=x).map(|p| BTree::at(&pool, p)).collect();
    leak_check(&pool, &trees).expect("no leak");
}
