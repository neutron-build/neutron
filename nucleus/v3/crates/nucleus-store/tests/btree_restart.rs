//! The writer's restarts on `btree` (card A-4a-E, Work 2; A-4a-C-F2's
//! remainder (b), (c), (d) and (e); S-STORE §5.3, §5.4 "What a pin finds" and
//! "The load", §5.6 "Restart", §6.4, §9.2): the insert's restart for a frame
//! at the pool floor, the extra frames a retry releases, the kept dirty-MapLeaf
//! pin a retry releases, a creation that finds its LPID's page live, and A2's
//! pin drop after `Taken`.
//!
//! Each store is at 4096 bytes, fanout 4, with 34 frames for one caller
//! (`F_min(1)`). A `Steer` logs every test's tree events with a restart budget
//! of 6. `insert_restarts_for_no_frame` is the threaded test: `std::thread::scope`,
//! a `Pauser` on the pool for the pool's own points and a `Steer` on the tree
//! for its events. Its controller records what it sees, releases every paused
//! thread, joins, and only then asserts; while T1 waits it probes the leaf root
//! through a try, which cannot wait, and calls the pool only in table-only
//! reads. The other four run on one thread: a tree hook, at an event whose
//! thread holds no latch and no gate, makes the calls of the stand-in S3 on the
//! same thread. No test waits on time: a runaway restart loop fails its
//! `Steer` budget.
//!
//! Mutants (the A-4a-C gate's sweep): G04 NOFRAME-WAITS-UNDER-LATCH and G61
//! NOFRAME-RESERVES-ONE (`insert_restarts_for_no_frame`; G47
//! L6-RESTART-ON-NONE-ONLY is equivalent there), G27 L6-EXTRA-KEPT
//! (`insert_releases_frames_its_retry_does_not_need`), G02
//! KEEP-UNNEEDED-DIRTY-PIN (`retry_releases_an_unneeded_dirty_mapleaf_pin`),
//! G29 EXISTS-ACCEPTED (`split_creation_finds_a_live_page`), G28
//! A2-KEEPS-ALL-HELD (`alloc_drops_held_pins_it_took_nothing_under`).
//! Card A-4a-F (S-STORE 7.28: one restart pins every MapLeaf an allocation's
//! retry needs): `alloc_straddle_restarts_once`, the regression of the
//! livelock A-4a-E-B-F2, kills FRESH-ONE-LEAF, RESTART-PINS-FIRST-ONLY and
//! the Base's behaviour through the `restart budget`; and
//! `alloc_drops_held_pins_it_took_nothing_under` runs with one restart.

mod btree_support;
mod buf_support;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;

use btree_support::{
    FANOUT, Shape, Steer, TreeFile, build, build_inner_over, evict_all, frame_of, free_lpid,
    invalid, leak_check, make_mapleaf, pin, probe, said, store,
};
use buf_support::{Event, Pauser, spawn};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Inserted, RestartCause, TreeEvent, TreeHook};
use nucleus_store::buf::{FrameId, FrameState, Hold, HookPoint, PageKey, Pin, PinOutcome, Pool};
use nucleus_store::page;
use nucleus_store::poison::Sqlstate;

/// Lock a test mutex, recovering from poison: a panicking test thread must
/// not turn a record into a second panic.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of the MapLeaf at index `i`.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// A frame's own pins (card A-4a-B's rework; `btree_create.rs`'s helper,
/// copied): how many pins it has, less the §4.1 pins the dirty pages under it
/// hold on it, which belong to no operation (S-STORE §4.1: a dirty page pins
/// its MapLeaf).
fn own_pins(pool: &Pool<TreeFile>, key: PageKey) -> Result<u64, StoreError> {
    let f = frame_of(pool, key)?;
    let pins = pool.frame_info(f)?.pins;
    let dirty = pool.map_pin_info(f)?.dirty_pins;
    Ok(pins.saturating_sub(dirty))
}

/// What a hook of these tests records for the test's own thread: a list of
/// readings, each an answer or its error as text.
type Readings<T> = Arc<Mutex<Vec<Result<T, String>>>>;

/// [`Readings`], each reading named by the tree event it was taken at.
type NamedReadings<T> = Arc<Mutex<Vec<(&'static str, Result<T, String>)>>>;

/// One reading a hook makes once, or `None` before it made it.
type OptionReading<T> = Arc<Mutex<Option<Result<T, String>>>>;

/// A fixture's leaf cell: an entry key and its entry value, as `build` and
/// `insert` take them.
#[derive(Clone)]
struct Cell {
    /// The entry key.
    key: Vec<u8>,
    /// The entry value.
    value: Vec<u8>,
}

/// The cell as `btree_support::build` takes it.
fn shape_cell(c: &Cell) -> btree_support::Cell {
    btree_support::Cell {
        key: c.key.clone(),
        value: c.value.clone(),
    }
}

/// The cost of a leaf cell: a 4-byte slot, the 6-byte `klen`/`vlen` header,
/// the key and the value (§3.1's layout), as the fixtures compute it.
fn cell_cost(c: &Cell) -> usize {
    4 + 6 + c.key.len() + c.value.len()
}

/// A cell of the entry `(user_key, ts)` whose live value fills it to `cost`
/// bytes: `cost − 10` split between the key the entry layout gives and the
/// value (the tag byte, then `0x5A` bytes), as `btree_split.rs` makes its cells.
fn cell_of_cost(user_key: &[u8], ts: u64, cost: usize) -> Result<Cell, StoreError> {
    let key = nucleus_store::entry::entry_key(user_key, ts);
    let vlen = cost
        .checked_sub(10)
        .and_then(|c| c.checked_sub(key.len()))
        .ok_or_else(|| invalid("a cell's cost is below its key's"))?;
    if vlen == 0 {
        return Err(invalid("a cell's value would have no tag byte"));
    }
    let value = btree_support::live(&vec![0x5A; vlen - 1])?;
    Ok(Cell { key, value })
}

/// A user key of `len` bytes: `byte`, then `len − 2` bytes of `fill`, then
/// `last`; no zero bytes, so its entry key is `len + 10` bytes.
fn user_key_ending(byte: u8, fill: u8, last: u8, len: usize) -> Vec<u8> {
    let mut k = vec![fill; len];
    if let Some(first) = k.first_mut() {
        *first = byte;
    }
    if let Some(l) = k.last_mut() {
        *l = last;
    }
    k
}

/// A maximum cell at `ps`: a user key of `K_MAX − 10` bytes, `0xFF` then
/// `0x01`s ending in `last`, at `ts`, of the cost of one maximum leaf cell
/// (§3.2: four of them fill a page).
fn max_cell(ps: u32, last: u8, ts: u64) -> Result<Cell, StoreError> {
    let k_len = page::k_max(ps as usize) - 10;
    cell_of_cost(
        &user_key_ending(0xFF, 0x01, last, k_len),
        ts,
        page::max_leaf_cost(ps as usize),
    )
}

/// The four maximum cells a full leaf root holds: user keys ending in 1 to 4,
/// at ts 5, in key order.
fn max_cells(ps: u32) -> Result<Vec<Cell>, StoreError> {
    (1..=4u8).map(|i| max_cell(ps, i, 5)).collect()
}

/// The cell that splits a leaf root holding [`max_cells`]: the next user key,
/// ending in 5, at ts 7, a maximum cell.
fn max_new(ps: u32) -> Result<Cell, StoreError> {
    max_cell(ps, 5, 7)
}

/// Pin page `x` holding nothing and drop the pin: its load leaves it
/// resident, clean, and for an LPID page its MapLeaf resident too.
fn reload(pool: &Pool<TreeFile>, x: u64) -> Result<(), StoreError> {
    drop(pin(pool, lpid(x), &Hold::nothing())?);
    Ok(())
}

/// The leaf the height-2 tree rooted at `root` routes `key` to, read through
/// the pool under a shared latch on the root.
fn leaf_of(pool: &Pool<TreeFile>, root: u64, key: &[u8]) -> Result<u64, StoreError> {
    let p = pin(pool, lpid(root), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let (_, child) = page::inner_route(&g, key)?;
    Ok(child.0)
}

/// A leaf page's free bytes, read through the pool under a shared latch.
fn leaf_free(pool: &Pool<TreeFile>, x: u64) -> Result<usize, StoreError> {
    let p = pin(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    page::free_bytes(&g)
}

/// The `Restart` causes a `Steer` logged, each with its flag as logged.
fn restarts(steer: &Steer) -> Vec<(RestartCause, bool)> {
    steer
        .log()
        .into_iter()
        .filter_map(|e| match e {
            TreeEvent::Restart { cause, mutated } => Some((cause, mutated)),
            _ => None,
        })
        .collect()
}

/// The events of one kind a `Steer` logged.
fn events_of_kind(steer: &Steer, kind: &str) -> Vec<TreeEvent> {
    steer
        .log()
        .into_iter()
        .filter(|e| {
            matches!(
                (kind, e),
                ("plan", TreeEvent::PlanReady { .. }) | ("alloc", TreeEvent::Allocated { .. })
            )
        })
        .collect()
}

/// What the controller of `insert_restarts_for_no_frame` recorded, in the
/// order it saw it.
#[derive(Debug, Default)]
struct FrameRecord {
    /// The event that ended the controller's loop.
    ended: Option<Event>,
    /// At each `UnpinWait` report, the probe of the leaf root, taken first.
    probes: Vec<Result<bool, String>>,
    /// At each `UnpinWait` report, the pool's reserved frames and unpin
    /// waiters.
    at_waits: Vec<Result<(u32, u32), String>>,
    /// How many `UnpinWait` reports came.
    waits: usize,
}

/// An insert's restart for a frame (card A-4a-E; A-4a-C-F2 (b); S-STORE §5.3:
/// "with no evictable frame it releases its latches and restarts"; §5.4: "A
/// thread that cannot pin a frame because every frame is pinned waits for an
/// unpin"; §5.6 "Restart": the restart "reserves holding nothing"), with
/// `create_restarts_for_no_frame`'s fixture and controller and an `insert` in
/// place of `create`. A tree whose leaf root is full, holding no prunable
/// version (every cell is one version of its own user key, and `w` is 0), so
/// the insert's plan is a root split of two pages; the leaf root resident and
/// dirty, so L5 pins nothing; `next_lpid`'s MapLeaf resident, so L7 does not
/// restart; and T2, a test-only pin (S3), pinning every resident frame, so no
/// frame is free or evictable. T1's L6 finds no frame and restarts for one.
/// The restart releases everything and reserves two frames holding nothing,
/// waiting for an unpin once per frame. At each `UnpinWait` the controller
/// first `probe`s the leaf root through a pin it took before T1 started, then
/// gives back one of T2's pins, on an LPID page other than the leaf root whose
/// frame that release leaves unpinned (asserted before T1 starts); at a third
/// wait it would give back all of them, so no wait of T1's outlives the
/// script. A tree hook reads `pool.stats().reserved − base` on T1's thread at
/// `Restart`, `RestartPinned` and `BeforeAlloc`.
///
/// Pass: exactly one `Restart`, cause `NoFrame`, `mutated: false`; two
/// `UnpinWait`s, each probe `true` (T1 waits holding no latch); at its first
/// wait T1 holds no frame of its own and is the one waiter, at its second it
/// holds the first; at `BeforeAlloc` two frames reserved; `New`; height 2;
/// `check()`; `leak_check`. Mutants G04 NOFRAME-WAITS-UNDER-LATCH (a probe
/// `false`; no `Restart`) and G61 NOFRAME-RESERVES-ONE (two `Restart`s). G47
/// L6-RESTART-ON-NONE-ONLY is EQUIVALENT here: `try_reserve_with_inner`
/// answers `Ok(None)` for a flip pending and never `Err(Restart)` (`pool.rs`).
#[test]
fn insert_restarts_for_no_frame() {
    let ps = 4096u32;
    let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
    let pool = Arc::new(pool);
    let frames = pool.frames();
    let new = max_new(ps).expect("the new cell");
    let first = BTree::create(&pool).expect("the tree");
    let root = first.root();
    for cell in max_cells(ps).expect("the root's cells") {
        assert!(
            matches!(first.insert(&cell.key, &cell.value, 0), Ok(Inserted::New)),
            "a maximum cell into the leaf root"
        );
    }
    drop(first);
    assert_eq!(root, 1, "the leaf root is LPID 1");
    // The controller's pin on the leaf root, taken before any other page is
    // made: no eviction the fixture's creations cause can reach the page, and
    // the controller's probes are made through it.
    let root_pin = pin(&pool, lpid(root), &Hold::nothing()).expect("the leaf root pinned");
    {
        let g = root_pin.latch_shared().expect("the leaf root latched");
        assert!(g.is_dirty(), "the leaf root is dirty: built, never evicted");
        assert_eq!(
            page::free_bytes(&g).expect("free bytes"),
            0,
            "the leaf root is full"
        );
    }
    // More pages than frames, so that frames run out. The tree and `frames +
    // 6` more take LPIDs 1 to `frames + 7`, so `next_lpid` is `frames + 8`,
    // two past a MapLeaf boundary: the root split's two LPIDs lie under one
    // MapLeaf, which the LPIDs before `next_lpid` made.
    for _ in 0..frames + 6 {
        drop(BTree::create(&pool).expect("a create"));
    }
    let x = pool.lpid_stats().expect("stats").next_lpid;
    assert_eq!(
        x,
        u64::from(frames) + 8,
        "the tree and frames + 6 more, at LPIDs 1 to x − 1"
    );
    assert!(
        x % FANOUT >= 1 && (x + 1) / FANOUT == x / FANOUT,
        "the next LPID, {x}, and the one after it lie under a MapLeaf that exists"
    );
    // The next LPID's MapLeaf resident, then pages until no frame is free.
    drop(pin(&pool, mapleaf(x / FANOUT), &Hold::nothing()).expect("the MapLeaf resident"));
    for page in 1..x {
        if pool.frame_of(lpid(page)).expect("frame_of").is_none() {
            drop(pin(&pool, lpid(page), &Hold::nothing()).expect("the page resident"));
        }
    }
    // The frames that hold a page. The pool's last `R_EPOCH` frames are card
    // A-3c-C's epoch-copy reserve, `Reserved` from construction and beyond
    // every frame acquisition, so they are none of these.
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
    assert!(
        holders.iter().any(|(_, key)| *key == lpid(root)),
        "the leaf root is resident"
    );
    assert!(
        holders.iter().any(|(_, key)| *key == mapleaf(x / FANOUT)),
        "the next LPID's MapLeaf is resident"
    );
    {
        let g = root_pin.latch_shared().expect("the leaf root latched");
        assert!(g.is_dirty(), "the leaf root is still dirty");
    }
    // How many frames are reserved before the operation. `stats()`'s count
    // holds A-3c-C's epoch-copy reserve too, so each count below is read
    // against this one.
    let base = stats.reserved;

    // The tree's hook: the log, the budget, and how many frames are reserved
    // at the `Restart`, at the `RestartPinned` and at each `BeforeAlloc`,
    // read on T1's own thread.
    let steer = Steer::new();
    steer.restart_budget(6);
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

    let pauser = Pauser::new();
    pool.set_hook(Some(pauser.hook()));
    // A plain reservation's acquisition has no key: LPID 0, which is null.
    pauser.report(HookPoint::UnpinWait, lpid(0));
    // T2's pins, for the controller to give back.
    let held: Arc<Mutex<Vec<Pin<'_, TreeFile>>>> = Arc::new(Mutex::new(Vec::new()));
    let (t2_out, t2_done, give_back, record, t1_out) = thread::scope(|s| {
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
        // The two pins given back, one at each of T1's two waits: each on an
        // LPID page other than the leaf root, and its frame's only pin, so
        // that the release leaves the frame unpinned.
        let give_back: Vec<FrameId> = lock(&held)
            .iter()
            .filter(|p| matches!(p.key(), PageKey::Lpid(page) if page != root))
            .map(Pin::frame)
            .take(2)
            .collect();
        assert_eq!(
            give_back.len(),
            2,
            "two of T2's pins are on other LPID pages"
        );
        for f in &give_back {
            let info = pool.frame_info(*f).expect("a frame's info");
            assert_eq!(info.pins, 1, "the frame {:?} has T2's pin only", info.key);
            assert_ne!(
                info.key,
                Some(lpid(root)),
                "the leaf root is not given back"
            );
        }
        for f in &give_back {
            let info = pool.frame_info(*f).expect("a frame's info");
            assert_eq!(info.pins, 1, "the frame {:?} has T2's pin only", info.key);
            assert_ne!(
                info.key,
                Some(lpid(root)),
                "the leaf root is not given back"
            );
        }
        // T1 runs the insert.
        let t1 = spawn(s, &pauser, "T1", || {
            BTree::at(&pool, root)
                .with_hook(hook)
                .insert(&new.key, &new.value, 0)
        });
        // T1's waits for an unpin: T2 is gone, so T1 is the only thread that
        // can wait. At a wait T1 holds nothing and the table's mutex is free.
        let mut record = FrameRecord::default();
        let seen = loop {
            let event = pauser.next_event();
            match &event {
                Event::Seen(point, at, _) if *point == HookPoint::UnpinWait && *at == lpid(0) => {
                    // The probe first: a try, which cannot wait.
                    record.probes.push(probe(&root_pin).map_err(said));
                    record.at_waits.push(
                        pool.stats()
                            .map(|s| (s.reserved, s.unpin_waiters))
                            .map_err(said),
                    );
                    let mut held = lock(&held);
                    match give_back.get(record.waits) {
                        Some(f) => {
                            // The one pin given back at this wait: T1's
                            // reserve takes that frame, the only one it can
                            // take.
                            if let Some(at) = held.iter().position(|p| p.frame() == *f) {
                                drop(held.remove(at));
                            }
                        }
                        None => {
                            // A third wait: everything is given back.
                            held.clear();
                        }
                    }
                    record.waits += 1;
                }
                _ => break event,
            }
        };
        record.ended = Some(seen);
        pauser.release_all();
        // From here the controller holds nothing of the pool's but its pin on
        // the leaf root, so it can join T1 whatever T1 waits for.
        lock(&held).clear();
        let t1_out = t1.join();
        (t2_out, t2_done, give_back, record, t1_out)
    });
    t2_out
        .expect("T2 did not panic")
        .expect("T2's pins on every page");
    assert!(
        matches!(t2_done, Event::Done("T2")),
        "T2 did not end after its pins were made: {t2_done:?}"
    );
    assert_eq!(give_back.len(), 2);
    assert_eq!(
        record.ended,
        Some(Event::Done("T1")),
        "T1 did not end while the controller held the other pins"
    );
    assert_eq!(record.waits, 2, "T1's waits for an unpin");
    assert_eq!(
        record.probes,
        vec![Ok(true), Ok(true)],
        "at each wait the leaf root is free: T1 waits holding no latch"
    );
    assert_eq!(
        record.at_waits,
        vec![Ok((base, 1)), Ok((base + 1, 1))],
        "at its first wait the restart holds no frame of its own, at its second the first; it is \
         the one waiter at both"
    );
    assert_eq!(
        restarts(&steer),
        vec![(RestartCause::NoFrame, false)],
        "exactly one restart, for a frame"
    );
    assert_eq!(
        *lock(&reserved_at),
        vec![
            ("restart", Ok(base)),
            ("pinned", Ok(base + 2)),
            ("before_alloc", Ok(base + 2))
        ],
        "at the Restart the operation holds no frame of its own; at the RestartPinned the two the \
         restart reserved; at the retry's BeforeAlloc those two and no other"
    );
    assert_eq!(
        events_of_kind(&steer, "plan"),
        vec![
            TreeEvent::PlanReady {
                new_pages: 2,
                root_split: true,
                height: 1
            },
            TreeEvent::PlanReady {
                new_pages: 2,
                root_split: true,
                height: 1
            },
        ],
        "the plan is a root split of two pages on both attempts"
    );
    assert_eq!(
        events_of_kind(&steer, "alloc"),
        vec![TreeEvent::Allocated {
            lpids: vec![x, x + 1]
        }],
        "the allocation took the next two LPIDs under the resident MapLeaf"
    );
    assert_eq!(
        steer
            .log()
            .iter()
            .filter(|e| matches!(e, TreeEvent::RootSplit { .. }))
            .count(),
        1,
        "one root split"
    );
    let out = t1_out.expect("T1 did not panic");
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert_eq!(pool.stats().expect("stats").unpin_waiters, 0);
    let tree = BTree::at(&pool, root);
    assert_eq!(tree.check().expect("the tree checks").height, 2);
    assert_eq!(tree.root(), root, "the root LPID is unchanged");
    // The tree reaches 1, `x` and `x + 1`; the spares 2 to `x − 1` are
    // allocated and unreachable: counted as such.
    let trees: Vec<BTree<'_, TreeFile>> = (1..x).map(|p| BTree::at(&pool, p)).collect();
    leak_check(&pool, &trees).expect("no leak");
}

/// A retry releases the frames its new plan does not need (card A-4a-E;
/// A-4a-C-F2 (b); §5.6 "Restart": the restart keeps "its reservation's
/// pages", and the retry reserves what its plan needs; `write.rs`'s L6: the
/// extra ones released): a leaf root full as in
/// `insert_restarts_for_no_frame`, with `next_lpid` at a MapLeaf boundary
/// whose MapLeaf `N` S3 made and `evict_all` left cold, mapping no dirty page,
/// and free frames to spare. T1's first attempt plans a root split of two
/// pages, reserves two frames (L6), and restarts at L7 for `NeedMapLeaf(N)`,
/// keeping them. At T1's `RestartPinned` a tree hook on T1's thread, which
/// holds no latch and no gate, runs the test's inserts `E` on a handle
/// without the hook: the first splits the leaf root, and the rest fill the
/// leaf T1's key routes to until its free space is less than T1's cell's cost
/// (the test's oracle), with no prunable version (each cell is one version of
/// its own user key, and `w` is 0); so T1's retry plans a leaf split under a
/// root with room. The hook reads `pool.stats().reserved − base` at each
/// `BeforeAlloc`.
///
/// Pass: `E` ends with the leaf's free space below the cost; one `Restart`,
/// `NeedMapLeaf(N)`; the retry's `PlanReady { new_pages: 1, root_split: false,
/// height: 2 }`; at the retry's `BeforeAlloc` one frame reserved (the first
/// attempt's named two); `New`; `check()`; `leak_check`. Mutant G27
/// L6-EXTRA-KEPT (two frames at the retry's `BeforeAlloc`).
#[test]
fn insert_releases_frames_its_retry_does_not_need() {
    let ps = 4096u32;
    let pool = Arc::new(store(ps, 34, FANOUT, 1).expect("a store").1);
    let first = BTree::create(&pool).expect("the tree");
    let root = first.root();
    for cell in max_cells(ps).expect("the root's cells") {
        assert!(
            matches!(first.insert(&cell.key, &cell.value, 0), Ok(Inserted::New)),
            "a maximum cell into the leaf root"
        );
    }
    drop(first);
    // Two pads at LPIDs 2 and 3, so `next_lpid` is 4: MapLeaf 1 does not
    // exist until S3 makes it, empty, and `evict_all` leaves it cold.
    for _ in 0..2 {
        drop(BTree::create(&pool).expect("a pad"));
    }
    assert_eq!(pool.lpid_stats().expect("stats").next_lpid, 4);
    make_mapleaf(&pool, 1).expect("MapLeaf 1 made");
    evict_all(&pool).expect("everything evicted");
    reload(&pool, root).expect("the root reloaded");
    let n = pool.lpid_stats().expect("stats").next_lpid / FANOUT;
    assert_eq!(n, 1, "the next LPID, 4, lies under MapLeaf 1");
    assert!(
        pool.frame_of(mapleaf(n)).expect("frame_of").is_none(),
        "N, the next LPID's MapLeaf, is evicted"
    );
    assert!(
        pool.frame_of(mapleaf(0)).expect("frame_of").is_some(),
        "the root's MapLeaf is resident"
    );
    {
        let p = pin(&pool, lpid(root), &Hold::nothing()).expect("the root pinned");
        let g = p.latch_shared().expect("the root latched");
        assert!(
            !g.is_dirty(),
            "nothing is dirty after evict_all and the reload"
        );
    }
    // How many frames are reserved before the operation, the epoch-copy
    // reserve's included.
    let base = pool.stats().expect("stats").reserved;
    let new = max_new(ps).expect("the new cell");
    let cost = cell_cost(&new);
    // E: the insert that splits the leaf root, then the fillers, whose keys
    // sort after the root's fourth cell and before T1's key.
    let splitting = max_cell(ps, 9, 7).expect("the insert that splits the root");
    let fillers: Vec<Cell> = [6u8, 7, 8]
        .into_iter()
        .map(|last| max_cell(ps, last, 5))
        .collect::<Result<_, _>>()
        .expect("the fillers");

    let steer = Steer::new();
    steer.restart_budget(6);
    let inner = steer.hook();
    let before_alloc: Readings<(u32, u32)> = Arc::new(Mutex::new(Vec::new()));
    // What E did: how many fillers it inserted, and the free space of the leaf
    // T1's key routes to once it ended.
    let e: OptionReading<(usize, usize)> = Arc::new(Mutex::new(None));
    let once = Arc::new(AtomicBool::new(false));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let before_alloc = Arc::clone(&before_alloc);
        let e = Arc::clone(&e);
        let once = Arc::clone(&once);
        let new = Cell {
            key: new.key.clone(),
            value: new.value.clone(),
        };
        let splitting = splitting.clone();
        let fillers = fillers.clone();
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            match event {
                TreeEvent::RestartPinned if !once.swap(true, Ordering::SeqCst) => {
                    // The same thread, holding no latch and no gate.
                    *lock(&e) = Some(
                        (|| -> Result<(usize, usize), StoreError> {
                            let tree = BTree::at(&pool, root);
                            tree.insert(&splitting.key, &splitting.value, 0)?;
                            let mut inserted = 0usize;
                            for f in &fillers {
                                let leaf = leaf_of(&pool, root, &new.key)?;
                                if leaf_free(&pool, leaf)? < cost {
                                    break;
                                }
                                tree.insert(&f.key, &f.value, 0)?;
                                inserted += 1;
                            }
                            let leaf = leaf_of(&pool, root, &new.key)?;
                            Ok((inserted, leaf_free(&pool, leaf)?))
                        })()
                        .map_err(said),
                    );
                }
                TreeEvent::BeforeAlloc { lpids } => {
                    let read = pool
                        .stats()
                        .map(|s| (*lpids, s.reserved - base))
                        .map_err(said);
                    lock(&before_alloc).push(read);
                }
                _ => {}
            }
        })
    };
    let out = BTree::at(&pool, root)
        .with_hook(hook)
        .insert(&new.key, &new.value, 0);
    let e = lock(&e)
        .clone()
        .expect("T1 never reached its RestartPinned");
    let (fillers, free) = e.expect("E's inserts");
    assert!(fillers >= 1, "E filled the leaf with {fillers} cells");
    assert!(
        free < cost,
        "the leaf T1's key routes to has {free} bytes free, under the {cost} of T1's cell"
    );
    assert_eq!(
        restarts(&steer),
        vec![(RestartCause::NeedMapLeaf(n), false)],
        "one restart, for the next LPID's MapLeaf"
    );
    assert_eq!(
        events_of_kind(&steer, "plan"),
        vec![
            TreeEvent::PlanReady {
                new_pages: 2,
                root_split: true,
                height: 1
            },
            TreeEvent::PlanReady {
                new_pages: 1,
                root_split: false,
                height: 2
            },
        ],
        "the first attempt plans a root split of two pages, the retry a leaf split under a root \
         with room"
    );
    assert_eq!(
        *lock(&before_alloc),
        vec![Ok((2, 2)), Ok((1, 1))],
        "at the first attempt's BeforeAlloc two frames are reserved, at the retry's one"
    );
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    let tree = BTree::at(&pool, root);
    assert_eq!(tree.check().expect("the tree checks").height, 2);
    assert_eq!(tree.root(), root, "the root LPID is unchanged");
    // The pads 2 and 3 are allocated and unreachable: counted as such.
    leak_check(
        &pool,
        &[
            BTree::at(&pool, root),
            BTree::at(&pool, 2),
            BTree::at(&pool, 3),
        ],
    )
    .expect("no leak");
}

/// A retry releases a kept dirty-MapLeaf pin that no planned page needs (card
/// A-4a-E; A-4a-C-F2 (c); §5.6 "Restart": "A retry releases, before it pins
/// another, each that no page it now plans to dirty needs"): a height-2 tree
/// whose root `P` is dirty, so L5 pins nothing for it; its target leaf `L`
/// full and clean, its MapLeaf `M_L` resident and covering neither `P` nor
/// `next_lpid`; and `next_lpid`'s MapLeaf `N` evicted. T1's insert into `L`
/// plans a leaf split: L5 pins `M_L`, and L7 restarts for `NeedMapLeaf(N)`,
/// keeping that pin. At `RestartPinned` a tree hook on T1's thread, which
/// holds no latch and no gate, inserts through a handle without the hook an
/// entry that splits `L`, so that `L` is dirty and the leaf T1's key routes to
/// has room for T1's cell. T1's retry is then a FIT whose leaf is dirty: no
/// page it plans to dirty needs `M_L`. At the retry's `FirstMutation` the hook
/// reads `own_pins(MapLeaf(M_L))`.
///
/// Pass: 0 (the retry's leaf is dirty, so no page it plans to dirty needs
/// `M_L`); the retry is a FIT (no `PlanReady` after the restart); `New`;
/// `check()`; `leak_check`. Mutant G02 KEEP-UNNEEDED-DIRTY-PIN (the reading
/// is 1).
#[test]
fn retry_releases_an_unneeded_dirty_mapleaf_pin() {
    let ps = 4096u32;
    let pool = Arc::new(store(ps, 34, FANOUT, 1).expect("a store").1);
    let held = max_cells(ps).expect("L's cells");
    let bound = held.first().map(|c| c.key.clone()).expect("L holds cells");
    // The target `L` is 1, the empty leaf `A` 2 and a pad 3 under MapLeaf 0;
    // the root `P` is 4 under MapLeaf 1, with pads 5, 6 and 7; a pad at 8
    // makes MapLeaf 2, so `next_lpid` 9 lies under it, and under no page the
    // insert changes.
    let l = build(&pool, &Shape::leaf(held.iter().map(shape_cell).collect())).expect("L");
    let a = build(&pool, &Shape::leaf(Vec::new())).expect("A");
    drop(BTree::create(&pool).expect("a pad"));
    let p = build_inner_over(&pool, &[(a, bound)], l).expect("P");
    for _ in 0..4 {
        drop(BTree::create(&pool).expect("a pad"));
    }
    let next = pool.lpid_stats().expect("stats").next_lpid;
    assert_eq!((l, a, p, next), (1, 2, 4, 9));
    let (m_l, n) = (l / FANOUT, next / FANOUT);
    assert_eq!((m_l, n), (0, 2));
    assert_ne!(m_l, p / FANOUT, "M_L does not cover P");
    assert_ne!(m_l, n, "M_L does not cover next_lpid");
    evict_all(&pool).expect("everything evicted");
    reload(&pool, l).expect("L reloaded");
    reload(&pool, p).expect("P reloaded");
    // P dirty, its content unchanged: a first touch that writes nothing.
    btree_support::rewrite(&pool, p, |_| Ok(())).expect("P dirtied");
    assert!(
        pool.frame_of(mapleaf(m_l)).expect("frame_of").is_some(),
        "M_L is resident"
    );
    assert!(
        pool.frame_of(mapleaf(n)).expect("frame_of").is_none(),
        "N, the next LPID's MapLeaf, is evicted"
    );
    {
        let pin_l = pin(&pool, lpid(l), &Hold::nothing()).expect("L pinned");
        let g = pin_l.latch_shared().expect("L latched");
        assert!(!g.is_dirty(), "L is clean");
    }
    {
        let pin_p = pin(&pool, lpid(p), &Hold::nothing()).expect("P pinned");
        let g = pin_p.latch_shared().expect("P latched");
        assert!(g.is_dirty(), "P is dirty");
    }
    let new = max_new(ps).expect("the new cell");
    let cost = cell_cost(&new);
    let splitting = max_cell(ps, 9, 7).expect("the insert that splits L");
    let steer = Steer::new();
    steer.restart_budget(6);
    let inner = steer.hook();
    // What the nested insert answered, and the free space of the leaf T1's
    // key routes to once it ended.
    let nested: OptionReading<usize> = Arc::new(Mutex::new(None));
    let own: Readings<u64> = Arc::new(Mutex::new(Vec::new()));
    let once = Arc::new(AtomicBool::new(false));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let nested = Arc::clone(&nested);
        let own = Arc::clone(&own);
        let once = Arc::clone(&once);
        let new = Cell {
            key: new.key.clone(),
            value: new.value.clone(),
        };
        Arc::new(move |event: &TreeEvent| {
            match event {
                TreeEvent::RestartPinned if !once.swap(true, Ordering::SeqCst) => {
                    // The same thread, holding no latch and no gate.
                    *lock(&nested) = Some(
                        BTree::at(&pool, p)
                            .insert(&splitting.key, &splitting.value, 0)
                            .and_then(|_| leaf_of(&pool, p, &new.key))
                            .and_then(|leaf| leaf_free(&pool, leaf))
                            .map_err(said),
                    );
                }
                TreeEvent::FirstMutation => {
                    lock(&own).push(own_pins(&pool, mapleaf(m_l)).map_err(said));
                }
                _ => {}
            }
            inner(event);
        })
    };
    let out = BTree::at(&pool, p)
        .with_hook(hook)
        .insert(&new.key, &new.value, 0);
    let free = lock(&nested)
        .clone()
        .expect("T1 never reached its RestartPinned")
        .expect("the nested insert that splits L");
    assert!(
        free >= cost,
        "after the nested insert the leaf T1's key routes to has {free} bytes free, under the \
         {cost} of T1's cell"
    );
    assert_eq!(
        *lock(&own),
        vec![Ok(0)],
        "at the retry's FirstMutation no operation holds a pin of its own on M_L"
    );
    assert_eq!(
        steer.log(),
        vec![
            TreeEvent::GateAcquired,
            TreeEvent::PlanReady {
                new_pages: 1,
                root_split: false,
                height: 2
            },
            TreeEvent::BeforeAlloc { lpids: 1 },
            TreeEvent::GateReleased { mutated: false },
            TreeEvent::Restart {
                cause: RestartCause::NeedMapLeaf(n),
                mutated: false
            },
            TreeEvent::RestartPinned,
            TreeEvent::GateAcquired,
            TreeEvent::FirstMutation,
            TreeEvent::GateReleased { mutated: true },
        ],
        "one restart, for the next LPID's MapLeaf; the retry is a FIT: no PlanReady and no \
         BeforeAlloc after it"
    );
    assert_eq!(steer.restarts(), 1, "one restart");
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    let tree = BTree::at(&pool, p);
    assert_eq!(tree.check().expect("the tree checks").height, 2);
    assert_eq!(tree.root(), p, "the root LPID is unchanged");
    let got = btree_support::walk(&tree, 8).expect("the walk");
    assert_eq!(
        got.len(),
        6,
        "L's four cells, the nested insert's and the new one; A's leaf is empty"
    );
    // The pads 3, 5, 6, 7 and 8 are allocated and unreachable: counted as such.
    let mut trees: Vec<BTree<'_, TreeFile>> = vec![BTree::at(&pool, p)];
    trees.extend([3u64, 5, 6, 7, 8].iter().map(|x| BTree::at(&pool, *x)));
    leak_check(&pool, &trees).expect("no leak");
}

/// A split's creation that finds its LPID's page live is damage (card A-4a-E;
/// A-4a-C-F2 (d); §5.4 "The load": "A frame that holds an allocated LPID's
/// page live is damage (XX001, §9.2)"): spares `a < b`, the roots of two trees
/// whose handles are dropped, with every other LPID below `b` allocated;
/// `free_lpid(a)`, truly free; and `b`'s page resident and live, its LPID then
/// released with `pool.release_lpid(b)` as `create_exists_is_damage` does, so
/// the bitmap calls a live LPID free. Both MapLeafs resident. An insert into a
/// tree whose leaf root is full plans a root split and allocates `[a, b]`
/// (asserted from `Allocated`); its creation of `a` makes the page, and its
/// creation of `b` finds `b`'s frame live. A pool hook counts `CreateReady`
/// for `Lpid(b)` and, at a second one, marks the store with `fail_stop` (S3),
/// so a build that loops on `Exists` ends on the mark instead of spinning; it
/// records `poison().class()` at the first `Unpinned` of `Lpid(b)` after the
/// first `CreateReady`.
///
/// Pass: the insert returns `Corrupt`; one `CreateReady` for `Lpid(b)`; the
/// record is `Some(DataCorrupted)` (the mark precedes the first release); a
/// later `get` returns `Stopped(DataCorrupted)`. Mutant G29 EXISTS-ACCEPTED
/// (a second `CreateReady`; `Stopped(InternalError)` in place of `Corrupt`).
#[test]
fn split_creation_finds_a_live_page() {
    let ps = 4096u32;
    let pool = Arc::new(store(ps, 34, FANOUT, 1).expect("a store").1);
    let first = BTree::create(&pool).expect("the tree");
    let root = first.root();
    for cell in max_cells(ps).expect("the root's cells") {
        assert!(
            matches!(first.insert(&cell.key, &cell.value, 0), Ok(Inserted::New)),
            "a maximum cell into the leaf root"
        );
    }
    drop(first);
    assert_eq!(root, 1);
    // A pad at 2, then the spares `a` at 3 and `b` at 4: under MapLeaf 0 and
    // MapLeaf 1, which their allocations made.
    drop(BTree::create(&pool).expect("a pad"));
    let (a, b) = (3u64, 4u64);
    for x in [a, b] {
        let spare = BTree::create(&pool).expect("a spare");
        assert_eq!(spare.root(), x, "the spare's LPID");
    }
    let next = pool.lpid_stats().expect("stats").next_lpid;
    assert_eq!(next, b + 1, "every LPID below b is allocated");
    free_lpid(&pool, a, FANOUT).expect("a freed");
    assert!(
        pool.lpid_is_free(a).expect("lpid_is_free"),
        "a is truly free"
    );
    assert!(
        pool.frame_of(lpid(b)).expect("frame_of").is_some(),
        "b's page is resident"
    );
    // The live LPID's bit, set by the stand-in as a damaged bitmap would.
    pool.release_lpid(b).expect("the live root's LPID released");
    assert!(
        pool.lpid_is_free(b).expect("lpid_is_free"),
        "b is called free"
    );
    let stats = pool.lpid_stats().expect("stats");
    assert_eq!((stats.next_lpid, stats.free), (next, 2));
    for x in [a, b] {
        assert!(
            pool.frame_of(mapleaf(x / FANOUT))
                .expect("frame_of")
                .is_some(),
            "{x}'s MapLeaf is resident"
        );
    }
    // The pool's hook: the `CreateReady` count for `Lpid(b)`, the mark at a
    // second one, and the mark's class at the first `Unpinned` after the first.
    let ready = Arc::new(AtomicUsize::new(0));
    let seen_ready = Arc::new(AtomicBool::new(false));
    let record: Arc<Mutex<Option<Option<Sqlstate>>>> = Arc::new(Mutex::new(None));
    let poison: Arc<nucleus_store::poison::Poison> = Arc::clone(pool.poison());
    let count = Arc::clone(&ready);
    let seen = Arc::clone(&seen_ready);
    let rec = Arc::clone(&record);
    let hook_pool = Arc::clone(&pool);
    pool.set_hook(Some(Arc::new(move |point, key, _frame| {
        if point == HookPoint::CreateReady && key == lpid(b) {
            if count.fetch_add(1, Ordering::SeqCst) == 1 {
                // A second creation of a live page: a build that loops on
                // `Exists` ends on the mark.
                hook_pool.fail_stop(
                    StoreError::Internal("A-4a-E: a second creation of a live page".into()),
                    (),
                );
            }
            seen.store(true, Ordering::SeqCst);
        } else if point == HookPoint::Unpinned && key == lpid(b) && seen.load(Ordering::SeqCst) {
            let mut record = lock(&rec);
            if record.is_none() {
                *record = Some(poison.class());
            }
        }
    })));
    let new = max_new(ps).expect("the new cell");
    let steer = Steer::new();
    steer.restart_budget(6);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let before = pool.broadcast_count();
    let err = tree
        .insert(&new.key, &new.value, 0)
        .expect_err("a creation that finds its LPID live");
    assert!(matches!(err, StoreError::Corrupt(_)), "{err:?}");
    assert_eq!(
        events_of_kind(&steer, "alloc"),
        vec![TreeEvent::Allocated { lpids: vec![a, b] }],
        "the allocation takes a, the lowest free LPID, then b"
    );
    assert_eq!(
        ready.load(Ordering::SeqCst),
        1,
        "CreateReady fired for Lpid(b) exactly once"
    );
    assert_eq!(
        *lock(&record),
        Some(Some(Sqlstate::DataCorrupted)),
        "the mark did not precede the first release"
    );
    assert!(
        pool.broadcast_count() > before,
        "the poison did not broadcast"
    );
    assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
    // Every later call returns it.
    let later = tree.get(&new.key).expect_err("get on a stopped store");
    assert!(
        matches!(later, StoreError::Stopped(Sqlstate::DataCorrupted)),
        "{later:?}"
    );
}

/// What the hook of `alloc_drops_held_pins_it_took_nothing_under` recorded:
/// T1's own pins on the two held MapLeafs at each `RestartPinned`, whether the
/// spare's free succeeded and left the first resident, and what `Allocated`
/// named with T1's own pins on the second MapLeaf then.
#[derive(Debug, Default)]
struct Taken {
    /// At each `RestartPinned`, T1's own pins on `H2` and on `H1`: each an
    /// answer, or the error as text when the MapLeaf has no frame.
    held: Vec<(Result<u64, String>, Result<u64, String>)>,
    /// At the `RestartPinned`, the only one: whether the free succeeded and
    /// `H2` stayed resident.
    freed: Option<Result<bool, String>>,
    /// At `Allocated`: the LPIDs, and T1's own pins on `H1`.
    at_alloc: Option<Result<(Vec<u64>, u64), String>>,
}

/// A2 keeps only the held pins under which an LPID was taken (card A-4a-E;
/// A-4a-C-F2 (e); A2: "the held pins under which an LPID was taken stay; the
/// other held pins are dropped"; §5.4's third term: "the MapLeafs one gated
/// operation pins for the LPIDs it allocates or frees, at most one per LPID").
/// A held pin with nothing taken under it needs two held MapLeafs that both
/// have a free LPID, since L1 takes the lowest LPIDs under held MapLeafs first
/// (§5.6; `lpids.rs` `plan()`), so one held MapLeaf that covers `next_lpid`
/// always supplies a one-LPID allocation. The fixture: a leaf root full as
/// above, so that the insert plans a root split of two LPIDs; the only free
/// LPIDs below `next_lpid` are `c2 < c1`, each the only free LPID under its
/// MapLeaf, `H2 < H1`, both MapLeafs evicted; a spare `s` (allocated, its
/// handle dropped) lies under `H2`. Under S-STORE 7.28 (card A-4a-F) T1's
/// first attempt restarts once, for `H2`, L3's lowest LPID being `c2`: the
/// restart's `leaves` are `[H2, H1]`, every MapLeaf its plan needs, so that
/// the one restart pins both. At that `RestartPinned` T1 holds one pin of its
/// own on each (`own_pins` 1, read there), and a tree hook on T1's thread (it
/// holds no latch and no gate) frees `s` with `free_lpid`; `H2` stays resident
/// under T1's pin. The retry's L1 then has `s` and `c2` under `H2` and `c1`
/// and the run LPID 11 under `H1` (`next_lpid` 11 is `H1`'s last LPID), and
/// takes the two lowest, `s` and `c2`, both under `H2`. At `Allocated` the
/// hook reads `own_pins(MapLeaf(H1))`.
///
/// Pass: one restart, `NeedMapLeaf(H2)`, with its one `RestartPinned`; the
/// free succeeded and `H2` stayed resident; `Allocated` names `s` and `c2`;
/// the reading is 0 (A2 keeps only the held pins under which an LPID was
/// taken); `New`; `check()`; `leak_check` with the spares counted. Mutant G28
/// A2-KEEPS-ALL-HELD (the reading is 1).
#[test]
fn alloc_drops_held_pins_it_took_nothing_under() {
    let ps = 4096u32;
    let pool = Arc::new(store(ps, 34, FANOUT, 1).expect("a store").1);
    let first = BTree::create(&pool).expect("the tree");
    let root = first.root();
    for cell in max_cells(ps).expect("the root's cells") {
        assert!(
            matches!(first.insert(&cell.key, &cell.value, 0), Ok(Inserted::New)),
            "a maximum cell into the leaf root"
        );
    }
    drop(first);
    // The root at 1 and nine more trees at 2 to 10, their handles dropped:
    // MapLeaf 0 holds 1 to 3, MapLeaf 1 (`H2`) holds 4 to 7, MapLeaf 2 (`H1`)
    // holds 8 to 11, and `next_lpid` 11 lies under `H1`.
    for _ in 0..9 {
        drop(BTree::create(&pool).expect("a spare"));
    }
    let (s, c2, c1) = (5u64, 6u64, 9u64);
    let (h2, h1) = (c2 / FANOUT, c1 / FANOUT);
    let next = pool.lpid_stats().expect("stats").next_lpid;
    assert_eq!((next, next / FANOUT), (11, 2));
    assert_eq!((s / FANOUT, c2 / FANOUT, c1 / FANOUT), (1, 1, 2));
    assert!(s < c2 && c2 < c1, "s < c2 < c1");
    for x in [c2, c1] {
        free_lpid(&pool, x, FANOUT).expect("a spare freed");
    }
    {
        let stats = pool.lpid_stats().expect("stats");
        assert_eq!(
            (stats.next_lpid, stats.free),
            (next, 2),
            "c2 and c1 are the only free LPIDs"
        );
    }
    for x in 1..next {
        let free = pool.lpid_is_free(x).expect("lpid_is_free");
        assert_eq!(free, x == c2 || x == c1, "LPID {x}'s bit");
    }
    evict_all(&pool).expect("everything evicted");
    reload(&pool, root).expect("the root reloaded");
    assert!(
        pool.frame_of(mapleaf(h2)).expect("frame_of").is_none()
            && pool.frame_of(mapleaf(h1)).expect("frame_of").is_none(),
        "both MapLeafs are evicted"
    );
    assert!(
        pool.frame_of(mapleaf(0)).expect("frame_of").is_some(),
        "the root's MapLeaf is resident"
    );
    assert!(
        pool.frame_of(lpid(root)).expect("frame_of").is_some(),
        "the leaf root is resident"
    );
    let new = max_new(ps).expect("the new cell");
    let steer = Steer::new();
    steer.restart_budget(6);
    let inner = steer.hook();
    let taken: Arc<Mutex<Taken>> = Arc::new(Mutex::new(Taken::default()));
    let pinned = Arc::new(AtomicUsize::new(0));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let taken = Arc::clone(&taken);
        let pinned = Arc::clone(&pinned);
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            match event {
                TreeEvent::RestartPinned => {
                    let first = own_pins(&pool, mapleaf(h2)).map_err(said);
                    let second = own_pins(&pool, mapleaf(h1)).map_err(said);
                    lock(&taken).held.push((first, second));
                    if pinned.fetch_add(1, Ordering::SeqCst) == 0 {
                        // The same thread, holding no latch and no gate.
                        let freed = free_lpid(&pool, s, FANOUT)
                            .and_then(|_old| pool.frame_of(mapleaf(h2)))
                            .map(|f| f.is_some())
                            .map_err(said);
                        lock(&taken).freed = Some(freed);
                    }
                }
                TreeEvent::Allocated { lpids } => {
                    let read = own_pins(&pool, mapleaf(h1))
                        .map(|pins| (lpids.clone(), pins))
                        .map_err(said);
                    lock(&taken).at_alloc = Some(read);
                }
                _ => {}
            }
        })
    };
    let out = BTree::at(&pool, root)
        .with_hook(hook)
        .insert(&new.key, &new.value, 0);
    let taken = lock(&taken);
    assert_eq!(
        taken.held.len(),
        1,
        "one restart, with its one RestartPinned"
    );
    assert_eq!(
        taken.held.first(),
        Some(&(Ok(1), Ok(1))),
        "at the RestartPinned T1 holds one pin of its own on each held MapLeaf: the one restart \
         pinned both"
    );
    assert_eq!(
        taken.freed,
        Some(Ok(true)),
        "at the RestartPinned the spare is freed and H2 stays resident under T1's pin"
    );
    assert_eq!(
        taken.at_alloc,
        Some(Ok((vec![s, c2], 0))),
        "Allocated names s and c2, and T1 holds no pin of its own on H1: nothing was taken under it"
    );
    drop(taken);
    assert_eq!(
        restarts(&steer),
        vec![(RestartCause::NeedMapLeaf(h2), false)],
        "one restart, for H2: its leaves, [H2, H1], make the restart pin both (S-STORE 7.28)"
    );
    assert_eq!(
        events_of_kind(&steer, "plan"),
        vec![
            TreeEvent::PlanReady {
                new_pages: 2,
                root_split: true,
                height: 1
            },
            TreeEvent::PlanReady {
                new_pages: 2,
                root_split: true,
                height: 1
            },
        ],
        "the plan is a root split of two pages on both attempts"
    );
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    let tree = BTree::at(&pool, root);
    assert_eq!(tree.check().expect("the tree checks").height, 2);
    assert_eq!(tree.root(), root, "the root LPID is unchanged");
    assert!(
        pool.lpid_is_free(c1).expect("lpid_is_free"),
        "c1 is still free"
    );
    // The spares 2, 3, 4, 7, 8 and 10 are allocated and unreachable: counted
    // as such; s and c2 are the split's pages, reached from the root.
    let mut trees: Vec<BTree<'_, TreeFile>> = vec![BTree::at(&pool, root)];
    trees.extend([2u64, 3, 4, 7, 8, 10].iter().map(|x| BTree::at(&pool, *x)));
    leak_check(&pool, &trees).expect("no leak");
}

/// What the hook of `alloc_straddle_restarts_once` recorded: at each
/// `RestartPinned`, T1's own pins on MapLeaf 2 and on MapLeaf 3.
type StraddlePins = Arc<Mutex<Vec<(Result<u64, String>, Result<u64, String>)>>>;

/// The straddle: one restart pins every MapLeaf a multi-LPID allocation
/// needs (card A-4a-F; A-4a-E-B-F2, a reproduced livelock; A-4a-C-F1; S-STORE
/// 7.28 §5.6 "Restart": "The restart pins every MapLeaf under which its retry
/// will take an LPID and whose pin it does not hold, resident or not"; "with
/// no concurrent allocation and no change to its path, an allocation restarts
/// at most once in all, however many MapLeafs its LPIDs lie under, since its
/// one restart pins them all"). The fixture is
/// `alloc_drops_held_pins_it_took_nothing_under`'s with no LPID freed: a leaf
/// root full of four maximum cells; nine spares at LPIDs 2 to 10, their
/// handles dropped, so `next_lpid` is 11, MapLeaf 2's last LPID, with no free
/// LPID; `evict_all`, then the root reloaded. So MapLeaf 2 is evicted and
/// MapLeaf 3 was never made. The insert plans a root split of two LPIDs, 11
/// and 12, which lie under MapLeafs 2 and 3. A tree hook records, at each
/// `RestartPinned`, T1's own pins on MapLeafs 2 and 3; a `Steer` bounds the
/// restarts.
///
/// On the Base this livelocked (verdict A-4a-E-B §3 F2): the first attempt
/// restarted for MapLeaf 2, the retry for MapLeaf 3, and every attempt after
/// that found MapLeaf 3 left with no candidate (L1 counted the LPIDs from
/// `next_lpid` on under the MapLeaf covering `next_lpid` only), dropped its
/// pin and pinned it again, for ever.
///
/// Pass: one restart, `NeedMapLeaf(2)`, and one `RestartPinned`, where T1
/// holds one pin of its own on MapLeaf 2 and one on MapLeaf 3; `Allocated`
/// names `[11, 12]`; `New`; height 2; the root LPID unchanged; MapLeaf 3
/// resident; `leak_check` with the nine spares counted; the store not
/// poisoned. Mutant FRESH-ONE-LEAF brings the livelock back (the `restart
/// budget` panic); RESTART-PINS-FIRST-ONLY makes two restarts, `NeedMapLeaf(2)`
/// then `(3)`.
#[test]
fn alloc_straddle_restarts_once() {
    let ps = 4096u32;
    let pool = Arc::new(store(ps, 34, FANOUT, 1).expect("a store").1);
    let first = BTree::create(&pool).expect("the tree");
    let root = first.root();
    for cell in max_cells(ps).expect("the root's cells") {
        assert!(
            matches!(first.insert(&cell.key, &cell.value, 0), Ok(Inserted::New)),
            "a maximum cell into the leaf root"
        );
    }
    drop(first);
    assert_eq!(root, 1, "the leaf root is LPID 1");
    // Nine spares at LPIDs 2 to 10, their handles dropped: MapLeaf 0 holds 1
    // to 3, MapLeaf 1 holds 4 to 7, MapLeaf 2 holds 8 to 11, and `next_lpid`
    // 11 is MapLeaf 2's last LPID. No LPID is freed.
    for _ in 0..9 {
        drop(BTree::create(&pool).expect("a spare"));
    }
    evict_all(&pool).expect("everything evicted");
    reload(&pool, root).expect("the root reloaded");
    let (m2, m3) = (2u64, 3u64);
    {
        let stats = pool.lpid_stats().expect("stats");
        assert_eq!(
            (stats.next_lpid, stats.free),
            (11, 0),
            "next_lpid is 11 and no LPID is free"
        );
    }
    assert!(
        pool.frame_of(mapleaf(m2)).expect("frame_of").is_none(),
        "MapLeaf 2, evicted, maps no LPID of the root"
    );
    assert!(
        pool.frame_of(mapleaf(m3)).expect("frame_of").is_none(),
        "MapLeaf 3 was never made"
    );
    assert!(
        pool.frame_of(mapleaf(0)).expect("frame_of").is_some(),
        "the root's MapLeaf is resident"
    );
    assert!(
        pool.frame_of(lpid(root)).expect("frame_of").is_some(),
        "the leaf root is resident"
    );
    let new = max_new(ps).expect("the new cell");
    let steer = Steer::new();
    steer.restart_budget(4);
    let inner = steer.hook();
    let pins: StraddlePins = Arc::new(Mutex::new(Vec::new()));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let pins = Arc::clone(&pins);
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            if let TreeEvent::RestartPinned = event {
                let on2 = own_pins(&pool, mapleaf(m2)).map_err(said);
                let on3 = own_pins(&pool, mapleaf(m3)).map_err(said);
                lock(&pins).push((on2, on3));
            }
        })
    };
    let out = BTree::at(&pool, root)
        .with_hook(hook)
        .insert(&new.key, &new.value, 0);
    assert_eq!(
        restarts(&steer),
        vec![(RestartCause::NeedMapLeaf(m2), false)],
        "one restart, for MapLeaf 2: it pins MapLeafs 2 and 3, both the retry needs"
    );
    assert_eq!(
        *lock(&pins),
        vec![(Ok(1), Ok(1))],
        "one RestartPinned, where T1 holds one pin of its own on MapLeaf 2 and one on MapLeaf 3"
    );
    assert_eq!(
        events_of_kind(&steer, "alloc"),
        vec![TreeEvent::Allocated {
            lpids: vec![11, 12]
        }],
        "the allocation takes LPIDs 11 and 12, under MapLeafs 2 and 3"
    );
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    let tree = BTree::at(&pool, root);
    assert_eq!(tree.check().expect("the tree checks").height, 2);
    assert_eq!(tree.root(), root, "the root LPID is unchanged");
    assert!(
        pool.frame_of(mapleaf(m3)).expect("frame_of").is_some(),
        "MapLeaf 3, made by the restart, is resident"
    );
    // The spares 2 to 10 are allocated and unreachable: counted as such; 11
    // and 12 are the split's pages, reached from the root.
    let mut trees: Vec<BTree<'_, TreeFile>> = vec![BTree::at(&pool, root)];
    trees.extend((2..=10u64).map(|x| BTree::at(&pool, x)));
    leak_check(&pool, &trees).expect("no leak");
}
