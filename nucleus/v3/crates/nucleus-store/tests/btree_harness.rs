//! §15.1's forms on the interleaving harness (card A-4a-E-B, Work 6; A-4c0;
//! S-STORE §15 "The interleaving harness"): `t_alloc_restart_progress`'s
//! run (3), `t_root_latch_fair`'s cold variant (both runs) and
//! `t_pin_load_race`'s case (l).
//!
//! Every test is a scenario generic over `H: Harness`, run through `check`
//! under a stated exploration and step budget; the body builds its fixture
//! inside each execution, on the model checker's backend, so the harness
//! runs the pool's own code and the tree's. A pass needs every execution to
//! pass and end within the budget; a `Failure` of any class fails the test.
//! No test panics under the harness (SF-B9): every body returns `Err`, and
//! only the `#[test]` fn asserts on `check`'s result. Pool events and tree
//! events go through one controller on the sync facade (`ModelSteer`), a
//! thread tag being the running task's; every wait is on an event a hook or
//! a thread sends; every bound is a count.
//!
//! Mutants: MAPLEAF-WAIT-UNDER-INNER and WALK-LAST-SLOT-SKIPPED
//! (`t_alloc_restart_race_loading`; the second through S2's image check, card
//! A-4a-G), READER-IO-UNDER-LATCH (`t_root_latch_fair_cold`),
//! READER-WAIT-UNDER-LATCH (`t_root_latch_fair_cold_loading`),
//! CREATE-WAIT-UNDER-MAPLEAF (`t_pin_load_race_l`).

mod btree_support;
mod btree_wb_support;
use nucleus_store_testkit as harness;
mod wb_support;

use std::sync::Arc;

use btree_support::f_min;
use btree_wb_support::{
    Ctl, DoneOnDrop, Msg, Seen, cell_of_cost, cells_in, clean_unpinned, evict_everything,
    evict_out, fill, frame_state, fresh_page, mapleaf_ref, new_cell, pages_of, pin, quarter, said,
    shuttle_tag, small_cell, store_at_floor, tree_of_height_2, user_key_ending,
};
use harness::{Bounds, Explore, Harness, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Inserted, RestartCause, TreeEvent};
use nucleus_store::buf::{Hold, HookPoint, PageKey, PinOutcome, Pool};
use wb_support::WbFile;
use wb_support::drive::s1_flip;
use wb_support::wb_pool;

use HookPoint::{
    EvictWrite, GateExclusiveWaiting, LatchQueued, LatchTaking, LoadPublished, LoadWaiting,
    TableLocking,
};

/// How many events a wait may pass before it is an error: a count.
const EVENT_BOUND: usize = 4096;

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of a MapLeaf.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// A harness thread's handle to what it answers.
type Answer<H, T> = <H as Harness>::Handle<T>;

/// A read's answer, as a harness thread returns it.
type Read<H> = Answer<H, Result<Option<Vec<u8>>, StoreError>>;

/// Run `f` as a harness thread the controller steers: it sends
/// `Done(tag)`, the running task's tag, when its closure ends.
fn spawn_task<H: Harness, T: Send + 'static>(
    ctl: &Ctl<usize, H>,
    f: impl FnOnce() -> T + Send + 'static,
) -> Answer<H, T> {
    let ctl = ctl.clone();
    H::spawn(move || {
        let tag = shuttle_tag();
        let _done = DoneOnDrop { ctl, tag };
        f()
    })
}

/// The next event for which `want` answers true, passing over every other;
/// `Err` when `stop` answers true first, or after [`EVENT_BOUND`] events.
fn next_matching<H: Harness>(
    ctl: &Ctl<usize, H>,
    want: impl Fn(&Seen<usize>) -> bool,
    stop: impl Fn(&Seen<usize>) -> bool,
    what: &str,
) -> Result<Seen<usize>, String> {
    let mut passed = 0;
    loop {
        let seen = ctl.next_event()?;
        if want(&seen) {
            return Ok(seen);
        }
        if stop(&seen) {
            return Err(format!("{what}: got {seen:?}"));
        }
        passed += 1;
        if passed > EVENT_BOUND {
            return Err(format!("{what}: {EVENT_BOUND} events passed without it"));
        }
    }
}

/// Whether an event ends a script early: a pause reached that the script
/// did not expect, a note, or the queue's. A thread's `Done` is passed
/// over: it follows the join that took the thread's answer, and a thread
/// that ends early leaves the controller's wait a `Deadlock` the checker
/// reports, never a pass.
fn is_stop(seen: &Seen<usize>) -> bool {
    matches!(seen, Seen::Arrived(..) | Seen::Disconnected | Seen::Note(_))
}

/// Drop the pool, and answer whether it went (card BTREE-HARNESS-MEM-1): the
/// pool shares its file, so the scenario's own reference to the file is the
/// last one once the pool is freed. A pool that outlives its execution, by a
/// cycle through its hook or by a reference the store keeps, is kept once for
/// each of a test's 1,000 executions. No scheduling point: `Arc` is
/// `std`'s.
fn pool_ends<H: Harness>(pool: Arc<Pool<WbFile, H>>, file: &Arc<WbFile>) -> Result<(), String> {
    drop(pool);
    match Arc::strong_count(file) {
        1 => Ok(()),
        n => Err(format!(
            "the pool outlives its execution: {n} hold its file"
        )),
    }
}

// --------------------------------------------------------------- case (l)

/// `t_pin_load_race_l` (card A-4a-E-B, Work 6; §15 I-PIN-CURRENT case (l);
/// `split_waits_for_load_unlatched`'s fixture on the harness's backend): a
/// tree whose leaf root is full; `K`, the LPID the split will take, with its
/// MapLeaf resident; T1 (S3) pins `K` and is paused at `LoadPublished`; T3's
/// insert finds `K` `Loading` at L8 (1) and waits; at T3's `LoadWaiting` for
/// `K` the controller releases T1. Mutant CREATE-WAIT-UNDER-MAPLEAF fails
/// it: a `Deadlock` in every execution.
#[test]
fn t_pin_load_race_l() {
    const BOUNDS: Bounds = Bounds {
        explore: Explore::Pct {
            seed: 0x0A4A_E021,
            depth: 3,
            executions: 1000,
        },
        max_steps: 400_000,
    };
    let report = check(BOUNDS, pin_load_race_l::<Shuttle>)
        .map_err(|f| format!("t_pin_load_race_l: {f}"))
        .unwrap();
    assert_eq!(report.executions, 1000, "PCT's executions");
}

/// The scenario of case (l), built inside the execution.
fn pin_load_race_l<H: Harness>() -> Result<(), String> {
    let fanout = 4;
    let (frames, floor) = (f_min(3, 5), 5);
    let (file, pool) = wb_pool::<H>(frames, fanout, 600, 1, floor).map_err(said)?;
    let pool = Arc::new(pool);
    if pool.sizing().minimum != u64::from(frames) {
        return Err(format!("the pool's minimum is {}", pool.sizing().minimum));
    }
    // The tree: a leaf root filled by four maximum cells.
    let first = BTree::create(&pool).map_err(said)?;
    let root = first.root();
    let k_len = nucleus_store::page::k_max(4096)
        .checked_sub(10)
        .ok_or("K_MAX below a user key's minimum")?;
    for i in 1..=4u8 {
        let cell = cell_of_cost(
            &user_key_ending(0x01, 0x01, i, k_len).map_err(said)?,
            5,
            quarter(),
        )
        .map_err(said)?;
        if !matches!(first.insert(&cell.key, &cell.value, 0), Ok(Inserted::New)) {
            return Err(format!("the filler {i} was not new"));
        }
    }
    let stats = first.check().map_err(said)?;
    if stats.height != 1 {
        return Err(format!("the tree is of height {}", stats.height));
    }
    // `K`: the LPID the split will take, its MapLeaf resident.
    let k = pool.lpid_stats().map_err(said)?.next_lpid;
    if pool.frame_of(mapleaf(k / fanout)).map_err(said)?.is_none() {
        return Err("K's MapLeaf is not resident".to_string());
    }
    let new = cell_of_cost(
        &user_key_ending(0xFF, 0x01, 5, k_len).map_err(said)?,
        7,
        quarter(),
    )
    .map_err(said)?;
    let ctl = Ctl::<usize, H>::new(shuttle_tag)?;
    pool.set_hook(Some(ctl.pool_hook()));
    ctl.pause_when(
        "T1 published",
        move |msg| matches!(msg, Msg::Pool { point: LoadPublished, key: PageKey::Lpid(x), .. } if *x == k),
    )?;
    ctl.report(
        "T3 waiting",
        move |msg| matches!(msg, Msg::Pool { point: LoadWaiting, key: PageKey::Lpid(x), .. } if *x == k),
    )?;
    // T1: a test-only pin (S3) of `K`, of which no page is mapped.
    let t1_pool = Arc::clone(&pool);
    let t1 = spawn_task(&ctl, move || {
        t1_pool
            .pin_page(lpid(k), &Hold::nothing())
            .map(|outcome| matches!(outcome, PinOutcome::Unmapped))
    });
    let arrived = next_matching(
        &ctl,
        |seen| matches!(seen, Seen::Arrived(tag, _) if *tag == "T1 published"),
        is_stop,
        "T1's LoadPublished",
    );
    // T3: the insert, which allocates `K` and `K + 1`.
    let hook = ctl.tree_hook();
    let t3_pool = Arc::clone(&pool);
    let t3 = spawn_task(&ctl, move || {
        BTree::at(&t3_pool, root)
            .with_hook(hook)
            .insert(&new.key, &new.value, 0)
    });
    let waiting = arrived.and_then(|_| {
        next_matching(
            &ctl,
            |seen| matches!(seen, Seen::Reported(tag, _) if *tag == "T3 waiting"),
            is_stop,
            "T3's LoadWaiting for K",
        )
    });
    // T3 waited before T1 was released (S-STORE §15 I-PIN-CURRENT (f): "T3
    // must wait first"): the wait above took T3's `LoadWaiting` for `K` or
    // ended the execution, and a T3 that ended without waiting left it a
    // `Deadlock` the checker reports.
    waiting?;
    let _ = ctl.release_all();
    let r1 = H::join(t1);
    let r3 = H::join(t3);
    let unmapped = r1.map_err(said)?.map_err(said)?;
    if !unmapped {
        return Err("T1's pin of K was not Unmapped".to_string());
    }
    let inserted = r3.map_err(said)?.map_err(said)?;
    if inserted != Inserted::New {
        return Err(format!("T3's insert gave {}", said(inserted)));
    }
    // One frame holds `K`, with T3's leaf: exactly one frame in the pool is
    // keyed `K` (T1's load left no second one), the pool names it for `K`,
    // a pin of `K` gets it, and its page is a Leaf whose id is `K`.
    let mut keyed = 0usize;
    for f in 0..pool.frames() {
        let info = pool
            .frame_info(nucleus_store::buf::FrameId(f))
            .map_err(said)?;
        if info.key == Some(lpid(k)) {
            keyed += 1;
        }
    }
    if keyed != 1 {
        return Err(format!("{keyed} frames hold K, where one does"));
    }
    let named = pool.frame_of(lpid(k)).map_err(said)?;
    let page = pin(&pool, lpid(k), &Hold::nothing()).map_err(said)?;
    let in_frame = (page.frame(), named);
    let header = {
        let g = page.latch_shared().map_err(said)?;
        let h = nucleus_store::page::read_header(&g).map_err(said);
        drop(g);
        h?
    };
    drop(page);
    if in_frame.1 != Some(in_frame.0) {
        return Err(format!(
            "a pin of K gets frame {:?}, where the pool names {:?}",
            in_frame.0, in_frame.1
        ));
    }
    if (header.kind, header.id) != (nucleus_store::page::Kind::Leaf, k) {
        return Err(format!(
            "K's frame holds a {:?} page with id {}, not T3's leaf",
            header.kind, header.id
        ));
    }
    // The tree: the root LPID unchanged, of height 2 after the split, and
    // it checks.
    let tree = BTree::at(&*pool, root);
    if tree.root() != root {
        return Err("the root LPID changed".to_string());
    }
    let stats = tree.check().map_err(said)?;
    if stats.height != 2 || stats.pages != 3 {
        return Err(format!(
            "the tree is {stats:?}, not three pages of height 2"
        ));
    }
    pool_ends(pool, &file)
}

// ------------------------------------------------------------- run (3)

/// `t_alloc_restart_race_loading` (card A-4a-E-B, Work 6; §15 I-LINK-ATOMIC's
/// race variant, run (3); §5.6 "Restart"): Work 2's fixture and script with
/// run (2)'s state, a loader Ld holding `M` at `LoadPublished` before the
/// pool is filled, so that B's A4 finds `M` being loaded and waits with the
/// MapInner's latch released. Mutant MAPLEAF-WAIT-UNDER-INNER fails it: a
/// `Deadlock` in every execution. WALK-LAST-SLOT-SKIPPED (card A-4a-G) fails
/// it through the image check: the map phase's level-1 walk skips its last
/// slot, so the image maps fewer LPIDs than the trees reach.
#[test]
fn t_alloc_restart_race_loading() {
    const BOUNDS: Bounds = Bounds {
        explore: Explore::Pct {
            seed: 0x0A4A_E031,
            depth: 3,
            executions: 1000,
        },
        max_steps: 400_000,
    };
    let report = check(BOUNDS, race_loading::<Shuttle>)
        .map_err(|f| format!("t_alloc_restart_race_loading: {f}"))
        .unwrap();
    assert_eq!(report.executions, 1000, "PCT's executions");
}

/// The scenario of run (3), built inside the execution: Work 2's fixture at
/// fanout 2 and `a` = 8, with one spare. The fill dirties that spare by a pin
/// and an insert that fits, then takes the frames still free by the
/// controller's own reservations, held until both threads ended: at
/// `F_min(4, 3)` = 92 frames (86 ordinary) spares alone would need 54 of
/// them, and their creates cost the execution more than thrice its steps,
/// past Limit 6's 120 s (RESULT, judgment calls). The state is Work 2's:
/// `free` 0, every resident frame no thread pins dirty, so B's frame
/// acquisition evicts a dirty page. Then S2's image check (card A-4a-G,
/// A-4a-E-D1; `btree_wb_support::image_check`, as `btree_race.rs`'s variants
/// make it): everything evicted in epoch 1, one flip, step 2 whole, and the
/// image read back through the file; its mapped set is every LPID allocated
/// and holds `a` and `a + 1`.
fn race_loading<H: Harness>() -> Result<(), String> {
    let (fanout, a) = (2u64, 8u64);
    let m = a / fanout;
    let frames = f_min(4, 3);
    let (file, pool) = store_at_floor::<H>(frames, fanout, 4, 3).map_err(said)?;
    let pool = Arc::new(pool);
    if pool.sizing().minimum != u64::from(frames) || pool.height_bound() != 3 {
        return Err(format!("the pool's sizing is {:?}", pool.sizing()));
    }
    let x = tree_of_height_2(&pool).map_err(said)?;
    let y = tree_of_height_2(&pool).map_err(said)?;
    let new = new_cell(5, 7).map_err(said)?;
    // The spares: every LPID below `a`, each made and written.
    let mut spares = Vec::new();
    while pool.lpid_stats().map_err(said)?.next_lpid < a {
        let spare = fresh_page(&pool).map_err(said)?;
        evict_out(&pool, lpid(spare)).map_err(said)?;
        spares.push(spare);
    }
    let next = pool.lpid_stats().map_err(said)?.next_lpid;
    if next != a || pool.frame_of(mapleaf(m)).map_err(said)?.is_some() {
        return Err(format!("the layout gave next_lpid {next}"));
    }
    if pool.leaf_parent_id(m).map_err(said)?.is_some()
        && !mapleaf_ref(&pool, m).map_err(said)?.is_null()
    {
        return Err(format!("MapLeaf {m}'s ref is set"));
    }
    // Both paths dirty and pinned by the controller until both inserts end.
    let mut paths = Vec::with_capacity(4);
    for page in [x.root, x.target, y.root, y.target] {
        paths.push(pin(&pool, lpid(page), &Hold::nothing()).map_err(said)?);
    }
    let ctl = Ctl::<usize, H>::new(shuttle_tag)?;
    pool.set_hook(Some(ctl.pool_hook()));
    let restart = TreeEvent::Restart {
        cause: RestartCause::NeedMapLeaf(m),
        mutated: false,
    };
    ctl.pause_when(
        "B restart",
        move |msg| matches!(msg, Msg::Tree { event, .. } if *event == restart),
    )?;
    ctl.report("B waiting", move |msg| {
        msg.is_pool_at(LoadWaiting, mapleaf(m))
    })?;
    let b_pool = Arc::clone(&pool);
    let b_hook = ctl.tree_hook();
    let new_b = new_cell(5, 7).map_err(said)?;
    let b = spawn_task(&ctl, move || {
        BTree::at(&b_pool, y.root)
            .with_hook(b_hook)
            .insert(&new_b.key, &new_b.value, 0)
    });
    let mut ld: Option<Answer<H, Result<(), StoreError>>> = None;
    // The fill's reservations, held until both threads ended.
    let mut reservations: Vec<nucleus_store::buf::FrameReservation<'_, WbFile, H>> = Vec::new();
    let run = (|| -> Result<(), String> {
        next_matching(
            &ctl,
            |seen| matches!(seen, Seen::Arrived(tag, _) if *tag == "B restart"),
            is_stop,
            "B's Restart",
        )?;
        // A runs to its end.
        let a_pool = Arc::clone(&pool);
        let a_hook = ctl.tree_hook();
        let new_a = new_cell(5, 7).map_err(said)?;
        let a_task = spawn_task(&ctl, move || {
            BTree::at(&a_pool, x.root)
                .with_hook(a_hook)
                .insert(&new_a.key, &new_a.value, 0)
        });
        let a_out = H::join(a_task).map_err(said)?.map_err(said)?;
        if a_out != Inserted::New {
            return Err(format!("A's insert gave {}", said(a_out)));
        }
        // A's restart mapped `a`: its `Allocated` is in the log.
        let logged = ctl.log()?.iter().any(
            |msg| matches!(msg.tree(), Some(TreeEvent::Allocated { lpids }) if *lpids == vec![a]),
        );
        if !logged {
            return Err(format!("no Allocated names LPID {a} after A's insert"));
        }
        // Run (2)'s state: `a`'s page evicted, then `M` written and dropped.
        evict_out(&pool, lpid(a)).map_err(said)?;
        evict_out(&pool, mapleaf(m)).map_err(said)?;
        if frame_state(&pool, mapleaf(m)).map_err(said)?.is_some() {
            return Err("a frame holds M where run (2) needs none".to_string());
        }
        // Ld pins `M` and is paused once its frame is in the page table,
        // before the pool is filled.
        ctl.pause_when("Ld published", move |msg| {
            msg.is_pool_at(LoadPublished, mapleaf(m))
        })?;
        let l_pool = Arc::clone(&pool);
        ld = Some(spawn_task(&ctl, move || {
            l_pool.pin_page(mapleaf(m), &Hold::nothing()).map(|_| ())
        }));
        next_matching(
            &ctl,
            |seen| matches!(seen, Seen::Arrived(tag, _) if *tag == "Ld published"),
            is_stop,
            "Ld's LoadPublished",
        )?;
        // The fill: the spare by a pin and an insert that fits, then the
        // frames still free by the controller's own reservations; then no
        // frame is free and every resident frame no thread pins is dirty.
        let (dirtied, _reserved) = fill(&pool, &spares, &mut reservations).map_err(said)?;
        if dirtied != 1
            || pool.stats().map_err(said)?.free != 0
            || !clean_unpinned(&pool).map_err(said)?.is_empty()
        {
            return Err("the pool is not full of dirty pages".to_string());
        }
        // B goes on; at its `LoadWaiting` for `M` the controller releases Ld.
        ctl.release("B restart")?;
        let seen = next_matching(
            &ctl,
            |seen| matches!(seen, Seen::Reported(tag, _) if *tag == "B waiting"),
            is_stop,
            "B's LoadWaiting for M",
        );
        ctl.release("Ld published")?;
        seen?;
        Ok(())
    })();
    let _ = ctl.release_all();
    let b_out = H::join(b).map_err(said)?.map_err(said)?;
    let ld_out = ld.map(H::join).ok_or("Ld was not started")?.map_err(said)?;
    run?;
    drop(reservations);
    if b_out != Inserted::New {
        return Err(format!("B's insert gave {}", said(b_out)));
    }
    ld_out.map_err(said)?;
    drop(paths);
    // Both LPIDs are mapped: `entry_of` resolves for each, `a`'s entry is
    // set (its page was written by the eviction, and a pin would load it
    // through that entry), and `a + 1`'s page, made
    // and never written, is held by a frame (§4.1: "a page that has been
    // allocated and not yet written also has slot 0, and a frame holds it"),
    // so a pin finds it.
    for lpid in [a, a + 1] {
        let entry = pool.entry_of(lpid).map_err(said)?;
        if lpid == a && entry.is_null() {
            return Err(format!("LPID {lpid}'s entry is not set"));
        }
        if lpid == a + 1 && entry != nucleus_store::meta::Ref::NULL {
            return Err(format!(
                "LPID {lpid}'s page, never written, has the entry {entry:?}"
            ));
        }
        // A pin of each finds its page: `a`'s through its entry, `a + 1`'s in
        // the frame that holds it.
        let p = pin(&pool, PageKey::Lpid(lpid), &Hold::nothing()).map_err(said)?;
        drop(p);
    }
    let mut problems = Vec::new();
    btree_wb_support::image_check(
        &pool,
        &file,
        btree_wb_support::ImageOf {
            trees: &[(x.root, "X"), (y.root, "Y")],
            spares: &spares,
            new: &new,
            a,
            fanout,
        },
        &mut problems,
    )
    .map_err(said)?;
    if !problems.is_empty() {
        return Err(problems.join("\n"));
    }
    pool_ends(pool, &file)
}

// ------------------------------------------- t_root_latch_fair's cold variant

/// `t_root_latch_fair_cold` (card A-4a-E-B, Work 6; §15 I-LATCH, the cold
/// variant's run 1; S1 for the flip): the reader Rd meets a non-resident
/// child under the root while a gated writer queues on the root with a flip
/// pending. Mutant READER-IO-UNDER-LATCH fails it: the hook, or `Deadlock`.
#[test]
fn t_root_latch_fair_cold() {
    const BOUNDS: Bounds = Bounds {
        explore: Explore::Pct {
            seed: 0x0A4A_E011,
            depth: 3,
            executions: 1000,
        },
        max_steps: 400_000,
    };
    check(BOUNDS, move || latch_fair_cold::<Shuttle>(false))
        .map_err(|f| format!("t_root_latch_fair_cold: {f}"))
        .unwrap();
}

/// `t_root_latch_fair_cold_loading` (card A-4a-E-B, Work 6; the cold
/// variant's run 2): the reader meets that child being loaded by another
/// thread. Mutant READER-WAIT-UNDER-LATCH fails it: the hook, or `Deadlock`.
#[test]
fn t_root_latch_fair_cold_loading() {
    const BOUNDS: Bounds = Bounds {
        explore: Explore::Pct {
            seed: 0x0A4A_E012,
            depth: 3,
            executions: 1000,
        },
        max_steps: 400_000,
    };
    check(BOUNDS, move || latch_fair_cold::<Shuttle>(true))
        .map_err(|f| format!("t_root_latch_fair_cold_loading: {f}"))
        .unwrap();
}

/// The scenario of the cold variant, built inside the execution; with
/// `loading`, a loader Ld pins `C` and is paused at `LoadPublished` until
/// Rd's `LoadWaiting` for `C`.
fn latch_fair_cold<H: Harness>(loading: bool) -> Result<(), String> {
    let (frames, floor, fanout) = (f_min(4, 5), 5, 4u64);
    let (file, pool) = wb_pool::<H>(frames, fanout, 600, 1, floor).map_err(said)?;
    let pool = Arc::new(pool);
    if pool.sizing().minimum != u64::from(frames) {
        return Err(format!("the pool's minimum is {}", pool.sizing().minimum));
    }
    // The tree, by inserts: four maximum cells fill the leaf root, the fifth
    // splits it.
    let first = BTree::create(&pool).map_err(said)?;
    let root = first.root();
    let k_len = nucleus_store::page::k_max(4096)
        .checked_sub(10)
        .ok_or("K_MAX below a user key's minimum")?;
    let mut cells_made = Vec::new();
    for i in 1..=4u8 {
        let cell = cell_of_cost(
            &user_key_ending(0x01, 0x01, i, k_len).map_err(said)?,
            5,
            quarter(),
        )
        .map_err(said)?;
        first.insert(&cell.key, &cell.value, 0).map_err(said)?;
        cells_made.push(cell);
    }
    let new = cell_of_cost(
        &user_key_ending(0xFF, 0x01, 5, k_len).map_err(said)?,
        7,
        quarter(),
    )
    .map_err(said)?;
    first.insert(&new.key, &new.value, 0).map_err(said)?;
    let stats = first.check().map_err(said)?;
    if stats.height != 2 || stats.pages != 3 {
        return Err(format!(
            "the tree is {:?}, not three pages of height 2",
            stats
        ));
    }
    // Every dirty page evicted, one S1 flip, X's pages reloaded (clean),
    // then C evicted (clean: dropped).
    evict_everything(&pool).map_err(said)?;
    let e = s1_flip(&pool).map_err(said)?;
    if e != 2 {
        return Err(format!("the first flip gave epoch {e}, not 2"));
    }
    for page in pages_of(&pool, root).map_err(said)? {
        drop(pin(&pool, lpid(page), &Hold::nothing()).map_err(said)?);
    }
    // C is the left leaf: the first page of `pages()` that is a Leaf. The
    // reader's key, the first cell inserted, lies in it (the fixture's
    // assertion: a reader whose leaf stayed resident would never go cold).
    let read_key = cells_made
        .first()
        .map(|c| c.key.clone())
        .ok_or("no key to read")?;
    let c = {
        let mut found = None;
        for page in pages_of(&pool, root).map_err(said)? {
            let p = pin(&pool, lpid(page), &Hold::nothing()).map_err(said)?;
            let cells = cells_in(&p.latch_shared().map_err(said)?).map_err(said)?;
            drop(p);
            if let btree_wb_support::Cells::Leaf(list) = &cells
                && list.iter().any(|(key, _)| *key == read_key)
            {
                if found.is_some() {
                    return Err("the reader's key lies in two leaves".to_string());
                }
                found = Some(page);
            }
        }
        found.ok_or("X has no leaf holding the reader's key")?
    };
    // The other leaf is resident: the writer's cell fits it.
    if pages_of(&pool, root).map_err(said)?.len() != 3 {
        return Err("X is not three pages".to_string());
    }
    evict_out(&pool, lpid(c)).map_err(said)?;
    // The writer's cell: into another leaf, fitting.
    let w_cell = small_cell(&[0x02], 1, 5, &[0x5A; 8]).map_err(said)?;
    // The controller.
    let ctl = Ctl::<usize, H>::new(shuttle_tag)?;
    pool.set_hook(Some(ctl.marking_hook(&pool, READER_MARK)));
    ctl.rules(|rules| {
        rules.reader_rule = true;
        rules.reader_latch_key = Some(lpid(root));
    })?;
    ctl.pause_when("Ld published", move |msg| {
        msg.is_pool_at(LoadPublished, lpid(c))
    })?;
    ctl.pause_when("Rd latch", move |msg| {
        msg.is_pool_at(LatchTaking, lpid(root))
    })?;
    ctl.report("Rd waiting", move |msg| {
        msg.is_pool_at(LoadWaiting, lpid(c))
    })?;
    ctl.report("W queued", move |msg| {
        msg.is_pool_at(LatchQueued, lpid(root))
    })?;
    ctl.report("S1 waiting", move |msg| {
        msg.is_pool_at(GateExclusiveWaiting, PageKey::Lpid(0))
    })?;
    let mut ld: Option<Answer<H, Result<(), StoreError>>> = None;
    let mut rd: Option<Read<H>> = None;
    let mut w: Option<Answer<H, Result<Inserted, StoreError>>> = None;
    let mut s1: Option<Answer<H, Result<u32, StoreError>>> = None;
    let run = (|| -> Result<(), String> {
        if loading {
            let l_pool = Arc::clone(&pool);
            ld = Some(spawn_task(&ctl, move || {
                l_pool.pin_page(lpid(c), &Hold::nothing()).map(|_| ())
            }));
            next_matching(
                &ctl,
                |seen| matches!(seen, Seen::Arrived(tag, _) if *tag == "Ld published"),
                is_stop,
                "Ld's LoadPublished",
            )?;
        }
        // Rd: the reader.
        let r_pool = Arc::clone(&pool);
        let r_hook = ctl.tree_hook();
        rd = Some(spawn_task(&ctl, move || {
            BTree::at(&r_pool, root).with_hook(r_hook).get(&read_key)
        }));
        // Rd's first latch, the root's: its tag is read from the arrival.
        let rd_tag = match next_matching(
            &ctl,
            |seen| matches!(seen, Seen::Arrived(tag, _) if *tag == "Rd latch"),
            is_stop,
            "Rd's LatchTaking for the root",
        )? {
            Seen::Arrived(_, msg) => msg.tag(),
            _ => return Err("Rd's LatchTaking was not an arrival".to_string()),
        };
        // The reader's rule watches Rd alone.
        ctl.rules(|rules| rules.reader_tag = Some(rd_tag))?;
        // Rd is paused at its first `TableLocking` after that, where it
        // holds the root shared.
        ctl.pause_when("Rd table", move |msg| {
            msg.tag() == rd_tag && msg.is_pool_at(TableLocking, PageKey::Lpid(0))
        })?;
        ctl.release("Rd latch")?;
        next_matching(
            &ctl,
            |seen| matches!(seen, Seen::Arrived(tag, _) if *tag == "Rd table"),
            is_stop,
            "Rd's TableLocking",
        )?;
        // W: the gated writer, which queues on the root.
        let w_pool = Arc::clone(&pool);
        let w_hook = ctl.tree_hook();
        w = Some(spawn_task(&ctl, move || {
            BTree::at(&w_pool, root)
                .with_hook(w_hook)
                .insert(&w_cell.key, &w_cell.value, 0)
        }));
        next_matching(
            &ctl,
            |seen| matches!(seen, Seen::Reported(tag, _) if *tag == "W queued"),
            is_stop,
            "W's LatchQueued on the root",
        )?;
        // S1 requests the gate exclusively.
        let s_pool = Arc::clone(&pool);
        s1 = Some(spawn_task(&ctl, move || s1_flip(&s_pool)));
        next_matching(
            &ctl,
            |seen| matches!(seen, Seen::Reported(tag, _) if *tag == "S1 waiting"),
            is_stop,
            "S1's GateExclusiveWaiting",
        )?;
        // The controller releases Rd; in run 2 Ld is released at Rd's wait.
        ctl.release("Rd table")?;
        if loading {
            next_matching(
                &ctl,
                |seen| matches!(seen, Seen::Reported(tag, _) if *tag == "Rd waiting"),
                is_stop,
                "Rd's LoadWaiting for C",
            )?;
            ctl.release("Ld published")?;
        }
        Ok(())
    })();
    let _ = ctl.release_all();
    let rd_out = rd.map(H::join);
    let w_out = w.map(H::join);
    let s1_out = s1.map(H::join);
    let ld_out = ld.map(H::join);
    run?;
    let violations = ctl.violations()?;
    if !violations.is_empty() {
        return Err(format!("the hook recorded violations: {violations:?}"));
    }
    // No `EvictWrite` after `GateExclusiveWaiting` (verdict A-4a-E-B, F1):
    // the point fires with the victim's key (`evict.rs` E4), never with
    // `NO_KEY`, so the check matches every firing, whatever its key.
    let log = ctl.log()?;
    let s1_at = log
        .iter()
        .position(|msg| msg.is_pool_at(GateExclusiveWaiting, PageKey::Lpid(0)))
        .ok_or("S1 never waited")?;
    if let Some(evict) = log[s1_at..].iter().find(|msg| {
        matches!(
            msg,
            Msg::Pool {
                point: EvictWrite,
                ..
            }
        )
    }) {
        return Err(format!(
            "an EvictWrite followed S1's GateExclusiveWaiting: {evict:?}"
        ));
    }
    let read = rd_out
        .ok_or("Rd was not started")?
        .map_err(said)?
        .map_err(said)?;
    let want = cells_made.first().map(|c| c.value.clone());
    if read.as_ref() != want.as_ref() {
        return Err(format!("Rd's get gave {read:?}, not the entry"));
    }
    let w_insert = w_out
        .ok_or("W was not started")?
        .map_err(said)?
        .map_err(said)?;
    if w_insert != Inserted::New {
        return Err(format!("W's insert gave {}", said(w_insert)));
    }
    let flipped = s1_out
        .ok_or("S1 was not started")?
        .map_err(said)?
        .map_err(said)?;
    if flipped != 3 {
        return Err(format!("S1's flip gave epoch {flipped}, not 3"));
    }
    if let Some(l) = ld_out {
        l.map_err(said)?.map_err(said)?;
    }
    pool_ends(pool, &file)
}

/// The tracker's mark for the reader's rule.
const READER_MARK: &str = "A-4a-E-B: a reader read a page, or waited for a load, under a latch";
