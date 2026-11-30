//! `t_alloc_restart_progress`'s race variants on OS threads (card A-4a-E-B,
//! Work 2; S-STORE §15 I-LINK-ATOMIC and I-MAP-GROW, §5.6 "Restart", §4.1
//! "Growth"; §15.1): runs (1) and (2), which pause B at its `Restart`, and
//! the MapInner and level races, which pause B inside its growth; each with
//! S2's image check through the file.
//!
//! The fixture: `WbFile` over `StdPrimitives` at `F_min(3, 3)` frames for A,
//! B and the controller, at the height floor 3 (asserted against
//! `sizing().minimum`); two trees `X` and `Y` of height 2, each with a full
//! target leaf under a root with room, so each insert splits one leaf and
//! allocates one LPID; both paths dirty and pinned by the controller until
//! both inserts end, so neither insert restarts for a cold page or pins a
//! MapLeaf at L5; every LPID below `next_lpid` = `a` allocated by spare
//! `create`s whose handles are dropped; `M` = `a / f` a MapLeaf never made
//! (no frame, a null ref, asserted).
//!
//! The script: B (Y's insert) pauses at its `Restart` for `NeedMapLeaf(M)`,
//! holding nothing; A (X's insert) runs to its end, its A4 making `M` and
//! its retry mapping `a`. The controller sets the run's state, then evicts
//! every clean page no thread pins and dirties spares (a pin and an insert
//! that fits, each) until no frame is free and every resident frame no
//! thread pins is dirty, so B's frame acquisition must evict a dirty page.
//! B is released; a pool hook pauses B's thread at every `EvictWrite` and
//! `LoadPublished` between its `Restart` and its `RestartPinned`, where the
//! controller runs the map-latch probe on `M` (Work 4). Then the flip, step
//! 2 whole, and S2's read-back: the image's mapped set is every LPID
//! allocated, holds `a` and `a + 1`, and each mapped tree page's cells
//! equal those the controller read through the pool before the flip.
//!
//! Every threaded test records, releases every paused thread, joins, then
//! asserts. Every wait is on an event a hook or a thread sends; every bound
//! is a count. Nothing reads a clock.
//!
//! Mutants: MAPLEAF-CREATE-UNCONDITIONAL (`t_alloc_restart_race_written`),
//! MAPLEAF-FRAME-UNDER-INNER (both runs, through the probe),
//! MAPLEAF-EXISTS-BY-REF (EQUIVALENT on this code; both runs),
//! MAPINNER-CREATE-UNCONDITIONAL (`t_alloc_restart_race_mapinner`),
//! LEVEL-GROW-UNCONDITIONAL (`t_alloc_restart_race_level`);
//! MAPLEAF-WAIT-UNDER-INNER is `btree_harness.rs`'s.

mod btree_support;
mod btree_wb_support;
mod wb_support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use btree_support::f_min;
use btree_wb_support::{
    Cell, Ctl, Msg, PROBE_WAITING, Seen, Tag, Tall, arm_probe, cells_in, cells_of,
    evict_everything, evict_out, fill, frame_state, fresh_page, geometry, invalid, mapleaf_ref,
    new_cell, pages_of, pin, said, spawn, spawn_probe, store_at_floor, tree_of_height_2,
};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Inserted, RestartCause, TreeEvent};
use nucleus_store::buf::{FrameReservation, HookPoint, MapShape, PageKey, Pin, Pool};
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::s1_checkpoint;
use wb_support::drive::s1_flip;
use wb_support::file::WbFile;

use HookPoint::{EvictWrite, GrowLocking, LoadPublished};

/// The mark the controller makes when a probe finds the MapInner's latch
/// held (Work 2): S3, so every wait ends.
const PROBE_MARK: &str = "A-4a-E-B: a page evicted or read under the MapInner's latch";

/// How many events a wait may pass before it is an error: a count, never a
/// clock.
const EVENT_BOUND: usize = 512;

/// The controller's tags for its pauses and reports.
const B_RESTART: &str = "B restart";
const B_GROW: &str = "B grow";
const B_PROBE: &str = "B probe";
const B_PINNED: &str = "B pinned";
const B_EVENTS: &str = "B events";
const A_EVENTS: &str = "A events";
const B_EVICTS: &str = "B evicts";

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of MapLeaf `i`.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// Where a variant pauses B: at its `Restart` (runs (1) and (2)), at the
/// `GrowLocking` before its latch of the level-2 MapInner (the MapInner
/// race), or at its first `GrowLocking`, before it latches the root (the
/// level race).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// B pauses at its `Restart` for `M`.
    Restart,
    /// B pauses at its `(r − 1)`-th `GrowLocking` for `M`.
    MapInner,
    /// B pauses at its first `GrowLocking` for `M`.
    Level,
}

/// The run's state after A ended (Work 2's runs (1) and (2)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Run (1): `a`'s page evicted, `M` unwritten, its frame in the table.
    Resident,
    /// Run (2): `a`'s page evicted, then `M` written and dropped.
    Written,
}

/// What the fixture leaves its test.
struct Race {
    /// The pool, shared with the threads.
    pool: Arc<Pool<WbFile, StdPrimitives>>,
    /// The file, for S2's walk.
    file: Arc<WbFile>,
    /// The tree A inserts into.
    x: Tall,
    /// The tree B inserts into.
    y: Tall,
    /// The cell each insert adds to its tree.
    new: Cell,
    /// The spares: empty leaf roots, written and not resident.
    spares: Vec<u64>,
    /// The first LPID under `M`, `next_lpid` at the fixture's end.
    a: u64,
    /// The MapLeaf that was never made.
    m: u64,
    /// The map's fanout.
    fanout: u64,
}

/// What the scenario and the image check record, asserted after the joins.
#[derive(Debug, Default)]
struct Outcome {
    /// Each probe's answer, in order: `true` when the latch was free.
    probes: Vec<bool>,
    /// B's `EvictWrite` firings between its `Restart` and its
    /// `RestartPinned`.
    b_evict_writes: usize,
    /// B's tree events, in order.
    b_log: Vec<TreeEvent>,
    /// A's tree events, in order.
    a_log: Vec<TreeEvent>,
    /// The map's shape and `M`'s parent after A ended.
    after_a: Option<(MapShape, Option<u32>)>,
    /// The map's shape and `M`'s parent after both inserts ended.
    after_b: Option<(MapShape, Option<u32>)>,
    /// The root's level at B's growth pause (the I-MAP-GROW variants).
    level_at_pause: Option<u8>,
    /// The fill: how many spares were dirtied, and how many frames the
    /// controller reserved (0: spares alone fill the pool, asserted).
    fill: (usize, usize),
    /// What did not hold, each with what was seen.
    problems: Vec<String>,
}

/// The fixture (card A-4a-E-B, Work 2): the store at `F_min(3, 3)` and the
/// height floor 3, `X` and `Y`, and the spares up to `a`. `a` is at a
/// MapLeaf boundary and above every page the trees took.
fn race_fixture(fanout: u64, a: u64) -> Result<Race, StoreError> {
    let f = f_min(3, 3);
    if f != 70 {
        return Err(invalid(&format!("F_min(3, 3) is {f}, not 70")));
    }
    let (file, pool) = store_at_floor::<StdPrimitives>(f, fanout, 3, 3)?;
    let pool = Arc::new(pool);
    let sizing = pool.sizing();
    if sizing.minimum != u64::from(f) || pool.height_bound() != 3 {
        return Err(invalid(&format!(
            "the pool's sizing is {sizing:?}, where the fixture needs minimum {f} and H 3"
        )));
    }
    let x = tree_of_height_2(&pool)?;
    let y = tree_of_height_2(&pool)?;
    let new = new_cell(5, 7)?;
    let mut spares = Vec::new();
    while pool.lpid_stats()?.next_lpid < a {
        let spare = fresh_page(&pool)?;
        evict_out(&pool, lpid(spare))?;
        spares.push(spare);
    }
    let got = pool.lpid_stats()?.next_lpid;
    if got != a || !a.is_multiple_of(fanout) {
        return Err(invalid(&format!(
            "next_lpid is {got}, not {a} at a MapLeaf boundary of fanout {fanout}"
        )));
    }
    let m = a / fanout;
    if pool.frame_of(mapleaf(m))?.is_some() {
        return Err(invalid(&format!(
            "MapLeaf {m} was made, where the fixture needs one never made"
        )));
    }
    // Its ref is null: a MapInner that exists holds null for it (§4.1), and
    // one that does not exist yet holds no ref at all.
    if pool.leaf_parent_id(m)?.is_some() && !mapleaf_ref(&pool, m)?.is_null() {
        return Err(invalid(&format!("MapLeaf {m}'s ref is set")));
    }
    Ok(Race {
        pool,
        file,
        x,
        y,
        new,
        spares,
        a,
        m,
        fanout,
    })
}

/// Both paths dirty and pinned by the controller until both inserts end
/// (Work 2): a pin on each tree's root and target leaf, each asserted dirty.
fn pin_paths<'p>(
    pool: &'p Pool<WbFile, StdPrimitives>,
    x: &Tall,
    y: &Tall,
) -> Result<Vec<Pin<'p, WbFile, StdPrimitives>>, StoreError> {
    let mut paths = Vec::with_capacity(4);
    for page in [x.root, x.target, y.root, y.target] {
        let p = pin(pool, lpid(page), &nucleus_store::buf::Hold::nothing())?;
        let dirty = match p.try_latch_shared()? {
            Some(g) => g.is_dirty(),
            None => return Err(invalid(&format!("page {page}'s latch is held"))),
        };
        if !dirty {
            return Err(invalid(&format!(
                "page {page} is clean, where the fixture needs both paths dirty"
            )));
        }
        paths.push(p);
    }
    Ok(paths)
}

/// The shape of the map and `M`'s level-1 parent, as the I-MAP-GROW
/// variants compare them.
fn shape_of(
    pool: &Pool<WbFile, StdPrimitives>,
    m: u64,
) -> Result<(MapShape, Option<u32>), StoreError> {
    Ok((pool.map_shape()?, pool.leaf_parent_id(m)?))
}

/// The next event for which `want` answers true, passing over every other;
/// `Err` when `stop` answers true first (a thread ended, or a pause was
/// reached that the script did not expect), or after [`EVENT_BOUND`]
/// passed events.
fn next_matching(
    ctl: &Ctl<Tag, StdPrimitives>,
    want: impl Fn(&Seen<Tag>) -> bool,
    stop: impl Fn(&Seen<Tag>) -> bool,
    what: &str,
) -> Result<Seen<Tag>, String> {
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

/// Whether an event ends the script early: a pause reached, a thread's end,
/// or the queue's.
fn is_stop(seen: &Seen<Tag>) -> bool {
    matches!(
        seen,
        Seen::Arrived(..) | Seen::Done(_) | Seen::Disconnected | Seen::Note(_)
    )
}

/// The scenario (card A-4a-E-B, Work 2's common script and the three
/// placements): everything up to both inserts ending, every thread released
/// and joined; the controller's pins on both paths, which the caller holds
/// across the call. Whatever the script finds, every pause is released
/// before the scope joins its threads.
fn scenario(fx: &Race, place: Place, state: State) -> Result<Outcome, String> {
    let pool = Arc::clone(&fx.pool);
    let m = fx.m;
    let ctl = Ctl::<Tag, StdPrimitives>::new(btree_wb_support::tag)?;
    pool.set_hook(Some(ctl.pool_hook()));
    let restart = TreeEvent::Restart {
        cause: RestartCause::NeedMapLeaf(m),
        mutated: false,
    };
    let restart_pause = restart.clone();
    ctl.report(B_EVENTS, move |msg| {
        msg.tag() == Tag::B && msg.tree().is_some()
    })?;
    ctl.report(A_EVENTS, move |msg| {
        msg.tag() == Tag::A && msg.tree().is_some()
    })?;
    ctl.report(B_EVICTS, move |msg| msg.is_pool(Tag::B, EvictWrite))?;
    ctl.report(B_PINNED, move |msg| {
        msg.is_tree(Tag::B, &TreeEvent::RestartPinned)
    })?;
    ctl.pause_when(B_RESTART, move |msg| msg.is_tree(Tag::B, &restart_pause))?;
    let want_firing = match place {
        Place::Restart => 0,
        Place::MapInner => usize::from(pool.map_shape().map_err(said)?.root_level)
            .checked_sub(1)
            .ok_or_else(|| "the map's root is at level 0".to_string())?,
        Place::Level => 1,
    };
    if place != Place::Restart {
        let firings = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&firings);
        ctl.pause_when(B_GROW, move |msg| {
            if !matches!(msg, Msg::Pool { tag: Tag::B, point: GrowLocking, key: PageKey::MapLeaf(i), .. } if *i == m)
            {
                return false;
            }
            let n = counted.fetch_add(1, Ordering::SeqCst) + 1;
            n == want_firing
        })?;
    }
    let mut out = Outcome::default();
    let mut script = Script {
        fx,
        ctl: &ctl,
        pool: &pool,
        place,
        state,
        restart: &restart,
        out: &mut out,
    };
    let run = thread::scope(|s| script.run(s));
    // Whatever the script found, every pause is released and disarmed before
    // the scope joined its threads; the joins were made inside.
    let _ = ctl.release_all();
    run?;
    Ok(out)
}

/// What the script shares with its steps.
struct Script<'a> {
    /// The fixture.
    fx: &'a Race,
    /// The controller.
    ctl: &'a Ctl<Tag, StdPrimitives>,
    /// The pool.
    pool: &'a Arc<Pool<WbFile, StdPrimitives>>,
    /// Where B pauses.
    place: Place,
    /// The run's state.
    state: State,
    /// B's `Restart` event for `M`.
    restart: &'a TreeEvent,
    /// What the script records.
    out: &'a mut Outcome,
}

impl Script<'_> {
    /// The script itself, on scope `s`: B's pause, A to its end, the state,
    /// the fill, the probes, B to its end; every thread joined.
    fn run<'s, 'e>(&'s mut self, s: &'s std::thread::Scope<'s, 'e>) -> Result<(), String> {
        let Self {
            fx,
            ctl,
            pool,
            place,
            state,
            restart,
            out,
        } = self;
        let (a, m) = (fx.a, fx.m);
        let tree_hook = ctl.tree_hook();
        let new = &fx.new;
        let (a_root, b_root) = (fx.x.root, fx.y.root);
        let b_pool = Arc::clone(pool);
        let b = spawn(s, ctl, Tag::B, move || {
            BTree::at(&b_pool, b_root)
                .with_hook(tree_hook)
                .insert(&new.key, &new.value, 0)
        });
        let mut probes: Vec<std::thread::ScopedJoinHandle<'s, Result<(), StoreError>>> = Vec::new();
        let joined = (|| -> Result<(), String> {
            // B's pause.
            let restart_here = restart.clone();
            next_matching(
                ctl,
                |seen| matches!(seen, Seen::Arrived(B_RESTART, msg) if msg.is_tree(Tag::B, &restart_here)),
                is_stop,
                "B's pause",
            )?;
            if *place == Place::Restart {
                // B holds no latch and no gate: the gate is grantable.
                if pool.gate_try_shared().map_err(said)?.is_none() {
                    return Err(
                        "the gate is not grantable while B is paused at its Restart".to_string()
                    );
                }
            } else {
                ctl.release(B_RESTART)?;
                next_matching(
                    ctl,
                    |seen| matches!(seen, Seen::Arrived(B_GROW, msg) if msg.is_pool(Tag::B, GrowLocking)),
                    is_stop,
                    "B's growth pause",
                )?;
                out.level_at_pause = Some(pool.map_shape().map_err(said)?.root_level);
            }
            // A runs to its end.
            let a_pool = Arc::clone(pool);
            let a_hook = ctl.tree_hook();
            let a_tree = spawn(s, ctl, Tag::A, move || {
                BTree::at(&a_pool, a_root)
                    .with_hook(a_hook)
                    .insert(&new.key, &new.value, 0)
            });
            let a_out = a_tree.join().map_err(|_| "A panicked".to_string())?;
            match a_out {
                Ok(Inserted::New) => {}
                other => return Err(format!("A's insert gave {}", said(other))),
            }
            out.a_log = ctl
                .log()?
                .into_iter()
                .filter(|msg| msg.tag() == Tag::A)
                .filter_map(|msg| msg.tree().cloned())
                .collect();
            if !out
                .a_log
                .iter()
                .any(|e| matches!(e, TreeEvent::Allocated { lpids } if *lpids == vec![a]))
            {
                return Err(format!(
                    "A's log has no Allocated {{ lpids: [{a}] }}: {:?}",
                    out.a_log
                ));
            }
            out.after_a = Some(shape_of(pool, m).map_err(said)?);
            // The run's state.
            evict_out(pool, lpid(a)).map_err(said)?;
            let mut m_pin: Option<Pin<'_, WbFile, StdPrimitives>> = None;
            match state {
                State::Resident => {
                    match frame_state(pool, mapleaf(m)).map_err(said)? {
                        Some((_, Some(true))) => {}
                        other => {
                            return Err(format!(
                                "M is {other:?} where run (1) needs it resident and dirty"
                            ));
                        }
                    }
                    if !mapleaf_ref(pool, m).map_err(said)?.is_null() {
                        return Err("M's ref is set where run (1) needs it null".to_string());
                    }
                    if pool.entry_of(a).map_err(said)?.is_null() {
                        return Err("a's entry is not set in M after the eviction".to_string());
                    }
                    m_pin = Some(
                        pin(pool, mapleaf(m), &nucleus_store::buf::Hold::nothing())
                            .map_err(said)?,
                    );
                }
                State::Written => {
                    evict_out(pool, mapleaf(m)).map_err(said)?;
                    if frame_state(pool, mapleaf(m)).map_err(said)?.is_some() {
                        return Err("a frame holds M where run (2) needs none".to_string());
                    }
                    if mapleaf_ref(pool, m).map_err(said)?.is_null() {
                        return Err("M's ref is null where run (2) needs it set".to_string());
                    }
                }
            }
            // The fill: spares alone (Work 2's "a pin and an insert that
            // fits, each"), each dirtied in a frame of its own; what it
            // reserves it holds until both inserts ended, and asserts 0.
            let mut reservations: Vec<FrameReservation<'_, WbFile, StdPrimitives>> = Vec::new();
            out.fill = fill(pool, &fx.spares, &mut reservations).map_err(said)?;
            // The probe, then B.
            arm_probe(ctl, m)?;
            ctl.pause_each(B_PROBE, |msg| {
                msg.tag() == Tag::B
                    && (msg.is_pool(Tag::B, EvictWrite) || msg.is_pool(Tag::B, LoadPublished))
            })?;
            ctl.release(if *place == Place::Restart {
                B_RESTART
            } else {
                B_GROW
            })?;
            let probes = &mut probes;
            let mut b_ended = false;
            // B's window: from its release to its `RestartPinned`.
            let mut b_window = true;
            let mut others = 0;
            while !b_ended {
                match ctl.next_event()? {
                    Seen::Arrived(B_PROBE, msg) => {
                        if b_window && msg.is_pool(Tag::B, EvictWrite) {
                            out.b_evict_writes += 1;
                        }
                        let probe = spawn_probe(s, ctl, *pool, m);
                        // The probe's answer: its end (free) or its report.
                        let answer = next_matching(
                            ctl,
                            |seen| {
                                matches!(
                                    seen,
                                    Seen::Reported(PROBE_WAITING, _) | Seen::Done(Tag::Probe)
                                )
                            },
                            |seen| {
                                matches!(
                                    seen,
                                    Seen::Arrived(..) | Seen::Done(Tag::B) | Seen::Disconnected
                                )
                            },
                            "the probe's answer",
                        )
                        .unwrap_or_else(|e| {
                            out.problems.push(e);
                            Seen::Disconnected
                        });
                        match answer {
                            Seen::Reported(PROBE_WAITING, _) => {
                                out.probes.push(false);
                                let _ = pool
                                    .fail_stop(StoreError::Internal(PROBE_MARK.to_string()), ());
                            }
                            Seen::Done(Tag::Probe) => out.probes.push(true),
                            _ => out.probes.push(false),
                        }
                        probes.push(probe);
                        ctl.release(B_PROBE)?;
                    }
                    Seen::Reported(B_PINNED, _) => {
                        ctl.disarm(B_PROBE)?;
                        m_pin = None;
                        b_window = false;
                    }
                    Seen::Reported(B_EVENTS, _)
                    | Seen::Reported(A_EVENTS, _)
                    | Seen::Reported(B_EVICTS, _) => {}
                    Seen::Done(Tag::B) => b_ended = true,
                    Seen::Done(Tag::A) | Seen::Done(Tag::Probe) => {}
                    other => {
                        others += 1;
                        if others > EVENT_BOUND {
                            out.problems.push(format!("an unexpected event: {other:?}"));
                            break;
                        }
                    }
                }
            }
            out.b_log = ctl
                .log()?
                .into_iter()
                .filter(|msg| msg.tag() == Tag::B)
                .filter_map(|msg| msg.tree().cloned())
                .collect();
            out.after_b = Some(shape_of(pool, m).map_err(said)?);
            let violations = ctl.violations()?;
            if !violations.is_empty() {
                out.problems.push(format!(
                    "the controller recorded violations: {violations:?}"
                ));
            }
            drop(reservations);
            drop(m_pin);
            Ok(())
        })();
        // Every path out joins B and the probes: a pause left armed would
        // hang the scope.
        let _ = ctl.release_all();
        let b_out = b.join().map_err(|_| "B panicked".to_string())?;
        for probe in probes {
            let _ = probe.join();
        }
        if joined.is_ok() && !matches!(b_out, Ok(Inserted::New)) {
            out.problems
                .push(format!("B's insert gave {}", said(b_out)));
        }
        joined
    }
}

/// S2's image check (card A-4a-E-B, Work 2): both trees' `check()` and `get`
/// of the new entries; every LPID allocated, as both trees' `pages()` and
/// the spares' roots give it; each mapped tree page's cells as the
/// controller reads them through the pool; then everything evicted, one
/// flip, step 2 whole, and the image read back through the file. After the
/// flip the controller loads nothing through the pool (Limit 5).
fn image_check(fx: &Race, out: &mut Outcome) -> Result<(), StoreError> {
    let pool = &fx.pool;
    let x = BTree::at(pool, fx.x.root);
    let y = BTree::at(pool, fx.y.root);
    for (name, tree) in [("X", &x), ("Y", &y)] {
        if let Err(e) = tree.check() {
            out.problems.push(format!("{name}.check(): {e}"));
        }
        match tree.get(&fx.new.key) {
            Ok(Some(v)) if v == fx.new.value => {}
            other => out.problems.push(format!(
                "{name}'s get of its new entry gave {}",
                said(other)
            )),
        }
    }
    let mut expected: BTreeSet<u64> = BTreeSet::new();
    for root in [fx.x.root, fx.y.root] {
        match pages_of(pool, root) {
            Ok(pages) => expected.extend(pages),
            Err(e) => out.problems.push(format!("the pages of {root}: {e:?}")),
        }
    }
    expected.extend(fx.spares.iter().copied());
    let mut before: BTreeMap<u64, btree_wb_support::Cells> = BTreeMap::new();
    for &page in &expected {
        match cells_of(pool, page) {
            Ok(cells) => {
                before.insert(page, cells);
            }
            Err(e) => out
                .problems
                .push(format!("the cells of {page} through the pool: {e:?}")),
        }
    }
    // Nothing is mutated between: every dirty page is written in epoch 1, so
    // that no MapLeaf is dirty at the flip and step 2 adopts no entry.
    evict_everything(pool)?;
    let e = s1_flip(pool)?;
    if e != 2 {
        return Err(invalid(&format!("the flip gave epoch {e}, not 2")));
    }
    let root = s1_checkpoint(pool)?;
    if root.image != 1 {
        return Err(invalid(&format!(
            "step 2 built image {}, not 1",
            root.image
        )));
    }
    let pages = btree_wb_support::s2_tree_pages(&fx.file, root, &geometry(fx.fanout)?)
        .map_err(|e| invalid(&e))?;
    let mapped: BTreeSet<u64> = pages.keys().copied().collect();
    if mapped != expected {
        out.problems.push(format!(
            "the image maps {mapped:?}, where every LPID allocated is {expected:?}"
        ));
    }
    for page in [fx.a, fx.a + 1] {
        if !mapped.contains(&page) {
            out.problems.push(format!("the image does not map {page}"));
        }
    }
    for (page, bytes) in &pages {
        match (before.get(page), cells_in(bytes)) {
            (Some(cells), Ok(read)) if &read == cells => {}
            (Some(cells), Ok(read)) => out.problems.push(format!(
                "the image's page {page} holds {read:?}, where the pool held {cells:?}"
            )),
            (None, Ok(_)) => out.problems.push(format!(
                "the image maps {page}, which no tree's pages() reached"
            )),
            (_, Err(e)) => out
                .problems
                .push(format!("the image's page {page} does not decode: {e:?}")),
        }
    }
    Ok(())
}

/// One race variant: the fixture, the scenario, the image check, and the
/// assertions, after every thread was joined. `Err` for the first that
/// fails, with what was seen.
fn race(fanout: u64, a: u64, place: Place, state: State) -> Result<(), String> {
    let fx = race_fixture(fanout, a).map_err(said)?;
    // The I-MAP-GROW variants' geometry (Work 2), asserted before any thread
    // runs: the MapInner race's `M` is the first MapLeaf of a level-1
    // MapInner that does not exist, under a root of level 2 or more; the
    // level race's is the first MapLeaf beyond the root's cover, so both
    // restarts need the new level.
    let shape_before = fx.pool.map_shape().map_err(said)?;
    match place {
        Place::MapInner => {
            if shape_before.root_level < 2 || fx.m % fanout != 0 {
                return Err(format!(
                    "the map's root is at level {} and M is {} under fanout {fanout}, where the \
                     MapInner race needs a root of level 2 or more and the first MapLeaf of a \
                     level-1 MapInner",
                    shape_before.root_level, fx.m
                ));
            }
        }
        Place::Level => {
            let cover = u64::checked_shl(1, u32::from(shape_before.root_level));
            if fanout != 2 || cover != Some(fx.m) {
                return Err(format!(
                    "the map's root is at level {} under fanout {fanout}, where the level race \
                     needs M {} to be the first MapLeaf beyond its cover",
                    shape_before.root_level, fx.m
                ));
            }
        }
        Place::Restart => {}
    }
    if place != Place::Restart && fx.pool.leaf_parent_id(fx.m).map_err(said)?.is_some() {
        return Err(format!("M {}'s level-1 MapInner exists", fx.m));
    }
    let paths = pin_paths(&fx.pool, &fx.x, &fx.y).map_err(said)?;
    let mut out = scenario(&fx, place, state)?;
    // Both inserts ended: the controller's pins on the paths go before
    // anything is evicted.
    drop(paths);
    image_check(&fx, &mut out).map_err(said)?;
    let mut problems = Vec::new();
    if out.probes.iter().any(|p| !*p) {
        problems.push(format!(
            "a probe found the MapInner's latch held: {:?}",
            out.probes
        ));
    }
    let restart_at = out
        .b_log
        .iter()
        .position(|e| {
            matches!(
                e,
                TreeEvent::Restart {
                    cause: RestartCause::NeedMapLeaf(_),
                    mutated: false
                }
            )
        })
        .ok_or_else(|| format!("B's log has no Restart for NeedMapLeaf: {:?}", out.b_log))?;
    let pinned_at = out
        .b_log
        .iter()
        .position(|e| *e == TreeEvent::RestartPinned)
        .ok_or_else(|| format!("B's log has no RestartPinned: {:?}", out.b_log))?;
    if pinned_at <= restart_at {
        problems.push(format!(
            "B's RestartPinned does not follow its Restart: {:?}",
            out.b_log
        ));
    }
    if place == Place::Restart && out.b_evict_writes == 0 {
        problems.push(format!(
            "B's thread fired no EvictWrite between its Restart and its RestartPinned: {:?}",
            out.b_log
        ));
    }
    if out.fill.0 == 0 || out.fill.1 != 0 {
        problems.push(format!(
            "the fill dirtied {} spares and reserved {} frames of the controller's own, where \
             spares alone fill the pool",
            out.fill.0, out.fill.1
        ));
    }
    if !out
        .b_log
        .iter()
        .any(|e| matches!(e, TreeEvent::Allocated { lpids } if *lpids == vec![fx.a + 1]))
    {
        problems.push(format!(
            "B's log has no Allocated {{ lpids: [{}] }}: {:?}",
            fx.a + 1,
            out.b_log
        ));
    }
    if place != Place::Restart {
        let (shape_a, parent_a) = out.after_a.ok_or("the shape after A")?;
        let (shape_b, parent_b) = out.after_b.ok_or("the shape after B")?;
        let level_at_pause = out.level_at_pause.ok_or("the level at B's pause")?;
        let added = (u32::from(shape_a.root_level), u32::from(level_at_pause));
        match place {
            // A's restart made the one MapInner that was missing, and no
            // level: its index is `M / f`, and the map holds one inner more.
            Place::MapInner => {
                if parent_a != u32::try_from(fx.m / fanout).ok() {
                    problems.push(format!(
                        "M's parent after A is {parent_a:?}, not the MapInner {}",
                        fx.m / fanout
                    ));
                }
                if shape_a.root_level != level_at_pause {
                    problems.push(format!(
                        "the MapInner race added a level before B's pause: the root is at {} \
                         after A and was {} at the pause",
                        shape_a.root_level, level_at_pause
                    ));
                }
                if shape_a.inners != shape_before.inners.saturating_add(1) {
                    problems.push(format!(
                        "A's growth made the wrong number of MapInners: {} before, {} after",
                        shape_before.inners, shape_a.inners
                    ));
                }
            }
            // A's restart added the level: the root is one level higher than
            // the `(R, l)` B read at its pause.
            Place::Level => {
                if added.1.checked_add(1) != Some(added.0) {
                    problems.push(format!(
                        "A added no level: the root is at {} after A and was {} at B's pause",
                        shape_a.root_level, level_at_pause
                    ));
                }
                if shape_a.inners <= shape_before.inners {
                    problems.push(format!(
                        "A's growth made no MapInner: {} before, {} after",
                        shape_before.inners, shape_a.inners
                    ));
                }
            }
            Place::Restart => {}
        }
        if parent_b != parent_a {
            problems.push("M's parent after B is not the one A made".to_string());
        }
        if shape_b.inners != shape_a.inners {
            problems.push(format!(
                "B's growth changed the map's inners: {} after A, {} after B",
                shape_a.inners, shape_b.inners
            ));
        }
        if shape_b.root_level != shape_a.root_level {
            problems.push(format!(
                "B changed the root's level: {} after A, {} after B",
                shape_a.root_level, shape_b.root_level
            ));
        }
    }
    println!(
        "race variant {:?}/{:?}: F {}, fanout {fanout}, a {}, M {}, the root at level {} before, \
         the fill dirtied {} spares and reserved {} frames, {} probes ({:?}), B's EvictWrites in \
         its window {}",
        place,
        state,
        fx.pool.frames(),
        fx.a,
        fx.m,
        shape_before.root_level,
        out.fill.0,
        out.fill.1,
        out.probes.len(),
        out.probes,
        out.b_evict_writes,
    );
    problems.extend(out.problems.iter().cloned());
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("\n"))
    }
}

/// `t_alloc_restart_race_resident` (card A-4a-E-B, Work 2, run (1); §15
/// I-LINK-ATOMIC's race variant; §5.6 "Restart"): B pauses at its `Restart`
/// for the never-made MapLeaf `M` (fanout 4, `M` = 14, `a` = 56); A's A4
/// makes `M` and maps `a`; an eviction writes `a`'s page, setting its entry
/// in `M`, which stays unwritten (its ref null) with its frame in the page
/// table, pinned by the controller; the pool is filled with dirty pages; B's
/// A4 finds `M` through the page table and its retry maps `a + 1`. Every
/// probe free; both inserts `New`; S2's image check.
#[test]
fn t_alloc_restart_race_resident() {
    race(4, 56, Place::Restart, State::Resident).unwrap();
}

/// `t_alloc_restart_race_written` (card A-4a-E-B, Work 2, run (2)): as run
/// (1), with `M` written and dropped after `a`'s page is evicted, so B's A4
/// finds the ref set and loads `M` through it, the MapInner's latch
/// released first. Mutant MAPLEAF-CREATE-UNCONDITIONAL fails it: B makes a
/// second `M`, so `X`'s `get` of its new entry is `Corrupt` and the image
/// does not map `a`.
#[test]
fn t_alloc_restart_race_written() {
    race(4, 56, Place::Restart, State::Written).unwrap();
}

/// `t_alloc_restart_race_mapinner` (card A-4a-E-B, Work 2; §15 I-MAP-GROW,
/// the MapInner race; §4.1 "Growth"): fanout 2, `M` = 22 the first MapLeaf
/// under a level-1 MapInner (index 11) that does not exist, under the level-2
/// MapInner `(2, 5)` that does and a root at level 5, so A's restart makes
/// that one MapInner and `M`; B is released from its `Restart` at once and
/// paused at its fourth `GrowLocking` for `M`, before its latch of the
/// level-2 MapInner, where it holds its gate and its frame and has read
/// nothing of that MapInner; A then runs to its end; run (2)'s state; the
/// fill, by the 38 spares; B finds the MapInner A made and makes no other.
/// Mutant MAPINNER-CREATE-UNCONDITIONAL fails it: `a` is unmapped.
#[test]
fn t_alloc_restart_race_mapinner() {
    race(2, 44, Place::MapInner, State::Written).unwrap();
}

/// `t_alloc_restart_race_level` (card A-4a-E-B, Work 2; §15 I-MAP-GROW, the
/// level race): fanout 2, `M` = 32 the first MapLeaf beyond the root's cover
/// (the root `(R, 5)`), so both restarts need a new level; B is released
/// from its `Restart` at once and paused at its first `GrowLocking` for
/// `M`, where it has read the root as `(R, 5)` and latched nothing; A then
/// runs to its end, adding the level; run (2)'s state; the fill, by the 58
/// spares; B latches `R`, finds the root changed and continues from the new
/// one. Mutant LEVEL-GROW-UNCONDITIONAL fails it: `a` is unmapped.
#[test]
fn t_alloc_restart_race_level() {
    race(2, 64, Place::Level, State::Written).unwrap();
}
