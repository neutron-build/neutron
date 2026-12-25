//! The pool-floor forms (card A-4a-E-B, Work 3; S-STORE §15.1 I-POOL-BOUND,
//! RESTART-KEEPS-EMPTY-MAPLEAF and MAPPIN-KEPT; §5.4 "Below the minimum";
//! R-1-memory §4.3 and §4.4): `t_alloc_restart_pool_floor`, two restarted
//! cascading splits in a pool of exactly the minimum with a pin tracker, and
//! `t_pool_floor_scattered` in full, its fill made by A-4a's own allocations
//! and restarts. OS threads.
//!
//! Every wait is on an event a hook or a thread sends, or on a release gate
//! the controller opens; every bound is a count. Every threaded test records,
//! releases every paused thread, joins, then asserts.
//!
//! `t_alloc_restart_pool_floor` has one bound on a clock besides (card
//! A-4a-F-F1; verdict A-4a-F, F1): its waits are each ended by a deadline,
//! so a thread left paused fails that test instead of hanging the gate. Its
//! controller takes every event through one door ([`next_event`]), and no
//! pause arrival is ever passed over: one it was not waiting for is queued
//! or is an error ([`take_arrival`]). No other test here reads a clock.
//!
//! Mutants: RESTART-KEEPS-EMPTY-MAPLEAF (`t_alloc_restart_pool_floor`),
//! MAPPIN-KEPT (`t_pool_floor_scattered_full`); PASS-OVER-BACK, STRAY-PAUSE,
//! DEADLINE-ZERO and JOIN-HANG (`t_alloc_restart_pool_floor`, card
//! A-4a-F-F1).

mod btree_support;
mod btree_wb_support;
mod buf_support;
mod wb_support;

use std::sync::Arc;
use std::sync::Condvar as StdCondvar;
use std::sync::Mutex as StdMutex;
use std::sync::PoisonError;
use std::thread;
use std::time::{Duration, Instant};

use btree_support::f_min;
use btree_wb_support::{
    Cell, Ctl, Msg, Seen, Tag, Tall, build_inner_over, dirty_pin_holders, evict_everything,
    free_lpid, fresh_page, full_leaf, inner_with_free, invalid, leak_check, new_cell, said,
    small_cell, spawn, store_at_floor,
};
use buf_support::{Event, Pauser, spawn as spawn_paused};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Inserted, RestartCause, TreeEvent};
use nucleus_store::buf::{Hold, HookPoint, PageKey, Pool};
use nucleus_store::sync::StdPrimitives;
use wb_support::drive::{evict_if_resident, s1_flip, s3_touch};
use wb_support::file::WbFile;
use wb_support::{frame_of, pin, wb_pool};

use HookPoint::UnpinWait;

/// The key with no page: what the frame acquisition's hook fires with.
const NO_KEY: PageKey = PageKey::Lpid(0);

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of a MapLeaf.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// Lock a test mutex, recovering from poison.
fn lock<T>(m: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A thread's release gate: it waits here until the controller opens it.
#[derive(Default)]
struct Release {
    open: StdMutex<bool>,
    wake: StdCondvar,
}

impl Release {
    /// Wait until the gate is open.
    fn wait(&self) {
        let mut open = lock(&self.open);
        while !*open {
            open = self.wake.wait(open).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Open the gate.
    fn release(&self) {
        *lock(&self.open) = true;
        self.wake.notify_all();
    }
}

/// What a party holds: its pins (path pages and the reservation's MapLeafs)
/// and its reservations.
type Terms<'p> = (
    Vec<nucleus_store::buf::Pin<'p, WbFile, StdPrimitives>>,
    Vec<nucleus_store::buf::FrameReservation<'p, WbFile, StdPrimitives>>,
);

/// One party's three per-thread terms, as the test makes them through the
/// pool's own calls (card A-3c's `take_terms`, copied: the threads' pins,
/// mutations and frame acquisitions are the pool's own calls in both forms,
/// §15): `H_min + 2` fill pages pinned and touched (the path term), `H_min +
/// 2` reservations (the reservation's pages) and `H_min + 2` MapLeafs of the
/// fill's tail pinned by loads (the reservation's MapLeafs). `base` names
/// the first MapLeaf whose fill page is pinned and `leafs` the MapLeafs to
/// pin. The party holds `3 × (H_min + 2)` frames, pins and reservations
/// only: no latch, no gate.
fn take_terms(
    pool: &Pool<WbFile, StdPrimitives>,
    base: u64,
    leafs: std::ops::Range<u64>,
    h_min: u64,
    marker: u8,
) -> Result<Terms<'_>, StoreError> {
    let per = h_min + 2;
    let mut pins = Vec::new();
    for k in 0..per {
        // The fill page of MapLeaf `base + k` is LPID `2(base + k) + 1`.
        let p = pin(pool, lpid(2 * (base + k) + 1), &Hold::nothing())?;
        s3_touch(
            pool,
            &p,
            marker.wrapping_add(u8::try_from(k).unwrap_or(u8::MAX)),
        )?;
        pins.push(p);
    }
    let mut reservations = Vec::new();
    for _ in 0..per {
        reservations.push(pool.reserve_with(&Hold::nothing())?);
    }
    // The reservation's MapLeafs: the fill's tail, loads.
    for j in leafs {
        pins.push(pin(pool, mapleaf(j), &Hold::nothing())?);
    }
    Ok((pins, reservations))
}

/// `t_pool_floor_scattered_full` (S-STORE §15.1 I-POOL-BOUND, MAPPIN-KEPT;
/// card A-4a-E-B, Work 3; `tests/wb_floor.rs`'s `t_pool_floor_scattered` in
/// full): a pool of exactly the minimum, `n` 3 (A, B, G), `H_min` 5,
/// `R_EPOCH` 5, `R_MAP` 26, `F` 94, fanout 2, 600 slots, epoch 1, filled
/// with dirty pages under MapLeafs of their own, each held only by its
/// page's §4.1 pin; no frame acquisition waits for an unpin. The setup's
/// LPIDs 1..123 are made by 123 `BTree::create`s, whose restarts make
/// MapLeafs 0..61 through A4 (`next_lpid` 124, the map's root level 6), and
/// the fill's mutations are inserts into the trees rooted at `2i + 1` (each
/// a FIT into an empty leaf root) in place of `s3_touch`. The layout
/// assertions are A-3c's, unchanged. Mutant MAPPIN-KEPT fails it:
/// `UnpinWait` fires.
#[test]
fn t_pool_floor_scattered_full() {
    // The numbers (R-1-memory §4.2–§4.4), not asked of the build.
    let (n, n_s, s, h_min) = (3u64, 0u64, 1u64, 5u64);
    let r_epoch = n + n_s + s + 1;
    let r_map = n * (h_min + 2) + r_epoch;
    let f = 3 * n * (h_min + 2) + r_epoch + r_map;
    assert_eq!((r_epoch, r_map, f), (5, 26, 94));
    let h_min = u32::try_from(h_min).unwrap();
    assert_eq!(f_min_check(n, h_min), f);
    let f = u32::try_from(f).unwrap();
    assert_eq!(nucleus_store::buf::H_MIN, h_min);
    let (file, pool) = wb_pool::<StdPrimitives>(f, 2, 600, 1, h_min).unwrap();
    assert_eq!(
        pool.sizing().minimum,
        u64::from(f),
        "a pool of exactly the minimum"
    );
    assert_eq!(pool.frames(), f);

    // Setup: LPIDs 1..123 made by `BTree::create`, whose restarts make
    // MapLeafs 0..61 through A4 (card A-4a-E-B, Work 3: "the fill's LPIDs
    // and MapLeafs from A-4a's allocations and restarts").
    for x in 1..=123u64 {
        let tree = BTree::create(&pool).unwrap();
        assert_eq!(tree.root(), x, "the {x}-th create takes LPID {x}");
    }
    assert_eq!(pool.lpid_stats().unwrap().next_lpid, 124);
    assert_eq!(pool.map_shape().unwrap().root_level, 6);
    // Every page and every MapLeaf evicted: all 89 ordinary frames free,
    // every page and MapLeaf with a home. (Card A-3c-C, Work 10: the pool's
    // other 5 frames are the epoch-copy reserve's, `R_EPOCH` = 5, `Reserved`
    // and never free; `N` = `F − R_EPOCH` = 89.)
    for x in 1..=123u64 {
        evict_if_resident(&pool, lpid(x)).unwrap();
    }
    for i in 0..=61u64 {
        evict_if_resident(&pool, mapleaf(i)).unwrap();
    }
    assert_eq!(pool.stats().unwrap().free, 89);
    assert_eq!(pool.stats().unwrap().reserved, 5);
    assert_eq!(
        pool.wb_writes().unwrap(),
        123 + 62,
        "every page and MapLeaf written"
    );

    // The fill: for i in 0..=43, an insert into the tree rooted at `2i + 1`,
    // a FIT into an empty leaf root, whose restarts load page `2i + 1` and
    // MapLeaf `i` and whose mutation dirties the page (its §4.1 pin on
    // MapLeaf `i`). Card A-3c-C, Work 10: 44 pairs, which fill the 89
    // ordinary frames and leave one free (`O` = 89 − 42 − 14 = 33
    // obtainable).
    for i in 0..=43u64 {
        let cell = small_cell(&[0x02, u8::try_from(i + 1).unwrap()], 1, 5, &[0x5A; 8]).unwrap();
        let out = BTree::at(&pool, 2 * i + 1).insert(&cell.key, &cell.value, 0);
        assert!(
            matches!(out, Ok(Inserted::New)),
            "the fill's insert into {i}: {:?}",
            out.map_err(said)
        );
    }
    // The layout, before the threads start: 44 dirty unpinned pages and
    // their 44 MapLeafs, each MapLeaf held only by its page's §4.1 pin, on
    // the 89 ordinary frames, one of them free; the 5 reserve frames are
    // `Reserved`; MapLeafs 45..61 are not resident. A-3c's assertions,
    // unchanged.
    let st = pool.stats().unwrap();
    assert_eq!((st.resident, st.free, st.reserved), (88, 1, 5));
    for i in 0..=43u64 {
        let fm = frame_of(&pool, mapleaf(i)).unwrap();
        assert_eq!(
            pool.map_pin_info(fm).unwrap(),
            nucleus_store::buf::MapPinInfo {
                dirty_pins: 1,
                holds_dirty_pin: false
            },
            "MapLeaf {i} is held only by its page's §4.1 pin"
        );
        let fp = frame_of(&pool, lpid(2 * i + 1)).unwrap();
        assert_eq!(
            pool.map_pin_info(fp).unwrap(),
            nucleus_store::buf::MapPinInfo {
                dirty_pins: 0,
                holds_dirty_pin: true
            }
        );
    }
    for i in 45..=61u64 {
        assert_eq!(pool.frame_of(mapleaf(i)).unwrap(), None);
    }

    let pz = Pauser::new();
    pool.set_hook(Some(pz.hook()));
    // The pool's wait hook: a frame acquisition about to wait for an unpin.
    pz.report(UnpinWait, NO_KEY);
    let a_release = Release::default();
    let b_release = Release::default();
    let g_release = Release::default();
    let per = 7usize;
    let a_work = || -> Result<(), StoreError> {
        let (pins, reservations) = take_terms(&pool, 1, 48..55, u64::from(h_min), 0xA0)?;
        assert_eq!(pins.len() + reservations.len(), 3 * per);
        pz.done("A ready");
        a_release.wait();
        drop(pins);
        drop(reservations);
        Ok(())
    };
    let b_work = || -> Result<(), StoreError> {
        let (pins, reservations) = take_terms(&pool, 15, 55..62, u64::from(h_min), 0xB0)?;
        assert_eq!(pins.len() + reservations.len(), 3 * per);
        pz.done("B ready");
        b_release.wait();
        drop(pins);
        drop(reservations);
        Ok(())
    };
    let g_work = || -> Result<(), StoreError> {
        // Holding the gate shared, so that a frame acquisition it cannot
        // complete waits for an unpin rather than restarts, as a gated
        // operation's past its first mutation does.
        let g = pool.gate_shared()?;
        let mut reservations = Vec::new();
        for _ in 0..3 * per {
            reservations.push(pool.reserve_with(&Hold::mutated(&g))?);
        }
        pz.done("G");
        g_release.wait();
        drop(reservations);
        drop(g);
        Ok(())
    };
    let (fired, events, r_a, r_b, r_g) = thread::scope(|s| {
        let mut events = Vec::new();
        let a = spawn_paused(s, &pz, "A", a_work);
        // "A ready", or a wait for an unpin.
        events.push(pz.next_event());
        let mut b = None;
        let mut g = None;
        if events.last() == Some(&Event::Done("A ready")) {
            b = Some(spawn_paused(s, &pz, "B", b_work));
            events.push(pz.next_event());
            if events.last() == Some(&Event::Done("B ready")) {
                g = Some(spawn_paused(s, &pz, "G", g_work));
                // `Done("G")`, or a wait for an unpin, from any thread.
                let mut others = 0;
                loop {
                    let ev = pz.next_event();
                    let stop = ev == Event::Done("G") || matches!(ev, Event::Seen(UnpinWait, _, _));
                    events.push(ev);
                    if stop {
                        break;
                    }
                    others += 1;
                    assert!(others < 64, "an unexpected event: {ev:?}");
                }
            }
        }
        let fired = events
            .iter()
            .any(|e| matches!(e, Event::Seen(UnpinWait, _, _)));
        // On `Seen`, record it and release A and B (their drops let G's wait
        // end); release all.
        a_release.release();
        b_release.release();
        g_release.release();
        pz.release_all();
        let r_a = a.join();
        let r_b = b.map(|h| h.join());
        let r_g = g.map(|h| h.join());
        (fired, events, r_a, r_b, r_g)
    });
    assert!(!fired, "AcquireWaiting fired: {events:?}");
    r_a.unwrap().unwrap();
    r_b.unwrap().unwrap().unwrap();
    r_g.unwrap().unwrap().unwrap();
    assert_eq!(pool.stats().unwrap().frames, f);
    let _ = file;
}

// ------------------------------------------------- t_alloc_restart_pool_floor

/// `h`, the fixture's height: each tree has `h` levels before its insert, and
/// each insert's split cascades to the root and allocates `h + 1` LPIDs.
const H: u64 = 3;

/// The pool-floor variant's fanout (the implementer's, reported).
const FANOUT: u64 = 2;

/// How many free LPIDs the layout lays out, each under an evicted MapLeaf of
/// its own: the hooked rounds take at least one each (`2 × (h + 2)`), each
/// insert's allocation takes `h + 1`, and the rest are slack, so that no
/// insert ever needs an LPID past `next_lpid` (ESCALATE 1: on this Base an
/// allocation whose fresh LPIDs straddle two MapLeafs never ends). Twice
/// `FILLERS` (11): the filler above each spare is one tree's filler leaf
/// below its parent.
const SPARES: u64 = 22;

/// How many full leaves `Z` has: enough for every hooked round's splits in
/// the worst case (every free LPID, and both fresh MapLeafs), with slack.
const Z_LEAVES: u64 = 26;

/// How many splits one round may make before it is an error: a count.
const ROUND_BOUND: usize = 64;

/// How many events a wait may pass before it is an error: a count.
const EVENT_BOUND: usize = 4096;

/// The note the watchdog sends the controller once [`WAIT_DEADLINE`] passed
/// (card A-4a-F-F1).
const DEADLINE: &str = "the test's deadline";

/// How long all of `t_alloc_restart_pool_floor`'s waits together may last,
/// on the clock: the test takes a tenth of a second, so a wait still open
/// this long is a thread nothing will release or an event nothing will send.
/// Its count bounds stay (the restart budget, [`EVENT_BOUND`],
/// [`ROUND_BOUND`]): this ends the waits no count sees, where nothing at all
/// happens (card A-4a-F-F1; verdict A-4a-F, F1: 1 hang in 9 gate runs).
const WAIT_DEADLINE: Duration = Duration::from_secs(60);

/// How long after [`WAIT_DEADLINE`] the script's threads have to end, once
/// every pause is released, Z's rounds are closed and the gate is opened: a
/// thread still running then is blocked in the store, and only ending the
/// test binary ends the wait on it.
const JOIN_GRACE: Duration = Duration::from_secs(30);

/// The restart budget of both inserts together: a count.
const RESTART_BUDGET: usize = 96;

/// How many rounds one insert's allocation is hooked (card A-4a-F's re-cut
/// for S-STORE 7.28): one, the round of the restart that pinned every MapLeaf
/// the allocation needs, since "its one restart pins them all" (§5.6). The
/// Base hooked each of an insert's first `h + 2` restarts, each of which
/// pinned one MapLeaf and cost Z one split. A round now empties the `h + 1`
/// MapLeafs the restart pinned, at `h + 1` of Z's splits, so a round for
/// each of five restarts of each insert held, by §4.1's pins, more MapLeafs
/// than `R_MAP` covers (32 past 30, measured before the re-cut).
const ALLOCATION_ROUNDS: usize = 1;

/// The body of every cell `Z` inserts.
const Z_BODY: &[u8] = &[0x5A; 8];

/// The tracker's mark (card A-4a-E-B, Work 3; §9.2's S3).
const PIN_MARK: &str = "A-4a-E-B: a thread past §5.4's per-thread pin term";

const FIRST_PINNED: [&str; 2] = ["I1 first pinned", "I2 first pinned"];
const BEFORE_ALLOC: [&str; 2] = ["I1 before alloc", "I2 before alloc"];
const EVENTS: [&str; 2] = ["I1 events", "I2 events"];
const BLOCKED: [&str; 2] = ["I1 blocked", "I2 blocked"];
const Z_EVENTS: &str = "Z events";
const S1_WAITING: &str = "S1 waiting";
const FLIP_HAS_GATE: &str = "flip has the gate";
const FLIP_DONE: &str = "flip done";
const Z_ROUND_DONE: &str = "Z round done";

/// The inserts' tags.
const INSERTS: [Tag; 2] = [Tag::I1, Tag::I2];

/// What the fixture leaves its test.
struct Floor {
    /// The pool, shared with the threads.
    pool: Arc<Pool<WbFile, StdPrimitives>>,
    /// `X`, I1's tree.
    x: Tall,
    /// `Y`, I2's tree.
    y: Tall,
    /// `Z`, the third tree: its root and its full leaves, left to right.
    z_root: u64,
    z_leaves: Vec<u64>,
    /// The spares, now free LPIDs.
    spares: Vec<u64>,
    /// The cell each insert adds to its tree.
    new: Cell,
    /// `F`.
    f: u32,
}

impl Floor {
    /// Every page of the three trees that an insert descends through or
    /// dirties, its fillers aside.
    fn path_pages(&self) -> Vec<u64> {
        let mut out = Vec::with_capacity(32);
        for tree in [&self.x, &self.y] {
            out.extend([tree.root, tree.target]);
            out.extend(tree.parent);
        }
        out.extend(self.z_leaves.iter().copied());
        out.push(self.z_root);
        out
    }
}

/// How many filler children each of `X`'s and `Y`'s inner pages has:
/// eleven, each with a separator of `K_MAX` bytes (§3.2: "an inner page
/// holds eleven at every allowed size"), which leaves the page
/// [`NO_ROOM`] bytes free, less than one more cell of the separators this
/// fixture's splits move up.
const FILLERS: u64 = 11;

/// What an inner page of `FILLERS` maximum cells leaves free: no room for
/// the cell a split moves up here, whose separator is at least `K_MAX − 2`
/// bytes.
const NO_ROOM: usize = 4052 - 11 * (14 + 334);

/// The fixture (card A-4a-E-B, Work 3; §5.4's pool-floor text; S1, S5): the
/// store at `F_min(4, h + 1)` for I1, I2, Z and S1's flip thread at the
/// height floor `h + 1` (the trees reach `h + 1` levels when their roots
/// split, and §5.4 admits no root split past `H`); `X` and `Y` of height 3
/// whose full target leaves sit under full parents under full roots, so
/// each insert cascades to the root and allocates `h + 1` LPIDs; `Z` with
/// `Z_LEAVES` full leaves under a root with room; and `SPARES` spare trees
/// freed, each the lowest free LPID under an evicted MapLeaf of its own
/// with one of `X`'s or `Y`'s filler leaves above it, no MapLeaf of a path
/// page among them (asserted). Every LPID below `next_lpid` is allocated.
/// Then every dirty page is evicted and one S1 flip is made; nothing is
/// mutated until the variant's own flip.
fn pool_floor_fixture() -> Result<Floor, StoreError> {
    let h_min = u32::try_from(H + 1).map_err(|_| invalid("h past u32"))?;
    let f = f_min(4, h_min);
    let (_file, pool) = store_at_floor::<StdPrimitives>(f, FANOUT, 4, h_min)?;
    let pool = Arc::new(pool);
    let sizing = pool.sizing();
    if sizing.minimum != u64::from(f) || pool.height_bound() != h_min || sizing.threads != 4 {
        return Err(invalid(&format!(
            "the pool's sizing is {sizing:?}, where the fixture needs minimum {f}, H {h_min} and 4 \
             threads"
        )));
    }
    // LPIDs 1..=15: the two targets, then Z's first 13 leaves.
    let xt = full_leaf(&pool, &[0x01], 30)?;
    let yt = full_leaf(&pool, &[0x01], 30)?;
    let mut z_leaves = Vec::with_capacity(13);
    for i in 0..13u64 {
        z_leaves.push(full_leaf(&pool, &[0x01, byte(i + 1)?], 30)?);
    }
    // LPIDs 16 on: a spare under each MapLeaf, a filler above it, so that
    // the spare is that MapLeaf's lowest free LPID. The fillers alternate
    // between `X` and `Y`: `SPARES / 2` each.
    let mut spares = Vec::with_capacity(SPARES as usize);
    let mut fillers = [Vec::new(), Vec::new()];
    for i in 0..SPARES {
        let spare = fresh_page(&pool)?;
        if spare != 16 + 2 * i {
            return Err(invalid(&format!("spare {i} got LPID {spare}")));
        }
        spares.push(spare);
        let filler = fresh_page(&pool)?;
        let at = usize::try_from(i % 2).map_err(|_| invalid("a spare's index"))?;
        fillers[at].push(filler);
    }
    // `X` and `Y`: each parent over `FILLERS` filler leaves and its target,
    // each root over `FILLERS` filler inner pages (each over two empty
    // leaves, so that every leaf sits at depth 3) and its parent; neither
    // page with room for the cell a split moves up to it. The filler leaves
    // under the parents are the spare region's.
    let mut trees = [None, None];
    for (at, target) in [(0usize, xt), (1usize, yt)] {
        let own = &mut fillers[at];
        let (below, _) = own.split_at(FILLERS as usize);
        let parent = inner_with_free(&pool, below, target, NO_ROOM, &[0x00, 0xFF])?;
        let mut above = Vec::with_capacity(FILLERS as usize);
        let mut leaves = Vec::with_capacity(3 * FILLERS as usize);
        for j in 0..FILLERS {
            let (a, b) = (fresh_page(&pool)?, fresh_page(&pool)?);
            // The root's separator to this filler's right is `[0x00, j + 1]`
            // then zeros; the filler's own lies between its root separators.
            above.push(build_inner_over(
                &pool,
                &[(a, vec![0x00, byte(j + 1)?])],
                b,
            )?);
            leaves.extend([a, b]);
        }
        let root = inner_with_free(&pool, &above, parent, NO_ROOM, &[0x00])?;
        let mut all = below.to_vec();
        all.extend(above);
        all.extend(leaves);
        trees[at] = Some(Tall {
            root,
            target,
            fillers: all,
            parent: Some(parent),
        });
    }
    let (Some(x), Some(y)) = (trees[0].take(), trees[1].take()) else {
        return Err(invalid("the trees were not built"));
    };
    // Z's other leaves, and its root over all of them, each separator the
    // two bytes that name the leaf to its right.
    for i in 13..Z_LEAVES {
        z_leaves.push(full_leaf(&pool, &[0x01, byte(i + 1)?], 30)?);
    }
    let mut separators: Vec<(u64, Vec<u8>)> = Vec::with_capacity(z_leaves.len().saturating_sub(1));
    for pair in z_leaves.windows(2) {
        let right = z_leaves
            .iter()
            .position(|&l| l == pair[1])
            .ok_or_else(|| invalid("Z's leaves"))?;
        separators.push((
            pair[0],
            vec![
                0x01,
                byte(u64::try_from(right).map_err(|_| invalid("a leaf index"))? + 1)?,
            ],
        ));
    }
    let z_root = build_inner_over(
        &pool,
        &separators,
        *z_leaves.last().ok_or_else(|| invalid("Z has no leaf"))?,
    )?;
    let fx = Floor {
        pool,
        x,
        y,
        z_root,
        z_leaves,
        spares,
        new: new_cell(5, 7)?,
        f,
    };
    // The layout, asserted: every LPID below next_lpid allocated, the
    // spares where the fixture put them, the MapLeafs of no path page among
    // theirs.
    let pool = &fx.pool;
    let next = pool.lpid_stats()?.next_lpid;
    let highest = fx
        .path_pages()
        .into_iter()
        .chain(fx.x.fillers.iter().copied())
        .chain(fx.y.fillers.iter().copied())
        .max()
        .unwrap_or(0);
    if next != highest + 1 || pool.lpid_stats()?.free != 0 {
        return Err(invalid(&format!(
            "next_lpid is {next} with {} free, where every LPID up to {highest} is allocated",
            pool.lpid_stats()?.free
        )));
    }
    let want: Vec<u64> = (0..SPARES).map(|i| 16 + 2 * i).collect();
    if fx.spares != want {
        return Err(invalid(&format!(
            "the spares are {:?}, not {want:?}",
            fx.spares
        )));
    }
    for &spare in &fx.spares {
        if spare % FANOUT != 0 {
            return Err(invalid(&format!(
                "spare {spare} is not its MapLeaf's lowest LPID"
            )));
        }
        let m = spare / FANOUT;
        if fx.path_pages().iter().any(|p| p / FANOUT == m) {
            return Err(invalid(&format!(
                "a path page lies under MapLeaf {m}, a spare's"
            )));
        }
    }
    // The spares are freed: S3's free, as A-4b's will make them.
    for &spare in &fx.spares {
        free_lpid(pool, spare, FANOUT)?;
    }
    let next = pool.lpid_stats()?.next_lpid;
    let mut free = Vec::new();
    for lpid in 1..next {
        if pool.lpid_is_free(lpid)? {
            free.push(lpid);
        }
    }
    if free != fx.spares {
        return Err(invalid(&format!(
            "the free LPIDs are {free:?}, where the layout made {:?}",
            fx.spares
        )));
    }
    // Every dirty page evicted, one S1 flip, and nothing mutated after it.
    evict_everything(pool)?;
    if pool.stats()?.resident != 0 {
        return Err(invalid("a page stayed resident"));
    }
    let e = s1_flip(pool)?;
    if e != 2 {
        return Err(invalid(&format!("the first flip gave epoch {e}, not 2")));
    }
    Ok(fx)
}

/// `u` as a byte, for a leaf's prefix.
fn byte(u: u64) -> Result<u8, StoreError> {
    u8::try_from(u).map_err(|_| invalid("a prefix byte past u8"))
}

/// Whether a free LPID lies under MapLeaf `m` (§5.6: "under a pinned new
/// MapLeaf, the LPIDs from `next_lpid` on count as free").
fn free_under(pool: &Pool<WbFile, StdPrimitives>, m: u64) -> Result<bool, StoreError> {
    let next = pool.lpid_stats()?.next_lpid;
    let base = m * FANOUT;
    let end = base + FANOUT;
    if base <= next && next < end {
        return Ok(true);
    }
    for x in base.max(1)..end.min(next) {
        if pool.lpid_is_free(x)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The rounds the controller asks of Z (Work 3: "the hook's thread takes
/// every free LPID under the MapLeafs that restart pinned, by inserts into
/// full leaves of `Z`, one split at a time"), re-cut by card A-4a-F for
/// S-STORE 7.28: a round is keyed on one insert's allocation, and all the
/// MapLeafs its one restart pins form that one round (§5.6 "Restart": "The
/// restart pins every MapLeaf under which its retry will take an LPID and
/// whose pin it does not hold"). A queue of rounds, each a list of MapLeafs,
/// closed when both inserts ended.
struct Rounds {
    /// The rounds asked and not yet served, each its MapLeafs; `None` once
    /// closed.
    asked: StdMutex<Option<Vec<Vec<u64>>>>,
    wake: StdCondvar,
}

impl Rounds {
    /// A queue with nothing asked and not closed.
    fn new() -> Rounds {
        Rounds {
            asked: StdMutex::new(Some(Vec::new())),
            wake: StdCondvar::new(),
        }
    }

    /// Ask a round for the MapLeafs `ms`, all of one restart's.
    fn ask(&self, ms: Vec<u64>) {
        if let Some(asked) = lock(&self.asked).as_mut() {
            asked.push(ms);
        }
        self.wake.notify_all();
    }

    /// Take the next round's MapLeafs; `None` when closed and nothing is left.
    fn take(&self) -> Option<Vec<u64>> {
        let mut asked = lock(&self.asked);
        loop {
            match asked.as_mut() {
                Some(list) if !list.is_empty() => return list.pop(),
                Some(_) => {}
                None => return None,
            }
            asked = self
                .wake
                .wait(asked)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Close the queue: no more rounds.
    fn close(&self) {
        *lock(&self.asked) = None;
        self.wake.notify_all();
    }
}

/// `Z`, the hook's thread: serve rounds until closed. A round takes every
/// free LPID under each of its MapLeafs, by inserts into `Z`'s full leaves,
/// one split at a time, and ends with the note [`Z_ROUND_DONE`].
fn z_worker(
    pool: &Pool<WbFile, StdPrimitives>,
    z_root: u64,
    z_leaves: &[u64],
    rounds: &Rounds,
    ctl: &Ctl<Tag, StdPrimitives>,
) -> Result<(), String> {
    let tree = BTree::at(pool, z_root).with_hook(ctl.tree_hook());
    let mut next_leaf = 0usize;
    while let Some(mapleafs) = rounds.take() {
        let mut splits = 0usize;
        for m in mapleafs {
            while free_under(pool, m).map_err(said)? {
                if splits >= ROUND_BOUND {
                    return Err(format!(
                        "the round made {ROUND_BOUND} splits at MapLeaf {m}"
                    ));
                }
                let at = next_leaf;
                next_leaf += 1;
                let leaf = z_leaves
                    .get(at)
                    .ok_or_else(|| "Z ran out of full leaves".to_string())?;
                let prefix = [
                    0x01,
                    byte(u64::try_from(at).map_err(|_| said("a leaf index"))? + 1).map_err(said)?,
                ];
                let cell = small_cell(&prefix, 5, 7, Z_BODY).map_err(said)?;
                let before = pool.lpid_stats().map_err(said)?.free;
                match tree.insert(&cell.key, &cell.value, 0) {
                    Ok(Inserted::New) => {}
                    other => return Err(format!("Z's split of leaf {leaf} gave {}", said(other))),
                }
                splits += 1;
                if pool.lpid_stats().map_err(said)?.free >= before {
                    return Err(format!(
                        "Z's split of leaf {leaf} took no LPID: {} free before, {} after",
                        before,
                        pool.lpid_stats().map_err(said)?.free
                    ));
                }
            }
        }
        ctl.note(Z_ROUND_DONE)?;
    }
    Ok(())
}

/// What the scenario records, asserted after the joins.
#[derive(Debug, Default)]
struct Report {
    /// Each insert's restart causes, in order.
    restarts: [Vec<RestartCause>; 2],
    /// Each insert's hooked rounds.
    rounds: [usize; 2],
    /// Each round's MapLeafs and splits.
    round_log: Vec<(Tag, Vec<u64>, usize)>,
    /// The most MapLeafs §4.1's pins held at a round's end.
    most_dirty_pins: usize,
    /// `R_MAP`.
    r_map: u64,
    /// The root's level S1's flip recorded.
    flip_level: u8,
    /// What did not hold.
    problems: Vec<String>,
}

/// One look of an allocation at the free set: the places in the log of the
/// `FreesetLocking` before it and the `FreesetUnlocked` after it. Both are
/// logged outside the lock, so the look lies between them, and one look may
/// have come before another iff its `locking` lies before the other's
/// `unlocked`. [`TreeEvent::Allocated`] and [`TreeEvent::Restart`] are logged
/// later still, so their order says nothing (card A-4a-F-F3).
#[derive(Debug, Clone, Copy)]
struct Look {
    locking: usize,
    unlocked: usize,
}

/// A look that took LPIDs.
struct Taking {
    look: Look,
    /// The MapLeafs the LPIDs lie under.
    under: std::collections::BTreeSet<u64>,
}

/// What [`charge_restarts`] found for one insert.
struct Account {
    /// The distinct cold pages and cold MapLeafs it restarted for.
    keys: usize,
    /// The takings of the other threads.
    takings: usize,
    /// The restarts with no cause.
    uncharged: Vec<RestartCause>,
}

/// For each thread's allocation events in `log`, the look the attempt made:
/// `Some` at the place of an `Allocated`, or of a `Restart` that follows a
/// `BeforeAlloc` whose attempt looked.
fn looks(log: &[Msg<Tag>]) -> Vec<Option<Look>> {
    // Each thread's attempt since its `BeforeAlloc`: the two places.
    let mut open: std::collections::HashMap<Tag, (Option<usize>, Option<usize>)> =
        Default::default();
    let mut out = vec![None; log.len()];
    for (at, msg) in log.iter().enumerate() {
        match msg {
            Msg::Tree {
                tag,
                event: TreeEvent::BeforeAlloc { .. },
            } => {
                open.insert(*tag, (None, None));
            }
            Msg::Tree {
                tag,
                event: TreeEvent::Allocated { .. } | TreeEvent::Restart { .. },
            } => {
                if let Some((Some(locking), Some(unlocked))) = open.remove(tag) {
                    out[at] = Some(Look { locking, unlocked });
                }
            }
            Msg::Pool { tag, point, .. } => {
                if let Some(places) = open.get_mut(tag) {
                    match point {
                        HookPoint::FreesetLocking => places.0 = places.0.or(Some(at)),
                        HookPoint::FreesetUnlocked => places.1 = places.1.or(Some(at)),
                        _ => {}
                    }
                }
            }
            Msg::Tree { .. } => {}
        }
    }
    out
}

/// Charge each restart of the insert `mine` to its cause (S-STORE §5.6
/// "Restart"; card A-4a-F-F3):
/// - a `ColdPage` or a `ColdMapLeaf` to its key, which it restarts for once;
/// - its allocation's first `NeedMapLeaf` to the allocation, whose one restart
///   pins every MapLeaf it needs;
/// - every further restart of the allocation "to LPIDs another operation took":
///   to one taking of another thread that may have come after this insert's look
///   before and did not come after its look now, and for `EmptiedMapLeaf(M)`
///   took an LPID under `M`. A taking is one hold of the free-set lock: the next
///   look sees all of it, and its restart drops every pin it emptied, so it is
///   charged once. Each of `Z`'s inserts is an operation of its own, so a round
///   can cost an insert that runs beside it as many restarts as it has splits.
///
/// No LPID is freed while the inserts run. A `NoFrame`, or a restart of an
/// attempt that did not look, has no cause here. So the restarts are at most the
/// keys, one, and the takings of the others.
fn charge_restarts(log: &[Msg<Tag>], mine: Tag, fanout: u64) -> Account {
    let looks = looks(log);
    let takings: Vec<Taking> = log
        .iter()
        .zip(&looks)
        .filter(|(msg, _)| msg.tag() != mine)
        .filter_map(|(msg, look)| match msg.tree() {
            Some(TreeEvent::Allocated { lpids }) => Some(Taking {
                look: (*look)?,
                under: lpids.iter().map(|x| x / fanout).collect(),
            }),
            _ => None,
        })
        .collect();
    let mut keys = std::collections::HashSet::new();
    let mut spent = vec![false; takings.len()];
    let mut before: Option<Look> = None;
    let mut uncharged = Vec::new();
    for (msg, look) in log.iter().zip(&looks) {
        let Some(TreeEvent::Restart { cause, .. }) = msg.tree() else {
            continue;
        };
        if msg.tag() != mine {
            continue;
        }
        let charged = match cause {
            RestartCause::ColdPage(key) => keys.insert(*key),
            RestartCause::ColdMapLeaf(m) => keys.insert(mapleaf(*m)),
            RestartCause::NoFrame => false,
            RestartCause::NeedMapLeaf(_) | RestartCause::EmptiedMapLeaf(_) => {
                match (look, before) {
                    (None, _) => false,
                    (Some(_), None) => matches!(cause, RestartCause::NeedMapLeaf(_)),
                    (Some(now), Some(then)) => {
                        let cause = takings.iter().zip(&mut spent).find(|(t, spent)| {
                            !**spent
                                && t.look.locking < now.unlocked
                                && then.locking < t.look.unlocked
                                && match cause {
                                    RestartCause::EmptiedMapLeaf(m) => t.under.contains(m),
                                    _ => true,
                                }
                        });
                        match cause {
                            Some((_, spent)) => {
                                *spent = true;
                                true
                            }
                            None => false,
                        }
                    }
                }
            }
        };
        if !charged {
            uncharged.push(*cause);
        }
        before = look.or(before);
    }
    Account {
        keys: keys.len(),
        takings: takings.len(),
        uncharged,
    }
}

/// The next event of `t_alloc_restart_pool_floor`'s controller: the one door
/// every wait of its script takes its events through (card A-4a-F-F1). The
/// watchdog's [`DEADLINE`] note is an error that names the wait `what`, so
/// no wait outlives [`WAIT_DEADLINE`]; every other event is the controller's.
fn next_event(ctl: &Ctl<Tag, StdPrimitives>, what: &str) -> Result<Seen<Tag>, String> {
    let seen = ctl.next_event()?;
    if seen == Seen::Note(DEADLINE) {
        return Err(format!(
            "{what}: the test's deadline of {} s passed while the controller waited, so a thread \
             is paused or blocked that nothing will release, or an event was never sent (card \
             A-4a-F-F1)",
            WAIT_DEADLINE.as_secs()
        ));
    }
    Ok(seen)
}

/// What a wait of `t_alloc_restart_pool_floor`'s script does with an event
/// it was not waiting for (card A-4a-F-F1; verdict A-4a-F, F1: the Base's
/// waits before the rounds passed over an insert's `BeforeAlloc` arrival,
/// and nothing then released that insert). Nothing is dropped. An insert's
/// `BeforeAlloc` arrival, in whichever wait it comes and before or inside
/// the rounds, goes to `waiting`, where the rounds take it; any other pause
/// reached is an error, since the script releases no such pause.
fn take_arrival(seen: Seen<Tag>, waiting: &mut Vec<usize>) -> Result<(), String> {
    match seen {
        Seen::Arrived(tag, _) if BEFORE_ALLOC.contains(&tag) => {
            let i = usize::from(tag == BEFORE_ALLOC[1]);
            if waiting.contains(&i) {
                return Err(format!("{:?} arrived twice at its BeforeAlloc", INSERTS[i]));
            }
            waiting.push(i);
            Ok(())
        }
        other @ Seen::Arrived(..) => Err(format!(
            "a pause the script does not release was reached: {other:?}"
        )),
        _ => Ok(()),
    }
}

/// What each wait of the script does with an event it was not waiting for:
/// [`take_arrival`] over the script's `waiting`.
type Others<'a> = &'a mut dyn FnMut(Seen<Tag>) -> Result<(), String>;

/// The next event for which `want` answers true, passing every other to
/// `others`; `Err` when `stop` answers true first, at the deadline, or after
/// [`EVENT_BOUND`] passed events.
fn next_matching(
    ctl: &Ctl<Tag, StdPrimitives>,
    want: impl Fn(&Seen<Tag>) -> bool,
    stop: impl Fn(&Seen<Tag>) -> bool,
    others: Others<'_>,
    what: &str,
) -> Result<Seen<Tag>, String> {
    let mut passed = 0;
    loop {
        let seen = next_event(ctl, what)?;
        if want(&seen) {
            return Ok(seen);
        }
        if stop(&seen) {
            return Err(format!("{what}: got {seen:?}"));
        }
        others(seen)?;
        passed += 1;
        if passed > EVENT_BOUND {
            return Err(format!("{what}: {EVENT_BOUND} events passed without it"));
        }
    }
}

/// What [`wait_both`] looks for in an event.
type Want<'a> = &'a dyn Fn(&Seen<Tag>) -> bool;

/// The next events until both `want`s have each answered true once, passing
/// every other to `others`; `Err` when `stop` answers true first, at the
/// deadline, or after [`EVENT_BOUND`] passed events.
fn wait_both(
    ctl: &Ctl<Tag, StdPrimitives>,
    wants: [Want<'_>; 2],
    stop: impl Fn(&Seen<Tag>) -> bool,
    others: Others<'_>,
    what: &str,
) -> Result<(), String> {
    let mut got = [false; 2];
    let mut passed = 0;
    while !(got[0] && got[1]) {
        let seen = next_event(ctl, what)?;
        let mut wanted = false;
        for i in 0..2 {
            if wants[i](&seen) {
                got[i] = true;
                wanted = true;
            }
        }
        if got[0] && got[1] {
            return Ok(());
        }
        if stop(&seen) {
            return Err(format!("{what}: got {seen:?}"));
        }
        // An event a want took is not one the wait passed over.
        if !wanted {
            others(seen)?;
        }
        passed += 1;
        if passed > EVENT_BOUND {
            return Err(format!("{what}: {EVENT_BOUND} events passed without both"));
        }
    }
    Ok(())
}

/// Whether an event ends the script early: a pause reached, a thread's end,
/// or the queue's.
fn is_stop(seen: &Seen<Tag>) -> bool {
    matches!(seen, Seen::Arrived(..) | Seen::Done(_) | Seen::Disconnected)
}

/// The deadline of `t_alloc_restart_pool_floor` (card A-4a-F-F1): what ends
/// its waits when no event does. One thread runs [`Deadline::watch`] beside
/// the script; the script marks the deadline finished when its last thread
/// is joined.
#[derive(Default)]
struct Deadline {
    /// Whether the script ended.
    done: StdMutex<bool>,
    wake: StdCondvar,
}

impl Deadline {
    /// The script ended: every pause released, every thread joined.
    fn finish(&self) {
        *lock(&self.done) = true;
        self.wake.notify_all();
    }

    /// Wait for the script's end until [`WAIT_DEADLINE`] passes; then send
    /// the controller [`DEADLINE`], which ends whatever wait it is in, and
    /// the script then releases, closes and opens everything on its way out.
    /// A script that has not ended [`JOIN_GRACE`] later is blocked where no
    /// note reaches it, in the store or on a thread the store does not end:
    /// say so and abort the test binary, so `cargo test` fails instead of
    /// hanging (gate.sh has no limit of its own). Nothing here panics.
    fn watch(&self, ctl: &Ctl<Tag, StdPrimitives>) {
        let start = Instant::now();
        if self.until(start, WAIT_DEADLINE) {
            return;
        }
        let _ = ctl.note(DEADLINE);
        if self.until(start, WAIT_DEADLINE + JOIN_GRACE) {
            return;
        }
        // The handle itself, not `eprintln!`: libtest captures what the
        // threads a test spawned print, and an abort discards the capture.
        let _ = std::io::Write::write_all(
            &mut std::io::stderr(),
            format!(
                "t_alloc_restart_pool_floor: the test's deadline of {} s passed, and the test \
                 had not ended {} s more. Its script releases every pause, closes Z's rounds and \
                 opens the gate on its way out, and its controller is past its waits, so a thread \
                 is blocked in the store. Aborting the test binary so the run fails instead of \
                 hanging (card A-4a-F-F1).\n",
                WAIT_DEADLINE.as_secs(),
                JOIN_GRACE.as_secs()
            )
            .as_bytes(),
        );
        std::process::abort();
    }

    /// Wait until the script ended, or `until` after `start` passes:
    /// whether it ended.
    fn until(&self, start: Instant, until: Duration) -> bool {
        let mut done = lock(&self.done);
        while !*done {
            let left = until.saturating_sub(start.elapsed());
            if left.is_zero() {
                break;
            }
            done = self
                .wake
                .wait_timeout(done, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        *done
    }
}

/// Marks the [`Deadline`] finished when dropped: declared inside the scope's
/// closure, it runs on every way out, a panic's included (card A-3c-C-F's
/// release guard's rule), but not while a join blocks, which is what the
/// deadline's abort is for.
struct FinishOnDrop<'a>(&'a Deadline);

impl Drop for FinishOnDrop<'_> {
    fn drop(&mut self) {
        self.0.finish();
    }
}

/// `t_alloc_restart_pool_floor` (card A-4a-E-B, Work 3, its rounds re-cut by
/// card A-4a-F; S-STORE §5.4's pool-floor variant, RESTART-KEEPS-EMPTY-
/// MAPLEAF; §15 I-POOL-BOUND; S1 for the flips, S5 for the trees): two
/// inserts, one into each of `X` and `Y`, restart in a pool of exactly the
/// minimum. At each insert's first `RestartPinned` a tree hook holds it until
/// both are there; S1's flip takes the gate exclusively, and releases it once
/// each insert waits on the gate (`GateSharedBlocking`). Then each insert's
/// allocation has its one round (S-STORE 7.28, §5.6: one restart pins every
/// MapLeaf the retry needs): at the `BeforeAlloc` of the retry of the restart
/// that pinned them, the hook holds it while `Z` takes every free LPID under
/// all the MapLeafs that restart pinned, which form the round. A pin tracker
/// bounds each thread's own pins at `h + 2` MapLeafs and `2 × (h + 2)` tree
/// pages, marking the store on a violation. Pass: no violation; both inserts
/// `New`; every `Restart` charged to a cause ([`charge_restarts`]); the three trees `check()`; no
/// leak; at each round's end no more MapLeafs held by §4.1's pins than
/// `R_MAP`. Mutant RESTART-KEEPS-EMPTY-MAPLEAF fails it through the tracker:
/// at its second restart a thread keeps the `h + 1` emptied pins and pins `h
/// + 1` more, `2h + 2` MapLeaf pins (§5.4).
#[test]
fn t_alloc_restart_pool_floor() {
    pool_floor().unwrap();
}

/// The test's body, after every thread was joined.
fn pool_floor() -> Result<(), String> {
    let fx = pool_floor_fixture().map_err(said)?;
    let pool = Arc::clone(&fx.pool);
    let ctl = Ctl::<Tag, StdPrimitives>::new(btree_wb_support::tag)?;
    let h_min = u32::try_from(H + 1).map_err(|_| said("h"))?;
    let r_map = pool.sizing().r_map;
    let fanout = FANOUT;
    let mut uncounted = std::collections::HashSet::new();
    for page in fx.path_pages() {
        uncounted.insert(mapleaf(page / fanout));
    }
    ctl.rules(|rules| {
        rules.pin_limits = Some(((H + 2) as usize, (2 * (H + 2)) as usize));
        rules.no_unpin_wait = true;
        rules.restart_budget = RESTART_BUDGET;
        rules.uncounted = uncounted;
    })?;
    pool.set_hook(Some(ctl.marking_hook(&pool, PIN_MARK)));
    for i in 0..2 {
        let tag = INSERTS[i];
        ctl.report(EVENTS[i], move |msg| {
            msg.tag() == tag && msg.tree().is_some()
        })?;
        ctl.pause_when(FIRST_PINNED[i], move |msg| {
            msg.is_tree(tag, &TreeEvent::RestartPinned)
        })?;
        ctl.pause_each(BEFORE_ALLOC[i], move |msg| {
            matches!(msg, Msg::Tree { tag: t, event: TreeEvent::BeforeAlloc { lpids: 4 } } if *t == tag)
        })?;
        ctl.report(BLOCKED[i], move |msg| {
            matches!(msg, Msg::Pool { tag: t, point: HookPoint::GateSharedBlocking, frame, .. } if *t == tag && *frame == nucleus_store::buf::FrameId(0))
        })?;
    }
    ctl.report(Z_EVENTS, |msg| msg.tag() == Tag::Z && msg.tree().is_some())?;
    ctl.report(S1_WAITING, |msg| {
        msg.is_pool(Tag::Flip, HookPoint::GateExclusiveWaiting)
    })?;
    let rounds = Rounds::new();
    let flip_gate = Release::default();
    let mut report = Report {
        r_map,
        ..Report::default()
    };
    let mut script = PoolFloor {
        fx: &fx,
        ctl: &ctl,
        rounds: &rounds,
        flip_gate: &flip_gate,
        report: &mut report,
    };
    let deadline = Deadline::default();
    let deadline = &deadline;
    let run = thread::scope(|s| {
        // The watchdog goes first, before any thread of the script (card
        // A-4a-F-F1), and is joined here: the guard below marks the deadline
        // finished once the script's own joins returned, and the watchdog
        // then ends at once.
        let watching = ctl.clone();
        s.spawn(move || deadline.watch(&watching));
        let _finish = FinishOnDrop(deadline);
        let run = script.run(s);
        // Every path out released every pause, closed Z's rounds and opened
        // the flip's gate before the joins, which `run` made.
        let _ = ctl.release_all();
        rounds.close();
        flip_gate.release();
        run
    });
    run?;
    // Every thread is joined: the record is complete, and the assertions
    // follow.
    let log = ctl.log()?;
    for (i, mine) in INSERTS.iter().enumerate() {
        report.restarts[i] = log
            .iter()
            .filter(|msg| msg.tag() == *mine)
            .filter_map(|msg| msg.tree().cloned())
            .filter_map(|e| match e {
                TreeEvent::Restart { cause, mutated } => {
                    if mutated {
                        report
                            .problems
                            .push(format!("{:?} restarted after a mutation", INSERTS[i]));
                    }
                    Some(cause)
                }
                _ => None,
            })
            .collect();
    }
    let violations = ctl.violations()?;
    if !violations.is_empty() {
        report
            .problems
            .push(format!("the tracker recorded: {violations:?}"));
    }
    // The restart accounting (Work 3; card A-4a-F-F3), by `charge_restarts`.
    for (i, mine) in INSERTS.iter().enumerate() {
        let account = charge_restarts(&log, *mine, fanout);
        let made = report.restarts[i].len();
        let bound = account.keys + 1 + account.takings;
        if !account.uncharged.is_empty() || made > bound {
            report.problems.push(format!(
                "{mine:?}: {made} restarts, uncharged {:?}, the bound {bound} ({} keys, 1 for its \
                 allocation, {} takings of others); the restarts are {:?}",
                account.uncharged, account.keys, account.takings, report.restarts[i]
            ));
        }
    }
    // The trees.
    let pool = &fx.pool;
    for (name, root) in [("X", fx.x.root), ("Y", fx.y.root), ("Z", fx.z_root)] {
        if let Err(e) = BTree::at(pool, root).check() {
            report.problems.push(format!("{name}.check(): {e}"));
        }
    }
    if let Err(e) = leak_check(pool, &[fx.x.root, fx.y.root, fx.z_root]) {
        report.problems.push(format!("the leak check: {e:?}"));
    }
    // The numbers, for the RESULT.
    let mut by_cause = Vec::new();
    for (i, restarts) in report.restarts.iter().enumerate() {
        let mut counts: std::collections::BTreeMap<&str, usize> = Default::default();
        for cause in restarts {
            let name = match cause {
                RestartCause::ColdPage(_) => "ColdPage",
                RestartCause::ColdMapLeaf(_) => "ColdMapLeaf",
                RestartCause::NeedMapLeaf(_) => "NeedMapLeaf",
                RestartCause::EmptiedMapLeaf(_) => "EmptiedMapLeaf",
                RestartCause::NoFrame => "NoFrame",
            };
            *counts.entry(name).or_default() += 1;
        }
        by_cause.push(format!(
            "{:?}: {} restarts {:?}, {:?}, {} hooked rounds",
            INSERTS[i],
            restarts.len(),
            restarts,
            counts,
            report.rounds[i]
        ));
    }
    let most = [
        ctl.thread(Tag::I1).map_err(said)?,
        ctl.thread(Tag::I2).map_err(said)?,
        ctl.thread(Tag::Z).map_err(said)?,
    ];
    println!(
        "t_alloc_restart_pool_floor: F {} (F_min(4, {}) at the floor {}), fanout {}, H {}, R_EPOCH \
         {}, R_MAP {}, spares {:?} freed, Z leaves {}, flip level {}; {}",
        fx.f,
        H + 1,
        h_min,
        FANOUT,
        pool.height_bound(),
        pool.sizing().r_epoch,
        r_map,
        fx.spares,
        fx.z_leaves.len(),
        report.flip_level,
        by_cause.join("; ")
    );
    println!(
        "t_alloc_restart_pool_floor: rounds (thread, MapLeafs, splits) {:?}; the most MapLeafs \
         §4.1's pins held at a round's end {} of R_MAP {}, and once both inserts ended {}; the \
         tracker's highest counts: I1 {} MapLeaf / {} tree pins, I2 {} / {}, Z {} / {}",
        report.round_log,
        report.most_dirty_pins,
        r_map,
        dirty_pin_holders(pool).map_err(said)?.len(),
        most[0].max_leaf_pins,
        most[0].max_page_pins,
        most[1].max_leaf_pins,
        most[1].max_page_pins,
        most[2].max_leaf_pins,
        most[2].max_page_pins
    );
    if report.problems.is_empty() {
        Ok(())
    } else {
        Err(report.problems.join("\n"))
    }
}

/// The script's shared state.
struct PoolFloor<'a> {
    /// The fixture.
    fx: &'a Floor,
    /// The controller.
    ctl: &'a Ctl<Tag, StdPrimitives>,
    /// Z's rounds.
    rounds: &'a Rounds,
    /// The flip's gate, opened once both inserts wait on the gate.
    flip_gate: &'a Release,
    /// What the script records.
    report: &'a mut Report,
}

impl PoolFloor<'_> {
    /// The script, on scope `s`: the inserts and `Z` are spawned; both
    /// inserts reach their first `RestartPinned`; the flip; then the rounds
    /// until both inserts end. Every thread is joined before it returns,
    /// and every pause is released first on every path out. Every wait takes
    /// its events through [`next_event`], so each ends at the test's
    /// deadline, and hands what it was not waiting for to [`take_arrival`],
    /// so no pause arrival is dropped (card A-4a-F-F1).
    fn run<'s, 'e>(&'s mut self, s: &'s Scope<'s, 'e>) -> Result<(), String> {
        let Self {
            fx,
            ctl,
            rounds,
            flip_gate,
            report,
        } = self;
        let (rounds, flip_gate): (&Rounds, &Release) = (*rounds, *flip_gate);
        let pool = &fx.pool;
        let new = &fx.new;
        let (x_root, y_root) = (fx.x.root, fx.y.root);
        let mut inserts = Vec::new();
        for (i, root) in [x_root, y_root].into_iter().enumerate() {
            let i_pool = Arc::clone(pool);
            let hook = ctl.tree_hook();
            inserts.push(spawn(s, ctl, INSERTS[i], move || {
                BTree::at(&i_pool, root)
                    .with_hook(hook)
                    .insert(&new.key, &new.value, 0)
            }));
        }
        let z_pool = Arc::clone(pool);
        let z_leaves = fx.z_leaves.clone();
        let z_root = fx.z_root;
        let z_ctl = ctl.clone();
        let z = spawn(s, ctl, Tag::Z, move || {
            z_worker(&z_pool, z_root, &z_leaves, rounds, &z_ctl)
        });
        let z: std::thread::ScopedJoinHandle<'s, Result<(), String>> = z;
        let mut hold: Option<nucleus_store::buf::GateHold<'_, WbFile, StdPrimitives>> = None;
        let mut flip: Option<std::thread::ScopedJoinHandle<'s, Result<(), String>>> = None;
        let script = (|| -> Result<(), String> {
            // The inserts whose `BeforeAlloc` arrived and whose round is not
            // served yet, from the first wait on (card A-4a-F-F1): an insert
            // that takes the gate as the flip ends reaches its `BeforeAlloc`
            // before the flip's `FLIP_DONE`, and that arrival is queued here,
            // where the Base's waits dropped it and nothing released it.
            let mut waiting: Vec<usize> = Vec::new();
            wait_both(
                ctl,
                [
                    &|seen| matches!(seen, Seen::Arrived(tag, _) if *tag == FIRST_PINNED[0]),
                    &|seen| matches!(seen, Seen::Arrived(tag, _) if *tag == FIRST_PINNED[1]),
                ],
                |seen| {
                    matches!(
                        seen,
                        Seen::Done(Tag::I1) | Seen::Done(Tag::I2) | Seen::Disconnected
                    )
                },
                &mut |seen| take_arrival(seen, &mut waiting),
                "both inserts' first RestartPinned",
            )?;
            // The flip: the controller holds the gate shared, so that S1's
            // exclusive request waits behind it (`GateExclusiveWaiting`).
            hold = Some(pool.gate_shared().map_err(said)?);
            let f_pool = Arc::clone(pool);
            let f_ctl = ctl.clone();
            flip = Some(spawn(s, ctl, Tag::Flip, move || -> Result<(), String> {
                let mut flip = f_pool.gate_exclusive().map_err(said)?;
                f_ctl.note(FLIP_HAS_GATE)?;
                flip_gate.wait();
                let level = f_pool.map_shape().map_err(said)?.root_level;
                flip.record_image_root(level).map_err(said)?;
                let e = flip.advance_epoch().map_err(said)?;
                drop(flip);
                f_ctl.note(FLIP_DONE)?;
                if e != 3 {
                    return Err(format!("the variant's flip gave epoch {e}, not 3"));
                }
                Ok(())
            }));
            let script = (|| -> Result<(), String> {
                next_matching(
                    ctl,
                    |seen| {
                        seen.reported_pool(S1_WAITING, Tag::Flip, HookPoint::GateExclusiveWaiting)
                    },
                    is_stop,
                    &mut |seen| take_arrival(seen, &mut waiting),
                    "S1's GateExclusiveWaiting",
                )?;
                drop(hold.take());
                next_matching(
                    ctl,
                    |seen| matches!(seen, Seen::Note(FLIP_HAS_GATE)),
                    |seen| matches!(seen, Seen::Done(Tag::Flip) | Seen::Disconnected),
                    &mut |seen| take_arrival(seen, &mut waiting),
                    "the flip's hold on the gate",
                )?;
                // The hook lets both go on: both wait on the gate behind
                // the flip.
                ctl.release(FIRST_PINNED[0])?;
                ctl.release(FIRST_PINNED[1])?;
                wait_both(
                    ctl,
                    [
                        &|seen| {
                            seen.reported_pool(
                                BLOCKED[0],
                                INSERTS[0],
                                HookPoint::GateSharedBlocking,
                            )
                        },
                        &|seen| {
                            seen.reported_pool(
                                BLOCKED[1],
                                INSERTS[1],
                                HookPoint::GateSharedBlocking,
                            )
                        },
                    ],
                    |seen| {
                        matches!(
                            seen,
                            Seen::Done(Tag::I1) | Seen::Done(Tag::I2) | Seen::Disconnected
                        )
                    },
                    &mut |seen| take_arrival(seen, &mut waiting),
                    "both inserts' GateSharedBlocking",
                )?;
                flip_gate.release();
                next_matching(
                    ctl,
                    |seen| matches!(seen, Seen::Note(FLIP_DONE)),
                    |seen| matches!(seen, Seen::Done(Tag::Flip) | Seen::Disconnected),
                    &mut |seen| take_arrival(seen, &mut waiting),
                    "the flip's end",
                )?;
                report.flip_level = pool.map_shape().map_err(said)?.root_level;
                // The rounds: an insert whose `BeforeAlloc` arrived waits in
                // `waiting` while the controller serves one round at a time,
                // so that no arrival is passed over while a round runs; the
                // arrivals the waits before the rounds queued are there too
                // (card A-4a-F-F1). A round is hooked only by a restart that
                // pinned a MapLeaf for the allocation (the tracker's counted
                // pins), and it is keyed on the insert's allocation (card
                // A-4a-F's re-cut for S-STORE 7.28): the first such arrival
                // of an insert, the retry of the restart that pinned every
                // MapLeaf the allocation needs, is its allocation's round; a
                // later one is let go.
                let mut ended = [false; 2];
                // The round being served: the insert, the MapLeafs of its
                // one round, and the LPIDs taken so far.
                let mut serving: Option<(usize, Vec<u64>, usize)> = None;
                let mut others = 0usize;
                while !(ended[0] && ended[1]) || !waiting.is_empty() || serving.is_some() {
                    if serving.is_none()
                        && let Some(i) = waiting.pop()
                    {
                        // The MapLeafs that restart pinned: the tracker's
                        // view of the thread, which is paused. Under S-STORE
                        // 7.28 one restart pins every MapLeaf the allocation
                        // needs, so all of them form the allocation's round.
                        let held: Vec<u64> = ctl
                            .thread(INSERTS[i])?
                            .leaf_pins
                            .iter()
                            .map(|k| match k {
                                PageKey::MapLeaf(m) => *m,
                                PageKey::Lpid(_) => 0,
                            })
                            .collect();
                        if !held.is_empty() && report.rounds[i] < ALLOCATION_ROUNDS {
                            let free = usize::try_from(pool.lpid_stats().map_err(said)?.free)
                                .map_err(|_| said("a free count past usize"))?;
                            rounds.ask(held.clone());
                            serving = Some((i, held, free));
                        } else {
                            ctl.release(BEFORE_ALLOC[i])?;
                        }
                    }
                    let seen = next_event(ctl, "the rounds")?;
                    match seen {
                        Seen::Note(Z_ROUND_DONE) if serving.is_some() => {
                            let (i, held, free) = serving.clone().ok_or("serving")?;
                            let taken = free.saturating_sub(
                                usize::try_from(pool.lpid_stats().map_err(said)?.free)
                                    .map_err(|_| said("a free count past usize"))?,
                            );
                            report.round_log.push((INSERTS[i], held, taken));
                            report.rounds[i] += 1;
                            let holders = dirty_pin_holders(pool).map_err(said)?.len();
                            if holders > report.most_dirty_pins {
                                report.most_dirty_pins = holders;
                            }
                            if holders as u64 > report.r_map {
                                report.problems.push(format!(
                                    "after {:?}'s round {} the MapLeafs §4.1's pins hold \
                                     number {holders}, past R_MAP {}",
                                    INSERTS[i], report.rounds[i], report.r_map
                                ));
                            }
                            serving = None;
                            ctl.release(BEFORE_ALLOC[i])?;
                        }
                        seen @ Seen::Arrived(..) => take_arrival(seen, &mut waiting)?,
                        Seen::Reported(tag, _)
                            if tag == EVENTS[0]
                                || tag == EVENTS[1]
                                || tag == Z_EVENTS
                                || tag == S1_WAITING
                                || BLOCKED.contains(&tag) => {}
                        Seen::Done(Tag::I1) => ended[0] = true,
                        Seen::Done(Tag::I2) => ended[1] = true,
                        // Z ended inside a round: the tracker's mark (or
                        // another error) ended its insert before the note.
                        // No wait can end it now, so the rounds end here;
                        // the record is judged after the joins.
                        Seen::Done(Tag::Z) if serving.is_some() => {
                            report.problems.push(format!(
                                "Z ended before the note of the round it served: {:?}",
                                serving
                            ));
                            break;
                        }
                        Seen::Done(Tag::Flip) | Seen::Done(Tag::Z) | Seen::Note(_) => {}
                        other => {
                            others += 1;
                            if others > EVENT_BOUND {
                                return Err(format!("an unexpected event: {other:?}"));
                            }
                        }
                    }
                }
                rounds.close();
                Ok(())
            })();
            let _ = ctl.release_all();
            rounds.close();
            flip_gate.release();
            drop(hold.take());
            script
        })();
        // Every thread is joined, whatever the script found.
        let _ = ctl.release_all();
        rounds.close();
        flip_gate.release();
        drop(hold.take());
        script?;
        for h in inserts {
            let out = h.join().map_err(|_| "an insert panicked".to_string())?;
            if !matches!(out, Ok(Inserted::New)) {
                report
                    .problems
                    .push(format!("an insert gave {}", said(out)));
            }
        }
        let z_out = z.join().map_err(|_| "Z panicked".to_string())?;
        if let Err(e) = z_out {
            report.problems.push(format!("Z: {e}"));
        }
        if let Some(flip) = flip {
            let f_out = flip.join().map_err(|_| "the flip panicked".to_string())?;
            if let Err(e) = f_out {
                report.problems.push(format!("the flip: {e}"));
            }
        }
        Ok(())
    }
}

/// The scope of the test's threads.
type Scope<'s, 'e> = std::thread::Scope<'s, 'e>;

/// `F_min` for `n` callers at height floor `h_min`, with `n_s = 0` and
/// `s = 1` (R-1-memory §4.2), as `t_pool_floor_scattered` states it.
fn f_min_check(n: u64, h_min: u32) -> u64 {
    let per_thread = u64::from(h_min) + 2;
    let r_epoch = n + 2;
    let r_map = n * per_thread + r_epoch;
    3 * n * per_thread + r_epoch + r_map
}
