//! Card A-7b-E's races (S-STORE §4.4 "Homes in doubt", "No current home is
//! freed under its page"; §13 step 2): the setting of the current homes, the
//! settling of the homes in doubt and step 6, beside an eviction, a page's
//! free, a new page, and growths of the file and of the map.
//!
//! - `current_homes_race`, under A-4c0's interleaving harness (§15 "The
//!   interleaving harness"): `Explore::Pct`, depth 3, 1,000 executions, seed
//!   `0xA7BE_0001`, a step budget of 100,000. No thread is paused: the
//!   schedule alone places the writers. Mutant HOME-CHECK-UNLATCHED (the entry
//!   is checked under one hold of the MapLeaf's latch and set under another).
//! - `late_supersede` and `late_mapleaf_supersede` put the rest of a
//!   checkpoint between a writer's two steps, the new home's ref set and the
//!   old home superseded, from the hook `EvictOldHome`. Mutants
//!   DOUBT-FREES-PENDING, LISTED-HOME-LOOKED-AT. `late_free` does so between
//!   a page's free's two steps (§4.2 F2, F4).
//! - `open_home_left_to_step6` and `open_home_slot_reused`: the home a MapLeaf
//!   has from the open, which a test gives it, since A-7d writes the open.
//!   Mutants OPEN-HOME-FREED, LISTED-HOME-BY-SLOT.
//! - `current_homes_busy_latch` and `current_homes_keep_no_pin` (A-7b-E's
//!   second gate, A-7b-E-F4): the setting of the current homes finds a MapLeaf
//!   latched, by a holder that lets go or by one that a stop outlives; it comes
//!   after the map walk, and leaves no pin. The first is under the harness, so
//!   that a wait nobody ends is a failure and no hang. Mutants
//!   G-HOMES-SKIP-BUSY, G-HOMES-BEFORE-WALK, G-HOMES-PIN-KEPT.

use nucleus_store_testkit as harness;
mod wb_support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use harness::{Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, check};
use nucleus_env::File;
use nucleus_store::StoreError;
use nucleus_store::buf::{
    Hold, HookPoint, ImageKey, ImageMapRoot, ImageSlot, PageKey, Pool, PoolConfig, SlotInit,
    SlotUse, WriteBackConfig,
};
use nucleus_store::map::{self, MapGeometry};
use nucleus_store::meta::Ref;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::{EpochOracle, first_touch, s2_check, s2_read_image, s3_touch_leaves};
use wb_support::drive::{evict_if_resident, evict_out, s1_flip, s3_free, s3_new_page, s3_release};
use wb_support::fail::assert_stopped;
use wb_support::file::WbFile;
use wb_support::model::{Event, ModelPauser};
use wb_support::{H_MIN_TEST, PS, callers_for, min_f, pin, pin_read, said};

/// The map's fanout: a root at level 1 covers LPIDs 0 to 3, so page 4 makes the
/// map grow.
const FANOUT: u64 = 2;

/// The harness scenario's pages: X is evicted, Y freed, Z left in its frame.
const X: u64 = 1;
const Y: u64 = 2;
const Z: u64 = 3;

/// The home MapLeaf 0 has from the open in the tests that give it one. Nothing
/// loads the MapLeaf through it, so its CRC is of no page.
const OPEN_HOME: Ref = Ref {
    slot: 3,
    epoch: 1,
    crc: 0,
};

/// The file's slots at the start.
const SLOTS: u64 = 600;

/// A pool, its file, and what the tests know of it.
struct World<H: Backend> {
    file: Arc<WbFile>,
    pool: Pool<WbFile, H>,
    geom: MapGeometry,
    /// The slots `first..free_end` start free; the others below `SLOTS` are used
    /// by nothing the tests read.
    free_end: u64,
    /// Whether slot 3 is in use at the start: the slot of a home from an open.
    opened: bool,
}

/// What a backend must be for [`World`].
trait Backend: nucleus_store::sync::Primitives {}
impl<T: nucleus_store::sync::Primitives> Backend for T {}

/// The marker of page `x` changed in epoch `e`.
fn mark(e: u32, x: u64) -> u8 {
    (e * 0x10) as u8 + x as u8
}

impl<H: Backend> World<H> {
    /// A fresh pool over a file with `free` free slots.
    fn new(free: u64) -> Result<World<H>, String> {
        World::at(free, false)
    }

    /// [`World::new`]; with `opened`, a pool in epoch 2, as an open from image
    /// 1 leaves it, whose slot 3 is in use.
    fn at(free: u64, opened: bool) -> Result<World<H>, String> {
        let first = 3 + u64::from(opened);
        let file = Arc::new(WbFile::new().map_err(said)?);
        file.set_len(SLOTS * u64::from(PS)).map_err(said)?;
        let frames = min_f(3);
        let cfg = PoolConfig {
            frames,
            page_size: PS,
            callers: callers_for(frames, H_MIN_TEST).ok_or("no callers")?,
        };
        let wb = WriteBackConfig {
            slots: SlotInit::Given {
                free: (first..first + free).collect(),
                pending: Vec::new(),
            },
            epoch: 1 + u32::from(opened),
            ..WriteBackConfig::fresh(PS, FANOUT, SLOTS)
        };
        Ok(World {
            pool: Pool::with_writeback_below_minimum_for_tests(Arc::clone(&file), cfg, wb)
                .map_err(said)?,
            file,
            geom: MapGeometry::with_fanout(PS as usize, FANOUT).map_err(said)?,
            free_end: first + free,
            opened,
        })
    }

    /// A new page with `marker`.
    fn make(&self, marker: u8) -> Result<u64, StoreError> {
        let (x, p) = s3_new_page(&self.pool, marker)?;
        drop(p);
        Ok(x)
    }

    /// Change page `x`, its MapLeaf pinned first (§5.6).
    fn touch(&self, x: u64, marker: u8) -> Result<(), String> {
        let leaf = PageKey::MapLeaf(x / FANOUT);
        let leaf = pin(&self.pool, leaf, &Hold::nothing()).map_err(said)?;
        first_touch(&self.pool, PageKey::Lpid(x), marker).map_err(said)?;
        drop(leaf);
        Ok(())
    }

    /// The flip and the data phase.
    fn flip(&self) -> Result<(), StoreError> {
        s1_flip(&self.pool)?;
        self.pool.step2_data()?;
        Ok(())
    }

    /// The map phase and the free set.
    fn build(&self) -> Result<ImageMapRoot, StoreError> {
        let root = self.pool.step2_map()?;
        self.pool.step2_free()?;
        Ok(root)
    }

    /// The slots that are `want` to the newest image.
    fn image(&self, want: ImageSlot) -> Result<BTreeSet<u64>, StoreError> {
        let mut out = BTreeSet::new();
        for s in 3..self.pool.slot_stats()?.slot_count {
            if self.pool.image_slot(s)? == Some(want) {
                out.insert(s);
            }
        }
        Ok(out)
    }

    /// Step 6: what the newest image stopped naming becomes pending.
    fn step6(&self) -> Result<(), StoreError> {
        let mut newly: Vec<u64> = self.image(ImageSlot::Superseded)?.into_iter().collect();
        // The first step 6 after an open also takes what image 1 named, here
        // the home in slot 3; the image that supersedes it is image 2.
        if self.opened && self.pool.epoch()? == 3 {
            newly.push(OPEN_HOME.slot);
        }
        s3_release(&self.pool, &newly)
    }

    /// Every current home is in use and one page's alone, and every slot in
    /// use is a current home or the newest image's.
    fn homes(&self) -> Result<(), String> {
        let mut held = BTreeSet::new();
        let next = self.pool.lpid_stats().map_err(said)?.next_lpid;
        for i in 0..next.div_ceil(FANOUT) {
            let mut refs = vec![self.pool.latch_leaf_parent(i).map_err(said)?.leaf_ref()];
            let p = pin(&self.pool, PageKey::MapLeaf(i), &Hold::nothing()).map_err(said)?;
            let g = p.latch_shared().map_err(said)?;
            for c in 0..FANOUT {
                refs.push(map::map_ref(&g, &self.geom, c).map_err(said)?);
            }
            for r in refs.into_iter().filter(|r| !r.is_null()) {
                let is = self.pool.slot_use(r.slot).map_err(said)?;
                if is != SlotUse::Used || !held.insert(r.slot) {
                    return Err(format!("under MapLeaf {i}, home {r:?} is {is:?} or shared"));
                }
            }
        }
        held.extend(self.image(ImageSlot::Named).map_err(said)?);
        let count = self.pool.slot_stats().map_err(said)?.slot_count;
        for s in (3..self.free_end).chain(SLOTS..count) {
            let used = self.pool.slot_use(s).map_err(said)? == SlotUse::Used;
            if used && !held.contains(&s) {
                return Err(format!("slot {s} is in use, and nothing names it"));
            }
        }
        Ok(())
    }

    /// No write lands in one of `slots` from now on (I-TWO-GEN).
    fn protect(&self, slots: BTreeSet<u64>) {
        self.file.set_on_write(Some(Arc::new(move |slot, _| {
            if slots.contains(&slot) {
                return Err(format!("a write at slot {slot}, which image k-1 names"));
            }
            Ok(())
        })));
    }

    /// End [`World::protect`]; it saw no write.
    fn unprotect(&self) -> Result<(), String> {
        self.file.set_on_write(None);
        let bad = self.file.violations();
        if bad.is_empty() {
            Ok(())
        } else {
            Err(format!("{bad:?}"))
        }
    }
}

/// The scenario of [`current_homes_race`]. X, Y and Z have homes that image 1
/// names, are changed in epoch 2 and again after the flip to epoch 3, so image
/// 2 takes their epoch copies. The checkpointer then runs checkpoint 2 from the
/// map phase on, step 6 included, and checkpoint 3 up to its step 6, beside a
/// thread that evicts X, makes a page and evicts it, and one that frees Y. The
/// new page takes Y's LPID or makes the map grow; the few free slots make the
/// file grow.
fn scenario<H: Harness>(seen: &[AtomicU32; 3]) -> Result<(), String> {
    let w = Arc::new(World::<H>::new(22)?);
    let mut oracle = EpochOracle::new();
    for x in [X, Y, Z] {
        if w.make(mark(1, x)).map_err(said)? != x {
            return Err(format!("page {x} has another LPID"));
        }
        oracle.wrote(x, mark(1, x));
    }
    w.flip().map_err(said)?;
    oracle.flip();
    w.build().map_err(said)?;
    w.step6().map_err(said)?;
    // Image 1 is protected until step 6 of checkpoint 3 (I-TWO-GEN).
    w.protect(w.image(ImageSlot::Named).map_err(said)?);
    for epoch in [2, 3] {
        for x in [X, Y, Z] {
            w.touch(x, mark(epoch, x))?;
            oracle.wrote(x, mark(epoch, x));
        }
        if epoch == 2 {
            s1_flip(&w.pool).map_err(said)?;
            oracle.flip();
        }
    }
    w.pool.step2_data().map_err(said)?;

    // How many step 6 ran inside one writer's window.
    let ran = Arc::new(AtomicU32::new(0));
    let window = Arc::new(Mutex::new((0, 0)));
    // Set while the map phase is past MapLeaf 0. The current homes are set then,
    // and only that and X's evictor latch MapLeaf 0, which maps X alone: one of
    // them queues on it if the two meet.
    let past = Arc::new(AtomicBool::new(false));
    let met = Arc::new(AtomicBool::new(false));
    w.pool.set_hook(Some(Arc::new({
        let (ran, window) = (Arc::clone(&ran), Arc::clone(&window));
        let (past, met) = (Arc::clone(&past), Arc::clone(&met));
        move |point, key, _| {
            match (point, key) {
                (HookPoint::MapSourceFrame, PageKey::MapLeaf(1)) => {
                    past.store(true, Ordering::SeqCst);
                }
                (HookPoint::LatchQueued, PageKey::MapLeaf(0)) if past.load(Ordering::SeqCst) => {
                    met.store(true, Ordering::SeqCst);
                }
                _ => {}
            }
            let mut at = window.lock().unwrap_or_else(PoisonError::into_inner);
            let now = ran.load(Ordering::SeqCst);
            match (point, key) {
                (HookPoint::EvictOldHome, PageKey::Lpid(X)) => at.0 = now,
                (HookPoint::EvictEntrySet, PageKey::Lpid(X)) => at.1 = at.1.max(now - at.0),
                _ => {}
            }
        }
    })));
    let ckpt = H::spawn({
        let (w, ran, past) = (Arc::clone(&w), Arc::clone(&ran), Arc::clone(&past));
        move || -> Result<_, StoreError> {
            let root = w.build()?;
            past.store(false, Ordering::SeqCst);
            w.step6()?;
            ran.fetch_add(1, Ordering::SeqCst);
            w.flip()?;
            Ok((root, w.build()?))
        }
    });
    let evict = H::spawn({
        let w = Arc::clone(&w);
        move || -> Result<_, StoreError> {
            evict_if_resident(&w.pool, PageKey::Lpid(X))?;
            let new = w.make(0x77)?;
            evict_if_resident(&w.pool, PageKey::Lpid(new))?;
            Ok(new)
        }
    });
    let free = H::spawn({
        let w = Arc::clone(&w);
        move || s3_free(&w.pool, Y, FANOUT)
    });
    let (ckpt, evict, free) = (H::join(ckpt), H::join(evict), H::join(free));
    let (two, three) = ckpt?.map_err(|e| format!("the checkpointer: {e:?}"))?;
    let new = evict?.map_err(|e| format!("the eviction: {e:?}"))?;
    free?.map_err(|e| format!("the free: {e:?}"))?;
    w.pool.set_hook(None);
    let most = window.lock().unwrap_or_else(PoisonError::into_inner).1;
    if most > 1 {
        return Err(format!("{most} step 6 in one writer's window"));
    }
    seen[most as usize].fetch_add(1, Ordering::SeqCst);
    seen[2].fetch_add(u32::from(met.load(Ordering::SeqCst)), Ordering::SeqCst);

    let read = s2_read_image(&w.file, two, &w.geom)?;
    s2_check(&read, two, &oracle, 2, &w.pool, two.level)?;
    let read = s2_read_image(&w.file, three, &w.geom)?;
    for x in [X, Z] {
        if read.markers.get(&x) != Some(&mark(3, x)) {
            return Err(format!(
                "image 3 has {:?} for page {x}",
                read.markers.get(&x)
            ));
        }
    }
    if new != Y && !w.pool.entry_of(Y).map_err(said)?.is_null() {
        return Err("the freed page is mapped again".into());
    }
    w.unprotect()?;
    // Two more checkpoints: what step 6 frees is nobody's home.
    for _ in 0..2 {
        w.step6().map_err(said)?;
        w.homes()?;
        w.flip().map_err(said)?;
        w.build().map_err(said)?;
    }
    for (x, m) in [(X, mark(3, X)), (Z, mark(3, Z)), (new, 0x77)] {
        let got = pin_read(&w.pool, PageKey::Lpid(x)).map_err(said)?;
        if got != m {
            return Err(format!("page {x} reads {got:#x}, not {m:#x}"));
        }
    }
    Ok(())
}

/// Row I-FREE-SAFE (§4.4 "No current home is freed under its page", "Homes in
/// doubt"), beside an eviction, a free, a new page and growths. At most one
/// step 6 falls between a writer's two steps, and in some executions one does; in
/// some, X's evictor meets the setting of X's home at the MapLeaf's latch.
#[test]
fn current_homes_race() {
    let bounds = Bounds {
        explore: Explore::Pct {
            seed: 0xA7BE_0001,
            depth: FLOOR_PCT_DEPTH,
            executions: FLOOR_EXECUTIONS,
        },
        max_steps: 100_000,
    };
    let seen: Arc<[AtomicU32; 3]> = Arc::default();
    let counts = Arc::clone(&seen);
    if let Err(failure) = check(bounds, move || scenario::<Shuttle>(&counts)) {
        panic!("{failure}");
    }
    let [none, one, met] = [0, 1, 2].map(|n: usize| seen[n].load(Ordering::SeqCst));
    println!("executions with no step 6 in X's window: {none}; with one: {one}");
    println!("executions where X's evictor met the setting of its home: {met}");
    // Nothing else catches HOME-CHECK-UNLATCHED, and the seed is fixed. A count
    // of 0 after a change of the schedule asks for another seed with hits, never
    // for a lower assertion.
    assert!(one > 0 && met > 0, "{one} and {met}");
}

/// Run `then` once, the first time the hook `EvictOldHome` fires for `key`,
/// while the evictor stands between its two steps. The answer is `then`'s.
fn in_window<T: Send + 'static>(
    w: &Arc<World<StdPrimitives>>,
    key: PageKey,
    then: impl Fn(&World<StdPrimitives>) -> Result<T, StoreError> + Send + Sync + 'static,
) -> Result<T, String> {
    let out = Arc::new(Mutex::new(None));
    w.pool.set_hook(Some(Arc::new({
        let (w, out) = (Arc::clone(w), Arc::clone(&out));
        move |point, at, _| {
            if point == HookPoint::EvictOldHome && at == key {
                let got = then(&w);
                *out.lock().unwrap_or_else(PoisonError::into_inner) = Some(got);
            }
        }
    })));
    let evicted = evict_out(&w.pool, key);
    w.pool.set_hook(None);
    evicted.map_err(said)?;
    let got = out.lock().unwrap_or_else(PoisonError::into_inner).take();
    got.ok_or("the hook did not fire")?.map_err(said)
}

/// §4.4 "Homes in doubt": a home in doubt that is pending. Page X's home `a`
/// is image 1's. X's eviction in epoch 3 sets the entry; the settling and step
/// 6 of checkpoint 2 run; then it supersedes `a`, which is pending. Checkpoint
/// 3's settling leaves `a` to its step 6, which frees it, once: a page that
/// takes `a` then keeps it.
#[test]
fn late_supersede() {
    let w = Arc::new(World::<StdPrimitives>::new(200).unwrap());
    let x = w.make(1).unwrap();
    evict_out(&w.pool, PageKey::Lpid(x)).unwrap();
    let a = w.pool.entry_of(x).unwrap().slot;
    assert_eq!(a, 3);
    w.flip().unwrap();
    w.build().unwrap();
    w.step6().unwrap();
    let one = w.image(ImageSlot::Named).unwrap();
    assert!(one.contains(&a));
    w.protect(one);
    w.touch(x, 2).unwrap();
    s1_flip(&w.pool).unwrap();
    w.touch(x, 3).unwrap();
    w.pool.step2_data().unwrap();
    in_window(&w, PageKey::Lpid(x), |w| {
        w.build()?;
        w.step6()
    })
    .unwrap();
    assert_eq!(w.pool.slot_use(a).unwrap(), SlotUse::Pending);
    // Checkpoint 3: `a` stays image 1's until its step 6.
    w.flip().unwrap();
    w.build().unwrap();
    assert_eq!(w.pool.slot_use(a).unwrap(), SlotUse::Pending);
    w.unprotect().unwrap();
    w.step6().unwrap();
    assert_eq!(w.pool.slot_use(a).unwrap(), SlotUse::Free);
    w.homes().unwrap();
    // Checkpoint 4: `a` is a new page's, which image 4 does not name.
    w.flip().unwrap();
    let q = w.make(9).unwrap();
    evict_out(&w.pool, PageKey::Lpid(q)).unwrap();
    assert_eq!(w.pool.entry_of(q).unwrap().slot, a);
    w.build().unwrap();
    assert_eq!(w.pool.slot_use(a).unwrap(), SlotUse::Used);
    for _ in 0..2 {
        w.step6().unwrap();
        w.homes().unwrap();
        w.flip().unwrap();
        w.build().unwrap();
    }
    for (x, m) in [(x, 3), (q, 9)] {
        assert_eq!(pin_read(&w.pool, PageKey::Lpid(x)).unwrap(), m);
    }
}

/// §4.4, a MapLeaf's listed home: MapLeaf 0's home `h` is in the image-record
/// list. Its next eviction sets the new ref and learns that `h` is listed; the
/// map phase then frees `h`; the eviction goes on and leaves `h` alone.
#[test]
fn late_mapleaf_supersede() {
    let w = Arc::new(World::<StdPrimitives>::new(200).unwrap());
    let x = w.make(1).unwrap();
    evict_out(&w.pool, PageKey::Lpid(x)).unwrap();
    w.flip().unwrap();
    // Four pages under other MapLeafs take the lowest slots, and give them
    // back once `h` is written, so that nothing takes `h` when it is freed.
    let low: Vec<u64> = (0..6).map(|m| w.make(10 + m).unwrap()).collect();
    for q in &low {
        evict_out(&w.pool, PageKey::Lpid(*q)).unwrap();
    }
    let leaf = PageKey::MapLeaf(0);
    evict_out(&w.pool, leaf).unwrap();
    let h = w.pool.latch_leaf_parent(0).unwrap().leaf_ref();
    assert_eq!(h.epoch, 1);
    for q in low {
        s3_free(&w.pool, q, FANOUT).unwrap();
    }
    w.touch(x, 2).unwrap();
    evict_out(&w.pool, PageKey::Lpid(x)).unwrap();
    let freed = in_window(&w, leaf, move |w| {
        w.pool.step2_map()?;
        w.pool.slot_use(h.slot)
    })
    .unwrap();
    assert_eq!(freed, SlotUse::Free);
    w.pool.step2_free().unwrap();
    for _ in 0..3 {
        w.step6().unwrap();
        w.homes().unwrap();
        w.flip().unwrap();
        w.build().unwrap();
    }
    assert_eq!(pin_read(&w.pool, PageKey::Lpid(x)).unwrap(), 2);
}

/// §4.4 "Homes in doubt", the window of a page's free: F2 nulls the entry, the
/// settling and step 6 of checkpoint 2 run, and F4 then supersedes `a`. Image 1
/// keeps `a` until step 6 of checkpoint 3.
#[test]
fn late_free() {
    let w = World::<StdPrimitives>::new(200).unwrap();
    let x = w.make(1).unwrap();
    w.flip().unwrap();
    w.build().unwrap();
    w.step6().unwrap();
    let a = w.pool.entry_of(x).unwrap().slot;
    let one = w.image(ImageSlot::Named).unwrap();
    assert!(one.contains(&a));
    w.protect(one);
    w.touch(x, 2).unwrap();
    s1_flip(&w.pool).unwrap();
    w.touch(x, 3).unwrap();
    w.pool.step2_data().unwrap();
    {
        let g = w.pool.gate_shared().unwrap();
        let old = {
            let at = PageKey::MapLeaf(x / FANOUT);
            let _leaf = pin(&w.pool, at, &Hold::gated(&g)).unwrap();
            let page = pin(&w.pool, PageKey::Lpid(x), &Hold::gated(&g)).unwrap();
            let mut guard = page.latch_exclusive().unwrap();
            let old = w.pool.set_entry(x, Ref::NULL, &g).unwrap();
            guard.mark_freed().unwrap();
            old
        };
        assert_eq!(old.slot, a);
        w.build().unwrap();
        w.step6().unwrap();
        w.pool.supersede(old, &g).unwrap();
        w.pool.release_lpid(x).unwrap();
    }
    assert_eq!(w.pool.slot_use(a).unwrap(), SlotUse::Pending);
    w.flip().unwrap();
    w.build().unwrap();
    assert_eq!(w.pool.slot_use(a).unwrap(), SlotUse::Pending);
    w.unprotect().unwrap();
    w.step6().unwrap();
    assert_eq!(w.pool.slot_use(a).unwrap(), SlotUse::Free);
    w.homes().unwrap();
}

/// §4.4: "The home a MapLeaf had from the open is an image's slot, which step 6
/// frees". The MapLeaf stays in its frame and is evicted
/// 0. before the first step 6 after the open: the slot is still image 1's;
/// 1. after the second, which freed the slot, and another page has taken it.
#[test]
fn open_home_left_to_step6() {
    for case in 0..2 {
        let w = World::<StdPrimitives>::at(200, true).unwrap();
        let x = w.make(1).unwrap();
        let leaf = PageKey::MapLeaf(0);
        w.pool.set_open_home_for_tests(0, OPEN_HOME).unwrap();
        let evict = || {
            evict_out(&w.pool, PageKey::Lpid(x)).unwrap();
            evict_out(&w.pool, leaf).unwrap();
        };
        if case == 0 {
            evict();
            assert_eq!(w.pool.slot_use(3).unwrap(), SlotUse::Used);
        }
        w.flip().unwrap();
        w.build().unwrap();
        w.step6().unwrap();
        assert_eq!(w.pool.slot_use(3).unwrap(), SlotUse::Pending);
        w.flip().unwrap();
        w.build().unwrap();
        w.step6().unwrap();
        assert_eq!(w.pool.slot_use(3).unwrap(), SlotUse::Free);
        let mut last = vec![(x, 1)];
        if case == 1 {
            // Pages 2 and 3 are MapLeaf 1's.
            let q = w.make(9).unwrap();
            evict_out(&w.pool, PageKey::Lpid(q)).unwrap();
            assert_eq!(w.pool.entry_of(q).unwrap().slot, 3);
            evict();
            assert_eq!(w.pool.slot_use(3).unwrap(), SlotUse::Used);
            last.push((q, 9));
        }
        for _ in 0..3 {
            w.homes().unwrap();
            w.flip().unwrap();
            w.build().unwrap();
            w.step6().unwrap();
        }
        for (x, m) in last {
            assert_eq!(pin_read(&w.pool, PageKey::Lpid(x)).unwrap(), m);
        }
    }
}

/// §13 step 2, "is the listed home the current one" goes by the whole ref: step
/// 6 has freed slot 3 while MapLeaf 0's ref still names it from the open, and a
/// claim then writes MapLeaf 0's own epoch copy there. The map phase, which
/// rewrites the MapLeaf, frees slot 3; for its own next page, as it happens.
#[test]
fn open_home_slot_reused() {
    let w = World::<StdPrimitives>::at(200, true).unwrap();
    let x = w.make(1).unwrap();
    w.pool.set_open_home_for_tests(0, OPEN_HOME).unwrap();
    w.flip().unwrap();
    w.build().unwrap();
    w.step6().unwrap();
    w.flip().unwrap();
    w.build().unwrap();
    // Epoch 4. MapLeaf 0 changes, and so do six others, while slot 3 is pending.
    w.touch(x, 2).unwrap();
    evict_out(&w.pool, PageKey::Lpid(x)).unwrap();
    for m in 0..12 {
        w.make(20 + m).unwrap();
    }
    w.step6().unwrap();
    assert_eq!(w.pool.slot_use(3).unwrap(), SlotUse::Free);
    // Epoch 5. The reserve has five frames: the sixth copy claims the first.
    s1_flip(&w.pool).unwrap();
    s3_touch_leaves(&w.pool, &[0, 1, 2, 3, 4, 5]).unwrap();
    let record = w.pool.image_record(ImageKey::map(0, 0)).unwrap();
    assert_eq!(record.map(|r| (r.slot, r.epoch)), Some((3, 4)));
    assert_eq!(
        w.pool.latch_leaf_parent(0).unwrap().leaf_ref(),
        OPEN_HOME,
        "the MapLeaf was not evicted since the open"
    );
    w.pool.step2_data().unwrap();
    w.build().unwrap();
    // Freed, slot 3 is the lowest free one, so a page that image 4 writes after
    // MapLeaf 0 takes it; a slot nobody freed is in use, and no image names it.
    let named = w.image(ImageSlot::Named).unwrap().contains(&3);
    let free = w.pool.slot_use(3).unwrap() == SlotUse::Free;
    assert!(named || free, "slot 3 is lost");
    w.step6().unwrap();
    // The MapLeaf gets a home of its own.
    evict_out(&w.pool, PageKey::MapLeaf(0)).unwrap();
    for _ in 0..3 {
        w.homes().unwrap();
        w.flip().unwrap();
        w.build().unwrap();
        w.step6().unwrap();
    }
    assert_eq!(pin_read(&w.pool, PageKey::Lpid(x)).unwrap(), 2);
}

/// Checkpoint 2 up to its map phase: X, Y and Z have homes that image 1 names,
/// and were changed in epoch 2 and again after the flip to epoch 3, so the map
/// phase sets their entries.
fn hot<H: Backend>() -> Result<World<H>, String> {
    let w = World::<H>::new(200)?;
    for x in [X, Y, Z] {
        w.make(mark(1, x)).map_err(said)?;
    }
    w.flip().map_err(said)?;
    w.build().map_err(said)?;
    w.step6().map_err(said)?;
    for epoch in [2, 3] {
        for x in [X, Y, Z] {
            w.touch(x, mark(epoch, x))?;
        }
        if epoch == 2 {
            s1_flip(&w.pool).map_err(said)?;
        }
    }
    w.pool.step2_data().map_err(said)?;
    Ok(w)
}

/// The scenario of [`current_homes_busy_latch`]: with `stop`, the holder never
/// lets go and the store is stopped; else it lets go.
fn busy_latch<H: Harness>(stop: bool) -> Result<(), String> {
    let w = Arc::new(hot::<H>()?);
    let old = w.pool.entry_of(X).map_err(said)?;
    let leaf = PageKey::MapLeaf(X / FANOUT);
    // The map walk ends with the root's page; a MapInner's report has no key.
    let walked = (HookPoint::MapBuilt, PageKey::Lpid(0));
    let pz = Arc::new(ModelPauser::<H>::new());
    pz.pause_at(walked.0, walked.1)?;
    w.pool.set_hook(Some(pz.hook()));
    let ckpt = H::spawn({
        let (w, pz) = (Arc::clone(&w), Arc::clone(&pz));
        move || {
            let got = w.pool.step2_map();
            pz.done("the map phase");
            got
        }
    });
    let event = pz.next_event()?;
    if !matches!(event, Event::Arrived(p, k, _) if (p, k) == walked) {
        return Err(format!("{event:?}, not the root's page"));
    }
    let before = w.pool.entry_of(X).map_err(said)?;
    let p = pin(&w.pool, leaf, &Hold::nothing()).map_err(said)?;
    let held = p.latch_exclusive().map_err(said)?;
    pz.report(HookPoint::LatchParked, leaf)?;
    pz.release(walked.0, walked.1)?;
    // Parked, the checkpointer sleeps on the latch; else its thread ends.
    let event = pz.next_event()?;
    if stop {
        let _ = w
            .pool
            .fail_stop(StoreError::Corrupt("a stand-in".into()), ());
    } else {
        drop(held);
    }
    let got = H::join(ckpt)?;
    w.pool.set_hook(None);
    if before != old {
        return Err(format!("{before:?} was set before the map walk ended"));
    }
    if !matches!(event, Event::Seen(HookPoint::LatchParked, k, _) if k == leaf) {
        return Err(format!("{event:?}, not a wait for the MapLeaf's latch"));
    }
    if stop {
        return assert_stopped("the map phase", &got, Sqlstate::DataCorrupted);
    }
    got.map_err(said)?;
    let home = w.pool.entry_of(X).map_err(said)?;
    let is = w.pool.image_slot(home.slot).map_err(said)?;
    if home.slot == old.slot || home.epoch != 2 || is != Some(ImageSlot::Named) {
        return Err(format!("X's home was {old:?} and is {home:?}, {is:?}"));
    }
    Ok(())
}

/// §4.4 "No current home is freed under its page", §13 step 2, §9.2: a thread
/// holds MapLeaf 0's latch when the checkpointer, its map walk done, comes to
/// set X's entry. The checkpointer waits. The holder lets go: the entry is image
/// 2's slot. It never does, and the store stops: the wait ends. Mutants
/// G-HOMES-SKIP-BUSY, G-HOMES-BEFORE-WALK.
#[test]
fn current_homes_busy_latch() {
    for (stop, seed) in [(false, 0xA7BE_0002), (true, 0xA7BE_0003)] {
        let bounds = Bounds {
            explore: Explore::Pct {
                seed,
                depth: FLOOR_PCT_DEPTH,
                executions: FLOOR_EXECUTIONS,
            },
            max_steps: 100_000,
        };
        if let Err(failure) = check(bounds, move || busy_latch::<Shuttle>(stop)) {
            panic!("stop {stop}: {failure}");
        }
    }
}

/// §4.1 "Residency": the setting of the current homes keeps no pin. Once their
/// pages are out, both MapLeafs can be evicted, and the pages read right.
/// Mutant G-HOMES-PIN-KEPT.
#[test]
fn current_homes_keep_no_pin() {
    let w = hot::<StdPrimitives>().unwrap();
    let old = [X, Y, Z].map(|x| w.pool.entry_of(x).unwrap());
    w.build().unwrap();
    for (x, old) in [X, Y, Z].into_iter().zip(old) {
        assert_ne!(w.pool.entry_of(x).unwrap(), old, "page {x}'s home");
        evict_out(&w.pool, PageKey::Lpid(x)).unwrap();
    }
    for i in [X / FANOUT, Z / FANOUT] {
        evict_out(&w.pool, PageKey::MapLeaf(i)).unwrap();
    }
    for x in [X, Y, Z] {
        let got = pin_read(&w.pool, PageKey::Lpid(x)).unwrap();
        assert_eq!(got, mark(3, x));
    }
}
