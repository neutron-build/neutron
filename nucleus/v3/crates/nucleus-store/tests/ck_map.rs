//! Card A-3c-C-C's tests of the image machinery (Work 9; S-STORE §4.1, §4.4,
//! §5.6 "When it copies", §13 step 2, §15 S1–S3): step 2's map phase, the
//! image refs, the `taken` rule, S4's MapLeaf clause and S2's read-back.
//!
//! Fixtures are `wb_support::ckpt::ckpt_fixture` as card A-3c-C-B defines it
//! (`n` 3, `F` 46 at the lowered floor, fanout 4, `slot_count` 600, epoch 1),
//! with [`s3_touch_leaves`] of the MapLeafs the data phase adopts into, unless
//! a test says otherwise. Every checkpoint is S3's call ([`s1_checkpoint`]),
//! and every image is read back through S2 ([`s2_read_image`], never the
//! pool) and compared field by field with an oracle written from S-STORE
//! ([`EpochOracle`]).
//!
//! The race tests (9.4, 9.12 to 9.15, 9.17, and the F1 races below) run on
//! OS threads with A-3a's `Pauser` installed by `set_hook`, so every pause
//! names what each party holds there. The controller records what it sees,
//! releases every paused thread, joins, and only then asserts; while a
//! thread is paused it calls the pool only in ways that cannot block on what
//! that thread holds. When an event other than the expected one comes, it
//! records it, releases all and joins. Every wait is on an event a hook or a
//! thread sends; every bound is a count. Every hook this file installs is
//! wrapped in `m4_budget`, the M4 step budget (A-3c-C-C-F2): once one
//! MapLeaf's M4 has made more source looks than a correct one needs, the
//! test fails, where a loop that restarts on nothing would else hang it.
//!
//! Mutants (the card's rows): TAKEN-NEVER, COPY-CLEAN-MAPLEAF,
//! TAKEN-BEFORE-READ, SLOT-NO-RECHECK (`taken_rules`, `taken_after_read`);
//! EPOCH-K-HOME-CURRENT (`map_dirty_mapleaf_home`); S4-MAPLEAF-NEVER,
//! S4-MAPLEAF-IGNORES-LIST (`mapleaf_home_freed`, `listed_home_kept`);
//! IMAGE-REF-UNSET, ROOT-IMAGE-NOT-MOVED, GROW-NO-MOVE (`image_refs_set`,
//! `root_image_moves`); INNER-FROM-CURRENT (`map_inner_from_image_refs`);
//! MAP-ABANDON-UNCHECKED (`map_refuses_after_abandon`);
//! MAP-LIST-SLOT-NOT-FREED, MAP-HOME-SLOT-FREED, COPY-CLEAN-MAPLEAF
//! (`map_frees_rewritten_list_slot`); E2-TAKEN-RECORDED (`taken_rules`);
//! RECHECK-IGNORES-RECORD (`recheck_sees_record`); RECHECK-RECORD-FIRST
//! (`recheck_order`); NULL-BASE-UNCHECKED (`null_base_rechecked`);
//! PENDING-HOME-FREED (`pending_home_kept`); RECORD-AFTER-TAKE-ACCEPTED
//! (`record_after_take_refused`); DRAIN-STOPS-AT-HOLE,
//! STARTED-BEFORE-DRAIN (`drain_waits_for_inflight_victim`, amendment RW-1).
//!
//! Card evidence for the gate's sweep over the map phase (its category (8),
//! a swapped `cr`/`ir` comparison in M4 (v), and its `≤ k`/`== k` tests):
//! `newer_current_home` (the current home the newer of the two),
//! `empty_image_root` (the recorded root's clause of M3.3), the second run
//! of `record_after_take_refused` (an LPID's record after the map phase
//! began), and the image refs a MapInner or a MapLeaf keeps when the map
//! phase does not write it (`map_phase_basic`, `map_inner_from_image_refs`).
//! The drain's, from the sweep of the rework (M0): `drain_waits_for_inflight_victim`
//! catches SM03 (the drain waits on nothing), SM04 (a drained frame pinned
//! but never latched) and SI08 (the register not copied).
//!
//! A-3c-C-C-F1, the deterministic gaps of the gate's systematic sweep that
//! the rework takes (verdict A-3c-C-C §11), each with the sweep mutants it
//! kills: `record_at_leaf_edges` (a record for a MapLeaf's first and last
//! LPID; SL05, SL06, SI17, SI18); `recheck_reserve_look` (the post-read
//! re-check's reserve look alone; SS13); `e6_after_map_built` (an E6 after
//! M5 frees a superseded record slot at once; SL09, SI09, SI10, SI12);
//! `null_base_order` (the null base's re-check looks at the reserve before
//! the list; SS18); `damaged_source_slot` (M4's `verify` on a damaged slot;
//! SS26); `get_tail_after_sort` (`get`'s tail after the sort; SI19);
//! `copy_predicate_two_images` (the predicate below `e − 1`; SP01);
//! `full_level_two_root` (a level-2 MapInner with all its children walked;
//! SW01). A-3c-C-C-F2 is the step budget, `m4_budget` (SS12, SS15 and SS25
//! fail where they hung). A-7b-F1-F1: `keep_decided_under_latch`, the order in
//! which E6 decides whether it keeps the old home.
//!
//! A-3c-C-E-F1 (card A-3c-C-G): the map phase's contention-only orders that
//! only a new test-only pause point places (verdict A-3c-C-E §9). Each point
//! is fired through `Pool::fire_wb` alone, so only in a write-back pool and
//! only under `test-hooks`: `null_base_list_look` (SS17: the null base's list
//! look dropped; `MapNullBase`), `e6_listed_under_latch` (SE01: E6's
//! `listed` read before the MapInner's latch; `MapLeafRefLatching`),
//! `root_image_ref_moved` (SG02: `set_image_ref`'s root re-read under its
//! latch dropped; `MapRootLatching`) and `frame_take_before_unpin` (SS07b:
//! M4 (ii)'s take moved out from under the frame's latch, to after `drop(g)`
//! or after `drop(p)`, or dropped; `MapFrameUnlatched`).
//! Each kill is forced by its pause, as A-3c-C-D's variants 20–24 are. Their
//! controllers declare `ReleaseAllOnDrop` first (A-3c-C-D-F1's rule, local to
//! these four tests and to `frame_take_after_latch`): every pause is released
//! when the scope closure returns.
//!
//! Card A-4a-G (follow-up A-3c-C-G-F1; verdict A-3c-C-G's NIT):
//! `MapFrameUnlatched` fires under MapLeaf `i`'s frame's exclusive latch,
//! after M4 (ii)'s take, and `frame_take_before_unpin` reads the list's
//! `taken_to` there, so a take moved past the latch's release (SS07b′) fails
//! it with SS06, SS07 and SS07b. `null_base_list_look` waits for Y's end as
//! an event, with every map-latch park of its fixture's MapLeafs reported, so
//! a first touch that took a map latch fails the test instead of hanging its
//! join.
//!
//! Card A-4a-G-F1 (verdict A-4a-G's F1, the gate's OWN1): the early side of
//! that take. `frame_take_after_latch` holds MapLeaf 1's frame's latch with a
//! first touch paused at its draw, and reads `taken_to` at the checkpoint's
//! queueing on that latch (`LatchQueued`), where M4 (ii) has pinned the frame
//! and holds no latch of it: 1, so a take made before the latch fails it.

mod buf_support;
mod wb_support;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::thread;

use buf_support::{Event, EventLog, NO_FRAME, NO_KEY, Pauser, SPOIL, spawn};
use nucleus_store::StoreError;
use nucleus_store::buf::{
    EvictOutcome, FrameId, Hold, Hook, HookPoint, ImageKey, ImageMapRoot, PageKey, Pool, SlotHook,
    SlotUse,
};
use nucleus_store::latch::Holders;
use nucleus_store::map::MapGeometry;
use nucleus_store::meta::Ref;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::{
    EpochOracle, ImageRead, ckpt_fixture, first_touch, s1_checkpoint, s2_check, s2_read_image,
    s3_touch_leaves, slot_taken,
};
use wb_support::drive::{
    evict, evict_out, s1_flip, s3_make_mapleaf, s3_new_page, s3_touch, slot_bytes,
};
use wb_support::file::WbFile;
use wb_support::oracle::{Use, WbOracle};
use wb_support::{H_MIN_TEST, PS, frame_of, min_f, pin, said, wb_pool};

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of a MapLeaf.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// The page size of every fixture, as a `u64`.
const PS64: u64 = PS as u64;

/// The map's geometry as every fixture builds it: fanout 4 at `PS`.
fn geom() -> Result<MapGeometry, String> {
    MapGeometry::with_fanout(usize::try_from(PS).map_err(|_| "PS past usize")?, 4)
        .map_err(|e| format!("the geometry: {e}"))
}

/// The oracle of a `ckpt_fixture(lpids, dirty_pages, dirty_mapleafs, false)`
/// state at its flip (image 1), written from the fixture's card (A-3c-C-B,
/// Work 8): pages `1..=lpids` carry `0x10 + x % 0x30`, each dirty page
/// `0x80 + x % 0x40`, and the page `4i + 1` of each dirty MapLeaf `0x40 + i`.
fn fixture_oracle(
    lpids: u64,
    dirty_pages: &[u64],
    dirty_mapleafs: &[u64],
) -> Result<EpochOracle, String> {
    let byte = |v: u64| u8::try_from(v).map_err(|_| format!("no marker byte for {v}"));
    let mut oracle = EpochOracle::new();
    for x in 1..=lpids {
        oracle.wrote(x, byte(0x10 + x % 0x30)?);
    }
    for &x in dirty_pages {
        oracle.wrote(x, byte(0x80 + x % 0x40)?);
    }
    for &i in dirty_mapleafs {
        oracle.wrote(4 * i + 1, byte(0x40 + i)?);
    }
    oracle.flip();
    Ok(oracle)
}

/// A joined thread's answer: a panic of its own is an error of the test.
fn joined<T>(r: Result<T, Box<dyn std::any::Any + Send>>) -> Result<T, String> {
    r.map_err(|_| "a thread panicked".to_string())
}

/// Whether `e` is `Arrived(point, key)`.
fn arrived(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Arrived(p, k, _) if *p == point && *k == key)
}

/// Whether `e` is `Seen(point, key)`: a reported firing, of a thread that
/// went on.
fn seen(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Seen(p, k, _) if *p == point && *k == key)
}

/// Read image `k` back through S2 and compare it with the oracle: the
/// mapped set, every marker, the root's level, and every slot referenced
/// `Used`.
fn check_image(
    file: &WbFile,
    root: ImageMapRoot,
    oracle: &EpochOracle,
    k: u32,
    pool: &Pool<WbFile, StdPrimitives>,
    level: u8,
) -> Result<ImageRead, String> {
    let read = s2_read_image(file, root, &geom()?)?;
    s2_check(&read, root, oracle, k, pool, level)?;
    Ok(read)
}

/// The slot the last write of the page of kind `kind` and id `id` went to,
/// as the file's write log shows it, and that write's header epoch.
fn last_write(file: &WbFile, kind: u8, id: u64) -> Option<(u64, u32)> {
    file.writes()
        .into_iter()
        .rev()
        .find(|w| w.kind == kind && w.id == id)
        .map(|w| (w.offset / PS64, w.epoch))
}

/// A page made (`s3_new_page`, so LPID `x`, the next free), its pin dropped,
/// and evicted.
fn made_and_evicted(pool: &Pool<WbFile, StdPrimitives>, x: u64, marker: u8) -> Result<(), String> {
    let (got, p) = s3_new_page(pool, marker).map_err(said)?;
    if got != x {
        return Err(format!("the page made is LPID {got}, not {x}"));
    }
    drop(p);
    evict_out(pool, lpid(x)).map_err(said)
}

/// A page `x` pinned, touched with `marker` and evicted, which sets its
/// entry in its MapLeaf.
fn touched_and_evicted(
    pool: &Pool<WbFile, StdPrimitives>,
    x: u64,
    marker: u8,
) -> Result<(), String> {
    let p = pin(pool, lpid(x), &Hold::nothing()).map_err(said)?;
    s3_touch(pool, &p, marker).map_err(said)?;
    drop(p);
    evict_out(pool, lpid(x)).map_err(said)
}

/// Whether `r` is the map phase's refusal or another's: `Invalid` of class
/// `InternalError`.
fn is_internal<T>(r: &Result<T, StoreError>) -> bool {
    matches!(r, Err(StoreError::Invalid(_) | StoreError::Internal(_)))
        && r.as_ref().err().map(|e| e.sqlstate()) == Some(Sqlstate::InternalError)
}

/// Whether the map phase released `slot`, which the list recorded for
/// MapLeaf `i` and the map phase rewrote (card A-3c-C-C, Work 6's M5): after
/// the checkpoint the slot is `Free`, or a write of the map phase later than
/// its write of MapLeaf `i`'s page landed on it, since `alloc` takes the
/// lowest free slot (§4.5) and only a released slot can be taken there.
fn released(
    pool: &Pool<WbFile, StdPrimitives>,
    file: &WbFile,
    slot: u64,
    i: u64,
) -> Result<bool, String> {
    if pool.slot_use(slot).map_err(said)? == SlotUse::Free {
        return Ok(true);
    }
    let writes = file.writes();
    let at = writes
        .iter()
        .rposition(|w| w.kind == 6 && w.id == i)
        .ok_or_else(|| format!("MapLeaf {i}'s page was never written"))?;
    Ok(writes[at + 1..].iter().any(|w| w.offset / PS64 == slot))
}

/// Whether MapLeaf `i`'s current home is still `slot`, holding the page its
/// ref names (§3.3, through the file's bytes and never the pool; S-STORE
/// §15 I-CKPT-AT-T's MAP-HOME-SLOT-REUSED: "the reload reads a reused slot
/// and fails its CRC check with XX001"): a home the map phase freed is taken
/// by its next write, since `alloc` takes the lowest free slot (§4.5), so
/// `slot_use` alone cannot tell a kept home from a reused one. Mutant
/// MAP-HOME-SLOT-FREED.
fn home_intact(
    file: &WbFile,
    pool: &Pool<WbFile, StdPrimitives>,
    i: u64,
    slot: u64,
) -> Result<(), String> {
    let r = pool.latch_leaf_parent(i).map_err(said)?.leaf_ref();
    if r.slot != slot {
        return Err(format!(
            "MapLeaf {i}'s current home is slot {}, not {slot}",
            r.slot
        ));
    }
    let bytes = slot_bytes(file, slot)?;
    let id = nucleus_store::map::position_id(nucleus_store::map::Radix::Map, 0, i).map_err(said)?;
    if nucleus_store::page::verify(&bytes, &r, id).is_err() {
        return Err(format!(
            "slot {slot}, MapLeaf {i}'s current home, no longer holds the page its ref names"
        ));
    }
    Ok(())
}

/// How many source looks one MapLeaf's M4 may make in one checkpoint
/// (A-3c-C-C-F2; S-STORE §15 "The step budget"): a count, never a clock. A
/// correct M4 leaves a MapLeaf after at most four (a frame at `k+1`, the
/// copy looked for again, the frame again, a slot), and each further restart
/// of its loop is an event another thread made, which a test places or does
/// without. A build whose loop restarts on nothing looks for its source
/// without end, and a controller that waits on an event would wait for none:
/// past the budget the hook fails the test instead.
const M4_BUDGET: usize = 8;

/// The M4 step budget around `inner` (A-3c-C-C-F2; the model is A-3b-0's
/// `hook_sweep_budget`): every firing reaches `inner`, and once one
/// MapLeaf's M4 has fired `MapSourceFrame` or `MapSourceSlot` more than
/// [`M4_BUDGET`] times, the hook panics, which fails the test. Both points
/// fire holding nothing (no latch and no mutex of the pool), so the panic
/// leaves nothing held; a checkpoint thread that panics there is joined by
/// its controller. Every hook this file installs is wrapped in it.
fn m4_budget(inner: Hook) -> Hook {
    let looks: Arc<Mutex<HashMap<PageKey, usize>>> = Arc::default();
    Arc::new(move |point, key, frame| {
        if matches!(point, HookPoint::MapSourceFrame | HookPoint::MapSourceSlot) {
            let mut looks = looks.lock().unwrap_or_else(PoisonError::into_inner);
            let n = looks.entry(key).or_default();
            *n += 1;
            assert!(
                *n <= M4_BUDGET,
                "M4 of {key:?} made {n} source looks in one checkpoint, past the step budget of \
                 {M4_BUDGET}: its loop restarts on nothing another thread did"
            );
        }
        inner(point, key, frame);
    })
}

/// S3's checkpoint ([`s1_checkpoint`]) under the M4 step budget, for a test
/// whose checkpoint runs on the test's own thread (A-3c-C-C-F2). A test
/// whose checkpoint runs on a thread of its own installs
/// `m4_budget(pz.hook())` instead, so that the thread's pauses stay.
fn checkpoint(pool: &Pool<WbFile, StdPrimitives>) -> Result<ImageMapRoot, StoreError> {
    pool.set_hook(Some(m4_budget(Arc::new(|_, _, _| {}))));
    let root = s1_checkpoint(pool);
    pool.set_hook(None);
    root
}

/// 9.1 `map_phase_basic` (card A-3c-C-C, Work 9; S-STORE §13 step 2: "each
/// MapLeaf from its epoch-`k` content with the list's records for its
/// entries applied, and each MapInner from its children's image refs"): two
/// checkpoints over the fixture, each image read back through S2.
#[test]
fn map_phase_basic() {
    map_phase_basic_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `map_phase_basic`'s body.
fn map_phase_basic_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[2, 6], &[1], false)?;
    s3_touch_leaves(&pool, &[0, 1]).map_err(said)?;
    let mut oracle = fixture_oracle(31, &[2, 6], &[1])?;
    let root = checkpoint(&pool).map_err(said)?;
    check_image(&file, root, &oracle, 1, &pool, 2)?;
    // Page 3 in epoch 2, under MapLeaf 0.
    touched_and_evicted(&pool, 3, 0xC3)?;
    oracle.wrote(3, 0xC3);
    let inner_1_1 = pool.image_ref(1, 1).map_err(said)?;
    if s1_flip(&pool).map_err(said)? != 3 {
        return Err("the second flip gave an epoch other than 3".into());
    }
    oracle.flip();
    s3_touch_leaves(&pool, &[0]).map_err(said)?;
    let root = checkpoint(&pool).map_err(said)?;
    check_image(&file, root, &oracle, 2, &pool, 2)?;
    // MapLeafs 4..7 are unchanged since image 1, so the MapInner above them
    // is not written and "keeps its image ref, which image `k` names too".
    if pool.image_ref(1, 1).map_err(said)? != inner_1_1 {
        return Err("the MapInner at (1, 1) was rewritten with no child written".into());
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// 9.2 `image_refs_set` (card A-3c-C-C, Work 9; S-STORE §4.1: "Only step 2's
/// map phase sets an image ref, for a page once it has written it for image
/// `k`"; §13 step 2: "A MapLeaf's current ref and its image ref differ once
/// the map phase has written the MapLeaf, since that write never becomes its
/// current home"). Mutant IMAGE-REF-UNSET.
#[test]
fn image_refs_set() {
    image_refs_set_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `image_refs_set`'s body.
fn image_refs_set_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[2, 6], &[1], false)?;
    s3_touch_leaves(&pool, &[0, 1]).map_err(said)?;
    let root = checkpoint(&pool).map_err(said)?;
    // Every MapLeaf 0..7 has content epoch 1, so the map phase wrote each.
    for i in 0..8u64 {
        let (slot, epoch) =
            last_write(&file, 6, i).ok_or_else(|| format!("MapLeaf {i} unwritten"))?;
        let image = pool.image_ref(0, i).map_err(said)?;
        if image.slot == 0 || (image.slot, image.epoch) != (slot, epoch) {
            return Err(format!(
                "MapLeaf {i}'s image ref is {image:?}, not the slot {slot} the map phase wrote \
                 at epoch {epoch}"
            ));
        }
        let current = pool.latch_leaf_parent(i).map_err(said)?.leaf_ref();
        if current.slot == image.slot {
            return Err(format!(
                "MapLeaf {i}'s current ref names the image's slot: the map phase made a slot a \
                 current home (S-STORE §13 step 2)"
            ));
        }
    }
    for (level, index) in [(1u8, 0u64), (1, 1), (2, 0)] {
        let id = (u64::from(level) << 56) | index;
        let (slot, epoch) = last_write(&file, 7, id)
            .ok_or_else(|| format!("the MapInner at ({level}, {index}) unwritten"))?;
        let image = pool.image_ref(level, index).map_err(said)?;
        if (image.slot, image.epoch) != (slot, epoch) {
            return Err(format!(
                "the MapInner at ({level}, {index}) has image ref {image:?}, not slot {slot} at \
                 epoch {epoch}"
            ));
        }
    }
    // Pages that do not exist, or that no map phase wrote, have none.
    for (level, index) in [(0u8, 8u64), (1, 2), (2, 1), (3, 0)] {
        let image = pool.image_ref(level, index).map_err(said)?;
        if !image.is_null() {
            return Err(format!(
                "the map page at ({level}, {index}) has image ref {image:?}, not none"
            ));
        }
    }
    let root_image = pool.image_ref(2, 0).map_err(said)?;
    if root.root.is_null() || root.root != root_image || root.level != 2 || root.image != 1 {
        return Err(format!(
            "the root is {root:?}, not image 1's at level 2 equal to image_ref(2, 0) {root_image:?}"
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// 9.3 `taken_rules` (card A-3c-C-C, Work 9; S-STORE §5.6 "When it copies":
/// "A MapLeaf whose content epoch is `e − 1` is copied at its first mutation
/// in epoch `e`, ... unless the map phase has taken that content for image
/// `e − 1`"; §13 step 2: "A map page whose epoch-`k` content it has taken
/// counts as written for image `k`"). Mutants TAKEN-NEVER,
/// COPY-CLEAN-MAPLEAF, E2-TAKEN-RECORDED.
#[test]
fn taken_rules() {
    taken_rules_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `taken_rules`'s body: four fixtures.
fn taken_rules_case() -> Result<(), String> {
    let needs = |pool: &Pool<WbFile, StdPrimitives>, key: PageKey| -> Result<bool, String> {
        let p = pin(pool, key, &Hold::nothing()).map_err(said)?;
        let g = p.latch_exclusive().map_err(said)?;
        pool.needs_epoch_copy(&g).map_err(said)
    };
    // (0) MapLeaf 0 clean at content epoch 1 after the flip: no copy is
    // needed, its home holding the content (card A-7b-F1). Mutant
    // COPY-CLEAN-MAPLEAF.
    {
        let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
        if needs(&pool, mapleaf(0))? {
            return Err("a clean MapLeaf at content epoch e − 1 needs a copy".into());
        }
    }
    // (1) MapLeaf 0 dirty at content epoch 1 after the flip: the copy is
    // needed, and the eviction that sets an entry in it makes it (card
    // A-7a, Work 3: the entry set goes through `Pool::write_guard`, where the
    // touch check used to refuse the eviction and poison the store). The
    // eviction goes on, the store stays unmarked, MapLeaf 0's copy is in the
    // reserve at content epoch 1, and MapLeaf 0 is then dirty at content
    // epoch 2 and needs no copy. Mutants WRITE-GUARD-SKIP-MAP and
    // COPY-SKIPPED (no copy: `reserve_find` answers `None`).
    {
        let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[0], false)?;
        if !needs(&pool, mapleaf(0))? {
            return Err("a dirty MapLeaf at content epoch e − 1 needs no copy".into());
        }
        {
            let p = pin(&pool, lpid(1), &Hold::nothing()).map_err(said)?;
            s3_touch(&pool, &p, 0x24).map_err(said)?;
        }
        if !matches!(
            evict(&pool, lpid(1)).map_err(said)?,
            EvictOutcome::Obtained(_)
        ) {
            return Err("the eviction under the untaken MapLeaf did not go on".into());
        }
        if pool.poison().class().is_some() {
            return Err("the store is poisoned".into());
        }
        let i = pool
            .reserve_find(ImageKey::map(0, 0))
            .map_err(said)?
            .ok_or("the eviction set no epoch copy of MapLeaf 0 in the reserve")?;
        let got = pool.reserve_slot(i).map_err(said)?;
        if !matches!(
            got,
            nucleus_store::buf::ReserveSlotInfo::Copy {
                content_epoch: 1,
                ..
            }
        ) {
            return Err(format!(
                "reserve slot {i} holds {got:?}, not MapLeaf 0's copy at content epoch 1"
            ));
        }
        {
            let p = pin(&pool, mapleaf(0), &Hold::nothing()).map_err(said)?;
            let g = p.latch_exclusive().map_err(said)?;
            if !g.is_dirty() || g.content_epoch() != 2 {
                return Err(format!(
                    "after the eviction MapLeaf 0 is dirty {} at content epoch {}",
                    g.is_dirty(),
                    g.content_epoch()
                ));
            }
        }
        if needs(&pool, mapleaf(0))? {
            return Err("MapLeaf 0 needs a copy after the eviction mutated it".into());
        }
    }
    // (2) After a checkpoint the map phase took MapLeaf 0 for image 1: no
    // copy is needed, the eviction goes on, and after a second flip the
    // MapLeaf at content epoch 1 is `e − 2`: no copy either. It stays dirty
    // in its frame throughout.
    {
        let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[0], false)?;
        checkpoint(&pool).map_err(said)?;
        if needs(&pool, mapleaf(0))? {
            return Err("MapLeaf 0 needs a copy after the map phase took it".into());
        }
        if s1_flip(&pool).map_err(said)? != 3 {
            return Err("the second flip gave an epoch other than 3".into());
        }
        if needs(&pool, mapleaf(0))? {
            return Err("a MapLeaf at content epoch e − 2 needs a copy".into());
        }
        {
            let p = pin(&pool, lpid(1), &Hold::nothing()).map_err(said)?;
            s3_touch(&pool, &p, 0x24).map_err(said)?;
        }
        if !matches!(
            evict(&pool, lpid(1)).map_err(said)?,
            EvictOutcome::Obtained(_)
        ) {
            return Err("the eviction under the taken MapLeaf did not go on".into());
        }
        if pool.poison().class().is_some() {
            return Err("the store is poisoned".into());
        }
    }
    // (3) A MapLeaf the map phase wrote from its frame stays dirty at content
    // epoch 1; its eviction in epoch 2 is an ordinary one, with no record
    // and no list open (E2′'s `taken` case).
    {
        let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[0], false)?;
        checkpoint(&pool).map_err(said)?;
        let info = pool.image_map_info().map_err(said)?;
        if info.last_built != Some(1) {
            return Err(format!("last_built is {:?}, not image 1", info.last_built));
        }
        let out = evict(&pool, mapleaf(0)).map_err(said)?;
        if !matches!(out, EvictOutcome::Obtained(_)) {
            return Err(format!("the eviction gave {out:?}"));
        }
        let list = pool.image_list_info().map_err(said)?;
        if (list.image, list.records) != (None, 0) {
            return Err(format!("the eviction left a record: {list:?}"));
        }
        if pool.poison().class().is_some() {
            return Err("the store is poisoned".into());
        }
    }
    Ok(())
}

/// 9.4 `taken_after_read` (card A-3c-C-C, Work 9; S-STORE §13 step 2:
/// "Taking from a slot before reading it would let a writer, finding the
/// MapLeaf taken, mutate it with no copy while its home moves and is freed
/// (§4.4), and image `k` would lose its epoch-`k` content (mutant
/// TAKEN-BEFORE-READ); building from the slot without the re-check would read
/// a home that a write had moved and freed meanwhile, and that a reuse may
/// have overwritten (mutant SLOT-NO-RECHECK)"). Since card A-7b-F1 the home is
/// kept, so its bytes are right either way: that the re-check found the move
/// is judged by the map phase's second read, of the kept home.
#[test]
fn taken_after_read() {
    taken_after_read_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `taken_after_read`'s controller: C is the map phase, paused after it chose
/// MapLeaf 3's current home; X moves that home, which is kept, and writes to
/// every slot that is free.
fn taken_after_read_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    let oracle = fixture_oracle(31, &[], &[])?;
    let pz = Pauser::new();
    let (inner, reads) = (pz.hook(), Arc::new(Mutex::new(0u32)));
    pool.set_hook(Some(m4_budget(Arc::new({
        let reads = Arc::clone(&reads);
        move |point, key, frame| {
            if (point, key) == (HookPoint::MapSourceSlot, mapleaf(3)) {
                *reads.lock().unwrap_or_else(PoisonError::into_inner) += 1;
            }
            inner(point, key, frame);
        }
    }))));
    pz.pause_at(HookPoint::MapSourceSlot, mapleaf(3));
    let (first, kept, r_c) = thread::scope(|s| -> Result<_, String> {
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceSlot, mapleaf(3)) {
            pz.release_all();
            return Ok((first, false, c.join()));
        }
        // C chose MapLeaf 3's current home `h3` under its MapInner's latch
        // and holds nothing.
        let h3 = pool.latch_leaf_parent(3).map_err(said)?.leaf_ref().slot;
        let x = s3_touch_leaves(&pool, &[3])
            .and_then(|()| {
                let p = pin(&pool, lpid(13), &Hold::nothing())?;
                s3_touch(&pool, &p, 0xCD)?;
                drop(p);
                evict_out(&pool, lpid(13))
            })
            .and_then(|()| evict_out(&pool, mapleaf(3)));
        if let Err(e) = x {
            pz.release_all();
            return Err(format!("X's steps: {e:?}"));
        }
        let kept = pool.slot_use(h3).map_err(said)? == SlotUse::Used;
        // New pages made and evicted: none is written at `h3`, which C has
        // yet to read (card A-7b-F1).
        for _ in 0..8u64 {
            let (x, p) = s3_new_page(&pool, 0xD0).map_err(said)?;
            drop(p);
            evict_out(&pool, lpid(x)).map_err(said)?;
            if last_write(&file, 3, x).is_some_and(|(slot, _)| slot == h3) {
                pz.release_all();
                return Err("a new page was written at h3, which C had chosen".into());
            }
        }
        pz.release(HookPoint::MapSourceSlot, mapleaf(3));
        Ok((first, kept, c.join()))
    })?;
    if !arrived(&first, HookPoint::MapSourceSlot, mapleaf(3)) {
        return Err(format!("C's first event was {first:?}"));
    }
    if !kept {
        return Err("h3, MapLeaf 3's home at the flip, was not kept".into());
    }
    let root = joined(r_c)?.map_err(|e| format!("C's checkpoint: {e}"))?;
    let reads = *reads.lock().unwrap_or_else(PoisonError::into_inner);
    if reads != 2 {
        return Err(format!(
            "C chose {reads} slot(s) for MapLeaf 3, not two: its re-check must find that the \
             home had moved, and choose the kept one"
        ));
    }
    check_image(&file, root, &oracle, 1, &pool, 2)?;
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// 9.5 `map_dirty_mapleaf_home` (card A-3c-C-C, Work 9; SF-C8; S-STORE 7.26
/// §13 step 2: "its epoch-`k` home: its current home, if that home's ref
/// carries an epoch at most `k` and the MapLeaf either has no image ref or
/// has one whose epoch is lower than that home's ref's; otherwise its image
/// ref's slot"). Mutant EPOCH-K-HOME-CURRENT.
#[test]
fn map_dirty_mapleaf_home() {
    map_dirty_mapleaf_home_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `map_dirty_mapleaf_home`'s body: `n` 1, `F` 18, fanout 4.
fn map_dirty_mapleaf_home_case() -> Result<(), String> {
    if min_f(1) != 18 {
        return Err("F_min(1) is not 18".into());
    }
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST)?;
    let mut oracle = EpochOracle::new();
    // Epoch 1: pages 1 and 2 made and evicted; MapLeaf 0 evicted (home h0,
    // epoch 1, mapping page 1's first home); page 1 touched and evicted, so
    // MapLeaf 0 is dirty again at content epoch 1 with its current home h0.
    made_and_evicted(&pool, 1, 0x11)?;
    oracle.wrote(1, 0x11);
    made_and_evicted(&pool, 2, 0x12)?;
    oracle.wrote(2, 0x12);
    evict_out(&pool, mapleaf(0)).map_err(said)?;
    touched_and_evicted(&pool, 1, 0x91)?;
    oracle.wrote(1, 0x91);
    if s1_flip(&pool).map_err(said)? != 2 {
        return Err("the first flip gave an epoch other than 2".into());
    }
    oracle.flip();
    let root = checkpoint(&pool).map_err(said)?;
    check_image(&file, root, &oracle, 1, &pool, 1)?;
    // Epoch 2: page 2 pinned and touched, and left dirty in the pool. Its
    // adoption by checkpoint 2's data phase mutates MapLeaf 0 at content
    // epoch 1, below `e − 1`, with no copy.
    {
        let p = pin(&pool, lpid(2), &Hold::nothing()).map_err(said)?;
        s3_touch(&pool, &p, 0x92).map_err(said)?;
    }
    oracle.wrote(2, 0x92);
    if s1_flip(&pool).map_err(said)? != 3 {
        return Err("the second flip gave an epoch other than 3".into());
    }
    oracle.flip();
    let root = checkpoint(&pool).map_err(said)?;
    let read = check_image(&file, root, &oracle, 2, &pool, 1)?;
    let want: BTreeMap<u64, u8> = [(1u64, 0x91u8), (2, 0x92)].into_iter().collect();
    if read.markers != want {
        return Err(format!(
            "image 2's markers are {:?}, not {want:?}",
            read.markers
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// 9.6 `mapleaf_home_freed` (card A-3c-C-C, Work 9; S-STORE §4.4's last
/// paragraph: "or an eviction home of a MapLeaf that no image-record list
/// names, whatever epoch its ref carries, since no image names one"): the
/// home a MapLeaf's eviction supersedes is freed at once, as
/// `WbOracle::wrote_mapleaf`, written from that sentence, predicts. Mutant
/// S4-MAPLEAF-NEVER.
#[test]
fn mapleaf_home_freed() {
    mapleaf_home_freed_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `mapleaf_home_freed`'s body.
fn mapleaf_home_freed_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[1], false)?;
    let h1 = pool.latch_leaf_parent(1).map_err(said)?.leaf_ref();
    if h1.epoch != 1 || h1.slot == 0 {
        return Err(format!(
            "MapLeaf 1's home is {h1:?}, not an eviction home at epoch 1"
        ));
    }
    // While image 1 is pending the home would be kept (card A-7b-F1), so the
    // checkpoint comes first. Its map phase moves no home.
    let before = file.writes().len();
    checkpoint(&pool).map_err(said)?;
    let image = before..file.writes().len();
    touched_and_evicted(&pool, 5, 0x95)?;
    if !matches!(
        evict(&pool, mapleaf(1)).map_err(said)?,
        EvictOutcome::Obtained(_)
    ) {
        return Err("MapLeaf 1's eviction did not go on".into());
    }
    if pool.slot_use(h1.slot).map_err(said)? != SlotUse::Free {
        return Err(format!("slot {} is not Free at once", h1.slot));
    }
    // The oracle: every write of the log in turn, the epochs as the headers
    // give them; no home of a MapLeaf here is a record's slot, so each
    // MapLeaf's old home is unlisted.
    let mut oracle = WbOracle::new(PS, 600, 1);
    for (n, w) in file.writes().iter().enumerate() {
        let slot = w.offset / PS64;
        if image.contains(&n) {
            slot_taken(&mut oracle, slot);
            continue;
        }
        while oracle.e != w.epoch {
            oracle.flip();
        }
        match w.kind {
            3 => oracle.wrote(3, w.id, slot, w.epoch),
            6 => oracle.wrote_mapleaf(w.id, slot, w.epoch, false),
            other => return Err(format!("a write of kind {other} in the log")),
        }
    }
    for slot in 3..600u64 {
        let got = pool.slot_use(slot).map_err(said)?;
        let want = oracle.use_of(slot);
        let same = matches!(
            (got, want),
            (SlotUse::Used, Use::Used)
                | (SlotUse::Free, Use::Free)
                | (SlotUse::Reserved, Use::Reserved)
                | (SlotUse::Fixed, Use::Fixed)
        );
        if !same {
            return Err(format!(
                "slot {slot}: the pool says {got:?}, the oracle {want:?}"
            ));
        }
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// 9.7 `listed_home_kept` (card A-3c-C-C, Work 9; S-STORE 7.26 §13 step 2:
/// "A slot the list records for a map page it rewrites leaves §4.4 item 2
/// once the new one is written; it is reusable only if no other reference of
/// §4.4 holds it, since it may be the page's current home"): the home a
/// §5.2 write gave a MapLeaf stays while the list names it, and the map phase
/// releases it once it is no longer the current home. Mutant
/// S4-MAPLEAF-IGNORES-LIST.
#[test]
fn listed_home_kept() {
    listed_home_kept_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `listed_home_kept`'s body.
fn listed_home_kept_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[2], false)?;
    let h2 = pool.latch_leaf_parent(2).map_err(said)?.leaf_ref().slot;
    // The previous-epoch write: its record is pending until E6 sets the ref.
    evict_out(&pool, mapleaf(2)).map_err(said)?;
    let record = pool
        .image_record(ImageKey::map(0, 2))
        .map_err(said)?
        .ok_or("MapLeaf 2's previous-epoch write left no record")?;
    let s1 = record.slot;
    if pool.latch_leaf_parent(2).map_err(said)?.leaf_ref() != record {
        return Err("the record's slot is not MapLeaf 2's current home".into());
    }
    if pool.slot_use(h2).map_err(said)? != SlotUse::Free {
        return Err("h2, unlisted, was not freed".into());
    }
    s3_touch_leaves(&pool, &[2]).map_err(said)?;
    touched_and_evicted(&pool, 9, 0x99)?;
    // The second eviction moves the home; the listed slot stays.
    evict_out(&pool, mapleaf(2)).map_err(said)?;
    if pool.latch_leaf_parent(2).map_err(said)?.leaf_ref().slot == s1 {
        return Err("the second eviction did not move the home".into());
    }
    if pool.slot_use(s1).map_err(said)? != SlotUse::Used {
        return Err("the listed slot was freed before the map phase".into());
    }
    checkpoint(&pool).map_err(said)?;
    if !released(&pool, &file, s1, 2)? {
        return Err("the map phase did not release the record's slot".into());
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// 9.8 `map_frees_rewritten_list_slot` (card A-3c-C-C, Work 9 and mutant 18;
/// S-STORE §13 step 2 and §5.6 "Reserve"): the slot the list recorded for a
/// MapLeaf the map phase rewrote is released, never the MapLeaf's current
/// home; a MapLeaf reloaded clean and changed again adds no second record
/// (card A-7b-F1). Mutants MAP-LIST-SLOT-NOT-FREED, MAP-HOME-SLOT-FREED,
/// COPY-CLEAN-MAPLEAF.
#[test]
fn map_frees_rewritten_list_slot() {
    one_record_case().unwrap_or_else(|e| panic!("one record: {e}"));
    reloaded_record_case().unwrap_or_else(|e| panic!("reloaded: {e}"));
}

/// `map_frees_rewritten_list_slot`, the card's first case.
fn one_record_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4], &[2, 3, 5], false)?;
    // Copies of MapLeaf 3 and pages 1..4, MapLeaf 3's the oldest; MapLeaf 5's
    // first touch claims MapLeaf 3's copy.
    first_touch(&pool, mapleaf(3), 0).map_err(said)?;
    for x in 1..=4u64 {
        first_touch(
            &pool,
            lpid(x),
            u8::try_from(0xA0 + x).map_err(|_| "marker")?,
        )
        .map_err(said)?;
    }
    first_touch(&pool, mapleaf(5), 0).map_err(said)?;
    let s_m = pool
        .image_record(ImageKey::map(0, 3))
        .map_err(said)?
        .ok_or("the claim of MapLeaf 3's copy left no record")?
        .slot;
    // MapLeaf 2's previous-epoch write: its record's slot is its home.
    evict_out(&pool, mapleaf(2)).map_err(said)?;
    let s2 = pool
        .image_record(ImageKey::map(0, 2))
        .map_err(said)?
        .ok_or("MapLeaf 2's previous-epoch write left no record")?
        .slot;
    if pool.latch_leaf_parent(2).map_err(said)?.leaf_ref().slot != s2 {
        return Err("MapLeaf 2's record does not name its current home".into());
    }
    checkpoint(&pool).map_err(said)?;
    if !released(&pool, &file, s_m, 3)? {
        return Err("the record slot of the rewritten MapLeaf 3 was not released".into());
    }
    if pool.slot_use(s2).map_err(said)? != SlotUse::Used {
        return Err("MapLeaf 2's current home was freed".into());
    }
    // ... and it is still MapLeaf 2's home, holding its page.
    home_intact(&file, &pool, 2, s2)?;
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// `map_frees_rewritten_list_slot`'s reload case (card A-7b-F1, in place of
/// the two-record cases, which cannot arise; S-STORE §5.6 "When it copies",
/// §5.7: one record per page): MapLeaf 2 evicted after the flip (record
/// `s_a`, its home), reloaded clean and changed. That makes no copy, so no
/// claim can add a second record. Its next eviction moves the home to `s_b`;
/// the map phase releases `s_a` and leaves `s_b`.
fn reloaded_record_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4], &[2, 3, 5], false)?;
    evict_out(&pool, mapleaf(2)).map_err(said)?;
    let s_a = pool
        .image_record(ImageKey::map(0, 2))
        .map_err(said)?
        .ok_or("MapLeaf 2's previous-epoch write left no record")?
        .slot;
    s3_touch_leaves(&pool, &[2]).map_err(said)?;
    if pool
        .reserve_find(ImageKey::map(0, 2))
        .map_err(said)?
        .is_some()
    {
        return Err("the reloaded, clean MapLeaf 2 was copied".into());
    }
    evict_out(&pool, mapleaf(2)).map_err(said)?;
    let s_b = pool.latch_leaf_parent(2).map_err(said)?.leaf_ref().slot;
    if s_b == s_a
        || pool.image_list_info().map_err(said)?.records != 1
        || pool.slot_use(s_a).map_err(said)? != SlotUse::Used
    {
        return Err("the second eviction did not move the home past the listed slot".into());
    }
    checkpoint(&pool).map_err(said)?;
    if !released(&pool, &file, s_a, 2)? {
        return Err(format!("record slot {s_a} of MapLeaf 2 was not released"));
    }
    home_intact(&file, &pool, 2, s_b)?;
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// 9.9 `root_image_moves` (card A-3c-C-C, Work 9; S-STORE §4.1 "Growth": "A
/// new MapInner has no image ref; checkpoint `k+1` builds a level added in
/// epoch `k+1` from its children's image refs, the old root's among them";
/// I-MAP-GROW's LEVEL-IMAGE-REF-STALE): a new level moves the old root's
/// image ref, and the map phase sets the recorded root's where it lives.
/// Mutants ROOT-IMAGE-NOT-MOVED, GROW-NO-MOVE.
#[test]
fn root_image_moves() {
    root_image_moves_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `root_image_moves`'s body: (a) and (b).
fn root_image_moves_case() -> Result<(), String> {
    // (a) The level is added before checkpoint 1's map phase.
    let mut oracle = fixture_oracle(31, &[], &[])?;
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    {
        let g = pool.gate_shared().map_err(said)?;
        pool.grow_map(16, &g).map_err(said)?;
    }
    let root_level_3 = pool.image_ref(3, 0).map_err(said)?;
    if pool.map_shape().map_err(said)?.root_level != 3 || !root_level_3.is_null() {
        return Err(format!(
            "the new root is not at level 3 with no image ref: {root_level_3:?}"
        ));
    }
    let root = checkpoint(&pool).map_err(said)?;
    let image_2_0 = pool.image_ref(2, 0).map_err(said)?;
    if root.level != 2 || root.root.is_null() || root.root != image_2_0 {
        return Err(format!(
            "image 1's root {root:?} is not image_ref(2, 0) {image_2_0:?} at level 2"
        ));
    }
    if !pool.image_ref(3, 0).map_err(said)?.is_null() {
        return Err("the new root gained an image ref".into());
    }
    oracle.flip();
    if s1_flip(&pool).map_err(said)? != 3 {
        return Err("the second flip gave an epoch other than 3".into());
    }
    let root = checkpoint(&pool).map_err(said)?;
    check_image(&file, root, &oracle, 2, &pool, 3)?;
    if pool.poison().class().is_some() {
        return Err("the store is poisoned (a)".into());
    }
    // (b) The level is added after checkpoint 1, in epoch 2.
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    let root = checkpoint(&pool).map_err(said)?;
    let image1 = root.root;
    {
        let g = pool.gate_shared().map_err(said)?;
        pool.grow_map(16, &g).map_err(said)?;
    }
    let root_level_3 = pool.image_ref(3, 0).map_err(said)?;
    if !root_level_3.is_null() {
        return Err(format!(
            "the new root kept the old root's image ref: {root_level_3:?}"
        ));
    }
    if pool.image_ref(2, 0).map_err(said)? != image1 || image1.is_null() {
        return Err("the old root's image ref did not move into the new root's first ref".into());
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned (b)".into());
    }
    Ok(())
}

/// 9.10 `map_inner_from_image_refs` (card A-3c-C-C, Work 9; S-STORE §13 step
/// 2: "A MapInner is built in such a buffer from its children's image refs
/// (§4.1), never from a level-1 MapInner's current refs: those name its
/// MapLeafs' current homes, and a MapLeaf that an earlier map phase wrote,
/// and whose current home no write of its frame has moved since, has a
/// current home with older entries than its image ref's page"): three
/// epochs, two checkpoints after the first. Mutants INNER-FROM-CURRENT,
/// IMAGE-REF-UNSET.
#[test]
fn map_inner_from_image_refs() {
    map_inner_from_image_refs_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `map_inner_from_image_refs`'s body: `n` 1, `F` 18, fanout 4; X = page 1
/// under M = MapLeaf 0, Y = page 5 under N = MapLeaf 1, P = MapInner (1, 0).
fn map_inner_from_image_refs_case() -> Result<(), String> {
    if min_f(1) != 18 {
        return Err("F_min(1) is not 18".into());
    }
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST)?;
    let mut oracle = EpochOracle::new();
    // Epoch 1: pages 1..5 made and evicted (X is 1, under M; Y is 5, under
    // N), both MapLeafs evicted.
    for x in 1..=5u64 {
        let m = u8::try_from(0x10 + x).map_err(|_| "marker")?;
        made_and_evicted(&pool, x, m)?;
        oracle.wrote(x, m);
    }
    evict_out(&pool, mapleaf(0)).map_err(said)?;
    evict_out(&pool, mapleaf(1)).map_err(said)?;
    if s1_flip(&pool).map_err(said)? != 2 {
        return Err("the first flip gave an epoch other than 2".into());
    }
    oracle.flip();
    let root = checkpoint(&pool).map_err(said)?;
    check_image(&file, root, &oracle, 1, &pool, 1)?;
    // Epoch 2: M pinned and dropped, then evicted clean; X touched and
    // evicted, which loads M again and mutates it, taken by image 1, with no
    // copy.
    drop(pin(&pool, mapleaf(0), &Hold::nothing()).map_err(said)?);
    evict_out(&pool, mapleaf(0)).map_err(said)?;
    touched_and_evicted(&pool, 1, 0xA1)?;
    oracle.wrote(1, 0xA1);
    if s1_flip(&pool).map_err(said)? != 3 {
        return Err("the second flip gave an epoch other than 3".into());
    }
    oracle.flip();
    let root = checkpoint(&pool).map_err(said)?;
    check_image(&file, root, &oracle, 2, &pool, 1)?;
    let m_image = pool.image_ref(0, 0).map_err(said)?;
    // Epoch 3: M stays resident and unchanged; Y touched and evicted.
    touched_and_evicted(&pool, 5, 0xB5)?;
    oracle.wrote(5, 0xB5);
    if s1_flip(&pool).map_err(said)? != 4 {
        return Err("the third flip gave an epoch other than 4".into());
    }
    oracle.flip();
    let root = checkpoint(&pool).map_err(said)?;
    let read = check_image(&file, root, &oracle, 3, &pool, 1)?;
    // "image 3 writes N and P, not M": M's content epoch is below `k` and no
    // record names an entry of it, so it is not written and keeps its image
    // ref.
    if pool.image_ref(0, 0).map_err(said)? != m_image {
        return Err("M was rewritten by checkpoint 3, which changes nothing it maps".into());
    }
    let got: BTreeMap<u64, u8> = read
        .markers
        .iter()
        .filter(|(x, _)| [1u64, 5].contains(x))
        .map(|(x, m)| (*x, *m))
        .collect();
    let want: BTreeMap<u64, u8> = [(1u64, 0xA1u8), (5, 0xB5)].into_iter().collect();
    if got != want {
        return Err(format!(
            "image 3's markers for X and Y are {got:?}, not {want:?}"
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// 9.11 `map_refuses_after_abandon` (card A-3c-C-C, Work 9; S-STORE §15 S1:
/// "step 2's map phase then builds no later image in that store, refusing
/// with XX000"). Mutant MAP-ABANDON-UNCHECKED.
#[test]
fn map_refuses_after_abandon() {
    map_refuses_after_abandon_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `map_refuses_after_abandon`'s body. Image 1 is built first, so that every
/// map page has an image ref: then two flips with nothing listed abandon
/// image 2, and the refusal of checkpoint 2 is the abandonment's own. A map
/// phase that ignored `abandoned` would find every page keeping its image
/// ref and answer image 1's root as image 2's (mutant
/// MAP-ABANDON-UNCHECKED); on a store whose first image was never built it
/// would stop on a page with no image ref instead, which this cannot tell
/// from the refusal the clause makes.
fn map_refuses_after_abandon_case() -> Result<(), String> {
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    let first = checkpoint(&pool).map_err(said)?;
    if first.image != 1 || first.root.is_null() {
        return Err(format!("image 1 was not built: {first:?}"));
    }
    if s1_flip(&pool).map_err(said)? != 3 {
        return Err("the second flip gave an epoch other than 3".into());
    }
    if pool.image_map_info().map_err(said)?.abandoned {
        return Err("the first flip over a closed list abandoned an image".into());
    }
    if s1_flip(&pool).map_err(said)? != 4 {
        return Err("the third flip gave an epoch other than 4".into());
    }
    if !pool.image_map_info().map_err(said)?.abandoned {
        return Err("the second flip over an open, empty list did not abandon image 2".into());
    }
    let refused = checkpoint(&pool);
    if !matches!(refused, Err(StoreError::Internal(_)))
        || refused.as_ref().err().map(|e| e.sqlstate()) != Some(Sqlstate::InternalError)
    {
        return Err(format!(
            "the checkpoint over an abandoned image gave {refused:?}"
        ));
    }
    if pool.poison().class() != Some(Sqlstate::InternalError) {
        return Err("the refusal did not poison".into());
    }
    Ok(())
}

/// The fixture of `recheck_sees_record` and `recheck_order` (card A-3c-C-C,
/// Work 9.12): `n` 2, `F` 32, fanout 4, `slot_count` 600; pages 1..20 made
/// and evicted, MapLeafs 0..4 evicted, flip, checkpoint (image 1); in epoch
/// 2 pages 1, 5, 9, 13 and 17 (under MapLeafs 0..4) touched and evicted, so
/// each of those MapLeafs is resident and dirty at content epoch 2, which its
/// first touch after the flip copies (card A-7b-F1: only a dirty one), its
/// home and its image ref older; then the flip that opens image 2 (`e` 3).
/// The pool, its file and the oracle.
type RecheckFixture = (Arc<WbFile>, Pool<WbFile, StdPrimitives>, EpochOracle);

fn recheck_fixture() -> Result<RecheckFixture, String> {
    if min_f(2) != 32 {
        return Err("F_min(2) is not 32".into());
    }
    let (file, pool) = wb_pool::<StdPrimitives>(32, 4, 600, 1, H_MIN_TEST)?;
    if pool.reserve_frames().len() != 4 {
        return Err("the reserve is not four frames at F 32 and n 2".into());
    }
    let mut oracle = EpochOracle::new();
    for x in 1..=20u64 {
        made_and_evicted(&pool, x, u8::try_from(0x10 + x).map_err(|_| "marker")?)?;
        oracle.wrote(x, u8::try_from(0x10 + x).map_err(|_| "marker")?);
    }
    for i in 0..5u64 {
        evict_out(&pool, mapleaf(i)).map_err(said)?;
    }
    if s1_flip(&pool).map_err(said)? != 2 {
        return Err("the first flip gave an epoch other than 2".into());
    }
    oracle.flip();
    checkpoint(&pool).map_err(said)?;
    touched_and_evicted(&pool, 1, 0xB1)?;
    oracle.wrote(1, 0xB1);
    for (x, m) in [(5u64, 0xB5u8), (9, 0xB9), (13, 0xBD), (17, 0xC1)] {
        touched_and_evicted(&pool, x, m)?;
        oracle.wrote(x, m);
    }
    if s1_flip(&pool).map_err(said)? != 3 {
        return Err("the second flip gave an epoch other than 3".into());
    }
    oracle.flip();
    Ok((file, pool, oracle))
}

/// X's steps in `recheck_sees_record` and `recheck_order`, run while C is
/// paused: X pins MapLeaf 0, copies it (`s3_touch_leaves(&[0])`: the map
/// phase has not taken it) and evicts it after touching page 2, so its home
/// moves to epoch 3 and the home C will choose is not its current one.
fn recheck_x(pool: &Pool<WbFile, StdPrimitives>) -> Result<(), String> {
    drop(pin(pool, mapleaf(0), &Hold::nothing()).map_err(said)?);
    s3_touch_leaves(pool, &[0]).map_err(said)?;
    touched_and_evicted(pool, 2, 0xC2)?;
    evict_out(pool, mapleaf(0)).map_err(said)
}

/// Y's steps: first touches of MapLeafs 1..4, each at content epoch `e − 1`
/// and untaken, so each copies; the fourth, with the reserve full, claims
/// the oldest copy, MapLeaf 0's.
fn recheck_y(pool: &Pool<WbFile, StdPrimitives>) -> Result<(), String> {
    for i in 1..=4u64 {
        first_touch(pool, mapleaf(i), 0).map_err(said)?;
    }
    Ok(())
}

/// Release every pause C meets on its way to its end, and join nothing: the
/// loop ends at C's `Done`.
fn release_until_c_done(pz: &Pauser) {
    loop {
        match pz.next_event() {
            Event::Done("C") | Event::Disconnected => return,
            Event::Arrived(p, k, _) => pz.release(p, k),
            Event::Done(_) | Event::Seen(..) => {}
        }
    }
}

/// 9.12 `recheck_sees_record` (card A-3c-C-C, Work 9; S-STORE 7.26 §13 step
/// 2: "a re-check that ... does not look at the list ... would miss a record
/// a claim appended meanwhile, and build the MapLeaf from an older page
/// (mutants RECHECK-IGNORES-RECORD ...)"). Y's copies here are MapLeafs':
/// after the data phase no LPID page is dirty, and an LPID's copy predicate
/// is its dirtiness (§5.6), so a MapLeaf at content epoch `e − 1` is what a
/// first touch copies.
#[test]
fn recheck_sees_record() {
    recheck_case(true).unwrap_or_else(|e| panic!("{e}"));
}

/// 9.13 `recheck_order` (card A-3c-C-C, Work 9; S-STORE 7.26 §13 step 2:
/// "or looks at it before the reserve, would miss a record a claim appended
/// meanwhile (mutants ... RECHECK-RECORD-FIRST)"): Y stays paused at
/// `ClaimWritten` through C's choice, and is released at C's `MapRecheckLooked`
/// or at C's `LatchQueued` on the copy's frame, whichever comes first.
#[test]
fn recheck_order() {
    recheck_case(false).unwrap_or_else(|e| panic!("{e}"));
}

/// `recheck_sees_record` (`y_first` true: Y is released once C made its
/// choice, and finishes before C reads) and `recheck_order` (`y_first`
/// false: Y is released at C's first look of its re-check).
fn recheck_case(y_first: bool) -> Result<(), String> {
    let (file, pool, mut oracle) = recheck_fixture()?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapSourceFrame, mapleaf(0));
    let (first, note, r_c, r_y) = thread::scope(|s| -> Result<_, String> {
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(0)) {
            pz.release_all();
            return Ok((first, String::new(), c.join(), Ok(Ok(()))));
        }
        // C has looked for a copy once and holds nothing: X's steps.
        if let Err(e) = recheck_x(&pool) {
            pz.release_all();
            return Err(format!("X's steps: {e}"));
        }
        oracle.wrote(2, 0xC2);
        pz.pause_at(HookPoint::ClaimWritten, mapleaf(0));
        let y = spawn(s, &pz, "Y", || recheck_y(&pool));
        let claimed = pz.next_event();
        if !arrived(&claimed, HookPoint::ClaimWritten, mapleaf(0)) {
            pz.release_all();
            return Ok((
                first,
                format!("Y's first event was {claimed:?}"),
                c.join(),
                y.join(),
            ));
        }
        // Y holds the copy's latch and MapLeaf 4's, before its append: the
        // record is not in the list and the copy is still in the index.
        // C's queueing on the copy's latch is reported: should C go back to
        // the copy instead of choosing a slot (a build that finds it no base,
        // or no image ref), the controller must see it, or C, held on the
        // latch of a copy Y is paused on, waits with the controller for an
        // event that never comes.
        pz.report(HookPoint::LatchQueued, mapleaf(0));
        pz.pause_at(HookPoint::MapSourceSlot, mapleaf(0));
        pz.release(HookPoint::MapSourceFrame, mapleaf(0));
        if y_first {
            // `recheck_sees_record`: C makes its choice (the image ref, its
            // home being at epoch 3) while Y is paused.
            let chose = pz.next_event();
            let queued = seen(&chose, HookPoint::LatchQueued, mapleaf(0));
            if !arrived(&chose, HookPoint::MapSourceSlot, mapleaf(0)) && !queued {
                pz.release_all();
                return Ok((
                    first,
                    format!("C's event after its look was {chose:?}"),
                    c.join(),
                    y.join(),
                ));
            }
            // Y goes on and ends before C reads.
            pz.release(HookPoint::ClaimWritten, mapleaf(0));
            let r_y = y.join();
            let note = if queued {
                "C queued on the copy's latch after its look, choosing no slot"
            } else {
                ""
            };
            pz.release(HookPoint::MapSourceSlot, mapleaf(0));
            release_until_c_done(&pz);
            Ok((first, note.to_string(), c.join(), r_y))
        } else {
            // `recheck_order`: C reads and re-checks while Y is paused. Its
            // choice's pause comes first; then its re-check's first look is
            // the reserve's, which finds Y's copy and sends C back to (i),
            // where it queues on the copy's latch.
            pz.pause_at(HookPoint::MapRecheckLooked, mapleaf(0));
            pz.pause_at(HookPoint::LatchQueued, mapleaf(0));
            let looked = loop {
                let ev = pz.next_event();
                if arrived(&ev, HookPoint::MapSourceSlot, mapleaf(0)) {
                    pz.release(HookPoint::MapSourceSlot, mapleaf(0));
                    continue;
                }
                break ev;
            };
            let at_look = arrived(&looked, HookPoint::MapRecheckLooked, mapleaf(0));
            let queued = arrived(&looked, HookPoint::LatchQueued, mapleaf(0));
            if !at_look && !queued {
                pz.release_all();
                return Ok((
                    first,
                    format!("C's re-check's first look was {looked:?}"),
                    c.join(),
                    y.join(),
                ));
            }
            // Y is released at whichever came first, and ends before C goes
            // on: its record is appended and its index entry removed while C
            // is held at its look or on the copy's latch.
            pz.release(HookPoint::ClaimWritten, mapleaf(0));
            let r_y = y.join();
            pz.release(HookPoint::MapRecheckLooked, mapleaf(0));
            pz.release(HookPoint::LatchQueued, mapleaf(0));
            release_until_c_done(&pz);
            Ok((first, String::new(), c.join(), r_y))
        }
    })?;
    if !note.is_empty() {
        return Err(note);
    }
    if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(0)) {
        return Err(format!("C's first event was {first:?}"));
    }
    joined(r_y)??;
    let root = joined(r_c)?.map_err(|e| format!("C's checkpoint: {e}"))?;
    check_image(&file, root, &oracle, 2, &pool, 2)?;
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// The fixture of `null_base_rechecked`: `ckpt_fixture(31, [], [], false)`,
/// except that MapLeafs 3..7 are not evicted, with a ninth MapLeaf, 8, made in
/// epoch 1 before the flip, which maps nothing. So those six are resident and
/// dirty since their making, at content epoch 1 and with no home: each is
/// copied at its first touch in epoch 2 (card A-7b-F1: only a dirty one), and
/// the sixth finds the reserve full and claims.
fn null_base_fixture() -> Result<(Arc<WbFile>, Pool<WbFile, StdPrimitives>), String> {
    let (file, pool) = wb_pool::<StdPrimitives>(46, 4, 600, 1, H_MIN_TEST)?;
    for x in 1..=31u64 {
        made_and_evicted(
            &pool,
            x,
            u8::try_from(0x10 + x % 0x30).map_err(|_| "marker")?,
        )?;
    }
    for i in 0..=2u64 {
        evict_out(&pool, mapleaf(i)).map_err(said)?;
    }
    s3_make_mapleaf(&pool, 8).map_err(said)?;
    if s1_flip(&pool).map_err(said)? != 2 {
        return Err("the flip gave an epoch other than 2".into());
    }
    Ok((file, pool))
}

/// 9.14 `null_base_rechecked` (card A-3c-C-C, Work 9; S-STORE 7.26 §13 step
/// 2: "A MapLeaf with no base, having neither a record nor such a home nor an
/// image ref, has nothing to read: the map phase makes that re-check in the
/// hold of the latch that chose, and takes the MapLeaf as having no epoch-`k`
/// content only once it passes ... a MapLeaf with no base taken at the choice
/// without that re-check would leave image `k` without the content of a copy
/// being claimed (mutant NULL-BASE-UNCHECKED)").
#[test]
fn null_base_rechecked() {
    null_base_rechecked_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `null_base_rechecked`'s controller: C is paused after its first look for
/// a copy of MapLeaf 3; X moves its home (so the MapLeaf has no base) and Y's
/// claim of its copy is paused before the append; C is released, and Y at
/// C's `LatchQueued` on the copy's frame or at C's having passed MapLeaf 3
/// (a pause at `MapBuilt` of MapLeaf 4), whichever comes first.
fn null_base_rechecked_case() -> Result<(), String> {
    let oracle = fixture_oracle(31, &[], &[])?;
    let (file, pool) = null_base_fixture()?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapSourceFrame, mapleaf(3));
    let (first, note, r_c, r_y) = thread::scope(|s| -> Result<_, String> {
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(3)) {
            pz.release_all();
            return Ok((first, String::new(), c.join(), Ok(Ok(()))));
        }
        // C found no copy of MapLeaf 3 and holds nothing: X copies it and
        // evicts it after touching page 13, which gives it its first home, of
        // epoch 2.
        let h3 = pool.latch_leaf_parent(3).map_err(said)?.leaf_ref();
        s3_touch_leaves(&pool, &[3]).map_err(said)?;
        touched_and_evicted(&pool, 13, 0xCD)?;
        evict_out(&pool, mapleaf(3)).map_err(said)?;
        if !h3.is_null() {
            pz.release_all();
            return Err(format!("MapLeaf 3 had the home {h3:?} at the flip"));
        }
        // Y: MapLeafs 4..7 copied, the reserve full; MapLeaf 8's first touch
        // claims MapLeaf 3's copy, the oldest.
        pz.pause_at(HookPoint::ClaimWritten, mapleaf(3));
        let y = spawn(s, &pz, "Y", || {
            for i in 4..=8u64 {
                first_touch(&pool, mapleaf(i), 0).map_err(said)?;
            }
            Ok::<(), String>(())
        });
        let claimed = pz.next_event();
        if !arrived(&claimed, HookPoint::ClaimWritten, mapleaf(3)) {
            pz.release_all();
            return Ok((
                first,
                format!("Y's first event was {claimed:?}"),
                c.join(),
                y.join(),
            ));
        }
        // Y holds the copy's latch and MapLeaf 8's, before its append.
        pz.pause_at(HookPoint::LatchQueued, mapleaf(3));
        pz.pause_at(HookPoint::MapBuilt, mapleaf(4));
        pz.release(HookPoint::MapSourceFrame, mapleaf(3));
        let next = pz.next_event();
        let queued = arrived(&next, HookPoint::LatchQueued, mapleaf(3));
        let passed = arrived(&next, HookPoint::MapBuilt, mapleaf(4));
        if !queued && !passed {
            pz.release_all();
            return Ok((
                first,
                format!("C's event after its look was {next:?}"),
                c.join(),
                y.join(),
            ));
        }
        // Y is released at whichever came first, and ends before C goes on.
        pz.release(HookPoint::ClaimWritten, mapleaf(3));
        let r_y = y.join();
        pz.release(HookPoint::LatchQueued, mapleaf(3));
        pz.release(HookPoint::MapBuilt, mapleaf(4));
        release_until_c_done(&pz);
        Ok((first, String::new(), c.join(), r_y))
    })?;
    if !note.is_empty() {
        return Err(note);
    }
    if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(3)) {
        return Err(format!("C's first event was {first:?}"));
    }
    joined(r_y)??;
    let root = joined(r_c)?.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    for x in 12..=15u64 {
        if !read.mapped.contains(&x) {
            return Err(format!("image 1 does not map page {x}"));
        }
    }
    if read.markers.get(&13) != Some(&0x1D) {
        return Err(format!(
            "page 13's marker is {:?}, not 0x1D",
            read.markers.get(&13)
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// 9.15 `pending_home_kept` (card A-3c-C-C, Work 9; S-OMICRON-F1; S-STORE
/// 7.26 §13 step 2: "the map phase decides this under the MapInner's latch,
/// which that write takes to set the ref, and frees no such home (mutant
/// PENDING-HOME-FREED)").
#[test]
fn pending_home_kept() {
    pending_home_kept_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `pending_home_kept`'s controller: E is the previous-epoch eviction of
/// MapLeaf 2, held before it sets the ref; C is the checkpoint; then E is
/// released and every free slot is written over.
fn pending_home_kept_case() -> Result<(), String> {
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[2], false)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapLeafRefSetting, mapleaf(2));
    let (first, r_e, r_c, s1) = thread::scope(|s| -> Result<_, String> {
        let e = spawn(s, &pz, "E", || {
            evict(&pool, mapleaf(2)).map(|_| ()).map_err(said)
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapLeafRefSetting, mapleaf(2)) {
            pz.release_all();
            return Ok((first, e.join(), Ok(Err("C did not run".into())), 0));
        }
        // C starts only now, with E parked before it sets the ref.
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        // E's record is appended and pending; E holds the frame's pin and
        // the gate, its latch released, the register left.
        let s1 = pool
            .image_record(ImageKey::map(0, 2))
            .map_err(said)?
            .ok_or("the previous-epoch write appended no record")?
            .slot;
        let in_flight = pool.image_list_info().map_err(said)?.in_flight;
        let r_c = c.join();
        let kept = pool.slot_use(s1).map_err(said)? == SlotUse::Used;
        pz.release(HookPoint::MapLeafRefSetting, mapleaf(2));
        Ok((
            first,
            e.join(),
            r_c,
            if kept && in_flight == 0 { s1 } else { 0 },
        ))
    })?;
    if !arrived(&first, HookPoint::MapLeafRefSetting, mapleaf(2)) {
        return Err(format!("E's first event was {first:?}"));
    }
    joined(r_e)?.map_err(|e| format!("E's eviction: {e}"))?;
    joined(r_c)?.map_err(|e| format!("C's checkpoint: {e}"))?;
    if s1 == 0 {
        return Err("the pending home was not `Used` after C, or the register was not left".into());
    }
    // Allocations until every free slot is written: a count.
    let mut allocs = 0usize;
    while pool.slot_stats().map_err(said)?.free > 0 {
        allocs += 1;
        if allocs > 600 {
            return Err("the free set did not empty in 600 allocations".into());
        }
        let (x, p) = s3_new_page(&pool, 0xEE).map_err(said)?;
        drop(p);
        evict_out(&pool, lpid(x)).map_err(said)?;
    }
    if allocs == 0 {
        return Err(
            "no slot was free after the eviction: nothing could overwrite a freed home".into(),
        );
    }
    // E's own eviction may have left the table without MapLeaf 2's frame;
    // if it did not, the frame is dropped now, clean.
    if pool.frame_of(mapleaf(2)).map_err(said)?.is_some() {
        evict_out(&pool, mapleaf(2)).map_err(said)?;
    }
    // The reload passes `page::verify`: the pin succeeds, through the ref
    // E set, which is the record's slot.
    let current = pool.latch_leaf_parent(2).map_err(said)?.leaf_ref();
    if current.slot != s1 {
        return Err(format!(
            "MapLeaf 2's current home is {current:?}, not the record's slot {s1}"
        ));
    }
    let p = pin(&pool, mapleaf(2), &Hold::nothing()).map_err(|e| format!("the reload: {e}"))?;
    drop(p);
    if pool.poison().class().is_some() {
        return Err(format!(
            "the store is poisoned: {:?}",
            pool.poison().class()
        ));
    }
    Ok(())
}

/// 9.16 `record_after_take_refused` (card A-3c-C-C, Work 9; S-STORE 7.26 §13
/// step 2: "no record for a map page whose content the map phase has taken
/// is appended later, whether or not it has built the page yet, and such an
/// append is an engine invariant violation"; and §13 step 2: "an append for a
/// page other than a map page after it has started is an engine invariant
/// violation"; forged appends, fault injection: no caller makes either).
/// Mutant RECORD-AFTER-TAKE-ACCEPTED (the refusal tests `is_built` only).
/// The pause is between the take and the build: the slot hook fires in the
/// map phase's `alloc` for MapLeaf 0's page, after the take and before
/// `mark_built`, so the forged append meets a MapLeaf taken and not built,
/// which `is_built` alone would let through. The second run forges the
/// record of an LPID page, which the map phase's start refuses.
#[test]
fn record_after_take_refused() {
    record_after_take_refused_case(ImageKey::map(0, 0))
        .unwrap_or_else(|e| panic!("a map page's record: {e}"));
    record_after_take_refused_case(ImageKey::Lpid(7))
        .unwrap_or_else(|e| panic!("an LPID's record: {e}"));
}

/// What C's call answered in `record_after_take_refused`, and what the
/// forged append answered.
struct Forged {
    /// C's checkpoint, which ends on the mark the forged append made.
    c: Result<ImageMapRoot, String>,
    /// The forged append's own answer.
    append: Result<(), StoreError>,
}

/// `record_after_take_refused`'s controller: the forged record is for `key`.
/// C's arrival at its first allocation is an event the slot hook sends
/// (`Done("A")`); should C end before any, its own `Done("C")` ends the wait,
/// so a map phase that allocates nothing fails the test instead of hanging
/// it.
fn record_after_take_refused_case(key: ImageKey) -> Result<(), String> {
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let go_rx = Mutex::new(go_rx);
    let armed = AtomicBool::new(true);
    let at = pz.clone();
    let hook: SlotHook = Arc::new(move |_slot| {
        if !armed.swap(false, Ordering::SeqCst) {
            return;
        }
        at.done("A");
        // Held here, under nothing of the pool, until the test lets go.
        if let Ok(rx) = go_rx.lock() {
            let _ = rx.recv();
        }
    });
    pool.set_slot_hook(Some(hook));
    let Forged {
        c: r_c,
        append: forged,
    } = thread::scope(|s| -> Result<Forged, String> {
        // The data phase writes nothing on this fixture, so the first
        // allocation is the map phase's write of MapLeaf 0.
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let mut at_alloc = false;
        loop {
            match pz.next_event() {
                Event::Done("A") => {
                    at_alloc = true;
                    break;
                }
                Event::Done(_) | Event::Disconnected => break,
                Event::Arrived(..) | Event::Seen(..) => {}
            }
        }
        if !at_alloc {
            let _ = go_tx.send(());
            let r_c = joined(c.join())?;
            return Err(format!(
                "C made no allocation for the forged record to follow: {r_c:?}"
            ));
        }
        let seen = pool.image_map_info().map_err(said)?;
        let forged = pool.image_list_probe().map_err(said)?.append(
            key,
            Ref {
                slot: 3,
                epoch: 1,
                crc: 0,
            },
        );
        let _ = go_tx.send(());
        let r_c = joined(c.join())?;
        if seen.taken_to < 1 || seen.built != (0, 0) {
            return Err(format!(
                "at the alloc C had not taken MapLeaf 0 and built none: {seen:?}"
            ));
        }
        Ok(Forged {
            c: r_c,
            append: forged,
        })
    })?;
    pool.set_slot_hook(None);
    // C's own call ends on the mark the forged append made.
    if r_c.is_ok() {
        return Err("C's checkpoint succeeded after the store was poisoned".into());
    }
    if !is_internal(&forged) {
        return Err(format!("the forged append after the take gave {forged:?}"));
    }
    if pool.poison().class() != Some(Sqlstate::InternalError) {
        return Err(format!(
            "the forged append did not poison: {:?}",
            pool.poison().class()
        ));
    }
    Ok(())
}

/// 9.17 `drain_waits_for_inflight_victim` (card A-3c-C-C, Work 9; amendment
/// RW-1; S-STORE §13 step 2: "then the **map phase**, once the data phase has
/// ended and no write of epoch-`k` content is in flight, whether a claim
/// (§5.6), a §5.2 previous-epoch victim or a data-phase write: it waits on
/// each such write's latched frame, holding no latch, so the list is
/// complete when it starts, and an append for a page other than a map page
/// after it has started is an engine invariant violation"). The in-flight
/// register is a line of entries that a leaving write empties in place and a
/// registration fills at the first empty one, so of two writes in flight
/// whose first-registered one ends first, the second sits past a hole.
/// P1, the hole: two registrations, the first leaves, and the drain waits on
/// the second alone, `MapDrainWait` firing once. P2, the victim: two §5.2
/// previous-epoch evictions after the flip, A and B, both held at
/// `VictimWritten`; A is released and ends, and the checkpoint C must wait
/// on B's frame, B's append is accepted, and S2's read-back of image 1 gives
/// page 6 its post-flip marker (`0x86`, not `0x16`, the pre-flip home D1
/// passed over). Mutants DRAIN-STOPS-AT-HOLE (C never waits, and builds
/// image 1 without B's write), STARTED-BEFORE-DRAIN (C waits, and B's append
/// is then refused, XX000).
#[test]
fn drain_waits_for_inflight_victim() {
    drain_hole_case().unwrap_or_else(|e| panic!("P1, the hole: {e}"));
    drain_victim_case().unwrap_or_else(|e| panic!("P2, the victim: {e}"));
}

/// P1, the hole: two frames are registered and the first leaves before the
/// checkpoint, so the register's copy reads `[None, Some(f), ..]`. A drain
/// that ends at the first empty entry waits on nothing; it must reach the
/// second entry and wait on that frame alone.
fn drain_hole_case() -> Result<(), String> {
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    {
        let probe = pool.image_list_probe().map_err(said)?;
        probe.register(FrameId(7)).map_err(said)?;
        probe.register(FrameId(8)).map_err(said)?;
        probe.deregister(FrameId(7)).map_err(said)?;
    }
    let log = EventLog::new();
    pool.set_hook(Some(m4_budget(log.hook())));
    let r = s1_checkpoint(&pool);
    pool.set_hook(None);
    let waits: Vec<(PageKey, FrameId)> = log
        .all()
        .into_iter()
        .filter(|(p, _, _)| *p == HookPoint::MapDrainWait)
        .map(|(_, k, f)| (k, f))
        .collect();
    let root = r.map_err(|e| format!("the checkpoint over the holed register: {e}"))?;
    if (root.image, root.level) != (1, 2) || root.root.is_null() {
        return Err(format!("image 1's root is {root:?}"));
    }
    if waits != [(NO_KEY, FrameId(8))] {
        return Err(format!(
            "the drain waited on {waits:?}: not once, on frame 8 past the hole"
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// What `drain_victim_case`'s controller recorded: each party's first event,
/// the register's count when C started, C's reported events until it ended,
/// and the three calls' answers.
struct Drained {
    /// A's arrival at `VictimWritten`.
    first: Event,
    /// B's arrival at `VictimWritten`.
    second: Event,
    /// The event after A's release: A's end.
    third: Event,
    /// The writes in the register once A ended, before C started.
    in_flight: u32,
    /// C's reported events, in order, until it ended.
    events: Vec<Event>,
    /// A's eviction.
    r_a: Result<(), StoreError>,
    /// B's eviction.
    r_b: Result<(), StoreError>,
    /// C's checkpoint.
    r_c: Result<ImageMapRoot, StoreError>,
}

/// P2, the victim: the gate's probe on the unmodified tip, as a test. A and
/// B are the previous-epoch evictions of pages 2 and 6, registered in that
/// order (entry 0 and entry 1), each held at `VictimWritten` with its
/// victim's latch. A is released and ends before C starts, so entry 0 is the
/// hole before B's. C's first event after `MapPhaseStarted` must be
/// `MapDrainWait` on B's frame, and the next one its queueing on that
/// frame's latch; only then is B released, its append is accepted, and the
/// image is read back through S2. A drain that stops at the hole lets C
/// end at once (DRAIN-STOPS-AT-HOLE); a drain that pins B's frame without
/// latching it queues on nothing and goes on (the sweep's SM04); a phase
/// started before the drain refuses B's append and poisons
/// (STARTED-BEFORE-DRAIN).
fn drain_victim_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[2, 6], &[], false)?;
    s3_touch_leaves(&pool, &[0, 1]).map_err(said)?;
    let oracle = fixture_oracle(31, &[2, 6], &[])?;
    let f_b = frame_of(&pool, lpid(6)).map_err(said)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::VictimWritten, lpid(2));
    pz.pause_at(HookPoint::VictimWritten, lpid(6));
    pz.report(HookPoint::MapPhaseStarted, NO_KEY);
    pz.report(HookPoint::MapDrainWait, NO_KEY);
    pz.report(HookPoint::LatchQueued, lpid(6));
    let run = thread::scope(|s| -> Result<Drained, String> {
        // Whatever comes, the parties are released and joined before the
        // controller answers.
        let no_c = || Err(StoreError::Invalid("C did not run".into()));
        let a = spawn(s, &pz, "A", || evict(&pool, lpid(2)).map(|_| ()));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::VictimWritten, lpid(2)) {
            pz.release_all();
            return Ok(Drained {
                first,
                second: Event::Disconnected,
                third: Event::Disconnected,
                in_flight: 0,
                events: Vec::new(),
                r_a: joined(a.join())?,
                r_b: Ok(()),
                r_c: no_c(),
            });
        }
        let b = spawn(s, &pz, "B", || evict(&pool, lpid(6)).map(|_| ()));
        let second = pz.next_event();
        if !arrived(&second, HookPoint::VictimWritten, lpid(6)) {
            pz.release_all();
            return Ok(Drained {
                first,
                second,
                third: Event::Disconnected,
                in_flight: 0,
                events: Vec::new(),
                r_a: joined(a.join())?,
                r_b: joined(b.join())?,
                r_c: no_c(),
            });
        }
        // Both are registered and held. A is released and ends: its entry
        // becomes the hole before B's.
        pz.release(HookPoint::VictimWritten, lpid(2));
        let third = pz.next_event();
        if third != Event::Done("A") {
            pz.release_all();
            return Ok(Drained {
                first,
                second,
                third,
                in_flight: 0,
                events: Vec::new(),
                r_a: joined(a.join())?,
                r_b: joined(b.join())?,
                r_c: no_c(),
            });
        }
        let in_flight = pool.image_list_info().map_err(said)?.in_flight;
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool));
        // C's events until it ends. B is released only once C is queued on
        // B's frame's latch: the drain "waits on each such write's latched
        // frame", and the queueing is the wait. A drain that only pins the
        // frame queues on nothing and goes on; released at the drain's
        // report, B would race that drain's start, so the wait is made on
        // the queueing. Should C end without queueing, `Done("C")` ends the
        // loop (B is released after it) and the test fails after the joins.
        let mut events = Vec::new();
        let mut queued_b = false;
        loop {
            let ev = pz.next_event();
            let end = matches!(ev, Event::Done("C") | Event::Disconnected);
            queued_b |= matches!(
                ev,
                Event::Seen(HookPoint::LatchQueued, k, f) if k == lpid(6) && f == f_b
            );
            events.push(ev);
            if queued_b {
                pz.release(HookPoint::VictimWritten, lpid(6));
            }
            if end {
                break;
            }
        }
        pz.release_all();
        Ok(Drained {
            first,
            second,
            third,
            in_flight,
            events,
            r_a: joined(a.join())?,
            r_b: joined(b.join())?,
            r_c: joined(c.join())?,
        })
    })?;
    let Drained {
        first,
        second,
        third,
        in_flight,
        events,
        r_a,
        r_b,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::VictimWritten, lpid(2)) {
        return Err(format!("A's first event was {first:?}"));
    }
    if !arrived(&second, HookPoint::VictimWritten, lpid(6)) {
        return Err(format!("B's first event was {second:?}"));
    }
    if third != Event::Done("A") {
        return Err(format!(
            "the event after A's release was {third:?}, not A's end"
        ));
    }
    if in_flight != 1 {
        return Err(format!(
            "the register held {in_flight} writes when C started, not B's alone past A's hole"
        ));
    }
    r_a.map_err(|e| format!("A's eviction: {e}"))?;
    let started = Event::Seen(HookPoint::MapPhaseStarted, NO_KEY, NO_FRAME);
    let waiting = Event::Seen(HookPoint::MapDrainWait, NO_KEY, f_b);
    if events.first() != Some(&started) || events.get(1) != Some(&waiting) {
        return Err(format!(
            "C's events were {events:?}: the first after MapPhaseStarted is not MapDrainWait on \
             B's frame {}; the drain did not wait for B's in-flight write",
            f_b.0
        ));
    }
    let waits = events
        .iter()
        .filter(|e| seen(e, HookPoint::MapDrainWait, NO_KEY))
        .count();
    if waits != 1 {
        return Err(format!(
            "MapDrainWait fired {waits} times, not once: {events:?}"
        ));
    }
    // The wait itself: the event after the drain's report is C's queueing
    // on B's frame's latch, which B held.
    let queued = Event::Seen(HookPoint::LatchQueued, lpid(6), f_b);
    if events.get(2) != Some(&queued) {
        return Err(format!(
            "C's event after its drain wait was {:?}, not a queueing on B's frame's latch {}: the \
             drain pinned the frame and went on, waiting for no write",
            events.get(2),
            f_b.0
        ));
    }
    r_b.map_err(|e| format!("B's eviction, in flight at C's drain: {e}"))?;
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    if root.image != 1 {
        return Err(format!("C built image {}, not 1", root.image));
    }
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&6) != Some(&0x86) {
        return Err(format!(
            "image 1 gives page 6 the marker {:?}, not 0x86: B's write is not in the image",
            read.markers.get(&6)
        ));
    }
    if pool.poison().class().is_some() {
        return Err(format!(
            "the store is poisoned: {:?}",
            pool.poison().class()
        ));
    }
    Ok(())
}

/// The epoch-`k` home when the current home is the newer of the two (card
/// A-3c-C-C, Work 6's M4 (v); S-STORE 7.26 §13 step 2: "its current home, if
/// that home's ref carries an epoch at most `k` and the MapLeaf either has no
/// image ref or has one whose epoch is lower than that home's ref's;
/// otherwise its image ref's slot"): the gate's sweep (8), a swapped
/// `cr`/`ir` comparison, would take the image ref's page here. After image 1,
/// page 1 is rewritten and MapLeaf 0 is evicted in epoch 2 before the flip,
/// so at checkpoint 2 its current home carries epoch `k`, its image ref epoch
/// `k − 1`, and no frame, copy or record exists: image 2 takes the current
/// home, and page 1 reads its epoch-2 marker.
#[test]
fn newer_current_home() {
    newer_current_home_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `newer_current_home`'s body.
fn newer_current_home_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    let mut oracle = fixture_oracle(31, &[], &[])?;
    let root = checkpoint(&pool).map_err(said)?;
    check_image(&file, root, &oracle, 1, &pool, 2)?;
    let ir = pool.image_ref(0, 0).map_err(said)?;
    // Epoch 2: page 1 rewritten and evicted, which mutates MapLeaf 0 (taken
    // by image 1: no copy), then MapLeaf 0 evicted: an ordinary write, whose
    // home carries epoch 2.
    touched_and_evicted(&pool, 1, 0xA1)?;
    oracle.wrote(1, 0xA1);
    evict_out(&pool, mapleaf(0)).map_err(said)?;
    let cr = pool.latch_leaf_parent(0).map_err(said)?.leaf_ref();
    if cr.epoch != 2 || ir.epoch != 1 || cr.slot == ir.slot {
        return Err(format!(
            "MapLeaf 0's current home is {cr:?} and its image ref {ir:?}: not epochs 2 and 1"
        ));
    }
    if pool.frame_of(mapleaf(0)).map_err(said)?.is_some() {
        return Err("MapLeaf 0 is resident".into());
    }
    if s1_flip(&pool).map_err(said)? != 3 {
        return Err("the second flip gave an epoch other than 3".into());
    }
    oracle.flip();
    let root = checkpoint(&pool).map_err(said)?;
    let read = check_image(&file, root, &oracle, 2, &pool, 2)?;
    if read.markers.get(&1) != Some(&0xA1) {
        return Err(format!(
            "page 1's marker is {:?}, not 0xA1",
            read.markers.get(&1)
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// The recorded root is written when it has no image ref, though nothing
/// under it is (M3.3: "I has no image ref and (it is the recorded root or
/// `buf[L]` holds a non-null ref)", Notes OP-C4): a store with no page
/// checkpoints to an image whose map is one page, the root, and maps
/// nothing. Without the root's clause the map phase answers "image `k` has
/// no root" and stops a sound store.
#[test]
fn empty_image_root() {
    empty_image_root_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `empty_image_root`'s body.
fn empty_image_root_case() -> Result<(), String> {
    let (file, pool) = wb_pool::<StdPrimitives>(46, 4, 600, 1, H_MIN_TEST)?;
    let mut oracle = EpochOracle::new();
    if s1_flip(&pool).map_err(said)? != 2 {
        return Err("the flip gave an epoch other than 2".into());
    }
    oracle.flip();
    let root = checkpoint(&pool).map_err(said)?;
    let read = check_image(&file, root, &oracle, 1, &pool, 1)?;
    if !read.mapped.is_empty() || read.map_pages != 1 {
        return Err(format!(
            "image 1 maps {:?} with {} map pages",
            read.mapped, read.map_pages
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

// ---- A-3c-C-C-F1: the deterministic gaps of the gate's systematic sweep,
// taken by the rework (verdict A-3c-C-C §11). Each names the sweep mutants
// it kills. ----

/// Whether `r` is `StoreError::Corrupt`, XX001 (§3.3).
fn is_corrupt<T>(r: &Result<T, StoreError>) -> bool {
    matches!(r, Err(StoreError::Corrupt(_)))
        && r.as_ref().err().map(|e| e.sqlstate()) == Some(Sqlstate::DataCorrupted)
}

/// F1 (a): a record for a MapLeaf's first and last LPID is applied and read
/// back through S2 (§13 step 2: "each MapLeaf from its epoch-`k` content
/// with the list's records for its entries applied"). MapLeaf 2 maps LPIDs
/// 8..11; its first and last, 8 and 11, are dirty at the flip, so the data
/// phase writes and lists both, and the map phase applies both records.
/// Every other read-back record of this file's tests is an interior one, so
/// a bound of `lpid_records` moved by one lost nothing. Sweep mutants SL05,
/// SL06, SI17, SI18.
#[test]
fn record_at_leaf_edges() {
    record_at_leaf_edges_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `record_at_leaf_edges`'s body.
fn record_at_leaf_edges_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[8, 11], &[], false)?;
    s3_touch_leaves(&pool, &[2]).map_err(said)?;
    let oracle = fixture_oracle(31, &[8, 11], &[])?;
    let phase = pool.step2_data().map_err(said)?;
    if (phase.written, phase.adopted, phase.copies_written) != (2, 2, 0) {
        return Err(format!(
            "the data phase wrote, adopted and copied {:?}, not pages 8 and 11 and nothing else",
            phase
        ));
    }
    let list = pool.image_list_info().map_err(said)?;
    if (list.image, list.records, list.in_flight) != (Some(1), 2, 0) {
        return Err(format!(
            "the list before the map phase is {list:?}, not image 1's with the two records"
        ));
    }
    // The map phase alone, under the M4 step budget.
    pool.set_hook(Some(m4_budget(Arc::new(|_, _, _| {}))));
    let root = pool.step2_map();
    pool.set_hook(None);
    let root = root.map_err(|e| format!("the map phase: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    let edges = [
        read.markers.get(&8).copied(),
        read.markers.get(&11).copied(),
    ];
    if edges != [Some(0x88), Some(0x8B)] {
        return Err(format!(
            "MapLeaf 2's first and last LPIDs read {edges:?}, not their records' markers 0x88 \
             and 0x8B"
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// F1 (b): the post-read re-check's reserve look alone finds a copy
/// (S-STORE 7.26 §13 step 2: "the reserve before the list, since a claim
/// appends its record before it leaves the index"; the re-check's first
/// look). `recheck_sees_record`'s form with no claim: X copies MapLeaf 0
/// after C's look for a copy, and the copy stays in the reserve, claimed by
/// nobody; C chose MapLeaf 0's image ref, and the re-check's look at the
/// reserve must send C back to (i), so X's copy is MapLeaf 0's source and
/// page 1 reads its epoch-2 marker. A re-check that skips the reserve builds
/// the MapLeaf from the image ref, leaves it unwritten, and leaves the copy
/// in the reserve. Sweep mutant SS13.
#[test]
fn recheck_reserve_look() {
    recheck_reserve_look_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `recheck_reserve_look`'s controller: C paused after its first look for a
/// copy of MapLeaf 0; X's steps; then C runs to its end.
fn recheck_reserve_look_case() -> Result<(), String> {
    let (file, pool, mut oracle) = recheck_fixture()?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapSourceFrame, mapleaf(0));
    let (first, r_c) = thread::scope(|s| -> Result<_, String> {
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(0)) {
            pz.release_all();
            return Ok((first, c.join()));
        }
        // C has looked for a copy once and holds nothing: X's steps. The
        // copy is claimed by no one.
        if let Err(e) = recheck_x(&pool) {
            pz.release_all();
            return Err(format!("X's steps: {e:?}"));
        }
        oracle.wrote(2, 0xC2);
        if pool
            .reserve_find(ImageKey::map(0, 0))
            .map_err(said)?
            .is_none()
        {
            pz.release_all();
            return Err("X's copy of MapLeaf 0 is not in the reserve".into());
        }
        // C's pause is released here; every pause it meets after is released
        // as it arrives, until it ends.
        pz.release(HookPoint::MapSourceFrame, mapleaf(0));
        release_until_c_done(&pz);
        Ok((first, c.join()))
    })?;
    if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(0)) {
        return Err(format!("C's first event was {first:?}"));
    }
    let root = joined(r_c)?.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 2, &pool, 2)?;
    if read.markers.get(&1) != Some(&0xB1) {
        return Err(format!(
            "page 1's marker is {:?}, not 0xB1: C did not take the copy X made after its look",
            read.markers.get(&1)
        ));
    }
    if pool
        .reserve_find(ImageKey::map(0, 0))
        .map_err(said)?
        .is_some()
    {
        return Err("a copy of MapLeaf 0 is left in the reserve after the map phase".into());
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// F1 (c): OP-C3's other order. An E6 that supersedes a record slot after
/// M5 built the MapLeaf frees it at once (§4.4's last paragraph: "an
/// eviction home of a MapLeaf that no image-record list names, whatever
/// epoch its ref carries"; `names` answers "listed" only until the map
/// phase built the MapLeaf). MapLeaf 2's home is the slot of its §5.2
/// record, which E6 made its ref; C's M5 builds MapLeaf 2 and passes that
/// record over, since it is the current home; C is paused at its `MapBuilt`,
/// before the next page's mark, and X's eviction of MapLeaf 2 supersedes the
/// home. The slot must be `Free` at once; a build that drops the mark, or
/// reads it strictly, keeps it until a reopen (a leak). Sweep mutants SL09,
/// SI09, SI10, SI12.
#[test]
fn e6_after_map_built() {
    e6_after_map_built_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `e6_after_map_built`'s controller: E is the previous-epoch eviction of
/// MapLeaf 2; C the checkpoint, paused at M5's `MapBuilt` for MapLeaf 2; X
/// the eviction that supersedes the listed home.
fn e6_after_map_built_case() -> Result<(), String> {
    let mut oracle = fixture_oracle(31, &[], &[2])?;
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[2], false)?;
    // The record, pending until E6 sets the ref: then the slot is MapLeaf
    // 2's current home and the list's record both.
    evict_out(&pool, mapleaf(2)).map_err(said)?;
    let s1 = pool
        .image_record(ImageKey::map(0, 2))
        .map_err(said)?
        .ok_or("the previous-epoch write left no record")?;
    if pool.latch_leaf_parent(2).map_err(said)?.leaf_ref() != s1 {
        return Err("E6 did not make the record's slot MapLeaf 2's home".into());
    }
    // MapLeaf 2 resident, clean at content epoch 1: C's M4 (ii) reads it
    // from its frame.
    drop(pin(&pool, mapleaf(2), &Hold::nothing()).map_err(said)?);
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapBuilt, mapleaf(2));
    let (built, freed, out, r_c) = thread::scope(|s| -> Result<_, String> {
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let built = pz.next_event();
        if !arrived(&built, HookPoint::MapBuilt, mapleaf(2)) {
            pz.release_all();
            return Ok((built, false, Ok(()), c.join()));
        }
        // M5 wrote MapLeaf 2 and marked it built; the record's slot, the
        // current home, was kept. C holds nothing: X mutates the MapLeaf
        // (taken, so `write_guard` makes no copy) and evicts it.
        let x = touched_and_evicted(&pool, 9, 0x99).and_then(|()| match evict(&pool, mapleaf(2)) {
            Ok(EvictOutcome::Obtained(_)) => Ok(()),
            Ok(other) => Err(format!("the eviction gave {other:?}")),
            Err(e) => Err(said(e)),
        });
        if let Err(e) = x {
            pz.release_all();
            return Ok((built, false, Err(e), c.join()));
        }
        oracle.wrote(9, 0x99);
        let freed = pool.slot_use(s1.slot).map_err(said)? == SlotUse::Free;
        // C's pause is released here; every pause it meets after is released
        // as it arrives, until it ends.
        pz.release(HookPoint::MapBuilt, mapleaf(2));
        release_until_c_done(&pz);
        Ok((built, freed, Ok(()), c.join()))
    })?;
    if !arrived(&built, HookPoint::MapBuilt, mapleaf(2)) {
        return Err(format!("C's first event was {built:?}"));
    }
    out?;
    if !freed {
        return Err(format!(
            "slot {}, a record's slot the map phase built MapLeaf 2 over, was kept by the E6 \
             after M5",
            s1.slot
        ));
    }
    let root = joined(r_c)?.map_err(|e| format!("C's checkpoint: {e}"))?;
    if !released(&pool, &file, s1.slot, 2)? {
        return Err("the record's slot is `Used` after the checkpoint".into());
    }
    // Image 1 is whole: page 9 at its epoch-1 marker, not X's epoch-2 one.
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&9) != Some(&0x42) {
        return Err(format!(
            "page 9's marker is {:?}, not 0x42",
            read.markers.get(&9)
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// A-7b-F1-F1 (the gate's test, verdict A-7b-F1; S-STORE §4.4 "Kept homes": a
/// write "decides, in the hold of the MapInner's latch that sets the new ref,
/// whether to keep the old home"). W's eviction of MapLeaf 0 stands before that
/// latch; meanwhile C's map phase takes the MapLeaf and M5 sets its image ref;
/// then W decides, and ends before C goes on. Nobody needs the old home, so it
/// is free, or already the slot of C's MapInner, which takes the lowest free
/// one. Kept, it would outlive the checkpoint, and its slot would be lost.
/// Mutants G-KEEP-LOOKS-EARLY ("not taken" read before the latch) and
/// KEEPS-AFTER-TAKE.
#[test]
fn keep_decided_under_latch() {
    keep_decided_under_latch_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `keep_decided_under_latch`'s controller.
fn keep_decided_under_latch_case() -> Result<(), String> {
    let (_file, pool) = wb_pool::<StdPrimitives>(min_f(3), 4, 600, 1, H_MIN_TEST)?;
    let (x, p) = s3_new_page(&pool, 1).map_err(said)?;
    drop(p);
    evict_out(&pool, lpid(x)).map_err(said)?;
    evict_out(&pool, mapleaf(0)).map_err(said)?;
    let old = pool.latch_leaf_parent(0).map_err(said)?.leaf_ref();
    s1_flip(&pool).map_err(said)?;
    pool.step2_data().map_err(said)?;
    // MapLeaf 0, changed in epoch 2 with no copy: its content for image 1 is
    // the page at `old`.
    first_touch(&pool, lpid(x), 2).map_err(said)?;
    evict_out(&pool, lpid(x)).map_err(said)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapLeafRefLatching, mapleaf(0));
    pz.pause_at(HookPoint::MapBuilt, mapleaf(0));
    let (seen, r_w, r_c) = thread::scope(|s| {
        let w = spawn(s, &pz, "W", || evict_out(&pool, mapleaf(0)).map_err(said));
        let mut seen = vec![pz.next_event()];
        let at_latch = arrived(&seen[0], HookPoint::MapLeafRefLatching, mapleaf(0));
        if !at_latch {
            pz.release_all();
        }
        let c = spawn(s, &pz, "C", || pool.step2_map().map_err(said));
        if at_latch {
            seen.push(pz.next_event());
            if arrived(&seen[1], HookPoint::MapBuilt, mapleaf(0)) {
                // W ends while C stands after M5.
                pz.release(HookPoint::MapLeafRefLatching, mapleaf(0));
                seen.push(pz.next_event());
            }
            pz.release_all();
        }
        (seen, w.join(), c.join())
    });
    pool.set_hook(None);
    if !matches!(seen[..], [_, _, Event::Done("W")]) {
        return Err(format!("the events were {seen:?}"));
    }
    joined(r_w)??;
    let root = joined(r_c)??.root;
    let now = pool.latch_leaf_parent(0).map_err(said)?.leaf_ref();
    if (old.epoch, now.epoch) != (1, 2) {
        return Err(format!("the homes are {old:?} and {now:?}"));
    }
    let is = pool.slot_use(old.slot).map_err(said)?;
    if is != SlotUse::Free && root.slot != old.slot {
        return Err(format!(
            "slot {}, a home that nobody needs, is {is:?} and lost",
            old.slot
        ));
    }
    Ok(())
}

/// F1 (d): the null base's re-check order (S-STORE 7.26 §13 step 2's order,
/// the reserve then the list, made "in the hold of the latch that chose").
/// `recheck_order`'s form on `null_base_rechecked`'s fixture: C's null base
/// for MapLeaf 3 is re-checked while Y's claim of its copy is paused before
/// the append (the copy `Claiming`: in the index, in no record). C's first
/// look must be the reserve's, which finds the copy and sends C to (i),
/// where it queues on the copy's latch: Y is released there, at C's
/// `LatchQueued`, and its record is the base C then reads. A re-check that
/// looks at the list first meets neither, fires `MapRecheckLooked`, and Y,
/// released there, leaves the index before the reserve is looked at: C then
/// takes MapLeaf 3 as having no epoch-`k` content, and image 1 loses pages
/// 12–15. Sweep mutant SS18.
#[test]
fn null_base_order() {
    null_base_order_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `null_base_order`'s controller: Y is released at C's `MapRecheckLooked`
/// or `LatchQueued` on the copy's frame, whichever comes first, or at C's
/// having passed MapLeaf 3 (a pause at `MapBuilt` of MapLeaf 4), so that a
/// build which reaches none fails instead of hanging.
fn null_base_order_case() -> Result<(), String> {
    let oracle = fixture_oracle(31, &[], &[])?;
    let (file, pool) = null_base_fixture()?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapSourceFrame, mapleaf(3));
    let (first, looked, queued, r_c, r_y) = thread::scope(|s| -> Result<_, String> {
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(3)) {
            pz.release_all();
            return Ok((first, false, false, c.join(), Ok(Ok(()))));
        }
        // X copies MapLeaf 3 and evicts it after touching page 13: its first
        // home is of epoch 2, and the MapLeaf has no base.
        let h3 = pool.latch_leaf_parent(3).map_err(said)?.leaf_ref();
        s3_touch_leaves(&pool, &[3]).map_err(said)?;
        touched_and_evicted(&pool, 13, 0xCD)?;
        evict_out(&pool, mapleaf(3)).map_err(said)?;
        if !h3.is_null() {
            pz.release_all();
            return Err(format!("MapLeaf 3 had the home {h3:?} at the flip"));
        }
        // Y: MapLeafs 4..7 copied, the reserve full; MapLeaf 8's first touch
        // claims MapLeaf 3's copy, the oldest, paused before its append.
        pz.pause_at(HookPoint::ClaimWritten, mapleaf(3));
        let y = spawn(s, &pz, "Y", || {
            for i in 4..=8u64 {
                first_touch(&pool, mapleaf(i), 0).map_err(said)?;
            }
            Ok::<(), String>(())
        });
        let claimed = pz.next_event();
        if !arrived(&claimed, HookPoint::ClaimWritten, mapleaf(3)) {
            pz.release_all();
            return Ok((first, false, false, c.join(), y.join()));
        }
        // Y holds the copy's latch and MapLeaf 8's, before its append.
        pz.pause_at(HookPoint::MapRecheckLooked, mapleaf(3));
        pz.pause_at(HookPoint::LatchQueued, mapleaf(3));
        pz.pause_at(HookPoint::MapBuilt, mapleaf(4));
        pz.release(HookPoint::MapSourceFrame, mapleaf(3));
        let next = pz.next_event();
        let looked = arrived(&next, HookPoint::MapRecheckLooked, mapleaf(3));
        let queued = arrived(&next, HookPoint::LatchQueued, mapleaf(3));
        let passed = arrived(&next, HookPoint::MapBuilt, mapleaf(4));
        if !looked && !queued && !passed {
            pz.release_all();
            return Ok((first, false, false, c.join(), y.join()));
        }
        // Y is released at whichever came first, and ends before C goes on.
        pz.release(HookPoint::ClaimWritten, mapleaf(3));
        let r_y = y.join();
        pz.release(HookPoint::MapRecheckLooked, mapleaf(3));
        pz.release(HookPoint::LatchQueued, mapleaf(3));
        pz.release(HookPoint::MapBuilt, mapleaf(4));
        release_until_c_done(&pz);
        Ok((first, looked, queued, c.join(), r_y))
    })?;
    if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(3)) {
        return Err(format!("C's first event was {first:?}"));
    }
    joined(r_y)??;
    if !queued {
        return Err(format!(
            "C's null base's re-check queued on no copy{}: its reserve look was not first",
            if looked {
                " and fired MapRecheckLooked first"
            } else {
                ""
            }
        ));
    }
    let root = joined(r_c)?.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    for x in 12..=15u64 {
        if !read.mapped.contains(&x) {
            return Err(format!("image 1 does not map page {x}"));
        }
    }
    if read.markers.get(&13) != Some(&0x1D) {
        return Err(format!(
            "page 13's marker is {:?}, not 0x1D",
            read.markers.get(&13)
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// F1 (e): a source slot damaged with `WbFile::poke` (§3.3, I-INTEGRITY:
/// "the bytes are never served"). The map phase reads a MapLeaf's epoch-`k`
/// home through the page file and `page::verify`s it with its position's id
/// before M5 builds from it. MapLeaf 3's home, written by an eviction and
/// named by no image, is the map phase's source; a byte of its body is
/// spoiled, so its CRC no longer matches. `step2_map` answers XX001
/// (`DataCorrupted`) and poisons: a checkpoint step's error. A map phase
/// that drops the `verify` builds image 1 from the damaged bytes. Sweep
/// mutant SS26.
#[test]
fn damaged_source_slot() {
    damaged_source_slot_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `damaged_source_slot`'s body.
fn damaged_source_slot_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    let h3 = pool.latch_leaf_parent(3).map_err(said)?.leaf_ref();
    if h3.epoch != 1 || h3.slot == 0 || !pool.image_ref(0, 3).map_err(said)?.is_null() {
        return Err(format!(
            "MapLeaf 3's home is {h3:?}: not an eviction home at epoch 1 with no image ref"
        ));
    }
    let spoil = u64::try_from(SPOIL).map_err(|_| "SPOIL past u64")?;
    let whole = slot_bytes(&file, h3.slot)?;
    if whole.get(SPOIL) != Some(&0) {
        return Err("byte SPOIL of MapLeaf 3's home is not zero".into());
    }
    file.poke(h3.slot * PS64 + spoil, &[0xFF]).map_err(said)?;
    let refused = checkpoint(&pool);
    if !is_corrupt(&refused) {
        return Err(format!(
            "the checkpoint over a damaged source slot gave {refused:?}, not XX001"
        ));
    }
    if pool.poison().class() != Some(Sqlstate::DataCorrupted) {
        return Err(format!(
            "the damage did not poison as data corruption: {:?}",
            pool.poison().class()
        ));
    }
    Ok(())
}

/// F1 (f): `get`'s tail after the sort (Work 2's M1: "`get` searches the
/// sorted prefix by binary search and the tail by a scan"). In every other
/// test that appends during the map phase the list is empty at M1, so the
/// sorted prefix is empty too and `get` walks the index. Here a page is
/// dirty at the flip, the data phase lists it, and Y's claim appends
/// MapLeaf 0's record into the tail; C's choice finds no record and its
/// re-check finds Y's, so the copy X made after C's look is not MapLeaf 0's
/// source but Y's record is: page 1 reads its epoch-2 marker. A `get` that
/// skips the tail misses Y's record, and C builds MapLeaf 0 from its image
/// ref and writes it not. Sweep mutant SI19.
#[test]
fn get_tail_after_sort() {
    get_tail_after_sort_case().unwrap_or_else(|e| panic!("{e}"));
}

/// The fixture of `get_tail_after_sort`: `recheck_fixture`'s, with page 20
/// dirty at the flip that opens image 2. It is under MapLeaf 5, which no
/// step of that fixture mutates in epoch 2, so the MapLeaf is at content
/// epoch 1, `e − 2` at the flip, and the data phase's adoption of the page
/// needs no copy of it. The pool, its file and the oracle.
fn recheck_fixture_dirty() -> Result<RecheckFixture, String> {
    if min_f(2) != 32 {
        return Err("F_min(2) is not 32".into());
    }
    let (file, pool) = wb_pool::<StdPrimitives>(32, 4, 600, 1, H_MIN_TEST)?;
    let mut oracle = EpochOracle::new();
    for x in 1..=20u64 {
        let m = u8::try_from(0x10 + x).map_err(|_| "marker")?;
        made_and_evicted(&pool, x, m)?;
        oracle.wrote(x, m);
    }
    for i in 0..5u64 {
        evict_out(&pool, mapleaf(i)).map_err(said)?;
    }
    if s1_flip(&pool).map_err(said)? != 2 {
        return Err("the first flip gave an epoch other than 2".into());
    }
    oracle.flip();
    checkpoint(&pool).map_err(said)?;
    touched_and_evicted(&pool, 1, 0xB1)?;
    oracle.wrote(1, 0xB1);
    for (x, m) in [(5u64, 0xB5u8), (9, 0xB9), (13, 0xBD), (17, 0xC1)] {
        touched_and_evicted(&pool, x, m)?;
        oracle.wrote(x, m);
    }
    // Page 20 pinned and touched in epoch 2, and left dirty in the pool.
    {
        let p = pin(&pool, lpid(20), &Hold::nothing()).map_err(said)?;
        s3_touch(&pool, &p, 0xC4).map_err(said)?;
    }
    oracle.wrote(20, 0xC4);
    if s1_flip(&pool).map_err(said)? != 3 {
        return Err("the second flip gave an epoch other than 3".into());
    }
    oracle.flip();
    Ok((file, pool, oracle))
}

/// `get_tail_after_sort`'s controller: `recheck_sees_record`'s, on the
/// fixture with a listed page. Y is released once C made its choice, and
/// finishes before C reads.
fn get_tail_after_sort_case() -> Result<(), String> {
    let (file, pool, mut oracle) = recheck_fixture_dirty()?;
    let sorted = pool.image_list_info().map_err(said)?.records;
    if sorted != 0 {
        return Err(format!(
            "the list holds {sorted} records before the checkpoint"
        ));
    }
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapSourceFrame, mapleaf(0));
    let (first, note, sorted, r_c, r_y) = thread::scope(|s| -> Result<_, String> {
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(0)) {
            pz.release_all();
            return Ok((first, String::new(), 0, c.join(), Ok(Ok(()))));
        }
        // The data phase listed page 20: the sort's prefix holds its record.
        let sorted = pool.image_map_info().map_err(said)?.sorted;
        // C has looked for a copy once and holds nothing: X's steps.
        if let Err(e) = recheck_x(&pool) {
            pz.release_all();
            return Err(format!("X's steps: {e:?}"));
        }
        oracle.wrote(2, 0xC2);
        pz.pause_at(HookPoint::ClaimWritten, mapleaf(0));
        let y = spawn(s, &pz, "Y", || recheck_y(&pool));
        let claimed = pz.next_event();
        if !arrived(&claimed, HookPoint::ClaimWritten, mapleaf(0)) {
            pz.release_all();
            return Ok((
                first,
                format!("Y's first event was {claimed:?}"),
                sorted,
                c.join(),
                y.join(),
            ));
        }
        // Y holds the copy's latch and MapLeaf 4's, before its append: its
        // record is not in the list yet, and when it is, it lands in the
        // sort's tail.
        pz.report(HookPoint::LatchQueued, mapleaf(0));
        pz.pause_at(HookPoint::MapSourceSlot, mapleaf(0));
        pz.release(HookPoint::MapSourceFrame, mapleaf(0));
        let chose = pz.next_event();
        let queued = seen(&chose, HookPoint::LatchQueued, mapleaf(0));
        if !arrived(&chose, HookPoint::MapSourceSlot, mapleaf(0)) && !queued {
            pz.release_all();
            return Ok((
                first,
                format!("C's event after its look was {chose:?}"),
                sorted,
                c.join(),
                y.join(),
            ));
        }
        // Y goes on and ends before C reads.
        pz.release(HookPoint::ClaimWritten, mapleaf(0));
        let r_y = y.join();
        let note = if queued {
            "C queued on the copy's latch after its look, choosing no slot"
        } else {
            ""
        };
        pz.release(HookPoint::MapSourceSlot, mapleaf(0));
        release_until_c_done(&pz);
        Ok((first, note.to_string(), sorted, c.join(), r_y))
    })?;
    if !note.is_empty() {
        return Err(note);
    }
    if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(0)) {
        return Err(format!("C's first event was {first:?}"));
    }
    if sorted == 0 {
        return Err(
            "the sort's prefix was empty at C's first look: no record was in the tail".into(),
        );
    }
    joined(r_y)??;
    let root = joined(r_c)?.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 2, &pool, 2)?;
    let got = [
        read.markers.get(&1).copied(),
        read.markers.get(&20).copied(),
    ];
    if got != [Some(0xB1), Some(0xC4)] {
        return Err(format!(
            "pages 1 and 20 read {got:?}, not 0xB1 (Y's record in the tail) and 0xC4 (the data \
             phase's record)"
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// F1 (g): the copy predicate below `e − 1` (§5.6 "When it copies": "A
/// MapLeaf whose content epoch is `e − 1` is copied at its first mutation
/// in epoch `e`, ... unless the map phase has taken that content for image
/// `e − 1`"; below that epoch nothing is copied, whatever the list says of
/// it). After two checkpoints a MapLeaf unchanged since image 1 is at
/// content epoch `e − 2`, and the image of that content, image 1, is not
/// the last built: `taken` answers `false` for it, and the predicate must
/// still answer `false`, since `e − 1` is not its content epoch. Sweep
/// mutant SP01 (the `e − 1` test dropped: the predicate then copies it).
#[test]
fn copy_predicate_two_images() {
    copy_predicate_two_images_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `copy_predicate_two_images`'s body.
fn copy_predicate_two_images_case() -> Result<(), String> {
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    let root = checkpoint(&pool).map_err(said)?;
    if root.image != 1 {
        return Err(format!("the first checkpoint built image {}", root.image));
    }
    // Nothing changes in epoch 2: image 2 writes no page and names
    // MapLeaf 0 by its image ref, at content epoch 1 still.
    if s1_flip(&pool).map_err(said)? != 3 {
        return Err("the second flip gave an epoch other than 3".into());
    }
    let root = checkpoint(&pool).map_err(said)?;
    if root.image != 2 {
        return Err(format!("the second checkpoint built image {}", root.image));
    }
    let info = pool.image_map_info().map_err(said)?;
    if (info.last_built, info.map_started) != (Some(2), false) {
        return Err(format!(
            "after two checkpoints the list's state is {info:?}"
        ));
    }
    {
        let p = pin(&pool, mapleaf(0), &Hold::nothing()).map_err(said)?;
        let g = p.latch_exclusive().map_err(said)?;
        if (g.content_epoch(), pool.epoch().map_err(said)?) != (1, 3) {
            return Err("MapLeaf 0 is not at content epoch 1 in epoch 3".into());
        }
        if pool.needs_epoch_copy(&g).map_err(said)? {
            return Err(
                "a MapLeaf at content epoch e − 2 after two checkpoints needs a copy".into(),
            );
        }
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// F1 (h): a level-2 MapInner with all its children walked (§13 step 2: "in
/// post-order (children before their parent)"; the walk reads "each child
/// `c` with `children[c]` set"). LPIDs 1..=63 lie under MapLeafs 0..=15,
/// the four children of a root at level 2, every slot of the root naming a
/// level-1 MapInner: a full level-2 node. Image 1 maps all 63 pages through
/// 21 map pages, and each of the root's four children has an image ref. A
/// walk that passes over a root's last child builds an image whose root
/// names nothing in its last slot, and maps LPIDs 1..=47 only. Sweep mutant
/// SW01.
#[test]
fn full_level_two_root() {
    full_level_two_root_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `full_level_two_root`'s body.
fn full_level_two_root_case() -> Result<(), String> {
    let (file, pool) = wb_pool::<StdPrimitives>(46, 4, 600, 1, H_MIN_TEST)?;
    let mut oracle = EpochOracle::new();
    for x in 1..=63u64 {
        let m = u8::try_from(0x10 + x % 0x30).map_err(|_| "marker")?;
        made_and_evicted(&pool, x, m)?;
        oracle.wrote(x, m);
    }
    for i in 0..=15u64 {
        evict_out(&pool, mapleaf(i)).map_err(said)?;
    }
    if pool.map_shape().map_err(said)?.root_level != 2 {
        return Err("the map's root is not at level 2 for 63 LPIDs".into());
    }
    if s1_flip(&pool).map_err(said)? != 2 {
        return Err("the flip gave an epoch other than 2".into());
    }
    oracle.flip();
    let root = checkpoint(&pool).map_err(said)?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.map_pages != 21 {
        return Err(format!(
            "image 1's map holds {} pages, not 21: 16 MapLeafs, 4 level-1 MapInners and the root",
            read.map_pages
        ));
    }
    for c in 0..4u64 {
        let image = pool.image_ref(1, c).map_err(said)?;
        if image.is_null() {
            return Err(format!(
                "the root's child {c}, the MapInner at (1, {c}), has no image ref"
            ));
        }
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// A-3c-C-D-F1's rule, local to the four A-3c-C-G tests below and to
/// `frame_take_after_latch` (card A-3c-C-G, Limit 3, card A-4a-G-F1; the form
/// of `tests/ck_step2.rs`'s guard): every pause is released when this drops.
/// Declared as the first local of a `thread::scope` closure, the guard covers
/// each return path the compiler builds from there: an `Err` or `?` taken
/// while a thread is paused, and the `?` of a joined thread's panic, so the
/// scope's joins end and the test fails instead of hanging in them. It frees
/// pauses only; on the normal path it releases nothing that is still armed,
/// since every controller has released or joined everything before its last
/// line.
struct ReleaseAllOnDrop<'a>(&'a Pauser);

impl Drop for ReleaseAllOnDrop<'_> {
    fn drop(&mut self) {
        self.0.release_all();
    }
}

/// What `null_base_list_look`'s controller recorded before it judged.
struct NullBaseLook {
    /// C's first event.
    first: Event,
    /// Y's first event.
    claimed: Event,
    /// The event that ended the deciding wait.
    decided: Event,
    /// The event that ended the wait for Y's end, when it was not
    /// `Done("Y")`: a park on a map latch, or any other. `None` when Y ended
    /// as the script expects, and on every path that stopped before the
    /// wait.
    parked: Option<Event>,
    /// The list's record for MapLeaf 3, read once Y ended.
    record: Result<Option<Ref>, String>,
    /// The reserve's index for a copy of MapLeaf 3, read once Y ended.
    found: Result<Option<u32>, String>,
    /// C's firings of `MapRecheckLooked` and `MapSourceSlot` for MapLeaf 3
    /// after its release, in order.
    after: Vec<Event>,
    /// The event that ended the controller's loop: C's end.
    ended: Option<Event>,
    /// Y's and C's calls.
    r_y: Result<Result<(), String>, String>,
    r_c: Result<Result<ImageMapRoot, String>, String>,
}

impl NullBaseLook {
    /// The record of a controller that stopped at `decided` before Y was
    /// released: the calls' answers and nothing read after Y.
    fn stopped(
        first: Event,
        claimed: Event,
        decided: Event,
        r_y: Result<Result<(), String>, String>,
        r_c: Result<Result<ImageMapRoot, String>, String>,
    ) -> NullBaseLook {
        NullBaseLook {
            first,
            claimed,
            decided,
            parked: None,
            record: Err("Y was not released by the controller".into()),
            found: Err("Y was not released by the controller".into()),
            after: Vec::new(),
            ended: None,
            r_y,
            r_c,
        }
    }

    /// The record of a controller that stopped at its wait for Y's end, on
    /// `y_end`: nothing was read of the list or the reserve, and C's
    /// reported events after its release are not kept.
    fn parked(
        first: Event,
        claimed: Event,
        decided: Event,
        y_end: Event,
        r_y: Result<Result<(), String>, String>,
        r_c: Result<Result<ImageMapRoot, String>, String>,
    ) -> NullBaseLook {
        NullBaseLook {
            first,
            claimed,
            decided,
            parked: Some(y_end),
            record: Err("Y did not end where the script waits for it".into()),
            found: Err("Y did not end where the script waits for it".into()),
            after: Vec::new(),
            ended: None,
            r_y,
            r_c,
        }
    }
}

/// A-3c-C-E-F1, sweep order SS17 (card A-3c-C-G; S-STORE §13 step 2: a
/// MapLeaf with no base "has nothing to read: the map phase makes that
/// re-check in the hold of the latch that chose, and takes the MapLeaf as
/// having no epoch-`k` content only once it passes"; the re-check looks at
/// the reserve and then at the list, "since a claim appends its record
/// before it makes its copy unfindable, so that a look at the list made
/// before the reserve's could miss a record appended between the two").
/// The choice's look at the list and the null base's re-check lie in one
/// hold of the MapInner's latch, which no claim takes, so only a claim that
/// appends its record and leaves the index between them makes the re-check's
/// list look matter; no existing hook lies there, so `MapNullBase` does.
/// C's choice for MapLeaf 3 finds no base while Y's claim of its copy is
/// paused before the append (the copy `Claiming`: indexed, in no record); at
/// the hook's pause Y is let go to its end, so the copy is gone from the
/// reserve and its record is in the list; C's re-check must find the reserve
/// empty, look at the list, find Y's record and decide again, and its next
/// choice must read that record. Mutant SS17 (the null base's list look
/// dropped) fails it in every run: C takes MapLeaf 3 as having no epoch-1
/// content and image 1 does not map pages 12–15; so do the placement rows
/// H-NULL-EARLY, H-NULL-LATE and H-NONE. Card A-4a-G: its controller waits
/// for Y's end as an event, every map-latch park reported (verdict
/// A-3c-C-G's NIT); CLAIM-UNDER-MAP-LATCH, a claim that takes the MapLeaf's
/// MapInner latch around its append, parks Y on the latch C holds and fails
/// it, where a bare join hung.
#[test]
fn null_base_list_look() {
    null_base_list_look_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `null_base_list_look`'s controller: C is paused after its first look for
/// a copy of MapLeaf 3 (`null_base_rechecked`'s fixture and X's steps: the
/// MapLeaf's home moves to epoch 2 and it has no base); Y's claim of the
/// copy is paused before its append; C's null base's pause is the deciding
/// one; then Y ends, as an event the controller waits for, before C goes on,
/// and C's reported events are kept.
fn null_base_list_look_case() -> Result<(), String> {
    let oracle = fixture_oracle(31, &[], &[])?;
    let (file, pool) = null_base_fixture()?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapSourceFrame, mapleaf(3));
    let got = thread::scope(|s| -> Result<NullBaseLook, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(3)) {
            pz.release_all();
            return Ok(NullBaseLook::stopped(
                first,
                Event::Disconnected,
                Event::Disconnected,
                Ok(Err("Y did not run".into())),
                joined(c.join()),
            ));
        }
        // C found no copy of MapLeaf 3 and holds nothing: X copies it and
        // evicts it after touching page 13, so its first home is of epoch 2,
        // and the MapLeaf has no base: no record, a current home at epoch 2
        // and no image ref.
        let h3 = pool.latch_leaf_parent(3).map_err(said)?.leaf_ref();
        s3_touch_leaves(&pool, &[3]).map_err(said)?;
        touched_and_evicted(&pool, 13, 0xCD)?;
        evict_out(&pool, mapleaf(3)).map_err(said)?;
        if !h3.is_null() {
            pz.release_all();
            return Err(format!("MapLeaf 3 had the home {h3:?} at the flip"));
        }
        // Y: MapLeafs 4..7 copied, the reserve full; MapLeaf 8's first touch
        // claims MapLeaf 3's copy, the oldest, paused before its append.
        pz.pause_at(HookPoint::ClaimWritten, mapleaf(3));
        let y = spawn(s, &pz, "Y", || {
            for i in 4..=8u64 {
                first_touch(&pool, mapleaf(i), 0).map_err(said)?;
            }
            Ok::<(), String>(())
        });
        let claimed = pz.next_event();
        if !arrived(&claimed, HookPoint::ClaimWritten, mapleaf(3)) {
            pz.release_all();
            return Ok(NullBaseLook::stopped(
                first,
                claimed,
                Event::Disconnected,
                joined(y.join()),
                joined(c.join()),
            ));
        }
        // Y holds the copy's latch and MapLeaf 8's, before its append. C's
        // queueing on the copy's latch is reported: should C go back to the
        // copy instead of choosing a null base, the controller must see it.
        pz.pause_at(HookPoint::MapNullBase, mapleaf(3));
        pz.report(HookPoint::LatchQueued, mapleaf(3));
        pz.pause_at(HookPoint::MapBuilt, mapleaf(4));
        pz.release(HookPoint::MapSourceFrame, mapleaf(3));
        let decided = pz.next_event();
        if !arrived(&decided, HookPoint::MapNullBase, mapleaf(3)) {
            pz.release_all();
            return Ok(NullBaseLook::stopped(
                first,
                claimed,
                decided,
                joined(y.join()),
                joined(c.join()),
            ));
        }
        // C holds (1, 0)'s latch, under which it found no base. Y goes on
        // and ends before C does: K10 appends the record and leaves the
        // index, MapLeaf 8's copy is installed and touched, and none of it
        // takes a map latch. Y's end is an event, never a bare join (verdict
        // A-3c-C-G, NIT; card A-4a-G): every map-latch park of the fixture's
        // MapLeafs is reported, so a first touch that took a map latch parks
        // Y on the latch C holds, the controller sees it, releases C and
        // joins both, and the test fails on the record.
        for i in 0..=8 {
            pz.report(HookPoint::MapLatchParked, mapleaf(i));
        }
        pz.report(HookPoint::MapRecheckLooked, mapleaf(3));
        pz.report(HookPoint::MapSourceSlot, mapleaf(3));
        pz.release(HookPoint::ClaimWritten, mapleaf(3));
        let y_end = pz.next_event();
        if y_end != Event::Done("Y") {
            pz.release_all();
            return Ok(NullBaseLook::parked(
                first,
                claimed,
                decided,
                y_end,
                joined(y.join()),
                joined(c.join()),
            ));
        }
        let r_y = joined(y.join());
        let record = pool.image_record(ImageKey::map(0, 3)).map_err(said);
        let found = pool.reserve_find(ImageKey::map(0, 3)).map_err(said);
        // C's pauses are released here; each pause it meets after is
        // released as it arrives, until it ends, and its two reported points
        // for MapLeaf 3 are kept in order.
        pz.release(HookPoint::MapNullBase, mapleaf(3));
        pz.release(HookPoint::MapBuilt, mapleaf(4));
        let mut after = Vec::new();
        let ended = loop {
            let ev = pz.next_event();
            match ev {
                Event::Done("C") | Event::Disconnected => break Some(ev),
                Event::Arrived(p, k, _) => pz.release(p, k),
                Event::Seen(p, k, _) => {
                    if k == mapleaf(3)
                        && matches!(p, HookPoint::MapRecheckLooked | HookPoint::MapSourceSlot)
                    {
                        after.push(ev);
                    }
                }
                Event::Done(_) => {}
            }
        };
        Ok(NullBaseLook {
            first,
            claimed,
            decided,
            parked: None,
            record,
            found,
            after,
            ended,
            r_y,
            r_c: joined(c.join()),
        })
    })?;
    if !arrived(&got.first, HookPoint::MapSourceFrame, mapleaf(3)) {
        return Err(format!("C's first event was {:?}", got.first));
    }
    if !arrived(&got.claimed, HookPoint::ClaimWritten, mapleaf(3)) {
        return Err(format!("Y's first event was {:?}", got.claimed));
    }
    if !arrived(&got.decided, HookPoint::MapNullBase, mapleaf(3)) {
        return Err(format!(
            "C's event after its look was {:?}, not Arrived(MapNullBase, MapLeaf(3), _)",
            got.decided
        ));
    }
    if let Some(ev) = got.parked {
        return Err(format!("the wait for Y's end took {ev:?}, not Done(\"Y\")"));
    }
    got.r_y?.map_err(|e| format!("Y's touches: {e}"))?;
    if got.record?.is_none() {
        return Err("Y's claim of MapLeaf 3's copy left no record".into());
    }
    if got.found?.is_some() {
        return Err("a copy of MapLeaf 3 is left in the reserve after Y ended".into());
    }
    if got.ended != Some(Event::Done("C")) {
        return Err(format!("C did not end: {:?}", got.ended));
    }
    // The re-check found the reserve empty (MapRecheckLooked fired), looked
    // at the list, found Y's record and chose again; the next choice read
    // that record (MapSourceSlot fired) before the slot.
    let prefix = [HookPoint::MapRecheckLooked, HookPoint::MapSourceSlot];
    let starts = prefix.iter().enumerate().all(|(n, point)| {
        got.after
            .get(n)
            .is_some_and(|ev| seen(ev, *point, mapleaf(3)))
    });
    if !starts {
        return Err(format!(
            "C's reported events after its release are {:?}, not starting [Seen(MapRecheckLooked, \
             MapLeaf(3), _), Seen(MapSourceSlot, MapLeaf(3), _)]",
            got.after
        ));
    }
    let root = got.r_c?.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    for x in 12..=15u64 {
        if !read.mapped.contains(&x) {
            return Err(format!("image 1 does not map page {x}"));
        }
    }
    if read.markers.get(&13) != Some(&0x1D) {
        return Err(format!(
            "page 13's marker is {:?}, not 0x1D",
            read.markers.get(&13)
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// What `e6_listed_under_latch`'s controller recorded before it judged.
struct ListedUnderLatch {
    /// E's first event: `MapLeafRefSetting`, reported.
    setting: Event,
    /// E's second event: its arrival at `MapLeafRefLatching`.
    latching: Event,
    /// Whether `s1` was `Used` at E's pause.
    used_at_pause: Result<bool, String>,
    /// The event that ended the deciding wait.
    decided: Option<Event>,
    /// Whether `s1` was `Free` once E ended, before C went on.
    freed: Result<bool, String>,
    /// E's and C's calls.
    r_e: Result<Result<(), StoreError>, String>,
    r_c: Result<Result<ImageMapRoot, String>, String>,
}

impl ListedUnderLatch {
    /// The record of a controller that stopped before C was spawned.
    fn before_c(
        setting: Event,
        latching: Event,
        r_e: Result<Result<(), StoreError>, String>,
    ) -> ListedUnderLatch {
        ListedUnderLatch {
            setting,
            latching,
            used_at_pause: Err("C did not run".into()),
            decided: None,
            freed: Err("C did not run".into()),
            r_e,
            r_c: Ok(Err("C did not run".into())),
        }
    }
}

/// A-3c-C-E-F1, sweep order SE01 (card A-3c-C-G; S-STORE §13 step 2: "A map
/// page whose epoch-`k` content it has taken counts as written for image
/// `k`", and §4.4's last paragraph: an eviction home of a MapLeaf that no
/// image-record list names is reusable, "since no image names one", a
/// release the map phase decides "under the MapInner's latch, which that
/// write takes to set the ref"; S-OMICRON-F1). E6 reads `listed` in the
/// hold of the MapInner's latch that sets the ref (`set_mapleaf_ref`), so
/// that the M5 which frees or keeps the record's slot ran before or after
/// the whole of E6's read. Mutant SE01 reads `listed` before that latch,
/// after `MapLeafRefSetting`; it differs only if M5 runs between the read
/// and the latch, and no existing hook lies there, so `MapLeafRefLatching`
/// does: called inside `set_mapleaf_ref`, after the MapInner is found and
/// before its latch is taken. E is the eviction of MapLeaf 2, whose home
/// `s1` is its previous-epoch record's slot; paused there, C's checkpoint
/// runs M5 on MapLeaf 2, which keeps `s1` as the current home and marks the
/// MapLeaf built, so the list no longer names `s1`. E then must free `s1`
/// at once. SE01 fails it in every run: E's early answer is `true`, and
/// `s1` stays `Used`, leaked; so do the placement rows H-REF-EARLY,
/// H-REF-LATE and H-NONE.
#[test]
fn e6_listed_under_latch() {
    e6_listed_under_latch_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `e6_listed_under_latch`'s controller: E is the eviction of MapLeaf 2,
/// paused between its `MapLeafRefSetting` and the MapInner's latch; C the
/// checkpoint, paused at M5's `MapBuilt` for MapLeaf 2; then E is released
/// and ends before C goes on, and `s1`'s use is read between the two.
fn e6_listed_under_latch_case() -> Result<(), String> {
    let mut oracle = fixture_oracle(31, &[], &[2])?;
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[2], false)?;
    // The record, pending until E6 sets the ref: then its slot is MapLeaf
    // 2's current home and the list's record both.
    evict_out(&pool, mapleaf(2)).map_err(said)?;
    let s1 = pool
        .image_record(ImageKey::map(0, 2))
        .map_err(said)?
        .ok_or("the previous-epoch write left no record")?;
    if pool.latch_leaf_parent(2).map_err(said)?.leaf_ref() != s1 {
        return Err("the record's slot is not MapLeaf 2's current home".into());
    }
    // MapLeaf 2's epoch-1 content is copied into the reserve; the MapLeaf is
    // then mutated, so C's M4 finds its frame at epoch 2 and takes the copy.
    s3_touch_leaves(&pool, &[2]).map_err(said)?;
    touched_and_evicted(&pool, 9, 0x99)?;
    oracle.wrote(9, 0x99);
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapLeafRefLatching, mapleaf(2));
    pz.report(HookPoint::MapLeafRefSetting, mapleaf(2));
    let got = thread::scope(|s| -> Result<ListedUnderLatch, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let e = spawn(s, &pz, "E", || evict(&pool, mapleaf(2)).map(|_| ()));
        let setting = pz.next_event();
        if !seen(&setting, HookPoint::MapLeafRefSetting, mapleaf(2)) {
            pz.release_all();
            return Ok(ListedUnderLatch::before_c(
                setting,
                Event::Disconnected,
                joined(e.join()),
            ));
        }
        let latching = pz.next_event();
        let same_frame = matches!(
            (setting, latching),
            (Event::Seen(_, _, f1), Event::Arrived(_, _, f2)) if f1 == f2
        );
        if !arrived(&latching, HookPoint::MapLeafRefLatching, mapleaf(2)) || !same_frame {
            pz.release_all();
            return Ok(ListedUnderLatch::before_c(
                setting,
                latching,
                joined(e.join()),
            ));
        }
        // E wrote MapLeaf 2 to a new home, marked the frame written and
        // holds its pin and the gate, no latch; the ref still names s1.
        let used_at_pause = pool
            .slot_use(s1.slot)
            .map_err(said)
            .map(|u| u == SlotUse::Used);
        // C's queueing on (1, 0)'s latch is reported: should E be paused
        // under that latch (a misplaced hook), C would wait there, and the
        // controller must see it rather than wait for a `MapBuilt` that
        // never comes.
        pz.pause_at(HookPoint::MapBuilt, mapleaf(2));
        for m in 0..=3u64 {
            pz.report(HookPoint::MapLatchParked, mapleaf(m));
        }
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let decided = pz.next_event();
        if !arrived(&decided, HookPoint::MapBuilt, mapleaf(2)) {
            pz.release_all();
            return Ok(ListedUnderLatch {
                setting,
                latching,
                used_at_pause,
                decided: Some(decided),
                freed: Err("E was not released by the controller".into()),
                r_e: joined(e.join()),
                r_c: joined(c.join()),
            });
        }
        // M5 wrote MapLeaf 2 and marked it built, keeping s1, the current
        // home; C holds nothing. E sets the ref, reads the list, which no
        // longer names s1, frees it, and ends: no allocation comes between.
        pz.release(HookPoint::MapLeafRefLatching, mapleaf(2));
        let r_e = joined(e.join());
        let freed = pool
            .slot_use(s1.slot)
            .map_err(said)
            .map(|u| u == SlotUse::Free);
        // C's pause is released here; every pause it meets after is released
        // as it arrives, until it ends.
        pz.release(HookPoint::MapBuilt, mapleaf(2));
        release_until_c_done(&pz);
        let r_c = joined(c.join());
        Ok(ListedUnderLatch {
            setting,
            latching,
            used_at_pause,
            decided: Some(decided),
            freed,
            r_e,
            r_c,
        })
    })?;
    if !seen(&got.setting, HookPoint::MapLeafRefSetting, mapleaf(2)) {
        return Err(format!("E's first event was {:?}", got.setting));
    }
    if !arrived(&got.latching, HookPoint::MapLeafRefLatching, mapleaf(2)) {
        return Err(format!("E's second event was {:?}", got.latching));
    }
    if !matches!(
        (got.setting, got.latching),
        (Event::Seen(_, _, f1), Event::Arrived(_, _, f2)) if f1 == f2
    ) {
        return Err(format!(
            "E's two events name different frames: {:?} and {:?}",
            got.setting, got.latching
        ));
    }
    if !got.used_at_pause? {
        return Err("s1 was not Used at E's pause".into());
    }
    if !got
        .decided
        .is_some_and(|ev| arrived(&ev, HookPoint::MapBuilt, mapleaf(2)))
    {
        return Err(format!(
            "C's first event was {}, not Arrived(MapBuilt, MapLeaf(2), _)",
            match got.decided {
                Some(ev) => format!("{ev:?}"),
                None => "none".to_string(),
            }
        ));
    }
    got.r_e?.map_err(|e| format!("E's eviction: {e}"))?;
    if !got.freed? {
        return Err(format!(
            "slot {}, a record's slot the map phase built MapLeaf 2 over, was kept by E6",
            s1.slot
        ));
    }
    let current = pool.latch_leaf_parent(2).map_err(said)?.leaf_ref();
    if current.slot == s1.slot {
        return Err("E6 did not move MapLeaf 2's home".into());
    }
    let root = got.r_c?.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&9) != Some(&0x42) {
        return Err(format!(
            "page 9's marker is {:?}, not 0x42",
            read.markers.get(&9)
        ));
    }
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// What `root_image_ref_moved`'s controller recorded before it judged.
struct RootMoved {
    /// C's first event.
    first: Event,
    /// The event that ended the deciding wait.
    decided: Option<Event>,
    /// The map's root level, read at the pause once G ended.
    level_at_pause: Result<u8, String>,
    /// G's and C's calls.
    r_g: Option<Result<Result<(), String>, String>>,
    r_c: Result<Result<ImageMapRoot, String>, String>,
}

/// The record of a controller that stopped before G ended.
impl RootMoved {
    fn stopped(
        first: Event,
        decided: Option<Event>,
        r_g: Option<Result<Result<(), String>, String>>,
        r_c: Result<Result<ImageMapRoot, String>, String>,
    ) -> RootMoved {
        RootMoved {
            first,
            decided,
            level_at_pause: Err("G did not end at the pause".into()),
            r_g,
            r_c,
        }
    }
}

/// A-3c-C-E-F1, sweep order SG02 (card A-3c-C-G; S-STORE §4.1 "Growth": "A
/// new MapInner has no image ref; checkpoint `k+1` builds a level added in
/// epoch `k+1` from its children's image refs, the old root's among them ...
/// so a new level moves the old root's image ref", and the map phase "sets
/// the page's image ref to the new ref" where it lives: a root's in the root
/// tuple, "under its own latch ... after the root was re-read to be that
/// MapInner, since a growth moves a root's image ref under the same two").
/// `set_image_ref` reads the root tuple unlatched; the re-read under the
/// root's latch guards a growth between the two, and no existing hook lies
/// there, so `MapRootLatching` does. C's map phase, setting the recorded
/// root `(2, 0)`'s image ref, is paused after that read; G's growth then
/// moves the root to level 3; under the latch C must find the root moved
/// and set the image ref in the new root's `refs[0]`. Mutant SG02 (the
/// re-read dropped) fails it in every run: C puts the root tuple back to
/// `(2, 0)` at level 2 with the image ref; so do the placement rows
/// H-ROOT-EARLY, H-ROOT-LATE and H-NONE.
#[test]
fn root_image_ref_moved() {
    root_image_ref_moved_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `root_image_ref_moved`'s controller: C the checkpoint, paused after
/// `set_image_ref` read the root tuple for the recorded root; G a growth of
/// the map by one level, which ends at once since C holds no map latch; the
/// level is read at the pause; then C is released.
fn root_image_ref_moved_case() -> Result<(), String> {
    let oracle = fixture_oracle(31, &[], &[])?;
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapRootLatching, NO_KEY);
    let got = thread::scope(|s| -> Result<RootMoved, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if first != Event::Arrived(HookPoint::MapRootLatching, NO_KEY, FrameId(2)) {
            pz.release_all();
            return Ok(RootMoved::stopped(first, None, None, joined(c.join())));
        }
        // G's queueing on a map latch is reported: should C be paused
        // holding the root's latch (a misplaced hook), G would wait there,
        // and the controller must see it rather than wait for G's end.
        pz.report(HookPoint::MapLatchParked, mapleaf(16));
        let g = spawn(s, &pz, "G", || {
            let hold = pool.gate_shared().map_err(said)?;
            let grown = pool.grow_map(16, &hold);
            drop(hold);
            grown.map_err(said)
        });
        let decided = pz.next_event();
        if decided != Event::Done("G") {
            pz.release_all();
            return Ok(RootMoved::stopped(
                first,
                Some(decided),
                Some(joined(g.join())),
                joined(c.join()),
            ));
        }
        let level_at_pause = pool.map_shape().map_err(said).map(|shape| shape.root_level);
        // C's pause is released here; C meets no pause after it.
        pz.release(HookPoint::MapRootLatching, NO_KEY);
        let r_g = joined(g.join());
        let r_c = joined(c.join());
        Ok(RootMoved {
            first,
            decided: Some(decided),
            level_at_pause,
            r_g: Some(r_g),
            r_c,
        })
    })?;
    if got.first != Event::Arrived(HookPoint::MapRootLatching, NO_KEY, FrameId(2)) {
        return Err(format!(
            "C's first event was {:?}, not Arrived(MapRootLatching, Lpid(0), FrameId(2))",
            got.first
        ));
    }
    if got.decided != Some(Event::Done("G")) {
        return Err(format!(
            "the event after G was spawned was {}, not Done(\"G\")",
            match got.decided {
                Some(ev) => format!("{ev:?}"),
                None => "none".to_string(),
            }
        ));
    }
    got.r_g
        .ok_or("G did not run")??
        .map_err(|e| format!("G's growth: {e}"))?;
    let level_at_pause = got.level_at_pause?;
    if level_at_pause != 3 {
        return Err(format!(
            "the map's root is at level {level_at_pause} at the pause, not 3: G added no level"
        ));
    }
    let level_after = pool.map_shape().map_err(said)?.root_level;
    if level_after != 3 {
        return Err(format!(
            "the map's root is at level {level_after} after C, not 3: C undid the growth's level"
        ));
    }
    let root = got.r_c?.map_err(|e| format!("C's checkpoint: {e}"))?;
    if root.level != 2 || root.root.is_null() {
        return Err(format!(
            "image 1's root is {root:?}, not the recorded root at level 2"
        ));
    }
    let root_image = pool.image_ref(3, 0).map_err(said)?;
    if !root_image.is_null() {
        return Err(format!("the new root gained an image ref: {root_image:?}"));
    }
    let moved = pool.image_ref(2, 0).map_err(said)?;
    if moved != root.root {
        return Err(format!(
            "image_ref(2, 0) is {moved:?}, not the image root {root:?}: the image ref is not in \
             the new root's first ref"
        ));
    }
    check_image(&file, root, &oracle, 1, &pool, 2)?;
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// What `frame_take_before_unpin`'s controller recorded before it judged.
struct FrameTake {
    /// C's first event.
    first: Event,
    /// The frame's pin count, its latch's holders and the list's `taken_to`,
    /// read at C's pause.
    at_pause: Result<(u64, Holders, u64), String>,
    /// C's call.
    r_c: Result<Result<ImageMapRoot, String>, String>,
}

/// The A-3c-C-E gate's SS07b and verdict A-3c-C-G's SS07b′, with SS07 and
/// SS06 (card A-4a-G, follow-up A-3c-C-G-F1; card A-3c-C-G; A-3c-C-C-F3's
/// remainder; S-STORE §13 step 2: "It takes a MapLeaf's content from its
/// frame under the frame's latch ... So once the map phase has taken a
/// MapLeaf's content, no writer copies the MapLeaf ... each deciding under
/// the latch of the MapLeaf's frame"; `step2.rs`'s M4 (ii): "The take from
/// a frame is made under its latch"). MapLeaf 1 is resident, dirty at
/// content epoch 1, with no copy. C's M4 (ii) is paused under MapLeaf 1's
/// frame's exclusive latch, after the take: `MapFrameUnlatched`, fired there
/// since card A-4a-G. The pause reads the list's `taken_to`, the prefix of
/// the MapLeafs whose epoch-`k` content the map phase took: 2, MapLeaf 0's
/// take and MapLeaf 1's. SS06 (the take dropped), SS07 (the take after the
/// pin is dropped), SS07b (the take between the fire and the latch's
/// release) and SS07b′ (the take after the latch's release and before the
/// pin's) each fail it in every run: the take is not made at the fire, so
/// `taken_to` is 1, the watermark MapLeaf 0's take left. So do the placement
/// rows H-FRAME-EARLY, H-FRAME-LATE and H-NONE. One thread decides it; the
/// W-thread observation of card A-3c-C-G, which SS07b′ passed, is not made
/// here.
#[test]
fn frame_take_before_unpin() {
    frame_take_before_unpin_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `frame_take_before_unpin`'s controller: C the checkpoint, paused under
/// MapLeaf 1's frame's exclusive latch after M4 (ii)'s take; the pause's
/// record is taken there through calls that wait for nothing C holds, and C
/// is released and joined before the record is judged.
fn frame_take_before_unpin_case() -> Result<(), String> {
    let oracle = fixture_oracle(31, &[], &[1])?;
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[1], false)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapFrameUnlatched, mapleaf(1));
    let got = thread::scope(|s| -> Result<FrameTake, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        // At the pause: C's pin is the frame's only one, the latch is
        // C's exclusive one, and the list's `taken_to` is past MapLeaf 1.
        // Each is read by a call that waits for nothing C holds; anything
        // else is recorded.
        let at_pause = match first {
            Event::Arrived(p, k, f) if p == HookPoint::MapFrameUnlatched && k == mapleaf(1) => {
                let pins = pool.frame_info(f).map_err(said).map(|i| i.pins);
                let holders = pool.latch_info(f).map_err(said).map(|i| i.holders);
                let taken_to = pool.image_map_info().map_err(said).map(|i| i.taken_to);
                match (pins, holders, taken_to) {
                    (Ok(pins), Ok(holders), Ok(taken_to)) => Ok((pins, holders, taken_to)),
                    (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => Err(e),
                }
            }
            _ => Err("C's first event was not its pause".into()),
        };
        pz.release(HookPoint::MapFrameUnlatched, mapleaf(1));
        let r_c = joined(c.join());
        Ok(FrameTake {
            first,
            at_pause,
            r_c,
        })
    })?;
    if !arrived(&got.first, HookPoint::MapFrameUnlatched, mapleaf(1)) {
        return Err(format!("C's first event was {:?}", got.first));
    }
    match &got.at_pause {
        Ok((1, Holders::Exclusive, 2)) => {}
        Ok(other) => {
            return Err(format!(
                "at C's pause MapLeaf 1's frame has {other:?}, not (1, Exclusive, 2): the take \
                 was not made under the frame's latch"
            ));
        }
        Err(e) => return Err(format!("the pause's record: {e}")),
    }
    let root = got.r_c?.map_err(|e| format!("C's checkpoint: {e}"))?;
    check_image(&file, root, &oracle, 1, &pool, 2)?;
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// What `frame_take_after_latch`'s controller recorded before it judged.
struct QueuedTake {
    /// W's first event.
    first: Event,
    /// The event that ended the wait for C's queueing on MapLeaf 1's frame's
    /// latch: that queueing, C's end, or any other.
    queued: Event,
    /// MapLeaf 1's frame's pin count, its latch's holders and waiting
    /// requests, and the list's `taken_to`, read at C's queueing.
    at_queue: Result<((u64, Holders, u32), u64), String>,
    /// The reserve's index for a copy of MapLeaf 1, read once both threads
    /// ended.
    found: Result<Option<u32>, String>,
    /// W's and C's calls.
    r_w: Result<Result<(), String>, String>,
    r_c: Result<Result<ImageMapRoot, String>, String>,
}

/// The A-4a-G gate's OWN1, TAKE-BEFORE-LATCH (card A-4a-G-F1, the follow-up
/// of verdict A-4a-G; S-STORE §13 step 2: "It takes a MapLeaf's content from
/// its frame under the frame's latch ... So once the map phase has taken a
/// MapLeaf's content, no writer copies the MapLeaf and no evictor records it,
/// each deciding under the latch of the MapLeaf's frame ... since a take from
/// a frame is made under that latch"; §5.6 "When it copies": a MapLeaf whose
/// content epoch is `e − 1` is copied at its first mutation in epoch `e`
/// "... unless the map phase has taken that content for image `e − 1`";
/// `step2.rs`'s M4 (ii): "The take from a frame is made under its latch").
/// `frame_take_before_unpin` reads the list's `taken_to` where the take must
/// already be made, so it kills a take that is late or missing, never one
/// that is early: a take made after M4 (ii) pinned the frame and before it
/// held the latch excludes no writer, since each reads `taken` under that
/// latch. Here MapLeaf 1 is resident, dirty at content epoch 1, with no copy,
/// and W holds its frame's exclusive latch: W's first touch of MapLeaf 1 found
/// it untaken under that latch and is paused at its draw, its copy not yet
/// installed. C's checkpoint reaches M4 (ii) for MapLeaf 1 with `taken_to`
/// at 1, MapLeaf 0's take: it pins the frame, and its exclusive request
/// queues on the latch W holds, which `LatchQueued` reports. There the
/// controller reads the frame (W's pin and C's, W's exclusive hold, C's one
/// request waiting) and the list's `taken_to`: 1. A build that takes MapLeaf
/// 1 between its pin and its latch has 2 there and fails in every run. W is
/// then released: its copy is installed and MapLeaf 1 moves to content epoch
/// 2; C, granted the latch, finds it at `k+1` and takes MapLeaf 1 from the
/// copy (M4 (iii)), so once both ended the reserve holds no copy of MapLeaf
/// 1, and image 1 reads back through S2 as the oracle has it, page 5 at its
/// epoch-1 marker.
#[test]
fn frame_take_after_latch() {
    frame_take_after_latch_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `frame_take_after_latch`'s controller: W a first touch of MapLeaf 1,
/// paused at its draw under the frame's exclusive latch; C the checkpoint,
/// read at its queueing on that latch through calls that wait for nothing W
/// or C holds; W is released, and both threads are joined before the record
/// is judged.
fn frame_take_after_latch_case() -> Result<(), String> {
    let oracle = fixture_oracle(31, &[], &[1])?;
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[1], false)?;
    let f1 = frame_of(&pool, mapleaf(1)).map_err(said)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::DrawCandidate, NO_KEY);
    pz.report(HookPoint::LatchQueued, mapleaf(1));
    let got = thread::scope(|s| -> Result<QueuedTake, String> {
        let _release = ReleaseAllOnDrop(&pz);
        // W: the frame is resident, so the touch pins and latches it at
        // once; MapLeaf 1 is untaken, so the touch needs its copy and draws
        // for a frame to put it in.
        let w = spawn(s, &pz, "W", || {
            first_touch(&pool, mapleaf(1), 0).map_err(said)
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::DrawCandidate, NO_KEY) {
            pz.release_all();
            return Ok(QueuedTake {
                first,
                queued: Event::Disconnected,
                at_queue: Err("C did not run".into()),
                found: Err("C did not run".into()),
                r_w: joined(w.join()),
                r_c: Ok(Err("C did not run".into())),
            });
        }
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        // The one event waited for: C's queueing on MapLeaf 1's frame's
        // latch, W's. Each read is made by a call that waits for nothing W
        // or C holds; anything else is recorded.
        let queued = pz.next_event();
        let at_queue = match queued {
            Event::Seen(HookPoint::LatchQueued, k, f) if k == mapleaf(1) && f == f1 => {
                let pins = pool.frame_info(f1).map_err(said).map(|i| i.pins);
                let latch = pool
                    .latch_info(f1)
                    .map_err(said)
                    .map(|i| (i.holders, i.waiting));
                let taken_to = pool.image_map_info().map_err(said).map(|i| i.taken_to);
                match (pins, latch, taken_to) {
                    (Ok(pins), Ok((holders, waiting)), Ok(taken_to)) => {
                        Ok(((pins, holders, waiting), taken_to))
                    }
                    (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => Err(e),
                }
            }
            _ => Err("C's first event was not its queueing on MapLeaf 1's frame's latch".into()),
        };
        pz.release(HookPoint::DrawCandidate, NO_KEY);
        let r_w = joined(w.join());
        let r_c = joined(c.join());
        let found = pool.reserve_find(ImageKey::map(0, 1)).map_err(said);
        Ok(QueuedTake {
            first,
            queued,
            at_queue,
            found,
            r_w,
            r_c,
        })
    })?;
    if !arrived(&got.first, HookPoint::DrawCandidate, NO_KEY) {
        return Err(format!(
            "W's first event was {:?}; W's call: {:?}",
            got.first, got.r_w
        ));
    }
    if got.queued != Event::Seen(HookPoint::LatchQueued, mapleaf(1), f1) {
        return Err(format!(
            "C's first event was {:?}, not Seen(LatchQueued, MapLeaf(1), {f1:?}); C's call: {:?}",
            got.queued, got.r_c
        ));
    }
    let (frame, taken_to) = got
        .at_queue
        .map_err(|e| format!("the record at C's queueing: {e}"))?;
    if frame != (2, Holders::Exclusive, 1) {
        return Err(format!(
            "at C's queueing MapLeaf 1's frame has {frame:?}, not (2, Exclusive, 1): its pin \
             count, its latch's holders and its waiting requests"
        ));
    }
    if taken_to != 1 {
        return Err(format!(
            "at C's queueing on MapLeaf 1's frame's latch the list's `taken_to` is {taken_to}, \
             not 1: M4 (ii) took MapLeaf 1 before it held the frame's latch"
        ));
    }
    got.r_w?.map_err(|e| format!("W's first touch: {e}"))?;
    let root = got.r_c?.map_err(|e| format!("C's checkpoint: {e}"))?;
    if let Some(index) = got.found? {
        return Err(format!(
            "the reserve holds a copy of MapLeaf 1 at index {index} after the checkpoint"
        ));
    }
    check_image(&file, root, &oracle, 1, &pool, 2)?;
    if pool.poison().class().is_some() {
        return Err("the store is poisoned".into());
    }
    Ok(())
}

/// `kept_place_taken` (S-CHI-F2; S-STORE §4.4 "Kept homes": a second kept home
/// of one MapLeaf is XX000): the place still holds image 1's kept home when
/// image 2's comes, since a flip over an open, empty list abandoned image 1
/// and no map phase cleared it. Written over, the first one's slot would be
/// lost without a word. Mutant KEPT-WRITES-OVER.
#[test]
fn kept_place_taken() {
    let (_file, pool) = wb_pool::<StdPrimitives>(min_f(3), 4, 600, 1, H_MIN_TEST).unwrap();
    made_and_evicted(&pool, 1, 0x11).unwrap();
    evict_out(&pool, mapleaf(0)).unwrap();
    let h = pool.latch_leaf_parent(0).unwrap().leaf_ref();
    assert_eq!(s1_flip(&pool).unwrap(), 2);
    touched_and_evicted(&pool, 1, 0x12).unwrap();
    evict_out(&pool, mapleaf(0)).unwrap();
    assert_eq!(pool.slot_use(h.slot).unwrap(), SlotUse::Used, "h is kept");
    assert_eq!(s1_flip(&pool).unwrap(), 3);
    touched_and_evicted(&pool, 1, 0x13).unwrap();
    let refused = evict_out(&pool, mapleaf(0));
    assert!(
        matches!(refused, Err(StoreError::Internal(_))),
        "a second kept home, of a later epoch than the first, gave {refused:?}"
    );
    assert_eq!(pool.poison().class(), Some(Sqlstate::InternalError));
    assert_eq!(pool.slot_use(h.slot).unwrap(), SlotUse::Used);
}

/// `kept_home_of_epoch_zero` (S-CHI-F2): a null place takes a first kept home
/// of epoch 0, the epoch that a null ref carries too, and refuses a second. By
/// the seams alone: a pool's epoch starts at 1, so no flip opens image 0.
/// Mutant KEPT-EPOCH-COMPARED.
#[test]
fn kept_home_of_epoch_zero() {
    let (_file, pool) = wb_pool::<StdPrimitives>(min_f(3), 4, 600, 1, H_MIN_TEST).unwrap();
    made_and_evicted(&pool, 1, 0x11).unwrap();
    evict_out(&pool, mapleaf(0)).unwrap();
    let h = pool.latch_leaf_parent(0).unwrap().leaf_ref();
    let zero = Ref { epoch: 0, ..h };
    pool.image_list_probe().unwrap().open_for(0).unwrap();
    pool.set_open_home_for_tests(0, zero).unwrap();
    let first = pool.set_open_home_for_tests(0, h);
    assert!(first.is_ok(), "a first kept home gave {first:?}");
    pool.set_open_home_for_tests(0, zero).unwrap();
    let second = pool.set_open_home_for_tests(0, h);
    assert!(
        matches!(second, Err(StoreError::Internal(_))),
        "a second kept home gave {second:?}"
    );
}
