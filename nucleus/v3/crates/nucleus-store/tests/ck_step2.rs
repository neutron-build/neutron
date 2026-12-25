//! Card A-3c-C-D's tests of step 2 against the reserve, a claim, a
//! previous-epoch victim and a spinning writer (Work 1–24, 15b and 20b;
//! S-STORE §15 I-CKPT-AT-T and I-MAP-GROW, §13 step 2, §5.6 "Reserve", §4.1,
//! §4.4): `t_step2_waits_for_claimed_copy` and every variant, run and
//! contention form its rows name.
//!
//! Fixtures are `wb_support::ckpt::ckpt_fixture` as card A-3c-C-B defines it
//! (`n` 3, `F` 46 at the lowered floor, fanout 4, `slot_count` 600, epoch 1)
//! and, for the two-checkpoint variants, `two_ckpt_fixture`. Every checkpoint
//! is S3's call ([`s1_checkpoint`]); every image is read back through S2
//! ([`s2_read_image`], never the pool) and compared field by field with an
//! oracle written from S-STORE ([`EpochOracle`]); and where a variant predicts
//! slots, `WbOracle` (written from §4.3–§4.5) is kept in step with every write
//! the test makes, by hand, and compared with the pool slot for slot at the
//! test's end.
//!
//! The race tests run on OS threads with A-3a's `Pauser` installed by
//! `set_hook`, wrapped in `m4_budget` (A-3c-C-C-F2's step budget, as
//! `tests/ck_map.rs` states it): every pause names what each party holds
//! there. The controller records what it sees, releases every paused thread,
//! joins, and only then asserts; while a thread is paused it calls the pool
//! only in ways that cannot block on what that thread holds. When an event
//! other than the expected one comes, it records it, releases all and joins.
//! Every wait is on an event a hook or a thread sends; every bound is a
//! count.
//!
//! A-3c-C-D-F1 (verdict A-3c-C-D §8 and §12; card A-3c-C-F, Limit 3): a
//! controller fails rather than hangs under a card mutant or a refused pool
//! call. Every wait taken while a thread is paused ends on an event every
//! fault reaches: the one it expects, any `Done` or `Disconnected`, and the
//! waiting thread's queueing on a latch a paused thread holds, which the
//! controller reports before that thread can queue. No event is waited for
//! twice. And every `thread::scope` closure declares [`ReleaseAllOnDrop`] as
//! its first local, so that a return taken while a thread is paused, by a `?`
//! or by a joined thread's panic, releases every pause before the scope joins.
//! The bounds stay counts: no test here reads a clock.
//!
//! Mutants (the card's rows): STEP2-NO-WAIT, IMAGE-RECORD-AFTER-RELEASE
//! (`t_step2_waits_for_claimed_copy`); IMAGE-SLOT-REUSED (`t_step2_slot`);
//! MAP-PHASE-DROPS-CLAIMED-COPY, MAP-SOURCE-UNCHECKED (`t_step2_map_copy`,
//! `t_step2_source`); MAP-HOME-SLOT-REUSED, MAPLEAF-HOME-LEAKED
//! (`t_step2_current_home`); MAP-PHASE-SKIPS-VICTIM, PREV-EPOCH-NOT-REGISTERED
//! (`t_step2_victim`); MAP-POSITION-AS-LPID, MAP-ROOT-CURRENT,
//! MAP-POSITION-FROM-ROOT (`t_step2_namespace`); ADOPT-LISTED-HOME
//! (`t_step2_adoption`); IMAGE-LIST-GROWS (`t_step2_allocation`);
//! MAP-COPY-NOT-DETACHED (`t_step2_stale_detach`); RESERVE-DRAW-BLOCKS
//! (`t_step2_stale_draw`); MAP-INNER-FROM-CURRENT, IMAGE-REF-NOT-SET
//! (`t_step2_two_checkpoint`); LEVEL-IMAGE-REF-STALE
//! (`t_step2_two_checkpoint_growth`); KEPT-HOME-FREED, KEPT-HOME-UNREAD
//! (`t_step2_reload`); EPOCH-K-HOME-CURRENT
//! (`t_step2_two_checkpoint_adoption`); TAKEN-BEFORE-READ, SLOT-NO-RECHECK
//! (`t_step2_take`); CLAIM-UNLINK-BEFORE-RECORD (`t_step2_claim`);
//! DRAIN-SKIPS-RESERVE (`t_step2_drain_reserve`); RECHECK-IGNORES-RECORD
//! (`t_step2_record`); RECHECK-RECORD-FIRST (`t_step2_record_order`);
//! NULL-BASE-UNCHECKED (`t_step2_record_null`); PENDING-HOME-FREED
//! (`t_step2_current_home_pending`); D1-TRY-LATCH (`t_step2_d1_wait`);
//! D2-BEFORE-D1 (`t_step2_phase_order`); ADOPT-UNPIN-BEFORE-ENTRY
//! (`t_step2_adopt_order`); COPY-RELEASED-BEFORE-DETACH
//! (`t_step2_copy_release`); ACQUIRE-NO-START-AGAIN (`t_step2_starts_again`);
//! CLAIM-UNINDEXED-BEFORE-APPEND (`t_step2_claim_overlap`).

mod buf_support;
mod wb_support;

use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use buf_support::{Event, NO_FRAME, NO_KEY, Pauser, spawn};
use nucleus_store::StoreError;
use nucleus_store::buf::{
    EvictOutcome, FrameId, Hold, Hook, HookPoint, ImageKey, ImageListInfo, ImageMapRoot, PageKey,
    Pool, ReserveFrame, ReserveInfo, ReserveSlotInfo, SlotUse,
};
use nucleus_store::latch::Holders;
use nucleus_store::map::MapGeometry;
use nucleus_store::meta::Ref;
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::{
    EpochOracle, ImageRead, TwoCkptFixture, ckpt_fixture, first_touch, pin_and_drop, s1_checkpoint,
    s2_check, s2_read_image, s3_first_touch, s3_touch_leaves, slot_taken, two_ckpt_fixture,
};
use wb_support::drive::{BOUND, evict, evict_out, s1_flip, s3_new_page, s3_touch, slot_bytes};
use wb_support::file::WbFile;
use wb_support::oracle::{Use, WbOracle};
use wb_support::{H_MIN_TEST, MARK, PS, frame_of, pin, said, wb_pool};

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

/// A finding a controller recorded as text: what a pool call answered, or
/// its error.
type Found<T> = Result<T, String>;

/// A reserve index the reserve's index holds, or none.
type Slot = Found<Option<u32>>;

/// A record the image-record list holds, or none.
type Record = Found<Option<Ref>>;

/// What a reserve slot holds.
type SlotState = Found<ReserveSlotInfo>;

/// Who holds a latch.
type Held = Found<Holders>;

/// The pool shared with a recording hook that reads it.
type SharedPool = Arc<Pool<WbFile, StdPrimitives>>;

/// The hook's weak reference to the shared pool.
type WeakPool = std::sync::Weak<Pool<WbFile, StdPrimitives>>;

/// A record where the list took it, with the marker at its slot.
type Appended = Found<(Option<Ref>, u8)>;

/// The page kind of an LPID's page, as the write log names it.
const KIND_LEAF: u8 = 3;

/// The page kind of a MapLeaf, as the write log names it.
const KIND_MAPLEAF: u8 = 6;

/// How many new pages a loop that looks for one allocation may make: a
/// count, never a clock (the drive module's `BOUND`).
const NEW_PAGES: u64 = BOUND as u64;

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

/// The frame of an `Arrived` event, or none.
fn arrived_frame(e: &Event) -> Option<FrameId> {
    match e {
        Event::Arrived(_, _, f) => Some(*f),
        _ => None,
    }
}

/// An error as text, with the store's mark when one was made: the form every
/// `Err` of a step is reported in.
fn step<T>(pool: &Pool<WbFile, StdPrimitives>, r: Result<T, StoreError>) -> Result<T, String> {
    r.map_err(|e| format!("{e:?}; the store is marked {:?}", pool.poison().class()))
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

/// The marker at `MARK` of the page written at `slot`.
fn marker_at(file: &WbFile, slot: u64) -> Result<u8, String> {
    slot_bytes(file, slot)?
        .get(MARK)
        .copied()
        .ok_or_else(|| "a page shorter than the marker's byte".to_string())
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

/// Copies of the LPID pages `xs` by `s3_first_touch`, each at the marker
/// `0xA0 + x`: the copy holds the page as it was, and the first touch
/// mutates the page in the current epoch.
fn copies(
    pool: &Pool<WbFile, StdPrimitives>,
    xs: impl IntoIterator<Item = u64>,
) -> Result<(), String> {
    for x in xs {
        let marker = u8::try_from(0xA0 + x).map_err(|_| "no marker byte")?;
        first_touch(pool, lpid(x), marker).map_err(said)?;
    }
    Ok(())
}

/// Evict `key` and require that its frame left the page table.
fn evicted(pool: &Pool<WbFile, StdPrimitives>, key: PageKey) -> Result<(), String> {
    match evict(pool, key).map_err(said)? {
        EvictOutcome::Obtained(res) => {
            drop(res);
            Ok(())
        }
        other => Err(format!(
            "evicting {key:?} gave {other:?} where Obtained was expected"
        )),
    }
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

/// [`release_until_c_done`] unless C's end was already taken: `last` is the
/// event a controller's wait ended on, and when that was C's `Done` (a
/// mutant's build may end C where the correct one waits), nothing is left to
/// wait for.
fn release_c_unless_ended(pz: &Pauser, last: &Event) {
    if matches!(last, Event::Done("C") | Event::Disconnected) {
        return;
    }
    release_until_c_done(pz);
}

/// A-3c-C-D-F1 (verdict A-3c-C-D §8 and §12; card A-3c-C-F, Limit 3 (iii),
/// release before return): every pause is released when this drops. Declared
/// as the first local of a `thread::scope` closure, the guard covers each
/// return path the compiler builds from there: an `Err` or `?` taken while a
/// thread is paused, and the `?` of a joined thread's panic, so the scope's
/// joins end and the test fails instead of hanging in them. It frees pauses
/// only: a resource the controller would hold outside the closure, and that
/// another thread waits on, is moved inside it after the guard
/// (`t_step2_starts_again`'s frames), since a local declared later drops
/// first. On the normal path it releases nothing that is still armed, as
/// every controller has released or joined everything before its last line;
/// the explicit `release_all` calls stay where they are.
struct ReleaseAllOnDrop<'a>(&'a Pauser);

impl Drop for ReleaseAllOnDrop<'_> {
    fn drop(&mut self) {
        self.0.release_all();
    }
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

/// The M4 step budget around `inner` (A-3c-C-C-F2; `tests/ck_map.rs`'s
/// `m4_budget`): every firing reaches `inner`, and once one MapLeaf's M4 has
/// fired `MapSourceFrame` or `MapSourceSlot` more than [`M4_BUDGET`] times,
/// the hook panics, which fails the test. Both points fire holding nothing
/// (no latch and no mutex of the pool), so the panic leaves nothing held; a
/// checkpoint thread that panics there is joined by its controller. Every
/// hook this file installs is wrapped in it.
fn m4_budget(inner: Hook) -> Hook {
    let looks: Arc<Mutex<std::collections::HashMap<PageKey, usize>>> = Arc::default();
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

/// Two hooks as one: `first` fires, then `second`.
fn both(first: Hook, second: Hook) -> Hook {
    Arc::new(move |point, key, frame| {
        first(point, key, frame);
        second(point, key, frame);
    })
}

/// S3's checkpoint ([`s1_checkpoint`]) under the M4 step budget, for a test
/// whose checkpoint runs on the test's own thread.
fn checkpoint(pool: &Pool<WbFile, StdPrimitives>) -> Result<ImageMapRoot, String> {
    pool.set_hook(Some(m4_budget(Arc::new(|_, _, _| {}))));
    let root = s1_checkpoint(pool);
    pool.set_hook(None);
    root.map_err(said)
}

/// The slot oracle of a test that predicts allocations: `WbOracle`, written
/// from S-STORE §4.3–§4.5 and nothing in `slots.rs`, kept in step by hand
/// with every write the test makes.
struct Slots(WbOracle);

impl Slots {
    /// The oracle of a `ckpt_fixture` state after its flip (epoch 2): every
    /// write the log holds is an eviction in epoch 1 of a page whose
    /// superseded home carried the same epoch, which §4.4 frees, and no
    /// MapLeaf's home is listed.
    fn of_ckpt_fixture(file: &WbFile) -> Result<Slots, String> {
        let mut oracle = WbOracle::new(PS, 600, 1);
        for w in file.writes() {
            let slot = w.offset / PS64;
            match (w.kind, w.epoch) {
                (KIND_LEAF, 1) => oracle.wrote(KIND_LEAF, w.id, slot, 1),
                (KIND_MAPLEAF, 1) => oracle.wrote_mapleaf(w.id, slot, 1, false),
                (kind, epoch) => {
                    return Err(format!(
                        "a write of kind {kind} at epoch {epoch} in the fixture's log, which \
                         only epoch-1 evictions make"
                    ));
                }
            }
        }
        oracle.flip();
        Ok(Slots(oracle))
    }

    /// The lowest free slot the next allocation hands out (§4.5).
    fn predict(&self) -> u64 {
        self.0.predict_alloc()
    }

    /// A page `x` was written by its eviction in the current epoch: its home
    /// moves, and its superseded home is freed iff its entry carried the
    /// current epoch (§4.4).
    fn page_evicted(&mut self, file: &WbFile, x: u64) -> Result<(), String> {
        let Some((slot, epoch)) = last_write(file, KIND_LEAF, x) else {
            return Err(format!("page {x} was never written"));
        };
        if self.0.e != epoch {
            return Err(format!(
                "page {x}'s last write carries epoch {epoch}, not the oracle's {}",
                self.0.e
            ));
        }
        self.0.wrote(KIND_LEAF, x, slot, epoch);
        Ok(())
    }

    /// MapLeaf `i` was written by its eviction, its superseded home freed iff
    /// that home's entry carried the current epoch or `listed` says the list
    /// does not name it (§4.4's last paragraph).
    fn mapleaf_evicted(&mut self, file: &WbFile, i: u64, listed: bool) -> Result<(), String> {
        let Some((slot, epoch)) = last_write(file, KIND_MAPLEAF, i) else {
            return Err(format!("MapLeaf {i} was never written"));
        };
        self.0.wrote_mapleaf(i, slot, epoch, listed);
        Ok(())
    }

    /// A write that moved no home took a fresh slot: the map phase's, a
    /// copy's or a claim's.
    fn taken(&mut self, slot: u64) {
        slot_taken(&mut self.0, slot);
    }

    /// Every write of `file`'s log since `from` moved no home (the map
    /// phase's writes, a checkpoint made): each took a fresh slot.
    fn phase_taken(&mut self, file: &WbFile, from: usize) {
        for w in &file.writes()[from..] {
            slot_taken(&mut self.0, w.offset / PS64);
        }
    }

    /// The pool's answer for every slot of the file against the oracle's:
    /// `Fixed`, `Reserved`, `Free` or `Used`, field for field.
    fn agree(&self, pool: &Pool<WbFile, StdPrimitives>) -> Result<(), String> {
        for slot in 3..600u64 {
            let got = pool.slot_use(slot).map_err(said)?;
            let want = self.0.use_of(slot);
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
        Ok(())
    }
}

/// The reserve frame of index `i`, with `N` checked to be 41 (`F` 46, `R` 5,
/// `n` 3).
fn reserve_frame(pool: &Pool<WbFile, StdPrimitives>, i: u32) -> Result<FrameId, String> {
    let frames = pool.reserve_frames();
    if frames.start != 41 || frames.len() != 5 {
        return Err(format!("the reserve is {frames:?}, not 41..46"));
    }
    Ok(FrameId(frames.start + i))
}

/// `ckpt_fixture`'s state where more LPIDs are made than its 41 ordinary
/// frames hold at once (card A-3c-C-D, Work 6, 7 and 18: `lpids` 39 and 63):
/// the fixture's own steps and markers (A-3c-C-B, Work 8), with each page
/// evicted as soon as it is made. Made in one go, 39 pages and their MapLeafs
/// overflow the 41 frames, the frame acquisition evicts the earliest pages
/// itself, and the fixture's own `evict_out` of a page already gone refuses
/// (`Invalid("no frame holds ...")`), so the fixture answers `Err` there.
/// Every page still ends evicted, its home at epoch 1; every MapLeaf evicted
/// and clean, but for those of `unwritten`, left dirty and with no home; the
/// dirty pages and MapLeafs as the fixture makes them; and the flip (image 1;
/// `e` = 2). Only the slots' numbers differ from the fixture's,
/// and no test predicts slots on this state. The pool and its file.
fn wide_fixture(
    lpids: u64,
    dirty_pages: &[u64],
    dirty_mapleafs: &[u64],
    unwritten: &[u64],
) -> Result<(Arc<WbFile>, Pool<WbFile, StdPrimitives>), String> {
    let (file, pool) = wb_pool::<StdPrimitives>(46, 4, 600, 1, H_MIN_TEST)?;
    for x in 1..=lpids {
        made_and_evicted(
            &pool,
            x,
            u8::try_from(0x10 + x % 0x30).map_err(|_| "no marker byte")?,
        )?;
    }
    for i in 0..=lpids.saturating_sub(1) / 4 {
        if !unwritten.contains(&i) && pool.frame_of(mapleaf(i)).map_err(said)?.is_some() {
            evicted(&pool, mapleaf(i))?;
        }
    }
    for &x in dirty_pages {
        let p = pin(&pool, lpid(x), &Hold::nothing()).map_err(said)?;
        s3_touch(
            &pool,
            &p,
            u8::try_from(0x80 + x % 0x40).map_err(|_| "no marker byte")?,
        )
        .map_err(said)?;
        drop(p);
    }
    for &i in dirty_mapleafs {
        let p = pin(&pool, lpid(4 * i + 1), &Hold::nothing()).map_err(said)?;
        s3_touch(
            &pool,
            &p,
            u8::try_from(0x40 + i).map_err(|_| "no marker byte")?,
        )
        .map_err(said)?;
        drop(p);
        evict_out(&pool, lpid(4 * i + 1)).map_err(said)?;
    }
    if s1_flip(&pool).map_err(said)? != 2 {
        return Err("the fixture's flip gave an epoch other than 2".to_string());
    }
    Ok((file, pool))
}

/// Whether the store is poisoned, as an error saying the class.
fn no_poison(pool: &Pool<WbFile, StdPrimitives>) -> Result<(), String> {
    match pool.poison().class() {
        None => Ok(()),
        Some(class) => Err(format!("the store is poisoned: {class:?}")),
    }
}

// ---- 1. t_step2_waits_for_claimed_copy ----

/// What `t_step2_waits_for_claimed_copy`'s controller recorded.
#[derive(Debug)]
struct Claimed {
    /// W's first event.
    first: Event,
    /// The frame of W's candidate, at its pause.
    candidate: Option<FrameId>,
    /// The reserve and the list at W's pause, and who held the two latches.
    at_pause: Option<ClaimPause>,
    /// C's first queueing or phase report.
    deciding: Event,
    /// W's first touch.
    r_w: Result<(), String>,
    /// C's checkpoint.
    r_c: Result<ImageMapRoot, String>,
}

/// The state at a claim's pause at `ClaimWritten`.
#[derive(Debug)]
struct ClaimPause {
    /// Whether the reserve's index still finds the copy.
    found: Result<Option<u32>, String>,
    /// What the reserve's slot 0 holds.
    slot: Result<ReserveSlotInfo, String>,
    /// Whether the list holds the copy's record.
    record: Result<Option<Ref>, String>,
    /// How many writes the register holds.
    in_flight: Result<u32, String>,
    /// Who holds the claimed frame's latch.
    reserve_holders: Result<Holders, String>,
    /// Who holds the first-touched page's latch.
    page_holders: Result<Holders, String>,
}

/// Take the reserve's and the list's state and the two latches' holders, as
/// a paused claim leaves them: the copy in frame `f`, the page `key`.
fn claim_pause(
    pool: &Pool<WbFile, StdPrimitives>,
    key: PageKey,
    image: ImageKey,
    f: FrameId,
) -> Result<ClaimPause, String> {
    let page = frame_of(pool, key).map_err(said);
    Ok(ClaimPause {
        found: pool.reserve_find(image).map_err(said),
        slot: pool.reserve_slot(0).map_err(said),
        record: pool.image_record(image).map_err(said),
        in_flight: pool.image_list_info().map(|i| i.in_flight).map_err(said),
        reserve_holders: pool.latch_info(f).map(|i| i.holders).map_err(said),
        page_holders: match page {
            Ok(page) => pool.latch_info(page).map(|i| i.holders).map_err(said),
            Err(e) => Err(e),
        },
    })
}

/// 1 `t_step2_waits_for_claimed_copy` (card A-3c-C-D, Work 1; S-STORE §15
/// I-CKPT-AT-T: "a hook pauses a writer that has claimed an epoch-`k` copy
/// (§5.6 "Reserve") after the copy's write and before its image-record
/// append, just as step 2's data phase reaches its end. Step 2 must wait, and
/// image `k` must hold the copy's content"; §13 step 2: "Step 2's data phase
/// ends only when no epoch-`k` content is outstanding: it waits on a latched
/// frame (§5.6's claim and install)"): W's first touch of MapLeaf 2 claims
/// page 1's copy and is paused at `ClaimWritten`, holding the claimed
/// frame's latch; C's D2 must queue on that frame before its map phase
/// starts. Mutants STEP2-NO-WAIT, IMAGE-RECORD-AFTER-RELEASE.
#[test]
fn t_step2_waits_for_claimed_copy() {
    t_step2_waits_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_waits_for_claimed_copy`'s controller.
fn t_step2_waits_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5], &[2], false)?;
    let oracle = fixture_oracle(31, &[1, 2, 3, 4, 5], &[2])?;
    // Copies of pages 1..5: the reserve is full, page 1's the oldest, in
    // frame `N`.
    copies(&pool, 1..=5)?;
    let f_n = reserve_frame(&pool, 0)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::ClaimWritten, lpid(1));
    pz.report(HookPoint::LatchQueued, NO_KEY);
    pz.report(HookPoint::LatchQueued, mapleaf(2));
    pz.report(HookPoint::MapPhaseStarted, NO_KEY);
    let run = thread::scope(|s| -> Result<Claimed, String> {
        let _release = ReleaseAllOnDrop(&pz);
        // W: its first touch of MapLeaf 2 claims the oldest copy, page 1's.
        let w = spawn(s, &pz, "W", || {
            first_touch(&pool, mapleaf(2), 0).map_err(said)
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::ClaimWritten, lpid(1)) {
            pz.release_all();
            return Ok(Claimed {
                first,
                candidate: None,
                at_pause: None,
                deciding: Event::Disconnected,
                r_w: joined(w.join())?,
                r_c: Err("C did not run".into()),
            });
        }
        let candidate = arrived_frame(&first);
        // W holds frame `N`'s latch and MapLeaf 2's exclusive latch, before
        // its append: the copy is `Claiming`, in the index, in no record, and
        // its frame is registered.
        let at_pause = claim_pause(&pool, mapleaf(2), ImageKey::Lpid(1), f_n).ok();
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        // The first of C's queueing on a latch, its map phase's start, and
        // its end.
        let deciding = loop {
            let ev = pz.next_event();
            let end = matches!(ev, Event::Done("C") | Event::Disconnected);
            let hit = matches!(ev, Event::Seen(HookPoint::LatchQueued, _, _))
                || seen(&ev, HookPoint::MapPhaseStarted, NO_KEY);
            if hit || end {
                break ev;
            }
        };
        // W is released wherever C got to: nothing is left paused.
        pz.release(HookPoint::ClaimWritten, lpid(1));
        let r_w = joined(w.join())?;
        let r_c = joined(c.join())?;
        Ok(Claimed {
            first,
            candidate,
            at_pause,
            deciding,
            r_w,
            r_c,
        })
    })?;
    let Claimed {
        first,
        candidate,
        at_pause,
        deciding,
        r_w,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::ClaimWritten, lpid(1)) {
        return Err(format!("W's first event was {first:?}"));
    }
    if candidate != Some(f_n) {
        return Err(format!("W's candidate is frame {candidate:?}, not frame N"));
    }
    let Some(at_pause) = at_pause else {
        return Err("no state was recorded at W's pause".into());
    };
    if at_pause.found != Ok(Some(0)) {
        return Err(format!(
            "at the pause reserve_find(Lpid(1)) is {:?}, not Some(0): the claimed copy is not \
             findable",
            at_pause.found
        ));
    }
    if at_pause.slot
        != Ok(ReserveSlotInfo::Claiming {
            key: ImageKey::Lpid(1),
            content_epoch: 1,
            seq: 0,
        })
    {
        return Err(format!(
            "at the pause slot 0 holds {:?}, not page 1's copy being claimed",
            at_pause.slot
        ));
    }
    if at_pause.record != Ok(None) {
        return Err(format!(
            "at the pause the list already holds {:?}",
            at_pause.record
        ));
    }
    if at_pause.in_flight != Ok(1) {
        return Err(format!(
            "at the pause the register holds {:?} writes, not the claim's",
            at_pause.in_flight
        ));
    }
    if at_pause.reserve_holders != Ok(Holders::Exclusive) {
        return Err(format!(
            "frame N's latch is held by {:?}, not by the claim exclusively",
            at_pause.reserve_holders
        ));
    }
    if at_pause.page_holders != Ok(Holders::Exclusive) {
        return Err(format!(
            "MapLeaf 2's latch is held by {:?}, not by W exclusively",
            at_pause.page_holders
        ));
    }
    let want = Event::Seen(HookPoint::LatchQueued, NO_KEY, f_n);
    if deciding != want {
        return Err(format!(
            "C's first event was {deciding:?}, not its queueing on frame N's latch: the data \
             phase did not wait for the claim"
        ));
    }
    r_w.map_err(|e| format!("W's first touch: {e}"))?;
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    // The claim's write is the last of page 1 in the log, at epoch 1, and
    // image 1 names its slot for page 1.
    let (s_c, epoch) =
        last_write(&file, KIND_LEAF, 1).ok_or("the claim wrote no page for page 1")?;
    if epoch != 1 || marker_at(&file, s_c)? != 0x81 {
        return Err(format!(
            "the claim's write of page 1 is at slot {s_c} with header epoch {epoch} and marker \
             {:#x}",
            marker_at(&file, s_c)?
        ));
    }
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&1) != Some(&0x81) || !read.slots.contains(&s_c) {
        return Err(format!(
            "image 1 gives page 1 the marker {:?} and names the claim's slot {}: {:?}",
            read.markers.get(&1),
            s_c,
            read.slots.contains(&s_c)
        ));
    }
    no_poison(&pool)
}

// ---- 2. t_step2_slot ----

/// 2 `t_step2_slot` (Work 2; S-STORE §15 I-CKPT-AT-T: "A slot variant forces
/// slot allocations from a pool at its minimum after the claim's append and
/// before the map phase runs"): the claim's slot stays `Used`, three new
/// pages' evictions land where `WbOracle` predicts, and image 1 holds page
/// 1's copy. Mutant IMAGE-SLOT-REUSED.
#[test]
fn t_step2_slot() {
    t_step2_slot_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_slot`'s body.
fn t_step2_slot_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5], &[2], false)?;
    let mut oracle = fixture_oracle(31, &[1, 2, 3, 4, 5], &[2])?;
    copies(&pool, 1..=5)?;
    let mut slots = Slots::of_ckpt_fixture(&file)?;
    // W's claim of page 1's copy: the record names a fresh slot, and no
    // home moved.
    first_touch(&pool, mapleaf(2), 0).map_err(said)?;
    let s_c = pool
        .image_record(ImageKey::Lpid(1))
        .map_err(said)?
        .ok_or("the claim of page 1's copy left no record")?
        .slot;
    let use_after_claim = pool.slot_use(s_c).map_err(said)?;
    let (written, epoch) = last_write(&file, KIND_LEAF, 1).ok_or("the claim wrote no page")?;
    if (written, epoch) != (s_c, 1) {
        return Err(format!(
            "the claim's write is at slot {written} at epoch {epoch}, not the record's {s_c} at \
             1"
        ));
    }
    slots.taken(s_c);
    // X: three new pages, each evicted, the oracle predicting each slot.
    let mut landed = Vec::new();
    for n in 0..3u64 {
        let want = slots.predict();
        let marker = u8::try_from(0xD0 + n).map_err(|_| "no marker byte")?;
        let (x, p) = s3_new_page(&pool, marker).map_err(said)?;
        drop(p);
        if x != 32 + n {
            return Err(format!("the page made is LPID {x}, not {}", 32 + n));
        }
        evict_out(&pool, lpid(x)).map_err(said)?;
        let (slot, _) = last_write(&file, KIND_LEAF, x)
            .ok_or_else(|| format!("page {x}'s eviction wrote nothing"))?;
        landed.push((x, want, slot));
        slots.page_evicted(&file, x)?;
        oracle.wrote(x, marker);
    }
    if use_after_claim != SlotUse::Used {
        return Err(format!(
            "slot {s_c}, which only the list names, is {use_after_claim:?} right after the \
             claim's append"
        ));
    }
    for &(x, want, slot) in &landed {
        if want != slot {
            return Err(format!(
                "page {x}'s eviction wrote slot {slot}, where the oracle predicted {want}"
            ));
        }
    }
    if pool.map_shape().map_err(said)?.root_level != 2 {
        return Err("the map's root is not at level 2 after MapLeaf 8 was made".into());
    }
    let before = file.writes().len();
    let root = checkpoint(&pool)?;
    slots.phase_taken(&file, before);
    slots.agree(&pool)?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&1) != Some(&0x81) || read.mapped.contains(&32) {
        return Err(format!(
            "image 1 gives page 1 the marker {:?} and maps 32: {:?}",
            read.markers.get(&1),
            read.mapped.contains(&32)
        ));
    }
    no_poison(&pool)
}

// ---- 3. t_step2_map_copy ----

/// 3 `t_step2_map_copy` (Work 3; S-STORE §15 I-CKPT-AT-T: "A map-copy
/// variant evicts in epoch `k+1` a page that MapLeaf M maps, so that M is
/// copied, and has a claim evict M's epoch copy before step 2's data phase
/// writes another page that M maps"): MapLeaf 1's copy is claimed and
/// recorded before D1 adopts page 6 into it, so the map phase builds
/// MapLeaf 1 from the record, with page 7 at its epoch-1 home. Mutants
/// MAP-PHASE-DROPS-CLAIMED-COPY, MAP-SOURCE-UNCHECKED.
#[test]
fn t_step2_map_copy() {
    t_step2_map_copy_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_map_copy`'s body.
fn t_step2_map_copy_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 6], &[1, 3], false)?;
    let mut oracle = fixture_oracle(31, &[1, 2, 3, 4, 6], &[1, 3])?;
    // A copy of MapLeaf 1, the oldest.
    first_touch(&pool, mapleaf(1), 0).map_err(said)?;
    // Page 7, under MapLeaf 1, evicted in epoch 2: MapLeaf 1's entry names
    // an epoch-2 home.
    touched_and_evicted(&pool, 7, 0xC7)?;
    oracle.wrote(7, 0xC7);
    copies(&pool, 1..=4)?;
    // MapLeaf 3's first touch claims MapLeaf 1's copy: record `Map { 0, 1 }`.
    first_touch(&pool, mapleaf(3), 0).map_err(said)?;
    let record = pool
        .image_record(ImageKey::map(0, 1))
        .map_err(said)?
        .ok_or("the claim of MapLeaf 1's copy left no record")?;
    if record.epoch != 1 {
        return Err(format!("MapLeaf 1's record carries epoch {}", record.epoch));
    }
    let phase = step(&pool, pool.step2_data())?;
    if (phase.written, phase.adopted, phase.copies_written) != (1, 1, 4) {
        return Err(format!(
            "the data phase wrote, adopted and copied {:?}, not page 6 and the four copies",
            phase
        ));
    }
    pool.set_hook(Some(m4_budget(Arc::new(|_, _, _| {}))));
    let root = pool.step2_map();
    pool.set_hook(None);
    let root = step(&pool, root)?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    let got = [
        read.markers.get(&7).copied(),
        read.markers.get(&5).copied(),
        read.markers.get(&6).copied(),
    ];
    if got != [Some(0x17), Some(0x41), Some(0x86)] {
        return Err(format!(
            "image 1 gives pages 7, 5 and 6 the markers {got:?}, not 0x17 (the epoch-1 home, not \
             the claimed copy's 0xC7), 0x41 and 0x86"
        ));
    }
    no_poison(&pool)
}

// ---- 4. t_step2_current_home ----

/// 4 `t_step2_current_home` (Work 4; S-STORE §15 I-CKPT-AT-T: "A
/// current-home variant has a §5.2 previous-epoch eviction write MapLeaf M,
/// dirty at the flip with no dirty page it maps, to slot `s1`, which becomes
/// M's current home; after the map phase has rewritten M, slot allocations
/// from a pool at its minimum reach `s1`, M is dropped and reloaded through
/// the current map ... Then, in epoch `k+1`, M is mutated and evicted again:
/// once that write has moved M's current home, `s1`, an eviction home of M
/// that no image names, is free, and the next allocation, no lower slot being
/// free, takes it"): `s1` is the MapLeaf's current home, which M5 must not
/// free, and which its next eviction frees. Mutants MAP-HOME-SLOT-REUSED,
/// MAPLEAF-HOME-LEAKED.
#[test]
fn t_step2_current_home() {
    t_step2_current_home_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_current_home`'s body.
fn t_step2_current_home_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[2], false)?;
    let mut oracle = fixture_oracle(31, &[], &[2])?;
    let mut slots = Slots::of_ckpt_fixture(&file)?;
    // The previous-epoch eviction of MapLeaf 2: a write to `s1`, its record
    // `Map { 0, 2 }`, and `s1` its current home.
    evicted(&pool, mapleaf(2))?;
    let s1 = pool
        .image_record(ImageKey::map(0, 2))
        .map_err(said)?
        .ok_or("the previous-epoch write of MapLeaf 2 left no record")?;
    let current = pool.latch_leaf_parent(2).map_err(said)?.leaf_ref();
    if current != s1 || s1.epoch != 1 {
        return Err(format!(
            "MapLeaf 2's current home is {current:?} and its record {s1:?}"
        ));
    }
    slots.mapleaf_evicted(&file, 2, false)?;
    let before = file.writes().len();
    let root = checkpoint(&pool)?;
    slots.phase_taken(&file, before);
    let use_after_c = pool.slot_use(s1.slot).map_err(said)?;
    // Three new pages evicted, the oracle predicting each slot.
    let mut landed = Vec::new();
    for n in 0..3u64 {
        let want = slots.predict();
        let marker = u8::try_from(0xD0 + n).map_err(|_| "no marker byte")?;
        made_and_evicted(&pool, 32 + n, marker)?;
        let (slot, _) = last_write(&file, KIND_LEAF, 32 + n)
            .ok_or_else(|| format!("page {}'s eviction wrote nothing", 32 + n))?;
        landed.push((32 + n, want, slot));
        slots.page_evicted(&file, 32 + n)?;
        oracle.wrote(32 + n, marker);
    }
    // The reload of MapLeaf 2 through the current map: the pin is dropped
    // before the test goes on.
    let reloaded = match pin(&pool, mapleaf(2), &Hold::nothing()) {
        Ok(p) => {
            let out = (|| -> Result<Ref, String> {
                let g = step(&pool, p.latch_shared())?;
                let on_file = file.peek(s1.slot * PS64, PS as usize).map_err(said)?;
                if g[..] != on_file[..] {
                    return Err("the reloaded frame does not hold the page at s1".to_string());
                }
                nucleus_store::map::map_ref(&g, &geom()?, 1).map_err(said)
            })();
            drop(p);
            out
        }
        Err(e) => Err(said(e)),
    };
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    // The second eviction: MapLeaf 2, taken by image 1, is mutated by page
    // 9's touch and eviction, then evicted.
    touched_and_evicted(&pool, 9, 0x99)?;
    oracle.wrote(9, 0x99);
    slots.page_evicted(&file, 9)?;
    evicted(&pool, mapleaf(2))?;
    slots.mapleaf_evicted(&file, 2, false)?;
    let use_after_second = pool.slot_use(s1.slot).map_err(said)?;
    let moved = pool.latch_leaf_parent(2).map_err(said)?.leaf_ref();
    // New pages evicted until the allocation the oracle predicts at `s1` is
    // made there.
    let mut at_s1 = None;
    for n in 0..NEW_PAGES {
        let want = slots.predict();
        let marker = u8::try_from(0xE0 + n).map_err(|_| "no marker byte")?;
        let (x, p) = s3_new_page(&pool, marker).map_err(said)?;
        drop(p);
        evict_out(&pool, lpid(x)).map_err(said)?;
        let (slot, _) = last_write(&file, KIND_LEAF, x)
            .ok_or_else(|| format!("page {x}'s eviction wrote nothing"))?;
        slots.page_evicted(&file, x)?;
        oracle.wrote(x, marker);
        if slot != want {
            return Err(format!(
                "page {x}'s eviction wrote slot {slot}, where the oracle predicted {want}"
            ));
        }
        if slot == s1.slot {
            at_s1 = Some(x);
            break;
        }
    }
    slots.agree(&pool)?;
    // The assertions, after every step ran.
    if use_after_c != SlotUse::Used {
        return Err(format!(
            "slot {}, the record's slot and MapLeaf 2's current home, is {use_after_c:?} right \
             after C",
            s1.slot
        ));
    }
    for &(x, want, slot) in &landed {
        if want != slot {
            return Err(format!(
                "page {x}'s eviction wrote slot {slot}, where the oracle predicted {want}: the \
                 listed slot was taken"
            ));
        }
        if slot == s1.slot {
            return Err("a new page was written at s1 after C".to_string());
        }
    }
    let entry = reloaded?;
    let home = marker_at(&file, entry.slot)?;
    if home != 0x42 {
        return Err(format!(
            "the reloaded MapLeaf 2's entry for page 9 names a slot holding {home:#x}, not \
             0x42"
        ));
    }
    if read.markers.get(&9) != Some(&0x42) {
        return Err(format!(
            "image 1 gives page 9 the marker {:?}, not 0x42",
            read.markers.get(&9)
        ));
    }
    if use_after_second != SlotUse::Free {
        return Err(format!(
            "slot {}, an eviction home of MapLeaf 2 that no image names, is {use_after_second:?} \
             once its write moved the current home to {moved:?}",
            s1.slot
        ));
    }
    let x = at_s1.ok_or_else(|| {
        format!("no allocation landed at s1 in {NEW_PAGES} new pages after the second eviction")
    })?;
    let (slot, _) = last_write(&file, KIND_LEAF, x).ok_or("the page at s1 was never written")?;
    if slot != s1.slot {
        return Err(format!("page {x} was written at {slot}, not at s1"));
    }
    check_image(&file, root, &oracle, 1, &pool, 2)?;
    no_poison(&pool)
}

// ---- 5. t_step2_victim ----

/// What `t_step2_victim`'s controller recorded.
#[derive(Debug)]
struct Victimized {
    /// X's first event.
    first: Event,
    /// The register, the list and the victim's latch at X's pause.
    at_pause: Option<(Found<u32>, Record, Held)>,
    /// Whether C's map phase started before its first queueing.
    started: bool,
    /// The drain's waits: each the frame it named.
    drains: Vec<FrameId>,
    /// C's first queueing or its end.
    deciding: Event,
    /// X's eviction.
    r_x: Result<(), String>,
    /// C's checkpoint.
    r_c: Result<ImageMapRoot, String>,
}

/// 5 `t_step2_victim` (Work 5; S-STORE §15 I-CKPT-AT-T: "A victim variant
/// pauses a §5.2 previous-epoch victim after its write and before its
/// image-record append, so that step 2's data phase finds the victim latched
/// by its evictor and leaves it to that evictor (§5.2) as the data phase
/// ends"): D1 passes the registered victim, and the map phase's drain waits
/// on it. Mutants MAP-PHASE-SKIPS-VICTIM, PREV-EPOCH-NOT-REGISTERED (card
/// evidence re-applied).
#[test]
fn t_step2_victim() {
    t_step2_victim_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_victim`'s controller: X is the previous-epoch eviction of page
/// 7, held at `VictimWritten`; C the checkpoint.
fn t_step2_victim_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[7], &[], false)?;
    let oracle = fixture_oracle(31, &[7], &[])?;
    s3_touch_leaves(&pool, &[1]).map_err(said)?;
    let f7 = frame_of(&pool, lpid(7)).map_err(said)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::VictimWritten, lpid(7));
    pz.report(HookPoint::LatchQueued, lpid(7));
    pz.report(HookPoint::MapPhaseStarted, NO_KEY);
    pz.report(HookPoint::MapDrainWait, NO_KEY);
    let run = thread::scope(|s| -> Result<Victimized, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let x = spawn(s, &pz, "X", || {
            evict(&pool, lpid(7)).map(|_| ()).map_err(said)
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::VictimWritten, lpid(7)) {
            pz.release_all();
            return Ok(Victimized {
                first,
                at_pause: None,
                started: false,
                drains: Vec::new(),
                deciding: Event::Disconnected,
                r_x: joined(x.join())?,
                r_c: Err("C did not run".into()),
            });
        }
        // X holds page 7's latch and its gate try; the page is written to
        // `s_v` and registered, in no record.
        let at_pause = Some((
            pool.image_list_info().map(|i| i.in_flight).map_err(said),
            pool.image_record(ImageKey::Lpid(7)).map_err(said),
            pool.latch_info(f7).map(|i| i.holders).map_err(said),
        ));
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let mut started = false;
        let mut drains = Vec::new();
        let deciding = loop {
            let ev = pz.next_event();
            match &ev {
                Event::Seen(HookPoint::MapPhaseStarted, ..) => started = true,
                Event::Seen(HookPoint::MapDrainWait, _, f) => drains.push(*f),
                Event::Seen(HookPoint::LatchQueued, _, _)
                | Event::Done("C")
                | Event::Disconnected => break ev,
                _ => {}
            }
        };
        pz.release(HookPoint::VictimWritten, lpid(7));
        let r_x = joined(x.join())?;
        let r_c = joined(c.join())?;
        Ok(Victimized {
            first,
            at_pause,
            started,
            drains,
            deciding,
            r_x,
            r_c,
        })
    })?;
    let Victimized {
        first,
        at_pause,
        started,
        drains,
        deciding,
        r_x,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::VictimWritten, lpid(7)) {
        return Err(format!("X's first event was {first:?}"));
    }
    let Some((in_flight, record, holders)) = at_pause else {
        return Err("no state was recorded at X's pause".into());
    };
    if in_flight != Ok(1) || record != Ok(None) || holders != Ok(Holders::Exclusive) {
        return Err(format!(
            "at X's pause the register holds {in_flight:?}, the list {record:?} and page 7's \
             latch {holders:?}"
        ));
    }
    let want = Event::Seen(HookPoint::LatchQueued, lpid(7), f7);
    if deciding != want {
        return Err(format!(
            "C's first queueing was {deciding:?}, not on page 7's frame after its map phase \
             started"
        ));
    }
    if !started || drains != [f7] {
        return Err(format!(
            "C's map phase started before the queueing: {started}; its drain waited on \
             {drains:?}, not once on page 7's frame"
        ));
    }
    r_x.map_err(|e| format!("X's eviction: {e}"))?;
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&7) != Some(&0x87) {
        return Err(format!(
            "image 1 gives page 7 the marker {:?}, not 0x87",
            read.markers.get(&7)
        ));
    }
    no_poison(&pool)
}

// ---- 6. t_step2_source ----

/// 6 `t_step2_source` (Work 6; S-STORE §15 I-CKPT-AT-T: "A source variant
/// pauses the map phase after it finds no epoch copy of MapLeaf M and before
/// it latches M's frame, while a writer first-touches M, which installs M's
/// epoch copy, and a claim evicts that copy"): C found no copy of MapLeaf 3;
/// W's steps make and claim the copy; C's frame is at `k+1`, so the record is
/// its source. Mutant MAP-SOURCE-UNCHECKED.
#[test]
fn t_step2_source() {
    t_step2_source_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_source`'s controller: C is the map phase, paused after its
/// first look for a copy of MapLeaf 3; W's steps run on the controller.
fn t_step2_source_case() -> Result<(), String> {
    let (file, pool) = wide_fixture(39, &[], &[3, 4, 5, 6, 7, 8], &[])?;
    let mut oracle = fixture_oracle(39, &[], &[3, 4, 5, 6, 7, 8])?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapSourceFrame, mapleaf(3));
    let r_c = thread::scope(|s| -> Result<Result<ImageMapRoot, String>, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(3)) {
            pz.release_all();
            return Ok(Err(format!("C's first event was {first:?}")));
        }
        // C found no copy of MapLeaf 3 and holds nothing: W's steps.
        let w = (|| -> Result<(), String> {
            first_touch(&pool, mapleaf(3), 0).map_err(said)?;
            touched_and_evicted(&pool, 14, 0xCE)?;
            oracle.wrote(14, 0xCE);
            for i in [4u64, 5, 6, 8] {
                first_touch(&pool, mapleaf(i), 0).map_err(said)?;
            }
            first_touch(&pool, mapleaf(7), 0).map_err(said)?;
            Ok(())
        })();
        if let Err(e) = w {
            pz.release_all();
            return Err(format!("W's steps: {e}; C: {:?}", joined(c.join())?));
        }
        if pool
            .reserve_find(ImageKey::map(0, 3))
            .map_err(said)?
            .is_some()
        {
            pz.release_all();
            return Err(format!(
                "a copy of MapLeaf 3 is still in the reserve; C: {:?}",
                joined(c.join())?
            ));
        }
        let record = pool.image_record(ImageKey::map(0, 3)).map_err(said)?;
        pz.release(HookPoint::MapSourceFrame, mapleaf(3));
        release_until_c_done(&pz);
        let r_c = joined(c.join())?;
        Ok(record
            .ok_or_else(|| "the claim of MapLeaf 3's copy left no record".to_string())
            .and_then(|record| {
                if record.epoch != 1 {
                    Err(format!("MapLeaf 3's record carries epoch {}", record.epoch))
                } else {
                    r_c
                }
            }))
    })??;
    let root = r_c;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&14) != Some(&0x1E) {
        return Err(format!(
            "image 1 gives page 14 the marker {:?}, not 0x1E",
            read.markers.get(&14)
        ));
    }
    no_poison(&pool)
}

// ---- 7. t_step2_namespace ----

/// 7 `t_step2_namespace` (Work 7; S-STORE §15 I-CKPT-AT-T: "A namespace
/// variant lists, in one checkpoint, a record for LPID `n` and one for the
/// MapLeaf at leaf-level position `n` (a claimed copy of it), and adds a
/// radix level in epoch `k+1` before the map phase runs (I-MAP-GROW, §4.1
/// "Growth")"; §4.1: "image `k` is built up to the root and level that step
/// 0 recorded ... a level added in epoch `k+1` is not part of image `k`";
/// §13 step 2: a map page's record is "keyed apart from LPIDs ... counted
/// from the leaf level"): records `Lpid(2)` and `Map { 0, 2 }` both apply, and
/// image 1's root is the one step 0 recorded, at level 2, though the map's
/// root moved to level 3. Mutants MAP-POSITION-AS-LPID, MAP-ROOT-CURRENT,
/// MAP-POSITION-FROM-ROOT.
#[test]
fn t_step2_namespace() {
    t_step2_namespace_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_namespace`'s body.
fn t_step2_namespace_case() -> Result<(), String> {
    let (file, pool) = wide_fixture(63, &[2], &[0, 2, 3, 4, 5, 6, 7], &[])?;
    let mut oracle = fixture_oracle(63, &[2], &[0, 2, 3, 4, 5, 6, 7])?;
    // Copies of MapLeafs 2, 4, 5, 6 and 7: MapLeaf 2's the oldest.
    for i in [2u64, 4, 5, 6, 7] {
        first_touch(&pool, mapleaf(i), 0).map_err(said)?;
    }
    // MapLeaf 3's first touch claims MapLeaf 2's copy: record `Map { 0, 2 }`.
    first_touch(&pool, mapleaf(3), 0).map_err(said)?;
    // Page 2's MapLeaf's pre-touch claims MapLeaf 4's copy: record
    // `Map { 0, 4 }`.
    s3_touch_leaves(&pool, &[0]).map_err(said)?;
    if pool.map_shape().map_err(said)?.root_level != 2 {
        return Err("the map's root is not at level 2 for 63 LPIDs".into());
    }
    // X: a new page, LPID 64, whose restart adds level 3 and makes MapLeaf 16
    // under the new root's second child.
    let (x, p) = s3_new_page(&pool, 0xD0).map_err(said)?;
    drop(p);
    if x != 64 {
        return Err(format!("the page made is LPID {x}, not 64"));
    }
    oracle.wrote(64, 0xD0);
    if pool.map_shape().map_err(said)?.root_level != 3 {
        return Err("the map's root is not at level 3 after LPID 64 was made".into());
    }
    let before = pool.image_list_info().map_err(said)?;
    let root = checkpoint(&pool)?;
    if before.records != 2 || before.image != Some(1) {
        return Err(format!(
            "before C the list is {before:?}, not image 1's with the two claimed copies' records"
        ));
    }
    if (root.image, root.level) != (1, 2) {
        return Err(format!(
            "C's root is image {}'s at level {}, not image 1's at level 2, which step 0 \
             recorded",
            root.image, root.level
        ));
    }
    if !pool.image_ref(3, 0).map_err(said)?.is_null() {
        return Err("the level-3 root gained an image ref from image 1".into());
    }
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    let got = [
        read.markers.get(&2).copied(),
        read.markers.get(&9).copied(),
        read.markers.get(&29).copied(),
    ];
    if got != [Some(0x82), Some(0x42), Some(0x47)] {
        return Err(format!(
            "image 1 gives pages 2, 9 and 29 the markers {got:?}, not 0x82, 0x42 and 0x47: the \
             LPID's and the MapLeafs' records did not both apply"
        ));
    }
    no_poison(&pool)
}

// ---- 8. t_step2_adoption ----

/// What the adoption's recording hook saw: every append, with the list's
/// count at it, and every adoption, with the page's record and the entry it
/// replaces.
#[derive(Debug, Default)]
struct AdoptionLog {
    /// `(key, how many records the list held after the append)`.
    appends: Vec<(PageKey, u32)>,
    /// `(page, its record at the adoption, its entry before it)`.
    adoptions: Vec<(u64, Option<Ref>, Ref)>,
}

/// Lock a test mutex, recovering from poison.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An error for a state the controller never reached, of whatever type the
/// field wants.
fn unreached<T>(what: &str) -> Result<T, String> {
    Err(what.to_string())
}

/// What `t_step2_adoption`'s controller recorded.
#[derive(Debug)]
struct Adopted {
    /// C's first event.
    first: Event,
    /// Page 8's frame before X's eviction, and after its reload.
    frames: (Result<FrameId, String>, Result<FrameId, String>),
    /// The list's record for page 8 once X's eviction ended.
    record: Result<Option<Ref>, String>,
    /// The reloaded page: `(dirty, content epoch)`, read under a try.
    reloaded: Result<Option<(bool, u32)>, String>,
    /// C's checkpoint.
    r_c: Result<ImageMapRoot, String>,
}

/// 8 `t_step2_adoption` (Work 8; S-STORE §15 I-CKPT-AT-T: "An adoption
/// variant pauses step 2's data phase after it picks a dirty page P and
/// before it latches P's frame, while a §5.2 previous-epoch eviction writes
/// and lists P and P is reloaded; a hook asserts that the list holds at most
/// one record per page and that no adoption replaces a home the list names";
/// §13 step 2: "it does not write a page whose epoch-`k` content the list
/// already records: adopting such a write anyway would treat the earlier
/// write's slot as current-only and reusable (§4.4) while image `k`'s map
/// still names it"): C decides under the latch, after the eviction's record.
/// Mutant ADOPT-LISTED-HOME.
#[test]
fn t_step2_adoption() {
    t_step2_adoption_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_adoption`'s controller: C the data phase, paused at
/// `Step2Picked` of page 8; X's steps run on the controller.
fn t_step2_adoption_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[8], &[], false)?;
    let oracle = fixture_oracle(31, &[8], &[])?;
    s3_touch_leaves(&pool, &[2]).map_err(said)?;
    // The hook reads the pool: the pool is shared, and the hook a weak
    // reference to it.
    let pool = Arc::new(pool);
    let weak = Arc::downgrade(&pool);
    let log: Arc<Mutex<AdoptionLog>> = Arc::default();
    let recorder = Arc::clone(&log);
    let hook = m4_budget(Arc::new(move |point, key, _frame| {
        let Some(pool) = weak.upgrade() else {
            return;
        };
        match point {
            HookPoint::ImageAppended => lock(&recorder).appends.push((
                key,
                pool.image_list_info()
                    .map(|i| i.records)
                    .unwrap_or(u32::MAX),
            )),
            HookPoint::Adopting => {
                if let PageKey::Lpid(x) = key {
                    let record = pool.image_record(ImageKey::Lpid(x));
                    let entry = pool.entry_of(x);
                    if let (Ok(record), Ok(entry)) = (record, entry) {
                        lock(&recorder).adoptions.push((x, record, entry));
                    }
                }
            }
            _ => {}
        }
    }));
    let pz = Pauser::new();
    pool.set_hook(Some(both(pz.hook(), hook)));
    pz.pause_at(HookPoint::Step2Picked, lpid(8));
    let run = thread::scope(|s| -> Result<Adopted, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::Step2Picked, lpid(8)) {
            pz.release_all();
            return Ok(Adopted {
                first,
                frames: (Err("X did not run".into()), Err("X did not run".into())),
                record: Err("X did not run".into()),
                reloaded: Err("X did not run".into()),
                r_c: joined(c.join())?,
            });
        }
        let before = frame_of(&pool, lpid(8)).map_err(said);
        // C holds nothing: X evicts page 8 (a previous-epoch write, one
        // record) and reloads it, clean, into the same frame.
        let x = evicted(&pool, lpid(8)).and_then(|()| pin_and_drop(&pool, 8).map_err(said));
        if let Err(e) = x {
            pz.release_all();
            return Err(format!("X's steps: {e}; C: {:?}", joined(c.join())?));
        }
        let after = pool
            .frame_of(lpid(8))
            .map_err(said)
            .and_then(|f| f.ok_or_else(|| "page 8 has no frame after its reload".to_string()));
        let record = pool.image_record(ImageKey::Lpid(8)).map_err(said);
        // The reloaded page: clean, at content epoch 1.
        let reloaded = pool
            .pin_resident(lpid(8))
            .map_err(said)
            .and_then(|p| match p {
                Some(p) => p
                    .try_latch_shared()
                    .map_err(said)
                    .map(|g| g.map(|g| (g.is_dirty(), g.content_epoch()))),
                None => Ok(None),
            });
        pz.release(HookPoint::Step2Picked, lpid(8));
        release_until_c_done(&pz);
        let r_c = joined(c.join())?;
        Ok(Adopted {
            first,
            frames: (before, after),
            record,
            reloaded,
            r_c,
        })
    })?;
    pool.set_hook(None);
    if !arrived(&run.first, HookPoint::Step2Picked, lpid(8)) {
        return Err(format!("C's first event was {:?}", run.first));
    }
    if run.frames.0.is_err() || run.frames.0 != run.frames.1 {
        return Err(format!(
            "page 8's frame is {:?} and {:?}: not reloaded into its own",
            run.frames.0, run.frames.1
        ));
    }
    if run.record?.is_none() {
        return Err("the previous-epoch eviction of page 8 left no record".into());
    }
    if run.reloaded != Ok(Some((false, 1))) {
        return Err(format!(
            "page 8's frame after the reload is {:?}, not a clean page at content epoch 1",
            run.reloaded
        ));
    }
    let root = run.r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let log = lock(&log);
    let appends: Vec<PageKey> = log.appends.iter().map(|(k, _)| *k).collect();
    let listed = log.appends.iter().filter(|(_, n)| *n > 1).count();
    let replaced_listed = log
        .adoptions
        .iter()
        .filter(|(_, record, entry)| *record == Some(*entry))
        .count();
    let adoptions: Vec<u64> = log.adoptions.iter().map(|(x, _, _)| *x).collect();
    drop(log);
    if appends != vec![lpid(8)] {
        return Err(format!(
            "the list's appends were {appends:?}, not one for page 8: a second record for a \
             page the list names"
        ));
    }
    if listed != 0 || replaced_listed != 0 {
        return Err(format!(
            "{listed} append(s) found the list holding more than the one record, and \
             {replaced_listed} adoption(s) replaced a home the list names"
        ));
    }
    if !adoptions.is_empty() {
        return Err(format!(
            "page(s) {adoptions:?} were adopted, where the reloaded page 8 was to be left alone"
        ));
    }
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&8) != Some(&0x88) {
        return Err(format!(
            "image 1 gives page 8 the marker {:?}, not 0x88",
            read.markers.get(&8)
        ));
    }
    no_poison(&pool)
}

// ---- 9. t_step2_allocation ----

/// 9 `t_step2_allocation` (Work 9; S-STORE §15 I-CKPT-AT-T: "An allocation
/// variant runs a checkpoint with a hook that fails any allocation the
/// image-record list or a map-phase buffer makes after open; the checkpoint
/// completes"; §5.7: "reserved at open (R-1), so a checkpoint allocates none
/// of it"): two claims' appends and the map phase's buffers allocate nothing.
/// Mutant IMAGE-LIST-GROWS.
#[test]
fn t_step2_allocation() {
    t_step2_allocation_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_allocation`'s body.
fn t_step2_allocation_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5, 6], &[2, 3], true)?;
    let oracle = fixture_oracle(31, &[1, 2, 3, 4, 5, 6], &[2, 3])?;
    copies(&pool, 1..=5)?;
    step(&pool, first_touch(&pool, mapleaf(2), 0))?;
    step(&pool, first_touch(&pool, mapleaf(3), 0))?;
    step(&pool, evict_out(&pool, lpid(6)))?;
    if pool.image_list_info().map_err(said)?.records != 3 {
        return Err(format!(
            "the list holds {:?} records before the checkpoint, not the two claims' and page \
             6's",
            pool.image_list_info().map_err(said)?.records
        ));
    }
    pool.set_hook(Some(m4_budget(Arc::new(|_, _, _| {}))));
    let root = s1_checkpoint(&pool);
    pool.set_hook(None);
    let root = step(&pool, root)?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&6) != Some(&0x86) {
        return Err(format!(
            "image 1 gives page 6 the marker {:?}, not 0x86",
            read.markers.get(&6)
        ));
    }
    no_poison(&pool)
}

// ---- 10. t_step2_stale_detach ----

/// Every append a recording hook saw, and whether a `MapDetached` of the
/// watched MapLeaf had fired before it.
#[derive(Debug, Default)]
struct Appends {
    /// Whether the map phase detached the watched copy.
    detached: bool,
    /// Each append's key, and whether it came after the detach.
    appends: Vec<(PageKey, bool)>,
}

/// The hook that fills an [`Appends`] for the MapLeaf `watched`.
fn append_log(watched: PageKey) -> (Arc<Mutex<Appends>>, Hook) {
    let log: Arc<Mutex<Appends>> = Arc::default();
    let into = Arc::clone(&log);
    let hook: Hook = Arc::new(move |point, key, _| {
        let mut log = lock(&into);
        match point {
            HookPoint::ImageAppended => {
                let after = log.detached;
                log.appends.push((key, after));
            }
            HookPoint::MapDetached if key == watched => log.detached = true,
            _ => {}
        }
    });
    (log, hook)
}

/// What `t_step2_stale_detach`'s controller recorded.
#[derive(Debug)]
struct StaleDetach {
    /// W's arrival at its candidate.
    first: Event,
    /// C's arrival at the detach.
    second: Event,
    /// What the reserve's slot 0 held at the detach.
    slot_at_detach: Result<ReserveSlotInfo, String>,
    /// W's first touch.
    r_w: Result<(), String>,
    /// Where W installed its copy, once it ended.
    w_claimed: Result<Option<u32>, String>,
    /// The list's records for MapLeafs 3 and 1 once W ended.
    records: (Result<Option<Ref>, String>, Result<Option<Ref>, String>),
    /// C's checkpoint.
    r_c: Result<ImageMapRoot, String>,
}

/// 10 `t_step2_stale_detach` (Work 10; S-STORE §15 I-CKPT-AT-T: "A
/// stale-claimant variant: a claim C chooses MapLeaf M's epoch copy, in
/// frame `f`, as its candidate, and a hook pauses it before its `try_latch`;
/// the map phase then takes and detaches the copy. In a detach form C resumes
/// immediately after the map phase has released `f`'s latch, with the map
/// phase held at that point and so before it returns `f` to the reserve; C
/// wins `f`'s latch, its re-check finds `f` no longer M's epoch copy, and it
/// moves on"; §5.6 "Reserve": a claim "re-checks under it that the frame is
/// still the epoch copy it chose"): the slot is `Detached` under the
/// released latch, and W moves to MapLeaf 3's copy. Mutant
/// MAP-COPY-NOT-DETACHED.
#[test]
fn t_step2_stale_detach() {
    t_step2_stale_detach_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_stale_detach`'s controller: W the claimant, paused at its
/// candidate; C the checkpoint, paused at the detach.
fn t_step2_stale_detach_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[1, 3, 4, 5, 6, 7], false)?;
    let oracle = fixture_oracle(31, &[], &[1, 3, 4, 5, 6, 7])?;
    // Copies of MapLeafs 1, 3, 4, 5 and 6: MapLeaf 1's in frame `N`, the
    // oldest.
    for i in [1u64, 3, 4, 5, 6] {
        first_touch(&pool, mapleaf(i), 0).map_err(said)?;
    }
    let f_n = reserve_frame(&pool, 0)?;
    let (log, recorder) = append_log(mapleaf(1));
    let pz = Pauser::new();
    pool.set_hook(Some(both(pz.hook(), m4_budget(recorder))));
    pz.pause_at(HookPoint::ClaimCandidate, mapleaf(1));
    pz.pause_at(HookPoint::MapDetached, mapleaf(1));
    let run = thread::scope(|s| -> Result<StaleDetach, String> {
        let _release = ReleaseAllOnDrop(&pz);
        // W: its first touch of MapLeaf 7 claims the oldest copy, MapLeaf
        // 1's, in frame `N`.
        let w = spawn(s, &pz, "W", || {
            first_touch(&pool, mapleaf(7), 0).map_err(said)
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::ClaimCandidate, mapleaf(1)) {
            pz.release_all();
            return Ok(StaleDetach {
                first,
                second: Event::Disconnected,
                slot_at_detach: Err("C did not run".into()),
                r_w: joined(w.join())?,
                w_claimed: Err("W did not end".into()),
                records: (Err("W did not end".into()), Err("W did not end".into())),
                r_c: Err("C did not run".into()),
            });
        }
        let candidate = arrived_frame(&first);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let second = pz.next_event();
        if !arrived(&second, HookPoint::MapDetached, mapleaf(1)) {
            pz.release_all();
            let r_w = joined(w.join())?;
            let r_c = joined(c.join())?;
            return Ok(StaleDetach {
                first,
                second,
                slot_at_detach: Err("C was not paused at the detach".into()),
                r_w,
                w_claimed: pool.reserve_find(ImageKey::map(0, 7)).map_err(said),
                records: (
                    pool.image_record(ImageKey::map(0, 3)).map_err(said),
                    pool.image_record(ImageKey::map(0, 1)).map_err(said),
                ),
                r_c,
            });
        }
        // C took MapLeaf 1's copy, detached it and released frame `N`'s
        // latch; the slot is `Detached`, not yet `Free`.
        let slot_at_detach = pool.reserve_slot(0).map_err(said);
        pz.release(HookPoint::ClaimCandidate, mapleaf(1));
        // W ends before C goes on: it wins frame `N`, finds it no copy and
        // claims MapLeaf 3's.
        loop {
            match pz.next_event() {
                Event::Done("W") | Event::Disconnected => break,
                Event::Done(_) | Event::Seen(..) | Event::Arrived(..) => {}
            }
        }
        let r_w = joined(w.join())?;
        let w_claimed = pool.reserve_find(ImageKey::map(0, 7)).map_err(said);
        let records = (
            pool.image_record(ImageKey::map(0, 3)).map_err(said),
            pool.image_record(ImageKey::map(0, 1)).map_err(said),
        );
        pz.release(HookPoint::MapDetached, mapleaf(1));
        release_until_c_done(&pz);
        let r_c = joined(c.join())?;
        let _ = candidate;
        Ok(StaleDetach {
            first,
            second,
            slot_at_detach,
            r_w,
            w_claimed,
            records,
            r_c,
        })
    })?;
    let StaleDetach {
        first,
        second,
        slot_at_detach,
        r_w,
        w_claimed,
        records,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::ClaimCandidate, mapleaf(1)) || arrived_frame(&first) != Some(f_n)
    {
        return Err(format!(
            "W's first event was {first:?}, not its candidate in frame N"
        ));
    }
    if !arrived(&second, HookPoint::MapDetached, mapleaf(1)) || arrived_frame(&second) != Some(f_n)
    {
        return Err(format!(
            "C's first event was {second:?}, not its detach of the copy in frame N"
        ));
    }
    if slot_at_detach != Ok(ReserveSlotInfo::Detached) {
        return Err(format!(
            "at the detach the reserve's slot 0 holds {slot_at_detach:?}, not Detached: the \
             copy was not detached under its latch"
        ));
    }
    r_w.map_err(|e| format!("W's first touch: {e}"))?;
    if w_claimed != Ok(Some(1)) {
        return Err(format!(
            "W's copy of MapLeaf 7 is in the reserve's slot {w_claimed:?}, not slot 1: W did not \
             move on to MapLeaf 3's copy"
        ));
    }
    if records.0.as_ref().ok().is_none_or(|r| r.is_none()) {
        return Err(format!(
            "the list holds {:?} for MapLeaf 3 once W ended, not its claimed copy's record",
            records.0
        ));
    }
    if records.1 != Ok(None) {
        return Err(format!(
            "the list holds {:?} for MapLeaf 1 once W ended: W appended a record for a copy the \
             map phase took",
            records.1
        ));
    }
    let log = lock(&log);
    let late: Vec<PageKey> = log
        .appends
        .iter()
        .filter(|(k, after)| *after && *k == mapleaf(1))
        .map(|(k, _)| *k)
        .collect();
    let all: Vec<(PageKey, bool)> = log.appends.clone();
    drop(log);
    if !late.is_empty() {
        return Err(format!(
            "after the detach the list took {late:?} (all appends: {all:?})"
        ));
    }
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    check_image(&file, root, &oracle, 1, &pool, 2)?;
    no_poison(&pool)
}

// ---- 11. t_step2_stale_draw ----

/// What `t_step2_stale_draw`'s controller recorded.
#[derive(Debug)]
struct StaleDraw {
    /// W's arrival at its candidate.
    first: Event,
    /// C's arrival at its return of the frame.
    second: Event,
    /// What the reserve's slot 0 held at the return.
    slot_at_return: Result<ReserveSlotInfo, String>,
    /// W's arrival at its latched candidate, and who held the frame.
    third: Event,
    holders_at_latched: Result<Holders, String>,
    /// X's end or its queueing on a reserve frame's latch.
    deciding: Event,
    /// W's and X's calls.
    r_w: Result<(), String>,
    r_x: Result<(), String>,
    /// Where W installed its copy, and the list's records for MapLeafs 4 and
    /// 1, once W ended.
    w_claimed: Result<Option<u32>, String>,
    records: (Result<Option<Ref>, String>, Result<Option<Ref>, String>),
    /// C's checkpoint.
    r_c: Result<ImageMapRoot, String>,
}

/// 11 `t_step2_stale_draw` (Work 11; S-STORE §15 I-CKPT-AT-T: "In a draw
/// form C resumes after `f` is back in the reserve, wins `f`'s latch and is
/// paused before its re-check, with `f` the only free reserve frame, the
/// epoch copy of a map page the map phase has not reached left to claim, and
/// the map phase held by a hook after it returned `f`; a writer holding a
/// page latch first-touches another map page the map phase has not reached,
/// passes over `f`, claims that copy and finishes, and only then does C
/// re-check and move on. A hook asserts that no draw waits on a frame
/// latch"; §5.6 "Reserve": "`write_guard` draws a frame from the reserve
/// with `try_latch` too, passing over one whose latch is not free, so the
/// draw never waits"): X's draw passes over the frame W holds. Mutant
/// RESERVE-DRAW-BLOCKS.
#[test]
fn t_step2_stale_draw() {
    t_step2_stale_draw_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_stale_draw`'s controller: W the claimant, paused at its
/// candidate and then at its latched frame; C the checkpoint, paused at its
/// return of the frame; X a writer holding a page's latch.
fn t_step2_stale_draw_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[1, 2, 3, 4, 5, 6, 7], false)?;
    let oracle = fixture_oracle(31, &[], &[1, 2, 3, 4, 5, 6, 7])?;
    // Copies of MapLeafs 1, 2, 4, 5 and 6: MapLeaf 1's in frame `N`, the
    // lowest index and the oldest.
    for i in [1u64, 2, 4, 5, 6] {
        first_touch(&pool, mapleaf(i), 0).map_err(said)?;
    }
    let f_n = reserve_frame(&pool, 0)?;
    let reserve = pool.reserve_frames();
    let (log, recorder) = append_log(mapleaf(1));
    let pz = Pauser::new();
    pool.set_hook(Some(both(pz.hook(), m4_budget(recorder))));
    pz.pause_at(HookPoint::ClaimCandidate, mapleaf(1));
    pz.pause_at(HookPoint::MapReturned, mapleaf(1));
    pz.pause_at(HookPoint::ClaimLatched, mapleaf(1));
    pz.report(HookPoint::LatchQueued, NO_KEY);
    let run = thread::scope(|s| -> Result<StaleDraw, String> {
        let _release = ReleaseAllOnDrop(&pz);
        // W: its first touch of MapLeaf 7 claims the oldest copy, MapLeaf
        // 1's, in frame `N`.
        let w = spawn(s, &pz, "W", || {
            first_touch(&pool, mapleaf(7), 0).map_err(said)
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::ClaimCandidate, mapleaf(1)) {
            pz.release_all();
            return Ok(StaleDraw {
                first,
                second: Event::Disconnected,
                slot_at_return: Err("C did not run".into()),
                third: Event::Disconnected,
                holders_at_latched: Err("C did not run".into()),
                deciding: Event::Disconnected,
                r_w: joined(w.join())?,
                r_x: Err("X did not run".into()),
                w_claimed: Err("C did not run".into()),
                records: (Err("C did not run".into()), Err("C did not run".into())),
                r_c: Err("C did not run".into()),
            });
        }
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let second = pz.next_event();
        if !arrived(&second, HookPoint::MapReturned, mapleaf(1)) {
            pz.release_all();
            let r_w = joined(w.join())?;
            let r_c = joined(c.join())?;
            return Ok(StaleDraw {
                first,
                second,
                slot_at_return: Err("C was not paused at its return".into()),
                third: Event::Disconnected,
                holders_at_latched: Err("W was not released".into()),
                deciding: Event::Disconnected,
                r_w,
                r_x: Err("X did not run".into()),
                w_claimed: pool.reserve_find(ImageKey::map(0, 7)).map_err(said),
                records: (
                    pool.image_record(ImageKey::map(0, 4)).map_err(said),
                    pool.image_record(ImageKey::map(0, 1)).map_err(said),
                ),
                r_c,
            });
        }
        // Frame `N` is back, `Free`, the only free frame; C holds nothing of
        // the reserve.
        let slot_at_return = pool.reserve_slot(0).map_err(said);
        pz.release(HookPoint::ClaimCandidate, mapleaf(1));
        let third = pz.next_event();
        if !arrived(&third, HookPoint::ClaimLatched, mapleaf(1)) {
            pz.release_all();
            let r_w = joined(w.join())?;
            let r_c = joined(c.join())?;
            return Ok(StaleDraw {
                first,
                second,
                slot_at_return,
                third,
                holders_at_latched: Err("W was not paused at its latched candidate".into()),
                deciding: Event::Disconnected,
                r_w,
                r_x: Err("X did not run".into()),
                w_claimed: pool.reserve_find(ImageKey::map(0, 7)).map_err(said),
                records: (
                    pool.image_record(ImageKey::map(0, 4)).map_err(said),
                    pool.image_record(ImageKey::map(0, 1)).map_err(said),
                ),
                r_c,
            });
        }
        // W holds frame `N`'s latch, before its re-check.
        let holders_at_latched = pool.latch_info(f_n).map(|i| i.holders).map_err(said);
        // X: page 12's latch held, then a first touch of MapLeaf 3, which
        // the map phase has not reached: its draw passes over frame `N` and
        // its claim takes MapLeaf 2's copy.
        let x = spawn(s, &pz, "X", || {
            let p12 = pin(&pool, lpid(12), &Hold::nothing()).map_err(said)?;
            let g12 = p12.latch_exclusive().map_err(said)?;
            let p3 = pin(&pool, mapleaf(3), &Hold::nothing()).map_err(said)?;
            s3_first_touch(&pool, &p3, 0).map_err(said)?;
            drop(g12);
            drop(p12);
            drop(p3);
            Ok(())
        });
        let deciding = loop {
            let ev = pz.next_event();
            match ev {
                Event::Seen(HookPoint::LatchQueued, NO_KEY, f) if reserve.contains(&f.0) => {
                    break ev;
                }
                Event::Done("X") | Event::Done("W") | Event::Done("C") | Event::Disconnected => {
                    break ev;
                }
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        };
        // W's re-check moves on: it claims MapLeaf 4's copy.
        pz.release(HookPoint::ClaimLatched, mapleaf(1));
        let r_w = joined(w.join())?;
        let r_x = joined(x.join())?;
        let w_claimed = pool.reserve_find(ImageKey::map(0, 7)).map_err(said);
        let records = (
            pool.image_record(ImageKey::map(0, 4)).map_err(said),
            pool.image_record(ImageKey::map(0, 1)).map_err(said),
        );
        pz.release(HookPoint::MapReturned, mapleaf(1));
        release_until_c_done(&pz);
        let r_c = joined(c.join())?;
        Ok(StaleDraw {
            first,
            second,
            slot_at_return,
            third,
            holders_at_latched,
            deciding,
            r_w,
            r_x,
            w_claimed,
            records,
            r_c,
        })
    })?;
    let StaleDraw {
        first,
        second,
        slot_at_return,
        third,
        holders_at_latched,
        deciding,
        r_w,
        r_x,
        w_claimed,
        records,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::ClaimCandidate, mapleaf(1)) || arrived_frame(&first) != Some(f_n)
    {
        return Err(format!(
            "W's first event was {first:?}, not its candidate in frame N"
        ));
    }
    if !arrived(&second, HookPoint::MapReturned, mapleaf(1)) || arrived_frame(&second) != Some(f_n)
    {
        return Err(format!(
            "C's first event was {second:?}, not its return of frame N"
        ));
    }
    if slot_at_return != Ok(ReserveSlotInfo::Free) {
        return Err(format!(
            "at the return the reserve's slot 0 holds {slot_at_return:?}, not Free"
        ));
    }
    if !arrived(&third, HookPoint::ClaimLatched, mapleaf(1)) || arrived_frame(&third) != Some(f_n) {
        return Err(format!(
            "W's event after its release was {third:?}, not its latched candidate in frame N"
        ));
    }
    if holders_at_latched != Ok(Holders::Exclusive) {
        return Err(format!(
            "frame N's latch is held by {holders_at_latched:?}, not by W exclusively"
        ));
    }
    if deciding != Event::Done("X") {
        return Err(format!(
            "X's first event was {deciding:?}, not its end: a draw waited on a reserve frame's \
             latch"
        ));
    }
    r_w.map_err(|e| format!("W's first touch: {e}"))?;
    r_x.map_err(|e| format!("X's first touch: {e}"))?;
    if w_claimed != Ok(Some(2)) {
        return Err(format!(
            "W's copy of MapLeaf 7 is in the reserve's slot {w_claimed:?}, not slot 2: W did not \
             move on to MapLeaf 4's copy"
        ));
    }
    if records.0.as_ref().ok().is_none_or(|r| r.is_none()) || records.1 != Ok(None) {
        return Err(format!(
            "the list holds {:?} for MapLeaf 4 and {:?} for MapLeaf 1 once W ended",
            records.0, records.1
        ));
    }
    let log = lock(&log);
    let for_m: Vec<(PageKey, bool)> = log
        .appends
        .iter()
        .filter(|(k, _)| *k == mapleaf(1))
        .copied()
        .collect();
    drop(log);
    if !for_m.is_empty() {
        return Err(format!(
            "the list took {for_m:?} for MapLeaf 1 after the map phase took its copy"
        ));
    }
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    check_image(&file, root, &oracle, 1, &pool, 2)?;
    no_poison(&pool)
}

// ---- 12. the two-checkpoint variant and its growth and reload runs ----

/// Epoch 2 of the main and growth runs, and of the reload run's first half
/// (Work 12; S-STORE §15 I-CKPT-AT-T: "In epoch `k`, M is evicted and
/// reloaded, so that its current home holds X's home in image `k−1`, and X
/// is then mutated and evicted, so that M is dirty at flip `k` with a current
/// home whose X entry is older than its own"): M = MapLeaf 0 pinned, dropped
/// and evicted (clean); X = page 1 pinned, touched (`0xA1`) and evicted (M,
/// taken by image 1, is mutated with no copy). Both oracles follow.
fn two_ckpt_epoch2(
    pool: &Pool<WbFile, StdPrimitives>,
    file: &WbFile,
    oracle: &mut EpochOracle,
    slots: &mut Slots,
) -> Result<(), String> {
    drop(pin(pool, mapleaf(0), &Hold::nothing()).map_err(said)?);
    evicted(pool, mapleaf(0))?;
    touched_and_evicted(pool, 1, 0xA1)?;
    slots.page_evicted(file, 1)?;
    oracle.wrote(1, 0xA1);
    Ok(())
}

/// A flip closing image `k`, with the epoch oracle's.
fn flip_to(
    pool: &Pool<WbFile, StdPrimitives>,
    oracle: &mut EpochOracle,
    e: u32,
) -> Result<(), String> {
    let got = s1_flip(pool).map_err(said)?;
    if got != e {
        return Err(format!("the flip gave epoch {got}, not {e}"));
    }
    oracle.flip();
    Ok(())
}

/// S3's checkpoint, the map phase's writes taken as fresh slots in the slot
/// oracle.
fn slotted_checkpoint(
    pool: &Pool<WbFile, StdPrimitives>,
    file: &WbFile,
    slots: &mut Slots,
) -> Result<ImageMapRoot, String> {
    let before = file.writes().len();
    let root = checkpoint(pool)?;
    slots.phase_taken(file, before);
    Ok(root)
}

/// The two-checkpoint fixture's parts, as its tests hold them.
struct TwoCkpt {
    /// The file.
    file: Arc<WbFile>,
    /// The pool.
    pool: Pool<WbFile, StdPrimitives>,
    /// The oracle of the page map.
    oracle: EpochOracle,
    /// The oracle of slots and homes.
    slots: Slots,
}

/// The fixture, taken apart.
fn two_ckpt() -> Result<TwoCkpt, String> {
    let TwoCkptFixture {
        file,
        pool,
        oracle,
        slots,
    } = two_ckpt_fixture::<StdPrimitives>()?;
    Ok(TwoCkpt {
        file,
        pool,
        oracle,
        slots: Slots(slots),
    })
}

/// 12 `t_step2_two_checkpoint` (Work 12; S-STORE §15 I-CKPT-AT-T: "A
/// two-checkpoint variant (card S-MU): ... In epoch `k`, M is evicted and
/// reloaded ... checkpoint `k` writes M and P. In epoch `k+1` M stays resident
/// and nothing it maps changes, while Y is mutated and evicted, so that
/// checkpoint `k+1` writes N and P and not M. Image `k+1` must hold X's
/// epoch-`k` content"; §13 step 2: "A MapInner is built ... from its
/// children's image refs (§4.1), never from a MapInner's epoch-`k` content ...
/// never from a level-1 MapInner's current refs"): image 3's P names M by its
/// image ref. Mutants MAP-INNER-FROM-CURRENT, IMAGE-REF-NOT-SET.
#[test]
fn t_step2_two_checkpoint() {
    t_step2_two_checkpoint_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_two_checkpoint`'s body: X = page 1 under M = MapLeaf 0, Y = page
/// 5 under N = MapLeaf 1, P = MapInner `(1, 0)`, the root.
fn t_step2_two_checkpoint_case() -> Result<(), String> {
    let TwoCkpt {
        file,
        pool,
        mut oracle,
        mut slots,
    } = two_ckpt()?;
    two_ckpt_epoch2(&pool, &file, &mut oracle, &mut slots)?;
    flip_to(&pool, &mut oracle, 3)?;
    slots.0.flip();
    let root = slotted_checkpoint(&pool, &file, &mut slots)?;
    check_image(&file, root, &oracle, 2, &pool, 1)?;
    let m_image = pool.image_ref(0, 0).map_err(said)?;
    let n_image = pool.image_ref(0, 1).map_err(said)?;
    let p_image = pool.image_ref(1, 0).map_err(said)?;
    // Epoch 3: M stays resident and unchanged; Y touched and evicted.
    touched_and_evicted(&pool, 5, 0xB5)?;
    slots.page_evicted(&file, 5)?;
    oracle.wrote(5, 0xB5);
    flip_to(&pool, &mut oracle, 4)?;
    slots.0.flip();
    let root = slotted_checkpoint(&pool, &file, &mut slots)?;
    let read = check_image(&file, root, &oracle, 3, &pool, 1)?;
    let got = [read.markers.get(&1).copied(), read.markers.get(&5).copied()];
    if got != [Some(0xA1), Some(0xB5)] {
        return Err(format!(
            "image 3 gives X and Y the markers {got:?}, not 0xA1 and 0xB5"
        ));
    }
    let p3 = pool.image_ref(1, 0).map_err(said)?;
    if root.root != p3 || p3 == p_image {
        return Err(format!(
            "image 3's root is {:?} and P's image ref {p3:?}, not a new page of P (image 2's was \
             {p_image:?})",
            root.root
        ));
    }
    if pool.image_ref(0, 0).map_err(said)? != m_image {
        return Err("checkpoint 3 wrote M, which nothing it maps changed".into());
    }
    if pool.image_ref(0, 1).map_err(said)? == n_image {
        return Err("checkpoint 3 did not rewrite N, whose page Y changed".into());
    }
    slots.agree(&pool)?;
    no_poison(&pool)
}

/// 12 `t_step2_two_checkpoint_growth` (Work 12; S-STORE §15 I-CKPT-AT-T: "Its
/// growth run (I-MAP-GROW): the same as far as flip `k`, Y left unchanged;
/// before checkpoint `k`'s map phase runs, a new level is added over P and an
/// LPID is mapped under the new root's second child (§4.1 "Growth"); in epoch
/// `k+1` nothing under P changes; image `k+1`'s root names P's page of image
/// `k`, and image `k+1` holds X's epoch-`k` content"; §4.1: "checkpoint
/// `k+1` builds a level added in epoch `k+1` from its children's image refs,
/// the old root's among them, which is the old root's ref in image `k` once
/// checkpoint `k` has written the old root, whether before or after the level
/// was made"). Mutant LEVEL-IMAGE-REF-STALE.
#[test]
fn t_step2_two_checkpoint_growth() {
    t_step2_two_checkpoint_growth_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_two_checkpoint_growth`'s body.
fn t_step2_two_checkpoint_growth_case() -> Result<(), String> {
    let TwoCkpt {
        file,
        pool,
        mut oracle,
        mut slots,
    } = two_ckpt()?;
    two_ckpt_epoch2(&pool, &file, &mut oracle, &mut slots)?;
    flip_to(&pool, &mut oracle, 3)?;
    slots.0.flip();
    // After flip 2 and before checkpoint 2: a new level over P, and LPID 16
    // under the new root's second child.
    let (x, p) = s3_new_page(&pool, 0xD0).map_err(said)?;
    drop(p);
    if x != 16 || pool.map_shape().map_err(said)?.root_level != 2 {
        return Err(format!(
            "the page made is LPID {x} and the root is at level {}",
            pool.map_shape().map_err(said)?.root_level
        ));
    }
    oracle.wrote(16, 0xD0);
    let root = slotted_checkpoint(&pool, &file, &mut slots)?;
    if root.level != 1 {
        return Err(format!(
            "image 2's root is at level {}, not the level 1 step 0 recorded",
            root.level
        ));
    }
    let read = check_image(&file, root, &oracle, 2, &pool, 1)?;
    if read.mapped.contains(&16) {
        return Err("image 2 maps LPID 16, which epoch 3 made".into());
    }
    let p_image = pool.image_ref(1, 0).map_err(said)?;
    if p_image.is_null() || p_image.epoch != 2 {
        return Err(format!("P's image ref after checkpoint 2 is {p_image:?}"));
    }
    // Epoch 3: nothing under P changes.
    flip_to(&pool, &mut oracle, 4)?;
    slots.0.flip();
    s3_touch_leaves(&pool, &[4]).map_err(said)?;
    let root = slotted_checkpoint(&pool, &file, &mut slots)?;
    if root.level != 2 {
        return Err(format!("image 3's root is at level {}", root.level));
    }
    let read = check_image(&file, root, &oracle, 3, &pool, 2)?;
    let got = [
        read.markers.get(&1).copied(),
        read.markers.get(&16).copied(),
    ];
    if got != [Some(0xA1), Some(0xD0)] || read.map_pages != 8 {
        return Err(format!(
            "image 3 gives X and LPID 16 the markers {got:?} and holds {} map pages, not 0xA1, \
             0xD0 and 8 (the root, P and (1, 1), and five MapLeafs)",
            read.map_pages
        ));
    }
    // Image 3's root names P's page of image 2.
    let bytes = slot_bytes(&file, root.root.slot).map_err(said)?;
    let child0 = nucleus_store::map::map_ref(&bytes, &geom()?, 0).map_err(said)?;
    if child0 != p_image || pool.image_ref(1, 0).map_err(said)? != p_image {
        return Err(format!(
            "image 3's root names P by {child0:?}, not P's page of image 2 {p_image:?}"
        ));
    }
    slots.agree(&pool)?;
    no_poison(&pool)
}

/// 12 `t_step2_reload` (Work 12; S-STORE §15 I-CKPT-AT-T: "Its reload run
/// (card S-MU): in epoch `k`, X is mutated and evicted and M is then evicted
/// to a slot `s2` and reloaded, so that M is clean at flip `k` with content
/// epoch `k`; after the flip and before the map phase runs, another page M
/// maps is mutated and evicted, which mutates M, and M is evicted again, so
/// that its current home moves and `s2` is free (§4.4), and a slot allocation
/// from a pool at its minimum takes `s2`. Image `k` must hold X's epoch-`k`
/// content". Card A-7b-F1: the clean M is not copied, its home `s2` is kept and
/// no allocation takes it, it is image 2's source, and the map phase frees it.
/// Mutants KEPT-HOME-FREED, KEPT-HOME-UNREAD, KEPT-HOME-LOST,
/// COPY-CLEAN-MAPLEAF.
#[test]
fn t_step2_reload() {
    t_step2_reload_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_reload`'s body.
fn t_step2_reload_case() -> Result<(), String> {
    let TwoCkpt {
        file,
        pool,
        mut oracle,
        mut slots,
    } = two_ckpt()?;
    two_ckpt_epoch2(&pool, &file, &mut oracle, &mut slots)?;
    // M evicted to `s2` and reloaded: clean at flip 2, content epoch 2.
    evicted(&pool, mapleaf(0))?;
    let (s2, epoch) = last_write(&file, KIND_MAPLEAF, 0).ok_or("M was never written")?;
    if epoch != 2 {
        return Err(format!("M's eviction wrote epoch {epoch}, not 2"));
    }
    slots.mapleaf_evicted(&file, 0, false)?;
    drop(pin(&pool, mapleaf(0), &Hold::nothing()).map_err(said)?);
    let reloaded = pin(&pool, mapleaf(0), &Hold::nothing())
        .map_err(said)
        .and_then(|p| {
            p.try_latch_shared()
                .map_err(said)
                .map(|g| g.map(|g| (g.is_dirty(), g.content_epoch())))
        });
    if reloaded != Ok(Some((false, 2))) {
        return Err(format!(
            "the reloaded M is {reloaded:?}, not a clean page at content epoch 2"
        ));
    }
    flip_to(&pool, &mut oracle, 3)?;
    slots.0.flip();
    // Page 2, under M, pinned and touched; M's pre-touch makes no copy (M is
    // clean); page 2 evicted, which mutates M; M evicted, which keeps `s2`.
    {
        let p = pin(&pool, lpid(2), &Hold::nothing()).map_err(said)?;
        s3_touch(&pool, &p, 0xC2).map_err(said)?;
    }
    oracle.wrote(2, 0xC2);
    s3_touch_leaves(&pool, &[0]).map_err(said)?;
    let copy = pool.reserve_find(ImageKey::map(0, 0)).map_err(said)?;
    evict_out(&pool, lpid(2)).map_err(said)?;
    slots.page_evicted(&file, 2)?;
    evicted(&pool, mapleaf(0))?;
    slots.mapleaf_evicted(&file, 0, true)?;
    let s2_kept = pool.slot_use(s2).map_err(said)?;
    // New pages evicted: none is written at `s2`.
    for n in 0..NEW_PAGES {
        let want = slots.predict();
        let marker = u8::try_from(0xD0 + n).map_err(|_| "no marker byte")?;
        let (x, p) = s3_new_page(&pool, marker).map_err(said)?;
        drop(p);
        evict_out(&pool, lpid(x)).map_err(said)?;
        let (slot, _) = last_write(&file, KIND_LEAF, x)
            .ok_or_else(|| format!("page {x}'s eviction wrote nothing"))?;
        if slot != want {
            return Err(format!(
                "page {x}'s eviction wrote slot {slot}, where the oracle predicted {want}"
            ));
        }
        slots.page_evicted(&file, x)?;
        oracle.wrote(x, marker);
        if slot == s2 {
            return Err(format!("page {x} was written at the kept home {s2}"));
        }
    }
    // The map phase reads `s2` and frees it, before its later writes.
    slots.0.set_use(s2, Use::Free);
    let root = slotted_checkpoint(&pool, &file, &mut slots)?;
    let read = check_image(&file, root, &oracle, 2, &pool, 1)?;
    slots.agree(&pool)?;
    if copy.is_some() {
        return Err(format!(
            "M's pre-touch left a copy at reserve slot {copy:?}, though M was clean"
        ));
    }
    if s2_kept != SlotUse::Used {
        return Err(format!(
            "slot {s2}, M's home at the flip, is {s2_kept:?} once M's current home moved"
        ));
    }
    if read.markers.get(&1) != Some(&0xA1) {
        return Err(format!(
            "image 2 gives X the marker {:?}, not 0xA1",
            read.markers.get(&1)
        ));
    }
    no_poison(&pool)
}

// ---- 13. t_step2_two_checkpoint_adoption ----

/// What the adoption run's recording hook saw: every adoption's page, and
/// at the map phase's choice of M's slot, the list's record for M and the
/// reserve's copy of M.
#[derive(Debug, Default)]
struct AdoptionRun {
    /// The pages the data phase adopted.
    adoptions: Vec<PageKey>,
    /// At each `MapSourceSlot` of M: `(image_record(M), reserve_find(M))`.
    source_slots: Vec<(Record, Slot)>,
}

/// The pool shared with a recording hook that reads it: the hook holds a
/// weak reference, so nothing leaks.
fn shared(pool: Pool<WbFile, StdPrimitives>) -> (SharedPool, WeakPool) {
    let pool = Arc::new(pool);
    let weak = Arc::downgrade(&pool);
    (pool, weak)
}

/// 13 `t_step2_two_checkpoint_adoption` (Work 13; S-STORE §15 I-CKPT-AT-T:
/// "Its adoption run (card S-OMICRON): the same as far as checkpoint `k`; in
/// epoch `k+1` a page Z that M maps is mutated and stays dirty to flip `k+1`,
/// so that checkpoint `k+1`'s data phase writes Z and adopts its new home,
/// which mutates M, whose content epoch `k` is below `k+1`, with no epoch
/// copy (§5.6); its map phase writes M, for one of whose entries the list
/// holds Z's record, finding M's frame at content epoch `k+2`, no epoch copy
/// and no record for M, and builds M from its image ref's page, of image
/// `k`, M's current home being no newer"; §13 step 2: "its current home, if
/// that home's ref carries an epoch at most `k` and the MapLeaf either has no
/// image ref or has one whose epoch is lower than that home's ref's;
/// otherwise its image ref's slot"): M is built from its image ref, the
/// newer of the two. Mutant EPOCH-K-HOME-CURRENT.
#[test]
fn t_step2_two_checkpoint_adoption() {
    t_step2_two_checkpoint_adoption_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_two_checkpoint_adoption`'s body: Z = page 2 under M.
fn t_step2_two_checkpoint_adoption_case() -> Result<(), String> {
    let TwoCkpt {
        file,
        pool,
        mut oracle,
        mut slots,
    } = two_ckpt()?;
    two_ckpt_epoch2(&pool, &file, &mut oracle, &mut slots)?;
    flip_to(&pool, &mut oracle, 3)?;
    slots.0.flip();
    let root = slotted_checkpoint(&pool, &file, &mut slots)?;
    check_image(&file, root, &oracle, 2, &pool, 1)?;
    // After checkpoint 2: M stays dirty at content epoch 2 with current home
    // `h_M`, the epoch-1 eviction home; `image_ref(0, 0)` is image 2's page.
    let m_image = pool.image_ref(0, 0).map_err(said)?;
    let h_m = pool.latch_leaf_parent(0).map_err(said)?.leaf_ref();
    let m_frame = pool.pin_resident(mapleaf(0)).map_err(said).and_then(|p| {
        p.ok_or_else(|| "M has no frame after checkpoint 2".to_string())?
            .try_latch_shared()
            .map_err(said)
            .map(|g| g.map(|g| (g.is_dirty(), g.content_epoch())))
    });
    // Epoch 3: Z = page 2 pinned, touched, dropped, left dirty; nothing else.
    {
        let p = pin(&pool, lpid(2), &Hold::nothing()).map_err(said)?;
        s3_touch(&pool, &p, 0xC2).map_err(said)?;
    }
    oracle.wrote(2, 0xC2);
    flip_to(&pool, &mut oracle, 4)?;
    slots.0.flip();
    let (pool, weak) = shared(pool);
    let log: Arc<Mutex<AdoptionRun>> = Arc::default();
    let into = Arc::clone(&log);
    let hook: Hook = Arc::new(move |point, key, _frame| {
        let Some(pool) = weak.upgrade() else {
            return;
        };
        let mut log = lock(&into);
        match point {
            HookPoint::Adopting => log.adoptions.push(key),
            HookPoint::MapSourceSlot if key == mapleaf(0) => {
                let image = ImageKey::map(0, 0);
                log.source_slots.push((
                    pool.image_record(image).map_err(said),
                    pool.reserve_find(image).map_err(said),
                ));
            }
            _ => {}
        }
    });
    pool.set_hook(Some(m4_budget(hook)));
    let before = file.writes().len();
    let root = s1_checkpoint(&pool);
    pool.set_hook(None);
    let root = step(&pool, root)?;
    slots.phase_taken(&file, before);
    let log = lock(&log);
    let adoptions = log.adoptions.clone();
    let source_slots = log.source_slots.clone();
    drop(log);
    if m_image.is_null() || m_image.epoch != 2 {
        return Err(format!(
            "M's image ref after checkpoint 2 is {m_image:?}, not image 2's page"
        ));
    }
    if h_m.epoch != 1 || h_m.slot == m_image.slot {
        return Err(format!(
            "M's current home after checkpoint 2 is {h_m:?}, not the epoch-1 eviction home"
        ));
    }
    if m_frame != Ok(Some((true, 2))) {
        return Err(format!(
            "M's frame after checkpoint 2 is {m_frame:?}, not dirty at content epoch 2"
        ));
    }
    if adoptions != vec![lpid(2)] {
        return Err(format!("the data phase adopted {adoptions:?}, not Z alone"));
    }
    if source_slots != vec![(Ok(None), Ok(None))] {
        return Err(format!(
            "at the map phase's choice of M's slot the list and the reserve held \
             {source_slots:?}, not once neither a record nor a copy"
        ));
    }
    let read = check_image(&file, root, &oracle, 3, &pool, 1)?;
    let got = [read.markers.get(&1).copied(), read.markers.get(&2).copied()];
    if got != [Some(0xA1), Some(0xC2)] {
        return Err(format!(
            "image 3 gives X and Z the markers {got:?}, not 0xA1 and 0xC2"
        ));
    }
    slots.agree(&pool)?;
    no_poison(&pool)
}

// ---- 14. t_step2_take ----

/// What `t_step2_take`'s controller recorded.
#[derive(Debug)]
struct Took {
    /// C's first event.
    first: Event,
    /// Whether X's pre-touch left a copy of M.
    copy: Result<Option<u32>, String>,
    /// `h3`'s use once M's home moved.
    h3_use: Result<SlotUse, String>,
    /// The page written at `h3`, if one was.
    landed: Option<(u64, u64)>,
    /// C's checkpoint.
    r_c: Result<ImageMapRoot, String>,
}

/// 14 `t_step2_take` (Work 14; S-STORE §15 I-CKPT-AT-T: "A take variant
/// (card S-OMICRON): MapLeaf M is mutated and evicted in epoch `k`, so that at
/// the map phase it has no frame and its current home holds its epoch-`k`
/// content; a hook pauses the map phase after it has chosen that home as M's
/// source and before it reads it, while a writer first-touches and mutates M",
/// which loads it and makes no copy (card A-7b-F1), M is evicted, so that its
/// current home moves and the old one is kept, and slot allocations reach
/// every free slot; the map phase's re-check then finds the move and builds M
/// from its kept home): C chooses a slot twice. Mutants TAKEN-BEFORE-READ,
/// SLOT-NO-RECHECK, KEPT-HOME-FREED, KEPT-HOME-UNREAD.
#[test]
fn t_step2_take() {
    t_step2_take_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_take`'s controller: C the map phase, paused at its choice of
/// MapLeaf 3's home; X's steps run on the controller.
fn t_step2_take_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[], false)?;
    let mut oracle = fixture_oracle(31, &[], &[])?;
    let mut slots = Slots::of_ckpt_fixture(&file)?;
    // M = MapLeaf 3: made and evicted in epoch 1 (home `h3`, epoch 1), no
    // image ref, no frame.
    let h3 = pool.latch_leaf_parent(3).map_err(said)?.leaf_ref();
    if h3.epoch != 1
        || h3.slot == 0
        || !pool.image_ref(0, 3).map_err(said)?.is_null()
        || pool.frame_of(mapleaf(3)).map_err(said)?.is_some()
    {
        return Err(format!(
            "MapLeaf 3's home is {h3:?}: not an eviction home at epoch 1 with no image ref and \
             no frame"
        ));
    }
    let pz = Pauser::new();
    let reads = Arc::new(Mutex::new(0u32));
    let counted: Hook = Arc::new({
        let reads = Arc::clone(&reads);
        move |point, key, _| {
            if (point, key) == (HookPoint::MapSourceSlot, mapleaf(3)) {
                *reads.lock().unwrap_or_else(PoisonError::into_inner) += 1;
            }
        }
    });
    pool.set_hook(Some(m4_budget(both(counted, pz.hook()))));
    pz.pause_at(HookPoint::MapSourceSlot, mapleaf(3));
    let run = thread::scope(|s| -> Result<Took, String> {
        let _release = ReleaseAllOnDrop(&pz);
        // C's writes, from its first: the map phase's of MapLeafs 0–2 come
        // before its pause.
        let before = file.writes().len();
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceSlot, mapleaf(3)) {
            pz.release_all();
            return Ok(Took {
                first,
                copy: Err("X did not run".into()),
                h3_use: Err("X did not run".into()),
                landed: None,
                r_c: joined(c.join())?,
            });
        }
        // C chose `h3` under its MapInner's latch and holds nothing: X's
        // steps. M is clean, so its pre-touch makes no copy; it is not yet
        // taken, so its eviction keeps `h3`.
        slots.phase_taken(&file, before);
        let x = (|| -> Result<(), String> {
            s3_touch_leaves(&pool, &[3]).map_err(said)?;
            touched_and_evicted(&pool, 13, 0xCD)?;
            oracle.wrote(13, 0xCD);
            slots.page_evicted(&file, 13)?;
            evicted(&pool, mapleaf(3))?;
            slots.mapleaf_evicted(&file, 3, true)?;
            Ok(())
        })();
        if let Err(e) = x {
            pz.release_all();
            return Err(format!("X's steps: {e}; C: {:?}", joined(c.join())?));
        }
        let copy = pool.reserve_find(ImageKey::map(0, 3)).map_err(said);
        let h3_use = pool.slot_use(h3.slot).map_err(said);
        // Pages under MapLeafs 0–2, taken, evicted in turn, the oracle
        // predicting each slot: none is written at `h3`.
        let mut landed = None;
        for x in 1..=11u64 {
            let want = slots.predict();
            let marker = u8::try_from(0xE0 + x).map_err(|_| "no marker byte")?;
            touched_and_evicted(&pool, x, marker)?;
            oracle.wrote(x, marker);
            let (slot, _) =
                last_write(&file, KIND_LEAF, x).ok_or_else(|| format!("page {x} unwritten"))?;
            if slot != want {
                pz.release_all();
                return Err(format!(
                    "page {x}'s eviction wrote slot {slot}, where the oracle predicted {want}; \
                     C: {:?}",
                    joined(c.join())?
                ));
            }
            slots.page_evicted(&file, x)?;
            if slot == h3.slot {
                landed = Some((x, slot));
                break;
            }
        }
        pz.release(HookPoint::MapSourceSlot, mapleaf(3));
        release_until_c_done(&pz);
        let r_c = joined(c.join())?;
        // C read `h3` and freed it, before its later writes. Every write of
        // C's took a fresh slot (X's, accounted above, are taken again, which
        // changes nothing).
        slots.0.set_use(h3.slot, Use::Free);
        slots.phase_taken(&file, before);
        Ok(Took {
            first,
            copy,
            h3_use,
            landed,
            r_c,
        })
    })?;
    let Took {
        first,
        copy,
        h3_use,
        landed,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::MapSourceSlot, mapleaf(3)) {
        return Err(format!("C's first event was {first:?}"));
    }
    if h3_use != Ok(SlotUse::Used) {
        return Err(format!(
            "h3 (slot {}), M's home at the flip, is {h3_use:?} once M's home moved: M was taken \
             before its content was read",
            h3.slot
        ));
    }
    if let Some((x, _)) = landed {
        return Err(format!("page {x} was written at h3"));
    }
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    if copy != Ok(None) {
        return Err(format!(
            "X's pre-touch left a copy of M at reserve slot {copy:?}, though M was clean"
        ));
    }
    let reads = *reads.lock().unwrap_or_else(PoisonError::into_inner);
    if reads != 2 {
        return Err(format!(
            "C chose {reads} slot(s) for M, not two: its re-check must find that the home had \
             moved, and choose the kept one"
        ));
    }
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&13) != Some(&0x1D) {
        return Err(format!(
            "image 1 gives page 13 the marker {:?}, not 0x1D",
            read.markers.get(&13)
        ));
    }
    slots.agree(&pool)?;
    no_poison(&pool)
}

// ---- 15. t_step2_claim ----

/// What `t_step2_claim`'s controller recorded.
#[derive(Debug)]
struct ClaimRun {
    /// C's first event.
    first: Event,
    /// The list at C's pause.
    list_at_start: Result<ImageListInfo, String>,
    /// Y's arrival at its claim's write, and the frame.
    second: Event,
    /// The reserve and the list at Y's pause.
    at_pause: Option<ClaimPause>,
    /// C's first queueing, build report or end.
    deciding: Event,
    /// Y's first touch.
    r_y: Result<(), String>,
    /// The list's record for M, read where C built M.
    record_at_build: Option<Record>,
    /// C's checkpoint.
    r_c: Result<ImageMapRoot, String>,
}

/// 15 `t_step2_claim` (Work 15; S-STORE §15 I-CKPT-AT-T: "A claim variant
/// (card S-OMICRON): M is evicted and reloaded in epoch `k` and then mutated,
/// so that at flip `k` it is dirty at content epoch `k` with a current home
/// older than its content; in epoch `k+1` a writer first-touches M, which
/// makes its epoch copy, and a second writer's claim takes that copy; a hook
/// holds the claim after its write and before its append until the map phase
/// is waiting on the copy's latch or has taken M's content. Image `k` must
/// hold M's epoch-`k` content"; §5.6 "Reserve": "the claimed copy stays
/// findable as its page's epoch copy, latched by the claim ... the map phase,
/// looking for that page's epoch copy, finds a copy being claimed, waits on
/// its latch, which the claim holds waiting on nothing, and then finds the
/// record"): M4 (i) waits on the claim's latch, then builds M from its record.
/// Mutant CLAIM-UNLINK-BEFORE-RECORD.
#[test]
fn t_step2_claim() {
    t_step2_claim_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_claim`'s controller: C the checkpoint, paused at its map phase's
/// start; W's copies made on the controller; Y the claim, paused at its
/// write.
fn t_step2_claim_case() -> Result<(), String> {
    // MapLeafs 2 to 7 are dirty at the flip, so that each first touch copies.
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[2, 3, 4, 5, 6, 7], false)?;
    let oracle = fixture_oracle(31, &[], &[2, 3, 4, 5, 6, 7])?;
    let f_n = reserve_frame(&pool, 0)?;
    let (pool, weak) = shared(pool);
    let record: Arc<Mutex<Option<Record>>> = Arc::default();
    let into = Arc::clone(&record);
    let recorder: Hook = Arc::new(move |point, key, _frame| {
        if point == HookPoint::MapBuilt
            && key == mapleaf(2)
            && let Some(pool) = weak.upgrade()
        {
            *lock(&into) = Some(pool.image_record(ImageKey::map(0, 2)).map_err(said));
        }
    });
    let pz = Pauser::new();
    pool.set_hook(Some(both(pz.hook(), m4_budget(recorder))));
    pz.pause_at(HookPoint::MapPhaseStarted, NO_KEY);
    pz.pause_at(HookPoint::ClaimWritten, mapleaf(2));
    pz.report(HookPoint::LatchQueued, mapleaf(2));
    pz.report(HookPoint::MapBuilt, mapleaf(2));
    let run = thread::scope(|s| -> Result<ClaimRun, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapPhaseStarted, NO_KEY) {
            pz.release_all();
            return Ok(ClaimRun {
                first,
                list_at_start: Err("W did not run".into()),
                second: Event::Disconnected,
                at_pause: None,
                deciding: Event::Disconnected,
                r_y: Err("Y did not run".into()),
                record_at_build: None,
                r_c: joined(c.join())?,
            });
        }
        // The data phase wrote nothing; the drain's register copy is made and
        // empty; C holds nothing.
        let list_at_start = pool.image_list_info().map_err(said);
        // W: copies of MapLeafs 2, 4, 5, 6 and 7; MapLeaf 2's in frame `N`,
        // the oldest; the reserve full.
        let w = s3_touch_leaves(&pool, &[2, 4, 5, 6, 7]).map_err(said);
        if let Err(e) = w {
            pz.release_all();
            return Err(format!("W's copies: {e}; C: {:?}", joined(c.join())?));
        }
        // Y: its first touch of MapLeaf 3 claims MapLeaf 2's copy.
        let y = spawn(s, &pz, "Y", || {
            first_touch(&pool, mapleaf(3), 0).map_err(said)
        });
        let second = pz.next_event();
        if !arrived(&second, HookPoint::ClaimWritten, mapleaf(2)) {
            pz.release_all();
            let r_y = joined(y.join())?;
            let r_c = joined(c.join())?;
            return Ok(ClaimRun {
                first,
                list_at_start,
                second,
                at_pause: None,
                deciding: Event::Disconnected,
                r_y,
                record_at_build: None,
                r_c,
            });
        }
        let at_pause = claim_pause(&pool, mapleaf(3), ImageKey::map(0, 2), f_n).ok();
        pz.release(HookPoint::MapPhaseStarted, NO_KEY);
        let deciding = loop {
            let ev = pz.next_event();
            match ev {
                Event::Seen(HookPoint::LatchQueued, k, _)
                | Event::Seen(HookPoint::MapBuilt, k, _)
                    if k == mapleaf(2) =>
                {
                    break ev;
                }
                Event::Done("C") | Event::Done("Y") | Event::Disconnected => break ev,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        };
        pz.release(HookPoint::ClaimWritten, mapleaf(2));
        let r_y = joined(y.join())?;
        release_c_unless_ended(&pz, &deciding);
        let r_c = joined(c.join())?;
        Ok(ClaimRun {
            first,
            list_at_start,
            second,
            at_pause,
            deciding,
            r_y,
            record_at_build: (*lock(&record)).take(),
            r_c,
        })
    })?;
    pool.set_hook(None);
    let ClaimRun {
        first,
        list_at_start,
        second,
        at_pause,
        deciding,
        r_y,
        record_at_build,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::MapPhaseStarted, NO_KEY) {
        return Err(format!("C's first event was {first:?}"));
    }
    if list_at_start
        != Ok(ImageListInfo {
            image: Some(1),
            records: 0,
            in_flight: 0,
        })
    {
        return Err(format!(
            "the list at C's map phase's start is {list_at_start:?}, not image 1's with no \
             record and nothing in flight"
        ));
    }
    if !arrived(&second, HookPoint::ClaimWritten, mapleaf(2)) || arrived_frame(&second) != Some(f_n)
    {
        return Err(format!(
            "Y's first event was {second:?}, not its claim's write in frame N"
        ));
    }
    let Some(at_pause) = at_pause else {
        return Err("no state was recorded at Y's pause".into());
    };
    if at_pause.found != Ok(Some(0))
        || at_pause.slot
            != Ok(ReserveSlotInfo::Claiming {
                key: ImageKey::map(0, 2),
                content_epoch: 1,
                seq: 0,
            })
        || at_pause.record != Ok(None)
        || at_pause.in_flight != Ok(1)
        || at_pause.reserve_holders != Ok(Holders::Exclusive)
        || at_pause.page_holders != Ok(Holders::Exclusive)
    {
        return Err(format!(
            "at Y's pause the reserve, the list and the latches are {at_pause:?}"
        ));
    }
    let want = Event::Seen(HookPoint::LatchQueued, mapleaf(2), f_n);
    if deciding != want {
        return Err(format!(
            "C's first event after its start was {deciding:?}, not its queueing on the claimed \
             copy's latch in frame N"
        ));
    }
    r_y.map_err(|e| format!("Y's first touch: {e}"))?;
    let Some(record_at_build) = record_at_build else {
        return Err("C built M without the hook reading the list".into());
    };
    if record_at_build?.is_none() {
        return Err("where C built M the list held no record for M".into());
    }
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&9) != Some(&0x42) {
        return Err(format!(
            "image 1 gives page 9 the marker {:?}, not 0x42",
            read.markers.get(&9)
        ));
    }
    no_poison(&pool)
}

// ---- 15b. t_step2_drain_reserve ----

/// 15b `t_step2_drain_reserve` (A-3c-C-C-F4; verdict A-3c-C-C c1e97631,
/// amendment by the orchestrator 2026-11-29; §13 step 2: the map phase starts
/// "once the data phase has ended and no write of epoch-`k` content is in
/// flight, whether a claim (§5.6), a §5.2 previous-epoch victim or a
/// data-phase write: it waits on each such write's latched frame"): two
/// cases. (a) The card's form, a claim of an LPID copy paused at
/// `ClaimWritten` across the data phase's end: on this build it cannot be
/// placed, and the case asserts the state that prevents it: D2 latches every
/// reserve frame blocking, so the data phase itself waits on the `Claiming`
/// copy's latch before the map phase starts, and the drain then reports no
/// wait. (b) The form the drain meets (A-3c-C-C 9.17's): a claim of a map
/// copy in a frame D2 has passed, registered after D2 passed it, paused at
/// `ClaimWritten` while D2 ends: the drain reports `MapDrainWait` on that
/// frame and queues on its latch; released there, the claim's append is
/// accepted. Mutant DRAIN-SKIPS-RESERVE.
#[test]
fn t_step2_drain_reserve() {
    drain_lpid_case().unwrap_or_else(|e| panic!("(a) the LPID copy: {e}"));
    drain_map_copy_case().unwrap_or_else(|e| panic!("(b) the map copy: {e}"));
}

/// (a): W's first touch of MapLeaf 2 claims page 1's copy, paused at
/// `ClaimWritten` before C runs. D2 must queue on frame `N` before the map
/// phase starts; released there, W's append is accepted and the drain, its
/// register copy empty, waits on nothing.
fn drain_lpid_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5], &[2], false)?;
    let oracle = fixture_oracle(31, &[1, 2, 3, 4, 5], &[2])?;
    copies(&pool, 1..=5)?;
    let f_n = reserve_frame(&pool, 0)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::ClaimWritten, lpid(1));
    pz.report(HookPoint::LatchQueued, NO_KEY);
    // A-3c-C-D-F1 (a), Limit 3 (i): W holds MapLeaf 2's exclusive latch at
    // its pause, so C's queueing on that frame is reported too, as variant 1
    // reports it. A C that does not wait in D2 (STEP2-NO-WAIT), or that finds
    // frame `N`'s latch free (IMAGE-RECORD-AFTER-RELEASE), queues there, and
    // the wait below ends on it rather than on C's end, which never comes
    // while W is held.
    pz.report(HookPoint::LatchQueued, mapleaf(2));
    pz.report(HookPoint::MapPhaseStarted, NO_KEY);
    pz.report(HookPoint::MapDrainWait, NO_KEY);
    let (events, r_w, r_c) = thread::scope(|s| -> Result<_, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let w = spawn(s, &pz, "W", || {
            first_touch(&pool, mapleaf(2), 0).map_err(said)
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::ClaimWritten, lpid(1)) {
            pz.release_all();
            return Ok((vec![first], joined(w.join())?, Err("C did not run".into())));
        }
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        // W is released at D2's wait on frame `N`, if C comes to it, or at
        // C's first queueing on MapLeaf 2's frame, the other latch W holds;
        // else at C's end. Every event until C's end is kept.
        let mut events = Vec::new();
        let mut released = false;
        loop {
            let ev = pz.next_event();
            let stop = matches!(ev, Event::Done("C") | Event::Disconnected);
            let queued = matches!(ev, Event::Seen(HookPoint::LatchQueued, NO_KEY, f) if f == f_n)
                || seen(&ev, HookPoint::LatchQueued, mapleaf(2));
            events.push(ev);
            if queued && !released {
                pz.release(HookPoint::ClaimWritten, lpid(1));
                released = true;
            }
            if stop {
                break;
            }
        }
        pz.release(HookPoint::ClaimWritten, lpid(1));
        let r_w = joined(w.join())?;
        let r_c = joined(c.join())?;
        Ok((events, r_w, r_c))
    })?;
    let queued = events
        .iter()
        .position(|e| *e == Event::Seen(HookPoint::LatchQueued, NO_KEY, f_n));
    let started = events
        .iter()
        .position(|e| seen(e, HookPoint::MapPhaseStarted, NO_KEY));
    let drains = events
        .iter()
        .filter(|e| seen(e, HookPoint::MapDrainWait, NO_KEY))
        .count();
    let Some(queued) = queued else {
        return Err(format!(
            "C never queued on frame N before it ended: {events:?}"
        ));
    };
    if started.is_none_or(|at| at < queued) {
        return Err(format!(
            "C's map phase started before its queueing on frame N, or never: {events:?}"
        ));
    }
    if drains != 0 {
        return Err(format!(
            "the drain waited {drains} time(s) on a register copy that holds nothing: {events:?}"
        ));
    }
    r_w.map_err(|e| format!("W's first touch: {e}"))?;
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&1) != Some(&0x81) {
        return Err(format!(
            "image 1 gives page 1 the marker {:?}, not 0x81",
            read.markers.get(&1)
        ));
    }
    no_poison(&pool)
}

/// What (b)'s controller recorded.
#[derive(Debug)]
struct Drained {
    /// C's first event.
    first: Event,
    /// Y's arrival at its claim's write.
    second: Event,
    /// The reserve, the list and the register at Y's pause.
    at_pause: Option<ClaimPause>,
    /// C's events after D2's release until its first queueing: its map
    /// phase's start and its drain's wait.
    events: Vec<Event>,
    /// C's first queueing or its end.
    deciding: Event,
    /// Y's first touch and C's checkpoint.
    r_y: Result<(), String>,
    r_c: Result<ImageMapRoot, String>,
}

/// (b): the reserve holds MapLeaf 1's copy in frame `N` (seq 0), page 2's in
/// `N + 1`, and MapLeafs 4, 5 and 6's; D2 passes `N` (a map copy is let go)
/// and is paused at `Step2CopyWrite` of page 2's copy in `N + 1`; Y's first
/// touch of MapLeaf 3 claims the oldest copy, MapLeaf 1's in `N`, and is
/// paused at `ClaimWritten`, registered after D2 passed `N`. D2 released
/// ends; the drain reports `MapDrainWait` on `N` and queues on its latch;
/// released there, Y's append is accepted.
fn drain_map_copy_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[2], &[1, 3, 4, 5, 6], false)?;
    let oracle = fixture_oracle(31, &[2], &[1, 3, 4, 5, 6])?;
    // Copies, oldest first: MapLeaf 1 (frame N), page 2 (N + 1), MapLeafs 4,
    // 5 and 6.
    first_touch(&pool, mapleaf(1), 0).map_err(said)?;
    first_touch(&pool, lpid(2), 0xA2).map_err(said)?;
    for i in [4u64, 5, 6] {
        first_touch(&pool, mapleaf(i), 0).map_err(said)?;
    }
    let f_n = reserve_frame(&pool, 0)?;
    let full = ReserveInfo {
        frames: 5,
        free: 0,
        copies: 5,
        taken: 0,
        detached: 0,
    };
    if pool.reserve_info().map_err(said)? != full {
        return Err("the reserve is not five copies".into());
    }
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::Step2CopyWrite, lpid(2));
    pz.pause_at(HookPoint::ClaimWritten, mapleaf(1));
    pz.report(HookPoint::MapPhaseStarted, NO_KEY);
    pz.report(HookPoint::MapDrainWait, NO_KEY);
    pz.report(HookPoint::LatchQueued, NO_KEY);
    // M4 (i)'s own wait on the copy is reported too: a drain that passes the
    // reserve frame lets the map phase queue there instead, which the
    // controller must see rather than wait for an event that never comes.
    pz.report(HookPoint::LatchQueued, mapleaf(1));
    let run = thread::scope(|s| -> Result<Drained, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::Step2CopyWrite, lpid(2)) {
            pz.release_all();
            return Ok(Drained {
                first,
                second: Event::Disconnected,
                at_pause: None,
                events: Vec::new(),
                deciding: Event::Disconnected,
                r_y: Err("Y did not run".into()),
                r_c: joined(c.join())?,
            });
        }
        // D2 passed frame `N` and holds frame `N + 1`'s latch, before its
        // write of page 2's copy. Y's claim registers after that pass.
        let y = spawn(s, &pz, "Y", || {
            first_touch(&pool, mapleaf(3), 0).map_err(said)
        });
        let second = pz.next_event();
        if !arrived(&second, HookPoint::ClaimWritten, mapleaf(1)) {
            pz.release_all();
            let r_y = joined(y.join())?;
            release_until_c_done(&pz);
            let r_c = joined(c.join())?;
            return Ok(Drained {
                first,
                second,
                at_pause: None,
                events: Vec::new(),
                deciding: Event::Disconnected,
                r_y,
                r_c,
            });
        }
        let at_pause = claim_pause(&pool, mapleaf(3), ImageKey::map(0, 1), f_n).ok();
        pz.release(HookPoint::Step2CopyWrite, lpid(2));
        // The drain's wait on frame `N`, then its queueing on that frame's
        // latch.
        let mut events = Vec::new();
        let deciding = loop {
            let ev = pz.next_event();
            match ev {
                Event::Seen(HookPoint::LatchQueued, _, _) => break ev,
                Event::Done("C") | Event::Done("Y") | Event::Disconnected => break ev,
                other => events.push(other),
            }
        };
        pz.release(HookPoint::ClaimWritten, mapleaf(1));
        let r_y = joined(y.join())?;
        release_c_unless_ended(&pz, &deciding);
        let r_c = joined(c.join())?;
        Ok(Drained {
            first,
            second,
            at_pause,
            events,
            deciding,
            r_y,
            r_c,
        })
    })?;
    let Drained {
        first,
        second,
        at_pause,
        events,
        deciding,
        r_y,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::Step2CopyWrite, lpid(2)) {
        return Err(format!("C's first event was {first:?}"));
    }
    if !arrived(&second, HookPoint::ClaimWritten, mapleaf(1)) || arrived_frame(&second) != Some(f_n)
    {
        return Err(format!(
            "Y's first event was {second:?}, not its claim's write in frame N"
        ));
    }
    let Some(at_pause) = at_pause else {
        return Err("no state was recorded at Y's pause".into());
    };
    if at_pause.found != Ok(Some(0))
        || at_pause.slot
            != Ok(ReserveSlotInfo::Claiming {
                key: ImageKey::map(0, 1),
                content_epoch: 1,
                seq: 0,
            })
        || at_pause.record != Ok(None)
        || at_pause.in_flight != Ok(1)
    {
        return Err(format!(
            "at Y's pause the reserve, the list and the register are {at_pause:?}"
        ));
    }
    let started = events
        .iter()
        .position(|e| seen(e, HookPoint::MapPhaseStarted, NO_KEY));
    let waited = events
        .iter()
        .position(|e| *e == Event::Seen(HookPoint::MapDrainWait, NO_KEY, f_n));
    if started.is_none_or(|at| waited.is_none_or(|w| w < at)) {
        return Err(format!(
            "C's drain did not report its wait on frame N after its map phase started: \
             {events:?}"
        ));
    }
    let want = Event::Seen(HookPoint::LatchQueued, NO_KEY, f_n);
    if deciding != want {
        return Err(format!(
            "C's first queueing was {deciding:?}, not on frame N's latch after its drain's wait"
        ));
    }
    r_y.map_err(|e| format!("Y's first touch: {e}"))?;
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&2) != Some(&0x82) {
        return Err(format!(
            "image 1 gives page 2 the marker {:?}, not 0x82",
            read.markers.get(&2)
        ));
    }
    no_poison(&pool)
}

// ---- 16, 17. t_step2_record and t_step2_record_order ----

/// What the record variant's controller recorded.
#[derive(Debug)]
struct RecordRun {
    /// C's first event.
    first: Event,
    /// The reserve once W's copies are made: full, three copies.
    reserve: Result<ReserveInfo, String>,
    /// Y's arrival at its claim's write.
    second: Event,
    /// The reserve and the list at Y's pause.
    at_pause: Option<ClaimPause>,
    /// M's home once W evicted it.
    home: Result<Ref, String>,
    /// C's first event after its release: its choice, its re-check's first
    /// look, its queueing on the copy, or its end.
    first_after: Event,
    /// The reserve and the list once Y ended.
    after_y: (Slot, Record),
    /// In the order run, the event after the queueing: C's first look of the
    /// re-check of the record base, or its end.
    then: Option<Event>,
    /// Y's first touch and C's checkpoint.
    r_y: Result<(), String>,
    r_c: Result<ImageMapRoot, String>,
}

/// 16 `t_step2_record` (Work 16; S-STORE §15 I-CKPT-AT-T: "A record variant
/// (card S-OMICRON)", as card A-7b-F1 has it: M is dirty at the flip, its home
/// older than its content; "hooks hold the map phase after it has looked for
/// M's epoch copy ... and before its choice, while a writer first-touches M
/// ..., M is evicted, so that its current home moves, and a
/// claim takes the copy and is held before its append; then hold the map
/// phase after its choice, M's image ref, and before its read until the claim
/// has appended its record"; §13 step 2: the re-check looks "at the reserve
/// ..., and then ... that the list holds no record for the MapLeaf, since a
/// claim appends its record before it makes its copy unfindable"): C chose
/// M's image ref, and its re-check finds the claim's record. Mutant
/// RECHECK-IGNORES-RECORD.
///
/// Both cases of S-CHI-F1: M's home at the flip is from before epoch `k`, and
/// C's choice is M's image ref; or it is of epoch `k`, older than M's content
/// all the same, so that M's eviction keeps it and C's choice is that kept
/// home, which the re-check must refuse too. Mutant KEPT-NO-RECHECK (no
/// re-check when the base is a kept home).
#[test]
fn t_step2_record() {
    for kept in [false, true] {
        record_case(false, kept).unwrap_or_else(|e| panic!("kept home {kept}: {e}"));
    }
}

/// 17 `t_step2_record_order` (Work 17; S-STORE §15 I-CKPT-AT-T: "Its order
/// run: the same, except that the claim is released only once the map phase
/// has made the first look of its re-check or is waiting on the copy's
/// latch"): C's re-check finds the claimed copy in the reserve before it
/// looks at the list. Mutant RECHECK-RECORD-FIRST.
#[test]
fn t_step2_record_order() {
    for kept in [false, true] {
        record_case(true, kept).unwrap_or_else(|e| panic!("kept home {kept}: {e}"));
    }
}

/// The record variant's controller (`order_run` false: Work 16, C paused at
/// its choice of M's slot; `order_run` true: Work 17, C paused at the first
/// look of its re-check; `kept`: M's home at the flip is of epoch 2, so C's
/// base is that kept home): C the checkpoint, paused after its look for a copy
/// of M; W's steps on the controller; Y the claim of M's copy, paused at its
/// write.
fn record_case(order_run: bool, kept: bool) -> Result<(), String> {
    let TwoCkpt {
        file,
        pool,
        mut oracle,
        mut slots,
    } = two_ckpt()?;
    // Epoch 2 of the record variant: X touched and evicted (M at content
    // epoch 2); pages 5, 9 and 13 touched and evicted (MapLeafs 1–3 dirty at
    // content epoch 2, resident); M stays resident too, dirty, its home `h0`
    // older than its content (card A-7b-F1: only a dirty MapLeaf is copied).
    // With `kept`, M is written once before that, its home then of epoch 2.
    if kept {
        touched_and_evicted(&pool, 1, 0xA0)?;
        slots.page_evicted(&file, 1)?;
        evicted(&pool, mapleaf(0))?;
        slots.mapleaf_evicted(&file, 0, false)?;
    }
    touched_and_evicted(&pool, 1, 0xA1)?;
    slots.page_evicted(&file, 1)?;
    oracle.wrote(1, 0xA1);
    for (x, m) in [(5u64, 0xB5u8), (9, 0xB9), (13, 0xBD)] {
        touched_and_evicted(&pool, x, m)?;
        slots.page_evicted(&file, x)?;
        oracle.wrote(x, m);
    }
    let at_flip = pool.latch_leaf_parent(0).map_err(said)?.leaf_ref();
    if (at_flip.epoch == 2) != kept {
        return Err(format!("M's home at the flip is {at_flip:?}"));
    }
    let h0 = at_flip.slot;
    // The slot C must choose first.
    let base = if kept {
        h0
    } else {
        pool.image_ref(0, 0).map_err(said)?.slot
    };
    if pool.frame_of(mapleaf(0)).map_err(said)?.is_none() {
        return Err("M is not resident at the flip".into());
    }
    flip_to(&pool, &mut oracle, 3)?;
    slots.0.flip();
    let frames = pool.reserve_frames();
    if frames.start != 15 || frames.len() != 3 {
        return Err(format!("the reserve is {frames:?}, not 15..18"));
    }
    let f_n = FrameId(frames.start);
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapSourceFrame, mapleaf(0));
    if order_run {
        pz.pause_at(HookPoint::MapRecheckLooked, mapleaf(0));
    } else {
        pz.pause_at(HookPoint::MapSourceSlot, mapleaf(0));
    }
    pz.pause_at(HookPoint::ClaimWritten, mapleaf(0));
    pz.report(HookPoint::LatchQueued, mapleaf(0));
    // A-3c-C-D-F1 (b), Limit 3 (i): made before C is released from its first
    // pause. Y's first touch is of MapLeaf 3, so Y holds MapLeaf 3's
    // exclusive latch at its own: a C that takes M with no re-check
    // (SLOT-NO-RECHECK) builds M and walks on to MapLeaf 3, where it queues
    // on that frame. The first wait after the release ends on that queueing,
    // or on M's build, rather than on an event that never comes.
    pz.report(HookPoint::LatchQueued, mapleaf(3));
    pz.report(HookPoint::MapBuilt, mapleaf(0));
    let mut reads_before = 0;
    let run = thread::scope(|s| -> Result<RecordRun, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(0)) {
            pz.release_all();
            return Ok(RecordRun {
                first,
                reserve: unreached("W did not run"),
                second: Event::Disconnected,
                at_pause: None,
                home: Err("W did not run".into()),
                first_after: Event::Disconnected,
                after_y: (Err("W did not run".into()), Err("W did not run".into())),
                then: None,
                r_y: Err("W did not run".into()),
                r_c: joined(c.join())?,
            });
        }
        // The data phase wrote nothing; C found no copy of M and holds
        // nothing: W's steps.
        let w = (|| -> Result<Ref, String> {
            s3_touch_leaves(&pool, &[0, 1, 2]).map_err(said)?;
            touched_and_evicted(&pool, 2, 0xC2)?;
            oracle.wrote(2, 0xC2);
            slots.page_evicted(&file, 2)?;
            evicted(&pool, mapleaf(0))?;
            slots.mapleaf_evicted(&file, 0, false)?;
            Ok(pool.latch_leaf_parent(0).map_err(said)?.leaf_ref())
        })();
        let home = match w {
            Ok(home) => home,
            Err(e) => {
                pz.release_all();
                return Err(format!("W's steps: {e}; C: {:?}", joined(c.join())?));
            }
        };
        let reserve = pool.reserve_info().map_err(said);
        // Y: its first touch of MapLeaf 3 claims M's copy, the oldest.
        let y = spawn(s, &pz, "Y", || {
            first_touch(&pool, mapleaf(3), 0).map_err(said)
        });
        let second = pz.next_event();
        if !arrived(&second, HookPoint::ClaimWritten, mapleaf(0)) {
            pz.release_all();
            let r_y = joined(y.join())?;
            release_until_c_done(&pz);
            let r_c = joined(c.join())?;
            return Ok(RecordRun {
                first,
                reserve,
                second,
                at_pause: None,
                home: Ok(home),
                first_after: Event::Disconnected,
                after_y: (
                    unreached("Y was not paused"),
                    Err("Y was not paused".into()),
                ),
                then: None,
                r_y,
                r_c,
            });
        }
        let at_pause = claim_pause(&pool, mapleaf(3), ImageKey::map(0, 0), f_n)?;
        reads_before = file.reads().len();
        pz.release(HookPoint::MapSourceFrame, mapleaf(0));
        // A-3c-C-D-F1 (b): the wait also ends on C's queueing on MapLeaf 3's
        // latch, which the paused Y holds, and on M's build (C took M with no
        // re-check); each fails the check of this event below.
        let first_after = loop {
            let ev = pz.next_event();
            match ev {
                Event::Arrived(p, k, _)
                    if k == mapleaf(0)
                        && matches!(p, HookPoint::MapSourceSlot | HookPoint::MapRecheckLooked) =>
                {
                    break ev;
                }
                Event::Seen(HookPoint::LatchQueued, k, _) if k == mapleaf(0) || k == mapleaf(3) => {
                    break ev;
                }
                Event::Seen(HookPoint::MapBuilt, k, _) if k == mapleaf(0) => break ev,
                Event::Done("C") | Event::Done("Y") | Event::Disconnected => break ev,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        };
        pz.release(HookPoint::ClaimWritten, mapleaf(0));
        let r_y = joined(y.join())?;
        let after_y = (
            pool.reserve_find(ImageKey::map(0, 0)).map_err(said),
            pool.image_record(ImageKey::map(0, 0)).map_err(said),
        );
        // After a queueing on the copy (the order run), C's next event is the
        // first look of its re-check of the record base, or its end.
        let mut then = None;
        if seen(&first_after, HookPoint::LatchQueued, mapleaf(0)) {
            then = Some(loop {
                let ev = pz.next_event();
                match ev {
                    Event::Arrived(p, k, _)
                        if k == mapleaf(0) && p == HookPoint::MapRecheckLooked =>
                    {
                        break ev;
                    }
                    Event::Done("C") | Event::Disconnected => break ev,
                    Event::Arrived(p, k, _) => pz.release(p, k),
                    Event::Seen(..) | Event::Done(_) => {}
                }
            });
        }
        let before = file.writes().len();
        pz.release_all();
        if then
            .as_ref()
            .is_some_and(|ev| matches!(ev, Event::Done("C") | Event::Disconnected))
        {
            // C's end came at the order run's second wait: nothing is left.
        } else {
            release_c_unless_ended(&pz, &first_after);
        }
        let r_c = joined(c.join())?;
        slots.phase_taken(&file, before);
        Ok(RecordRun {
            first,
            reserve,
            second,
            at_pause: Some(at_pause),
            home: Ok(home),
            first_after,
            after_y,
            then,
            r_y,
            r_c,
        })
    })?;
    let RecordRun {
        first,
        reserve,
        second,
        at_pause,
        home,
        first_after,
        after_y,
        then,
        r_y,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(0)) {
        return Err(format!("C's first event was {first:?}"));
    }
    let full = ReserveInfo {
        frames: 3,
        free: 0,
        copies: 3,
        taken: 0,
        detached: 0,
    };
    if reserve != Ok(full) {
        return Err(format!(
            "after W's copies the reserve is {reserve:?}, not three copies and no free frame"
        ));
    }
    if !arrived(&second, HookPoint::ClaimWritten, mapleaf(0)) || arrived_frame(&second) != Some(f_n)
    {
        return Err(format!(
            "Y's first event was {second:?}, not its claim's write in frame N"
        ));
    }
    let Some(at_pause) = at_pause else {
        return Err("no state was recorded at Y's pause".into());
    };
    if at_pause.found != Ok(Some(0))
        || at_pause.slot
            != Ok(ReserveSlotInfo::Claiming {
                key: ImageKey::map(0, 0),
                content_epoch: 2,
                seq: 0,
            })
        || at_pause.record != Ok(None)
        || at_pause.reserve_holders != Ok(Holders::Exclusive)
    {
        return Err(format!(
            "at Y's pause the reserve, the list and the latch are {at_pause:?}"
        ));
    }
    let home = home?;
    if home.epoch != 3 || home.slot == h0 {
        return Err(format!(
            "M's home once W evicted it is {home:?}, not a home of epoch 3 above k"
        ));
    }
    // The first event after C's release.
    let expected: &[Event] = if order_run {
        &[
            Event::Arrived(HookPoint::MapRecheckLooked, mapleaf(0), NO_FRAME),
            Event::Seen(HookPoint::LatchQueued, mapleaf(0), f_n),
        ]
    } else {
        &[Event::Arrived(
            HookPoint::MapSourceSlot,
            mapleaf(0),
            NO_FRAME,
        )]
    };
    if !expected.contains(&first_after) {
        return Err(format!(
            "C's first event after its release was {first_after:?}, not one of {expected:?}"
        ));
    }
    let read = file.reads().get(reads_before).map(|r| r.0 / PS64);
    if read != Some(base) {
        return Err(format!("C read slot {read:?} first, not its base {base}"));
    }
    r_y.map_err(|e| format!("Y's first touch: {e}"))?;
    if !order_run && (after_y.0 != Ok(None) || after_y.1.as_ref().ok().is_none_or(|r| r.is_none()))
    {
        return Err(format!(
            "once Y ended the reserve and the list are {after_y:?}, not no copy and the claim's \
             record"
        ));
    }
    if order_run
        && seen(&first_after, HookPoint::LatchQueued, mapleaf(0))
        && then
            != Some(Event::Arrived(
                HookPoint::MapRecheckLooked,
                mapleaf(0),
                NO_FRAME,
            ))
    {
        return Err(format!(
            "after C's queueing on the copy its next event was {then:?}, not the first look of \
             its re-check"
        ));
    }
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 2, &pool, 1)?;
    let got = [
        read.markers.get(&1).copied(),
        read.markers.get(&2).copied(),
        read.markers.get(&5).copied(),
        read.markers.get(&9).copied(),
        read.markers.get(&13).copied(),
    ];
    if got != [Some(0xA1), Some(0x12), Some(0xB5), Some(0xB9), Some(0xBD)] {
        return Err(format!(
            "image 2 gives pages 1, 2, 5, 9 and 13 the markers {got:?}, not 0xA1, 0x12, 0xB5, \
             0xB9 and 0xBD"
        ));
    }
    slots.agree(&pool)?;
    no_poison(&pool)
}

// ---- 18. t_step2_record_null ----

/// What the null run's controller recorded.
#[derive(Debug)]
struct NullRun {
    /// C's first event.
    first: Event,
    /// Y's arrival at its claim's write.
    second: Event,
    /// The reserve, the list and M's home at Y's pause.
    at_pause: Option<(ClaimPause, Result<Ref, String>)>,
    /// C's first queueing on the copy, its pass to MapLeaf 4, or its end.
    deciding: Event,
    /// Y's first touch and C's checkpoint.
    r_y: Result<(), String>,
    r_c: Result<ImageMapRoot, String>,
}

/// 18 `t_step2_record_null` (Work 18; S-STORE §15 I-CKPT-AT-T: "Its null run:
/// the same, with M made and evicted in epoch `k`, so that it has no image
/// ref and, once its home has moved, no base; the claim is released only once
/// the map phase is waiting on the copy's latch or has taken M"; §13 step 2:
/// "A MapLeaf with no base ... has nothing to read: the map phase makes that
/// re-check in the hold of the latch that chose, and takes the MapLeaf as
/// having no epoch-`k` content only once it passes"): the null base's
/// re-check finds the claimed copy. Mutant NULL-BASE-UNCHECKED.
#[test]
fn t_step2_record_null() {
    t_step2_record_null_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_record_null`'s controller: C the map phase, paused after its
/// look for a copy of M = MapLeaf 3; W's steps on the controller; Y the
/// claim of M's copy, paused at its write.
fn t_step2_record_null_case() -> Result<(), String> {
    // MapLeafs 3 and 5 to 9 were never written: resident, dirty, no home.
    let (file, pool) = wide_fixture(39, &[], &[], &[3, 5, 6, 7, 8, 9])?;
    let mut oracle = fixture_oracle(39, &[], &[])?;
    let h3 = pool.latch_leaf_parent(3).map_err(said)?.leaf_ref();
    if !h3.is_null()
        || !pool.image_ref(0, 3).map_err(said)?.is_null()
        || pool.frame_of(mapleaf(3)).map_err(said)?.is_none()
    {
        return Err(format!(
            "MapLeaf 3's home is {h3:?}: not a resident MapLeaf with no home and no image ref"
        ));
    }
    let f_n = reserve_frame(&pool, 0)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapSourceFrame, mapleaf(3));
    pz.pause_at(HookPoint::ClaimWritten, mapleaf(3));
    pz.report(HookPoint::LatchQueued, mapleaf(3));
    pz.report(HookPoint::MapSourceFrame, mapleaf(4));
    let run = thread::scope(|s| -> Result<NullRun, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(3)) {
            pz.release_all();
            return Ok(NullRun {
                first,
                second: Event::Disconnected,
                at_pause: None,
                deciding: Event::Disconnected,
                r_y: unreached("W did not run"),
                r_c: joined(c.join())?,
            });
        }
        // C took MapLeafs 0–2 and found no copy of M; it holds nothing: W's
        // steps. M's copy is the oldest, in frame `N`; the reserve full;
        // MapLeaf 4 gets none.
        let w = (|| -> Result<(), String> {
            s3_touch_leaves(&pool, &[3, 5, 6, 7, 8]).map_err(said)?;
            if pool.reserve_info().map_err(said)?.free != 0
                || pool
                    .reserve_find(ImageKey::map(0, 4))
                    .map_err(said)?
                    .is_some()
            {
                return Err("the reserve is not full with no copy of MapLeaf 4".into());
            }
            touched_and_evicted(&pool, 13, 0xCD)?;
            oracle.wrote(13, 0xCD);
            evicted(&pool, mapleaf(3))?;
            Ok(())
        })();
        if let Err(e) = w {
            pz.release_all();
            return Err(format!("W's steps: {e}; C: {:?}", joined(c.join())?));
        }
        // Y: its first touch of MapLeaf 9 claims M's copy.
        let y = spawn(s, &pz, "Y", || {
            first_touch(&pool, mapleaf(9), 0).map_err(said)
        });
        let second = pz.next_event();
        if !arrived(&second, HookPoint::ClaimWritten, mapleaf(3)) {
            pz.release_all();
            let r_y = joined(y.join())?;
            release_until_c_done(&pz);
            let r_c = joined(c.join())?;
            return Ok(NullRun {
                first,
                second,
                at_pause: None,
                deciding: Event::Disconnected,
                r_y,
                r_c,
            });
        }
        let at_pause = claim_pause(&pool, mapleaf(9), ImageKey::map(0, 3), f_n).ok();
        let home = pool.latch_leaf_parent(3).map_err(said)?.leaf_ref();
        pz.release(HookPoint::MapSourceFrame, mapleaf(3));
        let deciding = loop {
            let ev = pz.next_event();
            match ev {
                Event::Seen(HookPoint::LatchQueued, k, _) if k == mapleaf(3) => break ev,
                Event::Seen(HookPoint::MapSourceFrame, k, _) if k == mapleaf(4) => break ev,
                Event::Done("C") | Event::Done("Y") | Event::Disconnected => break ev,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        };
        pz.release(HookPoint::ClaimWritten, mapleaf(3));
        let r_y = joined(y.join())?;
        release_c_unless_ended(&pz, &deciding);
        let r_c = joined(c.join())?;
        Ok(NullRun {
            first,
            second,
            at_pause: at_pause.map(|at_pause| (at_pause, Ok(home))),
            deciding,
            r_y,
            r_c,
        })
    })?;
    let NullRun {
        first,
        second,
        at_pause,
        deciding,
        r_y,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::MapSourceFrame, mapleaf(3)) {
        return Err(format!("C's first event was {first:?}"));
    }
    if !arrived(&second, HookPoint::ClaimWritten, mapleaf(3)) || arrived_frame(&second) != Some(f_n)
    {
        return Err(format!(
            "Y's first event was {second:?}, not its claim's write in frame N"
        ));
    }
    let Some((at_pause, home)) = at_pause else {
        return Err("no state was recorded at Y's pause".into());
    };
    if at_pause.found != Ok(Some(0))
        || at_pause.slot
            != Ok(ReserveSlotInfo::Claiming {
                key: ImageKey::map(0, 3),
                content_epoch: 1,
                seq: 0,
            })
        || at_pause.record != Ok(None)
        || at_pause.reserve_holders != Ok(Holders::Exclusive)
    {
        return Err(format!(
            "at Y's pause the reserve, the list and the latch are {at_pause:?}"
        ));
    }
    let home = home?;
    if home.epoch != 2 || home.is_null() {
        return Err(format!(
            "M's home once W evicted it is {home:?}, not a home of epoch 2, above k"
        ));
    }
    let want = Event::Seen(HookPoint::LatchQueued, mapleaf(3), f_n);
    if deciding != want {
        return Err(format!(
            "C's first event after its release was {deciding:?}, not its queueing on the claimed \
             copy's latch: the null base was taken without its re-check finding the copy"
        ));
    }
    r_y.map_err(|e| format!("Y's first touch: {e}"))?;
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&13) != Some(&0x1D) {
        return Err(format!(
            "image 1 gives page 13 the marker {:?}, not 0x1D",
            read.markers.get(&13)
        ));
    }
    no_poison(&pool)
}

// ---- 19. t_step2_current_home_pending ----

/// What the pending-home run's controller recorded.
#[derive(Debug)]
struct Pending {
    /// X's first event.
    first: Event,
    /// At X's pause: the list's record for M, M's ref, and the register.
    at_pause: Option<(Record, Found<Ref>, Found<u32>)>,
    /// `s1`'s use once C ended.
    use_after_c: Result<SlotUse, String>,
    /// X's eviction and C's checkpoint.
    r_x: Result<(), String>,
    r_c: Result<ImageMapRoot, String>,
}

/// 19 `t_step2_current_home_pending` (Work 19; S-STORE §15 I-CKPT-AT-T: "Its
/// pending-home run (card S-OMICRON; S-OMICRON-F1): a hook holds the
/// previous-epoch eviction after it has written M to `s1`, appended its
/// record and released M's latch, keeping its pin, and before it latches M's
/// MapInner to set the ref, while the map phase takes M from its frame,
/// rewrites M and releases the list's slots; then the eviction sets the ref,
/// slot allocations from a pool at its minimum reach every free slot, and M
/// is dropped and reloaded through the current map, which must pass §3.3";
/// §13 step 2: "the map phase decides this under the MapInner's latch, which
/// that write takes to set the ref, and frees no such home (mutant
/// PENDING-HOME-FREED)"): `s1`, a pending home, stays `Used`. Mutant
/// PENDING-HOME-FREED.
#[test]
fn t_step2_current_home_pending() {
    t_step2_current_home_pending_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_current_home_pending`'s controller: X the previous-epoch
/// eviction of MapLeaf 2, held at `MapLeafRefSetting`; C the checkpoint.
fn t_step2_current_home_pending_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[], &[2], false)?;
    let mut oracle = fixture_oracle(31, &[], &[2])?;
    let mut slots = Slots::of_ckpt_fixture(&file)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::MapLeafRefSetting, mapleaf(2));
    pz.report(HookPoint::MapBuilt, mapleaf(2));
    let run = thread::scope(|s| -> Result<Pending, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let x = spawn(s, &pz, "X", || {
            evict(&pool, mapleaf(2)).map(|_| ()).map_err(said)
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::MapLeafRefSetting, mapleaf(2)) {
            pz.release_all();
            return Ok(Pending {
                first,
                at_pause: None,
                use_after_c: Err("C did not run".into()),
                r_x: joined(x.join())?,
                r_c: Err("C did not run".into()),
            });
        }
        // E2′ wrote M to `s1`, `append_pending` recorded it, the frame is
        // deregistered and its latch dropped; X holds a pin and the gate.
        let record = pool.image_record(ImageKey::map(0, 2)).map_err(said);
        let at_pause = Some((
            record.clone(),
            pool.latch_leaf_parent(2)
                .map(|l| l.leaf_ref())
                .map_err(said),
            pool.image_list_info().map(|i| i.in_flight).map_err(said),
        ));
        let s1 = match record.and_then(|r| r.ok_or_else(|| "no record".to_string())) {
            Ok(s1) => s1,
            Err(e) => {
                pz.release_all();
                return Err(format!("at X's pause the list holds no record for M: {e}"));
            }
        };
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let mut wrote_m = false;
        loop {
            match pz.next_event() {
                Event::Done("C") | Event::Disconnected => break,
                Event::Seen(HookPoint::MapBuilt, k, _) if k == mapleaf(2) => wrote_m = true,
                Event::Seen(..) => {}
                Event::Arrived(p, k, _) => pz.release(p, k),
                Event::Done(_) => {}
            }
        }
        let use_after_c = pool.slot_use(s1.slot).map_err(said);
        pz.release(HookPoint::MapLeafRefSetting, mapleaf(2));
        let r_x = joined(x.join())?;
        let r_c = joined(c.join())?;
        if !wrote_m {
            return Err("C's map phase did not report building M".into());
        }
        Ok(Pending {
            first,
            at_pause,
            use_after_c,
            r_x,
            r_c,
        })
    })?;
    let Pending {
        first,
        at_pause,
        use_after_c,
        r_x,
        r_c,
    } = run;
    if !arrived(&first, HookPoint::MapLeafRefSetting, mapleaf(2)) {
        return Err(format!("X's first event was {first:?}"));
    }
    let Some((record, home, in_flight)) = at_pause else {
        return Err("no state was recorded at X's pause".into());
    };
    let s1 = record?.ok_or("at X's pause the list held no record for M")?;
    let home = home?;
    if s1.epoch != 1 || home.epoch != 1 {
        return Err(format!(
            "at X's pause the list's record for M is {s1:?} and M's ref {home:?}"
        ));
    }
    if in_flight != Ok(0) {
        return Err(format!(
            "at X's pause the register holds {in_flight:?}, not nothing"
        ));
    }
    if use_after_c != Ok(SlotUse::Used) {
        return Err(format!(
            "slot {}, the pending home, is {use_after_c:?} once C ended",
            s1.slot
        ));
    }
    r_x.map_err(|e| format!("X's eviction: {e}"))?;
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let current = pool.latch_leaf_parent(2).map_err(said)?.leaf_ref();
    if current != s1 {
        return Err(format!(
            "M's ref once X ended is {current:?}, not the record's {s1:?}"
        ));
    }
    // The slot oracle follows: X's write made `s1` M's home and freed the
    // old one, unlisted; every later write, the map phase's, took a fresh
    // slot.
    slots.0.wrote_mapleaf(2, s1.slot, 1, false);
    let x_write = file
        .writes()
        .iter()
        .position(|w| w.offset == s1.slot * PS64)
        .ok_or("X's write of M is not in the log")?;
    slots.phase_taken(&file, x_write + 1);
    // `n`: the free slots below `s1`.
    let mut n = 0usize;
    for slot in 3..s1.slot {
        if pool.slot_use(slot).map_err(said)? == SlotUse::Free {
            n += 1;
        }
    }
    // Pages in LPID order, skipping 8–11, `n + 1` of them, each touched once
    // and evicted.
    let mut touched = Vec::new();
    let mut x = 1u64;
    while touched.len() < n + 1 {
        if !(8..=11).contains(&x) {
            let marker = u8::try_from(0xE0 + x).map_err(|_| "no marker byte")?;
            touched_and_evicted(&pool, x, marker)?;
            oracle.wrote(x, marker);
            let (slot, _) =
                last_write(&file, KIND_LEAF, x).ok_or_else(|| format!("page {x} unwritten"))?;
            slots.page_evicted(&file, x)?;
            touched.push((x, slot));
        }
        x += 1;
    }
    // If MapLeaf 2 is resident, it is dropped clean.
    if pool.frame_of(mapleaf(2)).map_err(said)?.is_some() {
        evicted(&pool, mapleaf(2))?;
    }
    // The reload through the current map.
    let reload = pin(&pool, mapleaf(2), &Hold::nothing())
        .map_err(said)
        .and_then(|p| {
            p.latch_shared()
                .map_err(said)
                .and_then(|g| nucleus_store::map::map_ref(&g, &geom()?, 1).map_err(said))
        });
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    slots.agree(&pool)?;
    if touched.iter().any(|(_, slot)| *slot == s1.slot) {
        let (x, _) = touched
            .iter()
            .find(|(_, slot)| *slot == s1.slot)
            .ok_or("none")?;
        return Err(format!(
            "page {x}'s eviction wrote the pending home {s1:?}: {touched:?}"
        ));
    }
    let entry = reload.map_err(|e| format!("the reload of M: {e}"))?;
    if marker_at(&file, entry.slot)? != 0x42 {
        return Err(format!(
            "the reloaded M's entry for page 9 names a slot holding {:#x}, not 0x42",
            marker_at(&file, entry.slot)?
        ));
    }
    if read.markers.get(&9) != Some(&0x42) {
        return Err(format!(
            "image 1 gives page 9 the marker {:?}, not 0x42",
            read.markers.get(&9)
        ));
    }
    no_poison(&pool)
}

// ---- A-3c-C-B-F2 (b): the contention variants (20–24), and 20b ----

/// A hook that, where the list takes `key`'s record, records that record and
/// the marker at its slot (S-STORE §13 step 2: every write of epoch-`k`
/// content "appends `(page, slot, crc)` to the image-record list before it
/// releases the written frame's latch"): the hook reads the pool through a
/// weak reference.
fn record_at_append(
    weak: &WeakPool,
    key: PageKey,
    file: &Arc<WbFile>,
) -> (Arc<Mutex<Vec<Appended>>>, Hook) {
    let seen: Arc<Mutex<Vec<Appended>>> = Arc::default();
    let into = Arc::clone(&seen);
    let file = Arc::clone(file);
    let weak = weak.clone();
    let hook: Hook = Arc::new(move |point, at, _frame| {
        if point != HookPoint::ImageAppended || at != key {
            return;
        }
        let image = match key {
            PageKey::Lpid(x) => ImageKey::Lpid(x),
            PageKey::MapLeaf(i) => ImageKey::map(0, i),
        };
        let out = weak
            .upgrade()
            .ok_or_else(|| "the pool is gone".to_string())
            .and_then(|pool| {
                let record = pool.image_record(image).map_err(said)?;
                let marker = match record {
                    Some(r) => marker_at(&file, r.slot)?,
                    None => 0,
                };
                Ok((record, marker))
            });
        lock(&into).push(out);
    });
    (seen, hook)
}

/// What the reader's and the first touch's form of `t_step2_d1_wait`
/// recorded.
#[derive(Debug)]
struct D1Wait {
    /// The holder's arrival: the reader's `Holding`, or W's `DrawCandidate`.
    holding: Event,
    /// The holder's latch on page 5 at its arrival, and the reserve's copies.
    at_pause: (Result<Holders, String>, Result<ReserveInfo, String>),
    /// C's first queueing on page 5's frame, or its end.
    deciding: Event,
    /// The holder's call and C's checkpoint.
    r_holder: Result<(), String>,
    r_c: Result<ImageMapRoot, String>,
    /// Page 5's record where the list took it: the record and the marker at
    /// its slot; empty if the list never took one.
    record: Vec<Appended>,
}

/// The pass checks of `t_step2_d1_wait`'s two forms and of
/// `t_step2_phase_order` (Work 20 and 21; §5.3: "The checkpointer's step 2
/// waits on a latched frame holding no latch"): C queued on page 5's frame,
/// C's root is `Ok`, page 5's record at its append names a slot holding
/// `0x85`, and image 1 gives page 5 `0x85`.
fn d1_pass(
    file: &WbFile,
    pool: &Pool<WbFile, StdPrimitives>,
    oracle: &EpochOracle,
    f5: FrameId,
    run: D1Wait,
) -> Result<(), String> {
    let D1Wait {
        holding: _,
        at_pause: _,
        deciding,
        r_holder,
        r_c,
        record,
    } = run;
    let want = Event::Seen(HookPoint::LatchQueued, lpid(5), f5);
    if deciding != want {
        return Err(format!(
            "C's first event was {deciding:?}, not its queueing on page 5's frame: D1 did not \
             wait for the frame's latch"
        ));
    }
    r_holder.map_err(|e| format!("the holder's call: {e}"))?;
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    if record.len() != 1 {
        return Err(format!(
            "the list took {:?} records for page 5, not one",
            record.len()
        ));
    }
    let (record, marker) = record[0].clone()?;
    let Some(record) = record else {
        return Err("the list took no record for page 5".into());
    };
    if marker != 0x85 {
        return Err(format!(
            "page 5's record names a slot holding the marker {marker:#x}, not 0x85"
        ));
    }
    let read = check_image(file, root, oracle, 1, pool, 2)?;
    if read.markers.get(&5) != Some(&0x85) || !read.slots.contains(&record.slot) {
        return Err(format!(
            "image 1 gives page 5 the marker {:?} and names the record's slot {}: {:?}",
            read.markers.get(&5),
            record.slot,
            read.slots.contains(&record.slot)
        ));
    }
    no_poison(pool)
}

/// 20 `t_step2_d1_wait` (A-3c-C-B-F2 (b); SS14; §5.3: "The checkpointer's
/// step 2 waits on a latched frame holding no latch"; §13 step 2's data
/// phase: "the dirty frames with content epoch `≤ k`"): two forms, each on a
/// fresh fixture, where C's D1 meets page 5's frame, dirty at content epoch 1
/// with no copy, while another thread holds its latch. Mutant D1-TRY-LATCH.
#[test]
fn t_step2_d1_wait() {
    d1_wait_reader_case().unwrap_or_else(|e| panic!("(a) a reader's shared latch: {e}"));
    d1_wait_touch_case().unwrap_or_else(|e| panic!("(b) a first touch: {e}"));
}

/// (a) A reader's shared latch: R pins page 5, latches it shared and waits
/// on a channel the test owns for `Go`.
fn d1_wait_reader_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[5], &[], false)?;
    let oracle = fixture_oracle(31, &[5], &[])?;
    s3_touch_leaves(&pool, &[1]).map_err(said)?;
    let (pool, weak) = shared(pool);
    let f5 = frame_of(&pool, lpid(5)).map_err(said)?;
    let (record, recorder) = record_at_append(&weak, lpid(5), &file);
    let pz = Pauser::new();
    pool.set_hook(Some(both(pz.hook(), m4_budget(recorder))));
    pz.report(HookPoint::LatchQueued, lpid(5));
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let run = thread::scope(|s| -> Result<D1Wait, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let at = pz.clone();
        let pool_r = Arc::clone(&pool);
        let r = spawn(s, &pz, "R", move || {
            let p = pin(&pool_r, lpid(5), &Hold::nothing()).map_err(said)?;
            let shared = p.latch_shared().map_err(said)?;
            at.done("Holding");
            let _ = go_rx.recv();
            drop(shared);
            Ok(())
        });
        let holding = pz.next_event();
        if holding != Event::Done("Holding") {
            let _ = go_tx.send(());
            pz.release_all();
            return Ok(D1Wait {
                holding,
                at_pause: (Err("R did not hold".into()), Err("R did not hold".into())),
                deciding: Event::Disconnected,
                r_holder: joined(r.join())?,
                r_c: Err("C did not run".into()),
                record: Vec::new(),
            });
        }
        // R holds page 5's pin and shared latch.
        let at_pause = (
            pool.latch_info(f5).map(|i| i.holders).map_err(said),
            pool.reserve_info().map_err(said),
        );
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let deciding = loop {
            let ev = pz.next_event();
            match ev {
                Event::Seen(HookPoint::LatchQueued, _, _) => break ev,
                Event::Done("C") | Event::Done("R") | Event::Disconnected => break ev,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        };
        let _ = go_tx.send(());
        let r_holder = joined(r.join())?;
        release_c_unless_ended(&pz, &deciding);
        let r_c = joined(c.join())?;
        Ok(D1Wait {
            holding,
            at_pause,
            deciding,
            r_holder,
            r_c,
            record: lock(&record).clone(),
        })
    })?;
    pool.set_hook(None);
    let D1Wait {
        holding,
        at_pause,
        deciding,
        r_holder,
        r_c,
        record,
    } = run;
    if holding != Event::Done("Holding") {
        return Err(format!("R's first event was {holding:?}"));
    }
    if at_pause.0 != Ok(Holders::Shared(1))
        || at_pause.1.as_ref().ok().is_none_or(|i| i.copies != 0)
    {
        return Err(format!(
            "at R's hold page 5's latch is held by {:?} and the reserve is {:?}",
            at_pause.0, at_pause.1
        ));
    }
    d1_pass(
        &file,
        &pool,
        &oracle,
        f5,
        D1Wait {
            holding,
            at_pause,
            deciding,
            r_holder,
            r_c,
            record,
        },
    )
}

/// (b) A first touch: W's first touch of page 5 is paused at `DrawCandidate`
/// on frame `N`, holding page 5's exclusive latch, before any copy exists.
fn d1_wait_touch_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[5], &[], false)?;
    let oracle = fixture_oracle(31, &[5], &[])?;
    let f_n = reserve_frame(&pool, 0)?;
    let f5 = frame_of(&pool, lpid(5)).map_err(said)?;
    let (pool, weak) = shared(pool);
    let (record, recorder) = record_at_append(&weak, lpid(5), &file);
    let pz = Pauser::new();
    pool.set_hook(Some(both(pz.hook(), m4_budget(recorder))));
    pz.pause_at(HookPoint::DrawCandidate, NO_KEY);
    pz.report(HookPoint::LatchQueued, lpid(5));
    let run = thread::scope(|s| -> Result<(D1Wait, Option<FrameId>), String> {
        let _release = ReleaseAllOnDrop(&pz);
        let w = spawn(s, &pz, "W", || {
            first_touch(&pool, lpid(5), 0xB5).map_err(said)
        });
        let holding = pz.next_event();
        if !arrived(&holding, HookPoint::DrawCandidate, NO_KEY) {
            pz.release_all();
            return Ok((
                D1Wait {
                    holding,
                    at_pause: (Err("W did not hold".into()), Err("W did not hold".into())),
                    deciding: Event::Disconnected,
                    r_holder: joined(w.join())?,
                    r_c: Err("C did not run".into()),
                    record: Vec::new(),
                },
                None,
            ));
        }
        let candidate = arrived_frame(&holding);
        // W holds page 5's exclusive latch; page 5 is still dirty at content
        // epoch 1 and has no copy; nothing of the reserve.
        let at_pause = (
            pool.latch_info(f5).map(|i| i.holders).map_err(said),
            pool.reserve_info().map_err(said),
        );
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let deciding = loop {
            let ev = pz.next_event();
            match ev {
                Event::Seen(HookPoint::LatchQueued, _, _) => break ev,
                Event::Done("C") | Event::Done("W") | Event::Disconnected => break ev,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        };
        pz.release(HookPoint::DrawCandidate, NO_KEY);
        let r_holder = joined(w.join())?;
        release_c_unless_ended(&pz, &deciding);
        let r_c = joined(c.join())?;
        Ok((
            D1Wait {
                holding,
                at_pause,
                deciding,
                r_holder,
                r_c,
                record: lock(&record).clone(),
            },
            candidate,
        ))
    })?;
    pool.set_hook(None);
    let (run, candidate) = run;
    if !arrived(&run.holding, HookPoint::DrawCandidate, NO_KEY) || candidate != Some(f_n) {
        return Err(format!(
            "W's first event was {:?} in frame {candidate:?}, not its candidate in frame N",
            run.holding
        ));
    }
    if run.at_pause.0 != Ok(Holders::Exclusive)
        || run.at_pause.1.as_ref().ok().is_none_or(|i| i.copies != 0)
    {
        return Err(format!(
            "at W's pause page 5's latch is held by {:?} and the reserve is {:?}",
            run.at_pause.0, run.at_pause.1
        ));
    }
    d1_pass(&file, &pool, &oracle, f5, run)
}

/// 21 `t_step2_phase_order` (A-3c-C-B-F2 (b); SS08; §13 step 2's data phase
/// lists "the dirty frames with content epoch `≤ k`, and the epoch copies
/// (§5.6)", the frames first: every copy of a page with content epoch `≤ k`
/// exists before D2 starts): variant 20 (b)'s schedule, with D2's write of
/// page 5's copy seen before C's end. Mutant D2-BEFORE-D1.
#[test]
fn t_step2_phase_order() {
    t_step2_phase_order_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_phase_order`'s controller.
fn t_step2_phase_order_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[5], &[], false)?;
    let oracle = fixture_oracle(31, &[5], &[])?;
    let f_n = reserve_frame(&pool, 0)?;
    let f5 = frame_of(&pool, lpid(5)).map_err(said)?;
    let (pool, weak) = shared(pool);
    let (record, recorder) = record_at_append(&weak, lpid(5), &file);
    let pz = Pauser::new();
    pool.set_hook(Some(both(pz.hook(), m4_budget(recorder))));
    pz.pause_at(HookPoint::DrawCandidate, NO_KEY);
    pz.report(HookPoint::LatchQueued, lpid(5));
    pz.report(HookPoint::Step2CopyWrite, lpid(5));
    let run = thread::scope(|s| -> Result<(D1Wait, bool, bool), String> {
        let _release = ReleaseAllOnDrop(&pz);
        let w = spawn(s, &pz, "W", || {
            first_touch(&pool, lpid(5), 0xB5).map_err(said)
        });
        let holding = pz.next_event();
        if !arrived(&holding, HookPoint::DrawCandidate, NO_KEY) {
            pz.release_all();
            return Ok((
                D1Wait {
                    holding,
                    at_pause: (Err("W did not hold".into()), Err("W did not hold".into())),
                    deciding: Event::Disconnected,
                    r_holder: joined(w.join())?,
                    r_c: Err("C did not run".into()),
                    record: Vec::new(),
                },
                false,
                false,
            ));
        }
        let candidate = arrived_frame(&holding);
        if candidate != Some(f_n) {
            pz.release_all();
            return Err(format!("W's candidate is frame {candidate:?}, not frame N"));
        }
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let deciding = loop {
            let ev = pz.next_event();
            match ev {
                Event::Seen(HookPoint::LatchQueued, _, _) => break ev,
                Event::Done("C") | Event::Done("W") | Event::Disconnected => break ev,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        };
        // W goes on to its end; C's events until its end: D2's write of
        // page 5's copy must come before it.
        pz.release(HookPoint::DrawCandidate, NO_KEY);
        let mut copy_written = false;
        let mut w_done = false;
        // A-3c-C-D-F1 (c), Limit 3 (ii): C's end, once taken by the wait
        // above, is not waited for again. A D1 that does not wait for the
        // frame's latch (D1-TRY-LATCH) ends C there, and no copy's write came
        // before its end: the check of `copy_written` fails.
        if !matches!(deciding, Event::Done("C") | Event::Disconnected) {
            loop {
                match pz.next_event() {
                    Event::Done("C") | Event::Disconnected => break,
                    Event::Seen(HookPoint::Step2CopyWrite, k, _) if k == lpid(5) => {
                        copy_written = true;
                    }
                    Event::Done("W") => w_done = true,
                    Event::Seen(..) | Event::Done(_) => {}
                    Event::Arrived(p, k, _) => pz.release(p, k),
                }
            }
        }
        let r_holder = joined(w.join())?;
        let r_c = joined(c.join())?;
        Ok((
            D1Wait {
                holding,
                at_pause: (Err("not read".into()), Err("not read".into())),
                deciding,
                r_holder,
                r_c,
                record: lock(&record).clone(),
            },
            copy_written,
            w_done,
        ))
    })?;
    pool.set_hook(None);
    let (run, copy_written, _w_done) = run;
    if !arrived(&run.holding, HookPoint::DrawCandidate, NO_KEY) {
        return Err(format!("W's first event was {:?}", run.holding));
    }
    if !copy_written {
        return Err(
            "no Step2CopyWrite of page 5's copy came before C's end: D2 ran before the first \
             touch installed the copy"
                .to_string(),
        );
    }
    d1_pass(&file, &pool, &oracle, f5, run)
}

/// What `t_step2_adopt_order`'s controller recorded.
#[derive(Debug)]
struct AdoptOrder {
    /// C's arrival at the end of page 5's pin.
    first: Event,
    /// At the pause: page 5's latch and pin count, the reserve's copy of
    /// MapLeaf 1, page 5's entry, and the list's record for page 5.
    at_pause: (Held, Found<u64>, Slot, Found<Ref>, Record),
    /// X's eviction of MapLeaf 1.
    r_x: Result<(), String>,
    /// C's checkpoint.
    r_c: Result<ImageMapRoot, String>,
}

/// 22 `t_step2_adopt_order` (A-3c-C-B-F2 (b); SS28; §13 step 2's data phase:
/// "when a written frame was not mutated in epoch `k+1` ... its new slot also
/// becomes its current home"; §4.1: the pin a dirty page holds on its MapLeaf
/// ends when the page is written; `set_entry_locked`: "The MapLeaf must be
/// resident"): the entry is set before the pin ends. Mutant
/// ADOPT-UNPIN-BEFORE-ENTRY.
#[test]
fn t_step2_adopt_order() {
    t_step2_adopt_order_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_adopt_order`'s controller: C the data phase, paused at the end of
/// page 5's pin on MapLeaf 1; the controller evicts MapLeaf 1.
fn t_step2_adopt_order_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[5], &[], false)?;
    let oracle = fixture_oracle(31, &[5], &[])?;
    s3_touch_leaves(&pool, &[1]).map_err(said)?;
    let f5 = frame_of(&pool, lpid(5)).map_err(said)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::DirtyUnpinned, mapleaf(1));
    let run = thread::scope(|s| -> Result<AdoptOrder, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::DirtyUnpinned, mapleaf(1)) {
            pz.release_all();
            return Ok(AdoptOrder {
                first,
                at_pause: (
                    unreached("C was not paused"),
                    unreached("C was not paused"),
                    unreached("C was not paused"),
                    unreached("C was not paused"),
                    unreached("C was not paused"),
                ),
                r_x: Err("X did not run".into()),
                r_c: joined(c.join())?,
            });
        }
        // C wrote page 5 and appended its record; it holds page 5's
        // exclusive latch and pin; page 5 is clean, so its §4.1 pin on
        // MapLeaf 1 has ended; MapLeaf 1 is dirty at content epoch 2 since
        // the pre-touch, which made no copy: it was clean (card A-7b-F1).
        let at_pause = (
            pool.latch_info(f5).map(|i| i.holders).map_err(said),
            pool.frame_info(f5).map(|i| i.pins).map_err(said),
            pool.reserve_find(ImageKey::map(0, 1)).map_err(said),
            pool.entry_of(5).map_err(said),
            pool.image_record(ImageKey::Lpid(5)).map_err(said),
        );
        // X: MapLeaf 1 evicted, a dirty eviction at content epoch `e`.
        let x = evicted(&pool, mapleaf(1));
        if let Err(e) = x {
            pz.release_all();
            return Err(format!("X's eviction: {e}; C: {:?}", joined(c.join())?));
        }
        let resident = pool.frame_of(mapleaf(1)).map_err(said)?;
        pz.release(HookPoint::DirtyUnpinned, mapleaf(1));
        release_until_c_done(&pz);
        let r_c = joined(c.join())?;
        if resident.is_some() {
            return Err("MapLeaf 1 is still in the page table after its eviction".into());
        }
        Ok(AdoptOrder {
            first,
            at_pause,
            r_x: x,
            r_c,
        })
    })?;
    let AdoptOrder {
        first,
        at_pause,
        r_x,
        r_c,
    } = run;
    let (holders, pins, copy, entry, record) = at_pause;
    if !arrived(&first, HookPoint::DirtyUnpinned, mapleaf(1)) {
        return Err(format!("C's first event was {first:?}"));
    }
    if holders != Ok(Holders::Exclusive) || pins != Ok(1) || copy != Ok(None) {
        return Err(format!(
            "at the pause page 5's latch is held by {holders:?} with {pins:?} pin(s), and \
             MapLeaf 1's copy is at reserve slot {copy:?}"
        ));
    }
    let set_first = matches!(
        (&entry, &record),
        (Ok(entry), Ok(Some(record))) if entry == record
    );
    if !set_first {
        return Err(format!(
            "at the pause page 5's entry is {entry:?} and the list's record for it {record:?}: \
             the entry is not set before the pin that keeps the MapLeaf resident ends"
        ));
    }
    r_x?;
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&5) != Some(&0x85) {
        return Err(format!(
            "image 1 gives page 5 the marker {:?}, not 0x85",
            read.markers.get(&5)
        ));
    }
    no_poison(&pool)
}

/// What `t_step2_copy_release`'s controller recorded.
#[derive(Debug)]
struct CopyRelease {
    /// C's arrival at its append of page 1's record.
    first: Event,
    /// At it: the list's record, slot 0, and frame `N`'s latch.
    at_append: (Record, SlotState, Held),
    /// W's arrival at its candidate.
    second: Event,
    /// C's arrival at its release of frame `N`'s latch.
    third: Event,
    /// At it: slot 0 and the reserve's index.
    at_release: (SlotState, Slot),
    /// W's first touch and C's checkpoint.
    r_w: Result<(), String>,
    r_c: Result<ImageMapRoot, String>,
    /// Once W ended: the list's records for pages 1 and 2, and W's copy.
    after_w: (Record, Record, Slot),
}

/// 23 `t_step2_copy_release` (A-3c-C-B-F2 (b); SS42; §5.6 "Reserve": "No
/// thread returns a frame to the reserve while it holds the frame's latch",
/// and a claim "re-checks under it that the frame is still the epoch copy it
/// chose ... since its candidate may be stale: another claim may have reused
/// the frame, or step 2's map phase may have detached the copy and returned
/// the frame to the reserve"; D2 returns a copy it wrote the same way:
/// `Detached` under its latch, then the latch, then `Free`): W's re-check
/// finds the frame no copy and moves on. Mutant
/// COPY-RELEASED-BEFORE-DETACH.
#[test]
fn t_step2_copy_release() {
    t_step2_copy_release_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_copy_release`'s controller: C the data phase, paused at its
/// append of page 1's copy and then at its release of frame `N`'s latch; W
/// the claimant, paused at its candidate.
fn t_step2_copy_release_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5], &[2], false)?;
    let oracle = fixture_oracle(31, &[1, 2, 3, 4, 5], &[2])?;
    copies(&pool, 1..=5)?;
    let f_n = reserve_frame(&pool, 0)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::ImageAppended, lpid(1));
    pz.pause_at(HookPoint::ClaimCandidate, lpid(1));
    let run = thread::scope(|s| -> Result<CopyRelease, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        let first = pz.next_event();
        if !arrived(&first, HookPoint::ImageAppended, lpid(1)) {
            pz.release_all();
            return Ok(CopyRelease {
                first,
                at_append: (
                    unreached("C was not paused at its append"),
                    unreached("C was not paused at its append"),
                    unreached("C was not paused at its append"),
                ),
                second: Event::Disconnected,
                third: Event::Disconnected,
                at_release: (
                    unreached("C was not paused at its append"),
                    unreached("C was not paused at its append"),
                ),
                r_w: Err("W did not run".into()),
                r_c: joined(c.join())?,
                after_w: (
                    unreached("C was not paused at its append"),
                    unreached("C was not paused at its append"),
                    unreached("C was not paused at its append"),
                ),
            });
        }
        // D2 holds frame `N`'s latch; page 1's record is in the list; slot 0
        // is still page 1's copy.
        let at_append = (
            pool.image_record(ImageKey::Lpid(1)).map_err(said),
            pool.reserve_slot(0).map_err(said),
            pool.latch_info(f_n).map(|i| i.holders).map_err(said),
        );
        // W: its first touch of MapLeaf 2 needs a copy; the draw finds no
        // free frame; its candidate is page 1's copy.
        let w = spawn(s, &pz, "W", || {
            first_touch(&pool, mapleaf(2), 0).map_err(said)
        });
        let second = pz.next_event();
        if !arrived(&second, HookPoint::ClaimCandidate, lpid(1)) {
            pz.release_all();
            let r_w = joined(w.join())?;
            release_until_c_done(&pz);
            let r_c = joined(c.join())?;
            return Ok(CopyRelease {
                first,
                at_append,
                second,
                third: Event::Disconnected,
                at_release: (
                    unreached("W was not paused at its candidate"),
                    unreached("W was not paused at its candidate"),
                ),
                r_w,
                r_c,
                after_w: (
                    unreached("W was not paused at its candidate"),
                    unreached("W was not paused at its candidate"),
                    unreached("W was not paused at its candidate"),
                ),
            });
        }
        // Armed before C goes on: the next release of a reserve frame's
        // latch is C's, of frame `N`.
        pz.pause_at(HookPoint::ReserveUnlatched, NO_KEY);
        pz.release(HookPoint::ImageAppended, lpid(1));
        let third = pz.next_event();
        if !arrived(&third, HookPoint::ReserveUnlatched, NO_KEY)
            || arrived_frame(&third) != Some(f_n)
        {
            pz.release_all();
            let r_w = joined(w.join())?;
            release_until_c_done(&pz);
            let r_c = joined(c.join())?;
            return Ok(CopyRelease {
                first,
                at_append,
                second,
                third,
                at_release: (
                    unreached("C was not paused at its release"),
                    unreached("C was not paused at its release"),
                ),
                r_w,
                r_c,
                after_w: (
                    unreached("C was not paused at its release"),
                    unreached("C was not paused at its release"),
                    unreached("C was not paused at its release"),
                ),
            });
        }
        // C released frame `N`'s latch and holds nothing of the reserve.
        let at_release = (
            pool.reserve_slot(0).map_err(said),
            pool.reserve_find(ImageKey::Lpid(1)).map_err(said),
        );
        pz.release(HookPoint::ClaimCandidate, lpid(1));
        let mut c_ended = false;
        loop {
            match pz.next_event() {
                Event::Done("W") | Event::Disconnected => break,
                Event::Done("C") => {
                    c_ended = true;
                    break;
                }
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        }
        let r_w = joined(w.join())?;
        let after_w = (
            pool.image_record(ImageKey::Lpid(1)).map_err(said),
            pool.image_record(ImageKey::Lpid(2)).map_err(said),
            pool.reserve_find(ImageKey::map(0, 2)).map_err(said),
        );
        pz.release(HookPoint::ReserveUnlatched, NO_KEY);
        if !c_ended {
            release_until_c_done(&pz);
        }
        let r_c = joined(c.join())?;
        Ok(CopyRelease {
            first,
            at_append,
            second,
            third,
            at_release,
            r_w,
            r_c,
            after_w,
        })
    })?;
    let CopyRelease {
        first,
        at_append,
        second,
        third,
        at_release,
        r_w,
        r_c,
        after_w,
    } = run;
    if !arrived(&first, HookPoint::ImageAppended, lpid(1)) || arrived_frame(&first) != Some(f_n) {
        return Err(format!(
            "C's first event was {first:?}, not its append of page 1's record in frame N"
        ));
    }
    if at_append.0.as_ref().ok().is_none_or(|r| r.is_none())
        || at_append.1
            != Ok(ReserveSlotInfo::Copy {
                key: ImageKey::Lpid(1),
                content_epoch: 1,
                seq: 0,
            })
        || at_append.2 != Ok(Holders::Exclusive)
    {
        return Err(format!(
            "at C's append the list, slot 0 and frame N's latch are {at_append:?}"
        ));
    }
    if !arrived(&second, HookPoint::ClaimCandidate, lpid(1)) || arrived_frame(&second) != Some(f_n)
    {
        return Err(format!(
            "W's first event was {second:?}, not its candidate in frame N"
        ));
    }
    if !arrived(&third, HookPoint::ReserveUnlatched, NO_KEY) {
        return Err(format!(
            "C's event after its append was {third:?}, not its release of frame N's latch"
        ));
    }
    if at_release != (Ok(ReserveSlotInfo::Detached), Ok(None)) {
        return Err(format!(
            "at C's release of frame N's latch slot 0 is {:?} and the index holds {:?}, not \
             Detached and nothing: the copy was still findable under a released latch",
            at_release.0, at_release.1
        ));
    }
    r_w.map_err(|e| format!("W's first touch: {e}"))?;
    if after_w.0.as_ref().ok().is_none_or(|r| r.is_none())
        || after_w.1.as_ref().ok().is_none_or(|r| r.is_none())
        || after_w.2 != Ok(Some(1))
    {
        return Err(format!(
            "once W ended the list holds {:?} for page 1 and {:?} for page 2, and W's copy of \
             MapLeaf 2 is at {:?}",
            after_w.0, after_w.1, after_w.2
        ));
    }
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    let got = [read.markers.get(&1).copied(), read.markers.get(&2).copied()];
    if got != [Some(0x81), Some(0x82)] {
        return Err(format!(
            "image 1 gives pages 1 and 2 the markers {got:?}, not 0x81 and 0x82"
        ));
    }
    no_poison(&pool)
}

/// What `t_step2_starts_again`'s controller recorded.
#[derive(Debug)]
struct StartsAgain {
    /// W1's arrival at its latched candidate.
    first: Event,
    /// At it: slot 0, the index, and the list's record for page 1.
    at_pause: (SlotState, Slot, Record),
    /// The reserve once the controller held its four frames.
    held: Result<ReserveInfo, String>,
    /// How many `ClaimCandidate` reports on page 1's copy W3 made before its
    /// end or its second one, and the event that ended the wait.
    candidates: usize,
    deciding: Event,
    /// C's queueing on page 6's frame, or the event that came instead.
    queued: Event,
    /// W1's, W3's and C's calls.
    r_w1: Result<(), String>,
    r_w3: Result<(), String>,
    r_c: Result<ImageMapRoot, String>,
    /// Page 1's and page 6's records where the list took them.
    records: Vec<PageKey>,
    /// The reserve's index for page 1 once W1 ended.
    found_after_w1: Result<Option<u32>, String>,
}

/// 24 `t_step2_starts_again` (A-3c-C-B-F2 (b); SR73; §5.6 "Reserve": "A draw
/// and a claim each try every candidate once, and a candidate latched when
/// tried may be free a moment later, so a pass of both may find no frame: the
/// writer then starts again from the draw, and neither ever blocks"): W3's
/// first touch spins between its passes while W1 holds the only claimable
/// copy, and ends once W1's frame is free. Mutant ACQUIRE-NO-START-AGAIN.
#[test]
fn t_step2_starts_again() {
    t_step2_starts_again_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_starts_again`'s controller: W1 a test-only caller of the
/// reserve, paused at its latched candidate; W3 a first touch needing a copy;
/// C the checkpoint. W1 and the controller are test-only callers of the
/// reserve (Notes OP-D7). The controller is bounded by its releases, never by
/// a count of W3's reports (A-3c-C-B's RW-1).
fn t_step2_starts_again_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 6], &[], false)?;
    let oracle = fixture_oracle(31, &[1, 6], &[])?;
    let f_n = reserve_frame(&pool, 0)?;
    let (pool, weak) = shared(pool);
    // A copy of page 1 by `s3_first_touch`: the only copy, in frame `N`.
    first_touch(&pool, lpid(1), 0xB1).map_err(said)?;
    // The controller draws the other four frames and holds them.
    let mut held: Vec<ReserveFrame<'_, WbFile, StdPrimitives>> = Vec::new();
    for _ in 0..4 {
        held.push(
            pool.reserve_draw()
                .map_err(said)?
                .ok_or("the controller drew no free frame")?,
        );
    }
    let info = pool.reserve_info().map_err(said)?;
    let (record1, recorder1) = record_at_append(&weak, lpid(1), &file);
    let (record6, recorder6) = record_at_append(&weak, lpid(6), &file);
    let pz = Pauser::new();
    pool.set_hook(Some(both(pz.hook(), m4_budget(both(recorder1, recorder6)))));
    pz.pause_at(HookPoint::ClaimLatched, lpid(1));
    let run = thread::scope(|s| -> Result<StartsAgain, String> {
        let _release = ReleaseAllOnDrop(&pz);
        // A-3c-C-D-F1 (d), Limit 3 (iii): the controller's four frames are
        // the closure's second local, so a return before their release drops
        // them (a local declared after the guard drops first) before the
        // scope joins C and W3, which would otherwise wait on them: C's D2
        // latches every reserve frame blocking, and W3 spins until a frame
        // is free.
        let mut held = std::mem::take(&mut held);
        // W1, holding no page: a claim of the only copy, released unused.
        let w1 = spawn(s, &pz, "W1", || {
            let rf = pool.reserve_acquire().map_err(said)?;
            rf.release_unused();
            Ok(())
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::ClaimLatched, lpid(1)) {
            pz.release_all();
            return Ok(StartsAgain {
                first,
                at_pause: (
                    Err("W1 was not paused".into()),
                    Err(String::new()),
                    Err(String::new()),
                ),
                held: Ok(info),
                candidates: 0,
                deciding: Event::Disconnected,
                queued: Event::Disconnected,
                r_w1: joined(w1.join())?,
                r_w3: Err("W3 did not run".into()),
                r_c: Err("C did not run".into()),
                records: Vec::new(),
                found_after_w1: Err("W1 was not paused".into()),
            });
        }
        // W1 holds frame `N`'s latch; slot 0 is still page 1's copy, in the
        // list and the index.
        let at_pause = (
            pool.reserve_slot(0).map_err(said),
            pool.reserve_find(ImageKey::Lpid(1)).map_err(said),
            pool.image_record(ImageKey::Lpid(1)).map_err(said),
        );
        pz.report(HookPoint::ClaimCandidate, lpid(1));
        // A queueing on a reserve frame's latch is reported from before W3's
        // spawn (A-3c-C-F, Work 5; F1 (e), Limit 3 (i)): a claim that blocks
        // on the frame W1 holds reports its queueing, and the deciding wait
        // below must end there, since "neither ever blocks" is the sentence
        // the test pins; and a C that passed page 6 waits in D2 on a frame
        // another holds, which the controller must see rather than wait for
        // an event that never comes.
        pz.report(HookPoint::LatchQueued, NO_KEY);
        // W3: a first touch of page 6, dirty at content epoch 1, so it needs
        // a copy; it holds page 6's exclusive latch.
        let w3 = spawn(s, &pz, "W3", || {
            first_touch(&pool, lpid(6), 0xB6).map_err(said)
        });
        // The first of W3's second `ClaimCandidate` on page 1's copy and its
        // end: one report per pass of `reserve_acquire`; or W3's queueing on
        // a reserve frame's latch, which no pass makes on a correct build.
        let mut candidates = 0usize;
        let deciding = loop {
            let ev = pz.next_event();
            match ev {
                Event::Seen(HookPoint::ClaimCandidate, k, _) if k == lpid(1) => {
                    candidates += 1;
                    if candidates == 2 {
                        break ev;
                    }
                }
                Event::Seen(HookPoint::LatchQueued, NO_KEY, _) => break ev,
                Event::Done("W3") | Event::Done("W1") | Event::Disconnected => break ev,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        };
        pz.report(HookPoint::LatchQueued, lpid(6));
        let c = spawn(s, &pz, "C", || s1_checkpoint(&pool).map_err(said));
        // C's queueing on page 6's frame (D1 waits for the first touch),
        // passing over W3's further reports; a `Done` before it is
        // unexpected.
        let queued = loop {
            let ev = pz.next_event();
            match ev {
                Event::Seen(HookPoint::LatchQueued, _, _) => break ev,
                Event::Done(_) | Event::Disconnected => break ev,
                Event::Arrived(..) | Event::Seen(..) => {}
            }
        };
        // Every `Done` counts where it comes: W3, spinning on the only copy,
        // may end between W1's release of frame `N` and W1's own end.
        let mut w3_done =
            matches!(deciding, Event::Done("W3")) || matches!(queued, Event::Done("W3"));
        let mut c_done = matches!(queued, Event::Done("C"));
        // W1 is released: its claim records page 1 and frame `N` is `Free`
        // again.
        pz.release(HookPoint::ClaimLatched, lpid(1));
        loop {
            match pz.next_event() {
                Event::Done("W1") | Event::Disconnected => break,
                Event::Done("W3") => w3_done = true,
                Event::Done("C") => c_done = true,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        }
        let r_w1 = joined(w1.join())?;
        let found_after_w1 = pool.reserve_find(ImageKey::Lpid(1)).map_err(said);
        // The controller returns its four frames before it waits for C: D2
        // latches every reserve frame blocking, so C would wait on them.
        for rf in held.drain(..) {
            rf.release_unused();
        }
        while !(w3_done && c_done) {
            match pz.next_event() {
                Event::Done("W3") => w3_done = true,
                Event::Done("C") => c_done = true,
                Event::Disconnected => break,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        }
        let r_w3 = joined(w3.join())?;
        let r_c = joined(c.join())?;
        let mut records = Vec::new();
        if lock(&record1).len() == 1 {
            records.push(lpid(1));
        }
        if lock(&record6).len() == 1 {
            records.push(lpid(6));
        }
        Ok(StartsAgain {
            first,
            at_pause,
            held: Ok(info),
            candidates,
            deciding,
            queued,
            r_w1,
            r_w3,
            r_c,
            records,
            found_after_w1,
        })
    })?;
    pool.set_hook(None);
    let StartsAgain {
        first,
        at_pause,
        held: held_info,
        candidates,
        deciding,
        queued,
        r_w1,
        r_w3,
        r_c,
        records,
        found_after_w1,
    } = run;
    if !arrived(&first, HookPoint::ClaimLatched, lpid(1)) || arrived_frame(&first) != Some(f_n) {
        return Err(format!(
            "W1's first event was {first:?}, not its latched candidate in frame N"
        ));
    }
    let full = ReserveInfo {
        frames: 5,
        free: 0,
        copies: 1,
        taken: 4,
        detached: 0,
    };
    if held_info != Ok(full) {
        return Err(format!(
            "with the controller's four frames held the reserve is {held_info:?}"
        ));
    }
    if at_pause.0
        != Ok(ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(1),
            content_epoch: 1,
            seq: 0,
        })
        || at_pause.1 != Ok(Some(0))
        || at_pause.2 != Ok(None)
    {
        return Err(format!(
            "at W1's pause slot 0, the index and the list are {at_pause:?}"
        ));
    }
    let second = Event::Seen(HookPoint::ClaimCandidate, lpid(1), f_n);
    if deciding != second || candidates != 2 {
        return Err(format!(
            "W3's first event was {deciding:?} after {candidates} candidate report(s), not its \
             second pass's candidate: the writer did not start again"
        ));
    }
    let f6 = frame_of(&pool, lpid(6)).map_err(said)?;
    let want = Event::Seen(HookPoint::LatchQueued, lpid(6), f6);
    if queued != want {
        return Err(format!(
            "C's first event was {queued:?}, not its queueing on page 6's frame"
        ));
    }
    r_w1.map_err(|e| format!("W1's acquisition: {e}"))?;
    r_w3.map_err(|e| format!("W3's first touch: {e}"))?;
    if found_after_w1 != Ok(None) {
        return Err(format!(
            "once W1 ended the index holds {found_after_w1:?} for page 1"
        ));
    }
    if records.len() != 2 || !records.contains(&lpid(1)) || !records.contains(&lpid(6)) {
        return Err(format!(
            "the list took records for {records:?}, not page 1's and page 6's"
        ));
    }
    let root = r_c.map_err(|e| format!("C's checkpoint: {e}"))?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    let got = [read.markers.get(&1).copied(), read.markers.get(&6).copied()];
    if got != [Some(0x81), Some(0x86)] {
        return Err(format!(
            "image 1 gives pages 1 and 6 the markers {got:?}, not 0x81 and 0x86"
        ));
    }
    no_poison(&pool)
}

/// What `t_step2_claim_overlap`'s controller recorded.
#[derive(Debug)]
struct Overlap {
    /// W's arrival at its claim's write.
    first: Event,
    /// At it: the index, slot 0 and the list.
    at_written: (Slot, SlotState, Record),
    /// W's arrival at its append.
    second: Event,
    /// At it: the list, the index and slot 0: the overlap.
    at_appended: (Record, Slot, SlotState),
    /// W's first touch, and the index once W ended.
    r_w: Result<(), String>,
    found_after: Result<Option<u32>, String>,
}

/// 20b `t_step2_claim_overlap` (ESCALATE E3, ruled 2026-11-29; A-3c-C-B-F2
/// (a′), the gate's OWN3; §5.6 "Reserve": "Until that record is in the list,
/// the claimed copy stays findable as its page's epoch copy ... the claim
/// appends the record before it makes the copy unfindable, so that at every
/// instant the page's epoch-`k` content is in a copy that a lookup finds or
/// in a record"): at K10's hook the record is in the list and the copy still
/// in the index. Mutant CLAIM-UNINDEXED-BEFORE-APPEND.
#[test]
fn t_step2_claim_overlap() {
    t_step2_claim_overlap_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `t_step2_claim_overlap`'s controller: W the claim of page 1's copy,
/// paused at its write and then at its append.
fn t_step2_claim_overlap_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5], &[2], false)?;
    let oracle = fixture_oracle(31, &[1, 2, 3, 4, 5], &[2])?;
    copies(&pool, 1..=5)?;
    let f_n = reserve_frame(&pool, 0)?;
    let pz = Pauser::new();
    pool.set_hook(Some(m4_budget(pz.hook())));
    pz.pause_at(HookPoint::ClaimWritten, lpid(1));
    pz.pause_at(HookPoint::ClaimAppended, lpid(1));
    let run = thread::scope(|s| -> Result<Overlap, String> {
        let _release = ReleaseAllOnDrop(&pz);
        let w = spawn(s, &pz, "W", || {
            first_touch(&pool, mapleaf(2), 0).map_err(said)
        });
        let first = pz.next_event();
        if !arrived(&first, HookPoint::ClaimWritten, lpid(1)) {
            pz.release_all();
            return Ok(Overlap {
                first,
                at_written: (
                    unreached("W was not paused at its write"),
                    unreached("W was not paused at its write"),
                    unreached("W was not paused at its write"),
                ),
                second: Event::Disconnected,
                at_appended: (
                    unreached("W was not paused at its write"),
                    unreached("W was not paused at its write"),
                    unreached("W was not paused at its write"),
                ),
                r_w: joined(w.join())?,
                found_after: Err("W did not go on".into()),
            });
        }
        let at_written = (
            pool.reserve_find(ImageKey::Lpid(1)).map_err(said),
            pool.reserve_slot(0).map_err(said),
            pool.image_record(ImageKey::Lpid(1)).map_err(said),
        );
        pz.release(HookPoint::ClaimWritten, lpid(1));
        let second = pz.next_event();
        if !arrived(&second, HookPoint::ClaimAppended, lpid(1)) {
            pz.release_all();
            let r_w = joined(w.join())?;
            return Ok(Overlap {
                first,
                at_written,
                second,
                at_appended: (
                    unreached("W was not paused at its append"),
                    unreached("W was not paused at its append"),
                    unreached("W was not paused at its append"),
                ),
                r_w,
                found_after: pool.reserve_find(ImageKey::Lpid(1)).map_err(said),
            });
        }
        // The record is in the list and the copy still in the index.
        let at_appended = (
            pool.image_record(ImageKey::Lpid(1)).map_err(said),
            pool.reserve_find(ImageKey::Lpid(1)).map_err(said),
            pool.reserve_slot(0).map_err(said),
        );
        pz.release(HookPoint::ClaimAppended, lpid(1));
        loop {
            match pz.next_event() {
                Event::Done("W") | Event::Disconnected => break,
                Event::Arrived(..) | Event::Seen(..) | Event::Done(_) => {}
            }
        }
        let r_w = joined(w.join())?;
        let found_after = pool.reserve_find(ImageKey::Lpid(1)).map_err(said);
        Ok(Overlap {
            first,
            at_written,
            second,
            at_appended,
            r_w,
            found_after,
        })
    })?;
    let Overlap {
        first,
        at_written,
        second,
        at_appended,
        r_w,
        found_after,
    } = run;
    if !arrived(&first, HookPoint::ClaimWritten, lpid(1)) || arrived_frame(&first) != Some(f_n) {
        return Err(format!(
            "W's first event was {first:?}, not its claim's write in frame N"
        ));
    }
    if at_written.0 != Ok(Some(0))
        || at_written.1
            != Ok(ReserveSlotInfo::Claiming {
                key: ImageKey::Lpid(1),
                content_epoch: 1,
                seq: 0,
            })
        || at_written.2 != Ok(None)
    {
        return Err(format!(
            "at W's write the index, slot 0 and the list are {at_written:?}"
        ));
    }
    if !arrived(&second, HookPoint::ClaimAppended, lpid(1)) || arrived_frame(&second) != Some(f_n) {
        return Err(format!(
            "W's event after its write was {second:?}, not its append in frame N"
        ));
    }
    let claiming = Ok(ReserveSlotInfo::Claiming {
        key: ImageKey::Lpid(1),
        content_epoch: 1,
        seq: 0,
    });
    if at_appended.0.as_ref().ok().is_none_or(|r| r.is_none())
        || at_appended.1 != Ok(Some(0))
        || at_appended.2 != claiming
    {
        return Err(format!(
            "at W's append the list, the index and slot 0 are {at_appended:?}: the record and \
             the findable copy do not overlap"
        ));
    }
    r_w.map_err(|e| format!("W's first touch: {e}"))?;
    if found_after != Ok(None) {
        return Err(format!(
            "once W ended the index holds {found_after:?} for page 1"
        ));
    }
    let root = checkpoint(&pool)?;
    let read = check_image(&file, root, &oracle, 1, &pool, 2)?;
    if read.markers.get(&1) != Some(&0x81) {
        return Err(format!(
            "image 1 gives page 1 the marker {:?}, not 0x81",
            read.markers.get(&1)
        ));
    }
    no_poison(&pool)
}
