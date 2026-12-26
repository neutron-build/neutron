//! The buffer pool and its protocols (S-STORE §5.1–§5.4; card A-3a,
//! Work 8): a fixed array of frames, a page table that never grows, pins
//! that look in the page table first, loads through a page's current
//! reference under I-INTEGRITY, creation under the creator's latch, and the
//! step by which a frame leaves the page table.
//!
//! The step labels below (P1–P10, C1–C4, V1–V2, R1–R2) are card A-3a's; their
//! order is what the invariants of `buf` (module doc) and the race tests
//! rest on. The table mutex is a leaf lock (BUF-TABLE-LEAF): no step takes a
//! latch, calls a [`CurrentRef`], makes I/O, fires a hook or waits while it
//! holds it, except the condition-variable wait, which releases it.
//!
//! Card A-3b-0 adds, without moving a step: the reference bit (Work 3), set
//! where a user pin raises a count and cleared where a frame becomes `Free`
//! or `Reserved`; the four transitions U1–U4 that make a held frame unheld
//! (Work 4), two of them in `frame.rs` and two here, each counted by
//! [`Pool::became_unheld`]; and P3's call of the frame acquisition (Work 5),
//! whose own steps A1–A7 are in `acquire.rs`.
//!
//! Card A-3c adds `pin_with`, which takes what its caller holds (a `Hold`):
//! an eviction the acquisition makes runs under a gated caller's hold or a
//! try that never blocks; a restart for a pending flip ends the load and is
//! then waited out by a caller that holds nothing, or returned to one that
//! holds something (§5.4 "The load"); and a pool built with
//! `with_writeback` takes §4.1's pins at an LPID page's clean-to-dirty
//! transition and ends them at its dirty-to-clean one (Work 6). Every
//! acquisition of the table mutex goes through `lock_table`, whose guard is
//! the table-lock seam of Work 10.
//!
//! Card A-3b (Work 4–7) moves the pool onto the store's sync layer: the pool
//! is `Pool<H, P>` over the backend `P`, every mutex and condition variable
//! is `sync::`'s, and each frame's latch is card A-4c0's task-fair
//! `latch::Latch` with bypass bound `FRAME_LATCH_BOUND` and a waiter queue of
//! the pool's `threads` entries, beside a content cell (S-STORE §5.3). So the
//! interleaving harness runs the pool's own code (§15), and its tests judge
//! the waits' liveness mutants, which on OS threads only hang. No step moved.
//! A table mutex a panic poisoned can no longer be taken "anyway": a `Drop`
//! that meets one returns and leaves what it would have changed (§9.2).
//!
//! Card A-3c-B adds the fail-stop protocol around the steps, moving none:
//! every error a function here returns is raised (`Pool::raise`) before the
//! function releases anything it holds (§9.2 item 1); every acquisition
//! checks the mark before and after (`Pool::poison`, §9.2 item 2); every
//! wait has the mark in its predicate and reports its park under its own
//! mutex (§9.2 item 3); `Pool::fail_stop` and `Pool::broadcast` are the
//! poisoner's release and broadcast (§9.2 item 4); and a `Drop` of the pool's
//! guards marks first when its thread is panicking. A `Drop` that meets a
//! table mutex a panic poisoned raises that and broadcasts (follow-up
//! A-3b-F5), where the paragraph above said it only returns.
//!
//! Card A-3c-C (Work 1) sets the epoch-copy reserve's frames apart in a
//! write-back pool, without moving a step: its last `R_EPOCH` frames are
//! `Reserved` from construction (BUF-RESERVE-APART, the module doc of `buf`),
//! so every path that takes or evicts a frame finds only the `N = F −
//! R_EPOCH` ordinary ones; a pool built with `Pool::new` sets none apart.
//! [`Pool::reserve_frames`] names them.

use core::fmt;
use core::ops::{Deref, DerefMut, Range};
use std::collections::TryReserveError;

use nucleus_env::File;

use super::fault::FaultPoint;
use super::frame::{
    CreatedPage, ExclusiveGuard, FrameContent, FrameId, FrameLatch, FrameReservation, FrameState,
    LatchExclusive, Pin, Removal, VictimGuard, set_dirty,
};
use super::gate::Gate;
use super::imagelist::ImageKey;
use super::key::PageKey;
use super::lpids::LpidState;
use super::slots::SlotAlloc;
use super::sync::{Arc, AtomicU64, Condvar, Mutex, MutexGuard, Primitives, StdPrimitives};
use super::table::{FrameMeta, Seen, Table, bucket_index};
use super::wb::{Hold, MAX_CALLERS, NO_FRAME, NO_KEY, WriteBack};
use crate::latch::LatchInfo;
use crate::meta::{self, Ref};
use crate::page::{self, Kind};
use crate::poison::{self, Context, ENGINE_INVARIANT, Poison};
use crate::store::StoreError;

use super::sizing::{H_MIN, OWN_PINNING_THREADS, PoolSizing, STEP2_RESERVE_FRAMES};

/// The largest frame count a pool takes: `2^31`, so that every frame id and
/// the bucket count (the next power of two) fit a `u32`.
const MAX_FRAMES: u32 = 1 << 31;

/// The lowest slot that can be a page's home: slots 0–2 are page 0 and the
/// two meta slots (S-STORE §1, §2, §4.4).
const FIRST_PAGE_SLOT: u64 = 3;

/// A pool's size (card A-3a; card A-3b-0, Work 2): `frames` frames
/// (S-STORE §5.1's `F`) of `page_size` bytes for `callers` calling threads.
/// Phase A opens take `F` and `n_c` directly (R-1-memory §4.1, §11); R-1
/// derives them from a budget in Phase B.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolConfig {
    /// `F`, the frame count (§5.1): `1 ≤ frames ≤ 2^31`, and at least the
    /// minimum of §5.4 for `callers` ([`PoolSizing::compute`]).
    pub frames: u32,
    /// The page size: one of `meta::PAGE_SIZES` (§2.1).
    pub page_size: u32,
    /// `n_c`: the threads (or under N10 the tasks that can hold a pin while
    /// they wait) that call into the pool at once (R-1-memory §1, §11). The
    /// minimum counts every pin each can hold (S-STORE §5.4), so a pool that
    /// would be below it is refused; 0 is refused. Card A-3b: it also sizes
    /// each frame latch's waiter queue (one byte per thread), which
    /// `Pool::bytes_for` computes from it and `Pool::footprint` measures.
    /// Card A-3c (per verdict A-3b 569a6fb2, follow-up A-3b-F6): it is
    /// bounded by that queue's capacity, `LatchCore::new_at`'s domain, so
    /// `callers + OWN_PINNING_THREADS` is at most 65,535; above it
    /// [`Pool::new`] answers `Invalid` (test `callers_bounded_by_latch_capacity`).
    pub callers: u32,
}

/// The source of a page's current reference (S-STORE §4.1, §5.4): the
/// current page map, card A-3c's; card A-3a's tests pass a test double.
pub trait CurrentRef<H: File, P: Primitives = StdPrimitives> {
    /// The key's current reference `(slot, epoch, crc)`: an LPID's current
    /// map entry, or the MapLeaf's ref in its parent; slot 0 when the LPID
    /// is unmapped or the MapLeaf was never made (§4.1).
    ///
    /// A load calls it holding only its count on its `Loading` frame: no
    /// latch, no mutex. It may pin, latch and load map pages through `pool`
    /// (an LPID's MapLeaf, card A-3c), and must not pin `key` itself, which
    /// would wait on its own load. An error ends the load before it is
    /// returned: the frame leaves the page table and nothing is served
    /// (S-STORE §5.4 "The load": a load ends "before its thread restarts or
    /// waits for the flip").
    ///
    /// # Errors
    /// Whatever the map's reads give; the load returns it unchanged.
    fn current_ref(&self, pool: &Pool<H, P>, key: PageKey) -> Result<Ref, StoreError>;

    /// [`CurrentRef::current_ref`] for a load whose thread holds what
    /// `hold` says (card A-3c, Work 3.2 and 3.3): a map that pins map pages
    /// through `pool` acquires their frames under the same hold, marked *in
    /// a load* (`Hold::in_load`), so that a restart for a pending flip is
    /// returned to this load instead of being waited out under it. A map
    /// that pins nothing answers as `current_ref` does: this default.
    ///
    /// # Errors
    /// Whatever the map's reads give; a `StoreError::Restart` ends the load
    /// before it is returned (Work 8.4).
    fn current_ref_with(
        &self,
        pool: &Pool<H, P>,
        key: PageKey,
        _hold: &Hold<'_, '_, H, P>,
    ) -> Result<Ref, StoreError> {
        self.current_ref(pool, key)
    }
}

/// What [`Pool::pin`] found (S-STORE §5.4 "What a pin finds"). `P` is the
/// pool's sync-layer backend (card A-3b, Work 5).
#[must_use]
pub enum PinOutcome<'p, H: File, P: Primitives = StdPrimitives> {
    /// The page, pinned in its frame (§5.3).
    Pinned(Pin<'p, H, P>),
    /// No frame held the key and its reference has slot 0: an LPID that is
    /// not mapped, or a MapLeaf never made. The pin holds no frame, and
    /// nothing is left in the page table. Not an error: the caller decides,
    /// as §5.4 and §6.8 say (XX001 for a referenced LPID; a re-read of the
    /// entry on the root-name path).
    Unmapped,
}

/// What [`Pool::create`] did (S-STORE §5.4 "The load", last paragraph).
#[must_use]
pub enum CreateOutcome<'p, H: File, P: Primitives = StdPrimitives> {
    /// The page was made: in the reservation's frame, or in the frame that
    /// held the key freed (§4.2), and its exclusive latch is held.
    Created(CreatedPage<'p, H, P>),
    /// A frame holds the key live: a pin on it, and the unused reservation.
    /// For a MapLeaf another restart made it first (§5.6 "Restart"); for an
    /// LPID it is damage, the caller's XX001 (§5.4).
    Exists(Pin<'p, H, P>, FrameReservation<'p, H, P>),
    /// The key is being loaded: the caller waits with [`Pool::wait_settled`]
    /// and calls `create` again with the reservation (§5.4: "the creation
    /// waits for that load to end and looks again").
    Loading(FrameReservation<'p, H, P>),
}

/// The pool's frames by state, and its counters (S-STORE §5.1, §5.4; card
/// A-3a; each answer may be stale once returned).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolStats {
    /// `F` (§5.1).
    pub frames: u32,
    /// Frames on the free list (§5.1).
    pub free: u32,
    /// Frames owned by a reservation (§5.4, §6.4).
    pub reserved: u32,
    /// Frames being loaded (§5.4 "The load").
    pub loading: u32,
    /// Frames holding their page (§5.4).
    pub resident: u32,
    /// Frames of failed or unmapped loads that waiters still count (§5.4).
    pub orphan: u32,
    /// Slot reads issued by loads (§3.3).
    pub reads: u64,
    /// The page table's bucket count, fixed at `F.next_power_of_two()` (§5.7).
    pub buckets: u32,
    /// Clean victims the frame acquisition has taken (§5.2; card A-3b-0).
    pub evictions: u64,
    /// The clock's position, `hand mod F` (§5.2; card A-3b-0).
    pub clock_hand: u32,
    /// Frame acquisitions waiting for an unpin right now (§5.4; card A-3b-0).
    pub unpin_waiters: u32,
}

/// One frame's bookkeeping (S-STORE §5.1; card A-3a and A-3b-0; may be stale
/// once returned).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameInfo {
    /// The frame's state (§5.1, §5.4).
    pub state: FrameState,
    /// Its key while `Loading`, `Resident` or `Orphan` (§5.1).
    pub key: Option<PageKey>,
    /// Its pin count (§5.3).
    pub pins: u64,
    /// Whether its page was freed (§4.2).
    pub freed: bool,
    /// The clock's reference bit (§5.2; card A-3b-0, Work 3).
    pub referenced: bool,
}

/// The pool's memory as R-1 accounts it (R-1-memory §4.1 `o_frame`, §5.1,
/// §8; card A-3a reports the frame-header and page-table terms, and card
/// A-3b-0's [`PoolSizing::o_frame`] bounds both per frame, with the
/// image-record list's record that A-3c adds).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolFootprint {
    /// The page buffers: `F × page_size` (R-1-memory §5.1).
    pub page_bytes: u64,
    /// The frames' headers: `F × (size_of::<FrameLatch>() +
    /// size_of::<FrameMeta>())`, each latch holding its frame's content
    /// cell (dirty flag, freed flag, content epoch and the buffer's handle;
    /// R-1-memory §4.1), and the waiter queues of the frame latches, one
    /// byte for each of the pool's `threads` per frame (card A-3b, Work 6:
    /// `o_frame = c + n`).
    pub frame_bytes: u64,
    /// The page table: `F.next_power_of_two()` bucket heads and the free
    /// stack's `F` frame ids (S-STORE §5.7).
    pub table_bytes: u64,
}

/// A named point in the pool's protocols where a test hook fires (card
/// A-3a, Work 8; card A-3b-0, Work 6). Always defined; the hook storage and
/// [`Pool::set_hook`] exist only under the crate's `test-hooks` feature, and
/// without it firing compiles to nothing. A hook fires holding no pool mutex;
/// the latches each point holds are in card A-3a's hook table, in card
/// A-3b-0's (Work 6) for `Evicted`, `SweepEnded`, `UnpinWait`, `SweepStep`
/// and `PassEnded`, and in card A-3a-F2's for `FreedClaimed`. Card A-3c-B
/// (Work 11) names two exceptions, each one S-STORE §15 asks for: its
/// [`HookPoint::TableLocked`] and its park reports fire under the mutex they
/// name, report-only but for `TableLocked`'s one pause, and in a write-back
/// pool only. No hook fires while its thread is panicking. S-STORE §15's
/// `t_pin_load_race` names four of them: *missed* is
/// [`HookPoint::MissReserved`], *published*
/// [`HookPoint::LoadPublished`], *resolved* [`HookPoint::LoadResolved`] and
/// *waiting* [`HookPoint::LoadWaiting`].
///
/// A hook with no page fires with key `PageKey::Lpid(0)` (LPID 0 is null,
/// S-STORE §1, so no page has it) and frame `FrameId(u32::MAX)` (no frame has
/// it: `frames ≤ 2^31`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HookPoint {
    /// P3 (§5.4 "The load"): a miss holds its reservation (a frame not in the table), before
    /// it looks again and publishes it.
    MissReserved,
    /// P4 (§5.4): the frame is in the table as `Loading`; the loader holds its
    /// count.
    LoadPublished,
    /// P7 (§5.4): the reference read has a non-zero slot; the loader holds its
    /// count.
    LoadResolved,
    /// P8 (§3.3): a whole page was read, before `verify`; the loader holds its count
    /// and the frame's exclusive latch.
    LoadRead,
    /// Where a pin (P2 (b), holding its count on the `Loading` frame) or a
    /// creation ([`Pool::wait_settled`], holding its reservation) is about to
    /// wait for a load (§5.4). No latch the pool holds; a creation may hold
    /// its tree's latches (§5.4).
    LoadWaiting,
    /// P2 (b) (§5.4): a pin's wait for a load ended, before it decides; it holds its
    /// count. No latch.
    WaitWoken,
    /// After any [`Pin`] is made (§5.3); from `create` or `VictimGuard::pin_frame`,
    /// the frame's exclusive latch is held.
    Pinned,
    /// After a [`Pin`]'s count is lowered (§5.3).
    Unpinned,
    /// C3 (§6.8): the reservation's frame is latched exclusively and initialised,
    /// not yet in the table; no pin.
    CreateReady,
    /// C4, the freed branch (§4.2): the key's freed frame is claimed and not
    /// yet latched; the creator holds its pin on it, and its reservation's
    /// frame is back on the free list. No mutex.
    FreedClaimed,
    /// R1 (§5.2): the victim's exclusive latch is held; no pin.
    RemoveLatched,
    /// The frame acquisition's step A2 (§5.2; card A-3b-0, Work 5), after a
    /// clean victim left the page table: with the victim's old key and its
    /// frame. The firing thread holds that frame's reservation; no latch, no
    /// mutex.
    Evicted,
    /// Step A3, once per sweep that took no victim: with the key the
    /// acquisition is for (`pin`'s miss) or none. The firing thread holds
    /// nothing: no reservation, no pin, no latch, no mutex.
    SweepEnded,
    /// Step A7, after the acquisition registered as a waiter for an unpin and
    /// before its first wait: with the key it is for or none. The firing
    /// thread holds nothing, and is counted in [`PoolStats::unpin_waiters`].
    /// It is card A-3c's `AcquireWaiting`, the pool's wait hook of R-1-SPEC
    /// item 4 and S-STORE §5.4's `t_pool_floor_scattered` (Work 0's mapping,
    /// I-B6): one point, one name.
    UnpinWait,
    /// Step A2, at the start of each sweep step, before the table mutex is
    /// taken (so before the test that ends the sweep): with the key the
    /// acquisition is for (`pin`'s miss) or none, and no frame (card A-3b-0,
    /// Work 6; gate ruling A-3b-0 R1). The firing thread holds nothing: no
    /// reservation, no pin, no latch, no mutex.
    SweepStep,
    /// Step A6′, the own pass: after its last frame, when the pass took no
    /// victim and found nothing busy, and before the final hold of the table
    /// mutex that decides: with the key the acquisition is for (`pin`'s miss)
    /// or none, and no frame (card A-3b-0-F4, Work 1). The firing thread
    /// holds nothing: no reservation, no pin, no latch, no mutex.
    PassEnded,
    /// Card A-3c, Work 2: `gate_shared`, before it blocks; no part of the
    /// gate. The frame is 0 when the gate is held exclusively and 1 when an
    /// exclusive request only waits.
    GateSharedBlocking,
    /// Card A-3c, Work 2: `gate_exclusive`, after registering and before it
    /// blocks; its registration, no gate.
    GateExclusiveWaiting,
    /// Card A-3c, Work 10: just before the free-set lock is taken.
    FreesetLocking,
    /// Card A-3c, Work 10: just after the free-set lock is released.
    FreesetUnlocked,
    /// Card A-3c, Work 10 (the table-lock seam): just before the page-table
    /// mutex is taken, at every site in `buf` that holds something.
    TableLocking,
    /// Card A-3c, Work 10: just after the page-table mutex is released.
    TableUnlocked,
    /// Card A-3c, Work 10: before every frame-latch request, blocking or
    /// try; the key and frame are the latched frame's.
    LatchTaking,
    /// Card A-3c, Work 6.2: after §4.1's pin is taken on a MapLeaf for a
    /// page about to go dirty; the key and frame are the MapLeaf's, and the
    /// firing thread holds the page's exclusive latch.
    DirtyPinned,
    /// Card A-3c, Work 6.3: after §4.1's pin ends; the key and frame are the
    /// MapLeaf's, and the firing thread holds the page's exclusive latch or
    /// its victim guard.
    DirtyUnpinned,
    /// Card A-3c, Work 7 (E4): before a dirty eviction's `write_at`; the
    /// victim's exclusive latch and the gate, no map latch.
    EvictWrite,
    /// Card A-7b-E (E5, E6): after the victim's entry or ref names its new
    /// home and before the old home is superseded, where the checkpointer may
    /// run the rest of its checkpoint; held as at [`Self::EvictEntrySet`].
    EvictOldHome,
    /// Card A-3c, Work 7 (E5 step 4, E6): after the victim's entry or ref
    /// names its new home and before its frame leaves the table. E5: the
    /// victim's exclusive latch and the gate, no map latch; E6: a pin on the
    /// frame and the gate, no latch.
    EvictEntrySet,
    /// Card A-3c, Work 8.4: after a load's cleanup, before the thread waits
    /// for a pending flip; the key is the page being pinned, and the firing
    /// thread holds nothing.
    Restarting,
    /// Card A-3c, Work 3.7: before each MapInner's mutex is taken by the
    /// map's growth; the key is the MapLeaf grown to, no frame, no map latch.
    GrowLocking,
    /// Card A-3c (implementer's review, beside Work 3.8): `latch_leaf_parent`
    /// found the MapInner's latch held by another thread and is about to
    /// wait for it, its request counted; the key is the MapLeaf, no frame,
    /// and the firing thread holds no map latch and no mutex. The seam that
    /// places a race on the map latch's wait (test `map_latch_wait`).
    MapLatchWaiting,
    /// Card A-3c-B, Work 11: a blocking frame-latch request was queued,
    /// before its first wait. The key and frame are the page's; the firing
    /// thread holds that page's pin, no latch and no mutex.
    LatchQueued,
    /// Card A-3c-B, Work 11: E5's and E6's, after E4's `write_at` succeeded
    /// and before the fault seam and E5's entry set or E6's `mark_written`.
    /// The firing thread holds the victim's exclusive latch and the gate (the
    /// caller's hold or E1's try); no map latch; no mutex.
    EvictWritten,
    /// Card A-3c-B, Work 11: at the start of `Pool::broadcast()`. Key
    /// `PageKey::Lpid(0)`, frame `FrameId(u32::MAX)`; the firing thread
    /// holds whatever the broadcasting thread holds, no mutex.
    PoisonBroadcast,
    /// Card A-3c-B, Work 11: `lock_table`, just after the page table's mutex
    /// is taken (S-STORE §15's mutex variant: "a hook pauses A-3c's own code
    /// inside the page table's lock"). No key, no frame; the firing thread
    /// holds the table's mutex.
    TableLocked,
    /// Card A-3c-B, Work 11: the load wait's park report (P2 (b)), and
    /// `wait_settled`'s, under the page table's mutex immediately before
    /// each of its condition-variable waits (S-STORE §15: "the sync layer's
    /// wait reports it"). The load wait's key and frame; `wait_settled`'s
    /// key and no frame. Report only.
    LoadParked,
    /// Card A-3c-B, Work 11: A7's park report, under the page table's mutex
    /// immediately before each of its condition-variable waits: the key the
    /// acquisition is for or none, and no frame. Report only.
    UnpinParked,
    /// Card A-3c-B, Work 11: the gate's park report, under the gate's mutex
    /// immediately before each of its condition-variable waits (both of G4's
    /// waits, `wait_for_flip`'s included): no key, and frame 0 for a shared
    /// wait or 1 for an exclusive one. Report only.
    GateParked,
    /// Card A-3c-B, Work 11: the map latch's park report, under its cell's
    /// mutex immediately before each of its condition-variable waits: the
    /// MapLeaf its caller acts for, and no frame. Report only.
    MapLatchParked,
    /// Card A-3c-C-B, Work 3.1 (DR2): the draw chose a `Free` reserve frame
    /// and is about to try its latch. Key `PageKey::Lpid(0)`, the frame. The
    /// firing thread holds its caller's holds (in `write_guard`, the page's
    /// latch); nothing of the reserve.
    DrawCandidate,
    /// Card A-3c-C-B, Work 3.2 (K3): the claim chose the oldest copy it can
    /// claim and is about to try its latch. The key is the copy's page's
    /// (`Lpid(x)` or `MapLeaf(i)`), the frame the reserve's. The firing
    /// thread holds its caller's holds; nothing of the reserve.
    ClaimCandidate,
    /// Card A-3c-C-B, Work 2, 3 and 6: after any reserve frame's latch is
    /// granted, by a draw, a claim, an install's frame, a release or the data
    /// phase. Key `PageKey::Lpid(0)`, the frame. The firing thread holds that
    /// latch.
    ReserveLatched,
    /// Card A-3c-C-B, Work 2, 3 and 6: after any reserve frame's latch is
    /// released. Key `PageKey::Lpid(0)`, the frame. The firing thread holds
    /// nothing of it.
    ReserveUnlatched,
    /// Card A-3c-C-B, Work 3.2 (K5): the claim was granted the candidate
    /// frame's latch, before its re-check. The key is the copy's page's, the
    /// frame the reserve's. The firing thread holds the candidate's latch.
    ClaimLatched,
    /// Card A-3c-C-B, Work 3.2 (K8): before the claim's `write_at` of the
    /// copy it claimed. The key is the copy's page's, the frame the reserve's.
    ClaimWrite,
    /// Card A-3c-C-B, Work 3.2 (K9): after the claim's `write_at`, before the
    /// append. The key is the copy's page's, the frame the reserve's. The
    /// firing thread holds the claimed frame's latch and its caller's holds.
    ClaimWritten,
    /// Card A-3c-C-B, Work 3.2 (K10): after the claim's append. The key is the
    /// copy's page's, the frame the reserve's. The firing thread holds the
    /// claimed frame's latch and its caller's holds.
    ClaimRecorded,
    /// Card A-3c-C-B, Work 5a: after a previous-epoch victim's `write_at`,
    /// `EvictWritten` and the fault seam, before its append (S-STORE §5.2).
    /// The firing thread holds the victim's exclusive latch and the gate.
    VictimWritten,
    /// Card A-3c-C-B, Work 3.2, 5a and 6: after every successful `append` to
    /// the image-record list, outside the list's mutex (S-STORE §13 step 2).
    /// The key is the written page's (`Lpid(x)` or `MapLeaf(i)`), the frame
    /// the one written. The firing thread holds the appender's holds.
    ImageAppended,
    /// Card A-3c-C-B, Work 6 (D1): the data phase chose a frame, before
    /// `pin_frame`. The key is the frame's page's, the frame. The firing
    /// thread holds nothing.
    Step2Picked,
    /// Card A-3c-C-B, Work 6 (D1): before the data phase's `write_at` of a
    /// dirty frame. The firing thread holds the frame's pin and latch.
    Step2Write,
    /// Card A-3c-C-B, Work 6 (D1): before `set_entry_locked` adopts a written
    /// frame's new slot as the page's home. The firing thread holds the
    /// frame's pin and latch.
    Adopting,
    /// Card A-3c-C-B, Work 6 (D2): before the data phase's `write_at` of an
    /// epoch copy. The key is the copy's page's, the frame the reserve's. The
    /// firing thread holds the copy's latch.
    Step2CopyWrite,
    /// Card A-3c-C-C, Work 6 (M0): the map phase began, after
    /// `begin_map_phase` copied the register and before its first drain
    /// wait. Key `PageKey::Lpid(0)`, frame `FrameId(u32::MAX)`. The firing
    /// thread, the checkpointer, holds nothing.
    MapPhaseStarted,
    /// Card A-3c-C-C, Work 6 (M0): before each drain wait, with the frame
    /// whose epoch-`k` write was in flight, which the map phase is about to
    /// latch. Key `PageKey::Lpid(0)`. The firing thread holds nothing.
    MapDrainWait,
    /// Card A-3c-C-C, Work 6 (M4 (ii)): the map phase is about to look for
    /// MapLeaf `i`'s frame, before `pin_resident`; with the MapLeaf's key
    /// and no frame. The firing thread holds nothing.
    MapSourceFrame,
    /// Card A-3c-C-C, Work 6 (M4 (iv)/(v)): the map phase chose a slot for
    /// MapLeaf `i`'s content, under its MapInner's latch, and is about to
    /// read it; with the MapLeaf's key and no frame. The firing thread holds
    /// nothing.
    MapSourceSlot,
    /// Card A-3c-C-C, Work 6 (M4 (iv)/(v), and a null base's re-check): in
    /// the re-check under MapLeaf `i`'s MapInner's latch, between its look
    /// at the reserve and its look at the list (S-STORE 7.26 §13 step 2's
    /// order: the reserve, then the list); with the MapLeaf's key and no
    /// frame. The firing thread holds that MapInner's latch, which no claim
    /// takes, and no mutex.
    MapRecheckLooked,
    /// Card A-3c-C-C, Work 5 (E6): a MapLeaf eviction wrote its victim and
    /// set its frame clean, and is about to latch the MapInner to set the
    /// ref (§4.1's two-step window); with the MapLeaf's key and the victim's
    /// frame. The firing thread holds that frame's pin and the gate, no
    /// latch and no mutex.
    MapLeafRefSetting,
    /// Card A-3c-C-C, Work 6 (M4 (i)): the map phase detached a MapLeaf's
    /// epoch copy and released its latch; before it returns the frame. With
    /// the MapLeaf's key and the reserve frame's. The firing thread holds
    /// nothing of the reserve.
    MapDetached,
    /// Card A-3c-C-C, Work 6 (M4 (i)): the map phase returned the detached
    /// copy's frame to the reserve, before it latches its next source; with
    /// the MapLeaf's key and the reserve frame's. The firing thread holds
    /// nothing of the reserve.
    MapReturned,
    /// Card A-3c-C-C, Work 6 (M3.3 and M5): the map phase wrote a map page
    /// for image `k` and set its image ref; with the MapLeaf's key, or
    /// `PageKey::Lpid(0)` for a MapInner, and no frame. The firing thread
    /// holds nothing.
    MapBuilt,
    /// Card A-3c-C-D, Limit 1 (the hook of ESCALATE E3, ruled 2026-11-29;
    /// K10's success-path window): after the claim's append returns and
    /// before the reserve's mutex is taken, so there the record is in the
    /// list and the copy is still in the index. The key is the copy's page's,
    /// the frame the reserve's. The firing thread holds the claimed frame's
    /// latch and its caller's holds.
    ClaimAppended,
    /// Card A-3c-C-G (follow-up A-3c-C-E-F1; sweep order SS17): M4's choice,
    /// under MapLeaf `i`'s MapInner's latch, found no base (no record, no
    /// current home of epoch at most `k` newer than its image ref, no image
    /// ref), and the null base's re-check is about to look at the reserve.
    /// With the MapLeaf's key and no frame. The firing thread holds that
    /// MapInner's latch, which no claim takes, and no mutex: the one point
    /// between the choice's look at the list and the re-check's look at the
    /// reserve, where a claim of the MapLeaf's copy can append its record
    /// and leave the index.
    MapNullBase,
    /// Card A-3c-C-G (follow-up A-3c-C-E-F1; sweep order SE01): E6's
    /// `set_mapleaf_ref` found MapLeaf `i`'s MapInner and is about to take
    /// its latch, under which it sets the ref and reads whether the list
    /// still names the superseded home (§4.1's second step). With the
    /// MapLeaf's key and the victim's frame. The firing thread holds that
    /// frame's pin and the gate, no latch and no mutex. It fires after
    /// `MapLeafRefSetting` and after anything E6 reads before its call.
    MapLeafRefLatching,
    /// Card A-3c-C-G (follow-up A-3c-C-E-F1; sweep order SG02):
    /// `set_image_ref` read the root tuple and found the MapInner it sets to
    /// be the root, and is about to take the root's latch, under which it
    /// reads the root again. Key `PageKey::Lpid(0)`; the frame is
    /// `FrameId(level)`, the level being set, which is the root's level as
    /// read (no frame is involved; `GateSharedBlocking` and `GateParked`
    /// carry a flag in the frame the same way). The firing thread holds
    /// nothing: no map latch, no mutex. The one point between that read and
    /// the latch, where a growth can move the root.
    MapRootLatching,
    /// Card A-3c-C-G (follow-up A-3c-C-E-F1; the A-3c-C-E gate's SS07b), its
    /// fire moved under the latch by card A-4a-G (follow-up A-3c-C-G-F1,
    /// SS07b′): M4 (ii) read MapLeaf `i` from its frame at content epoch at
    /// most `k` and made the take under the frame's latch, which it still
    /// holds and is about to release. With the MapLeaf's key and the frame.
    /// The firing thread holds the frame's exclusive latch and its pin, and
    /// no mutex: the one point at which the take is made and the latch is
    /// still held.
    MapFrameUnlatched,
    /// Card A-4c: the frame latch's park report, under the latch's internal
    /// mutex immediately before each of its condition-variable waits (S-STORE
    /// §15 I-FAIL-STOP), with the page's key, or none, and the frame. The
    /// hook takes nothing of the pool.
    LatchParked,
    /// Card A-4c, for the probe only ([`Pool::set_probe`]), as the next six:
    /// a blocking frame-latch request is about to be made (§5.3).
    LatchBlocking,
    /// A frame latch was granted, to a blocking request or a try; it is held.
    LatchGranted,
    /// A frame latch was released.
    LatchReleased,
    /// A load ended: its frame is `Resident`, or left the table.
    LoadEnded,
    /// A MapInner's latch is about to be requested, for the MapLeaf named.
    MapLatching,
    /// A MapInner's latch was granted, for the MapLeaf named.
    MapLatched,
    /// A MapInner's latch was released, for the MapLeaf named.
    MapUnlatched,
    /// Card SCALE-3A, for the probe only, as the next two, each under the
    /// gate's mutex: the gate was granted (S-STORE §5.6), shared with frame 0,
    /// exclusively with frame 1; no key.
    GateGranted,
    /// A hold of the gate is being given back; the frame as in `GateGranted`.
    GateReleased,
    /// The gate's waiters are about to be woken; no key, no frame.
    GateWaking,
    /// Card A-4c-B-F2, for the probe only, as the next one: a
    /// [`FrameReservation`] was made (S-STORE §5.4, §6.4), of the frame named;
    /// no key. The acting thread holds no mutex.
    FrameReserved,
    /// A reservation ends: a page took its frame, or it was dropped and gives
    /// the frame back just after this.
    FrameUnreserved,
}

/// A test hook (card A-3a; S-STORE §15's hook-placed interleavings): called
/// with the point, the key and the frame.
pub type Hook = Arc<dyn Fn(HookPoint, PageKey, FrameId) + Send + Sync>;

/// The buffer pool (S-STORE §5.1): `F` frames, the page table and the free
/// list, all allocated by [`Pool::new`] and never grown (BUF-FIXED), over the
/// page file `H` (every page read goes through `nucleus-env`, §2), on the
/// sync layer's backend `P`: the platform's primitives by default, and a
/// model checker's in a harness test, which then builds the pool with
/// [`Pool::new_with`] (card A-3b, Work 5; S-STORE §15).
pub struct Pool<H: File, P: Primitives = StdPrimitives> {
    /// The page file.
    file: Arc<H>,
    /// The page size.
    page_size: u32,
    /// The page size as a buffer length.
    page_len: usize,
    /// The reserved slots of the replica region (§2.4), never a page home.
    reserved: Range<u64>,
    /// `buckets − 1`, outside the mutex: the bucket count never changes.
    bucket_mask: u32,
    /// One task-fair latch per frame, each guarding its frame's content
    /// cell (card A-3b, Work 4).
    latches: Box<[FrameLatch<P>]>,
    /// The page table, the frames' bookkeeping and the free list.
    table: Mutex<P, Table>,
    /// The lengths of the table's three allocations as they were made, for
    /// the footprint: read without the table mutex, which a panic may have
    /// poisoned (card A-3b, Work 5).
    table_lens: TableLens,
    /// Signalled whenever a load ends (P10, cleanup).
    settled: Condvar<P>,
    /// Signalled whenever a held frame becomes unheld (U1–U4, card A-3b-0,
    /// Work 4) while an acquisition waits for it.
    unheld: Condvar<P>,
    /// The numbers the pool was opened with (R-1-memory §8 "The report").
    sizing: PoolSizing,
    /// The epoch gate (card A-3c, Work 2), in every pool: at epoch 1 in one
    /// built with `Pool::new`, at the configured epoch in a write-back pool.
    gate: Gate<P>,
    /// The write-back state (card A-3c, Work 9): `None` in a pool built
    /// with `Pool::new`, which never writes, takes no §4.1 pin and answers
    /// `Invalid` to every write-back call.
    wb: Option<WriteBack<P>>,
    /// `R_EPOCH`: how many of the pool's last frames are the epoch-copy
    /// reserve's, set apart at construction (card A-3c-C, Work 1;
    /// BUF-RESERVE-APART). 0 in a pool built with `Pool::new`.
    reserve: u32,
    /// The test hook (card A-3a, `test-hooks`).
    #[cfg(feature = "test-hooks")]
    hook: Mutex<P, Option<Hook>>,
    /// The probe (card A-4c, `test-hooks`): [`Pool::set_probe`]. It is std's
    /// cell and not the sync layer's (F2) for the reason `poison`'s panic
    /// probe is: nothing waits on it or orders anything by it, and a facade
    /// lock would add a scheduling point to every latch of every harness
    /// test, for a value no schedule depends on.
    #[cfg(feature = "test-hooks")]
    probe: std::sync::OnceLock<Hook>,
    /// The poison mark (card A-3c-B, Work 3.1): one per pool, shared with
    /// the gate, the slot allocator, the LPID state and the current map.
    pub(crate) poison: Arc<Poison<P>>,
    /// How many broadcasts were made (`Pool::broadcast_count`, Work 3.6).
    broadcasts: AtomicU64<P>,
    /// 1 once a broadcast that began after the mark was made has ended (card
    /// A-4c-F1; [`Pool::wake_after`]).
    told: AtomicU64<P>,
    /// The wait queues outside the pool that the broadcast reaches too (cards
    /// A-7c-B and T-0; [`Pool::join_broadcast`]), by [`Joiner`]. Each is set
    /// once, as the store is put together and before anyone waits there, so
    /// nothing waits for it or is ordered by it.
    joined: [std::sync::OnceLock<Arc<dyn Waiters>>; Joiner::COUNT],
    /// The one-shot fault (card A-3c-B, Work 10, `test-hooks`).
    #[cfg(feature = "test-hooks")]
    pub(crate) fault: Mutex<P, Option<super::fault::Fault>>,
    /// The height bound a test build lowered (card A-4a-B, Work 2;
    /// `test-hooks`): 0 for none, else the value
    /// [`Pool::lower_height_bound_for_tests`] set, which
    /// [`Pool::height_bound`] answers in place of `sizing.height`.
    #[cfg(feature = "test-hooks")]
    height_override: AtomicU64<P>,
}

/// The wait queues of a part of the store outside the pool, whose waits have the
/// pool's mark in their predicates (card A-7c-B): each waiter tests
/// [`Pool::poison`]'s mark under its queue's mutex, in the same hold that lets it
/// sleep.
pub trait Waiters: Send + Sync {
    /// Wake every waiter of the joiner's: for each of its queues, one at a time,
    /// [`Condvar::notify_all_under`](crate::sync::Condvar::notify_all_under) with
    /// the queue's own mutex. That one reaches the sleepers under a mutex that a
    /// panic poisoned too.
    ///
    /// It reads nothing that a mutex guards, so it walks a fixed set of queues. It
    /// takes no other lock, calls nothing of the pool's, does not wait and does not
    /// panic: a thread that is panicking already may be the one that runs it.
    fn wake(&self);
}

/// Who joins the pool's broadcast (card T-0): the two parts of the store that
/// have wait queues of their own (S-STORE §9.2 item 3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Joiner {
    /// The WAL writer, which [`StoreWal::new`](crate::wal::store::StoreWal::new)
    /// has join.
    Wal,
    /// The transaction layer (C-T0 §6.3 "A poisoned store").
    Txn,
}

impl Joiner {
    /// How many there are.
    const COUNT: usize = 2;

    /// The joiner's place in [`Pool::joined`].
    fn place(self) -> usize {
        match self {
            Joiner::Wal => 0,
            Joiner::Txn => 1,
        }
    }
}

/// The first half of the panic protocol (card A-3c-B, Work 7; S-STORE §9.2:
/// "the panicking thread makes the mark before it releases any latch, pin or
/// the gate it holds"): a guard's first field, whose `Drop` makes the mark
/// with [`ENGINE_INVARIANT`] when its thread is panicking, before the fields
/// declared after it release what they hold. On a thread that is not
/// panicking it does nothing.
pub(crate) struct MarkOnDrop<'a, H: File, P: Primitives> {
    /// The pool whose mark is made.
    pub(crate) pool: &'a Pool<H, P>,
}

impl<H: File, P: Primitives> Drop for MarkOnDrop<'_, H, P> {
    /// Mark first, if panicking.
    fn drop(&mut self) {
        if poison::thread_panicking() {
            self.pool.poison.mark(ENGINE_INVARIANT);
        }
    }
}

/// The second half of the panic protocol (card A-3c-B, Work 7; S-STORE §9.2
/// item 4: a panicking thread "broadcasts after each latch, pin or the gate
/// it releases"): a guard's last field, whose `Drop` broadcasts once every
/// field declared before it has released what it held. On a thread that is
/// not panicking it does nothing.
pub(crate) struct BroadcastOnDrop<'a, H: File, P: Primitives> {
    /// The pool whose queues are woken.
    pub(crate) pool: &'a Pool<H, P>,
}

impl<H: File, P: Primitives> Drop for BroadcastOnDrop<'_, H, P> {
    /// Broadcast last, if panicking.
    fn drop(&mut self) {
        if poison::thread_panicking() {
            self.pool.broadcast();
        }
    }
}

/// A hook a guard fires when it drops (card A-3c, Work 10): the half of a
/// seam that comes after a release. Declared after the mutex guard it
/// belongs to, since a struct's fields drop in order: the mutex is released
/// first, then the hook fires, holding no mutex.
pub(crate) struct FireOnDrop<'a, H: File, P: Primitives, const FREESET: bool> {
    /// The pool whose hook fires.
    pub(crate) pool: &'a Pool<H, P>,
}

impl<H: File, P: Primitives, const FREESET: bool> Drop for FireOnDrop<'_, H, P, FREESET> {
    /// Fire the unlock hook with no page: `FreesetUnlocked` or `TableUnlocked`.
    fn drop(&mut self) {
        self.pool.fire_wb(
            if FREESET {
                HookPoint::FreesetUnlocked
            } else {
                HookPoint::TableUnlocked
            },
            NO_KEY,
            NO_FRAME,
        );
    }
}

/// The half of the latch seams that comes after a release (card A-4c): the
/// field declared after a frame latch's guard, so that
/// [`HookPoint::LatchReleased`] reaches the probe once the latch is free.
pub(crate) struct ProbeOnDrop<'a, H: File, P: Primitives> {
    /// The pool whose probe is told.
    pub(crate) pool: &'a Pool<H, P>,
    /// The page's key, or none, and the frame.
    pub(crate) at: (PageKey, FrameId),
}

impl<H: File, P: Primitives> Drop for ProbeOnDrop<'_, H, P> {
    /// Report the release.
    fn drop(&mut self) {
        self.pool
            .probe(HookPoint::LatchReleased, self.at.0, self.at.1);
    }
}

/// The page table's mutex, held (card A-3c, Work 10's table-lock seam): the
/// one guard every acquisition of the table mutex in `buf` goes through.
/// `TableLocking` fired just before the mutex was taken, `TableLocked` fires
/// just after it was taken, under it (card A-3c-B), and `TableUnlocked`
/// fires just after it is released, holding no mutex; all three in a
/// write-back pool only (see [`Pool::fire_wb`]). A condition-variable wait on
/// the table mutex fires nothing: [`TableGuard::into_parts`] takes the guard
/// out without unlocking or firing, and the caller re-wraps what the wait
/// returns.
///
/// Card A-3c-B, Work 7: the guard is a `buf` guard whose release is the
/// mutex, and it can have no `Drop` of its own, since `into_parts` takes it
/// apart. So its fields drop in the panic protocol's order: [`MarkOnDrop`]
/// first, the mutex, the unlock hook, and [`BroadcastOnDrop`] last.
pub(crate) struct TableGuard<'a, H: File, P: Primitives> {
    /// Marks first when the thread is panicking.
    mark: MarkOnDrop<'a, H, P>,
    /// The mutex guard: declared before the hook, so it is released first.
    inner: MutexGuard<'a, P, Table>,
    /// The `TableUnlocked` half.
    fire: FireOnDrop<'a, H, P, false>,
    /// Broadcasts last when the thread is panicking.
    _bcast: BroadcastOnDrop<'a, H, P>,
}

impl<H: File, P: Primitives> Deref for TableGuard<'_, H, P> {
    type Target = Table;

    fn deref(&self) -> &Table {
        &self.inner
    }
}

impl<H: File, P: Primitives> DerefMut for TableGuard<'_, H, P> {
    fn deref_mut(&mut self) -> &mut Table {
        &mut self.inner
    }
}

impl<'a, H: File, P: Primitives> TableGuard<'a, H, P> {
    /// Wrap a guard the caller holds.
    fn new(pool: &'a Pool<H, P>, inner: MutexGuard<'a, P, Table>) -> TableGuard<'a, H, P> {
        TableGuard {
            mark: MarkOnDrop { pool },
            inner,
            fire: FireOnDrop { pool },
            _bcast: BroadcastOnDrop { pool },
        }
    }

    /// The guard itself, for a condition-variable wait on the table mutex,
    /// which neither unlocks nor fires on the way out. The two halves of
    /// the panic protocol go with it: a thread holds the mutex through the
    /// wait with neither, and takes both back with the guard the wait
    /// returns. Not panicking here, by construction, so they do nothing.
    fn into_parts(self) -> (MutexGuard<'a, P, Table>, FireOnDrop<'a, H, P, false>) {
        let TableGuard {
            inner,
            fire,
            mark: _,
            _bcast: _,
        } = self;
        (inner, fire)
    }

    /// Fire a park report under the held mutex (card A-3c-B, Work 11): the
    /// one place a wait's report is made, immediately before that wait, with
    /// the mutex the wait releases. A pause here would hold the mutex, so a
    /// test only reports these; and the guard is whole while the hook runs,
    /// so a panic in it runs the protocol the type's doc states.
    pub(crate) fn park(&self, point: HookPoint, key: PageKey, frame: FrameId) {
        self.mark.pool.fire_wb(point, key, frame);
    }
}

/// The lengths of the page table's three allocations, taken as
/// [`Pool::build`] made them: the frames' metadata, the buckets and the free
/// stack. [`Pool::footprint`] measures from them.
#[derive(Debug, Clone, Copy)]
struct TableLens {
    metas: u64,
    buckets: u64,
    free: u64,
}

/// A validated [`PoolConfig`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct Sizes {
    pub(crate) frames: u32,
    pub(crate) page_size: u32,
    pub(crate) buckets: u32,
}

/// Validate `cfg` (card A-3a, `Pool::new`): the page size is allowed and
/// `1 ≤ frames ≤ 2^31`. The minimum of §5.4 is checked after this, by
/// [`PoolSizing::compute`] (card A-3b-0, Work 2), and not here: R-1 charges
/// [`Pool::bytes_for`], which reads only `frames` and `page_size`, before it
/// calls [`Pool::new`].
pub(crate) fn sizes(cfg: PoolConfig) -> Result<Sizes, StoreError> {
    if !meta::is_page_size(cfg.page_size) {
        return Err(StoreError::Invalid(format!(
            "page size {} is not one of {:?}",
            cfg.page_size,
            meta::PAGE_SIZES
        )));
    }
    if cfg.frames < 1 || cfg.frames > MAX_FRAMES {
        return Err(StoreError::Invalid(format!(
            "a pool of {} frames: the frame count must be 1 to 2^31",
            cfg.frames
        )));
    }
    let buckets = cfg
        .frames
        .checked_next_power_of_two()
        .ok_or_else(|| StoreError::Invalid("bucket count past u32".into()))?;
    Ok(Sizes {
        frames: cfg.frames,
        page_size: cfg.page_size,
        buckets,
    })
}

/// The error for a failed allocation at construction (N16: 53200).
fn oom(what: &str, e: TryReserveError) -> StoreError {
    StoreError::OutOfMemory(format!("buffer pool {what}: {e}"))
}

/// A `usize` as a `u64`, saturating (only a footprint sum uses it).
fn wide(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// The error a poisoned table mutex gives.
pub(crate) fn poisoned_table() -> StoreError {
    StoreError::Poisoned("the buffer pool's page table mutex was poisoned by a panic".into())
}

/// The error for a frame found in a state its step does not allow (an
/// engine invariant violation).
fn bad_state(f: FrameId, state: FrameState, where_: &str) -> StoreError {
    StoreError::Invalid(format!("frame {} is {state:?} {where_}", f.0))
}

/// Zero a frame's bytes and write its header (S-STORE §3.1): `kind`, `id`,
/// `epoch`. The page is dirty (it has no home), not freed, in content epoch
/// `epoch`.
fn init_page(c: &mut FrameContent, kind: Kind, id: u64, epoch: u32) -> Result<(), StoreError> {
    c.bytes.fill(0);
    page::write_header(&mut c.bytes, kind, id, epoch)?;
    c.dirty = true;
    c.freed = false;
    c.content_epoch = epoch;
    Ok(())
}

impl<H: File> Pool<H> {
    /// A pool of `cfg.frames` frames over `file` (S-STORE §5.1).
    ///
    /// A-3a's checks first (the page size, `1 ≤ frames ≤ 2^31`), then the
    /// minimum of §5.4 with R-1-memory's values (card A-3b-0, Work 2), then
    /// the allocations. So a pool below its minimum allocates nothing and
    /// does no I/O (§5.4: "refused with 53200 and writes nothing").
    ///
    /// Allocates, each with `try_reserve_exact` and in this order, the frame
    /// metadata, the latches, the buckets, the free stack and the `frames`
    /// zeroed page buffers; nothing in `buf` allocates after this
    /// (BUF-FIXED), but for an error's message.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] unless the page size is allowed and
    /// `1 ≤ frames ≤ 2^31`; [`StoreError::BelowMinimum`] (53200) if `frames`
    /// is below the minimum for `cfg.callers`;
    /// [`StoreError::OutOfMemory`] (53200) if an allocation fails.
    pub fn new(file: Arc<H>, cfg: PoolConfig) -> Result<Pool<H>, StoreError> {
        Self::new_with(file, cfg)
    }

    /// [`Pool::new`] for a pool below its minimum (card A-3b-0, Work 2;
    /// `test-hooks` only): the same checks but §5.4's, so a pool of a few
    /// frames opens, and [`Pool::sizing`] reports the numbers
    /// [`PoolSizing::below_minimum`] gives.
    ///
    /// It exists so this crate's own tests can exercise the pin protocol and
    /// the clock on pools of a few frames, which the minimum (34 for one
    /// caller) would refuse. No store path calls it, and no workspace crate
    /// other than nucleus-store may reference it (card A-0's reach rule for
    /// `test-hooks`).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] unless the page size is allowed,
    /// `1 ≤ frames ≤ 2^31` and `callers ≥ 1`; [`StoreError::OutOfMemory`]
    /// (53200) if an allocation fails.
    #[cfg(feature = "test-hooks")]
    pub fn new_below_minimum_for_tests(
        file: Arc<H>,
        cfg: PoolConfig,
    ) -> Result<Pool<H>, StoreError> {
        Self::new_with_below_minimum_for_tests(file, cfg)
    }
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// The pool's numbers (R-1-memory §8 "The report": `F`, `R_EPOCH`,
    /// `R_MAP`, `H`, `n_s`, `s` and `o_frame`; card A-3b-0, Work 2). Fixed at
    /// open.
    pub fn sizing(&self) -> PoolSizing {
        self.sizing
    }

    /// The height bound `H` every descent and root split checks (S-STORE
    /// §5.4: "A descent that would pin a page at depth `H + 1` stops with
    /// 53200 before that pin"; R-1-memory §4.5: "`max tree height` is the
    /// open's height bound `H`", "set from its pool"): [`Self::sizing`]'s
    /// `height` or, in a `test-hooks` build, the value
    /// [`Self::lower_height_bound_for_tests`] set (card A-4a-B, Work 2). A
    /// read of it is one facade atomic load under `test-hooks`, a field read
    /// without. No decision a correct run of `buf` makes reads it: it is the
    /// tree that checks it.
    pub fn height_bound(&self) -> u32 {
        #[cfg(feature = "test-hooks")]
        {
            // One load; 0 is none, and a value that is not a `u32` reads as none.
            let lowered = self.height_override.load();
            if let Some(h) = u32::try_from(lowered).ok().filter(|h| *h != 0) {
                return h;
            }
        }
        self.sizing.height
    }

    /// [`Pool::new`] on the backend `P` (card A-3b, Work 5): the same checks,
    /// allocations and order, with the pool's mutexes, condition variables
    /// and frame latches over `P`. Production calls [`Pool::new`], which is
    /// this at the platform's primitives; the interleaving harness calls
    /// this with a model checker's, so it runs the pool's own code
    /// (S-STORE §15).
    ///
    /// # Errors
    ///
    /// What [`Pool::new`] returns, and [`StoreError::OutOfMemory`] if a frame
    /// latch's waiter queue cannot be allocated.
    pub fn new_with(file: Arc<H>, cfg: PoolConfig) -> Result<Pool<H, P>, StoreError> {
        let s = sizes(cfg)?;
        let reserved = meta::reserved_slots(s.page_size)?;
        let sizing = PoolSizing::compute(
            cfg.frames,
            cfg.callers,
            OWN_PINNING_THREADS,
            STEP2_RESERVE_FRAMES,
            H_MIN,
        )?;
        // No write-back state, so no reserve is set apart: a pool built with
        // `Pool::new` runs no checkpoint (card A-3c-C, Work 1, OP-8).
        Self::build(file, s, reserved, sizing, 1, None, Arc::new(Poison::new()))
    }

    /// [`Pool::new_below_minimum_for_tests`] on the backend `P` (card A-3b,
    /// Work 5; `test-hooks` only): for the harness's tests, which run the pin
    /// protocol, the latch and the clock on pools of a few frames. The same
    /// reach rule as [`Pool::new_below_minimum_for_tests`].
    ///
    /// # Errors
    ///
    /// What [`Pool::new_below_minimum_for_tests`] returns, and
    /// [`StoreError::OutOfMemory`] if a frame latch's waiter queue cannot be
    /// allocated.
    #[cfg(feature = "test-hooks")]
    pub fn new_with_below_minimum_for_tests(
        file: Arc<H>,
        cfg: PoolConfig,
    ) -> Result<Pool<H, P>, StoreError> {
        let s = sizes(cfg)?;
        let reserved = meta::reserved_slots(s.page_size)?;
        let sizing = PoolSizing::below_minimum(
            cfg.frames,
            cfg.callers,
            OWN_PINNING_THREADS,
            STEP2_RESERVE_FRAMES,
            H_MIN,
        )?;
        // No write-back state, so no reserve is set apart (card A-3c-C, Work
        // 1): as [`Pool::new_with`].
        Self::build(file, s, reserved, sizing, 1, None, Arc::new(Poison::new()))
    }

    /// Card A-3a's allocations (BUF-FIXED), for a validated configuration,
    /// its sizing, the epoch its gate starts at, its write-back state
    /// (card A-3c: `None`, or what [`Pool::with_writeback`] built) and its
    /// poison mark (card A-3c-B, Work 3.1: made by the caller, which hands
    /// the same one to the write-back state it built). Neither
    /// `Pool::new` nor [`Pool::new_below_minimum_for_tests`] allocates
    /// before it is called.
    ///
    /// Work 3.7: a constructor marks nothing. Every refusal here is returned
    /// unraised, since a failed construction leaves no store to poison
    /// (§5.4: refused "and writes nothing").
    ///
    /// Card A-3c-C, Work 1 (BUF-RESERVE-APART): a pool with write-back state
    /// sets its last `R_EPOCH` frames apart as the epoch-copy reserve,
    /// `u32::try_from(sizing.r_epoch)`, refused with `Invalid` if it does
    /// not fit; a pool built with [`Pool::new`] and its test twins, which
    /// have no write-back state, set none apart, since they run no
    /// checkpoint. The count is taken from what `build` is given rather than
    /// passed as an eighth parameter: clippy's `too_many_arguments` refuses
    /// one and this card's Limit 6 gives no `allow`.
    pub(crate) fn build(
        file: Arc<H>,
        s: Sizes,
        reserved: Range<u64>,
        sizing: PoolSizing,
        epoch: u32,
        wb: Option<WriteBack<P>>,
        poison: Arc<Poison<P>>,
    ) -> Result<Pool<H, P>, StoreError> {
        // Every frame latch's waiter queue has `threads` entries, and
        // `LatchCore::new_at` takes a capacity of at most 65,535 (card A-3c,
        // per verdict A-3b 569a6fb2, follow-up A-3b-F6): refused here, before
        // any allocation, with the latch's own `Invalid`.
        if sizing.threads > MAX_CALLERS {
            return Err(StoreError::Invalid(format!(
                "pool sizing: {} calling threads and the store's own pinning threads exceed the \
                 frame latches' waiter capacity of {MAX_CALLERS} (S-STORE §5.3)",
                sizing.threads
            )));
        }
        // Card A-3c-C, Work 1 (BUF-RESERVE-APART): the last `reserve` frames
        // are the epoch-copy reserve's, `R_EPOCH` of a pool with write-back
        // state. Both the fit and this are refused before any allocation: one
        // ordinary frame at least must be left.
        let too_wide = || StoreError::Invalid("pool size past usize".into());
        let reserve: u32 = match &wb {
            Some(_) => u32::try_from(sizing.r_epoch).map_err(|_| {
                StoreError::Invalid(format!(
                    "the epoch-copy reserve of {} frames is not a frame count this build takes \
                     (R-1-memory §4.3)",
                    sizing.r_epoch
                ))
            })?,
            None => 0,
        };
        let frames = usize::try_from(s.frames).map_err(|_| too_wide())?;
        let reserve_len = usize::try_from(reserve).map_err(|_| too_wide())?;
        if reserve_len >= frames {
            return Err(StoreError::Invalid(format!(
                "a pool of {} frames cannot set apart an epoch-copy reserve of {reserve} \
                 (S-STORE §5.6, R-1-memory §4.3)",
                s.frames
            )));
        }
        let buckets_len = usize::try_from(s.buckets).map_err(|_| too_wide())?;
        let page_len = usize::try_from(s.page_size).map_err(|_| too_wide())?;

        let mut meta_v: Vec<FrameMeta> = Vec::new();
        meta_v
            .try_reserve_exact(frames)
            .map_err(|e| oom("frame metadata", e))?;
        let mut latches: Vec<FrameLatch<P>> = Vec::new();
        latches
            .try_reserve_exact(frames)
            .map_err(|e| oom("frame latches", e))?;
        let mut buckets: Vec<Option<FrameId>> = Vec::new();
        buckets
            .try_reserve_exact(buckets_len)
            .map_err(|e| oom("page table buckets", e))?;
        let mut free: Vec<FrameId> = Vec::new();
        free.try_reserve_exact(frames)
            .map_err(|e| oom("free list", e))?;
        for _ in 0..frames {
            let mut bytes: Vec<u8> = Vec::new();
            bytes
                .try_reserve_exact(page_len)
                .map_err(|e| oom("page buffer", e))?;
            bytes.resize(page_len, 0);
            // The latch's queue holds every thread the pool counts (card
            // A-3b, Work 4): its allocation is the pool's, and a failed one
            // is reported like the others.
            latches.push(FrameLatch::new(
                sizing.threads,
                FrameContent {
                    bytes: bytes.into_boxed_slice(),
                    dirty: false,
                    freed: false,
                    content_epoch: 0,
                },
            )?);
        }
        meta_v.resize(frames, FrameMeta::FREE);
        buckets.resize(buckets_len, None);
        // The free stack (card A-3c-C, Work 1): the ordinary frames
        // `[N−1, …, 0]`, so pops give frame 0, then 1, as at card A-3a, and
        // the reserve's `[N, F)` on top of them. The stack is `F` ids long,
        // as its allocation always was (the footprint measures `F`).
        let ordinary = s.frames - reserve;
        free.extend((0..ordinary).rev().map(FrameId));
        free.extend((ordinary..s.frames).map(FrameId));
        let table_lens = TableLens {
            metas: wide(meta_v.len()),
            buckets: wide(buckets.len()),
            free: wide(free.len()),
        };
        let mut table = Table::new(
            buckets.into_boxed_slice(),
            meta_v.into_boxed_slice(),
            free.into_boxed_slice(),
        )?;
        // The reserve's frames `[N, F)` leave the free list before the pool
        // exists, by the table's own take, which makes each `Reserved` with
        // no key and no count and clears its reference bit. The stack pops
        // from its top, so exactly they come off and `[N−1, …, 0]` is left.
        // No `FrameReservation` is made for one, so none ever returns to the
        // list: they are never on the free list, in the page table or under
        // the clock (BUF-RESERVE-APART).
        for _ in 0..reserve_len {
            match table.reserve_free() {
                Ok(Some(_)) => {}
                Ok(None) => {
                    return Err(StoreError::Invalid(
                        "the free list ran out before the epoch-copy reserve's frames were set \
                         apart"
                            .into(),
                    ));
                }
                Err(e) => return Err(e),
            }
        }
        Ok(Pool {
            file,
            page_size: s.page_size,
            page_len,
            reserved,
            bucket_mask: s.buckets - 1,
            latches: latches.into_boxed_slice(),
            table: Mutex::new(table),
            table_lens,
            settled: Condvar::new(),
            unheld: Condvar::new(),
            sizing,
            gate: Gate::new(epoch, Arc::clone(&poison)),
            wb,
            reserve,
            #[cfg(feature = "test-hooks")]
            hook: Mutex::new(None),
            #[cfg(feature = "test-hooks")]
            probe: std::sync::OnceLock::new(),
            poison,
            broadcasts: AtomicU64::new(0),
            told: AtomicU64::new(0),
            joined: std::array::from_fn(|_| std::sync::OnceLock::new()),
            #[cfg(feature = "test-hooks")]
            fault: Mutex::new(None),
            #[cfg(feature = "test-hooks")]
            height_override: AtomicU64::new(0),
        })
    }

    /// `F`, the frame count (§5.1).
    pub fn frames(&self) -> u32 {
        // `new` built one latch per frame of a `u32` count.
        u32::try_from(self.latches.len()).unwrap_or(u32::MAX)
    }

    /// The epoch-copy reserve's frames (card A-3c-C, Work 1; S-STORE §5.6
    /// "Reserve": "Epoch copies come from the `R_EPOCH` reserve"; R-1-memory
    /// §4.3): the last `R_EPOCH` frames of a write-back pool, `[N, F)` with
    /// `N = F − R_EPOCH`. They are `Reserved` from construction and never on
    /// the free list, in the page table or under the clock
    /// (BUF-RESERVE-APART): no pin, victim or frame acquisition reaches one
    /// until the reserve's draw (card A-3c-C-B). `F..F` on a pool built with
    /// `Pool::new`, which sets none apart, since it runs no checkpoint. A
    /// range, read with no lock: fixed at construction.
    pub fn reserve_frames(&self) -> Range<u32> {
        let f = self.frames();
        f.saturating_sub(self.reserve)..f
    }

    /// The `i`th frame of the reserve (card A-3c-C, Work 1; for A-3c-C-B's
    /// draw and claim): frame `N + i`, the frame [`Pool::reserve_frames`]
    /// names at `i`. No lock, and nothing is taken: the caller latches it.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`], raised, if `i` is past the reserve.
    pub fn reserve_frame(&self, i: u32) -> Result<FrameId, StoreError> {
        if i >= self.reserve {
            return Err(self.raise_own(StoreError::Invalid(format!(
                "the epoch-copy reserve has {} frames and none is number {i} (S-STORE §5.6)",
                self.reserve
            ))));
        }
        self.reserve_frames()
            .start
            .checked_add(i)
            .map(FrameId)
            .ok_or_else(|| {
                self.raise_own(StoreError::Invalid(
                    "a reserve frame's id passed u32".into(),
                ))
            })
    }

    /// The page size (§2.1).
    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    /// The page file, through which every page read goes (§2).
    pub fn file(&self) -> &Arc<H> {
        &self.file
    }

    /// Lock the table: the one way the table mutex is taken in `buf` (card
    /// A-3c, Work 10's table-lock seam). `TableLocking` fires just before
    /// the mutex is taken, and the guard's release fires `TableUnlocked`
    /// just after it is released; in a write-back pool only.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if a panic poisoned the mutex.
    pub(crate) fn lock_table(&self) -> Result<TableGuard<'_, H, P>, StoreError> {
        self.fire_wb(HookPoint::TableLocking, NO_KEY, NO_FRAME);
        let inner = self.table.lock().map_err(|_| poisoned_table())?;
        // Card A-3c-B: the guard exists before the point fires, so a panic
        // in the hook unwinds through it (mark, release, broadcast).
        let guard = TableGuard::new(self, inner);
        self.fire_wb(HookPoint::TableLocked, NO_KEY, NO_FRAME);
        Ok(guard)
    }

    /// [`Pool::lock_table`] for a `Drop` (card A-3c-B, Work 3.8; follow-up
    /// A-3b-F5): on a table mutex a panic poisoned, the error is raised
    /// (XX000, the mark made if none was: §9.2's mutex clause) and the
    /// broadcast is made here, before the error goes back for the `Drop` to
    /// leave what it would have changed. A waiter parked on `settled` or
    /// `unheld` is woken by that broadcast, since it reaches a poisoned
    /// mutex (Work 9.2), and ends at its re-take with the error.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`], raised, if the table mutex was poisoned.
    pub(crate) fn lock_table_or_stop(&self) -> Result<TableGuard<'_, H, P>, StoreError> {
        match self.lock_table() {
            Ok(t) => Ok(t),
            Err(e) => {
                let e = self.raise_own(e);
                self.broadcast();
                Err(e)
            }
        }
    }

    /// Wait for a load to end: release the table mutex, sleep on the
    /// condition variable, and lock it again. The wait itself fires nothing;
    /// the caller fires its park report through [`TableGuard::park`] before
    /// it calls this, under the mutex (card A-3c-B, Work 11).
    ///
    /// Card A-3c-B, Work 6: a re-take that meets a mutex a panic poisoned is
    /// raised (XX000) and returned; the caller's registration is left in a
    /// store whose every later call is refused.
    fn wait<'t>(&'t self, t: TableGuard<'t, H, P>) -> Result<TableGuard<'t, H, P>, StoreError> {
        let (inner, fire) = t.into_parts();
        core::mem::forget(fire);
        let inner = self
            .settled
            .wait(inner)
            .map_err(|_| self.raise_own(poisoned_table()))?;
        Ok(TableGuard::new(self, inner))
    }

    /// Wait for a held frame to become unheld (card A-3b-0, Work 5, A7):
    /// release the table mutex, wait on `unheld`, and lock it again.
    ///
    /// Card A-3b, Work 5: the sync layer hands back no guard from a mutex a
    /// panic poisoned while the caller waited (its F5), so the caller, a
    /// registered waiter, returns the error. Card A-3c-B: that error is
    /// raised (XX000); the panic poisoned the store (S-STORE §9.2), and the
    /// mark fails every later call.
    pub(crate) fn wait_for_unheld<'t>(
        &'t self,
        t: TableGuard<'t, H, P>,
    ) -> Result<TableGuard<'t, H, P>, StoreError> {
        let (inner, fire) = t.into_parts();
        core::mem::forget(fire);
        let inner = self
            .unheld
            .wait(inner)
            .map_err(|_| self.raise_own(poisoned_table()))?;
        Ok(TableGuard::new(self, inner))
    }

    /// The epoch gate (card A-3c, Work 2): in every pool.
    pub(crate) fn gate(&self) -> &Gate<P> {
        &self.gate
    }

    /// The pool's write-back state, if it has one (card A-3c).
    pub(crate) fn wb(&self) -> Option<&WriteBack<P>> {
        self.wb.as_ref()
    }

    /// The pool's write-back state.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool built with [`Pool::new`] (Notes
    /// OP-8): every write-back call answers so, and card A-3c-B raises it
    /// (XX000 marks in every context).
    pub(crate) fn writeback(&self) -> Result<&WriteBack<P>, StoreError> {
        self.wb.as_ref().ok_or_else(|| {
            self.raise_own(StoreError::Invalid(
                "the pool was not built with write-back (card A-3c)".into(),
            ))
        })
    }

    /// The pool's poison mark (card A-3c-B, Work 3.1; S-STORE §9.2 item 1):
    /// one per pool, the same one the gate, the slot allocator, the LPID
    /// state and the current map hold. A test reads its class through
    /// [`Poison::class`]; no caller marks through it, since every error is
    /// raised through [`Pool::raise`].
    pub fn poison(&self) -> &Arc<Poison<P>> {
        &self.poison
    }

    /// Raise `err` for this pool (card A-3c-B, Work 3.2): classify it and
    /// mark by S-STORE §9.2's context rule, [`Poison::raise`], which is the
    /// one place that decides. The error comes back unchanged, so a caller
    /// writes `.map_err(|e| self.raise(e, ctx))?` and returns what it would
    /// have returned.
    ///
    /// The rule (§9.2): an engine invariant violation, XX000, marks wherever
    /// it is raised; 58030, 53100, 53200 and XX001 mark inside
    /// [`Context::Operation`] only, since "Client reads never poison on
    /// damage they meet in what the device returned".
    pub fn raise(&self, err: StoreError, ctx: Context) -> StoreError {
        self.poison.raise(err, ctx)
    }

    /// Raise an error of the engine's own: one whose class is XX000
    /// ([`StoreError::Invalid`], [`StoreError::Poisoned`],
    /// [`StoreError::Internal`]), at a site that knows no [`Hold`] (card
    /// A-3c-B, Work 4). XX000 marks in every context, so the context named
    /// here changes nothing; a site whose error can be of another class
    /// passes its own context through [`Pool::raise`].
    pub(crate) fn raise_own(&self, err: StoreError) -> StoreError {
        self.poison.raise(err, Context::ClientRead)
    }

    /// [`Pool::raise_own`] over a result (card A-3c-B, Work 4): the idiom of
    /// a site that holds a table guard, a latch or nothing, for a result
    /// whose error is XX000 (`Invalid`, `Poisoned`, or a `Stopped` that was
    /// already marked and comes back unchanged).
    pub(crate) fn own<T>(&self, out: Result<T, StoreError>) -> Result<T, StoreError> {
        out.map_err(|e| self.raise_own(e))
    }

    /// Work 5's after-check (card A-3c-B): `held` is something the caller
    /// has just acquired. Once the mark was made meanwhile, it is released
    /// by dropping it here, before the error returns, and the answer is
    /// [`StoreError::Stopped`]; a mark made after a grant that waited comes
    /// after the poisoner's release (§9.2 item 1), and this check stops the
    /// caller before it acts on what it was given.
    pub(crate) fn stop_if_marked<T>(&self, held: T) -> Result<T, StoreError> {
        match self.poison.check() {
            Ok(()) => Ok(held),
            Err(stopped) => {
                drop(held);
                Err(stopped)
            }
        }
    }

    /// Raise frame `f`'s pin count by one under the table mutex, with Work
    /// 5's after-check (card A-3c-B): a count is an acquisition, so once the
    /// mark was made after the entry's check the count is given back under
    /// the same hold, the frame being then exactly as it was, and the answer
    /// is [`StoreError::Stopped`].
    pub(crate) fn raise_count(&self, t: &mut Table, f: FrameId) -> Result<Seen, StoreError> {
        let seen = t.raise(f).map_err(|e| self.raise_own(e))?;
        match self.poison.check() {
            Ok(()) => Ok(seen),
            Err(stopped) => match t.lower(f) {
                Ok(_) => Err(stopped),
                // Not reachable: the count was raised under this same hold.
                Err(e) => Err(self.raise_own(e)),
            },
        }
    }

    /// End a failing operation that holds `held`: its latches, pins and
    /// gate, everything it has not released (card A-3c-B, Work 3.3; S-STORE
    /// §9.2 items 1 and 4). The caller passes a tuple or struct whose fields
    /// are in release order, each latch before the pin it borrows from,
    /// since struct fields and tuple elements drop in order;
    /// [`Pin::into_exclusive`] makes a page's latch and its pin one value.
    ///
    /// In this order:
    /// - **F1.** An error of a class outside §9.2's five (54000, 55000,
    ///   22023) is replaced: "an error of another class raised inside one of
    ///   the contexts below ... is an engine invariant violation (XX000)".
    ///   Then the error is raised with [`Context::Operation`]: the mark is
    ///   made here, before anything is released, and the first class wins.
    /// - **F2.** `held` is dropped: every latch, pin and the gate.
    /// - **F3.** [`Pool::broadcast`]: "the poisoner releases every latch,
    ///   pin, the gate ... and **then** broadcasts to every wait queue".
    /// - **F4.** The error is returned.
    ///
    /// A caller whose error came from a pool call made with
    /// [`Hold::nothing`] holds nothing and need not call it: that call
    /// broadcast before it returned (Work 3.5).
    pub fn fail_stop<T>(&self, err: StoreError, held: T) -> StoreError {
        // F1.
        let class = err.sqlstate();
        let err = if class.poisons_in_operation() {
            err
        } else {
            StoreError::Internal(format!("{} inside a gated operation: {err}", class.code()))
        };
        let err = self.raise(err, Context::Operation);
        // F2: everything the operation holds, in the caller's order.
        drop(held);
        // F3.
        self.wake_after(&err);
        // F4.
        err
    }

    /// Wake every wait queue of the pool (card A-3c-B, Work 3.6; S-STORE §9.2
    /// item 4: "broadcasts to every wait queue, taking each queue's mutex in
    /// turn"), one queue at a time and one mutex at a time:
    /// - `settled`, then `unheld`, each under the page table's mutex;
    /// - the gate's `changed`, under the gate's mutex;
    /// - every frame latch's queue, under that latch's internal mutex, never
    ///   the latch itself (card A-4c; §9.2 item 4: "No waker holds a page
    ///   latch while it takes a waiter's mutex");
    /// - in a write-back pool, every MapInner's map-latch condition variable,
    ///   under its cell's mutex, by index over the node list;
    /// - the WAL writer's and then the transaction layer's, each under its own
    ///   mutex, of the two that have joined ([`Joiner`]).
    ///
    /// Each notify goes through the sync layer's
    /// [`Condvar::notify_all_under`](crate::sync::Condvar::notify_all_under),
    /// so a queue whose mutex a panic poisoned is reached all the same: that
    /// is the primitive's point (follow-up A-3b-F5). The walk of the node
    /// list ends at the first index the list does not hold, or at a node
    /// list a panic poisoned (no `buf` code can panic under it, and a map
    /// latch's holder never waits while it holds it, §5.3, so its give-back
    /// wakes that cell's waiters).
    ///
    /// It takes no latch, fires no hook under a mutex, holds no two of these
    /// mutexes at once, and returns nothing. Every waiter it wakes re-tests
    /// the mark (Work 6), so a broadcast made after the mark wakes nobody
    /// wrongly.
    ///
    /// One walk after the mark reaches everybody (card A-4c-F1): a waiter
    /// tests the mark and falls asleep under one hold of its queue's mutex, so
    /// it either tested before the mark, and is asleep when the walk takes
    /// that mutex, or sees the mark and never sleeps. So the end of a walk
    /// that found the mark made before it began is remembered in `told`.
    pub fn broadcast(&self) {
        // Read before the first queue: a mark made during the walk came too
        // late for the queues behind it.
        let marked = self.poison.class().is_some();
        self.fire_wb(HookPoint::PoisonBroadcast, NO_KEY, NO_FRAME);
        self.broadcasts.fetch_add(1);
        self.settled.notify_all_under(&self.table);
        self.unheld.notify_all_under(&self.table);
        self.gate.changed.notify_all_under(&self.gate.state);
        for latch in &self.latches {
            latch.broadcast();
        }
        if let Some(wb) = self.wb.as_ref() {
            wb.cmap.broadcast_cells();
        }
        for joined in self.joined.iter().filter_map(|j| j.get()) {
            joined.wake();
        }
        if marked {
            self.told.store(1);
        }
    }

    /// The broadcast of a call that ends with `err`, once it holds nothing
    /// more (card A-4c-F1; S-STORE §9.2 item 4). An error the call may have
    /// marked the store with is followed by a broadcast, always. A refusal,
    /// [`StoreError::Stopped`], was marked by another, whose own broadcast
    /// comes: it is followed by one only while none has ended, for a mark whose
    /// maker made none (a caller outside the store that drops the error).
    pub(crate) fn wake_after(&self, err: &StoreError) {
        if matches!(err, StoreError::Stopped(_)) && self.told.load() != 0 {
            return;
        }
        self.broadcast();
    }

    /// Have every later broadcast reach `waiters` too (cards A-7c-B and T-0;
    /// S-STORE §9.2 items 3 and 4: the WAL's waits on `written_end` and
    /// `durable_end`, and those of C-T0 §6.3). Called where the store is
    /// opened, before any other thread has the pool, so no broadcast can miss
    /// `waiters`.
    ///
    /// The pool keeps `waiters` for its life, so they do not own the pool: they
    /// have its mark by [`Pool::poison`].
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `who` has joined already.
    pub fn join_broadcast(&self, who: Joiner, waiters: Arc<dyn Waiters>) -> Result<(), StoreError> {
        let taken = || StoreError::Invalid(format!("{who:?} has joined the broadcast already"));
        self.joined
            .get(who.place())
            .and_then(|place| place.set(waiters).ok())
            .ok_or_else(taken)
    }

    /// How many broadcasts the pool made (card A-3c-B, Work 3.6): a
    /// diagnostic for the panic variant, which cannot see the panicking
    /// thread's guards drop. Not checked against the mark (Work 5): it
    /// serves no page content and changes nothing.
    pub fn broadcast_count(&self) -> u64 {
        self.broadcasts.load()
    }

    /// The current page map (Work 3).
    pub(crate) fn cmap(&self) -> Result<&super::cmap::CurrentMap<P>, StoreError> {
        Ok(&self.writeback()?.cmap)
    }

    /// The slot allocator (Work 4).
    pub(crate) fn slots(&self) -> Result<&SlotAlloc<P>, StoreError> {
        Ok(&self.writeback()?.slots)
    }

    /// The LPID state under the free-set lock (Work 5); the caller holds the
    /// lock.
    pub(crate) fn lpid_state(&self) -> Result<&Mutex<P, LpidState<P>>, StoreError> {
        Ok(&self.writeback()?.lpids)
    }

    /// Fire a hook point of the write-back's seams (card A-3c, Work 10:
    /// `LatchTaking`, `TableLocking`, `TableUnlocked`): in a pool built with
    /// write-back only. A pool built with `Pool::new` keeps A-3a's and
    /// A-3b's event stream exactly, since their tests step a thread through
    /// its firings one at a time; no A-3c test reads these points on such a
    /// pool.
    pub(crate) fn fire_wb(&self, point: HookPoint, key: PageKey, frame: FrameId) {
        if self.wb.is_some() {
            self.fire(point, key, frame);
        }
    }

    /// U1–U4's second half (card A-3b-0, Work 4): a held frame has just
    /// become unheld, under the table mutex, which the caller still holds as
    /// `t`. Counts the event and, while an acquisition waits for an unpin,
    /// wakes every waiter. The four callers are [`Pin::drop`] (U1),
    /// [`FrameReservation::drop`] (U2), the cleanup of a load (U3) and a
    /// pin's Orphan path (U4). Card A-3c adds two kinds of site: the end of a
    /// §4.1 pin that was its MapLeaf's last count (`mark_written`,
    /// `mark_freed`, `create`'s failed revival; Work 6.3), and a write that
    /// cleans a victim and leaves it in the table (E5's and E6's `Kept`;
    /// Work 8.3). No other site changes `unheld_events`, and a frame that
    /// `remove_from_table` makes `Reserved` stays held.
    pub(crate) fn became_unheld(&self, t: &mut Table) {
        t.unheld_events = t.unheld_events.wrapping_add(1);
        if t.unpin_waiters > 0 {
            self.unheld.notify_all();
        }
    }

    /// Frame `f`'s latch.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `f` is out of range.
    pub(crate) fn latch(&self, f: FrameId) -> Result<&FrameLatch<P>, StoreError> {
        usize::try_from(f.0)
            .ok()
            .and_then(|i| self.latches.get(i))
            .ok_or_else(|| {
                StoreError::Invalid(format!(
                    "frame {} is out of range for a pool of {} frames",
                    f.0,
                    self.latches.len()
                ))
            })
    }

    /// A snapshot of frame `f`'s latch (S-STORE §5.3 "Fair latches", §15
    /// `t_root_latch_fair`), taken under that latch's internal mutex and no
    /// other (card A-3b, Work 4 and 7): who holds it, how many
    /// requests wait, and its bound, its capacity and its arrivals. A
    /// diagnostic: a test reads it to place an interleaving, as
    /// `t_root_latch_fair`'s forced order does (§15), and no store path does.
    /// It waits for nobody's hold on the frame, only for the latch's own
    /// brief mutex.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] if `f` is out of range;
    /// [`StoreError::Poisoned`] if the latch's internal mutex is poisoned.
    /// Both are raised (card A-3c-B, Work 4): each is XX000 and marks.
    pub fn latch_info(&self, f: FrameId) -> Result<LatchInfo, StoreError> {
        self.latch(f)
            .and_then(FrameLatch::info)
            .map_err(|e| self.raise_own(e))
    }

    /// The byte offset of `slot` if it can be a page's home (S-STORE §4.4:
    /// "Slots 0–2 and the reserved slots (§2.4) are never page homes"), and
    /// its whole page is addressable in a `u64`; `None` otherwise.
    fn home_offset(&self, slot: u64) -> Option<u64> {
        if slot < FIRST_PAGE_SLOT || self.reserved.contains(&slot) {
            return None;
        }
        let ps = u64::from(self.page_size);
        let off = slot.checked_mul(ps)?;
        off.checked_add(ps)?;
        Some(off)
    }

    /// Fire the test hook at `point`, if one is set: its `Arc` is cloned
    /// under the hook's own mutex, which is released before the call, so a
    /// hook never runs under a pool mutex. Compiles to nothing without the
    /// `test-hooks` feature.
    ///
    /// Card A-3b, Work 5: the hook's mutex is the sync layer's, so a harness
    /// run schedules it too. Nothing under that mutex can panic, so it is
    /// never poisoned; were it, nothing fires.
    ///
    /// Card A-3c-B, Work 7: no hook fires while its thread is panicking. The
    /// point returns at once, before it takes the hook mutex, so a hook
    /// cannot block a panicking thread's unwinding or act on a store its
    /// guards are releasing.
    pub(crate) fn fire(&self, point: HookPoint, key: PageKey, frame: FrameId) {
        #[cfg(feature = "test-hooks")]
        {
            if poison::thread_panicking() {
                return;
            }
            self.probe(point, key, frame);
            let hook = self.hook.lock().ok().and_then(|slot| slot.clone());
            if let Some(hook) = hook {
                hook(point, key, frame);
            }
        }
        #[cfg(not(feature = "test-hooks"))]
        let _ = (point, key, frame);
    }

    /// Report `point` to the probe, if one is set ([`Pool::set_probe`]; card
    /// A-4c). Compiles to nothing without the `test-hooks` feature.
    pub(crate) fn probe(&self, point: HookPoint, key: PageKey, frame: FrameId) {
        #[cfg(feature = "test-hooks")]
        if let Some(probe) = self.probe.get() {
            probe(point, key, frame);
        }
        #[cfg(not(feature = "test-hooks"))]
        let _ = (point, key, frame);
    }

    /// A map latch's seam (card A-4c): its park report goes to the hook, as
    /// card A-3c-B has it, and the rest to the probe.
    pub(crate) fn map_seam(&self, point: HookPoint, at: PageKey) {
        if point == HookPoint::MapLatchParked {
            self.fire_wb(point, at, NO_FRAME);
        } else {
            self.probe(point, at, NO_FRAME);
        }
    }

    /// Pin `key`'s page, loading it on a miss (S-STORE §5.4 "What a pin
    /// finds" and "The load"; card A-3a, steps P1–P10).
    ///
    /// The page table first: a `Resident` frame is pinned with no reference
    /// read (P2 (a)); a `Loading` one is waited for, holding only a count, and
    /// pinned if its load made it hold the page, or left if the load failed
    /// (P2 (b)). Only when no frame holds the key does the pin take a frame,
    /// publish it in the table as `Loading` if the key is still absent
    /// (P3–P4), and only then read the key's current reference (P5) through
    /// `map`: slot 0 is [`PinOutcome::Unmapped`] (P6), a slot that is never a
    /// page home is XX001 with no read (P7), and the page read (P8) is served
    /// only if it is whole, passes `page::verify` against the reference and
    /// the key's header id (§3.3) and has a kind the key admits (P9). Any
    /// failure takes the frame out of the table and serves nothing.
    ///
    /// Precondition (§5.3, §5.4): `pin` may wait for another thread's load of
    /// `key`, which reads a page and takes the key's map latches shared, and
    /// a pin that misses may wait for an unpin, since its frame is the frame
    /// acquisition's waiting form (§5.4: "every frame is pinned"; card
    /// A-3b-0, Work 5). A caller holding latches calls it only where §5.3
    /// allows a page read and a wait for an unpin, and never while it holds a
    /// map latch; elsewhere it uses [`Pool::pin_resident`], and on `None`
    /// releases its latches and restarts.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] for `Lpid(0)` (before anything is touched) or a
    /// count at `u64::MAX`; [`StoreError::PoolStarved`] when no frame is free
    /// and every unpinned frame is dirty and cannot be written (a pool built
    /// with `Pool::new`, which writes none; §5.2; a write-back pool writes a
    /// dirty victim from before the last flip, §5.2, card A-3c-C-B);
    /// [`StoreError::Corrupt`] (XX001) for
    /// a reference naming slot 1, 2, a reserved slot or a slot past `u64`, a
    /// short read, a §3.3 mismatch or a kind the key does not admit;
    /// [`StoreError::Env`] (58030) if the read fails; whatever `map` returns.
    pub fn pin(
        &self,
        key: PageKey,
        map: &impl CurrentRef<H, P>,
    ) -> Result<PinOutcome<'_, H, P>, StoreError> {
        self.pin_with(key, map, &Hold::nothing())
    }

    /// [`Pool::pin`] for a caller that holds what `hold` says (card A-3c,
    /// Work 8.5): a gated operation's evictions run under its hold, a caller
    /// holding latches gets a restart for a pending flip back as
    /// [`StoreError::Restart`] (S-STORE §5.2: "If no victim is clean, the
    /// thread releases its latches and restarts"), and a caller holding
    /// nothing has the pool end its load, wait for the flip and load again
    /// (§5.4 "The load"). `pin` is this at [`Hold::nothing`].
    ///
    /// Card A-3c-B, Work 3.5: the thin wrapper over [`Pool::pin_with_inner`].
    /// A call made with [`Hold::nothing`] whose thread then fails holds no
    /// latch, no gate and no page being loaded, so it is its own poisoner:
    /// when the inner function answers `Err` on a marked store, the
    /// broadcast (§9.2 item 4: "the poisoner releases ... and **then**
    /// broadcasts") is made here, before the error returns.
    ///
    /// # Errors
    /// As [`Pool::pin`], and [`StoreError::Restart`] for a caller that holds
    /// something when a flip is pending and no frame could be taken;
    /// [`StoreError::Stopped`] once a failure was marked (card A-3c-B).
    pub fn pin_with(
        &self,
        key: PageKey,
        map: &impl CurrentRef<H, P>,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<PinOutcome<'_, H, P>, StoreError> {
        let out = self.pin_with_inner(key, map, hold);
        self.after_nothing(hold, out)
    }

    /// The `Hold::nothing()` rule (card A-3c-B, Work 3.5): the second half
    /// of a thin wrapper over an inner function. When the hold is
    /// [`Hold::nothing`], the inner function's result is an `Err` and the
    /// store is marked, the broadcast is made before the error returns, as
    /// [`Pool::wake_after`] says: the inner function's guards are all dropped
    /// by then, and a thread whose hold is `nothing` holds no latch, no gate
    /// and no page being loaded (card A-3c, Work 8.1). A call under any other
    /// hold leaves the broadcast to its caller's [`Pool::fail_stop`].
    pub(crate) fn after_nothing<T>(
        &self,
        hold: &Hold<'_, '_, H, P>,
        out: Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        if let Err(e) = &out
            && hold.is_nothing()
            && self.poison.class().is_some()
        {
            self.wake_after(e);
        }
        out
    }

    /// [`Pool::pin_with`]'s steps P1–P10 (card A-3c-B, Work 3.5's inner
    /// function). Every error is raised with the call's context, the
    /// hold's ([`Context::From`]), before the function releases anything it
    /// holds; every acquisition checks the mark before and after (Work 5),
    /// and the load wait has it in its predicate (Work 6).
    pub(crate) fn pin_with_inner(
        &self,
        key: PageKey,
        map: &impl CurrentRef<H, P>,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<PinOutcome<'_, H, P>, StoreError> {
        let ctx = Context::from(hold);
        let raise = |e: StoreError| self.raise(e, ctx);
        // Work 5: before anything is touched.
        self.poison.check()?;
        // P1.
        let id = key.header_id().map_err(raise)?;
        loop {
            // P2.
            let mut t = self.lock_table().map_err(raise)?;
            if let Some(f) = t.lookup(key).map_err(raise)? {
                match t.meta(f).map_err(raise)?.state {
                    // (a) Resident: no reference is read.
                    FrameState::Resident => {
                        // Card A-3c-B, Work 10: the client read's fault seam,
                        // before the count is raised. The mark is made under
                        // the table mutex, which is released after it.
                        if self.take_fault(FaultPoint::PinHit, key) {
                            return Err(raise(StoreError::Internal(
                                "injected in a pin (t_poison_before_unlatch)".into(),
                            )));
                        }
                        let seen = self.raise_count(&mut t, f)?;
                        // A user pin sets the clock's bit (card A-3b-0, Work 3).
                        t.meta_mut(f).map_err(raise)?.referenced = true;
                        drop(t);
                        let pin = Pin::counted(self, f, key, seen);
                        self.fire(HookPoint::Pinned, key, f);
                        return Ok(PinOutcome::Pinned(pin));
                    }
                    // (b) Loading: wait for that load, holding a count.
                    FrameState::Loading => {
                        self.raise_count(&mut t, f)?;
                        drop(t);
                        self.fire(HookPoint::LoadWaiting, key, f);
                        let mut t = self.lock_table().map_err(raise)?;
                        // Card A-3c-B, Work 6: the mark is in the predicate,
                        // tested under the mutex on every wake, and the park
                        // report fires under it, immediately before the wait.
                        // The mark is in the predicate, read once per round
                        // under the mutex: before each park and after each
                        // wake. The class a round found is kept, so no
                        // second read is made.
                        let mut stopped = self.poison.class().map(StoreError::Stopped);
                        while stopped.is_none()
                            && t.meta(f).map_err(raise)?.state == FrameState::Loading
                        {
                            t.park(HookPoint::LoadParked, key, f);
                            t = self.wait(t)?;
                            stopped = self.poison.class().map(StoreError::Stopped);
                        }
                        if let Some(stopped) = stopped {
                            // The mark was made: the waiter undoes what it
                            // registered, as the Orphan path below does, and
                            // returns the error. A `Loading` frame keeps its
                            // loader's count, so nothing else changes; an
                            // Orphan at 0 becomes Free (U4); a `Resident`
                            // frame at 0 is unheld (U1).
                            let state = t.meta(f).map_err(raise)?.state;
                            if t.lower(f).map_err(raise)? == 0 {
                                if state == FrameState::Orphan {
                                    t.release(f).map_err(raise)?;
                                }
                                if matches!(state, FrameState::Orphan | FrameState::Resident) {
                                    self.became_unheld(&mut t);
                                }
                            }
                            drop(t);
                            return Err(stopped);
                        }
                        drop(t);
                        self.fire(HookPoint::WaitWoken, key, f);
                        let mut t = self.lock_table().map_err(raise)?;
                        match t.meta(f).map_err(raise)?.state {
                            // The waiter is served: a user pin sets the
                            // clock's bit (card A-3b-0, Work 3).
                            FrameState::Resident => {
                                let m = t.meta_mut(f).map_err(raise)?;
                                m.referenced = true;
                                let seen = m.seen();
                                drop(t);
                                let pin = Pin::counted(self, f, key, seen);
                                self.fire(HookPoint::Pinned, key, f);
                                return Ok(PinOutcome::Pinned(pin));
                            }
                            // The load failed: never take its frame.
                            FrameState::Orphan => {
                                if t.lower(f).map_err(raise)? == 0 {
                                    t.release(f).map_err(raise)?;
                                    // U4 (card A-3b-0, Work 4): the last count
                                    // left an Orphan frame.
                                    self.became_unheld(&mut t);
                                }
                                drop(t);
                                continue;
                            }
                            other => {
                                return Err(raise(bad_state(
                                    f,
                                    other,
                                    "after a wait for its load",
                                )));
                            }
                        }
                    }
                    other => return Err(raise(bad_state(f, other, "in the page table"))),
                }
            }
            // (c) Absent.
            drop(t);

            // P3: the frame acquisition in its waiting form, for this key, so
            // that `pin` may wait for an unpin (card A-3b-0, Work 5). Its
            // `None` cannot occur there. The acquisition raises its own
            // errors and checks the mark around the frame it takes.
            // Card A-3c, Work 8.3 and 8.4: a flip pending with no frame it
            // could take is a restart, handled as the load's is.
            let res = match self.acquire(true, Some(key), hold)? {
                super::acquire::Acquired::Frame(res) => res,
                super::acquire::Acquired::None => {
                    return Err(raise(StoreError::Invalid(
                        "a waiting frame acquisition returned no frame".into(),
                    )));
                }
                super::acquire::Acquired::FlipPending => {
                    self.restart_or_wait(key, hold, super::wb::Restart::FlipPending)?;
                    continue;
                }
            };
            let f = res.frame();
            self.fire(HookPoint::MissReserved, key, f);

            // P4: publish the frame as Loading only if the key is still
            // absent, under the same mutex hold as the look.
            let mut t = self.lock_table().map_err(raise)?;
            if t.lookup(key).map_err(raise)?.is_some() {
                drop(t);
                // The reservation is never dropped under the table mutex:
                // its drop takes that mutex.
                drop(res);
                continue;
            }
            // Work 5's after-check, under the hold and before the frame is
            // published: on a mark made meanwhile the reservation goes back
            // to the free list, unwrapped.
            if let Err(stopped) = self.poison.check() {
                drop(t);
                drop(res);
                return Err(stopped);
            }
            t.insert(key, f).map_err(raise)?;
            let m = t.meta_mut(f).map_err(raise)?;
            m.state = FrameState::Loading;
            m.key = Some(key);
            m.pins = 1;
            m.freed = false;
            drop(t);
            let f = res.consume();
            self.fire(HookPoint::LoadPublished, key, f);

            return match self.load(f, key, id, map, hold, ctx) {
                // Work 8.4: the load ended for a pending flip, serving
                // nothing; whether its thread waits for the flip or returns
                // the restart is what it holds.
                Err(StoreError::Restart(kind)) => {
                    self.restart_or_wait(key, hold, kind)?;
                    continue;
                }
                other => other,
            };
        }
    }

    /// Work 8.4 (S-STORE §5.4 "The load", I-PIN-CURRENT): a pin's load has
    /// ended for a pending flip, or its frame acquisition found none. A pin
    /// whose caller holds nothing (no latch, no gate, no page being loaded)
    /// fires `Restarting`, holding nothing, and waits for the flip
    /// (`wait_for_flip`), after which it loads the page again; any other
    /// caller gets the `Restart` back and releases what it holds itself
    /// (A-4a's), a caller in a load being the outer load, which then ends.
    ///
    /// Card A-3c-B: the wait is a gate wait, so it has the mark in its
    /// predicate and ends with [`StoreError::Stopped`] on a poisoned store;
    /// a restart is an outcome and marks nothing.
    fn restart_or_wait(
        &self,
        key: PageKey,
        hold: &Hold<'_, '_, H, P>,
        kind: super::wb::Restart,
    ) -> Result<(), StoreError> {
        if hold.is_nothing() {
            self.fire(HookPoint::Restarting, key, NO_FRAME);
            self.wait_for_flip()
        } else {
            Err(StoreError::Restart(kind))
        }
    }

    /// Steps P5–P10 of a pin's load into `f`, which is `Loading` under `key`
    /// with the loader's count. `hold` is what the pin's caller holds; the
    /// reference is read under it marked *in a load* (card A-3c, Work 8.1),
    /// so that a frame the map's own nested pin needs is taken as a load's
    /// may be: never by blocking on the gate (S-STORE §5.2, §5.3).
    ///
    /// Card A-3c-B, Work 4 and 5: `ctx` is the pin's context, and every
    /// error of the load is raised with it before anything the loader holds
    /// is released, the frame's exclusive latch included (P8: detect, raise,
    /// drop the latch, clean up, return). The latch P8 takes is checked
    /// again once it is held.
    fn load(
        &self,
        f: FrameId,
        key: PageKey,
        id: u64,
        map: &impl CurrentRef<H, P>,
        hold: &Hold<'_, '_, H, P>,
        ctx: Context,
    ) -> Result<PinOutcome<'_, H, P>, StoreError> {
        let raise = |e: StoreError| self.raise(e, ctx);
        // P5: the reference, holding only the count on f.
        let nested = hold.in_load();
        let r = match map.current_ref_with(self, key, &nested) {
            Ok(r) => r,
            Err(e) => return self.abandon(f, key, false, raise(e)),
        };

        // P6: unmapped. No slot is read.
        if r.slot == 0 {
            self.end_load(f, key, false)?;
            return Ok(PinOutcome::Unmapped);
        }

        // P7: only a page slot is read.
        self.fire(HookPoint::LoadResolved, key, f);
        let Some(off) = self.home_offset(r.slot) else {
            let e = raise(StoreError::Corrupt(format!(
                "the reference names slot {}, which is never a page home (S-STORE §4.4)",
                r.slot
            )));
            return self.abandon(f, key, false, e);
        };

        // P8: the read, under the frame's exclusive latch (only a
        // `try_victim`, which backs off from a Loading frame, can hold it).
        let mut c = match self
            .latch(f)
            .and_then(|l| l.exclusive(self, (key, f), || {}))
        {
            Ok(c) => c,
            Err(e) => return self.abandon(f, key, false, raise(e)),
        };
        let n = match self.file.read_at(off, &mut c.bytes) {
            Ok(n) => n,
            Err(e) => {
                // Raised while the latch is held; the latch is dropped, then
                // the frame is cleaned up.
                let err = raise(StoreError::Env(e));
                drop(c);
                return self.abandon(f, key, true, err);
            }
        };
        if n < self.page_len {
            drop(c);
            let e = raise(StoreError::Corrupt(format!(
                "slot {} read {n} of {} bytes: the reference names a page past the end of \
                 the file (S-STORE §3.3)",
                r.slot, self.page_len
            )));
            return self.abandon(f, key, true, e);
        }
        self.fire(HookPoint::LoadRead, key, f);

        // P9: I-INTEGRITY, and the kind the key admits. The bytes are never
        // served unless both pass.
        let checked = page::verify(&c.bytes, &r, id).and_then(|h| {
            if key.admits(h.kind) {
                Ok(h.kind)
            } else {
                Err(StoreError::Corrupt(format!(
                    "a {:?} page read for {key:?} (S-STORE §3.1)",
                    h.kind
                )))
            }
        });
        let kind = match checked {
            Ok(kind) => kind,
            Err(e) => {
                drop(c);
                let e = raise(e);
                return self.abandon(f, key, true, e);
            }
        };
        c.dirty = false;
        c.freed = false;
        c.content_epoch = r.epoch;
        drop(c);

        // P10.
        let mut t = self.lock_table().map_err(raise)?;
        let m = t.meta_mut(f).map_err(raise)?;
        m.state = FrameState::Resident;
        m.kind = Some(kind);
        // The loader is served a page: a user pin sets the clock's bit
        // (card A-3b-0, Work 3).
        m.referenced = true;
        let seen = m.seen();
        t.reads = t.reads.saturating_add(1);
        self.probe(HookPoint::LoadEnded, key, f);
        self.settled.notify_all();
        drop(t);
        let pin = Pin::counted(self, f, key, seen);
        self.fire(HookPoint::Pinned, key, f);
        Ok(PinOutcome::Pinned(pin))
    }

    /// End a failed load into `f` (the cleanup), then return `e`, which the
    /// caller raised before it called this (card A-3c-B, Work 4): the
    /// cleanup releases the loader's count after the mark is made.
    fn abandon<T>(
        &self,
        f: FrameId,
        key: PageKey,
        read: bool,
        e: StoreError,
    ) -> Result<T, StoreError> {
        self.end_load(f, key, read)?;
        Err(e)
    }

    /// The cleanup of a load that serves nothing (latch already dropped):
    /// count the read if one was issued, take `f` out of the table, lower the
    /// loader's count, and make the frame `Free` if no waiter counts it,
    /// `Orphan` (keeping its key) otherwise; then wake every waiter. Card
    /// A-3c-B: on a table mutex a panic poisoned, the error is raised
    /// (XX000) and the frame stays as it was, its waiters woken by the
    /// panicking thread's broadcast.
    fn end_load(&self, f: FrameId, key: PageKey, read: bool) -> Result<(), StoreError> {
        let mut t = self.lock_table().map_err(|e| self.raise_own(e))?;
        if read {
            t.reads = t.reads.saturating_add(1);
        }
        t.remove(key, f).map_err(|e| self.raise_own(e))?;
        self.probe(HookPoint::LoadEnded, key, f);
        if t.lower(f).map_err(|e| self.raise_own(e))? == 0 {
            t.release(f).map_err(|e| self.raise_own(e))?;
            // U3 (card A-3b-0, Work 4): the loader's was the last count.
            self.became_unheld(&mut t);
        } else {
            t.meta_mut(f).map_err(|e| self.raise_own(e))?.state = FrameState::Orphan;
        }
        self.settled.notify_all();
        Ok(())
    }

    /// Pin `key`'s page only if a frame holds it `Resident` (S-STORE §5.3,
    /// §5.4): no reference read, no I/O, no wait. A page being loaded is not
    /// resident. The form for a thread under latches where §5.3 allows no
    /// page read; on `None` it releases its latches and restarts.
    ///
    /// An operation's own pin: it fires `Pinned` and sets the clock's bit.
    /// The eviction's pins are taken by crate-private twins that fire nothing
    /// (card A-3c, Work 6.5; `pin_resident_internal`, `pin_frame_internal`).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] for `Lpid(0)` or a count at `u64::MAX`;
    /// [`StoreError::Stopped`] once a failure was marked (card A-3c-B: the
    /// mark is checked before anything is touched and after the count).
    pub fn pin_resident(&self, key: PageKey) -> Result<Option<Pin<'_, H, P>>, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        self.own(key.header_id())?;
        let mut t = self.own(self.lock_table())?;
        let Some(f) = self.own(t.lookup(key))? else {
            return Ok(None);
        };
        if t.meta(f).map_err(|e| self.raise_own(e))?.state != FrameState::Resident {
            return Ok(None);
        }
        let seen = self.raise_count(&mut t, f)?;
        // A user pin sets the clock's bit (card A-3b-0, Work 3).
        t.meta_mut(f).map_err(|e| self.raise_own(e))?.referenced = true;
        drop(t);
        let pin = Pin::counted(self, f, key, seen);
        self.fire(HookPoint::Pinned, key, f);
        Ok(Some(pin))
    }

    /// Pin frame `f` if it is `Resident`, with its key; `None` otherwise. For
    /// callers that scan frames (A-7b's step 2, §13 step 2; §4.1's two-step
    /// map write). Not a use of the page: it sets no reference bit, so the
    /// clock gives the frame no second chance for it (card A-3b-0, Work 3).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `f` is out of range or its count is at
    /// `u64::MAX`; [`StoreError::Stopped`] once a failure was marked
    /// (card A-3c-B, Work 5).
    pub fn pin_frame(&self, f: FrameId) -> Result<Option<Pin<'_, H, P>>, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let mut t = self.own(self.lock_table())?;
        let m = *t.meta(f).map_err(|e| self.raise_own(e))?;
        if m.state != FrameState::Resident {
            return Ok(None);
        }
        let key = m
            .key
            .ok_or_else(|| StoreError::Invalid(format!("resident frame {} has no key", f.0)))
            .map_err(|e| self.raise_own(e))?;
        let seen = self.raise_count(&mut t, f)?;
        drop(t);
        let pin = Pin::counted(self, f, key, seen);
        self.fire(HookPoint::Pinned, key, f);
        Ok(Some(pin))
    }

    /// Take a frame for the caller (card A-3a; card A-3b-0, Work 5): the
    /// frame a split reserves before its first mutation (§5.4's
    /// "reservation's pages", §6.4), or a pin's miss (P3). The free list
    /// first; then the clock over the clean, unpinned frames, taken with
    /// `try_latch` and never blocked on (§5.2); then, if no frame was found,
    /// it waits for an unpin (§5.4: "A thread that cannot pin a frame because
    /// every frame is pinned waits for an unpin").
    ///
    /// §5.3's rule: call it holding no latch, or from a gated operation past
    /// its first mutation, which cannot restart (§5.6 "Restart"); which a
    /// caller is, A-4a decides. A caller that holds a latch and may still
    /// restart calls [`Pool::try_reserve`] instead.
    ///
    /// # Errors
    /// [`StoreError::PoolStarved`] when no frame is free and every unpinned
    /// frame is dirty and cannot be written (a pool built with `Pool::new`,
    /// which writes none; §5.2; a write-back pool writes a dirty victim from
    /// before the last flip, §5.2, card A-3c-C-B);
    /// [`StoreError::Poisoned`] if the table mutex was poisoned.
    pub fn reserve(&self) -> Result<FrameReservation<'_, H, P>, StoreError> {
        self.reserve_with(&Hold::nothing())
    }

    /// [`Pool::reserve`] for a caller that holds what `hold` says (card
    /// A-3c, Work 8.5): its evictions run under a gated caller's hold; a
    /// caller holding nothing waits a pending flip out and goes on; any
    /// other gets [`StoreError::Restart`] back.
    ///
    /// Card A-3c-B, Work 3.5: the thin wrapper over
    /// [`Pool::reserve_with_inner`], which broadcasts for a call made with
    /// [`Hold::nothing`] that fails on a marked store.
    ///
    /// # Errors
    /// As [`Pool::reserve`], and [`StoreError::Restart`] as above;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn reserve_with(
        &self,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<FrameReservation<'_, H, P>, StoreError> {
        let out = self.reserve_with_inner(hold);
        self.after_nothing(hold, out)
    }

    /// [`Pool::reserve_with`]'s body (card A-3c-B, Work 3.5's inner
    /// function). The acquisition raises its own errors, with this call's
    /// context, and checks the mark around the frame it takes.
    fn reserve_with_inner(
        &self,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<FrameReservation<'_, H, P>, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        loop {
            match self.acquire(true, None, hold)? {
                super::acquire::Acquired::Frame(res) => return Ok(res),
                super::acquire::Acquired::None => {
                    return Err(self.raise(
                        StoreError::Invalid("a waiting frame acquisition returned no frame".into()),
                        Context::from(hold),
                    ));
                }
                super::acquire::Acquired::FlipPending => {
                    self.restart_or_wait(NO_KEY, hold, super::wb::Restart::FlipPending)?;
                }
            }
        }
    }

    /// [`Pool::reserve`] in the form that never waits (card A-3b-0, Work 5;
    /// S-STORE §5.3, §5.4): it looks at the free list and runs the clock once,
    /// and neither retries nor waits for an unpin. `Ok(None)` means the caller
    /// releases its latches and restarts (§5.3: "with no evictable frame it
    /// releases its latches and restarts"): at the pool floor a thread that
    /// holds a latch and may still restart never waits for an unpin.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the table mutex or a latch was poisoned.
    pub fn try_reserve(&self) -> Result<Option<FrameReservation<'_, H, P>>, StoreError> {
        self.try_reserve_with(&Hold::nothing())
    }

    /// [`Pool::try_reserve`] for a caller that holds what `hold` says (card
    /// A-3c, Work 8.5): its evictions run under a gated caller's hold or a
    /// try that never blocks. A flip pending with no frame it could take is
    /// `Ok(None)`, the caller's restart.
    ///
    /// Card A-3c-B, Work 3.5: the thin wrapper over
    /// [`Pool::try_reserve_with_inner`], which broadcasts for a call made
    /// with [`Hold::nothing`] that fails on a marked store.
    ///
    /// # Errors
    /// As [`Pool::try_reserve`].
    pub fn try_reserve_with(
        &self,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<Option<FrameReservation<'_, H, P>>, StoreError> {
        let out = self.try_reserve_with_inner(hold);
        self.after_nothing(hold, out)
    }

    /// [`Pool::try_reserve_with`]'s body (card A-3c-B, Work 3.5's inner
    /// function).
    fn try_reserve_with_inner(
        &self,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<Option<FrameReservation<'_, H, P>>, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        match self.acquire(false, None, hold)? {
            super::acquire::Acquired::Frame(res) => Ok(Some(res)),
            super::acquire::Acquired::None | super::acquire::Acquired::FlipPending => Ok(None),
        }
    }

    /// Make `key`'s page in the reservation's frame (S-STORE §5.4 "The load",
    /// last paragraph; §6.4, §6.8; card A-3a, steps C1–C4), born latched: the
    /// frame is zeroed, given its header (`kind`, the key's id, `epoch`) and
    /// published `Resident` while its creator holds its exclusive latch, so
    /// no other thread reads the new page before [`CreatedPage::release`]
    /// (BUF-BORN-LATCHED). A key that a frame already holds gets no second
    /// frame: `Loading` while it is being loaded, the freed page remade in
    /// its own frame (§4.2), or `Exists` for a live one. A remade page's
    /// frame is already in the table: its creator claims it in the hold that
    /// finds it freed and latches it only afterwards, and until then the
    /// frame stays open to §6.8's stale-name window, in which a stale name
    /// can latch it and read the old, freed bytes.
    ///
    /// Precondition: the caller allocated `key` (an LPID it took under the
    /// free-set lock, §4.2, §5.6; or a MapLeaf whose parent reference it found
    /// null under its MapInner's latch with no frame for it in the table,
    /// §5.6 "Restart"). `create` reads no reference. A frame that holds the
    /// key freed is claimed under the same mutex hold that finds it freed, so
    /// two creations of one freed key never both remake it: the second gets
    /// `Exists`.
    ///
    /// Card A-3c-B, Work 4 and 5: the mark is checked before anything is
    /// touched, again once C2's latch is held, and around each count; every
    /// error is raised (XX000) before the latch, the table mutex or the
    /// reservation is released.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `res` belongs to another pool, the key has
    /// no header id, the key does not admit `kind`, or a count is at
    /// `u64::MAX` (the reservation then returns to the free list by its
    /// drop); [`StoreError::Invalid`], nothing changed, if in a write-back
    /// pool the key is an LPID's whose MapLeaf is not resident (card A-3c,
    /// Work 6.2); [`StoreError::Poisoned`] if a latch or the mutex was poisoned
    /// (if it is the latch of a freed frame this call had claimed, the claim
    /// is first given back and the frame is freed again, card A-3a-F2);
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn create<'p>(
        &'p self,
        res: FrameReservation<'p, H, P>,
        key: PageKey,
        kind: Kind,
        epoch: u32,
    ) -> Result<CreateOutcome<'p, H, P>, StoreError> {
        // Work 5: before anything is touched. A refused call hands its
        // reservation back to the free list by the reservation's drop. The
        // call's one after-check is in C4, once the latch and the count are
        // both held.
        self.poison.check()?;
        // C1.
        if !res.is_of(self) {
            return Err(self.raise_own(StoreError::Invalid(
                "the reservation belongs to another pool".into(),
            )));
        }
        let id = self.own(key.header_id())?;
        if !key.admits(kind) {
            return Err(self.raise_own(StoreError::Invalid(format!(
                "{key:?} cannot be a {kind:?} page (S-STORE §3.1)"
            ))));
        }

        // C2: latch and initialise the reserved frame, out of the table
        // (only a `try_victim`, which backs off from a Reserved frame, can
        // hold its latch, so it never waits). Work 5: what the call
        // acquires is checked again once it is all held, under C4's hold of
        // the table mutex and before the frame is published, and given back
        // on a mark (below).
        let r = res.frame();
        let mut c = self.own(
            self.latch(r)
                .and_then(|l| l.exclusive(self, (NO_KEY, r), || {})),
        )?;
        init_page(&mut c, kind, id, epoch).map_err(|e| self.raise_own(e))?;

        // C3.
        self.fire(HookPoint::CreateReady, key, r);

        // C4. Card A-3c, Work 6.2: a new page is born dirty (C2), and an
        // LPID's takes §4.1's pin on its MapLeaf in the hold that inserts
        // it, which the MapLeaf must be resident for; else nothing changes
        // and the reservation returns to the free list by its drop.
        let fanout = self.dirty_pin_fanout();
        let mut t = self.own(self.lock_table())?;
        let Some(g) = self.own(t.lookup(key))? else {
            let leaf = dirty_pin_target(&t, key, fanout).map_err(|e| self.raise_own(e))?;
            if let Some(lf) = leaf {
                take_dirty_pin(&mut t, lf, r).map_err(|e| self.raise_own(e))?;
            }
            // Work 5's after-check, under the hold and before the frame is
            // published: the §4.1 pin taken above ends again, and the latch
            // and the reservation go back unwrapped.
            if let Err(stopped) = self.poison.check() {
                if let (Some(lf), PageKey::Lpid(x)) = (leaf, key) {
                    let last = end_dirty_pin(&mut t, PageKey::MapLeaf(x / fanout), r, lf)
                        .map_err(|e| self.raise_own(e))?;
                    if last {
                        self.became_unheld(&mut t);
                    }
                }
                drop(t);
                drop(c);
                return Err(stopped);
            }
            t.insert(key, r).map_err(|e| self.raise_own(e))?;
            let m = t.meta_mut(r).map_err(|e| self.raise_own(e))?;
            m.state = FrameState::Resident;
            m.key = Some(key);
            m.pins = 1;
            m.freed = false;
            m.kind = Some(kind);
            m.holds_dirty_pin = leaf.is_some();
            // A user pin sets the clock's bit (card A-3b-0, Work 3).
            m.referenced = true;
            let seen = m.seen();
            drop(t);
            let r = res.consume();
            let pin = Pin::counted(self, r, key, seen);
            let guard = ExclusiveGuard::held(c, self, key, r);
            if let (Some(lf), PageKey::Lpid(x)) = (leaf, key) {
                self.fire(HookPoint::DirtyPinned, PageKey::MapLeaf(x / fanout), lf);
            }
            self.fire(HookPoint::Pinned, key, r);
            return Ok(CreateOutcome::Created(CreatedPage::new(guard, pin)));
        };
        let m = *t.meta(g).map_err(|e| self.raise_own(e))?;
        match m.state {
            FrameState::Loading => {
                drop(t);
                drop(c);
                Ok(CreateOutcome::Loading(res))
            }
            FrameState::Resident if m.freed => {
                // Card A-3c, Work 6.2: the revived page is born dirty too, so
                // §4.1's pin is taken in the hold that claims the frame,
                // before anything changes.
                let leaf = dirty_pin_target(&t, key, fanout).map_err(|e| self.raise_own(e))?;
                if let Some(lf) = leaf {
                    take_dirty_pin(&mut t, lf, g).map_err(|e| self.raise_own(e))?;
                }
                // The pin's count, with Work 5's after-check: on a mark made
                // meanwhile the §4.1 pin ends again and nothing was claimed.
                if let Err(e) = self.raise_count(&mut t, g) {
                    if let (Some(lf), PageKey::Lpid(x)) = (leaf, key) {
                        let last = end_dirty_pin(&mut t, PageKey::MapLeaf(x / fanout), g, lf)
                            .map_err(|er| self.raise_own(er))?;
                        if last {
                            self.became_unheld(&mut t);
                        }
                    }
                    drop(t);
                    drop(c);
                    return Err(e);
                }
                // Claimed in the hold that decided: a second creation of the
                // key now finds the frame live (`Exists`) and never remakes
                // the page over this one's.
                let m = t.meta_mut(g).map_err(|e| self.raise_own(e))?;
                m.freed = false;
                m.kind = Some(kind);
                m.holds_dirty_pin = leaf.is_some();
                // A user pin sets the clock's bit (card A-3b-0, Work 3).
                m.referenced = true;
                let seen = m.seen();
                drop(t);
                let pin = Pin::counted(self, g, key, seen);
                drop(c);
                drop(res);
                self.fire(HookPoint::FreedClaimed, key, g);
                // A freed frame's latch holders hold nothing else: stale-name
                // threads (§6.8) and `try_victim`.
                let made = self
                    .latch(g)
                    .and_then(|l| l.exclusive(self, (key, g), || {}))
                    .and_then(|gc| self.stop_if_marked(gc))
                    .and_then(|mut gc| {
                        init_page(&mut gc, kind, id, epoch)
                            .map(|()| ExclusiveGuard::held(gc, self, key, g))
                    });
                let guard = match made {
                    Ok(guard) => guard,
                    Err(e) => {
                        // Raised first, with the claim's pin and the
                        // reservation still held. The claim is given back
                        // before the error is returned, so before `pin`
                        // drops: the frame is freed again by the table's
                        // mirror, as it still is by its content (card
                        // A-3a-F2), and the §4.1 pin taken with the claim
                        // ends (card A-3c, Work 6.3).
                        let e = self.raise_own(e);
                        let mut t = self.own(self.lock_table())?;
                        if let (Some(lf), PageKey::Lpid(x)) = (leaf, key) {
                            // `DirtyPinned` fires only once the page is
                            // made, so none fired for this pin and none
                            // `DirtyUnpinned` fires for its end. Its end may
                            // be the MapLeaf's last count: an unheld event.
                            let last = end_dirty_pin(&mut t, PageKey::MapLeaf(x / fanout), g, lf)
                                .map_err(|er| self.raise_own(er))?;
                            if last {
                                self.became_unheld(&mut t);
                            }
                        }
                        t.meta_mut(g).map_err(|er| self.raise_own(er))?.freed = true;
                        return Err(e);
                    }
                };
                if let (Some(lf), PageKey::Lpid(x)) = (leaf, key) {
                    self.fire(HookPoint::DirtyPinned, PageKey::MapLeaf(x / fanout), lf);
                }
                self.fire(HookPoint::Pinned, key, g);
                Ok(CreateOutcome::Created(CreatedPage::new(guard, pin)))
            }
            FrameState::Resident => {
                let seen = self.raise_count(&mut t, g)?;
                // A user pin sets the clock's bit (card A-3b-0, Work 3).
                t.meta_mut(g).map_err(|e| self.raise_own(e))?.referenced = true;
                drop(t);
                drop(c);
                let pin = Pin::counted(self, g, key, seen);
                self.fire(HookPoint::Pinned, key, g);
                Ok(CreateOutcome::Exists(pin, res))
            }
            other => Err(self.raise_own(bad_state(g, other, "in the page table"))),
        }
    }

    /// Wait until `key` is not being loaded (S-STORE §5.4: a creation that
    /// finds its page being loaded "waits for that load to end and looks
    /// again, holding no map latch"). Fires `LoadWaiting` before it waits,
    /// holding no mutex (§15's *waiting*, `t_pin_load_race` (f)).
    ///
    /// Precondition: the caller holds no latch that a load of `key` takes
    /// through its [`CurrentRef`] (for an LPID, its MapLeaf's; for a MapLeaf,
    /// its MapInner path's).
    ///
    /// Card A-3c-B, Work 5 and 6: the mark is checked on entry and is in the
    /// wait's predicate, under the table mutex on every wake.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the table mutex was poisoned;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn wait_settled(&self, key: PageKey) -> Result<(), StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let t = self.own(self.lock_table())?;
        let Some(f) = self.own(loading_frame(&t, key))? else {
            return Ok(());
        };
        drop(t);
        self.fire(HookPoint::LoadWaiting, key, f);
        let mut t = self.own(self.lock_table())?;
        // Work 6: the mark is in the predicate, tested under the mutex on
        // every entry into the wait and on every wake, and the park report
        // fires under it, immediately before the wait. The mark is read
        // once per round.
        let mut stopped = self.poison.class().map(StoreError::Stopped);
        while stopped.is_none()
            && loading_frame(&t, key)
                .map_err(|e| self.raise_own(e))?
                .is_some()
        {
            t.park(HookPoint::LoadParked, key, NO_FRAME);
            t = self.wait(t)?;
            stopped = self.poison.class().map(StoreError::Stopped);
        }
        drop(t);
        match stopped {
            Some(stopped) => Err(stopped),
            None => Ok(()),
        }
    }

    /// Take frame `f` as an eviction victim if it is `Resident` with no pin
    /// (S-STORE §5.2: "The evictor takes victims with `try_latch` and never
    /// blocks on a victim"; steps V1–V2). It never blocks.
    ///
    /// Card A-3c-B, Work 5: the mark is checked before the request and again
    /// once the latch is held, since `try_latch` can queue behind a holder
    /// whose release follows the poisoner's mark; a latch granted on a
    /// marked store is released at once and nothing is read under it.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `f` is out of range;
    /// [`StoreError::Poisoned`] if its latch or the mutex was poisoned;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn try_victim(&self, f: FrameId) -> Result<Option<VictimGuard<'_, H, P>>, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        // V1. The request announces itself first (card A-3c, Work 10).
        self.fire_wb(HookPoint::LatchTaking, NO_KEY, f);
        let latch = self.latch(f).map_err(|e| self.raise_own(e))?;
        let Some(c) = self.own(latch.try_exclusive(self, (NO_KEY, f)))? else {
            return Ok(None);
        };
        // V2. (Work 5's after-check is the latch's own, between its grant
        // and the cell.)
        let t = self.own(self.lock_table())?;
        let m = *t.meta(f).map_err(|e| self.raise_own(e))?;
        drop(t);
        match (m.state, m.key) {
            (FrameState::Resident, Some(key)) if m.pins == 0 => {
                Ok(Some(VictimGuard::latched(c, self, key, f)))
            }
            _ => {
                drop(c);
                Ok(None)
            }
        }
    }

    /// `VictimGuard::pin_frame`: raise `f`'s count while its exclusive latch
    /// is held, and fire `Pinned` still holding it. Card A-3c-B: the mark is
    /// checked before and after the count.
    pub(crate) fn pin_latched_victim(
        &self,
        f: FrameId,
        key: PageKey,
    ) -> Result<Pin<'_, H, P>, StoreError> {
        self.poison.check()?;
        let mut t = self.own(self.lock_table())?;
        let seen = self.raise_count(&mut t, f)?;
        drop(t);
        let pin = Pin::counted(self, f, key, seen);
        self.fire(HookPoint::Pinned, key, f);
        Ok(pin)
    }

    /// `VictimGuard::remove_from_table` (steps R1–R2), with the victim's
    /// exclusive latch `content`. Card A-3c-B, Work 4: an error is raised
    /// before the table mutex and the latch are released.
    pub(crate) fn remove_victim<'p>(
        &'p self,
        content: LatchExclusive<'p, H, P>,
        key: PageKey,
        f: FrameId,
    ) -> Result<Removal<'p, H, P>, StoreError> {
        // R1.
        self.fire(HookPoint::RemoveLatched, key, f);
        // R2: only an unpinned, clean frame leaves the table.
        let mut t = self.own(self.lock_table())?;
        let m = *t.meta(f).map_err(|e| self.raise_own(e))?;
        if m.state != FrameState::Resident || m.key != Some(key) {
            let e = self.raise_own(bad_state(f, m.state, "under a victim's latch"));
            drop(t);
            drop(content);
            return Err(e);
        }
        if m.pins == 0 && !content.dirty {
            t.remove(key, f).map_err(|e| self.raise_own(e))?;
            let m = t.meta_mut(f).map_err(|e| self.raise_own(e))?;
            m.state = FrameState::Reserved;
            m.key = None;
            m.freed = false;
            m.kind = None;
            // A `Reserved` frame's reference bit is clear (card A-3b-0,
            // Work 3): a load or a creation into it sets the bit afresh.
            m.referenced = false;
            drop(t);
            drop(content);
            return Ok(Removal::Removed(FrameReservation::reserved(self, f)));
        }
        drop(t);
        drop(content);
        Ok(Removal::Kept)
    }

    /// `mark_written`'s checks and effect (BUF-LEAVE-CLEAN): the page is clean
    /// only if the caller's home is a page slot, the page is not freed, the
    /// home's epoch is the content epoch, the bytes pass §3.3 against the
    /// home and the key's header id, and the key admits their kind. Card
    /// A-3c, Work 6.3: a dirty LPID page's §4.1 pin on its MapLeaf ends here,
    /// under the page's latch (the frame `f` of the guard that calls). Card
    /// A-3c-B: every refusal is raised (XX000) before the page's latch is
    /// released.
    pub(crate) fn mark_written(
        &self,
        c: &mut FrameContent,
        key: PageKey,
        f: FrameId,
        home: Ref,
    ) -> Result<(), StoreError> {
        if self.home_offset(home.slot).is_none() {
            return Err(self.raise_own(StoreError::Invalid(format!(
                "slot {} is never a page home (S-STORE §4.4)",
                home.slot
            ))));
        }
        if c.freed {
            return Err(self.raise_own(StoreError::Invalid(format!(
                "{key:?} was freed and is never written (S-STORE §4.2)"
            ))));
        }
        if home.epoch != c.content_epoch {
            return Err(self.raise_own(StoreError::Invalid(format!(
                "the home's epoch {} is not the content epoch {}",
                home.epoch, c.content_epoch
            ))));
        }
        let id = self.own(key.header_id())?;
        let h = page::verify(&c.bytes, &home, id).map_err(|e| {
            self.raise_own(StoreError::Invalid(format!(
                "the bytes do not match their home (S-STORE §3.3): {e}"
            )))
        })?;
        if !key.admits(h.kind) {
            return Err(self.raise_own(StoreError::Invalid(format!(
                "a {:?} page written for {key:?} (S-STORE §3.1)",
                h.kind
            ))));
        }
        let was_dirty = c.dirty;
        c.dirty = false;
        if was_dirty {
            self.end_dirty_pin_of(key, f)?;
        }
        Ok(())
    }

    /// `mark_freed`'s effect: clean and freed, and the table's mirror set,
    /// under the table mutex taken under the frame's latch. Card A-3c, Work
    /// 6.3: a dirty LPID page's §4.1 pin on its MapLeaf ends here too
    /// (S-STORE §4.2: "the pin its MapLeaf holds for it while it is dirty
    /// ends"). Card A-3c-B: every error is raised (XX000) before the table
    /// mutex is released.
    pub(crate) fn mark_freed(&self, c: &mut FrameContent, f: FrameId) -> Result<(), StoreError> {
        let was_dirty = c.dirty;
        let mut t = self.own(self.lock_table())?;
        let key = t.meta(f).map_err(|e| self.raise_own(e))?.key;
        let mut ended = None;
        if was_dirty
            && let Some(PageKey::Lpid(x)) = key
            && let Some(leaf) = self.dirty_pin_leaf_of(PageKey::Lpid(x))
        {
            let lf = t
                .lookup(leaf)
                .map_err(|e| self.raise_own(e))?
                .ok_or_else(|| {
                    StoreError::Invalid(format!(
                        "LPID {x}'s MapLeaf frame is missing where its §4.1 pin ends (S-STORE §4.1)"
                    ))
                })
                .map_err(|e| self.raise_own(e))?;
            if end_dirty_pin(&mut t, leaf, f, lf).map_err(|e| self.raise_own(e))? {
                self.became_unheld(&mut t);
            }
            ended = Some((leaf, lf));
        }
        let m = t.meta_mut(f).map_err(|e| self.raise_own(e))?;
        c.dirty = false;
        c.freed = true;
        m.freed = true;
        drop(t);
        if let Some((leaf, lf)) = ended {
            self.fire(HookPoint::DirtyUnpinned, leaf, lf);
        }
        Ok(())
    }

    /// `mark_dirty` (card A-3c, Work 6.2 and 6.3): on a freed page `Invalid`
    /// (§4.2: "Nothing mutates a freed page"); on a clean LPID page of a
    /// write-back pool, §4.1's pin is taken from a resident MapLeaf under the
    /// page's latch, before the dirty flag is set, and a cold or missing
    /// MapLeaf fails the transition with nothing changed; then the flag.
    /// Card A-3c-B: each refusal is raised (XX000) while the page's latch,
    /// and where it is held the table mutex, is still held.
    pub(crate) fn mark_dirty_frame(
        &self,
        c: &mut FrameContent,
        key: PageKey,
        f: FrameId,
        epoch: u32,
    ) -> Result<(), StoreError> {
        if c.freed {
            return Err(self.raise_own(StoreError::Invalid(format!(
                "{key:?} was freed and is never mutated again (S-STORE §4.2)"
            ))));
        }
        if self.wb.is_some()
            && !c.dirty
            && let PageKey::Lpid(x) = key
        {
            let fanout = self.dirty_pin_fanout();
            let leaf = PageKey::MapLeaf(x / fanout);
            let lf = {
                let mut t = self.own(self.lock_table())?;
                match self.own(t.lookup(leaf))? {
                    Some(lf) => {
                        take_dirty_pin(&mut t, lf, f).map_err(|e| self.raise_own(e))?;
                        lf
                    }
                    None => {
                        let e = self.raise_own(StoreError::Invalid(format!(
                            "LPID {x}'s MapLeaf {leaf:?} is not resident: its operation pins it \
                             before its first mutation (S-STORE §5.6, R-1-memory §4.4)"
                        )));
                        drop(t);
                        return Err(e);
                    }
                }
            };
            self.fire(HookPoint::DirtyPinned, leaf, lf);
        }
        set_dirty(c, key, epoch).map_err(|e| self.raise_own(e))
    }

    /// The fanout of a write-back pool's map, or 0 in a pool built with
    /// `Pool::new`, which takes no §4.1 pin.
    fn dirty_pin_fanout(&self) -> u64 {
        self.wb.as_ref().map_or(0, |wb| wb.cmap.fanout())
    }

    /// The MapLeaf an LPID page's §4.1 pin is on, for `key` an `Lpid`;
    /// `None` for any other key and in a pool built with `Pool::new`.
    fn dirty_pin_leaf_of(&self, key: PageKey) -> Option<PageKey> {
        match key {
            PageKey::Lpid(x) => self
                .wb
                .as_ref()
                .map(|wb| PageKey::MapLeaf(x / wb.cmap.fanout())),
            PageKey::MapLeaf(_) => None,
        }
    }

    /// End a dirty LPID page's §4.1 pin (Work 6.3): `key` is `Lpid(x)` and
    /// `f` its frame.
    fn end_dirty_pin_of(&self, key: PageKey, f: FrameId) -> Result<(), StoreError> {
        if let Some(leaf) = self.dirty_pin_leaf_of(key) {
            let lf = {
                let mut t = self.own(self.lock_table())?;
                let lf = t.lookup(leaf).map_err(|e| self.raise_own(e))?.ok_or_else(|| {
                    StoreError::Invalid(format!(
                        "{key:?}'s MapLeaf frame is missing where its §4.1 pin ends (S-STORE §4.1)"
                    ))
                }).map_err(|e| self.raise_own(e))?;
                if end_dirty_pin(&mut t, leaf, f, lf).map_err(|e| self.raise_own(e))? {
                    self.became_unheld(&mut t);
                }
                lf
            };
            self.fire(HookPoint::DirtyUnpinned, leaf, lf);
        }
        Ok(())
    }

    /// The frames by state and the counters (S-STORE §5.1, §5.2, §5.4; each
    /// diagnostic takes the table mutex briefly; the answer may be stale once
    /// returned). Card A-3b-0, Work 7 adds the eviction count, the clock's
    /// position and the acquisitions waiting for an unpin: table-only reads.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if the free list's length is not the number of
    /// `Free` frames (an engine invariant violation), or the pool has no
    /// frame; [`StoreError::Poisoned`] if the mutex was poisoned. Card
    /// A-3c-B: each is raised (XX000 marks), though the report itself is not
    /// checked against the mark (Work 5).
    pub fn stats(&self) -> Result<PoolStats, StoreError> {
        let t = self.own(self.lock_table())?;
        let mut s = PoolStats {
            frames: 0,
            free: 0,
            reserved: 0,
            loading: 0,
            resident: 0,
            orphan: 0,
            reads: t.reads,
            buckets: u32::try_from(t.bucket_count()).unwrap_or(u32::MAX),
            evictions: t.evictions,
            clock_hand: self.own(t.clock_hand())?,
            unpin_waiters: t.unpin_waiters,
        };
        for m in t.metas() {
            s.frames = s.frames.saturating_add(1);
            let n = match m.state {
                FrameState::Free => &mut s.free,
                FrameState::Reserved => &mut s.reserved,
                FrameState::Loading => &mut s.loading,
                FrameState::Resident => &mut s.resident,
                FrameState::Orphan => &mut s.orphan,
            };
            *n = n.saturating_add(1);
        }
        if s.free != t.free_len() {
            let e = self.raise_own(StoreError::Invalid(format!(
                "{} frames are Free but the free list holds {}",
                s.free,
                t.free_len()
            )));
            drop(t);
            return Err(e);
        }
        Ok(s)
    }

    /// Frame `f`'s bookkeeping (§5.1, §5.2), a table-only read.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `f` is out of range.
    pub fn frame_info(&self, f: FrameId) -> Result<FrameInfo, StoreError> {
        let t = self.own(self.lock_table())?;
        let m = *self.own(t.meta(f))?;
        Ok(FrameInfo {
            state: m.state,
            key: m.key,
            pins: m.pins,
            freed: m.freed,
            referenced: m.referenced,
        })
    }

    /// The frame the page table holds for `key`, if any: a lookup, no pin
    /// (§5.1).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if the table's chain is broken.
    pub fn frame_of(&self, key: PageKey) -> Result<Option<FrameId>, StoreError> {
        self.own(self.own(self.lock_table())?.lookup(key))
    }

    /// [`Pool::write_guard`]'s copy decision, W2 (card A-3c-C-B, Work 5, as
    /// card A-7a's Work 1 gives it the epoch; S-STORE §5.6 "When it copies":
    /// "It copies only if the frame's content epoch `< e`, **and** that
    /// content is not yet at a slot the image map references (the page is
    /// dirty with respect to image `k`)"): the table, with `e` given, the
    /// caller's gate-hold epoch. Called holding `g`, the page's exclusive
    /// latch, so the content epoch, the dirty flag and the take it reads
    /// change under no other thread:
    /// - `false` if the frame's content epoch is `e`: nothing to copy;
    /// - [`StoreError::Internal`] if it is above `e`: engine damage;
    /// - an LPID page: whether it is dirty, since a dirty page's content is
    ///   at no slot the image map references;
    /// - a MapLeaf: whether it is dirty with content of epoch `e − 1` that the
    ///   map phase has not taken for image `e − 1`
    ///   ([`super::imagelist::ImageList::taken`]), read under the page's
    ///   latch. A clean one needs no copy (card A-7b-F1): its content is at
    ///   its home, or at the slot the list records for it, and a write that
    ///   moves the home keeps the old one for the map phase
    ///   ([`super::cmap::InnerBody::kept`]). So a copy, and with it a claim's
    ///   record, is only ever of a page that was dirty at the flip, and the
    ///   image-record list holds at most `F` records (§5.7).
    ///
    /// Tests `taken_rules` (`tests/ck_map.rs`),
    /// `copy_predicate_table` (`tests/ck_unit.rs`), `touch_check_table`
    /// (`tests/wb_unit.rs`); mutants TAKEN-NEVER, COPY-CLEAN-MAPLEAF,
    /// COPY-PREDICATE-CLEAN-LPID, COPY-ALWAYS, COPY-SECOND.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] for a content epoch above `e`, raised;
    /// [`StoreError::Poisoned`] if the list's mutex was poisoned, raised.
    pub(crate) fn needs_copy(
        &self,
        g: &ExclusiveGuard<'_, H, P>,
        e: u32,
    ) -> Result<bool, StoreError> {
        let ce = g.content_epoch();
        if ce == e {
            return Ok(false);
        }
        if ce > e {
            return Err(self.raise_own(StoreError::Internal(format!(
                "a page's content epoch {ce} is above the current epoch {e}"
            ))));
        }
        Ok(match g.key() {
            PageKey::Lpid(_) => g.is_dirty(),
            // A clean one's content is at its home or in the list.
            PageKey::MapLeaf(i) => {
                g.is_dirty()
                    && e.checked_sub(1) == Some(ce)
                    && !self.writeback()?.list.taken(&self.poison, i, ce)?
            }
        })
    }

    /// [`Pool::write_guard`]'s copy decision (W2), which S3's first touch
    /// asks too (card A-3c-C-B, Work 5; §15 S3: "`write_guard`'s first
    /// touch, copy and install, which call the reserve's draw and claim").
    /// Called holding `g`, the page's exclusive latch, it reads `e` from the
    /// gate and asks [`Pool::needs_copy`], whose doc states the answers. The
    /// store's own mutations go through [`Pool::write_guard`], which takes
    /// the caller's gate-hold epoch. Its callers make no flip race with it
    /// (card A-3c-C-B, Notes OP-B3): `e` is read with the gate not held; the
    /// take is read under the page's latch, as `write_guard` reads it.
    ///
    /// # Errors
    ///
    /// As [`Pool::needs_copy`].
    pub fn needs_epoch_copy(&self, g: &ExclusiveGuard<'_, H, P>) -> Result<bool, StoreError> {
        let e = self.epoch()?;
        self.needs_copy(g, e)
    }

    /// `write_guard(frame)`, "the only way to mutate a page" (card A-7a;
    /// S-STORE §5.6; R-1-memory §4.3; the module doc of `buf`'s
    /// BUF-COPY-ON-WRITE). Called holding `g`, the page's exclusive latch,
    /// under a gate hold whose epoch is `e`, as [`Pool::mark_dirty_frame`]
    /// and `set_entry_locked` take it, before the caller changes a byte. In
    /// order:
    /// - **W2, the decision** (§5.6 "When it copies": "It copies only if the
    ///   frame's content epoch `< e`, **and** that content is not yet at a
    ///   slot the image map references (the page is dirty with respect to
    ///   image `k`)"): [`Pool::needs_copy`], the table of
    ///   [`Pool::needs_epoch_copy`] with `e` given.
    /// - **W3, the copy step**, only where W2 answers `true`, and the only
    ///   step that draws or claims (R-1-memory §4.3 item 2: "`write_guard`
    ///   draws or claims only in its copy step"): "it first copies the bytes
    ///   into an **epoch-copy frame**", one of the reserve's through
    ///   [`Pool::reserve_acquire`], the draw then the claim, neither
    ///   blocking; and "The copy's install is under the latch of the page it
    ///   preserves", which the caller holds: the frame is installed as the
    ///   page's epoch copy at the content epoch it preserves, under the key
    ///   the image-record list gives the page, `Lpid(x)` or `map(0, i)` for
    ///   MapLeaf `i`. W3 takes no map latch and calls no `write_guard`
    ///   (§5.6 "Reserve"), and [`super::reserve::ReserveFrame::install`]
    ///   releases the reserve frame's latch before it answers, so after W3
    ///   the thread holds no reserve latch: the claim depth is 1.
    /// - **W4, the mark** (§5.6 "After the call, the frame's content epoch
    ///   is `e`"): [`ExclusiveGuard::mark_dirty`] at `e`, which on a clean
    ///   LPID page takes §4.1's pin as it always did.
    ///
    /// It makes no mark check of its own: the latch, gate and pin
    /// acquisitions that led here checked it (§9.2 item 2), and the draw
    /// (DR1), the claim (K1) and the claim's write check it again. So on a
    /// page that needs no copy it makes exactly the sync-layer operations
    /// the call it replaces, `mark_dirty`, made.
    ///
    /// # Errors
    ///
    /// W2's [`StoreError::Internal`] (XX000, marks anywhere); W3's, raised by
    /// the reserve with [`Context::Operation`] before the reserve latch is
    /// released (a claim's failed write, 58030; an install's refusal);
    /// W4's [`StoreError::Invalid`] on a freed page. Each is raised while the
    /// caller still holds `g`, so before the page's latch is released (§9.2
    /// item 1). A page whose copy step failed is left as it was.
    ///
    /// Tests `wg_first_touch_copies_and_marks`,
    /// `wg_claim_error_marks_under_latch` (`tests/ck_reserve.rs`); mutants
    /// COPY-SKIPPED, COPY-ALWAYS, COPY-SECOND, WG-COPY-KEY-WRONG,
    /// WG-COPY-EPOCH-WRONG, WG-NO-MARK, CLAIM-DEPTH-TWO, CLAIM-ENV-UNRAISED.
    pub fn write_guard(&self, g: &mut ExclusiveGuard<'_, H, P>, e: u32) -> Result<(), StoreError> {
        // W2.
        if self.needs_copy(g, e)? {
            // W3: the page's key as its copy is indexed, and the epoch the
            // copy preserves, read under the page's latch before a byte
            // changes (`page_of`'s mapping, read backwards).
            let key = match g.key() {
                PageKey::Lpid(x) => ImageKey::Lpid(x),
                PageKey::MapLeaf(i) => ImageKey::map(0, i),
            };
            let ce = g.content_epoch();
            let mut rf = self.reserve_acquire()?;
            rf.bytes_mut().copy_from_slice(g);
            rf.install(key, ce)?;
        }
        // W4.
        g.mark_dirty(e)
    }

    /// The page-table bucket `key` lands in: its hash masked by the bucket
    /// count less one (§5.1, §5.7). No lock: the bucket count never changes.
    pub fn bucket_of(&self, key: PageKey) -> u32 {
        bucket_index(key, self.bucket_mask)
    }

    /// The memory a pool of `cfg` holds, computed from `cfg` alone, without
    /// allocating (R-1-memory §2.4 M1: R-1 charges it before it calls
    /// [`Pool::new`]).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] for a configuration [`Pool::new`] refuses, or
    /// a size past `u64`.
    ///
    /// Card A-3b (Work 6): each frame latch's waiter queue is counted too,
    /// one byte per thread that can wait on a frame, `cfg.callers` and the
    /// store's own pinning threads; the sum of the queues [`Pool::footprint`]
    /// measures is the other, independent computation of it.
    pub fn bytes_for(cfg: PoolConfig) -> Result<PoolFootprint, StoreError> {
        let s = sizes(cfg)?;
        let past = || StoreError::Invalid("pool footprint past u64".into());
        let frames = u64::from(s.frames);
        let per_frame =
            u64::try_from(size_of::<FrameLatch>() + size_of::<FrameMeta>()).map_err(|_| past())?;
        let head = u64::try_from(size_of::<Option<FrameId>>()).map_err(|_| past())?;
        let id = u64::try_from(size_of::<FrameId>()).map_err(|_| past())?;
        let page_bytes = frames
            .checked_mul(u64::from(s.page_size))
            .ok_or_else(past)?;
        let queues = u64::from(cfg.callers)
            .checked_add(u64::from(OWN_PINNING_THREADS))
            .and_then(|threads| frames.checked_mul(threads))
            .ok_or_else(past)?;
        let frame_bytes = frames
            .checked_mul(per_frame)
            .and_then(|b| b.checked_add(queues))
            .ok_or_else(past)?;
        let table_bytes = u64::from(s.buckets)
            .checked_mul(head)
            .and_then(|b| frames.checked_mul(id).and_then(|f| b.checked_add(f)))
            .ok_or_else(past)?;
        Ok(PoolFootprint {
            page_bytes,
            frame_bytes,
            table_bytes,
        })
    }

    /// The memory this pool holds, measured from its allocations' lengths:
    /// the page buffers' lengths (read under each frame's latch shared, in
    /// turn, so call it holding no latch), the latches and metadata, the
    /// buckets and the free stack, and, card A-3b (Work 6), each frame
    /// latch's waiter queue at the length it was allocated with. Independent
    /// of [`Pool::bytes_for`]'s arithmetic, which it must equal (R-1-memory
    /// §4.1, §8).
    ///
    /// The latches' size is taken at [`StdPrimitives`], the production
    /// backend, whatever backend `P` this pool runs on (card A-3b, Work 6),
    /// as [`Pool::bytes_for`]'s and `o_frame`'s are, so the two computations
    /// agree on every backend. The table's three lengths were taken as the
    /// allocations were made (boxed slices, which never change length), so
    /// this takes the table mutex for nothing (card A-3b, Work 5): a panic
    /// may have poisoned it.
    pub fn footprint(&self) -> PoolFootprint {
        let page_bytes = self.latches.iter().fold(0u64, |sum, l| {
            sum.saturating_add(wide(l.page_len(self, self.page_len)))
        });
        let latches = wide(self.latches.len());
        let queues = self
            .latches
            .iter()
            .fold(0u64, |sum, l| sum.saturating_add(u64::from(l.capacity())));
        let lens = self.table_lens;
        let times = |n: u64, size: usize| n.saturating_mul(wide(size));
        PoolFootprint {
            page_bytes,
            frame_bytes: times(latches, size_of::<FrameLatch>())
                .saturating_add(times(lens.metas, size_of::<FrameMeta>()))
                .saturating_add(queues),
            table_bytes: times(lens.buckets, size_of::<Option<FrameId>>())
                .saturating_add(times(lens.free, size_of::<FrameId>())),
        }
    }

    /// Install the probe (card A-4c; `test-hooks` only; S-STORE §15 I-LATCH:
    /// the latch-scope tracker). It is called on the acting thread at every
    /// point a hook is, and at the twelve points only a probe sees, some of
    /// them under a latch or a mutex. It adds no scheduling point, so it must
    /// make no pool call and use nothing of the sync layer. Set once, before
    /// the pool is shared; a second call changes nothing.
    #[cfg(feature = "test-hooks")]
    pub fn set_probe(&self, probe: Hook) {
        let _ = self.probe.set(probe);
    }

    /// Install or remove the test hook (`test-hooks` only; S-STORE §15's
    /// hook-placed interleavings).
    #[cfg(feature = "test-hooks")]
    pub fn set_hook(&self, hook: Option<Hook>) {
        // The hook's mutex cannot be poisoned, since nothing under it can
        // panic; were it, nothing is installed (card A-3b, Work 5).
        if let Ok(mut slot) = self.hook.lock() {
            *slot = hook;
        }
    }

    /// Set a `Resident` or `Reserved` frame's pin count to `n`: fault injection
    /// for a count no caller can reach (§5.3's counts; tests
    /// `pin_count_overflow` and, card A-4c-F1, `drop_marks_reach`;
    /// `test-hooks` only).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if `f` is out of range or in another state.
    #[cfg(feature = "test-hooks")]
    pub fn force_pins(&self, f: FrameId, n: u64) -> Result<(), StoreError> {
        let mut t = self.own(self.lock_table())?;
        let m = self.own(t.meta_mut(f))?;
        if !matches!(m.state, FrameState::Resident | FrameState::Reserved) {
            let e = self.raise_own(bad_state(
                f,
                m.state,
                "where force_pins needs Resident or Reserved",
            ));
            drop(t);
            return Err(e);
        }
        m.pins = n;
        Ok(())
    }

    /// Lower the pool's height bound to `h` (card A-4a-B, Work 2;
    /// `test-hooks` only): S-STORE §15 "Stand-ins", S3's last case, "the
    /// open's height bound `H`, lowered by a test-only call as an open with a
    /// smaller pool sets it (R-1-memory §4.5)", which `t_height_bound` (b)
    /// names. From now on [`Pool::height_bound`] answers `h`, the bound the
    /// tree checks, while [`Pool::sizing`] keeps reporting the open's own
    /// numbers (R-1-memory §8's report).
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] unless `1 ≤ h ≤ sizing().height`, so a test
    /// may lower the bound and not raise it past the pool's own, raised
    /// through [`Pool::fail_stop`]: XX000, the mark and then the broadcast.
    #[cfg(feature = "test-hooks")]
    pub fn lower_height_bound_for_tests(&self, h: u32) -> Result<(), StoreError> {
        if !(1..=self.sizing.height).contains(&h) {
            let own = self.sizing.height;
            let err = StoreError::Invalid(format!(
                "the height bound {h} is outside 1..={own}, the pool's own (R-1-memory §4.2: a \
                 test build may lower H_min, not raise it)"
            ));
            return Err(self.fail_stop(err, ()));
        }
        self.height_override.store(u64::from(h));
        Ok(())
    }

    /// Whether the table mutex is free (`try_lock` would not block): what a
    /// test checks while another thread is paused mid-load (test
    /// `independent_loads`; `test-hooks` only; S-STORE §4.2's leaf-lock rank).
    #[cfg(feature = "test-hooks")]
    pub fn table_free(&self) -> bool {
        // The sync layer's try (card A-3b, Work 5), read as `std::sync`'s was
        // at card A-3a: a held mutex answers false, a poisoned one true.
        match self.table.try_lock() {
            Ok(Some(_)) | Err(StoreError::Poisoned(_)) => true,
            Ok(None) | Err(_) => false,
        }
    }
}

/// Work 6.2's target (card A-3c): for an LPID key of a write-back pool
/// (`fanout > 0`), the resident frame of its MapLeaf, which the dirty
/// transition takes §4.1's pin from; `Invalid` if the MapLeaf is not
/// resident, so the transition fails with nothing changed; `None` for any
/// other key or pool. Called with the table mutex held.
fn dirty_pin_target(t: &Table, key: PageKey, fanout: u64) -> Result<Option<FrameId>, StoreError> {
    match key {
        PageKey::Lpid(x) if fanout != 0 => {
            let leaf = PageKey::MapLeaf(x / fanout);
            t.lookup(leaf)?.map(Some).ok_or_else(|| {
                StoreError::Invalid(format!(
                    "LPID {x}'s MapLeaf is not resident; its operation pins it before its first \
                     mutation (S-STORE §5.6, R-1-memory §4.4)"
                ))
            })
        }
        _ => Ok(None),
    }
}

/// Work 6.2's effect, under the table mutex: the MapLeaf frame `lf` takes one
/// §4.1 pin for the LPID page's frame `f`, which now holds it.
fn take_dirty_pin(t: &mut Table, lf: FrameId, f: FrameId) -> Result<(), StoreError> {
    let overflow = || StoreError::Invalid("a §4.1 pin count passed u64::MAX".into());
    let lm = t.meta_mut(lf)?;
    lm.pins = lm.pins.checked_add(1).ok_or_else(overflow)?;
    lm.dirty_pins = lm.dirty_pins.checked_add(1).ok_or_else(overflow)?;
    t.meta_mut(f)?.holds_dirty_pin = true;
    Ok(())
}

/// Work 6.3's effect, under the table mutex: the LPID page's frame `f` ends
/// its §4.1 pin on the MapLeaf frame `lf`. A frame that holds no such pin,
/// or a MapLeaf with none left, is an engine bookkeeping error (§9.2).
///
/// Answers whether that was the MapLeaf's last count, so that the caller,
/// still under the table mutex, counts the unheld event (U1–U4's second
/// half, [`Pool::became_unheld`]): an acquisition waiting at A7 for an unpin
/// must be woken when a MapLeaf whose last dirty page left the pool becomes
/// a victim, or it sleeps beside a clean unpinned frame (card A-3c, Work
/// 6.3; A-3b-0's A7).
#[must_use = "a last count is an unheld event the caller must count"]
fn end_dirty_pin(
    t: &mut Table,
    leaf: PageKey,
    f: FrameId,
    lf: FrameId,
) -> Result<bool, StoreError> {
    if !t.meta(f)?.holds_dirty_pin {
        return Err(StoreError::Invalid(format!(
            "frame {} is dirty under {leaf:?} but holds no §4.1 pin (S-STORE §4.1)",
            f.0
        )));
    }
    if t.meta(lf)?.dirty_pins == 0 {
        return Err(StoreError::Invalid(format!(
            "MapLeaf frame {} has no §4.1 pin to end for frame {} (S-STORE §4.1)",
            lf.0, f.0
        )));
    }
    let left = t.lower(lf)?;
    let lm = t.meta_mut(lf)?;
    lm.dirty_pins -= 1;
    t.meta_mut(f)?.holds_dirty_pin = false;
    Ok(left == 0)
}

/// The frame loading `key`, if the table holds it `Loading`.
fn loading_frame(t: &Table, key: PageKey) -> Result<Option<FrameId>, StoreError> {
    match t.lookup(key)? {
        Some(f) if t.meta(f)?.state == FrameState::Loading => Ok(Some(f)),
        _ => Ok(None),
    }
}

impl<H: File, P: Primitives> fmt::Debug for PinOutcome<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PinOutcome::Pinned(p) => f.debug_tuple("Pinned").field(p).finish(),
            PinOutcome::Unmapped => f.write_str("Unmapped"),
        }
    }
}

impl<H: File, P: Primitives> fmt::Debug for CreateOutcome<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CreateOutcome::Created(c) => f.debug_tuple("Created").field(c).finish(),
            CreateOutcome::Exists(p, r) => f.debug_tuple("Exists").field(p).field(r).finish(),
            CreateOutcome::Loading(r) => f.debug_tuple("Loading").field(r).finish(),
        }
    }
}

impl<H: File, P: Primitives> fmt::Debug for Pool<H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("frames", &self.latches.len())
            .field("page_size", &self.page_size)
            .finish_non_exhaustive()
    }
}
