//! Frames, their states, their latches and the handles callers hold on
//! them (S-STORE §5.1, §5.3; card A-3a, Work 7).
//!
//! Invariants owned here:
//! - **Guards cannot outlive their pin** (§5.3 "No latch escapes a call"):
//!   a [`SharedGuard`] or [`ExclusiveGuard`] borrows the [`Pin`] it came
//!   from, so the frame stays `Resident` under the pin's key while any guard
//!   on it lives (BUF-PINNED-STAYS).
//! - **A pin is counted** (BUF-PINNED-STAYS): a [`Pin`] exists only for a
//!   count raised under the table mutex, and its `Drop` lowers that count
//!   under the mutex, even a poisoned one, and never panics.
//! - **A frame is held while a pin counts on it** (card A-3b-0, Work 4): a
//!   [`Pin`]'s last count (U1) and a dropped [`FrameReservation`] (U2) are two
//!   of the four transitions that make a held frame unheld; each counts the
//!   event and wakes the acquisitions waiting for an unpin, still under the
//!   table mutex. Test `unpin_wait_then_served`. Mutant
//!   UNHELD-NO-BUMP-UNPIN is caught by hang since A6′
//!   (`acquire_vs_acquire`, `unpin_wait_then_served`; re-gate ruling A-3b-0
//!   (a)) and by assertion (`own_pass_rechecks`).
//! - **Clean only by a write or a free** (BUF-LEAVE-CLEAN): the dirty flag is
//!   cleared only by `mark_written`, whose four checks are §3.3's against
//!   the home its caller wrote, or by `mark_freed`; a freed page is never
//!   marked dirty again (§4.2: "Nothing mutates a freed page").
//! - **§4.1's pin follows the page's dirtiness** (card A-3c, Work 6.2 and
//!   6.3; S-STORE §4.1 "Residency"; R-1-memory §4.4: "§4.1's pins end when a
//!   MapLeaf's last dirty page leaves the pool"): in a write-back pool an
//!   LPID page's `mark_dirty` on a clean page takes the pin from a resident
//!   MapLeaf before the flag is set, and `mark_written` and `mark_freed` end
//!   it; a pool built with `Pool::new` takes none. Tests `mappin_residency`,
//!   `dirty_needs_resident_mapleaf`, `pin_hook_kinds`, `t_pool_floor_scattered`;
//!   mutants MAPPIN-KEPT, WB-MAPPIN-NOT-TAKEN, WB-DIRTY-COLD-IGNORED.
//! - **Every frame-latch request announces itself** (card A-3c, Work 10):
//!   the four `Pin` methods and `try_victim` fire `LatchTaking` first, in a
//!   write-back pool, holding what the caller holds.
//! - **The frame latch is task-fair, and on the store's sync layer**
//!   (§5.3 "Fair latches"; card A-3b, Work 4): a [`FrameLatch`] is card
//!   A-4c0's [`Latch`] with bypass bound [`FRAME_LATCH_BOUND`] and a fixed
//!   waiter queue, over the backend `P`, beside the frame's content in a
//!   [`RwCell`]. Every lock, wait, wake-up and atomic of a frame's latch is
//!   the sync layer's, so the interleaving harness runs the latch's own code
//!   (§15), and `std::sync::RwLock` is gone from `buf`.
//! - **A cell is never waited on** (the sync layer's F7): each of the
//!   latch's four methods takes the content cell only under a latch grant,
//!   which makes the try succeed; a busy cell under a grant is an engine
//!   invariant violation and returns `Invalid`. Each guard declares the
//!   cell's borrow before the latch's guard, so the cell is released first:
//!   released the other way round, a writer granted at the release instant
//!   could find the cell still read-held (mutant CELL-RELEASE-ORDER; test
//!   `harness_cell_handoff`). No store path names `std::sync` here but
//!   `Arc` (card A-3b, Limit 3).
//! - **A reservation returns its frame** (BUF-FIXED): a [`FrameReservation`]
//!   not consumed by the table returns its frame to the free list when it
//!   is dropped (mutant RESERVATION-LEAK).
//! - **A held frame latch marks first when its thread panics** (card
//!   A-3c-B, Work 7; S-STORE §9.2: "the panicking thread makes the mark
//!   before it releases any latch, pin or the gate it holds"). Every hold of
//!   a frame latch is a [`LatchShared`] or a [`LatchExclusive`], whichever
//!   guard owns it ([`SharedGuard`], [`ExclusiveGuard`], [`VictimGuard`],
//!   [`CreatedPage`], [`HeldPage`], or the pool's own in a load, a creation
//!   and `try_victim`), and each begins with a `MarkOnDrop` and ends with a
//!   `BroadcastOnDrop`: unwinding marks, then releases the cell and the
//!   latch, then broadcasts (§9.2 item 4). A [`Pin`] and a
//!   [`FrameReservation`] do the same in their own `Drop`. Tests
//!   `t_poison_before_unlatch_panic`, `t_poison_before_unlatch_mutex`; mutant
//!   PANIC-UNPOISONED.
//! - **Every latch acquisition checks the mark before and after** (card
//!   A-3c-B, Work 5; §9.2 item 2: "Every latch acquisition ... checks the
//!   mark"). The after-check is what turns away a reader that was queued on
//!   a latch when the mark was made: its grant comes after the poisoner's
//!   release (§9.2 item 1), and the check stops it before it reads a byte.
//!   Test `t_poison_before_unlatch_invariant`; mutant
//!   LATCH-NO-POSTGRANT-CHECK. The blocking requests go through
//!   [`Latch::latch_with`], so a hook reports the queueing (Work 9.1).
//! - **Every wait for a frame latch ends on the mark** (card A-4c; §9.2 items
//!   3 and 4): the mark is in the wait's predicate, under the latch's internal
//!   mutex, and [`Pool::broadcast`] reaches every frame latch's queue. Tests
//!   `poison_wait_latch`, `t_poison_wakeup_race_latch`; mutants
//!   WAIT-NO-MARK-LATCH, BROADCAST-SKIPS-LATCH, BROADCAST-FIRST-LATCH.

use core::fmt;
use core::mem::ManuallyDrop;
use core::ops::{Deref, DerefMut};

use nucleus_env::File;

use super::key::PageKey;
use super::pool::{BroadcastOnDrop, HookPoint, MarkOnDrop, Pool, ProbeOnDrop};
use super::sync::StdPrimitives;
use super::table::Seen;
use super::wb::{NO_FRAME, NO_KEY};
use crate::latch::{Latch, LatchGuard, Mode, TryLatch};
use crate::meta::Ref;
use crate::poison::{self, ENGINE_INVARIANT};
use crate::store::StoreError;
use crate::sync::{Primitives, RwCell, RwCellReadGuard, RwCellWriteGuard};

/// The bypass bound `K` of every frame latch (card A-3b; S-STORE §5.3: "A-3b
/// pins `K`").
///
/// A waiter is overtaken by at most this many later requests. It is 1, the
/// smallest bound that lets a running request take a freed latch while the
/// queue's head wakes, which strict FIFO handoff cannot (§5.3: it "convoys
/// on a write-hot root"). It also keeps the fairness bound's bypass term,
/// and so a pending flip's delay (§5.3 "The fairness bound", §5.6), the
/// smallest of any `K ≥ 1`. The measurements of A-5, A-7e and E7 can raise
/// it, since every latch takes it at construction. Tests
/// `frame_latch_pinned` (the pin), `t_root_latch_fair_*`; mutant
/// FRAME-BOUND-ZERO.
pub const FRAME_LATCH_BOUND: u32 = 1;

/// A frame's index in its pool, `0 ≤ id < frames` (S-STORE §5.1: "A fixed
/// array of `F` frames"; card A-3a).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FrameId(pub u32);

/// A frame's state (S-STORE §5.1, §5.4; card A-3a, Work 7). The five states
/// partition the pool's
/// frames (BUF-FIXED), and a frame is in the page table exactly when it is
/// `Loading` or `Resident` (BUF-ONE-FRAME). Deliberately not
/// `#[non_exhaustive]`: the tests match it exhaustively, so a state added
/// later fails to compile there until they name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameState {
    /// On the free list (§5.1), in no reservation and not in the page table.
    Free,
    /// Owned by a [`FrameReservation`]: off the free list and not in the page
    /// table (a pin's miss path holds one between its steps P3 and P4; a
    /// split holds one for each page it will create, §6.4).
    Reserved,
    /// In the page table under its key, being loaded (S-STORE §5.4 "The
    /// load"): its one loader holds a count on it and fills it; pins that
    /// found it hold counts while they wait. A page being loaded is not
    /// resident.
    Loading,
    /// In the page table under its key, its content valid: loaded and
    /// checked (§3.3), or created and initialised under its creator's latch.
    Resident,
    /// Out of the page table: a load that failed, or found the key unmapped,
    /// removed it while waiters still held counts; it keeps the key it was
    /// loading and becomes `Free` when the last waiter drops its count (§5.4:
    /// a pin never takes a frame whose load failed).
    Orphan,
}

/// A frame's content, guarded by its latch (S-STORE §5.1: "Holds the page
/// bytes, … a dirty flag, … and the content epoch").
#[derive(Debug)]
pub(crate) struct FrameContent {
    /// The page bytes, `page_size` long, allocated once by `Pool::new`.
    pub(crate) bytes: Box<[u8]>,
    /// Whether the bytes differ from the page's home (or the page has none).
    pub(crate) dirty: bool,
    /// Whether the page was freed (§4.2): never written again, and never
    /// mutated until a creation of its key remakes it in this frame.
    pub(crate) freed: bool,
    /// The content epoch (§1), low 32 bits, as the header and the map entry
    /// hold it. Card A-3a stores it and compares it with nothing but
    /// `mark_written`'s reference; card A-7a's [`Pool::write_guard`] (§5.6)
    /// decides the rest.
    pub(crate) content_epoch: u32,
}

/// A frame's latch (S-STORE §5.3 "Fair latches"; card A-3b, Work 4): card
/// A-4c0's task-fair [`Latch`] over the backend `P`, with bypass bound
/// [`FRAME_LATCH_BOUND`] and room for every thread the pool counts, beside
/// the frame's content in a [`RwCell`]. Its four methods are card A-3a's,
/// so no caller changed when the inside did. Card A-3c-B: each takes the
/// pool the latch belongs to, for the panic protocol of the hold it grants.
///
/// Invariants owned here:
/// - The latch excludes; the cell excludes nothing by itself and is never
///   waited on (F7): a method takes the cell only under the latch's grant.
/// - [`LatchShared`] and [`LatchExclusive`] declare the cell's borrow before
///   the latch's guard, so a guard that drops releases the cell first.
pub(crate) struct FrameLatch<P: Primitives = StdPrimitives> {
    content: RwCell<P, FrameContent>,
    latch: Latch<P>,
}

/// A held shared latch on a frame's content (card A-3b): the cell's shared
/// borrow, then the latch's guard. The fields drop in declaration order, so
/// the cell is released before the latch; [`LatchShared::release`] keeps the
/// same order. Card A-3c-B, Work 7: a `MarkOnDrop` comes first and a
/// `BroadcastOnDrop` last, so a panicking thread marks, releases, and
/// broadcasts.
pub(crate) struct LatchShared<'a, H: File, P: Primitives = StdPrimitives> {
    /// Marks first when the thread is panicking.
    _mark: MarkOnDrop<'a, H, P>,
    content: RwCellReadGuard<'a, P, FrameContent>,
    latch: LatchGuard<'a, P>,
    /// Reports the release to the latch-scope tracker (card A-4c).
    _probe: ProbeOnDrop<'a, H, P>,
    /// Broadcasts last when the thread is panicking.
    _bcast: BroadcastOnDrop<'a, H, P>,
}

/// A held exclusive latch on a frame's content (card A-3b): the cell's
/// exclusive borrow, then the latch's guard, dropped in that order, between
/// the two halves of the panic protocol (card A-3c-B, Work 7).
pub(crate) struct LatchExclusive<'a, H: File, P: Primitives = StdPrimitives> {
    /// Marks first when the thread is panicking.
    _mark: MarkOnDrop<'a, H, P>,
    content: RwCellWriteGuard<'a, P, FrameContent>,
    latch: LatchGuard<'a, P>,
    /// Reports the release to the latch-scope tracker (card A-4c).
    _probe: ProbeOnDrop<'a, H, P>,
    /// Broadcasts last when the thread is panicking.
    _bcast: BroadcastOnDrop<'a, H, P>,
}

impl<H: File, P: Primitives> Deref for LatchShared<'_, H, P> {
    type Target = FrameContent;

    fn deref(&self) -> &FrameContent {
        &self.content
    }
}

impl<H: File, P: Primitives> Deref for LatchExclusive<'_, H, P> {
    type Target = FrameContent;

    fn deref(&self) -> &FrameContent {
        &self.content
    }
}

impl<H: File, P: Primitives> DerefMut for LatchExclusive<'_, H, P> {
    fn deref_mut(&mut self) -> &mut FrameContent {
        &mut self.content
    }
}

macro_rules! held_latch {
    ($guard:ident) => {
        impl<H: File, P: Primitives> $guard<'_, H, P> {
            /// The hold's stamps (the latch's W2): its arrival's and its
            /// grant's.
            pub(crate) fn stamps(&self) -> (u64, u64) {
                self.latch.stamps()
            }

            /// Release the hold: the cell's borrow first, then the latch, so
            /// a writer granted at the release instant finds the cell free.
            /// Returns the latch's release stamp. The two halves of the
            /// panic protocol go with the hold unwound (card A-3c-B): a
            /// thread that releases by this call is not panicking.
            ///
            /// # Errors
            ///
            /// [`StoreError::Poisoned`] if the latch's internal mutex is
            /// poisoned, in which case the latch is not released.
            pub(crate) fn release(self) -> Result<u64, StoreError> {
                let Self {
                    _mark: _,
                    content,
                    latch,
                    _probe,
                    _bcast: _,
                } = self;
                drop(content);
                latch.release()
            }
        }
    };
}

held_latch!(LatchShared);
held_latch!(LatchExclusive);

impl<P: Primitives> fmt::Debug for FrameLatch<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The content is not shown: reading it takes the latch. The latch's
        // snapshot is taken under its own internal mutex.
        match self.latch.info() {
            Ok(info) => f.debug_struct("FrameLatch").field("latch", &info).finish(),
            Err(err) => f
                .debug_struct("FrameLatch")
                .field("error", &err.to_string())
                .finish(),
        }
    }
}

/// The error of a content cell that is busy under a granted latch: an engine
/// invariant violation (S-STORE §9.2: XX000; the sync layer's F7).
fn content_busy() -> StoreError {
    StoreError::Invalid("frame content busy under a granted latch (S-STORE §5.3; F7)".into())
}

impl<P: Primitives> FrameLatch<P> {
    /// A latch over `content`, with bypass bound [`FRAME_LATCH_BOUND`] and a
    /// waiter queue of `threads` entries, the pool's thread count (card
    /// A-3b-0's `PoolSizing::threads`): a thread waits on at most one latch
    /// at a time, so that queue never overflows in a correct build.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] outside [`Latch::new`]'s domain;
    /// [`StoreError::OutOfMemory`] if the queue's allocation fails. This is
    /// the latch's only allocation (A-4c0's W7).
    pub(crate) fn new(threads: u32, content: FrameContent) -> Result<FrameLatch<P>, StoreError> {
        Ok(FrameLatch {
            content: RwCell::new(content),
            latch: Latch::new(FRAME_LATCH_BOUND, threads)?,
        })
    }

    /// Take the latch shared, blocking (§5.3), then the cell under the
    /// grant. The hold belongs to `pool`, which the panic protocol needs.
    /// The request goes through [`Latch::latch_with`], so when it is queued
    /// `on_queued` is called once, holding nothing of the latch, before its
    /// first wait (card A-3c-B, Work 9.1: the seam that reports a reader
    /// waiting on the victim's latch).
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch or the cell was poisoned;
    /// [`StoreError::Invalid`] if the cell is busy under the grant (F7). In
    /// both cases the latch's guard is dropped, so the latch is released.
    pub(crate) fn shared<'a, H: File, F: FnOnce()>(
        &'a self,
        pool: &'a Pool<H, P>,
        at: (PageKey, FrameId),
        on_queued: F,
    ) -> Result<LatchShared<'a, H, P>, StoreError> {
        self.shared_checked(pool, at, on_queued, true)
    }

    /// [`FrameLatch::shared`] with or without the after-check: the report's
    /// page-length read ([`FrameLatch::page_len`]) is not checked (card
    /// A-3c-B, Work 5), an acquisition is. The wait has the mark either way
    /// ([`FrameLatch::wait`]).
    fn shared_checked<'a, H: File, F: FnOnce()>(
        &'a self,
        pool: &'a Pool<H, P>,
        at: (PageKey, FrameId),
        on_queued: F,
        check: bool,
    ) -> Result<LatchShared<'a, H, P>, StoreError> {
        let latch = self.wait(pool, Mode::Shared, at, on_queued)?;
        // Work 5: the after-check comes between the latch's grant and the
        // cell, so a reader queued when the mark was made is turned away
        // before it touches the frame, a cell a panic poisoned included.
        if check && let Err(stopped) = pool.poison.check() {
            drop(latch);
            return Err(stopped);
        }
        // Card A-3c-B, Work 4: a cell error is raised while the latch is
        // still held, which the guard releases as the error returns.
        match self.content.try_read() {
            Ok(Some(content)) => Ok(Self::shared_held(pool, at, content, latch)),
            Ok(None) => Err(pool.raise_own(content_busy())),
            Err(e) => Err(pool.raise_own(e)),
        }
    }

    /// Take the latch exclusively, blocking (§5.3), then the cell under the
    /// grant; as [`FrameLatch::shared`], queueing included.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch or the cell was poisoned;
    /// [`StoreError::Invalid`] if the cell is busy under the grant (F7). In
    /// both cases the latch's guard is dropped.
    pub(crate) fn exclusive<'a, H: File, F: FnOnce()>(
        &'a self,
        pool: &'a Pool<H, P>,
        at: (PageKey, FrameId),
        on_queued: F,
    ) -> Result<LatchExclusive<'a, H, P>, StoreError> {
        let latch = self.wait(pool, Mode::Exclusive, at, on_queued)?;
        // Work 5: the after-check, between the grant and the cell.
        if let Err(stopped) = pool.poison.check() {
            drop(latch);
            return Err(stopped);
        }
        // Card A-3c-B, Work 4: raised while the latch is held.
        match self.content.try_write() {
            Ok(Some(content)) => Ok(Self::exclusive_held(pool, at, content, latch)),
            Ok(None) => Err(pool.raise_own(content_busy())),
            Err(e) => Err(pool.raise_own(e)),
        }
    }

    /// Take the latch shared if that does not block, then the cell under the
    /// grant; `Ok(None)` if the latch would block.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch or the cell was poisoned;
    /// [`StoreError::Invalid`] if the cell is busy under the grant (F7).
    pub(crate) fn try_shared<'a, H: File>(
        &'a self,
        pool: &'a Pool<H, P>,
        at: (PageKey, FrameId),
    ) -> Result<Option<LatchShared<'a, H, P>>, StoreError> {
        match self.latch.try_latch(Mode::Shared)? {
            TryLatch::Refused(_) => Ok(None),
            TryLatch::Granted(latch) => {
                // Work 5: the after-check, between the grant and the cell.
                if let Err(stopped) = pool.poison.check() {
                    drop(latch);
                    return Err(stopped);
                }
                // Card A-3c-B, Work 4: raised while the latch is held.
                match self.content.try_read() {
                    Ok(Some(content)) => Ok(Some(Self::shared_held(pool, at, content, latch))),
                    Ok(None) => Err(pool.raise_own(content_busy())),
                    Err(e) => Err(pool.raise_own(e)),
                }
            }
        }
    }

    /// Take the latch exclusively if that does not block, then the cell
    /// under the grant; `Ok(None)` if the latch would block.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch or the cell was poisoned;
    /// [`StoreError::Invalid`] if the cell is busy under the grant (F7).
    pub(crate) fn try_exclusive<'a, H: File>(
        &'a self,
        pool: &'a Pool<H, P>,
        at: (PageKey, FrameId),
    ) -> Result<Option<LatchExclusive<'a, H, P>>, StoreError> {
        match self.latch.try_latch(Mode::Exclusive)? {
            TryLatch::Refused(_) => Ok(None),
            TryLatch::Granted(latch) => {
                // Work 5: the after-check, between the grant and the cell.
                if let Err(stopped) = pool.poison.check() {
                    drop(latch);
                    return Err(stopped);
                }
                // Card A-3c-B, Work 4: raised while the latch is held.
                match self.content.try_write() {
                    Ok(Some(content)) => Ok(Some(Self::exclusive_held(pool, at, content, latch))),
                    Ok(None) => Err(pool.raise_own(content_busy())),
                    Err(e) => Err(pool.raise_own(e)),
                }
            }
        }
    }

    /// A blocking request (§5.3; card A-4c): the pool's mark is in the
    /// latch's wait (§9.2 item 3), and [`HookPoint::LatchParked`] fires under
    /// the latch's internal mutex immediately before each wait.
    fn wait<'a, H: File>(
        &'a self,
        pool: &'a Pool<H, P>,
        mode: Mode,
        at: (PageKey, FrameId),
        on_queued: impl FnOnce(),
    ) -> Result<LatchGuard<'a, P>, StoreError> {
        pool.probe(HookPoint::LatchBlocking, at.0, at.1);
        self.latch.latch_with(
            mode,
            || pool.poison.check(),
            on_queued,
            || pool.fire_wb(HookPoint::LatchParked, at.0, at.1),
        )
    }

    /// The poison broadcast's reach into this latch's queue (§9.2 item 4;
    /// card A-4c).
    pub(crate) fn broadcast(&self) {
        self.latch.broadcast();
    }

    /// A shared hold of a grant the latch gave, with the cell's borrow and
    /// the two halves of the panic protocol.
    fn shared_held<'a, H: File>(
        pool: &'a Pool<H, P>,
        at: (PageKey, FrameId),
        content: RwCellReadGuard<'a, P, FrameContent>,
        latch: LatchGuard<'a, P>,
    ) -> LatchShared<'a, H, P> {
        pool.probe(HookPoint::LatchGranted, at.0, at.1);
        LatchShared {
            _mark: MarkOnDrop { pool },
            content,
            latch,
            _probe: ProbeOnDrop { pool, at },
            _bcast: BroadcastOnDrop { pool },
        }
    }

    /// An exclusive hold of a grant the latch gave, as [`Self::shared_held`].
    fn exclusive_held<'a, H: File>(
        pool: &'a Pool<H, P>,
        at: (PageKey, FrameId),
        content: RwCellWriteGuard<'a, P, FrameContent>,
        latch: LatchGuard<'a, P>,
    ) -> LatchExclusive<'a, H, P> {
        pool.probe(HookPoint::LatchGranted, at.0, at.1);
        LatchExclusive {
            _mark: MarkOnDrop { pool },
            content,
            latch,
            _probe: ProbeOnDrop { pool, at },
            _bcast: BroadcastOnDrop { pool },
        }
    }

    /// The waiter capacity of the latch's queue, the length it was allocated
    /// with: what [`super::Pool::footprint`] measures (card A-3b, Work 6).
    /// Fixed at construction: no lock.
    pub(crate) fn capacity(&self) -> u32 {
        self.latch.capacity()
    }

    /// A snapshot of the latch under its internal mutex
    /// ([`super::Pool::latch_info`], card A-3b, Work 7).
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch's internal mutex is poisoned.
    pub(crate) fn info(&self) -> Result<crate::latch::LatchInfo, StoreError> {
        self.latch.info()
    }

    /// The length of the frame's page buffer, read under the latch shared
    /// (blocking), as R-1's footprint measures the allocation: call it
    /// holding no latch.
    ///
    /// A failed read, which only a poisoned or busy latch or cell gives, or a
    /// marked store when the read would have to wait (card A-4c: the mark is
    /// in every wait), answers `fallback`, the length the pool built its
    /// buffers with: the store is then failed (§9.2), and the report is no
    /// longer R-1's. The error goes no further, so it is raised and followed
    /// by its broadcast here (card A-4c-F1).
    pub(crate) fn page_len<H: File>(&self, pool: &Pool<H, P>, fallback: usize) -> usize {
        match self.shared_checked(pool, (NO_KEY, NO_FRAME), || {}, false) {
            Ok(held) => held.bytes.len(),
            Err(e) => {
                pool.wake_after(&pool.raise_own(e));
                fallback
            }
        }
    }
}

/// A pin on a `Resident` frame (S-STORE §5.3: "Pins guarantee residency, not
/// identity"; card A-3a, Work 7): while it lives the frame stays `Resident`
/// under [`Pin::key`] (BUF-PINNED-STAYS). It takes no latch; its `latch_*`
/// methods do, and their guards borrow it. The backend `P` is the pool's
/// (card A-3b, Work 5).
///
/// Card A-3c-B (S-STORE §9.2 item 2: "every gate and pin acquisition checks
/// the mark"): each `latch_*` method checks the mark before its request and
/// again once the latch is granted, releasing the latch at once on a mark.
pub struct Pin<'p, H: File, P: Primitives = StdPrimitives> {
    pool: &'p Pool<H, P>,
    frame: FrameId,
    key: PageKey,
    /// Whether the pin is an operation's own, which fires `Pinned` where it
    /// is taken and `Unpinned` where it drops (§5.3), or one the eviction
    /// takes for the frame it obtains (card A-3c, Work 6.5), which fires
    /// neither: not an operation's pin in §5.4's count.
    hooks: bool,
    /// See [`Pin::seen`].
    seen: Seen,
}

impl<'p, H: File, P: Primitives> Pin<'p, H, P> {
    /// A pin for a count the caller raised on `frame`, a `Resident` frame of
    /// `key`, under the table mutex: an operation's own pin.
    pub(crate) fn counted(
        pool: &'p Pool<H, P>,
        frame: FrameId,
        key: PageKey,
        seen: Seen,
    ) -> Pin<'p, H, P> {
        Pin {
            pool,
            frame,
            key,
            hooks: true,
            seen,
        }
    }

    /// A pin that fires nothing where it is taken or where it drops (card
    /// A-3c, Work 6.5): the eviction's, on a frame the victim's §4.1 pin
    /// already holds or on the frame the acquisition is obtaining.
    pub(crate) fn quiet(
        pool: &'p Pool<H, P>,
        frame: FrameId,
        key: PageKey,
        seen: Seen,
    ) -> Pin<'p, H, P> {
        Pin {
            pool,
            frame,
            key,
            hooks: false,
            seen,
        }
    }

    /// The pinned page's key (§5.1).
    pub fn key(&self) -> PageKey {
        self.key
    }

    /// The pinned frame (§5.3: a pin guarantees residency, not identity).
    pub fn frame(&self) -> FrameId {
        self.frame
    }

    /// The pinned page and its frame, as the seams name them.
    fn at(&self) -> (PageKey, FrameId) {
        (self.key, self.frame)
    }

    /// A latch request's common part (card A-3c-B, Work 5 and 9.1): the mark
    /// is checked before anything is requested, the request announces
    /// itself, and `take` makes it under the pool's `f`'s latch, passing the
    /// pool along for the panic protocol of the hold it grants. The latch
    /// methods of the frame are A-4c0's and A-3b's and may not name the
    /// store's poison (the sync layer's F1), so their `Poisoned` and `Invalid`
    /// are raised here, by the `Pin` method on return.
    fn request<T>(
        &self,
        take: impl FnOnce(&'p Pool<H, P>, &'p FrameLatch<P>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let pool = self.pool;
        // Work 5: before.
        pool.poison.check()?;
        pool.fire_wb(HookPoint::LatchTaking, self.key, self.frame);
        let latch = pool.own(pool.latch(self.frame))?;
        pool.own(take(pool, latch))
    }

    /// The queueing report of a blocking request (card A-3c-B, Work 9.1):
    /// made from the latch's own wait, when the arrival is queued, holding
    /// nothing of the latch.
    fn queued(&self) -> impl FnOnce() + '_ {
        move || {
            self.pool
                .fire_wb(HookPoint::LatchQueued, self.key, self.frame);
        }
    }

    /// A blocking shared request. Work 5's after-check is the latch's own
    /// ([`FrameLatch::shared`]): a latch granted on a marked store is
    /// released before the cell is touched.
    fn take_shared(&self) -> Result<SharedGuard<'_, H, P>, StoreError> {
        let content = self.request(|pool, latch| latch.shared(pool, self.at(), self.queued()))?;
        Ok(SharedGuard {
            content,
            key: self.key,
            frame: self.frame,
        })
    }

    /// A blocking exclusive request, as [`Pin::take_shared`].
    fn take_exclusive(&self) -> Result<ExclusiveGuard<'_, H, P>, StoreError> {
        let content =
            self.request(|pool, latch| latch.exclusive(pool, self.at(), self.queued()))?;
        Ok(ExclusiveGuard {
            content,
            pool: self.pool,
            key: self.key,
            frame: self.frame,
        })
    }

    /// What the page table's lock showed of the page to this pin (S-STORE
    /// §5.4), for a look at it before its latch is asked for (§5.3 "A child
    /// that damage names"). It takes no lock and waits for no
    /// latch. The page can be freed since, which the latch shows
    /// ([`SharedGuard::is_freed`]).
    pub fn seen(&self) -> Seen {
        self.seen
    }

    /// Latch the frame shared, blocking (§5.3).
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch was poisoned;
    /// [`StoreError::Invalid`] if the frame's content cell is busy under the
    /// latch's grant, an engine invariant violation (F7);
    /// [`StoreError::Stopped`] once a failure was marked, before the request,
    /// during its wait (card A-4c) or after a grant (card A-3c-B).
    pub fn latch_shared(&self) -> Result<SharedGuard<'_, H, P>, StoreError> {
        self.take_shared()
    }

    /// Latch the frame exclusively, blocking (§5.3).
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch was poisoned;
    /// [`StoreError::Invalid`] if the frame's content cell is busy under the
    /// latch's grant (F7);
    /// [`StoreError::Stopped`] once a failure was marked, before the request,
    /// during its wait (card A-4c) or after a grant (card A-3c-B).
    pub fn latch_exclusive(&self) -> Result<ExclusiveGuard<'_, H, P>, StoreError> {
        self.take_exclusive()
    }

    /// Latch the frame shared if that does not block; `Ok(None)` if it would
    /// (§5.3).
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch was poisoned;
    /// [`StoreError::Invalid`] if the frame's content cell is busy under the
    /// latch's grant (F7);
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn try_latch_shared(&self) -> Result<Option<SharedGuard<'_, H, P>>, StoreError> {
        let content = self.request(|pool, latch| latch.try_shared(pool, self.at()))?;
        Ok(content.map(|content| SharedGuard {
            content,
            key: self.key,
            frame: self.frame,
        }))
    }

    /// Latch the frame exclusively if that does not block; `Ok(None)` if it
    /// would (§5.3).
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch was poisoned;
    /// [`StoreError::Invalid`] if the frame's content cell is busy under the
    /// latch's grant (F7);
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn try_latch_exclusive(&self) -> Result<Option<ExclusiveGuard<'_, H, P>>, StoreError> {
        let content = self.request(|pool, latch| latch.try_exclusive(pool, self.at()))?;
        Ok(content.map(|content| ExclusiveGuard {
            content,
            pool: self.pool,
            key: self.key,
            frame: self.frame,
        }))
    }

    /// Take the frame's exclusive latch and keep it with the pin, as one
    /// value (card A-3c-B, Work 3.4; OP-B2): the latch is taken exactly as
    /// [`Pin::latch_exclusive`] takes it, with the mark checked before the
    /// request and again after the grant, and is owned together with the
    /// pin, so [`Pool::fail_stop`] can be given both and release the latch
    /// before the pin's count.
    ///
    /// # Errors
    ///
    /// As [`Pin::latch_exclusive`]; the pin's count is lowered by its drop.
    pub fn into_exclusive(self) -> Result<HeldPage<'p, H, P>, StoreError> {
        let pool = self.pool;
        // Work 5: before.
        pool.poison.check()?;
        pool.fire_wb(HookPoint::LatchTaking, self.key, self.frame);
        let latch = pool.own(pool.latch(self.frame))?;
        // Work 5: the after-check is the latch's own, between its grant and
        // the cell.
        let content = pool.own(latch.exclusive(pool, self.at(), self.queued()))?;
        let latch = ExclusiveGuard::held(content, pool, self.key, self.frame);
        Ok(HeldPage { latch, pin: self })
    }
}

impl<H: File, P: Primitives> Drop for Pin<'_, H, P> {
    /// Lower the count under the table mutex; a count already 0, impossible by
    /// construction, stays 0 and is raised as an engine invariant violation
    /// (card A-3c-B). A `Resident` frame whose last count leaves
    /// becomes unheld here (U1, card A-3b-0, Work 4), still under that
    /// mutex, so an acquisition waiting for an unpin wakes. Then fire
    /// `Unpinned`. Never panics.
    ///
    /// Card A-3c-B: a thread that is panicking makes the mark first and
    /// broadcasts last (Work 7). On a table mutex a panic poisoned
    /// ([`Pool::lock_table_or_stop`], Work 3.8; follow-up A-3b-F5) the
    /// poison's error is raised, XX000, the mark made if none was, and the
    /// broadcast is made before this returns leaving the count where it is:
    /// the store is failed (S-STORE §9.2), and every later call says so.
    ///
    /// Card A-4c-F1: a `Drop` answers no error, so nobody else can broadcast
    /// for a mark it makes. It does so itself, once the table mutex is free.
    fn drop(&mut self) {
        // Work 7, step (1).
        let panicking = poison::thread_panicking();
        if panicking {
            self.pool.poison.mark(ENGINE_INVARIANT);
        }
        let mut uncounted = false;
        {
            let mut t = match self.pool.lock_table_or_stop() {
                Ok(t) => t,
                Err(_) => return,
            };
            let mut last = false;
            if let Ok(m) = t.meta_mut(self.frame) {
                if m.state == FrameState::Resident && m.pins == 1 {
                    m.pins = 0;
                    last = true;
                } else {
                    uncounted = m.pins == 0;
                    m.pins = m.pins.saturating_sub(1);
                }
            }
            if uncounted {
                // Raised while the mutex is held: the mark is made before
                // it is released.
                let _ = self.pool.raise_own(StoreError::Internal(format!(
                    "a Pin on frame {} dropped with its count already 0",
                    self.frame.0
                )));
            }
            if last {
                self.pool.became_unheld(&mut t);
            }
        }
        // Work 7, step (3), and the count's own mark.
        if panicking || uncounted {
            self.pool.broadcast();
        }
        if self.hooks {
            self.pool.fire(HookPoint::Unpinned, self.key, self.frame);
        }
    }
}

impl<H: File, P: Primitives> fmt::Debug for Pin<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pin")
            .field("key", &self.key)
            .field("frame", &self.frame)
            .finish()
    }
}

/// A shared latch on a pinned frame (§5.3), borrowing its [`Pin`]. It reads
/// as the whole page.
pub struct SharedGuard<'a, H: File, P: Primitives = StdPrimitives> {
    content: LatchShared<'a, H, P>,
    key: PageKey,
    frame: FrameId,
}

impl<H: File, P: Primitives> SharedGuard<'_, H, P> {
    /// The page's key (§5.1).
    pub fn key(&self) -> PageKey {
        self.key
    }

    /// The latched frame (§5.3).
    pub fn frame(&self) -> FrameId {
        self.frame
    }

    /// The hold's stamps: the frame latch's arrival and grant stamps, in its
    /// logical clock (card A-3b, Work 4; the latch's W2). They are for
    /// diagnostics and the interleaving harness's monitor (§15
    /// `t_root_latch_fair`), and no store code reads them.
    pub fn stamps(&self) -> (u64, u64) {
        self.content.stamps()
    }

    /// Release the latch and return its release stamp (the latch's W2). A
    /// guard that is dropped instead releases the same way and ignores the
    /// release's error.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch's internal mutex is poisoned,
    /// in which case the latch is not released.
    pub fn release(self) -> Result<u64, StoreError> {
        self.content.release()
    }

    /// The frame's content epoch (§1).
    pub fn content_epoch(&self) -> u32 {
        self.content.content_epoch
    }

    /// Whether the page is dirty (§5.2).
    pub fn is_dirty(&self) -> bool {
        self.content.dirty
    }

    /// Whether the page was freed (§4.2).
    pub fn is_freed(&self) -> bool {
        self.content.freed
    }
}

impl<H: File, P: Primitives> Deref for SharedGuard<'_, H, P> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.content.bytes
    }
}

impl<H: File, P: Primitives> fmt::Debug for SharedGuard<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedGuard")
            .field("key", &self.key)
            .field("frame", &self.frame)
            .finish()
    }
}

/// An exclusive latch on a frame (§5.3): from a [`Pin`], which it borrows,
/// or inside a [`CreatedPage`]. It reads and writes as the whole page; a
/// caller mutates the bytes only after [`ExclusiveGuard::write_guard`] (§5.6,
/// card A-7a) returns `Ok`, or, for a page just created, after
/// [`ExclusiveGuard::mark_dirty`], which `write_guard` ends with.
pub struct ExclusiveGuard<'a, H: File, P: Primitives = StdPrimitives> {
    content: LatchExclusive<'a, H, P>,
    pool: &'a Pool<H, P>,
    key: PageKey,
    frame: FrameId,
}

impl<'a, H: File, P: Primitives> ExclusiveGuard<'a, H, P> {
    /// A guard over a latch already held on `frame`, a frame of `key`.
    pub(crate) fn held(
        content: LatchExclusive<'a, H, P>,
        pool: &'a Pool<H, P>,
        key: PageKey,
        frame: FrameId,
    ) -> ExclusiveGuard<'a, H, P> {
        ExclusiveGuard {
            content,
            pool,
            key,
            frame,
        }
    }

    /// The page's key (§5.1).
    pub fn key(&self) -> PageKey {
        self.key
    }

    /// The latched frame (§5.3).
    pub fn frame(&self) -> FrameId {
        self.frame
    }

    /// The hold's stamps: the frame latch's arrival and grant stamps, in its
    /// logical clock (card A-3b, Work 4; the latch's W2). They are for
    /// diagnostics and the interleaving harness's monitor (§15
    /// `t_root_latch_fair`), and no store code reads them.
    pub fn stamps(&self) -> (u64, u64) {
        self.content.stamps()
    }

    /// Release the latch and return its release stamp (the latch's W2). A
    /// guard that is dropped instead releases the same way and ignores the
    /// release's error.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] if the latch's internal mutex is poisoned,
    /// in which case the latch is not released.
    pub fn release(self) -> Result<u64, StoreError> {
        self.content.release()
    }

    /// The frame's content epoch (§1).
    pub fn content_epoch(&self) -> u32 {
        self.content.content_epoch
    }

    /// Whether the page is dirty (§5.2).
    pub fn is_dirty(&self) -> bool {
        self.content.dirty
    }

    /// Whether the page was freed (§4.2).
    pub fn is_freed(&self) -> bool {
        self.content.freed
    }

    /// Mark the page dirty in content epoch `epoch` (§5.1, §5.6), before the
    /// caller mutates its bytes.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a freed page (§4.2: "Nothing mutates a
    /// freed page"; only a creation of its key remakes it), raised (XX000,
    /// card A-3c-B); the page is then unchanged.
    pub fn mark_dirty(&mut self, epoch: u32) -> Result<(), StoreError> {
        self.pool
            .mark_dirty_frame(&mut self.content, self.key, self.frame, epoch)
    }

    /// `write_guard` (§5.6; card A-7a): the page's mutation in epoch `e`,
    /// the caller's gate-hold epoch, under this exclusive latch, called
    /// before the first byte changes. Where §5.6 "When it copies" says so,
    /// [`Pool::write_guard`] first copies the page's bytes into an
    /// epoch-copy frame of the reserve, by a draw or a claim that blocks on
    /// nothing and takes no map latch, and then marks the page dirty at `e`
    /// as [`ExclusiveGuard::mark_dirty`] does ("After the call, the frame's
    /// content epoch is `e`").
    ///
    /// # Errors
    ///
    /// As [`Pool::write_guard`]: each raised while this latch is still held.
    pub fn write_guard(&mut self, e: u32) -> Result<(), StoreError> {
        self.pool.write_guard(self, e)
    }

    /// Record that the caller wrote these bytes, sealed, to `home.slot`
    /// (§5.2): for an LPID page it set the key's current reference to `home`
    /// first, and for a map page it keeps a pin on the frame until the
    /// parent's reference names `home` (§4.1's two-step write), so the frame
    /// never leaves the page table before its reference names its home
    /// (BUF-LEAVE-CLEAN; I-PIN-CURRENT). The page is then clean.
    ///
    /// # Errors
    /// [`StoreError::Invalid`], with the page still dirty, unless `home.slot`
    /// is a page slot (not 0–2, not reserved, its bytes addressable), the
    /// page is not freed, `home.epoch` is the content epoch, the bytes pass
    /// `page::verify` against `home` and the key's header id (§3.3), and the
    /// key admits the header's kind.
    pub fn mark_written(&mut self, home: Ref) -> Result<(), StoreError> {
        self.pool
            .mark_written(&mut self.content, self.key, self.frame, home)
    }

    /// Mark the page freed (§4.2): clean, never written again, and never
    /// mutated until a creation of its key remakes it in this frame
    /// (BUF-LEAVE-CLEAN). Sets the table's mirror of the flag under the
    /// table mutex, taken under this latch (BUF-TABLE-LEAF's order).
    /// Idempotent.
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the table mutex was poisoned.
    pub fn mark_freed(&mut self) -> Result<(), StoreError> {
        self.pool.mark_freed(&mut self.content, self.frame)
    }
}

impl<H: File, P: Primitives> Deref for ExclusiveGuard<'_, H, P> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.content.bytes
    }
}

impl<H: File, P: Primitives> DerefMut for ExclusiveGuard<'_, H, P> {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.content.bytes
    }
}

impl<H: File, P: Primitives> fmt::Debug for ExclusiveGuard<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExclusiveGuard")
            .field("key", &self.key)
            .field("frame", &self.frame)
            .finish()
    }
}

/// A pin that owns its page's exclusive latch (card A-3c-B, Work 3.4; Notes
/// OP-B2): what [`Pin::into_exclusive`] gives, for an operation that ends
/// through [`Pool::fail_stop`] and must hand it the page's latch and its pin
/// as one value. The latch is declared before the pin, so it drops first
/// (A-3a's [`CreatedPage`] shape): the latch is released before the pin's
/// count is lowered, in a drop and in a `fail_stop` alike.
pub struct HeldPage<'p, H: File, P: Primitives = StdPrimitives> {
    // Declared first, so it drops first: the latch is released before the
    // pin's count is lowered.
    latch: ExclusiveGuard<'p, H, P>,
    pin: Pin<'p, H, P>,
}

impl<H: File, P: Primitives> HeldPage<'_, H, P> {
    /// The page's key (§5.1).
    pub fn key(&self) -> PageKey {
        self.pin.key()
    }

    /// The latched frame (§5.3).
    pub fn frame(&self) -> FrameId {
        self.pin.frame()
    }

    /// The frame's content epoch (§1).
    pub fn content_epoch(&self) -> u32 {
        self.latch.content_epoch()
    }

    /// Whether the page is dirty (§5.2).
    pub fn is_dirty(&self) -> bool {
        self.latch.is_dirty()
    }

    /// Whether the page is freed (S-STORE §4.2), as
    /// [`ExclusiveGuard::is_freed`].
    pub fn is_freed(&self) -> bool {
        self.latch.is_freed()
    }

    /// As [`ExclusiveGuard::mark_dirty`] (§5.6).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a freed page.
    pub fn mark_dirty(&mut self, epoch: u32) -> Result<(), StoreError> {
        self.latch.mark_dirty(epoch)
    }

    /// As [`ExclusiveGuard::write_guard`] (§5.6; card A-7a): the tree's one
    /// mutation entry point, `btree::mutate`, calls it.
    ///
    /// # Errors
    /// As [`Pool::write_guard`].
    pub fn write_guard(&mut self, e: u32) -> Result<(), StoreError> {
        self.latch.write_guard(e)
    }

    /// As [`ExclusiveGuard::mark_freed`] (§4.2 "Freeing": "The free sets the
    /// entry to slot 0 and leaves the page's frame **freed** and not
    /// dirty"): the tree's free, `btree::free`, calls it on a page it holds
    /// here, after the page's own mutation through `write_guard` and its
    /// entry's (card A-4b).
    ///
    /// # Errors
    /// As [`ExclusiveGuard::mark_freed`].
    pub fn mark_freed(&mut self) -> Result<(), StoreError> {
        self.latch.mark_freed()
    }
}

impl<H: File, P: Primitives> Deref for HeldPage<'_, H, P> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.latch
    }
}

impl<H: File, P: Primitives> DerefMut for HeldPage<'_, H, P> {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.latch
    }
}

impl<H: File, P: Primitives> fmt::Debug for HeldPage<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldPage")
            .field("key", &self.pin.key())
            .field("frame", &self.pin.frame())
            .finish()
    }
}

/// `mark_dirty`'s flag, after [`super::Pool::mark_dirty_frame`] took the
/// page's §4.1 pin where its clean-to-dirty transition needs one (card A-3c,
/// Work 6.2).
pub(crate) fn set_dirty(
    content: &mut FrameContent,
    key: PageKey,
    epoch: u32,
) -> Result<(), StoreError> {
    if content.freed {
        return Err(StoreError::Invalid(format!(
            "{key:?} was freed and is never mutated again (S-STORE §4.2)"
        )));
    }
    content.dirty = true;
    content.content_epoch = epoch;
    Ok(())
}

/// A page just created (S-STORE §5.4, §6.4; card A-3a, `Pool::create`): a
/// [`Pin`] with the frame's exclusive latch held, so no other thread reads
/// the page before its creator releases that latch (BUF-BORN-LATCHED). It
/// has [`ExclusiveGuard`]'s methods, and [`CreatedPage::release`] gives back
/// the pin. Card A-3c-B, Work 7: the latch it holds carries the panic
/// protocol, and the pin under it its own.
pub struct CreatedPage<'p, H: File, P: Primitives = StdPrimitives> {
    // Declared first, so it drops first: the latch is released before the
    // pin's count is lowered.
    guard: ExclusiveGuard<'p, H, P>,
    pin: Pin<'p, H, P>,
}

impl<'p, H: File, P: Primitives> CreatedPage<'p, H, P> {
    /// A created page over `guard`, the exclusive latch on `pin`'s frame.
    pub(crate) fn new(
        guard: ExclusiveGuard<'p, H, P>,
        pin: Pin<'p, H, P>,
    ) -> CreatedPage<'p, H, P> {
        CreatedPage { guard, pin }
    }

    /// Release the latch and keep the pin: from here other threads may read
    /// the page (§6.8 "Root names").
    pub fn release(self) -> Pin<'p, H, P> {
        let CreatedPage { guard, pin } = self;
        drop(guard);
        pin
    }

    /// The page's key (§5.1).
    pub fn key(&self) -> PageKey {
        self.pin.key()
    }

    /// The page's frame (§5.3).
    pub fn frame(&self) -> FrameId {
        self.pin.frame()
    }

    /// The frame's content epoch (§1).
    pub fn content_epoch(&self) -> u32 {
        self.guard.content_epoch()
    }

    /// Whether the page is dirty (§5.2); a created page is, until written.
    pub fn is_dirty(&self) -> bool {
        self.guard.is_dirty()
    }

    /// Whether the page was freed (§4.2).
    pub fn is_freed(&self) -> bool {
        self.guard.is_freed()
    }

    /// As [`ExclusiveGuard::mark_dirty`] (§5.6).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a freed page.
    pub fn mark_dirty(&mut self, epoch: u32) -> Result<(), StoreError> {
        self.guard.mark_dirty(epoch)
    }

    /// As [`ExclusiveGuard::mark_written`] (§5.2, §3.3).
    ///
    /// # Errors
    /// [`StoreError::Invalid`], the page still dirty, unless every check of
    /// [`ExclusiveGuard::mark_written`] passes.
    pub fn mark_written(&mut self, home: Ref) -> Result<(), StoreError> {
        self.guard.mark_written(home)
    }

    /// As [`ExclusiveGuard::mark_freed`] (§4.2).
    ///
    /// # Errors
    /// [`StoreError::Poisoned`] if the table mutex was poisoned.
    pub fn mark_freed(&mut self) -> Result<(), StoreError> {
        self.guard.mark_freed()
    }
}

impl<H: File, P: Primitives> Deref for CreatedPage<'_, H, P> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.guard
    }
}

impl<H: File, P: Primitives> DerefMut for CreatedPage<'_, H, P> {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.guard
    }
}

impl<H: File, P: Primitives> fmt::Debug for CreatedPage<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreatedPage")
            .field("key", &self.pin.key())
            .field("frame", &self.pin.frame())
            .finish()
    }
}

/// A `Reserved` frame owned by the caller (card A-3a, `Pool::reserve`; S-STORE
/// §5.4's "reservation's pages", §6.4): off the free list and not in the page
/// table. Dropped unconsumed, it returns
/// the frame to the free list (BUF-FIXED).
pub struct FrameReservation<'p, H: File, P: Primitives = StdPrimitives> {
    pool: &'p Pool<H, P>,
    frame: FrameId,
}

impl<'p, H: File, P: Primitives> FrameReservation<'p, H, P> {
    /// A reservation of `frame`, which the caller set `Reserved` under the
    /// table mutex.
    pub(crate) fn reserved(pool: &'p Pool<H, P>, frame: FrameId) -> FrameReservation<'p, H, P> {
        pool.probe(HookPoint::FrameReserved, NO_KEY, frame);
        FrameReservation { pool, frame }
    }

    /// The reserved frame (§5.4).
    pub fn frame(&self) -> FrameId {
        self.frame
    }

    /// Whether this reservation is of `pool`'s frame.
    pub(crate) fn is_of(&self, pool: &Pool<H, P>) -> bool {
        core::ptr::eq(self.pool, pool)
    }

    /// Hand the frame to the page table: the caller has just inserted it, so
    /// the reservation no longer owns it and its `Drop` does not run.
    pub(crate) fn consume(self) -> FrameId {
        self.ends();
        ManuallyDrop::new(self).frame
    }

    /// Tell the probe that the reservation ends (card A-4c-B-F2).
    fn ends(&self) {
        self.pool
            .probe(HookPoint::FrameUnreserved, NO_KEY, self.frame);
    }
}

impl<H: File, P: Primitives> Drop for FrameReservation<'_, H, P> {
    /// Return the frame to the free list (`Free`, key and freed flag
    /// cleared), under the table mutex. A frame that returns becomes unheld
    /// here (U2, card A-3b-0, Work 4), still under that mutex. Never panics.
    ///
    /// Card A-3c-B: a thread that is panicking makes the mark first and
    /// broadcasts last (Work 7). On a table mutex a panic poisoned the
    /// poison's error is raised (XX000) and broadcast (Work 3.8), and the
    /// frame stays `Reserved`, as when the release below fails; a failed
    /// release is raised too, as an engine invariant violation (XX000), with
    /// the mark made before the mutex is released and the broadcast after it
    /// (card A-4c-F1).
    fn drop(&mut self) {
        // Work 7, step (1).
        let panicking = poison::thread_panicking();
        if panicking {
            self.pool.poison.mark(ENGINE_INVARIANT);
        }
        self.ends();
        let mut failed = false;
        {
            let mut t = match self.pool.lock_table_or_stop() {
                Ok(t) => t,
                Err(_) => return,
            };
            // Only an engine bug fails the release, and `drop` cannot report
            // it: the frame then stays `Reserved`, which `Pool::stats` shows.
            if let Err(e) = t.release(self.frame) {
                let _ = self.pool.raise_own(StoreError::Internal(format!(
                    "a frame reservation's release failed: {e}"
                )));
                failed = true;
            } else {
                self.pool.became_unheld(&mut t);
            }
        }
        // Work 7, step (3), and the failed release's own mark.
        if panicking || failed {
            self.pool.broadcast();
        }
    }
}

impl<H: File, P: Primitives> fmt::Debug for FrameReservation<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FrameReservation")
            .field("frame", &self.frame)
            .finish()
    }
}

/// A `Resident` frame's exclusive latch, taken with no pin by
/// `Pool::try_victim` (S-STORE §5.2: "The evictor takes victims with
/// `try_latch` and never blocks on a victim"). It reads and writes as the
/// whole page, for sealing; [`VictimGuard::remove_from_table`] takes the
/// frame out of the page table if it is still unpinned and clean. It has no
/// `Drop` of its own, since `remove_from_table` takes it apart; the latch it
/// holds carries the panic protocol (card A-3c-B, Work 7).
pub struct VictimGuard<'p, H: File, P: Primitives = StdPrimitives> {
    content: LatchExclusive<'p, H, P>,
    pool: &'p Pool<H, P>,
    key: PageKey,
    frame: FrameId,
}

impl<'p, H: File, P: Primitives> VictimGuard<'p, H, P> {
    /// A victim guard over `content`, the exclusive latch of `frame`, which
    /// the caller found `Resident` under `key` with no count.
    pub(crate) fn latched(
        content: LatchExclusive<'p, H, P>,
        pool: &'p Pool<H, P>,
        key: PageKey,
        frame: FrameId,
    ) -> VictimGuard<'p, H, P> {
        VictimGuard {
            content,
            pool,
            key,
            frame,
        }
    }

    /// The page's key (§5.1).
    pub fn key(&self) -> PageKey {
        self.key
    }

    /// The latched frame (§5.3).
    pub fn frame(&self) -> FrameId {
        self.frame
    }

    /// The frame's content epoch (§1).
    pub fn content_epoch(&self) -> u32 {
        self.content.content_epoch
    }

    /// Whether the page is dirty (§5.2).
    pub fn is_dirty(&self) -> bool {
        self.content.dirty
    }

    /// Whether the page was freed (§4.2).
    pub fn is_freed(&self) -> bool {
        self.content.freed
    }

    /// As [`ExclusiveGuard::mark_written`]: the evictor wrote the sealed
    /// bytes to `home` and, for an LPID page, set its entry first (§5.2).
    ///
    /// # Errors
    /// [`StoreError::Invalid`], the page still dirty, unless every check of
    /// [`ExclusiveGuard::mark_written`] passes.
    pub fn mark_written(&mut self, home: Ref) -> Result<(), StoreError> {
        self.pool
            .mark_written(&mut self.content, self.key, self.frame, home)
    }

    /// Pin the frame while its latch is held (§4.1's two-step map-page write:
    /// the pin keeps a second eviction off the frame until the parent's
    /// reference names its new home). Fires `Pinned` holding the latch.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if the count is at `u64::MAX` (BUF-NO-WRAP);
    /// [`StoreError::Stopped`] once a failure was marked (card A-3c-B, Work
    /// 5: the mark is checked before and after the count).
    pub fn pin_frame(&self) -> Result<Pin<'p, H, P>, StoreError> {
        self.pool.pin_latched_victim(self.frame, self.key)
    }

    /// Take the frame out of the page table (S-STORE §5.2, §5.4; steps R1 and
    /// R2): fire `RemoveLatched`; then, under the table mutex, if the frame
    /// has no pin and is not dirty, remove its key, make it `Reserved` and
    /// return it as [`Removal::Removed`]; otherwise [`Removal::Kept`]. Either
    /// way the latch is released. It never writes: a dirty page is written
    /// by its caller first and marked with `mark_written`, and a freed page
    /// never (BUF-LEAVE-CLEAN).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] if the frame is no longer `Resident` under its
    /// key (an engine invariant violation); [`StoreError::Poisoned`] if the
    /// table mutex was poisoned.
    pub fn remove_from_table(self) -> Result<Removal<'p, H, P>, StoreError> {
        let VictimGuard {
            content,
            pool,
            key,
            frame,
        } = self;
        pool.remove_victim(content, key, frame)
    }
}

impl<H: File, P: Primitives> Deref for VictimGuard<'_, H, P> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.content.bytes
    }
}

impl<H: File, P: Primitives> DerefMut for VictimGuard<'_, H, P> {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.content.bytes
    }
}

impl<H: File, P: Primitives> fmt::Debug for VictimGuard<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VictimGuard")
            .field("key", &self.key)
            .field("frame", &self.frame)
            .finish()
    }
}

/// What [`VictimGuard::remove_from_table`] did (S-STORE §5.2).
#[must_use]
pub enum Removal<'p, H: File, P: Primitives = StdPrimitives> {
    /// The frame left the page table and is `Reserved` for the caller (A-3b's
    /// frame acquisition uses it at once; dropped, it returns to the free
    /// list; §5.2).
    Removed(FrameReservation<'p, H, P>),
    /// The frame stays in the page table: it was pinned or dirty (§5.2, §5.4).
    Kept,
}

impl<H: File, P: Primitives> fmt::Debug for Removal<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Removal::Removed(r) => f.debug_tuple("Removed").field(r).finish(),
            Removal::Kept => f.write_str("Kept"),
        }
    }
}
