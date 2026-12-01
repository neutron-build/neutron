//! LPID allocation under the free-set lock (card A-3c, Work 5; card A-4a-F;
//! S-STORE §4.2, §5.6 "Restart", draft 7.28).
//!
//! Invariants owned here, each rule quoting S-STORE:
//! - **The free-set lock** (§4.2): "It guards the LPID bitmap's in-memory
//!   state and `next_lpid` only ... It ranks after the gate and any frame
//!   latches ... may take the page table inside it, never the reverse, so a
//!   thread holding the page table never takes the free-set lock. Under it a
//!   thread only tests and sets LPID bits, advances `next_lpid`, and tests
//!   and pins resident MapLeaf frames (§5.6): no I/O, eviction or frame latch
//!   runs under it, it creates no page, and it waits on nothing but the page
//!   table." Every acquisition goes through [`Pool::lock_freeset`], which
//!   fires `FreesetLocking` before it locks, and whose guard fires
//!   `FreesetUnlocked` after it unlocks (Work 10): the seam of
//!   `t_freeset_lock_order`. Nothing allocates under it: `alloc_lpids`
//!   reserves its buffers before it locks, `Restart`'s `leaves` is one of
//!   them moved out, and `release_lpid`, which may need a longer bitmap,
//!   reserves one with the lock released and adopts it under the lock by
//!   copying words.
//! - **L1, held MapLeafs first, and the run** (§5.6 "Restart", draft 7.28):
//!   "A restarted allocation keeps the MapLeaf pins its restart took and, on
//!   its retry, takes the lowest free LPIDs that lie under MapLeafs it holds
//!   pinned, before any other; the LPIDs from `next_lpid` on count as free as
//!   far as they run unbroken under MapLeafs it holds pinned, from
//!   `next_lpid` across each pinned MapLeaf that follows, because
//!   `next_lpid++` hands them out in order (§4.2): no LPID from `next_lpid`
//!   on is taken while a lower one from `next_lpid` on is left untaken. That
//!   is the only exception to §4.2's lowest-first order." The run is
//!   `next_lpid..run_end` ([`plan`]), and every plan takes it whole (L3) or
//!   its lowest LPIDs (L1).
//! - **L2, an emptied held MapLeaf restarts** (§5.6, draft 7.28): "A pinned
//!   MapLeaf is left with no free LPID only when it has neither a free LPID
//!   below `next_lpid` nor an LPID of that run, so one past `next_lpid` that
//!   the run reaches is not." "A retry that holds the pin of a MapLeaf left
//!   with no free LPID takes no LPID under a MapLeaf it does not hold pinned:
//!   it restarts instead." Nothing is taken; the plan is then made for `held`
//!   less `emptied`, as L3 makes it, so that the restart names every MapLeaf
//!   the retry needs.
//! - **One restart pins every MapLeaf the retry needs** (§5.6 "Restart",
//!   draft 7.28): "The restart pins every MapLeaf under which its retry will
//!   take an LPID and whose pin it does not hold, resident or not", so "with
//!   no concurrent allocation and no change to its path, an allocation
//!   restarts at most once in all, however many MapLeafs its LPIDs lie under":
//!   both of [`AllocRestart`]'s answers carry them in `leaves`, after L2 and
//!   after a failed residency pin alike (F3 of card A-4a-F).
//! - **L3, lowest free, then `next_lpid`** (§4.2: "Take the lowest free
//!   LPID; if none is free, take `next_lpid++`"), and (§5.6) "An operation
//!   that allocates several LPIDs ... takes them in one hold of the free-set
//!   lock, and only if every one's MapLeaf is resident, so its allocations
//!   are one mutation": either every LPID is taken, or none.
//! - **An LPID with no resident MapLeaf is not resident** (§5.6: "An LPID
//!   with no MapLeaf yet, one that `next_lpid++` would take past the last
//!   MapLeaf, counts as not resident"): the allocator asks only
//!   `pin_resident`, which answers the same for a cold and a missing
//!   MapLeaf; which it is, the caller finds (`latch_leaf_parent`, Work 3.8),
//!   since no MapInner mutex is taken under the free-set lock.
//! - **LPID 0 is never allocated** (§1: "0 = null").
//!
//! Tests `lpid_table`, `lpid_fresh_run`, `t_freeset_lock_order`,
//! `t_freeset_lock_order_boundary`; mutants ALLOC-RETRY-LOWEST,
//! WB-LPID-SPLIT-HOLD, WB-LPID-EMPTIED-TAKES, FREESET-LOCK-IO,
//! FREESET-LOCK-INVERT; the run's and the restart's (card A-4a-F):
//! FRESH-ONE-LEAF, FRESH-SKIPS, L2-REPLAN-OFF, RESTART-PINS-COLD-ONLY.
//!
//! Card A-3c-B (fail-stop, S-STORE §9.2: "an LPID free" and a tree mutation
//! are gated operations): an allocation and a free check the mark before
//! they lock and again under the free-set lock, through the state's own
//! clone of the pool's mark (Work 5); an allocation checks it once more
//! after its residency pins are taken and before it commits, giving the pins
//! back on one. Every error of L1–L3 is raised with an operation's context
//! before the lock is released (Work 4), so each refusal, XX000, poisons
//! (test `refusals_poison`). The free-set lock's guard carries the panic
//! protocol's two halves around its mutex (Work 7). Tests `refusals_poison`,
//! `poison_checks_every_acquisition`; mutants ALLOC-LPIDS-NO-CHECK,
//! REFUSAL-ACCEPTED.

use core::ops::{Deref, DerefMut};

use nucleus_env::File;

use super::bitmap::Bitmap;
use super::frame::Pin;
use super::gate::GateHold;
use super::key::PageKey;
use super::pool::{BroadcastOnDrop, FireOnDrop, HookPoint, MarkOnDrop, Pool};
use super::sync::{Arc, MutexGuard, Primitives, StdPrimitives};
use super::wb::{NO_FRAME, NO_KEY};
use crate::poison::{Context, Poison};
use crate::store::StoreError;

/// The most LPIDs one call takes (card A-3c, Work 5): a split cascading
/// through a tree of `H` levels allocates at most `H + 1`, and 64 bounds the
/// buffers a call reserves before the lock.
pub(crate) const MAX_LPIDS_AT_ONCE: usize = 64;

/// The LPID bitmap and `next_lpid`, under the free-set lock.
#[derive(Debug)]
pub(crate) struct LpidState<P: Primitives> {
    /// One past the highest LPID ever allocated (§2.2 `next_lpid`).
    pub(crate) next_lpid: u64,
    /// Bit `x` set = LPID `x` free, for `1 ≤ x < next_lpid` (§4.3).
    pub(crate) free: Bitmap,
    /// The pool's poison mark (card A-3c-B, Work 3.1), read under the lock
    /// after it is taken: an allocation or a free holds nothing else.
    pub(crate) poison: Arc<Poison<P>>,
}

/// The allocator's counters (the diagnostics of Work 5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LpidStats {
    /// One past the highest LPID ever allocated.
    pub next_lpid: u64,
    /// How many LPIDs below `next_lpid` are free.
    pub free: u64,
}

/// Why an allocation took nothing (S-STORE §5.6 "Restart"): the caller
/// makes every MapLeaf of `leaves` resident as the restart does and retries,
/// holding `held` less `emptied` plus `leaves`, and the pins it kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocRestart {
    /// The MapLeaf of the lowest LPID the retry will take: always one of
    /// `leaves`. After a failed residency pin (L3) it is the MapLeaf whose
    /// pin failed; after an emptied held MapLeaf (L2) it is `leaves[0]`.
    pub leaf: u64,
    /// Every MapLeaf under which the retry's plan takes an LPID and whose
    /// pin the caller, less `emptied`, does not hold, ascending and each
    /// once; the restart pins each (S-STORE §5.6 "Restart": "The restart
    /// pins every MapLeaf under which its retry will take an LPID and whose
    /// pin it does not hold, resident or not"). After a failed residency pin
    /// it is the whole plan's: the MapLeafs already pinned under the lock,
    /// the one that failed and any after it.
    pub leaves: Vec<u64>,
    /// The held MapLeafs left with no free LPID (L2), which the restart
    /// stops pinning before it pins another; empty after a failed residency
    /// pin (L3).
    pub emptied: Vec<u64>,
}

/// What [`Pool::alloc_lpids`] did (card A-3c, Work 5).
#[must_use]
pub enum LpidAlloc<'p, H: File, P: Primitives = StdPrimitives> {
    /// The LPIDs, in the order taken, and the pins on the MapLeafs they
    /// needed that the caller did not hold, in the order taken: the caller
    /// keeps them until its operation ends.
    Taken {
        /// The allocated LPIDs.
        lpids: Vec<u64>,
        /// The new MapLeaf pins; none when every MapLeaf was held.
        pins: Vec<Pin<'p, H, P>>,
    },
    /// Nothing was taken: the caller restarts (S-STORE §5.6), making every
    /// MapLeaf of the restart's `leaves` resident before its retry.
    Restart(AllocRestart),
}

impl<H: File, P: Primitives> core::fmt::Debug for LpidAlloc<'_, H, P> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            LpidAlloc::Taken { lpids, pins } => f
                .debug_struct("Taken")
                .field("lpids", lpids)
                .field("pins", &pins.len())
                .finish(),
            LpidAlloc::Restart(r) => f.debug_tuple("Restart").field(r).finish(),
        }
    }
}

/// The guard of the free-set lock (Work 10): it fires `FreesetUnlocked`
/// after it unlocks. Its fields drop in order: the mutex first, then the
/// hook. Card A-3c-B, Work 7: a `MarkOnDrop` comes first and a
/// `BroadcastOnDrop` last, so a panicking thread marks, releases the lock,
/// and broadcasts.
pub(crate) struct FreesetGuard<'a, H: File, P: Primitives> {
    /// Marks first when the thread is panicking.
    _mark: MarkOnDrop<'a, H, P>,
    inner: MutexGuard<'a, P, LpidState<P>>,
    _fire: FireOnDrop<'a, H, P, true>,
    /// Broadcasts last when the thread is panicking.
    _bcast: BroadcastOnDrop<'a, H, P>,
}

impl<H: File, P: Primitives> Deref for FreesetGuard<'_, H, P> {
    type Target = LpidState<P>;

    fn deref(&self) -> &LpidState<P> {
        &self.inner
    }
}

impl<H: File, P: Primitives> DerefMut for FreesetGuard<'_, H, P> {
    fn deref_mut(&mut self) -> &mut LpidState<P> {
        &mut self.inner
    }
}

/// What the rules decided, before any residency pin is tried.
enum Verdict {
    /// The LPIDs are chosen in `lpids`; the MapLeafs to pin are in `need`.
    Taken,
    /// Nothing is taken (L2): a held MapLeaf is `emptied`. `lpids` and `need`
    /// still hold the plan, made for `held` less `emptied`, whose MapLeafs
    /// the restart pins.
    Restart,
}

/// The buffers one call reserves before the free-set lock, so that nothing
/// allocates under it.
struct Scratch {
    /// The candidates under the held MapLeafs (L1), ascending: the free LPIDs
    /// below `next_lpid` and the run's, which lie under held MapLeafs too
    /// and are disjoint, so `held × f` LPIDs bound them.
    cands: Vec<u64>,
    /// `held`, ascending and without a repeat; after L2, less `emptied`.
    held_sorted: Vec<u64>,
    /// The MapLeafs of the plan's LPIDs that the retry will not hold (`held`
    /// less `emptied`), in the order first needed (L2's plan and L3).
    need: Vec<u64>,
    /// The held MapLeafs left with no candidate (L2).
    emptied: Vec<u64>,
}

impl Scratch {
    /// Empty buffers with room for every candidate: `held` MapLeafs of `f`
    /// LPIDs and `n` more.
    fn new(held: usize, f: u64, n: usize) -> Result<Scratch, StoreError> {
        let oom = |what: &str, e: std::collections::TryReserveError| {
            StoreError::OutOfMemory(format!("LPID allocation {what}: {e}"))
        };
        let room = u64::try_from(held)
            .ok()
            .and_then(|h| h.checked_mul(f))
            .and_then(|c| c.checked_add(u64::try_from(n).unwrap_or(u64::MAX)))
            .and_then(|c| usize::try_from(c).ok())
            .ok_or_else(|| {
                StoreError::Invalid("LPID allocation: a buffer size past usize".into())
            })?;
        let mut cands = Vec::new();
        cands
            .try_reserve_exact(room)
            .map_err(|e| oom("candidates", e))?;
        let mut held_sorted = Vec::new();
        held_sorted
            .try_reserve_exact(held)
            .map_err(|e| oom("held list", e))?;
        let mut need = Vec::new();
        need.try_reserve_exact(n).map_err(|e| oom("pin list", e))?;
        let mut emptied = Vec::new();
        emptied
            .try_reserve_exact(held)
            .map_err(|e| oom("emptied list", e))?;
        Ok(Scratch {
            cands,
            held_sorted,
            need,
            emptied,
        })
    }
}

/// The lowest free LPID from `from` on whose MapLeaf is not in
/// `held_sorted`, if any.
fn first_outside_held<P: Primitives>(
    st: &LpidState<P>,
    held_sorted: &[u64],
    f: u64,
    from: u64,
) -> Option<u64> {
    let mut at = st.free.first_set_in(from.max(1), st.next_lpid);
    while let Some(x) = at {
        if held_sorted.binary_search(&(x / f)).is_err() {
            return Some(x);
        }
        at = st.free.first_set_in(x.saturating_add(1), st.next_lpid);
    }
    None
}

/// The first LPID that L3 may take from `next_lpid` on, so that no LPID is
/// chosen twice in one call: the end of the run when the run is not empty,
/// else `next_lpid` itself. L1 counts the run, `next_lpid..run_end`, as free
/// (S-STORE §5.6 "Restart", draft 7.28: the LPIDs from `next_lpid` on "count
/// as free as far as they run unbroken under MapLeafs it holds pinned"), and
/// the run's LPIDs are the only candidates at or past `next_lpid`, so the
/// highest of `cands` there is `run_end − 1`. `cands` are L1's candidates.
fn fresh_start(next: u64, cands: &[u64]) -> Result<u64, StoreError> {
    match cands.iter().copied().filter(|&x| x >= next).max() {
        Some(last) => last
            .checked_add(1)
            .ok_or_else(|| StoreError::Invalid("LPID allocation: an LPID passed u64".into())),
        None => Ok(next),
    }
}

/// Note that MapLeaf `leaf` must be pinned, once, keeping the order first
/// needed.
fn need_leaf(need: &mut Vec<u64>, leaf: u64) {
    if !need.contains(&leaf) {
        need.push(leaf);
    }
}

/// L1–L3 on `st`: choose `lpids` and fill `need`, or answer `Restart`. The
/// state is not changed until [`commit`]. One function on `LpidState` and
/// the caller's residency answer, so that `wb_unit.rs`'s exhaustive table
/// drives the same code through the pool (Work 14.1).
///
/// L1 counts, under each held MapLeaf, the free LPIDs below `next_lpid` and
/// the run's LPIDs: those from `next_lpid` on as far as they lie under held
/// MapLeafs without a break (S-STORE §5.6 "Restart", draft 7.28). A held
/// MapLeaf with neither is `emptied`. With `n` candidates L1 answers `Taken`
/// at once. Otherwise, with `emptied` out of `held` (L2), the plan is L3's:
/// every candidate, then the lowest free LPIDs under MapLeafs the retry will
/// not hold, then from the run's end on. L2 answers `Restart` and L3
/// `Taken`; [`alloc_lpids`](Pool::alloc_lpids) then tries `need`'s pins.
fn plan<P: Primitives>(
    st: &LpidState<P>,
    f: u64,
    n: usize,
    held: &[u64],
    scr: &mut Scratch,
    lpids: &mut Vec<u64>,
) -> Result<Verdict, StoreError> {
    let past = || StoreError::Invalid("LPID allocation: an LPID range passed u64".into());
    let next = st.next_lpid;
    scr.held_sorted.clear();
    scr.held_sorted.extend_from_slice(held);
    scr.held_sorted.sort_unstable();
    scr.held_sorted.dedup();
    scr.cands.clear();
    scr.emptied.clear();
    scr.need.clear();
    lpids.clear();

    // The run (§5.6, draft 7.28): from `next_lpid`, across each held MapLeaf
    // that follows the one covering it, as far as they run unbroken. It is
    // `next..run_end`: every LPID in it lies under a held MapLeaf, and
    // `run_end`'s own MapLeaf is not held.
    let mut x = next;
    while scr.held_sorted.binary_search(&(x / f)).is_ok() {
        x = (x / f)
            .checked_add(1)
            .and_then(|i| i.checked_mul(f))
            .ok_or_else(past)?;
    }
    let run_end = x;

    // L1: the candidates under the held MapLeafs, and which of them is left
    // with none.
    for &i in &scr.held_sorted {
        let base = i.checked_mul(f).ok_or_else(past)?;
        let end = i
            .checked_add(1)
            .and_then(|j| j.checked_mul(f))
            .ok_or_else(past)?;
        let mut any = false;
        // Below `next_lpid`: the free LPIDs of the bitmap.
        let mut at = st.free.first_set_in(base.max(1), end.min(next));
        while let Some(x) = at {
            scr.cands.push(x);
            any = true;
            at = st.free.first_set_in(x.saturating_add(1), end.min(next));
        }
        // From `next_lpid` on: the run's LPIDs under this MapLeaf. A held
        // MapLeaf at or past `run_end` has none here, so one with no free
        // LPID below `next_lpid` either is `emptied` (§5.6, draft 7.28).
        let lo = base.max(next);
        let hi = end.min(run_end);
        if lo < hi {
            scr.cands.extend(lo..hi);
            any = true;
        }
        if !any {
            scr.emptied.push(i);
        }
    }
    scr.cands.sort_unstable();

    // L1: enough under the held MapLeafs: the n lowest, no new pin.
    if scr.cands.len() >= n {
        let Some(lowest) = scr.cands.get(..n) else {
            return Err(past());
        };
        lpids.extend_from_slice(lowest);
        return Ok(Verdict::Taken);
    }

    // L2: a held MapLeaf is emptied, so nothing is taken under one the
    // caller does not hold. The retry will hold `held` less `emptied`, and
    // the plan is made for that set, as L3 makes it, so that the restart
    // names every MapLeaf the retry needs (§5.6 "Restart", draft 7.28).
    let mut restart = false;
    if !scr.emptied.is_empty() {
        scr.held_sorted.retain(|i| !scr.emptied.contains(i));
        restart = true;
    }

    // L3: every held candidate, then the lowest free LPIDs under MapLeafs
    // not held, then `next_lpid` on.
    lpids.extend_from_slice(&scr.cands);
    let mut at = first_outside_held(st, &scr.held_sorted, f, 1);
    while lpids.len() < n {
        let Some(x) = at else {
            break;
        };
        lpids.push(x);
        need_leaf(&mut scr.need, x / f);
        at = first_outside_held(st, &scr.held_sorted, f, x.saturating_add(1));
    }
    // From `next_lpid` on, past the run, so none of these is chosen twice.
    // None of these lies under a held MapLeaf that the retry keeps: past the
    // run the next LPID's MapLeaf is not held, and a held MapLeaf further on
    // would have no candidate, so it is `emptied` and gone from
    // `held_sorted`. (One such is in `emptied` and in `need`, and the
    // restart drops its pin before it pins it again.)
    let mut x = fresh_start(next, &scr.cands)?;
    while lpids.len() < n {
        lpids.push(x);
        need_leaf(&mut scr.need, x / f);
        x = x.checked_add(1).ok_or_else(past)?;
    }
    Ok(if restart {
        Verdict::Restart
    } else {
        Verdict::Taken
    })
}

/// Take the chosen LPIDs: clear their bits and advance `next_lpid` past
/// every one taken from it. The highest of those need not come last: L3
/// takes L1's candidates from `next_lpid` on before the free LPIDs below it.
/// Called with the free-set lock held.
fn commit<P: Primitives>(st: &mut LpidState<P>, lpids: &[u64]) -> Result<(), StoreError> {
    let old_next = st.next_lpid;
    for &x in lpids {
        if x < old_next {
            st.free.set(x, false).map_err(|_| {
                StoreError::Invalid(format!("LPID {x} is free past the LPID bitmap's length"))
            })?;
        }
    }
    if let Some(highest) = lpids.iter().copied().filter(|&x| x >= old_next).max() {
        st.next_lpid = highest
            .checked_add(1)
            .ok_or_else(|| StoreError::Invalid("next_lpid passed u64".into()))?;
    }
    Ok(())
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// Take the free-set lock (S-STORE §4.2): `FreesetLocking` fires just
    /// before it is taken, holding only the caller's holds, and the guard
    /// fires `FreesetUnlocked` just after it is released.
    pub(crate) fn lock_freeset(&self) -> Result<FreesetGuard<'_, H, P>, StoreError> {
        self.fire(HookPoint::FreesetLocking, NO_KEY, NO_FRAME);
        let inner = self.lpid_state()?.lock().map_err(|_| {
            self.raise(
                StoreError::Poisoned("the free-set lock was poisoned by a panic".into()),
                Context::Operation,
            )
        })?;
        Ok(FreesetGuard {
            _mark: MarkOnDrop { pool: self },
            inner,
            _fire: FireOnDrop { pool: self },
            _bcast: BroadcastOnDrop { pool: self },
        })
    }

    /// Allocate `n` LPIDs (S-STORE §4.2, §5.6 "Restart"), in one hold of the
    /// free-set lock. `held` are the indexes of the MapLeafs whose pins the
    /// caller holds from its restart; `g` the caller's gate hold, which the
    /// lock ranks after.
    ///
    /// L1: the lowest free LPIDs under the held MapLeafs come first, and the
    /// LPIDs from `next_lpid` on count as free under them as far as they run
    /// unbroken across the held MapLeafs from `next_lpid`. L2: if a held
    /// MapLeaf is left with no candidate and they are fewer than `n`, nothing
    /// is taken: the plan is made for `held` less `emptied`, and the caller
    /// restarts, dropping the pins of `emptied` and making every MapLeaf of
    /// the plan's `leaves` resident. L3: otherwise every MapLeaf of the
    /// chosen LPIDs that is not held is pinned, under the lock and with no
    /// load; if one is not resident the pins taken are given back, nothing is
    /// taken, and the caller restarts, making every MapLeaf of the plan
    /// resident, the ones pinned under the lock among them (`leaves`).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back, or for `n`
    /// outside `1..=64`; [`StoreError::OutOfMemory`] if a result buffer
    /// cannot be reserved before the lock (nothing is taken);
    /// [`StoreError::Internal`] for an L2 answer whose plan names no MapLeaf
    /// to pin, an engine invariant violation; [`StoreError::Poisoned`] if a
    /// mutex was poisoned. Card A-3c-B: each is raised as a gated
    /// operation's before the lock is released, so it poisons;
    /// [`StoreError::Stopped`] once a failure was marked, before anything is
    /// reserved, under the lock, or after the pins are taken and before the
    /// LPIDs are committed (Work 5).
    pub fn alloc_lpids(
        &self,
        n: usize,
        held: &[u64],
        _g: &GateHold<'_, H, P>,
    ) -> Result<LpidAlloc<'_, H, P>, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let invalid = |what: &str| StoreError::Invalid(format!("LPID allocation: {what}"));
        if self.wb().is_none() {
            return Err(raise(invalid(
                "the pool was not built with write-back (card A-3c)",
            )));
        }
        if n == 0 || n > MAX_LPIDS_AT_ONCE {
            return Err(raise(invalid("one call takes 1 to 64 LPIDs")));
        }
        let f = self.own(self.cmap())?.fanout();
        let oom = |what: &str, e: std::collections::TryReserveError| {
            StoreError::OutOfMemory(format!("LPID allocation {what}: {e}"))
        };
        let mut lpids = Vec::new();
        lpids
            .try_reserve_exact(n)
            .map_err(|e| raise(oom("LPIDs", e)))?;
        let mut pins: Vec<Pin<'_, H, P>> = Vec::new();
        pins.try_reserve_exact(n)
            .map_err(|e| raise(oom("pins", e)))?;
        let mut scr = Scratch::new(held.len(), f, n).map_err(raise)?;

        let mut st = self.lock_freeset()?;
        // Work 5: after the free-set lock is held, read through the state's
        // own clone of the pool's mark.
        st.poison.check()?;
        match plan(&st, f, n, held, &mut scr, &mut lpids).map_err(raise)? {
            Verdict::Restart => {
                // L2: the plan was made for `held` less `emptied`, and
                // `need` names each MapLeaf of it the retry will not hold,
                // the MapLeaf of the lowest such LPID first (§5.6 "Restart",
                // draft 7.28: the restart pins every one of them). The
                // buffers are moved out of the scratch, reserved before the
                // lock: nothing allocates under it (§4.2).
                let leaves = core::mem::take(&mut scr.need);
                let leaf = match leaves.first() {
                    Some(&leaf) => leaf,
                    None => {
                        return Err(raise(StoreError::Internal(
                            "an L2 restart with no MapLeaf to pin (S-STORE §5.6)".into(),
                        )));
                    }
                };
                Ok(LpidAlloc::Restart(AllocRestart {
                    leaf,
                    leaves,
                    emptied: core::mem::take(&mut scr.emptied),
                }))
            }
            Verdict::Taken => {
                let mut failed = None;
                // The reservation's MapLeafs are the operation's own pins
                // (Work 6.5): `pin_resident`, which fires `Pinned` (and their
                // drop `Unpinned`), hooks Work 10 lets fire under the
                // free-set lock.
                for &leaf in &scr.need {
                    match self.pin_resident(PageKey::MapLeaf(leaf))? {
                        Some(p) => pins.push(p),
                        None => {
                            failed = Some(leaf);
                            break;
                        }
                    }
                }
                if let Some(leaf) = failed {
                    // Under the lock: a `Pin`'s drop takes the page table,
                    // the one order §4.2 allows inside the free-set lock.
                    drop(pins);
                    // `need` is the whole plan's: the MapLeafs already
                    // pinned under the lock, the one that failed and any
                    // after it. The restart pins them all, the resident ones
                    // among them (§5.6 "Restart", draft 7.28).
                    return Ok(LpidAlloc::Restart(AllocRestart {
                        leaf,
                        leaves: core::mem::take(&mut scr.need),
                        emptied: Vec::new(),
                    }));
                }
                // Work 5: after the pins are taken and before the LPIDs are
                // committed. On a mark made meanwhile the pins go back under
                // the lock, as above, and nothing is taken.
                if let Err(stopped) = self.poison.check() {
                    drop(pins);
                    return Err(stopped);
                }
                commit(&mut st, &lpids).map_err(raise)?;
                Ok(LpidAlloc::Taken { lpids, pins })
            }
        }
    }

    /// Free an LPID (S-STORE §4.2 "Reuse is immediate, in memory"): its bit
    /// is set under the free-set lock. A-4b's free calls it after the entry
    /// is unmapped and the frame is freed (A-3a OBL-5).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back, for LPID 0,
    /// for an LPID at or past `next_lpid` or for one already free;
    /// [`StoreError::OutOfMemory`] if the bitmap must grow for it and cannot
    /// (nothing changes). Card A-3c-B: each is raised as a gated
    /// operation's (§9.2 lists "an LPID free"), the refusals under the lock
    /// before it is released, so it poisons; [`StoreError::Stopped`] once a
    /// failure was marked, before the lock and after it is held (Work 5).
    ///
    /// The bitmap covers the LPIDs below `next_lpid` at construction, and
    /// `alloc_lpids` advances `next_lpid` without growing it, so a released
    /// LPID may lie past its length. Nothing allocates under the free-set
    /// lock (§4.2: under it "a thread only tests and sets LPID bits"): the
    /// longer bitmap is reserved with the lock released, then adopted under
    /// it by copying words, and the old one is dropped after the unlock.
    /// `next_lpid` only grows, so the second hold always adopts.
    pub fn release_lpid(&self, lpid: u64) -> Result<(), StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        let invalid = |what: String| StoreError::Invalid(format!("LPID free: {what}"));
        if self.wb().is_none() {
            return Err(raise(invalid(
                "the pool was not built with write-back (card A-3c)".to_string(),
            )));
        }
        let mut spare: Option<Bitmap> = None;
        loop {
            let mut st = self.lock_freeset()?;
            // Work 5: after the free-set lock is held.
            st.poison.check()?;
            if lpid == 0 {
                return Err(raise(invalid("LPID 0 is null (S-STORE §1)".to_string())));
            }
            if lpid >= st.next_lpid {
                return Err(raise(invalid(format!(
                    "LPID {lpid} is at or past next_lpid {}",
                    st.next_lpid
                ))));
            }
            if st.free.get(lpid) {
                return Err(raise(invalid(format!("LPID {lpid} is already free"))));
            }
            let mut old = None;
            if lpid >= st.free.len() {
                match spare.take() {
                    Some(longer) if lpid < longer.len() => {
                        old = Some(st.free.adopt(longer).map_err(raise)?);
                    }
                    _ => {
                        // Reserve a bitmap for every LPID below `next_lpid`
                        // with the lock released, and look again.
                        let want = st.next_lpid;
                        drop(st);
                        spare = Some(Bitmap::with_len(want).map_err(raise)?);
                        continue;
                    }
                }
            }
            let set = st
                .free
                .set(lpid, true)
                .map_err(|_| raise(invalid("a bit past the bitmap".to_string())));
            drop(st);
            drop(old);
            return set;
        }
    }

    /// The allocator's counters (the diagnostics of Work 5).
    ///
    /// # Errors
    /// [`StoreError::Invalid`] on a pool without write-back;
    /// [`StoreError::Poisoned`] if the lock was poisoned.
    pub fn lpid_stats(&self) -> Result<LpidStats, StoreError> {
        if self.wb().is_none() {
            return Err(self.raise(
                StoreError::Invalid(
                    "LPID allocation: the pool was not built with write-back (card A-3c)".into(),
                ),
                Context::Operation,
            ));
        }
        let st = self.lock_freeset()?;
        Ok(LpidStats {
            next_lpid: st.next_lpid,
            free: st.free.count_ones(),
        })
    }

    /// Whether LPID `x` is free.
    ///
    /// # Errors
    /// As [`Pool::lpid_stats`].
    pub fn lpid_is_free(&self, x: u64) -> Result<bool, StoreError> {
        if self.wb().is_none() {
            return Err(self.raise(
                StoreError::Invalid(
                    "LPID allocation: the pool was not built with write-back (card A-3c)".into(),
                ),
                Context::Operation,
            ));
        }
        let st = self.lock_freeset()?;
        Ok(x < st.next_lpid && st.free.get(x))
    }
}
