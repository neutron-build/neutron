//! Fault seams (card A-3c-B, Work 10; S-STORE §15 I-FAIL-STOP: "a hook in
//! the eviction raises an engine invariant violation, as the eviction's own
//! checks would"; "a hook raises an engine invariant violation in a client
//! read's pin").
//!
//! Two one-shot seams, each at a fixed point of the pool's own code, where a
//! test makes the pool fail with an engine invariant violation through the
//! same [`raise`](crate::poison::Poison::raise) path the code's own checks
//! use (Notes OP-B7). The types are always defined; the storage and the
//! setter exist only under the crate's `test-hooks` feature, and without it
//! a seam is nothing (card A-3a's mechanism). A seam cannot change a correct
//! run: with no fault set, each is one mutex read that answers `None`.
//!
//! Invariants owned here:
//! - **One shot.** The first site that matches a set fault takes it, so a
//!   fault raises once and then is gone (test `t_poison_before_unlatch_invariant`).
//! - **Raised, never returned raw.** A seam's error is raised with the
//!   context of the site it stands in: a dirty eviction's for
//!   [`FaultPoint::EvictWritten`] (§5.6 lists "every dirty eviction" as a
//!   gated operation), the pin's own for [`FaultPoint::PinHit`].

use nucleus_env::File;

use super::key::PageKey;
use super::pool::Pool;
use super::sync::Primitives;

/// The points a fault can be set at (card A-3c-B, Work 10).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    /// E5's and E6's, after the victim's write succeeded and the
    /// `EvictWritten` hook fired, before the entry set or `mark_written`: the
    /// evictor still holds the victim's exclusive latch and the gate.
    EvictWritten,
    /// P2 (a): the key is `Resident`, before the pin's count is raised, with
    /// the page table's mutex held.
    PinHit,
}

/// A fault set at one point for one page (card A-3c-B, Work 10).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fault {
    /// The point.
    pub point: FaultPoint,
    /// The page the point must act for.
    pub key: PageKey,
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// Install or remove the one-shot fault (`test-hooks` only; card
    /// A-3c-B, Work 10).
    #[cfg(feature = "test-hooks")]
    pub fn set_fault(&self, fault: Option<Fault>) {
        // The fault's mutex cannot be poisoned, since nothing under it can
        // panic; were it, nothing is installed.
        if let Ok(mut slot) = self.fault.lock() {
            *slot = fault;
        }
    }

    /// Whether the fault is set at `point` for `key`: if so, it is taken
    /// (cleared) and the site raises (card A-3c-B, Work 10). Without the
    /// `test-hooks` feature no fault can be set, and this is nothing.
    pub(crate) fn take_fault(&self, point: FaultPoint, key: PageKey) -> bool {
        #[cfg(feature = "test-hooks")]
        {
            let Ok(mut slot) = self.fault.lock() else {
                return false;
            };
            let hit = match &*slot {
                Some(fault) => fault.point == point && fault.key == key,
                None => false,
            };
            if hit {
                *slot = None;
            }
            hit
        }
        #[cfg(not(feature = "test-hooks"))]
        {
            let _ = (point, key);
            false
        }
    }
}
