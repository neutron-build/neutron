//! The allocation seam (card A-3c-C, Work 3; S-STORE §5.7 "reserved at open
//! (R-1), so a checkpoint allocates none of it"; §13 step 2: "The list lives
//! in memory outside the pool, reserved at open (§5.7)"; §15's allocation
//! variant of `t_step2_waits_for_claimed_copy`: "a hook that fails any
//! allocation the image-record list or a map-phase buffer makes after open;
//! the checkpoint completes", whose mutant is IMAGE-LIST-GROWS).
//!
//! Invariants owned here:
//! - **The checkpoint's buffers allocate at open, and never again** (§5.7;
//!   BUF-FIXED's rule for the memory outside the pool): the image-record
//!   list's four arrays (`imagelist`), and later the reserve's tables and the
//!   map phase's buffers (cards A-3c-C-B and A-3c-C-C), are allocated at
//!   construction through [`reserve_exact`] and [`boxed_slice`], and no path
//!   of `buf` grows them. The seam is how a test sees that: once
//!   `Pool::set_fail_alloc_after_open` sets its flag, every later call
//!   through it fails with 53200 before the allocator is asked, so a correct
//!   checkpoint, which allocates nothing, completes. Test
//!   `list_reserved_at_open`; mutants LIST-ALLOC-LAZY (this card) and
//!   IMAGE-LIST-GROWS (S-STORE's, judged at A-3c-C-D).
//! - **A failed allocation is 53200, never a panic** (N16; R-1-memory §2.1
//!   "never OOMs"): `try_reserve_exact`'s error is [`StoreError::OutOfMemory`],
//!   as `Pool::build`'s are. A constructor marks nothing (card A-3c-B, Work
//!   3.7): it returns the error unraised.
//! - **The flag is the sync layer's atomic** (S-STORE §15: every atomic of
//!   the store code a model test runs "goes through one sync layer"). The
//!   facade exports no boolean atomic, so the flag is its `AtomicU64`,
//!   holding 0 or 1: the card's `AtomicBool` of the facade.

use std::collections::TryReserveError;

use nucleus_env::File;

use super::pool::Pool;
use super::sync::{AtomicU64, Primitives};
use crate::store::StoreError;

/// The seam the checkpoint's buffers allocate through (card A-3c-C, Work 3):
/// one flag, `fail_after_open`, and nothing else. It allocates nothing.
pub(crate) struct AllocSeam<P: Primitives> {
    /// Whether every allocation through the seam is refused: 0 no, 1 yes.
    /// Set only by the `test-hooks` seam `Pool::set_fail_alloc_after_open`.
    fail_after_open: AtomicU64<P>,
}

impl<P: Primitives> AllocSeam<P> {
    /// A seam whose flag is clear: allocations go to the allocator.
    pub(crate) fn new() -> AllocSeam<P> {
        AllocSeam {
            fail_after_open: AtomicU64::new(0),
        }
    }

    /// Whether the flag refuses every allocation.
    fn failing(&self) -> bool {
        self.fail_after_open.load() != 0
    }
}

/// The refusal of an allocation while the seam's flag is set: 53200 (N16).
fn flagged() -> StoreError {
    StoreError::OutOfMemory(
        "the checkpoint's buffers: an allocation after open, which the seam's flag refuses \
         (S-STORE §5.7, §15)"
            .into(),
    )
}

/// The error of a reservation the allocator refused: 53200 (N16), never an
/// abort.
fn failed(e: TryReserveError) -> StoreError {
    StoreError::OutOfMemory(format!(
        "the checkpoint's buffers: a reservation the allocator refused: {e}"
    ))
}

/// Reserve room for `n` more elements of `v` without growing it (card
/// A-3c-C, Work 3): `try_reserve_exact`, so a failure is 53200 and never an
/// abort. While the seam's flag is set, the call refuses before the
/// allocator is asked and `v` is unchanged.
///
/// # Errors
///
/// [`StoreError::OutOfMemory`] (53200) if the flag is set or the reservation
/// fails.
pub(crate) fn reserve_exact<T, P: Primitives>(
    v: &mut Vec<T>,
    n: usize,
    seam: &AllocSeam<P>,
) -> Result<(), StoreError> {
    if seam.failing() {
        return Err(flagged());
    }
    v.try_reserve_exact(n).map_err(failed)
}

/// A boxed slice of `n` elements, each `fill` (card A-3c-C, Work 3), made
/// with one reservation: [`reserve_exact`]'s refusals, and nothing allocated
/// while the seam's flag is set.
///
/// # Errors
///
/// As [`reserve_exact`].
pub(crate) fn boxed_slice<T: Clone, P: Primitives>(
    n: usize,
    fill: T,
    seam: &AllocSeam<P>,
) -> Result<Box<[T]>, StoreError> {
    if seam.failing() {
        return Err(flagged());
    }
    // Reserved whole, then filled: the fill clones into room that is already
    // held, so it allocates nothing, and the box takes the vector as it is.
    let mut v: Vec<T> = Vec::new();
    v.try_reserve_exact(n).map_err(failed)?;
    v.resize(n, fill);
    Ok(v.into_boxed_slice())
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// Set or clear the flag of the pool's allocation seam (`test-hooks`
    /// only; card A-3c-C, Work 3): the seam of S-STORE §15's allocation
    /// variant of `t_step2_waits_for_claimed_copy`, "a hook that fails any
    /// allocation the image-record list or a map-phase buffer makes after
    /// open". Set after a write-back pool is built, it makes every later
    /// allocation through the seam fail with 53200; a correct checkpoint
    /// allocates none (S-STORE §5.7), so it completes. It exists solely so
    /// this crate's own tests can prove that, and no workspace crate other
    /// than nucleus-store may reference it.
    ///
    /// # Errors
    ///
    /// [`StoreError::Invalid`] on a pool without write-back, which has no
    /// seam: raised (XX000 marks), as every write-back call's is.
    #[cfg(feature = "test-hooks")]
    pub fn set_fail_alloc_after_open(&self, on: bool) -> Result<(), StoreError> {
        let wb = self.writeback()?;
        wb.list.seam.fail_after_open.store(u64::from(on));
        Ok(())
    }
}
