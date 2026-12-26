//! The free of an LPID (card A-4b, Work 6; S-STORE §4.2 "Freeing" and §5.6
//! I-LINK-ATOMIC; A-3a's OBL-1 and OBL-5; card A-3c's free order): the one
//! tree operation that removes a page's last reference's other half, called
//! by the pack step on the merged page, by the root collapse on the child and
//! by `chain.rs`'s `free` on each page of a chain (card A-5-C), in the gated operation that removed the reference and after it.
//!
//! Invariants owned here:
//! - **I-LINK-ATOMIC's free half** (§5.6: "An LPID becomes mapped in the
//!   same gated operation that inserts its first reference, and unmapped in
//!   the same gated operation that removes its last, after removing it";
//!   §4.2: "The free sets the entry to slot 0"): F2 sets the entry to null
//!   under the operation's gate, after the caller unlinked the page, and
//!   F5 makes the LPID allocatable again, all in the one operation. Tests
//!   `t_free_in_the_pack_s_operation` (the log), `row_i_lpid_exact_s2`
//!   (the mapped set); mutants FREE-OUTSIDE-OP, LEAK-ON-PACK.
//! - **Both halves through `write_guard`** (§4.2: "Freeing an LPID is a
//!   mutation of the page and of its map entry, both through
//!   `write_guard`, so image `k` keeps the page's epoch-`k` content if the
//!   free happens in epoch `k+1`"; card A-7a's R18): F1 is the page's half,
//!   `write.rs`'s `mutate`, which copies a page dirty at `e − 1` before it
//!   is marked; without it such a page is freed with no copy, no eviction
//!   and no step 2 writes it, and the closing image has lost it. F2 is the
//!   entry's half, `Pool::set_entry`, which goes through `Pool::write_guard`
//!   on the MapLeaf. Test `free_after_flip_copies_the_page`; mutant
//!   FREE-SKIPS-WRITE-GUARD.
//! - **The free's order** (A-3a's OBL-5: "a freed page is marked by
//!   `mark_freed` in the free's gated operation, after its entry is set to
//!   unmapped and before its LPID becomes allocatable again"; §4.2: the
//!   frame is left "freed and not dirty"): F1 the page's mutation, F2 the
//!   entry to null, F3 the frame freed and clean, which ends §4.1's pin on
//!   its MapLeaf, F4 the home superseded, F5 the LPID released, then the
//!   `Freed` event. Test `free_order_events`; mutants FREE-BEFORE-UNMAP,
//!   FREE-LEAVES-DIRTY, FREED-FRAME-WRITTEN.
//! - **The MapLeafs are pinned first** (§5.6 "Restart": "whatever it would
//!   otherwise read under an inner page's exclusive latch (§5.3), such as
//!   the MapLeaf of an LPID it frees, it pins before that mutation"; §4.1
//!   "Residency"): the caller (`pack.rs`'s `step`; for a chain's page, whose
//!   operation holds no inner page, `chain.rs`'s `free`) pins the MapLeaf of each
//!   page this free will dirty, the freed page's included, before the
//!   operation's first mutation (a chain's: before the page's), so F1's §4.1 pin and F2's MapLeaf find it
//!   resident under the latches. Tests `t_delete_pins_freed_mapleaf_first`,
//!   `row_i_lpid_exact_s2`; mutant DELETE-RESTART-AFTER-MUTATION.
//! - **Nothing mutates a freed page** (§4.2): the free is the page's last
//!   mutation; its frame stays in the page table until an eviction drops it
//!   as a clean victim, or a creation of the LPID remakes it there
//!   (§5.4). Tests `freed_held_page_is_clean`, `row_i_lpid_exact_s2` (no
//!   `EvictWrite` names a freed LPID); mutant FREED-FRAME-WRITTEN.

use nucleus_env::File;

use super::op::Op;
use super::op::internal;
use super::write::mutate;
use super::{Events, fire};
use crate::buf::{GateHold, HeldPage, Pool};
use crate::meta::Ref;
use crate::store::StoreError;
use crate::sync::Primitives;

/// Free the LPID of the page at `at`, an index into the operation's path
/// (card A-4b, Work 6; §4.2 "Freeing"; A-3a's OBL-5; Notes Q4): the caller
/// holds the page exclusively there, has already unlinked it ("after
/// removing it", §5.6), so no reference names it, and its MapLeaf was pinned
/// before the operation's first mutation (`pack.rs`'s `step`; `at` names a
/// clean page's MapLeaf among `to_dirty`, or the page is dirty and §4.1's
/// pin keeps the MapLeaf resident). The thread holds the gate. In this
/// order, each before the next:
///
/// - **F1, the page's half of the mutation**: [`mutate`], so
///   `write_guard` copies a page whose content is at `e − 1` before the
///   frame is marked, and image `k` keeps it (§4.2, §5.6; card A-7a's R18);
/// - **F2, the entry's half**: `old = set_entry(x, NULL, gate)`, through
///   `write_guard` on the MapLeaf (A-3a's OBL-1: the entry moves under the
///   latched page's reference, I-PIN-CURRENT);
/// - **F3**: `mark_freed`, the frame clean and freed, which ends §4.1's pin
///   on its MapLeaf, after F2 because that pin kept the MapLeaf resident
///   for it;
/// - **F4**: `supersede(old, gate)`, the home freed iff its entry's epoch is
///   the gate's (§4.4), a null `old` a no-op;
/// - **F5**: `release_lpid(x)`, the bit set under the free-set lock (§4.2),
///   so the LPID is allocatable again only now that nothing names it;
/// - then `Freed { lpid: x }` fires: the thread holds the gate and still the
///   page's latch, which goes with the path when the operation ends.
///
/// Every error is raised while the page's latch is still held, before it is
/// released (§9.2 item 1), and ends the operation through `run`'s
/// `fail_stop`.
pub(super) fn lpid<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    e: u32,
    at: usize,
) -> Result<(), StoreError> {
    let pool = op.pool;
    let Op {
        mutated,
        path,
        gate,
        ..
    } = op;
    let held = path
        .get_mut(at)
        .ok_or_else(|| internal("the free names no page of the path"))?;
    let gate = gate
        .as_ref()
        .ok_or_else(|| internal("the free holds no gate"))?;
    page(pool, gate, mutated, events, e, &mut held.page, held.lpid)
}

/// Free `x`, whose page the operation holds in `held` (S-STORE §5.6 "the
/// free"): F1 to F5.
pub(super) fn page<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    gate: &GateHold<'_, H, P>,
    mutated: &mut bool,
    events: Events<'_>,
    e: u32,
    held: &mut HeldPage<'_, H, P>,
    x: u64,
) -> Result<(), StoreError> {
    // F1: the page's half, through `write_guard` where §5.6 says so.
    mutate(mutated, events, held, e)?;
    // F2: the entry's half.
    let old = pool.set_entry(x, Ref::NULL, gate)?;
    // F3: the frame, clean and freed, after the entry is unmapped.
    held.mark_freed()?;
    // F4: the home, then F5: the LPID.
    pool.supersede(old, gate)?;
    pool.release_lpid(x)?;
    fire!(events, Freed { lpid: x });
    Ok(())
}
