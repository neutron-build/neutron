//! Overflow chains (S-STORE §6.7; card A-5): the chain an entry names, and
//! the one walk along its pages. This card reads; the build is card A-5-B's
//! and the free card A-5-C's. The page body is [`crate::overflow`]'s.
//!
//! Invariants owned here:
//! - **C1, what a walk holds** (§6.7 "Reading without the leaf latch"; §5.3):
//!   one pin and its shared latch while it takes one page's payload, and
//!   nothing between two pages. A read takes no gate and holds nothing else,
//!   so each of its pins may load and wait. What keeps the chain between two
//!   pages is the caller's registered snapshot `S ≥ W` ("a version that a
//!   registered snapshot reads cannot lose its chain while the reader holds
//!   that registration"). The store cannot check that. A caller without one
//!   may find a page freed, which is XX001, or taken by another chain.
//! - **C2, every damage is XX001 and ends the walk** (§9.2; §3.1; §5.4 "What
//!   a pin finds"): a page that is unmapped, freed, or of another kind or id;
//!   a field [`overflow::read`] refuses; a length no chain has; a first LPID
//!   of 0; and an LPID past every map position, which the pool alone would
//!   call `Invalid`. That is XX000, which would poison the store from a
//!   client's read, though what failed is a check of the device's bytes.
//! - **C3, it ends, in memory the pages paid for**: at most
//!   [`overflow::pages`] steps, no recursion, and a chain that turns back
//!   fails at its first repeated page, whose `index` is not the one due. The
//!   data grows by the payload of each page read, never by the entry's `len`.
//!   This module bounds no `len`: `ROW_LIMIT` is the row layer's.
//! - **C4, the mark comes before the release** (§9.2 item 1): an error met
//!   under a page's latch goes through [`Pool::raise`] with the hold's
//!   context while the latch is held. A read's context marks for XX000 only
//!   ("Client reads never poison").
//!
//! Tests `chain_read_and_check`, `chain_damage_reads`
//! (`tests/btree_chain.rs`); mutants KIND-UNCHECKED, WILD-LPID-XX000,
//! FIRST-ZERO, ID-UNCHECKED, FREED-UNCHECKED, PROV-HEAD-READ, READ-MARKS, and
//! `overflow`'s.

use nucleus_env::File;

use super::op::internal;
use super::read;
use crate::buf::{Hold, PageKey, PinOutcome, Pool};
use crate::codec;
use crate::entry;
use crate::overflow;
use crate::page::{self, Kind};
use crate::poison::Context;
use crate::store::StoreError;
use crate::sync::Primitives;

/// A chain as its entry names it (S-STORE §7.3, tags 4, 5 and 8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ChainRef {
    /// The bytes the chain holds, as the entry says: [`overflow::pages`]
    /// refuses a length no chain has, 0 among them.
    len: u64,
    /// The LPID of its first page; not 0.
    first: u64,
}

/// The bytes of a chain's reference in an entry value (§7.3): `len u64,
/// first LPID u64`, the end of the body of tags 4, 5 and 8. Tag 8's
/// provisional header stands before them.
const REFERENCE: usize = 16;

/// The chain the entry value `value` names (§7.3), or `None` for a value
/// that names none.
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) for a value that does not decode and for
/// a first LPID of 0 (C2).
pub(super) fn of(value: &[u8]) -> Result<Option<ChainRef>, StoreError> {
    let view = entry::decode_value(value)?;
    if !view.holds_chain() {
        return Ok(None);
    }
    // `decode_value` checked the body's length by its tag; were it short,
    // the reads below would answer `Corrupt`.
    let at = view.body.len().saturating_sub(REFERENCE);
    let len = codec::get_u64(view.body, at)?;
    let first = codec::get_u64(view.body, at.saturating_add(8))?;
    if first == 0 {
        return Err(StoreError::Corrupt(format!(
            "an entry names an overflow chain of {len} bytes whose first page is LPID 0, which \
             is null (S-STORE §1, §6.7)"
        )));
    }
    Ok(Some(ChainRef { len, first }))
}

/// The one walk along a chain (C1–C4): each page of `chain` in order is
/// pinned under `hold`, latched shared and checked, and its LPID and payload
/// go to `take`, whose error ends the walk. Latch and pin are released
/// before the next page is pinned.
fn follow<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    chain: ChainRef,
    hold: &Hold<'_, '_, H, P>,
    mut take: impl FnMut(u64, &[u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let size = usize::try_from(pool.page_size())
        .map_err(|_| pool.raise_own(internal("a page size past usize (S-STORE §2.1)")))?;
    // C4: the context of every error raised under a page's latch.
    let raise = |e: StoreError| pool.raise(e, Context::from(hold));
    let mut x = chain.first;
    for index in 0..overflow::pages(chain.len, size)? {
        // `x` is not 0: `of` refused a first page of 0, and `overflow::read`
        // a next page of 0 before the last.
        mappable(pool, x, index)?;
        let key = PageKey::Lpid(x);
        let pin = match pool.pin_page(key, hold)? {
            PinOutcome::Pinned(pin) => pin,
            PinOutcome::Unmapped => return Err(unmapped(x, index)),
        };
        let g = pin.latch_shared()?;
        if g.is_freed() {
            // Freed between the pin and the latch: C1's caller without a
            // registered snapshot.
            return Err(raise(unmapped(x, index)));
        }
        named_overflow(&g, x).map_err(|e| raise(read::damaged(key, e)))?;
        let (next, bytes) =
            overflow::read(&g, chain.len, index).map_err(|e| raise(read::damaged(key, e)))?;
        take(x, bytes).map_err(raise)?;
        x = next;
    }
    Ok(())
}

/// C2: page `x`'s header says Overflow and `x` (§3.1). A load checked the
/// id (§3.3); a resident page is checked here.
fn named_overflow(page: &[u8], x: u64) -> Result<(), StoreError> {
    let h = page::read_header(page)?;
    if h.kind != Kind::Overflow || h.id != x {
        return Err(StoreError::Corrupt(format!(
            "an overflow chain names it, and its header says {:?} with id {} (S-STORE §3.1, §6.7)",
            h.kind, h.id
        )));
    }
    Ok(())
}

/// C2: LPID `x`, which page `index` of a chain is to be, has a MapLeaf
/// position (§3.1). One that has none cannot be mapped.
fn mappable<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    x: u64,
    index: u32,
) -> Result<(), StoreError> {
    let leaf = x / pool.cmap()?.fanout();
    PageKey::MapLeaf(leaf)
        .header_id()
        .map(|_| ())
        .map_err(|_| unmapped(x, index))
}

/// C2: the XX001 of a chain page that is not there.
fn unmapped(x: u64, index: u32) -> StoreError {
    StoreError::Corrupt(format!(
        "page {index} of an overflow chain, LPID {x}, is unmapped or freed (S-STORE §5.4, §6.7)"
    ))
}

/// The data of `chain`, for a caller that holds no latch, no pin and no gate
/// and has registered the snapshot that reads the entry (C1).
pub(super) fn data<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    chain: ChainRef,
) -> Result<Vec<u8>, StoreError> {
    let mut out: Vec<u8> = Vec::new();
    follow(pool, chain, &Hold::nothing(), |_, bytes| {
        out.try_reserve(bytes.len())
            .map_err(|e| StoreError::OutOfMemory(format!("an overflow chain's data: {e}")))?;
        out.extend_from_slice(bytes);
        Ok(())
    })?;
    Ok(out)
}

/// Give the LPID of each page of `chain`, once the page is checked, to
/// `visit`, for a caller that holds nothing (`check.rs`).
pub(super) fn walk<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    chain: ChainRef,
    mut visit: impl FnMut(u64) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    follow(pool, chain, &Hold::nothing(), |x, _| visit(x))
}
