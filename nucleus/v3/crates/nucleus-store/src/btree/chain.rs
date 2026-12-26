//! Overflow chains (S-STORE §6.7; cards A-5, A-5-B, A-5-E and A-5-C): the
//! chain an entry names, the one walk along its pages, and, inside a writer's
//! gated operation that holds only the entry's leaf, the compare, the build
//! and the free. The page body is [`crate::overflow`]'s.
//!
//! Invariants owned here, the walk's:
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
//!   a field [`overflow::read`] refuses; a length no chain has. An
//!   LPID that an entry or a page names is checked before the pool is asked
//!   for it ([`lpid::key`]).
//! - **C3, it ends, in memory the pages paid for**: at most
//!   [`overflow::pages`] steps, no recursion, and a chain that turns back
//!   fails at its first repeated page, whose `index` is not the one due. The
//!   data grows by the payload of each page read, never by the entry's `len`.
//!   This module bounds no `len`: `ROW_LIMIT` is the row layer's.
//! - **C4, the mark comes before the release** (§9.2 item 1): an error met
//!   under a page's latch goes through [`Pool::raise`] with the hold's
//!   context while the latch is held. A read's context marks for XX000 only
//!   ("Client reads never poison").
//! - **C5, a page is looked at before it is waited for** (§6.7 "Format";
//!   §5.3): while the caller holds the entry's leaf, the page's kind in the
//!   page table ([`Pin::seen`]) is Overflow before its latch is asked for. A
//!   damaged reference may name a tree page, and waiting for one under the
//!   leaf's latch may never end. A first LPID that names a page the
//!   operation holds, its own leaf above all, was refused before
//!   ([`of_held`]); a later page's link to that leaf is the look's to refuse.
//!   A read holds nothing while it waits, so it does not look.
//!   Tests `chain_compare_waits_for_no_tree_page`,
//!   `chain_compare_sees_a_page_freed_after_the_look`; mutants
//!   CHAIN-KIND-AFTER-LATCH, LOOK-UNMARKED, PART-UNMARKED (C4).
//!
//! Tests `chain_read_and_check`, `chain_damage_reads`
//! (`tests/btree_chain.rs`); mutants KIND-UNCHECKED, WILD-LPID-XX000,
//! ID-UNCHECKED, FREED-UNCHECKED, PROV-HEAD-READ, READ-MARKS, and
//! `overflow`'s. C1's own test is `chain_walks_hold_one_page` (card A-5-B);
//! mutants G1-PREVIOUS-PIN-KEPT, G2-CHECK-WALKS-UNDER-LEAF.
//!
//! The build's (card A-5-B; its tests are in `tests/btree_chain_write.rs`
//! and `tests/btree_chain_harness.rs`):
//! - **B1, what a build holds** (§6.7 "Building": "The build holds only the
//!   leaf"): the gate and the leaf's exclusive latch, which its caller has
//!   held since it placed the cell, and in [`ChainHeld`] at most one chain
//!   page and the pins of two MapLeafs, that of the page still to be made and
//!   that of its successor. Test `t_chain_build_shape`; mutants
//!   CHAIN-BUILD-UNDER-P, PINS-KEPT.
//! - **B2, no restart** (§5.6 "Restart": "After its first mutation an
//!   operation never restarts"): every frame the build asks for is asked for
//!   with [`Hold::mutated`], which waits; a MapLeaf that is not resident is
//!   read in place, and one that does not exist is made in place, under the
//!   operation's own gate ([`alloc::pin_mapleaf_in_place`]); and the MapLeaf
//!   of the page still to be made stays pinned whatever the allocator says of
//!   it. Tests `t_chain_build_shape`, `chain_build_makes_mapleafs`,
//!   `chain_waits_for_a_frame`, `chain_two_builds_one_mapleaf`; mutants
//!   OWN-GATE, MAPLEAF-CREATE-UNCONDITIONAL, CURRENT-MAP-DROPPED.
//! - **B3, a page is written once, in the operation's epoch** (§6.7
//!   "Immutability"; §5.6): a page's successor has its LPID before the page
//!   is made, and the page is born dirty at the gate's epoch, so it has no
//!   content of an earlier one and needs no epoch copy. Tests
//!   `chain_build_after_flip_images`, `chain_build_against_flip`; mutant
//!   BUILD-OLD-EPOCH.
//! - **B4, the build latches only pages it has just made**, by LPIDs the
//!   allocator gave. A frame that holds such an LPID's page live is damage
//!   (§5.4 "The load"), XX001, and no latch is asked for, so the build never
//!   waits for another thread's tree page. Test `chain_reinsert_is_refused`
//!   (its last part); mutant BUILD-EXISTS-LATCHED. A
//!   page that is being loaded is waited for, with no page latch but the
//!   leaf's. Test `chain_waits_for_a_frame` (its last part); mutant
//!   BUILD-LOADING-AS-DAMAGE.
//! - **B5, the mark comes before the release** (§9.2 item 1): every guard and
//!   pin of the build is in [`Op`] before the next call that can fail, so an
//!   error finds it there and `fail_stop` marks first. A cell whose first
//!   LPID is still 0 is therefore met by nobody (§6.7 "Building"). The same
//!   test; mutant BUILD-RELEASES-FIRST.
//!
//! The free's (card A-5-C; the same test files):
//! - **F-A, the reference goes first** (§5.6 I-LINK-ATOMIC; §6.7 "Freeing"):
//!   the caller has replaced or removed the cell, and holds the gate and the
//!   cell's leaf only. In [`ChainHeld`] there are at most one chain page and
//!   one MapLeaf's pin. Test `t_replace_free_shape`; mutants
//!   REPLACE-FREE-UNDER-P, DELETE-FREE-UNDER-P, FREE-MAPS-KEPT.
//! - **F-B, an open image keeps the chain** (§5.6 "When it copies"): each
//!   page is freed by `free.rs`'s [`free::page`], which copies a page with
//!   the last epoch's content before it changes. Tests
//!   `chain_after_flip_images`, `chain_replace_against_flip`; mutants
//!   FREE-NO-COPY, CHAIN-FREE-NO-COPY, FREE-FIRST-ONLY, CHAIN-NOT-FREED.
//! - **F-C, no page is freed unchecked**: C2 and C5 hold for it, its
//!   successor is read before it is freed, and an error finds its guard in
//!   [`Op`] (C4). The entry's length is checked here and not by [`of_held`]:
//!   the page count, and each page against it. Tests `chain_damage_frees`,
//!   `chain_free_refuses_a_wrong_length`,
//!   `chain_free_waits_for_no_tree_page`,
//!   `chain_free_sees_a_page_freed_after_the_look`; mutants
//!   CHAIN-KIND-AFTER-LATCH, FREE-FREED-UNCHECKED, FREE-INDEX-ZERO.
//!
//! [`ChainHeld`]: super::op::ChainHeld

use core::iter;

use nucleus_env::File;

use super::op::{Op, internal};
use super::{Events, fire};
use super::{alloc, free, lpid, read};
use crate::buf::{CreateOutcome, Hold, LpidAlloc, PageKey, Pin, PinOutcome, Pool};
use crate::codec;
use crate::entry::{self, Tag};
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
    /// The LPID of its first page, as the entry says: unchecked until
    /// [`lpid::key`] takes it.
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
/// [`StoreError::Corrupt`] (XX001) for a value that does not decode.
/// Its first LPID is checked where it is followed ([`lpid::key`]), and by
/// [`of_held`].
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
    Ok(Some(ChainRef { len, first }))
}

/// The chain that `value`, an entry of the page `named` on `op`'s path, names,
/// as [`of`], its first LPID checked for an operation that holds that path
/// ([`Op::named`]): what the operation then answers of a chain-bearing entry
/// it may not answer of damage.
///
/// # Errors
/// As [`of`] and [`lpid::key`], XX001.
pub(super) fn of_held<H: File, P: Primitives>(
    op: &Op<'_, H, P>,
    named: PageKey,
    value: &[u8],
) -> Result<Option<ChainRef>, StoreError> {
    let chain = of(value).map_err(|e| read::damaged(named, e))?;
    if let Some(chain) = &chain {
        op.named(chain.first, || {
            format!("page {named:?}: an entry's chain reference")
        })?;
    }
    Ok(chain)
}

/// How an insert stores the value it was given (S-STORE §6.7: "An entry whose
/// value exceeds `V_INLINE` stores a reference"; card A-5-B, ruling 1).
pub(super) enum Stored<'v> {
    /// The value is the cell's, as given.
    Inline(&'v [u8]),
    /// The value's data goes into a chain.
    Chained {
        /// The entry value the leaf's cell takes: tag 4, 5 or 8, the
        /// provisional header of a tag 8, the data's length, and 0 where the
        /// chain's first LPID goes.
        cell: Vec<u8>,
        /// The data, borrowed from the caller's value.
        data: &'v [u8],
    },
}

impl<'v> Stored<'v> {
    /// The form `value`, which [`entry::validate_entry`] has admitted, takes
    /// on a page whose `V_INLINE` is `v_inline`: inline up to it, and past it
    /// tag 0, 2 or 6 becomes 4, 5 or 8 (§7.3).
    ///
    /// # Errors
    /// `Invalid` for a value past `V_INLINE` whose tag holds no data.
    pub(super) fn of(value: &'v [u8], v_inline: usize) -> Result<Stored<'v>, StoreError> {
        if value.len() <= v_inline {
            return Ok(Stored::Inline(value));
        }
        let view = entry::decode_value(value)
            .map_err(|e| StoreError::Invalid(format!("the entry value does not decode: {e}")))?;
        let (tag, head) = match view.tag {
            Tag::Live => (Tag::Chain, 0),
            Tag::LiveKeyChanged => (Tag::ChainKeyChanged, 0),
            Tag::ProvLive => (Tag::ProvChain, entry::PROV_HEAD),
            other => {
                return Err(StoreError::Invalid(format!(
                    "a value of {} bytes with tag {} has no data for a chain (S-STORE §7.3)",
                    value.len(),
                    other as u8
                )));
            }
        };
        let (head, data) = view
            .body
            .split_at_checked(head)
            .ok_or_else(|| internal("a provisional value shorter than its header"))?;
        let len = u64::try_from(data.len()).map_err(|_| internal("a value past u64"))?;
        let mut body = head.to_vec();
        body.extend_from_slice(&len.to_le_bytes());
        body.extend_from_slice(&0u64.to_le_bytes());
        Ok(Stored::Chained {
            cell: entry::encode_value(tag, &body)?,
            data,
        })
    }

    /// The bytes the leaf's cell takes.
    pub(super) fn cell(&self) -> &[u8] {
        match self {
            Stored::Inline(value) => value,
            Stored::Chained { cell, .. } => cell,
        }
    }
}

/// The one walk along a chain (C1–C5): each page of `chain` in order is
/// pinned under `hold`, looked at (C5), latched shared and checked, and its
/// LPID and payload go to `take`, which says whether the walk goes on and
/// whose error ends it. Latch and pin are released before the next page is
/// pinned. Answers whether `take` saw every page.
fn follow<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    chain: ChainRef,
    hold: &Hold<'_, '_, H, P>,
    mut take: impl FnMut(u64, &[u8]) -> Result<bool, StoreError>,
) -> Result<bool, StoreError> {
    let size = usize::try_from(pool.page_size())
        .map_err(|_| pool.raise_own(internal("a page size past usize (S-STORE §2.1)")))?;
    // C4: the context of every error raised under a page's latch.
    let context = Context::from(hold);
    let mut x = chain.first;
    for index in 0..overflow::pages(chain.len, size)? {
        let key = lpid::key(pool, x, iter::empty(), || {
            format!("page {index} of a chain")
        })?;
        let pin = reach(pool, key, index, hold)?;
        let g = pin.latch_shared()?;
        let (next, bytes) =
            part(&g, g.is_freed(), key, chain.len, index).map_err(|e| pool.raise(e, context))?;
        if !take(x, bytes).map_err(|e| pool.raise(e, context))? {
            return Ok(false);
        }
        x = next;
    }
    Ok(true)
}

/// Pin page `key`, number `index` of a chain. To a caller that holds the
/// entry's leaf it is an Overflow page by the page table, or XX001, raised
/// under the pin, before anything waits for its latch (C5).
fn reach<'p, H: File, P: Primitives>(
    pool: &'p Pool<H, P>,
    key: PageKey,
    index: u32,
    hold: &Hold<'_, 'p, H, P>,
) -> Result<Pin<'p, H, P>, StoreError> {
    let pin = match pool.pin_page(key, hold)? {
        PinOutcome::Pinned(pin) => pin,
        PinOutcome::Unmapped => return Err(unmapped(key, index)),
    };
    if !hold.is_nothing() {
        let found = match pin.seen().kind {
            Some(Kind::Overflow) => return Ok(pin),
            Some(kind) => crossed(key, index, kind),
            None => unmapped(key, index),
        };
        return Err(pool.raise(found, Context::from(hold)));
    }
    Ok(pin)
}

/// What the latched page `key`, number `index` of a chain of `len` bytes,
/// says once it is checked (C2): its successor and its payload. A load
/// checked the page's id (§3.3); a resident page is checked here.
fn part(
    page: &[u8],
    freed: bool,
    key: PageKey,
    len: u64,
    index: u32,
) -> Result<(u64, &[u8]), StoreError> {
    if freed {
        // Freed between the pin and the latch.
        return Err(unmapped(key, index));
    }
    let h = page::read_header(page).map_err(|e| read::damaged(key, e))?;
    if h.kind != Kind::Overflow || PageKey::Lpid(h.id) != key {
        return Err(crossed(key, index, h.kind));
    }
    overflow::read(page, len, index).map_err(|e| read::damaged(key, e))
}

/// C2, C5: the XX001 of a chain page that is another page.
fn crossed(key: PageKey, index: u32, kind: Kind) -> StoreError {
    StoreError::Corrupt(format!(
        "page {index} of an overflow chain, {key:?}, is a {kind:?} page or another page's image \
         (S-STORE §3.1, §6.7)"
    ))
}

/// C2: the XX001 of a chain page that is not there.
fn unmapped(key: PageKey, index: u32) -> StoreError {
    StoreError::Corrupt(format!(
        "page {index} of an overflow chain, {key:?}, is unmapped or freed (S-STORE §5.4, §6.7)"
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
        Ok(true)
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
    follow(pool, chain, &Hold::nothing(), |x, _| {
        visit(x).map(|()| true)
    })?;
    Ok(())
}

/// Whether `chain` holds exactly `data` (§9.1: for tags 4, 5 and 8 "the
/// chain is compared, not its LPID"), for an operation that holds only the
/// leaf whose entry names the chain. The first difference ends it.
pub(super) fn same<H: File, P: Primitives>(
    op: &Op<'_, H, P>,
    chain: ChainRef,
    data: &[u8],
) -> Result<bool, StoreError> {
    if u64::try_from(data.len()).ok() != Some(chain.len) {
        return Ok(false);
    }
    let mut rest = data;
    follow(
        op.pool,
        chain,
        &Hold::mutated(op.gate()?),
        |_, bytes| match rest.split_at_checked(bytes.len()) {
            Some((head, tail)) if head == bytes => {
                rest = tail;
                Ok(true)
            }
            _ => Ok(false),
        },
    )
}

/// Build the chain that holds `data` (S-STORE §6.7 "Building"; B1–B5), front
/// to back, at the gate's epoch `e`, and answer its first LPID. The operation
/// holds only its leaf and is past its first mutation.
///
/// # Errors
/// What the pool raises, and [`StoreError::Corrupt`] (XX001) for a frame that
/// holds a live page under an LPID the allocator gave. The caller's operation
/// ends with it (§9.2).
pub(super) fn build<H: File, P: Primitives>(
    op: &mut Op<'_, H, P>,
    events: Events<'_>,
    e: u32,
    data: &[u8],
) -> Result<u64, StoreError> {
    let pool = op.pool;
    let fanout = pool.cmap()?.fanout();
    let size = usize::try_from(pool.page_size()).map_err(|_| internal("a page size past usize"))?;
    let len = u64::try_from(data.len()).map_err(|_| internal("a value past u64"))?;
    let n = overflow::pages(len, size)?;
    let first = allocate(op, None)?;
    let mut x = first;
    for index in 0..n {
        let next = if index.saturating_add(1) < n {
            allocate(op, Some(x / fanout))?
        } else {
            0
        };
        make(op, x, e)?;
        let page = op
            .chain
            .made
            .as_mut()
            .ok_or_else(|| internal("the build made no page"))?;
        overflow::write(page, data, index, next)?;
        op.chain.made = None;
        x = next;
    }
    op.chain.maps.clear();
    fire!(events, ChainBuilt { first, pages: n });
    Ok(first)
}

/// Take one LPID, its MapLeaf pinned in `op.chain.maps` (§5.6 "Restart": an
/// allocation "made after the operation's first mutation" pins a MapLeaf in
/// place and looks again). `current` is the MapLeaf of the page still to be
/// made: its LPIDs go first, and its pin stays even when the allocator finds
/// it with no free LPID left. The pin of any other such MapLeaf goes before
/// another is pinned.
fn allocate<H: File, P: Primitives>(
    op: &mut Op<'_, H, P>,
    current: Option<u64>,
) -> Result<u64, StoreError> {
    let pool = op.pool;
    let fanout = pool.cmap()?.fanout();
    let mut held: Vec<u64> = current.into_iter().collect();
    loop {
        match pool.alloc_lpids(1, &held, op.gate()?)? {
            LpidAlloc::Taken { lpids, pins } => {
                // The LPID is taken, and the pins are the operation's before
                // anything can fail (B5). It is one LPID, so its MapLeaf is
                // every pin's.
                op.mutated = true;
                let x = lpids.first().copied();
                let leaf = x.unwrap_or_default() / fanout;
                op.chain
                    .maps
                    .extend(pins.into_iter().map(|pin| (leaf, pin)));
                return x.ok_or_else(|| {
                    internal("the LPID allocator answered Taken with no LPID (S-STORE §4.2)")
                });
            }
            LpidAlloc::Restart(r) => {
                held.retain(|leaf| !r.emptied.contains(leaf));
                op.chain
                    .maps
                    .retain(|(leaf, _)| Some(*leaf) == current || held.contains(leaf));
                for leaf in r.leaves {
                    let pin = alloc::pin_mapleaf_in_place(pool, leaf, op.gate()?)?;
                    op.chain.maps.push((leaf, pin));
                    held.push(leaf);
                }
            }
        }
    }
}

/// Make LPID `x`'s Overflow page, born dirty at `e` and latched, into
/// `op.chain.made` (§5.4 "The load"; B3, B4).
fn make<H: File, P: Primitives>(op: &mut Op<'_, H, P>, x: u64, e: u32) -> Result<(), StoreError> {
    let pool = op.pool;
    let key = PageKey::Lpid(x);
    loop {
        let res = pool.reserve_with(&Hold::mutated(op.gate()?))?;
        match pool.create(res, key, Kind::Overflow, e)? {
            CreateOutcome::Created(page) => {
                op.chain.made = Some(page);
                return Ok(());
            }
            // A frame holds an allocated LPID's page live: damage, met
            // without a request for that page's latch (B4).
            CreateOutcome::Exists(pin, res) => {
                op.alloc_pins.push(pin);
                op.reserved.push(res);
                return Err(StoreError::Corrupt(format!(
                    "a frame holds LPID {x}'s page live where the allocator called the LPID free \
                     (S-STORE §5.4, §9.2)"
                )));
            }
            // Being loaded: wait for that load with no page latch but the
            // leaf's, no map latch and no frame of its own, then look again.
            CreateOutcome::Loading(res) => {
                drop(res);
                pool.wait_settled(key)?;
            }
        }
    }
}

/// Free `chain` (§6.7 "Freeing"), for an operation that holds only the leaf
/// from which it has removed the reference, and is past its first mutation.
/// Every page is reached and checked as the compare does before it is
/// freed, its MapLeaf pinned first (§5.6); at most one chain page and one
/// MapLeaf are held.
pub(super) fn free<H: File, P: Primitives>(
    op: &mut Op<'_, H, P>,
    events: Events<'_>,
    e: u32,
    chain: ChainRef,
) -> Result<(), StoreError> {
    let pool = op.pool;
    let fanout = pool.cmap()?.fanout();
    let size = usize::try_from(pool.page_size()).map_err(|_| internal("a page size past usize"))?;
    let n = overflow::pages(chain.len, size)?;
    let mut x = chain.first;
    for index in 0..n {
        let key = lpid::key(pool, x, iter::empty(), || {
            format!("page {index} of a chain")
        })?;
        let map = x / fanout;
        op.chain.maps.retain(|(held, _)| *held == map);
        if op.chain.maps.is_empty() {
            let pin = match pool.pin_page(PageKey::MapLeaf(map), &Hold::mutated(op.gate()?))? {
                PinOutcome::Pinned(pin) => pin,
                PinOutcome::Unmapped => return Err(unmapped(key, index)),
            };
            op.chain.maps.push((map, pin));
        }
        let pin = reach(pool, key, index, &Hold::mutated(op.gate()?))?;
        let Op {
            mutated,
            chain: held,
            gate,
            ..
        } = op;
        let gate = gate
            .as_ref()
            .ok_or_else(|| internal("the free holds no gate"))?;
        // From here the page's guard is the operation's (C4).
        let page = held.freeing.insert(pin.into_exclusive()?);
        let (next, _) = part(page, page.is_freed(), key, chain.len, index)?;
        free::page(pool, gate, mutated, events, e, page, x)?;
        held.freeing = None;
        x = next;
    }
    op.chain.maps.clear();
    fire!(
        events,
        ChainFreed {
            first: chain.first,
            pages: n,
        }
    );
    Ok(())
}
