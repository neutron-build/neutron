//! The reader's descent (S-STORE §6.2 "Readers use shared latches, top-down.
//! They hold the parent while they latch the child"; §5.3 "A reader's hold
//! includes no page read"; §5.4 "The load" and the height bound; §6.6 "reach
//! the next leaf by re-descent"; card A-4a-B, Work 5).
//!
//! Invariants owned here:
//! - **R1, the entry check** (§9.2 item 2: "every call into the store returns
//!   the error"): a read on a marked store answers `Stopped` before it touches
//!   anything. Test `read_faults_never_poison`.
//! - **R2, the root is pinned holding nothing** (§5.3: a pin that may load is
//!   made with no latch held; §5.4 "What a pin finds": "a pin that finds a
//!   referenced LPID unmapped has found damage (XX001, §9.2)"). The height
//!   bound `H` is read at each descent from the root, and the root is depth
//!   1: a tree of exactly `H` levels reads under it. A child is
//!   checked where a cell names it, looked at once it is pinned, and asked
//!   again under its latch (`lpid.rs`); a child a pin finds unmapped is
//!   `Corrupt`. Tests `get_seek_on_built_trees`,
//!   `reader_height_bound`, `height_bound_admits_a_tree_of_h_levels`,
//!   `read_rejects_cell_naming_lpid_zero`, `read_rejects_unmapped_child`
//!   (the last three from card A-4a-B's rework).
//!   The root's name comes from [`Root`], anew at each descent, and is read
//!   again under the root's latch (§6.8 "Root names"; card A-7b-N).
//! - **R3, coupling and the cold-page restart** (§6.2; §5.3: "A reader that
//!   needs a non-resident page releases its latches, pins the page and
//!   re-descends"; §5.4 "A page being loaded is not resident"): an Inner page
//!   is latched shared, routed, and its child pinned only if resident; on
//!   `None` every latch and pin is released before the child is pinned with a
//!   call that may load or wait, made holding nothing, and the descent starts
//!   again at the root. The parent's latch is released only once the child is
//!   latched. A `SharedGuard` borrows its `Pin` and `buf` has no owned shared
//!   guard, so the descent recurses: each level's call owns its page's latch,
//!   latches its child while it still holds that, and passes the child's latch
//!   on to the next call; each level's pin stays in the frame that took it
//!   until the call below returns, at most the tree's height (§5.4's path
//!   term). The cold page's pin is kept until the next descent has pinned
//!   that page again, and an eviction of it during that descent does not get
//!   it. A child that would be pinned at depth `H + 1` stops with
//!   [`StoreError::HeightBound`] before that pin, and one of exactly `H`
//!   levels does not. Tests `reader_restarts_on_cold_child`,
//!   `reader_waits_for_load_unlatched`, `reader_height_bound`,
//!   `height_bound_admits_a_tree_of_h_levels`, `reader_keeps_its_cold_pin`
//!   (the last two from card A-4a-B's rework), `get_seek_on_built_trees`;
//!   mutants READER-IO-UNDER-LATCH, READER-WAIT-UNDER-LATCH,
//!   HEIGHT-DESCENT-UNCHECKED.
//! - **R4, the leaf's answer** (§6.1: "Every key below child `i` lies in
//!   `[sep(i−1), sep(i))`"; §6.6): `get` finds the exact key or none;
//!   `seek_ge` takes the first slot at or after `from`, and when the leaf has
//!   none it descends again from the leaf's bound, the tightest upper bound
//!   the path gave (bounds nest), an entry equal to the bound lying in the
//!   right subtree. Each re-descent starts at a strictly larger key, so the
//!   loop ends. A bound belongs to one descent: each starts under none, the
//!   one after a cold page's restart included (card SCALE-1). Tests
//!   `get_seek_on_built_trees`, `seek_ends_under_no_bound`; mutants
//!   SEEK-BOUND-EXCLUSIVE, BOUND-NOT-STARTED, BOUND-STARTED-ONCE.
//! - **A read never poisons** (§9.2: "Client reads never poison on damage they
//!   meet in what the device returned"; §5.4: the height bound's 53200 "which a
//!   client read returns to its caller"): a read raises nothing of its own,
//!   and an XX000 a lower layer raised, which marked already, is returned
//!   after the read dropped what it holds, then the broadcast is made (§9.2
//!   item 4). A `Corrupt` of the read's marks nothing and broadcasts
//!   nothing. Tests `read_faults_never_poison`,
//!   `read_broadcasts_after_releasing` (card A-4a-B's rework: the broadcast
//!   after the release), `read_rejects_cell_naming_lpid_zero`,
//!   `read_rejects_unmapped_child`; mutant READ-POISONS.

use core::iter;

use nucleus_env::File;

use super::roots::{self, Root, Rooted};
use super::{EntryPair, Events, fire, lpid};
use crate::buf::{Hold, PageKey, Pin, PinOutcome, Pool, SharedGuard};
use crate::page::{Body, PageKind};
use crate::poison::ENGINE_INVARIANT;
use crate::store::StoreError;
use crate::sync::Primitives;

/// What a read does with an error of a lower layer's (the fail-stop table in
/// the module doc): by the time an error reaches the read's entry point every
/// guard and pin of the read is dropped, so an XX000, which the lower layer
/// marked already, and a `Stopped` are followed by the broadcast now, after
/// the release (§9.2 item 4: "the poisoner releases every latch, pin, the gate
/// ... and **then** broadcasts"), as [`Pool::wake_after`] says. Nothing is
/// raised: a client read's `Corrupt`, `Env` and `HeightBound` mark nothing.
pub(crate) fn read_error<H: File, P: Primitives>(pool: &Pool<H, P>, e: StoreError) -> StoreError {
    if matches!(e, StoreError::Stopped(_)) || e.sqlstate() == ENGINE_INVARIANT {
        pool.wake_after(&e);
    }
    e
}

/// Pin `key` holding nothing (§5.3: "A reader's hold includes no page read"):
/// the pin may load and wait. `Unmapped` is damage, XX001, for a caller in a
/// quiet store (`check.rs`): no operation has freed the page since it was named
/// (§5.4 "What a pin finds"; §9.2).
pub(super) fn pin<'p, H: File, P: Primitives>(
    pool: &'p Pool<H, P>,
    key: PageKey,
) -> Result<Pin<'p, H, P>, StoreError> {
    match pool.pin_page(key, &Hold::nothing())? {
        PinOutcome::Pinned(p) => Ok(p),
        PinOutcome::Unmapped => Err(lpid::unmapped(key)),
    }
}

/// Pin the root `key`, whose LPID `x` the name `root` gave, holding nothing: a
/// drop may have freed it meanwhile, so one that is unmapped is damage only if
/// the name still holds (§6.8 "Root names"; card A-7b-N). `None` if it does not:
/// the next descent finds the tree gone.
fn pin_root<'p, H: File, P: Primitives>(
    pool: &'p Pool<H, P>,
    key: PageKey,
    (root, x): (Root<'_, P>, u64),
) -> Result<Option<Pin<'p, H, P>>, StoreError> {
    match pool.pin_page(key, &Hold::nothing())? {
        PinOutcome::Pinned(p) => Ok(Some(p)),
        PinOutcome::Unmapped if !root.still(x) => Ok(None),
        PinOutcome::Unmapped => Err(lpid::unmapped(key)),
    }
}

/// A page-parsing error, named by the page it was found in (PLAN-v3 §6.1:
/// corruption returns XX001 with context).
pub(super) fn damaged(key: PageKey, e: StoreError) -> StoreError {
    StoreError::Corrupt(format!("page {key:?}: {e}"))
}

/// What one descent from the root ended with.
enum Descent {
    /// A leaf was reached: the entry it answers, `None` if it has none (R4).
    Leaf(Option<EntryPair>),
    /// A child page is not resident (R3): the descent returned up the
    /// recursion and every guard and pin of it is dropped.
    Cold(PageKey),
}

/// The leaf's upper bound as a descent finds it (R4): the separator of the
/// deepest cell it went through that is not a right-most child. One buffer
/// serves every level, every restart and every re-descent of a `seek_ge`
/// (card SCALE-1), so a level copies bytes and allocates none once the buffer
/// has held a separator as long.
#[derive(Default)]
struct Bound {
    /// The separator's bytes; they mean nothing unless `known`.
    key: Vec<u8>,
    /// Whether this descent went through a cell that has a separator.
    known: bool,
}

impl Bound {
    /// A new descent starts: it is under no bound yet.
    fn start(&mut self) {
        self.known = false;
    }

    /// The descent goes through the cell whose separator is `sep`. Bounds
    /// nest, so the deeper one is the tighter one and replaces the other.
    fn tighten(&mut self, sep: &[u8]) {
        self.key.clear();
        self.key.extend_from_slice(sep);
        self.known = true;
    }
}

/// The entry value of the exact entry key `key` (card A-4a-B, Work 5; the
/// handle made the entry check).
pub(super) fn get<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    root: Root<'_, P>,
    key: &[u8],
    events: Events<'_>,
) -> Result<Rooted<Option<Vec<u8>>>, StoreError> {
    // R4 for `get`: the exact key, or none; the bound is not used.
    match once(pool, root, key, events, None) {
        Ok(found) => Ok(found.map(|entry| entry.map(|(_, value)| value))),
        Err(e) => Err(read_error(pool, e)),
    }
}

/// The first entry at or after `from`, or `None` (card A-4a-B, Work 5; the
/// handle made the entry check).
pub(super) fn seek_ge<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    root: Root<'_, P>,
    from: &[u8],
    events: Events<'_>,
) -> Result<Rooted<Option<EntryPair>>, StoreError> {
    let mut from = from.to_vec();
    let mut bound = Bound::default();
    loop {
        match once(pool, root, &from, events, Some(&mut bound)) {
            Ok(Rooted::Gone) => return Ok(Rooted::Gone),
            Ok(Rooted::Live(Some(entry))) => return Ok(Rooted::Live(Some(entry))),
            // R4: no slot at or after `from` in its leaf: none when the leaf
            // is under no bound, else the next descent starts at the bound.
            // An entry equal to the bound belongs to the right subtree (§6.1),
            // so the bound itself is the new `from`.
            Ok(Rooted::Live(None)) if !bound.known => return Ok(Rooted::Live(None)),
            Ok(Rooted::Live(None)) => core::mem::swap(&mut from, &mut bound.key),
            Err(e) => return Err(read_error(pool, e)),
        }
    }
}

/// One descent from the root (R2–R4), its cold-page restarts included: the
/// leaf's entry, `None` if it has none. With a `bound` the leaf answers its
/// first entry at or after `key` and `bound` ends as the leaf's upper bound;
/// with none it answers `key` itself, and no bound is copied (`get` uses
/// none).
fn once<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    root: Root<'_, P>,
    key: &[u8],
    events: Events<'_>,
    mut bound: Option<&mut Bound>,
) -> Result<Rooted<Option<EntryPair>>, StoreError> {
    // What a restart keeps of the page it found cold, until the next descent
    // has pinned that page again or passed it (§5.4's path term).
    let mut cold: Option<lpid::Cold<H, P>> = None;
    loop {
        // R2: the bound, then the root, pinned holding nothing and latched.
        // The block ends the root's pin with the descent.
        let h_max = pool.height_bound();
        if let Some(b) = bound.as_deref_mut() {
            b.start();
        }
        // The name anew at each descent (§6.8 "Root names").
        let Some(x) = root.read(events) else {
            return Ok(Rooted::Gone);
        };
        let found = {
            let root_key = lpid::key(pool, x, iter::empty(), || "the tree's root".into())?;
            let Some(root_pin) = pin_root(pool, root_key, (root, x))? else {
                continue;
            };
            let root_latch = root_pin.latch_shared()?;
            // The entry again, before anything of the page is read.
            if !root.still(x) {
                continue;
            }
            roots::sound(&root_latch, root_latch.is_freed(), root_key)?;
            level(
                root_latch,
                pool,
                key,
                (1, h_max),
                bound.as_deref_mut(),
                cold.as_ref(),
            )
        };
        // The descent has ended, and with it every latch and pin of it but the
        // cold page's: that pin goes before any other is taken.
        drop(cold.take());
        match found? {
            Descent::Leaf(found) => return Ok(Rooted::Live(found)),
            Descent::Cold(cold_page) => {
                // R3: every latch and pin of the descent is released, and
                // nothing is held when the page is read: the event says so.
                fire!(events, ReaderRestart { cold: cold_page });
                // One that is unmapped by now may have been merged away: the
                // next descent judges it (`lpid.rs`, N5).
                cold = Some(lpid::Cold::pin(pool, cold_page)?);
            }
        }
    }
}

/// One level of the descent, R3 and R4, on the page under `g`, a shared latch
/// this call owns, at `depth` from the root (the root is depth 1), under the
/// bound `bound` the path above gave (`None`: an exact read, [`once`]). The
/// page's header is parsed once, here, under the latch; the [`Body`] borrows
/// `g`, so it ends before `g` is released. The caller owns the page's pin and keeps
/// it until this call returns, so every ancestor's pin lives while the pages
/// below it are read: at most the tree's height (§5.4's path term). `cold` is
/// what the last restart keeps: a child that is not resident and that it found
/// unmapped is judged here, under `g` (`lpid.rs`, N5).
fn level<H: File, P: Primitives>(
    g: SharedGuard<'_, H, P>,
    pool: &Pool<H, P>,
    key: &[u8],
    (depth, h_max): (u32, u32),
    mut bound: Option<&mut Bound>,
    cold: Option<&lpid::Cold<'_, H, P>>,
) -> Result<Descent, StoreError> {
    let named = g.key();
    let body = Body::parse(&g).map_err(|e| damaged(named, e))?;
    let nslots = body.header().nslots;
    match body.header().kind {
        PageKind::Leaf => {
            // R4: the exact key, or the first slot at or after the point.
            let found = match body.leaf_find(key).map_err(|e| damaged(named, e))? {
                Ok(i) => Some(cell(&body, named, i)?),
                Err(pos) if bound.is_some() && pos < nslots => Some(cell(&body, named, pos)?),
                Err(_) => None,
            };
            Ok(Descent::Leaf(found))
        }
        PageKind::Inner => {
            // R3: route; the tightest upper bound is the separator of the
            // chosen cell unless it is the right-most child, since bounds
            // nest.
            let (cell_index, child) = body.inner_route(key).map_err(|e| damaged(named, e))?;
            if let Some(b) = bound.as_deref_mut()
                && cell_index < nslots
            {
                b.tighten(
                    body.inner_cell(cell_index)
                        .map_err(|e| damaged(named, e))?
                        .1,
                );
            }
            // A descent that would pin a page at depth `H + 1` stops with
            // 53200 before that pin (§5.4).
            let next_depth = depth.saturating_add(1);
            if next_depth > h_max {
                return Err(StoreError::HeightBound {
                    depth: next_depth,
                    bound: h_max,
                });
            }
            // The parent is the one page this thread holds latched.
            let child_key = lpid::key(pool, child.0, iter::once(named), || {
                format!("page {named:?}: cell {cell_index}")
            })?;
            match pool.pin_resident(child_key)? {
                // The child is resident: it is latched while its parent still
                // is, and only then is the parent's latch released (§6.2: "They
                // hold the parent while they latch the child"). The parent's
                // pin stays with the caller until the child's call returns.
                Some(child_pin) => {
                    lpid::look(&child_pin, || format!("page {named:?}: cell {cell_index}"))?;
                    let child_latch = child_pin.latch_shared()?;
                    lpid::live(child_latch.is_freed(), child_key, || {
                        format!("page {named:?}: cell {cell_index}")
                    })?;
                    drop(g);
                    level(child_latch, pool, key, (next_depth, h_max), bound, cold)
                }
                // Not resident, a page being loaded included (§5.4 "The
                // load"): return up the recursion, which releases every latch
                // and pin, before anything is pinned.
                None => {
                    // While this page, which names the child, is latched.
                    if let Some(cold) = cold {
                        cold.judge(pool, child_key)?;
                    }
                    Ok(Descent::Cold(child_key))
                }
            }
        }
    }
}

/// Copy leaf cell `i`'s key and value out.
fn cell(body: &Body<'_>, named: PageKey, i: usize) -> Result<EntryPair, StoreError> {
    let (k, v) = body.leaf_cell(i).map_err(|e| damaged(named, e))?;
    Ok((k.to_vec(), v.to_vec()))
}
