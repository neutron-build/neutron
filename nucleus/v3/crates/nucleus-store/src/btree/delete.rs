//! `delete` (card A-4b, Work 7; S-STORE §6.2's coupling, §6.5 "Who calls
//! pack", §3.2, §9.1, §9.2): one entry removed from its leaf in one gated
//! operation, packing the leaf with a neighbour when the removal leaves it
//! under `U/4` and the descent still holds the parent.
//!
//! Invariants owned here:
//! - **The write-side check is XX000** (§3.2: "Apply never sees it"; §9.2: an
//!   error of another class inside a gated operation is an engine invariant
//!   violation; A-2-F3): D1 refuses an entry key past `K_MAX` with `Invalid`
//!   naming it, through `fail_stop`, before the gate, as `insert`'s W1
//!   does. Test `delete_size_checks_every_page_size`; mutant
//!   DELETE-SIZE-CHECK-OFF.
//! - **An absent key changes nothing** (§9.1; §5.6 "Acquisition": the gate is
//!   held "from its first page mutation to its last"): D4 reads the leaf on
//!   an owned copy; an absent key answers `Absent` with no `FirstMutation`
//!   and `GateReleased { mutated: false }`. Test
//!   `delete_removes_and_absent_is_nothing`.
//! - **The delete's coupling** (§6.5 "Who calls pack": a delete that
//!   descends from the root under latch coupling "may pack the affected leaf
//!   with its right neighbour, or its left neighbour if it is the rightmost
//!   child, when `used < U/4`, while it still holds the parent"; Work 4's
//!   `Safe::Delete`; card A-4b's SF-2, the removal counted): the descent
//!   keeps the leaf's parent unless the leaf cannot fall under `U/4` from
//!   one delete, and D5 packs iff the parent is held and the leaf's copy,
//!   the removal made, is under `U/4`; the neighbour is the right one, or
//!   the left one when the leaf is the rightmost child, never otherwise. A
//!   leaf that is its parent's only child has no neighbour and no pack
//!   (SF-5). Tests `delete_coupling_keeps_the_parent_it_needs` (the
//!   structure: the root's pins and the `PackReady` events),
//!   `row_i_lpid_exact_s2` (delete 11: the left neighbour of a rightmost
//!   leaf, `Full`); mutants DELETE-SAFE-LAX, DELETE-PACK-LEFT-FIRST,
//!   DELETE-NO-PACK.
//! - **The latch order at a left pack** (§6.5: "The two leaves are latched
//!   left to right: to pack with the left neighbour, it releases the leaf
//!   and, still holding the parent exclusively, latches the neighbour and
//!   then the leaf"; §6.2; I-LATCH's PACK-RIGHT-FIRST, judged at A-4c on
//!   this site): D5's left case takes a second pin on the leaf, so it is
//!   never found cold, releases its latch, latches the neighbour and the
//!   leaf again in that order, and makes the leaf's copy and the removal
//!   again from the new latch; under the parent's latch the key is still
//!   there, and its absence is an engine invariant violation. Tests
//!   `delete_coupling_keeps_the_parent_it_needs` (the left pack's outcome),
//!   `delete_restarts_on_cold_neighbour` (the left case).
//! - **The cold neighbour's restart** (§5.3: "An operation that needs a
//!   non-resident page releases its latches, pins the page (loading it), and
//!   restarts from the root"; §5.4's path term: the cold pin lasts "until
//!   the retry's descent reaches or passes it"): a neighbour that is not
//!   resident restarts with `ColdPage { key, depth: page_depth + 1 }`; the
//!   `+ 1` keeps the cold pin past the retry's own leaf, which the descent
//!   latches at `page_depth`, so the neighbour is still resident when D5
//!   latches it, and the pin goes only once the path holds it. Test
//!   `delete_restarts_on_cold_neighbour`; mutant COLD-NEIGHBOUR-PIN-DROPPED.
//! - **The restart rule** (§5.6 "Restart": "An operation restarts only
//!   before its first mutation"; the MapLeaf of each page it will dirty is
//!   pinned before it): D3 and D5 restart, and so does the pack's pinning of
//!   a cold MapLeaf; without a pack D7 pins the leaf's MapLeaf first, and
//!   with one `pack::step` pins the MapLeafs of every page it changes or
//!   frees, the caller's leaf included. From the removal on no restart is
//!   made. Tests `t_delete_pins_freed_mapleaf_first`,
//!   `delete_restarts_on_cold_neighbour`; mutant DELETE-RESTART-AFTER-MUTATION.
//! - **A delete allocates nothing** (§5.4's three per-thread terms; §6.4):
//!   no frame is reserved and no LPID is taken; the MapLeafs pinned for the
//!   pages it frees are §5.4's third term. Test `row_i_lpid_exact_s2`
//!   (`leak_check` at each delete).
//! - **A chain-bearing entry** (§6.7 "Freeing": "A chain is freed **in the
//!   same gated operation** that deletes its entry"; card A-5-C): such a
//!   delete never packs. It releases every ancestor, pins the leaf's
//!   MapLeaf, which may restart, removes the cell and frees the chain
//!   ([`chain::free`]) under the leaf's latch alone. Tests
//!   `t_replace_free_shape`, `chain_after_flip_images`; mutants
//!   DELETE-FREE-UNDER-P, DELETE-CHAIN-LEFT.
//! - **The inner re-descent** (§6.5 "Who calls pack", inner pages: those
//!   "whose `used` falls below `U/4` after a pack removed a child are packed
//!   under their parent, by a **re-descent** that latches the parent first.
//!   Nothing ever latches a parent after its child (I-LATCH). After a
//!   delete, they pack the same way as the leaf (the right neighbour, or
//!   the left one for a rightmost child)"; card A-4b-B, Work 5, Notes Q3
//!   and SF-5): a merge is the one outcome that removes a child, so only
//!   after one does the delete re-descend, once per level from the leaf's
//!   parent up, each level a gated operation of its own that names its page
//!   by the deleted key and its level and packs it through `pack::step`
//!   with the neighbour `latch_neighbour` latches; a level that names the
//!   root, a page at or above `U/4` and a parent's only child end the loop
//!   with nothing changed. Test `delete_cascades_to_the_root` (card
//!   A-4b-B); mutant DELETE-NO-CASCADE.
//! - **Fail-stop** (§9.2; the module doc's table): every error inside the
//!   operation, from the gate's first acquisition to its end, ends it
//!   through `Pool::fail_stop`, which marks before the context's release;
//!   `delete`'s own are `Corrupt` for a tree page that fails to decode or a
//!   cell that names a page `lpid.rs` refuses, `HeightBound` for a descent past the pool's bound,
//!   and `Internal` for a plan/apply drift or a restart after a mutation.
//!   Tests `delete_size_checks_every_page_size` (the mark),
//!   `delete_removes_and_absent_is_nothing` (no mark on a clean path).

use nucleus_env::File;

use super::chain::{self, ChainRef};
use super::op::{Cause, Held, Op, Progress, internal};
use super::pack::{self, Sides};
use super::roots::{Root, Rooted};
use super::write::{self, Safe, damaged, descend, mutate, pin_mapleafs};
use super::{Deleted, Events, PackOutcome, fire};
use crate::buf::{PageKey, Pool};
use crate::page::{self, PageKind};
use crate::store::{PageId, StoreError};
use crate::sync::Primitives;

/// [`BTree::delete`](super::BTree::delete)'s operation (card A-4b, Work 7;
/// card A-4b-B, Work 5): D1, the entry check and the key's size, then the
/// attempts until one ends D4–D7; then, while the last pack merged, one
/// gated operation per level for the inner pages the merge left under
/// `U/4` (§6.5 "Inner pages").
pub(super) fn delete<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    root: Root<'_, P>,
    key: &[u8],
    was: Option<&[u8]>,
    events: Events<'_>,
) -> Result<Rooted<Deleted>, StoreError> {
    // D1: the entry check (the fail-stop table), then the key's size, an
    // engine invariant violation since "Apply never sees it" (§3.2), raised
    // before the gate is acquired.
    pool.poison().check()?;
    if let Err(refused) = key_check(pool, key) {
        return Err(pool.fail_stop(refused, ()));
    }
    let op = Op::new(pool, 0);
    let first = match op.run(events, |op, events| attempt(op, events, root, key, was))? {
        Rooted::Live(first) => first,
        Rooted::Gone => return Ok(Rooted::Gone),
    };
    // §6.5 "Inner pages": "Inner pages whose `used` falls below `U/4` after
    // a pack removed a child are packed under their parent, by a re-descent
    // that latches the parent first". A merge is the one outcome that
    // removes a child; each level is one gated operation, from the leaf's
    // parent up, at most `h_max` of them (card A-4b-B, Work 5). A level the
    // last descent's height already shows to be the root's ("`X` is the
    // root (`level ≥ h`)") ends the loop before any gate is taken.
    let h_max = pool.height_bound();
    let mut merged = first.merged;
    let mut height = first.height;
    let mut level = 2u32;
    let mut rounds = 0u32;
    while merged && level < height && rounds < h_max {
        rounds = rounds.saturating_add(1);
        let op = Op::new(pool, 0);
        // A tree dropped since the entry went needs no packing, and the entry
        // is removed whatever became of the tree (card A-7b-N).
        let Rooted::Live(packed) = op.run(events, |op, events| {
            pack_under(op, events, root, key, level)
        })?
        else {
            break;
        };
        merged = packed.merged;
        height = packed.height;
        level = level.saturating_add(1);
    }
    Ok(Rooted::Live(first.deleted))
}

/// What the first operation answers (card A-4b-B, Work 5): D4–D7's
/// [`Deleted`], whether its pack was `Merged`, and the tree's height as the
/// descent found it, the leaf's depth.
struct First {
    /// What the delete did.
    deleted: Deleted,
    /// Whether the delete's pack merged, so removed a child of the leaf's
    /// parent.
    merged: bool,
    /// The leaf's depth from the root, the root being 1: the tree's height.
    height: u32,
}

/// What one re-descent answers (card A-4b-B, Work 5): whether its pack
/// merged, and the tree's height as its descent found it.
struct Redescent {
    /// Whether the pack merged, so removed a child of the packed page's
    /// parent.
    merged: bool,
    /// The path's length, the root being depth 1: the tree's height.
    height: u32,
}

/// D1's check (A-2-F3; §3.2, §7.2): the entry key is at most
/// [`page::k_max`] of the pool's page size. The refusal is `Invalid` naming
/// the check; `verdicts/A-2.md`'s A-2-F3 says `KeyTooLarge`, and the Base's
/// `insert` answers `Invalid` (Work 7, D1), which this follows.
fn key_check<H: File, P: Primitives>(pool: &Pool<H, P>, key: &[u8]) -> Result<(), StoreError> {
    let page_size = usize::try_from(pool.page_size())
        .map_err(|_| internal("a page size past usize (S-STORE §2.1)"))?;
    let k_max = page::k_max(page_size);
    if key.len() > k_max {
        return Err(StoreError::Invalid(format!(
            "delete: the entry key is {} bytes, past K_MAX {k_max} (S-STORE §3.2, §7.2)",
            key.len()
        )));
    }
    Ok(())
}

/// What D4 found on the leaf's owned copy: where the key was and the copy
/// with the cell removed.
struct Removed {
    /// The key's slot in the leaf as it is latched.
    pos: usize,
    /// The leaf's bytes with that cell removed: what the pack's plan takes
    /// as the page the removal was made on.
    copy: Vec<u8>,
}

/// One attempt of `delete` (card A-4b, Work 7): D2, D3, then D4–D7; from
/// card A-4b-B, Work 5, the attempt also answers whether its pack merged
/// and the height its descent found.
fn attempt<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    root: Root<'o, P>,
    key: &[u8],
    was: Option<&[u8]>,
) -> Result<Progress<First>, StoreError> {
    // D2: the gate, its epoch and the height bound.
    op.take_gate()?;
    fire!(events, GateAcquired);
    let e = op.gate()?.epoch();
    let h_max = op.pool.height_bound();

    // D3: the descent under `delete`'s coupling.
    if let Some(end) = descend(op, events, root, key, Some(Safe::Delete), u32::MAX, h_max)?.ends() {
        return Ok(end);
    }
    // The tree's height is the leaf's depth (card A-4b-B, Work 5).
    let height = op
        .path
        .last()
        .ok_or_else(|| internal("the descent left no page on the path"))?
        .depth;

    // D4: the key on an owned copy of the leaf; absent, nothing is mutated.
    let leaf_at = op
        .path
        .len()
        .checked_sub(1)
        .ok_or_else(|| internal("the descent left no page on the path"))?;
    let absent = First {
        deleted: Deleted::Absent,
        merged: false,
        height,
    };
    let Some(first) = removed_copy(op, leaf_at, key)? else {
        return Ok(Progress::Done(absent));
    };
    // The entry's chain, if it has one, and whether the entry is the one asked
    // for (card A-5-C); nothing is mutated yet.
    let old = {
        let leaf = op
            .path
            .get(leaf_at)
            .ok_or_else(|| internal("the descent left no leaf on the path"))?;
        let named = leaf.page.key();
        let (_, held) =
            page::leaf_cell(&leaf.page, first.pos).map_err(|err| damaged(named, err))?;
        let old = chain::of_held(op, named, held)?;
        if was.is_some_and(|was| was != held) {
            return Ok(Progress::Done(absent));
        }
        old
    };
    if let Some(old) = old {
        // §6.7 "Freeing": "Such a delete never packs: it releases `P` and
        // every other ancestor before it deletes".
        return Ok(match remove_with_chain(op, events, e, first.pos, old)? {
            Progress::Retry => Progress::Retry,
            Progress::Gone => Progress::Gone,
            Progress::Done(()) => Progress::Done(First {
                deleted: Deleted::Removed,
                merged: false,
                height,
            }),
        });
    }

    // D5: the neighbour, nothing mutated yet. A pack is due iff the parent
    // is held and the copy, the removal made, is under `U/4` (SF-2).
    let due = leaf_at >= 1 && pack::used(&first.copy)? < pack::quarter(first.copy.len());
    let sides = if due {
        let page_depth = op
            .path
            .get(leaf_at)
            .ok_or_else(|| internal("the descent left no leaf on the path"))?
            .depth;
        match latch_neighbour(op, events, page_depth, page_depth.saturating_add(1))? {
            Progress::Retry => return Ok(Progress::Retry),
            Progress::Gone => return Ok(Progress::Gone),
            Progress::Done(None) => None,
            Progress::Done(Some(packed)) => {
                // The leaf may have been released and latched again (the
                // left case): its copy and the removal are made again from
                // the latch it holds now, and the key is found again, since
                // the parent's latch kept everyone out.
                let again = removed_copy(op, packed.page, key)?.ok_or_else(|| {
                    internal(
                        "the leaf lost the key between two latches under its parent's exclusive \
                         latch",
                    )
                })?;
                Some((packed, again))
            }
        }
    } else {
        None
    };

    // D6–D7: the removal, in the pack's operation or alone.
    match sides {
        None => {
            if !pin_mapleafs(op, events, &[leaf_at])? {
                return Ok(Progress::Retry);
            }
            remove(op, events, e, leaf_at, first.pos)?;
            Ok(Progress::Done(First {
                deleted: Deleted::Removed,
                merged: false,
                height,
            }))
        }
        Some((packed, again)) => {
            let Sides { p, l, r } = packed.sides;
            // The plan's copies: the leaf as its copy with the removal made,
            // the other two as they are latched.
            let latched = |at: usize| -> Result<Vec<u8>, StoreError> {
                op.path
                    .get(at)
                    .map(|held| held.page.to_vec())
                    .ok_or_else(|| internal("the pack step names no page of the path"))
            };
            let (leaf_copy, pos) = (again.copy, again.pos);
            let bytes = (
                latched(p)?,
                if packed.page == l {
                    leaf_copy.clone()
                } else {
                    latched(l)?
                },
                if packed.page == r {
                    leaf_copy
                } else {
                    latched(r)?
                },
            );
            match pack::step(
                op,
                events,
                e,
                packed.sides,
                (&bytes.0, &bytes.1, &bytes.2),
                &[packed.page],
                |op, events| remove(op, events, e, packed.page, pos),
            )? {
                Progress::Retry => Ok(Progress::Retry),
                Progress::Gone => Ok(Progress::Gone),
                Progress::Done(outcome) => Ok(Progress::Done(First {
                    deleted: Deleted::Removed,
                    merged: outcome == PackOutcome::Merged,
                    height,
                })),
            }
        }
    }
}

/// One re-descent of a delete (card A-4b-B, Work 5; §6.5 "Who calls pack",
/// inner pages: those "whose `used` falls below `U/4` after a pack removed a
/// child are packed under their parent, by a **re-descent** that latches the
/// parent first ... After a delete, they pack the same way as the leaf (the
/// right neighbour, or the left one for a rightmost child)"): one gated
/// operation whose descent latches the whole path toward the deleted key,
/// so that `X`, the page at `level`, is the path's page `h − level` from the
/// top (levels count from the leaves, which a root collapse leaves in place
/// where a depth would not be: Notes Q3). The loop ends with nothing changed
/// when `X` is the root (`level ≥ h`), when `used(X) ≥ U/4`, or when `X` is
/// its parent's only child (SF-5); otherwise the pages below `X` are
/// released, its neighbour is latched by D5's `latch_neighbour`, the right
/// one or the left one for a right-most `X`, with a cold one's restart
/// reporting the path's length plus one, and `pack::step` runs with no
/// removal of the caller's. Answers whether the pack merged, and the height
/// the descent found.
fn pack_under<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    root: Root<'o, P>,
    key: &[u8],
    level: u32,
) -> Result<Progress<Redescent>, StoreError> {
    // The gate, its epoch and the height bound, as D2.
    op.take_gate()?;
    fire!(events, GateAcquired);
    let e = op.gate()?.epoch();
    let h_max = op.pool.height_bound();

    // The whole path toward the deleted key, nothing released on the way.
    if let Some(end) = descend(op, events, root, key, None, u32::MAX, h_max)?.ends() {
        return Ok(end);
    }
    let h = u32::try_from(op.path.len())
        .map_err(|_| internal("a path longer than u32::MAX pages (S-STORE §5.4)"))?;
    let cold_depth = h.saturating_add(1);
    let nothing = Progress::Done(Redescent {
        merged: false,
        height: h,
    });
    // `X` is the root: nothing is above it to pack under.
    if level >= h {
        return Ok(nothing);
    }
    let x_at = usize::try_from(h - level)
        .map_err(|_| internal("a level index past usize (S-STORE §6.5)"))?;
    let g_at = x_at
        .checked_sub(1)
        .ok_or_else(|| internal("a non-root page with no parent on the path (S-STORE §6.1)"))?;
    {
        let x = op
            .path
            .get(x_at)
            .ok_or_else(|| internal("the path names no page at the level (S-STORE §6.5)"))?;
        let len = x.page.len();
        let named = x.page.key();
        let kind = page::header(&x.page)
            .map_err(|err| damaged(named, err))?
            .kind;
        if kind != PageKind::Inner {
            return Err(internal(
                "a re-descent of a delete met a leaf where an inner page was to be packed \
                 (S-STORE §6.5)",
            ));
        }
        let g = op
            .path
            .get(g_at)
            .ok_or_else(|| internal("the path names no parent of the page to pack"))?;
        let g_named = g.page.key();
        let only_child = page::header(&g.page)
            .map_err(|err| damaged(g_named, err))?
            .nslots
            == 0;
        if only_child || pack::used(&x.page)? >= pack::quarter(len) {
            return Ok(nothing);
        }
    }
    // The pages below `X` are released, each its latch then its pin, so the
    // path ends at `X` under its parent, as `latch_neighbour` takes it.
    op.path.truncate(x_at.saturating_add(1));
    let page_depth = op
        .path
        .last()
        .ok_or_else(|| internal("the path holds no page to pack"))?
        .depth;
    let packed = match latch_neighbour(op, events, page_depth, cold_depth)? {
        Progress::Retry => return Ok(Progress::Retry),
        Progress::Gone => return Ok(Progress::Gone),
        Progress::Done(None) => return Ok(nothing),
        Progress::Done(Some(packed)) => packed,
    };
    // The plan's copies: the three pages as they are latched.
    let latched = |at: usize| -> Result<Vec<u8>, StoreError> {
        op.path
            .get(at)
            .map(|held| held.page.to_vec())
            .ok_or_else(|| internal("the pack step names no page of the path"))
    };
    let Sides { p, l, r } = packed.sides;
    let bytes = (latched(p)?, latched(l)?, latched(r)?);
    match pack::step(
        op,
        events,
        e,
        packed.sides,
        (&bytes.0, &bytes.1, &bytes.2),
        &[],
        |_op, _events| Ok(()),
    )? {
        Progress::Retry => Ok(Progress::Retry),
        Progress::Gone => Ok(Progress::Gone),
        Progress::Done(outcome) => Ok(Progress::Done(Redescent {
            merged: outcome == PackOutcome::Merged,
            height: h,
        })),
    }
}

/// D4 on the page at `at`, the leaf: an owned copy of it, the key found and
/// its cell removed on the copy. `None` when the leaf does not hold the key.
fn removed_copy<H: File, P: Primitives>(
    op: &Op<'_, H, P>,
    at: usize,
    key: &[u8],
) -> Result<Option<Removed>, StoreError> {
    let leaf = op
        .path
        .get(at)
        .ok_or_else(|| internal("the delete names no leaf on the path"))?;
    let named = leaf.page.key();
    let mut copy = leaf.page.to_vec();
    match page::leaf_find(&copy, key).map_err(|err| damaged(named, err))? {
        Ok(pos) => {
            page::leaf_remove(&mut copy, pos).map_err(|err| damaged(named, err))?;
            Ok(Some(Removed { pos, copy }))
        }
        Err(_) => Ok(None),
    }
}

/// The removal itself (Work 7's D6–D7): `mutate` the leaf at `at`, then
/// `leaf_remove` of slot `pos`, the one removal of the operation. DropTree's
/// last step takes the directory's entry out with it (`droptree.rs`).
pub(super) fn remove<H: File, P: Primitives>(
    op: &mut Op<'_, H, P>,
    events: Events<'_>,
    e: u32,
    at: usize,
    pos: usize,
) -> Result<(), StoreError> {
    let Op { mutated, path, .. } = op;
    let leaf = path
        .get_mut(at)
        .ok_or_else(|| internal("the delete names no leaf on the path"))?;
    let named = leaf.page.key();
    mutate(mutated, events, &mut leaf.page, e)?;
    page::leaf_remove(&mut leaf.page, pos).map_err(|err| damaged(named, err))
}

/// The removal of an entry with its chain (§6.7 "Freeing"; card A-5-C): the path's
/// last page is the leaf, `pos` the entry's slot and `chain` what it names. Every
/// ancestor is let go before anything changes, then the entry goes, then its
/// chain, in the one gated operation. A delete's and the drop's walk's
/// (`droptree.rs`).
pub(super) fn remove_with_chain<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    e: u32,
    pos: usize,
    chain: ChainRef,
) -> Result<Progress<()>, StoreError> {
    let above = op.path.len().saturating_sub(1);
    op.path.drain(..above);
    if !pin_mapleafs(op, events, &[0])? {
        return Ok(Progress::Retry);
    }
    op.cold = None;
    remove(op, events, e, 0, pos)?;
    // The leaf is dirty, which keeps its MapLeaf (§4.1 "Residency").
    op.dirty_pins.clear();
    let leaf = write::top(op)?.lpid;
    fire!(events, LeafOnly { leaf });
    // Only the event names the page.
    #[cfg(not(feature = "test-hooks"))]
    let _ = leaf;
    chain::free(op, events, e, chain)?;
    Ok(Progress::Done(()))
}

/// D5's answer: the three pages of the pack step on the path, and which of
/// its two lower pages is the page the neighbour was sought for.
pub(super) struct Packed {
    /// `P`, the left page and the right page, by index into the path.
    pub sides: Sides,
    /// The page D5 was called for: `sides.l` when its neighbour is the
    /// right one, `sides.r` when it is the left one.
    pub page: usize,
}

/// D5, the neighbour of the page at the end of the path (card A-4b, Work 7):
/// over the path's last two pages, its parent `P` and the page itself, both
/// latched, the neighbour is `P`'s child after the page, or, when the page
/// is `P`'s right-most child, the child before it; a page that is `P`'s
/// only child has none (`Done(None)`, and no pack). The choice and the
/// latching are this one function: A-4b-B calls it for inner pages, with
/// `page_depth` the page's depth and `cold_depth` the depth a restart for a
/// cold neighbour reports (for a leaf, one past its depth, so that the
/// retry's own descent to the leaf keeps the cold pin until the neighbour
/// is latched; §5.4's path term).
///
/// The right neighbour is latched after the page, as a descent would
/// (§6.2's order). The left one needs §6.5's order, "latched left to
/// right": a second pin on the page is taken first (it is latched, so
/// resident), its latch is released while the parent stays exclusively
/// latched, the neighbour is latched, and the kept pin is made exclusive
/// again, so the page is never found cold. The path then holds `P`, the
/// neighbour and the page, in that order, which is the pack's `P`, `L`, `R`.
///
/// A neighbour that is not resident restarts the operation with
/// `ColdPage { key, depth: cold_depth }`, which pins it holding nothing;
/// once latched, `passed` drops that pin. Either neighbour is checked against
/// the whole path, the page included, before the page leaves it (`lpid.rs`).
pub(super) fn latch_neighbour<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    page_depth: u32,
    cold_depth: u32,
) -> Result<Progress<Option<Packed>>, StoreError> {
    let page_at = op
        .path
        .len()
        .checked_sub(1)
        .ok_or_else(|| internal("the path holds no page to pack"))?;
    let p_at = page_at
        .checked_sub(1)
        .ok_or_else(|| internal("the page to pack has no parent on the path"))?;
    let page_lpid = op
        .path
        .get(page_at)
        .ok_or_else(|| internal("the path holds no page to pack"))?
        .lpid;
    let p_key = op
        .path
        .get(p_at)
        .ok_or_else(|| internal("the page to pack has no parent on the path"))?
        .page
        .key();
    /// Where the neighbour is.
    enum Where {
        /// The child after the page, by LPID.
        Right(u64),
        /// The child before the page, by LPID.
        Left(u64),
        /// The page is the parent's only child.
        Only,
    }
    let where_ = {
        let parent = op
            .path
            .get(p_at)
            .ok_or_else(|| internal("the page to pack has no parent on the path"))?;
        let bytes: &[u8] = &parent.page;
        let named = parent.page.key();
        let h = page::header(bytes).map_err(|err| damaged(named, err))?;
        match page::inner_child_index(bytes, PageId(page_lpid))
            .map_err(|err| damaged(named, err))?
        {
            Some(i) => {
                let after = if i.saturating_add(1) < h.nslots {
                    page::inner_cell(bytes, i.saturating_add(1))
                        .map_err(|err| damaged(named, err))?
                        .0
                        .0
                } else {
                    h.right_child.0
                };
                Where::Right(after)
            }
            None if h.nslots == 0 => Where::Only,
            None => Where::Left(
                page::inner_cell(bytes, h.nslots.saturating_sub(1))
                    .map_err(|err| damaged(named, err))?
                    .0
                    .0,
            ),
        }
    };
    let sides = |l: usize| Sides {
        p: p_at,
        l,
        r: l.saturating_add(1),
    };
    match where_ {
        Where::Only => Ok(Progress::Done(None)),
        Where::Right(right_lpid) => {
            if matches!(
                pack::latch_after(op, events, right_lpid, page_depth, cold_depth, pack::BESIDE)?,
                Progress::Retry
            ) {
                return Ok(Progress::Retry);
            }
            Ok(Progress::Done(Some(Packed {
                sides: sides(page_at),
                page: page_at,
            })))
        }
        Where::Left(left_lpid) => {
            let left_key = op.named(left_lpid, || {
                format!("page {p_key:?}: the cell before the page's")
            })?;
            // The second pin on the page first: latched, so resident.
            let again = op
                .pool
                .pin_resident(PageKey::Lpid(page_lpid))?
                .ok_or_else(|| internal("a latched page of the path is not resident"))?;
            let Some(pin) = op.pool.pin_resident(left_key)? else {
                // The restart pins the neighbour holding nothing (§5.3), and
                // keeps no pin but what it needs (§5.6 "Restart"): the second
                // pin goes first.
                drop(again);
                return op.restart(
                    events,
                    Cause::ColdPage {
                        key: left_key,
                        depth: cold_depth,
                    },
                );
            };
            op.look(&pin, || {
                format!("page {p_key:?}: the cell before the page's")
            })?;
            // Release the page, still holding the parent (§6.5).
            drop(op.path.pop());
            let page = pin.into_exclusive()?;
            op.path.push(Held {
                page,
                lpid: left_lpid,
                depth: page_depth,
            });
            let page = again.into_exclusive()?;
            op.path.push(Held {
                page,
                lpid: page_lpid,
                depth: page_depth,
            });
            // Once the page's second pin is the path's, not a local.
            op.named_live(left_key)?;
            op.passed(left_key, page_depth);
            Ok(Progress::Done(Some(Packed {
                sides: sides(page_at),
                page: page_at.saturating_add(1),
            })))
        }
    }
}
