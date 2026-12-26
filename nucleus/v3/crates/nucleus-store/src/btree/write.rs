//! The writer: the descent with exclusive coupling and the leaf step (card
//! A-4a-C, Work 3–4; the descent, W3–W4, is one function that both writers
//! call, [`descend`] with a [`Safe`] policy: `insert`'s and, from card A-4b,
//! Work 4, `delete`'s in `delete.rs`; S-STORE §5.3 "No I/O while holding an
//! exclusive latch on an inner node", §5.4's height bound, "What a pin
//! finds" and "The load", §5.6 "Restart", §6.2 "Writers use latch coupling",
//! §6.3 "Root split", §6.4 "Atomicity", §9.1, §9.2, §10.3).
//!
//! Invariants owned here (the plan's are `plan.rs`'s):
//! - **I-TREE's write side** (§6.1: "Every key below child `i` lies in
//!   `[sep(i−1), sep(i))`"; "Leaves hold entries with strictly ascending
//!   keys"): the writer latches a path top-down, exclusively, and changes
//!   only pages it holds, so every half-tree a reader can latch is
//!   consistent; the leaf step runs the page routines the plan ran on copies.
//!   Tests `tree_model_exact` (the oracle is a `BTreeMap`),
//!   `split_orders_exhaustive`, `split_boundaries_every_page_size`; mutants
//!   SPLIT-OFF-BY-ONE, SEP-NOT-UPDATED.
//! - **T-COUPLING** (§6.2: "they release every ancestor once the latched child
//!   is *safe*, meaning it has room for one more maximum-size cell"):
//!   [`descend`], under `insert`'s policy ([`Safe::Insert`]), keeps a child's
//!   ancestors latched until the child passes [`page::is_safe`], and a split
//!   never reaches past the retained path (`plan.rs` refuses it).
//!   Tests `tree_model_exact`, `split_without_retained_ancestor_refused`
//!   (through `insert_early_release`, the seed's X-0-F1-F1 hook); mutants
//!   COUPLING-EARLY-RELEASE, LEAF-SAFE-INNER-COST, G-ERR-AS-ROOT.
//! - **No guard is a local when an error can arise** (§9.2 item 1: "The
//!   failing operation makes [the mark] before it releases its first latch,
//!   the gate or a pin"; `op.rs`'s release order): W4 puts the child on the
//!   path before `page::is_safe` reads its header, and L8 (1) puts each
//!   created page in the context before `page::init_body`. A child's
//!   pin is a local while it is looked at, so [`Op::look`] marks at once. Test
//!   `insert_marks_before_releasing_a_damaged_child` (card A-4a-C's
//!   rework); mutant W4-SAFE-ON-A-LOCAL.
//! - **I-ROOT-STABLE** (§6.3: "A tree's root LPID is fixed when the tree is
//!   created and never changes"; "Root split: move the root's cells into two
//!   new pages and rewrite the root as an inner page with two children"): L9
//!   keeps the root's LPID and its header identity. Test `row_i_root_stable`;
//!   mutant ROOT-MOVES.
//! - **The restart rule** (§5.6 "Restart": "An operation restarts only before
//!   its first mutation; an LPID allocation counts as one"): W3, W4, L5, L6
//!   and L7 restart; from L8 on every error fails the operation. Test
//!   `t_split_reserve_order` (every `Restart` has `mutated: false`); mutant
//!   SPLIT-RESERVE-AFTER-PRUNE.
//! - **No I/O under an inner page's exclusive latch** (§5.3; §5.4 "The load":
//!   "A page being loaded is not resident"): a child or root that is not
//!   resident restarts, pinning it holding nothing; a creation that finds its
//!   page being loaded waits with [`Pool::wait_settled`], holding the tree's
//!   latches and no map latch. Tests `t_split_reserve_order`,
//!   `t_alloc_restart_progress_no_free`, `split_waits_for_load_unlatched`
//!   (card evidence for CREATE-WAIT-UNDER-MAPLEAF),
//!   `writer_restarts_on_cold_child` (card A-4a-C's rework: the cold child
//!   is pinned holding nothing); mutants ALLOC-READ-UNDER-P,
//!   ALLOC-NEW-MAPLEAF-IN-PLACE, DIRTY-MAPLEAF-UNDER-P,
//!   CREATE-WAIT-UNDER-MAPLEAF, COLD-PAGE-PIN-UNDER-LATCH.
//! - **The prune decides, the reservation precedes it** (§6.4 "Atomicity":
//!   "The insert decides whether it splits from the prune's marks, before the
//!   prune mutates"; "An insert that does not split reserves nothing"; §10.3:
//!   the prune "must run before a leaf split", "in one page mutation"; §5.6:
//!   "A split's reservation precedes its prune"): L2–L4 decide on owned
//!   copies, L5–L7 reserve exactly what the plan needs, and L8 (2) applies
//!   exactly those marks. Tests `t_split_reserve_order`,
//!   `t_split_reserve_order_marks_fit`, `split_boundaries_every_page_size`;
//!   mutants SPLIT-RESERVE-AFTER-PRUNE, SPLIT-RESERVE-ALWAYS, PRUNE-NOT-APPLIED,
//!   RESERVE-OVER.
//! - **The MapLeafs of the pages to dirty are pinned first** (§5.6 "Restart",
//!   card S-MU; §4.1 "Residency"): L5 keeps a pin on each clean page's
//!   MapLeaf before the first mutation and across a restart, so `mark_dirty`
//!   finds it resident; a retry drops each kept pin no planned page needs.
//!   Tests `t_split_reserve_order`'s dirty variant,
//!   `t_alloc_restart_progress_dirty`; mutants DIRTY-MAPLEAF-UNDER-P,
//!   DIRTY-MAPLEAF-PIN-DROPPED, DIRTY-MAPLEAF-UNPINNED.
//! - **I-LINK-ATOMIC's split half** (§5.6: "An operation that allocates
//!   several LPIDs, such as a split that also splits its parent, takes them
//!   in one hold of the free-set lock"; an LPID is mapped in the gated
//!   operation that links it): L7 takes the plan's LPIDs through A-4a-B's
//!   A1–A3 and L8 creates and links each in the same attempt. Tests
//!   `t_alloc_restart_progress`, `tree_model_exact` (`leak_check`); mutants
//!   ALLOC-RETRY-LOWEST, RESERVE-OVER.
//! - **The height bound's split half** (§5.4: "An operation whose reservation
//!   includes a root split of a tree of `H` levels raises 53200 before its
//!   first mutation", which poisons): L4 checks the plan after `PlanReady`
//!   fires; W4 checks each descent. Tests `t_height_bound`,
//!   `t_height_bound_lowered`; mutants HEIGHT-SPLIT-UNCHECKED,
//!   HEIGHT-DESCENT-UNCHECKED.
//! - **I-ENTRY-UNIQUE** (§9.1: an identical re-insert is "a no-op"; a
//!   different value is XX001): L1. Test `insert_existing_key`; mutants
//!   DUP-OVERWRITES, INSERT-ERR-NO-POISON, POISON-AFTER-RELEASE.
//! - **The write-side check is XX000** (§3.2: "Apply never sees it"; §9.2: an
//!   error of another class inside a gated operation "is an engine invariant
//!   violation"; A-2-F3): W1 refuses a key past `K_MAX` and an entry
//!   [`entry::validate_entry`] refuses, one whose value names a chain among
//!   them, through `fail_stop`, before the gate. A value past `V_INLINE` is
//!   no error: its data goes into a chain (below). Tests `tree_size_checks_every_page_size`
//!   (G4-TREE-KMAX-PLUS1), `insert_validates_entries` (VALIDATE-OFF).
//! - **I-LINK-ATOMIC's chain half** (§6.7 "Building"; card A-5-B): a value
//!   past `V_INLINE` runs L1–L9 with the 21- or 42-byte value of its
//!   reference, whose first LPID is still 0. Then [`settle_chains`] releases
//!   everything but the page that holds the cell, builds the chain and writes
//!   the reference with its first LPID into the cell, under the latch and the gate held since
//!   the cell was placed. So every restart lies before the chain's first
//!   page, no inner page is latched while a MapLeaf is read, and no reader
//!   and no image meets the 0, not even after an error, whose mark precedes
//!   the latch's release (§9.2).
//!   Tests `t_chain_build_shape`, `chain_round_trip`,
//!   `chain_build_after_splits`, `chain_reinsert_is_refused`; mutants
//!   CHAIN-BUILD-UNDER-P, PINS-KEPT, PATCH-SKIPPED, PATCH-LEFT-LEAF,
//!   LEAF-RELEASED.
//! - **An entry that is there with its chain** (§6.7 "Comparing", §9.1; card
//!   A-5-E, A-5-OWNER): L1 mutates nothing. A cell that differs in its tag,
//!   provisional header, length or check is XX001 at once ([`chain::alike`]).
//!   Otherwise every ancestor is released and [`chain::same`] compares the data
//!   under the leaf's latch alone.
//!   Tests `chain_identical_and_different`,
//!   `chain_compare_stops_at_a_difference`, `t_chain_build_shape`; mutants
//!   IDENTICAL-UNCOMPARED, IDENTICAL-LEN-ONLY, NO-EARLY-STOP,
//!   IDENTICAL-UNDER-P.
//! - **A put over an entry** (§6.7 "Freeing"; §9.1; card A-5-C): L1 answers
//!   for [`Over`], mutating nothing; L2 and L3 count the replaced slot as
//!   removed, and its cell goes in the step that places the new one. Then
//!   [`settle_chains`] frees the chain it named, before it builds. Tests
//!   `chain_put_and_delete_forms`, `t_replace_free_shape`; mutants
//!   REPLACE-FREE-UNDER-P, CHAIN-NOT-FREED, SAME-UNCHECKED,
//!   SAME-ABSENT-INSERTS.
//! - **L10, one mutation entry point** (§5.6; card A-7a): a page's first
//!   mutation in epoch `e` goes through `write_guard` — its epoch-`k`
//!   content copied into the reserve where §5.6 "When it copies" says so, by
//!   a draw or a claim that takes no map latch and no frame — then it is
//!   marked dirty at `e` (§5.6, card A-7a), and `FirstMutation` fires once.
//!   Tests `mutation_takes_current_epoch` (MUTATE-OLD-EPOCH),
//!   `insert_after_flip_copies_the_leaf` (COPY-SKIPPED,
//!   WRITE-GUARD-SKIP-TREE).

use nucleus_env::File;

use super::chain::{self, ChainRef, Stored};
use super::op::{Cause, Held, Op, Progress, internal};
use super::plan::{self, InnerCells, Plan};
use super::roots::{self, Root, Rooted};
use super::{Events, Over, Put, fire};
use crate::buf::{CreateOutcome, CreatedPage, HeldPage, Hold, LpidAlloc, PageKey, Pool};
use crate::entry;
use crate::page::{self, Body, Kind, PageKind};
use crate::prune;
use crate::store::{PageId, StoreError};
use crate::sync::Primitives;

/// What one `insert` operates on.
struct Args<'a> {
    /// The entry key.
    key: &'a [u8],
    /// The entry value the leaf's cell takes: the caller's, or the reference
    /// to the chain that takes its data (S-STORE §6.7).
    value: &'a [u8],
    /// The prune's watermark (§10.1, §10.3).
    w: u64,
    /// The test hook's shape: W4 reports every child safe.
    early_release: bool,
    /// The entry value the caller gave (§9.1 compares it with a held one).
    given: &'a [u8],
    /// The data a chain takes (S-STORE §6.7); `None` for an inline value.
    data: Option<&'a [u8]>,
    /// What the key may already hold.
    over: Over<'a>,
}

/// [`BTree::insert`](super::BTree::insert)'s operation (card A-4a-C, Work
/// 1 and 3): the entry check, the sizes and validity, then the attempts until
/// one ends the leaf step.
pub(super) fn insert<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    root: Root<'_, P>,
    (key, value): (&[u8], &[u8]),
    w: u64,
    over: Over<'_>,
    early_release: bool,
    events: Events<'_>,
) -> Result<Rooted<Put>, StoreError> {
    // W1: the entry check (the fail-stop table), then the sizes and the
    // entry's validity, each an engine invariant violation since "Apply never
    // sees it" (§3.2), raised before the gate is acquired.
    pool.poison().check()?;
    let stored = match entry_checks(pool, key, value) {
        Ok(stored) => stored,
        Err(refused) => return Err(pool.fail_stop(refused, ())),
    };
    let args = Args {
        key,
        value: stored.cell(),
        given: value,
        data: match &stored {
            Stored::Inline(_) => None,
            Stored::Chained { data, .. } => Some(data),
        },
        over,
        w,
        early_release,
    };
    let op = Op::new(pool, 0);
    op.run(events, |op, events| attempt(op, events, root, &args))
}

/// W1's checks (card A-4a-C, Work 1; A-2-F3; §3.2, §7.2, §7.3): the entry
/// key is at most [`page::k_max`] of the pool's page size, and
/// [`entry::validate_entry`] admits the entry. Each refusal is `Invalid`
/// naming the check. Answers how the value is stored: inline up to
/// [`page::v_inline`], and with its data in a chain past it (card A-5-B).
fn entry_checks<'v, H: File, P: Primitives>(
    pool: &Pool<H, P>,
    key: &[u8],
    value: &'v [u8],
) -> Result<Stored<'v>, StoreError> {
    let page_size = usize::try_from(pool.page_size())
        .map_err(|_| internal("a page size past usize (S-STORE §2.1)"))?;
    let k_max = page::k_max(page_size);
    if key.len() > k_max {
        return Err(StoreError::Invalid(format!(
            "insert: the entry key is {} bytes, past K_MAX {k_max} (S-STORE §3.2, §7.2)",
            key.len()
        )));
    }
    entry::validate_entry(key, value)
        .and_then(|()| Stored::of(value, page::v_inline(page_size)))
        .map_err(|e| match e {
            StoreError::Invalid(what) => StoreError::Invalid(format!("insert: {what}")),
            other => other,
        })
}

/// One attempt of `insert` (card A-4a-C, Work 3–4): W2, the shared descent
/// (W3–W4), then the leaf step.
fn attempt<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    root: Root<'o, P>,
    args: &Args<'_>,
) -> Result<Progress<Put>, StoreError> {
    // W2: the gate, its epoch and the height bound.
    op.take_gate()?;
    fire!(events, GateAcquired);
    let e = op.gate()?.epoch();
    let pool = op.pool;
    let h_max = pool.height_bound();

    // W3–W4: the descent every writer makes (card A-4b, Work 4), under
    // `insert`'s policy: the seed's hook reports every child safe.
    let policy = if args.early_release {
        Safe::InsertEarlyRelease
    } else {
        Safe::Insert
    };
    if let Some(end) = descend(op, events, root, args.key, Some(policy), u32::MAX, h_max)?.ends() {
        return Ok(end);
    }

    // W5: the leaf step.
    leaf_step(op, events, args, e, h_max)
}

/// Which ancestors a writer's descent keeps once it latches a child (card
/// A-4b, Work 4): the policy of [`descend`], one per writer, so that the
/// descent's code is written once. What each releases is the table of Work
/// 4; the reason is §6.2's coupling for `insert` and §6.5's "Who calls pack"
/// for `delete`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Safe {
    /// `insert`'s rule (§6.2: "they release every ancestor once the latched
    /// child is *safe*, meaning it has room for one more maximum-size
    /// cell"): once a child is latched, every ancestor above it, if the
    /// child passes [`page::is_safe`]; otherwise the whole path stays.
    Insert,
    /// The seed's hook (card A-0-F4, `insert_early_release`): once a child
    /// is latched, every ancestor above it, whatever the child holds.
    InsertEarlyRelease,
    /// `delete`'s rule (§6.5 "Who calls pack": a delete "may pack the
    /// affected leaf with its right neighbour ... when `used < U/4`, while
    /// it still holds the parent"): once a child is latched, every ancestor
    /// above the child's parent, so the path keeps at most the parent and
    /// the child; and the parent too when the child needs none, which is
    /// whenever the child is not a leaf that one delete can leave under
    /// `U/4`. One delete lowers `used` by at most one maximum cell, so a
    /// leaf with `used − max_leaf_cost ≥ U/4` cannot fall under `U/4`; an
    /// inner child never keeps its parent, because inner pages pack by a
    /// re-descent that latches the parent first (§6.5), in a later card.
    Delete,
    /// A directory change that splits no page and packs none, DropTree's mark
    /// and last step (§6.5, §6.8; card A-7b-C): every ancestor, always.
    Alone,
    /// The drop's walk (§6.8 step 2; card A-7b-C): every ancestor above an inner
    /// child that has two children or more, so the path is the page that loses a
    /// child and the pages which that leaves empty.
    Unlink,
}

/// The writer's descent, W3–W4 of card A-4a-C's Work 3–4 as one function
/// (card A-4b, Work 4), called by `insert`'s [`attempt`], `delete` and the
/// `test-hooks` entry `pack_for_tests`: the root pinned only if resident,
/// then while the latched page is Inner, route, check the height bound,
/// pin the child only if resident, latch it, put it on the path and release
/// what `policy` says.
///
/// `Done(())` leaves the latched path in `op.path`: it ends at a leaf, or at
/// the page at depth `stop` if the descent meets that first (`u32::MAX`: the
/// whole path down to the leaf). A `Retry` is the one `op.restart` answered,
/// for the root or a child that is not resident (§5.3: no I/O under an inner
/// page's exclusive latch; §5.4 "The load": "a page being loaded is not
/// resident"), which the caller returns as it is. So it does a `Gone`: the tree
/// `root` names is not `live`, and nothing of it is held (§6.8 "Root names").
///
/// `stop` is an argument and "release nothing" is `None`, not a fourth
/// [`Safe`] variant: only `pack_for_tests` uses them here, and a variant
/// only a `test-hooks` build constructs is dead code in the others.
pub(super) fn descend<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    root: Root<'o, P>,
    key: &[u8],
    policy: Option<Safe>,
    stop: u32,
    h_max: u32,
) -> Result<Progress<()>, StoreError> {
    let pool = op.pool;

    // W3: the root, named anew at each attempt (§6.8 "Root names"), pinned
    // only if resident (§5.3), latched exclusively.
    let root_key = loop {
        let Some(x) = root.read(events) else {
            return Ok(Progress::Gone);
        };
        op.root = Some((root, x));
        let root_key = op.named(x, || "the tree's root".into())?;
        let Some(pin) = pool.pin_resident(root_key)? else {
            return op.restart(
                events,
                Cause::ColdPage {
                    key: root_key,
                    depth: 1,
                },
            );
        };
        let page = pin.into_exclusive()?;
        op.path.push(Held {
            page,
            lpid: x,
            depth: 1,
        });
        // The entry again, before anything of the page is read.
        if root.still(x) {
            break root_key;
        }
        op.path.clear();
    };
    {
        let page = &top(op)?.page;
        roots::sound(page, page.is_freed(), root_key)?;
    }
    op.passed(root_key, 1);

    // W4: while the latched page is Inner and the descent has not reached
    // `stop`, route, check the height bound, pin the child only if resident,
    // latch it, and release what the policy says (§6.2).
    let mut depth = 1u32;
    while depth < stop {
        let step = {
            let cur = top(op)?;
            let named = cur.page.key();
            let body = Body::parse(&cur.page).map_err(|err| damaged(named, err))?;
            if body.header().kind == PageKind::Leaf {
                break;
            }
            let (_, child) = body.inner_route(key).map_err(|err| damaged(named, err))?;
            let next = depth.saturating_add(1);
            if next > h_max {
                return Err(StoreError::HeightBound {
                    depth: next,
                    bound: h_max,
                });
            }
            let key = op.named(child.0, || format!("page {named:?}: the cell routed to"))?;
            (child.0, key, next)
        };
        let (child_lpid, child_key, next) = step;
        // §5.3: no I/O under an inner page's exclusive latch, and a page
        // being loaded is not resident (§5.4 "The load").
        let Some(pin) = pool.pin_resident(child_key)? else {
            return op.restart(
                events,
                Cause::ColdPage {
                    key: child_key,
                    depth: next,
                },
            );
        };
        op.look(&pin, || "the cell routed to".into())?;
        let page = pin.into_exclusive()?;
        op.path.push(Held {
            page,
            lpid: child_lpid,
            depth: next,
        });
        op.named_live(child_key)?;
        // The safety test reads a guard the context holds (§9.2 item 1): a
        // child whose header it refuses stays latched and pinned there until
        // `fail_stop` has marked the store (card A-4a-C's rework, R2).
        match policy {
            None => {}
            Some(Safe::Insert) => {
                if page::is_safe(&top(op)?.page)? {
                    release_above_child(op);
                }
            }
            Some(Safe::InsertEarlyRelease | Safe::Alone) => release_above_child(op),
            Some(Safe::Unlink) => {
                let h = page::header(&top(op)?.page)?;
                if h.kind == PageKind::Inner && h.nslots > 0 {
                    release_above_child(op);
                }
            }
            Some(Safe::Delete) => {
                // Every ancestor above the child's parent: the path keeps at
                // most those two.
                let parent_at = op.path.len().saturating_sub(2);
                op.path.drain(..parent_at);
                // The parent too when the child needs none (the variant's
                // doc): an inner page always; a leaf whose `used` stays at
                // or above `U/4` once one maximum cell goes.
                let child = top(op)?;
                let keeps_parent = match page::header(&child.page)?.kind {
                    PageKind::Leaf => {
                        let len = child.page.len();
                        super::pack::used(&child.page)?.saturating_sub(page::max_leaf_cost(len))
                            < super::pack::quarter(len)
                    }
                    PageKind::Inner => false,
                };
                if !keeps_parent {
                    release_above_child(op);
                }
            }
        }
        depth = next;
        op.passed(child_key, depth);
    }
    Ok(Progress::Done(()))
}

/// Release every ancestor above the path's last page, the child just
/// latched (card A-4a-C's W4; §6.2: "release every ancestor"), each its
/// latch then its pin; the child stays.
fn release_above_child<H: File, P: Primitives>(op: &mut Op<'_, H, P>) {
    let child_at = op.path.len().saturating_sub(1);
    op.path.drain(..child_at);
}

/// The leaf step (card A-4a-C, Work 4): L1–L4 decide, L5–L7 reserve, L8–L11
/// mutate and end.
fn leaf_step<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    args: &Args<'_>,
    e: u32,
    h_max: u32,
) -> Result<Progress<Put>, StoreError> {
    // L1: an existing key (§9.1, I-ENTRY-UNIQUE; §6.7 "Freeing"): the slot
    // the operation replaces and the chain it frees.
    let mut replaced: Option<(usize, Option<ChainRef>)> = None;
    {
        let leaf = top(op)?;
        let named = leaf.page.key();
        let body = Body::parse(&leaf.page).map_err(|err| damaged(named, err))?;
        if let Ok(i) = body
            .leaf_find(args.key)
            .map_err(|err| damaged(named, err))?
        {
            let (_, held) = body.leaf_cell(i).map_err(|err| damaged(named, err))?;
            if held == args.given && args.data.is_none() {
                // Identical: no mutation; `run`'s `finish` releases
                // everything and fires `GateReleased { mutated: false }`.
                return Ok(Progress::Done(Put::Identical));
            }
            let old = chain::of_held(op, named, held)?;
            match args.over {
                Over::Same(was) if was != held => return Ok(Progress::Done(Put::Changed)),
                Over::Same(_) | Over::Any => replaced = Some((i, old)),
                Over::Nothing => {
                    // §9.1: for tags 4, 5 and 8 the chain's bytes are compared,
                    // not its LPID, holding only the leaf.
                    let alike = chain::alike(held, args.value);
                    if let (Some(old), Some(data), true) = (old, args.data, alike) {
                        release_above_child(op);
                        if chain::same(op, old, data)? {
                            return Ok(Progress::Done(Put::Identical));
                        }
                    }
                    return Err(StoreError::Corrupt(format!(
                        "page {named:?}: §9.1: the entry key holds a different value \
                         (I-ENTRY-UNIQUE)"
                    )));
                }
            }
        } else if matches!(args.over, Over::Same(_)) {
            return Ok(Progress::Done(Put::Changed));
        }
    }
    let gone: Vec<usize> = replaced.iter().map(|(i, _)| *i).collect();
    let old = replaced.and_then(|(_, old)| old);

    // L2: the fit test, on an owned copy of the leaf.
    let fits = {
        let leaf = top(op)?;
        let mut copy = leaf.page.to_vec();
        accepts(&mut copy, args.key, args.value, &gone)?
    };
    if fits {
        return fit(op, events, args, e, &gone, &gone, old);
    }

    // L3: the prune's marks (§10.3), then the fit test with them, and the
    // slot the put replaces, counted as gone (§6.4 "Atomicity").
    let mut marks = {
        let leaf = top(op)?;
        let cells = leaf_cells(&leaf.page).map_err(|err| damaged(leaf.page.key(), err))?;
        prune::marks(&cells, args.w).map_err(|err| damaged(leaf.page.key(), err))?
    };
    // A GC mutation at `w` follows: the next image's watermark covers it
    // (§10.5 I-GCW; card A-7c). The replaced slot is none.
    if !marks.is_empty() {
        op.gate()?.raise_gc_w(args.w)?;
    }
    marks.extend(&gone);
    marks.sort_unstable();
    marks.dedup();
    let fits = {
        let leaf = top(op)?;
        let mut copy = leaf.page.to_vec();
        accepts(&mut copy, args.key, args.value, &marks)?
    };
    if fits {
        return fit(op, events, args, e, &marks, &gone, old);
    }

    // L4: the split, planned on owned copies of the path.
    let plan = plan::make(&op.path, args.key, args.value, &marks)?;
    // The event's count: a plan of more pages than a u32 names cannot be made.
    fire!(
        events,
        PlanReady {
            new_pages: u32::try_from(plan.new_pages).unwrap_or(u32::MAX),
            root_split: plan.root_split,
            height: plan.height,
        }
    );
    height_admits(&plan, h_max)?;

    // L5: the MapLeafs of the pages the split will dirty (§5.6, card S-MU).
    let leaf_at = op.path.len().saturating_sub(1);
    let mut to_dirty: Vec<usize> = Vec::with_capacity(plan.levels.len().saturating_add(1));
    to_dirty.push(leaf_at);
    for level in &plan.levels {
        to_dirty.push(level.at);
    }
    if !pin_mapleafs(op, events, &to_dirty)? {
        return Ok(Progress::Retry);
    }

    // L6, L7: the frames, then the LPIDs, the operation's first mutation.
    if !reserve(op, events, plan.new_pages)? {
        return Ok(Progress::Retry);
    }
    let Some(lpids) = allocate(op, events, plan.new_pages)? else {
        return Ok(Progress::Retry);
    };

    // L8–L9: from here no restart; every error fails the operation.
    split(op, events, (args.key, args.value), e, &plan, &marks, &lpids)?;
    settle_chains(op, events, args, e, old)?;
    // L11: `run`'s `finish` releases every latch, pin and unused frame and
    // fires `GateReleased { mutated: true }`.
    Ok(Progress::Done(done(&gone)))
}

/// Work 5, step 5: a plan that splits the root of a tree of `h_max` levels is
/// refused with 53200, before the first mutation (§5.4).
pub(super) fn height_admits(plan: &Plan, h_max: u32) -> Result<(), StoreError> {
    if plan.root_split && plan.height >= h_max {
        return Err(StoreError::HeightBound {
            depth: h_max.saturating_add(1),
            bound: h_max,
        });
    }
    Ok(())
}

/// L6: exactly `pages` frames (§5.4's reservation term), taken in the form
/// that never waits (§5.3). Answers `false` when the attempt restarted.
pub(super) fn reserve<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    pages: usize,
) -> Result<bool, StoreError> {
    op.frames_wanted = pages;
    while op.reserved.len() > pages {
        op.reserved.pop();
    }
    while op.reserved.len() < pages {
        let taken = match op.pool.try_reserve_with(&Hold::gated_latched(op.gate()?)) {
            Ok(Some(res)) => Some(res),
            Ok(None) | Err(StoreError::Restart(_)) => None,
            Err(err) => return Err(err),
        };
        match taken {
            Some(res) => op.reserved.push(res),
            None => {
                op.restart::<()>(events, Cause::NoFrame)?;
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// L7: `pages` LPIDs, A-4a-B's A1–A3 in one hold of the free-set lock.
/// `Taken` is the operation's first mutation. Answers `None` when the attempt
/// restarted.
pub(super) fn allocate<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    pages: usize,
) -> Result<Option<Vec<u64>>, StoreError> {
    let fanout = op.pool.cmap()?.fanout();
    fire!(
        events,
        BeforeAlloc {
            lpids: u32::try_from(pages).unwrap_or(u32::MAX),
        }
    );
    let held: Vec<u64> = op.held.iter().map(|(leaf, _)| *leaf).collect();
    let (lpids, pins) = match op.pool.alloc_lpids(pages, &held, op.gate()?) {
        Ok(LpidAlloc::Taken { lpids, pins }) => (lpids, pins),
        Ok(LpidAlloc::Restart(r)) => {
            op.restart::<()>(events, Cause::Alloc(&r))?;
            return Ok(None);
        }
        Err(err) => return Err(err),
    };
    op.mutated = true;
    fire!(events, FirstMutation);
    // A2: the new pins, and the held pins under which an LPID was taken,
    // stay; the other held pins are dropped (§5.4's third term).
    op.held
        .retain(|(leaf, _)| lpids.iter().any(|x| x / fanout == *leaf));
    op.alloc_pins.extend(pins);
    fire!(
        events,
        Allocated {
            lpids: lpids.clone(),
        }
    );
    Ok(Some(lpids))
}

/// The last page of the path.
pub(super) fn top<'o, 'p, H: File, P: Primitives>(
    op: &'p Op<'o, H, P>,
) -> Result<&'p Held<'o, H, P>, StoreError> {
    op.path
        .last()
        .ok_or_else(|| internal("the writer's path holds no page"))
}

/// A page-parsing error, named by the page it was found in.
pub(super) fn damaged(named: PageKey, e: StoreError) -> StoreError {
    StoreError::Corrupt(format!("page {named:?}: {e}"))
}

/// A plan/apply drift (Work 4's L8): an engine invariant violation.
pub(super) fn drift(what: &str) -> StoreError {
    StoreError::Internal(format!(
        "plan/apply drift: {what} (the execution refused what the plan accepted on a copy)"
    ))
}

/// A plan/apply drift from a page routine's error.
pub(super) fn drift_from(what: &str, e: StoreError) -> StoreError {
    StoreError::Internal(format!(
        "plan/apply drift: {what}: {e} (the execution refused what the plan accepted on a copy)"
    ))
}

/// A leaf's cells as [`prune::marks`] takes them: each a borrowed key and value.
type BorrowedCells<'a> = Vec<(&'a [u8], &'a [u8])>;

/// The cells of a leaf, as [`prune::marks`] takes them.
fn leaf_cells(buf: &[u8]) -> Result<BorrowedCells<'_>, StoreError> {
    let body = Body::parse(buf)?;
    let nslots = body.header().nslots;
    let mut cells: BorrowedCells<'_> = Vec::with_capacity(nslots);
    for i in 0..nslots {
        cells.push(body.leaf_cell(i)?);
    }
    Ok(cells)
}

/// Whether an owned copy of a leaf takes `(key, value)` once the `marks`
/// are counted as gone (Work 4's L2 and L3; the seed's fit test): the marked
/// cells are removed, highest slot first, then `page::leaf_insert` says.
pub(super) fn accepts(
    copy: &mut [u8],
    key: &[u8],
    value: &[u8],
    marks: &[usize],
) -> Result<bool, StoreError> {
    for &i in marks.iter().rev() {
        page::leaf_remove(copy, i)?;
    }
    match page::leaf_find(copy, key)? {
        Ok(_) => Err(internal("the leaf holds the key the step inserts")),
        Err(pos) => page::leaf_insert(copy, pos, key, value),
    }
}

/// L5 for the path pages at `to_dirty` (card A-4a-C, Work 4; §5.6 "Restart";
/// card S-MU): each clean page's MapLeaf is pinned, kept from an earlier
/// attempt or taken now, before the first mutation; a cold one restarts the
/// operation, which pins it holding nothing. First each kept pin that no
/// page there needs is released. Answers `false` when the attempt restarted.
pub(super) fn pin_mapleafs<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    to_dirty: &[usize],
) -> Result<bool, StoreError> {
    let pool = op.pool;
    let fanout = pool.cmap()?.fanout();
    // The MapLeaf indexes the step needs, each once.
    let mut needed: Vec<u64> = Vec::with_capacity(to_dirty.len());
    for &at in to_dirty {
        let page = op
            .path
            .get(at)
            .ok_or_else(|| internal("the writer's path names no page to dirty"))?;
        // A dirty page's MapLeaf is already held by §4.1's pin.
        if !page.page.is_dirty() {
            let index = page.lpid / fanout;
            if !needed.contains(&index) {
                needed.push(index);
            }
        }
    }
    // "A retry releases, before it pins another, each that no page it now
    // plans to dirty needs" (§5.6).
    op.dirty_pins.retain(|(index, _)| needed.contains(index));
    for &index in &needed {
        if op.dirty_pins.iter().any(|(kept, _)| *kept == index) {
            continue;
        }
        match pool.pin_resident(PageKey::MapLeaf(index))? {
            Some(pin) => op.dirty_pins.push((index, pin)),
            None => {
                op.restart::<()>(events, Cause::ColdMapLeaf(index))?;
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// L10, the one mutation entry point (card A-4a-C, Work 4; §5.6; card
/// A-7a): `page`'s first mutation in epoch `e`, the gate's, goes through
/// [`HeldPage::write_guard`] — its epoch-`k` content copied into the reserve
/// where §5.6 "When it copies" says so, by a draw or a claim that takes no
/// map latch and no ordinary frame, so on a clean LPID page A-3c still takes
/// §4.1's pin from the MapLeaf L5 pinned — then the page is marked dirty at
/// `e`; and `FirstMutation` fires if the operation has not mutated, once,
/// before the caller changes the page. No new restart: a dirty page's
/// MapLeaf pin is already held (§4.1), and a copy needs no MapLeaf
/// (R-1-memory §4.3). The header's `epoch` is the page writer's at the seal
/// (§3.1), not this call's.
pub(super) fn mutate<H: File, P: Primitives>(
    mutated: &mut bool,
    events: Events<'_>,
    page: &mut HeldPage<'_, H, P>,
    e: u32,
) -> Result<(), StoreError> {
    page.write_guard(e)?;
    if !*mutated {
        *mutated = true;
        fire!(events, FirstMutation);
    }
    Ok(())
}

/// The FIT and PRUNE-FIT ends (Work 4's L5, L8 and L11): nothing is reserved;
/// the leaf's MapLeaf is pinned if the leaf is clean, then in one latch hold
/// the leaf is marked dirty, the marked cells removed and the cell inserted.
fn fit<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    args: &Args<'_>,
    e: u32,
    marks: &[usize],
    gone: &[usize],
    old: Option<ChainRef>,
) -> Result<Progress<Put>, StoreError> {
    let leaf_at = op.path.len().saturating_sub(1);
    if !pin_mapleafs(op, events, &[leaf_at])? {
        return Ok(Progress::Retry);
    }
    place(op, events, (args.key, args.value), e, marks)?;
    settle_chains(op, events, args, e, old)?;
    Ok(Progress::Done(done(gone)))
}

/// L8 without a split: in one latch hold the leaf is marked dirty, the
/// marked cells removed and `cell` inserted.
pub(super) fn place<H: File, P: Primitives>(
    op: &mut Op<'_, H, P>,
    events: Events<'_>,
    (key, value): (&[u8], &[u8]),
    e: u32,
    marks: &[usize],
) -> Result<(), StoreError> {
    let Op { mutated, path, .. } = op;
    let leaf = path
        .last_mut()
        .ok_or_else(|| internal("the writer's path holds no leaf"))?;
    let named = leaf.page.key();
    mutate(mutated, events, &mut leaf.page, e)?;
    for &i in marks.iter().rev() {
        page::leaf_remove(&mut leaf.page, i).map_err(|err| drift_from("the leaf's prune", err))?;
    }
    let pos = match page::leaf_find(&leaf.page, key).map_err(|err| damaged(named, err))? {
        Ok(_) => return Err(drift("the leaf holds the key its copy did not")),
        Err(pos) => pos,
    };
    if !page::leaf_insert(&mut leaf.page, pos, key, value).map_err(|err| damaged(named, err))? {
        return Err(drift("the leaf refused the cell its copy took"));
    }
    Ok(())
}

/// The end of a put whose value takes a chain, or that replaced an entry
/// with one, once its cell is placed (S-STORE §6.7; cards A-5-B and A-5-C);
/// nothing otherwise. It releases everything but the page that holds the
/// cell: `P` and every other page once, before both. Then it frees the old
/// chain, builds the new one ("it frees the old chain before it builds the
/// new one") and writes the reference to it into the cell. The cell's latch is
/// not released from the cell's placing to the operation's end.
fn settle_chains<H: File, P: Primitives>(
    op: &mut Op<'_, H, P>,
    events: Events<'_>,
    args: &Args<'_>,
    e: u32,
    old: Option<ChainRef>,
) -> Result<(), StoreError> {
    if old.is_none() && args.data.is_none() {
        return Ok(());
    }
    // The cell's page: the path's leaf, or a page the split made.
    let mut at = None;
    for (j, page) in op.new_pages.iter().enumerate() {
        if page::header(page)?.kind == PageKind::Leaf && page::leaf_find(page, args.key)?.is_ok() {
            at = Some(j);
        }
    }
    let lpid = match at {
        Some(j) => {
            op.path.clear();
            op.new_pages.truncate(j.saturating_add(1));
            op.new_pages.drain(..j);
            match op.new_pages.first().map(CreatedPage::key) {
                Some(PageKey::Lpid(x)) => x,
                _ => return Err(internal("the split's leaf has no LPID")),
            }
        }
        None => {
            op.new_pages.clear();
            release_above_child(op);
            top(op)?.lpid
        }
    };
    op.cold = None;
    op.dirty_pins.clear();
    op.held.clear();
    op.alloc_pins.clear();
    op.reserved.clear();
    fire!(events, LeafOnly { leaf: lpid });
    // Only the event names the page.
    #[cfg(not(feature = "test-hooks"))]
    let _ = lpid;
    if let Some(old) = old {
        chain::free(op, events, e, old)?;
    }
    let Some(data) = args.data else {
        return Ok(());
    };
    // The cell's reference, with the check that was computed before the gate.
    let chain = chain::of(args.value)?
        .ok_or_else(|| internal("the cell of a value in a chain names no chain"))?;
    let chain = chain::build(op, events, e, chain, data)?;
    let page: &mut [u8] = match (op.new_pages.first_mut(), op.path.last_mut()) {
        (Some(page), _) => page,
        (None, Some(leaf)) => &mut leaf.page,
        (None, None) => return Err(internal("the insert holds no leaf")),
    };
    let i = page::leaf_find(page, args.key)?
        .map_err(|_| internal("the leaf lost the cell the insert placed"))?;
    page::leaf_patch_tail(page, i, &chain.to_bytes())
}

/// What a put that placed its cell answers: `gone` holds the slot it
/// replaced.
fn done(gone: &[usize]) -> Put {
    if gone.is_empty() {
        Put::New
    } else {
        Put::Replaced
    }
}

/// The page kind a new page of the plan is created as.
fn kind_of(kind: PageKind) -> Kind {
    match kind {
        PageKind::Leaf => Kind::Leaf,
        PageKind::Inner => Kind::Inner,
    }
}

/// The LPID of the `i`-th page the allocation gave.
fn allocated(lpids: &[u64], i: usize) -> Result<&u64, StoreError> {
    lpids
        .get(i)
        .ok_or_else(|| internal("the allocation gave fewer LPIDs than the plan needs"))
}

/// Create the page of LPID `x`, which the operation has just allocated, in a
/// frame it reserved, born dirty at `e` (§5.4 "The load"). The caller puts the
/// page into the context before it does anything that can fail.
pub(super) fn create_page<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    x: u64,
    kind: Kind,
    e: u32,
) -> Result<CreatedPage<'o, H, P>, StoreError> {
    let pool = op.pool;
    let key = PageKey::Lpid(x);
    loop {
        let Some(res) = op.reserved.pop() else {
            return Err(internal(
                "the operation holds no reserved frame for a page it creates (S-STORE §5.4)",
            ));
        };
        match pool.create(res, key, kind, e)? {
            CreateOutcome::Created(made) => return Ok(made),
            // A frame holds an allocated LPID's page live: damage.
            CreateOutcome::Exists(pin, res) => {
                op.alloc_pins.push(pin);
                op.reserved.push(res);
                return Err(StoreError::Corrupt(format!(
                    "a frame holds LPID {x}'s page live where the allocator called the LPID \
                     free (S-STORE §5.4, §9.2)"
                )));
            }
            // Being loaded: wait for that load holding the tree's latches
            // and no map latch, then look again.
            CreateOutcome::Loading(res) => {
                op.reserved.push(res);
                pool.wait_settled(key)?;
            }
        }
    }
}

/// L8 and L9 (card A-4a-C, Work 4): from the `Taken` of L7 on, every error
/// fails the operation. In order: each new page is created in a reserved
/// frame; the leaf is marked dirty and the marks applied; the plan is
/// executed bottom-up with the LPIDs in order; a root split rewrites the root.
pub(super) fn split<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    cell: (&[u8], &[u8]),
    e: u32,
    plan: &Plan,
    marks: &[usize],
    lpids: &[u64],
) -> Result<(), StoreError> {
    // (1) Create each new page (§5.4 "The load"), born dirty at `e` in its
    // reserved frame.
    for (i, kind) in plan.kinds.iter().enumerate() {
        let x = *allocated(lpids, i)?;
        let made = create_page(op, x, kind_of(*kind), e)?;
        // The context holds the page before anything can fail on it (§9.2
        // item 1; card A-4a-C's rework, R2).
        op.new_pages.push(made);
        let made = op
            .new_pages
            .last_mut()
            .ok_or_else(|| internal("the split lost a page it had just made"))?;
        page::init_body(made, *kind)?;
    }

    // (2) The leaf: mutate, then the prune's marks, highest slot first
    // (§10.3: the prune "must run before a leaf split"; §6.4: it "applies
    // exactly those marks").
    {
        let Op { mutated, path, .. } = op;
        let leaf = path
            .last_mut()
            .ok_or_else(|| internal("the writer's path holds no leaf"))?;
        mutate(mutated, events, &mut leaf.page, e)?;
        for &i in marks.iter().rev() {
            page::leaf_remove(&mut leaf.page, i)
                .map_err(|err| drift_from("the leaf's prune", err))?;
        }
    }

    // (3) Bottom-up, with the LPIDs in order.
    let leaf_is_root = plan.root_split && plan.levels.is_empty();
    // What the level below split into: its LPID, the new page's, the separator.
    let mut child: Option<(u64, u64, Vec<u8>)> = None;
    // How many new pages were linked.
    let mut taken = 0usize;
    if !leaf_is_root {
        let Op {
            path, new_pages, ..
        } = op;
        let leaf = path
            .last_mut()
            .ok_or_else(|| internal("the writer's path holds no leaf"))?;
        let right = new_pages
            .first_mut()
            .ok_or_else(|| internal("the split made no page for the leaf's right half"))?;
        let leaf_lpid = leaf.lpid;
        let sep = page::leaf_split_at(&mut leaf.page, right, cell, plan.leaf.m)
            .map_err(|err| drift_from("the leaf's split", err))?;
        if sep != plan.leaf.s1 {
            return Err(drift("the leaf's separator differs from the plan's"));
        }
        child = Some((leaf_lpid, *allocated(lpids, 0)?, sep));
        taken = 1;
    }

    for level in &plan.levels {
        let Some((below, new, sep)) = child.clone() else {
            return Err(internal("a level of the plan changes nothing below it"));
        };
        // The separator change, on the page as it is.
        let (list, rightmost) = {
            let page = op
                .path
                .get(level.at)
                .ok_or_else(|| internal("the writer's path names no ancestor"))?;
            plan::separator_change(&page.page, below, new, &sep)?
        };
        let page_is_root = level.at == 0 && op.path.first().is_some_and(|page| page.depth == 1);
        if level.absorbs {
            let Op { mutated, path, .. } = op;
            let page = path
                .get_mut(level.at)
                .ok_or_else(|| internal("the writer's path names no ancestor"))?;
            mutate(mutated, events, &mut page.page, e)?;
            if !page::inner_rebuild(&mut page.page, &list, rightmost)
                .map_err(|err| drift_from("an ancestor's absorb", err))?
            {
                return Err(drift("an ancestor no longer absorbs what its copy did"));
            }
            break;
        }
        if page_is_root {
            // L9: the root's content goes into its two new pages, and the
            // root is rewritten under its own LPID (§6.3, I-ROOT-STABLE).
            root_split(
                op,
                events,
                e,
                plan,
                &(list, rightmost),
                level.up.as_deref(),
                lpids,
            )?;
            break;
        }
        let index = taken;
        taken = taken.saturating_add(1);
        let new_lpid = *allocated(lpids, index)?;
        let Op {
            mutated,
            path,
            new_pages,
            ..
        } = op;
        let page = path
            .get_mut(level.at)
            .ok_or_else(|| internal("the writer's path names no ancestor"))?;
        let page_lpid = page.lpid;
        let right = new_pages
            .get_mut(index)
            .ok_or_else(|| internal("the split made no page for an ancestor's right half"))?;
        mutate(mutated, events, &mut page.page, e)?;
        let up = page::inner_split_list(&mut page.page, right, &list, rightmost)
            .map_err(|err| drift_from("an ancestor's split", err))?;
        if level.up.as_ref() != Some(&up) {
            return Err(drift("an ancestor's separator differs from the plan's"));
        }
        child = Some((page_lpid, new_lpid, up));
    }

    if leaf_is_root {
        // L9 for a leaf root: its cells after the prune and the new cell,
        // split at the plan's point, go into the two new pages, and the root
        // is rewritten under its own LPID (§6.3, I-ROOT-STABLE).
        let Op {
            path, new_pages, ..
        } = op;
        let root = path
            .last_mut()
            .ok_or_else(|| internal("the writer's path holds no root"))?;
        let (a_lpid, b_lpid) = (*allocated(lpids, 0)?, *allocated(lpids, 1)?);
        let (a, b) = {
            let (left, rest) = new_pages.split_at_mut(1);
            (
                left.first_mut()
                    .ok_or_else(|| internal("the root split made no left page"))?,
                rest.first_mut()
                    .ok_or_else(|| internal("the root split made no right page"))?,
            )
        };
        copy_body(&root.page, a)?;
        let sep = page::leaf_split_at(a, b, cell, plan.leaf.m)
            .map_err(|err| drift_from("the leaf root's split", err))?;
        if sep != plan.leaf.s1 {
            return Err(drift("the leaf root's separator differs from the plan's"));
        }
        if !page::inner_rebuild(&mut root.page, &[(PageId(a_lpid), sep)], PageId(b_lpid))
            .map_err(|err| drift_from("the leaf root's rewrite", err))?
        {
            return Err(drift("the rewritten root refused its two children"));
        }
        fire!(events, RootSplit { height_after: 2 });
    }
    Ok(())
}

/// L9 for an inner root (card A-4a-C, Work 4; §6.3): the root's cell list
/// after its separator change, `list`, is split by [`page::inner_split_list`]
/// into its two new pages, the last the allocation gave, and the root is
/// rewritten under its own LPID as an Inner page holding the left page and
/// the separator that moved up, with the right page as its right-most child.
fn root_split<H: File, P: Primitives>(
    op: &mut Op<'_, H, P>,
    events: Events<'_>,
    e: u32,
    plan: &Plan,
    change: &(InnerCells, PageId),
    up_planned: Option<&[u8]>,
    lpids: &[u64],
) -> Result<(), StoreError> {
    let (list, rightmost) = (&change.0, change.1);
    let b_at = plan
        .new_pages
        .checked_sub(1)
        .ok_or_else(|| internal("a root split makes no page"))?;
    let a_at = b_at
        .checked_sub(1)
        .ok_or_else(|| internal("a root split makes one page"))?;
    let (a_lpid, b_lpid) = (*allocated(lpids, a_at)?, *allocated(lpids, b_at)?);
    let Op {
        mutated,
        path,
        new_pages,
        ..
    } = op;
    let root = path
        .first_mut()
        .ok_or_else(|| internal("the writer's path holds no root"))?;
    // The two pages the allocation gave last, in LPID order.
    let (a, b) = {
        let (_, rest) = new_pages.split_at_mut(a_at);
        let (left, right) = rest.split_at_mut(1);
        (
            left.first_mut()
                .ok_or_else(|| internal("the root split made no left page"))?,
            right
                .first_mut()
                .ok_or_else(|| internal("the root split made no right page"))?,
        )
    };
    mutate(mutated, events, &mut root.page, e)?;
    let up = page::inner_split_list(a, b, list, rightmost)
        .map_err(|err| drift_from("the root's split", err))?;
    if up_planned != Some(up.as_slice()) {
        return Err(drift("the root's separator differs from the plan's"));
    }
    if !page::inner_rebuild(&mut root.page, &[(PageId(a_lpid), up)], PageId(b_lpid))
        .map_err(|err| drift_from("the root's rewrite", err))?
    {
        return Err(drift("the rewritten root refused its two children"));
    }
    fire!(
        events,
        RootSplit {
            height_after: plan.height.saturating_add(1),
        }
    );
    Ok(())
}

/// The slotted body of `from` over `to`'s: the B+tree header (the slot
/// count and the free pointers) and everything after it, keeping `to`'s page
/// header, whose `id` is what the next read compares (§3.3; §3.1: the
/// 24-byte page header, then the 20-byte B+tree header).
fn copy_body<H: File, P: Primitives>(
    from: &HeldPage<'_, H, P>,
    to: &mut CreatedPage<'_, H, P>,
) -> Result<(), StoreError> {
    let body = from
        .get(page::PAGE_HEADER..)
        .ok_or_else(|| internal("a page shorter than its header"))?;
    let target = to
        .get_mut(page::PAGE_HEADER..)
        .ok_or_else(|| internal("a page shorter than its header"))?;
    target.copy_from_slice(body);
    Ok(())
}
