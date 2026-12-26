//! §10.4's sweep traversal (card A-4b-B, Work 2–4; S-STORE §10.4 "Per
//! step", steps 1–5, `finish`, "The junction walk", "After the cascade" and
//! "Latching"; §11; §6.5's "Parent-overflow skip"): the leaf step, the
//! cascade and the junction walk, one gated operation per call of
//! `BTree::sweep_step`, around the descent of `write.rs` and the pack step
//! and the collapse of `pack.rs` (card A-4b). §10.2's rule is the caller's,
//! through `GcStep`, and when sweeps run is card B-3's.
//!
//! Invariants owned here:
//! - **I-SPACE's count** (§6.5 "Parent-overflow skip": "The caller counts
//!   the skip (the sweep reports it, §10.4), and I-SPACE excludes the
//!   skipped `L` (§11)"; §10.4 "Sweep report"): a `Skipped` pack adds one
//!   to the token's count, once, and nothing else does; `Swept::Done`
//!   answers the token's count. Tests `row_i_space_forced_skip`
//!   (`tests/btree_space.rs`); mutant SKIP-UNCOUNTED.
//! - **The leaf step** (§10.4 steps 1–5: "Keep latched both the leaf `L`
//!   that holds the position and its parent `P`: `P` first, then `L`"; "If
//!   `L` has a right sibling `R` under `P`, latch `R` after `L`"; "Apply
//!   §10.2 in order to `L`'s entries past the resume position, then to all
//!   of `R`'s"; "Delete the marked entries"; "If `R` exists, run
//!   `pack(P, L, R)` (§6.5)"; "the resume position becomes 'after `R`'s
//!   last entry key'"): the path after the descent is `[P, L]` or `[L]`,
//!   `R` is latched after `L`, the marks are the rule's over owned copies,
//!   the removals are the pack step's own and the plan is made on copies
//!   without them, and the next position is read from the cells before any
//!   deletion, so an empty `R` moves the sweep past `L` by its separator
//!   (card A-4b-B, Notes (i)). Tests `sweep_step_shape`,
//!   `sweep_visits_every_leaf_once`, `sweep_passes_an_empty_leaf`,
//!   `row_i_space_height_4`; mutants PACK-OFF, SWEEP-DROPS-PARENT,
//!   SWEEP-NO-ADVANCE, EMPTY-RIGHT-NO-ADVANCE.
//! - **The cascade's reach** (§10.4 step 5: "Root. If `X` is the root,
//!   collapse it while it is an inner page with one child"; "Rightmost
//!   child: go up"; "Otherwise, pack right ... `X_r` is `X`'s **right**
//!   neighbour (never its left one, §6.5)"; "If the pack moved cells from
//!   `X_r` into `X` ... run the **junction walk** from `X`"; the walk's "If
//!   `c` is the leaf `L`, stop", "If `c` is an inner page with `used(c) <
//!   U/4`, run `pack(X, c, c_r)`", "Otherwise, stop"; "After the cascade"):
//!   `finish` goes up through rightmost children and packs an inner page
//!   only with its right neighbour and only under `U/4`; a pack that moved
//!   cells into a page starts the junction walk, one page per call, which
//!   ends at the leaf with the position unchanged; every other end sets the
//!   position to the fence the token carries (below);
//!   a one-child root is collapsed through `pack::collapse` alone, one
//!   collapse per call. Tests `sweep_visits_every_leaf_once` (tree (ii) for
//!   the fence and the right neighbour), `sweep_resumes_mid_cascade`,
//!   `sweep_collapses_a_one_child_root`,
//!   `sweep_collapse_after_flip_copies_the_root`, `row_i_space_height_4`;
//!   mutants SWEEP-PACK-LEFT, CASCADE-ONE-LEVEL, JUNCTION-SKIP, FENCE-WRONG,
//!   SWEEP-NO-COLLAPSE, COLLAPSE-ROOT-NO-COPY.
//! - **I-GC-COMPLETE's traversal half** (§10.2; card A-4b-SWEEP): between any
//!   two calls, the rule has seen every entry before the token's place, and
//!   sees every other one later: the place is the position or, while a
//!   cascade is under way, its fence. The place is a key and never a page, so
//!   what others do between two calls (merges and redistributes either way,
//!   splits, a page freed and its LPID given again) moves entries between
//!   pages and none across it. The leaf step reads the fence while it holds
//!   the leaf, and nothing reads it again: the fence of the path of a later
//!   descent is past every entry that a merge has brought below that path.
//!   Tests `sweep_beside.rs`, `sweep_race.rs`; mutants FENCE-REREAD,
//!   FENCE-REREAD-JUNCTION, FENCE-DONE-BY-PATH.
//! - **I-LATCH** (§10.4 "Per step": "latches only top-down and left to
//!   right"; "Latching. Each pack is its own gated operation, reached by a
//!   fresh descent toward `x` that latches the parent first"; §5.3 "Order":
//!   "Nothing ever latches sideways or upward"): every call is one gated
//!   operation whose one descent latches a whole path top-down through
//!   `write.rs`'s `descend`; the pages a pack does not need are released,
//!   each its latch then its pin, before a sibling is latched, so a sibling
//!   is latched after its left neighbour and with nothing deeper held, and
//!   only in [`latch_right_after`]. Tests `sweep_step_shape` (at
//!   `PackReady` the path holds `P`, `L` and `R`), `sweep_visits_every_leaf_once`;
//!   mutants SWEEP-DROPS-PARENT, SWEEP-PACK-LEFT (and PACK-RIGHT-FIRST,
//!   card A-4c's, on `latch_right_after`).
//! - **The restart rule** (§5.6 "Restart": "An operation restarts only
//!   before its first mutation"; §10.4 step 1: "A non-resident page makes
//!   the step release everything, pin the page, and restart"; §5.4's path
//!   term: "plus the one page a restart pinned cold ..., which its retry's
//!   descent reaches or releases"): a cold page of the descent or a cold
//!   sibling restarts before any mutation, and a sibling's restart names
//!   the whole path's length plus one as its depth, so the kept pin lasts
//!   until the sibling is latched; the token is written only after `Op::run_skipping`
//!   answered `Done`. Tests `sweep_step_restarts_on_cold_page`,
//!   `sweep_step_poisoned_store`; mutant SWEEP-COLD-PIN-DROPPED.
//! - **A tree too tall for the step** (§9.2 "A tree too tall for a
//!   background step": "it releases its latches, pins and the gate and ends
//!   without the mark"; card A-4b-B-F1): the step's one operation runs
//!   through `op.rs`'s `Op::run_skipping`, which answers a
//!   `StoreError::HeightBound` met by the step's own descent before any
//!   mutation as it is, marks nothing and leaves the token as it was; every
//!   other error, a `HeightBound` of the rule's own among them, ends through
//!   `Pool::fail_stop`. The job that skips the tree is card B-3's. Tests
//!   `sweep_step_skips_a_tree_past_the_height_bound`,
//!   `sweep_step_marks_on_its_rules_error`; mutants HEIGHT-SKIP-POISONS,
//!   SWEEP-ERRORS-UNMARKED, HEIGHT-SKIP-BY-CLASS, HEIGHT-SKIP-ANY-ORIGIN.
//! - **A step frees no chain** (§10.4 step 3 "Chains first": a chain-bearing
//!   entry is deleted with its chain in a gated operation of its own; card
//!   A-5-B, ruling 7): a rule that marks one in `L` or `R` is `Invalid`
//!   before any mutation, since the removal would strand the chain. Test
//!   `sweep_refuses_a_chain_mark`; mutants SWEEP-FREES-NO-CHAIN,
//!   SWEEP-RIGHT-CHAIN.
//!
//! # Why the cascade reaches every page, at every height
//!
//! (§10.4, its paragraph of that name.) Only unswept pages shrink: in every
//! pack the right page has not yet been swept, and left pages and parents
//! only grow, except a parent whose own `finish` is still to come, so a page
//! the sweep has passed never drops below its clause again. Exemptions are
//! re-checked: a passed page loses its rightmost-child exemption only when
//! its parent gains cells from the right, which is exactly the junction
//! walk, which re-checks the page. And every inner page is finished after
//! its last change: `finish` recurses through rightmost children, so it
//! reaches every ancestor whose subtree has just ended, not only `L`'s
//! parent, and a page that gains unswept children from a merge or a
//! redistribute runs `finish` again when those children are done. At the
//! end of a complete sweep, therefore, every non-root inner page has been
//! checked against `U/4` after its last change, and every leaf has been
//! packed with its final right sibling, so both I-SPACE clauses hold at
//! every height (§11).

use std::borrow::Cow;
use std::cell::Cell;

use nucleus_env::File;

use super::op::{Held, Op, Progress, internal};
use super::pack::{self, Sides};
use super::roots::{Root, Rooted};
use super::write::{damaged, descend, mutate, pin_mapleafs};
use super::{Cascade, Events, GcStep, Marks, PackOutcome, Position, SweepPos, Swept, fire};
use crate::buf::Pool;
use crate::page::{self, PageKind};
use crate::store::{PageId, StoreError};
use crate::sync::Primitives;

/// What one step's operation decided. [`step`] writes it into the token
/// only once `Op::run_skipping` has answered `Done` (card A-4b-B, Work 2: "`pos` is
/// changed only once the operation has ended"), so a restart or an error
/// leaves the token as it was.
struct Answer {
    /// The token's next position.
    position: Position,
    /// The token's next cascade: `None` when none is under way.
    cascade: Option<Cascade>,
    /// Whether this step's pack was `Skipped` (§6.5), which the token counts
    /// once.
    skipped: bool,
    /// Whether the sweep is complete (§10.4 "Sweep report").
    done: bool,
}

/// [`BTree::sweep_step`](super::BTree::sweep_step)'s operation (card
/// A-4b-B, Work 2–4): the entry check, then the leaf step when no cascade is
/// under way and the cascade's `finish` or junction walk when one is, each as
/// one gated operation; the token takes the operation's answer only once the
/// operation has ended.
pub(super) fn step<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    root: Root<'_, P>,
    pos: &mut SweepPos,
    gc: &mut dyn GcStep,
    events: Events<'_>,
) -> Result<Rooted<Swept>, StoreError> {
    // The entry check (the module's fail-stop table): a step takes no entry,
    // so the poison's check is all of it.
    pool.poison().check()?;
    // "Tree end" with no cascade under way: the sweep is complete, and no
    // gate is taken (card A-4b-B, Work 2).
    if pos.cascade.is_none() && pos.position == Position::From(None) {
        return Ok(Rooted::Live(Swept::Done { skips: pos.skips }));
    }
    // A cascade runs on an inner page, at level 2 or above (§10.4 step 5:
    // "count levels from the leaves (a leaf is level 1)"; `finish` "runs on
    // an inner page `X`"; the junction walk, "from an inner page `X`"): a
    // token naming another level is the caller's bug, refused before the
    // gate as "Apply never sees it" (§3.2).
    if let Some(cascade) = pos.cascade.as_ref()
        && cascade.level < 2
    {
        return Err(pool.fail_stop(
            StoreError::Invalid(format!(
                "sweep_step: the token's cascade names level {}, where no inner page lies (S-STORE \
                 §10.4 step 5)",
                cascade.level
            )),
            (),
        ));
    }
    let SweepPos {
        position, cascade, ..
    } = pos;
    let op = Op::new(pool, 0);
    // The height bound's 53200 meets the step before its first mutation, so
    // the step has changed nothing: the operation is released with no mark
    // and the error is answered (§9.2 "A tree too tall for a background step").
    // Only the descent's: an error of the rule's own marks, whatever it is.
    let rule_failed = Cell::new(false);
    let ended = op.run_skipping(
        events,
        |op, events| match cascade {
            Some(c) => cascade_step(op, events, root, position, c),
            None => leaf_step(op, events, root, position, gc, &rule_failed),
        },
        |e| matches!(e, StoreError::HeightBound { .. }) && !rule_failed.get(),
    )?;
    // A sweep of a dropped tree stops, its token as it was (§6.8 "Root names").
    let Rooted::Live(answer) = ended else {
        return Ok(Rooted::Gone);
    };
    let skips = pos.skips.saturating_add(u64::from(answer.skipped));
    *pos = SweepPos {
        position: answer.position,
        cascade: answer.cascade,
        skips,
    };
    Ok(Rooted::Live(if answer.done {
        Swept::Done { skips }
    } else {
        Swept::Step
    }))
}

/// The start of every step's attempt (card A-4b's D2 as `delete.rs` writes
/// it): the gate, `GateAcquired`, then the gate's epoch and the pool's height
/// bound.
fn begin<H: File, P: Primitives>(
    op: &mut Op<'_, H, P>,
    events: Events<'_>,
) -> Result<(u32, u32), StoreError> {
    op.take_gate()?;
    fire!(events, GateAcquired);
    let e = op.gate()?.epoch();
    let h_max = op.pool.height_bound();
    Ok((e, h_max))
}

/// The key a descent routes by to reach the leaf that holds `position`
/// (§10.4 step 1: "Re-descent from the root by the resume position"): `x`
/// or `f`; at "tree end" a key past every entry key of the page size (§3.2's
/// `K_MAX`), which every inner page routes to its right-most child.
fn route_key(position: &Position, page_size: u32) -> Result<Cow<'_, [u8]>, StoreError> {
    Ok(match position {
        Position::After(x) => Cow::Borrowed(x),
        Position::From(Some(f)) => Cow::Borrowed(f),
        Position::From(None) => {
            let size = usize::try_from(page_size)
                .map_err(|_| internal("a page size past usize (S-STORE §2.1)"))?;
            Cow::Owned(vec![0xFF; page::k_max(size).saturating_add(1)])
        }
    })
}

/// The fence `f` of a latched path (§10.4 step 1: "On the way down, record
/// the **fence** `f`: the lowest separator to the right of the path, or
/// 'tree end'"): the separator right of the child `key` routes to, at the
/// deepest inner page that has one, since a deeper separator lies below the
/// page's own (§6.1); `None` is "tree end". The path's last page is the
/// leaf.
fn fence<H: File, P: Primitives>(
    op: &Op<'_, H, P>,
    key: &[u8],
) -> Result<Option<Vec<u8>>, StoreError> {
    let leaf_at = op
        .path
        .len()
        .checked_sub(1)
        .ok_or_else(|| internal("the descent left no leaf on the path"))?;
    for at in (0..leaf_at).rev() {
        let held = held(op, at)?;
        let named = held.page.key();
        let h = page::header(&held.page).map_err(|err| damaged(named, err))?;
        let (i, _) = page::inner_route(&held.page, key).map_err(|err| damaged(named, err))?;
        if i < h.nslots {
            let (_, sep) = page::inner_cell(&held.page, i).map_err(|err| damaged(named, err))?;
            return Ok(Some(sep.to_vec()));
        }
    }
    Ok(None)
}

/// The leaf step (card A-4b-B, Work 2; §10.4 steps 1–5), run when no cascade
/// is under way: S1 the descent, the fence and the release above `P`; S2
/// `R`; S3 the rule's marks; S4 the next position, before any deletion; S5
/// the removals and the pack; S6 the advance. `rule_failed` is set when S3's
/// rule answers an error, so that [`step`] can tell it from the descent's.
fn leaf_step<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    root: Root<'o, P>,
    position: &Position,
    gc: &mut dyn GcStep,
    rule_failed: &Cell<bool>,
) -> Result<Progress<Answer>, StoreError> {
    let (e, h_max) = begin(op, events)?;

    // S1: the descent, the whole path (nothing is released on the way), and
    // the fence read from it.
    let key = route_key(position, op.pool.page_size())?;
    if let Some(end) = descend(op, events, root, &key, None, u32::MAX, h_max)?.ends() {
        return Ok(end);
    }
    let h = path_height(op)?;
    let cold_depth = u32::try_from(h)
        .map_err(|_| internal("a path longer than u32::MAX pages (S-STORE §5.4)"))?
        .saturating_add(1);
    let fence = fence(op, &key)?;
    // Every page above the leaf's parent is released, each its latch then
    // its pin (§5.4's path term: "a pack step's path down to `P` with `L`
    // and `R` below it"; card A-4b-B's SF-3), so the path is `[P, L]`, or
    // `[L]` when the root is a leaf (§10.4 step 1: "there is no `P` and no
    // `R`").
    let leaf_at = op
        .path
        .len()
        .checked_sub(1)
        .ok_or_else(|| internal("the descent left no leaf on the path"))?;
    if let Some(p_at) = leaf_at.checked_sub(1) {
        op.path.drain(..p_at);
    }
    let l_at = op
        .path
        .len()
        .checked_sub(1)
        .ok_or_else(|| internal("the release left no leaf on the path"))?;

    // S2: `R`, the parent's child after `L`, latched after it. A cold one
    // restarts with a depth past the whole path's, since a retry descends
    // all of it (§5.4's path term; card A-4b's D5).
    let r_at = match l_at.checked_sub(1) {
        None => None,
        Some(p_at) => match latch_right_after(op, events, p_at, l_at, cold_depth)? {
            Progress::Retry => return Ok(Progress::Retry),
            Progress::Gone => return Ok(Progress::Gone),
            Progress::Done(r_at) => r_at,
        },
    };

    // S3: the rule's marks, over owned copies of `L` and `R` (§10.4 step 2).
    // `L`'s marks name slots past the position; an index past its list, or a
    // list not ascending, is XX000.
    let mut l_bytes = held_bytes(op, l_at)?;
    let mut r_bytes = match r_at {
        Some(at) => Some(held_bytes(op, at)?),
        None => None,
    };
    let (l_marks, r_marks) = {
        let offset = cells_before(&l_bytes, position)?;
        let l_past = cells_from(&l_bytes, offset)?;
        let r_all = match r_bytes.as_deref() {
            Some(r) => cells_from(r, 0)?,
            None => Vec::new(),
        };
        let Marks { l, r } = gc
            .marks(&l_past, &r_all)
            .inspect_err(|_| rule_failed.set(true))?;
        check_marks(&l, l_past.len(), "L")?;
        check_marks(&r, r_all.len(), "R")?;
        no_chain(&l, &l_past, "L")?;
        no_chain(&r, &r_all, "R")?;
        let slots = l
            .iter()
            .map(|&i| {
                offset
                    .checked_add(i)
                    .ok_or_else(|| internal("a marked slot of L past usize (S-STORE §10.4 step 2)"))
            })
            .collect::<Result<Vec<usize>, StoreError>>()?;
        (slots, r)
    };

    // S4: the next position, from the cells before any deletion (§10.4
    // step 5; card A-4b-B, Notes (i) and (ii)).
    let next = match r_bytes.as_deref() {
        // "If `R` existed, the resume position becomes 'after `R`'s last
        // entry key'"; an empty `R` has none: from the separator between
        // `L` and `R`, which routes to `R`, or to the `L` that took its
        // place.
        Some(r) => {
            if slots(r)? > 0 {
                Position::After(last_key(r)?)
            } else {
                Position::From(Some(separator_after(
                    op,
                    l_at.checked_sub(1).ok_or_else(|| {
                        internal("a right sibling with no parent on the path (S-STORE §6.5)")
                    })?,
                    l_at,
                )?))
            }
        }
        // "`L` was `P`'s rightmost child": after `L`'s last entry key, or
        // unchanged when `L` is empty (SF-1).
        None => {
            if slots(&l_bytes)? > 0 {
                Position::After(last_key(&l_bytes)?)
            } else {
                position.clone()
            }
        }
    };

    let Some(r_at) = r_at else {
        // Without `R` (card A-4b-B, Work 2, S5): the removals alone, nothing
        // if there is no mark; the leaf's MapLeaf is pinned first (§5.6).
        if !l_marks.is_empty() {
            if !pin_mapleafs(op, events, &[l_at])? {
                return Ok(Progress::Retry);
            }
            remove_marks(op, events, e, l_at, &l_marks)?;
        }
        return Ok(Progress::Done(if l_at == 0 {
            // S6, a leaf root: "tree end", which is a leaf root's fence,
            // since no page of its path has a separator (§10.4 step 1); the
            // sweep is complete.
            Answer {
                position: Position::From(fence),
                cascade: None,
                skipped: false,
                done: true,
            }
        } else {
            // S6: "`P`'s children are done, and the sweep runs the cascade
            // `finish(P)`", at level 2, on the next call.
            Answer {
                position: next,
                cascade: Some(Cascade {
                    level: 2,
                    junction: false,
                    fence,
                }),
                skipped: false,
                done: false,
            }
        }));
    };

    // S5, with `R` (§10.4 steps 3–4): `pack::step`, whose removals are the
    // marked cells of `L` and `R`, highest slot first and each page through
    // `mutate`, a page with no mark not touched, and whose plan is made on
    // the copies without them.
    let l_named = held(op, l_at)?.page.key();
    for &i in l_marks.iter().rev() {
        page::leaf_remove(&mut l_bytes, i).map_err(|err| damaged(l_named, err))?;
    }
    let r_named = held(op, r_at)?.page.key();
    for &i in r_marks.iter().rev() {
        let r = r_bytes
            .as_deref_mut()
            .ok_or_else(|| internal("the sweep holds no copy of its right sibling"))?;
        page::leaf_remove(r, i).map_err(|err| damaged(r_named, err))?;
    }
    let mut also_dirty: Vec<usize> = Vec::with_capacity(2);
    if !l_marks.is_empty() {
        also_dirty.push(l_at);
    }
    if !r_marks.is_empty() {
        also_dirty.push(r_at);
    }
    let p_bytes = held_bytes(op, 0)?;
    let r_plan = r_bytes
        .as_deref()
        .ok_or_else(|| internal("the sweep holds no copy of its right sibling"))?;
    let sides = Sides {
        p: 0,
        l: l_at,
        r: r_at,
    };
    let outcome = match pack::step(
        op,
        events,
        e,
        sides,
        (&p_bytes, &l_bytes, r_plan),
        &also_dirty,
        |op, events| {
            remove_marks(op, events, e, l_at, &l_marks)?;
            remove_marks(op, events, e, r_at, &r_marks)
        },
    )? {
        Progress::Retry => return Ok(Progress::Retry),
        Progress::Gone => return Ok(Progress::Gone),
        Progress::Done(outcome) => outcome,
    };
    // S6, with `R`: `Step`. A parent-overflow skip is counted (§6.5).
    Ok(Progress::Done(Answer {
        position: next,
        cascade: None,
        skipped: outcome == PackOutcome::Skipped,
        done: false,
    }))
}

/// The cascade's step (card A-4b-B, Work 3; §10.4 step 5 and "The junction
/// walk"), run when a cascade is under way: the same descent toward the
/// position's key, then `finish(X)` or the junction walk from `X`, `X` the
/// page at the cascade's level on the path.
fn cascade_step<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    root: Root<'o, P>,
    position: &Position,
    cascade: &Cascade,
) -> Result<Progress<Answer>, StoreError> {
    let (e, h_max) = begin(op, events)?;
    let key = route_key(position, op.pool.page_size())?;
    if let Some(end) = descend(op, events, root, &key, None, u32::MAX, h_max)?.ends() {
        return Ok(end);
    }
    let h = path_height(op)?;
    let cold_depth = u32::try_from(h)
        .map_err(|_| internal("a path longer than u32::MAX pages (S-STORE §5.4)"))?
        .saturating_add(1);
    let descent = Descent { e, h, cold_depth };
    if cascade.junction {
        junction(op, events, position, cascade, &descent)
    } else {
        finish(op, events, position, cascade, &descent)
    }
}

/// What a cascade step's descent found (card A-4b-B, Work 3: "One operation
/// per call: the same descent toward the position's key"; "with `h` the path's
/// length, the page at level `ℓ` is the path's page number `h − ℓ` from the
/// top").
struct Descent {
    /// The gate's epoch.
    e: u32,
    /// The path's length `h`, the tree's height: the leaf's depth.
    h: usize,
    /// The depth a restart for a cold sibling reports, the path's length
    /// plus one, so the kept pin lasts until the sibling is latched (§5.4).
    cold_depth: u32,
}

impl Cascade {
    /// "End" (card A-4b-B, Work 3): "the cascade is `None`, the position
    /// becomes `From(f)`, and the answer is `Done` if `f` is `None`, else
    /// `Step`", `f` the fence the token carries; `skipped` when the step's pack
    /// was `Skipped`.
    fn end(&self, skipped: bool) -> Answer {
        Answer {
            position: Position::From(self.fence.clone()),
            cascade: None,
            skipped,
            done: self.fence.is_none(),
        }
    }

    /// The cascade goes on at `level`, with a junction walk or without; the
    /// position and the fence stay (card A-4b-B, Work 3: a step that changes
    /// the cascade and nothing else).
    fn goes_on(&self, position: &Position, level: u32, junction: bool) -> Answer {
        Answer {
            position: position.clone(),
            cascade: Some(Cascade {
                level,
                junction,
                fence: self.fence.clone(),
            }),
            skipped: false,
            done: false,
        }
    }
}

/// The path's index of the page at `level` (card A-4b-B, Work 3: "with `h`
/// the path's length, the page at level `ℓ` is the path's page number `h −
/// ℓ` from the top, counted from 0, and `ℓ ≥ h` is the root").
fn level_index(level: u32, h: usize) -> usize {
    match usize::try_from(level) {
        Ok(level) if level < h => h - level,
        _ => 0,
    }
}

/// `finish(X)` at the cascade's level (card A-4b-B, Work 3; §10.4 step 5:
/// "runs on an inner page `X` whose children are all done"), its three items
/// in their order, over `descent`, what the step's descent found.
fn finish<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    position: &Position,
    cascade: &Cascade,
    descent: &Descent,
) -> Result<Progress<Answer>, StoreError> {
    let Descent { e, h, cold_depth } = descent;
    let level = cascade.level;
    let x_at = level_index(level, *h);
    // 1. Root: collapse it while it is an inner page with one child (§6.3).
    if x_at == 0 {
        if !one_child_root(op)? {
            return Ok(Progress::Done(cascade.end(false)));
        }
        // The root and its only child stay on the path; the MapLeafs of both
        // are pinned before the root's first mutation (§5.6 "Restart").
        op.path.truncate(2);
        if !pin_mapleafs(op, events, &[0, 1])? {
            return Ok(Progress::Retry);
        }
        pack::collapse(op, events, *e, 0, 1)?;
        // One collapse per call (card A-4b-B, Notes Q5): the root is at one
        // level less now, and the next call collapses again if it is again
        // an inner page with one child.
        if one_child_root(op)? {
            let below = level.checked_sub(1).ok_or_else(|| {
                internal("an inner root at level 1, where §6.3 puts a leaf (S-STORE §6.3)")
            })?;
            return Ok(Progress::Done(cascade.goes_on(position, below, false)));
        }
        return Ok(Progress::Done(cascade.end(false)));
    }
    let g_at = x_at
        .checked_sub(1)
        .ok_or_else(|| internal("a non-root page of the cascade with no parent on the path"))?;
    // 2. Rightmost child: `X` is exempt (§11), and `G`'s children are done
    // too, so `finish(G)`.
    if rightmost_child(op, g_at, x_at)? {
        let above = level
            .checked_add(1)
            .ok_or_else(|| internal("a cascade level past u32::MAX (S-STORE §10.4 step 5)"))?;
        return Ok(Progress::Done(cascade.goes_on(position, above, false)));
    }
    // 3. Otherwise, pack right, and only under `U/4`.
    if !under_quarter(op, x_at)? {
        return Ok(Progress::Done(cascade.end(false)));
    }
    // `[G, X]`: nothing above `G`, nothing below `X`, then `X_r` after `X`.
    op.path.drain(..g_at);
    op.path.truncate(2);
    match pack_right(op, events, *e, *cold_depth)? {
        Progress::Retry => Ok(Progress::Retry),
        Progress::Gone => Ok(Progress::Gone),
        Progress::Done(None | Some(PackOutcome::Full)) => Ok(Progress::Done(cascade.end(false))),
        Progress::Done(Some(PackOutcome::Skipped)) => Ok(Progress::Done(cascade.end(true))),
        // "If the pack moved cells from `X_r` into `X` (a merge or a
        // redistribute), run the junction walk from `X`."
        Progress::Done(Some(PackOutcome::Merged | PackOutcome::Redistributed { .. })) => {
            Ok(Progress::Done(cascade.goes_on(position, level, true)))
        }
    }
}

/// The junction walk from `X` at the cascade's level (card A-4b-B, Work 3;
/// §10.4 "The junction walk", "from an inner page `X` that has just gained
/// cells from its right neighbour"), its three items in their order; `c` is the page at
/// `level − 1` on the path, `X`'s former rightmost child.
fn junction<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    position: &Position,
    cascade: &Cascade,
    descent: &Descent,
) -> Result<Progress<Answer>, StoreError> {
    let Descent { e, h, cold_depth } = descent;
    let level = cascade.level;
    let x_at = level_index(level, *h);
    let c_at = x_at.saturating_add(1);
    if c_at >= *h {
        // No child of `X` is on the path: nothing is left to re-check.
        return Ok(Progress::Done(cascade.end(false)));
    }
    // 1. "`c` is the leaf `L`: stop. The leaf step that follows packs `L`
    // with `c_r`" (§10.4 "After the cascade": "the position stays 'after
    // `x`'").
    let c_is_leaf = {
        let c = held(op, c_at)?;
        let named = c.page.key();
        page::header(&c.page)
            .map_err(|err| damaged(named, err))?
            .kind
            == PageKind::Leaf
    };
    if c_is_leaf {
        return Ok(Progress::Done(Answer {
            position: position.clone(),
            cascade: None,
            skipped: false,
            done: false,
        }));
    }
    // 3. Otherwise: End. (`c` not under `U/4`, or with no right sibling
    // under `X`.)
    if !under_quarter(op, c_at)? || rightmost_child(op, x_at, c_at)? {
        return Ok(Progress::Done(cascade.end(false)));
    }
    // 2. "`c` is an inner page with `used(c) < U/4`": `pack(X, c, c_r)`,
    // with `[X, c]` on the path and `c_r` after `c`.
    op.path.drain(..x_at);
    op.path.truncate(2);
    let below = level
        .checked_sub(1)
        .ok_or_else(|| internal("a junction walk from a page at level 1 (S-STORE §10.4)"))?;
    match pack_right(op, events, *e, *cold_depth)? {
        Progress::Retry => Ok(Progress::Retry),
        Progress::Gone => Ok(Progress::Gone),
        Progress::Done(None | Some(PackOutcome::Full)) => Ok(Progress::Done(cascade.end(false))),
        Progress::Done(Some(PackOutcome::Skipped)) => Ok(Progress::Done(cascade.end(true))),
        // "If that pack moved cells into `c`, continue the walk from `c`,
        // one level down."
        Progress::Done(Some(PackOutcome::Merged | PackOutcome::Redistributed { .. })) => {
            Ok(Progress::Done(cascade.goes_on(position, below, true)))
        }
    }
}

/// Pack the page at `1` with the parent's child after it (card A-4b-B, Work
/// 3: "`X_r`, the child after `X`, latched after it as S2 does, and
/// `pack::step(G, X, X_r)`"; "`pack::step(X, c, c_r)`"), on a path that
/// holds exactly `[P, L]`: `R` is latched after `L`, with `cold_depth` the
/// depth a restart for a cold `R` reports, then `pack::step` with no
/// removal of the caller's. `Done(None)` when `L` is `P`'s right-most child,
/// so there is no `R`.
fn pack_right<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    e: u32,
    cold_depth: u32,
) -> Result<Progress<Option<PackOutcome>>, StoreError> {
    let r_at = match latch_right_after(op, events, 0, 1, cold_depth)? {
        Progress::Retry => return Ok(Progress::Retry),
        Progress::Gone => return Ok(Progress::Gone),
        Progress::Done(r_at) => r_at,
    };
    let Some(r_at) = r_at else {
        return Ok(Progress::Done(None));
    };
    let sides = Sides {
        p: 0,
        l: 1,
        r: r_at,
    };
    let (p_bytes, l_bytes, r_bytes) = (
        held_bytes(op, 0)?,
        held_bytes(op, 1)?,
        held_bytes(op, r_at)?,
    );
    match pack::step(
        op,
        events,
        e,
        sides,
        (&p_bytes, &l_bytes, &r_bytes),
        &[],
        |_op, _events| Ok(()),
    )? {
        Progress::Retry => Ok(Progress::Retry),
        Progress::Gone => Ok(Progress::Gone),
        Progress::Done(outcome) => Ok(Progress::Done(Some(outcome))),
    }
}

/// Latch the parent's child after the page at `page_at`, the one function
/// every right sibling of the sweep goes through (card A-4b-B, Work 2, S2:
/// "`R` is `P`'s child after `L`, if any: `pin_resident`, else
/// `restart(ColdPage { key, depth: leaf_depth + 1 })`; latched after `L`,
/// then `op.passed`. The depth is past the whole path's, since a retry
/// descends all of it"): `cold_depth` is that depth, the whole path's length
/// plus one, so the retry's own descent does not drop the pin before the
/// sibling is latched, whatever level the sibling is at (§5.4's path term;
/// A-4b's `pack::latch_after`). The sibling joins the path after the page,
/// at the page's depth, so `pack::step` sees `P` as the root only when it
/// is. `Done(None)` when the page is the parent's right-most child.
fn latch_right_after<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    parent_at: usize,
    page_at: usize,
    cold_depth: u32,
) -> Result<Progress<Option<usize>>, StoreError> {
    let (page_lpid, depth) = {
        let page = held(op, page_at)?;
        (page.lpid, page.depth)
    };
    let after = {
        let parent = held(op, parent_at)?;
        let named = parent.page.key();
        let bytes: &[u8] = &parent.page;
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
                Some(after)
            }
            None => None,
        }
    };
    let Some(r_lpid) = after else {
        return Ok(Progress::Done(None));
    };
    if matches!(
        pack::latch_after(op, events, r_lpid, depth, cold_depth, pack::BESIDE)?,
        Progress::Retry
    ) {
        return Ok(Progress::Retry);
    }
    Ok(Progress::Done(Some(op.path.len().saturating_sub(1))))
}

/// The rule's marks for the cells at `at`: `mutate` the page, then remove
/// each marked slot, highest first (card A-4b-B, Work 2, S5: "highest slot
/// first, each page through `mutate`, a page with no mark not touched").
fn remove_marks<H: File, P: Primitives>(
    op: &mut Op<'_, H, P>,
    events: Events<'_>,
    e: u32,
    at: usize,
    marks: &[usize],
) -> Result<(), StoreError> {
    if marks.is_empty() {
        return Ok(());
    }
    let Op { mutated, path, .. } = op;
    let page = path
        .get_mut(at)
        .ok_or_else(|| internal("the sweep names no page of the path to remove from"))?;
    let named = page.page.key();
    mutate(mutated, events, &mut page.page, e)?;
    for &i in marks.iter().rev() {
        page::leaf_remove(&mut page.page, i).map_err(|err| damaged(named, err))?;
    }
    Ok(())
}

/// A step frees no chain (S-STORE §10.4 "Chains first"; card A-5-B, ruling
/// 7): `marks`, which [`check_marks`] has passed, name no chain-bearing entry
/// of `cells`, the list `name`, or the step is `Invalid` before any mutation.
fn no_chain(marks: &[usize], cells: &[(&[u8], &[u8])], name: &str) -> Result<(), StoreError> {
    for &i in marks {
        let value = cells.get(i).map(|(_, value)| *value).unwrap_or_default();
        if crate::entry::decode_value(value).is_ok_and(|view| view.holds_chain()) {
            return Err(StoreError::Invalid(format!(
                "sweep_step: the rule marked {name}[{i}], which holds an overflow chain (S-STORE \
                 §10.4 step 3)"
            )));
        }
    }
    Ok(())
}

/// The rule's marks for one list (card A-4b-B, Work 1: "An index past its
/// list, or a list not ascending, is `Invalid` (XX000)"): `name` is `L` or
/// `R`.
fn check_marks(list: &[usize], len: usize, name: &str) -> Result<(), StoreError> {
    let mut prev: Option<usize> = None;
    for &i in list {
        if i >= len {
            return Err(StoreError::Invalid(format!(
                "sweep_step: the rule marked {name}[{i}], past the {len} cells it was given \
                 (S-STORE §10.4 step 2)"
            )));
        }
        if prev.is_some_and(|p| p >= i) {
            return Err(StoreError::Invalid(format!(
                "sweep_step: the rule's marks for {name} are not ascending at index {i} \
                 (S-STORE §10.4 step 3)"
            )));
        }
        prev = Some(i);
    }
    Ok(())
}

/// How many of a leaf's cells are at or before `position` (§10.4 step 2:
/// "`L`'s entries past the resume position"): those after `x`, from `f`, and
/// none from "tree end".
fn cells_before(leaf: &[u8], position: &Position) -> Result<usize, StoreError> {
    Ok(match position {
        Position::After(x) => match page::leaf_find(leaf, x)? {
            Ok(i) => i.saturating_add(1),
            Err(past) => past,
        },
        Position::From(Some(f)) => match page::leaf_find(leaf, f)? {
            Ok(at) => at,
            Err(at) => at,
        },
        Position::From(None) => slots(leaf)?,
    })
}

/// A leaf's cells as [`GcStep::marks`] takes them: each a borrowed key and
/// value.
type BorrowedCells<'a> = Vec<(&'a [u8], &'a [u8])>;

/// A leaf's cells from slot `from`.
fn cells_from(leaf: &[u8], from: usize) -> Result<BorrowedCells<'_>, StoreError> {
    (from..slots(leaf)?)
        .map(|i| page::leaf_cell(leaf, i))
        .collect()
}

/// A leaf's cell count.
fn slots(leaf: &[u8]) -> Result<usize, StoreError> {
    Ok(page::header(leaf)?.nslots)
}

/// A leaf's last entry key (§10.4 step 5: "after `R`'s last entry key";
/// "Let `x` be `L`'s last entry key").
fn last_key(leaf: &[u8]) -> Result<Vec<u8>, StoreError> {
    let last = slots(leaf)?
        .checked_sub(1)
        .ok_or_else(|| internal("a leaf with no last entry key (S-STORE §10.4 step 5)"))?;
    Ok(page::leaf_cell(leaf, last)?.0.to_vec())
}

/// The separator of the parent at `parent_at` whose cell names the page at
/// `page_at`: the separator between that page and the child after it, which
/// routes to the one or to the other, whichever took its place (§6.1).
fn separator_after<H: File, P: Primitives>(
    op: &Op<'_, H, P>,
    parent_at: usize,
    page_at: usize,
) -> Result<Vec<u8>, StoreError> {
    let page_lpid = held(op, page_at)?.lpid;
    let parent = held(op, parent_at)?;
    let named = parent.page.key();
    let i = page::inner_child_index(&parent.page, PageId(page_lpid))
        .map_err(|err| damaged(named, err))?
        .ok_or_else(|| {
            internal(
                "a page with a right sibling is not the child of a cell of its parent (S-STORE \
                 §6.1)",
            )
        })?;
    Ok(page::inner_cell(&parent.page, i)
        .map_err(|err| damaged(named, err))?
        .1
        .to_vec())
}

/// Whether the root on the path is "an inner page with one child" (§6.3
/// "Root collapse"; §10.4 step 5, item 1): an Inner page with no cell, whose
/// right-most child is its only child.
fn one_child_root<H: File, P: Primitives>(op: &Op<'_, H, P>) -> Result<bool, StoreError> {
    let root = held(op, 0)?;
    let named = root.page.key();
    let h = page::header(&root.page).map_err(|err| damaged(named, err))?;
    Ok(h.kind == PageKind::Inner && h.nslots == 0)
}

/// Whether the page at `child_at` is the parent at `parent_at`'s right-most
/// child (§11: "the rightmost child of each inner page" is exempt).
fn rightmost_child<H: File, P: Primitives>(
    op: &Op<'_, H, P>,
    parent_at: usize,
    child_at: usize,
) -> Result<bool, StoreError> {
    let child = held(op, child_at)?.lpid;
    let parent = held(op, parent_at)?;
    let named = parent.page.key();
    Ok(page::inner_child_index(&parent.page, PageId(child))
        .map_err(|err| damaged(named, err))?
        .is_none())
}

/// Whether the page at `at` is under `U/4` (§10.4 step 5: "`used(X) < U/4`").
fn under_quarter<H: File, P: Primitives>(op: &Op<'_, H, P>, at: usize) -> Result<bool, StoreError> {
    let page = held(op, at)?;
    Ok(pack::used(&page.page)? < pack::quarter(page.page.len()))
}

/// The page at `at` of the path.
fn held<'a, 'o, H: File, P: Primitives>(
    op: &'a Op<'o, H, P>,
    at: usize,
) -> Result<&'a Held<'o, H, P>, StoreError> {
    op.path
        .get(at)
        .ok_or_else(|| internal("the sweep's path names no page at that index"))
}

/// An owned copy of the page at `at` of the path.
fn held_bytes<H: File, P: Primitives>(op: &Op<'_, H, P>, at: usize) -> Result<Vec<u8>, StoreError> {
    Ok(held(op, at)?.page.to_vec())
}

/// The path's length, which under `descend` with nothing released is the
/// tree's height: the leaf's depth (§10.4 step 5: "count levels from the
/// leaves").
fn path_height<H: File, P: Primitives>(op: &Op<'_, H, P>) -> Result<usize, StoreError> {
    if op.path.is_empty() {
        return Err(internal("the descent left no page on the path"));
    }
    Ok(op.path.len())
}
