//! The timeline of a store's commits (card B-1c-A): timestamps in WAL order, the contiguous
//! visible prefix `visible_ts`, the frontier `M` of the store's checkpoints, and the registered
//! snapshots. All of it is in memory, and none of it does I/O. Card B-1c-B puts the commit path
//! on it.
//!
//! # Invariants this module owns
//!
//! - **C-VISIBLE-PREFIX** (docs/C-T0-txn-protocol.md §3.1 step 3): `visible_ts` is the largest
//!   `t` such that every commit at or below `t` is applied (a small commit) or flipped (a large
//!   one), and durable for `on`. The prefix advances only over commits that are done, one at a
//!   time ([`Prefix::land`]): a commit that is done behind one that is not waits in
//!   [`Prefix::done`], and nothing ever skips it.
//! - **I-M** (§3.5; docs/S-STORE.md §13 step 0 takes `T := M`): `M = min(visible_ts, min{c − 1
//!   : c large, committed, not finalized})`. [`Prefix::publish`] is the only place `M` is
//!   computed, and it writes `visible_ts` first and `M` after it (card B-1c-A, C-2). So `M`
//!   never passes a commit that is not applied, and neither ever falls.
//! - **I-SNAP-ORDER** (§3.6): a snapshot's `S = visible_ts` is read and registered in one step
//!   ([`Registry::register`]); a caller-chosen `t` is checked against the published `W` in that
//!   step, or refused with 72000 ([`TxnError::NoSnapshot`]).
//! - **I-W-FLOOR, the bounds** (§3.7 step 3; card B-1c-A, C-9): `W` starts at the store's
//!   `gc_w`, never above the recovered frontier, and never falls; `W ≤ M ≤ visible_ts`. The rule
//!   that computes `W` from what is registered is card B-3's: [`Registry::publish_watermark`]
//!   is a test's stand-in for it.
//!
//! # Order of the mutexes (§2.6 "Short internal mutexes")
//!
//! The SSI mutex (a later card), then the sequencer, then the WAL's two sections. The prefix and
//! the registry are each held alone. Nothing of this module is held while a record waits for
//! room in the WAL's buffer, nor while a latch, the gate, a stripe or a table is taken.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nucleus_store::sync::{AtomicU64, Primitives};
use nucleus_store::wal::store::Frontier;

use crate::TxnError;
use crate::wait::{Slot, wake};

/// What other threads may read of the timeline without a mutex (card B-1c-A, C-2): the store
/// asks for `M` under the epoch gate, and a snapshot reads `visible_ts` under the registry's
/// mutex, each by one load. Both are written only by [`Prefix::publish`], under the prefix
/// mutex, `visible_ts` first.
pub struct Marks<P: Primitives> {
    /// `visible_ts`: the end of the contiguous visible prefix (C-VISIBLE-PREFIX).
    visible: AtomicU64<P>,
    /// `M`, the materialized frontier (I-M).
    materialized: AtomicU64<P>,
}

impl<P: Primitives> Marks<P> {
    /// Both at 0: made before the store is opened (C-4), since `open` wants the frontier's
    /// closure before there is a pool.
    pub fn new() -> Arc<Marks<P>> {
        Arc::new(Marks {
            visible: AtomicU64::new(0),
            materialized: AtomicU64::new(0),
        })
    }

    /// What `open` takes (C-T0 §3.7 step 2): it sets both to the recovered apply frontier and
    /// answers with `M`'s reader, which the store's checkpoints ask for `T` (S-STORE §13 step 0).
    pub fn frontier(self: &Arc<Self>) -> impl FnOnce(u64) -> Frontier + use<P> {
        let marks = Arc::clone(self);
        move |recovered| {
            marks.visible.store(recovered);
            marks.materialized.store(recovered);
            Arc::new(move || Ok(marks.materialized.load()))
        }
    }
}

/// An invariant of this module's bookkeeping is broken. It is an engine invariant violation
/// (S-STORE §9.2, XX000): the store stops.
struct Broken;

/// The state behind the prefix mutex (C-1: a serial section of its own, never nested with the
/// sequencer). A ts that was given and is not done stops the prefix by itself, so no set of
/// pending commits is shared with the sequencer.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "card B-1c-A, step 4: the timeline holds it")
)]
struct Prefix {
    /// Done, above `visible_ts`, waiting for an earlier one.
    done: BTreeSet<u64>,
    /// Flipped and not finalized.
    large: BTreeSet<u64>,
    /// Who sleeps until `visible_ts` reaches the ts.
    waiting: BTreeSet<(u64, Slot)>,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "card B-1c-A, step 4: the timeline calls them")
)]
impl Prefix {
    /// A commit is done (`flipped`: a large one, whose flip is its apply, C-T0 §3.2 step 2):
    /// `done` gets `ts`, `large` too for a flipped one, in this one hold; `visible_ts` advances
    /// over the contiguous prefix; and whoever waited for a ts that is now visible is taken off
    /// `waiting` and named in `to_wake`, for the caller to signal once it has let go.
    fn land<P: Primitives>(
        &mut self,
        marks: &Marks<P>,
        ts: u64,
        flipped: bool,
        to_wake: &mut [u64],
    ) -> Result<(), Broken> {
        let mut v = marks.visible.load();
        if ts <= v || self.done.contains(&ts) {
            return Err(Broken);
        }
        self.done.insert(ts);
        if flipped {
            self.large.insert(ts);
        }
        // The prefix never skips a hole (C-VISIBLE-PREFIX).
        while let Some(next) = v.checked_add(1)
            && self.done.remove(&next)
        {
            v = next;
        }
        self.publish(marks, v);
        while self.waiting.first().is_some_and(|&(t, _)| t <= v) {
            let (_, slot) = self.waiting.pop_first().ok_or(Broken)?;
            wake(to_wake, slot);
        }
        Ok(())
    }

    /// A large commit is finalized (C-T0 §3.2 step 5): its entries are ordinary now, so `M` may
    /// advance. Nobody waits for `M`.
    fn finalize<P: Primitives>(&mut self, marks: &Marks<P>, ts: u64) -> Result<(), Broken> {
        if !self.large.remove(&ts) {
            return Err(Broken);
        }
        self.publish(marks, marks.visible.load());
        Ok(())
    }

    /// The only place `M` is computed (I-M), and the only place either mark is written: under
    /// the prefix mutex, `visible_ts` first, then `M` (C-2).
    fn publish<P: Primitives>(&self, marks: &Marks<P>, v: u64) {
        marks.visible.store(v);
        let m = self.large.first().map_or(v, |&c| v.min(c - 1));
        marks.materialized.store(m);
    }
}

/// The state behind the registry's mutex: every registered ts and the published `W` (C-T0
/// §3.6, §9.1). The mutex nests with no other (C-3).
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "card B-1c-A, step 4: the timeline holds it")
)]
struct Registry {
    /// The registered ts, and how many snapshots stand at each.
    held: BTreeMap<u64, u64>,
    /// The published `W`: the restart floor, raised only by the rule that computes it.
    watermark: u64,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "card B-1c-A, step 4: the timeline calls them")
)]
impl Registry {
    /// Whether a caller-chosen `t` may be registered (C-T0 §3.6): `W ≤ t ≤ visible_ts`.
    fn accepts(&self, visible: u64, t: u64) -> bool {
        self.watermark <= t && t <= visible
    }

    /// Register a snapshot at `ts`, which must lie between `W` and `visible_ts` (I-SNAP-ORDER):
    /// the caller has read `visible_ts` in this same hold of the registry's mutex.
    fn register<P: Primitives>(&mut self, marks: &Marks<P>, ts: u64) -> Result<(), TxnError> {
        let high = marks.visible.load();
        if !self.accepts(high, ts) {
            return Err(TxnError::NoSnapshot {
                ts,
                low: self.watermark,
                high,
            });
        }
        *self.held.entry(ts).or_default() += 1;
        Ok(())
    }

    /// A snapshot of `ts` is let go.
    fn release(&mut self, ts: u64) {
        if let Some(at) = self.held.get_mut(&ts)
            && *at > 1
        {
            *at -= 1;
        } else {
            self.held.remove(&ts);
        }
    }

    /// For tests only (C-9): the rule that computes `W` is card B-3's. This is C-T0 §9.1 without
    /// the AS OF window's term: `min` over every registered ts, `M` and `visible_ts`, then
    /// `W := max(W, computed)`, under the registry's mutex.
    #[cfg(test)]
    fn publish_watermark<P: Primitives>(&mut self, marks: &Marks<P>) {
        let least = self.held.keys().next().map_or(u64::MAX, |t| *t);
        let computed = least
            .min(marks.materialized.load())
            .min(marks.visible.load());
        self.watermark = self.watermark.max(computed);
    }
}

#[cfg(test)]
mod tests;
