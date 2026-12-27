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
//!   time (`Prefix::land`): a commit that is done behind one that is not waits in
//!   `Prefix::done`, and nothing ever skips it.
//! - **I-M** (§3.5), which is **I-CKPT-AT-T's `M`** (§3.5 "The store's apply frontier is `M`";
//!   docs/S-STORE.md §13 step 0 takes `T := M`, and a checkpoint image depends on no
//!   provisional entry): `M = min(visible_ts, min{c − 1 : c large, committed, not finalized})`.
//!   `Prefix::publish` is the only place `M` is computed, and it writes `visible_ts` first
//!   and `M` after it (card B-1c-A, C-2). So `M` never passes a commit that is not applied,
//!   `M ≤ visible_ts` to whoever reads the two, and neither ever falls.
//! - **I-VIS** (§2.2: `Committed(c)` before `visible_ts ≥ c`) and **I-WAL-TS-ORDER** (S-STORE
//!   §12.4): the ts is drawn and the owner set in the sequencer's critical section, around the
//!   append ([`Section`]; card B-1c-A, C-6, C-7). Only a [`Ticket`] makes a commit visible, and
//!   only [`Section::committed`] gives a ticket, after the owner's state is set. A section that
//!   ends before its draw leaves no ts given (C-7); one that has drawn a ts and is dropped
//!   without `committed` stops the store, as a [`Ticket`] dropped unused does (C-6), since the
//!   commit it drew would stall every later one in silence (card B-1c-D).
//! - **I-ACK's wait** (§3.4: COMMIT returns only once `visible_ts ≥ c`; S-STORE §9.2 item 3's
//!   "commit-ack and visibility waiters"): [`Timeline::wait_visible`] returns only then, or
//!   with the poison's error. It sleeps in a parking place of `wait`; its predicate is woken
//!   or poisoned, so the mark is looked at under the place's mutex before it sleeps, and the
//!   store's one broadcast reaches the place (mutants ACK-BEFORE-VISIBLE, WAIT-NO-LOOK,
//!   CLEARED-AFTER-LOOK, WAKES-FIRST-ONLY, POISON-LOST-WAKEUP). A cancel and the timeouts do
//!   not end it (card B-1c-A, C-5).
//! - **I-SNAP-ORDER** (§3.6): a snapshot's `S = visible_ts` is read and registered in one hold
//!   of the registry's mutex ([`Timeline::snapshot`]); a caller-chosen `t` is checked against
//!   the published `W` in that hold, or refused with 72000 ([`TxnError::NoSnapshot`]).
//! - **I-W-FLOOR, the bounds** (§3.7 step 3; card B-1c-A, C-9): `W` starts at the store's
//!   `gc_w`, never above the recovered frontier, and never falls; `W ≤ M ≤ visible_ts`. The rule
//!   that computes `W` from what is registered is card B-3's: `Timeline::publish_w` is a
//!   test's stand-in for it.
//!
//! # Order of the mutexes (§2.6 "Short internal mutexes")
//!
//! The SSI mutex (a later card), then the sequencer (`Timeline::last`), then the WAL's two
//! sections: a [`Section`] holds the sequencer from [`Timeline::section`] to
//! [`Section::committed`], and `outer`, what the caller took before it, is let go after it. The
//! prefix and the registry are each held alone, and a parking place too. Nothing of this module
//! is held while a record waits for room in the WAL's buffer, nor while a latch, the gate, a
//! stripe or a table is taken. `Waits::stop` and every signal are made with none held.
//!
//! # A failure
//!
//! A broken invariant of this module's bookkeeping is an engine invariant violation (S-STORE
//! §9.2, XX000): the mutex is let go first, then the store stops. A panic while a mutex of this
//! module is held makes the mark before the mutex is released and broadcasts after (the
//! `Held` guard of `wait`, and [`Section`]'s fields in their order); a panic between the
//! prefix's release and the signals of those it woke does the same. So does a [`Section`] that
//! drew a ts and is lost, dropped without `committed` by an early return, a `?` or a panic:
//! its record may be in the WAL, and no later commit may go past it (card B-1c-D).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nucleus_env::Env;
use nucleus_store::store::StoreError;
use nucleus_store::sync::{AtomicU64, Mutex, MutexGuard, Primitives};
use nucleus_store::wal::store::Frontier;

use crate::TxnError;
#[cfg(test)]
use crate::wait::Hook;
use crate::wait::{BroadcastOnPanic, MarkOnPanic, OnPanic, Owner, Session, Slot, Waits, wake};

/// What other threads may read of the timeline without a mutex (card B-1c-A, C-2): the store
/// asks for `M` under the epoch gate, and a snapshot reads `visible_ts` under the registry's
/// mutex, each by one load. Both are written only by `Prefix::publish`, under the prefix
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
    ///
    /// It is called once, for the one open of the store whose marks these are: the closure it
    /// answers with is used once, but `frontier` can be called again, and two timelines can
    /// share one `Marks`; either would set both marks back to what it is given, under nobody's
    /// mutex, while the store runs.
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
struct Prefix {
    /// Done, above `visible_ts`, waiting for an earlier one.
    done: BTreeSet<u64>,
    /// Flipped and not finalized.
    large: BTreeSet<u64>,
    /// Who sleeps until `visible_ts` reaches the ts.
    waiting: BTreeSet<(u64, Slot)>,
}

impl Prefix {
    /// A commit is done (`flipped`: a large one, whose flip is its apply, C-T0 §3.2 step 2):
    /// `done` gets `ts`, `large` too for a flipped one, in this one call; `visible_ts` advances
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
struct Registry {
    /// The registered ts, and how many snapshots stand at each.
    held: BTreeMap<u64, u64>,
    /// The published `W`: the restart floor, raised only by the rule that computes it.
    watermark: u64,
}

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

/// The timeline of a store's commits.
pub struct Timeline<E: Env, P: Primitives> {
    waits: Arc<Waits<E, P>>,
    marks: Arc<Marks<P>>,
    /// The sequencer: the last ts given (C-T0 §3.1 step 1). Held from [`Timeline::section`] to
    /// [`Section::committed`], and by nothing else.
    last: Mutex<P, u64>,
    prefix: Mutex<P, Prefix>,
    registry: Mutex<P, Registry>,
    /// Whether a lost section made the store's mark, so that the broadcast after `outer` is
    /// its own and not a second one beside the maker's (card B-1c-D). It is set at most once:
    /// only the first mark of a store can be a lost section's. A plain atomic, and not the sync
    /// layer's: it is read on the thread that wrote it, and adds no scheduling point.
    lost_marked: std::sync::atomic::AtomicBool,
}

impl<E: Env, P: Primitives> Timeline<E, P> {
    /// After `open`, before any other thread has the store (C-4). `gc_w` is the open's
    /// [`Report::gc_w`](nucleus_store::recover::open::Report::gc_w): the timeline starts with
    /// `last` at the marks' `visible_ts` and `W` at `gc_w`.
    ///
    /// # Errors
    /// [`TxnError::Stopped`] (XX000): `gc_w` is above the recovered frontier, which the store's
    /// own reports contradict (I-W-FLOOR), so the store stops.
    pub fn new(
        waits: Arc<Waits<E, P>>,
        marks: Arc<Marks<P>>,
        gc_w: u64,
    ) -> Result<Arc<Self>, TxnError> {
        let visible = marks.visible.load();
        if gc_w > visible {
            return Err(waits.stop());
        }
        Ok(Arc::new(Timeline {
            waits,
            marks,
            last: Mutex::new(visible),
            prefix: Mutex::new(Prefix {
                done: BTreeSet::new(),
                large: BTreeSet::new(),
                waiting: BTreeSet::new(),
            }),
            registry: Mutex::new(Registry {
                held: BTreeMap::new(),
                watermark: gc_w,
            }),
            lost_marked: std::sync::atomic::AtomicBool::new(false),
        }))
    }

    /// The critical section of C-T0 §3.1 step 1: the sequencer, held until
    /// [`Section::committed`] lets it go. `outer` is what the caller took before it (the SSI
    /// mutex's guard, a later card), or `()`; it is held through the section and comes back from
    /// `committed`, so that every guard held between the mark and the broadcast is let go in
    /// their order if the section ends by a failure or a panic (S-STORE §9.2 item 4). A section
    /// that drew a ts and is dropped without `committed` stops the store in that order: the
    /// mark, the sequencer, `outer`, the broadcast (card B-1c-D). One that drew nothing is
    /// dropped as it came.
    ///
    /// # Errors
    /// The poison's error: of a stopped store, or of a sequencer that a panic under it let go.
    /// `outer` is let go with the call.
    pub fn section<G>(self: &Arc<Self>, outer: G) -> Result<Section<'_, E, P, G>, TxnError> {
        self.waits.check()?;
        let mark = MarkOnPanic(OnPanic::new(&self.waits));
        let broadcast = BroadcastOnPanic(OnPanic::new(&self.waits));
        let last = match self.last.lock() {
            Ok(last) => last,
            Err(_) => {
                // A panic under the sequencer let it go and made the mark. `outer` goes first.
                drop(outer);
                return Err(self.waits.stop());
            }
        };
        Ok(Section {
            mark,
            lost_mark: MarkOnLost(OnLost(None)),
            last,
            outer,
            lost_broadcast: BroadcastOnLost(OnLost(None)),
            broadcast,
            timeline: self,
            drawn: None,
        })
    }

    /// `visible_ts`.
    pub fn visible_ts(&self) -> u64 {
        self.marks.visible.load()
    }

    /// `M`: every commit at or below it has its versions as ordinary entries (I-M).
    pub fn materialized(&self) -> u64 {
        self.marks.materialized.load()
    }

    /// A snapshot of the newest state (C-T0 §3.6 "Taking a snapshot"): `S = visible_ts`, read
    /// and registered in one hold of the registry's mutex (I-SNAP-ORDER). Dropping it takes it
    /// out of the registry.
    ///
    /// # Errors
    /// The poison's error.
    pub fn snapshot(self: &Arc<Self>) -> Result<Snapshot<E, P>, TxnError> {
        self.waits.check()?;
        let mut registry = self.waits.hold(&self.registry)?;
        let s = self.marks.visible.load();
        let done = registry.register(&self.marks, s);
        drop(registry);
        // `W ≤ visible_ts` always, so this is never refused: if it were, the store stops.
        done.map_err(|_| self.waits.stop())?;
        Ok(Snapshot {
            timeline: Arc::clone(self),
            ts: s,
        })
    }

    /// A snapshot at a caller-chosen ts (C-T0 §3.6: AS OF, a bulk-load pin, a segment build):
    /// `W ≤ ts ≤ visible_ts`, checked and registered in one hold of the registry's mutex.
    ///
    /// # Errors
    /// The poison's error; [`TxnError::NoSnapshot`] (72000) for a ts outside that range.
    pub fn snapshot_at(self: &Arc<Self>, ts: u64) -> Result<Snapshot<E, P>, TxnError> {
        self.waits.check()?;
        let mut registry = self.waits.hold(&self.registry)?;
        let done = registry.register(&self.marks, ts);
        drop(registry);
        done?;
        Ok(Snapshot {
            timeline: Arc::clone(self),
            ts,
        })
    }

    /// Sleep until `visible_ts ≥ ts`: the wait of a commit for its own visibility (C-T0 §3.4
    /// I-ACK; S-STORE §9.2 item 3's "commit-ack and visibility waiters"). The wait sleeps in
    /// the session's own parking place of `wait`, and its predicate is woken or poisoned
    /// (card B-1c-A, C-5 and rule 3): the poison mark is looked at under the place's mutex, and
    /// the store's one broadcast reaches the place, so no waiter sleeps through the poison. A
    /// cancel and the timeouts do not end it: after §3.1 step 1 a commit never aborts. The
    /// caller holds no latch, pin, room or mutex.
    ///
    /// Each turn: the woken flag is cleared under the place's mutex and let go; the mark is
    /// looked at; under the prefix's mutex, `visible_ts ≥ ts` answers, or the session is
    /// entered in `waiting`, where whoever advances the prefix past `ts` finds it and names it
    /// in `to_wake`; then the session sleeps until woken or poisoned, with no look at a cancel
    /// or a deadline. The flag is cleared before the look, so a signal that comes after the
    /// look is for this wait; and the look is made under the same mutex as the advance, so a
    /// signal for an earlier wait is never mistaken for this one.
    ///
    /// # Errors
    /// The poison's error.
    pub fn wait_visible(&self, session: &mut Session<E, P>, ts: u64) -> Result<(), TxnError> {
        let waits = &*self.waits;
        let slot = session.slot();
        loop {
            waits.set_woken(slot, false)?;
            waits.check()?;
            let reached = {
                let mut prefix = waits.hold(&self.prefix)?;
                if self.marks.visible.load() >= ts {
                    true
                } else {
                    // Already there, if a wake without a look brought the session here again.
                    prefix.waiting.insert((ts, slot));
                    false
                }
            };
            if reached {
                return Ok(());
            }
            session.park_until_woken()?;
        }
    }

    /// A commit is done, or flipped: the prefix's step under its mutex, then the signals with
    /// nothing held. The guards are declared `_broadcast` first and then `_mark`, so that they
    /// live until the signals are sent: a panic between the two makes the mark, then the
    /// broadcast, as a panic under the prefix does through `Held` itself. No code between them
    /// panics today; a test's hook stands there (card B-1c-D).
    fn land(&self, ts: u64, flipped: bool, session: &mut Session<E, P>) -> Result<(), TxnError> {
        let waits = &*self.waits;
        let _broadcast = BroadcastOnPanic(OnPanic::new(waits));
        let _mark = MarkOnPanic(OnPanic::new(waits));
        let landed = {
            let mut prefix = waits.hold(&self.prefix)?;
            prefix.land(&self.marks, ts, flipped, session.to_wake())
        };
        landed.map_err(|_| waits.stop())?;
        // For tests only: between the prefix's release and the signals. A hook adds no
        // scheduling point to the tests that set none.
        #[cfg(test)]
        {
            waits.fire(Hook::BeforeSignal);
        }
        session.signal()
    }

    /// For tests (C-9): publish `W` as card B-3 will, under the registry's mutex.
    ///
    /// # Errors
    /// The poison's error.
    #[cfg(test)]
    pub(crate) fn publish_w(&self) -> Result<(), TxnError> {
        let mut registry = self.waits.hold(&self.registry)?;
        registry.publish_watermark(&self.marks);
        Ok(())
    }

    /// For tests: the published `W`.
    ///
    /// # Errors
    /// The poison's error.
    #[cfg(test)]
    pub(crate) fn watermark(&self) -> Result<u64, TxnError> {
        Ok(self.waits.hold(&self.registry)?.watermark)
    }
}

/// The state of a [`Section`] that is lost: it drew a ts and was not
/// [`Section::committed`] (card B-1c-D). `None` until the draw and after `committed`; `Some`
/// in between, for whoever drops the section then: an early return, a `?`, a panic.
struct OnLost<'a, E: Env, P: Primitives>(Option<&'a Timeline<E, P>>);

impl<'a, E: Env, P: Primitives> OnLost<'a, E, P> {
    /// A ts is drawn: from now on the section is lost if it is dropped.
    fn drawn(&mut self, timeline: &'a Timeline<E, P>) {
        self.0 = Some(timeline);
    }

    /// `committed`: the section is not lost.
    fn given(&mut self) {
        self.0 = None;
    }
}

/// Makes the mark of a lost section. It is declared before the sequencer's guard, so that the
/// mark is made before the sequencer is let go, as the mark of a panic is. It only marks: the
/// broadcast is [`BroadcastOnLost`]'s, after `outer`.
struct MarkOnLost<'a, E: Env, P: Primitives>(OnLost<'a, E, P>);

/// Broadcasts for a lost section. It is declared after `outer`, so that the broadcast comes
/// once the sequencer and `outer` are let go. It is the section's own only if its mark was the
/// store's: a mark made already, by a failed append or by another, keeps its class, and its
/// maker's broadcast is the one.
struct BroadcastOnLost<'a, E: Env, P: Primitives>(OnLost<'a, E, P>);

impl<E: Env, P: Primitives> Drop for MarkOnLost<'_, E, P> {
    fn drop(&mut self) {
        if let Some(timeline) = self.0.0
            && timeline.waits.mark()
        {
            timeline
                .lost_marked
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

impl<E: Env, P: Primitives> Drop for BroadcastOnLost<'_, E, P> {
    fn drop(&mut self) {
        if let Some(timeline) = self.0.0
            && timeline
                .lost_marked
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            timeline.waits.broadcast();
        }
    }
}

/// The sequencer, held: the critical section of C-T0 §3.1 step 1 (card B-1c-A, C-1, C-7). The
/// fields drop in this order: the mark of a panic, the mark of a lost section, the sequencer,
/// `outer`, the broadcast of a lost section, the broadcast of a panic. So a failure or a panic
/// between [`Timeline::section`] and [`Section::committed`], and a section that is lost after
/// its draw (card B-1c-D), mark first, let the sequencer go, then `outer`, and broadcast only
/// after both (S-STORE §9.2 item 4). The store's own
/// [`append_commit`](nucleus_store::wal::store::StoreWal::append_commit) makes the mark of a
/// failed append and hands the section back, to be dropped between that mark and its
/// broadcast.
pub struct Section<'a, E: Env, P: Primitives, G> {
    mark: MarkOnPanic<'a, E, P>,
    lost_mark: MarkOnLost<'a, E, P>,
    last: MutexGuard<'a, P, u64>,
    outer: G,
    lost_broadcast: BroadcastOnLost<'a, E, P>,
    broadcast: BroadcastOnPanic<'a, E, P>,
    timeline: &'a Arc<Timeline<E, P>>,
    drawn: Option<u64>,
}

impl<E: Env, P: Primitives, G> Section<'_, E, P, G> {
    /// For `append_commit`'s `next_ts`: the next ts, `last + 1`, which counts as given only
    /// once [`Self::committed`] is called (C-7). From here on the section is lost if it is
    /// dropped without `committed`: the store stops (C-6).
    ///
    /// # Errors
    /// [`StoreError::Internal`] (XX000) if the next ts is `u64::MAX`: no commit may have it.
    pub fn next_ts(&mut self) -> Result<u64, StoreError> {
        let next = (*self.last)
            .checked_add(1)
            .filter(|next| *next != u64::MAX)
            .ok_or_else(|| StoreError::Internal("the timestamps are used up".into()))?;
        self.drawn = Some(next);
        let timeline = &**self.timeline;
        self.lost_mark.0.drawn(timeline);
        self.lost_broadcast.0.drawn(timeline);
        Ok(next)
    }

    /// The record is appended: `last` is the drawn ts, the owner is `Committed(ts)`, and the
    /// sequencer is let go (C-T0 §3.1 step 1; I-VIS: nothing can make `ts` visible before the
    /// owner's state says it is committed). Answers the commit's [`Ticket`] and `outer`. The
    /// section is not lost: its guards stand down, and dropping it marks nothing.
    ///
    /// # Errors
    /// [`TxnError::Stopped`] (XX000), and the store stops, if no ts was drawn (C-6): everything
    /// the section holds is let go first.
    pub fn committed(self, owner: &Owner<P>) -> Result<(Ticket<E, P>, G), TxnError> {
        let Some(ts) = self.drawn else {
            let waits = Arc::clone(&self.timeline.waits);
            // The mark, the sequencer, `outer`, the broadcast: the fields' order.
            drop(self);
            return Err(waits.stop());
        };
        let Section {
            mark,
            mut lost_mark,
            mut last,
            outer,
            mut lost_broadcast,
            broadcast,
            timeline,
            drawn: _,
        } = self;
        // Given, not lost: the two guards stand down before anything is let go.
        lost_mark.0.given();
        lost_broadcast.0.given();
        *last = ts;
        owner.set_committed(ts);
        drop(last);
        drop(mark);
        drop(broadcast);
        Ok((
            Ticket {
                timeline: Some(Arc::clone(timeline)),
                ts,
            },
            outer,
        ))
    }
}

/// A commit that has its ts and is not visible yet (card B-1c-A, C-6). Only
/// [`Section::committed`] gives one. It is used up by [`Ticket::done`] or [`Ticket::flipped`];
/// dropped otherwise, it stops the store: a commit that was given its ts and is never made
/// visible would stall every later one (C-VISIBLE-PREFIX).
#[must_use]
pub struct Ticket<E: Env, P: Primitives> {
    /// `None` once the ticket is used up.
    timeline: Option<Arc<Timeline<E, P>>>,
    ts: u64,
}

impl<E: Env, P: Primitives> Ticket<E, P> {
    /// The commit's ts.
    pub fn ts(&self) -> u64 {
        self.ts
    }

    /// A small commit is applied and, for `on`, durable (C-T0 §3.1 step 3): it is done, and
    /// `visible_ts` advances over the prefix. Whoever waited for `visible_ts` to reach a ts that
    /// is now visible is woken through `session`'s bits, as a release wakes its waiters. The
    /// caller holds no latch, pin, room or mutex.
    ///
    /// # Errors
    /// [`TxnError::Stopped`] (XX000) if the commit is done already or lies below `visible_ts`:
    /// the store stops. The poison's error.
    pub fn done(self, session: &mut Session<E, P>) -> Result<(), TxnError> {
        self.land(false, session).map(|_| ())
    }

    /// The same for a large commit (C-T0 §3.2 step 2): its flip is its apply, so it is visible
    /// at once, but `M` stays below it until [`Unfinalized::finalized`].
    ///
    /// # Errors
    /// As [`Ticket::done`].
    pub fn flipped(self, session: &mut Session<E, P>) -> Result<Unfinalized<E, P>, TxnError> {
        let ts = self.ts;
        self.land(true, session).map(|timeline| Unfinalized {
            timeline: Some(timeline),
            ts,
        })
    }

    /// The prefix's step for this commit, with the ticket used up before it: a failure has
    /// stopped the store already, and the drop of the ticket must not do it a second time.
    fn land(
        mut self,
        flipped: bool,
        session: &mut Session<E, P>,
    ) -> Result<Arc<Timeline<E, P>>, TxnError> {
        let ts = self.ts;
        match self.timeline.take() {
            Some(timeline) => timeline.land(ts, flipped, session).map(|()| timeline),
            // Not reached: a ticket is taken by value, and only here is it used up.
            None => Err(TxnError::Limits("a ticket that was used up")),
        }
    }
}

/// A large commit that is flipped and not finalized (card B-1c-A, C-8; C-T0 §3.2 step 5). Only
/// [`Ticket::flipped`] gives one. It is used up by [`Unfinalized::finalized`]; dropped otherwise,
/// it stops the store, as a dropped [`Ticket`] does: `M` would stay below it for good.
#[must_use]
pub struct Unfinalized<E: Env, P: Primitives> {
    /// `None` once it is used up.
    timeline: Option<Arc<Timeline<E, P>>>,
    ts: u64,
}

impl<E: Env, P: Primitives> Unfinalized<E, P> {
    /// The large commit is finalized: its provisional entries are ordinary ones, so `M` may
    /// advance (I-M). Nobody waits for `M`, so no session is needed. The caller holds no latch,
    /// pin, room or mutex.
    ///
    /// # Errors
    /// [`TxnError::Stopped`] (XX000) if `ts` is not a flipped commit that awaits its finalize:
    /// the store stops. The poison's error.
    pub fn finalized(mut self) -> Result<(), TxnError> {
        let ts = self.ts;
        match self.timeline.take() {
            Some(timeline) => timeline.finalized(ts),
            // Not reached: as a ticket's.
            None => Err(TxnError::Limits("an unfinalized commit that was used up")),
        }
    }
}

impl<E: Env, P: Primitives> Timeline<E, P> {
    /// The finalize's step under the prefix's mutex.
    fn finalized(&self, ts: u64) -> Result<(), TxnError> {
        let done = {
            let mut prefix = self.waits.hold(&self.prefix)?;
            prefix.finalize(&self.marks, ts)
        };
        done.map_err(|_| self.waits.stop())
    }
}

impl<E: Env, P: Primitives> Drop for Ticket<E, P> {
    /// Unused: the commit would never be made visible, and every later one would wait for it
    /// (C-VISIBLE-PREFIX). The store stops, and its broadcast wakes whoever waits.
    fn drop(&mut self) {
        if let Some(timeline) = self.timeline.take() {
            let _ = timeline.waits.stop();
        }
    }
}

impl<E: Env, P: Primitives> Drop for Unfinalized<E, P> {
    /// Unused: `M` would stay below the commit for good. The store stops.
    fn drop(&mut self) {
        if let Some(timeline) = self.timeline.take() {
            let _ = timeline.waits.stop();
        }
    }
}

/// A registered ts (C-T0 §3.6). Dropping it takes it out of the registry.
pub struct Snapshot<E: Env, P: Primitives> {
    timeline: Arc<Timeline<E, P>>,
    ts: u64,
}

impl<E: Env, P: Primitives> Snapshot<E, P> {
    /// The ts it registers.
    pub fn ts(&self) -> u64 {
        self.ts
    }
}

impl<E: Env, P: Primitives> Drop for Snapshot<E, P> {
    fn drop(&mut self) {
        // An error is the poison's, and then nobody reads the registry any more.
        if let Ok(mut registry) = self.timeline.waits.hold(&self.timeline.registry) {
            registry.release(self.ts);
        }
    }
}

#[cfg(test)]
mod tests;
