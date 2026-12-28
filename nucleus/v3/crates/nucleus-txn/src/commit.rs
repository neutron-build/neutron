//! The commit path of a small transaction on the store (card B-1c-B): C-T0 §3.1's order, from
//! the record's room in the WAL's buffer to the release of the locks, and what `commit` answers.
//! [`Txns`] opens a store with all that belongs to its transactions; a [`Txn`] holds one
//! transaction's write set and locks, and commits or aborts.
//!
//! # The one rule
//!
//! What [`Txn::commit`] answers, and so what a client may be told:
//!
//! | Answer | Only if |
//! |---|---|
//! | **committed** | [`StoreWal::commit`] has returned `Ok` for this record **and** [`Timeline::wait_visible`] has returned `Ok`. `On`: the record is synced. `Off`: it is written. A transaction with no data: its end alone |
//! | **aborted** | the append ([`StoreWal::append_commit`]) was **never called** |
//! | **unknown** | everything else: every error and every panic from the call of the append on. The store has stopped, each time |
//!
//! After a power cut: committed with `On` is there, whole. Aborted is not there. Unknown and
//! `Off` are there whole, or not at all. What is there is a prefix of the ts. After the death of
//! the process alone, `Off` is there too. **One line decides** between aborted and unknown: the
//! transaction's phase (`Phase`), read once in [`Txn::commit`]. No other line may.
//!
//! # Invariants this module owns
//!
//! - **C-COMMIT-ORDER** (docs/C-T0-txn-protocol.md §3.1; S-STORE §9.1, §12.4): room, the
//!   section and the append, the apply, for `on` the sync, `done`, then the release and the ack.
//!   A commit inserts one entry per op, ascending as the write set gives them, after its owner
//!   is `Committed(ts)` and before `done`; a small commit is done only once applied and, for
//!   `on`, durable; its locks are let go only once `visible_ts ≥ c`.
//! - **I-ACK** (C-T0 §3.4): [`Txn::commit`] returns only once `visible_ts ≥ c`, and for `on`
//!   once [`StoreWal::commit`] has returned for its record (S-STORE I-ACK-PREFIX, §12.4); for
//!   `off`, once its record is written. So every snapshot taken after the ack sees the commit.
//! - **I-DURABLE** (the rule of the acks, S-STORE §12.4): `Ok` of [`StoreWal::commit`] is the
//!   only proof of durability. `visible_ts ≥ c` is none for `Off`, and neither is another
//!   commit's ack. A commit that returns `Ok` with `On` is in the store after a power cut.
//! - **I-COMMIT-ROOM** (C-T0 §3.1 step 1, §2.6; S-STORE §12.4 "A full buffer"): a commit asks
//!   for its room after everything that can wait or refuse, and from then until its append it
//!   waits for nothing but the sequencer and the WAL's two sections.
//! - **I-RELEASE-O1** (C-T0 §3.3): the end of the owner is one bump and one walk over its
//!   waiters, the purge one short hold per key; nothing visits a key before the end.
//! - **No abort, no skipping** (C-T0 §3.1): after the call of the append a commit never aborts.
//!   Every error and every panic from there stops the store, and the client is told unknown.
//!
//! # What is held at each step
//!
//! | Step | Held | An error | A panic | The client |
//! |---|---|---|---|---|
//! | before `admit`: a cancel, 54000, 53200 | nothing | the transaction ends | the same | aborted |
//! | `admit` | nothing | the store has stopped already | (it marks) | aborted: nothing was appended |
//! | room, before the append (`section` refuses) | the room, given back | the transaction ends | the same | aborted |
//! | the append | the room, then the append's; the sequencer's section and `outer` | the store has marked; the section goes between its mark and its broadcast | the same | unknown |
//! | apply, sync, up to `done` | nothing | the class of the error; the ticket is dropped | the ticket stops the store | unknown |
//! | `done`, `applied`, `wait_visible` | nothing | **the phase** stops the store | the poison's error | unknown |
//! | `end`, `purge`, `Off`'s write | nothing | the phase | the poison's error | unknown |
//!
//! **The hole.** After `done` the ticket is used up, and `visible_ts ≥ c` may still be far,
//! behind a lower commit. A thread that leaves there would drop the session, whose `Drop` ends
//! it: the locks would be free while the next writer reads the version before this commit, and
//! its write would be lost. So the phase marks from the append to the release, through a panic
//! as through an error.
//!
//! # The seven rules where this goes wrong
//!
//! 1. `phase = Sent` stands before the call of the append, not after its `?`.
//! 2. `applied` gets `materialized()`, never the commit's own ts: with its own ts a checkpoint
//!    beside a lower, unapplied commit finds its record forgotten.
//! 3. No cancel, no timeout and no `?` with an abort's meaning after the append.
//! 4. `end` before `purge`, and both after `wait_visible`.
//! 5. Everything that can refuse comes before `admit`.
//! 6. After a mutex was let go nothing seen under it counts: `materialized()` is read after
//!    `done`, not before.
//! 7. `Ok` of [`StoreWal::commit`] is the only proof of durability.
//!
//! # Order of the mutexes (C-T0 §2.6)
//!
//! Under the sequencer run `next_ts`, the append and one store of the owner's state, nothing
//! else: no allocation of this module, no map, no log. `done` holds the prefix; `applied` the
//! WAL's section, for the commits it forgets. The guards the append is given are the section's
//! and nothing else: a later card's SSI mutex goes before it, as `outer`. Nothing is held while
//! a record waits for room. The ops of the record are charged to `ws_mem` before their `Vec` is
//! made (C-13).
//!
//! # For the next cards
//!
//! B-1c-C runs the deferred checks of step 0 before `commit`; B-2c takes the SSI mutex between
//! the room and the section and hands it over as `outer`; B-1d uses the same frame with a
//! `CommitMarker`. Nothing here may take that place.

use std::sync::Arc;

use nucleus_env::Env;
use nucleus_mem::{Account, Refused, Reservation};
use nucleus_store::StoreError;
use nucleus_store::btree::{LiveTree, Rooted};
use nucleus_store::entry::{Tag, encode_value, entry_key};
use nucleus_store::recover::open::{OpenOptions, Store, open as open_store};
use nucleus_store::sync::{AtomicU64, Primitives};
use nucleus_store::wal::store::StoreWal;
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId, max_record_len};

use crate::TxnError;
use crate::row_locks::{RowLocks, TxnLocks};
use crate::timeline::{Marks, Timeline};
use crate::wait::{Session, Waits};
use crate::write_set::{Limits, WriteSet};

#[cfg(test)]
mod tests;

/// What an open of the transactions of a store refused.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// The store's own open.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The waits or the timeline, after the store is open.
    #[error(transparent)]
    Txn(#[from] TxnError),
}

/// What [`Txn::commit`] answered (the one rule). The class of the error is the inner error's for
/// both, never 08007 (C-T0 §3.4 "A COMMIT whose outcome is unknown").
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommitError {
    /// The transaction has ended and left nothing: the append was never called.
    #[error(transparent)]
    Aborted(TxnError),
    /// The store has stopped; only the next open can tell whether the transaction is there.
    #[error("{0}; the transaction may have committed")]
    Unknown(TxnError),
}

impl CommitError {
    /// The SQLSTATE that a client reads: the inner error's, for both.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            CommitError::Aborted(e) | CommitError::Unknown(e) => e.sqlstate(),
        }
    }
}

/// A place in the commit path, for the tests' hook: where a commit stands when the store's
/// next call is made, and where a test stops it, fails a call or panics. `Stamped` carries the
/// ts the record was given, so that a log says who has which.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum At {
    /// The cancel is looked at and the record's length is known: nothing is held.
    Begun,
    /// The record has its room in the WAL's buffer.
    Admitted,
    /// The sequencer is held and the phase is not `Sent` yet.
    Sectioned,
    /// The record is appended and its owner `Committed(ts)`.
    Stamped(u64),
    /// Before the `i`-th entry is inserted.
    Applying(usize),
    /// Every entry is in its tree.
    Applied,
    /// The sync of an `on` commit returned (nothing was done, for `off`).
    Synced,
    /// The prefix advanced over the commit.
    Done,
    /// The WAL was told how far the applies have come.
    Told,
    /// `visible_ts` has reached the commit.
    Visible,
    /// The session's transaction has ended.
    Ended,
    /// Its entries are out of the lock table.
    Purged,
}

/// For tests: the hook at the places of [`At`], called with the transaction's `n`.
#[cfg(test)]
pub(crate) type Hook = Arc<dyn Fn(u64, At) + Send + Sync>;

/// An open store and what the transactions of its sessions share: the waits, the timeline, the
/// lock table and the numbering of the transactions of this boot.
pub struct Txns<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    store: Store<E, P>,
    waits: Arc<Waits<E, P>>,
    timeline: Arc<Timeline<E, P>>,
    locks: Arc<RowLocks<E, P>>,
    /// The last `n` given to a transaction of this boot; the next is one more (C-T0 §2.5).
    last_n: AtomicU64<P>,
    /// `max_record_len` of the store's segments: the longest `Commit` record (card B-1c-B, C-1).
    longest: u64,
    /// For tests: the hook at the places of [`At`].
    #[cfg(test)]
    pub(crate) hook: std::sync::Mutex<Option<Hook>>,
}

impl<E, P> Txns<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    /// Open the store in `env` with all that belongs to its transactions: the marks, the store,
    /// the waits of at most `sessions` sessions over `places` parking places, the timeline and
    /// the lock table, in this order and before any other thread has the pool (card T-0-F2: the
    /// waits join the store's broadcast where the store is opened). The store's own boot
    /// checkpoint is made before anything returns (S-STORE §14 step 8).
    ///
    /// # Errors
    ///
    /// [`OpenError::Store`]: as the store's open. [`OpenError::Txn`]: the waits' or the
    /// timeline's, 22023 or 53300 for numbers no file has, and the poison's error.
    pub fn open(
        env: &Arc<E>,
        opts: &OpenOptions,
        sessions: u32,
        places: u32,
    ) -> Result<Arc<Self>, OpenError> {
        let marks: Arc<Marks<P>> = Marks::new();
        let store = open_store(env, opts, marks.frontier()).map_err(OpenError::Store)?;
        let waits = Waits::new(Arc::clone(env), Arc::clone(&store.pool), sessions, places)
            .map_err(OpenError::Txn)?;
        let timeline =
            Timeline::new(Arc::clone(&waits), marks, store.report.gc_w).map_err(OpenError::Txn)?;
        let locks = RowLocks::new(Arc::clone(&waits));
        let longest = max_record_len(u64::from(store.report.meta.identity.wal_seg_size));
        Ok(Arc::new(Txns {
            store,
            waits,
            timeline,
            locks,
            last_n: AtomicU64::new(0),
            longest,
            #[cfg(test)]
            hook: std::sync::Mutex::new(None),
        }))
    }

    /// A new session, with a place to park for its whole life.
    ///
    /// # Errors
    ///
    /// 53300 when there are as many as may be; the poison's error.
    pub fn session(&self) -> Result<Session<E, P>, TxnError> {
        self.waits.session()
    }

    /// The store.
    pub fn store(&self) -> &Store<E, P> {
        &self.store
    }

    /// The timeline of the store's commits.
    pub fn timeline(&self) -> &Arc<Timeline<E, P>> {
        &self.timeline
    }

    /// Begin the session's next transaction, with the write set bounded by `limits`, charged to
    /// `ws_mem`, and its locks charged to `lock_mem`. Its number `n` is one more than the last
    /// given in this boot (C-T0 §2.5). Dropped without a commit, it aborts.
    ///
    /// # Errors
    ///
    /// The poison's error; [`TxnError::Limits`] for limits that contradict each other;
    /// [`TxnError::Begun`] (25001) while the session has a transaction. Each with nothing begun
    /// and nothing charged.
    pub fn begin<'s>(
        self: &Arc<Self>,
        session: &'s mut Session<E, P>,
        limits: Limits,
        ws_mem: &Arc<dyn Account>,
        lock_mem: &Arc<dyn Account>,
    ) -> Result<Txn<'s, E, P>, TxnError> {
        self.waits.check()?;
        let writes = WriteSet::new(limits, ws_mem)?;
        let owner = Arc::clone(session.begin()?);
        let last = self.last_n.fetch_add(1);
        let n = last.checked_add(1).ok_or(TxnError::Limits(
            "the transactions of a boot are numbered to 2^64",
        ))?;
        Ok(Txn {
            txns: Arc::clone(self),
            session,
            id: TxnId {
                boot: self.store.report.boot,
                n,
            },
            writes,
            locks: TxnLocks::new(&self.locks, &owner, lock_mem),
            memory: Reservation::new(ws_mem),
            phase: Phase::Open,
        })
    }

    /// The WAL, through which every append, ack and telling goes.
    fn wal(&self) -> &StoreWal<E, P> {
        self.store.checkpointer.side()
    }

    /// One entry for each op of the `Commit` record, at `ts` (S-STORE §9.1): ascending, as the
    /// write set gave them, each a gated operation of its own (card B-1c-B, C-4, C-5; the replay
    /// keeps its own). The page-local prune runs at the open's `gc_w` for the whole boot (C-6).
    /// Any error stops the store with its own class: XX001 for a tree that is not there, and
    /// XX000 for one of a class that marks nothing, since apply cannot fail logically (S-STORE
    /// §9.2). Nothing is skipped: a record that is not a `Commit`, or an op that is no write,
    /// is an engine invariant violation.
    fn apply(&self, n: u64, record: &Record<'_>, ts: u64) -> Result<(), StoreError> {
        let Body::Commit { ops, .. } = &record.body else {
            return Err(StoreError::Internal(
                "the commit path appended a record that is no Commit (S-STORE §12.3)".into(),
            ));
        };
        for (i, op) in ops.iter().enumerate() {
            self.at(n, At::Applying(i));
            let (tree, key, tag, body): (u64, &[u8], Tag, &[u8]) = match *op {
                Op::Put {
                    tree_id,
                    key,
                    key_changed,
                    value,
                    ..
                } => (
                    tree_id,
                    key,
                    if key_changed {
                        Tag::LiveKeyChanged
                    } else {
                        Tag::Live
                    },
                    value,
                ),
                Op::Delete {
                    tree_id,
                    key,
                    moved,
                    ..
                } => (
                    tree_id,
                    key,
                    if moved {
                        Tag::MovedTombstone
                    } else {
                        Tag::Tombstone
                    },
                    &[],
                ),
                // Not reached: a small transaction's record carries its top data layers alone.
                _ => {
                    return Err(StoreError::Internal(format!(
                        "commit {ts} carries an op that is no write (S-STORE §12.3)"
                    )));
                }
            };
            let not_there = || {
                StoreError::Corrupt(format!(
                    "commit {ts} writes into tree {tree}, which is not there (S-STORE §9.1)"
                ))
            };
            let found = self.store.directory.tree(tree)?.ok_or_else(not_there)?;
            let live = LiveTree::new(&self.store.pool, &found);
            if matches!(
                live.insert(
                    &entry_key(key, ts),
                    &encode_value(tag, body)?,
                    self.store.report.gc_w
                )?,
                Rooted::Gone
            ) {
                return Err(not_there());
            }
        }
        Ok(())
    }

    /// For tests: the hook at `at` of the transaction `n`, if one is set. It runs with nothing
    /// of the store held but what the place's own step holds.
    #[cfg(test)]
    fn at(&self, n: u64, at: At) {
        let hook = self
            .hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(hook) = hook {
            hook(n, at);
        }
    }

    /// Nothing, in a build that is not a test's.
    #[cfg(not(test))]
    #[inline(always)]
    fn at(&self, n: u64, at: At) {
        let _ = (n, at);
    }
}

/// How far a transaction is (card B-1c-B, C-9). `Open`: the append was not called, so an end
/// is an abort. `Sent`: the append was called, so nobody can say whether the record is in the
/// WAL, and a thread that leaves stops the store. `Over`: the transaction has ended as its
/// commit decided, and the drop does nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The append was never called.
    Open,
    /// The append was called, or is being called.
    Sent,
    /// Over.
    Over,
}

/// One transaction: its write set, its locks and its phase. Only its session's thread uses it.
/// Dropped, it aborts; dropped in `Phase::Sent`, it stops the store.
pub struct Txn<'s, E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    txns: Arc<Txns<E, P>>,
    session: &'s mut Session<E, P>,
    id: TxnId,
    /// The write set, for B-1c-C's operations and the tests.
    pub(crate) writes: WriteSet,
    /// The locks, for B-1c-C's operations and the tests.
    pub(crate) locks: TxnLocks<E, P>,
    /// The ops' `Vec` of the record, charged before it is made and until the transaction ends
    /// (C-13).
    memory: Reservation,
    phase: Phase,
}

impl<E, P> Txn<'_, E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    /// Commit the transaction with `mode` (C-T0 §3.1; the one rule). `Ok(Some(ts))`: committed
    /// at `ts`, and every snapshot taken after it sees it (I-ACK). `Ok(None)`: committed, with
    /// no data layer, so no ts and no record (C-T0 §3.1 step 0).
    ///
    /// The transaction has ended when this returns, whatever it answers. A panic is not caught:
    /// the caller takes it as unknown too, since the phase has stopped the store (C-16).
    ///
    /// # Errors
    ///
    /// [`CommitError::Aborted`]: nothing was appended and nothing is left of the transaction:
    /// a cancel (57014 and the other causes), 54000 for a record longer than the WAL's longest,
    /// 53200 for the ops' `Vec`, the poison's error of a store that had stopped. In a stopped
    /// store a transaction with no data is aborted too, since nothing was written (C-3).
    /// [`CommitError::Unknown`]: every error from the call of the append on, with the class of
    /// the failure that stopped the store; the transaction is there after the next open, whole,
    /// or not at all.
    pub fn commit(mut self, mode: CommitMode) -> Result<Option<u64>, CommitError> {
        // The one place that decides between aborted and unknown: the phase, set before the
        // append is called and never after it. Then `self` drops: in `Sent` it stops the store.
        match self.run(mode) {
            Ok(ts) => Ok(ts),
            Err(e) if self.phase == Phase::Open => Err(CommitError::Aborted(e)),
            Err(e) => Err(CommitError::Unknown(e)),
        }
    }

    /// End the transaction without committing: nothing is appended, its session's transaction
    /// ends and its locks are purged, as the drop of a transaction does.
    pub fn rollback(self) {}

    /// C-T0 §3.1, step 1 to 5, for a small transaction. Every error of the store goes through
    /// [`Waits::stop_with`]; the phase says what the client is told.
    fn run(&mut self, mode: CommitMode) -> Result<Option<u64>, TxnError> {
        let Txn {
            txns,
            session,
            id,
            writes,
            locks,
            memory,
            phase,
        } = self;
        let (txns, n) = (&**txns, id.n);
        let wal = txns.wal();
        let stopped = |e: &StoreError| txns.waits.stop_with(e);
        // Step 0's place (C-2): the deferred checks, a later card's, would stand here.
        txns.waits.check()?;
        session.check_cancelled()?;
        txns.at(n, At::Begun);
        // Everything that can refuse comes before the room (rule 5): the record's length
        // against the longest the WAL takes (C-1), and the ops' Vec against `ws_mem` (C-13).
        let len = writes.record_len();
        if len > txns.longest {
            return Err(TxnError::WriteTooLong {
                len,
                max: txns.longest,
            });
        }
        let rows = writes.rows();
        let bytes = rows * size_of::<Op<'static>>();
        memory.grow(bytes)?;
        let mut ops = Vec::new();
        ops.try_reserve_exact(rows)
            .map_err(|_| Refused { wanted: bytes })?;
        // Each op is a top data layer, which `rows` counts: the Vec never grows past its room.
        ops.extend(writes.ops());
        if ops.is_empty() {
            // No data layer: no ts and no record (C-T0 §3.1 step 0; C-3). Ended, so its entries
            // are free; committed, so nothing is undone.
            session.end()?;
            locks.purge()?;
            *phase = Phase::Over;
            return Ok(None);
        }
        let record = Record {
            txn: *id,
            // A placeholder: the append writes the ts it draws into the record.
            body: Body::Commit { commit_ts: 1, ops },
        };
        // From here the commit holds room (I-COMMIT-ROOM) until the append takes it, or the
        // room drops: it waits for no transaction, takes no lock-table entry, gate or latch,
        // and asks for no second room.
        let room = wal.admit(&record).map_err(|e| stopped(&e))?;
        txns.at(n, At::Admitted);
        // The sequencer's section, held through the append (I-WAL-TS-ORDER). A refusal here is
        // the poison's: the room goes back with the drop, and nothing was appended.
        let section = txns.timeline.section(())?;
        txns.at(n, At::Sectioned);
        // Rule 1: from the call of the append on, the answer is unknown.
        *phase = Phase::Sent;
        let (appended, ts, section) = wal
            .append_commit(room, section, |s| s.next_ts())
            .map_err(|e| stopped(&e))?;
        // The record is in the WAL: the owner is `Committed(ts)` and the sequencer is let go.
        let (ticket, ()) = section.committed(session.owner())?;
        txns.at(n, At::Stamped(ts));
        txns.apply(n, &record, ts).map_err(|e| stopped(&e))?;
        txns.at(n, At::Applied);
        // I-DURABLE: `Ok` of this call is the only proof that an `on` commit is there after a
        // power cut. It comes before `done`, so that a commit is never visible before it is
        // durable (C-VISIBLE-PREFIX).
        if mode == CommitMode::On {
            wal.commit(appended.end, CommitMode::On)
                .map_err(|e| stopped(&e))?;
        }
        txns.at(n, At::Synced);
        // A small commit is applied and, for `on`, durable: the prefix advances over it, and
        // whoever waited for a ts that is now visible is woken.
        ticket.done(session)?;
        txns.at(n, At::Done);
        // Rule 2 and rule 6: the WAL is told how far the applies have come, by `M` as it stands
        // now that this commit is done; with the commit's own ts a checkpoint beside a lower,
        // unapplied commit would find its record forgotten.
        wal.applied(txns.timeline.materialized())
            .map_err(|e| stopped(&e))?;
        txns.at(n, At::Told);
        // I-ACK: the ack waits for `visible_ts ≥ c`. A cancel and the timeouts do not end it
        // (rule 3).
        txns.timeline.wait_visible(session, ts)?;
        txns.at(n, At::Visible);
        // Rule 4: the release, only once `visible_ts ≥ c`: the end first, then the purge
        // (I-RELEASE-O1).
        session.end()?;
        txns.at(n, At::Ended);
        locks.purge()?;
        txns.at(n, At::Purged);
        // C-8: an `off` commit is acked once its record is written (S-STORE §12.4), after the
        // release.
        if mode == CommitMode::Off {
            wal.commit(appended.end, CommitMode::Off)
                .map_err(|e| stopped(&e))?;
        }
        *phase = Phase::Over;
        Ok(Some(ts))
    }
}

impl<E, P> Drop for Txn<'_, E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    /// Dropped in `Open`, the transaction aborts: its session's transaction ends and its
    /// entries are purged, errors ignored since nothing can be told. Dropped in `Sent`, a
    /// thread has left the pipeline between the append and the release, by an error's `?` or by
    /// a panic: the store stops, before anything of the transaction's changes (C-T0 §3.1 "No
    /// abort, no skipping"; "The hole"). In `Over` nothing is left to do.
    fn drop(&mut self) {
        match self.phase {
            Phase::Open => {
                // The session first: locks dropped with their entries while their owner lives
                // stop the store (card B-1b-A, L-12), and an owner that has ended frees them.
                let _ = self.session.end();
                let _ = self.locks.purge();
            }
            Phase::Sent => {
                let _ = self.txns.waits.stop();
            }
            Phase::Over => {}
        }
    }
}
