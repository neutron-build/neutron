//! The operation loop (card B-1c-C, K-5): [`Txn::step`] does write and lock for all kinds, in
//! C-T0 §5.1's order: **lock, newest, rule, write set, the holder's data flag**. [`Txn::write`]
//! and [`Txn::lock`] are its two faces, each through [`Txn::ending`] (K-1).
//!
//! # Invariants owned here
//!
//! - **I-WW** (C-T0 §5.1; §11.1): a row operation (a put or a delete, not an entry delete) on a
//!   key with no own data never succeeds when the key's newest data version, live or a
//!   tombstone, has `ts > S`, the statement's snapshot: REPEATABLE READ answers 40001, READ
//!   COMMITTED 0A000 until card B-2d builds EPQ (K-7). The check runs under the key's lock,
//!   each time the lock is acquired or acquired again after a wait (mutants
//!   RR-CHECK-BEFORE-LOCK, here CHECK-BEFORE-LOCK; `t_rr_check_after_wait`, `t_history`).
//! - **I-UNIQUE** (C-T0 §5.1, §5.3): an insert never succeeds over a live version, whatever
//!   its ts: the transaction's own value, or `newest(k)` live (mutants UNIQUE-BEFORE-LOCK;
//!   `t_unique_after_wait`). An own delete lets it go on. An insert's lock is NO KEY UPDATE,
//!   and its `key_changed` is false (§2.1).
//! - **KEY SHARE** (K-8; C-T0 §5.1): it conflicts only with a version above `S` that ended
//!   the row, moved it or changed its key. All versions above `S` are looked at, since the
//!   newest may be a plain update over a key change (mutants KEYSHARE-NEWEST-ONLY,
//!   KEYSHARE-AS-SHARE; `t_key_share`).
//! - **I-UNDO-ACQUIRE** (C-T0 §5.1, §11.2; rule 5): every way out of `step` but `Applied`
//!   gives the acquire back, `Revisited` too (mutant ACQUIRE-LEAK; `t_revisit`,
//!   `t_step_leaves_nothing`).
//! - **The own-row rules** (C-T0 §5.4; `checked`): the key's top layer having data, a put or a
//!   delete by a later command of the transaction is 27000 (mutant TRIGGER-UNSEEN), by this
//!   very statement `Revisited` (mutant REVISIT-WRITES), by an earlier one goes on.
//! - **The early 23505** (K-6; C-T0 §5.1's key-existence rule): `busy` answers 23505 at once,
//!   without a wait, when every holder in the way only locks and the newest version is live
//!   with `ts ≤ visible_ts`, which makes it durable and applied. A version above
//!   `visible_ts` is applied but may not be durable: a refusal on it would have no reason if
//!   that commit went with the power. `busy` is not the check (rule 8): after a wait `checked`
//!   decides anew (mutants BUSY-WAITS, BUSY-UNSEEN; `t_insert_meets`, `t_busy_rule`).
//! - **The data flag** (C-T0 §2.2, §5.1): a write sets the holder's data flag right after its
//!   layer is pushed, under the entry's partition mutex, and card B-2c's writer-side check
//!   comes after that line (mutant NO-DATA-FLAG; `t_insert_meets`).
//! - **A put on a key with no live version is allowed**, an upsert: the loop does not tell
//!   "no such row" (K-12). The executor has read the row first.
//! - **What is left to B-2d**: RC on a row changed since the statement began (EPQ), ON
//!   CONFLICT, 21000, deferrable constraints, foreign keys, and the checks of step 0.

use nucleus_env::Env;
use nucleus_store::entry::{Tag, decode_key, decode_value, entry_key, prefix, seek_newest};
use nucleus_store::sync::Primitives;

use super::Statement;
use crate::commit::{Txn, Txns};
use crate::newest::{Newest, provisional};
use crate::row_locks::{Got, Otherwise, RowMode, Taken, Want};
use crate::wait::Acquire;
use crate::write_set::{At, Change, Data, Exclusive};
use crate::{TreeId, TxnError};

/// What a write does (C-T0 §5.0: row operations, key-existence operations and entry deletes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Write<'a> {
    /// An insert, a key-existence operation: the key must have no live version, in the store
    /// or among the transaction's own writes. It takes NO KEY UPDATE (§6.1), and its
    /// `key_changed` is false (§2.1).
    Insert {
        /// The value.
        value: &'a [u8],
    },
    /// A put of a row the statement has read, an update's new value: the key may have no live
    /// version (K-12). `key_changed` is the caller's word (K-9): a key column differs from the
    /// newest committed version's.
    Put {
        /// The value.
        value: &'a [u8],
        /// Whether a key column changed.
        key_changed: bool,
    },
    /// A delete of a row: UPDATE mode. `moved`: an update moved the row to another key.
    Delete {
        /// Whether the row moved.
        moved: bool,
    },
    /// An index entry's delete: no row rule, and the store is not read (C-T0 §5.1 "not an
    /// entry delete"). UPDATE mode, as a delete's.
    DeleteEntry,
}

/// How a write ended.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Done {
    /// The write set has the layer, and the lock is kept.
    Applied,
    /// This statement wrote the row already: nothing done (the own-row rules), and no lock is
    /// kept beyond what the first write's left.
    Revisited,
}

/// How a lock ended.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Locked {
    /// The transaction holds the key in the mode asked for.
    Held,
    /// SKIP LOCKED skipped the row: the transaction holds nothing new on it.
    Skipped,
}

/// One operation of the loop.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Op<'a> {
    /// A write, as [`Txn::write`] was given it.
    Write(Write<'a>),
    /// A lock in the mode, as [`Txn::lock`] was given it.
    Lock(RowMode),
}

impl<'a> Op<'a> {
    /// The kind of rule the operation has (C-T0 §5.1).
    fn kind(self) -> Kind {
        match self {
            Op::Write(Write::Insert { .. }) => Kind::Insert,
            Op::Write(Write::Put { .. } | Write::Delete { .. }) => Kind::Row,
            Op::Write(Write::DeleteEntry) => Kind::Entry,
            Op::Lock(_) => Kind::Lock,
        }
    }
}

/// What rules an operation has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// A key-existence operation: the unique check.
    Insert,
    /// A row operation: the own-row rules and the version rule.
    Row,
    /// An entry delete: none.
    Entry,
    /// An explicit lock: the version rule when the key has no own data.
    Lock,
}

/// How `step` ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum End {
    /// The write set has the layer, or the lock is held; the acquire is kept.
    Applied,
    /// This statement wrote the row already: nothing done.
    Revisited,
    /// SKIP LOCKED skipped the row.
    Skipped,
}

impl<E, P> Txns<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    /// The last test of the early 23505 (K-6; C-T0 §5.1): the newest version of `key` is live,
    /// and its commit is applied and durable, `ts ≤ visible_ts`. A version above
    /// `visible_ts` is applied but may not be durable: if it went with the power, a refusal
    /// made on it would have had no reason. Mutant BUSY-UNSEEN.
    pub(crate) fn live_committed(&self, tree: TreeId, key: &[u8]) -> Result<bool, TxnError> {
        Ok(live_at(
            self.newest(tree, key)?,
            self.timeline().visible_ts(),
        ))
    }

    /// KEY SHARE's rule (K-8; C-T0 §5.1): whether a version of `key` above `base` ended the
    /// row, moved it or changed its key. Every version above `base` is looked at, from the
    /// newest down: the newest alone may be a plain update over a key change (mutant
    /// KEYSHARE-NEWEST-ONLY), and a plain live version conflicts with nothing (mutant
    /// KEYSHARE-AS-SHARE).
    pub(crate) fn key_changed_since(
        &self,
        tree: TreeId,
        key: &[u8],
        base: u64,
    ) -> Result<bool, TxnError> {
        let found = self.handle(tree)?;
        let mut from = seek_newest(key);
        while let Some((entry, value)) = self.next_entry(&found, &from)? {
            if !entry.starts_with(&prefix(key)) {
                break;
            }
            let (_, ts) = decode_key(&entry).map_err(|e| self.read_failed(e))?;
            if ts <= base {
                break;
            }
            let view = decode_value(&value).map_err(|e| self.read_failed(e))?;
            if view.is_provisional() {
                return Err(self.read_failed(provisional(tree, key)));
            }
            if matches!(
                view.tag,
                Tag::Tombstone | Tag::MovedTombstone | Tag::LiveKeyChanged | Tag::ChainKeyChanged
            ) {
                return Ok(true);
            }
            // The next older version of the key, behind this one.
            from = entry_key(key, ts - 1);
        }
        Ok(false)
    }
}

/// K-6's last test on its own, for [`Txns::live_committed`]: live at or below `visible_ts`
/// yes; live above it no; a tombstone and no version no.
pub(crate) fn live_at(newest: Newest, visible_ts: u64) -> bool {
    matches!(newest, Newest::Live { ts } if ts <= visible_ts)
}

impl<E, P> Txn<'_, E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    /// Write `key` of `tree` (C-T0 §5.1): the row's lock, the rule of the write's kind, the
    /// write set's layer and the holder's data flag. A write waits for the lock.
    ///
    /// # Errors
    ///
    /// [`TxnError::Failed`] (25P02) after an error ended the transaction; a cancel (57014);
    /// the poison's error, and XX000 for a statement of another transaction.
    /// [`TxnError::Duplicate`] (23505): an insert over a live version, at once over a holder
    /// that only locks (K-6) or under the lock. [`TxnError::Serialize`] (40001) at REPEATABLE
    /// READ, [`TxnError::NotYet`] (0A000) at READ COMMITTED: a put or a delete over a version
    /// newer than the snapshot (I-WW; K-7). [`TxnError::ModifiedByTrigger`] (27000): the row
    /// was written by a later command of the transaction. [`TxnError::KeyTooLong`] (54000),
    /// [`TxnError::WriteTooLong`] (54000), [`TxnError::Large`] (0A000) and
    /// [`TxnError::OutOfMemory`] (53200) from the write set. What the wait answers (40P01,
    /// 55P03). [`TxnError::Read`] (XX001 usually) from the newest probe; the store goes on.
    /// Each ends the transaction, and leaves the lock table, the write set and both accounts
    /// as they were.
    pub fn write(
        &mut self,
        st: &Statement<E, P>,
        tree: TreeId,
        key: &[u8],
        write: Write<'_>,
    ) -> Result<Done, TxnError> {
        let r = self.step(st, tree, key, Op::Write(write), Otherwise::Wait);
        self.ending(r).map(|end| match end {
            End::Applied => Done::Applied,
            // Not reached with `Wait`: nothing is skipped.
            End::Revisited | End::Skipped => Done::Revisited,
        })
    }

    /// Lock `key` of `tree` in `mode` (C-T0 §5.1, §6.1): the explicit `FOR …` locks. KEY SHARE
    /// and SHARE record their seq in the lock table alone; the two exclusive ones leave a
    /// lock-only layer on the key. `otherwise` says what a live holder in the way means
    /// (C-T0 §6.3 "NOWAIT, SKIP LOCKED").
    ///
    /// # Errors
    ///
    /// As [`Txn::write`], without the write set's own: an insert has no early answer here. A
    /// put's or a delete's version rule runs for a key with no own data, KEY SHARE's by K-8.
    /// [`TxnError::LockNotAvailable`] (55P03) with NOWAIT.
    pub fn lock(
        &mut self,
        st: &Statement<E, P>,
        tree: TreeId,
        key: &[u8],
        mode: RowMode,
        otherwise: Otherwise,
    ) -> Result<Locked, TxnError> {
        let r = self.step(st, tree, key, Op::Lock(mode), otherwise);
        self.ending(r).map(|end| {
            if end == End::Skipped {
                Locked::Skipped
            } else {
                Locked::Held
            }
        })
    }

    /// The loop of C-T0 §5.1, for one operation. It does not call [`Txn::ending`], so that a
    /// test in the crate sees that an error leaves the lock table, the write set and both
    /// accounts as they were (`t_step_leaves_nothing`); the public operations end the
    /// transaction on its error.
    ///
    /// # Errors
    ///
    /// As [`Txn::write`] and [`Txn::lock`] say, with nothing kept of this operation.
    pub(crate) fn step(
        &mut self,
        st: &Statement<E, P>,
        tree: TreeId,
        key: &[u8],
        op: Op<'_>,
        otherwise: Otherwise,
    ) -> Result<End, TxnError> {
        self.may(Some(st))?;
        // The mode each kind asks for (C-T0 §6.1 "The requested mode of each operation"), and
        // what it puts into the write set, if anything.
        let inserts = matches!(op, Op::Write(Write::Insert { .. }));
        let (mode, change, writes) = match op {
            Op::Write(Write::Insert { value }) => (
                RowMode::NoKeyUpdate,
                Some(Change::Write {
                    value,
                    key_changed: false,
                }),
                true,
            ),
            Op::Write(Write::Put { value, key_changed }) => {
                let change = Change::Write { value, key_changed };
                (RowMode::of(&change), Some(change), true)
            }
            Op::Write(Write::Delete { moved }) => {
                (RowMode::Update, Some(Change::Delete { moved }), true)
            }
            Op::Write(Write::DeleteEntry) => {
                (RowMode::Update, Some(Change::Delete { moved: false }), true)
            }
            Op::Lock(mode) => {
                let change = match mode {
                    // The shared modes live in the lock table alone (C-T0 §2.2): no layer.
                    RowMode::KeyShare | RowMode::Share => None,
                    RowMode::NoKeyUpdate => Some(Change::Lock(Exclusive::NoKeyUpdate)),
                    RowMode::Update => Some(Change::Lock(Exclusive::Update)),
                };
                (mode, change, false)
            }
        };
        let mut acquire = Acquire::new(
            self.how.lock_timeout,
            self.how.deadlock_timeout,
            &self.how.lock_mem,
        );
        let want = Want {
            tree,
            key,
            mode,
            seq: st.seq(),
            writes,
        };
        let txns = &*self.txns;
        // The early 23505 (K-6), asked before any wait and after each wake; it is not the
        // check (rule 8).
        let busy = |data: bool| -> Result<(), TxnError> {
            if inserts && !data && txns.live_committed(tree, key)? {
                return Err(TxnError::Duplicate);
            }
            Ok(())
        };
        // One acquire for the whole operation: each look makes its own, under nothing.
        let taken = match self
            .locks
            .acquire(self.session, want, otherwise, &mut acquire, busy)?
        {
            Got::Held(taken) => taken,
            Got::Skipped => return Ok(End::Skipped),
        };
        let done = self.under_lock(st, tree, key, op, change, &taken);
        // Rule 5: every end but Applied gives the acquire back, Revisited too. After an error
        // the undo's own error is dropped, and the error is told.
        if !matches!(done, Ok(End::Applied)) {
            let undone = self.locks.undo(self.session, taken);
            if done.is_ok() {
                undone?;
            }
        }
        done
    }

    /// Under the key's lock, C-T0 §5.1's order: the rule, the write set, the data flag.
    fn under_lock(
        &mut self,
        st: &Statement<E, P>,
        tree: TreeId,
        key: &[u8],
        op: Op<'_>,
        change: Option<Change<'_>>,
        taken: &Taken,
    ) -> Result<End, TxnError> {
        // Rules 1 and 8: the checks run now, under the lock, each time it was acquired, and
        // what was read before a wait is old. `false`: this statement wrote the row already.
        let key_share = matches!(op, Op::Lock(RowMode::KeyShare));
        if !self.checked(st, tree, key, op.kind(), key_share)? {
            return Ok(End::Revisited);
        }
        if let Some(change) = change {
            self.writes
                .change(tree, key, At::command(st.seq()), change)?;
        }
        if matches!(op, Op::Write(_)) {
            // The holder's data flag, set before the SSI writer-side check, which card B-2c
            // puts after this line (C-T0 §2.2, §5.1).
            self.locks.set_data(taken, st.seq())?;
        }
        Ok(End::Applied)
    }

    /// The rules under the lock (C-T0 §5.1 "own-row rules", §5.3, §5.4). `own` is the key's
    /// top layer that has data. `Ok(true)`: go on. `Ok(false)`: this statement wrote the row
    /// already.
    fn checked(
        &self,
        st: &Statement<E, P>,
        tree: TreeId,
        key: &[u8],
        kind: Kind,
        key_share: bool,
    ) -> Result<bool, TxnError> {
        let own = self
            .writes
            .layers(tree, key)
            .next_back()
            .filter(|layer| !matches!(layer.data, Data::Absent));
        match kind {
            Kind::Insert => match own.map(|layer| &layer.data) {
                // The unique check on the own top layer (§5.3): a value of the transaction's
                // own is live; its own delete is not. (`Absent` is filtered out above.)
                Some(Data::Write { .. }) => Err(TxnError::Duplicate),
                Some(Data::Delete { .. } | Data::Absent) => Ok(true),
                // Else on `newest(k)`, live or not, whatever its ts: never 40001 from it.
                None => match self.txns.newest(tree, key)? {
                    Newest::Live { .. } => Err(TxnError::Duplicate),
                    Newest::Tombstone { .. } | Newest::None => Ok(true),
                },
            },
            Kind::Row => match own {
                // The own-row rules (§5.4): a later command's write, 27000; this statement's,
                // nothing done; an earlier command's, go on.
                Some(own) => match own.data_seq.cmp(&st.seq()) {
                    std::cmp::Ordering::Greater => Err(TxnError::ModifiedByTrigger),
                    std::cmp::Ordering::Equal => Ok(false),
                    std::cmp::Ordering::Less => Ok(true),
                },
                None => self.version_rule(st, tree, key, false),
            },
            Kind::Lock => match own {
                Some(_) => Ok(true),
                None => self.version_rule(st, tree, key, key_share),
            },
            Kind::Entry => Ok(true),
        }
    }

    /// The version rule (C-T0 §5.1; I-WW): `newest(key).ts > S`, live or a tombstone, is a
    /// conflict: 40001 at REPEATABLE READ, and at READ COMMITTED 0A000 until card B-2d builds
    /// EPQ (K-7). For KEY SHARE only a version above `S` that ended the row, moved it or
    /// changed its key conflicts (K-8), and all of them are looked at.
    fn version_rule(
        &self,
        st: &Statement<E, P>,
        tree: TreeId,
        key: &[u8],
        key_share: bool,
    ) -> Result<bool, TxnError> {
        let s = st.snapshot();
        let newer = match self.txns.newest(tree, key)? {
            Newest::None => false,
            Newest::Live { ts } | Newest::Tombstone { ts } => ts > s,
        };
        let newer = newer
            && if key_share {
                self.txns.key_changed_since(tree, key, s)?
            } else {
                true
            };
        match (newer, self.how.isolation) {
            (false, _) => Ok(true),
            (true, crate::ops::Isolation::ReadCommitted) => Err(TxnError::NotYet(
                "READ COMMITTED on a row that a later commit changed, until EvalPlanQual",
            )),
            (true, _) => Err(TxnError::Serialize),
        }
    }
}
