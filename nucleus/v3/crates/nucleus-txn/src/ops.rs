//! The operations of a transaction (card B-1c-C): how one is begun ([`How`]), and what it does
//! until it commits or rolls back: [`Txn::statement`], [`Txn::get`], [`Txn::scan`],
//! [`Txn::write`] and [`Txn::lock`]. The commit path is [`crate::commit`]'s; this module owns
//! everything before it. Two sessions work on one store through these, at READ COMMITTED and
//! REPEATABLE READ, and after a power cut what was acked is there and nothing else
//! (MILESTONE 1: `t_milestone_1`).
//!
//! # Decisions (K-1 to K-14, accepted 2026-12-27)
//!
//! - **K-1: an error of any operation ends the transaction, at once and in one place**
//!   (`Txn::ending`, private): its write set is rolled back to empty, its session's transaction ends,
//!   its locks are purged and its phase is `Failed`. Every later operation says 25P02 and
//!   `commit` is aborted with it. Without savepoints nothing can be saved, and PostgreSQL lets
//!   the locks go at the error, not at the ROLLBACK. Card B-2e changes that one function.
//! - **K-2: REPEATABLE READ takes its snapshot at the first statement**, READ COMMITTED one for
//!   each statement, as PostgreSQL does. A [`Statement`] owns its snapshot, and a statement of
//!   another transaction is refused (K-3).
//! - **K-5: one function, `Txn::step` (in the crate), does write and lock for all kinds**, in C-T0 §5.1's
//!   order: lock, newest, rule, write set, the holder's data flag.
//! - **K-7: READ COMMITTED on a row with a version above the statement's snapshot is 0A000**
//!   until card B-2d builds EvalPlanQual. To overwrite would lose an update, and 40001 would be
//!   a lie at READ COMMITTED. No SQL surface may be released on this before B-2d.
//!
//! # Invariants this module owns
//!
//! - **I-WW** (C-T0 §5.1, §11.1): a row operation with no own data never succeeds over a
//!   newest data version newer than the statement's snapshot `S`; checked **after** the lock,
//!   each time the lock is acquired or re-acquired (mutants RR-CHECK-BEFORE-LOCK, here
//!   CHECK-BEFORE-LOCK; `t_rr_check_after_wait`, `t_history`).
//! - **I-UNIQUE** (C-T0 §5.3, §11.1): a key-existence operation never succeeds over a live
//!   version, in the store or among the transaction's own writes, whatever its ts; checked
//!   after the lock (mutants UNIQUE-BEFORE-LOCK; `t_unique_after_wait`). The early 23505 of
//!   `step`'s `busy` (K-6, C-T0 §5.1) is not the check: it answers at once only where
//!   the check would answer the same, since every holder in the way only locks and the newest
//!   version is live and durable-and-applied (`ts ≤ visible_ts`).
//! - **I-UNDO-ACQUIRE** (C-T0 §5.1, §11.2): every way out of `step` but `Applied` gives the
//!   acquire back, `Revisited` too (mutant ACQUIRE-LEAK; `t_revisit`, `t_step_leaves_nothing`).
//! - **The nine rules where this goes wrong** (card B-1c-C), each with its test:
//!   1. Every check comes after the lock: `newest` is read after `acquire` has returned, each
//!      time.
//!   2. `S` is the statement's, and no operation takes another, not even after a wait.
//!   3. No public method has a `?` of its own: each is `let r = self.inner(…); self.ending(r)`.
//!   4. Own reads take the statement's `seq` as their upper end (I-HALLOWEEN).
//!   5. Every way out of `step` but `Applied` undoes the acquire.
//!   6. A scan goes on at `Excluded(last)`, and its bounds are compared on the decoded key.
//!   7. An entry above `S` does not end its key's group.
//!   8. `busy` is not the check: after the wait `checked` decides anew.
//!   9. In the tests time stands still: `deadlock_timeout` is zero there.
//!
//! # What is left out, and who builds it
//!
//! Savepoints and going on after a failed statement (B-2e); RC on a row changed since the
//! statement began, EPQ, ON CONFLICT, 21000, deferrable constraints, foreign keys and step 0's
//! checks (B-2d); SERIALIZABLE (B-2c, 0A000 at `begin`); `synchronous_commit = off` (A-7c-D,
//! 0A000 at `begin`); large transactions, spill and escalation (B-1d, B-1a-B, B-1b-B); relation
//! and advisory locks and the GC watermark (B-2a, B-3); a cursor that keeps its leaf (A-4e);
//! READ ONLY, `SET LOCAL`, clearing a cancel and "COMMIT" answered with "ROLLBACK" (C-5).

pub(crate) mod reads;
pub(crate) mod step;

use std::sync::Arc;
use std::time::Duration;

use nucleus_env::Env;
use nucleus_mem::Account;
use nucleus_store::sync::Primitives;
use nucleus_store::wal::writer::CommitMode;

use crate::commit::{Phase, Txn};
use crate::timeline::Snapshot;
use crate::write_set::Limits;
use crate::{Seq, TxnError};

pub use reads::Scan;
pub use step::{Done, Locked, Write};

/// The isolation level of a transaction (C-T0 §2.1; K-2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Isolation {
    /// READ COMMITTED: each statement takes a snapshot.
    ReadCommitted,
    /// REPEATABLE READ: the first statement takes a snapshot, and the transaction keeps it.
    RepeatableRead,
    /// SERIALIZABLE: 0A000 at [`crate::commit::Txns::begin`] until card B-2c builds it.
    Serializable,
}

/// How a transaction is begun, and what its commit and its waits are (card B-1c-C; K-10).
#[derive(Debug, Clone)]
pub struct How {
    /// Its isolation level.
    pub isolation: Isolation,
    /// The mode of its `commit`: `On` is the only one this build takes.
    pub mode: CommitMode,
    /// `lock_timeout` of each of its acquires (C-T0 §6.3): `None` or zero waits for ever.
    pub lock_timeout: Option<Duration>,
    /// `deadlock_timeout` of each of its acquires: the search falls due once an acquire has
    /// waited this long. Zero searches at the first wait.
    pub deadlock_timeout: Duration,
    /// What its write set may hold. `page_size` must be the store's (card B-1c-B-F1).
    pub limits: Limits,
    /// The account of its write set and of its record's ops: its `ws_mem`.
    pub ws_mem: Arc<dyn Account>,
    /// The account of its locks and of the wait-for graph's edges: its `lock_mem`.
    pub lock_mem: Arc<dyn Account>,
}

/// A statement of a transaction: a value the caller owns (K-3). It carries the transaction's
/// number, the statement's command number and its snapshot. Each operation is given one; a
/// trigger's statement runs inside another's with its own number, and the outer one goes on
/// afterwards with its own. Dropping it lets its snapshot go (C-T0 §3.6: a READ COMMITTED
/// snapshot lives until its statement ends; a REPEATABLE READ one is the transaction's too).
pub struct Statement<E: Env, P: Primitives> {
    pub(crate) n: u64,
    seq: Seq,
    pub(crate) snapshot: Arc<Snapshot<E, P>>,
}

impl<E: Env, P: Primitives> Statement<E, P> {
    /// The statement's command number (C-T0 §1): the lower end of what it may not see of its
    /// transaction's own writes (I-HALLOWEEN).
    pub fn seq(&self) -> Seq {
        self.seq
    }

    /// The ts of its snapshot, `S`.
    pub fn snapshot(&self) -> u64 {
        self.snapshot.ts()
    }
}

impl<E, P> Txn<'_, E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    /// Begin the transaction's next statement (K-2, K-3): its command number, one more than the
    /// last, and its snapshot. READ COMMITTED takes a new one; REPEATABLE READ keeps the one its
    /// first statement took.
    ///
    /// # Errors
    ///
    /// [`TxnError::Failed`] (25P02) after an error ended the transaction; 54000 after `2^32 − 2`
    /// commands; a cancel (57014); the poison's error.
    pub fn statement(&mut self) -> Result<Statement<E, P>, TxnError> {
        let r = self.next_statement();
        self.ending(r)
    }

    fn next_statement(&mut self) -> Result<Statement<E, P>, TxnError> {
        self.may(None)?;
        let seq = self.seqs.begin()?;
        let kept = self.snapshot.clone();
        let snapshot = match kept {
            Some(kept) => kept,
            None => Arc::new(self.txns.timeline().snapshot()?),
        };
        if self.how.isolation != Isolation::ReadCommitted {
            self.snapshot = Some(Arc::clone(&snapshot));
        }
        Ok(Statement {
            n: self.id.n,
            seq,
            snapshot,
        })
    }

    /// What every operation asks first (card B-1c-C, `may`). `st` is the statement it is given,
    /// if any: one of another transaction is a bug of the caller's, and stops the store, since
    /// its snapshot is not this store's. Then the mark, then the cancel flag.
    fn may(&self, st: Option<&Statement<E, P>>) -> Result<(), TxnError> {
        if self.phase != Phase::Open {
            return Err(TxnError::Failed);
        }
        if st.is_some_and(|st| st.n != self.id.n) {
            return Err(self.txns.waits.stop());
        }
        self.txns.waits.check()?;
        self.session.check_cancelled()
    }

    /// The one place where an error ends the transaction (K-1). Every public operation is `let
    /// r = self.inner(…); self.ending(r)`: a `?` of its own would leave locks behind a
    /// transaction the client thinks is over. An error while the phase is `Open` rolls the write
    /// set back to empty, ends the session's transaction and purges its locks, in this order;
    /// their own errors are dropped, and `r` is told. `commit` answers by the phase, as before:
    /// `Failed` is aborted.
    fn ending<T>(&mut self, r: Result<T, TxnError>) -> Result<T, TxnError> {
        if r.is_err() && self.phase == Phase::Open {
            self.phase = Phase::Failed;
            self.snapshot = None;
            self.writes.rollback_to(1);
            let _ = self.session.end();
            let _ = self.locks.purge();
        }
        r
    }
}
