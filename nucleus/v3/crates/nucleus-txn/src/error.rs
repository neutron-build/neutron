//! What the transaction layer refuses, each with PostgreSQL's SQLSTATE.

use nucleus_mem::Refused;
use nucleus_store::poison::Sqlstate;

use crate::wait::Cancel;

/// An error of the transaction layer. Whoever returns one has changed nothing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TxnError {
    /// 53200: the transaction's account did not grant a charge (docs/R-1-memory.md §2.4 M3).
    #[error(transparent)]
    OutOfMemory(#[from] Refused),
    /// 54000: an entry key longer than a page's cell can hold (docs/S-STORE.md §3.2,
    /// I-KEY-SIZE).
    #[error("a key of {len} bytes, as stored, is longer than the most a page can hold, {max}")]
    KeyTooLong {
        /// The length of the entry key.
        len: usize,
        /// `K_MAX` of the page size.
        max: usize,
    },
    /// 54000: one write that no record of the WAL can hold, even alone (S-STORE §12.2). It must
    /// never reach the WAL, where a record that is too long stops the store.
    #[error("a write of {len} bytes, as logged, is longer than the longest record, {max}")]
    WriteTooLong {
        /// The length of a record with this write alone.
        len: u64,
        /// The longest record.
        max: u64,
    },
    /// 0A000: the transaction would be a large one (C-T0 §2.1), which card B-1d builds.
    #[error("not supported yet: a transaction of this size")]
    Large,
    /// 54000: more commands than a [`crate::Seq`] can number (C-T0 §2.1).
    #[error("cannot have more than 2^32-2 commands in a transaction")]
    Commands,
    /// 22023: limits that contradict each other, the file or the store.
    #[error("invalid limits: {0}")]
    Limits(&'static str),
    /// 53300: every session that may be, is.
    #[error("sorry, too many clients already")]
    TooManySessions,
    /// 25001: the session has a transaction already.
    #[error("there is already a transaction in progress")]
    Begun,
    /// 72000: a caller-chosen ts does not lie between the published `W` and `visible_ts`
    /// (C-T0 §3.6; card B-1c-A).
    #[error("no snapshot at {ts}: it must lie between {low} and {high}")]
    NoSnapshot {
        /// The ts asked for.
        ts: u64,
        /// The published `W`: nothing below it may be read (I-W-FLOOR).
        low: u64,
        /// `visible_ts`.
        high: u64,
    },
    /// 40P01: the wait closed a cycle, and this member of it is the one to give way.
    #[error("deadlock detected")]
    Deadlock,
    /// 55P03: the acquire has waited for `lock_timeout`.
    #[error("canceling statement due to lock timeout")]
    LockTimeout,
    /// 55P03: a row lock was in the way and the statement would not wait (C-T0 §6.3 "NOWAIT,
    /// SKIP LOCKED"; card B-1b-A). The SQL layer adds the relation's name.
    #[error("could not obtain lock on row")]
    LockNotAvailable,
    /// The session's cancel flag is set (C-T0 §6.3 "Cancellation").
    #[error("{}", .0.message())]
    Canceled(Cancel),
    /// The class of the failure that poisoned the store (S-STORE §9.2).
    #[error("the store has stopped after an error of class {}", .0.code())]
    Stopped(Sqlstate),
    /// A read failed and the store goes on (card B-1c-E, E-2; S-STORE §9.2 "Client reads never
    /// poison"): the read's own error, with its class, which XX001 usually is. [`Self::Stopped`]
    /// would be a lie: nothing was marked, and the next call into the store is served.
    #[error("the read failed ({}): {detail}", .class.code())]
    Read {
        /// The SQLSTATE class of what failed.
        class: Sqlstate,
        /// What failed, as the store said it.
        detail: String,
    },
    /// 23505: a key-existence operation found the row live, in the store or among the
    /// transaction's own writes (C-T0 §5.1, §5.3; I-UNIQUE). The SQL layer adds the constraint's
    /// name. The lock-only holder it was waiting for need not be waited for at all (K-6).
    #[error("duplicate key value violates unique constraint")]
    Duplicate,
    /// 40001: a row operation of a REPEATABLE READ transaction met, under the key's lock, a
    /// version newer than its snapshot (C-T0 §5.1; I-WW). Until card B-2d builds EPQ, READ
    /// COMMITTED answers [`Self::NotYet`] here instead (K-7).
    #[error("could not serialize access due to concurrent update")]
    Serialize,
    /// 27000: an outer statement writes a row that a command of the same statement, with a
    /// later seq, wrote already (C-T0 §5.4's own-row rules; K-3).
    #[error(
        "tuple to be updated was already modified by an operation triggered by the current \
         command"
    )]
    ModifiedByTrigger,
    /// 25P02: the transaction is aborted. An error of any operation ended it (K-1: without
    /// savepoints nothing can be saved), and this is what every later operation says until
    /// `ROLLBACK`.
    #[error("current transaction is aborted, commands ignored until end of transaction block")]
    Failed,
    /// 0A000: what no card has built yet; the text names it.
    #[error("not supported yet: {0}")]
    NotYet(&'static str),
}

impl TxnError {
    /// The SQLSTATE that a client reads.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            TxnError::OutOfMemory(_) => "53200",
            TxnError::KeyTooLong { .. } | TxnError::WriteTooLong { .. } | TxnError::Commands => {
                "54000"
            }
            TxnError::Large => "0A000",
            TxnError::Limits(_) => "22023",
            TxnError::TooManySessions => "53300",
            TxnError::Begun => "25001",
            TxnError::NoSnapshot { .. } => "72000",
            TxnError::Deadlock => "40P01",
            TxnError::LockTimeout | TxnError::LockNotAvailable => "55P03",
            TxnError::Canceled(why) => why.sqlstate(),
            TxnError::Stopped(class) => class.code(),
            TxnError::Read { class, .. } => class.code(),
            TxnError::Duplicate => "23505",
            TxnError::Serialize => "40001",
            TxnError::ModifiedByTrigger => "27000",
            TxnError::Failed => "25P02",
            TxnError::NotYet(_) => "0A000",
        }
    }
}
