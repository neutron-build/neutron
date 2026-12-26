//! What the transaction layer refuses, each with PostgreSQL's SQLSTATE.

use nucleus_mem::Refused;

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
    /// 22023: limits that contradict each other or the file.
    #[error("invalid limits of a write set: {0}")]
    Limits(&'static str),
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
        }
    }
}
