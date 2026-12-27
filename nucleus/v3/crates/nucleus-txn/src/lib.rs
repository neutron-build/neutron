//! `nucleus-txn`: the transaction layer of Nucleus v3 (docs/C-T0-txn-protocol.md, PLAN-v3 §3.4).
//!
//! Card B-1a-A builds the write set of a transaction, in memory: [`write_set`]. Card B-2b-A
//! builds the waits for other transactions, and card B-2b-B the queue of relation and advisory
//! locks: [`wait`]. Card B-1c-A builds the timeline of a store's commits, [`timeline`]:
//! timestamps in WAL order, the contiguous visible prefix, `M` for the checkpoints and the
//! registered snapshots. Nothing here writes to the WAL or to a tree; the lock tables
//! themselves come with B-2a.
#![forbid(unsafe_code)]
#![deny(clippy::indexing_slicing)]

pub mod error;
pub mod timeline;
pub mod wait;
pub mod write_set;

pub use error::TxnError;

/// A tree's id (docs/S-STORE.md §6.8).
pub type TreeId = u64;

/// A transaction's command number (C-T0 §1): one for each statement and each savepoint. 0 is
/// no command's.
pub type Seq = u32;

/// The counter behind [`Seq`]. It never goes back, `ROLLBACK TO` included (C-T0 §5.5).
#[derive(Debug, Default)]
pub struct Commands {
    last: Seq,
}

impl Commands {
    /// The next command's number, from 1 on.
    ///
    /// # Errors
    /// [`TxnError::Commands`] (54000) after `2^32 − 2` commands. So `u32::MAX` is above every
    /// command, and a read there sees all of the transaction's own writes.
    pub fn begin(&mut self) -> Result<Seq, TxnError> {
        if self.last >= Seq::MAX - 1 {
            return Err(TxnError::Commands);
        }
        self.last += 1;
        Ok(self.last)
    }
}

#[cfg(test)]
mod tests {
    use super::{Commands, Seq, TxnError};

    #[test]
    fn a_transaction_has_two_to_the_32_less_two_commands() {
        let mut commands = Commands::default();
        assert!(matches!(commands.begin(), Ok(1)));
        assert!(matches!(commands.begin(), Ok(2)));
        commands.last = Seq::MAX - 2;
        assert!(matches!(commands.begin(), Ok(n) if n == Seq::MAX - 1));
        for _ in 0..3 {
            assert!(matches!(commands.begin(), Err(TxnError::Commands)));
        }
    }
}
