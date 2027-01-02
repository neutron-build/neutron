//! `nucleus-txn`: the transaction layer of Nucleus v3 (docs/C-T0-txn-protocol.md, PLAN-v3 §3.4).
//!
//! Card B-1a-A builds the write set of a transaction, in memory: [`write_set`]. Card B-2b-A
//! builds the waits for other transactions, and card B-2b-B the queue of relation and advisory
//! locks: [`wait`]. Card B-1c-A builds the timeline of a store's commits, [`timeline`]:
//! timestamps in WAL order, the contiguous visible prefix, `M` for the checkpoints and the
//! registered snapshots. Card B-1b-A builds the table of row locks, [`row_locks`]. Card B-1c-B
//! builds the commit path of a small transaction on the store, [`commit`]: the record's room,
//! the append, the apply, the sync, `done`, the release and the ack, in C-T0 §3.1's order, and
//! the one rule of what `commit` may answer. Card B-1c-E builds the newest probe, [`newest`]:
//! the newest committed version of one key, in one seek, and what a read's error is told as
//! when the store goes on. Card B-1c-C builds the operations of a transaction, [`ops`]:
//! `begin` with its isolation, `statement`, `get`, `scan`, `write` and `lock`, and the rule
//! that an error of any of them ends the transaction. The tables of relation and advisory locks
//! come with B-2a.
//!
//! # Invariants this crate owns
//!
//! Each module's header states the ones it keeps and cites the text. By name:
//! - **C-VISIBLE-PREFIX** (docs/C-T0-txn-protocol.md §3.1 step 3) and **I-M** (§3.5), which is
//!   I-CKPT-AT-T's `M` (docs/S-STORE.md §13 step 0 takes `T := M`): [`timeline`]'s prefix.
//! - **I-ACK's wait** (§3.4: COMMIT returns only once `visible_ts ≥ c`):
//!   [`timeline::Timeline::wait_visible`], in the parking places of [`wait`], with the poison
//!   mark in its predicate and reached by the one broadcast.
//! - **I-VIS** (§2.2) and **I-WAL-TS-ORDER** (S-STORE §12.4): the sequencer's section
//!   ([`timeline::Section`]) and its ticket.
//! - **I-SNAP-ORDER** (§3.6) and **I-W-FLOOR's bounds** (§3.7): the snapshot registry.
//! - **I-LIVE** (§6.3) and **I-FAIL-STOP's part** (S-STORE §9.2): [`wait`].
//! - **I-HALLOWEEN**, **I-KEY-SIZE**, **I-RECORD-FIT** and **I-WS-SPILL's "or an error"**:
//!   [`write_set`].
//! - **C-COMMIT-ORDER** (docs/C-T0-txn-protocol.md §3.1), **I-ACK** (§3.4), **I-DURABLE**
//!   (S-STORE §12.4's rule of the acks) and **I-RELEASE-O1** (§3.3): [`commit`], with the one
//!   rule: `commit` answers committed only once the store has acked the record and the commit
//!   is visible, aborted only if the append was never called, and unknown for every error and
//!   every panic from the call of the append on, each time with the store stopped.
//! - **I-LOCK** (§2.2) and **an ended owner is free** (§2.2, §3.3): a look counts only live
//!   holders, each by one read of its owner's word under the entry's mutex.
//! - **The wake rule** (§6.3 "The wake generation", §5.5 "Waking", §6.1 "Release"): a live
//!   owner's entry is changed under its partition mutex, and the bump and the wake follow the
//!   release; what released nothing bumps nothing.
//! - **First seqs and undo-acquire** (§5.5 step 3, §5.1): the entries of [`row_locks`] and its
//!   `rollback_to`, `undo` and `set_data`.
//! - **I-NEWEST** (docs/S-STORE.md §8.2) and **I-FAIL-STOP's client reads** (§9.2 "Client reads
//!   never poison"): [`newest`].
//! - **I-WW**, **I-UNIQUE** (docs/C-T0-txn-protocol.md §5.1, §5.3) and **I-UNDO-ACQUIRE**
//!   (§5.1, §11.2): [`ops`]'s `step`, each checked after the key's lock; with **I-HALLOWEEN**'s
//!   own reads and the scans of §4, and K-1's one place where an error ends a transaction.
//!
//! # MILESTONE 1 (card B-1c-C)
//!
//! Two sessions work on one store through [`ops`] and [`commit`], at READ COMMITTED and
//! REPEATABLE READ; the power goes at any moment; after the next open, what was acked is there
//! and nothing else. `tests/milestone.rs` stands for it: `t_history` runs two hundred seeds of
//! random transactions and judges each read, each scan, each write and each refusal against a
//! plain map built from the acked history; `t_milestone_1` does the same with the power cut at
//! every call of the disk, and judges every crash state after the reopening through a session.
//! What the card leaves out, and who builds it, is said in [`ops`]'s header.
//!
//! # Order of the mutexes (§2.6 "Short internal mutexes")
//!
//! The SSI mutex (a later card), then the sequencer of [`timeline`], then the WAL's two
//! sections. The graph's mutex and every parking place of [`wait`], the prefix and the registry
//! of [`timeline`], and the shards of [`row_locks`]'s directory and the partition of each of its
//! trees, are leaves: each is held alone, never one with another, and nothing of this crate is
//! held while a record waits for room in the WAL's buffer, nor while a latch, the gate, a stripe
//! or a table is taken. No memory account is charged under a mutex of this crate, and
//! `Waits::stop` and every signal are made with none held.
#![forbid(unsafe_code)]
#![deny(clippy::indexing_slicing)]

pub mod commit;
pub mod error;
pub mod newest;
pub mod ops;
pub mod row_locks;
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
