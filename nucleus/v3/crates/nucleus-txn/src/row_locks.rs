//! The table of row locks (card B-1b-A): for each key of a tree, who holds it, in which of the
//! four modes, and the seq at which each mode and the data flag was first held. C-T0 §2.2 "Lock
//! table", §5.1 "Undo-acquire", §5.5 step 3 and §6.1 "Modes, conflicts, release" are its text.
//!
//! Card B-1b-B puts the runs of an escalation beside a tree's keys, B-2a the relation and advisory
//! locks, B-2c the look for data holders, and B-1c-C the operations' own rules.

use crate::write_set::{Change, Exclusive};

#[cfg(test)]
mod tests;

/// A row-lock mode: PostgreSQL's four, weakest first (C-T0 §6.1 "Row-lock modes"). A mode's
/// number is its bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum RowMode {
    /// `FOR KEY SHARE`: what a foreign key takes on the row it refers to.
    KeyShare = 1,
    /// `FOR SHARE`.
    Share = 2,
    /// `FOR NO KEY UPDATE`: a write that changes no key column.
    NoKeyUpdate = 4,
    /// `FOR UPDATE`: a delete, or a write that changes a key column.
    Update = 8,
}

impl From<Exclusive> for RowMode {
    fn from(mode: Exclusive) -> RowMode {
        match mode {
            Exclusive::NoKeyUpdate => RowMode::NoKeyUpdate,
            Exclusive::Update => RowMode::Update,
        }
    }
}

impl RowMode {
    /// The mode that a change of the write set asks for (C-T0 §6.1 "The requested mode of each
    /// operation"): a write that changes no key column takes NO KEY UPDATE, any other write and a
    /// delete take UPDATE, and a lock takes its own.
    pub fn of(change: &Change<'_>) -> RowMode {
        match change {
            Change::Write { key_changed, .. } => {
                if *key_changed {
                    RowMode::Update
                } else {
                    RowMode::NoKeyUpdate
                }
            }
            Change::Delete { .. } => RowMode::Update,
            Change::Lock(mode) => (*mode).into(),
        }
    }

    /// The modes it conflicts with, one bit each (C-T0 §6.1 "The conflicts are symmetric"): KEY
    /// SHARE with UPDATE; SHARE with NO KEY UPDATE and UPDATE; NO KEY UPDATE with SHARE, NO KEY
    /// UPDATE and UPDATE; UPDATE with all four. A transaction's own modes never conflict with
    /// each other, so whoever asks leaves its own entry out.
    pub fn against(self) -> u8 {
        match self {
            RowMode::KeyShare => RowMode::Update as u8,
            RowMode::Share => RowMode::NoKeyUpdate as u8 | RowMode::Update as u8,
            RowMode::NoKeyUpdate => {
                RowMode::Share as u8 | RowMode::NoKeyUpdate as u8 | RowMode::Update as u8
            }
            RowMode::Update => {
                RowMode::KeyShare as u8
                    | RowMode::Share as u8
                    | RowMode::NoKeyUpdate as u8
                    | RowMode::Update as u8
            }
        }
    }
}
