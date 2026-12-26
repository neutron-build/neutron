//! One key's own states (C-T0 §2.1, with v7.8 §2.1's layers).

use std::sync::Arc;

use crate::Seq;

/// The row-lock modes that a layer can hold. The shared modes, KEY SHARE and SHARE, live in
/// the lock table alone (C-T0 §2.2), so a layer has no way to name them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Exclusive {
    /// `FOR NO KEY UPDATE`: an insert, or an update that changes no key column.
    NoKeyUpdate,
    /// `FOR UPDATE`: a delete, or an update that changes a key column.
    Update,
}

/// What a transaction has made of a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Data {
    /// A value.
    Write {
        /// Its bytes, shared by the lock-only layers above it.
        value: Arc<[u8]>,
        /// A key column differs from the newest committed version's. It is sticky.
        key_changed: bool,
    },
    /// No row any more.
    Delete {
        /// An update has moved the row to another primary key.
        moved: bool,
    },
    /// Nothing: the key is locked only.
    Absent,
}

/// The whole own state of a key from command `seq` on, until the next layer's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layer {
    /// The command it belongs to.
    pub seq: Seq,
    /// The command that wrote `data`; 0 for [`Data::Absent`].
    pub data_seq: Seq,
    /// The strongest exclusive mode held.
    pub lock: Exclusive,
    /// The key's own state.
    pub data: Data,
    /// `data` is the layer's below, taken over by a lock-only request: it is charged there.
    pub(super) copied: bool,
}

/// A change of a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change<'a> {
    /// An insert's or an update's new value.
    Write {
        /// The value.
        value: &'a [u8],
        /// A key column differs from the newest committed version's, which is live. False when
        /// there is none.
        key_changed: bool,
    },
    /// A delete.
    Delete {
        /// An update moves the row to another primary key.
        moved: bool,
    },
    /// `SELECT … FOR UPDATE` or `FOR NO KEY UPDATE`: it never replaces own data.
    Lock(Exclusive),
}

/// When a change is made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct At {
    /// The command whose layer it goes to.
    pub seq: Seq,
    /// The command that writes. It is below `seq` for an ON CONFLICT attempt, which has a
    /// number of its own (C-T0 §5.3.1), and `seq` otherwise.
    pub data_seq: Seq,
}

impl At {
    /// A change by command `seq`.
    pub fn command(seq: Seq) -> At {
        At { seq, data_seq: seq }
    }
}

/// The layer that `change` makes above or in place of `top`; `value` is the change's own.
pub(super) fn made(
    top: Option<&Layer>,
    at: At,
    change: Change<'_>,
    value: impl FnOnce(&[u8]) -> Arc<[u8]>,
) -> Layer {
    let (data, implied) = match change {
        Change::Write {
            value: v,
            key_changed,
        } => {
            // Sticky: a later write above one that is set, or above an own delete, is set too.
            // The top layer alone tells it, since every layer since then has kept it.
            let before = matches!(
                top.map(|layer| &layer.data),
                Some(
                    Data::Delete { .. }
                        | Data::Write {
                            key_changed: true,
                            ..
                        }
                )
            );
            let key_changed = key_changed || before;
            let lock = if key_changed {
                Exclusive::Update
            } else {
                Exclusive::NoKeyUpdate
            };
            (
                Data::Write {
                    value: value(v),
                    key_changed,
                },
                lock,
            )
        }
        Change::Delete { moved } => (Data::Delete { moved }, Exclusive::Update),
        Change::Lock(mode) => {
            let data = top.map_or(Data::Absent, |layer| layer.data.clone());
            return Layer {
                seq: at.seq.max(top.map_or(0, |layer| layer.seq)),
                data_seq: top.map_or(0, |layer| layer.data_seq),
                lock: mode.max(top.map_or(mode, |layer| layer.lock)),
                data,
                copied: true,
            };
        }
    };
    Layer {
        seq: at.seq.max(top.map_or(0, |layer| layer.seq)),
        data_seq: at.data_seq,
        lock: implied.max(top.map_or(implied, |layer| layer.lock)),
        data,
        copied: false,
    }
}
