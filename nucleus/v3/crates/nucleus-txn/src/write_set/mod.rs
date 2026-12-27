//! A transaction's private record of its own writes (C-T0 §2.1), in memory.
//!
//! For each tree and user key it holds a stack of [`Layer`]s, and beside them the key log, one
//! record for each layer pushed or changed.
//!
//! Invariants owned:
//! - **I-HALLOWEEN**: a statement that starts at `seq0` sees none of its own writes with
//!   `seq ≥ seq0` ([`WriteSet::get`], [`WriteSet::range`]).
//! - **I-KEY-SIZE** (docs/S-STORE.md §3.2): a key that no page can hold is refused here, with
//!   54000, and never reaches the apply, where it would stop the store.
//! - **A record always fits.** The WAL's own refusal of a record that is too long stops the
//!   store, so it must never come to that. [`WriteSet::record_len`] is the length of the
//!   transaction's `Commit` record, to the byte. The bytes that a change is charged hold its op
//!   as it is encoded, so `record_len ≤ bytes ≤ Limits::bytes ≤ Limits::record`.
//! - **M1, M3** (docs/R-1-memory.md §2.4): a change is charged before it is made. The charge
//!   holds what the set allocates, or a bound on it, and the bytes that the commit will
//!   serialise (§6.1), so the commit asks for no memory.
//! - **A refused change has changed nothing.**
//! - **An own read answers, or fails; never "nothing" for a layer it could not read**
//!   (I-WS-SPILL's "or an error", docs/C-T0-txn-protocol.md §11.2; card B-1c-A, C-10):
//!   [`WriteSet::get`] and [`WriteSet::range`] answer a `Result`, and [`Merge`] gives the first
//!   error of either side as its last item. `range` leaves out only what saw nothing, never
//!   an error (card B-1c-D). Both are always `Ok` until card B-1a-B reads spilled layers from
//!   a file.
//!
//! A transaction above [`Limits`] is a large one. Card B-1d builds those; until then the change
//! that would make one is refused with 0A000. Nothing spills here, and no layer is dropped that
//! no reader needs any more: both are card B-1a-B's.

mod layer;
mod merge;

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use nucleus_mem::{Account, List, Refused, Reservation};
use nucleus_store::page::{check_key_size, entry_key_len, k_max};
use nucleus_store::wal::{Op, RECORD_HEADER_LEN};

pub use layer::{At, Change, Data, Exclusive, Layer};
pub use merge::{Merge, Row};

use crate::{Seq, TreeId, TxnError};

/// What a small transaction may hold (C-T0 §2.1 "Small and large"; docs/R-1-memory.md §7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// The file's page size, which bounds a key.
    pub page_size: usize,
    /// `preapply_rows`: the most data layers.
    pub rows: usize,
    /// `preapply_bytes`: the most bytes of the write set, at most `record`.
    pub bytes: usize,
    /// The longest record of the WAL, `wal::max_record_len` of its segments.
    pub record: u64,
}

/// What a transaction has made of a key, as one of its statements sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Own<'a> {
    /// Its own value.
    Value(&'a [u8]),
    /// Its own delete.
    Deleted,
    /// Nothing, or a lock alone: the committed state counts.
    Nothing,
}

/// A key's layers, of which there is always one.
#[derive(Debug)]
struct Stack {
    top: Layer,
    /// Those below it, the oldest first.
    below: Vec<Layer>,
}

type Keys = BTreeMap<Arc<[u8]>, Stack>;

/// One record of the key log.
#[derive(Debug, Clone)]
struct Logged {
    /// The seq of the layer.
    seq: Seq,
    /// No record up to this one has a higher seq. A BEFORE trigger writes at a later seq than
    /// the statement that goes on after it (C-T0 §2.1), so `seq` itself may go back.
    most: Seq,
    tree: TreeId,
    key: Arc<[u8]>,
}

/// The counts and the allocator's own words of one shared slice, rounding included.
const SLICE: usize = 32;

/// The bytes of a B-tree node of the standard library with room for 11 items of `item` bytes.
const fn node(item: usize) -> usize {
    11 * item + 128
}

/// One item of a map: a node is at least 5 of 11 full but for the root, and an inner node
/// stands above 6 others or more.
const fn item(item: usize) -> usize {
    3 * item
}

const KEY: usize = item(size_of::<(Arc<[u8]>, Stack)>()) + SLICE;
const TREE: usize = item(size_of::<(TreeId, Keys)>()) + node(size_of::<(Arc<[u8]>, Stack)>());
const SET: usize = node(size_of::<(TreeId, Keys)>()) + RECORD_HEADER_LEN;
/// A layer below the top: the buffer is at most twice as large as it must be, and the old one is
/// there too while it moves.
const LAYER: usize = 3 * size_of::<Layer>();

/// The length of the op that logs `key` with `data` (S-STORE §12.3; the encoding is
/// `nucleus_store::wal::Op`'s), 0 when there is none.
fn op_len(key: &[u8], data: Written) -> usize {
    // The kind, the tree, the key's length, the flags and the before-image's presence.
    let common = 1 + 8 + 4 + key.len() + 1 + 1;
    match data {
        Written::Value(len) => common + 4 + len,
        Written::Delete => common,
        Written::Nothing => 0,
    }
}

/// As much of a [`Data`] or a [`Change`] as its costs depend on.
#[derive(Clone, Copy)]
enum Written {
    Value(usize),
    Delete,
    Nothing,
}

impl Written {
    fn of(data: &Data) -> Written {
        match data {
            Data::Write { value, .. } => Written::Value(value.len()),
            Data::Delete { .. } => Written::Delete,
            Data::Absent => Written::Nothing,
        }
    }

    fn by(change: Change<'_>) -> Written {
        match change {
            Change::Write { value, .. } => Written::Value(value.len()),
            Change::Delete { .. } => Written::Delete,
            Change::Lock(_) => Written::Nothing,
        }
    }

    /// The charge of data that a layer holds itself: the bytes, and the op that logs them.
    fn charge(self, key: &[u8]) -> usize {
        let value = match self {
            Written::Value(len) => SLICE + len,
            Written::Delete | Written::Nothing => 0,
        };
        value + op_len(key, self)
    }
}

impl Layer {
    /// The charge of its data, and whether it counts as a data layer.
    fn own(&self, key: &[u8]) -> (usize, usize) {
        match Written::of(&self.data) {
            _ if self.copied => (0, 0),
            Written::Nothing => (0, 0),
            data => (data.charge(key), 1),
        }
    }
}

impl Stack {
    /// The newest layer that a statement which starts at `seq0` sees.
    fn seen(&self, seq0: Seq) -> Own<'_> {
        let mut layers = std::iter::once(&self.top).chain(self.below.iter().rev());
        match layers
            .find(|layer| layer.seq < seq0)
            .map(|layer| &layer.data)
        {
            Some(Data::Write { value, .. }) => Own::Value(value),
            Some(Data::Delete { .. }) => Own::Deleted,
            Some(Data::Absent) | None => Own::Nothing,
        }
    }
}

/// The writes of one transaction.
#[derive(Debug)]
pub struct WriteSet {
    limits: Limits,
    trees: BTreeMap<TreeId, Keys>,
    log: List<Logged>,
    /// What is charged but for the log.
    held: Reservation,
    /// The data layers.
    rows: usize,
    /// The length of the record that commits the set.
    record: u64,
}

impl WriteSet {
    /// An empty set, charged to `account`, the transaction's own, whose cap is `ws_mem`.
    ///
    /// # Errors
    /// [`TxnError::Limits`] for a page size that no file has, for a record that is longer than
    /// its `u32` length can say or shorter than its header, and for `bytes` above `record`.
    pub fn new(limits: Limits, account: &Arc<dyn Account>) -> Result<WriteSet, TxnError> {
        if check_key_size(limits.page_size, b"").is_err() {
            return Err(TxnError::Limits("the page size"));
        }
        if !(RECORD_HEADER_LEN as u64..=u64::from(u32::MAX)).contains(&limits.record) {
            return Err(TxnError::Limits("the longest record"));
        }
        if limits.bytes as u64 > limits.record {
            return Err(TxnError::Limits("more bytes than one record holds"));
        }
        Ok(WriteSet {
            limits,
            trees: BTreeMap::new(),
            log: List::new(account),
            held: Reservation::new(account),
            rows: 0,
            record: RECORD_HEADER_LEN as u64,
        })
    }

    /// Change `key`: a new layer above its others, or the top one changed when that is not
    /// older than `at.seq`. The caller holds the key's lock and has made its checks.
    ///
    /// # Errors
    /// [`TxnError::KeyTooLong`], [`TxnError::WriteTooLong`], [`TxnError::Large`] and
    /// [`TxnError::OutOfMemory`], each with nothing changed.
    pub fn change(
        &mut self,
        tree: TreeId,
        key: &[u8],
        at: At,
        change: Change<'_>,
    ) -> Result<(), TxnError> {
        if check_key_size(self.limits.page_size, key).is_err() {
            let (len, max) = (entry_key_len(key), k_max(self.limits.page_size));
            return Err(TxnError::KeyTooLong { len, max });
        }
        let written = Written::by(change);
        let op = op_len(key, written) as u64;
        let (alone, max) = (RECORD_HEADER_LEN as u64 + op, self.limits.record);
        if alone > max {
            return Err(TxnError::WriteTooLong { len: alone, max });
        }

        // What there is, and what the change adds to it and takes from it.
        let new_set = self.trees.is_empty();
        let keys = self.trees.get_mut(&tree);
        let new_tree = keys.is_none();
        let one = (Bound::Included(key), Bound::Included(key));
        let stack = keys.and_then(|keys| keys.range_mut::<[u8], _>(one).next());
        let data = matches!(change, Change::Write { .. } | Change::Delete { .. });
        let mut more = written.charge(key);
        let (mut less, mut rows, mut record) = (0, self.rows, self.record);
        let push = match &stack {
            Some((_, stack)) => {
                let push = stack.top.seq < at.seq;
                if push {
                    more += LAYER;
                } else if data {
                    let (charge, row) = stack.top.own(key);
                    less = charge;
                    rows -= row;
                }
                if data {
                    record -= op_len(key, Written::of(&stack.top.data)) as u64;
                }
                push
            }
            None => {
                more += KEY + key.len();
                more += if new_tree { TREE } else { 0 };
                more += if new_set { SET } else { 0 };
                false
            }
        };
        record += op;
        rows += usize::from(data);
        let logged = (self.log.len() + 1) * size_of::<Logged>();
        let bytes = self.held.bytes() - less + more + logged;
        if rows > self.limits.rows || bytes > self.limits.bytes {
            return Err(TxnError::Large);
        }

        // Charged and with room for all of it, before the first change.
        self.log.room(1)?;
        self.held.grow(more)?;
        let shared = |value: &[u8]| -> Arc<[u8]> { Arc::from(value) };
        let (seq, key) = match stack {
            Some((key, stack)) => {
                if push && let Err(refused) = room_below(&mut stack.below) {
                    self.held.shrink(more);
                    return Err(refused.into());
                }
                let mut layer = layer::made(Some(&stack.top), at, change, shared);
                if push {
                    std::mem::swap(&mut stack.top, &mut layer);
                    stack.below.push(layer);
                } else if data {
                    stack.top = layer;
                } else {
                    stack.top.lock = layer.lock;
                }
                (stack.top.seq, Arc::clone(key))
            }
            None => {
                let key: Arc<[u8]> = Arc::from(key);
                let top = layer::made(None, at, change, shared);
                let (seq, below) = (top.seq, Vec::new());
                let keys = self.trees.entry(tree).or_default();
                keys.insert(Arc::clone(&key), Stack { top, below });
                (seq, key)
            }
        };
        let most = self.log.last().map_or(seq, |last| last.most.max(seq));
        self.log.push(Logged {
            seq,
            most,
            tree,
            key,
        })?;
        self.held.shrink(less);
        self.rows = rows;
        self.record = record;
        Ok(())
    }

    /// Take back every change of a command from `s` on (C-T0 §5.5, step 1): each key's layers
    /// are as they were before it.
    pub fn rollback_to(&mut self, s: Seq) {
        // Every record behind the first with `most ≥ s` has it too. Those of older layers stay,
        // in their order; their `most` may stay too high, which only makes a later rollback look
        // at more of them than it must.
        let start = self.log.partition_point(|logged| logged.most < s);
        let tail = self.log.get_mut(start..).unwrap_or_default();
        let mut kept = 0;
        for at in 0..tail.len() {
            if tail.get(at).is_some_and(|logged| logged.seq < s) {
                tail.swap(kept, at);
                kept += 1;
            }
        }
        for logged in tail.iter().skip(kept) {
            let Some(keys) = self.trees.get_mut(&logged.tree) else {
                continue;
            };
            let Some(stack) = keys.get_mut(&logged.key) else {
                continue;
            };
            // Each layer has a record of its own at least, so one for each record is all.
            if stack.top.seq < s {
                continue;
            }
            let key = &*logged.key;
            let (mut less, row) = stack.top.own(key);
            self.rows -= row;
            self.record -= op_len(key, Written::of(&stack.top.data)) as u64;
            let below = stack.below.pop();
            let empty = below.is_none();
            if let Some(layer) = below {
                less += LAYER;
                self.record += op_len(key, Written::of(&layer.data)) as u64;
                stack.top = layer;
            }
            if stack.below.capacity() > 2 * stack.below.len() {
                stack.below.shrink_to_fit();
            }
            if empty {
                less += KEY + key.len();
                keys.remove(key);
                if keys.is_empty() {
                    less += TREE;
                    self.trees.remove(&logged.tree);
                }
                if self.trees.is_empty() {
                    less += SET;
                    self.trees = BTreeMap::new();
                }
            }
            self.held.shrink(less);
        }
        self.log.truncate(start + kept);
    }

    /// What a statement that starts at `seq0` sees of `key`.
    ///
    /// # Errors
    /// Nothing today: the answer is always `Ok` (card B-1c-A, C-10). Card B-1a-B reads the
    /// layers it spilled from a file, and a read that fails comes out here, never as "nothing".
    pub fn get(&self, tree: TreeId, key: &[u8], seq0: Seq) -> Result<Own<'_>, TxnError> {
        Ok(self
            .stack(tree, key)
            .map_or(Own::Nothing, |stack| stack.seen(seq0)))
    }

    /// What such a statement sees of the keys in a range, ascending. A key of which it sees
    /// nothing is left out, a delete is not: [`Merge`] needs it. A scan that is made in parts
    /// goes on behind its last key; what was written meanwhile has `seq ≥ seq0`. Each item may
    /// fail, as [`WriteSet::get`] may: today none does. An error is left in its place
    /// (`saw_nothing`, the filter).
    pub fn range<'a>(
        &'a self,
        tree: TreeId,
        range: (Bound<&[u8]>, Bound<&[u8]>),
        seq0: Seq,
    ) -> impl Iterator<Item = Result<(&'a [u8], Own<'a>), TxnError>> + use<'a> {
        // The map's own range panics where a scan's bounds have crossed.
        let some = match range {
            (Bound::Excluded(low), Bound::Excluded(high)) => low < high,
            (Bound::Included(low) | Bound::Excluded(low), Bound::Included(high))
            | (Bound::Included(low), Bound::Excluded(high)) => low <= high,
            (Bound::Unbounded, _) | (_, Bound::Unbounded) => true,
        };
        let keys = self.trees.get(&tree).filter(|_| some);
        let stacks = keys.map(|keys| keys.range::<[u8], _>(range));
        let seen = stacks.into_iter().flatten();
        seen.map(move |(key, stack)| Ok((&**key, stack.seen(seq0))))
            .filter(|own| !saw_nothing(own))
    }

    /// The key's layers, the oldest first.
    pub fn layers(&self, tree: TreeId, key: &[u8]) -> impl DoubleEndedIterator<Item = &Layer> {
        let stack = self.stack(tree, key).into_iter();
        stack.flat_map(|stack| stack.below.iter().chain(std::iter::once(&stack.top)))
    }

    /// The ops that commit the set (C-T0 §3.1 step 1): the top layers that have data, by tree
    /// and key, ascending.
    pub fn ops(&self) -> impl Iterator<Item = Op<'_>> {
        let keys = self.trees.iter().flat_map(|(tree, keys)| {
            keys.iter()
                .map(move |(key, stack)| (*tree, &**key, &stack.top.data))
        });
        keys.filter_map(|(tree_id, key, data)| match data {
            Data::Write { value, key_changed } => Some(Op::Put {
                tree_id,
                key,
                key_changed: *key_changed,
                value,
                before: None,
            }),
            Data::Delete { moved } => Some(Op::Delete {
                tree_id,
                key,
                moved: *moved,
                revert: false,
                before: None,
            }),
            Data::Absent => None,
        })
    }

    /// The length of the `Commit` record of [`WriteSet::ops`], its header included.
    pub fn record_len(&self) -> u64 {
        self.record
    }

    /// The data layers, those below the top included.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// The bytes it counts by [`Limits::bytes`].
    pub fn bytes(&self) -> usize {
        self.held.bytes() + self.log.len() * size_of::<Logged>()
    }

    fn stack(&self, tree: TreeId, key: &[u8]) -> Option<&Stack> {
        self.trees.get(&tree)?.get(key)
    }
}

/// What [`WriteSet::range`] leaves out: an own read that saw nothing. Its errors stay, each
/// in its place (card B-1c-D, F2; I-WS-SPILL's "or an error", docs/C-T0-txn-protocol.md
/// §11.2): a scan meets the first one at the key where it is, and never misses an own row
/// in silence (mutant RANGE-DROPS-ERR).
fn saw_nothing(own: &Result<(&[u8], Own<'_>), TxnError>) -> bool {
    matches!(own, Ok((_, Own::Nothing)))
}

/// Room for one more layer below the top.
fn room_below(below: &mut Vec<Layer>) -> Result<(), Refused> {
    if below.len() < below.capacity() {
        return Ok(());
    }
    let more = below.len().max(1);
    let wanted = (below.len() + more) * size_of::<Layer>();
    below
        .try_reserve_exact(more)
        .map_err(|_| Refused { wanted })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use nucleus_mem::Capped;

    use super::*;

    /// The charge of a layer below the top is a bound on what its buffer takes, whichever way the
    /// stack came to its height.
    #[test]
    fn a_stacks_buffer_is_within_its_charge() {
        let account: Arc<dyn Account> = Capped::new(usize::MAX, None);
        let limits = Limits {
            page_size: 8192,
            rows: 1000,
            bytes: 1 << 20,
            record: 1 << 20,
        };
        let mut set = WriteSet::new(limits, &account).unwrap();
        for to in [1, 2, 3, 40, 7, 500, 499, 3, 9, 2] {
            set.rollback_to(to);
            let first = set.layers(1, b"k").count() as Seq + 1;
            for seq in first..=to {
                let change = Change::Lock(Exclusive::Update);
                set.change(1, b"k", At::command(seq), change).unwrap();
            }
            let below = &set.stack(1, b"k").unwrap().below;
            assert!(below.capacity() <= 2 * below.len(), "{to}");
        }
    }

    /// `range`'s filter leaves out what saw nothing and keeps an error where it was (card
    /// B-1c-D, F2; mutant RANGE-DROPS-ERR). No item is an `Err` today, so the filter is fed
    /// by hand, as `range` gives it.
    #[test]
    fn a_range_keeps_an_error_in_its_place() {
        let said = |key: &'static [u8], own: Own<'static>| Ok::<_, TxnError>((key, own));
        let items = [
            said(b"a", Own::Value(b"1")),
            Err(TxnError::Limits("the test's own")),
            said(b"c", Own::Nothing),
            said(b"d", Own::Deleted),
        ];
        let kept: Vec<_> = items.into_iter().filter(|own| !saw_nothing(own)).collect();
        assert_eq!(
            kept,
            [
                said(b"a", Own::Value(b"1")),
                Err(TxnError::Limits("the test's own")),
                said(b"d", Own::Deleted),
            ]
        );
    }
}
