//! The reads of a transaction (card B-1c-C): [`Txn::get`] and [`Txn::scan`], the committed half
//! of C-T0 §4 and S-STORE §8.1 and §8.3, with the write set's own half in front of it.
//!
//! # Invariants owned here
//!
//! - **I-HALLOWEEN** (C-T0 §2.1, §4 step 1; rule 4): an own read takes the statement's `seq` as
//!   its upper end, never the newest number: a statement sees neither its own writes nor a
//!   later statement's (mutant OWN-WRITES-SEEN; `t_history`).
//! - **I-SEEK and I-SCAN** (S-STORE §8.1, §8.3): one descent to `seek(k, S)`; an entry of
//!   another key is no version of `k`; a tombstone is absent; a chain is read whole. A scan's
//!   bounds are compared on the decoded user key (`a` and `a\0` are two keys, and the empty key
//!   is one), a version above `S` is skipped by a seek to the next older one and does not end
//!   its key's group (rule 7), and the scan goes on at `upper(k)` (mutants SCAN-HI-INCL,
//!   SCAN-ABOVE-S, SCAN-SKIPS-GROUP; `t_history`).
//! - **A scan that is broken off goes on at `Excluded(last)`** (rule 6; K-4: the caller writes
//!   between two calls and nothing is borrowed meanwhile): the next call gives the rows behind
//!   the last one it gave, from the write set and from the store alike (mutant
//!   SCAN-RESUMES-AT, which never ends; `t_history`, by its cap). At the end a further call
//!   gives no row.
//! - **Cancellation** (C-T0 §6.3): the scan looks at the cancel flag before each step into the
//!   store, so that a cancel set inside its callback ends it (mutant CANCEL-UNSEEN; `t_cancel`).
//! - **Errors of reads** (S-STORE §9.2 "Client reads never poison"; card B-1c-E, E-2): a read's
//!   own error is [`TxnError::Read`] with its class, XX001 usually, and the store goes on; the
//!   poison's error if the store has stopped. A tree that is not there and a provisional entry
//!   are XX001. Through [`Txn::ending`] each ends the transaction (K-1).

use std::ops::{Bound, ControlFlow};

use nucleus_env::Env;
use nucleus_store::btree::{EntryPair, LiveTree, Rooted, Tree};
use nucleus_store::entry::{ValueView, decode_key, decode_value, prefix, seek, upper};
use nucleus_store::sync::Primitives;

use super::Statement;
use crate::commit::{Txn, Txns};
use crate::newest::{not_there, provisional};
use crate::wait::Session;
use crate::write_set::{Merge, Own, Row};
use crate::{TreeId, TxnError};

/// Where a scan stands (K-4): its tree, its bounds on user keys, and whether it is over. The
/// caller keeps it between two calls of [`Txn::scan`] and may write between them; nothing of
/// the store is borrowed meanwhile. Its next call goes on behind the last row it gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scan {
    tree: TreeId,
    from: Bound<Vec<u8>>,
    to: Bound<Vec<u8>>,
    /// The scan has given every row of its range: a further call gives none.
    over: bool,
}

impl Scan {
    /// A scan of `tree` over the user keys from `from` to `to`, ascending.
    pub fn new(tree: TreeId, from: Bound<&[u8]>, to: Bound<&[u8]>) -> Scan {
        Scan {
            tree,
            from: from.map(<[u8]>::to_vec),
            to: to.map(<[u8]>::to_vec),
            over: false,
        }
    }

    /// Where the committed rows start: S-STORE §8.3's table, by the user key's own bytes.
    fn start(&self) -> Vec<u8> {
        match &self.from {
            Bound::Unbounded => Vec::new(),
            Bound::Included(k) => prefix(k),
            Bound::Excluded(k) => upper(k),
        }
    }

}

impl<E, P> Txns<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    /// The handle on `tree` for a read (S-STORE §6.8): XX001 if the tree is not there.
    pub(super) fn handle(&self, tree: TreeId) -> Result<Tree<P>, TxnError> {
        self.store()
            .directory
            .tree(tree)
            .map_err(|e| self.read_failed(e))?
            .ok_or_else(|| self.read_failed(not_there(tree)))
    }

    /// The first entry of `tree` at or after `from`, with its value (S-STORE §6.6): one
    /// descent. `None` at the end of the tree.
    pub(super) fn next_entry(
        &self,
        tree: &Tree<P>,
        from: &[u8],
    ) -> Result<Option<EntryPair>, TxnError> {
        match LiveTree::new(&self.store().pool, tree).seek_ge(from) {
            Ok(Rooted::Live(found)) => Ok(found),
            // A tree that is `dropping` is not there for a reader whose snapshot names it
            // (card A-7b-N): a state this build cannot be in, and silence would hide it.
            Ok(Rooted::Gone) => Err(self.read_failed(not_there(tree.id()))),
            Err(e) => Err(self.read_failed(e)),
        }
    }

    /// What an entry holds, read whole: a chain's value (S-STORE §6.7), or the inline body.
    fn whole(&self, tree: &Tree<P>, value: &[u8], view: &ValueView<'_>) -> Result<Vec<u8>, TxnError> {
        if view.holds_chain() {
            LiveTree::new(&self.store().pool, tree)
                .read_chain(value)
                .map_err(|e| self.read_failed(e))
        } else {
            Ok(view.body.to_vec())
        }
    }

    /// The version of `key` in `tree` at `s` (S-STORE §8.1, I-SEEK): one descent to
    /// `seek(key, s)`; an entry that does not start with `prefix(key)` is another key's, so
    /// there is no version; a tombstone is absent; a value is read whole. A provisional entry
    /// at `S < u64::MAX` is never landed on by the seek, since it sorts first in its group, and
    /// one met here is XX001 (card B-1c-E, E-3).
    fn version_at(
        &self,
        tree: TreeId,
        key: &[u8],
        s: u64,
    ) -> Result<Option<Vec<u8>>, TxnError> {
        let found = self.handle(tree)?;
        let Some((entry, value)) = self.next_entry(&found, &seek(key, s))? else {
            return Ok(None);
        };
        if !entry.starts_with(&prefix(key)) {
            return Ok(None);
        }
        let view = decode_value(&value).map_err(|e| self.read_failed(e))?;
        if view.is_provisional() {
            return Err(self.read_failed(provisional(tree, key)));
        }
        if view.is_tombstone() {
            return Ok(None);
        }
        Ok(Some(self.whole(&found, &value, &view)?))
    }
}

/// A row as a scan gives it: the user key and its value, read whole.
type Given = (Vec<u8>, Vec<u8>);

/// The committed rows of one range at `s`, ascending by user key (S-STORE §8.3): the newest
/// version at or below `s` of each key, left out if it is a tombstone. One descent per row, and
/// one more for each key whose newest version lies above `s`.
struct Committed<'a, E: Env + Send + Sync + 'static, P: Primitives>
where
    E::File: Send + Sync,
{
    txns: &'a Txns<E, P>,
    session: &'a Session<E, P>,
    tree: &'a Tree<P>,
    /// Where the next descent starts.
    at: Vec<u8>,
    to: &'a Bound<Vec<u8>>,
    s: u64,
    over: bool,
}

impl<E: Env + Send + Sync + 'static, P: Primitives> Committed<'_, E, P>
where
    E::File: Send + Sync,
{
    /// The next row, or `None` at the end of the range.
    fn step(&mut self) -> Result<Option<Given>, TxnError> {
        loop {
            // The cancel flag is looked at before each step into the store: a scan is long,
            // and a cancel set inside its callback ends it here (C-T0 §6.3).
            self.session.check_cancelled()?;
            let Some((entry, value)) = self.txns.next_entry(self.tree, &self.at)? else {
                return Ok(None);
            };
            let (key, ts) = decode_key(&entry).map_err(|e| self.txns.read_failed(e))?;
            // The bounds are on the decoded user key (rule 6).
            if self.past(&key) {
                return Ok(None);
            }
            if ts > self.s {
                // Rule 7: a version above `s` does not end the key's group. The seek lands on
                // the newest version at or below `s`, or past the group if there is none.
                self.at = seek(&key, self.s);
                continue;
            }
            // Past this key's group, whatever it holds above `s`.
            self.at = upper(&key);
            let view = decode_value(&value).map_err(|e| self.txns.read_failed(e))?;
            if view.is_provisional() {
                return Err(self.txns.read_failed(provisional(self.tree.id(), &key)));
            }
            if view.is_tombstone() {
                continue;
            }
            let whole = self.txns.whole(self.tree, &value, &view)?;
            return Ok(Some((key, whole)));
        }
    }

    /// Whether the user key `key` lies past the range's end.
    fn past(&self, key: &[u8]) -> bool {
        match self.to {
            Bound::Unbounded => false,
            Bound::Included(to) => key > &to[..],
            Bound::Excluded(to) => key >= &to[..],
        }
    }
}

impl<E: Env + Send + Sync + 'static, P: Primitives> Iterator for Committed<'_, E, P>
where
    E::File: Send + Sync,
{
    type Item = Result<Given, TxnError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.over {
            return None;
        }
        let row = self.step().transpose();
        self.over = !matches!(row, Some(Ok(_)));
        row
    }
}

impl<E, P> Txn<'_, E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    /// Read `key` of `tree` as the statement sees it (C-T0 §4): the transaction's own value or
    /// own delete, by the layers below the statement's `seq` (I-HALLOWEEN); else the committed
    /// version at the statement's snapshot, `None` if there is none.
    ///
    /// # Errors
    ///
    /// [`TxnError::Failed`] (25P02) after an error ended the transaction; a cancel (57014);
    /// [`TxnError::Stopped`] (XX000) for a statement of another transaction, and for a store
    /// that has stopped. [`TxnError::Read`] (XX001 usually): the key's leaf fails a check, the
    /// entry does not decode, a provisional entry is met, or the tree is not there; the store
    /// goes on. Each ends the transaction.
    pub fn get(
        &mut self,
        st: &Statement<E, P>,
        tree: TreeId,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, TxnError> {
        let r = self.read(st, tree, key);
        self.ending(r)
    }

    fn read(
        &self,
        st: &Statement<E, P>,
        tree: TreeId,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, TxnError> {
        self.may(Some(st))?;
        // Rule 4: the statement's own `seq` is the upper end, never the newest number.
        match self.writes.get(tree, key, st.seq())? {
            Own::Value(value) => Ok(Some(value.to_vec())),
            Own::Deleted => Ok(None),
            Own::Nothing => self.txns.version_at(tree, key, st.snapshot()),
        }
    }

    /// Give the rows of `scan`'s range to `each`, in key order, until `each` breaks (K-4): the
    /// transaction's own values over the committed rows at the statement's snapshot, its own
    /// deletes taking their rows away (C-T0 §2.1 "Own reads", §4). `Ok(true)`: `each` broke,
    /// and there may be more; the next call with the same `scan` goes on behind the last row it
    /// gave. `Ok(false)`: the range is at its end, and a further call gives no row. The callback
    /// runs under no latch and borrows nothing: the caller may write between two calls.
    ///
    /// # Errors
    ///
    /// As [`Txn::get`]. A cancel set inside the callback ends the scan at its next step.
    pub fn scan(
        &mut self,
        st: &Statement<E, P>,
        scan: &mut Scan,
        each: impl FnMut(&[u8], &[u8]) -> ControlFlow<()>,
    ) -> Result<bool, TxnError> {
        let r = self.rows(st, scan, each);
        self.ending(r)
    }

    fn rows(
        &self,
        st: &Statement<E, P>,
        scan: &mut Scan,
        mut each: impl FnMut(&[u8], &[u8]) -> ControlFlow<()>,
    ) -> Result<bool, TxnError> {
        self.may(Some(st))?;
        if scan.over {
            return Ok(false);
        }
        let found = self.txns.handle(scan.tree)?;
        let bounds = (
            scan.from.as_ref().map(|k| &**k),
            scan.to.as_ref().map(|k| &**k),
        );
        let own = self.writes.range(scan.tree, bounds, st.seq());
        let committed = Committed {
            txns: &self.txns,
            session: &*self.session,
            tree: &found,
            at: scan.start(),
            to: &scan.to,
            s: st.snapshot(),
            over: false,
        };
        let (mut last, mut more) = (None, false);
        for row in Merge::new(own, committed) {
            let (key, flow) = match row? {
                Row::Own(key, value) => (key.to_vec(), each(key, value)),
                Row::Committed(key, value) => {
                    let flow = each(&key, &value);
                    (key, flow)
                }
            };
            last = Some(key);
            if flow.is_break() {
                more = true;
                break;
            }
        }
        if let Some(last) = last.filter(|_| more) {
            // Rule 6: behind the last row, not at it, on both sides alike.
            scan.from = Bound::Excluded(last);
        } else if !more {
            scan.over = true;
        }
        Ok(more)
    }
}
