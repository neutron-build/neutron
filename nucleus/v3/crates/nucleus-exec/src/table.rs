//! Rows found by the hash of their keys: a hash join's one side, and the groups of GROUP BY,
//! DISTINCT and the set operations.
//!
//! Invariants owned:
//! - **T1, the rows are the store's**: the table holds the [`RowStore`] that it finds rows in,
//!   and adds to both or to none. A refusal of memory leaves it as it was, so an operator spills
//!   what it has, or gives the refusal on and is given the batch again in halves. After any
//!   other error (a cancel) it refuses to be used until [`HashTable::clear`].
//! - **T2, one chain for each key**: rows with the same keys hang on one of them, and the chain
//!   of a hash has only that one. So a key that a million rows share costs who looks for it, or
//!   for another key, one comparison and not a million. Keys that were made to have one hash
//!   are walked one after the other, as in PG 17, and the walk looks at the cancel.
//! - **T3, NULL**: a grouping puts NULLs together, and `=` finds none ([`Nulls`]).
//! - **T4, the order** of what is found hangs on the rows alone and not on the batches they came
//!   in: groups are numbered as they first came, and a key's rows come the newest first, as they
//!   do out of 17.11's hash table while that is one batch.
//!
//! It takes the lowest bits of the hash. Who parts rows by hash, to spill them, takes the
//! highest, or each part's table would use a part of its places only.

use std::borrow::Borrow;
use std::ops::Range;
use std::sync::Arc;

use crate::batch::Batch;
use crate::context::Context;
use crate::error::ExecError;
use crate::keys::{Keys, Side};
use crate::memory::{Account, List};
use crate::rows::RowStore;
use crate::vector::Vector;

/// What a NULL key is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Nulls {
    /// A value like another: for GROUP BY, DISTINCT and the set operations.
    Same,
    /// The same as nothing: for `=` in a join. A row that has one is kept, for a join that shows
    /// the rows without a partner, and is never found. A join that does not show them leaves
    /// them out before it adds them, as PG 17 does ([`Keys::has_null`]).
    Never,
}

/// No row.
const NONE: u32 = u32::MAX;

/// The least places for hashes.
const LEAST: usize = 16;

/// How many steps along a chain go by between two looks at the cancel.
const STEPS: usize = 1024;

/// What the table has of each row of the store, by the row's number.
#[derive(Debug, Clone, Copy)]
struct Entry {
    hash: u64,
    /// The next key in the chain, when this row is the one that its key's rows hang on.
    next: u32,
    /// The row with the same key that came before.
    same: u32,
}

/// Rows, and where those of a key are.
#[derive(Debug)]
pub struct HashTable {
    account: Arc<dyn Account>,
    keys: Keys,
    /// Which of the store's columns the keys are.
    at: List<usize>,
    nulls: Nulls,
    rows: RowStore,
    /// One for each row of the store.
    entries: List<Entry>,
    /// The first key of each chain: a power of two of them, or none yet.
    heads: List<u32>,
    /// How many keys hang in the chains.
    chained: usize,
    /// The hashes of the rows in hand.
    hashes: List<u64>,
    /// An error came in the middle of a change.
    torn: bool,
}

impl HashTable {
    /// A table for the rows of `rows`, which has none yet, by the keys in its columns `at`.
    pub fn new(
        rows: RowStore,
        keys: Keys,
        at: List<usize>,
        nulls: Nulls,
        account: &Arc<dyn Account>,
    ) -> Result<HashTable, ExecError> {
        if !rows.is_empty() {
            return Err(ExecError::Internal("a hash table of rows it did not add"));
        }
        Ok(HashTable {
            account: Arc::clone(account),
            keys,
            at,
            nulls,
            rows,
            entries: List::new(account),
            heads: List::new(account),
            chained: 0,
            hashes: List::new(account),
            torn: false,
        })
    }

    /// The rows, by their numbers.
    pub fn rows(&self) -> &RowStore {
        &self.rows
    }

    /// Add a batch's rows, whatever their keys, and give the numbers they have in the store: a
    /// join's side.
    pub fn add(&mut self, cx: &Context, batch: &Batch) -> Result<Range<usize>, ExecError> {
        self.ready()?;
        let rows = batch.rows().map(usize::from);
        self.hash(batch.columns(), rows.clone())?;
        self.grow(rows.len())?;
        self.room(rows.len())?;
        let added = self.rows.add(batch)?;
        // From here on nothing asks for memory.
        self.torn = true;
        for (n, row) in added.clone().enumerate() {
            let hash = self.hashes[n];
            let of = Side {
                columns: self.rows.columns(),
                at: &self.at,
            };
            if self.nulls == Nulls::Never && self.keys.has_null(of, row)? {
                self.entry(hash)?;
                continue;
            }
            let (before, found) = self.walk(cx, of, row, hash)?;
            let new = self.entry(hash)?;
            if found == NONE {
                self.chain(new);
            } else {
                // The new row takes the old one's place, which hangs on it from now on.
                let old = &mut self.entries[found as usize];
                let next = std::mem::replace(&mut old.next, NONE);
                self.entries[new as usize].next = next;
                self.entries[new as usize].same = found;
                self.link(before, hash, new);
            }
        }
        self.torn = false;
        Ok(added)
    }

    /// The group of each of these rows, in `into` after what that held is dropped: the number of
    /// the store's row with its keys, which is added when there is none. `columns` has one for
    /// each of the store's. A group's other columns are those of the first row that came.
    pub fn group<V, R>(
        &mut self,
        cx: &Context,
        columns: &[V],
        rows: R,
        into: &mut List<usize>,
    ) -> Result<(), ExecError>
    where
        V: Borrow<Vector>,
        R: ExactSizeIterator<Item = usize> + Clone,
    {
        self.ready()?;
        if self.nulls == Nulls::Never {
            return Err(ExecError::Internal("groups in the hash table of a join"));
        }
        into.truncate(0);
        into.room(rows.len())?;
        self.hash(columns, rows.clone())?;
        self.grow(rows.len())?;
        let first = self.rows.len();
        self.torn = true;
        let done = rows.enumerate().try_for_each(|(n, row)| {
            let hash = self.hashes[n];
            let side = Side {
                columns,
                at: &self.at,
            };
            let (_, found) = self.walk(cx, side, row, hash)?;
            if found != NONE {
                return into.push(found as usize);
            }
            self.room(1)?;
            self.rows.add_rows(columns, std::iter::once(row))?;
            let new = self.entry(hash)?;
            self.chain(new);
            into.push(new as usize)
        });
        if matches!(done, Err(ExecError::OutOfMemory { .. })) {
            self.truncate(first);
        }
        self.torn = !matches!(done, Ok(()) | Err(ExecError::OutOfMemory { .. }));
        done
    }

    /// The newest row with the keys of each of these rows of another side, in `into` after what
    /// that held is dropped; [`HashTable::older`] has the others.
    pub fn find<V, R>(
        &mut self,
        cx: &Context,
        side: Side<'_, V>,
        rows: R,
        into: &mut List<Option<usize>>,
    ) -> Result<(), ExecError>
    where
        V: Borrow<Vector>,
        R: ExactSizeIterator<Item = usize> + Clone,
    {
        self.ready()?;
        into.truncate(0);
        into.room(rows.len())?;
        self.keys.hash(side, rows.clone(), &mut self.hashes)?;
        for (n, row) in rows.enumerate() {
            // With `Nulls::Never` no row with a NULL is in a chain.
            let (_, found) = self.walk(cx, side, row, self.hashes[n])?;
            into.push((found != NONE).then_some(found as usize))?;
        }
        Ok(())
    }

    /// The row with the same keys as this row of the store that was added before it.
    #[inline]
    pub fn older(&self, row: usize) -> Option<usize> {
        let same = self.entries.get(row).map_or(NONE, |entry| entry.same);
        (same != NONE).then_some(same as usize)
    }

    /// Drop the rows from `len` on, as if they had never come: for an aggregation that has no
    /// memory for what it keeps of its newest groups. The buffers stay, and their charge.
    pub fn truncate(&mut self, len: usize) {
        for row in (len..self.entries.len()).rev() {
            self.forget(row);
        }
        self.entries.truncate(len);
        self.rows.truncate(len);
    }

    /// Drop every row, whatever happened. The buffers stay, and their charge.
    pub fn clear(&mut self) {
        self.heads.fill(NONE);
        self.entries.truncate(0);
        self.rows.truncate(0);
        self.chained = 0;
        self.torn = false;
    }

    fn ready(&self) -> Result<(), ExecError> {
        if self.torn {
            return Err(ExecError::Internal("a hash table after an error in it"));
        }
        Ok(())
    }

    fn hash<V, R>(&mut self, columns: &[V], rows: R) -> Result<(), ExecError>
    where
        V: Borrow<Vector>,
        R: ExactSizeIterator<Item = usize> + Clone,
    {
        let side = Side {
            columns,
            at: &self.at,
        };
        self.keys.hash(side, rows, &mut self.hashes)
    }

    /// Room for so many rows more, whose numbers have to be less than [`NONE`].
    fn room(&mut self, more: usize) -> Result<(), ExecError> {
        let len = self.entries.len().saturating_add(more);
        if len > NONE as usize {
            return Err(ExecError::OutOfMemory { wanted: more });
        }
        self.entries.room(more)
    }

    /// The entry of the store's next row, in no chain.
    fn entry(&mut self, hash: u64) -> Result<u32, ExecError> {
        let row = u32::try_from(self.entries.len());
        let row = row.map_err(|_| ExecError::Internal("a hash table without room for its row"))?;
        self.entries.push(Entry {
            hash,
            next: NONE,
            same: NONE,
        })?;
        Ok(row)
    }

    /// A place for each key, if so many more come, so that a chain has about one. When only that
    /// is refused, the chains get longer: the rows matter more.
    fn grow(&mut self, more: usize) -> Result<(), ExecError> {
        let wanted = self.chained.saturating_add(more).max(LEAST);
        if wanted <= self.heads.len() {
            return Ok(());
        }
        let places = wanted.checked_next_power_of_two().unwrap_or(usize::MAX);
        let mut heads = match List::of(std::iter::repeat_n(NONE, places), &self.account) {
            Ok(heads) => heads,
            Err(ExecError::OutOfMemory { .. }) if !self.heads.is_empty() => return Ok(()),
            Err(error) => return Err(error),
        };
        for head in self.heads.iter() {
            let mut row = *head;
            while row != NONE {
                let entry = &mut self.entries[row as usize];
                let head = &mut heads[place(entry.hash, places)];
                let next = std::mem::replace(&mut entry.next, *head);
                *head = row;
                row = next;
            }
        }
        self.heads = heads;
        Ok(())
    }

    /// The key that is the same as this row's, and the one before it in its chain.
    fn walk<V: Borrow<Vector>>(
        &self,
        cx: &Context,
        side: Side<'_, V>,
        row: usize,
        hash: u64,
    ) -> Result<(u32, u32), ExecError> {
        let mine = Side {
            columns: self.rows.columns(),
            at: &self.at,
        };
        let (mut before, mut steps) = (NONE, 0);
        let mut at = if self.heads.is_empty() {
            NONE
        } else {
            self.heads[place(hash, self.heads.len())]
        };
        while at != NONE {
            let entry = &self.entries[at as usize];
            if entry.hash == hash && self.keys.same((mine, at as usize), (side, row))? {
                break;
            }
            (before, at) = (at, entry.next);
            steps += 1;
            if steps % STEPS == 0 {
                cx.interrupted()?;
            }
        }
        Ok((before, at))
    }

    /// Put a key's row at the head of its chain.
    fn chain(&mut self, row: u32) {
        let entry = &mut self.entries[row as usize];
        let place = place(entry.hash, self.heads.len());
        entry.next = std::mem::replace(&mut self.heads[place], row);
        self.chained += 1;
    }

    /// Have the chain of this hash go on with `row` behind `before`, or at its head.
    fn link(&mut self, before: u32, hash: u64, row: u32) {
        if before == NONE {
            let place = place(hash, self.heads.len());
            self.heads[place] = row;
        } else {
            self.entries[before as usize].next = row;
        }
    }

    /// Take the last row out of its chain. It is its key's newest, so the key's rows hang on it;
    /// one with a NULL that is found by nothing is in no chain.
    fn forget(&mut self, row: usize) {
        let Entry { hash, next, same } = self.entries[row];
        if self.heads.is_empty() {
            return;
        }
        let (mut before, mut at) = (NONE, self.heads[place(hash, self.heads.len())]);
        while at != NONE && at as usize != row {
            (before, at) = (at, self.entries[at as usize].next);
        }
        if at == NONE {
            return;
        }
        if same == NONE {
            self.link(before, hash, next);
            self.chained -= 1;
        } else {
            self.entries[same as usize].next = next;
            self.link(before, hash, same);
        }
    }
}

/// The chain of a hash, of a power of two of them: its lowest bits.
#[inline]
fn place(hash: u64, places: usize) -> usize {
    // The highest bits go, on purpose.
    hash as usize & (places - 1)
}
