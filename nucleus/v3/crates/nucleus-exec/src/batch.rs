//! A batch of rows: columns of one length, and which of its rows are there.
//!
//! Invariants owned:
//! - **S1** — a selection is strictly ascending ([`Rows`]) and inside the batch. A row outside it is not
//!   a row: it was filtered out, or its version is not visible. Nothing evaluates it, raises
//!   for it or counts it (V2).
//! - **S2** — the rows of a batch are in the order the row-at-a-time executor of PG 17 would
//!   meet them, so "the first row that fails" means the same in both.
//! - **S3** — a batch holds at most [`MAX_ROWS`] physical rows, so a row number fits a `u16`
//!   and a list of them has a longest.

use std::sync::Arc;

use crate::error::ExecError;
use crate::memory::{Account, List};
use crate::vector::Vector;

/// The most physical rows of a batch.
pub const MAX_ROWS: usize = 2048;

/// The rows a scan is asked for at a time, when nothing asks for fewer (card C-4-0b, D-4).
pub const BATCH_ROWS: usize = 1024;

/// Rows by number: strictly ascending, each below [`MAX_ROWS`] (S1, S3). There is no other way
/// to one than [`Rows::new`], which looks, and this crate's evaluator, whose rows are a batch's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rows<'a>(&'a [u16]);

impl<'a> Rows<'a> {
    /// These rows, when they are ascending and none too great.
    pub fn new(rows: &'a [u16]) -> Result<Rows<'a>, ExecError> {
        let rows = Rows(rows);
        if !rows.0.is_sorted_by(|a, b| a < b) || rows.bound() > MAX_ROWS {
            return Err(ExecError::Internal("rows that are not ascending"));
        }
        Ok(rows)
    }

    /// Rows that are some of a batch's, in their order.
    pub(crate) fn of_batch(rows: &'a [u16]) -> Rows<'a> {
        Rows(rows)
    }

    /// The rows, one by one, for as long as the list lives and not only this handle of it.
    pub fn iter(self) -> std::slice::Iter<'a, u16> {
        self.0.iter()
    }

    /// One more than the last: how many cells a pass over them reads.
    pub fn bound(self) -> usize {
        self.0.last().map_or(0, |last| usize::from(*last) + 1)
    }

    /// Whether they are all the rows from 0 to the last.
    pub fn is_dense(self) -> bool {
        self.bound() == self.0.len()
    }

    /// Those before `end`.
    #[must_use]
    pub fn before(self, end: usize) -> Rows<'a> {
        let count = self.0.partition_point(|row| usize::from(*row) < end);
        Rows(&self.0[..count])
    }
}

impl std::ops::Deref for Rows<'_> {
    type Target = [u16];
    fn deref(&self) -> &[u16] {
        self.0
    }
}

impl<'a> IntoIterator for Rows<'a> {
    type Item = &'a u16;
    type IntoIter = std::slice::Iter<'a, u16>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// A batch of rows. Cloning one, or taking a [`Batch::part`] of it, shares its columns and its
/// selection and takes no memory.
///
/// It is charged to who made it (docs of [`crate::memory`], "Who pays"): an operator that
/// keeps rows from one call to the next keeps a copy of its own, [`Batch::keep`] or
/// [`Vector::append`], and no batch that it was given.
#[derive(Debug, Clone)]
pub struct Batch {
    len: usize,
    columns: Arc<List<Arc<Vector>>>,
    /// The physical rows that are there, all of them for `None`.
    selection: Option<Arc<List<u16>>>,
    /// Which of these it has, the first and the one behind the last. S3: they fit.
    from: u16,
    to: u16,
}

impl Batch {
    /// All of `len` rows of `columns`. A batch may have rows and no column.
    pub fn new(len: usize, columns: List<Arc<Vector>>) -> Result<Batch, ExecError> {
        let to = u16::try_from(len).ok().filter(|_| len <= MAX_ROWS);
        let (Some(to), true) = (to, fit(&columns, len)) else {
            return Err(ExecError::Internal(
                "a batch and its columns differ in length",
            ));
        };
        Ok(Batch {
            len,
            columns: columns.share()?,
            selection: None,
            from: 0,
            to,
        })
    }

    /// The same columns with these of its rows alone. A row that the batch does not have (S1)
    /// is refused: a version that is not visible would come back as a row.
    pub fn select(self, rows: List<u16>) -> Result<Batch, ExecError> {
        let there = match &self.selection {
            None => rows.first().is_none_or(|row| *row >= self.from),
            Some(_) => {
                let mut had = self.rows();
                rows.iter().all(|row| had.any(|has| has == *row))
            }
        };
        let last = if self.selection.is_none() {
            usize::from(self.to)
        } else {
            self.len
        };
        if Rows::new(&rows)?.bound() > last || !there {
            return Err(ExecError::Internal(
                "a selection of rows that its batch does not have",
            ));
        }
        Ok(Batch {
            from: 0,
            // S1, S3: no more than the length.
            to: u16::try_from(rows.len()).unwrap_or(0),
            selection: Some(rows.share()?),
            ..self
        })
    }

    /// Its rows from the `from`-th on, `count` of them or as many as there are.
    #[must_use]
    pub fn part(&self, from: usize, count: usize) -> Batch {
        let at = |n: usize| {
            let end = usize::from(self.from).saturating_add(n);
            u16::try_from(end).map_or(self.to, |end| end.min(self.to))
        };
        Batch {
            from: at(from),
            to: at(from.saturating_add(count)),
            ..self.clone()
        }
    }

    /// The same rows with other columns.
    pub fn with_columns(&self, columns: List<Arc<Vector>>) -> Result<Batch, ExecError> {
        if !fit(&columns, self.len) {
            return Err(ExecError::Internal(
                "a batch and its columns differ in length",
            ));
        }
        Ok(Batch {
            columns: columns.share()?,
            ..self.clone()
        })
    }

    /// A copy of its rows, and of no other, that `account` pays for alone.
    pub fn keep(&self, account: &Arc<dyn Account>) -> Result<Batch, ExecError> {
        let mut columns = List::new(account);
        columns.room(self.columns.len())?;
        for column in self.columns.iter() {
            let mut own = Vector::new(column.form(), 0, account)?;
            own.append(column, self.rows().map(usize::from))?;
            columns.push(Arc::new(own))?;
        }
        Batch::new(self.count(), columns)
    }

    /// The physical length, rows outside the selection counted.
    pub fn len(&self) -> usize {
        self.len
    }

    /// How many rows it has.
    pub fn count(&self) -> usize {
        usize::from(self.to - self.from)
    }

    /// Whether it has no row.
    pub fn is_empty(&self) -> bool {
        self.from == self.to
    }

    /// The columns.
    pub fn columns(&self) -> &[Arc<Vector>] {
        &self.columns
    }

    /// Its rows, put in `into` after what that held is dropped.
    pub fn rows_into(&self, into: &mut List<u16>) -> Result<(), ExecError> {
        into.truncate(0);
        match &self.selection {
            Some(rows) => {
                let mine = usize::from(self.from)..usize::from(self.to);
                into.extend(rows[mine].iter().copied())
            }
            None => into.extend(self.from..self.to),
        }
    }

    /// Its rows, ascending.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = u16> + Clone + '_ {
        let listed = self.selection.as_deref();
        (self.from..self.to).map(move |n| listed.map_or(n, |rows| rows[usize::from(n)]))
    }
}

fn fit(columns: &[Arc<Vector>], len: usize) -> bool {
    columns.iter().all(|c| c.is_constant() || c.len() >= len)
}
