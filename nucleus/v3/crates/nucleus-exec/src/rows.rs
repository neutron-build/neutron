//! The rows that an operator keeps: a hash join's one side, a sort's input, the keys of groups.
//!
//! Invariants owned:
//! - **R1, whole or not at all**: what is added is there with every column, or the store is as
//!   it was. So an operator that is refused has rows it can spill, and adds the batch again.
//! - **R2** — a row keeps its number until it is cut off, and [`RowStore::len`] is the next one's.
//! - **R3** — the store's account pays for all that it holds (docs of [`crate::memory`], "Who
//!   pays"), and whoever takes rows out names who pays for the copy.

use std::borrow::Borrow;
use std::ops::Range;
use std::sync::Arc;

use crate::batch::Batch;
use crate::error::ExecError;
use crate::memory::{Account, List};
use crate::vector::{Form, Vector};

/// Rows of one shape in one vector for each column, to be read by [`crate::keys::Keys`] and
/// [`Vector::append`] as a batch's are. It may have rows and no column.
///
/// A column that grows is copied into a buffer of twice the size, and both are charged for that
/// time: a store fills about two thirds of its account before it is refused.
#[derive(Debug)]
pub struct RowStore {
    columns: List<Vector>,
    len: usize,
}

impl RowStore {
    /// A store without a row, whose columns are of these forms.
    pub fn new<I>(forms: I, account: &Arc<dyn Account>) -> Result<RowStore, ExecError>
    where
        I: IntoIterator<Item = Form>,
    {
        let mut columns = List::new(account);
        for form in forms {
            columns.push(Vector::new(form, 0, account)?)?;
        }
        Ok(RowStore { columns, len: 0 })
    }

    /// How many rows it has.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether it has none.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The columns, a cell for each row.
    pub fn columns(&self) -> &[Vector] {
        &self.columns
    }

    /// Add a batch's rows, and give the numbers they have here.
    pub fn add(&mut self, batch: &Batch) -> Result<Range<usize>, ExecError> {
        self.add_rows(batch.columns(), batch.rows().map(usize::from))
    }

    /// Add these rows of `columns`, one for each of the store's: a group's keys are often the
    /// columns of one batch, and one row of it alone is new.
    pub fn add_rows<V, R>(&mut self, columns: &[V], rows: R) -> Result<Range<usize>, ExecError>
    where
        V: Borrow<Vector>,
        R: ExactSizeIterator<Item = usize> + Clone,
    {
        if columns.len() != self.columns.len() {
            return Err(ExecError::Internal(
                "rows of another shape than the store's",
            ));
        }
        let count = rows.len();
        self.grow(count, |n, to| to.append(columns[n].borrow(), rows.clone()))
    }

    /// Add rows of nothing but NULLs: what an outer join shows beside a row without a partner.
    pub fn add_nulls(&mut self, count: usize) -> Result<Range<usize>, ExecError> {
        self.grow(count, |_, to| {
            let first = to.len();
            to.extend(count)?;
            (first..first + count).try_for_each(|row| to.set_null(row, true))
        })
    }

    /// Drop the rows from `len` on. The buffers stay, and their charge.
    pub fn truncate(&mut self, len: usize) {
        if len < self.len {
            self.columns.iter_mut().for_each(|c| c.truncate(len));
            self.len = len;
        }
    }

    /// These rows, in this order and as often as they are named, as columns that `account` pays
    /// for: those of a batch, when they are no more than one has.
    pub fn take<R>(
        &self,
        rows: R,
        account: &Arc<dyn Account>,
    ) -> Result<List<Arc<Vector>>, ExecError>
    where
        R: ExactSizeIterator<Item = usize> + Clone,
    {
        let mut columns = List::new(account);
        columns.room(self.columns.len())?;
        for column in self.columns.iter() {
            let mut own = Vector::new(column.form(), 0, account)?;
            own.append(column, rows.clone())?;
            columns.push(Arc::new(own))?;
        }
        Ok(columns)
    }

    /// Add `count` rows to each column by `add`, or to none (R1).
    fn grow(
        &mut self,
        count: usize,
        mut add: impl FnMut(usize, &mut Vector) -> Result<(), ExecError>,
    ) -> Result<Range<usize>, ExecError> {
        let first = self.len;
        let len = first
            .checked_add(count)
            .ok_or(ExecError::OutOfMemory { wanted: count })?;
        let mut columns = self.columns.iter_mut().enumerate();
        if let Err(refused) = columns.try_for_each(|(n, column)| add(n, column)) {
            self.columns.iter_mut().for_each(|c| c.truncate(first));
            return Err(refused);
        }
        self.len = len;
        Ok(first..len)
    }
}
