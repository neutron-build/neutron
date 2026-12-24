//! A batch of rows: columns of one length, and which of its rows are there.
//!
//! Invariants owned:
//! - **S1** — a selection is strictly ascending and inside the batch. A row outside it is not
//!   a row: it was filtered out, or its version is not visible. Nothing evaluates it, raises
//!   for it or counts it (V2).
//! - **S2** — the rows of a batch are in the order the row-at-a-time executor of PG 17 would
//!   meet them, so "the first row that fails" means the same in both.
//! - **S3** — a batch holds at most [`MAX_ROWS`] physical rows, so a row number fits a `u16`.

use std::sync::Arc;

use crate::error::ExecError;
use crate::memory::List;
use crate::vector::Vector;

/// The most physical rows of a batch.
pub const MAX_ROWS: usize = 2048;

/// The rows a scan is asked for at a time, when nothing asks for fewer (card C-4-0b, D-4).
pub const BATCH_ROWS: usize = 1024;

/// Rows by number, strictly ascending (S1).
pub type Rows<'a> = &'a [u16];

/// Whether `rows` are all the rows from 0 to the last of them.
pub fn is_dense(rows: Rows<'_>) -> bool {
    bound(rows) == rows.len()
}

/// One more than the last of `rows`: how many cells a pass over them reads.
pub fn bound(rows: Rows<'_>) -> usize {
    rows.last().map_or(0, |last| usize::from(*last) + 1)
}

/// The rows before `end`.
pub fn before(rows: Rows<'_>, end: usize) -> Rows<'_> {
    &rows[..rows.partition_point(|row| usize::from(*row) < end)]
}

/// A batch of rows. Cloning one shares its columns.
#[derive(Debug, Clone)]
pub struct Batch {
    len: usize,
    columns: Vec<Arc<Vector>>,
    selection: Option<Arc<[u16]>>,
}

impl Batch {
    /// All of `len` rows of `columns`. A batch may have rows and no column.
    pub fn new(len: usize, columns: Vec<Arc<Vector>>) -> Result<Batch, ExecError> {
        if len > MAX_ROWS || columns.iter().any(|c| !c.is_constant() && c.len() < len) {
            return Err(ExecError::Internal(
                "a batch and its columns differ in length",
            ));
        }
        Ok(Batch {
            len,
            columns,
            selection: None,
        })
    }

    /// The same columns with these of its rows alone. A row that the batch does not have (S1)
    /// is refused: a version that is not visible would come back as a row.
    pub fn select(mut self, rows: &[u16]) -> Result<Batch, ExecError> {
        let there = self.selection.as_deref().is_none_or(|had| {
            let mut had = had.iter();
            rows.iter().all(|row| had.any(|has| has == row))
        });
        if !rows.is_sorted_by(|a, b| a < b) || bound(rows) > self.len || !there {
            return Err(ExecError::Internal(
                "a selection that is not ascending, or not of its batch's rows",
            ));
        }
        self.selection = Some(rows.into());
        Ok(self)
    }

    /// The same rows with other columns.
    pub fn with_columns(&self, columns: Vec<Arc<Vector>>) -> Result<Batch, ExecError> {
        let mut batch = Batch::new(self.len, columns)?;
        batch.selection.clone_from(&self.selection);
        Ok(batch)
    }

    /// The physical length, rows outside the selection counted.
    pub fn len(&self) -> usize {
        self.len
    }

    /// How many rows it has.
    pub fn count(&self) -> usize {
        self.selection.as_ref().map_or(self.len, |rows| rows.len())
    }

    /// Whether it has no row.
    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    /// The columns.
    pub fn columns(&self) -> &[Arc<Vector>] {
        &self.columns
    }

    /// Its rows, put in `into` after what that held is dropped.
    pub fn rows_into(&self, into: &mut List<u16>) -> Result<(), ExecError> {
        into.truncate(0);
        match &self.selection {
            Some(rows) => into.extend(rows.iter().copied()),
            // S3: the length fits a u16.
            None => into.extend((0..=u16::MAX).take(self.len)),
        }
    }

    /// Its rows.
    pub fn rows(&self) -> Vec<u16> {
        match &self.selection {
            Some(rows) => rows.to_vec(),
            None => (0..=u16::MAX).take(self.len).collect(),
        }
    }
}
