//! The scan seam: where the rows of a table come from.
//!
//! Invariants owned, by whoever implements the traits:
//! - **C1** — a batch has at most `cx.batch_rows` rows, in the order of the scan. Rows that
//!   are not visible may lie between them, outside the selection.
//! - **C2** — the rows before an error are given first; the error is the next call's.
//! - **C3** — what a batch holds was charged to `cx.account` first and is owned by it: no
//!   latch, pin or borrow of the storage lives from one call to the next.
//! - **C4** — a long stretch without a row still looks at [`Context::interrupted`].
//! - **C5** — an error is final, 53200 and 57014 included: a source that is asked again gives
//!   the same error, never rows and never the end.

use crate::batch::Batch;
use crate::context::Context;
use crate::error::ExecError;

/// The number of a relation: the catalog's id of it (`nucleus_sql::CatalogId`).
pub type RelationId = u64;

/// The attribute number that stands for a row's locator, for card C-4g.
pub const LOCATOR: u16 = 0;

/// Something that gives rows a batch at a time: a scan, or a whole pipeline.
pub trait Source: std::fmt::Debug + Send {
    /// The next rows, or `None` after the last; it is not called again after that.
    ///
    /// After an error it gives that error again (C5):
    /// an operator that pulls from it and was refused memory is given its own rows once more,
    /// and rows behind those that were lost, or `None`, would pass for all there are.
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError>;
}

/// The storage as the executor reads it, in the snapshot the caller gave it.
pub trait Storage: std::fmt::Debug + Send + Sync {
    /// Read `columns`, by attribute number, of a relation, each a column of the batches in
    /// this order, its values whole (none left out of line).
    fn scan(&self, relation: RelationId, columns: &[u16]) -> Result<Box<dyn Source>, ExecError>;
}
