//! The scan seam: where the rows of a table come from.
//!
//! Invariants owned, by whoever implements the traits:
//! - **C1** — a batch has at most `cx.batch_rows` rows, in the order of the scan. Rows that
//!   are not visible may lie between them, outside the selection.
//! - **C2** — the rows before an error are given first; the error is the next call's.
//! - **C3** — what a batch holds was charged to `cx.account` first and is owned by it: no
//!   latch, pin or borrow of the storage lives from one call to the next.
//! - **C4** — a long stretch without a row still looks at [`Context::interrupted`].

use crate::batch::Batch;
use crate::context::Context;
use crate::error::ExecError;

/// The number of a relation: the catalog's id of it (`nucleus_sql::CatalogId`).
pub type RelationId = u64;

/// The attribute number that stands for a row's locator, for card C-4g.
pub const LOCATOR: u16 = 0;

/// Something that gives rows a batch at a time: a scan, or a whole pipeline.
pub trait Source: std::fmt::Debug + Send {
    /// The next rows, or `None` after the last. It is not called again after that or an
    /// error: a source that is, never answers an error with `None`, which would pass for the
    /// end of its rows.
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError>;
}

/// The storage as the executor reads it, in the snapshot the caller gave it.
pub trait Storage: std::fmt::Debug + Send + Sync {
    /// Read `columns`, by attribute number, of a relation, each a column of the batches in
    /// this order, its values whole (none left out of line).
    fn scan(&self, relation: RelationId, columns: &[u16]) -> Result<Box<dyn Source>, ExecError>;
}
