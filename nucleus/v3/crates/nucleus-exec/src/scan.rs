//! The scan seam: where the rows of a table come from.
//!
//! Invariants owned, by whoever implements the traits:
//! - **C1** — a batch has at most `cx.batch_rows` rows, in the order of the scan. Rows that
//!   are not visible may lie between them, outside the selection.
//! - **C2** — the rows before an error are given first; the error is the next call's.
//! - **C3** — what a batch holds was charged to `cx.account` first and is owned by it: no
//!   latch, pin or borrow of the storage lives from one call to the next. What the scan keeps
//!   from one call to the next, its parked position (docs/R-1-memory.md §6.3), is charged by
//!   [`Storage::scan`], so that going on is never refused it.
//! - **C4** — a long stretch without a row still looks at [`Context::interrupted`].
//! - **C5** — an error is final, 53200 and 57014 included: a source that is asked again gives
//!   the same error, never rows and never the end.
//! - **C6** — a scan that is refused memory for a batch gives fewer rows, at least one; it is
//!   53200 only when one row does not fit. Nothing above it can cut a batch that was never
//!   made (D3 cuts those that were).
//! - **C7** — a source that is put back to its start gives its first row next, as a new one
//!   would, in the same snapshot, whatever the run before came to: an error is final for its
//!   run and no longer.
//!
//! One scan is one reader. A scan that several workers share comes as a method of its own
//! beside [`Storage::scan`], which gives a source for each of them, with the card that brings
//! the workers: nothing here changes for it, a [`Source`] being `Send` and its batches whole.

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

    /// Back to before the first row (C7), from wherever it is. It keeps the buffers it can use
    /// again and charges nothing, so it cannot fail. What the next run gives may depend on the
    /// parameters that [`Source::next`] is then given.
    fn reset(&mut self);
}

/// The storage as the executor reads it, in the snapshot the caller gave it.
pub trait Storage: std::fmt::Debug + Send + Sync {
    /// Read `columns`, by attribute number, of a relation, each a column of the batches in
    /// this order, its values whole (none left out of line). `cx` is the statement's, as each
    /// [`Source::next`] is given it: a refusal or a cancel is its own already here.
    fn scan(
        &self,
        cx: &Context,
        relation: RelationId,
        columns: &[u16],
    ) -> Result<Box<dyn Source>, ExecError>;
}
