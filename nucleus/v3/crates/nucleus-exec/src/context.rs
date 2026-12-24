//! What a statement's run has from outside: its memory, its cancel, its batch size and its
//! parameters.
//!
//! Invariant owned: **nothing else comes from outside.** No clock, thread, environment or
//! random number is read in this crate; what a function needs of them (`now()`, the time
//! zone, a seed) becomes a field here, by the card of its family.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::ExecError;
use crate::memory::Account;
use crate::vector::Vector;

/// What a statement's run has from outside.
#[derive(Debug, Clone)]
pub struct Context {
    /// The statement's memory account.
    pub account: Arc<dyn Account>,
    /// Set by whoever cancels the statement.
    pub interrupt: Arc<AtomicBool>,
    /// The most rows of a batch, from 1: [`crate::BATCH_ROWS`], or 1 for a plan that calls a
    /// volatile function.
    pub batch_rows: usize,
    /// The parameters' values, a constant vector each.
    pub parameters: Vec<Arc<Vector>>,
}

impl Context {
    /// 57014 when the statement was cancelled.
    pub fn interrupted(&self) -> Result<(), ExecError> {
        if self.interrupt.load(Ordering::Relaxed) {
            return Err(ExecError::Canceled);
        }
        Ok(())
    }
}
