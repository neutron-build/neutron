//! Other columns for the same rows: a select list.

use std::sync::Arc;

use crate::batch::Batch;
use crate::context::Context;
use crate::error::ExecError;
use crate::eval::Evaluator;
use crate::pipeline::{Given, Operator};
use crate::program::Program;

/// The outputs of a program as the columns, for the rows that its conditions leave.
#[derive(Debug)]
pub struct Project {
    program: Arc<Program>,
    evaluator: Evaluator,
}

impl Project {
    /// The columns that this program gives.
    pub fn new(program: Arc<Program>) -> Project {
        Project {
            program,
            evaluator: Evaluator::new(),
        }
    }
}

impl Operator for Project {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let done = self.evaluator.run(&self.program, batch, cx)?;
        Ok(Given {
            batch: Some(batch.with_columns(done.columns)?.select(done.rows)?),
            fault: done.fault.map(|fault| fault.error),
            ..Given::default()
        })
    }

    /// Nothing of a run is in it: the evaluator keeps buffers alone.
    fn reset(&mut self) {}
}
