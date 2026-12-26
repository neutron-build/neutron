//! The rows for which every condition is true: WHERE, HAVING, the conditions over a join.

use std::sync::Arc;

use crate::batch::Batch;
use crate::context::Context;
use crate::error::ExecError;
use crate::eval::Evaluator;
use crate::memory::List;
use crate::pipeline::{Given, Operator, Start};
use crate::program::Program;

/// A filter by the conditions of a program, whose outputs nobody sees.
#[derive(Debug)]
pub struct Filter {
    program: Arc<Program>,
    evaluator: Evaluator,
    once: bool,
}

impl Filter {
    /// Ask for each row.
    pub fn new(program: Arc<Program>) -> Filter {
        Filter {
            program,
            evaluator: Evaluator::new(),
            once: false,
        }
    }

    /// Ask once for each run, before a row is asked for: PG 17's "One-Time Filter". For
    /// conditions that read no column and call no volatile function. Their error is the
    /// statement's though there be no row, and when they are not true nothing below runs.
    pub fn once(program: Arc<Program>) -> Filter {
        Filter {
            once: true,
            ..Filter::new(program)
        }
    }
}

impl Operator for Filter {
    fn start(&mut self, cx: &Context) -> Result<Start, ExecError> {
        if !self.once {
            return Ok(Start::Input);
        }
        let row = Batch::new(1, List::new(&cx.account))?;
        let done = self.evaluator.run(&self.program, &row, cx)?;
        match done.fault {
            Some(fault) => Err(fault.error),
            None if done.rows.is_empty() => Ok(Start::Enough),
            None => Ok(Start::Input),
        }
    }

    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        if self.once {
            return Ok(Given {
                batch: Some(batch.clone()),
                ..Given::default()
            });
        }
        let done = self.evaluator.run(&self.program, batch, cx)?;
        Ok(Given {
            batch: Some(batch.clone().select(done.rows)?),
            fault: done.fault.map(|fault| fault.error),
            ..Given::default()
        })
    }

    /// Nothing of a run is in it: the evaluator keeps buffers alone.
    fn reset(&mut self) {}
}
