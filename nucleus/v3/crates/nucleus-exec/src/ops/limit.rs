//! OFFSET and LIMIT (PG 17 `nodeLimit.c`).

use std::sync::Arc;

use crate::batch::Batch;
use crate::context::Context;
use crate::error::ExecError;
use crate::eval::Evaluator;
use crate::memory::List;
use crate::pipeline::{Given, Operator, Start};
use crate::program::Program;

/// Leaves the first rows out and gives so many of the next. Both numbers are the first output
/// of a program that reads no column, an int8; no program and NULL both mean that there is no
/// such bound. They are evaluated at the start of each run, OFFSET first.
#[derive(Debug)]
pub struct Limit {
    offset: Option<Arc<Program>>,
    count: Option<Arc<Program>>,
    /// Of this run: the rows left out, the rows after which it has had enough, and the rows
    /// that it was given.
    skip: u64,
    end: u64,
    seen: u64,
}

impl Limit {
    /// `OFFSET offset LIMIT count`.
    pub fn new(offset: Option<Arc<Program>>, count: Option<Arc<Program>>) -> Limit {
        Limit {
            offset,
            count,
            skip: 0,
            end: 0,
            seen: 0,
        }
    }
}

/// The number that a program gives; the error with this SQLSTATE when it is below 0.
fn number(
    program: Option<&Arc<Program>>,
    (sqlstate, message): (&'static str, &'static str),
    cx: &Context,
) -> Result<Option<u64>, ExecError> {
    let Some(program) = program else {
        return Ok(None);
    };
    let row = Batch::new(1, List::new(&cx.account))?;
    let done = Evaluator::new().run(program, &row, cx)?;
    if let Some(fault) = done.fault {
        return Err(fault.error);
    }
    let value = done.columns.first();
    let value = value.ok_or(ExecError::Internal("a LIMIT without its number"))?;
    if value.is_null(0) {
        return Ok(None);
    }
    let number = value.cells::<i64>()?[0];
    let number = u64::try_from(number).map_err(|_| ExecError::data(sqlstate, message))?;
    Ok(Some(number))
}

impl Operator for Limit {
    fn start(&mut self, cx: &Context) -> Result<Start, ExecError> {
        let below = ("2201X", "OFFSET must not be negative");
        let skip = number(self.offset.as_ref(), below, cx)?.unwrap_or(0);
        let below = ("2201W", "LIMIT must not be negative");
        let count = number(self.count.as_ref(), below, cx)?;
        self.skip = skip;
        self.end = count.map_or(u64::MAX, |count| skip.saturating_add(count));
        Ok(if count == Some(0) {
            Start::Enough
        } else {
            Start::Input
        })
    }

    fn push(&mut self, _: &Context, batch: &Batch) -> Result<Given, ExecError> {
        // More than a batch has is as good as what does not fit.
        let rows = |count: u64| usize::try_from(count).unwrap_or(usize::MAX);
        let from = self.skip.saturating_sub(self.seen);
        let count = self.end - self.seen.max(self.skip);
        self.seen += batch.count() as u64;
        Ok(Given {
            batch: Some(batch.part(rows(from), rows(count))),
            enough: self.seen >= self.end,
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        self.seen = 0;
    }
}
