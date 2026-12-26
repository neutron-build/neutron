//! Rows that a statement writes: VALUES, and the one row without a column of a SELECT without
//! FROM. It is a source: nothing is pushed into it.

use std::sync::Arc;

use crate::batch::Batch;
use crate::context::Context;
use crate::error::ExecError;
use crate::eval::Evaluator;
use crate::memory::List;
use crate::program::Program;
use crate::scan::Source;
use crate::vector::Vector;

/// A row for each program, whose outputs are its columns. A program reads no column, and all
/// have the same outputs' types.
#[derive(Debug)]
pub struct Values {
    rows: Arc<List<Program>>,
    evaluator: Evaluator,
    at: usize,
    failed: Option<ExecError>,
}

impl Values {
    /// The rows of these programs, in their order.
    pub fn new(rows: Arc<List<Program>>) -> Values {
        Values {
            rows,
            evaluator: Evaluator::new(),
            at: 0,
            failed: None,
        }
    }

    /// The next `count` rows, or those before the first that has an error, and the error.
    fn rows(
        &mut self,
        cx: &Context,
        count: usize,
    ) -> Result<(Batch, Option<ExecError>), ExecError> {
        let nothing = Batch::new(1, List::new(&cx.account))?;
        let mut columns: List<Arc<Vector>> = List::new(&cx.account);
        for (row, program) in self.rows[self.at..].iter().take(count).enumerate() {
            cx.interrupted()?;
            let done = self.evaluator.run(program, &nothing, cx)?;
            if let Some(fault) = done.fault {
                return Ok((Batch::new(row, columns)?, Some(fault.error)));
            }
            if row == 0 {
                for value in done.columns.iter() {
                    let column = Vector::new(value.form(), 0, &cx.account)?;
                    columns.push(Arc::new(column))?;
                }
            }
            for (column, value) in columns.iter_mut().zip(done.columns.iter()) {
                let column = Arc::get_mut(column);
                let column = column.ok_or(ExecError::Internal("a new column that is held"))?;
                column.append(value, 0..1)?;
            }
        }
        Ok((Batch::new(count, columns)?, None))
    }
}

impl Source for Values {
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let mut count = cx.batch_rows.min(self.rows.len() - self.at);
        if count == 0 {
            return Ok(None);
        }
        loop {
            let error = match self.rows(cx, count) {
                // C6. None of these rows has been given, so they are made again.
                Err(ExecError::OutOfMemory { .. }) if count > 1 => {
                    count /= 2;
                    continue;
                }
                Ok((batch, None)) => {
                    self.at += count;
                    return Ok(Some(batch));
                }
                // C2: the rows before it first.
                Ok((batch, Some(error))) if !batch.is_empty() => {
                    self.failed = Some(error);
                    return Ok(Some(batch));
                }
                Ok((_, Some(error))) | Err(error) => error,
            };
            self.failed = Some(error.clone());
            return Err(error);
        }
    }

    fn reset(&mut self) {
        (self.at, self.failed) = (0, None);
    }
}
