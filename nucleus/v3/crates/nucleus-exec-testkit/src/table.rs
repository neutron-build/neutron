//! A table in memory behind the scan seam, LIMIT, a check of what an operator owes, and what a
//! pipeline gives as text.
//!
//! **Nothing here counts towards a phase criterion** (PLAN-v3 §8) or towards a test that a
//! spec names: the rows of a table come from the storage engine there, and LIMIT is card
//! C-4g's.

use std::collections::HashMap;
use std::sync::Arc;

use nucleus_exec::memory::List;
use nucleus_exec::pipeline::{Given, Operator, Pipeline};
use nucleus_exec::scan::{RelationId, Source, Storage};
use nucleus_exec::{BATCH_ROWS, Batch, Context, ExecError, Kind};

use crate::values::{Value, context, text, vector};

/// A table of the double.
#[derive(Debug, Clone)]
pub struct Table {
    /// By attribute number from 1.
    pub kinds: Vec<Kind>,
    /// The rows, in their order.
    pub rows: Vec<Vec<Value>>,
    /// Put this row between the others, outside the selection, `between` times before each:
    /// what a version that is not visible looks like.
    pub hidden: Option<(Vec<Value>, usize)>,
    /// Fail after the rows.
    pub broken: bool,
}

/// The storage double.
#[derive(Debug, Default)]
pub struct MemStorage {
    /// By the id a scan names.
    pub tables: HashMap<RelationId, Table>,
}

#[derive(Debug)]
struct MemScan {
    table: Table,
    columns: List<u16>,
    at: usize,
    /// The error it ended with (C5).
    failed: Option<ExecError>,
}

impl Storage for MemStorage {
    fn scan(
        &self,
        cx: &Context,
        relation: RelationId,
        columns: &[u16],
    ) -> Result<Box<dyn Source>, ExecError> {
        let table = self
            .tables
            .get(&relation)
            .ok_or(ExecError::Internal("no such table"))?
            .clone();
        Ok(Box::new(MemScan {
            table,
            columns: List::of(columns.iter().copied(), &cx.account)?,
            at: 0,
            failed: None,
        }))
    }
}

impl Source for MemScan {
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let next = self.read(cx);
        self.failed = next.as_ref().err().cloned();
        next
    }
}

impl MemScan {
    fn read(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        cx.interrupted()?;
        if cx.batch_rows == 0 {
            return Err(ExecError::Internal("batches of no row"));
        }
        let left = self.table.rows.len() - self.at;
        if left == 0 {
            return if self.table.broken {
                Err(ExecError::data("XX001", "a broken page"))
            } else {
                Ok(None)
            };
        }
        let mut count = left.min(cx.batch_rows);
        loop {
            match self.rows(cx, count) {
                // C6.
                Err(ExecError::OutOfMemory { .. }) if count > 1 => count /= 2,
                Err(error) => return Err(error),
                Ok(batch) => {
                    self.at += count;
                    return Ok(Some(batch));
                }
            }
        }
    }

    fn rows(&self, cx: &Context, count: usize) -> Result<Batch, ExecError> {
        let (mut all, mut selected) = (Vec::new(), Vec::new());
        for row in &self.table.rows[self.at..self.at + count] {
            if let Some((hidden, between)) = &self.table.hidden {
                all.extend(std::iter::repeat_n(hidden, *between));
            }
            selected.push(u16::try_from(all.len()).unwrap());
            all.push(row);
        }
        let mut columns = List::new(&cx.account);
        for column in self.columns.iter() {
            let column = usize::from(*column) - 1;
            let values: Vec<Value> = all.iter().map(|row| row[column]).collect();
            columns.push(Arc::new(vector(
                self.table.kinds[column],
                &values,
                &cx.account,
            )?))?;
        }
        let batch = Batch::new(all.len(), columns)?;
        if self.table.hidden.is_none() {
            return Ok(batch);
        }
        batch.select(List::of(selected, &cx.account)?)
    }
}

/// OFFSET and LIMIT.
#[derive(Debug)]
pub struct Limit {
    /// How many rows are still to be left out.
    pub skip: usize,
    /// How many are still to be given.
    pub take: usize,
}

impl Operator for Limit {
    fn wants_input(&self) -> bool {
        self.take > 0
    }

    fn push(&mut self, _: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let from = self.skip.min(batch.count());
        let given = batch.part(from, self.take);
        self.skip -= from;
        self.take -= given.count();
        Ok(Given {
            batch: Some(given),
            enough: self.take == 0,
            ..Given::default()
        })
    }
}

/// An operator that is looked at when it says that it has had enough. One that then keeps rows
/// for [`Operator::finish`] loses them, at every batch size alike and without an error; so it
/// is asked for its end here all the same, and the test fails when it gives something there.
/// So is one that wants no input, which the driver tells of no end either, when it is put in.
/// Every operator's own tests run it in this.
#[derive(Debug)]
pub struct Checked {
    operator: Box<dyn Operator>,
    enough: bool,
}

impl Checked {
    /// This operator, looked at.
    pub fn of(mut operator: Box<dyn Operator>) -> Box<dyn Operator> {
        if !operator.wants_input() {
            nothing_owed(&mut *operator, &context(1 << 30, BATCH_ROWS).0);
        }
        Box::new(Checked {
            operator,
            enough: false,
        })
    }

    fn look(&mut self, cx: &Context, given: Given) -> Given {
        self.enough |= given.enough;
        if self.enough && !given.more && given.fault.is_none() {
            nothing_owed(&mut *self.operator, cx);
        }
        given
    }
}

fn nothing_owed(operator: &mut dyn Operator, cx: &Context) {
    let owes = match operator.finish(cx) {
        Ok(end) => end.more || end.fault.is_some() || end.batch.is_some_and(|b| !b.is_empty()),
        // The memory for an empty answer: nothing is seen of what it owes.
        Err(ExecError::OutOfMemory { .. }) => false,
        Err(_) => true,
    };
    assert!(!owes, "had enough, and owes what it did not promise");
}

impl Operator for Checked {
    fn wants_input(&self) -> bool {
        self.operator.wants_input()
    }

    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let given = self.operator.push(cx, batch)?;
        Ok(self.look(cx, given))
    }

    fn more(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let given = self.operator.more(cx)?;
        Ok(self.look(cx, given))
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.operator.finish(cx)
    }
}

/// Every row a pipeline gives, as `psql -At` prints them, and the error it ends with.
pub fn drain(pipeline: &mut Pipeline, cx: &Context) -> (Vec<String>, Option<ExecError>) {
    let mut lines = Vec::new();
    loop {
        match pipeline.next(cx) {
            Ok(None) => return (lines, None),
            Err(error) => return (lines, Some(error)),
            Ok(Some(batch)) => {
                assert!(batch.count() <= cx.batch_rows && !batch.is_empty());
                for row in batch.rows() {
                    let cells: Vec<String> = batch
                        .columns()
                        .iter()
                        .map(|column| text(column, usize::from(row)))
                        .collect();
                    lines.push(cells.join("|"));
                }
            }
        }
    }
}
