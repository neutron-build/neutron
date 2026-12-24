//! A table in memory behind the scan seam, LIMIT, and what a pipeline gives as text.
//!
//! **Nothing here counts towards a phase criterion** (PLAN-v3 §8) or towards a test that a
//! spec names: the rows of a table come from the storage engine there, and LIMIT is card
//! C-4g's.

use std::collections::HashMap;
use std::sync::Arc;

use nucleus_exec::pipeline::{Given, Operator, Pipeline};
use nucleus_exec::scan::{RelationId, Source, Storage};
use nucleus_exec::{Batch, Context, ExecError, Kind};

use crate::values::{Value, text, vector};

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
    columns: Vec<u16>,
    at: usize,
    /// The error it ended with (C5).
    failed: Option<ExecError>,
}

impl Storage for MemStorage {
    fn scan(&self, relation: RelationId, columns: &[u16]) -> Result<Box<dyn Source>, ExecError> {
        let table = self
            .tables
            .get(&relation)
            .ok_or(ExecError::Internal("no such table"))?
            .clone();
        Ok(Box::new(MemScan {
            table,
            columns: columns.to_vec(),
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
        let rows = &self.table.rows[self.at..];
        let rows = &rows[..rows.len().min(cx.batch_rows)];
        if rows.is_empty() {
            return if self.table.broken {
                Err(ExecError::data("XX001", "a broken page"))
            } else {
                Ok(None)
            };
        }
        let (mut all, mut selected) = (Vec::new(), Vec::new());
        for row in rows {
            if let Some((hidden, between)) = &self.table.hidden {
                all.extend(std::iter::repeat_n(hidden, *between));
            }
            selected.push(u16::try_from(all.len()).unwrap());
            all.push(row);
        }
        let mut columns = Vec::new();
        for column in &self.columns {
            let column = usize::from(*column) - 1;
            let values: Vec<Value> = all.iter().map(|row| row[column]).collect();
            columns.push(Arc::new(vector(
                self.table.kinds[column],
                &values,
                &cx.account,
            )?));
        }
        let mut batch = Batch::new(all.len(), columns)?;
        if self.table.hidden.is_some() {
            batch = batch.select(&selected)?;
        }
        // Nothing can be refused from here on.
        self.at += selected.len();
        Ok(Some(batch))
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
        let rows = batch.rows();
        let from = self.skip.min(rows.len());
        let to = (from + self.take.min(rows.len())).min(rows.len());
        let given = batch.clone().select(&rows[from..to])?;
        // Counted when nothing can be refused any more.
        self.skip -= from;
        self.take -= to - from;
        Ok(Given {
            batch: Some(given),
            enough: self.take == 0,
            ..Given::default()
        })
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
