//! GROUP BY and the aggregates, in memory (PG 17 `nodeAgg.c`).
//!
//! Invariants owned:
//! - **G1, a batch counts whole or not at all**: every table, group and state has what it wants of
//!   a batch before one row is counted, and a refusal takes all of it back. So a batch that comes
//!   again in halves (D3 of [`crate::pipeline`]) is counted once.
//! - **G2** — the groups come in the order in which their first rows came, and show the keys of
//!   those (K2 of [`crate::keys`]). PG 17's order is that of its hash table, or of a sort; a
//!   statement that wants one says ORDER BY.
//! - **G3, no row**: without GROUP BY there is one group, whatever came; with it there is none.
//! - **G4** — of two rows that raise, the first one's error is told, whether an argument or a
//!   transition raised it.
//!
//! **Not as 17.11**: when an argument of one call and the transition of a call before it both raise
//! for one and the same row, the argument's error is told. And the values of a DISTINCT are counted
//! in the order they came, not sorted: only a sum of floats can tell.

use std::sync::Arc;

use crate::aggregates::{Aggregate, Input, States};
use crate::batch::Batch;
use crate::context::Context;
use crate::error::ExecError;
use crate::eval::{Evaluator, Outcome};
use crate::keys::{Direction, Keys};
use crate::memory::{Account, List};
use crate::pipeline::{Given, Operator};
use crate::program::Program;
use crate::rows::RowStore;
use crate::table::{HashTable, Nulls};
use crate::types::Type;
use crate::vector::{Form, Kind, Vector};

/// A call of an aggregate, over the outputs of the operator's program.
#[derive(Debug, Clone, Copy)]
pub struct Call {
    /// The aggregate.
    pub aggregate: &'static Aggregate,
    /// Which output its argument is, and its type; none for `count(*)`.
    pub argument: Option<(usize, Type)>,
    /// Which output its FILTER is, a bool: a row counts for which that is true. The argument is
    /// evaluated for those rows alone in PG 17, and it is the program that sees to it.
    pub filter: Option<usize>,
    /// Whether each value counts once.
    pub distinct: bool,
}

/// A call, and what it keeps.
#[derive(Debug)]
struct Kept {
    call: Call,
    states: Box<dyn States>,
    /// Of a DISTINCT, the group and the value that have been counted.
    seen: Option<HashTable>,
    /// How many of these there were before the batch in hand.
    had: usize,
    /// The rows of the batch in hand that count, each with its group.
    rows: List<(u16, u32)>,
}

/// The groups of its input's rows by the first outputs of a program, and a column for each key,
/// then one for each call.
#[derive(Debug)]
pub struct Aggregation {
    program: Arc<Program>,
    evaluator: Evaluator,
    /// The groups' keys; none without GROUP BY.
    groups: Option<HashTable>,
    keys: usize,
    calls: Vec<Kept>,
    /// The group of each row in hand.
    of: List<usize>,
    /// The number of each value in hand among those that a DISTINCT has seen.
    of_values: List<usize>,
    /// How many groups there are, and how many were given on.
    count: usize,
    given: usize,
    account: Arc<dyn Account>,
}

/// A table of rows with these types that tells which are the same.
fn table(types: &[Type], account: &Arc<dyn Account>) -> Result<HashTable, ExecError> {
    let mut forms: List<Form> = List::new(account);
    for ty in types {
        let none = || ExecError::NotSupported(format!("values of the type with OID {}", ty.oid));
        forms.push(ty.form().ok_or_else(none)?)?;
    }
    let keys = Keys::new(types.iter().map(|ty| (*ty, Direction::ASC)), account)?;
    let rows = RowStore::new(forms.iter().copied(), account)?;
    HashTable::new(
        rows,
        keys,
        List::of(0..types.len(), account)?,
        Nulls::Same,
        account,
    )
}

impl Aggregation {
    /// The groups by the first outputs of `program`, which are of the types `keys`; without a key
    /// all rows are one group. The calls read the outputs too. What it keeps is charged to
    /// `account`.
    pub fn new(
        program: Arc<Program>,
        keys: &[Type],
        calls: &[Call],
        account: &Arc<dyn Account>,
    ) -> Result<Aggregation, ExecError> {
        let kept = |call: &Call| {
            let argument = call.argument.map(|(_, ty)| ty);
            let seen = match argument {
                Some(ty) if call.distinct => Some(table(&[Type::of(GROUP), ty], account)?),
                None if call.distinct => {
                    return Err(ExecError::Internal("DISTINCT without an argument"));
                }
                _ => None,
            };
            Ok(Kept {
                call: *call,
                states: call.aggregate.states(argument, account)?,
                seen,
                had: 0,
                rows: List::new(account),
            })
        };
        Ok(Aggregation {
            program,
            evaluator: Evaluator::new(),
            groups: match keys {
                [] => None,
                keys => Some(table(keys, account)?),
            },
            keys: keys.len(),
            calls: calls.iter().map(kept).collect::<Result<_, _>>()?,
            of: List::new(account),
            of_values: List::new(account),
            count: 0,
            given: 0,
            account: Arc::clone(account),
        })
    }

    /// Everything that a batch wants, so that counting it cannot be refused.
    fn prepare(&mut self, cx: &Context, done: &Outcome) -> Result<(), ExecError> {
        let rows = done.rows.iter().map(|row| usize::from(*row));
        let columns = |count| done.columns.get(..count).ok_or_else(no_output);
        match &mut self.groups {
            Some(groups) => {
                let keys = columns(self.keys)?;
                groups.group(cx, keys, rows.clone(), &mut self.of)?;
                self.count = groups.rows().len();
            }
            None => {
                self.of.truncate(0);
                self.of.extend(rows.clone().map(|_| 0))?;
                self.count = 1;
            }
        }
        // What a DISTINCT calls the group of each row, by the row's number.
        let mut numbers = None;
        if self.calls.iter().any(|kept| kept.seen.is_some()) {
            let len = rows.clone().next_back().map_or(0, |last| last + 1);
            let mut column = Vector::new(Kind::Int8, len, &self.account)?;
            let cells = column.cells_mut::<i64>()?;
            for (row, group) in rows.zip(self.of.iter()) {
                cells[row] = *group as i64;
            }
            numbers = Some(column);
        }
        for kept in &mut self.calls {
            let output = |at: usize| done.columns.get(at).ok_or_else(no_output);
            let argument = kept.call.argument.map(|(at, _)| output(at)).transpose()?;
            let filter = kept.call.filter.map(output).transpose()?;
            kept.rows.truncate(0);
            kept.rows.room(done.rows.len())?;
            for (row, group) in done.rows.iter().zip(self.of.iter()) {
                let at = usize::from(*row);
                if let Some(filter) = filter
                    && (filter.is_null(at) || !filter.cells::<bool>()?[at * filter.stride()])
                {
                    continue;
                }
                if argument.is_none_or(|argument| !argument.is_null(at)) {
                    // A table's rows are numbered below that.
                    kept.rows.push((*row, *group as u32))?;
                }
            }
            if let (Some(seen), Some(numbers), Some(argument)) =
                (&mut kept.seen, &numbers, argument)
            {
                let rows = kept.rows.iter().map(|(row, _)| usize::from(*row));
                seen.group(cx, &[numbers, argument], rows, &mut self.of_values)?;
                // The new ones are numbered as they came.
                let (mut next, mut at) = (kept.had, 0);
                let values = &self.of_values;
                kept.rows.retain(|_| {
                    let new = values[at] == next;
                    next += usize::from(new);
                    at += 1;
                    new
                });
            }
            let input = Input {
                argument: argument.map(|argument| &**argument),
                rows: &kept.rows,
            };
            kept.states.prepare(input, self.count)?;
        }
        Ok(())
    }

    /// Back to `count` groups and what the calls had seen, after a refusal.
    fn take_back(&mut self, count: usize) {
        self.count = count;
        if let Some(groups) = &mut self.groups {
            groups.truncate(count);
        }
        for kept in &mut self.calls {
            kept.states.truncate(count);
            if let Some(seen) = &mut kept.seen {
                seen.truncate(kept.had);
            }
        }
    }

    /// The next groups, as many as a batch has, or as there is memory for.
    fn give(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let mut most = (self.count - self.given).min(cx.batch_rows);
        if most == 0 {
            return Ok(Given::default());
        }
        let batch = loop {
            cx.interrupted()?;
            match self.batch(cx, most) {
                Err(ExecError::OutOfMemory { .. }) if most > 1 => most /= 2,
                batch => break batch?,
            }
        };
        self.given += most;
        Ok(Given {
            batch: Some(batch),
            more: self.given < self.count,
            ..Given::default()
        })
    }

    fn batch(&self, cx: &Context, most: usize) -> Result<Batch, ExecError> {
        let groups = self.given..self.given + most;
        let mut columns = match &self.groups {
            Some(table) => table.rows().take(groups.clone(), &cx.account)?,
            None => List::new(&cx.account),
        };
        for kept in &self.calls {
            columns.push(Arc::new(kept.states.give(groups.clone(), &cx.account)?))?;
        }
        Batch::new(most, columns)
    }
}

/// bigint: the type by which a DISTINCT keeps the numbers of the groups.
const GROUP: u32 = 20;

fn no_output() -> ExecError {
    ExecError::Internal("an aggregation of an output that its program does not have")
}

impl Operator for Aggregation {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let done = self.evaluator.run(&self.program, batch, cx)?;
        let count = self.count;
        for kept in &mut self.calls {
            kept.had = kept.seen.as_ref().map_or(0, |seen| seen.rows().len());
        }
        if let Err(error) = self.prepare(cx, &done) {
            // After any other error nothing is asked of it but a reset.
            if matches!(error, ExecError::OutOfMemory { .. }) {
                self.take_back(count);
            }
            return Err(error);
        }
        let mut fault = done.fault;
        for kept in &mut self.calls {
            let argument = kept.call.argument.and_then(|(at, _)| done.columns.get(at));
            let input = Input {
                argument: argument.map(|argument| &**argument),
                rows: &kept.rows,
            };
            let first = kept.states.apply(input)?;
            // Of one row the first call's.
            if let Some(first) = first
                && fault.as_ref().is_none_or(|fault| first.row < fault.row)
            {
                fault = Some(first);
            }
        }
        Ok(Given {
            fault: fault.map(|fault| fault.error),
            ..Given::default()
        })
    }

    fn more(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.give(cx)
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        if self.groups.is_none() && self.count == 0 {
            // G3.
            self.count = 1;
            for kept in &mut self.calls {
                let input = Input {
                    argument: None,
                    rows: &[],
                };
                kept.states.prepare(input, 1)?;
            }
        }
        self.give(cx)
    }

    fn reset(&mut self) {
        if let Some(groups) = &mut self.groups {
            groups.clear();
        }
        for kept in &mut self.calls {
            kept.states.truncate(0);
            if let Some(seen) = &mut kept.seen {
                seen.clear();
            }
        }
        (self.count, self.given) = (0, 0);
    }
}
