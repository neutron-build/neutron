//! The evaluator: it runs a [`Program`] over a batch.
//!
//! Invariants owned:
//! - **E1** — the fault reported is the one PG 17's row-at-a-time executor would raise: of
//!   the first row that has one, and of that row the first in the order of the steps (P1).
//!   A step's fault at row r ends the program for r and every later row; the rows before go
//!   on, and a fault of one of them takes its place.
//! - **E2** — a step computes the rows of the selection and raises for no other.
//! - **E3** — an argument of a strict function that is NULL keeps the row from the kernel
//!   and from nothing before it: all the arguments were evaluated.

use std::sync::Arc;

use crate::batch::{Batch, before, bound};
use crate::context::Context;
use crate::error::ExecError;
use crate::functions::{Call, Fault, Function, Stop};
use crate::memory::Reservation;
use crate::program::{Keep, Program, Reg, Step, Test};
use crate::vector::{Kind, Vector};

/// What a program gave for a batch.
#[derive(Debug)]
pub struct Outcome {
    /// The rows that passed every filter and stand before the fault.
    pub rows: Vec<u16>,
    /// The program's outputs, for those rows.
    pub columns: Vec<Arc<Vector>>,
    /// The first row's error, and none of an earlier row.
    pub fault: Option<Fault>,
}

/// The registers of one program, kept from batch to batch so that their buffers are used
/// again. An evaluator that is given another program starts afresh.
#[derive(Debug, Default)]
pub struct Evaluator {
    /// The program's, and one that stays empty.
    registers: Vec<Arc<Vector>>,
    /// Which of them hold a vector that this evaluator made, not a column of the input, a
    /// constant or a parameter.
    made: Vec<bool>,
    /// The selection, and those put aside, the current one last.
    selections: Vec<Vec<u16>>,
    /// How many of them are in use.
    depth: usize,
    /// The rows of a call where no argument is NULL.
    present: Vec<u16>,
    /// Vectors nobody else holds, to be written again.
    spare: Vec<Arc<Vector>>,
    /// The outputs given that it made, taken back when nobody holds them any more.
    lent: Vec<Arc<Vector>>,
    fault: Option<Fault>,
    /// What the selections and the lists above are charged with.
    memory: Option<Reservation>,
}

const EMPTY: ExecError = ExecError::Internal("a register or a column that is not there");

impl Evaluator {
    /// A new one.
    pub fn new() -> Evaluator {
        Evaluator::default()
    }

    /// Run `program` over the rows of `batch`.
    ///
    /// An error is one of the whole batch: [`ExecError::OutOfMemory`], for which the caller
    /// tries fewer rows, or a broken plan. A row's own error is in the [`Outcome`].
    pub fn run(
        &mut self,
        program: &Program,
        batch: &Batch,
        cx: &Context,
    ) -> Result<Outcome, ExecError> {
        let (registers, outputs) = (program.registers + 1, program.outputs.len());
        if self.registers.len() != registers || self.selections.len() != program.saves + 1 {
            *self = Evaluator::new();
        }
        let held = self
            .memory
            .get_or_insert_with(|| Reservation::new(&cx.account));
        // A selection for each that is put aside, the current one and `present`; the
        // registers, as many spare vectors and the outputs that come back to them.
        let wanted = (program.saves + 2) * (batch.len() * size_of::<u16>() + size_of::<Vec<u16>>())
            + 2 * (registers + outputs) * size_of::<Arc<Vector>>()
            + registers;
        let more = wanted.saturating_sub(held.bytes());
        if held.grow(more).is_err() {
            // What is kept for the next batch goes before one is refused.
            self.spare.clear();
            self.lent.clear();
            held.grow(more)?;
        }
        if self.registers.is_empty() {
            let nothing = Arc::new(Vector::new(Kind::Bool, 0, &cx.account)?);
            self.registers = vec![nothing; registers];
            self.made = vec![false; registers];
            self.spare.reserve_exact(registers + outputs);
            self.lent.reserve_exact(outputs);
            self.selections = vec![Vec::new(); program.saves + 1];
        }
        self.spare.extend(self.lent.drain(..).filter_map(own));
        for rows in self.selections.iter_mut().chain([&mut self.present]) {
            // No more than was charged: left to itself a list takes twice what it needs.
            rows.clear();
            rows.reserve_exact(batch.len());
        }
        self.depth = 0;
        self.fault = None;
        batch.rows_into(&mut self.selections[0]);
        let done = self.steps(program, batch, cx);
        let outcome = done.and_then(|()| {
            let columns = program.outputs.iter().map(|reg| self.get(*reg).cloned());
            Ok(Outcome {
                rows: self.selections[0].clone(),
                columns: columns.collect::<Result<_, _>>()?,
                fault: self.fault.take(),
            })
        });
        if let Ok(outcome) = &outcome {
            // Not a column of the input: its memory is the input's to give back.
            let made = program.outputs.iter().map(|reg| self.made[*reg]);
            let columns = outcome.columns.iter().zip(made);
            self.lent.extend(
                columns
                    .filter(|(_, made)| *made)
                    .map(|(c, _)| Arc::clone(c)),
            );
        }
        // No register holds a column of the input, or an output, from one run to the next.
        for reg in 0..program.registers {
            self.put(reg, Arc::clone(self.get(program.registers)?), false);
        }
        if outcome.is_err() {
            // The rows come again in halves, and want what these hold.
            self.spare.clear();
        }
        outcome
    }

    fn get(&self, reg: Reg) -> Result<&Arc<Vector>, ExecError> {
        self.registers.get(reg).ok_or(EMPTY)
    }

    /// Put a vector in a register, `made` here or not, and keep the one that was there when
    /// nobody else has it.
    fn put(&mut self, reg: Reg, vector: Arc<Vector>, made: bool) {
        self.made[reg] = made;
        let old = std::mem::replace(&mut self.registers[reg], vector);
        if self.spare.len() < self.registers.len() {
            self.spare.extend(own(old));
        }
    }

    /// A vector to write: one that was used before, or a new one.
    fn fresh(&mut self, kind: Kind, len: usize, cx: &Context) -> Result<Arc<Vector>, ExecError> {
        for at in (0..self.spare.len()).rev() {
            if writable(&mut self.spare[at])?.reuse(kind, len) {
                return Ok(self.spare.swap_remove(at));
            }
        }
        // What does not fit would only keep its memory.
        self.spare.clear();
        Ok(Arc::new(Vector::new(kind, len, &cx.account)?))
    }

    /// E1: from now on there are no rows from the fault's on.
    fn stop_at(&mut self, fault: Fault) {
        for rows in &mut self.selections[..=self.depth] {
            rows.truncate(before(rows, fault.row).len());
        }
        self.fault = Some(fault);
    }

    fn steps(&mut self, program: &Program, batch: &Batch, cx: &Context) -> Result<(), ExecError> {
        let len = batch.len();
        let mut at = 0;
        while let Some(step) = program.steps.get(at) {
            at += 1;
            match step {
                Step::Column { to, column } => {
                    let column = batch.columns().get(*column).ok_or(EMPTY)?;
                    self.put(*to, Arc::clone(column), false);
                }
                Step::Constant { to, value } => self.put(*to, Arc::clone(value), false),
                Step::Parameter { to, index } => {
                    let value = cx.parameters.get(*index).filter(|v| v.is_constant());
                    self.put(*to, Arc::clone(value.ok_or(EMPTY)?), false);
                }
                Step::Again { to, from } => {
                    self.put(*to, Arc::clone(self.get(*from)?), self.made[*from]);
                }
                Step::Call {
                    to,
                    count,
                    function,
                    result,
                } => {
                    let mut out = self.fresh(*result, len, cx)?;
                    match self.call(*to, *count, function, writable(&mut out)?, cx) {
                        Ok(()) => {}
                        Err(Stop::Fault(fault)) => self.stop_at(fault),
                        Err(Stop::Whole(error)) => return Err(error),
                    }
                    self.put(*to, out, true);
                }
                Step::Blank { to, kind, value } => {
                    let mut out = self.fresh(*kind, len, cx)?;
                    let blank = writable(&mut out)?;
                    match value {
                        None => blank.set_all_null()?,
                        Some(value) => blank.cells_mut::<bool>()?.fill(*value),
                    }
                    self.put(*to, out, true);
                }
                Step::Fold { to, and } => self.fold(*to, *and)?,
                Step::Copy { to, from } => {
                    let from = Arc::clone(self.get(*from)?);
                    let rows = std::mem::take(&mut self.selections[self.depth]);
                    let copied = writable(&mut self.registers[*to]).and_then(|own| {
                        rows.iter().try_for_each(|row| {
                            own.copy(usize::from(*row), &from, usize::from(*row))
                        })
                    });
                    self.selections[self.depth] = rows;
                    copied?;
                }
                Step::Not { to } => {
                    let out = self.fresh(Kind::Bool, len, cx)?;
                    self.each(*to, out, |a, row| {
                        Ok(if a.is_null(row) {
                            None
                        } else {
                            Some(!truth(a, row)?)
                        })
                    })?;
                }
                Step::Is { to, test } => {
                    let out = self.fresh(Kind::Bool, len, cx)?;
                    let test = *test;
                    self.each(*to, out, |a, row| Ok(Some(is(a, row, test)?)))?;
                }
                Step::Distinct { to } => {
                    let out = self.fresh(Kind::Bool, len, cx)?;
                    let (b, equal) = (
                        Arc::clone(self.get(*to + 1)?),
                        Arc::clone(self.get(*to + 2)?),
                    );
                    self.each(*to, out, |a, row| {
                        Ok(Some(match (a.is_null(row), b.is_null(row)) {
                            (false, false) => !is(&equal, row, Test::True)?,
                            (a, b) => a != b,
                        }))
                    })?;
                }
                Step::NullWhere { to } => {
                    let by = Arc::clone(self.get(*to + 2)?);
                    let from = Arc::clone(self.get(*to)?);
                    // The value may be a column's or a constant's: it is copied, not written.
                    let mut out = match from.kind() {
                        Some(kind) => self.fresh(kind, len, cx)?,
                        None => return Err(ExecError::NotSupported("NULLIF of an array".into())),
                    };
                    let result = writable(&mut out)?;
                    for row in self.selections[self.depth]
                        .iter()
                        .map(|row| usize::from(*row))
                    {
                        if is(&by, row, Test::True)? {
                            result.set_null(row, true)?;
                        } else {
                            result.copy(row, &from, row)?;
                        }
                    }
                    self.put(*to, out, true);
                }
                Step::Save => {
                    let (low, high) = self.selections.split_at_mut(self.depth + 1);
                    let next = high.first_mut().ok_or(EMPTY)?;
                    next.clear();
                    next.extend_from_slice(&low[self.depth]);
                    self.depth += 1;
                }
                Step::Restore => self.depth = self.depth.checked_sub(1).ok_or(EMPTY)?,
                Step::Refine { by, keep, end } => {
                    let by = Arc::clone(self.get(*by)?);
                    let rows = &mut self.selections[self.depth];
                    refine(rows, &by, *keep)?;
                    if rows.is_empty() && *end != usize::MAX {
                        at = *end;
                    }
                }
            }
            // No row is left, now or after a Restore.
            if self.selections[0].is_empty() {
                return self.blanks(program, len, cx);
            }
        }
        Ok(())
    }

    /// Outputs for a batch whose every row is gone: a column of the right length each.
    fn blanks(&mut self, program: &Program, len: usize, cx: &Context) -> Result<(), ExecError> {
        for reg in &program.outputs {
            let blank = self.fresh(Kind::Bool, len, cx)?;
            self.put(*reg, blank, true);
        }
        Ok(())
    }

    fn call(
        &mut self,
        to: Reg,
        count: usize,
        function: &Function,
        out: &mut Vector,
        cx: &Context,
    ) -> Result<(), Stop> {
        let args = self.registers.get(to..to + count).ok_or(EMPTY)?;
        let mut rows = self.selections[self.depth].as_slice();
        if function.strict && args.iter().any(|arg| arg.valid().is_some()) {
            self.present.clear();
            let present = |row: &u16| !args.iter().any(|arg| arg.is_null(usize::from(*row)));
            self.present.extend(rows.iter().copied().filter(present));
            if self.present.len() < rows.len() {
                out.set_nulls_of(args, bound(rows))?;
            }
            rows = &self.present;
        }
        if rows.is_empty() {
            return Ok(());
        }
        (function.kernel)(&mut Call {
            args,
            rows,
            out,
            cx,
        })
    }

    /// Three-valued AND or OR of `to + 1` into `to`, where a NULL stays
    /// until a value that decides comes (PG 17 `EEOP_BOOL_AND_STEP`).
    fn fold(&mut self, to: Reg, and: bool) -> Result<(), ExecError> {
        let from = Arc::clone(self.get(to + 1)?);
        let rows = std::mem::take(&mut self.selections[self.depth]);
        let mut step = || {
            let own = writable(&mut self.registers[to])?;
            for row in rows.iter().map(|row| usize::from(*row)) {
                if from.is_null(row) {
                    own.set_null(row, true)?;
                } else if truth(&from, row)? != and {
                    own.cells_mut::<bool>()?[row] = !and;
                    own.set_null(row, false)?;
                }
            }
            Ok(())
        };
        let done = step();
        self.selections[self.depth] = rows;
        done
    }

    fn each(
        &mut self,
        to: Reg,
        mut out: Arc<Vector>,
        f: impl Fn(&Vector, usize) -> Result<Option<bool>, ExecError>,
    ) -> Result<(), ExecError> {
        let from = Arc::clone(self.get(to)?);
        let result = writable(&mut out)?;
        for row in self.selections[self.depth]
            .iter()
            .map(|row| usize::from(*row))
        {
            match f(&from, row)? {
                Some(value) => result.cells_mut::<bool>()?[row] = value,
                None => result.set_null(row, true)?,
            }
        }
        self.put(to, out, true);
        Ok(())
    }
}

/// The vector, when nobody else holds it.
fn own(mut vector: Arc<Vector>) -> Option<Arc<Vector>> {
    Arc::get_mut(&mut vector).is_some().then_some(vector)
}

fn writable(vector: &mut Arc<Vector>) -> Result<&mut Vector, ExecError> {
    Arc::get_mut(vector).ok_or(ExecError::Internal("a vector written that others hold"))
}

/// The bool of a row that is not NULL.
fn truth(vector: &Vector, row: usize) -> Result<bool, ExecError> {
    let cells = vector.cells::<bool>()?;
    cells.get(row * vector.stride()).copied().ok_or(EMPTY)
}

fn is(vector: &Vector, row: usize, test: Test) -> Result<bool, ExecError> {
    let null = vector.is_null(row);
    Ok(match test {
        Test::Null => null,
        Test::NotNull => !null,
        Test::True => !null && truth(vector, row)?,
        Test::NotTrue => null || !truth(vector, row)?,
        Test::False => !null && !truth(vector, row)?,
        Test::NotFalse => null || truth(vector, row)?,
    })
}

/// Narrow `rows` in place. Without a branch by row: which rows pass is what a processor
/// cannot foretell.
fn refine(rows: &mut Vec<u16>, by: &Vector, keep: Keep) -> Result<(), ExecError> {
    let mut kept = 0;
    let mut pass = |test: &mut dyn FnMut(usize) -> bool| {
        for at in 0..rows.len() {
            let row = rows[at];
            rows[kept] = row;
            kept += usize::from(test(usize::from(row)));
        }
    };
    let step = by.stride();
    match (keep, by.valid()) {
        (Keep::Null, valid) => pass(&mut |row| valid.is_some_and(|valid| !valid[row * step])),
        (keep, valid) => {
            let cells = by.cells::<bool>()?;
            let null = |row: usize| valid.is_some_and(|valid| !valid[row * step]);
            match keep {
                Keep::True => pass(&mut |row| cells[row * step] & !null(row)),
                Keep::NotTrue => pass(&mut |row| !cells[row * step] | null(row)),
                Keep::NotFalse => pass(&mut |row| cells[row * step] | null(row)),
                Keep::Null => {}
            }
        }
    }
    rows.truncate(kept);
    Ok(())
}
