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
use crate::memory::{Account, List};
use crate::program::{Keep, NOWHERE, Program, Reg, Shape, Step, Test};
use crate::types::Type;
use crate::vector::{Form, Kind, Vector};

/// What a program gave for a batch.
#[derive(Debug)]
pub struct Outcome {
    /// The rows that passed every filter and stand before the fault.
    pub rows: List<u16>,
    /// The program's outputs, for those rows. Each is of its own form also when there is no
    /// row, so that a caller may ask for its cells before it looks at the rows.
    pub columns: List<Arc<Vector>>,
    /// The first row's error, and none of an earlier row.
    pub fault: Option<Fault>,
}

/// The registers of one program, kept from batch to batch so that their buffers are used
/// again. An evaluator that is given another program starts afresh.
#[derive(Debug, Default)]
pub struct Evaluator {
    held: Option<Held>,
}

/// What an evaluator holds from one batch to the next, each list charged to the statement.
#[derive(Debug)]
struct Held {
    /// The program's, and one that stays empty.
    registers: List<Arc<Vector>>,
    /// Which of them hold a vector that this evaluator made, not a column of the input, a
    /// constant or a parameter.
    made: List<bool>,
    /// The selection, and those put aside, the current one last.
    selections: List<List<u16>>,
    /// How many of them are in use.
    depth: usize,
    /// The rows of a call where no argument is NULL.
    present: List<u16>,
    /// Vectors nobody else holds, to be written again: as many as there is room for.
    spare: List<Arc<Vector>>,
    /// The outputs given that it made, taken back when nobody holds them any more.
    lent: List<Arc<Vector>>,
    fault: Option<Fault>,
}

const BOOL: Form = Form::Scalar(Kind::Bool);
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
        let outcome = self.attempt(program, batch, cx);
        if outcome.is_err() {
            // The rows come again in halves, and want all that this holds: buffers for more
            // rows than are left, and the text of an earlier row's error.
            self.held = None;
        }
        outcome
    }

    fn attempt(
        &mut self,
        program: &Program,
        batch: &Batch,
        cx: &Context,
    ) -> Result<Outcome, ExecError> {
        let fits = self.held.take().filter(|held| {
            held.registers.len() == program.registers + 1
                && held.selections.len() == program.saves + 1
        });
        let held = match fits {
            Some(held) => held,
            None => Held::new(program, &cx.account)?,
        };
        let held = self.held.insert(held);
        if held.begin(batch).is_err() {
            // What is kept for the next batch goes before one is refused.
            held.spare.truncate(0);
            held.lent.truncate(0);
            held.begin(batch)?;
        }
        held.steps(program, batch, cx)?;
        let outcome = held.outcome(program, cx)?;
        // No register holds a column of the input, or an output, from one run to the next.
        for reg in 0..program.registers {
            held.put(reg, Arc::clone(held.get(program.registers)?), false);
        }
        Ok(outcome)
    }
}

impl Held {
    fn new(program: &Program, account: &Arc<dyn Account>) -> Result<Held, ExecError> {
        let (registers, outputs) = (program.registers + 1, program.outputs.len());
        let nothing = Arc::new(Vector::new(Kind::Bool, 0, account)?);
        let mut held = Held {
            registers: List::of((0..registers).map(|_| Arc::clone(&nothing)), account)?,
            made: List::of((0..registers).map(|_| false), account)?,
            selections: List::of((0..program.saves + 1).map(|_| List::new(account)), account)?,
            depth: 0,
            present: List::new(account),
            spare: List::new(account),
            lent: List::new(account),
            fault: None,
        };
        held.spare.room(registers + outputs)?;
        held.lent.room(outputs)?;
        Ok(held)
    }

    /// Make ready for the rows of `batch`.
    fn begin(&mut self, batch: &Batch) -> Result<(), ExecError> {
        while let Some(vector) = self.lent.pop() {
            self.keep(vector);
        }
        for rows in self.selections.iter_mut().chain([&mut self.present]) {
            // The room for every row, so that no step is refused it.
            rows.truncate(0);
            rows.room(batch.len())?;
        }
        self.depth = 0;
        self.fault = None;
        batch.rows_into(&mut self.selections[0])
    }

    fn outcome(&mut self, program: &Program, cx: &Context) -> Result<Outcome, ExecError> {
        let rows = List::of(self.selections[0].iter().copied(), &cx.account)?;
        let mut columns = List::new(&cx.account);
        columns.room(program.outputs.len())?;
        for (reg, _) in program.outputs.iter() {
            columns.push(Arc::clone(self.get(*reg)?))?;
        }
        for ((reg, _), column) in program.outputs.iter().zip(columns.iter()) {
            // Not a column of the input: its memory is the input's to give back.
            if self.made[*reg] {
                self.lent.push(Arc::clone(column))?;
            }
        }
        Ok(Outcome {
            rows,
            columns,
            fault: self.fault.take(),
        })
    }

    /// Keep a vector to write again, when nobody else holds it and there is room.
    fn keep(&mut self, mut vector: Arc<Vector>) {
        if Arc::get_mut(&mut vector).is_some() && self.spare.has_room() {
            // Granted, for there is room.
            let _ = self.spare.push(vector);
        }
    }

    fn get(&self, reg: Reg) -> Result<&Arc<Vector>, ExecError> {
        self.registers.get(reg).ok_or(EMPTY)
    }

    /// Put a vector in a register, `made` here or not, and keep the one that was there when
    /// nobody else has it.
    fn put(&mut self, reg: Reg, vector: Arc<Vector>, made: bool) {
        self.made[reg] = made;
        let old = std::mem::replace(&mut self.registers[reg], vector);
        self.keep(old);
    }

    /// A vector to write: one that was used before, or a new one.
    fn fresh(&mut self, form: Form, len: usize, cx: &Context) -> Result<Arc<Vector>, ExecError> {
        for at in (0..self.spare.len()).rev() {
            if writable(&mut self.spare[at])?.reuse(form, len) {
                let last = self.spare.len() - 1;
                self.spare.swap(at, last);
                return self.spare.pop().ok_or(EMPTY);
            }
        }
        // What does not fit would only keep its memory.
        self.spare.truncate(0);
        Ok(Arc::new(Vector::new(form, len, &cx.account)?))
    }

    /// E1: from now on there are no rows from the fault's on.
    fn stop_at(&mut self, fault: Fault) {
        for rows in &mut self.selections[..=self.depth] {
            let left = before(rows, fault.row).len();
            rows.truncate(left);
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
                    function,
                    types,
                    result,
                    form,
                } => {
                    let types = program.types.get(*types..*types + function.args);
                    let types = types.ok_or(EMPTY)?;
                    let mut out = self.fresh(*form, len, cx)?;
                    match self.call(*to, function, types, writable(&mut out)?, *result, cx) {
                        Ok(()) => {}
                        Err(Stop::Fault(fault)) => self.stop_at(fault),
                        Err(Stop::Whole(error)) => return Err(error),
                    }
                    self.put(*to, out, true);
                }
                Step::Blank { to, form, value } => {
                    let mut out = self.fresh(*form, len, cx)?;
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
                    let own = writable(&mut self.registers[*to])?;
                    for row in self.selections[self.depth]
                        .iter()
                        .map(|row| usize::from(*row))
                    {
                        own.copy(row, &from, row)?;
                    }
                }
                Step::Not { to } => {
                    let out = self.fresh(BOOL, len, cx)?;
                    self.each(*to, out, |a, row| {
                        Ok(if a.is_null(row) {
                            None
                        } else {
                            Some(!truth(a, row)?)
                        })
                    })?;
                }
                Step::Is { to, test } => {
                    let out = self.fresh(BOOL, len, cx)?;
                    let test = *test;
                    self.each(*to, out, |a, row| Ok(Some(is(a, row, test)?)))?;
                }
                Step::Distinct { to } => {
                    let out = self.fresh(BOOL, len, cx)?;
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
                    let mut out = self.fresh(from.form(), len, cx)?;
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
                    next.truncate(0);
                    next.extend(low[self.depth].iter().copied())?;
                    self.depth += 1;
                }
                Step::Restore => self.depth = self.depth.checked_sub(1).ok_or(EMPTY)?,
                Step::Refine { by, keep, end } => {
                    let by = Arc::clone(self.get(*by)?);
                    let rows = &mut self.selections[self.depth];
                    refine(rows, &by, *keep)?;
                    if rows.is_empty() && *end != NOWHERE {
                        at = *end;
                    }
                }
            }
            // No row is left, now or after a Restore.
            if self.selections[0].is_empty() {
                return self.blanks(program, batch, cx);
            }
        }
        Ok(())
    }

    /// Outputs for a batch whose every row is gone: a column of the right length each.
    fn blanks(&mut self, program: &Program, batch: &Batch, cx: &Context) -> Result<(), ExecError> {
        for (reg, shape) in program.outputs.iter() {
            let form = match shape {
                Shape::Form(form) => *form,
                Shape::Column(column) => batch.columns().get(*column).ok_or(EMPTY)?.form(),
                Shape::Parameter(index) => cx.parameters.get(*index).ok_or(EMPTY)?.form(),
            };
            let blank = self.fresh(form, batch.len(), cx)?;
            self.put(*reg, blank, true);
        }
        Ok(())
    }

    fn call(
        &mut self,
        to: Reg,
        function: &Function,
        types: &[Type],
        out: &mut Vector,
        result: Type,
        cx: &Context,
    ) -> Result<(), Stop> {
        let args = self.registers.get(to..to + types.len()).ok_or(EMPTY)?;
        let mut rows = &self.selections[self.depth][..];
        if function.strict && args.iter().any(|arg| arg.valid().is_some()) {
            self.present.truncate(0);
            let present = |row: &u16| !args.iter().any(|arg| arg.is_null(usize::from(*row)));
            for row in rows.iter().copied().filter(present) {
                self.present.push(row)?;
            }
            if self.present.len() < rows.len() {
                out.set_nulls_of(args, bound(rows))?;
            }
            rows = &self.present;
        }
        function.call(&mut Call::new(args, types, rows, out, result, cx))
    }

    /// Three-valued AND or OR of `to + 1` into `to`, where a NULL stays
    /// until a value that decides comes (PG 17 `EEOP_BOOL_AND_STEP`).
    fn fold(&mut self, to: Reg, and: bool) -> Result<(), ExecError> {
        let from = Arc::clone(self.get(to + 1)?);
        let own = writable(&mut self.registers[to])?;
        for row in self.selections[self.depth]
            .iter()
            .map(|row| usize::from(*row))
        {
            if from.is_null(row) {
                own.set_null(row, true)?;
            } else if truth(&from, row)? != and {
                own.cells_mut::<bool>()?[row] = !and;
                own.set_null(row, false)?;
            }
        }
        Ok(())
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
fn refine(rows: &mut List<u16>, by: &Vector, keep: Keep) -> Result<(), ExecError> {
    let mut kept = 0;
    let mut pass = |test: &mut dyn FnMut(usize) -> bool| {
        let rows = &mut rows[..];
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
