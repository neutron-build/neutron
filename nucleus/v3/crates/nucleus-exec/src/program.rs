//! An expression list as a flat program: the steps in the order PG 17 evaluates them.
//!
//! Invariants owned:
//! - **P1** — the order of the steps is the order of evaluation within a row, and a step
//!   that a row's values can skip stands behind a `Step::Refine` that takes the row out.
//! - **P2** — a program is well formed: every register is written before it is read, and for
//!   every row it is read for; every `Step::Save` has its `Step::Restore`, every jump goes
//!   forward to one of these; what a step writes into, a `Step::Blank` made and nothing else
//!   holds. [`Builder`] makes no other.
//!
//! No step holds another, so neither building, running nor dropping a program recurses.

use std::sync::Arc;

use crate::error::ExecError;
use crate::functions::{Function, Volatility};
use crate::vector::{Kind, Vector};

/// A register: a vector while the program runs.
pub type Reg = usize;

/// The rows a `Step::Refine` keeps, by a bool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    /// Those where it is true.
    True,
    /// Those where it is false or NULL.
    NotTrue,
    /// Those where it is true or NULL.
    NotFalse,
    /// Those where it is NULL, of any type.
    Null,
}

/// What an `IS` test asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Test {
    /// `IS NULL`, of any type.
    Null,
    /// `IS NOT NULL`, of any type.
    NotNull,
    /// `IS TRUE`.
    True,
    /// `IS NOT TRUE`.
    NotTrue,
    /// `IS FALSE`.
    False,
    /// `IS NOT FALSE`.
    NotFalse,
}

/// One step. It computes the rows of the current selection and no other.
#[derive(Debug, Clone)]
pub(crate) enum Step {
    /// A column of the batch.
    Column { to: Reg, column: usize },
    /// A constant.
    Constant { to: Reg, value: Arc<Vector> },
    /// A parameter of the statement, from 0.
    Parameter { to: Reg, index: usize },
    /// The value of another register.
    Again { to: Reg, from: Reg },
    /// A call: arguments in the registers from `to` on, the result in `to`.
    Call {
        to: Reg,
        count: usize,
        function: &'static Function,
        result: Kind,
    },
    /// A value for every row to start from: NULL, or a bool.
    Blank {
        to: Reg,
        kind: Kind,
        value: Option<bool>,
    },
    /// AND (or OR) the bool in `to + 1` into the one in `to`.
    Fold { to: Reg, and: bool },
    /// Copy one register into another, which a `Blank` made.
    Copy { to: Reg, from: Reg },
    /// NOT.
    Not { to: Reg },
    /// An `IS` test.
    Is { to: Reg, test: Test },
    /// `IS DISTINCT FROM` of `to` and `to + 1`, whose equality is in `to + 2`.
    Distinct { to: Reg },
    /// NULL in `to` where the bool in `to + 2` is true.
    NullWhere { to: Reg },
    /// Put the current selection aside.
    Save,
    /// Narrow the current selection; when none is left go on at `end`.
    Refine { by: Reg, keep: Keep, end: usize },
    /// Take the selection put aside last back.
    Restore,
}

/// A program and where its results are.
#[derive(Debug, Clone)]
pub struct Program {
    pub(crate) steps: Vec<Step>,
    pub(crate) outputs: Vec<Reg>,
    pub(crate) registers: usize,
    pub(crate) saves: usize,
    pub(crate) volatile: bool,
}

impl Program {
    /// How many steps it has.
    pub fn len(&self) -> usize {
        self.steps.len()
    }

    /// Whether it has none.
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// Whether it calls a volatile function: its plan runs one row at a time (F3).
    pub fn is_volatile(&self) -> bool {
        self.volatile
    }
}

/// Builds a [`Program`] as a stack machine is driven: each value is pushed on the registers
/// and a call takes its arguments off them.
///
/// What was pushed since a [`Builder::open`] has a value for the rows of that part alone. So
/// once it is closed these values are only to be forgotten, and in the part nothing below
/// them is replaced: a result of the part goes into a [`Builder::blank`] made before it.
#[derive(Debug, Default)]
pub struct Builder {
    steps: Vec<Step>,
    /// What each register that was ever pushed holds.
    holds: Vec<Holds>,
    top: usize,
    registers: usize,
    /// For each open [`Builder::open`], the register pushed first since, and the refinements
    /// that jump to its end.
    open: Vec<(Reg, Vec<usize>)>,
    saves: usize,
    volatile: bool,
    outputs: Vec<Reg>,
    broken: bool,
}

/// What a register holds while a program is built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    /// A value for every row.
    Value,
    /// A value that a `Step::Fold` or a `Step::Copy` may still write into.
    Blank,
    /// A value for the rows of a part that is closed.
    Part,
}

impl Builder {
    /// An empty program.
    pub fn new() -> Builder {
        Builder::default()
    }

    /// The register pushed last.
    pub fn last(&self) -> Reg {
        self.top.saturating_sub(1)
    }

    fn push(&mut self, step: impl FnOnce(Reg) -> Step) {
        let to = self.top;
        self.steps.push(step(to));
        // What lies below an open part has a value for more rows than the part's.
        self.broken |= self.open.last().is_some_and(|(first, _)| to < *first);
        self.holds.truncate(to);
        self.holds.push(Holds::Value);
        self.top += 1;
        self.registers = self.registers.max(self.top);
    }

    /// Take `count` registers off and give the first of them.
    fn pop(&mut self, count: usize) -> Reg {
        self.broken |= count > self.top;
        self.top = self.top.saturating_sub(count);
        // An output stays where it is.
        self.broken |= self.outputs.last().is_some_and(|reg| *reg >= self.top);
        self.top
    }

    /// Take `count` values off that a step reads, and give the register of the first.
    fn take(&mut self, count: usize) -> Reg {
        for reg in self.top.saturating_sub(count)..self.top {
            self.read(reg);
        }
        self.pop(count)
    }

    fn read(&mut self, reg: Reg) {
        self.broken |= reg >= self.top || self.holds.get(reg) == Some(&Holds::Part);
    }

    fn write(&mut self, reg: Reg) {
        self.broken |= reg >= self.top || self.holds.get(reg) != Some(&Holds::Blank);
    }

    /// Push a column.
    pub fn column(&mut self, column: usize) {
        self.push(|to| Step::Column { to, column });
    }

    /// Push a constant, a vector of one row.
    pub fn constant(&mut self, value: Arc<Vector>) {
        self.broken |= !value.is_constant();
        self.push(|to| Step::Constant { to, value });
    }

    /// Push a parameter.
    pub fn parameter(&mut self, index: usize) {
        self.push(|to| Step::Parameter { to, index });
    }

    /// Push the value a register holds again, without evaluating it again. A
    /// [`Builder::blank`] is not written into after this.
    pub fn again(&mut self, from: Reg) {
        self.read(from);
        if let Some(holds @ Holds::Blank) = self.holds.get_mut(from) {
            *holds = Holds::Value;
        }
        self.push(|to| Step::Again { to, from });
    }

    /// Call a function with the `count` values pushed last.
    pub fn call(&mut self, function: &'static Function, count: usize, result: Kind) {
        self.volatile |= function.volatility == Volatility::Volatile;
        self.take(count);
        self.push(|to| Step::Call {
            to,
            count,
            function,
            result,
        });
        // The result is computed beside the arguments.
        self.registers = self.registers.max(self.top + count);
    }

    /// Push a value for every row to start from, to [`Builder::fold`] or
    /// [`Builder::copy_to`] others into.
    pub fn blank(&mut self, kind: Kind, value: Option<bool>) {
        self.push(|to| Step::Blank { to, kind, value });
        if let Some(holds) = self.holds.last_mut() {
            *holds = Holds::Blank;
        }
    }

    /// NOT of the last value.
    pub fn not(&mut self) {
        self.take(1);
        self.push(|to| Step::Not { to });
    }

    /// An `IS` test of the last value.
    pub fn is(&mut self, test: Test) {
        self.take(1);
        self.push(|to| Step::Is { to, test });
    }

    /// AND or OR the last value into the one below it, which a [`Builder::blank`] made.
    pub fn fold(&mut self, and: bool) {
        let to = self.take(1).saturating_sub(1);
        self.write(to);
        self.steps.push(Step::Fold { to, and });
    }

    /// Take the last value off and copy it into a register that a [`Builder::blank`] made.
    pub fn copy_to(&mut self, to: Reg) {
        let from = self.take(1);
        self.write(to);
        self.steps.push(Step::Copy { to, from });
    }

    /// Take the last value off.
    pub fn forget(&mut self) {
        self.pop(1);
    }

    /// `IS DISTINCT FROM` of two values and their equality, pushed in this order.
    pub fn distinct(&mut self) {
        self.take(3);
        self.push(|to| Step::Distinct { to });
    }

    /// NULLIF: the first of two values, NULL where their equality, pushed after them, is true.
    pub fn null_where(&mut self) {
        self.take(3);
        self.push(|to| Step::NullWhere { to });
    }

    /// Put the selection aside until [`Builder::close`].
    pub fn open(&mut self) {
        self.steps.push(Step::Save);
        self.open.push((self.top, Vec::new()));
        self.saves = self.saves.max(self.open.len());
    }

    /// Narrow the selection by a register, going to the end of the open part when none is left.
    pub fn refine(&mut self, by: Reg, keep: Keep) {
        self.read(by);
        match self.open.last_mut() {
            Some((_, jumps)) => jumps.push(self.steps.len()),
            None => self.broken = true,
        }
        self.steps.push(Step::Refine { by, keep, end: 0 });
    }

    /// Take back the selection of the last [`Builder::open`].
    pub fn close(&mut self) {
        let here = self.steps.len();
        let (first, jumps) = self.open.pop().unwrap_or_else(|| {
            self.broken = true;
            (self.top, Vec::new())
        });
        self.broken |= self.top < first;
        for holds in self.holds.iter_mut().take(self.top).skip(first) {
            *holds = Holds::Part;
        }
        for jump in jumps {
            if let Step::Refine { end, .. } = &mut self.steps[jump] {
                *end = here;
            }
        }
        self.steps.push(Step::Restore);
    }

    /// Drop the last value, a condition: the rows where it is not true are no rows from here
    /// on, for the steps that follow and for what the program gives.
    pub fn filter(&mut self) {
        self.broken |= !self.open.is_empty();
        let by = self.take(1);
        self.steps.push(Step::Refine {
            by,
            keep: Keep::True,
            end: usize::MAX,
        });
    }

    /// The value pushed last is the program's next result. It is not taken off after this.
    pub fn output(&mut self) {
        self.broken |= !self.open.is_empty();
        let last = self.last();
        self.read(last);
        if let Some(holds) = self.holds.get_mut(last) {
            *holds = Holds::Value;
        }
        self.outputs.push(last);
    }

    /// The program.
    pub fn finish(self) -> Result<Program, ExecError> {
        if self.broken || !self.open.is_empty() {
            return Err(ExecError::Internal(
                "an expression program that is not well formed",
            ));
        }
        Ok(Program {
            steps: self.steps,
            outputs: self.outputs,
            registers: self.registers,
            saves: self.saves,
            volatile: self.volatile,
        })
    }
}
