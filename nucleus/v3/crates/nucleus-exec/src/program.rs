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
//! No step holds another, so neither building, running nor dropping a program recurses. Its
//! lists are as long as the statement's text makes them, and charged to the account that
//! [`Builder::new`] is given.

use std::sync::Arc;

use crate::error::ExecError;
use crate::functions::{Function, Volatility};
use crate::memory::{Account, List};
use crate::types::Type;
use crate::vector::{Form, Kind, Vector};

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
        function: &'static Function,
        /// Where the types of its arguments begin in [`Program::types`].
        types: usize,
        /// How many it is called with ([`Function::takes`]).
        args: usize,
        result: Type,
        form: Form,
    },
    /// A value for every row to start from: NULL, or a bool.
    Blank {
        to: Reg,
        form: Form,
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

/// Where the form of a register's values is known from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shape {
    Form(Form),
    /// The column of the batch.
    Column(usize),
    /// The parameter.
    Parameter(usize),
}

/// A program and where its results are.
#[derive(Debug)]
pub struct Program {
    pub(crate) steps: List<Step>,
    pub(crate) types: List<Type>,
    pub(crate) outputs: List<(Reg, Shape)>,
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
#[derive(Debug)]
pub struct Builder {
    steps: List<Step>,
    types: List<Type>,
    /// What each register that was ever pushed holds.
    holds: List<(Holds, Shape)>,
    top: usize,
    registers: usize,
    /// For each open [`Builder::open`], the register pushed first since, and the last of the
    /// refinements that jump to its end: until it is known, each names the one before it.
    open: List<(Reg, usize)>,
    saves: usize,
    volatile: bool,
    outputs: List<(Reg, Shape)>,
    broken: bool,
    /// The first refusal of memory. What was pushed since is lost, and [`Builder::refused`] and
    /// [`Builder::finish`] give this.
    refused: Option<ExecError>,
}

/// No refinement, and the end of a [`Builder::filter`], which has none.
pub(crate) const NOWHERE: usize = usize::MAX;

const BOOL: Shape = Shape::Form(Form::Scalar(Kind::Bool));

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
    /// An empty program, whose lists `account` pays for.
    pub fn new(account: &Arc<dyn Account>) -> Builder {
        Builder {
            steps: List::new(account),
            types: List::new(account),
            holds: List::new(account),
            top: 0,
            registers: 0,
            open: List::new(account),
            saves: 0,
            volatile: false,
            outputs: List::new(account),
            broken: false,
            refused: None,
        }
    }

    fn granted(&mut self, done: Result<(), ExecError>) {
        if let Err(refused) = done {
            self.refused.get_or_insert(refused);
        }
    }

    fn step(&mut self, step: Step) {
        let done = self.steps.push(step);
        self.granted(done);
    }

    fn shape(&self, reg: Reg) -> Shape {
        // A register that is not there is refused where it is read.
        let holds = self.holds.get(reg);
        holds.map_or(BOOL, |(_, shape)| *shape)
    }

    /// The register pushed last.
    pub fn last(&self) -> Reg {
        self.top.saturating_sub(1)
    }

    fn push(&mut self, shape: Shape, step: impl FnOnce(Reg) -> Step) {
        let to = self.top;
        self.step(step(to));
        // What lies below an open part has a value for more rows than the part's.
        self.broken |= self.open.last().is_some_and(|(first, _)| to < *first);
        self.holds.truncate(to);
        let done = self.holds.push((Holds::Value, shape));
        self.granted(done);
        self.top += 1;
        self.registers = self.registers.max(self.top);
    }

    /// Take `count` registers off and give the first of them.
    fn pop(&mut self, count: usize) -> Reg {
        self.broken |= count > self.top;
        self.top = self.top.saturating_sub(count);
        // An output stays where it is.
        self.broken |= self.outputs.last().is_some_and(|(reg, _)| *reg >= self.top);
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
        self.broken |= reg >= self.top || matches!(self.holds.get(reg), Some((Holds::Part, _)));
    }

    fn write(&mut self, reg: Reg) {
        self.broken |= reg >= self.top || !matches!(self.holds.get(reg), Some((Holds::Blank, _)));
    }

    /// Push a column.
    pub fn column(&mut self, column: usize) {
        self.push(Shape::Column(column), |to| Step::Column { to, column });
    }

    /// Push a constant, a vector of one row.
    pub fn constant(&mut self, value: Arc<Vector>) {
        self.broken |= !value.is_constant();
        let shape = Shape::Form(value.form());
        self.push(shape, |to| Step::Constant { to, value });
    }

    /// Push a parameter.
    pub fn parameter(&mut self, index: usize) {
        self.push(Shape::Parameter(index), |to| Step::Parameter { to, index });
    }

    /// Push the value a register holds again, without evaluating it again. A
    /// [`Builder::blank`] is not written into after this.
    pub fn again(&mut self, from: Reg) {
        self.read(from);
        self.given(from);
        self.push(self.shape(from), |to| Step::Again { to, from });
    }

    /// Nothing is written into a register that something else holds.
    fn given(&mut self, reg: Reg) {
        if let Some((holds @ Holds::Blank, _)) = self.holds.get_mut(reg) {
            *holds = Holds::Value;
        }
    }

    /// Call a function with the values pushed last, one for each of `types`, which are as
    /// many as the function takes (F4).
    pub fn call(&mut self, function: &'static Function, types: &[Type], result: Type) {
        self.volatile |= function.volatility == Volatility::Volatile;
        self.broken |= !function.takes(types.len());
        let Some(form) = result.form() else {
            self.broken = true;
            return;
        };
        self.take(types.len());
        let first = self.types.len();
        let done = self.types.extend(types.iter().copied());
        self.granted(done);
        self.push(Shape::Form(form), |to| Step::Call {
            to,
            function,
            types: first,
            args: types.len(),
            result,
            form,
        });
        // The result is computed beside the arguments.
        self.registers = self.registers.max(self.top + types.len());
    }

    /// Push a value for every row to start from, to [`Builder::fold`] or
    /// [`Builder::copy_to`] others into.
    pub fn blank(&mut self, form: impl Into<Form>, value: Option<bool>) {
        let form = form.into();
        self.push(Shape::Form(form), |to| Step::Blank { to, form, value });
        if let Some((holds, _)) = self.holds.last_mut() {
            *holds = Holds::Blank;
        }
    }

    /// NOT of the last value.
    pub fn not(&mut self) {
        self.take(1);
        self.push(BOOL, |to| Step::Not { to });
    }

    /// An `IS` test of the last value.
    pub fn is(&mut self, test: Test) {
        self.take(1);
        self.push(BOOL, |to| Step::Is { to, test });
    }

    /// AND or OR the last value into the one below it, which a [`Builder::blank`] made.
    pub fn fold(&mut self, and: bool) {
        let to = self.take(1).saturating_sub(1);
        self.write(to);
        self.step(Step::Fold { to, and });
    }

    /// Take the last value off and copy it into a register that a [`Builder::blank`] made.
    pub fn copy_to(&mut self, to: Reg) {
        let from = self.take(1);
        self.write(to);
        self.step(Step::Copy { to, from });
    }

    /// Take the last value off.
    pub fn forget(&mut self) {
        self.pop(1);
    }

    /// `IS DISTINCT FROM` of two values and their equality, pushed in this order.
    pub fn distinct(&mut self) {
        self.take(3);
        self.push(BOOL, |to| Step::Distinct { to });
    }

    /// NULLIF: the first of two values, NULL where their equality, pushed after them, is true.
    pub fn null_where(&mut self) {
        let first = self.take(3);
        self.push(self.shape(first), |to| Step::NullWhere { to });
    }

    /// Put the selection aside until [`Builder::close`].
    pub fn open(&mut self) {
        self.step(Step::Save);
        let done = self.open.push((self.top, NOWHERE));
        self.granted(done);
        self.saves = self.saves.max(self.open.len());
    }

    /// Narrow the selection by a register, going to the end of the open part when none is left.
    pub fn refine(&mut self, by: Reg, keep: Keep) {
        self.read(by);
        let here = self.steps.len();
        let end = match self.open.last_mut() {
            Some((_, last)) => std::mem::replace(last, here),
            None => {
                self.broken = true;
                NOWHERE
            }
        };
        self.step(Step::Refine { by, keep, end });
    }

    /// Take back the selection of the last [`Builder::open`].
    pub fn close(&mut self) {
        let here = self.steps.len();
        let (first, mut jump) = self.open.pop().unwrap_or_else(|| {
            self.broken = true;
            (self.top, NOWHERE)
        });
        self.broken |= self.top < first;
        for (holds, _) in self.holds.iter_mut().take(self.top).skip(first) {
            *holds = Holds::Part;
        }
        while let Some(Step::Refine { end, .. }) = self.steps.get_mut(jump) {
            jump = std::mem::replace(end, here);
        }
        self.step(Step::Restore);
    }

    /// Drop the last value, a condition: the rows where it is not true are no rows from here
    /// on, for the steps that follow and for what the program gives.
    pub fn filter(&mut self) {
        self.broken |= !self.open.is_empty();
        let by = self.take(1);
        self.step(Step::Refine {
            by,
            keep: Keep::True,
            end: NOWHERE,
        });
    }

    /// The value pushed last is the program's next result. It is not taken off after this.
    pub fn output(&mut self) {
        self.broken |= !self.open.is_empty();
        let last = self.last();
        self.read(last);
        self.given(last);
        let done = self.outputs.push((last, self.shape(last)));
        self.granted(done);
    }

    /// The first refusal of memory there was. Whoever builds from a statement asks after each
    /// step and stops: a short text can be a program without an end, for the operand of each
    /// BETWEEN inside another is in it twice.
    pub fn refused(&self) -> Result<(), ExecError> {
        match &self.refused {
            Some(refused) => Err(refused.clone()),
            None => Ok(()),
        }
    }

    /// The program, or the first refusal of memory there was.
    pub fn finish(self) -> Result<Program, ExecError> {
        self.refused()?;
        if self.broken || !self.open.is_empty() {
            return Err(ExecError::Internal(
                "an expression program that is not well formed",
            ));
        }
        Ok(Program {
            steps: self.steps,
            types: self.types,
            outputs: self.outputs,
            registers: self.registers,
            saves: self.saves,
            volatile: self.volatile,
        })
    }
}
