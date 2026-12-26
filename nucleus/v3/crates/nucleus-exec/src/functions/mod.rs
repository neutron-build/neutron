//! The functions a program calls: one row for each of PG 17's by its `pg_proc` OID, which
//! is the catalog's id of a built-in function (docs/C-2-binder.md §1.2).
//!
//! Invariants owned:
//! - **F1** — a kernel writes the cells of the rows it is given, or reports the fault of the
//!   *first* of them that has one, with every row before it written. It never reports one
//!   for another row; what it leaves in the cells of others has no meaning (V2). An error of a
//!   value that does not say whose it is ([`Stop::Whole`] with [`ExecError::Data`] or
//!   [`ExecError::NotSupported`]) is the kernel's mistake, and XX000: the rows before it would
//!   be lost.
//! - **F2** — a strict function's kernel is given only rows where no argument is NULL, and
//!   its result is NULL for the others. A kernel finds no row NULL in its result, whatever was
//!   there before.
//! - **F3** — a volatile function's kernel runs once for each row given, in their order.
//! - **F4** — a call has as many arguments as its function takes ([`Function::takes`]) and a
//!   type for each, and its vectors a cell for each row, so a kernel may read `args[n]` below
//!   [`Function::args`] and the cell of every row it is given.
//! - **F5** — a cancel is seen before every call. A kernel whose work for one row grows with the
//!   row's value (the elements of an array, the letters of a long text, the digits of a power)
//!   asks [`Context::interrupted`] as it goes, about once for a batch's worth of it.
//!
//! [`Function::call`] keeps F2 to F5 up to the kernel, for the evaluator and for a kernel that
//! calls another alike. There is no other way to a kernel, so no caller does any of it itself.
//!
//! A family of functions is one file with one table. No two families share a file, so the
//! cards that fill them run side by side. A cast's function is of its result's family, and what
//! hashes a value of any type is of `hash`.

pub mod array;
pub mod boolean;
pub mod datetime;
pub mod float;
pub mod hash;
pub mod int;
pub mod json;
pub mod numeric;
pub mod powers;
pub mod text;
pub mod uuid;

use std::sync::Arc;

use crate::batch::Rows;
use crate::context::Context;
use crate::error::ExecError;
use crate::memory::Account;
use crate::types::Type;
use crate::vector::{Cell, Vector};

/// The first row that failed, and its error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fault {
    /// The row.
    pub row: usize,
    /// Its error.
    pub error: ExecError,
}

/// Why a kernel stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stop {
    /// A row's own error (F1).
    Fault(Fault),
    /// What belongs to no row: memory, a cancel, a broken invariant. Never a value's error, which
    /// a `?` would put here: [`Stop::at`] says whose it is (F1).
    Whole(ExecError),
}

/// Why a call stopped, for who made it. A kernel that calls another cannot hand this on with
/// `?`: the row of the fault is one of *that* call's rows, an element's number and not the
/// array's, so the kernel says whose fault it is of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stopped(Stop);

impl Stopped {
    /// A row's own error there is one of the row `row` here.
    #[must_use]
    pub fn of_row(self, row: usize) -> Stop {
        match self.0 {
            Stop::Fault(fault) => Stop::at(row, fault.error),
            whole => whole,
        }
    }

    /// The rows of that call are rows of this one, by the same numbers.
    #[must_use]
    pub fn of_same_rows(self) -> Stop {
        self.0
    }
}

impl From<ExecError> for Stopped {
    fn from(error: ExecError) -> Stopped {
        Stopped(Stop::Whole(error))
    }
}

impl Stop {
    /// The row's own error. What is no value's stays the whole call's: a refusal of memory, as
    /// [`ExecError::quoting`] gives for a text that does not fit, for which fewer rows may
    /// leave the room; a cancel; a broken invariant.
    pub fn at(row: usize, error: ExecError) -> Stop {
        match error {
            ExecError::Data(_) | ExecError::NotSupported(_) => Stop::Fault(Fault { row, error }),
            error => Stop::Whole(error),
        }
    }
}

impl From<ExecError> for Stop {
    fn from(error: ExecError) -> Stop {
        Stop::Whole(error)
    }
}

/// One call of a kernel, as [`Function::call`] makes it.
#[derive(Debug)]
#[non_exhaustive]
pub struct Call<'a> {
    /// The arguments, at least [`Function::args`] of them. Read a cell by the row number times
    /// [`Vector::stride`].
    pub args: &'a [Arc<Vector>],
    /// The type of each argument.
    pub types: &'a [Type],
    /// The rows to compute, never none.
    pub rows: Rows<'a>,
    /// The result, a cell for every row of the batch, and the call's whole: it holds no NULL, and
    /// what is written in a row that is not given has no meaning.
    pub out: &'a mut Vector,
    /// The type of the result: of the value an input function reads, too.
    pub result: Type,
    /// What the statement's run has from outside.
    pub cx: &'a Context,
}

/// A function's body.
pub type Kernel = fn(&mut Call<'_>) -> Result<(), Stop>;

/// `provolatile`: what the planner may do with a call (card C-3's), and how it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Volatility {
    /// One result for the same arguments, for ever.
    Immutable,
    /// One result for the same arguments within a statement.
    Stable,
    /// Any: the plan that holds it runs one row at a time (F3).
    Volatile,
}

pub use entry::Function;

/// A module of its own, so that the families, which are inside this one, cannot reach a
/// kernel either but through [`Function::call`].
mod entry {
    use std::sync::Arc;

    use super::{Call, Kernel, Stop, Stopped, Volatility};
    use crate::batch::{MAX_ROWS, Rows};
    use crate::context::Context;
    use crate::error::ExecError;
    use crate::types::Type;
    use crate::vector::Vector;

    /// A function: its row in a family's table.
    #[derive(Debug)]
    #[non_exhaustive]
    pub struct Function {
        /// Its `pg_proc` OID.
        pub oid: u32,
        /// Its name, for a message to a developer.
        pub name: &'static str,
        /// The least number of arguments it takes, all of which its kernel may read: `pronargs`,
        /// but 1 for a type's input function ([`crate::types::Type::input`]). It takes no more
        /// either, until there is one for `VARIADIC "any"`, which says so in a field of its
        /// own: whether a number is right is [`Function::takes`]'s to say, and how many a call
        /// has is [`Call::args`]'s.
        pub args: usize,
        /// `proisstrict`: a NULL argument makes the result NULL without a call (F2).
        pub strict: bool,
        /// `provolatile`.
        pub volatility: Volatility,
        kernel: Kernel,
    }

    impl Function {
        /// A strict and immutable function, as nearly all are.
        pub const fn strict(oid: u32, name: &'static str, args: usize, kernel: Kernel) -> Function {
            Function {
                oid,
                name,
                args,
                strict: true,
                volatility: Volatility::Immutable,
                kernel,
            }
        }

        /// An immutable function that is called with NULLs too, and says itself what comes of
        /// them.
        pub const fn nullable(
            oid: u32,
            name: &'static str,
            args: usize,
            kernel: Kernel,
        ) -> Function {
            Function {
                strict: false,
                ..Function::strict(oid, name, args, kernel)
            }
        }

        /// The same function, but stable or volatile.
        #[must_use]
        pub const fn with(self, volatility: Volatility) -> Function {
            Function { volatility, ..self }
        }

        /// Whether it can be called with this many arguments.
        pub fn takes(&self, args: usize) -> bool {
            args == self.args
        }

        /// Compute `rows` of `out` from `args`, whose types are `types`; `result` is the type
        /// of what comes out. The evaluator calls a program's functions so, and a kernel that
        /// of an element type, which it finds by [`Type::output`] and its like.
        ///
        /// The rows may have NULLs, for a strict function as well (F2). The whole of `out` is
        /// the call's: no value and no NULL that was there means anything after, in a row that
        /// is not given either. Two calls that each compute a part of a column write a vector
        /// each, and the caller puts the parts together.
        /// No row is no call of the kernel (F1, F3). A column of more than [`MAX_ROWS`] values,
        /// as an array's elements, goes in several calls.
        pub fn call(
            &self,
            args: &[Arc<Vector>],
            types: &[Type],
            rows: Rows<'_>,
            out: &mut Vector,
            result: Type,
            cx: &Context,
        ) -> Result<(), Stopped> {
            cx.interrupted()?;
            if !self.takes(args.len()) || types.len() != args.len() {
                return Err(broken("a call with a number of arguments it does not take"));
            }
            if rows.is_empty() {
                return Ok(());
            }
            let end = rows.bound();
            let short = |arg: &Vector| arg.len() < end && !arg.is_constant();
            if out.len() < end || args.iter().any(|arg| short(arg)) {
                return Err(broken("a call for rows that its vectors do not have"));
            }
            out.forget_nulls();
            let call = Call {
                args,
                types,
                rows,
                out,
                result,
                cx,
            };
            if !self.strict || args.iter().all(|arg| arg.valid().is_none()) {
                self.run(call)
            } else if rows.len() <= FEW {
                self.where_present::<FEW>(call)
            } else {
                self.where_present::<MAX_ROWS>(call)
            }
        }

        /// F2. The rows that are left lie on the stack, at most 4 KiB of it (S3): they cost no
        /// charge, so that no caller has to bring a list.
        #[inline(never)]
        fn where_present<const N: usize>(&self, call: Call<'_>) -> Result<(), Stopped> {
            // A column at a time, then one look for each row.
            call.out.set_nulls_of(call.args, call.rows.bound())?;
            let (mut present, mut count) = ([0_u16; N], 0);
            let valid = call.out.valid().unwrap_or_default();
            for row in call.rows {
                present[count] = *row;
                count += usize::from(valid[usize::from(*row)]);
            }
            if count == call.rows.len() {
                call.out.forget_nulls();
            }
            if count == 0 {
                return Ok(());
            }
            let rows = Rows::of_batch(&present[..count]);
            self.run(Call { rows, ..call })
        }

        fn run(&self, mut call: Call<'_>) -> Result<(), Stopped> {
            let rows = call.rows;
            let Err(stop) = (self.kernel)(&mut call) else {
                return Ok(());
            };
            // What is no row's is not, however the kernel put it, and whichever row it named.
            let stop = match stop {
                Stop::Fault(fault) => Stop::at(fault.row, fault.error),
                whole => whole,
            };
            Err(match stop {
                // F1.
                Stop::Fault(fault) if rows.iter().any(|row| usize::from(*row) == fault.row) => {
                    Stopped(Stop::Fault(fault))
                }
                Stop::Fault(_) => broken("a fault of a row that a kernel was not given"),
                Stop::Whole(ExecError::Data(_) | ExecError::NotSupported(_)) => {
                    broken("a value's error from a kernel that does not say which row's")
                }
                whole => Stopped(whole),
            })
        }
    }

    /// Up to so many rows are not worth a whole batch's room.
    const FEW: usize = 64;

    #[cold]
    fn broken(what: &'static str) -> Stopped {
        ExecError::Internal(what).into()
    }
}

/// The families' tables, each in the order of its OIDs.
const FAMILIES: &[&[Function]] = &[
    array::FUNCTIONS,
    boolean::FUNCTIONS,
    datetime::FUNCTIONS,
    float::FUNCTIONS,
    hash::FUNCTIONS,
    int::FUNCTIONS,
    json::FUNCTIONS,
    numeric::FUNCTIONS,
    powers::FUNCTIONS,
    text::FUNCTIONS,
    uuid::FUNCTIONS,
];

/// The families' tables.
pub fn families() -> impl Iterator<Item = &'static [Function]> {
    FAMILIES.iter().copied()
}

/// The function of that OID, when a family has it.
pub fn function(oid: u32) -> Option<&'static Function> {
    let mut families = FAMILIES.iter();
    families.find_map(|family| Some(&family[family.binary_search_by_key(&oid, |f| f.oid).ok()?]))
}

/// F5 for a kernel that goes through a value piece by piece: it says how much it is about to do,
/// and the look at the cancel comes once for a batch's worth, over all rows of the call.
#[derive(Debug)]
pub struct Pace<'a> {
    /// The call's.
    pub cx: &'a Context,
    done: usize,
}

impl<'a> Pace<'a> {
    /// The most to do between two calls of [`Pace::work`].
    pub const PIECE: usize = crate::BATCH_ROWS;

    /// For one call of a kernel.
    pub fn new(cx: &'a Context) -> Pace<'a> {
        Pace { cx, done: 0 }
    }

    /// Before so many bytes, digits or elements more.
    pub fn work(&mut self, pieces: usize) -> Result<(), ExecError> {
        self.done += pieces;
        if self.done >= Pace::PIECE {
            self.done = 0;
            self.cx.interrupted()?;
        }
        Ok(())
    }
}

/// An input function's text without the spaces around it, which are those of PG 17's `isspace`
/// in the C locale.
fn word<'a>(pace: &mut Pace<'_>, text: &'a str) -> Result<&'a str, ExecError> {
    let space = |byte: &&u8| matches!(**byte, b' ' | b'\t' | b'\n' | b'\r' | b'\x0b' | b'\x0c');
    let (mut start, mut end) = (0, text.len());
    for some in text.as_bytes().chunks(Pace::PIECE) {
        let spaces = some.iter().take_while(space).count();
        pace.work(spaces)?;
        start += spaces;
        if spaces < some.len() {
            break;
        }
    }
    for some in text.as_bytes()[start..].rchunks(Pace::PIECE) {
        let spaces = some.iter().rev().take_while(space).count();
        pace.work(spaces)?;
        end -= spaces;
        if spaces < some.len() {
            break;
        }
    }
    // A space is one byte and no part of another letter.
    Ok(text.get(start..end).unwrap_or_default())
}

/// 22P02.
fn invalid(account: &Arc<dyn Account>, name: &str, text: &str) -> ExecError {
    let message = format_args!("invalid input syntax for type {name}: \"{text}\"");
    ExecError::quoting("22P02", message, account)
}

fn zero() -> ExecError {
    ExecError::data("22012", "division by zero")
}

fn argument<'a>(call: &Call<'a>, place: usize) -> Result<&'a Vector, Stop> {
    let args: &'a [Arc<Vector>] = call.args;
    Ok(args
        .get(place)
        .ok_or(ExecError::Internal("too few arguments"))?)
}

/// Whether a pass over every cell up to the last row costs less than one by row number.
fn whole(rows: Rows<'_>) -> bool {
    rows.len() * 2 >= rows.bound()
}

/// The kernel of an immutable function of one fixed-size argument. `f` gives the result
/// and whether the argument is one it fails for; `fail` is the error then.
///
/// Every cell up to the last row is computed, those outside the rows as well, and only when
/// one of all these failed are the rows gone through again for the first that did: so the
/// loop that nearly always runs has no branch, and no row outside the rows can raise.
pub fn unary<A: Cell, R: Cell>(
    call: &mut Call<'_>,
    f: impl Fn(A) -> (R, bool),
    fail: impl Fn(A) -> ExecError,
) -> Result<(), Stop> {
    let a = argument(call, 0)?;
    let (cells, step) = (a.cells::<A>()?, a.stride());
    let rows = call.rows;
    let out = call.out.cells_mut::<R>()?;
    if whole(rows) && step == 1 {
        let mut failed = false;
        for (out, a) in out.iter_mut().zip(cells).take(rows.bound()) {
            let (value, bad) = f(*a);
            *out = value;
            failed |= bad;
        }
        if !failed {
            return Ok(());
        }
    }
    for row in rows.iter().map(|row| usize::from(*row)) {
        let a = cells[row * step];
        let (value, bad) = f(a);
        if bad {
            return Err(Stop::at(row, fail(a)));
        }
        out[row] = value;
    }
    Ok(())
}

/// [`unary`], for two arguments.
pub fn binary<A: Cell, B: Cell, R: Cell>(
    call: &mut Call<'_>,
    f: impl Fn(A, B) -> (R, bool),
    fail: impl Fn(A, B) -> ExecError,
) -> Result<(), Stop> {
    let (a, b) = (argument(call, 0)?, argument(call, 1)?);
    let (left, right) = (a.cells::<A>()?, b.cells::<B>()?);
    let (left_step, right_step) = (a.stride(), b.stride());
    let rows = call.rows;
    let out = call.out.cells_mut::<R>()?;
    if whole(rows) {
        let end = rows.bound();
        let mut failed = false;
        match (left_step, right_step) {
            (1, 1) => {
                for ((out, a), b) in out.iter_mut().zip(left).zip(right).take(end) {
                    let (value, bad) = f(*a, *b);
                    *out = value;
                    failed |= bad;
                }
            }
            (1, _) => {
                let b = right[0];
                for (out, a) in out.iter_mut().zip(left).take(end) {
                    let (value, bad) = f(*a, b);
                    *out = value;
                    failed |= bad;
                }
            }
            _ => {
                for (row, out) in out.iter_mut().enumerate().take(end) {
                    let (value, bad) = f(left[row * left_step], right[row * right_step]);
                    *out = value;
                    failed |= bad;
                }
            }
        }
        if !failed {
            return Ok(());
        }
    }
    for row in rows.iter().map(|row| usize::from(*row)) {
        let (a, b) = (left[row * left_step], right[row * right_step]);
        let (value, bad) = f(a, b);
        if bad {
            return Err(Stop::at(row, fail(a, b)));
        }
        out[row] = value;
    }
    Ok(())
}

/// [`binary`], for a function that fails for no value.
pub fn total<A: Cell, B: Cell, R: Cell>(
    call: &mut Call<'_>,
    f: impl Fn(A, B) -> R,
) -> Result<(), Stop> {
    binary(
        call,
        |a, b| (f(a, b), false),
        |_: A, _: B| ExecError::Internal("a total function failed"),
    )
}

/// [`unary`], for a function that fails for no value.
pub fn mapped<A: Cell, R: Cell>(call: &mut Call<'_>, f: impl Fn(A) -> R) -> Result<(), Stop> {
    unary(
        call,
        |a| (f(a), false),
        |_: A| ExecError::Internal("a total function failed"),
    )
}
