//! int4: arithmetic, comparison, input and output (PG 17 `int.c`, `numutils.c`). int2, int8
//! and the rest of the family are C-4b's.

use std::fmt::Write;

use super::{Call, Function, Stop, binary, boolean, total};
use crate::context::Context;
use crate::error::ExecError;

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(42, "int4in", 1, input),
    Function::strict(43, "int4out", 1, output),
    Function::strict(65, "int4eq", 2, |c| total(c, |a: i32, b: i32| a == b)),
    Function::strict(66, "int4lt", 2, |c| total(c, |a: i32, b: i32| a < b)),
    Function::strict(141, "int4mul", 2, |c| {
        binary(c, i32::overflowing_mul, |_, _| range())
    }),
    Function::strict(144, "int4ne", 2, |c| total(c, |a: i32, b: i32| a != b)),
    Function::strict(147, "int4gt", 2, |c| total(c, |a: i32, b: i32| a > b)),
    Function::strict(149, "int4le", 2, |c| total(c, |a: i32, b: i32| a <= b)),
    Function::strict(150, "int4ge", 2, |c| total(c, |a: i32, b: i32| a >= b)),
    Function::strict(154, "int4div", 2, divide),
    Function::strict(156, "int4mod", 2, |c| {
        binary(
            c,
            |a: i32, b: i32| (a.wrapping_rem(if b == 0 { 1 } else { b }), b == 0),
            |_, _| zero(),
        )
    }),
    Function::strict(177, "int4pl", 2, |c| {
        binary(c, i32::overflowing_add, |_, _| range())
    }),
    Function::strict(181, "int4mi", 2, |c| {
        binary(c, i32::overflowing_sub, |_, _| range())
    }),
    Function::strict(481, "int8", 1, widened),
];

/// `int8(int4)`: LIMIT and OFFSET are bigints, and written as int4.
fn widened(call: &mut Call<'_>) -> Result<(), Stop> {
    let step = call.args[0].stride();
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = call.args[0].cells::<i32>()?[row * step];
        call.out.cells_mut::<i64>()?[row] = i64::from(value);
    }
    Ok(())
}

fn range() -> ExecError {
    ExecError::data("22003", "integer out of range")
}

fn zero() -> ExecError {
    ExecError::data("22012", "division by zero")
}

fn divide(call: &mut Call<'_>) -> Result<(), Stop> {
    binary(
        call,
        |a: i32, b: i32| {
            let (value, over) = a.overflowing_div(if b == 0 { 1 } else { b });
            (value, over | (b == 0))
        },
        |_, b| if b == 0 { zero() } else { range() },
    )
}

fn input(call: &mut Call<'_>) -> Result<(), Stop> {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = parse(call.cx, call.args[0].get_text(row)?);
        call.out.cells_mut::<i32>()?[row] = value.map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

/// PG 17 `pg_strtoint32_safe`: spaces, a sign, digits in base 10, 16, 8 or 2, with one
/// underscore between two digits or before the first of another base.
fn parse(cx: &Context, text: &str) -> Result<i32, ExecError> {
    let invalid = || boolean::invalid(cx, "integer", text);
    let word = text.trim_matches(boolean::is_space);
    let (negative, word) = match word.as_bytes().first() {
        Some(b'-') => (true, &word[1..]),
        Some(b'+') => (false, &word[1..]),
        _ => (false, word),
    };
    let (base, digits) = match word.as_bytes() {
        [b'0', b'x' | b'X', ..] => (16, &word[2..]),
        [b'0', b'o' | b'O', ..] => (8, &word[2..]),
        [b'0', b'b' | b'B', ..] => (2, &word[2..]),
        _ => (10, word),
    };
    let range = || {
        let message = format_args!("value \"{text}\" is out of range for type integer");
        ExecError::quoting("22003", message, &cx.account)
    };
    let (mut value, mut last) = (0_i64, if base == 10 { '_' } else { '0' });
    for digit in digits.chars() {
        match digit.to_digit(base) {
            // Before what follows is looked at, as PG 17 does.
            Some(_) if value > (1 << 31) / i64::from(base) => return Err(range()),
            Some(digit) => value = value * i64::from(base) + i64::from(digit),
            None if digit == '_' && last != '_' => {}
            None => return Err(invalid()),
        }
        last = digit;
    }
    if last == '_' || digits.is_empty() {
        return Err(invalid());
    }
    i32::try_from(if negative { -value } else { value }).map_err(|_| range())
}

fn output(call: &mut Call<'_>) -> Result<(), Stop> {
    let step = call.args[0].stride();
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = call.args[0].cells::<i32>()?[row * step];
        let mut out = call.out.writer();
        // A refusal is what `finish` gives.
        let _ = write!(out, "{value}");
        out.finish(row)?;
    }
    Ok(())
}
