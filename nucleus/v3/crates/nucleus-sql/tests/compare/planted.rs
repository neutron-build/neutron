//! Faults that the comparison must find: each is a mistake that a kernel, an operator or the
//! binder could make, and stands in for it while the recordings are run.

use nucleus_exec::ExecError;
use nucleus_exec::functions::{Call, Function, Stop, binary, total, unary};

use crate::engine::{Answer, Fault};

fn range() -> ExecError {
    ExecError::data("22003", "integer out of range")
}

/// `int4in` that takes what `parse` takes and calls all else invalid, as 22P02.
fn read_plainly(call: &mut Call<'_>) -> Result<(), Stop> {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let text = call.args[0].get_text(row)?.trim().to_owned();
        let error = || {
            ExecError::quoting(
                "22P02",
                format_args!("invalid input syntax for type integer: \"{text}\""),
                &call.cx.account,
            )
        };
        let value = text.parse().map_err(|_| Stop::at(row, error()))?;
        call.out.cells_mut::<i32>()?[row] = value;
    }
    Ok(())
}

fn without_its_blanks(call: &mut Call<'_>) -> Result<(), Stop> {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let text = call.args[0].get_text(row)?.trim_end().to_owned();
        call.out.set_bytes(row, text.as_bytes())?;
    }
    Ok(())
}

fn a_long_true(call: &mut Call<'_>) -> Result<(), Stop> {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = call.args[0].cells::<bool>()?[row * call.args[0].stride()];
        call.out
            .set_bytes(row, if value { b"true" } else { b"false" })?;
    }
    Ok(())
}

/// Reads the first row of a batch for every row.
fn of_the_first_row(call: &mut Call<'_>) -> Result<(), Stop> {
    let first = usize::from(call.rows[0]) * call.args[0].stride();
    let value = i64::from(call.args[0].cells::<i32>()?[first]);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        call.out.cells_mut::<i64>()?[row] = value;
    }
    Ok(())
}

static WRAPS: Function = Function::strict(177, "int4pl", 2, |c| total(c, i32::wrapping_add));
static ANOTHER_CODE: Function = Function::strict(141, "int4mul", 2, |c| {
    binary(c, i32::overflowing_mul, |_, _| {
        ExecError::data("22000", "integer out of range")
    })
});
static LESS_OR_EQUAL: Function =
    Function::strict(66, "int4lt", 2, |c| total(c, |a: i32, b: i32| a <= b));
static BY_DIFFERENCE: Function = Function::strict(147, "int4gt", 2, |c| {
    total(c, |a: i32, b: i32| a.wrapping_sub(b) > 0)
});
static REMAINDER: Function = Function::strict(156, "int4mod", 2, |c| {
    let zero = |_, _| ExecError::data("22012", "division by zero");
    binary(
        c,
        |a: i32, b: i32| (a.wrapping_rem_euclid(if b == 0 { 1 } else { b }), b == 0),
        zero,
    )
});
static MESSAGE: Function = Function::strict(181, "int4mi", 2, |c| {
    binary(c, i32::overflowing_sub, |_, _| {
        ExecError::data("22003", "bigint out of range")
    })
});
static PLAIN_NUMBERS: Function = Function::strict(42, "int4in", 1, read_plainly);
static BLANKS: Function = Function::strict(47, "textout", 1, without_its_blanks);
static LONG_BOOL: Function = Function::strict(1243, "boolout", 1, a_long_true);
static FIRST_ROW: Function = Function::strict(481, "int8", 1, of_the_first_row);
static NO_MINIMUM: Function = Function::strict(43, "int4out", 1, |call| {
    // As a program that negates first: the smallest has no positive.
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = call.args[0].cells::<i32>()?[row * call.args[0].stride()];
        let sign = if value < 0 { "-" } else { "" };
        call.out.set_bytes(
            row,
            format!("{sign}{}", value.wrapping_abs().max(0)).as_bytes(),
        )?;
    }
    Ok(())
});
static NEVER_NULL: Function =
    Function::nullable(65, "int4eq", 2, |c| total(c, |a: i32, b: i32| a == b));
static NOT_EQUAL: Function = Function::strict(84, "boolne", 2, |c| {
    unary(c, |a: bool| (a, false), |_| range())
});

fn last_row_lost(answer: &mut Answer) {
    answer.rows.pop();
}

fn first_row_twice(answer: &mut Answer) {
    answer.rows.extend(answer.rows.first().cloned());
}

fn two_rows_changed_about(answer: &mut Answer) {
    if answer.rows.len() > 1 {
        answer.rows.swap(0, 1);
    }
}

fn null_is_empty(answer: &mut Answer) {
    for cell in answer.rows.iter_mut().flatten() {
        cell.get_or_insert_default();
    }
}

fn varchar_is_text(answer: &mut Answer) {
    for (_, ty) in answer
        .columns
        .iter_mut()
        .filter(|(_, ty)| ty == "character varying")
    {
        "text".clone_into(ty);
    }
}

fn case_has_no_name(answer: &mut Answer) {
    for (name, _) in answer.columns.iter_mut().filter(|(name, _)| name == "case") {
        "?column?".clone_into(name);
    }
}

fn unknown_column_is_a_syntax_error(answer: &mut Answer) {
    if let Some((code, _)) = answer.error.as_mut().filter(|(code, _)| code == "42703") {
        "42601".clone_into(code);
    }
}

fn error_is_no_row(answer: &mut Answer) {
    answer.error = answer.error.take().filter(|(code, _)| code != "2201W");
}

fn numeric_without_its_scale(answer: &mut Answer) {
    for (at, _) in answer
        .columns
        .iter()
        .enumerate()
        .filter(|(_, (_, ty))| ty == "numeric")
    {
        for cell in answer.rows.iter_mut().filter_map(|row| row[at].as_mut()) {
            if cell.contains('.') {
                *cell = cell.trim_end_matches('0').trim_end_matches('.').to_owned();
            }
        }
    }
}

/// The faults by their names.
pub const FAULTS: &[(&str, Fault)] = &[
    ("a sum that wraps", Fault::Kernel(&WRAPS)),
    (
        "another SQLSTATE for a product out of range",
        Fault::Kernel(&ANOTHER_CODE),
    ),
    (
        "another message for a difference out of range",
        Fault::Kernel(&MESSAGE),
    ),
    ("< that is true of equals", Fault::Kernel(&LESS_OR_EQUAL)),
    (
        "> by a difference that wraps",
        Fault::Kernel(&BY_DIFFERENCE),
    ),
    (
        "a remainder with the divisor's sign",
        Fault::Kernel(&REMAINDER),
    ),
    (
        "text to integer without 0x1F and 1_000",
        Fault::Kernel(&PLAIN_NUMBERS),
    ),
    (
        "integer to text without the smallest",
        Fault::Kernel(&NO_MINIMUM),
    ),
    ("text that loses its blanks", Fault::Kernel(&BLANKS)),
    ("boolean to text as true", Fault::Kernel(&LONG_BOOL)),
    (
        "a kernel that reads one row for all",
        Fault::Kernel(&FIRST_ROW),
    ),
    ("= of a NULL is not NULL", Fault::Kernel(&NEVER_NULL)),
    ("<> that forgets its right side", Fault::Kernel(&NOT_EQUAL)),
    ("the last row is lost", Fault::Answer(last_row_lost)),
    ("a row is given twice", Fault::Answer(first_row_twice)),
    (
        "rows in another order",
        Fault::Answer(two_rows_changed_about),
    ),
    ("NULL as an empty text", Fault::Answer(null_is_empty)),
    (
        "a numeric without the zeros at its end",
        Fault::Answer(numeric_without_its_scale),
    ),
    ("varchar told as text", Fault::Answer(varchar_is_text)),
    ("another name of a column", Fault::Answer(case_has_no_name)),
    (
        "another SQLSTATE of the binder",
        Fault::Answer(unknown_column_is_a_syntax_error),
    ),
    (
        "a negative LIMIT is no error",
        Fault::Answer(error_is_no_row),
    ),
];
