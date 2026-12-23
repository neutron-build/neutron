//! bool: comparison, input and output (PG 17 `bool.c`).

use super::{Fault, Function, Stop, total};
use crate::error::ExecError;

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(60, "booleq", |c| total(c, |a: bool, b: bool| a == b)),
    Function::strict(84, "boolne", |c| total(c, |a: bool, b: bool| a != b)),
    Function::strict(1242, "boolin", input),
    Function::strict(1243, "boolout", output),
];

fn input(call: &mut super::Call<'_>) -> Result<(), Stop> {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let text = String::from_utf8_lossy(call.args[0].get_bytes(row)?);
        let word = text.trim_matches(is_space);
        // Compared in place: a copy of the text would be memory that nobody charged.
        let starts = |whole: &str, least: usize| {
            let start = whole.get(..word.len());
            word.len() >= least && start.is_some_and(|start| start.eq_ignore_ascii_case(word))
        };
        let value = if starts("true", 1) || starts("yes", 1) || starts("on", 2) || word == "1" {
            true
        } else if starts("false", 1) || starts("no", 1) || starts("off", 2) || word == "0" {
            false
        } else {
            let error = invalid("boolean", &text);
            return Err(Stop::Fault(Fault { row, error }));
        };
        call.out.cells_mut::<bool>()?[row] = value;
    }
    Ok(())
}

fn output(call: &mut super::Call<'_>) -> Result<(), Stop> {
    let step = call.args[0].stride();
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = call.args[0].cells::<bool>()?[row * step];
        call.out.set_bytes(row, if value { b"t" } else { b"f" })?;
    }
    Ok(())
}

/// PG 17's `isspace` in the C locale.
pub(super) fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c')
}

/// 22P02.
pub(super) fn invalid(name: &str, text: &str) -> ExecError {
    ExecError::data(
        "22P02",
        format!("invalid input syntax for type {name}: \"{text}\""),
    )
}
