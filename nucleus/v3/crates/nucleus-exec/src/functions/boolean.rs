//! bool: comparison, input and output (PG 17 `bool.c`).

use super::{Function, Stop, total};
use crate::context::Context;
use crate::error::ExecError;

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(60, "booleq", 2, |c| total(c, |a: bool, b: bool| a == b)),
    Function::strict(84, "boolne", 2, |c| total(c, |a: bool, b: bool| a != b)),
    Function::strict(1242, "boolin", 1, input),
    Function::strict(1243, "boolout", 1, output),
];

fn input(call: &mut super::Call<'_>) -> Result<(), Stop> {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let text = call.args[0].get_text(row)?;
        let word = text.trim_matches(is_space);
        // The one word it can be, by its first letters as PG does it, and how much of the word
        // is enough.
        let (whole, least, value) = match word.as_bytes() {
            [b't' | b'T', ..] => ("true", 1, true),
            [b'y' | b'Y', ..] => ("yes", 1, true),
            [b'o' | b'O', b'n' | b'N', ..] => ("on", 2, true),
            [b'1', ..] => ("1", 1, true),
            [b'f' | b'F', ..] => ("false", 1, false),
            [b'n' | b'N', ..] => ("no", 1, false),
            [b'o' | b'O', ..] => ("off", 2, false),
            _ => ("0", 1, false),
        };
        let start = whole.get(..word.len());
        if word.len() < least || !start.is_some_and(|start| start.eq_ignore_ascii_case(word)) {
            return Err(Stop::at(row, invalid(call.cx, "boolean", text)));
        }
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
pub(super) fn invalid(cx: &Context, name: &str, text: &str) -> ExecError {
    let message = format_args!("invalid input syntax for type {name}: \"{text}\"");
    ExecError::quoting("22P02", message, &cx.account)
}
