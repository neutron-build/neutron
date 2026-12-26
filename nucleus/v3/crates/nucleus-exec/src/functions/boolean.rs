//! bool: comparison, the cast from int4, input and output (PG 17 `bool.c`).

use super::{Function, Pace, Stop, invalid, mapped, total, word};

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(56, "boollt", 2, |c| total(c, |a: bool, b: bool| !a & b)),
    Function::strict(57, "boolgt", 2, |c| total(c, |a: bool, b: bool| a & !b)),
    Function::strict(60, "booleq", 2, |c| total(c, |a: bool, b: bool| a == b)),
    Function::strict(84, "boolne", 2, |c| total(c, |a: bool, b: bool| a != b)),
    Function::strict(1242, "boolin", 1, input),
    Function::strict(1243, "boolout", 1, output),
    Function::strict(1691, "boolle", 2, |c| total(c, |a: bool, b: bool| !a | b)),
    Function::strict(1692, "boolge", 2, |c| total(c, |a: bool, b: bool| a | !b)),
    Function::strict(2557, "bool", 1, |c| mapped(c, |a: i32| a != 0)),
];

fn input(call: &mut super::Call<'_>) -> Result<(), Stop> {
    let mut pace = Pace::new(call.cx);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let text = call.args[0].get_text(row)?;
        let word = word(&mut pace, text)?;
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
            return Err(Stop::at(row, invalid(&call.cx.account, "boolean", text)));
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
