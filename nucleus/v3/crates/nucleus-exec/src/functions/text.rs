//! text: input and output (PG 17 `varlena.c`). The rest of the family is C-4b's.

use super::{Call, Function, Stop};

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(46, "textin", 1, same),
    Function::strict(47, "textout", 1, same),
];

fn same(call: &mut Call<'_>) -> Result<(), Stop> {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        call.out.set_bytes(row, call.args[0].get_bytes(row)?)?;
    }
    Ok(())
}
