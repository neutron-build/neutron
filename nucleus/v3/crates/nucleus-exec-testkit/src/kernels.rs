//! Kernels called without a program, and the proof of F1 that every function family brings.

use std::sync::Arc;

use nucleus_exec::functions::{Call, Function, Stop};
use nucleus_exec::{Type, Vector};

use crate::values::{context, text};

/// The results of some rows as text, or the row and the SQLSTATE and message of the fault.
pub type Answer = Result<Vec<String>, (usize, String)>;

/// What `function` gives for `rows` of arguments of `len` rows.
pub fn answer(
    function: &Function,
    (types, result): (&[Type], Type),
    args: Vec<Vector>,
    len: usize,
    rows: &[u16],
) -> Answer {
    let (cx, _) = context(1 << 24, 1);
    let args: Vec<Arc<Vector>> = args.into_iter().map(Arc::new).collect();
    let mut out = Vector::new(result.form().unwrap(), len, &cx.account).unwrap();
    let mut call = Call::new(&args, types, rows, &mut out, result, &cx);
    match function.call(&mut call) {
        Ok(()) => Ok(rows
            .iter()
            .map(|row| text(&out, usize::from(*row)))
            .collect()),
        Err(Stop::Fault(fault)) => {
            let parts = fault.error.parts();
            Err((fault.row, format!("{} {}", parts.sqlstate, parts.message)))
        }
        Err(Stop::Whole(error)) => panic!("{error:?}"),
    }
}

/// Every selection of eight rows gives what its rows give one by one, and the fault of the
/// first of them that has one (F1). Gives how many selections had a fault.
pub fn every_selection(
    function: &Function,
    types: (&[Type], Type),
    args: impl Fn() -> Vec<Vector>,
) -> usize {
    let alone: Vec<Answer> = (0..8)
        .map(|row| answer(function, types, args(), 8, &[row]))
        .collect();
    let mut faults = 0;
    for selection in 1..256_u16 {
        let rows: Vec<u16> = (0..8).filter(|row| selection >> row & 1 == 1).collect();
        let one_by_one = || {
            let mut all = Vec::new();
            for row in &rows {
                all.extend(alone[usize::from(*row)].clone()?);
            }
            Ok(all)
        };
        let wanted: Answer = one_by_one();
        faults += usize::from(wanted.is_err());
        let got = answer(function, types, args(), 8, &rows);
        assert_eq!(got, wanted, "{} {rows:?}", function.name);
    }
    faults
}
