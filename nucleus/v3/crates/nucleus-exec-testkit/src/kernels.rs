//! Kernels called without a program, and the proof of F1 that every function family brings.

use std::sync::Arc;

use nucleus_exec::batch::Rows;
use nucleus_exec::functions::{Function, Stop, Stopped};
use nucleus_exec::{Type, Vector};

use crate::values::{Got, context, read};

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
    let (all, fault) = written(function, (types, result), args, len, rows);
    let texts = all.iter().map(Got::to_string).collect();
    fault.map_or(Ok(texts), Err)
}

/// The values of the rows before the fault, all when there is none, and the fault.
type Written = (Vec<Got>, Option<(usize, String)>);

/// The same with the results of the rows before the fault, which the kernel has written (F1),
/// as values: two that differ may have one text.
fn written(
    function: &Function,
    (types, result): (&[Type], Type),
    args: Vec<Vector>,
    len: usize,
    rows: &[u16],
) -> Written {
    let (cx, _) = context(1 << 24, 1);
    let args: Vec<Arc<Vector>> = args.into_iter().map(Arc::new).collect();
    let mut out = Vector::new(result.form().unwrap(), len, &cx.account).unwrap();
    let given = Rows::new(rows).unwrap();
    let done = function.call(&args, types, given, &mut out, result, &cx);
    let fault = match done.map_err(Stopped::of_same_rows) {
        Ok(()) => None,
        Err(Stop::Fault(fault)) => {
            let parts = fault.error.parts();
            let words = format!("{} {}", parts.sqlstate, parts.message);
            Some((fault.row, words))
        }
        Err(Stop::Whole(error)) => panic!("{error:?}"),
    };
    let before = |row: &usize| fault.as_ref().is_none_or(|(first, _)| row < first);
    let rows = rows.iter().map(|row| usize::from(*row)).filter(before);
    (rows.map(|row| read(&out, row)).collect(), fault)
}

/// Every selection of eight rows gives what its rows give one by one, and the fault of the
/// first of them that has one, with the rows before it written (F1). Gives how many selections
/// had a fault. The arguments may have NULLs, for a strict function too (F2).
pub fn every_selection(
    function: &Function,
    types: (&[Type], Type),
    args: impl Fn() -> Vec<Vector>,
) -> usize {
    let alone: Vec<Written> = (0..8)
        .map(|row| written(function, types, args(), 8, &[row]))
        .collect();
    let mut faults = 0;
    for selection in 1..256_u16 {
        let rows: Vec<u16> = (0..8).filter(|row| selection >> row & 1 == 1).collect();
        let mut wanted = (Vec::new(), None);
        for row in &rows {
            let (one, fault) = alone[usize::from(*row)].clone();
            wanted.0.extend(one);
            wanted.1 = fault;
            if wanted.1.is_some() {
                break;
            }
        }
        faults += usize::from(wanted.1.is_some());
        let got = written(function, types, args(), 8, &rows);
        assert_eq!(got, wanted, "{} {rows:?}", function.name);
    }
    faults
}
