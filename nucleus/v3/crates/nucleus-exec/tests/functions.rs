//! F1 and the tables: kernels called without a program.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use nucleus_exec::functions::{Call, Stop, families, function};
use nucleus_exec::{Kind, Vector};
use nucleus_exec_testkit::values::{Value, Value::Int, context, text, vector};

/// The results of `rows`, or the row and the SQLSTATE of the fault.
fn call(
    oid: u32,
    result: Kind,
    args: Vec<Vector>,
    len: usize,
    rows: &[u16],
) -> Result<Vec<String>, (usize, String)> {
    let (cx, _) = context(1 << 20, 1);
    let args: Vec<Arc<Vector>> = args.into_iter().map(Arc::new).collect();
    let mut out = Vector::new(result, len, &cx.account).unwrap();
    let done = (function(oid).unwrap().kernel)(&mut Call {
        args: &args,
        rows,
        out: &mut out,
        cx: &cx,
    });
    match done {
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

/// Every int4 operator over every selection of eight rows, with columns and constants, some
/// rows failing: what each row gives alone is what they give together, and the fault is the
/// first selected row's.
#[test]
fn a_kernel_answers_as_its_rows_do_one_by_one() {
    let (cx, _) = context(1 << 20, 1);
    let left = [1, i32::MIN, 7, i32::MAX, 0, -5, i32::MIN, 9].map(Int);
    let right = [1, -1, 0, 1, 3, 2, 1, 0].map(Int);
    let column = |values: &[Value]| vector(Kind::Int4, values, &cx.account).unwrap();
    let constant = |value: Value| column(&[value]).into_constant().unwrap();
    let results = [
        (65, Kind::Bool),
        (66, Kind::Bool),
        (141, Kind::Int4),
        (144, Kind::Bool),
        (147, Kind::Bool),
        (149, Kind::Bool),
        (150, Kind::Bool),
        (154, Kind::Int4),
        (156, Kind::Int4),
        (177, Kind::Int4),
        (181, Kind::Int4),
    ];
    let mut faults = 0;
    for (oid, kind) in results {
        for shape in 0..3 {
            let args = || match shape {
                0 => vec![column(&left), column(&right)],
                1 => vec![column(&left), constant(Int(-1))],
                _ => vec![constant(Int(i32::MIN)), column(&right)],
            };
            let alone: Vec<_> = (0..8)
                .map(|row| call(oid, kind, args(), 8, &[row]))
                .collect();
            for selection in 1..256_u16 {
                let rows: Vec<u16> = (0..8).filter(|row| selection >> row & 1 == 1).collect();
                let mut wanted = Ok(Vec::new());
                for row in &rows {
                    match (&mut wanted, &alone[usize::from(*row)]) {
                        (Ok(all), Ok(one)) => all.extend(one.clone()),
                        (Ok(_), Err(fault)) => wanted = Err(fault.clone()),
                        (Err(_), _) => {}
                    }
                }
                faults += usize::from(wanted.is_err());
                assert_eq!(
                    call(oid, kind, args(), 8, &rows),
                    wanted,
                    "{oid} {shape} {rows:?}"
                );
            }
        }
    }
    assert!(faults > 1000, "{faults}");
    assert_eq!(
        call(
            154,
            Kind::Int4,
            vec![column(&left), column(&right)],
            8,
            &[1, 2]
        ),
        Err((1, "22003 integer out of range".into()))
    );
    assert_eq!(
        call(
            154,
            Kind::Int4,
            vec![column(&left), column(&right)],
            8,
            &[2]
        ),
        Err((2, "22012 division by zero".into()))
    );
    assert_eq!(
        call(
            156,
            Kind::Int4,
            vec![column(&left), column(&right)],
            8,
            &[1]
        ),
        Ok(vec!["0".into()])
    );
}

#[test]
fn a_function_is_found_by_its_number() {
    for (oid, name) in [
        (1242, "boolin"),
        (60, "booleq"),
        (42, "int4in"),
        (181, "int4mi"),
        (47, "textout"),
    ] {
        assert_eq!(function(oid).map(|f| f.name), Some(name));
    }
    assert!(function(1).is_none());
}

#[test]
fn every_table_is_in_the_order_of_its_numbers() {
    assert!(families().all(|family| family.is_sorted_by(|a, b| a.oid < b.oid)));
    let mut all: Vec<u32> = families().flatten().map(|f| f.oid).collect();
    all.sort_unstable();
    assert!(all.is_sorted_by(|a, b| a < b), "a function in two families");
}

/// Input texts of int4 and bool, as 17.11 takes and refuses them.
#[test]
fn input_functions_answer_as_postgres_does() {
    let (cx, _) = context(1 << 20, 1);
    for (oid, kind, table) in [(42, Kind::Int4, INT4), (1242, Kind::Bool, BOOL)] {
        for (word, wanted) in table {
            let word = vector(Kind::Bytes, &[Value::Text(word)], &cx.account).unwrap();
            let got = match call(oid, kind, vec![word], 1, &[0]) {
                Ok(value) => value[0].clone(),
                Err((_, error)) => error,
            };
            assert_eq!(got, *wanted);
        }
    }
}

include!("support/pg17_input.rs");
