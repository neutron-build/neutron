//! F1–F4 and the tables: functions called without a program.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use nucleus_exec::functions::{Call, Fault, Function, Stop, families, function, unary};
use nucleus_exec::vector::{Data, Span};
use nucleus_exec::{ExecError, Form, Kind, Type, Vector};
use nucleus_exec_testkit::kernels::{Answer, answer, every_selection};
use nucleus_exec_testkit::values::{
    Value, Value::Bool, Value::Int, Value::Null, context, text, vector,
};

const BOOLEAN: Type = Type::of(16);
const INT: Type = Type::of(23);
const TEXT: Type = Type::of(25);

fn call(oid: u32, types: (&[Type], Type), args: Vec<Vector>, len: usize, rows: &[u16]) -> Answer {
    answer(function(oid).unwrap(), types, args, len, rows)
}

/// Every int4 operator over every selection of eight rows, with columns and constants, some
/// rows failing.
#[test]
fn a_kernel_answers_as_its_rows_do_one_by_one() {
    let (cx, _) = context(1 << 20, 1);
    let left = [1, i32::MIN, 7, i32::MAX, 0, -5, i32::MIN, 9].map(Int);
    let right = [1, -1, 0, 1, 3, 2, 1, 0].map(Int);
    let column = |values: &[Value]| vector(Kind::Int4, values, &cx.account).unwrap();
    let constant = |value: Value| column(&[value]).into_constant().unwrap();
    let compared = [65, 66, 144, 147, 149, 150].map(|oid| (oid, BOOLEAN));
    let computed = [141, 154, 156, 177, 181].map(|oid| (oid, INT));
    let mut faults = 0;
    for (oid, result) in compared.into_iter().chain(computed) {
        for shape in 0..3 {
            let args = || match shape {
                0 => vec![column(&left), column(&right)],
                1 => vec![column(&left), constant(Int(-1))],
                _ => vec![constant(Int(i32::MIN)), column(&right)],
            };
            faults += every_selection(function(oid).unwrap(), (&[INT; 2], result), args);
        }
    }
    assert!(faults > 1000, "{faults}");
    let both = |oid, rows: &[u16]| {
        let args = vec![column(&left), column(&right)];
        call(oid, (&[INT; 2], INT), args, 8, rows)
    };
    assert_eq!(
        both(154, &[1, 2]),
        Err((1, "22003 integer out of range".into()))
    );
    assert_eq!(both(154, &[2]), Err((2, "22012 division by zero".into())));
    assert_eq!(both(156, &[1]), Ok(vec!["0".into()]));
}

/// [`unary`] with a kernel that fails for some values, and the output functions: over every
/// selection of eight rows, of a column and of a constant.
#[test]
fn one_argument_is_computed_as_row_by_row() {
    static NEGATE: Function = Function::strict(0, "negate", 1, |call| {
        unary(call, i32::overflowing_neg, |_| {
            ExecError::data("22003", "integer out of range")
        })
    });
    let output = |ty: Type| ty.output().unwrap();
    let ints = [1, i32::MIN, 7, i32::MAX, i32::MIN, 0, -5, 9].map(Int);
    let bools = [true, false, false, true, true, false, true, false].map(Bool);
    let mut faults = 0;
    for (function, result, ty, kind, values) in [
        (&NEGATE, INT, INT, Kind::Int4, ints),
        (output(INT), TEXT, INT, Kind::Int4, ints),
        (output(BOOLEAN), TEXT, BOOLEAN, Kind::Bool, bools),
    ] {
        let (cx, _) = context(1 << 20, 1);
        for constant in [None, Some(0), Some(1)] {
            let args = || match constant {
                None => vec![vector(kind, &values, &cx.account).unwrap()],
                Some(at) => {
                    let one = vector(kind, &values[at..=at], &cx.account).unwrap();
                    vec![one.into_constant().unwrap()]
                }
            };
            faults += every_selection(function, (&[ty], result), args);
        }
    }
    assert!(faults > 400, "{faults}");
    // The values themselves, NULL's cell among the others.
    let (cx, _) = context(1 << 20, 1);
    let ints = [Int(i32::MIN), Int(0), Null, Int(i32::MAX)];
    let ints = vector(Kind::Int4, &ints, &cx.account).unwrap();
    assert_eq!(
        call(43, (&[INT], TEXT), vec![ints], 4, &[0, 1, 3]),
        Ok(["-2147483648", "0", "2147483647"].map(str::to_owned).into())
    );
    for (oid, ty, kind, value, word) in [
        (1243, BOOLEAN, Kind::Bool, Bool(true), "t"),
        (1243, BOOLEAN, Kind::Bool, Bool(false), "f"),
        (43, INT, Kind::Int4, Int(-7), "-7"),
    ] {
        let one = vector(kind, &[value], &cx.account).unwrap();
        let one = vec![one.into_constant().unwrap()];
        assert_eq!(
            call(oid, (&[ty], TEXT), one, 4, &[0, 1, 2, 3]),
            Ok(vec![word.to_owned(); 4])
        );
    }
}

/// F4: a call with fewer or more arguments, or types, than the function has.
#[test]
fn a_call_with_another_number_of_arguments_is_refused() {
    let (cx, _) = context(1 << 20, 1);
    let mut all = 0;
    for function in families().flatten() {
        assert!((1..=2).contains(&function.args), "{}", function.name);
        for (args, types) in (0..4).flat_map(|n| [(n, n), (function.args, n), (n, function.args)]) {
            if (args, types) == (function.args, function.args) {
                continue;
            }
            let column = Arc::new(vector(Kind::Int4, &[Int(1)], &cx.account).unwrap());
            let args = vec![column; args];
            let types = vec![INT; types];
            let mut out = Vector::new(Kind::Int4, 1, &cx.account).unwrap();
            let mut call = Call::new(&args, &types, &[0], &mut out, INT, &cx);
            match function.call(&mut call) {
                Err(Stop::Whole(error)) => assert_eq!(error.parts().sqlstate, "XX000"),
                other => panic!("{} {other:?}", function.name),
            }
            all += 1;
        }
    }
    assert!(all > 100, "{all}");
    // Nor for a row that one of its vectors does not have. A constant has them all.
    let column =
        |len: usize| Arc::new(vector(Kind::Int4, &vec![Int(1); len], &cx.account).unwrap());
    let one = vector(Kind::Int4, &[Int(1)], &cx.account).unwrap();
    let one = Arc::new(one.into_constant().unwrap());
    for (left, right, out, fits) in [
        (column(3), column(3), 3, true),
        (column(3), Arc::clone(&one), 3, true),
        (column(2), Arc::clone(&one), 3, false),
        (one, column(2), 3, false),
        (column(3), column(3), 2, false),
    ] {
        let mut out = Vector::new(Kind::Int4, out, &cx.account).unwrap();
        let args = [left, right];
        let mut call = Call::new(&args, &[INT; 2], &[0, 2], &mut out, INT, &cx);
        let done = function(177).unwrap().call(&mut call);
        assert!(matches!(
            (fits, done),
            (true, Ok(())) | (false, Err(Stop::Whole(ExecError::Internal(_))))
        ));
    }
    // A refusal that a kernel gives for a row is the call's, for which fewer rows are tried.
    static REFUSED: Function = Function::strict(0, "refused", 0, |call| {
        let row = usize::from(call.rows[0]);
        let error = ExecError::OutOfMemory { wanted: 7 };
        Err(Stop::Fault(Fault { row, error }))
    });
    let mut out = Vector::new(Kind::Int4, 1, &cx.account).unwrap();
    let done = REFUSED.call(&mut Call::new(&[], &[], &[0], &mut out, INT, &cx));
    assert_eq!(done, Err(Stop::Whole(ExecError::OutOfMemory { wanted: 7 })));
    // No row is no call: this kernel would look for the first.
    let done = REFUSED.call(&mut Call::new(&[], &[], &[], &mut out, INT, &cx));
    assert_eq!(done, Ok(()));
}

/// `array_out` without its quotes: what an element prints as is its type's to say.
fn elements(call: &mut Call<'_>) -> Result<(), Stop> {
    let element = call.types[0].element();
    let output = element.and_then(Type::output);
    let (Some(element), Some(output)) = (element, output) else {
        let error = ExecError::NotSupported("text of this element type".into());
        return Err(Stop::Whole(error));
    };
    let Data::Array(arrays, values) = call.args[0].data() else {
        return Err(Stop::Whole(ExecError::Internal("no array")));
    };
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let of = arrays[row].elements;
        let (from, len) = (of.start as usize, of.len as usize);
        // The elements of one array, as a column of their own.
        let mut column = Vector::new(values.form(), 0, &call.cx.account)?;
        column.append(values, from..from + len)?;
        let present: Vec<u16> = (0..u16::MAX)
            .take(len)
            .filter(|n| !column.is_null(usize::from(*n)))
            .collect();
        let args = [Arc::new(column)];
        let mut texts = Vector::new(Kind::Bytes, len, &call.cx.account)?;
        let (types, cx) = ([element], call.cx);
        output.call(&mut Call::new(
            &args, &types, &present, &mut texts, TEXT, cx,
        ))?;
        let mut out = call.out.writer();
        for n in 0..len {
            out.push(if n > 0 { b"," } else { b"" })?;
            let null = args[0].is_null(n);
            out.push(if null { b"NULL" } else { texts.get_bytes(n)? })?;
        }
        out.finish(row)?;
    }
    Ok(())
}

#[test]
fn a_function_finds_that_of_an_element_by_its_type() {
    static ELEMENTS: Function = Function::strict(0, "elements", 1, elements);
    let (cx, _) = context(1 << 20, 1);
    let array = |kind: Kind, values: &[Value]| {
        let mut array = Vector::new(Form::Array(kind), 1, &cx.account).unwrap();
        let elements = vector(kind, values, &cx.account).unwrap();
        let len = u32::try_from(values.len()).unwrap();
        array
            .set_array(0, &elements, Span { start: 0, len }, b"")
            .unwrap();
        array
    };
    for (oid, kind, values, wanted) in [
        (
            1007,
            Kind::Int4,
            &[Int(7305), Null, Int(-1)][..],
            "7305,NULL,-1",
        ),
        (1000, Kind::Bool, &[Null, Bool(true)], "NULL,t"),
        (
            1009,
            Kind::Bytes,
            &[Value::Text("a"), Value::Text("")],
            "a,",
        ),
        (1007, Kind::Int4, &[], ""),
    ] {
        let args = vec![array(kind, values)];
        let got = answer(&ELEMENTS, (&[Type::of(oid)], TEXT), args, 1, &[0]);
        assert_eq!(got, Ok(vec![wanted.to_owned()]));
    }
    // date[] has the cells of int4[], and not its text: none before the family has date_out.
    let args = [Arc::new(array(Kind::Int4, &[Int(7305)]))];
    let mut out = Vector::new(Kind::Bytes, 1, &cx.account).unwrap();
    let types = [Type::of(1182)];
    let mut call = Call::new(&args, &types, &[0], &mut out, TEXT, &cx);
    let done = ELEMENTS.call(&mut call);
    let date = Type::of(1082).output();
    assert_eq!(done.is_ok(), date.is_some());
    assert!(done.is_ok() || text(&out, 0).is_empty());
}

/// `pg_type` of 17.11 for the types of the slice and their arrays.
#[test]
fn a_type_has_the_form_and_the_functions_of_postgres() {
    let names = [
        "int4in", "int4out", "boolin", "boolout", "textin", "textout",
    ];
    let mut found = 0;
    for line in include_str!("support/pg17_types.txt").lines() {
        let words: Vec<&str> = line.split(' ').collect();
        let number = |n: usize| words[n].parse::<u32>().unwrap();
        let (ty, array) = (Type::of(number(0)), Type::of(number(1)));
        let modified = Type { typmod: 7, ..array };
        assert_eq!(ty.element(), None);
        assert_eq!(array.element(), Some(ty));
        assert_eq!(modified.element(), Some(Type { typmod: 7, ..ty }));
        let kind = Kind::of(ty.oid).unwrap();
        assert_eq!(
            (ty.form(), array.form()),
            (Some(Form::Scalar(kind)), Some(Form::Array(kind)))
        );
        for (function, oid, name) in [
            (ty.input(), number(2), words[3]),
            (ty.output(), number(4), words[5]),
            (array.input(), number(6), words[7]),
            (array.output(), number(8), words[9]),
        ] {
            assert_eq!(function.map(|f| f.oid), crate::function(oid).map(|f| f.oid));
            assert!(function.is_none_or(|f| f.name == name && f.args == 1));
            assert_eq!(names.contains(&name), function.is_some(), "{name}");
            found += usize::from(function.is_some());
        }
    }
    assert_eq!(found, 6);
    assert_eq!(
        (Type::of(26).form(), Type::of(26).output().is_none()),
        (None, true)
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
    for (oid, ty, table) in [(42, INT, INT4), (1242, BOOLEAN, BOOL)] {
        for (word, wanted) in table {
            let word = vector(Kind::Bytes, &[Value::Text(word)], &cx.account).unwrap();
            let got = match call(oid, (&[TEXT], ty), vec![word], 1, &[0]) {
                Ok(value) => value[0].clone(),
                Err((_, error)) => error,
            };
            assert_eq!(got, *wanted);
        }
    }
}

include!("support/pg17_input.rs");

/// A row's error quotes the whole of its value; when that does not fit it is the call's 53200,
/// for which fewer rows are tried, and no error of the row with a text cut short.
#[test]
fn an_error_quotes_a_long_value_or_is_53200() {
    let long: &'static str = String::leak("9".repeat(100_000));
    for (oid, name, state) in [
        (42, "value \"@\" is out of range for type integer", "22003"),
        (
            1242,
            "invalid input syntax for type boolean: \"@\"",
            "22P02",
        ),
    ] {
        let (cx, _) = context(1 << 20, 1);
        let args = [Arc::new(
            vector(Kind::Bytes, &[Value::Text(long)], &cx.account).unwrap(),
        )];
        let ty = if oid == 42 { INT } else { BOOLEAN };
        let words = name.replace('@', long);
        for (cap, fits) in [(1000 + words.len(), true), (words.len(), false)] {
            let (cx, account) = context(cap, 1);
            let mut out = Vector::new(ty.form().unwrap(), 1, &cx.account).unwrap();
            let mut call = Call::new(&args, &[TEXT], &[0], &mut out, ty, &cx);
            let stop = function(oid).unwrap().call(&mut call).unwrap_err();
            match stop {
                Stop::Fault(fault) => {
                    assert!(fits);
                    let parts = fault.error.parts();
                    assert_eq!((&*parts.sqlstate, &*parts.message), (state, &*words));
                    assert!(account.used() >= words.len());
                }
                Stop::Whole(error) => {
                    assert!(!fits);
                    let wanted = words.len();
                    assert_eq!(error, ExecError::OutOfMemory { wanted });
                }
            }
        }
    }
}
