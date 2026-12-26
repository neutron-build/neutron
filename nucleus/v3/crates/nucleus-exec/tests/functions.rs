//! F1–F4 and the tables: functions called without a program.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use nucleus_exec::batch::Rows;
use nucleus_exec::context::Cause;
use nucleus_exec::functions::{Call, Fault, Function, Stop, Stopped, families, function, unary};
use nucleus_exec::vector::{Data, Span};
use nucleus_exec::{Context, ExecError, Form, Kind, MAX_ROWS, Type, Vector};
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

/// These rows of a call, as a caller of one's own has them.
fn some(rows: &[u16]) -> Rows<'_> {
    Rows::new(rows).unwrap()
}

/// The first `len` rows.
fn first(len: usize) -> Vec<u16> {
    (0..u16::try_from(len).unwrap()).collect()
}

/// What stopped a call, its rows being the caller's.
fn stopped(done: Result<(), Stopped>) -> Result<(), Stop> {
    done.map_err(Stopped::of_same_rows)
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
        assert!((0..=4).contains(&function.args), "{}", function.name);
        assert!((0..6).all(|n| function.takes(n) == (n == function.args)));
        for (args, types) in (0..6).flat_map(|n| [(n, n), (function.args, n), (n, function.args)]) {
            if (args, types) == (function.args, function.args) {
                continue;
            }
            let column = Arc::new(vector(Kind::Int4, &[Int(1)], &cx.account).unwrap());
            let args = vec![column; args];
            let types = vec![INT; types];
            let mut out = Vector::new(Kind::Int4, 1, &cx.account).unwrap();
            let done = function.call(&args, &types, some(&[0]), &mut out, INT, &cx);
            match stopped(done) {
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
        let plus = function(177).unwrap();
        let done = plus.call(&args, &[INT; 2], some(&[0, 2]), &mut out, INT, &cx);
        assert!(matches!(
            (fits, stopped(done)),
            (true, Ok(())) | (false, Err(Stop::Whole(ExecError::Internal(_))))
        ));
    }
    // No row is no call: this kernel would look for the first.
    static FIRST: Function = Function::strict(0, "first", 0, |call| {
        call.out.cells_mut::<i32>()?[usize::from(call.rows[0])] = 1;
        Ok(())
    });
    let mut out = Vector::new(Kind::Int4, 1, &cx.account).unwrap();
    for rows in [&[][..], &[0]] {
        let done = FIRST.call(&[], &[], some(rows), &mut out, INT, &cx);
        assert_eq!(done, Ok(()));
        assert_eq!(text(&out, 0), rows.len().to_string());
    }
}

/// Rows out of their order, twice or behind the longest batch are none: "the first row that
/// fails" would not be the first, and the last would not say how far the vectors must go.
#[test]
fn rows_are_ascending_or_there_are_none() {
    let last = u16::try_from(MAX_ROWS).unwrap() - 1;
    for wrong in [
        &[7, 1][..],
        &[1, 1],
        &[0, 2, 1],
        &[last + 1],
        &[0, u16::MAX],
    ] {
        let error = Rows::new(wrong).unwrap_err();
        assert_eq!(error.parts().sqlstate, "XX000", "{wrong:?}");
    }
    for right in [&[][..], &[0], &[1, 7], &[last]] {
        let rows = some(right);
        assert!(rows.iter().eq(right) && rows.into_iter().eq(right));
    }
}

/// A strict function called from outside a program: its NULLs, and what the result held
/// before, are the call's to see to, for few rows and for many.
#[test]
fn a_strict_function_is_called_with_nulls_and_makes_them() {
    static PLUS_ONE: Function = Function::strict(0, "plus_one", 1, |call| {
        let mut before = None;
        for row in call.rows.iter().map(|row| usize::from(*row)) {
            assert!(!call.args[0].is_null(row) && !call.out.is_null(row));
            assert!(before.is_none_or(|before| before < row));
            before = Some(row);
            call.out.cells_mut::<i32>()?[row] = call.args[0].cells::<i32>()?[row] + 1;
        }
        Ok(())
    });
    let (cx, account) = context(1 << 20, 1);
    let mut called = 0;
    for len in [1, 2, 63, 64, 65, 66, 1000, MAX_ROWS] {
        // 65: of so many rows the last alone.
        for every in [1, 2, 3, 64, 65, 5000] {
            let null = |row: usize| (row + 1).is_multiple_of(every);
            let values: Vec<Value> = (0..len)
                .map(|row| if null(row) { Null } else { Int(7) })
                .collect();
            let args = [Arc::new(vector(Kind::Int4, &values, &cx.account).unwrap())];
            let mut out = Vector::new(Kind::Int4, len, &cx.account).unwrap();
            // Every other row, and all of them; twice, over the NULLs of the time before.
            for step in [2, 1, 1] {
                let rows: Vec<u16> = first(len).into_iter().step_by(step).collect();
                out.set_null(len / 2, true).unwrap();
                let done = PLUS_ONE.call(&args, &[INT], some(&rows), &mut out, INT, &cx);
                assert_eq!(done, Ok(()));
                for row in rows.into_iter().map(usize::from) {
                    let wanted = if null(row) { "NULL" } else { "8" };
                    assert_eq!(text(&out, row), wanted, "{len} {every} {step} {row}");
                }
                called += 1;
            }
            assert_eq!(account.used(), args[0].charged() + out.charged());
        }
    }
    assert_eq!(called, 144);
    // The whole of `out` is the call's: a NULL behind the last row goes too.
    let seven = [Arc::new(
        vector(Kind::Int4, &[Int(7); 4], &cx.account).unwrap(),
    )];
    let mut out = vector(Kind::Int4, &[Int(1), Null, Int(3), Null], &cx.account).unwrap();
    let done = PLUS_ONE.call(&seven, &[INT], some(&[0]), &mut out, INT, &cx);
    assert_eq!((done, text(&out, 0)), (Ok(()), "8".to_owned()));
    assert!((0..4).all(|row| !out.is_null(row)));
    // A constant NULL, and one that is not strict: it sees the NULL, and finds none in `out`.
    static OR_SEVEN: Function = Function::nullable(0, "or_seven", 2, |call| {
        for row in call.rows.iter().map(|row| usize::from(*row)) {
            assert!(!call.out.is_null(row));
            let null = call.args.iter().any(|arg| arg.is_null(row));
            call.out.cells_mut::<i32>()?[row] = if null { 7 } else { 1 };
        }
        Ok(())
    });
    let column = Arc::new(vector(Kind::Int4, &[Int(1), Int(2)], &cx.account).unwrap());
    let one = vector(Kind::Int4, &[Null], &cx.account).unwrap();
    let args = [column, Arc::new(one.into_constant().unwrap())];
    let mut out = vector(Kind::Int4, &[Null, Null], &cx.account).unwrap();
    for (function, wanted) in [(&OR_SEVEN, "7"), (function(177).unwrap(), "NULL")] {
        let done = function.call(&args, &[INT; 2], some(&[0, 1]), &mut out, INT, &cx);
        assert_eq!(done, Ok(()));
        assert_eq!([0, 1].map(|row| text(&out, row)), [wanted; 2]);
    }
    // One that gives NULL for a row alone and the text `NULL` for it beside another: the kit
    // compares values, whose texts are the same here.
    static SAYS_NULL: Function = Function::strict(0, "says_null", 1, |call| {
        for row in call.rows.iter().map(|row| usize::from(*row)) {
            if call.rows.len() == 1 {
                call.out.set_null(row, true)?;
            } else {
                call.out.set_bytes(row, b"NULL")?;
            }
        }
        Ok(())
    });
    let args = || vec![vector(Kind::Int4, &[Int(1); 8], &context(1 << 20, 1).0.account).unwrap()];
    let types: (&[Type], Type) = (&[INT], TEXT);
    let texts = |rows| answer(&SAYS_NULL, types, args(), 8, rows).unwrap();
    assert_eq!([texts(&[1]), texts(&[2])].concat(), texts(&[1, 2]));
    let noticed = std::panic::catch_unwind(|| every_selection(&SAYS_NULL, types, args));
    assert!(noticed.is_err());
}

/// What a kernel gives as a row's error though it is none of a value, and what it gives for a
/// row that is not its own.
#[test]
fn what_is_no_rows_is_the_whole_calls() {
    fn fault(call: &mut Call<'_>) -> Result<(), Stop> {
        let error = match call.result.typmod {
            0 => ExecError::OutOfMemory { wanted: 7 },
            1 => ExecError::Canceled(Cause::StatementTimeout),
            2 => ExecError::Internal("a plan"),
            3 | 5 => ExecError::NotSupported("a form".into()),
            _ => ExecError::data("22012", "division by zero"),
        };
        // A value's error, and whose is not said.
        if call.result.typmod > 4 {
            return Err(error.into());
        }
        // Row 2 is not given.
        let row = if call.rows.len() == 3 { 1 } else { 2 };
        Err(Stop::Fault(Fault { row, error }))
    }
    static FAULT: Function = Function::strict(0, "fault", 0, fault);
    let (cx, _) = context(1 << 10, 1);
    let mut out = Vector::new(Kind::Int4, 4, &cx.account).unwrap();
    let mut call_of = |typmod, rows: &[u16]| {
        let result = Type { typmod, ..INT };
        FAULT.call(&[], &[], some(rows), &mut out, result, &cx)
    };
    // Whose the error is comes first: a refusal and a cancel stay what they are, whichever row
    // the kernel named. Only a row's own error is a broken kernel's when the row is not its.
    let (given, other) = (&[0, 1, 3][..], &[0, 1][..]);
    for (typmod, rows, state) in [
        (0, given, "53200"),
        (1, given, "57014"),
        (2, given, "XX000"),
        (0, other, "53200"),
        (1, other, "57014"),
        (2, other, "XX000"),
        (3, other, "XX000"),
        (4, other, "XX000"),
        (5, given, "XX000"),
        (6, given, "XX000"),
    ] {
        let mut call = || call_of(typmod, rows);
        for stop in [call().map_err(|s| s.of_row(9)), stopped(call())] {
            let Err(Stop::Whole(error)) = stop else {
                panic!("{typmod} {rows:?} {stop:?}")
            };
            assert_eq!(error.parts().sqlstate, state, "{typmod} {rows:?}");
            let of_the_timeout = ExecError::Canceled(Cause::StatementTimeout);
            assert!(typmod != 1 || error == of_the_timeout);
        }
    }
    let mut call = |typmod| call_of(typmod, given);
    for (typmod, state) in [(3, "0A000"), (4, "22012")] {
        for (stop, wanted) in [
            (call(typmod).map_err(|s| s.of_row(9)), 9),
            (stopped(call(typmod)), 1),
        ] {
            let Err(Stop::Fault(Fault { row, error })) = stop else {
                panic!("{typmod} {stop:?}")
            };
            assert_eq!((row, &*error.parts().sqlstate), (wanted, state));
        }
    }
}

/// F5: no kernel runs for a statement that is to stop, whoever calls it.
#[test]
fn a_cancel_is_seen_before_every_call() {
    static STOPS: Function = Function::strict(0, "stops", 0, |call| {
        call.cx.interrupt.set(Cause::Request);
        Ok(())
    });
    let (cx, _) = context(1 << 10, 1);
    let mut out = Vector::new(Kind::Int4, 1, &cx.account).unwrap();
    let mut call = || STOPS.call(&[], &[], some(&[0]), &mut out, INT, &cx);
    assert_eq!(call(), Ok(()));
    let error = ExecError::Canceled(Cause::Request);
    assert_eq!(stopped(call()), Err(Stop::Whole(error)));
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
        let args = [Arc::new(column)];
        let mut texts = Vector::new(Kind::Bytes, len, &call.cx.account)?;
        let all = first(len);
        let done = output.call(&args, &[element], some(&all), &mut texts, TEXT, call.cx);
        done.map_err(|stopped| stopped.of_row(row))?;
        let mut out = call.out.writer();
        for n in 0..len {
            out.push(if n > 0 { b"," } else { b"" })?;
            let null = texts.is_null(n);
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
    let done = ELEMENTS.call(&args, &types, some(&[0]), &mut out, TEXT, &cx);
    let date = Type::of(1082).output();
    assert_eq!(done.is_ok(), date.is_some());
    assert!(done.is_ok() || text(&out, 0).is_empty());
}

/// An element's error is its array's, by the array's row and not by the element's number,
/// which may be another array's.
#[test]
fn a_fault_of_an_element_is_its_arrays() {
    fn halves(call: &mut Call<'_>) -> Result<(), Stop> {
        let Data::Array(arrays, values) = call.args[0].data() else {
            return Err(Stop::Whole(ExecError::Internal("no array")));
        };
        let cx: &Context = call.cx;
        for row in call.rows.iter().map(|row| usize::from(*row)) {
            let of = arrays[row].elements;
            let (from, len) = (of.start as usize, of.len as usize);
            let mut column = Vector::new(values.form(), 0, &cx.account)?;
            column.append(values, from..from + len)?;
            let four = vector(Kind::Int4, &[Int(4)], &cx.account)?.into_constant()?;
            let args = [Arc::new(four), Arc::new(column)];
            let mut out = Vector::new(Kind::Int4, len, &cx.account)?;
            let divide = function(154).ok_or(ExecError::Internal("no int4div"))?;
            let done = divide.call(&args, &[INT; 2], some(&first(len)), &mut out, INT, cx);
            done.map_err(|stopped| stopped.of_row(row))?;
            let values = (0..len).filter(|n| !out.is_null(*n));
            let sum: i32 = values.map(|n| out.cells::<i32>().unwrap()[n]).sum();
            call.out.cells_mut::<i32>()?[row] = sum;
        }
        Ok(())
    }
    static HALVES: Function = Function::strict(0, "halves", 1, halves);
    let (cx, _) = context(1 << 20, 1);
    let args = || {
        let arrays = [
            Value::Array(&[Int(1), Int(2)]),
            Value::Array(&[Null, Int(4)]),
            Null,
            Value::Array(&[Int(1), Int(0)]),
            Value::Array(&[Int(1)]),
            Value::Array(&[Int(0)]),
            Value::Array(&[]),
            Value::Array(&[Null]),
        ];
        vec![vector(Form::Array(Kind::Int4), &arrays, &cx.account).unwrap()]
    };
    let types: (&[Type], Type) = (&[Type::of(1007)], INT);
    let got = answer(&HALVES, types, args(), 8, &[0, 1, 2, 4, 6, 7]);
    let wanted = ["6", "1", "NULL", "4", "0", "0"].map(str::to_owned);
    assert_eq!(got, Ok(wanted.into()));
    // Element 1 of row 3, and element 0 of row 5.
    for (rows, row) in [(&[0, 1, 3, 5][..], 3), (&[0, 1, 5], 5)] {
        let error = "22012 division by zero".to_owned();
        assert_eq!(answer(&HALVES, types, args(), 8, rows), Err((row, error)));
    }
    assert!(every_selection(&HALVES, types, args) > 100);
}

/// `pg_type` of 17.11 for the types of the slice and their arrays.
#[test]
fn a_type_has_the_form_and_the_functions_of_postgres() {
    let names = [
        "int2in",
        "int2out",
        "int4in",
        "int4out",
        "int8in",
        "int8out",
        "boolin",
        "boolout",
        "textin",
        "textout",
        "float4in",
        "float4out",
        "float8in",
        "float8out",
        "numeric_in",
        "numeric_out",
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
    assert_eq!(found, 16);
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
            let input = function(oid).unwrap();
            let done = input.call(&args, &[TEXT], some(&[0]), &mut out, ty, &cx);
            match stopped(done).unwrap_err() {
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
