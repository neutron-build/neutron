//! bool, int2, int4 and int8 against 17.11 (`support/pg17_int.sql`), F1 for each of their kernels,
//! `random(least, most)`, and the cancel of a long text (F5).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use nucleus_exec::batch::Rows;
use nucleus_exec::context::{Cause, Host, Interrupt};
use nucleus_exec::functions::{Function, Stopped, Volatility, boolean, function, int};
use nucleus_exec::memory::Account;
use nucleus_exec::{Context, ExecError, Kind, Type, Vector};
use nucleus_exec_testkit::kernels::{Answer, answer, every_selection};
use nucleus_exec_testkit::values::{
    Value, Value::Bool, Value::Int, Value::Int2, Value::Int8, Value::Null, context, read, vector,
};

const RECORDED: &str = include_str!("support/pg17_int.txt");
const TEXT: Type = Type::of(25);

fn rows_of(kind: &str) -> impl Iterator<Item = Vec<&'static str>> {
    let lines = RECORDED.lines().map(|line| line.split('|').collect());
    lines.filter(move |row: &Vec<&str>| row[0] == kind)
}

fn type_of(oid: &str) -> Type {
    Type::of(oid.parse().unwrap())
}

fn call(function: &Function, types: (&[Type], Type), args: Vec<Vector>, len: usize) -> Answer {
    let rows: Vec<u16> = (0..u16::try_from(len).unwrap()).collect();
    answer(function, types, args, len, &rows)
}

/// The value that the type's input function reads, as a column of one row.
fn typed(word: &'static str, ty: Type) -> Vector {
    let (cx, _) = context(1 << 20, 1);
    let args = [Arc::new(
        vector(Kind::Bytes, &[Value::Text(word)], &cx.account).unwrap(),
    )];
    let mut out = Vector::new(ty.form().unwrap(), 1, &cx.account).unwrap();
    let rows = Rows::new(&[0]).unwrap();
    let done = ty.input().unwrap();
    done.call(&args, &[TEXT], rows, &mut out, ty, &cx).unwrap();
    out
}

/// What the function gives for these words, by the output function of its result.
fn told(function: &Function, types: (&[Type], Type), words: &[&'static str]) -> String {
    let (cx, _) = context(1 << 20, 1);
    let typed = words.iter().zip(types.0).map(|(word, ty)| typed(word, *ty));
    let args: Vec<Arc<Vector>> = typed.map(Arc::new).collect();
    let rows = Rows::new(&[0]).unwrap();
    let mut out = Vector::new(types.1.form().unwrap(), 1, &cx.account).unwrap();
    let done = function.call(&args, types.0, rows, &mut out, types.1, &cx);
    if let Err(stopped) = done.map_err(Stopped::of_same_rows) {
        let nucleus_exec::functions::Stop::Fault(fault) = stopped else {
            panic!("{stopped:?}")
        };
        let parts = fault.error.parts();
        return format!("{} {}", parts.sqlstate, parts.message);
    }
    let output = types.1.output().unwrap();
    call(output, (&[types.1], TEXT), vec![out], 1).unwrap()[0].clone()
}

/// What only aggregates, windows, indexes and hashes call: their cards bring what they need of it.
fn is_support(name: &str) -> bool {
    let ends = [
        "cmp",
        "larger",
        "smaller",
        "inc",
        "dec",
        "_sum",
        "_statefunc",
    ];
    name.starts_with("hashint") || name == "in_range" || ends.iter().any(|end| name.ends_with(end))
}

/// Every function of 17.11 over these types alone: its row in the table, and its answer for each
/// combination of the values, by the input and the output functions.
#[test]
fn every_function_answers_as_postgres_does() {
    let values: HashMap<(&str, &str), Vec<&str>> = rows_of("V")
        .map(|row| ((row[1], row[2]), row[3].split(' ').collect()))
        .collect();
    let (mut seen, mut answers, mut errors) = (BTreeSet::new(), 0, 0);
    for row in rows_of("F") {
        let (oid, name): (u32, &str) = (row[1].parse().unwrap(), row[2]);
        let Some(function) = function(oid) else {
            assert!(is_support(name), "{name} has no kernel");
            continue;
        };
        seen.insert(oid);
        let volatility = match row[6] {
            "i" => Volatility::Immutable,
            other => {
                assert_eq!(other, "v");
                Volatility::Volatile
            }
        };
        assert_eq!(
            (
                function.name,
                function.args,
                function.volatility,
                function.strict
            ),
            (name, row[5].parse().unwrap(), volatility, row[7] == "t")
        );
        if volatility == Volatility::Volatile {
            continue;
        }
        let types: Vec<Type> = row[3].split(' ').map(type_of).collect();
        let mut wanted = row[8].split(';');
        let by = if name.ends_with("shl") || name.ends_with("shr") {
            "by"
        } else {
            "of"
        };
        let oids: Vec<&str> = row[3].split(' ').collect();
        let (first, second) = match oids[..] {
            [one] => (&values[&("one", one)], None),
            [a, b] => (&values[&("of", a)], Some(&values[&(by, b)])),
            _ => panic!("{name}"),
        };
        for a in first {
            for b in second.map_or(&["-"][..], |of| &of[..]) {
                let words = &[*a, *b][..types.len()];
                let got = told(function, (&types, type_of(row[4])), words);
                assert_eq!(got, wanted.next().unwrap(), "{name} {words:?}");
                answers += 1;
                errors += usize::from(got.contains("out of range") || got.contains("by zero"));
            }
        }
        assert_eq!(wanted.next(), None);
    }
    // No function of the two tables was left out of the recording but the input and output ones.
    let tables = int::FUNCTIONS.iter().chain(boolean::FUNCTIONS);
    let left: Vec<&str> = tables
        .filter(|f| !seen.contains(&f.oid))
        .map(|f| f.name)
        .collect();
    let io = [
        "int2in", "int2out", "int4in", "int4out", "int8in", "int8out", "boolin", "boolout",
    ];
    assert_eq!(left, io);
    assert_eq!((answers, errors), (7963, 479));
}

/// 84 words read as each of the three.
#[test]
fn texts_are_read_as_postgres_does() {
    let mut count: BTreeMap<&str, usize> = BTreeMap::new();
    let plain = |text: &str| {
        let text = text
            .replace("\\t", "\t")
            .replace("\\n", "\n")
            .replace("\\r", "\r");
        text.replace("\\v", "\u{b}").replace("\\f", "\u{c}")
    };
    for row in rows_of("I") {
        let ty = type_of(row[1]);
        let word: &'static str = String::leak(plain(row[2]));
        let (cx, _) = context(1 << 20, 1);
        let args = vec![vector(Kind::Bytes, &[Value::Text(word)], &cx.account).unwrap()];
        let got = match call(ty.input().unwrap(), (&[TEXT], ty), args, 1) {
            Ok(value) => value[0].clone(),
            Err((_, error)) => error,
        };
        assert_eq!(got, plain(row[3]), "{word:?}");
        *count.entry(row[1]).or_default() += 1;
    }
    assert_eq!(count.into_values().collect::<Vec<_>>(), [84; 3]);
}

/// Eight values of a type, with its edges and a NULL, for the left and the right of an operator.
fn eight(ty: Type, right: bool) -> [Value; 8] {
    let (left, by) = ([1, 0, 7, 1, 0, -5, 0, 9], [1, -1, 0, 1, 3, 2, 1, 0]);
    let edges = [(1, false), (3, true), (6, false)];
    let mut values = (if right { by } else { left }).map(|n: i8| match ty.oid {
        16 => Bool(n > 0),
        21 => Int2(n.into()),
        23 => Int(n.into()),
        _ => Int8(n.into()),
    });
    if right {
        values[7] = Null;
        return values;
    }
    for (row, most) in edges {
        values[row] = match (ty.oid, most) {
            (16, most) => Bool(most),
            (21, true) => Int2(i16::MAX),
            (21, false) => Int2(i16::MIN),
            (23, true) => Int(i32::MAX),
            (23, false) => Int(i32::MIN),
            (_, true) => Int8(i64::MAX),
            (_, false) => Int8(i64::MIN),
        };
    }
    values[4] = Null;
    values
}

/// F1 and F2 for every kernel but the volatile ones, over columns and constants.
#[test]
fn a_kernel_answers_as_its_rows_do_one_by_one() {
    let (cx, _) = context(1 << 20, 1);
    let column =
        |ty: Type, values: &[Value]| vector(ty.form().unwrap(), values, &cx.account).unwrap();
    let mut faults = 0;
    for row in rows_of("F").filter(|row| row[6] == "i") {
        let Some(function) = function(row[1].parse().unwrap()) else {
            continue;
        };
        let types: Vec<Type> = row[3].split(' ').map(type_of).collect();
        // Which argument is one value for all rows, and which of the eight.
        let shapes = if types.len() == 1 {
            vec![None, Some((0, 1))]
        } else {
            vec![None, Some((0, 1)), Some((1, 1)), Some((1, 2))]
        };
        for shape in shapes {
            let args = || {
                let of = types.iter().enumerate().map(|(place, ty)| {
                    let values = eight(*ty, place == 1);
                    match shape {
                        Some((constant, at)) if constant == place => {
                            column(*ty, &values[at..=at]).into_constant().unwrap()
                        }
                        _ => column(*ty, &values),
                    }
                });
                of.collect()
            };
            faults += every_selection(function, (&types, type_of(row[4])), args);
        }
    }
    for ty in [16, 20, 21, 23].map(Type::of) {
        let args = || vec![column(ty, &eight(ty, false))];
        every_selection(ty.output().unwrap(), (&[ty], TEXT), args);
        let words = ["1", " 0", "x", "1", "0", "2147483648", "", "1"].map(Value::Text);
        let args = || vec![column(TEXT, &words)];
        faults += every_selection(ty.input().unwrap(), (&[TEXT], ty), args);
    }
    assert!(faults > 10_000, "{faults}");
}

/// A host whose random bytes are foretold: numbers in turn, the last one for ever after.
#[derive(Debug)]
struct Foretold {
    numbers: Mutex<Vec<u64>>,
    interrupt: Arc<Interrupt>,
}

impl Host for Foretold {
    fn now(&self) -> Result<i64, ExecError> {
        Err(ExecError::Internal("no clock"))
    }

    /// Stops the statement when only the last is left.
    fn random(&self, bytes: &mut [u8]) -> Result<(), ExecError> {
        let mut numbers = self.numbers.lock().unwrap();
        bytes.copy_from_slice(&numbers[0].to_le_bytes());
        if numbers.len() > 1 {
            numbers.remove(0);
        } else {
            self.interrupt.set(Cause::Request);
        }
        Ok(())
    }
}

/// `random` of these bounds for each row, with these random numbers.
fn drawn(ty: Type, bounds: &[(Value, Value)], numbers: &[u64]) -> Result<Vec<String>, String> {
    let (mut cx, _) = context(1 << 20, 1);
    cx.host = Arc::new(Foretold {
        numbers: Mutex::new(numbers.to_vec()),
        interrupt: Arc::clone(&cx.interrupt),
    });
    let (least, most): (Vec<Value>, Vec<Value>) = bounds.iter().copied().unzip();
    let form = ty.form().unwrap();
    let args = [least, most].map(|of| Arc::new(vector(form, &of, &cx.account).unwrap()));
    let mut out = Vector::new(form, bounds.len(), &cx.account).unwrap();
    let rows: Vec<u16> = (0..u16::try_from(bounds.len()).unwrap()).collect();
    let function = function(if ty.oid == 23 { 6339 } else { 6340 }).unwrap();
    let rows = Rows::new(&rows).unwrap();
    let done = function.call(&args, &[ty; 2], rows, &mut out, ty, &cx);
    match done.map_err(Stopped::of_same_rows) {
        Ok(()) => Ok((0..bounds.len())
            .map(|row| read(&out, row).to_string())
            .collect()),
        Err(nucleus_exec::functions::Stop::Fault(fault)) => {
            let parts = fault.error.parts();
            Err(format!(
                "{} {} {}",
                fault.row, parts.sqlstate, parts.message
            ))
        }
        Err(nucleus_exec::functions::Stop::Whole(error)) => Err(format!("{error:?}")),
    }
}

#[test]
fn a_random_number_lies_between_its_bounds() {
    let (int, bigint) = (Type::of(23), Type::of(20));
    let given = |numbers: Result<Vec<String>, String>| numbers.unwrap().join(" ");
    // The three highest bits, when they are no more than 5; each row draws its own.
    let bits = |n: u64| n << 61;
    let dice = [(Int(1), Int(6)); 6];
    let all = [0, 1, 6, 2, 3, 7, 7, 4, 5, 0].map(bits);
    assert_eq!(given(drawn(int, &dice, &all)), "1 2 3 4 5 6");
    // One value, and all of them; what is NULL draws nothing.
    let ends = [
        (Int(i32::MIN), Int(i32::MAX)),
        (Int(7), Int(7)),
        (Null, Int(1)),
        (Int(i32::MIN), Int(i32::MAX)),
        (Int(-1), Int(0)),
    ];
    let numbers = [u64::MAX, 5, 0, u64::MAX, 0];
    assert_eq!(
        given(drawn(int, &ends, &numbers)),
        "2147483647 7 NULL -2147483648 0"
    );
    let ends = [(Int8(i64::MIN), Int8(i64::MAX)); 3];
    assert_eq!(
        given(drawn(bigint, &ends, &[u64::MAX, 0, 1 << 63, 0])),
        "9223372036854775807 -9223372036854775808 0"
    );
    assert_eq!(
        drawn(
            bigint,
            &[(Int8(1), Int8(2)), (Int8(2), Int8(1))],
            &[0, 0, 0]
        ),
        Err("1 22023 lower bound must be less than or equal to upper bound".to_owned())
    );
    // A host that never gives a number that fits: the statement can be stopped.
    let never = drawn(int, &[(Int(1), Int(6))], &[u64::MAX]);
    assert!(never.unwrap_err().contains("Request"));
}

/// An account that stops the statement at the first charge after it is armed.
#[derive(Debug)]
struct Stops {
    armed: AtomicBool,
    interrupt: Arc<Interrupt>,
}

impl Account for Stops {
    fn charge(&self, _: usize) -> Result<(), ExecError> {
        if self.armed.load(Ordering::Relaxed) {
            self.interrupt.set(Cause::Request);
        }
        Ok(())
    }

    fn credit(&self, _: usize) {}
}

/// F5: a cancel that comes once the call has begun is seen within one long text: among the
/// spaces before it, those behind it, and its digits; and within many short ones, which add up. The call is charged for its NULLs after its
/// own look and before the kernel's.
#[test]
fn a_cancel_is_seen_within_a_long_text() {
    let long = |piece: &str, n: usize| piece.repeat(n);
    let (spaces, zeros) = (long(" ", 5000), long("0", 5000));
    for (ty, text, count, seen) in [
        (21, zeros.clone(), 1, true),
        (23, zeros.clone(), 1, true),
        (20, zeros, 1, true),
        (20, format!("{spaces}1"), 1, true),
        (23, format!("1{spaces}"), 1, true),
        (16, format!("{spaces}t"), 1, true),
        (16, format!("t{spaces}"), 1, true),
        (16, format!(" t{}", long(" ", 100)), 1, false),
        (21, long("0", 100), 1, false),
        (23, long("0", 300), 10, true),
        (16, format!("{}t", long(" ", 300)), 10, true),
        (20, long("0", 300), 3, false),
    ] {
        let interrupt = Arc::new(Interrupt::default());
        let account = Arc::new(Stops {
            armed: AtomicBool::new(false),
            interrupt: Arc::clone(&interrupt),
        });
        let mut cx = Context::new(Arc::<Stops>::clone(&account));
        cx.interrupt = interrupt;
        let ty = Type::of(ty);
        let words = [vec![Null], vec![Value::Text(String::leak(text)); count]].concat();
        let args = [Arc::new(vector(Kind::Bytes, &words, &cx.account).unwrap())];
        let mut out = Vector::new(ty.form().unwrap(), words.len(), &cx.account).unwrap();
        account.armed.store(true, Ordering::Relaxed);
        let rows: Vec<u16> = (0..=u16::try_from(count).unwrap()).collect();
        let rows = Rows::new(&rows).unwrap();
        let input = ty.input().unwrap();
        let done = input.call(&args, &[TEXT], rows, &mut out, ty, &cx);
        assert!(cx.interrupted().is_err(), "the cancel did not come");
        let stopped = cx.interrupted().map_err(Stopped::from);
        assert_eq!(done, if seen { stopped } else { Ok(()) }, "{ty:?}");
    }
}
