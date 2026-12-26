//! float4, float8 and the hash functions against 17.11 (`support/pg17_float.sql`), F1 for each of their
//! kernels, `random()`, and the cancel of a long text (F5).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use nucleus_exec::batch::Rows;
use nucleus_exec::context::{Cause, Host, Interrupt};
use nucleus_exec::functions::{Stop, Stopped, Volatility, float, function, hash};
use nucleus_exec::memory::Account;
use nucleus_exec::{Context, ExecError, Kind, Type, Vector};
use nucleus_exec_testkit::kernels::every_selection;
use nucleus_exec_testkit::values::{Value, context, vector};

#[path = "support/words.rs"]
mod words;

use words::{TEXT, told, type_of, typed};

const RECORDED: &str = include_str!("support/pg17_float.txt");

fn rows_of(kind: &str) -> impl Iterator<Item = Vec<&'static str>> {
    let lines = RECORDED.lines().map(|line| line.split('|').collect());
    lines.filter(move |row: &Vec<&str>| row[0] == kind)
}

fn types_of(oids: &str) -> Vec<Type> {
    oids.split_whitespace().map(type_of).collect()
}

/// Those whose last digit IEEE 754 leaves open, and `random_normal`, which is made of them: card
/// C-4b-F1c.
const LATER: &[&str] = &[
    "acos",
    "acosd",
    "acosh",
    "asin",
    "asind",
    "asinh",
    "atan",
    "atan2",
    "atan2d",
    "atand",
    "atanh",
    "cbrt",
    "cos",
    "cosd",
    "cosh",
    "cot",
    "cotd",
    "dcbrt",
    "dexp",
    "dlog1",
    "dlog10",
    "dpow",
    "erf",
    "erfc",
    "exp",
    "ln",
    "log",
    "log10",
    "pow",
    "power",
    "random_normal",
    "sin",
    "sind",
    "sinh",
    "tan",
    "tand",
    "tanh",
];

/// What only aggregates, indexes and range types call: their cards bring what they need of it.
fn is_support(name: &str) -> bool {
    let ends = ["cmp", "larger", "smaller", "_subdiff"];
    ends.iter().any(|end| name.ends_with(end))
        || ["in_range", "int8inc_float8_float8"].contains(&name)
}

/// Every function of 17.11 over the floats, the integers and bool that has a float, and those that
/// hash one of these: its row in the table, and its answer for each combination of the values.
#[test]
fn every_function_answers_as_postgres_does() {
    let values: HashMap<(&str, &str), Vec<&str>> = rows_of("V")
        .map(|row| ((row[1], row[2]), row[3].split(' ').collect()))
        .collect();
    let (mut seen, mut answers, mut errors) = (BTreeSet::new(), 0, 0);
    let mut later = BTreeSet::new();
    for row in rows_of("F") {
        let (oid, name): (u32, &str) = (row[1].parse().unwrap(), row[2]);
        let Some(function) = function(oid) else {
            if LATER.contains(&name) {
                later.insert(name);
            } else {
                assert!(is_support(name), "{name} has no kernel");
            }
            continue;
        };
        seen.insert(oid);
        let is_volatile = row[6] == "v";
        assert_eq!(
            (function.name, function.args, function.strict),
            (name, row[5].parse().unwrap(), row[7] == "t")
        );
        assert_eq!(function.volatility == Volatility::Volatile, is_volatile);
        if is_volatile || row[5] == "4" {
            continue;
        }
        let types = types_of(row[3]);
        let mut wanted = row[8].split(';');
        let oids: Vec<&str> = row[3].split_whitespace().collect();
        let none = vec!["-"];
        let (first, second) = match oids[..] {
            [] => (&none, &none),
            [one] => (&values[&("one", one)], &none),
            [a, b] => (&values[&("of", a)], &values[&("of", b)]),
            _ => panic!("{name}"),
        };
        for a in first {
            for b in second {
                let words = &[*a, *b][..types.len()];
                let got = told(function, (&types, type_of(row[4])), words);
                assert_eq!(got, wanted.next().unwrap(), "{name} {words:?}");
                answers += 1;
                errors += usize::from(got.contains(' '));
            }
        }
        assert_eq!(wanted.next(), None);
    }
    assert_eq!(later, LATER.iter().copied().collect());
    let tables = float::FUNCTIONS.iter().chain(hash::FUNCTIONS);
    let left = tables.filter(|f| !seen.contains(&f.oid)).map(|f| f.name);
    let left: Vec<&str> = left.collect();
    // What hashes a numeric is asked in `numerics.rs`.
    let of_numeric = ["hash_numeric", "hash_numeric_extended"];
    assert_eq!(
        left[..4],
        ["float4in", "float4out", "float8in", "float8out"]
    );
    assert_eq!(left[4..], of_numeric);
    assert_eq!((answers, errors), (10163, 392));
}

#[test]
fn width_bucket_answers_as_postgres_does() {
    let function = function(320).unwrap();
    let mut count = 0;
    for row in rows_of("W") {
        let words: Vec<&str> = row[1].split(' ').collect();
        let types = types_of("701 701 701 23");
        assert_eq!(
            told(function, (&types, Type::of(23)), &words),
            row[2],
            "{words:?}"
        );
        count += 1;
    }
    assert_eq!(count, 144);
}

/// 198 words read as each of the two.
#[test]
fn texts_are_read_as_postgres_does() {
    let mut count: BTreeMap<&str, usize> = BTreeMap::new();
    let plain = |text: &str| {
        let text = text.replace("\\t", "\t").replace("\\n", "\n");
        let text = text.replace("\\r", "\r").replace("\\v", "\u{b}");
        text.replace("\\f", "\u{c}")
    };
    for row in rows_of("I") {
        let ty = type_of(row[1]);
        let word: &'static str = String::leak(plain(row[2]));
        let got = told(ty.input().unwrap(), (&[TEXT], ty), &[word]);
        assert_eq!(got, plain(row[3]), "{word:?}");
        *count.entry(row[1]).or_default() += 1;
    }
    assert_eq!(count.into_values().collect::<Vec<_>>(), [198; 2]);
}

/// A cell of a number.
fn value(of: &Vector, row: usize) -> Value {
    let (float4, float8) = (of.cells::<f32>(), of.cells::<f64>());
    let (int2, int4) = (of.cells::<i16>(), of.cells::<i32>());
    match (float4, float8, int2, int4) {
        (Ok(cells), ..) => Value::Float4(cells[row]),
        (_, Ok(cells), ..) => Value::Float8(cells[row]),
        (_, _, Ok(cells), _) => Value::Int2(cells[row]),
        (.., Ok(cells)) => Value::Int(cells[row]),
        _ => Value::Int8(of.cells::<i64>().unwrap()[row]),
    }
}

/// A value's text with this `extra_float_digits`.
fn written(ty: Type, value: Value, digits: i32) -> String {
    let (mut cx, _) = context(1 << 20, 1);
    cx.settings.extra_float_digits = digits;
    let arg = vector(ty.form().unwrap(), &[value], &cx.account).unwrap();
    let mut out = Vector::new(Kind::Bytes, 1, &cx.account).unwrap();
    let rows = Rows::new(&[0]).unwrap();
    let output = ty.output().unwrap();
    let done = output.call(&[Arc::new(arg)], &[ty], rows, &mut out, TEXT, &cx);
    done.unwrap();
    out.get_text(0).unwrap().to_owned()
}

/// Why the kernel keeps 768 digits of a long text: so many has the longest number halfway between
/// two float8, and one between two float4 has 113.
#[test]
fn no_number_halfway_has_more_than_768_digits() {
    let digits_of = |bits: u32, twos: usize| {
        // 2^bits - 1, the greatest odd one, times 5 for each division by 2, in digits.
        let mut digits: Vec<u32> = (2_u64.pow(bits) - 1)
            .to_string()
            .bytes()
            .rev()
            .map(|digit| u32::from(digit - b'0'))
            .collect();
        for _ in 0..twos {
            let mut carry = 0;
            for digit in &mut digits {
                let five = *digit * 5 + carry;
                (*digit, carry) = (five % 10, five / 10);
            }
            digits.extend((carry > 0).then_some(carry));
        }
        digits.len()
    };
    assert_eq!((digits_of(54, 1075), digits_of(25, 150)), (768, 113));
}

/// Every NaN has the hash of the others, whatever its sign.
#[test]
fn a_negative_nan_hashes_as_nan() {
    let hash = |function: u32, value: Value| {
        let (cx, _) = context(1 << 20, 1);
        let ty = Type::of(if matches!(value, Value::Float4(_)) {
            700
        } else {
            701
        });
        let arg = vector(ty.form().unwrap(), &[value], &cx.account).unwrap();
        let types = (&[ty][..], Type::of(23));
        words::call(
            nucleus_exec::functions::function(function).unwrap(),
            types,
            vec![arg],
            1,
        )
    };
    assert_eq!(
        hash(451, Value::Float4(-f32::NAN)),
        hash(451, Value::Float4(f32::NAN))
    );
    assert_eq!(
        hash(452, Value::Float8(-f64::NAN)),
        hash(452, Value::Float8(f64::NAN))
    );
    assert_ne!(
        hash(452, Value::Float8(f64::NAN)),
        hash(452, Value::Float8(1.0))
    );
}

/// `extra_float_digits` from -15 to 3, and the shortest text of values whose neighbours are near it.
#[test]
fn values_are_written_as_postgres_does() {
    let read = |ty: Type, word: &'static str| value(&typed(word, ty), 0);
    let mut count = 0;
    for row in rows_of("O") {
        let ty = type_of(row[1]);
        let value = read(ty, row[2]);
        let all: Vec<String> = (-15..=3).map(|digits| written(ty, value, digits)).collect();
        assert_eq!(all.join(";"), row[3], "{}", row[2]);
        count += 1;
    }
    assert_eq!(count, 80);
    for row in rows_of("S") {
        let ty = type_of(row[1]);
        let value = read(ty, row[2]);
        assert_eq!(written(ty, value, 1), row[3], "{}", row[2]);
        // It is that value's.
        assert_eq!(format!("{:?}", read(ty, row[3])), format!("{value:?}"));
        count += 1;
    }
    assert_eq!(count, 80 + 704);
}

/// Eight values of a type, with its edges and a NULL, for the left and the right of an operator.
fn eight(ty: Type, right: bool) -> [Value; 8] {
    let words = match (ty.oid, right) {
        (700 | 701, false) => ["1", "3e38", "0", "-0", "NaN", "1e-30", "-Infinity", "NULL"],
        (700 | 701, true) => ["0", "3e38", "-1", "1", "1", "1e-30", "NaN", "2"],
        _ => ["1", "-7", "0", "100", "NULL", "3", "-32768", "32767"],
    };
    words.map(|word| {
        if word == "NULL" {
            Value::Null
        } else {
            value(&typed(word, ty), 0)
        }
    })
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
        let types = types_of(row[3]);
        // Which argument is one value for all rows, and which of the eight.
        let shapes = match types.len() {
            0 => vec![None],
            1 => vec![None, Some((0, 1))],
            _ => vec![None, Some((0, 1)), Some((1, 1)), Some((1, 2))],
        };
        for shape in shapes {
            let args = || {
                let of = types.iter().enumerate().map(|(place, ty)| {
                    let mut values = eight(*ty, place > 0);
                    if types.len() == 4 && place == 2 {
                        values.reverse();
                    }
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
    for ty in [700, 701].map(Type::of) {
        let args = || vec![column(ty, &eight(ty, false))];
        every_selection(ty.output().unwrap(), (&[ty], TEXT), args);
        let words = ["1", " 0", "x", "1e-5", "0x1p3", "1e999", "", "nan"].map(Value::Text);
        let args = || vec![column(TEXT, &words)];
        faults += every_selection(ty.input().unwrap(), (&[TEXT], ty), args);
    }
    assert!(faults > 5_000, "{faults}");
}

/// A host whose random bytes are foretold.
#[derive(Debug)]
struct Foretold(Mutex<Vec<u64>>);

impl Host for Foretold {
    fn now(&self) -> Result<i64, ExecError> {
        Err(ExecError::Internal("no clock"))
    }

    fn random(&self, bytes: &mut [u8]) -> Result<(), ExecError> {
        bytes.copy_from_slice(&self.0.lock().unwrap().remove(0).to_le_bytes());
        Ok(())
    }
}

/// F3: one number for each row given, in their order, a multiple of 2^-53 below 1.
#[test]
fn a_random_number_is_from_0_to_below_1() {
    let (mut cx, _) = context(1 << 20, 1);
    let ty = Type::of(701);
    let mut out = Vector::new(ty.form().unwrap(), 6, &cx.account).unwrap();
    let rows = Rows::new(&[0, 1, 2, 4, 5]).unwrap();
    let random = function(1598).unwrap();
    // Without a host it is no number.
    assert!(random.call(&[], &[], rows, &mut out, ty, &cx).is_err());
    let host = Arc::new(Foretold(Mutex::new(vec![
        0,
        u64::MAX,
        1 << 63,
        1 << 11,
        2047,
    ])));
    cx.host = Arc::<Foretold>::clone(&host);
    random.call(&[], &[], rows, &mut out, ty, &cx).unwrap();
    let got = [0, 1, 2, 4, 5].map(|row| written(ty, value(&out, row), 1));
    let least = "1.1102230246251565e-16";
    assert_eq!(got, ["0", "0.9999999999999999", "0.5", least, "0"]);
    assert!(host.0.lock().unwrap().is_empty());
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

/// F5: a cancel that comes once the call has begun is seen within one long text, whatever it is made
/// of. The call is charged for its NULLs after its own look and before the kernel's.
#[test]
fn a_cancel_is_seen_within_a_long_text() {
    let long = |piece: &str| piece.repeat(5000);
    for (text, seen) in [
        (long("1"), true),
        (format!("0.{}1", long("0")), true),
        (format!("0x{}p-19999", long("f")), true),
        (format!("1e{}1", long("0")), true),
        (format!("nan({})", long("a")), true),
        (format!("{}1", long(" ")), true),
        ("1.5".to_owned(), false),
    ] {
        for ty in [700, 701].map(Type::of) {
            let interrupt = Arc::new(Interrupt::default());
            let account = Arc::new(Stops {
                armed: AtomicBool::new(false),
                interrupt: Arc::clone(&interrupt),
            });
            let mut cx = Context::new(Arc::<Stops>::clone(&account));
            cx.interrupt = interrupt;
            let words = [Value::Null, Value::Text(String::leak(text.clone()))];
            let args = [Arc::new(vector(Kind::Bytes, &words, &cx.account).unwrap())];
            let mut out = Vector::new(ty.form().unwrap(), 2, &cx.account).unwrap();
            account.armed.store(true, Ordering::Relaxed);
            let rows = Rows::new(&[0, 1]).unwrap();
            let input = ty.input().unwrap();
            let done = input.call(&args, &[TEXT], rows, &mut out, ty, &cx);
            assert!(cx.interrupted().is_err(), "the cancel did not come");
            let done = done.map_err(Stopped::of_same_rows);
            assert_eq!(
                matches!(done, Err(Stop::Whole(ExecError::Canceled(_)))),
                seen
            );
        }
    }
}
