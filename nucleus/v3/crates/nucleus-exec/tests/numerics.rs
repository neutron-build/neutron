//! numeric against 17.11 (`support/pg17_numeric.sql`, and `support/pg17_powers.sql` for the roots, the
//! powers, the logarithms and the rest of card C-4b-F2b): its functions, its input, long numbers and the
//! aggregates; F1 for each of its kernels, the cancel in a long number (F5), and that each value has
//! the one form that it may have (V5).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeSet, HashMap};
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use nucleus_exec::aggregates::{Input, States, aggregate};
use nucleus_exec::batch::Rows;
use nucleus_exec::context::{Cause, Interrupt};
use nucleus_exec::functions::{Function, Stop, Stopped, Volatility, function, numeric, powers};
use nucleus_exec::memory::{Account, Capped};
use nucleus_exec::vector::Num;
use nucleus_exec::{Context, ExecError, Type, Vector};
use nucleus_exec_testkit::kernels::every_selection;
use nucleus_exec_testkit::values::{Value, context, vector};

const RECORDED: &str = include_str!("support/pg17_numeric.txt");
const POWERS: &str = include_str!("support/pg17_powers.txt");
const TEXT: Type = Type::of(25);
const NUMERIC: Type = Type::of(1700);

fn rows_of(kind: &str) -> impl Iterator<Item = Vec<&'static str>> {
    let lines = RECORDED.lines().chain(POWERS.lines());
    let lines = lines.map(|line| line.split('|').collect());
    lines.filter(move |row: &Vec<&str>| row[0] == kind)
}

fn type_of(oid: &str) -> Type {
    Type::of(oid.parse().unwrap())
}

/// The recording's `runs`: 20 zeros or nines and more in a row are told by their number.
fn runs(text: &str) -> String {
    let mut told = String::new();
    for run in text.as_bytes().chunk_by(|a, b| a == b) {
        if run.len() >= 20 && matches!(run[0], b'0' | b'9') {
            write!(told, "{{{}*{}}}", char::from(run[0]), run.len()).unwrap();
        } else {
            // Letters of other alphabets come through whole, byte by byte.
            told.extend(run.iter().map(|byte| char::from(*byte)));
        }
    }
    // Each byte was made a letter: back to what they are together.
    let bytes = told.chars().map(|letter| letter as u8).collect();
    String::from_utf8(bytes).unwrap()
}

/// What [`runs`] was given.
fn whole(text: &str) -> String {
    let mut parts = text.split('{');
    let mut whole = parts.next().unwrap().to_owned();
    for part in parts {
        let (run, rest) = part.split_once('}').unwrap();
        let (digit, count) = run.split_once('*').unwrap();
        whole.push_str(&digit.repeat(count.parse().unwrap()));
        whole.push_str(rest);
    }
    whole
}

/// The recording's `short`.
fn short(text: &str) -> String {
    let told = runs(text);
    if told.chars().count() <= 600 {
        return told;
    }
    let count = |digit: char| text.matches(digit).count().to_string();
    let counts: Vec<String> = ('0'..='9').map(count).collect();
    let (first, last) = (&text[..100], &text[text.len() - 100..]);
    format!("{first}~{last}~{}", counts.join(","))
}

/// The memory of one call.
fn cx() -> Context {
    context(1 << 26, 1).0
}

/// V5, and that a long one's bytes are digits from the first that counts on.
fn proved(of: &Vector, row: usize) {
    let Ok(cells) = of.cells::<Num>() else { return };
    let Num::Big(span) = cells[row * of.stride()] else {
        return;
    };
    let bytes = of.bytes(span).unwrap();
    let scale = i32::from_be_bytes(bytes[1..5].try_into().unwrap());
    let digits = &bytes[9..];
    assert_eq!(
        u32::from_be_bytes(bytes[5..9].try_into().unwrap()) as usize,
        digits.len()
    );
    assert!((0..=16_383).contains(&scale) && bytes[0] < 2);
    assert!(digits[0] > 0 && digits.iter().all(|digit| *digit < 10));
    let text: String = digits
        .iter()
        .map(|digit| char::from(b'0' + digit))
        .collect();
    let sign = if bytes[0] == 1 { "-" } else { "" };
    assert!(
        format!("{sign}{text}").parse::<i64>().is_err(),
        "{text} is a short one"
    );
}

/// What the function gives for these arguments of one row, or the error with its DETAIL.
fn ask(
    function: &Function,
    (types, result): (&[Type], Type),
    args: &[Arc<Vector>],
) -> Result<Arc<Vector>, String> {
    let cx = cx();
    let mut out = Vector::new(result.form().unwrap(), 1, &cx.account).unwrap();
    let rows = Rows::new(&[0]).unwrap();
    let done = function.call(args, types, rows, &mut out, result, &cx);
    match done.map_err(Stopped::of_same_rows) {
        Ok(()) => {
            proved(&out, 0);
            Ok(Arc::new(out))
        }
        Err(Stop::Fault(fault)) => Err(refused(&fault.error)),
        Err(Stop::Whole(error)) => panic!("{error:?}"),
    }
}

fn refused(error: &ExecError) -> String {
    let parts = error.parts();
    let detail = parts.detail.map(|detail| format!(" / {detail}"));
    let detail = detail.unwrap_or_default();
    format!("{} {}{detail}", parts.sqlstate, parts.message)
}

fn text_of(value: &Arc<Vector>, ty: Type) -> String {
    if value.is_null(0) {
        return "NULL".to_owned();
    }
    let text = ask(ty.output().unwrap(), (&[ty], TEXT), &[Arc::clone(value)]).unwrap();
    text.get_text(0).unwrap().to_owned()
}

/// An answer as the recording has it.
fn told(function: &Function, (types, result): (&[Type], Type), args: &[Arc<Vector>]) -> String {
    match ask(function, (types, result), args) {
        Ok(value) => short(&text_of(&value, result)),
        Err(error) => short(&error),
    }
}

fn column(ty: Type, values: &[Value]) -> Arc<Vector> {
    Arc::new(vector(ty.form().unwrap(), values, &cx().account).unwrap())
}

fn word(text: &str) -> Arc<Vector> {
    column(TEXT, &[Value::Text(String::leak(text.to_owned()))])
}

fn typed(text: &str, ty: Type) -> Arc<Vector> {
    let value = ask(ty.input().unwrap(), (&[TEXT], ty), &[word(&whole(text))]);
    value.unwrap_or_else(|error| panic!("{text}: {error}"))
}

/// A cell of a number, whose bytes are kept for good.
fn value(of: &Vector, row: usize) -> Value {
    if of.is_null(row) {
        return Value::Null;
    }
    let (int2, int4, int8) = (of.cells::<i16>(), of.cells::<i32>(), of.cells::<i64>());
    let (float4, float8) = (of.cells::<f32>(), of.cells::<f64>());
    match (int2, int4, int8, float4, float8) {
        (Ok(cells), ..) => Value::Int2(cells[row]),
        (_, Ok(cells), ..) => Value::Int(cells[row]),
        (_, _, Ok(cells), ..) => Value::Int8(cells[row]),
        (.., Ok(cells), _) => Value::Float4(cells[row]),
        (.., Ok(cells)) => Value::Float8(cells[row]),
        _ => match of.cells::<Num>().unwrap()[row] {
            Num::Big(span) => Value::Big(of.bytes(span).unwrap().to_vec().leak()),
            num => Value::Num(num),
        },
    }
}

/// That needs a host's random bytes, which no session gives yet (C-4b-F1-F2).
const LATER: &[&str] = &["random"];

/// What only aggregates, windows and range types call.
const SUPPORT: &[&str] = &[
    "in_range",
    "int8_sum",
    "numeric_inc",
    "numeric_larger",
    "numeric_smaller",
    "numrange_subdiff",
];

/// A value as it is written, and as it is read.
type Word = (&'static str, Arc<Vector>);

/// Every function of 17.11 over numeric, bool, the integers and the floats that has a numeric: its
/// row in the table, and its answer for each combination of the values.
#[test]
fn every_function_answers_as_postgres_does() {
    let mut values: HashMap<(&str, &str), Vec<Word>> = HashMap::new();
    for row in rows_of("V") {
        let of = row[3]
            .split(' ')
            .map(|text| (text, typed(text, type_of(row[2]))));
        values.insert((row[1], row[2]), of.collect());
    }
    let none = vec![("-", word("-"))];
    let others: BTreeSet<&str> = rows_of("G").map(|row| row[1]).collect();
    let (mut later, mut support) = (BTreeSet::new(), BTreeSet::new());
    let (mut seen, mut answers, mut errors) = (BTreeSet::new(), 0, 0);
    for row in rows_of("F") {
        let (oid, name): (u32, &str) = (row[1].parse().unwrap(), row[2]);
        if others.contains(row[1]) {
            assert_eq!(row[8], "-");
            continue;
        }
        let Some(function) = function(oid) else {
            if LATER.contains(&name) {
                later.insert(name);
            } else {
                support.insert(name);
            }
            continue;
        };
        seen.insert(oid);
        assert_eq!(
            (function.name, function.args, function.strict),
            (name, row[5].parse().unwrap(), row[7] == "t")
        );
        assert!(function.volatility == Volatility::Immutable && row[6] == "i");
        let oids: Vec<&str> = row[3].split_whitespace().collect();
        let types: Vec<Type> = oids.iter().copied().map(type_of).collect();
        let (first, second) = match oids[..] {
            [one] => (&values[&("one", one)], &none),
            [_, "1700"] => (&values[&("of", "1700")], &values[&("of", "1700")]),
            [a, b] => {
                let by = if name == "numeric" { "mod" } else { "by" };
                (&values[&("one", a)], &values[&(by, b)])
            }
            _ => panic!("{name}"),
        };
        let mut wanted = row[8].split(';');
        for (a, left) in first {
            for (b, right) in second {
                let args = [Arc::clone(left), Arc::clone(right)];
                let got = told(function, (&types, type_of(row[4])), &args[..types.len()]);
                assert_eq!(got, wanted.next().unwrap(), "{name} {a} {b}");
                answers += 1;
                errors += usize::from(got.contains(' '));
            }
        }
        assert_eq!(wanted.next(), None);
    }
    assert_eq!(later, LATER.iter().copied().collect());
    assert_eq!(support, SUPPORT.iter().copied().collect());
    let left = numeric::FUNCTIONS.iter().chain(powers::FUNCTIONS);
    let left = left.filter(|f| !seen.contains(&f.oid) && !others.contains(&f.oid.to_string()[..]));
    let left: Vec<&str> = left.map(|f| f.name).collect();
    assert_eq!(left, ["numeric_in", "numeric_out"]);
    assert_eq!((answers, errors), (16_419, 988));
}

/// The functions of card C-4b-F2b: their rows in the table, and their answers for each combination of
/// the values.
#[test]
fn powers_and_roots_answer_as_postgres_does() {
    let mut counts = Vec::new();
    for row in rows_of("G") {
        let function = function(row[1].parse().unwrap()).unwrap();
        let of = (function.name, function.args.to_string());
        assert_eq!(of, (row[2], row[5].to_owned()));
        assert!(function.strict && row[7] == "t");
        assert!(function.volatility == Volatility::Immutable && row[6] == "i");
        let types: Vec<Type> = row[3].split_whitespace().map(type_of).collect();
        let lists = row[8].split('~').zip(&types);
        let lists = lists.map(|(list, ty)| list.split(' ').map(|text| (text, typed(text, *ty))));
        let lists: Vec<Vec<Word>> = lists.map(Iterator::collect).collect();
        let mut wanted = row[9].split(';');
        let (mut at, mut answers, mut errors) = (vec![0; lists.len()], 0, 0);
        'all: loop {
            let words: Vec<&Word> = lists.iter().zip(&at).map(|(list, at)| &list[*at]).collect();
            let args: Vec<Arc<Vector>> = words.iter().map(|word| Arc::clone(&word.1)).collect();
            let got = told(function, (&types, type_of(row[4])), &args);
            let texts: Vec<&str> = words.iter().map(|word| word.0).collect();
            assert_eq!(got, wanted.next().unwrap(), "{} {texts:?}", row[2]);
            answers += 1;
            errors += usize::from(got.contains(' '));
            for (at, list) in at.iter_mut().zip(&lists).rev() {
                *at += 1;
                if *at < list.len() {
                    continue 'all;
                }
                *at = 0;
            }
            break;
        }
        assert_eq!(wanted.next(), None);
        counts.push(format!("{} {answers} {errors}", row[1]));
    }
    assert_eq!(
        counts.join(", "),
        "432 80 0, 780 560 0, 1376 25 5, 1481 80 13, 1730 80 11, 1731 11 2, 1732 80 19, 1733 11 1, 1734 80 13, \
         1735 11 3, 1736 456 152, 1737 121 57, 1738 121 12, 1739 121 12, 1741 80 13, 2169 8 3, 2169 4 0, 2169 25 0, \
         2169 1305 187, 2169 4 0, 2169 4 0, 2169 3 0, 2170 6804 4808, 5048 576 0, 5049 576 6"
    );
}

/// Two numbers, and what each of ten functions makes of them.
#[test]
fn random_powers_and_roots_are_computed_as_postgres_does() {
    // The function, and which of the numbers it is given.
    const ASKED: [(u32, &[usize]); 11] = [
        (1730, &[1]),
        (1732, &[1]),
        (1732, &[2]),
        (1734, &[1]),
        (1741, &[1]),
        (432, &[1]),
        (1736, &[1, 2]),
        (2169, &[1, 2]),
        (5048, &[1, 2]),
        (5049, &[1, 2]),
        (780, &[1]),
    ];
    // A longer recording, to be asked beside the one that is kept.
    let more = std::env::var("NUCLEUS_POWERS").map(|path| std::fs::read_to_string(path).unwrap());
    let more: &str = more.unwrap_or_default().leak();
    let more = more.lines().filter(|line| line.starts_with("P|"));
    let rows = rows_of("P").chain(more.map(|line| line.split('|').collect()));
    let (mut count, mut wrong) = (0, Vec::new());
    for row in rows {
        let numbers = [typed(row[1], NUMERIC), typed(row[2], NUMERIC)];
        for ((oid, places), wanted) in ASKED.iter().zip(&row[3..]) {
            let args = places.iter().map(|place| Arc::clone(&numbers[place - 1]));
            let mut args: Vec<Arc<Vector>> = args.collect();
            let mut types = vec![NUMERIC; args.len()];
            let result = Type::of(match oid {
                432 => 23,
                780 => 20,
                _ => 1700,
            });
            if *oid == 780 {
                args.push(typed(row[14], Type::of(20)));
                types.push(Type::of(20));
            }
            let function = function(*oid).unwrap();
            let got = told(function, (&types, result), &args);
            if got != *wanted {
                wrong.push(format!(
                    "{} {} {}\n {got}\n {wanted}",
                    function.name, row[1], row[2]
                ));
            }
            count += 1;
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {count}:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(20)].join("\n")
    );
    assert!(count >= 300 * 11, "{count}");
}

/// Words read with type modifiers.
#[test]
fn texts_are_read_as_postgres_does() {
    let plain = |text: &str| {
        let text = text.replace("\\t", "\t").replace("\\n", "\n");
        let text = text.replace("\\r", "\r").replace("\\v", "\u{b}");
        text.replace("\\f", "\u{c}")
    };
    let mut count = 0;
    for row in rows_of("I") {
        let mut ty = NUMERIC;
        ty.typmod = row[1].parse().unwrap();
        let args = [word(&whole(&plain(row[2])))];
        let got = told(ty.input().unwrap(), (&[TEXT], ty), &args);
        assert_eq!(got, plain(row[3]), "{} {:?}", row[1], row[2]);
        count += 1;
    }
    assert_eq!(count, 570);
}

/// `+ - * / %` and `div` of two numbers of up to 14 limbs, many at the ends of one.
#[test]
fn long_numbers_are_computed_as_postgres_does() {
    let mut count = 0;
    for row in rows_of("L") {
        let args = [typed(row[1], NUMERIC), typed(row[2], NUMERIC)];
        for (at, oid) in [1724, 1725, 1726, 1727, 1729, 1973].into_iter().enumerate() {
            let function = function(oid).unwrap();
            let got = told(function, (&[NUMERIC; 2], NUMERIC), &args);
            assert_eq!(got, row[3 + at], "{} {} {}", function.name, row[1], row[2]);
            count += 1;
        }
    }
    assert_eq!(count, 297 * 6);
}

const SUM: u32 = 2114;
const AVERAGE: u32 = 2103;
/// Those of numeric with the places of their answers.
const AGGREGATES: [(u32, usize); 4] = [(SUM, 2), (AVERAGE, 3), (2146, 4), (2130, 5)];

fn states(oid: u32, account: &Arc<dyn Account>) -> Box<dyn States> {
    aggregate(oid)
        .unwrap()
        .states(Some(NUMERIC), account)
        .unwrap()
}

/// Each statement's values are a group; they come one after another and mixed, in small batches and
/// in large ones, some of which are prepared twice, as when another aggregate was refused.
#[test]
fn the_aggregates_answer_as_postgres_does() {
    let asked: Vec<Vec<&str>> = rows_of("A").collect();
    let mut rows: Vec<(usize, u32, Value)> = Vec::new();
    for (group, row) in asked.iter().enumerate() {
        for (nth, text) in row[1].split(' ').enumerate() {
            let value = if text == "NULL" {
                Value::Null
            } else {
                self::value(&typed(text, NUMERIC), 0)
            };
            rows.push((nth, group as u32, value));
        }
    }
    let account: Arc<dyn Account> = Capped::new(1 << 28, None);
    for (mixed, size) in [(false, 7), (true, 1), (true, 1000)] {
        rows.sort_by_key(|(nth, group, _)| {
            let group = *group as usize;
            if mixed { (*nth, group) } else { (group, *nth) }
        });
        for (oid, place) in AGGREGATES {
            let mut states = states(oid, &account);
            let mut known = 0;
            for some in rows.chunks(size) {
                let values: Vec<Value> = some.iter().map(|(_, _, value)| *value).collect();
                let column = column(NUMERIC, &values);
                let given = some.iter().enumerate();
                let given = given.filter(|(_, (_, _, value))| *value != Value::Null);
                let given: Vec<(u16, u32)> = given
                    .map(|(at, (_, group, _))| (at as u16, *group))
                    .collect();
                let input = Input {
                    argument: Some(&column),
                    rows: &given,
                };
                let groups = some
                    .iter()
                    .map(|(_, group, _)| *group as usize + 1)
                    .max()
                    .unwrap()
                    .max(known);
                states.prepare(input, groups).unwrap();
                states.truncate(known);
                states.prepare(input, groups).unwrap();
                assert!(states.apply(input).unwrap().is_none());
                known = groups;
            }
            for (group, row) in asked.iter().enumerate() {
                let got = match states.give(group..group + 1, &account) {
                    Ok(value) => {
                        proved(&value, 0);
                        short(&text_of(&Arc::new(value), NUMERIC))
                    }
                    Err(error) => short(&refused(&error)),
                };
                assert_eq!(got, row[place], "{oid} {}", row[1]);
            }
        }
    }
    assert_eq!(asked.len(), 98);
}

/// The carries of a sum are taken in time: 2,000,000 times the largest limb, up and then down.
#[test]
fn a_sum_of_many_is_exact() {
    let account: Arc<dyn Account> = Capped::new(1 << 24, None);
    let mut states = states(SUM, &account);
    let rows: Vec<(u16, u32)> = (0..1000).map(|row| (row, 0)).collect();
    let mut wanted = Vec::new();
    for (text, times) in [("99999999.99999999", 2000), ("-99999999.99999999", 3000)] {
        let values = [value(&typed(text, NUMERIC), 0)];
        let column = vector(NUMERIC.form().unwrap(), &values, &account).unwrap();
        let column = column.into_constant().unwrap();
        for _ in 0..times {
            let input = Input {
                argument: Some(&column),
                rows: &rows,
            };
            states.prepare(input, 1).unwrap();
            states.apply(input).unwrap();
        }
        let sum = states.give(0..1, &account).unwrap();
        wanted.push(text_of(&Arc::new(sum), NUMERIC));
    }
    assert_eq!(
        wanted,
        ["199999999999999.98000000", "-99999999999999.99000000"]
    );
}

/// What a group had is as it was when more was refused, and a sum that moved leaves no memory behind.
#[test]
fn a_refused_batch_changes_nothing() {
    let account = Capped::new(1 << 16, None);
    let paid: Arc<dyn Account> = Arc::<Capped>::clone(&account);
    let mut states = states(SUM, &paid);
    let mut add = |text: &str, group: u32, groups: usize| {
        let column = typed(text, NUMERIC);
        let input = Input {
            argument: Some(&column),
            rows: &[(0, group)],
        };
        if let Err(error) = states.prepare(input, groups) {
            assert!(matches!(error, ExecError::OutOfMemory { .. }), "{error:?}");
            states.truncate(1);
            return "refused".to_owned();
        }
        states.apply(input).unwrap();
        let sum = states.give(0..1, &paid).unwrap();
        short(&text_of(&Arc::new(sum), NUMERIC))
    };
    assert_eq!(add("1.5", 0, 1), "1.5");
    assert_eq!(add("1e131071", 0, 1), "refused");
    assert_eq!(add("1e131071", 1, 2), "refused");
    assert_eq!(
        add("-3e30", 0, 1),
        format!("-2{}8.5", runs(&"9".repeat(29)))
    );
    // Ever longer, so that the sum moves each time.
    for power in 31..2000 {
        add(&format!("1e{power}"), 0, 1);
        add(&format!("-1e{power}"), 0, 1);
    }
    assert_eq!(add("3e30", 0, 1), "1.5");
    assert!(account.used() < 1 << 15, "{}", account.used());
}

/// Eight values of a type, with its edges and a NULL, for one place and for the next.
fn eight(ty: Type, right: bool, name: &str) -> [Value; 8] {
    let words = match (ty.oid, right) {
        (1700, false) => [
            "1",
            "-7.25",
            "9e300",
            "NULL",
            "NaN",
            "Infinity",
            "0.00",
            "99999999999999999999.5",
        ],
        (1700, true) => ["0", "9e300", "-0.1", "2", "1", "-Infinity", "1e-30", "-3"],
        (700 | 701, _) => ["1", "3e38", "0", "-0", "NaN", "1e-30", "-Infinity", "NULL"],
        (23, true) if name == "numeric" => [
            "65540", "327686", "327686", "5", "65540", "65540", "-1", "4",
        ],
        _ => ["1", "-7", "0", "100", "NULL", "3", "-32768", "32767"],
    };
    words.map(|word| match word {
        "NULL" => Value::Null,
        _ => value(&typed(word, ty), 0),
    })
}

/// F1 and F2 for every kernel, over columns and constants.
#[test]
fn a_kernel_answers_as_its_rows_do_one_by_one() {
    let account = cx().account;
    let column = |ty: Type, values: &[Value]| vector(ty.form().unwrap(), values, &account).unwrap();
    let mut faults = 0;
    for row in rows_of("F") {
        let Some(function) = function(row[1].parse().unwrap()) else {
            continue;
        };
        let types: Vec<Type> = row[3].split_whitespace().map(type_of).collect();
        let values: Vec<[Value; 8]> = types
            .iter()
            .enumerate()
            .map(|(place, ty)| eight(*ty, place % 2 == 1, function.name))
            .collect();
        let shapes = match types.len() {
            1 => vec![None, Some((0, 1))],
            _ => vec![None, Some((0, 1)), Some((0, 3)), Some((1, 0)), Some((1, 3))],
        };
        for shape in shapes {
            let args = || {
                let of = types.iter().zip(&values).enumerate();
                let of = of.map(|(place, (ty, values))| match shape {
                    Some((constant, at)) if constant == place => {
                        column(*ty, &values[at..=at]).into_constant().unwrap()
                    }
                    _ => column(*ty, values),
                });
                of.collect()
            };
            faults += every_selection(function, (&types, type_of(row[4])), args);
        }
    }
    let args = || vec![column(NUMERIC, &eight(NUMERIC, false, ""))];
    every_selection(NUMERIC.output().unwrap(), (&[NUMERIC], TEXT), args);
    let words = ["1", " 0", "x", "1e-5", "0x1f", "1e999999", "", "nan"].map(Value::Text);
    let args = || vec![column(TEXT, &words)];
    faults += every_selection(NUMERIC.input().unwrap(), (&[TEXT], NUMERIC), args);
    assert!(faults > 4_000, "{faults}");
}

/// An account that stops the statement at a charge after it is armed.
#[derive(Debug)]
struct Stops {
    armed: AtomicBool,
    /// How many charges come before that one.
    before: AtomicUsize,
    interrupt: Arc<Interrupt>,
}

impl Account for Stops {
    fn charge(&self, _: usize) -> Result<(), ExecError> {
        let left = || self.before.fetch_sub(1, Ordering::Relaxed) == 0;
        if self.armed.load(Ordering::Relaxed) && left() {
            self.interrupt.set(Cause::Request);
        }
        Ok(())
    }

    fn credit(&self, _: usize) {}
}

/// F5: a cancel that comes once the call has begun is seen within one long number. The call is charged
/// for its NULLs after its own look and before the kernel's.
#[test]
fn a_cancel_is_seen_within_a_long_number() {
    let seen_after = |before: usize, oid: u32, types: &[Type], result: u32, words: &[&str]| {
        let interrupt = Arc::new(Interrupt::default());
        let account = Arc::new(Stops {
            armed: AtomicBool::new(false),
            before: AtomicUsize::new(before),
            interrupt: Arc::clone(&interrupt),
        });
        let mut cx = Context::new(Arc::<Stops>::clone(&account));
        cx.interrupt = interrupt;
        let args = words.iter().zip(types).map(|(text, ty)| {
            let one = if *ty == TEXT {
                word(&whole(text))
            } else {
                typed(text, *ty)
            };
            column(
                *ty,
                &[
                    Value::Null,
                    match *ty {
                        TEXT => Value::Text(String::leak(one.get_text(0).unwrap().to_owned())),
                        _ => value(&one, 0),
                    },
                ],
            )
        });
        let args: Vec<Arc<Vector>> = args.collect();
        let result = Type::of(result);
        let mut out = Vector::new(result.form().unwrap(), 2, &cx.account).unwrap();
        account.armed.store(true, Ordering::Relaxed);
        let rows = Rows::new(&[0, 1]).unwrap();
        let done = function(oid)
            .unwrap()
            .call(&args, types, rows, &mut out, result, &cx);
        assert!(cx.interrupted().is_err(), "the cancel did not come");
        let done = done.map_err(Stopped::of_same_rows);
        matches!(done, Err(Stop::Whole(ExecError::Canceled(_))))
    };
    let seen = |oid: u32, types: &[Type], result: u32, words: &[&str]| {
        seen_after(0, oid, types, result, words)
    };
    let long = "{9*40000}.{9*9000}";
    for text in [
        "{9*40000}",
        "0.{0*9000}1",
        "0x{9*40000}",
        "{0*40000}",
        "1e{0*40000}1",
    ] {
        assert!(seen(1701, &[TEXT], 1700, &[text]), "{text}");
    }
    assert!(!seen(1701, &[TEXT], 1700, &["1.5"]));
    // The digits were counted, and the number grows with each of them.
    assert!(seen_after(6, 1701, &[TEXT], 1700, &["0x{9*40000}"]));
    for row in rows_of("F") {
        let types: Vec<Type> = row[3].split_whitespace().map(type_of).collect();
        let oid: u32 = row[1].parse().unwrap();
        // The sign is read off the first byte.
        if function(oid).is_none() || types[0] != NUMERIC || row[2] == "sign" {
            continue;
        }
        let words: Vec<&str> = types
            .iter()
            .map(|ty| if *ty == NUMERIC { long } else { "5" })
            .collect();
        let result = row[4].parse().unwrap();
        assert!(seen(oid, &types, result, &words), "{}", row[2]);
        // The steps of a power are many for a short one too.
        let long = powers::FUNCTIONS.iter().any(|f| f.oid == oid);
        if !long && types.len() < 3 && types.last() == Some(&NUMERIC) {
            assert!(
                !seen(oid, &types, result, &["1.5", "2.5"][..types.len()]),
                "{}",
                row[2]
            );
        }
    }
    assert!(seen(1702, &[NUMERIC], 25, &[long]));
    // Short numbers with long answers: wherever the cancel comes on the way, there is a look at it
    // behind.
    let two = &[NUMERIC; 2][..];
    let int8 = Type::of(20);
    let asked: [(u32, &[Type], &[&str]); 9] = [
        (1376, &[int8], &["10000"]),
        (1730, &[NUMERIC], &["2.{0*999}1"]),
        (1732, &[NUMERIC], &["5000.{0*900}1"]),
        (1734, &[NUMERIC], &["1.5{0*900}1"]),
        (1736, two, &["1.5{0*300}1", "7"]),
        (2169, two, &["2", "40000"]),
        (2169, two, &["1.5{0*300}1", "0.5"]),
        (2169, two, &["1.5", "-4001"]),
        (
            5048,
            two,
            &[&"1234567".repeat(2000)[..], &"7654321".repeat(1999)[..]],
        ),
    ];
    for (oid, types, words) in asked {
        let words: Vec<String> = words.iter().map(|text| whole(text)).collect();
        let words: Vec<&str> = words.iter().map(|text| &text[..]).collect();
        // The last charges are for the text of the answer.
        let half = charges(oid, types, &words) / 2;
        for steps in (0..half).step_by(half / 8 + 1) {
            assert!(seen_after(steps, oid, types, 1700, &words), "{oid} {steps}");
        }
    }
}

/// How often a call is charged.
fn charges(oid: u32, types: &[Type], words: &[&str]) -> usize {
    let account = Arc::new(Stops {
        armed: AtomicBool::new(false),
        before: AtomicUsize::new(usize::MAX),
        interrupt: Arc::default(),
    });
    let cx = Context::new(Arc::<Stops>::clone(&account));
    let args = words.iter().zip(types).map(|(text, ty)| typed(text, *ty));
    let args: Vec<Arc<Vector>> = args.collect();
    let mut out = Vector::new(NUMERIC.form().unwrap(), 1, &cx.account).unwrap();
    account.armed.store(true, Ordering::Relaxed);
    let rows = Rows::new(&[0]).unwrap();
    let done = function(oid)
        .unwrap()
        .call(&args, types, rows, &mut out, NUMERIC, &cx);
    assert!(done.is_ok());
    usize::MAX - account.before.load(Ordering::Relaxed)
}

/// What a long answer is made in is charged, and given back when there is not enough.
#[test]
fn a_long_answer_is_charged() {
    let two = &[NUMERIC; 2][..];
    let asked: [(u32, &[Type], &[&str], usize); 6] = [
        // The digits of the answer, a byte each, and more than one number of two bytes for four.
        (1376, &[Type::of(20)], &["10000"], 35_660 * 3 / 2),
        (2169, two, &["2", "100000"], 30_103 * 2),
        (1732, &[NUMERIC], &["5000.5"], 2_172 * 2),
        (1734, &[NUMERIC], &["1.5{0*1000}1"], 1_001 * 2),
        (1730, &[NUMERIC], &["{9*20000}"], 10_000 * 2),
        (5049, two, &["{9*20000}", "7"], 20_000 * 2),
    ];
    for (oid, types, words, least) in asked {
        let args: Vec<Arc<Vector>> = words
            .iter()
            .zip(types)
            .map(|(text, ty)| typed(text, *ty))
            .collect();
        let answered = |most: usize| {
            let account = Capped::new(most, None);
            let paid: Arc<dyn Account> = Arc::<Capped>::clone(&account);
            let mut out = Vector::new(NUMERIC.form().unwrap(), 1, &paid).unwrap();
            let rows = Rows::new(&[0]).unwrap();
            let cx = Context::new(paid);
            let done = function(oid)
                .unwrap()
                .call(&args, types, rows, &mut out, NUMERIC, &cx);
            let done = done.map_err(Stopped::of_same_rows);
            drop((out, cx));
            assert_eq!(account.used(), 0);
            match done {
                Ok(()) => true,
                Err(Stop::Whole(ExecError::OutOfMemory { .. })) => false,
                Err(Stop::Fault(fault)) if matches!(fault.error, ExecError::OutOfMemory { .. }) => {
                    false
                }
                Err(other) => panic!("{other:?}"),
            }
        };
        assert!(!answered(least), "{oid}");
        assert!(answered(least * 12 + 20_000), "{oid}");
    }
}

/// `(10^n - 1)² = 10^2n - 2 × 10^n + 1`: of all numbers of this length its limbs' products are the
/// greatest, and more of them fall on one place than a sum of them holds without a carry.
#[test]
fn the_square_of_nines_is_exact() {
    let nines = typed("{9*16000}", NUMERIC);
    let square = typed("{9*15999}8{0*15999}1", NUMERIC);
    let next = typed("{9*15999}8{0*16000}", NUMERIC);
    let two = (&[NUMERIC; 2][..], NUMERIC);
    let ask = |oid: u32, a: &Arc<Vector>, b: &Arc<Vector>| {
        told(function(oid).unwrap(), two, &[Arc::clone(a), Arc::clone(b)])
    };
    assert_eq!(ask(1726, &nines, &nines), "{9*15999}8{0*15999}1");
    assert_eq!(ask(1973, &square, &nines), "{9*16000}");
    assert_eq!(ask(1973, &next, &nines), "{9*15999}8");
    assert_eq!(ask(1729, &next, &nines), "{9*15999}8");
}
