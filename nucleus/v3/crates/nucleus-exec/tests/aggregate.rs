//! GROUP BY and the aggregates: every value against what 17.11 answered
//! (`support/pg17_aggregates.out`), and the operator by the kit's [`Proof`] and by what that does
//! not see. Whole statements are compared in `nucleus-sql`.
#![allow(clippy::unwrap_used, clippy::panic)]

use std::collections::BTreeMap;
use std::sync::Arc;

use nucleus_exec::aggregates::{aggregate, aggregates};
use nucleus_exec::functions::function;
use nucleus_exec::memory::{Account, Capped};
use nucleus_exec::ops::aggregate::{Aggregation, Call};
use nucleus_exec::pipeline::{Operator, Pipeline};
use nucleus_exec::program::{Builder, Keep, Program};
use nucleus_exec::scan::{Source, Storage};
use nucleus_exec::vector::{Interval, Num};
use nucleus_exec::{Batch, Context, ExecError, Form, Kind, Type};
use nucleus_exec_testkit::proof::{Below, Parameters, Proof};
use nucleus_exec_testkit::table::{Checked, Disguised, MemStorage, Run, Table, drain};
use nucleus_exec_testkit::values::Value::{self, Bool, Int, Int8, Null, Text};
use nucleus_exec_testkit::values::{Got, batch, context, read, vector};

const BOOL: Type = Type::of(16);
const INT: Type = Type::of(23);
const TEXT: Type = Type::of(25);

fn account() -> Arc<dyn Account> {
    Capped::new(1 << 26, None)
}

fn program(build: impl FnOnce(&mut Builder)) -> Arc<Program> {
    let mut builder = Builder::new(&account());
    build(&mut builder);
    Arc::new(builder.finish().unwrap())
}

/// The first `count` columns as they are.
fn columns(count: usize) -> Arc<Program> {
    program(|builder| {
        for column in 0..count {
            builder.column(column);
            builder.output();
        }
    })
}

/// A call of the aggregate over the output `at`.
fn call(oid: u32, at: usize, ty: Type) -> Call {
    let aggregate = aggregate(oid).unwrap_or_else(|| panic!("no aggregate {oid}"));
    Call {
        aggregate,
        argument: (aggregate.args == 1).then_some((at, ty)),
        filter: None,
        distinct: false,
    }
}

/// These columns so many times, in batches of the context's size.
#[derive(Debug)]
struct Again {
    batches: Vec<Batch>,
    times: usize,
    /// How often they were given, the batch in hand, and the row in it.
    at: (usize, usize, usize),
}

impl Again {
    fn of(columns: &[(Form, Vec<Value>)], times: usize) -> Box<dyn Source> {
        let account = account();
        let chunk = |from: usize| {
            let column = |(form, values): &(Form, Vec<Value>)| {
                let values = &values[from..values.len().min(from + 1024)];
                Arc::new(vector(*form, values, &account).unwrap())
            };
            batch(columns.iter().map(column).collect(), None).unwrap()
        };
        Box::new(Again {
            batches: (0..columns[0].1.len()).step_by(1024).map(chunk).collect(),
            times,
            at: (0, 0, 0),
        })
    }
}

impl Source for Again {
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        let (time, at, row) = self.at;
        if time == self.times || self.batches.is_empty() {
            return Ok(None);
        }
        let batch = &self.batches[at];
        self.at = match (
            row + cx.batch_rows < batch.len(),
            at + 1 < self.batches.len(),
        ) {
            (true, _) => (time, at, row + cx.batch_rows),
            (false, true) => (time, at + 1, 0),
            (false, false) => (time + 1, 0, 0),
        };
        Ok(Some(batch.part(row, cx.batch_rows)))
    }

    fn reset(&mut self) {
        self.at = (0, 0, 0);
    }
}

type Answer = Result<Vec<Vec<Got>>, ExecError>;

/// The rows of a pipeline, or its error, as values.
fn answer(source: Box<dyn Source>, of: Aggregation, size: usize) -> Answer {
    let (cx, _) = context(1 << 26, size);
    let mut pipeline = Pipeline::new(source, vec![Checked::of(Box::new(of))]);
    let mut rows = Vec::new();
    while let Some(batch) = pipeline.next(&cx)? {
        for row in batch.rows().map(usize::from) {
            rows.push(batch.columns().iter().map(|c| read(c, row)).collect());
        }
    }
    Ok(rows)
}

/// A statement of the recording, and what 17.11 said.
struct Asked {
    aggregate: String,
    distinct: bool,
    ty: Type,
    values: Vec<Option<String>>,
    times: usize,
    said: String,
}

fn type_of(name: &str) -> Type {
    Type::of(match name {
        "\"any\"" | "boolean" => 16,
        "smallint" => 21,
        "integer" => 23,
        "bigint" => 20,
        "real" => 700,
        "double precision" => 701,
        "numeric" => 1700,
        "text" => 25,
        "date" => 1082,
        "time without time zone" => 1083,
        "timestamp without time zone" => 1114,
        "timestamp with time zone" => 1184,
        "interval" => 1186,
        // Whichever array: int4[].
        "anyarray" => 1007,
        other => panic!("the type {other}"),
    })
}

fn type_name(ty: Type) -> &'static str {
    match ty.oid {
        16 => "boolean",
        21 => "smallint",
        23 => "integer",
        20 => "bigint",
        700 => "real",
        701 => "double precision",
        1700 => "numeric",
        1186 => "interval",
        25 => "text",
        other => panic!("the type {other}"),
    }
}

/// The recording: the aggregates of 17.11, and what it answered.
fn recording() -> (Vec<(u32, String, String)>, Vec<Asked>) {
    let text = include_str!("support/pg17_aggregates.out");
    let sql = include_str!("support/pg17_aggregates.sql");
    let echoed = |text: &'static str| text.lines().filter(|line| line.starts_with("SELECT "));
    assert!(
        echoed(text).eq(echoed(sql)),
        "a recording of other statements"
    );
    let lines = text.lines().filter(|line| !line.starts_with("LOCATION:"));
    let (mut rows, mut asked) = (Vec::new(), Vec::<Asked>::new());
    for line in lines.skip(2) {
        let Some(sql) = line.strip_prefix("SELECT ") else {
            if let Some(last) = asked.last_mut() {
                assert!(last.said.is_empty(), "two answers of {:?}", last.values);
                let error = line.split_once("ERROR:  ").map(|(_, error)| error);
                last.said = error.unwrap_or(line).to_owned();
            } else {
                let mut parts = line.split('|').map(str::to_owned);
                let mut part = || parts.next().unwrap();
                rows.push((part().parse().unwrap(), part(), part()));
            }
            continue;
        };
        let (name, rest) = sql.split_once('(').unwrap();
        let (argument, rest) = rest.split_once(") FROM unnest('{").unwrap();
        let (values, rest) = rest.split_once("}'::").unwrap();
        let (ty, rest) = rest.split_once("[]) v").unwrap();
        let times = rest.strip_prefix(", generate_series(1, ");
        let value = |text: &str| (text != "NULL").then(|| text.trim_matches('"').to_owned());
        asked.push(Asked {
            aggregate: name.to_owned(),
            distinct: argument == "DISTINCT v",
            ty: type_of(ty),
            values: values
                .split(',')
                .filter(|text| !text.is_empty())
                .map(value)
                .collect(),
            times: times.map_or(1, |n| n.strip_suffix(");").unwrap().parse().unwrap()),
            said: String::new(),
        });
    }
    (rows, asked)
}

fn leaked<T>(all: Vec<T>) -> &'static [T] {
    Box::leak(all.into_boxed_slice())
}

/// A numeric as it is written, a [`Num::Small`] when it can be one.
fn numeric(text: &str) -> Value {
    let special = match text {
        "NaN" => Some(Num::NaN),
        "Infinity" => Some(Num::Infinity),
        "-Infinity" => Some(Num::NegInfinity),
        _ => None,
    };
    if let Some(special) = special {
        return Value::Num(special);
    }
    let (whole, part) = text.split_once('.').unwrap_or((text, ""));
    let scale = part.len();
    if let Ok(digits) = format!("{whole}{part}").parse() {
        let scale = u16::try_from(scale).unwrap();
        return Value::Num(Num::Small { digits, scale });
    }
    let digits = format!("{}{part}", whole.trim_start_matches('-'));
    let digits = digits.trim_start_matches('0');
    let digits: Vec<u8> = digits.bytes().map(|digit| digit - b'0').collect();
    let mut bytes = vec![u8::from(text.starts_with('-'))];
    bytes.extend(u32::try_from(scale).unwrap().to_be_bytes());
    bytes.extend(u32::try_from(digits.len()).unwrap().to_be_bytes());
    bytes.extend(digits);
    Value::Big(leaked(bytes))
}

/// `1 mon`, `30 days` and `24:00:00`.
fn interval(text: &str) -> Interval {
    let mut of = Interval::default();
    if let Some((number, unit)) = text.split_once(' ') {
        let number = number.parse().unwrap();
        match unit.trim_end_matches('s') {
            "mon" => of.months = number,
            "day" => of.days = number,
            other => panic!("{other}"),
        }
    } else {
        let hours = text.strip_suffix(":00:00").unwrap();
        of.micros = hours.parse::<i64>().unwrap() * 3_600_000_000;
    }
    of
}

/// A value from the text that `psql` shows of it.
fn value(ty: Type, text: Option<&str>) -> Value {
    let Some(text) = text else {
        return Null;
    };
    match ty.oid {
        16 => Bool(text == "t"),
        21 => Value::Int2(text.parse().unwrap()),
        23 => Int(text.parse().unwrap()),
        20 => Int8(text.parse().unwrap()),
        700 => Value::Float4(text.parse().unwrap()),
        701 => Value::Float8(text.parse().unwrap()),
        1700 => numeric(text),
        1186 => Value::Interval(interval(text)),
        25 => Text(Box::leak(text.to_owned().into_boxed_str())),
        other => panic!("a value of the type {other}"),
    }
}

impl Asked {
    fn oid(&self, rows: &[(u32, String, String)]) -> u32 {
        let takes = |name: &str| {
            (self.aggregate == "count" && name == "\"any\"")
                || (self.aggregate != "count" && type_name(self.ty) == name)
        };
        let row = rows
            .iter()
            .find(|row| row.1 == self.aggregate && takes(&row.2));
        row.unwrap().0
    }

    /// The type of the answer.
    fn result(&self) -> Type {
        match (self.aggregate.as_str(), self.ty.oid) {
            ("count", _) | ("sum", 21 | 23) => Type::of(20),
            ("sum", 20) | ("avg", 20 | 21 | 23) => Type::of(1700),
            ("avg", 700) => Type::of(701),
            _ => self.ty,
        }
    }

    fn values(&self) -> Vec<Value> {
        let values = self.values.iter();
        values.map(|text| value(self.ty, text.as_deref())).collect()
    }

    /// The value 17.11 gave, or its error.
    fn wanted(&self) -> Result<Got, ExecError> {
        if self.said.starts_with("22003: ") {
            assert_eq!(self.said, "22003: value out of range: overflow");
            return Err(ExecError::data("22003", "value out of range: overflow"));
        }
        let ty = self.result();
        let said = (self.said != "NULL").then_some(self.said.as_str());
        let one = vector(ty.form().unwrap(), &[value(ty, said)], &account()).unwrap();
        Ok(read(&one, 0))
    }
}

#[test]
fn every_answer_is_postgres_17s() {
    let (rows, asked) = recording();
    assert_eq!(asked.len(), 2552);
    let (mut together, mut differ) = (BTreeMap::<_, Vec<&Asked>>::new(), Vec::new());
    for one in &asked {
        let oid = one.oid(&rows);
        let of = Call {
            distinct: one.distinct,
            ..call(oid, 0, one.ty)
        };
        let wanted = one.wanted();
        let column = (one.ty.form().unwrap(), one.values());
        for size in [1, 3, 1024] {
            if one.times > 1 && size < 1024 {
                continue;
            }
            let of = Aggregation::new(columns(1), &[], &[of], &account()).unwrap();
            let got = answer(
                Again::of(std::slice::from_ref(&column), one.times),
                of,
                size,
            );
            if got != wanted.clone().map(|got| vec![vec![got]]) {
                differ.push(format!(
                    "{}({}) of {:?}: {got:?}, not {}",
                    one.aggregate, one.ty.oid, one.values, one.said
                ));
            }
        }
        if wanted.is_ok() && one.times == 1 && !one.values.is_empty() {
            let of = (oid, one.ty.oid, one.distinct);
            together.entry(of).or_default().push(one);
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));

    // The same as the groups of one input, whose rows come in turns.
    for ((oid, ty, distinct), all) in together {
        let ty = Type::of(ty);
        let (mut keys, mut values) = (Vec::new(), Vec::new());
        let of: Vec<Vec<Value>> = all.iter().map(|one| one.values()).collect();
        for at in 0..of.iter().map(Vec::len).max().unwrap() {
            for (key, value) in (0..).zip(&of).filter_map(|(k, of)| Some((k, of.get(at)?))) {
                keys.push(Int(key));
                values.push(*value);
            }
        }
        let calls = [Call {
            distinct,
            ..call(oid, 1, ty)
        }];
        let input = [(INT.form().unwrap(), keys), (ty.form().unwrap(), values)];
        for size in [1, 7, 1024] {
            let of = Aggregation::new(columns(2), &[INT], &calls, &account()).unwrap();
            let got = answer(Again::of(&input, 1), of, size).unwrap();
            assert_eq!(got.len(), all.len());
            for (key, (got, one)) in got.iter().zip(&all).enumerate() {
                assert_eq!(got[0].to_string(), key.to_string());
                assert_eq!(got[1], one.wanted().unwrap(), "{oid} of {:?}", one.values);
            }
        }
    }
}

/// Every aggregate here is one of 17.11's by its OID, its name and its number of arguments; and
/// every one of 17.11's over a type of ours is here but those that wait for the arithmetic of
/// another card. `min` and `max` give the least and the greatest of each type.
#[test]
fn the_aggregates_are_postgres_17s() {
    let (rows, _) = recording();
    let others = [
        "money",
        "oid",
        "tid",
        "character",
        "anyenum",
        "time with time zone",
        "inet",
        "pg_lsn",
        "xid8",
    ];
    let mut missing = Vec::new();
    for (oid, name, of) in rows.iter().filter(|row| !others.contains(&row.2.as_str())) {
        let Some(found) = aggregate(*oid) else {
            missing.push(*oid);
            continue;
        };
        assert_eq!(
            (found.name, found.args),
            (name.as_str(), usize::from(!of.is_empty()))
        );
        let largest = match name.as_str() {
            "max" => true,
            "min" => false,
            _ => continue,
        };
        let ty = type_of(of);
        let form = ty.form().unwrap();
        let (low, high) = match form {
            Form::Array(_) => (
                Value::Array(&[Int(1), Int(2)]),
                Value::Array(&[Int(1), Null]),
            ),
            Form::Scalar(Kind::Int2) => (Value::Int2(-1), Value::Int2(2)),
            Form::Scalar(Kind::Int4) => (Int(-1), Int(2)),
            Form::Scalar(Kind::Int8) => (Int8(-1), Int8(2)),
            _ => match of.as_str() {
                "interval" => (value(ty, Some("1 day")), value(ty, Some("1 mon"))),
                "text" => (Text("B"), Text("a")),
                _ => (value(ty, Some("1.5")), value(ty, Some("NaN"))),
            },
        };
        let wanted = vector(form, &[if largest { high } else { low }], &account()).unwrap();
        for values in [vec![low, high, Null], vec![Null, high, low, high, low]] {
            let of = Aggregation::new(columns(1), &[], &[call(*oid, 0, ty)], &account()).unwrap();
            let got = answer(Again::of(&[(form, values)], 1), of, 1).unwrap();
            assert_eq!(got, [[read(&wanted, 0)]], "{oid}");
        }
    }
    // avg and sum of numeric (card C-4b-F2) and of interval (card C-4b-F4).
    assert_eq!(missing, [2103, 2106, 2113, 2114]);
    let recorded = |oid| rows.iter().any(|row| row.0 == oid);
    assert!(aggregates().all(|one| recorded(one.oid)));
    assert_eq!(aggregates().count(), 41);
}

const ROWS: &[[Value; 3]] = &[
    [Int(1), Int(5), Text("b")],
    [Int(2), Int(2), Text("a text that is long enough")],
    [Null, Int(5), Null],
    [Int(1), Int(5), Text("a")],
    [Int(2), Null, Text("a text that is longer than that")],
    [Int(1), Int(-1), Text("b")],
    [Null, Int(7), Text("")],
    [Int(3), Int(0), Text("z")],
    [Int(2), Int(2), Text("a")],
    [Int(1), Int(6), Null],
    [Int(3), Int(0), Null],
    [Int(5), Null, Null],
];

/// Rows of int4, int4 and text, among others that are not there.
fn scan(cx: &Context, rows: &[[Value; 3]]) -> Box<dyn Source> {
    let table = Table {
        kinds: vec![Kind::Int4, Kind::Int4, Kind::Bytes],
        rows: rows.iter().map(|row| row.to_vec()).collect(),
        hidden: Some((vec![Int(9), Int(0), Text("hidden")], 1)),
        broken: false,
    };
    let storage = MemStorage {
        tables: [(1, table)].into(),
    };
    Disguised::of(storage.scan(cx, 1, &[1, 2, 3]).unwrap())
}

fn constant(builder: &mut Builder, value: i32) {
    let one = vector(Kind::Int4, &[Int(value)], &account()).unwrap();
    builder.constant(Arc::new(one.into_constant().unwrap()));
}

fn quotient(builder: &mut Builder) {
    constant(builder, 10);
    builder.column(1);
    builder.call(function(154).unwrap(), &[INT, INT], INT);
}

/// The columns, then `b < $1` and `10 / b` for the rows where that is true: a FILTER and the
/// argument that it guards.
fn filtered() -> Arc<Program> {
    program(|builder| {
        for column in 0..3 {
            builder.column(column);
            builder.output();
        }
        let condition = |builder: &mut Builder| {
            builder.column(1);
            builder.parameter(0);
            builder.call(function(66).unwrap(), &[INT, INT], BOOL);
        };
        condition(builder);
        builder.output();
        builder.blank(Kind::Int4, None);
        let result = builder.last();
        condition(builder);
        let when = builder.last();
        builder.open();
        builder.refine(when, Keep::True);
        quotient(builder);
        builder.copy_to(result);
        builder.close();
        builder.forget();
        builder.output();
    })
}

fn run(rows: &[&str], error: Option<ExecError>) -> Run {
    (rows.iter().map(|row| (*row).to_owned()).collect(), error)
}

fn zero() -> ExecError {
    ExecError::data("22012", "division by zero")
}

/// The aggregation of ROWS by these keys, proved for three filters: one that lets a row pass, one
/// that lets none, and one that has an error.
fn proved(keys: &[Type], calls: &[Call], wanted: [&[&str]; 2]) {
    let program = filtered();
    let runs: [Parameters<'_>; 3] = [
        &[(Kind::Int4, Int(0))],
        &[(Kind::Int4, Null)],
        &[(Kind::Int4, Int(6))],
    ];
    let make = |cx: &Context| {
        let own: Arc<dyn Account> = Capped::new(1 << 20, Some(Arc::clone(&cx.account)));
        let of = Aggregation::new(Arc::clone(&program), keys, calls, &own).unwrap();
        Pipeline::new(scan(cx, ROWS), vec![Checked::of(Box::new(of))])
    };
    let answers = Proof::of(&make, &runs).run();
    assert_eq!(answers[0], run(wanted[0], None));
    assert_eq!(answers[1], run(wanted[1], None));
    assert_eq!(answers[2], run(&[], Some(zero())));
}

fn distinct(call: Call) -> Call {
    Call {
        distinct: true,
        ..call
    }
}

/// With `b < $1`, and for a sum of `10 / b`.
fn where_true(call: Call) -> Call {
    Call {
        filter: Some(3),
        ..call
    }
}

#[test]
fn groups_are_proved() {
    let calls = [
        call(2101, 1, INT),
        distinct(call(2108, 1, INT)),
        call(2145, 2, TEXT),
        where_true(call(2108, 4, INT)),
    ];
    let rest = [
        "2|2.0000000000000000|2|a|NULL",
        "NULL|6.0000000000000000|12||NULL",
        "3|0.00000000000000000000|0|z|NULL",
        "5|NULL|NULL|NULL|NULL",
    ];
    let first = [
        "1|3.7500000000000000|10|a|-10",
        "1|3.7500000000000000|10|a|NULL",
    ];
    let [some, none] = first.map(|first| [&[first], &rest[..]].concat());
    proved(&[INT], &calls, [&some, &none]);
}

#[test]
fn groups_by_two_keys_are_proved() {
    let calls = [call(2129, 2, TEXT), where_true(call(2803, 0, INT))];
    let all = |count| {
        [
            "1|5|b|0".to_owned(),
            "2|2|a text that is long enough|0".to_owned(),
            "NULL|5|NULL|0".to_owned(),
            "2|NULL|a text that is longer than that|0".to_owned(),
            format!("1|-1|b|{count}"),
            "NULL|7||0".to_owned(),
            "3|0|z|0".to_owned(),
            "1|6|NULL|0".to_owned(),
            "5|NULL|NULL|0".to_owned(),
        ]
    };
    let (some, none) = (all(1), all(0));
    let lines = [&some, &none].map(|all| all.each_ref().map(String::as_str));
    proved(&[INT, INT], &calls, [&lines[0], &lines[1]]);
}

#[test]
fn one_group_is_proved() {
    let calls = [
        call(2803, 0, INT),
        call(2129, 2, TEXT),
        where_true(distinct(call(2147, 2, TEXT))),
        distinct(call(2101, 1, INT)),
    ];
    let wanted = ["12|z|1|3.1666666666666667", "12|z|0|3.1666666666666667"];
    proved(&[], &calls, [&wanted[..1], &wanted[1..]]);
}

/// What differs with the run is the input's length, down to no row at all: one group without a
/// key, and none with one. An aggregation without a call gives the keys, and one without a key and
/// a call a row without a column, for each of which there is a sum above.
#[test]
fn no_row_is_a_group_without_a_key() {
    let runs: [Parameters<'_>; 3] = [
        &[(Kind::Int4, Int(9))],
        &[(Kind::Int4, Int(2))],
        &[(Kind::Int4, Int(-9))],
    ];
    let of = |keys: &'static [Type], calls: Vec<Call>| {
        let make = move |cx: &Context| {
            let own: Arc<dyn Account> = Capped::new(1 << 20, Some(Arc::clone(&cx.account)));
            let of = Aggregation::new(columns(3), keys, &calls, &own).unwrap();
            let operators = vec![
                Checked::of(Box::new(Below(0))),
                Checked::of(Box::new(of) as Box<dyn Operator>),
            ];
            Pipeline::new(scan(cx, ROWS), operators)
        };
        Proof::of(&make, &runs).run()
    };
    let calls = vec![call(2803, 0, INT), call(2108, 1, INT), call(2129, 2, TEXT)];
    let answers = of(&[], calls);
    assert_eq!(answers[0], run(&["10|19|z"], None));
    assert_eq!(answers[1], run(&["4|15|b"], None));
    assert_eq!(answers[2], run(&["0|NULL|NULL"], None));
    let answers = of(&[INT], vec![call(2108, 1, INT)]);
    assert_eq!(answers[1], run(&["1|15"], None));
    assert_eq!(answers[2], run(&[], None));
    let answers = of(&[INT], Vec::new());
    assert_eq!(answers[0], run(&["1", "2", "3", "5"], None));
    assert_eq!(answers[2], run(&[], None));

    let (cx, _) = context(1 << 20, 4);
    for rows in [ROWS, &[]] {
        let of = Aggregation::new(columns(3), &[], &[], &account()).unwrap();
        let mut pipeline = Pipeline::new(scan(&cx, rows), vec![Checked::of(Box::new(of))]);
        assert_eq!(drain(&mut pipeline, &cx), run(&[""], None));
    }
}

/// G4: of an argument's error and a transition's the first row's is told, whichever call has it,
/// and wherever the batches are cut.
#[test]
fn the_first_rows_error_is_told() {
    let program = program(|builder| {
        for column in [0, 0, 2, 3] {
            builder.column(column);
            builder.output();
        }
        quotient(builder);
        builder.output();
    });
    let overflow = || ExecError::data("22003", "value out of range: overflow");
    let (most, some) = (Value::Float8(1.7e308), Value::Float8(1.0));
    // The rows of two float8 columns that overflow, and of the 0 in the divisor.
    for (first, second, divisor, wanted) in [
        (
            [most, most, some, some],
            [some; 4],
            [1, 1, 0, 1],
            overflow(),
        ),
        (
            [some; 4],
            [most, most, some, some],
            [1, 1, 0, 1],
            overflow(),
        ),
        ([most, some, some, most], [some; 4], [1, 1, 0, 1], zero()),
        ([some; 4], [most, some, some, most], [0, 1, 1, 1], zero()),
        (
            [most, some, some, most],
            [some, some, most, most],
            [1; 4],
            overflow(),
        ),
    ] {
        let float = Form::Scalar(Kind::Float8);
        let int = Form::Scalar(Kind::Int4);
        let input = [
            (int, vec![Int(1); 4]),
            (int, divisor.map(Int).to_vec()),
            (float, first.to_vec()),
            (float, second.to_vec()),
        ];
        let f8 = Type::of(701);
        let calls = [call(2111, 2, f8), call(2111, 3, f8), call(2108, 4, INT)];
        for (size, keys) in [(1, 0), (2, 1), (3, 0), (1024, 1)] {
            let keys = &[INT][..keys];
            let of = Aggregation::new(Arc::clone(&program), keys, &calls, &account()).unwrap();
            assert_eq!(answer(Again::of(&input, 1), of, size), Err(wanted.clone()));
        }
    }
}

/// `count` groups of one row each, with a text.
fn many(count: i32) -> Vec<(Form, Vec<Value>)> {
    vec![
        (Form::Scalar(Kind::Int4), (0..count).map(Int).collect()),
        (
            Form::Scalar(Kind::Bytes),
            vec![Text("a text of some length, which is not short"); count as usize],
        ),
    ]
}

/// What it keeps is paid for by its own account, whose cap is 53200, and what it gives by the
/// statement's: with room there for a few groups at a time it gives them all.
#[test]
fn memory_is_paid_for_where_it_is_kept() {
    let max = [call(2129, 1, TEXT), call(2803, 0, INT)];
    let of = |own: &Arc<Capped>| {
        let own: Arc<dyn Account> = Arc::<Capped>::clone(own);
        Box::new(Aggregation::new(columns(2), &[INT], &max, &own).unwrap())
    };
    // Its own account is reached.
    let own = Capped::new(100_000, None);
    let (cx, statement) = context(1 << 26, 1024);
    let mut pipeline = Pipeline::new(Again::of(&many(5000), 1), vec![of(&own)]);
    let (rows, error) = drain(&mut pipeline, &cx);
    assert!(rows.is_empty() && matches!(error, Some(ExecError::OutOfMemory { .. })));
    pipeline.reset();
    // A thousand groups fit: the batch that was refused left nothing.
    let own_of_few = Capped::new(400_000, None);
    for (count, more) in [(1000, 0), (1, 0), (1000, 1)] {
        let mut pipeline = Pipeline::new(Again::of(&many(count), 1 + more), vec![of(&own_of_few)]);
        let (rows, error) = drain(&mut pipeline, &cx);
        assert_eq!((rows.len(), error), (count as usize, None));
    }
    assert_eq!(own_of_few.used(), 0);
    drop(pipeline);
    assert_eq!((own.used(), statement.used()), (0, 0));

    // The statement has little room, and a whole batch of the groups does not fit into it.
    let own = Capped::new(1 << 24, None);
    let (cx, statement) = context(12_000, 1024);
    let mut pipeline = Pipeline::new(Again::of(&many(3000), 1), vec![of(&own)]);
    let (rows, error) = drain(&mut pipeline, &cx);
    assert_eq!((rows.len(), error), (3000, None));
    assert!(own.peak() > 200_000 && statement.peak() <= 12_000);
}

/// It keeps the groups and not the rows: a hundred times the rows take no more, of which every one
/// has a better value than the one before.
#[test]
fn memory_does_not_grow_with_the_rows() {
    let peak = |count: i32, distinct: bool| {
        let own = Capped::new(1 << 24, None);
        let account: Arc<dyn Account> = Arc::<Capped>::clone(&own);
        let text = |n: i32| {
            let text = format!("{n:08}, a text that is long enough to be seen");
            Text(Box::leak(text.into_boxed_str()))
        };
        let input = [
            (
                Form::Scalar(Kind::Int4),
                (0..count).map(|n| Int(n % 7)).collect(),
            ),
            (Form::Scalar(Kind::Bytes), (0..count).map(text).collect()),
        ];
        let calls = [
            Call {
                distinct,
                ..call(2129, 1, TEXT)
            },
            call(2145, 1, TEXT),
            call(2101, 0, INT),
        ];
        let of = Aggregation::new(columns(2), &[INT], &calls, &account).unwrap();
        assert_eq!(answer(Again::of(&input, 1), of, 16).unwrap().len(), 7);
        own.peak()
    };
    let (few, many) = (peak(320, false), peak(32_000, false));
    assert_eq!(few, many);
    // The kit sees such growth: a DISTINCT has to keep every value.
    assert!(peak(32_000, true) > 50 * few);
}

/// A plan that is broken is told so, and none answers.
#[test]
fn a_broken_plan_is_refused() {
    let of = |keys: &[Type], calls: &[Call]| Aggregation::new(columns(1), keys, calls, &account());
    let internal = |got: Result<Aggregation, ExecError>| {
        assert!(matches!(got, Err(ExecError::Internal(_))), "{got:?}");
    };
    let star = call(2803, 0, INT);
    internal(of(
        &[],
        &[Call {
            distinct: true,
            ..star
        }],
    ));
    internal(of(
        &[],
        &[Call {
            argument: Some((0, INT)),
            ..star
        }],
    ));
    internal(of(
        &[],
        &[Call {
            argument: None,
            ..call(2108, 0, INT)
        }],
    ));
    let refused = |got: Result<Aggregation, ExecError>| {
        assert!(matches!(got, Err(ExecError::NotSupported(_))), "{got:?}");
    };
    // jsonb has no order here yet, and there are no values of a pseudo-type.
    refused(of(&[Type::of(3802)], &[]));
    refused(of(&[Type::of(2275)], &[]));
    refused(of(
        &[],
        &[Call {
            distinct: true,
            ..call(2147, 0, Type::of(3802))
        }],
    ));
    // An output that is not there, and one of another type.
    let (cx, _) = context(1 << 20, 4);
    for call in [call(2108, 1, INT), call(2107, 0, Type::of(20))] {
        let of = of(&[], &[call]).unwrap();
        let mut pipeline = Pipeline::new(scan(&cx, ROWS), vec![Box::new(of)]);
        let error = drain(&mut pipeline, &cx).1;
        assert!(matches!(error, Some(ExecError::Internal(_))), "{error:?}");
    }
    let of = of(&[INT, INT], &[]).unwrap();
    let mut pipeline = Pipeline::new(scan(&cx, ROWS), vec![Box::new(of)]);
    assert!(drain(&mut pipeline, &cx).1.is_some());
}
