//! Filter, Project, Limit and Values, each by the kit's [`Proof`]. What 17.11 answers and in
//! which order its errors come is compared by whole statements, in `nucleus-sql`.
#![allow(clippy::unwrap_used, clippy::panic)]

use std::sync::Arc;

use nucleus_exec::context::Cause;
use nucleus_exec::functions::{Function, function};
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::ops::{filter::Filter, limit::Limit, project::Project, values::Values};
use nucleus_exec::pipeline::{Operator, Pipeline};
use nucleus_exec::program::{Builder, Program};
use nucleus_exec::scan::{Source, Storage};
use nucleus_exec::{Context, ExecError, Kind, Type};
use nucleus_exec_testkit::proof::{Below, Parameters, Proof};
use nucleus_exec_testkit::table::{Checked, Disguised, MemStorage, Run, Table, drain};
use nucleus_exec_testkit::values::Value::{self, Int, Int8, Null, Text};
use nucleus_exec_testkit::values::{context, vector};

const INT: Type = Type::of(23);
const INT8: Type = Type::of(20);

fn account() -> Arc<dyn Account> {
    Capped::new(1 << 20, None)
}

fn named(oid: u32) -> &'static Function {
    function(oid).unwrap()
}

/// A program that `build` builds.
fn program(build: impl FnOnce(&mut Builder)) -> Program {
    let mut builder = Builder::new(&account());
    build(&mut builder);
    builder.finish().unwrap()
}

fn constant(builder: &mut Builder, value: i32) {
    let one = vector(Kind::Int4, &[Int(value)], &account()).unwrap();
    builder.constant(Arc::new(one.into_constant().unwrap()));
}

/// Rows (1, 'a'), (2, NULL), … with rows that are not there between them, and at the end one
/// that every program here has an error for: its first column is 0.
fn scan(cx: &Context, rows: &[[Value; 2]]) -> Box<dyn Source> {
    let table = Table {
        kinds: vec![Kind::Int4, Kind::Bytes],
        rows: rows.iter().map(|row| row.to_vec()).collect(),
        hidden: Some((vec![Int(0), Text("hidden")], 1)),
        broken: false,
    };
    let storage = MemStorage {
        tables: [(1, table)].into(),
    };
    Disguised::of(storage.scan(cx, 1, &[1, 2]).unwrap())
}

const ROWS: &[[Value; 2]] = &[
    [Int(1), Text("a")],
    [Int(5), Null],
    [Int(3), Text("a longer text")],
    [Null, Text("n")],
    [Int(2), Text("")],
    [Int(0), Text("zero")],
    [Int(1), Text("z")],
];

fn run(rows: &[&str], error: Option<ExecError>) -> Run {
    (rows.iter().map(|row| (*row).to_owned()).collect(), error)
}

fn zero() -> ExecError {
    ExecError::data("22012", "division by zero")
}

/// `10 / column < $1`.
fn condition(builder: &mut Builder) {
    constant(builder, 10);
    builder.column(0);
    builder.call(named(154), &[INT, INT], INT);
    builder.parameter(0);
    builder.call(named(66), &[INT, INT], Type::of(16));
    builder.filter();
}

#[test]
fn a_filter_gives_the_rows_before_an_error() {
    let of = Arc::new(program(condition));
    let make = |cx: &Context| {
        let filter = Box::new(Filter::new(Arc::clone(&of)));
        Pipeline::new(scan(cx, ROWS), vec![Checked::of(filter)])
    };
    let runs: [Parameters<'_>; 3] = [
        &[(Kind::Int4, Int(4))],
        &[(Kind::Int4, Int(100))],
        &[(Kind::Int4, Null)],
    ];
    let answers = Proof::of(&make, &runs).run();
    let all = ["1|a", "5|NULL", "3|a longer text", "2|"];
    assert_eq!(answers[0], run(&all[1..3], Some(zero())));
    assert_eq!(answers[1], run(&all, Some(zero())));
    assert_eq!(answers[2], run(&[], Some(zero())));
}

/// `10 / $1 < 4`, asked before the first row: its error comes though there is no row, and when
/// it is false or NULL the scan, which breaks, is not asked.
#[test]
fn a_filter_without_a_column_is_asked_once() {
    let of = Arc::new(program(|builder| {
        constant(builder, 10);
        builder.parameter(0);
        builder.call(named(154), &[INT, INT], INT);
        constant(builder, 4);
        builder.call(named(66), &[INT, INT], Type::of(16));
        builder.filter();
    }));
    let runs: [Parameters<'_>; 4] = [
        &[(Kind::Int4, Int(5))],
        &[(Kind::Int4, Int(1))],
        &[(Kind::Int4, Null)],
        &[(Kind::Int4, Int(0))],
    ];
    for rows in [&ROWS[..2], &[]] {
        let make = |cx: &Context| {
            let filter = Box::new(Filter::once(Arc::clone(&of)));
            Pipeline::new(scan(cx, rows), vec![Checked::of(filter)])
        };
        let answers = Proof::of(&make, &runs).run();
        assert_eq!(answers[0], run(&["1|a", "5|NULL"][..rows.len()], None));
        assert_eq!(answers[1], run(&[], None));
        assert_eq!(answers[2], run(&[], None));
        assert_eq!(answers[3], run(&[], Some(zero())));
    }
    let storage = MemStorage {
        tables: [(
            1,
            Table {
                kinds: vec![Kind::Int4],
                rows: vec![],
                hidden: None,
                broken: true,
            },
        )]
        .into(),
    };
    let (mut cx, account) = context(1 << 20, 1024);
    let account: Arc<dyn Account> = account;
    for (value, breaks) in [(1, false), (5, true)] {
        let one = vector(Kind::Int4, &[Int(value)], &account).unwrap();
        let one = Arc::new(one.into_constant().unwrap());
        cx.parameters = Arc::new(List::of([one], &account).unwrap());
        let source = storage.scan(&cx, 1, &[1]).unwrap();
        let filter = Filter::once(Arc::clone(&of));
        let answer = drain(&mut Pipeline::new(source, vec![Box::new(filter)]), &cx);
        assert_eq!(answer.1.is_some(), breaks);
    }
}

/// The columns are the program's, and its own conditions hold for them.
#[test]
fn a_projection_gives_other_columns() {
    let of = Arc::new(program(|builder| {
        condition(builder);
        builder.column(1);
        builder.output();
        builder.column(0);
        builder.parameter(0);
        builder.call(named(177), &[INT, INT], INT);
        builder.output();
    }));
    let make = |cx: &Context| {
        let project = Box::new(Project::new(Arc::clone(&of)));
        Pipeline::new(scan(cx, ROWS), vec![Checked::of(project)])
    };
    let runs: [Parameters<'_>; 3] = [
        &[(Kind::Int4, Int(4))],
        &[(Kind::Int4, Int(100))],
        &[(Kind::Int4, Int(i32::MAX - 2))],
    ];
    let answers = Proof::of(&make, &runs).run();
    assert_eq!(
        answers[0],
        run(&["NULL|9", "a longer text|7"], Some(zero()))
    );
    let all = ["a|101", "NULL|105", "a longer text|103", "|102"];
    assert_eq!(answers[1], run(&all, Some(zero())));
    let over = ExecError::data("22003", "integer out of range");
    assert_eq!(answers[2], run(&["a|2147483646"], Some(over)));
}

/// `OFFSET 10 / $1 LIMIT $2`, both int8.
#[test]
fn a_limit_reads_its_numbers_at_the_start_of_a_run() {
    let offset = Arc::new(program(|builder| {
        constant(builder, 10);
        builder.parameter(0);
        builder.call(named(154), &[INT, INT], INT);
        builder.call(named(481), &[INT], INT8);
        builder.output();
    }));
    let count = Arc::new(program(|builder| {
        builder.parameter(1);
        builder.output();
    }));
    let rows: Vec<[Value; 2]> = (0..9).map(|n| [Int(n), Null]).collect();
    let make = |cx: &Context| {
        let limit = Limit::new(Some(Arc::clone(&offset)), Some(Arc::clone(&count)));
        let operators = vec![Checked::of(Box::new(limit) as Box<dyn Operator>)];
        Pipeline::new(scan(cx, &rows), operators)
    };
    let of = |offset, count| [(Kind::Int4, offset), (Kind::Int8, count)];
    let runs = [
        of(Int(5), Int8(3)),
        of(Null, Int8(1)),
        of(Int(2), Null),
        of(Int(1), Int8(5)),
        of(Int(5), Int8(0)),
        of(Int(5), Int8(i64::MAX)),
        of(Int(-5), Int8(-1)),
        of(Int(5), Int8(-1)),
        of(Int(0), Int8(-1)),
    ];
    let runs: Vec<Parameters<'_>> = runs.iter().map(|run| run.as_slice()).collect();
    let answers = Proof::of(&make, &runs).run();
    let rows = |from: usize, to: usize| -> Run {
        ((from..to).map(|n| format!("{n}|NULL")).collect(), None)
    };
    let skip = ExecError::data("2201X", "OFFSET must not be negative");
    let take = ExecError::data("2201W", "LIMIT must not be negative");
    let wanted = [
        rows(2, 5),
        rows(0, 1),
        rows(5, 9),
        rows(0, 0),
        rows(0, 0),
        rows(2, 9),
        run(&[], Some(skip)),
        run(&[], Some(take)),
        run(&[], Some(zero())),
    ];
    assert_eq!(answers, wanted);
}

/// `VALUES ($1, 'a'), (10 / $1, NULL), …`.
#[test]
fn values_come_in_batches_and_an_error_after_them() {
    let texts = ["a", "b", "a text that is long enough", "d", "e"];
    let of = account();
    let mut rows = List::new(&of);
    for (n, text) in (0..).zip(texts) {
        rows.push(program(|builder| {
            constant(builder, 10);
            constant(builder, n);
            builder.parameter(0);
            builder.call(named(181), &[INT, INT], INT);
            builder.call(named(154), &[INT, INT], INT);
            builder.output();
            let text = vector(Kind::Bytes, &[Text(text)], &account()).unwrap();
            builder.constant(Arc::new(text.into_constant().unwrap()));
            builder.output();
        }))
        .unwrap();
    }
    let rows = Arc::new(rows);
    let make = |_: &Context| {
        let source = Box::new(Values::new(Arc::clone(&rows)));
        Pipeline::new(source, vec![Checked::of(Box::new(Below(1)))])
    };
    let of = |minus| [(Kind::Int4, Int(minus)), (Kind::Int4, Int(100))];
    let runs = [of(5), of(3), of(0), of(-1)];
    let runs: Vec<Parameters<'_>> = runs.iter().map(|run| run.as_slice()).collect();
    let answers = Proof::of(&make, &runs).run();
    let long = "a text that is long enough";
    let whole = format!("-2|a,-2|b,-3|{long},-5|d,-10|e");
    assert_eq!(answers[0], run(&whole.split(',').collect::<Vec<_>>(), None));
    let three = format!("-3|a,-5|b,-10|{long}");
    assert_eq!(
        answers[1],
        run(&three.split(',').collect::<Vec<_>>(), Some(zero()))
    );
    assert_eq!(answers[2], run(&[], Some(zero())));
    assert_eq!(answers[3].0.len(), 5);
}

/// The row of a SELECT without FROM has no column, and a source stays canceled.
#[test]
fn one_row_without_a_column() {
    let of = account();
    let rows = Arc::new(List::of([program(|_| {})], &of).unwrap());
    let (cx, _) = context(1 << 20, 1024);
    let mut values = Values::new(rows);
    for _ in 0..2 {
        let batch = values.next(&cx).unwrap().unwrap();
        assert_eq!((batch.count(), batch.columns().len()), (1, 0));
        assert!(values.next(&cx).unwrap().is_none());
        values.reset();
    }
    cx.interrupt.set(Cause::Request);
    for _ in 0..2 {
        let error = values.next(&cx).unwrap_err();
        assert_eq!(error, ExecError::Canceled(Cause::Request));
    }
}

/// LIMIT 0 asks for no row, whatever the OFFSET: the scan would break.
#[test]
fn a_limit_of_0_reads_nothing() {
    let table = Table {
        kinds: vec![Kind::Int4],
        rows: vec![],
        hidden: None,
        broken: true,
    };
    let storage = MemStorage {
        tables: [(1, table)].into(),
    };
    let (mut cx, account) = context(1 << 20, 1024);
    let account: Arc<dyn Account> = account;
    let output = |place| {
        Some(Arc::new(program(|builder| {
            builder.parameter(place);
            builder.output();
        })))
    };
    for (count, breaks) in [(0, false), (1, true)] {
        let of = |value| {
            let one = vector(Kind::Int8, &[Int8(value)], &account).unwrap();
            Arc::new(one.into_constant().unwrap())
        };
        cx.parameters = Arc::new(List::of([of(2), of(count)], &account).unwrap());
        let source = storage.scan(&cx, 1, &[1]).unwrap();
        let limit = Limit::new(output(0), output(1));
        let answer = drain(&mut Pipeline::new(source, vec![Box::new(limit)]), &cx);
        assert_eq!(answer.1.is_some(), breaks);
    }
}

/// Where all rows do not fit in one batch they come in several (C6), and one row that does not
/// fit is refused.
#[test]
fn values_come_in_smaller_batches_when_memory_is_short() {
    let long = "x".repeat(10_000);
    let of = account();
    let mut rows = List::new(&of);
    for _ in 0..8 {
        rows.push(program(|builder| {
            let mut text = nucleus_exec::Vector::new(Kind::Bytes, 1, &account()).unwrap();
            text.set_bytes(0, long.as_bytes()).unwrap();
            builder.constant(Arc::new(text.into_constant().unwrap()));
            builder.output();
        }))
        .unwrap();
    }
    let rows = Arc::new(rows);
    for (cap, wanted) in [(1 << 20, Some(8)), (60_000, Some(8)), (5_000, None)] {
        let (cx, _) = context(cap, 1024);
        let mut values = Values::new(Arc::clone(&rows));
        let (mut count, mut batches) = (0, 0);
        let error = loop {
            match values.next(&cx) {
                Ok(Some(batch)) => (count, batches) = (count + batch.count(), batches + 1),
                Ok(None) => break None,
                Err(error) => break Some(error),
            }
        };
        assert_eq!(error.is_none(), wanted.is_some(), "{cap}: {error:?}");
        assert_eq!(count, wanted.unwrap_or(0), "{cap}");
        assert_eq!(batches > 1, cap == 60_000, "{cap}: {batches} batches");
    }
}
