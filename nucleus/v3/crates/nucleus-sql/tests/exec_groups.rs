//! Whole statements with GROUP BY, aggregates and HAVING against PG 17.11 (card C-4e-1): what
//! `support/pg17_groups.out` recorded, with the calls in their order. The rows are compared in no
//! order, for a grouping has none (G2 of `nucleus_exec::ops::aggregate`).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/oracle.rs"]
mod oracle;
mod support;

use std::sync::Arc;

use nucleus_exec::memory::{Account, List};
use nucleus_exec::{Context, ExecError, Kind, Vector};
use nucleus_exec_testkit::values::{Value, context, numeric_text, text, vector};
use nucleus_sql::plan::{Plan, Planner, Run};

use oracle::{Asked, bind, catalog, function, is_of, recording};

const OP_MEM: usize = 1 << 16;

fn plan(sql: &str, parameters: usize) -> Result<Plan, ExecError> {
    let catalog = catalog();
    let planner = Planner {
        catalog: &catalog,
        functions: &function,
        cx: &context(1 << 20, 1).0,
    };
    planner.plan(&bind(&catalog, sql, parameters))
}

fn parameters(asked: &Asked<'_>) -> Arc<List<Arc<Vector>>> {
    let account: Arc<dyn Account> = context(1 << 20, 1).1;
    let one = |value: &Option<i32>| {
        let value = value.map_or(Value::Null, Value::Int);
        let one = vector(Kind::Int4, &[value], &account).unwrap();
        Arc::new(one.into_constant().unwrap())
    };
    Arc::new(List::of(asked.parameters.iter().map(one), &account).unwrap())
}

fn shown(column: &Vector, row: usize) -> String {
    if column.kind() == Some(Kind::Numeric) && !column.is_null(row) {
        return numeric_text(column, row);
    }
    text(column, row)
}

/// The calls, the rows in the order of their texts, and the error.
type Answer = (Vec<String>, Vec<String>, String);

fn drained(run: &mut Run, cx: &Context) -> (Vec<String>, Option<ExecError>) {
    let mut rows = Vec::new();
    let error = loop {
        match run.next_batch() {
            Ok(None) => break None,
            Err(error) => break Some(error),
            Ok(Some(batch)) => {
                assert!(batch.count() <= cx.batch_rows && !batch.is_empty());
                rows.extend(batch.rows().map(usize::from).map(|row| {
                    let cells = batch.columns().iter().map(|column| shown(column, row));
                    cells.collect::<Vec<_>>().join("|")
                }));
            }
        }
    };
    rows.sort();
    (rows, error)
}

fn run(plan: &Plan, asked: &Asked<'_>, (size, cap, hidden): (usize, usize, usize)) -> Answer {
    let z = support::relation_id(&catalog(), support::PUBLIC, "z").0;
    let (mut cx, account) = context(cap, size);
    cx.parameters = parameters(asked);
    let (rows, error) = match Run::new(plan, &cx, &oracle::storage(z, hidden), OP_MEM) {
        Err(error) => (Vec::new(), Some(error)),
        Ok(mut run) => {
            let first = drained(&mut run, &cx);
            if cap >= 1 << 20 {
                // Put back to its start it gives the same once more.
                let calls = oracle::calls();
                run.reset();
                assert_eq!(drained(&mut run, &cx), first);
                assert_eq!(oracle::calls(), calls);
                oracle::called(calls);
            }
            first
        }
    };
    let error = error.map_or(String::new(), |error| {
        let parts = error.parts();
        format!("{}: {}", parts.sqlstate, parts.message)
    });
    assert_eq!(account.used(), 0);
    let rows = if error.is_empty() { rows } else { Vec::new() };
    (oracle::calls(), rows, error)
}

#[test]
fn grouped_statements() {
    let out = include_str!("support/pg17_groups.out");
    is_of(out, include_str!("support/pg17_groups.sql"), 121);
    let mut differ = Vec::new();
    for asked in recording(out) {
        let of = format!("{} {}", asked.sql, asked.line);
        let plan = match plan(asked.sql, asked.parameters.len()) {
            Ok(plan) => plan,
            Err(error) => {
                differ.push(format!("{of}: {error}"));
                continue;
            }
        };
        let (calls, mut rows, error) = asked.answer();
        rows.sort();
        let wanted = (calls, rows, error);
        for (size, hidden) in [(1, 0), (2, 1), (3, 0), (1024, 0), (1024, 5)] {
            let got = run(&plan, &asked, (size, 1 << 20, hidden));
            if got != wanted {
                differ.push(format!(
                    "{of}, batches of {size}\n  17.11 {wanted:?}\n  here  {got:?}"
                ));
            }
        }
        // With less and less memory it is the same answer or a refusal.
        for cap in (4..14).map(|n| 1 << n) {
            let (_, rows, error) = run(&plan, &asked, (1024, cap, 1));
            let refused = error == "53200: out of memory";
            if !refused && (&rows, &error) != (&wanted.1, &wanted.2) {
                differ.push(format!("{of} in {cap} bytes: {rows:?} {error}"));
            }
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// An aggregate that a statement writes twice is computed once, and one with a volatile argument as
/// often as it is written: the recording has the calls of that. Here by the memory of the first.
#[test]
fn an_aggregate_that_is_written_twice_is_one() {
    let peak = |sql: &str| {
        let plan = plan(sql, 0).unwrap();
        let (cx, account) = context(1 << 20, 1024);
        let z = support::relation_id(&catalog(), support::PUBLIC, "z").0;
        let mut run = Run::new(&plan, &cx, &oracle::storage(z, 0), 1 << 20).unwrap();
        assert_eq!(drained(&mut run, &cx).1, None);
        account.peak()
    };
    let same = "SELECT count(DISTINCT s) FROM z GROUP BY a HAVING max(id) > 0 AND max(id) > 0 AND max(id) > 0";
    let other = "SELECT count(DISTINCT s) FROM z GROUP BY a HAVING max(id) > 0 AND max(b) > -1 AND max(a) > -1";
    assert!(peak(same) < peak(other));
}
