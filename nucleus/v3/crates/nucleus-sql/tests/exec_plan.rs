//! Whole statements against PG 17.11, planned as they are written and run (card C-3-0): what
//! `support/pg17_plan.out` and `support/pg17_exec.out` recorded. What a plan owes besides (H1 to
//! H5 of `nucleus_sql::plan`) has a test of its own below. The table is the double's.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/oracle.rs"]
mod oracle;
mod support;

use std::sync::{Arc, Mutex, OnceLock};

use nucleus_exec::context::Cause;
use nucleus_exec::memory::{Account, List};
use nucleus_exec::scan::{RelationId, Source, Storage};
use nucleus_exec::{Context, ExecError, Kind};
use nucleus_exec_testkit::table::MemStorage;
use nucleus_exec_testkit::values::{Value, context, vector};
use nucleus_sql::BoundStatement;
use nucleus_sql::plan::{Making, Plan, Planner, Run};

use oracle::{
    Answer, Asked, Way, another, answer, bind, catalog, check, check_in_any_order, drain, function,
    is_of,
};

const OP_MEM: usize = 1 << 16;

fn planned(bound: &BoundStatement, cx: &Context) -> Result<Plan, ExecError> {
    let planner = Planner {
        catalog: &catalog(),
        functions: &function,
        cx,
    };
    planner.plan(bound)
}

fn plan(sql: &str) -> Result<Plan, ExecError> {
    planned(&bind(&catalog(), sql, 3), &context(1 << 20, 1).0)
}

fn z(hidden: usize) -> MemStorage {
    static ID: OnceLock<u64> = OnceLock::new();
    let id = ID.get_or_init(|| support::relation_id(&catalog(), support::PUBLIC, "z").0);
    oracle::storage(*id, hidden)
}

/// The parameters, which are the caller's and not charged to the run.
fn parameters(values: &[Option<i32>]) -> Arc<List<Arc<nucleus_exec::Vector>>> {
    let (_, account) = context(1 << 20, 1);
    let account: Arc<dyn Account> = account;
    let one = |value: &Option<i32>| {
        let value = value.map_or(Value::Null, Value::Int);
        let one = vector(Kind::Int4, &[value], &account).unwrap();
        Arc::new(one.into_constant().unwrap())
    };
    Arc::new(List::of(values.iter().map(one), &account).unwrap())
}

fn run(plan: &Plan, values: &[Option<i32>], (size, cap, hidden): (usize, usize, usize)) -> Answer {
    let (mut cx, account) = context(cap, size);
    cx.parameters = parameters(values);
    let run = match Run::new(plan, &cx, &z(hidden), OP_MEM) {
        Ok(mut run) => {
            let first = drain(&cx, || run.next_batch());
            if cap >= 1 << 20 {
                let calls = oracle::calls();
                // An error is final, and put back to its start the run gives the same once more.
                assert_eq!(run.next_batch().err(), first.1);
                run.reset();
                assert_eq!(drain(&cx, || run.next_batch()), first);
                assert_eq!(oracle::calls(), calls);
                oracle::called(calls);
            }
            first
        }
        Err(error) => (Vec::new(), Some(error)),
    };
    answer(&account, run)
}

/// One plan for all runs of a statement (H2).
fn ways(asked: &Asked<'_>, bound: BoundStatement) -> Vec<Way> {
    let plan = planned(&bound, &context(1 << 20, 1).0);
    let plan = plan.unwrap_or_else(|e| panic!("{}: {e}", asked.sql));
    let values = asked.parameters.clone();
    let way = move |size, cap, hidden| run(&plan, &values, (size, cap, hidden));
    vec![("a plan".to_owned(), Box::new(way))]
}

#[test]
fn whole_statements() {
    let out = include_str!("support/pg17_plan.out");
    is_of(out, include_str!("support/pg17_plan.sql"), 145);
    for out in [out, include_str!("support/pg17_exec.out")] {
        let (count, differ) = check(out, &ways);
        assert!(count > 80);
        assert!(differ.is_empty(), "{}", differ.join("\n"));
    }
}

/// Card C-4c-1: `support/pg17_join.sql`.
#[test]
fn joins() {
    let out = include_str!("support/pg17_join.out");
    is_of(out, include_str!("support/pg17_join.sql"), 367);
    let (_, differ) = check_in_any_order(out, &ways);
    assert!(
        differ.is_empty(),
        "{} differ\n{}",
        differ.len(),
        differ.join("\n")
    );
}

#[test]
fn another_recording() {
    another(&ways);
}

/// H3: refused by its name, before anything has run.
#[test]
fn what_has_no_operator_yet_says_so() {
    for (sql, what) in [
        (
            "SELECT z.id FROM z, z y",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z, z y WHERE z.a = y.a",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z CROSS JOIN z y",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z JOIN z y ON true",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z LEFT JOIN z y ON z.a < y.a",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z JOIN z y ON z.a < y.id::bigint",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z JOIN z y ON z.a = 1 AND y.a = 1",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z JOIN z y ON z.a + y.a = y.b",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z JOIN z y ON z.a = y.a OR z.b = y.b",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z JOIN z y ON e('A', z.a) = y.a",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT z.id FROM z JOIN z y ON z.a = y.a JOIN z w ON w.id = 1",
            "a join without an equality of its two sides",
        ),
        (
            "SELECT sum(NULL::interval) FROM z",
            "the aggregate with OID 2113",
        ),
        (
            "SELECT count(*) FROM z ORDER BY max(a)",
            "ORDER BY, DISTINCT and WITH TIES",
        ),
        (
            "SELECT a FROM z ORDER BY a",
            "ORDER BY, DISTINCT and WITH TIES",
        ),
        (
            "SELECT DISTINCT a FROM z",
            "ORDER BY, DISTINCT and WITH TIES",
        ),
        (
            "(SELECT a FROM z ORDER BY a) LIMIT 1",
            "ORDER BY, DISTINCT and WITH TIES",
        ),
        ("VALUES (1) ORDER BY 1", "ORDER BY, DISTINCT and WITH TIES"),
        ("SELECT 1 UNION ALL SELECT 2", "UNION, INTERSECT and EXCEPT"),
        ("SELECT id FROM z FOR UPDATE", "FOR UPDATE and FOR SHARE"),
        ("INSERT INTO z VALUES (1)", "INSERT, UPDATE and DELETE"),
        ("UPDATE z SET a = 1", "INSERT, UPDATE and DELETE"),
        ("DELETE FROM z", "INSERT, UPDATE and DELETE"),
        (
            "SELECT id FROM (SELECT DISTINCT id FROM z) v",
            "ORDER BY, DISTINCT and WITH TIES",
        ),
        ("SELECT (SELECT 1) FROM z", "a subquery in an expression"),
    ] {
        let refused = plan(sql).err();
        assert_eq!(
            refused,
            Some(ExecError::NotSupported(what.to_owned())),
            "{sql}"
        );
    }
    // One group of all rows, which a plan would not see: its list of keys is empty.
    let none = "SELECT 1 FROM z GROUP BY ()";
    assert!(support::bind(&catalog(), "postgres", support::DEFAULT_PATH, none).is_err());
}

/// A storage that tells which columns it is asked for.
#[derive(Debug)]
struct Told(MemStorage, Mutex<Vec<Vec<u16>>>);

impl Storage for Told {
    fn scan(
        &self,
        cx: &Context,
        relation: RelationId,
        columns: &[u16],
    ) -> Result<Box<dyn Source>, ExecError> {
        self.1.lock().unwrap().push(columns.to_vec());
        self.0.scan(cx, relation, columns)
    }
}

#[test]
fn a_scan_reads_the_columns_that_the_statement_names() {
    for (sql, wanted) in [
        ("SELECT 1 FROM z", &[][..]),
        ("SELECT b FROM z WHERE id > 0", &[1, 3]),
        ("SELECT c FROM (SELECT s AS c, a FROM z) v", &[2, 4]),
        ("SELECT * FROM z", &[1, 2, 3, 4]),
    ] {
        let told = Told(z(0), Mutex::default());
        let (cx, _) = context(1 << 20, 1024);
        let mut run = Run::new(&plan(sql).unwrap(), &cx, &told, OP_MEM).unwrap();
        assert_eq!(run.next_batch().unwrap().unwrap().count(), 5, "{sql}");
        assert_eq!(*told.1.lock().unwrap(), [wanted], "{sql}");
    }
}

/// H4: an operator is refused at its own bound, and at the statement's when that is nearer.
#[test]
fn an_operators_account_is_below_the_statements() {
    let (cx, account) = context(1000, 1024);
    let making = Making {
        cx: &cx,
        storage: &z(0),
        op_mem: 600,
    };
    let (one, other) = (making.account(), making.account());
    assert!(one.charge(601).is_err());
    one.charge(600).unwrap();
    assert!(other.charge(500).is_err());
    other.charge(400).unwrap();
    assert_eq!(account.used(), 1000);
    one.credit(600);
    other.credit(400);
    assert_eq!(account.used(), 0);
}

/// A plan that does not fit is refused, whichever charge it is that does not, and gives back what
/// it had; and a cancel ends its building.
#[test]
fn a_plan_is_paid_for() {
    let sql = "SELECT c + 1 FROM (SELECT a + 1 AS c FROM z WHERE id > 1 LIMIT 3) v \
               WHERE c > $1 OFFSET $2";
    let bound = bind(&catalog(), sql, 3);
    let mut refused = 0;
    for cap in (0..).step_by(64) {
        let (cx, account) = context(cap, 1);
        match planned(&bound, &cx) {
            Ok(_) => break,
            Err(ExecError::OutOfMemory { .. }) => refused += 1,
            Err(error) => panic!("{cap} bytes: {error}"),
        }
        assert_eq!(account.used(), 0, "{cap} bytes");
    }
    assert!(refused > 20, "{refused} refusals");
    let (cx, _) = context(1 << 20, 1);
    cx.interrupt.set(Cause::Request);
    let error = planned(&bound, &cx).err();
    assert_eq!(error, Some(ExecError::Canceled(Cause::Request)));
}

/// H2: threads share a plan, each with parameters of its own.
#[test]
fn a_plan_is_shared() {
    let plan = plan("SELECT id FROM z WHERE id > $1 LIMIT $2").unwrap();
    std::thread::scope(|scope| {
        for (from, wanted) in [(0, 2), (3, 2), (4, 1), (5, 0)] {
            let plan = &plan;
            scope.spawn(move || {
                for _ in 0..50 {
                    let (_, rows, error) = run(plan, &[Some(from), Some(2)], (3, 1 << 20, 1));
                    assert_eq!((rows.len(), error.as_str()), (wanted, ""), "above {from}");
                }
            });
        }
    });
}

/// A run is left where it is, and gives its memory back.
#[test]
fn a_run_is_a_cursor() {
    let plan = plan("SELECT id FROM z").unwrap();
    let (cx, account) = context(1 << 20, 2);
    let mut run = Run::new(&plan, &cx, &z(0), OP_MEM).unwrap();
    assert_eq!(run.next_batch().unwrap().unwrap().count(), 2);
    run.reset();
    let mut counts = Vec::new();
    while let Some(batch) = run.next_batch().unwrap() {
        counts.push(batch.count());
    }
    assert_eq!(counts, [2, 2, 1]);
    run.reset();
    assert_eq!(run.next_batch().unwrap().unwrap().count(), 2);
    drop(run);
    drop(cx);
    assert_eq!(account.used(), 0);
}

/// Subqueries nest as deeply as a statement may write them, on the stack the binder is given.
#[test]
fn nested_subqueries() {
    let (deep, rows) = support::on_stack(nucleus_sql::parse::MIN_STACK, || {
        let of = |deep| {
            format!(
                "SELECT * FROM {}z{}",
                "(SELECT * FROM ".repeat(deep),
                " OFFSET 0) v".repeat(deep)
            )
        };
        let deepest = (1..64)
            .rev()
            .find(|deep| nucleus_sql::parse(&of(*deep)).is_ok());
        let deep = deepest.unwrap();
        let plan = plan(&of(deep)).unwrap();
        (deep, run(&plan, &[], (1024, 1 << 20, 0)).1.len())
    });
    assert_eq!(rows, 5);
    assert!(deep > 20, "{deep} deep");
}
