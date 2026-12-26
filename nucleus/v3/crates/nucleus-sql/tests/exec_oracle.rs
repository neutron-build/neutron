//! The evaluator and the lowering against PG 17.11: every statement of
//! `support/pg17_exec.sql` gives, at every batch size, the rows, the calls of volatile
//! functions in their order and the error that `support/pg17_exec.out` recorded. Rows are
//! compared as values, the recorded text read by its column's type.
//!
//! How an operator card proves itself: a file of statements, the recording of the pinned
//! image, and [`oracle::check`]. The table is the double's (`nucleus-exec-testkit`), so this
//! counts towards no phase criterion.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/oracle.rs"]
mod oracle;
mod support;

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use nucleus_exec::context::{Cause, Interrupt};
use nucleus_exec::eval::Evaluator;
use nucleus_exec::functions::{Call, Function, Stop};
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::ops::{filter::Filter, project::Project};
use nucleus_exec::pipeline::{Operator, Pipeline};
use nucleus_exec::program::Program;
use nucleus_exec::scan::{Source, Storage};
use nucleus_exec::vector::Num;
use nucleus_exec::{Context, ExecError, Form, Kind};
use nucleus_exec_testkit::table::Limit;
use nucleus_exec_testkit::values::{self, Got, Value, context, read, vector};
use nucleus_sql::lower::{Lowering, lower};
use nucleus_sql::{BoundQuery, BoundSelect, BoundStatement, Expr, Head, RteKind, SetExpr};
use oracle::{
    Answer, Asked, Way, another, answer, catalog, check, drain, function, is_of, recording,
    storage, values_of,
};
use support::MemCatalog;

struct Plan {
    relation: u64,
    programs: Vec<(bool, Arc<Program>)>,
    limits: Vec<(usize, (usize, usize))>,
    /// The types of the output's columns.
    outputs: Vec<u32>,
}

/// The plan as the statement is written: one item in each FROM, no sort, no aggregate. `one`
/// puts a WHERE and the outputs above it into one program, else each has its own.
fn plan(
    catalog: &MemCatalog,
    statement: &BoundStatement,
    cx: &Context,
    one: bool,
) -> Result<Plan, ExecError> {
    let mut plan = Plan {
        relation: 0,
        programs: Vec::new(),
        limits: Vec::new(),
        outputs: Vec::new(),
    };
    query(
        catalog,
        statement,
        statement.query.as_ref().unwrap(),
        (cx, one),
        &mut plan,
    )?;
    Ok(plan)
}

fn select(query: &BoundQuery) -> &BoundSelect {
    let SetExpr::Select(select) = &query.body else {
        panic!("not one SELECT")
    };
    select
}

fn query(
    catalog: &MemCatalog,
    statement: &BoundStatement,
    query_: &BoundQuery,
    (cx, one): (&Context, bool),
    plan: &mut Plan,
) -> Result<(), ExecError> {
    let select = select(query_);
    let [from] = select.from.as_slice() else {
        panic!("not one FROM item")
    };
    match &statement.range_table[from.base].kind {
        RteKind::Relation { id, .. } => plan.relation = id.0,
        RteKind::Subquery { query: inner, .. } => {
            query(catalog, statement, inner, (cx, one), plan)?;
        }
        other => panic!("{other:?}"),
    }
    let column = |rte: usize, attno: u16| (rte == from.base).then(|| usize::from(attno) - 1);
    let input = Lowering {
        catalog,
        column: &column,
        functions: &function,
        cx,
    };
    let mut conditions: Vec<&Expr> = select.where_clause.iter().collect();
    if !one && !conditions.is_empty() {
        plan.programs
            .push((false, Arc::new(lower(input, &conditions, &[])?)));
        conditions.clear();
    }
    let outputs: Vec<&Expr> = select.select_list.iter().map(|item| &item.expr).collect();
    // The outermost query's are the last to be put here.
    plan.outputs = outputs.iter().map(|expr| expr.ty().oid).collect();
    plan.programs
        .push((true, Arc::new(lower(input, &conditions, &outputs)?)));
    if query_.limit.is_some() || query_.offset.is_some() {
        let limits = (
            number(query_.offset.as_ref()).unwrap_or(0),
            number(query_.limit.as_ref()).unwrap_or(usize::MAX),
        );
        plan.limits.push((plan.programs.len(), limits));
    }
    Ok(())
}

fn number(expr: Option<&Expr>) -> Option<usize> {
    let mut expr = expr?;
    while let Some(arg) = expr.args().first() {
        expr = arg;
    }
    let Head::Const { text } = expr.head() else {
        panic!("not a constant")
    };
    text.as_ref()?.parse().ok()
}

/// A run: the calls, the rows and the error, as the recording has them.
fn run(plan: &Plan, size: usize, cap: usize, hidden: usize) -> Answer {
    let volatile = plan
        .programs
        .iter()
        .any(|(_, program)| program.is_volatile());
    let (cx, account) = context(cap, if volatile { 1 } else { size });
    let mut operators: Vec<Box<dyn Operator>> = Vec::new();
    for (n, (project, program)) in plan.programs.iter().enumerate() {
        operators.push(if *project {
            Box::new(Project::new(Arc::clone(program)))
        } else {
            Box::new(Filter::new(Arc::clone(program)))
        });
        for (_, (skip, take)) in plan.limits.iter().filter(|(after, _)| *after == n + 1) {
            operators.push(Box::new(Limit::of(*skip, *take)));
        }
    }
    let scan = storage(plan.relation, hidden).scan(&cx, plan.relation, &[1, 2, 3, 4]);
    let run = match scan {
        Ok(scan) => {
            let mut pipeline = Pipeline::new(scan, operators);
            let run = drain(&cx, || pipeline.next(&cx));
            if !volatile && cap >= 1 << 20 {
                // Put back to its start it gives the same once more.
                pipeline.reset();
                assert_eq!(drain(&cx, || pipeline.next(&cx)), run);
            }
            run
        }
        Err(error) => (Vec::new(), Some(error)),
    };
    answer(&account, run)
}

/// With a program for its WHERE, and with one for all when that is another plan.
fn ways(_: &Asked<'_>, bound: BoundStatement) -> Vec<Way> {
    let (cx, _) = context(1 << 20, 1);
    let plans = [false, true].map(|one| plan(&catalog(), &bound, &cx, one).unwrap());
    let same = plans[0].programs.len() == plans[1].programs.len();
    let way = |plan: Plan| -> Way {
        let name = format!("{} programs", plan.programs.len());
        (
            name,
            Box::new(move |size, cap, hidden| run(&plan, size, cap, hidden)),
        )
    };
    let plans = plans.into_iter().take(if same { 1 } else { 2 });
    plans.map(way).collect()
}

#[test]
fn the_recorded_statements() {
    let out = include_str!("support/pg17_exec.out");
    is_of(out, include_str!("support/pg17_exec.sql"), 84);
    let (_, differ) = check(out, &ways);
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// A file that is no recording from its first line to its last fails, and is not read as a
/// shorter one.
#[test]
fn what_is_no_recording_is_refused() {
    let read = |text: &str| recording(text).len();
    assert_eq!(read("VACUUM\nSELECT 1;\n1\nSELECT 2;\n2\n"), 2);
    for text in [
        "TABLE z;\n1|1|1|1\nSELECT 1;\n1\n",
        "SELECT 1;\n1\nWITH q AS (SELECT 1) TABLE q;\n1\n",
        "SELECT 1;\n1\nSELECT 2\n  FROM z;\n",
        "SELECT 1;\npsql:x.sql:1: WARNING:  01000: w\n",
    ] {
        let read = std::panic::catch_unwind(|| read(text));
        assert!(read.is_err(), "{text}");
    }
}

#[test]
fn another_recording() {
    another(&ways);
}

#[test]
fn what_is_not_lowered_yet_says_so() {
    let catalog = catalog();
    for (sql, what) in [
        ("SELECT greatest(a, b) FROM z", "GREATEST and LEAST"),
        ("SELECT a = ANY (ARRAY[b]) FROM z", "ANY and ALL"),
        ("SELECT ARRAY[a] FROM z", "ARRAY[]"),
        ("SELECT (SELECT 1) FROM z", "a subquery in an expression"),
        ("SELECT a::float8 ^ 2 FROM z", "the function with OID 232"),
        (
            "SELECT NULL::varchar[]::varchar(3)[] FROM z",
            "the length coercion of an array",
        ),
    ] {
        let bound = support::bind(&catalog, "postgres", support::DEFAULT_PATH, sql).unwrap();
        let (cx, _) = context(1 << 20, 1);
        let refused = plan(&catalog, &bound, &cx, true).err().unwrap();
        assert_eq!(refused, ExecError::NotSupported(what.to_owned()), "{sql}");
        assert_eq!(refused.parts().sqlstate, "0A000");
    }
    // Nothing repeats the random numbers, which are the host's.
    let sql = "SELECT setseed('0.5')";
    let refused = support::bind(&catalog, "postgres", support::DEFAULT_PATH, sql).err();
    let refused = format!("{:?}", refused.unwrap());
    assert!(
        refused.contains("NotSupported") && refused.contains("setseed"),
        "{refused}"
    );
}

/// B6: no nesting of an expression recurses, in lowering, running or dropping; and a list of
/// n columns, n nodes deep, takes no more memory than a short one.
#[test]
fn a_deep_expression_takes_no_stack() {
    let sum = format!("SELECT {}a FROM z", "a + ".repeat(9_000));
    let list = format!("SELECT a IN ({}id) FROM z", "id, ".repeat(9_000));
    let filter = format!(
        "SELECT id FROM z WHERE {}b = 1",
        "id > 0 AND ".repeat(4_500)
    );
    for (sql, wanted) in [
        (sum, &["9001", "9001", "0", "NULL", "0"][..]),
        (list, &["t", "f", "f", "NULL", "f"]),
        (filter, &["1", "3"]),
    ] {
        let (bound, catalog) = support::on_stack(64 << 20, move || {
            let catalog = catalog();
            let bound = support::bind(&catalog, "postgres", support::DEFAULT_PATH, &sql).unwrap();
            (bound, catalog)
        });
        support::on_stack(256 << 10, move || {
            let (cx, _) = context(64 << 20, 1);
            let plan = plan(&catalog, &bound, &cx, false).unwrap();
            let got = run(&plan, 1024, 80 << 10, 0);
            assert_eq!(got.1, values_of(&plan.outputs, wanted));
        });
    }
}

#[test]
fn a_constant_is_read_by_its_types_input_function() {
    let catalog = catalog();
    let bound = support::bind(
        &catalog,
        "postgres",
        support::DEFAULT_PATH,
        "SELECT 7, true, 'x', NULL::int4 FROM z",
    )
    .unwrap();
    let (cx, account) = context(1 << 20, 1);
    let plan = plan(&catalog, &bound, &cx, false).unwrap();
    let got = run(&plan, 1, 1 << 20, 0);
    assert_eq!(got.1[..1], values_of(&plan.outputs, &["7|t|x|NULL"]));
    assert!(
        account.used() > 0,
        "constants are charged to the plan's account"
    );
    drop((plan, cx));
    assert_eq!(account.used(), 0);
}

thread_local!(static COERCED: RefCell<Vec<Coerced>> = const { RefCell::new(Vec::new()) });

/// What a call of a length coercion got: the types and forms, the modifier and the flag.
#[derive(Debug, PartialEq)]
struct Coerced {
    types: Vec<u32>,
    forms: Vec<Form>,
    typmod: i32,
    explicit: Option<bool>,
}

/// Read as a kernel reads them: each argument as a cell of the type it is called with.
fn coerced(call: &mut Call<'_>) -> Result<(), Stop> {
    let got = Coerced {
        types: call.types.iter().map(|ty| ty.oid).collect(),
        forms: call.args.iter().map(|arg| arg.form()).collect(),
        typmod: call.args[1].cells::<i32>()?[0],
        explicit: match call.args.get(2) {
            Some(flag) => Some(flag.cells::<bool>()?[0]),
            None => None,
        },
    };
    COERCED.with_borrow_mut(|all| all.push(got));
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        call.out.copy(row, &call.args[0], row)?;
    }
    Ok(())
}

static COERCIONS: [Function; 2] = [
    Function::strict(669, "varchar", 3, coerced),
    Function::strict(1703, "numeric", 2, coerced),
];

/// §3.4: the function of a length coercion gets the value, the modifier as an int4 and, when
/// it takes a third, the explicit flag as a bool; each cell has the form of its type.
#[test]
fn a_length_coercion_hands_over_its_types() {
    let catalog = catalog();
    let functions = |oid: u32| COERCIONS.iter().find(|f| f.oid == oid);
    let varchar = |typmod, explicit| Coerced {
        types: vec![1043, 23, 16],
        forms: [Kind::Bytes, Kind::Int4, Kind::Bool]
            .map(Form::Scalar)
            .into(),
        typmod,
        explicit: Some(explicit),
    };
    let numeric = Coerced {
        types: vec![1700, 23],
        forms: [Kind::Numeric, Kind::Int4].map(Form::Scalar).into(),
        typmod: (5 << 16) + 1 + 4,
        explicit: None,
    };
    // `tv` is (v varchar(3), n numeric(5,2), i int4, tx text).
    for (sql, wanted) in [
        ("SELECT v::varchar(9) FROM tv", varchar(13, true)),
        ("SELECT tx::varchar(9) FROM tv", varchar(13, true)),
        ("SELECT 'abc'::varchar(9) FROM tv", varchar(13, true)),
        ("INSERT INTO tv(v) SELECT tx FROM tv", varchar(7, false)),
        ("SELECT n::numeric(5,1) FROM tv", numeric),
    ] {
        let bound = support::bind(&catalog, "postgres", support::DEFAULT_PATH, sql).unwrap();
        let (cx, account) = context(1 << 20, 1);
        let account: Arc<dyn Account> = account;
        let select = select(bound.query.as_ref().unwrap());
        let input = Lowering {
            catalog: &catalog,
            column: &|_, attno| Some(usize::from(attno) - 1),
            functions: &functions,
            cx: &cx,
        };
        let program = lower(input, &[], &[&select.select_list[0].expr]).unwrap();
        let row = [
            (Kind::Bytes, Value::Text("ab")),
            (
                Kind::Numeric,
                Value::Num(Num::Small {
                    digits: 1,
                    scale: 0,
                }),
            ),
            (Kind::Int4, Value::Int(1)),
            (Kind::Bytes, Value::Text("ab")),
        ];
        let row = row.map(|(kind, value)| Arc::new(vector(kind, &[value], &account).unwrap()));
        let batch = values::batch(row.into(), None).unwrap();
        let done = Evaluator::new().run(&program, &batch, &cx).unwrap();
        assert!(done.fault.is_none(), "{sql}");
        assert_eq!(COERCED.take(), [wanted], "{sql}");
    }
}

/// A function that does not take what the statement hands it is 0A000 by its name, wherever a
/// call comes from: an operator, a cast, a length coercion, a constant's text.
#[test]
fn a_wrong_number_of_arguments_is_refused() {
    fn never(_: &mut Call<'_>) -> Result<(), Stop> {
        panic!("called")
    }
    static WRONG: [Function; 7] = [
        Function::strict(669, "varchar", 1, never),
        Function::strict(1703, "numeric", 4, never),
        Function::strict(177, "int4pl", 3, never),
        Function::strict(42, "int4in", 3, never),
        Function::strict(1242, "boolin", 0, never),
        Function::strict(43, "int4out", 2, never),
        Function::strict(1258, "textcat", 3, never),
    ];
    let catalog = catalog();
    let wrong = |oid: u32| WRONG.iter().find(|f| f.oid == oid);
    let functions = |oid: u32| wrong(oid).or_else(|| nucleus_exec::functions::function(oid));
    for (sql, wanted) in [
        ("SELECT v::varchar(9) FROM tv", "varchar with 2"),
        ("SELECT n::numeric(5,1) FROM tv", "numeric with 3"),
        ("SELECT i + i FROM tv", "int4pl with 2"),
        ("SELECT tx::int4 FROM tv", "int4in with 1"),
        ("SELECT 7 FROM tv", "int4in with 1"),
        ("SELECT true FROM tv", "boolin with 1"),
        ("SELECT i::text FROM tv", "int4out with 1"),
        ("SELECT tx || tx FROM tv", "textcat with 2"),
    ] {
        let bound = support::bind(&catalog, "postgres", support::DEFAULT_PATH, sql).unwrap();
        let (cx, account) = context(1 << 20, 1);
        let input = Lowering {
            catalog: &catalog,
            column: &|_, attno| Some(usize::from(attno) - 1),
            functions: &functions,
            cx: &cx,
        };
        let select = select(bound.query.as_ref().unwrap());
        let refused = lower(input, &[], &[&select.select_list[0].expr]).unwrap_err();
        assert_eq!(refused.parts().sqlstate, "0A000", "{sql}: {refused}");
        assert_eq!(
            refused,
            ExecError::NotSupported(format!("the function {wanted} arguments")),
            "{sql}"
        );
        assert_eq!(account.used(), 0);
    }
}

/// `$1` and `$2` are the first and the second value.
#[test]
fn a_parameter_is_read_by_its_number() {
    let catalog = catalog();
    let sql = "SELECT $2 - $1, $1, $2 FROM z";
    let path = support::DEFAULT_PATH;
    let bound = support::bind_with(&catalog, "postgres", path, sql, &[23, 23]).unwrap();
    let (mut cx, account) = context(1 << 20, 1);
    let account: Arc<dyn Account> = account;
    let one = |n| Arc::new(vector(Kind::Int4, &[Value::Int(n)], &account).unwrap());
    let constant = |n| {
        let one = Arc::into_inner(one(n)).unwrap();
        Arc::new(one.into_constant().unwrap())
    };
    cx.parameters = Arc::new(List::of([constant(3), constant(10)], &account).unwrap());
    let plan = plan(&catalog, &bound, &cx, false).unwrap();
    let batch = values::batch(vec![one(0)], None).unwrap();
    let done = Evaluator::new()
        .run(&plan.programs[0].1, &batch, &cx)
        .unwrap();
    assert!(done.fault.is_none());
    let got: Vec<Got> = done.columns.iter().map(|column| read(column, 0)).collect();
    assert_eq!([got], *values_of(&plan.outputs, &["7|3|10"]));
}

/// Several conditions are asked in their order, each of the rows that the one before it left,
/// and the outputs of those that are left at the end.
#[test]
fn conditions_are_asked_in_their_order() {
    let catalog = catalog();
    let sql = "SELECT a <> 0, 1/a > 0, id - 1 < 1/a, 1/b FROM z";
    let bound = support::bind(&catalog, "postgres", support::DEFAULT_PATH, sql).unwrap();
    let (cx, _) = context(1 << 20, 1);
    let mut plan = plan(&catalog, &bound, &cx, false).unwrap();
    let list = &select(bound.query.as_ref().unwrap()).select_list;
    let exprs: Vec<&Expr> = list.iter().map(|item| &item.expr).collect();
    let input = Lowering {
        catalog: &catalog,
        column: &|_, attno| Some(usize::from(attno) - 1),
        functions: &function,
        cx: &cx,
    };
    let program = lower(input, &exprs[..3], &exprs[3..]).unwrap();
    plan.programs = vec![(true, Arc::new(program))];
    for size in [1, 2, 1024] {
        let (_, rows, error) = run(&plan, size, 1 << 20, 1);
        assert_eq!((rows, error), (values_of(&[23], &["1"]), String::new()));
    }
}

/// An account that at its `at`-th charge, and at each after it, refuses or cancels.
#[derive(Debug)]
struct Turn {
    below: Arc<Capped>,
    charges: AtomicUsize,
    at: usize,
    cancels: Option<Arc<Interrupt>>,
}

impl Account for Turn {
    fn charge(&self, bytes: usize) -> Result<(), ExecError> {
        if self.charges.fetch_add(1, Ordering::Relaxed) >= self.at {
            match &self.cancels {
                Some(interrupt) => interrupt.set(Cause::Request),
                None => return Err(ExecError::OutOfMemory { wanted: bytes }),
            }
        }
        self.below.charge(bytes)
    }

    fn credit(&self, bytes: usize) {
        self.below.credit(bytes);
    }
}

/// Lower a statement with such an account: what came of it, and how many charges there were.
fn lower_until(
    catalog: &MemCatalog,
    bound: &BoundStatement,
    at: usize,
    cancels: bool,
) -> (Option<ExecError>, usize) {
    let interrupt = Arc::new(Interrupt::default());
    let account = Arc::new(Turn {
        below: Capped::new(1 << 20, None),
        charges: AtomicUsize::new(0),
        at,
        cancels: cancels.then(|| Arc::clone(&interrupt)),
    });
    let mut cx = Context::new(Arc::clone(&account) as Arc<dyn Account>);
    cx.interrupt = interrupt;
    let error = plan(catalog, bound, &cx, true).err();
    drop(cx);
    assert_eq!(account.below.used(), 0, "what was charged went back");
    (error, account.charges.load(Ordering::Relaxed))
}

/// A statement of a few kilobytes whose program would have 2^40 steps, for PG 17 evaluates the
/// operand of a BETWEEN for each of its comparisons: it ends with the memory, or with a cancel.
#[test]
fn a_program_without_an_end_stops() {
    let mut tower = "id".to_owned();
    for _ in 0..40 {
        tower = format!("CASE WHEN {tower} BETWEEN 0 AND a THEN 1 END");
    }
    support::on_stack(64 << 20, move || {
        let catalog = catalog();
        let sql = format!("SELECT {tower} FROM z");
        let bound = support::bind(&catalog, "postgres", support::DEFAULT_PATH, &sql).unwrap();
        let (error, charges) = lower_until(&catalog, &bound, usize::MAX, false);
        assert_eq!(error.unwrap().parts().sqlstate, "53200");
        // From the first cancel on nothing more is begun.
        for at in [0, 1, charges / 2] {
            let (error, all) = lower_until(&catalog, &bound, at, true);
            assert_eq!(error, Some(ExecError::Canceled(Cause::Request)));
            assert!(all < at + 20, "{all} charges, canceled at {at}");
        }
    });
}

/// Whichever charge is the first to be refused, the statement fails with 53200 and nothing
/// stays charged.
#[test]
fn every_refusal_is_the_statements_error() {
    let catalog = catalog();
    let sql = "SELECT CASE a WHEN 1 THEN id BETWEEN b AND 3 ELSE s::int IN (a, b, 3) END, \
               coalesce(nullif(a, b), id), a IS DISTINCT FROM b, s::varchar \
               FROM z WHERE (a = 1 OR b = 0 OR id > 2) AND NOT (a IS NULL AND b = 1)";
    let bound = support::bind(&catalog, "postgres", support::DEFAULT_PATH, sql).unwrap();
    let (error, charges) = lower_until(&catalog, &bound, usize::MAX, false);
    assert_eq!(error, None);
    assert!(charges > 40, "{charges} charges");
    for at in 0..charges {
        let (error, _) = lower_until(&catalog, &bound, at, false);
        let error = error.unwrap_or_else(|| panic!("charge {at} of {charges} was not missed"));
        assert_eq!(error.parts().sqlstate, "53200");
    }
}

/// The walk's lists are charged: a statement that is refused at its first leaf has no program
/// yet, and what was charged by then is what there was left to do.
#[test]
fn what_is_left_to_do_is_charged() {
    let deep = format!("SELECT greatest(a, b){} FROM z", " + a".repeat(9_000));
    let wide = format!(
        "SELECT a = greatest(a, b){} FROM z",
        " AND a = 1".repeat(4_500)
    );
    for sql in [deep, wide] {
        support::on_stack(64 << 20, move || {
            let catalog = catalog();
            let path = support::DEFAULT_PATH;
            let bound = support::bind(&catalog, "postgres", path, &sql).unwrap();
            let (cx, account) = context(64 << 20, 1);
            let refused = plan(&catalog, &bound, &cx, true).err().unwrap();
            assert_eq!(refused.parts().sqlstate, "0A000");
            // Of the AND the tasks alone are 983,184.
            assert!(account.peak() > 1_000_000, "{} bytes", account.peak());
            assert_eq!(account.used(), 0);
        });
    }
}
