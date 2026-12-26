//! How whole statements are compared with PG 17.11 (card C-3-0): the table `z`, the functions that
//! tell of their calls, what a recording of the pinned image holds, and [`check`]. A card that
//! brings statements has a file of them, its recording, and a test that hands both to [`check`]
//! with the ways it runs a statement.
#![allow(dead_code, reason = "each test file uses a part of it")]

use std::cell::RefCell;
use std::sync::Arc;

use nucleus_exec::functions::{Call, Function, Stop, Volatility};
use nucleus_exec::memory::{Account, Capped};
use nucleus_exec::{Batch, Context, ExecError, Kind, Vector};
use nucleus_exec_testkit::table::{MemStorage, Table};
use nucleus_exec_testkit::values::{Got, Value, context, read, text};
use nucleus_sql::{BindInput, BoundStatement};

use crate::support::{DEFAULT_PATH, MemCatalog};

thread_local!(static CALLS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) });

/// The calls since they were last asked for.
pub fn calls() -> Vec<String> {
    CALLS.take()
}

/// Put calls back, for [`answer`].
pub fn called(calls: Vec<String>) {
    CALLS.set(calls);
}

/// `e`, `es` and `eb`: RAISE NOTICE '% %', t, x; RETURN x.
fn traced(call: &mut Call<'_>) -> Result<(), Stop> {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = match text(&call.args[1], row).as_str() {
            "NULL" => "<NULL>".to_owned(),
            value => value.to_owned(),
        };
        CALLS.with_borrow_mut(|calls| calls.push(format!("{} {value}", text(&call.args[0], row))));
        call.out.copy(row, &call.args[1], row)?;
    }
    Ok(())
}

static TRACED: [Function; 3] = [
    Function::nullable(90_001, "e", 2, traced).with(Volatility::Volatile),
    Function::strict(90_002, "es", 2, traced).with(Volatility::Volatile),
    Function::nullable(90_003, "eb", 2, traced).with(Volatility::Volatile),
];

/// `e`, `es`, `eb` and the product's functions.
pub fn function(oid: u32) -> Option<&'static Function> {
    TRACED
        .iter()
        .find(|f| f.oid == oid)
        .or_else(|| nucleus_exec::functions::function(oid))
}

const Z: [(i32, Option<i32>, i32, &str); 5] = [
    (1, Some(1), 1, "1"),
    (2, Some(1), 0, "x"),
    (3, Some(0), 1, "3"),
    (4, None, 0, "4"),
    (5, Some(0), 0, "y"),
];

/// The table `z(id, a, b, s)` and the three functions.
pub fn catalog() -> MemCatalog {
    let mut catalog = MemCatalog::new();
    catalog.add_table("z", &[("id", 23), ("a", 23), ("b", 23), ("s", 25)]);
    catalog.add_function(90_001, "e", &[25, 23], 23);
    catalog.add_function(90_002, "es", &[25, 23], 23);
    catalog.add_function(90_003, "eb", &[25, 16], 16);
    catalog
}

/// Rows that are not visible lie between `z`'s: each would raise in most statements.
pub fn storage(relation: u64, hidden: usize) -> MemStorage {
    let int = |value: Option<i32>| value.map_or(Value::Null, Value::Int);
    let row = |(id, a, b, s): &(i32, Option<i32>, i32, &'static str)| {
        vec![Value::Int(*id), int(*a), Value::Int(*b), Value::Text(s)]
    };
    let table = Table {
        kinds: vec![Kind::Int4, Kind::Int4, Kind::Int4, Kind::Bytes],
        rows: Z.iter().map(row).collect(),
        hidden: (hidden > 0).then(|| (row(&(0, Some(0), 0, "poison")), hidden)),
        broken: false,
    };
    MemStorage {
        tables: [(relation, table)].into(),
    }
}

/// Rows as values.
pub type Rows = Vec<Vec<Got>>;

fn kind(oid: u32) -> Kind {
    match oid {
        16 => Kind::Bool,
        20 => Kind::Int8,
        23 => Kind::Int4,
        // An `unknown` literal is text.
        25 | 705 => Kind::Bytes,
        other => panic!("no recorded values of the type with OID {other}"),
    }
}

/// The rows that `psql -At` printed as these lines. A text that holds a `|` or is `NULL`
/// cannot be told from other rows in them; read so, it differs from what it was.
pub fn values_of(types: &[u32], lines: &[impl AsRef<str>]) -> Rows {
    let (_, account) = context(1 << 20, 1);
    let account: Arc<dyn Account> = account;
    let value = |(oid, text): (&u32, &str)| {
        let kind = kind(*oid);
        let mut cell = Vector::new(kind, 1, &account).unwrap();
        match (kind, text) {
            (_, "NULL") => cell.set_null(0, true).unwrap(),
            (Kind::Bool, "t" | "f") => cell.cells_mut::<bool>().unwrap()[0] = text == "t",
            (Kind::Int4, _) => cell.cells_mut::<i32>().unwrap()[0] = text.parse().unwrap(),
            (Kind::Int8, _) => cell.cells_mut::<i64>().unwrap()[0] = text.parse().unwrap(),
            (Kind::Bytes, _) => cell.set_bytes(0, text.as_bytes()).unwrap(),
            _ => panic!("{text} as a {kind:?}"),
        }
        read(&cell, 0)
    };
    let row = |line: &str| {
        let texts: Vec<&str> = line.split('|').collect();
        assert_eq!(texts.len(), types.len(), "the columns of {line}");
        types.iter().zip(texts).map(value).collect()
    };
    lines.iter().map(|line| row(line.as_ref())).collect()
}

/// Every row that `next` gives and the error it ends with.
pub fn drain(
    cx: &Context,
    mut next: impl FnMut() -> Result<Option<Batch>, ExecError>,
) -> (Rows, Option<ExecError>) {
    let mut rows = Vec::new();
    loop {
        match next() {
            Ok(None) => return (rows, None),
            Err(error) => return (rows, Some(error)),
            Ok(Some(batch)) => {
                assert!(batch.count() <= cx.batch_rows && !batch.is_empty());
                rows.extend(batch.rows().map(|row| {
                    let columns = batch.columns().iter();
                    columns.map(|c| read(c, usize::from(row))).collect()
                }));
            }
        }
    }
}

/// What a statement gives: the calls of `e`, `es` and `eb`, the rows, and the error.
pub type Answer = (Vec<String>, Rows, String);

/// The answer of a run that has ended, and has given all its memory back.
pub fn answer(account: &Capped, (rows, error): (Rows, Option<ExecError>)) -> Answer {
    let error = error.map_or(String::new(), |error| {
        let parts = error.parts();
        format!("{}: {}", parts.sqlstate, parts.message)
    });
    // An error holds the charge of its text, so it goes first.
    assert_eq!(account.used(), 0);
    (CALLS.take(), rows, error)
}

/// A statement of a recording and what 17.11 answered.
#[derive(Debug, Clone, Default)]
pub struct Asked<'a> {
    /// The statement: a SELECT, or what was prepared.
    pub sql: &'a str,
    /// The values of `$1`, `$2`, …, each an int4.
    pub parameters: Vec<Option<i32>>,
    /// The line that was run, when it is not `sql`.
    pub line: &'a str,
    calls: Vec<String>,
    rows: Vec<String>,
    error: String,
}

impl Asked<'_> {
    /// What 17.11 answered: the calls, the rows as `psql` printed them, and the error.
    pub fn answer(&self) -> (Vec<String>, Vec<String>, String) {
        (self.calls.clone(), self.rows.clone(), self.error.clone())
    }
}

/// `EXECUTE name(1, NULL)`: the name and the values.
fn execute(line: &str) -> Option<(&str, Vec<Option<i32>>)> {
    let line = line.strip_prefix("EXECUTE ")?.strip_suffix(");")?;
    let (name, values) = line.split_once('(')?;
    let value = |text: &str| match text {
        "NULL" => None,
        number => Some(number.parse().unwrap()),
    };
    Some((name, values.split(", ").map(value).collect()))
}

/// The recording: each statement as `psql -e` echoes it, and what came of it. What is neither
/// is no recording that can be compared: a statement that this does not know would be read as
/// a row of the one before it, or be missed.
///
/// A line is a SELECT, or an EXECUTE of what a line before it prepared as
/// `PREPARE name(int, …) AS …;`.
pub fn recording(text: &str) -> Vec<Asked<'_>> {
    let mut all: Vec<Asked<'_>> = Vec::new();
    let mut prepared: Vec<(&str, &str)> = Vec::new();
    let mut lines = text.lines().peekable();
    while let Some(line) = lines.next() {
        if let Some(statement) = line.strip_prefix("PREPARE ") {
            let (name, sql) = statement.split_once(") AS ").expect("PREPARE name(…) AS");
            let name = name.split_once('(').expect("the parameters' types").0;
            assert!(sql.ends_with(';'), "not on a line of its own: {line}");
            assert_eq!(lines.next(), Some("PREPARE"), "{line}");
            prepared.push((name, sql));
        } else if let Some((name, parameters)) = execute(line) {
            let found = prepared.iter().find(|(of, _)| *of == name);
            all.push(Asked {
                sql: found.expect("a statement that was prepared").1,
                parameters,
                line,
                ..Asked::default()
            });
        } else if line.starts_with("SELECT ") || (!all.is_empty() && line.ends_with(';')) {
            assert!(
                line.starts_with("SELECT ") && line.ends_with(';'),
                "no SELECT on a line of its own: {line}"
            );
            all.push(Asked {
                sql: line,
                ..Asked::default()
            });
        } else if let Some(asked) = all.last_mut() {
            if let Some((_, call)) = line.split_once("NOTICE:  00000: ") {
                asked.calls.push(call.to_owned());
            } else if let Some((_, message)) = line.split_once("ERROR:  ") {
                message.clone_into(&mut asked.error);
            } else if !["LOCATION:  ", "CONTEXT:  "]
                .iter()
                .any(|head| line.starts_with(head))
            {
                assert!(
                    !line.starts_with("psql:"),
                    "neither a call nor an error: {line}"
                );
                asked.rows.push(line.to_owned());
            }
        } else {
            let setup = ["Null display is ", "CREATE ", "INSERT ", "VACUUM", "SET"];
            assert!(
                setup.iter().any(|head| line.starts_with(head)),
                "before the first statement: {line}"
            );
        }
    }
    all
}

/// One way to run a statement, by its name, with batches of so many rows, in so many bytes, with
/// so many rows that are not visible before each that is.
pub type Way = (String, Box<dyn Fn(usize, usize, usize) -> Answer>);

/// Bind a statement whose parameters are int4.
pub fn bind(catalog: &MemCatalog, sql: &str, parameters: usize) -> BoundStatement {
    let input = BindInput {
        role: "postgres",
        database: "postgres",
        search_path: DEFAULT_PATH,
        catalog,
        param_types: &vec![23; parameters],
    };
    let bound = nucleus_sql::parse(sql).and_then(|parsed| parsed.bind(0, &input));
    bound.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

/// Every statement of a recording, by each way that `ways` gives, at every batch size, with rows
/// that are not visible and without, and by the first way with less and less memory: how many
/// there are, and what differs.
pub fn check(
    recorded: &str,
    ways: &dyn Fn(&Asked<'_>, BoundStatement) -> Vec<Way>,
) -> (usize, Vec<String>) {
    check_by(recorded, ways, &|answer| answer)
}

/// [`check`] for statements whose rows 17.11 gives in no order that it promises, as those of a
/// join: the calls and the rows may stand in any.
pub fn check_in_any_order(
    recorded: &str,
    ways: &dyn Fn(&Asked<'_>, BoundStatement) -> Vec<Way>,
) -> (usize, Vec<String>) {
    check_by(recorded, ways, &|(mut calls, mut rows, error)| {
        calls.sort_unstable();
        rows.sort_by_cached_key(|row| format!("{row:?}"));
        (calls, rows, error)
    })
}

fn check_by(
    recorded: &str,
    ways: &dyn Fn(&Asked<'_>, BoundStatement) -> Vec<Way>,
    order: &dyn Fn(Answer) -> Answer,
) -> (usize, Vec<String>) {
    let catalog = catalog();
    let statements = recording(recorded);
    let mut differ = Vec::new();
    for asked in &statements {
        let (sql, line) = (asked.sql, asked.line);
        let bound = bind(&catalog, sql, asked.parameters.len());
        assert!(
            asked.rows.is_empty() || asked.error.is_empty(),
            "{sql}: rows and an error"
        );
        let types: Vec<u32> = bound
            .outputs
            .iter()
            .map(|output| output.r#type.oid)
            .collect();
        let wanted = order((
            asked.calls.clone(),
            values_of(&types, &asked.rows),
            asked.error.clone(),
        ));
        let ways = ways(asked, bound);
        let sizes = [(1, 0), (2, 1), (3, 0), (1024, 0), (1024, 5)];
        for ((name, run), (size, hidden)) in ways.iter().flat_map(|way| sizes.map(|s| (way, s))) {
            // `psql` shows no row of a statement that failed.
            let (calls, rows, error) = order(run(size, 1 << 20, hidden));
            let rows = if error.is_empty() { rows } else { Vec::new() };
            let got = (calls, rows, error);
            if got != wanted {
                differ.push(format!(
                    "{sql} {line} in {name}, batches of {size}, {hidden} hidden\n  17.11 {wanted:?}\n  here  {got:?}"
                ));
            }
        }
        for cap in (4..13).map(|n| 1 << n) {
            let (_, rows, error) = order(ways[0].1(1024, cap, 1));
            let refused = error == "53200: out of memory";
            if !refused && (error != wanted.2 || (error.is_empty() && rows != wanted.1)) {
                differ.push(format!(
                    "{sql} {line} in {cap} bytes\n  17.11 {wanted:?}\n  here  {rows:?} {error}"
                ));
            }
        }
    }
    (statements.len(), differ)
}

/// The recording `out` answers the statements of `sql`, all and no other, and there are `count`.
pub fn is_of(out: &str, sql: &str, count: usize) {
    let asked: Vec<&str> = sql
        .lines()
        .filter(|line| line.starts_with("SELECT ") || line.starts_with("EXECUTE "))
        .collect();
    let recorded = recording(out);
    let recorded: Vec<&str> = recorded
        .iter()
        .map(|asked| {
            if asked.line.is_empty() {
                asked.sql
            } else {
                asked.line
            }
        })
        .collect();
    assert_eq!(asked, recorded, "the recording is not of this file");
    assert_eq!(count, asked.len());
}

/// The recording that the environment names, outside the repository: how a generated set is
/// compared. It is written so that no planner changes it. Whoever gives one says how many
/// statements it has: one cut short would agree as well.
pub fn another(ways: &dyn Fn(&Asked<'_>, BoundStatement) -> Vec<Way>) {
    if let Ok(path) = std::env::var("NUCLEUS_EXEC_RECORDING") {
        let (count, differ) = check(&std::fs::read_to_string(path).unwrap(), ways);
        println!("{count} statements, {} differences", differ.len());
        let wanted = std::env::var("NUCLEUS_EXEC_STATEMENTS").expect("NUCLEUS_EXEC_STATEMENTS");
        assert_eq!(count.to_string(), wanted, "statements in the recording");
        assert!(differ.is_empty(), "{}", differ.join("\n"));
    }
}
