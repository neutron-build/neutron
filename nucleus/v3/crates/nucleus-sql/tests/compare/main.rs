//! The comparison with PostgreSQL 17.11 (card G3-0; PLAN-v3 §7.7.6 (d)): G3's first form.
//!
//! - `cargo test -p nucleus-sql --test compare` runs every statement of `recorded/` here and
//!   compares it with what 17.11 answered: no PostgreSQL is needed.
//! - With `NUCLEUS_COMPARE_PG` naming `pg17.sh`, `live` makes new statements from a seed, asks
//!   17.11 as well, and makes each difference small. `NUCLEUS_COMPARE_SEED` is the seed,
//!   `NUCLEUS_COMPARE_WORLDS` how many sets of tables, `NUCLEUS_COMPARE_EACH` how many statements
//!   each has, and `NUCLEUS_COMPARE_OUT` the recording to write. The first set begins with a
//!   statement for each form, and each function with every pair of its values.
//!
//! What compares: values, NULLs, the columns' names and types, SQLSTATE and message, the order of
//! the rows where it is fixed, the table after a write; and that batches of 1, 3 and 1024 rows,
//! rows that are not visible, and little memory change nothing (`engine.rs`). It counts towards
//! no phase criterion (PLAN-v3 §8), for the tables are the double's.
//!
//! **What a card does that makes the engine run more** (a function, a form, a join, a clause):
//! 1. A new type, form, shape or clause gets its line in `grammar.rs`; a function needs none.
//! 2. A difference that it ends loses its line in `intended.rs`.
//! 3. `what_the_engine_has_is_recorded` now fails and names what no recording has enough of.
//! 4. Record it: `NUCLEUS_COMPARE_WORLDS=2 NUCLEUS_COMPARE_EACH=60
//!    NUCLEUS_COMPARE_OUT=…/recorded/<card>.txt`, which asks for what the other files lack.
//! 5. Commit that one file, named after the card, and change no other: each card has its own.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "../support/mod.rs"]
mod support;

mod case;
mod engine;
mod grammar;
mod intended;
mod planted;
mod postgres;
mod recording;
mod reduce;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use nucleus_exec::aggregates::aggregates;
use nucleus_exec::functions::{Volatility, families};

use case::{Asked, Case, Statement, quoted, string};
use engine::{Answer, Count, Engine, Fault, counts, plant};
use grammar::{CLAUSES, FIXED, FORMS, Generator, Grammar, Had, SHAPES, WRONG, World};
use intended::{INTENDED, When};
use postgres::Postgres;
use recording::{Recorded, Verdict, end, judge, read, write};
use reduce::{Differing, recorded, reduce, way};

type Worlds = Vec<(World, Vec<Recorded>)>;

/// The binder's contract asks for this much in a debug build.
const STACK: usize = 32 << 20;

/// What came of a set of statements.
#[derive(Debug, Default)]
struct Outcome {
    statements: usize,
    /// By line of the list.
    meant: BTreeMap<&'static str, usize>,
    /// Those that showed a row here, and those that gave an error.
    rows: usize,
    errors: BTreeMap<String, usize>,
    functions: BTreeMap<u32, Count>,
    /// The forms of the statements that showed a row here, and those of all.
    shown: BTreeMap<String, usize>,
    written: BTreeSet<String>,
    differ: Vec<(usize, usize, Result<Answer, String>)>,
    /// The statements that differ by a line of the list, and the line.
    lines: Vec<(usize, usize, usize)>,
}

impl Outcome {
    fn add(&mut self, other: Outcome) {
        self.statements += other.statements;
        self.rows += other.rows;
        other
            .meant
            .into_iter()
            .for_each(|(k, n)| *self.meant.entry(k).or_default() += n);
        other
            .errors
            .into_iter()
            .for_each(|(k, n)| *self.errors.entry(k).or_default() += n);
        other
            .shown
            .into_iter()
            .for_each(|(k, n)| *self.shown.entry(k).or_default() += n);
        self.written.extend(other.written);
        self.differ.extend(other.differ);
        self.lines.extend(other.lines);
        for (oid, count) in other.functions {
            let all = self.functions.entry(oid).or_default();
            all.name = count.name;
            all.calls += count.calls;
            all.rows += count.rows;
            count
                .raised
                .into_iter()
                .for_each(|(k, n)| *all.raised.entry(k).or_default() += n);
        }
    }
}

/// Do `work` for each number below `count` on four threads.
fn each<T: Send>(count: usize, work: impl Fn(usize) -> Option<T> + Sync) -> Vec<T> {
    let next = AtomicUsize::new(0);
    let worker = || {
        let mut done = Vec::new();
        while let Some(n) = Some(next.fetch_add(1, Ordering::Relaxed)).filter(|n| *n < count) {
            done.extend(work(n).map(|one| (n, one)));
        }
        done
    };
    std::thread::scope(|scope| {
        let start = |_| {
            std::thread::Builder::new()
                .stack_size(STACK)
                .spawn_scoped(scope, worker)
        };
        let threads: Vec<_> = (0..4).map(start).collect();
        let done = threads.into_iter().map(|thread| thread.unwrap().join());
        let mut all: Vec<(usize, T)> = done.flat_map(|done| done.expect("a worker")).collect();
        all.sort_by_key(|(n, _)| *n);
        all.into_iter().map(|(_, one)| one).collect()
    })
}

/// Run them all and compare; with a fault planted, only until one differs.
///
/// `known`: the answers are recorded, so a statement whose answer was the same then must have the
/// same now: a function that is lost is no function that waits.
fn compare(worlds: &Worlds, known: bool, fault: Option<Fault>) -> Outcome {
    let found = AtomicBool::new(false);
    let one = |n: usize| {
        plant(None);
        let (world, all) = &worlds[n];
        let engine = Engine::new(world);
        counts();
        plant(fault);
        let mut outcome = Outcome::default();
        for (at, recorded) in all.iter().enumerate() {
            if fault.is_some() && found.load(Ordering::Relaxed) {
                break;
            }
            let ours = engine.ask(&recorded.case);
            outcome.statements += 1;
            outcome.written.extend(recorded.case.tags.iter().cloned());
            match judge(recorded, &ours) {
                Verdict::Same => {}
                Verdict::Meant(line) if !known || recorded.meant.is_some() => {
                    *outcome.meant.entry(INTENDED[line].name).or_default() += 1;
                    outcome.lines.push((n, at, line));
                }
                _ => {
                    found.store(true, Ordering::Relaxed);
                    outcome.differ.push((n, at, ours.clone()));
                }
            }
            // One that was refused as it was recorded may run by now. It does not count: what
            // begins to run brings a recording of its own.
            let ran = recorded
                .meant
                .as_deref()
                .is_none_or(|line| line == "as written");
            if ran && ours.as_ref().is_ok_and(Answer::shows) {
                outcome.rows += 1;
                for tag in &recorded.case.tags {
                    *outcome.shown.entry(tag.clone()).or_default() += 1;
                }
            }
            if let Some((code, _)) = ours.ok().and_then(|ours| ours.error) {
                *outcome.errors.entry(code).or_default() += 1;
            }
        }
        plant(None);
        outcome.functions = counts();
        Some(outcome)
    };
    let mut all = Outcome::default();
    each(worlds.len(), one)
        .into_iter()
        .for_each(|outcome| all.add(outcome));
    all
}

/// The folder of the recordings.
fn folder() -> String {
    // As `cargo test` says it now: the binary may have been built elsewhere.
    let root = std::env::var("CARGO_MANIFEST_DIR");
    let root = root.unwrap_or_else(|_| env!("CARGO_MANIFEST_DIR").to_owned());
    root + "/tests/compare/recorded"
}

/// Every recording, in the order of the files' names.
fn recordings() -> &'static Worlds {
    static ALL: OnceLock<Worlds> = OnceLock::new();
    ALL.get_or_init(|| {
        let files = std::fs::read_dir(folder())
            .unwrap()
            .map(|file| file.unwrap().path());
        let mut files: Vec<_> = files.collect();
        files.extend(std::env::var_os("NUCLEUS_COMPARE_RECORDING").map(Into::into));
        files.sort();
        files
            .iter()
            .flat_map(|file| read(&std::fs::read_to_string(file).unwrap()))
            .collect()
    })
}

fn compared() -> &'static Outcome {
    static ALL: OnceLock<Outcome> = OnceLock::new();
    ALL.get_or_init(|| compare(recordings(), true, None))
}

fn grammar() -> &'static Grammar {
    static ALL: OnceLock<Grammar> = OnceLock::new();
    ALL.get_or_init(|| {
        let made = each(1, |_| Some(Grammar::new(&Engine::new(&World(Vec::new())))));
        made.into_iter().next().unwrap()
    })
}

/// What the engine runs today, and what these recordings have of it.
fn had(shown: BTreeMap<String, usize>, written: BTreeSet<String>) -> Had {
    let wanted = each(1, |_| Some(grammar().wanted())).remove(0);
    Had {
        wanted,
        shown,
        written,
    }
}

/// A difference as a person repeats it.
fn told(world: &World, recorded: &Recorded, ours: &Result<Answer, String>) -> String {
    let mut out = String::new();
    let sql = &recorded.case.plain.sql;
    let read = |name: &str| sql.contains(name) || recorded.case.after.as_deref() == Some(name);
    for table in world.0.iter().filter(|table| read(&table.name)) {
        let column = |(name, ty): &(String, u32)| {
            let ty = nucleus_sql::types::format_type(nucleus_sql::PgType::bare(*ty));
            format!("{} {ty}", quoted(name))
        };
        let columns: Vec<String> = table.columns.iter().map(column).collect();
        let _ = writeln!(
            out,
            "  CREATE TABLE {} ({});",
            table.name,
            columns.join(", ")
        );
        for row in table.rows.iter().take(12) {
            let cell = |cell: &case::Text| cell.as_deref().map_or("NULL".to_owned(), string);
            let cells: Vec<String> = row.iter().map(cell).collect();
            let _ = writeln!(
                out,
                "  INSERT INTO {} VALUES ({});",
                table.name,
                cells.join(", ")
            );
        }
    }
    let _ = writeln!(out, "  {sql};  -- {:?}", recorded.case.plain.params);
    let _ = writeln!(out, "    17.11  {:?}", recorded.plain);
    if recorded.fenced != recorded.plain {
        let _ = writeln!(out, "    fenced {:?}", recorded.fenced);
    }
    let _ = writeln!(out, "    here   {ours:?}");
    out
}

fn summary(outcome: &Outcome) -> String {
    let mut out = String::new();
    let (all, rows) = (outcome.statements, outcome.rows);
    let _ = writeln!(
        out,
        "{all} statements: {rows} show a row, errors {:?}",
        outcome.errors
    );
    let _ = writeln!(
        out,
        "{} differences; meant {:?}",
        outcome.differ.len(),
        outcome.meant
    );
    for count in outcome.functions.values() {
        let Count {
            name,
            calls,
            rows,
            raised,
        } = count;
        let _ = writeln!(
            out,
            "function {name}: {calls} calls, {rows} rows, raised {raised:?}"
        );
    }
    for (tag, count) in &outcome.shown {
        let _ = writeln!(out, "form {tag}: in {count} statements that show a row");
    }
    let never = outcome
        .written
        .iter()
        .filter(|tag| !outcome.shown.contains_key(*tag));
    let _ = writeln!(
        out,
        "written and never with a row: {:?}",
        never.collect::<Vec<_>>()
    );
    out
}

#[test]
fn the_recorded_answers() {
    let (all, worlds) = (compared(), recordings());
    println!("{}", summary(all));
    let differ = all.differ.iter().take(20).map(|(world, at, ours)| {
        let (world, all) = &worlds[*world];
        told(world, &all[*at], ours)
    });
    let differ: Vec<String> = differ.collect();
    assert!(
        differ.is_empty(),
        "{} differences\n{}",
        all.differ.len(),
        differ.join("\n")
    );
    assert!(all.statements > 1500, "{} statements", all.statements);
    // Errors and empty answers hide what is wrong with the values.
    assert!(
        all.rows * 3 > all.statements,
        "{} of {} show a row",
        all.rows,
        all.statements
    );
}

/// Every function that the engine has was called; every form, shape and clause that it runs shows
/// a row in enough statements, and what it does not run is written; and each statement that must
/// fail is there. So a card that makes one of them run brings a recording.
#[test]
fn what_the_engine_has_is_recorded() {
    let all = compared();
    let missing: Vec<&str> = families()
        .flatten()
        .filter(|f| f.volatility != Volatility::Volatile && !all.functions.contains_key(&f.oid))
        .map(|f| f.name)
        .collect();
    assert!(
        missing.is_empty(),
        "never called: {missing:?}; make a recording (see the head of this file)"
    );
    let grammar = grammar();
    println!("types {:?}", grammar.types);
    println!(
        "in the catalog and without a kernel: {}",
        grammar.without_kernel.len()
    );
    // An aggregate that no statement comes to today is demanded as soon as its type has a literal.
    let comes = |oid: u32| grammar.aggregates.values().any(|of| of.0 == oid);
    let never = aggregates().filter(|of| !comes(of.oid));
    let never: Vec<u32> = never.map(|of| of.oid).collect();
    println!("aggregates of types without a value: {never:?}");
    let least = [
        2100, 2101, 2107, 2108, 2115, 2116, 2129, 2130, 2131, 2132, 2145, 2146, 2147, 2517, 2518,
        2519, 2803,
    ];
    for oid in least {
        assert!(comes(oid), "no statement has the aggregate {oid}");
    }
    let had = had(all.shown.clone(), all.written.clone());
    let few = |(tag, least): (&String, &usize)| {
        let shown = all.shown.get(tag).unwrap_or(&0);
        had.lacks(tag).then(|| format!("{tag}: {shown} of {least}"))
    };
    let few: Vec<String> = had.wanted.iter().filter_map(few).collect();
    assert!(
        few.is_empty(),
        "the engine runs these, and too few recorded statements with them show a row: {few:#?}; \
         make a recording of your card (see the head of this file)"
    );
    let forms = FORMS.iter().map(|(_, text, _)| (*text).to_owned());
    let shapes = SHAPES.iter().map(|(tag, ..)| (*tag).to_owned());
    let wrong = WRONG.iter().map(|(tag, ..)| format!("wrong: {tag}"));
    let others = CLAUSES
        .iter()
        .chain(FIXED)
        .map(|(tag, _)| (*tag).to_owned());
    let missing: Vec<String> = forms
        .chain(shapes)
        .chain(grammar.aggregates.keys().cloned())
        .chain(wrong)
        .chain(others)
        .filter(|tag| !all.written.contains(tag))
        .collect();
    assert!(missing.is_empty(), "in no recording: {missing:?}");
}

/// Each line of the list is still needed.
#[test]
fn nothing_here_is_out_of_date() {
    let unused: Vec<&str> = INTENDED
        .iter()
        .map(|line| line.name)
        .filter(|name| !compared().meant.contains_key(name))
        .collect();
    assert!(
        unused.is_empty(),
        "no recorded statement needs {unused:?} of intended.rs"
    );
    assert!(INTENDED.iter().all(|line| !line.reason.is_empty()));
}

/// The comparison sees what is wrong: each planted fault is found by the recordings.
#[test]
fn planted_faults_are_found() {
    for (name, fault) in planted::FAULTS {
        let found = compare(recordings(), true, Some(*fault));
        assert!(!found.differ.is_empty(), "not found: {name}");
        println!("{name}: found within {} statements", found.statements);
    }
}

#[test]
fn a_recording_is_read_as_it_is_written() {
    for file in std::fs::read_dir(folder()).unwrap() {
        let text = std::fs::read_to_string(file.unwrap().path()).unwrap();
        let head = text
            .lines()
            .next()
            .unwrap()
            .trim_start_matches("# ")
            .to_owned();
        assert!(write(&head, &read(&text)) == text);
    }
    let fails = |text: &str| std::panic::catch_unwind(|| read(text)).is_err();
    let whole = |text: &str, statements| text.to_owned() + &end(text, statements);
    let one = "W\nQ\tSELECT 1\t-\t\\N\t\nC\ta\tinteger\nr\t1\n";
    assert!(!fails(&whole(one, 1)));
    assert!(fails(&whole(one, 2)));
    for broken in ["W\nX\t1\n", "W\nQ\tSELECT 1\t-\t\\N\t\nr\t\\x\n"] {
        assert!(
            fails(&whole(broken, broken.matches('Q').count())),
            "{broken}"
        );
    }
}

/// A recording that lost its end, or whose text was changed anywhere, is noticed.
#[test]
fn a_recording_that_was_changed_is_none() {
    let cases = ["SELECT 1", "SELECT 2"].map(|sql| {
        let asked = Asked {
            sql: sql.to_owned(),
            params: Vec::new(),
        };
        let columns = vec![("?column?".to_owned(), "integer".to_owned())];
        let answer = Answer {
            columns,
            rows: vec![vec![Some(sql[7..].to_owned())]],
            ..Answer::default()
        };
        Recorded {
            case: Case {
                plain: asked.clone(),
                fenced: asked,
                ordered: true,
                after: None,
                tags: vec!["no FROM".to_owned()],
            },
            plain: answer.clone(),
            fenced: answer,
            meant: Some("ANY".to_owned()),
        }
    });
    let text = write("PostgreSQL 17.11", &[(World(Vec::new()), cases.to_vec())]);
    let fails = |text: &str| std::panic::catch_unwind(|| read(text)).is_err();
    assert!(!fails(&text));
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    for count in 0..lines.len() {
        assert!(fails(&lines[..count].concat()), "{count} lines were enough");
        let without = [&lines[..count], &lines[count + 1..]].concat().concat();
        assert!(fails(&without), "without {}", lines[count]);
    }
    for (from, to) in [
        ("# PostgreSQL 17.11", "# PostgreSQL 17.10"),
        ("M\tANY", "M\tWITH"),
        ("r\t2", "r\t3"),
        ("Z\t2", "Z\t1"),
    ] {
        assert!(text.contains(from));
        assert!(fails(&text.replacen(from, to, 1)), "{from} as {to}");
    }
}

/// A refusal by name is meant for a statement that has what is named, and for no other; and the
/// rows of a shape with an ORDER BY compare in their order.
#[test]
fn a_line_excuses_only_what_it_names() {
    let of = |sql: &str, tag: &str, ordered| {
        let asked = Asked {
            sql: sql.to_owned(),
            params: Vec::new(),
        };
        let rows = ["1", "2"].map(|n| vec![Some(n.to_owned())]);
        let answer = Answer {
            columns: vec![("a".to_owned(), "integer".to_owned())],
            rows: rows.to_vec(),
            ..Answer::default()
        };
        Recorded {
            case: Case {
                plain: asked.clone(),
                fenced: asked,
                ordered,
                after: None,
                tags: vec![tag.to_owned()],
            },
            plain: answer.clone(),
            fenced: answer,
            meant: None,
        }
    };
    let error = |code: &str, message: &str| {
        Ok(Answer {
            error: Some((code.to_owned(), message.to_owned())),
            ..Answer::default()
        })
    };
    let four = "SELECT a, b, id, s FROM g1 WHERE (s IS DISTINCT FROM s)";
    let case = "SELECT CASE a WHEN 1 THEN 2 WHEN b THEN 3 ELSE 4 END FROM (SELECT * FROM g1) v";
    let insert = "INSERT INTO g1 SELECT * FROM g2";
    for line in INTENDED {
        let When::Refuses(code, message, _) = line.when else {
            continue;
        };
        let writes = line.name == "writes";
        for sql in [four, case, insert]
            .into_iter()
            .filter(|sql| !writes || *sql != insert)
        {
            let told = judge(&of(sql, "FROM table", true), &error(code, message));
            assert_eq!(told, Verdict::Differs, "{}: {sql}", line.name);
        }
    }
    let join = of("SELECT 1 FROM g1, g2 WHERE true", "cross join", false);
    let without = "not supported yet: a join without an equality of its two sides";
    let told = judge(&join, &error("0A000", without));
    assert!(matches!(told, Verdict::Meant(n) if INTENDED[n].name == "a join"));
    // The rows of a join come in any order, and so do their errors; no answer is one of them.
    let raised = [
        error("22003", "a"),
        error("22012", "b"),
        error("42883", "c"),
    ];
    for (sql, one, other, meant) in [
        ("SELECT 1 FROM g1 JOIN g2 ON g1.a = g2.a", 0, Some(1), true),
        ("SELECT 1 FROM g1 JOIN g2 ON g1.a = g2.a", 0, None, false),
        ("SELECT 1 FROM g1 JOIN g2 ON g1.a = g2.a", 0, Some(2), false),
        ("SELECT max(a) FROM g1 GROUP BY b", 0, Some(1), true),
        ("SELECT max(a) FROM g1 GROUP BY b", 0, None, false),
        ("SELECT max(a) FROM g1 GROUP BY b", 0, Some(2), false),
        ("SELECT max(a) FROM g1", 0, Some(1), false),
        ("SELECT 1 FROM g1", 0, Some(1), false),
    ] {
        let case = of(sql, "", false);
        let answer =
            |at: Option<usize>| at.map_or(Ok(case.fenced.clone()), |at| raised[at].clone());
        for (theirs, ours) in [(Some(one), other), (other, Some(one))] {
            // It is the fenced statement's error that counts: the other may be the planner's.
            for plain in [theirs, None] {
                let mut asked = case.clone();
                asked.plain = answer(plain).unwrap();
                asked.fenced = answer(theirs).unwrap();
                let told = judge(&asked, &answer(ours));
                let meant = meant || ours.is_none() && plain.is_none();
                assert_eq!(told != Verdict::Differs, meant, "{sql} {told:?}");
            }
        }
    }
    // A function without a kernel, and `SELECT *` where a table is.
    let text = error("0A000", "not supported yet: the function with OID 999999");
    assert_eq!(
        judge(&of(four, "FROM table", true), &text),
        Verdict::Differs
    );
    let mut star = of("SELECT * FROM g1", "*", false);
    let ours = Ok(star.plain.clone());
    star.plain = error("42601", "syntax error").unwrap();
    star.fenced = star.plain.clone();
    assert_eq!(judge(&star, &ours), Verdict::Differs);
    // The order of the rows.
    let mut turned = of("", "", true).plain;
    turned.rows.reverse();
    let made = each(1, |_| {
        let mut generator = Generator::new(grammar(), 3);
        let world = generator.world(false);
        let shapes = SHAPES
            .iter()
            .map(|shape| generator.shape(shape, &world).case());
        Some(shapes.collect::<Vec<_>>())
    });
    for ((name, _, text), made) in SHAPES.iter().zip(&made[0]) {
        assert_eq!(made.ordered, text.contains("ORDER BY"), "{name}");
        let mut one = of(&made.plain.sql, name, made.ordered);
        one.fenced = Answer::default();
        let same = judge(&one, &Ok(turned.clone())) == Verdict::Same;
        assert_eq!(same, !made.ordered, "{name}");
    }
}

/// The same seed makes the same statements.
#[test]
fn a_seed_makes_the_same_statements() {
    let grammar = grammar();
    let made = |_| {
        let mut generator = Generator::new(grammar, 7);
        let world = generator.world(false);
        let engine = Engine::new(&world);
        let cases: Vec<Case> = (0..40).map(|_| generator.next(&engine, &world).1).collect();
        Some((world, cases))
    };
    let both = each(2, made);
    assert_eq!(both[0], both[1]);
}

fn number(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |text| text.parse().unwrap())
}

/// New statements against 17.11 itself.
#[test]
fn live() {
    let Ok(script) = std::env::var("NUCLEUS_COMPARE_PG") else {
        return;
    };
    let seed = number("NUCLEUS_COMPARE_SEED", 1);
    let worlds = number("NUCLEUS_COMPARE_WORLDS", 8);
    let count = number("NUCLEUS_COMPARE_EACH", 250);
    let grammar = grammar();
    // A new recording is of what the others lack.
    let had = if std::env::var_os("NUCLEUS_COMPARE_OUT").is_some() {
        had(compared().shown.clone(), compared().written.clone())
    } else {
        had(BTreeMap::new(), BTreeSet::new())
    };
    let mut postgres = Postgres::start(&script);
    let begun = std::time::Instant::now();
    let version = postgres.version();
    println!("the server is there after {:?}", begun.elapsed());
    assert!(version.starts_with("17.11"), "PostgreSQL {version}");
    let (mut outcome, mut kept, mut differing) = (Outcome::default(), Vec::new(), Vec::new());
    for part in (0..worlds).step_by(16) {
        let size = (worlds - part).min(16);
        let made: Vec<(World, Vec<(Statement, Case)>)> = each(size, |n| {
            let n = part + n;
            let mut generator = Generator::new(grammar, (seed * 100_000 + n) as u64);
            let long = n % 4 == 1;
            let world = generator.world(long);
            let engine = Engine::new(&world);
            let mut all = match n {
                0 => generator.tour(&engine, &world, &had),
                _ if long => generator.long(&world, &had),
                _ => Vec::new(),
            };
            all.extend((0..count).map(|_| generator.next(&engine, &world)));
            Some((world, all))
        });
        let cases = |all: &[(Statement, Case)]| all.iter().map(|(_, case)| case.clone()).collect();
        let asked: Vec<_> = made
            .iter()
            .map(|(world, all)| (world.clone(), cases(all)))
            .collect();
        let answers = postgres.ask(&asked);
        let of = |((world, cases), answers): ((World, Vec<Case>), Vec<_>)| {
            (
                world,
                cases
                    .into_iter()
                    .zip(answers)
                    .map(|(case, both)| recorded(case, both))
                    .collect(),
            )
        };
        let mut all: Worlds = asked.into_iter().zip(answers).map(of).collect();
        let mut done = compare(&all, false, None);
        for (n, at, line) in std::mem::take(&mut done.lines) {
            all[n].1[at].meant = Some(INTENDED[line].name.to_owned());
        }
        for (n, at, ours) in &done.differ {
            let (n, at, ours) = (*n, *at, ours.clone());
            let (statement, world) = (made[n].1[at].0.clone(), all[n].0.clone());
            differing.push(Differing {
                world,
                statement,
                recorded: all[n].1[at].clone(),
                ours,
            });
        }
        outcome.add(done);
        if std::env::var_os("NUCLEUS_COMPARE_OUT").is_some() {
            kept.extend(all);
        }
    }
    println!(
        "seed {seed}, {worlds} worlds, PostgreSQL {version}, {:?}",
        begun.elapsed()
    );
    println!("{}", summary(&outcome));
    if let Ok(out) = std::env::var("NUCLEUS_COMPARE_OUT") {
        let head = format!("PostgreSQL {version}, seed {seed}, {worlds} worlds of {count}");
        std::fs::write(out, write(&head, &kept)).unwrap();
    }
    let found = differing.len();
    // The shortest of each way in which they differ.
    let mut ways: BTreeMap<String, (usize, Differing)> = BTreeMap::new();
    differing.sort_by_key(|one| one.recorded.case.plain.sql.len());
    for one in differing {
        ways.entry(way(&one.recorded, &one.ours))
            .or_insert((0, one))
            .0 += 1;
    }
    for (way, (count, one)) in &ways {
        println!(
            "{count} times {way}\n{}",
            told(&one.world, &one.recorded, &one.ours)
        );
    }
    let differing = ways.into_values().map(|(_, one)| one).take(16).collect();
    let small = std::thread::scope(|scope| {
        let work = || reduce(&mut postgres, differing, 40);
        let thread = std::thread::Builder::new()
            .stack_size(STACK)
            .spawn_scoped(scope, work);
        thread.unwrap().join().unwrap()
    });
    let mut texts: Vec<String> = small
        .iter()
        .map(|d| told(&d.world, &d.recorded, &d.ours))
        .collect();
    texts.dedup();
    assert!(
        found == 0,
        "{found} differences, made small:\n{}",
        texts.join("\n")
    );
}
