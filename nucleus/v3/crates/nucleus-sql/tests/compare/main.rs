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
//! **A card that brings a function, an operator or a cast** has nothing to write: until there is
//! a recording with it `what_the_engine_has_is_recorded` fails. It makes one with
//! `NUCLEUS_COMPARE_WORLDS=1 NUCLEUS_COMPARE_EACH=100 NUCLEUS_COMPARE_OUT=…/recorded/<card>.txt`,
//! which leaves out what the others hold. One that brings a type or a form adds its line in
//! `grammar.rs`. One that ends a difference takes its line from `intended.rs`.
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

use nucleus_exec::functions::families;

use case::{Case, Statement, quoted, string};
use engine::{Answer, Count, Engine, Fault, counts, plant};
use grammar::{FORMS, Generator, Grammar, SHAPES, WRONG, World};
use intended::INTENDED;
use postgres::Postgres;
use recording::{Recorded, Verdict, judge, read, write};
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
    /// Those that gave rows here, and those that gave the same error.
    rows: usize,
    errors: BTreeMap<String, usize>,
    functions: BTreeMap<u32, Count>,
    /// The forms of the statements that gave rows or an error of a value, and those of all.
    ran: BTreeMap<String, usize>,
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
            .ran
            .into_iter()
            .for_each(|(k, n)| *self.ran.entry(k).or_default() += n);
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
            let error = ours.ok().and_then(|ours| ours.error).map(|(code, _)| code);
            // An error of class 22 or a bound of LIMIT is one of a value: the statement ran.
            if error.as_ref().is_none_or(|code| code.starts_with("22")) {
                for tag in &recorded.case.tags {
                    *outcome.ran.entry(tag.clone()).or_default() += 1;
                }
            }
            match error {
                None => outcome.rows += 1,
                Some(code) => *outcome.errors.entry(code).or_default() += 1,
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
        "{all} statements: {rows} with rows, errors {:?}",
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
    for (tag, count) in &outcome.ran {
        let _ = writeln!(out, "form {tag}: in {count} statements that ran");
    }
    let never = outcome
        .written
        .iter()
        .filter(|tag| !outcome.ran.contains_key(*tag));
    let _ = writeln!(
        out,
        "written and never run: {:?}",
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
    // Most must give rows, or errors hide what is wrong with the values.
    assert!(
        all.rows * 2 > all.statements,
        "{} of {} with rows",
        all.rows,
        all.statements
    );
}

/// Every function that the engine has was called, every form that is written has run or is
/// refused by name, and each statement that must fail is there: a card that brings one brings a
/// recording.
#[test]
fn what_the_engine_has_is_recorded() {
    let all = compared();
    let missing: Vec<&str> = families()
        .flatten()
        .filter(|f| !all.functions.contains_key(&f.oid))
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
    let of_catalog = grammar.tags();
    let forms = FORMS.iter().map(|(_, text, _)| (*text).to_owned());
    let shapes = SHAPES.iter().map(|(tag, ..)| (*tag).to_owned());
    let wrong = WRONG.iter().map(|(tag, ..)| format!("wrong: {tag}"));
    let missing: Vec<String> = of_catalog
        .into_iter()
        .chain(forms)
        .chain(shapes)
        .chain(wrong)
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
    for broken in ["W\nX\t1\n", "W\nQ\tSELECT 1\t-\t\\N\t\nr\t\\x\n"] {
        assert!(
            std::panic::catch_unwind(|| read(broken)).is_err(),
            "{broken}"
        );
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
    // A new recording is of what no other has.
    let mut known = BTreeSet::new();
    if std::env::var_os("NUCLEUS_COMPARE_OUT").is_some() {
        let cases = recordings().iter().flat_map(|(_, all)| all);
        known.extend(cases.flat_map(|one| one.case.tags.iter().cloned()));
    }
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
            let world = generator.world(n % 8 == 1);
            let engine = Engine::new(&world);
            let mut all: Vec<_> = if n == 0 {
                generator.tour(&engine, &world, &known)
            } else {
                Vec::new()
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
