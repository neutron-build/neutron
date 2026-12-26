//! 17.11's side: one `psql` in the pinned container (`pg17.sh`), which is asked in batches.
//!
//! What it prints is told apart by control characters that no value of the generator holds.

use std::fmt::Write as _;
use std::io::{Read, Write};
use std::process::{Child, Command, Stdio};

use nucleus_sql::PgType;
use nucleus_sql::types::format_type;

use crate::case::{Asked, Case, Text, quoted, string};
use crate::engine::Answer;
use crate::grammar::World;

/// A container that runs.
#[derive(Debug)]
pub struct Postgres(Child);

fn value(value: &Text) -> String {
    value.as_deref().map_or("NULL".to_owned(), string)
}

/// A setup that fails would be an answer to another question.
const CHECK: &str =
    "\\if :ERROR\n\\echo the tables of this world: :LAST_ERROR_MESSAGE\n\\q\n\\endif\n";

fn tables(script: &mut String, world: &World) {
    for table in &world.0 {
        let column = |(name, ty): &(String, u32)| {
            format!("{} {}", quoted(name), format_type(PgType::bare(*ty)))
        };
        let columns: Vec<String> = table.columns.iter().map(column).collect();
        let name = &table.name;
        let _ = writeln!(
            script,
            "DROP TABLE IF EXISTS {name}; CREATE TABLE {name} ({});",
            columns.join(", ")
        );
        let row =
            |row: &Vec<Text>| format!("({})", row.iter().map(value).collect::<Vec<_>>().join(", "));
        let rows: Vec<String> = table.rows.iter().map(row).collect();
        if !rows.is_empty() {
            let _ = writeln!(script, "INSERT INTO {name} VALUES {};", rows.join(",\n"));
        }
        script.push_str(CHECK);
        if rows.len() > 40 {
            // A short row goes back to a page that a long one did not fit: only a rewrite puts
            // the rows of more than one page in the order in which they were written.
            let _ = writeln!(
                script,
                "CREATE INDEX i ON {name} (id); CLUSTER {name} USING i; DROP INDEX i;"
            );
            script.push_str(CHECK);
        }
    }
}

/// `\x01` begins a statement, `\x02` its rows and `\x04` its end; the table's rows follow `\x05`.
fn statement(script: &mut String, asked: &Asked, after: Option<&String>) {
    let types: Vec<String> = asked
        .params
        .iter()
        .map(|(ty, _)| format_type(PgType::bare(*ty)))
        .collect();
    let values: Vec<String> = asked.params.iter().map(|(_, v)| value(v)).collect();
    let list = |of: Vec<String>| {
        if of.is_empty() {
            String::new()
        } else {
            format!("({})", of.join(", "))
        }
    };
    let (types, execute) = (list(types), format!("EXECUTE p{}", list(values)));
    let (begin, look) = match after {
        Some(table) => ("BEGIN;\n", format!("\\echo \x05\nSELECT * FROM {table};\n")),
        None => ("", String::new()),
    };
    let end = if after.is_some() { "ROLLBACK;\n" } else { "" };
    let told = "\\echo \x04 :SQLSTATE :ROW_COUNT\n\\if :ERROR\n\\echo :LAST_ERROR_MESSAGE\n";
    let _ = write!(
        script,
        "\\echo \x01\nPREPARE p{types} AS {};\n\\if :ERROR\n{told}\\endif\n\\else\n{begin}{execute} \\gdesc\n\
         \\echo \x02\n{execute};\n{told}\\else\n{look}\\endif\n{end}DEALLOCATE p;\n\\endif\n",
        asked.sql
    );
}

fn rows(text: &str) -> Vec<Vec<Text>> {
    // Every row set ends with a line break, one without rows is nothing at all.
    let Some(text) = text.strip_suffix('\n') else {
        assert!(text.is_empty(), "rows without an end: {text:?}");
        return Vec::new();
    };
    let cell = |cell: &str| (cell != "\x15").then(|| cell.to_owned());
    text.split('\x1e')
        .map(|row| row.split('\x1f').map(cell).collect())
        .collect()
}

fn answer(text: &str) -> Answer {
    let (shown, rest) = text
        .split_once("\x04 ")
        .unwrap_or_else(|| panic!("no end: {text:?}"));
    let (told, rest) = rest.split_once('\n').unwrap();
    let (code, count) = told.split_once(' ').unwrap();
    if code != "00000" {
        let message = rest.strip_suffix('\n').unwrap_or(rest).to_owned();
        return Answer {
            error: Some((code.to_owned(), message)),
            ..Answer::default()
        };
    }
    let (columns, shown) = shown.split_once("\x02\n").expect("the rows");
    let columns = if columns.starts_with("The command has no result") {
        ""
    } else {
        columns
    };
    let columns = rows(columns).into_iter();
    let columns = columns.map(|mut row| (row[0].take().unwrap(), row[1].take().unwrap()));
    let after = rest.split_once("\x05\n").map(|(_, after)| rows(after));
    let rows = rows(shown);
    // A write's count is of what it changed.
    assert!(
        after.is_some() || count == rows.len().to_string(),
        "{count} rows in {text:?}"
    );
    Answer {
        columns: columns.collect(),
        rows,
        error: None,
        after,
    }
}

impl Postgres {
    /// Start it: `script` reads SQL and prints what `psql` does.
    pub fn start(script: &str) -> Postgres {
        let mut command = Command::new(script);
        let child = command.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn();
        Postgres(child.unwrap_or_else(|e| panic!("{script}: {e}")))
    }

    fn send(&mut self, script: String) -> String {
        let mut stdin = self.0.stdin.take().unwrap();
        let writer = std::thread::spawn(move || {
            // One that is gone has said why, or nothing: the reader sees it.
            let _ = stdin
                .write_all(script.as_bytes())
                .and_then(|()| stdin.flush());
            stdin
        });
        let (mut out, mut part) = (Vec::new(), vec![0; 1 << 16]);
        let end = b"\x06\n";
        while !out.ends_with(end) {
            let count = self.0.stdout.as_mut().unwrap().read(&mut part).unwrap();
            assert!(
                count > 0,
                "psql ended: {}",
                String::from_utf8_lossy(&out[out.len().saturating_sub(600)..])
            );
            out.extend_from_slice(&part[..count]);
        }
        self.0.stdin = Some(writer.join().unwrap());
        out.truncate(out.len() - end.len());
        String::from_utf8(out).unwrap()
    }

    /// The version it says it is.
    pub fn version(&mut self) -> String {
        let version = self.send("SHOW server_version;\n\\echo \x06\n".to_owned());
        version.trim().to_owned()
    }

    /// The answers for the statement as it is written and for the fenced one, of every case.
    pub fn ask(&mut self, worlds: &[(World, Vec<Case>)]) -> Vec<Vec<(Answer, Answer)>> {
        let mut script = String::new();
        for (world, cases) in worlds {
            tables(&mut script, world);
            for (mode, fenced) in [("auto", false), ("force_generic_plan", true)] {
                let _ = writeln!(script, "SET plan_cache_mode = {mode};");
                for case in cases {
                    let asked = if fenced { &case.fenced } else { &case.plain };
                    statement(&mut script, asked, case.after.as_ref());
                }
            }
        }
        script.push_str("\\echo \x06\n");
        let out = self.send(script);
        let mut parts = out.split("\x01\n");
        assert_eq!(parts.next(), Some(""), "before the first statement");
        let mut all = Vec::new();
        for (_, cases) in worlds {
            let mut half = || -> Vec<Answer> {
                cases
                    .iter()
                    .map(|_| answer(parts.next().expect("an answer")))
                    .collect()
            };
            let (plain, fenced) = (half(), half());
            all.push(plain.into_iter().zip(fenced).collect());
        }
        assert!(parts.next().is_none(), "more answers than statements");
        all
    }
}

impl Drop for Postgres {
    fn drop(&mut self) {
        drop(self.0.stdin.take());
        let _ = self.0.wait();
    }
}
