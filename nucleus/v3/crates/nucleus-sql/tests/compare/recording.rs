//! A recording: tables, statements and what 17.11 answered, in lines of fields between tabs; and
//! the judgement of an answer.
//!
//! `G` is a form, known by its number, the first one 0. `W` begins a world, `T` is a table with its columns, `R` a row of it. `Q` is a statement: its
//! text, `o` when the order of its rows counts, the table looked at after it, and its forms; `P`
//! its parameters, `M` the line of `intended.rs` by which the engine's answer was another when it
//! was recorded. Then the answer: `E` with SQLSTATE and message, or `C` with the columns and an
//! `r` for each row, and `A` with an `a` for each row of the table after it. `F` is the fenced
//! text, where 17.11 answers it otherwise, with its own `P` and answer. The last line is `Z` with
//! the number of statements and a sum of all the text before it, so that a file that has lost its
//! end, or that was written in, is no recording.

use std::fmt::Write;

use crate::case::{Asked, Case, Table, Text};
use crate::engine::Answer;
use crate::grammar::World;
use crate::intended::{self, INTENDED, When};

/// A statement and what 17.11 gives for both its texts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recorded {
    /// The statement.
    pub case: Case,
    /// For the statement as it is written.
    pub plain: Answer,
    /// For the fenced one.
    pub fenced: Answer,
    /// The line of the list by which the engine's answer was another when this was recorded. A
    /// statement without one was answered as 17.11 does, and must be ever after.
    pub meant: Option<String>,
}

/// How an answer compares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// The same.
    Same,
    /// Another, by this line of the list.
    Meant(usize),
    /// Another.
    Differs,
}

/// FNV-1a.
fn sum(bytes: impl Iterator<Item = u8>) -> u64 {
    bytes.fold(0xcbf2_9ce4_8422_2325, |sum, byte| {
        (sum ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)
    })
}

/// Rows in the form in which they are compared: sorted when their order is open, and the count
/// and a sum of them when they are long.
fn brief(rows: &[Vec<Text>], ordered: bool) -> Vec<Vec<Text>> {
    if matches!(rows, [row] if row.first() == Some(&Some("\u{1}rows".to_owned()))) {
        return rows.to_vec();
    }
    let mut rows = rows.to_vec();
    if !ordered {
        rows.sort();
    }
    let lines: Vec<String> = rows.iter().map(|row| line('r', row)).collect();
    if lines.iter().map(String::len).sum::<usize>() < 500 {
        return rows;
    }
    let sum = sum(lines.iter().flat_map(|line| line.bytes()));
    let row = [
        "\u{1}rows".to_owned(),
        rows.len().to_string(),
        format!("{sum:016x}"),
    ];
    vec![row.map(Some).to_vec()]
}

/// An answer in the form in which it is compared and recorded.
pub fn brief_answer(answer: &Answer, ordered: bool) -> Answer {
    Answer {
        rows: brief(&answer.rows, ordered),
        after: answer.after.as_ref().map(|rows| brief(rows, false)),
        ..answer.clone()
    }
}

/// Compare the engine's answer.
pub fn judge(recorded: &Recorded, ours: &Result<Answer, String>) -> Verdict {
    let Ok(ours) = ours else {
        return Verdict::Differs;
    };
    let ours = brief_answer(ours, recorded.case.ordered);
    if ours == recorded.plain {
        return Verdict::Same;
    }
    let code = |answer: &Answer| answer.error.as_ref().map_or(String::new(), |e| e.0.clone());
    let (our, their) = (code(&ours), code(&recorded.plain));
    if our.is_empty() && their.is_empty() {
        return Verdict::Differs;
    }
    let case = &recorded.case;
    let refused = ours.error.as_ref();
    let refused = refused.and_then(|error| intended::refusal(error, case));
    let line = INTENDED
        .iter()
        .enumerate()
        .position(|(n, line)| match line.when {
            When::AsWritten => ours == recorded.fenced,
            When::Refuses(..) | When::NoKernel(..) => refused == Some(n),
            When::Another(part) => {
                [&ours.error, &recorded.fenced.error]
                    .iter()
                    .all(|error| error.as_ref().is_some_and(intended::of_a_value))
                    && intended::holds(case, part)
            }
            When::Overflow => {
                let theirs = recorded.fenced.error.as_ref();
                our.starts_with("22")
                    && theirs.is_some_and(|(_, words)| words == "value out of range: overflow")
                    && intended::sums_before(&case.plain.sql)
            }
            When::Codes(a, b, part) => our == a && their == b && intended::holds(case, part),
        });
    line.map_or(Verdict::Differs, Verdict::Meant)
}

fn line(head: char, fields: &[Text]) -> String {
    let mut line = head.to_string();
    for field in fields {
        line.push('\t');
        match field {
            None => line.push_str("\\N"),
            Some(text) => {
                let text = text.replace('\\', "\\\\").replace('\t', "\\t");
                line.push_str(&text.replace('\n', "\\n").replace('\r', "\\r"));
            }
        }
    }
    line
}

fn fields(line: &str) -> Vec<Text> {
    let field = |field: &str| {
        if field == "\\N" {
            return None;
        }
        let (mut text, mut chars) = (String::new(), field.chars());
        while let Some(c) = chars.next() {
            text.push(match c {
                '\\' => match chars.next() {
                    Some('t') => '\t',
                    Some('n') => '\n',
                    Some('r') => '\r',
                    Some('\\') => '\\',
                    other => panic!("\\{other:?} in {line}"),
                },
                c => c,
            });
        }
        Some(text)
    };
    line.split('\t').skip(1).map(field).collect()
}

fn write_asked(out: &mut String, head: char, asked: &Asked, more: &[Text]) {
    let mut all = vec![Some(asked.sql.clone())];
    all.extend(more.iter().cloned());
    let _ = writeln!(out, "{}", line(head, &all));
    if !asked.params.is_empty() {
        let pairs = asked.params.iter();
        let pairs: Vec<Text> = pairs
            .flat_map(|(ty, v)| [Some(ty.to_string()), v.clone()])
            .collect();
        let _ = writeln!(out, "{}", line('P', &pairs));
    }
}

fn write_answer(out: &mut String, answer: &Answer) {
    if let Some((code, message)) = &answer.error {
        let _ = writeln!(
            out,
            "{}",
            line('E', &[Some(code.clone()), Some(message.clone())])
        );
        return;
    }
    let columns = answer.columns.iter();
    let columns: Vec<Text> = columns
        .flat_map(|(n, t)| [Some(n.clone()), Some(t.clone())])
        .collect();
    let _ = writeln!(out, "{}", line('C', &columns));
    for row in &answer.rows {
        let _ = writeln!(out, "{}", line('r', row));
    }
    if let Some(after) = &answer.after {
        let _ = writeln!(out, "A");
        for row in after {
            let _ = writeln!(out, "{}", line('a', row));
        }
    }
}

/// The text of a recording.
pub fn write(head: &str, worlds: &[(World, Vec<Recorded>)]) -> String {
    let mut out = format!("# {head}\n");
    let mut forms: Vec<&String> = Vec::new();
    for (world, all) in worlds {
        out.push_str("W\n");
        for table in &world.0 {
            let columns = table.columns.iter();
            let columns = columns.flat_map(|(n, ty)| [Some(n.clone()), Some(ty.to_string())]);
            let head: Vec<Text> = std::iter::once(Some(table.name.clone()))
                .chain(columns)
                .collect();
            let _ = writeln!(out, "{}", line('T', &head));
            for row in &table.rows {
                let _ = writeln!(out, "{}", line('R', row));
            }
        }
        for Recorded {
            case,
            plain,
            fenced,
            meant,
        } in all
        {
            let order = Some(if case.ordered { "o" } else { "-" }.to_owned());
            let mut tags = Vec::new();
            for tag in &case.tags {
                let known = forms.iter().position(|form| *form == tag);
                tags.push(known.unwrap_or(forms.len()).to_string());
                if known.is_none() {
                    forms.push(tag);
                    let _ = writeln!(out, "{}", line('G', &[Some(tag.clone())]));
                }
            }
            let tags = Some(tags.join(" "));
            write_asked(
                &mut out,
                'Q',
                &case.plain,
                &[order, case.after.clone(), tags],
            );
            if meant.is_some() {
                let _ = writeln!(out, "{}", line('M', std::slice::from_ref(meant)));
            }
            write_answer(&mut out, plain);
            // Where both give rows the fenced one says nothing more.
            let raises = plain.error.is_some() || fenced.error.is_some();
            if raises && plain != fenced {
                write_asked(&mut out, 'F', &case.fenced, &[]);
                write_answer(&mut out, fenced);
            }
        }
    }
    let statements = worlds.iter().map(|(_, all)| all.len()).sum();
    let end = end(&out, statements);
    out + &end
}

/// The last line of a recording whose other lines are this text.
pub fn end(text: &str, statements: usize) -> String {
    format!("Z\t{statements}\t{:016x}\n", sum(text.bytes()))
}

/// Read a recording; one without its last line, or with a line that is none of its kinds, is an
/// error, not a shorter recording.
pub fn read(text: &str) -> Vec<(World, Vec<Recorded>)> {
    let last = text
        .trim_end_matches('\n')
        .rfind('\n')
        .map_or(0, |at| at + 1);
    let (text, last) = text.split_at(last);
    assert!(last.starts_with("Z\t"), "a recording without its end");
    let worlds = read_lines(text);
    let statements = worlds.iter().map(|(_, all)| all.len()).sum();
    assert_eq!(last, end(text, statements), "a recording that was changed");
    worlds
}

fn read_lines(text: &str) -> Vec<(World, Vec<Recorded>)> {
    let mut worlds: Vec<(World, Vec<Recorded>)> = Vec::new();
    let mut forms: Vec<String> = Vec::new();
    let mut in_fence = false;
    for text in text.lines() {
        let mut of = fields(text);
        let head = text.split('\t').next().unwrap();
        if head == "G" {
            forms.push(of[0].take().unwrap());
            continue;
        }
        if head == "W" {
            worlds.push((World(Vec::new()), Vec::new()));
            continue;
        }
        if head.starts_with('#') {
            continue;
        }
        let (world, all) = worlds.last_mut().expect("W first");
        let pairs = |of: &[Text]| {
            let pair = |pair: &[Text]| (pair[0].clone().unwrap(), pair[1].clone());
            of.chunks(2).map(pair).collect::<Vec<(String, Text)>>()
        };
        let number = |text: String| text.parse::<u32>().unwrap();
        if head == "T" {
            let columns = pairs(&of[1..]).into_iter();
            world.0.push(Table {
                name: of[0].clone().unwrap(),
                columns: columns
                    .map(|(name, ty)| (name, number(ty.unwrap())))
                    .collect(),
                rows: Vec::new(),
            });
            continue;
        }
        if head == "R" {
            world.0.last_mut().unwrap().rows.push(of);
            continue;
        }
        if head == "Q" {
            let asked = Asked {
                sql: of[0].take().unwrap(),
                params: Vec::new(),
            };
            let tags = of[3].take().unwrap();
            let case = Case {
                fenced: asked.clone(),
                plain: asked,
                ordered: of[1].as_deref() == Some("o"),
                after: of[2].take(),
                tags: tags
                    .split_whitespace()
                    .map(|n| forms[n.parse::<usize>().unwrap()].clone())
                    .collect(),
            };
            let (plain, fenced) = (Answer::default(), Answer::default());
            all.push(Recorded {
                case,
                plain,
                fenced,
                meant: None,
            });
            in_fence = false;
            continue;
        }
        let last = all.last_mut().expect("a statement first");
        if head == "M" {
            last.meant = of[0].take();
            continue;
        }
        if head == "F" {
            last.case.fenced = Asked {
                sql: of[0].take().unwrap(),
                params: Vec::new(),
            };
            last.fenced = Answer::default();
            in_fence = true;
            continue;
        }
        let asked = if in_fence {
            &mut last.case.fenced
        } else {
            &mut last.case.plain
        };
        let answer = if in_fence {
            &mut last.fenced
        } else {
            &mut last.plain
        };
        match head {
            "P" => {
                asked.params = pairs(&of)
                    .into_iter()
                    .map(|(ty, v)| (number(ty), v))
                    .collect()
            }
            "E" => answer.error = Some((of[0].take().unwrap(), of[1].take().unwrap())),
            "C" => {
                let columns = pairs(&of).into_iter();
                answer.columns = columns.map(|(name, ty)| (name, ty.unwrap())).collect();
            }
            "r" => answer.rows.push(of),
            "A" => answer.after = Some(Vec::new()),
            "a" => answer.after.as_mut().unwrap().push(of),
            _ => panic!("no line of a recording: {text}"),
        }
        if !in_fence {
            (last.case.fenced, last.fenced) = (last.case.plain.clone(), last.plain.clone());
        }
    }
    worlds
}
