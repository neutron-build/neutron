//! **The one list of the differences that are meant**, each with its reason. A wrong value is
//! never a line here, and cannot be: a line speaks of a statement for which one side raises.
//! A line that no recording needs any more fails the test `nothing_here_is_out_of_date`, so a card that ends a
//! difference takes its line away.

use nucleus_exec::functions::function;

use crate::case::Case;

/// A difference that is meant.
#[derive(Debug)]
pub struct Line {
    /// Its name in the counts.
    pub name: &'static str,
    /// When it is that difference.
    pub when: When,
    /// Why it is meant, and who ends it.
    pub reason: &'static str,
}

/// When a difference is a line's.
#[derive(Debug)]
pub enum When {
    /// The engine gives what 17.11 gives for the fenced statement (`case.rs`), and one of the
    /// two answers for the statement as it is written is an error.
    AsWritten,
    /// The engine refuses with 0A000 a function of the catalog that it has no kernel for, and
    /// the statement [`holds`] one of these, the forms that find a function by themselves, or an
    /// operator between two untyped literals. Every other function is written only when it has a
    /// kernel.
    NoKernel(&'static [&'static str]),
    /// The engine refuses with this SQLSTATE and a message that begins so, and the statement
    /// [`holds`] one of these. A refusal of any other statement is a difference.
    Refuses(&'static str, &'static str, &'static [&'static str]),
    /// The engine and 17.11 for the fenced statement both raise an error of a value (class 22),
    /// and the statement holds this.
    Another(&'static str),
    /// The engine raises an error of a value (class 22), and 17.11 for the fenced statement the
    /// overflow of a sum of floats; and the statement has such a sum before another call.
    Overflow,
    /// The engine's SQLSTATE and 17.11's (`""` for an answer), and what the statement holds.
    Codes(&'static str, &'static str, &'static str),
}

/// Whether the statement's text, or the name of one of its forms, has this part; with a `$`
/// behind it, whether the text ends so.
pub fn holds(case: &Case, part: &str) -> bool {
    let sql = &case.plain.sql;
    match part.strip_suffix('$') {
        Some(end) => sql.ends_with(end),
        None => sql.contains(part) || case.tags.iter().any(|tag| tag.contains(part)),
    }
}

/// Whether the types of literals are open: an operator stands between two of them, a call is given
/// one, or a query's output is one. 17.11's rules then pick the function, mostly a text's, whatever
/// the statement was written for. The one operator before a literal is a float8's, which all have
/// their kernels but `||/`.
fn untyped(sql: &str) -> bool {
    let words: Vec<&str> = sql.split(' ').collect();
    let begins = |word: &str| word.starts_with('\'') || word.starts_with("NULL");
    let ends = |word: &str| word.ends_with('\'') || word.ends_with("NULL");
    let operator =
        |word: &str| !word.is_empty() && word.chars().all(|c| "=<>+-*/%|~!@&#^".contains(c));
    let whole = |word: &str| {
        let word = word.trim_matches(['(', ')', ',']);
        word.len() > 1 && word.starts_with('\'') && word.ends_with('\'')
    };
    let given = |word: &&str| {
        let name = ["('", "(NULL"]
            .iter()
            .find_map(|part| word.split_once(part));
        name.is_some_and(|(name, _)| {
            name.ends_with(|c: char| c.is_alphanumeric() || c == '"') && !name.ends_with("CAST")
        })
    };
    let between = |words: &[&str]| {
        let output = words[1] == "AS" && !words[0].contains("CAST(");
        ends(words[0]) && (output || operator(words[1]) && begins(words[2]))
    };
    words.windows(3).any(between)
        || words.iter().any(given)
        || sql.contains("VALUES (") && words.iter().any(|word| whole(word))
}

/// Whether a sum or an average stands before another aggregate, so that its transition may raise
/// before 17.11 comes to the argument of the other.
pub fn sums_before(sql: &str) -> bool {
    let first = ["sum(", "avg("]
        .iter()
        .filter_map(|name| sql.find(name))
        .min();
    first.is_some_and(|at| {
        let rest = &sql[at + 4..];
        let names = ["sum(", "avg(", "count(", "max(", "min(", "bool_", "every("];
        names.iter().any(|name| rest.contains(name))
    })
}

/// The line by which the engine may refuse this statement with this SQLSTATE and message.
pub fn refusal((code, message): &(String, String), case: &Case) -> Option<usize> {
    let any = |parts: &[&str]| parts.iter().any(|part| holds(case, part));
    INTENDED.iter().position(|line| match line.when {
        When::Refuses(of, start, parts) => of == code && message.starts_with(start) && any(parts),
        When::NoKernel(parts) => {
            let oid = message.strip_prefix("not supported yet: the function with OID ");
            let none = |oid: &str| oid.parse().is_ok_and(|oid| function(oid).is_none());
            code == "0A000" && oid.is_some_and(none) && (any(parts) || untyped(&case.plain.sql))
        }
        When::AsWritten | When::Another(_) | When::Overflow | When::Codes(..) => false,
    })
}

/// An operator or an expression that waits for its card: 0A000 by its name, for a statement that
/// holds one of these.
const fn waits(
    name: &'static str,
    message: &'static str,
    parts: &'static [&'static str],
    reason: &'static str,
) -> Line {
    Line {
        name,
        when: When::Refuses("0A000", message, parts),
        reason,
    }
}

/// The list.
pub const INTENDED: &[Line] = &[
    Line {
        name: "as written",
        when: When::AsWritten,
        reason: "H1 of nucleus_sql::plan: no rule of 17.11's planner is here, so a statement may \
                 raise an error that 17.11 never comes to, or miss one that it raises as it \
                 folds. Cards C-3-1, C-3-2, C-3-3 and C-3-5 end it.",
    },
    Line {
        name: "a function without a kernel",
        when: When::NoKernel(&[
            "CASE {U} WHEN",
            "nullif({T}",
            "{T} IN (",
            "{T} NOT IN (",
            "BETWEEN {T}",
            "DISTINCT FROM {T}",
        ]),
        reason: "The function cards of C-4b, each for its functions.",
    },
    waits(
        "ORDER BY",
        "not supported yet: ORDER BY, DISTINCT and WITH TIES",
        &["ORDER BY ", "SELECT DISTINCT ", " WITH TIES"],
        "Card C-4f-1.",
    ),
    waits(
        "DISTINCT ON",
        "not supported yet: DISTINCT ON",
        &["SELECT DISTINCT ON ("],
        "docs/C-2-binder.md, the forms refused by name.",
    ),
    waits(
        "set operations",
        "not supported yet: UNION, INTERSECT and EXCEPT",
        &[" UNION ", " INTERSECT ", " EXCEPT "],
        "The card after C-4e-1.",
    ),
    waits(
        "writes",
        "not supported yet: INSERT, UPDATE and DELETE",
        &["INSERT INTO ", "UPDATE ", "DELETE FROM "],
        "Card C-4g.",
    ),
    waits(
        "a join",
        "not supported yet: a join without an equality of its two sides",
        &[" FROM g1, g2 "],
        "Card C-4d-1.",
    ),
    waits(
        "sum of numeric",
        "not supported yet: the aggregate with OID 2114",
        &[
            "aggregate sum(numeric)",
            "SELECT sum(v.x) FROM (SELECT avg(",
        ],
        "numeric's arithmetic: after card C-4b-F2.",
    ),
    waits(
        "avg of numeric",
        "not supported yet: the aggregate with OID 2103",
        &[
            "aggregate avg(numeric)",
            "SELECT avg(v.x) FROM (SELECT avg(",
        ],
        "numeric's arithmetic: after card C-4b-F2.",
    ),
    waits(
        "FILTER",
        "not supported yet: FILTER",
        &[") FILTER (WHERE "],
        "docs/C-2-binder.md, the forms refused by name; the operator has it.",
    ),
    waits(
        "a subquery",
        "not supported yet: a subquery in an expression",
        &[
            "(SELECT {T})",
            " EXISTS (SELECT ",
            " IN (SELECT ",
            "SELECT (SELECT ",
        ],
        "The cards of C-3's subplans.",
    ),
    waits(
        "GREATEST",
        "not supported yet: GREATEST and LEAST",
        &["greatest(", "least("],
        "The expression cards of C-4b.",
    ),
    waits(
        "ANY",
        "not supported yet: ANY and ALL",
        &[" ANY (", " IN ("],
        "The expression cards of C-4b.",
    ),
    waits(
        "WITH",
        "not supported yet: WITH",
        &["WITH w AS ("],
        "docs/C-2-binder.md, the forms refused by name.",
    ),
    waits(
        "column aliases",
        "not supported yet: column aliases",
        &[" AS q (x, y)"],
        "docs/C-2-binder.md, the forms refused by name.",
    ),
    waits(
        "IS UNKNOWN",
        "not supported yet: IS UNKNOWN",
        &[" IS UNKNOWN", " IS NOT UNKNOWN"],
        "docs/C-2-binder.md, the forms refused by name.",
    ),
    Line {
        name: "BETWEEN SYMMETRIC",
        when: When::Refuses("42601", "Expected: ", &["BETWEEN SYMMETRIC"]),
        reason: "docs/C-2-binder.md O-6: the parser's pin does not know it.",
    },
    Line {
        name: "BETWEEN SYMMETRIC, a parenthesis",
        when: When::Refuses("42883", "function symmetric(", &["BETWEEN SYMMETRIC ("]),
        reason: "docs/C-2-binder.md O-6: the parser's pin reads a call of a function.",
    },
    Line {
        name: "FETCH FIRST, a parenthesis",
        when: When::Refuses("42601", "Expected: ", &["FETCH FIRST ("]),
        reason: "Found by G3-0 (F1): the parser's pin takes no count in parentheses there. LIMIT does.",
    },
    Line {
        name: "SELECT * without FROM",
        when: When::Codes("", "42601", "SELECT *$"),
        reason: "Found by G3-0 (F2): one row without columns here, where 17.11 refuses.",
    },
    Line {
        name: "INSERT of a set operation",
        when: When::Refuses(
            "42601",
            "Expected: ",
            &[
                "INSERT INTO g0 (VALUES ",
                "INSERT INTO g1 (VALUES ",
                "INSERT INTO g2 (VALUES ",
                "INSERT INTO g3 (VALUES ",
            ],
        ),
        reason: "Found by G3-0 (F4): the parser reads `INSERT INTO t (VALUES (1)) UNION ...` as a \
                 list of columns. Card C-4g.",
    },
    Line {
        name: "another error of a join",
        when: When::Another(" JOIN "),
        reason: "SQL leaves the order of a join's rows open, and the first row that raises an error \
                 ends the statement. An answer on one side only is a difference.",
    },
    Line {
        name: "another error of groups",
        when: When::Another(" GROUP BY "),
        reason: "17.11 may sort the rows to group them, and has then evaluated the keys of all rows \
                 before an argument of the first. Which of two errors ends the statement is its \
                 plan's. An answer on one side only is a difference, and the order within one row is \
                 recorded in support/pg17_groups.sql.",
    },
    Line {
        name: "two errors in one row of an aggregation",
        when: When::Overflow,
        reason: "nucleus_exec::ops::aggregate says so at its head: of an argument and the transition \
                 of a call before it that both raise for one row, the argument's error is told.",
    },
    Line {
        name: "the words of a syntax error",
        when: When::Codes("42601", "42601", ""),
        reason: "The SQLSTATE is the same and the message is the parser's own, not bison's.",
    },
];
