//! **The one list of the differences that are meant**, each with its reason. A wrong value is
//! never a line here, and cannot be: a line speaks of a statement for which one side raises.
//! A line that no recording needs any more fails the test `nothing_here_is_out_of_date`, so a card that ends a
//! difference takes its line away.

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
    /// The engine refuses with 0A000 a function of the catalog that it has no kernel for.
    NoKernel,
    /// The engine refuses with this SQLSTATE and a message that begins so, and the statement
    /// holds this text.
    Refuses(&'static str, &'static str, &'static str),
    /// The engine's SQLSTATE and 17.11's (`""` for an answer), and what the statement holds.
    Codes(&'static str, &'static str, &'static str),
}

/// An operator or an expression that waits for its card: 0A000 by its name.
const fn waits(name: &'static str, message: &'static str, reason: &'static str) -> Line {
    Line {
        name,
        when: When::Refuses("0A000", message, ""),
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
        when: When::NoKernel,
        reason: "The function cards of C-4b, each for its functions.",
    },
    waits(
        "ORDER BY",
        "not supported yet: ORDER BY, DISTINCT and WITH TIES",
        "Card C-4f-1.",
    ),
    waits(
        "set operations",
        "not supported yet: UNION, INTERSECT and EXCEPT",
        "The card after C-4e-1.",
    ),
    waits(
        "writes",
        "not supported yet: INSERT, UPDATE and DELETE",
        "Card C-4g.",
    ),
    waits(
        "a join",
        "not supported yet: a join",
        "Cards C-4c-1 and C-4d-1.",
    ),
    waits(
        "aggregates",
        "not supported yet: GROUP BY and aggregates",
        "Card C-4e-1.",
    ),
    waits(
        "a subquery",
        "not supported yet: a subquery in an expression",
        "The cards of C-3's subplans.",
    ),
    waits(
        "GREATEST",
        "not supported yet: GREATEST and LEAST",
        "The expression cards of C-4b.",
    ),
    waits(
        "ANY",
        "not supported yet: ANY and ALL",
        "The expression cards of C-4b.",
    ),
    waits(
        "WITH",
        "not supported yet: WITH",
        "docs/C-2-binder.md, the forms refused by name.",
    ),
    waits(
        "column aliases",
        "not supported yet: column aliases",
        "docs/C-2-binder.md, the forms refused by name.",
    ),
    waits(
        "IS UNKNOWN",
        "not supported yet: IS UNKNOWN",
        "docs/C-2-binder.md, the forms refused by name.",
    ),
    Line {
        name: "BETWEEN SYMMETRIC",
        when: When::Refuses("42601", "Expected: ", "BETWEEN SYMMETRIC"),
        reason: "docs/C-2-binder.md O-6: the parser's pin does not know it.",
    },
    Line {
        name: "BETWEEN SYMMETRIC, a parenthesis",
        when: When::Refuses("42883", "function symmetric(", "BETWEEN SYMMETRIC ("),
        reason: "docs/C-2-binder.md O-6: the parser's pin reads a call of a function.",
    },
    Line {
        name: "FETCH FIRST, a parenthesis",
        when: When::Refuses("42601", "Expected: ", "FETCH FIRST ("),
        reason: "Found by G3-0 (F1): the parser's pin takes no count in parentheses there. LIMIT does.",
    },
    Line {
        name: "SELECT * without FROM",
        when: When::Codes("", "42601", "SELECT *"),
        reason: "Found by G3-0 (F2): one row without columns here, where 17.11 refuses.",
    },
    Line {
        name: "int8(NULL)",
        when: When::Refuses("42725", "function int8(unknown) is not unique", "int8("),
        reason: "Found by G3-0 (F3): 17.11 reads a type's name before an untyped NULL as a cast, as it does before '1'.",
    },
    Line {
        name: "INSERT of a set operation",
        when: When::Refuses("42601", "Expected: ", "INSERT INTO "),
        reason: "Found by G3-0 (F4): the parser reads `INSERT INTO t (VALUES (1)) UNION ...` as a \
                 list of columns. Card C-4g.",
    },
    Line {
        name: "the words of a syntax error",
        when: When::Codes("42601", "42601", ""),
        reason: "The SQLSTATE is the same and the message is the parser's own, not bison's.",
    },
];
