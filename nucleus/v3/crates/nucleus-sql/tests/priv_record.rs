//! I-PRIV-RECORD in double form (card C-2b; docs/C-2-binder.md §5.1, §5.2):
//! the exact privilege record of every statement of §5.2 (the `…` pairs
//! expanded), of §5.3, of §8 O-8 and of the lock pairs of card C-2a-F5, bound
//! as `postgres`: each relation entry in range-table order, with its column
//! sets, and the functions in order of first use. The record is the one
//! binding made, read from the bound statement; no role is checked here
//! (that is `t_priv_check`).
//!
//! Held back, as card C-2a-F6 (card C-2b's ESCALATE 2, ruled 2026-11-29): §5.2's
//! two pairs that read the target by name inside ON CONFLICT DO UPDATE, `… SET
//! b = t.b || 'y'` and `… SET b = 'z' WHERE t.c > 0`. The base binder (card
//! C-2a) gives 42P01 `missing FROM-clause entry for table "t"` for a reference
//! to an INSERT's target by its name (`bind/dml.rs`, `bind_insert`: the target
//! is an item but not a named input), where PG 17.11 binds them. Their records
//! by the doc's rules would be `t`: SELECT {a, b} / {a, c}, INSERT {a, b},
//! UPDATE {b}, with the functions `textcat` / `int84gt`. C-2a-F6 fixes the
//! binder; the records then join this table.

// Test code: its helpers may unwrap and panic (PLAN-v3 §6.1).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::collections::BTreeSet;

use nucleus_sql::Catalog;
use nucleus_sql::{CatalogId, FuncRef, PrivRecord, RelationPrivs, SchemaId};
use support::{DEFAULT_PATH, MemCatalog, PS, PUBLIC, bind};

/// One relation entry as a row writes it: the relation's name (§6's), then
/// SELECT, INSERT and UPDATE, each `Some(columns)` when the statement needs
/// the privilege and `None` when it does not, then whether it needs DELETE.
type Entry = (
    &'static str,
    Option<&'static [u16]>,
    Option<&'static [u16]>,
    Option<&'static [u16]>,
    bool,
);

/// One function as a row writes it: PG17's oid and its name, as a 42501
/// names it.
type Fun = (u64, &'static str);

const INT4EQ: Fun = (65, "int4eq");
const INT8: Fun = (481, "int8");
const INT48EQ: Fun = (852, "int48eq");
const INT84EQ: Fun = (474, "int84eq");
const NUMERIC_EQ: Fun = (1718, "numeric_eq");
const NUMERIC: Fun = (1740, "numeric");
const INT4PL: Fun = (177, "int4pl");
const INT4GT: Fun = (147, "int4gt");
const INT84GT: Fun = (477, "int84gt");
const INT4: Fun = (480, "int4");
const COUNT: Fun = (2803, "count");
const F1: Fun = (61_000, "f1");

/// The schema a relation of §6 lives in.
fn schema_of(name: &str) -> u64 {
    match name {
        "x" => PS,
        _ => PUBLIC,
    }
}

fn set(columns: Option<&[u16]>) -> Option<BTreeSet<u16>> {
    columns.map(|columns| columns.iter().copied().collect())
}

/// The record a row expects: every entry's columns are the relation's, as
/// the catalog lists them, since the record reads them from the range table.
fn expected(catalog: &MemCatalog, entries: &[Entry], functions: &[Fun]) -> PrivRecord {
    let relations = entries
        .iter()
        .map(|(name, select, insert, update, delete)| {
            let relation = catalog.relation(SchemaId(schema_of(name)), name).unwrap();
            RelationPrivs {
                id: relation.id,
                name: (*name).to_owned(),
                columns: relation.columns.iter().map(|column| column.attno).collect(),
                select: set(*select),
                insert: set(*insert),
                update: set(*update),
                delete: *delete,
            }
        })
        .collect();
    let functions = functions
        .iter()
        .map(|(id, name)| FuncRef {
            id: CatalogId(*id),
            name: (*name).to_owned(),
        })
        .collect();
    PrivRecord {
        relations,
        functions,
    }
}

/// `t_priv_record`: the exact record of every statement of §5.2 and §5.3.
#[test]
fn t_priv_record() {
    let c = MemCatalog::new();
    let cases: &[(&str, &[Entry], &[Fun])] = &[
        // §5.2, as `r1` (the record is the same for every role).
        (
            "SELECT * FROM t",
            &[("t", Some(&[1, 2, 3]), None, None, false)],
            &[],
        ),
        (
            "SELECT a FROM pt",
            &[("pt", Some(&[1]), None, None, false)],
            &[],
        ),
        (
            "SELECT b FROM pt",
            &[("pt", Some(&[2]), None, None, false)],
            &[],
        ),
        (
            "SELECT * FROM pt",
            &[("pt", Some(&[1, 2]), None, None, false)],
            &[],
        ),
        (
            "INSERT INTO pt(a) VALUES (1)",
            &[("pt", None, Some(&[1]), None, false)],
            &[],
        ),
        ("SELECT f1()", &[], &[F1]),
        // `PREPARE pp AS SELECT a FROM pt` and `EXPLAIN SELECT a FROM pt`:
        // the same statement as `SELECT a FROM pt` above.
        (
            "SELECT a + 1 FROM pt",
            &[("pt", Some(&[1]), None, None, false)],
            &[INT4PL],
        ),
        ("SELECT 1 + 1", &[], &[INT4PL]),
        (
            "SELECT a FROM pt WHERE a + 1 > 0",
            &[("pt", Some(&[1]), None, None, false)],
            &[INT4GT, INT4PL],
        ),
        (
            "SELECT a::int8 FROM pt",
            &[("pt", Some(&[1]), None, None, false)],
            &[INT8],
        ),
        // §5.2, as `r3` and as `r4`: a row-locking clause is UPDATE on the empty set.
        (
            "SELECT a FROM t FOR UPDATE",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            &[],
        ),
        (
            "SELECT a FROM t FOR SHARE",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            &[],
        ),
        (
            "SELECT count(*) FROM t",
            &[("t", Some(&[]), None, None, false)],
            &[COUNT],
        ),
        (
            "SELECT count(*) FROM cp",
            &[("cp", Some(&[]), None, None, false)],
            &[COUNT],
        ),
        (
            "SELECT 1 FROM cp",
            &[("cp", Some(&[]), None, None, false)],
            &[],
        ),
        (
            "INSERT INTO np VALUES (1)",
            &[("np", None, Some(&[1]), None, false)],
            &[],
        ),
        (
            "SELECT count(*) FROM np",
            &[("np", Some(&[]), None, None, false)],
            &[COUNT],
        ),
        (
            "INSERT INTO np VALUES (1) RETURNING a",
            &[("np", Some(&[1]), Some(&[1]), None, false)],
            &[],
        ),
        (
            "UPDATE np SET a = 1",
            &[("np", None, None, Some(&[1]), false)],
            &[],
        ),
        ("DELETE FROM np", &[("np", None, None, None, true)], &[]),
        // §5.2, as `r5`: the common column on both inputs (rule c).
        (
            "SELECT d FROM t JOIN u USING (a)",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT d FROM t NATURAL JOIN u",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT d FROM t JOIN u ON true",
            &[
                ("t", Some(&[]), None, None, false),
                ("u", Some(&[2]), None, None, false),
            ],
            &[],
        ),
        // §5.2, as `r5m`: the left input's copy (follow-up C-2-SPEC-F3).
        (
            "SELECT b FROM t JOIN u USING (a)",
            &[
                ("t", Some(&[1, 2]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT b FROM t NATURAL JOIN u",
            &[
                ("t", Some(&[1, 2]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT b FROM t JOIN u ON true",
            &[
                ("t", Some(&[2]), None, None, false),
                ("u", Some(&[]), None, None, false),
            ],
            &[],
        ),
        // §5.2, ON CONFLICT on `t`, as `r6`.
        (
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO NOTHING",
            &[("t", Some(&[1]), Some(&[1]), None, false)],
            &[],
        ),
        (
            "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
            &[("t", None, Some(&[1]), None, false)],
            &[],
        ),
        // As `r7`.
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z'",
            &[("t", Some(&[1]), Some(&[1, 2]), Some(&[2]), false)],
            &[],
        ),
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO NOTHING",
            &[("t", Some(&[1]), Some(&[1, 2]), None, false)],
            &[],
        ),
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
            &[("t", Some(&[1, 2]), Some(&[1, 2]), Some(&[2]), false)],
            &[],
        ),
        // As `r12` (and, the first, as `r8`).
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.c::text",
            &[("t", Some(&[1, 3]), Some(&[1, 2]), Some(&[2]), false)],
            &[],
        ),
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'q' WHERE excluded.c > 0",
            &[("t", Some(&[1, 3]), Some(&[1, 2]), Some(&[2]), false)],
            &[INT84GT],
        ),
        // §5.2, as `r10` (`UPDATE t SET a = 1` is as `r13`'s DO UPDATE too).
        (
            "INSERT INTO t VALUES (10)",
            &[("t", None, Some(&[1]), None, false)],
            &[],
        ),
        (
            "INSERT INTO t DEFAULT VALUES",
            &[("t", None, Some(&[]), None, false)],
            &[],
        ),
        (
            "UPDATE t SET a = 1",
            &[("t", None, None, Some(&[1]), false)],
            &[],
        ),
        (
            "INSERT INTO t VALUES (11, 'x')",
            &[("t", None, Some(&[1, 2]), None, false)],
            &[],
        ),
        (
            "INSERT INTO t(a, b) VALUES (9, DEFAULT)",
            &[("t", None, Some(&[1, 2]), None, false)],
            &[],
        ),
        (
            "UPDATE t SET a = 1 WHERE c = 0",
            &[("t", Some(&[3]), None, Some(&[1]), false)],
            &[INT84EQ],
        ),
        // `c` is bigint and `a` integer: the assignment casts through `int4(bigint)`.
        (
            "UPDATE t SET a = c",
            &[("t", Some(&[3]), None, Some(&[1]), false)],
            &[INT4],
        ),
        ("DELETE FROM t", &[("t", None, None, None, true)], &[]),
        (
            "INSERT INTO t(a) SELECT a FROM u",
            &[
                ("t", None, Some(&[1]), None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            &[],
        ),
        // §5.2, as `r14` (`DELETE FROM t` is above).
        (
            "DELETE FROM t WHERE c = 0",
            &[("t", Some(&[3]), None, None, true)],
            &[INT84EQ],
        ),
        (
            "DELETE FROM t RETURNING a",
            &[("t", Some(&[1]), None, None, true)],
            &[],
        ),
        // §5.2, as `r2`: a USING or NATURAL join's equality and its cast
        // (follow-up C-2a-F2).
        (
            "SELECT * FROM t JOIN u USING (a)",
            &[
                ("t", Some(&[1, 2, 3]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT * FROM t NATURAL JOIN u",
            &[
                ("t", Some(&[1, 2, 3]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT 1 FROM t JOIN (SELECT n AS a FROM tv) v USING (a)",
            &[
                ("t", Some(&[1]), None, None, false),
                ("tv", Some(&[2]), None, None, false),
            ],
            &[NUMERIC_EQ, NUMERIC],
        ),
        (
            "SELECT 1 FROM t JOIN tv ON true",
            &[
                ("t", Some(&[]), None, None, false),
                ("tv", Some(&[]), None, None, false),
            ],
            &[],
        ),
        // A merged column read: `a` is u's copy, converted to bigint.
        (
            "SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            &[INT8, INT48EQ],
        ),
        // The same join with the merged column unread: no `int8`.
        (
            "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            &[INT48EQ],
        ),
        (
            "SELECT v.a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            &[INT48EQ],
        ),
        // An enclosing USING join's comparison reads the inner merged
        // column: its conversion is recorded too.
        (
            "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a) JOIN t w USING (a)",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
                ("t", Some(&[1]), None, None, false),
            ],
            &[INT48EQ, INT84EQ, INT8],
        ),
        (
            "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a) JOIN t w ON true",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
                ("t", Some(&[]), None, None, false),
            ],
            &[INT48EQ],
        ),
        // §5.3.
        (
            "SELECT * FROM ps.x",
            &[("x", Some(&[1]), None, None, false)],
            &[],
        ),
        // §8 O-8: a function of a subquery output that nothing reads is
        // recorded, where PG 17.11's plan drops it, and a column is recorded
        // read or not.
        (
            "SELECT 1 FROM (SELECT a::int8 FROM u) s",
            &[("u", Some(&[1]), None, None, false)],
            &[INT8],
        ),
        (
            "SELECT 1 FROM (SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)) s",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            &[INT8, INT48EQ],
        ),
        // `OFFSET 0` casts its count to bigint through `int8(integer)`: the
        // same function as the cast of `a`, once.
        (
            "SELECT 1 FROM (SELECT a::int8 FROM u OFFSET 0) s",
            &[("u", Some(&[1]), None, None, false)],
            &[INT8],
        ),
        (
            "SELECT 1 FROM (SELECT a FROM u) s",
            &[("u", Some(&[1]), None, None, false)],
            &[],
        ),
        (
            "SELECT * FROM t2",
            &[("t2", Some(&[1]), None, None, false)],
            &[],
        ),
        // Card C-2a-F5 (mutant PRIV-LOCK-TOP-ONLY): a clause pushed down
        // into a FROM subquery locks the relation it owns.
        (
            "SELECT * FROM (SELECT a FROM t) s FOR UPDATE",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            &[],
        ),
        (
            "SELECT * FROM (SELECT a FROM t) s, u FOR UPDATE OF u",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1, 2]), None, Some(&[]), false),
            ],
            &[],
        ),
        // An expression subquery's own locking clause (card C-2a-F5).
        (
            "SELECT (SELECT a FROM u LIMIT 1 FOR UPDATE) FROM t",
            &[
                ("t", Some(&[]), None, None, false),
                ("u", Some(&[1]), None, Some(&[]), false),
            ],
            // `LIMIT 1` casts its count to bigint through `int8(integer)`.
            &[INT8],
        ),
    ];
    // Every mismatch is reported, not the first alone.
    let mut failures = Vec::new();
    for (sql, entries, functions) in cases {
        let statement = bind(&c, "postgres", DEFAULT_PATH, sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        if statement.privileges != expected(&c, entries, functions) {
            failures.push(format!(
                "{sql}\n      found    {:?}\n      expected {:?}",
                statement.privileges,
                expected(&c, entries, functions)
            ));
        }
        // P1: the record is a pure function of the bound statement.
        if nucleus_sql::privileges::record(&statement) != statement.privileges {
            failures.push(format!(
                "{sql}: record() differs from the statement's record"
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} record(s) differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert!(cases.len() >= 42, "{} cases", cases.len());

    // Rule e holds for every query the binder bound. A locking clause
    // written in a parenthesized arm of a set operation is that arm's query's
    // lock. PG 17.11 refuses the shape, with 0A000 `FOR UPDATE is not
    // allowed with UNION/INTERSECT/EXCEPT` (observed on 17.11 by card C-2b's
    // finishing run, `x3`), where the binder binds it: card C-2a-F6's to
    // refuse (card C-2b's ESCALATE 3). While the binder binds it, the record
    // holds the lock like any other; these rows are read only for a statement
    // that binds, so that refusing the shape, as PG 17.11 does, breaks nothing
    // (the rows then read nothing).
    let arms: &[(&str, &[Entry], &[Fun])] = &[
        (
            "(SELECT a FROM t FOR UPDATE) UNION SELECT a FROM u",
            &[
                ("t", Some(&[1]), None, Some(&[]), false),
                ("u", Some(&[1]), None, None, false),
            ],
            &[],
        ),
        (
            "SELECT a FROM t UNION (SELECT a FROM u FOR UPDATE)",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, Some(&[]), false),
            ],
            &[],
        ),
        (
            "SELECT a FROM t UNION ALL (SELECT a FROM u FOR SHARE) ORDER BY 1",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, Some(&[]), false),
            ],
            &[],
        ),
        (
            "SELECT * FROM ((SELECT a FROM t FOR UPDATE) UNION ALL SELECT a FROM u) s",
            &[
                ("t", Some(&[1]), None, Some(&[]), false),
                ("u", Some(&[1]), None, None, false),
            ],
            &[],
        ),
    ];
    for (sql, entries, functions) in arms {
        if let Ok(statement) = bind(&c, "postgres", DEFAULT_PATH, sql) {
            assert_eq!(
                statement.privileges,
                expected(&c, entries, functions),
                "{sql}"
            );
        }
    }

    // P1: the record is built for no role. A statement bound by other
    // roles, whose grants differ, has the same record.
    let by_roles: [(&str, &[&str]); 3] = [
        ("SELECT a FROM pt", &["r1", "r3", "r7"]),
        ("SELECT * FROM ps.x", &["r9"]),
        ("SELECT b FROM t JOIN u USING (a)", &["r5", "r5m"]),
    ];
    for (sql, roles) in by_roles {
        let reference = bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        for role in roles {
            assert_eq!(
                bind(&c, role, DEFAULT_PATH, sql).unwrap().privileges,
                reference.privileges,
                "{sql} as {role}"
            );
        }
    }
}
