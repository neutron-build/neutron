//! I-PRIV-RECORD in double form (card C-2b; docs/C-2-binder.md §5.1, §5.2):
//! the exact privilege record of every statement of §5.2 (the `…` pairs
//! expanded), of §5.3, of §8 O-8 and of the lock pairs of card C-2a-F5, bound
//! as `postgres`: each relation entry in range-table order, with its column
//! sets, and the functions in order of first use. The record is the one
//! binding made, read from the bound statement; no role is checked here
//! (that is `t_priv_check`).
//!
//! Card C-2c (QUEUE rows C-2a-F4, C-2a-F6, C-2b-F1 and C-2b-F2) made the
//! binder keep what these records read: §5.2's two pairs that read the
//! target by name inside ON CONFLICT DO UPDATE, `… SET b = t.b || 'y'` and
//! `… SET b = 'z' WHERE t.c > 0` (`t`: SELECT {a, b} / {a, c}, INSERT {a, b},
//! UPDATE {b}, with the functions `textcat` / `int84gt`); an ANY/ALL array
//! operand; and the joins of UPDATE … FROM and DELETE … USING items. A locking
//! clause in an arm of a set operation fails at binding (§4), so no statement
//! of that shape has a record (`tests/bind_surface.rs` holds those pairs).
//!
//! Card C-2d (QUEUE rows C-2c-F1 to C-2c-F5) made the binder keep two more:
//! the joins of a parenthesized join on the right of a join (verdict C-2c's
//! N1 to N9, observed on PG 17.11 by that gate), and the coercion of an
//! ANY/ALL operand, of `IN (subquery)` and of an array cast, with its
//! function (the gate's P2a and P2d, and the drafter's P3c, R3, P3h, R5,
//! R6, P3e, R1, P3f and P3g, observed on PG 17.11). The lock under a DML
//! join's ON and the lone parenthesized locking shapes have their records
//! here too, for the gate's mutants Y4 and Y1.
//!
//! Card C-2e (QUEUE row C-2d-F1) made the binder keep one more: the length
//! coercion of an array type's elements, in a cast, a typed constant, an
//! element cast to its array or an ANY operand's array (verdict C-2d's
//! finding, the C-2d gate's A13 to A16 and the drafter's rows, observed on
//! PG 17.11). The scalar forms and the §8 O-8 rows are here with them.
//!
//! Card C-2f (QUEUE rows C-2e-F1 and C-2e-F2; verdict C-2e's S1 to S3): the
//! length node of a typed NULL cast to a typmod'd array, and of an outer cast
//! over a common type with an unknown input; the clause of an INSERT's
//! general VALUES source, read and called; and the record of an aggregate
//! over a subquery with columns of its own.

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
const MAX: Fun = (2116, "max");
const TEXTCAT: Fun = (1258, "textcat");
const F1: Fun = (61_000, "f1");
const TEXTEQ: Fun = (67, "texteq");
// The length functions of §3.1's same-type rows, as a 42501 names them
// (card C-2e, QUEUE row C-2d-F1): `varchar(character varying, integer,
// boolean)`, `numeric(numeric, integer)`, `interval(interval, integer)` and
// `timestamp(timestamp without time zone, integer)`. The second is not
// `NUMERIC` above, `numeric(integer)`, the cast of an integer, which shares
// its name.
const VARCHAR: Fun = (669, "varchar");
const NUMERIC_LENGTH: Fun = (1703, "numeric");
const INTERVAL: Fun = (1200, "interval");
const TIMESTAMP: Fun = (1961, "timestamp");
// `count("any")`, the count of an argument, where `COUNT` above is the
// zero-argument `count()` that `count(*)` calls, and `max(text)`, the max of
// a varchar argument converted to text (card C-2f).
const COUNT_ANY: Fun = (2147, "count");
const MAX_TEXT: Fun = (2129, "max");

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
        // As `r7`: the target by its name inside DO UPDATE's SET and WHERE
        // (card C-2c, QUEUE row C-2a-F6).
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = t.b || 'y'",
            &[("t", Some(&[1, 2]), Some(&[1, 2]), Some(&[2]), false)],
            &[TEXTCAT],
        ),
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z' WHERE t.c > 0",
            &[("t", Some(&[1, 3]), Some(&[1, 2]), Some(&[2]), false)],
            &[INT84GT],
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
        // Verdict C-2b's R-1 (card C-2c, QUEUE row C-2b-F1): the array of an
        // ANY or ALL operand stays in the statement, with its reads and calls.
        (
            "SELECT a FROM pt WHERE a = ANY (ARRAY[b])",
            &[("pt", Some(&[1, 2]), None, None, false)],
            &[INT4EQ],
        ),
        (
            "SELECT a FROM pt WHERE a = ALL (ARRAY[b, 1])",
            &[("pt", Some(&[1, 2]), None, None, false)],
            &[INT4EQ],
        ),
        (
            "SELECT a = ANY (ARRAY[b]) FROM pt",
            &[("pt", Some(&[1, 2]), None, None, false)],
            &[INT4EQ],
        ),
        (
            "SELECT a FROM pt WHERE a = ANY (ARRAY[f1()])",
            &[("pt", Some(&[1]), None, None, false)],
            &[INT4EQ, F1],
        ),
        (
            "SELECT a FROM pt WHERE a = ANY (ARRAY[1, 2])",
            &[("pt", Some(&[1]), None, None, false)],
            &[INT4EQ],
        ),
        // Verdict C-2b's R-2 (card C-2c): the joins of UPDATE … FROM and
        // DELETE … USING items stay in the statement: their ON conditions'
        // reads and calls, and their USING comparisons' function.
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "DELETE FROM t USING u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt ON f1() = 1 WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
            ],
            &[INT4EQ, F1],
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = pt.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        // The control: the same join in a SELECT.
        (
            "SELECT 1 FROM t, u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt USING (a)",
            &[
                ("t", None, None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "DELETE FROM t USING u JOIN pt USING (a)",
            &[
                ("t", None, None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        // Verdict C-2b's C-2b-F2 (card C-2c): a column read in a JOIN ON
        // condition, in GROUP BY, in HAVING and in ORDER BY, which gate
        // mutants G1 and G2 skip. The gate's probe gave the first, third,
        // fourth and fifth records.
        (
            "SELECT d FROM t JOIN u ON t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT d FROM t LEFT JOIN u ON u.a > 0",
            &[
                ("t", Some(&[]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            &[INT4GT],
        ),
        (
            "SELECT d FROM u ORDER BY a",
            &[("u", Some(&[1, 2]), None, None, false)],
            &[],
        ),
        (
            "SELECT count(*) FROM u GROUP BY a",
            &[("u", Some(&[1]), None, None, false)],
            &[COUNT],
        ),
        (
            "SELECT count(*) FROM u HAVING max(a) > 0",
            &[("u", Some(&[1]), None, None, false)],
            &[INT4GT, MAX, COUNT],
        ),
        // `count(*)` is bigint: `bigint > integer` is `int84gt` (§3.5, step 2).
        (
            "SELECT count(*) FROM u HAVING count(*) > 0",
            &[("u", Some(&[]), None, None, false)],
            &[INT84GT, COUNT],
        ),
        (
            "SELECT d FROM u GROUP BY d ORDER BY d",
            &[("u", Some(&[2]), None, None, false)],
            &[],
        ),
        // Card C-2d, follow-up C-2c-F1 (verdict C-2c's N pairs; PG 17.11,
        // the gate's `pg/c2c.out`): the ON condition and the USING
        // comparisons of a parenthesized join on the right of a join stay in
        // the FROM item, in a SELECT and in an UPDATE … FROM or DELETE …
        // USING item, with every read, call and lock under them. The
        // controls read the column `r1`'s grant of `pt (a)` covers.
        (
            "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.b) ON t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.a) ON t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT 1 FROM t JOIN (u JOIN pt ON f1() = 1) ON t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
            ],
            &[INT4EQ, F1],
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("np", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN (np JOIN pt ON np.a = pt.a) ON u.a = np.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("np", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "DELETE FROM t USING u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("np", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "DELETE FROM t USING u JOIN (np JOIN pt ON np.a = pt.a) ON u.a = np.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("np", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        // The nested join's USING comparison is recorded: the doc's rule
        // (§5.1, §8 O-8), where PG 17.11 runs the statement by a merge join.
        (
            "SELECT 1 FROM t JOIN (u JOIN pt USING (a)) ON true",
            &[
                ("t", Some(&[]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        // A left-nested join was kept at the base too: a control.
        (
            "SELECT 1 FROM (u JOIN pt ON u.a = pt.b) JOIN t ON t.a = u.a",
            &[
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
                ("t", Some(&[1]), None, None, false),
            ],
            &[INT4EQ],
        ),
        // Nested two deep, and a subquery in the nested join's ON.
        (
            "SELECT 1 FROM t JOIN (u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a) ON t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("np", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = (SELECT b FROM pt LIMIT 1)) ON t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            &[INT4EQ, INT8],
        ),
        // A right-nested join whose ON holds a locking clause: the lock
        // stays in the subquery's query, as rule e reads it (the range
        // table's third `t` is the subquery's).
        (
            "SELECT 1 FROM cp JOIN (t JOIN t t2 ON t.a = (SELECT a FROM t LIMIT 1 FOR UPDATE)) ON true",
            &[
                ("cp", Some(&[]), None, None, false),
                ("t", Some(&[1]), None, None, false),
                ("t", Some(&[]), None, None, false),
                ("t", Some(&[1]), None, Some(&[]), false),
            ],
            &[INT4EQ, INT8],
        ),
        (
            "SELECT 1 FROM cp JOIN (t JOIN t t2 ON t.a = (SELECT a FROM t LIMIT 1)) ON true",
            &[
                ("cp", Some(&[]), None, None, false),
                ("t", Some(&[1]), None, None, false),
                ("t", Some(&[]), None, None, false),
                ("t", Some(&[1]), None, None, false),
            ],
            &[INT4EQ, INT8],
        ),
        // The gate's mutant Y4: the lock in a subquery under a DML join's
        // ON (PG 17.11, `pg/c2c.out` J9lock and the drafter's J9lockU), and
        // its controls.
        (
            "DELETE FROM t USING u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1 FOR UPDATE) WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
                ("pt", Some(&[1]), None, Some(&[]), false),
            ],
            &[INT4EQ, INT8],
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1 FOR UPDATE) WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
                ("pt", Some(&[1]), None, Some(&[]), false),
            ],
            &[INT4EQ, INT8],
        ),
        (
            "DELETE FROM t USING u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1) WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            &[INT4EQ, INT8],
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1) WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            &[INT4EQ, INT8],
        ),
        // The gate's mutant Y1: the lone parenthesized locking shapes bind
        // (PG 17.11, `pg/c2c.out` T9a, T9b, T9d), and their lock is recorded.
        (
            "(SELECT a FROM t FOR UPDATE)",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            &[],
        ),
        (
            "SELECT * FROM ((SELECT a FROM t FOR UPDATE)) s",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            &[],
        ),
        (
            "(SELECT * FROM (SELECT a FROM t FOR UPDATE) x) UNION SELECT a FROM u",
            &[
                ("t", Some(&[1]), None, Some(&[]), false),
                ("u", Some(&[1]), None, None, false),
            ],
            &[],
        ),
        // Card C-2d, follow-up C-2c-F1 (the gate's P2a and P2d, `pg/c2c2.out`;
        // PG 17.11's `make_scalar_array_op`): an ANY/ALL array operand takes
        // the operator's right input type, and the element cast's function is
        // recorded, with every read and call inside the array.
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            &[NUMERIC_EQ, NUMERIC],
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[1, 2])",
            &[("tv", Some(&[2]), None, None, false)],
            &[NUMERIC_EQ, NUMERIC],
        ),
        (
            "SELECT 1 FROM tv WHERE n = ALL (ARRAY[i])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            &[NUMERIC_EQ, NUMERIC],
        ),
        (
            "SELECT 1 FROM tv WHERE n = SOME (ARRAY[i])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            &[NUMERIC_EQ, NUMERIC],
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i + 1])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            &[NUMERIC_EQ, NUMERIC, INT4PL],
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[(SELECT i FROM tv LIMIT 1)])",
            &[
                ("tv", Some(&[2]), None, None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            &[NUMERIC_EQ, NUMERIC, INT8],
        ),
        // A WHERE clause before the FROM items' joins: the functions are in
        // order of first use, as `for_each_expr` visits them.
        (
            "SELECT 1 FROM t JOIN tv ON t.b = ANY (ARRAY[tv.tx]) WHERE tv.n = ANY (ARRAY[tv.i])",
            &[
                ("t", Some(&[2]), None, None, false),
                ("tv", Some(&[2, 3, 4]), None, None, false),
            ],
            &[NUMERIC_EQ, NUMERIC, TEXTEQ],
        ),
        // The same rule in PG17's second place: a subquery operand's one
        // output is coerced inside its query (the drafter's P3e and R1).
        (
            "SELECT 1 FROM tv WHERE n = ANY (SELECT i FROM tv)",
            &[
                ("tv", Some(&[2]), None, None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            &[NUMERIC_EQ, NUMERIC],
        ),
        (
            "SELECT 1 FROM tv WHERE n IN (SELECT i FROM tv)",
            &[
                ("tv", Some(&[2]), None, None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            &[NUMERIC_EQ, NUMERIC],
        ),
        // An array cast keeps its element cast's function (the drafter's
        // P3f and P3g; P3g is §8 O-8's kind, dropped by PG17's plan).
        (
            "SELECT ARRAY[i]::numeric[] FROM tv",
            &[("tv", Some(&[3]), None, None, false)],
            &[NUMERIC],
        ),
        (
            "SELECT 1 FROM (SELECT ARRAY[i]::numeric[] FROM tv) s",
            &[("tv", Some(&[3]), None, None, false)],
            &[NUMERIC],
        ),
        // The controls: an IN list, the left operand's cast, the array's own
        // element cast and a scalar subquery's were recorded at the base too.
        (
            "SELECT 1 FROM tv WHERE n IN (i)",
            &[("tv", Some(&[2, 3]), None, None, false)],
            &[NUMERIC_EQ, NUMERIC],
        ),
        (
            "SELECT 1 FROM tv WHERE i = ANY (ARRAY[n])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            &[NUMERIC_EQ, NUMERIC],
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i, n])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            &[NUMERIC_EQ, NUMERIC],
        ),
        (
            "SELECT 1 FROM tv WHERE n = (SELECT i FROM tv LIMIT 1)",
            &[
                ("tv", Some(&[2]), None, None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            &[NUMERIC_EQ, NUMERIC, INT8],
        ),
        // No cast where the element already is the operator's right input:
        // `int84eq(bigint, integer)` takes `int4` as it is (the drafter's
        // P4a), and the join of P2e needs none.
        (
            "SELECT 1 FROM t JOIN (u JOIN tv ON u.a = tv.i) ON true",
            &[
                ("t", Some(&[]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            &[INT4EQ],
        ),
        (
            "SELECT 1 FROM t WHERE c = ANY (ARRAY[a])",
            &[("t", Some(&[1, 3]), None, None, false)],
            &[INT84EQ],
        ),
        // Card C-2e, follow-up C-2d-F1 (verdict C-2d's finding; the C-2d
        // gate's A13 to A16, `pg/g2d.out` and `g2d2.out`, and the drafter's
        // `C-2e-card/pg/c2e.out` to `c2e6.out`, observed on PG 17.11): a
        // cast, a typed constant, an element cast to its array or an ANY
        // operand's array, to an array type with another typmod, keeps the
        // length coercion of the element type: §3.4's node over the array
        // value, with the element type's same-type row's function, which
        // §5.1's rule g records. The record is the same for every role; the
        // check of each is in `t_priv_check`.
        (
            "SELECT ARRAY[v]::varchar(2)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT CAST(ARRAY[v] AS varchar(2)[]) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT 1 FROM tv WHERE ARRAY[v]::varchar(2)[] IS NOT NULL",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        ("SELECT ARRAY['abc']::varchar(2)[]", &[], &[VARCHAR]),
        ("SELECT '{abc}'::varchar(2)[]", &[], &[VARCHAR]),
        ("SELECT ARRAY['abc']::varchar(3)[]", &[], &[VARCHAR]),
        ("SELECT '{abc}'::varchar(3)[]", &[], &[VARCHAR]),
        (
            "SELECT v::varchar(2)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT v::varchar(3)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT ARRAY[i]::varchar(2)[] FROM tv",
            &[("tv", Some(&[3]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT 1 FROM tv ORDER BY ARRAY[v]::varchar(2)[]",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        // The array's own cast, written in an ANY operand: beside the
        // operator's function.
        (
            "SELECT 1 FROM tv WHERE v = ANY (ARRAY[v]::varchar(2)[])",
            &[("tv", Some(&[1]), None, None, false)],
            &[TEXTEQ, VARCHAR],
        ),
        ("VALUES ('{abc}'::varchar(2)[])", &[], &[VARCHAR]),
        (
            "SELECT ARRAY[n]::numeric(3,1)[] FROM tv",
            &[("tv", Some(&[2]), None, None, false)],
            &[NUMERIC_LENGTH],
        ),
        ("SELECT '{1.0}'::numeric(3,1)[]", &[], &[NUMERIC_LENGTH]),
        (
            "SELECT ARRAY['1 day 01:02:03.456'::interval]::interval(1)[]",
            &[],
            &[INTERVAL],
        ),
        ("SELECT '{1 day}'::interval(1)[]", &[], &[INTERVAL]),
        (
            "SELECT ARRAY['2020-01-01 01:02:03.456'::timestamp]::timestamp(0)[]",
            &[],
            &[TIMESTAMP],
        ),
        (
            "SELECT '{2020-01-01 00:00:00}'::timestamp(0)[]",
            &[],
            &[TIMESTAMP],
        ),
        // The controls: the target's typmod is the array's own, as PG17
        // `exprTypmod` reads an `ARRAY[…]`, or there is none, so
        // `coerce_type_typmod` builds nothing: no node and no function.
        (
            "SELECT ARRAY[v]::varchar(3)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        (
            "SELECT ARRAY[v]::varchar[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        (
            "SELECT COALESCE(ARRAY[v], ARRAY[v])::varchar(3)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        (
            "SELECT ARRAY[n]::numeric(5,2)[] FROM tv",
            &[("tv", Some(&[2]), None, None, false)],
            &[],
        ),
        (
            "SELECT ARRAY['1 day'::interval(1)]::interval(1)[]",
            &[],
            &[],
        ),
        // An element cast to an array of no typmod (PG17's I/O conversion).
        (
            "SELECT v::varchar[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        // §8 O-8's kind, as P3g's: PG 17.11 leaves no call in its plan of
        // either, the first a coercion to a looser typmod, the second an
        // output its plan drops. §5.1's record holds the call.
        (
            "SELECT ARRAY[v]::varchar(5)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT 1 FROM (SELECT ARRAY[v]::varchar(2)[] FROM tv) s",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        // The scalar forms: the controls, as at the base.
        (
            "SELECT v::varchar(2) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT n::numeric(3,1) FROM tv",
            &[("tv", Some(&[2]), None, None, false)],
            &[NUMERIC_LENGTH],
        ),
        (
            "SELECT ('1 day 01:02:03.456'::interval)::interval(1)",
            &[],
            &[INTERVAL],
        ),
        (
            "SELECT v::varchar(5) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT v::varchar(3) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        // An unknown element is coerced with no typmod, so the array is of
        // none and its cast builds the length node: recorded (card C-2f,
        // follow-up C-2e-F1; PG 17.11 casts the element inside the
        // constructor, the same function).
        (
            "SELECT ARRAY[v, 'x']::varchar(3)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        // A common type whose inputs differ in typmod only is of no typmod
        // (PG17 `select_common_typmod`), so no input is coerced and no length
        // function is recorded (the drafter's j1, j3, h1 and h2).
        (
            "SELECT COALESCE(v, 'q'::varchar) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        (
            "SELECT v FROM tv UNION SELECT 'q'::varchar",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        (
            "SELECT ARRAY[v] FROM tv UNION SELECT ARRAY['x'::varchar]",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        (
            "SELECT COALESCE(ARRAY[v], ARRAY['x'::varchar]) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        // Card C-2f, follow-up C-2e-F1 (verdict C-2e's S1 and S2; PG 17.11,
        // the C-2e gate's `g2e.out` H23 to H28, N2, H01 to H08, H20, H21,
        // and `g2e4.out` Q3 to Q5): a typed NULL cast to an array type with
        // a typmod gets the element's length node, of the element type's
        // row, which rule g records; the scalar typed NULL keeps none (H27).
        // A common type with an unknown input has no typmod, so the outer
        // cast builds the node, where the base gave the common type the known
        // inputs' typmod and built none; and an unknown literal input is
        // coerced with no typmod, so no length function is recorded for it
        // (T-4: `SELECT COALESCE(v, 'abcdef') FROM tv` recorded `varchar` at
        // the base). The functions are in order of first use, the outer
        // cast's node before the comparison inside the construct.
        ("SELECT NULL::varchar(2)[]", &[], &[VARCHAR]),
        ("SELECT CAST(NULL AS varchar(3)[])", &[], &[VARCHAR]),
        ("SELECT NULL::varchar[]::varchar(2)[]", &[], &[VARCHAR]),
        (
            "SELECT 1 FROM tv WHERE NULL::varchar(2)[] IS NULL",
            &[("tv", Some(&[]), None, None, false)],
            &[VARCHAR],
        ),
        ("SELECT NULL::numeric(3,1)[]", &[], &[NUMERIC_LENGTH]),
        ("SELECT NULL::varchar(2)", &[], &[]),
        (
            "SELECT (CASE WHEN v = 'a' THEN v END)::varchar(3) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR, TEXTEQ],
        ),
        (
            "SELECT (CASE WHEN v = 'a' THEN v ELSE NULL END)::varchar(3) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR, TEXTEQ],
        ),
        (
            "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION SELECT NULL) s",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT x::varchar(3)[] FROM (SELECT ARRAY[v, NULL] AS x FROM tv) s",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT column1::varchar(3) FROM (VALUES ((SELECT v FROM tv LIMIT 1)), (NULL)) s",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR, INT8],
        ),
        (
            "SELECT GREATEST(v, NULL)::varchar(3) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[VARCHAR],
        ),
        (
            "SELECT COALESCE(v, 'abcdef') FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            &[],
        ),
        // Card C-2f, follow-up C-2e-F2 (verdict C-2e's S3; PG 17.11, the
        // C-2e gate's `g2e.out` I01 to I03, I09 to I11): an INSERT's VALUES
        // source with an ORDER BY, a LIMIT or an OFFSET is a general query,
        // and what its clauses read and call is recorded: the target's entry
        // first, in range-table order, then the clause's.
        (
            "INSERT INTO t(a) VALUES (21) ORDER BY (SELECT count(c) FROM t)",
            &[
                ("t", None, Some(&[1]), None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            &[COUNT_ANY],
        ),
        (
            "INSERT INTO t(a) VALUES (3) LIMIT (SELECT count(c) FROM t)",
            &[
                ("t", None, Some(&[1]), None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            &[COUNT_ANY],
        ),
        (
            "INSERT INTO t(a) VALUES (4) OFFSET (SELECT count(c) FROM t)",
            &[
                ("t", None, Some(&[1]), None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            &[COUNT_ANY],
        ),
        (
            "INSERT INTO t(a) VALUES (9) ORDER BY (SELECT count(*) FROM u)",
            &[
                ("t", None, Some(&[1]), None, false),
                ("u", Some(&[]), None, None, false),
            ],
            &[COUNT],
        ),
        (
            "INSERT INTO t(a) VALUES (10) ORDER BY 1 + 1",
            &[("t", None, Some(&[1]), None, false)],
            &[INT4PL],
        ),
        (
            "INSERT INTO t(a) VALUES (11) LIMIT 1 + 1",
            &[("t", None, Some(&[1]), None, false)],
            // `LIMIT 1 + 1` casts its int4 count to bigint through `int8(integer)`.
            &[INT8, INT4PL],
        ),
        // Card C-2f, the sweep pilot's N-1 (D-11; PG 17.11,
        // `C-2f-card/pg/c2f3.out` G01): the outer `count`'s level reads no
        // column, the inner `max` reads `tv (v)`. XX000 at the base. The
        // middle entry is the first binding's: §2.6's nesting check binds an
        // aggregate's arguments twice (card C-2a), and the first binding's
        // entry stays in the range table, read by nothing (ESCALATE, card
        // C-2f: the card's row names two entries).
        (
            "SELECT count((SELECT max(v) FROM tv)) FROM tv",
            &[
                ("tv", Some(&[]), None, None, false),
                ("tv", Some(&[]), None, None, false),
                ("tv", Some(&[1]), None, None, false),
            ],
            &[COUNT_ANY, MAX_TEXT],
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
