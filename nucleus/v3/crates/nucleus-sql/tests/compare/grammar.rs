//! What the generator writes. **A card adds its lines here:** a type to [`TYPES`], a form to
//! [`FORMS`], a statement that must fail to [`WRONG`]. A function, an operator or a cast needs no
//! line: those of the catalog are written as soon as the engine has their kernels, and an aggregate
//! in each way of [`Grammar::aggregates`].

use crate::support;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nucleus_exec::aggregates::aggregate;
use nucleus_exec::functions::{Volatility, function};
use nucleus_sql::{Catalog, SchemaId};

use crate::case::{
    Asked, Body, Case, Expr, From, Groups, Join, On, Query, Rule, Statement, Style, Table, Text,
    conjuncts, quoted,
};
use crate::engine::{Engine, Probe};

const BOOL: u32 = 16;
const INT4: u32 = 23;

/// A type and its short name, how many of its values are tame, and its values, the tame ones first. A tame value is
/// one that seldom makes a statement fail; the others are the edges. A type is written as soon as
/// the engine reads its literals. Values that a mistake could take for the same stand together.
pub const TYPES: &[(u32, &str, usize, &[&str])] = &[
    (BOOL, "bool", 2, &["t", "f"]),
    (
        INT4,
        "int4",
        6,
        &[
            "1",
            "0",
            "2",
            "-1",
            "3",
            "7",
            "10",
            "46341",
            "2147483646",
            "2147483647",
            "-2147483647",
            "-2147483648",
        ],
    ),
    (
        25,
        "text",
        5,
        &[
            "1",
            "0",
            "42",
            "-7",
            " 3 ",
            "",
            "A",
            "a",
            "a ",
            " a",
            "ab",
            "b",
            "2147483647",
            "2147483648",
            "-2147483648",
            "-2147483649",
            "0x1F",
            "-0b11",
            "0o17",
            "0x",
            "1_000",
            "1__0",
            "_1",
            "+5",
            "- 5",
            "1.0",
            "1e3",
            "t",
            "TRUE",
            "tr",
            "no",
            "of",
            "o",
            "on",
            "n",
            "ye",
            "\u{b}3\u{c}",
            "\u{b}t\u{c}",
            "NULL",
            "null",
            "'",
            "\"",
            "\\",
            "\\N",
            "a\tb",
            "a\nb",
            "3\n",
            "%",
            "_",
            "é",
            "e\u{301}",
            "ß",
            "İ",
            "٣",
            "😀",
            "\u{feff}1",
            "\u{a0}1",
            "a long text, longer than any that a cell would hold beside its length: 0123456789",
        ],
    ),
    (
        1043,
        "varchar",
        3,
        &["1", "x", "42", "", " ", "x ", "é😀", "'\\\"", "NULL"],
    ),
    (
        21,
        "int2",
        4,
        &["1", "0", "-1", "2", "181", "182", "32767", "-32768"],
    ),
    (
        20,
        "int8",
        4,
        &[
            "1",
            "0",
            "-1",
            "2",
            "2147483648",
            "-2147483649",
            "3037000500",
            "9223372036854775807",
            "-9223372036854775808",
        ],
    ),
    (
        700,
        "float4",
        4,
        &[
            "1",
            "0",
            "-1.5",
            "0.1",
            "-0",
            "NaN",
            "Infinity",
            "-Infinity",
            "3.4028235e38",
            "1e-45",
            "16777217",
        ],
    ),
    (
        701,
        "float8",
        4,
        &[
            "1",
            "0",
            "-1.5",
            "0.1",
            "-0",
            "NaN",
            "Infinity",
            "-Infinity",
            "1.7976931348623157e308",
            "5e-324",
            "9007199254740993",
            "0.30000000000000004",
        ],
    ),
    (
        1700,
        "numeric",
        5,
        &[
            "1",
            "0",
            "-1.5",
            "0.1",
            "1.00",
            "0.00",
            "NaN",
            "Infinity",
            "-Infinity",
            "32767.5",
            "-99999999.99999999",
            "9223372036854775808",
            "0.0000000000000000001",
            "99999999999999999999.99999",
            "1e40",
        ],
    ),
    (
        17,
        "bytea",
        3,
        &[
            "\\x",
            "\\x00",
            "\\x61",
            "\\xff00ff",
            "\\x6162636465666768696a6b6c6d6e6f70",
        ],
    ),
    (
        1082,
        "date",
        3,
        &[
            "2000-01-01",
            "2024-02-29",
            "1999-12-31",
            "0001-01-01 BC",
            "5874897-12-31",
            "infinity",
            "-infinity",
        ],
    ),
    (
        1083,
        "time",
        3,
        &[
            "00:00:00",
            "12:34:56.789",
            "01:00:00",
            "24:00:00",
            "23:59:59.999999",
        ],
    ),
    (
        1114,
        "timestamp",
        3,
        &[
            "2000-01-01 00:00:00",
            "2024-02-29 12:34:56.789",
            "1999-12-31 23:59:59",
            "infinity",
            "-infinity",
            "294276-12-31 23:59:59.999999",
        ],
    ),
    (
        1184,
        "timestamptz",
        3,
        &[
            "2000-01-01 00:00:00+00",
            "2024-02-29 12:34:56.789+00",
            "1999-12-31 23:59:59+05:30",
            "infinity",
            "-infinity",
        ],
    ),
    (
        1186,
        "interval",
        3,
        &[
            "0",
            "1 day",
            "1 mon -2 days 03:04:05.6",
            "30 days",
            "1 mon",
            "-1 year",
            "infinity",
            "-infinity",
            "178000000 years",
        ],
    ),
    (
        2950,
        "uuid",
        2,
        &[
            "00000000-0000-0000-0000-000000000000",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ],
    ),
    (
        3802,
        "jsonb",
        3,
        &[
            "1",
            "null",
            "{\"a\": 1}",
            "[]",
            "{}",
            "[1, \"x\", null]",
            "\"é\"",
            "1.0",
        ],
    ),
];

/// Texts that are no value of a type: 22P02 or 22003 as the statement is bound.
const BAD: &[(u32, &str)] = &[
    (INT4, "abc"),
    (INT4, ""),
    (INT4, "2147483648"),
    (INT4, "1 2"),
    (BOOL, "maybe"),
    (BOOL, ""),
    (21, "32768"),
    (20, "9223372036854775808"),
    (20, "1.0"),
    (700, "3.5e38"),
    (700, "1e-46"),
    (700, ""),
    (701, "1e309"),
    (701, "1.5x"),
    (701, "nan("),
    (1700, "1.5.5"),
    (1700, ""),
    (1700, "+nan"),
    (1700, "1e131072"),
    (1700, "1e-16384"),
];

/// The forms that are no function and no operator of the catalog: the type of the value, the
/// text, and how often. `{T}` and `{U}` are any type, the same one in the whole form; every
/// other `{…}` is the type of that name.
pub const FORMS: &[(&str, &str, usize)] = &[
    ("T", "CASE WHEN {bool} THEN {T} ELSE {T} END", 3),
    ("T", "CASE WHEN {bool} THEN {T} WHEN {bool} THEN {T} END", 2),
    (
        "T",
        "CASE {U} WHEN {U} THEN {T} WHEN {U} THEN {T} ELSE {T} END",
        2,
    ),
    ("T", "coalesce({T}, {T})", 2),
    ("T", "coalesce({T}, {T}, {T})", 1),
    ("T", "nullif({T}, {T})", 2),
    ("T", "greatest({T}, {T})", 1),
    ("T", "least({T}, {T}, {T})", 1),
    ("T", "(SELECT {T})", 1),
    ("bool", "({bool} AND {bool})", 8),
    ("bool", "({bool} OR {bool})", 8),
    ("bool", "({bool} AND {bool} AND {bool})", 3),
    ("bool", "({bool} OR {bool} OR {bool})", 3),
    ("bool", "(NOT {bool})", 6),
    ("bool", "({T} IS NULL)", 4),
    ("bool", "({T} IS NOT NULL)", 3),
    ("bool", "({bool} IS TRUE)", 2),
    ("bool", "({bool} IS NOT TRUE)", 2),
    ("bool", "({bool} IS FALSE)", 2),
    ("bool", "({bool} IS NOT FALSE)", 2),
    ("bool", "({bool} IS UNKNOWN)", 2),
    ("bool", "({bool} IS NOT UNKNOWN)", 2),
    ("bool", "({T} IS DISTINCT FROM {T})", 2),
    ("bool", "({T} IS NOT DISTINCT FROM {T})", 2),
    ("bool", "({T} BETWEEN {T} AND {T})", 2),
    ("bool", "({T} NOT BETWEEN {T} AND {T})", 2),
    ("bool", "({T} BETWEEN SYMMETRIC {T} AND {T})", 1),
    ("bool", "({T} IN ({T}))", 1),
    ("bool", "({T} IN ({T}, {T}))", 2),
    ("bool", "({T} NOT IN ({T}, {T}, {T}))", 2),
    ("bool", "({T} = ANY (ARRAY[{T}, {T}]))", 1),
    ("int4", "lcm(mod({int4}, 7), gcd({int4}, 12))", 1),
    ("int8", "abs(gcd({int8}, mod({int8}, 1000)))", 1),
    ("int2", "abs(mod({int2}, 100::smallint))", 1),
    ("float8", "sqrt(abs({float8}))", 1),
    ("float8", "trunc(round({float8}) - floor({float8}))", 1),
    ("float8", "dtrunc(dround({float8}) / 2)", 1),
    ("float8", "degrees(sign({float8}) * radians({float4}))", 1),
    ("float4", "abs({float4} * 3::real)", 1),
    ("int4", "width_bucket({float8}, -2, {float4}, 5)", 1),
    ("int4", "hashfloat8({float4} + {int4})", 1),
    ("numeric", "({numeric} * 1.50 - 0.005)", 1),
    ("numeric", "({numeric} / 3)", 1),
    ("numeric", "({int4} / 7.0 + {int8})", 1),
    ("numeric", "{numeric}::numeric(12, 3)", 1),
    ("numeric", "CAST({numeric} AS numeric(6, -2))", 1),
    ("numeric", "round({numeric}, mod({int4}, 30))", 1),
    ("numeric", "trunc(div({numeric}, 0.7), -1)", 1),
    ("numeric", "trim_scale(mod({numeric}, 2.50))", 1),
    ("numeric", "abs(floor({numeric}) - ceil({numeric}))", 1),
    ("numeric", "(sign({numeric}) * {float8}::numeric)", 1),
    ("int4", "(scale({numeric}) - min_scale({numeric}))", 1),
    ("numeric", "sqrt(abs({numeric}))", 2),
    ("numeric", "exp(mod({numeric}, 50))", 2),
    ("numeric", "ln(abs({numeric}) + 0.5)", 2),
    ("numeric", "log(abs({numeric}))", 1),
    ("numeric", "log(3.0, abs({numeric}) + {bool}::int4)", 1),
    ("numeric", "(abs({numeric}) ^ mod({numeric}, 7))", 2),
    ("numeric", "({numeric}::numeric ^ mod({int4}, 12))", 2),
    ("numeric", "power(1.0000001, {int4})", 1),
    ("numeric", "log10({int8} * {int8} + 1.5)", 2),
    ("numeric", "pow({numeric}, 3)", 2),
    (
        "numeric",
        "(numeric_ln(1.5 + abs({int4})) - numeric_sqrt(abs({numeric})))",
        1,
    ),
    (
        "numeric",
        "(numeric_log(7, 2 + abs({int4})) * numeric_exp(mod({int4}, 9)))",
        1,
    ),
    ("numeric", "numeric_power(0.5, mod({int4}, 40))", 1),
    ("numeric", "factorial(mod({int8}, 60))", 1),
    ("numeric", "gcd({numeric}, {int8} * 0.25)", 1),
    ("numeric", "lcm(round({numeric}, 3), 7.5)", 1),
    ("int4", "width_bucket({numeric}, -2.5, {int4} + 0.5, 7)", 1),
    ("int4", "hash_numeric({numeric} * 10)", 1),
    ("int8", "hash_numeric_extended({numeric}, {int8})", 1),
];

/// Whole statements that the tree of `case.rs` has no part for: the name, the tables whose columns
/// their expressions read, and the text. A `{type}` is an expression of that type; each shape
/// has one, or all its statements would be the same. The rows compare without their order, except
/// in a shape with an ORDER BY, which must settle the order of all its rows.
pub const SHAPES: &[(&str, &[&str], &str)] = &[
    ("*", &["g1"], "SELECT * FROM g1 WHERE {bool}"),
    (
        "a table's *",
        &["g1"],
        "SELECT {int4}, g1.*, {text} AS last FROM g1",
    ),
    (
        "queries in parentheses",
        &["g3"],
        "((SELECT {int4}, {bool} FROM g3 WHERE {bool}) LIMIT 3) OFFSET 1",
    ),
    (
        "LIMIT in a subquery",
        &["g3"],
        "SELECT n FROM (SELECT {int4} AS n FROM g3 LIMIT 4) v OFFSET 1 LIMIT ALL",
    ),
    (
        "columns named by an alias",
        &["g1"],
        "SELECT q.y, q.x FROM (SELECT {int4}, {text} FROM g1) AS q (x, y)",
    ),
    (
        "a value read twice",
        &["g1"],
        "SELECT v.x, v.x, v.x IS NULL FROM (SELECT {int4} AS x FROM g1 WHERE {bool}) v",
    ),
    (
        "WITH",
        &["g1"],
        "WITH w AS (SELECT {int4} AS n FROM g1) SELECT n FROM w",
    ),
    (
        "BETWEEN SYMMETRIC, a parenthesis",
        &["g1"],
        "SELECT a BETWEEN SYMMETRIC (b) AND {int4} FROM g1",
    ),
    (
        "FETCH FIRST, a parenthesis",
        &["g3"],
        "SELECT {int4} FROM g3 FETCH FIRST (1 + 1) ROWS ONLY",
    ),
    (
        "a type's name before NULL",
        &["g1"],
        "SELECT int8(NULL), int4(NULL), {int4} FROM g1",
    ),
    (
        "cross join",
        &["g1", "g2"],
        "SELECT {int4}, {bool} FROM g1, g2 WHERE {bool}",
    ),
    (
        "a join in order",
        &["g2", "g3"],
        "SELECT g3.id, g2.id, {int4} FROM g3 JOIN g2 ON g3.a = g2.b ORDER BY g3.id, g2.id",
    ),
    (
        "a left join in order",
        &["g2", "g3"],
        "SELECT g3.id, g2.id, {int4} FROM g3 LEFT JOIN g2 ON g3.a = g2.b AND {bool} \
         ORDER BY g3.id DESC, g2.id",
    ),
    (
        "ORDER BY, a column that is not shown",
        &["g3"],
        "SELECT {int4} FROM g3 WHERE {bool} ORDER BY g3.id DESC",
    ),
    (
        "ORDER BY, two columns",
        &["g3"],
        "SELECT g3.a, g3.id, {int4} FROM g3 ORDER BY g3.a DESC NULLS LAST, g3.id",
    ),
    (
        "ORDER BY and LIMIT",
        &["g3"],
        "SELECT g3.id, {text} FROM g3 WHERE {bool} ORDER BY g3.b, g3.id LIMIT 3 OFFSET 1",
    ),
    (
        "WITH TIES",
        &["g3"],
        "SELECT g3.a FROM g3 WHERE {bool} ORDER BY g3.a FETCH FIRST 2 ROWS WITH TIES",
    ),
    (
        "DISTINCT ON",
        &["g3"],
        "SELECT DISTINCT ON (g3.a) g3.a, g3.id, {int4} FROM g3 ORDER BY g3.a, g3.id",
    ),
    (
        "groups in order",
        &["g3"],
        "SELECT g3.a, count(*), count({int4}) FROM g3 GROUP BY g3.a ORDER BY g3.a",
    ),
    ("count(*)", &["g3"], "SELECT count(*) FROM g3 WHERE {bool}"),
    (
        "count of a value",
        &["g3"],
        "SELECT count({int4}), count({text}) FROM g3",
    ),
    ("sum", &["g3"], "SELECT sum({int4}) FROM g3 WHERE {bool}"),
    (
        "sum and avg of floats",
        &["g3"],
        "SELECT sum({float8}), sum({float4}), avg({float8}), avg({float4}) FROM g3 WHERE {bool}",
    ),
    (
        "groups of floats",
        &["g3"],
        "SELECT {float8}, count(*), sum(sign({float8})), max({float8}), min({float4}) FROM g3 GROUP BY 1",
    ),
    (
        "HAVING of floats",
        &["g3"],
        "SELECT g3.a, sum(sign({float8})), avg(sign({float4})) FROM g3 GROUP BY g3.a \
         HAVING sum(sign({float4})) < count(*) - '0.5'::real OR max({float8}) >= avg({int4}::float8)",
    ),
    (
        "sum and avg of numerics",
        &["g3"],
        "SELECT sum({numeric}), avg({numeric}), min({numeric}), max({numeric}), avg({int4}) FROM g3",
    ),
    (
        "groups of numerics",
        &["g3"],
        "SELECT trim_scale({numeric}), count(*), sum({numeric}), avg({numeric}) FROM g3 GROUP BY 1",
    ),
    (
        "HAVING of numerics",
        &["g3"],
        "SELECT g3.a, sum({numeric}), avg({int8}) FROM g3 GROUP BY g3.a \
         HAVING sum({numeric}) > avg({int4}) - 0.5 OR max({numeric}) <= count(*) * 1.5",
    ),
    (
        "arithmetic on sums of numerics",
        &["g3"],
        "SELECT round(avg({numeric}), 2), sum({numeric}) / count(*), sum({int8}) * 0.1 FROM g3 GROUP BY g3.b",
    ),
    (
        "GROUP BY",
        &["g3"],
        "SELECT count(*), {int4} FROM g3 WHERE {bool} GROUP BY 2",
    ),
    (
        "HAVING",
        &["g3"],
        "SELECT a FROM g3 GROUP BY a HAVING count({int4}) > 1",
    ),
    (
        "HAVING of a count",
        &["g3"],
        "SELECT {int4}, count(*) FROM g3 GROUP BY 1 HAVING count(*) > 1",
    ),
    (
        "arithmetic on a count and a sum",
        &["g3"],
        "SELECT g3.a, count(*) + 1, sum({int4}) * 2 - count({text}) FROM g3 GROUP BY g3.a \
         HAVING sum({int4}) + count(*) > 1 - count({bool})",
    ),
    (
        "HAVING of two aggregates",
        &["g3"],
        "SELECT g3.b, max({int4}) FROM g3 GROUP BY g3.b \
         HAVING count({int4}) <= count(*) AND sum({int4}) >= min({int4})",
    ),
    (
        "HAVING of an int4",
        &["g3"],
        "SELECT g3.a, count(*) FROM g3 GROUP BY g3.a HAVING max({int4}) > 0",
    ),
    (
        "HAVING without a group",
        &["g3"],
        "SELECT min({text}), count(*) FROM g3 WHERE {bool} HAVING bool_or({bool})",
    ),
    (
        "GROUP BY, two keys",
        &["g3"],
        "SELECT {text}, max({int4}), {bool} FROM g3 GROUP BY 3, 1",
    ),
    (
        "GROUP BY, a key in an expression",
        &["g3"],
        "SELECT (g3.a + 1) * 2, g3.a + 1, min({text}) FROM g3 GROUP BY g3.a + 1",
    ),
    (
        "GROUP BY without an aggregate",
        &["g3"],
        "SELECT {text} FROM g3 WHERE {bool} GROUP BY 1",
    ),
    (
        "aggregates of no row",
        &["g3"],
        "SELECT count(*), count({text}), sum({int4}), min({text}), bool_and({bool}) FROM g3 WHERE false",
    ),
    (
        "DISTINCT in an aggregate",
        &["g3"],
        "SELECT g3.a, count(DISTINCT {text}), sum(DISTINCT g3.b), avg(DISTINCT g3.b), count(*) \
         FROM g3 GROUP BY g3.a",
    ),
    (
        "an expression over aggregates",
        &["g3"],
        "SELECT max({int4}) - min({int4}), count(*), CASE WHEN bool_and({bool}) THEN min({text}) ELSE 'x' END \
         FROM g3 WHERE {bool}",
    ),
    (
        "groups of groups",
        &["g3"],
        "SELECT v.n, count(*), max(v.m) FROM (SELECT g3.a, count(*) AS n, max({int4}) AS m FROM g3 \
         GROUP BY g3.a) v GROUP BY v.n",
    ),
    (
        "FILTER",
        &["g3"],
        "SELECT count(*) FILTER (WHERE {bool}), sum({int4}) FROM g3",
    ),
    (
        "EXISTS",
        &["g1"],
        "SELECT {int4} FROM g1 WHERE EXISTS (SELECT 1 FROM g2 WHERE g2.a = {int4})",
    ),
    (
        "IN of a query",
        &["g1"],
        "SELECT {int4} FROM g1 WHERE {int4} IN (SELECT a FROM g2)",
    ),
    (
        "a correlated value",
        &["g1"],
        "SELECT (SELECT g2.a FROM g2 WHERE g2.id = {int4} LIMIT 1) FROM g1",
    ),
];

/// Statements that are asked as they stand, in the first world and in each with a long table. The
/// long ones are of more rows than a batch (1,024) has, and show those where one batch ends.
pub const FIXED: &[(&str, &str)] = &[
    (
        "a NULL condition ends the row",
        "SELECT id FROM g1 WHERE a > NULL AND b / 0 > 1",
    ),
    ("a literal of a bigint", "SELECT id FROM g1 OFFSET '1'"),
    (
        "GROUP BY of no row",
        "SELECT a, count(*), max(b) FROM g3 WHERE b IS NULL AND b > 0 GROUP BY a",
    ),
    (
        "a sum and an average of averages",
        "SELECT sum(v.x) FROM (SELECT avg(a) AS x FROM g1 GROUP BY b) v",
    ),
    (
        "a sum and an average of averages",
        "SELECT avg(v.x) FROM (SELECT avg(a) AS x FROM g1 GROUP BY b) v",
    ),
    (
        "groups of a join with an empty side",
        "SELECT l.a, count(*), count(r.id), sum(r.a), min(r.s) FROM g1 AS l LEFT JOIN g0 AS r \
         ON l.a = r.a GROUP BY l.a",
    ),
    (
        "groups of a join with an empty side",
        "SELECT a, count(*), count(DISTINCT l.id), avg(r.b) FROM g0 AS l FULL JOIN g1 AS r \
         USING (a) GROUP BY a",
    ),
    (
        "groups of a join with an empty side",
        "SELECT a, count(*) FROM g0 AS l JOIN g1 AS r USING (a) GROUP BY a",
    ),
    (
        "groups of a join with an empty side",
        "SELECT count(*), sum(a), max(r.s) FROM g1 AS l JOIN g0 AS r USING (a)",
    ),
    (
        "two errors in groups",
        "SELECT count(DISTINCT b), sum(1 / (id - 1)) FROM g1 GROUP BY 2147483645 + id",
    ),
    (
        "two errors in one row",
        "SELECT sum('3e38'::real), sum(1 / (id - 2)) FROM g1",
    ),
    (
        "groups of a long join",
        "SELECT r.a, count(*), count(DISTINCT l.id), sum(l.id), max(r.s) FROM g3 AS l \
         LEFT JOIN g1 AS r ON l.a = r.a GROUP BY r.a",
    ),
    (
        "groups of a long table",
        "SELECT id, count(*), sum(b), min(s) FROM g3 GROUP BY id OFFSET 0",
    ),
    ("a long table", "SELECT id FROM g3 WHERE id > 0"),
    (
        "a long table",
        "SELECT id, a FROM g3 WHERE id > 0 OFFSET 1015",
    ),
    (
        "a long table",
        "SELECT id, id + 1 FROM g3 WHERE id > 2 AND id <> 1027 OFFSET 1015",
    ),
    (
        "a long table",
        "SELECT v.x FROM (SELECT id AS x FROM g3 LIMIT 1030) v WHERE v.x > 1 OFFSET 1015",
    ),
    (
        "two errors in a join",
        "SELECT CASE r.id WHEN 1 THEN 1 / (r.id - 1) ELSE 2147483647 + r.id END \
         FROM g3 AS l FULL JOIN g1 AS r ON l.id = 0 - r.id",
    ),
    (
        "a long join",
        "SELECT l.id, r.id FROM g3 AS l FULL JOIN g3 AS r ON l.id = r.id + 5",
    ),
    (
        "a long join",
        "SELECT l.id, r.id FROM g1 AS l LEFT JOIN g3 AS r ON l.a = r.a AND r.id <> 1027",
    ),
];

/// The clauses of the tree of `case.rs`, each with a statement that says whether the engine has it.
pub const CLAUSES: &[(&str, &str)] = &[
    ("no FROM", "SELECT 1"),
    ("FROM table", "SELECT a FROM g1"),
    ("FROM subquery", "SELECT a FROM (SELECT a FROM g1) v"),
    ("JOIN", "SELECT 1 FROM g1 JOIN g2 ON g1.a = g2.a"),
    ("LEFT JOIN", "SELECT 1 FROM g1 LEFT JOIN g2 ON g1.a = g2.a"),
    (
        "RIGHT JOIN",
        "SELECT 1 FROM g1 RIGHT JOIN g2 ON g1.a = g2.a",
    ),
    ("FULL JOIN", "SELECT 1 FROM g1 FULL JOIN g2 ON g1.a = g2.a"),
    ("ON keys", "SELECT 1 FROM g1 JOIN g2 ON g1.a = g2.a"),
    (
        "ON keys and conditions",
        "SELECT 1 FROM g1 JOIN g2 ON g1.a = g2.a AND g1.b < g2.b",
    ),
    ("USING", "SELECT a FROM g1 JOIN g2 USING (a)"),
    (
        "NATURAL",
        "SELECT x FROM (SELECT 1 AS x) l NATURAL JOIN (SELECT 1 AS x) r",
    ),
    (
        "groups of a join",
        "SELECT g1.a, count(*) FROM g1 JOIN g2 ON g1.a = g2.a GROUP BY 1",
    ),
    (
        "aggregates of a join",
        "SELECT count(*) FROM g1 JOIN g2 ON g1.a = g2.a",
    ),
    (
        "HAVING over a join",
        "SELECT count(*) FROM g1 JOIN g2 ON g1.a = g2.a HAVING max(g1.a) > 0",
    ),
    (
        "a count in a HAVING over a join",
        "SELECT count(*) FROM g1 JOIN g2 ON g1.a = g2.a HAVING count(*) > 0",
    ),
    (
        "a float in a HAVING over a join",
        "SELECT count(*) FROM g1 JOIN g2 ON g1.a = g2.a HAVING avg(g1.a::float8) > 0",
    ),
    (
        "a float key of a join",
        "SELECT g1.a::float8, count(*) FROM g1 JOIN g2 ON g1.a = g2.a GROUP BY 1",
    ),
    (
        "a numeric in a HAVING over a join",
        "SELECT count(*) FROM g1 JOIN g2 ON g1.a = g2.a HAVING avg(g1.a) > 0.5",
    ),
    (
        "a numeric key of a join",
        "SELECT g1.a::numeric, count(*) FROM g1 JOIN g2 ON g1.a = g2.a GROUP BY 1",
    ),
    (
        "a merged column as a key",
        "SELECT a, count(*) FROM g1 JOIN g2 USING (a) GROUP BY 1",
    ),
    (
        "an aggregate of a merged column",
        "SELECT max(a) FROM g1 JOIN g2 USING (a)",
    ),
    (
        "USING over joins",
        "SELECT a FROM g1 JOIN g2 USING (a) JOIN g3 USING (a)",
    ),
    (
        "aggregates over USING over joins",
        "SELECT a, count(*) FROM g1 JOIN g2 USING (a) JOIN g3 USING (a) GROUP BY a",
    ),
    (
        "a join in a join",
        "SELECT 1 FROM g1 JOIN g2 ON g1.a = g2.a JOIN g3 ON g1.a = g3.a",
    ),
    ("WHERE", "SELECT a FROM g1 WHERE true"),
    ("VALUES", "VALUES (1)"),
    ("LIMIT", "SELECT a FROM g1 LIMIT 1"),
    ("FETCH FIRST", "SELECT a FROM g1 FETCH FIRST 1 ROWS ONLY"),
    ("OFFSET", "SELECT a FROM g1 OFFSET 1"),
    ("ORDER BY", "SELECT a FROM g1 ORDER BY 1"),
    ("DISTINCT", "SELECT DISTINCT a FROM g1"),
    ("UNION", "SELECT 1 UNION SELECT 1"),
    ("UNION ALL", "SELECT 1 UNION ALL SELECT 1"),
    ("INTERSECT", "SELECT 1 INTERSECT SELECT 1"),
    ("EXCEPT", "SELECT 1 EXCEPT SELECT 1"),
    ("INSERT", "INSERT INTO g1 SELECT * FROM g1"),
    ("UPDATE", "UPDATE g1 SET a = 1"),
    ("DELETE", "DELETE FROM g1"),
];

/// In how many recorded statements that show a row a form, a shape or a clause must be.
const LEAST: usize = 20;

/// What the engine runs, and what the recordings have of it.
#[derive(Debug, Clone, Default)]
pub struct Had {
    /// What runs, and the least number of statements that show a row: see [`Grammar::wanted`].
    pub wanted: BTreeMap<String, usize>,
    /// In how many it is that do.
    pub shown: BTreeMap<String, usize>,
    /// All that is written, run or not.
    pub written: BTreeSet<String>,
}

impl Had {
    /// Whether the recordings have too little of it: of what does not run, a statement will do.
    pub fn lacks(&self, tag: &str) -> bool {
        match self.wanted.get(tag) {
            Some(least) => self.shown.get(tag).unwrap_or(&0) < least,
            None => !self.written.contains(tag),
        }
    }

    fn show(&mut self, case: &Case) {
        for tag in &case.tags {
            *self.shown.entry(tag.clone()).or_default() += 1;
        }
    }
}

/// What must fail while it is bound: the name, where it stands (`item`, `where`, or `all` for the
/// whole statement) and the text. `{t}` is a table and `{c}` a column of it.
pub const WRONG: &[(&str, &str, &str)] = &[
    ("unknown column", "item", "nosuch"),
    ("unknown column of a table", "item", "{t}.nosuch"),
    ("unknown function", "item", "nosuch(1)"),
    ("wrong number of arguments", "item", "int4pl(1)"),
    ("unknown schema", "item", "nosuch.{t}.{c}"),
    ("no operator", "where", "(true > 1)"),
    ("no cast", "item", "CAST(true AS date)"),
    (
        "CASE of two types",
        "item",
        "CASE WHEN true THEN 1 ELSE true END",
    ),
    ("coalesce of two types", "item", "coalesce(1, true)"),
    ("WHERE of an integer", "where", "1"),
    ("AND of an integer", "where", "(1 AND true)"),
    ("NOT of a text", "where", "(NOT 'a'::text)"),
    ("aggregate in WHERE", "where", "(count(*) > 0)"),
    ("syntax", "item", "(1 + )"),
    ("syntax of a clause", "all", "SELECT {c} FROM WHERE true"),
    ("unknown table", "all", "SELECT 1 FROM nosuch"),
    (
        "a table behind its alias",
        "all",
        "SELECT {t}.{c} FROM {t} AS q",
    ),
    (
        "ambiguous column",
        "all",
        "SELECT x FROM (SELECT 1 AS x, 2 AS x) v",
    ),
    ("VALUES of two lengths", "all", "VALUES (1), (2, 3)"),
    ("column in LIMIT", "all", "SELECT 1 FROM {t} LIMIT {c}"),
    ("text in LIMIT", "all", "SELECT 1 FROM {t} LIMIT 'a'::text"),
    (
        "aggregate of an aggregate",
        "all",
        "SELECT count(count(*)) FROM {t}",
    ),
    ("ungrouped column", "all", "SELECT {c}, count(*) FROM {t}"),
    ("star without FROM", "all", "SELECT *"),
];

/// Whether a literal is no value of its type: it fails while the statement is bound.
pub fn is_bad(ty: u32, value: &Text) -> bool {
    let bad = |text: &str| BAD.contains(&(ty, text));
    value.as_deref().is_some_and(bad)
}

/// SplitMix64: any statement is made again from its seed.
#[derive(Debug, Clone)]
pub struct Rng(pub u64);

impl Rng {
    /// The next number below `n`.
    pub fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        usize::try_from((z ^ (z >> 31)) % n.max(1) as u64).unwrap()
    }

    /// True so many times in a hundred.
    pub fn percent(&mut self, n: usize) -> bool {
        self.below(100) < n
    }

    fn pick<'a, T>(&mut self, all: &'a [T]) -> &'a T {
        &all[self.below(all.len())]
    }
}

/// The types and forms that the engine runs.
#[derive(Debug, Default)]
pub struct Grammar {
    /// The types whose literals it reads.
    pub types: Vec<u32>,
    /// Those of them whose equality joins two sides.
    pub keys: Vec<u32>,
    /// By result: the forms, and then the functions, operators and casts.
    rules: BTreeMap<u32, [Vec<Arc<Rule>>; 2]>,
    /// What the binder refuses of the catalog: written seldom, for 17.11 to say whether it does.
    odd: Vec<Arc<Rule>>,
    /// The [`FORMS`] that the engine refuses today, by result: written seldom.
    refused: BTreeMap<u32, Vec<Arc<Rule>>>,
    /// Each function of the catalog once, and the casts: asked for every pair of their values.
    sweep: Vec<Arc<Rule>>,
    swept: BTreeSet<u64>,
    /// What the catalog has and the engine has no kernel for.
    pub without_kernel: BTreeSet<String>,
    /// The aggregates of one argument or none whose values a statement can come to, each by its
    /// name and its argument's type: the OID, and the ways in which it is written.
    pub aggregates: BTreeMap<String, (u32, Vec<String>)>,
    /// The calls of those that the engine has, of values with a literal.
    calls: Vec<Arc<Rule>>,
}

/// The ways to write an aggregate of a value; `{A}` is the aggregate and `{V}` the value. None has
/// `min`, `max`, `bool_and`, `bool_or` or `every`, and no other aggregate, over a table alone
/// **with a WHERE** and without GROUP BY: 17.11 makes an ORDER BY with LIMIT 1 of each of
/// them, fenced or not, and when the value is the same in all rows it ends at the first that
/// passes, before one whose condition would raise.
const OF_A_VALUE: &[&str] = &[
    "SELECT {A}({V}), count(*) FROM g3 WHERE {bool}",
    "SELECT {A}({V}) FROM g3",
    "SELECT {A}({S}), {int4} FROM g3 GROUP BY 2",
    "SELECT g3.b, {A}({S}), count(*), {A}({S}) FROM g3 GROUP BY g3.b",
    "SELECT {A}(DISTINCT {S}), g3.a FROM g3 GROUP BY g3.a",
];

/// A value for an aggregate over rows whose order SQL leaves open: 17.11 sorts them, or joins in an
/// order of its own. The last digits of a sum of floats follow the order, so there the floats are
/// whole numbers near 0, whose sums are exact. And the greatest of 0 and -0 is the one that comes
/// last: `0 +` leaves 0 of both, and every other value as it is. So is 1 or 1.00, and which of them
/// a DISTINCT keeps.
fn settled(aggregate: &str, ty: u32) -> String {
    match (aggregate, ty) {
        ("sum" | "avg", 700) => "sign({float4})::real".to_owned(),
        ("sum" | "avg", 701) => "sign({float8})".to_owned(),
        ("max" | "min", 700) => "(0::real + {float4})".to_owned(),
        ("max" | "min", 701) => "(0::float8 + {float8})".to_owned(),
        ("sum" | "avg" | "max" | "min", 1700) => "trim_scale({numeric})".to_owned(),
        (_, ty) => format!("{{{}}}", short(ty)),
    }
}

fn type_named(name: &str) -> u32 {
    let row = TYPES.iter().find(|row| row.1 == name);
    row.unwrap_or_else(|| panic!("no type {name}")).0
}

pub fn short(ty: u32) -> &'static str {
    TYPES.iter().find(|row| row.0 == ty).map_or("", |row| row.1)
}

/// A form's text cut at its arguments.
fn rule(tag: String, ty: u32, text: &str, weight: usize, (t, u): (u32, u32)) -> Arc<Rule> {
    let mut parts = text.split('{');
    let mut pieces = vec![parts.next().unwrap().to_owned()];
    let mut args = Vec::new();
    for part in parts {
        let (name, piece) = part.split_once('}').expect("{type}");
        args.push(match name {
            "T" => t,
            "U" => u,
            name => type_named(name),
        });
        pieces.push(piece.to_owned());
    }
    Arc::new(Rule {
        tag,
        ty,
        pieces,
        args,
        weight,
    })
}

fn with_nulls(rule: &Arc<Rule>) -> Expr {
    let args = rule
        .args
        .iter()
        .map(|ty| Expr::Literal(None, *ty, Style::Plain));
    Expr::Form(Arc::clone(rule), args.collect())
}

/// The words among function names that SQL reads as something else.
const WORDS: &[&str] = &[
    "varchar",
    "numeric",
    "time",
    "timestamp",
    "interval",
    "overlay",
    "position",
    "substring",
];

impl Grammar {
    /// Ask the engine what it runs.
    pub fn new(engine: &Engine) -> Grammar {
        let mut grammar = Grammar::default();
        for (ty, _, _, values) in TYPES {
            let one = Expr::Literal(Some(values[0].to_owned()), *ty, Style::Plain);
            if engine.probe(&one) == Probe::Runs {
                grammar.types.push(*ty);
            }
        }
        let types = grammar.types.clone();
        for ty in &types {
            let name = nucleus_sql::types::format_type(nucleus_sql::PgType::bare(*ty));
            let side = |of: &str| format!("(SELECT NULL::{name} AS x) {of}");
            let sql = format!(
                "SELECT 1 FROM {} JOIN {} ON l.x = r.x",
                side("l"),
                side("r")
            );
            let params = Vec::new();
            if engine.runs(&Asked { sql, params }) {
                grammar.keys.push(*ty);
            }
        }
        for (ty, text, weight) in FORMS {
            let us: &[u32] = if text.contains("{U}") { &types } else { &[0] };
            for (t, u) in types.iter().flat_map(|t| us.iter().map(|u| (*t, *u))) {
                if !text.contains("{T}") && t != types[0] {
                    continue;
                }
                let ty = if *ty == "T" { t } else { type_named(ty) };
                let rule = rule((*text).to_owned(), ty, text, *weight, (t, u));
                if engine.probe(&with_nulls(&rule)) == Probe::Runs {
                    grammar.add(0, rule);
                } else {
                    grammar.refused.entry(ty).or_default().push(rule);
                }
            }
        }
        grammar.catalog(engine);
        grammar.every_aggregate(engine);
        for (from, to) in types.iter().flat_map(|a| types.iter().map(|b| (*a, *b))) {
            let name = nucleus_sql::types::format_type(nucleus_sql::PgType::bare(to));
            let of = short(from);
            let tag = format!("{of}::{name}");
            let rule = rule(tag.clone(), to, &format!("{{{of}}}::{name}"), 1, (0, 0));
            if from != to && engine.probe(&with_nulls(&rule)) == Probe::Runs {
                grammar.sweep.push(Arc::clone(&rule));
            }
            grammar.probed(engine, rule, tag);
        }
        grammar
    }

    fn add(&mut self, list: usize, rule: Arc<Rule>) {
        self.rules.entry(rule.ty).or_default()[list].push(rule);
    }

    fn probed(&mut self, engine: &Engine, rule: Arc<Rule>, tag: String) {
        match engine.probe(&with_nulls(&rule)) {
            Probe::Runs => self.add(1, rule),
            Probe::Waits => _ = self.without_kernel.insert(tag),
            Probe::Fails => self.odd.push(rule),
        }
    }

    /// The functions and operators of the catalog.
    fn catalog(&mut self, engine: &Engine) {
        let known = |ty: u32| TYPES.iter().any(|(oid, ..)| *oid == ty);
        let schema = SchemaId(support::PG_CATALOG);
        for (kind, name) in catalog_names() {
            if kind == "func" {
                for row in engine.catalog.functions(schema, name) {
                    let plain = !row.aggregate && !row.polymorphic && row.variadic.is_none();
                    let known = known(row.result) && row.args.iter().all(|arg| known(*arg));
                    if !plain || !known {
                        continue;
                    }
                    let args = row.args.iter().map(|arg| format!("{{{}}}", short(*arg)));
                    let args = args.collect::<Vec<_>>().join(", ");
                    let named = if WORDS.contains(&name) {
                        format!("\"{name}\"")
                    } else {
                        quoted(name)
                    };
                    let tag = format!("{name}({})", args.replace(['{', '}'], ""));
                    let rule = rule(
                        tag.clone(),
                        row.result,
                        &format!("{named}({args})"),
                        1,
                        (0, 0),
                    );
                    self.of_catalog(engine, row.id.0, rule, tag);
                }
                continue;
            }
            for arity in [1, 2] {
                for row in engine.catalog.operators(schema, name, arity) {
                    if !known(row.right)
                        || !known(row.result)
                        || row.left.is_some_and(|ty| !known(ty))
                    {
                        continue;
                    }
                    let left = row.left.map(|ty| format!("{{{}}} ", short(ty)));
                    let word = match name {
                        "~~" => "LIKE",
                        "!~~" => "NOT LIKE",
                        "~~*" => "ILIKE",
                        "!~~*" => "NOT ILIKE",
                        name => name,
                    };
                    let text = format!(
                        "({}{word} {{{}}})",
                        left.unwrap_or_default(),
                        short(row.right)
                    );
                    let tag = text.replace(['{', '}', '(', ')'], "");
                    let rule = rule(tag.clone(), row.result, &text, 3, (0, 0));
                    self.of_catalog(engine, row.function.id.0, rule, tag);
                }
            }
        }
    }

    /// The aggregates of the catalog, run or not.
    fn every_aggregate(&mut self, engine: &Engine) {
        let schema = SchemaId(support::PG_CATALOG);
        let names = catalog_names().into_iter();
        for name in names.filter_map(|(kind, name)| (kind == "func").then_some(name)) {
            for row in engine.catalog.functions(schema, name) {
                let ways: Vec<String> = match (row.aggregate, &row.args[..]) {
                    (true, []) => OF_A_VALUE[..4]
                        .iter()
                        .map(|way| {
                            let way = way.replace("{V}", "*").replace("{S}", "*");
                            way.replace("{A}", name)
                        })
                        .collect(),
                    (true, [arg]) => {
                        // `count` takes any type.
                        let any = *arg == 2276;
                        let of = |ty: &&u32| any || **ty == *arg;
                        let values = self.types.iter().filter(of);
                        let way = |ty: &u32| {
                            let (value, settled) =
                                (format!("{{{}}}", short(*ty)), settled(name, *ty));
                            let write = move |way: &&str| {
                                let way = way.replace("{A}", name).replace("{V}", &value);
                                way.replace("{S}", &settled)
                            };
                            OF_A_VALUE.iter().map(write).collect::<Vec<_>>()
                        };
                        values.flat_map(way).collect()
                    }
                    _ => continue,
                };
                let of = row.args.first().map_or("*".to_owned(), |ty| {
                    nucleus_sql::types::format_type(nucleus_sql::PgType::bare(*ty))
                });
                if !ways.is_empty() {
                    let oid = u32::try_from(row.id.0).unwrap();
                    let tag = format!("aggregate {name}({of})");
                    let values = match row.args.first() {
                        None => vec!["*".to_owned()],
                        Some(arg) => {
                            let of = |ty: &&u32| *arg == 2276 || **ty == *arg;
                            let types = self.types.iter().filter(of);
                            let ways = |ty: &u32| {
                                ["", "DISTINCT "].map(|d| format!("{d}{}", settled(name, *ty)))
                            };
                            types.flat_map(ways).collect()
                        }
                    };
                    if aggregate(oid).is_some() {
                        let call = |of: String| {
                            let text = format!("{name}({of})");
                            rule(tag.clone(), row.result, &text, 0, (0, 0))
                        };
                        self.calls.extend(values.into_iter().map(call));
                    }
                    self.aggregates.insert(tag, (oid, ways));
                }
            }
        }
    }

    fn of_catalog(&mut self, engine: &Engine, id: u64, rule: Arc<Rule>, tag: String) {
        match u32::try_from(id).ok().and_then(function) {
            // Two calls may give two answers: the card's own tests compare those.
            Some(kernel) if kernel.volatility == Volatility::Volatile => {}
            Some(_) => {
                if self.swept.insert(id) {
                    self.sweep.push(Arc::clone(&rule));
                }
                // One that is refused although its kernel is there is written like the others, for
                // the comparison to say so.
                match engine.probe(&with_nulls(&rule)) {
                    Probe::Fails => self.odd.push(rule),
                    Probe::Runs | Probe::Waits => self.add(1, rule),
                }
            }
            None => _ = self.without_kernel.insert(tag),
        }
    }

    /// What the engine runs today, so that the recordings must have it: each function, operator
    /// and cast, and in [`LEAST`] statements each form, shape and clause. Whether a form or a
    /// shape runs is asked with a few arguments, for a list of constants may wait where one of
    /// columns does not.
    pub fn wanted(&self) -> BTreeMap<String, usize> {
        let mut generator = Generator::new(self, 0);
        let world = generator.world(false);
        let engine = Engine::new(&world);
        let mut all: BTreeMap<_, _> = self.tags().into_iter().map(|tag| (tag, 1)).collect();
        let forms = FORMS.iter().map(|(_, text, _)| *text);
        for tag in forms.chain(SHAPES.iter().map(|(tag, ..)| *tag)) {
            if (0..40).any(|_| engine.runs(&generator.with(tag, &world).case().plain)) {
                all.insert(tag.to_owned(), LEAST);
            }
        }
        let there = |(_, (oid, _)): &(&String, &(u32, _))| aggregate(*oid).is_some();
        let aggregates = self.aggregates.iter().filter(there);
        all.extend(aggregates.map(|(tag, _)| (tag.clone(), LEAST)));
        for (tag, sql) in CLAUSES {
            let (sql, params) = ((*sql).to_owned(), Vec::new());
            if engine.runs(&Asked { sql, params }) {
                all.insert((*tag).to_owned(), LEAST);
            }
        }
        all
    }
}

impl Grammar {
    /// The names of the functions, operators and casts that are written.
    pub fn tags(&self) -> BTreeSet<String> {
        self.rules
            .values()
            .flat_map(|lists| &lists[1])
            .map(|rule| rule.tag.clone())
            .collect()
    }
}

/// Each name of a function or operator in the committed rows, once.
fn catalog_names() -> BTreeSet<(&'static str, &'static str)> {
    let files = [
        include_str!("../support/pg17_fixture.tsv"),
        include_str!("../support/pg17_families.tsv"),
        include_str!("../support/pg17_aggregates.tsv"),
        support::FUNCTIONS,
    ];
    let line = |line: &'static str| {
        let mut fields = line.split('\t');
        let kind = fields
            .next()
            .filter(|kind| ["func", "oper"].contains(kind))?;
        Some((kind, fields.nth(2)?))
    };
    files
        .iter()
        .flat_map(|file| file.lines())
        .filter_map(line)
        .collect()
}

type Scope = Vec<(String, u32)>;

fn select(items: Vec<(Expr, Option<String>)>, from: From, filter: Option<Expr>) -> Statement {
    let body = Body::Select {
        distinct: false,
        items,
        from,
        filter,
        groups: None,
    };
    Statement::Query(Query {
        body,
        order: Vec::new(),
        limit: None,
        offset: None,
    })
}

/// The tables of a world, and what they are read by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct World(pub Vec<Table>);

/// One stream of tables and statements.
#[derive(Debug)]
pub struct Generator<'a> {
    grammar: &'a Grammar,
    rng: Rng,
}

impl<'a> Generator<'a> {
    /// The stream of a seed.
    pub fn new(grammar: &'a Grammar, seed: u64) -> Generator<'a> {
        let rng = Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D));
        Generator { grammar, rng }
    }

    fn value(&mut self, ty: u32, tame: bool) -> Text {
        if self.rng.percent(12) {
            return None;
        }
        let row = TYPES.iter().find(|row| row.0 == ty);
        let (_, _, calm, values) = row.filter(|_| self.grammar.types.contains(&ty))?;
        let of = if tame { &values[..*calm] } else { values };
        Some((*self.rng.pick(of)).to_owned())
    }

    /// Tables: one without a row, small ones, and one of more rows than a batch when `big`.
    pub fn world(&mut self, big: bool) -> World {
        let mut tables = Vec::new();
        for (name, least, more) in [("g0", 0, 1), ("g1", 3, 5), ("g2", 1, 12), ("g3", 5, 4)] {
            let mut columns = vec![
                ("id", INT4, true),
                ("a", INT4, true),
                ("b", INT4, false),
                ("s", 25, true),
            ];
            let names = ["Mixed Case", "select", "f", "h"];
            for name in &names[..self.rng.below(5)] {
                let ty = *self.rng.pick(&self.grammar.types);
                columns.push((name, ty, self.rng.percent(40)));
            }
            let count = if big && name == "g3" {
                1100
            } else {
                least + self.rng.below(more)
            };
            let row = |n: usize| {
                let id = Some((n + 1).to_string());
                let rest = columns[1..]
                    .iter()
                    .map(|(_, ty, tame)| self.value(*ty, *tame));
                std::iter::once(id).chain(rest).collect()
            };
            tables.push(Table {
                name: name.to_owned(),
                rows: (0..count).map(row).collect(),
                columns: columns
                    .iter()
                    .map(|(name, ty, _)| ((*name).to_owned(), *ty))
                    .collect(),
            });
        }
        World(tables)
    }

    fn leaf(&mut self, ty: u32, scope: &Scope) -> Expr {
        let columns: Vec<_> = scope.iter().filter(|(_, of)| *of == ty).collect();
        if !columns.is_empty() && self.rng.percent(72) {
            let (name, ty) = (*self.rng.pick(&columns)).clone();
            return Expr::Column(name, ty);
        }
        let style = match self.rng.below(20) {
            0..11 => Style::Plain,
            11..13 => Style::Cast,
            13..15 => Style::Bare,
            _ => Style::Param,
        };
        let tame = self.rng.percent(75);
        Expr::Literal(self.value(ty, tame), ty, style)
    }

    fn expr(&mut self, ty: u32, depth: usize, scope: &Scope) -> Expr {
        if depth == 0 || self.rng.percent(20) {
            return self.leaf(ty, scope);
        }
        let grammar = self.grammar;
        if let Some(rules) = grammar.refused.get(&ty).filter(|_| self.rng.percent(1)) {
            let rule = self.rng.pick(rules);
            return self.form(rule, depth, scope);
        }
        let none = [Vec::new(), Vec::new()];
        let rules = grammar.rules.get(&ty).unwrap_or(&none);
        let list = &rules[usize::from(self.rng.percent(55))];
        if list.is_empty() {
            return self.leaf(ty, scope);
        }
        let mut at = self.rng.below(list.iter().map(|rule| rule.weight).sum());
        let rule = list.iter().find(|rule| {
            let here = at < rule.weight;
            at = at.saturating_sub(rule.weight);
            here
        });
        self.form(rule.unwrap(), depth, scope)
    }

    fn form(&mut self, rule: &Arc<Rule>, depth: usize, scope: &Scope) -> Expr {
        let args = rule.args.iter().map(|ty| self.expr(*ty, depth - 1, scope));
        Expr::Form(Arc::clone(rule), args.collect())
    }

    fn any_type(&mut self) -> u32 {
        let results: Vec<u32> = self.grammar.rules.keys().copied().collect();
        if self.rng.percent(60) {
            return *self.rng.pick(&[INT4, INT4, BOOL, 25]);
        }
        *self.rng.pick(&results)
    }

    /// The count of a LIMIT or an OFFSET, which reads no column.
    fn number(&mut self) -> Expr {
        let small = self.rng.below(5).to_string();
        match self.rng.below(20) {
            0 => Expr::Literal(Some("-1".to_owned()), INT4, Style::Plain),
            1 => Expr::Literal(None, INT4, Style::Plain),
            2..5 => self.expr(INT4, 2, &Vec::new()),
            5..9 => Expr::Literal(Some(small), INT4, Style::Param),
            _ => Expr::Literal(Some(small), INT4, Style::Plain),
        }
    }

    /// A query and its columns; of the types that are `wanted`, when they are given.
    fn query(&mut self, world: &World, depth: usize, wanted: Option<&[u32]>) -> (Query, Scope) {
        let chosen: Vec<u32> = match wanted {
            Some(types) => types.to_vec(),
            None => (0..1 + self.rng.below(4))
                .map(|_| self.any_type())
                .collect(),
        };
        let nested = depth < 3;
        let deep = 1 + self.rng.below(3);
        let mut columns: Scope = Vec::new();
        let body = if self.rng.percent(4) && depth > 0 {
            let word = *self
                .rng
                .pick(&["UNION", "UNION ALL", "INTERSECT", "EXCEPT"]);
            let (left, scope) = self.query(world, depth - 1, Some(&chosen));
            let (right, _) = self.query(world, 0, Some(&chosen));
            columns = scope;
            Body::Set(word, Box::new(left), Box::new(right))
        } else if self.rng.percent(9) {
            let none = Vec::new();
            let mut row = |_| {
                chosen
                    .iter()
                    .map(|ty| self.expr(*ty, deep - 1, &none))
                    .collect()
            };
            let rows = (0..4).map(&mut row).collect::<Vec<_>>();
            let count = 1 + self.rng.below(4);
            let name = |(n, ty): (usize, &u32)| (format!("column{}", n + 1), *ty);
            columns.extend(chosen.iter().enumerate().map(name));
            Body::Values(rows.into_iter().take(count).collect())
        } else {
            let (from, scope) = self.from(world, depth);
            let mut items = Vec::new();
            for (n, ty) in chosen.iter().enumerate() {
                let alias = nested || self.rng.percent(50);
                let names = ["x", "a", "id", "Mixed Case", "y"];
                let alias = alias.then(|| format!("{}{n}", names[self.rng.below(5)]));
                if let Some(alias) = &alias {
                    columns.push((alias.clone(), *ty));
                }
                items.push((self.expr(*ty, deep, &scope), alias));
            }
            let none = Vec::new();
            let scope = if self.rng.percent(8) { &none } else { &scope };
            let deep = 1 + self.rng.below(3);
            let filter = self.rng.percent(55).then(|| self.expr(BOOL, deep, scope));
            let distinct = self.rng.percent(3);
            Body::Select {
                distinct,
                items,
                from,
                filter,
                groups: None,
            }
        };
        let mut query = Query {
            body,
            order: Vec::new(),
            limit: None,
            offset: None,
        };
        if self.rng.percent(4) {
            let words = ["", " DESC", " NULLS FIRST", " DESC NULLS LAST"];
            query.order = chosen.iter().map(|_| *self.rng.pick(&words)).collect();
        }
        // What the ends leave is open where the order is.
        if query.ordered() {
            if self.rng.percent(25) {
                let limit = self.number();
                // Of the counts in parentheses, which the parser refuses today, a few.
                let plain = matches!(&limit, Expr::Literal(Some(n), _, Style::Plain) if n != "-1");
                let fetch = self.rng.percent(if plain { 25 } else { 3 });
                query.limit = Some((limit, fetch));
            }
            query.offset = self.rng.percent(15).then(|| self.number());
        }
        (query, columns)
    }

    /// One side of a join, by a name of its own.
    fn side(&mut self, world: &World, depth: usize, names: &mut usize) -> (From, Scope) {
        *names += 1;
        let of = format!("j{names}");
        // A subquery may be long as well, and two long sides give too many rows.
        let long = world.0.iter().any(|table| table.rows.len() > 1000);
        let (from, scope) = if depth > 0 && !long && self.rng.percent(30) {
            let types: Vec<u32> = (0..1 + self.rng.below(2))
                .map(|_| self.any_type())
                .collect();
            let types = [vec![INT4], types].concat();
            let (query, scope) = self.query(world, depth - 1, Some(&types));
            (From::Query(Box::new(query), of.clone()), scope)
        } else {
            let tables = if long && *names > 1 { 3 } else { 4 };
            let table = &world.0[self.rng.below(tables)];
            let from = From::Table(table.name.clone(), Some(of.clone()));
            (from, table.columns.clone())
        };
        let name = |(name, ty): (String, u32)| (format!("{of}.{}", quoted(&name)), ty);
        (from, scope.into_iter().map(name).collect())
    }

    /// One side of an equality: a column, or a form that reads one.
    fn key(&mut self, ty: u32, scope: &Scope) -> Expr {
        if self.rng.percent(15) {
            let made = self.expr(ty, 1, scope);
            // A subquery is no key until the cards of C-3's subplans.
            let subquery = matches!(&made, Expr::Form(rule, _) if rule.tag.starts_with("(SELECT "));
            if made.reads() && !subquery {
                return made;
            }
        }
        let columns: Vec<_> = scope.iter().filter(|(_, of)| *of == ty).collect();
        let (name, ty) = (*self.rng.pick(&columns)).clone();
        Expr::Column(name, ty)
    }

    /// The columns that both tables have, when an equality joins each.
    fn common(&self, world: &World, left: &From, right: &From) -> Option<Vec<(String, u32)>> {
        let (From::Table(left, _), From::Table(right, _)) = (left, right) else {
            return None;
        };
        let of = |name: &String| world.0.iter().find(|table| table.name == *name);
        let (left, right) = (of(left)?, of(right)?);
        let mut all = Vec::new();
        for (name, ty) in &left.columns {
            if let Some((_, other)) = right.columns.iter().find(|(of, _)| of == name) {
                if other != ty || !self.grammar.keys.contains(ty) {
                    return None;
                }
                all.push((name.clone(), *ty));
            }
        }
        Some(all)
    }

    fn join(&mut self, world: &World, depth: usize, names: &mut usize) -> (From, Scope) {
        let nested = |names: &usize, rng: &mut Rng| *names < 2 && rng.percent(15);
        let long = world.0.iter().any(|table| table.rows.len() > 1000);
        // What an inner join's USING merged is no name here, for the other side may have it too.
        let side = |of: &mut Self, names: &mut usize| {
            if !long && nested(names, &mut of.rng) {
                let (from, mut scope) = of.join(world, depth, names);
                scope.retain(|(name, _)| name.contains('.'));
                return (from, scope);
            }
            of.side(world, depth, names)
        };
        let (left, mut scope) = side(self, names);
        let (mut right, mut other) = side(self, names);
        let words = [
            "JOIN",
            "JOIN",
            "LEFT JOIN",
            "LEFT JOIN",
            "RIGHT JOIN",
            "FULL JOIN",
        ];
        let word = *self.rng.pick(&words);
        let natural = self.rng.percent(8);
        // Few rows of two tables are the same in all columns, so a table joins itself.
        if let (true, false, From::Table(table, _), From::Table(name, Some(of))) =
            (natural, long, &left, &mut right)
        {
            name.clone_from(table);
            let columns = world.0.iter().find(|of| of.name == *table);
            let name = |(name, ty): &(String, u32)| (format!("{of}.{}", quoted(name)), *ty);
            other = columns.map_or(Vec::new(), |of| of.columns.iter().map(name).collect());
        }
        let common = self.common(world, &left, &right);
        let on = match common {
            Some(common) if natural => {
                let named = common.iter().map(|(name, ty)| (quoted(name), *ty));
                scope.extend(named);
                On::Natural
            }
            Some(_) if self.rng.percent(15) => {
                let of = [
                    &["a"][..],
                    &["b"],
                    &["id"],
                    &["s"],
                    &["a", "b"],
                    &["s", "a"],
                ];
                let of = self.rng.pick(&of).to_vec();
                let ty = |name: &str| if name == "s" { 25 } else { INT4 };
                scope.extend(of.iter().map(|name| ((*name).to_owned(), ty(name))));
                On::Using(of)
            }
            _ => {
                let both = |ty: &u32| {
                    let has = |scope: &Scope| scope.iter().any(|(_, of)| of == ty);
                    has(&scope) && has(&other)
                };
                let keys = self.grammar.keys.iter().copied();
                let types: Vec<u32> = keys.filter(both).collect();
                let mut all = Vec::new();
                for _ in 0..1 + self.rng.below(5) / 4 {
                    let ty = if self.rng.percent(65) {
                        INT4
                    } else {
                        *self.rng.pick(&types)
                    };
                    let (mut a, mut b) = (self.key(ty, &scope), self.key(ty, &other));
                    if self.rng.percent(30) {
                        std::mem::swap(&mut a, &mut b);
                    }
                    let of = short(ty);
                    let text = format!("{{{of}}} = {{{of}}}");
                    let equal = rule("a key of a join".to_owned(), BOOL, &text, 0, (0, 0));
                    all.push((true, Expr::Form(equal, vec![a, b])));
                }
                let whole: Scope = scope.iter().chain(&other).cloned().collect();
                for _ in 0..self.rng.below(3) {
                    let deep = 1 + self.rng.below(2);
                    let one = loop {
                        let one = self.expr(BOOL, deep, &whole);
                        let mut parts = Vec::new();
                        conjuncts(&one, &mut parts);
                        // An equality here may be one of the two sides, which is a key.
                        let equal = |part: &Expr| matches!(part, Expr::Form(rule, _) if rule.pieces.get(1).is_some_and(|piece| piece == " = "));
                        if !parts.iter().any(equal) {
                            break (false, one);
                        }
                    };
                    let at = self.rng.below(all.len() + 1);
                    all.insert(at, one);
                }
                On::Conditions(all)
            }
        };
        scope.extend(other);
        let join = Join {
            word,
            left,
            right,
            on,
        };
        (From::Join(Box::new(join)), scope)
    }

    fn from(&mut self, world: &World, depth: usize) -> (From, Scope) {
        let named = |scope: Scope, of: &str, rng: &mut Rng| {
            let name = |(name, ty): (String, u32)| {
                let name = quoted(&name);
                let long = rng.percent(30);
                (if long { format!("{of}.{name}") } else { name }, ty)
            };
            scope.into_iter().map(name).collect::<Scope>()
        };
        match self.rng.below(10) {
            0 => (From::Nothing, Vec::new()),
            1..4 if depth > 0 => {
                let (query, scope) = self.query(world, depth - 1, None);
                let scope = named(scope, "v", &mut self.rng);
                (From::Query(Box::new(query), "v".to_owned()), scope)
            }
            4 | 5 => self.join(world, depth, &mut 0),
            _ => {
                let table = self.rng.pick(&world.0);
                let alias = self.rng.percent(30).then(|| "q".to_owned());
                let of = alias.as_ref().unwrap_or(&table.name);
                let scope = named(table.columns.clone(), of, &mut self.rng);
                (From::Table(table.name.clone(), alias), scope)
            }
        }
    }

    fn raw(text: &str, tag: &str, table: &Table) -> Expr {
        let text = text
            .replace("{t}", &table.name)
            .replace("{c}", &quoted(&table.columns[1].0));
        let (tag, pieces) = (format!("wrong: {tag}"), vec![text]);
        Expr::Form(
            Arc::new(Rule {
                tag,
                ty: 0,
                pieces,
                args: Vec::new(),
                weight: 0,
            }),
            Vec::new(),
        )
    }

    fn wrong((tag, place, text): &(&str, &str, &str), table: &Table) -> Statement {
        let raw = Self::raw(text, tag, table);
        let one = Expr::Literal(Some("1".to_owned()), INT4, Style::Plain);
        let from = From::Table(table.name.clone(), None);
        match *place {
            "all" => Statement::Raw(raw),
            "where" => select(vec![(one, None)], from, Some(raw)),
            _ => select(vec![(one, None), (raw, None)], from, None),
        }
    }

    /// A shape with new expressions.
    pub fn shape(
        &mut self,
        (tag, tables, text): &(&str, &[&str], &str),
        world: &World,
    ) -> Statement {
        let mut scope: Scope = Vec::new();
        for table in world
            .0
            .iter()
            .filter(|table| tables.contains(&table.name.as_str()))
        {
            let name =
                |(name, ty): &(String, u32)| (format!("{}.{}", table.name, quoted(name)), *ty);
            scope.extend(table.columns.iter().map(name));
        }
        let rule = rule((*tag).to_owned(), 0, text, 0, (0, 0));
        Statement::Raw(self.form(&rule, 3, &scope))
    }

    /// A statement with this aggregate, in one of its ways.
    fn aggregate(&mut self, tag: &str, world: &World) -> Statement {
        let grammar = self.grammar;
        let way = self.rng.pick(&grammar.aggregates[tag].1);
        self.shape(&(tag, &["g3"], way), world)
    }

    /// Aggregates of a join, with keys and without: its merged columns more often than others.
    fn grouped(&mut self, world: &World) -> Statement {
        let (from, scope) = self.join(world, 1, &mut 0);
        let merged: Scope = scope
            .iter()
            .filter(|(name, _)| !name.contains('.'))
            .cloned()
            .collect();
        let mut items = Vec::new();
        let keys = [0, 1, 1, 1, 2][self.rng.below(5)];
        for _ in 0..keys {
            let key = if !merged.is_empty() && self.rng.percent(60) {
                let (name, ty) = self.rng.pick(&merged).clone();
                Expr::Column(name, ty)
            } else if self.rng.percent(70) {
                let (name, ty) = self.rng.pick(&scope).clone();
                Expr::Column(name, ty)
            } else {
                let ty = self.any_type();
                self.expr(ty, 1, &scope)
            };
            // 0 and -0 are one group, and the first that comes names it.
            // So are 1 and 1.00.
            let floats = "a float key of a join";
            let zero = match key.ty() {
                700 => Some((floats, "(0::real + {float4})")),
                701 => Some((floats, "(0::float8 + {float8})")),
                1700 => Some(("a numeric key of a join", "trim_scale({numeric})")),
                _ => None,
            };
            let key = match zero {
                Some((tag, text)) => {
                    let rule = rule(tag.to_owned(), key.ty(), text, 0, (0, 0));
                    Expr::Form(rule, vec![key])
                }
                None => key,
            };
            items.push((key, None));
        }
        let grammar = self.grammar;
        for _ in 0..1 + self.rng.below(3) {
            let rule = self.rng.pick(&grammar.calls);
            let mut args = Vec::new();
            for ty in &rule.args {
                let of: Vec<_> = merged.iter().filter(|(_, of)| of == ty).collect();
                args.push(if !of.is_empty() && self.rng.percent(50) {
                    let (name, ty) = (*self.rng.pick(&of)).clone();
                    Expr::Column(name, ty)
                } else {
                    self.expr(*ty, 1, &scope)
                });
            }
            items.push((Expr::Form(Arc::clone(rule), args), None));
        }
        let filter = self.rng.percent(30).then(|| self.expr(BOOL, 2, &scope));
        let having = self.rng.percent(30).then(|| {
            let counts = "a count in a HAVING over a join";
            let other = "a condition of a HAVING";
            let floats = "a float in a HAVING over a join";
            let numerics = "a numeric in a HAVING over a join";
            let (tag, text) = *self.rng.pick(&[
                (other, "(max({int4}) > 0)"),
                (other, "(min({text}) IS NOT NULL)"),
                (other, "bool_or({bool})"),
                (other, "(bool_and({bool}) IS NOT TRUE)"),
                (counts, "(count(*) > 1)"),
                (counts, "(count(*) * 2 > count({int4}) + 1)"),
                (counts, "(sum({int4}) - count(*) < 10)"),
                (counts, "(count({text}) <= count(DISTINCT {int4}))"),
                (counts, "(count(*) >= max({int4}))"),
                (floats, "(avg(sign({float8})) < 1)"),
                (floats, "(max({float4}) > min({float8}))"),
                (floats, "(sum(sign({float4})) IS DISTINCT FROM 1)"),
                (numerics, "(avg({int4}) < 1.5)"),
                (numerics, "(sum({numeric}) >= max({numeric}) * 2)"),
                (numerics, "(sum({int8}) <> min({numeric}))"),
            ]);
            let rule = rule(tag.to_owned(), BOOL, text, 0, (0, 0));
            self.form(&rule, 2, &scope)
        });
        let groups = Some(Groups { keys, having });
        let body = Body::Select {
            distinct: false,
            items,
            from,
            filter,
            groups,
        };
        Statement::Query(Query {
            body,
            order: Vec::new(),
            limit: None,
            offset: None,
        })
    }

    /// Joins by USING of joins by USING, whose common column is an int4 of one side and an int8 of
    /// another. Nothing in it can raise.
    fn chain(&mut self, world: &World) -> Statement {
        let count = 3 + self.rng.below(2);
        let mut sides = Vec::new();
        for n in 0..count {
            let table = &world.0[*self.rng.pick(&[0, 1, 1, 1, 1, 1, 2, 2, 2, 2])].name;
            let column = *self.rng.pick(&["a", "b", "id", "a"]);
            let wide = if self.rng.percent(50) { "::bigint" } else { "" };
            sides.push(format!(
                "(SELECT id AS i{n}, {column}{wide} AS k FROM {table}) u{n}"
            ));
        }
        while sides.len() > 1 {
            let at = self.rng.below(sides.len() - 1);
            let right = sides.remove(at + 1);
            let words = ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "FULL JOIN"];
            let word = self.rng.pick(&words);
            let right = if right.contains(" JOIN ") {
                format!("({right})")
            } else {
                right
            };
            sides[at] = format!("{} {word} {right} USING (k)", sides[at]);
        }
        let last = count - 1;
        let (tag, items, end) = match self.rng.below(4) {
            0 | 1 => ("USING over joins", format!("k, i0, i{last}, u1.k"), ""),
            2 => (
                "aggregates over USING over joins",
                format!("k, count(*), sum(i0), count(DISTINCT i{last}), max(u1.k)"),
                " GROUP BY k",
            ),
            _ => (
                "aggregates over USING over joins",
                "count(k), count(DISTINCT k), sum(k), avg(DISTINCT k), min(k), max(i1)".to_owned(),
                "",
            ),
        };
        let text = format!("SELECT {items} FROM {}{end}", sides[0]);
        Statement::Raw(Expr::Form(
            rule(tag.to_owned(), 0, &text, 0, (0, 0)),
            Vec::new(),
        ))
    }

    /// One statement, whatever the engine makes of it.
    pub fn statement(&mut self, world: &World) -> Statement {
        let table = self.rng.pick(&world.0).clone();
        let scope: Scope = table
            .columns
            .iter()
            .map(|(name, ty)| (quoted(name), *ty))
            .collect();
        match self.rng.below(200) {
            0..10 => {
                let wrong = self.rng.pick(WRONG);
                Self::wrong(wrong, self.rng.pick(&world.0))
            }
            10..13 => {
                let row = self.rng.below(BAD.len());
                let (ty, text) = BAD[row];
                let style = *self.rng.pick(&[Style::Plain, Style::Cast]);
                let bad = Expr::Literal(Some(text.to_owned()), ty, style);
                select(vec![(bad, None)], From::Nothing, None)
            }
            13..15 if !self.grammar.odd.is_empty() => {
                let rule = Arc::clone(self.rng.pick(&self.grammar.odd));
                let items = vec![(self.form(&rule, 1, &scope), None)];
                select(items, From::Table(table.name, None), None)
            }
            15..18 => {
                let types: Vec<u32> = table.columns.iter().map(|column| column.1).collect();
                Statement::Insert(table.name, self.query(world, 1, Some(&types)).0)
            }
            18..21 => {
                let (name, ty) = self.rng.pick(&table.columns).clone();
                let set = vec![(name, self.expr(ty, 2, &scope))];
                let filter = self.rng.percent(70).then(|| self.expr(BOOL, 2, &scope));
                Statement::Update(table.name, set, filter)
            }
            21..23 => {
                let filter = self.rng.percent(80).then(|| self.expr(BOOL, 2, &scope));
                Statement::Delete(table.name, filter)
            }
            23..30 => {
                let shape = self.rng.pick(SHAPES);
                self.shape(shape, world)
            }
            38..46 => self.grouped(world),
            46..50 => self.chain(world),
            30..38 => {
                let tags: Vec<&String> = self.grammar.aggregates.keys().collect();
                let tag = *self.rng.pick(&tags);
                self.aggregate(tag, world)
            }
            _ => Statement::Query(self.query(world, 3, None).0),
        }
    }

    /// A statement with this form, shape or clause.
    fn with(&mut self, tag: &str, world: &World) -> Statement {
        if let Some(shape) = SHAPES.iter().find(|shape| shape.0 == tag) {
            return self.shape(shape, world);
        }
        if self.grammar.aggregates.contains_key(tag) {
            return self.aggregate(tag, world);
        }
        let grammar = self.grammar;
        let refused = grammar.refused.values().flatten();
        let rules = grammar.rules.values().flatten().flatten().chain(refused);
        let rules: Vec<_> = rules.filter(|rule| rule.tag == tag).collect();
        if rules.is_empty() {
            loop {
                let statement = match tag {
                    "groups of a join"
                    | "aggregates of a join"
                    | "HAVING over a join"
                    | "a count in a HAVING over a join"
                    | "a float in a HAVING over a join"
                    | "a float key of a join"
                    | "a numeric in a HAVING over a join"
                    | "a numeric key of a join"
                    | "a merged column as a key"
                    | "an aggregate of a merged column" => self.grouped(world),
                    "USING over joins" | "aggregates over USING over joins" => self.chain(world),
                    _ => self.statement(world),
                };
                if statement.case().tags.iter().any(|of| of == tag) {
                    return statement;
                }
            }
        }
        let table = &world.0[1];
        let columns = table.columns.iter();
        let scope: Scope = columns.map(|(name, ty)| (quoted(name), *ty)).collect();
        let deep = 1 + self.rng.below(2);
        let rule = *self.rng.pick(&rules);
        let form = self.form(rule, deep, &scope);
        let from = From::Table(table.name.clone(), None);
        if rule.ty == BOOL && self.rng.percent(40) {
            let id = Expr::Column("id".to_owned(), INT4);
            return select(vec![(id, None)], from, Some(form));
        }
        select(vec![(form, None)], from, None)
    }

    /// Statements that run and show a row, until there are enough of each that is wanted.
    fn fill(&mut self, engine: &Engine, world: &World, had: &mut Had) -> Vec<(Statement, Case)> {
        let mut all = Vec::new();
        let mut seen = BTreeSet::new();
        let wanted: Vec<String> = had.wanted.keys().cloned().collect();
        for tag in &wanted {
            // Some never come to enough: the test says of which there are too few.
            for _ in 0..2000 {
                if !had.lacks(tag) {
                    break;
                }
                let statement = self.with(tag, world);
                let case = statement.case();
                let short = case.plain.sql.len() < 700;
                let new = short && seen.insert(case.plain.sql.clone());
                if new && engine.shows(&case) && Self::settled(engine, &statement) {
                    had.show(&case);
                    all.push((statement, case));
                }
            }
        }
        all
    }

    /// What a world with a long table is asked for first: the fixed statements, and a few of each
    /// shape that the recordings lack.
    pub fn long(&mut self, world: &World, had: &Had) -> Vec<(Statement, Case)> {
        let mut all: Vec<Statement> = Self::fixed(had);
        let aggregates = self.grammar.aggregates.keys().map(String::as_str);
        for tag in SHAPES.iter().map(|(tag, ..)| *tag).chain(aggregates) {
            if had.wanted.contains_key(tag) && had.lacks(tag) {
                all.extend((0..3).map(|_| self.with(tag, world)));
            }
        }
        let with = |statement: Statement| (statement.clone(), statement.case());
        all.into_iter().map(with).collect()
    }

    fn fixed(had: &Had) -> Vec<Statement> {
        let lacking = FIXED.iter().filter(|(tag, _)| had.lacks(tag));
        let raw = |(tag, text): &(&str, &str)| {
            let rule = rule((*tag).to_owned(), 0, text, 0, (0, 0));
            Statement::Raw(Expr::Form(rule, Vec::new()))
        };
        lacking.map(raw).collect()
    }

    /// What the first world is asked for first: a statement for each form, function, operator,
    /// cast and wrong statement there is, and enough of each that runs; of those that the
    /// recordings lack.
    pub fn tour(&mut self, engine: &Engine, world: &World, had: &Had) -> Vec<(Statement, Case)> {
        let grammar = self.grammar;
        let table = &world.0[1];
        let scope: Scope = table
            .columns
            .iter()
            .map(|(name, ty)| (quoted(name), *ty))
            .collect();
        let refused = grammar.refused.values().flatten();
        let rules = grammar
            .rules
            .values()
            .flatten()
            .flatten()
            .chain(&grammar.odd)
            .chain(refused);
        let mut all = Vec::new();
        for rule in rules {
            let items = vec![(self.form(rule, 1, &scope), None)];
            let from = From::Table(table.name.clone(), None);
            all.push(select(items, from, None));
        }
        all.extend(SHAPES.iter().map(|shape| self.shape(shape, world)));
        all.extend(CLAUSES.iter().map(|(tag, _)| self.with(tag, world)));
        let aggregates = grammar.aggregates.keys();
        all.extend(aggregates.map(|tag| self.aggregate(tag, world)));
        all.extend(Self::fixed(had));
        let one = |n: &str| Expr::Literal(Some(n.to_owned()), INT4, Style::Plain);
        let values = |n: &str| {
            let row = vec![
                one(n),
                one(n),
                one(n),
                Expr::Literal(None, 25, Style::Plain),
            ];
            let body = Body::Values(vec![row]);
            Box::new(Query {
                body,
                order: Vec::new(),
                limit: None,
                offset: None,
            })
        };
        let body = Body::Set("UNION ALL", values("1"), values("2"));
        let query = Query {
            body,
            order: Vec::new(),
            limit: None,
            offset: None,
        };
        all.push(Statement::Insert(table.name.clone(), query));
        for rule in &grammar.sweep {
            all.extend(self.sweep(engine, rule));
        }
        all.extend(WRONG.iter().map(|wrong| Self::wrong(wrong, table)));
        for (ty, text) in BAD {
            let bad = Expr::Literal(Some((*text).to_owned()), *ty, Style::Plain);
            all.push(select(vec![(bad, None)], From::Nothing, None));
        }
        let with = |statement: Statement| (statement.clone(), statement.case());
        let mut all: Vec<_> = all.into_iter().map(with).collect();
        all.retain(|(_, case)| case.tags.iter().any(|tag| had.lacks(tag)));
        all.retain(|(statement, _)| Self::settled(engine, statement));
        let mut had = had.clone();
        for (_, case) in all.iter().filter(|(_, case)| engine.shows(case)) {
            had.show(case);
        }
        all.extend(self.fill(engine, world, &mut had));
        all
    }

    /// A function with every pair of its arguments' values, or about 400 of them: one statement for all
    /// that raise nothing here, and one for each that does.
    fn sweep(&mut self, engine: &Engine, rule: &Arc<Rule>) -> Vec<Statement> {
        let mut pairs: Vec<(Vec<usize>, Vec<Expr>)> = vec![Default::default()];
        for ty in &rule.args {
            let row = TYPES.iter().find(|row| row.0 == *ty);
            let values = row.map_or(&[][..], |row| row.3).iter();
            let texts = values.map(|text| Some((*text).to_owned())).chain([None]);
            let texts: Vec<Text> = texts.collect();
            let with = |(places, pair): &(Vec<usize>, Vec<Expr>)| {
                let one = |(n, text): (usize, &Text)| {
                    let value = Expr::Literal(text.clone(), *ty, Style::Plain);
                    let places = places.iter().copied().chain([n]).collect();
                    (places, pair.iter().cloned().chain([value]).collect())
                };
                texts.iter().enumerate().map(one).collect::<Vec<_>>()
            };
            pairs = pairs.iter().flat_map(with).collect();
            // Values that are nearly the same stand together in their list: those pairs stay.
            let near = |(places, _): &(Vec<usize>, Vec<Expr>)| {
                places.iter().max().unwrap() - places.iter().min().unwrap() <= 2
            };
            let (near, mut far): (Vec<_>, Vec<_>) = pairs.into_iter().partition(near);
            while near.len() + far.len() > 400 && !far.is_empty() {
                let at = self.rng.below(far.len());
                far.swap_remove(at);
            }
            pairs = near.into_iter().chain(far).collect();
        }
        let call = |args| vec![(Expr::Form(Arc::clone(rule), args), None)];
        let (mut all, mut quiet) = (Vec::new(), Vec::new());
        for (_, pair) in pairs {
            let alone = select(call(pair.clone()), From::Nothing, None);
            let raises = engine
                .ask(&alone.case())
                .map_or(true, |ours| ours.error.is_some());
            if raises || pair.is_empty() {
                all.push(alone);
            } else {
                quiet.push(pair);
            }
        }
        if !quiet.is_empty() {
            let name = |(n, ty): (usize, &u32)| Expr::Column(format!("column{}", n + 1), *ty);
            let args = rule.args.iter().enumerate().map(name).collect();
            let body = Body::Values(quiet);
            let values = Query {
                body,
                order: Vec::new(),
                limit: None,
                offset: None,
            };
            let from = From::Query(Box::new(values), "v".to_owned());
            all.push(select(call(args), from, None));
        }
        all
    }

    /// Whether no side of a join raises an error by itself. A side is not read when the other has
    /// no row, and which one is read first is the plan's: 17.11 may miss such an error, or we.
    fn settled(engine: &Engine, statement: &Statement) -> bool {
        let raises = |side: &Statement| {
            let ours = engine.ask(&side.case());
            ours.is_ok_and(|ours| ours.error.as_ref().is_some_and(crate::intended::of_a_value))
        };
        !statement.sides().iter().any(raises)
    }

    /// The next statement for a comparison: few of those that the engine refuses by a line of
    /// `intended.rs`, and each that it refuses without one.
    pub fn next(&mut self, engine: &Engine, world: &World) -> (Statement, Case) {
        loop {
            let statement = self.statement(world);
            let case = statement.case();
            let long = case.plain.sql.len() > 700;
            let waits = !long && engine.waits(&case);
            if !long && (!waits || self.rng.percent(8)) && Self::settled(engine, &statement) {
                return (statement, case);
            }
        }
    }
}
