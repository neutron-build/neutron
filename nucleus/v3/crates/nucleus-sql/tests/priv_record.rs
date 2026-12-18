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
//!
//! Card C-2i (QUEUE rows C-2f-F1, C-2f-F4 and C-2f-T7; verdict C-2f): the
//! length node of a typed or unknown NULL at an INSERT source's output, the
//! one of a NULL assigned to the double's typmod'd array column, an
//! aggregate's arguments bound once (G01's orphan entry gone), and the
//! record of the mixed-level aggregate, which does not depend on its level.
//!
//! Card C-2i's rework (verdict C-2i): the record of N1, an outer level's
//! aggregate inside an inner one's arguments, not nested (follow-up C-2i-F1),
//! and of a GROUP BY item by position bound once, with the equality of an
//! unknown select item resolved to text (follow-up C-2i-F2).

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
// `sum(bigint)`, of result numeric: the argument of N1's `sum` is `u.a +
// count(t.a)`, an int4 beside a count, whose `+` is `int48pl(integer,
// bigint)` (card C-2i's rework, N1's row).
const SUM_INT8: Fun = (2107, "sum");
const INT48PL: Fun = (1278, "int48pl");

// Card C-2h (draft 4 of §5.1): the functions of the type-family closure's
// slices, by PG17's oid and name, as the second fixture file's rows give them.
// The pairs of a family over one ordered pair of input types are the members
// by strategy, the procedures by number, and the `=` member's negator.
const INT4OUT: Fun = (43, "int4out");
const BOOLLT: Fun = (56, "boollt");
const BOOLGT: Fun = (57, "boolgt");
const BOOLEQ: Fun = (60, "booleq");
const INT2EQ: Fun = (63, "int2eq");
const INT2LT: Fun = (64, "int2lt");
const INT4LT: Fun = (66, "int4lt");
const BOOLNE: Fun = (84, "boolne");
const INT4MUL: Fun = (141, "int4mul");
const INT4NE: Fun = (144, "int4ne");
const INT2NE: Fun = (145, "int2ne");
const INT2GT: Fun = (146, "int2gt");
const INT2LE: Fun = (148, "int2le");
const INT4LE: Fun = (149, "int4le");
const INT4GE: Fun = (150, "int4ge");
const INT2GE: Fun = (151, "int2ge");
const TEXTNE: Fun = (157, "textne");
const INT24EQ: Fun = (158, "int24eq");
const INT42EQ: Fun = (159, "int42eq");
const INT24LT: Fun = (160, "int24lt");
const INT42LT: Fun = (161, "int42lt");
const INT24GT: Fun = (162, "int24gt");
const INT42GT: Fun = (163, "int42gt");
const INT24NE: Fun = (164, "int24ne");
const INT42NE: Fun = (165, "int42ne");
const INT24LE: Fun = (166, "int24le");
const INT42LE: Fun = (167, "int42le");
const INT24GE: Fun = (168, "int24ge");
const INT42GE: Fun = (169, "int42ge");
const INT2: Fun = (314, "int2");
const BTINT2CMP: Fun = (350, "btint2cmp");
const BTINT4CMP: Fun = (351, "btint4cmp");
const BTTEXTCMP: Fun = (360, "bttextcmp");
const HASHTEXT: Fun = (400, "hashtext");
const HASHINT4EXTENDED: Fun = (425, "hashint4extended");
const HASH_NUMERIC: Fun = (432, "hash_numeric");
const HASHINT2EXTENDED: Fun = (441, "hashint2extended");
const HASHINT8EXTENDED: Fun = (442, "hashint8extended");
const HASHCHAREXTENDED: Fun = (446, "hashcharextended");
const HASHTEXTEXTENDED: Fun = (448, "hashtextextended");
const HASHINT2: Fun = (449, "hashint2");
const HASHINT4: Fun = (450, "hashint4");
const HASHCHAR: Fun = (454, "hashchar");
const INT8EQ: Fun = (467, "int8eq");
const INT8NE: Fun = (468, "int8ne");
const INT8LT: Fun = (469, "int8lt");
const INT8GT: Fun = (470, "int8gt");
const INT8LE: Fun = (471, "int8le");
const INT8GE: Fun = (472, "int8ge");
const INT84NE: Fun = (475, "int84ne");
const INT84LT: Fun = (476, "int84lt");
const INT84LE: Fun = (478, "int84le");
const INT84GE: Fun = (479, "int84ge");
const TEXT_LT: Fun = (740, "text_lt");
const TEXT_LE: Fun = (741, "text_le");
const TEXT_GT: Fun = (742, "text_gt");
const TEXT_GE: Fun = (743, "text_ge");
const ARRAY_EQ: Fun = (744, "array_eq");
const ARRAY_IN: Fun = (750, "array_in");
const HASH_NUMERIC_EXTENDED: Fun = (780, "hash_numeric_extended");
const BTINT8CMP: Fun = (842, "btint8cmp");
const TEXTLIKE: Fun = (850, "textlike");
const TEXTNLIKE: Fun = (851, "textnlike");
const INT48NE: Fun = (853, "int48ne");
const INT48LT: Fun = (854, "int48lt");
const INT48GT: Fun = (855, "int48gt");
const INT48LE: Fun = (856, "int48le");
const INT48GE: Fun = (857, "int48ge");
const HASHINT8: Fun = (949, "hashint8");
const VARCHARIN: Fun = (1046, "varcharin");
const VARCHAROUT: Fun = (1047, "varcharout");
const DATE_EQ: Fun = (1086, "date_eq");
const DATE_LT: Fun = (1087, "date_lt");
const DATE_LE: Fun = (1088, "date_le");
const DATE_GT: Fun = (1089, "date_gt");
const DATE_GE: Fun = (1090, "date_ge");
const DATE_NE: Fun = (1091, "date_ne");
const DATE_CMP: Fun = (1092, "date_cmp");
const NOW: Fun = (1299, "now");
const LENGTH: Fun = (1317, "length");
const BOOLLE: Fun = (1691, "boolle");
const BOOLGE: Fun = (1692, "boolge");
const BTBOOLCMP: Fun = (1693, "btboolcmp");
const NUMERIC_NE: Fun = (1719, "numeric_ne");
const NUMERIC_GT: Fun = (1720, "numeric_gt");
const NUMERIC_GE: Fun = (1721, "numeric_ge");
const NUMERIC_LT: Fun = (1722, "numeric_lt");
const NUMERIC_LE: Fun = (1723, "numeric_le");
const NUMERIC_CMP: Fun = (1769, "numeric_cmp");
const INT28EQ: Fun = (1850, "int28eq");
const INT28NE: Fun = (1851, "int28ne");
const INT28LT: Fun = (1852, "int28lt");
const INT28GT: Fun = (1853, "int28gt");
const INT28LE: Fun = (1854, "int28le");
const INT28GE: Fun = (1855, "int28ge");
const INT82EQ: Fun = (1856, "int82eq");
const INT82NE: Fun = (1857, "int82ne");
const INT82LT: Fun = (1858, "int82lt");
const INT82GT: Fun = (1859, "int82gt");
const INT82LE: Fun = (1860, "int82le");
const INT82GE: Fun = (1861, "int82ge");
const TEXT_PATTERN_LT: Fun = (2160, "text_pattern_lt");
const TEXT_PATTERN_LE: Fun = (2161, "text_pattern_le");
const TEXT_PATTERN_GE: Fun = (2163, "text_pattern_ge");
const TEXT_PATTERN_GT: Fun = (2164, "text_pattern_gt");
const BTTEXT_PATTERN_CMP: Fun = (2166, "bttext_pattern_cmp");
const BTINT48CMP: Fun = (2188, "btint48cmp");
const BTINT84CMP: Fun = (2189, "btint84cmp");
const BTINT24CMP: Fun = (2190, "btint24cmp");
const BTINT42CMP: Fun = (2191, "btint42cmp");
const BTINT28CMP: Fun = (2192, "btint28cmp");
const BTINT82CMP: Fun = (2193, "btint82cmp");
const BTINT2SORTSUPPORT: Fun = (3129, "btint2sortsupport");
const BTINT4SORTSUPPORT: Fun = (3130, "btint4sortsupport");
const BTINT8SORTSUPPORT: Fun = (3131, "btint8sortsupport");
const DATE_SORTSUPPORT: Fun = (3136, "date_sortsupport");
const BTTEXTSORTSUPPORT: Fun = (3255, "bttextsortsupport");
const NUMERIC_SORTSUPPORT: Fun = (3283, "numeric_sortsupport");
const BTTEXT_PATTERN_SORTSUPPORT: Fun = (3332, "bttext_pattern_sortsupport");
const STARTS_WITH: Fun = (3696, "starts_with");
const IN_RANGE_INT8_INT8: Fun = (4126, "in_range");
const IN_RANGE_INT4_INT8: Fun = (4127, "in_range");
const IN_RANGE_INT4_INT4: Fun = (4128, "in_range");
const IN_RANGE_INT4_INT2: Fun = (4129, "in_range");
const IN_RANGE_INT2_INT8: Fun = (4130, "in_range");
const IN_RANGE_INT2_INT4: Fun = (4131, "in_range");
const IN_RANGE_INT2_INT2: Fun = (4132, "in_range");
const IN_RANGE_NUMERIC: Fun = (4141, "in_range");
const BTVARSTREQUALIMAGE: Fun = (5050, "btvarstrequalimage");
const BTEQUALIMAGE: Fun = (5051, "btequalimage");

// The pairs: a family's members over (left, right), by strategy, its
// procedures by number, then its `=` member's negator. Btree before hash.
const B_INT4: &[Fun] = &[
    INT4LT,
    INT4LE,
    INT4EQ,
    INT4GE,
    INT4GT,
    BTINT4CMP,
    BTINT4SORTSUPPORT,
    IN_RANGE_INT4_INT4,
    BTEQUALIMAGE,
    INT4NE,
];
const H_INT4: &[Fun] = &[INT4EQ, HASHINT4, HASHINT4EXTENDED, INT4NE];
const B_INT8: &[Fun] = &[
    INT8LT,
    INT8LE,
    INT8EQ,
    INT8GE,
    INT8GT,
    BTINT8CMP,
    BTINT8SORTSUPPORT,
    IN_RANGE_INT8_INT8,
    BTEQUALIMAGE,
    INT8NE,
];
const H_INT8: &[Fun] = &[INT8EQ, HASHINT8, HASHINT8EXTENDED, INT8NE];
const B_INT2: &[Fun] = &[
    INT2LT,
    INT2LE,
    INT2EQ,
    INT2GE,
    INT2GT,
    BTINT2CMP,
    BTINT2SORTSUPPORT,
    IN_RANGE_INT2_INT2,
    BTEQUALIMAGE,
    INT2NE,
];
const H_INT2: &[Fun] = &[INT2EQ, HASHINT2, HASHINT2EXTENDED, INT2NE];
const B_INT4_INT8: &[Fun] = &[
    INT48LT,
    INT48LE,
    INT48EQ,
    INT48GE,
    INT48GT,
    BTINT48CMP,
    IN_RANGE_INT4_INT8,
    INT48NE,
];
const B_INT8_INT4: &[Fun] = &[
    INT84LT, INT84LE, INT84EQ, INT84GE, INT84GT, BTINT84CMP, INT84NE,
];
const B_INT4_INT2: &[Fun] = &[
    INT42LT,
    INT42LE,
    INT42EQ,
    INT42GE,
    INT42GT,
    BTINT42CMP,
    IN_RANGE_INT4_INT2,
    INT42NE,
];
const B_INT2_INT4: &[Fun] = &[
    INT24LT,
    INT24LE,
    INT24EQ,
    INT24GE,
    INT24GT,
    BTINT24CMP,
    IN_RANGE_INT2_INT4,
    INT24NE,
];
const B_INT8_INT2: &[Fun] = &[
    INT82LT, INT82LE, INT82EQ, INT82GE, INT82GT, BTINT82CMP, INT82NE,
];
const B_INT2_INT8: &[Fun] = &[
    INT28LT,
    INT28LE,
    INT28EQ,
    INT28GE,
    INT28GT,
    BTINT28CMP,
    IN_RANGE_INT2_INT8,
    INT28NE,
];
const B_NUMERIC: &[Fun] = &[
    NUMERIC_LT,
    NUMERIC_LE,
    NUMERIC_EQ,
    NUMERIC_GE,
    NUMERIC_GT,
    NUMERIC_CMP,
    NUMERIC_SORTSUPPORT,
    IN_RANGE_NUMERIC,
    NUMERIC_NE,
];
const H_NUMERIC: &[Fun] = &[NUMERIC_EQ, HASH_NUMERIC, HASH_NUMERIC_EXTENDED, NUMERIC_NE];
const B_BOOL: &[Fun] = &[
    BOOLLT,
    BOOLLE,
    BOOLEQ,
    BOOLGE,
    BOOLGT,
    BTBOOLCMP,
    BTEQUALIMAGE,
    BOOLNE,
];
const H_BOOL: &[Fun] = &[BOOLEQ, HASHCHAR, HASHCHAREXTENDED, BOOLNE];
const B_TEXT: &[Fun] = &[
    TEXT_LT,
    TEXT_LE,
    TEXTEQ,
    TEXT_GE,
    TEXT_GT,
    BTTEXTCMP,
    BTTEXTSORTSUPPORT,
    BTVARSTREQUALIMAGE,
    TEXTNE,
];
const B_TEXT_PATTERN: &[Fun] = &[
    TEXT_PATTERN_LT,
    TEXT_PATTERN_LE,
    TEXTEQ,
    TEXT_PATTERN_GE,
    TEXT_PATTERN_GT,
    BTTEXT_PATTERN_CMP,
    BTTEXT_PATTERN_SORTSUPPORT,
    BTEQUALIMAGE,
    TEXTNE,
];
const H_TEXT: &[Fun] = &[TEXTEQ, HASHTEXT, HASHTEXTEXTENDED, TEXTNE];
const B_DATE: &[Fun] = &[
    DATE_LT,
    DATE_LE,
    DATE_EQ,
    DATE_GE,
    DATE_GT,
    DATE_CMP,
    DATE_SORTSUPPORT,
    BTEQUALIMAGE,
    DATE_NE,
];
const H_DATE: &[Fun] = &[DATE_EQ, HASHINT4, HASHINT4EXTENDED, DATE_NE];

// The slices of the ordered type sets: concatenations of the pair constants
// in step 3's order (each family once, all pairs of the set, btree before
// hash). `rec` drops the repeats: `H_INT4`'s `INT4EQ` member, `B_TEXT_PATTERN`'s
// `TEXTEQ` and `TEXTNE`, a `BTEQUALIMAGE` met before. So `C_INT4` is twelve
// functions and `C_TEXT` eighteen.
const C_INT4: &[&[Fun]] = &[B_INT4, H_INT4];
const C_NUMERIC: &[&[Fun]] = &[B_NUMERIC, H_NUMERIC];
const C_INT8_INT4: &[&[Fun]] = &[B_INT8, B_INT8_INT4, B_INT4_INT8, B_INT4, H_INT8, H_INT4];
const C_INT4_INT8: &[&[Fun]] = &[B_INT4, B_INT4_INT8, B_INT8_INT4, B_INT8, H_INT4, H_INT8];
const C_INT4_INT2_INT8: &[&[Fun]] = &[
    B_INT4,
    B_INT4_INT2,
    B_INT4_INT8,
    B_INT2_INT4,
    B_INT2,
    B_INT2_INT8,
    B_INT8_INT4,
    B_INT8_INT2,
    B_INT8,
    H_INT4,
    H_INT2,
    H_INT8,
];
const C_BOOL: &[&[Fun]] = &[B_BOOL, H_BOOL];
const C_INT4_BOOL: &[&[Fun]] = &[B_INT4, H_INT4, B_BOOL, H_BOOL];
const C_TEXT: &[&[Fun]] = &[B_TEXT, B_TEXT_PATTERN, H_TEXT];
const C_NUMERIC_INT4: &[&[Fun]] = &[B_NUMERIC, H_NUMERIC, B_INT4, H_INT4];
const C_NUMERIC_TEXT: &[&[Fun]] = &[B_NUMERIC, H_NUMERIC, B_TEXT, B_TEXT_PATTERN, H_TEXT];
const C_INT4_INT8_BOOL: &[&[Fun]] = &[
    B_INT4,
    B_INT4_INT8,
    B_INT8_INT4,
    B_INT8,
    H_INT4,
    H_INT8,
    B_BOOL,
    H_BOOL,
];
// `1 + date`: the type set int4 then date (the worked pair of an SQL body).
const C_INT4_DATE: &[&[Fun]] = &[B_INT4, H_INT4, B_DATE, H_DATE];
// Text, then the LIKE operator's negator, which step 4 adds after the closure.
const C_TEXT_NLIKE: &[&[Fun]] = &[B_TEXT, B_TEXT_PATTERN, H_TEXT, &[TEXTNLIKE]];
// A bool constant standing as a qual, then the CHECK's int4 and int8.
const C_BOOL_INT4_INT8: &[&[Fun]] = &[
    B_BOOL,
    H_BOOL,
    B_INT4,
    B_INT4_INT8,
    B_INT8_INT4,
    B_INT8,
    H_INT4,
    H_INT8,
];

// `integer_pl_date(int4, date)`'s body `($2 + $1)` calls `date_pli(date, int4)`.
const INTEGER_PL_DATE: Fun = (2550, "integer_pl_date");
const DATE_PLI: Fun = (1141, "date_pli");
// The functions of a conversion by I/O from int8 to text (Q-2).
const INT8OUT: Fun = (461, "int8out");
const TEXTIN: Fun = (46, "textin");
// `lpad(text, int4)`, SQL, and `lpad(text, int4, text)`, its body's call.
const LPAD_2: Fun = (879, "lpad");
const LPAD_3: Fun = (873, "lpad");
// `round(numeric)`, SQL, and `round(numeric, int4)`, its body's call.
const ROUND_NUMERIC: Fun = (1708, "round");
const ROUND_NUMERIC_INT4: Fun = (1707, "round");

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

/// A row's functions as draft 4 gives them (card C-2h, D-16): those of the
/// statement's walk (rules a to h), then what rules i and j add, then the
/// closure's slices (rule k), each function once by id, the first place winning.
fn rec(walk: &[Fun], after: &[Fun], slices: &[&[Fun]]) -> Vec<Fun> {
    let mut functions: Vec<Fun> = Vec::new();
    for function in walk.iter().chain(after) {
        if !functions.contains(function) {
            functions.push(*function);
        }
    }
    for slice in slices {
        for function in *slice {
            if !functions.contains(function) {
                functions.push(*function);
            }
        }
    }
    functions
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
    let cases: Vec<(&str, &[Entry], Vec<Fun>)> = vec![
        // §5.2, as `r1` (the record is the same for every role).
        (
            "SELECT * FROM t",
            &[("t", Some(&[1, 2, 3]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT a FROM pt",
            &[("pt", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT b FROM pt",
            &[("pt", Some(&[2]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT * FROM pt",
            &[("pt", Some(&[1, 2]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "INSERT INTO pt(a) VALUES (1)",
            &[("pt", None, Some(&[1]), None, false)],
            rec(&[], &[], &[]),
        ),
        ("SELECT f1()", &[], rec(&[F1], &[], &[])),
        // `PREPARE pp AS SELECT a FROM pt` and `EXPLAIN SELECT a FROM pt`:
        // the same statement as `SELECT a FROM pt` above.
        (
            "SELECT a + 1 FROM pt",
            &[("pt", Some(&[1]), None, None, false)],
            rec(&[INT4PL], &[], C_INT4),
        ),
        ("SELECT 1 + 1", &[], rec(&[INT4PL], &[], C_INT4)),
        (
            "SELECT a FROM pt WHERE a + 1 > 0",
            &[("pt", Some(&[1]), None, None, false)],
            rec(&[INT4GT, INT4PL], &[], C_INT4),
        ),
        (
            "SELECT a::int8 FROM pt",
            &[("pt", Some(&[1]), None, None, false)],
            rec(&[INT8], &[], &[]),
        ),
        // §5.2, as `r3` and as `r4`: a row-locking clause is UPDATE on the empty set.
        (
            "SELECT a FROM t FOR UPDATE",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT a FROM t FOR SHARE",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT count(*) FROM t",
            &[("t", Some(&[]), None, None, false)],
            rec(&[COUNT], &[], &[]),
        ),
        (
            "SELECT count(*) FROM cp",
            &[("cp", Some(&[]), None, None, false)],
            rec(&[COUNT], &[], &[]),
        ),
        (
            "SELECT 1 FROM cp",
            &[("cp", Some(&[]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "INSERT INTO np VALUES (1)",
            &[("np", None, Some(&[1]), None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT count(*) FROM np",
            &[("np", Some(&[]), None, None, false)],
            rec(&[COUNT], &[], &[]),
        ),
        (
            "INSERT INTO np VALUES (1) RETURNING a",
            &[("np", Some(&[1]), Some(&[1]), None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "UPDATE np SET a = 1",
            &[("np", None, None, Some(&[1]), false)],
            rec(&[], &[], &[]),
        ),
        (
            "DELETE FROM np",
            &[("np", None, None, None, true)],
            rec(&[], &[], &[]),
        ),
        // §5.2, as `r5`: the common column on both inputs (rule c).
        (
            "SELECT d FROM t JOIN u USING (a)",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT d FROM t NATURAL JOIN u",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT d FROM t JOIN u ON true",
            &[
                ("t", Some(&[]), None, None, false),
                ("u", Some(&[2]), None, None, false),
            ],
            rec(&[], &[], C_BOOL),
        ),
        // §5.2, as `r5m`: the left input's copy (follow-up C-2-SPEC-F3).
        (
            "SELECT b FROM t JOIN u USING (a)",
            &[
                ("t", Some(&[1, 2]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT b FROM t NATURAL JOIN u",
            &[
                ("t", Some(&[1, 2]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT b FROM t JOIN u ON true",
            &[
                ("t", Some(&[2]), None, None, false),
                ("u", Some(&[]), None, None, false),
            ],
            rec(&[], &[], C_BOOL),
        ),
        // §5.2, ON CONFLICT on `t`, as `r6`.
        (
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO NOTHING",
            &[("t", Some(&[1]), Some(&[1]), None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
            &[("t", None, Some(&[1]), None, false)],
            rec(&[], &[], &[]),
        ),
        // As `r7`.
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z'",
            &[("t", Some(&[1]), Some(&[1, 2]), Some(&[2]), false)],
            rec(&[], &[], &[]),
        ),
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO NOTHING",
            &[("t", Some(&[1]), Some(&[1, 2]), None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
            &[("t", Some(&[1, 2]), Some(&[1, 2]), Some(&[2]), false)],
            rec(&[], &[], &[]),
        ),
        // As `r7`: the target by its name inside DO UPDATE's SET and WHERE
        // (card C-2c, QUEUE row C-2a-F6). Card C-2h: DO UPDATE's SET and WHERE
        // are in the walk (D-5), so their calls close and convert by I/O as any
        // other's: four rows Work 7's table left out (the drafter's probe printed
        // no DO UPDATE expression), changed on the runner's instruction.
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = t.b || 'y'",
            &[("t", Some(&[1, 2]), Some(&[1, 2]), Some(&[2]), false)],
            rec(&[TEXTCAT], &[], C_TEXT),
        ),
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z' WHERE t.c > 0",
            &[("t", Some(&[1, 3]), Some(&[1, 2]), Some(&[2]), false)],
            rec(&[INT84GT], &[], C_INT8_INT4),
        ),
        // As `r12` (and, the first, as `r8`): `excluded.c::text` is one conversion
        // by I/O, `int8out` then `textin` (Q-2).
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.c::text",
            &[("t", Some(&[1, 3]), Some(&[1, 2]), Some(&[2]), false)],
            rec(&[INT8OUT, TEXTIN], &[], &[]),
        ),
        (
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'q' WHERE excluded.c > 0",
            &[("t", Some(&[1, 3]), Some(&[1, 2]), Some(&[2]), false)],
            rec(&[INT84GT], &[], C_INT8_INT4),
        ),
        // §5.2, as `r10` (`UPDATE t SET a = 1` is as `r13`'s DO UPDATE too).
        (
            "INSERT INTO t VALUES (10)",
            &[("t", None, Some(&[1]), None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "INSERT INTO t DEFAULT VALUES",
            &[("t", None, Some(&[]), None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "UPDATE t SET a = 1",
            &[("t", None, None, Some(&[1]), false)],
            rec(&[], &[], &[]),
        ),
        (
            "INSERT INTO t VALUES (11, 'x')",
            &[("t", None, Some(&[1, 2]), None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "INSERT INTO t(a, b) VALUES (9, DEFAULT)",
            &[("t", None, Some(&[1, 2]), None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "UPDATE t SET a = 1 WHERE c = 0",
            &[("t", Some(&[3]), None, Some(&[1]), false)],
            rec(&[INT84EQ], &[], C_INT8_INT4),
        ),
        // `c` is bigint and `a` integer: the assignment casts through `int4(bigint)`.
        (
            "UPDATE t SET a = c",
            &[("t", Some(&[3]), None, Some(&[1]), false)],
            rec(&[INT4], &[], &[]),
        ),
        (
            "DELETE FROM t",
            &[("t", None, None, None, true)],
            rec(&[], &[], &[]),
        ),
        (
            "INSERT INTO t(a) SELECT a FROM u",
            &[
                ("t", None, Some(&[1]), None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[], &[], &[]),
        ),
        // §5.2, as `r14` (`DELETE FROM t` is above).
        (
            "DELETE FROM t WHERE c = 0",
            &[("t", Some(&[3]), None, None, true)],
            rec(&[INT84EQ], &[], C_INT8_INT4),
        ),
        (
            "DELETE FROM t RETURNING a",
            &[("t", Some(&[1]), None, None, true)],
            rec(&[], &[], &[]),
        ),
        // §5.2, as `r2`: a USING or NATURAL join's equality and its cast
        // (follow-up C-2a-F2).
        (
            "SELECT * FROM t JOIN u USING (a)",
            &[
                ("t", Some(&[1, 2, 3]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT * FROM t NATURAL JOIN u",
            &[
                ("t", Some(&[1, 2, 3]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM t JOIN (SELECT n AS a FROM tv) v USING (a)",
            &[
                ("t", Some(&[1]), None, None, false),
                ("tv", Some(&[2]), None, None, false),
            ],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM t JOIN tv ON true",
            &[
                ("t", Some(&[]), None, None, false),
                ("tv", Some(&[]), None, None, false),
            ],
            rec(&[], &[], C_BOOL),
        ),
        // A merged column read: `a` is u's copy, converted to bigint.
        (
            "SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            rec(&[INT8, INT48EQ], &[], C_INT4_INT8),
        ),
        // The same join with the merged column unread: no `int8`.
        (
            "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            rec(&[INT48EQ], &[], C_INT4_INT8),
        ),
        (
            "SELECT v.a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            rec(&[INT48EQ], &[], C_INT4_INT8),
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
            rec(&[INT48EQ, INT84EQ, INT8], &[], C_INT4_INT8),
        ),
        (
            "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a) JOIN t w ON true",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
                ("t", Some(&[]), None, None, false),
            ],
            rec(&[INT48EQ], &[], C_INT4_INT8_BOOL),
        ),
        // §5.3.
        (
            "SELECT * FROM ps.x",
            &[("x", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        // §8 O-8: a function of a subquery output that nothing reads is
        // recorded, where PG 17.11's plan drops it, and a column is recorded
        // read or not.
        (
            "SELECT 1 FROM (SELECT a::int8 FROM u) s",
            &[("u", Some(&[1]), None, None, false)],
            rec(&[INT8], &[], &[]),
        ),
        (
            "SELECT 1 FROM (SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)) s",
            &[
                ("u", Some(&[1]), None, None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            rec(&[INT8, INT48EQ], &[], C_INT4_INT8),
        ),
        // `OFFSET 0` casts its count to bigint through `int8(integer)`: the
        // same function as the cast of `a`, once.
        (
            "SELECT 1 FROM (SELECT a::int8 FROM u OFFSET 0) s",
            &[("u", Some(&[1]), None, None, false)],
            rec(&[INT8], &[], &[]),
        ),
        (
            "SELECT 1 FROM (SELECT a FROM u) s",
            &[("u", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT * FROM t2",
            &[("t2", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        // Card C-2a-F5 (mutant PRIV-LOCK-TOP-ONLY): a clause pushed down
        // into a FROM subquery locks the relation it owns.
        (
            "SELECT * FROM (SELECT a FROM t) s FOR UPDATE",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT * FROM (SELECT a FROM t) s, u FOR UPDATE OF u",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1, 2]), None, Some(&[]), false),
            ],
            rec(&[], &[], &[]),
        ),
        // An expression subquery's own locking clause (card C-2a-F5).
        (
            "SELECT (SELECT a FROM u LIMIT 1 FOR UPDATE) FROM t",
            &[
                ("t", Some(&[]), None, None, false),
                ("u", Some(&[1]), None, Some(&[]), false),
            ],
            // `LIMIT 1` casts its count to bigint through `int8(integer)`.
            rec(&[INT8], &[], &[]),
        ),
        // Verdict C-2b's R-1 (card C-2c, QUEUE row C-2b-F1): the array of an
        // ANY or ALL operand stays in the statement, with its reads and calls.
        (
            "SELECT a FROM pt WHERE a = ANY (ARRAY[b])",
            &[("pt", Some(&[1, 2]), None, None, false)],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT a FROM pt WHERE a = ALL (ARRAY[b, 1])",
            &[("pt", Some(&[1, 2]), None, None, false)],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT a = ANY (ARRAY[b]) FROM pt",
            &[("pt", Some(&[1, 2]), None, None, false)],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT a FROM pt WHERE a = ANY (ARRAY[f1()])",
            &[("pt", Some(&[1]), None, None, false)],
            rec(&[INT4EQ, F1], &[], C_INT4),
        ),
        (
            "SELECT a FROM pt WHERE a = ANY (ARRAY[1, 2])",
            &[("pt", Some(&[1]), None, None, false)],
            rec(&[INT4EQ], &[], C_INT4),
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
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "DELETE FROM t USING u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt ON f1() = 1 WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
            ],
            rec(&[INT4EQ, F1], &[], C_INT4),
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = pt.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        // The control: the same join in a SELECT.
        (
            "SELECT 1 FROM t, u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt USING (a)",
            &[
                ("t", None, None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "DELETE FROM t USING u JOIN pt USING (a)",
            &[
                ("t", None, None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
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
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT d FROM t LEFT JOIN u ON u.a > 0",
            &[
                ("t", Some(&[]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            rec(&[INT4GT], &[], C_INT4),
        ),
        (
            "SELECT d FROM u ORDER BY a",
            &[("u", Some(&[1, 2]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT count(*) FROM u GROUP BY a",
            &[("u", Some(&[1]), None, None, false)],
            rec(&[COUNT], &[INT4EQ], &[]),
        ),
        (
            "SELECT count(*) FROM u HAVING max(a) > 0",
            &[("u", Some(&[1]), None, None, false)],
            rec(&[INT4GT, MAX, COUNT], &[], C_INT4),
        ),
        // `count(*)` is bigint: `bigint > integer` is `int84gt` (§3.5, step 2).
        (
            "SELECT count(*) FROM u HAVING count(*) > 0",
            &[("u", Some(&[]), None, None, false)],
            rec(&[INT84GT, COUNT], &[], C_INT8_INT4),
        ),
        (
            "SELECT d FROM u GROUP BY d ORDER BY d",
            &[("u", Some(&[2]), None, None, false)],
            rec(&[], &[TEXTEQ], &[]),
        ),
        // Card C-2i, follow-up C-2i-F2 (verdict C-2i's F2; PG17
        // `transformGroupClauseExpr`, `findTargetlistEntrySQL92`): a GROUP BY
        // item by position or by an output column's name is the select item's
        // expression, bound once. At the base and the card's tip the record
        // held `u` twice, the second entry read by nothing; and the group key
        // of an unknown select item was unknown, so no equality was recorded
        // where §5.1 gives the item's, text after §3.3's resolution (PG17
        // `addTargetToGroupList`, code reading, not run).
        (
            "SELECT (SELECT a FROM u LIMIT 1) FROM t GROUP BY 1",
            &[
                ("t", Some(&[]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT8], &[INT4EQ], &[]),
        ),
        (
            "SELECT 'y' FROM t GROUP BY 1",
            &[("t", Some(&[]), None, None, false)],
            rec(&[], &[TEXTEQ], &[]),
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
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.a) ON t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM t JOIN (u JOIN pt ON f1() = 1) ON t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
            ],
            rec(&[INT4EQ, F1], &[], C_INT4),
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("np", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN (np JOIN pt ON np.a = pt.a) ON u.a = np.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("np", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "DELETE FROM t USING u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("np", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "DELETE FROM t USING u JOIN (np JOIN pt ON np.a = pt.a) ON u.a = np.a WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("np", Some(&[1]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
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
            rec(&[INT4EQ], &[], C_INT4_BOOL),
        ),
        // A left-nested join was kept at the base too: a control.
        (
            "SELECT 1 FROM (u JOIN pt ON u.a = pt.b) JOIN t ON t.a = u.a",
            &[
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
                ("t", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ], &[], C_INT4),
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
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = (SELECT b FROM pt LIMIT 1)) ON t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
                ("pt", Some(&[2]), None, None, false),
            ],
            rec(&[INT4EQ, INT8], &[], C_INT4),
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
            rec(&[INT4EQ, INT8], &[], C_INT4_BOOL),
        ),
        (
            "SELECT 1 FROM cp JOIN (t JOIN t t2 ON t.a = (SELECT a FROM t LIMIT 1)) ON true",
            &[
                ("cp", Some(&[]), None, None, false),
                ("t", Some(&[1]), None, None, false),
                ("t", Some(&[]), None, None, false),
                ("t", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ, INT8], &[], C_INT4_BOOL),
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
            rec(&[INT4EQ, INT8], &[], C_INT4),
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1 FOR UPDATE) WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
                ("pt", Some(&[1]), None, Some(&[]), false),
            ],
            rec(&[INT4EQ, INT8], &[], C_INT4),
        ),
        (
            "DELETE FROM t USING u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1) WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, None, true),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ, INT8], &[], C_INT4),
        ),
        (
            "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1) WHERE t.a = u.a",
            &[
                ("t", Some(&[1]), None, Some(&[2]), false),
                ("u", Some(&[1]), None, None, false),
                ("pt", Some(&[]), None, None, false),
                ("pt", Some(&[1]), None, None, false),
            ],
            rec(&[INT4EQ, INT8], &[], C_INT4),
        ),
        // The gate's mutant Y1: the lone parenthesized locking shapes bind
        // (PG 17.11, `pg/c2c.out` T9a, T9b, T9d), and their lock is recorded.
        (
            "(SELECT a FROM t FOR UPDATE)",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT * FROM ((SELECT a FROM t FOR UPDATE)) s",
            &[("t", Some(&[1]), None, Some(&[]), false)],
            rec(&[], &[], &[]),
        ),
        (
            "(SELECT * FROM (SELECT a FROM t FOR UPDATE) x) UNION SELECT a FROM u",
            &[
                ("t", Some(&[1]), None, Some(&[]), false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[], &[INT4EQ], &[]),
        ),
        // Card C-2d, follow-up C-2c-F1 (the gate's P2a and P2d, `pg/c2c2.out`;
        // PG 17.11's `make_scalar_array_op`): an ANY/ALL array operand takes
        // the operator's right input type, and the element cast's function is
        // recorded, with every read and call inside the array.
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[1, 2])",
            &[("tv", Some(&[2]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM tv WHERE n = ALL (ARRAY[i])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM tv WHERE n = SOME (ARRAY[i])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i + 1])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC, INT4PL], &[], C_NUMERIC_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[(SELECT i FROM tv LIMIT 1)])",
            &[
                ("tv", Some(&[2]), None, None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            rec(&[NUMERIC_EQ, NUMERIC, INT8], &[], C_NUMERIC),
        ),
        // A WHERE clause before the FROM items' joins: the functions are in
        // order of first use, as `for_each_expr` visits them.
        (
            "SELECT 1 FROM t JOIN tv ON t.b = ANY (ARRAY[tv.tx]) WHERE tv.n = ANY (ARRAY[tv.i])",
            &[
                ("t", Some(&[2]), None, None, false),
                ("tv", Some(&[2, 3, 4]), None, None, false),
            ],
            rec(&[NUMERIC_EQ, NUMERIC, TEXTEQ], &[], C_NUMERIC_TEXT),
        ),
        // The same rule in PG17's second place: a subquery operand's one
        // output is coerced inside its query (the drafter's P3e and R1).
        (
            "SELECT 1 FROM tv WHERE n = ANY (SELECT i FROM tv)",
            &[
                ("tv", Some(&[2]), None, None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM tv WHERE n IN (SELECT i FROM tv)",
            &[
                ("tv", Some(&[2]), None, None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        // An array cast keeps its element cast's function (the drafter's
        // P3f and P3g; P3g is §8 O-8's kind, dropped by PG17's plan).
        (
            "SELECT ARRAY[i]::numeric[] FROM tv",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[NUMERIC], &[], &[]),
        ),
        (
            "SELECT 1 FROM (SELECT ARRAY[i]::numeric[] FROM tv) s",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[NUMERIC], &[], &[]),
        ),
        // The controls: an IN list, the left operand's cast, the array's own
        // element cast and a scalar subquery's were recorded at the base too.
        (
            "SELECT 1 FROM tv WHERE n IN (i)",
            &[("tv", Some(&[2, 3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM tv WHERE i = ANY (ARRAY[n])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i, n])",
            &[("tv", Some(&[2, 3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM tv WHERE n = (SELECT i FROM tv LIMIT 1)",
            &[
                ("tv", Some(&[2]), None, None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            rec(&[NUMERIC_EQ, NUMERIC, INT8], &[], C_NUMERIC),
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
            rec(&[INT4EQ], &[], C_INT4_BOOL),
        ),
        (
            "SELECT 1 FROM t WHERE c = ANY (ARRAY[a])",
            &[("t", Some(&[1, 3]), None, None, false)],
            rec(&[INT84EQ], &[], C_INT8_INT4),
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
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT CAST(ARRAY[v] AS varchar(2)[]) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT 1 FROM tv WHERE ARRAY[v]::varchar(2)[] IS NOT NULL",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT ARRAY['abc']::varchar(2)[]",
            &[],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT '{abc}'::varchar(2)[]",
            &[],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT ARRAY['abc']::varchar(3)[]",
            &[],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT '{abc}'::varchar(3)[]",
            &[],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT v::varchar(2)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[VARCHAROUT, ARRAY_IN], &[]),
        ),
        (
            "SELECT v::varchar(3)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[VARCHAROUT, ARRAY_IN], &[]),
        ),
        (
            "SELECT ARRAY[i]::varchar(2)[] FROM tv",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[VARCHAR], &[INT4OUT, VARCHARIN], &[]),
        ),
        (
            "SELECT 1 FROM tv ORDER BY ARRAY[v]::varchar(2)[]",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        // The array's own cast, written in an ANY operand: beside the
        // operator's function.
        (
            "SELECT 1 FROM tv WHERE v = ANY (ARRAY[v]::varchar(2)[])",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[TEXTEQ, VARCHAR], &[], C_TEXT),
        ),
        (
            "VALUES ('{abc}'::varchar(2)[])",
            &[],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT ARRAY[n]::numeric(3,1)[] FROM tv",
            &[("tv", Some(&[2]), None, None, false)],
            rec(&[NUMERIC_LENGTH], &[], &[]),
        ),
        (
            "SELECT '{1.0}'::numeric(3,1)[]",
            &[],
            rec(&[NUMERIC_LENGTH], &[], &[]),
        ),
        (
            "SELECT ARRAY['1 day 01:02:03.456'::interval]::interval(1)[]",
            &[],
            rec(&[INTERVAL], &[], &[]),
        ),
        (
            "SELECT '{1 day}'::interval(1)[]",
            &[],
            rec(&[INTERVAL], &[], &[]),
        ),
        (
            "SELECT ARRAY['2020-01-01 01:02:03.456'::timestamp]::timestamp(0)[]",
            &[],
            rec(&[TIMESTAMP], &[], &[]),
        ),
        (
            "SELECT '{2020-01-01 00:00:00}'::timestamp(0)[]",
            &[],
            rec(&[TIMESTAMP], &[], &[]),
        ),
        // The controls: the target's typmod is the array's own, as PG17
        // `exprTypmod` reads an `ARRAY[…]`, or there is none, so
        // `coerce_type_typmod` builds nothing: no node and no function.
        (
            "SELECT ARRAY[v]::varchar(3)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT ARRAY[v]::varchar[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT COALESCE(ARRAY[v], ARRAY[v])::varchar(3)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT ARRAY[n]::numeric(5,2)[] FROM tv",
            &[("tv", Some(&[2]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT ARRAY['1 day'::interval(1)]::interval(1)[]",
            &[],
            rec(&[], &[], &[]),
        ),
        // An element cast to an array of no typmod (PG17's I/O conversion).
        (
            "SELECT v::varchar[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[VARCHAROUT, ARRAY_IN], &[]),
        ),
        // §8 O-8's kind, as P3g's: PG 17.11 leaves no call in its plan of
        // either, the first a coercion to a looser typmod, the second an
        // output its plan drops. §5.1's record holds the call.
        (
            "SELECT ARRAY[v]::varchar(5)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT 1 FROM (SELECT ARRAY[v]::varchar(2)[] FROM tv) s",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        // The scalar forms: the controls, as at the base.
        (
            "SELECT v::varchar(2) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT n::numeric(3,1) FROM tv",
            &[("tv", Some(&[2]), None, None, false)],
            rec(&[NUMERIC_LENGTH], &[], &[]),
        ),
        (
            "SELECT ('1 day 01:02:03.456'::interval)::interval(1)",
            &[],
            rec(&[INTERVAL], &[], &[]),
        ),
        (
            "SELECT v::varchar(5) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT v::varchar(3) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        // An unknown element is coerced with no typmod, so the array is of
        // none and its cast builds the length node: recorded (card C-2f,
        // follow-up C-2e-F1; PG 17.11 casts the element inside the
        // constructor, the same function).
        (
            "SELECT ARRAY[v, 'x']::varchar(3)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        // A common type whose inputs differ in typmod only is of no typmod
        // (PG17 `select_common_typmod`), so no input is coerced and no length
        // function is recorded (the drafter's j1, j3, h1 and h2).
        (
            "SELECT COALESCE(v, 'q'::varchar) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT v FROM tv UNION SELECT 'q'::varchar",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[TEXTEQ], &[]),
        ),
        (
            "SELECT ARRAY[v] FROM tv UNION SELECT ARRAY['x'::varchar]",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[ARRAY_EQ], &[]),
        ),
        (
            "SELECT COALESCE(ARRAY[v], ARRAY['x'::varchar]) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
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
        ("SELECT NULL::varchar(2)[]", &[], rec(&[VARCHAR], &[], &[])),
        (
            "SELECT CAST(NULL AS varchar(3)[])",
            &[],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT NULL::varchar[]::varchar(2)[]",
            &[],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT 1 FROM tv WHERE NULL::varchar(2)[] IS NULL",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT NULL::numeric(3,1)[]",
            &[],
            rec(&[NUMERIC_LENGTH], &[], &[]),
        ),
        ("SELECT NULL::varchar(2)", &[], rec(&[], &[], &[])),
        (
            "SELECT (CASE WHEN v = 'a' THEN v END)::varchar(3) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR, TEXTEQ], &[], C_TEXT),
        ),
        (
            "SELECT (CASE WHEN v = 'a' THEN v ELSE NULL END)::varchar(3) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR, TEXTEQ], &[], C_TEXT),
        ),
        (
            "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION SELECT NULL) s",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[TEXTEQ], &[]),
        ),
        (
            "SELECT x::varchar(3)[] FROM (SELECT ARRAY[v, NULL] AS x FROM tv) s",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT column1::varchar(3) FROM (VALUES ((SELECT v FROM tv LIMIT 1)), (NULL)) s",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR, INT8], &[], &[]),
        ),
        (
            "SELECT GREATEST(v, NULL)::varchar(3) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "SELECT COALESCE(v, 'abcdef') FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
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
            rec(&[COUNT_ANY], &[], &[]),
        ),
        (
            "INSERT INTO t(a) VALUES (3) LIMIT (SELECT count(c) FROM t)",
            &[
                ("t", None, Some(&[1]), None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            rec(&[COUNT_ANY], &[], &[]),
        ),
        (
            "INSERT INTO t(a) VALUES (4) OFFSET (SELECT count(c) FROM t)",
            &[
                ("t", None, Some(&[1]), None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            rec(&[COUNT_ANY], &[], &[]),
        ),
        (
            "INSERT INTO t(a) VALUES (9) ORDER BY (SELECT count(*) FROM u)",
            &[
                ("t", None, Some(&[1]), None, false),
                ("u", Some(&[]), None, None, false),
            ],
            rec(&[COUNT], &[], &[]),
        ),
        (
            "INSERT INTO t(a) VALUES (10) ORDER BY 1 + 1",
            &[("t", None, Some(&[1]), None, false)],
            rec(&[INT4PL], &[], C_INT4),
        ),
        (
            "INSERT INTO t(a) VALUES (11) LIMIT 1 + 1",
            &[("t", None, Some(&[1]), None, false)],
            // `LIMIT 1 + 1` casts its int4 count to bigint through `int8(integer)`.
            rec(&[INT8, INT4PL], &[], C_INT4),
        ),
        // Card C-2f, the sweep pilot's N-1 (D-11; PG 17.11,
        // `C-2f-card/pg/c2f3.out` G01): the outer `count`'s level reads no
        // column, the inner `max` reads `tv (v)`. XX000 at the base. Card C-2i
        // (follow-up C-2f-F4): an aggregate's arguments are bound once, so
        // the range table has no entry of a second binding, read by nothing:
        // the card C-2f's row named two entries, and the base recorded three.
        (
            "SELECT count((SELECT max(v) FROM tv)) FROM tv",
            &[
                ("tv", Some(&[]), None, None, false),
                ("tv", Some(&[1]), None, None, false),
            ],
            rec(&[COUNT_ANY, MAX_TEXT], &[], &[]),
        ),
        // Card C-2i, follow-up C-2f-F1 (verdict C-2f's class finding; PG
        // 17.11, the C-2f gate's `pg/gf.out` and `pg/gate3.out`): an INSERT
        // source's typed or unknown NULL assigned to a typmod'd column has
        // §3.4's length node at the source's output (D-1), which rule g
        // records; the functions are in order of first use, the body's
        // before its clauses'. The row path (W03) and a leaf of the target's
        // own typmod (W09) record none; W06 is §8 O-8's kind (T-1).
        (
            "INSERT INTO tv(v) VALUES (NULL), ((SELECT v FROM tv LIMIT 1)) LIMIT 2",
            &[
                ("tv", None, Some(&[1]), None, false),
                ("tv", Some(&[1]), None, None, false),
            ],
            rec(&[VARCHAR, INT8], &[], &[]),
        ),
        (
            "INSERT INTO tv(v) VALUES (NULL), ((SELECT v FROM tv LIMIT 1))",
            &[
                ("tv", None, Some(&[1]), None, false),
                ("tv", Some(&[1]), None, None, false),
            ],
            rec(&[INT8], &[], &[]),
        ),
        (
            "INSERT INTO tv(v) SELECT NULL::varchar FROM tv LIMIT 1",
            &[
                ("tv", None, Some(&[1]), None, false),
                ("tv", Some(&[]), None, None, false),
            ],
            rec(&[VARCHAR, INT8], &[], &[]),
        ),
        (
            "INSERT INTO tv(v) SELECT NULL::varchar FROM tv",
            &[
                ("tv", None, Some(&[1]), None, false),
                ("tv", Some(&[]), None, None, false),
            ],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "INSERT INTO tv(v) VALUES ((SELECT v FROM tv LIMIT 1)) LIMIT 2",
            &[
                ("tv", None, Some(&[1]), None, false),
                ("tv", Some(&[1]), None, None, false),
            ],
            rec(&[INT8], &[], &[]),
        ),
        (
            "INSERT INTO tv(v) VALUES (NULL::varchar), (NULL::varchar) OFFSET 0",
            &[("tv", None, Some(&[1]), None, false)],
            rec(&[VARCHAR, INT8], &[], &[]),
        ),
        (
            "INSERT INTO tv(v) SELECT v FROM tv UNION ALL SELECT NULL::varchar",
            &[
                ("tv", None, Some(&[1]), None, false),
                ("tv", Some(&[1]), None, None, false),
            ],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "INSERT INTO tv(v) SELECT x FROM (SELECT NULL::varchar AS x FROM tv LIMIT 1) s",
            &[
                ("tv", None, Some(&[1]), None, false),
                ("tv", Some(&[]), None, None, false),
            ],
            rec(&[VARCHAR, INT8], &[], &[]),
        ),
        // Card C-2i, follow-up C-2f-F1 (b) (verdict C-2f's mutant J2; PG
        // 17.11, the C-2e gate's `pg/g2e3.out` Z1): the NULL assigned to the
        // `varchar(2)[]` column takes the element's length node on the row
        // path too (card C-2f, D-1).
        (
            "INSERT INTO ta VALUES (NULL)",
            &[("ta", None, Some(&[1]), None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        // Card C-2i, follow-up C-2f-T7 (verdict C-2f's T-7; PG 17.11,
        // `C-2f-card/gate/pg/gate.out` Z01): the aggregate is the subquery's
        // level's, where `u.a` is read; `t.a` is an outer read, as the base
        // records for `SELECT t.b, (SELECT t.a FROM u LIMIT 1) FROM t`. The
        // record is the same wherever the aggregate is placed: the parent
        // `count` in order of first use before its argument's `+`, an
        // operator call whose function and closure follow (G01's order).
        (
            "SELECT t.b, (SELECT count(t.a + u.a) FROM u) FROM t ORDER BY 1",
            &[
                ("t", Some(&[1, 2]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[COUNT_ANY, INT4PL], &[], C_INT4),
        ),
        // Card C-2i's rework (verdict C-2i; PG 17.11, the C-2i gate's
        // `pg/g2i.out` N1, which runs there with sum 2): an outer level's
        // aggregate inside an inner one's arguments, over a column of the
        // inner level, is not nested (follow-up C-2i-F1), and the record is
        // the same wherever each is placed: `sum`, then its argument's `+`,
        // an int4 beside an int8 through `int48pl`, then `count`, then the
        // closure of int4 and int8, in that order.
        (
            "SELECT (SELECT sum(u.a + count(t.a)) FROM u) FROM t",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[SUM_INT8, INT48PL, COUNT_ANY], &[], C_INT4_INT8),
        ),
        // Card C-2h (draft 4 of §5.1): the worked examples of §5.1, the
        // order-pinning rows of its mutants, and the rows of the calls the
        // three bullets add (rules i, j and k). A row's slices are the
        // closure's, after the walk's and the rules' functions.
        //
        // §5.1's worked examples. The third: the LIKE operator's negator
        // follows the closure (step 4), and `textnlike` is no member.
        (
            "SELECT 1 FROM tv WHERE NOT (i < 1)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4LT], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM t JOIN u ON t.c = u.a WHERE u.a = 1::int2",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            // The walk meets WHERE before a join's ON, and `1::int2` is a
            // function cast node, `int2(int4)`; the types first met are int4,
            // int2, int8, and every ordered pair of them is closed.
            rec(&[INT42EQ, INT2, INT84EQ], &[], C_INT4_INT2_INT8),
        ),
        (
            "SELECT 1 FROM tv WHERE tx LIKE 'a%'",
            &[("tv", Some(&[4]), None, None, false)],
            rec(&[TEXTLIKE], &[], C_TEXT_NLIKE),
        ),
        (
            "SELECT 1 FROM tv WHERE NOT (tx LIKE 'a%')",
            &[("tv", Some(&[4]), None, None, false)],
            rec(&[TEXTLIKE], &[], C_TEXT_NLIKE),
        ),
        // F1 (rule h; `s4c` S, `s4d` T, `s4e` E): the equality of the
        // subquery's side, `u.a` int4, at the operator's place, after its own
        // function `int84eq`.
        (
            "SELECT c IN (SELECT a FROM u) FROM t",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT84EQ, INT4EQ], &[], C_INT8_INT4),
        ),
        // The closure's pairs: every ordered pair of int8 and int4, the self
        // pairs and the commuted one included (the mutants
        // PRIV-CLOSURE-SELF-PAIR-DROPPED and PRIV-CLOSURE-ONE-WAY).
        (
            "SELECT 1 FROM t JOIN u ON t.c = u.a",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT84EQ], &[], C_INT8_INT4),
        ),
        // T-7 (rule h; `s4f` P, T, N, O; `s4g` G, Q): a list PG17 may hash
        // records the equality and the hash of its type, after the operator's
        // own function; a NOT IN list the negator's function first.
        (
            "SELECT 1 FROM tv WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8, 9)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE i NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4NE, INT4EQ, HASHINT4], &[], C_INT4),
        ),
        // No hash at a short list's place: `hashint4` is in the slice alone.
        (
            "SELECT 1 FROM tv WHERE i IN (1, 2)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE i = ANY (ARRAY[1, 2])",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        // An array that is a FROM subquery's output column, an expression,
        // qualifies (PRIV-SAOP-COLUMN-EXEMPT).
        (
            "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s WHERE i = ANY (s.arr)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        // A cross-type list: T-7 adds nothing; `hashint8` is in the slice
        // before `hashint4`.
        (
            "SELECT 1 FROM t WHERE c IN (1, 2, 3, 4, 5, 6, 7, 8, 9)",
            &[("t", Some(&[3]), None, None, false)],
            rec(&[INT84EQ], &[], C_INT8_INT4),
        ),
        // The comparisons differ (`numeric_eq`, then `int4eq`): T-7 adds nothing.
        (
            "SELECT 1 FROM tv WHERE i IN (1.5, 2, 3, 4, 5, 6, 7, 8, 9)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC, INT4EQ], &[], C_NUMERIC_INT4),
        ),
        // The closure (rule k; `s4h` X, SWV; `s4i` R1–R4, O8; `s4j` J).
        (
            "SELECT 1 FROM tv WHERE i = 1",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE i <> 1",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4NE], &[], C_INT4),
        ),
        // The `=`'s own function first; `int4ne` is in the slice.
        (
            "SELECT 1 FROM tv WHERE NOT (i = 1)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE tx ~<~ 'a'",
            &[("tv", Some(&[4]), None, None, false)],
            rec(&[TEXT_PATTERN_LT], &[], C_TEXT),
        ),
        // A bool column standing as a qual adds bool (D-10; `OFFSET 0` casts
        // its count to bigint through `int8(integer)`).
        (
            "SELECT 1 FROM (SELECT true AS f FROM tv OFFSET 0) s WHERE f",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[INT8], &[], C_BOOL),
        ),
        (
            "SELECT 1 FROM (SELECT true AS x FROM tv OFFSET 0) s WHERE NOT (x <> true)",
            &[("tv", Some(&[]), None, None, false)],
            // The top query's WHERE is walked before the FROM subquery's OFFSET.
            rec(&[BOOLNE, INT8], &[], C_BOOL),
        ),
        // `starts_with(text, text)` returns bool: its arguments' types close.
        (
            "SELECT 1 FROM tv WHERE starts_with(tx, 'a')",
            &[("tv", Some(&[4]), None, None, false)],
            rec(&[STARTS_WITH], &[], C_TEXT),
        ),
        // Rule j (D-11, D-15; `s4k` K01–K10, `g17` C and F, `g19` X, `g20`):
        // the calls of a relation's CHECK constraints, of the defaults the row
        // takes and of its stored generated columns follow the walk's, for
        // each relation entry in range-table order. `ca`'s CHECK `i < 10::int8`
        // calls `int48lt(int4, int8)`, then the function cast `int8(int4)` of
        // its constant; its types close with the statement's.
        (
            "SELECT count(*) FROM (SELECT i FROM ca UNION ALL SELECT i FROM cb) s WHERE i > 20",
            &[
                ("ca", Some(&[1]), None, None, false),
                ("cb", Some(&[1]), None, None, false),
            ],
            rec(&[INT4GT, COUNT], &[INT48LT, INT8], C_INT4_INT8),
        ),
        (
            "SELECT count(*) FROM ca",
            &[("ca", Some(&[]), None, None, false)],
            rec(&[COUNT], &[INT48LT, INT8], C_INT4_INT8),
        ),
        (
            "INSERT INTO ca VALUES (1)",
            &[("ca", None, Some(&[1]), None, false)],
            rec(&[INT48LT, INT8], &[], C_INT4_INT8),
        ),
        (
            "UPDATE ca SET i = 2",
            &[("ca", None, None, Some(&[1]), false)],
            rec(&[INT48LT, INT8], &[], C_INT4_INT8),
        ),
        // Follow-up C-2-SPEC-4-F10 (D-15): the no-row statements hold the
        // calls always, where 17.11 checks them only when a row is written
        // (§8 O-8). A boolean constant as a qual adds bool (D-10 (iii)).
        (
            "UPDATE ca SET i = 2 WHERE false",
            &[("ca", None, None, Some(&[1]), false)],
            rec(&[], &[INT48LT, INT8], C_BOOL_INT4_INT8),
        ),
        // `dd (a int4, b timestamptz DEFAULT now(), c int8 DEFAULT length('abc'))`:
        // the defaults of the columns the row makes take theirs, in catalog order.
        (
            "INSERT INTO dd (a) VALUES (1)",
            &[("dd", None, Some(&[1]), None, false)],
            rec(&[NOW, LENGTH], &[], &[]),
        ),
        (
            "INSERT INTO dd (a, b) VALUES (1, NULL)",
            &[("dd", None, Some(&[1, 2]), None, false)],
            rec(&[LENGTH], &[], &[]),
        ),
        (
            "INSERT INTO dd DEFAULT VALUES",
            &[("dd", None, Some(&[]), None, false)],
            rec(&[NOW, LENGTH], &[], &[]),
        ),
        (
            "INSERT INTO dd VALUES (2)",
            &[("dd", None, Some(&[1]), None, false)],
            rec(&[NOW, LENGTH], &[], &[]),
        ),
        (
            "UPDATE dd SET b = DEFAULT",
            &[("dd", None, None, Some(&[2]), false)],
            rec(&[NOW], &[], &[]),
        ),
        (
            "INSERT INTO dd (a, c) VALUES (1, DEFAULT)",
            &[("dd", None, Some(&[1, 3]), None, false)],
            rec(&[NOW, LENGTH], &[], &[]),
        ),
        (
            "INSERT INTO dd (a) SELECT 1 WHERE false",
            &[("dd", None, Some(&[1]), None, false)],
            rec(&[NOW, LENGTH], &[], C_BOOL),
        ),
        // `gc (…, g int4 GENERATED ALWAYS AS (i * 2) STORED)`: every INSERT
        // and UPDATE holds the generated column's calls; DELETE takes none.
        (
            "INSERT INTO gc (i) VALUES (3)",
            &[("gc", None, Some(&[1]), None, false)],
            rec(&[INT4MUL], &[], C_INT4),
        ),
        (
            "UPDATE gc SET j = 2",
            &[("gc", None, None, Some(&[2]), false)],
            rec(&[INT4MUL], &[], C_INT4),
        ),
        (
            "DELETE FROM gc",
            &[("gc", None, None, None, true)],
            rec(&[], &[], &[]),
        ),
        // D-12 (`g17` F; `g19` X): an SQL body's calls follow its function.
        (
            "SELECT lpad(tx, 5) FROM tv",
            &[("tv", Some(&[4]), None, None, false)],
            rec(&[LPAD_2, LPAD_3], &[], &[]),
        ),
        (
            "SELECT 1 + '2020-01-01'::date",
            &[],
            // `integer_pl_date(int4, date)`'s body calls `date_pli(date, int4)`.
            rec(&[INTEGER_PL_DATE, DATE_PLI], &[], C_INT4_DATE),
        ),
        (
            "SELECT round(n) FROM tv",
            &[("tv", Some(&[2]), None, None, false)],
            rec(&[ROUND_NUMERIC, ROUND_NUMERIC_INT4], &[], &[]),
        ),
    ];
    // Every mismatch is reported, not the first alone.
    let mut failures = Vec::new();
    for (sql, entries, functions) in &cases {
        let statement = bind(&c, "postgres", DEFAULT_PATH, sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        if statement.privileges != expected(&c, entries, functions) {
            failures.push(format!(
                "{sql}\n      found    {:?}\n      expected {:?}",
                statement.privileges,
                expected(&c, entries, functions)
            ));
        }
        // P1: the record is a function of the bound statement and the catalog's rows.
        if nucleus_sql::privileges::record(&statement, &c) != statement.privileges {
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
