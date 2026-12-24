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
//!
//! Card C-2j (the rest of draft 4's §5.2 pairs; a tests-only card after
//! C-2h and C-2i): the shapes its Work 3 names, the new pairs of
//! `t_priv_check`, and one row per new slice of the type-family closure
//! (card C-2j, D-2: date, time, timestamp, timestamptz, interval, bytea,
//! uuid, jsonb, float4, float8, int2 and varchar, and the two-type sets the
//! per-member sweep meets). A row the base's record gives otherwise than
//! the card's table is written as the record gives, and its comment says so.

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
/// `nine(int4)`, an SQL function whose body is a NOT IN of nine constants (card C-2u, R3).
const NINE: Fun = (61_900, "nine");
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
// Card C-2j (the rest of §5.2's pairs): the functions of the new slices
// (D-2) and of the new rows, by oid and name as the fixture's rows give
// them. `float8` is two cast functions, of int4 and of numeric; `text` is
// the cast function of bool.
const TEXTOUT: Fun = (47, "textout");
const FLOAT4EQ: Fun = (287, "float4eq");
const FLOAT4NE: Fun = (288, "float4ne");
const FLOAT4LT: Fun = (289, "float4lt");
const FLOAT4LE: Fun = (290, "float4le");
const FLOAT4GT: Fun = (291, "float4gt");
const FLOAT4GE: Fun = (292, "float4ge");
const FLOAT8EQ: Fun = (293, "float8eq");
const FLOAT8NE: Fun = (294, "float8ne");
const FLOAT8LT: Fun = (295, "float8lt");
const FLOAT8LE: Fun = (296, "float8le");
const FLOAT8GT: Fun = (297, "float8gt");
const FLOAT8GE: Fun = (298, "float8ge");
const FLOAT48EQ: Fun = (299, "float48eq");
const FLOAT48NE: Fun = (300, "float48ne");
const FLOAT48LT: Fun = (301, "float48lt");
const FLOAT48LE: Fun = (302, "float48le");
const FLOAT48GT: Fun = (303, "float48gt");
const FLOAT48GE: Fun = (304, "float48ge");
const FLOAT84EQ: Fun = (305, "float84eq");
const FLOAT84NE: Fun = (306, "float84ne");
const FLOAT84LT: Fun = (307, "float84lt");
const FLOAT84LE: Fun = (308, "float84le");
const FLOAT84GT: Fun = (309, "float84gt");
const FLOAT84GE: Fun = (310, "float84ge");
const FLOAT8_INT4: Fun = (316, "float8");
const BTFLOAT4CMP: Fun = (354, "btfloat4cmp");
const BTFLOAT8CMP: Fun = (355, "btfloat8cmp");
const HASHFLOAT4EXTENDED: Fun = (443, "hashfloat4extended");
const HASHFLOAT8EXTENDED: Fun = (444, "hashfloat8extended");
const HASHFLOAT4: Fun = (451, "hashfloat4");
const HASHFLOAT8: Fun = (452, "hashfloat8");
const HASHVARLENA: Fun = (456, "hashvarlena");
const ARRAY_OUT: Fun = (751, "array_out");
const HASHVARLENAEXTENDED: Fun = (772, "hashvarlenaextended");
const TIME_LT: Fun = (1102, "time_lt");
const TIME_LE: Fun = (1103, "time_le");
const TIME_GT: Fun = (1104, "time_gt");
const TIME_GE: Fun = (1105, "time_ge");
const TIME_NE: Fun = (1106, "time_ne");
const TIME_CMP: Fun = (1107, "time_cmp");
const TIME_EQ: Fun = (1145, "time_eq");
const TIMESTAMPTZ_EQ: Fun = (1152, "timestamptz_eq");
const TIMESTAMPTZ_NE: Fun = (1153, "timestamptz_ne");
const TIMESTAMPTZ_LT: Fun = (1154, "timestamptz_lt");
const TIMESTAMPTZ_LE: Fun = (1155, "timestamptz_le");
const TIMESTAMPTZ_GE: Fun = (1156, "timestamptz_ge");
const TIMESTAMPTZ_GT: Fun = (1157, "timestamptz_gt");
const INTERVAL_EQ: Fun = (1162, "interval_eq");
const INTERVAL_NE: Fun = (1163, "interval_ne");
const INTERVAL_LT: Fun = (1164, "interval_lt");
const INTERVAL_LE: Fun = (1165, "interval_le");
const INTERVAL_GE: Fun = (1166, "interval_ge");
const INTERVAL_GT: Fun = (1167, "interval_gt");
const TEXTREGEXEQ: Fun = (1254, "textregexeq");
const TEXTREGEXNE: Fun = (1256, "textregexne");
const TIMESTAMPTZ_CMP: Fun = (1314, "timestamptz_cmp");
const INTERVAL_CMP: Fun = (1315, "interval_cmp");
const TEXTICLIKE: Fun = (1633, "texticlike");
const TEXTICNLIKE: Fun = (1634, "texticnlike");
const TIME_HASH: Fun = (1688, "time_hash");
const INTERVAL_HASH: Fun = (1697, "interval_hash");
const FLOAT8_NUMERIC: Fun = (1746, "float8");
const BYTEAEQ: Fun = (1948, "byteaeq");
const BYTEALT: Fun = (1949, "bytealt");
const BYTEALE: Fun = (1950, "byteale");
const BYTEAGT: Fun = (1951, "byteagt");
const BYTEAGE: Fun = (1952, "byteage");
const BYTEANE: Fun = (1953, "byteane");
const BYTEACMP: Fun = (1954, "byteacmp");
const TIMESTAMP_HASH: Fun = (2039, "timestamp_hash");
const TIMESTAMP_CMP: Fun = (2045, "timestamp_cmp");
const TIMESTAMP_EQ: Fun = (2052, "timestamp_eq");
const TIMESTAMP_NE: Fun = (2053, "timestamp_ne");
const TIMESTAMP_LT: Fun = (2054, "timestamp_lt");
const TIMESTAMP_LE: Fun = (2055, "timestamp_le");
const TIMESTAMP_GE: Fun = (2056, "timestamp_ge");
const TIMESTAMP_GT: Fun = (2057, "timestamp_gt");
const BTFLOAT48CMP: Fun = (2194, "btfloat48cmp");
const BTFLOAT84CMP: Fun = (2195, "btfloat84cmp");
const DATE_LT_TIMESTAMP: Fun = (2338, "date_lt_timestamp");
const DATE_LE_TIMESTAMP: Fun = (2339, "date_le_timestamp");
const DATE_EQ_TIMESTAMP: Fun = (2340, "date_eq_timestamp");
const DATE_GT_TIMESTAMP: Fun = (2341, "date_gt_timestamp");
const DATE_GE_TIMESTAMP: Fun = (2342, "date_ge_timestamp");
const DATE_NE_TIMESTAMP: Fun = (2343, "date_ne_timestamp");
const DATE_CMP_TIMESTAMP: Fun = (2344, "date_cmp_timestamp");
const DATE_LT_TIMESTAMPTZ: Fun = (2351, "date_lt_timestamptz");
const DATE_LE_TIMESTAMPTZ: Fun = (2352, "date_le_timestamptz");
const DATE_EQ_TIMESTAMPTZ: Fun = (2353, "date_eq_timestamptz");
const DATE_GT_TIMESTAMPTZ: Fun = (2354, "date_gt_timestamptz");
const DATE_GE_TIMESTAMPTZ: Fun = (2355, "date_ge_timestamptz");
const DATE_NE_TIMESTAMPTZ: Fun = (2356, "date_ne_timestamptz");
const DATE_CMP_TIMESTAMPTZ: Fun = (2357, "date_cmp_timestamptz");
const TIMESTAMP_LT_DATE: Fun = (2364, "timestamp_lt_date");
const TIMESTAMP_LE_DATE: Fun = (2365, "timestamp_le_date");
const TIMESTAMP_EQ_DATE: Fun = (2366, "timestamp_eq_date");
const TIMESTAMP_GT_DATE: Fun = (2367, "timestamp_gt_date");
const TIMESTAMP_GE_DATE: Fun = (2368, "timestamp_ge_date");
const TIMESTAMP_NE_DATE: Fun = (2369, "timestamp_ne_date");
const TIMESTAMP_CMP_DATE: Fun = (2370, "timestamp_cmp_date");
const TIMESTAMPTZ_LT_DATE: Fun = (2377, "timestamptz_lt_date");
const TIMESTAMPTZ_LE_DATE: Fun = (2378, "timestamptz_le_date");
const TIMESTAMPTZ_EQ_DATE: Fun = (2379, "timestamptz_eq_date");
const TIMESTAMPTZ_GT_DATE: Fun = (2380, "timestamptz_gt_date");
const TIMESTAMPTZ_GE_DATE: Fun = (2381, "timestamptz_ge_date");
const TIMESTAMPTZ_NE_DATE: Fun = (2382, "timestamptz_ne_date");
const TIMESTAMPTZ_CMP_DATE: Fun = (2383, "timestamptz_cmp_date");
const TIMESTAMP_LT_TIMESTAMPTZ: Fun = (2520, "timestamp_lt_timestamptz");
const TIMESTAMP_LE_TIMESTAMPTZ: Fun = (2521, "timestamp_le_timestamptz");
const TIMESTAMP_EQ_TIMESTAMPTZ: Fun = (2522, "timestamp_eq_timestamptz");
const TIMESTAMP_GT_TIMESTAMPTZ: Fun = (2523, "timestamp_gt_timestamptz");
const TIMESTAMP_GE_TIMESTAMPTZ: Fun = (2524, "timestamp_ge_timestamptz");
const TIMESTAMP_NE_TIMESTAMPTZ: Fun = (2525, "timestamp_ne_timestamptz");
const TIMESTAMP_CMP_TIMESTAMPTZ: Fun = (2526, "timestamp_cmp_timestamptz");
const TIMESTAMPTZ_LT_TIMESTAMP: Fun = (2527, "timestamptz_lt_timestamp");
const TIMESTAMPTZ_LE_TIMESTAMP: Fun = (2528, "timestamptz_le_timestamp");
const TIMESTAMPTZ_EQ_TIMESTAMP: Fun = (2529, "timestamptz_eq_timestamp");
const TIMESTAMPTZ_GT_TIMESTAMP: Fun = (2530, "timestamptz_gt_timestamp");
const TIMESTAMPTZ_GE_TIMESTAMP: Fun = (2531, "timestamptz_ge_timestamp");
const TIMESTAMPTZ_NE_TIMESTAMP: Fun = (2532, "timestamptz_ne_timestamp");
const TIMESTAMPTZ_CMP_TIMESTAMP: Fun = (2533, "timestamptz_cmp_timestamp");
const CORR: Fun = (2829, "corr");
const UUID_LT: Fun = (2954, "uuid_lt");
const UUID_LE: Fun = (2955, "uuid_le");
const UUID_EQ: Fun = (2956, "uuid_eq");
const UUID_GE: Fun = (2957, "uuid_ge");
const UUID_GT: Fun = (2958, "uuid_gt");
const UUID_NE: Fun = (2959, "uuid_ne");
const UUID_CMP: Fun = (2960, "uuid_cmp");
const UUID_HASH: Fun = (2963, "uuid_hash");
const TEXT: Fun = (2971, "text");
const BTFLOAT4SORTSUPPORT: Fun = (3132, "btfloat4sortsupport");
const BTFLOAT8SORTSUPPORT: Fun = (3133, "btfloat8sortsupport");
const TIMESTAMP_SORTSUPPORT: Fun = (3137, "timestamp_sortsupport");
const UUID_SORTSUPPORT: Fun = (3300, "uuid_sortsupport");
const BYTEA_SORTSUPPORT: Fun = (3331, "bytea_sortsupport");
const TIME_HASH_EXTENDED: Fun = (3409, "time_hash_extended");
const TIMESTAMP_HASH_EXTENDED: Fun = (3411, "timestamp_hash_extended");
const UUID_HASH_EXTENDED: Fun = (3412, "uuid_hash_extended");
const JSONB_HASH_EXTENDED: Fun = (3416, "jsonb_hash_extended");
const INTERVAL_HASH_EXTENDED: Fun = (3418, "interval_hash_extended");
const STRING_AGG: Fun = (3538, "string_agg");
const JSONB_NE: Fun = (4038, "jsonb_ne");
const JSONB_LT: Fun = (4039, "jsonb_lt");
const JSONB_GT: Fun = (4040, "jsonb_gt");
const JSONB_LE: Fun = (4041, "jsonb_le");
const JSONB_GE: Fun = (4042, "jsonb_ge");
const JSONB_EQ: Fun = (4043, "jsonb_eq");
const JSONB_CMP: Fun = (4044, "jsonb_cmp");
const JSONB_HASH: Fun = (4045, "jsonb_hash");
const IN_RANGE_INTERVAL: Fun = (4136, "in_range");
const IN_RANGE_FLOAT8_FLOAT8: Fun = (4139, "in_range");
const IN_RANGE_FLOAT4_FLOAT8: Fun = (4140, "in_range");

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
// Card C-2j (D-2): the pairs of the new slices, in the record's order as
// above: members by strategy, procedures by number, the `=` member's negator.
// The cross-type pairs of `datetime_ops`, `float_ops`, `integer_ops` and
// their hash families are over (left, right) as the name gives them.
const B_DATE_TIMESTAMP: &[Fun] = &[
    DATE_LT_TIMESTAMP,
    DATE_LE_TIMESTAMP,
    DATE_EQ_TIMESTAMP,
    DATE_GE_TIMESTAMP,
    DATE_GT_TIMESTAMP,
    DATE_CMP_TIMESTAMP,
    DATE_NE_TIMESTAMP,
];
const B_DATE_TIMESTAMPTZ: &[Fun] = &[
    DATE_LT_TIMESTAMPTZ,
    DATE_LE_TIMESTAMPTZ,
    DATE_EQ_TIMESTAMPTZ,
    DATE_GE_TIMESTAMPTZ,
    DATE_GT_TIMESTAMPTZ,
    DATE_CMP_TIMESTAMPTZ,
    DATE_NE_TIMESTAMPTZ,
];
const B_TIMESTAMP_DATE: &[Fun] = &[
    TIMESTAMP_LT_DATE,
    TIMESTAMP_LE_DATE,
    TIMESTAMP_EQ_DATE,
    TIMESTAMP_GE_DATE,
    TIMESTAMP_GT_DATE,
    TIMESTAMP_CMP_DATE,
    TIMESTAMP_NE_DATE,
];
const B_TIMESTAMP: &[Fun] = &[
    TIMESTAMP_LT,
    TIMESTAMP_LE,
    TIMESTAMP_EQ,
    TIMESTAMP_GE,
    TIMESTAMP_GT,
    TIMESTAMP_CMP,
    TIMESTAMP_SORTSUPPORT,
    BTEQUALIMAGE,
    TIMESTAMP_NE,
];
const H_TIMESTAMP: &[Fun] = &[
    TIMESTAMP_EQ,
    TIMESTAMP_HASH,
    TIMESTAMP_HASH_EXTENDED,
    TIMESTAMP_NE,
];
const B_TIMESTAMP_TIMESTAMPTZ: &[Fun] = &[
    TIMESTAMP_LT_TIMESTAMPTZ,
    TIMESTAMP_LE_TIMESTAMPTZ,
    TIMESTAMP_EQ_TIMESTAMPTZ,
    TIMESTAMP_GE_TIMESTAMPTZ,
    TIMESTAMP_GT_TIMESTAMPTZ,
    TIMESTAMP_CMP_TIMESTAMPTZ,
    TIMESTAMP_NE_TIMESTAMPTZ,
];
const B_TIMESTAMPTZ_DATE: &[Fun] = &[
    TIMESTAMPTZ_LT_DATE,
    TIMESTAMPTZ_LE_DATE,
    TIMESTAMPTZ_EQ_DATE,
    TIMESTAMPTZ_GE_DATE,
    TIMESTAMPTZ_GT_DATE,
    TIMESTAMPTZ_CMP_DATE,
    TIMESTAMPTZ_NE_DATE,
];
const B_TIMESTAMPTZ_TIMESTAMP: &[Fun] = &[
    TIMESTAMPTZ_LT_TIMESTAMP,
    TIMESTAMPTZ_LE_TIMESTAMP,
    TIMESTAMPTZ_EQ_TIMESTAMP,
    TIMESTAMPTZ_GE_TIMESTAMP,
    TIMESTAMPTZ_GT_TIMESTAMP,
    TIMESTAMPTZ_CMP_TIMESTAMP,
    TIMESTAMPTZ_NE_TIMESTAMP,
];
const B_TIMESTAMPTZ: &[Fun] = &[
    TIMESTAMPTZ_LT,
    TIMESTAMPTZ_LE,
    TIMESTAMPTZ_EQ,
    TIMESTAMPTZ_GE,
    TIMESTAMPTZ_GT,
    TIMESTAMPTZ_CMP,
    TIMESTAMP_SORTSUPPORT,
    BTEQUALIMAGE,
    TIMESTAMPTZ_NE,
];
const H_TIMESTAMPTZ: &[Fun] = &[
    TIMESTAMPTZ_EQ,
    TIMESTAMP_HASH,
    TIMESTAMP_HASH_EXTENDED,
    TIMESTAMPTZ_NE,
];
const B_FLOAT4: &[Fun] = &[
    FLOAT4LT,
    FLOAT4LE,
    FLOAT4EQ,
    FLOAT4GE,
    FLOAT4GT,
    BTFLOAT4CMP,
    BTFLOAT4SORTSUPPORT,
    FLOAT4NE,
];
const B_FLOAT4_FLOAT8: &[Fun] = &[
    FLOAT48LT,
    FLOAT48LE,
    FLOAT48EQ,
    FLOAT48GE,
    FLOAT48GT,
    BTFLOAT48CMP,
    IN_RANGE_FLOAT4_FLOAT8,
    FLOAT48NE,
];
const B_FLOAT8_FLOAT4: &[Fun] = &[
    FLOAT84LT,
    FLOAT84LE,
    FLOAT84EQ,
    FLOAT84GE,
    FLOAT84GT,
    BTFLOAT84CMP,
    FLOAT84NE,
];
const B_FLOAT8: &[Fun] = &[
    FLOAT8LT,
    FLOAT8LE,
    FLOAT8EQ,
    FLOAT8GE,
    FLOAT8GT,
    BTFLOAT8CMP,
    BTFLOAT8SORTSUPPORT,
    IN_RANGE_FLOAT8_FLOAT8,
    FLOAT8NE,
];
const H_FLOAT4: &[Fun] = &[FLOAT4EQ, HASHFLOAT4, HASHFLOAT4EXTENDED, FLOAT4NE];
const H_FLOAT4_FLOAT8: &[Fun] = &[FLOAT48EQ, FLOAT48NE];
const H_FLOAT8_FLOAT4: &[Fun] = &[FLOAT84EQ, FLOAT84NE];
const H_FLOAT8: &[Fun] = &[FLOAT8EQ, HASHFLOAT8, HASHFLOAT8EXTENDED, FLOAT8NE];
const H_INT2_INT4: &[Fun] = &[INT24EQ, INT24NE];
const H_INT2_INT8: &[Fun] = &[INT28EQ, INT28NE];
const H_INT4_INT2: &[Fun] = &[INT42EQ, INT42NE];
const H_INT4_INT8: &[Fun] = &[INT48EQ, INT48NE];
const H_INT8_INT2: &[Fun] = &[INT82EQ, INT82NE];
const H_INT8_INT4: &[Fun] = &[INT84EQ, INT84NE];
const B_INTERVAL: &[Fun] = &[
    INTERVAL_LT,
    INTERVAL_LE,
    INTERVAL_EQ,
    INTERVAL_GE,
    INTERVAL_GT,
    INTERVAL_CMP,
    IN_RANGE_INTERVAL,
    INTERVAL_NE,
];
const H_INTERVAL: &[Fun] = &[
    INTERVAL_EQ,
    INTERVAL_HASH,
    INTERVAL_HASH_EXTENDED,
    INTERVAL_NE,
];
const B_JSONB: &[Fun] = &[
    JSONB_LT, JSONB_LE, JSONB_EQ, JSONB_GE, JSONB_GT, JSONB_CMP, JSONB_NE,
];
const H_JSONB: &[Fun] = &[JSONB_EQ, JSONB_HASH, JSONB_HASH_EXTENDED, JSONB_NE];
const H_TEXT_PATTERN: &[Fun] = &[TEXTEQ, HASHTEXT, HASHTEXTEXTENDED, TEXTNE];
const B_TIME: &[Fun] = &[
    TIME_LT,
    TIME_LE,
    TIME_EQ,
    TIME_GE,
    TIME_GT,
    TIME_CMP,
    BTEQUALIMAGE,
    TIME_NE,
];
const H_TIME: &[Fun] = &[TIME_EQ, TIME_HASH, TIME_HASH_EXTENDED, TIME_NE];
const B_BYTEA: &[Fun] = &[
    BYTEALT,
    BYTEALE,
    BYTEAEQ,
    BYTEAGE,
    BYTEAGT,
    BYTEACMP,
    BYTEA_SORTSUPPORT,
    BTEQUALIMAGE,
    BYTEANE,
];
const H_BYTEA: &[Fun] = &[BYTEAEQ, HASHVARLENA, HASHVARLENAEXTENDED, BYTEANE];
const B_UUID: &[Fun] = &[
    UUID_LT,
    UUID_LE,
    UUID_EQ,
    UUID_GE,
    UUID_GT,
    UUID_CMP,
    UUID_SORTSUPPORT,
    BTEQUALIMAGE,
    UUID_NE,
];
const H_UUID: &[Fun] = &[UUID_EQ, UUID_HASH, UUID_HASH_EXTENDED, UUID_NE];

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
// Text, then a negator outside the families, which follows the closure (step 4).
const C_TEXT_REGEXNE: &[&[Fun]] = &[B_TEXT, B_TEXT_PATTERN, H_TEXT, &[TEXTREGEXNE]];
const C_TEXT_ICNLIKE: &[&[Fun]] = &[B_TEXT, B_TEXT_PATTERN, H_TEXT, &[TEXTICNLIKE]];
// Card C-2j (D-2): the slices of the ordered type sets the new rows meet, by
// the same rule as above (each family once in `type_families`' order, btree
// before hash; all ordered pairs of the set in its order). A one-type set is
// its type's btree family, then its hash family: so `C_INTERVAL` is
// `interval_ops` alone, since `datetime_ops`, `time_ops` and `timetz_ops`
// hold no member or procedure over (interval, interval). The two-type sets
// are the cross-type pairs the per-member sweep of `t_priv_check` meets.
// `C_VARCHAR`: a varchar statement's set is text's, with text's four
// families; `rec` drops `H_TEXT_PATTERN`'s repeats of `H_TEXT`'s, as it
// drops every repeat after the first. `C_ANYARRAY` (397 btree, 627 hash)
// has no constant: no statement of the slice meets that set, an array
// comparison being polymorphic and dropped (§8 O-3), so the sweep's
// statements over `anyarray` do not bind; follow-up C-2h-F1 names the rows
// to add when they bind. The three-type sets are the F1 pairs of §8 O-8:
// bool first where the EXISTS stands in a WHERE, int4 before int8 where
// `u.a` is the `=`'s left operand.
const C_DATE: &[&[Fun]] = &[B_DATE, H_DATE];
const C_TIME: &[&[Fun]] = &[B_TIME, H_TIME];
const C_TIMESTAMP: &[&[Fun]] = &[B_TIMESTAMP, H_TIMESTAMP];
const C_TIMESTAMPTZ: &[&[Fun]] = &[B_TIMESTAMPTZ, H_TIMESTAMPTZ];
const C_INTERVAL: &[&[Fun]] = &[B_INTERVAL, H_INTERVAL];
const C_BYTEA: &[&[Fun]] = &[B_BYTEA, H_BYTEA];
const C_UUID: &[&[Fun]] = &[B_UUID, H_UUID];
const C_JSONB: &[&[Fun]] = &[B_JSONB, H_JSONB];
const C_FLOAT8: &[&[Fun]] = &[B_FLOAT8, H_FLOAT8];
const C_FLOAT4: &[&[Fun]] = &[B_FLOAT4, H_FLOAT4];
const C_INT2: &[&[Fun]] = &[B_INT2, H_INT2];
const C_VARCHAR: &[&[Fun]] = &[B_TEXT, B_TEXT_PATTERN, H_TEXT, H_TEXT_PATTERN];
const C_DATE_TIMESTAMP: &[&[Fun]] = &[
    B_DATE,
    B_DATE_TIMESTAMP,
    B_TIMESTAMP_DATE,
    B_TIMESTAMP,
    H_DATE,
    H_TIMESTAMP,
];
const C_DATE_TIMESTAMPTZ: &[&[Fun]] = &[
    B_DATE,
    B_DATE_TIMESTAMPTZ,
    B_TIMESTAMPTZ_DATE,
    B_TIMESTAMPTZ,
    H_DATE,
    H_TIMESTAMPTZ,
];
const C_TIMESTAMP_DATE: &[&[Fun]] = &[
    B_TIMESTAMP,
    B_TIMESTAMP_DATE,
    B_DATE_TIMESTAMP,
    B_DATE,
    H_TIMESTAMP,
    H_DATE,
];
const C_TIMESTAMP_TIMESTAMPTZ: &[&[Fun]] = &[
    B_TIMESTAMP,
    B_TIMESTAMP_TIMESTAMPTZ,
    B_TIMESTAMPTZ_TIMESTAMP,
    B_TIMESTAMPTZ,
    H_TIMESTAMP,
    H_TIMESTAMPTZ,
];
const C_TIMESTAMPTZ_DATE: &[&[Fun]] = &[
    B_TIMESTAMPTZ,
    B_TIMESTAMPTZ_DATE,
    B_DATE_TIMESTAMPTZ,
    B_DATE,
    H_TIMESTAMPTZ,
    H_DATE,
];
const C_TIMESTAMPTZ_TIMESTAMP: &[&[Fun]] = &[
    B_TIMESTAMPTZ,
    B_TIMESTAMPTZ_TIMESTAMP,
    B_TIMESTAMP_TIMESTAMPTZ,
    B_TIMESTAMP,
    H_TIMESTAMPTZ,
    H_TIMESTAMP,
];
const C_INT4_INT2: &[&[Fun]] = &[
    B_INT4,
    B_INT4_INT2,
    B_INT2_INT4,
    B_INT2,
    H_INT4,
    H_INT4_INT2,
    H_INT2_INT4,
    H_INT2,
];
const C_INT2_INT4: &[&[Fun]] = &[
    B_INT2,
    B_INT2_INT4,
    B_INT4_INT2,
    B_INT4,
    H_INT2,
    H_INT2_INT4,
    H_INT4_INT2,
    H_INT4,
];
const C_INT8_INT2: &[&[Fun]] = &[
    B_INT8,
    B_INT8_INT2,
    B_INT2_INT8,
    B_INT2,
    H_INT8,
    H_INT8_INT2,
    H_INT2_INT8,
    H_INT2,
];
const C_INT2_INT8: &[&[Fun]] = &[
    B_INT2,
    B_INT2_INT8,
    B_INT8_INT2,
    B_INT8,
    H_INT2,
    H_INT2_INT8,
    H_INT8_INT2,
    H_INT8,
];
const C_FLOAT4_FLOAT8: &[&[Fun]] = &[
    B_FLOAT4,
    B_FLOAT4_FLOAT8,
    B_FLOAT8_FLOAT4,
    B_FLOAT8,
    H_FLOAT4,
    H_FLOAT4_FLOAT8,
    H_FLOAT8_FLOAT4,
    H_FLOAT8,
];
const C_FLOAT8_FLOAT4: &[&[Fun]] = &[
    B_FLOAT8,
    B_FLOAT8_FLOAT4,
    B_FLOAT4_FLOAT8,
    B_FLOAT4,
    H_FLOAT8,
    H_FLOAT8_FLOAT4,
    H_FLOAT4_FLOAT8,
    H_FLOAT4,
];
const C_BOOL_INT8_INT4: &[&[Fun]] = &[
    B_BOOL,
    H_BOOL,
    B_INT8,
    B_INT8_INT4,
    B_INT4_INT8,
    B_INT4,
    H_INT8,
    H_INT8_INT4,
    H_INT4_INT8,
    H_INT4,
];
const C_INT4_INT8_TEXT: &[&[Fun]] = &[
    B_INT4,
    B_INT4_INT8,
    B_INT8_INT4,
    B_INT8,
    H_INT4,
    H_INT4_INT8,
    H_INT8_INT4,
    H_INT8,
    B_TEXT,
    B_TEXT_PATTERN,
    H_TEXT,
    H_TEXT_PATTERN,
];
const C_TEXT_INT4_INT8: &[&[Fun]] = &[
    B_TEXT,
    B_TEXT_PATTERN,
    H_TEXT,
    H_TEXT_PATTERN,
    B_INT4,
    B_INT4_INT8,
    B_INT8_INT4,
    B_INT8,
    H_INT4,
    H_INT4_INT8,
    H_INT8_INT4,
    H_INT8,
];
const C_INT8_INT4_TEXT: &[&[Fun]] = &[
    B_INT8,
    B_INT8_INT4,
    B_INT4_INT8,
    B_INT4,
    H_INT8,
    H_INT8_INT4,
    H_INT4_INT8,
    H_INT4,
    B_TEXT,
    B_TEXT_PATTERN,
    H_TEXT,
    H_TEXT_PATTERN,
];
const C_BOOL_INT4: &[&[Fun]] = &[B_BOOL, H_BOOL, B_INT4, H_INT4];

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
    let mut c = MemCatalog::new();
    let body = "$1 NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9)";
    c.add_sql_function(NINE.0, NINE.1, &[23], body);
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
        // `addTargetToGroupList`: observed, the C-2i re-gate's
        // `~/.cache/nv3-review/regate-C-2i/pg/r2i.out` GU1 and GU1t make the
        // key text). 17.11 runs the statement with `texteq` revoked, its
        // planner dropping the constant key; the equality recorded here is
        // the doc's rule (§5.1, §8 O-8), stricter than 17.11 (the same
        // re-gate's `pg/r2i2.out` Q1; card C-2l, verdict C-2i's NIT 1).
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
        // Card C-2l (PG 17.11, the pinned image: the E1 fix drafter's
        // `~/.cache/nv3-review/c2i-e1-fix/pg/e1fix.out` X-08, X-11 and X-14,
        // `e1fix2.out` Y-01 and Y-03): a leaf of a set operation or an
        // INSERT's source, grouped by position, groups by its output column
        // as bound; the coercion stands above it. The record holds the leaf's
        // equality, of the type the group key was bound with, then the
        // step's (`int4eq`, `int8eq`); the cast's function is the walk's. A
        // group key that followed the coerced select item would hold `int8eq`
        // alone.
        (
            "SELECT i FROM tv GROUP BY 1 UNION SELECT c FROM t",
            &[
                ("tv", Some(&[3]), None, None, false),
                ("t", Some(&[3]), None, None, false),
            ],
            rec(&[INT8], &[INT4EQ, INT8EQ], &[]),
        ),
        (
            "INSERT INTO t(c) SELECT i FROM tv GROUP BY 1",
            &[
                ("t", None, Some(&[3]), None, false),
                ("tv", Some(&[3]), None, None, false),
            ],
            rec(&[INT8], &[INT4EQ], &[]),
        ),
        // Card C-2l (D-3): the select item a group key refers to is walked
        // once, at the group key's place, before HAVING, as the key's copy
        // was at C-2i's tip; so the record's order of first use is the tip's.
        (
            "SELECT a + 1 AS x FROM t GROUP BY 1 HAVING count(*) > 0",
            &[("t", Some(&[1]), None, None, false)],
            rec(&[INT4PL, INT84GT, COUNT], &[INT4EQ], C_INT4_INT8),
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
        // Each element is coerced to the target's element type, its length too
        // (card C-2n, D-8; verdict C-2n, mutant G16).
        (
            "SELECT ARRAY[$1, 'abcd']::varchar(2)[]",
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
        // An int8 column and int4 constants take one type, int8, so the list
        // qualifies for its hash function (card C-2n, D-6).
        (
            "SELECT 1 FROM t WHERE c IN (1, 2, 3, 4, 5, 6, 7, 8, 9)",
            &[("t", Some(&[3]), None, None, false)],
            rec(&[INT8EQ, HASHINT8, INT8], &[], &[B_INT8, H_INT8]),
        ),
        // The constants take one type, numeric, so one comparison serves them all
        // and the list qualifies: 17.11 runs it with `int4eq` revoked and is
        // denied `hash_numeric` (card C-2n, D-6).
        (
            "SELECT 1 FROM tv WHERE i IN (1.5, 2, 3, 4, 5, 6, 7, 8, 9)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[NUMERIC_EQ, HASH_NUMERIC, NUMERIC], &[], C_NUMERIC),
        ),
        // Card C-2n's rows, each function revoked alone on 17.11
        // (`~/.cache/nv3-review/C-2n-probes/out/den.out`). D-6: a short list of one
        // type calls no `int4eq`, which an element that is a column does.
        (
            "SELECT 1 FROM tv WHERE i IN (1.5, 2, 3)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC], &[], C_NUMERIC),
        ),
        (
            "SELECT 1 FROM tv WHERE i IN (1.5, i)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[NUMERIC_EQ, NUMERIC, INT4EQ], &[], C_NUMERIC_INT4),
        ),
        // D-7: each WHEN is its own operator, on the operand as it is.
        (
            "SELECT CASE a WHEN 1 THEN 1 WHEN c THEN 2 END FROM t",
            &[("t", Some(&[1, 3]), None, None, false)],
            rec(&[INT4EQ, INT48EQ], &[], C_INT4_INT8),
        ),
        // D-8: IS DISTINCT FROM converts neither side, and is a null test, which
        // calls nothing, against the literal NULL.
        (
            "SELECT a IS DISTINCT FROM c FROM t",
            &[("t", Some(&[1, 3]), None, None, false)],
            rec(&[INT48EQ], &[], C_INT4_INT8),
        ),
        (
            "SELECT a IS DISTINCT FROM NULL FROM t",
            &[("t", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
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
        // Card C-2j (the rest of draft 4's §5.2 pairs; a tests-only card after
        // C-2h and C-2i): the shapes its Work 3 names, the new pairs of
        // `t_priv_check`, and one row per new slice of the closure (D-2). A
        // row is `rec(FIRST, MIDDLE, SLICES)`: FIRST the walk's functions in
        // the record's order (rule g, with Q-2's, T-7's and F1's additions at
        // their places), MIDDLE what rule i adds after the walk (the
        // equalities of GROUP BY, DISTINCT, a set operation, an aggregate's
        // DISTINCT), SLICES the closure of the ordered type set, then step
        // 4's negators where no family holds them. A row the base's record
        // gives otherwise than the card's table is written as the record
        // gives, and says so (card C-2j, Work 3's last sentence).

        // Q-1 over a constant (§8 O-8: PG 17.11's planner drops a constant
        // GROUP BY item or DISTINCT column and runs these with `texteq`
        // revoked, `s4a` EQ): the equality is recorded, a constant's included.
        (
            "SELECT 1 FROM tv GROUP BY 'x'::text",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[], &[TEXTEQ], &[]),
        ),
        (
            "SELECT 1 FROM tv GROUP BY i, 'x'::text",
            &[("tv", Some(&[3]), None, None, false)],
            // GROUP BY items in order.
            rec(&[], &[INT4EQ, TEXTEQ], &[]),
        ),
        (
            "SELECT 1 FROM tv GROUP BY tx, i",
            &[("tv", Some(&[3, 4]), None, None, false)],
            rec(&[], &[TEXTEQ, INT4EQ], &[]),
        ),
        (
            "SELECT DISTINCT 'x'::text FROM tv",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[], &[TEXTEQ], &[]),
        ),
        // §8 O-8's order: with `texteq` and `textcat` revoked, 17.11 names
        // `textcat` for `SELECT v || 'x' FROM tv GROUP BY v` and `texteq`
        // for `SELECT max(v || 'x') FROM tv GROUP BY v`. Here the record's
        // order decides: an aggregate before its argument (the parent node
        // first), the equality after the walk. Card C-2j's Work 3 wrote the
        // second as `rec(&[TEXTCAT, MAX_TEXT], …)`: the record gives `max`
        // first.
        (
            "SELECT max(v || 'x') FROM tv GROUP BY v",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[MAX_TEXT, TEXTCAT], &[TEXTEQ], C_TEXT),
        ),
        (
            "SELECT v || 'x' FROM tv GROUP BY v",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[TEXTCAT], &[TEXTEQ], C_TEXT),
        ),
        // An aggregate's DISTINCT (`s4c` A01, A04, F04; A10 is §8 O-8's):
        // the equality of each argument's type after coercion, after the walk.
        (
            "SELECT string_agg(DISTINCT v, ',') FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[STRING_AGG], &[TEXTEQ], &[]),
        ),
        (
            "SELECT string_agg(DISTINCT i::text, ',') FROM tv",
            &[("tv", Some(&[3]), None, None, false)],
            // `i::text` is a conversion by I/O (Q-2): `int4out`, then `textin`,
            // at the cast's place, after the aggregate's own call.
            rec(&[STRING_AGG, INT4OUT, TEXTIN], &[TEXTEQ], &[]),
        ),
        (
            "SELECT corr(DISTINCT i, n) FROM tv",
            &[("tv", Some(&[2, 3]), None, None, false)],
            // The casts of `i` and `n` to the aggregate's float8 arguments;
            // the equality of float8, the arguments' type after coercion. No
            // operator, so no closure.
            rec(&[CORR, FLOAT8_INT4, FLOAT8_NUMERIC], &[FLOAT8EQ], &[]),
        ),
        (
            "SELECT 1 FROM (SELECT string_agg(DISTINCT v, ',') AS s FROM tv) s",
            &[("tv", Some(&[1]), None, None, false)],
            // §8 O-8: 17.11's planner replaces the unread output by a NULL
            // constant and runs it with `texteq` revoked (`s4c` A10).
            rec(&[STRING_AGG], &[TEXTEQ], &[]),
        ),
        // F1, the subquery's side (`s4d` T; `s4e` E): the equality of the
        // subquery's output type after the IN's own function.
        (
            "SELECT 1 FROM t WHERE c IN (SELECT a FROM u)",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT84EQ, INT4EQ], &[], C_INT8_INT4),
        ),
        (
            "SELECT c IN (SELECT a FROM u) FROM t WHERE false",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            // §8 O-8: a hashed subquery 17.11 never starts. A boolean constant
            // standing as a qual adds bool, first met in the WHERE.
            rec(&[INT84EQ, INT4EQ], &[], C_BOOL_INT8_INT4),
        ),
        (
            "SELECT c IN (SELECT a FROM u WHERE u.d = t.b) FROM t",
            &[
                ("t", Some(&[2, 3]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            // The IN's side `a` is int4 (F1); the subquery's WHERE compares
            // text with text, its own function `texteq`. §8 O-8: a correlated
            // IN in a select list, which 17.11 runs row by row.
            rec(&[INT84EQ, INT4EQ, TEXTEQ], &[], C_INT8_INT4_TEXT),
        ),
        (
            "SELECT b IN (SELECT d FROM u WHERE u.a = t.c) FROM t",
            &[
                ("t", Some(&[2, 3]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            // The IN's side `d` is text, the `=`'s own function (F1 adds the
            // same); the WHERE's `u.a = t.c` is `int48eq`. Card C-2j's
            // ESCALATE: §5.1's F1 second half would add `int4eq` after it;
            // the record holds `int4eq` in the closure alone.
            rec(&[TEXTEQ, INT48EQ], &[], C_TEXT_INT4_INT8),
        ),
        (
            "SELECT 1 FROM t WHERE c NOT IN (SELECT a FROM u WHERE u.d = t.b)",
            &[
                ("t", Some(&[2, 3]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            // §8 O-8: an anti join, which 17.11 does not hash.
            rec(&[INT84EQ, INT4EQ, TEXTEQ], &[], C_INT8_INT4_TEXT),
        ),
        // F1 adds nothing to `> ANY` and `<> ALL`. `= ALL` takes it as well:
        // the binder judges the operator alone (follow-up C-2h-F2). Card
        // C-2j's Work 3 wrote `rec(&[INT84EQ], &[], C_INT8_INT4)` for it.
        (
            "SELECT c > ANY (SELECT a FROM u) FROM t",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT84GT], &[], C_INT8_INT4),
        ),
        (
            "SELECT c <> ALL (SELECT a FROM u) FROM t",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT84NE], &[], C_INT8_INT4),
        ),
        (
            "SELECT c = ALL (SELECT a FROM u) FROM t",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT84EQ, INT4EQ], &[], C_INT8_INT4),
        ),
        // The comparison inside an EXISTS subquery (§5.1: F1's second half,
        // at the `=`'s place). The record holds the comparison's own function
        // alone; the own side's equality, `int4eq`, is in the closure (card
        // C-2j's ESCALATE), and the EXISTS standing as a qual in a WHERE puts
        // bool first in the type set. Card C-2j's Work 3 wrote
        // `rec(&[INT48EQ, INT4EQ], &[], C_INT4_INT8)`.
        (
            "SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.c)",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT48EQ], &[], C_BOOL_INT4_INT8),
        ),
        (
            "SELECT 1 FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.c)",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            // The anti join of §8 O-8: as the EXISTS above.
            rec(&[INT48EQ], &[], C_BOOL_INT4_INT8),
        ),
        // §8 O-8: an EXISTS subquery with HAVING, which 17.11 does not
        // convert to a join. `count(*) > 0` is `int84gt`.
        (
            "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.c HAVING count(*) > 0) FROM t",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT48EQ, INT84GT, COUNT], &[], C_INT4_INT8),
        ),
        (
            "SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.c HAVING count(*) > 0)",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            // The EXISTS stands as a qual: bool first in the type set.
            rec(&[INT48EQ, INT84GT, COUNT], &[], C_BOOL_INT4_INT8),
        ),
        (
            "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.c OR u.d = 'q') FROM t",
            &[
                ("t", Some(&[3]), None, None, false),
                ("u", Some(&[1, 2]), None, None, false),
            ],
            rec(&[INT48EQ, TEXTEQ], &[], C_INT4_INT8_TEXT),
        ),
        (
            "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = 5::int8)",
            &[("u", Some(&[1]), None, None, false)],
            // `5::int8` is the function cast `int8(integer)`.
            rec(&[INT48EQ, INT8], &[], C_INT4_INT8),
        ),
        // T-7, a list PG17 may hash (rule h; `s4f` P, T, N, O; `s4g` G, Q):
        // the equality and the hash of the list's type after the operator's
        // own function; a `<> ALL` list its `<>` first.
        (
            "SELECT 1 FROM tv WHERE i <> ALL (ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4NE, INT4EQ, HASHINT4], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE i = ANY ('{1,2,3,4,5,6,7,8,9}'::int4[])",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE v IN ('a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i')",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[TEXTEQ, HASHTEXT], &[], C_TEXT),
        ),
        // An array constant: T-7 judges every other array qualified, a literal
        // one of any length, since the binder does not count its elements. So
        // one of fewer than 9 elements records the hash function too, where
        // 17.11 hashes none (§8 O-8, stricter).
        (
            "SELECT 1 FROM tv WHERE i = ANY ('{1,2,3,4,5,6,7,8}'::int4[])",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE i NOT IN (1, 2, 3, 4, 5, 6, 7, 8)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4NE], &[], C_INT4),
        ),
        // §8 O-8's lists that 17.11 does not hash, each `int4eq` then
        // `hashint4` at the list's place here: an array that does not fold
        // to a constant, a comparison folded away, a subquery not pulled up.
        (
            "SELECT 1 FROM tv WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8, (SELECT 9))",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE i = ANY (ARRAY[i, i, i, i, i, i, i, i, i])",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        (
            "SELECT 1 IN (1, 2, 3, 4, 5, 6, 7, 8, 9)",
            &[],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE false AND i IN (1, 2, 3, 4, 5, 6, 7, 8, 9)",
            &[("tv", Some(&[3]), None, None, false)],
            // The constant `false` stands as a qual: bool after int4.
            rec(&[INT4EQ, HASHINT4], &[], C_BOOL_INT4),
        ),
        (
            "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr OFFSET 0) s WHERE i = ANY (s.arr)",
            &[("tv", Some(&[3]), None, None, false)],
            // `OFFSET 0` casts its count to bigint through `int8(integer)`,
            // in the FROM subquery's walk, after the top query's.
            rec(&[INT4EQ, HASHINT4, INT8], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr LIMIT 1) s WHERE i = ANY (s.arr)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4, INT8], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv, (SELECT DISTINCT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s WHERE i = ANY (s.arr)",
            &[("tv", Some(&[3]), None, None, false)],
            // The subquery's DISTINCT: the equality of int4[], `array_eq` (Q-1).
            rec(&[INT4EQ, HASHINT4], &[ARRAY_EQ], C_INT4),
        ),
        (
            "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr UNION ALL SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9]) s WHERE i = ANY (s.arr)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv LEFT JOIN (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s ON true WHERE i = ANY (s.arr)",
            &[("tv", Some(&[3]), None, None, false)],
            // `ON true` stands as a qual: bool after the WHERE's int4.
            rec(&[INT4EQ, HASHINT4], &[], C_INT4_BOOL),
        ),
        (
            "SELECT 1 FROM tv FULL JOIN (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s ON true WHERE i = ANY (s.arr)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4_BOOL),
        ),
        (
            "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr WHERE false) s WHERE i = ANY (s.arr)",
            &[("tv", Some(&[3]), None, None, false)],
            // The subquery's `WHERE false`: bool after the top query's int4.
            rec(&[INT4EQ, HASHINT4], &[], C_INT4_BOOL),
        ),
        (
            "SELECT 1 FROM tv WHERE i = ANY ((SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])::int4[])",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE i = ANY (NULL::int4[])",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4EQ, HASHINT4], &[], C_INT4),
        ),
        // The closure (rule k; `s4h` X, SWV; `s4i` O8): step 4's negator
        // follows the closure, so a negator that is a member takes the
        // member's place.
        (
            "SELECT 1 FROM tv WHERE NOT (i < 1 AND i > 5)",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4LT, INT4GT], &[], C_INT4),
        ),
        (
            "SELECT 1 FROM t WHERE NOT (c < a)",
            &[("t", Some(&[1, 3]), None, None, false)],
            rec(&[INT84LT], &[], C_INT8_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE NOT (v = tx)",
            &[("tv", Some(&[1, 4]), None, None, false)],
            rec(&[TEXTEQ], &[], C_TEXT),
        ),
        (
            "SELECT 1 FROM tv WHERE tx ~ 'a'",
            &[("tv", Some(&[4]), None, None, false)],
            // The regex match's negator follows the closure: it is no member.
            // Card C-2j's Work 3 wrote `rec(&[TEXTREGEXEQ], &[], C_TEXT)`.
            rec(&[TEXTREGEXEQ], &[], C_TEXT_REGEXNE),
        ),
        (
            "SELECT 1 FROM tv WHERE NOT (tx ILIKE 'a%')",
            &[("tv", Some(&[4]), None, None, false)],
            rec(&[TEXTICLIKE], &[], C_TEXT_ICNLIKE),
        ),
        // A function that returns bool gives its arguments' types (`s4i` R2d).
        (
            "SELECT 1 FROM tv WHERE textlike(tx, 'abcd%')",
            &[("tv", Some(&[4]), None, None, false)],
            rec(&[TEXTLIKE], &[], C_TEXT),
        ),
        (
            "SELECT 1 FROM (SELECT true AS f FROM tv OFFSET 0) s WHERE f AND f IS NOT NULL",
            &[("tv", Some(&[]), None, None, false)],
            // The bool qual and `IS NOT NULL` compare nothing: bool's families
            // alone. `OFFSET 0` casts its count to bigint through `int8(integer)`,
            // the only function of the walk. Card C-2j's Work 3 wrote
            // `rec(&[], &[], C_BOOL)`.
            rec(&[INT8], &[], C_BOOL),
        ),
        // §8 O-8's conversions by I/O over a column, a typed NULL, an array
        // (Q-2; 17.11 checks none of them: `s4a` I, the C-2f gates).
        (
            "SELECT i::text FROM tv",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4OUT, TEXTIN], &[], &[]),
        ),
        (
            "SELECT ARRAY[i]::text[] FROM tv",
            &[("tv", Some(&[3]), None, None, false)],
            // Between array types, the element types' functions.
            rec(&[INT4OUT, TEXTIN], &[], &[]),
        ),
        (
            "SELECT ARRAY[1]::text",
            &[],
            // An array to a string is one conversion: `array_out`, then `textin`.
            rec(&[ARRAY_OUT, TEXTIN], &[], &[]),
        ),
        (
            "SELECT '{1}'::text::int4[]",
            &[],
            // A string to an array is one conversion: `textout`, then `array_in`.
            rec(&[TEXTOUT, ARRAY_IN], &[], &[]),
        ),
        (
            "SELECT true::text",
            &[],
            // A cast with a function, `text(bool)`: no conversion by I/O.
            rec(&[TEXT], &[], &[]),
        ),
        // The rest of §8 O-8's list: every member of the families of the
        // compared types, where 17.11's plan calls none.
        (
            "SELECT 1 FROM t JOIN u ON t.a < u.a",
            &[
                ("t", Some(&[1]), None, None, false),
                ("u", Some(&[1]), None, None, false),
            ],
            rec(&[INT4LT], &[], C_INT4),
        ),
        (
            "SELECT c = 1 FROM t",
            &[("t", Some(&[3]), None, None, false)],
            rec(&[INT84EQ], &[], C_INT8_INT4),
        ),
        (
            "SELECT 1 FROM tv WHERE i < 1 ORDER BY i",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4LT], &[], C_INT4),
        ),
        // §8 O-8's length coercions: to a typmod no tighter than the
        // argument's, over a strict NULL, or in an output a plan drops.
        (
            "SELECT 1 FROM tv WHERE EXISTS (SELECT ARRAY[v]::varchar(2)[])",
            &[("tv", Some(&[1]), None, None, false)],
            // The EXISTS stands as a qual: bool's families.
            rec(&[VARCHAR], &[], C_BOOL),
        ),
        ("SELECT ARRAY[NULL]::varchar(2)[]", &[], rec(&[], &[], &[])),
        (
            "SELECT ARRAY[v, NULL::varchar]::varchar(3)[] FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        // Rework 1 of card C-2u (17.11: `~/.cache/nv3-review/C-2u-impl/set/rp.sql`,
        // `out/rp.pg`). A length coercion over a NULL constant is folded away there, one
        // over another too (R2); an array's, a column's and an INSERT source's are not.
        (
            "SELECT NULL::varchar(4)::varchar(3), NULL::numeric(5,2)::numeric(3,1) FROM tv",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT NULL::interval::interval(3), NULL::timestamp(3)::timestamp(1), NULL::varchar(4)::varchar::varchar(3) FROM tv",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT ARRAY[NULL::varchar(4)]::varchar(3)[] FROM tv",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[], &[], &[]),
        ),
        (
            "SELECT NULL::varchar(4)[]::varchar(3)[] FROM tv",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        // Rework 2 (`set/r5p.sql`, `out/r5p.pg`): an array value's cast to a typmod calls
        // the element's cast and the length coercion in one node (R4); a parameter is no
        // NULL constant, 17.11 checks the coercion over it under a generic plan (R5).
        (
            "SELECT NULL::int4[]::numeric(3,1)[] FROM tv",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[NUMERIC_LENGTH, NUMERIC], &[], &[]),
        ),
        (
            "SELECT NULL::text[]::varchar(3)[] FROM tv",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        ("SELECT $1::varchar(3)", &[], rec(&[VARCHAR], &[], &[])),
        // §8 O-8: 17.11 folds this too; a cast that calls a function is recorded here.
        (
            "SELECT NULL::int4::numeric(3,1) FROM tv",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[NUMERIC_LENGTH, NUMERIC], &[], &[]),
        ),
        (
            "SELECT v::varchar(2)::varchar(1) FROM tv",
            &[("tv", Some(&[1]), None, None, false)],
            rec(&[VARCHAR], &[], &[]),
        ),
        (
            "INSERT INTO tv(v) SELECT NULL::varchar(2)::varchar(4) FROM tv LIMIT 1",
            &[
                ("tv", None, Some(&[1]), None, false),
                ("tv", Some(&[]), None, None, false),
            ],
            rec(&[VARCHAR, INT8], &[], &[]),
        ),
        (
            "INSERT INTO tv(v) VALUES (NULL::varchar(2)::varchar(4))",
            &[("tv", None, Some(&[1]), None, false)],
            rec(&[], &[], &[]),
        ),
        // A list in an SQL body: its own functions, and the closure alone for the rest,
        // which holds the `int4eq` and `hashint4` that 17.11 needs (follow-up C-2u-F5).
        (
            "SELECT nine(i) FROM tv",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[NINE, INT4NE], &[], C_INT4),
        ),
        // No list that 17.11 hashes: `<` over ALL.
        (
            "SELECT 1 FROM tv WHERE i < ALL (ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])",
            &[("tv", Some(&[3]), None, None, false)],
            rec(&[INT4LT], &[], C_INT4),
        ),
        // One row per new slice of the closure (card C-2j, D-2): the sweep's
        // `NOT (x >= y)` over the type's pair, its own function `x >= y`'s;
        // `OFFSET 0` casts its count to bigint through `int8(integer)`.
        (
            "SELECT 1 FROM (SELECT '2020-01-01'::date AS x, '2020-01-01'::date AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[DATE_GE, INT8], &[], C_DATE),
        ),
        (
            "SELECT 1 FROM (SELECT '10:00'::time AS x, '10:00'::time AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[TIME_GE, INT8], &[], C_TIME),
        ),
        (
            "SELECT 1 FROM (SELECT '2020-01-01 10:00:00'::timestamp AS x, '2020-01-01 10:00:00'::timestamp AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[TIMESTAMP_GE, INT8], &[], C_TIMESTAMP),
        ),
        (
            "SELECT 1 FROM (SELECT '2020-01-01 10:00:00+00'::timestamptz AS x, '2020-01-01 10:00:00+00'::timestamptz AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[TIMESTAMPTZ_GE, INT8], &[], C_TIMESTAMPTZ),
        ),
        (
            "SELECT 1 FROM (SELECT '1 day'::interval AS x, '1 day'::interval AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[INTERVAL_GE, INT8], &[], C_INTERVAL),
        ),
        (
            "SELECT 1 FROM (SELECT '\\x01'::bytea AS x, '\\x01'::bytea AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[BYTEAGE, INT8], &[], C_BYTEA),
        ),
        (
            "SELECT 1 FROM (SELECT '00000000-0000-0000-0000-000000000000'::uuid AS x, '00000000-0000-0000-0000-000000000000'::uuid AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[UUID_GE, INT8], &[], C_UUID),
        ),
        (
            "SELECT 1 FROM (SELECT '{\"a\":1}'::jsonb AS x, '{\"a\":1}'::jsonb AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[JSONB_GE, INT8], &[], C_JSONB),
        ),
        (
            "SELECT 1 FROM (SELECT '1.5'::float8 AS x, '1.5'::float8 AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[FLOAT8GE, INT8], &[], C_FLOAT8),
        ),
        (
            "SELECT 1 FROM (SELECT '1.5'::float4 AS x, '1.5'::float4 AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[FLOAT4GE, INT8], &[], C_FLOAT4),
        ),
        (
            "SELECT 1 FROM (SELECT '1'::int2 AS x, '1'::int2 AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[INT2GE, INT8], &[], C_INT2),
        ),
        (
            "SELECT 1 FROM (SELECT 'x'::varchar AS x, 'x'::varchar AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            // varchar compares as text: the set is text's, step 2's class input.
            rec(&[TEXT_GE, INT8], &[], C_VARCHAR),
        ),
        // The two-type sets: the cross-type pairs the sweep meets.
        (
            "SELECT 1 FROM (SELECT '2020-01-01'::date AS x, '2020-01-01 10:00:00'::timestamp AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[DATE_GE_TIMESTAMP, INT8], &[], C_DATE_TIMESTAMP),
        ),
        (
            "SELECT 1 FROM (SELECT '2020-01-01'::date AS x, '2020-01-01 10:00:00+00'::timestamptz AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[DATE_GE_TIMESTAMPTZ, INT8], &[], C_DATE_TIMESTAMPTZ),
        ),
        (
            "SELECT 1 FROM (SELECT '2020-01-01 10:00:00'::timestamp AS x, '2020-01-01'::date AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[TIMESTAMP_GE_DATE, INT8], &[], C_TIMESTAMP_DATE),
        ),
        (
            "SELECT 1 FROM (SELECT '2020-01-01 10:00:00'::timestamp AS x, '2020-01-01 10:00:00+00'::timestamptz AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(
                &[TIMESTAMP_GE_TIMESTAMPTZ, INT8],
                &[],
                C_TIMESTAMP_TIMESTAMPTZ,
            ),
        ),
        (
            "SELECT 1 FROM (SELECT '2020-01-01 10:00:00+00'::timestamptz AS x, '2020-01-01'::date AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[TIMESTAMPTZ_GE_DATE, INT8], &[], C_TIMESTAMPTZ_DATE),
        ),
        (
            "SELECT 1 FROM (SELECT '2020-01-01 10:00:00+00'::timestamptz AS x, '2020-01-01 10:00:00'::timestamp AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(
                &[TIMESTAMPTZ_GE_TIMESTAMP, INT8],
                &[],
                C_TIMESTAMPTZ_TIMESTAMP,
            ),
        ),
        (
            "SELECT 1 FROM (SELECT '1'::int4 AS x, '1'::int2 AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[INT42GE, INT8], &[], C_INT4_INT2),
        ),
        (
            "SELECT 1 FROM (SELECT '1'::int2 AS x, '1'::int4 AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[INT24GE, INT8], &[], C_INT2_INT4),
        ),
        (
            "SELECT 1 FROM (SELECT '1'::int8 AS x, '1'::int2 AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[INT82GE, INT8], &[], C_INT8_INT2),
        ),
        (
            "SELECT 1 FROM (SELECT '1'::int2 AS x, '1'::int8 AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[INT28GE, INT8], &[], C_INT2_INT8),
        ),
        (
            "SELECT 1 FROM (SELECT '1.5'::float4 AS x, '1.5'::float8 AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[FLOAT48GE, INT8], &[], C_FLOAT4_FLOAT8),
        ),
        (
            "SELECT 1 FROM (SELECT '1.5'::float8 AS x, '1.5'::float4 AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
            &[("tv", Some(&[]), None, None, false)],
            rec(&[FLOAT84GE, INT8], &[], C_FLOAT8_FLOAT4),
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
    assert!(cases.len() >= 312, "{} cases", cases.len());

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
