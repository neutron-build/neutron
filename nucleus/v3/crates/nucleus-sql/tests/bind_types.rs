//! I-BIND-TYPES in double form (card C-2a; docs/C-2-binder.md §3.1 to §3.4,
//! §3.7 and §3.8): a table of the doc's `statement` → outcome pairs, each
//! run as `postgres` with the default path. §3.4's length coercions are
//! checked as their node (function, target typmod as PG17 encodes it,
//! explicit flag), an array type's per element as one node over the array
//! (card C-2e, follow-up C-2d-F1); the three `PREPARE` statements are
//! checked by binding the statement each prepares, since preparing is
//! binding. Their values are not this card's (doc §7). A coerced ANY/ALL or
//! `IN` subquery operand's three output lists are asserted to be one (card
//! C-2e, follow-up C-2d-F2). Card C-2f (QUEUE rows C-2e-F1 and C-2e-F4;
//! verdict C-2e's S1, T-4 and T-9 (a)): the length node of a typed NULL cast
//! to a typmod'd array, the typmod of an `ARRAY[…]` with an unknown element,
//! and `x::T[]`, which is an I/O cast and no array of one element (`First`'s
//! `Io`).

mod support;

use nucleus_sql::{CastMethod, Head, SetExpr};
use support::{DEFAULT_PATH, Expect, MemCatalog, bind, bind_with, outputs, run};

const T: &str = "text";
const I: &str = "integer";

/// `t_bind_types`: every pair of §3.1 to §3.4, §3.7 and §3.8.
#[test]
fn t_bind_types() {
    let c = MemCatalog::new();
    let cases: Vec<(String, Expect)> = [
        // §3.1: the type set and its spellings. A cast's output column takes its
        // type's name in §3.1's first column (§2.5, draft 3), an array type's its
        // element type's: `1::boolean` is `bool` and `'{1}'::integer[]` is `int4`
        // (`1::integer[]` is 42846: card C-2f, follow-up C-2e-F4).
        ("SELECT 1::boolean, 1::bool", Expect::Outputs(&[("bool", "boolean"), ("bool", "boolean")])),
        ("SELECT 1::smallint, 1::int2, 1::integer, 1::int, 1::int4, 1::bigint, 1::int8", Expect::Outputs(&[("int2", "smallint"), ("int2", "smallint"), ("int4", "integer"), ("int4", "integer"), ("int4", "integer"), ("int8", "bigint"), ("int8", "bigint")])),
        ("SELECT 1::real, 1::float4, 1::float(1), 1::float(24)", Expect::Outputs(&[("float4", "real"), ("float4", "real"), ("float4", "real"), ("float4", "real")])),
        ("SELECT 1::double precision, 1::float8, 1::float, 1::float(25), 1::float(53)", Expect::Outputs(&[("float8", "double precision"), ("float8", "double precision"), ("float8", "double precision"), ("float8", "double precision"), ("float8", "double precision")])),
        ("SELECT 1::numeric, 1::decimal, 1::numeric(5), 1::numeric(5,2), 1::varchar(3)", Expect::Outputs(&[("numeric", "numeric"), ("numeric", "numeric"), ("numeric", "numeric(5,0)"), ("numeric", "numeric(5,2)"), ("varchar", "character varying(3)")])),
        ("SELECT 1::text, 1::character varying, 1::varchar", Expect::Outputs(&[("text", T), ("varchar", "character varying"), ("varchar", "character varying")])),
        ("SELECT 'x'::bytea, '2024-01-01'::date, '00:00:00'::time, '00:00:00'::time without time zone", Expect::Outputs(&[("bytea", "bytea"), ("date", "date"), ("time", "time without time zone"), ("time", "time without time zone")])),
        ("SELECT '2024-01-01'::timestamp, '2024-01-01'::timestamp without time zone, '2024-01-01'::timestamptz, '2024-01-01'::timestamp with time zone", Expect::Outputs(&[("timestamp", "timestamp without time zone"), ("timestamp", "timestamp without time zone"), ("timestamptz", "timestamp with time zone"), ("timestamptz", "timestamp with time zone")])),
        ("SELECT '2024-01-01'::timestamp(3) without time zone, '2024-01-01'::timestamp(3) with time zone, '00:00:00'::time(3) without time zone", Expect::Outputs(&[("timestamp", "timestamp(3) without time zone"), ("timestamptz", "timestamp(3) with time zone"), ("time", "time(3) without time zone")])),
        ("SELECT '1 day'::interval, '00000000-0000-0000-0000-000000000000'::uuid, '1'::jsonb", Expect::Outputs(&[("interval", "interval"), ("uuid", "uuid"), ("jsonb", "jsonb")])),
        // Card C-2f, follow-up C-2e-F4 (verdict C-2e's T-9 (a); 17.11, the C-2e gate's `g2e5.out` R3 and `c2e3.out` g1): a cast of an element to its own array type is no array of one element. `1::integer[]` is a cast of an int4 to a type no `pg_cast` row and no I/O path reaches (§3.4): 42846.
        ("SELECT 1::integer[]", Expect::Err("42846", "cannot cast type integer to integer[]", "", "")),
        // The row as it was, with an unknown literal for the int4 one: the §2.5 names of a cast to an array type, which an unknown constant never took the one-element branch for.
        ("SELECT '{1}'::integer[], '{1}'::int4[], '{1}'::integer ARRAY, '{ab}'::varchar(3)[], '{ab}'::text[]", Expect::Outputs(&[("int4", "integer[]"), ("int4", "integer[]"), ("int4", "integer[]"), ("varchar", "character varying(3)[]"), ("text", "text[]")])),
        // The same follow-up, R1 and R2 (17.11, `g2e5.out` R1 and R2): a string converts by I/O to its own array type, so a text holding `{a,b}` is the array `{a,b}` and no array of one element. Their nodes are rows of the `First` table below.
        ("SELECT 1::nosuchtype", Expect::Err("42704", "type \"nosuchtype\" does not exist", "", "")),
        ("SELECT 1::bpchar", Expect::Err("0A000", "not supported yet: type character", "", "")),
        ("SELECT 1::json", Expect::Err("0A000", "not supported yet: type json", "", "")),
        ("SELECT 1::name", Expect::Err("0A000", "not supported yet: type name", "", "")),
        ("SELECT 1::oid", Expect::Err("0A000", "not supported yet: type oid", "", "")),
        ("SELECT 1::char(3)", Expect::Err("0A000", "not supported yet: type character(3)", "", "")),
        ("SELECT 1::time with time zone", Expect::Err("0A000", "not supported yet: type time with time zone", "", "")),
        ("SELECT 1::int4[][]", Expect::Err("0A000", "not supported yet: type integer[][]", "", "")),
        // §3.1: typmods.
        ("SELECT 1::varchar(0)", Expect::Err("22023", "length for type varchar must be at least 1", "", "")),
        ("SELECT 1::varchar(10485761)", Expect::Err("22023", "length for type varchar cannot exceed 10485760", "", "")),
        ("SELECT 1::numeric(0, 2)", Expect::Err("22023", "NUMERIC precision 0 must be between 1 and 1000", "", "")),
        ("SELECT 1::numeric(1001, 2)", Expect::Err("22023", "NUMERIC precision 1001 must be between 1 and 1000", "", "")),
        ("SELECT 1::numeric(5, 1001)", Expect::Err("22023", "NUMERIC scale 1001 must be between -1000 and 1000", "", "")),
        ("SELECT 1::numeric(5, -1001)", Expect::Err("22023", "NUMERIC scale -1001 must be between -1000 and 1000", "", "")),
        ("SELECT 1::float(0)", Expect::Err("22023", "precision for type float must be at least 1 bit", "", "")),
        ("SELECT 1::float(54)", Expect::Err("22023", "precision for type float must be less than 54 bits", "", "")),
        // §2.2 and §2.3 for types (the second gate's R8, observed on PG 17.11): a type of
        // §3.1 under another spelling, quoted or schema-qualified, is that type, named by
        // §2.5 as the keyword spelling is; such a spelling takes §3.1's typmod rules, but a
        // quoted or schema-qualified interval's modifiers are PG 17.11's
        // `intervaltypmodin`'s, a range mask and an optional precision (card C-2d,
        // follow-up C-2c-F2): `pg_catalog.interval(2)` is `interval month` there.
        ("SELECT 1::pg_catalog.int4, 1::\"int4\", CAST(1 AS \"numeric\"), '1'::\"varchar\", pg_catalog.int4 '1', \"numeric\" '1', \"interval\" '1 day', '{1}'::\"int4\"[]", Expect::Outputs(&[("int4", I), ("int4", I), ("numeric", "numeric"), ("varchar", "character varying"), ("int4", I), ("numeric", "numeric"), ("interval", "interval"), ("int4", "integer[]")])),
        ("SELECT 1::pg_catalog.\"double precision\", 1::pg_catalog.numeric(5,2), 1::\"numeric\"(5,2), 'x'::pg_catalog.varchar(2), 1::\"varchar\"(2), '1'::pg_catalog.interval(2), '2024-01-01'::pg_catalog.timestamp(3), '2024-01-01 00:00:00+00'::pg_catalog.timestamptz(3), '00:00:00'::pg_catalog.time(3), pg_catalog.int4 '1'::pg_catalog.int8", Expect::Outputs(&[
            ("float8", "double precision"), ("numeric", "numeric(5,2)"), ("numeric", "numeric(5,2)"), ("varchar", "character varying(2)"), ("varchar", "character varying(2)"),
            ("interval", "interval month"), ("timestamp", "timestamp(3) without time zone"), ("timestamptz", "timestamp(3) with time zone"), ("time", "time(3) without time zone"), ("int8", "bigint"),
        ])),
        ("SELECT 1::\"INT4\"", Expect::Err("42704", "type \"INT4\" does not exist", "", "")),
        ("SELECT 1::public.int4", Expect::Err("42704", "type \"public.int4\" does not exist", "", "")),
        ("SELECT 1::pg_catalog.nosuch", Expect::Err("42704", "type \"pg_catalog.nosuch\" does not exist", "", "")),
        ("SELECT 1::nosuch_schema.int4", Expect::Err("3F000", "schema \"nosuch_schema\" does not exist", "", "")),
        ("SELECT '1'::\"bpchar\"", Expect::Err("0A000", "not supported yet: type character", "", "")),
        ("SELECT 1::\"json\"", Expect::Err("0A000", "not supported yet: type json", "", "")),
        ("SELECT 1::pg_catalog.oid", Expect::Err("0A000", "not supported yet: type oid", "", "")),
        ("SELECT 1::pg_catalog.bpchar(3)", Expect::Err("0A000", "not supported yet: type pg_catalog.bpchar with type modifiers", "", "")),
        ("SELECT 1::text(5)", Expect::Err("42601", "type modifier is not allowed for type \"text\"", "", "")),
        ("SELECT 1::\"text\"(5)", Expect::Err("42601", "type modifier is not allowed for type \"text\"", "", "")),
        ("SELECT 1::pg_catalog.text(5)", Expect::Err("42601", "type modifier is not allowed for type \"pg_catalog.text\"", "", "")),
        ("SELECT 1::pg_catalog.int4(5)", Expect::Err("42601", "type modifier is not allowed for type \"pg_catalog.int4\"", "", "")),
        ("SELECT 1::\"int4\"(2)", Expect::Err("42601", "type modifier is not allowed for type \"int4\"", "", "")),
        ("SELECT 1::\"nosuch\"(2)", Expect::Err("42704", "type \"nosuch\" does not exist", "", "")),
        ("SELECT 1::pg_catalog.numeric(0)", Expect::Err("22023", "NUMERIC precision 0 must be between 1 and 1000", "", "")),
        ("SELECT 1::pg_catalog.numeric(5,2,3)", Expect::Err("22023", "invalid NUMERIC type modifier", "", "")),
        ("SELECT 1::pg_catalog.varchar(0)", Expect::Err("22023", "length for type varchar must be at least 1", "", "")),
        ("SELECT '1'::pg_catalog.varchar(10485761)", Expect::Err("22023", "length for type varchar cannot exceed 10485760", "", "")),
        // A modifier past int4 is 22003, with the text as written, and a wrong
        // count on a type that takes one modifier is 22023 `invalid type
        // modifier` (PG 17.11, observed by card C-2a's gate; verdict C-2a,
        // follow-up C-2a-F4; card C-2c).
        ("SELECT 1::pg_catalog.numeric(5, 18446744073709551615)", Expect::Err("22003", "value \"18446744073709551615\" is out of range for type integer", "", "")),
        ("SELECT 1::pg_catalog.numeric(5, 9223372036854775808)", Expect::Err("22003", "value \"9223372036854775808\" is out of range for type integer", "", "")),
        ("SELECT 'x'::\"varchar\"(1,2)", Expect::Err("22023", "invalid type modifier", "", "")),
        ("SELECT '1'::\"time\"(1,2)", Expect::Err("22023", "invalid type modifier", "", "")),
        // A quoted `"interval"`'s modifiers are PG 17.11's `intervaltypmodin`'s (card
        // C-2d, follow-up C-2c-F2; the gate's `pg/c2c.out`, T3a5, T3b3 and I1 to I6, and
        // the drafter's `C-2d-card/pg/c2d.out`, I7 to I29, and `c2d3.out`, T4b, T4b2):
        // the first modifier is a range bitmask (32767 the full range) and the optional
        // second the precision; any other first value, or more than two modifiers, is
        // 22023 `invalid INTERVAL type modifier`, the mask checked before the precision.
        ("SELECT '1 day'::\"interval\"(3)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        ("SELECT '1 year 2 days'::\"interval\"(6)", Expect::Outputs(&[("interval", "interval year to month")])),
        ("SELECT '1 day 01:02:03.456789'::\"interval\"(32767, 3)", Expect::Outputs(&[("interval", "interval(3)")])),
        ("SELECT '1 day'::\"interval\"(1,2,3)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        ("SELECT '1 day'::\"interval\"(32767)", Expect::Outputs(&[("interval", "interval")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(6, 3)", Expect::Outputs(&[("interval", "interval year to month(3)")])),
        ("SELECT '1 day'::\"interval\"(6, 0)", Expect::Outputs(&[("interval", "interval year to month(0)")])),
        ("SELECT '1 day'::\"interval\"(0, 3)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        ("SELECT '1 day'::\"interval\"(3, 3)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        ("SELECT '1 day'::\"interval\"(6, 3, 1)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        // Every number is read as an int32 first, as for every other type.
        ("SELECT '1 day'::\"interval\"(6, 2147483648)", Expect::Err("22003", "value \"2147483648\" is out of range for type integer", "", "")),
        ("SELECT '1 day'::\"interval\"(3, 2147483648)", Expect::Err("22003", "value \"2147483648\" is out of range for type integer", "", "")),
        ("SELECT '1 day'::\"interval\"(2147483648, 3)", Expect::Err("22003", "value \"2147483648\" is out of range for type integer", "", "")),
        ("SELECT '1 day'::\"interval\"(2147483648)", Expect::Err("22003", "value \"2147483648\" is out of range for type integer", "", "")),
        ("SELECT '1 day'::\"interval\"(2)", Expect::Outputs(&[("interval", "interval month")])),
        ("SELECT '1 day'::\"interval\"(0)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        ("SELECT '1 day'::\"interval\"(1024)", Expect::Outputs(&[("interval", "interval hour")])),
        ("SELECT '1 day'::\"interval\"(32768)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        // The mask before the precision, so no WARNING (17.11, `c2d3.out`).
        ("SELECT '1 day'::\"interval\"(3, 7)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        ("SELECT '1 day'::\"interval\"(0, 7)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        // The other masks, each its range (17.11, `c2d.out`, the `m=` lines).
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(4)", Expect::Outputs(&[("interval", "interval year")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(8)", Expect::Outputs(&[("interval", "interval day")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(2048)", Expect::Outputs(&[("interval", "interval minute")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(4096)", Expect::Outputs(&[("interval", "interval second")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(1032)", Expect::Outputs(&[("interval", "interval day to hour")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(3080)", Expect::Outputs(&[("interval", "interval day to minute")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(7176)", Expect::Outputs(&[("interval", "interval day to second")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(3072)", Expect::Outputs(&[("interval", "interval hour to minute")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(7168)", Expect::Outputs(&[("interval", "interval hour to second")])),
        ("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(6144)", Expect::Outputs(&[("interval", "interval minute to second")])),
        // The gate's mutants Y3 and Y6 (card C-2d, follow-up C-2c-F5): a modifier past
        // int4 is 22003 before any count rule, on a quoted type (17.11, `pg/c2c.out`,
        // T3a1, T3c and E3a).
        ("SELECT 'x'::\"varchar\"(2147483648)", Expect::Err("22003", "value \"2147483648\" is out of range for type integer", "", "")),
        ("SELECT 'x'::\"varchar\"(1, 2147483648)", Expect::Err("22003", "value \"2147483648\" is out of range for type integer", "", "")),
        ("SELECT 1::pg_catalog.numeric(2147483648, 2, 3)", Expect::Err("22003", "value \"2147483648\" is out of range for type integer", "", "")),
        // A type's name is named by a function's 42883 and a missing schema's 3F000 as PG 17.11
        // writes them: the schema alone, the function as written after §2.1.
        ("SELECT pg_catalog.coalesce(1,2)", Expect::Err("42883", "function pg_catalog.coalesce(integer, integer) does not exist", "", "No function matches the given name and argument types. You might need to add explicit type casts.")),
        ("SELECT public.ff(1, 1)", Expect::Err("42883", "function public.ff(integer, integer) does not exist", "", "No function matches the given name and argument types. You might need to add explicit type casts.")),
        ("SELECT \"MySchema\".\"MyFunc\"(1)", Expect::Err("3F000", "schema \"MySchema\" does not exist", "", "")),
        // §3.2: literals.
        ("SELECT 2147483647, 2147483648, 9223372036854775808, -2147483648, 0x10", Expect::Outputs(&[("?column?", I), ("?column?", "bigint"), ("?column?", "numeric"), ("?column?", I), ("?column?", I)])),
        ("SELECT 1.5, 1e3, 'y', NULL, TRUE, FALSE, int4 '5'", Expect::Outputs(&[("?column?", "numeric"), ("?column?", "numeric"), ("?column?", T), ("?column?", T), ("?column?", "boolean"), ("?column?", "boolean"), ("int4", I)])),
        // §3.3: unknown and parameters.
        ("SELECT 1 = 'abc'", Expect::Err("22P02", "invalid input syntax for type integer: \"abc\"", "", "")),
        ("SELECT '2024-13-01'::date", Expect::Err("22008", "date/time field value out of range: \"2024-13-01\"", "", "")),
        ("SELECT '1'::uuid::int4", Expect::Err("22P02", "invalid input syntax for type uuid: \"1\"", "", "")),
        ("SELECT x FROM (SELECT 'a' AS x) s", Expect::Outputs(&[("x", T)])),
        ("SELECT $1 + 1", Expect::Params(&[("?column?", I)], &[23])),
        // A parameter is "anything else" of §2.5: `?column?` (PG 17.11 too, observed by the review).
        ("SELECT $1", Expect::Params(&[("?column?", T)], &[25])),
        ("SELECT $1 || 'a'", Expect::Params(&[("?column?", T)], &[25])),
        ("SELECT * FROM t WHERE a = $1 AND b = $2", Expect::Params(&[("a", I), ("b", T), ("c", "bigint")], &[23, 25])),
        ("INSERT INTO t(a, c) VALUES ($1, $2)", Expect::Params(&[], &[23, 20])),
        ("SELECT $1 = $1", Expect::Params(&[("?column?", "boolean")], &[25])),
        ("SELECT $1::int4, $1", Expect::Params(&[("int4", I), ("?column?", I)], &[23])),
        ("SELECT * FROM t LIMIT $1", Expect::Params(&[("a", I), ("b", T), ("c", "bigint")], &[20])),
        ("SELECT * FROM t WHERE $1", Expect::Params(&[("a", I), ("b", T), ("c", "bigint")], &[16])),
        ("SELECT CASE WHEN true THEN $1 ELSE 1 END", Expect::Params(&[("case", I)], &[23])),
        ("SELECT 1 WHERE 1 IN ($1, 2)", Expect::Params(&[("?column?", I)], &[23])),
        ("SELECT $2 + 1", Expect::Err("42P18", "could not determine data type of parameter $1", "", "")),
        // §3.4: casts and their contexts.
        ("INSERT INTO t(b) VALUES (1)", Expect::Outputs(&[])),
        ("INSERT INTO t(a) SELECT '1'::text", Expect::Err("42804", "column \"a\" is of type integer but expression is of type text", "", "You will need to rewrite or cast the expression.")),
        // `'1'::text::int4` takes `int4`: a cast keeps only a strong name (§2.5, draft 3).
        ("SELECT 1::text, '1'::text::int4, 1::varchar, true::text", Expect::Outputs(&[("text", T), ("int4", I), ("varchar", "character varying"), ("text", T)])),
        ("INSERT INTO t(a) VALUES (true)", Expect::Err("42804", "column \"a\" is of type integer but expression is of type boolean", "", "You will need to rewrite or cast the expression.")),
        ("SELECT 1::date", Expect::Err("42846", "cannot cast type integer to date", "", "")),
        // §3.4's own statement for the I/O rule's context: `SELECT length(1)` fails (§3.5).
        ("SELECT length(1)", Expect::Err("42883", "function length(integer) does not exist", "", "No function matches the given name and argument types. You might need to add explicit type casts.")),
        ("SELECT true::date", Expect::Err("42846", "cannot cast type boolean to date", "", "")),
        // §3.7: fixed-type contexts.
        ("SELECT * FROM t WHERE 'true'", Expect::Outputs(&[("a", I), ("b", T), ("c", "bigint")])),
        ("SELECT * FROM t WHERE NULL", Expect::Outputs(&[("a", I), ("b", T), ("c", "bigint")])),
        ("SELECT * FROM t WHERE 'maybe'", Expect::Err("22P02", "invalid input syntax for type boolean: \"maybe\"", "", "")),
        ("SELECT * FROM t LIMIT 1.5", Expect::Outputs(&[("a", I), ("b", T), ("c", "bigint")])),
        ("SELECT * FROM t LIMIT 'x'", Expect::Err("22P02", "invalid input syntax for type bigint: \"x\"", "", "")),
        ("SELECT 1 FROM t WHERE 1", Expect::Err("42804", "argument of WHERE must be type boolean, not type integer", "", "")),
        ("SELECT 1 FROM t HAVING 1", Expect::Err("42804", "argument of HAVING must be type boolean, not type integer", "", "")),
        ("SELECT 1 FROM t JOIN u ON 1", Expect::Err("42804", "argument of JOIN/ON must be type boolean, not type integer", "", "")),
        ("SELECT CASE WHEN 1 THEN 1 END", Expect::Err("42804", "argument of CASE/WHEN must be type boolean, not type integer", "", "")),
        ("SELECT 1 FROM t WHERE 1 AND true", Expect::Err("42804", "argument of AND must be type boolean, not type integer", "", "")),
        ("SELECT 1 FROM t WHERE true OR 1", Expect::Err("42804", "argument of OR must be type boolean, not type integer", "", "")),
        ("SELECT NOT 1", Expect::Err("42804", "argument of NOT must be type boolean, not type integer", "", "")),
        // Derived from §3.3 and §3.7's rules, each observed on PG 17.11 by card C-2a's review:
        // both operands of AND and OR coerce to boolean, an unknown one included; the IS TRUE
        // tests coerce theirs; a parameter tested only by IS NULL stays undetermined.
        ("SELECT 'true' AND true, NULL OR false, NOT 'false'", Expect::Outputs(&[("?column?", "boolean"), ("?column?", "boolean"), ("?column?", "boolean")])),
        ("SELECT 1 IS TRUE", Expect::Err("42804", "argument of IS TRUE must be type boolean, not type integer", "", "")),
        ("SELECT 'yes' IS NOT FALSE", Expect::Outputs(&[("?column?", "boolean")])),
        ("SELECT 1 WHERE $1 IS NULL", Expect::Err("42P18", "could not determine data type of parameter $1", "", "")),
        ("SELECT 1 FROM tv WHERE v", Expect::Err("42804", "argument of WHERE must be type boolean, not type character varying", "", "")),
        ("INSERT INTO tv(i) SELECT v FROM tv", Expect::Err("42804", "column \"i\" is of type integer but expression is of type character varying", "", "You will need to rewrite or cast the expression.")),
        ("SELECT (SELECT a, d FROM u) FROM t", Expect::Err("42601", "subquery must return only one column", "", "")),
        ("SELECT * FROM t WHERE a IN (SELECT a, d FROM u)", Expect::Err("42601", "subquery has too many columns", "", "")),
        ("SELECT 1 FROM t WHERE a = ANY(SELECT a, d FROM u)", Expect::Err("42601", "subquery has too many columns", "", "")),
        // §3.8: DML targets.
        ("INSERT INTO t(zz) VALUES (1)", Expect::Err("42703", "column \"zz\" of relation \"t\" does not exist", "", "")),
        ("INSERT INTO t(a, a) VALUES (1, 2)", Expect::Err("42701", "column \"a\" specified more than once", "", "")),
        ("INSERT INTO t VALUES (1, 'x')", Expect::Outputs(&[])),
        ("INSERT INTO t(a) VALUES (1, 2)", Expect::Err("42601", "INSERT has more expressions than target columns", "", "")),
        ("INSERT INTO t VALUES (1, 'x', 3, 4)", Expect::Err("42601", "INSERT has more expressions than target columns", "", "")),
        ("INSERT INTO t(a, b) VALUES (1)", Expect::Err("42601", "INSERT has more target columns than expressions", "", "")),
        ("INSERT INTO t(a) VALUES ('7')", Expect::Outputs(&[])),
        ("INSERT INTO t(a) VALUES (1.5)", Expect::Outputs(&[])),
        ("INSERT INTO t(a) VALUES (1.5::float8)", Expect::Outputs(&[])),
        ("UPDATE t SET a = DEFAULT, b = DEFAULT", Expect::Outputs(&[])),
        ("INSERT INTO t DEFAULT VALUES", Expect::Outputs(&[])),
        ("UPDATE t SET zz = 1", Expect::Err("42703", "column \"zz\" of relation \"t\" does not exist", "", "")),
        ("UPDATE t SET a = 'x'", Expect::Err("22P02", "invalid input syntax for type integer: \"x\"", "", "")),
        ("UPDATE t SET b = u.d FROM u WHERE t.a = u.a", Expect::Outputs(&[])),
        ("DELETE FROM t USING u WHERE t.a = u.a", Expect::Outputs(&[])),
        ("INSERT INTO t VALUES (2) RETURNING zz", Expect::Err("42703", "column \"zz\" does not exist", "", "")),
        ("INSERT INTO t VALUES (1) ON CONFLICT (b) DO NOTHING", Expect::Err("42P10", "there is no unique or exclusion constraint matching the ON CONFLICT specification", "", "")),
        ("INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE SET b = 'x'", Expect::Err("42601", "ON CONFLICT DO UPDATE requires inference specification or constraint name", "", "For example, ON CONFLICT (column_name).")),
        ("INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET b = excluded.b RETURNING a, b", Expect::Outputs(&[("a", I), ("b", T)])),
        // The target by its name inside DO UPDATE's SET and WHERE (§3.8; §5.2's
        // `r7` pairs; card C-2c, follow-up C-2a-F6).
        ("INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = t.b || 'y'", Expect::Outputs(&[])),
        ("INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z' WHERE t.c > 0", Expect::Outputs(&[])),
        ("SELECT excluded.a FROM t", Expect::Err("42P01", "missing FROM-clause entry for table \"excluded\"", "", "")),
        // §3.1, draft 4 (card C-2k): how a message names a type. The 42846 of an array
        // cast names the element types; §3.6's 42804 and the other 42846 name their types
        // without a typmod.
        ("SELECT ARRAY[1]::date[]", Expect::Err("42846", "cannot cast type integer to date", "", "")),
        ("SELECT 1::varchar(2)[]", Expect::Err("42846", "cannot cast type integer to character varying[]", "", "")),
        ("SELECT 1::varchar(2) UNION SELECT 2", Expect::Err("42804", "UNION types character varying and integer cannot be matched", "", "")),
        // §3.6's step 5, COALESCE, names its types without a typmod too (§3.1; verdict C-2k,
        // row 9; the gate's O14), and is 42846 (card C-2y, D-3).
        ("SELECT COALESCE('{1}'::varchar(3)[], '{1}'::int4[])", Expect::Err("42846", "COALESCE could not convert type integer[] to character varying[]", "", "")),
        // §3.1, draft 4 (card C-2k): a type name written with its database.
        ("SELECT 1::postgres.pg_catalog.int4", Expect::Outputs(&[("int4", I)])),
        ("SELECT 1::nosuch.int4", Expect::Err("3F000", "schema \"nosuch\" does not exist", "", "")),
        ("SELECT 1::otherdb.pg_catalog.int4", Expect::Err("0A000", "cross-database references are not implemented: otherdb.pg_catalog.int4", "", "")),
        // §3.1, draft 4 (card C-2k): a modifier on a type that takes none fails naming the
        // type as written, whatever the modifiers are.
        ("SELECT 1::\"int4\"(5)", Expect::Err("42601", "type modifier is not allowed for type \"int4\"", "", "")),
        ("SELECT 1::pg_catalog.int4(2147483648)", Expect::Err("42601", "type modifier is not allowed for type \"pg_catalog.int4\"", "", "")),
        ("SELECT '{a}'::int4(5)[]", Expect::Err("42601", r#"type modifier is not allowed for type "int4[]""#, "", "")),
        // §3.1, draft 4 (card C-2k): a modifier outside int4, the number as written; then a
        // wrong count, 22023; then the typmod rules.
        ("SELECT '10:00'::\"time\"(2147483648)", Expect::Err("22003", "value \"2147483648\" is out of range for type integer", "", "")),
        ("SELECT 'x'::\"varchar\"(000000000002147483648)", Expect::Err("22003", "value \"000000000002147483648\" is out of range for type integer", "", "")),
        ("SELECT '10:00'::\"time\"(1,2)", Expect::Err("22023", "invalid type modifier", "", "")),
        ("SELECT '2020-01-01'::\"timestamp\"(1,2)", Expect::Err("22023", "invalid type modifier", "", "")),
        ("SELECT '2020-01-01'::\"timestamptz\"(1,2)", Expect::Err("22023", "invalid type modifier", "", "")),
        ("SELECT 'x'::\"varchar\"(0)", Expect::Err("22023", "length for type varchar must be at least 1", "", "")),
        ("SELECT 'x'::\"varchar\"(3), 1::pg_catalog.numeric(5,2), 'x'::pg_catalog.varchar(5)", Expect::Outputs(&[("varchar", "character varying(3)"), ("numeric", "numeric(5,2)"), ("varchar", "character varying(5)")])),
        // §3.1, draft 4 (card C-2k): a quoted or qualified interval's modifiers are a range
        // mask and a precision (PG17 `intervaltypmodin`).
        ("SELECT '1 day'::\"interval\"(32767, 3)", Expect::Outputs(&[("interval", "interval(3)")])),
        ("SELECT '1 day'::\"interval\"(1,2)", Expect::Err("22023", "invalid INTERVAL type modifier", "", "")),
        // An array type's printed name carries its element's typmod, `[]` after (§3.1; card
        // C-2k, D-5 (c)): `format_type` as the test harness renders it.
        ("SELECT NULL::varchar(2)[]", Expect::Outputs(&[("varchar", "character varying(2)[]")])),
        // By the rule; not observed (§3.1, the name as written: PG17's grammar makes the
        // type's name of the keyword): card C-2k, D-5 (d) and T-6.
        ("SELECT 1::int4(5)", Expect::Err("42601", "type modifier is not allowed for type \"int4\"", "", "")),
        // §3.8, draft 4 (card C-2k): RETURNING reaches the target by its name, and an INSERT's
        // source does not.
        ("INSERT INTO t(a) SELECT t.a", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "There is an entry for table \"t\", but it cannot be referenced from this part of the query.", "")),
        ("INSERT INTO t VALUES (2) RETURNING t.a", Expect::Outputs(&[("a", I)])),
    ]
    .into_iter()
    .map(|(s, e)| (s.to_string(), e))
    .collect();
    for (sql, expected) in &cases {
        run(&c, "postgres", DEFAULT_PATH, sql, *expected);
    }
    assert!(cases.len() >= 54, "{} cases", cases.len());

    // §3.1: the WARNINGs of a precision past 6.
    for (sql, message, ty) in [
        (
            "SELECT '00:00:00'::time(7)",
            "TIME(7) precision reduced to maximum allowed, 6",
            "time(6) without time zone",
        ),
        (
            "SELECT '2024-01-01'::timestamp(7)",
            "TIMESTAMP(7) precision reduced to maximum allowed, 6",
            "timestamp(6) without time zone",
        ),
        (
            "SELECT '2024-01-01'::timestamptz(7)",
            "TIMESTAMP(7) WITH TIME ZONE precision reduced to maximum allowed, 6",
            "timestamp(6) with time zone",
        ),
        (
            "SELECT '1 day'::interval(7)",
            "INTERVAL(7) precision reduced to maximum allowed, 6",
            "interval(6)",
        ),
        // A quoted interval's second modifier takes the same rule (card C-2d;
        // 17.11, `C-2d-card/pg/c2d.out`, I6 and I8).
        (
            "SELECT '1 day'::\"interval\"(32767, 7)",
            "INTERVAL(7) precision reduced to maximum allowed, 6",
            "interval(6)",
        ),
        (
            "SELECT '1 day'::\"interval\"(6, 7)",
            "INTERVAL(7) precision reduced to maximum allowed, 6",
            "interval year to month(6)",
        ),
        // An array type takes its element's WARNING, as its `typmodin` is the
        // element type's (card C-2e, D-1; 17.11, `C-2e-card/pg/c2e3.out`, g13).
        (
            "SELECT '{2020-01-01 00:00:00}'::timestamp(9)[]",
            "TIMESTAMP(9) precision reduced to maximum allowed, 6",
            "timestamp(6) without time zone[]",
        ),
    ] {
        let s = bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        assert_eq!(s.notices.len(), 1, "{sql}");
        assert_eq!(s.notices[0].sqlstate, "22023", "{sql}");
        assert_eq!(s.notices[0].message, message, "{sql}");
        assert_eq!(outputs(&s)[0].1, ty, "{sql}");
        assert!(matches!(
            s.notices[0].severity,
            nucleus_sql::Severity::Warning
        ));
    }
    // The array type's typmod is its element's, 6 here; `format_type` prints the
    // element's typmod, `[]` after (card C-2e, D-1 and T-9; card C-2k, D-5 (c)).
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT '{2020-01-01 00:00:00}'::timestamp(9)[]",
    )
    .unwrap();
    assert_eq!(s.query.as_ref().unwrap().outputs[0].r#type.typmod, 6);

    // §3.4: the length-coercion nodes.
    fn node(s: &nucleus_sql::BoundStatement) -> (&Head, &nucleus_sql::Expr) {
        let SetExpr::Values(values) = &s.query.as_ref().unwrap().body else {
            panic!("values");
        };
        let expr = &values.rows[0][0];
        (&expr.head, &expr.args[0])
    }
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "INSERT INTO tv(v) VALUES ('abcd')",
    )
    .unwrap();
    let (head, arg) = node(&s);
    let Head::LengthCoercion { function, explicit } = head else {
        panic!("{head:?}")
    };
    assert_eq!(function.name, "varchar");
    assert!(!*explicit);
    let values = match &s.query.as_ref().unwrap().body {
        SetExpr::Values(values) => values,
        _ => panic!(),
    };
    assert_eq!(values.outputs[0].r#type.typmod, 7);
    let Head::Const { text } = &arg.head else {
        panic!("{arg:?}")
    };
    assert_eq!(text.as_deref(), Some("abcd"));
    assert_eq!((arg.ty.oid, arg.ty.typmod), (1043, -1));
    let s = bind(&c, "postgres", DEFAULT_PATH, "SELECT 'abcdef'::varchar(3)").unwrap();
    let expr = &s.query.as_ref().unwrap().outputs[0];
    assert_eq!(expr.r#type.typmod, 7);
    let select = match &s.query.as_ref().unwrap().body {
        SetExpr::Select(select) => select,
        _ => panic!(),
    };
    let Head::LengthCoercion { function, explicit } = &select.select_list[0].expr.head else {
        panic!()
    };
    assert_eq!(function.name, "varchar");
    assert!(explicit);
    assert_eq!(select.select_list[0].expr.args[0].ty.typmod, -1);
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "INSERT INTO tv(n) VALUES (1234.567)",
    )
    .unwrap();
    let (head, arg) = node(&s);
    let Head::LengthCoercion { function, explicit } = head else {
        panic!("{head:?}")
    };
    assert_eq!(function.name, "numeric");
    assert!(!*explicit);
    assert_eq!(s.insert.as_ref().unwrap().columns, vec![2]);
    let values = match &s.query.as_ref().unwrap().body {
        SetExpr::Values(values) => values,
        _ => panic!(),
    };
    assert_eq!(values.outputs[0].r#type.typmod, 327686);
    assert_eq!(arg.ty.typmod, -1);
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT '1 day 02:03:04.5678'::interval(1)",
    )
    .unwrap();
    assert_eq!(
        s.query.as_ref().unwrap().outputs[0].r#type.typmod,
        2147418113
    );
    let select = match &s.query.as_ref().unwrap().body {
        SetExpr::Select(select) => select,
        _ => panic!(),
    };
    assert!(matches!(
        select.select_list[0].expr.head,
        Head::Const { .. }
    ));
    // A quoted interval's typmod is PG17's encoding, the range in the high
    // bits and the precision in the low ones, the full precision 0xFFFF when
    // none was written (card C-2d; 17.11, `C-2d-card/pg/c2d3.out`, the
    // `atttypmod` column: 458751, 2147418115, 196607, 2147418113 and
    // 393216). The keyword spelling's `(full range << 16) | p` is the one above.
    let typmod_of = |sql: &str| {
        bind(&c, "postgres", DEFAULT_PATH, sql)
            .unwrap()
            .query
            .as_ref()
            .unwrap()
            .outputs[0]
            .r#type
            .typmod
    };
    assert_eq!(typmod_of("SELECT '1 year 2 days'::\"interval\"(6)"), 458751);
    assert_eq!(typmod_of("SELECT '1 day'::\"interval\"(2)"), 196607);
    assert_eq!(
        typmod_of("SELECT '1 day 01:02:03.456789'::\"interval\"(32767, 3)"),
        2147418115
    );
    assert_eq!(
        typmod_of("SELECT '1 year 2 mons 3 days 04:05:06.7'::\"interval\"(6, 0)"),
        393216
    );
    // The full range alone is the bare type, with no WARNING.
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT '1 day'::\"interval\"(32767)",
    )
    .unwrap();
    assert!(s.notices.is_empty(), "{:?}", s.notices);
    assert_eq!(s.query.as_ref().unwrap().outputs[0].r#type.typmod, -1);

    // §3.4's length coercion of an array type (card C-2e, follow-up C-2d-F1;
    // 17.11, `C-2e-card/pg/c2e.out`, e6 to e14 and e29 to e36): one node
    // over the array value stands for the per-element call, with the element
    // type's same-type row's function and `explicit` as the scalar rule gives
    // it for the element type (PG17 `coerce_type_typmod` through
    // `find_typmod_coercion_function`, which turns to the element type for a
    // true array type, and `build_coercion_expression`). The node's type is
    // the target array type, whose typmod is its element's
    // (`typenameTypeIdAndMod`). An `ARRAY[…]` carries the typmod its
    // elements share (PG17 `exprTypmod`), so a cast to its own typmod builds
    // nothing; an element's cast to its array, `x::T[]`, is an I/O node of no
    // typmod (PG17's `CoerceViaIO`; it makes no array of one element, card
    // C-2f, follow-up C-2e-F4), so it takes the node although its element is
    // of the target's typmod.
    #[derive(Debug, Clone, Copy)]
    enum First {
        /// A length coercion: its function's name and its `explicit` flag.
        Length {
            /// The function's name.
            function: &'static str,
            /// The `explicit` flag.
            explicit: bool,
        },
        /// An array constructor.
        Array,
        /// An array-to-array cast that holds its elements' length coercion (card C-2u,
        /// rework 2): the element cast's function's id, 0 for none, the length function's
        /// id and its `explicit` flag.
        Elements {
            /// The element cast's function's id, 0 for none.
            cast: u64,
            /// The length function's id.
            length: u64,
            /// The length function's `explicit` flag.
            explicit: bool,
        },
        /// An I/O cast, with no function (card C-2f: `x::T[]`, follow-up
        /// C-2e-F4).
        Io,
    }
    // A row is the statement, what the first expression is (the select
    // list's, or the VALUES row's), the node's typmod and its argument's
    // (OID, typmod), `None` where the row does not read the argument.
    for (sql, first, typmod, argument) in [
        (
            "SELECT ARRAY[v]::varchar(2)[] FROM tv",
            First::Array,
            6,
            Some((1043, 6)),
        ),
        (
            "SELECT '{abc}'::varchar(2)[]",
            First::Length {
                function: "varchar",
                explicit: true,
            },
            6,
            Some((1015, -1)),
        ),
        (
            "SELECT ARRAY['abc']::varchar(2)[]",
            First::Array,
            6,
            Some((1043, 6)),
        ),
        (
            "SELECT v::varchar(2)[] FROM tv",
            First::Length {
                function: "varchar",
                explicit: true,
            },
            6,
            Some((1015, -1)),
        ),
        (
            "SELECT v::varchar(3)[] FROM tv",
            First::Length {
                function: "varchar",
                explicit: true,
            },
            7,
            Some((1015, -1)),
        ),
        (
            "SELECT ARRAY[i]::varchar(2)[] FROM tv",
            First::Array,
            6,
            Some((1043, 6)),
        ),
        (
            "SELECT ARRAY[n]::numeric(3,1)[] FROM tv",
            First::Array,
            196613,
            Some((1700, 196613)),
        ),
        (
            "SELECT '{1.0}'::numeric(3,1)[]",
            First::Length {
                function: "numeric",
                explicit: false,
            },
            196613,
            Some((1231, -1)),
        ),
        (
            "SELECT ARRAY['1 day 01:02:03.456'::interval]::interval(1)[]",
            First::Array,
            2147418113,
            Some((1186, 2147418113)),
        ),
        (
            "SELECT ARRAY['2020-01-01 01:02:03.456'::timestamp]::timestamp(0)[]",
            First::Array,
            0,
            Some((1114, 0)),
        ),
        (
            "SELECT ARRAY[v]::varchar(3)[] FROM tv",
            First::Array,
            7,
            Some((1043, 7)),
        ),
        (
            "SELECT ARRAY[n]::numeric(5,2)[] FROM tv",
            First::Array,
            327686,
            Some((1700, 327686)),
        ),
        (
            "SELECT ARRAY['1 day'::interval(1)]::interval(1)[]",
            First::Array,
            2147418113,
            Some((1186, 2147418113)),
        ),
        ("SELECT ARRAY[v] FROM tv", First::Array, 7, None),
        ("SELECT ARRAY[i] FROM tv", First::Array, -1, None),
        ("SELECT ARRAY['x']", First::Array, -1, None),
        // Card C-2f, follow-up C-2e-F1 (a) (17.11, the C-2e gate's
        // `g2e.out` H23): a typed NULL cast to a typmod'd array gets the
        // element's length node over the typed NULL of no typmod. A typed
        // NULL of a scalar target keeps none (H27 runs).
        (
            "SELECT NULL::varchar(2)[]",
            First::Length {
                function: "varchar",
                explicit: true,
            },
            6,
            Some((1015, -1)),
        ),
        // Card C-2f, follow-up C-2e-F1 (b) and (c) (17.11, the output typmods
        // y01, y02, y03 and y17 of `C-2f-card/pg/c2f2.out`): an ARRAY's
        // typmod is read off its elements as coerced, an unknown element
        // being of none (y01, y17: 7 and 327686 at the base), and so is one
        // of another typmod (y03, A3).
        ("SELECT ARRAY[v, NULL] FROM tv", First::Array, -1, None),
        ("SELECT ARRAY[v, v] FROM tv", First::Array, 7, None),
        (
            "SELECT ARRAY[v, tx::varchar] FROM tv",
            First::Array,
            -1,
            None,
        ),
        ("SELECT ARRAY[n, NULL] FROM tv", First::Array, -1, None),
        // Card C-2f, follow-up C-2e-F4 (17.11, the C-2e gate's `g2e5.out` R1
        // and R2, `c2e3.out` g1, `c2e.out` e14): `x::T[]` is an I/O cast of
        // no typmod from text or varchar, with no function; its typmod step
        // stays, so `v::varchar(3)[]` is the node over the I/O node of
        // `(1015, -1)`. k1 and e14 were an `Array` of one element at the
        // base.
        (
            "SELECT tx::text[] FROM (SELECT '{a,b}'::text AS tx) s",
            First::Io,
            -1,
            Some((25, -1)),
        ),
        (
            "SELECT v::varchar[] FROM (SELECT '{a,b}'::varchar AS v) s",
            First::Io,
            -1,
            Some((1043, -1)),
        ),
        (
            "SELECT v::varchar[] FROM tv",
            First::Io,
            -1,
            Some((1043, 7)),
        ),
        (
            "SELECT v::varchar(3)[] FROM tv",
            First::Length {
                function: "varchar",
                explicit: true,
            },
            7,
            Some((1015, -1)),
        ),
        // Card C-2u, rework 2, R4 (17.11: `~/.cache/nv3-review/C-2u-impl/set/r5.in`,
        // `out/r5.px`): an array value's cast to another element type with a typmod has
        // the typmod and calls both functions itself, over the value as it was.
        (
            "SELECT '{1}'::int4[]::numeric(5,2)[]",
            First::Elements {
                cast: 1740,
                length: 1703,
                explicit: false,
            },
            327686,
            Some((1007, -1)),
        ),
        (
            "SELECT NULL::int4[]::varchar(3)[]",
            First::Elements {
                cast: 0,
                length: 669,
                explicit: true,
            },
            7,
            Some((1007, -1)),
        ),
        (
            "SELECT ARRAY[v]::text[]::varchar(3)[] FROM tv",
            First::Elements {
                cast: 0,
                length: 669,
                explicit: true,
            },
            7,
            Some((1009, -1)),
        ),
        (
            "INSERT INTO ta(a) SELECT ARRAY[i] FROM tv",
            First::Elements {
                cast: 0,
                length: 669,
                explicit: false,
            },
            6,
            Some((1007, -1)),
        ),
    ] {
        let s = bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        // The select list's first expression, or the VALUES row's first.
        let expr = match &s.query.as_ref().unwrap().body {
            SetExpr::Select(select) => &select.select_list[0].expr,
            SetExpr::Values(values) => &values.rows[0][0],
            body => panic!("{sql}: {body:?}"),
        };
        let Some(argument_expr) = expr.args.first() else {
            panic!("{sql}: no argument")
        };
        let found_argument = Some((argument_expr.ty.oid, argument_expr.ty.typmod));
        match (first, &expr.head) {
            (
                First::Length { function, explicit },
                Head::LengthCoercion {
                    function: found,
                    explicit: found_explicit,
                },
            ) => {
                assert_eq!(found.name, function, "{sql}: the function");
                assert_eq!(*found_explicit, explicit, "{sql}: the explicit flag");
            }
            (First::Array, Head::Array) => {}
            (
                First::Elements {
                    cast,
                    length,
                    explicit,
                },
                Head::Cast(head),
            ) => {
                let id = |f: &nucleus_sql::catalog::FuncRef| f.id.0;
                assert_eq!(
                    head.function.as_ref().map_or(0, id),
                    cast,
                    "{sql}: the cast"
                );
                let found = head.length.as_ref().map(|l| (id(&l.function), l.explicit));
                assert_eq!(found, Some((length, explicit)), "{sql}: the length");
            }
            (First::Io, Head::Cast(head))
                if head.method == CastMethod::Io && head.function.is_none() => {}
            (first, head) => panic!("{sql}: expected {first:?}, found {head:?}"),
        }
        assert_eq!(expr.ty.typmod, typmod, "{sql}: the node's typmod");
        if let Some(argument) = argument {
            assert_eq!(
                found_argument,
                Some(argument),
                "{sql}: the argument's (OID, typmod)"
            );
        }
    }

    // A coerced ANY/ALL or `IN` subquery operand (card C-2e, follow-up
    // C-2d-F2; the C-2d gate's `probe/tip.out`, P3e and A19): the three
    // output lists are one: the subquery's, its query's, and the body's own
    // (a SELECT's or a VALUES list's, or through parentheses and a set
    // operation's first operand). They are of the type the query gives, and
    // the conversion to the operator's right input type stands on the
    // subquery, over its query's DISTINCT, set operations, ORDER BY and LIMIT,
    // as PG17's stands over the sublink's `Param` (card C-2z).
    let body_types = |query: &nucleus_sql::BoundQuery| -> Vec<nucleus_sql::PgType> {
        let mut body = &query.body;
        loop {
            match body {
                SetExpr::Select(select) => {
                    return select.outputs.iter().map(|o| o.r#type).collect();
                }
                SetExpr::Values(values) => {
                    return values.outputs.iter().map(|o| o.r#type).collect();
                }
                SetExpr::Query(inner) => body = &inner.body,
                SetExpr::SetOperation { first, .. } => body = first,
            }
        }
    };
    let (int, numeric, to_numeric) = ((23, -1), (1700, (5 << 16 | 2) + 4), Some((1700, -1)));
    for (sql, own, converted) in [
        (
            "SELECT 1 FROM tv WHERE n = ANY (SELECT i FROM tv)",
            int,
            to_numeric,
        ),
        (
            "SELECT 1 FROM tv WHERE n IN (SELECT i FROM tv)",
            int,
            to_numeric,
        ),
        (
            "SELECT 1 FROM tv WHERE n NOT IN (SELECT i FROM tv)",
            int,
            to_numeric,
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (SELECT i FROM tv ORDER BY 1 LIMIT 1)",
            int,
            to_numeric,
        ),
        (
            "SELECT 1 FROM tv WHERE n IN ((SELECT i FROM tv))",
            int,
            to_numeric,
        ),
        (
            "SELECT 1 FROM tv WHERE n IN (SELECT i FROM tv UNION SELECT i FROM tv)",
            int,
            to_numeric,
        ),
        (
            "SELECT 1 FROM tv WHERE n IN (VALUES (1), (2))",
            int,
            to_numeric,
        ),
        (
            "SELECT 1 FROM tv WHERE n > ANY (SELECT i FROM tv GROUP BY i)",
            int,
            to_numeric,
        ),
        (
            "SELECT 1 FROM tv WHERE i = ANY (SELECT n FROM tv)",
            numeric,
            None,
        ),
        (
            "SELECT 1 FROM tv WHERE n = ANY (SELECT n FROM tv)",
            numeric,
            None,
        ),
    ] {
        let s = bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        let SetExpr::Select(select) = &s.query.as_ref().unwrap().body else {
            panic!("{sql}")
        };
        let Some(where_clause) = &select.where_clause else {
            panic!("{sql}: no WHERE clause")
        };
        // The WHERE clause's expression subquery, the innermost node first.
        let mut found = None;
        let mut stack = vec![where_clause];
        while found.is_none()
            && let Some(expr) = stack.pop()
        {
            found = expr.subqueries().first();
            if found.is_none() {
                stack.extend(&expr.args);
            }
        }
        let Some(subquery) = found else {
            panic!("{sql}: no expression subquery")
        };
        let types = |outputs: &[nucleus_sql::OutputColumn]| {
            outputs
                .iter()
                .map(|o| (o.r#type.oid, o.r#type.typmod))
                .collect::<Vec<_>>()
        };
        let lists = vec![
            types(&subquery.outputs),
            types(&subquery.query.outputs),
            body_types(&subquery.query)
                .into_iter()
                .map(|t| (t.oid, t.typmod))
                .collect(),
        ];
        assert_eq!(lists, vec![vec![own]; 3], "{sql}: the three output lists");
        let cast = subquery.cast.as_ref().map(|c| (c.ty.oid, c.ty.typmod));
        assert_eq!(cast, converted, "{sql}: the conversion of the output");
        if let Some(cast) = &subquery.cast {
            let context = format!("{:?}", cast.cast.context);
            assert_eq!(context, "Implicit", "{sql}: the conversion's context");
        }
    }

    // The three PREPARE statements: the statement each prepares binds.
    for sql in [
        "INSERT INTO tv(v) VALUES ('abcd')",
        "SELECT 'abcdef'::varchar(3)",
        "INSERT INTO tv(n) VALUES (1234.567)",
    ] {
        assert!(bind(&c, "postgres", DEFAULT_PATH, sql).is_ok(), "{sql}");
    }

    // A parameter coerced to a column with a typmod takes the column's type
    // and the length-coercion node.
    let s = bind_with(
        &c,
        "postgres",
        DEFAULT_PATH,
        "INSERT INTO tv(v) VALUES ($1)",
        &[],
    )
    .unwrap();
    assert_eq!(s.param_types, vec![1043]);
}

/// `t_param_number` (card C-2m, D-4; verdict C-2k, follow-up C-2k-F1): the
/// number of a parameter is read as PG17's lexer reads it, a 64-bit value cut
/// to a signed int4, one that is 0 or negative is 42P02, and no number sizes
/// anything. 17.11: `~/.cache/nv3-review/gate-C-2k/pg/s6.out` @@7, @@8;
/// `~/.cache/nv3-review/C-2m-probes/q1.out` @@0 to @@5, @@20, @@21.
#[test]
fn t_param_number() {
    const I: &str = "integer";
    let c = MemCatalog::new();
    let none = |message: &'static str| Expect::Err("42P02", message, "", "");
    let undetermined = |message: &'static str| Expect::Err("42P18", message, "", "");
    for (sql, expected) in [
        // 2^63 - 1 and 2^62: the binder panicked at the card's base.
        (
            "SELECT $9223372036854775807::int4",
            none("there is no parameter $-1"),
        ),
        (
            "SELECT $4611686018427387904::int4",
            none("there is no parameter $0"),
        ),
        ("SELECT $0", none("there is no parameter $0")),
        ("SELECT $4294967296::int4", none("there is no parameter $0")),
        // 2^64 - 1, past an i64: read as 2^63 - 1.
        (
            "SELECT $18446744073709551615::int4",
            none("there is no parameter $-1"),
        ),
        (
            "SELECT $2147483648::int4",
            none("there is no parameter $-2147483648"),
        ),
        // Cut to a positive int4, the number is that parameter's.
        (
            "SELECT $4294967297::int4",
            Expect::Params(&[("int4", I)], &[23]),
        ),
        (
            "SELECT $4294967298::int4, $1::int4",
            Expect::Params(&[("int4", I), ("int4", I)], &[23, 23]),
        ),
        // A number never written is undetermined, the lowest one named.
        (
            "SELECT $65536::int4",
            undetermined("could not determine data type of parameter $1"),
        ),
        // About 400 MB of parameter types at the card's base.
        (
            "SELECT $100000000::int4",
            undetermined("could not determine data type of parameter $1"),
        ),
        (
            "SELECT $3::int4, $1::int4",
            undetermined("could not determine data type of parameter $2"),
        ),
        // The greatest int4 (UNMEASURED: 17.11 not asked; by D-4's rule).
        (
            "SELECT $2147483647::int4",
            undetermined("could not determine data type of parameter $1"),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }

    // The types the client gives are kept, one left unspecified (0) included.
    let sql = "SELECT $1::int4";
    let s = bind_with(&c, "postgres", DEFAULT_PATH, sql, &[23, 25]).unwrap();
    assert_eq!(s.param_types, vec![23, 25], "{sql}");
    let error = bind_with(&c, "postgres", DEFAULT_PATH, sql, &[23, 0]).unwrap_err();
    let parts = error.parts();
    assert_eq!(
        (parts.sqlstate.as_str(), parts.message.as_str()),
        ("42P18", "could not determine data type of parameter $2"),
        "{sql}"
    );
}

/// 42P08: a use of `$1` coerced to another type than the parameter has, with
/// the two types of its DETAIL (card C-2n, D-1).
fn inconsistent(detail: &'static str) -> Expect {
    Expect::Err(
        "42P08",
        "inconsistent types deduced for parameter $1",
        detail,
        "",
    )
}

/// The message of a parameter without a type: `$1`, `$2` or `$3`.
fn untyped_message(index: usize) -> &'static str {
    [
        "could not determine data type of parameter $1",
        "could not determine data type of parameter $2",
        "could not determine data type of parameter $3",
    ][index - 1]
}

/// 42P08: a use without a type of a parameter that has one (card C-2n, D-2).
fn untyped(index: usize) -> Expect {
    Expect::Err("42P08", untyped_message(index), "", "")
}

/// 42P18: a parameter without a type.
fn undetermined(index: usize) -> Expect {
    Expect::Err("42P18", untyped_message(index), "", "")
}

/// [`run`], with the parameter types the client gave.
fn run_given(c: &MemCatalog, sql: &str, types: &[u32], expected: Expect) {
    let owned = |columns: &[(&str, &str)]| -> Vec<(String, String)> {
        columns
            .iter()
            .map(|(name, ty)| (name.to_string(), ty.to_string()))
            .collect()
    };
    let error = |code: &str, message: &str, detail: &str, hint: &str| {
        [code, message, detail, hint].map(str::to_owned)
    };
    let found = bind_with(c, "postgres", DEFAULT_PATH, sql, types)
        .map(|statement| (outputs(&statement), statement.param_types))
        .map_err(|found| {
            let parts = found.parts();
            let or_none = |text: &Option<String>| text.clone().unwrap_or_default();
            [
                parts.sqlstate.clone(),
                parts.message.clone(),
                or_none(&parts.detail),
                or_none(&parts.hint),
            ]
        });
    let expected = match expected {
        Expect::Outputs(columns) => Ok((owned(columns), Vec::new())),
        Expect::Params(columns, params) => Ok((owned(columns), params.to_vec())),
        Expect::Err(code, message, detail, hint) => Err(error(code, message, detail, hint)),
    };
    assert_eq!(found, expected, "{sql}");
}

/// `t_param_one_type` (card C-2n, D-1; verdict C-2m, follow-up C-2m-F8): the
/// first type a parameter is coerced to stays, and a use coerced to another is
/// 42P08, naming the two; a type the client gave is never replaced. 17.11:
/// `~/.cache/nv3-review/C-2n-probes/out/q7.out`.
#[test]
fn t_param_one_type() {
    let c = MemCatalog::new();
    let rows = [
        (
            "SELECT $1 = (a + $1 > 0) FROM t",
            inconsistent("integer versus boolean"),
        ),
        (
            "SELECT $1 BETWEEN (a + $1 > 0) AND true FROM t",
            inconsistent("integer versus boolean"),
        ),
        (
            "SELECT $1 IN (a + $1 > 0) FROM t",
            inconsistent("integer versus boolean"),
        ),
        (
            "SELECT $1 = ($1 = a) FROM t",
            inconsistent("integer versus boolean"),
        ),
        (
            "SELECT $1 = (a + $1) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[23]),
        ),
        (
            "SELECT greatest($1, a + $1, 2.5) FROM t",
            inconsistent("integer versus numeric"),
        ),
        (
            "SELECT coalesce($1, a + $1, 2.5) FROM t",
            inconsistent("integer versus numeric"),
        ),
        (
            "SELECT CASE WHEN true THEN $1 WHEN false THEN a + $1 ELSE 2.5 END FROM t",
            inconsistent("integer versus numeric"),
        ),
        (
            "SELECT $1, a = $1 FROM t",
            inconsistent("integer versus text"),
        ),
        (
            "SELECT a = $1, $1 FROM t",
            Expect::Params(&[("?column?", "boolean"), ("?column?", "integer")], &[23]),
        ),
        ("SELECT $1, $1::int4", inconsistent("integer versus text")),
        (
            "SELECT $1 IN (a, c) FROM t",
            inconsistent("integer versus bigint"),
        ),
        (
            "SELECT $1 IN (c, a) FROM t",
            inconsistent("bigint versus integer"),
        ),
        (
            "SELECT $1 IN (a, a) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[23]),
        ),
        (
            "SELECT $1 IN (1, true)",
            inconsistent("integer versus boolean"),
        ),
        (
            "SELECT $1, $1 UNION SELECT a, c FROM t",
            inconsistent("integer versus bigint"),
        ),
        (
            "VALUES ($1, $1), (1, 2.5)",
            inconsistent("integer versus numeric"),
        ),
        (
            "VALUES (1::int8, $1), ($1, 1)",
            inconsistent("bigint versus integer"),
        ),
        (
            "INSERT INTO t(a, c) VALUES ($1, $1)",
            inconsistent("integer versus bigint"),
        ),
        (
            "INSERT INTO t(a) VALUES ($1), ($1)",
            Expect::Params(&[], &[23]),
        ),
        (
            "INSERT INTO t(a, c) VALUES ($1, 1), (1, $1)",
            Expect::Params(&[], &[23]),
        ),
        (
            "INSERT INTO tv(v, tx) VALUES ($1, $1)",
            inconsistent("character varying versus text"),
        ),
        (
            "UPDATE t SET a = $1, c = $1",
            inconsistent("integer versus bigint"),
        ),
        (
            "INSERT INTO t(a) VALUES (1) ON CONFLICT (a) DO UPDATE SET c = $1, a = $1",
            inconsistent("bigint versus integer"),
        ),
    ];
    assert_eq!(rows.len(), 24);
    for (sql, expected) in rows {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // The types the client gave.
    let given: [(&str, &[u32], Expect); 2] = [
        (
            "SELECT $1 IN (a, c) FROM t",
            &[23],
            Expect::Params(&[("?column?", "boolean")], &[23]),
        ),
        (
            "INSERT INTO t(a, c) VALUES ($1, $1)",
            &[20],
            Expect::Params(&[], &[20]),
        ),
    ];
    for (sql, types, expected) in given {
        run_given(&c, sql, types, expected);
    }
}

/// `t_param_undetermined_node` (card C-2n, D-2, D-3; verdict C-2m, follow-up
/// C-2m-F10): a use that nothing gave a type, of a parameter another use gave
/// one, is 42P08, named in 17.11's order of them; a parameter without any is
/// 42P18, after it; and a type given as `unknown` is none. 17.11:
/// `~/.cache/nv3-review/C-2n-probes/out/q7.out`.
#[test]
fn t_param_undetermined_node() {
    let c = MemCatalog::new();
    let rows = [
        ("SELECT $1 IS NULL, a = $1 FROM t", untyped(1)),
        (
            "SELECT a = $1, $1 IS NULL FROM t",
            Expect::Params(&[("?column?", "boolean"), ("?column?", "boolean")], &[23]),
        ),
        ("SELECT 1 FROM t WHERE $1 IS NULL OR a = $1", untyped(1)),
        (
            "SELECT 1 FROM t WHERE a = $1 OR $1 IS NULL",
            Expect::Params(&[("?column?", "integer")], &[23]),
        ),
        (
            "SELECT 1 FROM t WHERE $1::int4 IS NULL OR a = $1",
            Expect::Params(&[("?column?", "integer")], &[23]),
        ),
        (
            "SELECT a = $1 FROM t WHERE $1 IS NULL",
            Expect::Params(&[("?column?", "boolean")], &[23]),
        ),
        ("SELECT count($1), max(a + $1) FROM t", untyped(1)),
        (
            "SELECT ($1 IS NULL) BETWEEN true AND (a = $1) FROM t",
            untyped(1),
        ),
        ("SELECT $1 IS NULL", undetermined(1)),
        ("SELECT $1 IS NULL, a = $1, $3::int4 FROM t", untyped(1)),
        (
            "SELECT $1 IS NULL FROM t WHERE $2 IS NULL AND a = $1 AND a = $2",
            untyped(1),
        ),
        (
            "SELECT $2 IS NULL FROM t WHERE $1 IS NULL AND a = $1 AND a = $2",
            untyped(2),
        ),
        (
            "SELECT 1 FROM t WHERE $1 IS NULL ORDER BY $2 IS NULL, a = $1, a = $2",
            untyped(2),
        ),
        (
            "SELECT 1 FROM t GROUP BY a, $1 IS NULL, a = $1, a = $2 ORDER BY $2 IS NULL",
            untyped(2),
        ),
        (
            "SELECT 1 FROM t JOIN u ON $2 IS NULL WHERE $1 IS NULL AND t.a = $1 AND t.a = $2",
            untyped(2),
        ),
        (
            "SELECT 1 FROM t WHERE $2 IS NULL HAVING $1 IS NULL AND count(*) = $1 AND count(*) = $2",
            untyped(2),
        ),
        (
            "SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL AND a = $1 AND a = $2) OFFSET (SELECT count(*) FROM u WHERE $2 IS NULL)",
            untyped(2),
        ),
        (
            "SELECT 1 FROM (SELECT $1 IS NULL AS x) s LIMIT (SELECT count(*) FROM u WHERE $2 IS NULL AND a = $1 AND a = $2)",
            untyped(2),
        ),
        (
            "SELECT $2 IS NULL UNION ALL SELECT $1 IS NULL AND 1 = $1 AND 1 = $2",
            untyped(2),
        ),
        (
            "SELECT $2 IS NULL UNION ALL SELECT $1 IS NULL ORDER BY 1 LIMIT (SELECT count(*) FROM u WHERE $3 IS NULL AND a = $1 AND a = $2 AND a = $3)",
            untyped(3),
        ),
        (
            "UPDATE t SET a = CASE WHEN $2 IS NULL THEN 1 ELSE $2 END WHERE $1 IS NULL RETURNING a = $1",
            untyped(2),
        ),
        (
            "UPDATE t SET a = CASE WHEN $2 IS NULL THEN 1 ELSE $1 END, c = CASE WHEN true THEN $2 ELSE c END RETURNING $1 IS NULL",
            untyped(2),
        ),
        (
            "DELETE FROM t WHERE $1 IS NULL RETURNING $2 IS NULL, a = $1, a = $2",
            untyped(2),
        ),
        (
            "INSERT INTO t(b, a) VALUES (($1 IS NULL)::text, 1) RETURNING $2 IS NULL, a = $1, a = $2",
            untyped(1),
        ),
        (
            "INSERT INTO t(b, a) VALUES (($2 IS NULL)::text, 1), (($1 IS NULL)::text, 2) RETURNING $3 IS NULL, a = $1, a = $2, a = $3",
            untyped(3),
        ),
        (
            "INSERT INTO t(b, a) SELECT ($1 IS NULL)::text, 1 RETURNING $2 IS NULL, a = $1, a = $2",
            untyped(2),
        ),
        (
            "INSERT INTO t(a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = ($2 IS NULL)::text WHERE $1 IS NULL RETURNING $3 IS NULL, t.a = $1, t.a = $2, t.a = $3",
            untyped(2),
        ),
        // Verdict C-2n, mutants G08, G10 and G11.
        (
            "SELECT 1 FROM t WHERE ($2 IS NULL) IN (SELECT $1 IS NULL) AND a = $1 AND a = $2",
            untyped(2),
        ),
        (
            "SELECT 1 FROM (SELECT $2 IS NULL AS x) p, (SELECT $1 IS NULL AS y) q WHERE 1 = $1 AND 1 = $2",
            untyped(2),
        ),
        (
            "SELECT ($1 = 1::int8) FROM (SELECT true AS x) s JOIN (SELECT $1 IS NULL AS y) r ON true",
            untyped(1),
        ),
    ];
    assert_eq!(rows.len(), 30);
    for (sql, expected) in rows {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // The types the client gave.
    let given: [(&str, &[u32], Expect); 3] = [
        ("SELECT $1 IS NULL, a = $1 FROM t", &[705], untyped(1)),
        (
            "SELECT a = $1 FROM t",
            &[705],
            Expect::Params(&[("?column?", "boolean")], &[23]),
        ),
        ("SELECT $1", &[23, 705], undetermined(2)),
    ];
    for (sql, types, expected) in given {
        run_given(&c, sql, types, expected);
    }
}

/// `t_param_clause_order` (card C-2n, D-4): the clauses are bound in 17.11's
/// order, which decides the use of a parameter that types it and the fault that
/// is named. 17.11: `~/.cache/nv3-review/C-2n-probes/out/q7.out`.
#[test]
fn t_param_clause_order() {
    let c = MemCatalog::new();
    let rows = [
        (
            "SELECT a = $1 FROM t WHERE c = $1",
            Expect::Params(&[("?column?", "boolean")], &[23]),
        ),
        (
            "SELECT max(c) = $1 FROM t GROUP BY a + $1",
            Expect::Params(&[("?column?", "boolean")], &[20]),
        ),
        (
            "SELECT a FROM t GROUP BY a, c, a + $1 ORDER BY c + $1",
            Expect::Params(&[("a", "integer")], &[20]),
        ),
        (
            "SELECT a FROM t GROUP BY a, c + $1 HAVING a = $1",
            Expect::Params(&[("a", "integer")], &[23]),
        ),
        (
            "SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE a = $1) OFFSET $1",
            Expect::Params(&[("?column?", "integer")], &[20]),
        ),
        (
            "SELECT $1 FROM t WHERE a = $1",
            inconsistent("integer versus text"),
        ),
        (
            "SELECT $1 FROM t LIMIT $1",
            inconsistent("bigint versus text"),
        ),
        (
            "SELECT $1 IN (SELECT a FROM t WHERE c = $1)",
            Expect::Params(&[("?column?", "boolean")], &[20]),
        ),
        (
            "SELECT (a + $1) IN (SELECT c FROM t WHERE c = $1) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[20]),
        ),
        (
            "SELECT $1 = ANY (SELECT a FROM t WHERE c = $1)",
            Expect::Params(&[("?column?", "boolean")], &[20]),
        ),
        (
            "UPDATE t SET b = $1 WHERE a = $1",
            Expect::Params(&[], &[23]),
        ),
        (
            "UPDATE t SET a = $1 WHERE c = $1",
            Expect::Params(&[], &[20]),
        ),
        (
            "UPDATE t SET a = $1 RETURNING $1 = c",
            Expect::Params(&[("?column?", "boolean")], &[20]),
        ),
        (
            "UPDATE t SET a = $1 RETURNING $1",
            Expect::Err(
                "42804",
                "column \"a\" is of type integer but expression is of type text",
                "",
                "You will need to rewrite or cast the expression.",
            ),
        ),
        (
            "DELETE FROM t RETURNING $1, a = $1",
            inconsistent("integer versus text"),
        ),
        ("(SELECT $1) LIMIT $1", inconsistent("bigint versus text")),
        (
            "((SELECT $1 FROM t WHERE a = $1))",
            inconsistent("integer versus text"),
        ),
        (
            "SELECT zz FROM t WHERE yy = 1",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT zz FROM t GROUP BY yy",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT a FROM t GROUP BY zz HAVING yy = 1",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        (
            "SELECT a FROM t GROUP BY zz ORDER BY yy",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        (
            "SELECT DISTINCT a FROM t GROUP BY zz ORDER BY b",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT 1 LIMIT zz OFFSET yy",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        (
            "SELECT count(*) + zz FROM t GROUP BY 1",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT count(*) FROM t GROUP BY 1, zz",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in GROUP BY",
                "",
                "",
            ),
        ),
        (
            "SELECT count(*) FROM t GROUP BY zz, 1",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT (SELECT max(t.a) FROM u) FROM t GROUP BY 1",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in GROUP BY",
                "",
                "",
            ),
        ),
        (
            "SELECT (SELECT max(t.a) FROM u GROUP BY 1) FROM t",
            Expect::Params(&[("max", "integer")], &[]),
        ),
        (
            "SELECT (SELECT count(*) FROM u) FROM t GROUP BY 1",
            Expect::Params(&[("count", "bigint")], &[]),
        ),
        (
            "SELECT zz IN (SELECT yy)",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        (
            "SELECT zz = ANY (SELECT 1) = ANY (SELECT yy)",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        (
            "INSERT INTO t(a, c) VALUES (true, zz)",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "INSERT INTO t(a, c) VALUES (1, 2, zz)",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "UPDATE t SET a = true, c = zz",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "UPDATE t SET zz = 1, c = yy",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        (
            "UPDATE t SET a = 1, a = true, c = true",
            Expect::Err(
                "42804",
                "column \"a\" is of type integer but expression is of type boolean",
                "",
                "You will need to rewrite or cast the expression.",
            ),
        ),
        (
            "UPDATE t SET zz = 1 WHERE yy = 1",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        (
            "UPDATE t SET a = zz RETURNING yy",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        // Clauses over parentheses and in them are one query's (item 9, verdict
        // C-2n). 17.11: `~/.cache/nv3-review/C-2n-impl/rw1/pg/out/v1.out`.
        (
            "(SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL)) OFFSET $1",
            Expect::Params(&[("?column?", "integer")], &[20]),
        ),
        (
            "((SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL))) OFFSET $1",
            Expect::Params(&[("?column?", "integer")], &[20]),
        ),
        (
            "((SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL)) ORDER BY 1) OFFSET $1",
            Expect::Params(&[("?column?", "integer")], &[20]),
        ),
        (
            "(SELECT a FROM t UNION SELECT a FROM u LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL)) OFFSET $1",
            Expect::Params(&[("a", "integer")], &[20]),
        ),
        (
            "(VALUES (1), (2) LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL)) OFFSET $1",
            Expect::Params(&[("column1", "integer")], &[20]),
        ),
        (
            "SELECT 1 FROM ((SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL)) OFFSET $1) s",
            Expect::Params(&[("?column?", "integer")], &[20]),
        ),
        (
            "SELECT 1 IN ((SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL)) OFFSET $1)",
            Expect::Params(&[("?column?", "boolean")], &[20]),
        ),
        (
            "INSERT INTO t(a) (SELECT 1 LIMIT (SELECT count(*) FROM u WHERE $1 IS NULL)) OFFSET $1",
            Expect::Params(&[], &[20]),
        ),
        (
            "(SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE a = $1)) OFFSET $1",
            Expect::Params(&[("?column?", "integer")], &[20]),
        ),
        (
            "(SELECT 1 FROM t LIMIT (SELECT count(*) FROM u WHERE $1 = 1::int8)) OFFSET (SELECT count(*) FROM u WHERE $1 IS NULL)",
            untyped(1),
        ),
        (
            "(SELECT 1 FROM t LIMIT zz) OFFSET yy",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        (
            "((SELECT a FROM t ORDER BY $1 FETCH FIRST $1 ROWS ONLY)) OFFSET yy",
            Expect::Err("42703", "column \"yy\" does not exist", "", ""),
        ),
        (
            "(SELECT 1 FROM t FOR UPDATE OF nope) LIMIT zz",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "(SELECT 1 FROM t FOR UPDATE OF nope) OFFSET zz",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "(SELECT a FROM t GROUP BY a FOR UPDATE) LIMIT zz",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "(VALUES (1) FOR UPDATE) LIMIT zz",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "((SELECT 1 FROM t FOR UPDATE OF nope) FOR SHARE OF nada) LIMIT 1",
            Expect::Err(
                "42P01",
                "relation \"nope\" in FOR UPDATE clause not found in FROM clause",
                "",
                "",
            ),
        ),
        (
            "SELECT 1 UNION ALL ((SELECT 1 FROM t FOR UPDATE) FOR SHARE)",
            Expect::Err(
                "0A000",
                "FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT",
                "",
                "",
            ),
        ),
        (
            "SELECT (SELECT max(t.a) FROM u), t.b FROM t",
            Expect::Err(
                "42803",
                "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
    ];
    assert_eq!(rows.len(), 57);
    for (sql, expected) in rows {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
}
