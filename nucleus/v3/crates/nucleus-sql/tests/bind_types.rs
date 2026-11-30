//! I-BIND-TYPES in double form (card C-2a; docs/C-2-binder.md §3.1 to §3.4,
//! §3.7 and §3.8): a table of the doc's `statement` → outcome pairs, each
//! run as `postgres` with the default path. §3.4's length coercions are
//! checked as their node (function, target typmod as PG17 encodes it,
//! explicit flag); the three `PREPARE` statements are checked by binding the
//! statement each prepares, since preparing is binding. Their values are not
//! this card's (doc §7).

mod support;

use nucleus_sql::{Head, SetExpr};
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
        // element type's: `1::boolean` is `bool` and `1::integer[]` is `int4`.
        ("SELECT 1::boolean, 1::bool", Expect::Outputs(&[("bool", "boolean"), ("bool", "boolean")])),
        ("SELECT 1::smallint, 1::int2, 1::integer, 1::int, 1::int4, 1::bigint, 1::int8", Expect::Outputs(&[("int2", "smallint"), ("int2", "smallint"), ("int4", "integer"), ("int4", "integer"), ("int4", "integer"), ("int8", "bigint"), ("int8", "bigint")])),
        ("SELECT 1::real, 1::float4, 1::float(1), 1::float(24)", Expect::Outputs(&[("float4", "real"), ("float4", "real"), ("float4", "real"), ("float4", "real")])),
        ("SELECT 1::double precision, 1::float8, 1::float, 1::float(25), 1::float(53)", Expect::Outputs(&[("float8", "double precision"), ("float8", "double precision"), ("float8", "double precision"), ("float8", "double precision"), ("float8", "double precision")])),
        ("SELECT 1::numeric, 1::decimal, 1::numeric(5), 1::numeric(5,2), 1::varchar(3)", Expect::Outputs(&[("numeric", "numeric"), ("numeric", "numeric"), ("numeric", "numeric(5)"), ("numeric", "numeric(5,2)"), ("varchar", "character varying(3)")])),
        ("SELECT 1::text, 1::character varying, 1::varchar", Expect::Outputs(&[("text", T), ("varchar", "character varying"), ("varchar", "character varying")])),
        ("SELECT 'x'::bytea, '2024-01-01'::date, '00:00:00'::time, '00:00:00'::time without time zone", Expect::Outputs(&[("bytea", "bytea"), ("date", "date"), ("time", "time without time zone"), ("time", "time without time zone")])),
        ("SELECT '2024-01-01'::timestamp, '2024-01-01'::timestamp without time zone, '2024-01-01'::timestamptz, '2024-01-01'::timestamp with time zone", Expect::Outputs(&[("timestamp", "timestamp without time zone"), ("timestamp", "timestamp without time zone"), ("timestamptz", "timestamp with time zone"), ("timestamptz", "timestamp with time zone")])),
        ("SELECT '2024-01-01'::timestamp(3) without time zone, '2024-01-01'::timestamp(3) with time zone, '00:00:00'::time(3) without time zone", Expect::Outputs(&[("timestamp", "timestamp(3) without time zone"), ("timestamptz", "timestamp(3) with time zone"), ("time", "time(3) without time zone")])),
        ("SELECT '1 day'::interval, '00000000-0000-0000-0000-000000000000'::uuid, '1'::jsonb", Expect::Outputs(&[("interval", "interval"), ("uuid", "uuid"), ("jsonb", "jsonb")])),
        ("SELECT 1::integer[], 1::int4[], 1::integer ARRAY, 'ab'::varchar(3)[], 'ab'::text[]", Expect::Outputs(&[("int4", "integer[]"), ("int4", "integer[]"), ("int4", "integer[]"), ("varchar", "character varying[]"), ("text", "text[]")])),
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
