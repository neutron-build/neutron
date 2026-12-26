//! I-BIND-RESOLVE in double form (card C-2a; docs/C-2-binder.md §3.5): the
//! doc's `statement` → outcome pairs over the whole candidate rows, the
//! polymorphic, VARIADIC and defaulted rows kept in the double and dropped by
//! the collection. The two `PREPARE` pairs are checked by binding the
//! statement each prepares.

mod support;

use support::{DEFAULT_PATH, Expect, MemCatalog, run};

const NO_OPERATOR: &str = "No operator matches the given name and argument types. You might need to add explicit type casts.";
const NO_FUNCTION: &str = "No function matches the given name and argument types. You might need to add explicit type casts.";
const AMBIGUOUS_OPERATOR: &str =
    "Could not choose a best candidate operator. You might need to add explicit type casts.";
const AMBIGUOUS_FUNCTION: &str =
    "Could not choose a best candidate function. You might need to add explicit type casts.";

/// `t_bind_resolve`: every pair of §3.5.
#[test]
fn t_bind_resolve() {
    let c = MemCatalog::new();
    let cases: Vec<(String, Expect)> = [
        ("SELECT 1 + 1.5", Expect::Outputs(&[("?column?", "numeric")])),
        ("SELECT 1 + '1'", Expect::Outputs(&[("?column?", "integer")])),
        ("SELECT int2 '1' + int4 '1'", Expect::Outputs(&[("?column?", "integer")])),
        ("SELECT round(1)", Expect::Outputs(&[("round", "double precision")])),
        ("SELECT abs(-1::int2)", Expect::Outputs(&[("abs", "smallint")])),
        ("SELECT 1.5::float4 + 1", Expect::Outputs(&[("?column?", "double precision")])),
        ("SELECT 1::int8 = 1::int4", Expect::Outputs(&[("?column?", "boolean")])),
        ("SELECT 'a' || 'b'", Expect::Outputs(&[("?column?", "text")])),
        ("SELECT 'a'::text || 'b'::varchar", Expect::Outputs(&[("?column?", "text")])),
        ("SELECT now() - '1 day'::interval", Expect::Outputs(&[("?column?", "timestamp with time zone")])),
        ("SELECT now() - '1 day'", Expect::Err("22007", "invalid input syntax for type timestamp with time zone: \"1 day\"", "", "")),
        ("SELECT 1 || 2", Expect::Err("42883", "operator does not exist: integer || integer", "", NO_OPERATOR)),
        ("SELECT * FROM t WHERE b = 1", Expect::Err("42883", "operator does not exist: text = integer", "", NO_OPERATOR)),
        ("SELECT 1::int4 = true", Expect::Err("42883", "operator does not exist: integer = boolean", "", NO_OPERATOR)),
        ("SELECT length(1)", Expect::Err("42883", "function length(integer) does not exist", "", NO_FUNCTION)),
        ("SELECT nosuchfunc(1)", Expect::Err("42883", "function nosuchfunc(integer) does not exist", "", NO_FUNCTION)),
        ("SELECT sum(b) FROM t", Expect::Err("42883", "function sum(text) does not exist", "", NO_FUNCTION)),
        ("SELECT '1' + '1'", Expect::Err("42725", "operator is not unique: unknown + unknown", "", AMBIGUOUS_OPERATOR)),
        ("SELECT -'1'", Expect::Err("42725", "operator is not unique: - unknown", "", AMBIGUOUS_OPERATOR)),
        ("SELECT ff(1)", Expect::Err("42725", "function ff(integer) is not unique", "", AMBIGUOUS_FUNCTION)),
        ("SELECT gg(1, 1)", Expect::Err("42725", "function gg(integer, integer) is not unique", "", AMBIGUOUS_FUNCTION)),
        ("SELECT avg(a), sum(a), sum(c), count(a), max(b) FROM t", Expect::Outputs(&[("avg", "numeric"), ("sum", "bigint"), ("sum", "numeric"), ("count", "bigint"), ("max", "text")])),
        ("SELECT count(a), count(*), count('x') FROM t", Expect::Outputs(&[("count", "bigint"), ("count", "bigint"), ("count", "bigint")])),
        ("SELECT int4('5'), text(1)", Expect::Outputs(&[("int4", "integer"), ("text", "text")])),
        // §3.5's step 3 by a quoted or a qualified name, and with no function
        // of the name at all (PG 17.11, observed; the rework's R8): the cast
        // is tried once the exact match has failed, by a name of one, two or
        // three parts, where §2.2 says it points.
        ("SELECT \"varchar\"('x'), \"varchar\"(1), \"numeric\"(3.5)", Expect::Outputs(&[("varchar", "character varying"), ("varchar", "character varying"), ("numeric", "numeric")])),
        ("SELECT pg_catalog.int4(1), pg_catalog.int4('1'), pg_catalog.int8('1'), pg_catalog.text('x'), pg_catalog.date('2024-01-01')", Expect::Outputs(&[("int4", "integer"), ("int4", "integer"), ("int8", "bigint"), ("text", "text"), ("date", "date")])),
        ("SELECT \"uuid\"('00000000-0000-0000-0000-000000000000')", Expect::Outputs(&[("uuid", "uuid")])),
        ("SELECT public.int4(1)", Expect::Err("42883", "function public.int4(integer) does not exist", "", NO_FUNCTION)),
        ("SELECT public.text(1)", Expect::Err("42883", "function public.text(integer) does not exist", "", NO_FUNCTION)),
        // A NULL without a type is a literal and so a cast; a typed constant is none (PG 17.11).
        ("SELECT int4(NULL), bool(NULL)", Expect::Outputs(&[("int4", "integer"), ("bool", "boolean")])),
        ("SELECT int2(true)", Expect::Err("42883", "function int2(boolean) does not exist", "", NO_FUNCTION)),
        ("SELECT float8(true)", Expect::Err("42883", "function float8(boolean) does not exist", "", NO_FUNCTION)),
        ("SELECT pg_catalog.int4(1, 2)", Expect::Err("42883", "function pg_catalog.int4(integer, integer) does not exist", "", NO_FUNCTION)),
        // A type outside §3.1 is refused as a function-style cast as by `::`.
        ("SELECT \"bpchar\"('x')", Expect::Err("0A000", "not supported yet: type character", "", "")),
        ("SELECT text(b = 'x'), float8(a) FROM t", Expect::Outputs(&[("text", "text"), ("float8", "double precision")])),
        ("SELECT text($1)", Expect::Params(&[("text", "text")], &[25])),
        ("SELECT int4($1)", Expect::Err("42725", "function int4(unknown) is not unique", "", AMBIGUOUS_FUNCTION)),
        ("SELECT '1' || 2", Expect::Err("42883", "operator does not exist: unknown || integer", "", NO_OPERATOR)),
        ("SELECT array_length(ARRAY[1], 1)", Expect::Err("0A000", "not supported yet: polymorphic, variadic or defaulted parameters in array_length(integer[], integer)", "", "")),
        // The zero-argument `count()` (2803 in the fixture) is reached by `count(*)`.
        ("SELECT count(*) FROM t", Expect::Outputs(&[("count", "bigint")])),
        // §3.5, draft 4 (card C-2k): §3.1's spellings that PG17 lists with catcode C,
        // written unquoted and unqualified in function position, are no call in its
        // grammar: 42601 before §3.5's steps. The doc's pair, with the message.
        ("SELECT varchar('x')", Expect::Err("42601", "syntax error at or near \"'x'\"", "", "")),
        // The same word written in upper case, which §2.1 folds: 42601 with the same message
        // (verdict C-2k, row 8; PG 17.11, observed; the gate's O15).
        ("SELECT VARCHAR('x')", Expect::Err("42601", "syntax error at or near \"'x'\"", "", "")),
    ]
    .into_iter()
    .map(|(s, e)| (s.to_string(), e))
    .collect();
    for (sql, expected) in &cases {
        run(&c, "postgres", DEFAULT_PATH, sql, *expected);
    }
    assert!(cases.len() >= 29, "{} cases", cases.len());
    // §3.5, draft 4 (card C-2k): the other thirteen statements of the type-keyword
    // sentence. PG17's message names the token at which its grammar stops, which
    // these pairs do not check (card C-2k, T-5): the SQLSTATE alone. A quoted or a
    // qualified name is a call, and `int4` and `text` are no keyword of the list:
    // the rows above and `SELECT int4('5'), text(1)` are their controls.
    for sql in [
        "SELECT varchar(1)",
        "SELECT numeric(1)",
        "SELECT integer('1')",
        "SELECT int('1')",
        "SELECT bigint('1')",
        "SELECT smallint('1')",
        "SELECT real('1')",
        "SELECT float('1')",
        "SELECT boolean('t')",
        "SELECT decimal('1')",
        "SELECT interval('1 day')",
        "SELECT time('10:00')",
        "SELECT timestamp('2020-01-01')",
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect_err(sql);
        assert_eq!(support::parts(&error).0, "42601", "{sql}");
    }
    // Every operator call records its implementing function, by id and name.
    let s = support::bind(&c, "postgres", DEFAULT_PATH, "SELECT 1 + '1'").unwrap();
    let mut ops = Vec::new();
    s.for_each_expr(&mut |e| {
        if let nucleus_sql::Head::Op(op) = &e.head {
            ops.push((op.operator.clone(), op.function.name.clone(), op.id.0));
        }
    });
    assert_eq!(ops, vec![("+".to_owned(), "int4pl".to_owned(), 551)]);
    let s = support::bind(&c, "postgres", DEFAULT_PATH, "SELECT a::int8 FROM t").unwrap();
    let mut casts = Vec::new();
    s.for_each_expr(&mut |e| {
        if let nucleus_sql::Head::Cast(cast) = &e.head {
            casts.push((
                cast.method.clone(),
                cast.function.as_ref().map(|f| f.name.clone()),
            ));
        }
    });
    assert_eq!(
        casts,
        vec![(nucleus_sql::CastMethod::Function, Some("int8".to_owned()))]
    );
}

/// `t_resolve_unknown_right`: an unknown argument that is not the first (card
/// C-2o, D-6; PG 17.11, observed): §3.5's step e keeps each category with its
/// position, and a position of several categories goes on to step f.
#[test]
fn t_resolve_unknown_right() {
    let c = MemCatalog::new();
    const BOOLEAN: &[(&str, &str)] = &[("?column?", "boolean")];
    const JSONB: &[(&str, &str)] = &[("?column?", "jsonb")];
    const TIME: &[(&str, &str)] = &[("?column?", "time without time zone")];
    const DATE_PLUS: Expect = Expect::Err(
        "42725",
        "operator is not unique: date + unknown",
        "",
        AMBIGUOUS_OPERATOR,
    );
    let cases: &[(&str, Expect)] = &[
        ("SELECT v >= 'a' FROM tv", Expect::Params(BOOLEAN, &[])),
        ("SELECT v <= 'a' FROM tv", Expect::Params(BOOLEAN, &[])),
        (
            "SELECT v BETWEEN 'a' AND 'b' FROM tv",
            Expect::Params(BOOLEAN, &[]),
        ),
        ("SELECT v >= NULL FROM tv", Expect::Params(BOOLEAN, &[])),
        ("SELECT v >= $1 FROM tv", Expect::Params(BOOLEAN, &[25])),
        // An unknown first argument, whose place in the list is its position.
        ("SELECT 'a' >= v FROM tv", Expect::Params(BOOLEAN, &[])),
        (
            "SELECT v NOT BETWEEN 'a' AND 'b' FROM tv",
            Expect::Params(BOOLEAN, &[]),
        ),
        ("SELECT NULL::jsonb - 'a'", Expect::Params(JSONB, &[])),
        ("SELECT NULL::jsonb -> 'a'", Expect::Params(JSONB, &[])),
        ("SELECT NULL::jsonb - $1", Expect::Params(JSONB, &[25])),
        ("SELECT NULL::jsonb -> $1", Expect::Params(JSONB, &[25])),
        // Several categories and none is string: step f finds the one operator
        // that takes the known argument's type on both sides.
        ("SELECT time '10:00' + '1'", Expect::Params(TIME, &[])),
        ("SELECT '1' + time '10:00'", Expect::Params(TIME, &[])),
        ("SELECT time '10:00' + NULL", Expect::Params(TIME, &[])),
        ("SELECT time '10:00' + $1", Expect::Params(TIME, &[1186])),
        ("SELECT date '2020-01-01' + '1'", DATE_PLUS),
        ("SELECT date '2020-01-01' + $1", DATE_PLUS),
    ];
    assert_eq!(cases.len(), 17);
    for (sql, expected) in cases {
        run(&c, "postgres", DEFAULT_PATH, sql, *expected);
    }
}
