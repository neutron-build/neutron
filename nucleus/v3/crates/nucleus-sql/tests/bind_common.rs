//! I-BIND-COMMON in double form (card C-2a; docs/C-2-binder.md §3.6): the
//! doc's `statement` → outcome pairs for UNION, INTERSECT and EXCEPT, CASE,
//! COALESCE, GREATEST, LEAST, VALUES and `ARRAY[…]`.
//!
//! Card C-2f (QUEUE row C-2e-F1; verdict C-2e's T-4): a common type's typmod
//! is the one every input shares as coerced, an unknown input counting as
//! none, and a VALUES column's is read over every row; the output types of
//! 17.11's `C-2f-card/pg/c2f2.out` (y04 to y16) and T-4's literal forms
//! (`g2e4.out` Q3 to Q5).

mod support;

use nucleus_sql::{Head, SetExpr};
use support::{DEFAULT_PATH, Expect, MemCatalog, bind, run};

/// `t_bind_common`: every pair of §3.6.
#[test]
fn t_bind_common() {
    let c = MemCatalog::new();
    let cases: Vec<(String, Expect)> = [
        (
            "SELECT 1 UNION SELECT true",
            Expect::Err(
                "42804",
                "UNION types integer and boolean cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT 1 INTERSECT SELECT true",
            Expect::Err(
                "42804",
                "INTERSECT types integer and boolean cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT 1 EXCEPT SELECT true",
            Expect::Err(
                "42804",
                "EXCEPT types integer and boolean cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT COALESCE(1, true)",
            Expect::Err(
                "42804",
                "COALESCE types integer and boolean cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT GREATEST(1, true)",
            Expect::Err(
                "42804",
                "GREATEST types integer and boolean cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT LEAST(1, true)",
            Expect::Err(
                "42804",
                "LEAST types integer and boolean cannot be matched",
                "",
                "",
            ),
        ),
        (
            "VALUES (1), (true)",
            Expect::Err(
                "42804",
                "VALUES types integer and boolean cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT ARRAY[1, true]",
            Expect::Err(
                "42804",
                "ARRAY types integer and boolean cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT CASE WHEN true THEN 1 ELSE true END",
            Expect::Err(
                "42804",
                "CASE types boolean and integer cannot be matched",
                "",
                "",
            ),
        ),
        // The candidate that the inputs before made: an integer, though ELSE comes first.
        (
            "SELECT CASE 1 WHEN 1 THEN 1 WHEN 2 THEN 'a'::text ELSE 2::smallint END",
            Expect::Err(
                "42804",
                "CASE types integer and text cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT 1 UNION SELECT 'a'",
            Expect::Err(
                "22P02",
                "invalid input syntax for type integer: \"a\"",
                "",
                "",
            ),
        ),
        (
            "SELECT COALESCE(1, 'a')",
            Expect::Err(
                "22P02",
                "invalid input syntax for type integer: \"a\"",
                "",
                "",
            ),
        ),
        (
            "SELECT CASE WHEN true THEN 1 ELSE 'x' END",
            Expect::Err(
                "22P02",
                "invalid input syntax for type integer: \"x\"",
                "",
                "",
            ),
        ),
        (
            "SELECT ARRAY[1, 'a']",
            Expect::Err(
                "22P02",
                "invalid input syntax for type integer: \"a\"",
                "",
                "",
            ),
        ),
        (
            "SELECT 1 FROM t WHERE a = ANY(ARRAY[1, 'x'])",
            Expect::Err(
                "22P02",
                "invalid input syntax for type integer: \"x\"",
                "",
                "",
            ),
        ),
        (
            "SELECT 1 UNION SELECT 2.5",
            Expect::Outputs(&[("?column?", "numeric")]),
        ),
        (
            "SELECT 'a' UNION SELECT 'b'",
            Expect::Outputs(&[("?column?", "text")]),
        ),
        (
            "SELECT NULL UNION SELECT NULL",
            Expect::Outputs(&[("?column?", "text")]),
        ),
        (
            "SELECT 1::int2 UNION SELECT 1::int8",
            Expect::Outputs(&[("int2", "bigint")]),
        ),
        (
            "SELECT 1 UNION SELECT 1.5::float4",
            Expect::Outputs(&[("?column?", "real")]),
        ),
        (
            "SELECT 'a'::varchar UNION SELECT 'b'::text",
            Expect::Outputs(&[("varchar", "character varying")]),
        ),
        (
            "SELECT 'a'::text UNION SELECT 'b'::varchar",
            Expect::Outputs(&[("text", "text")]),
        ),
        (
            "SELECT CASE WHEN true THEN 'a'::varchar ELSE 'b'::text END",
            Expect::Outputs(&[("case", "text")]),
        ),
        (
            "SELECT CASE WHEN true THEN 1 ELSE 2.5 END",
            Expect::Outputs(&[("case", "numeric")]),
        ),
        (
            "SELECT COALESCE(1, 2::int8)",
            Expect::Outputs(&[("coalesce", "bigint")]),
        ),
        (
            "SELECT COALESCE(NULL, NULL)",
            Expect::Outputs(&[("coalesce", "text")]),
        ),
        (
            "SELECT coalesce(1::int2, 1::int4, 1.5)",
            Expect::Outputs(&[("coalesce", "numeric")]),
        ),
        (
            "SELECT greatest(1, 2.5)",
            Expect::Outputs(&[("greatest", "numeric")]),
        ),
        (
            "VALUES (1), (2.5), (NULL)",
            Expect::Outputs(&[("column1", "numeric")]),
        ),
        (
            "SELECT ARRAY[1, 2.5]",
            Expect::Outputs(&[("array", "numeric[]")]),
        ),
        ("SELECT ARRAY['a']", Expect::Outputs(&[("array", "text[]")])),
        (
            "SELECT 1 UNION SELECT 1, 2",
            Expect::Err(
                "42601",
                "each UNION query must have the same number of columns",
                "",
                "",
            ),
        ),
        (
            "SELECT nullif(1, 2.5)",
            Expect::Outputs(&[("nullif", "numeric")]),
        ),
        // Card C-2f, follow-up C-2e-F1 (b) and T-4 (17.11, the output typmods
        // y04 to y17 of `C-2f-card/pg/c2f2.out`): a common type's typmod is
        // the one every input shares as coerced, an unknown input or one of
        // another type counting as none (D-2), a CASE's implicit `ELSE NULL`
        // being an unknown input (D-3), and a VALUES column's typmod is read
        // over every row (D-4). At the base each of y04 to y08, y10 and y16
        // was `character varying(3)` or `numeric(5,2)`, and y13 kept the
        // timestamp's typmod.
        (
            "SELECT CASE WHEN i > 0 THEN v END AS x FROM tv",
            Expect::Outputs(&[("x", "character varying")]),
        ),
        (
            "SELECT CASE WHEN i > 0 THEN v ELSE 'abcdef' END AS x FROM tv",
            Expect::Outputs(&[("x", "character varying")]),
        ),
        (
            "SELECT COALESCE(v, 'abcdef') AS x FROM tv",
            Expect::Outputs(&[("x", "character varying")]),
        ),
        (
            "SELECT GREATEST(v, NULL) AS x FROM tv",
            Expect::Outputs(&[("x", "character varying")]),
        ),
        (
            "SELECT v AS x FROM tv UNION SELECT NULL",
            Expect::Outputs(&[("x", "character varying")]),
        ),
        (
            "SELECT v AS x FROM tv UNION SELECT v FROM tv",
            Expect::Outputs(&[("x", "character varying(3)")]),
        ),
        (
            "SELECT column1 AS x FROM (VALUES ((SELECT v FROM tv LIMIT 1)), (NULL)) s",
            Expect::Outputs(&[("x", "character varying")]),
        ),
        (
            "SELECT column1 AS x FROM (VALUES (NULL), ((SELECT v FROM tv LIMIT 1))) s",
            Expect::Outputs(&[("x", "character varying")]),
        ),
        (
            "SELECT column1 AS x FROM (VALUES ((SELECT v FROM tv LIMIT 1)), ((SELECT v FROM tv LIMIT 1))) s",
            Expect::Outputs(&[("x", "character varying(3)")]),
        ),
        (
            "SELECT CASE WHEN i > 0 THEN '2020-01-01'::timestamp(3) ELSE '2020-01-01'::timestamptz(3) END AS x FROM tv",
            Expect::Outputs(&[("x", "timestamp with time zone")]),
        ),
        (
            "SELECT CASE WHEN i > 0 THEN n ELSE i END AS x FROM tv",
            Expect::Outputs(&[("x", "numeric")]),
        ),
        (
            "SELECT n AS x FROM tv UNION SELECT NULL",
            Expect::Outputs(&[("x", "numeric")]),
        ),
        // T-4's literal forms (verdict C-2e's T-4; 17.11 returns `abcdef`,
        // the C-2e gate's `g2e4.out` Q3 to Q5): the unknown literal is
        // coerced with no typmod, so no length node is built and the output
        // is `character varying`. At the base each was `character varying(3)`
        // with a node that fails at evaluation.
        (
            "SELECT COALESCE(NULL::varchar(3), 'abcdef')",
            Expect::Outputs(&[("coalesce", "character varying")]),
        ),
        (
            "SELECT CASE WHEN false THEN 'a'::varchar(3) ELSE 'abcdef' END",
            Expect::Outputs(&[("case", "character varying")]),
        ),
        (
            "SELECT 'a'::varchar(3) UNION ALL SELECT 'abcdef'",
            Expect::Outputs(&[("varchar", "character varying")]),
        ),
    ]
    .into_iter()
    .map(|(s, e)| (s.to_string(), e))
    .collect();
    for (sql, expected) in &cases {
        run(&c, "postgres", DEFAULT_PATH, sql, *expected);
    }
    assert!(cases.len() >= 21, "{} cases", cases.len());
    // CASE takes its ELSE first: the two inputs of its 42804 are in that order.
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT CASE WHEN true THEN 'a'::varchar ELSE true END",
        Expect::Err(
            "42804",
            "CASE types boolean and character varying cannot be matched",
            "",
            "",
        ),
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

/// 42883: an operator that does not exist, with its HINT.
fn no_operator(message: &'static str) -> Expect {
    Expect::Err(
        "42883",
        message,
        "",
        "No operator matches the given name and argument types. You might need to add explicit type casts.",
    )
}

/// `t_unknown_output` (card C-2n, D-5; verdict C-2i, follow-up C-2i-F5): where
/// an output left unknown becomes text: at its query's end, or earlier where a
/// sort or group key, DISTINCT or a VALUES list reads it; never in an INSERT's
/// source, whose column gives it its type. 17.11:
/// `~/.cache/nv3-review/C-2n-probes/out/q7.out`.
#[test]
fn t_unknown_output() {
    let c = MemCatalog::new();
    let rows = [
        (
            "SELECT a FROM t ORDER BY $1",
            Expect::Params(&[("a", "integer")], &[25]),
        ),
        (
            "SELECT count(*) FROM t GROUP BY $1",
            Expect::Params(&[("count", "bigint")], &[25]),
        ),
        (
            "SELECT a FROM t GROUP BY a, $1, $1 = a",
            no_operator("operator does not exist: text = integer"),
        ),
        (
            "SELECT $1 FROM t GROUP BY $1 UNION SELECT 1",
            Expect::Err(
                "42804",
                "UNION types text and integer cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT count(DISTINCT $1) FROM t",
            Expect::Params(&[("count", "bigint")], &[25]),
        ),
        (
            "SELECT count(DISTINCT $1), max(a + $1) FROM t",
            no_operator("operator does not exist: integer + text"),
        ),
        (
            "VALUES (1) ORDER BY $1",
            Expect::Params(&[("column1", "integer")], &[25]),
        ),
        (
            "SELECT DISTINCT $1 FROM t WHERE a = $1 ORDER BY $1",
            Expect::Err(
                "42P10",
                "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
                "",
                "",
            ),
        ),
        (
            "SELECT DISTINCT $1 UNION SELECT a FROM t",
            Expect::Err(
                "42804",
                "UNION types text and integer cannot be matched",
                "",
                "",
            ),
        ),
        (
            "VALUES ($1) UNION SELECT a FROM t",
            Expect::Err(
                "42804",
                "UNION types text and integer cannot be matched",
                "",
                "",
            ),
        ),
        (
            "(SELECT $1 LIMIT 1) UNION SELECT a FROM t",
            Expect::Params(&[("?column?", "integer")], &[23]),
        ),
        (
            "(SELECT $1 FROM t ORDER BY 1) UNION SELECT a FROM t",
            Expect::Err(
                "42804",
                "UNION types text and integer cannot be matched",
                "",
                "",
            ),
        ),
        (
            "SELECT '1' FROM t GROUP BY 1 UNION SELECT 2",
            Expect::Err(
                "42804",
                "UNION types text and integer cannot be matched",
                "",
                "",
            ),
        ),
        (
            "INSERT INTO t(a, c) SELECT $1, $2",
            Expect::Params(&[], &[23, 20]),
        ),
        ("INSERT INTO t(a) SELECT '7'", Expect::Params(&[], &[])),
        ("INSERT INTO t(a) SELECT NULL", Expect::Params(&[], &[])),
        ("INSERT INTO t(a) (SELECT $1)", Expect::Params(&[], &[23])),
        (
            "INSERT INTO t(a) SELECT $1 FROM t WHERE a = $1",
            Expect::Params(&[], &[23]),
        ),
        (
            "INSERT INTO t(a) SELECT DISTINCT $1 FROM t",
            Expect::Err(
                "42804",
                "column \"a\" is of type integer but expression is of type text",
                "",
                "You will need to rewrite or cast the expression.",
            ),
        ),
        (
            "INSERT INTO t(a) VALUES ($1) LIMIT 1",
            Expect::Err(
                "42804",
                "column \"a\" is of type integer but expression is of type text",
                "",
                "You will need to rewrite or cast the expression.",
            ),
        ),
        (
            "INSERT INTO t(c) SELECT $1 LIMIT $1",
            Expect::Params(&[], &[20]),
        ),
        (
            "INSERT INTO t(a) SELECT $1 UNION SELECT $1",
            Expect::Err(
                "42804",
                "column \"a\" is of type integer but expression is of type text",
                "",
                "You will need to rewrite or cast the expression.",
            ),
        ),
        // A column of VALUES is coerced before the next is typed (verdict C-2n, G23).
        (
            "VALUES ($1, $2), ($2, $1), (1::int8, 'a'::text)",
            Expect::Err(
                "42P08",
                "inconsistent types deduced for parameter $2",
                "bigint versus text",
                "",
            ),
        ),
    ];
    assert_eq!(rows.len(), 23);
    for (sql, expected) in rows {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // The source's output has the target column's type (verdict C-2n, G05).
    let sql = "INSERT INTO t(a) (SELECT $1)";
    let s = bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
    let types: Vec<u32> = s
        .query
        .as_ref()
        .unwrap()
        .outputs
        .iter()
        .map(|output| output.r#type.oid)
        .collect();
    assert_eq!(types, [23], "{sql}");
}

/// `t_in_list_common` (card C-2n, D-6; verdict C-2m, follow-up C-2m-F5): two or
/// more elements of an IN list that hold no column of the level take one type
/// with the operand and are compared first. 17.11:
/// `~/.cache/nv3-review/C-2n-probes/out/q7.out`.
#[test]
fn t_in_list_common() {
    let c = MemCatalog::new();
    let rows = [
        (
            "SELECT $1 IN (1, 2.5)",
            Expect::Params(&[("?column?", "boolean")], &[1700]),
        ),
        (
            "SELECT $1 IN ($2, 1)",
            Expect::Params(&[("?column?", "boolean")], &[23, 23]),
        ),
        (
            "SELECT $1 IN (1, c) FROM t",
            inconsistent("integer versus bigint"),
        ),
        (
            "SELECT ('3' IN (1, c)) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[]),
        ),
        (
            "SELECT ('3' IN (1, 2, c)) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[]),
        ),
        (
            "SELECT NULL IN (NULL, 1)",
            Expect::Params(&[("?column?", "boolean")], &[]),
        ),
        (
            "SELECT a IN ($1, 2.5) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[1700]),
        ),
        (
            "SELECT a IN (c, $1, 2.5) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[1700]),
        ),
        (
            "SELECT v IN ($1, $2) FROM tv",
            Expect::Params(&[("?column?", "boolean")], &[1043, 1043]),
        ),
        (
            "SELECT '7.5' IN (1, 2.5)",
            Expect::Params(&[("?column?", "boolean")], &[]),
        ),
        (
            "SELECT a IN (1, '2.5', 2.5) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[]),
        ),
        (
            "SELECT $1 IN (1, 2, c) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[23]),
        ),
        (
            "SELECT $1 IN (a, 1, 2.5) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[1700]),
        ),
        (
            "SELECT (SELECT $1 IN (t.a, t.c) FROM u) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[20]),
        ),
        (
            "SELECT a IN (1, true) FROM t",
            no_operator("operator does not exist: integer = boolean"),
        ),
        (
            "SELECT a IN ((SELECT x FROM (SELECT t.a AS x) q), 2.5, $1) FROM t",
            Expect::Params(&[("?column?", "boolean")], &[1700]),
        ),
        // Verdict C-2n, mutants G01, G02 and G24.
        (
            "SELECT 1 FROM t JOIN u ON $1 IN (t.a, u.a, 2.5)",
            inconsistent("integer versus numeric"),
        ),
        (
            "SELECT $1 IN ((SELECT x FROM (SELECT t.a AS x) q), 1::int8) FROM t",
            inconsistent("integer versus bigint"),
        ),
        (
            "SELECT $1 IN ($1 + 1, 2.5)",
            inconsistent("integer versus numeric"),
        ),
    ];
    assert_eq!(rows.len(), 19);
    for (sql, expected) in rows {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // The elements of the common type are one array, compared first, then the column
    // (card C-2u, D-2).
    let s = bind(&c, "postgres", DEFAULT_PATH, "SELECT a IN (c, 1, 2) FROM t").unwrap();
    let SetExpr::Select(select) = &s.query.as_ref().unwrap().body else {
        panic!("not one SELECT");
    };
    let or = &select.select_list[0].expr;
    assert_eq!(or.head, Head::Or);
    let right: Vec<String> = or
        .args
        .iter()
        .flat_map(|comparison| match &comparison.args[1].head {
            Head::Array => comparison.args[1].args.iter().collect(),
            _ => vec![&comparison.args[1]],
        })
        .map(|element| match &element.head {
            Head::Const { text: Some(text) } => text.clone(),
            Head::Column { name, .. } => name.clone(),
            other => panic!("an unexpected right operand: {other:?}"),
        })
        .collect();
    assert_eq!(right, ["1", "2", "c"]);
    assert_eq!(or.args.len(), 2);
}

/// `t_case_operand` (card C-2n, D-7; verdict C-2m, follow-up C-2m-F5): a simple
/// CASE's operand and WHENs take no common type: an unknown operand is text, and
/// each WHEN is its own `=`, resolved before its result is bound. 17.11:
/// `~/.cache/nv3-review/C-2n-probes/out/q7.out`.
#[test]
fn t_case_operand() {
    let c = MemCatalog::new();
    let rows = [
        (
            "SELECT CASE $1 WHEN 1 THEN 1 END",
            no_operator("operator does not exist: text = integer"),
        ),
        (
            "SELECT CASE '7' WHEN 1 THEN 1 END",
            no_operator("operator does not exist: text = integer"),
        ),
        (
            "SELECT CASE a = $1 WHEN $1 THEN 1 END FROM t",
            no_operator("operator does not exist: boolean = integer"),
        ),
        (
            "SELECT CASE (a + $1) WHEN 1.5 THEN 1 WHEN $1 THEN 2 END FROM t",
            Expect::Params(&[("case", "integer")], &[23]),
        ),
        (
            "SELECT CASE (SELECT count(*) FROM u WHERE a = $1) WHEN $1 THEN 1 END",
            Expect::Params(&[("case", "integer")], &[23]),
        ),
        (
            "SELECT CASE a WHEN 2.5 THEN 1 WHEN $1 THEN 2 END FROM t",
            Expect::Params(&[("case", "integer")], &[23]),
        ),
        (
            "SELECT CASE a WHEN $1 THEN $1 END FROM t",
            Expect::Params(&[("case", "integer")], &[23]),
        ),
        (
            "SELECT CASE a WHEN 1 THEN $1 WHEN $1 THEN c END FROM t",
            inconsistent("integer versus bigint"),
        ),
        (
            "SELECT CASE a WHEN 'x'::text THEN 1 END FROM t",
            no_operator("operator does not exist: integer = text"),
        ),
        (
            "SELECT CASE a WHEN 2.5 THEN 1 WHEN '2.5' THEN 2 END FROM t",
            Expect::Err(
                "22P02",
                "invalid input syntax for type integer: \"2.5\"",
                "",
                "",
            ),
        ),
        (
            "SELECT CASE zz WHEN yy THEN 1 END",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT CASE WHEN 1 THEN zz END",
            Expect::Err(
                "42804",
                "argument of CASE/WHEN must be type boolean, not type integer",
                "",
                "",
            ),
        ),
        (
            "SELECT CASE WHEN $1 THEN 1 ELSE $1 END",
            Expect::Err(
                "42804",
                "CASE types boolean and integer cannot be matched",
                "",
                "",
            ),
        ),
        // ELSE is coerced first (verdict C-2n, mutant G15).
        (
            "SELECT CASE WHEN a = 1 THEN 'abc' WHEN a = 2 THEN 5 ELSE 'xyz' END FROM t",
            Expect::Err(
                "22P02",
                "invalid input syntax for type integer: \"xyz\"",
                "",
                "",
            ),
        ),
    ];
    assert_eq!(rows.len(), 14);
    for (sql, expected) in rows {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
}

/// `t_distinct_from_array` (card C-2n, D-8): IS DISTINCT FROM resolves `=` on
/// its operands as they are, and against the literal NULL is a null test; an
/// ARRAY with an undetermined parameter under a cast takes the cast's type.
/// 17.11: `~/.cache/nv3-review/C-2n-probes/out/q7.out`; the output's typmod of `varchar(2)[]` is
/// §3.4's, `pg_typeof` showing none.
#[test]
fn t_distinct_from_array() {
    let c = MemCatalog::new();
    let rows = [
        (
            "SELECT v IS DISTINCT FROM $1 FROM tv",
            Expect::Params(&[("?column?", "boolean")], &[25]),
        ),
        (
            "SELECT $1 FROM tv WHERE v IS DISTINCT FROM $1",
            Expect::Params(&[("?column?", "text")], &[25]),
        ),
        (
            "SELECT a IS DISTINCT FROM true FROM t",
            no_operator("operator does not exist: integer = boolean"),
        ),
        (
            "SELECT a IS NOT DISTINCT FROM NULL FROM t",
            Expect::Params(&[("?column?", "boolean")], &[]),
        ),
        (
            "SELECT $1 IS DISTINCT FROM NULL",
            Expect::Err(
                "42P18",
                "could not determine data type of parameter $1",
                "",
                "",
            ),
        ),
        (
            "SELECT a = $1, $1 IS DISTINCT FROM (NULL) FROM t",
            Expect::Params(&[("?column?", "boolean"), ("?column?", "boolean")], &[23]),
        ),
        (
            "SELECT $1 IS DISTINCT FROM NULL::int4",
            Expect::Params(&[("?column?", "boolean")], &[23]),
        ),
        (
            "SELECT ARRAY[$1]::int4[], a = $1 FROM t",
            Expect::Params(&[("array", "integer[]"), ("?column?", "boolean")], &[23]),
        ),
        (
            "SELECT ARRAY[$1, a + $1, 2.5]::int4[] FROM t",
            Expect::Params(&[("array", "integer[]")], &[23]),
        ),
        (
            "SELECT ARRAY[$1, a + $1]::int8[] FROM t",
            inconsistent("integer versus bigint"),
        ),
        (
            "SELECT ARRAY[$1, 'abc']::varchar(2)[]",
            Expect::Params(&[("array", "character varying(2)[]")], &[1043]),
        ),
        (
            "SELECT ARRAY[true, $1]::int4[]",
            Expect::Params(&[("array", "integer[]")], &[23]),
        ),
        (
            "SELECT ARRAY[$1, a + $1, 2.5] FROM t",
            inconsistent("integer versus numeric"),
        ),
        // Verdict C-2n, mutant G17.
        (
            "SELECT NULL IS DISTINCT FROM $1, $1 = a FROM t",
            Expect::Err(
                "42P08",
                "could not determine data type of parameter $1",
                "",
                "",
            ),
        ),
    ];
    assert_eq!(rows.len(), 14);
    for (sql, expected) in rows {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
}
