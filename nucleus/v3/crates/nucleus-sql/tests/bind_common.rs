//! I-BIND-COMMON in double form (card C-2a; docs/C-2-binder.md §3.6): the
//! doc's `statement` → outcome pairs for UNION, INTERSECT and EXCEPT, CASE,
//! COALESCE, GREATEST, LEAST, VALUES and `ARRAY[…]`.

mod support;

use support::{DEFAULT_PATH, Expect, MemCatalog, run};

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
