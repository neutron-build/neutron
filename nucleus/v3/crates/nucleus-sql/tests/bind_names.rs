//! I-BIND-NAMES in double form (card C-2a; docs/C-2-binder.md §2, less §2.3's
//! `q4` and `q5`, which are C-2b's): a table of the doc's `statement` →
//! outcome pairs, each run as the role and with the search path the pair
//! names, else `postgres` and the default path. A pair's outcome is checked
//! exactly: the output columns' names and types, the binding of the
//! reference the pair names, or the SQLSTATE, message, DETAIL and HINT.

// Test code: its helpers may unwrap and panic (PLAN-v3 §6.1).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_sql::{Head, RteKind};
use support::{DEFAULT_PATH, Expect, MemCatalog, bind, rte_names};

use support::run;

/// The range-table entry and attribute number of the first column reference
/// of a bound expression's kind, found through the statement's `ColumnRef` nodes.
fn first_ref(
    statement: &nucleus_sql::BoundStatement,
    clause: nucleus_sql::Clause,
) -> (String, u16) {
    let found = statement
        .column_refs()
        .into_iter()
        .find(|(_, _, _, c)| *c == clause)
        .unwrap_or_else(|| panic!("no column reference in {clause:?}"));
    let name = match &statement.range_table[found.0].kind {
        RteKind::Relation { name, .. } => name.clone(),
        _ => statement.range_table[found.0]
            .exposed
            .clone()
            .unwrap_or_default(),
    };
    (name, found.1)
}

/// `t_bind_names`: every pair of §2.1 to §2.6 that is C-2a's.
#[test]
fn t_bind_names() {
    let c = MemCatalog::new();
    let long = format!("SELECT 1 AS {}", "a".repeat(85));
    let cut = format!("SELECT 1 AS {}éz", "a".repeat(62));
    let cases: Vec<(String, String, String, Expect)> = [
        // §2.1 identifiers.
        ("postgres", DEFAULT_PATH, "SELECT 1 AS Mixed2", Expect::Outputs(&[("mixed2", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT 1 AS ÄbC", Expect::Outputs(&[("Äbc", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT 1 AS \"Mixed\"", Expect::Outputs(&[("Mixed", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT \"A\" FROM t", Expect::Err("42703", "column \"A\" does not exist", "", "")),
        // §2.2 qualified names.
        ("postgres", DEFAULT_PATH, "SELECT * FROM otherdb.public.t", Expect::Err("0A000", "cross-database references are not implemented: \"otherdb.public.t\"", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM postgres.public.t", Expect::Outputs(&[("a", "integer"), ("b", "text"), ("c", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT * FROM a.b.c.d", Expect::Err("42601", "improper qualified name (too many dotted names): a.b.c.d", "", "")),
        // §2.3 the search path.
        ("postgres", "s2, public", "SELECT * FROM t", Expect::Outputs(&[("x", "integer")])),
        ("postgres", "nosuch, public", "SELECT a FROM t", Expect::Outputs(&[("a", "integer")])),
        ("r2", "s2, public", "SELECT * FROM t", Expect::Outputs(&[("a", "integer"), ("b", "text"), ("c", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT * FROM only2", Expect::Err("42P01", "relation \"only2\" does not exist", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM nosuch_schema.t", Expect::Err("42P01", "relation \"nosuch_schema.t\" does not exist", "", "")),
        // §2.4 scopes and column references.
        ("postgres", DEFAULT_PATH, "SELECT 1 FROM t, t", Expect::Err("42712", "table name \"t\" specified more than once", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT 1 FROM t x, u x", Expect::Err("42712", "table name \"x\" specified more than once", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM (SELECT 1) s, (SELECT 2) s", Expect::Err("42712", "table name \"s\" specified more than once", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM (SELECT 1 AS x), (SELECT 2 AS x)", Expect::Outputs(&[("x", "integer"), ("x", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT x FROM (SELECT 1 AS x), (SELECT 2 AS x)", Expect::Err("42702", "column reference \"x\" is ambiguous", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t, u", Expect::Err("42702", "column reference \"a\" is ambiguous", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT zz FROM t", Expect::Err("42703", "column \"zz\" does not exist", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN u USING (a)", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT t.a, u.a FROM t JOIN u USING (a)", Expect::Outputs(&[("a", "integer"), ("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t JOIN u USING (d)", Expect::Err("42703", "column \"d\" specified in USING clause does not exist in left table", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t JOIN u USING (b)", Expect::Err("42703", "column \"b\" specified in USING clause does not exist in right table", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT q.a FROM t", Expect::Err("42P01", "missing FROM-clause entry for table \"q\"", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT t.a FROM t AS x", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "", "Perhaps you meant to reference the table alias \"x\".")),
        ("postgres", DEFAULT_PATH, "SELECT t.zz FROM t", Expect::Err("42703", "column t.zz does not exist", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t, (SELECT t.a) s", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "There is an entry for table \"t\", but it cannot be referenced from this part of the query.", "To reference that table, you must mark this subquery with LATERAL.")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t NATURAL JOIN u", Expect::Outputs(&[("a", "integer"), ("b", "text"), ("c", "bigint"), ("d", "text")])),
        // §2.5 output column names.
        ("postgres", DEFAULT_PATH, "SELECT 1, a+1, count(*), CASE WHEN true THEN 1 END, coalesce(1,2), 1::int4, 'x'::text, 'y', NULL, (SELECT 1), EXISTS(SELECT 1), ARRAY[1], a, s.a, -a, a IS NULL, nullif(1,1), greatest(1,2), cast(a AS int8) FROM (SELECT 1 AS a) s GROUP BY a", Expect::Outputs(&[
            ("?column?", "integer"), ("?column?", "integer"), ("count", "bigint"), ("case", "integer"), ("coalesce", "integer"),
            ("int4", "integer"), ("text", "text"), ("text", "text"), ("text", "text"), ("?column?", "integer"), ("exists", "boolean"),
            ("array", "integer[]"), ("a", "integer"), ("a", "integer"), ("?column?", "integer"), ("?column?", "boolean"),
            ("nullif", "integer"), ("greatest", "integer"), ("a", "bigint"),
        ])),
        // §2.6 grouping and ordering.
        ("postgres", DEFAULT_PATH, "SELECT a AS b FROM t ORDER BY b", Expect::Outputs(&[("b", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a AS x, b AS x FROM t ORDER BY x", Expect::Err("42702", "ORDER BY \"x\" is ambiguous", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY 3", Expect::Err("42P10", "ORDER BY position 3 is not in select list", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY 0", Expect::Err("42P10", "ORDER BY position 0 is not in select list", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY b", Expect::Err("42703", "column \"b\" does not exist", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY 1", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT DISTINCT a FROM t ORDER BY b", Expect::Err("42P10", "for SELECT DISTINCT, ORDER BY expressions must appear in select list", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a AS b, b AS a FROM t GROUP BY b ORDER BY 1", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY 2", Expect::Err("42P10", "GROUP BY position 2 is not in select list", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a, count(*) FROM t", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT b FROM t GROUP BY a", Expect::Err("42803", "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t HAVING a > 1", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY a HAVING b = 'x'", Expect::Err("42803", "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a + 1 AS a FROM t GROUP BY a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT (SELECT max(t.a) FROM u) FROM t", Expect::Outputs(&[("max", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a, (SELECT max(t.a) FROM u) FROM t", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT count(count(*)) FROM t", Expect::Err("42803", "aggregate function calls cannot be nested", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t WHERE count(*) > 0", Expect::Err("42803", "aggregate functions are not allowed in WHERE", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t JOIN u ON count(*) > 0", Expect::Err("42803", "aggregate functions are not allowed in JOIN conditions", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY count(*)", Expect::Err("42803", "aggregate functions are not allowed in GROUP BY", "", "")),
        ("postgres", DEFAULT_PATH, "VALUES (count(*))", Expect::Err("42803", "aggregate functions are not allowed in VALUES", "", "")),
        ("postgres", DEFAULT_PATH, "UPDATE t SET a = count(*)", Expect::Err("42803", "aggregate functions are not allowed in UPDATE", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t LIMIT count(*)", Expect::Err("42803", "aggregate functions are not allowed in LIMIT", "", "")),
    ]
    .into_iter()
    .map(|(r, p, s, e)| (r.to_string(), p.to_string(), s.to_string(), e))
    .collect();
    let cases = {
        let mut all = cases;
        all.push((
            "postgres".into(),
            DEFAULT_PATH.into(),
            long,
            Expect::Outputs(&[(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "integer",
            )]),
        ));
        all.push((
            "postgres".into(),
            DEFAULT_PATH.into(),
            cut.clone(),
            Expect::Outputs(&[(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "integer",
            )]),
        ));
        all
    };
    for (role, path, sql, expected) in &cases {
        run(&c, role, path, sql, *expected);
    }
    assert!(cases.len() >= 46, "{} cases", cases.len());
    // NOTICE 42622 for the truncated alias.
    let cut = bind(&c, "postgres", DEFAULT_PATH, &cut).unwrap();
    assert_eq!(cut.notices.len(), 1);
    assert_eq!(cut.notices[0].sqlstate, "42622");
    // The binding of the reference each pair names.
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a AS b FROM t ORDER BY b",
    )
    .unwrap();
    let key = &s.query.as_ref().unwrap().order_by[0].expr;
    assert!(
        matches!(
            &key.head,
            Head::Column {
                attno: 1,
                clause: nucleus_sql::Clause::OrderBy,
                ..
            }
        ),
        "{key:?}"
    );
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT (SELECT a FROM u LIMIT 1) FROM t",
    )
    .unwrap();
    assert_eq!(
        first_ref(&s, nucleus_sql::Clause::SelectList),
        ("u".into(), 1)
    );
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT (SELECT b FROM u LIMIT 1) FROM t",
    )
    .unwrap();
    assert_eq!(
        first_ref(&s, nucleus_sql::Clause::SelectList),
        ("t".into(), 2)
    );
    let s = bind(&c, "postgres", "s2, public", "SELECT * FROM t").unwrap();
    assert_eq!(rte_names(&s), vec!["t".to_owned()]);
    assert!(matches!(&s.range_table[0].kind, RteKind::Relation { schema, .. } if schema == "s2"));
    let s = bind(&c, "r2", "s2, public", "SELECT * FROM t").unwrap();
    assert!(
        matches!(&s.range_table[0].kind, RteKind::Relation { schema, .. } if schema == "public")
    );

    // Derived from §2.1, §2.3 and §2.4, each observed on PG 17.11 by card C-2a's review: a
    // RIGHT join's merged USING column is the right input's copy (EXPLAIN VERBOSE: `u.a`), a
    // LEFT join's the left one's (`t.a`); NATURAL with no common column is a cross product; a
    // quoted path entry is not folded, so `"S2"` names no schema.
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a FROM t RIGHT JOIN u USING (a)",
    )
    .unwrap();
    assert_eq!(
        first_ref(&s, nucleus_sql::Clause::SelectList),
        ("u".into(), 1)
    );
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a FROM t LEFT JOIN u USING (a)",
    )
    .unwrap();
    assert_eq!(
        first_ref(&s, nucleus_sql::Clause::SelectList),
        ("t".into(), 1)
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM t NATURAL JOIN s2.only2",
        Expect::Outputs(&[
            ("a", "integer"),
            ("b", "text"),
            ("c", "bigint"),
            ("y", "integer"),
        ]),
    );
    // A bare GROUP BY name that is no input column and names two outputs (PG 17.11's message).
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a AS x, b AS x FROM t GROUP BY x",
        Expect::Err("42702", "GROUP BY \"x\" is ambiguous", "", ""),
    );
    run(
        &c,
        "postgres",
        "\"S2\", public",
        "SELECT * FROM only2",
        Expect::Err("42P01", "relation \"only2\" does not exist", "", ""),
    );
}
