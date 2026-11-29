//! I-BIND-SURFACE in double form (card C-2a; docs/C-2-binder.md §4): every
//! form outside the slice fails with 0A000, the staged forms included, and
//! none is accepted and ignored. One statement per name of §4's last list but
//! the parameters and the types, one per staged form, and §4's own
//! restriction pairs. No statement of the table binds.

mod support;

use support::{DEFAULT_PATH, Expect, MemCatalog, run};

/// `t_bind_surface`: §4's forms, each refused by its own name.
#[test]
fn t_bind_surface() {
    let c = MemCatalog::new();
    macro_rules! refused {
        ($form:literal) => {
            Expect::Err("0A000", concat!("not supported yet: ", $form), "", "")
        };
    }
    let cases: Vec<(String, Expect)> = [
        ("WITH w AS (SELECT 1) SELECT * FROM w", refused!("WITH")),
        (
            "SELECT count(*) OVER () FROM t",
            refused!("window functions"),
        ),
        (
            "SELECT * FROM t, LATERAL (SELECT t.a) s",
            refused!("LATERAL"),
        ),
        (
            "SELECT count(*) FROM t GROUP BY GROUPING SETS (a)",
            refused!("GROUPING SETS"),
        ),
        (
            "SELECT count(*) FROM t GROUP BY ROLLUP (a)",
            refused!("ROLLUP"),
        ),
        ("SELECT count(*) FROM t GROUP BY CUBE (a)", refused!("CUBE")),
        ("SELECT DISTINCT ON (a) a FROM t", refused!("DISTINCT ON")),
        (
            "SELECT count(*) FILTER (WHERE a > 0) FROM t",
            refused!("FILTER"),
        ),
        (
            "SELECT string_agg(b, b ORDER BY a) FROM t",
            refused!("ORDER BY in an aggregate"),
        ),
        (
            "SELECT mode() WITHIN GROUP (ORDER BY a) FROM t",
            refused!("ordered-set aggregates"),
        ),
        (
            "SELECT * FROM t TABLESAMPLE SYSTEM (50)",
            refused!("TABLESAMPLE"),
        ),
        (
            "MERGE INTO t USING u ON t.a = u.a WHEN MATCHED THEN DO NOTHING",
            refused!("MERGE"),
        ),
        ("SELECT (1, 2) FROM t", refused!("row constructors")),
        ("SELECT a[1] FROM t", refused!("subscripts")),
        ("SELECT (t.a).b FROM t", refused!("field selection")),
        (
            "SELECT * FROM generate_series(1, 2)",
            refused!("set-returning functions in FROM"),
        ),
        (
            "SELECT * FROM generate_series(1, 2) WITH ORDINALITY",
            refused!("WITH ORDINALITY"),
        ),
        (
            "INSERT INTO t VALUES (1) ON CONFLICT ON CONSTRAINT t_a_key DO NOTHING",
            refused!("ON CONFLICT ON CONSTRAINT"),
        ),
        (
            "INSERT INTO t VALUES (1) ON CONFLICT (a) WHERE a > 0 DO NOTHING",
            refused!("ON CONFLICT WHERE"),
        ),
        (
            "UPDATE t SET (a, b) = (1, 'x')",
            refused!("multiple-column SET"),
        ),
        (
            "DELETE FROM t WHERE CURRENT OF c",
            refused!("WHERE CURRENT OF"),
        ),
        ("SELECT b COLLATE \"C\" FROM t", refused!("COLLATE")),
        ("SELECT now() AT TIME ZONE 'UTC'", refused!("AT TIME ZONE")),
        ("SELECT gg(a := 1, b := 2)", refused!("named arguments")),
        ("SELECT * FROM pv", refused!("views")),
        ("SELECT * FROM sq", refused!("sequences")),
        // The staged forms.
        (
            "SELECT a FROM t FOR NO KEY UPDATE",
            refused!("FOR NO KEY UPDATE"),
        ),
        ("SELECT a FROM t FOR KEY SHARE", refused!("FOR KEY SHARE")),
        (
            "SELECT * FROM t, u FOR UPDATE OF t, u",
            Expect::Err(
                "0A000",
                "not supported yet: OF with more than one relation",
                "",
                "Write one locking clause per relation, as in FOR UPDATE OF t FOR UPDATE OF u.",
            ),
        ),
        // §4's own restrictions, each naming its clause.
        (
            "SELECT count(*) FROM t FOR UPDATE",
            refused!("FOR UPDATE is not allowed with aggregate functions"),
        ),
        (
            "SELECT count(*) FROM t FOR SHARE",
            refused!("FOR SHARE is not allowed with aggregate functions"),
        ),
        (
            "SELECT a FROM t GROUP BY a FOR UPDATE",
            refused!("FOR UPDATE is not allowed with GROUP BY clause"),
        ),
        (
            "SELECT a FROM t GROUP BY a FOR SHARE",
            refused!("FOR SHARE is not allowed with GROUP BY clause"),
        ),
        (
            "SELECT DISTINCT a FROM t FOR UPDATE",
            refused!("FOR UPDATE is not allowed with DISTINCT clause"),
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u FOR UPDATE",
            refused!("FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT"),
        ),
        (
            "SELECT a FROM t FOR UPDATE OF u",
            Expect::Err(
                "42P01",
                "relation \"u\" in FOR UPDATE clause not found in FROM clause",
                "",
                "",
            ),
        ),
        // A type outside §3.1 by §3.1's own message.
        (
            "SELECT 1::char(3)",
            Expect::Err("0A000", "not supported yet: type character(3)", "", ""),
        ),
    ]
    .into_iter()
    .map(|(s, e)| (s.to_string(), e))
    .collect();
    for (sql, expected) in &cases {
        run(&c, "postgres", DEFAULT_PATH, sql, *expected);
    }
    assert!(cases.len() >= 26 + 3 + 7, "{} cases", cases.len());
    // SILENT-ACCEPT's pair is refused, and the two locking clauses of §4 bind.
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM t, u FOR UPDATE OF t FOR UPDATE OF u",
        Expect::Outputs(&[
            ("a", "integer"),
            ("b", "text"),
            ("c", "bigint"),
            ("a", "integer"),
            ("d", "text"),
        ]),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM t FOR UPDATE NOWAIT",
        Expect::Outputs(&[("a", "integer"), ("b", "text"), ("c", "bigint")]),
    );
    let s = support::bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM t, u FOR UPDATE OF t FOR UPDATE OF u NOWAIT",
    )
    .unwrap();
    assert_eq!(s.query.as_ref().unwrap().locks.len(), 2);
    assert!(
        s.query
            .as_ref()
            .unwrap()
            .locks
            .iter()
            .all(|l| l.mode == nucleus_sql::LockMode::Update)
    );
}
