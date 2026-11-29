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
    // §4's restriction on a locking clause: 0A000 `FOR UPDATE is not allowed
    // with aggregate functions`, with no HINT and no prefix.
    macro_rules! lock_restricted {
        ($lock:literal, $what:literal) => {
            Expect::Err(
                "0A000",
                concat!($lock, " is not allowed with ", $what),
                "",
                "",
            )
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
        // §4's own restrictions, each naming its clause: PG17's 0A000 text,
        // without the prefix (the doc's six pairs, and FOR SHARE's two others
        // by the same rule, observed on PG 17.11 by card C-2a's rework).
        (
            "SELECT count(*) FROM t FOR UPDATE",
            lock_restricted!("FOR UPDATE", "aggregate functions"),
        ),
        (
            "SELECT count(*) FROM t FOR SHARE",
            lock_restricted!("FOR SHARE", "aggregate functions"),
        ),
        (
            "SELECT a FROM t GROUP BY a FOR UPDATE",
            lock_restricted!("FOR UPDATE", "GROUP BY clause"),
        ),
        (
            "SELECT a FROM t GROUP BY a FOR SHARE",
            lock_restricted!("FOR SHARE", "GROUP BY clause"),
        ),
        (
            "SELECT DISTINCT a FROM t FOR UPDATE",
            lock_restricted!("FOR UPDATE", "DISTINCT clause"),
        ),
        (
            "SELECT DISTINCT a FROM t FOR SHARE",
            lock_restricted!("FOR SHARE", "DISTINCT clause"),
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u FOR UPDATE",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u FOR SHARE",
            lock_restricted!("FOR SHARE", "UNION/INTERSECT/EXCEPT"),
        ),
        // A locking clause written in a parenthesized arm of a set operation
        // is refused as one written after the operation is (above), naming
        // its clause, with the leftmost arm's word; through the parentheses
        // of a FROM subquery's set operation too (PG 17.11, observed by card
        // C-2b, `x3`; card C-2c, follow-up C-2a-F6).
        (
            "(SELECT a FROM t) UNION (SELECT a FROM u FOR UPDATE)",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "(SELECT a FROM t FOR UPDATE) UNION (SELECT a FROM u)",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "(SELECT a FROM t FOR UPDATE) UNION (SELECT a FROM u FOR SHARE)",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "SELECT a FROM t UNION (SELECT a FROM u FOR UPDATE)",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "SELECT a FROM t UNION ALL (SELECT a FROM u FOR UPDATE)",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "SELECT a FROM t UNION ALL (SELECT a FROM u FOR UPDATE) ORDER BY 1",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "SELECT a FROM t INTERSECT (SELECT a FROM u FOR UPDATE)",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "SELECT * FROM ((SELECT a FROM t FOR UPDATE) UNION ALL SELECT a FROM u) s",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        // The same restrictions one parenthesis deep: the lock on a
        // parenthesized query reaches the SELECT or the set operation it
        // wraps (derived from §4, observed on PG 17.11 by card C-2a's rework).
        (
            "(SELECT count(*) FROM t) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "aggregate functions"),
        ),
        (
            "((SELECT count(*) FROM t)) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "aggregate functions"),
        ),
        (
            "(SELECT a FROM t UNION SELECT a FROM u) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "(SELECT DISTINCT a FROM t) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "DISTINCT clause"),
        ),
        (
            "(SELECT a FROM t GROUP BY a) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "GROUP BY clause"),
        ),
        // HAVING, between GROUP BY and the aggregates (PG17
        // `CheckSelectLocking`; observed on PG 17.11 by the rework), and the
        // same one parenthesis deep and with OF.
        (
            "SELECT 1 FROM t HAVING true FOR UPDATE",
            lock_restricted!("FOR UPDATE", "HAVING clause"),
        ),
        (
            "SELECT 1 FROM t HAVING true FOR SHARE",
            lock_restricted!("FOR SHARE", "HAVING clause"),
        ),
        (
            "(SELECT 1 FROM t HAVING true) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "HAVING clause"),
        ),
        (
            "SELECT 1 FROM t HAVING true FOR UPDATE OF t",
            lock_restricted!("FOR UPDATE", "HAVING clause"),
        ),
        // HAVING before the aggregates when the HAVING clause holds one:
        // the same 0A000 (PG 17.11, observed by card C-2a's gate; verdict
        // C-2a's X2; card C-2c, follow-up C-2a-F4).
        (
            "SELECT 1 FROM t HAVING count(*) > 0 FOR UPDATE",
            lock_restricted!("FOR UPDATE", "HAVING clause"),
        ),
        // §4's restrictions on a FROM subquery a locking clause reaches: the
        // clause is pushed down into it, and its own body is checked, with
        // or without OF (observed on PG 17.11 by the rework).
        (
            "SELECT * FROM (SELECT count(*) FROM t) s FOR UPDATE",
            lock_restricted!("FOR UPDATE", "aggregate functions"),
        ),
        (
            "SELECT * FROM (SELECT count(*) FROM t) s FOR UPDATE OF s",
            lock_restricted!("FOR UPDATE", "aggregate functions"),
        ),
        (
            "SELECT * FROM (SELECT count(*) FROM t) s FOR SHARE",
            lock_restricted!("FOR SHARE", "aggregate functions"),
        ),
        (
            "SELECT * FROM (SELECT a FROM t GROUP BY a) s FOR UPDATE",
            lock_restricted!("FOR UPDATE", "GROUP BY clause"),
        ),
        (
            "SELECT * FROM (SELECT DISTINCT a FROM t) s FOR UPDATE",
            lock_restricted!("FOR UPDATE", "DISTINCT clause"),
        ),
        (
            "SELECT * FROM (SELECT a FROM t UNION SELECT a FROM u) s FOR UPDATE",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "SELECT * FROM (SELECT 1 FROM t HAVING true) s FOR UPDATE",
            lock_restricted!("FOR UPDATE", "HAVING clause"),
        ),
        (
            "SELECT * FROM (SELECT DISTINCT a FROM t GROUP BY a) s FOR UPDATE",
            lock_restricted!("FOR UPDATE", "DISTINCT clause"),
        ),
        (
            "SELECT * FROM (SELECT 1 FROM t GROUP BY a HAVING true) s FOR UPDATE",
            lock_restricted!("FOR UPDATE", "GROUP BY clause"),
        ),
        (
            "SELECT 1 FROM t ORDER BY count(*) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "aggregate functions"),
        ),
        // An aggregate written in a scalar subquery but of the outer level
        // (§2.6) is the outer query's (PG 17.11, observed).
        (
            "SELECT (SELECT max(t.a) FROM u) FROM t FOR UPDATE",
            lock_restricted!("FOR UPDATE", "aggregate functions"),
        ),
        (
            "SELECT (SELECT max(t.a) FROM u) FROM t FOR SHARE",
            lock_restricted!("FOR SHARE", "aggregate functions"),
        ),
        (
            "SELECT * FROM (SELECT a FROM t) s, (SELECT count(*) FROM u) v FOR UPDATE OF v",
            lock_restricted!("FOR UPDATE", "aggregate functions"),
        ),
        // OF names the level's own inputs only: a subquery's alias, never a
        // relation inside it or an alias one level down.
        (
            "SELECT * FROM (SELECT a FROM t) s FOR UPDATE OF t",
            Expect::Err(
                "42P01",
                "relation \"t\" in FOR UPDATE clause not found in FROM clause",
                "",
                "",
            ),
        ),
        (
            "SELECT * FROM (SELECT * FROM (SELECT * FROM t) s1) s2 FOR UPDATE OF s1",
            Expect::Err(
                "42P01",
                "relation \"s1\" in FOR UPDATE clause not found in FROM clause",
                "",
                "",
            ),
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
    assert!(cases.len() >= 26 + 3 + 8, "{} cases", cases.len());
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
    // The parenthesized forms: the derived cases above, and a scalar
    // subquery's own aggregate is not the outer query's.
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "(SELECT a FROM t ORDER BY a) FOR UPDATE",
        Expect::Outputs(&[("a", "integer")]),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT (SELECT max(u.a) FROM u) FROM t FOR UPDATE",
        Expect::Outputs(&[("max", "integer")]),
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
    // §4's locking clause over a FROM subquery (the second gate's R7; PG
    // 17.11, observed): the clause is pushed down to the subquery's
    // relations, recursively, and each lock is recorded in the query that
    // owns the relation, a subquery's own clauses included; OF names a
    // subquery's alias as it names a relation; a VALUES list locks nothing.
    // A lock is (mode, relation, NOWAIT or SKIP LOCKED).
    type Lock = (&'static str, &'static str, bool);
    // The FROM subqueries a case names, each by alias with their locks.
    type Subs = &'static [(&'static str, &'static [Lock])];
    let locks_at = |s: &nucleus_sql::BoundStatement, alias: Option<&str>| {
        let name = |rte: usize| s.range_table[rte].exposed.clone().unwrap_or_default();
        let query = match alias {
            None => s.query.as_ref().expect("a query"),
            Some(alias) => match s
                .range_table
                .iter()
                .find(|r| r.exposed.as_deref() == Some(alias))
            {
                Some(r) => match &r.kind {
                    nucleus_sql::RteKind::Subquery { query } => query.as_ref(),
                    _ => panic!("{alias} is not a subquery"),
                },
                None => panic!("no FROM item {alias}"),
            },
        };
        query
            .locks
            .iter()
            .map(|l| (format!("{:?}", l.mode), name(l.rte), l.nonblock.is_some()))
            .collect::<Vec<_>>()
    };
    // The locks of the statement's query and of each FROM subquery by
    // alias; a subquery not named holds none.
    let placed = |sql: &str, top: &[Lock], subs: Subs| {
        let s = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        let triples = |want: &[Lock]| {
            want.iter()
                .map(|(mode, relation, nonblock)| {
                    (mode.to_string(), relation.to_string(), *nonblock)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            locks_at(&s, None),
            triples(top),
            "{sql}: the statement's query"
        );
        for (alias, want) in subs {
            assert_eq!(locks_at(&s, Some(alias)), triples(want), "{sql}: {alias}");
        }
        for r in &s.range_table {
            if let nucleus_sql::RteKind::Subquery { query } = &r.kind
                && !subs
                    .iter()
                    .any(|(alias, _)| r.exposed.as_deref() == Some(*alias))
            {
                assert!(
                    query.locks.is_empty(),
                    "{sql}: {} holds a lock",
                    r.exposed.clone().unwrap_or_default()
                );
            }
        }
    };
    // With or without OF, with NOWAIT, one parenthesis deep.
    placed(
        "SELECT * FROM (SELECT a FROM t) s FOR UPDATE",
        &[],
        &[("s", &[("Update", "t", false)])],
    );
    placed(
        "SELECT * FROM (SELECT a FROM t OFFSET 0) s FOR UPDATE OF s",
        &[],
        &[("s", &[("Update", "t", false)])],
    );
    placed(
        "SELECT * FROM (SELECT a FROM t) s FOR SHARE",
        &[],
        &[("s", &[("Share", "t", false)])],
    );
    placed(
        "SELECT * FROM (SELECT a FROM t) s FOR UPDATE NOWAIT",
        &[],
        &[("s", &[("Update", "t", true)])],
    );
    placed(
        "SELECT * FROM ((SELECT a FROM t)) s FOR UPDATE",
        &[],
        &[("s", &[("Update", "t", false)])],
    );
    placed(
        "SELECT * FROM (SELECT a FROM t ORDER BY a LIMIT 1) s FOR UPDATE",
        &[],
        &[("s", &[("Update", "t", false)])],
    );
    // Nested: the innermost query owns the relation.
    placed(
        "SELECT * FROM (SELECT * FROM (SELECT * FROM t) s1) s2 FOR UPDATE",
        &[],
        &[("s1", &[("Update", "t", false)]), ("s2", &[])],
    );
    // Siblings: each is reached, and OF picks one.
    placed(
        "SELECT * FROM (SELECT a FROM t) s, u FOR UPDATE",
        &[("Update", "u", false)],
        &[("s", &[("Update", "t", false)])],
    );
    placed(
        "SELECT * FROM (SELECT a FROM t) s, u FOR UPDATE OF u",
        &[("Update", "u", false)],
        &[("s", &[])],
    );
    placed(
        "SELECT * FROM (SELECT a FROM t) s, u FOR UPDATE OF s",
        &[],
        &[("s", &[("Update", "t", false)])],
    );
    placed(
        "SELECT * FROM t JOIN (SELECT a FROM u) s ON true FOR UPDATE",
        &[("Update", "t", false)],
        &[("s", &[("Update", "u", false)])],
    );
    placed(
        "SELECT * FROM (SELECT a FROM t) s, (SELECT count(*) FROM u) v FOR UPDATE OF s",
        &[],
        &[("s", &[("Update", "t", false)]), ("v", &[])],
    );
    // A VALUES list locks nothing, named by OF or reached without it.
    placed(
        "SELECT * FROM (VALUES (1)) v FOR UPDATE",
        &[],
        &[("v", &[])],
    );
    placed(
        "SELECT * FROM (VALUES (1)) v FOR UPDATE OF v",
        &[],
        &[("v", &[])],
    );
    placed(
        "SELECT * FROM t, (VALUES (1)) v FOR UPDATE",
        &[("Update", "t", false)],
        &[("v", &[])],
    );
    placed(
        "SELECT * FROM (SELECT * FROM (VALUES (1)) v) s FOR UPDATE",
        &[],
        &[("s", &[]), ("v", &[])],
    );
    // A subquery's own clause stays where its relation is, beside a pushed one.
    placed(
        "SELECT * FROM (SELECT a FROM t FOR UPDATE) s",
        &[],
        &[("s", &[("Update", "t", false)])],
    );
    placed(
        "SELECT * FROM (SELECT a FROM t FOR SHARE) s FOR UPDATE",
        &[],
        &[("s", &[("Share", "t", false), ("Update", "t", false)])],
    );
    placed(
        "SELECT * FROM (SELECT a FROM t) s FOR UPDATE FOR SHARE",
        &[],
        &[("s", &[("Update", "t", false), ("Share", "t", false)])],
    );
}
