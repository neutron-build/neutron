//! I-BIND-SURFACE in double form (card C-2a; docs/C-2-binder.md §4): every
//! form outside the slice fails with 0A000, the staged forms included, and
//! none is accepted and ignored. One statement per name of §4's last list but
//! the parameters and the types, one per staged form, and §4's own
//! restriction pairs. No statement of the table binds.
//!
//! Card C-2e (QUEUE row C-2d-F3): the ORDER BY of a body that is not one
//! SELECT, which panicked the binder on an aggregate or a column reference,
//! and a column reference in a top-level VALUES row. A set operation's ORDER BY
//! takes an output column's position or name only, as PG 17.11 refuses every
//! expression there (the C-2d gate's `pg/g2d2.out`, and the drafter's rows);
//! an aggregate in the ORDER BY of a VALUES list or of a parenthesized query
//! is refused by §4's 0A000, where 17.11 fails at execution or binds it. The
//! shapes that bind are rows of the `run` calls after the table.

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
        // `ROW(…)` is PG17's row constructor by its keyword, refused as the
        // parenthesized form is (§4; card C-2d, follow-up C-2c-F4). 17.11
        // runs ROW1 and ROW4; the doc refuses the form. A quoted `"row"` and
        // a qualified name are a function's, with PG 17.11's 42883 and HINT.
        (
            "SELECT a FROM pt WHERE ROW(a, b) = ROW(1, 2)",
            refused!("row constructors"),
        ),
        ("SELECT row(a) FROM pt", refused!("row constructors")),
        (
            "SELECT \"row\"(1)",
            Expect::Err(
                "42883",
                "function row(integer) does not exist",
                "",
                "No function matches the given name and argument types. You might need to add explicit type casts.",
            ),
        ),
        (
            "SELECT pg_catalog.row(1, 2)",
            Expect::Err(
                "42883",
                "function pg_catalog.row(integer, integer) does not exist",
                "",
                "No function matches the given name and argument types. You might need to add explicit type casts.",
            ),
        ),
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
        // A set operation's own clause is refused before any operand is
        // bound, as PG 17.11 `transformSetOperationStmt` does (card C-2d,
        // follow-up C-2c-F3; the gate's `pg/c2c.out`, TOP1, TOP2, and the
        // drafter's `C-2d-card/pg/c2d.out`, TOP3 to TOP14, `c2d3.out`, T4a,
        // T4a2): a clause written after the operation, or over it through
        // parentheses, names its own word, before a fault of an operand's
        // binding. The clause nearest the set operation comes first.
        (
            "(SELECT a FROM t FOR SHARE) UNION SELECT a FROM u FOR UPDATE",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "(SELECT zz FROM t) UNION SELECT a FROM u FOR UPDATE",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "(SELECT a FROM t FOR UPDATE) UNION SELECT a FROM u FOR SHARE",
            lock_restricted!("FOR SHARE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "(SELECT zz FROM t) UNION SELECT a FROM u FOR SHARE",
            lock_restricted!("FOR SHARE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "((SELECT zz FROM t) UNION SELECT a FROM u) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "((SELECT a FROM t FOR SHARE) UNION SELECT a FROM u) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        // With no clause of its own over the set operation, the leftmost
        // arm's word is named (17.11, the gate's T6a, T6b).
        (
            "(SELECT a FROM t FOR SHARE) UNION (SELECT a FROM u FOR UPDATE)",
            lock_restricted!("FOR SHARE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "(SELECT a FROM t) UNION (SELECT a FROM u FOR SHARE)",
            lock_restricted!("FOR SHARE", "UNION/INTERSECT/EXCEPT"),
        ),
        // The first clause's word; a parenthesized arm with LIMIT; and the
        // innermost query's clause before an outer one's (17.11, the
        // drafter's TOP7, TOP12, TOP15 and TOP16).
        (
            "(SELECT a FROM t) UNION SELECT a FROM u FOR SHARE FOR UPDATE",
            lock_restricted!("FOR SHARE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "SELECT a FROM t UNION (SELECT a FROM u LIMIT 1) FOR UPDATE",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "((SELECT 1 AS a UNION SELECT 2) FOR SHARE) FOR UPDATE",
            lock_restricted!("FOR SHARE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "((SELECT 1 AS a UNION SELECT 2) FOR UPDATE) FOR SHARE",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        // An aggregate inside `ARRAY[…]` is placed by the clause the array is
        // written in (§2.6; card C-2d, follow-up C-2c-F4; 17.11, the gate's
        // AG1, AG2, and the drafter's AG3). A select list's and an ORDER
        // BY's are in the `run` list below.
        (
            "SELECT 1 FROM t WHERE 1 = ANY (ARRAY[count(*)])",
            Expect::Err("42803", "aggregate functions are not allowed in WHERE", "", ""),
        ),
        (
            "SELECT 1 FROM t JOIN u ON 1 = ANY (ARRAY[count(*)])",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in JOIN conditions",
                "",
                "",
            ),
        ),
        (
            "SELECT a FROM t WHERE a = ANY (ARRAY[max(a)])",
            Expect::Err("42803", "aggregate functions are not allowed in WHERE", "", ""),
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
        // Card C-2e, follow-up C-2d-F3 (verdict C-2d's finding; the C-2d
        // gate's `pg/g2d2.out`, L1 to L15, and the drafter's
        // `C-2e-card/pg/c2e.out`, `c2e3.out` and `c2e5.out`): the ORDER BY of
        // a body that is not one SELECT, each of which panicked the binder at
        // the base. The six routes of the verdict first, one row each.
        (
            "VALUES (1) ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "not supported yet: aggregates in the ORDER BY of VALUES",
                "",
                "",
            ),
        ),
        (
            "SELECT 1 UNION SELECT 2 ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "(VALUES (1)) ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "not supported yet: aggregates in the ORDER BY of VALUES",
                "",
                "",
            ),
        ),
        (
            "VALUES (1) ORDER BY ARRAY[count(*)]",
            Expect::Err(
                "0A000",
                "not supported yet: aggregates in the ORDER BY of VALUES",
                "",
                "",
            ),
        ),
        (
            "VALUES (1) ORDER BY 1 + count(*)",
            Expect::Err(
                "0A000",
                "not supported yet: aggregates in the ORDER BY of VALUES",
                "",
                "",
            ),
        ),
        (
            "VALUES (1) UNION VALUES (2) ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        // The other VALUES forms: PG 17.11 fails each only at execution, with
        // XX000 `Aggref found in non-Agg plan node`; here §4's 0A000, at
        // binding, inside a FROM subquery and an expression subquery alike.
        (
            "((VALUES (1))) ORDER BY count(*)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "(VALUES (1) LIMIT 1) ORDER BY count(*)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        // 17.11 refuses the second clause, 42601 `multiple ORDER BY clauses
        // not allowed` (`insertSelectOptions`): here the aggregate's refusal.
        (
            "(VALUES (1) ORDER BY 1) ORDER BY count(*)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "VALUES (1) ORDER BY sum(1)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "VALUES (1) ORDER BY count(DISTINCT 1)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "VALUES (1) ORDER BY abs(count(*))",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "SELECT * FROM (VALUES (1) ORDER BY count(*)) s",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "SELECT 1 WHERE 1 IN (VALUES (1) ORDER BY count(*))",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        // The set operation's forms: an ORDER BY item that is neither an
        // output column's position nor its name is PG 17.11's 0A000 with its
        // DETAIL and HINT (`transformSetOperationStmt`), an aggregate or not,
        // through parentheses, in an INSERT's source and at any depth.
        (
            "(SELECT 1 UNION SELECT 2) ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "((SELECT 1 UNION SELECT 2)) ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "(VALUES (1) UNION VALUES (2)) ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT 1 UNION SELECT 2 ORDER BY ARRAY[count(*)]",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT 1 UNION SELECT 2 ORDER BY 1 + count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT 1 INTERSECT SELECT 2 ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT 1 EXCEPT SELECT 2 ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT 1 UNION ALL SELECT 2 ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT 1 AS a UNION SELECT 2 ORDER BY abs(1)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT 1 AS a UNION SELECT 2 ORDER BY 1 + 1",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "INSERT INTO t (a) SELECT a FROM t UNION SELECT a FROM u ORDER BY count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT * FROM (SELECT 1 UNION SELECT 2 ORDER BY count(*)) s",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT 1 WHERE 1 IN (SELECT 1 UNION SELECT 2 ORDER BY count(*))",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        // The ORDER BY of a parenthesized SELECT: PG 17.11 gives the clause
        // to the SELECT (`insertSelectOptions`), which runs three of these,
        // refuses one with 42803 and the fifth as a second clause, 42601.
        // Here an aggregate in it is refused by §4's 0A000.
        (
            "(SELECT 1) ORDER BY count(*)",
            refused!("aggregates in the ORDER BY of a parenthesized query"),
        ),
        (
            "((SELECT 1)) ORDER BY count(*)",
            refused!("aggregates in the ORDER BY of a parenthesized query"),
        ),
        (
            "(SELECT a FROM t) ORDER BY count(*)",
            refused!("aggregates in the ORDER BY of a parenthesized query"),
        ),
        (
            "(SELECT a FROM t GROUP BY a) ORDER BY count(*)",
            refused!("aggregates in the ORDER BY of a parenthesized query"),
        ),
        (
            "(SELECT 1 ORDER BY 1) ORDER BY count(*)",
            refused!("aggregates in the ORDER BY of a parenthesized query"),
        ),
        // An ORDER BY expression of such a body is bound with no FROM item of
        // its own, and a fault of its own comes first (17.11, the same): a
        // column is not found, a qualified one's entry is missing, a function
        // is not resolved. With no query level open, the binder panicked at
        // the base.
        (
            "VALUES (1) ORDER BY zz + 1",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "VALUES (1) ORDER BY t.a + 1",
            Expect::Err(
                "42P01",
                "missing FROM-clause entry for table \"t\"",
                "",
                "",
            ),
        ),
        (
            "(SELECT 1) ORDER BY a + 1",
            Expect::Err("42703", "column \"a\" does not exist", "", ""),
        ),
        (
            "(SELECT a FROM t) ORDER BY zz + 1",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY zz + 1",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY nosuch(1)",
            Expect::Err(
                "42883",
                "function nosuch(integer) does not exist",
                "",
                "No function matches the given name and argument types. You might need to add explicit type casts.",
            ),
        ),
        (
            "SELECT 1 AS a UNION SELECT 2 ORDER BY t.a",
            Expect::Err(
                "42P01",
                "missing FROM-clause entry for table \"t\"",
                "",
                "",
            ),
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY t.a",
            Expect::Err(
                "42P01",
                "missing FROM-clause entry for table \"t\"",
                "",
                "",
            ),
        ),
        (
            "VALUES (1) ORDER BY zz",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        // The expression's own fault comes first wherever the aggregate is
        // written in it (card C-2e, Work 4, step 2): PG17 transforms the
        // whole item (`transformSortClause`, `transformExpr`) before the
        // set operation's refusal, so `zz` fails first there too. Read from
        // the sources, not observed on 17.11.
        (
            "SELECT 1 UNION SELECT 2 ORDER BY count(*) + zz",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "VALUES (1) ORDER BY count(*) + zz",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "(SELECT 1) ORDER BY count(*) + zz",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        // An output column's position and name over a set operation, as PG
        // 17.11 refuses them (`findTargetlistEntrySQL92`); two output columns
        // of one name are 42702 before the inputs are looked at.
        (
            "SELECT 1 AS a UNION SELECT 2 ORDER BY 2",
            Expect::Err(
                "42P10",
                "ORDER BY position 2 is not in select list",
                "",
                "",
            ),
        ),
        (
            "SELECT 1 AS x, 2 AS x UNION SELECT 3, 4 ORDER BY x",
            Expect::Err("42702", "ORDER BY \"x\" is ambiguous", "", ""),
        ),
        // LIMIT over a VALUES list, as at the base.
        (
            "VALUES (1) LIMIT count(*)",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in LIMIT",
                "",
                "",
            ),
        ),
        // A column reference in a top-level VALUES row, where no query level
        // is open: not found, by one part, by two and by three or four
        // (17.11, `c2e3.out`, g2, g3 and g21, and `c2e5.out`, m8).
        (
            "VALUES (zz)",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "VALUES (t.a)",
            Expect::Err(
                "42P01",
                "missing FROM-clause entry for table \"t\"",
                "",
                "",
            ),
        ),
        (
            "VALUES (ARRAY[zz])",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "VALUES (public.t.a)",
            Expect::Err(
                "42P01",
                "missing FROM-clause entry for table \"t\"",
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
    // An aggregate of a select list's or an ORDER BY's `ARRAY[…]` is allowed
    // (§2.6; 17.11, the drafter's S2 and S1).
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT ARRAY[count(*)] FROM t",
        Expect::Outputs(&[("array", "bigint[]")]),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT 1 FROM t ORDER BY ARRAY[count(*)]",
        Expect::Outputs(&[("?column?", "integer")]),
    );
    // The gate's mutant Y1 (card C-2d, follow-up C-2c-F5): a locking clause
    // in a lone parenthesized query binds, through two parentheses and in an
    // operand of a set operation that holds no clause of its own (17.11, the
    // gate's `pg/c2c.out`, T9a, T9b, T9d).
    for sql in [
        "(SELECT a FROM t FOR UPDATE)",
        "SELECT * FROM ((SELECT a FROM t FOR UPDATE)) s",
        "(SELECT * FROM (SELECT a FROM t FOR UPDATE) x) UNION SELECT a FROM u",
    ] {
        run(
            &c,
            "postgres",
            DEFAULT_PATH,
            sql,
            Expect::Outputs(&[("a", "integer")]),
        );
    }
    // Card C-2e, follow-up C-2d-F3 (17.11, the drafter's `C-2e-card/pg/`):
    // the ORDER BY of a body that is not one SELECT binds where it holds no
    // aggregate and, over a set operation, is an output column's position or
    // name (e58, g18); over a VALUES list or a parenthesized SELECT an
    // expression with no column is the sort key (e69 to e71, e85, g11, g12,
    // m1, m2), an expression subquery's aggregate is its own (e75), and a
    // bare name or a position is the output column's (e69, e70, m3, m4, g15).
    for sql in [
        "SELECT 1 AS a UNION SELECT 2 ORDER BY a DESC",
        "SELECT a FROM t UNION SELECT a FROM u ORDER BY 1 DESC NULLS LAST",
        "(SELECT a FROM t) ORDER BY a",
        "(SELECT a FROM t) ORDER BY 1",
    ] {
        run(
            &c,
            "postgres",
            DEFAULT_PATH,
            sql,
            Expect::Outputs(&[("a", "integer")]),
        );
    }
    for sql in [
        "VALUES (1),(0) ORDER BY column1 DESC",
        "VALUES (1),(0) ORDER BY 1",
        "VALUES (1) ORDER BY column1 DESC NULLS LAST",
        "VALUES (1) ORDER BY 1 + 1",
        "VALUES (1) ORDER BY (SELECT count(*) FROM t)",
        "VALUES (1) ORDER BY EXISTS (SELECT 1 FROM t)",
        "VALUES (1) ORDER BY (SELECT 1)",
    ] {
        run(
            &c,
            "postgres",
            DEFAULT_PATH,
            sql,
            Expect::Outputs(&[("column1", "integer")]),
        );
    }
    for sql in ["(SELECT 1) ORDER BY 1 + 1", "(SELECT 1) ORDER BY abs(1)"] {
        run(
            &c,
            "postgres",
            DEFAULT_PATH,
            sql,
            Expect::Outputs(&[("?column?", "integer")]),
        );
    }
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT 1 WHERE 1 IN (VALUES (1) ORDER BY column1)",
        Expect::Outputs(&[("?column?", "integer")]),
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
    // A parenthesized join on the right of a join: its inputs are the
    // level's own, each once, in FROM order, and OF names one of them (card
    // C-2d, D-2; 17.11, the drafter's NL1 to NL4).
    placed(
        "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.b) ON t.a = u.a FOR UPDATE",
        &[
            ("Update", "t", false),
            ("Update", "u", false),
            ("Update", "pt", false),
        ],
        &[],
    );
    placed(
        "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.b) ON t.a = u.a FOR UPDATE OF pt",
        &[("Update", "pt", false)],
        &[],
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
