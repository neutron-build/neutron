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
//! an aggregate in the ORDER BY of a VALUES list is refused by §4's 0A000,
//! where 17.11 fails at execution; the ORDER BY of a parenthesized query goes
//! to that query, as 17.11's does (card C-2f). The shapes that bind are rows
//! of the `run` calls after the table.
//!
//! Card C-2f (QUEUE rows C-2e-F2 and C-2e-F3; verdict C-2e, follow-ups F2 and
//! F3; 17.11 in `C-2f-card/pg/c2f.out` to `c2f5.out` and the C-2e gate's
//! `g2e.out`, `g2e2.out`): a VALUES source of INSERT with an ORDER BY, a
//! LIMIT, an OFFSET, a FETCH or a locking clause is a general query, its
//! clauses bound and recorded, and a DEFAULT in it is 42601; a query's own
//! locking clause over a VALUES body is 0A000 `%s cannot be applied to
//! VALUES`; an ORDER BY over a parenthesized query goes to the innermost
//! query of the parentheses, a second one being 42601; the ORDER BY
//! expression of a VALUES list or of a set operation sees the output columns
//! in a level of its own, a fault of its own coming first, a nested aggregate
//! 42803; a number that is not an int4 is 42601, a negative position 42P10;
//! an aggregate in OFFSET names OFFSET; the INSERT target is unreachable by
//! name from the source; and an aggregate whose argument holds a subquery
//! with columns of its own binds. The rows that bind are in the `run` calls.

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
        // not allowed` (`insertSelectOptions`): here the same, the clause
        // going to the inner query (card C-2f, follow-up C-2e-F3; e50).
        (
            "(VALUES (1) ORDER BY 1) ORDER BY count(*)",
            Expect::Err("42601", "multiple ORDER BY clauses not allowed", "", ""),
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
        // Here, as on 17.11, the clause goes to the SELECT (card C-2f, follow-up C-2e-F3).
        // The three that run are among the `run` calls after the table.
        (
            "(SELECT a FROM t) ORDER BY count(*)",
            Expect::Err(
                "42803",
                "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        (
            "(SELECT 1 ORDER BY 1) ORDER BY count(*)",
            Expect::Err("42601", "multiple ORDER BY clauses not allowed", "", ""),
        ),
        // An ORDER BY expression of such a body is bound in a level of its own
        // over the body's output columns (card C-2f, follow-up C-2e-F3), and a
        // fault of its own comes first (17.11, the same): a column is not
        // found, a qualified one's entry is missing, a function is not
        // resolved. With no query level open, the binder panicked at the base.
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
        // Card C-2f, follow-up C-2e-F2 (verdict C-2e's S3; 17.11,
        // `C-2f-card/pg/c2f.out` L01, L04, L05 and L07, `c2f4.out` F01, F05
        // and F06, `c2f5.out` K01): a query's own locking clause over a
        // VALUES body is 0A000 `%s cannot be applied to VALUES`, at the top
        // and in INSERT's source alike (D-6); INSERT's VALUES source with a
        // clause on it is a general query (D-5), so its ORDER BY names the
        // output columns, a DEFAULT in it is 42601 (D-7), and the list's
        // unknowns resolve as a query's do.
        (
            "VALUES (1) FOR UPDATE",
            Expect::Err("0A000", "FOR UPDATE cannot be applied to VALUES", "", ""),
        ),
        (
            "INSERT INTO t(a) VALUES (8) FOR UPDATE",
            Expect::Err("0A000", "FOR UPDATE cannot be applied to VALUES", "", ""),
        ),
        (
            "INSERT INTO u(a) VALUES (1) FOR SHARE",
            Expect::Err("0A000", "FOR SHARE cannot be applied to VALUES", "", ""),
        ),
        (
            "INSERT INTO u(a) VALUES (1) ORDER BY a",
            Expect::Err("42703", "column \"a\" does not exist", "", ""),
        ),
        (
            "INSERT INTO u(a, d) VALUES (1, DEFAULT) ORDER BY 1",
            Expect::Err("42601", "DEFAULT is not allowed in this context", "", ""),
        ),
        (
            "INSERT INTO u(a) VALUES (1) ORDER BY count(*)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "INSERT INTO u(a) VALUES (1, 2) LIMIT 1",
            Expect::Err("42601", "INSERT has more expressions than target columns", "", ""),
        ),
        (
            "INSERT INTO t(a) VALUES ('1') LIMIT 1",
            Expect::Err(
                "42804",
                "column \"a\" is of type integer but expression is of type text",
                "",
                "You will need to rewrite or cast the expression.",
            ),
        ),
        // Card C-2f, follow-up C-2e-F3 (verdict C-2e's T-6, T-7 and NIT-5,
        // NIT-7; 17.11, the C-2e drafter's `C-2e-card/pg/c2e.out` e42 and
        // `c2e3.out` g8, g10, the C-2e gate's `g2e.out` G1 to G3, G5, G6, G9
        // and G10, `g2e2.out` P2 to P4, P7, P8, P15, P17, P19 and U1, and
        // `C-2f-card/pg/c2f4.out` P42, P43 and F06; the C-2f gate's
        // `gate2.out` Y04): the ORDER BY of a body that is not one SELECT
        // ends as 17.11 ends it. An ORDER BY over a parenthesized query goes
        // to the innermost query of the parentheses, a second one being 42601
        // (D-9 (a)); the ORDER BY expression of a VALUES list or of a set
        // operation sees the output columns in a level of its own, and a fault
        // of its own comes first (D-9 (b) to (d)); a number that is not an
        // int4 is 42601 and a negative position is 42P10 (D-9 (e)); an
        // aggregate in OFFSET names OFFSET (D-10); the INSERT target cannot
        // be reached by name from a VALUES row (NIT-7); and an aggregate whose
        // argument holds a subquery with columns or an aggregate of its own
        // binds, one nested in another's arguments being 42803 (D-11).
        (
            "SELECT a FROM t UNION SELECT a FROM u ORDER BY a + 1",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "SELECT 1 AS a UNION SELECT 2 ORDER BY sum(a)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        (
            "VALUES (1) ORDER BY column1 + count(*)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "(SELECT a FROM t) ORDER BY a + count(*)",
            Expect::Err(
                "42803",
                "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        (
            "(SELECT a FROM t ORDER BY 1) ORDER BY 1",
            Expect::Err("42601", "multiple ORDER BY clauses not allowed", "", ""),
        ),
        (
            "(((VALUES (1) ORDER BY 1)) ORDER BY 1)",
            Expect::Err("42601", "multiple ORDER BY clauses not allowed", "", ""),
        ),
        (
            "VALUES (1) ORDER BY count(count(*))",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
        ),
        (
            "SELECT 1 UNION SELECT 2 ORDER BY count(count(*))",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
        ),
        (
            "(SELECT 1) ORDER BY count(count(*))",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
        ),
        (
            "VALUES (1) ORDER BY 99999999999999999999",
            Expect::Err("42601", "non-integer constant in ORDER BY", "", ""),
        ),
        (
            "SELECT 1 UNION SELECT 2 ORDER BY 18446744073709551616",
            Expect::Err("42601", "non-integer constant in ORDER BY", "", ""),
        ),
        (
            "VALUES (1) ORDER BY -1",
            Expect::Err("42P10", "ORDER BY position -1 is not in select list", "", ""),
        ),
        (
            "VALUES (1) ORDER BY -2147483648",
            Expect::Err("42601", "non-integer constant in ORDER BY", "", ""),
        ),
        (
            "VALUES (1) OFFSET count(*)",
            Expect::Err("42803", "aggregate functions are not allowed in OFFSET", "", ""),
        ),
        (
            "SELECT 1 OFFSET count(*)",
            Expect::Err("42803", "aggregate functions are not allowed in OFFSET", "", ""),
        ),
        (
            "INSERT INTO t(a) VALUES (t.a)",
            Expect::Err(
                "42P01",
                "invalid reference to FROM-clause entry for table \"t\"",
                "There is an entry for table \"t\", but it cannot be referenced from this part of the query.",
                "",
            ),
        ),
        (
            "INSERT INTO t(a) VALUES (public.t.a)",
            Expect::Err(
                "42P01",
                "invalid reference to FROM-clause entry for table \"t\"",
                "There is an entry for table \"t\", but it cannot be referenced from this part of the query.",
                "",
            ),
        ),
        (
            "INSERT INTO t(a) VALUES ((SELECT count(*) FROM u WHERE u.a = t.a))",
            Expect::Err(
                "42P01",
                "invalid reference to FROM-clause entry for table \"t\"",
                "There is an entry for table \"t\", but it cannot be referenced from this part of the query.",
                "",
            ),
        ),
        (
            "INSERT INTO t(a) VALUES (9) ORDER BY t.a",
            Expect::Err(
                "42P01",
                "invalid reference to FROM-clause entry for table \"t\"",
                "There is an entry for table \"t\", but it cannot be referenced from this part of the query.",
                "",
            ),
        ),
        (
            "INSERT INTO t(a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = (VALUES (count(*)::text))",
            Expect::Err("42803", "aggregate functions are not allowed in VALUES", "", ""),
        ),
        // Card C-2f, the sweep pilot's N-1 (D-11; 17.11, `C-2f-card/pg/c2f3.out` G01 to G05): the four that bind are among the `run` calls.
        (
            "SELECT (SELECT count((SELECT max(tv.i) FROM u))) FROM tv",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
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
    // Card C-2f, follow-up C-2e-F3, the rows that bind: the ORDER BY over
    // parentheses goes to the SELECT, which binds it as its own (e38, e44,
    // e40; 17.11 runs each), the SELECT's input names included (e42, G9, G10;
    // `c2e.out` e42, `g2e.out` G9 and G10), and the ORDER BY expression of a
    // VALUES list sees the list's output columns, as the sort key (e72,
    // `c2e.out`) or as an outer reference of its subquery (P17, `g2e2.out`).
    for (sql, expected) in [
        (
            "(SELECT 1) ORDER BY count(*)",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "((SELECT 1)) ORDER BY count(*)",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "(SELECT a FROM t GROUP BY a) ORDER BY count(*)",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "(SELECT a FROM t) ORDER BY a + 1",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "(SELECT a FROM t) ORDER BY t.a",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "(SELECT a FROM t) ORDER BY b",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "VALUES (1) ORDER BY (SELECT column1)",
            Expect::Outputs(&[("column1", "integer")]),
        ),
        (
            "VALUES (1),(0) ORDER BY column1 + 1",
            Expect::Outputs(&[("column1", "integer")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // e72: one sort key, an expression.
    {
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "VALUES (1),(0) ORDER BY column1 + 1",
        )
        .unwrap();
        let query = s.query.as_ref().unwrap();
        assert_eq!(query.order_by.len(), 1, "e72: one sort key");
        assert!(
            !matches!(
                query.order_by[0].expr.head,
                nucleus_sql::Head::Column { .. }
            ),
            "e72: the key is an expression, found {:?}",
            query.order_by[0].expr.head
        );
    }
    // NIT-5's USAGE pair (17.11, `g2e2.out` U1): as `r1`, which holds no USAGE
    // on `ps`, a reference of three parts with no query level open is denied
    // for the schema, the USAGE asked before the entry is missed.
    run(
        &c,
        "r1",
        DEFAULT_PATH,
        "VALUES (ps.x.a)",
        Expect::Err("42501", "permission denied for schema ps", "", ""),
    );
    // Card C-2f, follow-up C-2e-F2, the rows that bind: the general VALUES
    // source with its clauses in the bound statement (17.11, `g2e4.out` Q1 and
    // Q2, `C-2f-card/pg/c2f4.out` F02, F03, F08, `c2f5.out` K03), and a
    // locking clause pushed into a FROM subquery over a VALUES list, which
    // is not the query's own clause (`c2f.out` L02; the C-2f gate's
    // `gate.out` Z04, Z05).
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM (VALUES (1)) s FOR UPDATE",
        Expect::Outputs(&[("column1", "integer")]),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "INSERT INTO t(a) VALUES ('3'), (4) LIMIT 2",
        Expect::Outputs(&[]),
    );
    {
        let is_values = |s: &nucleus_sql::BoundStatement| -> usize {
            let nucleus_sql::SetExpr::Values(values) = &s.query.as_ref().unwrap().body else {
                panic!(
                    "{}: the source is not a VALUES list",
                    "general VALUES source"
                );
            };
            values.rows.len()
        };
        // Q1: two rows, the LIMIT bound.
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "INSERT INTO u(a) VALUES (1), (2) LIMIT 1",
        )
        .unwrap();
        assert_eq!(is_values(&s), 2, "Q1: two rows");
        assert!(s.query.as_ref().unwrap().limit.is_some(), "Q1: the limit");
        assert!(
            s.query.as_ref().unwrap().order_by.is_empty(),
            "Q1: no sort key"
        );
        // Q2: one sort key, descending, and the limit.
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "INSERT INTO u(a) VALUES (5), (6) ORDER BY 1 DESC LIMIT 1 RETURNING a",
        )
        .unwrap();
        let query = s.query.as_ref().unwrap();
        assert_eq!(query.order_by.len(), 1, "Q2: one sort key");
        assert!(query.order_by[0].desc, "Q2: descending");
        assert!(query.limit.is_some(), "Q2: the limit");
        assert_eq!(
            support::outputs(&s),
            vec![("a".to_owned(), "integer".to_owned())]
        );
        // F03: the key is an expression over the output columns.
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "INSERT INTO u(a) VALUES (3), (4) ORDER BY column1 + 1 DESC LIMIT 1 RETURNING a",
        )
        .unwrap();
        let query = s.query.as_ref().unwrap();
        assert_eq!(query.order_by.len(), 1, "F03: one sort key");
        assert!(query.order_by[0].desc, "F03: descending");
        assert!(
            !matches!(
                query.order_by[0].expr.head,
                nucleus_sql::Head::Column { .. }
            ),
            "F03: the key is an expression, found {:?}",
            query.order_by[0].expr.head
        );
        assert!(query.limit.is_some(), "F03: the limit");
        // F08: the OFFSET bound.
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "INSERT INTO u(a) VALUES (8) OFFSET 1 RETURNING a",
        )
        .unwrap();
        assert!(
            s.query.as_ref().unwrap().offset.is_some(),
            "F08: the offset"
        );
        // F02: FETCH's count bound as the limit.
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "INSERT INTO u(a) VALUES (1), (2) FETCH FIRST 1 ROWS ONLY RETURNING a",
        )
        .unwrap();
        assert!(s.query.as_ref().unwrap().limit.is_some(), "F02: the limit");
    }
    // Card C-2f, the sweep pilot's N-1 (D-11; 17.11, `C-2f-card/pg/c2f3.out`
    // G01 to G04): an aggregate whose argument holds a subquery with columns
    // or an aggregate of its own binds. Each gave XX000 at the base.
    for (sql, expected) in [
        (
            "SELECT count((SELECT max(v) FROM tv)) FROM tv",
            Expect::Outputs(&[("count", "bigint")]),
        ),
        (
            "SELECT count((SELECT v FROM tv LIMIT 1)) FROM tv",
            Expect::Outputs(&[("count", "bigint")]),
        ),
        (
            "SELECT max((SELECT max(i) FROM tv))",
            Expect::Outputs(&[("max", "integer")]),
        ),
        (
            "SELECT count((SELECT t2.v FROM tv t2 WHERE t2.i = tv.i LIMIT 1)) FROM tv",
            Expect::Outputs(&[("count", "bigint")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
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
