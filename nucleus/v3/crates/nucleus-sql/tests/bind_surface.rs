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
//!
//! Card C-2i (verdict C-2f's follow-ups F2, F3, F5 and T-7; 17.11 in
//! `~/.cache/nv3-review/gate-C-2f/pg/gf.out` and `gate3.out`): rows for the
//! five gate mutants that survived (G2, G7, H1, J1, J3); an aggregate over an
//! output column, in a subquery of the ORDER BY of a VALUES list, is the
//! VALUES refusal, since the reference is of the ORDER BY's own level (X07,
//! K08, K27); a parenthesized number in the ORDER BY of a VALUES list or of a
//! set operation is a position (X04, X05 and the code-reading rows); the
//! INSERT target is unreachable by a bare column from a VALUES row, with
//! 17.11's DETAIL (X01, Z4, L04), and reachable by its name in RETURNING
//! (X02); an aggregate whose argument reads a column beside a subquery's own
//! belongs to the subquery's level (Z01 binds, Z02 keeps 42803); and
//! `t_bind_cost_counts` bounds the range table and the record of the
//! aggregate towers by counts, never by a duration.
//!
//! Card C-2i's rework (verdict C-2i; PG 17.11, the C-2i gate's
//! `~/.cache/nv3-review/gate-C-2i/pg/g2i.out`): an aggregate's level counts
//! every column its arguments reference, a subquery's outer reads, a FROM
//! subquery's and a nested aggregate's arguments included (P1 to P7), so an
//! aggregate that reads an outer column through a subquery of its arguments
//! is that outer level's; an aggregate in the arguments is nested only when
//! it is of a level at or outside the written one and no column of the
//! arguments is of a level inside its own (N1 to N6); and a GROUP BY item by
//! position or by an output column's name is the select item's expression,
//! bound once, its towers bounded in `t_bind_cost_counts`.
//!
//! Card C-2q: `t_operator_pairs`, every ordered pair of the operators the binder
//! accepts by the levels of PG17's gram.y, and `t_operator_grouping`, what the
//! grouping decides on 17.11.
//!
//! Card C-2p: `t_limit_options`, the row-limit options and the words of the locking
//! clauses, and `t_limit_scope`, what a LIMIT or OFFSET count reads.
//!
//! Card C-2s: `t_aggregate_place`, every clause crossed with every clause of a subquery
//! in it and each kind of aggregate argument, and `t_aggregate_level`, what follows from
//! the query an aggregate belongs to; with NOT IN's refusal and its NOT; and
//! `t_subquery_twice`, which two writings of a subquery are one expression.

// Test code: its helpers may unwrap and panic (PLAN-v3 §6.1).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use support::{DEFAULT_PATH, Expect, MemCatalog, run};

const NO_FUNCTION: &str = "No function matches the given name and argument types. You might need to add explicit type casts.";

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
        // unknowns resolve as a query's do. Card C-2i (D-8; draft 4 §3.8;
        // 17.11, `c2f.out` L04 and the C-2f gate's `gate3.out` Z4): L04's
        // 42703 carries 17.11's DETAIL, which the row left out at the base.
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
            Expect::Err(
                "42703",
                "column \"a\" does not exist",
                "There is a column named \"a\" in table \"u\", but it cannot be referenced from this part of the query.",
                "",
            ),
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
        // Card C-2i, follow-up C-2f-F2 (verdict C-2f's Mutation evidence, the
        // gate's six survivors; PG 17.11, the C-2f gate's `pg/gate3.out`):
        // the rows of the five that no row pinned, each observed there.
        // Z1 is G2: the outputs of the level the ORDER BY expression binds
        // in do not shadow a subquery's own column of the same name.
        (
            "VALUES (1) ORDER BY (SELECT column1 FROM (SELECT 'x'::text AS column1) s) + 1",
            Expect::Err(
                "42883",
                "operator does not exist: text + integer",
                "",
                "No operator matches the given name and argument types. You might need to add explicit type casts.",
            ),
        ),
        // Z5 and Z7 are G7: two sibling aggregates in the item are not one
        // nested in the other, so each item ends as its body's rule says (17.11
        // gives XX000 at execution for Z5, P42's class; Z7's 0A000 as here).
        (
            "VALUES (1) ORDER BY count(*) + count(*)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "SELECT 1 UNION SELECT 2 ORDER BY count(*) + count(*)",
            Expect::Err(
                "0A000",
                "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                "Only result column names can be used, not expressions or functions.",
                "Add the expression/function to every SELECT, or move the UNION into a FROM clause.",
            ),
        ),
        // Z8 is H1: a query's own locking clause refuses a VALUES body through
        // parentheses, as 17.11's `transformValuesClause` does.
        (
            "(VALUES (1)) FOR UPDATE",
            Expect::Err("0A000", "FOR UPDATE cannot be applied to VALUES", "", ""),
        ),
        // Card C-2i, follow-up C-2f-F5 (verdict C-2f's ESCALATE 3; PG 17.11,
        // the C-2f gate's `pg/gf.out` X01, X02, X04 and X05, and `pg/gate3.out`
        // Z4; draft 4 §3.8). (a) The INSERT target is unreachable by a bare
        // column of it from a VALUES row on the row path too (X01), as a
        // general VALUES source's was (Z4, J3), each with 17.11's DETAIL: the
        // binder gave 42703 without it, and bound X01 to the target's column
        // at the base.
        (
            "INSERT INTO t(a) VALUES (a)",
            Expect::Err(
                "42703",
                "column \"a\" does not exist",
                "There is a column named \"a\" in table \"t\", but it cannot be referenced from this part of the query.",
                "",
            ),
        ),
        (
            "INSERT INTO t(a) VALUES (a) LIMIT 1",
            Expect::Err(
                "42703",
                "column \"a\" does not exist",
                "There is a column named \"a\" in table \"t\", but it cannot be referenced from this part of the query.",
                "",
            ),
        ),
        // (c) A parenthesized number in the ORDER BY of a VALUES list or of a
        // set operation is a position, as PG17's grammar keeps no node for
        // parentheses (X04, X05: observed). By the same rule, from observed
        // pairs of the unparenthesized forms (P9's 42P10, P7's 42601; code
        // reading on both sides, not run): `-(1)` is `-1`, `- -1` is `1`, and
        // a number past int4 in parentheses is 42601.
        (
            "VALUES (1) ORDER BY (2)",
            Expect::Err(
                "42P10",
                "ORDER BY position 2 is not in select list",
                "",
                "",
            ),
        ),
        (
            "VALUES (1) ORDER BY -(1)",
            Expect::Err(
                "42P10",
                "ORDER BY position -1 is not in select list",
                "",
                "",
            ),
        ),
        (
            "VALUES (1) ORDER BY (99999999999999999999)",
            Expect::Err("42601", "non-integer constant in ORDER BY", "", ""),
        ),
        // Card C-2i, follow-up C-2f-F3 (verdict C-2f's follow-up; PG 17.11,
        // the C-2f gate's `pg/gf.out` X07: XX000 `Aggref found in non-Agg plan
        // node` at execution, P42's class; `probe-src/zz_gate2_probe.rs` K08
        // and K27, not observed on 17.11, which bound at the base): an output
        // column's reference is of the ORDER BY's own level, so an aggregate
        // over it in a subquery of the item belongs to that level, and the
        // VALUES refusal applies (D-4).
        (
            "VALUES (1) ORDER BY (SELECT max(column1))",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "VALUES (1) ORDER BY (SELECT max(column1) FROM t GROUP BY a HAVING max(column1) > 0 LIMIT 1)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        (
            "VALUES (1) ORDER BY (SELECT (SELECT max(column1) FROM t) FROM u LIMIT 1)",
            refused!("aggregates in the ORDER BY of VALUES"),
        ),
        // Card C-2i, follow-up C-2f-T7 (verdict C-2f's T-7; PG 17.11,
        // `C-2f-card/gate/pg/gate.out` Z02): an aggregate whose only column
        // is an outer one belongs to that outer level, which groups it, so
        // `t.b` is ungrouped, as at the base. Z01, the mixed-level pair, binds:
        // among the `run` calls.
        (
            "SELECT t.b, (SELECT count(t.a) FROM u) FROM t",
            Expect::Err(
                "42803",
                "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        // Card C-2i, rework R1 (verdict C-2i; PG 17.11, the C-2i gate's
        // `pg/g2i.out` P1 to P4): an aggregate's level is the innermost level
        // of any column its arguments reference, a subquery's reading of an
        // outer column included, as PG17's `check_agg_arguments_walker` reads
        // a Var by its `varlevelsup` less the subquery levels it is under. So
        // an aggregate that reads `t` only through a subquery of its arguments
        // is the outer level's, and `t.b` beside it is ungrouped. At the
        // card's tip the walk read the arguments' own nodes only, and P1 to
        // P3 bound, the aggregate one level too deep (the base refused them).
        (
            "SELECT t.b, (SELECT count((SELECT t.a)) FROM u) FROM t",
            Expect::Err(
                "42803",
                "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        (
            "SELECT t.b, (SELECT count((SELECT t.a FROM u u2 LIMIT 1)) FROM u) FROM t",
            Expect::Err(
                "42803",
                "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        (
            "SELECT t.b, (SELECT count(EXISTS (SELECT 1 WHERE t.a = 1)) FROM u) FROM t",
            Expect::Err(
                "42803",
                "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        // The same rule (PG 17.11, `check_agg_arguments_walker`, and the C-2i
        // re-gate's `~/.cache/nv3-review/regate-C-2i/pg/r2i.out` P5 and P6,
        // each 42803 there as the two rows below expect; card C-2l, verdict
        // C-2i's NIT 2): the walker
        // enters a subquery's range table (`query_tree_walker` with
        // `range_table_walker`), so a column a FROM subquery of the
        // arguments' subquery reads places the aggregate; and it descends into
        // a nested aggregate's arguments ("Continue and descend into
        // subtree"), so one of a deeper level, which nests nothing, still
        // places this aggregate by the outer column its own argument reads.
        (
            "SELECT t.b, (SELECT count((SELECT x FROM (SELECT t.a AS x) s)) FROM u) FROM t",
            Expect::Err(
                "42803",
                "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        (
            "SELECT t.b, (SELECT count((SELECT (SELECT max(u2.a + t.a)) FROM u u2 LIMIT 1)) FROM u) FROM t",
            Expect::Err(
                "42803",
                "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        // Card C-2i, follow-up C-2i-F1 (verdict C-2i; PG 17.11, the C-2i
        // gate's `pg/g2i.out` N2, N3, N5 and N6, each 42803 there and here):
        // an aggregate in the arguments is nested when it is of a level at or
        // outside the written one and no column of the arguments is of a level
        // inside its own. N1, where `u.a` is, binds: among the `run` calls
        // below. The last is N1's shape with `t.b` beside it: the inner
        // aggregate is the outer level's, so the outer level is grouped (PG
        // 17.11, the C-2i re-gate's
        // `~/.cache/nv3-review/regate-C-2i/pg/r2i.out` N17: 42803 `t.b`, as
        // the row expects; card C-2l, verdict C-2i's NIT 2).
        (
            "SELECT (SELECT count(t.a + max(u.a)) FROM u) FROM t",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
        ),
        (
            "SELECT count((SELECT max(t.a) FROM u)) FROM t",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
        ),
        (
            "SELECT (SELECT count((SELECT max(t.a) FROM u u2)) FROM u) FROM t",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
        ),
        (
            "SELECT (SELECT sum((SELECT count(u.a + t.a) FROM u u2)) FROM u) FROM t",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
        ),
        (
            "SELECT t.b, (SELECT count(u.a + (SELECT max(t.a))) FROM u) FROM t",
            Expect::Err(
                "42803",
                "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        // Follow-up C-2i-F7 (verdict C-2i's Mutants, the survivor OWN2-A: the
        // outermost nested aggregate kept, not the innermost, uncaught there;
        // card C-2l): two aggregates nested in either order are each refused
        // by the innermost one, as the rows above say. PG 17.11: the same
        // (`~/.cache/nv3-review/regate2-C-2i/pg/g2.out` A1 and A2).
        (
            "SELECT (SELECT count(max(t.a) + max(u.a)) FROM u) FROM t",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
        ),
        (
            "SELECT (SELECT count(max(u.a) + max(t.a)) FROM u) FROM t",
            Expect::Err("42803", "aggregate function calls cannot be nested", "", ""),
        ),
        // §2.6, draft 4 (card C-2k): an aggregate fails with 42803 where its level
        // forbids one, RETURNING named as OFFSET is.
        (
            "SELECT 1 FROM t OFFSET count(*)",
            Expect::Err("42803", "aggregate functions are not allowed in OFFSET", "", ""),
        ),
        (
            "INSERT INTO u(a) VALUES (1) RETURNING count(*)",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in RETURNING",
                "",
                "",
            ),
        ),
        (
            "UPDATE u SET a = 1 RETURNING count(*)",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in RETURNING",
                "",
                "",
            ),
        ),
        (
            "DELETE FROM u RETURNING count(*)",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in RETURNING",
                "",
                "",
            ),
        ),
        // By the rule; not observed (§2.6's aggregate level, PG manual §4.2.7: an
        // aggregate belongs to the innermost level of the variables in its arguments,
        // the subquery's here, so RETURNING forbids nothing): card C-2k, D-4 and T-6.
        (
            "INSERT INTO u(a) VALUES (1) RETURNING (SELECT count(*) FROM t)",
            Expect::Outputs(&[("count", "bigint")]),
        ),
        // Verdict C-2k, row 7 (§2.6; PG 17.11, observed): an aggregate written in RETURNING
        // after a subquery is RETURNING's own still, the clause being restored once the
        // subquery is bound (the gate's O9).
        (
            "INSERT INTO u VALUES (1) RETURNING (SELECT 1), count(a)",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in RETURNING",
                "",
                "",
            ),
        ),
        (
            "INSERT INTO u VALUES (1) RETURNING (SELECT count(*) FROM t), count(*)",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in RETURNING",
                "",
                "",
            ),
        ),
        (
            "UPDATE u SET a = 1 RETURNING (SELECT 1), count(*)",
            Expect::Err(
                "42803",
                "aggregate functions are not allowed in RETURNING",
                "",
                "",
            ),
        ),
        // §4, draft 4 (card C-2k): the locking clauses' restrictions in PG17's order
        // (`CheckSelectLocking`), a clause pushed into a FROM subquery, an operand's own
        // clause after the set operation's, the nullable side (which binds), and the
        // forms outside the slice by name.
        (
            "SELECT 1 FROM t GROUP BY a HAVING true FOR UPDATE",
            lock_restricted!("FOR UPDATE", "GROUP BY clause"),
        ),
        (
            "SELECT * FROM (SELECT a FROM t) s FOR UPDATE OF s",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "(SELECT zz FROM t FOR UPDATE) UNION SELECT a FROM u",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "(SELECT a FROM t) UNION (SELECT zz FROM u FOR UPDATE)",
            lock_restricted!("FOR UPDATE", "UNION/INTERSECT/EXCEPT"),
        ),
        (
            "(SELECT zz FROM t) UNION (SELECT a FROM u FOR UPDATE)",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT t.a FROM t LEFT JOIN u ON true FOR UPDATE",
            Expect::Outputs(&[("a", "integer")]),
        ),
        ("SELECT ROW(a, b) FROM t", refused!("row constructors")),
        ("SELECT ARRAY(SELECT a FROM t)", refused!("ARRAY subqueries")),
        (
            "SELECT INTERVAL '1-2' YEAR TO MONTH",
            refused!("INTERVAL with fields"),
        ),
        ("SELECT INTERVAL '1' SECOND(3)", refused!("INTERVAL with fields")),
        (
            "SELECT '1-2'::interval year to month",
            refused!("type interval year to month"),
        ),
        ("SELECT CAST('1' AS interval day)", refused!("type interval day")),
        ("SELECT '1'::interval second(3)", refused!("type interval second(3)")),
        // After a subquery it is a syntax error here as in PG17 (`syntax error at or
        // near "WITH"`); the pin's own text.
        (
            "SELECT * FROM (SELECT 1) WITH ORDINALITY",
            Expect::Err(
                "42601",
                "Expected: end of statement, found: WITH at Line: 1, Column: 26",
                "",
                "",
            ),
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
                order_expr(&query.order_by[0].key).head,
                nucleus_sql::Head::Column { .. }
            ),
            "e72: the key is an expression, found {:?}",
            order_expr(&query.order_by[0].key).head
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
                order_expr(&query.order_by[0].key).head,
                nucleus_sql::Head::Column { .. }
            ),
            "F03: the key is an expression, found {:?}",
            order_expr(&query.order_by[0].key).head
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
    // Card C-2i (17.11, the C-2f gate's `pg/gate3.out` Z2 and Z3, `pg/gf.out`
    // X02, X05 and X07): the rows that bind. C-2f-F2: the mutant J1's pair, a
    // set operation's ORDER BY key that is one output column through
    // parentheses, and G2's control, an int4 `column1` of the subquery's own.
    // C-2f-F5: a parenthesized number in range is a position (X05, observed;
    // `- -1` and the set operation's `(1)`: code reading, not run), and
    // RETURNING reaches the target by its name (X02), which was 42P01
    // `missing FROM-clause entry for table "t"` at the base. C-2f-T7 (PG
    // 17.11, `C-2f-card/gate/pg/gate.out` Z01): the aggregate is the
    // subquery's own level's, so the outer level is not grouped and `t.b`
    // binds beside it; 42803 at the base.
    for (sql, expected) in [
        (
            "VALUES (1) ORDER BY (SELECT column1 FROM (SELECT 5 AS column1) s) + 1",
            Expect::Outputs(&[("column1", "integer")]),
        ),
        (
            "SELECT 1 AS a UNION SELECT 2 ORDER BY (a)",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "VALUES (1) ORDER BY (1)",
            Expect::Outputs(&[("column1", "integer")]),
        ),
        (
            "VALUES (1) ORDER BY - -1",
            Expect::Outputs(&[("column1", "integer")]),
        ),
        (
            "SELECT 1 AS a UNION SELECT 2 ORDER BY (1)",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "INSERT INTO t(a) VALUES (2) RETURNING t.a",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT t.b, (SELECT count(t.a + u.a) FROM u) FROM t ORDER BY 1",
            Expect::Outputs(&[("b", "text"), ("count", "bigint")]),
        ),
        // Card C-2i, rework R1 and follow-up C-2i-F1 (verdict C-2i; PG
        // 17.11, the C-2i gate's `pg/g2i.out` P4 and P7, which run there, and
        // N1, which runs there with sum 2): an aggregate whose argument reads
        // a column of its own level beside a subquery's outer column stays in
        // its own level (P4), one that reads an outer column only through a
        // subquery of its arguments is that outer level's, grouping no column
        // beside it (P7), and an outer level's aggregate inside an inner
        // one's arguments, over a column of the inner level, is not nested
        // (N1: 42803 at the base and at the card's tip). The last is N1's
        // shape without the `+` (PG 17.11, the C-2i re-gate's
        // `~/.cache/nv3-review/regate-C-2i/pg/r2i.out` N16: it runs, `count`
        // 1; card C-2l, verdict C-2i's NIT 2).
        (
            "SELECT t.b, (SELECT count(u.a + (SELECT t.a)) FROM u) FROM t",
            Expect::Outputs(&[("b", "text"), ("count", "bigint")]),
        ),
        (
            "SELECT (SELECT count((SELECT t.a)) FROM u) FROM t",
            Expect::Outputs(&[("count", "bigint")]),
        ),
        (
            "SELECT (SELECT sum(u.a + count(t.a)) FROM u) FROM t",
            Expect::Outputs(&[("sum", "numeric")]),
        ),
        (
            "SELECT (SELECT count(u.a + (SELECT max(t.a))) FROM u) FROM t",
            Expect::Outputs(&[("count", "bigint")]),
        ),
        // Follow-up C-2i-F7 (verdict C-2i's Mutants, the survivor OWN-2:
        // every range-table entry walked in an aggregate's level, not only
        // those its arguments' subqueries open, uncaught there; card C-2l):
        // the entries of the outer queries, a FROM subquery's included,
        // place no aggregate, so only the constant aggregate's own level is
        // grouped and the statement binds. PG 17.11 runs it, three rows of 2
        // (`~/.cache/nv3-review/regate2-C-2i/pg/g4.out` OF10); the mutant
        // refuses it, 42803 `u.a`.
        (
            "SELECT (SELECT (SELECT u.a + (SELECT count(1) FROM u u3) FROM u LIMIT 1) FROM u u2 LIMIT 1) FROM (SELECT x.a FROM (SELECT t.a FROM t) x) s",
            Expect::Outputs(&[("?column?", "bigint")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // The three positions read through parentheses and minuses are the output
    // column's key, as `ORDER BY 1`'s is: a reference that is no relation's.
    // Over a VALUES list no function is called, where `- -1` called `int4um`
    // as an expression at the base (the set operation's own equality, the
    // UNION's `int4eq`, is not the key's).
    for sql in [
        "VALUES (1) ORDER BY (1)",
        "VALUES (1) ORDER BY - -1",
        "SELECT 1 AS a UNION SELECT 2 ORDER BY (1)",
    ] {
        let s = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        let keys = &s.query.as_ref().unwrap().order_by;
        assert_eq!(keys.len(), 1, "{sql}: one sort key");
        assert!(
            matches!(
                &order_expr(&keys[0].key).head,
                nucleus_sql::Head::Column { rte, .. } if *rte == usize::MAX
            ),
            "{sql}: the key is the output column's, found {:?}",
            order_expr(&keys[0].key).head
        );
        if sql.starts_with("VALUES") {
            assert!(
                s.privileges.functions.is_empty(),
                "{sql}: no function, found {:?}",
                s.privileges.functions
            );
        }
    }
    // X02: the output column is the target's own, with its relation and
    // attribute number (§1.1 item 4).
    {
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "INSERT INTO t(a) VALUES (2) RETURNING t.a",
        )
        .unwrap();
        let t = support::relation_id(&c, support::PUBLIC, "t");
        assert_eq!(s.outputs.len(), 1, "X02: one output column");
        assert_eq!(s.outputs[0].relation, Some(t), "X02: the column is t.a");
        assert_eq!(s.outputs[0].attno, Some(1), "X02: the column is t.a");
    }

    // Card C-2i, follow-up C-2i-F2 (verdict C-2i; PG17
    // `transformGroupClauseExpr`, whose `findTargetlistEntrySQL92` gives the
    // targetlist entry and transforms nothing again): a GROUP BY item by
    // position or by an output column's name is the select item's expression,
    // bound once, and the select list takes that binding. The range table
    // holds one entry per FROM item (at the card's tip: `t`, `u`, `u`, the
    // second `u` read by nothing), and the group key and the select list's
    // item are the one expression (at that tip: two equal copies, the
    // second's column references the select list's). The tower counts are in
    // `t_bind_cost_counts`, and its node counts in `t_bind_cost_nodes`.
    //
    // Card C-2l (verdict C-2i's ESCALATE E1: each grouped level of a tower
    // of nested grouped queries held the level below twice, as the group key
    // and as the select list's item): the group key is that select item
    // itself, a reference to it by its place in the select list, and no
    // second copy of its expression. The statement holds one expression,
    // bound once in GROUP BY's clause, and the walks read it once, at the
    // group key's place. At C-2i's tip `column_refs()` listed the column
    // twice.
    {
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "SELECT (SELECT a FROM u LIMIT 1) FROM t GROUP BY 1",
        )
        .unwrap();
        assert_eq!(support::rte_names(&s), vec!["t".to_owned(), "u".to_owned()]);
        let nucleus_sql::SetExpr::Select(select) = &s.query.as_ref().unwrap().body else {
            panic!("not one SELECT");
        };
        let [key] = select.group_by.as_slice() else {
            panic!("one GROUP BY item");
        };
        assert_eq!(
            select.group_key(key),
            Some(&select.select_list[0].expr),
            "the group key is the select list's item, by reference"
        );
        assert!(
            matches!(
                key,
                nucleus_sql::GroupKey::SelectItem { item: 0, ty } if ty.oid == nucleus_sql::types::INT4
            ),
            "a reference to item 0, grouped by as bound: {key:?}"
        );
        assert_eq!(
            support::outputs(&s),
            vec![("a".to_owned(), "integer".to_owned())],
            "the output column is the select list's"
        );
        // The one `u` entry is read once, by the subquery's own select list,
        // whose clause the reference keeps.
        let select_list = nucleus_sql::Clause::SelectList;
        assert_eq!(
            s.column_refs(),
            vec![(1, 1, "a".to_owned(), select_list)],
            "one entry, read once"
        );
    }
    // The key's expression being a column of the level, the statement holds
    // one reference, in the select list's clause, where it was bound once
    // (card C-2n, D-4: GROUP BY is bound after the select list and refers to it).
    for (sql, rte, attno, name) in [
        ("SELECT a + 1 AS x FROM t GROUP BY x", 0usize, 1u16, "a"),
        ("SELECT v FROM tv GROUP BY 1", 0, 1, "v"),
    ] {
        let s = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        let refs = s.column_refs();
        assert_eq!(
            refs,
            vec![(rte, attno, name.to_owned(), nucleus_sql::Clause::SelectList)],
            "{sql}: one reference, in the select list's clause"
        );
    }
    // A reference is to the select item's place in the select list, which a
    // wildcard's columns shift: `*` gives the three of `t`, so the item `x`
    // lies at place 3, not at its projection's index 1 (card C-2l; PG 17.11
    // runs the statement, `~/.cache/nv3-review/c2i-e1-fix/pg/e1fix.out` X-02).
    {
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "SELECT *, 1 AS x FROM t GROUP BY a, b, c, x",
        )
        .unwrap();
        assert_eq!(
            support::outputs(&s),
            vec![
                ("a".to_owned(), "integer".to_owned()),
                ("b".to_owned(), "text".to_owned()),
                ("c".to_owned(), "bigint".to_owned()),
                ("x".to_owned(), "integer".to_owned())
            ]
        );
        let nucleus_sql::SetExpr::Select(select) = &s.query.as_ref().unwrap().body else {
            panic!("not one SELECT");
        };
        let [a, b, c, x] = select.group_by.as_slice() else {
            panic!("four GROUP BY items");
        };
        for (key, attno) in [(a, 1u16), (b, 2), (c, 3)] {
            assert!(
                matches!(
                    key,
                    nucleus_sql::GroupKey::Expr(expr)
                        if matches!(&expr.head, nucleus_sql::Head::Column { rte: 0, attno: at, .. } if *at == attno)
                ),
                "an input column: {key:?}"
            );
        }
        assert!(
            matches!(
                x,
                nucleus_sql::GroupKey::SelectItem { item: 3, ty } if ty.oid == nucleus_sql::types::INT4
            ),
            "the item after the wildcard's three columns, by its place: {x:?}"
        );
        assert_eq!(select.select_list.len(), 4);
        assert!(
            select.is_group_key(3) && !select.is_group_key(0) && !select.is_group_key(2),
            "the fourth item alone is a group key"
        );
    }
    // Two GROUP BY items naming one select item both refer to it: the second
    // binds nothing again, and each is read as a grouping column, as at
    // C-2i's tip (card C-2l; PG 17.11 runs the statement, the E1 fix
    // drafter's `~/.cache/nv3-review/c2i-e1-fix/pg/e1fix.out` X-04).
    {
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "SELECT a FROM t GROUP BY 1, 1",
        )
        .unwrap();
        let nucleus_sql::SetExpr::Select(select) = &s.query.as_ref().unwrap().body else {
            panic!("not one SELECT");
        };
        assert_eq!(select.group_by.len(), 2, "two GROUP BY items");
        for key in &select.group_by {
            assert!(
                matches!(
                    key,
                    nucleus_sql::GroupKey::SelectItem { item: 0, ty } if ty.oid == nucleus_sql::types::INT4
                ),
                "both refer to item 0: {key:?}"
            );
        }
        // A grouping column per item, as at C-2i's tip.
        assert_eq!(select.group_columns, vec![(0, 1), (0, 1)]);
        assert_eq!(
            s.column_refs(),
            vec![(0, 1, "a".to_owned(), nucleus_sql::Clause::SelectList)],
            "the column is read once"
        );
    }
    // An item of GROUP BY's own, an input column's reference, stands beside a
    // reference: it stays an expression, and the select list's own item for
    // that column is its own binding, as at the base (card C-2l; PG 17.11
    // runs the statement, the same file's X-05).
    {
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "SELECT a, b FROM t GROUP BY 1, b",
        )
        .unwrap();
        let nucleus_sql::SetExpr::Select(select) = &s.query.as_ref().unwrap().body else {
            panic!("not one SELECT");
        };
        let [first, second] = select.group_by.as_slice() else {
            panic!("two GROUP BY items");
        };
        assert!(
            matches!(
                first,
                nucleus_sql::GroupKey::SelectItem { item: 0, ty } if ty.oid == nucleus_sql::types::INT4
            ),
            "the first is a reference to item 0: {first:?}"
        );
        assert!(
            matches!(
                second,
                nucleus_sql::GroupKey::Expr(expr)
                    if matches!(&expr.head, nucleus_sql::Head::Column { rte: 0, attno: 2, .. })
            ),
            "the second is the input column t.b: {second:?}"
        );
        assert_eq!(select.group_columns, vec![(0, 1), (0, 2)]);
        let group_by = nucleus_sql::Clause::GroupBy;
        let select_list = nucleus_sql::Clause::SelectList;
        assert_eq!(
            s.column_refs(),
            vec![
                (0, 1, "a".to_owned(), select_list),
                (0, 2, "b".to_owned(), group_by),
                (0, 2, "b".to_owned(), select_list)
            ]
        );
    }
    // Follow-up C-2i-F7 (verdict C-2i's Mutants, the survivor OWN2-B: a
    // second key on the same select item rebinds it, uncaught there; card
    // C-2l): both keys are the reference to item 0, and the range table
    // holds `t` and one `u`, where the mutant's holds a second `u` and the
    // base's four entries. PG 17.11 runs it
    // (`~/.cache/nv3-review/regate2-C-2i/pg/g2.out` B1 and `pg/g4.out`, its
    // "B1 twice the same key").
    {
        let s = support::bind(
            &c,
            "postgres",
            DEFAULT_PATH,
            "SELECT (SELECT a FROM u LIMIT 1) FROM t GROUP BY 1, 1",
        )
        .unwrap();
        assert_eq!(support::rte_names(&s), vec!["t".to_owned(), "u".to_owned()]);
        assert_eq!(
            support::outputs(&s),
            vec![("a".to_owned(), "integer".to_owned())]
        );
        let nucleus_sql::SetExpr::Select(select) = &s.query.as_ref().unwrap().body else {
            panic!("not one SELECT");
        };
        assert_eq!(select.group_by.len(), 2, "two GROUP BY items");
        for key in &select.group_by {
            assert!(
                matches!(
                    key,
                    nucleus_sql::GroupKey::SelectItem { item: 0, ty } if ty.oid == nucleus_sql::types::INT4
                ),
                "both keys are a reference to item 0: {key:?}"
            );
        }
        assert_eq!(s.column_refs().len(), 1, "the column is read once");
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

/// `t_bind_cost_counts` (card C-2i, D-5, follow-up C-2f-F4; verdict C-2f's
/// measurement, `~/.cache/nv3-review/gate-C-2f/probe3-tip.tsv`): an
/// aggregate's arguments are bound once, so a tower of aggregates, each over
/// the next level's subquery, binds in work linear in its size. At the base
/// each level bound its argument twice, so the range table and the record
/// doubled at each level: 16,383 entries at depth 12, 65,535 at depth 14.
/// The bound is a count, never a duration: for each tower the range table
/// holds at most `2 * depth + 2` entries, and the record one entry per
/// relation entry of it, so no orphan entry. The towers are the gate's probe
/// built (`probe-src/zz_gate3_probe.rs`), with the lengths it measured.
///
/// Card C-2i's rework, follow-up C-2i-F2 (verdict C-2i's F4, the C-2i gate's
/// `probe-ptip.tsv` T-group): the towers of GROUP BYs, built as
/// [`group_tower`] says, with the bound `depth + 2`. At the base and at the
/// card's tip a GROUP BY item by position or by an output column's name bound
/// the select item again, and the range table and the record doubled at each
/// level: 4, 8, 32, 128 and 512 entries at depth 1, 2, 4, 6 and 8.
///
/// What this bounds is the count of the range table and of the record. The
/// size of the bound statement is bounded too, by a count and never a clock:
/// `t_bind_cost_nodes` (card C-2l), since a group key that is a select
/// item's expression is that item, by reference, and no copy of it (the
/// rework's ESCALATE, E1: at C-2i's tip each grouped query held the next
/// level's query twice, as the group key and as the select list's item, so
/// the bound statement held 2^depth nodes, 917,498 at depth 16 and
/// 14,680,058 at depth 20, and every walk over it walked them all).
#[test]
fn t_bind_cost_counts() {
    // The crate's contract (lib.rs): 16 MiB of stack in a debug build.
    support::on_stack(16 << 20, cost_towers);
}

/// A tower of the C-2f gate's probe: `inner` is `(SELECT a + a + … FROM u
/// LIMIT 1)` with `k` terms, wrapped `depth` times in `(SELECT count(inner)
/// FROM u)`, and the statement is `SELECT count(inner) FROM t`. Its range
/// table is `t`'s entry and one `u` entry per `count`, `depth + 2` in all.
fn tower(depth: usize, k: usize) -> String {
    let terms: Vec<&str> = std::iter::repeat_n("a", k).collect();
    let mut inner = format!("(SELECT {} FROM u LIMIT 1)", terms.join(" + "));
    for _ in 0..depth {
        inner = format!("(SELECT count({inner}) FROM u)");
    }
    format!("SELECT count({inner}) FROM t")
}

/// A tower of GROUP BYs (card C-2i, follow-up C-2i-F2): `inner` as
/// [`tower`]'s, wrapped `depth` times in `(SELECT inner FROM u GROUP BY 1
/// LIMIT 1)`, or by an output column's name, `(SELECT inner AS x FROM u
/// GROUP BY x LIMIT 1)` when `by_name`, and the statement is `SELECT inner
/// FROM t GROUP BY 1`, or `SELECT inner AS x FROM t GROUP BY x`. A GROUP BY
/// item by position or by an output column's name is the select item's
/// expression, bound once, so the range table is `t`'s entry and one `u`
/// entry per wrapper, `depth + 2` in all.
fn group_tower(depth: usize, k: usize, by_name: bool) -> String {
    let terms: Vec<&str> = std::iter::repeat_n("a", k).collect();
    let mut inner = format!("(SELECT {} FROM u LIMIT 1)", terms.join(" + "));
    let (wrap, alias) = if by_name {
        (
            "(SELECT {} AS x FROM u GROUP BY x LIMIT 1)",
            " AS x FROM t GROUP BY x",
        )
    } else {
        (
            "(SELECT {} FROM u GROUP BY 1 LIMIT 1)",
            " FROM t GROUP BY 1",
        )
    };
    for _ in 0..depth {
        inner = wrap.replace("{}", &inner);
    }
    format!("SELECT {inner}{alias}")
}

/// The counts of each tower: `(depth, k)`, the length of its statement as the
/// gate's probe measured it, and what is asserted of it.
fn cost_towers() {
    let c = MemCatalog::new();
    let mut failures = Vec::new();
    for (depth, k, len) in [
        (8usize, 1usize, 230usize),
        (8, 64, 482),
        (10, 64, 528),
        (12, 64, 574),
        (14, 1, 368),
        (14, 16, 428),
    ] {
        let sql = tower(depth, k);
        let statement = support::bind(&c, "postgres", DEFAULT_PATH, &sql)
            .unwrap_or_else(|error| panic!("depth {depth}, k {k}: {error:?}"));
        let relations = statement
            .range_table
            .iter()
            .filter(|rte| matches!(rte.kind, nucleus_sql::RteKind::Relation { .. }))
            .count();
        if statement.range_table.len() > 2 * depth + 2 {
            failures.push(format!(
                "depth {depth}, k {k}: the range table has {} entries, more than {}",
                statement.range_table.len(),
                2 * depth + 2
            ));
        }
        if statement.privileges.relations.len() != relations {
            failures.push(format!(
                "depth {depth}, k {k}: the record has {} entries for {} relation entries",
                statement.privileges.relations.len(),
                relations
            ));
        }
        if sql.len() != len {
            failures.push(format!(
                "depth {depth}, k {k}: the statement is {} bytes, the probe's {}",
                sql.len(),
                len
            ));
        }
    }
    // The towers of GROUP BYs (card C-2i, follow-up C-2i-F2): by position and
    // by an output column's name, with the lengths of the statements as this
    // rework's probe measured them (`impl-C-2i-rw1/probe-*.tsv`). The bound
    // is the count: `depth + 2` entries, `t`'s and one `u` per wrapper, and
    // the record one entry per relation entry of it.
    for (depth, k, by_name, len) in [
        (8usize, 1usize, false, 330usize),
        (8, 64, false, 582),
        (12, 64, false, 722),
        (14, 1, false, 540),
        (8, 64, true, 627),
        (12, 64, true, 787),
    ] {
        let sql = group_tower(depth, k, by_name);
        let tower = format!("depth {depth}, k {k}, by name: {by_name}");
        if sql.len() != len {
            failures.push(format!(
                "{tower}: the statement is {} bytes, the probe's {len}",
                sql.len()
            ));
        }
        let statement = support::bind(&c, "postgres", DEFAULT_PATH, &sql)
            .unwrap_or_else(|error| panic!("{tower}: {error:?}"));
        let relations = statement
            .range_table
            .iter()
            .filter(|rte| matches!(rte.kind, nucleus_sql::RteKind::Relation { .. }))
            .count();
        if statement.range_table.len() > depth + 2 {
            failures.push(format!(
                "{tower}: the range table has {} entries, more than {}",
                statement.range_table.len(),
                depth + 2
            ));
        }
        if statement.privileges.relations.len() != relations {
            failures.push(format!(
                "{tower}: the record has {} entries for {relations} relation entries",
                statement.privileges.relations.len()
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} tower(s) differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
    // The tower of depth 16 (666 bytes) is past the parse step's nesting
    // limit (§1.3), as the gate's depth probe found (`depth16-base.txt`:
    // depth 15 is 54001): it is refused before the binder, by the nesting
    // DETAIL, not by the operator one.
    let sql = tower(16, 64);
    assert_eq!(sql.len(), 666, "the statement of depth 16");
    match support::bind(&c, "postgres", DEFAULT_PATH, &sql) {
        Ok(statement) => panic!(
            "depth 16, k 64 bound: {} range-table entries",
            statement.range_table.len()
        ),
        Err(error) => assert_eq!(
            support::parts(&error),
            (
                "54001".to_owned(),
                "stack depth limit exceeded".to_owned(),
                Some("The statement nests more deeply than the parser allows.".to_owned()),
                None,
            ),
            "depth 16, k 64"
        ),
    }
}

/// `t_bind_cost_nodes` (card C-2l; verdict C-2i's ESCALATE E1,
/// `~/.cache/nv3-review/c2i-escalate/E1.md`): a group key that is a select
/// item's expression is that item, by reference, so a tower of GROUP BYs
/// binds to a statement whose size is linear in its depth, and every walk
/// over it (`privileges::record`'s five, `Expr::same_as`, `Drop`) is too.
/// At C-2i's tip each grouped level held the level below twice, so the
/// statement held `(4k + 10) * 2^depth - 6` expression nodes: 3,578 at depth
/// 8 and 14,680,058 at depth 20 with one term, 68,090 at depth 8 with 64,
/// from statements of 330, 750 and 582 bytes.
///
/// The bound, derived: the innermost level `(SELECT a + a + … FROM u LIMIT
/// 1)` holds `2k - 1` nodes for its `k` terms and two for its LIMIT (the
/// constant and its coercion to bigint), `2k + 1`; the top level `SELECT
/// inner FROM t GROUP BY 1` holds one scalar-subquery node over it; each
/// wrapper `(SELECT inner FROM u GROUP BY 1 LIMIT 1)` holds one
/// scalar-subquery node over the level below and its LIMIT's two, and no
/// copy of that level. So the statement holds `3 * depth + 2k + 2` nodes,
/// by name as by position, and that is the bound: at most linear in the
/// depth, where the tip's count doubled per level. The range table's
/// `depth + 2` entries are asserted here again, as a count.
///
/// The by-position towers are bound a second time with two keys on the
/// item, the wrapper `(SELECT inner FROM u GROUP BY 1, 1 LIMIT 1)` and the
/// top level as [`group_tower`]'s (verdict C-2i's change 4; follow-up
/// C-2i-F7's OWN2-B: the second key is a reference to the same select item,
/// and binds nothing again). Each wrapper holds `, 1` more, so the statement
/// is `3 * depth` bytes longer, and it holds no node and no entry more, so
/// the bound is the same.
///
/// Asserted tower by tower, in this order, each before the next binds: a
/// mutant that copies the level below again fails at depth 8 (3,578 nodes
/// against 28) and never reaches depth 22, which it could not bind in the
/// host's memory (E1.md: over 16 GiB at 165.6 s).
#[test]
fn t_bind_cost_nodes() {
    // The crate's contract (lib.rs): 16 MiB of stack in a debug build.
    support::on_stack(16 << 20, node_towers);
}

/// A tower of GROUP BYs with two keys on one select item (card C-2l; verdict
/// C-2i's change 4): [`group_tower`]'s by position, `inner` as [`tower`]'s,
/// wrapped `depth` times in `(SELECT inner FROM u GROUP BY 1, 1 LIMIT 1)`,
/// where the second key names the same select item as the first, and the
/// statement `SELECT inner FROM t GROUP BY 1`.
fn group_tower_two_keys(depth: usize, k: usize) -> String {
    let terms: Vec<&str> = std::iter::repeat_n("a", k).collect();
    let mut inner = format!("(SELECT {} FROM u LIMIT 1)", terms.join(" + "));
    for _ in 0..depth {
        inner = format!("(SELECT {inner} FROM u GROUP BY 1, 1 LIMIT 1)");
    }
    format!("SELECT {inner} FROM t GROUP BY 1")
}

/// The towers of `t_bind_cost_nodes`: `(depth, k, by name, two keys)`, the
/// bound's nodes and the statement's length as this card's prototype measured
/// it (`~/.cache/nv3-review/c2i-e1-fix/PRECHECK.md`; the two-key lengths are
/// the one-key tower's and `3 * depth` bytes).
fn node_towers() {
    let c = MemCatalog::new();
    for (depth, k, by_name, two_keys, bound, len) in [
        (8usize, 1usize, false, false, 28usize, 330usize),
        (12, 1, false, false, 40, 470),
        (16, 1, false, false, 52, 610),
        (22, 1, false, false, 70, 820),
        (8, 64, false, false, 154, 582),
        // Depth 22 with eight terms or more is past the parse step's nesting
        // limit (§1.3), as the prototype's probe found; depth 20 is the last
        // with 64.
        (20, 64, false, false, 190, 1002),
        (22, 1, true, false, 70, 935),
        // The same six by-position towers with two keys on the item.
        (8, 1, false, true, 28, 354),
        (12, 1, false, true, 40, 506),
        (16, 1, false, true, 52, 658),
        (22, 1, false, true, 70, 886),
        (8, 64, false, true, 154, 606),
        (20, 64, false, true, 190, 1062),
    ] {
        let sql = if two_keys {
            group_tower_two_keys(depth, k)
        } else {
            group_tower(depth, k, by_name)
        };
        let tower = format!("depth {depth}, k {k}, by name: {by_name}, two keys: {two_keys}");
        assert_eq!(sql.len(), len, "{tower}: the statement's length");
        let statement = support::bind(&c, "postgres", DEFAULT_PATH, &sql)
            .unwrap_or_else(|error| panic!("{tower}: {error:?}"));
        let mut nodes = 0usize;
        statement.for_each_expr(&mut |_| nodes += 1);
        let entries = statement.range_table.len();
        assert!(
            nodes <= bound && entries <= depth + 2,
            "{tower}: {nodes} expression nodes, more than the bound's {bound}, or {entries} range-table entries, more than {}",
            depth + 2
        );
    }
}

/// The expression of a sort key that is one, no reference to a select item
/// (card C-2m): each key of a VALUES list and of a set operation is.
fn order_expr(key: &nucleus_sql::OrderKey) -> &nucleus_sql::Expr {
    match key {
        nucleus_sql::OrderKey::Expr(expr) => expr,
        nucleus_sql::OrderKey::SelectItem { .. } => panic!("a reference: {key:?}"),
    }
}

/// The one SELECT of a statement's query.
fn one_select(statement: &nucleus_sql::BoundStatement) -> &nucleus_sql::BoundSelect {
    match statement.query.as_ref().map(|query| &query.body) {
        Some(nucleus_sql::SetExpr::Select(select)) => select,
        other => panic!("not one SELECT: {other:?}"),
    }
}

/// `t_order_reference` (card C-2m, D-1 and D-2; verdict C-2i, follow-ups
/// C-2i-F4 and C-2i-F6): what a position and an output column's name bind to,
/// in GROUP BY and in ORDER BY. The rows are of the bound shape, not pairs of
/// the doc: the select item at its place in the select list, a wildcard's
/// columns counted, bound once and referred to.
#[test]
fn t_order_reference() {
    use nucleus_sql::{Clause, GroupKey, Head, OrderKey, PgType, types};
    let c = MemCatalog::new();
    let bind = |sql: &str| {
        support::bind(&c, "postgres", DEFAULT_PATH, sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
    };
    let int4 = PgType::bare(types::INT4);
    let group = |item: usize, ty: PgType| GroupKey::SelectItem { item, ty };

    // GROUP BY's position on a wildcard's column: the select item itself.
    // `SELECT * FROM t GROUP BY 1` itself is 42803 (`t_order_positions`), so the
    // shape is read off the fixture's one-column table.
    let s = bind("SELECT * FROM s2.t GROUP BY 1");
    let select = one_select(&s);
    assert_eq!(select.group_by, vec![group(0, int4)]);
    assert_eq!(
        select.group_key(&select.group_by[0]),
        Some(&select.select_list[0].expr)
    );
    assert_eq!(select.group_columns, vec![(0, 1)]);
    assert!(select.is_group_key(0) && !select.is_group_key(1));
    let s = bind("SELECT u.*, count(*) FROM u GROUP BY 1, 2");
    let select = one_select(&s);
    assert_eq!(
        select.group_by,
        vec![group(0, int4), group(1, PgType::bare(types::TEXT))]
    );
    assert_eq!(select.group_columns, vec![(0, 1), (0, 2)]);
    let read = |attno: u16, name: &str, clause: Clause| (0usize, attno, name.to_owned(), clause);
    assert_eq!(
        s.column_refs(),
        vec![
            read(1, "a", Clause::SelectList),
            read(2, "d", Clause::SelectList)
        ]
    );
    let s = bind("SELECT *, 1 FROM t GROUP BY a, b, c, 4");
    let select = one_select(&s);
    for (key, wanted) in select.group_by.iter().zip(1u16..=3) {
        assert!(
            matches!(key, GroupKey::Expr(expr) if matches!(expr.head, Head::Column { rte: 0, attno, .. } if attno == wanted)),
            "key {wanted}: {key:?}"
        );
    }
    assert_eq!(select.group_by.len(), 4);
    assert_eq!(select.group_by[3], group(3, int4));
    assert_eq!(
        s.column_refs(),
        vec![
            read(1, "a", Clause::GroupBy),
            read(2, "b", Clause::GroupBy),
            read(3, "c", Clause::GroupBy),
            read(1, "a", Clause::SelectList),
            read(2, "b", Clause::SelectList),
            read(3, "c", Clause::SelectList),
        ]
    );

    // ORDER BY: a position and an output column's name are the select item,
    // by reference, at its place in the select list (card C-2m, D-2).
    let text = PgType::bare(types::TEXT);
    let key = |s: &nucleus_sql::BoundStatement| {
        let keys = &s.query.as_ref().unwrap().order_by;
        assert_eq!(keys.len(), 1, "one sort key");
        keys[0].key.clone()
    };
    for (sql, item, ty) in [
        // The wildcard's three columns shift the place.
        ("SELECT *, a AS x FROM t ORDER BY 2", 1usize, text),
        ("SELECT *, a AS x FROM t ORDER BY x", 3, int4),
        ("SELECT *, -a AS x FROM t ORDER BY 4", 3, int4),
        // The first place and the last of a list that ends in a wildcard.
        ("SELECT a + 1 AS x, t.* FROM t ORDER BY 1", 0, int4),
        ("SELECT a + 1 AS x, t.* FROM t ORDER BY 3", 2, text),
        (
            "SELECT a + 1 AS x, t.* FROM t ORDER BY 4",
            3,
            PgType::bare(types::INT8),
        ),
        // The item a group key refers to.
        ("SELECT a AS x FROM t GROUP BY x ORDER BY 1", 0, int4),
    ] {
        assert_eq!(key(&bind(sql)), OrderKey::SelectItem { item, ty }, "{sql}");
    }
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a AS x FROM t GROUP BY b ORDER BY 1",
        Expect::Err(
            "42803",
            "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function",
            "",
            "",
        ),
    );
    // One binding, the select list's, and one range-table entry per FROM item
    // (`~/.cache/nv3-review/c2i-escalate/E2.md` O4, O1, O2: at the card's base
    // the item's columns were listed twice, and a subquery's relation was two
    // entries).
    for (sql, entries, refs) in [
        (
            "SELECT a AS b FROM t ORDER BY b",
            1usize,
            vec![read(1, "a", Clause::SelectList)],
        ),
        (
            "SELECT a FROM t ORDER BY 1",
            1,
            vec![read(1, "a", Clause::SelectList)],
        ),
        (
            "SELECT (SELECT a FROM u LIMIT 1) FROM t ORDER BY 1",
            2,
            vec![(1, 1, "a".to_owned(), Clause::SelectList)],
        ),
        (
            "SELECT (SELECT a FROM u LIMIT 1) AS z FROM t ORDER BY z",
            2,
            vec![(1, 1, "a".to_owned(), Clause::SelectList)],
        ),
    ] {
        let s = bind(sql);
        let key = key(&s);
        assert_eq!(key, OrderKey::SelectItem { item: 0, ty: int4 }, "{sql}");
        assert_eq!(
            s.query.as_ref().unwrap().order_key(&key),
            Some(&one_select(&s).select_list[0].expr),
            "{sql}"
        );
        assert_eq!(s.range_table.len(), entries, "{sql}: the range table");
        assert_eq!(s.column_refs(), refs, "{sql}: the column references");
    }
    // An expression that equals the select item stays one of ORDER BY's own
    // (E2.md O3; §2.6 "Anything else is an expression over the input").
    let sql = "SELECT (SELECT a FROM u LIMIT 1) FROM t ORDER BY (SELECT a FROM u LIMIT 1)";
    let s = bind(sql);
    let bound = key(&s);
    let mut heads = Vec::new();
    order_expr(&bound).for_each(&mut |node| heads.push(node.head.clone()));
    assert_eq!(heads, vec![Head::ScalarSubquery], "{sql}");
    assert_eq!(s.range_table.len(), 3, "{sql}");
    let s = bind("SELECT a FROM t ORDER BY a + 0");
    assert!(matches!(key(&s), OrderKey::Expr(_)));
    assert_eq!(
        s.column_refs(),
        vec![
            read(1, "a", Clause::SelectList),
            read(1, "a", Clause::OrderBy)
        ]
    );
    // The type is the one the select list bound: the INSERT's coercion of the
    // item to `t.c`'s bigint stands over the ordered query, its FROM subquery
    // (card C-2z; 17.11 runs the statement:
    // `~/.cache/nv3-review/C-2m-probes/q1.out` @@19).
    let s = bind("INSERT INTO t(c) SELECT i FROM tv ORDER BY 1");
    let select = one_select(&s);
    assert_eq!(select.select_list[0].expr.ty, PgType::bare(types::INT8));
    let nucleus_sql::RteKind::Subquery { query } = &s.range_table[select.from[0].base].kind else {
        panic!("the source is no FROM subquery")
    };
    assert_eq!(query.outputs[0].r#type, int4);
    assert_eq!(query.order_by.len(), 1);
    assert_eq!(
        query.order_by[0].key,
        OrderKey::SelectItem { item: 0, ty: int4 }
    );
}

/// `t_operand_once` (card C-2m, D-3; verdict C-2i, follow-up C-2i-F6): the
/// operand of a BETWEEN, of an IN list and of a simple CASE is bound once and
/// held once, by its first use; each later use is a [`nucleus_sql::Head::Operand`],
/// and the statement's record and its equality to the same comparisons written
/// out are what two bindings gave.
#[test]
fn t_operand_once() {
    use nucleus_sql::{BoundStatement, Clause, Expr, Head, PgType, types};
    const B: &str = "boolean";
    let c = MemCatalog::new();
    let bind = |sql: &str| {
        support::bind(&c, "postgres", DEFAULT_PATH, sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
    };
    fn item(statement: &BoundStatement) -> &Expr {
        &one_select(statement).select_list[0].expr
    }
    let a = (0usize, 1u16, "a".to_owned(), Clause::SelectList);
    let int4 = PgType::bare(types::INT4);

    // A leaf operand is copied: one node for one node (E2.md C3, B2). Not a simple
    // CASE's, and an IN list's constants are one comparison (card C-2u, D-2, D-5).
    for (sql, count) in [
        ("SELECT a BETWEEN 1 AND 2 FROM t", 2),
        ("SELECT a IN (1, 2) FROM t", 1),
        ("SELECT CASE a WHEN 1 THEN 1 END FROM t", 1),
    ] {
        assert_eq!(bind(sql).column_refs(), vec![a.clone(); count], "{sql}");
    }

    // Any other operand is held by its first use, and the record is that of
    // the comparisons written out.
    let is_operand = |node: &Expr| matches!(node.head, Head::Operand) && node.ty == int4;
    let is_abs =
        |node: &Expr| matches!(&node.head, Head::Func(call) if call.function.name == "abs");
    for (sql, written) in [
        (
            "SELECT abs(a) BETWEEN 1 AND 2 FROM t",
            "SELECT abs(a) >= 1 AND abs(a) <= 2 FROM t",
        ),
        (
            "SELECT abs(a) NOT BETWEEN 1 AND 2 FROM t",
            "SELECT abs(a) < 1 OR abs(a) > 2 FROM t",
        ),
    ] {
        let s = bind(sql);
        assert_eq!(s.column_refs(), vec![a.clone()], "{sql}");
        assert_eq!(s.range_table.len(), 1, "{sql}");
        let comparisons = &item(&s).args;
        assert_eq!(comparisons.len(), 2, "{sql}");
        assert!(is_abs(&comparisons[0].args[0]), "{sql}: the first use");
        assert!(is_operand(&comparisons[1].args[0]), "{sql}: the later use");
        // It is of the operand's level, and so is the comparison over it.
        assert_eq!(comparisons[0].args[0].var_level, 0, "{sql}");
        assert_eq!(comparisons[1].args[0].var_level, 0, "{sql}");
        assert_eq!(comparisons[1].var_level, 0, "{sql}");
        assert_eq!(s.privileges, bind(written).privileges, "{sql}: the record");
    }
    let sql = "SELECT CASE abs(a) WHEN 1 THEN 2 WHEN 3 THEN 4 END FROM t";
    let s = bind(sql);
    assert_eq!(s.column_refs(), vec![a.clone()], "{sql}");
    let args = &item(&s).args;
    assert_eq!(args.len(), 6, "{sql}");
    assert!(is_abs(&args[0]), "{sql}: the first use");
    for comparison in [&args[1], &args[3]] {
        assert!(is_operand(&comparison.args[0]), "{sql}: {comparison:?}");
    }
    let functions: Vec<&str> = s
        .privileges
        .functions
        .iter()
        .map(|function| function.name.as_str())
        .collect();
    assert_eq!(functions[..2], ["abs", "int4eq"], "{sql}: the record");

    // The type as bound, under the coercion each use takes: `int48ge` takes
    // the integer as it is, `numeric_le` a numeric.
    let numeric = PgType::bare(types::NUMERIC);
    let is_cast = |node: &Expr| matches!(node.head, Head::Cast(_)) && node.ty == numeric;
    let s = bind("SELECT abs(a) BETWEEN 1::int8 AND 1.5 FROM t");
    let comparisons = &item(&s).args;
    assert!(is_abs(&comparisons[0].args[0]));
    assert!(is_cast(&comparisons[1].args[0]) && is_operand(&comparisons[1].args[0].args[0]));
    let s = bind("SELECT abs(a) BETWEEN 1.5 AND 2.5 FROM t");
    let comparisons = &item(&s).args;
    assert!(is_cast(&comparisons[0].args[0]) && is_abs(&comparisons[0].args[0].args[0]));
    assert!(is_cast(&comparisons[1].args[0]) && is_operand(&comparisons[1].args[0].args[0]));

    // Equality reads a later use as the operand, in GROUP BY's check and in
    // DISTINCT's test of ORDER BY.
    let ungrouped = |column: &'static str| {
        Expect::Err(
            "42803",
            match column {
                "t.a" => {
                    "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function"
                }
                _ => {
                    "column \"t.c\" must appear in the GROUP BY clause or be used in an aggregate function"
                }
            },
            "",
            "",
        )
    };
    let boolean = Expect::Outputs(&[("?column?", B)]);
    for (sql, expected) in [
        // 17.11: `~/.cache/nv3-review/C-2m-probes/q1.out` @@13, @@14, @@15,
        // @@18, @@22; `q2.out` IN-COLS, BETWEEN-MIXED, CASE-GROUP; `q3.out` @@0.
        (
            "SELECT abs(a) >= 1 AND abs(a) <= 2 FROM t GROUP BY abs(a) BETWEEN 1 AND 2",
            boolean,
        ),
        (
            "SELECT abs(a) >= 1::int8 AND abs(a) <= 2::int8 FROM t GROUP BY abs(a) BETWEEN 1::int8 AND 2::int8",
            boolean,
        ),
        // The first use is under a coercion too, which the reading passes.
        (
            "SELECT abs(a) >= 1.5 AND abs(a) <= 2.5 FROM t GROUP BY abs(a) BETWEEN 1.5 AND 2.5",
            boolean,
        ),
        (
            "SELECT abs(a) >= 1::int8 AND abs(a) <= 1.5 FROM t GROUP BY abs(a) BETWEEN 1::int8 AND 1.5",
            boolean,
        ),
        (
            "SELECT abs(a) = a OR abs(a) = c FROM t GROUP BY abs(a) IN (a, c)",
            boolean,
        ),
        (
            "SELECT DISTINCT abs(a) >= 1 AND abs(a) <= 2 FROM t ORDER BY abs(a) BETWEEN 1 AND 2",
            boolean,
        ),
        (
            "SELECT abs(a) IN (1, 2) FROM t GROUP BY abs(a) IN (1, 2)",
            boolean,
        ),
        (
            "SELECT CASE abs(a) WHEN 1 THEN 2 END FROM t GROUP BY CASE abs(a) WHEN 1 THEN 2 END",
            Expect::Outputs(&[("case", "integer")]),
        ),
        (
            "SELECT abs(a) >= 1 AND abs(c) <= 2 FROM t GROUP BY abs(a) BETWEEN 1 AND 2",
            ungrouped("t.a"),
        ),
        // The operand on the select list's side, the DISTINCT test the other way
        // round; then what is two trees to 17.11: an AND under an AND it was not
        // written in, and NOT IN beside the NOT of an OR (card C-2u;
        // `~/.cache/nv3-review/C-2u-probes/out/ur.pg.gz`).
        (
            "SELECT abs(a) BETWEEN 1.5 AND 2.5 FROM t GROUP BY abs(a) >= 1.5 AND abs(a) <= 2.5",
            boolean,
        ),
        (
            "SELECT DISTINCT abs(a) BETWEEN 1.5 AND 2.5 FROM t ORDER BY abs(a) >= 1.5 AND abs(a) <= 2.5",
            boolean,
        ),
        (
            "SELECT (abs(a) BETWEEN 1 AND 2) AND c = 3 FROM t GROUP BY abs(a) >= 1 AND abs(a) <= 2 AND c = 3",
            ungrouped("t.a"),
        ),
        (
            "SELECT NOT (abs(a) = a OR abs(a) = c) FROM t GROUP BY abs(a) NOT IN (a, c)",
            ungrouped("t.a"),
        ),
        (
            "SELECT DISTINCT abs(a) >= 1 AND abs(c) <= 2 FROM t ORDER BY abs(a) BETWEEN 1 AND 2",
            Expect::Err(
                "42P10",
                "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
                "",
                "",
            ),
        ),
        // The operand is grouped, or each comparison is.
        (
            "SELECT abs(a) BETWEEN 1 AND 2 FROM t GROUP BY abs(a)",
            boolean,
        ),
        (
            "SELECT abs(a) BETWEEN 1 AND 2 FROM t GROUP BY abs(a) >= 1, abs(a) <= 2",
            boolean,
        ),
        // The first comparison alone is grouped: its operand is not walked
        // there, and the later use of it is ungrouped, as a copy was.
        (
            "SELECT abs(a) BETWEEN 1 AND 2 FROM t GROUP BY abs(a) >= 1",
            ungrouped("t.a"),
        ),
        (
            "SELECT abs(a) IN (a, c) FROM t GROUP BY abs(a) = a, c",
            ungrouped("t.a"),
        ),
        (
            "SELECT abs(a) IN (a, c) FROM t GROUP BY abs(a) = a, abs(a), c",
            boolean,
        ),
        // A column beside a grouped construct.
        (
            "SELECT abs(a) BETWEEN 1 AND 2, c FROM t GROUP BY abs(a) BETWEEN 1 AND 2",
            ungrouped("t.c"),
        ),
        // A parameter takes its type from the first comparison and has it in
        // the second (§3.3: one parameter has one type); in an IN list, from the
        // common type of the constants; as a simple CASE's operand it is text at
        // once (card C-2n, D-6, D-7).
        (
            "SELECT $1 BETWEEN 1 AND 2.5",
            Expect::Params(&[("?column?", B)], &[23]),
        ),
        (
            "SELECT $1 IN (1, 2.5)",
            Expect::Params(&[("?column?", B)], &[1700]),
        ),
        (
            "SELECT CASE $1 WHEN 1 THEN 2 WHEN 2.5 THEN 3 END",
            Expect::Err(
                "42883",
                "operator does not exist: text = integer",
                "",
                "No operator matches the given name and argument types. You might need to add explicit type casts.",
            ),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
}

/// `t_bind_cost_keys` (card C-2m, D-6; verdict C-2i, follow-up C-2i-F6,
/// `~/.cache/nv3-review/c2i-escalate/E2.md`): a tower of ORDER BYs, by position
/// or by name, of simple CASEs, of BETWEENs and of IN lists binds to a range
/// table and to expression nodes linear in its depth. At the card's base each
/// level bound the level below twice, a CASE three times: at depth 8, 512
/// range-table entries (9,842 for CASE) and 1,789 to 3,319 nodes.
///
/// The bounds, derived: the innermost `(SELECT a FROM u LIMIT 1)` and the top
/// level hold 4 nodes (the scalar subquery, `a`, the LIMIT and its coercion).
/// An ORDER BY wrapper adds 3, its scalar subquery and its LIMIT's two, and its
/// key none. A CASE wrapper adds 8: those three, the CASE, the comparison, its
/// later use of the operand and two constants. A BETWEEN and an IN wrapper add
/// 10: the three, the cast, the AND or OR, two comparisons, the later use and
/// two constants. ORDER BY's bound is the count itself, `3 * depth + 4`; the
/// others leave two nodes a level and four more.
///
/// Counts, never a clock. Asserted tower by tower, each before the next
/// binds, so a mutant that copies fails at depth 8 and reaches no deeper one.
#[test]
fn t_bind_cost_keys() {
    // The crate's contract (lib.rs): 16 MiB of stack in a debug build.
    support::on_stack(16 << 20, key_towers);
}

/// `inner`, `(SELECT a FROM u LIMIT 1)`, wrapped `depth` times in `wrap`,
/// where `{}` stands for the level below, as `SELECT inner FROM t` (E2.md).
fn wrapped_tower(depth: usize, wrap: &str) -> String {
    let mut inner = "(SELECT a FROM u LIMIT 1)".to_owned();
    for _ in 0..depth {
        inner = wrap.replace("{}", &inner);
    }
    format!("SELECT {inner} FROM t")
}

/// The tower of ORDER BYs, by position or by an output column's name.
fn order_tower(depth: usize, by_name: bool) -> String {
    if by_name {
        wrapped_tower(depth, "(SELECT {} AS z FROM u ORDER BY z LIMIT 1)")
    } else {
        wrapped_tower(depth, "(SELECT {} FROM u ORDER BY 1 LIMIT 1)")
    }
}

/// The tower of simple CASEs.
fn case_tower(depth: usize) -> String {
    wrapped_tower(depth, "(SELECT CASE {} WHEN 1 THEN 1 END FROM u LIMIT 1)")
}

/// The tower of BETWEENs.
fn between_tower(depth: usize) -> String {
    wrapped_tower(depth, "(SELECT ({} BETWEEN 1 AND 2)::int4 FROM u LIMIT 1)")
}

/// The tower of IN lists.
fn in_tower(depth: usize) -> String {
    wrapped_tower(depth, "(SELECT ({} IN (1, 2))::int4 FROM u LIMIT 1)")
}

/// Builds the statement of a tower of the depth given.
type Tower = fn(usize) -> String;

/// The towers of `t_bind_cost_keys`: the tower, its depth, the length of its
/// statement and the bound on its expression nodes. Depth 22 is ORDER BY's
/// last under the parse step's nesting limit (§1.3), 14 the others' (E2.md).
fn key_towers() {
    let c = MemCatalog::new();
    let mut towers: Vec<(String, String, usize, usize, usize)> = Vec::new();
    for by_name in [false, true] {
        for depth in [8usize, 12, 16, 22] {
            towers.push((
                format!("ORDER BY, by name: {by_name}, depth {depth}"),
                order_tower(depth, by_name),
                depth,
                if by_name { 40 } else { 35 } * depth + 39,
                3 * depth + 4,
            ));
        }
    }
    let constructs: [(&str, Tower, usize, usize); 3] = [
        ("CASE", case_tower, 47, 10),
        ("BETWEEN", between_tower, 48, 12),
        ("IN", in_tower, 42, 12),
    ];
    for (construct, tower, length, nodes) in constructs {
        for depth in [8usize, 12, 14] {
            towers.push((
                format!("{construct}, depth {depth}"),
                tower(depth),
                depth,
                length * depth + 39,
                nodes * depth + 8,
            ));
        }
    }
    for (tower, sql, depth, len, bound) in towers {
        assert_eq!(sql.len(), len, "{tower}: the statement's length");
        let statement = support::bind(&c, "postgres", DEFAULT_PATH, &sql)
            .unwrap_or_else(|error| panic!("{tower}: {error:?}"));
        let entries = statement.range_table.len();
        assert!(
            entries <= depth + 2,
            "{tower}: {entries} range-table entries, more than {}",
            depth + 2
        );
        let mut nodes = 0usize;
        statement.for_each_expr(&mut |_| nodes += 1);
        assert!(
            nodes <= bound,
            "{tower}: {nodes} expression nodes, more than the bound's {bound}"
        );
    }
}

/// The 42601 of a word or a bracket PG17's grammar stops at (card C-2o).
fn near(token: &'static str) -> (&'static str, String) {
    ("42601", format!("syntax error at or near \"{token}\""))
}

/// Check that each statement fails with this SQLSTATE and message, with no
/// DETAIL and no HINT.
fn all_fail(c: &MemCatalog, (code, message): (&str, String), statements: &[&str]) {
    for sql in statements {
        let error = support::bind(c, "postgres", DEFAULT_PATH, sql).expect_err(sql);
        assert_eq!(
            support::parts(&error),
            (code.to_owned(), message.clone(), None, None),
            "{sql}"
        );
    }
}

/// `t_surface_parenthesized`: a form is refused by its own name in parentheses
/// as it is outside them, wherever an expression can stand (card C-2o, D-1).
#[test]
fn t_surface_parenthesized() {
    let c = MemCatalog::new();
    let unsupported = |form: &str| ("0A000", format!("not supported yet: {form}"));
    let forms: &[(&str, &[&str])] = &[
        (
            "ESCAPE",
            &[
                "b LIKE 'x' ESCAPE '!'",
                "b NOT LIKE 'x' ESCAPE '!'",
                "b ILIKE 'x' ESCAPE '!'",
            ],
        ),
        ("TryCast", &["TRY_CAST(a AS text)"]),
        ("SAFE_CAST", &["SAFE_CAST(a AS text)"]),
        ("CAST FORMAT", &["CAST(a AS text FORMAT 'x')"]),
        (
            "ODBC escapes",
            &[
                "{ts '2020-01-01'}",
                "{d '2020-01-01'}",
                "{t '10:00:00'}",
                "{fn abs(a)}",
            ],
        ),
        (
            "FILTER",
            &[
                "count(*) FILTER (WHERE a = 1)",
                "sum(a) FILTER (WHERE true) OVER ()",
            ],
        ),
        (
            "window functions",
            &[
                "count(*) OVER ()",
                "count(*) OVER w",
                "rank() OVER (ORDER BY a)",
                "(SELECT a FROM u WINDOW w AS ())",
            ],
        ),
        (
            "ORDER BY in an aggregate",
            &[
                "sum(DISTINCT a ORDER BY a)",
                "string_agg(b, ',' ORDER BY a)",
            ],
        ),
        ("LIMIT in an aggregate", &["count(a LIMIT 1)"]),
        (
            "IGNORE NULLS",
            &[
                "sum(a) IGNORE NULLS",
                "sum(a) RESPECT NULLS",
                "first_value(a) IGNORE NULLS OVER ()",
            ],
        ),
        (
            "ordered-set aggregates",
            &["percentile_disc(0.5) WITHIN GROUP (ORDER BY a)"],
        ),
        ("qualified wildcards", &["count(t.*)"]),
        (
            "IS UNKNOWN",
            &[
                "a IS UNKNOWN",
                "a IS NOT UNKNOWN",
                "CASE WHEN a IS UNKNOWN THEN 1 END",
            ],
        ),
        ("IS JSON", &["b IS JSON"]),
        ("IS NORMALIZED", &["b IS NORMALIZED"]),
        ("LIKE ANY", &["b LIKE ANY (ARRAY['x'])"]),
        ("SIMILAR TO", &["b SIMILAR TO 'x'"]),
        ("RLIKE", &["b RLIKE 'x'"]),
        ("UNNEST", &["a IN UNNEST(ARRAY[1])"]),
        ("CONVERT", &["CONVERT(a, text)"]),
        ("COLLATE", &["b COLLATE \"C\""]),
        ("AT TIME ZONE", &["now() AT TIME ZONE 'UTC'"]),
        ("EXTRACT", &["EXTRACT(YEAR FROM now())"]),
        ("POSITION", &["POSITION('a' IN b)"]),
        ("SUBSTRING FROM", &["SUBSTRING(b FROM 2)"]),
        ("TRIM FROM", &["TRIM(BOTH 'x' FROM b)"]),
        ("OVERLAY", &["OVERLAY(b PLACING 'x' FROM 1)"]),
        ("MEMBER OF", &["b MEMBER OF (b)"]),
        ("named expressions", &["XMLFOREST(a AS x)"]),
        (
            "row constructors",
            &["(a, c)", "ROW(a, c)", "(1, 2) = (1, 2)"],
        ),
        ("subscripts", &["ARRAY[a][1]", "(ARRAY[a])[1:2]", "a[1]"]),
        ("field selection", &["(t).a"]),
        ("ARRAY subqueries", &["ARRAY(SELECT a FROM u)"]),
        ("JSON null clauses", &["JSON_ARRAY(1 NULL ON NULL)"]),
        (
            "WITH",
            &[
                "(WITH w AS (SELECT 1 AS a) SELECT a FROM w)",
                "EXISTS (WITH w AS (SELECT 1 AS a) SELECT a FROM w)",
                "a IN (WITH w AS (SELECT 1 AS a) SELECT a FROM w)",
                "a = ANY (WITH w AS (SELECT 1 AS a) SELECT a FROM w)",
            ],
        ),
        (
            "TABLESAMPLE",
            &[
                "(SELECT a FROM u TABLESAMPLE SYSTEM (0))",
                "a = ANY (SELECT a FROM u TABLESAMPLE SYSTEM (0))",
            ],
        ),
        ("DISTINCT ON", &["(SELECT DISTINCT ON (a) a FROM u)"]),
        ("ONLY", &["(SELECT a FROM ONLY u)"]),
        ("INCLUDE DESCENDANTS", &["(SELECT a FROM u *)"]),
        ("column aliases", &["(SELECT x FROM (SELECT 1) s(x))"]),
        (
            "set-returning functions in FROM",
            &["(SELECT 1 FROM generate_series(1,2))"],
        ),
        (
            "WITH ORDINALITY",
            &["(SELECT 1 FROM generate_series(1,2) WITH ORDINALITY)"],
        ),
        ("ORDER BY USING", &["(SELECT a FROM u ORDER BY a USING <)"]),
        (
            "GROUPING SETS",
            &["(SELECT a FROM u GROUP BY GROUPING SETS ((a)))"],
        ),
        ("ROLLUP", &["(SELECT a FROM u GROUP BY ROLLUP (a))"]),
        ("CUBE", &["(SELECT a FROM u GROUP BY CUBE (a))"]),
        ("optimizer hints", &["(SELECT /*+ x */ 1)"]),
        ("SELECT INTO", &["(SELECT (a) INTO zz FROM u)"]),
        ("QUALIFY", &["(SELECT a FROM u QUALIFY a = 1)"]),
        ("TOP", &["(SELECT TOP 1 a FROM u)"]),
        ("table hints", &["(SELECT 1 FROM u WITH (NOLOCK))"]),
        ("wildcard aliases", &["(SELECT u.* AS x FROM u)"]),
    ];
    let mut count = 0;
    for (form, expressions) in forms {
        for e in *expressions {
            count += 1;
            for sql in [
                format!("SELECT {e} FROM t"),
                format!("SELECT ({e}) FROM t"),
                format!("SELECT 1 FROM t WHERE (({e})) IS NULL"),
                format!("DELETE FROM t WHERE NOT ({e}) IS NULL"),
            ] {
                all_fail(&c, unsupported(form), &[&sql]);
            }
        }
    }
    assert_eq!(count, 74);
    // The two names are functions, as to 17.11, not the grammar that the pin has for them.
    for sql in [
        "SELECT CEIL(a TO DAY) FROM t",
        "SELECT (FLOOR(a TO DAY)) FROM t",
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect_err(sql);
        assert_eq!(support::parts(&error).0, "42601", "{sql}");
    }
    // Without a parenthesis they are names.
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT ceil, q.floor FROM (SELECT 1 AS ceil, 'x'::text AS floor) q WHERE ceil > 0",
        Expect::Outputs(&[("ceil", "integer"), ("floor", "text")]),
    );
    all_fail(
        &c,
        unsupported("wildcards in expressions"),
        &[
            "SELECT (t.*) FROM t",
            "SELECT 1 FROM t WHERE ((t.*)) IS NULL",
            "DELETE FROM t WHERE NOT (t.*) IS NULL",
        ],
    );
    // Each place an expression stands. 17.11 runs them.
    all_fail(
        &c,
        unsupported("ESCAPE"),
        &[
            "SELECT ((((b LIKE 'x' ESCAPE '!')))) FROM t",
            "SELECT 1 FROM t JOIN u ON (b LIKE 'x' ESCAPE '!')",
            "SELECT 1 FROM t GROUP BY (b LIKE 'x' ESCAPE '!')",
            "SELECT 1 FROM t HAVING (max(b) LIKE 'x' ESCAPE '!')",
            "SELECT a FROM t ORDER BY (b LIKE 'x' ESCAPE '!')",
            "SELECT a FROM t LIMIT (SELECT 1 WHERE ('x' LIKE 'x' ESCAPE '!'))",
            "SELECT a FROM t OFFSET (SELECT 1 WHERE ('x' LIKE 'x' ESCAPE '!'))",
            "VALUES (('x' LIKE 'x' ESCAPE '!'))",
            "INSERT INTO t(a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 2 WHERE (t.b LIKE 'x' ESCAPE '!')",
            "UPDATE t SET b = (b LIKE 'x' ESCAPE '!')",
            "DELETE FROM t RETURNING (b LIKE 'x' ESCAPE '!')",
        ],
    );
    // What parentheses may hold still binds.
    for (sql, expected) in [
        (
            "SELECT ((SELECT a FROM u)) FROM t",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT (CASE a WHEN 1 THEN 2 END) FROM t",
            Expect::Outputs(&[("case", "integer")]),
        ),
        (
            "SELECT (TIMESTAMP 'now') FROM t",
            Expect::Outputs(&[("timestamp", "timestamp without time zone")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
}

/// `t_surface_dropped`: a word, a bracket or a clause that PG 17.11 refuses and
/// the pin only marks in its tree, or leaves out, is refused, never dropped
/// (card C-2o, D-2, D-4, D-5; PG 17.11, observed).
#[test]
fn t_surface_dropped() {
    let c = MemCatalog::new();
    all_fail(
        &c,
        near("ROW"),
        &[
            "VALUES ROW(1)",
            "VALUES ROW(1), ROW(2)",
            "SELECT a IN (VALUES ROW(1)) FROM t",
            "SELECT 1 UNION VALUES ROW(1)",
        ],
    );
    all_fail(
        &c,
        near("["),
        &[
            "SELECT [1]",
            "SELECT a = ANY ([1]) FROM t",
            "SELECT ARRAY[([1])]",
            "SELECT ARRAY[coalesce([1])]",
            "SELECT ARRAY[[(SELECT [1])]]",
        ],
    );
    // Directly in an array's brackets they are a row of the array (card C-2y, D-5).
    for sql in [
        "SELECT ARRAY[[1],[2]]",
        "SELECT ARRAY[[[1], [2]], [[3], [4]]]",
    ] {
        let expected = Expect::Outputs(&[("array", "integer[]")]);
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // A precision after the constant with no field before it.
    all_fail(
        &c,
        near("("),
        &[
            "SELECT INTERVAL '1 day' (3)",
            "SELECT (INTERVAL '1 day' (3)) FROM t",
        ],
    );
    // INSERT without INTO.
    all_fail(
        &c,
        near("u"),
        &["INSERT u VALUES (1, 'x')", "INSERT u DEFAULT VALUES"],
    );
    all_fail(&c, near("\"u\""), &["INSERT \"u\" VALUES (1, 'x')"]);
    all_fail(&c, near("public"), &["INSERT public.u VALUES (1, 'x')"]);
    all_fail(&c, near("zz"), &["INSERT zz VALUES (1)"]);
    all_fail(
        &c,
        (
            "42601",
            "syntax error: JOIN without ON, USING or NATURAL".to_owned(),
        ),
        &[
            "SELECT 1 FROM t JOIN u",
            "SELECT 1 FROM t LEFT JOIN u",
            "SELECT 1 FROM t FULL OUTER JOIN u",
            "SELECT 1 FROM t JOIN u, tv",
            "SELECT 1 FROM t JOIN u ON true JOIN tv",
            "SELECT 1 FROM t JOIN u JOIN tv ON true",
            "SELECT 1 FROM t JOIN zz",
            "SELECT 1 FROM (SELECT 1 FROM t JOIN u) x",
            "UPDATE t SET a = 1 FROM u JOIN tv",
            "DELETE FROM t USING u JOIN tv",
        ],
    );
    for (sql, expected) in [
        (
            "SELECT 1 FROM t JOIN u JOIN tv ON true ON true",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT 1 FROM (t CROSS JOIN u) JOIN tv ON true",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT 1 FROM t NATURAL JOIN u JOIN tv ON true",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // A parenthesized query as the target of UPDATE or DELETE.
    all_fail(
        &c,
        near("("),
        &[
            "UPDATE (SELECT 1 AS a) x SET a = 1",
            "UPDATE (VALUES (1)) x SET a = 1",
            "DELETE FROM (SELECT 1 AS a) x",
            "DELETE FROM (VALUES (1)) x",
            "DELETE FROM (TABLE t)",
        ],
    );
    all_fail(
        &c,
        (
            "42601",
            "syntax error: LIMIT and FETCH in one query".to_owned(),
        ),
        &[
            "SELECT a FROM t LIMIT 1 FETCH FIRST 1 ROW ONLY",
            "SELECT a FROM t FETCH FIRST 1 ROW ONLY LIMIT 1",
            "SELECT a FROM t FETCH FIRST ROW ONLY FOR UPDATE LIMIT 2",
            "SELECT (SELECT 1 LIMIT 1 FETCH FIRST ROW ONLY)",
            "INSERT INTO u (a) SELECT 1 LIMIT 1 FETCH FIRST ROW ONLY",
        ],
    );
    // `*` is the whole argument list of a call, without DISTINCT or ALL.
    all_fail(
        &c,
        near("*"),
        &[
            "SELECT count(a, *) FROM t",
            "SELECT count(a, *, a) FROM t",
            "SELECT count(DISTINCT *) FROM t",
            "SELECT count(ALL *) FROM t",
            "SELECT count(DISTINCT *, a) FROM t",
            "SELECT count(DISTINCT a, *) FROM t",
            "SELECT nosuch(a, *) FROM t",
            "SELECT (count(a, *)) FROM t",
        ],
    );
    all_fail(
        &c,
        near(","),
        &["SELECT count(*, a) FROM t", "SELECT count(*, *)"],
    );
    // What only an aggregate takes: 42809, after a fault of an argument and 42883.
    all_fail(
        &c,
        (
            "42809",
            "count(*) must be used to call a parameterless aggregate function".to_owned(),
        ),
        &[
            "SELECT count()",
            "SELECT \"count\"()",
            "SELECT count() FROM t WHERE zz",
            "SELECT 1 FROM t WHERE count()",
            "SELECT sum(count()) FROM t",
        ],
    );
    all_fail(
        &c,
        (
            "42809",
            "pg_catalog.count(*) must be used to call a parameterless aggregate function"
                .to_owned(),
        ),
        &["SELECT pg_catalog.count()"],
    );
    all_fail(
        &c,
        (
            "42809",
            "now(*) specified, but now is not an aggregate function".to_owned(),
        ),
        &["SELECT now(*)"],
    );
    all_fail(
        &c,
        (
            "42809",
            "pg_catalog.now(*) specified, but pg_catalog.now is not an aggregate function"
                .to_owned(),
        ),
        &["SELECT pg_catalog.now(*)"],
    );
    all_fail(
        &c,
        (
            "42809",
            "DISTINCT specified, but abs is not an aggregate function".to_owned(),
        ),
        &["SELECT abs(DISTINCT a) FROM t"],
    );
    all_fail(
        &c,
        (
            "42809",
            "DISTINCT specified, but pg_catalog.abs is not an aggregate function".to_owned(),
        ),
        &["SELECT pg_catalog.abs(DISTINCT a) FROM t"],
    );
    all_fail(
        &c,
        (
            "42809",
            "DISTINCT specified, but int4 is not an aggregate function".to_owned(),
        ),
        &[
            "SELECT int4(DISTINCT c) FROM t",
            "SELECT int4(DISTINCT 'x')",
        ],
    );
    all_fail(
        &c,
        (
            "42809",
            "DISTINCT specified, but length is not an aggregate function".to_owned(),
        ),
        &["SELECT length(DISTINCT 'x')"],
    );
    all_fail(
        &c,
        (
            "42809",
            "DISTINCT specified, but varchar is not an aggregate function".to_owned(),
        ),
        &["SELECT \"varchar\"(DISTINCT a) FROM t"],
    );
    all_fail(
        &c,
        (
            "42809",
            "DISTINCT specified, but pg_catalog.int8 is not an aggregate function".to_owned(),
        ),
        &["SELECT pg_catalog.int8(DISTINCT 1)"],
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT abs(DISTINCT zz) FROM t",
        Expect::Err("42703", "column \"zz\" does not exist", "", ""),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT abs(DISTINCT b) FROM t",
        Expect::Err(
            "42883",
            "function abs(text) does not exist",
            "",
            NO_FUNCTION,
        ),
    );
    for (sql, expected) in [
        (
            "SELECT abs(ALL a) FROM t",
            Expect::Outputs(&[("abs", "integer")]),
        ),
        (
            "SELECT count(ALL a) FROM t",
            Expect::Outputs(&[("count", "bigint")]),
        ),
        (
            "SELECT count(DISTINCT a) FROM t",
            Expect::Outputs(&[("count", "bigint")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // The constructs PG17 has a grammar rule for take neither word, and one argument at least.
    all_fail(
        &c,
        near("DISTINCT"),
        &[
            "SELECT coalesce(DISTINCT 1)",
            "SELECT coalesce(DISTINCT zz) FROM t",
            "SELECT nullif(DISTINCT 1, 2)",
        ],
    );
    all_fail(&c, near("ALL"), &["SELECT greatest(ALL 1, 2)"]);
    all_fail(
        &c,
        near(")"),
        &["SELECT coalesce()", "SELECT greatest()", "SELECT least()"],
    );
}

/// `t_parse_words`: a word the pin reads and leaves out of its tree is bound as
/// PG 17.11 binds it, or refused (card C-2o, D-3; PG 17.11, observed).
#[test]
fn t_parse_words() {
    let c = MemCatalog::new();
    // END after a complete statement: the rest of the string is not dropped.
    all_fail(
        &c,
        near("END"),
        &[
            "DELETE FROM t END WHERE a = 1",
            "DELETE FROM t WHERE a = 1 END",
            "UPDATE t SET a = 1 END WHERE a = 2",
            "SELECT a FROM t END; DELETE FROM t",
            "SELECT a FROM t END-EXEC",
            "INSERT INTO u VALUES (1, 'x') END ON CONFLICT DO NOTHING",
        ],
    );
    all_fail(&c, near("end"), &["SELECT a FROM t end"]);
    all_fail(
        &c,
        ("0A000", "not supported yet: COMMIT".to_owned()),
        &["END"],
    );
    for (sql, expected) in [
        (
            "SELECT a FROM t \"end\"",
            Expect::Outputs(&[("a", "integer")]),
        ),
        ("SELECT 1; END", Expect::Outputs(&[("?column?", "integer")])),
        (
            "SELECT CASE WHEN true THEN 1 END",
            Expect::Outputs(&[("case", "integer")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // LIMIT ALL is a limit, a null one.
    for (sql, expected) in [
        (
            "SELECT a FROM t LIMIT ALL",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT a FROM t limit all",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT a FROM t LIMIT /* x */ ALL",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT a FROM t LIMIT ALL OFFSET 1",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT a FROM t OFFSET 1 LIMIT ALL",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT a FROM t LIMIT ALL FOR UPDATE",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT a FROM t FOR UPDATE LIMIT ALL",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "(SELECT a FROM t LIMIT ALL) OFFSET 1",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "(SELECT a FROM t OFFSET 1) LIMIT ALL",
            Expect::Outputs(&[("a", "integer")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    all_fail(
        &c,
        ("42601", "multiple LIMIT clauses not allowed".to_owned()),
        &[
            "(SELECT a FROM t LIMIT 1) LIMIT ALL",
            "(SELECT a FROM t LIMIT ALL) LIMIT 1",
            "(SELECT a FROM t LIMIT ALL) FETCH FIRST ROW ONLY",
            "(SELECT a FROM t FETCH FIRST ROW ONLY) LIMIT ALL",
        ],
    );
    all_fail(
        &c,
        (
            "42601",
            "syntax error: LIMIT and FETCH in one query".to_owned(),
        ),
        &[
            "SELECT a FROM t LIMIT ALL FETCH FIRST ROW ONLY",
            "SELECT a FROM t FETCH FIRST ROW ONLY LIMIT ALL",
        ],
    );
    all_fail(
        &c,
        ("0A000", "not supported yet: LIMIT in DELETE".to_owned()),
        &[
            "DELETE FROM t LIMIT ALL",
            "DELETE FROM t WHERE a = 1 LIMIT ALL",
        ],
    );
    // 42601 with the parser's own text.
    for sql in [
        "SELECT a FROM t LIMIT ALL FOR UPDATE LIMIT 1",
        "SELECT a FROM t LIMIT ALL + 1",
        "SELECT a FROM t LIMIT ALL ALL",
        "SELECT count(*) FILTER > 1 FROM t",
        "SELECT (count(*) FILTER ( ) FROM t",
        "SELECT a FROM t GROUP BY a HAVING count(*) FILTER > 1",
        "SELECT a FROM t isnull",
        "SELECT a AS isnull FROM t ORDER BY isnull",
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect_err(sql);
        assert_eq!(support::parts(&error).0, "42601", "{sql}");
    }
    all_fail(
        &c,
        ("42703", "column \"all\" does not exist".to_owned()),
        &["SELECT a FROM t LIMIT \"all\""],
    );
    // LOCAL after INSERT or INTO is a name.
    all_fail(
        &c,
        ("42P01", "relation \"local\" does not exist".to_owned()),
        &[
            "INSERT INTO local (a) VALUES (1)",
            "INSERT INTO LOCAL VALUES (1)",
            "INSERT INTO LOCAL SELECT 1",
            "INSERT INTO LOCAL DEFAULT VALUES",
        ],
    );
    all_fail(
        &c,
        ("42P01", "relation \"local.t\" does not exist".to_owned()),
        &["INSERT INTO local.t VALUES (1)"],
    );
    all_fail(
        &c,
        (
            "0A000",
            "not supported yet: table aliases in INSERT".to_owned(),
        ),
        &[
            "INSERT INTO LOCAL t VALUES (1)",
            "INSERT LOCAL t VALUES (1)",
        ],
    );
    // FILTER is a word of the grammar only before `(` and WHERE.
    all_fail(
        &c,
        ("0A000", "not supported yet: FILTER".to_owned()),
        &["SELECT count(*) FILTER /* x */ ( WHERE true) FROM t"],
    );
    for (sql, expected) in [
        (
            "SELECT filter.a FROM t filter",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT a AS filter FROM t",
            Expect::Outputs(&[("filter", "integer")]),
        ),
        (
            "SELECT \"count\"(*) \"filter\" FROM t",
            Expect::Outputs(&[("filter", "bigint")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // GLOBAL is a name, wherever it stands. After a table it is the alias, which hides
    // the table's own name: `t.a` below is the outer row's, of query level 0.
    for (sql, level) in [
        (
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM t global WHERE t.a = 1)",
            0,
        ),
        (
            "UPDATE t SET b = 'z' WHERE EXISTS (SELECT 1 FROM t global WHERE t.a = 1)",
            0,
        ),
        (
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM t WHERE t.a = 1)",
            1,
        ),
    ] {
        let bound = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
        let exists = bound.where_clause.as_ref().expect(sql);
        let nucleus_sql::SetExpr::Select(inner) = &exists.subqueries[0].query.body else {
            panic!("{sql}: not one SELECT");
        };
        let column = &inner.where_clause.as_ref().expect(sql).args[0];
        assert!(
            matches!(column.head, nucleus_sql::Head::Column { attno: 1, .. }),
            "{sql}: {column:?}"
        );
        assert_eq!(column.var_level, level, "{sql}");
    }
    for (sql, table) in [
        ("DELETE FROM t USING u GLOBAL WHERE u.a = t.a", "u"),
        ("SELECT t.a FROM t GLOBAL", "t"),
        ("DELETE FROM t GLOBAL WHERE t.a = 1", "t"),
        ("UPDATE t GLOBAL SET a = 1 WHERE t.a = 1", "t"),
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect_err(sql);
        let (code, message, _, hint) = support::parts(&error);
        assert_eq!(code, "42P01", "{sql}");
        assert_eq!(
            message,
            format!("invalid reference to FROM-clause entry for table \"{table}\""),
            "{sql}"
        );
        assert_eq!(
            hint.as_deref(),
            Some("Perhaps you meant to reference the table alias \"global\"."),
            "{sql}"
        );
    }
    for (sql, expected) in [
        (
            "SELECT global.a FROM t GLOBAL",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT \"global\".a FROM t Global",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT global.a FROM t GLOBAL JOIN u ON true",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT 1 FROM t LEFT JOIN u GLOBAL ON t.a = global.a",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT 1 FROM t CROSS JOIN u GLOBAL CROSS JOIN t x",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT a GLOBAL FROM t",
            Expect::Outputs(&[("global", "integer")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // 42601 with the parser's own text: GLOBAL after an alias, and the fields between
    // INTERVAL and its constant, or after the constant that has a precision before it.
    for sql in [
        "DELETE FROM t x GLOBAL WHERE a = 1",
        "UPDATE t x GLOBAL SET a = 1",
        "SELECT a FROM t x GLOBAL JOIN u ON true",
        "SELECT INTERVAL DAY '1'",
        "SELECT INTERVAL YEAR '1'",
        "SELECT INTERVAL MONTH '1'",
        "SELECT INTERVAL HOUR '1'",
        "SELECT INTERVAL MINUTE '1'",
        "SELECT INTERVAL SECOND '1'",
        "SELECT INTERVAL YEAR TO MONTH '1'",
        "SELECT INTERVAL DAY TO HOUR '1'",
        "SELECT INTERVAL DAY TO MINUTE '1'",
        "SELECT INTERVAL DAY TO SECOND '1'",
        "SELECT INTERVAL HOUR TO MINUTE '1'",
        "SELECT INTERVAL HOUR TO SECOND '1'",
        "SELECT INTERVAL MINUTE TO SECOND '1'",
        "SELECT INTERVAL DAY (2) '1'",
        "SELECT INTERVAL SECOND (2) '1.234'",
        "SELECT INTERVAL DAY TO SECOND (2) '1'",
        "SELECT INTERVAL /* x */ DAY /* x */ TO /* x */ HOUR /* x */ '1'",
        "SELECT INTERVAL DAY '1' DAY",
        "SELECT INTERVAL DAY E'1'",
        "SELECT INTERVAL DAY (0) $$1$$",
        "DELETE FROM t WHERE INTERVAL DAY '1' > INTERVAL '0'",
        "SELECT INTERVAL (0) '1' DAY",
        "SELECT INTERVAL (0) '1' SECOND",
        "SELECT INTERVAL (0) '1' (3)",
        "SELECT INTERVAL (0) '1' '2'",
        "SELECT a::INTERVAL (0) '1' FROM t",
        "SELECT 1 AS INTERVAL (0) '1'",
        "SELECT 1 FROM interval (0) '1'",
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect_err(sql);
        assert_eq!(support::parts(&error).0, "42601", "{sql}");
    }
    // A precision between INTERVAL and its constant is the input's: the tree is that of
    // the cast, and not that of the constant without it.
    let tree = |sql: &str| {
        let bound = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
        format!("{:?} {:?}", bound.query, bound.where_clause)
    };
    for (written, cast, without) in [
        (
            "SELECT INTERVAL (0) '0.4 seconds'",
            "SELECT '0.4 seconds'::interval(0)",
            "SELECT INTERVAL '0.4 seconds'",
        ),
        (
            "SELECT interval /* x */ ( 0 ) /* x */ '0.4 seconds'",
            "SELECT CAST('0.4 seconds' AS interval(0))",
            "SELECT INTERVAL '0.4 seconds'",
        ),
        (
            "DELETE FROM t WHERE INTERVAL (0) '0.4 seconds' > INTERVAL '0'",
            "DELETE FROM t WHERE '0.4 seconds'::interval(0) > INTERVAL '0'",
            "DELETE FROM t WHERE INTERVAL '0.4 seconds' > INTERVAL '0'",
        ),
        (
            "SELECT INTERVAL (0) '1' + INTERVAL (1) '2'",
            "SELECT '1'::interval(0) + '2'::interval(1)",
            "SELECT INTERVAL '1' + INTERVAL '2'",
        ),
    ] {
        assert_eq!(tree(written), tree(cast), "{written}");
        assert_ne!(tree(written), tree(without), "{written}");
    }
    for (sql, expected) in [
        (
            "SELECT INTERVAL (0) '0.4 seconds'",
            Expect::Outputs(&[("interval", "interval(0)")]),
        ),
        (
            "SELECT INTERVAL (0) '0.4 seconds' \"day\"",
            Expect::Outputs(&[("day", "interval(0)")]),
        ),
        (
            "SELECT INTERVAL (99) '1'",
            Expect::Outputs(&[("interval", "interval(6)")]),
        ),
        (
            "SELECT INTERVAL (0) '1' ISNULL",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT INTERVAL (0) '1' FROM t GROUP BY '1'::interval(0)",
            Expect::Outputs(&[("interval", "interval(0)")]),
        ),
        // A cast, and a column, an alias or a function named interval.
        (
            "SELECT CAST('0.4 seconds' AS interval(0))",
            Expect::Outputs(&[("interval", "interval(0)")]),
        ),
        (
            "SELECT '0.4 seconds'::interval(0)",
            Expect::Outputs(&[("interval", "interval(0)")]),
        ),
        (
            "SELECT x.interval, 'a' FROM (SELECT 1 AS interval) x",
            Expect::Outputs(&[("interval", "integer"), ("?column?", "text")]),
        ),
        (
            "SELECT interval, '1' FROM (SELECT 1 AS interval) x",
            Expect::Outputs(&[("interval", "integer"), ("?column?", "text")]),
        ),
        (
            "SELECT a interval FROM t",
            Expect::Outputs(&[("interval", "integer")]),
        ),
        (
            "SELECT interval.a FROM t interval",
            Expect::Outputs(&[("a", "integer")]),
        ),
        (
            "SELECT \"interval\" ('1')",
            Expect::Outputs(&[("interval", "interval")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    let bound = support::bind(&c, "postgres", DEFAULT_PATH, "SELECT INTERVAL (99) '1'").unwrap();
    assert_eq!(bound.notices.len(), 1);
    assert_eq!(
        bound.notices[0].message,
        "INTERVAL(99) precision reduced to maximum allowed, 6"
    );
    // A constant the slice refuses is refused with the precision before it.
    all_fail(
        &c,
        (
            "0A000",
            "not supported yet: escape string constants".to_owned(),
        ),
        &["SELECT INTERVAL (0) E'0.4 seconds'"],
    );
    // After a period the word is a name: the parser stops at the constant.
    let error = support::bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT pg_catalog.interval (0) '1'",
    )
    .expect_err("a qualified interval");
    let (code, message, _, _) = support::parts(&error);
    assert_eq!(code, "42601");
    assert!(message.contains("found: '1'"), "{message}");
    // A postfix ISNULL is IS NULL.
    for (sql, expected) in [
        (
            "SELECT a ISNULL FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT a isnull FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT a ISNULL IS NULL FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT a + 1 ISNULL FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT NOT a ISNULL FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT a = 1 ISNULL FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT (a ISNULL) FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT a ISNULL ISNULL FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT 1 FROM t WHERE a ISNULL AND b ISNULL",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT a ISNULL AS x FROM t",
            Expect::Outputs(&[("x", "boolean")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // A name, and never an operator.
    for (sql, expected) in [
        (
            "SELECT a \"isnull\" FROM t",
            Expect::Outputs(&[("isnull", "integer")]),
        ),
        (
            "SELECT a AS isnull FROM t",
            Expect::Outputs(&[("isnull", "integer")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // A call, also where the word before it could end an expression.
    for sql in [
        "SELECT isnull(a) FROM t",
        "SELECT a FROM t ORDER BY isnull(a)",
        "SELECT a BETWEEN isnull(a) AND 1 FROM t",
    ] {
        run(
            &c,
            "postgres",
            DEFAULT_PATH,
            sql,
            Expect::Err(
                "42883",
                "function isnull(integer) does not exist",
                "",
                NO_FUNCTION,
            ),
        );
    }
    all_fail(
        &c,
        ("42704", "type \"isnull\" does not exist".to_owned()),
        &[
            "SELECT a::isnull FROM t",
            "SELECT a FROM t ORDER BY isnull '1'",
        ],
    );
    // The word is no relation's name (card C-2x, D-3).
    all_fail(&c, near("isnull"), &["UPDATE isnull SET a = 1"]);
    // 17.11 names the word after it: a function's call in FROM may begin with it.
    let sql = "DELETE FROM t USING isnull WHERE a = 1";
    let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap_err();
    assert_eq!(support::parts(&error).0, "42601", "{sql}");
    all_fail(
        &c,
        ("42703", "column t.isnull does not exist".to_owned()),
        &["SELECT t.isnull FROM t"],
    );
    // A column may have the name of a word the rules read: after a period any word, and
    // without one a word PG17 does not reserve.
    for (sql, expected) in [
        (
            "SELECT x.on ISNULL FROM (SELECT 1 AS on) x",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT by ISNULL FROM (SELECT 1 AS by) x",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT set ISNULL FROM (SELECT 1 AS set) x",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT update ISNULL FROM (SELECT 1 AS update) x",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT (SELECT x.limit all) FROM (SELECT 1 AS limit) x",
            Expect::Outputs(&[("all", "integer")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
}

// ---------------------------------------------------------------------------
// How operators group (card C-2q)
// ---------------------------------------------------------------------------

/// The levels of PG17's gram.y, from the loosest to the tightest: its `%left`,
/// `%right` and `%nonassoc` lines, in their order, with the levels of refused
/// forms and of what is no operator left out (card C-2q, D-1). Written from the
/// grammar, never from `src/parse.rs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Level {
    /// `%left OR`.
    Or,
    /// `%left AND`.
    And,
    /// `%right NOT`.
    Not,
    /// `%nonassoc IS ISNULL NOTNULL`.
    Is,
    /// `%nonassoc '<' '>' '=' LESS_EQUALS GREATER_EQUALS NOT_EQUALS`.
    Comparison,
    /// `%nonassoc BETWEEN IN_P LIKE ILIKE SIMILAR NOT_LA`.
    Pattern,
    /// `%left Op OPERATOR`: every operator that has no level of its own, the prefix
    /// ones but the signs included.
    Op,
    /// `%left '+' '-'`.
    Additive,
    /// `%left '*' '/' '%'`.
    Multiplicative,
    /// `%left '^'`.
    Power,
    /// `%right UMINUS`: a prefix `-` or `+`.
    Sign,
    /// `%left TYPECAST`.
    Typecast,
}

impl Level {
    /// Whether the grammar declares the level `%nonassoc`.
    fn associates(self) -> bool {
        !matches!(self, Level::Is | Level::Comparison | Level::Pattern)
    }
}

/// The infix operators and constructs, by level: a spelling stands between two
/// operands, `BETWEEN l AND` with its low bound.
const INFIX: &[(Level, &[&str])] = &[
    (Level::Or, &["OR"]),
    (Level::And, &["AND"]),
    (Level::Is, &["IS DISTINCT FROM", "IS NOT DISTINCT FROM"]),
    (Level::Comparison, &["=", "<>", "!=", "<", ">", "<=", ">="]),
    (
        Level::Pattern,
        &[
            "LIKE",
            "NOT LIKE",
            "ILIKE",
            "NOT ILIKE",
            "BETWEEN l AND",
            "NOT BETWEEN l AND",
        ],
    ),
    (
        Level::Op,
        &[
            "~",
            "~*",
            "!~",
            "!~*",
            "~~",
            "~~*",
            "!~~",
            "!~~*",
            "||",
            "|",
            "&",
            "#",
            "<<",
            ">>",
            "&&",
            "^@",
            "->",
            "->>",
            "#>",
            "#>>",
            "@>",
            "<@",
            "#-",
            "@?",
            "@@",
            "?",
            "?&",
            "?|",
            "##",
            "&<",
            "&>",
            "?-",
            "&<|",
            "|&>",
            "<->",
            "<^",
            ">^",
            "?#",
            "?||",
            "?-|",
            "~=",
            "<<|",
            "|>>",
            "@",
            "<=>",
            "<#>",
            "<%%>",
            "~<~",
            "OPERATOR(+)",
            "OPERATOR(public.=)",
            "OPERATOR(public.*)",
        ],
    ),
    (Level::Additive, &["+", "-"]),
    (Level::Multiplicative, &["*", "/", "%"]),
    (Level::Power, &["^"]),
];

/// The constructs that stand after their one operand, by level.
const POSTFIX: &[(Level, &[&str])] = &[
    (
        Level::Is,
        &[
            "IS NULL",
            "IS NOT NULL",
            "IS TRUE",
            "IS NOT TRUE",
            "IS FALSE",
            "IS NOT FALSE",
            "ISNULL",
            "NOTNULL",
        ],
    ),
    (
        Level::Comparison,
        &[
            "= ANY (r)",
            "<> ALL (r)",
            "< SOME (r)",
            "= ANY (SELECT q FROM w)",
            "<> ALL (SELECT q FROM w)",
            ">= SOME (SELECT q FROM w)",
        ],
    ),
    (
        Level::Pattern,
        &[
            "IN (l, m)",
            "NOT IN (l, m)",
            "IN (SELECT q FROM w)",
            "NOT IN (SELECT q FROM w)",
        ],
    ),
    (
        Level::Op,
        &[
            "~~ ANY (r)",
            "!~ ALL (r)",
            "~~ ANY (SELECT q FROM w)",
            "~* ALL (SELECT q FROM w)",
        ],
    ),
    (Level::Typecast, &["::bool"]),
];

/// The prefix operators, by level.
const PREFIX: &[(Level, &[&str])] = &[
    (Level::Not, &["NOT"]),
    (
        Level::Op,
        &["~", "@", "!!", "|/", "||/", "@-@", "#", "@@", "?-", "?|"],
    ),
    (Level::Sign, &["-", "+"]),
];

/// A table's spellings, each with its level.
fn spellings(table: &[(Level, &[&'static str])]) -> Vec<(Level, &'static str)> {
    table
        .iter()
        .flat_map(|(level, all)| all.iter().map(|spelling| (*level, *spelling)))
        .collect()
}

/// A parse-tree expression with every operator in parentheses and those written
/// left out: two expressions print alike when they group alike. A kind of
/// expression the pairs do not hold fails the test.
fn grouped(expr: &sqlparser::ast::Expr) -> String {
    use sqlparser::ast::{CastKind, Expr, InTarget};
    let not = |negated: &bool| if *negated { "NOT " } else { "" };
    match expr {
        Expr::Nested(inner) => grouped(inner),
        Expr::Identifier(name) => name.value.clone(),
        Expr::Subquery(query) => format!("[{query}]"),
        Expr::Exists {
            subquery,
            negated: false,
        } => format!("(EXISTS [{subquery}])"),
        Expr::BinaryOp { left, op, right } => {
            format!("({} {op} {})", grouped(left), grouped(right))
        }
        Expr::UnaryOp { op, expr } => format!("({op} {})", grouped(expr)),
        Expr::Cast {
            kind: CastKind::DoubleColon,
            expr,
            data_type,
            format: None,
        } => format!("({} :: {data_type})", grouped(expr)),
        Expr::IsNull(e) => format!("({} IS NULL)", grouped(e)),
        Expr::IsNotNull(e) => format!("({} IS NOT NULL)", grouped(e)),
        Expr::IsTrue(e) => format!("({} IS TRUE)", grouped(e)),
        Expr::IsNotTrue(e) => format!("({} IS NOT TRUE)", grouped(e)),
        Expr::IsFalse(e) => format!("({} IS FALSE)", grouped(e)),
        Expr::IsNotFalse(e) => format!("({} IS NOT FALSE)", grouped(e)),
        Expr::IsDistinctFrom(l, r) => {
            format!("({} IS DISTINCT FROM {})", grouped(l), grouped(r))
        }
        Expr::IsNotDistinctFrom(l, r) => {
            format!("({} IS NOT DISTINCT FROM {})", grouped(l), grouped(r))
        }
        Expr::Like {
            negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        } => format!(
            "({} {}LIKE {})",
            grouped(expr),
            not(negated),
            grouped(pattern)
        ),
        Expr::ILike {
            negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        } => format!(
            "({} {}ILIKE {})",
            grouped(expr),
            not(negated),
            grouped(pattern)
        ),
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => format!(
            "({} {}BETWEEN {} AND {})",
            grouped(expr),
            not(negated),
            grouped(low),
            grouped(high)
        ),
        Expr::In {
            expr,
            target,
            negated,
            global: false,
        } => {
            let target = match target {
                InTarget::List(list) => list.iter().map(grouped).collect::<Vec<_>>().join(", "),
                InTarget::Subquery(query) => format!("[{query}]"),
                other => panic!("no pair has this list: {other:?}"),
            };
            format!("({} {}IN ({target}))", grouped(expr), not(negated))
        }
        Expr::AnyOp {
            left,
            compare_op,
            right,
            is_some,
        } => format!(
            "({} {compare_op} {} ({}))",
            grouped(left),
            if *is_some { "SOME" } else { "ANY" },
            grouped(right)
        ),
        Expr::AllOp {
            left,
            compare_op,
            right,
        } => format!("({} {compare_op} ALL ({}))", grouped(left), grouped(right)),
        other => panic!("no pair holds this: {other:?}"),
    }
}

/// How the parser groups the one select item of `SELECT <expression> FROM t`.
fn grouping(expression: &str) -> String {
    use sqlparser::ast::{SelectItem, SetExpr, Statement};
    let sql = format!("SELECT {expression} FROM t");
    let parsed = nucleus_sql::parse(&sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let [Statement::Query(query)] = parsed.statements() else {
        panic!("{sql}: not one query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("{sql}: not a SELECT");
    };
    let [SelectItem::UnnamedExpr(expr)] = select.projection.as_slice() else {
        panic!("{sql}: not one expression: {:?}", select.projection);
    };
    grouped(expr)
}

/// What the grammar makes of two operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pair {
    /// The first is the operand of the second.
    Left,
    /// The second is the operand of the first.
    Right,
    /// They are of one level that does not associate.
    Refused,
}

/// The rule of an operator of level `first` before one of level `second` that
/// both want the operand between them.
fn contest(first: Level, second: Level) -> Pair {
    match first.cmp(&second) {
        std::cmp::Ordering::Greater => Pair::Left,
        std::cmp::Ordering::Less => Pair::Right,
        std::cmp::Ordering::Equal if first.associates() => Pair::Left,
        std::cmp::Ordering::Equal => Pair::Refused,
    }
}

/// `t_operator_pairs` (card C-2q, D-1 to D-3): every ordered pair of the operators
/// the binder accepts groups, or is refused, as gram.y's levels say. PG 17.11's own
/// grouping of the same 11,801 expressions, `pg_get_viewdef` over a type that has
/// every operator, agrees with the rule in each
/// (`~/.cache/nv3-review/C-2q-probes/table.py`, `out/pairs.json`).
#[test]
fn t_operator_pairs() {
    let c = MemCatalog::new();
    let (infix, postfix, prefix) = (spellings(INFIX), spellings(POSTFIX), spellings(PREFIX));
    assert_eq!((infix.len(), postfix.len(), prefix.len()), (74, 23, 13));
    // The expression as written, the grouping to the left and the one to the right.
    let mut pairs: Vec<(String, String, String, Pair)> = Vec::new();
    for &(level, i) in &infix {
        for &(second, j) in &infix {
            pairs.push((
                format!("a {i} b {j} c"),
                format!("(a {i} b) {j} c"),
                format!("a {i} (b {j} c)"),
                contest(level, second),
            ));
        }
        for &(second, q) in &postfix {
            pairs.push((
                format!("a {i} b {q}"),
                format!("(a {i} b) {q}"),
                format!("a {i} (b {q})"),
                contest(level, second),
            ));
        }
        // What has taken its operand is one, whatever the levels are; and a prefix
        // operator after an infix one has its operand to itself.
        for &(_, q) in &postfix {
            pairs.push((
                format!("a {q} {i} b"),
                format!("(a {q}) {i} b"),
                String::new(),
                Pair::Left,
            ));
        }
        for &(_, p) in &prefix {
            pairs.push((
                format!("a {i} {p} b"),
                String::new(),
                format!("a {i} ({p} b)"),
                Pair::Right,
            ));
        }
        for &(first, p) in &prefix {
            pairs.push((
                format!("{p} a {i} b"),
                format!("({p} a) {i} b"),
                format!("{p} (a {i} b)"),
                contest(first, level),
            ));
        }
    }
    for &(second, q) in &postfix {
        for &(_, r) in &postfix {
            pairs.push((
                format!("a {q} {r}"),
                format!("(a {q}) {r}"),
                String::new(),
                Pair::Left,
            ));
        }
        for &(first, p) in &prefix {
            pairs.push((
                format!("{p} a {q}"),
                format!("({p} a) {q}"),
                format!("{p} (a {q})"),
                contest(first, second),
            ));
        }
    }
    for &(_, p) in &prefix {
        for &(_, o) in &prefix {
            pairs.push((
                format!("{p} {o} a"),
                String::new(),
                format!("{p} ({o} a)"),
                Pair::Right,
            ));
        }
    }
    let asked: std::collections::BTreeSet<&str> =
        pairs.iter().map(|(written, ..)| written.as_str()).collect();
    assert_eq!((pairs.len(), asked.len()), (11_801, 11_801));
    // NOT before EXISTS, which the parser reads by a path of its own.
    let exists = "EXISTS (SELECT 1)";
    let not = Level::Not;
    for &(level, j) in infix.iter() {
        pairs.push((
            format!("NOT {exists} {j} b"),
            format!("(NOT ({exists})) {j} b"),
            format!("NOT (({exists}) {j} b)"),
            contest(not, level),
        ));
    }
    for &(level, q) in &postfix {
        pairs.push((
            format!("NOT {exists} {q}"),
            format!("(NOT ({exists})) {q}"),
            format!("NOT (({exists}) {q})"),
            contest(not, level),
        ));
    }
    assert_eq!(pairs.len(), 11_801 + 74 + 23);
    let mut found = [0; 3];
    for (written, left, right, pair) in &pairs {
        found[*pair as usize] += 1;
        match pair {
            Pair::Left => assert_eq!(grouping(written), grouping(left), "{written}"),
            Pair::Right => assert_eq!(grouping(written), grouping(right), "{written}"),
            Pair::Refused => {}
        }
        // The columns need not exist: the grammar's refusal comes before any name.
        let sql = format!("SELECT {written} FROM t");
        let refused = match support::bind(&c, "postgres", DEFAULT_PATH, &sql) {
            Ok(_) => false,
            Err(error) => support::parts(&error).0 == "42601",
        };
        assert_eq!(refused, *pair == Pair::Refused, "{sql}");
    }
    // 17.11 groups 8,721 of the 11,801 to the left and 2,909 to the right, and refuses
    // 171; of the 97 with EXISTS only OR and AND leave the NOT its operand alone.
    assert_eq!(found, [8_721 + 2, 2_909 + 95, 171]);
}

/// The outermost operation of a bound expression, by the operator's name or the
/// construct's words. An IN list is an OR of comparisons: one of one element is its
/// comparison.
fn head(expr: &nucleus_sql::Expr) -> String {
    match &expr.head {
        nucleus_sql::Head::Op(op) => op.operator.clone(),
        nucleus_sql::Head::Or if expr.args.len() == 1 => head(&expr.args[0]),
        nucleus_sql::Head::Not => "NOT".to_owned(),
        nucleus_sql::Head::Exists => "EXISTS".to_owned(),
        other => format!("{other:?}"),
    }
}

/// `t_operator_grouping` (card C-2q): what the grouping of a statement decides, its
/// types, its record and its refusal. 17.11's answers:
/// `~/.cache/nv3-review/C-2q-probes/ty/out/e.out`, `f.out` and `i.out`.
#[test]
fn t_operator_grouping() {
    let c = MemCatalog::new();
    let bound = |sql: &str| support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
    // D-1: the expression's type and its outermost operation.
    for (sql, r#type, operation) in [
        ("SELECT -a ^ 2 FROM t", "double precision", "^"),
        ("SELECT +a ^ 2 FROM t", "double precision", "^"),
        ("SELECT ~a + 1 FROM t", "integer", "~"),
        ("SELECT @ a - 5 FROM t", "integer", "@"),
        ("SELECT |/ 4 + 5", "double precision", "|/"),
        (
            "SELECT NOT EXISTS (SELECT 1 FROM u) IS NULL FROM t",
            "boolean",
            "NOT",
        ),
        (
            "SELECT NOT EXISTS (SELECT 1 FROM u) = true FROM t",
            "boolean",
            "NOT",
        ),
        (
            "SELECT NOT EXISTS (SELECT 1 FROM u) IN (true, false) FROM t",
            "boolean",
            "NOT",
        ),
        // The name was `exists`, as if no NOT were there.
        (
            "SELECT NOT EXISTS (SELECT 1 FROM u) FROM t",
            "boolean",
            "NOT",
        ),
        // D-2: what follows the query's parentheses is applied to the comparison.
        (
            "SELECT a = ANY (SELECT a FROM u) IN (true) FROM t",
            "boolean",
            "=",
        ),
        (
            "SELECT a = ANY (SELECT a FROM u)::text LIKE 't%' FROM t",
            "boolean",
            "~~",
        ),
        ("SELECT true = b ~ 'x' FROM t", "boolean", "="),
        ("SELECT b ~ 'x' IN (true) FROM t", "boolean", "="),
    ] {
        let statement = bound(sql);
        assert_eq!(
            support::outputs(&statement),
            [("?column?".to_owned(), r#type.to_owned())],
            "{sql}"
        );
        let item = &one_select(&statement).select_list[0].expr;
        assert_eq!(head(item), operation, "{sql}");
    }
    let ordered = "SELECT a FROM t ORDER BY -a ^ 2";
    let statement = bound(ordered);
    assert_eq!(
        support::outputs(&statement),
        [("a".to_owned(), "integer".to_owned())]
    );
    let key = &statement.query.as_ref().unwrap().order_by[0].key;
    assert_eq!(head(order_expr(key)), "^", "{ordered}");
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT ~$1 + 1",
        Expect::Params(&[("?column?", "integer")], &[23]),
    );
    // Rows a statement reads, deletes or changes: the condition is a NOT, over what
    // is written after EXISTS too.
    for (sql, below) in [
        (
            "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.a) IS NULL",
            "Is(Null)",
        ),
        (
            "DELETE FROM t WHERE NOT EXISTS (SELECT 1 FROM u) IS NULL",
            "Is(Null)",
        ),
        (
            "UPDATE t SET b = 'q' WHERE NOT EXISTS (SELECT 1 FROM u) IS DISTINCT FROM true",
            "IsDistinctFrom",
        ),
        ("DELETE FROM t WHERE NOT EXISTS (SELECT 1 FROM u)", "EXISTS"),
    ] {
        let statement = bound(sql);
        let condition = if statement.query.is_some() {
            one_select(&statement).where_clause.as_ref()
        } else {
            statement.where_clause.as_ref()
        }
        .expect(sql);
        assert_eq!(head(condition), "NOT", "{sql}");
        let inner = head(&condition.args[0]);
        assert!(inner.starts_with(below), "{sql}: {inner}");
    }
    // The types an operand has only where it stands as on 17.11.
    for (sql, expected) in [
        (
            "SELECT 'a' = ANY (SELECT b FROM t)::text FROM t",
            Expect::Outputs(&[("text", "text")]),
        ),
        (
            "SELECT 'a' = ANY (SELECT b FROM t)::text::text[] FROM t",
            Expect::Outputs(&[("text", "text[]")]),
        ),
        // The query's own `)` ends it, with others, a second quantifier and comments
        // inside.
        (
            "SELECT 'a' = ANY (SELECT (b) FROM t WHERE (a = 1))::text FROM t",
            Expect::Outputs(&[("text", "text")]),
        ),
        (
            "SELECT 'a' = ANY (SELECT b FROM t WHERE a = ANY (SELECT a FROM u))::text FROM t",
            Expect::Outputs(&[("text", "text")]),
        ),
        (
            "SELECT 'x' = ANY /* c */ (/* c */ SELECT b FROM t)::text FROM t",
            Expect::Outputs(&[("text", "text")]),
        ),
        (
            "SELECT b !~~* ALL (SELECT d FROM u)::text FROM t",
            Expect::Outputs(&[("text", "text")]),
        ),
        // Written inside the quantifier's parentheses, the cast is the query's.
        (
            "SELECT 1 = ANY ((SELECT ARRAY[1,2])::int4[]) FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT (a = 1) = true FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT a IS NULL IS NULL FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT a IN (1) IN (true) FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT a = 1 IS NULL FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT a IN (1) = true FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        // BETWEEN's low bound is a `b_expr`.
        (
            "SELECT true BETWEEN a IS DISTINCT FROM 1 AND true FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT true BETWEEN a = 1 IS NOT DISTINCT FROM true AND true FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT true BETWEEN b ~ 'x' AND true FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        (
            "SELECT true BETWEEN (a IS NULL) AND true FROM t",
            Expect::Outputs(&[("?column?", "boolean")]),
        ),
        // D-5: the minuses over a constant are its sign wherever it stands.
        (
            "SELECT -2147483648 + 1",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT -2147483648 * a FROM t",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT ~ -2147483648",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT + -2147483648",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT -(-(-2147483648))",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT -0x80000000 + 1",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
        (
            "SELECT - -2147483648",
            Expect::Outputs(&[("?column?", "bigint")]),
        ),
        (
            "SELECT - +2147483648",
            Expect::Outputs(&[("?column?", "bigint")]),
        ),
        (
            "SELECT -9223372036854775808 + 1",
            Expect::Outputs(&[("?column?", "bigint")]),
        ),
        (
            "SELECT -5 * a FROM t",
            Expect::Outputs(&[("?column?", "integer")]),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
    // The sign is no call; over a column it is one.
    let calls = |sql: &str| {
        let statement = bound(sql);
        let functions = &statement.privileges.functions;
        functions.iter().any(|function| function.name == "int4um")
    };
    assert!(!calls("SELECT -5 * a FROM t"));
    assert!(calls("SELECT -a * 5 FROM t"));
    // What the grouping makes a fault of the types.
    const NO_OPERATOR: &str = "No operator matches the given name and argument types. You might need to add explicit type casts.";
    const NOT_UNIQUE: &str =
        "Could not choose a best candidate operator. You might need to add explicit type casts.";
    for (sql, code, message, hint) in [
        (
            "SELECT -'5' ^ 2",
            "42725",
            "operator is not unique: - unknown",
            NOT_UNIQUE,
        ),
        (
            "SELECT -$1 ^ 2",
            "42725",
            "operator is not unique: - unknown",
            NOT_UNIQUE,
        ),
        (
            "SELECT NOT EXISTS (SELECT 1 FROM u)::text FROM t",
            "42804",
            "argument of NOT must be type boolean, not type text",
            "",
        ),
        (
            "SELECT a = ANY (SELECT a FROM u) + 1 FROM t",
            "42883",
            "operator does not exist: boolean + integer",
            NO_OPERATOR,
        ),
        (
            "SELECT 1 = ANY (SELECT ARRAY[1,2])::int4[] FROM t",
            "42883",
            "operator does not exist: integer = integer[]",
            NO_OPERATOR,
        ),
        (
            "SELECT a = b ~ 'x' FROM t",
            "42883",
            "operator does not exist: integer = boolean",
            NO_OPERATOR,
        ),
        (
            "SELECT b LIKE d ~ 'q' FROM t, u",
            "42883",
            "operator does not exist: text ~~ boolean",
            NO_OPERATOR,
        ),
        (
            "SELECT b ~ 'x' LIKE 't' FROM t",
            "42883",
            "operator does not exist: boolean ~~ unknown",
            NO_OPERATOR,
        ),
    ] {
        run(
            &c,
            "postgres",
            DEFAULT_PATH,
            sql,
            Expect::Err(code, message, "", hint),
        );
    }
    // The array of a quantifier holds an expression of every level. `text[] || text[]`
    // is no operator of the slice, so the parse is what there is to see.
    assert_eq!(grouping("b ~~ ANY (r || s)"), "(b ~~ ANY ((r || s)))");
    // 42601 with the word as the statement or the tree has it.
    for (token, statements) in [
        // D-2: no infix operator stands before the quantifier.
        ("ANY", &["UPDATE t SET c = ANY (SELECT a FROM u)"][..]),
        ("ALL", &["SELECT a <> + ALL (SELECT a FROM u) FROM t"]),
        ("any", &["SELECT any((SELECT 1))"]),
        // D-3: the levels that do not associate.
        (
            "=",
            &[
                "SELECT a = 1 = true FROM t",
                "SELECT a = 1 = ANY (ARRAY[true]) FROM t",
                "UPDATE t SET b = 'x' WHERE a = 1 = true",
                "SELECT a FROM t JOIN u ON t.a = u.a = true",
                "SELECT CASE WHEN a = 1 = true THEN 1 END FROM t",
                // Before any name is looked up.
                "SELECT a FROM t WHERE a = zz = 1",
                "SELECT a FROM nope WHERE a = 1 = 1",
            ],
        ),
        (
            "<",
            &["SELECT a < 5 < c FROM t", "DELETE FROM t WHERE a < 5 < 7"],
        ),
        ("<>", &["SELECT a = 1 <> (c = 1) FROM t"]),
        (
            "IS",
            &[
                "SELECT a IS DISTINCT FROM 1 IS NULL FROM t",
                "SELECT a IS DISTINCT FROM 1 IS DISTINCT FROM true FROM t",
            ],
        ),
        (
            "LIKE",
            &[
                "SELECT b LIKE 'x' LIKE 't' FROM t",
                "SELECT true BETWEEN b LIKE 'x' AND true FROM t",
            ],
        ),
        (
            "IN",
            &[
                "SELECT b LIKE 'x' IN (true) FROM t",
                "SELECT a BETWEEN 1 AND 2 IN (true) FROM t",
                "SELECT true BETWEEN a IN (1) AND true FROM t",
            ],
        ),
        (
            "BETWEEN",
            &["SELECT a BETWEEN 1 AND 2 BETWEEN false AND true FROM t"],
        ),
        // D-4: the words a low bound does not have.
        (
            "NOT",
            &[
                "SELECT true BETWEEN NOT true AND true FROM t",
                "SELECT true BETWEEN a = NOT true AND true FROM t",
            ],
        ),
        ("NULL", &["SELECT true BETWEEN a IS NULL AND true FROM t"]),
    ] {
        all_fail(&c, near(token), statements);
    }
    all_fail(
        &c,
        near("ANY"),
        &["SELECT true BETWEEN a = ANY (ARRAY[1]) AND true FROM t"],
    );
}

/// Each query of a chain of parentheses, the outermost first: whether it holds an
/// OFFSET, a LIMIT or FETCH, and WITH TIES.
fn row_limits(query: &nucleus_sql::BoundQuery) -> Vec<[bool; 3]> {
    let mut found = Vec::new();
    let mut query = query;
    loop {
        found.push([
            query.offset.is_some(),
            query.limit.is_some(),
            query.with_ties,
        ]);
        match &query.body {
            nucleus_sql::SetExpr::Query(inner) => query = inner,
            _ => return found,
        }
    }
}

/// `t_limit_options` (card C-2p, D-1 and D-4; verdict C-2n, F5 and F12; verdict C-2k,
/// F6): FETCH … WITH TIES beside the query's other clauses, FETCH's count by LIMIT's
/// name, and what OF names. 17.11's answers: `~/.cache/nv3-review/C-2p-probes/out/`
/// `p5.out`, `p12.out`, `j1.out` and `j2.out`.
#[test]
fn t_limit_options() {
    let c = MemCatalog::new();
    let syntax = |message: &str| ("42601", message.to_owned());
    // No ORDER BY of the query's own, before any name of it is looked up.
    all_fail(
        &c,
        syntax("WITH TIES cannot be specified without ORDER BY clause"),
        &[
            "SELECT a FROM t FETCH FIRST 1 ROW WITH TIES",
            "INSERT INTO u (a) SELECT a FROM t FETCH FIRST 1 ROW WITH TIES",
            "INSERT INTO u (a) VALUES (1) FETCH FIRST 1 ROW WITH TIES",
            "(VALUES (1)) FETCH FIRST 1 ROW WITH TIES",
            "SELECT 1 FROM (SELECT a FROM t FETCH FIRST 1 ROW WITH TIES) x",
            "SELECT 1 UNION (SELECT a FROM t FETCH FIRST 1 ROW WITH TIES)",
            "SELECT a FROM zz FETCH FIRST 1 ROW WITH TIES",
            "SELECT zz FROM t FETCH FIRST 1 ROW WITH TIES",
        ],
    );
    all_fail(
        &c,
        syntax("SKIP LOCKED and WITH TIES options cannot be used together"),
        &[
            "SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES FOR UPDATE SKIP LOCKED",
            "SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES FOR UPDATE FOR SHARE SKIP LOCKED",
            "SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES FOR UPDATE OF zz SKIP LOCKED",
            "((SELECT a FROM t FOR UPDATE SKIP LOCKED) ORDER BY a) FETCH FIRST 1 ROW WITH TIES",
        ],
    );
    all_fail(
        &c,
        syntax("multiple limit options not allowed"),
        &[
            "((SELECT a FROM t ORDER BY a) FETCH FIRST 1 ROW WITH TIES) OFFSET 1",
            "((SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES) FOR UPDATE) OFFSET 1",
        ],
    );
    // A second clause of a kind comes before the options.
    for (kind, statements) in [
        (
            "LIMIT",
            &[
                "(SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES) LIMIT 1",
                "(SELECT a FROM t LIMIT 1) FETCH FIRST 1 ROW WITH TIES",
            ][..],
        ),
        (
            "OFFSET",
            &["(SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES OFFSET 1) OFFSET 2"],
        ),
        (
            "ORDER BY",
            &["(SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES) ORDER BY a"],
        ),
    ] {
        all_fail(
            &c,
            syntax(&format!("multiple {kind} clauses not allowed")),
            statements,
        );
    }
    // An ORDER BY fault comes before what the counts are.
    all_fail(
        &c,
        ("42703", "column \"zz\" does not exist".to_owned()),
        &[
            "SELECT a FROM t ORDER BY zz FETCH FIRST 1 ROW WITH TIES",
            "(SELECT a FROM t ORDER BY zz) LIMIT 1",
            // And a name's fault before OF's.
            "SELECT zz FROM t FOR UPDATE OF public.t",
        ],
    );
    // What binds: each clause stays on the query it is written on, WITH TIES too. The
    // queries from the outermost in, each its OFFSET, its LIMIT and its WITH TIES.
    const NONE: [bool; 3] = [false, false, false];
    const OFFSET: [bool; 3] = [true, false, false];
    const LIMIT: [bool; 3] = [false, true, false];
    const TIES: [bool; 3] = [false, true, true];
    for (sql, written) in [
        (
            "(SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES)",
            &[NONE, TIES][..],
        ),
        (
            "((SELECT a FROM t ORDER BY a) OFFSET 1) FETCH FIRST 1 ROW WITH TIES",
            &[TIES, OFFSET, NONE],
        ),
        (
            "(SELECT 1 UNION SELECT 2 ORDER BY 1) FETCH FIRST 1 ROW WITH TIES",
            &[TIES, NONE],
        ),
        (
            "SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES FOR UPDATE NOWAIT",
            &[TIES],
        ),
        // Written outside the query that holds the WITH TIES, SKIP LOCKED is legal.
        (
            "(SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES) FOR UPDATE SKIP LOCKED",
            &[NONE, TIES],
        ),
        (
            "SELECT 1 FROM (SELECT a FROM t ORDER BY a FETCH FIRST 1 ROW WITH TIES) x FOR UPDATE SKIP LOCKED",
            &[NONE],
        ),
        ("(SELECT a FROM t LIMIT 1) OFFSET 2", &[OFFSET, LIMIT]),
        ("(SELECT a FROM t OFFSET 2) LIMIT 1", &[LIMIT, OFFSET]),
    ] {
        let statement = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
        assert_eq!(support::outputs(&statement)[0].1, "integer", "{sql}");
        assert_eq!(
            row_limits(statement.query.as_ref().unwrap()),
            written,
            "{sql}"
        );
        // The FROM subquery of the one statement that has one.
        for entry in &statement.range_table {
            if let nucleus_sql::RteKind::Subquery { query } = &entry.kind {
                assert_eq!(row_limits(query), [TIES], "{sql}");
            }
        }
    }
    // FETCH's count is LIMIT's. A parameter typed by ORDER BY, or by the client.
    all_fail(
        &c,
        (
            "42804",
            "argument of LIMIT must be type bigint, not type boolean".to_owned(),
        ),
        &["SELECT a FROM t FETCH FIRST true ROW ONLY"],
    );
    for (sql, given, clause) in [
        (
            "SELECT a FROM t FETCH FIRST $1 ROWS ONLY",
            &[25][..],
            "LIMIT",
        ),
        ("(SELECT 1 FROM t ORDER BY $1) OFFSET $1", &[], "OFFSET"),
        ("(SELECT 1 FROM t ORDER BY $1) LIMIT $1", &[], "LIMIT"),
    ] {
        let error = support::bind_with(&c, "postgres", DEFAULT_PATH, sql, given).expect_err(sql);
        let message = format!("argument of {clause} must be type bigint, not type text");
        assert_eq!(
            support::parts(&error),
            ("42804".to_owned(), message, None, None),
            "{sql}"
        );
    }
    // The clause names itself where OF names nothing of the query.
    for (name, statements) in [
        (
            "zz",
            &[
                "SELECT a FROM t FOR SHARE OF zz",
                "SELECT a FROM t FOR UPDATE OF t FOR SHARE OF zz",
                "SELECT a FROM t FOR SHARE OF zz FOR UPDATE OF yy",
            ][..],
        ),
        ("ZZ", &["SELECT a FROM t FOR SHARE OF \"ZZ\" NOWAIT"]),
    ] {
        let message = format!("relation \"{name}\" in FOR SHARE clause not found in FROM clause");
        all_fail(&c, ("42P01", message), statements);
    }
    all_fail(
        &c,
        syntax("FOR UPDATE must specify unqualified relation names"),
        &["SELECT a FROM t FOR UPDATE OF public.t"],
    );
    all_fail(
        &c,
        syntax("FOR SHARE must specify unqualified relation names"),
        &["SELECT a FROM t FOR SHARE OF t.a"],
    );
    all_fail(
        &c,
        (
            "0A000",
            "FOR UPDATE is not allowed with aggregate functions".to_owned(),
        ),
        &["SELECT count(*) FROM t FOR UPDATE OF public.t"],
    );
}

/// `t_limit_scope` (card C-2p, D-2 and D-3; verdict C-2n, F11): a LIMIT or OFFSET count
/// is bound in its own query's scope, where a column of that query is refused and an
/// outer query's is legal. 17.11's answers:
/// `~/.cache/nv3-review/C-2p-probes/out/` `p11.out`, `p12.out`, `j1.out` and `j2.out`.
#[test]
fn t_limit_scope() {
    let c = MemCatalog::new();
    let variables = |clause: &str| {
        (
            "42P10",
            format!("argument of {clause} must not contain variables"),
        )
    };
    all_fail(
        &c,
        variables("LIMIT"),
        &[
            // A subquery's own column, where an outer query has one of the name.
            "DELETE FROM t WHERE a = (SELECT a FROM u LIMIT a)",
            "UPDATE t SET a = (SELECT a FROM u LIMIT a)",
            "SELECT (SELECT a FROM u LIMIT a) FROM t",
            "SELECT a FROM t WHERE a IN (SELECT a FROM u LIMIT a)",
            "DELETE FROM t RETURNING (SELECT 1 FROM u LIMIT a)",
            // The statement's own.
            "SELECT a FROM t LIMIT a",
            "SELECT 1 FROM t x LIMIT x.a",
            "SELECT 1 FROM t LIMIT public.t.a",
            "SELECT 1 FROM t, u LIMIT c",
            "SELECT count(*) FROM t LIMIT a",
            "SELECT 1 FROM (SELECT a AS k FROM t) x LIMIT k",
            // Of a join, a merged column too.
            "SELECT 1 FROM t JOIN u USING (a) LIMIT a",
            "SELECT 1 FROM t FULL JOIN u USING (a) LIMIT a",
            "SELECT 1 FROM t NATURAL JOIN u LIMIT u.a",
            "SELECT a FROM t LIMIT b::int8",
            // Read by a subquery of the count, or by a FROM subquery of that.
            "SELECT a FROM t LIMIT (SELECT i FROM tv WHERE i = t.a)",
            "SELECT a FROM t LIMIT (SELECT 1 FROM (SELECT t.a) x)",
            "SELECT a FROM t LIMIT (SELECT 1 LIMIT t.a)",
            "SELECT a FROM t LIMIT (SELECT 1 WHERE 1 = ANY (SELECT t.a))",
            // A VALUES list's.
            "VALUES (1) LIMIT column1",
            "VALUES (1) LIMIT (SELECT column1)",
            "SELECT 1 FROM (SELECT 1 AS column1) x WHERE 1 IN (VALUES (1) LIMIT column1)",
            "INSERT INTO t (a) SELECT a FROM u LIMIT a",
        ],
    );
    all_fail(
        &c,
        variables("OFFSET"),
        &[
            "SELECT (SELECT a FROM u LIMIT c OFFSET a) FROM t",
            "SELECT a FROM t OFFSET a ROWS",
            "SELECT DISTINCT a FROM t OFFSET a",
            // The innermost query's OFFSET first, and every OFFSET before a LIMIT.
            "(SELECT a FROM u OFFSET a) LIMIT 1",
            "((SELECT a FROM u) LIMIT 1) OFFSET a",
            "SELECT 1 FROM t, u OFFSET u.a LIMIT t.zz",
            "SELECT a FROM t OFFSET (SELECT sum(t.a + u.a) FROM u)",
            "VALUES (1), (2) OFFSET column1",
        ],
    );
    // An outer query's column is legal, the nearest query's of the name: its entry and
    // its level.
    for (sql, relation, name, level) in [
        (
            "DELETE FROM t WHERE a = (SELECT a FROM u LIMIT c)",
            "t",
            "c",
            0,
        ),
        ("SELECT (SELECT a FROM u LIMIT t.a) FROM t", "t", "a", 0),
        ("SELECT (SELECT 1 LIMIT c) FROM t", "t", "c", 0),
        (
            "SELECT (SELECT (SELECT i FROM tv LIMIT a) FROM u) FROM t",
            "u",
            "a",
            1,
        ),
        // A set operation has no scope of its own.
        (
            "SELECT (SELECT a FROM u UNION SELECT 1 LIMIT a) FROM t",
            "t",
            "a",
            0,
        ),
    ] {
        let statement = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
        let mut read = Vec::new();
        statement.for_each_expr(&mut |expr| {
            if let nucleus_sql::Head::Column {
                rte,
                name,
                clause: nucleus_sql::Clause::Limit,
                ..
            } = &expr.head
            {
                read.push((*rte, name.clone(), expr.var_level));
            }
        });
        let [(rte, column, at)] = read.as_slice() else {
            panic!("{sql}: not one column in LIMIT: {read:?}");
        };
        let entry = &statement.range_table[*rte];
        assert_eq!(
            (entry.exposed.as_deref(), column.as_str(), *at, entry.level),
            (Some(relation), name, level, level),
            "{sql}"
        );
    }
    // Whole subqueries that read nothing of the count's own query; a table of the same
    // name inside is another one, and so is the outer query's.
    for sql in [
        "SELECT a FROM t LIMIT (SELECT t.a FROM t LIMIT 1)",
        "SELECT (SELECT a FROM u LIMIT (SELECT t.a)) FROM t",
        "SELECT a FROM t LIMIT (SELECT u.a FROM u LIMIT 1) OFFSET (SELECT count(*) FROM u)",
    ] {
        run(
            &c,
            "postgres",
            DEFAULT_PATH,
            sql,
            Expect::Outputs(&[("a", "integer")]),
        );
    }
    // An aggregate of the query in a subquery of its count.
    for (clause, statements) in [
        (
            "LIMIT",
            &[
                "SELECT a FROM t LIMIT (SELECT count(t.a) FROM u)",
                "SELECT (SELECT a FROM u LIMIT (SELECT count(u.a) FROM tv)) FROM t",
                "SELECT a FROM t LIMIT count(a) + zz",
                "VALUES (1) LIMIT (SELECT count(column1) FROM u)",
            ][..],
        ),
        (
            "OFFSET",
            &["SELECT a FROM t OFFSET (SELECT count(a) FROM (SELECT 1) x)"],
        ),
    ] {
        let message = format!("aggregate functions are not allowed in {clause}");
        all_fail(&c, ("42803", message), statements);
    }
    // The count's type comes before its columns, and OFFSET before LIMIT.
    for (clause, statements) in [
        (
            "LIMIT",
            &[
                "SELECT a FROM t LIMIT a::text",
                "VALUES (1, 'x') LIMIT column2",
            ][..],
        ),
        ("OFFSET", &["SELECT a FROM t LIMIT a::text OFFSET b"]),
    ] {
        let message = format!("argument of {clause} must be type bigint, not type text");
        all_fail(&c, ("42804", message), statements);
    }
    // A name's fault comes before both.
    const TARGET_A: &str = "There is a column named \"a\" in table \"t\", but it cannot be referenced from this part of the query.";
    const TARGET_C: &str = "There is a column named \"c\" in table \"t\", but it cannot be referenced from this part of the query.";
    for (sql, code, message, detail, hint) in [
        (
            "SELECT 1 FROM t, u LIMIT a",
            "42702",
            "column reference \"a\" is ambiguous",
            "",
            "",
        ),
        (
            "SELECT 1 FROM t x LIMIT t.a",
            "42P01",
            "invalid reference to FROM-clause entry for table \"t\"",
            "",
            "Perhaps you meant to reference the table alias \"x\".",
        ),
        (
            "SELECT a FROM t LIMIT a + zz",
            "42703",
            "column \"zz\" does not exist",
            "",
            "",
        ),
        (
            "(SELECT a FROM u LIMIT a) OFFSET zz",
            "42703",
            "column \"zz\" does not exist",
            "",
            "",
        ),
        (
            "SELECT a FROM t HAVING zz LIMIT a",
            "42703",
            "column \"zz\" does not exist",
            "",
            "",
        ),
        (
            "SELECT DISTINCT a FROM t ORDER BY c LIMIT a",
            "42P10",
            "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
            "",
            "",
        ),
        (
            "INSERT INTO t (a) VALUES (1) LIMIT a",
            "42703",
            "column \"a\" does not exist",
            TARGET_A,
            "",
        ),
        (
            "INSERT INTO t (a) SELECT a FROM u LIMIT c",
            "42703",
            "column \"c\" does not exist",
            TARGET_C,
            "",
        ),
        (
            "INSERT INTO u (a) SELECT a FROM t LIMIT u.a",
            "42P01",
            "invalid reference to FROM-clause entry for table \"u\"",
            "There is an entry for table \"u\", but it cannot be referenced from this part of the query.",
            "",
        ),
        // A set operation's operands are no scope of its LIMIT, nor is a FROM item of a
        // subquery beside it.
        (
            "SELECT a FROM t UNION SELECT a FROM u LIMIT a",
            "42703",
            "column \"a\" does not exist",
            "",
            "",
        ),
        (
            "SELECT a FROM t UNION SELECT a FROM u LIMIT u.a",
            "42P01",
            "missing FROM-clause entry for table \"u\"",
            "",
            "",
        ),
        (
            "SELECT x.a FROM t, (SELECT a FROM u LIMIT c) x",
            "42703",
            "column \"c\" does not exist",
            "",
            "",
        ),
        // The scope is closed again once the counts are bound.
        (
            "(SELECT a FROM t LIMIT 1) UNION SELECT b FROM u",
            "42703",
            "column \"b\" does not exist",
            "",
            "",
        ),
    ] {
        run(
            &c,
            "postgres",
            DEFAULT_PATH,
            sql,
            Expect::Err(code, message, detail, hint),
        );
    }
}

/// `t_join_grouping` (card C-2r, D-1): a join's ON or USING belongs to the nearest
/// join before it that has none, as in PG17's grammar, and the joins between the
/// two are that join's input. 17.11: `C-2r-probes/out/d1.out`, `out/j3.out`.
#[test]
fn t_join_grouping() {
    let c = MemCatalog::new();
    // As written, and with the parentheses the grammar's grouping has: one tree.
    for (written, grouped) in [
        (
            "t JOIN u ON true JOIN u v ON true",
            "(t JOIN u ON true) JOIN u v ON true",
        ),
        (
            "t JOIN u JOIN u v ON true ON true",
            "t JOIN (u JOIN u v ON true) ON true",
        ),
        (
            "t JOIN u CROSS JOIN u v ON true",
            "t JOIN (u CROSS JOIN u v) ON true",
        ),
        (
            "t JOIN u NATURAL JOIN u v ON true",
            "t JOIN (u NATURAL JOIN u v) ON true",
        ),
        (
            "t LEFT JOIN u NATURAL LEFT JOIN u v JOIN u w ON true ON t.a = u.a",
            "t LEFT JOIN (u NATURAL LEFT JOIN u v JOIN u w ON true) ON t.a = u.a",
        ),
        (
            "t LEFT JOIN u v RIGHT JOIN u w FULL JOIN u x USING (a) USING (a) USING (a)",
            "t LEFT JOIN (u v RIGHT JOIN (u w FULL JOIN u x USING (a)) USING (a)) USING (a)",
        ),
        (
            "t JOIN u NATURAL LEFT OUTER JOIN u v ON true",
            "t JOIN (u NATURAL LEFT OUTER JOIN u v) ON true",
        ),
        (
            "t NATURAL JOIN u JOIN u v ON true",
            "(t NATURAL JOIN u) JOIN u v ON true",
        ),
        (
            "t CROSS JOIN u JOIN u v JOIN u w ON true ON true",
            "(t CROSS JOIN u) JOIN (u v JOIN u w ON true) ON true",
        ),
        (
            "t, u JOIN u v JOIN u w ON true ON true, u x JOIN u y ON true",
            "t, u JOIN (u v JOIN u w ON true) ON true, u x JOIN u y ON true",
        ),
        (
            "t JOIN (SELECT a AS x FROM u z) s JOIN u ON x = u.a ON t.a = x",
            "t JOIN ((SELECT a AS x FROM u z) s JOIN u ON x = u.a) ON t.a = x",
        ),
        (
            "t /* a */ JOIN /* b */ u INNER JOIN u v /* c */ ON true /* d */ ON true",
            "t JOIN (u INNER JOIN u v ON true) ON true",
        ),
        (
            "t JOIN u \"join\" JOIN u v ON \"join\".a = v.a ON true",
            "t JOIN (u \"join\" JOIN u v ON \"join\".a = v.a) ON true",
        ),
        (
            "t JOIN u JOIN u v ON u.a IS DISTINCT FROM v.a ON true",
            "t JOIN (u JOIN u v ON u.a IS DISTINCT FROM v.a) ON true",
        ),
        (
            "t JOIN u JOIN u v ON true ON EXISTS (SELECT 1 FROM t JOIN u JOIN u v ON true ON true)",
            "t JOIN (u JOIN u v ON true) ON EXISTS (SELECT 1 FROM t JOIN (u JOIN u v ON true) ON true)",
        ),
    ] {
        for (before, after) in [
            ("SELECT * FROM ", ""),
            ("SELECT 1 AS join, 2 join FROM ", " WHERE true"),
            ("DELETE FROM t z USING ", ""),
        ] {
            let bound = |from: &str| {
                let sql = format!("{before}{from}{after}");
                support::bind(&c, "postgres", DEFAULT_PATH, &sql).expect(&sql)
            };
            assert_eq!(bound(written), bound(grouped), "{before}{written}");
        }
    }
    // The ON of ON CONFLICT is no join's, nor is a label a join.
    let sql = "INSERT INTO t(a) SELECT 1 join FROM u JOIN u v ON true ON CONFLICT DO NOTHING";
    support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
    // In a select or RETURNING list JOIN, ON, USING and FROM are labels, and no
    // word of a list waits for a condition written after it.
    for (labels, quoted) in [
        (
            "SELECT 1 AS join, 2 AS join, 3 AS on, 4 AS using",
            "SELECT 1 AS \"join\", 2 AS \"join\", 3 AS \"on\", 4 AS \"using\"",
        ),
        (
            "SELECT 1 AS from, 2 join, 3 join, 4 using, 5 using FROM t JOIN u ON true",
            "SELECT 1 \"from\", 2 \"join\", 3 \"join\", 4 \"using\", 5 \"using\" FROM t JOIN u ON true",
        ),
        (
            "SELECT 1 IS NOT DISTINCT FROM 2 AS join, 2 AS join, 3 AS on, 4 AS on",
            "SELECT 1 IS NOT DISTINCT FROM 2 AS \"join\", 2 AS \"join\", 3 AS \"on\", 4 AS \"on\"",
        ),
        (
            "DELETE FROM t RETURNING 1 join, 2 join, 3 using, 4 using",
            "DELETE FROM t RETURNING 1 \"join\", 2 \"join\", 3 \"using\", 4 \"using\"",
        ),
        (
            "INSERT INTO t(a, b) SELECT 1 AS join, 'a' AS distinct FROM u JOIN u v ON true ON CONFLICT DO NOTHING",
            "INSERT INTO t(a, b) SELECT 1 AS \"join\", 'a' AS \"distinct\" FROM u JOIN u v ON true ON CONFLICT DO NOTHING",
        ),
    ] {
        let bound = |sql: &str| support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
        assert_eq!(bound(labels), bound(quoted), "{labels}");
    }
    let sql = "CREATE VIEW v AS SELECT 1 join, 2 join, 3 using, 4 using";
    let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap_err();
    assert_eq!(support::parts(&error).0, "0A000", "{sql}");
    // Nor does a join wait past the end of its statement.
    let sql =
        "SELECT 1 FROM t JOIN u CROSS JOIN u v; INSERT INTO t(a) VALUES (1) ON CONFLICT DO NOTHING";
    assert_eq!(nucleus_sql::parse(sql).expect(sql).len(), 2);
    // A condition too few or too many, and a name the grouping hides.
    let missing = (
        "42601",
        "syntax error: JOIN without ON, USING or NATURAL".to_owned(),
    );
    all_fail(
        &c,
        missing,
        &[
            "SELECT 1 FROM t JOIN u v JOIN u w",
            "SELECT 1 FROM t JOIN u v JOIN u w ON true",
            "SELECT 1 FROM t JOIN u v JOIN u w ON true WHERE true",
            "SELECT 1 FROM t JOIN u v CROSS JOIN u w",
            "SELECT 1 FROM t JOIN u v JOIN u w ON true, u x",
        ],
    );
    for (sql, code) in [
        (
            "SELECT 1 FROM t JOIN u v JOIN u w ON true ON true ON true",
            "42601",
        ),
        (
            "SELECT 1 FROM t JOIN u v JOIN u w ON t.a = v.a ON true",
            "42P01",
        ),
        (
            "SELECT 1 FROM t, u JOIN u v JOIN u w ON u.a = v.a ON true",
            "42P01",
        ),
        (
            "SELECT 1 FROM t JOIN u v JOIN u w ON v.on = 1 ON v.join = 1",
            "42703",
        ),
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap_err();
        assert_eq!(support::parts(&error).0, code, "{sql}");
    }
}

/// Where a clause stands to an aggregate of its own query.
#[derive(Clone, Copy, PartialEq)]
enum Place {
    /// The aggregate may stand there.
    Free,
    /// It may not, and the clause's name says so as it is bound.
    In(&'static str),
    /// The select item a GROUP BY names: refused at the query's end.
    Late,
}
use Place::{Free, In, Late};

// Each clause an aggregate can stand in: the text with its hole, an integer's `{V}` or a
// condition's `{B}`; the place; then for OUTER whether a column of `t` may stand beside no
// aggregate there, for INNER whether the query's own column is seen at the hole.
const OUTER: &[(&str, Place, bool)] = &[
    ("SELECT {V} FROM t", Free, true),
    ("SELECT CASE WHEN {B} THEN 1 END FROM t", Free, true),
    ("SELECT 1 FROM t HAVING {B}", Free, false),
    ("SELECT t.b FROM t GROUP BY t.b HAVING {B}", Free, false),
    ("SELECT t.b, {V} FROM t GROUP BY t.b", Free, false),
    ("SELECT 1 FROM t ORDER BY {V}", Free, true),
    ("SELECT DISTINCT {V} FROM t ORDER BY 1", Free, true),
    ("SELECT 1 UNION ALL SELECT {V} FROM t", Free, true),
    ("INSERT INTO t (a) SELECT {V} FROM t", Free, true),
    ("SELECT 1 FROM t WHERE {B}", In("WHERE"), true),
    (
        "SELECT 1 UNION SELECT 1 FROM t WHERE {B}",
        In("WHERE"),
        true,
    ),
    (
        "INSERT INTO t (a) SELECT 1 FROM t WHERE {B}",
        In("WHERE"),
        true,
    ),
    ("UPDATE t SET a = 1 WHERE {B}", In("WHERE"), true),
    ("DELETE FROM t WHERE {B}", In("WHERE"), true),
    (
        "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = NULL WHERE {B}",
        In("WHERE"),
        true,
    ),
    (
        "SELECT 1 FROM t JOIN tv ON {B}",
        In("JOIN conditions"),
        true,
    ),
    (
        "SELECT 1 FROM t JOIN (tv JOIN s2.t t2 ON true) ON {B}",
        In("JOIN conditions"),
        true,
    ),
    (
        "SELECT 1 FROM u z JOIN (t LEFT JOIN tv ON {B}) ON true",
        In("JOIN conditions"),
        true,
    ),
    (
        "UPDATE u SET a = 1 FROM t JOIN tv ON {B}",
        In("JOIN conditions"),
        true,
    ),
    (
        "DELETE FROM u USING t JOIN tv ON {B}",
        In("JOIN conditions"),
        true,
    ),
    ("SELECT 1 FROM t GROUP BY {V}", In("GROUP BY"), true),
    ("SELECT {V} FROM t GROUP BY 1", Late, true),
    ("SELECT {V} AS z FROM t GROUP BY z", Late, true),
    ("SELECT 1 FROM t LIMIT {V}", In("LIMIT"), false),
    ("SELECT 1 FROM t OFFSET {V}", In("OFFSET"), false),
    ("UPDATE t SET a = {V}", In("UPDATE"), true),
    ("UPDATE t SET a = {V} FROM tv", In("UPDATE"), true),
    (
        "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = {V}",
        In("UPDATE"),
        true,
    ),
    (
        "INSERT INTO t (a) VALUES (1) RETURNING {V}",
        In("RETURNING"),
        true,
    ),
    ("UPDATE t SET a = 1 RETURNING {V}", In("RETURNING"), true),
    ("DELETE FROM t RETURNING {V}", In("RETURNING"), true),
];
const INNER: &[(&str, Place, bool)] = &[
    ("SELECT {V} FROM {T}", Free, true),
    ("SELECT {V}", Free, false),
    ("SELECT 1 FROM {T} HAVING {B}", Free, true),
    ("SELECT {V} FROM {T} GROUP BY {C}", Free, true),
    ("SELECT {C} FROM {T} GROUP BY {C} HAVING {B}", Free, true),
    ("SELECT 1 FROM {T} ORDER BY {V}", Free, true),
    ("SELECT DISTINCT {V} FROM {T}", Free, true),
    ("SELECT 1 UNION ALL SELECT {V} FROM {T}", Free, true),
    ("SELECT 1 FROM {T}, (SELECT {V}) s", Free, false),
    ("SELECT 1 FROM {T} WHERE {B}", In("WHERE"), true),
    (
        "SELECT 1 FROM {T} JOIN tv {O} ON {B}",
        In("JOIN conditions"),
        true,
    ),
    ("SELECT 1 FROM {T} GROUP BY {V}", In("GROUP BY"), true),
    ("SELECT {V} FROM {T} GROUP BY 1", Late, true),
    ("SELECT 1 FROM {T} LIMIT {V}", In("LIMIT"), true),
    ("SELECT 1 FROM {T} OFFSET {V}", In("OFFSET"), true),
    ("SELECT 1 FROM (VALUES ({V})) s", In("VALUES"), false),
    ("SELECT 1 UNION SELECT 1 LIMIT {V}", In("LIMIT"), false),
    ("SELECT 1 UNION SELECT 1 OFFSET {V}", In("OFFSET"), false),
];
const ARGUMENTS: &[(&str, &[usize], &[usize], bool)] = &[
    ("count(*)", &[], &[1], false),
    ("sum(1)", &[], &[1], false),
    ("sum(t.a)", &[0], &[0], false),
    ("sum(u.a)", &[1], &[1], false),
    ("sum(t.a + u.a)", &[0, 1], &[1], false),
    ("sum((SELECT t.a + u.a))", &[0, 1], &[1], false),
    (
        "sum((SELECT q.a FROM (SELECT t.a AS a) q))",
        &[0],
        &[0],
        false,
    ),
    ("sum(count(t.a))", &[0], &[0], true),
    ("sum(t.a + count(u.a))", &[0, 1], &[1], true),
    ("sum(u.a + count(t.a))", &[0, 1], &[0, 1], false),
    ("sum((SELECT count(t.a) FROM u q))", &[0], &[0], true),
    ("sum((SELECT count(q.a) FROM u q))", &[], &[1], false),
];
const DEEP_ARGUMENTS: &[(&str, &[usize], &[usize], bool)] = &[
    ("count(*)", &[], &[2], false),
    ("sum(t.a)", &[0], &[0], false),
    ("sum(u.a)", &[1], &[1], false),
    ("sum(w.i)", &[2], &[2], false),
    ("sum(w.i + count(t.a))", &[0, 2], &[0, 2], false),
];

/// The refusal 17.11 gives an argument's aggregates, `None` where it runs: `places` are the
/// clauses' from the outermost query in, `of` the query of each aggregate, inner first.
fn refusal(places: &[Place], of: &[usize], nested: bool) -> Option<String> {
    let not_in = |place: &str| format!("aggregate functions are not allowed in {place}");
    for &query in of {
        if let In(place) = places[query] {
            return Some(not_in(place));
        }
    }
    if nested {
        return Some("aggregate function calls cannot be nested".to_owned());
    }
    (0..places.len())
        .any(|query| places[query] == Late && of.contains(&query))
        .then(|| not_in("GROUP BY"))
}

/// `t_aggregate_place` (card C-2s): an aggregate is judged by the clause of the query it
/// belongs to. Every clause crossed with every clause of a subquery in it and with each kind
/// of argument, and three queries deep; the rule agrees with 17.11 on each statement
/// (`C-2s-probes/rule.py`).
#[test]
fn t_aggregate_place() {
    let c = MemCatalog::new();
    let fill = |form: &str, hole: &str| {
        form.replace("{V}", hole)
            .replace("{B}", &format!("{hole} = 1"))
    };
    let inner = |form: &str, table: &str, column: &str, other: &str| {
        form.replace("{T}", table)
            .replace("{C}", column)
            .replace("{O}", other)
    };
    let check = |sql: &str, expected: Option<String>| {
        let found = support::bind(&c, "postgres", DEFAULT_PATH, sql)
            .err()
            .map(|error| support::parts(&error));
        match (found, expected) {
            (None, None) => {}
            (Some((code, message, _, _)), Some(expected)) => {
                assert_eq!((code.as_str(), message), ("42803", expected), "{sql}");
            }
            (found, expected) => panic!("{sql}: {found:?}, 17.11 {expected:?}"),
        }
    };
    let (mut two, mut three) = (0, 0);
    for (outer, outer_place, bare) in OUTER {
        for (middle, middle_place, seen) in INNER {
            let middle = inner(middle, "u", "u.a", "o1");
            for (argument, reads, of, nested) in ARGUMENTS {
                let expected = refusal(&[*outer_place, *middle_place], of, *nested);
                let beside = reads.contains(&0) && !of.contains(&0);
                if (reads.contains(&1) && !seen) || (beside && !bare && expected.is_none()) {
                    continue;
                }
                let sql = fill(outer, &format!("({})", fill(&middle, argument)));
                check(&sql, expected);
                two += 1;
            }
        }
    }
    for at in [0, 2, 13, 15, 20, 25, 30] {
        let (outer, outer_place, _) = OUTER[at];
        for (middle, middle_place, middle_seen) in INNER {
            let middle = inner(middle, "u", "u.a", "o1");
            for (deep, deep_place, deep_seen) in INNER {
                let deep = inner(deep, "tv w", "w.i", "o2");
                for (argument, reads, of, nested) in DEEP_ARGUMENTS {
                    if (reads.contains(&1) && !middle_seen) || (reads.contains(&2) && !deep_seen) {
                        continue;
                    }
                    let hole = fill(&middle, &format!("({})", fill(&deep, argument)));
                    let places = [outer_place, *middle_place, *deep_place];
                    check(
                        &fill(outer, &format!("({hole})")),
                        refusal(&places, of, *nested),
                    );
                    three += 1;
                }
            }
        }
    }
    assert_eq!((two, three), (5_851, 9_450));
}

/// `t_aggregate_level` (card C-2s): what follows from the level an aggregate belongs to,
/// on 17.11's answers (`C-2s-probes/out/rows.out`).
#[test]
fn t_aggregate_level() {
    let c = MemCatalog::new();
    // The aggregate groups the query it belongs to, not the one it is written in.
    let sql = "SELECT (SELECT 1 FROM u WHERE count(t.a) = 1) FROM t";
    let statement = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
    let outer = one_select(&statement);
    assert!(outer.has_aggregate);
    let subquery = &outer.select_list[0].expr.subqueries[0].query;
    let nucleus_sql::SetExpr::Select(inner) = &subquery.body else {
        panic!("one SELECT");
    };
    assert!(!inner.has_aggregate);
    let mut levels = Vec::new();
    inner
        .where_clause
        .as_ref()
        .unwrap()
        .for_each(&mut |node| match &node.head {
            nucleus_sql::Head::Func(call) if call.aggregate => levels.push(call.level),
            _ => {}
        });
    assert_eq!(levels, [outer.level]);
    // The grouping check reads a FROM subquery inside a subquery, and leaves it whole.
    let sql = "SELECT count(*), (SELECT 1 FROM (SELECT u.d FROM u) s) FROM t";
    let statement = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
    let widths: Vec<usize> = statement
        .range_table
        .iter()
        .filter_map(|entry| match &entry.kind {
            nucleus_sql::RteKind::Subquery { query } => Some(query.outputs().len()),
            _ => None,
        })
        .collect();
    assert_eq!(widths, [1]);
    for sql in [
        "SELECT t.b, (SELECT 1 FROM u WHERE count(t.a) = 1) FROM t GROUP BY t.b",
        "SELECT count(*), (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY t.b",
        "SELECT count(*), (SELECT 1 FROM (SELECT count(t.b)) s) FROM t",
        "SELECT (SELECT count(*) FROM (SELECT t.b) s) FROM t",
        "SELECT (SELECT 1 FROM (VALUES (1) ORDER BY sum(t.a)) s) FROM t",
        "SELECT (SELECT 1 FROM tv WHERE count(a) = 1) FROM t JOIN u USING (a)",
        "SELECT (SELECT 1 WHERE t.a = (SELECT 1)), (SELECT max(t.a)) FROM t GROUP BY t.a",
        "SELECT (SELECT max(t.a)) FROM t JOIN u ON (SELECT true)",
        "SELECT 1 FROM t WHERE a = (SELECT 1) HAVING (SELECT max(t.a)) = 1 ORDER BY (SELECT max(t.a))",
    ] {
        support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
    }
    let not_in = |place: &str| {
        (
            "42803",
            format!("aggregate functions are not allowed in {place}"),
        )
    };
    all_fail(
        &c,
        not_in("WHERE"),
        &[
            "SELECT 1 FROM t WHERE EXISTS (SELECT count(t.a) FROM u)",
            "SELECT 1 FROM t WHERE a = ANY (SELECT max(t.a) FROM u)",
            "SELECT 1 FROM t WHERE a IN (SELECT max(t.a) FROM u)",
            "SELECT 1 FROM t WHERE a = 1 AND CASE WHEN EXISTS (SELECT max(t.a) FROM u) THEN true END",
            "SELECT 1 FROM t WHERE a = (SELECT 1) AND a = (SELECT max(t.a))",
            "SELECT 1 FROM t JOIN u USING (a) WHERE (SELECT count(t.a)) = 1",
            "SELECT 1 FROM t WHERE 1 = (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM tv WHERE count(u.a) = 1))",
            "SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM (VALUES (1) ORDER BY sum(t.a)) s)",
            "DELETE FROM t WHERE (SELECT 1 UNION SELECT 1 ORDER BY sum(t.a)) = 1",
            // The pin's call named VALUES.
            "DELETE FROM t WHERE (VALUES (sum(t.a))) = 1",
            "DELETE FROM t WHERE (VALUES (sum(count(t.a)))) = 1",
            // Before a fault written after the aggregate.
            "SELECT 1 FROM t WHERE (SELECT zz(sum(t.a)) FROM u) = 1",
            "SELECT 1 FROM t WHERE (SELECT count(t.a) || t.zz FROM u) = 1",
        ],
    );
    all_fail(
        &c,
        not_in("JOIN conditions"),
        &["SELECT 1 FROM t JOIN u ON (SELECT 1 FROM tv WHERE count(u.a) = 1) = 1"],
    );
    all_fail(
        &c,
        not_in("VALUES"),
        &[
            "SELECT (VALUES (count(*))) FROM t",
            "SELECT 1 FROM (VALUES (1) ORDER BY (VALUES (sum(1)))) s",
            "VALUES (sum((SELECT count(q.a) FROM u q)))",
        ],
    );
    // An aggregate of a query around the body is not nested in one of the body's ORDER BY;
    // one of the ORDER BY's own is, through a subquery too.
    all_fail(
        &c,
        not_in("WHERE"),
        &["SELECT 1 FROM t WHERE 1 = (SELECT 1 AS x UNION SELECT 1 ORDER BY sum(x + count(t.a)))"],
    );
    all_fail(
        &c,
        (
            "42803",
            "aggregate function calls cannot be nested".to_owned(),
        ),
        &[
            "SELECT (SELECT 1 AS x UNION SELECT 1 ORDER BY sum(x + count(x))) FROM t",
            "SELECT 1 AS x UNION SELECT 1 ORDER BY sum((SELECT count(x) FROM u))",
            "VALUES (1) ORDER BY sum((SELECT count(column1) FROM u))",
        ],
    );
    let ungrouped = |column: &str| {
        (
            "42803",
            format!(
                "column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
            ),
        )
    };
    all_fail(
        &c,
        ungrouped("t.a"),
        &[
            "SELECT t.a, (SELECT 1 FROM u WHERE count(t.a) = 1) FROM t",
            "SELECT a, (SELECT 1 FROM tv WHERE count(a) = 1) FROM t JOIN u USING (a)",
            "SELECT (SELECT 1 FROM (VALUES (1) ORDER BY sum(t.a) + column1) s), t.a FROM t",
        ],
    );
    // The body's own refusal, and a fault of the argument's own before the place.
    for (sql, code) in [
        (
            "SELECT (SELECT 1 UNION SELECT 1 ORDER BY sum(t.a)) FROM t",
            "0A000",
        ),
        (
            "SELECT (SELECT 1 AS x UNION SELECT 1 ORDER BY sum(x + count(t.a))) FROM t",
            "0A000",
        ),
        (
            "SELECT 1 FROM t WHERE (SELECT sum(t.b) FROM u) = 1",
            "42883",
        ),
        (
            "SELECT 1 FROM t WHERE (SELECT sum(t.zz) FROM u) = 1",
            "42703",
        ),
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap_err();
        assert_eq!(support::parts(&error).0, code, "{sql}");
    }
    // The same refusal with 17.11's other words (card C-2v; C-2k-F7).
    let outer = |column: &str| {
        let message = format!("subquery uses ungrouped column \"{column}\" from outer query");
        ("42803", message)
    };
    all_fail(
        &c,
        outer("t.b"),
        &[
            "SELECT count(*), (SELECT 1 FROM (SELECT t.b) s) FROM t",
            "SELECT count(*), (SELECT 1 FROM u JOIN (SELECT t.b) s ON true) FROM t",
            "SELECT count(*), (SELECT 1 FROM (VALUES (t.b)) s) FROM t",
            "SELECT count(*), (SELECT 1 FROM u UNION SELECT 1 FROM (SELECT t.b) s) FROM t",
            "SELECT count(*), (SELECT 1 FROM ((SELECT 1 FROM (SELECT t.b) s) LIMIT 1) r) FROM t",
            "SELECT count(*), (SELECT 1 FROM (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM (SELECT t.b) s)) r) FROM t",
            "SELECT count(*) FROM t HAVING EXISTS (SELECT 1 FROM (SELECT t.b) s)",
            "SELECT count(*) FROM t ORDER BY (SELECT 1 FROM (SELECT t.b) s)",
        ],
    );
    all_fail(
        &c,
        outer("t.a"),
        &["SELECT (SELECT 1 FROM (VALUES (sum(t.a) + t.a)) s) FROM t"],
    );
    // NOT IN (SELECT …) keeps its NOT (C-2r-F4, G16). The tree is that of NOT over the
    // IN, with the NOT held by the comparison itself, and is not the IN's.
    let tree = |sql: &str| support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
    let not_in_query = tree("SELECT a NOT IN (SELECT u.a FROM u) FROM t");
    let mut under_not = tree("SELECT NOT (a IN (SELECT u.a FROM u)) FROM t");
    let Some(nucleus_sql::BoundQuery {
        body: nucleus_sql::SetExpr::Select(select),
        ..
    }) = &mut under_not.query
    else {
        panic!("one SELECT");
    };
    let item = &mut select.select_list[0].expr;
    assert_eq!(item.head, nucleus_sql::Head::Not);
    assert!(matches!(
        item.args[0].head,
        nucleus_sql::Head::Quantified { .. }
    ));
    assert_eq!(not_in_query, under_not);
    assert_ne!(not_in_query, tree("SELECT a IN (SELECT u.a FROM u) FROM t"));
    // NOT IN's refusal names `<>`, IN's and NOT IN (SELECT …)'s `=` (C-2n-F4).
    for (sql, operator) in [
        ("SELECT a NOT IN (true) FROM t", "integer <> boolean"),
        ("SELECT a NOT IN (1, true) FROM t", "integer <> boolean"),
        ("SELECT a NOT IN (a, b) FROM t", "integer <> text"),
        ("SELECT a NOT IN (1.5, b) FROM t", "integer <> text"),
        ("SELECT a IN (true) FROM t", "integer = boolean"),
        ("SELECT NOT a IN (true) FROM t", "integer = boolean"),
        ("SELECT a NOT IN (SELECT true) FROM t", "integer = boolean"),
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap_err();
        let (code, message, _, _) = support::parts(&error);
        let expected = format!("operator does not exist: {operator}");
        assert_eq!((code.as_str(), message), ("42883", expected), "{sql}");
    }
}

/// `t_subquery_twice`: two writings of a subquery are one expression where PG17's
/// `equal` takes the two queries for one, and two where it does not (card C-2s, D-9).
/// Every answer is 17.11's recorded one.
#[test]
fn t_subquery_twice() {
    let c = MemCatalog::new();
    let binds = |sql: &str| {
        if let Err(error) = support::bind(&c, "postgres", DEFAULT_PATH, sql) {
            panic!("{sql}: {:?}", support::parts(&error));
        }
    };
    let refused = |sql: &str, code: &str| {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect_err(sql);
        assert_eq!(support::parts(&error).0, code, "{sql}");
    };
    for sql in [
        // A FROM subquery's column under the key (verdict C-2s, R1).
        "SELECT (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s)",
        "SELECT count(*), EXISTS (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY EXISTS (SELECT 1 FROM (SELECT t.b) s)",
        "SELECT (SELECT 1 FROM (VALUES (t.a)) s) FROM t GROUP BY (SELECT 1 FROM (VALUES (t.a)) s)",
        "SELECT count(*) FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s) HAVING (SELECT 1 FROM (SELECT t.b) s) = 1",
        "SELECT count(*) FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s) ORDER BY (SELECT 1 FROM (SELECT t.b) s)",
        "SELECT (SELECT 1 FROM (SELECT t.b) s), (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY 1",
        "SELECT (SELECT 1 FROM (SELECT t.b) s) + t.a FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s), t.a",
        "INSERT INTO u (a) SELECT (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s)",
        "UPDATE u SET a = (SELECT (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s))",
        "DELETE FROM u RETURNING (SELECT (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) s))",
        // One level further out, and a key that no FROM subquery is in (C-2s-F5).
        "SELECT (SELECT (SELECT t.b FROM u) FROM tv GROUP BY (SELECT t.b FROM u)) FROM t",
        "SELECT (SELECT t.b FROM u) FROM t GROUP BY (SELECT t.b FROM u)",
        "SELECT DISTINCT (SELECT 1 FROM u) FROM t ORDER BY (SELECT 1 FROM u)",
        // The IN that a NOT IN denies.
        "SELECT count(*), t.a NOT IN (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY t.a, t.a IN (SELECT 1 FROM (SELECT t.b) s)",
        "SELECT t.a NOT IN (SELECT a FROM u) FROM t GROUP BY t.a IN (SELECT a FROM u)",
    ] {
        binds(sql);
    }
    for sql in [
        "SELECT (SELECT 1 FROM (SELECT t.b) s) FROM t GROUP BY (SELECT 1 FROM (SELECT t.b) r)",
        "SELECT (SELECT t.b FROM u) FROM t GROUP BY (SELECT t.b FROM tv)",
        "SELECT t.a IN (SELECT a FROM u) FROM t GROUP BY t.a NOT IN (SELECT a FROM u)",
        "SELECT t.a NOT IN (SELECT a FROM u) FROM t GROUP BY t.a IN (SELECT a FROM u x)",
        "SELECT t.a NOT IN (SELECT a FROM u) FROM t GROUP BY t.c IN (SELECT a FROM u)",
        "SELECT t.a + 1 NOT IN (SELECT a FROM u) FROM t GROUP BY t.a + 2 IN (SELECT a FROM u)",
        // A key is no key inside a subquery of the item.
        "SELECT (SELECT (SELECT t.b FROM u)) FROM t GROUP BY (SELECT t.b FROM u)",
        "SELECT (SELECT 1 FROM u WHERE (SELECT t.b FROM u) = 'x') FROM t GROUP BY (SELECT t.b FROM u)",
    ] {
        refused(sql, "42803");
    }
    // Pairs, each asked both ways round: DISTINCT with ORDER BY binds when the two are one.
    let twice = |a: &str, b: &str| format!("SELECT DISTINCT {a} FROM t ORDER BY {b}");
    for (a, b) in [
        // What is spelling only.
        ("(SELECT 1 FROM u)", "(SELECT 1 FROM public.u)"),
        ("(SELECT 1 FROM u x)", "((SELECT 1 FROM u AS x))"),
        ("(SELECT a FROM u)", "(SELECT u.a AS a FROM u)"),
        (
            "(SELECT 1 FROM (SELECT * FROM u) s)",
            "(SELECT 1 FROM (SELECT a, d FROM u) s)",
        ),
        (
            "(SELECT 1 FROM u JOIN tv ON true JOIN t ON true)",
            "(SELECT 1 FROM (u INNER JOIN tv ON true) JOIN t ON true)",
        ),
        // A key is the output column it is or equals, and is a key once.
        (
            "(SELECT a FROM u ORDER BY a)",
            "(SELECT a FROM u ORDER BY 1 ASC NULLS LAST)",
        ),
        (
            "(SELECT a FROM u ORDER BY 1)",
            "(SELECT a FROM u ORDER BY u.a, a DESC)",
        ),
        (
            "(SELECT a FROM u ORDER BY d, u.a)",
            "(SELECT a FROM u ORDER BY d, 1, d)",
        ),
        (
            "(SELECT a FROM u ORDER BY a DESC)",
            "(SELECT a FROM u ORDER BY a DESC NULLS FIRST)",
        ),
        (
            "(SELECT a FROM u GROUP BY 1)",
            "(SELECT a FROM u GROUP BY a, u.a)",
        ),
        (
            "EXISTS (VALUES (1, 2) ORDER BY 1)",
            "EXISTS (VALUES (1, 2) ORDER BY (column1), 1)",
        ),
        (
            "(SELECT c FROM t UNION (SELECT a FROM u ORDER BY 1))",
            "(SELECT c FROM t UNION (SELECT a FROM u ORDER BY u.a))",
        ),
        (
            "(SELECT a FROM u ORDER BY (SELECT i FROM tv), (SELECT i FROM tv), (SELECT i + 1 FROM tv))",
            "(SELECT a FROM u ORDER BY (SELECT i FROM tv), (SELECT i + 1 FROM tv), (SELECT i + 1 FROM tv))",
        ),
        (
            "(SELECT a FROM u ORDER BY a, a DESC, d)",
            "(SELECT a FROM u ORDER BY 1, d, 1 DESC)",
        ),
        (
            "(SELECT c FROM t UNION (SELECT a FROM u ORDER BY u.a, 1))",
            "(SELECT c FROM t UNION (SELECT a FROM u ORDER BY 1))",
        ),
        // An operand read twice, and one written twice.
        (
            "(SELECT 1 FROM u WHERE (SELECT i FROM tv) BETWEEN 1 AND 2)",
            "(SELECT 1 FROM u WHERE (SELECT i FROM tv) >= 1 AND (SELECT i FROM tv) <= 2)",
        ),
        // Parentheses that hold no clause of their own.
        (
            "EXISTS (SELECT a FROM u UNION SELECT 2 UNION SELECT 3)",
            "EXISTS (SELECT a FROM u UNION (SELECT 2) UNION SELECT 3)",
        ),
        (
            "(SELECT 1 FROM (SELECT a FROM u UNION SELECT 2 UNION SELECT 3) s)",
            "(SELECT 1 FROM ((SELECT a FROM u UNION SELECT 2) UNION SELECT 3) s)",
        ),
        (
            "(SELECT 1 FROM (SELECT a FROM u ORDER BY a LIMIT 1) s)",
            "(SELECT 1 FROM ((SELECT a FROM u ORDER BY a) LIMIT 1) s)",
        ),
        // One lock an entry, the strongest asked for.
        (
            "(SELECT 1 FROM u FOR UPDATE)",
            "(SELECT 1 FROM u FOR SHARE FOR UPDATE OF u)",
        ),
        (
            "(SELECT 1 FROM u, tv FOR UPDATE)",
            "(SELECT 1 FROM u, tv FOR UPDATE OF u FOR UPDATE OF tv)",
        ),
        (
            "(SELECT 1 FROM u FOR UPDATE SKIP LOCKED FOR SHARE NOWAIT)",
            "(SELECT 1 FROM u FOR UPDATE NOWAIT)",
        ),
        (
            "(SELECT 1 FROM (SELECT a FROM u FOR SHARE) s FOR UPDATE)",
            "(SELECT 1 FROM (SELECT a FROM u FOR UPDATE) s FOR UPDATE)",
        ),
    ] {
        binds(&twice(a, b));
        binds(&twice(b, a));
    }
    for (a, b) in [
        // The relation and the names.
        ("(SELECT 1 FROM u x)", "(SELECT 1 FROM t x)"),
        ("(SELECT 1 FROM u x)", "(SELECT 1 FROM u y)"),
        ("(SELECT 1 FROM u)", "(SELECT 1 FROM u u)"),
        ("(SELECT 1 FROM (SELECT 1))", "(SELECT 1 FROM (SELECT 1) s)"),
        (
            "(SELECT 1 FROM (SELECT 1 AS x) s)",
            "(SELECT 1 FROM (SELECT 1 AS y) s)",
        ),
        ("(SELECT 1 AS x FROM u)", "(SELECT 1 AS y FROM u)"),
        // The joins, and the order of the FROM items.
        (
            "(SELECT 1 FROM u JOIN tv ON true)",
            "(SELECT 1 FROM u LEFT JOIN tv ON true)",
        ),
        (
            "(SELECT 1 FROM u JOIN tv ON true)",
            "(SELECT 1 FROM u CROSS JOIN tv)",
        ),
        (
            "(SELECT 1 FROM u JOIN tv ON u.a = tv.i)",
            "(SELECT 1 FROM u JOIN tv ON u.a <> tv.i)",
        ),
        (
            "(SELECT 1 FROM u JOIN tv ON true JOIN t ON true)",
            "(SELECT 1 FROM u JOIN (tv JOIN t ON true) ON true)",
        ),
        (
            "(SELECT 1 FROM u JOIN t USING (a))",
            "(SELECT 1 FROM u JOIN t ON u.a = t.a)",
        ),
        (
            "(SELECT 1 FROM u JOIN t USING (a))",
            "(SELECT 1 FROM u NATURAL JOIN t)",
        ),
        (
            "(SELECT 1 FROM u JOIN u x USING (a, d))",
            "(SELECT 1 FROM u JOIN u x USING (d, a))",
        ),
        ("(SELECT 1 FROM u, tv)", "(SELECT 1 FROM tv, u)"),
        ("(SELECT 1 FROM u, tv)", "(SELECT 1 FROM u CROSS JOIN tv)"),
        // The clauses.
        (
            "(SELECT 1 FROM u WHERE a = 1)",
            "(SELECT 1 FROM u WHERE a = 2)",
        ),
        ("(SELECT 1 FROM u WHERE true)", "(SELECT 1 FROM u)"),
        ("(SELECT 1 FROM u)", "(SELECT 2 FROM u)"),
        ("(SELECT a FROM u)", "(SELECT DISTINCT a FROM u)"),
        (
            "(SELECT a FROM u GROUP BY a, d)",
            "(SELECT a FROM u GROUP BY d, a)",
        ),
        (
            "(SELECT a FROM u GROUP BY a HAVING true)",
            "(SELECT a FROM u GROUP BY a)",
        ),
        ("(SELECT 1 FROM u LIMIT 1)", "(SELECT 1 FROM u LIMIT 2)"),
        ("(SELECT 1 FROM u LIMIT 1)", "(SELECT 1 FROM u OFFSET 1)"),
        ("(SELECT 1 FROM u LIMIT ALL)", "(SELECT 1 FROM u)"),
        (
            "(SELECT a FROM u ORDER BY a LIMIT 1)",
            "(SELECT a FROM u ORDER BY a FETCH FIRST 1 ROW WITH TIES)",
        ),
        (
            "(SELECT a FROM u ORDER BY a)",
            "(SELECT a FROM u ORDER BY a DESC)",
        ),
        (
            "(SELECT a FROM u ORDER BY a)",
            "(SELECT a FROM u ORDER BY a NULLS FIRST)",
        ),
        (
            "(SELECT a FROM u ORDER BY a)",
            "(SELECT a FROM u ORDER BY a DESC NULLS LAST)",
        ),
        ("(SELECT a FROM u ORDER BY a)", "(SELECT a FROM u)"),
        (
            "(SELECT 1 FROM ((SELECT a FROM u ORDER BY a) LIMIT 1) s)",
            "(SELECT 1 FROM ((SELECT a FROM u ORDER BY d) LIMIT 1) s)",
        ),
        // Two output columns of one name and type are two.
        (
            "EXISTS (SELECT a, a FROM u ORDER BY 1)",
            "EXISTS (SELECT a, a FROM u ORDER BY 2)",
        ),
        (
            "EXISTS (SELECT a, a FROM u UNION SELECT 3, 4 ORDER BY 1)",
            "EXISTS (SELECT a, a FROM u UNION SELECT 3, 4 ORDER BY 2)",
        ),
        (
            "EXISTS (SELECT a, a FROM u ORDER BY u.a, 2)",
            "EXISTS (SELECT a, a FROM u ORDER BY u.a)",
        ),
        (
            "(SELECT a FROM u ORDER BY 1, d)",
            "(SELECT a FROM u ORDER BY 1)",
        ),
        // The set operation.
        (
            "(SELECT a FROM u UNION SELECT 1)",
            "(SELECT a FROM u UNION ALL SELECT 1)",
        ),
        (
            "(SELECT a FROM u UNION SELECT 1)",
            "(SELECT a FROM u EXCEPT SELECT 1)",
        ),
        (
            "(SELECT a FROM u UNION SELECT 1 UNION SELECT 2)",
            "(SELECT a FROM u UNION (SELECT 1 UNION SELECT 2))",
        ),
        (
            "(SELECT a FROM u UNION SELECT 1)",
            "(SELECT a FROM u UNION (SELECT 1 LIMIT 1))",
        ),
        (
            "(SELECT 1 FROM ((SELECT a FROM u UNION SELECT 1 LIMIT 1) UNION SELECT 2) s)",
            "(SELECT 1 FROM ((SELECT a FROM u UNION SELECT 1) UNION SELECT 2) s)",
        ),
        // The row locks.
        ("(SELECT 1 FROM u FOR UPDATE)", "(SELECT 1 FROM u)"),
        (
            "(SELECT 1 FROM u FOR UPDATE)",
            "(SELECT 1 FROM u FOR SHARE)",
        ),
        (
            "(SELECT 1 FROM u FOR UPDATE)",
            "(SELECT 1 FROM u FOR UPDATE NOWAIT)",
        ),
        (
            "(SELECT 1 FROM u, tv FOR UPDATE)",
            "(SELECT 1 FROM u, tv FOR UPDATE OF tv FOR UPDATE OF u)",
        ),
        (
            "(SELECT 1 FROM (SELECT a FROM u FOR UPDATE) s)",
            "(SELECT 1 FROM (SELECT a FROM u) s FOR UPDATE)",
        ),
        (
            "(SELECT 1 FROM (SELECT a FROM u FOR UPDATE) s FOR UPDATE)",
            "(SELECT 1 FROM (SELECT a FROM u) s FOR UPDATE)",
        ),
        (
            "(SELECT 1 FROM (SELECT a FROM u FOR SHARE) s FOR UPDATE)",
            "(SELECT 1 FROM (SELECT a FROM u) s FOR UPDATE)",
        ),
        (
            "(SELECT 1 FROM (SELECT a FROM u FOR SHARE) s)",
            "(SELECT 1 FROM (SELECT a FROM u FOR SHARE) s FOR SHARE)",
        ),
        // What each clause and list holds, and how many (verdict C-2s, section 3).
        ("(SELECT 1 FROM u OFFSET 1)", "(SELECT 1 FROM u OFFSET 2)"),
        (
            "(SELECT 1 FROM (VALUES (1), (2)) s)",
            "(SELECT 1 FROM (VALUES (2), (1)) s)",
        ),
        (
            "(SELECT 1 FROM (VALUES (t.a), (1)) s)",
            "(SELECT 1 FROM (VALUES (t.a), (1), (t.a)) s)",
        ),
        (
            "(SELECT y.a FROM u y JOIN u w ON true UNION SELECT 1)",
            "(SELECT y.a FROM u w JOIN u y ON true UNION SELECT 1)",
        ),
        (
            "EXISTS (SELECT 1 UNION SELECT 1)",
            "EXISTS (SELECT 1 UNION SELECT 1 UNION SELECT 1)",
        ),
        ("EXISTS (SELECT 1 FROM u)", "EXISTS (SELECT 1 FROM u, t x)"),
        (
            "EXISTS (SELECT 1 FROM u)",
            "EXISTS (SELECT 1 FROM u GROUP BY a)",
        ),
        (
            "(SELECT 1 FROM u ORDER BY count(*))",
            "(SELECT 1 FROM u ORDER BY count(a))",
        ),
        // Over a VALUES list a key by position is no added one.
        (
            "EXISTS (VALUES (1), (2) ORDER BY 1, column1 + 1)",
            "EXISTS (VALUES (1), (2) ORDER BY column1 + 1, 1)",
        ),
        // A nested subquery's own difference, in an expression and in FROM.
        ("(SELECT (SELECT 1 FROM u))", "(SELECT (SELECT 1 FROM u x))"),
        (
            "(SELECT 1 FROM (SELECT a FROM u) s)",
            "(SELECT 1 FROM (SELECT a FROM u WHERE true) s)",
        ),
        // The entries: an outer one against an inner one of the same name, one of two
        // uses of a table, and two that must correspond everywhere in the pair.
        ("(SELECT t.b FROM t x)", "(SELECT x.b FROM t x)"),
        (
            "(SELECT 1 FROM u WHERE t.a = 1)",
            "(SELECT 1 FROM u WHERE u.a = 1)",
        ),
        ("(SELECT x.b FROM t x, t y)", "(SELECT y.b FROM t x, t y)"),
        (
            "(SELECT 1 FROM t x, t y WHERE x.a = y.c)",
            "(SELECT 1 FROM t x, t y WHERE x.a = x.c)",
        ),
        (
            "(SELECT 1 FROM t x, t y WHERE x.a = x.c)",
            "(SELECT 1 FROM t x, t y WHERE y.a = x.c)",
        ),
    ] {
        binds(&twice(a, a));
        binds(&twice(b, b));
        refused(&twice(a, b), "42P10");
        refused(&twice(b, a), "42P10");
    }
    // The outer entry: one of two uses of a table outside both subqueries.
    let outer = "FROM t x, t y";
    binds(&format!(
        "SELECT (SELECT x.b FROM u) {outer} GROUP BY (SELECT x.b FROM u)"
    ));
    refused(
        &format!("SELECT (SELECT x.b FROM u) {outer} GROUP BY (SELECT y.b FROM u)"),
        "42803",
    );
    refused(
        &format!("SELECT DISTINCT (SELECT x.b FROM u) {outer} ORDER BY (SELECT y.b FROM u)"),
        "42P10",
    );
    // The crate's contract (lib.rs): 16 MiB of stack in a debug build.
    support::on_stack(16 << 20, twice_deep);
}

/// The time `t_subquery_twice`'s comparison takes (verdict C-2s, R2): what fails deep
/// down is not compared again at each level. A comparison that does so ends these in
/// minutes to years, and this one at once. Depth 21 is the last under the parse step's
/// nesting limit (§1.3).
fn twice_deep() {
    let c = MemCatalog::new();
    let bind = |sql: &str| support::bind(&c, "postgres", DEFAULT_PATH, sql);
    let refused = |a: String, b: String| {
        let error =
            bind(&format!("SELECT DISTINCT {a} FROM t ORDER BY {b}")).expect_err("two towers");
        assert_eq!(support::parts(&error).0, "42P10");
    };
    let wrap = |level: &str, inner: String, depth: usize| {
        (0..depth).fold(inner, |inner, _| level.replace("{}", &inner))
    };
    for level in ["(SELECT 1 ORDER BY {})", "(SELECT 1 FROM u GROUP BY {})"] {
        let towers: Vec<String> = (0..16)
            .map(|i| wrap(level, format!("(SELECT t.a + {i})"), 21))
            .collect();
        let (items, keys) = towers.split_at(8);
        let sql = format!(
            "SELECT {} FROM t GROUP BY t.a, {}",
            items.join(", "),
            keys.join(", ")
        );
        assert!(bind(&sql).is_ok(), "{level}");
    }
    // Nor are the keys of one level, which are numbered against each other.
    let level = "(SELECT 1 ORDER BY {}, (SELECT 1 ORDER BY 1 + 1), (SELECT 1 ORDER BY 1 + 2), (SELECT 1 ORDER BY 1 + 3))";
    let tower = |inner: &str| wrap(level, inner.to_owned(), 20);
    refused(tower("(SELECT 1)"), tower("(SELECT 2)"));
    // The same where each level repeats a key that is the level below but for its end.
    let tower = |inner: &str| {
        let mut repeated = "(SELECT 1 ORDER BY 2 + 1)".to_owned();
        let mut tower = inner.to_owned();
        for i in 0..20 {
            tower = format!(
                "(SELECT 1 ORDER BY {}{tower})",
                format!("{repeated}, ").repeat(4)
            );
            repeated = format!("(SELECT 1 ORDER BY {repeated}, 3 + {i})");
        }
        tower
    };
    refused(tower("(SELECT 1)"), tower("(SELECT 2)"));
    // The same where each level's output column is the level below but for its end.
    let tower = |inner: &str| {
        let mut output = "1".to_owned();
        let mut tower = inner.to_owned();
        for i in 0..20 {
            tower = format!("(SELECT {output} ORDER BY {tower})");
            output = format!("(SELECT {output} ORDER BY 3 + {i})");
        }
        tower
    };
    refused(tower("(SELECT 1)"), tower("(SELECT 2)"));
    // A key's number is found once, not at each pair of an item and a group key: here
    // each item holds 150 keys that repeat others, which no group key does.
    let keys: Vec<String> = (0..150).map(|i| format!("a + {i}")).collect();
    let keys = keys.join(", ");
    let item = |i: usize| format!("(SELECT 1 FROM u ORDER BY {keys}, {keys}, a + {i})");
    let key = |i: usize| format!("(SELECT 1 FROM u ORDER BY {keys}, a + {i})");
    let items: Vec<String> = (200..240).map(item).collect();
    let group: Vec<String> = (240..280).map(key).collect();
    let sql = format!(
        "SELECT {} FROM t GROUP BY {}",
        items.join(", "),
        group.join(", ")
    );
    assert!(bind(&sql).is_ok(), "repeated keys");
}

/// What an ORDER BY or GROUP BY key is, as `t_key_names` reads it off the bound tree:
/// an output column by its index, or a column by the entry and name it is of.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Taken {
    Output(usize),
    Column(String),
    Expression,
    Refused(String),
}

/// A SELECT's FROM clause, its columns (a name twice where it is ambiguous) and the
/// select lists asked over it, each output column with the column it is, if it is one.
struct Body {
    from: &'static str,
    columns: &'static [(&'static str, &'static str)],
    lists: &'static [(&'static str, &'static [(&'static str, &'static str)])],
}

const BODIES: [Body; 4] = [
    Body {
        from: "u",
        columns: &[("a", "u.a"), ("d", "u.d")],
        lists: &[
            ("5 AS x", &[("x", "5")]),
            ("d AS a", &[("a", "u.d")]),
            ("5 AS a, 6 AS zz", &[("a", "5"), ("zz", "6")]),
            ("5 AS x, 5 AS x", &[("x", "5"), ("x", "5")]),
            ("5 AS x, 6 AS x", &[("x", "5"), ("x", "6")]),
            (
                "a AS x, a AS x, u.a AS x",
                &[("x", "u.a"), ("x", "u.a"), ("x", "u.a")],
            ),
            (
                "a AS x, a AS x, d AS x",
                &[("x", "u.a"), ("x", "u.a"), ("x", "u.d")],
            ),
            ("a, d", &[("a", "u.a"), ("d", "u.d")]),
            ("a AS d, d AS a", &[("d", "u.a"), ("a", "u.d")]),
            ("*", &[("a", "u.a"), ("d", "u.d")]),
            ("*, 5 AS a", &[("a", "u.a"), ("d", "u.d"), ("a", "5")]),
            ("5 AS d, u.*", &[("d", "5"), ("a", "u.a"), ("d", "u.d")]),
            ("*, d", &[("a", "u.a"), ("d", "u.d"), ("d", "u.d")]),
        ],
    },
    Body {
        from: "t JOIN u ON true",
        columns: &[
            ("a", "t.a"),
            ("b", "t.b"),
            ("c", "t.c"),
            ("a", "u.a"),
            ("d", "u.d"),
        ],
        lists: &[
            ("5 AS a", &[("a", "5")]),
            ("u.a", &[("a", "u.a")]),
            ("u.a, t.a", &[("a", "u.a"), ("a", "t.a")]),
            ("t.a, t.a", &[("a", "t.a"), ("a", "t.a")]),
            (
                "*",
                &[
                    ("a", "t.a"),
                    ("b", "t.b"),
                    ("c", "t.c"),
                    ("a", "u.a"),
                    ("d", "u.d"),
                ],
            ),
            ("5 AS x, b AS zz", &[("x", "5"), ("zz", "t.b")]),
        ],
    },
    Body {
        from: "t LEFT JOIN u USING (a)",
        columns: &[("a", "t.a"), ("b", "t.b"), ("c", "t.c"), ("d", "u.d")],
        lists: &[
            ("5 AS a", &[("a", "5")]),
            ("d AS a, b AS x", &[("a", "u.d"), ("x", "t.b")]),
            (
                "*",
                &[("a", "t.a"), ("b", "t.b"), ("c", "t.c"), ("d", "u.d")],
            ),
            (
                "*, 5 AS a",
                &[
                    ("a", "t.a"),
                    ("b", "t.b"),
                    ("c", "t.c"),
                    ("d", "u.d"),
                    ("a", "5"),
                ],
            ),
        ],
    },
    Body {
        from: "t FULL JOIN u USING (a)",
        columns: &[("a", "a"), ("b", "t.b"), ("c", "t.c"), ("d", "u.d")],
        lists: &[
            ("5 AS a", &[("a", "5")]),
            ("d AS a, b AS x", &[("a", "u.d"), ("x", "t.b")]),
            (
                "*, a",
                &[
                    ("a", "a"),
                    ("b", "t.b"),
                    ("c", "t.c"),
                    ("d", "u.d"),
                    ("a", "a"),
                ],
            ),
        ],
    },
];

/// The bodies that are not one SELECT, with their output columns' names.
const OTHERS: [(&str, &[&str]); 4] = [
    ("VALUES (5, 6)", &["column1", "column2"]),
    ("SELECT 5 AS a, 6 AS x UNION SELECT 7, 8", &["a", "x"]),
    ("SELECT 5 AS x, 6 AS x UNION SELECT 7, 8", &["x", "x"]),
    (
        "(VALUES (5, 6)) EXCEPT VALUES (7, 8)",
        &["column1", "column2"],
    ),
];

/// The queries around: their FROM clause and its columns.
const AROUND: [(&str, &[&str]); 4] = [
    ("", &[]),
    ("(SELECT 1) o", &["?column?"]),
    (
        "(SELECT 1 AS a, 2 AS d, 3 AS x, 4 AS zz, 5 AS column1, 6 AS nn) o",
        &["a", "d", "x", "zz", "column1", "nn"],
    ),
    (
        "(SELECT 1 AS x, 2 AS nn) o, (SELECT 1 AS x, 2 AS nn) p",
        &["x", "x", "nn", "nn"],
    ),
];

/// How a key is written, `{n}` standing for the name, and what of it is read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Way {
    /// A bare name, parentheses and quotes aside.
    Name,
    /// An expression over the name.
    Over,
    /// A position.
    At(i64),
    /// A constant that is no position.
    Constant,
}

const WAYS: [(&str, Way); 22] = [
    ("{n}", Way::Name),
    ("({n})", Way::Name),
    ("(({n}))", Way::Name),
    ("\"{n}\"", Way::Name),
    ("(\"{n}\")", Way::Name),
    ("coalesce({n}, NULL)", Way::Over),
    ("(coalesce(({n}), NULL))", Way::Over),
    ("(({n}) IS NULL)", Way::Over),
    ("CASE WHEN true THEN {n} END", Way::Over),
    ("1", Way::At(1)),
    ("(1)", Way::At(1)),
    ("((2))", Way::At(2)),
    ("- -1", Way::At(1)),
    ("(-(-1))", Way::At(1)),
    ("-1", Way::At(-1)),
    ("(9)", Way::At(9)),
    ("0", Way::At(0)),
    ("'n'", Way::Constant),
    ("(NULL)", Way::Constant),
    ("(true)", Way::Constant),
    ("1.0", Way::Constant),
    ("(3000000000)", Way::Constant),
];

/// PG17's rule (`findTargetlistEntrySQL92`): what a key is, `group` where the clause is
/// GROUP BY. `columns` are the query's own, `outputs` its output columns with what each
/// is, `around` the columns of the query around it.
fn key_taken(
    way: Way,
    name: &str,
    group: bool,
    columns: Option<&[(&str, &str)]>,
    outputs: &[(&str, &str)],
    around: &[&str],
) -> Taken {
    let clause = if group { "GROUP BY" } else { "ORDER BY" };
    let refused = |text: String| Taken::Refused(text);
    let ambiguous = || refused(format!("42702 column reference \"{name}\" is ambiguous"));
    let own: Vec<&str> = columns
        .unwrap_or_default()
        .iter()
        .filter(|(column, _)| *column == name)
        .map(|(_, column)| *column)
        .collect();
    let own_column = || match own[..] {
        [] => None,
        // A FULL join's merged column is an expression, the COALESCE of the two.
        [one] if !one.contains('.') => Some(Taken::Expression),
        [one] => Some(Taken::Column(one.to_owned())),
        _ => Some(ambiguous()),
    };
    let outer_column = || match around.iter().filter(|column| **column == name).count() {
        0 => refused(format!("42703 column \"{name}\" does not exist")),
        1 => Taken::Column(format!("o.{name}")),
        _ => ambiguous(),
    };
    match way {
        Way::Constant => refused(format!("42601 non-integer constant in {clause}")),
        Way::At(position) => match usize::try_from(position - 1) {
            Ok(place) if place < outputs.len() => Taken::Output(place),
            _ => refused(format!(
                "42P10 {clause} position {position} is not in select list"
            )),
        },
        Way::Name => {
            if group && let Some(own) = own_column() {
                return own;
            }
            let mut named = (0..outputs.len()).filter(|place| outputs[*place].0 == name);
            if let Some(first) = named.next() {
                // Two entries of one name are one where they are one expression; those of
                // a body that is not one SELECT never are.
                return if named.all(|other| columns.is_some() && outputs[other] == outputs[first]) {
                    Taken::Output(first)
                } else {
                    refused(format!("42702 {clause} \"{name}\" is ambiguous"))
                };
            }
            own_column().unwrap_or_else(outer_column)
        }
        Way::Over => {
            // Over a body that is not one SELECT an expression reads its output columns.
            let output = columns
                .is_none()
                .then(|| outputs.iter().filter(|(output, _)| *output == name).count());
            let read = match (output, own_column()) {
                (Some(1), _) => Taken::Expression,
                (Some(2..), _) => ambiguous(),
                (_, Some(own)) => own,
                _ => outer_column(),
            };
            match read {
                Taken::Column(_) => Taken::Expression,
                read => read,
            }
        }
    }
}

/// `t_key_names` (card C-2t, D-1 to D-4; QUEUE rows C-2s-F10, C-2s-F6, C-2s-F4 and
/// C-2l-F3): which column a key of ORDER BY and GROUP BY takes, for every way of
/// writing one, every place its name can exist and every query it can be a key of. The
/// expected answer is PG17's rule, above, which 17.11 was asked on every statement here
/// (`~/.cache/nv3-review/C-2t-probes/`, `tk`).
#[test]
fn t_key_names() {
    let c = MemCatalog::new();
    let mut asked = [0usize; 3];
    let mut check = |sql: &str, kind: usize, expected: Taken| {
        asked[kind] += 1;
        let found = match support::bind(&c, "postgres", DEFAULT_PATH, sql) {
            Err(error) => {
                let (code, message, _, _) = support::parts(&error);
                Taken::Refused(format!("{code} {message}"))
            }
            Ok(bound) => last_key(&bound, kind == 1),
        };
        assert_eq!(found, expected, "{sql}");
    };
    let inside = |query: &str, around: &str| {
        if around.is_empty() {
            query.to_owned()
        } else {
            format!("SELECT EXISTS ({query}) FROM {around}")
        }
    };
    for (around, names) in AROUND {
        for (written, way) in WAYS {
            for name in ["a", "d", "x", "zz", "column1", "nn"] {
                let key = match way {
                    Way::Name | Way::Over => written.replace("{n}", name),
                    _ => written.to_owned(),
                };
                if !matches!(way, Way::Name | Way::Over) && name != "a" {
                    continue;
                }
                for body in &BODIES {
                    for (list, outputs) in body.lists {
                        let taken =
                            |group| key_taken(way, name, group, Some(body.columns), outputs, names);
                        let sql = format!("SELECT {list} FROM {} ORDER BY {key}", body.from);
                        check(&inside(&sql, around), 0, taken(false));
                        // Every column of the query is a key before it, so that no output
                        // column is ungrouped.
                        let every: Vec<&str> =
                            body.columns.iter().map(|(_, column)| *column).collect();
                        let sql = format!(
                            "SELECT {list} FROM {} GROUP BY {}, {key}",
                            body.from,
                            every.join(", ")
                        );
                        check(&inside(&sql, around), 1, taken(true));
                    }
                }
                for (body, outputs) in OTHERS {
                    let outputs: Vec<(&str, &str)> =
                        outputs.iter().map(|name| (*name, "")).collect();
                    let mut taken = key_taken(way, name, false, None, &outputs, names);
                    if !body.starts_with("VALUES")
                        && matches!(taken, Taken::Column(_) | Taken::Expression)
                    {
                        taken = Taken::Refused(
                            "0A000 invalid UNION/INTERSECT/EXCEPT ORDER BY clause".to_owned(),
                        );
                    }
                    check(&inside(&format!("{body} ORDER BY {key}"), around), 2, taken);
                }
            }
        }
    }
    assert_eq!(asked, [6_968, 6_968, 1_072]);
}

/// The last key of the statement's query, or of the EXISTS it holds.
fn last_key(statement: &nucleus_sql::BoundStatement, group: bool) -> Taken {
    use nucleus_sql::{GroupKey, Head, OrderKey, SetExpr};
    let mut query = statement.query.as_ref().unwrap();
    if let SetExpr::Select(select) = &query.body
        && let [item] = &select.select_list[..]
        && let Head::Exists = item.expr.head
    {
        query = &item.expr.subqueries[0].query;
    }
    let of = |expr: &nucleus_sql::Expr| match &expr.head {
        Head::Column {
            rte: usize::MAX,
            attno,
            ..
        } => Taken::Output(usize::from(*attno) - 1),
        Head::Column { rte, name, .. } => {
            let entry = &statement.range_table[*rte];
            match &entry.exposed {
                Some(exposed) => Taken::Column(format!("{exposed}.{name}")),
                None => Taken::Column(name.clone()),
            }
        }
        _ => Taken::Expression,
    };
    if group {
        let SetExpr::Select(select) = &query.body else {
            panic!("one SELECT");
        };
        match select.group_by.last().unwrap() {
            GroupKey::SelectItem { item, .. } => Taken::Output(*item),
            GroupKey::Expr(expr) => of(expr),
        }
    } else {
        match &query.order_by.last().unwrap().key {
            OrderKey::SelectItem { item, .. } => Taken::Output(*item),
            OrderKey::Expr(expr) => of(expr),
        }
    }
}

/// `t_key_rows` (card C-2t; QUEUE rows C-2s-F10, C-2s-F6, C-2s-F9, C-2s-F4, C-2l-F3
/// and C-2l-F4): what the generated names of `t_key_names` do not hold, each answer
/// 17.11's (`~/.cache/nv3-review/C-2t-probes/`, `kr`, `ks` and `ku`).
#[test]
fn t_key_rows() {
    let c = MemCatalog::new();
    let column = |name: &str| Taken::Column(name.to_owned());
    // The last key of ORDER BY, or of GROUP BY where `true`.
    for (sql, group, expected) in [
        // DISTINCT, whose keys must be output columns: the name is one, u.a is not.
        (
            "SELECT DISTINCT d AS a FROM u ORDER BY (a)",
            false,
            Taken::Output(0),
        ),
        (
            "SELECT d AS a FROM u ORDER BY u.a, (a)",
            false,
            Taken::Output(0),
        ),
        (
            "SELECT d AS a FROM u GROUP BY a, (d) ORDER BY (a)",
            false,
            Taken::Output(0),
        ),
        (
            "SELECT u.d AS a FROM t FULL JOIN u USING (a) ORDER BY (a)",
            false,
            Taken::Output(0),
        ),
        (
            "INSERT INTO u (a) SELECT i AS a FROM tv GROUP BY (a)",
            true,
            Taken::Output(0),
        ),
        (
            "INSERT INTO u (a) SELECT i AS d FROM tv ORDER BY (d)",
            false,
            Taken::Output(0),
        ),
        // Folded as any name is.
        (
            "SELECT a AS \"A\" FROM u ORDER BY (A)",
            false,
            column("u.a"),
        ),
        (
            "SELECT d AS \"A\" FROM u ORDER BY (\"A\")",
            false,
            Taken::Output(0),
        ),
        (
            "SELECT d AS \"current_date\" FROM u ORDER BY (\"current_date\")",
            false,
            Taken::Output(0),
        ),
        // Output columns of one name that are one expression, and an unknown one's type
        // as it stands when the key is read.
        (
            "SELECT 'x' AS x, 'x' AS x FROM u ORDER BY x",
            false,
            Taken::Output(0),
        ),
        (
            "SELECT 'x' AS x, 'x' AS x FROM u GROUP BY x",
            true,
            Taken::Output(0),
        ),
        (
            "SELECT $1 AS x, $1 AS x FROM u GROUP BY x",
            true,
            Taken::Output(0),
        ),
        (
            "SELECT 'x' AS x, 'x' AS x FROM u GROUP BY 1, 2, x",
            true,
            Taken::Output(0),
        ),
        (
            "SELECT count(*) AS x, count(*) AS x FROM u ORDER BY x",
            false,
            Taken::Output(0),
        ),
        // A name read again.
        (
            "SELECT 'x' AS x FROM u ORDER BY x, x",
            false,
            Taken::Output(0),
        ),
        (
            "SELECT a AS x, a AS x FROM u ORDER BY x, d, x",
            false,
            Taken::Output(0),
        ),
        (
            "SELECT a AS x, d AS y, a AS x, d AS y FROM u GROUP BY y, x ORDER BY x, y",
            false,
            Taken::Output(1),
        ),
        (
            "SELECT 'x' AS x, 'x' AS x FROM u GROUP BY 1, 2, x, x ORDER BY x",
            false,
            Taken::Output(0),
        ),
        (
            "SELECT (SELECT 1 FROM tv) AS x, (SELECT 1 FROM tv) AS x FROM u ORDER BY x",
            false,
            Taken::Output(0),
        ),
    ] {
        let bound = support::bind(&c, "postgres", DEFAULT_PATH, sql)
            .unwrap_or_else(|error| panic!("{sql}: {:?}", support::parts(&error)));
        assert_eq!(last_key(&bound, group), expected, "{sql}");
    }
    for (sql, refusal) in [
        (
            "SELECT DISTINCT d AS a FROM u ORDER BY (u.a)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT 'x' AS x, 'x' AS x FROM u GROUP BY x ORDER BY x",
            "42702 GROUP BY \"x\" is ambiguous",
        ),
        (
            "SELECT 'x' AS x, 'x' AS x FROM u ORDER BY x, x",
            "42702 ORDER BY \"x\" is ambiguous",
        ),
        (
            "SELECT $1 AS x, $1 AS x FROM u GROUP BY x ORDER BY x",
            "42702 GROUP BY \"x\" is ambiguous",
        ),
        (
            "SELECT EXISTS (SELECT a AS x, a AS x FROM u ORDER BY x), a AS x, d AS x FROM u ORDER BY x",
            "42702 ORDER BY \"x\" is ambiguous",
        ),
        (
            "SELECT 'x' AS x, 'x' AS x FROM u GROUP BY 1, x",
            "42702 GROUP BY \"x\" is ambiguous",
        ),
        (
            "SELECT 'x' AS x, 'x' AS x FROM u ORDER BY 1, x",
            "42702 ORDER BY \"x\" is ambiguous",
        ),
        (
            "SELECT (SELECT 1 FROM tv) AS x, (SELECT 1 FROM tv q) AS x FROM u ORDER BY x",
            "42702 ORDER BY \"x\" is ambiguous",
        ),
        // An aggregate's name in GROUP BY, twice the same, and with an outer column of it.
        (
            "SELECT count(*) AS x FROM u GROUP BY (x)",
            "42803 aggregate functions are not allowed in GROUP BY",
        ),
        (
            "SELECT count(*) AS x, count(*) AS x FROM u GROUP BY x",
            "42803 aggregate functions are not allowed in GROUP BY",
        ),
        (
            "SELECT EXISTS (SELECT count(*) AS x FROM u GROUP BY x) FROM (SELECT 1 AS x) o",
            "42803 aggregate functions are not allowed in GROUP BY",
        ),
        // The name is u.a, so u.d is not grouped.
        (
            "SELECT d AS a, count(*) FROM u GROUP BY (a)",
            "42803 column \"u.d\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
        // The item that is the key is grouped, the others are looked at (C-2l-F4).
        (
            "SELECT a + 1 AS x, c FROM t GROUP BY 1",
            "42803 column \"t.c\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
        (
            "SELECT a + 1 AS x, c FROM t GROUP BY (x)",
            "42803 column \"t.c\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
        // A parameter's type as it stands where the name is read (17.11: `C-2t-impl/`, `h1`).
        (
            "SELECT $1 AS x, $1::int4 AS y, $1 AS x FROM u ORDER BY x",
            "42702 ORDER BY \"x\" is ambiguous",
        ),
        (
            "SELECT $1 AS x, $1 AS x FROM u ORDER BY $1, x",
            "42702 ORDER BY \"x\" is ambiguous",
        ),
        // The column of a VALUES list around a set operation is no output column of it (`h1`).
        (
            "VALUES (1, 2) ORDER BY EXISTS (SELECT 1 AS x UNION SELECT 2 ORDER BY column2)",
            "0A000 invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
        ),
        (
            "VALUES (1, 2) ORDER BY EXISTS (SELECT 1 AS x UNION SELECT 2 ORDER BY column2::int4)",
            "0A000 invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
        ),
        (
            "VALUES (1, 2) LIMIT (SELECT 1 AS x UNION SELECT 2 ORDER BY (column2))",
            "0A000 invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
        ),
        // A set operation refuses its ORDER BY after every item is bound (`h2`).
        (
            "VALUES (1, 2) ORDER BY EXISTS (SELECT 1 AS y, 2 AS y UNION SELECT 3, 4 ORDER BY (column2), y)",
            "42702 ORDER BY \"y\" is ambiguous",
        ),
        (
            "SELECT 5 AS x UNION SELECT 6 ORDER BY x + 1, zz",
            "42703 column \"zz\" does not exist",
        ),
        (
            "SELECT 5 AS x UNION SELECT 6 ORDER BY x + 1, 2",
            "42P10 ORDER BY position 2 is not in select list",
        ),
        // Key lists: one key taken for two, and a second direction for a repeated key.
        (
            "SELECT DISTINCT EXISTS (SELECT d FROM u GROUP BY d, d) FROM t ORDER BY EXISTS (SELECT d FROM u GROUP BY d, a, d)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT DISTINCT EXISTS (SELECT d FROM u GROUP BY d, a, d) FROM t ORDER BY EXISTS (SELECT d FROM u GROUP BY d, d)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect_err(sql);
        let (code, message, _, _) = support::parts(&error);
        assert_eq!(format!("{code} {message}"), refusal, "{sql}");
    }
    for (a, b) in [("u.a, a DESC", "u.a, a"), ("u.a, a", "u.a, a DESC")] {
        let sql = format!(
            "SELECT DISTINCT EXISTS (SELECT d FROM u ORDER BY {a}) FROM t ORDER BY EXISTS (SELECT d FROM u ORDER BY {b})"
        );
        assert!(
            support::bind(&c, "postgres", DEFAULT_PATH, &sql).is_ok(),
            "{sql}"
        );
    }
    // A name of more than 63 bytes is folded once: its alias's notice and its own.
    let name = "n".repeat(64);
    for (sql, notices) in [
        (format!("SELECT d AS {name} FROM u ORDER BY ({name})"), 2),
        (format!("SELECT d AS {name} FROM u GROUP BY ({name}x)"), 2),
        (
            format!("SELECT EXISTS (SELECT 1 FROM u GROUP BY {name}) FROM (SELECT 1 AS {name}) o"),
            2,
        ),
        (
            format!("SELECT EXISTS (VALUES (1) ORDER BY {name}) FROM (SELECT 1 AS {name}) o"),
            2,
        ),
    ] {
        let bound = support::bind(&c, "postgres", DEFAULT_PATH, &sql).expect("binds");
        assert_eq!(bound.notices.len(), notices, "{sql}");
    }
    // Over a VALUES list and a set operation a key that is an output column keeps its
    // place, however it is written, and its reference says which it is: no comparison
    // looks a name up (D-5; verdict C-2s, section 5).
    for (sql, output, attno) in [
        ("VALUES (1, 2) ORDER BY (column2)", 1, 2),
        ("VALUES (1, 2) ORDER BY column2::int4", 1, 2),
        ("VALUES (1, 2) ORDER BY (2)", 1, 2),
        (
            "SELECT 5 AS x, 6 AS y UNION SELECT 7, 8 ORDER BY ((y))",
            1,
            2,
        ),
        ("SELECT 5 AS x, 6 AS x UNION SELECT 7, 8 ORDER BY 2", 1, 2),
    ] {
        let bound = support::bind(&c, "postgres", DEFAULT_PATH, sql).expect(sql);
        let key = &bound.query.as_ref().unwrap().order_by[0];
        let shown = format!("{key:?}");
        assert!(
            shown.contains(&format!("output: Some({output})")),
            "{sql}: {shown}"
        );
        assert!(
            shown.contains(&format!("attno: {attno},")),
            "{sql}: {shown}"
        );
    }
}

/// Families of spellings, each a list of the trees 17.11 makes of them (card C-2u).
const SPELLINGS: [&[&[&str]]; 14] = [
    &[
        &["{x} = 1", "{x} IN (1)", "({x}) IN (1)", "{x} IN (1::int4)"],
        &["{x} = ANY (ARRAY[1])", "{x} = SOME (ARRAY[1])"],
        &["{x} = 1::int8", "{x} IN (1::int8)"],
        &[
            "{x} IN (1, 2)",
            "{x} IN ((1), 2)",
            "{x} IN (1, '2')",
            "{x} IN ('1', 2)",
        ],
        &["{x} IN (2, 1)"],
        &["{x} IN (1, 1)"],
        &["{x} = 1 OR {x} = 2", "({x} = 1) OR ({x} = 2)"],
        &["{x} = ANY ('{1,2}'::int4[])"],
        &[
            "{x} IN (1::int8, 2)",
            "{x} IN (1::int8, 2::int8)",
            "{x} = ANY (ARRAY[1::int8, 2])",
            "{x} = ANY (ARRAY[1, 2]::int8[])",
        ],
        &["{x} IN (1, NULL)", "{x} = ANY (ARRAY[1, NULL])"],
        &["{x} = NULL", "{x} IN (NULL)"],
        &["{x} IN (1, 2.5)", "{x} = ANY (ARRAY[1, 2.5])"],
        &["{x} IN (1, 2, 3)"],
        &["{x} IN (1, 2) OR {x} = 3"],
        &["{x} = 1 OR {x} = 2 OR {x} = 3"],
        &[
            "{x} IN (c, 1, 2)",
            "{x} IN (1, c, 2)",
            "{x} IN (1, 2, c)",
            "{x} IN (1, 2) OR {x} = c",
        ],
        &["{x} = a", "{x} IN (a)"],
    ],
    &[
        &["{x} <> 1", "{x} != 1", "{x} NOT IN (1)"],
        &[
            "NOT {x} = 1",
            "NOT ({x} = 1)",
            "NOT {x} IN (1)",
            "NOT ({x} IN (1))",
        ],
        &["{x} <> ALL (ARRAY[1])"],
        &["NOT ({x} = ANY (ARRAY[1]))"],
        &[
            "{x} NOT IN (1, 2)",
            "{x} <> ALL (ARRAY[1, 2])",
            "{x} <> ALL (ARRAY[1, 2]::int4[])",
        ],
        &[
            "NOT {x} IN (1, 2)",
            "NOT ({x} IN (1, 2))",
            "NOT {x} = ANY (ARRAY[1, 2])",
        ],
        &["NOT ({x} = 1 OR {x} = 2)"],
        &["{x} <> 1 AND {x} <> 2", "({x} <> 1) AND ({x} != 2)"],
        &["{x} <> ANY (ARRAY[1, 2])"],
        &[
            "{x} NOT IN (1::int8, 2)",
            "{x} <> ALL (ARRAY[1, 2]::int8[])",
        ],
        &["{x} <> NULL", "{x} NOT IN (NULL)"],
        &["{x} NOT IN (c, 1)", "{x} <> c AND {x} <> 1"],
        &["NOT ({x} IN (c, 1))"],
        &[
            "{x} NOT IN (c, 1, 2)",
            "{x} NOT IN (1, c, 2)",
            "{x} NOT IN (1, 2) AND {x} <> c",
            "{x} <> ALL (ARRAY[1, 2]) AND {x} <> c",
        ],
        &["{x} NOT IN (a, c)", "{x} <> a AND {x} <> c"],
        &["NOT {x} IN (a, c)", "NOT ({x} = a OR {x} = c)"],
        &["{x} <> c", "{x} NOT IN (c)"],
    ],
    &[
        &[
            "{x} BETWEEN 1 AND 2",
            "({x} BETWEEN 1 AND 2)",
            "{x} BETWEEN (1) AND (2)",
            "{x} >= 1 AND {x} <= 2",
        ],
        &["{x} BETWEEN 1 AND 3"],
        &[
            "{x} BETWEEN 1::int8 AND 2::int8",
            "{x} >= 1::int8 AND {x} <= 2::int8",
        ],
        &["{x} BETWEEN a AND c", "{x} >= a AND {x} <= c"],
        &[
            "{x} BETWEEN 1 AND 2 AND c = 3",
            "({x} BETWEEN 1 AND 2) AND c = 3",
        ],
        &[
            "{x} >= 1 AND {x} <= 2 AND c = 3",
            "({x} >= 1 AND {x} <= 2) AND c = 3",
        ],
        &[
            "{x} BETWEEN 1 AND 2 AND c = 3 AND a = 4",
            "({x} BETWEEN 1 AND 2 AND c = 3) AND a = 4",
        ],
        &["({x} >= 1 AND {x} <= 2) AND c = 3 AND a = 4"],
        &["{x} NOT BETWEEN 1 AND 2 OR c = 3"],
        &[
            "{x} < 1 OR {x} > 2 OR c = 3",
            "({x} < 1 OR {x} > 2) OR c = 3",
        ],
        &["{x} IN (a, c) OR c = 3", "({x} IN (a, c)) OR c = 3"],
        &[
            "{x} = a OR {x} = c OR c = 3",
            "({x} = a OR {x} = c) OR c = 3",
        ],
        &["{x} BETWEEN 1 AND 2 AND {x} BETWEEN 3 AND 4"],
        &["({x} >= 1 AND {x} <= 2) AND ({x} >= 3 AND {x} <= 4)"],
    ],
    &[
        &["{x} IS DISTINCT FROM 1", "{x} IS DISTINCT FROM '1'"],
        &[
            "{x} IS NOT DISTINCT FROM 1",
            "NOT {x} IS DISTINCT FROM 1",
            "NOT ({x} IS DISTINCT FROM 1)",
        ],
        &[
            "NOT {x} IS NOT DISTINCT FROM 1",
            "NOT NOT ({x} IS DISTINCT FROM 1)",
        ],
        &[
            "{x} IS NOT NULL",
            "{x} IS DISTINCT FROM NULL",
            "NULL IS DISTINCT FROM {x}",
        ],
        &[
            "{x} IS NULL",
            "{x} IS NOT DISTINCT FROM NULL",
            "NULL IS NOT DISTINCT FROM {x}",
        ],
        &["NOT {x} IS NULL"],
        &["{x} IS NOT DISTINCT FROM c", "NOT {x} IS DISTINCT FROM c"],
    ],
    &[
        &[
            "CASE {x} WHEN 1 THEN 2 END",
            "CASE {x} WHEN '1' THEN 2 END",
            "CASE ({x}) WHEN (1) THEN (2) END",
            "CASE {x} WHEN 1 THEN 2 ELSE NULL END",
        ],
        &[
            "CASE WHEN {x} = 1 THEN 2 END",
            "CASE WHEN {x} = 1 THEN 2 ELSE NULL END",
            "CASE WHEN {x} = 1 THEN 2 ELSE NULL::int4 END",
            "CASE WHEN {x} = 1 THEN 2 ELSE CAST(NULL AS integer) END",
        ],
        &["CASE {x} WHEN 1 THEN 2 ELSE 3 END"],
        &[
            "CASE {x} WHEN 1 THEN 2 WHEN 3 THEN 4 END",
            "CASE {x} WHEN 1 THEN 2 WHEN 3 THEN 4 ELSE NULL END",
        ],
        &["CASE WHEN {x} = 1 THEN 2 WHEN {x} = 3 THEN 4 END"],
        &["CASE WHEN {x} = 1 THEN 2 ELSE CASE WHEN {x} = 3 THEN 4 END END"],
        &["CASE 1 WHEN {x} THEN 2 END"],
        &[
            "CASE {x} WHEN 1 THEN 2::int8 END",
            "CASE {x} WHEN 1 THEN 2 ELSE NULL::int8 END",
        ],
        &[
            "CASE {x} WHEN 1 THEN NULL END",
            "CASE {x} WHEN 1 THEN NULL::text END",
            "CASE {x} WHEN 1 THEN NULL ELSE NULL END",
        ],
        &[
            "CASE {x} WHEN 1 THEN 'x' END",
            "CASE {x} WHEN 1 THEN 'x'::text END",
            "CASE {x} WHEN 1 THEN 'x' ELSE NULL END",
        ],
    ],
    &[
        &[
            "{x} IN (SELECT a FROM u)",
            "{x} IN ((SELECT a FROM u))",
            "{x} IN (SELECT u.a FROM u)",
            "{x} = ANY (SELECT a FROM u)",
        ],
        &[
            "{x} NOT IN (SELECT a FROM u)",
            "NOT {x} IN (SELECT a FROM u)",
            "NOT ({x} IN (SELECT a FROM u))",
            "NOT {x} = ANY (SELECT a FROM u)",
        ],
        &["{x} <> ALL (SELECT a FROM u)"],
        &["{x} <> ANY (SELECT a FROM u)"],
        &["{x} = ALL (SELECT a FROM u)"],
        &["{x} = (SELECT a FROM u)"],
        &[
            "{x} NOT IN (VALUES (1), (2))",
            "NOT {x} IN (VALUES (1), (2))",
        ],
    ],
    &[
        &[
            "int8(a + 1)",
            "(a + 1)::int8",
            "\"int8\"(a + 1)",
            "int8((a + 1))",
        ],
        &["a + 1::bigint"],
        &[
            "coalesce(a + 1, 1::int8)",
            "coalesce(int8(a + 1), 1)",
            "coalesce(a + 1, int8(1))",
            "coalesce((a + 1)::int8, 1::int8)",
        ],
        &["coalesce(a + 1, 1)"],
        &["a + 1", "int4(a + 1)", "(a + 1)::int4"],
        &["+ a + 1"],
        &["float8(a + 1)", "(a + 1)::float8"],
        &["\"numeric\"(a + 1)", "(a + 1)::numeric"],
        &["(a + 1)::numeric(5,2)", "(a + 1)::numeric::numeric(5,2)"],
        &["(a + 1)::numeric(5,2)::numeric"],
        &["bool(a + 1)", "(a + 1)::bool"],
        &["int2(a + 1)", "(a + 1)::int2"],
        &["int4(int8(a + 1))", "(a + 1)::int8::int4"],
    ],
    &[
        &[
            "v IN ('x', 'y')",
            "v IN ('x'::varchar, 'y')",
            "v IN ('x'::varchar, 'y'::varchar)",
            "v = ANY (ARRAY['x', 'y']::varchar[])",
        ],
        &[
            "v = ANY (ARRAY['x', 'y'])",
            "v = ANY (ARRAY['x', 'y']::text[])",
        ],
        &["v = ANY ('{x,y}'::text[])"],
        &["v = 'x' OR v = 'y'"],
        &["v IN ('x'::text, 'y')"],
        &["v NOT IN ('x', 'y')"],
        &["NOT v IN ('x', 'y')"],
        &["v = 'x'", "v IN ('x')", "v = 'x'::text", "v::text = 'x'"],
        &["v::varchar(3)"],
        &["v::text", "text(v)", "v::text::text", "v::varchar(3)::text"],
        &["v::varchar"],
        &["v::varchar::text"],
        &["v IS NOT DISTINCT FROM 'x'", "NOT v IS DISTINCT FROM 'x'"],
    ],
    &[
        &["ARRAY[a, 1]", "ARRAY[a, '1']", "ARRAY[a, 1]::int4[]"],
        &[
            "ARRAY[a::int8, 1]",
            "ARRAY[int8(a), 1]",
            "ARRAY[a, 1::int8]",
            "ARRAY[a, 1]::int8[]",
        ],
        &["ARRAY[a, 1]::text[]", "ARRAY[a::text, 1::text]"],
        &["ARRAY[a::text, '1']"],
        &["ARRAY[a, NULL]", "ARRAY[a, NULL::int4]"],
        &[
            "ARRAY[b, 'x']",
            "ARRAY[b, 'x'::text]",
            "ARRAY[b, 'x']::text[]",
        ],
        &[
            "ARRAY[b, 'x']::varchar[]",
            "ARRAY[b::varchar, 'x'::varchar]",
        ],
        &[
            "ARRAY[b, 'x']::varchar(3)[]",
            "ARRAY[b::varchar(3), 'x'::varchar(3)]",
        ],
        &["ARRAY[b, 'x']::text[]::varchar[]"],
        &["ARRAY[a, 1]::int4[]::int8[]"],
    ],
    &[
        &["n = 1", "n = 01", "n = (1)", "n = 0x1"],
        &["n = +1", "n = + 1"],
        &["n = -1", "n = - 1", "n = (-1)", "n = -(1)"],
        &["n = -1::int4", "n = -'1'::int4"],
        &[
            "n = 1::int8",
            "n = int8(1)",
            "n = 1::int4::int8",
            "n = CAST(1 AS bigint)",
        ],
        &["n = int8 '1'", "n = '1'::int8"],
        &["n = numeric '1'", "n = '1'::numeric"],
        &[
            "coalesce(n, 1)",
            "coalesce(n, 01)",
            "coalesce(n, (1))",
            "coalesce(n, 0x1)",
        ],
        &[
            "coalesce(n, 1::int8)",
            "coalesce(n, int8(1))",
            "coalesce(n, 1::int4::int8)",
            "coalesce(n, CAST(1 AS bigint))",
        ],
        &["coalesce(n, numeric '1')", "coalesce(n, '1'::numeric)"],
    ],
    &[
        &["(SELECT a FROM u)"],
        &[
            "(SELECT a FROM u LIMIT 1)",
            "(SELECT a FROM u LIMIT (1))",
            "(SELECT a FROM u LIMIT 1::int8)",
            "(SELECT a FROM u LIMIT int8(1))",
        ],
        &[
            "(SELECT a FROM u LIMIT '1')",
            "(SELECT a FROM u LIMIT '1'::int8)",
            "(SELECT a FROM u FETCH FIRST '1' ROW ONLY)",
        ],
        &["(SELECT a FROM u LIMIT + 1)"],
        &[
            "(SELECT a FROM u LIMIT ALL)",
            "(SELECT a FROM u LIMIT NULL)",
            "(SELECT a FROM u LIMIT NULL::int8)",
        ],
        &["(SELECT a FROM u LIMIT NULL::int4)"],
        &[
            "(SELECT a FROM u LIMIT 1 OFFSET 0)",
            "(SELECT a FROM u OFFSET 0 LIMIT 1)",
            "(SELECT a FROM u LIMIT 1 OFFSET 0::int8)",
            "(SELECT a FROM u OFFSET 0 ROWS FETCH FIRST ROW ONLY)",
        ],
        &[
            "(SELECT a FROM u OFFSET 0)",
            "(SELECT a FROM u OFFSET 0 ROW)",
            "(SELECT a FROM u OFFSET 0 ROWS)",
            "(SELECT a FROM u OFFSET 0::int8)",
        ],
        &[
            "(SELECT a FROM u LIMIT 1.0)",
            "(SELECT a FROM u LIMIT 1.0::int8)",
        ],
    ],
    &[
        &["(SELECT DISTINCT a FROM u)"],
        &[
            "(SELECT a FROM u)",
            "((SELECT a FROM u))",
            "(SELECT u.a FROM u)",
            "(SELECT ALL a FROM u)",
        ],
        &["(SELECT a AS x FROM u)"],
        &[
            "(SELECT a FROM u GROUP BY a)",
            "(SELECT a FROM u GROUP BY 1)",
            "(SELECT a FROM u GROUP BY (a))",
            "(SELECT a FROM u GROUP BY u.a)",
        ],
        &[
            "(SELECT a FROM u WHERE a IN (1, 2))",
            "(SELECT a FROM u WHERE a = ANY (ARRAY[1, 2]))",
        ],
        &["(SELECT a FROM u WHERE a = 1 OR a = 2)"],
    ],
    &[
        &["'x' IN ('x', 'y')"],
        &["1 IN (1, 2)", "'1' IN (1, 2)", "'1'::int4 IN (1, 2)"],
        &["1 IN (a, 2, 3)", "1 = ANY (ARRAY[2, 3]) OR 1 = a"],
        &["NULL IN (1, 2)"],
        &["NULL IN (a, 1)"],
        &[
            "a IN (1.0, 2)",
            "a::numeric IN (1.0, 2)",
            "a = ANY (ARRAY[1.0, 2])",
            "a::numeric = ANY (ARRAY[1.0, 2])",
        ],
        &[
            "a IN (1, 2, 3) OR a IN (4, 5)",
            "a = ANY (ARRAY[1,2,3]) OR a = ANY (ARRAY[4,5])",
        ],
        &[
            "date '2020-01-01' IN ('2020-01-01', '2020-01-02')",
            "date '2020-01-01' = ANY (ARRAY['2020-01-01', '2020-01-02']::date[])",
        ],
    ],
    &[
        &[
            "a = 1 AND c = 2 AND a = 3",
            "(a = 1 AND c = 2) AND a = 3",
            "((a = 1 AND c = 2)) AND a = 3",
        ],
        &[
            "a = 1 AND (c = 2 AND a = 3)",
            "a = 1 AND ((c = 2) AND a = 3)",
        ],
        &["a = 1 OR c = 2 OR a = 3", "(a = 1 OR c = 2) OR a = 3"],
        &["a = 1 OR (c = 2 OR a = 3)"],
        &["a IN (c, a) OR a = 2"],
        &["a = c OR a = a OR a = 2"],
    ],
];

/// `t_equal_spellings` (card C-2u; QUEUE rows C-2m-F3, C-2m-F4 and C-2m-F6): two
/// expressions are one where PG17 makes one tree of them, and two where it makes two. The
/// table is 17.11's own partition; every pair of a family is asked of DISTINCT with ORDER
/// BY, in the open and inside a subquery, and every equal pair of GROUP BY both ways round (17.11:
/// `~/.cache/nv3-review/C-2u-probes/`, `te`).
#[test]
fn t_equal_spellings() {
    let c = MemCatalog::new();
    let mut asked = [0usize; 2];
    for (family, classes) in SPELLINGS.iter().enumerate() {
        // The first six are of an operand, `{x}`.
        let operands = if family < 6 {
            &["abs(a)", "(a + 1)"][..]
        } else {
            &[""][..]
        };
        for operand in operands {
            let spellings: Vec<(usize, String)> = classes
                .iter()
                .enumerate()
                .flat_map(|(class, spellings)| spellings.iter().map(move |s| (class, s)))
                .map(|(class, spelling)| (class, spelling.replace("{x}", operand)))
                .collect();
            for (at, (class, a)) in spellings.iter().enumerate() {
                for (other, b) in &spellings[at..] {
                    let one = class == other;
                    // A key groups what holds it, so GROUP BY tells equal ones only.
                    for (grouped, sql) in [
                        (
                            false,
                            format!("SELECT DISTINCT {a} FROM t, tv ORDER BY {b}"),
                        ),
                        (
                            false,
                            format!(
                                "SELECT DISTINCT (SELECT {a} AS q FROM t, tv LIMIT 1) FROM u ORDER BY (SELECT {b} AS q FROM t, tv LIMIT 1)"
                            ),
                        ),
                        (true, format!("SELECT {a} FROM t, tv GROUP BY {b}")),
                        (true, format!("SELECT {b} FROM t, tv GROUP BY {a}")),
                    ] {
                        if grouped && !one {
                            continue;
                        }
                        asked[usize::from(one)] += 1;
                        match support::bind(&c, "postgres", DEFAULT_PATH, &sql) {
                            Ok(_) => assert!(one, "two trees, and it binds: {sql}"),
                            Err(error) => {
                                let (code, _, _, _) = support::parts(&error);
                                assert!(!one, "one tree, and {code}: {sql}");
                                assert_eq!(code, "42P10", "{sql}");
                            }
                        }
                    }
                }
            }
        }
    }
    assert_eq!(asked, [10_778, 3_380]);
    for (sql, expected) in [
        // One name for two output columns that are one expression, or are not (C-2t, D-3).
        (
            "SELECT DISTINCT a::int8 AS x, int8(a) AS x FROM t ORDER BY x",
            "",
        ),
        ("SELECT a IN (1) AS x, a = 1 AS x FROM t GROUP BY x", ""),
        (
            "SELECT a::numeric(5,2) AS x, a::numeric(5,2)::numeric AS x FROM t ORDER BY x",
            "42702 ORDER BY \"x\" is ambiguous",
        ),
        (
            "SELECT a = 1 OR a = 2 AS x, a IN (1, 2) AS x FROM t ORDER BY x",
            "42702 ORDER BY \"x\" is ambiguous",
        ),
        // Parts of a list and of a BETWEEN that are keys.
        (
            "SELECT (abs(a) BETWEEN 1 AND 2) AND c = 3 FROM t GROUP BY abs(a) BETWEEN 1 AND 2, c",
            "",
        ),
        (
            "SELECT abs(a) IN (a, 1, 2, c) FROM t GROUP BY abs(a) IN (1, 2), abs(a), a, c",
            "",
        ),
        (
            "SELECT abs(a) IN (a, c, 3) FROM t GROUP BY abs(a) = a, abs(a) = c, abs(a) = 3",
            "",
        ),
        (
            "SELECT abs(a) IN (a, c, 3) FROM t GROUP BY abs(a) = a, a, c",
            "",
        ),
        (
            "SELECT ((a::int8) IN (a, c)) AND c = 3 FROM t GROUP BY ((a::int8) = a), (c)",
            "t.a",
        ),
        (
            "SELECT abs(a) IN (a, 1, 2, c) FROM t GROUP BY (abs(a) IN (1, 2) OR abs(a) = a) OR abs(a) = c",
            "t.a",
        ),
        // Below an AND of other operands (verdict C-2m, mutants G01 and G18b).
        (
            "SELECT DISTINCT b = 'x' AND (abs(c) BETWEEN 1 AND 2) FROM t ORDER BY b = 'x' AND (abs(c) >= 1 AND abs(c) <= 2)",
            "",
        ),
        (
            "SELECT b = 'x' AND (abs(c) BETWEEN 1 AND 2) FROM t GROUP BY b = 'x' AND (abs(c) >= 1 AND abs(c) <= 2)",
            "",
        ),
        // A simple CASE compares a value of its own, no operand that was written; the
        // operand itself is (G02).
        (
            "SELECT CASE abs(a) WHEN 1 THEN 2 END FROM t GROUP BY abs(a)",
            "",
        ),
        (
            "SELECT CASE abs(a) WHEN a THEN 1 END FROM t GROUP BY abs(a), a",
            "",
        ),
        (
            "SELECT CASE abs(a) WHEN a THEN 1 END FROM t GROUP BY abs(a), abs(a) = a",
            "t.a",
        ),
        (
            "SELECT CASE a WHEN 1 THEN 2 END FROM t GROUP BY a = 1",
            "t.a",
        ),
        // A parameter in a list is one of its constants.
        (
            "SELECT a IN ($1, 2) FROM t GROUP BY a = ANY (ARRAY[$1, 2])",
            "",
        ),
        ("SELECT a IN ($1, 2) FROM t GROUP BY a = $1 OR a = 2", "t.a"),
        // A length coercion's flag; the number of a parameter past an int4 (G07).
        (
            "SELECT DISTINCT v::varchar(7) FROM tv ORDER BY \"varchar\"(v, 11, true)",
            "",
        ),
        (
            "SELECT DISTINCT v::varchar(7) FROM tv ORDER BY \"varchar\"(v, 11, false)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT DISTINCT v::varchar(7) FROM tv ORDER BY \"varchar\"(v, 12, true)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT $18446744073709551617::int4",
            "42P02 there is no parameter $-1",
        ),
        // Every element of an `ARRAY[…]` under a cast is cast alone.
        ("SELECT ARRAY[1, 'x']::text[]", ""),
        ("SELECT ARRAY[1, true]::text[]", ""),
        ("SELECT ARRAY[a, b]::text[] FROM t", ""),
        // What a merged column reads and the same written out: one where the grouping check
        // looks through the join, two everywhere else.
        (
            "SELECT a, coalesce(p.a, q.a) AS a FROM t p FULL JOIN u q USING (a) ORDER BY a",
            "42702 ORDER BY \"a\" is ambiguous",
        ),
        (
            "SELECT a, coalesce(p.a, q.a) AS a FROM t p FULL JOIN u q USING (a) GROUP BY a",
            "",
        ),
        (
            "SELECT a AS x, coalesce(p.a, q.a) AS x FROM t p FULL JOIN u q USING (a) ORDER BY x",
            "42702 ORDER BY \"x\" is ambiguous",
        ),
        (
            "SELECT a AS x, coalesce(p.a, q.a) AS x FROM t p FULL JOIN u q USING (a) GROUP BY x",
            "42702 GROUP BY \"x\" is ambiguous",
        ),
        (
            "SELECT a AS x, a AS x FROM t p FULL JOIN u q USING (a) GROUP BY x ORDER BY x",
            "",
        ),
        (
            "SELECT DISTINCT a FROM t p FULL JOIN u q USING (a) ORDER BY coalesce(p.a, q.a)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT a FROM t p FULL JOIN u q USING (a) GROUP BY coalesce(p.a, q.a)",
            "",
        ),
        (
            "SELECT DISTINCT a FROM (SELECT a::int8 AS a FROM u) s RIGHT JOIN t USING (a) ORDER BY t.a::int8",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT a FROM (SELECT a::int8 AS a FROM u) s RIGHT JOIN t USING (a) GROUP BY t.a::int8",
            "",
        ),
        (
            "SELECT n FROM tv p FULL JOIN (SELECT n::numeric(4,1) AS n FROM tv) q USING (n) GROUP BY coalesce(p.n::numeric, q.n::numeric)",
            "",
        ),
        (
            "SELECT (SELECT i + a FROM tv GROUP BY i + coalesce(p.a, q.a) LIMIT 1) FROM t p FULL JOIN u q USING (a)",
            "42803 column \"tv.i\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
        (
            "SELECT DISTINCT c IN (SELECT a FROM (SELECT a::int8 AS a FROM u) s RIGHT JOIN (SELECT a + 0 AS a FROM t) w USING (a)) FROM t ORDER BY c IN (SELECT w.a FROM (SELECT a::int8 AS a FROM u) s RIGHT JOIN (SELECT a + 0 AS a FROM t) w USING (a))",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT DISTINCT (SELECT a FROM (SELECT a::int8 AS a FROM u) s RIGHT JOIN t USING (a) ORDER BY t.a LIMIT 1) FROM u ORDER BY (SELECT a FROM (SELECT a::int8 AS a FROM u) s RIGHT JOIN t USING (a) ORDER BY a LIMIT 1)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        // A conversion made over a query's output is no cast that was written in it; over
        // the rows of a VALUES it is one.
        (
            "SELECT DISTINCT n IN (SELECT a + 1 AS x FROM u) FROM tv ORDER BY n IN (SELECT (a + 1)::numeric AS x FROM u)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT DISTINCT n IN (VALUES (1), (2)) FROM tv ORDER BY n IN (VALUES (1::numeric), (2))",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT DISTINCT n IN (VALUES (a), (n)) FROM t, tv ORDER BY n IN (VALUES (a::numeric), (n))",
            "",
        ),
        (
            "SELECT DISTINCT (SELECT a FROM u UNION SELECT c FROM t LIMIT 1) FROM tv ORDER BY (SELECT a::int8 AS a FROM u UNION SELECT c FROM t LIMIT 1)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT DISTINCT tx IN (SELECT v::varchar(2) AS x FROM tv i) FROM tv ORDER BY tx IN (SELECT \"varchar\"(v, 6, true) AS x FROM tv i)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT DISTINCT tx IN (VALUES (b::varchar(3))) FROM t, tv ORDER BY tx IN (VALUES (\"varchar\"(\"varchar\"(b), 7, true)))",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        // To a VALUES list an outer query's column is a constant of a list.
        (
            "SELECT DISTINCT i IN (VALUES (CASE WHEN i IN (a, 1) THEN 1 END)) FROM t, tv ORDER BY i IN (VALUES (CASE WHEN i = ANY (ARRAY[a, 1]) THEN 1 END))",
            "",
        ),
        (
            "SELECT DISTINCT i IN (VALUES (CASE WHEN i IN (a, 1) THEN 1 END)) FROM t, tv ORDER BY i IN (VALUES (CASE WHEN i = a OR i = 1 THEN 1 END))",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        // A cast written as a call to the value's own type is the value; `::` drops its typmod.
        ("SELECT DISTINCT v FROM tv ORDER BY \"varchar\"(v)", ""),
        (
            "SELECT DISTINCT \"varchar\"(v) FROM tv ORDER BY v::varchar",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        (
            "SELECT DISTINCT n::numeric FROM tv ORDER BY \"numeric\"(n)",
            "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ),
        // An array value's cast to a typmod holds no cast of the array alone (rework 2,
        // R4): the key is not in the item.
        (
            "SELECT ARRAY[v]::text[]::varchar(3)[] FROM tv GROUP BY ARRAY[v]::text[]::varchar[], i",
            "42803 column \"tv.v\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
        (
            "SELECT ARRAY[v]::text[]::varchar(3)[] FROM tv GROUP BY ARRAY[v]::text[], i",
            "",
        ),
        // The one constant of a list is compared as it is, in a LIMIT that has a column of
        // its own; with an outer query's it is an array of one type.
        (
            "SELECT 1 FROM tv LIMIT CASE WHEN '1.5' IN (n, 1) THEN 1 END",
            "22P02 invalid input syntax for type integer: \"1.5\"",
        ),
        (
            "SELECT (SELECT 1 UNION SELECT 2 LIMIT CASE WHEN '1.5' IN (n, 1) THEN 1 END) FROM tv",
            "",
        ),
        (
            "SELECT 1 FROM tv LIMIT (SELECT 1 UNION SELECT 2 LIMIT CASE WHEN '1.5' IN (n, 1) THEN 1 END)",
            "42P10 argument of LIMIT must not contain variables",
        ),
    ] {
        let expected = match expected {
            "t.a" => {
                "42803 column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function"
            }
            other => other,
        };
        let found = match support::bind(&c, "postgres", DEFAULT_PATH, sql) {
            Ok(_) => String::new(),
            Err(error) => {
                let (code, message, _, _) = support::parts(&error);
                format!("{code} {message}")
            }
        };
        assert_eq!(found, expected, "{sql}");
    }
    // Pairs asked both ways round, whether they are one (rework 1; 17.11:
    // `~/.cache/nv3-review/C-2u-impl/set/rows.in`, `out/rows.pg.gz`).
    let mut pairs: Vec<(String, String, &str, bool)> = Vec::new();
    // The LIMIT and OFFSET of a set operation have no column of their own: an outer
    // query's is a constant of a list there, as in a VALUES list (R1).
    for clause in ["LIMIT", "OFFSET"] {
        let count = |condition: &str| {
            format!("(SELECT 1 UNION SELECT 2 {clause} CASE WHEN {condition} THEN 1 ELSE 2 END)")
        };
        for (list, other, one) in [
            ("t.a IN (t.c, 1)", "t.a = ANY (ARRAY[t.c, 1])", true),
            ("t.a IN (t.c, 1)", "t.a = t.c OR t.a = 1", false),
            ("t.a NOT IN (t.c, 1)", "t.a <> ALL (ARRAY[t.c, 1])", true),
            ("t.a NOT IN (t.c, 1)", "t.a <> t.c AND t.a <> 1", false),
        ] {
            pairs.push((count(list), count(other), "t", one));
        }
    }
    for (a, b, one) in [
        // A cast of a NULL that has a typmod to another is a node over it; an interval's
        // NULL has a typmod from its input alone (R2).
        ("NULL::varchar(3)::varchar(4)", "NULL::varchar(4)", false),
        (
            "NULL::numeric(3,1)::numeric(5,2)",
            "NULL::numeric(5,2)",
            false,
        ),
        ("NULL::interval(1)::interval(3)", "NULL::interval(3)", false),
        (
            "NULL::timestamp(1)::timestamp(3)",
            "NULL::timestamp(3)",
            false,
        ),
        (
            "ARRAY[v, NULL::varchar(2)::varchar(3)]",
            "ARRAY[v, NULL]::varchar(3)[]",
            false,
        ),
        ("NULL::varchar::varchar(3)", "NULL::varchar(3)", true),
        ("NULL::interval::interval(3)", "NULL::interval(3)", false),
        ("NULL::interval(3)::interval", "NULL::interval", true),
        (
            "NULL::varchar(2)::varchar(3)",
            "\"varchar\"(NULL::varchar(2), 7, true)",
            true,
        ),
        ("NULL::varchar(3)::varchar", "NULL::varchar", false),
        // An array value cast to another element type with a typmod is one node, whose
        // elements are converted and cut; in two steps it is two. A scalar's I/O
        // conversion to an array is two either way (rework 2, R4 and R5; 17.11:
        // `~/.cache/nv3-review/C-2u-impl/set/r5.in`, `out/r5.pg.gz`).
        (
            "NULL::int4[]::varchar(3)[]",
            "NULL::int4[]::varchar[]::varchar(3)[]",
            false,
        ),
        (
            "'{1}'::int4[]::numeric(5,2)[]",
            "'{1}'::int4[]::numeric[]::numeric(5,2)[]",
            false,
        ),
        (
            "(SELECT ARRAY[i])::numeric(5,2)[]",
            "(SELECT ARRAY[i])::numeric[]::numeric(5,2)[]",
            false,
        ),
        (
            "ARRAY[i]::text[]::varchar(3)[]",
            "ARRAY[i]::text[]::varchar(4)[]",
            false,
        ),
        ("v::varchar(3)[]", "v::varchar[]::varchar(3)[]", true),
        // One conversion of a VALUES' cell beside two.
        ("v IN (VALUES (v::text))", "v IN (VALUES (v))", false),
    ] {
        pairs.push((a.to_owned(), b.to_owned(), "tv", one));
    }
    for (a, b, from, one) in &pairs {
        for (a, b) in [(a, b), (b, a)] {
            let sql = format!("SELECT DISTINCT {a} FROM {from} ORDER BY {b}");
            let found = support::bind(&c, "postgres", DEFAULT_PATH, &sql)
                .map_err(|error| support::parts(&error).0);
            let expected = if *one { None } else { Some("42P10".to_owned()) };
            assert_eq!(found.err(), expected, "{sql}");
        }
    }
    // Two long lists that differ at their end are told apart by their length first: at
    // every element of the one the other's would be compared again, 200 million pairs of
    // nodes (D-9). No clock: with that this row does not end in the time of the others.
    let columns = "a, c, ".repeat(10_000);
    let sql = format!(
        "SELECT abs(a) IN ({columns}1) FROM t GROUP BY abs(a), a, c, abs(a) IN ({columns}2)"
    );
    assert!(support::bind(&c, "postgres", DEFAULT_PATH, &sql).is_ok());
}

/// The tree of an expression in short, for `t_operand_reads`: `it` is a later use of an
/// operand, conversions are left out.
fn shape(expr: &nucleus_sql::Expr) -> String {
    use nucleus_sql::Head;
    let args = || expr.args.iter().map(shape).collect::<Vec<_>>().join(", ");
    match &expr.head {
        Head::Column { name, .. } => name.clone(),
        Head::Const { text: Some(text) } => text.clone(),
        Head::Const { text: None } => "NULL".to_owned(),
        Head::Operand => "it".to_owned(),
        Head::Func(call) => format!("{}({})", call.function.name, args()),
        Head::Op(op) => format!(
            "({} {} {})",
            shape(&expr.args[0]),
            op.operator,
            shape(&expr.args[1])
        ),
        Head::Quantified { quantifier, op } => {
            let word = format!("{quantifier:?}").to_uppercase();
            let right = expr.args.get(1).map_or("SELECT".to_owned(), shape);
            format!("({} {} {word} {right})", shape(&expr.args[0]), op.operator)
        }
        Head::Array => format!("[{}]", args()),
        Head::And => format!("AND({})", args()),
        Head::Or => format!("OR({})", args()),
        Head::Not => format!("NOT {}", args()),
        Head::IsDistinctFrom { .. } => format!("DISTINCT({})", args()),
        Head::Exists => "EXISTS".to_owned(),
        Head::Case { .. } => format!("CASE({})", args()),
        Head::Cast(_) => args(),
        other => panic!("{other:?}"),
    }
}

/// `t_operand_reads` (card C-2u, D-8; QUEUE row C-2m-F3): what an executor reads off the
/// bound tree is how often 17.11 evaluates each part. A node evaluates its arguments
/// once, AND and OR stop at the first that decides, and `it` is the operand evaluated
/// again, but under a CASE, where it is its value. The number is 17.11's count for a
/// volatile operand no comparison decides on (`~/.cache/nv3-review/C-2u-probes/out/eval.out`).
#[test]
fn t_operand_reads() {
    let c = MemCatalog::new();
    let bind = |sql: &str| {
        support::bind(&c, "postgres", DEFAULT_PATH, sql)
            .unwrap_or_else(|error| panic!("{sql}: {:?}", support::parts(&error)))
    };
    for (expression, tree, evaluated) in [
        ("abs(a) IN (1, 2, 3)", "(abs(a) = ANY [1, 2, 3])", 1),
        (
            "abs(a) = ANY (ARRAY[1, 2, 3])",
            "(abs(a) = ANY [1, 2, 3])",
            1,
        ),
        ("abs(a) NOT IN (1, 2, 3)", "(abs(a) <> ALL [1, 2, 3])", 1),
        ("NOT abs(a) IN (1, 2, 3)", "NOT (abs(a) = ANY [1, 2, 3])", 1),
        (
            "abs(a) = 1 OR abs(a) = 2 OR abs(a) = 3",
            "OR((abs(a) = 1), (abs(a) = 2), (abs(a) = 3))",
            3,
        ),
        (
            "abs(a) IN (a, c, 3)",
            "OR(OR((abs(a) = a), (it = c)), (it = 3))",
            3,
        ),
        (
            "abs(a) IN (a, 1, 2, c)",
            "OR(OR((abs(a) = ANY [1, 2]), (it = a)), (it = c))",
            3,
        ),
        (
            "abs(a) NOT IN (a, 1, 2, c)",
            "AND(AND((abs(a) <> ALL [1, 2]), (it <> a)), (it <> c))",
            3,
        ),
        ("abs(a) IN (1)", "(abs(a) = 1)", 1),
        ("abs(a) BETWEEN 1 AND 2", "AND((abs(a) >= 1), (it <= 2))", 2),
        (
            "abs(a) NOT BETWEEN 1 AND 2",
            "OR((abs(a) < 1), (it > 2))",
            2,
        ),
        (
            "CASE abs(a) WHEN 1 THEN 1 WHEN 2 THEN 2 WHEN 3 THEN 3 END",
            "CASE(abs(a), (it = 1), 1, (it = 2), 2, (it = 3), 3, NULL)",
            1,
        ),
        (
            "CASE WHEN abs(a) = 1 THEN 1 WHEN abs(a) = 2 THEN 2 WHEN abs(a) = 3 THEN 3 END",
            "CASE((abs(a) = 1), 1, (abs(a) = 2), 2, (abs(a) = 3), 3, NULL)",
            3,
        ),
        (
            "abs(a) IS NOT DISTINCT FROM 1",
            "NOT DISTINCT(abs(a), 1)",
            1,
        ),
        (
            "abs(a) NOT IN (SELECT a FROM u)",
            "NOT (abs(a) = ANY SELECT)",
            1,
        ),
        ("NOT EXISTS (SELECT 1 FROM u)", "NOT EXISTS", 0),
        // A CASE's operand that is a leaf is its value too.
        ("CASE a WHEN 1 THEN 1 END", "CASE(a, (it = 1), 1, NULL)", 0),
        // AND and OR written are one node; a BETWEEN's and a list's are none of them.
        (
            "a = 1 AND c = 2 AND a = 3",
            "AND((a = 1), (c = 2), (a = 3))",
            0,
        ),
        (
            "(a = 1 AND c = 2) AND a = 3",
            "AND((a = 1), (c = 2), (a = 3))",
            0,
        ),
        (
            "a = 1 AND (c = 2 AND a = 3)",
            "AND((a = 1), AND((c = 2), (a = 3)))",
            0,
        ),
        (
            "a BETWEEN 1 AND 2 AND c = 3",
            "AND(AND((a >= 1), (a <= 2)), (c = 3))",
            0,
        ),
        (
            "a BETWEEN 1 AND 2 AND c = 3 AND c = 4",
            "AND(AND((a >= 1), (a <= 2)), (c = 3), (c = 4))",
            0,
        ),
        (
            "a IN (a, c) OR c = 3",
            "OR(OR((a = a), (a = c)), (c = 3))",
            0,
        ),
    ] {
        let s = bind(&format!("SELECT {expression} FROM t"));
        let found = shape(&one_select(&s).select_list[0].expr);
        assert_eq!(found, tree, "{expression}");
        let again = !tree.starts_with("CASE") && tree.contains("abs(a)");
        let reads = found.matches("abs(a)").count()
            + if again {
                found.matches("it ").count()
            } else {
                0
            };
        assert_eq!(reads, evaluated, "{expression}: evaluated on 17.11");
    }
    // In the LIMIT of a set operation an outer query's column is a constant of the list,
    // and the operand is evaluated once (rework 1, R1).
    let s = bind(
        "SELECT (SELECT 1 UNION SELECT 2 LIMIT CASE WHEN abs(t.a) IN (t.c, 1) THEN 1 END) FROM t",
    );
    let count = &one_select(&s).select_list[0].expr.subqueries[0].query;
    let limit = count.limit.as_ref().unwrap();
    assert_eq!(shape(limit), "CASE((abs(a) = ANY [c, 1]), 1, NULL)");
    // The record of a CASE whose operand holds a subquery is the comparison's, a USING
    // join's columns among them (card C-2m, D-8).
    let operand = "(SELECT count(*) FROM t JOIN u USING (a))";
    let record = |sql: String| {
        let mut record = bind(&sql).privileges;
        record.functions.sort_by_key(|function| function.id.0);
        record
    };
    let case = record(format!("SELECT CASE {operand} WHEN 1 THEN 2 END FROM tv"));
    assert_eq!(
        case,
        record(format!("SELECT CASE WHEN {operand} = 1 THEN 2 END FROM tv"))
    );
    assert_eq!(case.relations.len(), 3);
}

/// What an expression reads, as PG17's `flatten_join_alias_vars` leaves it: a column of a
/// relation, or a node, by a name that is the same for the same expression, over what its
/// arguments read.
#[derive(Clone)]
enum Reads {
    Column(&'static str),
    Node(String, Vec<Reads>),
}

impl Reads {
    fn name(&self) -> &str {
        match self {
            Reads::Column(name) => name,
            Reads::Node(name, _) => name,
        }
    }
}

/// PG17's rule (`check_ungrouped_columns_walker`): the first column of `reads` that no key
/// groups. `inside` a subquery a key that is no column groups nothing.
fn first_ungrouped(reads: &Reads, key: &Reads, inside: bool) -> Option<&'static str> {
    match reads {
        Reads::Column(column) => (key.name() != *column).then_some(*column),
        Reads::Node(name, _) if !inside && key.name() == name => None,
        Reads::Node(_, parts) => parts
            .iter()
            .find_map(|part| first_ungrouped(part, key, inside)),
    }
}

/// `t_grouping_places` (card C-2v; QUEUE rows C-2k-F7 and C-2k-F4): what a grouped query
/// accepts and which column it names, for every way to name a column, every place that can
/// stand in, every kind of GROUP BY key and every kind of join. The expected answer is
/// PG17's rule, above, which 17.11 was asked on every statement here
/// (`~/.cache/nv3-review/C-2v-draft/probes/`, `tg`).
#[test]
fn t_grouping_places() {
    let c = MemCatalog::new();
    let node = |name: &str, parts: &[&Reads]| {
        Reads::Node(name.to_owned(), parts.iter().copied().cloned().collect())
    };
    let [t, u, v] = ["t.a", "u.a", "v.a"].map(Reads::Column);
    let both = node("t|u", &[&t, &u]);
    let wide = node("t::int8", &[&t]);
    let wide_both = node("t::int8|u", &[&wide, &u]);
    let all = node("t|u|v", &[&both, &v]);
    // The FROM clause, and each way to write something with what it reads.
    let plain = |merged: &Reads| {
        vec![
            ("a", merged.clone()),
            ("t.a", t.clone()),
            ("u.a", u.clone()),
            ("COALESCE(t.a, u.a)", both.clone()),
        ]
    };
    let converted = |merged: &Reads| {
        vec![
            ("a", merged.clone()),
            ("t.a", t.clone()),
            ("u.a", u.clone()),
            ("t.a::int8", wide.clone()),
            ("COALESCE(t.a::int8, u.a)", wide_both.clone()),
        ]
    };
    let chain = |merged: &Reads| {
        vec![
            ("a", merged.clone()),
            ("v.a", v.clone()),
            ("COALESCE(t.a, u.a)", both.clone()),
            ("COALESCE(COALESCE(t.a, u.a), v.a)", all.clone()),
        ]
    };
    let wider = "(SELECT a::int8 AS a FROM u) u USING (a)";
    let shapes = [
        ("t JOIN u USING (a)".to_owned(), plain(&t)),
        ("t LEFT JOIN u USING (a)".to_owned(), plain(&t)),
        ("t RIGHT JOIN u USING (a)".to_owned(), plain(&u)),
        ("t FULL JOIN u USING (a)".to_owned(), plain(&both)),
        (format!("t JOIN {wider}"), converted(&u)),
        (format!("t LEFT JOIN {wider}"), converted(&wide)),
        (format!("t RIGHT JOIN {wider}"), converted(&u)),
        (format!("t FULL JOIN {wider}"), converted(&wide_both)),
        (
            "t FULL JOIN u USING (a) LEFT JOIN u v USING (a)".to_owned(),
            chain(&both),
        ),
        (
            "t FULL JOIN u USING (a) RIGHT JOIN u v USING (a)".to_owned(),
            chain(&v),
        ),
        (
            "t FULL JOIN u USING (a) FULL JOIN u v USING (a)".to_owned(),
            chain(&all),
        ),
    ];
    // Each place, and whether it is inside a subquery; `None` for an aggregate of the level.
    let places = [
        ("{}", Some(false)),
        ("CASE WHEN true THEN {} END", Some(false)),
        ("{} BETWEEN 1 AND 2", Some(false)),
        ("{} IN (SELECT 1)", Some(false)),
        ("sum({})", None),
        ("(SELECT sum({}))", None),
        ("(SELECT sum(z.i + {}) FROM tv z)", Some(true)),
        ("(SELECT {})", Some(true)),
        ("(SELECT 1 FROM tv z WHERE z.i = {})", Some(true)),
        ("(SELECT 1 FROM tv z GROUP BY {})", Some(true)),
        ("(SELECT 1 FROM tv z HAVING max(z.i) = {})", Some(true)),
        ("(SELECT 1 FROM tv z ORDER BY {})", Some(true)),
        ("(SELECT 1 LIMIT {})", Some(true)),
        ("(SELECT 1 OFFSET {})", Some(true)),
        ("(SELECT 1 FROM tv z JOIN tv y ON z.i = {})", Some(true)),
        ("(SELECT 1 FROM (SELECT {} AS q) s)", Some(true)),
        (
            "(SELECT 1 FROM tv z JOIN (SELECT {} AS q) s ON true)",
            Some(true),
        ),
        ("(SELECT 1 UNION SELECT 2 LIMIT {})", Some(true)),
        (
            "(SELECT true UNION ALL SELECT {} IS NULL LIMIT 1)",
            Some(true),
        ),
        ("EXISTS (VALUES ({}))", Some(true)),
        ("(SELECT (SELECT {}))", Some(true)),
        ("(SELECT (SELECT 1 FROM (SELECT {} AS q) s))", Some(true)),
        ("(SELECT (SELECT (SELECT {} FROM tv)))", Some(true)),
    ];
    let clauses = [
        "SELECT {e} FROM {f} GROUP BY {k}",
        "SELECT 1 FROM {f} GROUP BY {k} HAVING {e} IS NULL",
        "SELECT 1 FROM {f} GROUP BY {k} ORDER BY {e} IS NULL",
        "INSERT INTO t (c) SELECT 1 FROM {f} GROUP BY {k} HAVING {e} IS NULL",
        "SELECT 1 UNION SELECT 1 FROM {f} GROUP BY {k} HAVING {e} IS NULL",
    ];
    let mut asked = [0usize; 3];
    for (from, ways) in &shapes {
        // The ways themselves, and each under an operator.
        let mut written: Vec<(String, Reads)> = Vec::new();
        for (text, reads) in ways {
            written.push((format!("({text})"), reads.clone()));
            let sum = node(&format!("{} + 1", reads.name()), &[reads]);
            written.push((format!("({text} + 1)"), sum));
        }
        for (key, grouped) in &written {
            for (expr, reads) in &written {
                for (at, (place, inside)) in places.iter().enumerate() {
                    let expr = place.replace("{}", expr);
                    let fault = inside.and_then(|inside| {
                        first_ungrouped(reads, grouped, inside).map(|column| (column, inside))
                    });
                    let expected = match fault {
                        None => String::new(),
                        Some((column, false)) => format!(
                            "42803 column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
                        ),
                        Some((column, true)) => {
                            format!(
                                "42803 subquery uses ungrouped column \"{column}\" from outer query"
                            )
                        }
                    };
                    asked[fault.map_or(0, |(_, inside)| 1 + usize::from(inside))] += 1;
                    // Every place in the select list or another clause, by turns.
                    let clause = clauses[(asked.iter().sum::<usize>() + at) % clauses.len()];
                    let sql = clause
                        .replace("{e}", &expr)
                        .replace("{f}", from)
                        .replace("{k}", key);
                    let found = match support::bind(&c, "postgres", DEFAULT_PATH, &sql) {
                        Ok(_) => String::new(),
                        Err(error) => {
                            let (code, message, _, _) = support::parts(&error);
                            format!("{code} {message}")
                        }
                    };
                    assert_eq!(found, expected, "{sql}");
                }
            }
        }
    }
    assert_eq!(asked, [4_004, 2_512, 12_988]);
}

/// Statements and 17.11's answer to each: `binds`, `column C` and `outer C` for its two 42803
/// messages about the ungrouped column C, else the SQLSTATE and the message.
const GROUPING_ROWS: &str = r#"outer t.a | SELECT (SELECT a + 1) FROM t GROUP BY a + 1
outer t.a | SELECT b FROM t GROUP BY b, COALESCE(a, 0) HAVING EXISTS (SELECT 1 WHERE COALESCE(t.a, 0) > 0)
outer t.a | SELECT a, count(*), (SELECT 1 FROM (SELECT a) s) FROM t FULL JOIN u USING (a) GROUP BY a
outer t.a | SELECT a, count(*), (SELECT a) FROM t FULL JOIN u USING (a) GROUP BY a
binds | SELECT (SELECT a) FROM t LEFT JOIN u USING (a) GROUP BY a
outer t.a | SELECT (SELECT a) FROM t LEFT JOIN (SELECT a::int8 AS a FROM u) v USING (a) GROUP BY a
binds | SELECT a FROM t LEFT JOIN (SELECT a::int8 AS a FROM u) v USING (a) GROUP BY a
binds | SELECT (SELECT COALESCE(t.a, u.a) AS x) FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY (SELECT a AS x)
binds | SELECT (SELECT a AS x) FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY (SELECT COALESCE(t.a, u.a) AS x)
outer t.a | SELECT (SELECT 1 FROM u WHERE t.c = 1 ORDER BY t.a) FROM t GROUP BY b
outer t.a | SELECT 1 FROM t GROUP BY b HAVING EXISTS (SELECT t.a, t.c)
binds | SELECT (SELECT a GROUP BY 1) FROM t GROUP BY (SELECT a GROUP BY a)
binds | SELECT (SELECT a GROUP BY a) FROM t GROUP BY (SELECT a GROUP BY 1)
42803 aggregate functions are not allowed in OFFSET | SELECT u.a FROM u ORDER BY sum(1) OFFSET sum(1)
42P10 argument of LIMIT must not contain variables | SELECT u.a FROM u ORDER BY sum(1) LIMIT u.a
42703 column "zz" does not exist | SELECT u.a FROM u ORDER BY sum(1) LIMIT zz
42703 column "zz" does not exist | SELECT a, count(*) FROM u OFFSET (SELECT zz)
0A000 FOR UPDATE is not allowed with aggregate functions | SELECT a, count(*) FROM u FOR UPDATE OF zz
0A000 FOR UPDATE is not allowed with aggregate functions | SELECT a, count(*) FROM u FOR UPDATE
0A000 FOR UPDATE is not allowed with aggregate functions | SELECT a, count(*) FROM u FOR UPDATE OF u
column t.a | SELECT a FROM t HAVING c > 0 ORDER BY b
column t.b | SELECT 1 FROM t HAVING c > 0 ORDER BY b
column t.b | SELECT 1 FROM t GROUP BY a HAVING c > 0 ORDER BY b || 'x', a
column t.a | SELECT a, count(*) FROM t UNION SELECT zz, 1 FROM t
column t.a | SELECT a, count(*) FROM t UNION SELECT 1
column t.a | SELECT a, count(*) FROM t UNION SELECT a, count(*) FROM u ORDER BY zz
column u.a | SELECT 1, 2 UNION SELECT a, count(*) FROM u ORDER BY zz
42803 aggregate functions are not allowed in LIMIT | (SELECT a, count(*) FROM t LIMIT sum(1)) UNION SELECT 1, 1
42703 column "zz" does not exist | (SELECT a, count(*) FROM t) LIMIT zz
42703 column "zz" does not exist | (SELECT a, count(*) FROM t) ORDER BY zz
column unnamed_subquery.x | SELECT x, count(*) FROM (SELECT 1 AS x)
outer unnamed_subquery.x | SELECT (SELECT x), count(*) FROM (SELECT 1 AS x)
column unnamed_subquery.column1 | SELECT column1, count(*) FROM (VALUES (1))
column v.column1 | SELECT column1, count(*) FROM (VALUES (1)) v
column unnamed_subquery.x | SELECT x, count(*) FROM (SELECT 1 AS x) JOIN t ON true
column t.b | SELECT * FROM t JOIN u USING (a) GROUP BY a
column u.d | SELECT * FROM t FULL JOIN u USING (a) GROUP BY a, b, c
binds | SELECT * FROM t FULL JOIN u USING (a) GROUP BY a, b, c, d
column t.a | SELECT t.*, count(*) FROM t FULL JOIN u USING (a) GROUP BY a
column t.b | SELECT b FROM t GROUP BY a
42703 column "zz" does not exist | SELECT DISTINCT a FROM t GROUP BY b ORDER BY zz
42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list | SELECT DISTINCT a FROM t GROUP BY b ORDER BY c
column t.a | SELECT DISTINCT a, count(*) FROM t ORDER BY a
column t.a | INSERT INTO u (a) SELECT a FROM t GROUP BY b
column t.b | INSERT INTO u (a) SELECT b FROM t GROUP BY a
column t.a | INSERT INTO u (a) SELECT a::text FROM t GROUP BY b
column t.a | INSERT INTO u (a, d) SELECT a, count(*) FROM t
column t.a | INSERT INTO u (a) SELECT a FROM t GROUP BY a + 1 RETURNING zz
binds | SELECT (SELECT sum(t.a)) FROM t GROUP BY b
outer t.a | SELECT (SELECT sum(t.a + u.a) FROM u) FROM t GROUP BY b
outer t.a | SELECT (SELECT sum(t.a) + t.a) FROM t GROUP BY b
binds | SELECT (SELECT u.a FROM u GROUP BY u.a HAVING sum(t.a) > 0) FROM t GROUP BY b
binds | SELECT (SELECT u.a + t.a FROM u GROUP BY u.a + t.a) FROM t
binds | SELECT (SELECT u.a + t.a FROM u GROUP BY u.a + t.a) FROM t GROUP BY t.a
column x.a | SELECT (SELECT x.a + COALESCE(t.a, u.a) FROM u x GROUP BY x.a + a) FROM t FULL JOIN u USING (a)
binds | SELECT (SELECT x.b FROM t x GROUP BY (SELECT a), x.b) FROM t FULL JOIN u USING (a)
binds | SELECT (SELECT (SELECT COALESCE(t.a, u.a) AS q) FROM tv x GROUP BY (SELECT a AS q), x.i + 1) FROM t FULL JOIN u USING (a)
column x.i | SELECT (SELECT x.i + (SELECT COALESCE(t.a, u.a) AS q) FROM tv x GROUP BY x.i + (SELECT a AS q)) FROM t FULL JOIN u USING (a)
binds | SELECT (SELECT x.i + (SELECT a AS q) FROM tv x GROUP BY x.i + (SELECT a AS q)) FROM t FULL JOIN u USING (a)
column t.a | SELECT a BETWEEN 1 AND 2 FROM t GROUP BY a >= 1
outer t.a | SELECT (SELECT abs(a) BETWEEN 1 AND 2) FROM t GROUP BY abs(a)
column t.c | SELECT CASE a WHEN 1 THEN c END FROM t GROUP BY a
outer t.c | SELECT CASE (SELECT c) WHEN 1 THEN a END FROM t GROUP BY a
binds | SELECT a FROM t GROUP BY a::int4
column t.a | SELECT a::int8, a FROM t GROUP BY a::int8
binds | SELECT $1 + a FROM t GROUP BY $1 + a
column t.a | SELECT $1 + a FROM t GROUP BY $2 + a
binds | SELECT a + 1, count(*) FROM t GROUP BY 1 ORDER BY a + 1
column t.a | SELECT a + 1, count(*) FROM t GROUP BY 1 ORDER BY a
outer t.c | SELECT 1 FROM t GROUP BY a ORDER BY (SELECT c), b
binds | SELECT a IN (SELECT z.a FROM u z) FROM t GROUP BY a IN (SELECT z.a FROM u z)
outer t.a | SELECT (SELECT 1 FROM u x JOIN u y ON x.a = t.a WHERE t.c = 1) FROM t GROUP BY b
outer t.c | SELECT (SELECT 1 FROM (SELECT t.a) q JOIN u y ON y.a = t.c) FROM t GROUP BY b
outer t.a | SELECT (SELECT 1 FROM u x WHERE t.a = 1 HAVING t.c = 1) FROM t GROUP BY b
outer t.a | SELECT (SELECT 1 FROM u x OFFSET t.a LIMIT t.c) FROM t GROUP BY b
outer t.c | SELECT (SELECT 1 FROM u x LIMIT t.a OFFSET t.c) FROM t GROUP BY b
outer t.a | SELECT (SELECT 1 GROUP BY t.a HAVING t.c = 1) FROM t GROUP BY b
outer t.c | SELECT (SELECT 1 WHERE t.a = 1 GROUP BY t.c) FROM t GROUP BY b
outer t.c | SELECT (SELECT t.a UNION SELECT 1 LIMIT t.c) FROM t GROUP BY b
outer t.c | SELECT (SELECT 1 UNION (SELECT t.a UNION SELECT 2 LIMIT t.c)) FROM t GROUP BY b
outer t.c | SELECT EXISTS (VALUES (t.a), (2) ORDER BY t.c) FROM t GROUP BY b
outer t.c | SELECT EXISTS (VALUES (t.a), (2) LIMIT t.c) FROM t GROUP BY b
column t.c | SELECT c IN (SELECT t.a) FROM t GROUP BY b
column t.a | SELECT CASE WHEN true THEN 1 ELSE a END FROM t GROUP BY b
binds | SELECT a FROM t t1 FULL JOIN t t2 USING (a, c) GROUP BY a
column t1.c | SELECT c FROM t t1 FULL JOIN t t2 USING (a, c) GROUP BY a
binds | SELECT a, c FROM t t1 FULL JOIN t t2 USING (a, c) GROUP BY c, a
binds | SELECT a FROM t t1 FULL JOIN t t2 USING (c, a) FULL JOIN t t3 USING (a, c) GROUP BY COALESCE(COALESCE(t1.a, t2.a), t3.a)
binds | SELECT a FROM t NATURAL FULL JOIN u GROUP BY t.a, u.a
column u.a | SELECT a FROM t NATURAL FULL JOIN u GROUP BY t.a
binds | SELECT a FROM t x FULL JOIN (t y FULL JOIN u z USING (a)) USING (a) GROUP BY COALESCE(x.a, COALESCE(y.a, z.a))
column x.a | SELECT a FROM t x FULL JOIN (t y FULL JOIN u z USING (a)) USING (a) GROUP BY COALESCE(COALESCE(x.a, y.a), z.a)
outer t.a | SELECT (SELECT (SELECT (SELECT t.a + 1))) FROM t GROUP BY a + 1
binds | SELECT (SELECT (SELECT (SELECT t.a))) FROM t GROUP BY a
outer x.c | SELECT (SELECT 1 FROM t x GROUP BY x.a HAVING (SELECT x.c + t.c) > 0) FROM t GROUP BY b
outer t.c | SELECT (SELECT 1 FROM t x GROUP BY x.a HAVING (SELECT t.c + x.a) > 0) FROM t GROUP BY b
binds | SELECT count(*) FROM t WHERE a = 1 HAVING true
column t.a | SELECT a FROM t HAVING true
binds | SELECT a, count(DISTINCT c) FROM t GROUP BY a
column t.a | SELECT 1 FROM (SELECT a, count(*) FROM t) q
column t.c | SELECT a, sum(c) + c FROM t GROUP BY a
binds | SELECT sum(a), (SELECT sum(t.a) + sum(u.a) FROM u) FROM t
column u.a | SELECT (SELECT u.a FROM u GROUP BY t.a) FROM t
binds | SELECT 1 FROM u GROUP BY EXISTS (SELECT 1 FROM t WHERE t.a = u.a) HAVING EXISTS (SELECT 1 FROM t WHERE t.a = u.a)
42P08 inconsistent types deduced for parameter $1 | SELECT $1, $1, a FROM t UNION SELECT 1, 'x'::text, true
42703 column "zz" does not exist | SELECT $1, a, 'z' FROM t UNION SELECT 1, 'x'::text, zz FROM u
42804 UNION types integer and boolean cannot be matched | SELECT 1, a, $1 FROM t UNION SELECT true, 'x'::text, 1
42P08 inconsistent types deduced for parameter $1 | (VALUES ('x', true, 'x')) UNION SELECT $1, $1, a FROM t
42P08 inconsistent types deduced for parameter $1 | SELECT $1, $1 + 1 FROM t UNION SELECT 1.5, b FROM t
42P08 inconsistent types deduced for parameter $1 | SELECT $1, (SELECT $1) FROM t INTERSECT SELECT a, 1 FROM t
42P08 inconsistent types deduced for parameter $1 | SELECT $1, b FROM t EXCEPT SELECT $1, a + $1 FROM t
22P02 invalid input syntax for type integer: "x" | SELECT 'x', a FROM t UNION (VALUES (1, 'x'))
22P02 invalid input syntax for type integer: "x" | SELECT 'x', b FROM t UNION SELECT 1, a + $1 FROM t
22P02 invalid input syntax for type integer: "y" | SELECT a, 'x' FROM t UNION SELECT 'y', 1 FROM t
22P02 invalid input syntax for type integer: "z" | SELECT 1, 'x' UNION SELECT 2, 'y' UNION SELECT 'z', 1
column t.a | SELECT a, count(*) FROM t UNION SELECT 'x', 1 FROM u
column t.c | SELECT a, c, count(*) FROM t GROUP BY a UNION SELECT 1, 1
column u.a | SELECT a, 1 FROM t UNION SELECT a, count(*) FROM u ORDER BY zz
outer t.b | SELECT count(*), (SELECT 1 FROM (SELECT t.b) s) FROM t
outer t.b | SELECT count(*), (SELECT 1 FROM u JOIN (SELECT t.b) s ON true) FROM t
outer t.b | SELECT count(*), (SELECT 1 FROM (VALUES (t.b)) s) FROM t
outer t.b | SELECT count(*), (SELECT 1 FROM u UNION SELECT 1 FROM (SELECT t.b) s) FROM t
outer t.b | SELECT count(*), (SELECT 1 FROM ((SELECT 1 FROM (SELECT t.b) s) LIMIT 1) r) FROM t
outer t.b | SELECT count(*), (SELECT 1 FROM (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM (SELECT t.b) s)) r) FROM t
outer t.b | SELECT count(*) FROM t HAVING EXISTS (SELECT 1 FROM (SELECT t.b) s)
outer t.b | SELECT count(*) FROM t ORDER BY (SELECT 1 FROM (SELECT t.b) s)
outer t.a | SELECT (SELECT 1 FROM (VALUES (sum(t.a) + t.a)) s) FROM t
outer t.b | SELECT (SELECT t.b FROM u WHERE EXISTS (SELECT count(t.a) WHERE t.c = 1)) FROM t
outer t.a | SELECT 1 FROM t FULL JOIN u USING (a) GROUP BY a HAVING a IS NULL AND (SELECT a) = 1
outer t.a | SELECT 1 FROM t FULL JOIN u USING (a) GROUP BY a HAVING (SELECT a) = 1 AND a IS NULL
binds | SELECT (SELECT a), a + 0 FROM t FULL JOIN u USING (a) GROUP BY a, t.a, u.a
binds | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY COALESCE(t.a, u.a) HAVING a IS NULL
binds | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY COALESCE(t.a, u.a) HAVING COALESCE(t.a, u.a) IS NULL
outer t.a | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY COALESCE(t.a, u.a) HAVING (SELECT a) IS NULL
binds | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY a HAVING a IS NULL
binds | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY a HAVING COALESCE(t.a, u.a) IS NULL
outer t.a | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY a HAVING (SELECT a) IS NULL
column u.a | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY t.a HAVING a IS NULL
column u.a | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY t.a HAVING COALESCE(t.a, u.a) IS NULL
outer u.a | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY t.a HAVING (SELECT a) IS NULL
binds | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY t.a, u.a HAVING a IS NULL
binds | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY t.a, u.a HAVING COALESCE(t.a, u.a) IS NULL
binds | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) LEFT JOIN u u4 USING (a) GROUP BY t.a, u.a HAVING (SELECT a) IS NULL
outer t.a | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a HAVING a IS NULL AND (SELECT a) = 1
binds | SELECT 1 FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a HAVING (SELECT 1) = 1 AND a IS NULL AND a = 1"#;

/// PG17 numbers a subquery's ORDER BY and GROUP BY keys as they were written, an output column
/// or a key of their own, and only then reads a merged column as its expression: two writings
/// that read the same are one GROUP BY expression where the numbers are the same too. In the
/// last row the second of two keys is meant that differ inside their subqueries alone.
const GROUPING_NUMBERS: &str = "\
outer x.a | SELECT (SELECT a AS k ORDER BY a) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT a AS k ORDER BY COALESCE(x.a, y.a))
outer x.a | SELECT (SELECT a AS k ORDER BY COALESCE(x.a, y.a)) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT a AS k ORDER BY a)
binds | SELECT (SELECT a AS k ORDER BY COALESCE(x.a, y.a)) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT COALESCE(x.a, y.a) AS k ORDER BY a)
binds | SELECT (SELECT a AS k ORDER BY a) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT COALESCE(x.a, y.a) AS k ORDER BY COALESCE(x.a, y.a))
outer x.a | SELECT (SELECT a AS k ORDER BY a) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT COALESCE(x.a, y.a) AS k ORDER BY a)
outer x.a | SELECT (SELECT 1 AS k ORDER BY a, COALESCE(x.a, y.a)) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT 1 AS k ORDER BY a, a)
binds | SELECT (SELECT 1 AS k ORDER BY a, COALESCE(x.a, y.a)) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT 1 AS k ORDER BY COALESCE(x.a, y.a), a)
outer x.a | SELECT (SELECT 1 AS k GROUP BY a, COALESCE(x.a, y.a)) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT 1 AS k GROUP BY COALESCE(x.a, y.a))
outer x.a | SELECT (SELECT a AS k GROUP BY COALESCE(x.a, y.a), a) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT a AS k GROUP BY a, COALESCE(x.a, y.a))
outer x.a | SELECT (SELECT (SELECT a) AS k ORDER BY (SELECT a)) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT (SELECT a) AS k ORDER BY (SELECT COALESCE(x.a, y.a)))
outer x.a | SELECT (SELECT (SELECT a) AS k ORDER BY (SELECT a)) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT (SELECT COALESCE(x.a, y.a)) AS k ORDER BY (SELECT COALESCE(x.a, y.a)))
outer x.a | SELECT (SELECT a AS k ORDER BY a) FROM t x LEFT JOIN (SELECT a::int8 AS a FROM u) y USING (a) GROUP BY (SELECT a AS k ORDER BY x.a::int8)
binds | SELECT (SELECT a AS k ORDER BY x.a::int8) FROM t x LEFT JOIN (SELECT a::int8 AS a FROM u) y USING (a) GROUP BY (SELECT x.a::int8 AS k ORDER BY a)
outer x.a | SELECT (SELECT (SELECT 1 ORDER BY a, COALESCE(x.a, y.a)) AS k) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT (SELECT 1 ORDER BY a, a) AS k)
outer x.a | SELECT (SELECT 1 AS k GROUP BY 1, COALESCE(x.a, y.a) ORDER BY a) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT 1 AS k GROUP BY 1, a ORDER BY a)
binds | SELECT (SELECT 1 AS k GROUP BY 1, a ORDER BY COALESCE(x.a, y.a)) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT 1 AS k GROUP BY 1, COALESCE(x.a, y.a) ORDER BY a)
outer x.a | SELECT (SELECT 1 AS k GROUP BY a, COALESCE(x.a, y.a) ORDER BY COALESCE(x.a, y.a), a) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT 1 AS k GROUP BY a, COALESCE(x.a, y.a) ORDER BY a, COALESCE(x.a, y.a))
binds | SELECT (SELECT 1 AS k GROUP BY COALESCE(x.a, y.a), a ORDER BY COALESCE(x.a, y.a), 1, COALESCE(x.a, y.a), a) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT 1 AS k GROUP BY a, COALESCE(x.a, y.a) ORDER BY a, 1, COALESCE(x.a, y.a))
outer x.a | SELECT (SELECT 1 AS k ORDER BY (SELECT a AS z), (SELECT COALESCE(x.a, y.a) AS z)) FROM t x FULL JOIN u y USING (a) GROUP BY (SELECT 1 AS k ORDER BY (SELECT a AS z), (SELECT a AS z))
binds | SELECT (SELECT c + 1) FROM t GROUP BY (SELECT c + 0), (SELECT c + 1)";

/// One row, `answer | statement`, bound; which kind of answer it has.
fn grouping_row(c: &MemCatalog, row: &str) -> usize {
    let (answer, sql) = row.split_once(" | ").expect(row);
    let (kind, expected) = match answer.split_once(' ') {
        None => (0, answer.to_owned()),
        Some(("column", column)) => (
            1,
            format!(
                "42803 column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
            ),
        ),
        Some(("outer", column)) => (
            2,
            format!("42803 subquery uses ungrouped column \"{column}\" from outer query"),
        ),
        Some(_) => (3, answer.to_owned()),
    };
    let found = match support::bind(c, "postgres", DEFAULT_PATH, sql) {
        Ok(_) => "binds".to_owned(),
        Err(error) => {
            let (code, message, _, _) = support::parts(&error);
            format!("{code} {message}")
        }
    };
    assert_eq!(found, expected, "{sql}");
    kind
}

/// `t_grouping_rows` (card C-2v; QUEUE rows C-2k-F7, C-2k-F4, C-2l-F1 and C-2s-F3): the
/// grouping check's order among the other faults of a query, a subquery's clauses in order,
/// merged columns inside subqueries, a relation without a name, and the columns of a set
/// operation one after the other.
#[test]
fn t_grouping_rows() {
    let c = MemCatalog::new();
    let mut asked = [0usize; 4];
    for row in GROUPING_ROWS.lines() {
        asked[grouping_row(&c, row)] += 1;
    }
    assert_eq!(asked, [37, 42, 43, 23]);
    let mut asked = [0usize; 4];
    for row in GROUPING_NUMBERS.lines() {
        asked[grouping_row(&c, row)] += 1;
    }
    assert_eq!(asked, [7, 0, 13, 0]);
    // An operand's check comes before the length of its select list, 1,665 here.
    let long = format!("SELECT a, count(*){} FROM t", ", 1".repeat(1_663));
    for sql in [format!("{long} UNION SELECT 1"), long] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, &sql).unwrap_err();
        assert_eq!(support::parts(&error).0, "42803");
    }
}

/// What a statement comes to: its output columns, or the SQLSTATE and message.
fn answer(c: &MemCatalog, sql: &str) -> String {
    match support::bind(c, "postgres", DEFAULT_PATH, sql) {
        Ok(statement) => {
            let columns: Vec<String> = support::outputs(&statement)
                .into_iter()
                .map(|(name, ty)| format!("{name} {ty}"))
                .collect();
            columns.join(", ")
        }
        Err(error) => {
            let (code, message, _, _) = support::parts(&error);
            format!("{code} {message}")
        }
    }
}

/// `t_system_columns` (card C-2x, D-1; QUEUE row C-2t-F2): a name that 17.11 takes for a
/// system column is refused, and is never an output column, an outer query's column or
/// unknown; where 17.11 takes it for another column it is that column. `N` stands for each of
/// the six names (17.11: `~/.cache/nv3-review/C-2x-draft/probes/set/nc.in`).
#[test]
fn t_system_columns() {
    let c = MemCatalog::new();
    let refused = "0A000 not supported yet: system columns";
    let twice = "42702 column reference \"N\" is ambiguous";
    for (sql, expected) in [
        ("SELECT N FROM u", refused),
        ("SELECT u.N FROM u", refused),
        ("SELECT public.u.N FROM u", refused),
        ("SELECT postgres.public.u.N FROM u", refused),
        ("SELECT x.N FROM u x", refused),
        ("SELECT 1 FROM u WHERE N IS NULL", refused),
        ("SELECT 1 FROM u HAVING count(N) = 1", refused),
        ("SELECT 1 FROM u ORDER BY N", refused),
        ("SELECT 1 FROM u LIMIT N", refused),
        // An output column of the name: GROUP BY looks for the input's first, ORDER BY last.
        ("SELECT 1 AS N FROM u GROUP BY N", refused),
        ("SELECT 1 AS N FROM u GROUP BY (N)", refused),
        ("SELECT 1 AS N FROM u ORDER BY N", "N integer"),
        ("SELECT 1 AS N FROM u ORDER BY (N)", "N integer"),
        ("SELECT 1 AS N FROM u ORDER BY N IS NULL", refused),
        ("SELECT DISTINCT 1 AS N FROM u ORDER BY N", "N integer"),
        // An outer query's column of the name is behind the relation's own.
        ("SELECT (SELECT N FROM u) FROM (SELECT 1 AS N) o", refused),
        (
            "SELECT (SELECT 1 FROM u ORDER BY N) FROM (SELECT 1 AS N) o",
            refused,
        ),
        (
            "SELECT (SELECT 1 FROM u LIMIT N) FROM (SELECT 1 AS N) o",
            refused,
        ),
        ("SELECT (SELECT N) FROM u", refused),
        ("SELECT (SELECT N FROM (SELECT 1 AS a) s) FROM u", refused),
        (
            "SELECT (SELECT N FROM (SELECT 1 AS N) s) FROM u",
            "N integer",
        ),
        // A column of the name beside a relation is one of two.
        ("SELECT N FROM t, u", twice),
        ("SELECT N FROM u, (SELECT 1 AS N) s", twice),
        ("SELECT N FROM (SELECT 1 AS N) s, u", twice),
        ("SELECT 1 AS N FROM t, u GROUP BY N", twice),
        ("SELECT s.N FROM u, (SELECT 1 AS N) s", "N integer"),
        (
            "SELECT N FROM u JOIN (SELECT 1 AS N) s ON true",
            "N integer",
        ),
        ("SELECT 1 FROM u JOIN (SELECT 1 AS N) s ON N = 1", twice),
        // A join shows no system column, its inputs by their names do.
        (
            "SELECT N FROM t JOIN u ON true",
            "42703 column \"N\" does not exist",
        ),
        ("SELECT t.N FROM t JOIN u ON true", refused),
        ("SELECT N FROM t JOIN u ON true, tv", refused),
        ("SELECT 1 FROM t JOIN u ON t.N IS NULL", refused),
        ("SELECT 1 FROM t JOIN u ON N IS NULL", twice),
        // What is no relation has none.
        ("SELECT N", "42703 column \"N\" does not exist"),
        (
            "SELECT N FROM (SELECT a FROM u) s",
            "42703 column \"N\" does not exist",
        ),
        (
            "SELECT s.N FROM (SELECT a FROM u) s",
            "42703 column s.N does not exist",
        ),
        (
            "SELECT N FROM (VALUES (1)) v",
            "42703 column \"N\" does not exist",
        ),
        ("VALUES (1) ORDER BY N", "42703 column \"N\" does not exist"),
        ("SELECT N FROM (SELECT 1 AS N) s", "N integer"),
        ("SELECT s.N FROM (SELECT 1 AS N) s GROUP BY N", "N integer"),
        (
            "SELECT N FROM (SELECT 1 AS N) s JOIN (SELECT 1 AS N) r USING (N)",
            "N integer",
        ),
        (
            "SELECT 1 FROM t JOIN u USING (N)",
            "42703 column \"N\" specified in USING clause does not exist in left table",
        ),
        // DML: the INSERT list has none, an assignment and an arbiter are refused.
        (
            "INSERT INTO u (N) VALUES (1)",
            "42703 column \"N\" of relation \"u\" does not exist",
        ),
        (
            "INSERT INTO u (a) VALUES (N)",
            "42703 column \"N\" does not exist",
        ),
        (
            "INSERT INTO u (a) SELECT N",
            "42703 column \"N\" does not exist",
        ),
        ("INSERT INTO u (d) SELECT N FROM t", refused),
        ("INSERT INTO u (a) VALUES (1) RETURNING N", refused),
        ("INSERT INTO u (a) VALUES (1) RETURNING u.N", refused),
        (
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (N) DO NOTHING",
            refused,
        ),
        (
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET N = 1",
            refused,
        ),
        (
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = N",
            refused,
        ),
        (
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = t.N",
            refused,
        ),
        (
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = excluded.N",
            "42703 column excluded.N does not exist",
        ),
        ("UPDATE u SET N = 1", refused),
        ("UPDATE u SET d = N", refused),
        ("UPDATE u SET a = 1 WHERE u.N IS NULL", refused),
        ("UPDATE u SET a = N FROM (SELECT 1 AS N) s", twice),
        ("UPDATE u SET a = s.N FROM (SELECT 1 AS N) s", ""),
        ("UPDATE u SET a = 1 RETURNING N", refused),
        ("DELETE FROM u WHERE N IS NULL", refused),
        ("DELETE FROM u USING t WHERE N IS NULL", twice),
        ("DELETE FROM u RETURNING N", refused),
        // A quoted name in capitals is another name.
        ("SELECT \"N\" FROM u", refused),
        (
            "SELECT \"CTID\" FROM u",
            "42703 column \"CTID\" does not exist",
        ),
        ("SELECT oid FROM u", "42703 column \"oid\" does not exist"),
    ] {
        for name in ["ctid", "xmin", "xmax", "cmin", "cmax", "tableoid"] {
            // `INTO` and `CTID` hold the letter too: the name stands alone.
            let put = |text: &str| {
                text.split_inclusive(|c: char| !c.is_ascii_alphabetic())
                    .map(|word| match word.strip_prefix('N') {
                        Some(end) if !end.starts_with(|c: char| c.is_ascii_alphabetic()) => {
                            format!("{name}{end}")
                        }
                        _ => word.to_owned(),
                    })
                    .collect::<String>()
            };
            let sql = put(sql);
            assert_eq!(answer(&c, &sql), put(expected), "{sql}");
        }
    }
    // The DETAIL of a column that the place cannot read: the INSERT's target seen from
    // its source, and an outer relation behind a subquery of the same name.
    for (sql, table) in [
        ("INSERT INTO u (a) VALUES (ctid)", "u"),
        ("INSERT INTO u (a) SELECT ctid", "u"),
        (
            "SELECT (SELECT x.ctid FROM (SELECT 1 AS a) x) FROM u x",
            "x",
        ),
    ] {
        let error = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap_err();
        assert_eq!(
            support::parts(&error).2,
            Some(format!(
                "There is a column named \"ctid\" in table \"{table}\", but it cannot be referenced from this part of the query."
            )),
            "{sql}"
        );
    }
}

/// `t_name_twice` (card C-2x, D-2; QUEUE row C-2o-F6): two columns of one name under one
/// qualifier are ambiguous wherever `q.a` is written, and `q.*` is both.
#[test]
fn t_name_twice() {
    let c = MemCatalog::new();
    let twice = "42702 column reference \"a\" is ambiguous";
    for source in [
        "(SELECT 1 AS a, 2 AS a) q",
        "(SELECT a, a FROM u) q",
        "(SELECT * FROM t, u) q",
        "(SELECT * FROM t JOIN u ON true) q",
        "(SELECT 1 AS a, 2 AS a UNION SELECT 3, 4) q",
        "(SELECT 3 AS b, 1 AS a, 2 AS a) q",
        "tv JOIN (SELECT 1 AS a, 2 AS a) q ON true",
        "tv, (SELECT 1 AS a, 2 AS a) q",
    ] {
        for sql in [
            "SELECT q.a FROM {F}",
            "SELECT 1 FROM {F} WHERE q.a = 1",
            "SELECT 1 FROM {F} GROUP BY q.a",
            "SELECT 1 AS a FROM {F} ORDER BY q.a",
            "SELECT 1 FROM {F} HAVING max(q.a) = 1",
            "SELECT 1 FROM {F} LIMIT q.a",
            "SELECT (SELECT q.a) FROM {F}",
            "SELECT 1 FROM {F} JOIN pt ON q.a = 1",
            "UPDATE np SET a = q.a FROM {F}",
            "DELETE FROM np USING {F} WHERE q.a = 1",
            "DELETE FROM np USING {F} RETURNING q.a",
            "INSERT INTO np SELECT q.a FROM {F}",
        ] {
            let sql = sql.replace("{F}", source);
            assert_eq!(answer(&c, &sql), twice, "{sql}");
        }
    }
    for (sql, expected) in [
        (
            "SELECT q.* FROM (SELECT 1 AS a, true AS a) q",
            "a integer, a boolean",
        ),
        (
            "SELECT q.b FROM (SELECT 1 AS a, 2 AS a, true AS b) q",
            "b boolean",
        ),
        (
            "SELECT q.a FROM (SELECT 1 AS a, true AS \"A\") q",
            "a integer",
        ),
        (
            "SELECT q.a FROM (SELECT * FROM t JOIN u USING (a)) q",
            "a integer",
        ),
        ("SELECT t.a FROM t, (SELECT 1 AS a, 2 AS a) q", "a integer"),
        (
            "SELECT q.zz FROM (SELECT 1 AS a, 2 AS a) q",
            "42703 column q.zz does not exist",
        ),
    ] {
        assert_eq!(answer(&c, sql), expected, "{sql}");
    }
}

/// `t_name_words` (card C-2x, D-3; QUEUE row C-2t-F3): the 101 words of catcode R and T are
/// no column's, relation's or alias's name, whatever columns of that name there are; quoted,
/// after a period and after AS they are names; three of them are functions that the parser
/// leaves as names.
#[test]
fn t_name_words() {
    const WORDS: &str = "all analyse analyze and any array as asc asymmetric authorization binary both case cast check collate collation column concurrently constraint create cross current_catalog current_date current_role current_schema current_time current_timestamp current_user default deferrable desc distinct do else end except false fetch for foreign freeze from full grant group having ilike in initially inner intersect into is isnull join lateral leading left like limit localtime localtimestamp natural not notnull null offset on only or order outer overlaps placing primary references returning right select session_user similar some symmetric system_user table tablesample then to trailing true union unique user using variadic verbose when where window with";
    /// The words with a call or a form of their own as an expression, which the pin reads.
    const FORMS: &str = "array case cast current_catalog current_date current_time current_timestamp current_user distinct all from into localtime localtimestamp not session_user user";
    let c = MemCatalog::new();
    let words: Vec<&str> = WORDS.split_whitespace().collect();
    assert_eq!(words.len(), 101);
    let code = |sql: &str| {
        support::bind(&c, "postgres", DEFAULT_PATH, sql)
            .map_err(|error| support::parts(&error).0)
            .err()
    };
    for word in &words {
        let function = ["current_role", "current_schema", "system_user"].contains(word);
        for written in [(*word).to_owned(), word.to_uppercase()] {
            // Where an expression may stand.
            for sql in [
                "SELECT {W} FROM (SELECT 1 AS \"{Q}\") s",
                "SELECT ({W}) FROM (SELECT 1 AS \"{Q}\") s",
                "SELECT 1 FROM (SELECT 1 AS \"{Q}\") s WHERE {W} = 1",
                "SELECT d AS \"{Q}\" FROM u GROUP BY {W}",
                "SELECT d AS \"{Q}\" FROM u ORDER BY {W}",
                "SELECT 1 AS \"{Q}\" UNION SELECT 2 ORDER BY {W}",
                "SELECT coalesce({W}, 1) FROM (SELECT 1 AS \"{Q}\") s",
                "SELECT (SELECT {W}) FROM (SELECT 1 AS \"{Q}\") s",
                "UPDATE u SET a = {W} FROM (SELECT 1 AS \"{Q}\") s",
            ] {
                let sql = sql.replace("{W}", &written).replace("{Q}", word);
                if function {
                    let refused = format!("0A000 not supported yet: {word}");
                    assert_eq!(answer(&c, &sql), refused, "{sql}");
                } else if ["true", "false", "null"].contains(word) {
                    // Constants: the last rows.
                } else if *word == "all" && sql.starts_with(&format!("SELECT {written} FROM")) {
                    // `SELECT ALL` with an empty list, on 17.11 too.
                    assert_eq!(answer(&c, &sql), "", "{sql}");
                } else if FORMS.split_whitespace().any(|form| form == *word) {
                    assert!(code(&sql).is_some(), "{sql}");
                } else if !(*word == "default" && sql.starts_with("UPDATE")) {
                    assert_eq!(code(&sql).as_deref(), Some("42601"), "{sql}");
                }
            }
            // Where only a name may.
            for sql in [
                "SELECT {W}.a FROM u AS \"{Q}\"",
                "SELECT {W}.* FROM u AS \"{Q}\"",
                "SELECT 1 FROM u AS {W}",
                "SELECT 1 FROM (SELECT 1 AS a) AS {W}",
                "SELECT 1 FROM {W}.u",
                "SELECT 1 FROM (SELECT 1 AS \"{Q}\") r JOIN (SELECT 1 AS \"{Q}\") s USING ({W})",
                "SELECT 1 FROM u AS \"{Q}\" FOR UPDATE OF {W}",
                "INSERT INTO {W} VALUES (1)",
                "INSERT INTO u ({W}) VALUES (1)",
                "UPDATE u SET {W} = 1",
                "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET {W} = 1",
            ] {
                let sql = sql.replace("{W}", &written).replace("{Q}", word);
                let found = code(&sql);
                // The parser has a form of its own for these as an expression.
                let own = found.as_deref() == Some("0A000")
                    && sql.starts_with("SELECT")
                    && sql.contains(".a FROM");
                assert!(own || found.as_deref() == Some("42601"), "{sql}: {found:?}");
            }
        }
        // Names all the same.
        for (sql, expected) in [
            ("SELECT s.W FROM (SELECT true AS W) s", "W boolean"),
            ("SELECT \"W\" FROM (SELECT true AS \"W\") s", "W boolean"),
            ("SELECT d AS W FROM u ORDER BY \"W\"", "W text"),
            ("SELECT \"W\".a FROM u AS \"W\"", "a integer"),
        ] {
            let sql = sql.replace('W', word);
            assert_eq!(answer(&c, &sql), expected.replace('W', word), "{sql}");
        }
    }
    for (sql, expected) in [
        (
            "SELECT true, false, null FROM (SELECT 1 AS \"true\", 2 AS \"false\", 3 AS \"null\") s",
            "?column? boolean, ?column? boolean, ?column? text",
        ),
        // A word of another category is a name.
        (
            "SELECT year, name, value FROM (SELECT 1 AS year, 2 AS name, 3 AS value) s",
            "year integer, name integer, value integer",
        ),
        // DEFAULT stays where the binder reads it.
        ("INSERT INTO u (a) VALUES (DEFAULT)", ""),
        ("UPDATE u SET a = DEFAULT", ""),
        (
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = DEFAULT",
            "",
        ),
        (
            "SELECT * FROM (VALUES (DEFAULT)) v",
            "42601 DEFAULT is not allowed in this context",
        ),
        // The functions that stand where a relation or an arbiter does.
        (
            "SELECT 1 FROM current_user",
            "0A000 not supported yet: set-returning functions in FROM",
        ),
        (
            "SELECT 1 FROM CURRENT_ROLE",
            "0A000 not supported yet: set-returning functions in FROM",
        ),
        // After a period the word is a relation's name.
        (
            "SELECT 1 FROM public.current_role",
            "42P01 relation \"public.current_role\" does not exist",
        ),
        (
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (current_role) DO NOTHING",
            "0A000 not supported yet: current_role",
        ),
        // Identifiers that the parser's tokens do not hold.
        (
            "SELECT U&\"x\" FROM (SELECT 1 AS u, 2 AS x) s",
            "0A000 not supported yet: Unicode-escaped identifiers",
        ),
        (
            "SELECT s.u&\"x\" FROM (SELECT 1 AS u, 2 AS x) s",
            "0A000 not supported yet: Unicode-escaped identifiers",
        ),
        (
            "SELECT 1 AS U&\"\\0078\"",
            "0A000 not supported yet: Unicode-escaped identifiers",
        ),
        (
            "SELECT U & \"x\" FROM (SELECT 1 AS u, 2 AS x) s",
            "?column? integer",
        ),
        (
            "SELECT \"U\"&\"x\" FROM (SELECT 1 AS \"U\", 2 AS x) s",
            "?column? integer",
        ),
        (
            "SELECT u&x FROM (SELECT 1 AS u, 2 AS x) s",
            "?column? integer",
        ),
        (
            "SELECT 1 AS \"\"",
            "42601 zero-length delimited identifier at or near \"\"\"\"",
        ),
        ("SELECT 1 AS \" \"", "  integer"),
        ("SELECT ''", "?column? text"),
    ] {
        assert_eq!(answer(&c, sql), expected, "{sql}");
    }
    // The pin reads the word as DISTINCT over an empty list; 17.11 stops at the word after.
    assert_eq!(code("SELECT DISTINCT FROM u").as_deref(), Some("42601"));
}

/// `t_distinct_keys` (card C-2x, D-4; QUEUE row C-2t-F1): with DISTINCT an ORDER BY
/// expression is one of the select list as the list stands when the expression is bound. A
/// later key or GROUP BY that makes an unknown item text changes nothing.
#[test]
fn t_distinct_keys() {
    let c = MemCatalog::new();
    let refused = "42P10 for SELECT DISTINCT, ORDER BY expressions must appear in select list";
    for (sql, expected) in [
        (
            "SELECT DISTINCT 'x' AS x FROM u ORDER BY 'x'::text, 1",
            refused,
        ),
        (
            "SELECT DISTINCT 'x' AS x FROM u ORDER BY 1, 'x'::text",
            "x text",
        ),
        (
            "SELECT DISTINCT 'x' AS x FROM u ORDER BY x, 'x'::text",
            "x text",
        ),
        (
            "SELECT DISTINCT 'x' AS x FROM u ORDER BY 'x'::text, x",
            refused,
        ),
        (
            "SELECT DISTINCT 'x' AS x FROM u GROUP BY 1 ORDER BY 'x'::text",
            refused,
        ),
        (
            "SELECT DISTINCT 'x' AS x FROM u GROUP BY x ORDER BY 'x'::text",
            refused,
        ),
        (
            "SELECT DISTINCT 'x' AS x FROM u ORDER BY 'x'::text",
            refused,
        ),
        (
            "SELECT DISTINCT 'x'::text AS x FROM u ORDER BY 'x'::text, 1",
            "x text",
        ),
        (
            "SELECT DISTINCT NULL AS x FROM u ORDER BY NULL::text, 1",
            refused,
        ),
        (
            "SELECT DISTINCT NULL AS x FROM u ORDER BY 1, NULL::text",
            "x text",
        ),
        (
            "SELECT DISTINCT $1 AS x FROM u ORDER BY $1::text, 1",
            refused,
        ),
        (
            "SELECT DISTINCT $1 AS x FROM u ORDER BY 1, $1::text",
            "x text",
        ),
        (
            "SELECT DISTINCT $1 AS x FROM u ORDER BY ($1), $1::text",
            "x text",
        ),
        (
            "SELECT DISTINCT 'x' AS x, 'y' AS y FROM u ORDER BY y, 'x'::text, x",
            refused,
        ),
        ("SELECT DISTINCT a FROM u ORDER BY a, d", refused),
        (
            "SELECT DISTINCT a + 1 AS b FROM u ORDER BY a + 1, 1",
            "b integer",
        ),
        ("SELECT 'x' AS x FROM u ORDER BY 'x'::text, 1", "x text"),
        // A fault of GROUP BY comes before it.
        (
            "SELECT DISTINCT 'x' AS x FROM u GROUP BY zz ORDER BY 'x'::text, 1",
            "42703 column \"zz\" does not exist",
        ),
    ] {
        assert_eq!(answer(&c, sql), expected, "{sql}");
    }
}

/// An expression as it is bound, for part 2's trees: `text('1')` is a constant or a column of
/// type text, `integer <- numeric` a conversion, `(3)` a length coercion.
fn typed(expr: &nucleus_sql::Expr) -> String {
    use nucleus_sql::Head;
    let ty = nucleus_sql::types::format_type(expr.ty);
    let args = || expr.args.iter().map(typed).collect::<Vec<_>>().join(", ");
    match &expr.head {
        Head::Column { name, .. } => format!("{name} {ty}"),
        Head::Const { text: Some(text) } => format!("'{text}' {ty}"),
        Head::Const { text: None } => format!("NULL {ty}"),
        Head::Param { index } => format!("${index} {ty}"),
        Head::Default => format!("DEFAULT {ty}"),
        Head::Array => format!("{ty}[{}]", args()),
        Head::Cast(_) => format!("{ty}({})", args()),
        Head::LengthCoercion { .. } => format!("{ty}!({})", args()),
        Head::Quantified { quantifier, op } => {
            format!("{quantifier:?}[{}]({})", op.operator, args())
        }
        other => panic!("{other:?}"),
    }
}

/// An operand of a set operation and what its columns are converted to: `=> numeric`, or `=>
/// _, numeric` for the second of two (card C-2z).
fn converted(operand: &str, to: &[Option<nucleus_sql::PgType>]) -> String {
    if to.iter().all(Option::is_none) {
        return operand.to_owned();
    }
    let name = |ty: &Option<_>| ty.map_or_else(|| "_".to_owned(), nucleus_sql::types::format_type);
    let names: Vec<String> = to.iter().map(name).collect();
    format!("{operand} => {}", names.join(", "))
}

/// The tree of a query: its operands and set operations, a subquery in FROM after its SELECT.
fn tree(statement: &nucleus_sql::BoundStatement, body: &nucleus_sql::SetExpr) -> String {
    use nucleus_sql::{RteKind, SetExpr};
    let list = |exprs: &mut dyn Iterator<Item = &nucleus_sql::Expr>| {
        exprs.map(typed).collect::<Vec<_>>().join(", ")
    };
    match body {
        SetExpr::Select(select) => {
            let mut text = list(&mut select.select_list.iter().map(|item| &item.expr));
            if let Some(from) = select.from.first()
                && let RteKind::Subquery { query } = &statement.range_table[from.base].kind
            {
                text += &format!(" FROM {}", tree(statement, &query.body));
            }
            text
        }
        SetExpr::Values(values) => {
            let rows: Vec<String> = values
                .rows
                .iter()
                .map(|row| format!("({})", list(&mut row.iter())))
                .collect();
            format!("VALUES {}", rows.join(", "))
        }
        SetExpr::Query(query) => tree(statement, &query.body),
        SetExpr::SetOperation { first, rest, .. } => {
            rest.iter().fold(tree(statement, first), |left, step| {
                let operator = format!("{:?}", step.operator).to_uppercase();
                let all = if step.all { " ALL" } else { "" };
                let left_to: Vec<_> = step
                    .left_casts
                    .iter()
                    .map(|c| c.as_ref().map(|c| c.ty))
                    .collect();
                let right_to: Vec<_> = step
                    .right_casts
                    .iter()
                    .map(|c| c.as_ref().map(|c| c.ty))
                    .collect();
                let left = converted(&left, &left_to);
                let right = converted(&tree(statement, &step.right), &right_to);
                format!("({left} {operator}{all} {right})")
            })
        }
    }
}

/// The tree of a statement's query, or the SQLSTATE and message.
fn query_tree(c: &MemCatalog, sql: &str) -> String {
    match support::bind(c, "postgres", DEFAULT_PATH, sql) {
        Ok(statement) => tree(&statement, &statement.query.as_ref().unwrap().body),
        Err(error) => {
            let (code, message, _, _) = support::parts(&error);
            format!("{code} {message}")
        }
    }
}

/// `t_set_shapes` (card C-2y, D-1; QUEUE row C-2l-F5): INTERSECT binds tighter than UNION and
/// EXCEPT, which go left to right, in every sequence of up to four operators; written without
/// parentheses a right operand is the tree it is with them.
#[test]
fn t_set_shapes() {
    let c = MemCatalog::new();
    let operators = ["UNION", "EXCEPT", "INTERSECT", "UNION ALL", "INTERSECT ALL"];
    let mut statements = 0;
    for length in 1..=4u32 {
        for number in 0..operators.len().pow(length) {
            let chosen: Vec<&str> = (0..length)
                .map(|place| operators[number / operators.len().pow(place) % operators.len()])
                .collect();
            // The statement as written, with its right operands in parentheses, and its tree.
            let mut plain = "SELECT 1".to_owned();
            let mut terms = vec![(plain.clone(), "'1' integer".to_owned(), "")];
            for (place, operator) in chosen.iter().enumerate() {
                let arm = format!("SELECT {}", place + 2);
                let leaf = format!("'{}' integer", place + 2);
                plain += &format!(" {operator} {arm}");
                if operator.starts_with("INTERSECT") {
                    let (text, tree, _) = terms.last_mut().unwrap();
                    *text += &format!(" {operator} {arm}");
                    *tree = format!("({tree} {operator} {leaf})");
                } else {
                    terms.push((arm, leaf, operator));
                }
            }
            let mut terms = terms.into_iter();
            let (mut written, mut expected, _) = terms.next().unwrap();
            for (text, tree, operator) in terms {
                written += &if text.contains("INTERSECT") {
                    format!(" {operator} ({text})")
                } else {
                    format!(" {operator} {text}")
                };
                expected = format!("({expected} {operator} {tree})");
            }
            assert_eq!(query_tree(&c, &plain), expected, "{plain}");
            for around in [
                "{}",
                "{} ORDER BY 1 LIMIT 1",
                "SELECT 1 IN ({})",
                "SELECT * FROM ({}) q",
                "INSERT INTO t (c) {}",
            ] {
                let bind = |text: &str| {
                    let sql = around.replace("{}", text);
                    support::bind(&c, "postgres", DEFAULT_PATH, &sql).unwrap()
                };
                assert_eq!(bind(&plain), bind(&written), "{around}: {plain}");
            }
            statements += 1;
        }
    }
    assert_eq!(statements, 780);
    // The types meet step by step, an unknown item at the first step that types it.
    for (sql, expected) in [
        (
            "SELECT 1 UNION SELECT 2.5 INTERSECT SELECT NULL",
            "('1' integer => numeric UNION ('2.5' numeric INTERSECT NULL numeric))",
        ),
        (
            "SELECT NULL UNION SELECT NULL INTERSECT SELECT 1",
            "(NULL integer UNION (NULL integer INTERSECT '1' integer))",
        ),
        (
            "SELECT 'x' UNION SELECT NULL INTERSECT SELECT 1",
            "22P02 invalid input syntax for type integer: \"x\"",
        ),
        (
            "SELECT 1 UNION SELECT 'x' INTERSECT SELECT 'y'",
            "42804 UNION types integer and text cannot be matched",
        ),
        (
            "SELECT 1 UNION SELECT '2' INTERSECT SELECT 3",
            "('1' integer UNION ('2' integer INTERSECT '3' integer))",
        ),
        (
            "SELECT 1 UNION SELECT true INTERSECT SELECT false",
            "42804 UNION types integer and boolean cannot be matched",
        ),
        (
            "SELECT 1 UNION SELECT 2, 3 INTERSECT SELECT 4, 5",
            "42601 each UNION query must have the same number of columns",
        ),
        (
            "SELECT 1 UNION SELECT 2 INTERSECT SELECT 4, 5",
            "42601 each INTERSECT query must have the same number of columns",
        ),
        (
            "SELECT $1 UNION SELECT $2 INTERSECT SELECT 1",
            "($1 integer UNION ($2 integer INTERSECT '1' integer))",
        ),
        (
            "SELECT a FROM t UNION VALUES (1) INTERSECT VALUES (2.5)",
            "(a integer => numeric UNION (VALUES ('1' integer) => numeric INTERSECT VALUES ('2.5' numeric)))",
        ),
        (
            "SELECT 1 UNION SELECT 2 INTERSECT (SELECT 3 ORDER BY 1 LIMIT 1)",
            "('1' integer UNION ('2' integer INTERSECT '3' integer))",
        ),
        (
            "SELECT 1 UNION SELECT 2 INTERSECT SELECT zz",
            "42703 column \"zz\" does not exist",
        ),
        (
            "SELECT '{1' UNION SELECT NULL INTERSECT SELECT ARRAY[1]",
            "22P02 malformed array literal: \"{1\"",
        ),
    ] {
        assert_eq!(query_tree(&c, sql), expected, "{sql}");
    }
}

/// `t_insert_source` (card C-2y, D-2; QUEUE row C-2n-F7): an INSERT's VALUES list is bound
/// row by row in parentheses too; a source that is no SELECT is bound as the query it is and
/// its columns are assigned over it, so that its parameters have its types.
#[test]
fn t_insert_source() {
    use nucleus_sql::{PgType, types};
    let c = MemCatalog::new();
    for (sql, params, expected) in [
        ("INSERT INTO t (a) VALUES ('1')", "", "VALUES ('1' integer)"),
        (
            "INSERT INTO t (a) (VALUES ('1'))",
            "",
            "VALUES ('1' integer)",
        ),
        (
            "INSERT INTO t (a) ((VALUES ('1'), (DEFAULT), ($1)))",
            "23",
            "VALUES ('1' integer), (DEFAULT integer), ($1 integer)",
        ),
        (
            "INSERT INTO t (a) (VALUES ('x'))",
            "",
            "22P02 invalid input syntax for type integer: \"x\"",
        ),
        (
            "INSERT INTO t (a, c) (VALUES (DEFAULT, $1), (2.5, 3))",
            "20",
            "VALUES (DEFAULT integer, $1 bigint), (integer('2.5' numeric), bigint('3' integer))",
        ),
        (
            "INSERT INTO t (a) (VALUES ('1') LIMIT 1)",
            "",
            "42804 column \"a\" is of type integer but expression is of type text",
        ),
        (
            "INSERT INTO t (a) (VALUES ('1')) LIMIT 1",
            "",
            "42804 column \"a\" is of type integer but expression is of type text",
        ),
        (
            "INSERT INTO t (a) (VALUES (DEFAULT) LIMIT 1)",
            "",
            "42601 DEFAULT is not allowed in this context",
        ),
        (
            "INSERT INTO t (c) VALUES (1), (2) LIMIT 1",
            "",
            "bigint(column1 integer) FROM VALUES ('1' integer), ('2' integer)",
        ),
        (
            "INSERT INTO t (c) VALUES (1), ($1) ORDER BY 1",
            "23",
            "bigint(column1 integer) FROM VALUES ('1' integer), ($1 integer)",
        ),
        (
            "INSERT INTO t (b) VALUES ($1) LIMIT 1",
            "25",
            "VALUES ($1 text)",
        ),
        (
            "INSERT INTO tv (v) VALUES ($1), ('abcd') LIMIT 1",
            "25",
            "character varying(3)!(character varying(column1 text)) FROM VALUES ($1 text), ('abcd' text)",
        ),
        (
            "INSERT INTO t (c) SELECT 1 UNION SELECT $1",
            "23",
            "bigint(?column? integer) FROM ('1' integer UNION $1 integer)",
        ),
        (
            "INSERT INTO t (c) (SELECT 1 UNION SELECT $1)",
            "23",
            "bigint(?column? integer) FROM ('1' integer UNION $1 integer)",
        ),
        (
            "INSERT INTO t (a) SELECT 1 UNION SELECT 2",
            "",
            "('1' integer UNION '2' integer)",
        ),
        (
            "INSERT INTO t (a) SELECT 1.5 UNION ALL SELECT 2",
            "",
            "integer(?column? numeric) FROM ('1.5' numeric UNION ALL '2' integer => numeric)",
        ),
        (
            "INSERT INTO t (b) SELECT 1 UNION SELECT 2",
            "",
            "text(?column? integer) FROM ('1' integer UNION '2' integer)",
        ),
        (
            "INSERT INTO t (b) SELECT $1 UNION SELECT $2",
            "25 25",
            "($1 text UNION $2 text)",
        ),
        (
            "INSERT INTO t (a) SELECT '1' UNION SELECT '2'",
            "",
            "42804 column \"a\" is of type integer but expression is of type text",
        ),
        (
            "INSERT INTO t (a) SELECT NULL UNION SELECT $1",
            "",
            "42804 column \"a\" is of type integer but expression is of type text",
        ),
        (
            "INSERT INTO tv (v) SELECT 'x' UNION SELECT NULL",
            "",
            "character varying(3)!(character varying(?column? text)) FROM ('x' text UNION NULL text)",
        ),
        // A NULL of the column's length takes no node over it.
        (
            "INSERT INTO tv (v) SELECT NULL::varchar(3)",
            "",
            "NULL character varying(3)",
        ),
        (
            "INSERT INTO tv (v) SELECT v FROM tv UNION SELECT v FROM tv",
            "",
            "(v character varying(3) UNION v character varying(3))",
        ),
        (
            "INSERT INTO tv (v) SELECT v FROM tv UNION SELECT 'abcd'",
            "",
            "character varying(3)!(v character varying) FROM (v character varying(3) UNION 'abcd' character varying)",
        ),
        (
            "INSERT INTO tv (n) SELECT 1 UNION SELECT 2.555",
            "",
            "numeric(5,2)!(?column? numeric) FROM ('1' integer => numeric UNION '2.555' numeric)",
        ),
        (
            "INSERT INTO t (a, b) SELECT 1, 2 UNION SELECT 3, 4",
            "",
            "?column? integer, text(?column? integer) FROM ('1' integer, '2' integer UNION '3' integer, '4' integer)",
        ),
        (
            "INSERT INTO t (a) SELECT true UNION SELECT false",
            "",
            "42804 column \"a\" is of type integer but expression is of type boolean",
        ),
        (
            "INSERT INTO t (a, b) SELECT 1 UNION SELECT 2",
            "",
            "42601 INSERT has more target columns than expressions",
        ),
        (
            "INSERT INTO t (a) SELECT 1, 2 UNION SELECT 3, 4",
            "",
            "42601 INSERT has more expressions than target columns",
        ),
        (
            "INSERT INTO t (c) SELECT 1 UNION SELECT 2 INTERSECT SELECT $1",
            "23",
            "bigint(?column? integer) FROM ('1' integer UNION ('2' integer INTERSECT $1 integer))",
        ),
        ("INSERT INTO t (a) SELECT $1", "23", "$1 integer"),
        (
            "INSERT INTO t (c) ((SELECT $1 LIMIT 1) LIMIT 1)",
            "",
            "42601 multiple LIMIT clauses not allowed",
        ),
        (
            "INSERT INTO t (a) SELECT * FROM (VALUES ('1')) v",
            "",
            "42804 column \"a\" is of type integer but expression is of type text",
        ),
    ] {
        let found = match support::bind(&c, "postgres", DEFAULT_PATH, sql) {
            Ok(statement) => {
                assert!(
                    statement.outputs.is_empty(),
                    "{sql}: {:?}",
                    statement.outputs
                );
                let types: Vec<String> = statement
                    .param_types
                    .iter()
                    .map(ToString::to_string)
                    .collect();
                (
                    types.join(" "),
                    tree(&statement, &statement.query.as_ref().unwrap().body),
                )
            }
            Err(error) => {
                let (code, message, _, _) = support::parts(&error);
                (String::new(), format!("{code} {message}"))
            }
        };
        assert_eq!(found, (params.to_owned(), expected.to_owned()), "{sql}");
    }
    // The SELECT whose list is assigned is of one level, the source's own or one put over it.
    for source in ["SELECT 1", "(SELECT 1)", "SELECT 1 UNION SELECT 2"] {
        let sql = format!("INSERT INTO t (c) {source}");
        let statement = support::bind(&c, "postgres", DEFAULT_PATH, &sql).unwrap();
        let mut body = &statement.query.as_ref().unwrap().body;
        while let nucleus_sql::SetExpr::Query(query) = body {
            body = &query.body;
        }
        let nucleus_sql::SetExpr::Select(select) = body else {
            panic!("{sql}: no SELECT");
        };
        assert_eq!(select.level, 1, "{sql}");
    }
    // Each target column takes the source's column of its own place, and every list of outputs,
    // through the parentheses, is of the target's types (follow-up C-2y-F2). The source's two
    // columns are of one type, so that a read of the wrong one shows in its number alone.
    let targets = [types::INT8, types::INT4].map(PgType::bare);
    for (source, over) in [
        ("SELECT i, i + 1 FROM tv", false),
        ("((SELECT i, i + 1 FROM tv))", false),
        ("SELECT 1, 2 UNION SELECT 3, 4", true),
        ("SELECT DISTINCT i, i + 1 FROM tv", true),
        ("SELECT i, i + 1 FROM tv ORDER BY 2 LIMIT 1", true),
        ("(SELECT i, count(*)::int4 FROM tv GROUP BY i)", true),
        ("VALUES (1, 2), (3, 4) LIMIT 1", true),
    ] {
        let sql = format!("INSERT INTO t (c, a) {source}");
        let statement = support::bind(&c, "postgres", DEFAULT_PATH, &sql).unwrap();
        let typed = |outputs: &[nucleus_sql::OutputColumn]| {
            let found: Vec<PgType> = outputs.iter().map(|output| output.r#type).collect();
            assert_eq!(found, targets, "{sql}");
        };
        let mut query = statement.query.as_ref().unwrap();
        typed(&query.outputs);
        while let nucleus_sql::SetExpr::Query(inner) = &query.body {
            query = inner;
            typed(&query.outputs);
        }
        let nucleus_sql::SetExpr::Select(select) = &query.body else {
            panic!("{sql}: no SELECT");
        };
        typed(&select.outputs);
        if over {
            let mut reads = Vec::new();
            for item in &select.select_list {
                let mut expr = &item.expr;
                while let nucleus_sql::Head::Cast(_) = &expr.head {
                    expr = &expr.args[0];
                }
                let nucleus_sql::Head::Column { rte, attno, .. } = &expr.head else {
                    panic!("{sql}: no column");
                };
                reads.push((*rte, *attno, expr.var_level));
            }
            let (base, level) = (select.from[0].base, select.level);
            assert_eq!(reads, [(base, 1, level), (base, 2, level)], "{sql}");
        }
    }
    // The statement's own level is the innermost one again after its source: an aggregate
    // of RETURNING's level is found in RETURNING.
    for source in [
        "VALUES (1)",
        "SELECT 1",
        "SELECT 1 UNION SELECT 2",
        "VALUES (1) LIMIT 1",
        "(VALUES (1))",
    ] {
        let sql = format!("INSERT INTO t (c) {source} RETURNING (SELECT max(t.a))");
        let expected = "42803 aggregate functions are not allowed in RETURNING";
        assert_eq!(answer(&c, &sql), expected, "{sql}");
    }
}

/// `t_set_conversions` (card C-2z): a set operation compares the values its operands give in
/// the types they have there. A later step's type converts the result so far, never the
/// operands of an earlier step; an operand's own DISTINCT, ORDER BY and LIMIT stand below its
/// conversion. Only an unknown item takes its type where it is written.
#[test]
fn t_set_conversions() {
    let c = MemCatalog::new();
    for (sql, expected) in [
        (
            "(SELECT 9007199254740993 UNION SELECT 9007199254740992) UNION ALL SELECT 1.5::float8",
            "(('9007199254740993' bigint UNION '9007199254740992' bigint) => double precision \
             UNION ALL double precision('1.5' numeric))",
        ),
        (
            "SELECT 1.5::float8 UNION ALL (SELECT 9007199254740993 UNION SELECT 9007199254740992)",
            "(double precision('1.5' numeric) UNION ALL \
             ('9007199254740993' bigint UNION '9007199254740992' bigint) => double precision)",
        ),
        (
            "SELECT 1 UNION SELECT 2.5 UNION ALL SELECT 1.5::float8",
            "(('1' integer => numeric UNION '2.5' numeric) => double precision \
             UNION ALL double precision('1.5' numeric))",
        ),
        (
            "SELECT 1.5::float8 EXCEPT SELECT 2.5 INTERSECT SELECT 1",
            "(double precision('1.5' numeric) EXCEPT \
             ('2.5' numeric INTERSECT '1' integer => numeric) => double precision)",
        ),
        (
            "SELECT 1, 'x' UNION SELECT 2.5, 'y' EXCEPT SELECT 3, v FROM tv",
            "(('1' integer, 'x' text => numeric, _ UNION '2.5' numeric, 'y' text) EXCEPT \
             '3' integer, v character varying(3) => numeric, text)",
        ),
        (
            "(SELECT DISTINCT a FROM t ORDER BY a LIMIT 1) UNION ALL SELECT 2.5",
            "(a integer => numeric UNION ALL '2.5' numeric)",
        ),
        (
            "VALUES (1), (2) UNION VALUES (2.5)",
            "(VALUES ('1' integer), ('2' integer) => numeric UNION VALUES ('2.5' numeric))",
        ),
        (
            "SELECT '3' UNION ALL (SELECT 1 UNION SELECT 2.5)",
            "('3' numeric UNION ALL ('1' integer => numeric UNION '2.5' numeric))",
        ),
        (
            "SELECT NULL UNION SELECT '1' UNION SELECT 2",
            "42804 UNION types text and integer cannot be matched",
        ),
        // An INSERT's assignment stands over the source's clauses, as over a set operation.
        ("INSERT INTO t (c) SELECT a FROM t", "bigint(a integer)"),
        ("INSERT INTO t (c) (SELECT a FROM t)", "bigint(a integer)"),
        (
            "INSERT INTO t (c) SELECT DISTINCT a FROM t",
            "bigint(a integer) FROM a integer",
        ),
        (
            "INSERT INTO t (c) (SELECT DISTINCT a FROM t)",
            "bigint(a integer) FROM a integer",
        ),
        (
            "INSERT INTO t (c) SELECT a FROM t GROUP BY a",
            "bigint(a integer) FROM a integer",
        ),
        (
            "INSERT INTO t (c) SELECT a FROM t ORDER BY a",
            "bigint(a integer) FROM a integer",
        ),
        (
            "INSERT INTO t (a) SELECT c FROM t LIMIT 1",
            "integer(c bigint) FROM c bigint",
        ),
        (
            "INSERT INTO t (a) SELECT c FROM t OFFSET 1",
            "integer(c bigint) FROM c bigint",
        ),
        (
            "INSERT INTO t (a) SELECT c FROM t FETCH FIRST 1 ROW ONLY",
            "integer(c bigint) FROM c bigint",
        ),
        ("INSERT INTO t (a) SELECT DISTINCT a FROM t", "a integer"),
        (
            "INSERT INTO tv (v) SELECT DISTINCT tx FROM tv",
            "character varying(3)!(character varying(tx text)) FROM tx text",
        ),
        (
            "INSERT INTO t (a) SELECT DISTINCT '1'",
            "42804 column \"a\" is of type integer but expression is of type text",
        ),
        // The first column's fault: `$1` is text by the sort key, and no bigint either.
        (
            "INSERT INTO t (a, c) SELECT $1, $1 ORDER BY 1",
            "42804 column \"a\" is of type integer but expression is of type text",
        ),
    ] {
        assert_eq!(query_tree(&c, sql), expected, "{sql}");
    }
    // An operand's outputs are of the type its unknown item took.
    let sql = "(SELECT NULL) UNION ALL SELECT 1";
    let statement = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
    let body = &statement.query.as_ref().unwrap().body;
    let nucleus_sql::SetExpr::SetOperation { first, .. } = body else {
        panic!("no set operation")
    };
    let nucleus_sql::SetExpr::Query(operand) = first.as_ref() else {
        panic!("no parentheses")
    };
    let nucleus_sql::SetExpr::Select(select) = &operand.body else {
        panic!("no SELECT")
    };
    let int4 = nucleus_sql::PgType::bare(nucleus_sql::types::INT4);
    assert_eq!(operand.outputs[0].r#type, int4);
    assert_eq!(select.outputs[0].r#type, int4);
    // A set operation's column is no relation's: RowDescription names no table for it.
    for (sql, plain) in [
        ("SELECT a FROM t", true),
        ("SELECT a FROM t UNION SELECT a FROM t", false),
        ("(SELECT a FROM t UNION ALL SELECT a FROM t) LIMIT 1", false),
    ] {
        let statement = support::bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        let output = &statement.outputs[0];
        let found = (output.relation.is_some(), output.attno.is_some());
        assert_eq!(found, (plain, plain), "{sql}");
    }
}

/// `t_array_operands` (card C-2y, D-4 and D-5; QUEUE rows C-2j-F3 and C-2n-F1): an unknown
/// right operand of ANY and ALL takes the array type of the operator's right input; an array
/// of arrays is of its elements' type, and under a cast each element is cast.
#[test]
fn t_array_operands() {
    let c = MemCatalog::new();
    for (sql, expected) in [
        (
            "SELECT a = ANY ('{1,2}') FROM t",
            "Any[=](a integer, '{1,2}' integer[])",
        ),
        (
            "SELECT c = ANY ('{1,2}') FROM t",
            "Any[=](c bigint, '{1,2}' bigint[])",
        ),
        (
            "SELECT a = SOME ('{1,2}') FROM t",
            "Any[=](a integer, '{1,2}' integer[])",
        ),
        (
            "SELECT a <> ALL ($1) FROM t",
            "All[<>](a integer, $1 integer[])",
        ),
        (
            "SELECT a = ANY (NULL) FROM t",
            "Any[=](a integer, NULL integer[])",
        ),
        (
            "SELECT v = ANY ('{x}') FROM tv",
            "Any[=](text(v character varying(3)), '{x}' text[])",
        ),
        ("SELECT 'x' = ANY ('{x}')", "Any[=]('x' text, '{x}' text[])"),
        ("SELECT $1 = ANY ($2)", "Any[=]($1 text, $2 text[])"),
        (
            "SELECT $1 = ANY (ARRAY[1])",
            "Any[=]($1 integer, integer[]['1' integer])",
        ),
        (
            "SELECT a = ANY ('{1') FROM t",
            "22P02 malformed array literal: \"{1\"",
        ),
        (
            "SELECT a = ANY ('{x}') FROM t",
            "22P02 invalid input syntax for type integer: \"x\"",
        ),
        (
            "SELECT a = ANY (((SELECT ARRAY[1]))) FROM t",
            "42883 operator does not exist: integer = integer[]",
        ),
        (
            "SELECT a = ALL (((SELECT ARRAY[1]))) FROM t",
            "42883 operator does not exist: integer = integer[]",
        ),
        (
            "SELECT a = ANY (1) FROM t",
            "42809 op ANY/ALL (array) requires array on right side",
        ),
        (
            "SELECT a = ANY (b) FROM t",
            "42809 op ANY/ALL (array) requires array on right side",
        ),
        (
            "SELECT a = ANY ('{1}'::text) FROM t",
            "42809 op ANY/ALL (array) requires array on right side",
        ),
        (
            "SELECT a = ANY (SELECT '{1}') FROM t",
            "42883 operator does not exist: integer = text",
        ),
        (
            "SELECT ARRAY[ARRAY[1, 2], ARRAY[3, 4]]",
            "integer[][integer[]['1' integer, '2' integer], integer[]['3' integer, '4' integer]]",
        ),
        (
            "SELECT ARRAY[[1, 2], [3, 4]]",
            "integer[][integer[]['1' integer, '2' integer], integer[]['3' integer, '4' integer]]",
        ),
        (
            "SELECT ARRAY[[[1]], [[2.5]]]",
            "numeric[][numeric[](integer[][integer[]['1' integer]]), numeric[][numeric[]['2.5' numeric]]]",
        ),
        (
            "SELECT ARRAY[ARRAY[1], ARRAY[2.5]]",
            "numeric[][numeric[](integer[]['1' integer]), numeric[]['2.5' numeric]]",
        ),
        (
            "SELECT ARRAY[ARRAY[1], '{2}']",
            "integer[][integer[]['1' integer], '{2}' integer[]]",
        ),
        (
            "SELECT ARRAY[ARRAY[1], NULL]",
            "integer[][integer[]['1' integer], NULL integer[]]",
        ),
        (
            "SELECT ARRAY[ARRAY[1], '{x}']",
            "22P02 invalid input syntax for type integer: \"x\"",
        ),
        (
            "SELECT ARRAY[ARRAY[1], 2]",
            "42804 ARRAY types integer[] and integer cannot be matched",
        ),
        (
            "SELECT ARRAY[ARRAY[1], ARRAY[true]]",
            "42846 ARRAY could not convert type boolean[] to integer[]",
        ),
        (
            "SELECT ARRAY[ARRAY['1'], ARRAY['2']]::int4[]",
            "integer[][integer[]['1' integer], integer[]['2' integer]]",
        ),
        (
            "SELECT CAST(ARRAY[['1'], ['2']] AS numeric(5,2)[])",
            "numeric(5,2)[][numeric(5,2)[][numeric(5,2)!('1' numeric)], numeric(5,2)[][numeric(5,2)!('2' numeric)]]",
        ),
        (
            "SELECT ARRAY['{1}', ARRAY[2]]::int4[]",
            "integer[]['{1}' integer[], integer[]['2' integer]]",
        ),
        (
            "SELECT ARRAY[ARRAY[1], '{2}']::varchar(2)[]",
            "character varying(2)[][character varying(2)[][character varying(2)!(character varying('1' integer))], character varying(2)[]!('{2}' character varying[])]",
        ),
        (
            "SELECT ARRAY['{1}', '{2}']::int4[]",
            "22P02 invalid input syntax for type integer: \"{1}\"",
        ),
        (
            "SELECT (ARRAY[(ARRAY['1'])])::int8[]",
            "bigint[][bigint[]['1' bigint]]",
        ),
        // An element that is an array takes the cast's type explicitly: text[] to integer[] is
        // no implicit conversion.
        (
            "SELECT ARRAY[ARRAY['1']::text[]]::int4[]",
            "integer[][integer[](text[]['1' text])]",
        ),
        (
            "SELECT ARRAY[ARRAY[1]]::int4",
            "42846 cannot cast type integer[] to integer",
        ),
        (
            "SELECT ARRAY[ARRAY[$1]]::int4[]",
            "integer[][integer[][$1 integer]]",
        ),
        (
            "SELECT ARRAY[zz]::int4[]",
            "42703 column \"zz\" does not exist",
        ),
        ("SELECT ARRAY[ARRAY[]]", "0A000 not supported yet: ARRAY[]"),
        // PG17's grammar has rows in brackets alone beside each other, or expressions.
        (
            "SELECT ARRAY[[1], ARRAY[2]]",
            "42601 syntax error at or near \"ARRAY\"",
        ),
        (
            "SELECT ARRAY[ARRAY[1], [2]]",
            "42601 syntax error at or near \"[\"",
        ),
        (
            "SELECT ARRAY[1, [2]]::int4[]",
            "42601 syntax error at or near \"[\"",
        ),
        (
            "SELECT ARRAY[[1], (ARRAY[2])]",
            "42601 syntax error at or near \"(\"",
        ),
        (
            "SELECT ARRAY[[1], [2], ARRAY[3]]",
            "42601 syntax error at or near \"ARRAY\"",
        ),
        (
            "SELECT ARRAY[[1], NULL]",
            "42601 syntax error at or near \"NULL\"",
        ),
        (
            "SELECT ARRAY[[ARRAY[1]], [ARRAY[2]]]",
            "integer[][integer[][integer[]['1' integer]], integer[][integer[]['2' integer]]]",
        ),
        // Through a set operation the literal is read as the array type (C-2n-F1).
        (
            "SELECT ARRAY[1] UNION SELECT '{1,2}'",
            "(integer[]['1' integer] UNION '{1,2}' integer[])",
        ),
        (
            "SELECT ARRAY[1] UNION SELECT '{1'",
            "22P02 malformed array literal: \"{1\"",
        ),
        (
            "SELECT '{x}' UNION ALL SELECT ARRAY[1]",
            "22P02 invalid input syntax for type integer: \"x\"",
        ),
        (
            "SELECT ARRAY[ARRAY[1]] UNION SELECT '{{1,2},{3}}'",
            "22P02 malformed array literal: \"{{1,2},{3}}\"",
        ),
        (
            "SELECT ARRAY[ARRAY[1]] UNION SELECT '{{1,2},{3,4}}'",
            "(integer[][integer[]['1' integer]] UNION '{{1,2},{3,4}}' integer[])",
        ),
        (
            "VALUES (ARRAY[1]), ('{1')",
            "22P02 malformed array literal: \"{1\"",
        ),
    ] {
        assert_eq!(query_tree(&c, sql), expected, "{sql}");
    }
}

/// `t_common_convert` (card C-2y, D-3; QUEUE row C-2k-F5): two types of one category, neither
/// of which converts to the other, are 42846 in every construct, two categories 42804; a
/// numeric type is printed with its scale.
#[test]
fn t_common_convert() {
    let c = MemCatalog::new();
    for (construct, sql) in [
        ("UNION", "SELECT {A} UNION SELECT {B}"),
        ("UNION", "SELECT {A} UNION ALL SELECT {B}"),
        ("INTERSECT", "SELECT {A} INTERSECT SELECT {B}"),
        ("EXCEPT", "SELECT {A} EXCEPT SELECT {B}"),
        ("COALESCE", "SELECT coalesce({A}, {B})"),
        ("GREATEST", "SELECT greatest({A}, {B})"),
        ("LEAST", "SELECT least({A}, {B})"),
        ("ARRAY", "SELECT ARRAY[{A}, {B}]"),
        ("VALUES", "VALUES ({A}), ({B})"),
        ("CASE/WHEN", "SELECT CASE WHEN true THEN {B} ELSE {A} END"),
        (
            "CASE/WHEN",
            "SELECT CASE WHEN true THEN {A} WHEN false THEN {B} END",
        ),
        (
            "CASE/WHEN",
            "SELECT CASE WHEN true THEN NULL WHEN false THEN {B} ELSE {A} END",
        ),
    ] {
        for (a, b, from, to) in [
            (
                "'{1}'::varchar(3)[]",
                "'{1}'::int4[]",
                "integer[]",
                "character varying[]",
            ),
            (
                "'{1}'::int4[]",
                "'{1}'::varchar(3)[]",
                "character varying[]",
                "integer[]",
            ),
            (
                "now()",
                "'10:00'::time",
                "time without time zone",
                "timestamp with time zone",
            ),
        ] {
            let sql = sql.replace("{A}", a).replace("{B}", b);
            let refused = format!("42846 {construct} could not convert type {from} to {to}");
            assert_eq!(answer(&c, &sql), refused, "{sql}");
        }
    }
    for (sql, expected) in [
        (
            "SELECT CASE WHEN true THEN '10:00'::time WHEN false THEN now() ELSE '10:00'::time END",
            "42846 CASE/WHEN could not convert type timestamp with time zone to time without time zone",
        ),
        (
            "SELECT coalesce(1, true)",
            "42804 COALESCE types integer and boolean cannot be matched",
        ),
        (
            "SELECT CASE WHEN true THEN 1 ELSE true END",
            "42804 CASE types boolean and integer cannot be matched",
        ),
        ("SELECT 1::numeric(5) AS n", "n numeric(5,0)"),
        ("SELECT 1::numeric(5,0) AS n", "n numeric(5,0)"),
        ("SELECT 1::numeric(5,2) AS n", "n numeric(5,2)"),
        ("SELECT 1::numeric AS n", "n numeric"),
        ("SELECT '{1}'::numeric(5)[] AS n", "n numeric(5,0)[]"),
    ] {
        assert_eq!(answer(&c, sql), expected, "{sql}");
    }
}
