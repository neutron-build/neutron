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
    (entry_name(statement, found.0), found.1)
}

/// The exposed name (else the relation's name) of a range-table entry.
fn entry_name(statement: &nucleus_sql::BoundStatement, rte: usize) -> String {
    match &statement.range_table[rte].kind {
        RteKind::Relation { name, .. } => name.clone(),
        _ => statement.range_table[rte]
            .exposed
            .clone()
            .unwrap_or_default(),
    }
}

/// Every column reference bound in `clause`, in the order the statement's
/// `ColumnRef` nodes give them: its entry's name and attribute number.
fn refs_in(
    statement: &nucleus_sql::BoundStatement,
    clause: nucleus_sql::Clause,
) -> Vec<(String, u16)> {
    statement
        .column_refs()
        .into_iter()
        .filter(|(_, _, _, c)| *c == clause)
        .map(|(rte, attno, _, _)| (entry_name(statement, rte), attno))
        .collect()
}

/// The expression of the statement's first select-list item.
fn first_item(statement: &nucleus_sql::BoundStatement) -> &nucleus_sql::Expr {
    let nucleus_sql::SetExpr::Select(select) = &statement.query.as_ref().unwrap().body else {
        panic!("not one SELECT");
    };
    &select.select_list[0].expr
}

/// The functions a statement calls, in order: each operator's implementing
/// function and each cast's function (§5.1 reads them from the bound statement).
fn functions(statement: &nucleus_sql::BoundStatement) -> Vec<(String, String)> {
    let mut found = Vec::new();
    statement.for_each_expr(&mut |expr| match &expr.head {
        Head::Op(op) => found.push((op.operator.clone(), op.function.name.clone())),
        Head::Cast(cast) => {
            if let Some(function) = &cast.function {
                found.push(("cast".to_owned(), function.name.clone()));
            }
        }
        _ => {}
    });
    found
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
        // A USING column named again, and a common column an input repeats (§2.4, draft 4, card C-2k; PG 17.11, observed): each column is looked up on the left, then on the right, and only then refused a second time.
        ("postgres", DEFAULT_PATH, "SELECT * FROM t JOIN u USING (a, a)", Expect::Err("42701", "column name \"a\" appears more than once in USING clause", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t JOIN u USING (a, zz, a)", Expect::Err("42703", "column \"zz\" specified in USING clause does not exist in left table", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM (SELECT 1 AS a, 2 AS a) x JOIN t USING (a)", Expect::Err("42702", "common column name \"a\" appears more than once in left table", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t JOIN (SELECT 1 AS a, 2 AS a) x USING (a)", Expect::Err("42702", "common column name \"a\" appears more than once in right table", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM (t JOIN u ON true) NATURAL JOIN pt", Expect::Err("42702", "common column name \"a\" appears more than once in left table", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM pt NATURAL JOIN (t JOIN u ON true)", Expect::Err("42702", "common column name \"a\" appears more than once in right table", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM (t JOIN u ON true) JOIN pt USING (a)", Expect::Err("42702", "common column name \"a\" appears more than once in left table", "", "")),
        // A NATURAL join's common columns are the left input's that the right has too: a name the left repeats and the right lacks is none (PG 17.11, observed).
        ("postgres", DEFAULT_PATH, "SELECT * FROM (SELECT 1 AS a, 2 AS a) x NATURAL JOIN (SELECT 1 AS d) y", Expect::Outputs(&[("a", "integer"), ("a", "integer"), ("d", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT * FROM (SELECT 1 AS d, 2 AS d) x NATURAL JOIN (SELECT 1 AS a) y", Expect::Outputs(&[("d", "integer"), ("d", "integer"), ("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT q.a FROM t", Expect::Err("42P01", "missing FROM-clause entry for table \"q\"", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT t.a FROM t AS x", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "", "Perhaps you meant to reference the table alias \"x\".")),
        ("postgres", DEFAULT_PATH, "SELECT t.zz FROM t", Expect::Err("42703", "column t.zz does not exist", "", "")),
        // A column the item lacks but another item of that name has (§2.4 is silent on it; PG 17.11, observed).
        ("postgres", DEFAULT_PATH, "SELECT (SELECT t.a FROM s2.t) FROM t", Expect::Err("42703", "column t.a does not exist", "There is a column named \"a\" in table \"t\", but it cannot be referenced from this part of the query.", "")),
        ("postgres", DEFAULT_PATH, "SELECT (SELECT t.b FROM s2.t) FROM t", Expect::Err("42703", "column t.b does not exist", "There is a column named \"b\" in table \"t\", but it cannot be referenced from this part of the query.", "")),
        ("postgres", DEFAULT_PATH, "SELECT (SELECT t.zz FROM s2.t) FROM t", Expect::Err("42703", "column t.zz does not exist", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t, (SELECT t.a) s", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "There is an entry for table \"t\", but it cannot be referenced from this part of the query.", "To reference that table, you must mark this subquery with LATERAL.")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t NATURAL JOIN u", Expect::Outputs(&[("a", "integer"), ("b", "text"), ("c", "bigint"), ("d", "text")])),
        // §2.5 output column names.
        // §2.5's observed pair, draft 3, the 19 names as the doc gives them: the
        // unknown literals of a grouped level are `?column?` of type text, as
        // in any other level (items 8 to 10).
        ("postgres", DEFAULT_PATH, "SELECT 1, a+1, count(*), CASE WHEN true THEN 1 END, coalesce(1,2), 1::int4, 'x'::text, 'y', NULL, (SELECT 1), EXISTS(SELECT 1), ARRAY[1], a, s.a, -a, a IS NULL, nullif(1,1), greatest(1,2), cast(a AS int8) FROM (SELECT 1 AS a) s GROUP BY a", Expect::Outputs(&[
            ("?column?", "integer"), ("?column?", "integer"), ("count", "bigint"), ("case", "integer"), ("coalesce", "integer"),
            ("int4", "integer"), ("text", "text"), ("?column?", "text"), ("?column?", "text"), ("?column?", "integer"), ("exists", "boolean"),
            ("array", "integer[]"), ("a", "integer"), ("a", "integer"), ("?column?", "integer"), ("?column?", "boolean"),
            ("nullif", "integer"), ("greatest", "integer"), ("a", "bigint"),
        ])),
        // Derived from §2.5 (the gate's R1 of the second verdict): an unknown
        // literal is `?column?` of type text in every grouped form.
        ("postgres", DEFAULT_PATH, "SELECT 'y' FROM t GROUP BY 1", Expect::Outputs(&[("?column?", "text")])),
        ("postgres", DEFAULT_PATH, "SELECT (SELECT 'y' FROM t GROUP BY 1)", Expect::Outputs(&[("?column?", "text")])),
        ("postgres", DEFAULT_PATH, "SELECT 'y' FROM t HAVING true", Expect::Outputs(&[("?column?", "text")])),
        ("postgres", DEFAULT_PATH, "SELECT 'y', count(*) FROM t", Expect::Outputs(&[("?column?", "text"), ("count", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT * FROM (SELECT 'y' FROM t GROUP BY 1) s", Expect::Outputs(&[("?column?", "text")])),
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
        // An aggregate of the level in ORDER BY groups the level too (§2.6; PG 17.11, observed).
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY count(*)", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY max(a)", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY count(*), a", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT 1 FROM t ORDER BY count(*)", Expect::Outputs(&[("?column?", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY a ORDER BY count(*)", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY (SELECT max(x) FROM s2.t)", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT count(count(*)) FROM t", Expect::Err("42803", "aggregate function calls cannot be nested", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t WHERE count(*) > 0", Expect::Err("42803", "aggregate functions are not allowed in WHERE", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t JOIN u ON count(*) > 0", Expect::Err("42803", "aggregate functions are not allowed in JOIN conditions", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY count(*)", Expect::Err("42803", "aggregate functions are not allowed in GROUP BY", "", "")),
        ("postgres", DEFAULT_PATH, "VALUES (count(*))", Expect::Err("42803", "aggregate functions are not allowed in VALUES", "", "")),
        ("postgres", DEFAULT_PATH, "UPDATE t SET a = count(*)", Expect::Err("42803", "aggregate functions are not allowed in UPDATE", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t LIMIT count(*)", Expect::Err("42803", "aggregate functions are not allowed in LIMIT", "", "")),
        // §2.4, draft 3: two relations of one name. Two unaliased relations of one name do
        // not conflict, and a qualifier they share is ambiguous.
        ("postgres", DEFAULT_PATH, "SELECT x, a FROM s2.t, t", Expect::Outputs(&[("x", "integer"), ("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT 1 FROM s2.t JOIN t ON true", Expect::Outputs(&[("?column?", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT 1 FROM t, public.t", Expect::Err("42712", "table name \"t\" specified more than once", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT 1 FROM s2.t, t AS t", Expect::Err("42712", "table name \"t\" specified more than once", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT t.x FROM s2.t, t", Expect::Err("42P09", "table reference \"t\" is ambiguous", "", "")),
        // §2.4, draft 3: references of three and four parts. The database first, then the
        // relation's match, then USAGE on a miss, then PG17's three 42P01 forms.
        ("postgres", DEFAULT_PATH, "SELECT otherdb.public.t.a FROM t", Expect::Err("0A000", "cross-database references are not implemented: otherdb.public.t.a", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a.b.c.d.e FROM t", Expect::Err("42601", "improper qualified name (too many dotted names): a.b.c.d.e", "", "")),
        ("r2", DEFAULT_PATH, "SELECT s2.t.x FROM t", Expect::Err("42501", "permission denied for schema s2", "", "")),
        ("r2", DEFAULT_PATH, "SELECT s2.zz.x FROM t", Expect::Err("42501", "permission denied for schema s2", "", "")),
        ("r2", DEFAULT_PATH, "SELECT postgres.s2.t.x FROM t", Expect::Err("42501", "permission denied for schema s2", "", "")),
        ("r2", DEFAULT_PATH, "SELECT otherdb.s2.t.x FROM t", Expect::Err("0A000", "cross-database references are not implemented: otherdb.s2.t.x", "", "")),
        ("r2", DEFAULT_PATH, "SELECT s2.t.x FROM s2.t", Expect::Err("42501", "permission denied for schema s2", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT public.t.a FROM t x", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "", "Perhaps you meant to reference the table alias \"x\".")),
        ("postgres", DEFAULT_PATH, "SELECT s2.t.x FROM s2.t AS q", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "", "Perhaps you meant to reference the table alias \"q\".")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t WHERE s2.t.a = 1", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "There is an entry for table \"t\", but it cannot be referenced from this part of the query.", "")),
        ("postgres", DEFAULT_PATH, "SELECT nosuch.t.a FROM t", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "There is an entry for table \"t\", but it cannot be referenced from this part of the query.", "")),
        ("postgres", DEFAULT_PATH, "SELECT s2.t.x FROM t", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "There is an entry for table \"t\", but it cannot be referenced from this part of the query.", "")),
        ("postgres", DEFAULT_PATH, "SELECT s2.t.x FROM s2.t AS t", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"t\"", "There is an entry for table \"t\", but it cannot be referenced from this part of the query.", "")),
        ("postgres", DEFAULT_PATH, "SELECT public.s.a FROM (SELECT 1 AS a) s", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"s\"", "There is an entry for table \"s\", but it cannot be referenced from this part of the query.", "")),
        ("postgres", DEFAULT_PATH, "SELECT public.x.a FROM t x", Expect::Err("42P01", "invalid reference to FROM-clause entry for table \"x\"", "There is an entry for table \"x\", but it cannot be referenced from this part of the query.", "")),
        ("postgres", DEFAULT_PATH, "SELECT public.zz.a FROM t", Expect::Err("42P01", "missing FROM-clause entry for table \"zz\"", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT public.t.zz FROM t", Expect::Err("42703", "column t.zz does not exist", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT public.t.a FROM t", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT s2.t.x FROM s2.t", Expect::Outputs(&[("x", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT s2.t.x, public.t.a FROM s2.t, t", Expect::Outputs(&[("x", "integer"), ("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT postgres.public.t.a FROM t", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT public.t.* FROM t", Expect::Outputs(&[("a", "integer"), ("b", "text"), ("c", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT (SELECT public.t.a FROM u LIMIT 1) FROM t", Expect::Outputs(&[("a", "integer")])),
        // §2.4, draft 3: a USING or NATURAL join's equality, resolved by §3.5 before the common type.
        ("postgres", DEFAULT_PATH, "SELECT * FROM t JOIN pt USING (b)", Expect::Err("42883", "operator does not exist: text = integer", "", "No operator matches the given name and argument types. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM (SELECT '10:00'::time AS a) x JOIN (SELECT '1 hour'::interval AS a) y USING (a)", Expect::Err("42804", "JOIN/USING types time without time zone and interval cannot be matched", "", "")),
        // §2.4, draft 3: the merged column, of the common type and typmod. What it reads is
        // asserted below, statement by statement.
        ("postgres", DEFAULT_PATH, "SELECT a FROM t RIGHT JOIN u USING (a)", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t NATURAL RIGHT JOIN u", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a)", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t NATURAL FULL JOIN u", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN (SELECT a::int8 AS a FROM u) v USING (a)", Expect::Outputs(&[("a", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t LEFT JOIN (SELECT a::int8 AS a FROM u) v USING (a)", Expect::Outputs(&[("a", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN (SELECT a::int8 AS a FROM u) v USING (a)", Expect::Outputs(&[("a", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN (SELECT n AS a FROM tv) v USING (a)", Expect::Outputs(&[("a", "numeric")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM (SELECT n AS a FROM tv) v JOIN t USING (a)", Expect::Outputs(&[("a", "numeric")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM (SELECT n AS a FROM tv) v LEFT JOIN t USING (a)", Expect::Outputs(&[("a", "numeric")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN (SELECT n AS a FROM tv) v USING (a)", Expect::Outputs(&[("a", "numeric")])),
        ("postgres", DEFAULT_PATH, "SELECT v FROM tv JOIN (SELECT v FROM tv) w USING (v)", Expect::Outputs(&[("v", "character varying(3)")])),
        ("postgres", DEFAULT_PATH, "SELECT v FROM tv JOIN (SELECT v::varchar(5) AS v FROM tv) w USING (v)", Expect::Outputs(&[("v", "character varying")])),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t FULL JOIN u USING (a)", Expect::Outputs(&[("a", "integer"), ("b", "text"), ("c", "bigint"), ("d", "text")])),
        // §2.5, draft 3: strong, weak and absent names, observed.
        ("postgres", DEFAULT_PATH, "SELECT '1'::text::int4, 1::int8::int4, a::text::int8, CAST(CAST(a AS text) AS int8), CASE WHEN true THEN 1 ELSE a END, CASE WHEN true THEN 1 END::text, CASE WHEN true THEN a END, (CASE WHEN true THEN 1 ELSE a END)::text, coalesce(a, 1)::text, ARRAY[1]::int8[], (SELECT 1 AS z), (SELECT a UNION SELECT a), int4 '5'::int8, EXISTS(SELECT 1)::int4 FROM (SELECT 1 AS a) s", Expect::Outputs(&[
            ("int4", "integer"), ("int4", "integer"), ("a", "bigint"), ("a", "bigint"), ("a", "integer"), ("text", "text"),
            ("case", "integer"), ("a", "text"), ("coalesce", "text"), ("array", "bigint[]"), ("z", "integer"),
            ("a", "integer"), ("int8", "bigint"), ("exists", "integer"),
        ])),
        // A scalar subquery's `?column?` is a strong name, so a cast or CASE keeps it; and a cast
        // takes its type's name in §3.1's first column, an array type its element type's.
        ("postgres", DEFAULT_PATH, "SELECT (SELECT 1)::int8, CASE WHEN true THEN 1 ELSE (SELECT 1) END, CAST(1 AS double precision), 'a'::character varying(3), '{1}'::integer[], interval '1 day'::text", Expect::Outputs(&[
            ("?column?", "bigint"), ("?column?", "integer"), ("float8", "double precision"), ("varchar", "character varying(3)"),
            ("int4", "integer[]"), ("text", "text"),
        ])),
        // A quoted name is not the keyword: `"coalesce"(1,2)` is a call of a
        // function so named, which PG17 has not (observed on 17.11). Lower
        // case as well as mixed: the keyword is matched as written.
        ("postgres", DEFAULT_PATH, "SELECT \"coalesce\"(1,2)", Expect::Err("42883", "function coalesce(integer, integer) does not exist", "", "No function matches the given name and argument types. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT \"Coalesce\"(1,2)", Expect::Err("42883", "function Coalesce(integer, integer) does not exist", "", "No function matches the given name and argument types. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT \"nullif\"(1,1)", Expect::Err("42883", "function nullif(integer, integer) does not exist", "", "No function matches the given name and argument types. You might need to add explicit type casts.")),
        // §2.4, draft 4 (card C-2k): a common column of NATURAL that names two columns of one
        // input, and one that is not common and repeats.
        ("postgres", DEFAULT_PATH, "SELECT * FROM (SELECT 1 AS a, 2 AS a) x NATURAL JOIN t", Expect::Err("42702", "common column name \"a\" appears more than once in left table", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM (SELECT 1 AS b, 2 AS b, 3 AS a) x NATURAL JOIN u", Expect::Outputs(&[("a", "integer"), ("b", "integer"), ("b", "integer"), ("d", "text")])),
        // §2.6, draft 4 (card C-2k): a constant item of a lone SELECT's ORDER BY or GROUP BY.
        // An integer is a position, read through parentheses and leading minuses as PG17's
        // grammar reads it; any other constant is 42601 (PG17 `findTargetlistEntrySQL92`).
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY 'x'", Expect::Err("42601", "non-integer constant in ORDER BY", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY -1", Expect::Err("42P10", "ORDER BY position -1 is not in select list", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY 'x'", Expect::Err("42601", "non-integer constant in GROUP BY", "", "")),
        // C-2i's Q10 pair (§2.6; verdict C-2k, row 10; PG 17.11, observed): a constant GROUP BY
        // item is no expression when the select list holds the same constant.
        ("postgres", DEFAULT_PATH, "SELECT 'y' FROM t GROUP BY 'y'", Expect::Err("42601", "non-integer constant in GROUP BY", "", "")),
        // By the rule; not observed (PG17 `findTargetlistEntrySQL92`, which takes a constant
        // that is not an integer for a position and fails with 42601, a negative or zero one
        // being a position outside the list): card C-2k, D-2 and T-6.
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY 1.5", Expect::Err("42601", "non-integer constant in ORDER BY", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY NULL", Expect::Err("42601", "non-integer constant in ORDER BY", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY true", Expect::Err("42601", "non-integer constant in ORDER BY", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY -1", Expect::Err("42P10", "GROUP BY position -1 is not in select list", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY 0", Expect::Err("42P10", "GROUP BY position 0 is not in select list", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY 1.5", Expect::Err("42601", "non-integer constant in GROUP BY", "", "")),
        // §2.6, draft 4 (card C-2k): a constant of the ORDER BY of a VALUES list or of a set
        // operation, and an item bound first over the output columns with its own faults.
        ("postgres", DEFAULT_PATH, "VALUES (1) ORDER BY 'x'", Expect::Err("42601", "non-integer constant in ORDER BY", "", "")),
        ("postgres", DEFAULT_PATH, "VALUES (1) ORDER BY zz + count(*)", Expect::Err("42703", "column \"zz\" does not exist", "", "")),
        ("postgres", DEFAULT_PATH, "VALUES (1) ORDER BY column1 + now()", Expect::Err("42883", "operator does not exist: integer + timestamp with time zone", "", "No operator matches the given name and argument types. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY count(zz)", Expect::Err("42703", "column \"zz\" does not exist", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY a + now()", Expect::Err("42883", "operator does not exist: integer + timestamp with time zone", "", "No operator matches the given name and argument types. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY a + count(*)", Expect::Err("0A000", "invalid UNION/INTERSECT/EXCEPT ORDER BY clause", "Only result column names can be used, not expressions or functions.", "Add the expression/function to every SELECT, or move the UNION into a FROM clause.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY 'x'", Expect::Err("42601", "non-integer constant in ORDER BY", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY -1", Expect::Err("42P10", "ORDER BY position -1 is not in select list", "", "")),
        // §2.6, draft 4 (card C-2k; verdict C-2k, R3; PG 17.11, observed): PG17 folds a sign
        // into a number alone, so a signed string, NULL or boolean is an operator call over an
        // unknown constant, an expression of the clause and no constant item.
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY -'x'", Expect::Err("42725", "operator is not unique: - unknown", "", "Could not choose a best candidate operator. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY +'x'", Expect::Err("22P02", "invalid input syntax for type double precision: \"x\"", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY -'1'", Expect::Err("42725", "operator is not unique: - unknown", "", "Could not choose a best candidate operator. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY +'1'", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY -NULL", Expect::Err("42725", "operator is not unique: - unknown", "", "Could not choose a best candidate operator. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY +NULL", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY -true", Expect::Err("42883", "operator does not exist: - boolean", "", "No operator matches the given name and argument types. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY +true", Expect::Err("42883", "operator does not exist: + boolean", "", "No operator matches the given name and argument types. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY a, +'1'", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY a, +NULL", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY a, -NULL", Expect::Err("42725", "operator is not unique: - unknown", "", "Could not choose a best candidate operator. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY a, -'x'", Expect::Err("42725", "operator is not unique: - unknown", "", "Could not choose a best candidate operator. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY a, -true", Expect::Err("42883", "operator does not exist: - boolean", "", "No operator matches the given name and argument types. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "VALUES (1) ORDER BY +'1'", Expect::Outputs(&[("column1", "integer")])),
        ("postgres", DEFAULT_PATH, "VALUES (1) ORDER BY +NULL", Expect::Outputs(&[("column1", "integer")])),
        ("postgres", DEFAULT_PATH, "VALUES (1) ORDER BY -'x'", Expect::Err("42725", "operator is not unique: - unknown", "", "Could not choose a best candidate operator. You might need to add explicit type casts.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY +'1'", Expect::Err("0A000", "invalid UNION/INTERSECT/EXCEPT ORDER BY clause", "Only result column names can be used, not expressions or functions.", "Add the expression/function to every SELECT, or move the UNION into a FROM clause.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY +NULL", Expect::Err("0A000", "invalid UNION/INTERSECT/EXCEPT ORDER BY clause", "Only result column names can be used, not expressions or functions.", "Add the expression/function to every SELECT, or move the UNION into a FROM clause.")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t UNION SELECT a FROM u ORDER BY -true", Expect::Err("42883", "operator does not exist: - boolean", "", "No operator matches the given name and argument types. You might need to add explicit type casts.")),
        // A constant in parentheses is the constant, of which PG17's grammar keeps no node
        // (PG 17.11, observed).
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY ('x')", Expect::Err("42601", "non-integer constant in ORDER BY", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t ORDER BY ((NULL))", Expect::Err("42601", "non-integer constant in ORDER BY", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t GROUP BY a, ('x')", Expect::Err("42601", "non-integer constant in GROUP BY", "", "")),
        // §2.4 and §2.6, draft 4 (card C-2k; verdict C-2k, R1; PG 17.11, observed): a merged
        // column that is one plain column of the merged type is that column wherever it is read,
        // as PG17's parser keeps the input's Var for it. Over a chain of joins the merged column
        // and a qualified copy of it are one grouping column, and to DISTINCT one item.
        ("postgres", DEFAULT_PATH, "SELECT t.a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT t.a, count(*) FROM t LEFT JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a", Expect::Outputs(&[("a", "integer"), ("count", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT t.a FROM t NATURAL JOIN u NATURAL JOIN u u2 GROUP BY a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT t.a FROM t JOIN u USING (a) JOIN u u2 USING (a) JOIN u u3 USING (a) GROUP BY a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT t.a + 1 FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY a", Expect::Outputs(&[("?column?", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT t.a + 1 FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY a + 1", Expect::Outputs(&[("?column?", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a + 1 FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY t.a + 1", Expect::Outputs(&[("?column?", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY a HAVING t.a > 0", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY a ORDER BY t.a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY 1 ORDER BY t.a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT (SELECT t.a) FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a::text FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY t.a::text", Expect::Outputs(&[("a", "text")])),
        ("postgres", DEFAULT_PATH, "SELECT DISTINCT t.a AS x FROM t JOIN u USING (a) JOIN u u2 USING (a) ORDER BY a", Expect::Outputs(&[("x", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT DISTINCT a FROM t JOIN u USING (a) JOIN u u2 USING (a) ORDER BY t.a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT DISTINCT t.a + 1 FROM t JOIN u USING (a) JOIN u u2 USING (a) ORDER BY a + 1", Expect::Outputs(&[("?column?", "integer")])),
        // The column the merged column is, is the copy its join kind reads: the first join's, so
        // the right input's own copy of it is not grouped with it.
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY t.a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t NATURAL JOIN u NATURAL JOIN u u2 GROUP BY a, b, c, d", Expect::Outputs(&[("a", "integer"), ("d", "text"), ("b", "text"), ("c", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY t.a, b, c, u.d, u2.d", Expect::Outputs(&[("a", "integer"), ("b", "text"), ("c", "bigint"), ("d", "text"), ("d", "text")])),
        ("postgres", DEFAULT_PATH, "SELECT u.a FROM t RIGHT JOIN u USING (a) RIGHT JOIN u u2 USING (a) GROUP BY a", Expect::Err("42803", "column \"u.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT u.a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY a", Expect::Err("42803", "column \"u.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT t.a, u.a, u2.a FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY t.a, u.a, u2.a", Expect::Outputs(&[("a", "integer"), ("a", "integer"), ("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT t.b FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY a", Expect::Err("42803", "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a AS x FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY x", Expect::Outputs(&[("x", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT t.a AS x FROM t JOIN u USING (a) JOIN u u2 USING (a) GROUP BY x ORDER BY a", Expect::Outputs(&[("x", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT t.a FROM t JOIN (SELECT a::int8 AS a FROM u) v USING (a) JOIN u u2 USING (a) GROUP BY a", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a::int8 FROM t JOIN (SELECT a::int8 AS a FROM u) v USING (a) GROUP BY a", Expect::Outputs(&[("a", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT u.a FROM (t JOIN u USING (a)) JOIN u u2 USING (a) GROUP BY a", Expect::Err("42803", "column \"u.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT u2.a FROM u u2 JOIN (t JOIN u USING (a)) USING (a) GROUP BY a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT count(DISTINCT a) FROM t JOIN u USING (a) JOIN u u2 USING (a)", Expect::Outputs(&[("count", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a) WHERE t.a = a AND a IN (1,2,3)", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT v.a FROM t JOIN (SELECT a::int8 AS a FROM u) v USING (a) JOIN u u2 USING (a) GROUP BY a", Expect::Outputs(&[("a", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT t.a FROM u u2 RIGHT JOIN (t JOIN u USING (a)) USING (a) GROUP BY a", Expect::Outputs(&[("a", "integer")])),
        // A merged column that stays a reference (a COALESCE over a FULL join) is grouped with its
        // expansion: the grouping check equates a reference with the expression it reads, as PG17
        // flattens the join variable there, and not with one of the columns it reads.
        ("postgres", DEFAULT_PATH, "SELECT COALESCE(t.a, u.a) FROM t FULL JOIN u USING (a) GROUP BY a", Expect::Outputs(&[("coalesce", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY t.a, u.a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT COALESCE(t.a, u.a) FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a", Expect::Outputs(&[("coalesce", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY COALESCE(t.a, u.a)", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY t.a", Expect::Err("42803", "column \"u.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        // DISTINCT equates nothing: the reference is not the COALESCE it reads (42P10).
        ("postgres", DEFAULT_PATH, "SELECT DISTINCT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) ORDER BY COALESCE(t.a, u.a)", Expect::Err("42P10", "for SELECT DISTINCT, ORDER BY expressions must appear in select list", "", "")),
        // The same in HAVING and ORDER BY, and through a longer chain; a column of the expansion
        // read alone is not the reference (PG 17.11, observed by the rework).
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a HAVING COALESCE(t.a, u.a) > 0", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a ORDER BY COALESCE(t.a, u.a)", Expect::Outputs(&[("a", "integer")])),
        // Verdict C-2k's list for card C-2l (its "Card C-2l", items 5 and 6) and its follow-up
        // C-2k-F9: the grouping check over the keys card C-2l rewrites. The first is the row
        // above by position: a `SelectItem` key whose expression is a reference to a join's
        // merged column is equated with its expansion (`Binder::grouped_same`), where
        // `Expr::same_as` would give 42803 `"t.a"`. The next four have `Expr` keys alone, no
        // referred select item, so card C-2l moves none of them. The second and the third
        // tell apart the C-2k gate's uncaught mutants N6 (GROUPED-SAME-FIRST-CHILD-ONLY) and
        // N4 (UNCONVERTED-PASSES-CONVERSIONS), each of which binds its statement. The fourth
        // is the statement card C-2l's Work names beside them: the select item is a
        // reference to the second join's merged column, which reads the first join's
        // converted to bigint, and the key is `v.a` alone. The last is verdict C-2k's own N7
        // statement (PART-ARGUMENTS-NOT-MET), the one that mutant binds: the fourth stays
        // 42803 under it, so it is no proof against N7. PG 17.11 and the base: the first,
        // the second, the third and the last
        // (`~/.cache/nv3-review/regate-C-2k/pg/g5.out` @@7, @@0, @@3 and @@2, and
        // `probe/g5.P.out`); the fourth at the base and here, not run on 17.11 for this
        // card.
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY 1 ORDER BY COALESCE(t.a, u.a)", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a + 2 FROM t GROUP BY a + 1", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT COALESCE(t.a, u.a) FROM t FULL JOIN u USING (a) LEFT JOIN (SELECT n AS a FROM tv) w USING (a) LEFT JOIN u u3 USING (a) GROUP BY a", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN (SELECT a::int8 AS a FROM u) v USING (a) LEFT JOIN u u2 USING (a) GROUP BY v.a", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN (SELECT a::int8 AS a FROM u) v USING (a) LEFT JOIN u u2 USING (a) GROUP BY v.a", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a HAVING t.a > 0", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a ORDER BY t.a", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT u2.a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a", Expect::Err("42803", "column \"u2.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY a", Expect::Err("42803", "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) GROUP BY COALESCE(t.a, u.a)", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) GROUP BY t.a", Expect::Err("42803", "column \"u.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT DISTINCT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) ORDER BY a", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT COALESCE(t.a, u.a) FROM t FULL JOIN u USING (a) FULL JOIN u u2 USING (a) GROUP BY a", Expect::Err("42803", "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function", "", "")),
        // A reference is converted to the enclosing join's common type as a plain copy is (PG17
        // `buildMergedJoinVar` coerces the inner join's Var): here the FULL join's column, bigint,
        // to numeric.
        ("postgres", DEFAULT_PATH, "SELECT a FROM t FULL JOIN (SELECT a::int8 AS a FROM u) v USING (a) JOIN (SELECT n AS a FROM tv) w USING (a)", Expect::Outputs(&[("a", "numeric")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t JOIN (SELECT a::int8 AS a FROM u) v USING (a) JOIN u u2 USING (a) GROUP BY v.a", Expect::Outputs(&[("a", "bigint")])),
        // §2.6, draft 4 (card C-2k): a clause written after a parenthesized query is that
        // query's, and one that the query already holds is a second clause (PG17
        // `insertSelectOptions`).
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t) ORDER BY a DESC", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t ORDER BY a) ORDER BY a", Expect::Err("42601", "multiple ORDER BY clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t LIMIT 1) LIMIT 1", Expect::Err("42601", "multiple LIMIT clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t OFFSET 1) OFFSET 1", Expect::Err("42601", "multiple OFFSET clauses not allowed", "", "")),
        // By the rule; not observed (PG17 `insertSelectOptions`: a FETCH is a LIMIT, a clause
        // written after nested parentheses of one SELECT is that SELECT's, and in each query
        // OFFSET is checked before LIMIT): card C-2k, D-3 and T-6.
        ("postgres", DEFAULT_PATH, "((SELECT a FROM t) LIMIT 1) LIMIT 1", Expect::Err("42601", "multiple LIMIT clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t LIMIT 1) FETCH FIRST 1 ROWS ONLY", Expect::Err("42601", "multiple LIMIT clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t FETCH FIRST 1 ROWS ONLY) LIMIT 1", Expect::Err("42601", "multiple LIMIT clauses not allowed", "", "")),
        // §2.6, draft 4 (card C-2k; verdict C-2k, R4 and R5; PG 17.11, observed): a second
        // clause over nested parentheses. PG17's `insertSelectOptions` runs once per query,
        // the innermost first, and in each tests ORDER BY, then OFFSET, then LIMIT, so the
        // conflict of the innermost query is named: an inner ORDER BY one outranks a LIMIT
        // written outside it, and with a LIMIT and an OFFSET on both it is the OFFSET.
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t LIMIT 1 OFFSET 1) LIMIT 1 OFFSET 1", Expect::Err("42601", "multiple OFFSET clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "((SELECT a FROM t LIMIT 1 OFFSET 1) LIMIT 1) OFFSET 1", Expect::Err("42601", "multiple LIMIT clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "((SELECT a FROM t LIMIT 1 OFFSET 1) OFFSET 1) LIMIT 1", Expect::Err("42601", "multiple OFFSET clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "((SELECT a FROM t ORDER BY a LIMIT 1) ORDER BY a) LIMIT 1", Expect::Err("42601", "multiple ORDER BY clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "(((SELECT a FROM t ORDER BY a) ORDER BY a) LIMIT 1) LIMIT 1", Expect::Err("42601", "multiple ORDER BY clauses not allowed", "", "")),
        // The same rule a level deeper: the inner query's clause that stands is one the outer
        // one is not a second of (the gate's O10 read one level of parentheses).
        ("postgres", DEFAULT_PATH, "((SELECT a FROM t LIMIT 1) OFFSET 1) LIMIT 1", Expect::Err("42601", "multiple LIMIT clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "((SELECT a FROM t OFFSET 1) LIMIT 1) OFFSET 1", Expect::Err("42601", "multiple OFFSET clauses not allowed", "", "")),
        // The same over three clauses, and in the FETCH FIRST form (PG 17.11, observed).
        ("postgres", DEFAULT_PATH, "((SELECT a FROM t ORDER BY a LIMIT 1 OFFSET 1) ORDER BY a) LIMIT 1 OFFSET 1", Expect::Err("42601", "multiple ORDER BY clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "((SELECT a FROM t LIMIT 1 OFFSET 1) OFFSET 1) ORDER BY a LIMIT 1", Expect::Err("42601", "multiple OFFSET clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t OFFSET 1 ROWS FETCH FIRST 1 ROWS ONLY) OFFSET 1 ROWS FETCH FIRST 1 ROWS ONLY", Expect::Err("42601", "multiple OFFSET clauses not allowed", "", "")),
        // By the rule; not observed (PG17 `insertSelectOptions` checks the sort clause
        // before the counts): with a second ORDER BY and a second LIMIT, the ORDER BY's
        // message, as at the base. Card C-2k, D-3 and T-6.
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t ORDER BY a LIMIT 1) ORDER BY a LIMIT 1", Expect::Err("42601", "multiple ORDER BY clauses not allowed", "", "")),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t) LIMIT 1", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t) OFFSET 1", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t) LIMIT 1 OFFSET 1", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t LIMIT 1) OFFSET 1", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "(SELECT a FROM t OFFSET 1) LIMIT 1", Expect::Outputs(&[("a", "integer")])),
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
    // The key is the select item itself (card C-2m, D-2; verdict C-2i, Q6): one
    // binding, the select list's, and none in `Clause::OrderBy`.
    let key = &s.query.as_ref().unwrap().order_by[0].key;
    assert_eq!(
        key,
        &nucleus_sql::OrderKey::SelectItem {
            item: 0,
            ty: nucleus_sql::PgType::bare(nucleus_sql::types::INT4),
        }
    );
    assert_eq!(
        s.column_refs(),
        vec![(0, 1, "a".to_owned(), nucleus_sql::Clause::SelectList)]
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

    // §2.4, draft 3: what the merged column of a USING or NATURAL join reads, as PG17's
    // plans read them (the doc's pairs, observed on 17.11). By join kind: INNER the copy that
    // needs no change (the left one when both or neither need a change), LEFT the left copy,
    // RIGHT the right copy, FULL a COALESCE over both; of the common type and typmod; a copy of
    // another type converted, a copy of the common type with another typmod relabelled.
    let select_list = nucleus_sql::Clause::SelectList;
    let join_on = nucleus_sql::Clause::JoinOn;
    let cast = |sql: &str| -> (String, Vec<(String, u16)>, String) {
        let s = bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        let item = first_item(&s);
        let head = match &item.head {
            Head::Column { .. } => "column".to_owned(),
            Head::Coalesce => "coalesce".to_owned(),
            Head::Cast(cast) => format!("cast {:?}", cast.method),
            other => panic!("{sql}: {other:?}"),
        };
        // The statement's own level only: `column_refs` visits a FROM
        // subquery's select list too (§5.1), and its reads are not the
        // merged column's.
        let level = match &s.query.as_ref().unwrap().body {
            nucleus_sql::SetExpr::Select(select) => select.level,
            _ => panic!("{sql}: not one SELECT"),
        };
        let reads = s
            .column_refs()
            .into_iter()
            .filter(|(_, _, _, c)| *c == select_list)
            .filter(|(rte, _, _, _)| s.range_table[*rte].level == level)
            .map(|(rte, attno, _, _)| (entry_name(&s, rte), attno))
            .collect();
        (head, reads, nucleus_sql::types::format_type(item.ty))
    };
    // Same type: the copy the join kind gives, as it is.
    for (sql, head, reads) in [
        ("SELECT a FROM t JOIN u USING (a)", "column", vec![("t", 1)]),
        (
            "SELECT a FROM t LEFT JOIN u USING (a)",
            "column",
            vec![("t", 1)],
        ),
        (
            "SELECT a FROM t RIGHT JOIN u USING (a)",
            "column",
            vec![("u", 1)],
        ),
        (
            "SELECT a FROM t NATURAL RIGHT JOIN u",
            "column",
            vec![("u", 1)],
        ),
    ] {
        let (found_head, found, ty) = cast(sql);
        assert_eq!(
            (found_head.as_str(), found, ty.as_str()),
            (
                head,
                reads
                    .into_iter()
                    .map(|(n, a)| (n.to_owned(), a))
                    .collect::<Vec<_>>(),
                "integer"
            ),
            "{sql}"
        );
    }
    // FULL: a COALESCE of the left and the right copy, null only where both are.
    for sql in [
        "SELECT a FROM t FULL JOIN u USING (a)",
        "SELECT a FROM t NATURAL FULL JOIN u",
    ] {
        let (head, reads, ty) = cast(sql);
        assert_eq!(
            (head.as_str(), reads, ty.as_str()),
            (
                "coalesce",
                vec![("t".to_owned(), 1), ("u".to_owned(), 1)],
                "integer"
            ),
            "{sql}"
        );
    }
    // With the subquery `(SELECT a::int8 AS a FROM u) v`: INNER reads v's copy, the one that
    // needs no change; LEFT t's copy converted to bigint; RIGHT v's; FULL the COALESCE of t's
    // copy converted and v's copy; each of type bigint.
    let (head, reads, ty) = cast("SELECT a FROM t JOIN (SELECT a::int8 AS a FROM u) v USING (a)");
    assert_eq!(
        (head.as_str(), reads, ty.as_str()),
        ("column", vec![("v".to_owned(), 1)], "bigint")
    );
    let (head, reads, ty) =
        cast("SELECT a FROM t LEFT JOIN (SELECT a::int8 AS a FROM u) v USING (a)");
    assert_eq!(
        (head.as_str(), reads, ty.as_str()),
        ("cast Function", vec![("t".to_owned(), 1)], "bigint")
    );
    let (head, reads, ty) =
        cast("SELECT a FROM (SELECT a::int8 AS a FROM u) v RIGHT JOIN t USING (a)");
    assert_eq!(
        (head.as_str(), reads, ty.as_str()),
        ("cast Function", vec![("t".to_owned(), 1)], "bigint")
    );
    let (head, reads, ty) =
        cast("SELECT a FROM t FULL JOIN (SELECT a::int8 AS a FROM u) v USING (a)");
    assert_eq!(
        (head.as_str(), reads, ty.as_str()),
        (
            "coalesce",
            vec![("t".to_owned(), 1), ("v".to_owned(), 1)],
            "bigint"
        )
    );
    // With `(SELECT n AS a FROM tv) v`, whose copy is numeric(5,2): the common type numeric and
    // the typmod −1, so both copies change. INNER reads t's copy converted (both need a change:
    // the left one); v's copy relabelled when it is the left one, or LEFT's.
    let (head, reads, ty) = cast("SELECT a FROM t JOIN (SELECT n AS a FROM tv) v USING (a)");
    assert_eq!(
        (head.as_str(), reads, ty.as_str()),
        ("cast Function", vec![("t".to_owned(), 1)], "numeric")
    );
    for sql in [
        "SELECT a FROM (SELECT n AS a FROM tv) v JOIN t USING (a)",
        "SELECT a FROM (SELECT n AS a FROM tv) v LEFT JOIN t USING (a)",
    ] {
        let (head, reads, ty) = cast(sql);
        assert_eq!(
            (head.as_str(), reads, ty.as_str()),
            ("cast Relabel", vec![("v".to_owned(), 1)], "numeric"),
            "{sql}"
        );
    }
    let (head, reads, ty) = cast("SELECT a FROM t FULL JOIN (SELECT n AS a FROM tv) v USING (a)");
    assert_eq!(
        (head.as_str(), reads, ty.as_str()),
        (
            "coalesce",
            vec![("t".to_owned(), 1), ("v".to_owned(), 1)],
            "numeric"
        )
    );
    // The typmod: the copies' when both are of the common type with the same typmod, else −1.
    let (head, reads, ty) = cast("SELECT v FROM tv JOIN (SELECT v FROM tv) w USING (v)");
    assert_eq!(
        (head.as_str(), reads, ty.as_str()),
        ("column", vec![("tv".to_owned(), 1)], "character varying(3)")
    );
    let (head, reads, ty) =
        cast("SELECT v FROM tv JOIN (SELECT v::varchar(5) AS v FROM tv) w USING (v)");
    assert_eq!(
        (head.as_str(), reads, ty.as_str()),
        (
            "cast Relabel",
            vec![("tv".to_owned(), 1)],
            "character varying"
        )
    );
    // A plain copy keeps its relation and attribute number in the output column; a converted,
    // relabelled or COALESCE one has neither (RowDescription's table OID and column number).
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a FROM t JOIN u USING (a)",
    )
    .unwrap();
    assert!(s.outputs[0].relation.is_some() && s.outputs[0].attno == Some(1));
    // Card C-2k, D-1 (§1.1 item 4): a reference to a join's merged column has neither, as a
    // converted or COALESCE one has neither.
    for sql in [
        "SELECT a FROM t FULL JOIN u USING (a)",
        "SELECT a FROM t LEFT JOIN (SELECT a::int8 AS a FROM u) v USING (a)",
        "SELECT a FROM t FULL JOIN u u0 USING (a) LEFT JOIN u u1 USING (a)",
    ] {
        let s = bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        assert!(
            s.outputs[0].relation.is_none() && s.outputs[0].attno.is_none(),
            "{sql}"
        );
    }
    // Verdict C-2k, R2 (§1.1 item 4; PG 17.11's RowDescription, read on the wire): the output
    // column of a merged column that is one plain column names that table and its attribute
    // number over a chain of joins, as over one join, for `*` as for a name; one that stays a
    // reference, over a FULL join, has neither.
    let placed = |sql: &str| -> Vec<(Option<nucleus_sql::CatalogId>, Option<u16>)> {
        let s = bind(&c, "postgres", DEFAULT_PATH, sql).unwrap();
        s.outputs
            .iter()
            .map(|output| (output.relation, output.attno))
            .collect()
    };
    let (t, u) = (
        Some(support::relation_id(&c, support::PUBLIC, "t")),
        Some(support::relation_id(&c, support::PUBLIC, "u")),
    );
    assert_eq!(
        placed("SELECT a FROM t JOIN u USING (a) JOIN u u2 USING (a)"),
        vec![(t, Some(1))]
    );
    assert_eq!(
        placed("SELECT a FROM t LEFT JOIN u USING (a) LEFT JOIN u u2 USING (a)"),
        vec![(t, Some(1))]
    );
    assert_eq!(
        placed("SELECT a FROM pt x0 RIGHT JOIN t x1 USING (a) LEFT JOIN t x2 USING (a)"),
        vec![(t, Some(1))]
    );
    assert_eq!(
        placed("SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a)"),
        vec![(None, None)]
    );
    assert_eq!(
        placed("SELECT * FROM t JOIN u USING (a) JOIN u u2 USING (a)"),
        vec![
            (t, Some(1)),
            (t, Some(2)),
            (t, Some(3)),
            (u, Some(2)),
            (u, Some(2))
        ]
    );
    // The first column of `*` over that FULL chain is a reference's: neither (the gate's O6).
    assert_eq!(
        placed("SELECT * FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a)")[..1],
        vec![(None, None)]
    );
    // The comparison of each common column, `l = r`, is an operator call resolved by §3.5 and
    // recorded with its implementing function; so is each cast the merged column needs where
    // it is read (C-2b's record reads these from the bound statement).
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM t JOIN u USING (a)",
    )
    .unwrap();
    assert_eq!(
        refs_in(&s, join_on),
        vec![("t".to_owned(), 1), ("u".to_owned(), 1)]
    );
    assert_eq!(functions(&s), vec![("=".to_owned(), "int4eq".to_owned())]);
    // The statement's walk visits each FROM subquery's query after the
    // statement's own expressions, by range-table order (§5.1: every column
    // the statement reads; the query is kept in its entry, §4): the select
    // list reads s's first output, then the subquery's WHERE and select list
    // read t's `a` and `c`.
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT s.b FROM (SELECT a + 1 AS b, c FROM t WHERE a > 1) s",
    )
    .unwrap();
    assert_eq!(
        s.column_refs()
            .into_iter()
            .map(|(rte, attno, name, clause)| {
                (entry_name(&s, rte), attno, name, format!("{clause:?}"))
            })
            .collect::<Vec<_>>(),
        vec![
            ("s".to_owned(), 1, "b".to_owned(), "SelectList".to_owned()),
            ("t".to_owned(), 1, "a".to_owned(), "Where".to_owned()),
            ("t".to_owned(), 1, "a".to_owned(), "SelectList".to_owned()),
            ("t".to_owned(), 3, "c".to_owned(), "SelectList".to_owned()),
        ]
    );
    // Nested: each once, the inner subquery's entry before the outer's.
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM (SELECT b FROM (SELECT b FROM t WHERE b = 'x') s1) s2",
    )
    .unwrap();
    assert_eq!(
        s.column_refs()
            .into_iter()
            .map(|(rte, _, _, _)| entry_name(&s, rte))
            .collect::<Vec<_>>(),
        vec![
            "s2".to_owned(),
            "t".to_owned(),
            "t".to_owned(),
            "s1".to_owned()
        ]
    );
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM tv JOIN (SELECT v FROM tv) w USING (v)",
    )
    .unwrap();
    assert_eq!(functions(&s), vec![("=".to_owned(), "texteq".to_owned())]);
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT 1 FROM t JOIN (SELECT n AS a FROM tv) v USING (a)",
    )
    .unwrap();
    assert_eq!(
        functions(&s),
        vec![
            ("=".to_owned(), "numeric_eq".to_owned()),
            ("cast".to_owned(), "numeric".to_owned())
        ]
    );
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
    )
    .unwrap();
    assert_eq!(functions(&s), vec![("=".to_owned(), "int48eq".to_owned())]);
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a) JOIN t w USING (a)",
    )
    .unwrap();
    assert_eq!(
        functions(&s),
        vec![
            ("=".to_owned(), "int48eq".to_owned()),
            ("=".to_owned(), "int84eq".to_owned()),
            ("cast".to_owned(), "int8".to_owned()),
        ]
    );
    // The join's entry names both inputs' copies of each common column (§1.1).
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT 1 FROM t JOIN u USING (a)",
    )
    .unwrap();
    assert!(matches!(
        &s.range_table[2].kind,
        RteKind::Join { kind: nucleus_sql::JoinKind::Inner, left: 0, right: 1, using }
            if using.len() == 1
                && using[0].name == "a"
                && using[0].left == (nucleus_sql::UsingCopy::Column { rte: 0, attno: 1 })
                && using[0].right == (nucleus_sql::UsingCopy::Column { rte: 1, attno: 1 })
    ));
    // A join's ON condition sees the join's two inputs, never its FROM clause's other items
    // (PG17 transforms it over the join's own namespace; observed on 17.11 by the rework).
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM u, t JOIN pt ON d = 'x'",
        Expect::Err("42703", "column \"d\" does not exist", "", ""),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM u, t JOIN pt ON u.d = 'x'",
        Expect::Err(
            "42P01",
            "invalid reference to FROM-clause entry for table \"u\"",
            "There is an entry for table \"u\", but it cannot be referenced from this part of the query.",
            "",
        ),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM u CROSS JOIN t JOIN pt ON d = 'x'",
        Expect::Outputs(&[
            ("a", "integer"),
            ("d", "text"),
            ("a", "integer"),
            ("b", "text"),
            ("c", "bigint"),
            ("a", "integer"),
            ("b", "integer"),
        ]),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM s2.t, (t JOIN u ON t.a = u.a)",
        Expect::Outputs(&[
            ("x", "integer"),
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
        "SELECT * FROM s2.t JOIN t ON true JOIN u ON t.a = u.a",
        Expect::Err("42P09", "table reference \"t\" is ambiguous", "", ""),
    );
    // `q.*` is the item's own columns, a join's input included; through three parts too.
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT t.a, u.a, t.*, u.* FROM t JOIN u USING (a)",
        Expect::Outputs(&[
            ("a", "integer"),
            ("a", "integer"),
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
        "SELECT public.t.* FROM t x",
        Expect::Err(
            "42P01",
            "invalid reference to FROM-clause entry for table \"t\"",
            "",
            "Perhaps you meant to reference the table alias \"x\".",
        ),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT t.* FROM s2.t, t",
        Expect::Err("42P09", "table reference \"t\" is ambiguous", "", ""),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT s2.t.* FROM s2.t, t",
        Expect::Outputs(&[("x", "integer")]),
    );
    // A reference of three parts through a FROM subquery that cannot see its sibling.
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT * FROM t, (SELECT public.t.a) s",
        Expect::Err(
            "42P01",
            "invalid reference to FROM-clause entry for table \"t\"",
            "There is an entry for table \"t\", but it cannot be referenced from this part of the query.",
            "To reference that table, you must mark this subquery with LATERAL.",
        ),
    );
    // The common column is exposed once: an unqualified name is not ambiguous, and each
    // input's copy stays reachable; `*` gives it first.
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a FROM t JOIN (SELECT a::int8 AS a FROM u) v USING (a) JOIN (SELECT a AS a FROM pt) w USING (a)",
        Expect::Outputs(&[("a", "bigint")]),
    );
    // Card C-2k, D-1 (§2.6; §1.1, §1.3): a copy that is another join's merged column is a
    // reference to it, a column reference of the input join's entry, so a chain of joins binds
    // to one node per join, unless the inner merged column is one plain column (verdict C-2k,
    // R1), as here: the first join's is `v`'s own column. That column, as a reference would be,
    // is converted to the enclosing join's common type as a plain copy is (PG17
    // `buildMergedJoinVar` coerces the inner join's Var): here bigint to numeric.
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a FROM t JOIN (SELECT a::int8 AS a FROM u) v USING (a) JOIN (SELECT n AS a FROM tv) w USING (a)",
        Expect::Outputs(&[("a", "numeric")]),
    );
    // The grouping check walks an expression left to right (§2.6; verdict C-2k, R5; PG
    // 17.11, observed): the first column met that is ungrouped is the one named, in an
    // operator's operands and in the copies of a COALESCE.
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a + c FROM t GROUP BY b",
        Expect::Err(
            "42803",
            "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function",
            "",
            "",
        ),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a FROM t FULL JOIN u USING (a) GROUP BY b",
        Expect::Err(
            "42803",
            "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function",
            "",
            "",
        ),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT d FROM u FULL JOIN (SELECT a, d FROM u) u1 USING (a, d) LEFT JOIN (SELECT a, d FROM u) u2 USING (a, d) GROUP BY a",
        Expect::Err(
            "42803",
            "column \"u.d\" must appear in the GROUP BY clause or be used in an aggregate function",
            "",
            "",
        ),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a FROM u FULL JOIN (SELECT a, d FROM u) u1 USING (a, d) LEFT JOIN (SELECT a, d FROM u) u2 USING (a, d) GROUP BY d",
        Expect::Err(
            "42803",
            "column \"u.a\" must appear in the GROUP BY clause or be used in an aggregate function",
            "",
            "",
        ),
    );
    // §2.6's grouping check through a reference (card C-2k, D-1): the reference names no
    // column of its own, and the check walks on through the copies of the merged column it
    // stands for, the left one of a COALESCE first, so the column named is the leftmost of
    // the expansion, as on 17.11 (verdict C-2k, R5, observed; the card's row named the
    // right one). The doc gives no pair of either shape (card C-2k, T-3).
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a FROM t FULL JOIN u u0 USING (a) FULL JOIN u u1 USING (a) GROUP BY u1.a",
        Expect::Err(
            "42803",
            "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function",
            "",
            "",
        ),
    );
    run(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT a FROM t FULL JOIN u USING (a) GROUP BY t.a",
        Expect::Err(
            "42803",
            "column \"u.a\" must appear in the GROUP BY clause or be used in an aggregate function",
            "",
            "",
        ),
    );
    // Verdict C-2k, row 5 (§2.6; PG 17.11, observed): the grouping check walks a reference's
    // expansion left to right and on through each join below it, and names the first column of
    // it that is not grouped. The rows kill the gate's O2 (a COALESCE's left copy unchecked),
    // O17 (a reference found by its name alone), O3 (the walk stopping one join down) and O4
    // (a reference of no level).
    for (sql, message) in [
        (
            "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY u.a",
            "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
        (
            "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) GROUP BY t.a",
            "column \"u.a\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
        (
            "SELECT a FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a) JOIN u u3 USING (a) GROUP BY b",
            "column \"t.a\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
        (
            "SELECT a FROM t LEFT JOIN u USING (a) FULL JOIN u u2 USING (a) LEFT JOIN u u3 USING (a) GROUP BY t.a",
            "column \"u2.a\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
        (
            "SELECT b, (SELECT count(a) FROM (SELECT 1 AS z) s) FROM t FULL JOIN u USING (a) LEFT JOIN u u2 USING (a)",
            "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
        ),
    ] {
        run(
            &c,
            "postgres",
            DEFAULT_PATH,
            sql,
            Expect::Err("42803", message, "", ""),
        );
    }
    // Verdict C-2k, row 6 (§1.1 item 3; the gate's O5): a reference carries the attribute number
    // of its own column as the join's entry lists it, not the entry's first column's. Over a
    // `USING (a, d)` chain whose `d` stays a reference (a relabelling of the left copy), the
    // reference to `d` that `SELECT d` reads carries `d`'s number in the inner join's entry, 2,
    // beside `u2`'s own `d`.
    let s = bind(
        &c,
        "postgres",
        DEFAULT_PATH,
        "SELECT d FROM (SELECT a, d::varchar(9) AS d FROM u) u0 LEFT JOIN (SELECT a, d FROM u) u1 USING (a, d) FULL JOIN (SELECT a, d FROM u) u2 USING (a, d)",
    )
    .unwrap();
    // The statement's own level only: the FROM subqueries' select lists read `u`'s columns.
    let nucleus_sql::SetExpr::Select(select) = &s.query.as_ref().unwrap().body else {
        panic!("not one SELECT");
    };
    let level = select.level;
    let names = rte_names(&s);
    assert_eq!(
        s.column_refs()
            .into_iter()
            .filter(|(_, _, _, clause)| *clause == select_list)
            .filter(|(rte, _, _, _)| s.range_table[*rte].level == level)
            .map(|(rte, attno, name, _)| (names[rte].clone(), attno, name))
            .collect::<Vec<_>>(),
        vec![
            ("<join>".to_owned(), 2, "d".to_owned()),
            ("u2".to_owned(), 2, "d".to_owned())
        ]
    );
}

/// `t_order_positions` (card C-2m; §2.6): an integer of ORDER BY or GROUP BY
/// is an output column, a wildcard's columns counted (verdict C-2i, follow-up
/// C-2i-F4). At the card's base a position counted the select list as written,
/// so each statement below with a wildcard was 42P10, or read another column.
#[test]
fn t_order_positions() {
    const I: &str = "integer";
    let c = MemCatalog::new();
    for (sql, expected) in [
        // 17.11: `~/.cache/nv3-review/regate2-C-2i/pg/g3.out` W1, whose plan
        // sorts by `b`, W2, W3 and D1; `g2.out` W1 and W4.
        (
            "SELECT *, a AS x FROM t ORDER BY 2",
            Expect::Outputs(&[("a", I), ("b", "text"), ("c", "bigint"), ("x", I)]),
        ),
        (
            "SELECT *, -a AS x FROM t ORDER BY 4",
            Expect::Outputs(&[("a", I), ("b", "text"), ("c", "bigint"), ("x", I)]),
        ),
        (
            "SELECT * FROM t ORDER BY 2",
            Expect::Outputs(&[("a", I), ("b", "text"), ("c", "bigint")]),
        ),
        (
            "SELECT DISTINCT *, a AS x FROM t ORDER BY 2",
            Expect::Outputs(&[("a", I), ("b", "text"), ("c", "bigint"), ("x", I)]),
        ),
        (
            "SELECT *, (SELECT a FROM u LIMIT 1) AS x FROM t ORDER BY 2",
            Expect::Outputs(&[("a", I), ("b", "text"), ("c", "bigint"), ("x", I)]),
        ),
        (
            "SELECT *, 1 AS z FROM t ORDER BY 5",
            Expect::Err("42P10", "ORDER BY position 5 is not in select list", "", ""),
        ),
        // `~/.cache/nv3-review/c2i-escalate/E2.md` O9 and O10.
        (
            "SELECT DISTINCT (SELECT a FROM u LIMIT 1) FROM t ORDER BY 1",
            Expect::Outputs(&[("a", I)]),
        ),
        (
            "SELECT (SELECT a FROM u LIMIT 1) FROM t ORDER BY 2",
            Expect::Err("42P10", "ORDER BY position 2 is not in select list", "", ""),
        ),
        // `g3.out` G1 and G2; `g2.out` X03 and X01.
        (
            "SELECT t.*, a AS x FROM t GROUP BY 1, 2, 3",
            Expect::Outputs(&[("a", I), ("b", "text"), ("c", "bigint"), ("x", I)]),
        ),
        (
            "SELECT u.*, count(*) FROM u GROUP BY 1, 2",
            Expect::Outputs(&[("a", I), ("d", "text"), ("count", "bigint")]),
        ),
        (
            "SELECT *, 1 FROM t GROUP BY a, b, c, 4",
            Expect::Outputs(&[("a", I), ("b", "text"), ("c", "bigint"), ("?column?", I)]),
        ),
        (
            "SELECT * FROM t GROUP BY 1",
            Expect::Err(
                "42803",
                "column \"t.b\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        // `~/.cache/nv3-review/C-2m-probes/q1.out` @@12 and @@6: a wildcard's
        // own fault comes before the group clause's.
        (
            "SELECT * FROM t GROUP BY 1, 2",
            Expect::Err(
                "42803",
                "column \"t.c\" must appear in the GROUP BY clause or be used in an aggregate function",
                "",
                "",
            ),
        ),
        // By the rule, 17.11 not asked (UNMEASURED): the target list's own
        // faults come from left to right, a wildcard's among them, as at the
        // card's base.
        (
            "SELECT zz, q.* FROM t",
            Expect::Err("42703", "column \"zz\" does not exist", "", ""),
        ),
        (
            "SELECT q.*, zz FROM t",
            Expect::Err("42P01", "missing FROM-clause entry for table \"q\"", "", ""),
        ),
        (
            "SELECT zz.* FROM t GROUP BY 1",
            Expect::Err(
                "42P01",
                "missing FROM-clause entry for table \"zz\"",
                "",
                "",
            ),
        ),
    ] {
        run(&c, "postgres", DEFAULT_PATH, sql, expected);
    }
}
