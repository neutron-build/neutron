//! I-BIND-LIMITS in double form (card C-2a; docs/C-2-binder.md §1.3): the
//! doc's pairs, each on a thread of the stack §1.3 gives. The operator-depth
//! pairs run on a 2 MiB thread; the nesting pairs on a 16 MiB thread in a
//! debug build and a 2 MiB one in a release build; and the binding of the
//! 10,000-`+` statement once more alone on a 512 KiB thread, its parse tree
//! made and dropped on a 2 MiB one. An overflow ends the process, which
//! fails the run. Card C-2q adds the chains whose grouping it changes, and
//! NOT EXISTS nested. Card C-2r adds `t_stack_shapes`: chains at the operator
//! limit on a 2 MiB thread in both builds, and the statements that need the most
//! stack on one of `MIN_STACK`, the stack the crate asks its callers for. Run it
//! with `GLIBC_TUNABLES=glibc.pthread.stack_cache_size=0`: glibc otherwise gives a
//! small thread the larger stack of one that ended.

// Test code: its helpers may unwrap and panic (PLAN-v3 §6.1).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_sql::parse::{MIN_STACK, operator_depth};
use nucleus_sql::{BindInput, Head, Parsed, PgDialect, RteKind, parse};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Tokenizer;
use support::{DEFAULT_PATH, MemCatalog, parts};

const MIB: usize = 1024 * 1024;
const OPERATOR_DETAIL: &str = "The statement nests operators more than 10000 deep.";
const NESTING_DETAIL: &str = "The statement nests more deeply than the parser allows.";

fn repeated(count: usize, text: &str) -> String {
    text.repeat(count)
}

/// Run `f` on a thread with `stack` bytes of stack and return what it returned.
fn on_thread<T: Send + 'static>(stack: usize, f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(stack)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap()
}

/// Bind one statement on a thread of `stack` bytes.
fn bind_on(
    c: &MemCatalog,
    stack: usize,
    sql: &str,
) -> Result<usize, (String, String, Option<String>, Option<String>)> {
    let c = c.clone();
    let sql = sql.to_owned();
    on_thread(stack, move || {
        let parsed = parse(&sql).map_err(|e| parts(&e))?;
        let input = BindInput {
            role: "postgres",
            database: "postgres",
            search_path: DEFAULT_PATH,
            catalog: &c,
            param_types: &[],
        };
        match parsed.bind(0, &input) {
            Ok(statement) => Ok(statement.outputs.len()),
            Err(error) => Err(parts(&error)),
        }
    })
}

/// The refusal a pair names: 54001, its message and its DETAIL.
fn assert_refused(
    found: Result<usize, (String, String, Option<String>, Option<String>)>,
    detail: &str,
    sql_label: &str,
) {
    let (code, message, found_detail, hint) = found.expect_err(sql_label);
    assert_eq!(code, "54001", "{sql_label}");
    assert_eq!(message, "stack depth limit exceeded", "{sql_label}");
    assert_eq!(found_detail.as_deref(), Some(detail), "{sql_label}");
    assert_eq!(hint, None, "{sql_label}");
}

/// What a bound statement of §1.3's merged-column pair holds, counted on the
/// thread that bound it (card C-2k): its output columns, every expression
/// node, its COALESCE nodes and what each COALESCE's left argument is.
#[derive(Debug, PartialEq, Eq)]
struct Counts {
    /// The output columns.
    outputs: usize,
    /// Every expression node of the statement, its joins' comparisons included.
    nodes: usize,
    /// The `Head::Coalesce` nodes.
    coalesces: usize,
    /// The COALESCE nodes with a COALESCE below them.
    nested: usize,
    /// The COALESCE nodes whose left argument is a column of `t`.
    left_of_t: usize,
    /// The COALESCE nodes whose left argument is a column reference of a join's
    /// range-table entry.
    left_reference: usize,
}

impl Counts {
    /// Count a bound statement.
    fn of(statement: &nucleus_sql::BoundStatement) -> Counts {
        let mut counts = Counts {
            outputs: statement.outputs.len(),
            nodes: 0,
            coalesces: 0,
            nested: 0,
            left_of_t: 0,
            left_reference: 0,
        };
        statement.for_each_expr(&mut |expr| {
            counts.nodes += 1;
            if !matches!(expr.head, Head::Coalesce) {
                return;
            }
            counts.coalesces += 1;
            for arg in &expr.args {
                arg.for_each(&mut |below| {
                    if matches!(below.head, Head::Coalesce) {
                        counts.nested += 1;
                    }
                });
            }
            if let Some(left) = expr.args.first()
                && let Head::Column { rte, .. } = &left.head
                && let Some(entry) = statement.range_table.get(*rte)
            {
                match &entry.kind {
                    RteKind::Relation { name, .. } if name == "t" => counts.left_of_t += 1,
                    RteKind::Join { .. } => counts.left_reference += 1,
                    _ => {}
                }
            }
        });
        counts
    }
}

/// Bind one statement on a thread of `stack` bytes and return its [`Counts`],
/// made there: the statement is bound, counted and dropped on that thread.
fn counts_on(
    c: &MemCatalog,
    stack: usize,
    sql: &str,
) -> Result<Counts, (String, String, Option<String>, Option<String>)> {
    let c = c.clone();
    let sql = sql.to_owned();
    on_thread(stack, move || {
        let parsed = parse(&sql).map_err(|e| parts(&e))?;
        let input = BindInput {
            role: "postgres",
            database: "postgres",
            search_path: DEFAULT_PATH,
            catalog: &c,
            param_types: &[],
        };
        let statement = parsed.bind(0, &input).map_err(|error| parts(&error))?;
        Ok(Counts::of(&statement))
    })
}

fn plus_chain(count: usize) -> String {
    format!("SELECT 1{}", repeated(count, " + 1"))
}

/// `t_bind_limits`: §1.3's pairs.
#[test]
fn t_bind_limits() {
    let c = MemCatalog::new();
    // The operator-depth pairs, on a 2 MiB thread.
    assert_eq!(bind_on(&c, 2 * MIB, &plus_chain(10_000)).unwrap(), 1);
    assert_refused(
        bind_on(&c, 2 * MIB, &plus_chain(10_001)),
        OPERATOR_DETAIL,
        "10,001 +",
    );
    let or_chain = |terms: usize| {
        format!(
            "SELECT count(*) FROM t WHERE a = 0{}",
            repeated(terms - 1, " OR a = 1")
        )
    };
    assert_eq!(bind_on(&c, 2 * MIB, &or_chain(5_000)).unwrap(), 1);
    assert_refused(
        bind_on(&c, 2 * MIB, &or_chain(5_001)),
        OPERATOR_DETAIL,
        "5,001 OR terms",
    );
    let and_groups = |groups: usize| {
        format!(
            "SELECT count(*) FROM t WHERE {}",
            repeated(groups, "(a = 0 AND b = 'x') OR ")
                .trim_end_matches(" OR ")
                .to_owned()
        )
    };
    assert_eq!(bind_on(&c, 2 * MIB, &and_groups(9_998)).unwrap(), 1);
    assert_refused(
        bind_on(&c, 2 * MIB, &and_groups(9_999)),
        OPERATOR_DETAIL,
        "9,999 AND groups",
    );
    let is_null = |count: usize| format!("SELECT a{}", repeated(count, " IS NULL") + " FROM t");
    assert_eq!(bind_on(&c, 2 * MIB, &is_null(10_000)).unwrap(), 1);
    assert_refused(
        bind_on(&c, 2 * MIB, &is_null(10_001)),
        OPERATOR_DETAIL,
        "10,001 IS",
    );
    // Derived from §1.3's list of operator words (the gate's R1): NOTNULL is
    // one, so a statement of 10,000 binds and one of 10,001 is refused before
    // the parser runs, instead of ending the process.
    let not_null = |count: usize| format!("SELECT a{} FROM t", repeated(count, " NOTNULL"));
    assert_eq!(bind_on(&c, 2 * MIB, &not_null(10_000)).unwrap(), 1);
    assert_refused(
        bind_on(&c, 2 * MIB, &not_null(10_001)),
        OPERATOR_DETAIL,
        "10,001 NOTNULL",
    );
    // Each word of §1.3's list is an operator token to the parse step: one
    // between two names gives the statement operator depth 1, and a word of
    // none (an alias) gives 0.
    for word in [
        "AND",
        "OR",
        "XOR",
        "NOT",
        "IS",
        "ISNULL",
        "NOTNULL",
        "LIKE",
        "ILIKE",
        "SIMILAR",
        "RLIKE",
        "REGEXP",
        "GLOB",
        "MATCH",
        "MEMBER",
        "IN",
        "GLOBAL",
        "BETWEEN",
        "OVERLAPS",
        "OPERATOR",
        "DIV",
        "COLLATE",
        "AT",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "MINUS",
    ] {
        let tokens = Tokenizer::new(&PostgreSqlDialect {}, &format!("SELECT a {word} a FROM t"))
            .tokenize_with_location()
            .unwrap();
        assert_eq!(operator_depth(&tokens), 1, "{word}");
    }
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, "SELECT a a, a b FROM t")
        .tokenize_with_location()
        .unwrap();
    assert_eq!(operator_depth(&tokens), 0);
    let subscripts = |count: usize| format!("SELECT a{} FROM t", repeated(count, "[1]"));
    let (code, message, _, _) =
        bind_on(&c, 2 * MIB, &subscripts(5_000)).expect_err("5,000 subscripts");
    assert_eq!(
        (code.as_str(), message.as_str()),
        ("0A000", "not supported yet: subscripts")
    );
    assert_refused(
        bind_on(&c, 2 * MIB, &subscripts(5_001)),
        OPERATOR_DETAIL,
        "5,001 subscripts",
    );
    let both = format!(
        "SELECT (1{}){}",
        repeated(6_000, " + 1"),
        repeated(6_000, " + 1")
    );
    assert_refused(
        bind_on(&c, 2 * MIB, &both),
        OPERATOR_DETAIL,
        "6,000 and 6,000 +",
    );
    // Lists are segments: their length does not raise the depth.
    let in_list = format!(
        "SELECT count(*) FROM t WHERE a IN ({})",
        (0..20_000)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    );
    assert_eq!(bind_on(&c, 2 * MIB, &in_list).unwrap(), 1);
    let insert = format!("INSERT INTO u(a) VALUES (-1){}", repeated(19_999, ", (-1)"));
    assert_eq!(bind_on(&c, 2 * MIB, &insert).unwrap(), 0);
    let case = format!(
        "SELECT CASE{} END FROM t",
        (0..20_000)
            .map(|i| format!(" WHEN a = {i} THEN {i}"))
            .collect::<String>()
    );
    assert_eq!(bind_on(&c, 2 * MIB, &case).unwrap(), 1);
    // Derived from §1.3's rule, for DEPTH-COUNTS-TOTAL read at its site (a
    // comma's reset): commas divide the statement's top-level segments, so
    // two select-list items of 6,000 `+` each have operator depth 6,000 and
    // bind (the doc's 20,000-row INSERT does not tell the two apart, since
    // each row's `-` sits in its own group).
    let two_items = format!(
        "SELECT 1{}, 1{}",
        repeated(6_000, " + 1"),
        repeated(6_000, " + 1")
    );
    assert_eq!(bind_on(&c, 2 * MIB, &two_items).unwrap(), 2);
    // Derived from §1.3 "Walks" and §2.4's merged column (draft 3): each FULL
    // join of a chain over USING reads the merged column of the join inside it,
    // so the merged column the select list reads is, since card C-2k, one
    // COALESCE per join, each over a reference to the merged column of the join
    // inside it (§1.1, §1.3; card C-2k, D-1). It is built by iteration and
    // dropped by iteration, as every walk is
    // (B6), so a chain of 2,000 such joins binds within 512 KiB; a walk taking
    // one call per join would overflow it and end the process.
    let mut full_chain = String::from("SELECT a FROM t");
    for i in 0..2_000 {
        full_chain.push_str(&format!(
            " FULL JOIN (SELECT a::int8 AS a FROM u) v{i} USING (a)"
        ));
    }
    assert_eq!(bind_on(&c, 512 * 1024, &full_chain).unwrap(), 1);
    // §1.3's pair, draft 4 (card C-2k): the chain of 5,000 FULL joins binds to
    // one output column, and its bound statement holds 5,000 COALESCE nodes,
    // one for each join's merged column, each over a reference to the merged
    // column of the join it reads. The first comparison reads `t.a` directly
    // and the second the first join's merged column, a COALESCE over the two
    // plain copies; every later one and the select list read a reference. The
    // counts are the rule's: 25,001 nodes (3 for the first comparison, 5 for
    // each of the other 4,999, 3 for the select list), bounded here by 30,000
    // (a merged column copied by value gave 12,502,500 COALESCE nodes, verdict
    // C-2a's 8.9 s at 5,000). No duration is read.
    let mut chain = String::from("SELECT a FROM t");
    for k in 0..5_000 {
        chain.push_str(&format!(" FULL JOIN u u{k} USING (a)"));
    }
    let counts = counts_on(&c, 2 * MIB, &chain).unwrap();
    assert_eq!(counts.outputs, 1);
    assert_eq!(counts.coalesces, 5_000);
    assert_eq!(counts.nested, 0);
    assert_eq!(counts.left_of_t, 1);
    assert_eq!(counts.left_reference, 4_999);
    assert!(counts.nodes <= 30_000, "{} nodes", counts.nodes);
    // Card C-2q: the chains its grouping changes, at the operator limit. The match
    // operators group to the left with every operator that has no level of its own,
    // so the second one has a boolean on its left, as on 17.11.
    let (code, message, _, _) = bind_on(
        &c,
        2 * MIB,
        &format!("SELECT b{} FROM t", repeated(10_000, " ~~ b")),
    )
    .expect_err("10,000 ~~");
    assert_eq!(
        (code.as_str(), message.as_str()),
        ("42883", "operator does not exist: boolean ~~ text")
    );
    // Two operators a term, so 5,000 terms: the query's doubled parentheses count none.
    let any_terms = format!(
        "SELECT a = ANY (SELECT 1){} FROM t",
        repeated(4_999, " OR a = ANY (SELECT 1)")
    );
    assert_eq!(bind_on(&c, 2 * MIB, &any_terms).unwrap(), 1);
    let not_exists_terms = format!(
        "SELECT true{}",
        repeated(5_000, " AND NOT EXISTS (SELECT 1)")
    );
    assert_eq!(bind_on(&c, 2 * MIB, &not_exists_terms).unwrap(), 1);
    // A chain of a level that does not associate is refused at its outermost node.
    let (code, message, _, _) = bind_on(
        &c,
        2 * MIB,
        &format!("SELECT a{} FROM t", repeated(10_000, " = a")),
    )
    .expect_err("10,000 =");
    assert_eq!(
        (code.as_str(), message.as_str()),
        ("42601", "syntax error at or near \"=\"")
    );
    // The low bound's own walk goes down the chain by iteration.
    let low_bound = format!("SELECT a BETWEEN a{} AND a FROM t", repeated(9_990, " + a"));
    assert_eq!(bind_on(&c, 2 * MIB, &low_bound).unwrap(), 1);
    // A multi-statement query string: one statement's depth refuses none other.
    let parsed = parse(&format!("{}; {}", plus_chain(3), plus_chain(10_001))).unwrap_err();
    assert_eq!(parsed.parts().detail.as_deref(), Some(OPERATOR_DETAIL));

    // The nesting pairs: 16 MiB in a debug build, 2 MiB in a release one.
    let stack = if cfg!(debug_assertions) {
        16 * MIB
    } else {
        2 * MIB
    };
    let nested = |open: &str, close: &str, depth: usize| {
        format!(
            "SELECT {}1{}",
            repeated(depth, open),
            repeated(depth, close)
        )
    };
    let pairs: [(&str, String, String); 5] = [
        ("abs", nested("abs(", ")", 46), nested("abs(", ")", 47)),
        (
            "NOT",
            format!("SELECT {}true", repeated(46, "NOT ")),
            format!("SELECT {}true", repeated(47, "NOT ")),
        ),
        (
            "CASE",
            format!(
                "SELECT {}1{}",
                repeated(46, "CASE WHEN true THEN "),
                repeated(46, " END")
            ),
            format!(
                "SELECT {}1{}",
                repeated(47, "CASE WHEN true THEN "),
                repeated(47, " END")
            ),
        ),
        (
            "FROM subqueries",
            format!(
                "SELECT * FROM {}t{}",
                repeated(23, "(SELECT * FROM "),
                repeated(23, ") s")
            ),
            format!(
                "SELECT * FROM {}t{}",
                repeated(24, "(SELECT * FROM "),
                repeated(24, ") s")
            ),
        ),
        (
            "= ANY",
            format!(
                "SELECT true = ANY (ARRAY[{}true{}])",
                repeated(22, "true = ANY (ARRAY["),
                repeated(22, "])")
            ),
            format!(
                "SELECT true = ANY (ARRAY[{}true{}])",
                repeated(23, "true = ANY (ARRAY["),
                repeated(23, "])")
            ),
        ),
    ];
    for (name, binds, fails) in &pairs {
        let found = bind_on(&c, stack, binds);
        assert!(found.is_ok(), "{name} at the admitted depth: {found:?}");
        assert_refused(bind_on(&c, stack, fails), NESTING_DETAIL, name);
    }

    // Card C-2q: NOT before EXISTS counts no nesting level, as in the pin.
    let not_exists = |depth: usize| {
        format!(
            "SELECT {}true{}",
            repeated(depth, "NOT EXISTS (SELECT "),
            repeated(depth, ")")
        )
    };
    assert_eq!(bind_on(&c, stack, &not_exists(23)).unwrap(), 1);
    assert_refused(
        bind_on(&c, stack, &not_exists(24)),
        NESTING_DETAIL,
        "NOT EXISTS",
    );

    // The four statements of PG17's trees bind to the same AND and OR nodes.
    let shape = |sql: &str| -> Vec<Vec<usize>> {
        let c = c.clone();
        let sql = sql.to_owned();
        on_thread(16 * MIB, move || {
            let parsed = parse(&sql).unwrap();
            let input = BindInput {
                role: "postgres",
                database: "postgres",
                search_path: DEFAULT_PATH,
                catalog: &c,
                param_types: &[],
            };
            let statement = parsed.bind(0, &input).unwrap();
            let mut shapes = Vec::new();
            statement.for_each_expr(&mut |e| match &e.head {
                Head::Or | Head::And => shapes.push(
                    e.args
                        .iter()
                        .map(|a| usize::from(matches!(a.head, Head::Or | Head::And)))
                        .collect(),
                ),
                _ => {}
            });
            shapes
        })
    };
    let flat = vec![vec![0, 0, 0]];
    assert_eq!(shape("SELECT 1 FROM t WHERE a = 0 OR a = 1 OR a = 2"), flat);
    assert_eq!(
        shape("SELECT 1 FROM t WHERE (a = 0 OR a = 1) OR a = 2"),
        flat
    );
    assert_eq!(
        shape("SELECT 1 FROM t WHERE a = 0 OR (a = 1 OR a = 2)"),
        vec![vec![0, 1], vec![0, 0]]
    );
    assert_eq!(
        shape("SELECT 1 FROM t WHERE a <> 0 AND a <> 1 AND a <> 2"),
        flat
    );

    // The binding of the 10,000-`+` statement once more alone, on a 512 KiB
    // thread, its parse tree made and dropped on a 2 MiB one.
    let sql = plus_chain(10_000);
    let c2 = c.clone();
    let bound = on_thread(2 * MIB, move || {
        // The parse tree is made here, on the 2 MiB thread, and dropped here.
        let parsed: Parsed = parse(&sql).unwrap();
        let columns = std::thread::scope(|scope| {
            std::thread::Builder::new()
                .stack_size(512 * 1024)
                .spawn_scoped(scope, || {
                    let input = BindInput {
                        role: "postgres",
                        database: "postgres",
                        search_path: DEFAULT_PATH,
                        catalog: &c2,
                        param_types: &[],
                    };
                    let statement = parsed.bind(0, &input).unwrap();
                    statement.outputs.len()
                })
                .unwrap()
                .join()
                .unwrap()
        });
        assert_eq!(columns, 1);
        "SELECT 1".to_owned()
    });
    assert_eq!(bound, "SELECT 1");

    // The dialect's own tree is the PostgreSQL dialect's for a flat statement.
    let ours = Parser::new(&PgDialect::default())
        .try_with_sql("SELECT 1 + 1")
        .unwrap()
        .parse_statements()
        .unwrap();
    let theirs = Parser::new(&sqlparser::dialect::PostgreSqlDialect {})
        .try_with_sql("SELECT 1 + 1")
        .unwrap()
        .parse_statements()
        .unwrap();
    assert_eq!(format!("{ours:?}"), format!("{theirs:?}"));
}

/// `1 AS c1, …, n AS cn`, the select list `L(n)` of card C-2m's rows.
fn list(n: usize) -> String {
    (1..=n)
        .map(|i| format!("{i} AS c{i}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `t_target_list_limit` (card C-2m, D-5; verdict C-2k, follow-up C-2k-F2): a
/// query's target list, its sort and group keys that are no select item
/// counted, has at most 1,664 entries, and a longer one is 54011 where 17.11
/// raises it: after every fault of the query's own, before the query around
/// it goes on. 17.11: `~/.cache/nv3-review/gate-C-2k/pg/s6.out` @@0 to @@2;
/// `~/.cache/nv3-review/C-2m-probes/` `q1.out`, `q2.out`, `q3.out`.
#[test]
fn t_target_list_limit() {
    /// What a row expects: a number of output columns, the limit's refusal,
    /// or a fault of the query's own that comes first.
    #[derive(Debug, Clone, Copy)]
    enum Want {
        Columns(usize),
        Refused,
        NoColumn,
        /// 42P01: the locking clause names no FROM item.
        NoLock,
    }
    use Want::{Columns, NoColumn, NoLock, Refused};
    let c = MemCatalog::new();
    let (l1663, l1664, l1665) = (list(1663), list(1664), list(1665));
    let l65537 = list(65537);
    let numbers = |n: usize| {
        (1..=n)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let (v1664, v1665) = (numbers(1664), numbers(1665));
    let distinct_keys = (1..=3)
        .map(|i| format!("a + {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let rows: Vec<(String, Want)> = vec![
        // The select list alone.
        (format!("SELECT c1 FROM (SELECT {l1664}) s"), Columns(1)),
        (format!("SELECT c1 FROM (SELECT {l1665}) s"), Refused),
        // Bound at the card's base, reading the first column.
        (format!("SELECT c65537 FROM (SELECT {l65537}) s"), Refused),
        (format!("SELECT {l1664}"), Columns(1664)),
        (format!("SELECT {l1665}"), Refused),
        (format!("SELECT * FROM (SELECT {l1665}) s"), Refused),
        (
            format!("SELECT s.*, 1 AS z FROM (SELECT {l1664}) s"),
            Refused,
        ),
        (format!("VALUES ({v1665})"), Refused),
        (format!("SELECT EXISTS (SELECT {l1665})"), Refused),
        (
            format!("SELECT 1 UNION ALL (SELECT {l1664} FROM t ORDER BY a)"),
            Refused,
        ),
        (format!("INSERT INTO t(a) SELECT {l1665}"), Refused),
        // Its keys: an expression that is no select item is an entry, once.
        (format!("SELECT {l1664} FROM t ORDER BY a"), Refused),
        (format!("SELECT {l1664} FROM t GROUP BY a"), Refused),
        (format!("SELECT {l1664} FROM t ORDER BY 1"), Columns(1664)),
        (format!("SELECT {l1664} FROM t GROUP BY 1"), Columns(1664)),
        (
            format!("SELECT {l1663} FROM t ORDER BY a, a"),
            Columns(1663),
        ),
        (
            format!("SELECT {l1663} FROM t GROUP BY a ORDER BY a"),
            Columns(1663),
        ),
        (format!("SELECT {l1663} FROM t GROUP BY a, b"), Refused),
        (
            format!("SELECT {l1663}, a AS z FROM t ORDER BY a"),
            Columns(1664),
        ),
        (
            format!("SELECT {l1663}, a AS z FROM t GROUP BY a"),
            Columns(1664),
        ),
        // When: after the query's own faults, before what is bound later.
        (format!("SELECT zz FROM (SELECT {l1665}) s"), Refused),
        (
            format!("(SELECT {l1664} FROM t ORDER BY a) UNION ALL SELECT zz"),
            Refused,
        ),
        (format!("SELECT $2::int4, {l1665}"), Refused),
        (
            format!("SELECT zz, (SELECT 1 FROM (SELECT {l1665}) s) FROM t"),
            NoColumn,
        ),
        (format!("SELECT {l1665} FROM t WHERE zz = 1"), NoColumn),
        (
            format!("SELECT {l1664} FROM t ORDER BY a LIMIT zz"),
            NoColumn,
        ),
        (
            format!("SELECT zz UNION ALL (SELECT {l1664} FROM t ORDER BY a)"),
            NoColumn,
        ),
        (
            format!("SELECT {l1663}, a AS z FROM t GROUP BY a HAVING zz"),
            NoColumn,
        ),
        (
            format!("SELECT {l1664} FROM t ORDER BY a FOR UPDATE OF nope"),
            NoLock,
        ),
        // The two arms' own limit, and a set operation's position.
        (format!("SELECT {l1665} UNION ALL SELECT {l1665}"), Refused),
        (
            format!("SELECT {l1664} UNION ALL SELECT {l1664} ORDER BY 1"),
            Columns(1664),
        ),
        // RETURNING has no limit at binding (D-5).
        (
            format!("INSERT INTO t(a) VALUES (1) RETURNING {l1665}"),
            Columns(1665),
        ),
        // The rows from here on are UNMEASURED: 17.11 was not asked, and each
        // is D-5's rule. An arm that is a bare SELECT is checked before the
        // next arm is bound, the last before the arms' widths are compared.
        (format!("SELECT {l1665} UNION ALL SELECT zz"), Refused),
        (format!("SELECT 1 UNION ALL SELECT {l1665}"), Refused),
        // A VALUES list's own columns are its entries; another key is one more.
        (format!("VALUES ({v1664})"), Columns(1664)),
        (format!("VALUES ({v1664}) ORDER BY column1"), Columns(1664)),
        (format!("VALUES ({v1664}) ORDER BY column1 + 1"), Refused),
        // What is written over a query's parentheses is that query's.
        (
            format!("(SELECT {l1664} FROM t ORDER BY a) LIMIT zz"),
            NoColumn,
        ),
        (format!("(SELECT {l1664} FROM t) ORDER BY a"), Refused),
        (
            format!("(SELECT {l1664} FROM t) ORDER BY 1 LIMIT 1"),
            Columns(1664),
        ),
        (
            format!("SELECT {l1663} FROM t ORDER BY {distinct_keys}"),
            Refused,
        ),
    ];
    for (sql, want) in rows {
        let label = format!(
            "{} … {} ({} bytes)",
            &sql[..sql.len().min(40)],
            &sql[sql.len() - sql.len().min(60)..],
            sql.len()
        );
        let found = bind_on(&c, 16 * MIB, &sql);
        let error = |code: &str, message: &str| {
            Err((code.to_owned(), message.to_owned(), None::<String>, None))
        };
        let expected = match want {
            Columns(count) => Ok(count),
            Refused => error("54011", "target lists can have at most 1664 entries"),
            NoColumn => error("42703", "column \"zz\" does not exist"),
            NoLock => error(
                "42P01",
                "relation \"nope\" in FOR UPDATE clause not found in FROM clause",
            ),
        };
        assert_eq!(found, expected, "{label}");
    }
}

/// `n` joins, each the input of the one before it: no parentheses are written.
fn right_nested(n: usize) -> String {
    let joins: String = (0..n).map(|i| format!(" LEFT JOIN u u{i}")).collect();
    format!("SELECT t.a FROM t{joins}{}", repeated(n, " ON true"))
}

/// `t_stack_shapes` (card C-2r): no statement overflows the stack §1.3 has the
/// callers give. An overflow ends the process, which fails the run.
#[test]
fn t_stack_shapes() {
    let c = MemCatalog::new();
    // The chains at the operator limit, on a 2 MiB thread in both builds.
    for (count, item) in [
        (10_000, " IN (true)"),
        (5_000, " NOT IN (true, false)"),
        (10_000, " IN (SELECT true)"),
        (3_333, " BETWEEN false AND true IS TRUE"),
        (2_500, " NOT BETWEEN false AND true IS TRUE"),
        (10_000, "::bool"),
    ] {
        let sql = format!("SELECT true{} FROM t", repeated(count, item));
        assert_eq!(bind_on(&c, 2 * MIB, &sql).unwrap(), 1, "{item}");
    }
    for (sql, code, message) in [
        (
            format!("SELECT NULL::int4{}", repeated(4_999, "[]")),
            "0A000",
            "not supported yet: type integer[][]".to_owned(),
        ),
        (
            format!("SELECT int4(3){} '1'", repeated(3, "[]")),
            "42601",
            "type modifier is not allowed for type \"int4[][][]\"".to_owned(),
        ),
        (
            format!(
                "SELECT 1 FROM t{}",
                repeated(4_999, " PIVOT(sum(a) FOR b IN (1))")
            ),
            "0A000",
            "not supported yet: PIVOT".to_owned(),
        ),
    ] {
        let (found, text, _, _) = bind_on(&c, 2 * MIB, &sql).unwrap_err();
        assert_eq!((found.as_str(), text), (code, message));
    }
    assert_refused(
        bind_on(
            &c,
            2 * MIB,
            &format!(
                "SELECT 1 FROM t{}",
                repeated(5_000, " PIVOT(sum(a) FOR b IN (1))")
            ),
        ),
        OPERATOR_DETAIL,
        "5,000 PIVOT",
    );
    assert_refused(
        bind_on(
            &c,
            2 * MIB,
            &format!(
                "SELECT 1 FROM t{}",
                repeated(100_000, " PIVOT(sum(a) FOR b IN (1))")
            ),
        ),
        OPERATOR_DETAIL,
        "100,000 PIVOT",
    );
    // Equal subqueries are compared, and a bound statement is copied, by iteration.
    let chain = repeated(9_990, " + a");
    for sql in [
        format!("SELECT (SELECT a{chain}) FROM t GROUP BY a, (SELECT a{chain})"),
        format!("SELECT DISTINCT (SELECT a{chain}) FROM t ORDER BY (SELECT a{chain})"),
    ] {
        let c = c.clone();
        on_thread(2 * MIB, move || {
            let statement = support::bind(&c, "postgres", DEFAULT_PATH, &sql).unwrap();
            std::thread::scope(|scope| {
                std::thread::Builder::new()
                    .stack_size(512 * 1024)
                    .spawn_scoped(scope, || assert!(statement.clone() == statement))
                    .unwrap()
                    .join()
                    .unwrap();
            });
        });
    }
    // Subqueries that differ below their root are not equal (§2.6).
    for (item, key) in [("a + 1", "a + 2"), ("coalesce(a, 1)", "coalesce(a, 1, 2)")] {
        let sql = format!("SELECT (SELECT {item}) FROM t GROUP BY (SELECT {key})");
        assert_eq!(bind_on(&c, 2 * MIB, &sql).unwrap_err().0, "42803", "{sql}");
    }
    // A chain of casts is named by its outermost one.
    let casts = format!("SELECT a{}::text FROM t", repeated(9_999, "::int8"));
    let named = on_thread(2 * MIB, {
        let c = c.clone();
        move || support::outputs(&support::bind(&c, "postgres", DEFAULT_PATH, &casts).unwrap())
    });
    assert_eq!(named, [("a".to_owned(), "text".to_owned())]);
    let casts = format!("SELECT 1{}::text FROM t", repeated(9_999, "::int8"));
    let named = on_thread(2 * MIB, {
        let c = c.clone();
        move || support::outputs(&support::bind(&c, "postgres", DEFAULT_PATH, &casts).unwrap())
    });
    assert_eq!(named, [("text".to_owned(), "text".to_owned())]);
    // Joins nested to the right count against the parser's nesting limit, as the
    // same joins written with their parentheses do.
    assert_eq!(bind_on(&c, MIN_STACK, &right_nested(47)).unwrap(), 1);
    for count in [48, 300, 100_000] {
        assert_refused(
            bind_on(&c, MIN_STACK, &right_nested(count)),
            NESTING_DETAIL,
            "joins",
        );
    }
    // Without their conditions they are refused as they were, at any length.
    let bare = format!("SELECT 1 FROM t{}", repeated(20_000, " JOIN u"));
    let (code, message, _, _) = bind_on(&c, MIN_STACK, &bare).unwrap_err();
    assert_eq!(
        (code.as_str(), message.as_str()),
        ("42601", "syntax error: JOIN without ON, USING or NATURAL")
    );
    // What the parser nests without counting is bounded by its brackets.
    let nested_path = |count: usize| {
        format!(
            "SELECT 1 FROM JSON_TABLE('[]', '$' COLUMNS({}a int PATH '$'{}))",
            repeated(count, "NESTED PATH '$' COLUMNS("),
            repeated(count, ")")
        )
    };
    let option = |count: usize| {
        format!(
            "CREATE USER x {}k=1{}",
            repeated(count, "k=("),
            repeated(count, ")")
        )
    };
    for (sql, form) in [(nested_path(62), "JSONTABLE"), (option(64), "CREATE USER")] {
        let (code, message, _, _) = bind_on(&c, MIN_STACK, &sql).unwrap_err();
        assert_eq!(
            (code.as_str(), message),
            ("0A000", format!("not supported yet: {form}"))
        );
    }
    for sql in [
        nested_path(63),
        nested_path(9_000),
        option(65),
        option(9_000),
    ] {
        assert_refused(bind_on(&c, MIN_STACK, &sql), NESTING_DETAIL, "brackets");
    }
    // The forms that cost the parser the most stack a level, repeated to its limit
    // with the longest chain at the bottom: whole, and cut off there, so that the
    // chain's tree is dropped at the full depth. What the statement answers is not
    // the question; that it answers is.
    let mut asked = 0;
    for (before, open, bottom, close, after) in [
        (
            "",
            "SELECT 1 UNION SELECT 1 INTERSECT (",
            "SELECT 1",
            ")",
            "",
        ),
        ("", "SELECT 1 UNION (", "SELECT 1", ")", ""),
        (
            "",
            "SELECT 1 UNION SELECT 1 INTERSECT SELECT 1 FROM t JOIN (",
            "SELECT 1",
            ") s ON true",
            "",
        ),
        (
            "SELECT 1 FROM ",
            "t JOIN (SELECT 1 FROM ",
            "(SELECT 1",
            ") s ON true",
            " z",
        ),
        ("SELECT 1 FROM ", "(t CROSS JOIN ", "(SELECT 1", ")", ") z"),
        (
            "SELECT 1 FROM ",
            "t LEFT JOIN u ON EXISTS (SELECT 1 FROM ",
            "(SELECT 1",
            ")",
            ") z",
        ),
        ("SELECT ", "abs(", "1", ")", ""),
        ("SELECT ", "CASE WHEN true THEN ", "1", " END", ""),
        ("SELECT ", "NOT EXISTS (SELECT ", "true", ")", ""),
        ("SELECT ", "1 IN (SELECT ", "1", ")", ""),
    ] {
        let deepest = (1..=50)
            .rev()
            .find(|depth| {
                let sql = format!("{before}{}{bottom} ]", repeated(*depth, open));
                let refusal = bind_on(&c, MIN_STACK, &sql).unwrap_err();
                refusal.2.as_deref() != Some(NESTING_DETAIL)
            })
            .unwrap();
        for (item, count) in [
            (" + 1", 9_900),
            (" COLLATE x", 9_900),
            (" IN (1)", 9_900),
            ("::int4", 9_900),
        ] {
            for depth in [deepest, deepest - 1] {
                let start = format!(
                    "{before}{}{bottom}{}",
                    repeated(depth, open),
                    repeated(count, item)
                );
                for end in [
                    " ]".to_owned(),
                    format!("{}{after}", repeated(depth, close)),
                ] {
                    let _ = bind_on(&c, MIN_STACK, &format!("{start}{end}"));
                    asked += 1;
                }
            }
        }
    }
    assert_eq!(asked, 160);
}
