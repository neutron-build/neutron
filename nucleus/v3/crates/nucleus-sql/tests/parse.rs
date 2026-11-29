//! The parse step's dialect and its termination on nested shapes (card C-2a;
//! docs/C-2-binder.md §1.3).

use nucleus_sql::parse;
use sqlparser::ast::Statement;
use sqlparser::dialect::{AnsiDialect, Dialect, GenericDialect, PostgreSqlDialect};
use sqlparser::parser::{Parser, ParserError};
use std::any::TypeId;

/// The 220 lines of the card author's corpus: every backticked statement of
/// `docs/C-2-binder.md` §1 to §5, the ellipsis pairs expanded by hand. Five
/// of them are message fragments, not statements; they fail alike under
/// both dialects.
const CORPUS: &[&str] = &[
    "SELECT 1 AS Mixed2",
    "SELECT 1 AS ÄbC",
    "SELECT 1 AS \"Mixed\"",
    "SELECT \"A\" FROM t",
    "SELECT * FROM otherdb.public.t",
    "SELECT * FROM postgres.public.t",
    "SELECT * FROM a.b.c.d",
    "SELECT * FROM t",
    "SELECT a FROM t",
    "SELECT * FROM only2",
    "SELECT * FROM nosuch_schema.t",
    "PREPARE q4 AS SELECT * FROM t2",
    "PREPARE q5 AS SELECT * FROM t2",
    "SELECT 1 FROM t, t",
    "SELECT 1 FROM t x, u x",
    "SELECT * FROM (SELECT 1) s, (SELECT 2) s",
    "SELECT * FROM (SELECT 1 AS x), (SELECT 2 AS x)",
    "SELECT x FROM (SELECT 1 AS x), (SELECT 2 AS x)",
    "SELECT a FROM t, u",
    "SELECT (SELECT a FROM u LIMIT 1) FROM t",
    "SELECT (SELECT b FROM u LIMIT 1) FROM t",
    "SELECT zz FROM t",
    "SELECT a FROM t JOIN u USING (a)",
    "SELECT t.a, u.a FROM t JOIN u USING (a)",
    "SELECT * FROM t JOIN u USING (d)",
    "SELECT * FROM t JOIN u USING (b)",
    "SELECT q.a FROM t",
    "SELECT t.a FROM t AS x",
    "SELECT t.zz FROM t",
    "SELECT * FROM t, (SELECT t.a) s",
    "SELECT * FROM t NATURAL JOIN u",
    "SELECT 1, a+1, count(*), CASE WHEN true THEN 1 END, coalesce(1,2), 1::int4, 'x'::text, 'y', NULL, (SELECT 1), EXISTS(SELECT 1), ARRAY[1], a, s.a, -a, a IS NULL, nullif(1,1), greatest(1,2), cast(a AS int8) FROM (SELECT 1 AS a) s GROUP BY a",
    "SELECT a AS b FROM t ORDER BY b",
    "SELECT a AS x, b AS x FROM t ORDER BY x",
    "SELECT a FROM t ORDER BY 3",
    "SELECT a FROM t UNION SELECT a FROM u ORDER BY b",
    "SELECT DISTINCT a FROM t ORDER BY b",
    "SELECT a AS b, b AS a FROM t GROUP BY b ORDER BY 1",
    "SELECT a FROM t GROUP BY 2",
    "SELECT a, count(*) FROM t",
    "SELECT b FROM t GROUP BY a",
    "SELECT a FROM t HAVING a > 1",
    "SELECT a FROM t GROUP BY a HAVING b = 'x'",
    "SELECT a + 1 AS a FROM t GROUP BY a",
    "SELECT (SELECT max(t.a) FROM u) FROM t",
    "SELECT a, (SELECT max(t.a) FROM u) FROM t",
    "SELECT count(count(*)) FROM t",
    "SELECT 1::nosuchtype",
    "SELECT 1 = 'abc'",
    "SELECT '2024-13-01'::date",
    "SELECT '1'::uuid::int4",
    "SELECT 'y'",
    "SELECT NULL",
    "SELECT x FROM (SELECT 'a' AS x) s",
    "SELECT $1 + 1",
    "SELECT $1",
    "SELECT $1 || 'a'",
    "SELECT * FROM t WHERE a = $1 AND b = $2",
    "INSERT INTO t(a, c) VALUES ($1, $2)",
    "SELECT $1 = $1",
    "SELECT $1::int4, $1",
    "SELECT * FROM t LIMIT $1",
    "SELECT * FROM t WHERE $1",
    "SELECT CASE WHEN true THEN $1 ELSE 1 END",
    "SELECT 1 WHERE 1 IN ($1, 2)",
    "SELECT $2 + 1",
    "INSERT INTO t(b) VALUES (1)",
    "INSERT INTO t(a) SELECT '1'::text",
    "SELECT 1::text, '1'::text::int4, 1::varchar, true::text",
    "SELECT length(1)",
    "INSERT INTO t(a) VALUES (true)",
    "SELECT 1::date",
    "SELECT true::date",
    "INSERT INTO tv(v) VALUES ('abcd')",
    "SELECT 'abcdef'::varchar(3)",
    "INSERT INTO tv(n) VALUES (1234.567)",
    "SELECT '1' || 2",
    "SELECT array_length(ARRAY[1], 1)",
    "SELECT count(a), count(*), count('x') FROM t",
    "SELECT int4('5'), text(1)",
    "SELECT text(b = 'x'), float8(a) FROM t",
    "PREPARE p AS SELECT text($1)",
    "PREPARE p AS SELECT int4($1)",
    "SELECT 1 + 1.5",
    "SELECT 1 + '1'",
    "SELECT int2 '1' + int4 '1'",
    "SELECT round(1)",
    "SELECT abs(-1::int2)",
    "SELECT 1.5::float4 + 1",
    "SELECT 1::int8 = 1::int4",
    "SELECT 'a' || 'b'",
    "SELECT 'a'::text || 'b'::varchar",
    "SELECT now() - '1 day'::interval",
    "SELECT now() - '1 day'",
    "SELECT 1 || 2",
    "SELECT * FROM t WHERE b = 1",
    "SELECT 1::int4 = true",
    "SELECT nosuchfunc(1)",
    "SELECT sum(b) FROM t",
    "SELECT '1' + '1'",
    "SELECT -'1'",
    "SELECT ff(1)",
    "SELECT gg(1, 1)",
    "SELECT avg(a), sum(a), sum(c), count(a), max(b) FROM t",
    "SELECT 1 UNION SELECT true",
    "SELECT 1 INTERSECT SELECT true",
    "SELECT COALESCE(1, true)",
    "VALUES",
    "VALUES (1), (true)",
    "SELECT ARRAY[1, true]",
    "SELECT CASE WHEN true THEN 1 ELSE true END",
    "SELECT 1 UNION SELECT 'a'",
    "SELECT COALESCE(1, 'a')",
    "SELECT CASE WHEN true THEN 1 ELSE 'x' END",
    "SELECT ARRAY[1, 'a']",
    "SELECT 1 FROM t WHERE a = ANY(ARRAY[1, 'x'])",
    "SELECT 1 UNION SELECT 2.5",
    "SELECT 'a' UNION SELECT 'b'",
    "SELECT NULL UNION SELECT NULL",
    "SELECT 1::int2 UNION SELECT 1::int8",
    "SELECT 1 UNION SELECT 1.5::float4",
    "SELECT 'a'::varchar UNION SELECT 'b'::text",
    "SELECT 'a'::text UNION SELECT 'b'::varchar",
    "VALUES (1), (2.5), (NULL)",
    "SELECT 1 UNION SELECT 1, 2",
    "SELECT * FROM t WHERE 'true'",
    "SELECT * FROM t LIMIT 1.5",
    "SELECT (SELECT a, d FROM u) FROM t",
    "SELECT * FROM t WHERE a IN (SELECT a, d FROM u)",
    "SELECT 1 FROM t WHERE a = ANY(SELECT a, d FROM u)",
    "INSERT INTO t(zz) VALUES (1)",
    "INSERT INTO t(a, a) VALUES (1, 2)",
    "INSERT INTO t VALUES (1, 'x')",
    "INSERT INTO t(a) VALUES (1, 2)",
    "INSERT INTO t VALUES (1, 'x', 3, 4)",
    "INSERT has more expressions than target columns",
    "INSERT INTO t(a, b) VALUES (1)",
    "INSERT has more target columns than expressions",
    "INSERT INTO t(a) VALUES ('7')",
    "UPDATE t SET a = DEFAULT, b = DEFAULT",
    "INSERT INTO t DEFAULT VALUES",
    "UPDATE t SET zz = 1",
    "UPDATE t SET a = 'x'",
    "UPDATE t SET b = u.d FROM u WHERE t.a = u.a",
    "DELETE FROM t USING u WHERE t.a = u.a",
    "INSERT INTO t VALUES (2) RETURNING zz",
    "INSERT INTO t VALUES (1) ON CONFLICT (b) DO NOTHING",
    "INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE SET b = 'x'",
    "INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET b = excluded.b RETURNING a, b",
    "SELECT excluded.a FROM t",
    "SELECT count(*) FROM t FOR UPDATE",
    "SELECT a FROM t GROUP BY a FOR UPDATE",
    "SELECT DISTINCT a FROM t FOR UPDATE",
    "SELECT a FROM t UNION SELECT a FROM u FOR UPDATE",
    "SELECT a FROM t FOR UPDATE OF u",
    "SELECT * FROM pv",
    "WITH",
    "WITH ORDINALITY",
    "SELECT count(*) FROM t",
    "SELECT a FROM pt",
    "SELECT b FROM pt",
    "SELECT * FROM pt",
    "INSERT INTO pt(a) VALUES (1)",
    "SELECT f1()",
    "PREPARE pp AS SELECT a FROM pt",
    "SELECT a + 1 FROM pt",
    "SELECT 1 + 1",
    "SELECT a FROM pt WHERE a + 1 > 0",
    "SELECT a::int8 FROM pt",
    "PREPARE pq AS SELECT * FROM t",
    "SELECT a FROM t FOR UPDATE",
    "SELECT a FROM t FOR SHARE",
    "SELECT count(*) FROM cp",
    "SELECT 1 FROM cp",
    "INSERT INTO np VALUES (1)",
    "SELECT count(*) FROM np",
    "INSERT INTO np VALUES (1) RETURNING a",
    "UPDATE np SET a = 1",
    "DELETE FROM np",
    "SELECT d FROM t JOIN u USING (a)",
    "SELECT d FROM t NATURAL JOIN u",
    "SELECT d FROM t JOIN u ON true",
    "INSERT INTO t VALUES (1) ON CONFLICT (a) DO NOTHING",
    "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z'",
    "INSERT INTO t VALUES (10)",
    "UPDATE t SET a = 1",
    "INSERT INTO t VALUES (11, 'x')",
    "INSERT INTO t(a, b) VALUES (9, DEFAULT)",
    "UPDATE t SET a = 1 WHERE c = 0",
    "UPDATE t SET a = c",
    "DELETE FROM t",
    "INSERT INTO t(a) SELECT a FROM u",
    "DELETE FROM t WHERE c = 0",
    "DELETE FROM t RETURNING a",
    "SELECT * FROM ps.x",
    "PREPARE q AS SELECT * FROM ps.x",
    "PREPARE q2 AS SELECT * FROM ps.x",
    "SELECT a FROM t ORDER BY 0",
    "SELECT 1 FROM t JOIN u ON count(*)",
    "SELECT count(*) FROM t GROUP BY count(*)",
    "VALUES (count(*))",
    "UPDATE t SET a = count(*)",
    "SELECT * FROM t LIMIT count(*)",
    "INSERT INTO tv(v) VALUES ('abc   ')",
    "SELECT * FROM t WHERE NULL",
    "SELECT * FROM t WHERE 'maybe'",
    "SELECT * FROM t LIMIT 'x'",
    "INSERT INTO t(a) VALUES (1.5)",
    "INSERT INTO t(a) VALUES (1.5::float8)",
    "SELECT count(*) FROM t FOR SHARE",
    "SELECT a FROM t GROUP BY a FOR SHARE",
    "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
    "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO NOTHING",
    "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
    "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = t.b || 'y'",
    "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z' WHERE t.c > 0",
    "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.c::text",
    "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'q' WHERE excluded.c > 0",
    "SELECT 1 AS aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "SELECT 1 AS aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaéz",
];

fn parse_with(dialect: &dyn Dialect, sql: &str) -> Result<Vec<Statement>, ParserError> {
    Parser::new(dialect).try_with_sql(sql)?.parse_statements()
}

/// `t_parse_dialect_is_postgres`: the parse step runs under §1.3's dialect,
/// which reports the PostgreSQL dialect's type, keeps its trees, and refuses
/// the two statements the PostgreSQL dialect accepts and PG17 rejects.
#[test]
fn t_parse_dialect_is_postgres() {
    // The dialect reports PostgreSqlDialect's TypeId.
    let ours = nucleus_sql::PgDialect::default();
    assert_eq!(ours.dialect(), TypeId::of::<PostgreSqlDialect>());
    assert_eq!(
        PostgreSqlDialect {}.dialect(),
        TypeId::of::<PostgreSqlDialect>()
    );
    assert_ne!(
        GenericDialect {}.dialect(),
        TypeId::of::<PostgreSqlDialect>()
    );
    // `SELECT a # 1 FROM t` parses and `SELECT 'a' 'b'` is a syntax error;
    // GenericDialect answers both the other way.
    assert!(parse("SELECT a # 1 FROM t").is_ok());
    assert!(parse("SELECT 'a' 'b'").is_err());
    assert!(parse_with(&GenericDialect {}, "SELECT a # 1 FROM t").is_err());
    assert!(parse_with(&GenericDialect {}, "SELECT 'a' 'b'").is_ok());
    assert!(parse_with(&PostgreSqlDialect {}, "SELECT a # 1 FROM t").is_ok());
    assert!(parse_with(&PostgreSqlDialect {}, "SELECT 'a' 'b'").is_err());
    // `SELECT 1 AS ÄbC` parses (AnsiDialect rejects it).
    assert!(parse("SELECT 1 AS ÄbC").is_ok());
    assert!(parse_with(&AnsiDialect {}, "SELECT 1 AS ÄbC").is_err());
    // `SELECT NOT , 1` and `SELECT CASE , 1` are syntax errors under §1.3's
    // dialect (the PostgreSQL dialect accepts both; PG17 rejects both).
    assert!(parse("SELECT NOT , 1").is_err());
    assert!(parse("SELECT CASE , 1").is_err());
    assert!(parse_with(&PostgreSqlDialect {}, "SELECT NOT , 1").is_ok());
    assert!(parse_with(&PostgreSqlDialect {}, "SELECT CASE , 1").is_ok());
    // The corpus parses to the same trees under both dialects.
    let ours = nucleus_sql::PgDialect::default();
    let postgres = PostgreSqlDialect {};
    assert_eq!(CORPUS.len(), 220);
    for sql in CORPUS {
        let a = parse_with(&ours, sql);
        let b = parse_with(&postgres, sql);
        match (a, b) {
            (Ok(a), Ok(b)) => assert_eq!(
                format!("{a:?}"),
                format!("{b:?}"),
                "trees differ under the two dialects: {sql}"
            ),
            (Err(a), Err(b)) => assert_eq!(a, b, "{sql}"),
            (a, b) => {
                panic!("{sql}: {a:?} under §1.3's dialect, {b:?} under the PostgreSQL dialect")
            }
        }
    }
    // The parse step itself: the empty query is Ok with no statement, and
    // the tokenizer's and the parser's own texts are kept.
    assert!(parse("").unwrap().is_empty());
    assert!(parse("   ; ; ").unwrap().is_empty());
    let error = parse("SELECT 'a 'b'").unwrap_err().parts();
    assert_eq!(error.sqlstate, "42601");
    assert_eq!(error.hint, None);
}

/// `t_parse_nested_shapes_terminate`: the ten shapes that hang or explode in
/// sqlparser 0.61.0, around `1`, at depths 10 to 1000, each on a 16 MiB
/// thread (§1.3's floor for a debug build) with a 10 s watchdog: every one
/// returns, within 5 s.
#[test]
fn t_parse_nested_shapes_terminate() {
    const STACK: usize = 16 << 20;
    let shapes: [(&str, &str); 10] = [
        ("abs", "abs("),
        ("coalesce", "coalesce("),
        ("ROW", "ROW("),
        ("NOT", "NOT ("),
        ("CAST CASE", "CAST(CASE WHEN true THEN "),
        ("abs ARRAY", "abs(ARRAY["),
        ("CAST abs", "CAST(abs("),
        ("ARRAY", "ARRAY["),
        ("CAST", "CAST("),
        ("substring", "substring("),
    ];
    let closes: [&str; 10] = [
        ")",
        ", 1)",
        ")",
        ")",
        " END AS int4)",
        "])",
        ") AS int4)",
        "]",
        " AS int4)",
        " from 1)",
    ];
    let depths = [10usize, 15, 20, 25, 30, 40, 47, 48, 50, 100, 1000];
    let mut slow = Vec::new();
    let mut hung = Vec::new();
    for (index, (name, open)) in shapes.iter().enumerate() {
        for depth in depths {
            let mut sql = String::from("SELECT ");
            for _ in 0..depth {
                sql.push_str(open);
            }
            sql.push('1');
            for _ in 0..depth {
                sql.push_str(closes[index]);
            }
            // The 16 MiB thread and its 10 s watchdog (§1.3): a thread that
            // has not answered is left to die with the process.
            let started = std::time::Instant::now();
            let (done, received) = std::sync::mpsc::channel::<()>();
            let text = sql.clone();
            std::thread::Builder::new()
                .stack_size(STACK)
                .spawn(move || {
                    let _ = parse(&text).map(|_| ());
                    let _ = done.send(());
                })
                .unwrap();
            match received.recv_timeout(std::time::Duration::from_secs(10)) {
                Ok(()) => {
                    let elapsed = started.elapsed();
                    if elapsed.as_secs() >= 5 {
                        slow.push((name, depth, elapsed));
                    }
                }
                Err(_) => hung.push((name, depth)),
            }
        }
    }
    assert!(
        hung.is_empty(),
        "shapes that did not return in 10 s: {hung:?}"
    );
    assert!(slow.is_empty(), "shapes past 5 s: {slow:?}");
}
