//! I-BIND-NAMES in double form (card C-2a; docs/C-2-binder.md §2, less §2.3's
//! `q4` and `q5`, which are C-2b's): a table of the doc's `statement` →
//! outcome pairs, each run as the role and with the search path the pair
//! names, else `postgres` and the default path.

mod support;

use support::{bind, outputs, parts, MemCatalog, DEFAULT_PATH};

/// What a pair says of its statement.
#[derive(Debug, Clone, Copy)]
enum Expect {
    /// Binds, with these output columns: name and type.
    Outputs(&'static [(&'static str, &'static str)]),
    /// Fails with this SQLSTATE, message, DETAIL and HINT (`""` for none).
    Err(&'static str, &'static str, &'static str, &'static str),
}

fn run(catalog: &MemCatalog, role: &str, path: &str, sql: &str, expected: Expect) {
    let found = bind(catalog, role, path, sql);
    match (&found, expected) {
        (Ok(statement), Expect::Outputs(wanted)) => {
            let found = outputs(statement);
            let wanted: Vec<(String, String)> = wanted.iter().map(|(n, t)| (n.to_string(), t.to_string())).collect();
            assert_eq!(found, wanted, "{sql}");
        }
        (Err(error), Expect::Err(code, message, detail, hint)) => {
            let found = parts(error);
            let want = (
                code.to_string(),
                message.to_string(),
                (!detail.is_empty()).then(|| detail.to_string()),
                (!hint.is_empty()).then(|| hint.to_string()),
            );
            assert_eq!(found, want, "{sql}");
        }
        (found, expected) => panic!("{sql}: expected {expected:?}, found {found:?}"),
    }
}

/// `t_bind_names`: every pair of §2.1 to §2.6 that is C-2a's.
#[test]
fn t_bind_names() {
    let catalog = MemCatalog::new();
    let cases: Vec<(&str, &str, &str, Expect)> = vec![
        ("postgres", DEFAULT_PATH, "SELECT 1 AS Mixed2", Expect::Outputs(&[("mixed2", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT * FROM t", Expect::Outputs(&[("a", "integer"), ("b", "text"), ("c", "bigint")])),
        ("postgres", DEFAULT_PATH, "SELECT a FROM t", Expect::Outputs(&[("a", "integer")])),
        ("postgres", DEFAULT_PATH, "SELECT 1 FROM t, t", Expect::Err("42712", "table name \"t\" specified more than once", "", "")),
        ("postgres", DEFAULT_PATH, "SELECT zz FROM t", Expect::Err("42703", "column \"zz\" does not exist", "", "")),
    ];
    for (role, path, sql, expected) in cases {
        run(&catalog, role, path, sql, expected);
    }
}
