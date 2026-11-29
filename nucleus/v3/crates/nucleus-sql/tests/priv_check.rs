//! I-PRIV-CHECK in double form (card C-2b; docs/C-2-binder.md §5.2, §5.3):
//! every pair of §5.2 and §5.3, and of §8 O-8, as "bind as this role, check
//! as that role, over these grants": a 42501 with its message, or a pass. A
//! pair bound as one role and run as another binds as the first and is
//! checked as the second. A pair that changes a grant binds first and is
//! checked after the change. An `EXPLAIN` pair is the same check on the same
//! bound statement.
//!
//! Card C-2c (QUEUE rows C-2a-F4, C-2a-F6, C-2b-F1 and C-2b-F2) made the
//! binder keep what these pairs read: §5.2's two pairs that read the target
//! by name inside ON CONFLICT DO UPDATE, as `r7`, are in the table; a locking
//! clause in an arm of a set operation, which PG 17.11 refuses (observed by
//! card C-2b, `x3`), fails at binding (§4), so it is checked as `r3`; and
//! verdict C-2b's R-1 and R-2 pairs and its ON, GROUP BY, HAVING and ORDER BY
//! reads are here, observed on PG 17.11 by that gate (`pg/g1.out`, `g3.out`).

// Test code: its helpers may unwrap and panic (PLAN-v3 §6.1).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_sql::{Privilege, privileges::check};
use support::{DEFAULT_PATH, MemCatalog, bind, parts};

/// A grant change a pair makes (card C-2b, Work 5), as the double applies it.
#[derive(Debug, Clone, Copy)]
enum Change {
    /// `REVOKE privilege (columns) ON relation FROM role`.
    RevokeRelation {
        /// The role.
        role: &'static str,
        /// The relation, by §6's spelling.
        relation: &'static str,
        /// The privilege.
        privilege: Privilege,
        /// The columns revoked.
        columns: &'static [u16],
    },
    /// `GRANT privilege ON relation TO role`, on the whole relation.
    GrantRelation {
        /// The role.
        role: &'static str,
        /// The relation.
        relation: &'static str,
        /// The privilege.
        privilege: Privilege,
    },
    /// `REVOKE EXECUTE ON FUNCTION name(args) FROM PUBLIC`.
    RevokeExecuteFromPublic {
        /// The function's name.
        name: &'static str,
        /// Its argument types.
        args: &'static [u32],
    },
}

impl Change {
    fn apply(&self, catalog: &mut MemCatalog) {
        match *self {
            Change::RevokeRelation {
                role,
                relation,
                privilege,
                columns,
            } => catalog.revoke_relation(role, relation, privilege, columns),
            Change::GrantRelation {
                role,
                relation,
                privilege,
            } => catalog.grant_relation(role, relation, privilege, None),
            Change::RevokeExecuteFromPublic { name, args } => {
                catalog.revoke_function_from_public(name, args)
            }
        }
    }
}

/// What a pair says of its statement's execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// The statement runs: binding and the check both pass.
    Runs,
    /// The check ends with 42501 `permission denied for table %s` or
    /// `permission denied for function %s`: the kind and the name.
    Denied(&'static str, &'static str),
    /// Binding ends with this error: its SQLSTATE and message.
    BindError {
        /// The SQLSTATE.
        code: &'static str,
        /// The message.
        message: &'static str,
    },
}

/// One pair: the statement binds as `bind_role`, with the search path §6
/// gives by default; the grant changes of `before` are made first, those of
/// `after` between binding and the check; the check runs as `check_role`,
/// else as `bind_role`.
struct Case {
    /// The pair's execution, as the doc names it.
    pair: &'static str,
    /// The role the statement binds as.
    bind_role: &'static str,
    /// The role the check runs as, when it is not the binding role.
    check_role: Option<&'static str>,
    /// The statement.
    sql: &'static str,
    /// The grant changes made before binding.
    before: &'static [Change],
    /// The grant changes made after binding, before the check.
    after: &'static [Change],
    /// What the pair says.
    expected: Outcome,
}

const NO_CHANGE: &[Change] = &[];

/// A pair run as one role, over §6's grants.
fn case(pair: &'static str, role: &'static str, sql: &'static str, expected: Outcome) -> Case {
    Case {
        pair,
        bind_role: role,
        check_role: None,
        sql,
        before: NO_CHANGE,
        after: NO_CHANGE,
        expected,
    }
}

const INT4: u32 = 23;

/// `REVOKE EXECUTE ON FUNCTION name(args) FROM PUBLIC`.
const fn revoked(name: &'static str, args: &'static [u32]) -> Change {
    Change::RevokeExecuteFromPublic { name, args }
}

/// EXECUTE on `int4pl(integer, integer)` and on `int8(integer)` revoked from
/// PUBLIC.
const INT4PL_INT8_REVOKED: &[Change] =
    &[revoked("int4pl", &[INT4, INT4]), revoked("int8", &[INT4])];
/// EXECUTE on `int4eq(integer, integer)` revoked from PUBLIC.
const INT4EQ_REVOKED: &[Change] = &[revoked("int4eq", &[INT4, INT4])];
/// EXECUTE on `int8(integer)` revoked from PUBLIC.
const INT8_REVOKED: &[Change] = &[revoked("int8", &[INT4])];
/// EXECUTE on `numeric(integer)` revoked from PUBLIC.
const NUMERIC_REVOKED: &[Change] = &[revoked("numeric", &[INT4])];
/// `REVOKE SELECT (a) ON pt FROM r1`.
const REVOKE_SELECT_A: &[Change] = &[Change::RevokeRelation {
    role: "r1",
    relation: "pt",
    privilege: Privilege::Select,
    columns: &[1],
}];
/// `GRANT UPDATE ON t TO r3`: the control of the lock pair.
const UPDATE_ON_T: &[Change] = &[Change::GrantRelation {
    role: "r3",
    relation: "t",
    privilege: Privilege::Update,
}];
/// Verdict C-2b's role `g1` on `r1` (card C-2c, T-10): the gate observed its
/// R-2 pairs as `g1`, which the double lacks. `g1` holds SELECT on `pt (a)`,
/// SELECT, UPDATE and DELETE on `t`, SELECT on `u`, and no EXECUTE on `f1`;
/// `r1` holds the first and the last, so these four grants made before
/// binding give it exactly `g1`'s grants.
const G1_ON_R1: &[Change] = &[
    Change::GrantRelation {
        role: "r1",
        relation: "t",
        privilege: Privilege::Select,
    },
    Change::GrantRelation {
        role: "r1",
        relation: "t",
        privilege: Privilege::Update,
    },
    Change::GrantRelation {
        role: "r1",
        relation: "t",
        privilege: Privilege::Delete,
    },
    Change::GrantRelation {
        role: "r1",
        relation: "u",
        privilege: Privilege::Select,
    },
];
/// The same grants, with EXECUTE on `int4eq(integer, integer)` revoked from
/// PUBLIC: the gate's B2 (card C-2c, T-11).
const G1_ON_R1_INT4EQ_REVOKED: &[Change] = &[
    Change::GrantRelation {
        role: "r1",
        relation: "t",
        privilege: Privilege::Select,
    },
    Change::GrantRelation {
        role: "r1",
        relation: "t",
        privilege: Privilege::Update,
    },
    Change::GrantRelation {
        role: "r1",
        relation: "t",
        privilege: Privilege::Delete,
    },
    Change::GrantRelation {
        role: "r1",
        relation: "u",
        privilege: Privilege::Select,
    },
    revoked("int4eq", &[INT4, INT4]),
];

/// Run one pair: `Err` says how its outcome differs from the pair's.
fn run_case(case: &Case) -> Result<(), String> {
    let mut c = MemCatalog::new();
    for change in case.before {
        change.apply(&mut c);
    }
    let pair = case.pair;
    let bind_role = case.bind_role;
    match (bind(&c, bind_role, DEFAULT_PATH, case.sql), &case.expected) {
        (Err(error), Outcome::BindError { code, message }) => {
            let want = (code.to_string(), message.to_string(), None, None);
            if parts(&error) == want {
                Ok(())
            } else {
                Err(format!(
                    "{pair} as {bind_role}: expected {want:?}, binding failed with {:?}",
                    parts(&error)
                ))
            }
        }
        (Err(error), expected) => Err(format!(
            "{pair} as {bind_role}: expected {expected:?}, binding failed with {:?}",
            parts(&error)
        )),
        (Ok(statement), expected) => {
            for change in case.after {
                change.apply(&mut c);
            }
            let role = case.check_role.unwrap_or(bind_role);
            let found = check(&statement.privileges, role, &c);
            match (expected, found) {
                (Outcome::Runs, Ok(())) => Ok(()),
                (Outcome::Denied(kind, name), Err(error)) => {
                    let want = (
                        "42501".to_owned(),
                        format!("permission denied for {kind} {name}"),
                        None,
                        None,
                    );
                    if parts(&error) == want {
                        Ok(())
                    } else {
                        Err(format!(
                            "{pair} as {role}: expected {want:?}, found {:?}",
                            parts(&error)
                        ))
                    }
                }
                (expected, found) => Err(format!(
                    "{pair} as {role}: expected {expected:?}, found {found:?}"
                )),
            }
        }
    }
}

/// `t_priv_check`: every pair of §5.2 and §5.3.
#[test]
fn t_priv_check() {
    let runs = Outcome::Runs;
    let cases: Vec<Case> = [
        // §5.2, as `r1`.
        case("SELECT * FROM t", "r1", "SELECT * FROM t", Outcome::Denied("table", "t")),
        case("SELECT a FROM pt", "r1", "SELECT a FROM pt", runs),
        case("SELECT b FROM pt", "r1", "SELECT b FROM pt", Outcome::Denied("table", "pt")),
        case("SELECT * FROM pt", "r1", "SELECT * FROM pt", Outcome::Denied("table", "pt")),
        case(
            "INSERT INTO pt(a) VALUES (1)",
            "r1",
            "INSERT INTO pt(a) VALUES (1)",
            Outcome::Denied("table", "pt"),
        ),
        case("SELECT f1()", "r1", "SELECT f1()", Outcome::Denied("function", "f1")),
        // `PREPARE pp AS SELECT a FROM pt`, then `EXECUTE pp`, and
        // `EXPLAIN SELECT a FROM pt`: before the REVOKE.
        case("EXECUTE pp", "r1", "SELECT a FROM pt", runs),
        case("EXPLAIN SELECT a FROM pt", "r1", "SELECT a FROM pt", runs),
        // After `REVOKE SELECT (a) ON pt FROM r1`: the statement was bound
        // before the REVOKE and is checked after it.
        Case {
            after: REVOKE_SELECT_A,
            ..case(
                "EXECUTE pp, after the REVOKE",
                "r1",
                "SELECT a FROM pt",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            after: REVOKE_SELECT_A,
            ..case(
                "EXPLAIN SELECT a FROM pt, after the REVOKE",
                "r1",
                "SELECT a FROM pt",
                Outcome::Denied("table", "pt"),
            )
        },
        // With EXECUTE on `int4pl(integer, integer)` and on `int8(integer)`
        // revoked from PUBLIC.
        Case {
            before: INT4PL_INT8_REVOKED,
            ..case(
                "SELECT a + 1 FROM pt",
                "r1",
                "SELECT a + 1 FROM pt",
                Outcome::Denied("function", "int4pl"),
            )
        },
        Case {
            before: INT4PL_INT8_REVOKED,
            ..case("SELECT 1 + 1", "r1", "SELECT 1 + 1", Outcome::Denied("function", "int4pl"))
        },
        Case {
            before: INT4PL_INT8_REVOKED,
            ..case(
                "SELECT a FROM pt WHERE a + 1 > 0",
                "r1",
                "SELECT a FROM pt WHERE a + 1 > 0",
                Outcome::Denied("function", "int4pl"),
            )
        },
        Case {
            before: INT4PL_INT8_REVOKED,
            ..case(
                "SELECT a::int8 FROM pt",
                "r1",
                "SELECT a::int8 FROM pt",
                Outcome::Denied("function", "int8"),
            )
        },
        // Bound as `postgres`, run as `r1`: `PREPARE pq AS SELECT * FROM t`,
        // `SET ROLE r1`, `EXECUTE pq` and `EXPLAIN EXECUTE pq`.
        Case {
            check_role: Some("r1"),
            ..case("EXECUTE pq", "postgres", "SELECT * FROM t", Outcome::Denied("table", "t"))
        },
        Case {
            check_role: Some("r1"),
            ..case(
                "EXPLAIN EXECUTE pq",
                "postgres",
                "SELECT * FROM t",
                Outcome::Denied("table", "t"),
            )
        },
        // §5.2, as `r3`.
        case("SELECT a FROM t FOR UPDATE", "r3", "SELECT a FROM t FOR UPDATE", Outcome::Denied("table", "t")),
        case("SELECT a FROM t FOR SHARE", "r3", "SELECT a FROM t FOR SHARE", Outcome::Denied("table", "t")),
        case("SELECT count(*) FROM t", "r3", "SELECT count(*) FROM t", runs),
        case("SELECT count(*) FROM cp", "r3", "SELECT count(*) FROM cp", runs),
        case("SELECT 1 FROM cp", "r3", "SELECT 1 FROM cp", runs),
        case("INSERT INTO np VALUES (1)", "r3", "INSERT INTO np VALUES (1)", runs),
        case(
            "SELECT count(*) FROM np",
            "r3",
            "SELECT count(*) FROM np",
            Outcome::Denied("table", "np"),
        ),
        case(
            "INSERT INTO np VALUES (1) RETURNING a",
            "r3",
            "INSERT INTO np VALUES (1) RETURNING a",
            Outcome::Denied("table", "np"),
        ),
        case("UPDATE np SET a = 1", "r3", "UPDATE np SET a = 1", Outcome::Denied("table", "np")),
        case("DELETE FROM np", "r3", "DELETE FROM np", Outcome::Denied("table", "np")),
        // As `r4`, which holds UPDATE on `t (a)`: both run.
        case("SELECT a FROM t FOR UPDATE", "r4", "SELECT a FROM t FOR UPDATE", runs),
        case("SELECT a FROM t FOR SHARE", "r4", "SELECT a FROM t FOR SHARE", runs),
        // §5.2, as `r5`: the common columns, on the right input's side.
        case(
            "SELECT d FROM t JOIN u USING (a)",
            "r5",
            "SELECT d FROM t JOIN u USING (a)",
            Outcome::Denied("table", "u"),
        ),
        case(
            "SELECT d FROM t NATURAL JOIN u",
            "r5",
            "SELECT d FROM t NATURAL JOIN u",
            Outcome::Denied("table", "u"),
        ),
        case("SELECT d FROM t JOIN u ON true", "r5", "SELECT d FROM t JOIN u ON true", runs),
        // As `r5m` (follow-up C-2-SPEC-F3): the left input's copy.
        case(
            "SELECT b FROM t JOIN u USING (a)",
            "r5m",
            "SELECT b FROM t JOIN u USING (a)",
            Outcome::Denied("table", "t"),
        ),
        case(
            "SELECT b FROM t NATURAL JOIN u",
            "r5m",
            "SELECT b FROM t NATURAL JOIN u",
            Outcome::Denied("table", "t"),
        ),
        case("SELECT b FROM t JOIN u ON true", "r5m", "SELECT b FROM t JOIN u ON true", runs),
        // §5.2, ON CONFLICT on `t`, as `r6`.
        case(
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO NOTHING",
            "r6",
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO NOTHING",
            Outcome::Denied("table", "t"),
        ),
        case(
            "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
            "r6",
            "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
            runs,
        ),
        // As `r7`.
        case(
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z'",
            "r7",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z'",
            runs,
        ),
        case(
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO NOTHING",
            "r7",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO NOTHING",
            runs,
        ),
        case(
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
            "r7",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
            Outcome::Denied("table", "t"),
        ),
        // As `r7`, the target by its name inside DO UPDATE's SET and WHERE
        // (§5.2; card C-2c, QUEUE row C-2a-F6).
        case(
            "Insert: … DO UPDATE SET b = t.b || 'y'",
            "r7",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = t.b || 'y'",
            Outcome::Denied("table", "t"),
        ),
        case(
            "Insert: … DO UPDATE SET b = 'z' WHERE t.c > 0",
            "r7",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z' WHERE t.c > 0",
            Outcome::Denied("table", "t"),
        ),
        // As `r12`.
        case(
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
            "r12",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
            runs,
        ),
        case(
            "Insert: … SET b = excluded.c::text",
            "r12",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.c::text",
            Outcome::Denied("table", "t"),
        ),
        case(
            "Insert: … SET b = 'q' WHERE excluded.c > 0",
            "r12",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'q' WHERE excluded.c > 0",
            Outcome::Denied("table", "t"),
        ),
        // As `r13`.
        case(
            "Insert: … ON CONFLICT (a) DO UPDATE SET b = 'z'",
            "r13",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'z'",
            Outcome::Denied("table", "t"),
        ),
        // As `r8`.
        case(
            "Insert: … DO UPDATE SET b = excluded.b",
            "r8",
            "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
            Outcome::Denied("table", "t"),
        ),
        // §5.2, as `r10`.
        case("INSERT INTO t VALUES (10)", "r10", "INSERT INTO t VALUES (10)", runs),
        case("INSERT INTO t DEFAULT VALUES", "r10", "INSERT INTO t DEFAULT VALUES", runs),
        case("UPDATE t SET a = 1", "r10", "UPDATE t SET a = 1", runs),
        case(
            "INSERT INTO t VALUES (11, 'x')",
            "r10",
            "INSERT INTO t VALUES (11, 'x')",
            Outcome::Denied("table", "t"),
        ),
        case(
            "INSERT INTO t(a, b) VALUES (9, DEFAULT)",
            "r10",
            "INSERT INTO t(a, b) VALUES (9, DEFAULT)",
            Outcome::Denied("table", "t"),
        ),
        case(
            "UPDATE t SET a = 1 WHERE c = 0",
            "r10",
            "UPDATE t SET a = 1 WHERE c = 0",
            Outcome::Denied("table", "t"),
        ),
        case("UPDATE t SET a = c", "r10", "UPDATE t SET a = c", Outcome::Denied("table", "t")),
        case("DELETE FROM t", "r10", "DELETE FROM t", Outcome::Denied("table", "t")),
        case(
            "INSERT INTO t(a) SELECT a FROM u",
            "r10",
            "INSERT INTO t(a) SELECT a FROM u",
            Outcome::Denied("table", "u"),
        ),
        // §5.2, as `r14`.
        case("DELETE FROM t", "r14", "DELETE FROM t", runs),
        case(
            "DELETE FROM t WHERE c = 0",
            "r14",
            "DELETE FROM t WHERE c = 0",
            Outcome::Denied("table", "t"),
        ),
        case(
            "DELETE FROM t RETURNING a",
            "r14",
            "DELETE FROM t RETURNING a",
            Outcome::Denied("table", "t"),
        ),
        // §5.2, as `r2`, with EXECUTE on `int4eq(integer, integer)` revoked
        // from PUBLIC (follow-up C-2a-F2).
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "SELECT * FROM t JOIN u USING (a)",
                "r2",
                "SELECT * FROM t JOIN u USING (a)",
                Outcome::Denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "SELECT * FROM t NATURAL JOIN u",
                "r2",
                "SELECT * FROM t NATURAL JOIN u",
                Outcome::Denied("function", "int4eq"),
            )
        },
        case("SELECT d FROM t JOIN u ON true", "r2", "SELECT d FROM t JOIN u ON true", runs),
        // With EXECUTE on `numeric(integer)` revoked from PUBLIC.
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM t JOIN (SELECT n AS a FROM tv) v USING (a)",
                "r2",
                "SELECT 1 FROM t JOIN (SELECT n AS a FROM tv) v USING (a)",
                Outcome::Denied("function", "numeric"),
            )
        },
        case("SELECT 1 FROM t JOIN tv ON true", "r2", "SELECT 1 FROM t JOIN tv ON true", runs),
        // With EXECUTE on `int8(integer)` revoked from PUBLIC: a read merged
        // column's conversion, and the one an enclosing join's comparison reads.
        Case {
            before: INT8_REVOKED,
            ..case(
                "SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
                "r2",
                "SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
                Outcome::Denied("function", "int8"),
            )
        },
        Case {
            before: INT8_REVOKED,
            ..case(
                "SELECT 1 … JOIN t w USING (a)",
                "r2",
                "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a) JOIN t w USING (a)",
                Outcome::Denied("function", "int8"),
            )
        },
        Case {
            before: INT8_REVOKED,
            ..case(
                "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
                "r2",
                "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
                runs,
            )
        },
        Case {
            before: INT8_REVOKED,
            ..case(
                "SELECT v.a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
                "r2",
                "SELECT v.a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)",
                runs,
            )
        },
        Case {
            before: INT8_REVOKED,
            ..case(
                "SELECT 1 … JOIN t w ON true",
                "r2",
                "SELECT 1 FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a) JOIN t w ON true",
                runs,
            )
        },
        // §5.3: as `r1`, `SELECT * FROM ps.x` needs USAGE at binding.
        Case {
            expected: Outcome::BindError {
                code: "42501",
                message: "permission denied for schema ps",
            },
            ..case("SELECT * FROM ps.x", "r1", "SELECT * FROM ps.x", runs)
        },
        // USAGE is asked after the database check of a three-part name and
        // before the lookup inside the schema (card C-2b, Work 3): as `r2`,
        // which holds no USAGE on `s2`, the current database's `s2.t` is
        // denied for the schema, and another database's is refused first.
        Case {
            expected: Outcome::BindError {
                code: "42501",
                message: "permission denied for schema s2",
            },
            ..case("SELECT * FROM postgres.s2.t", "r2", "SELECT * FROM postgres.s2.t", runs)
        },
        Case {
            expected: Outcome::BindError {
                code: "0A000",
                message: "cross-database references are not implemented: \"otherdb.s2.t\"",
            },
            ..case("SELECT * FROM otherdb.s2.t", "r2", "SELECT * FROM otherdb.s2.t", runs)
        },
        // `PREPARE q2 AS SELECT * FROM ps.x` as `postgres`, `SET ROLE r1`,
        // `EXECUTE q2`: it runs, since `r1` holds SELECT on `ps.x`.
        Case {
            check_role: Some("r1"),
            ..case("EXECUTE q2", "postgres", "SELECT * FROM ps.x", runs)
        },
        // `PREPARE q AS SELECT * FROM ps.x` as `r9`, `EXECUTE q`: it runs.
        case("EXECUTE q", "r9", "SELECT * FROM ps.x", runs),
        // §8 O-8 (functions a plan drops are recorded, stricter than PG 17.11,
        // which runs the first two): with EXECUTE on `int8(integer)` revoked
        // from PUBLIC, as `r2`, each is `permission denied for function
        // int8`. A column is recorded read or not: as `r5`, which holds
        // SELECT on `u (d)` alone there, `permission denied for table u`.
        Case {
            before: INT8_REVOKED,
            ..case(
                "O-8: SELECT 1 FROM (SELECT a::int8 FROM u) s",
                "r2",
                "SELECT 1 FROM (SELECT a::int8 FROM u) s",
                Outcome::Denied("function", "int8"),
            )
        },
        Case {
            before: INT8_REVOKED,
            ..case(
                "O-8: SELECT 1 FROM (SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)) s",
                "r2",
                "SELECT 1 FROM (SELECT a FROM u LEFT JOIN (SELECT c AS a FROM t) v USING (a)) s",
                Outcome::Denied("function", "int8"),
            )
        },
        Case {
            before: INT8_REVOKED,
            ..case(
                "O-8: SELECT 1 FROM (SELECT a::int8 FROM u OFFSET 0) s",
                "r2",
                "SELECT 1 FROM (SELECT a::int8 FROM u OFFSET 0) s",
                Outcome::Denied("function", "int8"),
            )
        },
        case(
            "O-8: SELECT 1 FROM (SELECT a FROM u) s",
            "r5",
            "SELECT 1 FROM (SELECT a FROM u) s",
            Outcome::Denied("table", "u"),
        ),
        // Card C-2a-F5 (mutant PRIV-LOCK-TOP-ONLY): as `r3`, which holds
        // SELECT on `t` alone, the clause pushed into the subquery locks `t`.
        case(
            "SELECT * FROM (SELECT a FROM t) s FOR UPDATE",
            "r3",
            "SELECT * FROM (SELECT a FROM t) s FOR UPDATE",
            Outcome::Denied("table", "t"),
        ),
        // The control: the same role with UPDATE on `t` added.
        Case {
            before: UPDATE_ON_T,
            ..case(
                "SELECT * FROM (SELECT a FROM t) s FOR UPDATE, with UPDATE on t",
                "r3",
                "SELECT * FROM (SELECT a FROM t) s FOR UPDATE",
                runs,
            )
        },
        // Verdict C-2a's second pair (PG 17.11): a role with SELECT on `t`
        // and on `u` needs UPDATE on `u` alone (`r2`: SELECT on every table
        // of `public`, no UPDATE).
        case(
            "SELECT * FROM (SELECT a FROM t) s, u FOR UPDATE OF u",
            "r2",
            "SELECT * FROM (SELECT a FROM t) s, u FOR UPDATE OF u",
            Outcome::Denied("table", "u"),
        ),
        // An expression subquery's own locking clause (card C-2a-F5): `r2`
        // holds SELECT on every table of `public`, and no UPDATE.
        case(
            "SELECT (SELECT a FROM u LIMIT 1 FOR UPDATE) FROM t",
            "r2",
            "SELECT (SELECT a FROM u LIMIT 1 FOR UPDATE) FROM t",
            Outcome::Denied("table", "u"),
        ),
        // The card's T-3, the order of failures, and T-4, the names in 42501,
        // which the doc does not give (the gate's to confirm): the relation
        // entries in range-table order, then the functions; a relation by its
        // catalog name, neither aliased nor schema-qualified.
        case("SELECT 1", "r1", "SELECT 1", runs),
        case("SELECT * FROM pt, t", "r1", "SELECT * FROM pt, t", Outcome::Denied("table", "pt")),
        case("SELECT * FROM t, pt", "r1", "SELECT * FROM t, pt", Outcome::Denied("table", "t")),
        case("SELECT f1() FROM t", "r1", "SELECT f1() FROM t", Outcome::Denied("table", "t")),
        case("SELECT * FROM t AS x", "r1", "SELECT * FROM t AS x", Outcome::Denied("table", "t")),
        case("SELECT * FROM public.t", "r1", "SELECT * FROM public.t", Outcome::Denied("table", "t")),
        // Card C-2c (QUEUE row C-2a-F6): a locking clause in an arm of a set
        // operation fails at binding, as PG 17.11 refuses it (observed by card
        // C-2b, `x3`, as `postgres` and as `r3`).
        Case {
            expected: Outcome::BindError {
                code: "0A000",
                message: "FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT",
            },
            ..case(
                "(SELECT a FROM t) UNION (SELECT a FROM u FOR UPDATE)",
                "r3",
                "(SELECT a FROM t) UNION (SELECT a FROM u FOR UPDATE)",
                runs,
            )
        },
        Case {
            expected: Outcome::BindError {
                code: "0A000",
                message: "FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT",
            },
            ..case(
                "(SELECT a FROM t FOR UPDATE) UNION (SELECT a FROM u)",
                "r3",
                "(SELECT a FROM t FOR UPDATE) UNION (SELECT a FROM u)",
                runs,
            )
        },
        Case {
            expected: Outcome::BindError {
                code: "0A000",
                message: "FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT",
            },
            ..case(
                "SELECT a FROM t UNION (SELECT a FROM u FOR UPDATE)",
                "r3",
                "SELECT a FROM t UNION (SELECT a FROM u FOR UPDATE)",
                runs,
            )
        },
        Case {
            expected: Outcome::BindError {
                code: "0A000",
                message: "FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT",
            },
            ..case(
                "SELECT a FROM t UNION ALL (SELECT a FROM u FOR UPDATE)",
                "r3",
                "SELECT a FROM t UNION ALL (SELECT a FROM u FOR UPDATE)",
                runs,
            )
        },
        Case {
            expected: Outcome::BindError {
                code: "0A000",
                message: "FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT",
            },
            ..case(
                "SELECT * FROM ((SELECT a FROM t FOR UPDATE) UNION ALL SELECT a FROM u) s",
                "r3",
                "SELECT * FROM ((SELECT a FROM t FOR UPDATE) UNION ALL SELECT a FROM u) s",
                runs,
            )
        },
        // Verdict C-2b's R-1 (card C-2c, QUEUE row C-2b-F1): the array of an
        // ANY or ALL operand is read and called, and checked (PG 17.11, the
        // gate's `pg/g1.out`, A, as `r1`).
        case(
            "SELECT a FROM pt WHERE a = ANY (ARRAY[b])",
            "r1",
            "SELECT a FROM pt WHERE a = ANY (ARRAY[b])",
            Outcome::Denied("table", "pt"),
        ),
        case(
            "SELECT a FROM pt WHERE a = ALL (ARRAY[b, 1])",
            "r1",
            "SELECT a FROM pt WHERE a = ALL (ARRAY[b, 1])",
            Outcome::Denied("table", "pt"),
        ),
        case(
            "SELECT a = ANY (ARRAY[b]) FROM pt",
            "r1",
            "SELECT a = ANY (ARRAY[b]) FROM pt",
            Outcome::Denied("table", "pt"),
        ),
        case(
            "SELECT a FROM pt WHERE a = ANY (ARRAY[f1()])",
            "r1",
            "SELECT a FROM pt WHERE a = ANY (ARRAY[f1()])",
            Outcome::Denied("function", "f1"),
        ),
        case(
            "SELECT a FROM pt WHERE a = ANY (ARRAY[1, 2])",
            "r1",
            "SELECT a FROM pt WHERE a = ANY (ARRAY[1, 2])",
            runs,
        ),
        // Verdict C-2b's R-2 (card C-2c): the joins of UPDATE … FROM and
        // DELETE … USING items are read and called, and checked (PG 17.11,
        // the gate's `pg/g1.out`, B, as its role `g1`: here `r1` with `g1`'s
        // grants, T-10).
        Case {
            before: G1_ON_R1,
            ..case(
                "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
                "r1",
                "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            before: G1_ON_R1,
            ..case(
                "DELETE FROM t USING u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
                "r1",
                "DELETE FROM t USING u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            before: G1_ON_R1,
            ..case(
                "UPDATE t SET b = 'x' FROM u JOIN pt ON f1() = 1 WHERE t.a = u.a",
                "r1",
                "UPDATE t SET b = 'x' FROM u JOIN pt ON f1() = 1 WHERE t.a = u.a",
                Outcome::Denied("function", "f1"),
            )
        },
        Case {
            before: G1_ON_R1,
            ..case(
                "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = pt.a WHERE t.a = u.a",
                "r1",
                "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = pt.a WHERE t.a = u.a",
                runs,
            )
        },
        Case {
            before: G1_ON_R1,
            ..case(
                "SELECT 1 FROM t, u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
                "r1",
                "SELECT 1 FROM t, u JOIN pt ON u.a = pt.b WHERE t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        // The USING comparison's function: the doc's rule (§5.1, §8 O-8),
        // stricter than PG 17.11, which runs both by a merge join (T-11).
        Case {
            before: G1_ON_R1_INT4EQ_REVOKED,
            ..case(
                "UPDATE t SET b = 'x' FROM u JOIN pt USING (a)",
                "r1",
                "UPDATE t SET b = 'x' FROM u JOIN pt USING (a)",
                Outcome::Denied("function", "int4eq"),
            )
        },
        Case {
            before: G1_ON_R1_INT4EQ_REVOKED,
            ..case(
                "DELETE FROM t USING u JOIN pt USING (a)",
                "r1",
                "DELETE FROM t USING u JOIN pt USING (a)",
                Outcome::Denied("function", "int4eq"),
            )
        },
        // Verdict C-2b's C-2b-F2 (card C-2c): a column read in a JOIN ON
        // condition, in GROUP BY, in HAVING and in ORDER BY is checked (PG
        // 17.11, the gate's `pg/g1.out`, C, and `g3.out`, as `r5`). Gate
        // mutants G1 and G2 skip these reads.
        case(
            "SELECT d FROM t JOIN u ON t.a = u.a",
            "r5",
            "SELECT d FROM t JOIN u ON t.a = u.a",
            Outcome::Denied("table", "u"),
        ),
        case(
            "SELECT d FROM t LEFT JOIN u ON u.a > 0",
            "r5",
            "SELECT d FROM t LEFT JOIN u ON u.a > 0",
            Outcome::Denied("table", "u"),
        ),
        case(
            "SELECT d FROM u ORDER BY a",
            "r5",
            "SELECT d FROM u ORDER BY a",
            Outcome::Denied("table", "u"),
        ),
        case(
            "SELECT count(*) FROM u GROUP BY a",
            "r5",
            "SELECT count(*) FROM u GROUP BY a",
            Outcome::Denied("table", "u"),
        ),
        case(
            "SELECT count(*) FROM u HAVING max(a) > 0",
            "r5",
            "SELECT count(*) FROM u HAVING max(a) > 0",
            Outcome::Denied("table", "u"),
        ),
        // The controls: no column of `u` is read (`SELECT d FROM t JOIN u ON
        // true` is above).
        case(
            "SELECT count(*) FROM u HAVING count(*) > 0",
            "r5",
            "SELECT count(*) FROM u HAVING count(*) > 0",
            runs,
        ),
        case(
            "SELECT d FROM u GROUP BY d ORDER BY d",
            "r5",
            "SELECT d FROM u GROUP BY d ORDER BY d",
            runs,
        ),
    ]
    .into();
    // Every mismatch is reported, not the first alone.
    let failures: Vec<String> = cases
        .iter()
        .filter_map(|case| run_case(case).err())
        .collect();
    assert!(
        failures.is_empty(),
        "{} pair(s) differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert!(cases.len() >= 80, "{} pairs", cases.len());
}
