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
//!
//! Card C-2d (QUEUE rows C-2c-F1 to C-2c-F5): verdict C-2c's N pairs, the
//! joins of a parenthesized join on the right of a join, as its role `g1n`
//! (`r1` with five GRANTs) and as `r3`; the coercion of an ANY/ALL operand,
//! of `IN (subquery)` and of an array cast, as `r2` with EXECUTE on
//! `numeric(int4)` revoked (the gate's P2 and the drafter's, observed on PG
//! 17.11); and the pairs of the gate's mutants Y4 and Y1. N5's and P3g's 42501s
//! are the doc's rule (§5.1, §8 O-8), stricter than PG 17.11, as J6's is.
//!
//! Card C-2e (QUEUE row C-2d-F1): an array type's element length coercion,
//! as `r2` with EXECUTE on the element type's length function revoked, for
//! varchar, numeric, interval and timestamp (verdict C-2d's finding, the C-2d
//! gate's A13 to A16 and the drafter's rows, observed on PG 17.11), and a
//! common type that coerces no typmod (the drafter's rows). e8's, A13e's and
//! f8's 42501s are the doc's rule (§8 O-8), as P3g's is.
//!
//! Card C-2f (QUEUE rows C-2e-F1 to C-2e-F3; verdict C-2e's S1 to S3): a
//! typed NULL cast to a typmod'd array, and a common type with an unknown
//! input whose outer cast or assignment keeps its length node, denied under
//! the element type's revoke; an INSERT's VALUES source with a clause, its
//! reads and calls recorded; and the ORDER BY of a parenthesized SELECT,
//! which reads the SELECT's input. H07's and H09's 42501s are §8 O-8's rule
//! (card C-2f, T-2).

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
/// EXECUTE on `varchar(character varying, integer, boolean)` revoked from
/// PUBLIC: the length function of the slice's only same-type row whose
/// function takes a third argument (card C-2e, QUEUE row C-2d-F1).
const VARCHAR_REVOKED: &[Change] = &[revoked("varchar", &[1043, 23, 16])];
/// EXECUTE on `numeric(numeric, integer)` revoked from PUBLIC: the length
/// function, not `numeric(integer)` above.
const NUMERIC_LENGTH_REVOKED: &[Change] = &[revoked("numeric", &[1700, 23])];
/// EXECUTE on `interval(interval, integer)` revoked from PUBLIC.
const INTERVAL_REVOKED: &[Change] = &[revoked("interval", &[1186, 23])];
/// EXECUTE on `timestamp(timestamp without time zone, integer)` revoked from
/// PUBLIC.
const TIMESTAMP_REVOKED: &[Change] = &[revoked("timestamp", &[1114, 23])];
/// EXECUTE on `int4pl(integer, integer)` revoked from PUBLIC (card C-2f,
/// I10 and I11).
const INT4PL_REVOKED: &[Change] = &[revoked("int4pl", &[INT4, INT4])];
/// INSERT on `tv` granted to `r2`, with EXECUTE on `varchar(…)` revoked from
/// PUBLIC: verdict C-2e's role `r2i` (card C-2f, HI1 and HI2; `r2` holds
/// SELECT on every table of `public` and nothing else on `tv`).
const R2_INSERT_ON_TV: &[Change] = &[
    Change::GrantRelation {
        role: "r2",
        relation: "tv",
        privilege: Privilege::Insert,
    },
    revoked("varchar", &[1043, 23, 16]),
];
/// The same with UPDATE on `tv` too (card C-2f, HI3).
const R2_INSERT_UPDATE_ON_TV: &[Change] = &[
    Change::GrantRelation {
        role: "r2",
        relation: "tv",
        privilege: Privilege::Insert,
    },
    Change::GrantRelation {
        role: "r2",
        relation: "tv",
        privilege: Privilege::Update,
    },
    revoked("varchar", &[1043, 23, 16]),
];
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
/// Verdict C-2c's role `g1n` on `r1` (card C-2d, Work 3): `g1`'s grants plus
/// SELECT on `np`, the role the gate observed its N pairs as.
const G1N_ON_R1: &[Change] = &[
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
    Change::GrantRelation {
        role: "r1",
        relation: "np",
        privilege: Privilege::Select,
    },
];
/// The same five grants, with EXECUTE on `int4eq(integer, integer)` revoked
/// from PUBLIC: the nested join's USING comparison (card C-2d, N5).
const G1N_ON_R1_INT4EQ_REVOKED: &[Change] = &[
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
    Change::GrantRelation {
        role: "r1",
        relation: "np",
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
        // Card C-2d, follow-up C-2c-F1 (verdict C-2c's N pairs; PG 17.11,
        // the gate's `pg/c2c.out` and the drafter's `C-2d-card/pg/c2d.out`):
        // the ON condition and the USING comparisons of a parenthesized join
        // on the right of a join are read and called, and checked, as the
        // gate's role `g1n`: here `r1` with five GRANTs.
        Case {
            before: G1N_ON_R1,
            ..case(
                "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.b) ON t.a = u.a",
                "r1",
                "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.b) ON t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            before: G1N_ON_R1,
            ..case(
                "UPDATE t SET b = 'x' FROM u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a WHERE t.a = u.a",
                "r1",
                "UPDATE t SET b = 'x' FROM u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a WHERE t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            before: G1N_ON_R1,
            ..case(
                "DELETE FROM t USING u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a WHERE t.a = u.a",
                "r1",
                "DELETE FROM t USING u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a WHERE t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            before: G1N_ON_R1,
            ..case(
                "SELECT 1 FROM t JOIN (u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a) ON t.a = u.a",
                "r1",
                "SELECT 1 FROM t JOIN (u JOIN (np JOIN pt ON np.a = pt.b) ON u.a = np.a) ON t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            before: G1N_ON_R1,
            ..case(
                "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = (SELECT b FROM pt LIMIT 1)) ON t.a = u.a",
                "r1",
                "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = (SELECT b FROM pt LIMIT 1)) ON t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            before: G1N_ON_R1,
            ..case(
                "SELECT 1 FROM t JOIN (u JOIN pt ON f1() = 1) ON t.a = u.a",
                "r1",
                "SELECT 1 FROM t JOIN (u JOIN pt ON f1() = 1) ON t.a = u.a",
                Outcome::Denied("function", "f1"),
            )
        },
        // The controls: the column `r1`'s grant of `pt (a)` covers.
        Case {
            before: G1N_ON_R1,
            ..case(
                "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.a) ON t.a = u.a",
                "r1",
                "SELECT 1 FROM t JOIN (u JOIN pt ON u.a = pt.a) ON t.a = u.a",
                runs,
            )
        },
        Case {
            before: G1N_ON_R1,
            ..case(
                "UPDATE t SET b = 'x' FROM u JOIN (np JOIN pt ON np.a = pt.a) ON u.a = np.a WHERE t.a = u.a",
                "r1",
                "UPDATE t SET b = 'x' FROM u JOIN (np JOIN pt ON np.a = pt.a) ON u.a = np.a WHERE t.a = u.a",
                runs,
            )
        },
        Case {
            before: G1N_ON_R1,
            ..case(
                "DELETE FROM t USING u JOIN (np JOIN pt ON np.a = pt.a) ON u.a = np.a WHERE t.a = u.a",
                "r1",
                "DELETE FROM t USING u JOIN (np JOIN pt ON np.a = pt.a) ON u.a = np.a WHERE t.a = u.a",
                runs,
            )
        },
        // The nested join's USING comparison: the doc's rule (§5.1, §8 O-8),
        // stricter than PG 17.11, which runs it by a merge join.
        Case {
            before: G1N_ON_R1_INT4EQ_REVOKED,
            ..case(
                "SELECT 1 FROM t JOIN (u JOIN pt USING (a)) ON true",
                "r1",
                "SELECT 1 FROM t JOIN (u JOIN pt USING (a)) ON true",
                Outcome::Denied("function", "int4eq"),
            )
        },
        // A left-nested join was kept and checked at the base too: a control.
        Case {
            before: G1_ON_R1,
            ..case(
                "SELECT 1 FROM (u JOIN pt ON u.a = pt.b) JOIN t ON t.a = u.a",
                "r1",
                "SELECT 1 FROM (u JOIN pt ON u.a = pt.b) JOIN t ON t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        // A right-nested join whose ON holds a locking clause: `r3` holds
        // SELECT on `t` and no UPDATE on it, so the lock is denied (PG 17.11).
        case(
            "SELECT 1 FROM cp JOIN (t JOIN t t2 ON t.a = (SELECT a FROM t LIMIT 1 FOR UPDATE)) ON true",
            "r3",
            "SELECT 1 FROM cp JOIN (t JOIN t t2 ON t.a = (SELECT a FROM t LIMIT 1 FOR UPDATE)) ON true",
            Outcome::Denied("table", "t"),
        ),
        case(
            "SELECT 1 FROM cp JOIN (t JOIN t t2 ON t.a = (SELECT a FROM t LIMIT 1)) ON true",
            "r3",
            "SELECT 1 FROM cp JOIN (t JOIN t t2 ON t.a = (SELECT a FROM t LIMIT 1)) ON true",
            runs,
        ),
        // The gate's mutant Y4: the lock in a subquery under a DML join's ON
        // (PG 17.11, `pg/c2c.out` J9lock, as `g1`; here `r1` with its grants),
        // and its controls, the UPDATE form included (the drafter's J9lockU).
        Case {
            before: G1_ON_R1,
            ..case(
                "DELETE FROM t USING u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1 FOR UPDATE) WHERE t.a = u.a",
                "r1",
                "DELETE FROM t USING u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1 FOR UPDATE) WHERE t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            before: G1_ON_R1,
            ..case(
                "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1 FOR UPDATE) WHERE t.a = u.a",
                "r1",
                "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1 FOR UPDATE) WHERE t.a = u.a",
                Outcome::Denied("table", "pt"),
            )
        },
        Case {
            before: G1_ON_R1,
            ..case(
                "DELETE FROM t USING u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1) WHERE t.a = u.a",
                "r1",
                "DELETE FROM t USING u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1) WHERE t.a = u.a",
                runs,
            )
        },
        Case {
            before: G1_ON_R1,
            ..case(
                "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1) WHERE t.a = u.a",
                "r1",
                "UPDATE t SET b = 'x' FROM u JOIN pt ON u.a = (SELECT a FROM pt LIMIT 1) WHERE t.a = u.a",
                runs,
            )
        },
        // The gate's mutant Y1: the lone parenthesized locking shapes bind
        // (PG 17.11, `pg/c2c.out` T9a, T9b and T9d, as `r3`, which holds no
        // UPDATE on `t`), and the control without a clause.
        case(
            "(SELECT a FROM t FOR UPDATE)",
            "r3",
            "(SELECT a FROM t FOR UPDATE)",
            Outcome::Denied("table", "t"),
        ),
        case(
            "SELECT * FROM ((SELECT a FROM t FOR UPDATE)) s",
            "r3",
            "SELECT * FROM ((SELECT a FROM t FOR UPDATE)) s",
            Outcome::Denied("table", "t"),
        ),
        case("(SELECT a FROM t)", "r3", "(SELECT a FROM t)", runs),
        // Card C-2d, follow-up C-2c-F1 (the gate's P2a and P2d, `pg/c2c2.out`;
        // the drafter's P3c, R3, P3h, R5 and R6): with EXECUTE on
        // `numeric(integer)` revoked from PUBLIC, an ANY/ALL array operand's
        // element cast is checked (PG 17.11's `make_scalar_array_op`).
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i])",
                "r2",
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i])",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[1, 2])",
                "r2",
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[1, 2])",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n = ALL (ARRAY[i])",
                "r2",
                "SELECT 1 FROM tv WHERE n = ALL (ARRAY[i])",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n = SOME (ARRAY[i])",
                "r2",
                "SELECT 1 FROM tv WHERE n = SOME (ARRAY[i])",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i + 1])",
                "r2",
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i + 1])",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[(SELECT i FROM tv LIMIT 1)])",
                "r2",
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[(SELECT i FROM tv LIMIT 1)])",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM t JOIN tv ON t.b = ANY (ARRAY[tv.tx]) WHERE tv.n = ANY (ARRAY[tv.i])",
                "r2",
                "SELECT 1 FROM t JOIN tv ON t.b = ANY (ARRAY[tv.tx]) WHERE tv.n = ANY (ARRAY[tv.i])",
                Outcome::Denied("function", "numeric"),
            )
        },
        // The same rule in PG17's second place: a subquery operand's one
        // output (the drafter's P3e and R1).
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n = ANY (SELECT i FROM tv)",
                "r2",
                "SELECT 1 FROM tv WHERE n = ANY (SELECT i FROM tv)",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n IN (SELECT i FROM tv)",
                "r2",
                "SELECT 1 FROM tv WHERE n IN (SELECT i FROM tv)",
                Outcome::Denied("function", "numeric"),
            )
        },
        // An array cast's element function (the drafter's P3f and P3g; P3g is
        // §8 O-8's kind, which PG 17.11 runs).
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT ARRAY[i]::numeric[] FROM tv",
                "r2",
                "SELECT ARRAY[i]::numeric[] FROM tv",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM (SELECT ARRAY[i]::numeric[] FROM tv) s",
                "r2",
                "SELECT 1 FROM (SELECT ARRAY[i]::numeric[] FROM tv) s",
                Outcome::Denied("function", "numeric"),
            )
        },
        // The controls: an IN list, the left operand's cast, the array's own
        // element cast and a scalar subquery's were denied at the base too.
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n IN (i)",
                "r2",
                "SELECT 1 FROM tv WHERE n IN (i)",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE i = ANY (ARRAY[n])",
                "r2",
                "SELECT 1 FROM tv WHERE i = ANY (ARRAY[n])",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i, n])",
                "r2",
                "SELECT 1 FROM tv WHERE n = ANY (ARRAY[i, n])",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE n = (SELECT i FROM tv LIMIT 1)",
                "r2",
                "SELECT 1 FROM tv WHERE n = (SELECT i FROM tv LIMIT 1)",
                Outcome::Denied("function", "numeric"),
            )
        },
        // No cast, so nothing denied, where the element already is the
        // operator's right input: the gate's control P2e, observed on PG 17.11
        // under the same revoke as P2a to P2d (`pg/c2c2.out`), and the
        // drafter's P4a, observed with EXECUTE on `int8(integer)` revoked
        // instead (`C-2d-card/pg/c2d.out`). Under each revoke the pair shows
        // that no such cast is recorded.
        Case {
            before: NUMERIC_REVOKED,
            ..case(
                "SELECT 1 FROM t JOIN (u JOIN tv ON u.a = tv.i) ON true",
                "r2",
                "SELECT 1 FROM t JOIN (u JOIN tv ON u.a = tv.i) ON true",
                runs,
            )
        },
        Case {
            before: INT8_REVOKED,
            ..case(
                "SELECT 1 FROM t WHERE c = ANY (ARRAY[a])",
                "r2",
                "SELECT 1 FROM t WHERE c = ANY (ARRAY[a])",
                runs,
            )
        },
        // Card C-2e, follow-up C-2d-F1 (verdict C-2d's finding; the C-2d
        // gate's A13 to A16, `pg/g2d.out` and `g2d2.out`, and the drafter's
        // `C-2e-card/pg/c2e.out` to `c2e6.out`): with EXECUTE on
        // `varchar(character varying, integer, boolean)` revoked from PUBLIC,
        // an array type's element length coercion is checked, in a cast, a
        // typed constant, an element cast to its array, an ANY operand's
        // array and a VALUES row (PG 17.11's `ArrayCoerceExpr`, denied there
        // for a column and a folded constant alike), as `r2`.
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT ARRAY[v]::varchar(2)[] FROM tv",
                "r2",
                "SELECT ARRAY[v]::varchar(2)[] FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT CAST(ARRAY[v] AS varchar(2)[]) FROM tv",
                "r2",
                "SELECT CAST(ARRAY[v] AS varchar(2)[]) FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE ARRAY[v]::varchar(2)[] IS NOT NULL",
                "r2",
                "SELECT 1 FROM tv WHERE ARRAY[v]::varchar(2)[] IS NOT NULL",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT ARRAY['abc']::varchar(2)[]",
                "r2",
                "SELECT ARRAY['abc']::varchar(2)[]",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT '{abc}'::varchar(2)[]",
                "r2",
                "SELECT '{abc}'::varchar(2)[]",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT ARRAY['abc']::varchar(3)[]",
                "r2",
                "SELECT ARRAY['abc']::varchar(3)[]",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT '{abc}'::varchar(3)[]",
                "r2",
                "SELECT '{abc}'::varchar(3)[]",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT v::varchar(2)[] FROM tv",
                "r2",
                "SELECT v::varchar(2)[] FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT v::varchar(3)[] FROM tv",
                "r2",
                "SELECT v::varchar(3)[] FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT ARRAY[i]::varchar(2)[] FROM tv",
                "r2",
                "SELECT ARRAY[i]::varchar(2)[] FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT 1 FROM tv ORDER BY ARRAY[v]::varchar(2)[]",
                "r2",
                "SELECT 1 FROM tv ORDER BY ARRAY[v]::varchar(2)[]",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT (SELECT ARRAY[v] FROM tv LIMIT 1)::varchar(2)[]",
                "r2",
                "SELECT (SELECT ARRAY[v] FROM tv LIMIT 1)::varchar(2)[]",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE v = ANY (ARRAY[v]::varchar(2)[])",
                "r2",
                "SELECT 1 FROM tv WHERE v = ANY (ARRAY[v]::varchar(2)[])",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "VALUES ('{abc}'::varchar(2)[])",
                "r2",
                "VALUES ('{abc}'::varchar(2)[])",
                Outcome::Denied("function", "varchar"),
            )
        },
        // §8 O-8's kind, as P3g's: PG 17.11 runs both, a coercion to a
        // looser typmod that leaves no call in its plan, and an output its
        // plan drops. §5.1's rule denies them here.
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "O-8: SELECT ARRAY[v]::varchar(5)[] FROM tv",
                "r2",
                "SELECT ARRAY[v]::varchar(5)[] FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "O-8: SELECT 1 FROM (SELECT ARRAY[v]::varchar(2)[] FROM tv) s",
                "r2",
                "SELECT 1 FROM (SELECT ARRAY[v]::varchar(2)[] FROM tv) s",
                Outcome::Denied("function", "varchar"),
            )
        },
        // The scalar form: the control, denied at the base too.
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT v::varchar(2) FROM tv",
                "r2",
                "SELECT v::varchar(2) FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        // The controls that run: the typmod is the array's own, so there is
        // no node, and an element cast to an array of no typmod. PG 17.11
        // denies none of them for the function: the first three it runs
        // (`c2e.out`, e9 and e16; `g2d2.out`, V10ctl), and the fourth it
        // binds, its I/O conversion failing only at execution (`c2e.out`, k1).
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT ARRAY[v]::varchar(3)[] FROM tv",
                "r2",
                "SELECT ARRAY[v]::varchar(3)[] FROM tv",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT ARRAY[v]::varchar[] FROM tv",
                "r2",
                "SELECT ARRAY[v]::varchar[] FROM tv",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT COALESCE(ARRAY[v], ARRAY[v])::varchar(3)[] FROM tv",
                "r2",
                "SELECT COALESCE(ARRAY[v], ARRAY[v])::varchar(3)[] FROM tv",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case("SELECT v::varchar[] FROM tv", "r2", "SELECT v::varchar[] FROM tv", runs)
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case("SELECT v::varchar(3) FROM tv", "r2", "SELECT v::varchar(3) FROM tv", runs)
        },
        // A common type whose inputs differ in typmod only is of no typmod,
        // so no length function is called (PG17 `select_common_typmod` and
        // `coerce_to_common_type`; 17.11 runs each under the same revoke,
        // where the base denied the first two).
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT COALESCE(v, 'q'::varchar) FROM tv",
                "r2",
                "SELECT COALESCE(v, 'q'::varchar) FROM tv",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT GREATEST(v, 'q'::varchar) FROM tv",
                "r2",
                "SELECT GREATEST(v, 'q'::varchar) FROM tv",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT v FROM tv UNION SELECT 'q'::varchar",
                "r2",
                "SELECT v FROM tv UNION SELECT 'q'::varchar",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT ARRAY[v] FROM tv UNION SELECT ARRAY['x'::varchar]",
                "r2",
                "SELECT ARRAY[v] FROM tv UNION SELECT ARRAY['x'::varchar]",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT COALESCE(ARRAY[v], ARRAY['x'::varchar]) FROM tv",
                "r2",
                "SELECT COALESCE(ARRAY[v], ARRAY['x'::varchar]) FROM tv",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case("SELECT COALESCE(v, v) FROM tv", "r2", "SELECT COALESCE(v, v) FROM tv", runs)
        },
        // The other length functions: `numeric(numeric, integer)`, not
        // `numeric(integer)`, with the scalar control; the array of the
        // column's own typmod runs.
        Case {
            before: NUMERIC_LENGTH_REVOKED,
            ..case(
                "SELECT ARRAY[n]::numeric(3,1)[] FROM tv",
                "r2",
                "SELECT ARRAY[n]::numeric(3,1)[] FROM tv",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_LENGTH_REVOKED,
            ..case(
                "SELECT '{1.0}'::numeric(3,1)[]",
                "r2",
                "SELECT '{1.0}'::numeric(3,1)[]",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_LENGTH_REVOKED,
            ..case(
                "SELECT n::numeric(3,1) FROM tv",
                "r2",
                "SELECT n::numeric(3,1) FROM tv",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: NUMERIC_LENGTH_REVOKED,
            ..case(
                "SELECT ARRAY[n]::numeric(5,2)[] FROM tv",
                "r2",
                "SELECT ARRAY[n]::numeric(5,2)[] FROM tv",
                runs,
            )
        },
        Case {
            before: INTERVAL_REVOKED,
            ..case(
                "SELECT ARRAY['1 day 01:02:03.456'::interval]::interval(1)[]",
                "r2",
                "SELECT ARRAY['1 day 01:02:03.456'::interval]::interval(1)[]",
                Outcome::Denied("function", "interval"),
            )
        },
        Case {
            before: INTERVAL_REVOKED,
            ..case(
                "SELECT '{1 day}'::interval(1)[]",
                "r2",
                "SELECT '{1 day}'::interval(1)[]",
                Outcome::Denied("function", "interval"),
            )
        },
        Case {
            before: INTERVAL_REVOKED,
            ..case(
                "SELECT ('1 day 01:02:03.456'::interval)::interval(1)",
                "r2",
                "SELECT ('1 day 01:02:03.456'::interval)::interval(1)",
                Outcome::Denied("function", "interval"),
            )
        },
        Case {
            before: INTERVAL_REVOKED,
            ..case(
                "SELECT ARRAY['1 day'::interval(1)]::interval(1)[]",
                "r2",
                "SELECT ARRAY['1 day'::interval(1)]::interval(1)[]",
                runs,
            )
        },
        Case {
            before: TIMESTAMP_REVOKED,
            ..case(
                "SELECT ARRAY['2020-01-01 01:02:03.456'::timestamp]::timestamp(0)[]",
                "r2",
                "SELECT ARRAY['2020-01-01 01:02:03.456'::timestamp]::timestamp(0)[]",
                Outcome::Denied("function", "timestamp"),
            )
        },
        Case {
            before: TIMESTAMP_REVOKED,
            ..case(
                "SELECT '{2020-01-01 00:00:00}'::timestamp(0)[]",
                "r2",
                "SELECT '{2020-01-01 00:00:00}'::timestamp(0)[]",
                Outcome::Denied("function", "timestamp"),
            )
        },
        // Card C-2f, follow-up C-2e-F1 (a) (verdict C-2e's S1; PG 17.11, the
        // C-2e gate's `g2e.out` H23 to H25, H27, H28): a typed NULL cast to an
        // array type with a typmod gets the element's length node, and is
        // denied under its function's revoke, where the base passed with no
        // node; `numeric(numeric, integer)` likewise (N2). The scalar typed
        // NULL keeps no node and runs (H27).
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT NULL::varchar(2)[]",
                "r2",
                "SELECT NULL::varchar(2)[]",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT CAST(NULL AS varchar(3)[])",
                "r2",
                "SELECT CAST(NULL AS varchar(3)[])",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE NULL::varchar(2)[] IS NULL",
                "r2",
                "SELECT 1 FROM tv WHERE NULL::varchar(2)[] IS NULL",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT NULL::varchar[]::varchar(2)[]",
                "r2",
                "SELECT NULL::varchar[]::varchar(2)[]",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: NUMERIC_LENGTH_REVOKED,
            ..case(
                "SELECT NULL::numeric(3,1)[]",
                "r2",
                "SELECT NULL::numeric(3,1)[]",
                Outcome::Denied("function", "numeric"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case("SELECT NULL::varchar(2)", "r2", "SELECT NULL::varchar(2)", runs)
        },
        // Card C-2f, follow-up C-2e-F1 (b) (verdict C-2e's S2; PG 17.11, the
        // C-2e gate's `g2e.out` H01 to H13, H20, H21 and N3, `g2e2.out` A1
        // and A2): a common type with an unknown input has no typmod, so the
        // outer cast or assignment keeps its length node and is denied. Each
        // of H01 to H21, HI1 to HI3 and N3 passed the base's check.
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT (CASE WHEN v = 'a' THEN v END)::varchar(3) FROM tv",
                "r2",
                "SELECT (CASE WHEN v = 'a' THEN v END)::varchar(3) FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT (CASE WHEN v = 'a' THEN v ELSE NULL END)::varchar(3) FROM tv",
                "r2",
                "SELECT (CASE WHEN v = 'a' THEN v ELSE NULL END)::varchar(3) FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION SELECT NULL) s",
                "r2",
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION SELECT NULL) s",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT x::varchar(3)[] FROM (SELECT ARRAY[v, NULL] AS x FROM tv) s",
                "r2",
                "SELECT x::varchar(3)[] FROM (SELECT ARRAY[v, NULL] AS x FROM tv) s",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT column1::varchar(3) FROM (VALUES ((SELECT v FROM tv LIMIT 1)), (NULL)) s",
                "r2",
                "SELECT column1::varchar(3) FROM (VALUES ((SELECT v FROM tv LIMIT 1)), (NULL)) s",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT GREATEST(v, NULL)::varchar(3) FROM tv",
                "r2",
                "SELECT GREATEST(v, NULL)::varchar(3) FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT (SELECT ARRAY[v, NULL] FROM tv LIMIT 1)::varchar(3)[]",
                "r2",
                "SELECT (SELECT ARRAY[v, NULL] FROM tv LIMIT 1)::varchar(3)[]",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION ALL SELECT NULL) s",
                "r2",
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION ALL SELECT NULL) s",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT x::varchar(3)[] FROM (SELECT ARRAY[v] AS x FROM tv UNION SELECT NULL) s",
                "r2",
                "SELECT x::varchar(3)[] FROM (SELECT ARRAY[v] AS x FROM tv UNION SELECT NULL) s",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT (CASE WHEN v = 'a' THEN ARRAY[v] END)::varchar(3)[] FROM tv",
                "r2",
                "SELECT (CASE WHEN v = 'a' THEN ARRAY[v] END)::varchar(3)[] FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT 1 FROM tv WHERE (CASE WHEN v = 'a' THEN v END)::varchar(3) IS NOT NULL",
                "r2",
                "SELECT 1 FROM tv WHERE (CASE WHEN v = 'a' THEN v END)::varchar(3) IS NOT NULL",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv INTERSECT SELECT NULL) s",
                "r2",
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv INTERSECT SELECT NULL) s",
                Outcome::Denied("function", "varchar"),
            )
        },
        // The same as INSERT's and UPDATE's assignments to `tv.v`, as `r2`
        // with INSERT on `tv` (verdict C-2e's `r2i`), and with UPDATE too.
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "INSERT INTO tv(v) SELECT x FROM (SELECT v AS x FROM tv UNION SELECT NULL) s",
                "r2",
                "INSERT INTO tv(v) SELECT x FROM (SELECT v AS x FROM tv UNION SELECT NULL) s",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "INSERT INTO tv(v) SELECT CASE WHEN v = 'a' THEN v END FROM tv",
                "r2",
                "INSERT INTO tv(v) SELECT CASE WHEN v = 'a' THEN v END FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_UPDATE_ON_TV,
            ..case(
                "UPDATE tv SET v = CASE WHEN v = 'a' THEN v END",
                "r2",
                "UPDATE tv SET v = CASE WHEN v = 'a' THEN v END",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: NUMERIC_LENGTH_REVOKED,
            ..case(
                "SELECT x::numeric(5,2) FROM (SELECT n AS x FROM tv UNION SELECT NULL) s",
                "r2",
                "SELECT x::numeric(5,2) FROM (SELECT n AS x FROM tv UNION SELECT NULL) s",
                Outcome::Denied("function", "numeric"),
            )
        },
        // C-2e-F1 (c): the "else −1" of an ARRAY's typmod, an element of
        // another typmod making it none (17.11, `g2e2.out` A1, A2; the
        // C-2e gate's mutant O5 passed both). Denied at the base too.
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT ARRAY[v, tx::varchar]::varchar(3)[] FROM tv",
                "r2",
                "SELECT ARRAY[v, tx::varchar]::varchar(3)[] FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT x::varchar(3)[] FROM (SELECT ARRAY[v, tx::varchar] AS x FROM tv) s",
                "r2",
                "SELECT x::varchar(3)[] FROM (SELECT ARRAY[v, tx::varchar] AS x FROM tv) s",
                Outcome::Denied("function", "varchar"),
            )
        },
        // The controls (17.11, `g2e.out` H14, H16, H22): every input is of
        // one typmod, so no node and no function. T-4's literal forms, whose
        // unknown input now coerces with no typmod, are `t_bind_common`'s
        // rows, by their output type (17.11 returns `abcdef`, `g2e4.out` Q3
        // to Q5).
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION SELECT v FROM tv) s",
                "r2",
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION SELECT v FROM tv) s",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION SELECT NULL::varchar(3)) s",
                "r2",
                "SELECT x::varchar(3) FROM (SELECT v AS x FROM tv UNION SELECT NULL::varchar(3)) s",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "SELECT GREATEST(v, v)::varchar(3) FROM tv",
                "r2",
                "SELECT GREATEST(v, v)::varchar(3) FROM tv",
                runs,
            )
        },
        // §8 O-8's kind, new with C-2e-F1 (b) (card C-2f, T-2): PG 17.11 runs
        // both (`g2e.out` H07, which its planner folds, and H09, whose cast
        // it applies to the elements inside the constructor, the NULL
        // folded); here the common type has no typmod, the node is built, and
        // §5.1's record holds its function, which denies the pair.
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "O-8: SELECT COALESCE(v, NULL)::varchar(3) FROM tv",
                "r2",
                "SELECT COALESCE(v, NULL)::varchar(3) FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "O-8: SELECT ARRAY[v, NULL]::varchar(3)[] FROM tv",
                "r2",
                "SELECT ARRAY[v, NULL]::varchar(3)[] FROM tv",
                Outcome::Denied("function", "varchar"),
            )
        },
        // Card C-2f, follow-up C-2e-F2 (verdict C-2e's S3; PG 17.11, the C-2e
        // gate's `g2e.out` I01 to I03, I05, I06, I09 to I11): an INSERT's
        // VALUES source with an ORDER BY, a LIMIT or an OFFSET is a general
        // query, its clauses bound and recorded, so what they read and call
        // is checked. Each of I01 to I03, I09 to I11 passed the base's check,
        // which held no clause. I04 (`… VALUES (5) FETCH FIRST (SELECT
        // count(c) FROM t) ROWS ONLY`) is not a row: the pin's parser takes a
        // literal only as FETCH's count and refuses the statement with 42601
        // before the binder, at the base and here (card C-2f, Work 0).
        Case {
            ..case(
                "INSERT INTO t(a) VALUES (21) ORDER BY (SELECT count(c) FROM t)",
                "r6",
                "INSERT INTO t(a) VALUES (21) ORDER BY (SELECT count(c) FROM t)",
                Outcome::Denied("table", "t"),
            )
        },
        Case {
            ..case(
                "INSERT INTO t(a) VALUES (3) LIMIT (SELECT count(c) FROM t)",
                "r6",
                "INSERT INTO t(a) VALUES (3) LIMIT (SELECT count(c) FROM t)",
                Outcome::Denied("table", "t"),
            )
        },
        Case {
            ..case(
                "INSERT INTO t(a) VALUES (4) OFFSET (SELECT count(c) FROM t)",
                "r6",
                "INSERT INTO t(a) VALUES (4) OFFSET (SELECT count(c) FROM t)",
                Outcome::Denied("table", "t"),
            )
        },
        Case {
            ..case(
                "INSERT INTO t(a) VALUES (9) ORDER BY (SELECT count(*) FROM u)",
                "r6",
                "INSERT INTO t(a) VALUES (9) ORDER BY (SELECT count(*) FROM u)",
                Outcome::Denied("table", "u"),
            )
        },
        Case {
            before: INT4PL_REVOKED,
            ..case(
                "INSERT INTO t(a) VALUES (10) ORDER BY 1 + 1",
                "r6",
                "INSERT INTO t(a) VALUES (10) ORDER BY 1 + 1",
                Outcome::Denied("function", "int4pl"),
            )
        },
        Case {
            before: INT4PL_REVOKED,
            ..case(
                "INSERT INTO t(a) VALUES (11) LIMIT 1 + 1",
                "r6",
                "INSERT INTO t(a) VALUES (11) LIMIT 1 + 1",
                Outcome::Denied("function", "int4pl"),
            )
        },
        // The controls: a VALUES source with no clause, and one with a sort
        // key that reads nothing (I05, I06).
        case("INSERT INTO t(a) VALUES (6)", "r6", "INSERT INTO t(a) VALUES (6)", runs),
        case(
            "INSERT INTO t(a) VALUES (7) ORDER BY 1",
            "r6",
            "INSERT INTO t(a) VALUES (7) ORDER BY 1",
            runs,
        ),
        // Card C-2f, follow-up C-2e-F3 (D-9 (a); the C-2f gate's `gate2.out`
        // Y01, Y02): an ORDER BY over a parenthesized SELECT is the SELECT's
        // own and reads its input, which is recorded. As `r1`, which holds
        // SELECT on `pt (a)` alone, `ORDER BY b` over `(SELECT a FROM pt)` is
        // denied for the table (42703 at the base), and `ORDER BY a` runs.
        case(
            "(SELECT a FROM pt) ORDER BY b",
            "r1",
            "(SELECT a FROM pt) ORDER BY b",
            Outcome::Denied("table", "pt"),
        ),
        case("(SELECT a FROM pt) ORDER BY a", "r1", "(SELECT a FROM pt) ORDER BY a", runs),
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
