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
//!
//! Card C-2i (QUEUE rows C-2f-F1 and its (b); verdict C-2f's class finding
//! and its mutant J2): an INSERT source whose leaf is a typed or an unknown
//! NULL assigned to a typmod'd column gets §3.4's length node at the
//! source's output, denied under the length function's revoke, as `r2` with
//! INSERT on `tv` (PG 17.11, the C-2f gate's `pg/gf.out` W and X11, and
//! `pg/gate3.out` V). W06's is §8 O-8's rule, stricter than 17.11 (card
//! C-2i, T-1). The assignment half of S1 has its rows on the double's
//! typmod'd array column `ta`, as the role `rw` (the C-2e gate's
//! `pg/g2e3.out` Z1 to Z4).
//!
//! Card C-2i's rework (verdict C-2i): two denials stricter than 17.11, of §8
//! O-8's kind, that the verdict's F3 named (follow-up C-2i-F3: an unknown NULL
//! in an INSERT … SELECT source with LIMIT, and a typed NULL of a FROM
//! subquery of an UPDATE … FROM, which run on 17.11, the C-2i gate's
//! `pg/g2i.out` H15 and H06); and the equality of a GROUP BY item by position
//! over an unknown literal, text after §3.3's resolution (follow-up C-2i-F2;
//! PG17 `addTargetToGroupList`: observed, the C-2i re-gate's
//! `~/.cache/nv3-review/regate-C-2i/pg/r2i.out` GU1 and GU1t make the key
//! text). That denial too is the doc's rule (§5.1, §8 O-8), stricter than
//! 17.11, which runs the statement with `texteq` revoked (the same re-gate's
//! `pg/r2i2.out` Q1; card C-2l, verdict C-2i's NIT 1).
//!
//! Card C-2j (the rest of draft 4's §5.2 pairs; a tests-only card after
//! C-2h and C-2i): every statement of §5.2's bullets that those cards left
//! out, as the bullets give it; the forms that never reach the check, as
//! bind errors (D-5); and three loops built once from the double's rows: the
//! per-member sweep over every btree or hash family member, `=` negator and
//! procedure of §3.1's types (D-3; `s4i` SM and SP), and the per-type
//! equality and hash families of §1.2's lists (D-4; `s4a` EQT, `s4f` P).

// Test code: its helpers may unwrap and panic (PLAN-v3 §6.1).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_sql::{AccessMethod, Catalog, FamilyRow, FuncRef, Privilege, privileges::check};
use support::{DEFAULT_PATH, MemCatalog, bind, on_stack, parts};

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
    /// Binding ends with this error, which carries a HINT: its SQLSTATE,
    /// message and hint (card C-2j's D-5 rows: §3.5's 42883s).
    BindErrorWithHint {
        /// The SQLSTATE.
        code: &'static str,
        /// The message.
        message: &'static str,
        /// The HINT.
        hint: &'static str,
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
/// INSERT on `tv` granted to `r2`, with EXECUTE on `numeric(numeric,
/// integer)` revoked from PUBLIC: the role `r2i` of `gf.sql` for the numeric
/// column (card C-2i, W08).
const R2_INSERT_ON_TV_NUMERIC_LENGTH_REVOKED: &[Change] = &[
    Change::GrantRelation {
        role: "r2",
        relation: "tv",
        privilege: Privilege::Insert,
    },
    revoked("numeric", &[1700, 23]),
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

// Card C-2h (draft 4 of §5.1): the types the pairs' revoked functions name,
// beyond `INT4` above.
const INT2: u32 = 21;
const INT8: u32 = 20;
const BOOL: u32 = 16;
const FLOAT4: u32 = 700;
const FLOAT8: u32 = 701;
const NUMERIC: u32 = 1700;
const TEXT: u32 = 25;
const BYTEA: u32 = 17;
const TIME: u32 = 1083;
const TIMESTAMP: u32 = 1114;
const INTERVAL: u32 = 1186;
const UUID: u32 = 2950;
const JSONB: u32 = 3802;
const ANYARRAY: u32 = 2277;
const CSTRING: u32 = 2275;
const OID: u32 = 26;
const CHAR: u32 = 18;
const INTERNAL: u32 = 2281;

/// EXECUTE on `texteq(text, text)` revoked from PUBLIC.
const TEXTEQ_REVOKED: &[Change] = &[revoked("texteq", &[TEXT, TEXT])];
/// EXECUTE on `numeric_eq(numeric, numeric)` revoked from PUBLIC.
const NUMERIC_EQ_REVOKED: &[Change] = &[revoked("numeric_eq", &[NUMERIC, NUMERIC])];
/// EXECUTE on `array_eq(anyarray, anyarray)` revoked from PUBLIC.
const ARRAY_EQ_REVOKED: &[Change] = &[revoked("array_eq", &[ANYARRAY, ANYARRAY])];
/// EXECUTE on `int8eq(int8, int8)` revoked from PUBLIC.
const INT8EQ_REVOKED: &[Change] = &[revoked("int8eq", &[INT8, INT8])];
/// `r2` with INSERT on `t` and EXECUTE on `int4eq(int4, int4)` revoked from
/// PUBLIC (card C-2l: an INSERT's source grouped by position).
const R2_INSERT_ON_T_INT4EQ_REVOKED: &[Change] = &[
    Change::GrantRelation {
        role: "r2",
        relation: "t",
        privilege: Privilege::Insert,
    },
    revoked("int4eq", &[INT4, INT4]),
];
/// EXECUTE on `byteaeq(bytea, bytea)` revoked from PUBLIC.
const BYTEAEQ_REVOKED: &[Change] = &[revoked("byteaeq", &[BYTEA, BYTEA])];
/// EXECUTE on `float8eq(float8, float8)` revoked from PUBLIC.
const FLOAT8EQ_REVOKED: &[Change] = &[revoked("float8eq", &[FLOAT8, FLOAT8])];
/// EXECUTE on `hashint4(int4)` revoked from PUBLIC.
const HASHINT4_REVOKED: &[Change] = &[revoked("hashint4", &[INT4])];
/// EXECUTE on `hashint4(int4)` and on `hashint8(int8)` revoked from PUBLIC.
const HASHINT4_INT8_REVOKED: &[Change] =
    &[revoked("hashint4", &[INT4]), revoked("hashint8", &[INT8])];
/// EXECUTE on `hash_numeric(numeric)` revoked from PUBLIC.
const HASH_NUMERIC_REVOKED: &[Change] = &[revoked("hash_numeric", &[NUMERIC])];
/// EXECUTE on `hashtext(text)` revoked from PUBLIC.
const HASHTEXT_REVOKED: &[Change] = &[revoked("hashtext", &[TEXT])];
/// EXECUTE on `int4ne(int4, int4)` revoked from PUBLIC.
const INT4NE_REVOKED: &[Change] = &[revoked("int4ne", &[INT4, INT4])];
/// EXECUTE on `int4ge(int4, int4)` revoked from PUBLIC.
const INT4GE_REVOKED: &[Change] = &[revoked("int4ge", &[INT4, INT4])];
/// EXECUTE on `int4lt(int4, int4)` revoked from PUBLIC.
const INT4LT_REVOKED: &[Change] = &[revoked("int4lt", &[INT4, INT4])];
/// EXECUTE on `int84ge(int8, int4)` revoked from PUBLIC.
const INT84GE_REVOKED: &[Change] = &[revoked("int84ge", &[INT8, INT4])];
/// EXECUTE on `int82eq(int8, int2)` revoked from PUBLIC.
const INT82EQ_REVOKED: &[Change] = &[revoked("int82eq", &[INT8, INT2])];
/// EXECUTE on `int48eq(int4, int8)` revoked from PUBLIC.
const INT48EQ_REVOKED: &[Change] = &[revoked("int48eq", &[INT4, INT8])];
/// EXECUTE on `int48lt(int4, int8)` revoked from PUBLIC.
const INT48LT_REVOKED: &[Change] = &[revoked("int48lt", &[INT4, INT8])];
/// EXECUTE on `int84le(int8, int4)` revoked from PUBLIC.
const INT84LE_REVOKED: &[Change] = &[revoked("int84le", &[INT8, INT4])];
/// EXECUTE on `btint4cmp(int4, int4)` revoked from PUBLIC.
const BTINT4CMP_REVOKED: &[Change] = &[revoked("btint4cmp", &[INT4, INT4])];
/// EXECUTE on `booleq(bool, bool)` revoked from PUBLIC.
const BOOLEQ_REVOKED: &[Change] = &[revoked("booleq", &[BOOL, BOOL])];
/// EXECUTE on `boolne(bool, bool)` revoked from PUBLIC.
const BOOLNE_REVOKED: &[Change] = &[revoked("boolne", &[BOOL, BOOL])];
/// EXECUTE on `textne(text, text)` revoked from PUBLIC.
const TEXTNE_REVOKED: &[Change] = &[revoked("textne", &[TEXT, TEXT])];
/// EXECUTE on `text_ge(text, text)` revoked from PUBLIC.
const TEXT_GE_REVOKED: &[Change] = &[revoked("text_ge", &[TEXT, TEXT])];
/// EXECUTE on `text_pattern_ge(text, text)` revoked from PUBLIC.
const TEXT_PATTERN_GE_REVOKED: &[Change] = &[revoked("text_pattern_ge", &[TEXT, TEXT])];
/// EXECUTE on `text_pattern_lt(text, text)` revoked from PUBLIC.
const TEXT_PATTERN_LT_REVOKED: &[Change] = &[revoked("text_pattern_lt", &[TEXT, TEXT])];
/// EXECUTE on `textnlike(text, text)` revoked from PUBLIC.
const TEXTNLIKE_REVOKED: &[Change] = &[revoked("textnlike", &[TEXT, TEXT])];
/// EXECUTE on `texticnlike(text, text)` revoked from PUBLIC.
const TEXTICNLIKE_REVOKED: &[Change] = &[revoked("texticnlike", &[TEXT, TEXT])];
/// EXECUTE on `textregexne(text, text)` revoked from PUBLIC.
const TEXTREGEXNE_REVOKED: &[Change] = &[revoked("textregexne", &[TEXT, TEXT])];
/// EXECUTE on `int4mul(int4, int4)` revoked from PUBLIC.
const INT4MUL_REVOKED: &[Change] = &[revoked("int4mul", &[INT4, INT4])];
/// EXECUTE on `now()` revoked from PUBLIC.
const NOW_REVOKED: &[Change] = &[revoked("now", &[])];
/// EXECUTE on `length(text)` revoked from PUBLIC.
const LENGTH_REVOKED: &[Change] = &[revoked("length", &[TEXT])];
/// EXECUTE on `lpad(text, int4, text)` revoked from PUBLIC.
const LPAD_3_REVOKED: &[Change] = &[revoked("lpad", &[TEXT, INT4, TEXT])];
/// EXECUTE on `date_pli(date, int4)` revoked from PUBLIC.
const DATE_PLI_REVOKED: &[Change] = &[revoked("date_pli", &[1082, INT4])];
/// EXECUTE on `int4out(int4)` revoked from PUBLIC.
const INT4OUT_REVOKED: &[Change] = &[revoked("int4out", &[INT4])];
/// EXECUTE on `textin(cstring)` revoked from PUBLIC.
const TEXTIN_REVOKED: &[Change] = &[revoked("textin", &[CSTRING])];
/// EXECUTE on `int4out(int4)` and on `textin(cstring)` revoked from PUBLIC.
const INT4OUT_TEXTIN_REVOKED: &[Change] =
    &[revoked("int4out", &[INT4]), revoked("textin", &[CSTRING])];
/// EXECUTE on `varcharin(cstring, oid, int4)` revoked from PUBLIC.
const VARCHARIN_REVOKED: &[Change] = &[revoked("varcharin", &[CSTRING, OID, INT4])];
/// EXECUTE on `textout(text)` revoked from PUBLIC.
const TEXTOUT_REVOKED: &[Change] = &[revoked("textout", &[TEXT])];
/// EXECUTE on `int4in(cstring)` revoked from PUBLIC.
const INT4IN_REVOKED: &[Change] = &[revoked("int4in", &[CSTRING])];
/// EXECUTE on `boolout(bool)` revoked from PUBLIC.
const BOOLOUT_REVOKED: &[Change] = &[revoked("boolout", &[BOOL])];
/// EXECUTE on `array_out(anyarray)` revoked from PUBLIC.
const ARRAY_OUT_REVOKED: &[Change] = &[revoked("array_out", &[ANYARRAY])];
/// EXECUTE on `array_in(cstring, oid, int4)` revoked from PUBLIC.
const ARRAY_IN_REVOKED: &[Change] = &[revoked("array_in", &[CSTRING, OID, INT4])];
/// EXECUTE on `hashchar("char")`, on `hashint2(int2)`, on `hashfloat4(float4)`,
/// on `hashfloat8(float8)`, on `hashvarlena(internal)`, on `time_hash(time)`,
/// on `timestamp_hash(timestamp)`, on `interval_hash(interval)`, on
/// `uuid_hash(uuid)` and on `jsonb_hash(jsonb)` revoked from PUBLIC, each alone.
/// (`hash_array`: an IN list over arrays is 42883 here, `array_eq` being
/// polymorphic and dropped (§8 O-3): card C-2j's bind-error row.)
/// `hashchar("char")`: bool's default hash class is `"char"`'s, a type it is
/// binary-coercible to (§1.2).
const HASHCHAR_REVOKED: &[Change] = &[revoked("hashchar", &[CHAR])];
const HASHINT2_REVOKED: &[Change] = &[revoked("hashint2", &[INT2])];
const HASHFLOAT4_REVOKED: &[Change] = &[revoked("hashfloat4", &[FLOAT4])];
const HASHFLOAT8_REVOKED: &[Change] = &[revoked("hashfloat8", &[FLOAT8])];
/// `hashvarlena(internal)`: the row PG17's `pg_proc` gives it (bytea's hash).
const HASHVARLENA_REVOKED: &[Change] = &[revoked("hashvarlena", &[INTERNAL])];
const TIME_HASH_REVOKED: &[Change] = &[revoked("time_hash", &[TIME])];
const TIMESTAMP_HASH_REVOKED: &[Change] = &[revoked("timestamp_hash", &[TIMESTAMP])];
const INTERVAL_HASH_REVOKED: &[Change] = &[revoked("interval_hash", &[INTERVAL])];
const UUID_HASH_REVOKED: &[Change] = &[revoked("uuid_hash", &[UUID])];
const JSONB_HASH_REVOKED: &[Change] = &[revoked("jsonb_hash", &[JSONB])];
/// The hints PG17 gives with §3.5's errors (card C-2j's D-5 rows).
const NO_OPERATOR_HINT: &str = "No operator matches the given name and argument types. You might need to add explicit type casts.";
const NO_FUNCTION_HINT: &str = "No function matches the given name and argument types. You might need to add explicit type casts.";

/// EXECUTE on `hash_array(anyarray)` revoked from PUBLIC.
const HASH_ARRAY_REVOKED: &[Change] = &[revoked("hash_array", &[ANYARRAY])];

/// K03: EXECUTE on `int48lt(int4, int8)` revoked from PUBLIC, and SELECT on
/// `ca (i)` revoked from `r2`.
const K03_NO_SELECT_ON_CA: &[Change] = &[
    revoked("int48lt", &[INT4, INT8]),
    Change::RevokeRelation {
        role: "r2",
        relation: "ca",
        privilege: Privilege::Select,
        columns: &[1],
    },
];
/// SELECT on `ca (i)` revoked from `r2` alone: the control of K03.
const K03_NO_SELECT_ONLY: &[Change] = &[Change::RevokeRelation {
    role: "r2",
    relation: "ca",
    privilege: Privilege::Select,
    columns: &[1],
}];

/// A 42501 `permission denied for %s %s`.
const fn denied(kind: &'static str, name: &'static str) -> Outcome {
    Outcome::Denied(kind, name)
}

/// A constant `k` nine times, comma-separated, as a string literal.
macro_rules! nine {
    ($k:literal) => {
        concat!(
            $k, ", ", $k, ", ", $k, ", ", $k, ", ", $k, ", ", $k, ", ", $k, ", ", $k, ", ", $k
        )
    };
}

/// A constant `k` eight times, comma-separated, as a string literal.
macro_rules! eight {
    ($k:literal) => {
        concat!(
            $k, ", ", $k, ", ", $k, ", ", $k, ", ", $k, ", ", $k, ", ", $k, ", ", $k
        )
    };
}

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
        (
            Err(error),
            Outcome::BindErrorWithHint {
                code,
                message,
                hint,
            },
        ) => {
            let want = (
                code.to_string(),
                message.to_string(),
                None,
                Some(hint.to_string()),
            );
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

// Card C-2j (the rest of draft 4's §5.2 pairs; a tests-only card after
// C-2h and C-2i): the loops. Each table is built once, at the start of
// `t_priv_check`, from the double's rows: to rebuild the catalog per
// statement is C-2g's 934 s, and the rows are the same for every pair. A
// built statement, tag or name is leaked for the test's run, since `Case`
// borrows `&'static str`.

/// A built pair: `r2` with EXECUTE on `function` revoked from PUBLIC, denied
/// that function.
fn built(tag: String, sql: String, function: &FuncRef, args: &[u32]) -> Case {
    let name: &'static str = function.name.clone().leak();
    let args: &'static [u32] = args.to_vec().leak();
    Case {
        pair: tag.leak(),
        bind_role: "r2",
        check_role: None,
        sql: sql.leak(),
        before: vec![revoked(name, args)].leak(),
        after: NO_CHANGE,
        expected: Outcome::Denied("function", name),
    }
}

/// The function's row in the double: its argument types.
fn args_of(catalog: &MemCatalog, function: &FuncRef) -> Vec<u32> {
    let row = catalog
        .function_by_id(function.id.0)
        .unwrap_or_else(|| panic!("no function row for {}", function.name));
    row.args.clone()
}

/// The types of the per-member sweep (card C-2j, D-3; §5.2's per-member
/// sentence): §3.1's 17 scalar types and `anyarray`, each with the spelling
/// of §3.1's first column (`anyarray` as `int4[]`) and the constant `k` the
/// card names.
const SWEEP_TYPES: [(u32, &str, &str); 18] = [
    (BOOL, "bool", "true"),
    (INT2, "int2", "1"),
    (INT4, "int4", "1"),
    (INT8, "int8", "1"),
    (FLOAT4, "float4", "1.5"),
    (FLOAT8, "float8", "1.5"),
    (NUMERIC, "numeric", "1.5"),
    (TEXT, "text", "x"),
    (1043, "varchar", "x"),
    (BYTEA, "bytea", "\\x01"),
    (1082, "date", "2020-01-01"),
    (TIME, "time", "10:00"),
    (TIMESTAMP, "timestamp", "2020-01-01 10:00:00"),
    (1184, "timestamptz", "2020-01-01 10:00:00+00"),
    (INTERVAL, "interval", "1 day"),
    (UUID, "uuid", "00000000-0000-0000-0000-000000000000"),
    (JSONB, "jsonb", "{\"a\":1}"),
    (ANYARRAY, "int4[]", "{1}"),
];

/// `text_pattern_ops`, the btree family whose members are named `~<~` and
/// its kin (PG17's `pg_opfamily` oid; §1.2).
const TEXT_PATTERN_OPS: u64 = 2095;

/// The operator of a member by its strategy (§1.2): a btree family's `<`,
/// `<=`, `=`, `>=` and `>`, `text_pattern_ops`'s `~<~`, `~<=~`, `=`,
/// `~>=~` and `~>~`; a hash family's one member is `=`.
fn member_operator(family: &FamilyRow, strategy: u8) -> &'static str {
    if family.method == AccessMethod::Hash {
        return "=";
    }
    match (family.id.0 == TEXT_PATTERN_OPS, strategy) {
        (false, 1) => "<",
        (false, 2) => "<=",
        (false, 3) => "=",
        (false, 4) => ">=",
        (false, 5) => ">",
        (true, 1) => "~<~",
        (true, 2) => "~<=~",
        (true, 3) => "=",
        (true, 4) => "~>=~",
        (true, 5) => "~>~",
        (_, other) => panic!("family {} has a member of strategy {other}", family.id.0),
    }
}

/// The negator of the operator, as PG17's `pg_operator` pairs them (§1.2).
fn negated(operator: &str) -> &'static str {
    match operator {
        "<" => ">=",
        "<=" => ">",
        "=" => "<>",
        ">=" => "<",
        ">" => "<=",
        "~<~" => "~>=~",
        "~<=~" => "~>~",
        "~>~" => "~<=~",
        "~>=~" => "~<~",
        other => panic!("no negator for {other}"),
    }
}

/// What the per-member sweep made (card C-2j, Work 4).
struct Sweep {
    /// The statements that reach the check: one per member, per `=` member's
    /// negator and per procedure, each denied the function revoked.
    cases: Vec<Case>,
    /// The member rows of the double the sweep met.
    members: usize,
    /// The `=` members among them that have a negator.
    negators: usize,
    /// The procedure rows it met.
    procedures: usize,
    /// A statement that does not reach the check, with what the crate
    /// answered: `(tag, statement, outcome)`. It does not bind, or it binds
    /// to a record that does not hold the function.
    skipped: Vec<(String, String, String)>,
}

/// The per-member sweep (card C-2j, D-3; §5.2's per-member sentence; the
/// 17.11 record's `s4i` SM, where each is denied, and SP): for every member
/// of a btree or hash family over every ordered pair of `SWEEP_TYPES`, with
/// the families of §3.1's 17 array types too (`anyarray` has no
/// `typefam` row; its pairs come through theirs), the statement
/// `SELECT 1 FROM (SELECT 'k'::L AS x, 'k'::R AS y FROM tv OFFSET 0) s WHERE
/// NOT (x op y)`, `op` the negator of the member, with the member's function
/// revoked; for a `=` member with a negator, also `NOT (x = y)` with the
/// negator's function revoked; and for every procedure of those families
/// over those pairs, `WHERE x < y` with its function revoked (PG17 called no
/// procedure under any shape tried, §8 O-8, so these run there).
fn sweep_pairs(catalog: &MemCatalog) -> Sweep {
    let mut sweep = Sweep {
        cases: Vec::new(),
        members: 0,
        negators: 0,
        procedures: 0,
        skipped: Vec::new(),
    };
    // The families of the 18 types and of their arrays, each once, btree
    // before hash: the order `record` closes them in.
    let mut families: Vec<FamilyRow> = Vec::new();
    let mut types: Vec<u32> = SWEEP_TYPES.iter().map(|(oid, _, _)| *oid).collect();
    for oid in types.clone() {
        if let Some(row) = catalog.type_of(oid)
            && row.array_oid != 0
        {
            types.push(row.array_oid);
        }
    }
    for oid in &types {
        let mut rows = catalog.type_families(*oid);
        rows.sort_by_key(|family| family.method == AccessMethod::Hash);
        for row in rows {
            if !families.iter().any(|family| family.id == row.id) {
                families.push(row);
            }
        }
    }
    let pairs: Vec<(u32, u32)> = SWEEP_TYPES
        .iter()
        .flat_map(|(left, _, _)| SWEEP_TYPES.iter().map(move |(right, _, _)| (*left, *right)))
        .collect();
    for family in &families {
        let equality = match family.method {
            AccessMethod::Btree => 3,
            AccessMethod::Hash => 1,
        };
        for (left, right) in &pairs {
            let spell = |oid| SWEEP_TYPES.iter().find(|(t, _, _)| t == oid);
            let (Some((_, lp, lk)), Some((_, rp, rk))) = (spell(left), spell(right)) else {
                panic!("no spelling for ({left}, {right})");
            };
            let tag = |what: &str, which: String| {
                format!(
                    "{what}: family {} over ({left}, {right}), {which}",
                    family.id.0
                )
            };
            let statement = |clause: &str| {
                format!(
                    "SELECT 1 FROM (SELECT '{lk}'::{lp} AS x, '{rk}'::{rp} AS y FROM tv OFFSET 0) s WHERE {clause}"
                )
            };
            for member in catalog.family_operators(family.id, *left, *right) {
                sweep.members += 1;
                let operator = member_operator(family, member.strategy);
                let negator = negated(operator);
                sweep.reach(
                    catalog,
                    tag("member", format!("strategy {}", member.strategy)),
                    statement(&format!("NOT (x {negator} y)")),
                    &member.function,
                );
                if member.strategy == equality
                    && let Some(negator) = &member.negator
                {
                    sweep.negators += 1;
                    sweep.reach(
                        catalog,
                        tag("negator", format!("the = member's (strategy {equality})")),
                        statement("NOT (x = y)"),
                        negator,
                    );
                }
            }
            for procedure in catalog.family_procs(family.id, *left, *right) {
                sweep.procedures += 1;
                sweep.reach(
                    catalog,
                    tag("procedure", format!("number {}", procedure.number)),
                    statement("x < y"),
                    &procedure.function,
                );
            }
        }
    }
    sweep
}

impl Sweep {
    /// One statement of the sweep, bound once: a row when the check can deny
    /// the function, a named skip when it cannot.
    fn reach(&mut self, catalog: &MemCatalog, tag: String, sql: String, function: &FuncRef) {
        let args = args_of(catalog, function);
        let reached = match bind(catalog, "r2", DEFAULT_PATH, &sql) {
            Err(error) => {
                let (code, message, ..) = parts(&error);
                Err(format!("{code} {message}"))
            }
            Ok(statement) => {
                if statement
                    .privileges
                    .functions
                    .iter()
                    .any(|f| f.id == function.id)
                {
                    Ok(())
                } else {
                    Err(format!(
                        "binds, but its record does not hold {}",
                        function.name
                    ))
                }
            }
        };
        match reached {
            Ok(()) => self.cases.push(built(tag, sql, function, &args)),
            Err(error) => self.skipped.push((tag, sql, error)),
        }
    }
}

/// The statements of the sweep that do not reach the check, in the sweep's
/// order (card C-2j, D-3 and T-1): the members and procedures over
/// `anyarray`, whose operators are polymorphic and dropped (§8 O-3), and the
/// four `in_range` procedures whose pair has no `x < y`: three between a
/// date type and interval, and time against interval, which converts to
/// interval (§3.4) so that `interval_ops` alone closes.
const SWEEP_SKIPS: [(&str, &str, &str); 15] = [
    (
        "procedure: family 434 over (1082, 1186), number 3",
        "SELECT 1 FROM (SELECT '2020-01-01'::date AS x, '1 day'::interval AS y FROM tv OFFSET 0) s WHERE x < y",
        "42883 operator does not exist: date < interval",
    ),
    (
        "procedure: family 434 over (1114, 1186), number 3",
        "SELECT 1 FROM (SELECT '2020-01-01 10:00:00'::timestamp AS x, '1 day'::interval AS y FROM tv OFFSET 0) s WHERE x < y",
        "42883 operator does not exist: timestamp without time zone < interval",
    ),
    (
        "procedure: family 434 over (1184, 1186), number 3",
        "SELECT 1 FROM (SELECT '2020-01-01 10:00:00+00'::timestamptz AS x, '1 day'::interval AS y FROM tv OFFSET 0) s WHERE x < y",
        "42883 operator does not exist: timestamp with time zone < interval",
    ),
    (
        "procedure: family 1996 over (1083, 1186), number 3",
        "SELECT 1 FROM (SELECT '10:00'::time AS x, '1 day'::interval AS y FROM tv OFFSET 0) s WHERE x < y",
        "binds, but its record does not hold in_range",
    ),
    (
        "member: family 397 over (2277, 2277), strategy 1",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE NOT (x >= y)",
        "42883 operator does not exist: integer[] >= integer[]",
    ),
    (
        "member: family 397 over (2277, 2277), strategy 2",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE NOT (x > y)",
        "42883 operator does not exist: integer[] > integer[]",
    ),
    (
        "member: family 397 over (2277, 2277), strategy 3",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE NOT (x <> y)",
        "42883 operator does not exist: integer[] <> integer[]",
    ),
    (
        "negator: family 397 over (2277, 2277), the = member's (strategy 3)",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE NOT (x = y)",
        "42883 operator does not exist: integer[] = integer[]",
    ),
    (
        "member: family 397 over (2277, 2277), strategy 4",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE NOT (x < y)",
        "42883 operator does not exist: integer[] < integer[]",
    ),
    (
        "member: family 397 over (2277, 2277), strategy 5",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE NOT (x <= y)",
        "42883 operator does not exist: integer[] <= integer[]",
    ),
    (
        "procedure: family 397 over (2277, 2277), number 1",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE x < y",
        "42883 operator does not exist: integer[] < integer[]",
    ),
    (
        "member: family 627 over (2277, 2277), strategy 1",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE NOT (x <> y)",
        "42883 operator does not exist: integer[] <> integer[]",
    ),
    (
        "negator: family 627 over (2277, 2277), the = member's (strategy 1)",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE NOT (x = y)",
        "42883 operator does not exist: integer[] = integer[]",
    ),
    (
        "procedure: family 627 over (2277, 2277), number 1",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE x < y",
        "42883 operator does not exist: integer[] < integer[]",
    ),
    (
        "procedure: family 627 over (2277, 2277), number 2",
        "SELECT 1 FROM (SELECT '{1}'::int4[] AS x, '{1}'::int4[] AS y FROM tv OFFSET 0) s WHERE x < y",
        "42883 operator does not exist: integer[] < integer[]",
    ),
];

/// The types of §1.2's equality and hash lists (17 scalars and two arrays),
/// each with the constant of its statements as the 17.11 record writes it:
/// `k_eqt` for `s4a` EQT, `k_p` for `s4f` P (bytea's differs).
const FAMILY_TYPES: [(u32, &str, &str, &str, &str); 19] = [
    (BOOL, "bool", "bool", "true", "true"),
    (INT2, "int2", "int2", "1", "1"),
    (INT4, "int4", "int4", "1", "1"),
    (INT8, "int8", "int8", "1", "1"),
    (FLOAT4, "float4", "float4", "1", "1"),
    (FLOAT8, "float8", "float8", "1", "1"),
    (NUMERIC, "numeric", "numeric", "1", "1"),
    (TEXT, "text", "text", "x", "x"),
    (1043, "varchar", "varchar", "x", "x"),
    (BYTEA, "bytea", "bytea", "x", "\\x01"),
    (1082, "date", "date", "2020-01-01", "2020-01-01"),
    (TIME, "time", "time", "10:00", "10:00"),
    (
        TIMESTAMP,
        "timestamp",
        "timestamp",
        "2020-01-01",
        "2020-01-01",
    ),
    (
        1184,
        "timestamptz",
        "timestamptz",
        "2020-01-01",
        "2020-01-01",
    ),
    (INTERVAL, "interval", "interval", "1 day", "1 day"),
    (
        UUID,
        "uuid",
        "uuid",
        "00000000-0000-0000-0000-000000000000",
        "00000000-0000-0000-0000-000000000000",
    ),
    (JSONB, "jsonb", "jsonb", "1", "1"),
    (1007, "int4[]", "int4[]", "{1}", "{1}"),
    (1009, "text[]", "text[]", "{x}", "{x}"),
];

/// The per-type equality family (§5.2's equality bullet; card C-2j, D-4;
/// `s4a` EQT): for each of the 19 types, with its equality function revoked,
/// `SELECT DISTINCT x FROM (SELECT 'k'::T AS x FROM tv OFFSET 0) s`, the
/// same `GROUP BY x` and `UNION` are denied that function, as 17.11 denies
/// them (`array_eq` for the arrays).
fn equality_family(catalog: &MemCatalog) -> Vec<Case> {
    let mut cases = Vec::new();
    for (oid, name, spelling, k, _) in FAMILY_TYPES {
        let equality = catalog
            .type_of(oid)
            .and_then(|row| row.equality)
            .unwrap_or_else(|| panic!("no equality function for {name}"));
        let args = args_of(catalog, &equality);
        for (what, sql) in [
            (
                "DISTINCT",
                format!(
                    "SELECT DISTINCT x FROM (SELECT '{k}'::{spelling} AS x FROM tv OFFSET 0) s"
                ),
            ),
            (
                "GROUP BY",
                format!(
                    "SELECT x FROM (SELECT '{k}'::{spelling} AS x FROM tv OFFSET 0) s GROUP BY x"
                ),
            ),
            (
                "UNION",
                format!(
                    "SELECT x FROM (SELECT '{k}'::{spelling} AS x FROM tv OFFSET 0) s UNION SELECT x FROM (SELECT '{k}'::{spelling} AS x FROM tv OFFSET 0) s2"
                ),
            ),
        ] {
            cases.push(built(format!("EQT {name} {what}"), sql, &equality, &args));
        }
    }
    cases
}

/// The per-type hash family (§5.2's hash bullet; card C-2j, D-4; `s4f` P01
/// to P17): for each scalar type, with its default hash function revoked, an
/// IN list of nine constants of the type over a column of the type is denied
/// that function, as 17.11 denies it; one of eight is denied here too, where
/// 17.11 runs it: the closure holds the hash function (§8 O-8, stricter). The
/// arrays' lists (P18, P19) do not bind: they are the D-5 rows of `t_priv_check`.
fn hash_family(catalog: &MemCatalog) -> Vec<Case> {
    let mut cases = Vec::new();
    for (index, (oid, name, spelling, _, k)) in FAMILY_TYPES.iter().enumerate().take(17) {
        let hash = catalog
            .type_of(*oid)
            .and_then(|row| row.hash)
            .unwrap_or_else(|| panic!("no hash function for {name}"));
        let args = args_of(catalog, &hash);
        // The record writes bool bare: `true::bool` and the elements `true`.
        let column = if *oid == BOOL {
            "true::bool".to_owned()
        } else {
            format!("'{k}'::{spelling}")
        };
        let element = if *oid == BOOL {
            "true".to_owned()
        } else {
            format!("'{k}'")
        };
        for (letter, count) in [('a', 9), ('b', 8)] {
            let list = vec![element.as_str(); count].join(", ");
            let sql = format!(
                "SELECT 1 FROM (SELECT {column} AS x FROM tv OFFSET 0) s WHERE x IN ({list})"
            );
            cases.push(built(
                format!("P{index:02}{letter} {name}, {count} elements"),
                sql,
                &hash,
                &args,
            ));
        }
    }
    cases
}

/// `t_priv_check`: every pair of §5.2 and §5.3.
#[test]
fn t_priv_check() {
    let runs = Outcome::Runs;
    let mut cases: Vec<Case> = [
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
                "SELECT ARRAY[v, NULL]::varchar(3)[] FROM tv",
                "r2",
                "SELECT ARRAY[v, NULL]::varchar(3)[] FROM tv",
                Outcome::Runs,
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
        // Card C-2h (draft 4 of §5.1): the pairs of the equalities, of a list's
        // hash function, of the CHECK constraints, defaults, generated columns
        // and SQL bodies, of the conversions by I/O and of the type-family
        // closure. The roles are §6's: `r2` holds SELECT on every table the
        // pairs read and INSERT and UPDATE on `ca`, `dd` and `gc`, and no
        // SELECT on those three.
        //
        // §5.1's equalities of GROUP BY, DISTINCT and the set operations
        // (`s4a` EQT, EQ; `C-2f-card/pg/c2f.out` U; `c2f2.out` E): with EXECUTE
        // on `texteq(text, text)` revoked from PUBLIC, denied `texteq`.
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 GROUP BY v", "r2", "SELECT 1 FROM tv GROUP BY v", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 GROUP BY 1", "r2", "SELECT v FROM tv GROUP BY 1", denied("function", "texteq"))
        },
        // Card C-2i, follow-up C-2i-F2 (verdict C-2i's F2): a GROUP BY item by
        // position is the select item's expression, bound once, and an
        // unknown one is resolved to text (§3.3), so the group key's equality
        // is text's (§5.1), as 17.11's is (PG17 `addTargetToGroupList` makes
        // an UNKNOWN targetlist entry TEXT: observed, the C-2i re-gate's
        // `~/.cache/nv3-review/regate-C-2i/pg/r2i.out` GU1 and GU1t). At the
        // base and the card's tip the group key stayed unknown here, nothing
        // was recorded and the check passed. 17.11 runs the statement with
        // `texteq` revoked, dropping the constant key in planning; the denial
        // here is the doc's rule (§5.1, §8 O-8), stricter than 17.11 (the
        // same re-gate's `pg/r2i2.out` Q1; card C-2l, verdict C-2i's NIT 1).
        Case {
            before: TEXTEQ_REVOKED,
            ..case(
                "C-2i-F2 GROUP BY 1 over an unknown literal, texteq",
                "r2",
                "SELECT 'y' FROM t GROUP BY 1",
                denied("function", "texteq"),
            )
        },
        // The closure holds `texteq` as well: `||` compares text (§8 O-8 names
        // the one 17.11 named first).
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 GROUP BY v || 'x'", "r2", "SELECT 1 FROM tv GROUP BY v || 'x'", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 USING (a) GROUP BY d", "r2", "SELECT 1 FROM t JOIN u USING (a) GROUP BY d", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 DISTINCT v", "r2", "SELECT DISTINCT v FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 DISTINCT i, tx", "r2", "SELECT DISTINCT i, tx FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 UNION", "r2", "SELECT v FROM tv UNION SELECT v FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 INTERSECT", "r2", "SELECT v FROM tv INTERSECT SELECT v FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 EXCEPT", "r2", "SELECT v FROM tv EXCEPT SELECT v FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 INTERSECT ALL", "r2", "SELECT v FROM tv INTERSECT ALL SELECT v FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 EXCEPT ALL", "r2", "SELECT v FROM tv EXCEPT ALL SELECT v FROM tv", denied("function", "texteq"))
        },
        // UNION ALL excepted, the INTERSECT inside it not.
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 UNION ALL (INTERSECT)", "r2", "SELECT v FROM tv UNION ALL (SELECT v FROM tv INTERSECT SELECT v FROM tv)", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 constants UNION", "r2", "SELECT 'a'::text UNION SELECT 'b'::text", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 FROM subquery UNION", "r2", "SELECT 1 FROM (SELECT v FROM tv UNION SELECT v FROM tv) s", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 EXISTS UNION", "r2", "SELECT 1 WHERE EXISTS (SELECT v FROM tv UNION SELECT v FROM tv)", denied("function", "texteq"))
        },
        // The DISTINCT's equality (text) is recorded before the UNION ALL's
        // column's (int4, which the revoke does not touch).
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 DISTINCT over UNION ALL", "r2", "SELECT DISTINCT x FROM (SELECT v AS x FROM tv UNION ALL SELECT v FROM tv) s", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 DISTINCT, UNION ALL", "r2", "SELECT i FROM (SELECT DISTINCT v, i FROM tv) s UNION ALL SELECT i FROM tv", denied("function", "texteq"))
        },
        // The scalar subquery's GROUP BY tx, its output dropped by 17.11's
        // plan (§8 O-8): the equality of the common type of the step, text.
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 scalar subquery GROUP BY tx", "r2", "SELECT (SELECT max(i) FROM tv GROUP BY tx LIMIT 1)", denied("function", "texteq"))
        },
        // Run on 17.11 and here: UNION ALL, a one-argument DISTINCT, ORDER BY,
        // HAVING, and an int4's equality where `texteq` is revoked.
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 UNION ALL runs", "r2", "SELECT v FROM tv UNION ALL SELECT v FROM tv", runs)
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 count(DISTINCT v) runs", "r2", "SELECT count(DISTINCT v) FROM tv", runs)
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 ORDER BY v runs", "r2", "SELECT v FROM tv ORDER BY v", runs)
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 HAVING count(*) runs", "r2", "SELECT 1 FROM tv HAVING count(*) > 0", runs)
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("Q-1 UNION of int4 runs", "r2", "SELECT i FROM tv UNION SELECT i FROM tv", runs)
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("Q-1 GROUP BY i", "r2", "SELECT 1 FROM tv GROUP BY i", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("Q-1 UNION of int4", "r2", "SELECT i FROM tv UNION SELECT i FROM tv", denied("function", "int4eq"))
        },
        Case {
            before: NUMERIC_EQ_REVOKED,
            ..case("Q-1 GROUP BY n", "r2", "SELECT 1 FROM tv GROUP BY n", denied("function", "numeric_eq"))
        },
        // The step's common type after §3.6, numeric, not the left operand's.
        Case {
            before: NUMERIC_EQ_REVOKED,
            ..case("Q-1 UNION int4, numeric", "r2", "SELECT i FROM tv UNION SELECT n FROM tv", denied("function", "numeric_eq"))
        },
        // Card C-2l (PG 17.11, the pinned image: the E1 fix drafter's
        // `~/.cache/nv3-review/c2i-e1-fix/pg/e1fix.out` X-08 and X-14,
        // `e1fix2.out` Y-01 and Y-03): a leaf of a set operation, or an
        // INSERT's source, grouped by position groups by its output column
        // as bound, and the coercion to the common type or to the target's
        // type stands above it. The record holds the leaf's equality, of the
        // type the key was bound with, beside the step's: a reference that
        // followed the coerced select item would hold `int8eq` alone, and
        // the first and third rows would run.
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "C-2l UNION leaf grouped by 1, int4eq",
                "r2",
                "SELECT i FROM tv GROUP BY 1 UNION SELECT c FROM t",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT8EQ_REVOKED,
            ..case(
                "C-2l UNION leaf grouped by 1, int8eq",
                "r2",
                "SELECT i FROM tv GROUP BY 1 UNION SELECT c FROM t",
                denied("function", "int8eq"),
            )
        },
        Case {
            before: R2_INSERT_ON_T_INT4EQ_REVOKED,
            ..case(
                "C-2l INSERT source grouped by 1, int4eq",
                "r2",
                "INSERT INTO t(c) SELECT i FROM tv GROUP BY 1",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: ARRAY_EQ_REVOKED,
            ..case("Q-1 GROUP BY ARRAY[v]", "r2", "SELECT 1 FROM tv GROUP BY ARRAY[v]", denied("function", "array_eq"))
        },
        Case {
            before: ARRAY_EQ_REVOKED,
            ..case("Q-1 DISTINCT ARRAY[i]", "r2", "SELECT DISTINCT ARRAY[i] FROM tv", denied("function", "array_eq"))
        },
        Case {
            before: ARRAY_EQ_REVOKED,
            ..case("Q-1 UNION ARRAY[i]", "r2", "SELECT ARRAY[i] FROM tv UNION SELECT ARRAY[i] FROM tv", denied("function", "array_eq"))
        },
        // The ON CONFLICT arbiter's equality is not recorded (§8 O-8).
        Case {
            before: INT4EQ_REVOKED,
            ..case("Q-1 ON CONFLICT DO NOTHING runs", "r8", "INSERT INTO t VALUES (5) ON CONFLICT (a) DO NOTHING", runs)
        },
        // §5.1's equality of an aggregate's DISTINCT (`s4c` A, B, F): with
        // `texteq` revoked, denied `texteq`; the one-argument forms run.
        Case {
            before: TEXTEQ_REVOKED,
            ..case("aggregate DISTINCT string_agg(v, ',')", "r2", "SELECT string_agg(DISTINCT v, ',') FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("aggregate DISTINCT string_agg(tx, tx)", "r2", "SELECT string_agg(DISTINCT tx, tx) FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("aggregate DISTINCT string_agg(v, v)", "r2", "SELECT string_agg(DISTINCT v, v) FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("aggregate DISTINCT string_agg(i::text, ',')", "r2", "SELECT string_agg(DISTINCT i::text, ',') FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("aggregate DISTINCT WHERE false", "r2", "SELECT string_agg(DISTINCT v, ',') FROM tv WHERE false", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("aggregate DISTINCT constant", "r2", "SELECT string_agg(DISTINCT 'x', ',') FROM tv", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("aggregate DISTINCT HAVING", "r2", "SELECT 1 FROM tv HAVING string_agg(DISTINCT v, ',') IS NOT NULL", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("aggregate DISTINCT scalar subquery", "r2", "SELECT (SELECT string_agg(DISTINCT v, ',') FROM tv)", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("aggregate DISTINCT EXISTS", "r2", "SELECT 1 WHERE EXISTS (SELECT string_agg(DISTINCT v, ',') FROM tv)", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("count(DISTINCT v) runs", "r2", "SELECT count(DISTINCT v) FROM tv", runs)
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("max(DISTINCT tx) runs", "r2", "SELECT max(DISTINCT tx) FROM tv", runs)
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("string_agg(v, ',') runs", "r2", "SELECT string_agg(v, ',') FROM tv", runs)
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("count(DISTINCT v) GROUP BY i runs", "r2", "SELECT i, count(DISTINCT v) FROM tv GROUP BY i", runs)
        },
        Case {
            before: BYTEAEQ_REVOKED,
            ..case("aggregate DISTINCT bytea", "r2", "SELECT string_agg(DISTINCT '\\x01'::bytea, '\\x02'::bytea) FROM tv", denied("function", "byteaeq"))
        },
        Case {
            before: BYTEAEQ_REVOKED,
            ..case("string_agg(bytea, bytea) runs", "r2", "SELECT string_agg('\\x01'::bytea, '\\x02'::bytea) FROM tv", runs)
        },
        // The arguments are float8 after their coercion to `corr`'s input type.
        Case {
            before: FLOAT8EQ_REVOKED,
            ..case("aggregate DISTINCT corr(i, n)", "r2", "SELECT corr(DISTINCT i, n) FROM tv", denied("function", "float8eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("aggregate DISTINCT corr(i, i), int4eq runs", "r2", "SELECT corr(DISTINCT i, i) FROM tv", runs)
        },
        Case {
            before: NUMERIC_EQ_REVOKED,
            ..case("aggregate DISTINCT corr(n, n), numeric_eq runs", "r2", "SELECT corr(DISTINCT n, n) FROM tv", runs)
        },
        // §5.1's equality of the subquery's side (`s4c` S; `s4d` T; `s4e` E):
        // `t.c` int8 and `u.a` int4; with `int4eq` revoked, denied `int4eq`.
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 c IN (SELECT a FROM u)", "r2", "SELECT c IN (SELECT a FROM u) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 c = ANY (SELECT a FROM u)", "r2", "SELECT c = ANY (SELECT a FROM u) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 c = SOME (SELECT a FROM u)", "r2", "SELECT c = SOME (SELECT a FROM u) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 c NOT IN (SELECT a FROM u)", "r2", "SELECT c NOT IN (SELECT a FROM u) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 c IN (SELECT a FROM u WHERE false)", "r2", "SELECT c IN (SELECT a FROM u WHERE false) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 c IN (SELECT 1)", "r2", "SELECT c IN (SELECT 1) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 8::int8 IN (SELECT a FROM u)", "r2", "SELECT 8::int8 IN (SELECT a FROM u)", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 WHERE c IN (SELECT a FROM u)", "r2", "SELECT 1 FROM t WHERE c IN (SELECT a FROM u)", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 WHERE c NOT IN (SELECT a FROM u)", "r2", "SELECT 1 FROM t WHERE c NOT IN (SELECT a FROM u)", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 WHERE c IN (...) OR b = 'q'", "r2", "SELECT 1 FROM t WHERE c IN (SELECT a FROM u) OR b = 'q'", denied("function", "int4eq"))
        },
        // The comparison in the subquery's WHERE between `u.d` and the
        // enclosing `t.b` is text's; the subquery's side is int4's.
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 WHERE c IN (SELECT a FROM u WHERE u.d = t.b)", "r2", "SELECT 1 FROM t WHERE c IN (SELECT a FROM u WHERE u.d = t.b)", denied("function", "int4eq"))
        },
        // The IN's side is text's; the WHERE's comparison `u.a = t.c` has
        // `u.a` over the subquery's own columns, int4.
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 WHERE b IN (SELECT d FROM u WHERE u.a = t.c)", "r2", "SELECT 1 FROM t WHERE b IN (SELECT d FROM u WHERE u.a = t.c)", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 EXISTS (u.a = t.c)", "r2", "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.c) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 EXISTS (t.c = u.a)", "r2", "SELECT EXISTS (SELECT 1 FROM u WHERE t.c = u.a) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 EXISTS (u.a + 0 = t.c)", "r2", "SELECT EXISTS (SELECT 1 FROM u WHERE u.a + 0 = t.c) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 EXISTS (u.a = t.c + 0)", "r2", "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.c + 0) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 EXISTS (... AND u.d = 'y')", "r2", "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.c AND u.d = 'y') FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 EXISTS (... LIMIT 1)", "r2", "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.c LIMIT 1) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 NOT EXISTS (u.a = t.c)", "r2", "SELECT NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.c) FROM t", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 WHERE EXISTS (u.a = t.c)", "r2", "SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.c)", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 WHERE EXISTS (...) OR b = 'q'", "r2", "SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.c) OR b = 'q'", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 WHERE NOT EXISTS (...) OR b = 'q'", "r2", "SELECT 1 FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.c) OR b = 'q'", denied("function", "int4eq"))
        },
        // The side's equality is numeric's: the statement runs with `int4eq`
        // revoked, as on 17.11.
        Case {
            before: INT4EQ_REVOKED,
            ..case("F1 n IN (SELECT i FROM tv) runs", "r2", "SELECT n IN (SELECT i FROM tv) FROM tv", runs)
        },
        Case {
            before: INT8EQ_REVOKED,
            ..case("F1 a IN (SELECT c FROM t)", "r2", "SELECT a IN (SELECT c FROM t) FROM u", denied("function", "int8eq"))
        },
        Case {
            before: INT8EQ_REVOKED,
            ..case("F1 EXISTS (t.c = u.a)", "r2", "SELECT EXISTS (SELECT 1 FROM t WHERE t.c = u.a) FROM u", denied("function", "int8eq"))
        },
        // §5.1's hash function of a list (`s4f` P, T, N, O; `s4g` G, Q): with
        // `hashint4(int4)` revoked from PUBLIC, denied `hashint4`.
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i IN (1, …, 9)", "r2", "SELECT 1 FROM tv WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8, 9)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i NOT IN (1, …, 9)", "r2", "SELECT 1 FROM tv WHERE i NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i = ANY (ARRAY[1, …, 9])", "r2", "SELECT 1 FROM tv WHERE i = ANY (ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i = SOME (ARRAY[1, …, 9])", "r2", "SELECT 1 FROM tv WHERE i = SOME (ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i <> ALL (ARRAY[1, …, 9])", "r2", "SELECT 1 FROM tv WHERE i <> ALL (ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i = ANY ('{1,…,9}'::int4[])", "r2", "SELECT 1 FROM tv WHERE i = ANY ('{1,2,3,4,5,6,7,8,9}'::int4[])", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i <> ALL ('{1,…,9}'::int4[])", "r2", "SELECT 1 FROM tv WHERE i <> ALL ('{1,2,3,4,5,6,7,8,9}'::int4[])", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i IN (1, …, 8, NULL)", "r2", "SELECT 1 FROM tv WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8, NULL)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i IN (NULL × 9)", "r2", "SELECT 1 FROM tv WHERE i IN (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i NOT IN (1, …, 8, NULL)", "r2", "SELECT 1 FROM tv WHERE i NOT IN (1, 2, 3, 4, 5, 6, 7, 8, NULL)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i IN (1 + 0, 2, …, 9)", "r2", "SELECT 1 FROM tv WHERE i IN (1 + 0, 2, 3, 4, 5, 6, 7, 8, 9)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i IN (1, 1, …, 1)", "r2", "SELECT 1 FROM tv WHERE i IN (1, 1, 1, 1, 1, 1, 1, 1, 1)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 select list", "r2", "SELECT i IN (1, 2, 3, 4, 5, 6, 7, 8, 9) FROM tv", denied("function", "hashint4"))
        },
        // `i = ANY (ARRAY[ARRAY[1, 2, 3], …])` is 0A000 here (an array of arrays
        // is outside the slice), and `ARRAY[1, 2, 3, 4] || ARRAY[5, 6, 7, 8, 9]`
        // 42883 (`||` of arrays is polymorphic, §8 O-3): card C-2j's rows.
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 ON u.a IN (1, …, 9)", "r2", "SELECT 1 FROM t JOIN u ON u.a IN (1, 2, 3, 4, 5, 6, 7, 8, 9)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 HAVING i IN (1, …, 9)", "r2", "SELECT 1 FROM tv GROUP BY i HAVING i IN (1, 2, 3, 4, 5, 6, 7, 8, 9)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 CASE WHEN i IN (1, …, 9)", "r2", "SELECT CASE WHEN i IN (1, 2, 3, 4, 5, 6, 7, 8, 9) THEN 1 END FROM tv", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 s.arr, a literal array", "r2", "SELECT 1 FROM tv, (SELECT '{1,2,3,4,5,6,7,8,9}'::int4[] AS arr) s WHERE i = ANY (s.arr)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 s.arr, ARRAY[…]", "r2", "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s WHERE i = ANY (s.arr)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 (SELECT ARRAY[…] AS arr FROM u) s", "r2", "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr FROM u) s WHERE i = ANY (s.arr)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 (SELECT arr FROM (…) s1) s", "r2", "SELECT 1 FROM tv, (SELECT arr FROM (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s1) s WHERE i = ANY (s.arr)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 a correlated scalar subquery", "r2", "SELECT (SELECT 1 FROM tv WHERE i = ANY (s.arr) LIMIT 1) FROM (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i = ANY (s.arr), select list", "r2", "SELECT i = ANY (s.arr) FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i = ANY (CASE … ARRAY[…] …)", "r2", "SELECT 1 FROM tv WHERE i = ANY (CASE WHEN true THEN ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] ELSE ARRAY[i] END)", denied("function", "hashint4"))
        },
        // Run on 17.11 with `hashint4` revoked; here the closure holds
        // `hashint4` for the compared type (stricter, §8 O-8).
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i IN (1, …, 8), stricter", "r2", "SELECT 1 FROM tv WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i NOT IN (1, …, 8), stricter", "r2", "SELECT 1 FROM tv WHERE i NOT IN (1, 2, 3, 4, 5, 6, 7, 8)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i IN (1, …, 8, i), stricter", "r2", "SELECT 1 FROM tv WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8, i)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i IN (1, …, 8, CASE …), stricter", "r2", "SELECT 1 FROM tv WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8, CASE WHEN true THEN 9 ELSE i END)", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 SELECT i IN (1, …, 8), stricter", "r2", "SELECT i IN (1, 2, 3, 4, 5, 6, 7, 8) FROM tv", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i = ALL (ARRAY[1, …, 9]), stricter", "r2", "SELECT 1 FROM tv WHERE i = ALL (ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("T-7 i <> ANY (ARRAY[1, …, 9]), stricter", "r2", "SELECT 1 FROM tv WHERE i <> ANY (ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])", denied("function", "hashint4"))
        },
        // A cross-type list: `hashint8` is in the slice of (int8, int4) before
        // `hashint4` (D-9: T-7 adds nothing; the closure holds both).
        Case {
            before: HASHINT4_INT8_REVOKED,
            ..case("T-7 c IN (1, …, 9)", "r2", "SELECT 1 FROM t WHERE c IN (1, 2, 3, 4, 5, 6, 7, 8, 9)", denied("function", "hashint8"))
        },
        // Run on 17.11 with both revoked; here the closure holds `hashint8`
        // for `c = ANY (int4[])` (int8 first met) and `hashint4` for the two
        // over `i` (int4 first met): stricter, §8 O-8.
        Case {
            before: HASHINT4_INT8_REVOKED,
            ..case("T-7 c = ANY ('{1,…,9}'::int4[]), stricter", "r2", "SELECT 1 FROM t WHERE c = ANY ('{1,2,3,4,5,6,7,8,9}'::int4[])", denied("function", "hashint8"))
        },
        Case {
            before: HASHINT4_INT8_REVOKED,
            ..case("T-7 i = ANY ('{1,…,9}'::int8[]), stricter", "r2", "SELECT 1 FROM tv WHERE i = ANY ('{1,2,3,4,5,6,7,8,9}'::int8[])", denied("function", "hashint4"))
        },
        Case {
            before: HASHINT4_INT8_REVOKED,
            ..case("T-7 i IN (1::int8, 2, …, 9), stricter", "r2", "SELECT 1 FROM tv WHERE i IN (1::int8, 2, 3, 4, 5, 6, 7, 8, 9)", denied("function", "hashint4"))
        },
        Case {
            before: HASH_NUMERIC_REVOKED,
            ..case("T-7 i IN (1.5, 2, …, 9)", "r2", "SELECT 1 FROM tv WHERE i IN (1.5, 2, 3, 4, 5, 6, 7, 8, 9)", denied("function", "hash_numeric"))
        },
        Case {
            before: HASHTEXT_REVOKED,
            ..case("T-7 v IN ('a', …, 'i')", "r2", "SELECT 1 FROM tv WHERE v IN ('a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i')", denied("function", "hashtext"))
        },
        Case {
            before: HASHTEXT_REVOKED,
            ..case("T-7 v = ANY ('{a,…,i}'::text[])", "r2", "SELECT 1 FROM tv WHERE v = ANY ('{a,b,c,d,e,f,g,h,i}'::text[])", denied("function", "hashtext"))
        },
        // With `int4eq` revoked, the negator's equality of a hashed NOT IN and
        // `<> ALL`, recorded after the `<>`'s own function.
        Case {
            before: INT4EQ_REVOKED,
            ..case("T-7 NOT IN, int4eq", "r2", "SELECT 1 FROM tv WHERE i NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9)", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("T-7 <> ALL (ARRAY[1, …, 9]), int4eq", "r2", "SELECT 1 FROM tv WHERE i <> ALL (ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("T-7 <> ALL ('{1,…,9}'::int4[]), int4eq", "r2", "SELECT 1 FROM tv WHERE i <> ALL ('{1,2,3,4,5,6,7,8,9}'::int4[])", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("T-7 <> ALL (s.arr), int4eq", "r2", "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s WHERE i <> ALL (s.arr)", denied("function", "int4eq"))
        },
        // With each hash function of §1.2's list but `hash_array` revoked in
        // turn, for its type T and a constant `k` of T: an IN list of nine
        // constants of T is denied that function (the equality of T first met,
        // not revoked).
        Case {
            before: HASHCHAR_REVOKED,
            ..case("T-7 hashchar", "r2", concat!("SELECT 1 FROM (SELECT 'true'::boolean AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("'true'::boolean"), ")"), denied("function", "hashchar"))
        },
        Case {
            before: HASHINT2_REVOKED,
            ..case("T-7 hashint2", "r2", concat!("SELECT 1 FROM (SELECT 1::int2 AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("1::int2"), ")"), denied("function", "hashint2"))
        },
        Case {
            before: HASHFLOAT4_REVOKED,
            ..case("T-7 hashfloat4", "r2", concat!("SELECT 1 FROM (SELECT 1::float4 AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("1::float4"), ")"), denied("function", "hashfloat4"))
        },
        Case {
            before: HASHFLOAT8_REVOKED,
            ..case("T-7 hashfloat8", "r2", concat!("SELECT 1 FROM (SELECT 1::float8 AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("1::float8"), ")"), denied("function", "hashfloat8"))
        },
        Case {
            before: HASH_NUMERIC_REVOKED,
            ..case("T-7 hash_numeric", "r2", concat!("SELECT 1 FROM (SELECT 1.5 AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("1.5"), ")"), denied("function", "hash_numeric"))
        },
        Case {
            before: HASHTEXT_REVOKED,
            ..case("T-7 hashtext", "r2", concat!("SELECT 1 FROM (SELECT 'x'::text AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("'x'::text"), ")"), denied("function", "hashtext"))
        },
        Case {
            before: HASHVARLENA_REVOKED,
            ..case("T-7 hashvarlena", "r2", concat!("SELECT 1 FROM (SELECT '\\x01'::bytea AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("'\\x01'::bytea"), ")"), denied("function", "hashvarlena"))
        },
        Case {
            before: TIME_HASH_REVOKED,
            ..case("T-7 time_hash", "r2", concat!("SELECT 1 FROM (SELECT '10:00'::time AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("'10:00'::time"), ")"), denied("function", "time_hash"))
        },
        Case {
            before: TIMESTAMP_HASH_REVOKED,
            ..case("T-7 timestamp_hash", "r2", concat!("SELECT 1 FROM (SELECT '2020-01-01'::timestamp AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("'2020-01-01'::timestamp"), ")"), denied("function", "timestamp_hash"))
        },
        Case {
            before: INTERVAL_HASH_REVOKED,
            ..case("T-7 interval_hash", "r2", concat!("SELECT 1 FROM (SELECT '1 day'::interval AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("'1 day'::interval"), ")"), denied("function", "interval_hash"))
        },
        Case {
            before: UUID_HASH_REVOKED,
            ..case("T-7 uuid_hash", "r2", concat!("SELECT 1 FROM (SELECT '00000000-0000-0000-0000-000000000000'::uuid AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("'00000000-0000-0000-0000-000000000000'::uuid"), ")"), denied("function", "uuid_hash"))
        },
        Case {
            before: JSONB_HASH_REVOKED,
            ..case("T-7 jsonb_hash", "r2", concat!("SELECT 1 FROM (SELECT '1'::jsonb AS x FROM tv OFFSET 0) s WHERE x IN (", nine!("'1'::jsonb"), ")"), denied("function", "jsonb_hash"))
        },
        // §5.1's CHECK constraints, defaults, generated columns and SQL bodies
        // (`s4k` K01–K10; `gate-C-2-SPEC-4-c5/pg/g17.out` C and F; `pg2/g19.out`
        // X; `g20`), as `r2` with INSERT and UPDATE on `ca`, `dd` and `gc`.
        Case {
            before: INT84LE_REVOKED,
            ..case("CHECK of a UNION ALL arm", "r2", "SELECT count(*) FROM (SELECT i FROM ca UNION ALL SELECT i FROM cb) s WHERE i > 20", denied("function", "int84le"))
        },
        Case {
            before: INT48LT_REVOKED,
            ..case("CHECK, INSERT INTO ca", "r2", "INSERT INTO ca VALUES (1)", denied("function", "int48lt"))
        },
        Case {
            before: INT48LT_REVOKED,
            ..case("CHECK, UPDATE ca", "r2", "UPDATE ca SET i = 2", denied("function", "int48lt"))
        },
        // K03: a CHECK's column references add no SELECT set. As `r2` with
        // SELECT on `ca (i)` revoked, `INSERT INTO ca VALUES (1)` is denied
        // `int48lt`, not `ca`; with EXECUTE on `int48lt` kept, it runs.
        Case {
            before: K03_NO_SELECT_ON_CA,
            ..case("CHECK, INSERT INTO ca, no SELECT on ca (i)", "r2", "INSERT INTO ca VALUES (1)", denied("function", "int48lt"))
        },
        Case {
            before: K03_NO_SELECT_ONLY,
            ..case("CHECK, INSERT INTO ca, no SELECT on ca (i), runs", "r2", "INSERT INTO ca VALUES (1)", runs)
        },
        Case {
            before: NOW_REVOKED,
            ..case("default now()", "r2", "INSERT INTO dd (a) VALUES (1)", denied("function", "now"))
        },
        // K05: `b` is given, and takes no default.
        Case {
            before: NOW_REVOKED,
            ..case("default now(), b given", "r2", "INSERT INTO dd (a, b) VALUES (1, NULL)", runs)
        },
        Case {
            before: LENGTH_REVOKED,
            ..case("default length(text)", "r2", "INSERT INTO dd (a) VALUES (1)", denied("function", "length"))
        },
        Case {
            before: INT4MUL_REVOKED,
            ..case("generated column, INSERT", "r2", "INSERT INTO gc (i) VALUES (3)", denied("function", "int4mul"))
        },
        Case {
            before: LPAD_3_REVOKED,
            ..case("SQL body lpad", "r2", "SELECT lpad(tx, 5) FROM tv", denied("function", "lpad"))
        },
        Case {
            before: DATE_PLI_REVOKED,
            ..case("SQL body integer_pl_date", "r2", "SELECT 1 + '2020-01-01'::date", denied("function", "date_pli"))
        },
        // Stricter than 17.11, by §8 O-8: these run there (follow-up
        // C-2-SPEC-4-F10's `g20` E01, E02 and E05 among them) and fail here,
        // the record holding the calls always.
        Case {
            before: INT48LT_REVOKED,
            ..case("CHECK, SELECT count(*) FROM ca, stricter", "r2", "SELECT count(*) FROM ca", denied("function", "int48lt"))
        },
        Case {
            before: INT48LT_REVOKED,
            ..case("CHECK, UPDATE ca WHERE false, stricter", "r2", "UPDATE ca SET i = 2 WHERE false", denied("function", "int48lt"))
        },
        Case {
            before: INT84LE_REVOKED,
            ..case("CHECK, SELECT count(*) FROM ca WHERE i > 20, stricter", "r2", "SELECT count(*) FROM ca WHERE i > 20", denied("function", "int84le"))
        },
        Case {
            before: INT4MUL_REVOKED,
            ..case("generated column, UPDATE gc, stricter", "r2", "UPDATE gc SET j = 2", denied("function", "int4mul"))
        },
        Case {
            before: INT4MUL_REVOKED,
            ..case("generated column, INSERT … SELECT 1 WHERE false, stricter", "r2", "INSERT INTO gc (i) SELECT 1 WHERE false", denied("function", "int4mul"))
        },
        Case {
            before: LPAD_3_REVOKED,
            ..case("SQL body lpad under WHERE false, stricter", "r2", "SELECT 1 FROM tv WHERE false AND lpad(tx, 5) = 'x'", denied("function", "lpad"))
        },
        // §3.4's conversions by I/O (`s4a` I; `C-2f-card/pg/c2f3.out` O, P).
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 1::text", "r2", "SELECT 1::text", denied("function", "int4out"))
        },
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 1::varchar", "r2", "SELECT 1::varchar", denied("function", "int4out"))
        },
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 ARRAY[1]::text[]", "r2", "SELECT ARRAY[1]::text[]", denied("function", "int4out"))
        },
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 SELECT i FROM tv runs", "r2", "SELECT i FROM tv", runs)
        },
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 SELECT i::int8 FROM tv runs", "r2", "SELECT i::int8 FROM tv", runs)
        },
        Case {
            before: TEXTIN_REVOKED,
            ..case("Q-2 1::text, textin", "r2", "SELECT 1::text", denied("function", "textin"))
        },
        // With both revoked, 17.11 named `int4out` first: the record's order.
        Case {
            before: INT4OUT_TEXTIN_REVOKED,
            ..case("Q-2 1::text, both", "r2", "SELECT 1::text", denied("function", "int4out"))
        },
        Case {
            before: VARCHARIN_REVOKED,
            ..case("Q-2 1::varchar, varcharin", "r2", "SELECT 1::varchar", denied("function", "varcharin"))
        },
        Case {
            before: TEXTOUT_REVOKED,
            ..case("Q-2 '5'::text::int4, textout", "r2", "SELECT '5'::text::int4", denied("function", "textout"))
        },
        Case {
            before: INT4IN_REVOKED,
            ..case("Q-2 '5'::text::int4, int4in", "r2", "SELECT '5'::text::int4", denied("function", "int4in"))
        },
        Case {
            before: INT4IN_REVOKED,
            ..case("Q-2 '5'::int4 runs", "r2", "SELECT '5'::int4", runs)
        },
        // `bool → text` has a cast function: no conversion by I/O.
        Case {
            before: BOOLOUT_REVOKED,
            ..case("Q-2 true::text runs", "r2", "SELECT true::text", runs)
        },
        // Stricter than PG17, by §8 O-8: these run on 17.11 and fail here.
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 i::text, stricter", "r2", "SELECT i::text FROM tv", denied("function", "int4out"))
        },
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 i::varchar, stricter", "r2", "SELECT i::varchar FROM tv", denied("function", "int4out"))
        },
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 ARRAY[i]::text[], stricter", "r2", "SELECT ARRAY[i]::text[] FROM tv", denied("function", "int4out"))
        },
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 NULL::int4::text, stricter", "r2", "SELECT NULL::int4::text", denied("function", "int4out"))
        },
        Case {
            before: INT4OUT_REVOKED,
            ..case("Q-2 (SELECT 1::text), stricter", "r2", "SELECT 1 FROM (SELECT 1::text) s", denied("function", "int4out"))
        },
        Case {
            before: TEXTOUT_REVOKED,
            ..case("Q-2 tx::int4, textout, stricter", "r2", "SELECT tx::int4 FROM tv", denied("function", "textout"))
        },
        Case {
            before: INT4IN_REVOKED,
            ..case("Q-2 tx::int4, int4in, stricter", "r2", "SELECT tx::int4 FROM tv", denied("function", "int4in"))
        },
        Case {
            before: ARRAY_OUT_REVOKED,
            ..case("Q-2 ARRAY[1]::text, stricter", "r2", "SELECT ARRAY[1]::text", denied("function", "array_out"))
        },
        Case {
            before: ARRAY_OUT_REVOKED,
            ..case("Q-2 ARRAY[i]::text, stricter", "r2", "SELECT ARRAY[i]::text FROM tv", denied("function", "array_out"))
        },
        Case {
            before: ARRAY_IN_REVOKED,
            ..case("Q-2 '{1}'::text::int4[], stricter", "r2", "SELECT '{1}'::text::int4[]", denied("function", "array_in"))
        },
        // §5.1's type-family closure (`s4h` X, SWV; `s4i` R1–R4, O8; `s4j` J;
        // the gates' `g12`–`g15`): the negator of a negated operator.
        Case {
            before: INT4EQ_REVOKED,
            ..case("closure NOT (i <> 1)", "r2", "SELECT 1 FROM tv WHERE NOT (i <> 1)", denied("function", "int4eq"))
        },
        Case {
            before: INT4GE_REVOKED,
            ..case("closure NOT (i < 1)", "r2", "SELECT 1 FROM tv WHERE NOT (i < 1)", denied("function", "int4ge"))
        },
        Case {
            before: INT4GE_REVOKED,
            ..case("closure NOT (i < 1), select list", "r2", "SELECT NOT (i < 1) FROM tv", denied("function", "int4ge"))
        },
        Case {
            before: INT4GE_REVOKED,
            ..case("closure NOT (i < 1), CASE", "r2", "SELECT CASE WHEN NOT (i < 1) THEN 1 END FROM tv", denied("function", "int4ge"))
        },
        Case {
            before: INT4GE_REVOKED,
            ..case("closure NOT (i < 1 AND i > 5)", "r2", "SELECT 1 FROM tv WHERE NOT (i < 1 AND i > 5)", denied("function", "int4ge"))
        },
        Case {
            before: INT4NE_REVOKED,
            ..case("closure NOT (i = 1)", "r2", "SELECT 1 FROM tv WHERE NOT (i = 1)", denied("function", "int4ne"))
        },
        Case {
            before: INT4NE_REVOKED,
            ..case("closure NOT (i = ANY (ARRAY[1, 2]))", "r2", "SELECT 1 FROM tv WHERE NOT (i = ANY (ARRAY[1, 2]))", denied("function", "int4ne"))
        },
        Case {
            before: INT4NE_REVOKED,
            ..case("closure NOT (i IN (1, 2))", "r2", "SELECT 1 FROM tv WHERE NOT (i IN (1, 2))", denied("function", "int4ne"))
        },
        Case {
            before: INT84GE_REVOKED,
            ..case("closure NOT (c < a)", "r2", "SELECT 1 FROM t WHERE NOT (c < a)", denied("function", "int84ge"))
        },
        Case {
            before: TEXTNE_REVOKED,
            ..case("closure NOT (v = tx)", "r2", "SELECT 1 FROM tv WHERE NOT (v = tx)", denied("function", "textne"))
        },
        Case {
            before: TEXT_GE_REVOKED,
            ..case("closure NOT (v < tx)", "r2", "SELECT 1 FROM tv WHERE NOT (v < tx)", denied("function", "text_ge"))
        },
        Case {
            before: TEXT_PATTERN_GE_REVOKED,
            ..case("closure NOT (tx ~<~ 'a')", "r2", "SELECT 1 FROM tv WHERE NOT (tx ~<~ 'a')", denied("function", "text_pattern_ge"))
        },
        Case {
            before: TEXT_PATTERN_GE_REVOKED,
            ..case("closure NOT (v ~<~ tx)", "r2", "SELECT 1 FROM tv WHERE NOT (v ~<~ tx)", denied("function", "text_pattern_ge"))
        },
        // The equivalence link: every ordered pair of int8, int4 and int2.
        Case {
            before: INT82EQ_REVOKED,
            ..case("closure ON t.c = u.a WHERE u.a = 1::int2", "r2", "SELECT 1 FROM t JOIN u ON t.c = u.a WHERE u.a = 1::int2", denied("function", "int82eq"))
        },
        Case {
            before: INT82EQ_REVOKED,
            ..case("closure t, u WHERE t.c = u.a AND u.a = 1::int2", "r2", "SELECT 1 FROM t, u WHERE t.c = u.a AND u.a = 1::int2", denied("function", "int82eq"))
        },
        // LIKE binds to PG17's `~~`, whose negator is `textnlike` (D-4).
        Case {
            before: TEXTNLIKE_REVOKED,
            ..case("closure NOT (tx LIKE 'a%')", "r2", "SELECT 1 FROM tv WHERE NOT (tx LIKE 'a%')", denied("function", "textnlike"))
        },
        Case {
            before: TEXTICNLIKE_REVOKED,
            ..case("closure NOT (tx ILIKE 'a%')", "r2", "SELECT 1 FROM tv WHERE NOT (tx ILIKE 'a%')", denied("function", "texticnlike"))
        },
        Case {
            before: TEXTREGEXNE_REVOKED,
            ..case("closure NOT (tx ~ 'a')", "r2", "SELECT 1 FROM tv WHERE NOT (tx ~ 'a')", denied("function", "textregexne"))
        },
        // A function that returns bool gives its arguments' types (`s4i` R2).
        Case {
            before: TEXT_GE_REVOKED,
            ..case("closure starts_with(tx, 'abcd')", "r2", "SELECT 1 FROM tv WHERE starts_with(tx, 'abcd')", denied("function", "text_ge"))
        },
        Case {
            before: TEXT_GE_REVOKED,
            ..case("closure textlike(tx, 'abcd%')", "r2", "SELECT 1 FROM tv WHERE textlike(tx, 'abcd%')", denied("function", "text_ge"))
        },
        // Stricter than PG17, by §8 O-8: these run on 17.11 and fail here, the
        // closure holding every member and procedure of the families.
        Case {
            before: INT4LT_REVOKED,
            ..case("closure i = 1, int4lt, stricter", "r2", "SELECT 1 FROM tv WHERE i = 1", denied("function", "int4lt"))
        },
        Case {
            before: INT4GE_REVOKED,
            ..case("closure i < 1, int4ge, stricter", "r2", "SELECT 1 FROM tv WHERE i < 1", denied("function", "int4ge"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("closure i <> 1, int4eq, stricter", "r2", "SELECT 1 FROM tv WHERE i <> 1", denied("function", "int4eq"))
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case("closure ON t.a < u.a, int4eq, stricter", "r2", "SELECT 1 FROM t JOIN u ON t.a < u.a", denied("function", "int4eq"))
        },
        Case {
            before: INT8EQ_REVOKED,
            ..case("closure ON t.c = u.a, int8eq, stricter", "r2", "SELECT 1 FROM t JOIN u ON t.c = u.a", denied("function", "int8eq"))
        },
        Case {
            before: INT48EQ_REVOKED,
            ..case("closure ON t.c = u.a, int48eq, stricter", "r2", "SELECT 1 FROM t JOIN u ON t.c = u.a", denied("function", "int48eq"))
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case("closure i = 1, hashint4, stricter", "r2", "SELECT 1 FROM tv WHERE i = 1", denied("function", "hashint4"))
        },
        Case {
            before: BTINT4CMP_REVOKED,
            ..case("closure i < 1 ORDER BY i, stricter", "r2", "SELECT 1 FROM tv WHERE i < 1 ORDER BY i", denied("function", "btint4cmp"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("closure tx LIKE 'a%', texteq, stricter", "r2", "SELECT 1 FROM tv WHERE tx LIKE 'a%'", denied("function", "texteq"))
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case("closure starts_with(tx, 'a'), texteq, stricter", "r2", "SELECT 1 FROM tv WHERE starts_with(tx, 'a')", denied("function", "texteq"))
        },
        Case {
            before: TEXT_PATTERN_GE_REVOKED,
            ..case("closure tx ~<~ 'a', text_pattern_ge, stricter", "r2", "SELECT 1 FROM tv WHERE tx ~<~ 'a'", denied("function", "text_pattern_ge"))
        },
        Case {
            before: TEXT_PATTERN_GE_REVOKED,
            ..case("closure tx LIKE 'a%', text_pattern_ge, stricter", "r2", "SELECT 1 FROM tv WHERE tx LIKE 'a%'", denied("function", "text_pattern_ge"))
        },
        Case {
            before: TEXT_PATTERN_LT_REVOKED,
            ..case("closure tx = 'x', text_pattern_lt, stricter", "r2", "SELECT 1 FROM tv WHERE tx = 'x'", denied("function", "text_pattern_lt"))
        },
        // A bool column standing as a qual, which 17.11 folds to the column
        // or its NOT: bool's families by the letter (card C-2h, T-4).
        Case {
            before: BOOLEQ_REVOKED,
            ..case("closure NOT (x <> true), stricter", "r2", "SELECT 1 FROM (SELECT true AS x FROM tv OFFSET 0) s WHERE NOT (x <> true)", denied("function", "booleq"))
        },
        Case {
            before: BOOLEQ_REVOKED,
            ..case("closure WHERE f, stricter", "r2", "SELECT 1 FROM (SELECT true AS f FROM tv OFFSET 0) s WHERE f", denied("function", "booleq"))
        },
        Case {
            before: BOOLNE_REVOKED,
            ..case("closure NOT (x = true), stricter", "r2", "SELECT 1 FROM (SELECT true AS x FROM tv OFFSET 0) s WHERE NOT (x = true)", denied("function", "boolne"))
        },
        // `UPDATE t SET b = 'x' FROM u JOIN pt USING (a)`, as `r1` with the
        // grants above and `int4eq` revoked (§8 O-8's last item): the USING
        // equality that 17.11's merge join leaves unchecked.
        Case {
            before: G1_ON_R1_INT4EQ_REVOKED,
            ..case("closure UPDATE … FROM u JOIN pt USING (a), stricter", "r1", "UPDATE t SET b = 'x' FROM u JOIN pt USING (a)", denied("function", "int4eq"))
        },
        // Card C-2i, follow-up C-2f-F1 (verdict C-2f's class finding: "17.11
        // denies … `check` passes at tip and base"; PG 17.11, the C-2f gate's
        // `pg/gf.out` W01, W02, W05, W07, W08, W12 to W14 and `pg/gate3.out`
        // V01, V02): an INSERT source whose leaf is a typed or an unknown
        // NULL assigned to a typmod'd column takes the length node at the
        // source's output (card C-2i, D-1), and the length function is denied,
        // as `r2` with INSERT on `tv` (the role `r2i` of `gf.sql`). Each of
        // the ten passed the base's check: the source's leaves were coerced
        // one by one, where a NULL takes the column's typmod with no node.
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W01 general VALUES source, NULL and a varchar(3) row, LIMIT",
                "r2",
                "INSERT INTO tv(v) VALUES (NULL), ((SELECT v FROM tv LIMIT 1)) LIMIT 2",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W02 general VALUES source, one typed NULL, LIMIT",
                "r2",
                "INSERT INTO tv(v) VALUES (NULL::varchar) LIMIT 1",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W05 INSERT SELECT of a typed NULL, LIMIT",
                "r2",
                "INSERT INTO tv(v) SELECT NULL::varchar FROM tv LIMIT 1",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W07 general VALUES source, ORDER BY",
                "r2",
                "INSERT INTO tv(v) VALUES (NULL), ((SELECT v FROM tv LIMIT 1)) ORDER BY 1",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV_NUMERIC_LENGTH_REVOKED,
            ..case(
                "C-2f-F1 W08 numeric, general VALUES source, LIMIT",
                "r2",
                "INSERT INTO tv(n) VALUES (NULL), ((SELECT n FROM tv LIMIT 1)) LIMIT 2",
                denied("function", "numeric"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W12 general VALUES source, two typed NULLs of no typmod, OFFSET",
                "r2",
                "INSERT INTO tv(v) VALUES (NULL::varchar), (NULL::varchar) OFFSET 0",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W13 INSERT SELECT, UNION ALL of v and a typed NULL",
                "r2",
                "INSERT INTO tv(v) SELECT v FROM tv UNION ALL SELECT NULL::varchar",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W14 general VALUES source, FETCH",
                "r2",
                "INSERT INTO tv(v) VALUES (NULL::varchar) FETCH FIRST 1 ROWS ONLY",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 V01 INSERT SELECT of a typed NULL, ORDER BY",
                "r2",
                "INSERT INTO tv(v) SELECT NULL::varchar FROM tv ORDER BY 1",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 V02 INSERT SELECT DISTINCT of a typed NULL",
                "r2",
                "INSERT INTO tv(v) SELECT DISTINCT NULL::varchar FROM tv",
                denied("function", "varchar"),
            )
        },
        // W06 runs on 17.11, whose planner pulls the source up and folds the
        // strict call over the NULL constant (§8 O-8). Here the source's
        // output column is of no typmod and the target of one, so the node is
        // built and denied: stricter, by card C-2i's D-1 and T-1.
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W06 INSERT SELECT of a typed NULL, no clause, stricter",
                "r2",
                "INSERT INTO tv(v) SELECT NULL::varchar FROM tv",
                denied("function", "varchar"),
            )
        },
        // The controls, which run on both sides: the row path, a plain VALUES
        // source, keeps the NULL shortcut (W03, W04), and a leaf already of
        // the target's typmod has no node (W09, W11; `gf.out`).
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W03 row path control, NULL and a varchar(3) row, runs",
                "r2",
                "INSERT INTO tv(v) VALUES (NULL), ((SELECT v FROM tv LIMIT 1))",
                runs,
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W04 row path control, one typed NULL, runs",
                "r2",
                "INSERT INTO tv(v) VALUES (NULL::varchar)",
                runs,
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W09 control, one varchar(3) row, LIMIT, runs",
                "r2",
                "INSERT INTO tv(v) VALUES ((SELECT v FROM tv LIMIT 1)) LIMIT 2",
                runs,
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W11 control, NULL::varchar(3) rows, LIMIT, runs",
                "r2",
                "INSERT INTO tv(v) VALUES (NULL::varchar(3)), (NULL::varchar(3)) LIMIT 2",
                runs,
            )
        },
        // Denied at the base already, as on 17.11: an unknown literal, a
        // scalar subquery assigned in UPDATE, and a FROM subquery's column
        // (W10, W15, V03; `gf.out`, `gate3.out`); and a general VALUES
        // subquery's typed NULL under a cast (X11, `gf.out`), not probed at
        // the base.
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 W10 general VALUES source, an unknown literal, LIMIT",
                "r2",
                "INSERT INTO tv(v) VALUES ('abc') LIMIT 1",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_UPDATE_ON_TV,
            ..case(
                "C-2f-F1 W15 UPDATE from a subquery with LIMIT",
                "r2",
                "UPDATE tv SET v = (SELECT NULL::varchar LIMIT 1)",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2f-F1 V03 INSERT SELECT of a FROM subquery with LIMIT holding a typed NULL",
                "r2",
                "INSERT INTO tv(v) SELECT x FROM (SELECT NULL::varchar AS x FROM tv LIMIT 1) s",
                denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "C-2f-F1 X11 a typed NULL of a general VALUES subquery, cast",
                "r2",
                "SELECT column1::varchar(3) FROM (VALUES (NULL::varchar) LIMIT 1) s",
                denied("function", "varchar"),
            )
        },
        // Card C-2i, follow-up C-2f-F1 (b) (verdict C-2f's mutant J2, which
        // the double's typmod'd array column makes observable; PG 17.11, the
        // C-2e gate's `pg/g2e3.out` Z1 to Z4): a NULL inserted or assigned to
        // a `varchar(2)[]` column takes the element's length node (card C-2f,
        // D-1), denied under its revoke, as the role `rw`. Z3 and Z4 run on
        // both sides: no expression, and the column's own typmod.
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "C-2f-F1 (b) Z1 INSERT NULL into a varchar(2) array column",
                "rw",
                "INSERT INTO ta VALUES (NULL)",
                denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "C-2f-F1 (b) Z2 UPDATE SET NULL",
                "rw",
                "UPDATE ta SET a = NULL",
                denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "C-2f-F1 (b) Z3 INSERT DEFAULT VALUES, control, runs",
                "rw",
                "INSERT INTO ta DEFAULT VALUES",
                runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "C-2f-F1 (b) Z4 the column cast to its own typmod, control, runs",
                "rw",
                "SELECT a::varchar(2)[] FROM ta",
                runs,
            )
        },
        // Card C-2i, follow-up C-2i-F3 (verdict C-2i's F3: two denials
        // stricter than 17.11, which the spec allows, §8 O-8; PG 17.11, the
        // C-2i gate's `pg/g2i.out` H15 and H06, which run there). An unknown
        // NULL in an INSERT … SELECT source with LIMIT takes the length node
        // at the source's output (card C-2i, D-1), where 17.11 coerces the
        // unknown constant itself and calls no length function (H15); a typed
        // NULL of a FROM subquery of an UPDATE … FROM has its node here,
        // where 17.11's planner pulls the subquery up and folds the strict
        // call over the constant (H06). Both are denied under the length
        // function's revoke.
        Case {
            before: R2_INSERT_ON_TV,
            ..case(
                "C-2i-F3 H15 INSERT SELECT of an unknown NULL, LIMIT, stricter",
                "r2",
                "INSERT INTO tv(v) SELECT NULL FROM tv LIMIT 1",
                denied("function", "varchar"),
            )
        },
        Case {
            before: R2_INSERT_UPDATE_ON_TV,
            ..case(
                "C-2i-F3 H06 UPDATE from a subquery holding a typed NULL, stricter",
                "r2",
                "UPDATE tv SET v = s.x FROM (SELECT NULL::varchar AS x) s",
                denied("function", "varchar"),
            )
        },
        // Card C-2j (the rest of draft 4's §5.2 pairs; a tests-only card after
        // C-2h and C-2i): the statements of the bullets that C-2h and C-2i
        // left out, each under the bullet's role and revokes; the per-type
        // families and the per-member sweep are the loops below (D-3, D-4).
        //
        // §5.2's aggregate bullet and hash bullet name forms that never
        // reach the check (card C-2j, D-5): §4 refuses them or §3.5 drops
        // their candidates, so binding fails. Each row is the crate's outcome;
        // 17.11's is the comment's (`s4c` A06, A21, A24 and F01 to F07,
        // `s4f` P18 and P19, T23, T24; `s4g` G04). The card's ESCALATE lists
        // those whose 17.11 outcome is a denial.
        Case {
            before: TEXTEQ_REVOKED,
            ..case(
                "aggregate DISTINCT with ORDER BY (A06: 17.11 denies texteq)",
                "r2",
                "SELECT string_agg(DISTINCT v, ',' ORDER BY v) FROM tv",
                Outcome::BindError {
                    code: "0A000",
                    message: "not supported yet: ORDER BY in an aggregate",
                },
            )
        },
        // `array_agg` takes `anyarray`: the fixture holds no row of it, so the
        // call is 42883 here where a held polymorphic row would be the 0A000
        // of §3.5. A21 runs on 17.11.
        Case {
            before: TEXTEQ_REVOKED,
            ..case(
                "array_agg(DISTINCT v) (A21: 17.11 runs)",
                "r2",
                "SELECT array_agg(DISTINCT v) FROM tv",
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "function array_agg(character varying) does not exist",
                    hint: NO_FUNCTION_HINT,
                },
            )
        },
        // A24 runs on 17.11.
        Case {
            before: TEXTEQ_REVOKED,
            ..case(
                "string_agg(v, ',' ORDER BY v) (A24: 17.11 runs)",
                "r2",
                "SELECT string_agg(v, ',' ORDER BY v) FROM tv",
                Outcome::BindError {
                    code: "0A000",
                    message: "not supported yet: ORDER BY in an aggregate",
                },
            )
        },
        // The statistical aggregates over arguments that do not convert to
        // float8: F01 to F03 are denied `float8eq` on 17.11 over a float8
        // column and F05 to F07 run there; §6's fixture has no float8 column,
        // so over its text column none resolves here.
        Case {
            before: FLOAT8EQ_REVOKED,
            ..case(
                "corr(DISTINCT v, v) (F01: 17.11 denies float8eq)",
                "r2",
                "SELECT corr(DISTINCT v, v) FROM tv",
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "function corr(character varying, character varying) does not exist",
                    hint: NO_FUNCTION_HINT,
                },
            )
        },
        Case {
            before: FLOAT8EQ_REVOKED,
            ..case(
                "covar_pop(DISTINCT v, v) (F02: 17.11 denies float8eq)",
                "r2",
                "SELECT covar_pop(DISTINCT v, v) FROM tv",
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "function covar_pop(character varying, character varying) does not exist",
                    hint: NO_FUNCTION_HINT,
                },
            )
        },
        Case {
            before: FLOAT8EQ_REVOKED,
            ..case(
                "regr_slope(DISTINCT v, v) (F03: 17.11 denies float8eq)",
                "r2",
                "SELECT regr_slope(DISTINCT v, v) FROM tv",
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "function regr_slope(character varying, character varying) does not exist",
                    hint: NO_FUNCTION_HINT,
                },
            )
        },
        Case {
            before: FLOAT8EQ_REVOKED,
            ..case(
                "corr(v, v) (F05: 17.11 runs)",
                "r2",
                "SELECT corr(v, v) FROM tv",
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "function corr(character varying, character varying) does not exist",
                    hint: NO_FUNCTION_HINT,
                },
            )
        },
        Case {
            before: FLOAT8EQ_REVOKED,
            ..case(
                "sum(DISTINCT v) (F06: 17.11 runs)",
                "r2",
                "SELECT sum(DISTINCT v) FROM tv",
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "function sum(character varying) does not exist",
                    hint: NO_FUNCTION_HINT,
                },
            )
        },
        Case {
            before: FLOAT8EQ_REVOKED,
            ..case(
                "avg(DISTINCT v) (F07: 17.11 runs)",
                "r2",
                "SELECT avg(DISTINCT v) FROM tv",
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "function avg(character varying) does not exist",
                    hint: NO_FUNCTION_HINT,
                },
            )
        },
        // Three lists of §5.2's hash bullet that 17.11 denies `hashint4`: an
        // array of arrays, denied here too (card C-2y, D-5); `||` and
        // `=` over arrays are polymorphic and dropped (§8 O-3).
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "T-7 i = ANY (ARRAY[ARRAY[…]]) (T23: 17.11 denies hashint4)",
                "r2",
                "SELECT 1 FROM tv WHERE i = ANY (ARRAY[ARRAY[1, 2, 3], ARRAY[4, 5, 6], ARRAY[7, 8, 9]])",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "T-7 i = ANY (ARRAY[…] || ARRAY[…]) (T24: 17.11 denies hashint4)",
                "r2",
                "SELECT 1 FROM tv WHERE i = ANY (ARRAY[1, 2, 3, 4] || ARRAY[5, 6, 7, 8, 9])",
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "operator does not exist: integer[] || integer[]",
                    hint: NO_OPERATOR_HINT,
                },
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "T-7 a USING merged column of arrays (G04: 17.11 denies hashint4)",
                "r2",
                "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s JOIN (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s2 USING (arr) WHERE i = ANY (arr)",
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "operator does not exist: integer[] = integer[]",
                    hint: NO_OPERATOR_HINT,
                },
            )
        },
        // The arrays' IN lists (P18, P19): 17.11 runs the nine-element lists
        // and the eight-element ones with `hash_array` revoked, and §5.2 says
        // they fail here, the closure recording `hash_array`. They do not
        // bind: `array_eq` is polymorphic and dropped (§8 O-3), so the list's
        // comparison has no operator.
        Case {
            before: HASH_ARRAY_REVOKED,
            ..case(
                "P18a int4[], 9 elements (17.11 runs)",
                "r2",
                concat!(
                    "SELECT 1 FROM (SELECT '{1}'::int4[] AS x FROM tv OFFSET 0) s WHERE x IN (",
                    nine!("'{1}'"),
                    ")"
                ),
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "operator does not exist: integer[] = unknown",
                    hint: NO_OPERATOR_HINT,
                },
            )
        },
        Case {
            before: HASH_ARRAY_REVOKED,
            ..case(
                "P18b int4[], 8 elements (17.11 runs)",
                "r2",
                concat!(
                    "SELECT 1 FROM (SELECT '{1}'::int4[] AS x FROM tv OFFSET 0) s WHERE x IN (",
                    eight!("'{1}'"),
                    ")"
                ),
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "operator does not exist: integer[] = unknown",
                    hint: NO_OPERATOR_HINT,
                },
            )
        },
        Case {
            before: HASH_ARRAY_REVOKED,
            ..case(
                "P19a text[], 9 elements (17.11 runs)",
                "r2",
                concat!(
                    "SELECT 1 FROM (SELECT '{x}'::text[] AS x FROM tv OFFSET 0) s WHERE x IN (",
                    nine!("'{x}'"),
                    ")"
                ),
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "operator does not exist: text[] = unknown",
                    hint: NO_OPERATOR_HINT,
                },
            )
        },
        Case {
            before: HASH_ARRAY_REVOKED,
            ..case(
                "P19b text[], 8 elements (17.11 runs)",
                "r2",
                concat!(
                    "SELECT 1 FROM (SELECT '{x}'::text[] AS x FROM tv OFFSET 0) s WHERE x IN (",
                    eight!("'{x}'"),
                    ")"
                ),
                Outcome::BindErrorWithHint {
                    code: "42883",
                    message: "operator does not exist: text[] = unknown",
                    hint: NO_OPERATOR_HINT,
                },
            )
        },
        // §5.2's last bullet: §8 O-8's list, each of which runs on 17.11 with
        // the function revoked and fails here. The tags named are the 17.11
        // record's own: `s4a` H07; `s4c` A10, S17, S23, S30, S32, S33,
        // S35, S37, S38; `s4d` T03, T04, T05; `s4e` E03; `s4f` N06, P18,
        // P19, T09, T18, T23, T24, T27, T28, T32; `s4g` G04, G07 to G13,
        // G17, G18; `C-2f-card/pg/c2f.out` U13 and `c2f2.out` E11. A row
        // without a tag is the draft's own observation (§8 O-8's list).
        Case {
            before: TEXTEQ_REVOKED,
            ..case(
                "O-8 GROUP BY a constant (U13: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv GROUP BY 'x'::text",
                denied("function", "texteq"),
            )
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case(
                "O-8 GROUP BY i, a constant (H07: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv GROUP BY i, 'x'::text",
                denied("function", "texteq"),
            )
        },
        Case {
            before: TEXTEQ_REVOKED,
            ..case(
                "O-8 DISTINCT a constant (E11: 17.11 runs)",
                "r2",
                "SELECT DISTINCT 'x'::text FROM tv",
                denied("function", "texteq"),
            )
        },
        // A10: an aggregate's DISTINCT in an output the outer query does not read.
        Case {
            before: TEXTEQ_REVOKED,
            ..case(
                "O-8 an aggregate's DISTINCT in an unread output (A10: 17.11 runs)",
                "r2",
                "SELECT 1 FROM (SELECT string_agg(DISTINCT v, ',') AS s FROM tv) s",
                denied("function", "texteq"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "O-8 a coercion to a looser typmod, v::varchar(5) (17.11 runs)",
                "r2",
                "SELECT v::varchar(5) FROM tv",
                denied("function", "varchar"),
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "O-8 the select list of an EXISTS subquery (17.11 runs)",
                "r2",
                "SELECT 1 FROM tv WHERE EXISTS (SELECT ARRAY[v]::varchar(2)[])",
                denied("function", "varchar"),
            )
        },
        // An element of an `ARRAY[…]` under a cast is cast alone, so a NULL and one of
        // the typmod take no length coercion, as on 17.11 (card C-2u, D-7).
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "ARRAY[NULL]::varchar(2)[]",
                "r2",
                "SELECT ARRAY[NULL]::varchar(2)[]",
                Outcome::Runs,
            )
        },
        Case {
            before: VARCHAR_REVOKED,
            ..case(
                "ARRAY[v, NULL::varchar]::varchar(3)[]",
                "r2",
                "SELECT ARRAY[v, NULL::varchar]::varchar(3)[] FROM tv",
                Outcome::Runs,
            )
        },
        // F1's pairs that 17.11's plan neither hashes nor makes unique (§8
        // O-8; `s4c` S17, S33; `s4d` T04, T05; `s4e` E03): denied `int4eq`
        // here, the closure holding it.
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 c IN (SELECT a FROM u) under WHERE false (S17: 17.11 runs)",
                "r2",
                "SELECT c IN (SELECT a FROM u) FROM t WHERE false",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 a correlated IN in a select list (S33: 17.11 runs)",
                "r2",
                "SELECT c IN (SELECT a FROM u WHERE u.d = t.b) FROM t",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 a correlated IN over text, its WHERE's int4 = int8 (E03: 17.11 runs)",
                "r2",
                "SELECT b IN (SELECT d FROM u WHERE u.a = t.c) FROM t",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 a correlated NOT IN (T04: 17.11 runs)",
                "r2",
                "SELECT 1 FROM t WHERE c NOT IN (SELECT a FROM u WHERE u.d = t.b)",
                denied("function", "int4eq"),
            )
        },
        // An anti join, which 17.11 does not hash (§8 O-8).
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 a correlated NOT EXISTS (17.11 runs)",
                "r2",
                "SELECT 1 FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.c)",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 an EXISTS with HAVING (S23: 17.11 runs)",
                "r2",
                "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.c HAVING count(*) > 0) FROM t",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 an EXISTS with HAVING in a WHERE (T05: 17.11 runs)",
                "r2",
                "SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.c HAVING count(*) > 0)",
                denied("function", "int4eq"),
            )
        },
        // The hashed list's shapes 17.11 does not hash (`s4f` T09, T18, T27,
        // T28, T32; `s4g` G07 to G13, G18): denied `hashint4` here.
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 an array constant of 8 (T09: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv WHERE i = ANY ('{1,2,3,4,5,6,7,8}'::int4[])",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 IN, 8 and a scalar subquery (T18: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv WHERE i IN (1, 2, 3, 4, 5, 6, 7, 8, (SELECT 9))",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 an array of a column (T32: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv WHERE i = ANY (ARRAY[i, i, i, i, i, i, i, i, i])",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a constant left side (T27: 17.11 runs)",
                "r2",
                "SELECT 1 IN (1, 2, 3, 4, 5, 6, 7, 8, 9)",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a qual folded to false (T28: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv WHERE false AND i IN (1, 2, 3, 4, 5, 6, 7, 8, 9)",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a subquery kept by OFFSET 0 (G08: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr OFFSET 0) s WHERE i = ANY (s.arr)",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a subquery with LIMIT 1 (G07: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr LIMIT 1) s WHERE i = ANY (s.arr)",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a DISTINCT subquery (G12: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv, (SELECT DISTINCT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s WHERE i = ANY (s.arr)",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a UNION ALL subquery (G11: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr UNION ALL SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9]) s WHERE i = ANY (s.arr)",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 the nullable side of a LEFT JOIN (G09: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv LEFT JOIN (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s ON true WHERE i = ANY (s.arr)",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a FULL JOIN side (G10: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv FULL JOIN (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr) s ON true WHERE i = ANY (s.arr)",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a subquery with WHERE false (G13: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv, (SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9] AS arr WHERE false) s WHERE i = ANY (s.arr)",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a scalar subquery cast (G17: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv WHERE i = ANY ((SELECT ARRAY[1, 2, 3, 4, 5, 6, 7, 8, 9])::int4[])",
                denied("function", "hashint4"),
            )
        },
        Case {
            before: HASHINT4_REVOKED,
            ..case(
                "O-8 a typed NULL array (G18: 17.11 runs)",
                "r2",
                "SELECT 1 FROM tv WHERE i = ANY (NULL::int4[])",
                denied("function", "hashint4"),
            )
        },
        // The other revokes of the list (`s4c` S30, S32, S35, S38; `s4d` T03;
        // `s4f` N06; `s4h` X02; `s4i` O8).
        Case {
            before: INT4NE_REVOKED,
            ..case(
                "O-8 NOT IN of 9, int4ne (17.11 runs)",
                "r2",
                "SELECT 1 FROM tv WHERE i NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9)",
                denied("function", "int4ne"),
            )
        },
        Case {
            before: INT8EQ_REVOKED,
            ..case(
                "O-8 JOIN ON t.c = u.a, int8eq (17.11 runs)",
                "r2",
                "SELECT 1 FROM t JOIN u ON t.c = u.a",
                denied("function", "int8eq"),
            )
        },
        Case {
            before: INT8EQ_REVOKED,
            ..case(
                "O-8 WHERE EXISTS (u.a = t.c), int8eq (17.11 runs)",
                "r2",
                "SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.c)",
                denied("function", "int8eq"),
            )
        },
        Case {
            before: INT8EQ_REVOKED,
            ..case(
                "O-8 c IN (SELECT a FROM u), int8eq (17.11 runs)",
                "r2",
                "SELECT c IN (SELECT a FROM u) FROM t",
                denied("function", "int8eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 JOIN ON t.c = u.a, int4eq (17.11 runs)",
                "r2",
                "SELECT 1 FROM t JOIN u ON t.c = u.a",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 c = 1 (S30: 17.11 runs)",
                "r2",
                "SELECT c = 1 FROM t",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 c > ANY (SELECT a FROM u) (S32: 17.11 runs)",
                "r2",
                "SELECT c > ANY (SELECT a FROM u) FROM t",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 c <> ALL (SELECT a FROM u) (S37: 17.11 runs)",
                "r2",
                "SELECT c <> ALL (SELECT a FROM u) FROM t",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 c = ALL (SELECT a FROM u) (T03: 17.11 runs)",
                "r2",
                "SELECT c = ALL (SELECT a FROM u) FROM t",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 EXISTS under OR (S35: 17.11 runs)",
                "r2",
                "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = t.c OR u.d = 'q') FROM t",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 an uncorrelated EXISTS, u.a = 5::int8 (S38: 17.11 runs)",
                "r2",
                "SELECT EXISTS (SELECT 1 FROM u WHERE u.a = 5::int8)",
                denied("function", "int4eq"),
            )
        },
        Case {
            before: INT4EQ_REVOKED,
            ..case(
                "O-8 NOT IN of 8, int4eq (17.11 runs)",
                "r2",
                "SELECT 1 FROM tv WHERE i NOT IN (1, 2, 3, 4, 5, 6, 7, 8)",
                denied("function", "int4eq"),
            )
        },
    ]
    .into();
    // Card C-2j's loops (D-3, D-4): built once, from the double's rows.
    let catalog = MemCatalog::new();
    let sweep = sweep_pairs(&catalog);
    // The rows of the double the sweep met: every member (186), every `=`
    // member's negator (58) and every procedure (108) of the families over
    // the ordered pairs. The statements that do not reach the check are the
    // fifteen `SWEEP_SKIPS` names, and no other: a skip is never silent.
    assert_eq!(sweep.members, 186, "member rows");
    assert_eq!(sweep.negators, 58, "`=` members with a negator");
    assert_eq!(sweep.procedures, 108, "procedure rows");
    let skipped: Vec<(&str, &str, &str)> = sweep
        .skipped
        .iter()
        .map(|(tag, sql, outcome)| (tag.as_str(), sql.as_str(), outcome.as_str()))
        .collect();
    assert_eq!(skipped, SWEEP_SKIPS);
    assert_eq!(
        sweep.cases.len(),
        337,
        "180 members, 56 negators and 101 procedures reach the check"
    );
    cases.extend(sweep.cases);
    let equalities = equality_family(&catalog);
    assert_eq!(equalities.len(), 19 * 3, "EQT rows");
    cases.extend(equalities);
    let hashes = hash_family(&catalog);
    assert_eq!(hashes.len(), 17 * 2, "P rows");
    cases.extend(hashes);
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
    assert!(cases.len() >= 939, "{} pairs", cases.len());
}

/// Card C-2w: a statement; the functions 17.11 checks for it and the record of the base
/// did not hold, or held already beside them; functions neither holds; and functions the
/// record holds where 17.11 runs without them (§8 O-8). Asked on 17.11 as `r2`, one
/// function revoked at a time, under five settings of the planner.
type GapRow = (
    &'static str,
    &'static [&'static str],
    &'static [&'static str],
    &'static [&'static str],
);
#[rustfmt::skip]
const GAPS: &[GapRow] = &[
    ("INSERT INTO ng (c) VALUES ('b')", &["textnlike", "textregexne", "texticregexne"], &[], &[]),
    ("UPDATE ng SET c = 'b'", &["textnlike", "texticregexne"], &["textregexne"], &[]),
    ("UPDATE ng SET d = DEFAULT", &["textregexne"], &[], &[]),
    ("INSERT INTO ng (c, d) VALUES ('b', DEFAULT)", &["textregexne"], &[], &[]),
    ("INSERT INTO ng (c, d) VALUES ('b', true)", &[], &["textregexne"], &[]),
    ("SELECT 1 FROM (SELECT c FROM ng UNION ALL SELECT d FROM u) s WHERE c > 'b'", &[], &[], &["textnlike"]),
    ("SELECT c FROM ng", &[], &["texticregexne", "textregexne"], &["textnlike"]),
    ("DELETE FROM ng", &[], &[], &["textnlike"]),
    ("SELECT nl(tx) FROM tv", &["texticnlike"], &[], &[]),
    ("SELECT nl2(tx) FROM tv", &["texticnlike"], &[], &[]),
    ("SELECT 1 FROM tv WHERE NOT pl(tx)", &["texticnlike"], &[], &[]),
    ("SELECT 1 FROM tv WHERE pl(tx) = false", &["texticnlike"], &[], &[]),
    ("SELECT pl(tx) FROM tv", &[], &[], &["texticnlike"]),
    ("INSERT INTO t (c) SELECT DISTINCT i FROM tv", &["int4eq"], &["int8eq"], &[]),
    ("INSERT INTO t (c, b) SELECT DISTINCT i, n FROM tv", &["int4eq", "numeric_eq"], &["int8eq", "texteq"], &[]),
    ("(SELECT DISTINCT i FROM tv) UNION ALL SELECT c FROM t", &["int4eq"], &["int8eq"], &[]),
    ("SELECT c FROM t UNION SELECT DISTINCT i FROM tv", &["int4eq", "int8eq"], &[], &[]),
    ("INSERT INTO t (c) SELECT DISTINCT i FROM tv UNION ALL SELECT DISTINCT a FROM u", &["int4eq"], &[], &[]),
    ("INSERT INTO t (c) (SELECT DISTINCT i FROM tv) LIMIT 3", &["int4eq"], &[], &[]),
    ("SELECT 1 FROM tv ORDER BY i, tx FETCH FIRST 1 ROW WITH TIES", &["int4eq", "texteq"], &[], &[]),
    ("SELECT 1 FROM tv ORDER BY i, tx FETCH FIRST 1 ROW ONLY", &[], &["int4eq", "texteq"], &[]),
    ("INSERT INTO t (c) SELECT i FROM tv ORDER BY i FETCH FIRST 1 ROW WITH TIES", &["int4eq"], &["int8eq"], &[]),
    ("(SELECT i FROM tv ORDER BY i FETCH FIRST 1 ROW WITH TIES) UNION ALL SELECT c FROM t", &["int4eq"], &[], &[]),
    ("SELECT i FROM tv UNION ALL SELECT c FROM t ORDER BY 1 FETCH FIRST 1 ROW WITH TIES", &["int8eq"], &[], &[]),
    ("SELECT 1 FROM (SELECT n FROM tv ORDER BY tx FETCH FIRST 1 ROW WITH TIES) s", &["texteq"], &[], &[]),
    ("SELECT (SELECT i FROM tv WHERE i = 9 ORDER BY tx FETCH FIRST 1 ROW WITH TIES)", &["texteq"], &[], &[]),
    ("SELECT 1 FROM u WHERE a IN (SELECT i FROM tv ORDER BY tx FETCH FIRST 1 ROW WITH TIES)", &["texteq"], &[], &[]),
    ("SELECT 1 FROM tv WHERE EXISTS (SELECT 1 FROM u ORDER BY d FETCH FIRST 0 ROWS WITH TIES)", &["texteq"], &[], &[]),
    ("SELECT 1 FROM tv WHERE EXISTS (SELECT 1 FROM u ORDER BY d FETCH FIRST 1 ROW WITH TIES)", &[], &[], &["texteq"]),
    ("DELETE FROM t WHERE a IN (SELECT a FROM u ORDER BY d FETCH FIRST 1 ROW WITH TIES)", &["texteq"], &[], &[]),
    ("(SELECT i FROM tv ORDER BY tx) FETCH FIRST 1 ROW WITH TIES", &["texteq"], &[], &[]),
    ("SELECT 1 FROM t WHERE c IN (SELECT u.a + length(t.b) FROM u GROUP BY 1)", &["texteq"], &[], &[]),
    ("SELECT 1 FROM t WHERE a < ANY (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u WHERE u.d = 'x' LIMIT 9)", &["texteq"], &[], &[]),
    ("SELECT 1 FROM tv JOIN t ON t.c IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u)", &["texteq"], &[], &[]),
    ("DELETE FROM t WHERE c IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u)", &["texteq"], &[], &[]),
    ("UPDATE t SET c = 1 FROM tv WHERE tv.i IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u)", &["texteq"], &[], &[]),
    ("SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM tv WHERE tv.i = t.c AND t.c IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u))", &["texteq"], &[], &[]),
    ("SELECT 1 FROM t WHERE c IN (SELECT x FROM (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END AS x FROM u) s)", &["texteq"], &[], &[]),
    ("SELECT 1 FROM t WHERE c IN (SELECT DISTINCT u.a FROM u WHERE u.a IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE tv.i END FROM tv))", &["texteq"], &[], &[]),
    ("SELECT 1 FROM (SELECT i, length(tx) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)", &["texteq"], &[], &[]),
    ("SELECT 1 FROM (SELECT i, y FROM (SELECT i, length(tx) AS y FROM tv) s1) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)", &["texteq"], &[], &[]),
    ("SELECT 1 FROM (SELECT n::int4 AS k, i FROM tv) p LEFT JOIN u ON u.a = p.i JOIN (SELECT a AS k FROM t) q USING (k) WHERE i IN (SELECT DISTINCT CASE WHEN k IS NULL THEN 1 ELSE u.a END FROM u)", &["numeric_eq"], &[], &[]),
    ("SELECT 1 FROM (SELECT n::int4 AS k, i FROM tv) p LEFT JOIN (SELECT c AS k FROM t WHERE a < 9) q USING (k) LEFT JOIN (SELECT a AS k FROM u LIMIT 3) z USING (k) WHERE i IN (SELECT DISTINCT CASE WHEN k IS NULL THEN 1 ELSE u.a END FROM u)", &["numeric_eq"], &[], &[]),
    ("SELECT 1 FROM (SELECT n::int4 AS k, i FROM tv) p FULL JOIN (SELECT c::int4 AS k, c FROM t WHERE a < 9) q USING (k) WHERE c IN (SELECT DISTINCT CASE WHEN k IS NULL THEN 1 ELSE u.a END FROM u)", &[], &[], &["numeric_eq"]),
    ("SELECT 1 FROM t WHERE a > 0 AND c IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u)", &["texteq"], &[], &[]),
    ("DELETE FROM u USING t LEFT JOIN tv ON tv.i IN (SELECT DISTINCT CASE WHEN tv.tx IS NULL THEN 1 ELSE q.a END FROM u q) WHERE u.a = t.c", &["texteq"], &[], &[]),
    ("SELECT 1 FROM (SELECT a AS i, 1 AS y FROM u UNION ALL SELECT i, n::int4 FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)", &[], &["numeric_eq"], &[]),
    ("SELECT 1 FROM t WHERE c IN (SELECT DISTINCT u.a FROM u WHERE EXISTS (SELECT 1 FROM tv WHERE t.b IS NULL OR tv.i = 1))", &["texteq"], &[], &[]),
    ("SELECT 1 FROM t WHERE a NOT IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u)", &[], &["texteq"], &[]),
    ("SELECT 1 FROM t WHERE a = ALL (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u)", &[], &["texteq"], &[]),
    ("SELECT 1 FROM t WHERE a IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u) OR a = 1", &[], &["texteq"], &[]),
    ("SELECT 1 FROM t WHERE EXISTS (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u)", &[], &["texteq"], &[]),
    ("SELECT a IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u) FROM t", &[], &["texteq"], &[]),
    ("SELECT 1 FROM t HAVING max(c) IN (SELECT DISTINCT CASE WHEN max(t.b) IS NULL THEN 1 ELSE u.a END FROM u)", &[], &["texteq"], &[]),
    ("INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET c = 1 WHERE t.a IN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u)", &[], &["texteq"], &[]),
    ("SELECT 1 FROM t WHERE a IN (SELECT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END FROM u)", &[], &[], &["texteq"]),
];

/// The equality function of each type of [`SWEEP_TYPES`], in its order.
const SWEEP_EQUALITIES: [&str; 18] = [
    "booleq",
    "int2eq",
    "int4eq",
    "int8eq",
    "float4eq",
    "float8eq",
    "numeric_eq",
    "texteq",
    "texteq",
    "byteaeq",
    "date_eq",
    "time_eq",
    "timestamp_eq",
    "timestamptz_eq",
    "interval_eq",
    "uuid_eq",
    "jsonb_eq",
    "array_eq",
];

/// Outer columns that an ANY subquery reads further off, each needed by 17.11: in a FROM
/// subquery below a join; in a set operation's second operand; in a subquery of the output
/// that the outer column is; and two columns of one entry.
const GAPS_FAR: &[(&str, &[&str])] = &[
    (
        "SELECT 1 FROM t WHERE c IN (SELECT DISTINCT s.x FROM u JOIN (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE q.a END AS x FROM u q) s ON s.x = u.a)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM t WHERE c IN (SELECT 1 UNION SELECT x FROM (SELECT DISTINCT CASE WHEN t.b IS NULL THEN 1 ELSE u.a END AS x FROM u) s)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, (SELECT max(CASE WHEN tv.tx IS NULL THEN 1 ELSE u.a END) FROM u) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM tv WHERE i IN (SELECT DISTINCT CASE WHEN tv.n IS NULL OR tv.tx IS NULL THEN 1 ELSE u.a END FROM u)",
        &["numeric_eq", "texteq"],
    ),
    // Below a FROM inside an output column's subquery, one place each (rework 1).
    (
        "SELECT 1 FROM (SELECT i, (SELECT q.x FROM (SELECT 1 AS x WHERE tv.tx IS NOT NULL) q) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, (SELECT q.x FROM (SELECT 1 AS x LIMIT length(tv.tx)) q) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, (SELECT count(*) FROM (SELECT 1 GROUP BY length(tv.tx)) q) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, (SELECT max(q.column1) FROM (VALUES (length(tv.tx)), (3)) q) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, (SELECT max(q.x) FROM (SELECT 1 AS x UNION ALL SELECT length(tv.tx)) q) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, (SELECT q.x FROM (SELECT 1 AS x) q JOIN (SELECT 2 AS x2 WHERE tv.n IS NOT NULL) q2 ON true) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["numeric_eq"],
    ),
    (
        "UPDATE t SET c = 1 FROM (SELECT i, (SELECT max(q.x) FROM (SELECT 3 AS x UNION ALL SELECT length(tv.tx)) q) AS y FROM tv) s WHERE t.a = 1 AND s.i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    // The outer query's own DISTINCT aggregate below a FROM of a sublink (rule i, rework 1).
    (
        "SELECT a, (SELECT q.c FROM (SELECT string_agg(DISTINCT u.d, ',') AS c) q) FROM u GROUP BY a",
        &["texteq"],
    ),
    (
        "SELECT a FROM u GROUP BY a HAVING 1 = (SELECT length(q.c) FROM (SELECT string_agg(DISTINCT u.d, ',') AS c) q)",
        &["texteq"],
    ),
    (
        "SELECT a FROM u GROUP BY a ORDER BY (SELECT q.c FROM (SELECT string_agg(DISTINCT u.d, ',') AS c) q)",
        &["texteq"],
    ),
    // A negator of ANY; class 4 for another operator than `=`; a second item of a FROM; a subquery
    // in a subquery of an output, without and with a FROM between them.
    (
        "SELECT 1 FROM tv WHERE NOT (tx ~ ANY (ARRAY['a', 'b']))",
        &["textregexne"],
    ),
    (
        "SELECT 1 FROM tv WHERE i >= SOME (SELECT max(CASE WHEN tv.tx IS NULL THEN 1 ELSE u.a END) FROM u)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM t WHERE c IN (SELECT DISTINCT q.x FROM u, (SELECT CASE WHEN t.b IS NULL THEN 1 ELSE 2 END AS x) q)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, (SELECT max(u.a) FROM u WHERE u.a = (SELECT CASE WHEN tv.tx IS NULL THEN 1 ELSE 2 END)) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, (SELECT q.x FROM (SELECT (SELECT r.x FROM (SELECT 1 AS x WHERE tv.tx IS NOT NULL) r) AS x) q) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    // The first item of a join in such a FROM; an outer aggregate in a subquery's WHERE.
    (
        "SELECT 1 FROM (SELECT i, (SELECT q.x FROM (SELECT 1 AS x WHERE tv.tx IS NOT NULL) q JOIN (SELECT 2 AS z) r ON true) AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    (
        "SELECT a FROM u GROUP BY a HAVING EXISTS (SELECT 1 FROM tv WHERE length(string_agg(DISTINCT u.d, ',')) > tv.i)",
        &["texteq"],
    ),
    // An output of a query that an ANY around it has read; a second output after one whose
    // subquery was read, and the other way round.
    (
        "SELECT 1 FROM t WHERE a IN (SELECT s.i FROM (SELECT i, CASE WHEN tx IS NULL THEN 1 ELSE 2 END AS y FROM tv) s WHERE s.i IN (SELECT DISTINCT CASE WHEN s.y IS NULL THEN 1 ELSE u.a END FROM u))",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, (SELECT max(u.a) FROM u) AS x, CASE WHEN tx IS NULL THEN 1 ELSE 2 END AS y FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.x IS NULL OR s.y IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    (
        "SELECT 1 FROM (SELECT i, CASE WHEN tx IS NULL THEN 1 ELSE 2 END AS y, (SELECT max(u.a) FROM u) AS x FROM tv) s WHERE i IN (SELECT DISTINCT CASE WHEN s.y IS NULL OR s.x IS NULL THEN 1 ELSE u.a END FROM u)",
        &["texteq"],
    ),
    // DISTINCT aggregates of two arguments at two levels, each of a type of its own (follow-up
    // C-2w-F2).
    (
        "SELECT string_agg(DISTINCT v, ','), (SELECT string_agg(DISTINCT '\\x01'::bytea, '\\x02'::bytea) FROM tv) FROM tv",
        &["texteq", "byteaeq"],
    ),
    (
        "SELECT string_agg(DISTINCT '\\x01'::bytea, '\\x02'::bytea), (SELECT string_agg(DISTINCT v, ',') FROM tv) FROM tv",
        &["texteq", "byteaeq"],
    ),
];

/// Card C-2w: the functions 17.11 checks that no node of the statement calls: a negator
/// of a call in a CHECK, a default, a generated column or an SQL body; the equality of
/// DISTINCT's own types; WITH TIES' equality of each ORDER BY item; and the equality of
/// each outer column that an ANY subquery standing in a WHERE or an ON reads.
#[test]
fn t_priv_gaps() {
    let mut c = MemCatalog::new();
    c.add_gaps(&SWEEP_TYPES.map(|(oid, _, _)| if oid == ANYARRAY { 1007 } else { oid }));
    // `None` when the check passes, else the function denied, `function` alone revoked.
    let denied = |sql: &str, function: &str| -> Option<String> {
        let statement = bind(&c, "r2", DEFAULT_PATH, sql)
            .unwrap_or_else(|error| panic!("{sql}: {:?}", parts(&error)));
        let mut c = c.clone();
        assert!(c.revoke_by_name(function) > 0, "no function {function}");
        match check(&statement.privileges, "r2", &c) {
            Ok(()) => None,
            Err(error) => Some(parts(&error).1),
        }
    };
    let mut failures = Vec::new();
    let mut asked = [0usize; 3];
    let mut row = |sql: &str, function: &str, class: usize| {
        let want = (class != 1).then(|| format!("permission denied for function {function}"));
        let found = denied(sql, function);
        asked[class] += 1;
        if found != want {
            failures.push(format!(
                "{sql}\n      {function}: expected {want:?}, found {found:?}"
            ));
        }
    };
    for (sql, needed, runs, stricter) in GAPS {
        for (class, functions) in [needed, runs, stricter].into_iter().enumerate() {
            for function in *functions {
                row(sql, function, class);
            }
        }
    }
    for (n, ((_, spelling, k), function)) in SWEEP_TYPES.iter().zip(SWEEP_EQUALITIES).enumerate() {
        let ties = format!(
            "SELECT 1 FROM (SELECT '{k}'::{spelling} AS x FROM tv OFFSET 0) s ORDER BY x FETCH FIRST 1 ROW WITH TIES"
        );
        row(&ties, function, 0);
        let outer = format!(
            "SELECT 1 FROM ty WHERE i IN (SELECT DISTINCT CASE WHEN x{n} IS NULL THEN 1 ELSE u.a END FROM u)"
        );
        row(&outer, function, 0);
    }
    assert!(
        failures.is_empty(),
        "{} row(s) differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert_eq!(asked, [81, 19, 7], "needed, run, stricter");
    for (sql, functions) in GAPS_FAR {
        for function in *functions {
            let want = format!("permission denied for function {function}");
            assert_eq!(denied(sql, function), Some(want), "{sql}");
        }
    }
}

/// `t_priv_conversions` (card C-2z): the functions of the conversions that stand beside a
/// query, over a set operation's sides and an IN subquery's output, are recorded, and each
/// step compares by the equality of its own common type. 17.11's answers, one function
/// revoked at a time.
#[test]
fn t_priv_conversions() {
    let c = MemCatalog::new();
    let union = "SELECT i FROM tv UNION ALL SELECT n FROM tv";
    let in_list = "SELECT 1 FROM tv WHERE n IN (SELECT i FROM tv)";
    let nested = "(SELECT i FROM tv UNION SELECT i FROM tv) UNION ALL SELECT n FROM tv";
    let three = format!("{union} UNION ALL SELECT '1'::float8");
    for (sql, function, denied) in [
        (union, "numeric", true),
        (&three, "numeric", true),
        (&three, "float8", true),
        (union, "float8", false),
        (
            "SELECT n FROM tv UNION ALL SELECT i FROM tv",
            "numeric",
            true,
        ),
        (
            "SELECT i FROM tv UNION ALL SELECT i FROM tv",
            "numeric",
            false,
        ),
        (in_list, "numeric", true),
        (in_list, "numeric_eq", true),
        (in_list, "int4eq", false),
        (nested, "int4eq", true),
        (nested, "numeric_eq", false),
        (
            "SELECT i FROM tv UNION SELECT n FROM tv",
            "numeric_eq",
            true,
        ),
        ("SELECT i FROM tv UNION SELECT n FROM tv", "int4eq", false),
        ("INSERT INTO t (c) SELECT DISTINCT a FROM t", "int8", true),
        ("INSERT INTO t (c) SELECT a FROM t LIMIT 1", "int8", true),
    ] {
        let role = if sql.starts_with("INSERT") {
            "r8"
        } else {
            "r2"
        };
        let statement = bind(&c, role, DEFAULT_PATH, sql).unwrap();
        let mut c = c.clone();
        assert!(c.revoke_by_name(function) > 0, "no function {function}");
        let found = check(&statement.privileges, role, &c).map_err(|error| parts(&error).1);
        let want = match denied {
            true => Err(format!("permission denied for function {function}")),
            false => Ok(()),
        };
        assert_eq!(found, want, "{sql}: {function}");
    }
    // The record's own order (D-7): a side's conversion before what the side calls, and the
    // family of the `+` operator (rule k) after both. It says which of two missing
    // privileges `check` names, not whether one is missing; 17.11 names the side's own first.
    for sql in [
        "SELECT n FROM tv UNION ALL SELECT i + 1 FROM tv",
        "SELECT i + 1 FROM tv UNION ALL SELECT n FROM tv",
    ] {
        let statement = bind(&c, "r2", DEFAULT_PATH, sql).unwrap();
        let functions = statement.privileges.functions.iter();
        let names: Vec<&str> = functions.map(|function| function.name.as_str()).collect();
        assert_eq!(names[..2], ["numeric", "int4pl"], "{sql}");
    }
}

/// A query between parentheses and the query it stands in have the same roots: the record
/// takes each once (card C-2w). A DISTINCT below eight operands, three pairs of parentheses
/// each: its equality was asked of the catalog 65,536 times, four times as often a level;
/// now what a level adds is the same for each.
#[test]
fn t_priv_nested() {
    use std::sync::atomic::Ordering::Relaxed;
    on_stack(64 << 20, || {
        let c = MemCatalog::new();
        let reads = |depth: usize| {
            let mut sql = String::from("SELECT DISTINCT a FROM u");
            for _ in 0..depth {
                sql = format!("SELECT 1 UNION ALL (((SELECT ({sql}))))");
            }
            let before = c.type_reads.load(Relaxed);
            let bound = bind(&c, "r2", DEFAULT_PATH, &sql).unwrap();
            let functions = &bound.privileges.functions;
            assert_eq!(functions.len(), 1, "depth {depth}");
            assert_eq!(functions[0].name, "int4eq");
            c.type_reads.load(Relaxed) - before
        };
        let asked: Vec<usize> = (0..=8).map(reads).collect();
        let level = asked[2] - asked[1];
        for pair in asked[1..].windows(2) {
            assert_eq!(pair[1] - pair[0], level, "{asked:?}");
        }
    });
}
