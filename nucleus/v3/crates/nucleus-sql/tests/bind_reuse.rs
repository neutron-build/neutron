//! I-BIND-REUSE, the binder's half, in double form (card C-2b;
//! docs/C-2-binder.md §2.3's `q4` and `q5`, §5.3's `q2` and `r9`): the
//! recorded path and version, the reuse predicate and the fresh binding.
//! The path is read from the bound statement's recorded one and from the
//! fresh binding's output columns (their relation id and attribute number,
//! §1.1 item 4). The callers' half (EXECUTE, a cached plan), the fresh
//! binding's result-type check and a real REVOKE are C-5's, C-6's and
//! D-11a's (§7): they count toward nothing here.

// Test code: its helpers may unwrap and panic (PLAN-v3 §6.1).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_sql::{Catalog, SchemaId, privileges::check, still_valid};
use support::{
    DEFAULT_PATH, MemCatalog, PG_CATALOG, PS, PUBLIC, R2, S2, bind, binder_input, parts,
    relation_id,
};

/// `PREPARE q AS SELECT * FROM t2`'s statement.
const T2: &str = "SELECT * FROM t2";
/// `PREPARE q AS SELECT * FROM ps.x`'s statement.
const X: &str = "SELECT * FROM ps.x";

/// `t_bind_reuse`: §2.3's `q4` and `q5` pairs and §5.3's `q2` and `r9` pairs.
#[test]
fn t_bind_reuse() {
    let c = MemCatalog::new();
    let public_t2 = relation_id(&c, PUBLIC, "t2");
    let s2_t2 = relation_id(&c, S2, "t2");
    let r2_t2 = relation_id(&c, R2, "t2");
    assert_ne!(public_t2, s2_t2);
    assert_ne!(public_t2, r2_t2);
    let default_path = vec![SchemaId(PG_CATALOG), SchemaId(PUBLIC)];

    // `q4` (§2.3): `PREPARE q4 AS SELECT * FROM t2`, then
    // `SET search_path = s2, public` and `EXECUTE q4` returns `s2.t2`'s row.
    let q4 = bind(&c, "postgres", DEFAULT_PATH, T2).unwrap();
    assert_eq!(q4.effective_path, default_path);
    assert_eq!(
        (q4.outputs[0].relation, q4.outputs[0].attno),
        (Some(public_t2), Some(1)),
        "before: public.t2"
    );
    assert!(
        still_valid(&q4, &binder_input(&c, "postgres", DEFAULT_PATH), &c),
        "under the path it was bound with"
    );
    assert!(
        !still_valid(&q4, &binder_input(&c, "postgres", "s2, public"), &c),
        "not under s2, public"
    );
    let fresh = bind(&c, "postgres", "s2, public", T2).unwrap();
    assert_eq!(
        (fresh.outputs[0].relation, fresh.outputs[0].attno),
        (Some(s2_t2), Some(1)),
        "bound afresh there: s2.t2"
    );
    assert_eq!(
        fresh.effective_path,
        vec![SchemaId(PG_CATALOG), SchemaId(S2), SchemaId(PUBLIC)]
    );

    // `q5` (§2.3): `PREPARE q5 AS SELECT * FROM t2` as `postgres`, then
    // `SET ROLE r2` (which owns schema `r2`) and `EXECUTE q5` returns
    // `r2.t2`'s row: the path depends on the role, through `$user`.
    let q5 = bind(&c, "postgres", DEFAULT_PATH, T2).unwrap();
    assert!(
        !still_valid(&q5, &binder_input(&c, "r2", DEFAULT_PATH), &c),
        "not as r2"
    );
    let fresh = bind(&c, "r2", DEFAULT_PATH, T2).unwrap();
    assert_eq!(
        (fresh.outputs[0].relation, fresh.outputs[0].attno),
        (Some(r2_t2), Some(1)),
        "bound afresh as r2: r2.t2"
    );
    assert_eq!(
        fresh.effective_path,
        vec![SchemaId(PG_CATALOG), SchemaId(R2), SchemaId(PUBLIC)]
    );
    // A role whose effective path is the same leaves it valid: `r1` has no
    // schema of its own, and `public` is usable (§5.3: "a role switch that
    // leaves the effective path as it were binds nothing afresh").
    assert!(
        still_valid(&q5, &binder_input(&c, "postgres", DEFAULT_PATH), &c),
        "as postgres again"
    );
    assert!(
        still_valid(&q5, &binder_input(&c, "r1", DEFAULT_PATH), &c),
        "as r1, whose path is the same"
    );

    // `q2` (§5.3): `PREPARE q2 AS SELECT * FROM ps.x` as `postgres`, then
    // `SET ROLE r1` and `EXECUTE q2` runs: the path is the same, so nothing
    // is bound afresh, and `r1` holds SELECT on `ps.x`, which §5.2 checks.
    let q2 = bind(&c, "postgres", DEFAULT_PATH, X).unwrap();
    assert!(still_valid(&q2, &binder_input(&c, "r1", DEFAULT_PATH), &c));
    assert_eq!(check(&q2.privileges, "r1", &c), Ok(()));

    // `r9` (§5.3): `PREPARE q AS SELECT * FROM ps.x` and `EXECUTE q` as
    // `r9` run; after `REVOKE USAGE ON SCHEMA ps FROM r9`, `EXECUTE q` is
    // 42501 `permission denied for schema ps`, since the statement is bound
    // afresh and the named schema's USAGE is asked again.
    let mut c = c;
    let q = bind(&c, "r9", DEFAULT_PATH, X).unwrap();
    assert_eq!(q.catalog_version, 1);
    assert!(check(&q.privileges, "r9", &c).is_ok());
    assert!(still_valid(&q, &binder_input(&c, "r9", DEFAULT_PATH), &c));
    c.revoke_usage("r9", SchemaId(PS));
    assert_eq!(c.version(), 2, "the REVOKE changes the catalog version");
    assert!(
        !still_valid(&q, &binder_input(&c, "r9", DEFAULT_PATH), &c),
        "after the REVOKE"
    );
    let fresh = bind(&c, "r9", DEFAULT_PATH, X);
    assert_eq!(
        parts(&fresh.unwrap_err()),
        (
            "42501".to_owned(),
            "permission denied for schema ps".to_owned(),
            None,
            None
        )
    );

    // The version test is equality (§5.3 "older"; versions only grow): a
    // catalog of any other version is not the one the statement read.
    let q = bind(&c, "r9", DEFAULT_PATH, T2).unwrap();
    assert!(still_valid(&q, &binder_input(&c, "r9", DEFAULT_PATH), &c));
    let other = c.clone();
    let mut older = other.clone();
    older.set_version(1);
    assert!(!still_valid(
        &q,
        &binder_input(&older, "r9", DEFAULT_PATH),
        &older
    ));
    let mut newer = other;
    newer.set_version(3);
    assert!(!still_valid(
        &q,
        &binder_input(&newer, "r9", DEFAULT_PATH),
        &newer
    ));
}
