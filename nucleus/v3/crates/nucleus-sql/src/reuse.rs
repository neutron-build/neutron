//! Reuse: whether a bound statement may run as it was bound (card C-2b;
//! docs/C-2-binder.md §2.3, §5.3; invariant I-BIND-REUSE's binder half).
//!
//! Invariant owned: **a bound statement is reused only under the effective
//! path it was bound with, and with a catalog of the version it read.** The
//! effective path depends on the role, through `$user` and USAGE (§2.3),
//! and a GRANT or REVOKE changes the catalog version (§5.3). A changed path
//! or a different version means "bind it afresh before it runs", as PG17
//! re-analyses, where a named schema's USAGE is asked again. The version
//! test is equality: versions only grow, and the doc's word is "older".
//!
//! [`self::still_valid`] is a predicate the callers apply, and nothing more. When
//! they apply it is theirs: C-5 at every EXECUTE and C-6 at every reuse of a
//! cached plan, each before the statement's first row. The fresh binding's
//! result-type check (follow-up C-2-SPEC-F1) and the role rule of D-11b are
//! theirs too.

use crate::bind::BindInput;
use crate::catalog::Catalog;
use crate::statement::BoundStatement;

/// Whether a bound statement may still run as it was bound, for the session
/// input `input` and the catalog `catalog` as they are now (§2.3, §5.3):
/// true iff the effective path that [`crate::bind::effective_path`]
/// computes for `input` equals the path the statement recorded, and
/// `catalog`'s version equals the one the statement recorded. False means
/// "bind it afresh before it runs".
///
/// `input` gives the role and the `search_path` setting the path is computed
/// from, through `input`'s catalog; `catalog` is the catalog the version is
/// read from. A caller passes the one snapshot it holds as both. The
/// statement's recorded path and version are what binding wrote
/// (§1.1 item 6); nothing here binds or checks a privilege.
pub fn still_valid(
    statement: &BoundStatement,
    input: &BindInput<'_>,
    catalog: &dyn Catalog,
) -> bool {
    crate::bind::effective_path(input) == statement.effective_path
        && catalog.version() == statement.catalog_version
}
