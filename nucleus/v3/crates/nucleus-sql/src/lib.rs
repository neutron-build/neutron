//! The parse step and the binder of Nucleus v3 (PLAN-v3 §3.1, §3.6; card C-2a).
//!
//! This crate is the language layer's first half: [`parse`] turns a query
//! string into the pinned `sqlparser` trees under the limits of
//! `docs/C-2-binder.md` §1.3, and `bind` turns one statement into a
//! [`BoundStatement`]: plain data that names and types every node, resolved
//! through the [`Catalog`] trait. Normative design: `docs/C-2-binder.md`,
//! §1 to §4 (names and scopes, the type set, coercion and resolution, the
//! slice surface), and §5 (the privilege record and its check, card C-2b:
//! [`privileges`], with **P1** to **P4** in its module doc, and the reuse
//! predicate [`reuse`]). The RLS rewrite is D-11's; the IR that C-3 builds
//! from a bound statement is not here.
//!
//! # The contract
//!
//! - **B1** — the binder reads the catalog only through [`Catalog`], in one
//!   snapshot. The fifteen calls are the doc's §1.2, and there is no other.
//! - **B2** — binding reads no row and writes nothing (§1.1). A NOTICE or
//!   WARNING is returned on the bound statement, never printed.
//! - **B3** — every node of a bound statement has a type OID and a typmod,
//!   −1 when none, and every coercion is a cast node (§1.1, §3.3, §3.4).
//!   The one exception is the doc's own: an unknown argument of a `"any"`
//!   parameter stays unknown (§3.5).
//! - **B4** — a form outside §4 is refused with 0A000, and none is accepted
//!   and ignored (§4; PLAN rev 2 Appendix A.0).
//! - **B5** — every error is the doc's text for its pair (§1.3 to §4).
//! - **B6** — the parse step never hands the binder a statement past §1.3's
//!   limits, and every walk follows a chain by iteration.
//! - **B7** — a message never formats a parse-tree value: the pin's
//!   `Display` recurses without a guard in this feature set, and a message
//!   comes from the bound statement's data or the binder's own tables.
//! - **P1** — the privilege record is built from the bound statement and the
//!   catalog's rows, for no role (§5.1). **P2** — its check reads the role it is given and
//!   nothing else (§5.2). **P3** — a privilege passes by §5.2's rule and by
//!   nothing else. **P4** — binding consults privileges for schema USAGE
//!   only (§5.3). Each is stated in full in `privileges`' module doc.
//!
//! # What the caller gives
//!
//! A thread with at least [`parse::MIN_STACK`] of stack free, 3 MiB in a release
//! build and 16 MiB in a debug build (§1.3 "The stack"; card C-2r, D-7), for the
//! parse step, for binding, and for dropping what they return.
#![forbid(unsafe_code)]

pub mod catalog;
pub mod error;
pub mod parse;
pub mod types;

mod statement;
mod surface;

pub mod bind;

pub mod reuse;

/// From a bound statement's expressions to the programs of `nucleus-exec` (card C-4-0f).
pub mod lower;

/// The physical plan of a bound statement and its run (card C-3-0).
pub mod plan;

/// The privilege record and its check (card C-2b; docs/C-2-binder.md §5).
/// The module's name is `priv`, a keyword of the language, so its file is
/// `priv.rs`, and it is reached as [`privileges`] or by its raw identifier.
pub mod r#priv;

pub use r#priv as privileges;
pub use r#priv::{PrivRecord, RelationPrivs};
pub use reuse::still_valid;

pub use bind::{BindInput, effective_path};
pub use catalog::{
    AccessMethod, CastContext, CastRow, Catalog, CatalogId, Column, Const, FamilyOperator,
    FamilyProc, FamilyRow, FuncRef, FunctionRow, InputError, Object, OperatorRow, PgType,
    Privilege, Relation, RelationKind, SchemaId, TypeRow,
};
pub use error::{BindError, ErrorParts, Notice, Severity};
pub use parse::{Parsed, PgDialect, parse};
pub use statement::{
    BoundQuery, BoundSelect, BoundStatement, CastMethod, Clause, Expr, GroupKey, Head, JoinKind,
    LockMode, OrderKey, OutputColumn, Rte, RteKind, SelectItem, SetExpr, StatementKind,
    UsingColumn, UsingCopy,
};
