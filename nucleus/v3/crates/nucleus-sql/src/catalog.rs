//! The catalog trait the binder reads through, and its records (card C-2a, D-5).
//!
//! Invariant owned: **B1** — the binder reads the catalog only through
//! [`Catalog`], in one snapshot, and writes nothing through it. The fifteen
//! calls are the ones of `docs/C-2-binder.md` §1.2, in its order; there is no
//! sixteenth (card C-2-SPEC-2's ruling E-4; draft 4's four are card C-2h's). B-4a's catalog implements the
//! trait; the tests build it with an in-memory double over PG 17.11's rows.
//!
//! No `nucleus-codec` or `nucleus-catalog` type appears here: a type is its
//! OID and typmod ([`PgType`]), a constant is its type and its text in the
//! type's output form ([`Const`]). Ids are plain integers.

use crate::statement::Expr;

/// A schema's id in the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SchemaId(pub u64);

/// A relation's or a function's id in the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CatalogId(pub u64);

/// A type with its typmod: −1 when the type has none (docs/C-2-binder.md §1.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PgType {
    /// The type's OID.
    pub oid: u32,
    /// The typmod, −1 when none.
    pub typmod: i32,
}

impl PgType {
    /// The type without a typmod.
    pub fn bare(oid: u32) -> Self {
        PgType { oid, typmod: -1 }
    }

    /// A type with a typmod, built from an [`InputError`]-free pair.
    pub fn with_typmod(oid: u32, typmod: i32) -> Self {
        PgType { oid, typmod }
    }
}

/// A column of a relation, as `Catalog::relation` returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// The attribute number, from 1.
    pub attno: u16,
    /// The column's name.
    pub name: String,
    /// The column's type and typmod.
    pub r#type: PgType,
    /// Whether the column has a default (for `DEFAULT` in INSERT and UPDATE).
    pub has_default: bool,
    /// The column's default expression, bound, when it has one (§1.2: "each
    /// column's default expression"; §5.1's defaults of a written row).
    pub default: Option<Expr>,
    /// A stored generated column's expression, bound (§1.2: "each stored
    /// generated column's expression"; §5.1).
    pub generated: Option<Expr>,
}

/// What kind of relation a catalog entry is (docs/C-2-binder.md §1.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationKind {
    /// A table.
    Table,
    /// A view: outside the slice (§4).
    View,
    /// A sequence: outside the slice (§4).
    Sequence,
}

/// A relation, as `Catalog::relation` returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    /// The relation's id.
    pub id: CatalogId,
    /// Table, view or sequence.
    pub kind: RelationKind,
    /// The columns in order.
    pub columns: Vec<Column>,
    /// One set of attribute numbers per unique index and per unique or
    /// primary-key constraint (docs/C-2-binder.md §3.8, ON CONFLICT).
    pub unique_sets: Vec<Vec<u16>>,
    /// Each CHECK constraint's expression, bound, in catalog order (§1.2:
    /// "each CHECK constraint's expression"; §5.1's calls of a written row's
    /// and of a UNION ALL arm's CHECK constraints).
    pub checks: Vec<Expr>,
    /// Each index's access method, btree or hash (§1.2: "each index's access
    /// method, which is btree or hash (§8 O-9)").
    pub index_methods: Vec<AccessMethod>,
}

/// The access method of an index (§1.2, §8 O-9): btree or hash alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AccessMethod {
    /// A btree index.
    Btree,
    /// A hash index.
    Hash,
}

/// A type's row in the catalog: OID, array OID, category letter and preferred
/// flag, and the type's input, output, equality and default hash functions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeRow {
    /// The type's OID.
    pub oid: u32,
    /// The OID of its array type, 0 when it has none.
    pub array_oid: u32,
    /// The type's category, as `pg_type.typcategory` gives it.
    pub category: char,
    /// Whether the type is preferred in its category.
    pub preferred: bool,
    /// The type's input function (`pg_type.typinput`), by id and name, when
    /// the catalog has it (§1.2).
    pub input: Option<FuncRef>,
    /// The type's output function (`pg_type.typoutput`), by id and name, when
    /// the catalog has it (§1.2).
    pub output: Option<FuncRef>,
    /// The type's equality function, by id and name: "the equality member of
    /// the type's default btree operator class, a class of a type it is
    /// binary-coercible to serving (`GetDefaultOpClass`), else that of its
    /// default hash class" (§1.2); none when the type has none.
    pub equality: Option<FuncRef>,
    /// The type's default hash function, by id and name: "support function 1
    /// of its default hash operator class" (§1.2); none when the type has none.
    pub hash: Option<FuncRef>,
}

/// A function's candidate row, as `Catalog::functions` returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionRow {
    /// The function's id.
    pub id: CatalogId,
    /// The function's name.
    pub name: String,
    /// The argument types in order; `"any"` is OID 2276.
    pub args: Vec<u32>,
    /// The result type.
    pub result: u32,
    /// Whether the function is an aggregate.
    pub aggregate: bool,
    /// Whether a parameter is polymorphic (`anyelement`, `anyarray`, ...).
    /// Such a row is not collected (docs/C-2-binder.md §3.5).
    pub polymorphic: bool,
    /// The type of the VARIADIC parameter, when there is one.
    pub variadic: Option<u32>,
    /// Whether a parameter has a default.
    pub has_defaults: bool,
}

/// A function's id and the name a 42501 names it by (card C-2a's record table).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FuncRef {
    /// The function's id.
    pub id: CatalogId,
    /// The function's name.
    pub name: String,
}

/// An operator's candidate row, as `Catalog::operators` returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorRow {
    /// The operator's id.
    pub id: CatalogId,
    /// The operator's name, as PG17's `pg_operator` has it: the statement's
    /// own text, as the binder's `binary_name` gives it (LIKE is `~~`, card
    /// C-2h, D-4, as `!=` is `<>`).
    pub name: String,
    /// The left argument's type; `None` for a prefix operator.
    pub left: Option<u32>,
    /// The right argument's type.
    pub right: u32,
    /// The result type.
    pub result: u32,
    /// The function that implements the operator.
    pub function: FuncRef,
    /// The implementing function of its negator or none (`pg_operator.oprnegate`;
    /// docs/C-2-binder.md §1.2, §5.1).
    pub negator: Option<FuncRef>,
}

/// A btree or hash operator family that touches a type, as
/// `Catalog::type_families` returns it (docs/C-2-binder.md §1.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FamilyRow {
    /// The family's id (`pg_opfamily`).
    pub id: CatalogId,
    /// Its access method, btree or hash.
    pub method: AccessMethod,
    /// Its classes' input types (`pg_opclass`): "the type itself, or the input
    /// type of its own default classes: text for varchar, anyarray for an
    /// array type" (§5.1's step 2; card C-2h, D-10, the narrow reading).
    pub class_inputs: Vec<u32>,
}

/// A member operator of a family for a pair of input types, as
/// `Catalog::family_operators` returns it (docs/C-2-binder.md §1.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FamilyOperator {
    /// The member's strategy (`pg_amop.amopstrategy`).
    pub strategy: u8,
    /// The operator's id.
    pub operator: CatalogId,
    /// The operator's implementing function.
    pub function: FuncRef,
    /// The implementing function of its negator, or none (`pg_operator.oprnegate`).
    pub negator: Option<FuncRef>,
}

/// A support procedure of a family for a pair of input types, as
/// `Catalog::family_procs` returns it (docs/C-2-binder.md §1.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FamilyProc {
    /// The procedure's number (`pg_amproc.amprocnum`).
    pub number: u8,
    /// The function.
    pub function: FuncRef,
}

/// Where a `pg_cast` row allows the cast (docs/C-2-binder.md §3.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastContext {
    /// `i`: in every context.
    Implicit,
    /// `a`: in assignment and explicit contexts.
    Assignment,
    /// `e`: only in an explicit cast.
    Explicit,
}

/// A `pg_cast` row, as `Catalog::cast` returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CastRow {
    /// The contexts the cast is allowed in.
    pub context: CastContext,
    /// Whether the cast is binary-coercible (`b`).
    pub binary: bool,
    /// The cast's function, when the row has one.
    pub function: Option<FuncRef>,
}

/// A constant: its type and its text in the type's output form, or `None`
/// for NULL (card C-2a, D-5, T-9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Const {
    /// The constant's type and typmod.
    pub r#type: PgType,
    /// The constant's text, `None` for NULL.
    pub text: Option<String>,
}

/// An input function's error, through `Catalog::input` (docs/C-2-binder.md §3.3).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct InputError {
    /// The error's SQLSTATE.
    pub code: String,
    /// The message.
    pub message: String,
    /// The DETAIL, when the error has one.
    pub detail: Option<String>,
}

/// The object a privilege is held on (docs/C-2-binder.md §1.2, §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Object {
    /// A relation.
    Relation(CatalogId),
    /// A function.
    Function(CatalogId),
}

/// A privilege (docs/C-2-binder.md §5.2). Its `Display` is the upper-case word.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Privilege {
    /// SELECT.
    Select,
    /// INSERT.
    Insert,
    /// UPDATE.
    Update,
    /// DELETE.
    Delete,
    /// EXECUTE.
    Execute,
}

impl std::fmt::Display for Privilege {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let word = match self {
            Privilege::Select => "SELECT",
            Privilege::Insert => "INSERT",
            Privilege::Update => "UPDATE",
            Privilege::Delete => "DELETE",
            Privilege::Execute => "EXECUTE",
        };
        f.write_str(word)
    }
}

/// The catalog as the binder reads it: the fifteen calls of
/// `docs/C-2-binder.md` §1.2, in its order, each answered in the snapshot
/// the caller gave.
pub trait Catalog {
    /// The schema's id, or `None`.
    fn namespace(&self, name: &str) -> Option<SchemaId>;
    /// The relation `name` of `schema`: nothing, or its kind, id, columns in
    /// order (name, type, typmod, attribute number, default) and the column
    /// set of each unique index and each unique or primary-key constraint;
    /// and, bound as §5.1 needs them, each CHECK constraint's expression,
    /// each column's default expression and each stored generated column's
    /// expression, and each index's access method, which is btree or hash
    /// (§1.2, §8 O-9).
    fn relation(&self, schema: SchemaId, name: &str) -> Option<Relation>;
    /// The type `name` of `schema`, or `None`.
    fn type_named(&self, schema: SchemaId, name: &str) -> Option<TypeRow>;
    /// The type of OID `oid`, or `None`: §3.1's row for the type, whose row
    /// gives the type's input and output functions and its equality function
    /// and its default hash function, each by id and name (§1.2).
    fn type_of(&self, oid: u32) -> Option<TypeRow>;
    /// The candidates for a function of that name: id, argument types,
    /// result type, whether it is an aggregate, and whether a parameter is
    /// polymorphic, variadic or has a default.
    fn functions(&self, schema: SchemaId, name: &str) -> Vec<FunctionRow>;
    /// The candidates for an operator of that name and arity: id, argument
    /// types, result type, implementing function and the implementing
    /// function of its negator, or none (docs/C-2-binder.md §1.2, §5.1).
    fn operators(&self, schema: SchemaId, name: &str, arity: u8) -> Vec<OperatorRow>;
    /// The btree and hash operator families that touch the type: "each
    /// family with an operator class whose input type is the type or the
    /// input type of the type's own default classes, or with a member
    /// operator or support procedure over the type; for each, its id, its
    /// access method and its classes' input types (`pg_opclass`, `pg_amop`,
    /// `pg_amproc`)" (§1.2). Btree before hash.
    fn type_families(&self, r#type: u32) -> Vec<FamilyRow>;
    /// The family's members for that pair of input types: "strategy,
    /// operator id, implementing function and its negator's implementing
    /// function or none (`pg_amop`, `pg_operator`)" (§1.2), by strategy.
    fn family_operators(&self, family: CatalogId, left: u32, right: u32) -> Vec<FamilyOperator>;
    /// The family's support procedures for that pair of input types:
    /// "number and function (`pg_amproc`)" (§1.2), by number.
    fn family_procs(&self, family: CatalogId, left: u32, right: u32) -> Vec<FamilyProc>;
    /// For a function whose language is SQL, "the calls its body makes,
    /// bound: each function or operator called with its argument types
    /// (`pg_proc.prolang`, `prosqlbody` or `prosrc`); none for another
    /// language" (§1.2): each as the bound node that makes it, parent
    /// before children.
    fn function_body(&self, function: CatalogId) -> Vec<Expr>;
    /// The `pg_cast` row for the pair (context, method, function), or `None` (§3.4).
    fn cast(&self, source: u32, target: u32) -> Option<CastRow>;
    /// The type's input function applied to `text` with `typmod`, which the
    /// binder makes −1 for every type but interval (§3.3): a constant of
    /// that type and typmod, or that function's error.
    fn input(&self, r#type: PgType, text: &str) -> Result<Const, InputError>;
    /// Whether `role` holds `privilege` on `object`, or on each of `columns`
    /// when the slice is not empty. A primitive: §5.2's pass rule is not here.
    fn privilege(&self, role: &str, object: Object, privilege: Privilege, columns: &[u16]) -> bool;
    /// Whether `role` holds USAGE on the schema.
    fn usage(&self, role: &str, schema: SchemaId) -> bool;
    /// The catalog version.
    fn version(&self) -> u64;
}
