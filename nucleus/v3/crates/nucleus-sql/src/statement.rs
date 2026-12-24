//! The bound statement: plain data (card C-2a, D-6; docs/C-2-binder.md §1.1).
//!
//! Invariant owned: **the shape of a bound statement**. It holds what §1.1
//! lists and every fact §5.1 will name, as fields: for each column
//! reference its range-table entry, attribute number and clause; for each
//! operator call its implementing function, by id and name, and the
//! implementing function of its negator when it has one (card C-2h, D-3);
//! for each set operation step the common type of each output column after
//! it (card C-2h, D-3); for each cast
//! its function when the `pg_cast` row has one; each range-table relation's
//! catalog name and its columns' attribute numbers; each join's kind, USING
//! columns and both inputs; INSERT's target columns and UPDATE's SET
//! columns; the locking clauses with their modes and relations; ON
//! CONFLICT's parts and `excluded`; AND and OR as n-ary nodes (§1.3); and
//! each length coercion as its node, or in the array-to-array cast it is a part
//! of (card C-2u, rework R4), with its function, target typmod and
//! explicit flag (§3.4); and each USING or NATURAL join's comparison, `l = r`
//! for each common column, an operator call recorded with its implementing
//! function (§2.4, §5.1); and each reference to a join's merged column, a column
//! reference of the join's entry by the entry's own column (§1.1, §1.3; card C-2k).
//! It holds no parse-tree value, so C-2b and C-3 read
//! it without the pin's AST (B7). It holds the privilege record of §5.1
//! (card C-2b and C-2h: a function of the statement and the catalog's rows,
//! made once at the end of
//! binding), the effective path it was bound with and the catalog version it
//! read (§1.1 item 6), and no verdict of any role.
//!
//! Invariant owned too: **B3** — every [`Expr`] carries a type OID and a
//! typmod, −1 when none, and every coercion is a cast node. And **B6** for
//! the walks this crate makes of a bound statement: dropping one follows a
//! chain by iteration ([`Expr`]'s `Drop`), and so do the visitor and the
//! equality the binder uses for GROUP BY and DISTINCT. And **a group key
//! that is a select item's expression is a reference to that item**
//! ([`GroupKey`]), never a copy of its node (§2.6), so that a tower of
//! nested grouped queries binds to nodes linear in its depth and every walk
//! over it is too (card C-2l). And so is an ORDER BY key that is a select
//! item's expression ([`OrderKey`]; card C-2m), and a later use of the
//! operand of a BETWEEN, of an IN list or of a simple CASE
//! ([`Head::Operand`]; card C-2m).

use std::collections::BTreeMap;
use std::sync::OnceLock;

use crate::catalog::{CatalogId, PgType, RelationKind, SchemaId};
use crate::error::Notice;
use crate::privileges::PrivRecord;

/// The clause of the statement a node was bound in: §5.1's list of where a
/// column is read, and the places an aggregate is forbidden (§2.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Clause {
    /// A select list.
    SelectList,
    /// A WHERE clause.
    Where,
    /// A JOIN's ON condition.
    JoinOn,
    /// A GROUP BY clause.
    GroupBy,
    /// A HAVING clause.
    Having,
    /// An ORDER BY item that is an expression over the input.
    OrderBy,
    /// A LIMIT or FETCH count.
    Limit,
    /// An OFFSET count (card C-2f, D-10: an aggregate names OFFSET its own).
    Offset,
    /// A RETURNING list.
    Returning,
    /// A VALUES row.
    Values,
    /// The right side of an UPDATE's SET.
    Set,
    /// ON CONFLICT's target columns.
    ConflictTarget,
    /// The right side of ON CONFLICT DO UPDATE's SET.
    ConflictSet,
    /// ON CONFLICT DO UPDATE's WHERE.
    ConflictWhere,
}

/// The kind of a bound statement (docs/C-2-binder.md §1.1, §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StatementKind {
    /// A SELECT, VALUES or set operation.
    Select,
    /// An INSERT.
    Insert,
    /// An UPDATE.
    Update,
    /// A DELETE.
    Delete,
}

/// An output column (§1.1 item 4): its name (§2.5), type and typmod, and,
/// for a plain column reference, its relation's id and attribute number
/// (RowDescription's table OID and column number; `None` otherwise).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputColumn {
    /// The column's name.
    pub name: String,
    /// The column's type and typmod.
    pub r#type: PgType,
    /// The relation's id, for a plain column reference.
    pub relation: Option<CatalogId>,
    /// The attribute number, for a plain column reference.
    pub attno: Option<u16>,
}

/// A column of a range-table entry: its name, where it lives and its type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RteColumn {
    /// The column's name.
    pub name: String,
    /// The attribute number: the relation's for a relation, the output's
    /// position for a subquery or VALUES list, and for a join the number the
    /// column has in `source`. A join's merged column has the number of the
    /// copy it reads, or 0 for a COALESCE of both (§2.4).
    pub attno: u16,
    /// The column's type and typmod. A merged column's is the common type
    /// and typmod.
    pub r#type: PgType,
    /// For a join's column, the input that holds it: the copy a merged column
    /// reads, or `None` for a COALESCE of both.
    pub source: Option<usize>,
}

/// One input's copy of a USING or NATURAL join's common column (§2.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UsingCopy {
    /// A column of the range-table entry `rte`, attribute `attno`.
    Column {
        /// The entry.
        rte: usize,
        /// The attribute number.
        attno: u16,
    },
    /// The input's own merged column of that name: the input is a join, and
    /// this copy is what an enclosing join's comparison reads (§2.4, §5.1).
    /// That join's `using` list names the column again.
    Merged {
        /// The input's range-table entry: a join.
        join: usize,
    },
}

/// A column of a USING or NATURAL join: its name and each input's copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsingColumn {
    /// The column's name.
    pub name: String,
    /// The left input's copy.
    pub left: UsingCopy,
    /// The right input's copy.
    pub right: UsingCopy,
}

/// The kind of a join (docs/C-2-binder.md §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinKind {
    /// INNER or a plain JOIN.
    Inner,
    /// LEFT [OUTER].
    Left,
    /// RIGHT [OUTER].
    Right,
    /// FULL OUTER.
    Full,
    /// CROSS.
    Cross,
}

/// What a range-table entry is (§1.1 item 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RteKind {
    /// A catalog relation.
    Relation {
        /// The relation's id.
        id: CatalogId,
        /// Table, view or sequence. A view or sequence never reaches a
        /// bound statement (§4).
        kind: RelationKind,
        /// The schema's name, as looked up.
        schema: String,
        /// The relation's name, as looked up.
        name: String,
    },
    /// A subquery in FROM; its columns are the subquery's outputs. It keeps
    /// the subquery as bound, as PG17's entry keeps its query: the row locks
    /// on its relations are that query's `locks`, its own clauses' and those
    /// a clause of the level above pushed down into it (§4).
    Subquery {
        /// The subquery as bound.
        query: Box<BoundQuery>,
    },
    /// A VALUES list; its columns are the list's.
    Values,
    /// A join of two inputs. A USING or NATURAL join's common columns come
    /// first, once: each is the merged column of §2.4, of the common type and
    /// typmod, and the bound expressions read the copy the join kind gives
    /// (`Join::using` holds the comparisons).
    Join {
        /// The join's kind.
        kind: JoinKind,
        /// The left input's entry.
        left: usize,
        /// The right input's entry.
        right: usize,
        /// The USING or NATURAL join's common columns.
        using: Vec<UsingColumn>,
    },
    /// `excluded` in ON CONFLICT DO UPDATE (§3.8): the proposed row.
    Excluded {
        /// The target's entry.
        target: usize,
    },
}

/// One entry of the range table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rte {
    /// What the entry is.
    pub kind: RteKind,
    /// The name it is referenced by: its alias, else its relation's name;
    /// `None` for an unaliased subquery or a join.
    pub exposed: Option<String>,
    /// The columns it exposes, in order.
    pub columns: Vec<RteColumn>,
    /// The query level it belongs to.
    pub level: usize,
    /// How it was written, for the comparison of two subqueries alone.
    pub(crate) written: Written,
}

/// What PG17's range-table entry or its query holds of how a FROM item was written and
/// no other field here tells: two subqueries that differ in it are two expressions
/// ([`Expr::same_as`]; card C-2s, D-9). But for the derived `==`, nothing else reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Written {
    /// A relation's alias was written: `u u` is not `u`.
    pub(crate) aliased: bool,
    /// The join was written NATURAL and not with USING.
    pub(crate) natural: bool,
    /// The row lock its query holds on it, a FROM subquery's own included.
    pub(crate) lock: Option<LockMark>,
}

/// The one lock a query holds on an entry of its FROM clause, as PG17's
/// `applyLockingClause` keeps it: the strongest of those the clauses ask for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LockMark {
    /// The strongest mode.
    pub(crate) mode: LockMode,
    /// `NOWAIT` before `SKIP LOCKED` before none.
    pub(crate) nonblock: Option<NonBlock>,
    /// Every clause that asked for it was pushed down from a level above.
    pub(crate) pushed: bool,
    /// Its place among the statement's locks, by the first clause that asked for it.
    pub(crate) place: usize,
}

/// The context a cast was made in (docs/C-2-binder.md §3.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CoercionContext {
    /// §3.5's arguments and §3.6's common types.
    Implicit,
    /// §3.7 and §3.8.
    Assignment,
    /// `CAST`, `::`, typed literals and function-style casts.
    Explicit,
}

/// How a cast reaches its type (§3.4).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CastMethod {
    /// The `pg_cast` row's function.
    Function,
    /// A binary-coercible row: a relabel.
    Binary,
    /// A relabel of a value to another typmod of the same type: the value as
    /// it is. No `pg_cast` row and no function. A USING or NATURAL join's
    /// copy of the common type with another typmod is relabelled to −1 this
    /// way (§2.4); it is no length coercion (§3.4).
    Relabel,
    /// An I/O conversion: a text output read back as the target.
    Io,
    /// An array to an array: each element by the inner method.
    ArrayElement(Box<CastMethod>),
}

/// A call of a function: the function, and for an aggregate its level.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FuncHead {
    /// The function, by id and name.
    pub function: crate::catalog::FuncRef,
    /// Whether the function is an aggregate (§2.6).
    pub aggregate: bool,
    /// `DISTINCT` inside the aggregate (§4).
    pub distinct: bool,
    /// `f(*)`: the call was written with a star and has no arguments.
    pub star: bool,
    /// The query level an aggregate belongs to (§2.6).
    pub level: usize,
}

/// A call of an operator (docs/C-2-binder.md §3.5).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OpHead {
    /// The operator's name, as PG17's `pg_operator` has it: the statement's
    /// own text, as `binary_name` gives it (LIKE is `~~`, card C-2h, D-4, as
    /// `!=` is `<>`).
    pub operator: String,
    /// The operator's id in the catalog.
    pub id: CatalogId,
    /// The function that implements it, by id and name.
    pub function: crate::catalog::FuncRef,
    /// The implementing function of the negator operator, when it has one
    /// (§1.2's operators row; §5.1's step 4).
    pub negator: Option<crate::catalog::FuncRef>,
}

/// The length coercion of the elements inside an array-to-array cast ([`CastHead::length`]).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ElementLength {
    /// The function of the element type's same-type `pg_cast` row, by id and name.
    pub function: crate::catalog::FuncRef,
    /// Whether the context is explicit, when the function takes a third argument.
    pub explicit: bool,
}

/// A cast node (§3.4). The node's type is the target.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CastHead {
    /// How the cast reaches its type.
    pub method: CastMethod,
    /// The cast's function, when the row has one; of an array-to-array cast,
    /// the element cast's (§5.1: a cast's function included; card C-2d).
    pub function: Option<crate::catalog::FuncRef>,
    /// Of an array-to-array cast to a target with a typmod (the node's type's): the length
    /// coercion that follows the element's cast. PG17 has one node for both, an
    /// `ArrayCoerceExpr` whose element expression holds the two calls (card C-2u, rework
    /// R4). `None` for every other cast, whose length coercion is a node over it.
    pub length: Option<ElementLength>,
    /// The context the cast was made in.
    pub context: CoercionContext,
}

/// An `IS` test of one operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IsTest {
    /// `IS NULL`.
    Null,
    /// `IS NOT NULL`.
    NotNull,
    /// `IS TRUE`.
    True,
    /// `IS NOT TRUE`.
    NotTrue,
    /// `IS FALSE`.
    False,
    /// `IS NOT FALSE`.
    NotFalse,
}

/// `ANY`/`SOME` or `ALL` before a subquery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Quantifier {
    /// `ANY` or `SOME`.
    Any,
    /// `ALL`.
    All,
}

/// Everything a bound expression node is but its children and its type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Head {
    /// A column reference: its range-table entry, attribute number and clause.
    /// Of a join's entry it is a reference to the join's merged column (§1.1,
    /// §1.3): `attno` and `name` are the entry's own column's, as `RteColumn` lists
    /// it (card C-2k, D-1).
    Column {
        /// The range-table entry.
        rte: usize,
        /// The attribute number.
        attno: u16,
        /// The column's name.
        name: String,
        /// The clause it was bound in.
        clause: Clause,
    },
    /// A constant: its text in the type's output form, `None` for NULL.
    Const {
        /// The text, `None` for NULL.
        text: Option<String>,
    },
    /// A parameter `$index`.
    Param {
        /// The parameter's number, from 1.
        index: usize,
    },
    /// The operand again: a use after the first of the operand of a BETWEEN, of an IN
    /// list or of a simple CASE (§4), which is bound once and held once, by its first use
    /// (card C-2m, D-3). It is a leaf, of the type of the operand as bound, below the
    /// coercion this use takes. An operand of a BETWEEN or an IN list that is itself a
    /// leaf (a constant, a parameter, a column reference) is copied instead, one node for
    /// one node; every use of a CASE's is this (card C-2u, D-5).
    ///
    /// It reads the operand as bound that the first use holds, found from the nearest
    /// `Case` with an operand, `And` or `Or` above it. Of a `Case` that is its first
    /// argument. Of an `And` or `Or` it is the left operand of its first comparison: down
    /// the first arguments, through the `And`s and `Or`s two comparisons of a list are
    /// joined by, to the first node that is neither, whose first argument it is. From
    /// there down through the coercion nodes above the operand as bound, to the first node
    /// whose type is this node's.
    ///
    /// How often the operand is evaluated is the construct's (PG 17.11, with a volatile
    /// operand). The operand of a simple CASE is evaluated once, and each `Operand` reads
    /// that value. Under a BETWEEN's or an IN list's `And` or `Or` each `Operand` that is
    /// reached evaluates the operand again, as 17.11's copies do: a BETWEEN twice, an IN
    /// list once for its constants together and once for each other element reached.
    Operand,
    /// `DEFAULT`, in a VALUES row or an UPDATE's SET: the target column's default.
    Default,
    /// A function call. Arguments: the call's.
    Func(FuncHead),
    /// An operator call. Arguments: the operand (prefix) or the two operands.
    Op(OpHead),
    /// The AND of its arguments (§1.3: n-ary).
    And,
    /// The OR of its arguments (§1.3: n-ary).
    Or,
    /// The NOT of its argument.
    Not,
    /// An `IS` test of its argument.
    Is(IsTest),
    /// `IS [NOT] DISTINCT FROM` of its two arguments, through their type's
    /// equality operator's function.
    IsDistinctFrom {
        /// The equality operator, by id and name.
        operator: OpHead,
    },
    /// A cast of its argument; the node's type is the target.
    Cast(CastHead),
    /// A length coercion of its argument (§3.4): the target type's
    /// same-type `pg_cast` row's function, applied to the value, the target
    /// typmod (the node's type's) and, when the function takes a third,
    /// `explicit`. Never evaluated at binding. Of an array type the row is
    /// the element type's and the function is applied to each element of the
    /// argument (card C-2e, follow-up C-2d-F1).
    LengthCoercion {
        /// The function, by id and name.
        function: crate::catalog::FuncRef,
        /// Whether the context is explicit.
        explicit: bool,
    },
    /// CASE. Arguments: the operand when `has_operand`, then each WHEN's
    /// condition and result, then the ELSE result, NULL where none was written.
    Case {
        /// Whether an operand was written.
        has_operand: bool,
        /// How many WHEN clauses there are.
        whens: usize,
    },
    /// COALESCE of its arguments.
    Coalesce,
    /// GREATEST of its arguments.
    Greatest,
    /// LEAST of its arguments.
    Least,
    /// NULLIF of its two arguments, through the `=` operator's function; the
    /// node's type is the operator's left input type (§3.6).
    Nullif {
        /// The `=` operator's implementing function.
        function: crate::catalog::FuncRef,
    },
    /// `expr op ANY|ALL (array or subquery)`. Arguments: the expression and,
    /// for an array operand, the array. Subqueries: one for a subquery.
    Quantified {
        /// `ANY`/`SOME` or `ALL`.
        quantifier: Quantifier,
        /// The comparison operator.
        op: OpHead,
    },
    /// `EXISTS`. Subqueries: one.
    Exists,
    /// A scalar subquery. Subqueries: one.
    ScalarSubquery,
    /// An array constructor; the node's type is the array type. A constructor's
    /// carries the typmod its elements share when they all do (PG17
    /// `exprTypmod`); no array is made of one element by `x::T[]`, which is
    /// an I/O cast node (card C-2f, follow-up C-2e-F4).
    Array,
}

/// A subquery inside an expression: its outputs and its bound query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subquery {
    /// The subquery's output columns.
    pub outputs: Vec<OutputColumn>,
    /// The subquery.
    pub query: Box<BoundQuery>,
}

/// A bound expression node (B3): its type, the innermost query level of the
/// column references below it (the maximum when there are none), its head
/// and its children.
///
/// It is compared, copied and dropped by iteration over its operator chains.
/// `Debug` is derived and takes one call an operator: a caller must not print a
/// statement that comes from outside, whose chain may overflow the stack (card
/// C-2r, Limit 7).
#[derive(Debug, Eq)]
pub struct Expr {
    /// The node's type and typmod.
    pub ty: PgType,
    /// The innermost level among the levels of the column references below
    /// this node; [`Expr::NO_LEVEL`] when there are none.
    pub var_level: usize,
    /// What the node is.
    pub head: Head,
    /// Its expression children, in order.
    pub args: Vec<Expr>,
    /// Its subqueries, in order.
    pub subqueries: Vec<Subquery>,
    /// How many ANDs and ORs stand one in the first argument of the other from this node
    /// down, 0 for every other node: the comparisons of an IN list are joined so, two at a
    /// time, and two lists of different length are told apart here (card C-2u, D-9).
    joined: u32,
    /// Whether the node is what a USING or NATURAL join's merged column reads, put in where
    /// the column was named: to PG17 that is a variable of the join, no expression that was
    /// written, until the grouping check flattens it (card C-2u, D-1).
    merged: bool,
    /// Whether the node is an INSERT source's coercion to its column, put on a NULL of the
    /// source (card C-2i, D-1): PG17 holds it over the source's output column, where it
    /// does not fold (card C-2u, rework R2).
    of_source: bool,
}

impl Expr {
    /// The `var_level` of a node with no column reference below it.
    pub const NO_LEVEL: usize = usize::MAX;

    /// A leaf node of a known type.
    pub(crate) fn leaf(ty: PgType, head: Head) -> Expr {
        Expr {
            ty,
            var_level: Expr::NO_LEVEL,
            head,
            args: Vec::new(),
            subqueries: Vec::new(),
            joined: 0,
            merged: false,
            of_source: false,
        }
    }

    /// Take the node apart. `Expr` implements `Drop` (its walk is iterative),
    /// so its fields cannot be moved out of it one by one.
    pub(crate) fn into_parts(mut self) -> (PgType, usize, Head, Vec<Expr>, Vec<Subquery>) {
        let args = std::mem::take(&mut self.args);
        let subqueries = std::mem::take(&mut self.subqueries);
        let head = std::mem::replace(&mut self.head, Head::Or);
        (self.ty, self.var_level, head, args, subqueries)
    }

    /// A typed NULL: the placeholder a node leaves behind while it is moved.
    pub(crate) fn placeholder() -> Expr {
        Expr::leaf(crate::types::unknown(), Head::Const { text: None })
    }

    /// Whether the node is a length coercion, or a cast that changes the type alone, to a
    /// type that is no array: over a NULL constant PG17's planner folds each to a NULL
    /// constant, the coercion's strict function not checked (card C-2u, rework R2). An
    /// array's coercion is a node for its elements, which is not folded, and an INSERT
    /// source's is over a column.
    pub(crate) fn length_or_type_alone(&self) -> bool {
        let kind = match &self.head {
            Head::LengthCoercion { .. } => true,
            Head::Cast(cast) => cast.method == CastMethod::Binary,
            _ => false,
        };
        kind && !self.of_source && crate::types::array_element(self.ty.oid).is_none()
    }

    /// Whether the expression is a NULL constant, alone or under a run of nodes of
    /// [`Expr::length_or_type_alone`]. By iteration (B6).
    pub(crate) fn folds_to_null(&self) -> bool {
        let mut node = self;
        while node.length_or_type_alone()
            && let [arg] = node.args.as_slice()
        {
            node = arg;
        }
        matches!(node.head, Head::Const { text: None })
    }

    /// A column reference of the given level.
    pub(crate) fn column(
        ty: PgType,
        rte: usize,
        attno: u16,
        name: String,
        clause: Clause,
        level: usize,
    ) -> Expr {
        Expr {
            ty,
            var_level: level,
            head: Head::Column {
                rte,
                attno,
                name,
                clause,
            },
            args: Vec::new(),
            subqueries: Vec::new(),
            joined: 0,
            merged: false,
            of_source: false,
        }
    }

    /// A node with children. Its `var_level` is the innermost level of theirs.
    pub(crate) fn node(ty: PgType, head: Head, args: Vec<Expr>, subqueries: Vec<Subquery>) -> Expr {
        let mut var_level = Expr::NO_LEVEL;
        for arg in &args {
            var_level = var_level.min(arg.var_level);
        }
        for subquery in &subqueries {
            var_level = var_level.min(subquery_level(&subquery.query));
        }
        let joined = match head {
            Head::And | Head::Or => args
                .first()
                .map_or(0, |first| first.joined)
                .saturating_add(1),
            _ => 0,
        };
        Expr {
            ty,
            var_level,
            head,
            args,
            subqueries,
            joined,
            merged: false,
            of_source: false,
        }
    }

    /// This expression as what a join's merged column reads. A reference to a column stays
    /// what it is: the variable of the entry it names.
    pub(crate) fn into_merged(mut self) -> Expr {
        self.merged = !matches!(self.head, Head::Column { .. });
        self
    }

    /// This expression as an INSERT source's coercion to its column.
    pub(crate) fn into_of_source(mut self) -> Expr {
        self.of_source = true;
        self
    }

    /// The node's type.
    pub fn ty(&self) -> PgType {
        self.ty
    }

    /// The node's head.
    pub fn head(&self) -> &Head {
        &self.head
    }

    /// The node's expression children.
    pub fn args(&self) -> &[Expr] {
        &self.args
    }

    /// The node's subqueries.
    pub fn subqueries(&self) -> &[Subquery] {
        &self.subqueries
    }

    /// Visit this expression and every node below it, each once, parent
    /// before children, by iteration (B6). The subqueries' own expressions
    /// are not visited here: they belong to their query; use
    /// [`BoundStatement::for_each_expr`] for the whole statement.
    ///
    /// Never inlined (card SQL-RELBUILD-1). The visitors built on this walk
    /// recurse through the closure they pass here: [`BoundQuery::for_each_expr`]
    /// and `priv.rs`'s `visit_query` call themselves again for each subquery
    /// of each node. Every member of that cycle is small, so at a call site
    /// that LLVM rates hot (card C-2c put one in a loop inside a loop) its
    /// inliner followed the cycle round and round, each copy bringing the
    /// next calls, until it ran out of memory: a release build of this crate
    /// at opt-level 3 needed more than 10 GiB. Behind this one call the
    /// cycle cannot be inlined into anything.
    #[inline(never)]
    pub fn for_each(&self, f: &mut dyn FnMut(&Expr)) {
        let mut stack = vec![self];
        while let Some(expr) = stack.pop() {
            f(expr);
            for arg in expr.args.iter().rev() {
                stack.push(arg);
            }
        }
    }

    /// Whether two expressions are the same expression: equal in type, head
    /// and children, the clause a column reference was bound in aside. This
    /// is the equality of §2.6 (a GROUP BY expression, a DISTINCT select
    /// list item). A later use of an operand ([`Head::Operand`]) is read as
    /// the operand, so that a BETWEEN equals its two comparisons written out
    /// (card C-2m). By iteration over the expression chains (B6). Two writings of a
    /// subquery are the same as [`Pairs`] takes them, over the entries of `table`, the
    /// range table (card C-2s, D-9).
    pub(crate) fn same_as(&self, other: &Expr, table: &[Rte]) -> bool {
        Pairs::new(table).expr(self, other)
    }

    /// The operand this node reads, when it is a later use of one ([`Head::Operand`]) and
    /// `held` is what the walk has for it; `None` for every other node. The operand of a
    /// simple CASE is never read: PG17 has a node of its own for it, equal to no
    /// written operand.
    pub(crate) fn operand_read<'a>(&self, held: Held<'a>) -> Option<&'a Expr> {
        if !matches!(self.head, Head::Operand) {
            return None;
        }
        let mut node = held.operand?;
        while node.ty != self.ty {
            match node.head {
                Head::Cast(_) | Head::LengthCoercion { .. } => node = node.args.first()?,
                _ => return None,
            }
        }
        Some(node)
    }
}

/// What a walk down an expression holds for the later uses of an operand below it
/// ([`Head::Operand`]).
#[derive(Clone, Copy, Default)]
pub(crate) struct Held<'a> {
    /// The operand, from the first use.
    operand: Option<&'a Expr>,
    /// Whether the node is the first argument of an AND or an OR, whose first
    /// comparison is its own then, so that a list's is looked for once.
    first: bool,
}

impl<'a> Held<'a> {
    /// Whether there is an operand that a later use below may read.
    pub(crate) fn is_held(self) -> bool {
        self.operand.is_some()
    }

    /// What the arguments of `node` have, `self` being what it has.
    pub(crate) fn below(self, node: &'a Expr) -> Held<'a> {
        let operand = match node.head {
            Head::Case {
                has_operand: true, ..
            } => None,
            Head::And | Head::Or if self.first => self.operand,
            Head::And | Head::Or => {
                let mut first = node.args.first();
                while let Some(next) = first
                    && matches!(next.head, Head::And | Head::Or)
                {
                    first = next.args.first();
                }
                first.and_then(|comparison| comparison.args.first())
            }
            _ => self.operand,
        };
        Held {
            operand,
            first: matches!(node.head, Head::And | Head::Or),
        }
    }

    /// [`Held::below`]'s, for the argument at `place`.
    pub(crate) fn of_argument(self, place: usize) -> Held<'a> {
        Held {
            first: self.first && place == 0,
            ..self
        }
    }
}

/// The comparison of two expressions, two writings of a subquery included (card C-2s,
/// D-9): PG17's `equal` over two trees. Two subqueries are the same when everything the
/// bound tree holds of them is, the entries each one added to the range table compared
/// pairwise in place of their numbers, alias and column names included; an entry of a
/// query outside both keeps its number.
///
/// What is compared, and how:
/// - a query's parentheses are not there (PG17 `insertSelectOptions`), nor are those of
///   a set operation's leftmost operand that holds no clause;
/// - an ORDER BY or GROUP BY key is the output column it is or equals, however it was
///   written, and a second key that is the same column is none ([`Pairs::clause`]);
/// - `BoundSelect::group_columns`, an entry's `columns` and `BoundQuery::locks` are not
///   read: they follow from the keys, from the entry's kind and from
///   [`Written::lock`]; nor are an entry's `level`, which its SELECT's is, and a join's
///   common columns, which its comparisons read;
/// - of the entries, [`Written`] holds what no other field does.
///
/// By iteration over the operands, the joins and a chain of set operations; it recurses
/// into a query only, so the nesting of queries bounds it. What is cheap comes first,
/// since a level's keys are crossed with its items.
///
/// No two nodes are compared twice, whatever fails (verdict C-2s, R2). A node of the
/// one side meets a node of the other below one pair of their parents only, and
/// [`Pairs::clause`] meets no two keys again. Two nodes of one side meet below the two
/// siblings, keys or output columns of one query, that hold them, and those are
/// compared once in the statement, as a key's [`Numbered`] is kept with the key. Were
/// either done again at each level, the time would grow as a power of the depth. An
/// operand that is read again meets another node each time.
pub(crate) struct Pairs<'t> {
    /// The range table.
    table: &'t [Rte],
    /// The entry of the second side that each of the first side's own stands for.
    to: BTreeMap<usize, usize>,
    /// The same map read backwards, so that it is one to one.
    from: BTreeMap<usize, usize>,
    /// The merged columns that are the expressions they read, where the grouping check
    /// compares; none elsewhere.
    flattened: Option<&'t Flattened>,
    /// Whether two nodes of the query under comparison agreed only so.
    read: bool,
    /// How many pairs of nodes were compared.
    visits: usize,
}

/// What the grouping check reads for each reference to a merged column of the level it
/// checks (PG17's `flatten_join_alias_vars`; card C-2v). An outer query's stay references.
pub(crate) struct Flattened {
    /// The level.
    level: usize,
    /// By the join's entry and the column's name, the expression, one node over its copies.
    reads: BTreeMap<usize, BTreeMap<String, Expr>>,
}

impl Flattened {
    /// The merged columns of the level `level`.
    pub(crate) fn new(level: usize, reads: BTreeMap<usize, BTreeMap<String, Expr>>) -> Flattened {
        Flattened { level, reads }
    }

    /// What `node` reads: the expression, where it is a reference to one of them, else
    /// itself.
    pub(crate) fn read<'a>(&'a self, node: &'a Expr) -> &'a Expr {
        match &node.head {
            Head::Column { rte, name, .. } => self
                .reads
                .get(rte)
                .and_then(|columns| columns.get(name))
                .unwrap_or(node),
            _ => node,
        }
    }
}

/// A query as PG17's one Query has it: the body in its parentheses, and the clauses
/// written at any of them, each at most once.
#[derive(Clone, Copy)]
struct Whole<'q> {
    body: &'q SetExpr,
    order_by: &'q [SortKey],
    limit: Option<&'q Expr>,
    offset: Option<&'q Expr>,
    with_ties: bool,
}

/// What an ORDER BY or GROUP BY key is.
#[derive(Clone, Copy)]
enum KeyOf<'q> {
    /// The output column of that index.
    Output(usize),
    /// An expression, which may equal one.
    Expr(&'q Expr),
}

/// A key of one query.
#[derive(Clone, Copy)]
struct Key<'q> {
    of: KeyOf<'q>,
    /// DESC and NULLS FIRST, both false for GROUP BY's.
    sorted: (bool, bool),
    numbered: &'q Numbered,
}

/// What PG17's number of a key says, found when a comparison first asks for it and kept
/// with the key: a level's keys are crossed with its items, and each pair would find it
/// again (card C-2s, D-9; verdict C-2s, R2). It follows from the key's own query, which
/// nothing changes once an expression holds it, so it is no part of the tree: any two
/// are equal, and all print alike.
#[derive(Clone, Default)]
pub(crate) struct Numbered {
    /// The output column the key is.
    output: OnceLock<Option<usize>>,
    /// Whether an earlier key of its clause has its number.
    repeats: OnceLock<bool>,
    /// Which of the ORDER BY's keys that are no output column a GROUP BY key is.
    sorted: OnceLock<Option<usize>>,
}

impl PartialEq for Numbered {
    fn eq(&self, _: &Numbered) -> bool {
        true
    }
}

impl Eq for Numbered {}

impl std::fmt::Debug for Numbered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Numbered")
    }
}

/// The keys of one query.
struct Keys<'q> {
    /// The output columns' expressions, where the body is one SELECT.
    outputs: Vec<&'q Expr>,
    order: Vec<Key<'q>>,
    group: Vec<Key<'q>>,
}

impl<'q> Whole<'q> {
    /// A query's.
    fn query(query: &'q BoundQuery) -> Whole<'q> {
        let mut whole = Whole {
            body: &query.body,
            order_by: &query.order_by,
            limit: query.limit.as_ref(),
            offset: query.offset.as_ref(),
            with_ties: query.with_ties,
        };
        while let SetExpr::Query(inner) = whole.body {
            whole.body = &inner.body;
            if whole.order_by.is_empty() {
                whole.order_by = &inner.order_by;
            }
            whole.limit = whole.limit.or(inner.limit.as_ref());
            whole.offset = whole.offset.or(inner.offset.as_ref());
            whole.with_ties |= inner.with_ties;
        }
        whole
    }

    /// A set operation's operand's.
    fn operand(body: &'q SetExpr) -> Whole<'q> {
        match body {
            SetExpr::Query(query) => Whole::query(query),
            body => Whole {
                body,
                order_by: &[],
                limit: None,
                offset: None,
                with_ties: false,
            },
        }
    }

    /// Whether no clause was written over the body.
    fn is_bare(&self) -> bool {
        self.order_by.is_empty() && self.limit.is_none() && self.offset.is_none()
    }

    /// A set operation's leftmost operand and its steps, the last first: `(a UNION b)
    /// UNION c` is `a UNION b UNION c`.
    fn chain(mut self) -> (Whole<'q>, Vec<&'q SetOp>) {
        let mut steps = Vec::new();
        while let SetExpr::SetOperation { first, rest } = self.body {
            if !steps.is_empty() && !self.is_bare() {
                break;
            }
            steps.extend(rest.iter().rev());
            self = Whole::operand(first);
        }
        (self, steps)
    }

    /// The query's keys. Over a body that is not one SELECT a key is an output column
    /// by its place, or by its name where the key was written in parentheses.
    fn keys(&self) -> Keys<'q> {
        let select = match self.body {
            SetExpr::Select(select) => Some(select.as_ref()),
            SetExpr::Values(_) | SetExpr::Query(_) | SetExpr::SetOperation { .. } => None,
        };
        let outputs = match self.chain().0.body {
            SetExpr::Values(values) => &values.outputs,
            SetExpr::Select(first) if select.is_none() => &first.outputs,
            _ => &Vec::new(),
        };
        let order = self.order_by.iter().map(|key| {
            let of = match (&key.key, key.output) {
                (OrderKey::SelectItem { item, .. }, _) => KeyOf::Output(*item),
                (OrderKey::Expr(_), Some(output)) => KeyOf::Output(output),
                (OrderKey::Expr(expr), None) => match &expr.head {
                    Head::Column {
                        rte: usize::MAX,
                        name,
                        ..
                    } => outputs
                        .iter()
                        .position(|output| output.name == *name)
                        .map_or(KeyOf::Expr(expr), KeyOf::Output),
                    _ => KeyOf::Expr(expr),
                },
            };
            // NULLS FIRST is DESC's default, NULLS LAST is ASC's.
            Key {
                of,
                sorted: (key.desc, key.nulls_first.unwrap_or(key.desc)),
                numbered: &key.numbered,
            }
        });
        let group = select.map_or((&[][..], &[][..]), |select| {
            (&select.group_by[..], &select.group_numbers[..])
        });
        Keys {
            outputs: select.map_or_else(Vec::new, |select| {
                select.select_list.iter().map(|item| &item.expr).collect()
            }),
            order: order.collect(),
            group: group
                .0
                .iter()
                .zip(group.1)
                .map(|(key, numbered)| Key {
                    of: match key {
                        GroupKey::SelectItem { item, .. } => KeyOf::Output(*item),
                        GroupKey::Expr(expr) => KeyOf::Expr(expr),
                    },
                    sorted: (false, false),
                    numbered,
                })
                .collect(),
        }
    }
}

/// Whether `call` is a call of the function of the length coercion `cast`, its typmod and
/// flag written as constants: one node to PG17. The value is the first argument of both.
fn length_call(cast: &Expr, call: &Expr) -> bool {
    let (Head::LengthCoercion { function, explicit }, Head::Func(head)) = (&cast.head, &call.head)
    else {
        return false;
    };
    let constant = |at: usize, value: String| matches!(call.args.get(at).map(|arg| &arg.head), Some(Head::Const { text: Some(text) }) if *text == value);
    *function == head.function
        && cast.ty.oid == call.ty.oid
        && constant(1, cast.ty.typmod.to_string())
        && (call.args.len() == 2 || call.args.len() == 3 && constant(2, explicit.to_string()))
}

/// What the binder converted, where it put `item`, an output of a query, under an implicit
/// conversion: to a set operation's common type, or to what an IN or ANY compares (§3.6).
/// PG17 leaves the output as it was written and holds the conversion beside the query. No
/// item is written as an implicit conversion, but a merged column can read one.
fn converted(item: &Expr) -> Option<&Expr> {
    match (&item.head, item.args.first()) {
        (Head::Cast(cast), Some(arg))
            if cast.context == CoercionContext::Implicit && !item.merged =>
        {
            Some(arg)
        }
        _ => None,
    }
}

/// A select item as a key was compared with it: as it was written, without the conversions
/// that came after.
fn as_sorted(mut item: &Expr) -> &Expr {
    while let Some(arg) = converted(item) {
        item = arg;
    }
    item
}

impl<'t> Pairs<'t> {
    /// No entry paired yet.
    fn new(table: &'t [Rte]) -> Pairs<'t> {
        Pairs {
            table,
            to: BTreeMap::new(),
            from: BTreeMap::new(),
            flattened: None,
            read: false,
            visits: 0,
        }
    }

    /// The grouping check's comparison (card C-2v).
    pub(crate) fn flattened(table: &'t [Rte], flattened: &'t Flattened) -> Pairs<'t> {
        Pairs {
            flattened: Some(flattened),
            ..Pairs::new(table)
        }
    }

    /// How many pairs of nodes were compared so far.
    pub(crate) fn visits(&self) -> usize {
        self.visits
    }

    /// Whether two entries are the same one: a pair, or one entry outside both sides.
    fn entry(&self, a: usize, b: usize) -> bool {
        match (self.to.get(&a), self.from.get(&b)) {
            (None, None) => a == b,
            (Some(to), Some(from)) => *to == b && *from == a,
            _ => false,
        }
    }

    /// Pair two entries of two queries that are being compared, which only an expression
    /// inside those can name. An earlier pair of either goes: a query is compared again
    /// where an operand is read again or a key is matched with another.
    fn pair(&mut self, a: usize, b: usize) {
        self.to.insert(a, b);
        self.from.insert(b, a);
    }

    /// [`Expr::same_as`].
    fn expr(&mut self, a: &'t Expr, b: &'t Expr) -> bool {
        self.same(a, Held::default(), b)
    }

    /// [`Expr::same_as`] of a whole expression `b` and a node `a` with what the walk down
    /// to it holds.
    pub(crate) fn same(&mut self, a: &'t Expr, held: Held<'t>, b: &'t Expr) -> bool {
        // Each pair with the two nodes that hold the operands of the uses
        // below it. The two are a pair the walk met, so where both nodes are
        // later uses their operands were paired by it too, as the first uses,
        // and the operand below is not compared again.
        let mut stack = Vec::new();
        let mut next = Some((a, b, held, Held::default()));
        while let Some((a, b, a_holder, b_holder)) = next {
            self.visits += 1;
            if self.node(a, b) {
                self.read |= a.merged != b.merged;
                let (a_holder, b_holder) = (a_holder.below(a), b_holder.below(b));
                for (at, (x, y)) in a.args.iter().zip(b.args.iter()).enumerate() {
                    stack.push((x, y, a_holder.of_argument(at), b_holder.of_argument(at)));
                }
                next = stack.pop();
                continue;
            }
            next = match (a.operand_read(a_holder), b.operand_read(b_holder)) {
                (Some(operand), _) => Some((operand, b, a_holder, b_holder)),
                (None, Some(operand)) => Some((a, operand, a_holder, b_holder)),
                // A merged column that differs is read as the expression it is.
                (None, None) => {
                    let Some(flattened) = self.flattened else {
                        return false;
                    };
                    let (x, y) = (flattened.read(a), flattened.read(b));
                    if std::ptr::eq(x, a) && std::ptr::eq(y, b) {
                        return false;
                    }
                    self.read = true;
                    Some((x, y, a_holder, b_holder))
                }
            };
        }
        true
    }

    /// Whether two nodes are the same but for their arguments.
    fn node(&mut self, a: &'t Expr, b: &'t Expr) -> bool {
        a.ty == b.ty
            && a.joined == b.joined
            && (a.merged == b.merged
                || self
                    .flattened
                    .is_some_and(|flattened| flattened.level == a.var_level.min(b.var_level)))
            && self.head(&a.head, &b.head)
            && a.args.len() == b.args.len()
            && self.subqueries(a, b)
            || length_call(a, b)
            || length_call(b, a)
    }

    /// Whether two nodes hold the same subqueries.
    fn subqueries(&mut self, a: &'t Expr, b: &'t Expr) -> bool {
        a.subqueries.len() == b.subqueries.len()
            && a.subqueries.iter().zip(&b.subqueries).all(|(a, b)| {
                a.outputs == b.outputs && self.whole(Whole::query(&a.query), Whole::query(&b.query))
            })
    }

    /// `Head` equality with the clause of a column reference left out.
    fn head(&self, a: &Head, b: &Head) -> bool {
        match (a, b) {
            (
                Head::Column {
                    rte,
                    attno,
                    name,
                    clause: _,
                },
                Head::Column {
                    rte: rte_b,
                    attno: attno_b,
                    name: name_b,
                    clause: _,
                },
            ) => self.entry(*rte, *rte_b) && attno == attno_b && name == name_b,
            // How a conversion was written is not compared (PG17's `CoercionForm`): a
            // cast, one the binder put in, and a call of the cast's function. Nor is its
            // method: the two types and the function decide it, and what a merged column
            // relabels is what a cast to no typmod is.
            // The length coercion of an array's elements is: it is a call in the element's
            // expression.
            (Head::Cast(a), Head::Cast(b)) => a.function == b.function && a.length == b.length,
            (Head::Cast(cast), Head::Func(call)) | (Head::Func(call), Head::Cast(cast)) => {
                cast.method == CastMethod::Function
                    && cast.function.as_ref() == Some(&call.function)
            }
            (x, y) => x == y,
        }
    }

    /// Whether an output column of two bodies is the same expression, `a` and `b` giving
    /// its cells by row: a SELECT's one item, or a VALUES list's one a row. A conversion of
    /// the output stands over every cell; the one to a VALUES column's own type is written
    /// in the cells, to PG17 too, and never over all of them. The column's typmod, the one
    /// its cells share, is compared as well: a call of a length coercion's function has
    /// none, and the conversion beside the query is of a value with that typmod. What each
    /// conversion is to, the outputs and the common types of the bodies say.
    fn output_column(
        &mut self,
        rows: usize,
        a: impl Fn(usize) -> Option<&'t Expr>,
        b: impl Fn(usize) -> Option<&'t Expr>,
    ) -> bool {
        // How many conversions stand over every cell of the column.
        fn over<'t>(cells: impl Iterator<Item = &'t Expr>) -> usize {
            cells
                .map(|cell| std::iter::successors(converted(cell), |cell| converted(cell)).count())
                .min()
                .unwrap_or(0)
        }
        fn written(mut cell: &Expr, over: usize) -> &Expr {
            for _ in 0..over {
                cell = converted(cell).unwrap_or(cell);
            }
            cell
        }
        fn shared<'t>(mut cells: impl Iterator<Item = &'t Expr>) -> i32 {
            let first = cells.next().map_or(-1, |cell| cell.ty.typmod);
            if cells.all(|cell| cell.ty.typmod == first) {
                first
            } else {
                -1
            }
        }
        let layers = over((0..rows).filter_map(&a));
        if layers != over((0..rows).filter_map(&b)) {
            return false;
        }
        let a = |row| a(row).map(|cell| written(cell, layers));
        let b = |row| b(row).map(|cell| written(cell, layers));
        shared((0..rows).filter_map(a)) == shared((0..rows).filter_map(b))
            && (0..rows).all(|row| self.option(a(row), b(row)))
    }

    /// Whether both sides have an expression, the same, or neither has.
    fn option(&mut self, a: Option<&'t Expr>, b: Option<&'t Expr>) -> bool {
        match (a, b) {
            (Some(a), Some(b)) => self.expr(a, b),
            (a, b) => a.is_none() && b.is_none(),
        }
    }

    /// Two queries. The one function of the comparison that every recursion goes
    /// through, so never inlined, as [`Expr::for_each`] is.
    #[inline(never)]
    fn whole(&mut self, a: Whole<'t>, b: Whole<'t>) -> bool {
        if a.with_ties != b.with_ties
            || a.order_by.is_empty() != b.order_by.is_empty()
            || a.limit.is_some() != b.limit.is_some()
            || a.offset.is_some() != b.offset.is_some()
        {
            return false;
        }
        let around = std::mem::take(&mut self.read);
        let bodies = match (a.body, b.body) {
            (SetExpr::Select(a), SetExpr::Select(b)) => self.select(a, b),
            // A list always has a row: one without is the query of an entry that is
            // taken out of the table for a while, which nothing here may read.
            (SetExpr::Values(a), SetExpr::Values(b)) => {
                !a.rows.is_empty()
                    && a.rows.len() == b.rows.len()
                    && a.outputs == b.outputs
                    && a.rows.iter().zip(&b.rows).all(|(a, b)| a.len() == b.len())
                    && (0..a.outputs.len()).all(|at| {
                        let cell = |rows: &'t [Vec<Expr>], row: usize| {
                            rows.get(row).and_then(|cells| cells.get(at))
                        };
                        let (x, y) = (&a.rows, &b.rows);
                        self.output_column(x.len(), |row| cell(x, row), |row| cell(y, row))
                    })
            }
            (SetExpr::SetOperation { .. }, SetExpr::SetOperation { .. }) => {
                let ((a, a_steps), (b, b_steps)) = (a.chain(), b.chain());
                a_steps.len() == b_steps.len()
                    && a_steps.iter().zip(&b_steps).all(|(a, b)| {
                        a.operator == b.operator
                            && a.all == b.all
                            && a.common_types == b.common_types
                    })
                    && self.whole(a, b)
                    && a_steps.iter().zip(&b_steps).all(|(a, b)| {
                        self.whole(Whole::operand(&a.right), Whole::operand(&b.right))
                    })
            }
            _ => false,
        };
        let same = bodies
            && self.option(a.limit, b.limit)
            && self.option(a.offset, b.offset)
            && self.keys(&a, &b);
        self.read |= around;
        same
    }

    /// The bodies of two SELECTs, but for the GROUP BY keys. The FROM items' entries are
    /// paired before an expression is compared, and the queries of the FROM subqueries
    /// come last.
    fn select(&mut self, a: &'t BoundSelect, b: &'t BoundSelect) -> bool {
        if a.level != b.level
            || a.distinct != b.distinct
            || a.has_aggregate != b.has_aggregate
            || a.from.len() != b.from.len()
            || a.select_list.len() != b.select_list.len()
            || a.group_by.is_empty() != b.group_by.is_empty()
            || a.outputs != b.outputs
        {
            return false;
        }
        let mut queries = Vec::new();
        let mut locks = Vec::new();
        for (a, b) in a.from.iter().zip(&b.from) {
            if a.joins.len() != b.joins.len() {
                return false;
            }
            let last = |item: &FromItem| item.joins.last().map_or(item.base, |join| join.rte);
            // The last join's entry leads to every other one of the item.
            let mut entries = vec![(last(a), last(b))];
            while let Some((a, b)) = entries.pop() {
                let (Some(x), Some(y)) = (self.table.get(a), self.table.get(b)) else {
                    return false;
                };
                if x.exposed != y.exposed
                    || x.written.aliased != y.written.aliased
                    || x.written.natural != y.written.natural
                {
                    return false;
                }
                self.pair(a, b);
                match (&x.kind, &y.kind) {
                    (RteKind::Relation { id, .. }, RteKind::Relation { id: other, .. })
                        if id == other => {}
                    (RteKind::Subquery { query }, RteKind::Subquery { query: other }) => {
                        queries.push((query, other));
                    }
                    (
                        RteKind::Join {
                            kind, left, right, ..
                        },
                        RteKind::Join {
                            kind: other,
                            left: left_b,
                            right: right_b,
                            ..
                        },
                    ) if kind == other => {
                        entries.push((*right, *right_b));
                        entries.push((*left, *left_b));
                    }
                    _ => return false,
                }
                match (&x.written.lock, &y.written.lock) {
                    (None, None) => {}
                    (Some(x), Some(y))
                        if x.mode == y.mode && x.nonblock == y.nonblock && x.pushed == y.pushed =>
                    {
                        locks.push((x.place, y.place));
                    }
                    _ => return false,
                }
            }
        }
        // A query's locks are a list, in the order they were asked for.
        locks.sort_unstable();
        if !locks.is_sorted_by_key(|(_, place)| *place) {
            return false;
        }
        let items = a.select_list.iter().zip(&b.select_list);
        let joins = a.from.iter().zip(&b.from);
        items
            .map(|(a, b)| (&a.expr, &b.expr))
            .all(|(a, b)| self.output_column(1, |_| Some(a), |_| Some(b)))
            && self.option(a.where_clause.as_ref(), b.where_clause.as_ref())
            && self.option(a.having.as_ref(), b.having.as_ref())
            && joins
                .flat_map(|(a, b)| a.joins.iter().zip(&b.joins))
                .all(|(a, b)| {
                    self.entry(a.rte, b.rte)
                        && self.option(a.on.as_ref(), b.on.as_ref())
                        && a.using.len() == b.using.len()
                        && a.using.iter().zip(&b.using).all(|(a, b)| self.expr(a, b))
                })
            && queries
                .iter()
                .all(|(a, b)| self.whole(Whole::query(a), Whole::query(b)))
    }

    /// The ORDER BY and GROUP BY keys of two queries whose bodies are the same.
    fn keys(&mut self, a: &Whole<'t>, b: &Whole<'t>) -> bool {
        let ungrouped = |whole: &Whole<'_>| !matches!(whole.body, SetExpr::Select(select) if !select.group_by.is_empty());
        // `whole` and `select` found that either both have such a clause or neither.
        if a.order_by.is_empty() && ungrouped(a) {
            return true;
        }
        let (a, b) = (a.keys(), b.keys());
        self.clause((&a.outputs, &[], &a.order), (&b.outputs, &[], &b.order))
            && self.clause(
                (&a.outputs, &a.order, &a.group),
                (&b.outputs, &b.order, &b.group),
            )
    }

    /// One clause's keys, each side's after its output columns. PG17 (`transformSortClause`,
    /// `transformGroupClause`) numbers a key by the first output column equal to it, else
    /// by the first key it adds that is, and drops a key whose number an earlier one of
    /// the clause has: the two clauses are the same when the numbers left are, in order,
    /// and what they stand for.
    ///
    /// The two lists are walked together, and a key is numbered only where two disagree.
    /// Two equal keys need no numbers: the bodies are the same and the keys before them
    /// are, so both have been met or neither. Where the grouping check read a merged
    /// column as its expression to find something the same, they do (card C-2v): PG17
    /// numbers the keys before it flattens the join's variables, and `a` is then no
    /// COALESCE of its copies. It numbers ORDER BY's first, and a GROUP BY key can be one
    /// of those. Of two that differ, one that repeats an earlier key is passed; two new
    /// ones agree when both are the same output column, and an added one agrees with
    /// nothing but its equal. Each step passes a key, so no two keys meet again.
    fn clause(
        &mut self,
        (a_outputs, a_order, a): (&[&'t Expr], &[Key<'t>], &[Key<'t>]),
        (b_outputs, b_order, b): (&[&'t Expr], &[Key<'t>], &[Key<'t>]),
    ) -> bool {
        let (mut i, mut j) = (0, 0);
        loop {
            let (x, y) = (a.get(i), b.get(j));
            let (alike, sorted_alike) = match (x, y) {
                (Some(x), Some(y)) => {
                    let alike = match (x.of, y.of) {
                        (KeyOf::Output(x), KeyOf::Output(y)) => x == y,
                        (KeyOf::Expr(of), KeyOf::Expr(other)) => {
                            self.expr(of, other)
                                && (!self.read
                                    || self.output(a_outputs, x) == self.output(b_outputs, y)
                                        && self.sorted(a_outputs, a_order, x)
                                            == self.sorted(b_outputs, b_order, y)
                                        && self.repeats(a_outputs, a.get(..i), x)
                                            == self.repeats(b_outputs, b.get(..j), y))
                        }
                        _ => false,
                    };
                    (alike, x.sorted == y.sorted)
                }
                (None, None) => return true,
                _ => (false, false),
            };
            if alike && sorted_alike {
                (i, j) = (i + 1, j + 1);
                continue;
            }
            // How a key that is dropped sorts does not matter.
            if x.is_some_and(|x| self.repeats(a_outputs, a.get(..i), x)) {
                i += 1;
                continue;
            }
            if y.is_some_and(|y| self.repeats(b_outputs, b.get(..j), y)) {
                j += 1;
                continue;
            }
            let (Some(x), Some(y)) = (x, y) else {
                return false;
            };
            let output = self.output(a_outputs, x);
            if !sorted_alike || output.is_none() || output != self.output(b_outputs, y) {
                return false;
            }
            (i, j) = (i + 1, j + 1);
        }
    }

    /// The output column a key is: the first one equal to it.
    fn output(&mut self, outputs: &[&'t Expr], key: &Key<'t>) -> Option<usize> {
        let of = match key.of {
            KeyOf::Output(output) => return Some(output),
            KeyOf::Expr(of) => of,
        };
        *key.numbered.output.get_or_init(|| {
            outputs
                .iter()
                .position(|output| self.siblings(as_sorted(output), of))
        })
    }

    /// Which of the keys that `order`, the ORDER BY of the key's query, adds to the output
    /// columns a key is.
    fn sorted(&mut self, outputs: &[&'t Expr], order: &[Key<'t>], key: &Key<'t>) -> Option<usize> {
        *key.numbered.sorted.get_or_init(|| {
            let mut added = 0;
            for (at, earlier) in order.iter().enumerate() {
                if self.output(outputs, earlier).is_some()
                    || self.repeats(outputs, order.get(..at), earlier)
                {
                    continue;
                }
                if let (KeyOf::Expr(earlier), KeyOf::Expr(key)) = (earlier.of, key.of)
                    && self.siblings(earlier, key)
                {
                    return Some(added);
                }
                added += 1;
            }
            None
        })
    }

    /// Whether a key has the number of one of those `before` it in its clause.
    fn repeats(&mut self, outputs: &[&'t Expr], before: Option<&[Key<'t>]>, key: &Key<'t>) -> bool {
        *key.numbered.repeats.get_or_init(|| {
            let output = self.output(outputs, key);
            before
                .unwrap_or_default()
                .iter()
                .any(|earlier| match (output, earlier.of, key.of) {
                    (Some(_), _, _) => self.output(outputs, earlier) == output,
                    (None, KeyOf::Expr(earlier), KeyOf::Expr(key)) => self.siblings(earlier, key),
                    (None, _, _) => false,
                })
        })
    }

    /// Whether two expressions of one query, output columns or keys, are the same:
    /// compared by themselves, since the entries of a query around both keep their
    /// numbers here.
    fn siblings(&mut self, a: &'t Expr, b: &'t Expr) -> bool {
        let mut pairs = Pairs::new(self.table);
        let same = pairs.expr(a, b);
        self.visits += pairs.visits;
        same
    }
}

/// The innermost level of a query's column references, `Expr::NO_LEVEL` when none.
fn subquery_level(query: &BoundQuery) -> usize {
    let mut level = Expr::NO_LEVEL;
    query.for_each_expr(&mut |e| level = level.min(e.var_level));
    level
}

impl PartialEq for Expr {
    // By iteration over the expression chains (B6), as every walk is: the derived
    // comparison takes one call an operator (card C-2r, D-6).
    fn eq(&self, other: &Expr) -> bool {
        let mut stack = vec![(self, other)];
        while let Some((a, b)) = stack.pop() {
            let Expr {
                ty,
                var_level,
                head,
                args,
                subqueries,
                joined,
                merged,
                of_source,
            } = a;
            if *ty != b.ty
                || *var_level != b.var_level
                || *joined != b.joined
                || *merged != b.merged
                || *of_source != b.of_source
                || *head != b.head
                || args.len() != b.args.len()
                || *subqueries != b.subqueries
            {
                return false;
            }
            stack.extend(args.iter().zip(&b.args));
        }
        true
    }
}

impl Clone for Expr {
    // By iteration, for the same reason: the nodes parent before children, last
    // child first, then each built from the copies of its children.
    fn clone(&self) -> Expr {
        let mut nodes = vec![self];
        let mut next = 0;
        while let Some(node) = nodes.get(next).copied() {
            nodes.extend(&node.args);
            next += 1;
        }
        let mut copies: std::collections::VecDeque<Expr> = std::collections::VecDeque::new();
        // Breadth first backwards: when a node's turn comes, its children's copies
        // are the oldest ones left, last child first.
        while let Some(node) = nodes.pop() {
            let mut args: Vec<Expr> = copies.drain(..node.args.len()).collect();
            args.reverse();
            copies.push_back(Expr {
                ty: node.ty,
                var_level: node.var_level,
                head: node.head.clone(),
                args,
                subqueries: node.subqueries.clone(),
                joined: node.joined,
                merged: node.merged,
                of_source: node.of_source,
            });
        }
        copies.pop_front().unwrap_or_else(Expr::placeholder)
    }
}

impl Drop for Expr {
    // By iteration (B6, SPINE-RECURSIVE): a chain of 10,000 operators must
    // drop within the smallest stack §1.3 gives. A child's own `Drop` then
    // finds nothing to do.
    fn drop(&mut self) {
        let mut stack = std::mem::take(&mut self.args);
        while let Some(mut child) = stack.pop() {
            stack.append(&mut child.args);
        }
    }
}

/// A select-list item or a RETURNING item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectItem {
    /// The item's expression.
    pub expr: Expr,
    /// Its alias, when written.
    pub alias: Option<String>,
}

/// One ORDER BY item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortKey {
    /// What the key is (§2.6): a reference to a select item, or an
    /// expression ([`OrderKey`]; card C-2m).
    pub key: OrderKey,
    /// `DESC`.
    pub desc: bool,
    /// `NULLS FIRST` (`Some(true)`) or `NULLS LAST` (`Some(false)`).
    pub nulls_first: Option<bool>,
    /// Over a body that is not one SELECT, the output column the key is, by its index,
    /// when it was written as a position or a name: two outputs may share a name. Read
    /// by the comparison of two subqueries alone (card C-2s, D-9).
    pub(crate) output: Option<usize>,
    /// What the comparison of two subqueries found of the key (card C-2s, D-9).
    pub(crate) numbered: Numbered,
}

/// What one ORDER BY item sorts by (§2.6; card C-2m).
///
/// An item that is an output column of a SELECT, by position or by name, is
/// that select item: the key is a reference to it, by its index in the select
/// list, as a GROUP BY item is ([`GroupKey`]). PG17's sort clause shares the
/// targetlist entry (`findTargetlistEntrySQL92`), so one expression is the
/// sort key and the output column. The item is bound once, by the select list
/// (card C-2n, D-4), and its column references keep the clause they were bound
/// in; none is bound in [`Clause::OrderBy`]. A second binding instead made
/// each level of a tower of nested ordered queries hold the level below twice
/// (verdict C-2i, follow-up C-2i-F6). [`BoundQuery::order_key`] gives a key's
/// expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderKey {
    /// The select item at `item` of the SELECT's select list: every walk
    /// visits it there, and not here. `ty` is the type of the item's
    /// expression as the select list bound it, the type the level sorts by.
    /// It is kept because an INSERT coerces its query's outputs to the target
    /// columns after they are bound (§3.8), and the level still sorts by the
    /// expression as bound, as [`GroupKey::SelectItem`]'s does.
    SelectItem {
        /// The select item's index.
        item: usize,
        /// The type of the item's expression as the select list bound it.
        ty: PgType,
    },
    /// An expression of ORDER BY's own: over the input, even where it equals
    /// a select item (§2.6), or over the output columns of a body that is not
    /// one SELECT.
    Expr(Expr),
}

/// A row-locking clause's lock on one relation (§4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowLock {
    /// The lock's mode: C-T0's four.
    pub mode: LockMode,
    /// The locked relation's range-table entry.
    pub rte: usize,
    /// `NOWAIT` or `SKIP LOCKED`.
    pub nonblock: Option<NonBlock>,
}

/// The row-lock modes of C-T0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockMode {
    /// `FOR KEY SHARE`: staged until the pin parses it (§4).
    KeyShare,
    /// `FOR SHARE`.
    Share,
    /// `FOR NO KEY UPDATE`: staged until the pin parses it (§4).
    NoKeyUpdate,
    /// `FOR UPDATE`.
    Update,
}

/// The non-blocking options of a row-locking clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NonBlock {
    /// `NOWAIT`.
    Nowait,
    /// `SKIP LOCKED`.
    SkipLocked,
}

/// A FROM item: its first relation and the joins applied to it, left to right;
/// a parenthesized join on the right of a join keeps its own joins in the item,
/// before the join that takes it as its right input (card C-2d, follow-up
/// C-2c-F1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FromItem {
    /// The first relation's range-table entry.
    pub base: usize,
    /// The joins, in the order the binder bound them: the left input's, the
    /// right input's own, then the join of the two. Each join's entry is the
    /// join it made, and the range table holds which inputs it joins (§1.1).
    pub joins: Vec<Join>,
}

/// One join of a FROM item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Join {
    /// The join's range-table entry.
    pub rte: usize,
    /// The join's ON condition, coerced to boolean, when it has one.
    pub on: Option<Expr>,
    /// A USING or NATURAL join's comparison of each common column, `l = r`
    /// in the order the columns were given: operator calls resolved by §3.5
    /// and recorded with their implementing function (§2.4, §5.1), so that
    /// C-2b's record holds them. Empty for ON and for a join with no
    /// condition.
    pub using: Vec<Expr>,
}

/// One GROUP BY item of a bound SELECT (§2.6).
///
/// A GROUP BY item that is a select item's expression, by position or by an
/// output column's name, is that select item: the group key is a reference
/// to it, by its index in the select list, and not a second copy of its
/// expression. PG17's group clause shares the targetlist entry
/// (`findTargetlistEntrySQL92` gives it and transforms nothing again), so
/// one expression is the group key and the output column. The binder binds
/// such an item once, in the select list, which it binds before GROUP BY
/// (card C-2n, D-4), and the group key refers to it (card C-2l). A copy
/// instead made each grouped level of a tower of nested grouped queries hold
/// the level below it twice, so a bound statement grew as 2^depth in nodes,
/// in the walks over it and in memory, from a statement linear in its text
/// (verdict C-2i's ESCALATE E1: 917,498 nodes at depth 16, 14,680,058 at
/// depth 20). With the reference the statement holds each level once, and
/// every walk over it, `privileges::record`'s included, is linear in the
/// statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupKey {
    /// The select item at `item` of [`BoundSelect::select_list`]: the group
    /// key and the output column are one expression, read by the walks once,
    /// at the group key's place. `ty` is the type the item's expression had
    /// when GROUP BY referred to it: the type the level groups by, whose equality
    /// the record holds (§5.1). It is kept because a query's outputs are
    /// coerced after they are bound, to a set operation's common types (§3.6)
    /// or an INSERT's target columns (§3.8), and the level still groups by
    /// the expression as bound: PG17's leaf groups by its own output column
    /// and the coercion stands above it, so 17.11 checks the leaf's
    /// `int4eq` for `SELECT i FROM tv GROUP BY 1 UNION SELECT c FROM t` and
    /// the step's `int8eq` besides.
    SelectItem {
        /// The select item's index.
        item: usize,
        /// The type of the item's expression as GROUP BY referred to it.
        ty: PgType,
    },
    /// An expression of GROUP BY's own: an input column's reference, or
    /// another expression that is no select item's.
    Expr(Expr),
}

/// A bound SELECT: one query level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundSelect {
    /// The FROM items.
    pub from: Vec<FromItem>,
    /// The WHERE clause, coerced to boolean.
    pub where_clause: Option<Expr>,
    /// The GROUP BY items (§2.6): a select item's expression as a reference
    /// to that item, any other as an expression ([`GroupKey`]).
    pub group_by: Vec<GroupKey>,
    /// What the comparison of two subqueries found of each of these (card C-2s, D-9).
    pub(crate) group_numbers: Vec<Numbered>,
    /// The entry and attribute number of each group key's expression that is
    /// a column reference, as its `Head::Column` carries them: a plain
    /// column's, or a reference to a join's merged column's (card C-2k, D-1;
    /// verdict C-2k, R1). A reference's entry groups no plain column by
    /// itself: the grouping check equates the reference with its expansion.
    /// A key that refers to a select item ([`GroupKey::SelectItem`]) holds no
    /// `Head::Column` itself: its entry is read off the item's expression
    /// (card C-2l).
    pub group_columns: Vec<(usize, u16)>,
    /// The HAVING clause, coerced to boolean.
    pub having: Option<Expr>,
    /// The select list.
    pub select_list: Vec<SelectItem>,
    /// `DISTINCT`.
    pub distinct: bool,
    /// The type of each output column as DISTINCT compares it, empty without
    /// DISTINCT: the select list's own, before a set operation (§3.6) or an INSERT
    /// (§3.8) coerces the outputs, as [`GroupKey::SelectItem`]'s `ty` is (card C-2w).
    pub distinct_types: Vec<PgType>,
    /// The level's index in the statement's stack of levels.
    pub level: usize,
    /// The output columns, in order (§1.1 item 4).
    pub outputs: Vec<OutputColumn>,
    /// Whether an aggregate belongs to this level (§2.6).
    pub has_aggregate: bool,
    /// The ORDER BY items that belong to this level, moved to the query.
    pub(crate) order_by: Vec<SortKey>,
}

/// A bound VALUES list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundValues {
    /// The rows, each with the same number of expressions.
    pub rows: Vec<Vec<Expr>>,
    /// The output columns, `column1`, `column2`, ...
    pub outputs: Vec<OutputColumn>,
}

/// A set operation (docs/C-2-binder.md §3.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOperator {
    /// `UNION`.
    Union,
    /// `INTERSECT`.
    Intersect,
    /// `EXCEPT`.
    Except,
}

/// One step of a chain of set operations: its operator and its right operand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetOp {
    /// `UNION`, `INTERSECT` or `EXCEPT`.
    pub operator: SetOperator,
    /// `ALL`.
    pub all: bool,
    /// The step's right operand.
    pub right: Box<SetExpr>,
    /// The common type of each output column after this step (§3.6), which
    /// every operand so far was coerced to; the equality of a step that is
    /// not UNION ALL is that of these (§5.1).
    pub common_types: Vec<PgType>,
}

/// The body of a query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetExpr {
    /// A SELECT.
    Select(Box<BoundSelect>),
    /// A VALUES list.
    Values(BoundValues),
    /// A parenthesized query, with its own ORDER BY and LIMIT.
    Query(Box<BoundQuery>),
    /// A chain of set operations, left to right: `first`, then each step's
    /// operator applied to the result so far and the step's right operand.
    /// The chain is flat, so a long one is not deep (B6).
    SetOperation {
        /// The leftmost operand.
        first: Box<SetExpr>,
        /// The steps, left to right.
        rest: Vec<SetOp>,
    },
}

/// A bound query: a body with its ORDER BY, LIMIT and locking clauses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundQuery {
    /// The query's body.
    pub body: SetExpr,
    /// The output columns, in order (§1.1 item 4).
    pub outputs: Vec<OutputColumn>,
    /// The ORDER BY items.
    pub order_by: Vec<SortKey>,
    /// The LIMIT count, coerced to bigint.
    pub limit: Option<Expr>,
    /// The OFFSET count, coerced to bigint.
    pub offset: Option<Expr>,
    /// `FETCH ... WITH TIES`.
    pub with_ties: bool,
    /// The row-locking clauses, each on the relations it names. When the
    /// query is a FROM subquery, these are also the locks a clause of the
    /// level above pushed down into it, so that a relation is locked in the
    /// query that owns it (§4, PG17's push-down into subqueries).
    pub locks: Vec<RowLock>,
}

/// An assignment of a column: an UPDATE's SET, or ON CONFLICT DO UPDATE's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    /// The assigned column's attribute number in the target.
    pub attno: u16,
    /// The assigned expression, coerced to the column's type.
    pub value: Expr,
}

/// ON CONFLICT (docs/C-2-binder.md §3.8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    /// The conflict target's columns, by attribute number.
    pub target_columns: Vec<u16>,
    /// What to do.
    pub action: ConflictAction,
}

/// ON CONFLICT's action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictAction {
    /// `DO NOTHING`.
    DoNothing,
    /// `DO UPDATE SET ... [WHERE ...]`.
    DoUpdate {
        /// The assigned columns and their values.
        assignments: Vec<Assignment>,
        /// The WHERE clause, coerced to boolean.
        where_clause: Option<Expr>,
    },
}

/// An INSERT's target and conflict clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Insert {
    /// The target's range-table entry.
    pub target: usize,
    /// The target columns, by attribute number; the first n of the table
    /// when no list was written.
    pub columns: Vec<u16>,
    /// `DEFAULT VALUES`: no source.
    pub default_values: bool,
    /// `ON CONFLICT`, when written.
    pub conflict: Option<Conflict>,
}

/// An UPDATE's target, assignments and FROM items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Update {
    /// The target's range-table entry.
    pub target: usize,
    /// The SET assignments.
    pub assignments: Vec<Assignment>,
    /// The FROM items, their joins included: each join's ON condition and
    /// USING comparisons (§5.1).
    pub from: Vec<FromItem>,
}

/// A DELETE's target and USING items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delete {
    /// The target's range-table entry.
    pub target: usize,
    /// The USING items, their joins included, as [`Update::from`]'s.
    pub using: Vec<FromItem>,
}

/// A bound statement (docs/C-2-binder.md §1.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundStatement {
    /// The statement's kind.
    pub kind: StatementKind,
    /// The range table.
    pub range_table: Vec<Rte>,
    /// The statement's query: a SELECT's; an INSERT's source, when it has one.
    pub query: Option<BoundQuery>,
    /// An UPDATE's or a DELETE's WHERE clause, coerced to boolean.
    pub where_clause: Option<Expr>,
    /// An INSERT's, UPDATE's or DELETE's RETURNING list.
    pub returning: Vec<SelectItem>,
    /// The output columns: the query's, or RETURNING's.
    pub outputs: Vec<OutputColumn>,
    /// The INSERT, when the statement is one.
    pub insert: Option<Insert>,
    /// The UPDATE, when the statement is one.
    pub update: Option<Update>,
    /// The DELETE, when the statement is one.
    pub delete: Option<Delete>,
    /// The types of `$1` … `$n`, every one determined (§1.1 item 5).
    pub param_types: Vec<u32>,
    /// The NOTICEs and WARNINGs of binding (§2.1, §3.1).
    pub notices: Vec<Notice>,
    /// The effective search path the statement was bound with (§1.1 item 6).
    pub effective_path: Vec<SchemaId>,
    /// The catalog version it read.
    pub catalog_version: u64,
    /// The privilege record (§1.1 item 6, §5.1; card C-2b): what the
    /// statement needs on each relation and of each function, for no role in
    /// particular. Made by [`crate::privileges::record`] from the statement and
    /// the catalog's rows, at the end of binding, and checked against the role
    /// current at
    /// each execution by [`crate::privileges::check`].
    pub privileges: PrivRecord,
    /// The role it was bound as.
    pub role: String,
    /// The `search_path` setting it was bound with.
    pub search_path: String,
}

impl BoundQuery {
    /// Visit every expression node of the query, the subqueries of its
    /// expressions included, each once, parent before children, by iteration
    /// over the expression chains (B6). The query's own nesting bounds the
    /// recursion into subqueries and set operations. The queries of FROM
    /// subqueries are entries of the range table, not parts of the query's
    /// expressions: [`BoundStatement::for_each_expr`] visits them.
    pub fn for_each_expr(&self, f: &mut dyn FnMut(&Expr)) {
        let mut roots = Vec::new();
        push_query_roots(self, &mut roots);
        for root in roots {
            root.for_each(&mut |expr| {
                f(expr);
                for subquery in &expr.subqueries {
                    subquery.query.for_each_expr(f);
                }
            });
        }
    }

    /// The output columns, in order.
    pub fn outputs(&self) -> &[OutputColumn] {
        &self.outputs
    }

    /// The expression of an ORDER BY key of this query (card C-2m): the
    /// key's own, or for a reference its select item's, which stands in the
    /// one SELECT the body is. `None` for a reference past the select list or
    /// over a body that is not one SELECT, which no bound statement holds.
    pub fn order_key<'a>(&'a self, key: &'a OrderKey) -> Option<&'a Expr> {
        match key {
            OrderKey::Expr(expr) => Some(expr),
            OrderKey::SelectItem { item, .. } => match &self.body {
                SetExpr::Select(select) => select.select_list.get(*item).map(|item| &item.expr),
                SetExpr::Values(_) | SetExpr::Query(_) | SetExpr::SetOperation { .. } => None,
            },
        }
    }
}

/// Push every expression root that is directly in a query (not in a
/// subquery of an expression: the visitor descends into those). An ORDER BY
/// key that refers to a select item is no root: the item is one already, in
/// the body (card C-2m).
pub(crate) fn push_query_roots<'a>(query: &'a BoundQuery, roots: &mut Vec<&'a Expr>) {
    push_set_roots(&query.body, roots);
    for key in &query.order_by {
        if let OrderKey::Expr(expr) = &key.key {
            roots.push(expr);
        }
    }
    if let Some(limit) = &query.limit {
        roots.push(limit);
    }
    if let Some(offset) = &query.offset {
        roots.push(offset);
    }
}

fn push_set_roots<'a>(body: &'a SetExpr, roots: &mut Vec<&'a Expr>) {
    match body {
        SetExpr::Select(select) => {
            for_each_select_root(select, &mut |_, expr| roots.push(expr));
        }
        SetExpr::Values(values) => {
            for row in &values.rows {
                roots.extend(row.iter());
            }
        }
        SetExpr::Query(query) => push_query_roots(query, roots),
        SetExpr::SetOperation { first, rest } => {
            push_set_roots(first, roots);
            for step in rest {
                push_set_roots(&step.right, roots);
            }
        }
    }
}

/// Where a root of a SELECT's own clauses stands in its level: what decides
/// the place the privilege record's walk gives it (card C-2l: the one order
/// of a SELECT's roots, shared by the crate's walks).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SelectRoot {
    /// The WHERE clause.
    Where,
    /// A GROUP BY item.
    GroupKey,
    /// The HAVING clause.
    Having,
    /// A select-list item that no GROUP BY item refers to.
    Item,
    /// An ORDER BY item of the level that is an expression, no select item
    /// (card C-2m).
    OrderKey,
    /// A join's ON condition.
    JoinOn,
    /// A USING or NATURAL join's comparison.
    Using,
}

impl BoundSelect {
    /// The expression of a group key: the select item's for a reference,
    /// the key's own otherwise. `None` for a reference past the select list,
    /// which no bound statement holds: every walk skips such a key. The key is
    /// of `self`'s `group_by`, so the expression lives as long as either.
    pub fn group_key<'a>(&'a self, key: &'a GroupKey) -> Option<&'a Expr> {
        match key {
            GroupKey::SelectItem { item, .. } => self.select_list.get(*item).map(|item| &item.expr),
            GroupKey::Expr(expr) => Some(expr),
        }
    }

    /// The group keys' expressions, in GROUP BY's order: each key's as
    /// [`BoundSelect::group_key`] gives it.
    pub fn group_keys(&self) -> impl Iterator<Item = &Expr> {
        self.group_by.iter().filter_map(|key| self.group_key(key))
    }

    /// Whether a GROUP BY item is the select item at `item` of the select
    /// list, so that the item is the group key itself.
    pub fn is_group_key(&self, item: usize) -> bool {
        self.group_by
            .iter()
            .any(|key| matches!(key, GroupKey::SelectItem { item: at, .. } if *at == item))
    }
}

/// Visit every expression root that is directly in a SELECT (not in a
/// subquery of an expression: the visitor descends into those), each once,
/// in the order the walks make: WHERE, GROUP BY, HAVING, the select list,
/// the level's ORDER BY items that are expressions, then each join's ON
/// condition and USING comparisons. An ORDER BY item that refers to a select
/// item is visited as that item alone (card C-2m). A select item a GROUP BY
/// item refers to
/// ([`GroupKey::SelectItem`]) is one expression, the group key: it is
/// visited once, at the group key's place (at the first key that names it,
/// when two do), though the binder bound it with the select list (card C-2n,
/// D-4), and not again as a select-list item. So every node of a bound statement is one of exactly one root, and
/// the record's walk (§5.1's order of first use) meets each function where it
/// met the first of the two copies a group key used to be (card C-2l).
pub(crate) fn for_each_select_root<'a>(
    select: &'a BoundSelect,
    f: &mut dyn FnMut(SelectRoot, &'a Expr),
) {
    if let Some(expr) = &select.where_clause {
        f(SelectRoot::Where, expr);
    }
    // The select items the keys refer to, each once, at the first key that
    // names it.
    let mut referred = vec![false; select.select_list.len()];
    for key in &select.group_by {
        if let GroupKey::SelectItem { item, .. } = key
            && let Some(seen) = referred.get_mut(*item)
        {
            if *seen {
                continue;
            }
            *seen = true;
        }
        if let Some(expr) = select.group_key(key) {
            f(SelectRoot::GroupKey, expr);
        }
    }
    if let Some(expr) = &select.having {
        f(SelectRoot::Having, expr);
    }
    // The select list, an item a key refers to excepted: that one was met
    // at its key's place above. `referred` is as long as the list.
    for (item, entry) in select.select_list.iter().enumerate() {
        if !referred[item] {
            f(SelectRoot::Item, &entry.expr);
        }
    }
    for key in &select.order_by {
        if let OrderKey::Expr(expr) = &key.key {
            f(SelectRoot::OrderKey, expr);
        }
    }
    for item in &select.from {
        for join in &item.joins {
            if let Some(on) = &join.on {
                f(SelectRoot::JoinOn, on);
            }
            for comparison in &join.using {
                f(SelectRoot::Using, comparison);
            }
        }
    }
}

/// Visit an expression and the subqueries below it.
fn visit_with_subqueries(expr: &Expr, f: &mut dyn FnMut(&Expr)) {
    expr.for_each(&mut |e| {
        f(e);
        for subquery in &e.subqueries {
            subquery.query.for_each_expr(f);
        }
    });
}

impl BoundStatement {
    /// Visit every expression node of the statement, subqueries included,
    /// each once, parent before children, by iteration over the expression
    /// chains (B6): the statement's query and clauses, the joins of an
    /// UPDATE's FROM items and a DELETE's USING items (their ON conditions
    /// and USING comparisons), then each FROM subquery's query, by
    /// range-table order (§5.1: every column the statement reads).
    pub fn for_each_expr(&self, f: &mut dyn FnMut(&Expr)) {
        if let Some(query) = &self.query {
            query.for_each_expr(f);
        }
        if let Some(expr) = &self.where_clause {
            visit_with_subqueries(expr, f);
        }
        for item in &self.returning {
            visit_with_subqueries(&item.expr, f);
        }
        if let Some(update) = &self.update {
            for assignment in &update.assignments {
                visit_with_subqueries(&assignment.value, f);
            }
        }
        if let Some(conflict) = self
            .insert
            .as_ref()
            .and_then(|insert| insert.conflict.as_ref())
            && let ConflictAction::DoUpdate {
                assignments,
                where_clause,
            } = &conflict.action
        {
            for assignment in assignments {
                visit_with_subqueries(&assignment.value, f);
            }
            if let Some(expr) = where_clause {
                visit_with_subqueries(expr, f);
            }
        }
        // The joins of an UPDATE's FROM items and of a DELETE's USING items:
        // each join's ON condition and USING comparisons, with their
        // subqueries, as a SELECT's (`push_set_roots`).
        for join in self.dml_joins() {
            if let Some(on) = &join.on {
                visit_with_subqueries(on, f);
            }
            for comparison in &join.using {
                visit_with_subqueries(comparison, f);
            }
        }
        // Each FROM subquery's query, once: it is an entry of the range
        // table, never a part of another query's expressions.
        for rte in &self.range_table {
            if let RteKind::Subquery { query } = &rte.kind {
                query.for_each_expr(f);
            }
        }
    }

    /// The joins of an UPDATE's FROM items and of a DELETE's USING items, in
    /// FROM order: the ON conditions and USING comparisons that no query of
    /// the statement holds (§5.1; card C-2c, D-5). Empty for every other
    /// statement, and for an UPDATE or a DELETE without such an item.
    pub(crate) fn dml_joins(&self) -> impl Iterator<Item = &Join> {
        let items: &[FromItem] = match (self.update.as_ref(), self.delete.as_ref()) {
            (Some(update), None) => &update.from,
            (None, Some(delete)) => &delete.using,
            _ => &[],
        };
        items.iter().flat_map(|item| item.joins.iter())
    }

    /// Every column reference of the statement, in the order
    /// [`BoundStatement::for_each_expr`] visits it: its range-table entry,
    /// attribute number, name and clause.
    pub fn column_refs(&self) -> Vec<(usize, u16, String, Clause)> {
        let mut refs = Vec::new();
        self.for_each_expr(&mut |expr| {
            if let Head::Column {
                rte,
                attno,
                name,
                clause,
            } = &expr.head
            {
                refs.push((*rte, *attno, name.clone(), *clause));
            }
        });
        refs
    }
}
