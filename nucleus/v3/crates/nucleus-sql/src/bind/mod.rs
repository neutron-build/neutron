//! The binder (card C-2a; docs/C-2-binder.md §1.1).
//!
//! Invariant owned: **the binding pass**. [`bind`] takes one statement as the
//! parse step produced it and the session's input, and returns one error or
//! a [`BoundStatement`]. The surface pass runs first and refuses every form
//! outside §4 with no catalog call; the binder then walks the statement and
//! resolves names, types and coercion in PG 17.11's transform order (card
//! C-2a T-8; card C-2n, D-4): FROM, select list, WHERE, HAVING, ORDER BY,
//! GROUP BY, DISTINCT, OFFSET, LIMIT, locks. Every walk of the
//! parse tree follows an operator chain by iteration (B6), and no message
//! formats a parse-tree value (B7). Binding consults privileges for schema
//! USAGE only, in [`name`] (§5.3), and ends with the statement's privilege
//! record, a function of the bound statement and the catalog's rows, for no
//! role (§5.1, P1, P4; card C-2h, D-1).
//!
//! The modules: [`name`] (§2.1 to §2.3), [`coerce`] (§3.3, §3.4), [`resolve`]
//! (§3.5), [`common`] (§3.6), [`expr`] (§3.2, §3.3 and the spine walk),
//! [`query`] (§2.4 to §2.6, §4's queries) and [`dml`] (§3.8).

pub mod coerce;
pub mod common;
pub mod dml;
pub mod expr;
pub mod group;
pub mod name;
pub mod query;
pub mod resolve;

use std::collections::BTreeMap;

use sqlparser::ast::{ObjectName, Statement};

use crate::catalog::{Catalog, PgType, SchemaId, TypeRow};
use crate::error::{BindError, Notice};
use crate::statement::{
    BoundQuery, BoundStatement, Clause, ConflictAction, Expr, FromItem, GroupKey, Head, OrderKey,
    OutputColumn, Rte, RteColumn, RteKind, SetExpr, Written,
};
use crate::types;

pub use name::effective_path;

/// The most entries a query's target list has: PG17's
/// `MaxTupleAttributeNumber` (card C-2m, D-5).
pub(crate) const MAX_TARGET_LIST: usize = 1664;

/// What a session gives the binder (docs/C-2-binder.md §1.1): its current
/// role, current database, `search_path` setting and catalog snapshot, and,
/// for a prepared statement, the parameter types the client gave.
pub struct BindInput<'a> {
    /// The current role.
    pub role: &'a str,
    /// The current database: a three-part name must name it (§2.2).
    pub database: &'a str,
    /// The `search_path` setting's text; the default is `"$user", public`.
    pub search_path: &'a str,
    /// The catalog snapshot, read only through [`Catalog`] (B1).
    pub catalog: &'a dyn Catalog,
    /// The types of `$1` … `$n` the client gave; 0 means unspecified, and
    /// a parameter past the list's end is unspecified.
    pub param_types: &'a [u32],
}

/// One FROM item of a query level (§2.4): its columns, and the inputs a
/// qualified name reaches through it.
pub(crate) struct Item {
    /// The item's latest range-table entry: its relation, subquery, or the
    /// last join.
    pub rte: usize,
    /// The item's own name as an input, when it has one: its alias, else its
    /// relation's name; `None` for an unaliased subquery or a join.
    pub exposed: Option<String>,
    /// The relation's own name when `exposed` is an alias of it.
    pub rel_name: Option<String>,
    /// The relation it is, by schema and name, when it is a catalog relation,
    /// aliased or not: what a reference of three or four parts matches
    /// (§2.4). `None` for a subquery, `excluded` or a join.
    pub relation: Option<(SchemaId, String)>,
    /// The columns an unqualified name or `*` sees, in order.
    pub cols: Vec<JoinColumn>,
    /// Every input a qualified name reaches through this item, in order: the
    /// item itself, or both inputs of each of its joins (§2.4: a join's
    /// inputs stay reachable by their names).
    pub names: Vec<NamedInput>,
    /// The item's first relation's entry.
    pub base: usize,
    /// The joins applied so far, each with its ON condition or its comparison:
    /// the left input's, then a parenthesized right input's own, then the join
    /// of the two (§5.1; card C-2d, follow-up C-2c-F1).
    pub joins: Vec<crate::statement::Join>,
}

/// A column an item exposes: its name and where it lives.
#[derive(Debug, Clone)]
pub(crate) struct JoinColumn {
    /// The column's name, after §2.1.
    pub name: String,
    /// Where the column lives.
    pub source: ColumnSource,
}

/// Where an item's column lives.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ColumnSource {
    /// A column of the range-table entry `rte`, attribute `attno`.
    Plain { rte: usize, attno: u16 },
    /// A USING or NATURAL join's merged column (§2.4): its entry in
    /// [`Binder::merges`].
    Merged { merged: usize },
}

/// A USING or NATURAL join's merged column (§2.4, draft 3): the column an
/// unqualified name or `*` reaches. Plain data in the binder's flat list
/// [`Binder::merges`], where a copy holds the index of the merged column it
/// reads: a chain of joins each reading the one inside it stays flat here, and
/// a copy that is another join's merged column is a reference to that column
/// (card C-2k, D-1), and
/// the expression it reads is built by iteration where the column is
/// referenced (B6), so its conversion is in the bound statement exactly where
/// the merged column is read (§5.1, §8 O-8). A merged column that is one
/// unconverted plain column is that column wherever it is read ([`MergedColumn::plain`]; verdict C-2k, R1).
#[derive(Debug, Clone)]
pub(crate) struct MergedColumn {
    /// The join whose merged column it is: that join's range-table entry.
    pub join: usize,
    /// The left input's copy.
    pub left: ColumnSource,
    /// The right input's copy.
    pub right: ColumnSource,
    /// The common column's name, after §2.1: what a reference to this merged
    /// column carries (§1.1; card C-2k, D-1).
    pub name: String,
    /// The merged column's type: §3.6's common type of the copies, and the
    /// common typmod, the copies' when both are of the common type with the
    /// same typmod, else −1.
    pub ty: PgType,
    /// Which copy it reads, by join kind.
    pub read: MergedRead,
    /// The column this merged column is, resolved once when the join is
    /// bound: `Some` when the copy it reads is one plain column of the merged
    /// type and typmod, itself or through the merged columns of the joins
    /// below, as a plain column is that table's column wherever it is read
    /// and as PG17's parser keeps the input's Var for it (§1.1; verdict
    /// C-2k, R1). `None` when the merged column is a COALESCE, a conversion
    /// or a relabelling: an enclosing join then reads it as a reference to
    /// this join's entry (card C-2k, D-1).
    pub plain: Option<(usize, u16)>,
}

/// Which copy of a USING or NATURAL join's common column the merged column
/// reads (§2.4). A copy that is not already of the merged column's type is
/// converted to the common type, or relabelled to typmod −1 when only its
/// typmod differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MergedRead {
    /// The left copy: INNER's when the right one needs a change or neither
    /// does, and LEFT's.
    Left,
    /// The right copy: INNER's when only the left one needs a change, and
    /// RIGHT's.
    Right,
    /// A COALESCE over both copies, null only where both are: FULL's.
    Coalesce,
}

/// An input a qualified name can reach (§2.4): a relation, an aliased
/// subquery, or `excluded`. A join's inputs stay reachable by their names
/// after they are joined.
#[derive(Clone)]
pub(crate) struct NamedInput {
    /// The input's first range-table entry: the order of §2.4's errors.
    pub rte: usize,
    /// The alias, else the relation's name.
    pub exposed: String,
    /// The relation's own name when `exposed` is an alias of it.
    pub rel_name: Option<String>,
    /// The relation it is, by schema and name, when it is a catalog relation.
    pub relation: Option<(SchemaId, String)>,
    /// The input's own columns.
    pub cols: Vec<JoinColumn>,
}

pub(crate) struct Level {
    /// The FROM items, in order.
    pub items: Vec<Item>,
    /// The inputs a qualified name can reach, in order.
    pub names: Vec<NamedInput>,
    /// Whether an aggregate belongs to this level (§2.6).
    pub has_aggregate: bool,
    /// The output columns of the body whose ORDER BY expression this level
    /// is the namespace of, as the level's one input (card C-2f, D-9 (b),
    /// (c)): a bare name of them binds here, as a reference that is no
    /// relation's. So are the columns of a VALUES list whose OFFSET and LIMIT are
    /// bound (card C-2p, D-2). Empty for every other level.
    pub outputs: Vec<OutputColumn>,
    /// The clause an aggregate that belongs to this level is refused in, 42803, as
    /// §2.6 names it: that of the last subquery bound in a clause of this level,
    /// `None` where the clause may hold one, since an aggregate written in the
    /// subquery may belong here (card C-2s, D-1); and OFFSET, then LIMIT, while the
    /// counts of the level's own query are bound (card C-2p, D-3).
    pub place: Option<&'static str>,
}

/// What keeps a level's items from being seen from the level above it
/// (§2.4). The level is in [`Binder::barriers`] while the inner scope binds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Barrier {
    /// A subquery in FROM never sees its siblings; a reference to one is
    /// told of LATERAL.
    Subquery,
    /// A join's ON condition sees the join's two inputs, never the other
    /// items of its FROM clause.
    JoinOn,
}

/// The binder's state for one statement.
pub(crate) struct Binder<'a> {
    /// The catalog snapshot.
    pub(crate) cat: &'a dyn Catalog,
    /// The session's input.
    pub(crate) input: &'a BindInput<'a>,
    /// The effective search path (§2.3).
    pub(crate) path: Vec<SchemaId>,
    /// The type of each parameter given or written so far, by its number from
    /// 1; 0 while undetermined. A map, so that no parameter's number sizes
    /// anything (card C-2m, D-4).
    pub(crate) param_types: BTreeMap<usize, u32>,
    /// The NOTICEs and WARNINGs so far.
    pub(crate) notices: Vec<Notice>,
    /// The range table.
    pub(crate) rte: Vec<Rte>,
    /// The stack of open query levels; the last is the innermost.
    pub(crate) levels: Vec<Level>,
    /// For each level whose items the scopes inside it cannot see, what
    /// keeps them (§2.4).
    pub(crate) barriers: Vec<(usize, Barrier)>,
    /// The catalog rows of the relation entries, by entry.
    pub(crate) relations: Vec<(usize, crate::catalog::Relation)>,
    /// The USING or NATURAL joins' merged columns (§2.4), by [`ColumnSource::Merged`]'s index.
    pub(crate) merges: Vec<MergedColumn>,
    /// For each range-table entry, by index: where a USING or NATURAL join's
    /// merged columns begin in [`Binder::merges`], `None` for every other
    /// entry. They follow one another in the order of the join's `using`
    /// list, which is the order of the merged columns at the head of the
    /// entry's columns, so a reference to the join's column of a name finds
    /// its merged column by index, never by a scan (verdict C-2k, R1; its
    /// cost note).
    pub(crate) merge_start: Vec<Option<usize>>,
    /// The clause an output expression is bound in: a select list or RETURNING.
    pub(crate) output_clause: Clause,
    /// Whether the query being bound resolves its unknown outputs to text at
    /// its end, after LIMIT (§3.3; card C-2n, D-5). True for a statement's own
    /// query, a subquery and a FROM subquery; false for an operand of a set
    /// operation, whose unknowns the operation's common type resolves (§3.6),
    /// for an INSERT's source query, whose unknowns take their target columns'
    /// types (§3.8), and for a parenthesized body, which the query around it
    /// resolves through the parentheses.
    pub(crate) resolve_unknowns: bool,
    /// The ORDER BY expression of a body that is not one SELECT, while that
    /// expression is being bound, and `None` everywhere else (card C-2e,
    /// follow-up C-2d-F3; D-7, D-8): `bind_output_order` sets it for the
    /// item's binding and restores it after, and `bind_query` clears it for a
    /// subquery of the expression, whose aggregates are its own. Under it an
    /// aggregate is bound without being placed in a level, and `met` records
    /// that one was. So the expression is bound to its end, a fault of its
    /// own is reported first, and `bind_output_order` then fails the item
    /// with `error`, the body's refusal.
    pub(crate) order_refusal: Option<OrderRefusal>,
    /// The range-table entry of an INSERT's target, while the statement's
    /// source is bound (§3.8; card C-2f, NIT-7): an item of the statement's
    /// level there, but no named input of it. A reference to the target by
    /// its name from the source is refused as PG17's `errorMissingRTE`
    /// refuses it, and a bare name that is a column of its item as PG17's
    /// `errorMissingColumn` does, with the DETAIL (card C-2i, D-7 (a)).
    /// Where this is `None`, the target's name reaches it instead: inside
    /// DO UPDATE's SET and WHERE (`bind_conflict`) and in RETURNING (card
    /// C-2i, D-7 (b)). `None` everywhere else.
    pub(crate) insert_target: Option<usize>,
    /// The level of the SELECT bound last, closed (card C-2p, D-2): what its
    /// FROM items expose, the joins gone into the bound statement. An inner
    /// query ends before the one around it, so after a body that is one SELECT
    /// it is that SELECT's, and `bind_query_inner` takes it there, after every
    /// body, to open it again for OFFSET and LIMIT.
    pub(crate) closed_level: Option<Level>,
    /// How many entries a row-locking clause has marked (`Binder::mark_lock`; card
    /// C-2s, D-9).
    pub(crate) lock_marks: usize,
}

/// What the binder carries while the ORDER BY expression of a body that is
/// not one SELECT is bound (card C-2e, follow-up C-2d-F3).
pub(crate) struct OrderRefusal {
    /// The body's refusal: the set operation's 0A000, or §4's 0A000 for an
    /// aggregate over a VALUES list; a parenthesized query's clause is its
    /// own (card C-2f, D-9 (a)).
    pub(crate) error: BindError,
    /// Whether an aggregate was met in the expression.
    pub(crate) met: bool,
}

impl OrderRefusal {
    /// The item's refusal, when it fails: a set operation refuses every key
    /// that is not one bare output column, and a VALUES list refuses the item
    /// when it holds an aggregate of its level, one written in it or one its
    /// subquery placed there over an output column (card C-2f, D-9 (c); card
    /// C-2i, D-4).
    fn failure(self, set_operation: bool, bare_output_column: bool) -> Option<BindError> {
        (self.met || (set_operation && !bare_output_column)).then_some(self.error)
    }
}

/// 0A000 `not supported yet: %s`.
pub(crate) fn not_supported(form: impl Into<String>) -> BindError {
    BindError::NotSupported {
        form: form.into(),
        hint: None,
    }
}

/// Bind one statement (card C-2a, Work 1; docs/C-2-binder.md §1.1).
pub fn bind(statement: &Statement, input: &BindInput<'_>) -> Result<BoundStatement, BindError> {
    crate::surface::check(statement)?;
    let path = effective_path(input);
    // Every type the client gave, one left unspecified (0) included. A type
    // given as `unknown` is unspecified too (card C-2n, D-3).
    let given: BTreeMap<usize, u32> = (1..)
        .zip(input.param_types.iter().map(|&oid| match oid {
            types::UNKNOWN => 0,
            oid => oid,
        }))
        .collect();
    let binder = Binder {
        cat: input.catalog,
        input,
        path,
        param_types: given,
        notices: Vec::new(),
        rte: Vec::new(),
        levels: Vec::new(),
        barriers: Vec::new(),
        relations: Vec::new(),
        merges: Vec::new(),
        merge_start: Vec::new(),
        output_clause: Clause::SelectList,
        resolve_unknowns: true,
        order_refusal: None,
        insert_target: None,
        closed_level: None,
        lock_marks: 0,
    };
    let cat = binder.cat;
    let mut bound = binder.bind_statement(statement)?;
    // §1.1 item 6, §5.1: the privilege record, a function of the bound statement
    // and the catalog's rows, for no role (card C-2h, D-1), made once here, at
    // the end of binding. Binding consults
    // privileges for nothing but schema USAGE (§5.3, in `name`): the record
    // is checked against the role current at each execution, by the caller.
    bound.privileges = crate::privileges::record(&bound, cat);
    Ok(bound)
}

impl<'a> Binder<'a> {
    /// The innermost level's index.
    pub(crate) fn level(&self) -> usize {
        self.levels.len().saturating_sub(1)
    }

    /// Push a new, empty query level.
    pub(crate) fn push_level(&mut self) -> usize {
        self.levels.push(Level {
            items: Vec::new(),
            names: Vec::new(),
            has_aggregate: false,
            outputs: Vec::new(),
            place: None,
        });
        self.levels.len() - 1
    }

    /// Pop the innermost query level.
    pub(crate) fn pop_level(&mut self) {
        self.levels.pop();
    }

    /// A schema's id, or `None`.
    pub(crate) fn schema(&self, name: &str) -> Option<SchemaId> {
        self.cat.namespace(name)
    }

    /// The attribute number of a target relation's column, by name (§3.8).
    pub(crate) fn target_column(
        &self,
        rte: usize,
        name: &str,
        exposed: &str,
    ) -> Result<u16, BindError> {
        match self.rte[rte].columns.iter().find(|c| c.name == name) {
            Some(column) => Ok(column.attno),
            None => Err(BindError::ColumnOfRelationNotFound {
                column: name.to_owned(),
                relation: exposed.to_owned(),
            }),
        }
    }

    /// A type's catalog row, else the doc's table (types.rs).
    pub(crate) fn type_row(&self, oid: u32) -> Option<TypeRow> {
        types::type_row(self.cat.type_of(oid), oid)
    }

    /// A type's category letter; `'X'` when nobody has a row for it.
    pub(crate) fn category(&self, oid: u32) -> char {
        self.type_row(oid).map(|r| r.category).unwrap_or('X')
    }

    /// Whether a type is preferred in its category.
    pub(crate) fn preferred(&self, oid: u32) -> bool {
        self.type_row(oid).is_some_and(|r| r.preferred)
    }

    /// Add a range-table entry at the innermost level and give its index.
    pub(crate) fn add_rte(
        &mut self,
        kind: RteKind,
        exposed: Option<String>,
        columns: Vec<RteColumn>,
    ) -> usize {
        let level = self.level();
        self.rte.push(Rte {
            kind,
            exposed,
            columns,
            level,
            written: Written::default(),
        });
        self.rte.len() - 1
    }

    /// Add a FROM item to the innermost level, after §2.4's duplicate rule.
    pub(crate) fn add_item(&mut self, item: Item) -> Result<(), BindError> {
        let level = self.level();
        self.levels[level].items.push(item);
        Ok(())
    }

    /// What keeps the items of `level` from being seen from the scopes inside
    /// it, when something does (§2.4).
    pub(crate) fn barrier(&self, level: usize) -> Option<Barrier> {
        self.barriers
            .iter()
            .rev()
            .find(|(l, _)| *l == level)
            .map(|(_, barrier)| *barrier)
    }

    /// Register an input's name at the innermost level: two items of one
    /// level with one exposed name fail (§2.4, PG17 `checkNameSpaceConflicts`),
    /// unless both are relations with no alias and are different relations:
    /// then a qualifier they share is ambiguous when it is used.
    pub(crate) fn register_name(&mut self, input: NamedInput) -> Result<(), BindError> {
        let level = self.level();
        let unaliased_relation =
            |input: &NamedInput| input.relation.is_some() && input.rel_name.is_none();
        let repeated = self.levels[level].names.iter().any(|other| {
            other.exposed == input.exposed
                && !(unaliased_relation(other)
                    && unaliased_relation(&input)
                    && other.relation != input.relation)
        });
        if repeated {
            return Err(BindError::TableNameRepeated(input.exposed));
        }
        self.levels[level].names.push(input);
        Ok(())
    }

    /// Register every input a FROM factor reaches, each by its name.
    pub(crate) fn register_factor(&mut self, item: &Item) -> Result<(), BindError> {
        for input in &item.names {
            self.register_name(input.clone())?;
        }
        Ok(())
    }

    /// Give a parameter its type: the first type it is coerced to (§3.3). Its
    /// one caller, `coerce`'s arm for a parameter, gives one only to a
    /// parameter that has none, so no type is ever replaced (card C-2n, D-1).
    pub(crate) fn set_param_type(&mut self, index: usize, oid: u32) {
        self.param_types.insert(index, oid);
    }

    /// Count parameter `$index` as written: it has an entry, 0 while
    /// undetermined (§3.3; one entry whatever its number, card C-2m).
    pub(crate) fn note_param(&mut self, index: usize) {
        self.param_types.entry(index).or_insert(0);
    }

    /// The type a parameter has so far: 0 while undetermined, or not yet
    /// written (§3.3; card C-2m).
    pub(crate) fn param_type(&self, index: usize) -> u32 {
        self.param_types.get(&index).copied().unwrap_or(0)
    }

    /// The type a name points to (§2.2), or `None`: §3.5's step 3 asks
    /// whether a call's name is a type's, by one part the path's and by
    /// two or three its schema's alone. No NOTICE is raised: the cast, if
    /// it is one, binds the name again (§2.1).
    pub(crate) fn type_at(&self, target: &name::Target<'_>) -> Option<u32> {
        match target {
            name::Target::Path(name) => self
                .path
                .iter()
                .find_map(|schema| self.cat.type_named(*schema, name))
                .map(|row| row.oid),
            name::Target::Schema(schema, name) => {
                self.cat.type_named(*schema, name).map(|row| row.oid)
            }
        }
    }

    /// Resolve a `Custom` type name to the type it names (§2.3), for an
    /// output column's name (§2.5): `None` when it names no type. It raises
    /// no NOTICE: binding the cast raised the name's (§2.1).
    pub(crate) fn custom_namer(&self) -> impl FnMut(&ObjectName) -> Option<u32> + '_ {
        move |name| {
            types::name_parts(name)
                .ok()
                .and_then(|parts| self.lookup_type(&parts, &mut Vec::new()).ok())
        }
    }

    /// A NOTICE.
    pub(crate) fn notice(&mut self, notice: Notice) {
        self.notices.push(notice);
    }

    /// The type a written type resolves to (card C-2a, Work 5), a name the
    /// pin does not know as a keyword included (§2.3).
    pub(crate) fn resolve_type(
        &mut self,
        dt: &sqlparser::ast::DataType,
    ) -> Result<PgType, BindError> {
        let resolved = types::resolve_data_type(dt, &mut |parts| self.type_named(parts))?;
        self.notices.extend(resolved.notices);
        Ok(resolved.r#type)
    }

    /// Look a type name up through the catalog (§2.3): absent → 42704.
    fn type_named(&mut self, parts: &[sqlparser::ast::Ident]) -> Result<u32, BindError> {
        let mut notices = Vec::new();
        let oid = self.lookup_type(parts, &mut notices)?;
        self.notices.extend(notices);
        Ok(oid)
    }

    /// [`Binder::type_named`], with the identifiers' NOTICEs (§2.1) delivered
    /// to `notices`: a qualified name is its schema's alone, with one part
    /// the effective path's is searched (§2.2). Absent → 42704
    /// `type "%s" does not exist`, naming a qualified name as written after
    /// §2.1 (`public.int4`, as PG17 does); a missing schema → 3F000 naming
    /// the schema alone, and another database → 0A000 without quotes (§3.1;
    /// card C-2k, D-5).
    fn lookup_type(
        &self,
        parts: &[sqlparser::ast::Ident],
        notices: &mut Vec<Notice>,
    ) -> Result<u32, BindError> {
        let mut folded = Vec::with_capacity(parts.len());
        for part in parts {
            folded.push(name::identifier(part, notices));
        }
        let written = folded.join(".");
        let name_parts = name::NameParts {
            parts: folded,
            written: written.clone(),
        };
        let target = name::resolve_target(self, &name_parts, &mut |_| {
            // The schema is the part before the name, for two or three parts.
            let schema = name_parts
                .parts
                .get(name_parts.parts.len().saturating_sub(2))
                .cloned()
                .unwrap_or_else(|| written.clone());
            BindError::SchemaNotFound(schema)
        })
        .map_err(|error| match error {
            // A type of another database is named as a column reference is, without
            // quotes (§3.1; card C-2k, D-5).
            BindError::CrossDatabase(written) => BindError::CrossDatabaseReference(written),
            other => other,
        })?;
        match target {
            name::Target::Path(name) => {
                for schema in &self.path {
                    if let Some(row) = self.cat.type_named(*schema, name) {
                        return Ok(row.oid);
                    }
                }
                Err(BindError::TypeNotFound(written))
            }
            name::Target::Schema(schema, name) => match self.cat.type_named(schema, name) {
                Some(row) => Ok(row.oid),
                None => Err(BindError::TypeNotFound(written)),
            },
        }
    }

    /// The clause of a `Clause` as §2.6 names the place an aggregate is forbidden.
    pub(crate) fn aggregate_place(clause: Clause) -> Option<&'static str> {
        match clause {
            Clause::Where => Some("WHERE"),
            Clause::JoinOn => Some("JOIN conditions"),
            Clause::GroupBy => Some("GROUP BY"),
            Clause::Values => Some("VALUES"),
            Clause::Set | Clause::ConflictSet => Some("UPDATE"),
            Clause::Limit => Some("LIMIT"),
            // OFFSET names itself, as PG17's `transformLimitClause` does (card C-2f, D-10).
            Clause::Offset => Some("OFFSET"),
            Clause::ConflictWhere => Some("WHERE"),
            // RETURNING names itself, as OFFSET does (§2.6; card C-2k, D-4).
            Clause::Returning => Some("RETURNING"),
            Clause::SelectList | Clause::Having | Clause::OrderBy | Clause::ConflictTarget => None,
        }
    }

    fn bind_statement(self, statement: &Statement) -> Result<BoundStatement, BindError> {
        match statement {
            Statement::Query(query) => self.bind_query_statement(query),
            Statement::Insert(insert) => self.bind_insert(insert),
            Statement::Update(update) => self.bind_update(update),
            Statement::Delete(delete) => self.bind_delete(delete),
            Statement::Analyze { .. } => Err(not_supported("ANALYZE")),
            Statement::Set { .. } => Err(not_supported("SET")),
            Statement::Truncate { .. } => Err(not_supported("TRUNCATE")),
            Statement::Msck { .. } => Err(not_supported("MSCK")),
            Statement::Install { .. } => Err(not_supported("INSTALL")),
            Statement::Load { .. } => Err(not_supported("LOAD")),
            Statement::Directory { .. } => Err(not_supported("COPY")),
            Statement::CopyIntoSnowflake { .. } => Err(not_supported("COPY")),
            Statement::Case { .. } => Err(not_supported("CASE")),
            Statement::If { .. } => Err(not_supported("IF")),
            Statement::While { .. } => Err(not_supported("WHILE")),
            Statement::Raise { .. } => Err(not_supported("RAISE")),
            Statement::Call { .. } => Err(not_supported("CALL")),
            Statement::Copy { .. } => Err(not_supported("COPY")),
            Statement::Open { .. } => Err(not_supported("OPEN")),
            Statement::Close { .. } => Err(not_supported("CLOSE")),
            Statement::CreateView { .. } => Err(not_supported("CREATE VIEW")),
            Statement::CreateTable { .. } => Err(not_supported("CREATE TABLE")),
            Statement::CreateVirtualTable { .. } => Err(not_supported("CREATE VIRTUAL TABLE")),
            Statement::CreateIndex { .. } => Err(not_supported("CREATE INDEX")),
            Statement::CreateRole { .. } => Err(not_supported("CREATE ROLE")),
            Statement::CreateSecret { .. } => Err(not_supported("CREATE SECRET")),
            Statement::CreateServer { .. } => Err(not_supported("CREATE SERVER")),
            Statement::CreateForeignTable { .. } => Err(not_supported("CREATE FOREIGN TABLE")),
            Statement::CreateForeignDataWrapper { .. } => {
                Err(not_supported("CREATE FOREIGN DATA WRAPPER"))
            }
            Statement::CreateUserMapping { .. } => Err(not_supported("CREATE USER MAPPING")),
            Statement::CreatePolicy { .. } => Err(not_supported("CREATE POLICY")),
            Statement::CreateRule { .. } => Err(not_supported("CREATE RULE")),
            Statement::CreateConnector { .. } => Err(not_supported("CREATE CONNECTOR")),
            Statement::CreateOperator { .. } => Err(not_supported("CREATE OPERATOR")),
            Statement::CreateOperatorFamily { .. } => Err(not_supported("CREATE OPERATOR FAMILY")),
            Statement::CreateOperatorClass { .. } => Err(not_supported("CREATE OPERATOR CLASS")),
            Statement::CreateTextSearch { .. } => Err(not_supported("CREATE TEXT SEARCH")),
            Statement::CreateAggregate { .. } => Err(not_supported("CREATE AGGREGATE")),
            Statement::AlterTable { .. } => Err(not_supported("ALTER TABLE")),
            Statement::AlterSchema { .. } => Err(not_supported("ALTER SCHEMA")),
            Statement::AlterIndex { .. } => Err(not_supported("ALTER INDEX")),
            Statement::AlterView { .. } => Err(not_supported("ALTER VIEW")),
            Statement::AlterFunction { .. } => Err(not_supported("ALTER FUNCTION")),
            Statement::AlterType { .. } => Err(not_supported("ALTER TYPE")),
            Statement::AlterCollation { .. } => Err(not_supported("ALTER COLLATION")),
            Statement::AlterOperator { .. } => Err(not_supported("ALTER OPERATOR")),
            Statement::AlterOperatorFamily { .. } => Err(not_supported("ALTER OPERATOR FAMILY")),
            Statement::AlterOperatorClass { .. } => Err(not_supported("ALTER OPERATOR CLASS")),
            Statement::AlterTextSearch { .. } => Err(not_supported("ALTER TEXT SEARCH")),
            Statement::AlterRole { .. } => Err(not_supported("ALTER ROLE")),
            Statement::AlterPolicy { .. } => Err(not_supported("ALTER POLICY")),
            Statement::AlterTrigger { .. } => Err(not_supported("ALTER TRIGGER")),
            Statement::AlterConnector { .. } => Err(not_supported("ALTER CONNECTOR")),
            Statement::AlterSession { .. } => Err(not_supported("ALTER SESSION")),
            Statement::AttachDatabase { .. } => Err(not_supported("ATTACH DATABASE")),
            Statement::AttachDuckDBDatabase { .. } => Err(not_supported("ATTACH DATABASE")),
            Statement::DetachDuckDBDatabase { .. } => Err(not_supported("DETACH DATABASE")),
            Statement::Drop { .. } => Err(not_supported("DROP")),
            Statement::DropFunction { .. } => Err(not_supported("DROP FUNCTION")),
            Statement::DropDomain { .. } => Err(not_supported("DROP DOMAIN")),
            Statement::DropProcedure { .. } => Err(not_supported("DROP PROCEDURE")),
            Statement::DropSecret { .. } => Err(not_supported("DROP SECRET")),
            Statement::DropPolicy { .. } => Err(not_supported("DROP POLICY")),
            Statement::DropRule { .. } => Err(not_supported("DROP RULE")),
            Statement::DropConnector { .. } => Err(not_supported("DROP CONNECTOR")),
            Statement::Declare { .. } => Err(not_supported("DECLARE")),
            Statement::CreateExtension { .. } => Err(not_supported("CREATE EXTENSION")),
            Statement::CreateCollation { .. } => Err(not_supported("CREATE COLLATION")),
            Statement::DropExtension { .. } => Err(not_supported("DROP EXTENSION")),
            Statement::DropOperator { .. } => Err(not_supported("DROP OPERATOR")),
            Statement::DropOperatorFamily { .. } => Err(not_supported("DROP OPERATOR FAMILY")),
            Statement::DropOperatorClass { .. } => Err(not_supported("DROP OPERATOR CLASS")),
            Statement::Fetch { .. } => Err(not_supported("FETCH")),
            Statement::Flush { .. } => Err(not_supported("FLUSH")),
            Statement::Discard { .. } => Err(not_supported("DISCARD")),
            Statement::ShowFunctions { .. } => Err(not_supported("SHOW")),
            Statement::ShowVariable { .. } => Err(not_supported("SHOW")),
            Statement::ShowStatus { .. } => Err(not_supported("SHOW")),
            Statement::ShowVariables { .. } => Err(not_supported("SHOW")),
            Statement::ShowCreate { .. } => Err(not_supported("SHOW")),
            Statement::ShowColumns { .. } => Err(not_supported("SHOW")),
            Statement::ShowCatalogs { .. } => Err(not_supported("SHOW")),
            Statement::ShowDatabases { .. } => Err(not_supported("SHOW")),
            Statement::ShowProcessList { .. } => Err(not_supported("SHOW")),
            Statement::ShowSchemas { .. } => Err(not_supported("SHOW")),
            Statement::ShowCharset { .. } => Err(not_supported("SHOW")),
            Statement::ShowObjects { .. } => Err(not_supported("SHOW")),
            Statement::ShowTables { .. } => Err(not_supported("SHOW")),
            Statement::ShowViews { .. } => Err(not_supported("SHOW")),
            Statement::ShowCollation { .. } => Err(not_supported("SHOW")),
            Statement::Use { .. } => Err(not_supported("USE")),
            Statement::StartTransaction { .. } => Err(not_supported("START TRANSACTION")),
            Statement::Comment { .. } => Err(not_supported("COMMENT")),
            Statement::Commit { .. } => Err(not_supported("COMMIT")),
            Statement::Rollback { .. } => Err(not_supported("ROLLBACK")),
            Statement::CreateSchema { .. } => Err(not_supported("CREATE SCHEMA")),
            Statement::CreateDatabase { .. } => Err(not_supported("CREATE DATABASE")),
            Statement::CreateFunction { .. } => Err(not_supported("CREATE FUNCTION")),
            Statement::CreateTrigger { .. } => Err(not_supported("CREATE TRIGGER")),
            Statement::DropTrigger { .. } => Err(not_supported("DROP TRIGGER")),
            Statement::CreateProcedure { .. } => Err(not_supported("CREATE PROCEDURE")),
            Statement::CreateMacro { .. } => Err(not_supported("CREATE MACRO")),
            Statement::CreateStage { .. } => Err(not_supported("CREATE STAGE")),
            Statement::CreateFileFormat { .. } => Err(not_supported("CREATE FILE FORMAT")),
            Statement::CreateWarehouse { .. } => Err(not_supported("CREATE WAREHOUSE")),
            Statement::Assert { .. } => Err(not_supported("ASSERT")),
            Statement::Grant { .. } => Err(not_supported("GRANT")),
            Statement::GrantRole { .. } => Err(not_supported("GRANT")),
            Statement::Deny { .. } => Err(not_supported("DENY")),
            Statement::Revoke { .. } => Err(not_supported("REVOKE")),
            Statement::RevokeRole { .. } => Err(not_supported("REVOKE")),
            Statement::AlterDefaultPrivileges { .. } => {
                Err(not_supported("ALTER DEFAULT PRIVILEGES"))
            }
            Statement::Deallocate { .. } => Err(not_supported("DEALLOCATE")),
            Statement::Execute { .. } => Err(not_supported("EXECUTE")),
            Statement::Prepare { .. } => Err(not_supported("PREPARE")),
            Statement::Kill { .. } => Err(not_supported("KILL")),
            Statement::ExplainTable { .. } => Err(not_supported("EXPLAIN")),
            Statement::Explain { .. } => Err(not_supported("EXPLAIN")),
            Statement::Savepoint { .. } => Err(not_supported("SAVEPOINT")),
            Statement::ReleaseSavepoint { .. } => Err(not_supported("RELEASE")),
            Statement::Merge { .. } => Err(not_supported("MERGE")),
            Statement::Cache { .. } => Err(not_supported("CACHE")),
            Statement::UNCache { .. } => Err(not_supported("UNCACHE")),
            Statement::UnlockTables => Err(not_supported("UNLOCK")),
            Statement::CreateSequence { .. } => Err(not_supported("CREATE SEQUENCE")),
            Statement::CreateDomain { .. } => Err(not_supported("CREATE DOMAIN")),
            Statement::CreateType { .. } => Err(not_supported("CREATE TYPE")),
            Statement::Pragma { .. } => Err(not_supported("PRAGMA")),
            Statement::Lock { .. } => Err(not_supported("LOCK")),
            Statement::LockTables { .. } => Err(not_supported("LOCK")),
            Statement::Unload { .. } => Err(not_supported("UNLOAD")),
            Statement::OptimizeTable { .. } => Err(not_supported("OPTIMIZE TABLE")),
            Statement::LISTEN { .. } => Err(not_supported("LISTEN")),
            Statement::UNLISTEN { .. } => Err(not_supported("UNLISTEN")),
            Statement::NOTIFY { .. } => Err(not_supported("NOTIFY")),
            Statement::LoadData { .. } => Err(not_supported("LOAD")),
            Statement::RenameTable { .. } => Err(not_supported("RENAME TABLE")),
            Statement::List { .. } => Err(not_supported("LIST")),
            Statement::Put { .. } => Err(not_supported("PUT")),
            Statement::Remove { .. } => Err(not_supported("REMOVE")),
            Statement::RaisError { .. } => Err(not_supported("RAISERROR")),
            Statement::Throw { .. } => Err(not_supported("THROW")),
            Statement::Print { .. } => Err(not_supported("PRINT")),
            Statement::WaitFor { .. } => Err(not_supported("WAITFOR")),
            Statement::Return { .. } => Err(not_supported("RETURN")),
            Statement::ExportData { .. } => Err(not_supported("EXPORT DATA")),
            Statement::CreateUser { .. } => Err(not_supported("CREATE USER")),
            Statement::AlterUser { .. } => Err(not_supported("ALTER USER")),
            Statement::Vacuum { .. } => Err(not_supported("VACUUM")),
            Statement::Reset { .. } => Err(not_supported("RESET")),
            Statement::RefreshMaterializedView { .. } => {
                Err(not_supported("REFRESH MATERIALIZED VIEW"))
            }
        }
    }
}

/// One part of a finished statement that [`untyped_use`] has still to visit.
pub(crate) enum Part<'a> {
    /// An expression.
    Expr(&'a Expr),
    /// A query: a FROM subquery's, an expression's or an INSERT's source.
    Query(&'a BoundQuery),
    /// An operand of a set operation.
    Body(&'a SetExpr),
}

/// The first use of a parameter that nothing gave a type while another use
/// gave the parameter one (card C-2n, D-2; PG17 `check_parameter_resolution_walker`):
/// its number, for the 42P08. `param_types` is each parameter's type, 0 for one
/// never typed, whose own answer is 42P18.
///
/// "First" is by the order PG 17.11 names one in, where several are: of a
/// SELECT its select list, ORDER BY's own keys, GROUP BY's own keys, the ON
/// conditions and WHERE, HAVING, OFFSET, LIMIT, and then its FROM subqueries
/// in the order of their range-table entries; of a set operation the query's
/// own clauses, then its operands from left to right; of a DML statement its
/// SET values or its one VALUES row, ON CONFLICT's SET and WHERE, RETURNING,
/// the ON conditions and WHERE, the FROM or USING subqueries, and last an
/// INSERT's source query. In an expression: the node, its arguments, then its
/// subqueries. No other walk over a bound statement has this order. It is by
/// iteration over one stack of parts, the next one last (B6).
pub(crate) fn untyped_use(
    statement: &BoundStatement,
    param_types: &BTreeMap<usize, u32>,
) -> Option<usize> {
    let mut stack = statement_parts(statement);
    stack.reverse();
    while let Some(part) = stack.pop() {
        let mut next = Vec::new();
        match part {
            Part::Expr(expr) => {
                if let Head::Param { index } = expr.head
                    && expr.ty.is_unknown()
                    && param_types.get(&index).is_some_and(|&oid| oid != 0)
                {
                    return Some(index);
                }
                next.extend(expr.args.iter().map(Part::Expr));
                next.extend(expr.subqueries.iter().map(|sub| Part::Query(&sub.query)));
            }
            Part::Query(query) => query_parts(query, &statement.range_table, &mut next),
            Part::Body(body) => body_parts(body, &[], &statement.range_table, &mut next),
        }
        stack.extend(next.into_iter().rev());
    }
    None
}

/// The parts of a statement, in [`untyped_use`]'s order.
fn statement_parts(statement: &BoundStatement) -> Vec<Part<'_>> {
    let mut parts = Vec::new();
    // An INSERT's one VALUES row is its target list, before the clauses below;
    // any other source is a query of its own, after them.
    let mut source = statement.query.as_ref();
    if statement.insert.is_some()
        && let Some(query) = source
        && let SetExpr::Values(values) = &query.body
        && let [row] = values.rows.as_slice()
        && query.order_by.is_empty()
        && query.limit.is_none()
        && query.offset.is_none()
    {
        parts.extend(row.iter().map(Part::Expr));
        source = None;
    }
    let mut from: &[FromItem] = &[];
    if let Some(update) = &statement.update {
        parts.extend(update.assignments.iter().map(|a| Part::Expr(&a.value)));
        from = &update.from;
    }
    if let Some(delete) = &statement.delete {
        from = &delete.using;
    }
    if let Some(insert) = &statement.insert
        && let Some(conflict) = &insert.conflict
        && let ConflictAction::DoUpdate {
            assignments,
            where_clause,
        } = &conflict.action
    {
        parts.extend(assignments.iter().map(|a| Part::Expr(&a.value)));
        parts.extend(where_clause.iter().map(Part::Expr));
    }
    parts.extend(
        statement
            .returning
            .iter()
            .map(|item| Part::Expr(&item.expr)),
    );
    push_conditions(from, statement.where_clause.as_ref(), &mut parts);
    push_from_subqueries(from, &statement.range_table, &mut parts);
    parts.extend(source.map(Part::Query));
    parts
}

/// The parts of a query, in [`untyped_use`]'s order. A parenthesized query is
/// the query it holds, whose clauses the ones written over it join.
pub(crate) fn query_parts<'a>(
    query: &'a BoundQuery,
    range_table: &'a [Rte],
    parts: &mut Vec<Part<'a>>,
) {
    let mut clauses = vec![query];
    let mut body = &query.body;
    while let SetExpr::Query(inner) = body {
        clauses.push(inner);
        body = &inner.body;
    }
    body_parts(body, &clauses, range_table, parts);
}

/// The parts of a body with the clauses of the queries it is the body of.
pub(crate) fn body_parts<'a>(
    body: &'a SetExpr,
    clauses: &[&'a BoundQuery],
    range_table: &'a [Rte],
    parts: &mut Vec<Part<'a>>,
) {
    let sort_keys = |parts: &mut Vec<Part<'a>>| {
        for query in clauses {
            for key in &query.order_by {
                if let OrderKey::Expr(expr) = &key.key {
                    parts.push(Part::Expr(expr));
                }
            }
        }
    };
    let limits = |parts: &mut Vec<Part<'a>>| {
        parts.extend(
            clauses
                .iter()
                .filter_map(|q| q.offset.as_ref())
                .map(Part::Expr),
        );
        parts.extend(
            clauses
                .iter()
                .filter_map(|q| q.limit.as_ref())
                .map(Part::Expr),
        );
    };
    match body {
        SetExpr::Select(select) => {
            parts.extend(select.select_list.iter().map(|item| Part::Expr(&item.expr)));
            sort_keys(parts);
            for key in &select.group_by {
                if let GroupKey::Expr(expr) = key {
                    parts.push(Part::Expr(expr));
                }
            }
            push_conditions(&select.from, select.where_clause.as_ref(), parts);
            parts.extend(select.having.iter().map(Part::Expr));
            limits(parts);
            push_from_subqueries(&select.from, range_table, parts);
        }
        SetExpr::SetOperation { first, rest, .. } => {
            sort_keys(parts);
            limits(parts);
            parts.push(Part::Body(first));
            parts.extend(rest.iter().map(|step| Part::Body(&step.right)));
        }
        SetExpr::Values(values) => {
            sort_keys(parts);
            limits(parts);
            parts.extend(values.rows.iter().flatten().map(Part::Expr));
        }
        // An operand that is a parenthesized query, with its own clauses.
        SetExpr::Query(query) => parts.push(Part::Query(query)),
    }
}

/// The ON conditions of FROM items, then WHERE. A USING or NATURAL join's
/// comparisons hold columns alone, never a parameter.
fn push_conditions<'a>(
    from: &'a [FromItem],
    where_clause: Option<&'a Expr>,
    parts: &mut Vec<Part<'a>>,
) {
    for item in from {
        parts.extend(
            item.joins
                .iter()
                .filter_map(|j| j.on.as_ref())
                .map(Part::Expr),
        );
    }
    parts.extend(where_clause.map(Part::Expr));
}

/// The subqueries that are inputs of FROM items, by their range-table entries.
fn push_from_subqueries<'a>(
    from: &'a [FromItem],
    range_table: &'a [Rte],
    parts: &mut Vec<Part<'a>>,
) {
    let mut entries = std::collections::BTreeSet::new();
    for item in from {
        entries.insert(item.base);
        for join in &item.joins {
            if let Some(RteKind::Join { left, right, .. }) =
                range_table.get(join.rte).map(|entry| &entry.kind)
            {
                entries.extend([*left, *right]);
            }
        }
    }
    for entry in entries {
        if let Some(RteKind::Subquery { query }) = range_table.get(entry).map(|entry| &entry.kind) {
            parts.push(Part::Query(query));
        }
    }
}
