//! Privileges: the record of a bound statement, and its check (card C-2b;
//! docs/C-2-binder.md §5.1, §5.2; risk tier R, PLAN-v3 §7.7.2).
//!
//! Invariants owned:
//! - **P1** — the record is built from the bound statement alone, for no
//!   role in particular (§5.1, PG17 `RTEPermissionInfo`):
//!   [`crate::privileges::record`] makes no catalog call and consults no
//!   role, so the record holds no role's verdict (§5.3).
//! - **P2** — the check reads the role it is given and nothing else:
//!   [`crate::privileges::check`] asks the catalog's `privilege` for that
//!   role, on each entry of the record, and neither a record nor a bound
//!   statement stores a verdict. So nothing can be checked against the role
//!   that bound a statement, and `bind` never calls `privilege`: the check
//!   runs when a caller makes it, before the first row of each execution
//!   (§5.2: C-5's and C-6's).
//! - **P3** — a privilege passes by §5.2's rule and by nothing else: the
//!   role holds it on the relation, or on every column of its set; an empty
//!   set passes when the role holds it on the relation or on at least one of
//!   the entry's columns. The pass rule is this module's, never the
//!   catalog's: `Catalog::privilege` is the primitive (card C-2a, Work 3).
//! - **P4** — binding consults privileges for schema USAGE only (§5.3, in
//!   `bind::name`). No statement kind, role or path skips the record or the
//!   check: a role that holds everything holds it through the same
//!   `privilege` calls.
//!
//! The record holds every function the statement calls, where PG17 checks
//! EXECUTE only on the calls left in its plan (§8 O-8): stricter than PG17,
//! as the doc says, since the record is made at binding, before any plan.
//! Operators the engine uses without writing them (ORDER BY's, GROUP BY's,
//! DISTINCT's, the arbiter index's) are not recorded: PG17 does not check
//! them (verdict C-2-SPEC, NIT-1).

use std::collections::{BTreeSet, HashSet};

use crate::catalog::{Catalog, CatalogId, FuncRef, Object, Privilege};
use crate::error::BindError;
use crate::statement::{
    BoundQuery, BoundStatement, ConflictAction, Expr, Head, Join, RteKind, SetExpr, StatementKind,
    UsingCopy, push_query_roots,
};

/// One relation's privileges with their column sets (§5.1): what a bound
/// statement needs on the relation, for no role in particular.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationPrivs {
    /// The relation's id in the catalog.
    pub id: CatalogId,
    /// The relation's catalog name, neither aliased nor schema-qualified:
    /// what a 42501 names (`permission denied for table %s`, §5.2).
    pub name: String,
    /// The attribute number of every column of the relation, in order, as
    /// the range table holds them: the record reads no catalog. An empty set
    /// of a privilege is checked against these (§5.2).
    pub columns: Vec<u16>,
    /// SELECT: `None` when the statement needs none, `Some(set)` when it
    /// needs it on these columns. The set is empty for a relation the
    /// statement reads no column of (`SELECT count(*) FROM t`).
    pub select: Option<BTreeSet<u16>>,
    /// INSERT on these target columns: `None` when the statement needs none.
    pub insert: Option<BTreeSet<u16>>,
    /// UPDATE on the columns SET assigns: `None` when the statement needs
    /// none. A row-locking clause needs the empty set, on each relation it
    /// locks.
    pub update: Option<BTreeSet<u16>>,
    /// Whether the statement needs DELETE.
    pub delete: bool,
}

/// The privilege record of a bound statement (§1.1 item 6, §5.1): each
/// relation's privileges with their column sets, and the functions the
/// statement calls. Built by [`record`] at the end of binding and checked by
/// [`check`] against the role current at each execution.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrivRecord {
    /// Each relation entry of the range table, in range-table order.
    pub relations: Vec<RelationPrivs>,
    /// Each function the statement calls, once each by id: a function call's
    /// function, an operator call's implementing function (a USING or
    /// NATURAL join's equality included), and a cast's function when its
    /// `pg_cast` row has one, a length coercion's included. In order of
    /// first use, as [`BoundStatement::for_each_expr`] visits the statement.
    pub functions: Vec<FuncRef>,
}

/// The record of a bound statement (§5.1; P1): a pure function of the
/// statement, with no catalog call and no role.
///
/// The rules of §5.1, in the card's order:
/// - **a.** every relation the statement scans (a FROM item, a join input, a
///   subquery's item, UPDATE … FROM's or DELETE … USING's item) needs SELECT,
///   on no column yet; a DML target needs what rules d to f give it;
/// - **b.** every column reference the statement reads adds its attribute
///   number to its entry's SELECT set: the select list, WHERE, ON, GROUP BY,
///   HAVING, ORDER BY, RETURNING, every subquery's and `*`'s columns, the
///   target's columns that UPDATE's SET and WHERE and DELETE's WHERE read. A
///   reference through `excluded` adds the target's column. The operands of
///   a USING or NATURAL join's own comparison are rule c's, not reads;
/// - **c.** a USING or NATURAL join adds each common column to both of its
///   inputs' SELECT sets;
/// - **d.** INSERT needs its target columns, a column given DEFAULT
///   included; DEFAULT VALUES gives the empty set;
/// - **e.** UPDATE needs the columns SET assigns, DELETE needs DELETE, and a
///   row-locking clause of any query of the statement needs UPDATE on the
///   empty set, on each relation it locks, merged with SET's columns;
/// - **f.** ON CONFLICT's target adds its columns to SELECT, for DO NOTHING
///   as for DO UPDATE, and DO UPDATE's SET adds to UPDATE (its reads are
///   rule b's);
/// - **g.** every function the statement calls, once, in order of first use.
pub fn record(statement: &BoundStatement) -> PrivRecord {
    let mut record = PrivRecord::default();
    // Where each range-table entry's record is, when the entry is a relation.
    let mut by_rte: Vec<Option<usize>> = vec![None; statement.range_table.len()];
    let target = dml_target(statement);
    // Rule a: every relation entry, in range-table order. A relation the
    // statement scans needs SELECT, on no column yet.
    for (rte, entry) in statement.range_table.iter().enumerate() {
        if let RteKind::Relation { id, name, .. } = &entry.kind {
            by_rte[rte] = Some(record.relations.len());
            record.relations.push(RelationPrivs {
                id: *id,
                name: name.clone(),
                columns: entry.columns.iter().map(|column| column.attno).collect(),
                select: (Some(rte) != target).then(BTreeSet::new),
                insert: None,
                update: None,
                delete: false,
            });
        }
    }
    // The comparisons of the USING and NATURAL joins: their column
    // references are the common columns, which rule c records on both of the
    // join's inputs, as PG17 marks them (§5.1 lists "ON" and the common
    // columns apart), and not reads of the statement's text. Their functions
    // and casts rule g records with every other.
    let compared = compared_columns(statement);
    // Rule b: every column reference the statement reads, its subqueries'
    // and a FROM subquery's own columns included, through `excluded` too.
    statement.for_each_expr(&mut |expr| {
        if compared.contains(&(expr as *const Expr as usize)) {
            return;
        }
        if let Head::Column { rte, attno, .. } = &expr.head {
            let (rte, attno) = (*rte, *attno);
            match statement.range_table.get(rte).map(|entry| &entry.kind) {
                Some(RteKind::Relation { .. }) => {
                    select_column(&mut record, &by_rte, rte, attno);
                }
                Some(RteKind::Excluded { target }) => {
                    select_column(&mut record, &by_rte, *target, attno);
                }
                // A subquery's or a VALUES list's output column, or the
                // output reference of an ORDER BY over a set operation: its
                // own query's references are visited with its query.
                _ => {}
            }
        }
    });
    // Rule c: a USING or NATURAL join's common columns, on both inputs. A
    // copy that is an input's own merged column is that input's join's
    // common column again, which this loop meets at that join.
    for entry in &statement.range_table {
        if let RteKind::Join { using, .. } = &entry.kind {
            for column in using {
                for copy in [&column.left, &column.right] {
                    select_copy(&mut record, &by_rte, copy);
                }
            }
        }
    }
    // Rules d, e and f on a DML target.
    match statement.kind {
        StatementKind::Select => {}
        StatementKind::Insert => {
            if let Some(insert) = &statement.insert
                && let Some(entry) = relation_mut(&mut record, &by_rte, insert.target)
            {
                // Rule d.
                entry.insert = Some(insert.columns.iter().copied().collect());
                if let Some(conflict) = &insert.conflict {
                    // Rule f: the conflict target's columns, for DO NOTHING
                    // as for DO UPDATE; no target adds nothing.
                    if !conflict.target_columns.is_empty() {
                        let select = entry.select.get_or_insert_with(BTreeSet::new);
                        select.extend(conflict.target_columns.iter().copied());
                    }
                    if let ConflictAction::DoUpdate { assignments, .. } = &conflict.action {
                        let update = entry.update.get_or_insert_with(BTreeSet::new);
                        update.extend(assignments.iter().map(|a| a.attno));
                    }
                }
            }
        }
        StatementKind::Update => {
            if let Some(update) = &statement.update
                && let Some(entry) = relation_mut(&mut record, &by_rte, update.target)
            {
                // Rule e: the columns SET assigns.
                entry.update = Some(update.assignments.iter().map(|a| a.attno).collect());
            }
        }
        StatementKind::Delete => {
            if let Some(delete) = &statement.delete
                && let Some(entry) = relation_mut(&mut record, &by_rte, delete.target)
            {
                entry.delete = true;
            }
        }
    }
    // Rule e: a row-locking clause of every query of the statement needs
    // UPDATE on the empty set, on each relation it locks: the top query's
    // locks, each FROM subquery's (its own clauses and those a clause of the
    // level above pushed down into it, card C-2a's R7), each parenthesized
    // arm's and each expression subquery's (card C-2a-F5).
    for_each_query(statement, &mut |query| {
        for lock in &query.locks {
            if let Some(entry) = relation_mut(&mut record, &by_rte, lock.rte) {
                entry.update.get_or_insert_with(BTreeSet::new);
            }
        }
    });
    // Rule g: every function the statement calls, once each, in order of
    // first use. A USING or NATURAL join's equalities are the joins'
    // expressions, with their arguments' casts, and a merged column's
    // conversion is a cast node where the column is read (§2.4).
    statement.for_each_expr(&mut |expr| {
        let Some(function) = called_function(&expr.head) else {
            return;
        };
        if !record.functions.iter().any(|f| f.id == function.id) {
            record.functions.push(function.clone());
        }
    });
    record
}

/// Check a bound statement's record against `role`, through the catalog
/// (§5.2; P2, P3). A caller runs it at the start of each execution of the
/// statement, before any row is read or written, with the role current at
/// that moment: never a role stored at binding, of which there is none.
///
/// Each relation entry is checked in range-table order (SELECT, INSERT,
/// UPDATE, then DELETE), then each function in order of first use; the first
/// privilege the role lacks ends the check with 42501
/// `permission denied for table %s`, the relation's catalog name, or 42501
/// `permission denied for function %s`. Which of several faults comes first
/// is this order's (card C-2b, T-3).
///
/// A privilege with a non-empty set passes when the role holds it on the
/// relation, or on every column of the set; one with an empty set, which
/// DELETE always is, when the role holds it on the relation or on at least
/// one of the entry's columns. A function passes when the role holds EXECUTE
/// on it.
pub fn check(record: &PrivRecord, role: &str, catalog: &dyn Catalog) -> Result<(), BindError> {
    for entry in &record.relations {
        let object = Object::Relation(entry.id);
        let needed = [
            (Privilege::Select, &entry.select),
            (Privilege::Insert, &entry.insert),
            (Privilege::Update, &entry.update),
        ];
        for (privilege, set) in needed {
            if let Some(set) = set
                && !holds(catalog, role, object, privilege, set, &entry.columns)
            {
                return Err(BindError::PermissionDeniedTable(entry.name.clone()));
            }
        }
        if entry.delete
            && !holds(
                catalog,
                role,
                object,
                Privilege::Delete,
                &BTreeSet::new(),
                &entry.columns,
            )
        {
            return Err(BindError::PermissionDeniedTable(entry.name.clone()));
        }
    }
    for function in &record.functions {
        if !catalog.privilege(role, Object::Function(function.id), Privilege::Execute, &[]) {
            return Err(BindError::PermissionDeniedFunction(function.name.clone()));
        }
    }
    Ok(())
}

/// §5.2's pass rule for one privilege (P3), over the catalog's primitive:
/// on the relation itself; else, a non-empty set on every column of the set;
/// else, an empty set on at least one of the relation's columns, in order.
fn holds(
    catalog: &dyn Catalog,
    role: &str,
    object: Object,
    privilege: Privilege,
    set: &BTreeSet<u16>,
    columns: &[u16],
) -> bool {
    if catalog.privilege(role, object, privilege, &[]) {
        return true;
    }
    if !set.is_empty() {
        let set: Vec<u16> = set.iter().copied().collect();
        return catalog.privilege(role, object, privilege, &set);
    }
    columns
        .iter()
        .any(|column| catalog.privilege(role, object, privilege, &[*column]))
}

/// The DML target's entry, when the statement is DML.
fn dml_target(statement: &BoundStatement) -> Option<usize> {
    match statement.kind {
        StatementKind::Insert => statement.insert.as_ref().map(|insert| insert.target),
        StatementKind::Update => statement.update.as_ref().map(|update| update.target),
        StatementKind::Delete => statement.delete.as_ref().map(|delete| delete.target),
        StatementKind::Select => None,
    }
}

/// The record of the relation entry `rte`, when the entry is a relation.
fn relation_mut<'a>(
    record: &'a mut PrivRecord,
    by_rte: &[Option<usize>],
    rte: usize,
) -> Option<&'a mut RelationPrivs> {
    by_rte
        .get(rte)
        .copied()
        .flatten()
        .map(|index| &mut record.relations[index])
}

/// Add a column to a relation entry's SELECT set (rule b).
fn select_column(record: &mut PrivRecord, by_rte: &[Option<usize>], rte: usize, attno: u16) {
    if let Some(entry) = relation_mut(record, by_rte, rte) {
        entry.select.get_or_insert_with(BTreeSet::new).insert(attno);
    }
}

/// Add a copy of a USING or NATURAL join's common column to its input's
/// SELECT set (rule c), when the input is a relation. A copy that is an
/// input's own merged column is that input's join's common column of the
/// same name: that join is an entry of the range table too, and the copy is
/// recorded when rule c's loop reaches it. A copy that is a subquery's or a
/// VALUES list's output column adds nothing: the columns it reads are its
/// own query's, which rule b visited.
fn select_copy(record: &mut PrivRecord, by_rte: &[Option<usize>], copy: &UsingCopy) {
    if let UsingCopy::Column { rte, attno } = copy
        && let Some(entry) = relation_mut(record, by_rte, *rte)
    {
        entry
            .select
            .get_or_insert_with(BTreeSet::new)
            .insert(*attno);
    }
}

/// The addresses of the column references inside the comparisons of the
/// statement's USING and NATURAL joins: what rule b leaves to rule c.
fn compared_columns(statement: &BoundStatement) -> HashSet<usize> {
    let mut compared = HashSet::new();
    for_each_query(statement, &mut |query| {
        comparison_columns(&query.body, &mut compared)
    });
    // The joins of an UPDATE's FROM items and of a DELETE's USING items are
    // in no query of the statement: their comparisons are rule c's as a
    // SELECT's are (card C-2c, D-6).
    for join in statement.dml_joins() {
        comparison_join_columns(join, &mut compared);
    }
    compared
}

/// The column references inside the comparisons of the joins of a body and
/// of the bodies inside it.
fn comparison_columns(body: &SetExpr, compared: &mut HashSet<usize>) {
    match body {
        SetExpr::Select(select) => {
            for item in &select.from {
                for join in &item.joins {
                    comparison_join_columns(join, compared);
                }
            }
        }
        SetExpr::Query(query) => comparison_columns(&query.body, compared),
        SetExpr::SetOperation { first, rest } => {
            comparison_columns(first, compared);
            for step in rest {
                comparison_columns(&step.right, compared);
            }
        }
        SetExpr::Values(_) => {}
    }
}

/// The column references inside one join's USING or NATURAL comparisons.
fn comparison_join_columns(join: &Join, compared: &mut HashSet<usize>) {
    for comparison in &join.using {
        comparison.for_each(&mut |node| {
            if matches!(node.head, Head::Column { .. }) {
                compared.insert(node as *const Expr as usize);
            }
        });
    }
}

/// The function a node calls (rule g): a function call's, an operator's
/// implementing function, a cast's when its row has one, and a length
/// coercion's. NULLIF and `IN (subquery)` go through the `=` operator.
fn called_function(head: &Head) -> Option<&FuncRef> {
    match head {
        Head::Func(call) => Some(&call.function),
        Head::Op(op)
        | Head::IsDistinctFrom { operator: op, .. }
        | Head::InSubquery { op, .. }
        | Head::Quantified { op, .. } => Some(&op.function),
        Head::Nullif { function } | Head::LengthCoercion { function, .. } => Some(function),
        Head::Cast(cast) => cast.function.as_ref(),
        Head::Column { .. }
        | Head::Const { .. }
        | Head::Param { .. }
        | Head::Default
        | Head::And
        | Head::Or
        | Head::Not
        | Head::Is(_)
        | Head::Case { .. }
        | Head::Coalesce
        | Head::Greatest
        | Head::Least
        | Head::InList { .. }
        | Head::Exists { .. }
        | Head::ScalarSubquery
        | Head::Array => None,
    }
}

/// Visit every query of a statement once, each for its row-locking clauses
/// (rule e): the statement's own query (a SELECT's, an INSERT's source),
/// each FROM subquery's query by range-table order, each parenthesized query
/// of a body at any depth, and each expression subquery's query at every
/// depth. The range table is the statement's, so a FROM subquery is an entry
/// of it wherever it sits, and is met once here; an expression subquery is
/// met from the expressions of the query it is written in. A bound query is
/// held in one of four places (the statement, a FROM entry, a body and an
/// expression's subqueries), and each is visited. By iteration over the
/// expression chains (B6); the recursion follows a query's nesting alone,
/// which the parser's limit bounds.
pub(crate) fn for_each_query(statement: &BoundStatement, f: &mut dyn FnMut(&BoundQuery)) {
    if let Some(query) = &statement.query {
        visit_query(query, f);
    }
    let mut roots = Vec::new();
    if let Some(expr) = &statement.where_clause {
        roots.push(expr);
    }
    roots.extend(statement.returning.iter().map(|item| &item.expr));
    if let Some(update) = &statement.update {
        roots.extend(update.assignments.iter().map(|a| &a.value));
    }
    if let Some(conflict) = statement
        .insert
        .as_ref()
        .and_then(|insert| insert.conflict.as_ref())
        && let ConflictAction::DoUpdate {
            assignments,
            where_clause,
        } = &conflict.action
    {
        roots.extend(assignments.iter().map(|a| &a.value));
        roots.extend(where_clause.iter());
    }
    // The joins of an UPDATE's FROM items and of a DELETE's USING items:
    // their ON conditions and USING comparisons, as a SELECT's are among the
    // roots of its query (`push_query_roots`), for the expression subqueries
    // under them (card C-2c, D-6).
    for join in statement.dml_joins() {
        roots.extend(join.on.iter());
        roots.extend(join.using.iter());
    }
    for root in roots {
        visit_subqueries(root, f);
    }
    for entry in &statement.range_table {
        if let RteKind::Subquery { query } = &entry.kind {
            visit_query(query, f);
        }
    }
}

/// A query, then every query below it once: each parenthesized query of its
/// body at any depth, then the expression subqueries written in the
/// expressions under it.
fn visit_query(query: &BoundQuery, f: &mut dyn FnMut(&BoundQuery)) {
    f(query);
    visit_parenthesized(&query.body, f);
    let mut roots = Vec::new();
    push_query_roots(query, &mut roots);
    for root in roots {
        visit_subqueries(root, f);
    }
}

/// The parenthesized queries of a body, at any depth: their own queries
/// alone, each once. An arm of a set operation is one, and its locking
/// clause, if any, is its own [`BoundQuery::locks`]: the record is made from
/// whatever the binder bound, so it holds that lock as any other. The
/// expressions of these queries are among the roots of the query holding the
/// body ([`push_query_roots`] follows a [`SetExpr::Query`]), so their
/// expression subqueries are visited with those roots, and not here.
fn visit_parenthesized(body: &SetExpr, f: &mut dyn FnMut(&BoundQuery)) {
    match body {
        SetExpr::Query(query) => {
            f(query);
            visit_parenthesized(&query.body, f);
        }
        SetExpr::Select(_) | SetExpr::Values(_) => {}
        SetExpr::SetOperation { first, rest } => {
            visit_parenthesized(first, f);
            for step in rest {
                visit_parenthesized(&step.right, f);
            }
        }
    }
}

/// The expression subqueries of an expression, at every depth below it.
fn visit_subqueries(expr: &Expr, f: &mut dyn FnMut(&BoundQuery)) {
    expr.for_each(&mut |node| {
        for subquery in &node.subqueries {
            visit_query(&subquery.query, f);
        }
    });
}
