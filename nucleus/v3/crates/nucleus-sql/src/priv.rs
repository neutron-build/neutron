//! Privileges: the record of a bound statement, and its check (card C-2b;
//! docs/C-2-binder.md §5.1, §5.2; risk tier R, PLAN-v3 §7.7.2).
//!
//! Invariants owned:
//! - **P1** — the record is built from the bound statement and the
//!   catalog's rows, for no role in particular (§5.1, PG17 `RTEPermissionInfo`):
//!   [`crate::privileges::record`] makes no `privilege` or `usage` call and
//!   consults no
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
//! It does not hold what PG17 never checks (§5.1, §8 O-8): ORDER BY's
//! ordering (WITH TIES' equality it does, card C-2w), UNION ALL, the ON
//! CONFLICT arbiter's equality, the hash functions of a hashed grouping or
//! subquery, the input of an unknown constant, or the output of a value to the
//! client (card C-2h, draft 4).

use std::collections::{BTreeSet, HashSet};

use crate::bind::query::set_outputs;
use crate::catalog::{AccessMethod, Catalog, CatalogId, FuncRef, Object, PgType, Privilege};
use crate::error::BindError;
use crate::statement::{
    Assignment, BoundQuery, BoundSelect, BoundStatement, CastHead, CastMethod, ConflictAction,
    Expr, GroupKey, Head, Join, OpHead, OrderKey, OutputCast, Quantifier, Rte, RteKind, SelectRoot,
    SetExpr, SetOp, SetOperator, StatementKind, Subquery, UsingCopy, for_each_select_root,
    push_query_roots,
};
use crate::types;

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
    /// the range table holds them: the record reads the catalog and no role
    /// (card C-2h, D-1). An empty set of a privilege is checked against
    /// these (§5.2).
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
    /// `pg_cast` row has one, a length coercion's included; the functions of
    /// a conversion by I/O and of an SQL body's calls (rule h); the equality
    /// functions of GROUP BY, of an aggregate's DISTINCT, of DISTINCT and of
    /// the set operations, and of a subquery's side, and the hash function of
    /// a list PG17 may hash (rules h and i); the calls of the CHECK
    /// constraints, defaults and generated columns the statement reaches
    /// (rule j); and the members, procedures and `=` negators of the type
    /// families touching the compared types, with every operator call's
    /// negator (rule k; card C-2h). In order of first use, as
    /// [`BoundStatement::for_each_expr`] visits the statement, then in the
    /// order §5.1 gives the rest.
    pub functions: Vec<FuncRef>,
}

/// The record of a bound statement (§5.1; P1): a function of the statement and
/// of the catalog's rows, with no `privilege` or `usage` call and no role.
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
/// - **h.** the walk: in [`BoundStatement::for_each_expr`]'s order, at each
///   node the functions of its conversion by I/O, its called function, the
///   equality and hash of a list PG17 may hash, the equality of a subquery's
///   side, and its function's body's calls, whose operator and bool-function
///   argument types, with the node's, are the closure's types (card C-2h).
/// - **i.** the equalities, query by query after the walk: of each GROUP BY
///   item, of each argument of an aggregate's DISTINCT over two or more
///   arguments, of each output column of a SELECT DISTINCT and of each
///   output column of a set operation step that is not UNION ALL.
/// - **j.** the calls of each relation's CHECK constraints, of the defaults
///   a written row takes and of its stored generated columns, for each
///   relation entry in range-table order, read from the catalog.
/// - **k.** the type-family closure over the types the walk and rule j
///   gathered: each type's families' class input types, then every member,
///   procedure and `=` negator of each family over every ordered pair of the
///   set, then each operator call's negator.
pub fn record(statement: &BoundStatement, catalog: &dyn Catalog) -> PrivRecord {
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
    // Rules g to k (card C-2h, D-5): one walk, in `for_each_expr`'s order,
    // records every function the statement calls and gathers what the other
    // rules read; then the equalities (rule i), the catalog's expressions
    // (rule j) and the type-family closure (rule k), each in §5.1's order.
    // A USING or NATURAL join's equalities are the joins' expressions, with
    // their arguments' casts, and a merged column's conversion is a cast
    // node where the column is read (§2.4).
    Walk {
        statement,
        catalog,
        functions: &mut record.functions,
        types: Vec::new(),
        negators: Vec::new(),
        expanded: Vec::new(),
        followed: HashSet::new(),
        compared: HashSet::new(),
        read: HashSet::new(),
        distinct_levels: HashSet::new(),
    }
    .run();
    record
}

/// What a node's place in the statement is, for rule h (card C-2h, D-8 to D-10).
#[derive(Debug, Clone, Copy, Default)]
struct Place {
    /// The written level of the clause the node is in: the level of the
    /// SELECT whose clause holds it (D-9), when it has one.
    level: Option<usize>,
    /// Whether the node stands in a qual: below a WHERE, ON or HAVING root
    /// through AND, OR, NOT and the four boolean IS tests alone (D-10).
    in_qual: bool,
    /// The level of the SELECT whose WHERE holds the node as a top-level
    /// AND-term, inside an IN, `= ANY` or EXISTS subquery (D-8's second half).
    side: Option<usize>,
    /// Whether the node is among a body's calls: no list and no subquery
    /// side is judged there (D-12).
    in_body: bool,
    /// Whether the node is a top-level AND-term of a WHERE or an ON: where PG17
    /// makes a join of an ANY subquery (`pull_up_sublinks`; card C-2w).
    joins: bool,
    /// Below a node of [`Expr::length_or_type_alone`]: whether the run it is in stands
    /// over a NULL constant ([`Expr::folds_to_null`]).
    folded: Option<bool>,
}

/// The state rules g to k share: the statement, the catalog it reads, the
/// record's functions, and what the walk gathers for rule k.
struct Walk<'a> {
    statement: &'a BoundStatement,
    catalog: &'a dyn Catalog,
    /// The record's functions, each once by id.
    functions: &'a mut Vec<FuncRef>,
    /// The closure's step 1: the types compared, called or standing as a
    /// bool qual, in first-met order.
    types: Vec<u32>,
    /// The closure's step 4: each operator call's negator, in the walk's order.
    negators: Vec<FuncRef>,
    /// The functions whose body the record expanded, once each (D-12).
    expanded: Vec<CatalogId>,
    /// The columns `outer_columns` followed, by entry and place in it, once each.
    followed: HashSet<(usize, usize)>,
    /// The queries whose equalities the record holds, once each: a query between
    /// parentheses and the query it stands in have the same roots (card C-2w).
    compared: HashSet<*const BoundQuery>,
    /// The queries below an output column that `outer_columns` read whole, once
    /// each: the output columns of one lead to nothing it did not meet there.
    read: HashSet<*const BoundQuery>,
    /// The levels of the aggregates written with DISTINCT over two or more
    /// arguments: rule i looks for one of a SELECT where its level has any.
    distinct_levels: HashSet<usize>,
}

impl Walk<'_> {
    /// Rules g to k, in §5.1's order (card C-2h, D-5): the statement's walk,
    /// the equalities, the three bullets' calls, then the closure.
    fn run(&mut self) {
        self.walk_statement();
        self.equalities();
        self.catalog_expressions();
        self.closure();
    }

    /// Rule h over the statement, as [`BoundStatement::for_each_expr`] visits
    /// it: the query, then `where_clause`, `returning`, an UPDATE's
    /// assignments, DO UPDATE's assignments and `where_clause`, the DML joins'
    /// ON and USING comparisons, then each FROM subquery by range-table order.
    fn walk_statement(&mut self) {
        let statement = self.statement;
        // An UPDATE's or DELETE's own clauses and a DML join's ON or USING
        // are written in the target entry's level (D-9).
        let target = Place {
            level: dml_target(statement)
                .and_then(|rte| statement.range_table.get(rte))
                .map(|entry| entry.level),
            ..Place::default()
        };
        if let Some(query) = &statement.query {
            self.query(query, false, false);
        }
        if let Some(expr) = &statement.where_clause {
            self.tree(
                expr,
                Place {
                    in_qual: true,
                    joins: true,
                    ..target
                },
            );
        }
        for item in &statement.returning {
            self.tree(&item.expr, target);
        }
        if let Some(update) = &statement.update {
            for assignment in &update.assignments {
                self.tree(&assignment.value, target);
            }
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
            for assignment in assignments {
                self.tree(&assignment.value, target);
            }
            if let Some(expr) = where_clause {
                self.tree(
                    expr,
                    Place {
                        in_qual: true,
                        ..target
                    },
                );
            }
        }
        for join in statement.dml_joins() {
            if let Some(on) = &join.on {
                self.tree(
                    on,
                    Place {
                        in_qual: true,
                        joins: true,
                        ..target
                    },
                );
            }
            for comparison in &join.using {
                self.tree(comparison, target);
            }
        }
        for entry in &statement.range_table {
            if let RteKind::Subquery { query } = &entry.kind {
                self.query(query, false, false);
            }
        }
    }

    /// A query's expressions, as [`push_query_roots`] orders them: the body's,
    /// then ORDER BY, LIMIT and OFFSET. `side` says the query is the subquery
    /// of an IN, `= ANY` or EXISTS node, whose top-level SELECTs' WHEREs
    /// judge a comparison with the enclosing query (D-8); `in_body`, that the
    /// query is written in a body's calls (D-12).
    fn query(&mut self, query: &BoundQuery, side: bool, in_body: bool) {
        let mut roots: Vec<Root> = Vec::new();
        collect_body_roots(&query.body, side, in_body, &mut roots);
        // The query's own clauses, over its body: of the SELECT's level when
        // the body is that SELECT, else (a set operation, a VALUES list or a
        // parenthesized query) of the output references when it has one (D-9).
        let select = the_select(&query.body).map(|select| select.level);
        let over = Place {
            level: select,
            in_body,
            ..Place::default()
        };
        for key in &query.order_by {
            // A reference to a select item was visited as that item (card C-2m).
            let OrderKey::Expr(expr) = &key.key else {
                continue;
            };
            let level = select.or_else(|| output_ref_level(expr));
            roots.push(Root::Expr(expr, Place { level, ..over }));
        }
        for expr in query.limit.iter().chain(query.offset.iter()) {
            let level = select.or_else(|| output_ref_level(expr));
            roots.push(Root::Expr(expr, Place { level, ..over }));
        }
        for root in roots {
            match root {
                Root::Expr(expr, place) => self.tree(expr, place),
                Root::Cast(cast, source) => self.output_cast(cast, source),
            }
        }
    }

    /// The conversion of a query's output column of type `source`, held beside the query: the
    /// functions a cast node over it has, in [`Walk::node`]'s order (card C-2z).
    fn output_cast(&mut self, cast: &OutputCast, source: u32) {
        self.io_functions(&cast.cast, source, cast.ty.oid);
        if let Some(function) = &cast.cast.function {
            self.push(function.clone());
            self.body_calls(function.id);
        }
    }

    /// Q-2 (D-13): a conversion by I/O records the source type's output function, then the
    /// target type's input function; between two array types, the element types' functions.
    fn io_functions(&mut self, cast: &CastHead, source: u32, target: u32) {
        let pair = match &cast.method {
            CastMethod::Io => Some((source, target)),
            CastMethod::ArrayElement(inner) if **inner == CastMethod::Io => Some((
                types::array_element(source).unwrap_or_default(),
                types::array_element(target).unwrap_or_default(),
            )),
            _ => None,
        };
        if let Some((source, target)) = pair {
            if let Some(output) = self.catalog.type_of(source).and_then(|t| t.output) {
                self.push(output);
            }
            if let Some(input) = self.catalog.type_of(target).and_then(|t| t.input) {
                self.push(input);
            }
        }
    }

    /// An expression and every node below it, each once, parent before
    /// children, a node's additions before its subqueries', which are before
    /// its children's (D-5). By iteration over the chain (B6); the recursion
    /// follows a query's nesting alone.
    fn tree(&mut self, root: &Expr, place: Place) {
        let mut stack = vec![(root, place)];
        while let Some((node, place)) = stack.pop() {
            let children = self.node(node, place);
            // The node's subqueries, right after it, each after the conversion of its output.
            for subquery in &node.subqueries {
                if let (Some(cast), Some(output)) = (&subquery.cast, subquery.outputs.first()) {
                    self.output_cast(cast, output.r#type.oid);
                }
                self.query(&subquery.query, subquery_side(node), place.in_body);
            }
            for arg in node.args.iter().rev() {
                stack.push((arg, children));
            }
        }
    }

    /// One node (rule h, D-5): its conversion by I/O's functions (Q-2), its
    /// called function (rule g), the equality and hash of a list PG17 may
    /// hash (T-7), the equality of a subquery's side (F1), its function's
    /// body's calls (D-12), and its types for the closure's step 1 (D-10).
    /// Returns the place of its children.
    fn node(&mut self, node: &Expr, place: Place) -> Place {
        // The length coercion inside an array's cast is called over the element's cast, so
        // its function comes before the cast's (card C-2u, rework R4).
        let length = match &node.head {
            Head::Cast(cast) => cast.length.as_ref().map(|length| length.function.clone()),
            _ => None,
        };
        if let Some(function) = &length {
            self.push(function.clone());
        }
        if let Head::Cast(cast) = &node.head {
            self.io_functions(cast, node.args[0].ty.oid, node.ty.oid);
        }
        // Rule g: the function the node calls, but for a length coercion that PG17 folds
        // away. The first node of a run of them answers for the run, which is so read once.
        let folded = node
            .length_or_type_alone()
            .then(|| place.folded.unwrap_or_else(|| node.folds_to_null()));
        let called = called_function(&node.head)
            .filter(|_| folded != Some(true))
            .cloned();
        if let Some(function) = &called {
            self.push(function.clone());
        }
        // T-7 (D-9) and F1 (D-8) are not judged inside a body's calls (D-12).
        if !place.in_body {
            self.hashed_list(node);
        }
        if !place.in_body {
            self.subquery_side_equality(node, place);
        }
        if place.joins {
            self.outer_columns(node, place);
        }
        // Step 4's negator, in the walk's order: every call's, the catalog's
        // expressions' and a body's too, which PG17 negates alike (card C-2w).
        if let Some(negator) = op_head(&node.head).and_then(|op| op.negator.clone()) {
            self.negators.push(negator);
        }
        if let Some(level) = distinct_arguments(node) {
            self.distinct_levels.insert(level);
        }
        // Step 1's types (D-10): the node's own before its body's calls'.
        self.node_types(node, place);
        // The node's functions' bodies' calls (D-12), depth first: each call
        // node as a node of the statement, after the node's own additions.
        for function in length.iter().chain(&called) {
            self.body_calls(function.id);
        }
        // The children's place: a qual through AND, OR, NOT and the four
        // boolean IS tests alone; a subquery's side through AND alone.
        Place {
            in_qual: place.in_qual && carries_qual(&node.head),
            side: if matches!(node.head, Head::And) {
                place.side
            } else {
                None
            },
            in_body: place.in_body,
            level: place.level,
            joins: place.joins && matches!(node.head, Head::And),
            folded,
        }
    }

    /// T-7 (card C-2h, D-9): the equality and hash functions of a list PG17
    /// may compare through a hash table, after the node's own function. An `= ANY`
    /// or `= SOME` over an array, and a `<> ALL` over one, an IN or NOT IN list's
    /// constants among them (card C-2u, D-2), qualify when the
    /// operator's two input types are one type that is not an array type and
    /// the array is neither a table's own column nor a short `ARRAY[…]`.
    fn hashed_list(&mut self, node: &Expr) {
        let Head::Quantified { quantifier, op } = &node.head else {
            return;
        };
        if node.args.len() != 2 || !node.subqueries.is_empty() {
            return;
        }
        let hashed = matches!(
            (quantifier, op.operator.as_str()),
            (Quantifier::Any, "=") | (Quantifier::All, "<>")
        );
        let element = types::array_element(node.args[1].ty.oid);
        if hashed
            && let Some(element) = element
            && element == node.args[0].ty.oid
            && types::array_element(element).is_none()
            && !self.exempt_array(&node.args[1])
        {
            self.push_equality(element);
            self.push_hash(element);
        }
    }

    /// Whether an `= ANY`, `= SOME` or `<> ALL` operand's array is exempt
    /// from the hash function (D-9): a table's own column, read directly,
    /// through FROM-subquery output columns that are that column, or through
    /// a join's column read from a copy that is; or an `ARRAY[…]` of fewer
    /// than 9 elements of a type that is not an array type. The cast nodes
    /// over the array are skipped, a length coercion's among them.
    fn exempt_array(&self, array: &Expr) -> bool {
        let mut node = array;
        while matches!(node.head, Head::Cast(_) | Head::LengthCoercion { .. })
            && let [arg] = node.args.as_slice()
        {
            node = arg;
        }
        match &node.head {
            Head::Array => {
                node.args.len() < 9
                    && node
                        .args
                        .first()
                        .is_none_or(|first| types::array_element(first.ty.oid).is_none())
            }
            Head::Column {
                rte, attno, name, ..
            } => self.own_column(*rte, *attno, name),
            _ => false,
        }
    }

    /// Whether the column `attno` (named `name`) of the entry `rte` is a
    /// table's own column (D-9): the entry is a relation; or a FROM subquery
    /// whose output column there is that column; or a join whose column, at
    /// that attribute number, is read from a copy that is.
    fn own_column(&self, rte: usize, attno: u16, name: &str) -> bool {
        match self.statement.range_table.get(rte).map(|entry| &entry.kind) {
            Some(RteKind::Relation { .. }) => true,
            Some(RteKind::Subquery { query }) => match select_item_at(&query.body, attno) {
                Some(Expr {
                    head:
                        Head::Column {
                            rte,
                            attno: inner,
                            name: inner_name,
                            ..
                        },
                    ..
                }) => self.own_column(*rte, *inner, inner_name),
                _ => false,
            },
            Some(RteKind::Join { .. }) => self.statement.range_table[rte]
                .columns
                .iter()
                .find(|column| column.attno == attno && column.name == name)
                .and_then(|column| column.source)
                .is_some_and(|source| self.own_column(source, attno, name)),
            _ => false,
        }
    }

    /// F1 (card C-2h, D-8): the equality of the subquery's side of an IN,
    /// NOT IN, `= ANY` or `= SOME` subquery, after the node's own function;
    /// and, inside such a subquery and inside an EXISTS subquery, the
    /// equality of the own side of a top-level AND-term of the top-level
    /// SELECT's WHERE that compares the subquery's own columns with the
    /// enclosing query's, after that comparison's own function.
    fn subquery_side_equality(&mut self, node: &Expr, place: Place) {
        match &node.head {
            Head::Quantified { op, .. } if op.operator == "=" => {
                if let Some(ty) = node.subqueries.first().and_then(compared_type) {
                    self.push_equality(ty);
                }
            }
            _ => {}
        }
        let Some(level) = place.side else {
            return;
        };
        let Head::Op(op) = &node.head else {
            return;
        };
        if op.operator != "=" || node.args.len() != 2 {
            return;
        }
        // A side's own columns and those of its subqueries, a FROM's not included: what
        // this decides is where in the record the equality stands, not whether it does,
        // since the closure holds the function of every operator called (C-2j-F1).
        let own = |arg: &Expr| {
            let mut own = 0usize;
            let mut other = 0usize;
            let mut count = |node: &Expr| match node.head {
                Head::Column { .. } if node.var_level == level => own += 1,
                Head::Column { .. } => other += 1,
                _ => {}
            };
            for_each_node(arg, &mut |node| {
                count(node);
                for subquery in &node.subqueries {
                    subquery.query.for_each_expr(&mut count);
                }
            });
            match (own, other) {
                (0, _) => 0,
                (_, 0) => 1,
                _ => 2,
            }
        };
        let (left, right) = (own(&node.args[0]), own(&node.args[1]));
        let side = match (left, right) {
            (1, 2) => Some(&node.args[0]),
            (2, 1) => Some(&node.args[1]),
            _ => None,
        };
        if let Some(side) = side {
            self.push_equality(side.ty.oid);
        }
    }

    /// The equality of the type of every enclosing query's column that an ANY
    /// subquery standing as a top-level AND-term of a WHERE or an ON reads (card
    /// C-2w). PG17 makes such a subquery a lateral FROM item and may keep its rows
    /// in a Memoize node, keyed by those columns with their types' equality, which
    /// it checks (`convert_ANY_sublink_to_join`, `paraminfo_get_equal_hashops`,
    /// `ExecBuildParamSetEqual`). A column of a FROM subquery stands there as its
    /// expression once PG17 pulls that subquery up, so the columns below it count
    /// too, and so does the copy a merged column reads. A FULL join's COALESCE keeps
    /// its copies whole there, and their types' equality is the USING comparison's.
    /// The columns of a set operation or a VALUES list stay columns; of a set
    /// operation this follows the first operand's all the same. By iteration, the
    /// subqueries of either, those in a FROM included ([`for_each_below`]).
    fn outer_columns(&mut self, node: &Expr, place: Place) {
        let (Head::Quantified { quantifier, .. }, Some(outer)) = (&node.head, place.level) else {
            return;
        };
        if *quantifier != Quantifier::Any {
            return;
        }
        let statement = self.statement;
        let table = &statement.range_table;
        let mut found: Vec<(usize, u16, &str)> = Vec::new();
        for subquery in &node.subqueries {
            let below = Below::Query(&subquery.query);
            for_each_below(table, below, &mut |_| true, &mut |node| {
                found.extend(column_read(node).filter(|_| node.var_level <= outer));
            });
        }
        // Each column once, and then what it stands for in its own entry.
        found.reverse();
        while let Some((rte, attno, name)) = found.pop() {
            let Some(entry) = statement.range_table.get(rte) else {
                continue;
            };
            let Some((at, column)) =
                entry
                    .columns
                    .iter()
                    .enumerate()
                    .find(|(_, column)| match entry.kind {
                        RteKind::Join { .. } => column.name == name,
                        _ => column.attno == attno,
                    })
            else {
                continue;
            };
            if !self.followed.insert((rte, at)) {
                continue;
            }
            self.push_equality(column.r#type.oid);
            match &entry.kind {
                RteKind::Subquery { query } => {
                    if !self.read.contains(&std::ptr::from_ref(query))
                        && let Some(item) = select_item_at(&query.body, attno)
                    {
                        let read = &mut self.read;
                        let mut enters = |query: &_| read.insert(std::ptr::from_ref(query));
                        for_each_below(table, Below::Node(item), &mut enters, &mut |node| {
                            found.extend(column_read(node));
                        });
                    }
                }
                RteKind::Join { .. } => {
                    found.extend(column.source.map(|source| (source, column.attno, name)));
                }
                _ => {}
            }
        }
    }

    /// The calls of the body of the function `id` (card C-2h, D-12), once per
    /// record whatever times its function is called: each call node as a node
    /// of the statement at the function's place, among a body's calls, where
    /// no list and no subquery side is judged; their own bodies follow them,
    /// depth first.
    fn body_calls(&mut self, id: CatalogId) {
        if self.expanded.contains(&id) {
            return;
        }
        let body = self.catalog.function_body(id);
        if body.is_empty() {
            return;
        }
        self.expanded.push(id);
        for call in &body {
            self.tree(
                call,
                Place {
                    in_body: true,
                    ..Place::default()
                },
            );
        }
    }

    /// The node's types for the closure's step 1 (card C-2h, D-10): the
    /// argument types, as bound, of an operator call (an ANY or ALL over an
    /// array adding its element type, over a subquery its output type, as an
    /// IN subquery does); the argument types of a function call that returns
    /// bool; and bool where a bool expression that is no call stands as a qual.
    fn node_types(&mut self, node: &Expr, place: Place) {
        let types_in: Vec<u32> = match &node.head {
            Head::Op(_) | Head::IsDistinctFrom { .. } | Head::Nullif { .. } => {
                node.args.iter().map(|arg| arg.ty.oid).collect()
            }
            Head::Func(_) if node.ty.oid == types::BOOL => {
                node.args.iter().map(|arg| arg.ty.oid).collect()
            }
            Head::Quantified { .. } => {
                let mut types_in = vec![node.args[0].ty.oid];
                match (node.subqueries.first(), node.args.get(1)) {
                    (Some(subquery), _) => {
                        types_in.extend(compared_type(subquery));
                    }
                    (None, Some(array)) => types_in.extend(types::array_element(array.ty.oid)),
                    (None, None) => {}
                }
                types_in
            }
            _ if node.ty.oid == types::BOOL && place.in_qual && stands_as_qual(&node.head) => {
                vec![types::BOOL]
            }
            _ => Vec::new(),
        };
        for r#type in types_in {
            if !self.types.contains(&r#type) {
                self.types.push(r#type);
            }
        }
    }

    /// Rule i (card C-2h, D-6, D-7): the equalities, query by query in
    /// `for_each_expr`'s order, after the walk: the statement's query with
    /// the queries inside it, then the DML clauses' subqueries, then each FROM
    /// subquery by range-table order.
    fn equalities(&mut self) {
        let statement = self.statement;
        if let Some(query) = &statement.query {
            self.query_equalities(query);
        }
        let mut roots: Vec<&Expr> = Vec::new();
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
        for join in statement.dml_joins() {
            roots.extend(join.on.iter());
            roots.extend(join.using.iter());
        }
        for root in roots {
            let mut subqueries: Vec<&BoundQuery> = Vec::new();
            for_each_node(root, &mut |node| {
                subqueries.extend(
                    node.subqueries
                        .iter()
                        .map(|subquery| subquery.query.as_ref()),
                );
            });
            for subquery in subqueries {
                self.query_equalities(subquery);
            }
        }
        for entry in &statement.range_table {
            if let RteKind::Subquery { query } = &entry.kind {
                self.query_equalities(query);
            }
        }
    }

    /// One query's equalities: its body's, then under WITH TIES its ORDER BY
    /// items', then the expression subqueries of its roots, in
    /// `push_query_roots`' order.
    fn query_equalities(&mut self, query: &BoundQuery) {
        if !self.compared.insert(std::ptr::from_ref(query)) {
            return;
        }
        self.body_equalities(&query.body, Some(query));
        self.ties_equalities(query);
        let mut roots = Vec::new();
        push_query_roots(query, &mut roots);
        for root in roots {
            let mut subqueries: Vec<&BoundQuery> = Vec::new();
            for_each_node(root, &mut |node| {
                subqueries.extend(
                    node.subqueries
                        .iter()
                        .map(|subquery| subquery.query.as_ref()),
                );
            });
            for subquery in subqueries {
                self.query_equalities(subquery);
            }
        }
    }

    /// The equality of each ORDER BY item's type, as the item was bound, of a
    /// query with FETCH FIRST … WITH TIES (card C-2w): PG17's Limit node finds the
    /// ties with it (`create_limit_plan`, `ExecInitLimit`). WITH TIES and the ORDER
    /// BY may stand on different parentheses of one query (§2.6).
    fn ties_equalities(&mut self, query: &BoundQuery) {
        let (mut ties, mut keys, mut query) = (false, Vec::new(), query);
        loop {
            ties |= query.with_ties;
            keys.extend(&query.order_by);
            match &query.body {
                SetExpr::Query(inner) => query = inner,
                _ => break,
            }
        }
        for key in keys.into_iter().filter(|_| ties) {
            self.push_equality(match &key.key {
                OrderKey::SelectItem { ty, .. } => ty.oid,
                OrderKey::Expr(expr) => expr.ty.oid,
            });
        }
    }

    /// A body's equalities: a SELECT's (its GROUP BY items, its DISTINCT
    /// aggregates' arguments, its DISTINCT's output columns); a parenthesized
    /// query's own; a set operation's operands' from left to right, each step
    /// then the equality of its common types unless it is UNION ALL alone;
    /// nothing
    /// of a VALUES list, whose rows' subqueries are the holding query's roots'.
    fn body_equalities(&mut self, body: &SetExpr, query: Option<&BoundQuery>) {
        match body {
            SetExpr::Select(select) => self.select_equalities(select, query),
            SetExpr::Values(_) => {}
            SetExpr::Query(query) => self.query_equalities(query),
            SetExpr::SetOperation { first, rest, .. } => {
                self.body_equalities(first, None);
                for step in rest {
                    self.body_equalities(&step.right, None);
                    // UNION ALL alone is excepted: INTERSECT ALL and EXCEPT ALL
                    // are not (§5.1: "with ALL or without, UNION ALL excepted").
                    let union_all = matches!(step.operator, SetOperator::Union) && step.all;
                    if !union_all {
                        for r#type in &step.common_types {
                            self.push_equality(r#type.oid);
                        }
                    }
                }
            }
        }
    }

    /// A SELECT's equalities (D-6, D-7): each GROUP BY item's type, a
    /// referred select item's being the type GROUP BY bound it with (card
    /// C-2l), then each argument's type of the SELECT's aggregates written
    /// with DISTINCT over two or more arguments, in the walk's order over the
    /// SELECT's roots and their subqueries; then each output column's type,
    /// when DISTINCT.
    fn select_equalities(&mut self, select: &BoundSelect, query: Option<&BoundQuery>) {
        for key in &select.group_by {
            let r#type = match key {
                GroupKey::SelectItem { ty, .. } => *ty,
                GroupKey::Expr(expr) => expr.ty,
            };
            self.push_equality(r#type.oid);
        }
        let mut roots = Vec::new();
        if self.distinct_levels.contains(&select.level) {
            match query {
                Some(query) => push_query_roots(query, &mut roots),
                None => push_select_roots(select, &mut roots),
            }
        }
        let table = &self.statement.range_table;
        for root in roots {
            // The walk's order over the SELECT's roots and their subqueries, those
            // in a FROM included: an aggregate of this SELECT may stand there.
            for_each_below(table, Below::Node(root), &mut |_| true, &mut |node| {
                if distinct_arguments(node) == Some(select.level) {
                    for arg in &node.args {
                        self.push_equality(arg.ty.oid);
                    }
                }
            });
        }
        for output in select.outputs.iter().filter(|_| select.distinct) {
            self.push_equality(output.r#type.oid);
        }
    }

    /// Rule j (card C-2h, D-11, D-15): for each relation entry in range-table
    /// order, read from the catalog, its CHECK constraints, then the defaults
    /// the statement makes the row take, then its stored generated columns,
    /// each in catalog order; each expression is walked by rule h, a CHECK
    /// standing as a qual, and none of their columns is a read (rule b does
    /// not run on them).
    fn catalog_expressions(&mut self) {
        let statement = self.statement;
        let target = dml_target(statement);
        for (rte, entry) in statement.range_table.iter().enumerate() {
            let RteKind::Relation {
                id, schema, name, ..
            } = &entry.kind
            else {
                continue;
            };
            let Some(relation) = self
                .catalog
                .namespace(schema)
                .and_then(|schema| self.catalog.relation(schema, name))
            else {
                continue;
            };
            if relation.id != *id {
                continue;
            }
            for check in &relation.checks {
                self.tree(
                    check,
                    Place {
                        in_qual: true,
                        ..Place::default()
                    },
                );
            }
            // Only the DML target's row is written (D-11): DELETE writes none.
            if Some(rte) == target {
                for column in &relation.columns {
                    if self.takes_default(column.attno)
                        && let Some(default) = &column.default
                    {
                        self.tree(default, Place::default());
                    }
                }
                if !matches!(statement.kind, StatementKind::Delete) {
                    for column in &relation.columns {
                        if let Some(generated) = &column.generated {
                            self.tree(generated, Place::default());
                        }
                    }
                }
            }
        }
    }

    /// Whether the statement makes the target's column `attno` take its
    /// default (D-11): an INSERT's columns omitted from its column list, and
    /// every column with DEFAULT VALUES; a column whose VALUES row item is
    /// DEFAULT; an UPDATE's or DO UPDATE's assignment written DEFAULT.
    fn takes_default(&self, attno: u16) -> bool {
        let statement = self.statement;
        if let Some(insert) = &statement.insert {
            if insert.default_values {
                return true;
            }
            if !insert.columns.contains(&attno) {
                return true;
            }
            if let Some(query) = &statement.query
                && let SetExpr::Values(values) = &query.body
            {
                for row in &values.rows {
                    if let Some(expr) = row
                        .iter()
                        .zip(&insert.columns)
                        .find(|(_, column)| **column == attno)
                        .map(|(expr, _)| expr)
                        && matches!(expr.head, Head::Default)
                    {
                        return true;
                    }
                }
            }
        }
        let mut assignments: Vec<&Assignment> = Vec::new();
        if let Some(update) = &statement.update {
            assignments.extend(update.assignments.iter());
        }
        if let Some(conflict) = statement
            .insert
            .as_ref()
            .and_then(|insert| insert.conflict.as_ref())
            && let ConflictAction::DoUpdate {
                assignments: conflict_assignments,
                ..
            } = &conflict.action
        {
            assignments.extend(conflict_assignments.iter());
        }
        assignments.into_iter().any(|assignment| {
            assignment.attno == attno && matches!(assignment.value.head, Head::Default)
        })
    }

    /// Rule k (card C-2h, D-10): the type-family closure over the types the
    /// walk and rule j gathered, in first-met order. Step 2 adds each type's
    /// families' class input types, once, after every first-met type; step 3
    /// takes each type's families in `type_families`' order, btree before
    /// hash, each family once, and over every ordered pair of the final set
    /// its members by strategy, its procedures by number, and the negator of
    /// its `=` member; step 4 takes each operator call's negator in the
    /// walk's order. Each function once by id.
    fn closure(&mut self) {
        let mut set = self.types.clone();
        for r#type in self.types.clone() {
            for family in self.catalog.type_families(r#type) {
                for input in family.class_inputs {
                    if !set.contains(&input) {
                        set.push(input);
                    }
                }
            }
        }
        let mut families_done: Vec<u64> = Vec::new();
        for r#type in &set {
            let mut families = self.catalog.type_families(*r#type);
            families.sort_by_key(|family| family.method == AccessMethod::Hash);
            for family in families {
                if families_done.contains(&family.id.0) {
                    continue;
                }
                families_done.push(family.id.0);
                let equality = match family.method {
                    AccessMethod::Btree => 3,
                    AccessMethod::Hash => 1,
                };
                for left in &set {
                    for right in &set {
                        let members = self.catalog.family_operators(family.id, *left, *right);
                        for member in &members {
                            self.push(member.function.clone());
                        }
                        for proc in self.catalog.family_procs(family.id, *left, *right) {
                            self.push(proc.function);
                        }
                        for member in members.iter().filter(|member| member.strategy == equality) {
                            if let Some(negator) = &member.negator {
                                self.push(negator.clone());
                            }
                        }
                    }
                }
            }
        }
        for negator in std::mem::take(&mut self.negators) {
            self.push(negator);
        }
    }

    /// Add a function to the record, once by id: the first place wins.
    fn push(&mut self, function: FuncRef) {
        if !self.functions.iter().any(|f| f.id == function.id) {
            self.functions.push(function);
        }
    }

    /// The equality function (§1.2) of the type, when the catalog's row has one.
    fn push_equality(&mut self, r#type: u32) {
        if let Some(equality) = self.catalog.type_of(r#type).and_then(|t| t.equality) {
            self.push(equality);
        }
    }

    /// The default hash function (§1.2) of the type, when the catalog's row has one.
    fn push_hash(&mut self, r#type: u32) {
        if let Some(hash) = self.catalog.type_of(r#type).and_then(|t| t.hash) {
            self.push(hash);
        }
    }
}

/// The operator of a node that goes through one: an operator call, IS
/// DISTINCT FROM, IN a subquery and ANY or ALL; `None` for every other node.
fn op_head(head: &Head) -> Option<&OpHead> {
    match head {
        Head::Op(op) | Head::IsDistinctFrom { operator: op, .. } | Head::Quantified { op, .. } => {
            Some(op)
        }
        _ => None,
    }
}

/// Whether a node carries a qual down to its children: AND, OR, NOT and the
/// four boolean IS tests (§5.1's step 1).
fn carries_qual(head: &Head) -> bool {
    match head {
        Head::And | Head::Or | Head::Not => true,
        Head::Is(test) => matches!(
            test,
            crate::statement::IsTest::True
                | crate::statement::IsTest::NotTrue
                | crate::statement::IsTest::False
                | crate::statement::IsTest::NotFalse
        ),
        _ => false,
    }
}

/// Whether a bool node of this kind stands as a qual (§5.1's step 1): a
/// column or another bool expression that is no operator call and no function
/// call, the connectives aside.
fn stands_as_qual(head: &Head) -> bool {
    matches!(
        head,
        Head::Column { .. }
            | Head::Const { .. }
            | Head::Param { .. }
            | Head::Case { .. }
            | Head::Coalesce
            | Head::Greatest
            | Head::Least
            | Head::Cast(_)
            | Head::Exists
            | Head::ScalarSubquery
    )
}

/// Whether the node is one whose subquery's top-level WHEREs judge a
/// comparison with the enclosing query (D-8): IN, `= ANY` and `= SOME` over
/// a subquery, and EXISTS.
fn subquery_side(node: &Expr) -> bool {
    match &node.head {
        Head::Exists => true,
        Head::Quantified { op, .. } => op.operator == "=",
        _ => false,
    }
}

/// The one SELECT a body is, through the parentheses of nested queries;
/// `None` for a VALUES list and for a set operation.
fn the_select(body: &SetExpr) -> Option<&BoundSelect> {
    let mut body = body;
    loop {
        match body {
            SetExpr::Select(select) => return Some(select),
            SetExpr::Query(query) => body = &query.body,
            SetExpr::Values(_) | SetExpr::SetOperation { .. } => return None,
        }
    }
}

/// The SELECT's select item at position `attno` (from 1), through parentheses
/// to the leftmost operand of a set operation; `None` for a VALUES list.
fn select_item_at(body: &SetExpr, attno: u16) -> Option<&Expr> {
    let mut body = body;
    loop {
        match body {
            SetExpr::Select(select) => {
                let index = usize::from(attno.checked_sub(1)?);
                return select.select_list.get(index).map(|item| &item.expr);
            }
            SetExpr::Query(query) => body = &query.body,
            SetExpr::SetOperation { first, .. } => body = first,
            SetExpr::Values(_) => return None,
        }
    }
}

/// Push the range-table entry of each FROM item of a query's body, parentheses and
/// set operations gone through: the item's relation, or its last join (card C-2w).
fn push_from_entries(query: &BoundQuery, entries: &mut Vec<usize>) {
    let mut bodies = vec![&query.body];
    while let Some(body) = bodies.pop() {
        match body {
            SetExpr::Select(select) => entries.extend(
                select
                    .from
                    .iter()
                    .map(|item| item.joins.last().map_or(item.base, |join| join.rte)),
            ),
            SetExpr::Values(_) => {}
            SetExpr::Query(query) => bodies.push(&query.body),
            SetExpr::SetOperation { first, rest, .. } => {
                bodies.push(first);
                bodies.extend(rest.iter().map(|step| step.right.as_ref()));
            }
        }
    }
}

/// The type an IN, ANY or ALL compares its subquery's output by: the one the output is
/// converted to, else its own (card C-2z).
fn compared_type(subquery: &Subquery) -> Option<u32> {
    let own = || subquery.outputs.first().map(|output| output.r#type.oid);
    (subquery.cast.as_ref().map(|cast| cast.ty.oid)).or_else(own)
}

/// The column a node refers to, when it is a reference: its entry, attribute number and
/// name (card C-2w).
fn column_read(node: &Expr) -> Option<(usize, u16, &str)> {
    match &node.head {
        Head::Column {
            rte, attno, name, ..
        } => Some((*rte, *attno, name)),
        _ => None,
    }
}

/// The level of the SELECT an aggregate written with DISTINCT over two or more arguments
/// belongs to; `None` for every other node (rule i).
fn distinct_arguments(node: &Expr) -> Option<usize> {
    match &node.head {
        Head::Func(call) if call.aggregate && call.distinct && node.args.len() >= 2 => {
            Some(call.level)
        }
        _ => None,
    }
}

/// The level of the output references (`rte == usize::MAX`) in a root, when
/// it has one (D-9).
fn output_ref_level(root: &Expr) -> Option<usize> {
    let mut level = None;
    root.for_each(&mut |node| {
        if level.is_none()
            && let Head::Column { rte, .. } = &node.head
            && *rte == usize::MAX
            && node.var_level != Expr::NO_LEVEL
        {
            level = Some(node.var_level);
        }
    });
    level
}

/// The roots of a SELECT's own clauses, in [`push_query_roots`]' order inside
/// the body: WHERE, GROUP BY, HAVING, the select list, its ORDER BY, and each
/// join's ON and USING comparisons, a select item a group key refers to
/// visited once, as that key ([`for_each_select_root`]; card C-2l).
fn push_select_roots<'a>(select: &'a BoundSelect, roots: &mut Vec<&'a Expr>) {
    for_each_select_root(select, &mut |_, expr| roots.push(expr));
}

/// What the walk visits of a query: an expression at its place, or the conversion of a
/// column of a set operation's operand from the type given (card C-2z).
enum Root<'a> {
    Expr(&'a Expr, Place),
    Cast(&'a OutputCast, u32),
}

/// The conversions of one side of a set operation's step, whose columns are `outputs`.
fn push_casts<'a>(
    casts: &'a [Option<OutputCast>],
    outputs: impl Iterator<Item = &'a PgType>,
    roots: &mut Vec<Root<'a>>,
) {
    for (cast, source) in casts.iter().zip(outputs) {
        roots.extend(cast.iter().map(|cast| Root::Cast(cast, source.oid)));
    }
}

/// A body's expression roots, as [`BoundStatement::for_each_expr`] visits
/// them, each with its place (rule h). Of a set operation, the conversions of a side of a
/// step come before that side's roots, as a cast comes before what it is over, and those
/// of the result so far before the step's right side (card C-2z). A SELECT's roots are of
/// its level; its WHERE stands as a qual, and as the top-level WHERE of a side subquery
/// when `side` is set, as is each arm's of a set operation.
fn collect_body_roots<'a>(body: &'a SetExpr, side: bool, in_body: bool, roots: &mut Vec<Root<'a>>) {
    match body {
        SetExpr::Select(select) => {
            let place = Place {
                level: Some(select.level),
                in_body,
                ..Place::default()
            };
            // The SELECT's roots in the walk's order, a select item a group
            // key refers to visited once, as that key (`for_each_select_root`;
            // card C-2l).
            for_each_select_root(select, &mut |root, expr| {
                let at = match root {
                    // The WHERE stands as a qual, and as the top-level WHERE
                    // of a side subquery when `side` is set; so do HAVING and
                    // an ON condition as quals.
                    SelectRoot::Where => Place {
                        in_qual: true,
                        side: side.then_some(select.level),
                        joins: true,
                        ..place
                    },
                    SelectRoot::Having | SelectRoot::JoinOn => Place {
                        in_qual: true,
                        joins: matches!(root, SelectRoot::JoinOn),
                        ..place
                    },
                    SelectRoot::GroupKey
                    | SelectRoot::Item
                    | SelectRoot::OrderKey
                    | SelectRoot::Using => place,
                };
                roots.push(Root::Expr(expr, at));
            });
        }
        SetExpr::Values(values) => {
            for row in &values.rows {
                for expr in row {
                    let level = output_ref_level(expr);
                    let place = Place {
                        level,
                        in_body,
                        ..Place::default()
                    };
                    roots.push(Root::Expr(expr, place));
                }
            }
        }
        SetExpr::Query(query) => collect_query_roots(query, side, in_body, roots),
        SetExpr::SetOperation { first, rest, .. } => {
            if let Some(step) = rest.first() {
                let columns = set_outputs(first).iter().map(|output| &output.r#type);
                push_casts(&step.left_casts, columns, roots);
            }
            collect_body_roots(first, side, in_body, roots);
            let mut before: Option<&SetOp> = None;
            for step in rest {
                if let Some(before) = before {
                    push_casts(&step.left_casts, before.common_types.iter(), roots);
                }
                before = Some(step);
                let columns = set_outputs(&step.right).iter().map(|output| &output.r#type);
                push_casts(&step.right_casts, columns, roots);
                collect_body_roots(&step.right, side, in_body, roots);
            }
        }
    }
}

/// A query's expression roots: its body's, then its ORDER BY, LIMIT and OFFSET
/// expressions, which are of the SELECT's level when the body is that SELECT,
/// else of the output references when it has one (D-9).
fn collect_query_roots<'a>(
    query: &'a BoundQuery,
    side: bool,
    in_body: bool,
    roots: &mut Vec<Root<'a>>,
) {
    collect_body_roots(&query.body, side, in_body, roots);
    let over = Place {
        level: the_select(&query.body).map(|select| select.level),
        in_body,
        ..Place::default()
    };
    for key in &query.order_by {
        // A reference to a select item was visited as that item (card C-2m).
        let OrderKey::Expr(expr) = &key.key else {
            continue;
        };
        let level = over.level.or_else(|| output_ref_level(expr));
        roots.push(Root::Expr(expr, Place { level, ..over }));
    }
    for expr in query.limit.iter().chain(query.offset.iter()) {
        let level = over.level.or_else(|| output_ref_level(expr));
        roots.push(Root::Expr(expr, Place { level, ..over }));
    }
}

/// Visit every node at or below the expression, each once, parent before
/// children, by iteration (B6). The subqueries' own expressions are not
/// visited here: [`for_each_below`] descends into them.
fn for_each_node<'a>(expr: &'a Expr, f: &mut dyn FnMut(&'a Expr)) {
    let mut stack = vec![expr];
    while let Some(node) = stack.pop() {
        f(node);
        stack.extend(node.args.iter().rev());
    }
}

/// Where [`for_each_below`] starts, and what it has still to visit.
enum Below<'a> {
    /// An expression.
    Node(&'a Expr),
    /// A query, whole.
    Query(&'a BoundQuery),
}

/// Visit every node at or below an expression or a query, each once, parent before
/// children: a node, the queries of its subqueries, then its children; of a query its
/// roots in [`push_query_roots`]' order, then the subqueries in its FROM. Those are
/// entries of the range table and no part of an expression, so a walk that goes from an
/// expression into its subqueries misses them: every such walk that decides what the
/// record holds is this one (card C-2w, rework 1). The walks over the whole statement
/// ([`Walk::walk_statement`], [`Walk::equalities`], [`for_each_query`]) take them from
/// the range table instead. `enters` says of each query met whether to visit it. By
/// iteration (B6).
fn for_each_below<'a>(
    table: &'a [Rte],
    start: Below<'a>,
    enters: &mut dyn FnMut(&'a BoundQuery) -> bool,
    f: &mut dyn FnMut(&'a Expr),
) {
    let mut stack = vec![start];
    while let Some(next) = stack.pop() {
        let query = match next {
            Below::Node(node) => {
                f(node);
                stack.extend(node.args.iter().rev().map(Below::Node));
                let subqueries = node.subqueries.iter().rev();
                stack.extend(subqueries.map(|subquery| Below::Query(&subquery.query)));
                continue;
            }
            Below::Query(query) => query,
        };
        if !enters(query) {
            continue;
        }
        // The stack is LIFO: the FROM first, to be visited last.
        let mut entries = Vec::new();
        push_from_entries(query, &mut entries);
        while let Some(rte) = entries.pop() {
            match table.get(rte).map(|entry| &entry.kind) {
                Some(RteKind::Subquery { query }) => stack.push(Below::Query(query)),
                Some(RteKind::Join { left, right, .. }) => entries.extend([*left, *right]),
                _ => {}
            }
        }
        let mut roots = Vec::new();
        push_query_roots(query, &mut roots);
        stack.extend(roots.into_iter().rev().map(Below::Node));
    }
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
        SetExpr::SetOperation { first, rest, .. } => {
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
/// implementing function, a cast's when its row has one (the length function
/// inside an array's cast is read where this is called), and a length
/// coercion's. NULLIF and `IN (subquery)` go through the `=` operator. A later
/// use of an operand calls nothing: the operand's first use, met before it,
/// holds the calls (card C-2m).
fn called_function(head: &Head) -> Option<&FuncRef> {
    match head {
        Head::Func(call) => Some(&call.function),
        Head::Op(op) | Head::IsDistinctFrom { operator: op, .. } | Head::Quantified { op, .. } => {
            Some(&op.function)
        }
        Head::Nullif { function } | Head::LengthCoercion { function, .. } => Some(function),
        Head::Cast(cast) => cast.function.as_ref(),
        Head::Column { .. }
        | Head::Const { .. }
        | Head::Param { .. }
        | Head::Operand
        | Head::Default
        | Head::And
        | Head::Or
        | Head::Not
        | Head::Is(_)
        | Head::Case { .. }
        | Head::Coalesce
        | Head::Greatest
        | Head::Least
        | Head::Exists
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
        SetExpr::SetOperation { first, rest, .. } => {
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
