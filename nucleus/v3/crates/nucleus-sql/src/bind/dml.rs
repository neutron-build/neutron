//! DML: INSERT, UPDATE and DELETE (card C-2a; docs/C-2-binder.md §3.8, §4).
//!
//! Invariant owned: **I-BIND-TYPES' DML half** — a listed column must exist
//! and appear once; with no list the first n columns are the targets; a row
//! of another width fails with §3.8's 42601; each value coerces to its
//! column's type and typmod in assignment context; `DEFAULT` is the column's
//! default; UPDATE … FROM and DELETE … USING add their items to the
//! statement's scope; RETURNING binds over the target and those items; and
//! ON CONFLICT's target must equal a unique index's or constraint's column
//! set, with `excluded` an item, and the target itself a named input, only
//! inside DO UPDATE's SET and WHERE (§3.8, §5.1); and each FROM or USING
//! item keeps its joins, their ON conditions and USING comparisons (§5.1).

use sqlparser::ast::{
    AssignmentTarget, ConflictTarget, Insert, OnConflictAction, SelectItem, SetExpr as ASetExpr,
    TableObject, Update,
};

use crate::bind::coerce;
use crate::bind::query::{coerce_query_to_columns, is_default};
use crate::bind::{Barrier, Binder, NamedInput, not_supported};
use crate::catalog::PgType;
use crate::error::BindError;
use crate::statement::{
    Assignment, BoundStatement, Clause, Conflict, ConflictAction, Delete, Expr, FromItem, Head,
    Insert as BoundInsert, OutputColumn, RteColumn, RteKind, SelectItem as BoundItem,
    StatementKind, Update as BoundUpdate,
};
use crate::types;

impl Binder<'_> {
    /// A SELECT, VALUES or set operation.
    pub(crate) fn bind_query_statement(
        mut self,
        query: &sqlparser::ast::Query,
    ) -> Result<BoundStatement, BindError> {
        self.output_clause = Clause::SelectList;
        let bound = self.bind_query(query)?;
        let outputs = bound.outputs.clone();
        self.finish_statement(StatementParts {
            kind: StatementKind::Select,
            query: Some(bound),
            where_clause: None,
            returning: Vec::new(),
            outputs,
            insert: None,
            update: None,
            delete: None,
        })
    }

    /// An INSERT (§3.8).
    pub(crate) fn bind_insert(mut self, insert: &Insert) -> Result<BoundStatement, BindError> {
        let TableObject::TableName(name) = &insert.table else {
            return Err(not_supported("INSERT targets that are not relations"));
        };
        self.push_level();
        let target = self.bind_relation(name, None)?;
        let target_rte = target.rte;
        let exposed = target.exposed.clone().unwrap_or_default();
        let columns = self.rte[target_rte].columns.clone();
        // The target's names: an input of this level only inside DO UPDATE's
        // SET and WHERE (§3.8), where `bind_conflict` registers them.
        let target_names = target.names.clone();
        self.add_item(target)?;
        // From the source, a reference to the target by its name cannot reach
        // it (§3.8; card C-2f, NIT-7): so the name paths are told of it until
        // the source is bound.
        self.insert_target = Some(target_rte);

        // The target list.
        let mut target_columns: Vec<u16> = Vec::new();
        for column in &insert.columns {
            let name = crate::bind::name::single_part(column, &mut self.notices)?;
            let attno = self.target_column(target_rte, &name, &exposed)?;
            if target_columns.contains(&attno) {
                return Err(BindError::ColumnRepeated(name));
            }
            target_columns.push(attno);
        }
        let listed = !target_columns.is_empty();

        // The source, with the scope rule of §2.4: the target is an item of the
        // statement's level, which the source cannot read: by its name, nor,
        // from a row bound in that level, by a bare column of it (§3.8; card
        // C-2i, D-7 (a)). What the source is: a VALUES list, which binds row
        // by row against the target's columns (§3.8), or a query.
        // The row path is for a VALUES list that is the whole source, with no
        // clause written on it (PG17 `transformInsertStmt`'s `isGeneralSelect`);
        // a VALUES source with an ORDER BY, a LIMIT, an OFFSET, a FETCH or a
        // locking clause is a general query, bound as INSERT … SELECT's is,
        // its clauses bound into the statement and recorded (card C-2f, D-5).
        let values_ast = match insert.source.as_ref().map(|source| source.body.as_ref()) {
            Some(ASetExpr::Values(values))
                if insert
                    .source
                    .as_ref()
                    .is_some_and(|source| plain_values(source)) =>
            {
                Some(values)
            }
            // A VALUES list with a clause on the source: a general query.
            Some(ASetExpr::Values(_)) => None,
            Some(
                ASetExpr::Select(_)
                | ASetExpr::Query(_)
                | ASetExpr::SetOperation { .. }
                | ASetExpr::Table(_)
                | ASetExpr::Insert(_)
                | ASetExpr::Update(_)
                | ASetExpr::Delete(_)
                | ASetExpr::Merge(_),
            )
            | None => None,
        };
        let mut query = None;
        let mut default_values = false;
        let mut width = 0;
        if insert.source.is_none() {
            default_values = true;
        } else if let Some(values) = values_ast {
            width = values
                .rows
                .first()
                .map(|row| row.content.len())
                .unwrap_or(0);
        } else {
            let source = insert
                .source
                .as_ref()
                .ok_or(BindError::NoStatement(usize::MAX))?;
            self.barriers.push((self.level(), Barrier::Subquery));
            let bound = self.bind_query(source);
            self.barriers.pop();
            let bound = bound?;
            width = bound.outputs.len();
            query = Some(bound);
        }
        if !default_values {
            if !listed {
                // The table's first n columns.
                if width > columns.len() {
                    return Err(BindError::InsertMoreExpressions);
                }
                target_columns = columns.iter().take(width).map(|c| c.attno).collect();
            } else {
                if width > target_columns.len() {
                    return Err(BindError::InsertMoreExpressions);
                }
                if width < target_columns.len() {
                    return Err(BindError::InsertMoreTargets);
                }
            }
        } else {
            target_columns.clear();
        }
        let targets: Vec<(PgType, String)> = target_columns
            .iter()
            .map(|attno| {
                let column = columns.iter().find(|c| c.attno == *attno);
                (
                    column.map(|c| c.r#type).unwrap_or_else(types::unknown),
                    column.map(|c| c.name.clone()).unwrap_or_default(),
                )
            })
            .collect();
        if let Some(values) = values_ast {
            // Each value is bound against its own column (PG17's `transformInsertRow`):
            // no type is taken across the rows first.
            let mut rows = Vec::with_capacity(values.rows.len());
            for row in &values.rows {
                if row.content.len() > target_columns.len() {
                    return Err(BindError::InsertMoreExpressions);
                }
                if row.content.len() < target_columns.len() {
                    return Err(BindError::InsertMoreTargets);
                }
                let mut bound = Vec::with_capacity(row.content.len());
                for (expr, (ty, name)) in row.content.iter().zip(&targets) {
                    bound.push(self.bind_insert_value(expr, *ty, name)?);
                }
                rows.push(bound);
            }
            let outputs: Vec<OutputColumn> = targets
                .iter()
                .map(|(ty, name)| OutputColumn {
                    name: name.clone(),
                    r#type: *ty,
                    relation: None,
                    attno: None,
                })
                .collect();
            query = Some(crate::statement::BoundQuery {
                body: crate::statement::SetExpr::Values(crate::statement::BoundValues {
                    rows,
                    outputs: outputs.clone(),
                }),
                outputs,
                order_by: Vec::new(),
                limit: None,
                offset: None,
                with_ties: false,
                locks: Vec::new(),
            });
        } else if let Some(bound) = query.as_mut() {
            coerce_query_to_columns(&mut self, bound, &targets)?;
        }
        // The source is bound: the target's name is DO UPDATE's and RETURNING's to reach (§3.8).
        self.insert_target = None;
        let conflict = self.bind_conflict(insert, target_rte, &columns, &exposed, &target_names)?;
        // RETURNING reaches the target by its name too (§3.8; card C-2i, D-7
        // (b); PG 17.11 runs `INSERT INTO t VALUES (2) RETURNING t.a`): its
        // name is an input of the statement's level while RETURNING binds,
        // as it is inside DO UPDATE's SET and WHERE, and no longer after.
        let level = self.level();
        for input in &target_names {
            self.register_name(input.clone())?;
        }
        let returning = self.bind_returning(insert.returning.as_deref());
        // The names are no input after RETURNING, whichever way it ended
        // (the error is returned below). The level is read as one that may be
        // absent, as every index into `levels` is (card C-2i, rework: the
        // gate's NIT).
        if let Some(open) = self.levels.get_mut(level) {
            for _ in 0..target_names.len() {
                open.names.pop();
            }
        }
        let (returning, outputs) = returning?;
        let insert = BoundInsert {
            target: target_rte,
            columns: target_columns,
            default_values,
            conflict,
        };
        self.pop_level();
        self.finish_statement(StatementParts {
            kind: StatementKind::Insert,
            query,
            where_clause: None,
            returning,
            outputs,
            insert: Some(insert),
            update: None,
            delete: None,
        })
    }

    /// One value of a VALUES row (§3.8): `DEFAULT` is the column's default;
    /// anything else is bound and coerced to the column's type and typmod in
    /// assignment context.
    fn bind_insert_value(
        &mut self,
        expr: &sqlparser::ast::Expr,
        ty: PgType,
        column: &str,
    ) -> Result<Expr, BindError> {
        if is_default(expr) {
            return Ok(Expr::leaf(ty, Head::Default));
        }
        let bound = self.bind_expr(expr, Clause::Values)?;
        coerce::to_column(self, bound, ty, column)
    }

    /// ON CONFLICT (§3.8). `target_names` are the target's named inputs
    /// (§2.4): inside DO UPDATE's SET and WHERE the target is a named input
    /// of the statement's level too, where a reference to it by its name is
    /// a column of the target's entry (card C-2c, D-2).
    fn bind_conflict(
        &mut self,
        insert: &Insert,
        target_rte: usize,
        columns: &[RteColumn],
        exposed: &str,
        target_names: &[NamedInput],
    ) -> Result<Option<Conflict>, BindError> {
        let Some(on) = &insert.on else {
            return Ok(None);
        };
        let sqlparser::ast::OnInsert::OnConflict(on_conflict) = on else {
            return Err(not_supported("ON DUPLICATE KEY UPDATE"));
        };
        let mut target_columns = Vec::new();
        match &on_conflict.conflict_target {
            None => {}
            Some(ConflictTarget::Columns {
                columns: names,
                predicate: None,
            }) => {
                for ident in names {
                    let name = crate::bind::name::identifier(ident, &mut self.notices);
                    let attno = self.target_column(target_rte, &name, exposed)?;
                    target_columns.push(attno);
                }
                // The set must equal that of a unique index or constraint.
                let mut wanted = target_columns.clone();
                wanted.sort_unstable();
                let Some(relation) = self.relation_of(target_rte) else {
                    return Err(BindError::NoUniqueConstraint);
                };
                let matched = relation.unique_sets.iter().any(|set| {
                    let mut set = set.clone();
                    set.sort_unstable();
                    set == wanted
                });
                if !matched {
                    return Err(BindError::NoUniqueConstraint);
                }
            }
            Some(ConflictTarget::OnConstraint(_)) => {
                return Err(not_supported("ON CONFLICT ON CONSTRAINT"));
            }
            Some(ConflictTarget::Columns {
                predicate: Some(_), ..
            }) => return Err(not_supported("ON CONFLICT WHERE")),
        }
        let action = match &on_conflict.action {
            OnConflictAction::DoNothing => ConflictAction::DoNothing,
            OnConflictAction::DoUpdate(update) => {
                if target_columns.is_empty() {
                    return Err(BindError::ConflictUpdateNeedsTarget);
                }
                // `excluded` is an item here, with the target's columns.
                let excluded_columns: Vec<RteColumn> = columns
                    .iter()
                    .map(|c| RteColumn {
                        name: c.name.clone(),
                        attno: c.attno,
                        r#type: c.r#type,
                        source: None,
                    })
                    .collect();
                let count = excluded_columns.len();
                let rte = self.add_rte(
                    RteKind::Excluded { target: target_rte },
                    Some("excluded".to_owned()),
                    excluded_columns,
                );
                let excluded = self.simple_item_public(rte, count);
                self.register_factor(&excluded)?;
                self.add_item(excluded)?;
                // The target's name is an input here too, beside `excluded`
                // (§3.8, §5.1; card C-2c, D-2): a reference to the target by
                // its name inside DO UPDATE's SET and WHERE is a column of
                // the target's entry, as PG 17.11 binds §5.2's `r7` pairs.
                // The target's item is the level's already; only its name is
                // registered.
                for input in target_names {
                    self.register_name(input.clone())?;
                }
                let mut assigned = Vec::new();
                let mut assignments = Vec::new();
                for assignment in &update.assignments {
                    let sqlparser::ast::AssignmentTarget::ColumnName(name) = &assignment.target
                    else {
                        return Err(not_supported("multiple-column SET"));
                    };
                    let name = crate::bind::name::single_part(name, &mut self.notices)?;
                    let attno = self.target_column(target_rte, &name, exposed)?;
                    if assigned.contains(&attno) {
                        return Err(BindError::ColumnRepeated(name));
                    }
                    assigned.push(attno);
                    let ty = self.column_type(target_rte, attno);
                    let value =
                        self.bind_set_value(&assignment.value, ty, &name, Clause::ConflictSet)?;
                    assignments.push(Assignment { attno, value });
                }
                let where_clause = match &update.selection {
                    None => None,
                    Some(expr) => {
                        let bound = self.bind_expr(expr, Clause::ConflictWhere)?;
                        Some(coerce::to_boolean(self, bound, "WHERE")?)
                    }
                };
                // `excluded` is an item only inside DO UPDATE's SET and WHERE
                // (§3.8), and the target's name an input only there.
                let level = self.level();
                for _ in 0..target_names.len() {
                    self.levels[level].names.pop();
                }
                self.levels[level].names.pop();
                self.levels[level].items.pop();
                ConflictAction::DoUpdate {
                    assignments,
                    where_clause,
                }
            }
        };
        Ok(Some(Conflict {
            target_columns,
            action,
        }))
    }

    /// The right side of a SET or of a VALUES row: `DEFAULT` is the column's
    /// default; anything else is bound and coerced to the column (§3.8).
    fn bind_set_value(
        &mut self,
        expr: &sqlparser::ast::Expr,
        ty: PgType,
        column: &str,
        clause: Clause,
    ) -> Result<Expr, BindError> {
        if is_default(expr) {
            return Ok(Expr::leaf(ty, Head::Default));
        }
        let bound = self.bind_expr(expr, clause)?;
        coerce::to_column(self, bound, ty, column)
    }

    /// An UPDATE (§3.8).
    pub(crate) fn bind_update(mut self, update: &Update) -> Result<BoundStatement, BindError> {
        self.push_level();
        let target = self.bind_table_with_joins(&update.table)?;
        if !target.joins.is_empty() {
            return Err(not_supported("joins in an UPDATE target"));
        }
        let target_rte = target.rte;
        let exposed = target.exposed.clone().unwrap_or_default();
        self.add_item(target)?;
        let mut from = Vec::new();
        match &update.from {
            None => {}
            Some(sqlparser::ast::UpdateTableFromKind::AfterSet(items)) => {
                for item in items {
                    let mut bound = self.bind_table_with_joins(item)?;
                    // The item stays in the level with what binds the
                    // statement's WHERE and RETURNING, its names and columns;
                    // its joins stay in the bound statement, with their ON
                    // conditions and USING comparisons (§5.1).
                    let from_item = FromItem {
                        base: bound.base,
                        joins: std::mem::take(&mut bound.joins),
                    };
                    from.push(from_item);
                    self.add_item(bound)?;
                }
            }
            Some(sqlparser::ast::UpdateTableFromKind::BeforeSet(_)) => {
                return Err(not_supported("UPDATE FROM before SET"));
            }
        }
        let mut assigned = Vec::new();
        let mut assignments = Vec::new();
        for assignment in &update.assignments {
            let AssignmentTarget::ColumnName(name) = &assignment.target else {
                return Err(not_supported("multiple-column SET"));
            };
            let name = crate::bind::name::single_part(name, &mut self.notices)?;
            let attno = self.target_column(target_rte, &name, &exposed)?;
            if assigned.contains(&attno) {
                return Err(BindError::ColumnRepeated(name));
            }
            assigned.push(attno);
            let ty = self.column_type(target_rte, attno);
            let value = self.bind_set_value(&assignment.value, ty, &name, Clause::Set)?;
            assignments.push(Assignment { attno, value });
        }
        let where_clause = self.bind_where(update.selection.as_ref())?;
        let (returning, outputs) = self.bind_returning(update.returning.as_deref())?;
        let bound = BoundUpdate {
            target: target_rte,
            assignments,
            from,
        };
        self.pop_level();
        self.finish_statement(StatementParts {
            kind: StatementKind::Update,
            query: None,
            where_clause,
            returning,
            outputs,
            insert: None,
            update: Some(bound),
            delete: None,
        })
    }

    /// A DELETE (§3.8).
    pub(crate) fn bind_delete(
        mut self,
        delete: &sqlparser::ast::Delete,
    ) -> Result<BoundStatement, BindError> {
        if !delete.tables.is_empty() {
            return Err(not_supported("multi-table DELETE"));
        }
        let sqlparser::ast::FromTable::WithFromKeyword(items) = &delete.from else {
            return Err(not_supported("DELETE without FROM"));
        };
        if items.len() != 1 {
            return Err(not_supported("DELETE from several relations"));
        }
        self.push_level();
        let target = self.bind_table_with_joins(&items[0])?;
        if !target.joins.is_empty() {
            return Err(not_supported("joins in a DELETE target"));
        }
        let target_rte = target.rte;
        self.add_item(target)?;
        let mut using = Vec::new();
        for item in delete.using.iter().flatten() {
            let mut bound = self.bind_table_with_joins(item)?;
            // As an UPDATE's FROM item (`bind_update`): the item stays in the
            // level for WHERE and RETURNING, and its joins stay bound (§5.1).
            let using_item = FromItem {
                base: bound.base,
                joins: std::mem::take(&mut bound.joins),
            };
            using.push(using_item);
            self.add_item(bound)?;
        }
        let where_clause = self.bind_where(delete.selection.as_ref())?;
        let (returning, outputs) = self.bind_returning(delete.returning.as_deref())?;
        let bound = Delete {
            target: target_rte,
            using,
        };
        self.pop_level();
        self.finish_statement(StatementParts {
            kind: StatementKind::Delete,
            query: None,
            where_clause,
            returning,
            outputs,
            insert: None,
            update: None,
            delete: Some(bound),
        })
    }

    /// A WHERE clause of UPDATE or DELETE, coerced to boolean (§3.7).
    fn bind_where(
        &mut self,
        selection: Option<&sqlparser::ast::Expr>,
    ) -> Result<Option<Expr>, BindError> {
        match selection {
            None => Ok(None),
            Some(expr) => {
                let bound = self.bind_expr(expr, Clause::Where)?;
                Ok(Some(coerce::to_boolean(self, bound, "WHERE")?))
            }
        }
    }

    /// RETURNING: over the target's columns and the FROM or USING items.
    fn bind_returning(
        &mut self,
        returning: Option<&[SelectItem]>,
    ) -> Result<(Vec<BoundItem>, Vec<OutputColumn>), BindError> {
        let mut select_list = Vec::new();
        let mut outputs = Vec::new();
        let Some(items) = returning else {
            return Ok((select_list, outputs));
        };
        let saved = self.output_clause;
        self.output_clause = Clause::Returning;
        let written = crate::bind::query::ast_items_public(items);
        let mut result = Ok(());
        for (item, (expr, alias)) in items.iter().zip(&written) {
            result = self.bind_select_item(item, *expr, *alias, &mut select_list, &mut outputs);
            if result.is_err() {
                break;
            }
        }
        self.output_clause = saved;
        result?;
        Ok((select_list, outputs))
    }

    /// `excluded` as an item: one entry with its columns.
    fn simple_item_public(&self, rte: usize, count: usize) -> crate::bind::Item {
        self.simple_item(rte, self.rte[rte].exposed.clone(), None, None, count)
    }

    /// The statement: every parameter determined (§3.3), and what §1.1 lists.
    /// The lowest number from 1 that no parameter was given or written with,
    /// or whose type is still undetermined, is 42P18; the list of types is
    /// made once there is none, so its length is the number of parameters met
    /// (card C-2m, D-4).
    fn finish_statement(self, parts: StatementParts) -> Result<BoundStatement, BindError> {
        for (expected, (index, oid)) in (1..).zip(&self.param_types) {
            if *index != expected || *oid == 0 {
                return Err(BindError::UndeterminedParameter(expected));
            }
        }
        Ok(BoundStatement {
            kind: parts.kind,
            range_table: self.rte,
            query: parts.query,
            where_clause: parts.where_clause,
            returning: parts.returning,
            outputs: parts.outputs,
            insert: parts.insert,
            update: parts.update,
            delete: parts.delete,
            param_types: self.param_types.into_values().collect(),
            notices: self.notices,
            effective_path: self.path,
            catalog_version: self.input.catalog.version(),
            role: self.input.role.to_owned(),
            search_path: self.input.search_path.to_owned(),
            // The privilege record is made from the whole statement at the
            // end of `bind` (§5.1, card C-2b); it is empty here.
            privileges: crate::privileges::PrivRecord::default(),
        })
    }
}

/// What the statement's parts are, before they become a [`BoundStatement`].
struct StatementParts {
    kind: StatementKind,
    query: Option<crate::statement::BoundQuery>,
    where_clause: Option<Expr>,
    returning: Vec<BoundItem>,
    outputs: Vec<OutputColumn>,
    insert: Option<BoundInsert>,
    update: Option<BoundUpdate>,
    delete: Option<Delete>,
}

/// Whether an INSERT's VALUES source is bound row by row (card C-2f, D-5):
/// when the source query holds no WITH, no ORDER BY, no LIMIT or OFFSET, no
/// FETCH and no locking clause. Each of them makes it a general query, as
/// PG17's `transformInsertStmt` reads `isGeneralSelect`.
fn plain_values(source: &sqlparser::ast::Query) -> bool {
    source.with.is_none()
        && source.order_by.is_none()
        && source.limit_clause.is_none()
        && source.fetch.is_none()
        && source.locks.is_empty()
}
