//! Queries: scopes, FROM and joins, grouping and ordering, set operations,
//! LIMIT and the row-locking clauses (card C-2a; docs/C-2-binder.md §2.4 to §2.6, §3.6, §4).
//!
//! Invariant owned: **I-BIND-NAMES** — a column reference resolves as §2.4
//! says (the innermost level first, one match binds, two fail, none moves out;
//! a subquery in FROM never sees its siblings); `*` expands in order with a
//! USING or NATURAL join's common columns first; the output columns are named
//! as §2.5 says; ORDER BY, GROUP BY and grouping follow §2.6 with its 42P10
//! and 42803 errors; and a set operation takes each output column's type
//! pairwise, left to right (§3.6). A set operation's chain is bound from its
//! leftmost operand by iteration and kept flat (B6).

use sqlparser::ast::{
    Distinct, Expr as AExpr, GroupByExpr, Ident, JoinConstraint, LockClause, LockType, OrderByExpr,
    Query, Select, SelectItem, SetExpr as ASetExpr, SetOperator, SetQuantifier, TableFactor,
    TableWithJoins,
};

use crate::bind::coerce::{self, Context, Failure};
use crate::bind::common::common_type;
use crate::bind::{Binder, Item, JoinColumn, Level, not_supported};
use crate::catalog::{PgType, RelationKind};
use crate::error::BindError;
use crate::statement::{
    BoundQuery, BoundSelect, BoundValues, Clause, Expr, FromItem, Head, Join, JoinKind, LockMode,
    NonBlock, OutputColumn, RteColumn, RteKind, SelectItem as BoundItem, SetExpr, SetOp, SortKey,
    UsingColumn,
};
use crate::types;

/// A query with nothing in it.
pub(crate) fn empty_query() -> BoundQuery {
    BoundQuery {
        body: SetExpr::Values(BoundValues {
            rows: Vec::new(),
            outputs: Vec::new(),
        }),
        outputs: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
        with_ties: false,
        locks: Vec::new(),
    }
}

/// The name of a set operation as the errors write it.
fn operator_name(op: &SetOperator) -> &'static str {
    match op {
        SetOperator::Union => "UNION",
        SetOperator::Intersect => "INTERSECT",
        SetOperator::Except => "EXCEPT",
        SetOperator::Minus => "MINUS",
    }
}

/// Whether `expr` is the bare word `DEFAULT`, as the pin builds it in a VALUES
/// row or an UPDATE's SET.
pub(crate) fn is_default(expr: &AExpr) -> bool {
    matches!(expr, AExpr::Identifier(id) if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("DEFAULT"))
}

/// The output columns of a body.
pub(crate) fn set_outputs(body: &SetExpr) -> &[OutputColumn] {
    match body {
        SetExpr::Select(select) => &select.outputs,
        SetExpr::Values(values) => &values.outputs,
        SetExpr::Query(query) => &query.outputs,
        SetExpr::SetOperation { first, .. } => set_outputs(first),
    }
}

/// A select list as written: each item's expression and alias.
type AstItems<'a> = Vec<(Option<&'a AExpr>, Option<&'a Ident>)>;

pub(crate) fn ast_items_public(projection: &[SelectItem]) -> AstItems<'_> {
    projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(expr) => (Some(expr), None),
            SelectItem::ExprWithAlias { expr, alias } => (Some(expr), Some(alias)),
            SelectItem::ExprWithAliases { .. } => (None, None),
            SelectItem::QualifiedWildcard(_, _) | SelectItem::Wildcard(_) => (None, None),
        })
        .collect()
}

/// Whether a parse-tree expression is a bare literal of unknown type: a
/// string constant or NULL, parentheses aside.
fn is_bare_unknown_literal(expr: &AExpr) -> bool {
    let mut node = expr;
    while let AExpr::Nested(inner) = node {
        node = inner;
    }
    matches!(
        node,
        AExpr::Value(sqlparser::ast::ValueWithSpan {
            value: sqlparser::ast::Value::SingleQuotedString(_) | sqlparser::ast::Value::Null,
            ..
        })
    )
}

/// Whether a parse-tree expression is a bare integer constant.
fn integer_constant(expr: &AExpr) -> Option<usize> {
    match expr {
        AExpr::Value(value) => match &value.value {
            sqlparser::ast::Value::Number(text, false) => {
                if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                text.parse::<usize>().ok()
            }
            _ => None,
        },
        _ => None,
    }
}

impl Binder<'_> {
    /// Bind a query (docs/C-2-binder.md §4's queries).
    pub(crate) fn bind_query(&mut self, query: &Query) -> Result<BoundQuery, BindError> {
        // A query of its own resolves its outputs' unknowns, whatever its neighbour is.
        let saved = self.resolve_unknowns;
        self.resolve_unknowns = true;
        let bound = self.bind_query_inner(query);
        self.resolve_unknowns = saved;
        bound
    }

    fn bind_query_inner(&mut self, query: &Query) -> Result<BoundQuery, BindError> {
        let order_items: Option<&[OrderByExpr]> = match &query.order_by {
            Some(order) => match &order.kind {
                sqlparser::ast::OrderByKind::Expressions(items) => Some(items),
                sqlparser::ast::OrderByKind::All(_) => return Err(not_supported("ORDER BY ALL")),
            },
            None => None,
        };
        let mut body = self.bind_set_expr(&query.body, order_items)?;
        // A body that is not one SELECT: ORDER BY sees only the output columns (§2.6).
        let mut order_by = Vec::new();
        if let SetExpr::Select(select) = &mut body {
            order_by = std::mem::take(&mut select.order_by);
        }
        if let Some(items) = order_items {
            if !matches!(body, SetExpr::Select(_)) {
                for item in items {
                    order_by.push(self.bind_output_order(&body, item)?);
                }
            }
        }
        // LIMIT, OFFSET and FETCH (§3.7).
        let mut limit = None;
        let mut offset = None;
        let mut with_ties = false;
        match &query.limit_clause {
            None => {}
            Some(sqlparser::ast::LimitClause::LimitOffset {
                limit: l,
                offset: o,
                limit_by,
            }) => {
                if !limit_by.is_empty() {
                    return Err(not_supported("LIMIT BY"));
                }
                if let Some(expr) = l {
                    let bound = self.bind_expr(expr, Clause::Limit)?;
                    limit = Some(coerce::to_limit(self, bound, "LIMIT")?);
                }
                if let Some(offset_expr) = o {
                    let bound = self.bind_expr(&offset_expr.value, Clause::Limit)?;
                    offset = Some(coerce::to_limit(self, bound, "OFFSET")?);
                }
            }
            Some(sqlparser::ast::LimitClause::OffsetCommaLimit { .. }) => {
                return Err(not_supported("LIMIT offset, count"));
            }
        }
        if let Some(fetch) = &query.fetch {
            if fetch.percent {
                return Err(not_supported("FETCH PERCENT"));
            }
            with_ties = fetch.with_ties;
            match &fetch.quantity {
                None => {
                    limit = Some(Expr::leaf(
                        PgType::bare(types::INT8),
                        Head::Const {
                            text: Some("1".to_owned()),
                        },
                    ))
                }
                Some(expr) => {
                    let bound = self.bind_expr(expr, Clause::Limit)?;
                    limit = Some(coerce::to_limit(self, bound, "FETCH")?);
                }
            }
        }
        // The row-locking clauses (§4).
        let mut locks = Vec::new();
        for lock in &query.locks {
            self.check_lock(&body, lock)?;
            let mode = match lock.lock_type {
                LockType::Update => LockMode::Update,
                LockType::Share => LockMode::Share,
            };
            let nonblock = match lock.nonblock {
                None => None,
                Some(sqlparser::ast::NonBlock::Nowait) => Some(NonBlock::Nowait),
                Some(sqlparser::ast::NonBlock::SkipLocked) => Some(NonBlock::SkipLocked),
            };
            let candidates = locked_relations(self, &body);
            let targets: Vec<usize> = match &lock.of {
                None => candidates.iter().map(|(rte, _)| *rte).collect(),
                Some(name) => {
                    let parts = crate::bind::name::object_name(name, &mut self.notices)?;
                    if parts.parts.len() != 1 {
                        return Err(BindError::LockRelationNotFound(parts.written.clone()));
                    }
                    let wanted = parts.parts[0].clone();
                    match candidates.iter().find(|(_, exposed)| *exposed == wanted) {
                        None => return Err(BindError::LockRelationNotFound(wanted)),
                        Some((rte, _)) => vec![*rte],
                    }
                }
            };
            for rte in targets {
                locks.push(crate::statement::RowLock {
                    mode,
                    rte,
                    nonblock,
                });
            }
        }
        let outputs = set_outputs(&body).to_vec();
        Ok(BoundQuery {
            body,
            outputs,
            order_by,
            limit,
            offset,
            with_ties,
            locks,
        })
    }

    /// ORDER BY over a body that is not one SELECT: an output column's name
    /// or position, and nothing else (§2.6).
    fn bind_output_order(
        &mut self,
        body: &SetExpr,
        item: &OrderByExpr,
    ) -> Result<SortKey, BindError> {
        let outputs = set_outputs(body);
        let position = match integer_constant(&item.expr) {
            Some(position) => position,
            None => match &item.expr {
                AExpr::Identifier(id) => {
                    let name = crate::bind::name::identifier(id, &mut self.notices);
                    match outputs.iter().filter(|o| o.name == name).count() {
                        1 => outputs
                            .iter()
                            .position(|o| o.name == name)
                            .map(|p| p + 1)
                            .unwrap_or(0),
                        _ => return Err(BindError::ColumnNotFound(name)),
                    }
                }
                _ => {
                    // An expression over nothing: its columns do not exist here.
                    let bound = self.bind_expr(&item.expr, Clause::OrderBy)?;
                    return Ok(SortKey {
                        expr: bound,
                        desc: is_desc(item),
                        nulls_first: item.options.nulls_first,
                    });
                }
            },
        };
        let found = if position >= 1 {
            outputs.get(position - 1)
        } else {
            None
        };
        let Some(column) = found else {
            return Err(BindError::OrderByPosition(position));
        };
        let expr = Expr::column(
            column.r#type,
            usize::MAX,
            column.attno.unwrap_or(0),
            column.name.clone(),
            Clause::OrderBy,
            Expr::NO_LEVEL,
        );
        Ok(SortKey {
            expr,
            desc: is_desc(item),
            nulls_first: item.options.nulls_first,
        })
    }

    /// §4's four restrictions, each naming its own clause.
    fn check_lock(&mut self, body: &SetExpr, lock: &LockClause) -> Result<(), BindError> {
        let word = match lock.lock_type {
            LockType::Update => "FOR UPDATE",
            LockType::Share => "FOR SHARE",
        };
        let select = match body {
            SetExpr::Select(select) => Some(select.as_ref()),
            SetExpr::Query(query) => match &query.body {
                SetExpr::Select(select) => Some(select.as_ref()),
                SetExpr::SetOperation { .. } => None,
                _ => None,
            },
            SetExpr::SetOperation { .. } => {
                return Err(not_supported(format!(
                    "{word} is not allowed with UNION/INTERSECT/EXCEPT"
                )));
            }
            SetExpr::Values(_) => None,
        };
        if let Some(select) = select {
            if select.distinct {
                return Err(not_supported(format!(
                    "{word} is not allowed with DISTINCT clause"
                )));
            }
            if !select.group_by.is_empty() {
                return Err(not_supported(format!(
                    "{word} is not allowed with GROUP BY clause"
                )));
            }
            if select.has_aggregate {
                return Err(not_supported(format!(
                    "{word} is not allowed with aggregate functions"
                )));
            }
        }
        Ok(())
    }

    /// Bind a query body, a chain of set operations included (§3.6).
    pub(crate) fn bind_set_expr(
        &mut self,
        node: &ASetExpr,
        order_items: Option<&[OrderByExpr]>,
    ) -> Result<SetExpr, BindError> {
        // The leftmost operand and the chain's steps, by iteration.
        let mut steps = Vec::new();
        let mut current = node;
        let mut first = loop {
            match current {
                ASetExpr::SetOperation {
                    left,
                    op,
                    set_quantifier,
                    right,
                } => {
                    steps.push((op, set_quantifier, right));
                    current = left;
                }
                other => {
                    // A leaf of a set operation keeps its unknowns for the common type (§3.6).
                    let saved = self.resolve_unknowns;
                    self.resolve_unknowns = steps.is_empty();
                    let bound = self.bind_set_leaf(other, order_items);
                    self.resolve_unknowns = saved;
                    break bound?;
                }
            }
        };
        if steps.is_empty() {
            return Ok(first);
        }
        steps.reverse();
        let mut rest: Vec<SetOp> = Vec::with_capacity(steps.len());
        for (op, quantifier, right) in steps {
            if matches!(op, SetOperator::Minus) {
                return Err(not_supported("MINUS"));
            }
            let operator = match op {
                SetOperator::Union => crate::statement::SetOperator::Union,
                SetOperator::Intersect => crate::statement::SetOperator::Intersect,
                SetOperator::Except => crate::statement::SetOperator::Except,
                SetOperator::Minus => crate::statement::SetOperator::Except,
            };
            let all = match quantifier {
                SetQuantifier::All => true,
                SetQuantifier::Distinct | SetQuantifier::None => false,
                SetQuantifier::ByName
                | SetQuantifier::AllByName
                | SetQuantifier::DistinctByName => {
                    return Err(not_supported("BY NAME"));
                }
            };
            let mut right = {
                let saved = self.resolve_unknowns;
                self.resolve_unknowns = false;
                let bound = self.bind_set_leaf(right, None);
                self.resolve_unknowns = saved;
                bound?
            };
            let left_types: Vec<PgType> = set_outputs(&first).iter().map(|o| o.r#type).collect();
            let right_types: Vec<PgType> = set_outputs(&right).iter().map(|o| o.r#type).collect();
            if left_types.len() != right_types.len() {
                return Err(BindError::SetOperationColumnCount(
                    operator_name(op).to_owned(),
                ));
            }
            let mut common = Vec::with_capacity(left_types.len());
            for (l, r) in left_types.iter().zip(right_types.iter()) {
                common.push(common_type(self, &[*l, *r], operator_name(op))?);
            }
            // Every operand so far takes the common type.
            coerce_set_outputs(self, &mut first, &common, operator_name(op))?;
            for step in &mut rest {
                let mut right = std::mem::replace(
                    step.right.as_mut(),
                    SetExpr::Values(BoundValues {
                        rows: Vec::new(),
                        outputs: Vec::new(),
                    }),
                );
                coerce_set_outputs(self, &mut right, &common, operator_name(op))?;
                step.right = Box::new(right);
            }
            coerce_set_outputs(self, &mut right, &common, operator_name(op))?;
            rest.push(SetOp {
                operator,
                all,
                right: Box::new(right),
            });
        }
        Ok(SetExpr::SetOperation {
            first: Box::new(first),
            rest,
        })
    }

    /// Bind a body that is not a set operation.
    fn bind_set_leaf(
        &mut self,
        node: &ASetExpr,
        order_items: Option<&[OrderByExpr]>,
    ) -> Result<SetExpr, BindError> {
        match node {
            ASetExpr::Select(select) => Ok(SetExpr::Select(Box::new(
                self.bind_select(select, order_items)?,
            ))),
            ASetExpr::Values(values) => {
                let rows = self.bind_values(&values.rows)?;
                let width = rows.first().map(|row| row.len()).unwrap_or(0);
                let outputs: Vec<OutputColumn> = (0..width)
                    .map(|i| OutputColumn {
                        name: format!("column{}", i + 1),
                        r#type: rows
                            .first()
                            .map(|row| row[i].ty)
                            .unwrap_or_else(types::unknown),
                        relation: None,
                        attno: None,
                    })
                    .collect();
                Ok(SetExpr::Values(BoundValues { rows, outputs }))
            }
            ASetExpr::Query(query) => Ok(SetExpr::Query(Box::new(self.bind_query(query)?))),
            // A set operation never reaches this function: `bind_set_expr` walks its chain.
            ASetExpr::SetOperation { .. } => Err(BindError::NoStatement(usize::MAX)),
            ASetExpr::Table(_) => Err(not_supported("TABLE")),
            ASetExpr::Insert(_)
            | ASetExpr::Update(_)
            | ASetExpr::Delete(_)
            | ASetExpr::Merge(_) => Err(not_supported("data-modifying queries")),
        }
    }

    /// A VALUES list: each column takes one type over every row (§3.6).
    fn bind_values(
        &mut self,
        rows: &[sqlparser::ast::Parens<Vec<AExpr>>],
    ) -> Result<Vec<Vec<Expr>>, BindError> {
        let Some(first_row) = rows.first() else {
            return Err(not_supported("VALUES with no row"));
        };
        let width = first_row.content.len();
        let mut bound_rows = Vec::with_capacity(rows.len());
        for row in rows {
            if row.content.len() != width {
                return Err(BindError::SetOperationColumnCount("VALUES".to_owned()));
            }
            let mut bound = Vec::with_capacity(width);
            for expr in &row.content {
                bound.push(self.bind_expr(expr, Clause::Values)?);
            }
            bound_rows.push(bound);
        }
        let mut columns = Vec::with_capacity(width);
        for column in 0..width {
            let types_in: Vec<PgType> = bound_rows.iter().map(|row| row[column].ty).collect();
            let common = common_type(self, &types_in, "VALUES")?;
            let all_unknown = types_in.iter().all(|t| t.oid == types::UNKNOWN);
            columns.push(if all_unknown && !self.resolve_unknowns {
                types::unknown()
            } else {
                common
            });
        }
        for row in &mut bound_rows {
            for (expr, column) in row.iter_mut().zip(&mut columns) {
                // A leaf of a set operation leaves an all-unknown column unknown.
                if !self.resolve_unknowns && column.oid == types::UNKNOWN {
                    continue;
                }
                let moved = std::mem::replace(expr, Expr::placeholder());
                *expr = coerce::coerce(
                    self,
                    moved,
                    PgType::bare(column.oid),
                    Context::Implicit,
                    &Failure::Implicit,
                )?;
                column.oid = expr.ty.oid;
            }
        }
        Ok(bound_rows)
    }

    /// A SELECT: one query level, bound in the doc's transform order.
    fn bind_select(
        &mut self,
        select: &Select,
        order_items: Option<&[OrderByExpr]>,
    ) -> Result<BoundSelect, BindError> {
        let level = self.push_level();
        let result = self.bind_select_inner(select, order_items, level);
        if result.is_err() {
            self.pop_level();
        }
        result
    }

    fn bind_select_inner(
        &mut self,
        select: &Select,
        order_items: Option<&[OrderByExpr]>,
        level: usize,
    ) -> Result<BoundSelect, BindError> {
        // FROM (§2.4).
        for item in &select.from {
            let bound = self.bind_table_with_joins(item)?;
            self.add_item(bound)?;
        }
        // WHERE (§3.7).
        let where_clause = match &select.selection {
            None => None,
            Some(expr) => {
                let bound = self.bind_expr(expr, Clause::Where)?;
                Some(coerce::to_boolean(self, bound, "WHERE")?)
            }
        };
        let written = ast_items_public(&select.projection);
        // GROUP BY (§2.6).
        let group_by_exprs: &[AExpr] = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => exprs,
            GroupByExpr::All(_) => &[],
        };
        let mut group_by = Vec::new();
        let mut group_columns = Vec::new();
        for expr in group_by_exprs {
            let bound = self.bind_group_by(expr, &written)?;
            if let Head::Column { rte, attno, .. } = &bound.head {
                group_columns.push((*rte, *attno));
            }
            group_by.push(bound);
        }
        // HAVING.
        let having = match &select.having {
            None => None,
            Some(expr) => {
                let bound = self.bind_expr(expr, Clause::Having)?;
                Some(coerce::to_boolean(self, bound, "HAVING")?)
            }
        };
        // The select list (§2.5).
        let mut select_list = Vec::new();
        let mut outputs = Vec::new();
        // The output items that are a bare unknown literal without an alias (§2.5's pair).
        let mut bare_literals = Vec::new();
        for (item, (expr, alias)) in select.projection.iter().zip(&written) {
            self.bind_select_item(item, *expr, *alias, &mut select_list, &mut outputs)?;
            if alias.is_none() && expr.is_some_and(is_bare_unknown_literal) {
                bare_literals.push(outputs.len() - 1);
            }
        }
        let distinct = matches!(select.distinct, Some(Distinct::Distinct));
        // ORDER BY (§2.6).
        let mut order_by = Vec::new();
        if let Some(items) = order_items {
            for item in items {
                let bound = self.bind_order_by(&written, &select_list, item, distinct)?;
                order_by.push(SortKey {
                    expr: bound,
                    desc: is_desc(item),
                    nulls_first: item.options.nulls_first,
                });
            }
        }
        // §2.6: in a grouped level, a column of the level outside every aggregate is ungrouped.
        let grouped = !group_by.is_empty() || having.is_some() || self.levels[level].has_aggregate;
        if grouped {
            // In a grouped level an unresolved literal is named by the type it
            // takes, text, as a cast is (§2.5's pair; PG17, observed).
            for index in bare_literals {
                if outputs[index].name == "?column?" && outputs[index].r#type.oid == types::TEXT {
                    outputs[index].name = "text".to_owned();
                }
            }
        }
        if grouped {
            for item in &select_list {
                self.check_ungrouped(&item.expr, level, &group_by, &group_columns)?;
            }
            if let Some(having) = &having {
                self.check_ungrouped(having, level, &group_by, &group_columns)?;
            }
            for key in &order_by {
                self.check_ungrouped(&key.expr, level, &group_by, &group_columns)?;
            }
        }
        let has_aggregate = self.levels[level].has_aggregate;
        let items = std::mem::take(&mut self.levels[level].items);
        self.pop_level();
        let from = items
            .into_iter()
            .map(|item| FromItem {
                base: item.base,
                joins: item.joins,
            })
            .collect();
        Ok(BoundSelect {
            from,
            where_clause,
            group_by,
            group_columns,
            having,
            select_list,
            distinct,
            level,
            outputs,
            has_aggregate,
            order_by,
        })
    }

    /// One GROUP BY item (§2.6): a bare name an input column first, then an
    /// output column's name; an integer an output column's position.
    fn bind_group_by(&mut self, expr: &AExpr, written: &AstItems<'_>) -> Result<Expr, BindError> {
        if let Some(position) = integer_constant(expr) {
            let target = if position >= 1 {
                written.get(position - 1).and_then(|ast| ast.0)
            } else {
                None
            };
            return match target {
                Some(target) => self.bind_expr(target, Clause::GroupBy),
                None => Err(BindError::GroupByPosition(position)),
            };
        }
        if let AExpr::Identifier(id) = expr {
            // The input column first.
            match self.resolve_column(std::slice::from_ref(id), Clause::GroupBy) {
                Ok(found) => return Ok(found),
                Err(BindError::ColumnNotFound(_)) => {}
                Err(other) => return Err(other),
            }
            // Then an output column's name.
            let name = crate::bind::name::identifier(id, &mut self.notices);
            let mut found = None;
            for (index, (out_expr, alias)) in written.iter().enumerate() {
                let mut more = Vec::new();
                let output = match alias {
                    Some(alias) => Some(crate::bind::name::identifier(alias, &mut more)),
                    None => out_expr.map(|e| crate::bind::expr::output_name(None, e, &mut more)),
                };
                self.notices.extend(more);
                if output.as_deref() == Some(name.as_str()) {
                    if found.is_some() {
                        return Err(BindError::AmbiguousColumn(name));
                    }
                    found = Some(index);
                }
            }
            return match found.and_then(|index| written[index].0) {
                Some(target) => self.bind_expr(target, Clause::GroupBy),
                None => Err(BindError::ColumnNotFound(name)),
            };
        }
        self.bind_expr(expr, Clause::GroupBy)
    }

    /// One ORDER BY item of one SELECT (§2.6): an output column's position;
    /// a bare name an output column's name first, then an input column;
    /// anything else an expression over the input.
    fn bind_order_by(
        &mut self,
        written: &AstItems<'_>,
        select_list: &[BoundItem],
        item: &OrderByExpr,
        distinct: bool,
    ) -> Result<Expr, BindError> {
        if let Some(position) = integer_constant(&item.expr) {
            let target = if position >= 1 {
                written.get(position - 1).and_then(|ast| ast.0)
            } else {
                None
            };
            return match target {
                Some(target) => self.bind_expr(target, Clause::OrderBy),
                None => Err(BindError::OrderByPosition(position)),
            };
        }
        if let AExpr::Identifier(id) = &item.expr {
            let name = crate::bind::name::identifier(id, &mut self.notices);
            let mut found = None;
            for (index, (_, alias)) in written.iter().enumerate() {
                let mut more = Vec::new();
                let output = match alias {
                    Some(alias) => Some(crate::bind::name::identifier(alias, &mut more)),
                    None => written[index]
                        .0
                        .map(|e| crate::bind::expr::output_name(None, e, &mut more)),
                };
                self.notices.extend(more);
                if output.as_deref() == Some(name.as_str()) {
                    if found.is_some() {
                        return Err(BindError::AmbiguousOrderBy(name));
                    }
                    found = Some(index);
                }
            }
            if let Some(target) = found.and_then(|index| written[index].0) {
                return self.bind_expr(target, Clause::OrderBy);
            }
        }
        let bound = self.bind_expr(&item.expr, Clause::OrderBy)?;
        if distinct && !select_list.iter().any(|entry| entry.expr.same_as(&bound)) {
            return Err(BindError::DistinctOrderBy);
        }
        Ok(bound)
    }

    /// One select-list or RETURNING item: an expression, or a wildcard expanded (§2.4, §2.5).
    pub(crate) fn bind_select_item(
        &mut self,
        item: &SelectItem,
        expr: Option<&AExpr>,
        alias: Option<&Ident>,
        select_list: &mut Vec<BoundItem>,
        outputs: &mut Vec<OutputColumn>,
    ) -> Result<(), BindError> {
        match item {
            SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. } => {
                let expr = expr.ok_or_else(|| not_supported("select items"))?;
                let bound = self.bind_output_expr(expr)?;
                // The alias is folded and cut once (one NOTICE), and names the column.
                let mut notices = Vec::new();
                let alias = alias.map(|alias| crate::bind::name::identifier(alias, &mut notices));
                let name = match &alias {
                    Some(alias) => alias.clone(),
                    None => crate::bind::expr::output_name(None, expr, &mut notices),
                };
                self.notices.extend(notices);
                let (relation, attno) = match &bound.head {
                    Head::Column { rte, attno, .. } => (relation_id(&self.rte[*rte]), Some(*attno)),
                    _ => (None, None),
                };
                outputs.push(OutputColumn {
                    name,
                    r#type: bound.ty,
                    relation,
                    attno,
                });
                select_list.push(BoundItem { expr: bound, alias });
            }
            SelectItem::ExprWithAliases { .. } => return Err(not_supported("multiple aliases")),
            SelectItem::Wildcard(options) => {
                check_wildcard_options(options)?;
                let level = self.level();
                let cols: Vec<JoinColumn> = self.levels[level]
                    .items
                    .iter()
                    .flat_map(|item| item.cols.iter().cloned())
                    .collect();
                self.expand(&cols, select_list, outputs)?;
            }
            SelectItem::QualifiedWildcard(kind, options) => {
                check_wildcard_options(options)?;
                let sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) = kind else {
                    return Err(not_supported("wildcards over expressions"));
                };
                let parts = crate::bind::name::object_name(name, &mut self.notices)?;
                if parts.parts.len() != 1 {
                    return Err(not_supported("qualified wildcards over several parts"));
                }
                let target = parts.parts[0].clone();
                let level = self.level();
                let cols = match self.levels[level]
                    .items
                    .iter()
                    .find(|item| item.exposed.as_deref() == Some(target.as_str()))
                {
                    None => return Err(BindError::MissingFromEntry(target)),
                    Some(item) => item.cols.clone(),
                };
                self.expand(&cols, select_list, outputs)?;
            }
        }
        Ok(())
    }

    /// Expand `*` or `q.*` to columns in order.
    fn expand(
        &mut self,
        cols: &[JoinColumn],
        select_list: &mut Vec<BoundItem>,
        outputs: &mut Vec<OutputColumn>,
    ) -> Result<(), BindError> {
        for col in cols {
            let Some(column) = self.rte[col.rte]
                .columns
                .iter()
                .find(|c| c.attno == col.attno)
            else {
                return Err(BindError::ColumnNotFound(col.name.clone()));
            };
            let (ty, name, level) = (column.r#type, column.name.clone(), self.rte[col.rte].level);
            let expr = Expr::column(
                ty,
                col.rte,
                col.attno,
                name.clone(),
                Clause::SelectList,
                level,
            );
            let name = crate::bind::name::truncate_identifier(name, &mut self.notices);
            outputs.push(OutputColumn {
                name,
                r#type: ty,
                relation: relation_id(&self.rte[col.rte]),
                attno: Some(col.attno),
            });
            select_list.push(BoundItem { expr, alias: None });
        }
        Ok(())
    }

    /// Bind an output expression and resolve an unknown one to text (§3.3).
    fn bind_output_expr(&mut self, expr: &AExpr) -> Result<Expr, BindError> {
        let clause = self.output_clause;
        let bound = self.bind_expr(expr, clause)?;
        if bound.ty.is_unknown() && self.resolve_unknowns {
            return coerce::coerce(
                self,
                bound,
                PgType::bare(types::TEXT),
                Context::Implicit,
                &Failure::Implicit,
            );
        }
        Ok(bound)
    }

    /// Bind a FROM item with its joins.
    pub(crate) fn bind_table_with_joins(
        &mut self,
        item: &TableWithJoins,
    ) -> Result<Item, BindError> {
        let mut bound = self.bind_table_factor(&item.relation)?;
        for join in &item.joins {
            bound = self.bind_join(bound, join)?;
        }
        Ok(bound)
    }

    /// Join an item so far to one more input.
    fn bind_join(&mut self, left: Item, join: &sqlparser::ast::Join) -> Result<Item, BindError> {
        use sqlparser::ast::JoinOperator as J;
        if join.global {
            return Err(not_supported("GLOBAL joins"));
        }
        let (kind, constraint): (JoinKind, &JoinConstraint) = match &join.join_operator {
            J::Join(c) | J::Inner(c) => (JoinKind::Inner, c),
            J::Left(c) | J::LeftOuter(c) => (JoinKind::Left, c),
            J::Right(c) | J::RightOuter(c) => (JoinKind::Right, c),
            J::FullOuter(c) => (JoinKind::Full, c),
            J::CrossJoin(c) => (JoinKind::Cross, c),
            J::Semi(_) | J::LeftSemi(_) | J::RightSemi(_) => {
                return Err(not_supported("semi joins"));
            }
            J::Anti(_) | J::LeftAnti(_) | J::RightAnti(_) => {
                return Err(not_supported("anti joins"));
            }
            J::CrossApply => return Err(not_supported("CROSS APPLY")),
            J::OuterApply => return Err(not_supported("OUTER APPLY")),
            J::AsOf { .. } => return Err(not_supported("AS OF joins")),
            J::StraightJoin(_) => return Err(not_supported("STRAIGHT_JOIN")),
            J::ArrayJoin | J::LeftArrayJoin | J::InnerArrayJoin => {
                return Err(not_supported("ARRAY JOIN"));
            }
        };
        let on = match constraint {
            JoinConstraint::On(expr) => Some(expr),
            JoinConstraint::None => None,
            JoinConstraint::Using(_)
            | JoinConstraint::Natural
            | JoinConstraint::UsingAlias(_, _) => {
                if kind == JoinKind::Cross {
                    return Err(not_supported("CROSS JOIN with a condition"));
                }
                None
            }
        };
        let right = self.bind_table_factor(&join.relation)?;
        // The ON condition sees the two inputs (and the outer levels).
        let on_bound = match on {
            None => None,
            Some(expr) => {
                let level = Level {
                    items: vec![left.shallow(), right.shallow()],
                    names: Vec::new(),
                    in_aggregate: 0,
                    has_aggregate: false,
                };
                self.levels.push(level);
                let bound = self
                    .bind_expr(expr, Clause::JoinOn)
                    .and_then(|bound| coerce::to_boolean(self, bound, "JOIN/ON"));
                self.levels.pop();
                Some(bound?)
            }
        };
        // USING and NATURAL (§2.4): each common column once, each input's copy
        // reachable by its qualified name, the common columns first.
        let using = match constraint {
            JoinConstraint::Using(names) => {
                let mut wanted = Vec::with_capacity(names.len());
                for name in names {
                    wanted.push(crate::bind::name::single_part(name, &mut self.notices)?);
                }
                wanted
            }
            JoinConstraint::Natural => {
                let mut wanted = Vec::new();
                for col in &left.cols {
                    if left.cols.iter().filter(|c| c.name == col.name).count() > 1 {
                        return Err(BindError::AmbiguousColumn(col.name.clone()));
                    }
                    if right.cols.iter().any(|c| c.name == col.name) {
                        wanted.push(col.name.clone());
                    }
                }
                if wanted.is_empty() {
                    return Err(not_supported("NATURAL JOIN with no common column"));
                }
                wanted
            }
            JoinConstraint::None | JoinConstraint::On(_) => Vec::new(),
            JoinConstraint::UsingAlias(_, _) => return Err(not_supported("USING aliases")),
        };
        let mut using_cols = Vec::with_capacity(using.len());
        for name in &using {
            let l: Vec<&JoinColumn> = left.cols.iter().filter(|c| c.name == *name).collect();
            let r: Vec<&JoinColumn> = right.cols.iter().filter(|c| c.name == *name).collect();
            match (l.len(), r.len()) {
                (0, _) => {
                    return Err(BindError::UsingColumnMissing {
                        column: name.clone(),
                        side: "left",
                    });
                }
                (_, 0) => {
                    return Err(BindError::UsingColumnMissing {
                        column: name.clone(),
                        side: "right",
                    });
                }
                (1, 1) => {}
                _ => return Err(BindError::AmbiguousColumn(name.clone())),
            }
            using_cols.push(UsingColumn {
                name: name.clone(),
                left: (l[0].rte, l[0].attno),
                right: (r[0].rte, r[0].attno),
            });
        }
        let is_common = |name: &str| using_cols.iter().any(|u| u.name == name);
        let mut cols: Vec<JoinColumn> = using_cols
            .iter()
            .map(|u| JoinColumn {
                name: u.name.clone(),
                rte: u.left.0,
                attno: u.left.1,
            })
            .collect();
        cols.extend(left.cols.iter().filter(|c| !is_common(&c.name)).cloned());
        cols.extend(right.cols.iter().filter(|c| !is_common(&c.name)).cloned());
        let columns = self.join_columns(&cols);
        let rte = self.add_rte(
            RteKind::Join {
                kind,
                left: left.rte,
                right: right.rte,
                using: using_cols,
            },
            None,
            columns,
        );
        let mut item = Item {
            rte,
            exposed: None,
            rel_name: None,
            cols,
            base: left.base,
            joins: left.joins,
        };
        item.joins.push(Join { rte, on: on_bound });
        Ok(item)
    }

    /// The range-table columns of an item's columns.
    fn join_columns(&self, cols: &[JoinColumn]) -> Vec<RteColumn> {
        cols.iter()
            .map(|c| RteColumn {
                name: c.name.clone(),
                attno: c.attno,
                r#type: self.column_type(c.rte, c.attno),
                source: Some(c.rte),
            })
            .collect()
    }

    /// The type of an entry's column.
    pub(crate) fn column_type(&self, rte: usize, attno: u16) -> PgType {
        self.rte[rte]
            .columns
            .iter()
            .find(|c| c.attno == attno)
            .map(|c| c.r#type)
            .unwrap_or_else(types::unknown)
    }

    /// One FROM factor (§2.2, §2.3, §2.4).
    pub(crate) fn bind_table_factor(&mut self, factor: &TableFactor) -> Result<Item, BindError> {
        match factor {
            TableFactor::Table { name, alias, .. } => {
                let item = self.bind_relation(name, alias.as_ref())?;
                self.register_factor(&item)?;
                Ok(item)
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                // A subquery in FROM never sees its siblings (§2.4).
                self.barriers.push(self.level());
                self.push_level();
                let bound = self.bind_query(subquery);
                self.pop_level();
                self.barriers.pop();
                let bound = bound?;
                let columns: Vec<RteColumn> = bound
                    .outputs
                    .iter()
                    .enumerate()
                    .map(|(i, o)| RteColumn {
                        name: o.name.clone(),
                        attno: (i + 1) as u16,
                        r#type: o.r#type,
                        source: None,
                    })
                    .collect();
                let exposed = alias
                    .as_ref()
                    .map(|alias| crate::bind::name::identifier(&alias.name, &mut self.notices));
                let count = columns.len();
                let rte = self.add_rte(RteKind::Subquery, exposed.clone(), columns);
                let item = self.simple_item(rte, exposed, None, count);
                self.register_factor(&item)?;
                Ok(item)
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } => self.bind_table_with_joins(table_with_joins),
            TableFactor::NestedJoin { alias: Some(_), .. } => Err(not_supported("aliased joins")),
            TableFactor::Function { lateral: true, .. }
            | TableFactor::Derived { lateral: true, .. } => Err(not_supported("LATERAL")),
            TableFactor::TableFunction { .. }
            | TableFactor::UNNEST { .. }
            | TableFactor::Function { .. } => Err(not_supported("set-returning functions in FROM")),
            TableFactor::JsonTable { .. } => Err(not_supported("JSONTABLE")),
            TableFactor::OpenJsonTable { .. } => Err(not_supported("OPENJSON")),
            TableFactor::Pivot { .. } => Err(not_supported("PIVOT")),
            TableFactor::Unpivot { .. } | TableFactor::UnpivotExpr { .. } => {
                Err(not_supported("UNPIVOT"))
            }
            TableFactor::MatchRecognize { .. } => Err(not_supported("MATCH_RECOGNIZE")),
            TableFactor::XmlTable { .. } => Err(not_supported("XMLTABLE")),
            TableFactor::SemanticView { .. } => Err(not_supported("semantic views")),
        }
    }

    /// An item of one entry, its columns read from the entry.
    fn simple_item(
        &self,
        rte: usize,
        exposed: Option<String>,
        rel_name: Option<String>,
        count: usize,
    ) -> Item {
        let cols = self.rte[rte]
            .columns
            .iter()
            .take(count)
            .map(|c| JoinColumn {
                name: c.name.clone(),
                rte,
                attno: c.attno,
            })
            .collect();
        Item {
            rte,
            exposed,
            rel_name,
            cols,
            base: rte,
            joins: Vec::new(),
        }
    }

    /// A relation in FROM or as a DML target (§2.2, §2.3; §4's views and sequences).
    pub(crate) fn bind_relation(
        &mut self,
        name: &sqlparser::ast::ObjectName,
        alias: Option<&sqlparser::ast::TableAlias>,
    ) -> Result<Item, BindError> {
        let parts = crate::bind::name::object_name(name, &mut self.notices)?;
        let written = parts.written.clone();
        let target = crate::bind::name::resolve_target(self, &parts, &mut |_| {
            BindError::RelationNotFound(written.clone())
        })?;
        let mut found: Option<(crate::catalog::Relation, String, String)> = None;
        match &target {
            crate::bind::name::Target::Path(name) => {
                for schema in self.path.clone() {
                    if let Some(relation) = self.cat.relation(schema, name) {
                        found = Some((relation, (*name).to_owned(), schema_name(self, schema)));
                        break;
                    }
                }
            }
            crate::bind::name::Target::Schema(schema, name) => {
                if let Some(relation) = self.cat.relation(*schema, name) {
                    found = Some((relation, (*name).to_owned(), schema_name(self, *schema)));
                }
            }
        }
        let Some((relation, relation_name, schema)) = found else {
            return Err(BindError::RelationNotFound(written));
        };
        match relation.kind {
            RelationKind::View => return Err(not_supported("views")),
            RelationKind::Sequence => return Err(not_supported("sequences")),
            RelationKind::Table => {}
        }
        if let Some(alias) = alias {
            if !alias.columns.is_empty() || alias.at.is_some() {
                return Err(not_supported("column aliases"));
            }
        }
        let exposed = match alias {
            Some(alias) => crate::bind::name::identifier(&alias.name, &mut self.notices),
            None => relation_name.clone(),
        };
        let rel_name = if alias.is_some() {
            Some(relation_name.clone())
        } else {
            None
        };
        let columns: Vec<RteColumn> = relation
            .columns
            .iter()
            .map(|c| RteColumn {
                name: c.name.clone(),
                attno: c.attno,
                r#type: c.r#type,
                source: None,
            })
            .collect();
        let count = columns.len();
        let kind = RteKind::Relation {
            id: relation.id,
            kind: relation.kind,
            schema,
            name: relation_name,
        };
        let rte = self.add_rte(kind, Some(exposed.clone()), columns);
        let item = self.simple_item(rte, Some(exposed), rel_name, count);
        self.relations.push((rte, relation));
        Ok(item)
    }

    /// The catalog relation of a bound entry, when it is one.
    pub(crate) fn relation_of(&self, rte: usize) -> Option<&crate::catalog::Relation> {
        self.relations
            .iter()
            .find(|(r, _)| *r == rte)
            .map(|(_, relation)| relation)
    }

    /// A column reference (§2.4).
    pub(crate) fn resolve_column(
        &mut self,
        parts: &[Ident],
        clause: Clause,
    ) -> Result<Expr, BindError> {
        let mut folded = Vec::with_capacity(parts.len());
        for part in parts {
            folded.push(crate::bind::name::identifier(part, &mut self.notices));
        }
        let written = parts
            .iter()
            .map(|p| p.value.as_str())
            .collect::<Vec<_>>()
            .join(".");
        match folded.as_slice() {
            [name] => {
                let mut level = self.level();
                loop {
                    if !self.barriers.contains(&level) {
                        let mut matches = Vec::new();
                        for item in &self.levels[level].items {
                            for col in &item.cols {
                                if col.name == *name {
                                    matches.push((col.rte, col.attno));
                                }
                            }
                        }
                        if matches.len() == 1 {
                            return self.column_ref(matches[0].0, matches[0].1, clause);
                        }
                        if matches.len() > 1 {
                            return Err(BindError::AmbiguousColumn(name.clone()));
                        }
                    }
                    if level == 0 {
                        break;
                    }
                    level -= 1;
                }
                Err(BindError::ColumnNotFound(name.clone()))
            }
            [qualifier, column] | [_, qualifier, column] => {
                // `q` is matched against the inputs' exposed names, innermost level first.
                let mut level = self.level();
                loop {
                    if let Some(input) = self.levels[level]
                        .names
                        .iter()
                        .find(|input| input.exposed == *qualifier)
                    {
                        if self.barriers.contains(&level) {
                            return Err(BindError::LateralFromEntry(qualifier.clone()));
                        }
                        return match input.cols.iter().find(|c| c.name == *column) {
                            Some(col) => self.column_ref(col.rte, col.attno, clause),
                            None => Err(BindError::QualifiedColumnNotFound {
                                qualifier: qualifier.clone(),
                                column: column.clone(),
                            }),
                        };
                    }
                    if level == 0 {
                        break;
                    }
                    level -= 1;
                }
                // The relation is aliased: PG17's hint names the alias.
                for level in (0..self.levels.len()).rev() {
                    if let Some(input) = self.levels[level]
                        .names
                        .iter()
                        .find(|input| input.rel_name.as_deref() == Some(qualifier.as_str()))
                    {
                        return Err(BindError::AliasedFromEntry {
                            table: qualifier.clone(),
                            alias: input.exposed.clone(),
                        });
                    }
                }
                Err(BindError::MissingFromEntry(qualifier.clone()))
            }
            _ => Err(BindError::ImproperQualifiedName(written)),
        }
    }

    /// A bound column reference to an entry and attribute.
    fn column_ref(&self, rte: usize, attno: u16, clause: Clause) -> Result<Expr, BindError> {
        let Some(entry) = self.rte.get(rte) else {
            return Err(BindError::ColumnNotFound(String::new()));
        };
        let Some(column) = entry.columns.iter().find(|c| c.attno == attno) else {
            return Err(BindError::ColumnNotFound(String::new()));
        };
        Ok(Expr::column(
            column.r#type,
            rte,
            attno,
            column.name.clone(),
            clause,
            entry.level,
        ))
    }

    /// §2.6's grouping check of one expression of a grouped level: a column
    /// of the level outside every aggregate of it must be a grouping column
    /// or lie inside an expression equal to a GROUP BY expression.
    fn check_ungrouped(
        &self,
        expr: &Expr,
        level: usize,
        group_by: &[Expr],
        group_columns: &[(usize, u16)],
    ) -> Result<(), BindError> {
        let mut stack = vec![expr];
        while let Some(node) = stack.pop() {
            if group_by.iter().any(|g| g.same_as(node)) {
                continue;
            }
            match &node.head {
                Head::Func(head) if head.aggregate && head.level == level => continue,
                Head::Column {
                    rte, attno, name, ..
                } => {
                    if self.rte[*rte].level == level && !group_columns.contains(&(*rte, *attno)) {
                        let relation = self.rte[*rte].exposed.clone().unwrap_or_default();
                        return Err(BindError::Ungrouped(format!("{relation}.{name}")));
                    }
                }
                _ => {}
            }
            for arg in &node.args {
                stack.push(arg);
            }
            for subquery in &node.subqueries {
                crate::statement::push_query_roots(&subquery.query, &mut stack);
            }
        }
        Ok(())
    }
}

/// A wildcard's extra options (§4 refuses them).
fn check_wildcard_options(
    options: &sqlparser::ast::WildcardAdditionalOptions,
) -> Result<(), BindError> {
    if options.opt_ilike.is_some()
        || options.opt_exclude.is_some()
        || options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
        || options.opt_alias.is_some()
    {
        return Err(not_supported("wildcard options"));
    }
    Ok(())
}

fn is_desc(item: &OrderByExpr) -> bool {
    matches!(item.options.sort, Some(sqlparser::ast::OrderBySort::Desc))
}

/// The relation's id when the entry is a catalog relation.
fn relation_id(rte: &crate::statement::Rte) -> Option<crate::catalog::CatalogId> {
    match &rte.kind {
        RteKind::Relation { id, .. } => Some(*id),
        RteKind::Excluded { .. } | RteKind::Join { .. } | RteKind::Subquery | RteKind::Values => {
            None
        }
    }
}

/// The schema's name: the catalog trait gives ids, so the name is looked up
/// among the schema names a relation can be written with (the path's own).
fn schema_name(b: &Binder<'_>, schema: crate::catalog::SchemaId) -> String {
    for name in ["pg_catalog", "public", "s2", "ps", "r2"] {
        if b.cat.namespace(name) == Some(schema) {
            return name.to_owned();
        }
    }
    String::new()
}

impl Item {
    /// A copy of an item's name and columns, for a join's ON scope.
    fn shallow(&self) -> Item {
        Item {
            rte: self.rte,
            exposed: self.exposed.clone(),
            rel_name: self.rel_name.clone(),
            cols: self.cols.clone(),
            base: self.base,
            joins: Vec::new(),
        }
    }
}

/// Coerce a body's output expressions to the given types, a set operation's
/// common types.
pub(crate) fn coerce_set_outputs(
    b: &mut Binder<'_>,
    body: &mut SetExpr,
    types_in: &[PgType],
    construct: &str,
) -> Result<(), BindError> {
    let failure = Failure::Common(construct.to_owned());
    match body {
        SetExpr::Select(select) => {
            for (item, ty) in select.select_list.iter_mut().zip(types_in) {
                let moved = std::mem::replace(&mut item.expr, Expr::placeholder());
                item.expr = coerce::coerce(b, moved, *ty, Context::Implicit, &failure)?;
            }
            set_output_types(&mut select.outputs, types_in);
        }
        SetExpr::Values(values) => {
            for row in &mut values.rows {
                for (expr, ty) in row.iter_mut().zip(types_in) {
                    let moved = std::mem::replace(expr, Expr::placeholder());
                    *expr = coerce::coerce(b, moved, *ty, Context::Implicit, &failure)?;
                }
            }
            set_output_types(&mut values.outputs, types_in);
        }
        SetExpr::Query(query) => {
            coerce_set_outputs(b, &mut query.body, types_in, construct)?;
            set_output_types(&mut query.outputs, types_in);
        }
        SetExpr::SetOperation { first, rest } => {
            coerce_set_outputs(b, first, types_in, construct)?;
            for step in rest {
                coerce_set_outputs(b, &mut step.right, types_in, construct)?;
            }
        }
    }
    Ok(())
}

fn set_output_types(outputs: &mut [OutputColumn], types_in: &[PgType]) {
    for (output, ty) in outputs.iter_mut().zip(types_in) {
        output.r#type = *ty;
    }
}

/// Coerce a query's outputs to an INSERT's target columns in the assignment
/// context (§3.8): 42804 `column "%s" is of type %s but expression is of type %s`.
pub(crate) fn coerce_query_to_columns(
    b: &mut Binder<'_>,
    query: &mut BoundQuery,
    targets: &[(PgType, String)],
) -> Result<(), BindError> {
    let mut position = 0usize;
    coerce_body_to_columns(b, &mut query.body, targets, &mut position)
}

fn coerce_body_to_columns(
    b: &mut Binder<'_>,
    body: &mut SetExpr,
    targets: &[(PgType, String)],
    position: &mut usize,
) -> Result<(), BindError> {
    let one = |b: &mut Binder<'_>, expr: &mut Expr, ty: PgType, name: &str| {
        let moved = std::mem::replace(expr, Expr::placeholder());
        *expr = coerce::coerce(
            b,
            moved,
            ty,
            Context::Assignment,
            &Failure::Column(name.to_owned()),
        )?;
        Ok::<(), BindError>(())
    };
    match body {
        SetExpr::Select(select) => {
            for (item, (ty, name)) in select.select_list.iter_mut().zip(targets.iter()) {
                one(b, &mut item.expr, *ty, name)?;
            }
            for (output, (ty, _)) in select.outputs.iter_mut().zip(targets.iter()) {
                output.r#type = *ty;
            }
        }
        SetExpr::Values(values) => {
            for row in &mut values.rows {
                for (expr, (ty, name)) in row.iter_mut().zip(targets.iter()) {
                    one(b, expr, *ty, name)?;
                }
            }
            for (output, (ty, _)) in values.outputs.iter_mut().zip(targets.iter()) {
                output.r#type = *ty;
            }
        }
        SetExpr::Query(query) => coerce_body_to_columns(b, &mut query.body, targets, position)?,
        SetExpr::SetOperation { .. } => {
            let types: Vec<PgType> = targets.iter().map(|(ty, _)| *ty).collect();
            coerce_set_outputs(b, body, &types, "INSERT")?;
        }
    }
    Ok(())
}

/// The relations a lock of the query's own level can name: every catalog
/// relation of the level's FROM items, a join's inputs included.
fn locked_relations(b: &Binder<'_>, body: &SetExpr) -> Vec<(usize, String)> {
    let select = match body {
        SetExpr::Select(select) => Some(select.as_ref()),
        SetExpr::Query(query) => match &query.body {
            SetExpr::Select(select) => Some(select.as_ref()),
            _ => None,
        },
        _ => None,
    };
    let Some(select) = select else {
        return Vec::new();
    };
    let mut found = Vec::new();
    let mut stack: Vec<usize> = Vec::new();
    for item in &select.from {
        stack.push(item.base);
        stack.extend(item.joins.iter().map(|join| join.rte));
    }
    while let Some(rte) = stack.pop() {
        match &b.rte[rte].kind {
            RteKind::Relation { .. } => {
                if !found.iter().any(|(r, _)| *r == rte) {
                    found.push((rte, b.rte[rte].exposed.clone().unwrap_or_default()));
                }
            }
            RteKind::Join { left, right, .. } => {
                stack.push(*left);
                stack.push(*right);
            }
            RteKind::Subquery | RteKind::Values | RteKind::Excluded { .. } => {}
        }
    }
    found
}
