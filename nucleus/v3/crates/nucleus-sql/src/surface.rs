//! The surface pass (card C-2a, D-7; docs/C-2-binder.md §4).
//!
//! Invariant owned: **B4** — the pass walks a statement first and refuses
//! every form outside §4 with 0A000 `not supported yet: %s`, with no catalog
//! call; nothing outside the slice is accepted and ignored. Every `match` on
//! a `sqlparser::ast` type is exhaustive and has no `_` arm, so a variant is
//! classified where it is met and the compiler asks again when the pin
//! moves. No message formats a parse-tree value (B7): a refused form is
//! named by the keyword tables of this module. Expression chains are walked
//! by iteration (B6); query nesting bounds the recursion into subqueries.

use sqlparser::ast::{
    AssignmentTarget, CastKind, ConflictTarget, Distinct, Expr, FromTable, FunctionArg,
    FunctionArgExpr, FunctionArgumentClause, FunctionArguments, GroupByExpr, InTarget, Insert,
    JoinConstraint, JoinOperator, LimitClause, ObjectNamePart, OnConflictAction, OrderByKind,
    OrderBySort, Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement,
    TableFactor, TableObject, Update, UpdateTableFromKind, Value,
};

use crate::error::BindError;

/// 0A000 for a form outside the slice.
fn refuse(form: &str) -> BindError {
    BindError::NotSupported {
        form: form.to_owned(),
        hint: None,
    }
}

/// Check a statement: every form outside §4 is refused here.
pub(crate) fn check(statement: &Statement) -> Result<(), BindError> {
    match statement {
        Statement::Query(query) => check_query(query),
        Statement::Insert(insert) => check_insert(insert),
        Statement::Update(update) => check_update(update),
        Statement::Delete(delete) => check_delete(delete),
        // The other kinds are not the binder's (§4): `bind` names the leading keyword.
        Statement::Analyze(_)
        | Statement::Set(_)
        | Statement::Truncate(_)
        | Statement::Msck(_)
        | Statement::Install { .. }
        | Statement::Load { .. }
        | Statement::Directory { .. }
        | Statement::Case(_)
        | Statement::If(_)
        | Statement::While(_)
        | Statement::Raise(_)
        | Statement::Call(_)
        | Statement::Copy { .. }
        | Statement::CopyIntoSnowflake { .. }
        | Statement::Open { .. }
        | Statement::Close { .. }
        | Statement::CreateView(_)
        | Statement::CreateTable(_)
        | Statement::CreateVirtualTable { .. }
        | Statement::CreateIndex(_)
        | Statement::CreateRole(_)
        | Statement::CreateSecret { .. }
        | Statement::CreateServer(_)
        | Statement::CreateForeignTable(_)
        | Statement::CreateForeignDataWrapper(_)
        | Statement::CreateUserMapping(_)
        | Statement::CreatePolicy(_)
        | Statement::CreateRule(_)
        | Statement::CreateConnector(_)
        | Statement::CreateOperator(_)
        | Statement::CreateOperatorFamily(_)
        | Statement::CreateOperatorClass(_)
        | Statement::CreateTextSearch(_)
        | Statement::CreateAggregate(_)
        | Statement::AlterTable(_)
        | Statement::AlterSchema(_)
        | Statement::AlterIndex { .. }
        | Statement::AlterView(_)
        | Statement::AlterFunction(_)
        | Statement::AlterType(_)
        | Statement::AlterCollation(_)
        | Statement::AlterOperator(_)
        | Statement::AlterOperatorFamily(_)
        | Statement::AlterOperatorClass(_)
        | Statement::AlterTextSearch(_)
        | Statement::AlterRole { .. }
        | Statement::AlterPolicy(_)
        | Statement::AlterTrigger(_)
        | Statement::AlterConnector { .. }
        | Statement::AlterSession { .. }
        | Statement::AttachDatabase { .. }
        | Statement::AttachDuckDBDatabase { .. }
        | Statement::DetachDuckDBDatabase { .. }
        | Statement::Drop { .. }
        | Statement::DropFunction(_)
        | Statement::DropDomain(_)
        | Statement::DropProcedure { .. }
        | Statement::DropSecret { .. }
        | Statement::DropPolicy(_)
        | Statement::DropRule(_)
        | Statement::DropConnector { .. }
        | Statement::Declare { .. }
        | Statement::CreateExtension(_)
        | Statement::CreateCollation(_)
        | Statement::DropExtension(_)
        | Statement::DropOperator(_)
        | Statement::DropOperatorFamily(_)
        | Statement::DropOperatorClass(_)
        | Statement::Fetch { .. }
        | Statement::Flush { .. }
        | Statement::Discard { .. }
        | Statement::ShowFunctions { .. }
        | Statement::ShowVariable { .. }
        | Statement::ShowStatus { .. }
        | Statement::ShowVariables { .. }
        | Statement::ShowCreate { .. }
        | Statement::ShowColumns { .. }
        | Statement::ShowCatalogs { .. }
        | Statement::ShowDatabases { .. }
        | Statement::ShowProcessList { .. }
        | Statement::ShowSchemas { .. }
        | Statement::ShowCharset(_)
        | Statement::ShowObjects { .. }
        | Statement::ShowTables { .. }
        | Statement::ShowViews { .. }
        | Statement::ShowCollation { .. }
        | Statement::Use(_)
        | Statement::StartTransaction { .. }
        | Statement::Comment { .. }
        | Statement::Commit { .. }
        | Statement::Rollback { .. }
        | Statement::CreateSchema { .. }
        | Statement::CreateDatabase { .. }
        | Statement::CreateFunction(_)
        | Statement::CreateTrigger(_)
        | Statement::DropTrigger(_)
        | Statement::CreateProcedure { .. }
        | Statement::CreateMacro { .. }
        | Statement::CreateStage { .. }
        | Statement::CreateFileFormat { .. }
        | Statement::CreateWarehouse(_)
        | Statement::Assert { .. }
        | Statement::Grant(_)
        | Statement::GrantRole(_)
        | Statement::Deny(_)
        | Statement::Revoke(_)
        | Statement::RevokeRole(_)
        | Statement::AlterDefaultPrivileges(_)
        | Statement::Deallocate { .. }
        | Statement::Execute { .. }
        | Statement::Prepare { .. }
        | Statement::Kill { .. }
        | Statement::ExplainTable { .. }
        | Statement::Explain { .. }
        | Statement::Savepoint { .. }
        | Statement::ReleaseSavepoint { .. }
        | Statement::Merge(_)
        | Statement::Cache { .. }
        | Statement::UNCache { .. }
        | Statement::CreateSequence { .. }
        | Statement::CreateDomain(_)
        | Statement::CreateType { .. }
        | Statement::Pragma { .. }
        | Statement::Lock(_)
        | Statement::LockTables { .. }
        | Statement::UnlockTables
        | Statement::Unload { .. }
        | Statement::OptimizeTable { .. }
        | Statement::LISTEN { .. }
        | Statement::UNLISTEN { .. }
        | Statement::NOTIFY { .. }
        | Statement::LoadData { .. }
        | Statement::RenameTable(_)
        | Statement::List(_)
        | Statement::Put { .. }
        | Statement::Remove(_)
        | Statement::RaisError { .. }
        | Statement::Throw(_)
        | Statement::Print(_)
        | Statement::WaitFor(_)
        | Statement::Return(_)
        | Statement::ExportData(_)
        | Statement::CreateUser(_)
        | Statement::AlterUser { .. }
        | Statement::Vacuum(_)
        | Statement::Reset(_)
        | Statement::RefreshMaterializedView(_) => Ok(()),
    }
}

fn check_query(query: &Query) -> Result<(), BindError> {
    if query.with.is_some() {
        return Err(refuse("WITH"));
    }
    if let Some(clause) = &query.for_clause {
        return Err(match clause {
            sqlparser::ast::ForClause::Browse => refuse("FOR BROWSE"),
            sqlparser::ast::ForClause::Json { .. } => refuse("FOR JSON"),
            sqlparser::ast::ForClause::Xml { .. } => refuse("FOR XML"),
        });
    }
    if query.settings.is_some() {
        return Err(refuse("SETTINGS"));
    }
    if query.format_clause.is_some() {
        return Err(refuse("FORMAT"));
    }
    if !query.pipe_operators.is_empty() {
        return Err(refuse("pipe operators"));
    }
    check_set_expr(&query.body)?;
    if let Some(order) = &query.order_by {
        match &order.kind {
            OrderByKind::All(_) => return Err(refuse("ORDER BY ALL")),
            OrderByKind::Expressions(items) => {
                for item in items {
                    if item.with_fill.is_some() {
                        return Err(refuse("WITH FILL"));
                    }
                    match &item.options.sort {
                        None | Some(OrderBySort::Asc) | Some(OrderBySort::Desc) => {}
                        Some(OrderBySort::Using(_)) => return Err(refuse("ORDER BY USING")),
                    }
                    check_expr(&item.expr)?;
                }
            }
        }
        if order.interpolate.is_some() {
            return Err(refuse("INTERPOLATE"));
        }
    }
    match &query.limit_clause {
        None => {}
        Some(LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) => {
            if !limit_by.is_empty() {
                return Err(refuse("LIMIT BY"));
            }
            if let Some(expr) = limit {
                check_expr(expr)?;
            }
            if let Some(offset) = offset {
                check_expr(&offset.value)?;
            }
        }
        Some(LimitClause::OffsetCommaLimit { .. }) => return Err(refuse("LIMIT offset, count")),
    }
    if let Some(fetch) = &query.fetch
        && let Some(quantity) = &fetch.quantity
    {
        check_expr(quantity)?;
    }
    for lock in &query.locks {
        if let Some(name) = &lock.of {
            check_object_name(name)?;
        }
    }
    Ok(())
}

fn check_set_expr(body: &SetExpr) -> Result<(), BindError> {
    // A set operation's chain, by iteration.
    let mut stack = vec![body];
    while let Some(node) = stack.pop() {
        match node {
            SetExpr::Select(select) => check_select(select)?,
            SetExpr::Query(query) => check_query(query)?,
            SetExpr::Values(values) => {
                for row in &values.rows {
                    for expr in &row.content {
                        check_expr(expr)?;
                    }
                }
            }
            SetExpr::SetOperation {
                left,
                op,
                set_quantifier: _,
                right,
            } => {
                if matches!(op, sqlparser::ast::SetOperator::Minus) {
                    return Err(refuse("MINUS"));
                }
                stack.push(left);
                stack.push(right);
            }
            SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Merge(_) => {
                return Err(refuse("data-modifying queries"));
            }
            SetExpr::Table(_) => return Err(refuse("TABLE")),
        }
    }
    Ok(())
}

fn check_select(select: &Select) -> Result<(), BindError> {
    if !select.optimizer_hints.is_empty() {
        return Err(refuse("optimizer hints"));
    }
    if let Some(distinct) = &select.distinct {
        match distinct {
            Distinct::All | Distinct::Distinct => {}
            Distinct::On(_) => return Err(refuse("DISTINCT ON")),
        }
    }
    if select.select_modifiers.is_some() {
        return Err(refuse("select modifiers"));
    }
    if select.top.is_some() {
        return Err(refuse("TOP"));
    }
    for item in &select.projection {
        check_select_item(item)?;
    }
    if select.exclude.is_some() {
        return Err(refuse("EXCLUDE"));
    }
    if select.into.is_some() {
        return Err(refuse("SELECT INTO"));
    }
    for item in &select.from {
        check_table_with_joins(item)?;
    }
    if !select.lateral_views.is_empty() {
        return Err(refuse("LATERAL VIEW"));
    }
    if let Some(prewhere) = &select.prewhere {
        check_expr(prewhere)?;
        return Err(refuse("PREWHERE"));
    }
    if let Some(selection) = &select.selection {
        check_expr(selection)?;
    }
    if !select.connect_by.is_empty() {
        return Err(refuse("CONNECT BY"));
    }
    match &select.group_by {
        GroupByExpr::All(_) => return Err(refuse("GROUP BY ALL")),
        GroupByExpr::Expressions(exprs, modifiers) => {
            if let Some(modifier) = modifiers.iter().next() {
                return Err(match modifier {
                    sqlparser::ast::GroupByWithModifier::Rollup => refuse("GROUP BY WITH ROLLUP"),
                    sqlparser::ast::GroupByWithModifier::Cube => refuse("GROUP BY WITH CUBE"),
                    sqlparser::ast::GroupByWithModifier::Totals => refuse("GROUP BY WITH TOTALS"),
                    sqlparser::ast::GroupByWithModifier::GroupingSets(_) => refuse("GROUPING SETS"),
                });
            }
            for expr in exprs {
                check_expr(expr)?;
            }
        }
    }
    if !select.cluster_by.is_empty() {
        return Err(refuse("CLUSTER BY"));
    }
    if !select.distribute_by.is_empty() {
        return Err(refuse("DISTRIBUTE BY"));
    }
    if !select.sort_by.is_empty() {
        return Err(refuse("SORT BY"));
    }
    if let Some(having) = &select.having {
        check_expr(having)?;
    }
    if !select.named_window.is_empty() {
        return Err(refuse("window functions"));
    }
    if let Some(qualify) = &select.qualify {
        check_expr(qualify)?;
        return Err(refuse("QUALIFY"));
    }
    if select.value_table_mode.is_some() {
        return Err(refuse("AS STRUCT"));
    }
    match select.flavor {
        sqlparser::ast::SelectFlavor::Standard => {}
        sqlparser::ast::SelectFlavor::FromFirst => return Err(refuse("FROM-first SELECT")),
        sqlparser::ast::SelectFlavor::FromFirstNoSelect => return Err(refuse("FROM-first SELECT")),
    }
    Ok(())
}

fn check_object_name(name: &sqlparser::ast::ObjectName) -> Result<(), BindError> {
    for part in &name.0 {
        match part {
            ObjectNamePart::Identifier(_) => {}
            ObjectNamePart::Function(_) => return Err(refuse("function parts in qualified names")),
        }
    }
    Ok(())
}

fn check_wildcard_options(
    options: &sqlparser::ast::WildcardAdditionalOptions,
) -> Result<(), BindError> {
    if options.opt_ilike.is_some() {
        return Err(refuse("wildcard ILIKE"));
    }
    if options.opt_exclude.is_some() {
        return Err(refuse("wildcard EXCLUDE"));
    }
    if options.opt_except.is_some() {
        return Err(refuse("wildcard EXCEPT"));
    }
    if options.opt_replace.is_some() {
        return Err(refuse("wildcard REPLACE"));
    }
    if options.opt_rename.is_some() {
        return Err(refuse("wildcard RENAME"));
    }
    if options.opt_alias.is_some() {
        return Err(refuse("wildcard aliases"));
    }
    Ok(())
}

fn check_select_item(item: &SelectItem) -> Result<(), BindError> {
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, alias: _ } => {
            check_expr(expr)
        }
        SelectItem::ExprWithAliases { .. } => Err(refuse("multiple aliases")),
        SelectItem::QualifiedWildcard(kind, options) => {
            check_wildcard_options(options)?;
            match kind {
                SelectItemQualifiedWildcardKind::ObjectName(name) => check_object_name(name),
                SelectItemQualifiedWildcardKind::Expr(_) => {
                    Err(refuse("wildcards over expressions"))
                }
            }
        }
        SelectItem::Wildcard(options) => check_wildcard_options(options),
    }
}

fn check_table_with_joins(item: &sqlparser::ast::TableWithJoins) -> Result<(), BindError> {
    check_table_factor(&item.relation)?;
    for join in &item.joins {
        check_table_factor(&join.relation)?;
        if join.global {
            return Err(refuse("GLOBAL joins"));
        }
        match &join.join_operator {
            JoinOperator::Join(constraint)
            | JoinOperator::Inner(constraint)
            | JoinOperator::Left(constraint)
            | JoinOperator::LeftOuter(constraint)
            | JoinOperator::Right(constraint)
            | JoinOperator::RightOuter(constraint)
            | JoinOperator::FullOuter(constraint)
            | JoinOperator::CrossJoin(constraint) => check_join_constraint(constraint),
            JoinOperator::Semi(_) | JoinOperator::LeftSemi(_) | JoinOperator::RightSemi(_) => {
                Err(refuse("semi joins"))
            }
            JoinOperator::Anti(_) | JoinOperator::LeftAnti(_) | JoinOperator::RightAnti(_) => {
                Err(refuse("anti joins"))
            }
            JoinOperator::CrossApply => Err(refuse("CROSS APPLY")),
            JoinOperator::OuterApply => Err(refuse("OUTER APPLY")),
            JoinOperator::AsOf { .. } => Err(refuse("AS OF joins")),
            JoinOperator::StraightJoin(_) => Err(refuse("STRAIGHT_JOIN")),
            JoinOperator::ArrayJoin
            | JoinOperator::LeftArrayJoin
            | JoinOperator::InnerArrayJoin => Err(refuse("ARRAY JOIN")),
        }?;
    }
    Ok(())
}

fn check_join_constraint(constraint: &JoinConstraint) -> Result<(), BindError> {
    match constraint {
        JoinConstraint::On(expr) => check_expr(expr),
        JoinConstraint::Using(names) => {
            for name in names {
                check_object_name(name)?;
            }
            Ok(())
        }
        JoinConstraint::UsingAlias(_, _) => Err(refuse("USING aliases")),
        JoinConstraint::Natural | JoinConstraint::None => Ok(()),
    }
}

/// A table factor: its modifiers are reported before its kind (§4).
fn check_table_factor(factor: &TableFactor) -> Result<(), BindError> {
    match factor {
        TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            if *with_ordinality {
                return Err(refuse("WITH ORDINALITY"));
            }
            if let Some(sample) = sample {
                let _ = sample;
                return Err(refuse("TABLESAMPLE"));
            }
            if let Some(version) = version {
                return Err(match version {
                    sqlparser::ast::TableVersion::ForSystemTimeAsOf(_) => {
                        refuse("FOR SYSTEM_TIME AS OF")
                    }
                    sqlparser::ast::TableVersion::TimestampAsOf(_) => refuse("FOR TIMESTAMP AS OF"),
                    sqlparser::ast::TableVersion::VersionAsOf(_) => refuse("FOR VERSION AS OF"),
                    sqlparser::ast::TableVersion::Function(_) => refuse("FOR SYSTEM_TIME AS OF"),
                    sqlparser::ast::TableVersion::Changes { .. } => refuse("CHANGES"),
                });
            }
            if !with_hints.is_empty() {
                return Err(refuse("table hints"));
            }
            if !partitions.is_empty() {
                return Err(refuse("PARTITION"));
            }
            if json_path.is_some() {
                return Err(refuse("JSON path"));
            }
            if !index_directives.is_empty() {
                return Err(refuse("index directives"));
            }
            if let Some(inheritance) = inheritance {
                return Err(match inheritance {
                    sqlparser::ast::TableInheritance::Only { .. } => refuse("ONLY"),
                    sqlparser::ast::TableInheritance::IncludeDescendants => {
                        refuse("INCLUDE DESCENDANTS")
                    }
                });
            }
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            if args.is_some() {
                return Err(refuse("set-returning functions in FROM"));
            }
            check_object_name(name)
        }
        TableFactor::Derived {
            lateral,
            subquery,
            alias,
            sample,
        } => {
            if sample.is_some() {
                return Err(refuse("TABLESAMPLE"));
            }
            if *lateral {
                return Err(refuse("LATERAL"));
            }
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            check_query(subquery)
        }
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            if alias.is_some() {
                return Err(refuse("aliased joins"));
            }
            check_table_with_joins(table_with_joins)
        }
        TableFactor::Function {
            lateral,
            with_ordinality,
            alias,
            ..
        } => {
            if *with_ordinality {
                return Err(refuse("WITH ORDINALITY"));
            }
            if *lateral {
                return Err(refuse("LATERAL"));
            }
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("set-returning functions in FROM"))
        }
        TableFactor::UNNEST {
            with_ordinality,
            alias,
            ..
        } => {
            if *with_ordinality {
                return Err(refuse("WITH ORDINALITY"));
            }
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("set-returning functions in FROM"))
        }
        TableFactor::TableFunction { alias, .. } => {
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("set-returning functions in FROM"))
        }
        TableFactor::JsonTable { alias, .. } => {
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("JSONTABLE"))
        }
        TableFactor::OpenJsonTable { alias, .. } => {
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("OPENJSON"))
        }
        TableFactor::Pivot { alias, .. } => {
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("PIVOT"))
        }
        TableFactor::Unpivot { alias, .. } => {
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("UNPIVOT"))
        }
        TableFactor::UnpivotExpr { .. } => Err(refuse("UNPIVOT")),
        TableFactor::MatchRecognize { alias, .. } => {
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("MATCH_RECOGNIZE"))
        }
        TableFactor::XmlTable { alias, .. } => {
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("XMLTABLE"))
        }
        TableFactor::SemanticView { alias, .. } => {
            if let Some(alias) = alias {
                check_table_alias(alias)?;
            }
            Err(refuse("semantic views"))
        }
    }
}

fn check_table_alias(alias: &sqlparser::ast::TableAlias) -> Result<(), BindError> {
    if !alias.columns.is_empty() {
        return Err(refuse("column aliases"));
    }
    if alias.at.is_some() {
        return Err(refuse("AT"));
    }
    Ok(())
}

/// An expression: every chain by iteration.
fn check_expr(root: &Expr) -> Result<(), BindError> {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Nested(_) => {}
            Expr::IsNull(e)
            | Expr::IsNotNull(e)
            | Expr::IsTrue(e)
            | Expr::IsNotTrue(e)
            | Expr::IsFalse(e)
            | Expr::IsNotFalse(e) => stack.push(e),
            Expr::IsUnknown(_) | Expr::IsNotUnknown(_) => return Err(refuse("IS UNKNOWN")),
            Expr::IsDistinctFrom(l, r) | Expr::IsNotDistinctFrom(l, r) => {
                stack.push(l);
                stack.push(r);
            }
            Expr::IsJson { .. } => return Err(refuse("IS JSON")),
            Expr::IsNormalized { .. } => return Err(refuse("IS NORMALIZED")),
            Expr::In {
                expr,
                target,
                negated: _,
                global,
            } => {
                if *global {
                    return Err(refuse("GLOBAL IN"));
                }
                stack.push(expr);
                match target {
                    InTarget::List(list) => stack.extend(list),
                    InTarget::Subquery(query) => check_query(query)?,
                    InTarget::Unnest(_) => return Err(refuse("UNNEST")),
                    InTarget::Table { .. } => return Err(refuse("IN TABLE")),
                }
            }
            Expr::Between {
                expr,
                negated: _,
                low,
                high,
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::BinaryOp { left, op: _, right } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::Like {
                negated: _,
                any,
                expr,
                pattern,
                escape_char,
            }
            | Expr::ILike {
                negated: _,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                if *any {
                    return Err(refuse("LIKE ANY"));
                }
                if escape_char.is_some() {
                    return Err(refuse("ESCAPE"));
                }
                stack.push(expr);
                stack.push(pattern);
            }
            Expr::SimilarTo { .. } => return Err(refuse("SIMILAR TO")),
            Expr::RLike { .. } => return Err(refuse("RLIKE")),
            Expr::AnyOp {
                left,
                compare_op: _,
                right,
                is_some: _,
            }
            | Expr::AllOp {
                left,
                compare_op: _,
                right,
            } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::UnaryOp { op: _, expr } => stack.push(expr),
            Expr::Convert { .. } => return Err(refuse("CONVERT")),
            Expr::Cast {
                kind,
                expr,
                data_type,
                format,
            } => {
                match kind {
                    CastKind::Cast | CastKind::DoubleColon => {}
                    CastKind::TryCast => return Err(refuse("TryCast")),
                    CastKind::SafeCast => return Err(refuse("SAFE_CAST")),
                }
                if format.is_some() {
                    return Err(refuse("CAST FORMAT"));
                }
                check_data_type(data_type)?;
                stack.push(expr);
            }
            Expr::AtTimeZone { .. } => return Err(refuse("AT TIME ZONE")),
            Expr::Extract { .. } => return Err(refuse("EXTRACT")),
            Expr::Ceil { .. } => return Err(refuse("CEIL TO")),
            Expr::Floor { .. } => return Err(refuse("FLOOR TO")),
            Expr::Position { .. } => return Err(refuse("POSITION")),
            Expr::Substring { .. } => return Err(refuse("SUBSTRING FROM")),
            Expr::Trim { .. } => return Err(refuse("TRIM FROM")),
            Expr::Overlay { .. } => return Err(refuse("OVERLAY")),
            Expr::Collate { .. } => return Err(refuse("COLLATE")),
            Expr::Value(value) => check_value(&value.value)?,
            Expr::Prefixed { .. } => return Err(refuse("prefixed literals")),
            Expr::TypedString(typed) => {
                if typed.uses_odbc_syntax {
                    return Err(refuse("ODBC escapes"));
                }
                check_value(&typed.value.value)?;
                check_data_type(&typed.data_type)?;
            }
            Expr::Function(function) => check_function(function)?,
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(operand) = operand {
                    stack.push(operand);
                }
                for when in conditions {
                    stack.push(&when.condition);
                    stack.push(&when.result);
                }
                if let Some(else_result) = else_result {
                    stack.push(else_result);
                }
            }
            Expr::Exists {
                subquery,
                negated: _,
            } => check_query(subquery)?,
            Expr::Subquery(query) => check_query(query)?,
            Expr::GroupingSets(_) => return Err(refuse("GROUPING SETS")),
            Expr::Cube(_) => return Err(refuse("CUBE")),
            Expr::Rollup(_) => return Err(refuse("ROLLUP")),
            Expr::Tuple(_) => return Err(refuse("row constructors")),
            Expr::Struct { .. } => return Err(refuse("STRUCT")),
            Expr::Named { .. } => return Err(refuse("named expressions")),
            Expr::Dictionary(_) => return Err(refuse("STRUCT literals")),
            Expr::Map(_) => return Err(refuse("MAP literals")),
            Expr::Array(array) => stack.extend(array.elem.iter()),
            Expr::Interval(interval) => {
                stack.push(&interval.value);
            }
            Expr::MatchAgainst { .. } => return Err(refuse("MATCH")),
            Expr::Wildcard(_) | Expr::QualifiedWildcard(_, _) => {
                return Err(refuse("wildcards in expressions"));
            }
            Expr::OuterJoin(_) => return Err(refuse("(+)")),
            Expr::Prior(_) => return Err(refuse("PRIOR")),
            Expr::Lambda(_) => return Err(refuse("lambda functions")),
            Expr::MemberOf(_) => return Err(refuse("MEMBER OF")),
            Expr::CompoundFieldAccess { access_chain, .. } => {
                if let Some(access) = access_chain.iter().next() {
                    match access {
                        sqlparser::ast::AccessExpr::Subscript(_) => {
                            return Err(refuse("subscripts"));
                        }
                        sqlparser::ast::AccessExpr::Dot(_) => {
                            return Err(refuse("field selection"));
                        }
                    }
                }
            }
            Expr::JsonAccess { .. } => return Err(refuse("field selection")),
        }
    }
    Ok(())
}

/// A written type: a collation on it is outside the slice.
fn check_data_type(data_type: &sqlparser::ast::DataType) -> Result<(), BindError> {
    // types.rs classifies every variant of the pin's `DataType` (D-7).
    if crate::types::type_has_collation(data_type) {
        return Err(refuse("COLLATE"));
    }
    Ok(())
}

fn check_value(value: &Value) -> Result<(), BindError> {
    match value {
        Value::Number(_, false)
        | Value::SingleQuotedString(_)
        | Value::Boolean(_)
        | Value::Null
        | Value::Placeholder(_) => Ok(()),
        Value::Number(_, true) => Err(refuse("long integer literals")),
        Value::DoubleQuotedString(_) => Err(refuse("double-quoted string constants")),
        Value::TripleSingleQuotedString(_) | Value::TripleDoubleQuotedString(_) => {
            Err(refuse("triple-quoted string constants"))
        }
        Value::DollarQuotedString(_) => Err(refuse("dollar-quoted string constants")),
        Value::EscapedStringLiteral(_) => Err(refuse("escape string constants")),
        Value::UnicodeStringLiteral(_) => Err(refuse("unicode-escaped string constants")),
        Value::NationalStringLiteral(_) => Err(refuse("national character string constants")),
        Value::QuoteDelimitedStringLiteral(_) | Value::NationalQuoteDelimitedStringLiteral(_) => {
            Err(refuse("quote-delimited string constants"))
        }
        Value::HexStringLiteral(_) => Err(refuse("hexadecimal string constants")),
        Value::SingleQuotedByteStringLiteral(_)
        | Value::DoubleQuotedByteStringLiteral(_)
        | Value::TripleSingleQuotedByteStringLiteral(_)
        | Value::TripleDoubleQuotedByteStringLiteral(_) => Err(refuse("bit string constants")),
        Value::SingleQuotedRawStringLiteral(_)
        | Value::DoubleQuotedRawStringLiteral(_)
        | Value::TripleSingleQuotedRawStringLiteral(_)
        | Value::TripleDoubleQuotedRawStringLiteral(_) => Err(refuse("raw string constants")),
    }
}

fn check_function(function: &sqlparser::ast::Function) -> Result<(), BindError> {
    if function.uses_odbc_syntax {
        return Err(refuse("ODBC escapes"));
    }
    // `ROW(…)` is PG17's row constructor, refused as the parenthesized form
    // is (§4 `row constructors`), by its keyword: one unquoted, unqualified
    // name spelling `row` in any case. A quoted `"row"` or a qualified name
    // is a function's, and binds as one (card C-2d, follow-up C-2c-F4).
    // `ARRAY(SELECT …)`, which the pin builds as a call of `array` over a subquery,
    // is `ARRAY subqueries` by name (§4; spec card C-2-SPEC-4 D-5; card C-2k, D-7).
    if let [ObjectNamePart::Identifier(id)] = function.name.0.as_slice()
        && id.quote_style.is_none()
        && id.value.eq_ignore_ascii_case("array")
        && matches!(function.args, FunctionArguments::Subquery(_))
    {
        return Err(refuse("ARRAY subqueries"));
    }
    if let [ObjectNamePart::Identifier(id)] = function.name.0.as_slice()
        && id.quote_style.is_none()
        && id.value.eq_ignore_ascii_case("row")
    {
        return Err(refuse("row constructors"));
    }
    check_object_name(&function.name)?;
    match &function.parameters {
        FunctionArguments::None => {}
        FunctionArguments::Subquery(_) | FunctionArguments::List(_) => {
            return Err(refuse("named arguments"));
        }
    }
    match &function.args {
        FunctionArguments::None => {}
        FunctionArguments::Subquery(query) => check_query(query)?,
        FunctionArguments::List(list) => {
            if list.duplicate_treatment == Some(sqlparser::ast::DuplicateTreatment::All) {
                // `ALL` inside a call is the default; the binder records only DISTINCT.
            }
            if let Some(clause) = list.clauses.first() {
                return Err(match clause {
                    FunctionArgumentClause::IgnoreOrRespectNulls(_) => refuse("IGNORE NULLS"),
                    FunctionArgumentClause::Where(_) => refuse("FILTER"),
                    FunctionArgumentClause::OrderBy(_) => refuse("ORDER BY in an aggregate"),
                    FunctionArgumentClause::Limit(_) => refuse("LIMIT in an aggregate"),
                    FunctionArgumentClause::OnOverflow(_) => refuse("ON OVERFLOW"),
                    FunctionArgumentClause::Having(_) => refuse("HAVING in an aggregate"),
                    FunctionArgumentClause::Separator(_) => refuse("SEPARATOR"),
                    FunctionArgumentClause::JsonNullClause(_) => refuse("JSON null clauses"),
                    FunctionArgumentClause::JsonReturningClause(_) => {
                        refuse("JSON returning clauses")
                    }
                });
            }
            for arg in &list.args {
                match arg {
                    FunctionArg::Named { .. } | FunctionArg::ExprNamed { .. } => {
                        return Err(refuse("named arguments"));
                    }
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => check_expr(expr)?,
                    FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {}
                    FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(_)) => {
                        return Err(refuse("qualified wildcards"));
                    }
                    FunctionArg::Unnamed(FunctionArgExpr::WildcardWithOptions(_)) => {
                        return Err(refuse("wildcard options"));
                    }
                }
            }
        }
    }
    if !function.within_group.is_empty() {
        return Err(refuse("ordered-set aggregates"));
    }
    if function.filter.is_some() {
        return Err(refuse("FILTER"));
    }
    if function.null_treatment.is_some() {
        return Err(refuse("IGNORE NULLS"));
    }
    if let Some(over) = &function.over {
        return Err(match over {
            sqlparser::ast::WindowType::WindowSpec(_) => refuse("window functions"),
            sqlparser::ast::WindowType::NamedWindow(_) => refuse("window functions"),
        });
    }
    Ok(())
}

fn check_insert(insert: &Insert) -> Result<(), BindError> {
    if !insert.optimizer_hints.is_empty() {
        return Err(refuse("optimizer hints"));
    }
    if insert.or.is_some() {
        return Err(refuse("OR REPLACE"));
    }
    if insert.ignore {
        return Err(refuse("IGNORE"));
    }
    match &insert.table {
        TableObject::TableName(name) => check_object_name(name)?,
        TableObject::TableFunction(_) => return Err(refuse("function targets")),
        TableObject::TableQuery(_) => return Err(refuse("query targets")),
    }
    if insert.table_alias.is_some() {
        return Err(refuse("table aliases in INSERT"));
    }
    for column in &insert.columns {
        check_object_name(column)?;
    }
    if insert.by_name {
        return Err(refuse("INSERT BY NAME"));
    }
    if insert.overwrite {
        return Err(refuse("OVERWRITE"));
    }
    if let Some(source) = &insert.source {
        check_query(source)?;
    }
    if !insert.assignments.is_empty() {
        return Err(refuse("INSERT SET"));
    }
    if insert.partitioned.is_some() {
        return Err(refuse("PARTITION"));
    }
    if !insert.after_columns.is_empty() {
        return Err(refuse("INSERT with a second column list"));
    }
    if insert.overriding.is_some() {
        return Err(refuse("OVERRIDING"));
    }
    if insert.has_table_keyword {
        return Err(refuse("INSERT INTO TABLE"));
    }
    if let Some(on) = &insert.on {
        // `OnInsert` is not exhaustive in the pin; the two kinds it has are named.
        if let sqlparser::ast::OnInsert::DuplicateKeyUpdate(_) = on {
            return Err(refuse("ON DUPLICATE KEY UPDATE"));
        }
        if let sqlparser::ast::OnInsert::OnConflict(on_conflict) = on {
            match &on_conflict.conflict_target {
                None => {}
                Some(ConflictTarget::Columns { predicate, .. }) => {
                    if predicate.is_some() {
                        return Err(refuse("ON CONFLICT WHERE"));
                    }
                }
                Some(ConflictTarget::OnConstraint(_)) => {
                    return Err(refuse("ON CONFLICT ON CONSTRAINT"));
                }
            }
            match &on_conflict.action {
                OnConflictAction::DoNothing => {}
                OnConflictAction::DoUpdate(update) => {
                    for assignment in &update.assignments {
                        check_assignment(assignment)?;
                    }
                    if let Some(selection) = &update.selection {
                        check_expr(selection)?;
                    }
                }
            }
        }
    }
    if let Some(returning) = &insert.returning {
        for item in returning {
            check_select_item(item)?;
        }
    }
    if insert.output.is_some() {
        return Err(refuse("OUTPUT"));
    }
    if insert.replace_into {
        return Err(refuse("REPLACE"));
    }
    if insert.priority.is_some() {
        return Err(refuse("PRIORITY"));
    }
    if insert.insert_alias.is_some() {
        return Err(refuse("INSERT aliases"));
    }
    if insert.settings.is_some() {
        return Err(refuse("SETTINGS"));
    }
    if insert.format_clause.is_some() {
        return Err(refuse("FORMAT"));
    }
    if insert.multi_table_insert_type.is_some()
        || !insert.multi_table_into_clauses.is_empty()
        || !insert.multi_table_when_clauses.is_empty()
        || insert.multi_table_else_clause.is_some()
    {
        return Err(refuse("multi-table INSERT"));
    }
    Ok(())
}

fn check_assignment(assignment: &sqlparser::ast::Assignment) -> Result<(), BindError> {
    match &assignment.target {
        AssignmentTarget::ColumnName(name) => check_object_name(name)?,
        AssignmentTarget::Tuple(_) => return Err(refuse("multiple-column SET")),
    }
    check_expr(&assignment.value)
}

fn check_update(update: &Update) -> Result<(), BindError> {
    if !update.optimizer_hints.is_empty() {
        return Err(refuse("optimizer hints"));
    }
    check_table_with_joins(&update.table)?;
    if update.on_cluster.is_some() {
        return Err(refuse("ON CLUSTER"));
    }
    for assignment in &update.assignments {
        check_assignment(assignment)?;
    }
    match &update.from {
        None => {}
        Some(UpdateTableFromKind::BeforeSet(items)) => {
            for item in items {
                check_table_with_joins(item)?;
            }
            return Err(refuse("UPDATE FROM before SET"));
        }
        Some(UpdateTableFromKind::AfterSet(items)) => {
            for item in items {
                check_table_with_joins(item)?;
            }
        }
    }
    if let Some(selection) = &update.selection {
        check_expr(selection)?;
    }
    if let Some(returning) = &update.returning {
        for item in returning {
            check_select_item(item)?;
        }
    }
    if update.output.is_some() {
        return Err(refuse("OUTPUT"));
    }
    if update.or.is_some() {
        return Err(refuse("OR REPLACE"));
    }
    if !update.order_by.is_empty() {
        return Err(refuse("ORDER BY in UPDATE"));
    }
    if update.limit.is_some() {
        return Err(refuse("LIMIT in UPDATE"));
    }
    if update.settings.is_some() {
        return Err(refuse("SETTINGS"));
    }
    Ok(())
}

fn check_delete(delete: &sqlparser::ast::Delete) -> Result<(), BindError> {
    if !delete.optimizer_hints.is_empty() {
        return Err(refuse("optimizer hints"));
    }
    for table in &delete.tables {
        check_object_name(table)?;
    }
    if !delete.tables.is_empty() {
        return Err(refuse("multi-table DELETE"));
    }
    match &delete.from {
        FromTable::WithFromKeyword(items) => {
            for item in items {
                check_table_with_joins(item)?;
            }
        }
        FromTable::WithoutKeyword(_) => return Err(refuse("DELETE without FROM")),
    }
    if delete.on_cluster.is_some() {
        return Err(refuse("ON CLUSTER"));
    }
    for item in delete.using.iter().flatten() {
        check_table_with_joins(item)?;
    }
    if let Some(selection) = &delete.selection {
        check_expr(selection)?;
    }
    if let Some(returning) = &delete.returning {
        for item in returning {
            check_select_item(item)?;
        }
    }
    if delete.output.is_some() {
        return Err(refuse("OUTPUT"));
    }
    if !delete.order_by.is_empty() {
        return Err(refuse("ORDER BY in DELETE"));
    }
    if delete.limit.is_some() {
        return Err(refuse("LIMIT in DELETE"));
    }
    if delete.settings.is_some() {
        return Err(refuse("SETTINGS"));
    }
    Ok(())
}
