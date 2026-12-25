//! The surface pass (card C-2a, D-7; docs/C-2-binder.md §4).
//!
//! Invariant owned: **B4** — the pass walks a statement first and refuses
//! every form outside §4 with 0A000 `not supported yet: %s`, with no catalog
//! call; nothing outside the slice is accepted and ignored. Every `match` on
//! a `sqlparser::ast` type is exhaustive and has no `_` arm, so a variant is
//! classified where it is met and the compiler asks again when the pin
//! moves; the one exception is `OnInsert`, which the pin marks
//! `#[non_exhaustive]`: its match has a `_` arm, and that arm refuses. No
//! message formats a parse-tree value (B7): a refused form is named by the
//! keyword tables of this module. Expression chains are walked by iteration
//! (B6); query nesting bounds the recursion into subqueries.

use sqlparser::ast::{
    Array, Assignment, AssignmentTarget, BinaryOperator, CaseWhen, CastKind, ConflictTarget,
    Delete, Distinct, DoUpdate, Expr, Fetch, FromTable, Function, FunctionArg, FunctionArgExpr,
    FunctionArgumentClause, FunctionArgumentList, FunctionArguments, GroupByExpr, Ident, InTarget,
    Insert, Interval, Join, JoinConstraint, JoinOperator, LimitClause, LockClause, ObjectName,
    ObjectNamePart, Offset, OnConflict, OnConflictAction, OnInsert, OrderBy, OrderByExpr,
    OrderByKind, OrderByOptions, OrderBySort, Parens, Query, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, Statement, TableAlias, TableFactor, TableObject,
    TableWithJoins, TypedString, UnaryOperator, Update, UpdateTableFromKind, Value, ValueWithSpan,
    Values, WildcardAdditionalOptions,
};

use crate::bind::query::is_default;
use crate::error::BindError;

/// 0A000 for a form outside the slice.
fn refuse(form: &str) -> BindError {
    BindError::NotSupported {
        form: form.to_owned(),
        hint: None,
    }
}

/// 42601 `syntax error at or near "%s"`, PG17's own text, for a word or a
/// bracket its grammar refuses where the pin takes it (card C-2o, D-4, D-5).
pub(crate) fn near(token: &str) -> BindError {
    BindError::Syntax(format!("syntax error at or near \"{token}\""))
}

/// The words that PG17's grammar takes for no column's and no relation's name unless they
/// are quoted, stand after a period or are an output column's alias after AS:
/// `pg_get_keywords()` with catcode R or T, observed, in order (card C-2x, D-3).
const NO_NAME: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "authorization",
    "binary",
    "both",
    "case",
    "cast",
    "check",
    "collate",
    "collation",
    "column",
    "concurrently",
    "constraint",
    "create",
    "cross",
    "current_catalog",
    "current_date",
    "current_role",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "false",
    "fetch",
    "for",
    "foreign",
    "freeze",
    "from",
    "full",
    "grant",
    "group",
    "having",
    "ilike",
    "in",
    "initially",
    "inner",
    "intersect",
    "into",
    "is",
    "isnull",
    "join",
    "lateral",
    "leading",
    "left",
    "like",
    "limit",
    "localtime",
    "localtimestamp",
    "natural",
    "not",
    "notnull",
    "null",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "outer",
    "overlaps",
    "placing",
    "primary",
    "references",
    "returning",
    "right",
    "select",
    "session_user",
    "similar",
    "some",
    "symmetric",
    "system_user",
    "table",
    "tablesample",
    "then",
    "to",
    "trailing",
    "true",
    "union",
    "unique",
    "user",
    "using",
    "variadic",
    "verbose",
    "when",
    "where",
    "window",
    "with",
];

/// Those of [`NO_NAME`] that are an expression by themselves, a call of a function (PG17's
/// `SQLValueFunction`; card C-2x, D-3).
const VALUE_WORDS: &[&str] = &[
    "current_catalog",
    "current_date",
    "current_role",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "localtime",
    "localtimestamp",
    "session_user",
    "system_user",
    "user",
];

/// Whether an unquoted name is one of `words`, which are in order, in any case.
fn is_one_of(id: &Ident, words: &[&str]) -> bool {
    id.quote_style.is_none()
        && words
            .binary_search_by(|word| {
                let written = id.value.bytes().map(|byte| byte.to_ascii_lowercase());
                word.bytes().cmp(written)
            })
            .is_ok()
}

/// A name where PG17's grammar has a `ColId`: a column, the first part of a qualified name,
/// a relation, a table's alias.
fn check_name(id: &Ident) -> Result<(), BindError> {
    if is_one_of(id, NO_NAME) {
        return Err(near(&id.value));
    }
    Ok(())
}

/// A name that stands where an expression may: a word that is a function there is refused as
/// one, and never read as a column (card C-2x, D-3).
fn check_reference(id: &Ident) -> Result<(), BindError> {
    if is_one_of(id, VALUE_WORDS) {
        return Err(refuse(&id.value.to_ascii_lowercase()));
    }
    check_name(id)
}

// Each function below that reads a struct of the parser takes it apart naming
// every field, without `..`, so a field the pin adds stops the build (card
// C-2o, D-2). A field the pass does not act on is `field: _` with the reason:
// the binder reads it, the binder refuses it, or it is spelling only (a token's
// place, or a second way to write the same thing).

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
    let Query {
        with,
        body,
        order_by,
        limit_clause,
        fetch,
        locks,
        for_clause,
        settings,
        format_clause,
        pipe_operators,
    } = query;
    if with.is_some() {
        return Err(refuse("WITH"));
    }
    if let Some(clause) = for_clause {
        return Err(match clause {
            sqlparser::ast::ForClause::Browse => refuse("FOR BROWSE"),
            sqlparser::ast::ForClause::Json { .. } => refuse("FOR JSON"),
            sqlparser::ast::ForClause::Xml { .. } => refuse("FOR XML"),
        });
    }
    if settings.is_some() {
        return Err(refuse("SETTINGS"));
    }
    if format_clause.is_some() {
        return Err(refuse("FORMAT"));
    }
    if !pipe_operators.is_empty() {
        return Err(refuse("pipe operators"));
    }
    check_set_expr(body)?;
    if let Some(OrderBy { kind, interpolate }) = order_by {
        match kind {
            OrderByKind::All(_) => return Err(refuse("ORDER BY ALL")),
            OrderByKind::Expressions(items) => {
                for item in items {
                    let OrderByExpr {
                        expr,
                        options:
                            OrderByOptions {
                                sort,
                                // The binder reads it: a sort key's `nulls_first`.
                                nulls_first: _,
                            },
                        with_fill,
                    } = item;
                    if with_fill.is_some() {
                        return Err(refuse("WITH FILL"));
                    }
                    match sort {
                        None | Some(OrderBySort::Asc) | Some(OrderBySort::Desc) => {}
                        Some(OrderBySort::Using(_)) => return Err(refuse("ORDER BY USING")),
                    }
                    check_expr(expr)?;
                }
            }
        }
        if interpolate.is_some() {
            return Err(refuse("INTERPOLATE"));
        }
    }
    let mut has_limit = false;
    match limit_clause {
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
                has_limit = true;
                check_expr(expr)?;
            }
            if let Some(Offset {
                value,
                // Spelling only: ROW or ROWS after the count.
                rows: _,
            }) = offset
            {
                check_expr(value)?;
            }
        }
        Some(LimitClause::OffsetCommaLimit { .. }) => return Err(refuse("LIMIT offset, count")),
    }
    if let Some(Fetch {
        // The binder reads it: the bound query's `with_ties`.
        with_ties: _,
        // The binder refuses it: `FETCH PERCENT`.
        percent: _,
        quantity,
    }) = fetch
    {
        // They are two spellings of one clause, and PG17's grammar takes one. The
        // tree does not say which came first, so no token is named.
        if has_limit {
            return Err(BindError::Syntax(
                "syntax error: LIMIT and FETCH in one query".to_owned(),
            ));
        }
        if let Some(quantity) = quantity {
            check_expr(quantity)?;
        }
    }
    for LockClause {
        // The binder reads it: the lock's mode.
        lock_type: _,
        of,
        // The binder reads it: NOWAIT or SKIP LOCKED.
        nonblock: _,
    } in locks
    {
        if let Some(name) = of {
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
            SetExpr::Values(Values {
                explicit_row,
                value_keyword,
                rows,
            }) => {
                if *explicit_row {
                    return Err(near("ROW"));
                }
                if *value_keyword {
                    return Err(near("VALUE"));
                }
                for Parens {
                    // Spelling only: the parentheses' places.
                    opening_token: _,
                    closing_token: _,
                    content,
                } in rows
                {
                    for expr in content {
                        // The binder takes or refuses a DEFAULT, by where the list stands.
                        if !is_default(expr) {
                            check_expr(expr)?;
                        }
                    }
                }
            }
            SetExpr::SetOperation {
                left,
                op,
                // The binder reads ALL and DISTINCT, and refuses `BY NAME`.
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
    let Select {
        // Spelling only: the keyword's place.
        select_token: _,
        optimizer_hints,
        distinct,
        select_modifiers,
        top,
        // Spelling only: where TOP stands, which is refused below.
        top_before_distinct: _,
        projection,
        exclude,
        into,
        from,
        lateral_views,
        prewhere,
        selection,
        connect_by,
        group_by,
        cluster_by,
        distribute_by,
        sort_by,
        having,
        named_window,
        qualify,
        // Spelling only: which of WINDOW and QUALIFY comes first; both are refused below.
        window_before_qualify: _,
        value_table_mode,
        flavor,
    } = select;
    if !optimizer_hints.is_empty() {
        return Err(refuse("optimizer hints"));
    }
    if let Some(distinct) = distinct {
        match distinct {
            // The word before an empty list is DISTINCT and no column of that name; PG17's
            // grammar has no such SELECT (card C-2x, D-3).
            Distinct::Distinct if projection.is_empty() => return Err(near("DISTINCT")),
            Distinct::All | Distinct::Distinct => {}
            Distinct::On(_) => return Err(refuse("DISTINCT ON")),
        }
    }
    if select_modifiers.is_some() {
        return Err(refuse("select modifiers"));
    }
    if top.is_some() {
        return Err(refuse("TOP"));
    }
    for item in projection {
        check_select_item(item)?;
    }
    if exclude.is_some() {
        return Err(refuse("EXCLUDE"));
    }
    if into.is_some() {
        return Err(refuse("SELECT INTO"));
    }
    for item in from {
        check_table_with_joins(item)?;
    }
    if !lateral_views.is_empty() {
        return Err(refuse("LATERAL VIEW"));
    }
    if let Some(prewhere) = prewhere {
        check_expr(prewhere)?;
        return Err(refuse("PREWHERE"));
    }
    if let Some(selection) = selection {
        check_expr(selection)?;
    }
    if !connect_by.is_empty() {
        return Err(refuse("CONNECT BY"));
    }
    match group_by {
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
    if !cluster_by.is_empty() {
        return Err(refuse("CLUSTER BY"));
    }
    if !distribute_by.is_empty() {
        return Err(refuse("DISTRIBUTE BY"));
    }
    if !sort_by.is_empty() {
        return Err(refuse("SORT BY"));
    }
    if let Some(having) = having {
        check_expr(having)?;
    }
    if !named_window.is_empty() {
        return Err(refuse("window functions"));
    }
    if let Some(qualify) = qualify {
        check_expr(qualify)?;
        return Err(refuse("QUALIFY"));
    }
    if value_table_mode.is_some() {
        return Err(refuse("AS STRUCT"));
    }
    match flavor {
        sqlparser::ast::SelectFlavor::Standard => {}
        sqlparser::ast::SelectFlavor::FromFirst => return Err(refuse("FROM-first SELECT")),
        sqlparser::ast::SelectFlavor::FromFirstNoSelect => return Err(refuse("FROM-first SELECT")),
    }
    Ok(())
}

/// A column's or a relation's name, qualified or not.
fn check_object_name(name: &ObjectName) -> Result<(), BindError> {
    if let ObjectName(parts) = name
        && let Some(ObjectNamePart::Identifier(first)) = parts.first()
    {
        check_name(first)?;
    }
    check_name_parts(name)
}

fn check_name_parts(name: &ObjectName) -> Result<(), BindError> {
    let ObjectName(parts) = name;
    for part in parts {
        match part {
            // The binder reads it.
            ObjectNamePart::Identifier(_) => {}
            ObjectNamePart::Function(_) => return Err(refuse("function parts in qualified names")),
        }
    }
    Ok(())
}

fn check_wildcard_options(options: &WildcardAdditionalOptions) -> Result<(), BindError> {
    let WildcardAdditionalOptions {
        // Spelling only: the `*`'s place.
        wildcard_token: _,
        opt_ilike,
        opt_exclude,
        opt_except,
        opt_replace,
        opt_rename,
        opt_alias,
    } = options;
    if opt_ilike.is_some() {
        return Err(refuse("wildcard ILIKE"));
    }
    if opt_exclude.is_some() {
        return Err(refuse("wildcard EXCLUDE"));
    }
    if opt_except.is_some() {
        return Err(refuse("wildcard EXCEPT"));
    }
    if opt_replace.is_some() {
        return Err(refuse("wildcard REPLACE"));
    }
    if opt_rename.is_some() {
        return Err(refuse("wildcard RENAME"));
    }
    if opt_alias.is_some() {
        return Err(refuse("wildcard aliases"));
    }
    Ok(())
}

fn check_select_item(item: &SelectItem) -> Result<(), BindError> {
    match item {
        SelectItem::UnnamedExpr(expr)
        | SelectItem::ExprWithAlias {
            expr,
            // The binder reads it: the output column's name.
            alias: _,
        } => check_expr(expr),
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

fn check_table_with_joins(item: &TableWithJoins) -> Result<(), BindError> {
    let TableWithJoins { relation, joins } = item;
    check_table_factor(relation)?;
    for Join {
        relation,
        global,
        join_operator,
    } in joins
    {
        check_table_factor(relation)?;
        if *global {
            return Err(refuse("GLOBAL joins"));
        }
        match join_operator {
            // CROSS JOIN alone takes no condition.
            JoinOperator::CrossJoin(JoinConstraint::None) => Ok(()),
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
        // The binder reads it.
        JoinConstraint::Natural => Ok(()),
        // PG17 names the token after the join, which the tree does not have.
        JoinConstraint::None => Err(BindError::Syntax(
            "syntax error: JOIN without ON, USING or NATURAL".to_owned(),
        )),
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
            // So is a word that is a call by itself: `FROM current_user`.
            let word = match name.0.as_slice() {
                [ObjectNamePart::Identifier(id)] => is_one_of(id, VALUE_WORDS),
                _ => false,
            };
            if args.is_some() || word {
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

fn check_table_alias(alias: &TableAlias) -> Result<(), BindError> {
    let TableAlias {
        // Spelling only: whether AS is written.
        explicit: _,
        name,
        columns,
        at,
    } = alias;
    check_name(name)?;
    if !columns.is_empty() {
        return Err(refuse("column aliases"));
    }
    if at.is_some() {
        return Err(refuse("AT"));
    }
    Ok(())
}

/// An expression: every chain by iteration.
fn check_expr(root: &Expr) -> Result<(), BindError> {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        check_grouping(expr)?;
        match expr {
            Expr::Identifier(id) => check_reference(id)?,
            // What follows a period is a name whatever it spells.
            Expr::CompoundIdentifier(parts) => {
                if let Some(first) = parts.first() {
                    check_name(first)?;
                }
            }
            // What parentheses hold is an expression like another (card C-2o, D-1).
            Expr::Nested(inner) => stack.push(inner),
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
                // The binder reads it.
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
                // The binder reads it.
                negated: _,
                low,
                high,
            } => {
                check_low_bound(low)?;
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::BinaryOp {
                left,
                // The binder reads it: the operator's name.
                op: _,
                right,
            } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::Like {
                // The binder reads it.
                negated: _,
                any,
                expr,
                pattern,
                escape_char,
            }
            | Expr::ILike {
                // The binder reads it.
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
                // The binder reads it: the operator's name.
                compare_op: _,
                right,
                // Spelling only: SOME is ANY.
                is_some: _,
            }
            | Expr::AllOp {
                left,
                // The binder reads it: the operator's name.
                compare_op: _,
                right,
            } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::UnaryOp {
                // The binder reads it: the operator's name.
                op: _,
                expr,
            } => stack.push(expr),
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
            Expr::Value(value) => check_value(value)?,
            Expr::Prefixed { .. } => return Err(refuse("prefixed literals")),
            Expr::TypedString(TypedString {
                data_type,
                value,
                uses_odbc_syntax,
            }) => {
                if *uses_odbc_syntax {
                    return Err(refuse("ODBC escapes"));
                }
                check_value(value)?;
                check_data_type(data_type)?;
            }
            Expr::Function(function) => check_function(function)?,
            Expr::Case {
                // Spelling only: the keywords' places.
                case_token: _,
                end_token: _,
                operand,
                conditions,
                else_result,
            } => {
                if let Some(operand) = operand {
                    stack.push(operand);
                }
                for CaseWhen { condition, result } in conditions {
                    stack.push(condition);
                    stack.push(result);
                }
                if let Some(else_result) = else_result {
                    stack.push(else_result);
                }
            }
            Expr::Exists {
                subquery,
                // The binder reads it.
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
            Expr::Array(Array { elem, named }) => {
                // `[1]` with no ARRAY is no expression of PG17's, but directly in an
                // array's brackets it is a row of the array. Those rows are walked
                // here, their other elements pushed in the order written, so an
                // unnamed array met on the stack is always a refused one.
                if !*named {
                    return Err(near("["));
                }
                let mut rows = vec![elem.iter()];
                while let Some(row) = rows.last_mut() {
                    match row.next() {
                        None => {
                            rows.pop();
                        }
                        Some(Expr::Array(Array { elem, named: false })) => rows.push(elem.iter()),
                        Some(element) => stack.push(element),
                    }
                }
            }
            Expr::Interval(Interval {
                value,
                leading_field,
                leading_precision,
                // The binder refuses it: `INTERVAL with fields`.
                last_field: _,
                // The binder reads it: the type's precision.
                fractional_seconds_precision: _,
            }) => {
                // A precision written after the constant with no field before it,
                // `INTERVAL '1 day' (3)`: the pin keeps it here, PG17 takes none. One
                // after a field goes to the binder, which refuses the field.
                if leading_field.is_none() && leading_precision.is_some() {
                    return Err(near("("));
                }
                stack.push(value);
            }
            Expr::MatchAgainst { .. } => return Err(refuse("MATCH")),
            Expr::Wildcard(_) | Expr::QualifiedWildcard(_, _) => {
                return Err(refuse("wildcards in expressions"));
            }
            Expr::OuterJoin(_) => return Err(refuse("(+)")),
            Expr::Prior(_) => return Err(refuse("PRIOR")),
            Expr::Lambda(_) => return Err(refuse("lambda functions")),
            Expr::MemberOf(_) => return Err(refuse("MEMBER OF")),
            Expr::CompoundFieldAccess {
                // The binder refuses it: the whole node, with a chain or without.
                root: _,
                access_chain,
            } => {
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

// ---------------------------------------------------------------------------
// How operators group (card C-2q, D-3, D-4)
// ---------------------------------------------------------------------------

/// The levels of PG17's gram.y that do not associate (`%nonassoc`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Level {
    /// `IS …`, `IS [NOT] DISTINCT FROM` included.
    Is,
    /// `<`, `>`, `=`, `<=`, `>=`, `<>`, quantified ones included.
    Comparison,
    /// `[NOT] BETWEEN`, `IN`, `LIKE` and `ILIKE`.
    Pattern,
}

/// A node of a level that does not associate.
struct Placed<'a> {
    /// Its level.
    level: Level,
    /// The token at which PG17's grammar stops when the operator cannot stand where
    /// it does, as the tree has it: `<>` for a `!=` too, and NOT when negated.
    token: &'static str,
    /// Its left operand.
    left: &'a Expr,
    /// Whether it ends in an operand. After one the grammar cannot take another
    /// operator of the level; after a word or a parenthesis (`IS NULL`, `IN (…)`,
    /// `= ANY (…)`) it can.
    ends_in_operand: bool,
}

/// The operators of the comparisons' level, as an error names them.
const COMPARISONS: [(BinaryOperator, &str); 6] = [
    (BinaryOperator::Eq, "="),
    (BinaryOperator::NotEq, "<>"),
    (BinaryOperator::Lt, "<"),
    (BinaryOperator::LtEq, "<="),
    (BinaryOperator::Gt, ">"),
    (BinaryOperator::GtEq, ">="),
];

/// `word`, or the NOT written before it.
fn or_not(negated: bool, word: &'static str) -> &'static str {
    if negated { "NOT" } else { word }
}

/// The node's place among the levels that do not associate; `None` for a node of
/// another level.
fn placed(expr: &Expr) -> Option<Placed<'_>> {
    let (level, token, left, ends_in_operand) = match expr {
        Expr::IsDistinctFrom(left, _) | Expr::IsNotDistinctFrom(left, _) => {
            (Level::Is, "IS", left, true)
        }
        Expr::IsNull(left)
        | Expr::IsNotNull(left)
        | Expr::IsTrue(left)
        | Expr::IsNotTrue(left)
        | Expr::IsFalse(left)
        | Expr::IsNotFalse(left)
        | Expr::IsUnknown(left)
        | Expr::IsNotUnknown(left) => (Level::Is, "IS", left, false),
        Expr::BinaryOp { left, op, right: _ } => {
            let (_, token) = COMPARISONS
                .iter()
                .find(|(comparison, _)| comparison == op)?;
            (Level::Comparison, *token, left, true)
        }
        Expr::AnyOp {
            left,
            compare_op,
            right: _,
            is_some: _,
        }
        | Expr::AllOp {
            left,
            compare_op,
            right: _,
        } => {
            let (_, token) = COMPARISONS
                .iter()
                .find(|(comparison, _)| comparison == compare_op)?;
            (Level::Comparison, *token, left, false)
        }
        Expr::Like {
            negated,
            any: _,
            expr,
            pattern: _,
            escape_char: _,
        } => (Level::Pattern, or_not(*negated, "LIKE"), expr, true),
        Expr::ILike {
            negated,
            any: _,
            expr,
            pattern: _,
            escape_char: _,
        } => (Level::Pattern, or_not(*negated, "ILIKE"), expr, true),
        Expr::Between {
            expr,
            negated,
            low: _,
            high: _,
        } => (Level::Pattern, or_not(*negated, "BETWEEN"), expr, true),
        Expr::In {
            expr,
            target: _,
            negated,
            global: _,
        } => (Level::Pattern, or_not(*negated, "IN"), expr, false),
        // Operators of a level that associates, and what is no operator.
        Expr::UnaryOp { op: _, expr: _ }
        | Expr::Cast {
            kind: _,
            expr: _,
            data_type: _,
            format: _,
        }
        | Expr::Nested(_)
        | Expr::Identifier(_)
        | Expr::CompoundIdentifier(_)
        | Expr::Value(_)
        | Expr::TypedString(_)
        | Expr::Function(_)
        | Expr::Case {
            case_token: _,
            end_token: _,
            operand: _,
            conditions: _,
            else_result: _,
        }
        | Expr::Exists {
            subquery: _,
            negated: _,
        }
        | Expr::Subquery(_)
        | Expr::Array(_)
        | Expr::Interval(_) => return None,
        // `check_expr` or the binder refuses them wherever they stand.
        Expr::IsJson { .. }
        | Expr::IsNormalized { .. }
        | Expr::SimilarTo { .. }
        | Expr::RLike { .. }
        | Expr::Convert { .. }
        | Expr::AtTimeZone { .. }
        | Expr::Extract { .. }
        | Expr::Ceil { .. }
        | Expr::Floor { .. }
        | Expr::Position { .. }
        | Expr::Substring { .. }
        | Expr::Trim { .. }
        | Expr::Overlay { .. }
        | Expr::Collate { .. }
        | Expr::Prefixed { .. }
        | Expr::GroupingSets(_)
        | Expr::Cube(_)
        | Expr::Rollup(_)
        | Expr::Tuple(_)
        | Expr::Struct { .. }
        | Expr::Named { .. }
        | Expr::Dictionary(_)
        | Expr::Map(_)
        | Expr::MatchAgainst { .. }
        | Expr::Wildcard(_)
        | Expr::QualifiedWildcard(_, _)
        | Expr::OuterJoin(_)
        | Expr::Prior(_)
        | Expr::Lambda(_)
        | Expr::MemberOf(_)
        | Expr::CompoundFieldAccess { .. }
        | Expr::JsonAccess { .. } => return None,
    };
    Some(Placed {
        level,
        token,
        left,
        ends_in_operand,
    })
}

/// Refuse a node that takes as its left operand, without parentheses, a node of its
/// own level that ends in an operand (`a = b = c`): the level does not associate
/// (card C-2q, D-3). One step for each node.
fn check_grouping(expr: &Expr) -> Result<(), BindError> {
    if let Some(node) = placed(expr)
        && let Some(inner) = placed(node.left)
        && inner.level == node.level
        && inner.ends_in_operand
    {
        return Err(near(node.token));
    }
    Ok(())
}

/// A step of the walk over BETWEEN's low bound.
enum Step<'a> {
    /// Read an expression.
    Expr(&'a Expr),
    /// Stop at a word: what stands before it was read and is a `b_expr`.
    Word(&'static str),
}

/// BETWEEN's low bound, which is a `b_expr` in PG17's grammar (card C-2q, D-4): it
/// has no NOT, no IS test but `IS [NOT] DISTINCT FROM`, no LIKE, ILIKE, IN, BETWEEN,
/// quantified operator, COLLATE or AT. The walk is in the order written, by a list
/// of its own, and the error names the word at which the grammar stops. What it does
/// not enter is a `c_expr`: parentheses, a call, a constant and the like. A BETWEEN
/// inside the bound is in parentheses or refused, so one such walk reads a node.
fn check_low_bound(low: &Expr) -> Result<(), BindError> {
    let mut stack = vec![Step::Expr(low)];
    while let Some(step) = stack.pop() {
        let expr = match step {
            Step::Expr(expr) => expr,
            Step::Word(word) => return Err(near(word)),
        };
        // A form `b_expr` does not have: its left operand, then the word.
        let (left, word) = match expr {
            Expr::BinaryOp { left, op: _, right }
            | Expr::IsDistinctFrom(left, right)
            | Expr::IsNotDistinctFrom(left, right) => {
                stack.push(Step::Expr(right));
                stack.push(Step::Expr(left));
                continue;
            }
            Expr::UnaryOp { op, expr } => {
                if *op == UnaryOperator::Not {
                    return Err(near("NOT"));
                }
                stack.push(Step::Expr(expr));
                continue;
            }
            Expr::Cast {
                kind,
                expr,
                data_type: _,
                format: _,
            } => {
                // `CAST(…)` holds its operand in parentheses.
                if *kind == CastKind::DoubleColon {
                    stack.push(Step::Expr(expr));
                }
                continue;
            }
            Expr::IsNull(left) | Expr::IsNotNull(left) => (left, "NULL"),
            Expr::IsTrue(left) | Expr::IsNotTrue(left) => (left, "TRUE"),
            Expr::IsFalse(left) | Expr::IsNotFalse(left) => (left, "FALSE"),
            Expr::IsUnknown(left) | Expr::IsNotUnknown(left) => (left, "UNKNOWN"),
            Expr::Like {
                negated,
                any: _,
                expr,
                pattern: _,
                escape_char: _,
            } => (expr, or_not(*negated, "LIKE")),
            Expr::ILike {
                negated,
                any: _,
                expr,
                pattern: _,
                escape_char: _,
            } => (expr, or_not(*negated, "ILIKE")),
            Expr::In {
                expr,
                target: _,
                negated,
                global: _,
            } => (expr, or_not(*negated, "IN")),
            Expr::Between {
                expr,
                negated,
                low: _,
                high: _,
            } => (expr, or_not(*negated, "BETWEEN")),
            Expr::AnyOp {
                left,
                compare_op: _,
                right: _,
                is_some,
            } => (left, if *is_some { "SOME" } else { "ANY" }),
            Expr::AllOp {
                left,
                compare_op: _,
                right: _,
            } => (left, "ALL"),
            Expr::Collate { expr, collation: _ } => (expr, "COLLATE"),
            Expr::AtTimeZone {
                timestamp,
                time_zone: _,
            } => (timestamp, "AT"),
            // A `c_expr`: what it holds is an expression of its own.
            Expr::Nested(_)
            | Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Value(_)
            | Expr::TypedString(_)
            | Expr::Function(_)
            | Expr::Case {
                case_token: _,
                end_token: _,
                operand: _,
                conditions: _,
                else_result: _,
            }
            | Expr::Exists {
                subquery: _,
                negated: _,
            }
            | Expr::Subquery(_)
            | Expr::Array(_)
            | Expr::Interval(_) => continue,
            // `check_expr` or the binder refuses them wherever they stand.
            Expr::IsJson { .. }
            | Expr::IsNormalized { .. }
            | Expr::SimilarTo { .. }
            | Expr::RLike { .. }
            | Expr::Convert { .. }
            | Expr::Extract { .. }
            | Expr::Ceil { .. }
            | Expr::Floor { .. }
            | Expr::Position { .. }
            | Expr::Substring { .. }
            | Expr::Trim { .. }
            | Expr::Overlay { .. }
            | Expr::Prefixed { .. }
            | Expr::GroupingSets(_)
            | Expr::Cube(_)
            | Expr::Rollup(_)
            | Expr::Tuple(_)
            | Expr::Struct { .. }
            | Expr::Named { .. }
            | Expr::Dictionary(_)
            | Expr::Map(_)
            | Expr::MatchAgainst { .. }
            | Expr::Wildcard(_)
            | Expr::QualifiedWildcard(_, _)
            | Expr::OuterJoin(_)
            | Expr::Prior(_)
            | Expr::Lambda(_)
            | Expr::MemberOf(_)
            | Expr::CompoundFieldAccess { .. }
            | Expr::JsonAccess { .. } => continue,
        };
        stack.push(Step::Word(word));
        stack.push(Step::Expr(left));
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

fn check_value(value: &ValueWithSpan) -> Result<(), BindError> {
    let ValueWithSpan {
        value,
        // Spelling only: the constant's place.
        span: _,
    } = value;
    match value {
        // The binder reads them.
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

fn check_function(function: &Function) -> Result<(), BindError> {
    let Function {
        name,
        uses_odbc_syntax,
        parameters,
        args,
        within_group,
        filter,
        null_treatment,
        over,
    } = function;
    // The name when it is one unquoted, unqualified word.
    let ObjectName(parts) = name;
    let word = if let [
        ObjectNamePart::Identifier(Ident {
            value,
            quote_style: None,
            // Spelling only: the word's place.
            span: _,
        }),
    ] = parts.as_slice()
    {
        Some(value)
    } else {
        None
    };
    if *uses_odbc_syntax {
        return Err(refuse("ODBC escapes"));
    }
    // ANY, ALL and SOME are no function's name in PG17's grammar. Where the operator
    // before them is no infix one, `SET c = ANY (SELECT …)`, the pin reads a call
    // (card C-2q, D-2).
    if let Some(word) = word
        && ["any", "all", "some"]
            .iter()
            .any(|quantifier| word.eq_ignore_ascii_case(quantifier))
    {
        return Err(near(word));
    }
    // `ROW(…)` is PG17's row constructor, refused as the parenthesized form
    // is (§4 `row constructors`), by its keyword: one unquoted, unqualified
    // name spelling `row` in any case. A quoted `"row"` or a qualified name
    // is a function's, and binds as one (card C-2d, follow-up C-2c-F4).
    // `ARRAY(SELECT …)`, which the pin builds as a call of `array` over a subquery,
    // is `ARRAY subqueries` by name (§4; spec card C-2-SPEC-4 D-5; card C-2k, D-7).
    if word.is_some_and(|word| word.eq_ignore_ascii_case("array"))
        && matches!(args, FunctionArguments::Subquery(_))
    {
        return Err(refuse("ARRAY subqueries"));
    }
    if word.is_some_and(|word| word.eq_ignore_ascii_case("row")) {
        return Err(refuse("row constructors"));
    }
    check_name_parts(name)?;
    match parameters {
        FunctionArguments::None => {}
        FunctionArguments::Subquery(_) | FunctionArguments::List(_) => {
            return Err(refuse("named arguments"));
        }
    }
    match args {
        // The binder refuses it: `subquery arguments`.
        FunctionArguments::None => {}
        FunctionArguments::Subquery(query) => check_query(query)?,
        FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment,
            args,
            clauses,
        }) => {
            if *duplicate_treatment == Some(sqlparser::ast::DuplicateTreatment::All) {
                // `ALL` inside a call is the default; the binder records only DISTINCT.
            }
            if let Some(clause) = clauses.first() {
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
            for (place, arg) in args.iter().enumerate() {
                match arg {
                    FunctionArg::Named { .. } | FunctionArg::ExprNamed { .. } => {
                        return Err(refuse("named arguments"));
                    }
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => check_expr(expr)?,
                    FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                        // `*` is the whole argument list. PG17 names the token it stops
                        // at: the comma after a `*` that could stand, else the `*`.
                        if args.len() > 1 || duplicate_treatment.is_some() {
                            let could_stand = place == 0 && duplicate_treatment.is_none();
                            return Err(near(if could_stand { "," } else { "*" }));
                        }
                    }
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
    if !within_group.is_empty() {
        return Err(refuse("ordered-set aggregates"));
    }
    if filter.is_some() {
        return Err(refuse("FILTER"));
    }
    if null_treatment.is_some() {
        return Err(refuse("IGNORE NULLS"));
    }
    if let Some(over) = over {
        return Err(match over {
            sqlparser::ast::WindowType::WindowSpec(_) => refuse("window functions"),
            sqlparser::ast::WindowType::NamedWindow(_) => refuse("window functions"),
        });
    }
    Ok(())
}

fn check_insert(insert: &Insert) -> Result<(), BindError> {
    let Insert {
        // Spelling only: the keyword's place.
        insert_token: _,
        optimizer_hints,
        or,
        ignore,
        into,
        table,
        table_alias,
        columns,
        by_name,
        overwrite,
        source,
        assignments,
        partitioned,
        after_columns,
        overriding,
        has_table_keyword,
        on,
        returning,
        output,
        replace_into,
        priority,
        insert_alias,
        settings,
        format_clause,
        multi_table_insert_type,
        multi_table_into_clauses,
        multi_table_when_clauses,
        multi_table_else_clause,
    } = insert;
    if !optimizer_hints.is_empty() {
        return Err(refuse("optimizer hints"));
    }
    if or.is_some() {
        return Err(refuse("OR REPLACE"));
    }
    if *ignore {
        return Err(refuse("IGNORE"));
    }
    match table {
        TableObject::TableName(name) => check_object_name(name)?,
        TableObject::TableFunction(_) => return Err(refuse("function targets")),
        TableObject::TableQuery(_) => return Err(refuse("query targets")),
    }
    if table_alias.is_some() {
        return Err(refuse("table aliases in INSERT"));
    }
    for column in columns {
        check_object_name(column)?;
    }
    if *by_name {
        return Err(refuse("INSERT BY NAME"));
    }
    if *overwrite {
        return Err(refuse("OVERWRITE"));
    }
    if let Some(source) = source {
        check_query(source)?;
    }
    if !assignments.is_empty() {
        return Err(refuse("INSERT SET"));
    }
    if partitioned.is_some() {
        return Err(refuse("PARTITION"));
    }
    if !after_columns.is_empty() {
        return Err(refuse("INSERT with a second column list"));
    }
    if overriding.is_some() {
        return Err(refuse("OVERRIDING"));
    }
    if *has_table_keyword {
        return Err(refuse("INSERT INTO TABLE"));
    }
    if let Some(on) = on {
        // `OnInsert` is not exhaustive in the pin, so the match needs a last arm: a
        // kind the pin adds is refused there, never dropped (card C-2o, D-2).
        match on {
            OnInsert::DuplicateKeyUpdate(_) => return Err(refuse("ON DUPLICATE KEY UPDATE")),
            OnInsert::OnConflict(OnConflict {
                conflict_target,
                action,
            }) => {
                match conflict_target {
                    None => {}
                    Some(ConflictTarget::Columns { columns, predicate }) => {
                        for column in columns {
                            check_reference(column)?;
                        }
                        if predicate.is_some() {
                            return Err(refuse("ON CONFLICT WHERE"));
                        }
                    }
                    Some(ConflictTarget::OnConstraint(_)) => {
                        return Err(refuse("ON CONFLICT ON CONSTRAINT"));
                    }
                }
                match action {
                    OnConflictAction::DoNothing => {}
                    OnConflictAction::DoUpdate(DoUpdate {
                        assignments,
                        selection,
                    }) => {
                        for assignment in assignments {
                            check_assignment(assignment)?;
                        }
                        if let Some(selection) = selection {
                            check_expr(selection)?;
                        }
                    }
                }
            }
            _ => return Err(refuse("ON clauses")),
        }
    }
    if let Some(returning) = returning {
        for item in returning {
            check_select_item(item)?;
        }
    }
    if output.is_some() {
        return Err(refuse("OUTPUT"));
    }
    if *replace_into {
        return Err(refuse("REPLACE"));
    }
    if priority.is_some() {
        return Err(refuse("PRIORITY"));
    }
    if insert_alias.is_some() {
        return Err(refuse("INSERT aliases"));
    }
    if settings.is_some() {
        return Err(refuse("SETTINGS"));
    }
    if format_clause.is_some() {
        return Err(refuse("FORMAT"));
    }
    if multi_table_insert_type.is_some()
        || !multi_table_into_clauses.is_empty()
        || !multi_table_when_clauses.is_empty()
        || multi_table_else_clause.is_some()
    {
        return Err(refuse("multi-table INSERT"));
    }
    // INTO is not optional in PG17: it stops at the target's first name.
    if !*into {
        let first = match table {
            TableObject::TableName(ObjectName(parts)) => parts.first(),
            TableObject::TableFunction(_) | TableObject::TableQuery(_) => None,
        };
        return Err(near(&first.map(ToString::to_string).unwrap_or_default()));
    }
    Ok(())
}

fn check_assignment(assignment: &Assignment) -> Result<(), BindError> {
    let Assignment { target, value } = assignment;
    match target {
        AssignmentTarget::ColumnName(name) => check_object_name(name)?,
        AssignmentTarget::Tuple(_) => return Err(refuse("multiple-column SET")),
    }
    // A DEFAULT is the column's, which the binder reads.
    if is_default(value) {
        return Ok(());
    }
    check_expr(value)
}

/// The target of an UPDATE or a DELETE: PG17's grammar takes a relation's name,
/// never a parenthesized query, and stops at its parenthesis (card C-2o, D-4).
fn check_target(target: &TableWithJoins) -> Result<(), BindError> {
    if matches!(target.relation, TableFactor::Derived { .. }) {
        return Err(near("("));
    }
    Ok(())
}

fn check_update(update: &Update) -> Result<(), BindError> {
    let Update {
        // Spelling only: the keyword's place.
        update_token: _,
        optimizer_hints,
        table,
        on_cluster,
        assignments,
        from,
        selection,
        returning,
        output,
        or,
        order_by,
        limit,
        settings,
    } = update;
    if !optimizer_hints.is_empty() {
        return Err(refuse("optimizer hints"));
    }
    check_target(table)?;
    check_table_with_joins(table)?;
    if on_cluster.is_some() {
        return Err(refuse("ON CLUSTER"));
    }
    for assignment in assignments {
        check_assignment(assignment)?;
    }
    match from {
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
    if let Some(selection) = selection {
        check_expr(selection)?;
    }
    if let Some(returning) = returning {
        for item in returning {
            check_select_item(item)?;
        }
    }
    if output.is_some() {
        return Err(refuse("OUTPUT"));
    }
    if or.is_some() {
        return Err(refuse("OR REPLACE"));
    }
    if !order_by.is_empty() {
        return Err(refuse("ORDER BY in UPDATE"));
    }
    if limit.is_some() {
        return Err(refuse("LIMIT in UPDATE"));
    }
    if settings.is_some() {
        return Err(refuse("SETTINGS"));
    }
    Ok(())
}

fn check_delete(delete: &Delete) -> Result<(), BindError> {
    let Delete {
        // Spelling only: the keyword's place.
        delete_token: _,
        optimizer_hints,
        tables,
        from,
        on_cluster,
        using,
        selection,
        returning,
        output,
        order_by,
        limit,
        settings,
    } = delete;
    if !optimizer_hints.is_empty() {
        return Err(refuse("optimizer hints"));
    }
    for table in tables {
        check_object_name(table)?;
    }
    if !tables.is_empty() {
        return Err(refuse("multi-table DELETE"));
    }
    match from {
        FromTable::WithFromKeyword(items) => {
            if let Some(target) = items.first() {
                check_target(target)?;
            }
            for item in items {
                check_table_with_joins(item)?;
            }
        }
        FromTable::WithoutKeyword(_) => return Err(refuse("DELETE without FROM")),
    }
    if on_cluster.is_some() {
        return Err(refuse("ON CLUSTER"));
    }
    for item in using.iter().flatten() {
        check_table_with_joins(item)?;
    }
    if let Some(selection) = selection {
        check_expr(selection)?;
    }
    if let Some(returning) = returning {
        for item in returning {
            check_select_item(item)?;
        }
    }
    if output.is_some() {
        return Err(refuse("OUTPUT"));
    }
    if !order_by.is_empty() {
        return Err(refuse("ORDER BY in DELETE"));
    }
    if limit.is_some() {
        return Err(refuse("LIMIT in DELETE"));
    }
    if settings.is_some() {
        return Err(refuse("SETTINGS"));
    }
    Ok(())
}
