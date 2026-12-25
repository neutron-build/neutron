//! Queries: scopes, FROM and joins, grouping and ordering, set operations,
//! LIMIT and the row-locking clauses (card C-2a; docs/C-2-binder.md §2.4 to §2.6, §3.6, §4).
//!
//! Invariant owned: **I-BIND-NAMES** — a column reference resolves as §2.4
//! says (the innermost level first, one match binds, two fail, none moves out;
//! a subquery in FROM never sees its siblings, nor does a join's ON condition
//! see its FROM clause's other items; a qualifier two items share is
//! ambiguous; a reference of three or four parts matches only the unaliased
//! item of that relation, and with no match fails on the schema's USAGE
//! before PG17's three 42P01 forms); a USING or NATURAL join compares each
//! common column's copies with `l = r` resolved by §3.5 and recorded with its
//! function, and its merged column is of the common type and typmod and reads
//! the copy the join kind gives (a COALESCE of both for FULL), built where it
//! is referenced; but a merged column that is one plain column, unconverted,
//! is that column wherever it is read (verdict C-2k, R1); `*` expands in
//! order with the common columns first; the
//! output columns are named as §2.5 says; ORDER BY, GROUP BY and grouping
//! follow §2.6 with its 42P10 and 42803 errors; and a set operation takes
//! each output column's type pairwise, left to right (§3.6). A set
//! operation's chain is bound from its leftmost operand by iteration and kept
//! flat (B6), and so is the expression of a merged column.

use std::collections::BTreeMap;

use sqlparser::ast::{
    Distinct, Expr as AExpr, GroupByExpr, Ident, JoinConstraint, LockClause, LockType, OrderByExpr,
    Query, Select, SelectItem, SetExpr as ASetExpr, SetOperator, SetQuantifier, TableFactor,
    TableWithJoins, UnaryOperator, Value,
};

use crate::bind::coerce::{self, Context, Failure};
use crate::bind::common::common_type;
use crate::bind::expr::argument_levels;
use crate::bind::name::{is_system_column, system_column};
use crate::bind::{
    Barrier, Binder, ColumnSource, Item, JoinColumn, Level, MAX_TARGET_LIST, MergedColumn,
    MergedRead, NamedInput, OrderRefusal, not_supported,
};
use crate::catalog::{PgType, RelationKind};
use crate::error::BindError;
use crate::statement::{
    BoundQuery, BoundSelect, BoundValues, CastHead, CastMethod, Clause, CoercionContext, Expr,
    FromItem, GroupKey, Head, Join, JoinKind, LockMark, LockMode, NonBlock, Numbered, OrderKey,
    OutputCast, OutputColumn, RowLock, Rte, RteColumn, RteKind, SelectItem as BoundItem, SetExpr,
    SetOp, SortKey, UsingColumn, UsingCopy,
};
use crate::types;

/// The name of a set operation as the errors write it.
fn operator_name(op: &SetOperator) -> &'static str {
    match op {
        SetOperator::Union => "UNION",
        SetOperator::Intersect => "INTERSECT",
        SetOperator::Except => "EXCEPT",
        SetOperator::Minus => "MINUS",
    }
}

/// A locking clause's own words, as the errors write them (§4; card C-2p, D-4).
fn lock_words(lock: &LockClause) -> &'static str {
    match lock.lock_type {
        LockType::Update => "FOR UPDATE",
        LockType::Share => "FOR SHARE",
    }
}

/// §4's refusal of a locking clause written over a set operation: 0A000 `%s
/// is not allowed with UNION/INTERSECT/EXCEPT`, `%s` the clause's own word
/// (PG17 `CheckSelectLocking`), with no DETAIL and no HINT.
fn lock_not_allowed(lock: &LockClause) -> BindError {
    BindError::LockNotAllowed {
        lock: lock_words(lock),
        what: "UNION/INTERSECT/EXCEPT",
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
        SetExpr::SetOperation { outputs, .. } => outputs,
    }
}

/// A select list as written: each item's expression and alias.
type AstItems<'a> = Vec<(Option<&'a AExpr>, Option<&'a Ident>)>;

/// What GROUP BY and ORDER BY read of the select list bound before them (§2.6;
/// card C-2n, D-4; card C-2t, D-3).
#[derive(Default)]
struct Projections {
    /// For each select item, whether it holds an aggregate of the level.
    aggregates: Vec<bool>,
    /// The select item each name read so far is, once its type is known: from then
    /// on no key changes the items of that name, so they are compared once.
    named: BTreeMap<String, usize>,
}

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

/// A parse-tree expression as a value, when it is one. The match is
/// exhaustive and has no `_` arm: every other kind is named (D-7).
fn as_value(expr: &AExpr) -> Option<&sqlparser::ast::ValueWithSpan> {
    match expr {
        AExpr::Value(value) => Some(value),
        AExpr::Identifier(_)
        | AExpr::CompoundIdentifier(_)
        | AExpr::CompoundFieldAccess { .. }
        | AExpr::JsonAccess { .. }
        | AExpr::IsUnknown(_)
        | AExpr::IsNotUnknown(_)
        | AExpr::IsJson { .. }
        | AExpr::IsNormalized { .. }
        | AExpr::In { .. }
        | AExpr::Between { .. }
        | AExpr::SimilarTo { .. }
        | AExpr::RLike { .. }
        | AExpr::Convert { .. }
        | AExpr::AtTimeZone { .. }
        | AExpr::Extract { .. }
        | AExpr::Ceil { .. }
        | AExpr::Floor { .. }
        | AExpr::Position { .. }
        | AExpr::Substring { .. }
        | AExpr::Trim { .. }
        | AExpr::Overlay { .. }
        | AExpr::Collate { .. }
        | AExpr::Prefixed { .. }
        | AExpr::TypedString(_)
        | AExpr::Function(_)
        | AExpr::Case { .. }
        | AExpr::Exists { .. }
        | AExpr::Subquery(_)
        | AExpr::GroupingSets(_)
        | AExpr::Cube(_)
        | AExpr::Rollup(_)
        | AExpr::Tuple(_)
        | AExpr::Struct { .. }
        | AExpr::Named { .. }
        | AExpr::Dictionary(_)
        | AExpr::Map(_)
        | AExpr::Array(_)
        | AExpr::Interval(_)
        | AExpr::MatchAgainst { .. }
        | AExpr::Wildcard(_)
        | AExpr::QualifiedWildcard(_, _)
        | AExpr::OuterJoin(_)
        | AExpr::Prior(_)
        | AExpr::Lambda(_)
        | AExpr::MemberOf(_)
        | AExpr::BinaryOp { .. }
        | AExpr::Cast { .. }
        | AExpr::IsNull(_)
        | AExpr::IsNotNull(_)
        | AExpr::IsTrue(_)
        | AExpr::IsNotTrue(_)
        | AExpr::IsFalse(_)
        | AExpr::IsNotFalse(_)
        | AExpr::IsDistinctFrom(_, _)
        | AExpr::IsNotDistinctFrom(_, _)
        | AExpr::Like { .. }
        | AExpr::ILike { .. }
        | AExpr::AnyOp { .. }
        | AExpr::AllOp { .. }
        | AExpr::UnaryOp { .. }
        | AExpr::Nested(_) => None,
    }
}

/// What a value is to the rules that read a bare one. The match is exhaustive
/// and has no `_` arm (D-7).
enum ValueKind<'a> {
    /// A number: its text, and whether it was written `long`.
    Number(&'a str, bool),
    /// A single-quoted string constant.
    String,
    /// NULL.
    Null,
    /// Every other value.
    Other,
}

fn value_kind(value: &Value) -> ValueKind<'_> {
    match value {
        Value::Number(text, long) => ValueKind::Number(text, *long),
        Value::SingleQuotedString(_) => ValueKind::String,
        Value::Null => ValueKind::Null,
        Value::Boolean(_)
        | Value::DoubleQuotedString(_)
        | Value::TripleSingleQuotedString(_)
        | Value::TripleDoubleQuotedString(_)
        | Value::DollarQuotedString(_)
        | Value::EscapedStringLiteral(_)
        | Value::UnicodeStringLiteral(_)
        | Value::NationalStringLiteral(_)
        | Value::QuoteDelimitedStringLiteral(_)
        | Value::NationalQuoteDelimitedStringLiteral(_)
        | Value::HexStringLiteral(_)
        | Value::SingleQuotedByteStringLiteral(_)
        | Value::DoubleQuotedByteStringLiteral(_)
        | Value::TripleSingleQuotedByteStringLiteral(_)
        | Value::TripleDoubleQuotedByteStringLiteral(_)
        | Value::SingleQuotedRawStringLiteral(_)
        | Value::DoubleQuotedRawStringLiteral(_)
        | Value::TripleSingleQuotedRawStringLiteral(_)
        | Value::TripleDoubleQuotedRawStringLiteral(_)
        | Value::Placeholder(_) => ValueKind::Other,
    }
}

/// A number item of the ORDER BY or GROUP BY (card C-2f, D-9 (e); card C-2i,
/// follow-up C-2f-F5; card C-2k, D-2; PG17's lexer and grammar,
/// `findTargetlistEntrySQL92`): the number is read through parentheses and
/// through each leading minus, as PG17's grammar keeps no node for
/// parentheses and folds each minus into an integer constant
/// (`doNegate`), so `(1)` is position 1 and `-(1)` position −1.
/// `Some(Ok(position))` for an int4, the minuses folded in; `Some(Err(..))`
/// for a number that is not an int4, 42601 `non-integer constant in ORDER
/// BY`, since PG17's lexer reads an integer past int4 as a float constant
/// and the minus keeps it one; `None` for every other item. An ORDER BY over
/// a body that is not one SELECT and a lone SELECT's ORDER BY and GROUP BY
/// read it; [`bare_constant`] tells the other constants of those clauses.
fn number_position(expr: &AExpr) -> Option<Result<i64, BindError>> {
    let mut node = expr;
    let mut negated = false;
    loop {
        match node {
            AExpr::Nested(inner) => node = inner,
            AExpr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => {
                negated = !negated;
                node = expr;
            }
            _ => break,
        }
    }
    let number = match as_value(node).map(|value| value_kind(&value.value)) {
        Some(ValueKind::Number(text, false)) => text,
        _ => return None,
    };
    // Before the minus: PG17's lexer reads the magnitude alone.
    Some(match number.parse::<i32>() {
        Ok(magnitude) => Ok(if negated {
            -i64::from(magnitude)
        } else {
            i64::from(magnitude)
        }),
        Err(_) => Err(BindError::NonIntegerOrderBy),
    })
}

/// Whether a parse-tree expression is a bare constant that is no number item
/// of ORDER BY or GROUP BY (§2.6; card C-2k, D-2): a string constant, NULL,
/// TRUE or FALSE, the parse tree's own literal, read through parentheses, of
/// which PG17's grammar keeps no node. A sign is read through for a number
/// alone ([`number_position`], PG17's `doNegate`): over a string, NULL or a
/// boolean a sign is an operator call, so the item is an expression (verdict
/// C-2k, R3). PG17's `findTargetlistEntrySQL92` takes such an item for a
/// position and fails with 42601, `non-integer constant in ORDER BY` or `… in
/// GROUP BY`. False for a number, which is `number_position`'s; for a signed
/// string, NULL or boolean; for a placeholder, which is no constant; for a
/// typed literal, which is a cast, an expression; and for everything else.
fn bare_constant(expr: &AExpr) -> bool {
    let mut node = expr;
    while let AExpr::Nested(inner) = node {
        node = inner;
    }
    matches!(
        as_value(node).map(|value| &value.value),
        Some(Value::SingleQuotedString(_) | Value::Null | Value::Boolean(_))
    )
}

/// The attribute number of the output column at `position`, from 0. No query
/// has more columns than [`MAX_TARGET_LIST`], so a number past a `u16` is that
/// limit's refusal (card C-2m, D-5).
fn output_attno(position: usize) -> Result<u16, BindError> {
    u16::try_from(position + 1).map_err(|_| BindError::TargetListTooLong)
}

/// Refuse a query whose target list has more than [`MAX_TARGET_LIST`] entries
/// (54011; card C-2m, D-5): `body` and the ORDER BY keys bound over it, or an
/// operand of a set operation. A body in parentheses is the query in them, one
/// query with what is written over them (PG17 `insertSelectOptions`). A set
/// operation's operands were checked as each was bound.
///
/// Counted are the select list's entries, or a VALUES list's columns, and each
/// sort or group key that is an expression equal to none of them and to no
/// such key before it: PG17 appends it to the target list. The equalities are
/// looked for only where the entries and the keys together pass the limit.
fn check_target_list(body: &SetExpr, order_by: &[SortKey], table: &[Rte]) -> Result<(), BindError> {
    let (mut body, mut order_by) = (body, order_by);
    while let SetExpr::Query(query) = body {
        (body, order_by) = (&query.body, &query.order_by);
    }
    let (width, items, group_by): (usize, &[BoundItem], &[GroupKey]) = match body {
        SetExpr::Select(select) => (
            select.select_list.len(),
            &select.select_list,
            &select.group_by,
        ),
        SetExpr::Values(values) => (values.outputs.len(), &[], &[]),
        SetExpr::SetOperation { .. } | SetExpr::Query(_) => return Ok(()),
    };
    if width > MAX_TARGET_LIST {
        return Err(BindError::TargetListTooLong);
    }
    let group_keys = group_by.iter().filter_map(|key| match key {
        GroupKey::Expr(expr) => Some(expr),
        GroupKey::SelectItem { .. } => None,
    });
    let sort_keys = order_by.iter().filter_map(|key| match &key.key {
        // A column of a VALUES list, which its entry is.
        OrderKey::Expr(expr) if is_output_column(expr) => None,
        OrderKey::Expr(expr) => Some(expr),
        OrderKey::SelectItem { .. } => None,
    });
    let keys: Vec<&Expr> = group_keys.chain(sort_keys).collect();
    if width + keys.len() <= MAX_TARGET_LIST {
        return Ok(());
    }
    let mut added: Vec<&Expr> = Vec::new();
    for key in keys {
        if items.iter().any(|item| item.expr.same_as(key, table))
            || added.iter().any(|before| before.same_as(key, table))
        {
            continue;
        }
        added.push(key);
        if width + added.len() > MAX_TARGET_LIST {
            return Err(BindError::TargetListTooLong);
        }
    }
    Ok(())
}

/// Whether an ORDER BY key over a VALUES list or a set operation is one of its
/// output columns, which is of no range-table entry (card C-2m).
fn is_output_column(expr: &Expr) -> bool {
    matches!(
        expr.head,
        Head::Column {
            rte: usize::MAX,
            ..
        }
    )
}

/// The name an ORDER BY or GROUP BY item is, when it is a bare name (§2.6),
/// read through parentheses, of which PG17's grammar keeps no node (card C-2t,
/// D-1). A qualified name is an expression.
fn bare_name(expr: &AExpr) -> Option<&Ident> {
    let mut node = expr;
    while let AExpr::Nested(inner) = node {
        node = inner;
    }
    match node {
        AExpr::Identifier(id) => Some(id),
        _ => None,
    }
}

impl Binder<'_> {
    /// Bind a query (docs/C-2-binder.md §4's queries): a statement's own, or a
    /// subquery's, in FROM or in an expression.
    pub(crate) fn bind_query(&mut self, query: &Query) -> Result<BoundQuery, BindError> {
        self.bind_whole_query(query, true)
    }

    /// Bind an INSERT's source query (§3.8): as [`Binder::bind_query`], but an
    /// output left unknown stays unknown, for the target column's type (card
    /// C-2n, D-5; PG17 `transformInsertStmt` clears `p_resolve_unknowns`).
    pub(crate) fn bind_source_query(&mut self, query: &Query) -> Result<BoundQuery, BindError> {
        self.bind_whole_query(query, false)
    }

    /// A query that is no operand and no parenthesized body; `resolve` is
    /// [`Binder::resolve_unknowns`] for it.
    fn bind_whole_query(&mut self, query: &Query, resolve: bool) -> Result<BoundQuery, BindError> {
        // A subquery's output expressions are its own select list's, whatever
        // clause the expression around it is bound in: one written in RETURNING
        // is RETURNING's only at its own level, so an aggregate in a subquery of
        // RETURNING is the subquery's and binds, as PG17's is its query's (§2.6;
        // card C-2k, D-4).
        let saved = std::mem::replace(&mut self.output_clause, Clause::SelectList);
        let bound = self.bind_query_with(query, resolve);
        self.output_clause = saved;
        let bound = bound?;
        // After every fault of this query's own, before the query around it
        // goes on (PG17's `free_parsestate`; card C-2m, D-5).
        check_target_list(&bound.body, &bound.order_by, &self.rte)?;
        Ok(bound)
    }

    /// [`Binder::bind_query`], with `resolve`, whether the query resolves its
    /// unknown outputs at its end (card C-2n, D-5).
    fn bind_query_with(&mut self, query: &Query, resolve: bool) -> Result<BoundQuery, BindError> {
        // Whether a query resolves its outputs' unknowns is its own, whatever its neighbour is.
        // It binds without the refusal an enclosing ORDER BY expression carries: a
        // subquery of that expression is any other query, and its aggregates are its own
        // (card C-2e, follow-up C-2d-F3).
        let saved = std::mem::replace(&mut self.resolve_unknowns, resolve);
        let saved_refusal = self.order_refusal.take();
        let bound = self.bind_query_inner(query);
        self.order_refusal = saved_refusal;
        self.resolve_unknowns = saved;
        bound
    }

    /// The queries of nested parentheses are one query to PG17, whose
    /// `insertSelectOptions` puts each clause written over the parentheses
    /// into the query in them. So the body in the innermost is bound once, and
    /// then the clauses of all of them in one query's order, wherever each is
    /// written: ORDER BY, OFFSET, LIMIT or FETCH, the locks (card C-2n, D-4 and
    /// item 9). In the bound statement each clause but ORDER BY, which is the
    /// innermost query's, stays on the query it is written on.
    fn bind_query_inner(&mut self, query: &Query) -> Result<BoundQuery, BindError> {
        // The queries, the outermost first, and the body that is no query.
        let mut chain = vec![query];
        let mut written = query.body.as_ref();
        while let ASetExpr::Query(inner) = written {
            chain.push(inner);
            written = inner.body.as_ref();
        }
        // A second ORDER BY, OFFSET or LIMIT written over the parentheses of
        // one SELECT is 42601 (PG17 `insertSelectOptions`; §2.6; card C-2k,
        // D-3). Read on the parse tree, before the body is bound, so that it
        // comes before a fault of the body's binding ([`second_clause`]; card
        // C-2k, T-12).
        if let Some(error) = second_clause(&chain) {
            return Err(error);
        }
        // The one ORDER BY, which the body is bound with (§2.6; card C-2f, D-9 (a)).
        let given: Option<&[OrderByExpr]> =
            match chain.iter().find_map(|held| held.order_by.as_ref()) {
                Some(order) => match &order.kind {
                    sqlparser::ast::OrderByKind::Expressions(items) => Some(items),
                    sqlparser::ast::OrderByKind::All(_) => {
                        return Err(not_supported("ORDER BY ALL"));
                    }
                },
                None => None,
            };
        // A clause this query holds over a body that is a set operation, through
        // parentheses, is refused before the body is bound (§4; card C-2d,
        // follow-up C-2c-F3): PG17's `transformSetOperationStmt` checks it
        // before `transformSetOperationTree` transforms an operand.
        if matches!(written, ASetExpr::SetOperation { .. }) {
            refuse_first_lock(&chain)?;
        }
        let mut body = self.bind_set_expr(written, given)?;
        // Taken after every body, so that no other query finds it (card C-2p, D-2).
        let closed = self.closed_level.take();
        // A body that is not one SELECT: ORDER BY sees only the output columns (§2.6).
        let mut order_by = Vec::new();
        if let SetExpr::Select(select) = &mut body {
            order_by = std::mem::take(&mut select.order_by);
        } else {
            // A set operation refuses its ORDER BY once every item is bound, so a later
            // item's own fault comes first (card C-2t, D-4; PG17
            // `transformSetOperationStmt`).
            let mut refused = None;
            for item in given.unwrap_or_default() {
                order_by.push(self.bind_output_order(&body, item, &mut refused)?);
            }
            if let Some(refusal) = refused {
                return Err(refusal);
            }
        }
        // From here on each query's clauses beside it, the innermost query first.
        let mut queries: Vec<(&Query, BoundQuery)> = chain
            .into_iter()
            .rev()
            .map(|held| (held, empty_query()))
            .collect();
        // OFFSET and LIMIT are bound with the query's own scope open (card C-2p, D-2;
        // PG17 `transformLimitClause`): the SELECT's level again, or a VALUES
        // list's columns. A set operation has none: its level is empty, so that its
        // counts see the outer queries only, and no outer query's column is taken for
        // one of its own (card C-2u, rework R1).
        let scope = if queries.iter().any(|(held, _)| has_count(held)) {
            match &body {
                SetExpr::Select(_) => closed,
                body => Some(Level {
                    items: Vec::new(),
                    names: Vec::new(),
                    has_aggregate: false,
                    outputs: match body {
                        SetExpr::Values(values) => values.outputs.clone(),
                        _ => Vec::new(),
                    },
                    place: None,
                }),
            }
        } else {
            None
        };
        let own = scope.map(|level| {
            self.levels.push(level);
            self.level()
        });
        let counted = self.bind_counts(&mut queries, own);
        // The level is closed on every path out, the error paths too.
        if own.is_some() {
            self.pop_level();
        }
        counted?;
        // The query's own step (card C-2n, D-5): an output of its SELECT still
        // unknown is text. A VALUES list's outputs and a set operation's are typed
        // already (§3.6).
        if self.resolve_unknowns
            && let SetExpr::Select(select) = &mut body
        {
            let select = select.as_mut();
            self.resolve_items(&mut select.select_list, &mut select.outputs)?;
        }
        // The row-locking clauses (§4), after every OFFSET and LIMIT, one written
        // over the parentheses included (card C-2n, item 9). Over a body that is a
        // set operation the first was refused above, before the body was bound
        // (card C-2d, follow-up C-2c-F3). Each is checked against the body, then
        // locks every input of the level's FROM items, or the one OF names; a FROM
        // subquery has it pushed down the same way, so that a relation is locked in
        // the query that owns it (PG17 `transformLockingClause` and the planner's
        // push-down).
        for (held, bound) in &mut queries {
            for lock in &held.locks {
                self.bind_lock(&body, lock, &mut bound.locks)?;
            }
        }
        // The last step, as in PG17's `transformSelectStmt` (card C-2v).
        if let SetExpr::Select(select) = &body {
            self.check_grouping(select, &order_by)?;
        }
        // Each query's body is the query in its parentheses.
        let mut nested: Option<BoundQuery> = None;
        for (_, mut bound) in queries {
            bound.body = match nested.take() {
                None => std::mem::replace(&mut body, empty_query().body),
                Some(inner) => SetExpr::Query(Box::new(inner)),
            };
            bound.outputs = set_outputs(&bound.body).to_vec();
            bound.order_by = std::mem::take(&mut order_by);
            nested = Some(bound);
        }
        // The chain holds `query` at least.
        nested.ok_or(BindError::NoStatement(usize::MAX))
    }

    /// Bind the OFFSET and LIMIT counts of one query's chain of parentheses, the
    /// innermost query first, each onto the query it is written on. `own` is the
    /// index of the query's own level, open where a count is written (card C-2p, D-2).
    fn bind_counts(
        &mut self,
        queries: &mut [(&Query, BoundQuery)],
        own: Option<usize>,
    ) -> Result<(), BindError> {
        // OFFSET, then LIMIT or FETCH (§3.7), the order PG17's
        // `transformSelectStmt` takes them in (card C-2n, D-4).
        for (held, bound) in &mut *queries {
            match &held.limit_clause {
                None => {}
                Some(sqlparser::ast::LimitClause::LimitOffset {
                    offset, limit_by, ..
                }) => {
                    if !limit_by.is_empty() {
                        return Err(not_supported("LIMIT BY"));
                    }
                    if let Some(offset) = offset {
                        bound.offset =
                            Some(self.bind_count(&offset.value, Clause::Offset, "OFFSET", own)?);
                    }
                }
                Some(sqlparser::ast::LimitClause::OffsetCommaLimit { .. }) => {
                    return Err(not_supported("LIMIT offset, count"));
                }
            }
        }
        for (held, bound) in &mut *queries {
            if let Some(sqlparser::ast::LimitClause::LimitOffset {
                limit: Some(limit), ..
            }) = &held.limit_clause
            {
                bound.limit = Some(self.bind_count(limit, Clause::Limit, "LIMIT", own)?);
            }
            if let Some(fetch) = &held.fetch {
                if fetch.percent {
                    return Err(not_supported("FETCH PERCENT"));
                }
                bound.with_ties = fetch.with_ties;
                bound.limit = Some(match &fetch.quantity {
                    // As if 1 were written (PG17's grammar; card C-2u, D-10).
                    None => {
                        let one = Head::Const {
                            text: Some("1".to_owned()),
                        };
                        let one = Expr::leaf(PgType::bare(types::INT4), one);
                        coerce::to_limit(self, one, "LIMIT")?
                    }
                    // FETCH's count is LIMIT's to PG17, its errors too (card C-2p, D-4).
                    Some(expr) => self.bind_count(expr, Clause::Limit, "LIMIT", own)?,
                });
            }
        }
        Ok(())
    }

    /// Bind one count of the clause named `words` (§3.7), in PG17's order
    /// (`transformLimitClause`; card C-2p, D-2): the expression, its coercion to
    /// bigint, and then the refusal of a column of the query itself, wherever the
    /// count holds it. An outer query's column stays.
    fn bind_count(
        &mut self,
        expr: &AExpr,
        clause: Clause,
        words: &'static str,
        own: Option<usize>,
    ) -> Result<Expr, BindError> {
        if let Some(level) = own.and_then(|own| self.levels.get_mut(own)) {
            level.place = Some(words);
        }
        // The entries the count adds to the range table are its subqueries'.
        let first_rte = self.rte.len();
        let bound = self.bind_expr(expr, clause)?;
        let bound = coerce::to_limit(self, bound, words)?;
        if let Some(own) = own {
            let entries = &self.rte[first_rte..];
            let (columns, _) = argument_levels(std::slice::from_ref(&bound), entries, own);
            if columns == Some(own) {
                return Err(BindError::LimitVariables(words));
            }
        }
        Ok(bound)
    }

    /// Bind one row-locking clause of a query over `body` (§4), its locks
    /// added to `locks`.
    fn bind_lock(
        &mut self,
        body: &SetExpr,
        lock: &LockClause,
        locks: &mut Vec<RowLock>,
    ) -> Result<(), BindError> {
        Self::check_lock(body, lock, true)?;
        let mode = match lock.lock_type {
            LockType::Update => LockMode::Update,
            LockType::Share => LockMode::Share,
        };
        let nonblock = match lock.nonblock {
            None => None,
            Some(sqlparser::ast::NonBlock::Nowait) => Some(NonBlock::Nowait),
            Some(sqlparser::ast::NonBlock::SkipLocked) => Some(NonBlock::SkipLocked),
        };
        let targets: Vec<usize> = match &lock.of {
            None => self.level_inputs(body),
            Some(name) => {
                let parts = crate::bind::name::object_name(name, &mut self.notices)?;
                // OF names an item by its exposed name alone (card C-2p, D-4).
                if parts.parts.len() != 1 {
                    return Err(BindError::LockNameQualified(lock_words(lock)));
                }
                let wanted = parts.parts[0].clone();
                match self
                    .lock_candidates(body)
                    .into_iter()
                    .find(|(_, exposed)| *exposed == wanted)
                {
                    None => {
                        return Err(BindError::LockRelationNotFound {
                            lock: lock_words(lock),
                            relation: wanted,
                        });
                    }
                    Some((rte, _)) => vec![rte],
                }
            }
        };
        for rte in targets {
            self.mark_lock(rte, mode, nonblock, false);
            self.lock_input(rte, locks, mode, nonblock, lock)?;
        }
        Ok(())
    }

    /// ORDER BY over a VALUES list or a set operation (§2.6): an output
    /// column's name or position; a number that is not an int4 is 42601;
    /// anything else is an expression over the body's output columns, bound
    /// for its own faults first and then: over a set operation, PG 17.11's
    /// 0A000 unless it is one output column; over a VALUES list, the sort
    /// key, an aggregate in it refused with §4's 0A000 (cards C-2e and
    /// C-2f, follow-ups C-2d-F3 and C-2e-F3).
    fn bind_output_order(
        &mut self,
        body: &SetExpr,
        item: &OrderByExpr,
        refused: &mut Option<BindError>,
    ) -> Result<SortKey, BindError> {
        let outputs = set_outputs(body);
        let position: i64 = match number_position(&item.expr) {
            Some(found) => found?,
            None => {
                // A bare name is folded once, whatever it turns out to name.
                let name = bare_name(&item.expr)
                    .map(|id| crate::bind::name::identifier(id, &mut self.notices));
                let mut named = outputs
                    .iter()
                    .enumerate()
                    .filter(|(_, output)| Some(&output.name) == name.as_ref());
                if let Some((place, output)) = named.next() {
                    // Two output columns of one name are two columns: 42702.
                    if named.next().is_some() {
                        return Err(BindError::AmbiguousOrderBy(output.name.clone()));
                    }
                    place as i64 + 1
                } else if bare_constant(&item.expr) {
                    // A constant that is no position is 42601 (§2.6; card C-2k, D-2).
                    return Err(BindError::NonIntegerOrderBy);
                } else {
                    // An expression over the body's output columns, in a level of its own whose one input they are (PG17's namespace for a set operation's and a VALUES list's ORDER BY; card C-2f, follow-up C-2e-F3).
                    let set_operation = matches!(body, SetExpr::SetOperation { .. });
                    let refusal = if set_operation {
                        BindError::SetOperationOrderBy
                    } else {
                        // A VALUES list, the one other body bound here: a parenthesized
                        // query's ORDER BY is its own (card C-2f, D-9 (a)).
                        not_supported("aggregates in the ORDER BY of VALUES")
                    };
                    self.levels.push(Level {
                        items: Vec::new(),
                        names: Vec::new(),
                        has_aggregate: false,
                        outputs: outputs.to_vec(),
                        place: None,
                    });
                    // The outputs level's index: the one an output column's reference
                    // carries as its level (`find_bare`; card C-2i, D-4).
                    let outputs_level = self.level();
                    let saved = self.order_refusal.replace(OrderRefusal {
                        error: refusal,
                        met: false,
                    });
                    // A name no output column has is an outer query's, if any's (card
                    // C-2t, D-4).
                    let bound = match &name {
                        Some(name) => self.find_bare(name, Clause::OrderBy),
                        None => self.bind_expr(&item.expr, Clause::OrderBy),
                    };
                    // The expression's binding leaves the refusal in place: a
                    // subquery of it saves it, clears it and restores it.
                    let refusal = self.order_refusal.take();
                    self.order_refusal = saved;
                    // An aggregate that a subquery of the expression placed in this
                    // level, over an output column of the body, belongs to the ORDER
                    // BY's own level (§2.6): the body's refusal is met (card C-2i, D-4).
                    let placed_here = self
                        .levels
                        .get(outputs_level)
                        .is_some_and(|level| level.has_aggregate);
                    // The level is closed on every path out, the error paths too.
                    self.pop_level();
                    let bound = bound?;
                    let Some(mut refusal) = refusal else {
                        return Err(BindError::NoStatement(usize::MAX));
                    };
                    refusal.met |= placed_here;
                    // One bare output column: a reference that is no relation's (rte
                    // `usize::MAX`), as a position's key is.
                    // Of this body's level: another VALUES list's, around it, is an outer
                    // query's column, which a set operation refuses (card C-2t, D-4).
                    // An output column under a cast that changes nothing keeps its
                    // place, so that no comparison looks its name up (card C-2t, D-5).
                    let place = match &bound.head {
                        Head::Column {
                            rte: usize::MAX,
                            attno,
                            ..
                        } if bound.var_level == outputs_level => usize::from(*attno).checked_sub(1),
                        _ => None,
                    };
                    // A fault of the expression's own comes first, wherever in it an
                    // aggregate is written; then the body's refusal. Else the bound
                    // expression is the sort key.
                    if let Some(refusal) = refusal.failure(set_operation, place.is_some()) {
                        // A set operation's waits for the items after this one.
                        if !set_operation {
                            return Err(refusal);
                        }
                        refused.get_or_insert(refusal);
                    }
                    // A key left unknown sorts as text (card C-2n, D-5).
                    let bound = self.unknown_to_text(bound)?;
                    return Ok(SortKey {
                        key: OrderKey::Expr(bound),
                        desc: is_desc(item),
                        nulls_first: item.options.nulls_first,
                        output: place,
                        numbered: Numbered::default(),
                    });
                }
            }
        };
        // A position less than 1 or past the outputs is 42P10 (card C-2f, D-9 (e)).
        let found = usize::try_from(position - 1)
            .ok()
            .and_then(|place| Some((place, outputs.get(place)?)));
        let Some((place, column)) = found else {
            return Err(BindError::OrderByPosition(position));
        };
        let expr = Expr::column(
            column.r#type,
            usize::MAX,
            // Its place, as `find_bare` numbers it: two outputs may have one name.
            output_attno(place)?,
            column.name.clone(),
            Clause::OrderBy,
            Expr::NO_LEVEL,
        );
        Ok(SortKey {
            key: OrderKey::Expr(expr),
            desc: is_desc(item),
            nulls_first: item.options.nulls_first,
            output: Some(place),
            numbered: Numbered::default(),
        })
    }

    /// §4's restrictions on a row-locking clause, each naming its own clause
    /// (PG17 `CheckSelectLocking`: a set operation, DISTINCT, GROUP BY,
    /// HAVING, then the aggregates), on the one SELECT the body is through
    /// the parentheses of nested queries; a set operation is refused at any
    /// such depth. It reads the body as bound, so a fault of binding is
    /// reported first (T-8), for every restriction but the set operation's:
    /// a query's own clause over a set operation is refused before the body
    /// is bound (card C-2d, follow-up C-2c-F3), and a FROM subquery's pushed
    /// clause is checked here alike. A VALUES body is refused for a query's own
    /// clause only (PG17 `transformValuesClause`; card C-2f, D-6).
    fn check_lock(body: &SetExpr, lock: &LockClause, own: bool) -> Result<(), BindError> {
        let word = lock_words(lock);
        let denied = |what: &'static str| BindError::LockNotAllowed { lock: word, what };
        let mut body = body;
        let select = loop {
            match body {
                SetExpr::Select(select) => break Some(select.as_ref()),
                SetExpr::Query(query) => body = &query.body,
                SetExpr::SetOperation { .. } => {
                    return Err(denied("UNION/INTERSECT/EXCEPT"));
                }
                SetExpr::Values(_) if own => return Err(BindError::LockOnValues { lock: word }),
                SetExpr::Values(_) => break None,
            }
        };
        if let Some(select) = select {
            if select.distinct {
                return Err(denied("DISTINCT clause"));
            }
            if !select.group_by.is_empty() {
                return Err(denied("GROUP BY clause"));
            }
            if select.having.is_some() {
                return Err(denied("HAVING clause"));
            }
            if select.has_aggregate {
                return Err(denied("aggregate functions"));
            }
        }
        Ok(())
    }

    /// An operand of a set operation holds no locking clause of its own (§4;
    /// PG 17.11 `transformSetOperationTree` refuses a clause written in a
    /// parenthesized arm as it refuses one written after the operation,
    /// observed by card C-2b, `x3`; card C-2c, follow-up C-2a-F6): 0A000 `%s
    /// is not allowed with UNION/INTERSECT/EXCEPT`, `%s` the clause's word.
    /// Read on the parse tree, before the operand is bound, so that it comes
    /// before a fault of the operand's binding; only the clause the operand
    /// itself holds, through the parentheses of nested queries, by iteration
    /// (B6). A clause a FROM subquery or an expression subquery inside the
    /// operand holds is that query's own, and binds as any other (card C-2c,
    /// Limit 7); a clause of a set operation inside the operand is refused
    /// when that operation is bound.
    /// Of clauses over and inside nested parentheses, the innermost query's
    /// first is named ([`refuse_first_lock`]; card C-2n, item 9).
    fn refuse_operand_lock(operand: &ASetExpr) -> Result<(), BindError> {
        let mut chain = Vec::new();
        let mut operand = operand;
        while let ASetExpr::Query(query) = operand {
            chain.push(query.as_ref());
            operand = query.body.as_ref();
        }
        refuse_first_lock(&chain)
    }

    /// The inputs of a query level's FROM items, in FROM order, each once: an
    /// item's are its first relation's and those of each of its joins, a
    /// parenthesized join's on the right of a join included, read from the
    /// entry of the item's last join, which covers them all (card C-2d,
    /// follow-up C-2c-F1). An input is a relation, a FROM subquery or a VALUES
    /// list, never a join (§4: PG17 locks the relations of the level and
    /// pushes the clause into its subqueries).
    fn level_inputs(&self, body: &SetExpr) -> Vec<usize> {
        let Some(select) = the_select(body) else {
            return Vec::new();
        };
        let mut inputs = Vec::new();
        for item in &select.from {
            // The item's last join takes the item so far as its left input,
            // so its entry's tree holds every input of the item, the base
            // first; an item with no join is its base. Walking each join of
            // the list would give a spliced join's inputs twice.
            let entry = item.joins.last().map_or(item.base, |join| join.rte);
            self.push_inputs(entry, true, &mut inputs);
        }
        inputs
    }

    /// The relations an entry brings to its FROM item: both inputs of a
    /// join entry that is wholly new (`with_left`), else its right input
    /// alone, a join nested there likewise; any other entry is the input.
    /// By iteration (B6).
    fn push_inputs(&self, rte: usize, with_left: bool, inputs: &mut Vec<usize>) {
        let mut stack = vec![(rte, with_left)];
        while let Some((rte, with_left)) = stack.pop() {
            if let RteKind::Join { left, right, .. } = &self.rte[rte].kind {
                let mut fresh: Vec<(usize, bool)> = Vec::with_capacity(2);
                if with_left {
                    fresh.push((*left, true));
                }
                fresh.push((*right, true));
                stack.extend(fresh.into_iter().rev());
            } else {
                inputs.push(rte);
            }
        }
    }

    /// What OF can name at a query level (§4): the level's inputs by the
    /// names they are referenced by (§2.4), a subquery's or a VALUES list's
    /// being its alias.
    fn lock_candidates(&self, body: &SetExpr) -> Vec<(usize, String)> {
        self.level_inputs(body)
            .into_iter()
            .filter_map(|rte| self.rte[rte].exposed.clone().map(|exposed| (rte, exposed)))
            .collect()
    }

    /// Mark the entry `rte` as locked by its query, for the comparison of two subqueries
    /// (card C-2s, D-9): a relation or a FROM subquery, with the strongest lock asked
    /// for so far (PG17 `applyLockingClause`). `pushed`: from a level above.
    fn mark_lock(&mut self, rte: usize, mode: LockMode, nonblock: Option<NonBlock>, pushed: bool) {
        let strength = |mode: LockMode| match mode {
            LockMode::KeyShare => 0,
            LockMode::Share => 1,
            LockMode::NoKeyUpdate => 2,
            LockMode::Update => 3,
        };
        let wait = |nonblock: Option<NonBlock>| match nonblock {
            None => 0,
            Some(NonBlock::SkipLocked) => 1,
            Some(NonBlock::Nowait) => 2,
        };
        let entry = &mut self.rte[rte];
        if !matches!(
            entry.kind,
            RteKind::Relation { .. } | RteKind::Subquery { .. }
        ) {
            return;
        }
        match &mut entry.written.lock {
            Some(mark) => {
                if strength(mode) > strength(mark.mode) {
                    mark.mode = mode;
                }
                if wait(nonblock) > wait(mark.nonblock) {
                    mark.nonblock = nonblock;
                }
                mark.pushed &= pushed;
            }
            none => {
                *none = Some(LockMark {
                    mode,
                    nonblock,
                    pushed,
                    place: self.lock_marks,
                });
                self.lock_marks += 1;
            }
        }
    }

    /// Lock one input of a query level for a row-locking clause (§4): a
    /// relation takes the lock; a FROM subquery has it pushed down; a VALUES
    /// list locks nothing, named by OF or reached without it.
    fn lock_input(
        &mut self,
        rte: usize,
        locks: &mut Vec<RowLock>,
        mode: LockMode,
        nonblock: Option<NonBlock>,
        lock: &LockClause,
    ) -> Result<(), BindError> {
        match &self.rte[rte].kind {
            RteKind::Relation { .. } => locks.push(RowLock {
                mode,
                rte,
                nonblock,
            }),
            RteKind::Subquery { .. } => self.push_lock(rte, mode, nonblock, lock)?,
            RteKind::Join { .. } | RteKind::Values | RteKind::Excluded { .. } => {}
        }
        Ok(())
    }

    /// Push a row-locking clause into a FROM subquery (§4; PG17 pushes the
    /// lock down to its base relations): §4's restrictions are checked on
    /// the subquery's own body, then each of its inputs is locked as the
    /// level's own are, its subqueries included, and the locks are recorded
    /// in the subquery's query. The subquery is out of its entry meanwhile,
    /// since its inputs' entries are read.
    fn push_lock(
        &mut self,
        rte: usize,
        mode: LockMode,
        nonblock: Option<NonBlock>,
        lock: &LockClause,
    ) -> Result<(), BindError> {
        let RteKind::Subquery { query } = &mut self.rte[rte].kind else {
            return Ok(());
        };
        let mut subquery = std::mem::replace(query.as_mut(), empty_query());
        let result = self.lock_subquery(&mut subquery, mode, nonblock, lock);
        if let RteKind::Subquery { query } = &mut self.rte[rte].kind {
            **query = subquery;
        }
        result
    }

    /// [`Binder::push_lock`]'s work on the subquery taken out of its entry.
    fn lock_subquery(
        &mut self,
        subquery: &mut BoundQuery,
        mode: LockMode,
        nonblock: Option<NonBlock>,
        lock: &LockClause,
    ) -> Result<(), BindError> {
        Self::check_lock(&subquery.body, lock, false)?;
        for input in self.level_inputs(&subquery.body) {
            self.mark_lock(input, mode, nonblock, true);
            self.lock_input(input, &mut subquery.locks, mode, nonblock, lock)?;
        }
        Ok(())
    }

    /// Bind a query body, a chain of set operations included (§3.6). The
    /// query's ORDER BY items are the leftmost operand's only when that
    /// operand is the whole body: a set operation's operands are bound without
    /// them, and `bind_output_order` binds them once (card C-2e, follow-up
    /// C-2d-F3).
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
                    // The leftmost operand is one when the chain has a step.
                    if !steps.is_empty() {
                        Self::refuse_operand_lock(other)?;
                    }
                    // An operand of a set operation keeps its unknowns for the common
                    // type (§3.6): it has no step of its own that resolves them, which
                    // is the whole query's (`bind_query_inner`; card C-2n, D-5).
                    // The leftmost operand takes the query's ORDER BY items only when it
                    // is the whole body: bound in an arm's level they were bound twice,
                    // and `bind_output_order` binds them once (card C-2e, follow-up C-2d-F3).
                    let own_items = steps.is_empty().then_some(order_items).flatten();
                    let bound = self.bind_set_leaf(other, own_items)?;
                    // An operand is a query of its own, whose target list is
                    // checked before the next is bound (card C-2m, D-5); a
                    // whole body's is, once its query is bound.
                    if !steps.is_empty() {
                        self.check_operand(&bound)?;
                    }
                    break bound;
                }
            }
        };
        if steps.is_empty() {
            return Ok(first);
        }
        steps.reverse();
        // The outputs of the steps so far: the leftmost operand's names, and no relation's
        // columns, since a set operation's column is none (PG17 `resorigtbl` 0; card C-2z).
        let mut outputs = set_outputs(&first).to_vec();
        for output in &mut outputs {
            (output.relation, output.attno) = (None, None);
        }
        let mut rest: Vec<SetOp> = Vec::with_capacity(steps.len());
        for (op, quantifier, right) in steps {
            // Each right operand is checked before it is bound, as the leftmost was.
            Self::refuse_operand_lock(right)?;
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
            let mut right = self.bind_set_leaf(right, None)?;
            self.check_operand(&right)?;
            let right_types: Vec<PgType> = set_outputs(&right).iter().map(|o| o.r#type).collect();
            if outputs.len() != right_types.len() {
                return Err(BindError::SetOperationColumnCount(
                    operator_name(op).to_owned(),
                ));
            }
            // Column by column, the common type and then the two sides' conversions to it, so
            // that a column's fault comes before the next one's (PG17
            // `transformSetOperationTree`; card C-2v). A conversion stands in the step, over
            // the side's rows, and no operand is looked at again: PG17 does not change a
            // child's expression either, and its planner converts the child's output
            // (`generate_setop_tlist`; card C-2z). An output still unknown is an operand's
            // own constant or parameter, which takes the type where it stands; the result
            // of a step is typed.
            let mut common = Vec::with_capacity(outputs.len());
            let mut left_casts = Vec::with_capacity(outputs.len());
            let mut right_casts = Vec::with_capacity(outputs.len());
            for (at, (output, r)) in outputs.iter_mut().zip(right_types).enumerate() {
                let l = output.r#type;
                let ty = common_type(self, &[l, r], operator_name(op))?;
                left_casts.push(self.convert_operand(&mut first, at, l, ty, op)?);
                right_casts.push(self.convert_operand(&mut right, at, r, ty, op)?);
                output.r#type = ty;
                common.push(ty);
            }
            rest.push(SetOp {
                operator,
                all,
                right: Box::new(right),
                // The step's common type of each output column (§5.1's equality of a
                // step that is not UNION ALL; card C-2h, D-3).
                common_types: common,
                left_casts,
                right_casts,
            });
        }
        Ok(SetExpr::SetOperation {
            first: Box::new(first),
            rest,
            outputs,
        })
    }

    /// The conversion of the column `at` of one side of a step, of type `from`, to the
    /// step's common type (card C-2z). An unknown column is an operand's own item, which
    /// takes the type in its list; `operand` is read for such a one alone.
    fn convert_operand(
        &mut self,
        operand: &mut SetExpr,
        at: usize,
        from: PgType,
        ty: PgType,
        op: &SetOperator,
    ) -> Result<Option<OutputCast>, BindError> {
        let failure = Failure::Common(operator_name(op).to_owned());
        if !from.is_unknown() {
            return coerce::conversion(self, from, ty, &failure);
        }
        type_unknown_item(operand, at, &mut |expr| {
            coerce::coerce(self, expr, ty, Context::Implicit, &failure)
        })?;
        Ok(None)
    }

    /// The end of an operand of a set operation, a query of its own: the grouping check of
    /// a bare SELECT (card C-2v; one in parentheses had its own) and its target list.
    fn check_operand(&mut self, operand: &SetExpr) -> Result<(), BindError> {
        if let SetExpr::Select(select) = operand {
            self.check_grouping(select, &[])?;
        }
        check_target_list(operand, &[], &self.rte)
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
                    .map(|i| {
                        // The column's type: its OID, and the one typmod every row's
                        // coerced expression shares, else none: an unknown row's is of
                        // none, and so is a converted row's (PG17 `select_common_typmod`
                        // over the coerced rows; card C-2f, D-4).
                        let first = rows
                            .first()
                            .map(|row| row[i].ty)
                            .unwrap_or_else(types::unknown);
                        let typmod = if rows.iter().all(|row| row[i].ty.typmod == first.typmod) {
                            first.typmod
                        } else {
                            -1
                        };
                        OutputColumn {
                            name: format!("column{}", i + 1),
                            r#type: PgType {
                                oid: first.oid,
                                typmod,
                            },
                            relation: None,
                            attno: None,
                        }
                    })
                    .collect();
                Ok(SetExpr::Values(BoundValues { rows, outputs }))
            }
            // A parenthesized operand of a set operation: a body that is a query's
            // own is reached through its parentheses (`bind_query_inner`). Its
            // unknown outputs are for the set operation's common type (card C-2n,
            // D-5).
            ASetExpr::Query(query) => {
                let bound = self.bind_query_with(query, false)?;
                Ok(SetExpr::Query(Box::new(bound)))
            }
            // A right operand that INTERSECT makes a set operation is the parenthesized
            // one (card C-2y, D-1).
            ASetExpr::SetOperation { .. } => {
                let body = self.bind_set_expr(node, None)?;
                let outputs = set_outputs(&body).to_vec();
                Ok(SetExpr::Query(Box::new(BoundQuery {
                    body,
                    outputs,
                    ..empty_query()
                })))
            }
            ASetExpr::Table(_) => Err(not_supported("TABLE")),
            ASetExpr::Insert(_)
            | ASetExpr::Update(_)
            | ASetExpr::Delete(_)
            | ASetExpr::Merge(_) => Err(not_supported("data-modifying queries")),
        }
    }

    /// A VALUES list used as a query: each column takes one type over every row
    /// (§3.6), text when it is unknown in every row, wherever the list stands (card
    /// C-2n, D-5).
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
                // A DEFAULT item is INSERT's row path's alone: a VALUES list bound as
                // a query refuses it, wherever it is written (PG17
                // `transformExprRecurse` on a `SetToDefault`; card C-2f, D-7).
                if is_default(expr) {
                    return Err(BindError::DefaultNotAllowed);
                }
                bound.push(self.bind_expr(expr, Clause::Values)?);
            }
            bound_rows.push(bound);
        }
        // Column by column: the column's common type, text when every row's is
        // unknown, then each row's coercion to it from the first row on, before
        // the next column's type is looked for. So the first column a parameter
        // stands in types it (PG17 `transformValuesClause`; card C-2n, D-5).
        for column in 0..width {
            let types_in: Vec<PgType> = bound_rows.iter().map(|row| row[column].ty).collect();
            let common = common_type(self, &types_in, "VALUES")?;
            for row in &mut bound_rows {
                let moved = std::mem::replace(&mut row[column], Expr::placeholder());
                row[column] = coerce::coerce(
                    self,
                    moved,
                    PgType::bare(common.oid),
                    Context::Implicit,
                    &Failure::Implicit,
                )?;
            }
        }
        Ok(bound_rows)
    }

    /// A SELECT: one query level, bound in PG 17.11's order (card C-2n, D-4): FROM, the
    /// select list, WHERE, HAVING, ORDER BY, GROUP BY, DISTINCT; OFFSET and LIMIT
    /// are the query's ([`Binder::bind_query_inner`]), which are bound with this level
    /// open again: it is left in [`Binder::closed_level`] (card C-2p, D-2).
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
        // The select list (§2.5), from left to right, a wildcard in its place: before
        // every other clause but FROM, as PG17's `transformSelectStmt` has it
        // (card C-2n, D-4). An item left unknown stays so until a clause below or the
        // query's end makes it text (D-5).
        let written = ast_items_public(&select.projection);
        let mut select_list = Vec::with_capacity(written.len());
        let mut outputs = Vec::with_capacity(written.len());
        let mut projections = Projections::default();
        // Whether each item holds an aggregate of this level is read off the
        // level's flag, cleared before each projection and at the end the OR of all.
        let mut has_aggregate = self.levels[level].has_aggregate;
        for (item, (expr, alias)) in select.projection.iter().zip(&written) {
            self.levels[level].has_aggregate = false;
            self.bind_select_item(item, *expr, *alias, &mut select_list, &mut outputs)?;
            let held = self.levels[level].has_aggregate;
            has_aggregate |= held;
            projections.aggregates.resize(select_list.len(), held);
        }
        self.levels[level].has_aggregate = has_aggregate;
        // WHERE (§3.7).
        let where_clause = match &select.selection {
            None => None,
            Some(expr) => {
                let bound = self.bind_expr(expr, Clause::Where)?;
                Some(coerce::to_boolean(self, bound, "WHERE")?)
            }
        };
        // HAVING.
        let having = match &select.having {
            None => None,
            Some(expr) => {
                let bound = self.bind_expr(expr, Clause::Having)?;
                Some(coerce::to_boolean(self, bound, "HAVING")?)
            }
        };
        // ORDER BY (§2.6): a bare name an output column's name first. With DISTINCT each
        // expression must be one of the select list, as the list stands when the
        // expression is bound: a later key or GROUP BY may still make an unknown item
        // text (card C-2x, D-4; PG17 marks the entry `resjunk` there).
        let distinct = matches!(select.distinct, Some(Distinct::Distinct));
        let mut unlisted = false;
        let mut order_by = Vec::new();
        if let Some(items) = order_items {
            for item in items {
                let key =
                    self.bind_order_by(&mut projections, &mut select_list, &mut outputs, item)?;
                unlisted = unlisted
                    || distinct
                        && matches!(&key, OrderKey::Expr(key) if !select_list
                        .iter()
                        .any(|entry| entry.expr.same_as(key, &self.rte)));
                order_by.push(SortKey {
                    key,
                    desc: is_desc(item),
                    nulls_first: item.options.nulls_first,
                    output: None,
                    numbered: Numbered::default(),
                });
            }
        }
        // GROUP BY (§2.6). An item by position or by an output column's name
        // is a select item, which the select list bound above, once, and PG17
        // does not transform it again: `findTargetlistEntrySQL92` gives the
        // targetlist entry, which the group clause shares. So the item is the
        // group key itself: `group_by` holds a reference to it, by its place in
        // the select list, and no second copy of the binding (card C-2l). The
        // copy made each grouped level of a tower of `(SELECT … GROUP BY 1)` hold
        // the level below twice, 2^depth nodes of a statement linear in its
        // text (917,498 at depth 16, 14,680,058 at depth 20: verdict C-2i's
        // ESCALATE E1), and every walk over the statement walked them all.
        let group_by_exprs: &[AExpr] = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => exprs,
            GroupByExpr::All(_) => &[],
        };
        let mut group_by = Vec::new();
        let mut group_columns = Vec::new();
        for expr in group_by_exprs {
            let key = self.bind_group_by(expr, &mut projections, &mut select_list, &mut outputs)?;
            // A key that is a plain column, a select item's expression or an
            // expression of GROUP BY's own, is a grouping column. The item is
            // read as bound here (a later coercion of the output stands above
            // it, §3.6, §3.8; card C-2l).
            let bound = match &key {
                GroupKey::SelectItem { item, .. } => select_list.get(*item).map(|item| &item.expr),
                GroupKey::Expr(expr) => Some(expr),
            };
            if let Some(Head::Column { rte, attno, .. }) = bound.map(|bound| &bound.head) {
                group_columns.push((*rte, *attno));
            }
            group_by.push(key);
        }
        // DISTINCT, after GROUP BY (card C-2n, D-4): an ORDER BY expression is one of
        // the select list (§2.6; a reference is in it as it stands), and then
        // every item still unknown is text (D-5).
        if distinct {
            if unlisted {
                return Err(BindError::DistinctOrderBy);
            }
            self.resolve_items(&mut select_list, &mut outputs)?;
        }
        let has_aggregate = self.levels[level].has_aggregate;
        // The joins go into the statement; what a name can reach stays in the level,
        // for the query's OFFSET and LIMIT (card C-2p, D-2).
        let from = self.levels[level]
            .items
            .iter_mut()
            .map(|item| FromItem {
                base: item.base,
                joins: std::mem::take(&mut item.joins),
            })
            .collect();
        self.closed_level = self.levels.pop().map(|level| Level {
            has_aggregate: false,
            ..level
        });
        Ok(BoundSelect {
            from,
            where_clause,
            group_numbers: vec![Numbered::default(); group_by.len()],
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
    /// output column's name; an integer an output column's position, a
    /// wildcard's columns counted (card C-2m). An item that is an output column
    /// is a reference to its select item, which the select list bound before
    /// GROUP BY ([`GroupKey::SelectItem`]; card C-2l; card C-2n, D-4). Anything
    /// else is an expression of GROUP BY's own.
    fn bind_group_by(
        &mut self,
        expr: &AExpr,
        projections: &mut Projections,
        select_list: &mut [BoundItem],
        outputs: &mut [OutputColumn],
    ) -> Result<GroupKey, BindError> {
        if let Some(position) = number_position(expr) {
            // A number that is not an int4 is no position of GROUP BY either:
            // its 42601 names GROUP BY.
            let position = match position {
                Ok(position) => position,
                Err(BindError::NonIntegerOrderBy) => return Err(BindError::NonIntegerGroupBy),
                Err(other) => return Err(other),
            };
            // A position of 1 or more; its output column's place is one less.
            let place = if position >= 1 {
                usize::try_from(position - 1).ok()
            } else {
                None
            }
            .filter(|place| *place < select_list.len());
            let Some(place) = place else {
                return Err(BindError::GroupByPosition(position));
            };
            return self.group_item(place, projections, select_list, outputs);
        }
        if let Some(id) = bare_name(expr) {
            let name = crate::bind::name::identifier(id, &mut self.notices);
            // A column of the query's own level first, then an output column's name,
            // then an outer query's column (PG17's `colNameToVar`, local only).
            if let Some(found) = self.find_bare_at(self.level(), &name, Clause::GroupBy)? {
                return Ok(GroupKey::Expr(found));
            }
            return match self.output_named(&name, projections, select_list, outputs) {
                Err(()) => Err(BindError::AmbiguousGroupBy(name)),
                Ok(Some(place)) => self.group_item(place, projections, select_list, outputs),
                Ok(None) => self.find_bare(&name, Clause::GroupBy).map(GroupKey::Expr),
            };
        }
        if bare_constant(expr) {
            return Err(BindError::NonIntegerGroupBy);
        }
        let bound = self.bind_expr(expr, Clause::GroupBy)?;
        self.own_key(bound, select_list, outputs)
            .map(GroupKey::Expr)
    }

    /// The select item an output column of that name is (§2.6; card C-2t, D-3), a
    /// wildcard's columns among them: the first, where every other of the name is
    /// the same expression as it stands now, and `Err` where one is not (PG17
    /// `findTargetlistEntrySQL92`).
    fn output_named(
        &self,
        name: &str,
        projections: &mut Projections,
        select_list: &[BoundItem],
        outputs: &[OutputColumn],
    ) -> Result<Option<usize>, ()> {
        if let Some(place) = projections.named.get(name) {
            return Ok(Some(*place));
        }
        let mut named = outputs
            .iter()
            .zip(select_list)
            .enumerate()
            .filter(|(_, (output, _))| output.name == name)
            .map(|(place, (_, item))| (place, &item.expr));
        let Some((place, first)) = named.next() else {
            return Ok(None);
        };
        if !named.all(|(_, other)| first.same_as(other, &self.rte)) {
            return Err(());
        }
        if !first.ty.is_unknown() {
            projections.named.insert(name.to_owned(), place);
        }
        Ok(Some(place))
    }

    /// The group key that is the select item at `place` (§2.6; card C-2n, D-4):
    /// refused, 42803, when the item holds an aggregate of this level (PG17
    /// `checkTargetlistEntrySQL92`); an unknown one is text from here on (D-5).
    /// The key keeps the item's type as the level groups by it.
    fn group_item(
        &mut self,
        place: usize,
        projections: &Projections,
        select_list: &mut [BoundItem],
        outputs: &mut [OutputColumn],
    ) -> Result<GroupKey, BindError> {
        if projections.aggregates.get(place) == Some(&true) {
            return Err(BindError::AggregateNotAllowed("GROUP BY".to_owned()));
        }
        self.resolve_item(place, select_list, outputs)?;
        let ty = select_list
            .get(place)
            .map_or_else(types::unknown, |item| item.expr.ty);
        Ok(GroupKey::SelectItem { item: place, ty })
    }

    /// A sort or group key that is an expression of its own clause. One left
    /// unknown is text from here on; and where it is an undetermined parameter
    /// that is an undetermined select item too, the two are one expression to
    /// PG17 (`findTargetlistEntrySQL99`), so that item becomes text with it
    /// (card C-2n, D-5).
    fn own_key(
        &mut self,
        key: Expr,
        select_list: &mut [BoundItem],
        outputs: &mut [OutputColumn],
    ) -> Result<Expr, BindError> {
        if !key.ty.is_unknown() {
            return Ok(key);
        }
        if let Some(place) = select_list
            .iter()
            .position(|item| item.expr.same_as(&key, &self.rte))
        {
            self.resolve_item(place, select_list, outputs)?;
        }
        self.unknown_to_text(key)
    }

    /// One ORDER BY item of one SELECT (§2.6): an output column's position,
    /// a wildcard's columns counted (card C-2m);
    /// a bare name an output column's name first (the names the select list
    /// was bound with, §2.5), then an input column; anything else an
    /// expression over the input. An item that is an output column is a
    /// reference to its select item, which the select list bound, and nothing
    /// is bound again ([`OrderKey`]; card C-2m, D-2).
    fn bind_order_by(
        &mut self,
        projections: &mut Projections,
        select_list: &mut [BoundItem],
        outputs: &mut [OutputColumn],
        item: &OrderByExpr,
    ) -> Result<OrderKey, BindError> {
        if let Some(position) = number_position(&item.expr) {
            let position = position?;
            let place = if position >= 1 {
                usize::try_from(position - 1).ok()
            } else {
                None
            }
            .filter(|place| *place < select_list.len());
            let Some(place) = place else {
                return Err(BindError::OrderByPosition(position));
            };
            return self.order_item(place, select_list, outputs);
        }
        if let Some(id) = bare_name(&item.expr) {
            let name = crate::bind::name::identifier(id, &mut self.notices);
            return match self.output_named(&name, projections, select_list, outputs) {
                Err(()) => Err(BindError::AmbiguousOrderBy(name)),
                Ok(Some(place)) => self.order_item(place, select_list, outputs),
                Ok(None) => self.find_bare(&name, Clause::OrderBy).map(OrderKey::Expr),
            };
        }
        if bare_constant(&item.expr) {
            return Err(BindError::NonIntegerOrderBy);
        }
        let bound = self.bind_expr(&item.expr, Clause::OrderBy)?;
        self.own_key(bound, select_list, outputs)
            .map(OrderKey::Expr)
    }

    /// The sort key that is the select item at `place` (card C-2m, D-2): an
    /// unknown one is text from here on (card C-2n, D-5).
    fn order_item(
        &mut self,
        place: usize,
        select_list: &mut [BoundItem],
        outputs: &mut [OutputColumn],
    ) -> Result<OrderKey, BindError> {
        self.resolve_item(place, select_list, outputs)?;
        let ty = select_list
            .get(place)
            .map_or_else(types::unknown, |item| item.expr.ty);
        Ok(OrderKey::SelectItem { item: place, ty })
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
                let bound = self.bind_expr(expr, self.output_clause)?;
                self.push_output_item(expr, alias, bound, select_list, outputs)?;
            }
            SelectItem::ExprWithAliases { .. } => return Err(not_supported("multiple aliases")),
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                self.bind_wildcard(item, select_list, outputs)?;
            }
        }
        Ok(())
    }

    /// Add the select items and the output columns of a projection that is a
    /// wildcard (§2.4), and nothing for one that is an expression: the one path
    /// of a SELECT's wildcards, bound at their place in the select list (card
    /// C-2n, D-4), and of RETURNING's (card C-2m).
    fn bind_wildcard(
        &mut self,
        item: &SelectItem,
        select_list: &mut Vec<BoundItem>,
        outputs: &mut Vec<OutputColumn>,
    ) -> Result<(), BindError> {
        let cols: Vec<JoinColumn> = match item {
            SelectItem::UnnamedExpr(_)
            | SelectItem::ExprWithAlias { .. }
            | SelectItem::ExprWithAliases { .. } => return Ok(()),
            SelectItem::Wildcard(options) => {
                check_wildcard_options(options)?;
                let level = self.level();
                self.levels[level]
                    .items
                    .iter()
                    .flat_map(|item| item.cols.iter().cloned())
                    .collect()
            }
            SelectItem::QualifiedWildcard(kind, options) => {
                check_wildcard_options(options)?;
                let sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) = kind else {
                    return Err(not_supported("wildcards over expressions"));
                };
                // `q.*`, `s.q.*` or `d.s.q.*`: the item a column reference of
                // one part more would resolve to (§2.4).
                let parts = crate::bind::name::object_name(name, &mut self.notices)?;
                self.resolve_wildcard(&parts)?
            }
        };
        self.expand(&cols, select_list, outputs)
    }

    /// Expand `*` or `q.*` to the item's columns in order (§2.4): each as the
    /// expression a reference to it reads, so a USING or NATURAL join's
    /// common column is its merged column, once.
    fn expand(
        &mut self,
        cols: &[JoinColumn],
        select_list: &mut Vec<BoundItem>,
        outputs: &mut Vec<OutputColumn>,
    ) -> Result<(), BindError> {
        let clause = self.output_clause;
        for col in cols {
            let expr = self.column_expr(&col.source, clause)?;
            let (relation, attno) = match &expr.head {
                Head::Column { rte, attno, .. } => {
                    // A column reference of a join's entry is a reference to
                    // the join's merged column: neither a relation nor an
                    // attribute number (§1.1 item 4; card C-2k, D-1).
                    let joined = self
                        .rte
                        .get(*rte)
                        .is_some_and(|entry| matches!(entry.kind, RteKind::Join { .. }));
                    if joined {
                        (None, None)
                    } else {
                        (relation_id(&self.rte[*rte]), Some(*attno))
                    }
                }
                _ => (None, None),
            };
            let name = crate::bind::name::truncate_identifier(col.name.clone(), &mut self.notices);
            outputs.push(OutputColumn {
                name,
                r#type: expr.ty,
                relation,
                attno,
            });
            select_list.push(BoundItem { expr, alias: None });
        }
        Ok(())
    }

    /// An expression left unknown, made text (§3.3); any other as it is.
    pub(crate) fn unknown_to_text(&mut self, expr: Expr) -> Result<Expr, BindError> {
        if !expr.ty.is_unknown() {
            return Ok(expr);
        }
        coerce::coerce(
            self,
            expr,
            PgType::bare(types::TEXT),
            Context::Implicit,
            &Failure::Implicit,
        )
    }

    /// Make the select item at `place` text when it is unknown, and its output
    /// column with it (card C-2n, D-5).
    fn resolve_item(
        &mut self,
        place: usize,
        select_list: &mut [BoundItem],
        outputs: &mut [OutputColumn],
    ) -> Result<(), BindError> {
        if let (Some(item), Some(output)) = (select_list.get_mut(place), outputs.get_mut(place))
            && item.expr.ty.is_unknown()
        {
            let moved = std::mem::replace(&mut item.expr, Expr::placeholder());
            item.expr = self.unknown_to_text(moved)?;
            output.r#type = item.expr.ty;
        }
        Ok(())
    }

    /// Make every select or RETURNING item still unknown text (§3.3; card C-2n,
    /// D-5; PG17 `resolveTargetListUnknowns`).
    pub(crate) fn resolve_items(
        &mut self,
        select_list: &mut [BoundItem],
        outputs: &mut [OutputColumn],
    ) -> Result<(), BindError> {
        for place in 0..select_list.len() {
            self.resolve_item(place, select_list, outputs)?;
        }
        Ok(())
    }

    /// An output item with its expression bound: its name (§2.5), its output
    /// column and its place in the list. `expr` is the expression as written,
    /// `bound` as bound, by the select list or RETURNING.
    fn push_output_item(
        &mut self,
        expr: &AExpr,
        alias: Option<&Ident>,
        bound: Expr,
        select_list: &mut Vec<BoundItem>,
        outputs: &mut Vec<OutputColumn>,
    ) -> Result<(), BindError> {
        // The alias is folded and cut once (one NOTICE), and names the column.
        let mut notices = Vec::new();
        let alias = alias.map(|alias| crate::bind::name::identifier(alias, &mut notices));
        // The expression's name (§2.5). A scalar subquery's is its
        // query's first output column's, which only binding knows
        // when that column is a wildcard's first; a `Custom` type
        // name is resolved through the catalog (§2.3).
        let name = match &alias {
            Some(alias) => alias.clone(),
            None => crate::bind::expr::output_name(
                None,
                expr,
                Some(&bound),
                &mut notices,
                &mut self.custom_namer(),
            ),
        };
        self.notices.extend(notices);
        // An output column of a body an ORDER BY expression reads is no
        // relation's (card C-2f, D-9 (b)): it has no relation id.
        let (relation, attno) = match &bound.head {
            Head::Column { rte, attno, .. } => {
                // A column reference of a join's entry is a reference to the
                // join's merged column: neither a relation nor an attribute
                // number, as a converted or COALESCE one has neither (§1.1
                // item 4; card C-2k, D-1).
                let joined = self
                    .rte
                    .get(*rte)
                    .is_some_and(|entry| matches!(entry.kind, RteKind::Join { .. }));
                if joined {
                    (None, None)
                } else {
                    (self.rte.get(*rte).and_then(relation_id), Some(*attno))
                }
            }
            _ => (None, None),
        };
        outputs.push(OutputColumn {
            name,
            r#type: bound.ty,
            relation,
            attno,
        });
        select_list.push(BoundItem { expr: bound, alias });
        Ok(())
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
        // The ON condition sees the join's two inputs, and the outer query
        // levels, never the other items of its FROM clause: PG17 transforms
        // it over the join's own namespace. So the inputs are a level of
        // their own, and the FROM clause's level is closed to it.
        let on_bound = match on {
            None => None,
            Some(expr) => {
                let level = Level {
                    items: vec![left.shallow(), right.shallow()],
                    names: left
                        .names
                        .iter()
                        .chain(right.names.iter())
                        .cloned()
                        .collect(),
                    has_aggregate: false,
                    outputs: Vec::new(),
                    place: None,
                };
                self.barriers.push((self.level(), Barrier::JoinOn));
                self.levels.push(level);
                let bound = self
                    .bind_expr(expr, Clause::JoinOn)
                    .and_then(|bound| coerce::to_boolean(self, bound, "JOIN/ON"));
                self.levels.pop();
                self.barriers.pop();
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
                // The left input's columns the right input has too, in the
                // left's order (PG17 `transformFromClauseItem`): a name the
                // left repeats stays twice, to fail below as PG17 does,
                // looked up on the left first. None makes a cross product,
                // as in PG17 (§4 admits NATURAL).
                left.cols
                    .iter()
                    .filter(|col| right.cols.iter().any(|c| c.name == col.name))
                    .map(|col| col.name.clone())
                    .collect()
            }
            JoinConstraint::None | JoinConstraint::On(_) => Vec::new(),
            JoinConstraint::UsingAlias(_, _) => return Err(not_supported("USING aliases")),
        };
        // Each common column's two copies, in order: PG17
        // `transformJoinUsingClause` looks each up on the left, then on the
        // right (a name an input repeats is 42702, a missing one 42703), and
        // only then refuses a column the list names again (42701).
        let mut pairs = Vec::with_capacity(using.len());
        for (index, name) in using.iter().enumerate() {
            let l: Vec<&JoinColumn> = left.cols.iter().filter(|c| c.name == *name).collect();
            let r: Vec<&JoinColumn> = right.cols.iter().filter(|c| c.name == *name).collect();
            if l.len() > 1 {
                return Err(BindError::CommonColumnRepeated {
                    column: name.clone(),
                    side: "left",
                });
            }
            if l.is_empty() {
                return Err(BindError::UsingColumnMissing {
                    column: name.clone(),
                    side: "left",
                });
            }
            if r.len() > 1 {
                return Err(BindError::CommonColumnRepeated {
                    column: name.clone(),
                    side: "right",
                });
            }
            if r.is_empty() {
                return Err(BindError::UsingColumnMissing {
                    column: name.clone(),
                    side: "right",
                });
            }
            if using[..index].iter().any(|seen| seen == name) {
                return Err(BindError::UsingColumnRepeated(name.clone()));
            }
            pairs.push((name.clone(), l[0].source, r[0].source));
        }
        // The comparison of each common column, `l = r` on the copies as the
        // inputs expose them: an operator call resolved by §3.5 and recorded
        // with its implementing function (§2.4, §5.1). Every comparison is
        // resolved before any merged column is built, as PG17 does.
        let mut equalities = Vec::with_capacity(pairs.len());
        for (_, l, r) in &pairs {
            let left_copy = self.column_expr(l, Clause::JoinOn)?;
            let right_copy = self.column_expr(r, Clause::JoinOn)?;
            equalities.push(self.operator("=", vec![left_copy, right_copy])?);
        }
        // The merged column (§2.4, PG17 `buildMergedJoinVar`): of §3.6's
        // common type, with `JOIN/USING` as the construct, and of the common
        // typmod, the copies' when both are of the common type with the same
        // typmod, else −1. By join kind it reads the copy that needs no change
        // (INNER: neither a conversion nor a relabelling; the left one when
        // both or neither need a change), the left copy (LEFT), the right copy
        // (RIGHT), or a COALESCE of both (FULL). The copies are kept, and the
        // expression is built where the column is read.
        let mut cols: Vec<JoinColumn> =
            Vec::with_capacity(using.len() + left.cols.len() + right.cols.len());
        for (name, l, r) in &pairs {
            let left_ty = self.column_source_type(l);
            let right_ty = self.column_source_type(r);
            let common = common_type(self, &[left_ty, right_ty], "JOIN/USING")?;
            let typmod = if left_ty.oid == common.oid
                && right_ty.oid == common.oid
                && left_ty.typmod == right_ty.typmod
            {
                left_ty.typmod
            } else {
                -1
            };
            let ty = PgType {
                oid: common.oid,
                typmod,
            };
            let read = match kind {
                JoinKind::Inner if left_ty == ty => MergedRead::Left,
                JoinKind::Inner if right_ty == ty => MergedRead::Right,
                JoinKind::Inner | JoinKind::Left => MergedRead::Left,
                JoinKind::Right => MergedRead::Right,
                JoinKind::Full => MergedRead::Coalesce,
                // A CROSS join has no USING or NATURAL list: refused above.
                JoinKind::Cross => return Err(BindError::NoStatement(usize::MAX)),
            };
            // What the merged column is, resolved here, once (verdict C-2k,
            // R1): the column the copy it reads is, when that is one plain
            // column of the merged type and typmod, itself or through the
            // merged column of the join below; else no column, and an
            // enclosing join reads it as a reference to this join's entry.
            let plain = match read {
                MergedRead::Left => self.plain_column(l),
                MergedRead::Right => self.plain_column(r),
                MergedRead::Coalesce => None,
            }
            .filter(|(rte, attno)| self.column_type(*rte, *attno) == ty);
            let merged = self.merges.len();
            self.merges.push(MergedColumn {
                join: 0,
                left: *l,
                right: *r,
                name: name.clone(),
                ty,
                read,
                plain,
            });
            cols.push(JoinColumn {
                name: name.clone(),
                source: ColumnSource::Merged { merged },
            });
        }
        let first_merge = self.merges.len() - pairs.len();
        let using_cols: Vec<UsingColumn> = pairs
            .iter()
            .map(|(name, l, r)| UsingColumn {
                name: name.clone(),
                left: self.source_copy(l),
                right: self.source_copy(r),
            })
            .collect();
        let is_common = |name: &str| using_cols.iter().any(|u| u.name == name);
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
        self.rte[rte].written.natural = matches!(constraint, JoinConstraint::Natural);
        for merged in &mut self.merges[first_merge..] {
            merged.join = rte;
        }
        // Where the join's merged columns begin, for a reference to find its
        // merged column by index.
        self.merge_start.resize(self.rte.len(), None);
        self.merge_start[rte] = Some(first_merge);
        let mut names = left.names;
        names.extend(right.names);
        // The item's joins in the order they were bound: the left input's,
        // then a parenthesized right input's own (each with its ON condition
        // and USING comparisons, so that §5.1's record holds them: card C-2d,
        // follow-up C-2c-F1), then the join of the two. PG17 transforms a
        // join in that order (`transformFromClauseItem`).
        let mut joins = left.joins;
        joins.extend(right.joins);
        joins.push(Join {
            rte,
            on: on_bound,
            using: equalities,
        });
        let item = Item {
            rte,
            exposed: None,
            rel_name: None,
            relation: None,
            cols,
            names,
            base: left.base,
            joins,
        };
        Ok(item)
    }

    /// The range-table columns of an item's columns: a merged column of the
    /// merged type, at the copy it reads.
    fn join_columns(&self, cols: &[JoinColumn]) -> Vec<RteColumn> {
        cols.iter()
            .map(|c| {
                let location = self.source_location(c.source);
                RteColumn {
                    name: c.name.clone(),
                    attno: location.map(|(_, attno)| attno).unwrap_or(0),
                    r#type: self.column_source_type(&c.source),
                    source: location.map(|(rte, _)| rte),
                }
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

    /// The type of an item's column: its entry's, or a merged column's common type.
    fn column_source_type(&self, source: &ColumnSource) -> PgType {
        match *source {
            ColumnSource::Plain { rte, attno } => self.column_type(rte, attno),
            ColumnSource::Merged { merged } => self.merges[merged].ty,
        }
    }

    /// The column a copy of a common column is, when it is one plain column:
    /// itself, or the merged column of a join below that is one
    /// ([`MergedColumn::plain`]; verdict C-2k, R1).
    fn plain_column(&self, source: &ColumnSource) -> Option<(usize, u16)> {
        match *source {
            ColumnSource::Plain { rte, attno } => Some((rte, attno)),
            ColumnSource::Merged { merged } => {
                self.merges.get(merged).and_then(|merged| merged.plain)
            }
        }
    }

    /// Where an item's column lives when it is a column of one entry (§2.4):
    /// a plain column's place, or that of the copy a merged column reads when
    /// the copy is itself plain. A merged column that reads a COALESCE, or
    /// whose copy is another merged column of that kind, lives in no one
    /// place. By iteration: a chain of merged columns can be as long as its
    /// chain of joins (B6).
    pub(crate) fn source_location(&self, source: ColumnSource) -> Option<(usize, u16)> {
        let mut source = source;
        loop {
            match source {
                ColumnSource::Plain { rte, attno } => return Some((rte, attno)),
                ColumnSource::Merged { merged } => {
                    let merged = &self.merges[merged];
                    source = match merged.read {
                        MergedRead::Left => merged.left,
                        MergedRead::Right => merged.right,
                        MergedRead::Coalesce => return None,
                    };
                }
            }
        }
    }

    /// The copy of a common column that a USING or NATURAL join's comparison
    /// reads (§2.4): the column itself, or the input's own merged column.
    fn source_copy(&self, source: &ColumnSource) -> UsingCopy {
        match *source {
            ColumnSource::Plain { rte, attno } => UsingCopy::Column { rte, attno },
            ColumnSource::Merged { merged } => UsingCopy::Merged {
                join: self.merges[merged].join,
            },
        }
    }

    /// The expression a reference to an item's column reads (§2.4): a column
    /// of an entry, or a USING or NATURAL join's merged column. A merged
    /// column that is one plain column of the merged type and typmod, through
    /// the joins below, is that table's column wherever it is read, as PG17's
    /// parser keeps the input's Var for it (verdict C-2k, R1). Any other is
    /// the copy its join kind gives, converted where its type differs from the
    /// common type (§3.4, implicit) or relabelled to typmod −1 where only its
    /// typmod does, or a COALESCE over both, of this join alone: a copy that is
    /// another join's merged column of that kind is a reference to it, a column
    /// reference of that join's entry (§1.1, §1.3; card C-2k, D-1). Built by
    /// iteration over a stack of tasks: a chain of joins each reading the merged
    /// column inside it makes one node per join (B6).
    pub(crate) fn column_expr(
        &mut self,
        source: &ColumnSource,
        clause: Clause,
    ) -> Result<Expr, BindError> {
        // LIFO: what is pushed last runs first, so a source runs before the
        // adjustment of its value, and both sides before their COALESCE.
        enum Task {
            Source(ColumnSource),
            /// A copy that is another join's merged column and that column
            /// is a COALESCE, a conversion or a relabelling: a reference to
            /// that column, by its join's entry (card C-2k, D-1).
            Reference(usize),
            Adjust(PgType),
            Coalesce(PgType),
        }
        let impossible = || BindError::NoStatement(usize::MAX);
        let mut tasks = vec![Task::Source(*source)];
        let mut values: Vec<Expr> = Vec::new();
        while let Some(task) = tasks.pop() {
            match task {
                Task::Source(source) => {
                    // A merged column that is one plain column is that
                    // column, wherever it is read (verdict C-2k, R1); a plain
                    // copy is itself.
                    if let Some((rte, attno)) = self.plain_column(&source) {
                        values.push(self.column_ref(rte, attno, clause)?);
                        continue;
                    }
                    // Any other merged column: a COALESCE, a conversion or a
                    // relabelling, this join's expression alone.
                    let ColumnSource::Merged { merged } = source else {
                        return Err(impossible());
                    };
                    let merged = self.merges[merged].clone();
                    // One level: a copy that is another join's merged column
                    // is a reference to it, never a copy of its node (§1.1),
                    // when that column is a COALESCE, a conversion or a
                    // relabelling; one that is a plain column is that column
                    // (verdict C-2k, R1).
                    let copy = |source: ColumnSource| match self.plain_column(&source) {
                        Some((rte, attno)) => Task::Source(ColumnSource::Plain { rte, attno }),
                        None => match source {
                            ColumnSource::Merged { merged: inner } => Task::Reference(inner),
                            plain => Task::Source(plain),
                        },
                    };
                    match merged.read {
                        MergedRead::Left => {
                            tasks.push(Task::Adjust(merged.ty));
                            tasks.push(copy(merged.left));
                        }
                        MergedRead::Right => {
                            tasks.push(Task::Adjust(merged.ty));
                            tasks.push(copy(merged.right));
                        }
                        MergedRead::Coalesce => {
                            tasks.push(Task::Coalesce(merged.ty));
                            tasks.push(Task::Adjust(merged.ty));
                            tasks.push(copy(merged.right));
                            tasks.push(Task::Adjust(merged.ty));
                            tasks.push(copy(merged.left));
                        }
                    }
                }
                Task::Reference(inner) => {
                    // The reference is a column of the input join's range-table
                    // entry, by that entry's own column of the common name
                    // (`attno` and `name`, as `RteColumn` lists it), of the
                    // merged column's type and the entry's level; as a plain
                    // copy, it then takes the adjustment under it (PG17
                    // `buildMergedJoinVar` coerces the inner join's Var).
                    let Some(merged) = self.merges.get(inner) else {
                        return Err(impossible());
                    };
                    let entry = self.rte.get(merged.join).ok_or_else(impossible)?;
                    let attno = entry
                        .columns
                        .iter()
                        .find(|column| column.name == merged.name)
                        .map(|column| column.attno)
                        .ok_or_else(impossible)?;
                    values.push(Expr::column(
                        merged.ty,
                        merged.join,
                        attno,
                        merged.name.clone(),
                        clause,
                        entry.level,
                    ));
                }
                Task::Adjust(ty) => {
                    let Some(value) = values.pop() else {
                        return Err(impossible());
                    };
                    values.push(self.adjusted_copy(value, ty)?);
                }
                Task::Coalesce(ty) => {
                    let (Some(right), Some(left)) = (values.pop(), values.pop()) else {
                        return Err(impossible());
                    };
                    values.push(Expr::node(
                        ty,
                        Head::Coalesce,
                        vec![left, right],
                        Vec::new(),
                    ));
                }
            }
        }
        let value = values.pop().ok_or_else(impossible)?;
        Ok(match source {
            ColumnSource::Plain { .. } => value,
            ColumnSource::Merged { .. } => value.into_merged(),
        })
    }

    /// A copy of a merged column brought to the merged column's type (§2.4):
    /// as it is when it already is of that type and typmod; converted to the
    /// common type implicitly when its type differs (§3.4); relabelled to the
    /// merged column's typmod when only its typmod does, a cast node with no
    /// function that leaves the value as it is (no length coercion, §3.4).
    fn adjusted_copy(&mut self, value: Expr, ty: PgType) -> Result<Expr, BindError> {
        if value.ty == ty {
            return Ok(value);
        }
        if value.ty.oid == ty.oid {
            let head = Head::Cast(CastHead {
                method: CastMethod::Relabel,
                function: None,
                length: None,
                context: CoercionContext::Implicit,
            });
            return Ok(Expr::node(ty, head, vec![value], Vec::new()));
        }
        coerce::coerce(self, value, ty, Context::Implicit, &Failure::Implicit)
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
                lateral,
                subquery,
                alias,
                ..
            } => {
                if *lateral {
                    return Err(not_supported("LATERAL"));
                }
                // A subquery in FROM never sees its siblings (§2.4).
                self.barriers.push((self.level(), Barrier::Subquery));
                self.push_level();
                let bound = self.bind_query(subquery);
                self.pop_level();
                self.barriers.pop();
                let bound = bound?;
                let columns: Vec<RteColumn> = bound
                    .outputs
                    .iter()
                    .enumerate()
                    .map(|(i, o)| {
                        Ok(RteColumn {
                            name: o.name.clone(),
                            attno: output_attno(i)?,
                            r#type: o.r#type,
                            source: None,
                        })
                    })
                    .collect::<Result<_, BindError>>()?;
                let exposed = alias
                    .as_ref()
                    .map(|alias| crate::bind::name::identifier(&alias.name, &mut self.notices));
                let count = columns.len();
                // The subquery stays in its entry, as PG17's stays in its
                // range-table entry: a locking clause of the level above is
                // pushed down into it (§4).
                let rte = self.add_rte(
                    RteKind::Subquery {
                        query: Box::new(bound),
                    },
                    exposed.clone(),
                    columns,
                );
                let item = self.simple_item(rte, exposed, None, None, count);
                self.register_factor(&item)?;
                Ok(item)
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } => self.bind_table_with_joins(table_with_joins),
            TableFactor::NestedJoin { alias: Some(_), .. } => Err(not_supported("aliased joins")),
            TableFactor::Function { lateral: true, .. } => Err(not_supported("LATERAL")),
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

    /// An item of one entry, its columns read from the entry. `relation` is
    /// the relation it is, by schema and name, when it is a catalog relation.
    pub(crate) fn simple_item(
        &self,
        rte: usize,
        exposed: Option<String>,
        rel_name: Option<String>,
        relation: Option<(crate::catalog::SchemaId, String)>,
        count: usize,
    ) -> Item {
        let cols: Vec<JoinColumn> = self.rte[rte]
            .columns
            .iter()
            .take(count)
            .map(|c| JoinColumn {
                name: c.name.clone(),
                source: ColumnSource::Plain {
                    rte,
                    attno: c.attno,
                },
            })
            .collect();
        // The item is a named input when it has a name; an unaliased subquery has none.
        let names = exposed
            .as_ref()
            .map(|exposed| {
                vec![NamedInput {
                    rte,
                    exposed: exposed.clone(),
                    rel_name: rel_name.clone(),
                    relation: relation.clone(),
                    cols: cols.clone(),
                }]
            })
            .unwrap_or_default();
        Item {
            rte,
            exposed,
            rel_name,
            relation,
            cols,
            names,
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
        let mut found: Option<(
            crate::catalog::Relation,
            String,
            String,
            crate::catalog::SchemaId,
        )> = None;
        match &target {
            crate::bind::name::Target::Path(name) => {
                for schema in self.path.clone() {
                    if let Some(relation) = self.cat.relation(schema, name) {
                        found = Some((
                            relation,
                            (*name).to_owned(),
                            schema_name(self, schema),
                            schema,
                        ));
                        break;
                    }
                }
            }
            crate::bind::name::Target::Schema(schema, name) => {
                if let Some(relation) = self.cat.relation(*schema, name) {
                    found = Some((
                        relation,
                        (*name).to_owned(),
                        schema_name(self, *schema),
                        *schema,
                    ));
                }
            }
        }
        let Some((relation, relation_name, schema, schema_id)) = found else {
            return Err(BindError::RelationNotFound(written));
        };
        match relation.kind {
            RelationKind::View => return Err(not_supported("views")),
            RelationKind::Sequence => return Err(not_supported("sequences")),
            RelationKind::Table => {}
        }
        if let Some(alias) = alias
            && (!alias.columns.is_empty() || alias.at.is_some())
        {
            return Err(not_supported("column aliases"));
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
            name: relation_name.clone(),
        };
        let rte = self.add_rte(kind, Some(exposed.clone()), columns);
        self.rte[rte].written.aliased = alias.is_some();
        let item = self.simple_item(
            rte,
            Some(exposed),
            rel_name,
            Some((schema_id, relation_name)),
            count,
        );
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

    /// A column reference (§2.4): of one part, an unqualified name; of two,
    /// `q.c`; of three, `s.q.c`; of four, `d.s.q.c`; five or more an improper
    /// name (§2.2).
    pub(crate) fn resolve_column(
        &mut self,
        parts: &[Ident],
        clause: Clause,
    ) -> Result<Expr, BindError> {
        let folded = self.folded(parts);
        let column = folded.parts.last().cloned().unwrap_or_default();
        let two_parts = folded.parts.len() == 2;
        let input = match folded.parts.as_slice() {
            [name] => return self.find_bare(name, clause),
            [qualifier, _] => self.find_named(qualifier)?,
            [schema, relation, _] => self.find_relation(schema, relation)?,
            [database, schema, relation, _] => {
                if *database != self.input.database {
                    return Err(BindError::CrossDatabaseReference(folded.written));
                }
                self.find_relation(schema, relation)?
            }
            _ => return Err(BindError::ImproperQualifiedName(folded.written)),
        };
        // The qualifier an error names: the item's exposed name, or a
        // relation's own name (`column t.zz does not exist`, §2.4).
        let qualifier = folded
            .parts
            .get(folded.parts.len().saturating_sub(2))
            .cloned()
            .unwrap_or_default();
        let found = self.item_column(&input, &qualifier, &column, clause);
        match found {
            // PG17's DETAIL when another item of that name in the statement
            // has the column (`errorMissingColumn` scans the range table).
            Err(BindError::QualifiedColumnNotFound { .. })
                if two_parts && self.column_elsewhere(&qualifier, &column) =>
            {
                Err(BindError::QualifiedColumnUnreachable { qualifier, column })
            }
            other => other,
        }
    }

    /// Whether an item named `qualifier` has the column: for `q.c` that the
    /// item `q` lacks, the item is another one of that name, which the
    /// reference cannot reach (§2.4).
    fn column_elsewhere(&self, qualifier: &str, column: &str) -> bool {
        self.levels.iter().any(|level| {
            level.names.iter().any(|input| {
                input.exposed == qualifier
                    && (input.cols.iter().any(|col| col.name == column)
                        || (input.relation.is_some() && is_system_column(column)))
            })
        })
    }

    /// `q.*`, `s.q.*` or `d.s.q.*`: the columns of the item a column reference
    /// of one part more would resolve to (§2.4).
    fn resolve_wildcard(
        &mut self,
        parts: &crate::bind::name::NameParts,
    ) -> Result<Vec<JoinColumn>, BindError> {
        match parts.parts.as_slice() {
            [qualifier] => Ok(self.find_named(qualifier)?.cols),
            [schema, relation] => Ok(self.find_relation(schema, relation)?.cols),
            [database, schema, relation] => {
                if *database != self.input.database {
                    return Err(BindError::CrossDatabaseReference(parts.written.clone()));
                }
                Ok(self.find_relation(schema, relation)?.cols)
            }
            _ => Err(BindError::ImproperQualifiedName(parts.written.clone())),
        }
    }

    /// A reference's parts after §2.1, and as written.
    fn folded(&mut self, parts: &[Ident]) -> crate::bind::name::NameParts {
        let folded = parts
            .iter()
            .map(|part| crate::bind::name::identifier(part, &mut self.notices))
            .collect();
        let written = parts
            .iter()
            .map(|p| p.value.as_str())
            .collect::<Vec<_>>()
            .join(".");
        crate::bind::name::NameParts {
            parts: folded,
            written,
        }
    }

    /// The input's column of that name, as a reference reads it (§2.4): two of the
    /// name are 42702, and a relation's system column is refused (card C-2x, D-1, D-2;
    /// PG17 `scanRTEForColumn`).
    fn item_column(
        &mut self,
        input: &NamedInput,
        qualifier: &str,
        column: &str,
        clause: Clause,
    ) -> Result<Expr, BindError> {
        let mut named = input.cols.iter().filter(|col| col.name == column);
        match (named.next(), named.next()) {
            (Some(col), None) => self.column_expr(&col.source, clause),
            (Some(_), Some(_)) => Err(BindError::AmbiguousColumn(column.to_owned())),
            (None, _) if input.relation.is_some() && is_system_column(column) => {
                Err(system_column())
            }
            (None, _) => Err(BindError::QualifiedColumnNotFound {
                qualifier: qualifier.to_owned(),
                column: column.to_owned(),
            }),
        }
    }

    /// An unqualified column (§2.4): looked up in every item of the innermost
    /// level that is open to the reference. One match binds; two or more
    /// fail; none moves to the next level out, under the same rules; none at
    /// any level fails. With no query level open, it is not found (card C-2e,
    /// follow-up C-2d-F3). An INSERT's target is an item of the statement's
    /// level while its source binds: on the row path the source binds in that
    /// level, so a bare name that is a column of the target's item is found
    /// there and refused with the DETAIL, as a source behind the Subquery
    /// barrier is told of it when nothing is found (§3.8; card C-2i, D-7 (a),
    /// D-8).
    fn find_bare(&mut self, name: &str, clause: Clause) -> Result<Expr, BindError> {
        let mut level = self.level();
        // Each open level from the innermost out: where none is open the loop does not
        // run, so nothing is looked up (card C-2e, follow-up C-2d-F3).
        while level < self.levels.len() {
            if let Some(found) = self.find_bare_at(level, name, clause)? {
                return Ok(found);
            }
            if level == 0 {
                break;
            }
            level -= 1;
        }
        Err(self.column_not_found(name))
    }

    /// [`Binder::find_bare`]'s look at one level: its column of that name, `None`
    /// where it has none or is not open to the reference.
    fn find_bare_at(
        &mut self,
        level: usize,
        name: &str,
        clause: Clause,
    ) -> Result<Option<Expr>, BindError> {
        let Some(open) = self.levels.get(level) else {
            return Ok(None);
        };
        if self.barrier(level).is_some() {
            return Ok(None);
        }
        // The level's output columns: one input, whose column is read as a
        // position's key reads an output column, a reference that is no
        // relation's and records nothing (card C-2f, D-9 (b)). The reference
        // is of this level, the outputs level's index being its `var_level`:
        // an aggregate over it belongs to the level the ORDER BY is written
        // for (§2.6; card C-2i, D-4).
        let mut found = open
            .outputs
            .iter()
            .enumerate()
            .filter(|(_, output)| output.name == name);
        match (found.next(), found.next()) {
            (Some((position, output)), None) => {
                return Ok(Some(Expr::column(
                    output.r#type,
                    usize::MAX,
                    output_attno(position)?,
                    output.name.clone(),
                    clause,
                    level,
                )));
            }
            (Some(_), Some(_)) => {
                return Err(BindError::AmbiguousColumn(name.to_owned()));
            }
            (None, _) => {}
        }
        let system = is_system_column(name);
        let mut found = None;
        let mut matches = 0;
        for item in &open.items {
            let before = matches;
            for col in item.cols.iter().filter(|col| col.name == name) {
                matches += 1;
                found = Some(col.source);
            }
            // A relation has the system columns too, which `cols` does not hold (card
            // C-2x, D-1); a join shows none, and an INSERT's source does not see its target.
            if system
                && matches == before
                && item.relation.is_some()
                && self.insert_target != Some(item.rte)
            {
                matches += 1;
            }
        }
        if matches > 1 {
            return Err(BindError::AmbiguousColumn(name.to_owned()));
        }
        if matches == 1 && found.is_none() {
            return Err(system_column());
        }
        if let Some(source) = found {
            // The column is the INSERT target's, which its source cannot
            // read (§3.8; card C-2i, D-7 (a)): the entry found is the one
            // `insert_target` names while the source binds.
            if let ColumnSource::Plain { rte, .. } = source
                && self.insert_target == Some(rte)
            {
                return Err(self.column_not_found(name));
            }
            return self.column_expr(&source, clause).map(Some);
        }
        Ok(None)
    }

    /// 42703 `column "%s" does not exist` for a bare name that no item open
    /// to the reference has (§2.4): with DETAIL `There is a column named
    /// "%s" in table "%s", but it cannot be referenced from this part of the
    /// query.` when the name is a column of an INSERT's target while the
    /// statement's source binds, as PG17's `errorMissingColumn` scans the
    /// range table for an entry that has it (§3.8; card C-2i, D-8). No other
    /// 42703 gains the DETAIL.
    pub(crate) fn column_not_found(&self, name: &str) -> BindError {
        let unreachable = self.insert_target.and_then(|rte| {
            let entry = self.rte.get(rte)?;
            (is_system_column(name) || entry.columns.iter().any(|column| column.name == name))
                .then(|| entry.exposed.clone())
                .flatten()
        });
        BindError::ColumnNotFound {
            column: name.to_owned(),
            unreachable,
        }
    }

    /// An input by its exposed name (§2.4, `q.c` and `q.*`): innermost level
    /// first. An input the reference cannot reach is told so; two inputs of
    /// one name make the qualifier ambiguous (two unaliased relations of one
    /// name); with no input of that name, one whose relation it is the name
    /// of gives PG17's hint, else the entry is missing. With no query level
    /// open, the entry is missing (card C-2e, follow-up C-2d-F3).
    fn find_named(&mut self, qualifier: &str) -> Result<NamedInput, BindError> {
        let mut level = self.level();
        // Each open level from the innermost out; with none open, the loop does not
        // run and `levels` is never indexed (card C-2e, follow-up C-2d-F3).
        while let Some(open) = self.levels.get(level) {
            let found: Vec<&NamedInput> = open
                .names
                .iter()
                .filter(|input| input.exposed == qualifier)
                .collect();
            if !found.is_empty() {
                // A named input that is an INSERT's target cannot be reached while
                // the statement's source binds (§3.8; card C-2i, D-7 (b)): the
                // target's name is registered where the target is to be reached,
                // DO UPDATE's SET and WHERE and RETURNING, and `insert_target`
                // is `None` there.
                if self
                    .insert_target
                    .is_some_and(|rte| found.iter().any(|input| input.rte == rte))
                {
                    return Err(BindError::UnreachableFromEntry(qualifier.to_owned()));
                }
                return match self.barrier(level) {
                    Some(Barrier::Subquery) => {
                        Err(BindError::LateralFromEntry(qualifier.to_owned()))
                    }
                    Some(Barrier::JoinOn) => {
                        Err(BindError::UnreachableFromEntry(qualifier.to_owned()))
                    }
                    None if found.len() > 1 => Err(BindError::AmbiguousTable(qualifier.to_owned())),
                    None => Ok(found[0].clone()),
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
                .find(|input| input.rel_name.as_deref() == Some(qualifier))
            {
                return Err(BindError::AliasedFromEntry {
                    table: qualifier.to_owned(),
                    alias: input.exposed.clone(),
                });
            }
        }
        // The INSERT target, from the statement's source (§3.8; card C-2f,
        // NIT-7): PG17's `errorMissingRTE` finds its entry in the range table
        // and refuses the reference, a reference of three or four parts alike.
        if self.target_unreachable(qualifier) {
            return Err(BindError::UnreachableFromEntry(qualifier.to_owned()));
        }
        Err(BindError::MissingFromEntry(qualifier.to_owned()))
    }

    /// Whether `name` is the exposed name of an INSERT's target while the
    /// statement's source is bound (§3.8; card C-2f, NIT-7): the target is an
    /// item of the statement's level but no named input of it there, so a
    /// reference to it by its name, from a VALUES row or a query, cannot
    /// reach it.
    fn target_unreachable(&self, name: &str) -> bool {
        self.insert_target.is_some_and(|rte| {
            self.rte.get(rte).and_then(|entry| entry.exposed.as_deref()) == Some(name)
        })
    }

    /// An unaliased item of the relation `schema.relation` (§2.4: a reference
    /// of three or four parts, `s.q.c` and `d.s.q.c`): it matches only an item
    /// that is that relation with no alias, innermost level first (PG17
    /// `refnameNamespaceItem`). With no match, the schema's USAGE is checked
    /// first, as §2.2 says of a relation (42501); then, in range-table order,
    /// an item that is the relation under another alias gives PG17's hint,
    /// an item that is the relation or is named `q` its DETAIL, and else the
    /// entry is missing. With no query level open, there is no match (card
    /// C-2e, follow-up C-2d-F3).
    fn find_relation(&mut self, schema: &str, relation: &str) -> Result<NamedInput, BindError> {
        let schema_id = self.cat.namespace(schema);
        let wanted = schema_id.map(|id| (id, relation.to_owned()));
        let mut level = self.level();
        // Each open level from the innermost out; with none open, the loop does not
        // run and `levels` is never indexed: the schema's USAGE is checked and the
        // entry is missing, below (card C-2e, follow-up C-2d-F3).
        while let Some(open) = self.levels.get(level) {
            if let Some(wanted) = &wanted {
                let found: Vec<&NamedInput> = open
                    .names
                    .iter()
                    .filter(|input| {
                        input.relation.as_ref() == Some(wanted) && input.rel_name.is_none()
                    })
                    .collect();
                if let Some(input) = found.first() {
                    // As `find_named`: the INSERT's target, a named input where it is
                    // to be reached, is not while its source binds (card C-2i, D-7 (b)).
                    if self.insert_target == Some(input.rte) {
                        return Err(BindError::UnreachableFromEntry(relation.to_owned()));
                    }
                    return match self.barrier(level) {
                        Some(Barrier::Subquery) => {
                            Err(BindError::LateralFromEntry(relation.to_owned()))
                        }
                        Some(Barrier::JoinOn) => {
                            Err(BindError::UnreachableFromEntry(relation.to_owned()))
                        }
                        None => Ok((*input).clone()),
                    };
                }
            }
            if level == 0 {
                break;
            }
            level -= 1;
        }
        if let Some(id) = schema_id
            && !self.cat.usage(self.input.role, id)
        {
            return Err(BindError::SchemaDenied(schema.to_owned()));
        }
        // The first candidate in range-table order, as PG17 names one entry.
        let candidate = self
            .levels
            .iter()
            .flat_map(|level| level.names.iter())
            .filter(|input| input.relation == wanted || input.exposed == relation)
            .min_by_key(|input| input.rte);
        match candidate {
            Some(input)
                if input.relation == wanted
                    && input.rel_name.as_deref() == Some(relation)
                    && input.exposed != relation =>
            {
                Err(BindError::AliasedFromEntry {
                    table: relation.to_owned(),
                    alias: input.exposed.clone(),
                })
            }
            Some(_) => Err(BindError::UnreachableFromEntry(relation.to_owned())),
            // The INSERT target, from the statement's source (§3.8; card C-2f,
            // NIT-7), told of as an entry of that name is, after the schema's
            // USAGE was found in hand above.
            None if self.target_unreachable(relation) => {
                Err(BindError::UnreachableFromEntry(relation.to_owned()))
            }
            None => Err(BindError::MissingFromEntry(relation.to_owned())),
        }
    }

    /// A bound column reference to an entry and attribute.
    fn column_ref(&self, rte: usize, attno: u16, clause: Clause) -> Result<Expr, BindError> {
        let Some(entry) = self.rte.get(rte) else {
            return Err(BindError::ColumnNotFound {
                column: String::new(),
                unreachable: None,
            });
        };
        let Some(column) = entry.columns.iter().find(|c| c.attno == attno) else {
            return Err(BindError::ColumnNotFound {
                column: String::new(),
                unreachable: None,
            });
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
        RteKind::Excluded { .. }
        | RteKind::Join { .. }
        | RteKind::Subquery { .. }
        | RteKind::Values => None,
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
    /// A copy of an item's names and columns, without its joins, for a join's
    /// ON scope.
    fn shallow(&self) -> Item {
        Item {
            rte: self.rte,
            exposed: self.exposed.clone(),
            rel_name: self.rel_name.clone(),
            relation: self.relation.clone(),
            cols: self.cols.clone(),
            names: self.names.clone(),
            base: self.base,
            joins: Vec::new(),
        }
    }
}

/// Give the unknown item `at` of a SELECT, through its parentheses, the type and
/// expression that `typed` makes of it, and each list of outputs its type (§3.3). A VALUES
/// list's outputs and a set operation's are typed, so neither is met.
fn type_unknown_item(
    body: &mut SetExpr,
    at: usize,
    typed: &mut dyn FnMut(Expr) -> Result<Expr, BindError>,
) -> Result<(), BindError> {
    let Some(item) = the_select_mut(body).and_then(|select| select.select_list.get_mut(at)) else {
        return Ok(());
    };
    let moved = std::mem::replace(&mut item.expr, Expr::placeholder());
    item.expr = typed(moved)?;
    let ty = item.expr.ty;
    let mut body = body;
    loop {
        let (outputs, inner) = match body {
            SetExpr::Select(select) => (&mut select.outputs, None),
            SetExpr::Query(query) => (&mut query.outputs, Some(&mut query.body)),
            SetExpr::Values(_) | SetExpr::SetOperation { .. } => return Ok(()),
        };
        if let Some(output) = outputs.get_mut(at) {
            output.r#type = ty;
        }
        let Some(inner) = inner else {
            return Ok(());
        };
        body = inner;
    }
}

/// An INSERT's source query coerced to its target columns in the assignment context
/// (§3.8): 42804 `column "%s" is of type %s but expression is of type %s`. A SELECT with
/// no clause that reads its outputs (`plain`; [`crate::bind::dml`]), through its parentheses,
/// takes the coercions in its select list, where an unknown item takes its column's type
/// (card C-2n, D-5), and a typed NULL of a column with a typmod its length-coercion node
/// ([`coerce_null_item`]). Any other source whose outputs need one, a set operation, a VALUES
/// list or a SELECT with DISTINCT, GROUP BY, ORDER BY, LIMIT or OFFSET, is the FROM subquery of
/// a SELECT of the coerced columns, as PG17's `transformInsertStmt` makes every source: its
/// own steps and clauses are over the values as they are written, and only the rows it
/// gives are converted (cards C-2y, D-2, and C-2z). That SELECT is of the innermost level.
pub(crate) fn coerce_query_to_columns(
    b: &mut Binder<'_>,
    query: &mut BoundQuery,
    targets: &[(PgType, String)],
    plain: bool,
) -> Result<(), BindError> {
    if !plain {
        // An unknown output is an item of the SELECT, a constant or a parameter that no
        // clause reads: it takes its column's type where it stands. The other columns'
        // assignments, which [`select_from`] makes, are checked between, so that a column's
        // fault comes before the next one's (PG17 `transformInsertRow`).
        for (at, (ty, name)) in targets.iter().enumerate() {
            let Some(output) = query.outputs.get_mut(at) else {
                break;
            };
            if output.r#type.is_unknown() {
                output.r#type = *ty;
                type_unknown_item(&mut query.body, at, &mut |expr| {
                    let mut typed = coerce::to_column(b, expr, *ty, name)?;
                    if ty.typmod >= 0 {
                        coerce_null_item(b, &mut typed, *ty);
                    }
                    Ok(typed)
                })?;
            } else if output.r#type.oid != ty.oid {
                let (from, level) = (output.r#type, b.level());
                let read = Expr::column(from, 0, 0, String::new(), Clause::SelectList, level);
                coerce::to_column(b, read, *ty, name)?;
            }
        }
        let same = |(output, (ty, _)): (&OutputColumn, &(PgType, String))| {
            output.r#type.oid == ty.oid && (ty.typmod < 0 || output.r#type.typmod == ty.typmod)
        };
        if query.outputs.iter().zip(targets).all(same) {
            return Ok(());
        }
        let source = std::mem::replace(query, empty_query());
        *query = select_from(b, source, targets)?;
        return Ok(());
    }
    // The outputs of the SELECT are typed with it, and each list over it, through parentheses.
    let mut query = query;
    loop {
        match &mut query.body {
            SetExpr::Select(select) => {
                for ((item, output), (ty, name)) in select
                    .select_list
                    .iter_mut()
                    .zip(&mut select.outputs)
                    .zip(targets)
                {
                    let typmod = item.expr.ty.typmod;
                    let moved = std::mem::replace(&mut item.expr, Expr::placeholder());
                    item.expr = coerce::to_column(b, moved, *ty, name)?;
                    if ty.typmod >= 0 && typmod != ty.typmod {
                        coerce_null_item(b, &mut item.expr, *ty);
                    }
                    output.r#type = *ty;
                }
                query.outputs.clone_from(&select.outputs);
                return Ok(());
            }
            SetExpr::Query(_) => {}
            // A plain source is one SELECT.
            SetExpr::Values(_) | SetExpr::SetOperation { .. } => return Ok(()),
        }
        for (output, (ty, _)) in query.outputs.iter_mut().zip(targets) {
            output.r#type = *ty;
        }
        let SetExpr::Query(inner) = &mut query.body else {
            return Ok(());
        };
        query = inner;
    }
}

/// `SELECT` the columns of `source`, a FROM subquery, each coerced to its target column.
fn select_from(
    b: &mut Binder<'_>,
    source: BoundQuery,
    targets: &[(PgType, String)],
) -> Result<BoundQuery, BindError> {
    let level = b.level();
    let mut columns = Vec::with_capacity(source.outputs.len());
    for (place, output) in source.outputs.iter().enumerate() {
        columns.push(RteColumn {
            name: output.name.clone(),
            attno: output_attno(place)?,
            r#type: output.r#type,
            source: None,
        });
    }
    let kind = RteKind::Subquery {
        query: Box::new(source),
    };
    let rte = b.add_rte(kind, None, columns.clone());
    let mut select_list = Vec::with_capacity(columns.len());
    let mut outputs = Vec::with_capacity(columns.len());
    for (column, (ty, name)) in columns.into_iter().zip(targets) {
        let read = Expr::column(
            column.r#type,
            rte,
            column.attno,
            column.name.clone(),
            Clause::SelectList,
            level,
        );
        select_list.push(BoundItem {
            expr: coerce::to_column(b, read, *ty, name)?,
            alias: None,
        });
        outputs.push(OutputColumn {
            name: column.name,
            r#type: *ty,
            relation: None,
            attno: None,
        });
    }
    let select = BoundSelect {
        from: vec![FromItem {
            base: rte,
            joins: Vec::new(),
        }],
        where_clause: None,
        group_by: Vec::new(),
        group_numbers: Vec::new(),
        group_columns: Vec::new(),
        having: None,
        select_list,
        distinct: false,
        level,
        outputs: outputs.clone(),
        has_aggregate: false,
        order_by: Vec::new(),
    };
    Ok(BoundQuery {
        body: SetExpr::Select(Box::new(select)),
        outputs,
        ..empty_query()
    })
}

/// An INSERT source's select item that is a typed NULL of its target column's type gets the
/// length-coercion node (card C-2i, D-1, step 3): PG 17.11 coerces the source's output
/// column and checks EXECUTE on the length function unless its planner pulls the
/// source up and folds the strict call (§8 O-8). The node is the one `coerce::same_type`
/// builds for a value of the target type with another typmod, the typed-NULL shortcut
/// aside: the function of the target type's same-type `pg_cast` row (the element type's,
/// for an array), the target typmod, not explicit, over the NULL as it was before the
/// shortcut gave it the target's typmod, a constant of the type without one. A type
/// whose row has no function only takes the typmod, as the shortcut did. A NULL under casts
/// of its own, to a typmod or to a type of the same value, is such an item too (card
/// C-2u, rework R2).
fn coerce_null_item(b: &Binder<'_>, expr: &mut Expr, target: PgType) {
    if !expr.folds_to_null() || expr.ty.oid != target.oid {
        return;
    }
    let null = Expr::leaf(PgType::bare(target.oid), Head::Const { text: None });
    let row_oid = types::array_element(target.oid).unwrap_or(target.oid);
    *expr = match b.cat.cast(row_oid, row_oid).and_then(|row| row.function) {
        Some(function) => Expr::node(
            target,
            Head::LengthCoercion {
                function,
                explicit: false,
            },
            vec![null],
            Vec::new(),
        )
        .into_of_source(),
        None => Expr::leaf(target, Head::Const { text: None }),
    };
}

/// The refusal of a row-locking clause over or in a set operation (§4), if a
/// query of `chain`, nested parentheses' queries from the outermost in, holds
/// one: the innermost query's first clause is named, each list in order (the
/// grammar's `insertSelectOptions` appends a clause written after a
/// parenthesized query to that query's own list). Read on the parse tree.
fn refuse_first_lock(chain: &[&Query]) -> Result<(), BindError> {
    match chain.iter().rev().find_map(|query| query.locks.first()) {
        Some(lock) => Err(lock_not_allowed(lock)),
        None => Ok(()),
    }
}

/// The second clause over the parentheses of one SELECT (§2.6; card C-2k,
/// D-3): the error of the first one, else `None`. `chain` is the queries of
/// nested parentheses, the outermost first. The pin gives each
/// parenthesization its own query node, the clause written after the
/// parentheses on that node; PG17's
/// `insertSelectOptions` puts every clause written after nested parentheses
/// of one SELECT on that SELECT, one query at a time from the innermost out,
/// and in each tests ORDER BY, then OFFSET, then LIMIT. So the chain of
/// queries is read from its innermost, which is the SELECT or the set
/// operation the parentheses hold, and the conflict met first is the one
/// named: two ORDER BY clauses outrank a LIMIT written outside them, and a
/// second OFFSET outranks a second LIMIT of the same query (verdict C-2k,
/// R4). A body that is a set operation ends the chain as one SELECT does, its
/// own clauses counting. After those three tests come the row-limit options of a
/// query that holds an OFFSET, LIMIT or FETCH (card C-2p, D-1): none over a FETCH
/// … WITH TIES, and a WITH TIES needs an ORDER BY and no SKIP LOCKED, each as
/// written so far, on the query itself or on one inside it.
fn second_clause(chain: &[&Query]) -> Option<BindError> {
    // What the SELECT holds so far, from the innermost query out.
    let (mut ordered, mut offset, mut limit) = (false, false, false);
    // The options: whether a WITH TIES is held, and whether a clause so far skips locked rows.
    let (mut ties, mut skips) = (false, false);
    for held in chain.iter().rev() {
        if held.order_by.is_some() && ordered {
            return Some(BindError::MultipleOrderBy);
        }
        if has_offset(held) && offset {
            return Some(BindError::MultipleOffset);
        }
        if has_limit(held) && limit {
            return Some(BindError::MultipleLimit);
        }
        ordered |= held.order_by.is_some();
        skips |= held
            .locks
            .iter()
            .any(|lock| matches!(lock.nonblock, Some(sqlparser::ast::NonBlock::SkipLocked)));
        if has_offset(held) || has_limit(held) {
            if ties {
                return Some(BindError::MultipleLimitOptions);
            }
            ties = held.fetch.as_ref().is_some_and(|fetch| fetch.with_ties);
            if ties && !ordered {
                return Some(BindError::TiesWithoutOrderBy);
            }
            if ties && skips {
                return Some(BindError::TiesWithSkipLocked);
            }
        }
        offset |= has_offset(held);
        limit |= has_limit(held);
    }
    None
}

/// Whether `query` holds a LIMIT: a `LIMIT` count or a `FETCH FIRST`, with or
/// without a quantity, which is LIMIT's (§2.6; card C-2k, D-3).
fn has_limit(query: &Query) -> bool {
    matches!(
        &query.limit_clause,
        Some(sqlparser::ast::LimitClause::LimitOffset { limit: Some(_), .. })
    ) || query.fetch.is_some()
}

/// Whether `query` holds an OFFSET (§2.6; card C-2k, D-3).
fn has_offset(query: &Query) -> bool {
    matches!(
        &query.limit_clause,
        Some(sqlparser::ast::LimitClause::LimitOffset {
            offset: Some(_),
            ..
        })
    )
}

/// Whether `query` holds an OFFSET, LIMIT or FETCH count: an expression to bind
/// (card C-2p, D-2). `FETCH FIRST ROW ONLY` holds none.
fn has_count(query: &Query) -> bool {
    has_offset(query)
        || matches!(
            &query.limit_clause,
            Some(sqlparser::ast::LimitClause::LimitOffset { limit: Some(_), .. })
        )
        || query
            .fetch
            .as_ref()
            .is_some_and(|fetch| fetch.quantity.is_some())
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

/// [`the_select`], to change.
fn the_select_mut(body: &mut SetExpr) -> Option<&mut BoundSelect> {
    let mut body = body;
    loop {
        match body {
            SetExpr::Select(select) => return Some(select),
            SetExpr::Query(query) => body = &mut query.body,
            SetExpr::Values(_) | SetExpr::SetOperation { .. } => return None,
        }
    }
}

/// A bound query with nothing in it: what a FROM subquery's entry holds
/// while its query is out for a locking clause to be pushed into it.
fn empty_query() -> BoundQuery {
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
