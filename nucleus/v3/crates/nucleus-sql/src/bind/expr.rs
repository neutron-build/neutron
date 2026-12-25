//! Expressions (card C-2a; docs/C-2-binder.md §3.2 to §3.7).
//!
//! Invariant owned: **the spine walk** (B6, §1.3 "Walks"). A parse-tree
//! expression is bound along its operator chains by iteration: the chain's
//! nodes are collected from the outside in and finished from the inside out,
//! so the binder's stack grows with nesting, which the parser's limit bounds,
//! and never with a chain's length. AND and OR bind as n-ary nodes, the left
//! operand flattened (§1.3). A literal gets §3.2's type, a leading minus on a
//! numeric literal folded in; BETWEEN is two comparisons and `IN` a list an OR
//! of them, as PG17 builds them; a function call, CASE, COALESCE and its kind
//! go through §3.5 and §3.6.

use sqlparser::ast::{
    BinaryOperator, DataType, DuplicateTreatment, Expr as AExpr, Function, FunctionArg,
    FunctionArgExpr, FunctionArguments, Ident, InTarget, ObjectName, ObjectNamePart, Select,
    SelectItem, SetExpr as ASetExpr, UnaryOperator, Value,
};

use crate::bind::coerce::{self, Context, Failure};
use crate::bind::common::common_type;
use crate::bind::query::{coerce_set_outputs, set_outputs};
use crate::bind::resolve::{Resolved, binary_name, resolve_function, resolve_operator, unary_name};
use crate::bind::{Barrier, Binder, not_supported};
use crate::catalog::PgType;
use crate::error::BindError;
use crate::statement::{
    Clause, Expr, FuncHead, Head, IsTest, OpHead, Quantifier, Rte, RteKind, Subquery,
};
use crate::surface::near;
use crate::types;

/// §3.1's spellings that PG17 lists with catcode C (§3.5): written unquoted
/// and unqualified in function position they are no call in its grammar, so
/// the statement fails with 42601 before §3.5's steps (card C-2k, D-6).
const TYPE_KEYWORDS: [&str; 13] = [
    "bigint",
    "boolean",
    "decimal",
    "float",
    "int",
    "integer",
    "interval",
    "numeric",
    "real",
    "smallint",
    "time",
    "timestamp",
    "varchar",
];

/// The first token of a call's argument list as written, for the 42601 of a
/// type keyword in function position (§3.5; card C-2k, D-6): the first
/// argument's, `(` when there is none. PG17's message names the token at
/// which its grammar stops, which depends on the keyword; this is 17.11's for
/// the doc's pair, `varchar('x')`, and of ours elsewhere.
fn first_token(args: &FunctionArguments) -> String {
    match args {
        FunctionArguments::List(list) => list
            .args
            .first()
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => first_token_of(expr),
                _ => "(".to_owned(),
            })
            .unwrap_or_else(|| "(".to_owned()),
        FunctionArguments::None | FunctionArguments::Subquery(_) => "(".to_owned(),
    }
}

/// [`first_token`]'s rule over one expression: a string constant's text in
/// single quotes, `(` for anything else.
fn first_token_of(expr: &AExpr) -> String {
    match expr {
        AExpr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => format!("'{text}'"),
            _ => "(".to_owned(),
        },
        _ => "(".to_owned(),
    }
}

/// One node of an operator chain, with the parts that are not its tail child.
pub(crate) enum Spine<'a> {
    /// An infix operator; the tail child is its left operand.
    Binary {
        /// The operator.
        op: &'a BinaryOperator,
        /// The right operand.
        right: &'a AExpr,
    },
    /// A cast; the tail child is what is cast.
    Cast {
        /// The target type as written.
        data_type: &'a DataType,
    },
    /// An `IS` test; the tail child is its operand.
    Is(IsTest),
    /// `IS [NOT] DISTINCT FROM`; the tail child is its left operand.
    IsDistinctFrom {
        /// Whether `NOT` was written.
        negated: bool,
        /// The right operand.
        right: &'a AExpr,
    },
    /// `[NOT] LIKE` or `[NOT] ILIKE`; the tail child is what is matched.
    Like {
        /// `ILIKE`.
        ilike: bool,
        /// Whether `NOT` was written.
        negated: bool,
        /// The pattern.
        pattern: &'a AExpr,
    },
    /// `op ANY|ALL`; the tail child is the left operand.
    Quantified {
        /// The comparison operator.
        op: &'a BinaryOperator,
        /// The array or subquery, without the parentheses round it: a subquery in more
        /// of them is the subquery (PG17's `select_with_parens`; card C-2y, D-4).
        right: &'a AExpr,
        /// `right` when it is a subquery, bound on the way down the chain,
        /// before the left operand (card C-2n, D-4); `None` for an array.
        subquery: Option<Box<Subquery>>,
        /// `ALL`; else `ANY` or `SOME`.
        all: bool,
    },
    /// `[NOT] IN (a, b, ...)`; the tail child is the operand.
    InList {
        /// The elements.
        list: &'a [AExpr],
        /// Whether `NOT` was written.
        negated: bool,
    },
    /// `[NOT] IN (SELECT ...)`; the tail child is the left operand.
    InSubquery {
        /// The query.
        query: &'a sqlparser::ast::Query,
        /// The query, bound on the way down the chain, as `Quantified`'s is.
        bound: Option<Box<Subquery>>,
        /// Whether `NOT` was written.
        negated: bool,
    },
    /// `[NOT] BETWEEN low AND high`; the tail child is the operand.
    Between {
        /// Whether `NOT` was written.
        negated: bool,
        /// The low bound.
        low: &'a AExpr,
        /// The high bound.
        high: &'a AExpr,
    },
    /// A prefix operator; the tail child is its operand.
    Unary {
        /// The operator.
        op: &'a UnaryOperator,
    },
    /// Parentheses; the tail child is what they hold.
    Nested,
}

/// Split an expression node into its chain node and its tail child, when it
/// is one that continues a chain without parentheses or brackets.
fn split(node: &AExpr) -> Option<(Spine<'_>, &AExpr)> {
    match node {
        AExpr::BinaryOp { left, op, right } => Some((Spine::Binary { op, right }, left)),
        AExpr::Cast {
            kind: _,
            expr,
            data_type,
            format: _,
        } => Some((Spine::Cast { data_type }, expr)),
        AExpr::IsNull(expr) => Some((Spine::Is(IsTest::Null), expr)),
        AExpr::IsNotNull(expr) => Some((Spine::Is(IsTest::NotNull), expr)),
        AExpr::IsTrue(expr) => Some((Spine::Is(IsTest::True), expr)),
        AExpr::IsNotTrue(expr) => Some((Spine::Is(IsTest::NotTrue), expr)),
        AExpr::IsFalse(expr) => Some((Spine::Is(IsTest::False), expr)),
        AExpr::IsNotFalse(expr) => Some((Spine::Is(IsTest::NotFalse), expr)),
        AExpr::IsDistinctFrom(left, right) => Some((
            Spine::IsDistinctFrom {
                negated: false,
                right,
            },
            left,
        )),
        AExpr::IsNotDistinctFrom(left, right) => Some((
            Spine::IsDistinctFrom {
                negated: true,
                right,
            },
            left,
        )),
        AExpr::Like {
            negated,
            expr,
            pattern,
            ..
        } => Some((
            Spine::Like {
                ilike: false,
                negated: *negated,
                pattern,
            },
            expr,
        )),
        AExpr::ILike {
            negated,
            expr,
            pattern,
            ..
        } => Some((
            Spine::Like {
                ilike: true,
                negated: *negated,
                pattern,
            },
            expr,
        )),
        AExpr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } => Some((
            Spine::Quantified {
                op: compare_op,
                right: unparenthesized(right),
                subquery: None,
                all: false,
            },
            left,
        )),
        AExpr::AllOp {
            left,
            compare_op,
            right,
        } => Some((
            Spine::Quantified {
                op: compare_op,
                right: unparenthesized(right),
                subquery: None,
                all: true,
            },
            left,
        )),
        AExpr::In {
            expr,
            target: InTarget::List(list),
            negated,
            global: _,
        } => Some((
            Spine::InList {
                list,
                negated: *negated,
            },
            expr,
        )),
        AExpr::In {
            expr,
            target: InTarget::Subquery(query),
            negated,
            global: _,
        } => Some((
            Spine::InSubquery {
                query,
                bound: None,
                negated: *negated,
            },
            expr,
        )),
        AExpr::Between {
            expr,
            negated,
            low,
            high,
        } => Some((
            Spine::Between {
                negated: *negated,
                low,
                high,
            },
            expr,
        )),
        AExpr::UnaryOp { op, expr } => Some((Spine::Unary { op }, expr)),
        AExpr::Nested(inner) => Some((Spine::Nested, inner)),
        AExpr::Identifier(_)
        | AExpr::CompoundIdentifier(_)
        | AExpr::CompoundFieldAccess { .. }
        | AExpr::JsonAccess { .. }
        | AExpr::IsUnknown(_)
        | AExpr::IsNotUnknown(_)
        | AExpr::IsJson { .. }
        | AExpr::IsNormalized { .. }
        | AExpr::In { .. }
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
        | AExpr::Value(_)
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
        | AExpr::MemberOf(_) => None,
    }
}

/// The number of the parameter a placeholder names, `$` and digits, read as
/// PG17's lexer reads it, by C's `atoi` (card C-2m, D-4): a 64-bit value that
/// stops at its greatest, cut to its low 32 bits as a signed int4. So
/// `$4294967297` is parameter 1; a number that is 0 or negative once cut is
/// 42P02, named as cut.
fn parameter_number(text: &str) -> Result<usize, BindError> {
    let digits = text
        .strip_prefix('$')
        .filter(|rest| !rest.is_empty() && rest.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or_else(|| not_supported("named placeholders"))?;
    // Digits alone fail to parse only when they are past an i64.
    let wide = digits.parse::<i64>().unwrap_or(i64::MAX);
    let number = wide as i32;
    match usize::try_from(number) {
        Ok(index) if index > 0 => Ok(index),
        _ => Err(BindError::NoParameter(number)),
    }
}

/// `NOT` over `test`, where the word was written inside the test (`IS NOT DISTINCT
/// FROM`, `NOT IN (SELECT …)`, `NOT EXISTS`): PG17 makes the one node of the other.
fn negation(test: Expr, negated: bool) -> Expr {
    if negated {
        Expr::node(PgType::bare(types::BOOL), Head::Not, vec![test], Vec::new())
    } else {
        test
    }
}

/// A use after the first of an operand that a BETWEEN, an IN list or a simple
/// CASE compares more than once (card C-2m, D-3): the operand is bound once,
/// and the first use holds it. A leaf (a constant, a parameter, a column
/// reference) is copied, one node for one node; any other operand is referred
/// to by a [`Head::Operand`] of its type and level, so that a tower of such
/// constructs binds to nodes linear in its depth. A later use of a later use
/// is the same reference, a leaf too.
fn later_use(operand: &Expr) -> Expr {
    if operand.args.is_empty() && operand.subqueries.is_empty() {
        return operand.clone();
    }
    use_of(operand)
}

/// A reference to an operand held once, a leaf's too.
fn use_of(operand: &Expr) -> Expr {
    let mut again = Expr::leaf(operand.ty, Head::Operand);
    again.var_level = operand.var_level;
    again
}

/// The cast written directly over a chain's leaf, parentheses aside: its place
/// in the chain and the type it names.
fn cast_over<'a>(chain: &[Spine<'a>]) -> Option<(usize, &'a DataType)> {
    let (at, part) = chain
        .iter()
        .enumerate()
        .rev()
        .find(|(_, part)| !matches!(part, Spine::Nested))?;
    match part {
        Spine::Cast { data_type } => Some((at, data_type)),
        _ => None,
    }
}

/// An expression without the parentheses round it.
fn unparenthesized(mut node: &AExpr) -> &AExpr {
    while let AExpr::Nested(inner) = node {
        node = inner;
    }
    node
}

/// Whether a bound operand is the literal NULL, which nothing has typed.
fn is_null_literal(expr: &Expr) -> bool {
    expr.ty.is_unknown() && matches!(expr.head, Head::Const { text: None })
}

impl Binder<'_> {
    /// Bind a parse-tree expression in the clause `clause` (the spine walk).
    pub(crate) fn bind_expr(&mut self, node: &AExpr, clause: Clause) -> Result<Expr, BindError> {
        let mut chain = Vec::new();
        let mut current = node;
        while let Some((mut part, tail)) = split(current) {
            // A quantified subquery is bound before the operand it is compared
            // with (PG17 `transformSubLink`; card C-2n, D-4).
            if let Spine::Quantified {
                right: AExpr::Subquery(query),
                subquery,
                ..
            } = &mut part
            {
                *subquery = Some(Box::new(self.bind_subquery(query, clause)?));
            }
            if let Spine::InSubquery { query, bound, .. } = &mut part {
                *bound = Some(Box::new(self.bind_subquery(query, clause)?));
            }
            chain.push(part);
            current = tail;
        }
        let mut bound = if let AExpr::Value(value) = current
            && let Value::Number(text, false) = &value.value
        {
            // The minuses over a number, parentheses aside, are the constant's sign
            // wherever it stands (§3.2; PG17 `doNegate`; card C-2q, D-5). A plus, a cast
            // or any other node over them ends that.
            let mut negated = false;
            while let Some(part) = chain.last() {
                match part {
                    Spine::Nested => {}
                    Spine::Unary {
                        op: UnaryOperator::Minus,
                    } => negated = !negated,
                    _ => break,
                }
                chain.pop();
            }
            let (ty, text) = types::number_literal(text, negated);
            Expr::leaf(ty, Head::Const { text: Some(text) })
        } else {
            match (current, cast_over(&chain)) {
                (AExpr::Array(array), Some((at, data_type))) => {
                    // The cast's type is read first, and the elements are cast to it (PG17
                    // `transformTypeCast`); to a type that is no array the array is cast.
                    let target = self.resolve_type(data_type)?;
                    let cast = types::is_array(target.oid).then_some(target);
                    let bound = self.bind_array(&array.elem, cast, clause)?;
                    chain.truncate(at);
                    coerce::coerce(self, bound, target, Context::Explicit, &Failure::Explicit)?
                }
                (leaf, _) => self.bind_leaf(leaf, clause)?,
            }
        };
        // The AND or OR written just below, parentheses aside: what an AND or an OR
        // takes its operand into (D-3).
        let mut written = None;
        while let Some(part) = chain.pop() {
            let below = written.take();
            written = match &part {
                Spine::Binary {
                    op: op @ (BinaryOperator::And | BinaryOperator::Or),
                    ..
                } => Some(matches!(op, BinaryOperator::And)),
                Spine::Nested => below,
                _ => None,
            };
            bound = self.finish(bound, part, below, clause)?;
        }
        Ok(bound)
    }

    /// Finish one node of a chain once its tail child is bound.
    fn finish(
        &mut self,
        left: Expr,
        part: Spine<'_>,
        written: Option<bool>,
        clause: Clause,
    ) -> Result<Expr, BindError> {
        let bool = PgType::bare(types::BOOL);
        match part {
            Spine::Nested => Ok(left),
            Spine::Binary {
                op: BinaryOperator::And,
                right,
            } => self.boolean_chain(left, right, true, written, clause),
            Spine::Binary {
                op: BinaryOperator::Or,
                right,
            } => self.boolean_chain(left, right, false, written, clause),
            Spine::Binary { op, right } => {
                let right = self.bind_expr(right, clause)?;
                self.operator(&binary_name(op), vec![left, right])
            }
            Spine::Cast { data_type } => {
                let target = self.resolve_type(data_type)?;
                coerce::coerce(self, left, target, Context::Explicit, &Failure::Explicit)
            }
            Spine::Is(test) => {
                let operand = match test {
                    // Any value can be tested for null-ness, an unknown one as it is (PG17's
                    // NullTest coerces nothing), so a parameter tested alone stays undetermined.
                    IsTest::Null | IsTest::NotNull => left,
                    // PG17 `transformBooleanTest`: the operand is coerced to boolean, named by its test.
                    IsTest::True => coerce::to_boolean(self, left, "IS TRUE")?,
                    IsTest::NotTrue => coerce::to_boolean(self, left, "IS NOT TRUE")?,
                    IsTest::False => coerce::to_boolean(self, left, "IS FALSE")?,
                    IsTest::NotFalse => coerce::to_boolean(self, left, "IS NOT FALSE")?,
                };
                Ok(Expr::node(bool, Head::Is(test), vec![operand], Vec::new()))
            }
            Spine::IsDistinctFrom { negated, right } => {
                let right = self.bind_expr(right, clause)?;
                // Against the literal NULL it is a null test of the other side, and
                // calls no function (PG17 `make_nulltest_from_distinct`; card C-2n, D-8).
                let tested = if is_null_literal(&right) {
                    Ok(left)
                } else if is_null_literal(&left) {
                    Ok(right)
                } else {
                    Err((left, right))
                };
                let (left, right) = match tested {
                    Ok(operand) => {
                        let test = if negated {
                            IsTest::Null
                        } else {
                            IsTest::NotNull
                        };
                        return Ok(Expr::node(bool, Head::Is(test), vec![operand], Vec::new()));
                    }
                    Err(operands) => operands,
                };
                // Else `=` is resolved on the operands as they are: they take no
                // common type first (card C-2n, D-8).
                let resolved = resolve_operator(self, "=", &[left.ty.oid, right.ty.oid])?;
                let operands = self.coerce_operands(vec![left, right], &resolved)?;
                let head = Head::IsDistinctFrom {
                    operator: self.op_head(&resolved),
                };
                Ok(negation(
                    Expr::node(bool, head, operands, Vec::new()),
                    negated,
                ))
            }
            Spine::Like {
                ilike,
                negated,
                pattern,
            } => {
                let pattern = self.bind_expr(pattern, clause)?;
                // PG17 names the operator by its symbol (`transformAExprLike`): the
                // catalog has no operator called LIKE (card C-2h, D-4).
                let name = match (ilike, negated) {
                    (false, false) => "~~",
                    (false, true) => "!~~",
                    (true, false) => "~~*",
                    (true, true) => "!~~*",
                };
                self.operator(name, vec![left, pattern])
            }
            Spine::Quantified {
                op,
                right,
                subquery,
                all,
            } => self.quantified(left, op, right, subquery, all, clause),
            Spine::InList { list, negated } => self.bind_in_list(left, list, negated, clause),
            Spine::InSubquery { bound, negated, .. } => {
                // The subquery was bound first, on the way down (PG17 `transformSubLink`;
                // card C-2n, D-4; card C-2r, D-3).
                let Some(mut bound) = bound.map(|bound| *bound) else {
                    return Err(not_supported("that IN form"));
                };
                if bound.outputs.len() != 1 {
                    return Err(BindError::SubqueryTooManyColumns);
                }
                let ty = bound.outputs[0].r#type;
                let resolved = resolve_operator(self, "=", &[left.ty.oid, ty.oid])?;
                let mut operands = self.coerce_operands(vec![left], &resolved)?;
                let left = operands.pop().unwrap_or_else(Expr::placeholder);
                // The subquery's output takes the operator's right input type
                // (card C-2d, follow-up C-2c-F1), as an ANY/ALL subquery's does.
                self.coerce_subquery_output(&mut bound, &resolved)?;
                let head = Head::Quantified {
                    quantifier: Quantifier::Any,
                    op: self.op_head(&resolved),
                };
                Ok(negation(
                    Expr::node(bool, head, vec![left], vec![bound]),
                    negated,
                ))
            }
            Spine::Between { negated, low, high } => {
                // BETWEEN is two comparisons (§4), as PG17's `transformAExprBetween` builds
                // them, of one operand: bound once, and held by the first (card C-2m, D-3).
                let (head, first_op, second_op) = if negated {
                    // `x < low OR x > high`.
                    (Head::Or, "<", ">")
                } else {
                    // `x >= low AND x <= high`.
                    (Head::And, ">=", "<=")
                };
                let again = later_use(&left);
                let low = self.bind_expr(low, clause)?;
                let first = self.operator(first_op, vec![left, low])?;
                let again = self.determined(again);
                let high = self.bind_expr(high, clause)?;
                let second = self.operator(second_op, vec![again, high])?;
                Ok(Expr::node(bool, head, vec![first, second], Vec::new()))
            }
            Spine::Unary {
                op: UnaryOperator::Not,
            } => {
                let operand = coerce::to_boolean(self, left, "NOT")?;
                Ok(Expr::node(bool, Head::Not, vec![operand], Vec::new()))
            }
            Spine::Unary { op } => self.operator(unary_name(op), vec![left]),
        }
    }

    /// AND or OR (§1.3, n-ary): each operand is coerced to boolean in
    /// assignment context (§3.7), the left one first, as PG17's
    /// `transformBoolExpr` does; a left operand of the same kind takes the
    /// right one as its last argument, as `makeAndExpr` and `makeOrExpr`
    /// build them.
    fn boolean_chain(
        &mut self,
        left: Expr,
        right: &AExpr,
        is_and: bool,
        written: Option<bool>,
        clause: Clause,
    ) -> Result<Expr, BindError> {
        let word = if is_and { "AND" } else { "OR" };
        let head_kind = if is_and { Head::And } else { Head::Or };
        let bool = PgType::bare(types::BOOL);
        let left = coerce::to_boolean(self, left, word)?;
        let right = self.bind_expr(right, clause)?;
        let right = coerce::to_boolean(self, right, word)?;
        if written == Some(is_and) {
            let (_, _, head, mut args, _) = left.into_parts();
            args.push(right);
            return Ok(Expr::node(bool, head, args, Vec::new()));
        }
        Ok(Expr::node(bool, head_kind, vec![left, right], Vec::new()))
    }

    /// An operator call on bound operands: resolved by §3.5, the operands
    /// coerced to its parameter types. A USING or NATURAL join's comparison
    /// is one too (§2.4).
    pub(crate) fn operator(&mut self, name: &str, operands: Vec<Expr>) -> Result<Expr, BindError> {
        let inputs: Vec<u32> = operands.iter().map(|o| o.ty.oid).collect();
        let resolved = resolve_operator(self, name, &inputs)?;
        let operands = self.coerce_operands(operands, &resolved)?;
        let head = Head::Op(self.op_head(&resolved));
        let ty = coerce::check_result_type(resolved.result, &resolved.function.name)?;
        Ok(Expr::node(ty, head, operands, Vec::new()))
    }

    /// The operator part of a resolved call, with its negator's implementing
    /// function when the operator has one (§5.1's step 4; card C-2h, D-3).
    pub(crate) fn op_head(&self, resolved: &Resolved) -> OpHead {
        OpHead {
            operator: resolved.name.clone(),
            id: resolved.id,
            function: resolved.function.clone(),
            negator: resolved.negator.clone(),
        }
    }

    /// Coerce bound operands to a resolved call's parameter types in the
    /// implicit context (§3.4).
    pub(crate) fn coerce_operands(
        &mut self,
        operands: Vec<Expr>,
        resolved: &Resolved,
    ) -> Result<Vec<Expr>, BindError> {
        let mut out = Vec::with_capacity(operands.len());
        for (operand, &param) in operands.into_iter().zip(&resolved.args) {
            let operand = if param == types::ANY {
                // `"any"` accepts every argument with no coercion; an unknown one stays unknown.
                operand
            } else {
                coerce::coerce(
                    self,
                    operand,
                    PgType::bare(param),
                    Context::Implicit,
                    &Failure::Implicit,
                )?
            };
            out.push(operand);
        }
        Ok(out)
    }

    /// `x op ANY|ALL (array or subquery)`. The array operand stays in the
    /// node as its second argument, after the coerced expression, so that
    /// §5.1's record holds every read and call inside it (card C-2c, D-4);
    /// its element type resolves the operator, as at card C-2a. The operand
    /// then takes the operator's right input type, as PG17 casts it
    /// (`make_scalar_array_op`; `make_fn_arguments` for a subquery's output,
    /// coerced inside its query): the cast's function is recorded (card C-2d,
    /// follow-up C-2c-F1). A subquery operand is one subquery of the node, and
    /// was bound before `left` (`subquery`; card C-2n, D-4); an array is bound
    /// here, after it.
    fn quantified(
        &mut self,
        left: Expr,
        op: &BinaryOperator,
        right: &AExpr,
        subquery: Option<Box<Subquery>>,
        all: bool,
        clause: Clause,
    ) -> Result<Expr, BindError> {
        let name = binary_name(op);
        let quantifier = if all {
            Quantifier::All
        } else {
            Quantifier::Any
        };
        let mut bound = match subquery {
            Some(bound) if bound.outputs.len() != 1 => {
                return Err(BindError::SubqueryTooManyColumns);
            }
            Some(bound) => *bound,
            None => {
                let right = self.bind_expr(right, clause)?;
                // An unknown operand stays one while the operator is resolved, and takes
                // the array type of its right input (PG17 `make_scalar_array_op`; card
                // C-2y, D-4).
                if !right.ty.is_unknown() && !types::is_array(right.ty.oid) {
                    return Err(BindError::ArrayRequired);
                }
                return self.array_comparison(left, &name, quantifier, right);
            }
        };
        let resolved = resolve_operator(self, &name, &[left.ty.oid, bound.outputs[0].r#type.oid])?;
        let mut operands = self.coerce_operands(vec![left], &resolved)?;
        let left = operands.pop().unwrap_or_else(Expr::placeholder);
        self.coerce_subquery_output(&mut bound, &resolved)?;
        let head = Head::Quantified {
            quantifier,
            op: self.op_head(&resolved),
        };
        Ok(Expr::node(
            PgType::bare(types::BOOL),
            head,
            vec![left],
            vec![bound],
        ))
    }

    /// `left op ANY|ALL (array)`, of `= ANY (ARRAY[…])` and of an IN list's constants
    /// alike (PG17 `make_scalar_array_op`): the node's arguments are the expression
    /// and the array.
    fn array_comparison(
        &mut self,
        left: Expr,
        name: &str,
        quantifier: Quantifier,
        array: Expr,
    ) -> Result<Expr, BindError> {
        let element = types::array_element(array.ty.oid).unwrap_or(types::UNKNOWN);
        let resolved = resolve_operator(self, name, &[left.ty.oid, element])?;
        let mut args = self.coerce_operands(vec![left], &resolved)?;
        args.push(self.coerce_array_operand(array, &resolved, name)?);
        let head = Head::Quantified {
            quantifier,
            op: self.op_head(&resolved),
        };
        Ok(Expr::node(
            PgType::bare(types::BOOL),
            head,
            args,
            Vec::new(),
        ))
    }

    /// An ANY/ALL array operand coerced, in the implicit context, to the array
    /// type of the resolved operator's right input: the cast node's method is
    /// the element cast's and its function the element cast's (PG17
    /// `make_scalar_array_op` casts the array to the array of the operator's
    /// right input, through `build_coercion_expression`). No cast is built,
    /// and none recorded, when the element already is of that type (card
    /// C-2d, D-3, D-4). The operator was resolved over the element type, so
    /// the conversion exists; `Failure::Implicit` is unreachable here.
    fn coerce_array_operand(
        &mut self,
        array: Expr,
        resolved: &Resolved,
        name: &str,
    ) -> Result<Expr, BindError> {
        // Every type of §3.1 that an operator of the slice takes has an array
        // type: a right input without one is outside the slice.
        let target = types::array_of(resolved.args[1])
            .map(PgType::bare)
            .ok_or_else(|| not_supported(format!("{name} ANY/ALL over a type without an array")))?;
        coerce::coerce(self, array, target, Context::Implicit, &Failure::Implicit)
    }

    /// A subquery operand's one output (of `op ANY|ALL (subquery)` and of `IN
    /// (subquery)`) coerced, in the implicit context, to the resolved
    /// operator's right input type, by a cast node over the output expression
    /// inside the subquery's own query, wherever that one output is written;
    /// the output's type follows, in the query's outputs and in the subquery's
    /// (card C-2d, D-3). PG17 `transformSubLink` and `make_row_comparison_op`
    /// cast the operand the sublink's output type stands for. The operator was
    /// resolved over the output's type, so the conversion exists: the
    /// construct's failure is unreachable here.
    fn coerce_subquery_output(
        &mut self,
        subquery: &mut Subquery,
        resolved: &Resolved,
    ) -> Result<(), BindError> {
        let target = PgType::bare(resolved.args[1]);
        coerce_set_outputs(self, &mut subquery.query.body, 0, &[target], &|_| {
            Failure::Common(resolved.name.clone())
        })?;
        let outputs = set_outputs(&subquery.query.body).to_vec();
        // The three lists are one: the body's, the query's and the subquery's
        // (card C-2e, follow-up C-2d-F2).
        subquery.query.outputs = outputs.clone();
        subquery.outputs = outputs;
        Ok(())
    }

    /// Bind a node that ends a chain.
    fn bind_leaf(&mut self, node: &AExpr, clause: Clause) -> Result<Expr, BindError> {
        match node {
            AExpr::Identifier(id) => self.resolve_column(std::slice::from_ref(id), clause),
            AExpr::CompoundIdentifier(parts) => self.resolve_column(parts, clause),
            AExpr::Value(value) => self.bind_value(value),
            AExpr::TypedString(typed) => {
                let Value::SingleQuotedString(text) = &typed.value.value else {
                    return Err(not_supported("typed literals of that kind"));
                };
                let target = self.resolve_type(&typed.data_type)?;
                let constant = Expr::leaf(
                    types::unknown(),
                    Head::Const {
                        text: Some(text.clone()),
                    },
                );
                coerce::coerce(
                    self,
                    constant,
                    target,
                    Context::Explicit,
                    &Failure::Explicit,
                )
            }
            AExpr::Function(function) => self.bind_function(function, clause),
            AExpr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => self.bind_case(operand, conditions, else_result, clause),
            AExpr::Exists { subquery, negated } => {
                let bound = self.bind_subquery(subquery, clause)?;
                let bool = PgType::bare(types::BOOL);
                let exists = Expr::node(bool, Head::Exists, Vec::new(), vec![bound]);
                Ok(negation(exists, *negated))
            }
            AExpr::Subquery(query) => {
                let bound = self.bind_subquery(query, clause)?;
                if bound.outputs.len() != 1 {
                    return Err(BindError::SubqueryNotScalar);
                }
                let ty = bound.outputs[0].r#type;
                Ok(Expr::node(
                    ty,
                    Head::ScalarSubquery,
                    Vec::new(),
                    vec![bound],
                ))
            }
            AExpr::Array(array) => self.bind_array(&array.elem, None, clause),
            AExpr::Interval(interval) => {
                // `interval('1 day')`: the pin nests the parenthesized constant, and
                // PG17's grammar has no call of the keyword (§3.5; card C-2k, D-6).
                if let AExpr::Nested(inner) = interval.value.as_ref() {
                    return Err(BindError::TypeKeywordCall {
                        token: first_token_of(inner),
                    });
                }
                let AExpr::Value(value) = interval.value.as_ref() else {
                    return Err(not_supported("INTERVAL over a non-string"));
                };
                let Value::SingleQuotedString(text) = &value.value else {
                    return Err(not_supported("INTERVAL over a non-string"));
                };
                if interval.leading_field.is_some() || interval.last_field.is_some() {
                    return Err(not_supported("INTERVAL with fields"));
                }
                let (precision, notice) = types::precision_typmod(
                    interval.fractional_seconds_precision,
                    "INTERVAL",
                    false,
                );
                if let Some(notice) = notice {
                    self.notice(notice);
                }
                let target =
                    PgType::with_typmod(types::INTERVAL, types::interval_typmod(precision));
                let constant = Expr::leaf(
                    types::unknown(),
                    Head::Const {
                        text: Some(text.clone()),
                    },
                );
                coerce::coerce(
                    self,
                    constant,
                    target,
                    Context::Explicit,
                    &Failure::Explicit,
                )
            }
            AExpr::UnaryOp { .. } | AExpr::BinaryOp { .. } => {
                Err(BindError::NoStatement(usize::MAX))
            }
            AExpr::Nested(_) => Err(BindError::NoStatement(usize::MAX)),
            AExpr::Cast { .. }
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
            | AExpr::In {
                target: InTarget::List(_) | InTarget::Subquery(_),
                ..
            }
            | AExpr::Between { .. } => Err(BindError::NoStatement(usize::MAX)),
            AExpr::CompoundFieldAccess { .. }
            | AExpr::JsonAccess { .. }
            | AExpr::IsUnknown(_)
            | AExpr::IsNotUnknown(_)
            | AExpr::IsJson { .. }
            | AExpr::IsNormalized { .. }
            | AExpr::In {
                target: InTarget::Unnest(_) | InTarget::Table { .. },
                ..
            }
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
            | AExpr::GroupingSets(_)
            | AExpr::Cube(_)
            | AExpr::Rollup(_)
            | AExpr::Tuple(_)
            | AExpr::Struct { .. }
            | AExpr::Named { .. }
            | AExpr::Dictionary(_)
            | AExpr::Map(_)
            | AExpr::MatchAgainst { .. }
            | AExpr::Wildcard(_)
            | AExpr::QualifiedWildcard(_, _)
            | AExpr::OuterJoin(_)
            | AExpr::Prior(_)
            | AExpr::Lambda(_)
            | AExpr::MemberOf(_) => {
                // The surface pass refused these before the binder ran (B4).
                Err(BindError::NoStatement(usize::MAX))
            }
        }
    }

    /// A literal (§3.2).
    fn bind_value(&mut self, value: &Value) -> Result<Expr, BindError> {
        match value {
            Value::Number(text, false) => {
                let (ty, text) = types::number_literal(text, false);
                Ok(Expr::leaf(ty, Head::Const { text: Some(text) }))
            }
            Value::SingleQuotedString(text) => Ok(Expr::leaf(
                types::unknown(),
                Head::Const {
                    text: Some(text.clone()),
                },
            )),
            Value::Boolean(value) => Ok(Expr::leaf(
                PgType::bare(types::BOOL),
                Head::Const {
                    text: Some(value.to_string()),
                },
            )),
            Value::Null => Ok(Expr::leaf(types::unknown(), Head::Const { text: None })),
            Value::Placeholder(text) => {
                let index = parameter_number(text)?;
                // Every parameter written is counted, so one never coerced is 42P18 (§3.3).
                self.note_param(index);
                // The type given for it or, with none, the first it was coerced to; still
                // undetermined, unknown until then (§3.3; card C-2n, D-3).
                let oid = match self.param_type(index) {
                    0 => types::UNKNOWN,
                    oid => oid,
                };
                let ty = PgType::bare(oid);
                Ok(Expr::leaf(ty, Head::Param { index }))
            }
            Value::Number(_, true) => Err(not_supported("long integer literals")),
            Value::DoubleQuotedString(_) => Err(not_supported("double-quoted string constants")),
            Value::TripleSingleQuotedString(_) | Value::TripleDoubleQuotedString(_) => {
                Err(not_supported("triple-quoted string constants"))
            }
            Value::DollarQuotedString(_) => Err(not_supported("dollar-quoted string constants")),
            Value::EscapedStringLiteral(_) => Err(not_supported("escape string constants")),
            Value::UnicodeStringLiteral(_) => {
                Err(not_supported("unicode-escaped string constants"))
            }
            Value::NationalStringLiteral(_) => {
                Err(not_supported("national character string constants"))
            }
            Value::QuoteDelimitedStringLiteral(_)
            | Value::NationalQuoteDelimitedStringLiteral(_) => {
                Err(not_supported("quote-delimited string constants"))
            }
            Value::HexStringLiteral(_) => Err(not_supported("hexadecimal string constants")),
            Value::SingleQuotedByteStringLiteral(_)
            | Value::DoubleQuotedByteStringLiteral(_)
            | Value::TripleSingleQuotedByteStringLiteral(_)
            | Value::TripleDoubleQuotedByteStringLiteral(_) => {
                Err(not_supported("bit string constants"))
            }
            Value::SingleQuotedRawStringLiteral(_)
            | Value::DoubleQuotedRawStringLiteral(_)
            | Value::TripleSingleQuotedRawStringLiteral(_)
            | Value::TripleDoubleQuotedRawStringLiteral(_) => {
                Err(not_supported("raw string constants"))
            }
        }
    }

    /// `ARRAY[…]`: one type for its elements (§3.6), the array's, with the
    /// typmod its elements share when every element is of one type and one
    /// typmod, else none (PG17 `exprTypmod`, the `ArrayExpr` case; card C-2e,
    /// follow-up C-2d-F1). Each element is bound in the clause the `ARRAY[…]`
    /// is written in, so that an aggregate inside one is placed as §2.6 says
    /// (card C-2d, follow-up C-2c-F4). `cast` is the array type of a cast written over it:
    /// every element is then cast to its element type, with its typmod, and the array is of
    /// that type (PG17 `transformArrayExpr`; card C-2n, D-8; card C-2u, D-7). Where one
    /// element is an array the others are too, and the array, of one dimension more, is of
    /// the same type; an `ARRAY[…]` written as an element is under the same cast (card
    /// C-2y, D-5).
    fn bind_array(
        &mut self,
        elements: &[AExpr],
        cast: Option<PgType>,
        clause: Clause,
    ) -> Result<Expr, BindError> {
        if elements.is_empty() {
            return Err(not_supported("ARRAY[]"));
        }
        // PG17's grammar lists rows in brackets alone, `[1]` with no ARRAY, or expressions
        // alone (`array_expr`; card C-2y, D-5).
        let row = |element: &AExpr| matches!(element, AExpr::Array(array) if !array.named);
        let rows = elements.first().is_some_and(row);
        if let Some(other) = elements.iter().find(|element| row(element) != rows) {
            return Err(match other {
                AExpr::Array(array) if array.named => near("ARRAY"),
                AExpr::Nested(_) | AExpr::Subquery(_) => near("("),
                AExpr::Value(value) => near(&value.to_string()),
                _ if rows => near(","),
                _ => near("["),
            });
        }
        let mut nested = false;
        let mut bound = Vec::with_capacity(elements.len());
        for element in elements {
            let value = match unparenthesized(element) {
                AExpr::Array(array) => self.bind_array(&array.elem, cast, clause)?,
                _ => self.bind_expr(element, clause)?,
            };
            nested |= types::is_array(value.ty.oid);
            bound.push(value);
        }
        let (element, context, failure) = match cast {
            Some(cast) if nested => (cast, Context::Explicit, Failure::Explicit),
            Some(cast) => {
                let element = types::array_element(cast.oid).unwrap_or(types::UNKNOWN);
                let element = PgType::with_typmod(element, cast.typmod);
                (element, Context::Explicit, Failure::Explicit)
            }
            None => {
                let types_in: Vec<PgType> = bound.iter().map(|e| e.ty).collect();
                let common = common_type(self, &types_in, "ARRAY")?;
                (common, Context::Implicit, Failure::Implicit)
            }
        };
        let mut coerced = Vec::with_capacity(bound.len());
        for value in bound {
            coerced.push(coerce::coerce(self, value, element, context, &failure)?);
        }
        match cast {
            Some(cast) => Ok(Expr::node(cast, Head::Array, coerced, Vec::new())),
            None => Self::array_of(element, coerced),
        }
    }

    /// The array of elements already of the type `common`; of arrays, an array of the
    /// same type (card C-2y, D-5).
    fn array_of(common: PgType, coerced: Vec<Expr>) -> Result<Expr, BindError> {
        let array = if types::is_array(common.oid) {
            common.oid
        } else {
            types::array_of(common.oid)
                .ok_or_else(|| not_supported(format!("{}[]", types::format_type(common))))?
        };
        // The typmod is read off the elements as coerced: PG17's `exprTypmod` reads
        // the `ArrayExpr`'s elements, which are the coerced ones (card C-2e, D-2).
        let typmod = coerced.first().map_or(-1, |first| {
            if coerced.iter().all(|e| e.ty == first.ty) {
                first.ty.typmod
            } else {
                -1
            }
        });
        Ok(Expr::node(
            PgType::with_typmod(array, typmod),
            Head::Array,
            coerced,
            Vec::new(),
        ))
    }

    /// The type of a later use of an operand that is a parameter: a copy of
    /// one that was undetermined takes the type the comparisons before it gave
    /// the parameter, as the parameter written again would (§3.3: one
    /// parameter has one type; card C-2m). Every other node is as it was. For
    /// BETWEEN's second comparison, and the comparisons of an IN list's
    /// elements of one common type and the operand after them (card C-2n, D-6).
    fn determined(&self, mut operand: Expr) -> Expr {
        if operand.ty.is_unknown()
            && let Head::Param { index } = operand.head
        {
            let oid = self.param_type(index);
            if oid != 0 {
                operand.ty = PgType::bare(oid);
            }
        }
        operand
    }

    /// `x [NOT] IN (a, b, ...)` (PG17's `transformAExprIn`; card C-2u, D-2): an OR of
    /// `=` comparisons, NOT IN an AND of `<>`, of one operand, bound once and held by
    /// the first (card C-2m, D-3). The operand, `left`, comes bound, from the spine (card
    /// C-2r, D-3); then every element is bound. Two or more elements that hold no
    /// column of the level take one common type with the operand, where there is
    /// one, and are compared first, as one array, `= ANY` or `<> ALL`; each other
    /// element is compared as it is, in written order (card C-2n, D-6). One comparison
    /// alone stands under no OR or AND.
    fn bind_in_list(
        &mut self,
        left: Expr,
        list: &[AExpr],
        negated: bool,
        clause: Clause,
    ) -> Result<Expr, BindError> {
        let mut operand = later_use(&left);
        // The first comparison holds the operand, each other a later use of it.
        let mut held = Some(left);
        let level = self.column_level();
        let mut constants = Vec::new();
        let mut others = Vec::new();
        for (place, element) in list.iter().enumerate() {
            let first_rte = self.rte.len();
            let bound = self.bind_expr(element, clause)?;
            let (columns, _) = argument_levels(
                std::slice::from_ref(&bound),
                self.rte.get(first_rte..).unwrap_or_default(),
                level,
            );
            // A VALUES list is a query of its own that has no column: one named there is an
            // outer query's.
            if columns == Some(level) && clause != Clause::Values {
                others.push((place, bound));
            } else {
                constants.push((place, bound));
            }
        }
        let (name, quantifier, joined) = if negated {
            ("<>", Quantifier::All, Head::And)
        } else {
            ("=", Quantifier::Any, Head::Or)
        };
        let common = if constants.len() < 2 {
            None
        } else {
            let mut inputs = vec![operand.ty];
            inputs.extend(constants.iter().map(|(_, element)| element.ty));
            // No common type is no fault here: each element is then compared as it is.
            common_type(self, &inputs, "IN")
                .ok()
                .filter(|common| types::array_of(common.oid).is_some())
        };
        let mut result = None;
        if let Some(common) = common {
            let common = PgType::bare(common.oid);
            let mut coerced = Vec::with_capacity(constants.len());
            for (_, element) in std::mem::take(&mut constants) {
                coerced.push(coerce::coerce(
                    self,
                    element,
                    common,
                    Context::Implicit,
                    &Failure::Implicit,
                )?);
            }
            let array = Self::array_of(common, coerced)?;
            let left = held.take().unwrap_or_else(Expr::placeholder);
            result = Some(self.array_comparison(left, name, quantifier, array)?);
            // The comparison gave the parameter its type.
            operand = self.determined(operand);
        } else {
            others.append(&mut constants);
            others.sort_by_key(|(place, _)| *place);
        }
        // Each gets the operand as it stands now, whatever type a comparison
        // here gives a parameter: `$1 IN (a, c)` is the 42P08 of two types.
        for (_, element) in others {
            let left = held.take().unwrap_or_else(|| later_use(&operand));
            let next = self.operator(name, vec![left, element])?;
            result = Some(match result {
                None => next,
                // Two at a time, as PG17 joins them: this is no AND or OR that was
                // written, whose operands are one list.
                Some(before) => Expr::node(
                    PgType::bare(types::BOOL),
                    joined.clone(),
                    vec![before, next],
                    Vec::new(),
                ),
            });
        }
        // The grammar takes no empty list.
        result.ok_or_else(|| not_supported("that IN form"))
    }

    /// The level whose columns are the current query's own, for D-6's question
    /// whether an element holds one: the innermost level, but directly in a
    /// join's ON condition, whose level only lends the join's inputs to it, the
    /// FROM clause's, which those inputs are entries of (card C-2n, D-6).
    fn column_level(&self) -> usize {
        let level = self.level();
        match self.barriers.last() {
            Some((from, Barrier::JoinOn)) if from + 1 == level => *from,
            _ => level,
        }
    }

    /// Bind a subquery of an expression of `clause`: its own levels above the current
    /// ones. The level the clause is of keeps the clause's place, for an aggregate
    /// written in the subquery that belongs to it (card C-2s, D-1). A VALUES list
    /// opens no level of its own, so the level here is another clause's, whose place it
    /// holds already; that of a LIMIT or OFFSET, a set operation's empty one among them,
    /// holds the place `bind_count` wrote (card C-2p, D-3; card C-2u, rework R1).
    pub(crate) fn bind_subquery(
        &mut self,
        query: &sqlparser::ast::Query,
        clause: Clause,
    ) -> Result<Subquery, BindError> {
        self.keep_place(clause);
        let bound = self.bind_query(query)?;
        Ok(Subquery {
            outputs: bound.outputs.clone(),
            query: Box::new(bound),
        })
    }

    /// Keep the place of `clause` on the level it is of, before a query written in it binds.
    fn keep_place(&mut self, clause: Clause) {
        let level = self.column_level();
        if !opens_no_level(clause)
            && let Some(level) = self.levels.get_mut(level)
        {
            level.place = Self::aggregate_place(clause);
        }
    }

    /// CASE (§3.6): the results take one type, ELSE first. In PG17's order
    /// (`transformCaseExpr`; card C-2n, D-7): the operand, an unknown one text at
    /// once; each WHEN with its comparison, then its result; ELSE. Each WHEN
    /// of a simple CASE is `operand = value`, resolved by itself on the
    /// operand's type and the value's: the operand and the WHENs take no common
    /// type. Each of a searched CASE is coerced to boolean.
    fn bind_case(
        &mut self,
        operand: &Option<Box<AExpr>>,
        conditions: &[sqlparser::ast::CaseWhen],
        else_result: &Option<Box<AExpr>>,
        clause: Clause,
    ) -> Result<Expr, BindError> {
        // The operand is bound once and is the node's first argument, as bound;
        // each comparison reads it (card C-2m, D-3).
        let held = match operand {
            None => None,
            Some(operand) => {
                let bound = self.bind_expr(operand, clause)?;
                Some(self.unknown_to_text(bound)?)
            }
        };
        let mut pairs = Vec::with_capacity(conditions.len());
        for when in conditions {
            let condition = self.bind_expr(&when.condition, clause)?;
            let condition = match &held {
                Some(operand) => self.operator("=", vec![use_of(operand), condition])?,
                None => coerce::to_boolean(self, condition, "CASE/WHEN")?,
            };
            pairs.push((condition, self.bind_expr(&when.result, clause)?));
        }
        // No ELSE is `ELSE NULL`, to PG17 too.
        let else_bound = match else_result {
            None => Expr::placeholder(),
            Some(expr) => self.bind_expr(expr, clause)?,
        };
        // The results: ELSE first, then the THEN results (§3.6). A CASE with
        // no ELSE has PG17's implicit `ELSE NULL`, an unknown input first
        // (`transformCaseExpr`), and it is the node's argument as a written
        // one is (card C-2u, D-6).
        let mut result_types: Vec<PgType> = Vec::with_capacity(conditions.len() + 1);
        result_types.push(else_bound.ty);
        for (_, result) in &pairs {
            result_types.push(result.ty);
        }
        let common = common_type(self, &result_types, "CASE")?;
        // Coerced in that order too, which decides the fault named.
        let else_bound = coerce::coerce(
            self,
            else_bound,
            common,
            Context::Implicit,
            &Failure::Implicit,
        )?;
        let mut args = Vec::with_capacity(2 * pairs.len() + 2);
        args.extend(held);
        for (condition, result) in pairs {
            args.push(condition);
            args.push(coerce::coerce(
                self,
                result,
                common,
                Context::Implicit,
                &Failure::Implicit,
            )?);
        }
        args.push(else_bound);
        let head = Head::Case {
            has_operand: operand.is_some(),
            whens: conditions.len(),
        };
        Ok(Expr::node(common, head, args, Vec::new()))
    }

    /// A function call (§3.5), or COALESCE, GREATEST, LEAST or NULLIF (§3.6).
    fn bind_function(&mut self, function: &Function, clause: Clause) -> Result<Expr, BindError> {
        let FunctionArguments::List(list) = &function.args else {
            return Err(not_supported("subquery arguments"));
        };
        let mut notices = Vec::new();
        let name = crate::bind::name::object_name(&function.name, &mut notices)?;
        self.notices.extend(notices);
        // A type keyword in function position is no call in PG17's grammar: 42601
        // before any argument is bound and before resolution (§3.5; card C-2k, D-6).
        if let [ObjectNamePart::Identifier(id)] = function.name.0.as_slice()
            && id.quote_style.is_none()
            && name
                .parts
                .first()
                .is_some_and(|part| TYPE_KEYWORDS.contains(&part.as_str()))
        {
            return Err(BindError::TypeKeywordCall {
                token: first_token(&function.args),
            });
        }
        // The special forms of §3.6 by their keyword: unqualified and unquoted.
        // A quoted `"coalesce"` is a function of that name (§2.1), as PG17 has it.
        let mut keyword = None;
        if let [ObjectNamePart::Identifier(id)] = function.name.0.as_slice()
            && id.quote_style.is_none()
        {
            keyword = name.parts.first().map(String::as_str);
        }
        // These are constructs of PG17's grammar, which stops at DISTINCT or ALL in
        // them, and at the `)` of an empty list (card C-2o, D-5; NULLIF's two arguments
        // are counted below).
        if let Some("coalesce" | "greatest" | "least" | "nullif") = keyword
            && let Some(treatment) = list.duplicate_treatment
        {
            return Err(near(match treatment {
                DuplicateTreatment::Distinct => "DISTINCT",
                DuplicateTreatment::All => "ALL",
            }));
        }
        if let Some("coalesce" | "greatest" | "least") = keyword
            && list.args.is_empty()
        {
            return Err(near(")"));
        }
        if let Some(keyword) = keyword {
            match keyword {
                "coalesce" | "greatest" | "least" => {
                    let mut bound = Vec::new();
                    for arg in &list.args {
                        bound.push(self.bind_function_arg(arg, clause)?);
                    }
                    let types_in: Vec<PgType> = bound.iter().map(|e| e.ty).collect();
                    let common = common_type(self, &types_in, &name.parts[0].to_uppercase())?;
                    let mut coerced = Vec::with_capacity(bound.len());
                    for element in bound {
                        coerced.push(coerce::coerce(
                            self,
                            element,
                            common,
                            Context::Implicit,
                            &Failure::Implicit,
                        )?);
                    }
                    let head = match name.parts[0].as_str() {
                        "coalesce" => Head::Coalesce,
                        "greatest" => Head::Greatest,
                        _ => Head::Least,
                    };
                    return Ok(Expr::node(common, head, coerced, Vec::new()));
                }
                "nullif" => {
                    let mut bound = Vec::new();
                    for arg in &list.args {
                        bound.push(self.bind_function_arg(arg, clause)?);
                    }
                    if bound.len() != 2 {
                        return Err(BindError::FunctionNotFound("nullif()".to_owned()));
                    }
                    let mut bound = bound.into_iter();
                    let left = bound.next().unwrap_or_else(|| {
                        Expr::leaf(types::unknown(), Head::Const { text: None })
                    });
                    let right = bound.next().unwrap_or_else(|| {
                        Expr::leaf(types::unknown(), Head::Const { text: None })
                    });
                    let resolved = resolve_operator(self, "=", &[left.ty.oid, right.ty.oid])?;
                    let operands = self.coerce_operands(vec![left, right], &resolved)?;
                    let ty = operands
                        .first()
                        .map(|e| e.ty)
                        .unwrap_or_else(types::unknown);
                    let head = Head::Nullif {
                        function: resolved.function.clone(),
                    };
                    return Ok(Expr::node(ty, head, operands, Vec::new()));
                }
                _ => {}
            }
        }
        // Arguments. The pin builds a parenthesized one-row VALUES list in an
        // expression, `(VALUES (x))`, as a call named `VALUES`: its values are
        // bound as a VALUES row's are, so that an aggregate in one is refused
        // naming VALUES, as PG17's `transformValuesClause` refuses it (card
        // C-2f, NIT-7).
        let clause = if keyword == Some("values") {
            self.keep_place(clause);
            Clause::Values
        } else {
            clause
        };
        let mut bound = Vec::new();
        let mut star = false;
        // The entries the arguments add to the range table while they bind are
        // theirs: the FROM subqueries of their subqueries, which no expression
        // of the arguments holds (card C-2i, rework R1). `first_rte` is where
        // they begin.
        let first_rte = self.rte.len();
        for arg in &list.args {
            match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => star = true,
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                    bound.push(self.bind_expr(expr, clause)?)
                }
                FunctionArg::Unnamed(_) => return Err(not_supported("wildcard arguments")),
                FunctionArg::Named { .. } | FunctionArg::ExprNamed { .. } => {
                    return Err(not_supported("named arguments"));
                }
            }
        }
        // What only an aggregate takes, asked once the call is resolved: after a fault
        // of an argument and 42883, before the cast's input is read and before the
        // aggregate's place and nesting (PG17 `ParseFuncOrColumn`; card C-2o, D-5).
        let resolved = resolve_function(self, &function.name, &bound, star)?;
        let distinct = matches!(list.duplicate_treatment, Some(DuplicateTreatment::Distinct));
        if resolved.as_ref().is_some_and(|resolved| resolved.aggregate) {
            if bound.is_empty() && !star {
                return Err(BindError::AggregateNeedsStar(name.parts.join(".")));
            }
        } else if star {
            return Err(BindError::StarOnFunction(name.parts.join(".")));
        } else if distinct {
            return Err(BindError::DistinctOnFunction(name.parts.join(".")));
        }
        match resolved {
            None => {
                // A function-style cast (§3.5, step 3): the name is a type's.
                let mut idents = Vec::new();
                for part in &function.name.0 {
                    match part {
                        ObjectNamePart::Identifier(id) => idents.push(id.clone()),
                        ObjectNamePart::Function(_) => {
                            return Err(not_supported("function parts in qualified names"));
                        }
                    }
                }
                // A type outside §3.1 is refused as a written one is (§3.1):
                // `bpchar('x')` names a type the slice has no value of.
                let oid = self.type_named(&idents)?;
                if !types::is_scalar(oid) {
                    return Err(types::unsupported_type(types::format_type(PgType::bare(
                        oid,
                    ))));
                }
                let target = PgType::bare(oid);
                let operand = bound
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| Expr::leaf(types::unknown(), Head::Const { text: None }));
                // The type alone, and no step for its typmod: a value of the type stays as
                // it is (PG17 `ParseFuncOrColumn` calls `coerce_type`; card C-2u, D-7).
                if operand.ty.oid == target.oid {
                    return Ok(operand);
                }
                coerce::coerce(self, operand, target, Context::Explicit, &Failure::Explicit)
            }
            Some(resolved) => {
                let head = FuncHead {
                    function: resolved.function.clone(),
                    aggregate: resolved.aggregate,
                    distinct,
                    star,
                    level: self.level(),
                };
                let args = bound;
                if resolved.aggregate {
                    // §2.6: the aggregate belongs to the innermost level among those of
                    // the column references in its arguments that are at or outside the
                    // level it is written in, and to the written level when there is
                    // none. A reference is read wherever the arguments hold it: in their
                    // own nodes, in the subqueries of those nodes and in the FROM
                    // subqueries of those, which are entries of the range table. A
                    // subquery's own columns are of a deeper level and place nothing
                    // (PG17 `check_agg_arguments_walker`: a Var counts by its
                    // `varlevelsup` less the subquery levels it is under, so a column a
                    // subquery of the arguments reads from the written level, or from an
                    // outer one, places the aggregate at that level; card C-2f, D-11;
                    // card C-2i, D-6 and its rework R1).
                    let written = self.level();
                    // With no level open every query of the arguments is inside them.
                    let (columns, nested) = if self.levels.is_empty() {
                        (None, None)
                    } else {
                        argument_levels(&args, &self.rte[first_rte..], written)
                    };
                    let placed = columns.max(nested);
                    // The arguments are bound once; an aggregate in them is found by
                    // the walk above, as nesting (card C-2i, follow-up C-2f-F4). It is
                    // nested, 42803, when it is of a level at or outside the written
                    // one and no column of the arguments is of a level inside its own:
                    // PG17 takes the aggregate's level as the outer one of its nested
                    // aggregate's and of its columns', and refuses nesting when that is
                    // the nested aggregate's (`agglevel = Min(min_varlevel,
                    // min_agglevel)`, nested iff equal). So an aggregate of an outer
                    // level inside one of an inner level, over a column of that inner
                    // level, is not nested: `SELECT (SELECT sum(u.a + count(t.a)) FROM u)
                    // FROM t` binds (card C-2i, follow-up C-2i-F1).
                    if nested.is_some_and(|nested| columns.is_none_or(|level| level <= nested)) {
                        return Err(BindError::NestedAggregate);
                    }
                    // An aggregate in the ORDER BY expression of a body that is not one
                    // SELECT (card C-2e, follow-up C-2d-F3) is bound without being placed
                    // in a level, before §2.6's placement and wherever in the expression
                    // it is written, and is remembered: the expression is bound to its
                    // end, so that a fault of its own is reported first, and
                    // `bind_output_order` then fails the item with the body's refusal.
                    // A subquery of the expression binds without the refusal (`bind_query`
                    // clears it), so its aggregate is its own. The arguments are bound
                    // once: an aggregate in their own nodes is nested, 42803, before
                    // the body's refusal (card C-2f, D-9 (d); card C-2i, D-5).
                    // One that belongs to a query around this one, or stands in a
                    // `(VALUES (x))` of the expression, is judged below as any other,
                    // and is not nested in one of the body's (card C-2s, D-3).
                    if self.order_refusal.is_some()
                        && !opens_no_level(clause)
                        && placed.is_none_or(|level| level == written)
                    {
                        if let Some(refusal) = self.order_refusal.as_mut() {
                            refusal.met = true;
                        }
                        return self.finish_call(resolved, head, args);
                    }
                    // Then its place: the clause of the query it belongs to, which is
                    // the clause it is written in only where that query is this one
                    // (PG17 `check_agglevels_and_constraints` reads the clause off the
                    // parse state of the aggregate's own level; card C-2s, D-1, D-2).
                    let place = match placed {
                        Some(level) if level < self.column_level() || opens_no_level(clause) => {
                            self.levels.get(level).and_then(|level| level.place)
                        }
                        _ => Self::aggregate_place(clause),
                    };
                    if let Some(place) = place {
                        return Err(BindError::AggregateNotAllowed(place.to_owned()));
                    }
                    let level = placed.unwrap_or(written);
                    // With no query level open there is no level to place the aggregate
                    // in: the unreachable form, never an index. After the refusal above
                    // and `find_bare`'s, `find_named`'s and `find_relation`'s no-level
                    // paths, no statement of the slice reaches it (card C-2e, D-8).
                    let Some(state) = self.levels.get_mut(level) else {
                        return Err(BindError::NoStatement(usize::MAX));
                    };
                    state.has_aggregate = true;
                    let head = FuncHead { level, ..head };
                    return self.finish_call(resolved, head, args);
                }
                self.finish_call(resolved, head, args)
            }
        }
    }

    /// One argument of COALESCE, GREATEST, LEAST or NULLIF.
    fn bind_function_arg(&mut self, arg: &FunctionArg, clause: Clause) -> Result<Expr, BindError> {
        match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => self.bind_expr(expr, clause),
            FunctionArg::Unnamed(_) => Err(not_supported("wildcard arguments")),
            FunctionArg::Named { .. } | FunctionArg::ExprNamed { .. } => {
                Err(not_supported("named arguments"))
            }
        }
    }

    /// Coerce a resolved call's arguments and build its node.
    fn finish_call(
        &mut self,
        resolved: Resolved,
        head: FuncHead,
        args: Vec<Expr>,
    ) -> Result<Expr, BindError> {
        let mut coerced = Vec::with_capacity(args.len());
        for (arg, &param) in args.into_iter().zip(&resolved.args) {
            let arg = if param == types::ANY {
                // `"any"` takes an unknown argument as it is, but DISTINCT compares its
                // values, as text (PG17 `transformDistinctClause`; card C-2n, D-5).
                if head.aggregate && head.distinct {
                    self.unknown_to_text(arg)?
                } else {
                    arg
                }
            } else {
                coerce::coerce(
                    self,
                    arg,
                    PgType::bare(param),
                    Context::Implicit,
                    &Failure::Implicit,
                )?
            };
            coerced.push(arg);
        }
        let ty = coerce::check_result_type(resolved.result, &resolved.function.name)?;
        Ok(Expr::node(ty, Head::Func(head), coerced, Vec::new()))
    }
}

/// Whether the place of an expression of `clause` is the innermost level's to say (card
/// C-2s, D-1): a VALUES list opens no level, and the innermost is that of a query around
/// it; the level of a LIMIT or OFFSET (card C-2p, D-2) holds the clause's place.
fn opens_no_level(clause: Clause) -> bool {
    matches!(clause, Clause::Values | Clause::Limit | Clause::Offset)
}

/// The levels an aggregate's arguments place it at (§2.6; card C-2i, D-6 and
/// its rework R1 and follow-up C-2i-F1; PG17 `check_agg_arguments`): the
/// innermost level, as an index, of the column references the arguments hold
/// at or outside `written`, the level the aggregate is written in, and the
/// innermost level of the aggregate calls in them at or outside `written`;
/// `None` where there is none.
///
/// Both are read in one walk over the arguments as bound (B6): their own
/// nodes, the expressions of the subqueries in those nodes, and the queries of
/// `entries`, the range-table entries made while the arguments bound, which
/// are the FROM subqueries of those subqueries. PG17's walker descends into a
/// subquery's range table as into its expressions, and counts a Var or an
/// Aggref by its level less the subquery levels it is under, so a column of a
/// deeper level is the subquery's own and places nothing (card C-2f, D-11),
/// and an aggregate of a deeper level is a subquery's own and nests nothing.
/// It descends into a nested aggregate's arguments too ("Continue and descend
/// into subtree", and `expression_tree_walker` over an `Aggref`'s arguments):
/// an aggregate of a deeper level whose argument reads a column of the written
/// level, or of an outer one, places this aggregate at that column's level,
/// wherever the aggregate itself belongs (PG 17.11, `check_agg_arguments_walker`;
/// code reading, not run). The walk follows a chain by iteration over the one
/// stack.
///
/// A second caller, `bind_count` (card C-2p, D-2), asks it for the columns alone, of
/// a LIMIT or OFFSET count, `written` being the level of the count's own query.
pub(crate) fn argument_levels(
    args: &[Expr],
    entries: &[Rte],
    written: usize,
) -> (Option<usize>, Option<usize>) {
    let mut columns = None;
    let mut aggregates = None;
    let mut stack: Vec<&Expr> = args.iter().collect();
    for rte in entries {
        if let RteKind::Subquery { query } = &rte.kind {
            crate::statement::push_query_roots(query, &mut stack);
        }
    }
    while let Some(node) = stack.pop() {
        match &node.head {
            Head::Column { .. } if node.var_level <= written => {
                columns = columns.max(Some(node.var_level));
            }
            Head::Func(call) if call.aggregate && call.level <= written => {
                aggregates = aggregates.max(Some(call.level));
            }
            _ => {}
        }
        stack.extend(node.args.iter());
        for subquery in &node.subqueries {
            crate::statement::push_query_roots(&subquery.query, &mut stack);
        }
    }
    (columns, aggregates)
}

/// An output column's name and how firmly it is the expression's (§2.5,
/// PG17 `FigureColname`): strong, weak, or none (the expression has no name).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Colname {
    /// A strong name: one the expression is called by, as a column reference
    /// or a call is. A cast or CASE keeps a strong name.
    Strong(String),
    /// A weak name: one a cast or a typed literal takes from its type, or
    /// `case`. A cast or CASE does not keep it.
    Weak(String),
}

impl Colname {
    fn name(self) -> String {
        match self {
            Colname::Strong(name) | Colname::Weak(name) => name,
        }
    }
}

/// The output column's name (§2.5, draft 3; PG17 `FigureColname`): an alias
/// wins; otherwise the expression's name, strong or weak, and `?column?`
/// when it has none. `bound` is the expression as bound, when it is at hand
/// ([`figure_colname`]). `custom` resolves a `Custom` type name to the type
/// it names (§2.3), for a cast's name.
pub(crate) fn output_name(
    alias: Option<&Ident>,
    expr: &AExpr,
    bound: Option<&Expr>,
    notices: &mut Vec<crate::error::Notice>,
    custom: &mut dyn FnMut(&ObjectName) -> Option<u32>,
) -> String {
    if let Some(alias) = alias {
        return crate::bind::name::identifier(alias, notices);
    }
    figure_colname(expr, bound, notices, custom)
        .map(Colname::name)
        .unwrap_or_else(|| "?column?".to_owned())
}

/// Figure an expression's name (§2.5, PG17 `FigureColname`), parentheses
/// aside. `bound` is the expression as bound, when it is at hand: a scalar
/// subquery's first output column is named from it, since a wildcard's first
/// column needs the scope and the parse tree cannot give it (it is `None` for
/// an item of a subquery's select list read from the parse tree,
/// [`first_output_name`]). The match is
/// exhaustive and has no `_` arm (D-7): what has no name is named here too.
///
/// - strong: a column reference, by the last part of the reference; a function
///   call, by the last part of its name as written (COALESCE, NULLIF, GREATEST
///   and LEAST are calls); `exists`; `array`, for `ARRAY[…]` and
///   `ARRAY(subquery)`; a scalar subquery, by its query's first output
///   column's name, `?column?` included;
/// - weak: a cast or a typed literal, which keeps its argument's name only
///   when that is strong and otherwise takes its type's name in §3.1's first
///   column, an array type its element type's; CASE, which keeps its ELSE's
///   name only when that is strong and otherwise takes `case`;
/// - none: everything else, constants and parameters included.
fn figure_colname(
    expr: &AExpr,
    bound: Option<&Expr>,
    notices: &mut Vec<crate::error::Notice>,
    custom: &mut dyn FnMut(&ObjectName) -> Option<u32>,
) -> Option<Colname> {
    let mut node = expr;
    let mut bound = bound;
    // Casts in a chain by iteration; the outermost's type names the column when what
    // they are of has no strong name (card C-2r, D-5).
    let mut outermost = None;
    loop {
        match node {
            AExpr::Nested(inner) => node = inner,
            AExpr::Cast {
                expr, data_type, ..
            } => {
                outermost = outermost.or(Some(data_type));
                bound = match bound {
                    Some(Expr {
                        head: Head::Cast(_) | Head::LengthCoercion { .. },
                        args,
                        ..
                    }) => args.first(),
                    // A cast that changed nothing (the same type, no typmod to
                    // coerce) leaves its argument's node as the bound expression.
                    other => other,
                };
                node = expr;
            }
            _ => break,
        }
    }
    if let Some(data_type) = outermost {
        return match figure_colname(node, bound, notices, custom) {
            Some(Colname::Strong(name)) => Some(Colname::Strong(name)),
            Some(Colname::Weak(_)) | None => Some(Colname::Weak(
                types::slice_type_name(data_type, custom)?.to_owned(),
            )),
        };
    }
    let strong = |name: String| Some(Colname::Strong(name));
    match node {
        AExpr::Identifier(id) => strong(crate::bind::name::identifier(id, notices)),
        AExpr::CompoundIdentifier(parts) => parts
            .last()
            .map(|id| Colname::Strong(crate::bind::name::identifier(id, notices))),
        AExpr::Function(function) => function.name.0.last().map(|part| match part {
            ObjectNamePart::Identifier(id) => {
                Colname::Strong(crate::bind::name::identifier(id, notices))
            }
            ObjectNamePart::Function(part) => {
                Colname::Strong(crate::bind::name::identifier(&part.name, notices))
            }
        }),
        AExpr::Exists { .. } => strong("exists".to_owned()),
        AExpr::Array(_) => strong("array".to_owned()),
        AExpr::Subquery(query) => strong(match bound {
            Some(Expr {
                head: Head::ScalarSubquery,
                subqueries,
                ..
            }) => subqueries.first()?.outputs.first()?.name.clone(),
            _ => first_output_name(query, notices, custom),
        }),
        AExpr::Case { else_result, .. } => {
            // The bound CASE's arguments: the operand when written, each
            // WHEN's condition and result, then the ELSE result.
            let bound_else = match bound {
                Some(Expr {
                    head: Head::Case { .. },
                    args,
                    ..
                }) => args.last(),
                _ => None,
            };
            match else_result
                .as_deref()
                .and_then(|expr| figure_colname(expr, bound_else, notices, custom))
            {
                Some(Colname::Strong(name)) => strong(name),
                Some(Colname::Weak(_)) | None => Some(Colname::Weak("case".to_owned())),
            }
        }
        // The loop above went through it.
        AExpr::Cast { .. } => None,
        AExpr::TypedString(typed) => Some(Colname::Weak(
            types::slice_type_name(&typed.data_type, custom)?.to_owned(),
        )),
        // `interval 'string'` is a typed literal the pin builds its own way.
        AExpr::Interval(_) => Some(Colname::Weak("interval".to_owned())),
        // No name: the rest.
        AExpr::Value(_)
        | AExpr::BinaryOp { .. }
        | AExpr::UnaryOp { .. }
        | AExpr::Nested(_)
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
        | AExpr::GroupingSets(_)
        | AExpr::Cube(_)
        | AExpr::Rollup(_)
        | AExpr::Tuple(_)
        | AExpr::Struct { .. }
        | AExpr::Named { .. }
        | AExpr::Dictionary(_)
        | AExpr::Map(_)
        | AExpr::MatchAgainst { .. }
        | AExpr::Wildcard(_)
        | AExpr::QualifiedWildcard(_, _)
        | AExpr::OuterJoin(_)
        | AExpr::Prior(_)
        | AExpr::Lambda(_)
        | AExpr::MemberOf(_) => None,
    }
}

/// The name of a query's first output column (§2.5), as a scalar subquery
/// takes it: its SELECT's first item's name, through nested parentheses and a
/// set operation's leftmost operand; `column1` for a VALUES list. The match
/// on the pin's body is exhaustive (D-7).
fn first_output_name(
    query: &sqlparser::ast::Query,
    notices: &mut Vec<crate::error::Notice>,
    custom: &mut dyn FnMut(&ObjectName) -> Option<u32>,
) -> String {
    let mut body: &ASetExpr = &query.body;
    loop {
        match body {
            ASetExpr::Select(select) => return first_select_name(select, notices, custom),
            ASetExpr::Query(inner) => body = &inner.body,
            ASetExpr::SetOperation { left, .. } => body = left.as_ref(),
            ASetExpr::Values(_) => return "column1".to_owned(),
            ASetExpr::Table(_)
            | ASetExpr::Insert(_)
            | ASetExpr::Update(_)
            | ASetExpr::Delete(_)
            | ASetExpr::Merge(_) => return "?column?".to_owned(),
        }
    }
}

/// The name of a SELECT's first output column: its first item's alias, else
/// the item's name. A wildcard's first column needs the scope, so it is
/// `?column?` here.
fn first_select_name(
    select: &Select,
    notices: &mut Vec<crate::error::Notice>,
    custom: &mut dyn FnMut(&ObjectName) -> Option<u32>,
) -> String {
    match select.projection.first() {
        Some(SelectItem::ExprWithAlias { alias, .. }) => {
            crate::bind::name::identifier(alias, notices)
        }
        Some(SelectItem::UnnamedExpr(expr)) => figure_colname(expr, None, notices, custom)
            .map(Colname::name)
            .unwrap_or_else(|| "?column?".to_owned()),
        Some(SelectItem::ExprWithAliases { .. })
        | Some(SelectItem::QualifiedWildcard(_, _))
        | Some(SelectItem::Wildcard(_))
        | None => "?column?".to_owned(),
    }
}
