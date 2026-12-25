//! Coercion: unknown constants and parameters, and casts in their three
//! contexts (card C-2a; docs/C-2-binder.md §3.3, §3.4).
//!
//! Invariant owned: **B-coerce** — when an unknown expression is coerced to a
//! known type, a string constant goes through `Catalog::input` with typmod
//! −1 for every type but interval, NULL becomes a typed NULL and a parameter
//! takes the type, the first one it is coerced to, a second one being 42P08
//! (§3.3; card C-2n, D-1); a cast is allowed exactly as the `pg_cast` rows
//! and the I/O rule of §3.4 say in its context; and a value of the target
//! type with another typmod gets a length-coercion node, built and never
//! evaluated (§3.4, card C-2-SPEC-2's ruling E-4): of an array type, the
//! element type's length coercion over each element (card C-2e, follow-up
//! C-2d-F1), and of a value cast from another array type the same inside the
//! cast's own node (card C-2u, rework R4).

use crate::bind::{Binder, not_supported};
use crate::catalog::{CastContext, FuncRef, PgType};
use crate::error::BindError;
use crate::statement::{
    CastHead, CastMethod, CoercionContext, ElementLength, Expr, Head, OutputCast,
};
use crate::types;

pub use crate::statement::CoercionContext as Context;

/// What to answer when a cast cannot be made.
#[derive(Debug, Clone)]
pub(crate) enum Failure {
    /// An explicit cast: 42846.
    Explicit,
    /// An assignment to a column: 42804 `column "%s" is of type %s but expression is of type %s`.
    Column(String),
    /// LIMIT, OFFSET or FETCH: 42804 `argument of %s must be type bigint, not type %s`.
    Limit(&'static str),
    /// A common type: 42804 `%s types %s and %s cannot be matched`.
    Common(String),
    /// A fixed-type context (§3.7): 42804 `argument of %s must be type boolean, not type %s`.
    Boolean(&'static str),
    /// An implicit coercion inside a resolution, whose caller reports the error.
    Implicit,
}

impl Failure {
    fn error(&self, from: PgType, to: PgType) -> BindError {
        // PG17 names both types with `format_type_be`, without a typmod, and so
        // does §3.6's 42804 (card C-2k, D-5).
        let from = PgType::bare(from.oid);
        let to = PgType::bare(to.oid);
        match self {
            Failure::Explicit | Failure::Implicit => {
                // An array to an array names the element types (§3.1; card C-2k, D-5).
                let (from, to) =
                    match (types::array_element(from.oid), types::array_element(to.oid)) {
                        (Some(from), Some(to)) => (PgType::bare(from), PgType::bare(to)),
                        _ => (from, to),
                    };
                BindError::CannotCast(types::format_type(from), types::format_type(to))
            }
            Failure::Column(column) => BindError::ColumnTypeMismatch {
                column: column.clone(),
                column_type: types::format_type(to),
                expression_type: types::format_type(from),
            },
            Failure::Limit(construct) => BindError::LimitArgument {
                construct,
                found: types::format_type(from),
            },
            Failure::Common(construct) => BindError::TypesCannotBeMatched {
                construct: construct.clone(),
                first: types::format_type(from),
                second: types::format_type(to),
            },
            Failure::Boolean(construct) => BindError::BooleanArgument {
                construct,
                found: types::format_type(from),
            },
        }
    }
}

/// Whether a cast row's context admits the cast in `ctx` (§3.4: "A cast
/// allowed in one context is allowed in each later one").
pub(crate) fn allowed(row: CastContext, ctx: CoercionContext) -> bool {
    matches!(
        (row, ctx),
        (CastContext::Implicit, _)
            | (
                CastContext::Assignment,
                CoercionContext::Assignment | CoercionContext::Explicit
            )
            | (CastContext::Explicit, CoercionContext::Explicit)
    )
}

/// Whether `oid` is text or varchar, the string category of the slice (§3.4).
pub(crate) fn is_string(oid: u32) -> bool {
    oid == types::TEXT || oid == types::VARCHAR
}

/// §3.4's I/O rule for a pair with no `pg_cast` row: to text or varchar in
/// assignment or explicit context, from text or varchar in explicit only.
pub(crate) fn io_castable(from: u32, to: u32, ctx: CoercionContext) -> bool {
    if is_string(to) && matches!(ctx, CoercionContext::Assignment | CoercionContext::Explicit) {
        return true;
    }
    is_string(from) && ctx == CoercionContext::Explicit
}

/// Whether a value of type `from` converts to `to` in the context: §3.4.
pub(crate) fn can_coerce(b: &Binder<'_>, from: u32, to: u32, ctx: CoercionContext) -> bool {
    if from == types::UNKNOWN || from == to {
        return true;
    }
    if let (Some(fe), Some(te)) = (types::array_element(from), types::array_element(to)) {
        return can_coerce(b, fe, te, ctx);
    }
    match b.cat.cast(from, to) {
        Some(row) => allowed(row.context, ctx),
        None => io_castable(from, to, ctx),
    }
}

/// The path a cast between two types takes, or `None` when there is none.
fn method(
    b: &Binder<'_>,
    from: u32,
    to: u32,
    ctx: CoercionContext,
) -> Option<(CastMethod, Option<FuncRef>)> {
    if let (Some(fe), Some(te)) = (types::array_element(from), types::array_element(to)) {
        // An array to an array: the element cast's path, under `ArrayElement`,
        // and the element cast's function, which the node then holds as a
        // scalar cast's does, so that §5.1's record keeps it (PG17
        // `build_coercion_expression` makes an `ArrayCoerceExpr` whose element
        // expression is the element's cast; card C-2d, D-4).
        return method(b, fe, te, ctx).map(|(m, f)| (CastMethod::ArrayElement(Box::new(m)), f));
    }
    match b.cat.cast(from, to) {
        Some(row) if allowed(row.context, ctx) => {
            let method = if row.binary {
                CastMethod::Binary
            } else if row.function.is_some() {
                CastMethod::Function
            } else {
                CastMethod::Io
            };
            Some((method, row.function))
        }
        None if io_castable(from, to, ctx) => Some((CastMethod::Io, None)),
        _ => None,
    }
}

/// Coerce `expr` to `target` in the context (§3.3, §3.4). The expression is
/// consumed and a typed one returned; every coercion is a cast node (B3).
pub(crate) fn coerce(
    b: &mut Binder<'_>,
    expr: Expr,
    target: PgType,
    ctx: CoercionContext,
    failure: &Failure,
) -> Result<Expr, BindError> {
    if expr.ty.oid == types::UNKNOWN {
        match &expr.head {
            Head::Const { text: Some(text) } => {
                // §3.3: input with typmod −1 for every type but interval (PG17 `coerce_type`).
                let input_typmod = if target.oid == types::INTERVAL {
                    target.typmod
                } else {
                    -1
                };
                let constant = b
                    .cat
                    .input(PgType::with_typmod(target.oid, input_typmod), text)?;
                let text = constant.text.clone();
                let typed = Expr::leaf(constant.r#type, Head::Const { text });
                return same_type(b, typed, target, ctx);
            }
            Head::Const { text: None } => {
                // A NULL takes the target type with no typmod, but for interval as above, then the typmod step: of a scalar target it only takes the typmod, of an array target it gets the element's length node (PG 17.11 checks it there; card C-2f, follow-up C-2e-F1).
                let typmod = if target.oid == types::INTERVAL {
                    target.typmod
                } else {
                    -1
                };
                let ty = PgType::with_typmod(target.oid, typmod);
                let typed = Expr::leaf(ty, Head::Const { text: None });
                return same_type(b, typed, target, ctx);
            }
            Head::Param { index } => {
                let index = *index;
                // The first type stays (card C-2n, D-1; PG17 `variable_coerce_param_hook`):
                // the nodes already bound were resolved with it.
                match b.param_type(index) {
                    0 => b.set_param_type(index, target.oid),
                    registered if registered == target.oid => {}
                    registered => {
                        return Err(BindError::InconsistentParameter {
                            index,
                            registered: types::format_type(PgType::bare(registered)),
                            target: types::format_type(PgType::bare(target.oid)),
                        });
                    }
                }
                let typed = Expr::leaf(PgType::bare(target.oid), Head::Param { index });
                return same_type(b, typed, target, ctx);
            }
            _ => {
                // An unknown expression that is neither: an I/O conversion.
                let head = Head::Cast(CastHead {
                    method: CastMethod::Io,
                    function: None,
                    length: None,
                    context: ctx,
                });
                return Ok(Expr::node(target, head, vec![expr], Vec::new()));
            }
        }
    }
    if expr.ty.oid == target.oid {
        return same_type(b, expr, target, ctx);
    }
    let from = expr.ty.oid;
    match method(b, from, target.oid, ctx) {
        None => Err(failure.error(expr.ty, PgType::with_typmod(target.oid, -1))),
        Some((method, function)) => {
            // An array to an array: the typmod step is in the element's expression, so the
            // node has the target's typmod itself (PG17 `build_coercion_expression`; card
            // C-2u, rework R4). A scalar's I/O conversion to an array has the step over it.
            let of_elements = matches!(method, CastMethod::ArrayElement(_));
            let length = (of_elements && target.typmod >= 0)
                .then(|| length_function(b, target.oid, ctx))
                .flatten()
                .map(|(function, explicit)| ElementLength { function, explicit });
            let ty = if of_elements {
                target
            } else {
                PgType::bare(target.oid)
            };
            let head = Head::Cast(CastHead {
                method,
                function,
                length,
                context: ctx,
            });
            let cast = Expr::node(ty, head, vec![expr], Vec::new());
            same_type(b, cast, target, ctx)
        }
    }
}

/// The implicit conversion of an output column of type `from` to the common type or the
/// operator's input type `to`, held beside the query (card C-2z): `None` where the types
/// are one. PG17 casts no value already of the type, whatever its typmod, and a target of
/// another type has none (`select_common_typmod`; an operator's input type has none).
pub(crate) fn conversion(
    b: &Binder<'_>,
    from: PgType,
    to: PgType,
    failure: &Failure,
) -> Result<Option<OutputCast>, BindError> {
    if from.oid == to.oid {
        return Ok(None);
    }
    let context = Context::Implicit;
    let Some((method, function)) = method(b, from.oid, to.oid, context) else {
        return Err(failure.error(from, to));
    };
    Ok(Some(OutputCast {
        ty: PgType::bare(to.oid),
        cast: CastHead {
            method,
            function,
            length: None,
            context,
        },
    }))
}

/// §3.4's typmod step for a value already of the target type: another typmod
/// than the target's gets a length-coercion node, the row's function applied
/// to the value, the target typmod and, when the function takes a third,
/// the explicit flag. Of an array target the row is the element type's
/// same-type row, and the function is applied to each element (PG17
/// `coerce_type_typmod` through `find_typmod_coercion_function`, which turns
/// to the element type for a true array type; card C-2e, follow-up C-2d-F1).
fn same_type(
    b: &Binder<'_>,
    mut expr: Expr,
    target: PgType,
    ctx: CoercionContext,
) -> Result<Expr, BindError> {
    if expr.ty.typmod == target.typmod {
        return Ok(expr);
    }
    if target.typmod < 0 {
        // A cast that only drops the typmod changes no value, but it is a node: the
        // expression under it is another one (PG17's `RelabelType`; card C-2u, D-7).
        if ctx != CoercionContext::Explicit {
            return Ok(expr);
        }
        // An interval's NULL has its typmod with no node under it, and PG17 changes the
        // constant in place (`applyRelabelType`; rework R2).
        if target.oid == types::INTERVAL && matches!(expr.head, Head::Const { text: None }) {
            expr.ty = target;
            return Ok(expr);
        }
        let head = Head::Cast(CastHead {
            method: CastMethod::Binary,
            function: None,
            length: None,
            context: ctx,
        });
        return Ok(Expr::node(target, head, vec![expr], Vec::new()));
    }
    // A scalar target's typed NULL: it has no length, so it takes the target's
    // typmod and no node (PG17 folds a strict call over a NULL before any
    // check). One that has a typmod keeps it, and the coercion to another is a node over
    // it, as PG17 holds one for each cast; so is an interval's, whose NULL has its typmod
    // from its input alone (card C-2u, rework R2). An array target's falls through to the
    // element's node, as any other value of the array type (card C-2f, D-1).
    if let Head::Const { text: None } = expr.head
        && expr.ty.typmod < 0
        && target.oid != types::INTERVAL
        && types::array_element(target.oid).is_none()
    {
        expr.ty = target;
        return Ok(expr);
    }
    let Some((function, explicit)) = length_function(b, target.oid, ctx) else {
        // No length function: the typmod is the type's alone.
        expr.ty = target;
        return Ok(expr);
    };
    let head = Head::LengthCoercion { function, explicit };
    Ok(Expr::node(target, head, vec![expr], Vec::new()))
}

/// The length function of a type and the explicit flag it is called with; `None` when
/// the type has none.
fn length_function(b: &Binder<'_>, oid: u32, ctx: CoercionContext) -> Option<(FuncRef, bool)> {
    // An array type has no same-type row of its own: the row is its element's.
    let row_oid = types::array_element(oid).unwrap_or(oid);
    let function = b.cat.cast(row_oid, row_oid)?.function?;
    // Among §3.1's same-type rows only varchar's function takes a third argument;
    // of an array target the row and the flag are the element type's.
    let explicit = ctx == CoercionContext::Explicit && row_oid == types::VARCHAR;
    Some((function, explicit))
}

/// Coerce to boolean in assignment context: §3.7's fixed-type contexts, with
/// `construct` naming the place (`WHERE`, `AND`, ...). PG17's
/// `coerce_to_boolean`: the coercion is tried in the assignment context, and
/// a type with no path there is 42804.
pub(crate) fn to_boolean(
    b: &mut Binder<'_>,
    expr: Expr,
    construct: &'static str,
) -> Result<Expr, BindError> {
    coerce(
        b,
        expr,
        PgType::bare(types::BOOL),
        CoercionContext::Assignment,
        &Failure::Boolean(construct),
    )
}

/// Coerce a value to a target column's type and typmod in assignment
/// context (§3.4, §3.8): INSERT's values and query, UPDATE's and ON
/// CONFLICT's SET; 42804 `column "%s" is of type %s but expression is of
/// type %s` when there is no path.
pub(crate) fn to_column(
    b: &mut Binder<'_>,
    expr: Expr,
    column_type: PgType,
    column: &str,
) -> Result<Expr, BindError> {
    coerce(
        b,
        expr,
        column_type,
        CoercionContext::Assignment,
        &Failure::Column(column.to_owned()),
    )
}

/// Coerce LIMIT, OFFSET and FETCH's count to bigint in assignment context (§3.7).
pub(crate) fn to_limit(
    b: &mut Binder<'_>,
    expr: Expr,
    construct: &'static str,
) -> Result<Expr, BindError> {
    let bigint = PgType::bare(types::INT8);
    coerce(
        b,
        expr,
        bigint,
        CoercionContext::Assignment,
        &Failure::Limit(construct),
    )
}

/// Refuse a value whose type is outside §3.1 (B4): a function's result.
pub(crate) fn check_result_type(oid: u32, function_name: &str) -> Result<PgType, BindError> {
    let in_slice = types::is_scalar(oid) || types::is_array(oid) || oid == types::UNKNOWN;
    if in_slice {
        return Ok(PgType::bare(oid));
    }
    let spelling = match types::type_row(None, oid) {
        Some(_) => types::format_type(PgType::bare(oid)),
        // A type nobody has a row for: named by the function whose result it is.
        None => function_name.to_owned(),
    };
    Err(not_supported(format!("type {spelling}")))
}
