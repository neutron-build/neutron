//! Operator and function resolution (card C-2a; docs/C-2-binder.md §3.5).
//!
//! Invariant owned: **I-BIND-RESOLVE** — a call resolves as PG17's manual
//! §10.2 and §10.3 say, over the candidate rows the catalog gives: collected
//! along the effective path with the earlier schema's copy kept, the
//! polymorphic, VARIADIC and defaulted rows dropped, and `"any"` admitting
//! every argument. The steps are the doc's: for an operator, the exact match
//! with its unknown rule; for a function, the exact match and the
//! function-style cast; then the best match, steps a to f. The errors are
//! 42883 and 42725 with their HINTs, and the 0A000 of a call whose every
//! candidate was dropped.

use sqlparser::ast::{BinaryOperator, ObjectName, UnaryOperator};

use crate::bind::name::{self, Target};
use crate::bind::{Binder, coerce};
use crate::catalog::{CatalogId, FuncRef};
use crate::error::BindError;
use crate::statement::Expr;
use crate::types;

/// A resolved call: what the binder builds the node from.
#[derive(Debug, Clone)]
pub(crate) struct Resolved {
    /// The operator's or function's id.
    pub id: CatalogId,
    /// Its name.
    pub name: String,
    /// The parameter types.
    pub args: Vec<u32>,
    /// The result type.
    pub result: u32,
    /// The implementing function, by id and name.
    pub function: FuncRef,
    /// The implementing function of the operator's negator, by id and name;
    /// `None` for a function, and for an operator that has none (§1.2).
    pub negator: Option<FuncRef>,
    /// Whether the function is an aggregate.
    pub aggregate: bool,
}

#[derive(Clone)]
struct Candidate {
    args: Vec<u32>,
    resolved: Resolved,
}

/// What the best match ended in.
pub(crate) enum Pick {
    /// The one candidate left.
    One(Resolved),
    /// No candidate survived step a.
    NotFound,
    /// More than one at the end, or step e's or f's failure.
    Ambiguous,
}

/// A function call as the errors write it: `length(integer)`, `count(*)`.
pub(crate) fn call_text(name: &str, args: &[u32], star: bool) -> String {
    if star {
        return format!("{name}(*)");
    }
    let types = args
        .iter()
        .map(|t| types::format_type(crate::catalog::PgType::bare(*t)))
        .collect::<Vec<_>>();
    format!("{name}({})", types.join(", "))
}

/// An operator call as the errors write it: `integer || integer`, `- unknown`.
pub(crate) fn operator_text(name: &str, args: &[u32]) -> String {
    let spelled = args
        .iter()
        .map(|t| types::format_type(crate::catalog::PgType::bare(*t)))
        .collect::<Vec<_>>();
    if spelled.len() == 2 {
        format!("{} {name} {}", spelled[0], spelled[1])
    } else {
        format!("{name} {}", spelled.first().cloned().unwrap_or_default())
    }
}

/// Collect the candidates of a name and argument count along the path,
/// dropping what §3.5 drops and keeping the earlier schema's copy of two
/// with identical argument types. `had_any` tells whether a row of the
/// count existed before the drop.
fn collect<T: Clone>(
    b: &Binder<'_>,
    target: &Target<'_>,
    name: &str,
    mut rows: impl FnMut(crate::catalog::SchemaId, &str) -> Vec<(Vec<u32>, bool, bool, bool, bool, T)>,
    arity: usize,
) -> (Vec<(Vec<u32>, T)>, bool) {
    let order: Vec<crate::catalog::SchemaId> = match target {
        Target::Path(_) => b.path.clone(),
        Target::Schema(id, _) => vec![*id],
    };
    let mut kept: Vec<(Vec<u32>, T)> = Vec::new();
    let mut had_any = false;
    for schema in order {
        for (args, polymorphic, variadic, defaulted, _agg, payload) in rows(schema, name) {
            if args.len() != arity {
                continue;
            }
            had_any = true;
            if polymorphic
                || variadic
                || defaulted
                || args.iter().any(|a| types::is_polymorphic(*a))
            {
                continue;
            }
            if kept.iter().any(|(a, _)| *a == args) {
                continue;
            }
            kept.push((args, payload));
        }
    }
    (kept, had_any)
}

/// The best match, steps a to f (docs/C-2-binder.md §3.5).
fn select_candidate(b: &Binder<'_>, candidates: Vec<Candidate>, inputs: &[u32]) -> Pick {
    // a. Convertible in the implicit context; unknown and "any" admit anything.
    let mut alive: Vec<Candidate> = candidates
        .into_iter()
        .filter(|c| {
            inputs.iter().zip(&c.args).all(|(&i, &p)| {
                i == types::UNKNOWN
                    || p == types::ANY
                    || coerce::can_coerce(b, i, p, coerce::Context::Implicit)
            })
        })
        .collect();
    if alive.is_empty() {
        return Pick::NotFound;
    }
    if alive.len() == 1 {
        return alive
            .pop()
            .map(|c| Pick::One(c.resolved))
            .unwrap_or(Pick::NotFound);
    }
    // c. The most exact matches; unknown never matches exactly.
    let exact = |c: &Candidate| {
        inputs
            .iter()
            .zip(&c.args)
            .filter(|(i, p)| **i != types::UNKNOWN && **i == **p)
            .count()
    };
    let most = alive.iter().map(exact).max().unwrap_or(0);
    if most > 0 {
        alive.retain(|c| exact(c) == most);
        if alive.len() == 1 {
            return alive
                .pop()
                .map(|c| Pick::One(c.resolved))
                .unwrap_or(Pick::NotFound);
        }
    }
    // d. Preferred types of the inputs' category where a conversion is needed;
    // an unknown position is not counted.
    let preferred = |c: &Candidate| {
        inputs
            .iter()
            .zip(&c.args)
            .filter(|(i, p)| {
                **i != types::UNKNOWN
                    && **i != **p
                    && b.category(**p) == b.category(**i)
                    && b.preferred(**p)
            })
            .count()
    };
    let most = alive.iter().map(preferred).max().unwrap_or(0);
    if most > 0 {
        alive.retain(|c| preferred(c) == most);
        if alive.len() == 1 {
            return alive
                .pop()
                .map(|c| Pick::One(c.resolved))
                .unwrap_or(Pick::NotFound);
        }
    }
    // e. Unknown arguments: the category at each such position.
    if inputs.contains(&types::UNKNOWN) {
        // Each unknown position with its category, and whether a candidate of that
        // category has a preferred type there. The position is kept beside them:
        // the list is of the unknown positions only (card C-2o, D-6).
        let mut slots: Vec<(usize, char, bool)> = Vec::new();
        let mut conflict = false;
        for (i, &input) in inputs.iter().enumerate() {
            if input != types::UNKNOWN {
                continue;
            }
            let mut categories: Vec<char> = alive.iter().map(|c| b.category(c.args[i])).collect();
            categories.sort_unstable();
            categories.dedup();
            let category = if categories.contains(&'S') {
                'S'
            } else if let [only] = categories[..] {
                only
            } else {
                // Several categories and none is string: nothing is stripped, and step
                // f still runs (PG17 `func_select_candidate`).
                conflict = true;
                break;
            };
            let preferred = alive
                .iter()
                .any(|c| b.category(c.args[i]) == category && b.preferred(c.args[i]));
            slots.push((i, category, preferred));
        }
        if !conflict {
            let kept: Vec<Candidate> = alive
                .iter()
                .filter(|c| {
                    slots.iter().all(|&(i, category, preferred)| {
                        b.category(c.args[i]) == category && (!preferred || b.preferred(c.args[i]))
                    })
                })
                .cloned()
                .collect();
            // None left strips none.
            if !kept.is_empty() {
                alive = kept;
            }
            if alive.len() == 1 {
                return alive
                    .pop()
                    .map(|c| Pick::One(c.resolved))
                    .unwrap_or(Pick::NotFound);
            }
        }
        // f. All the known arguments of one type: which candidates accept it
        // where the unknown ones are.
        let known: Vec<u32> = inputs
            .iter()
            .copied()
            .filter(|&i| i != types::UNKNOWN)
            .collect();
        if let Some(&first) = known.first()
            && known.iter().all(|&k| k == first)
        {
            let passing: Vec<Candidate> = alive
                .into_iter()
                .filter(|c| {
                    inputs.iter().enumerate().all(|(i, &input)| {
                        input != types::UNKNOWN
                            || c.args[i] == types::ANY
                            || coerce::can_coerce(b, first, c.args[i], coerce::Context::Implicit)
                    })
                })
                .collect();
            if passing.len() == 1 {
                return passing
                    .into_iter()
                    .next()
                    .map(|c| Pick::One(c.resolved))
                    .unwrap_or(Pick::NotFound);
            }
            return Pick::Ambiguous;
        }
        return if alive.len() == 1 {
            alive
                .pop()
                .map(|c| Pick::One(c.resolved))
                .unwrap_or(Pick::NotFound)
        } else {
            Pick::Ambiguous
        };
    }
    if alive.len() == 1 {
        alive
            .pop()
            .map(|c| Pick::One(c.resolved))
            .unwrap_or(Pick::NotFound)
    } else {
        Pick::Ambiguous
    }
}

/// Resolve an operator call of `name` with the arguments' types (§3.5).
pub(crate) fn resolve_operator(
    b: &Binder<'_>,
    name: &str,
    inputs: &[u32],
) -> Result<Resolved, BindError> {
    let arity = inputs.len();
    let (mut rows, had_any) = collect(
        b,
        &Target::Path(name),
        name,
        |schema, n| {
            b.cat
                .operators(schema, n, arity as u8)
                .into_iter()
                .map(|r| {
                    let arg_types: Vec<u32> = r
                        .left
                        .iter()
                        .copied()
                        .chain(std::iter::once(r.right))
                        .collect();
                    let resolved = Resolved {
                        id: r.id,
                        name: r.name,
                        args: arg_types.clone(),
                        result: r.result,
                        function: r.function,
                        negator: r.negator,
                        aggregate: false,
                    };
                    (arg_types, false, false, false, false, resolved)
                })
                .collect::<Vec<_>>()
        },
        arity,
    );
    let _ = &mut rows;
    let text = operator_text(name, inputs);
    if rows.is_empty() {
        return Err(if had_any {
            crate::bind::not_supported(format!(
                "polymorphic, variadic or defaulted parameters in {text}"
            ))
        } else {
            BindError::OperatorNotFound(text)
        });
    }
    let candidates: Vec<Candidate> = rows
        .drain(..)
        .map(|(args, resolved)| Candidate { args, resolved })
        .collect();
    // Step 2: the exact match, with the unknown rule for a binary operator.
    let effective: Option<Vec<u32>> = if inputs.len() == 2 {
        match (inputs[0] == types::UNKNOWN, inputs[1] == types::UNKNOWN) {
            (true, false) => Some(vec![inputs[1], inputs[1]]),
            (false, true) => Some(vec![inputs[0], inputs[0]]),
            (false, false) => Some(inputs.to_vec()),
            (true, true) => None,
        }
    } else if inputs.len() == 1 && inputs[0] != types::UNKNOWN {
        Some(inputs.to_vec())
    } else {
        None
    };
    if let Some(wanted) = effective {
        let exact = candidates
            .iter()
            .find(|c| c.args == wanted)
            .map(|c| c.resolved.clone());
        if let Some(exact) = exact {
            return Ok(exact);
        }
    }
    match select_candidate(b, candidates, inputs) {
        Pick::One(one) => Ok(one),
        Pick::NotFound => Err(BindError::OperatorNotFound(text)),
        Pick::Ambiguous => Err(BindError::OperatorNotUnique(text)),
    }
}

/// The operator's name as PG17's `pg_operator` has it: the statement's own
/// text (`!=` is `<>`). Exhaustive: a new variant of the pin stops the build.
pub(crate) fn binary_name(op: &BinaryOperator) -> String {
    use BinaryOperator::*;
    match op {
        Plus => "+",
        Minus => "-",
        Multiply => "*",
        Divide => "/",
        Modulo => "%",
        StringConcat => "||",
        Gt => ">",
        Lt => "<",
        GtEq => ">=",
        LtEq => "<=",
        Spaceship => "<=>",
        Eq => "=",
        NotEq => "<>",
        And => "AND",
        Or => "OR",
        Xor => "XOR",
        BitwiseOr => "|",
        BitwiseAnd => "&",
        BitwiseXor => "^",
        DuckIntegerDivide => "//",
        MyIntegerDivide => "DIV",
        Match => "MATCH",
        Regexp => "REGEXP",
        Glob => "GLOB",
        Custom(text) => return text.clone(),
        PGBitwiseXor => "#",
        PGBitwiseShiftLeft => "<<",
        PGBitwiseShiftRight => ">>",
        PGExp => "^",
        PGOverlap => "&&",
        PGRegexMatch => "~",
        PGRegexIMatch => "~*",
        PGRegexNotMatch => "!~",
        PGRegexNotIMatch => "!~*",
        PGLikeMatch => "~~",
        PGILikeMatch => "~~*",
        PGNotLikeMatch => "!~~",
        PGNotILikeMatch => "!~~*",
        PGStartsWith => "^@",
        Arrow => "->",
        LongArrow => "->>",
        HashArrow => "#>",
        HashLongArrow => "#>>",
        AtAt => "@@",
        AtArrow => "@>",
        ArrowAt => "<@",
        HashMinus => "#-",
        AtQuestion => "@?",
        Question => "?",
        QuestionAnd => "?&",
        QuestionPipe => "?|",
        PGCustomBinaryOperator(parts) => return parts.concat(),
        Overlaps => "OVERLAPS",
        DoubleHash => "##",
        LtDashGt => "<->",
        AndLt => "&<",
        AndGt => "&>",
        LtLtPipe => "<<|",
        PipeGtGt => "|>>",
        AndLtPipe => "&<|",
        PipeAndGt => "|&>",
        LtCaret => "<^",
        GtCaret => ">^",
        QuestionHash => "?#",
        QuestionDash => "?-",
        QuestionDashPipe => "?-|",
        QuestionDoublePipe => "?||",
        At => "AT",
        TildeEq => "~=",
        Assignment => ":=",
        Is => "IS",
        IsNot => "IS NOT",
    }
    .to_owned()
}

/// A prefix operator's name as PG17's `pg_operator` has it.
pub(crate) fn unary_name(op: &UnaryOperator) -> &'static str {
    match op {
        UnaryOperator::Not => "NOT",
        UnaryOperator::Minus => "-",
        UnaryOperator::Plus => "+",
        UnaryOperator::AtDashAt => "@-@",
        UnaryOperator::BangNot => "!",
        UnaryOperator::BitwiseNot => "~",
        UnaryOperator::DoubleAt => "@@",
        UnaryOperator::Hash => "#",
        UnaryOperator::PGAbs => "@",
        UnaryOperator::PGCubeRoot => "||/",
        UnaryOperator::PGPostfixFactorial => "!",
        UnaryOperator::PGPrefixFactorial => "!!",
        UnaryOperator::PGSquareRoot => "|/",
        UnaryOperator::QuestionDash => "?-",
        UnaryOperator::QuestionPipe => "?|",
    }
}

/// Whether the path from `from` to `to` in explicit context is a relabel:
/// binary-coercible, between equal types, or an I/O conversion with no
/// `pg_cast` row (§3.5, the function-style cast's second case).
fn relabel_path(b: &Binder<'_>, from: u32, to: u32) -> bool {
    if from == to {
        return true;
    }
    if from == types::UNKNOWN {
        // A parameter of undetermined type: the I/O conversion the string types admit.
        return coerce::is_string(to);
    }
    match b.cat.cast(from, to) {
        Some(row) => row.binary,
        None => coerce::io_castable(from, to, coerce::Context::Explicit),
    }
}

/// Resolve a function call (§3.5). `Ok(None)` is a function-style cast: a
/// call of one argument, with no argument name, of a type's name.
pub(crate) fn resolve_function(
    b: &mut Binder<'_>,
    name: &ObjectName,
    args: &[Expr],
    star: bool,
) -> Result<Option<Resolved>, BindError> {
    let mut notices = Vec::new();
    let parts = name::object_name(name, &mut notices)?;
    let target = name::resolve_target(b, &parts, &mut |_| {
        // A missing schema is named alone, as PG17 names it (3F000): the
        // part before the name, for two or three parts.
        BindError::SchemaNotFound(
            parts
                .parts
                .get(parts.parts.len().saturating_sub(2))
                .cloned()
                .unwrap_or_else(|| parts.written.clone()),
        )
    })?;
    let last = parts.parts.last().cloned().unwrap_or_default();
    let inputs: Vec<u32> = args.iter().map(|a| a.ty.oid).collect();
    let arity = if star { 0 } else { args.len() };
    let (rows, had_any) = collect(
        b,
        &target,
        &last,
        |schema, n| {
            b.cat
                .functions(schema, n)
                .into_iter()
                .map(|r| {
                    let resolved = Resolved {
                        id: r.id,
                        name: r.name.clone(),
                        args: r.args.clone(),
                        result: r.result,
                        function: FuncRef {
                            id: r.id,
                            name: r.name.clone(),
                        },
                        negator: None,
                        aggregate: r.aggregate,
                    };
                    (
                        r.args,
                        r.polymorphic,
                        r.variadic.is_some(),
                        r.has_defaults,
                        r.aggregate,
                        resolved,
                    )
                })
                .collect::<Vec<_>>()
        },
        arity,
    );
    // The call as PG17 writes it in its errors: the name's parts after §2.1,
    // joined by periods (`pg_catalog.coalesce(integer, integer)`).
    let text = call_text(&parts.parts.join("."), &inputs, star);
    let candidates: Vec<Candidate> = rows
        .into_iter()
        .map(|(args, resolved)| Candidate { args, resolved })
        .collect();
    // Step 2: an exact match; unknown never finds one.
    if !inputs.contains(&types::UNKNOWN)
        && let Some(found) = candidates
            .iter()
            .find(|c| c.args == inputs)
            .map(|c| c.resolved.clone())
    {
        return Ok(Some(found));
    }
    // Step 3: the function-style cast. PG17 `func_get_detail` tries it once
    // the exact match has failed, whether or not a function of the name
    // exists, and by a name of one, two or three parts, where §2.2 says it
    // points: `"varchar"(1)` and `pg_catalog.int4(1)` are casts, and
    // `public.int4(1)` names no type.
    if !star
        && args.len() == 1
        && let Some(to) = b.type_at(&target)
    {
        let arg = &args[0];
        // A string, or a NULL without a type.
        let is_literal = arg.ty.oid == types::UNKNOWN
            && matches!(&arg.head, crate::statement::Head::Const { .. });
        if is_literal || relabel_path(b, arg.ty.oid, to) {
            return Ok(None);
        }
    }
    if candidates.is_empty() {
        return Err(if had_any {
            crate::bind::not_supported(format!(
                "polymorphic, variadic or defaulted parameters in {text}"
            ))
        } else {
            BindError::FunctionNotFound(text)
        });
    }
    match select_candidate(b, candidates, &inputs) {
        Pick::One(one) => Ok(Some(one)),
        Pick::NotFound => Err(BindError::FunctionNotFound(text)),
        Pick::Ambiguous => Err(BindError::FunctionNotUnique(text)),
    }
}
