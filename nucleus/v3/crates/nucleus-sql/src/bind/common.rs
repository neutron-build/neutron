//! Common types (card C-2a; docs/C-2-binder.md §3.6).
//!
//! Invariant owned: **I-BIND-COMMON** — UNION, INTERSECT and EXCEPT, CASE
//! (its ELSE first), COALESCE, GREATEST, LEAST, VALUES and `ARRAY[…]` take
//! one type by PG17's `select_common_type`, the manual's five steps as the
//! doc quotes them. A failure at step 3 is 42804 `%s types %s and %s cannot be
//! matched`, at step 5 42846 `%s could not convert type %s to %s`.

use crate::bind::Binder;
use crate::bind::coerce;
use crate::catalog::PgType;
use crate::error::BindError;
use crate::types;

/// `select_common_type` (§3.6): the one type of the inputs, with the
/// construct's name for the failure, and the typmod of the inputs (PG17
/// `select_common_typmod`): one all of them share, else none, at the first
/// step as at the last (card C-2e, follow-up C-2d-F1).
pub(crate) fn common_type(
    b: &Binder<'_>,
    inputs: &[PgType],
    construct: &str,
) -> Result<PgType, BindError> {
    // 1. All of one type, not unknown.
    let first = inputs.first().copied();
    if let Some(first) = first
        && inputs.iter().all(|t| t.oid == first.oid)
        && first.oid != types::UNKNOWN
    {
        // The typmod all of them share, else none: so a common type never
        // builds a length coercion where the inputs differ in typmod only
        // (PG17 `coerce_to_common_type` casts no input already of the type).
        let typmod = if inputs.iter().all(|t| t.typmod == first.typmod) {
            first.typmod
        } else {
            -1
        };
        return Ok(PgType {
            oid: first.oid,
            typmod,
        });
    }
    // 2. All unknown: text. Else the unknown inputs are ignored below.
    let known: Vec<PgType> = inputs
        .iter()
        .copied()
        .filter(|t| t.oid != types::UNKNOWN)
        .collect();
    let Some(&candidate) = known.first() else {
        return Ok(PgType::bare(types::TEXT));
    };
    // 3. One category.
    let category = b.category(candidate.oid);
    for input in &known {
        if b.category(input.oid) != category {
            // Without a typmod, as 42846 is (§3.1; card C-2k, D-5).
            return Err(BindError::TypesCannotBeMatched {
                construct: construct.to_owned(),
                first: types::format_type(PgType::bare(candidate.oid)),
                second: types::format_type(PgType::bare(input.oid)),
            });
        }
    }
    // 4. The candidate moves to a type it converts to and that does not
    // convert back; a preferred candidate stops the search.
    let mut candidate = candidate;
    for input in known.iter().skip(1) {
        if input.oid == candidate.oid {
            continue;
        }
        let forward = coerce::can_coerce(b, candidate.oid, input.oid, coerce::Context::Implicit);
        let backward = coerce::can_coerce(b, input.oid, candidate.oid, coerce::Context::Implicit);
        if forward && !backward {
            candidate = *input;
            if b.preferred(candidate.oid) {
                break;
            }
        }
    }
    // 5. Every input converts to the candidate, else 42846 (PG17 `coerce_to_common_type`,
    // which names a CASE's WHEN results so; its ELSE, the first input, always converts;
    // card C-2y, D-3).
    for input in &known {
        if input.oid != candidate.oid
            && !coerce::can_coerce(b, input.oid, candidate.oid, coerce::Context::Implicit)
        {
            let construct = match construct {
                "CASE" => "CASE/WHEN",
                _ => construct,
            };
            return Err(BindError::CannotConvert {
                construct: construct.to_owned(),
                from: types::format_type(PgType::bare(input.oid)),
                to: types::format_type(PgType::bare(candidate.oid)),
            });
        }
    }
    // The typmod: one every input shares as coerced, an unknown input or one of another type counting as none (PG17 `select_common_typmod` over the coerced inputs; card C-2f, follow-up C-2e-F1).
    let typmod = match inputs.first() {
        Some(first)
            if inputs
                .iter()
                .all(|t| t.oid == candidate.oid && t.typmod == first.typmod) =>
        {
            first.typmod
        }
        _ => -1,
    };
    Ok(PgType {
        oid: candidate.oid,
        typmod,
    })
}
