//! The type set of the slice, its spellings, typmods and literals (card C-2a).
//!
//! Invariant owned: **the type table** — `docs/C-2-binder.md` §3.1's rows as
//! constants, `format_type` as PG17 spells a type, the typmod rules with
//! their 22023 messages and WARNINGs (§3.1), §3.2's literals, and the table
//! from a `sqlparser::ast::DataType` to a type, measured on the pin (card
//! C-2a, Work 5). A type outside the set is refused with 0A000
//! `not supported yet: type %s` and is never bound (B4).
//!
//! The constants are PG17's `pg_type` rows, observed (§3.1). At binding the
//! binder takes a type's category and preferred flag from the catalog's row
//! ([`type_row`]) and falls back to these rows only for a type the catalog
//! has no row for, which in the slice is an array type: the catalog trait
//! gives an element type's array OID, not an array type's element.

use sqlparser::ast::{DataType, ExactNumberInfo, GeometricTypeKind, ObjectName, TimezoneInfo};

use crate::catalog::{PgType, TypeRow};
use crate::error::{BindError, Notice, Severity};

/// `bool`: OID 16.
pub const BOOL: u32 = 16;
/// `int2`: OID 21.
pub const INT2: u32 = 21;
/// `int4`: OID 23.
pub const INT4: u32 = 23;
/// `int8`: OID 20.
pub const INT8: u32 = 20;
/// `float4`: OID 700.
pub const FLOAT4: u32 = 700;
/// `float8`: OID 701.
pub const FLOAT8: u32 = 701;
/// `numeric`: OID 1700.
pub const NUMERIC: u32 = 1700;
/// `text`: OID 25.
pub const TEXT: u32 = 25;
/// `varchar`: OID 1043.
pub const VARCHAR: u32 = 1043;
/// `bytea`: OID 17.
pub const BYTEA: u32 = 17;
/// `date`: OID 1082.
pub const DATE: u32 = 1082;
/// `time`: OID 1083.
pub const TIME: u32 = 1083;
/// `timestamp`: OID 1114.
pub const TIMESTAMP: u32 = 1114;
/// `timestamptz`: OID 1184.
pub const TIMESTAMPTZ: u32 = 1184;
/// `interval`: OID 1186.
pub const INTERVAL: u32 = 1186;
/// `uuid`: OID 2950.
pub const UUID: u32 = 2950;
/// `jsonb`: OID 3802.
pub const JSONB: u32 = 3802;
/// `unknown`: OID 705.
pub const UNKNOWN: u32 = 705;
/// `"any"`: OID 2276, a function parameter's type only.
pub const ANY: u32 = 2276;
/// `bpchar`: OID 1042, outside §3.1 (§8 O-1).
pub const BPCHAR: u32 = 1042;

/// The category letter of an array type (§3.1: "An array type has category A").
pub const CATEGORY_ARRAY: char = 'A';

const VARHDRSZ: i32 = 4;
const NUMERIC_MAX_PRECISION: u64 = 1000;
/// The largest int32: what a written type modifier may be (card C-2c, D-1).
const INT32_MAX: u64 = 2_147_483_647;
/// PG17's range mask of an interval typmod (`INTERVAL_RANGE_MASK`).
const INTERVAL_FULL_RANGE: i32 = 0x7FFF;
/// PG17's full precision of an interval typmod (`INTERVAL_FULL_PRECISION`).
const INTERVAL_FULL_PRECISION: i32 = 0xFFFF;

/// One row of §3.1's table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TypeConst {
    /// The type's OID.
    pub oid: u32,
    /// How `format_type` spells it.
    pub name: &'static str,
    /// Its array type's OID, 0 when it has none.
    pub array_oid: u32,
    /// Its category.
    pub category: char,
    /// Whether it is preferred in its category.
    pub preferred: bool,
}

/// §3.1's table, in the doc's order: the 17 scalar types, `unknown` and `"any"`.
pub const TYPES: &[TypeConst] = &[
    TypeConst {
        oid: BOOL,
        name: "boolean",
        array_oid: 1000,
        category: 'B',
        preferred: true,
    },
    TypeConst {
        oid: INT2,
        name: "smallint",
        array_oid: 1005,
        category: 'N',
        preferred: false,
    },
    TypeConst {
        oid: INT4,
        name: "integer",
        array_oid: 1007,
        category: 'N',
        preferred: false,
    },
    TypeConst {
        oid: INT8,
        name: "bigint",
        array_oid: 1016,
        category: 'N',
        preferred: false,
    },
    TypeConst {
        oid: FLOAT4,
        name: "real",
        array_oid: 1021,
        category: 'N',
        preferred: false,
    },
    TypeConst {
        oid: FLOAT8,
        name: "double precision",
        array_oid: 1022,
        category: 'N',
        preferred: true,
    },
    TypeConst {
        oid: NUMERIC,
        name: "numeric",
        array_oid: 1231,
        category: 'N',
        preferred: false,
    },
    TypeConst {
        oid: TEXT,
        name: "text",
        array_oid: 1009,
        category: 'S',
        preferred: true,
    },
    TypeConst {
        oid: VARCHAR,
        name: "character varying",
        array_oid: 1015,
        category: 'S',
        preferred: false,
    },
    TypeConst {
        oid: BYTEA,
        name: "bytea",
        array_oid: 1001,
        category: 'U',
        preferred: false,
    },
    TypeConst {
        oid: DATE,
        name: "date",
        array_oid: 1182,
        category: 'D',
        preferred: false,
    },
    TypeConst {
        oid: TIME,
        name: "time without time zone",
        array_oid: 1183,
        category: 'D',
        preferred: false,
    },
    TypeConst {
        oid: TIMESTAMP,
        name: "timestamp without time zone",
        array_oid: 1115,
        category: 'D',
        preferred: false,
    },
    TypeConst {
        oid: TIMESTAMPTZ,
        name: "timestamp with time zone",
        array_oid: 1185,
        category: 'D',
        preferred: true,
    },
    TypeConst {
        oid: INTERVAL,
        name: "interval",
        array_oid: 1187,
        category: 'T',
        preferred: true,
    },
    TypeConst {
        oid: UUID,
        name: "uuid",
        array_oid: 2951,
        category: 'U',
        preferred: false,
    },
    TypeConst {
        oid: JSONB,
        name: "jsonb",
        array_oid: 3807,
        category: 'U',
        preferred: false,
    },
    TypeConst {
        oid: UNKNOWN,
        name: "unknown",
        array_oid: 0,
        category: 'X',
        preferred: false,
    },
    TypeConst {
        oid: ANY,
        name: "\"any\"",
        array_oid: 0,
        category: 'P',
        preferred: false,
    },
];

/// Types outside §3.1 that a message can still have to name: the result of
/// a kept function (`oid`, `name`, `"char"`, `money`, `bit`, `timetz`,
/// `regclass`, `xml`) and `bpchar` and `json`, which PG17 has. Only their
/// spellings are read: the binder never asks their category, because a
/// value of one of these types is refused as outside §3.1.
const OUTSIDE_TYPES: &[TypeConst] = &[
    TypeConst {
        oid: BPCHAR,
        name: "character",
        array_oid: 1014,
        category: 'S',
        preferred: false,
    },
    TypeConst {
        oid: 19,
        name: "name",
        array_oid: 1003,
        category: 'S',
        preferred: false,
    },
    TypeConst {
        oid: 26,
        name: "oid",
        array_oid: 1028,
        category: 'N',
        preferred: false,
    },
    TypeConst {
        oid: 114,
        name: "json",
        array_oid: 199,
        category: 'U',
        preferred: false,
    },
    TypeConst {
        oid: 1266,
        name: "time with time zone",
        array_oid: 1270,
        category: 'D',
        preferred: false,
    },
    TypeConst {
        oid: 142,
        name: "xml",
        array_oid: 143,
        category: 'U',
        preferred: false,
    },
    TypeConst {
        oid: 2205,
        name: "regclass",
        array_oid: 2210,
        category: 'S',
        preferred: false,
    },
    TypeConst {
        oid: 790,
        name: "money",
        array_oid: 791,
        category: 'N',
        preferred: false,
    },
    TypeConst {
        oid: 18,
        name: "\"char\"",
        array_oid: 1002,
        category: 'Z',
        preferred: false,
    },
    TypeConst {
        oid: 1560,
        name: "bit",
        array_oid: 1561,
        category: 'V',
        preferred: false,
    },
];

fn scalar_row(oid: u32) -> Option<&'static TypeConst> {
    TYPES.iter().find(|t| t.oid == oid)
}

/// Whether `oid` is one of §3.1's scalar types with values (`unknown` and
/// `"any"` are not).
pub fn is_scalar(oid: u32) -> bool {
    scalar_row(oid).is_some() && oid != UNKNOWN && oid != ANY
}

/// The element type of `oid` when it is one of §3.1's array types.
pub fn array_element(oid: u32) -> Option<u32> {
    TYPES
        .iter()
        .find(|t| t.array_oid != 0 && t.array_oid == oid)
        .map(|t| t.oid)
}

/// Whether `oid` is one of §3.1's array types.
pub fn is_array(oid: u32) -> bool {
    array_element(oid).is_some()
}

/// The array type of the scalar `oid`, when §3.1 gives it one.
pub fn array_of(oid: u32) -> Option<u32> {
    TYPES
        .iter()
        .find(|t| t.oid == oid && t.array_oid != 0)
        .map(|t| t.array_oid)
}

/// The type's category and preferred flag: the catalog's row when it has
/// one, else the tables above (B1: the binder reads the catalog only
/// through `Catalog`; these rows are the doc's constants).
pub(crate) fn type_row(catalog_row: Option<TypeRow>, oid: u32) -> Option<TypeRow> {
    if let Some(row) = catalog_row {
        return Some(row);
    }
    if let Some(t) = scalar_row(oid) {
        return Some(TypeRow {
            oid: t.oid,
            array_oid: t.array_oid,
            category: t.category,
            preferred: t.preferred,
            input: None,
            output: None,
            equality: None,
            hash: None,
        });
    }
    if let Some(t) = OUTSIDE_TYPES.iter().find(|t| t.oid == oid) {
        return Some(TypeRow {
            oid: t.oid,
            array_oid: t.array_oid,
            category: t.category,
            preferred: t.preferred,
            input: None,
            output: None,
            equality: None,
            hash: None,
        });
    }
    if array_element(oid).is_some() {
        return Some(TypeRow {
            oid,
            array_oid: 0,
            category: CATEGORY_ARRAY,
            preferred: false,
            input: None,
            output: None,
            equality: None,
            hash: None,
        });
    }
    None
}

/// How PG17's `format_type` spells the type (§3.1). A type neither table
/// names is spelled by its OID in angle brackets: no slice statement
/// reaches it with a client-visible name.
pub fn format_type(ty: PgType) -> String {
    if let Some(elem) = array_element(ty.oid) {
        // The element's name and typmod, `[]` after (PG17 `format_type`; §3.1; card C-2k, D-5).
        return format!("{}[]", format_type(PgType::with_typmod(elem, ty.typmod)));
    }
    let Some(t) = TYPES
        .iter()
        .chain(OUTSIDE_TYPES.iter())
        .find(|t| t.oid == ty.oid)
    else {
        return format!("<{}>", ty.oid);
    };
    let has_zone = matches!(ty.oid, TIME | TIMESTAMP | TIMESTAMPTZ | 1266);
    let zone = if has_zone {
        if t.name.ends_with(" with time zone") {
            " with time zone"
        } else {
            " without time zone"
        }
    } else {
        ""
    };
    let name = t
        .name
        .trim_end_matches(" without time zone")
        .trim_end_matches(" with time zone");
    // PG17 prints a written precision of time types between the keywords and the zone.
    let typmod = if ty.typmod >= 0 && matches!(ty.oid, TIME | TIMESTAMP | TIMESTAMPTZ | 1266) {
        format!("({})", ty.typmod)
    } else if ty.typmod >= 0 {
        typmod_suffix(ty.oid, ty.typmod)
    } else {
        String::new()
    };
    format!("{name}{typmod}{zone}")
}

/// `format_type`'s part after the type's keywords, for a typmod of at least 0.
fn typmod_suffix(oid: u32, typmod: i32) -> String {
    match oid {
        VARCHAR | BPCHAR => format!("({})", typmod - VARHDRSZ),
        NUMERIC => {
            let precision = ((typmod - VARHDRSZ) >> 16) & 0xFFFF;
            let scale = (typmod - VARHDRSZ) & 0xFFFF;
            if precision == 0 {
                String::new()
            } else if scale == 0 {
                format!("({precision})")
            } else {
                let scale = if scale >= 0x8000 {
                    scale - 0x10000
                } else {
                    scale
                };
                format!("({precision},{scale})")
            }
        }
        INTERVAL => {
            let range = (typmod >> 16) & INTERVAL_FULL_RANGE;
            let precision = typmod & INTERVAL_FULL_PRECISION;
            let precision = if precision == INTERVAL_FULL_PRECISION {
                String::new()
            } else {
                format!("({precision})")
            };
            match interval_fields(range) {
                Some(fields) => format!(" {fields}{precision}"),
                None => precision,
            }
        }
        _ => String::new(),
    }
}

/// The fields an interval typmod's range names, `None` for every field and
/// for a range PG17 has no name for. The bits are PG17's (`datetime.h`,
/// `INTERVAL_MASK(b)` is `1 << b`; `intervaltypmodout`).
fn interval_fields(range: i32) -> Option<&'static str> {
    const YEAR: i32 = 1 << 2;
    const MONTH: i32 = 1 << 1;
    const DAY: i32 = 1 << 3;
    const HOUR: i32 = 1 << 10;
    const MINUTE: i32 = 1 << 11;
    const SECOND: i32 = 1 << 12;
    const YEAR_TO_MONTH: i32 = YEAR | MONTH;
    const DAY_TO_HOUR: i32 = DAY | HOUR;
    const DAY_TO_MINUTE: i32 = DAY | HOUR | MINUTE;
    const DAY_TO_SECOND: i32 = DAY | HOUR | MINUTE | SECOND;
    const HOUR_TO_MINUTE: i32 = HOUR | MINUTE;
    const HOUR_TO_SECOND: i32 = HOUR | MINUTE | SECOND;
    const MINUTE_TO_SECOND: i32 = MINUTE | SECOND;
    Some(match range {
        YEAR => "year",
        MONTH => "month",
        DAY => "day",
        HOUR => "hour",
        MINUTE => "minute",
        SECOND => "second",
        YEAR_TO_MONTH => "year to month",
        DAY_TO_HOUR => "day to hour",
        DAY_TO_MINUTE => "day to minute",
        DAY_TO_SECOND => "day to second",
        HOUR_TO_MINUTE => "hour to minute",
        HOUR_TO_SECOND => "hour to second",
        MINUTE_TO_SECOND => "minute to second",
        _ => return None,
    })
}

/// Whether `oid` is one of the polymorphic pseudo-types of §3.5, whose
/// candidate rows are not collected (PG17's `pg_type` rows).
pub fn is_polymorphic(oid: u32) -> bool {
    matches!(
        oid,
        2277     // anyarray
            | 2283 // anyelement
            | 2776 // anynonarray
            | 3500 // anyenum
            | 3831 // anyrange
            | 4537 // anymultirange
            | 4538 // anycompatiblemultirange
            | 5077 // anycompatible
            | 5078 // anycompatiblearray
            | 5079 // anycompatiblenonarray
            | 5080 // anycompatiblerange
    )
}

/// `unknown` with no typmod.
pub fn unknown() -> PgType {
    PgType {
        oid: UNKNOWN,
        typmod: -1,
    }
}

impl PgType {
    /// Whether this is `unknown`.
    pub fn is_unknown(&self) -> bool {
        self.oid == UNKNOWN
    }
}

// ---------------------------------------------------------------------------
// Typmods (§3.1)
// ---------------------------------------------------------------------------

/// `varchar(n)`: 1 ≤ n ≤ 10485760, else 22023 (§3.1's two messages).
pub fn typmod_varchar(length: u64) -> Result<i32, BindError> {
    if length < 1 {
        return Err(BindError::InvalidTypmod(
            "length for type varchar must be at least 1".to_owned(),
        ));
    }
    if length > 10_485_760 {
        return Err(BindError::InvalidTypmod(
            "length for type varchar cannot exceed 10485760".to_owned(),
        ));
    }
    Ok(length as i32 + VARHDRSZ)
}

/// `numeric(p[, s])`: 1 ≤ p ≤ 1000 and −1000 ≤ s ≤ 1000, else 22023 (§3.1's
/// two messages). The typmod is PG17's encoding, `((p << 16) | s) + 4`.
pub fn typmod_numeric(precision: u64, scale: i64) -> Result<i32, BindError> {
    if !(1..=NUMERIC_MAX_PRECISION).contains(&precision) {
        return Err(BindError::InvalidTypmod(format!(
            "NUMERIC precision {precision} must be between 1 and 1000"
        )));
    }
    if !(-1000..=1000).contains(&scale) {
        return Err(BindError::InvalidTypmod(format!(
            "NUMERIC scale {scale} must be between -1000 and 1000"
        )));
    }
    Ok((((precision as i32) << 16) | (scale as i32 & 0xFFFF)) + VARHDRSZ)
}

/// `float(p)`: 1 ≤ p ≤ 53, else 22023 (§3.1's two messages); float4 to 24,
/// float8 from 25.
pub fn float_type(precision: u64) -> Result<u32, BindError> {
    if precision < 1 {
        return Err(BindError::InvalidTypmod(
            "precision for type float must be at least 1 bit".to_owned(),
        ));
    }
    if precision > 53 {
        return Err(BindError::InvalidTypmod(
            "precision for type float must be less than 54 bits".to_owned(),
        ));
    }
    Ok(if precision <= 24 { FLOAT4 } else { FLOAT8 })
}

/// The typmod of `time(p)`, `timestamp(p)`, `timestamptz(p)` and
/// `interval(p)`: −1 when none was written; a precision past 6 becomes 6,
/// with the type's WARNING (§3.1).
pub fn precision_typmod(
    written: Option<u64>,
    keyword: &'static str,
    with_time_zone: bool,
) -> (i32, Option<Notice>) {
    let Some(written) = written else {
        return (-1, None);
    };
    if written <= 6 {
        return (written as i32, None);
    }
    let message = if with_time_zone {
        format!("TIMESTAMP({written}) WITH TIME ZONE precision reduced to maximum allowed, 6")
    } else {
        format!("{keyword}({written}) precision reduced to maximum allowed, 6")
    };
    (
        6,
        Some(Notice {
            severity: Severity::Warning,
            sqlstate: "22023",
            message,
        }),
    )
}

/// `interval(p)`: the typmod is PG17's encoding, `(full range << 16) | p`
/// (2147418113 for `interval(1)`, observed in §3.4).
pub fn interval_typmod(precision: i32) -> i32 {
    (INTERVAL_FULL_RANGE << 16) | precision
}

// ---------------------------------------------------------------------------
// Literals (§3.2)
// ---------------------------------------------------------------------------

/// A numeric literal: its type and its text (§3.2). A literal with no point
/// and no exponent, a leading minus folded in, is int4 if it fits, else
/// int8, else numeric; one with a point or an exponent is numeric. `0x10`,
/// `0o17` and `0b101` are integers in base 16, 8 and 2. An integer's text is
/// its output form, a decimal integer without separators; a numeric's is as
/// written (its output form is C-4's, T-9).
pub fn number_literal(written: &str, negated: bool) -> (PgType, String) {
    let body = written.replace('_', "");
    let text = if negated { format!("-{body}") } else { body };
    let negative = text.starts_with('-');
    let unsigned = text.strip_prefix('-').unwrap_or(&text);
    let lower = unsigned.to_ascii_lowercase();
    let (radix, digits) = if let Some(rest) = lower.strip_prefix("0x") {
        (16, rest)
    } else if let Some(rest) = lower.strip_prefix("0o") {
        (8, rest)
    } else if let Some(rest) = lower.strip_prefix("0b") {
        (2, rest)
    } else {
        (10, unsigned)
    };
    let numeric = || {
        (
            PgType {
                oid: NUMERIC,
                typmod: -1,
            },
            text.clone(),
        )
    };
    let point_or_exponent = radix == 10 && (unsigned.contains('.') || lower.contains('e'));
    if point_or_exponent || digits.is_empty() || digits.len() > 40 {
        return numeric();
    }
    let Ok(magnitude) = u128::from_str_radix(digits, radix) else {
        return numeric();
    };
    const I128_MIN_MAGNITUDE: u128 = 1u128 << 127;
    let value: Option<i128> = if negative {
        if magnitude == I128_MIN_MAGNITUDE {
            Some(i128::MIN)
        } else if magnitude <= i128::MAX as u128 {
            Some(-(magnitude as i128))
        } else {
            None
        }
    } else if magnitude <= i128::MAX as u128 {
        Some(magnitude as i128)
    } else {
        None
    };
    match value {
        None => numeric(),
        Some(value) => {
            let fits_i32 = value >= i32::MIN as i128 && value <= i32::MAX as i128;
            let fits_i64 = value >= i64::MIN as i128 && value <= i64::MAX as i128;
            let oid = if fits_i32 {
                INT4
            } else if fits_i64 {
                INT8
            } else {
                NUMERIC
            };
            (PgType { oid, typmod: -1 }, value.to_string())
        }
    }
}

// ---------------------------------------------------------------------------
// Written types (card C-2a, Work 5)
// ---------------------------------------------------------------------------

/// The result of resolving a written type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedType {
    /// The type.
    pub r#type: PgType,
    /// The WARNINGs its typmods raised (§3.1).
    pub notices: Vec<Notice>,
}

impl ResolvedType {
    fn bare(oid: u32) -> Self {
        ResolvedType {
            r#type: PgType::bare(oid),
            notices: Vec::new(),
        }
    }

    fn with(oid: u32, typmod: i32, notice: Option<Notice>) -> Self {
        ResolvedType {
            r#type: PgType::with_typmod(oid, typmod),
            notices: notice.into_iter().collect(),
        }
    }
}

/// The error for a type outside §3.1 (0A000 `not supported yet: type %s`, B4).
pub fn unsupported_type(spelling: String) -> BindError {
    BindError::NotSupported {
        form: format!("type {spelling}"),
        hint: None,
    }
}

/// A written type as the binder classifies it.
enum Written<'a> {
    /// A scalar of the slice that takes no typmod.
    Scalar(u32),
    /// An integer type that takes no typmod, with what was written after it
    /// and the keyword as written, which PG17's grammar makes the type's name
    /// (§3.1, card C-2k, D-5).
    Integer(u32, &'a Option<u64>, &'static str),
    /// `float` with what was written after it.
    Float(&'a ExactNumberInfo),
    /// `numeric` or `decimal` with what was written after it.
    Numeric(&'a ExactNumberInfo),
    /// `varchar` with its length.
    Varchar(&'a Option<sqlparser::ast::CharacterLength>),
    /// `time` with its precision and time zone.
    Time(&'a Option<u64>, &'a TimezoneInfo),
    /// `timestamp` with its precision and time zone.
    Timestamp(&'a Option<u64>, &'a TimezoneInfo),
    /// `interval` with its fields and precision.
    Interval {
        /// The fields written, `None` for every field.
        fields: &'a Option<sqlparser::ast::IntervalFields>,
        /// The precision written.
        precision: &'a Option<u64>,
    },
    /// An array of a written element type.
    Array(&'a sqlparser::ast::ArrayElemTypeDef),
    /// A name the pin does not know as a type keyword, with its modifiers.
    Custom(&'a ObjectName, &'a [sqlparser::ast::TypeModifier]),
    /// A type outside §3.1, spelled as it is named in the refusal.
    Outside(String),
}

/// Classify a written type. The match is exhaustive and has no `_` arm: a
/// variant is classified where it is met (D-7).
fn written(dt: &DataType) -> Written<'_> {
    use DataType::*;
    let s = |name: &str| Written::Outside(name.to_owned());
    let with_u64 = |name: &str, n: &Option<u64>| match n {
        None => s(name),
        Some(n) => Written::Outside(format!("{name}({n})")),
    };
    let with_length = |name: &str, len: &Option<sqlparser::ast::CharacterLength>| match len {
        None => s(name),
        Some(sqlparser::ast::CharacterLength::Max) => Written::Outside(format!("{name}(MAX)")),
        Some(sqlparser::ast::CharacterLength::IntegerLength { length, unit }) => match unit {
            None => Written::Outside(format!("{name}({length})")),
            Some(sqlparser::ast::CharLengthUnits::Characters) => {
                Written::Outside(format!("{name}({length} CHARACTERS)"))
            }
            Some(sqlparser::ast::CharLengthUnits::Octets) => {
                Written::Outside(format!("{name}({length} OCTETS)"))
            }
        },
    };
    let with_info = |name: &str, info: &ExactNumberInfo| {
        Written::Outside(format!("{name}{}", exact_number_info(info)))
    };
    match dt {
        Table(_) => s("table"),
        NamedTable {
            name: _,
            columns: _,
        } => s("named table"),
        Character(f0) => with_length("character", f0),
        Char(f0) => with_length("character", f0),
        CharacterVarying(f0) => Written::Varchar(f0),
        CharVarying(f0) => with_length("char varying", f0),
        Varchar(f0) => Written::Varchar(f0),
        Nvarchar(f0) => with_length("nvarchar", f0),
        Uuid => Written::Scalar(UUID),
        CharacterLargeObject(f0) => with_u64("character large object", f0),
        CharLargeObject(f0) => with_u64("character large object", f0),
        Clob(f0) => with_u64("character large object", f0),
        Binary(f0) => with_u64("binary", f0),
        Varbinary(_) => s("varbinary"),
        Blob(f0) => with_u64("blob", f0),
        TinyBlob => s("tinyblob"),
        MediumBlob => s("mediumblob"),
        LongBlob => s("longblob"),
        Bytes(f0) => with_u64("bytes", f0),
        Numeric(f0) => Written::Numeric(f0),
        Decimal(f0) => Written::Numeric(f0),
        DecimalUnsigned(f0) => with_info("decimal unsigned", f0),
        BigNumeric(f0) => with_info("bignumeric", f0),
        BigDecimal(f0) => with_info("bignumeric", f0),
        Dec(f0) => with_info("dec", f0),
        DecUnsigned(f0) => with_info("dec unsigned", f0),
        Float(f0) => Written::Float(f0),
        FloatUnsigned(f0) => with_info("float unsigned", f0),
        TinyInt(f0) => with_u64("tinyint", f0),
        TinyIntUnsigned(f0) => with_u64("tinyint unsigned", f0),
        UTinyInt => s("utinyint"),
        Int2(f0) => Written::Integer(INT2, f0, "int2"),
        Int2Unsigned(f0) => with_u64("int2 unsigned", f0),
        SmallInt(f0) => Written::Integer(INT2, f0, "smallint"),
        SmallIntUnsigned(f0) => with_u64("smallint unsigned", f0),
        USmallInt => s("usmallint"),
        MediumInt(f0) => with_u64("mediumint", f0),
        MediumIntUnsigned(f0) => with_u64("mediumint unsigned", f0),
        Int(f0) => Written::Integer(INT4, f0, "integer"),
        Int4(f0) => Written::Integer(INT4, f0, "int4"),
        Int8(f0) => Written::Integer(INT8, f0, "int8"),
        Int16 => s("int16"),
        Int32 => s("int32"),
        Int64 => s("int64"),
        Int128 => s("int128"),
        Int256 => s("int256"),
        Integer(f0) => Written::Integer(INT4, f0, "integer"),
        IntUnsigned(f0) => with_u64("integer unsigned", f0),
        Int4Unsigned(f0) => with_u64("integer unsigned", f0),
        IntegerUnsigned(f0) => with_u64("integer unsigned", f0),
        HugeInt => s("hugeint"),
        UHugeInt => s("uhugeint"),
        UInt8 => s("uint8"),
        UInt16 => s("uint16"),
        UInt32 => s("uint32"),
        UInt64 => s("uint64"),
        UInt128 => s("uint128"),
        UInt256 => s("uint256"),
        BigInt(f0) => Written::Integer(INT8, f0, "bigint"),
        BigIntUnsigned(f0) => with_u64("bigint unsigned", f0),
        UBigInt => s("ubigint"),
        Int8Unsigned(f0) => with_u64("int8 unsigned", f0),
        Signed => s("signed"),
        SignedInteger => s("signed"),
        Unsigned => s("unsigned"),
        UnsignedInteger => s("unsigned"),
        Float4 => Written::Scalar(FLOAT4),
        Float32 => s("float32"),
        Float64 => s("float64"),
        Real => Written::Scalar(FLOAT4),
        RealUnsigned => s("real unsigned"),
        Float8 => Written::Scalar(FLOAT8),
        Double(f0) => with_info("double", f0),
        DoubleUnsigned(f0) => with_info("double unsigned", f0),
        DoublePrecision => Written::Scalar(FLOAT8),
        DoublePrecisionUnsigned => s("double precision unsigned"),
        Zerofill(f0) => Written::Outside(format!("{} zerofill", spelled_type(f0))),
        Bool => Written::Scalar(BOOL),
        Boolean => Written::Scalar(BOOL),
        Date => Written::Scalar(DATE),
        Date32 => s("date32"),
        Time(f0, f1) => Written::Time(f0, f1),
        Datetime(f0) => with_u64("datetime", f0),
        Datetime64(f0, _) => with_u64("datetime64", &Some(*f0)),
        Timestamp(f0, f1) => Written::Timestamp(f0, f1),
        TimestampNtz(f0) => with_u64("timestamp_ntz", f0),
        Interval { fields, precision } => Written::Interval { fields, precision },
        JSON => s("json"),
        JSONB => Written::Scalar(crate::types::JSONB),
        Regclass => s("regclass"),
        Text => Written::Scalar(TEXT),
        TinyText => s("tinytext"),
        MediumText => s("mediumtext"),
        LongText => s("longtext"),
        String(f0) => with_u64("string", f0),
        Collate(f0, _) => Written::Outside(format!("{} COLLATE", spelled_type(f0))),
        FixedString(f0) => with_u64("fixedstring", &Some(*f0)),
        Bytea => Written::Scalar(BYTEA),
        Bit(f0) => with_u64("bit", f0),
        BitVarying(f0) => with_u64("bit varying", f0),
        VarBit(f0) => with_u64("varbit", f0),
        Custom(name, modifiers) => Written::Custom(name, modifiers),
        Array(f0) => Written::Array(f0),
        Map(f0, f1, _) => {
            Written::Outside(format!("map({}, {})", spelled_type(f0), spelled_type(f1)))
        }
        Tuple(_) => s("tuple"),
        Nested(_) => s("nested"),
        Object(_) => s("object"),
        Enum(_, _) => s("enum"),
        Set(_) => s("set"),
        Struct(_, _) => s("struct"),
        Union(_) => s("union"),
        Nullable(f0) => Written::Outside(format!("{} nullable", spelled_type(f0))),
        LowCardinality(f0) => Written::Outside(format!("low cardinality {}", spelled_type(f0))),
        Unspecified => s("unspecified"),
        Trigger => s("trigger"),
        AnyType => s("anytype"),
        GeometricType(f0) => match f0 {
            GeometricTypeKind::Point => s("point"),
            GeometricTypeKind::Line => s("line"),
            GeometricTypeKind::LineSegment => s("lseg"),
            GeometricTypeKind::GeometricBox => s("box"),
            GeometricTypeKind::GeometricPath => s("path"),
            GeometricTypeKind::Polygon => s("polygon"),
            GeometricTypeKind::Circle => s("circle"),
        },
        TsVector => s("tsvector"),
        TsQuery => s("tsquery"),
    }
}

fn exact_number_info(info: &ExactNumberInfo) -> String {
    match info {
        ExactNumberInfo::None => String::new(),
        ExactNumberInfo::Precision(p) => format!("({p})"),
        ExactNumberInfo::PrecisionAndScale(p, s) => format!("({p},{s})"),
    }
}

/// The element type of an array's written definition.
fn array_element_type(def: &sqlparser::ast::ArrayElemTypeDef) -> Result<&DataType, BindError> {
    use sqlparser::ast::ArrayElemTypeDef::*;
    match def {
        None => Err(unsupported_type("array".to_owned())),
        AngleBracket(elem)
        | SquareBracket(elem, _)
        | Parenthesis(elem)
        | ParenthesisNotNull(elem)
        | Qualified(elem, _) => Ok(elem),
    }
}

/// The type under a written type's array suffixes, and how many there are. By
/// iteration: `int4[][]…` is one level a pair of brackets (card C-2r, D-4).
fn innermost(dt: &DataType) -> Result<(&DataType, usize), BindError> {
    let mut elem = dt;
    let mut dimensions = 0;
    while let DataType::Array(def) = elem {
        elem = array_element_type(def)?;
        dimensions += 1;
    }
    Ok((elem, dimensions))
}

fn fields_spelled_type(fields: &Option<sqlparser::ast::IntervalFields>) -> String {
    use sqlparser::ast::IntervalFields::*;
    match fields {
        None => String::new(),
        Some(Year) => " year".to_owned(),
        Some(Month) => " month".to_owned(),
        Some(Day) => " day".to_owned(),
        Some(Hour) => " hour".to_owned(),
        Some(Minute) => " minute".to_owned(),
        Some(Second) => " second".to_owned(),
        Some(YearToMonth) => " year to month".to_owned(),
        Some(DayToHour) => " day to hour".to_owned(),
        Some(DayToMinute) => " day to minute".to_owned(),
        Some(DayToSecond) => " day to second".to_owned(),
        Some(HourToMinute) => " hour to minute".to_owned(),
        Some(HourToSecond) => " hour to second".to_owned(),
        Some(MinuteToSecond) => " minute to second".to_owned(),
    }
}

/// A type name's parts, as the binder's lookup takes them: every part must
/// be an identifier.
pub(crate) fn name_parts(name: &ObjectName) -> Result<Vec<sqlparser::ast::Ident>, BindError> {
    let mut parts = Vec::with_capacity(name.0.len());
    for part in &name.0 {
        match part {
            sqlparser::ast::ObjectNamePart::Identifier(id) => parts.push(id.clone()),
            sqlparser::ast::ObjectNamePart::Function(_) => {
                return Err(BindError::NotSupported {
                    form: "function parts in qualified names".to_owned(),
                    hint: None,
                });
            }
        }
    }
    Ok(parts)
}

/// Resolve a written type to a type of §3.1, or the error for one outside
/// it. `lookup` resolves a name the pin does not know as a type keyword
/// (§2.3): `Ok(None)` when the catalog has no type of that name. An array
/// type is resolved with its element's typmod and the element's WARNINGs,
/// as PG17's `typenameTypeIdAndMod` gives it (card C-2e, follow-up
/// C-2d-F1).
pub(crate) fn resolve_data_type(
    dt: &DataType,
    lookup: &mut dyn FnMut(&[sqlparser::ast::Ident]) -> Result<u32, BindError>,
) -> Result<ResolvedType, BindError> {
    match written(dt) {
        Written::Scalar(oid) => Ok(ResolvedType::bare(oid)),
        Written::Integer(oid, None, _) => Ok(ResolvedType::bare(oid)),
        Written::Integer(_, Some(_), spelling) => {
            Err(BindError::TypmodNotAllowed(spelling.to_owned()))
        }
        Written::Float(ExactNumberInfo::None) => Ok(ResolvedType::bare(FLOAT8)),
        Written::Float(ExactNumberInfo::Precision(p)) => Ok(ResolvedType::bare(float_type(*p)?)),
        Written::Float(info) => Err(unsupported_type(format!(
            "float{}",
            exact_number_info(info)
        ))),
        Written::Numeric(info) => {
            let typmod = match info {
                ExactNumberInfo::None => -1,
                ExactNumberInfo::Precision(p) => typmod_numeric(*p, 0)?,
                ExactNumberInfo::PrecisionAndScale(p, s) => typmod_numeric(*p, *s)?,
            };
            Ok(ResolvedType::with(NUMERIC, typmod, None))
        }
        Written::Varchar(None) => Ok(ResolvedType::bare(VARCHAR)),
        Written::Varchar(Some(sqlparser::ast::CharacterLength::IntegerLength {
            length,
            unit: None,
        })) => Ok(ResolvedType::with(VARCHAR, typmod_varchar(*length)?, None)),
        Written::Varchar(Some(other)) => Err(unsupported_type(format!(
            "character varying{}",
            match other {
                sqlparser::ast::CharacterLength::Max => "(MAX)".to_owned(),
                sqlparser::ast::CharacterLength::IntegerLength { length, .. } =>
                    format!("({length})"),
            }
        ))),
        Written::Time(precision, tz) => match tz {
            TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => {
                let (typmod, notice) = precision_typmod(*precision, "TIME", false);
                Ok(ResolvedType::with(TIME, typmod, notice))
            }
            TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => Err(unsupported_type(format!(
                "time{} with time zone",
                precision_suffix(precision)
            ))),
        },
        Written::Timestamp(precision, tz) => match tz {
            TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => {
                let (typmod, notice) = precision_typmod(*precision, "TIMESTAMP", false);
                Ok(ResolvedType::with(TIMESTAMP, typmod, notice))
            }
            TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => {
                let (typmod, notice) = precision_typmod(*precision, "TIMESTAMP", true);
                Ok(ResolvedType::with(TIMESTAMPTZ, typmod, notice))
            }
        },
        Written::Interval { fields, precision } => {
            if fields.is_some() {
                return Err(unsupported_type(format!(
                    "interval{}{}",
                    fields_spelled_type(fields),
                    precision_suffix(precision)
                )));
            }
            let (p, notice) = precision_typmod(*precision, "INTERVAL", false);
            Ok(ResolvedType::with(INTERVAL, interval_typmod(p), notice))
        }
        Written::Array(def) => {
            let (elem, dimensions) = innermost(array_element_type(def)?)?;
            let mut resolved = resolve_data_type(elem, lookup).map_err(|error| match error {
                BindError::TypmodNotAllowed(name) => {
                    BindError::TypmodNotAllowed(format!("{name}{}", "[]".repeat(dimensions + 1)))
                }
                other => other,
            })?;
            for _ in 0..=dimensions {
                let Some(array_oid) = array_of(resolved.r#type.oid) else {
                    return Err(unsupported_type(format!(
                        "{}[]",
                        format_type(resolved.r#type)
                    )));
                };
                resolved.r#type = PgType::with_typmod(array_oid, resolved.r#type.typmod);
            }
            Ok(resolved)
        }
        Written::Custom(name, modifiers) => {
            // A name the pin does not take as a type keyword (§2.2, §2.3): a
            // type of §3.1 under another spelling, quoted or schema-qualified
            // (`"int4"`, `pg_catalog.int4`), a type outside §3.1, or no type.
            // It is named as written, after §2.1.
            let parts = name_parts(name)?;
            let mut notices = Vec::new();
            let written: Vec<String> = parts
                .iter()
                .map(|part| crate::bind::name::identifier(part, &mut notices))
                .collect();
            let written = written.join(".");
            let oid = lookup(&parts)?;
            if !is_scalar(oid) {
                if !modifiers.is_empty() {
                    return Err(unsupported_type(format!("{written} with type modifiers")));
                }
                return Err(unsupported_type(format_type(PgType::bare(oid))));
            }
            custom_type(oid, &written, modifiers)
        }
        Written::Outside(spelling) => Err(unsupported_type(spelling)),
    }
}

/// A `Custom` spelling of a type of §3.1 with what was written after it
/// (§3.1's typmod rules; PG 17.11, observed): nothing is the bare type;
/// `varchar(n)`, `numeric(p[, s])`, `time(p)`, `timestamp(p)` and
/// `timestamptz(p)` take the rules of their keyword spellings; a modifier on
/// a type that takes none is PG17's 42601, naming the type as written
/// (`pg_catalog.int4(5)`); a modifier that is not a plain number is outside
/// the slice. On a type that takes a modifier each plain number is read as
/// an int32 first, as PG17 reads a typmod: one past it is 22003 `value "%s"
/// is out of range for type integer`; then a wrong count is 22023 `invalid
/// type modifier` (numeric's, `invalid NUMERIC type modifier`). Both are PG
/// 17.11's by verdict C-2a (follow-up C-2a-F4), pairs of the doc since draft 4
/// (§3.1; card C-2k). A
/// quoted or schema-qualified `interval`'s modifiers are PG17's
/// `intervaltypmodin`'s, not the keyword spelling's precision: a range mask
/// and an optional precision (card C-2d, follow-up C-2c-F2).
fn custom_type(
    oid: u32,
    written: &str,
    modifiers: &[sqlparser::ast::TypeModifier],
) -> Result<ResolvedType, BindError> {
    use sqlparser::ast::TypeModifier;
    // Each modifier is a plain number, kept as written: its text is what
    // the 22003 names. Nothing is read yet.
    let mut texts: Vec<&str> = Vec::with_capacity(modifiers.len());
    for modifier in modifiers {
        match modifier {
            TypeModifier::Number(text, false) if is_digits(text) => texts.push(text),
            TypeModifier::Number(..) | TypeModifier::Identifier(_) | TypeModifier::String(_) => {
                return Err(unsupported_type(format!("{written} with type modifiers")));
            }
        }
    }
    // No number is the bare type; a type that takes no modifier is refused
    // whatever its numbers are.
    if texts.is_empty() {
        return Ok(ResolvedType::bare(oid));
    }
    if !matches!(
        oid,
        VARCHAR | NUMERIC | TIME | TIMESTAMP | TIMESTAMPTZ | INTERVAL
    ) {
        return Err(BindError::TypmodNotAllowed(written.to_owned()));
    }
    // Every number is read as an int32 before any typmod rule runs.
    let mut numbers = Vec::with_capacity(texts.len());
    for text in &texts {
        numbers.push(typmod_int32(text)?);
    }
    match (oid, numbers.as_slice()) {
        (VARCHAR, [n]) => Ok(ResolvedType::with(VARCHAR, typmod_varchar(*n)?, None)),
        (NUMERIC, [p]) => Ok(ResolvedType::with(NUMERIC, typmod_numeric(*p, 0)?, None)),
        (NUMERIC, [p, s]) => Ok(ResolvedType::with(
            NUMERIC,
            typmod_numeric(*p, typmod_scale(*s)?)?,
            None,
        )),
        // PG17 refuses a third modifier before the typmod rules run.
        (NUMERIC, [_, _, ..]) => Err(BindError::InvalidTypmod(
            "invalid NUMERIC type modifier".to_owned(),
        )),
        (TIME, [p]) => {
            let (typmod, notice) = precision_typmod(Some(*p), "TIME", false);
            Ok(ResolvedType::with(TIME, typmod, notice))
        }
        (TIMESTAMP, [p]) => {
            let (typmod, notice) = precision_typmod(Some(*p), "TIMESTAMP", false);
            Ok(ResolvedType::with(TIMESTAMP, typmod, notice))
        }
        (TIMESTAMPTZ, [p]) => {
            let (typmod, notice) = precision_typmod(Some(*p), "TIMESTAMP", true);
            Ok(ResolvedType::with(TIMESTAMPTZ, typmod, notice))
        }
        // A quoted or schema-qualified interval's modifiers are a range mask
        // and an optional precision, PG 17.11's `intervaltypmodin` (card
        // C-2d, follow-up C-2c-F2), never the keyword spelling's precision.
        (INTERVAL, [range]) => {
            let (typmod, notice) = typmod_interval(*range, None)?;
            Ok(ResolvedType::with(INTERVAL, typmod, notice))
        }
        (INTERVAL, [range, p]) => {
            let (typmod, notice) = typmod_interval(*range, Some(*p))?;
            Ok(ResolvedType::with(INTERVAL, typmod, notice))
        }
        (INTERVAL, [_, _, ..]) => Err(BindError::InvalidTypmod(
            "invalid INTERVAL type modifier".to_owned(),
        )),
        // A wrong count on a type that takes one modifier (PG 17.11's
        // `anychar_typmodin` and `anytime_typmodin`).
        (VARCHAR | TIME | TIMESTAMP | TIMESTAMPTZ, _) => {
            Err(BindError::InvalidTypmod("invalid type modifier".to_owned()))
        }
        // Every type that takes a modifier is matched above, with any count.
        _ => Err(BindError::NoStatement(usize::MAX)),
    }
}

/// A quoted or schema-qualified `interval`'s modifiers as PG 17.11's
/// `intervaltypmodin` reads them (card C-2d, follow-up C-2c-F2): `range` is
/// one of the fourteen range masks, else 22023 `invalid INTERVAL type
/// modifier`, checked before the precision so that a wrong mask gives no
/// WARNING. The full range alone is the bare type, typmod −1. Otherwise the
/// typmod is PG17's `(range << 16) | precision`, the full precision when none
/// was written; a precision written follows the keyword spelling's rule: 0 to
/// 6, reduced to 6 with §3.1's WARNING. Both numbers were read as int32s.
fn typmod_interval(range: u64, precision: Option<u64>) -> Result<(i32, Option<Notice>), BindError> {
    let range = i32::try_from(range)
        .ok()
        .filter(|range| is_interval_range(*range))
        .ok_or_else(|| BindError::InvalidTypmod("invalid INTERVAL type modifier".to_owned()))?;
    if precision.is_none() && range == INTERVAL_FULL_RANGE {
        return Ok((-1, None));
    }
    let (precision, notice) = match precision {
        None => (INTERVAL_FULL_PRECISION, None),
        Some(written) => precision_typmod(Some(written), "INTERVAL", false),
    };
    Ok(((range << 16) | precision, notice))
}

/// Whether `range` is one of PG17's fourteen interval range masks
/// (`intervaltypmodin`): every field, or a range `intervaltypmodout` names.
fn is_interval_range(range: i32) -> bool {
    range == INTERVAL_FULL_RANGE || interval_fields(range).is_some()
}

/// Whether `text` is a run of digits: what a written type modifier must be
/// to be a plain number (`5`), as `5.0`, `0x1f` and `5_000` are not.
fn is_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

/// A written type modifier read as PG17 reads a typmod (card C-2c, D-1; PG
/// 17.11 `pg_strtoint32_safe`): `text` is a run of digits, and its value
/// must fit an int32, else 22003 `value "%s" is out of range for type
/// integer`, `%s` the text as written. The value is non-negative, 0 to
/// 2147483647, so that the typmod helpers take it without a cast that can
/// lose a bit. By its digits: without its leading zeros a run longer than
/// int32's ten digits is out of range whatever it is, and no wider integer
/// is parsed.
fn typmod_int32(text: &str) -> Result<u64, BindError> {
    let digits = text.trim_start_matches('0');
    if digits.len() > 10 {
        return Err(BindError::TypmodOutOfRange(text.to_owned()));
    }
    // A run of at most ten digits is a u64, so the parse cannot fail; an
    // empty run (`0`, `00`) is 0.
    let value: u64 = if digits.is_empty() {
        0
    } else {
        digits
            .parse()
            .map_err(|_| BindError::TypmodOutOfRange(text.to_owned()))?
    };
    if value > INT32_MAX {
        return Err(BindError::TypmodOutOfRange(text.to_owned()));
    }
    Ok(value)
}

/// A written scale as the `i64` [`typmod_numeric`] takes: it was read by
/// [`typmod_int32`], so 0 to 2147483647, and this cannot lose a bit.
fn typmod_scale(scale: u64) -> Result<i64, BindError> {
    i64::try_from(scale).map_err(|_| BindError::NoStatement(usize::MAX))
}

fn precision_suffix(precision: &Option<u64>) -> String {
    precision.map(|p| format!("({p})")).unwrap_or_default()
}

/// A type's name in §3.1's first column: `bool`, `int4`, `varchar`, `time`,
/// ... as PG17's `pg_type.typname` spells it. The name a cast's output column
/// takes when its argument has no strong name (§2.5), an array type's being
/// its element type's. `None` for a type outside the set.
pub fn slice_name(oid: u32) -> Option<&'static str> {
    Some(match oid {
        BOOL => "bool",
        INT2 => "int2",
        INT4 => "int4",
        INT8 => "int8",
        FLOAT4 => "float4",
        FLOAT8 => "float8",
        NUMERIC => "numeric",
        TEXT => "text",
        VARCHAR => "varchar",
        BYTEA => "bytea",
        DATE => "date",
        TIME => "time",
        TIMESTAMP => "timestamp",
        TIMESTAMPTZ => "timestamptz",
        INTERVAL => "interval",
        UUID => "uuid",
        JSONB => "jsonb",
        _ => return None,
    })
}

/// The §3.1 name of the type a cast or a typed literal is written to (§2.5):
/// `slice_name` of the type it resolves to, by the spellings `written`
/// classifies, an array type its element type's without `[]` (`'{1}'::integer[]`
/// gives `int4`). A `Custom` name is resolved through `custom`, which gives
/// the type it names on the effective path (§2.3), so `"int4"` and
/// `pg_catalog.int4` are named `int4` as the keyword spelling is. `None` for
/// a type outside §3.1, which never reaches an output column: binding
/// refuses it first. Derived through `written`, whose match is exhaustive
/// (D-7).
pub(crate) fn slice_type_name(
    dt: &DataType,
    custom: &mut dyn FnMut(&ObjectName) -> Option<u32>,
) -> Option<&'static str> {
    Some(match written(dt) {
        Written::Scalar(oid) | Written::Integer(oid, _, _) => slice_name(oid)?,
        Written::Float(info) => match info {
            ExactNumberInfo::None => "float8",
            // `float_type`'s rule: float4 to 24, float8 from 25.
            ExactNumberInfo::Precision(p) if (1..=24).contains(p) => "float4",
            ExactNumberInfo::Precision(_) => "float8",
            ExactNumberInfo::PrecisionAndScale(_, _) => return None,
        },
        Written::Numeric(_) => "numeric",
        Written::Varchar(_) => "varchar",
        Written::Time(_, tz) => match tz {
            TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => "time",
            TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => return None,
        },
        Written::Timestamp(_, tz) => match tz {
            TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => "timestamp",
            TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => "timestamptz",
        },
        Written::Interval { .. } => "interval",
        Written::Array(def) => {
            slice_type_name(innermost(array_element_type(def).ok()?).ok()?.0, custom)?
        }
        Written::Custom(name, _) => slice_name(custom(name)?)?,
        Written::Outside(_) => return None,
    })
}

/// Whether a written type carries a collation (`int4 COLLATE "C"`): outside
/// the slice (§4). A type nested in another is looked at too.
pub(crate) fn type_has_collation(dt: &DataType) -> bool {
    match written(dt) {
        Written::Outside(spelling) => spelling.ends_with(" COLLATE"),
        Written::Array(def) => array_element_type(def)
            .and_then(innermost)
            .is_ok_and(|(elem, _)| type_has_collation(elem)),
        _ => false,
    }
}

/// How a written type is named, for a type nested in another written type
/// (`int4 zerofill`): an outside type's keywords, else `format_type`'s spelling.
pub(crate) fn spelled_type(dt: &DataType) -> String {
    match written(dt) {
        Written::Outside(spelling) => spelling,
        Written::Scalar(oid) => format_type(PgType::bare(oid)),
        Written::Integer(oid, _, _) => format_type(PgType::bare(oid)),
        Written::Float(ExactNumberInfo::None) => "float".to_owned(),
        Written::Float(info) => format!("float{}", exact_number_info(info)),
        Written::Numeric(info) => format!("numeric{}", exact_number_info(info)),
        Written::Varchar(len) => format!(
            "character varying{}",
            match len {
                None => String::new(),
                Some(sqlparser::ast::CharacterLength::Max) => "(MAX)".to_owned(),
                Some(sqlparser::ast::CharacterLength::IntegerLength { length, unit }) => match unit
                {
                    None => format!("({length})"),
                    Some(sqlparser::ast::CharLengthUnits::Characters) =>
                        format!("({length} CHARACTERS)"),
                    Some(sqlparser::ast::CharLengthUnits::Octets) => format!("({length} OCTETS)"),
                },
            }
        ),
        Written::Time(precision, tz) => {
            let zone = match tz {
                TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => " without time zone",
                TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => " with time zone",
            };
            format!("time{}{zone}", precision_suffix(precision))
        }
        Written::Timestamp(precision, tz) => {
            let zone = match tz {
                TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => " without time zone",
                TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => " with time zone",
            };
            format!("timestamp{}{zone}", precision_suffix(precision))
        }
        Written::Interval { fields, precision } => {
            format!(
                "interval{}{}",
                fields_spelled_type(fields),
                precision_suffix(precision)
            )
        }
        Written::Array(def) => match array_element_type(def).and_then(innermost) {
            Ok((elem, dimensions)) => {
                format!("{}{}", spelled_type(elem), "[]".repeat(dimensions + 1))
            }
            Err(_) => "[]".to_owned(),
        },
        Written::Custom(name, _) => name
            .0
            .iter()
            .map(|part| match part {
                sqlparser::ast::ObjectNamePart::Identifier(id) => id.value.as_str(),
                sqlparser::ast::ObjectNamePart::Function(_) => "",
            })
            .collect::<Vec<_>>()
            .join("."),
    }
}
