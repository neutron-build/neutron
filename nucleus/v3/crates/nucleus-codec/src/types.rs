//! The types that a column can have: what they are to the bytes ([`Type`]), and what the client
//! called them ([`Declared`]), which a definition keeps (docs/C-T6-rehost.md 3.2).

use crate::bytes::Reader;
use crate::error::{CodecError, Result};

/// A type that is no array.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(missing_docs)] // Each is PostgreSQL's of that name.
pub enum Scalar {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
    /// text and varchar.
    Text,
    /// char(n), whose spaces at the end say nothing.
    Bpchar,
    Bytea,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Interval,
    Uuid,
    Jsonb,
}

/// What a column's bytes are: a scalar's, or an array's of one. An array of arrays is no type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Type {
    /// The type, or that of the elements.
    pub scalar: Scalar,
    /// Whether it is the array of it.
    pub array: bool,
}

/// The type's OID and its array type's.
struct Row(Scalar, u32, u32);

const VARCHAR: u32 = 1043;
const VARCHARS: u32 = 1015;

const TYPES: [Row; 18] = [
    Row(Scalar::Bool, 16, 1000),
    Row(Scalar::Int2, 21, 1005),
    Row(Scalar::Int4, 23, 1007),
    Row(Scalar::Int8, 20, 1016),
    Row(Scalar::Float4, 700, 1021),
    Row(Scalar::Float8, 701, 1022),
    Row(Scalar::Numeric, 1700, 1231),
    Row(Scalar::Text, 25, 1009),
    Row(Scalar::Text, VARCHAR, VARCHARS),
    Row(Scalar::Bpchar, 1042, 1014),
    Row(Scalar::Bytea, 17, 1001),
    Row(Scalar::Date, 1082, 1182),
    Row(Scalar::Time, 1083, 1183),
    Row(Scalar::Timestamp, 1114, 1115),
    Row(Scalar::TimestampTz, 1184, 1185),
    Row(Scalar::Interval, 1186, 1187),
    Row(Scalar::Uuid, 2950, 2951),
    Row(Scalar::Jsonb, 3802, 3807),
];

impl From<Scalar> for Type {
    fn from(scalar: Scalar) -> Type {
        let array = false;
        Type { scalar, array }
    }
}

impl Scalar {
    /// The length that every value of the type has; none when they differ.
    #[inline]
    pub fn width(self) -> Option<usize> {
        match self {
            Scalar::Bool => Some(1),
            Scalar::Int2 => Some(2),
            Scalar::Int4 | Scalar::Float4 | Scalar::Date => Some(4),
            Scalar::Int8
            | Scalar::Float8
            | Scalar::Time
            | Scalar::Timestamp
            | Scalar::TimestampTz => Some(8),
            Scalar::Interval | Scalar::Uuid => Some(16),
            Scalar::Numeric | Scalar::Text | Scalar::Bpchar | Scalar::Bytea | Scalar::Jsonb => None,
        }
    }
}

impl Type {
    /// The array type of these elements.
    pub const fn array(scalar: Scalar) -> Type {
        let array = true;
        Type { scalar, array }
    }

    /// The type with this OID in `pg_type`; none for one whose values have no bytes here.
    /// varchar's bytes are text's.
    pub fn of(oid: u32) -> Option<Type> {
        let row = TYPES.iter().find(|row| row.1 == oid || row.2 == oid)?;
        Some(Type {
            scalar: row.0,
            array: row.2 == oid,
        })
    }

    /// The length that every value of the type has; none when they differ.
    #[inline]
    pub fn width(self) -> Option<usize> {
        self.scalar.width().filter(|_| !self.array)
    }
}

/// A type as the client declared it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Declared {
    ty: Type,
    oid: u32,
    typmod: i32,
    collation: u32,
}

/// The collations that there are: the database's, and `C`, which it is today.
const DEFAULT: u32 = 100;
const C: u32 = 950;

/// The masks of an interval's fields, as `intervaltypmodin` of PG 17 takes them: YEAR, MONTH, DAY,
/// HOUR, MINUTE and SECOND, then the ranges.
const FIELDS: [i32; 13] = [
    4, 2, 8, 1024, 2048, 4096, 6, 1032, 3080, 7176, 3072, 7168, 6144,
];
const ALL_FIELDS: i32 = 0x7FFF;
const ANY_PRECISION: i32 = 0xFFFF;

impl Declared {
    /// The type with this OID, this modifier, -1 for none, and the collation with this OID, 0 for
    /// none: PG 17's `atttypid`, `atttypmod` and `attcollation`. An array's modifier and collation
    /// are its elements'.
    ///
    /// # Errors
    /// [`CodecError::Invalid`] for a type that is not stored, and for a modifier or a collation
    /// that it does not have.
    pub fn new(oid: u32, typmod: i32, collation: u32) -> Result<Declared> {
        Self::checked(oid, typmod, collation).ok_or(CodecError::Invalid("a type that is none"))
    }

    /// What its values' bytes are.
    #[inline]
    pub fn ty(&self) -> Type {
        self.ty
    }

    /// Its OID in `pg_type`.
    pub fn oid(&self) -> u32 {
        self.oid
    }

    /// Its modifier, -1 for none.
    pub fn typmod(&self) -> i32 {
        self.typmod
    }

    /// The OID of its collation in `pg_collation`; 0 when it has none.
    pub fn collation(&self) -> u32 {
        self.collation
    }

    fn checked(oid: u32, typmod: i32, collation: u32) -> Option<Declared> {
        let ty = Type::of(oid)?;
        let collation_fits = match collation {
            0 => !collates(ty.scalar),
            DEFAULT | C => collates(ty.scalar),
            _ => false,
        };
        let limited = matches!(oid, VARCHAR | VARCHARS) || ty.scalar == Scalar::Bpchar;
        let fits = match ty.scalar {
            _ if typmod == -1 => true,
            Scalar::Text | Scalar::Bpchar => limited && (5..=10_485_764).contains(&typmod),
            Scalar::Numeric => {
                (4..).contains(&typmod) && {
                    let (precision, scale) = ((typmod - 4) >> 16, (typmod - 4) & 0xFFFF);
                    // Eleven bits: from 0 to 1,000, or from -1,000 to -1.
                    (1..=1000).contains(&precision) && matches!(scale, 0..=1000 | 1048..=2047)
                }
            }
            Scalar::Time | Scalar::Timestamp | Scalar::TimestampTz => (0..=6).contains(&typmod),
            Scalar::Interval => {
                let (fields, precision) = (typmod >> 16, typmod & 0xFFFF);
                match precision {
                    0..=6 => fields == ALL_FIELDS || FIELDS.contains(&fields),
                    ANY_PRECISION => FIELDS.contains(&fields),
                    _ => false,
                }
            }
            _ => false,
        };
        (collation_fits && fits).then_some(Declared {
            ty,
            oid,
            typmod,
            collation,
        })
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend(self.oid.to_be_bytes());
        out.extend(self.typmod.to_be_bytes());
        out.extend(self.collation.to_be_bytes());
    }

    pub(crate) fn decode(from: &mut Reader<'_>) -> Result<Declared> {
        let (oid, typmod, collation) = (from.u32()?, from.i32()?, from.u32()?);
        let declared = Self::checked(oid, typmod, collation);
        declared.ok_or(CodecError::Corrupt("a stored column's type is none"))
    }
}

fn collates(scalar: Scalar) -> bool {
    matches!(scalar, Scalar::Text | Scalar::Bpchar)
}
