//! The types that a column can have, and the bytes that name them in a definition.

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
    /// text and varchar, under the collation `C`.
    Text,
    Bytea,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Interval,
    Uuid,
    Jsonb,
}

/// A column's type: a scalar, or an array of one. An array of arrays is no type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Type {
    /// The type, or that of the elements.
    pub scalar: Scalar,
    /// Whether it is the array of it.
    pub array: bool,
}

/// The tag of an array type, before its elements'.
const ARRAY: u8 = 0x11;
/// The collation `C`, behind the tag of text.
const COLLATION_C: u8 = 0x01;

/// The tag in a definition, the type's OID, and its array type's.
struct Row(Scalar, u8, u32, u32);

const TYPES: [Row; 16] = [
    Row(Scalar::Bool, 0x01, 16, 1000),
    Row(Scalar::Int2, 0x02, 21, 1005),
    Row(Scalar::Int4, 0x03, 23, 1007),
    Row(Scalar::Int8, 0x04, 20, 1016),
    Row(Scalar::Float4, 0x05, 700, 1021),
    Row(Scalar::Float8, 0x06, 701, 1022),
    Row(Scalar::Numeric, 0x07, 1700, 1231),
    Row(Scalar::Text, 0x08, 25, 1009),
    Row(Scalar::Bytea, 0x09, 17, 1001),
    Row(Scalar::Date, 0x0A, 1082, 1182),
    Row(Scalar::Time, 0x0B, 1083, 1183),
    Row(Scalar::Timestamp, 0x0C, 1114, 1115),
    Row(Scalar::TimestampTz, 0x0D, 1184, 1185),
    Row(Scalar::Interval, 0x0E, 1186, 1187),
    Row(Scalar::Uuid, 0x0F, 2950, 2951),
    Row(Scalar::Jsonb, 0x10, 3802, 3807),
];

impl From<Scalar> for Type {
    fn from(scalar: Scalar) -> Type {
        let array = false;
        Type { scalar, array }
    }
}

impl Type {
    /// The array type of these elements.
    pub const fn array(scalar: Scalar) -> Type {
        let array = true;
        Type { scalar, array }
    }

    /// The type with this OID in `pg_type`; none for one whose values have no bytes here.
    /// varchar is text: what tells them apart, and every modifier, is the catalog's to keep.
    pub fn of(oid: u32) -> Option<Type> {
        let oid = match oid {
            1043 => 25,
            1015 => 1009,
            oid => oid,
        };
        let row = TYPES.iter().find(|row| row.2 == oid || row.3 == oid)?;
        Some(Type {
            scalar: row.0,
            array: row.3 == oid,
        })
    }

    pub(crate) fn encode(self, out: &mut Vec<u8>) {
        if self.array {
            out.push(ARRAY);
        }
        out.extend(TYPES.iter().find(|row| row.0 == self.scalar).map(|r| r.1));
        if self.scalar == Scalar::Text {
            out.push(COLLATION_C);
        }
    }

    pub(crate) fn decode(from: &mut Reader<'_>) -> Result<Type> {
        let mut tag = from.u8()?;
        let array = tag == ARRAY;
        if array {
            tag = from.u8()?;
        }
        let row = TYPES.iter().find(|row| row.1 == tag);
        let scalar = row.ok_or(CodecError::Corrupt("a type tag that is none"))?.0;
        if scalar == Scalar::Text && from.u8()? != COLLATION_C {
            return Err(CodecError::Corrupt("a collation that is none"));
        }
        Ok(Type { scalar, array })
    }
}
