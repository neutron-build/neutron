//! The bytes of a value in a row (`C-T6-rows-schema-indexes.md` 2.1), and [`Value`], which
//! borrows from them.
//!
//! Invariant owned: **a value here is one of its type.** Bytes that hold a time of 25 hours, a
//! numeric whose scale PostgreSQL has no room for, or a text that is not UTF-8 are damaged, and
//! are found when they are decoded and not when they are used.

use crate::bytes::{NullMap, Reader, length, set_null, sized, text, whole};
use crate::error::{CodecError, Result};
use crate::jsonb::Jsonb;
use crate::types::{Scalar, Type};

/// A value that is not NULL.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Value<'a> {
    /// bool.
    Bool(bool),
    /// int2.
    Int2(i16),
    /// int4.
    Int4(i32),
    /// int8.
    Int8(i64),
    /// float4, every NaN with its own bits.
    Float4(f32),
    /// float8, as float4.
    Float8(f64),
    /// numeric.
    Numeric(Numeric<'a>),
    /// text and varchar.
    Text(&'a str),
    /// bytea.
    Bytea(&'a [u8]),
    /// date: days since 2000-01-01; the least and the greatest are the infinities.
    Date(i32),
    /// time: microseconds, from 0 to those of a whole day.
    Time(i64),
    /// timestamp: microseconds since 2000-01-01; the least and the greatest are the infinities.
    Timestamp(i64),
    /// timestamptz: as timestamp, in UTC.
    TimestampTz(i64),
    /// interval.
    Interval(Interval),
    /// uuid.
    Uuid([u8; 16]),
    /// jsonb.
    Jsonb(Jsonb<'a>),
    /// An array.
    Array(Array<'a>),
}

/// A numeric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Numeric<'a> {
    /// NaN.
    NaN,
    /// Infinity.
    Infinity,
    /// -Infinity.
    NegInfinity,
    /// Any other.
    Finite(Decimal<'a>),
}

/// `± digits × 10^-scale`. Zeros in front change nothing, and the row keeps them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal<'a> {
    /// Whether it is below 0.
    pub negative: bool,
    /// The display scale, at most 16,383.
    pub scale: u16,
    /// 0 to 9 each, the first the highest. Zero may have none.
    pub digits: &'a [u8],
}

/// An interval's three fields; all least and all greatest are the infinities.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Interval {
    /// Months.
    pub months: i32,
    /// Days.
    pub days: i32,
    /// Microseconds.
    pub micros: i64,
}

/// The microseconds of a day.
pub(crate) const DAY: i64 = 86_400_000_000;
/// What a numeric of PostgreSQL has room for, before the point and behind it.
pub(crate) const MOST_BEFORE: usize = 131_072;
pub(crate) const MOST_SCALE: u16 = 16_383;

const NAN: u8 = 0;
const INFINITY: u8 = 1;
const NEG_INFINITY: u8 = 2;
pub(crate) const FINITE: u8 = 3;

const NOT_ITS_TYPE: CodecError = CodecError::Invalid("a value of another type than its column");

impl<'a> Value<'a> {
    /// The type whose value it is.
    pub fn ty(&self) -> Type {
        Type::from(match self {
            Value::Bool(_) => Scalar::Bool,
            Value::Int2(_) => Scalar::Int2,
            Value::Int4(_) => Scalar::Int4,
            Value::Int8(_) => Scalar::Int8,
            Value::Float4(_) => Scalar::Float4,
            Value::Float8(_) => Scalar::Float8,
            Value::Numeric(_) => Scalar::Numeric,
            Value::Text(_) => Scalar::Text,
            Value::Bytea(_) => Scalar::Bytea,
            Value::Date(_) => Scalar::Date,
            Value::Time(_) => Scalar::Time,
            Value::Timestamp(_) => Scalar::Timestamp,
            Value::TimestampTz(_) => Scalar::TimestampTz,
            Value::Interval(_) => Scalar::Interval,
            Value::Uuid(_) => Scalar::Uuid,
            Value::Jsonb(_) => Scalar::Jsonb,
            Value::Array(array) => return Type::array(array.scalar),
        })
    }

    /// Refuse a value that is not of `ty`, or that its type does not have.
    pub(crate) fn check(&self, ty: Type) -> Result<()> {
        match self {
            _ if self.ty() != ty => Err(NOT_ITS_TYPE),
            Value::Time(micros) if !(0..=DAY).contains(micros) => {
                Err(CodecError::Invalid("a time outside its day"))
            }
            Value::Numeric(Numeric::Finite(decimal)) if !decimal.is_one() => {
                Err(CodecError::Invalid("a numeric that PostgreSQL has not"))
            }
            _ => Ok(()),
        }
    }

    /// Add its bytes, as a value of `ty`, to `out`.
    ///
    /// # Errors
    /// [`CodecError::Invalid`] for a value that `ty` does not have.
    pub fn encode(&self, ty: impl Into<Type>, out: &mut Vec<u8>) -> Result<()> {
        self.check(ty.into())?;
        whole(out, |out| self.put(out))
    }

    fn put(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Value::Bool(value) => out.push(u8::from(*value)),
            Value::Int2(value) => out.extend(value.to_be_bytes()),
            Value::Int4(value) | Value::Date(value) => out.extend(value.to_be_bytes()),
            Value::Int8(value)
            | Value::Time(value)
            | Value::Timestamp(value)
            | Value::TimestampTz(value) => out.extend(value.to_be_bytes()),
            Value::Float4(value) => out.extend(value.to_bits().to_be_bytes()),
            Value::Float8(value) => out.extend(value.to_bits().to_be_bytes()),
            Value::Numeric(Numeric::NaN) => out.push(NAN),
            Value::Numeric(Numeric::Infinity) => out.push(INFINITY),
            Value::Numeric(Numeric::NegInfinity) => out.push(NEG_INFINITY),
            Value::Numeric(Numeric::Finite(decimal)) => {
                out.push(FINITE);
                decimal.encode(out)?;
            }
            Value::Text(value) => out.extend(value.as_bytes()),
            Value::Bytea(value) => out.extend(*value),
            Value::Interval(value) => {
                out.extend(value.months.to_be_bytes());
                out.extend(value.days.to_be_bytes());
                out.extend(value.micros.to_be_bytes());
            }
            Value::Uuid(value) => out.extend(value),
            Value::Jsonb(value) => out.extend(value.bytes()),
            Value::Array(value) => out.extend(value.bytes),
        }
        Ok(())
    }

    /// The value of `ty` that these bytes, all of them, are.
    ///
    /// # Errors
    /// [`CodecError::Corrupt`] when they are none.
    pub fn decode(ty: impl Into<Type>, bytes: &'a [u8]) -> Result<Value<'a>> {
        let ty = ty.into();
        if ty.array {
            return Array::new(ty.scalar, bytes).map(Value::Array);
        }
        let mut from = Reader(bytes);
        let value = match ty.scalar {
            Scalar::Text => return text(bytes).map(Value::Text),
            Scalar::Bytea => return Ok(Value::Bytea(bytes)),
            Scalar::Jsonb => return Jsonb::new(bytes).map(Value::Jsonb),
            Scalar::Bool => match from.u8()? {
                0 => Value::Bool(false),
                1 => Value::Bool(true),
                _ => {
                    return Err(CodecError::Corrupt(
                        "a stored bool is neither true nor false",
                    ));
                }
            },
            Scalar::Int2 => Value::Int2(from.i16()?),
            Scalar::Int4 => Value::Int4(from.i32()?),
            Scalar::Int8 => Value::Int8(from.i64()?),
            Scalar::Float4 => Value::Float4(f32::from_bits(from.u32()?)),
            Scalar::Float8 => Value::Float8(f64::from_bits(u64::from_be_bytes(from.array()?))),
            Scalar::Date => Value::Date(from.i32()?),
            Scalar::Time => match from.i64()? {
                micros @ 0..=DAY => Value::Time(micros),
                _ => return Err(CodecError::Corrupt("a stored time is outside its day")),
            },
            Scalar::Timestamp => Value::Timestamp(from.i64()?),
            Scalar::TimestampTz => Value::TimestampTz(from.i64()?),
            Scalar::Interval => Value::Interval(Interval {
                months: from.i32()?,
                days: from.i32()?,
                micros: from.i64()?,
            }),
            Scalar::Uuid => Value::Uuid(from.array()?),
            Scalar::Numeric => Value::Numeric(match from.u8()? {
                NAN => Numeric::NaN,
                INFINITY => Numeric::Infinity,
                NEG_INFINITY => Numeric::NegInfinity,
                FINITE => Numeric::Finite(Decimal::decode(&mut from)?),
                _ => return Err(CodecError::Corrupt("a stored numeric has no such form")),
            }),
        };
        from.end()?;
        Ok(value)
    }
}

impl<'a> Decimal<'a> {
    /// `digits × 10^-scale`, its digits put in `into`: the numeric that most are.
    pub fn small(digits: i64, scale: u16, into: &'a mut [u8; 19]) -> Decimal<'a> {
        let mut left = digits.unsigned_abs();
        for digit in into.iter_mut().rev() {
            // Below 10.
            *digit = (left % 10) as u8;
            left /= 10;
        }
        Decimal {
            negative: digits < 0,
            scale,
            digits: without_zeros(into),
        }
    }

    /// Its digits with their sign as one number, when that is an `i64`.
    pub fn to_small(&self) -> Option<i64> {
        let digits = without_zeros(self.digits);
        let number = digits.iter().try_fold(0_i64, |number, digit| {
            let digit = i64::from(*digit);
            let digit = if self.negative { -digit } else { digit };
            number.checked_mul(10)?.checked_add(digit)
        })?;
        Some(number)
    }

    /// Whether PostgreSQL's numeric has it.
    fn is_one(&self) -> bool {
        self.scale <= MOST_SCALE
            && self.digits.iter().all(|digit| *digit <= 9)
            && without_zeros(self.digits).len() <= MOST_BEFORE + usize::from(self.scale)
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        let count = length(self.digits.len())?;
        out.push(u8::from(self.negative));
        out.extend(u32::from(self.scale).to_be_bytes());
        out.extend(count);
        out.extend(self.digits);
        Ok(())
    }

    pub(crate) fn decode(from: &mut Reader<'a>) -> Result<Decimal<'a>> {
        let no_numeric = CodecError::Corrupt("a stored numeric is none");
        let negative = match from.u8()? {
            0 => false,
            1 => true,
            _ => return Err(no_numeric),
        };
        let scale = u16::try_from(from.u32()?).map_err(|_| no_numeric)?;
        let digits = from.sized()?;
        let decimal = Decimal {
            negative,
            scale,
            digits,
        };
        decimal.is_one().then_some(decimal).ok_or(no_numeric)
    }
}

/// The digits from the first that is not 0.
pub(crate) fn without_zeros(digits: &[u8]) -> &[u8] {
    let zeros = digits.iter().take_while(|digit| **digit == 0).count();
    digits.get(zeros..).unwrap_or_default()
}

/// The length and the lower bound of one dimension of an array.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dimension {
    /// At least 1.
    pub len: i32,
    /// The index of its first element.
    pub lower: i32,
}

/// An array: elements in row-major order, each a value or NULL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Array<'a> {
    scalar: Scalar,
    bytes: &'a [u8],
}

/// The elements of an array, one after another.
#[derive(Debug, Clone)]
pub struct Elements<'a> {
    scalar: Scalar,
    at: usize,
    count: usize,
    nulls: NullMap<'a>,
    from: Reader<'a>,
}

/// The number of elements that these dimensions have; none when no array has them.
pub(crate) fn elements_of(dimensions: impl Iterator<Item = Dimension>) -> Option<usize> {
    let (mut count, mut some) = (1_i64, 0);
    for Dimension { len, lower } in dimensions {
        some += 1;
        if some > 6 || len < 1 || i64::from(lower) + i64::from(len) - 1 > i64::from(i32::MAX) {
            return None;
        }
        count = count.checked_mul(i64::from(len))?;
    }
    if some == 0 {
        return Some(0);
    }
    usize::try_from(u32::try_from(count).ok()?).ok()
}

impl<'a> Array<'a> {
    /// The array that these bytes, all of them, are, every element looked at.
    ///
    /// # Errors
    /// [`CodecError::Corrupt`] when they are none.
    pub fn new(scalar: Scalar, bytes: &'a [u8]) -> Result<Array<'a>> {
        let array = Array { scalar, bytes };
        let mut elements = array.elements()?;
        elements.try_for_each(|element| element.map(drop))?;
        elements.from.end()?;
        Ok(array)
    }

    /// Its elements' type.
    pub fn scalar(&self) -> Scalar {
        self.scalar
    }

    /// Its dimensions; an array without elements has none.
    pub fn dimensions(&self) -> impl ExactSizeIterator<Item = Dimension> + Clone + 'a {
        let (count, rest) = self.bytes.split_first().unwrap_or((&0, &[]));
        let (words, _) = rest.as_chunks::<4>();
        let (pairs, _) = words.as_chunks::<2>();
        let used = pairs.get(..usize::from(*count)).unwrap_or(pairs);
        used.iter().map(|[len, lower]| Dimension {
            len: i32::from_be_bytes(*len),
            lower: i32::from_be_bytes(*lower),
        })
    }

    /// Its elements.
    ///
    /// # Errors
    /// None for an array that was made by [`Array::new`].
    pub fn elements(&self) -> Result<Elements<'a>> {
        let mut from = Reader(self.bytes);
        let dimensions = from.u8()?;
        from.take(usize::from(dimensions) * 8)?;
        let count = from.u32()? as usize;
        if elements_of(self.dimensions()) != Some(count) {
            return Err(CodecError::Corrupt("a stored array has another shape"));
        }
        let nulls = NullMap::read(count, &mut from)?;
        Ok(Elements {
            scalar: self.scalar,
            at: 0,
            count,
            nulls,
            from,
        })
    }
}

impl<'a> Iterator for Elements<'a> {
    type Item = Result<Option<Value<'a>>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.at == self.count {
            return None;
        }
        let null = self.nulls.is_null(self.at);
        self.at += 1;
        if null {
            return Some(Ok(None));
        }
        let element = self.from.sized();
        Some(element.and_then(|bytes| Value::decode(self.scalar, bytes).map(Some)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.count - self.at, Some(self.count - self.at))
    }
}

/// Add the bytes of an array to `out`, for [`Array::new`].
///
/// # Errors
/// [`CodecError::Invalid`] for dimensions that no array has, more or fewer elements than they
/// say, and an element of another type.
pub fn encode_array<'v>(
    scalar: Scalar,
    dimensions: &[Dimension],
    elements: impl IntoIterator<Item = Option<Value<'v>>>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let other_shape = CodecError::Invalid("an array with another shape than its elements");
    let count = elements_of(dimensions.iter().copied()).ok_or(other_shape)?;
    whole(out, |out| {
        out.push(dimensions.len() as u8); // At most 6.
        for dimension in dimensions {
            out.extend(dimension.len.to_be_bytes());
            out.extend(dimension.lower.to_be_bytes());
        }
        out.extend(length(count)?);
        let map = out.len();
        out.resize(map + count.div_ceil(8), 0);
        let mut at = 0;
        for element in elements {
            if at == count {
                return Err(other_shape);
            }
            match element {
                Some(element) => sized(out, |out| element.encode(scalar, out))?,
                None => set_null(out, map, at),
            }
            at += 1;
        }
        (at == count).then_some(()).ok_or(other_shape)
    })
}
