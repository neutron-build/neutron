//! The bytes of a value in a row (docs/C-T6-rehost.md 3.1), and [`Value`], which borrows
//! from them.
//!
//! Invariant owned: **a value here is one of its type.** Bytes that hold a time of 25 hours, a
//! numeric whose scale PostgreSQL has no room for, or a text that is not UTF-8 are damaged, and
//! are found when they are decoded and not when they are used. And it has one form there.

use crate::bytes::{NullMap, Reader, counted, set_null, text};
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
    /// char(n), with the spaces that fill it.
    Bpchar(&'a str),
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

/// A finite numeric: `± n × 10^-scale`, `n` a whole number. Zero is not below 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal<'a> {
    negative: bool,
    scale: u16,
    /// The digits of `n`, two in a byte from 0 to 99, the first not 0.
    pairs: &'a [u8],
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

const NAN: u8 = 0x80;
const INFINITY: u8 = 0x81;
const NEG_INFINITY: u8 = 0x82;
/// The first byte of a finite numeric: whether it is below 0, and its scale, or that it follows.
const BELOW_0: u8 = 0x40;
const LONG_SCALE: u8 = 0x3F;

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
            Value::Bpchar(_) => Scalar::Bpchar,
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
            _ => Ok(()),
        }
    }

    /// Add its bytes, as a value of `ty`, to `out`.
    ///
    /// # Errors
    /// [`CodecError::Invalid`] for a value that `ty` does not have.
    pub fn encode(&self, ty: impl Into<Type>, out: &mut Vec<u8>) -> Result<()> {
        self.check(ty.into())?;
        self.put(out);
        Ok(())
    }

    /// [`Value::encode`], and behind its length where the type does not say that.
    pub(crate) fn encode_among(&self, ty: Type, out: &mut Vec<u8>) -> Result<()> {
        if ty.width().is_some() {
            return self.encode(ty, out);
        }
        counted(out, |out| self.encode(ty, out))
    }

    fn put(&self, out: &mut Vec<u8>) {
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
            Value::Numeric(Numeric::Finite(decimal)) => decimal.encode(out),
            Value::Text(value) | Value::Bpchar(value) => out.extend(value.as_bytes()),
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
    }

    /// The value of `ty` that these bytes, all of them, are.
    ///
    /// # Errors
    /// [`CodecError::Corrupt`] when they are none.
    #[inline]
    pub fn decode(ty: impl Into<Type>, bytes: &'a [u8]) -> Result<Value<'a>> {
        let ty = ty.into();
        if ty.array {
            return Array::new(ty.scalar, bytes).map(Value::Array);
        }
        let mut from = Reader(bytes);
        let value = match ty.scalar {
            Scalar::Text => return text(bytes).map(Value::Text),
            Scalar::Bpchar => return text(bytes).map(Value::Bpchar),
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
            Scalar::Numeric => {
                return Ok(Value::Numeric(match bytes {
                    [NAN] => Numeric::NaN,
                    [INFINITY] => Numeric::Infinity,
                    [NEG_INFINITY] => Numeric::NegInfinity,
                    bytes => Numeric::Finite(Decimal::decode(bytes)?),
                }));
            }
        };
        from.end()?;
        Ok(value)
    }
}

const NO_NUMERIC: CodecError = CodecError::Corrupt("a stored numeric is none");

impl<'a> Decimal<'a> {
    /// `digits × 10^-scale`, put into `into`: the numeric that most are.
    ///
    /// # Errors
    /// [`CodecError::Invalid`] for a scale above 16,383.
    pub fn small(digits: i64, scale: u16, into: &'a mut [u8; 10]) -> Result<Decimal<'a>> {
        let mut left = digits.unsigned_abs();
        for pair in into.iter_mut().rev() {
            // Below 100.
            *pair = (left % 100) as u8;
            left /= 100;
        }
        let zeros = into.iter().take_while(|pair| **pair == 0).count();
        Decimal::checked(digits < 0, scale, into.get(zeros..).unwrap_or_default())
            .ok_or(NOT_A_NUMERIC)
    }

    /// `± digits × 10^-scale`, of digits from 0 to 9, the highest first, put into `into`. Zeros in
    /// front and the sign of a zero are left out.
    ///
    /// # Errors
    /// [`CodecError::Invalid`] for a digit above 9, and what PostgreSQL's numeric has no room for.
    pub fn of_digits(
        negative: bool,
        scale: u16,
        digits: &[u8],
        into: &'a mut Vec<u8>,
    ) -> Result<Decimal<'a>> {
        let zeros = digits.iter().take_while(|digit| **digit == 0).count();
        let digits = digits.get(zeros..).unwrap_or_default();
        if digits.iter().any(|digit| *digit > 9) {
            return Err(NOT_A_NUMERIC);
        }
        let (first, pairs) = digits.as_rchunks::<2>();
        into.clear();
        into.extend(first);
        into.extend(pairs.iter().map(|[high, low]| 10 * high + low));
        Decimal::checked(negative && !into.is_empty(), scale, into).ok_or(NOT_A_NUMERIC)
    }

    /// Whether it is below 0.
    pub fn negative(&self) -> bool {
        self.negative
    }

    /// The display scale, at most 16,383.
    pub fn scale(&self) -> u16 {
        self.scale
    }

    /// How many digits there are, the first not 0; zero has none.
    pub fn len(&self) -> usize {
        let short = self.pairs.first().is_some_and(|pair| *pair < 10);
        2 * self.pairs.len() - usize::from(short)
    }

    /// Whether it is zero.
    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    /// Its digits, 0 to 9 each, the first not 0.
    pub fn digits(&self) -> impl Iterator<Item = u8> + 'a {
        let pairs = self.pairs.iter().flat_map(|pair| [pair / 10, pair % 10]);
        pairs.skip(2 * self.pairs.len() - self.len())
    }

    /// Its digits with their sign as one number, when that is an `i64`.
    pub fn to_small(&self) -> Option<i64> {
        // Nine pairs always fit.
        if self.pairs.len() < 10 {
            let all = |all: i64, pair: &u8| 100 * all + i64::from(*pair);
            let all = self.pairs.iter().fold(0, all);
            return Some(if self.negative { -all } else { all });
        }
        if self.pairs.len() > 10 {
            return None;
        }
        self.pairs.iter().try_fold(0_i64, |all, pair| {
            let pair = i64::from(*pair);
            let pair = if self.negative { -pair } else { pair };
            all.checked_mul(100)?.checked_add(pair)
        })
    }

    /// The numeric of these parts, when there is one and this is its form.
    fn checked(negative: bool, scale: u16, pairs: &'a [u8]) -> Option<Decimal<'a>> {
        let decimal = Decimal {
            negative,
            scale,
            pairs,
        };
        let one_form = match pairs.first() {
            None => !negative,
            Some(first) => *first != 0,
        };
        let fits = scale <= MOST_SCALE && decimal.len() <= MOST_BEFORE + usize::from(scale);
        (one_form && fits && pairs.iter().all(|pair| *pair < 100)).then_some(decimal)
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        let sign = if self.negative { BELOW_0 } else { 0 };
        match u8::try_from(self.scale) {
            Ok(scale) if scale < LONG_SCALE => out.push(sign | scale),
            _ => {
                out.push(sign | LONG_SCALE);
                out.extend(self.scale.to_be_bytes());
            }
        }
        out.extend(self.pairs);
    }

    pub(crate) fn decode(bytes: &'a [u8]) -> Result<Decimal<'a>> {
        let mut from = Reader(bytes);
        let head = from.u8()?;
        if head & !(BELOW_0 | LONG_SCALE) != 0 {
            return Err(NO_NUMERIC);
        }
        let scale = match head & LONG_SCALE {
            LONG_SCALE => match from.u16()? {
                0..0x3F => return Err(NO_NUMERIC),
                scale => scale,
            },
            scale => u16::from(scale),
        };
        Decimal::checked(head & BELOW_0 != 0, scale, from.0).ok_or(NO_NUMERIC)
    }
}

const NOT_A_NUMERIC: CodecError = CodecError::Invalid("a numeric that PostgreSQL has not");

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
    nulls: Option<NullMap<'a>>,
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

/// The first byte of an array: how many dimensions, whether an element is NULL, and whether a
/// lower bound is not 1. Only then are there a null map, and lower bounds.
const DIMENSIONS: u8 = 7;
const NULLS: u8 = 1 << 3;
const LOWERS: u8 = 1 << 4;

const NO_ARRAY: CodecError = CodecError::Corrupt("a stored array has another shape");

impl<'a> Array<'a> {
    /// The array that these bytes, all of them, are, every element looked at.
    ///
    /// # Errors
    /// [`CodecError::Corrupt`] when they are none.
    pub fn new(scalar: Scalar, bytes: &'a [u8]) -> Result<Array<'a>> {
        let array = Array { scalar, bytes };
        let mut elements = array.elements()?;
        let mut nulls = false;
        for element in elements.by_ref() {
            nulls |= element?.is_none();
        }
        elements.from.end()?;
        let lowers = array.dimensions().any(|dimension| dimension.lower != 1);
        // Neither the map nor the bounds without need.
        if (array.head() & NULLS != 0) != nulls || (array.head() & LOWERS != 0) != lowers {
            return Err(NO_ARRAY);
        }
        Ok(array)
    }

    fn head(&self) -> u8 {
        self.bytes.first().copied().unwrap_or(0)
    }

    /// Its elements' type.
    pub fn scalar(&self) -> Scalar {
        self.scalar
    }

    /// Its dimensions; an array without elements has none.
    pub fn dimensions(&self) -> impl ExactSizeIterator<Item = Dimension> + Clone + 'a {
        let (head, rest) = self.bytes.split_first().unwrap_or((&0, &[]));
        let (words, _) = rest.as_chunks::<4>();
        let count = usize::from(head & DIMENSIONS);
        let (lens, rest) = words.split_at_checked(count).unwrap_or((&[], &[]));
        let lowers = if head & LOWERS != 0 { rest } else { &[] };
        lens.iter().enumerate().map(|(at, len)| Dimension {
            len: i32::from_be_bytes(*len),
            lower: lowers.get(at).map_or(1, |lower| i32::from_be_bytes(*lower)),
        })
    }

    /// Its elements.
    ///
    /// # Errors
    /// None for an array that was made by [`Array::new`].
    pub fn elements(&self) -> Result<Elements<'a>> {
        let mut from = Reader(self.bytes);
        let head = from.u8()?;
        let words = if head & LOWERS != 0 { 8 } else { 4 };
        from.take(usize::from(head & DIMENSIONS) * words)?;
        if head & !(DIMENSIONS | NULLS | LOWERS) != 0 {
            return Err(NO_ARRAY);
        }
        let count = elements_of(self.dimensions()).ok_or(NO_ARRAY)?;
        let nulls = if head & NULLS != 0 {
            Some(NullMap::read(count, &mut from)?)
        } else {
            None
        };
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
        let null = self.nulls.is_some_and(|nulls| nulls.is_null(self.at));
        self.at += 1;
        if null {
            return Some(Ok(None));
        }
        let element = match self.scalar.width() {
            Some(width) => self.from.take(width),
            None => self.from.counted(),
        };
        Some(element.and_then(|bytes| Value::decode(self.scalar, bytes).map(Some)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.count - self.at, Some(self.count - self.at))
    }
}

/// Write what an array begins with; the null map comes behind it.
pub(crate) fn array_head(
    dimensions: impl ExactSizeIterator<Item = Dimension> + Clone,
    nulls: bool,
    out: &mut Vec<u8>,
) {
    let lowers = dimensions.clone().any(|dimension| dimension.lower != 1);
    let flag = |is: bool, flag: u8| if is { flag } else { 0 };
    // At most 6 dimensions.
    out.push(dimensions.len() as u8 | flag(nulls, NULLS) | flag(lowers, LOWERS));
    out.extend(dimensions.clone().flat_map(|one| one.len.to_be_bytes()));
    if lowers {
        out.extend(dimensions.flat_map(|one| one.lower.to_be_bytes()));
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
    let (mut nulls, mut bytes) = (None, Vec::new());
    let mut at = 0;
    for element in elements {
        if at == count {
            return Err(other_shape);
        }
        match element {
            Some(element) => element.encode_among(scalar.into(), &mut bytes)?,
            None => {
                let nulls = nulls.get_or_insert_with(|| vec![0; count.div_ceil(8)]);
                set_null(nulls, 0, at);
            }
        }
        at += 1;
    }
    if at != count {
        return Err(other_shape);
    }
    array_head(dimensions.iter().copied(), nulls.is_some(), out);
    out.extend(nulls.unwrap_or_default());
    out.extend(bytes);
    Ok(())
}
