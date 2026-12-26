//! Rows by their keys: which of two comes first, whether they are one, and a hash of each. Sort,
//! merge join, hash join, GROUP BY, DISTINCT and the set operations all ask here.
//!
//! Invariants owned:
//! - **K1, one order**: two values of a type stand as the type's default btree class of PG 17
//!   has them, text under the collation `C`; the rules are written in v2's C-Q3s. The key
//!   codec of the store orders its bytes by the same rules, so that a sort and an index agree.
//! - **K2, one equality**: two values are the same when neither comes first: `1.0` and `1.00`,
//!   `-0` and `0`, a NaN and any other, `1 mon` and `30 days`. What is the same has one hash.
//!   Their texts may differ, so who groups shows the first one that came.
//! - **K3, NULL**: for order and for groups NULL is a value, the same as another NULL. For `=`
//!   it is none: a join asks [`Keys::has_null`] and leaves such a row without a partner.
//! - **K4** — nothing here raises, allocates or recurses. An error is a plan that is broken, as
//!   one that asks for a row outside its vector: such a row is no NULL, and is like no other.
//!
//! The hash is no hash of PG 17's, and stands in no file: it may change from one release to the
//! next.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::sync::Arc;

use crate::error::ExecError;
use crate::memory::{Account, List};
use crate::types::Type;
use crate::vector::{ArrayCell, Data, Interval, Kind, Num, Span, Vector};

/// Where a key puts its values: `ASC` or `DESC`, and the NULLs before or behind them all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Direction {
    /// `DESC`.
    pub descending: bool,
    /// `NULLS FIRST`, whatever `descending` says.
    pub nulls_first: bool,
}

impl Direction {
    /// `ASC`, whose NULLs are last.
    pub const ASC: Direction = Direction {
        descending: false,
        nulls_first: false,
    };
    /// `DESC`, whose NULLs are first.
    pub const DESC: Direction = Direction {
        descending: true,
        nulls_first: true,
    };
}

/// The columns that rows have their keys in: the `n`-th key is the column `at[n]`. The two
/// sides of a join have theirs in different places.
#[derive(Debug)]
pub struct Side<'a, V> {
    /// A batch's columns, or those of a [`crate::rows::RowStore`].
    pub columns: &'a [V],
    /// Which of them the keys are.
    pub at: &'a [usize],
}

impl<V> Clone for Side<'_, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<V> Copy for Side<'_, V> {}

impl<'a, V: Borrow<Vector>> Side<'a, V> {
    fn column(self, key: usize) -> Result<&'a Vector, ExecError> {
        let column = self.at.get(key).and_then(|at| self.columns.get(*at));
        column
            .map(Borrow::borrow)
            .ok_or(ExecError::Internal("a key without its column"))
    }
}

/// The keys of a sort, a join or a grouping: a type and a direction for each. A join and a
/// grouping, which have no direction, say `ASC`.
#[derive(Debug)]
pub struct Keys {
    keys: List<(Kind, Direction)>,
}

impl Keys {
    /// Keys of these types. 0A000 for one that has no order here yet: jsonb.
    pub fn new<I>(keys: I, account: &Arc<dyn Account>) -> Result<Keys, ExecError>
    where
        I: IntoIterator<Item = (Type, Direction)>,
    {
        let mut list = List::new(account);
        for (ty, direction) in keys {
            // The kind of an array is its elements': the vector says that it is one.
            let scalar = ty.element().unwrap_or(ty);
            let kind = Kind::of(scalar.oid).filter(|_| scalar.oid != JSONB);
            let kind = kind.ok_or_else(|| {
                ExecError::NotSupported(format!("the order of the type with OID {}", ty.oid))
            })?;
            list.push((kind, direction))?;
        }
        Ok(Keys { keys: list })
    }

    /// Which of two rows comes first.
    pub fn compare<V, W>(
        &self,
        (a, row_a): (Side<'_, V>, usize),
        (b, row_b): (Side<'_, W>, usize),
    ) -> Result<Ordering, ExecError>
    where
        V: Borrow<Vector>,
        W: Borrow<Vector>,
    {
        for (key, (kind, direction)) in self.keys.iter().enumerate() {
            let (a, b) = (a.column(key)?, b.column(key)?);
            let order = match (is_null(a, row_a)?, is_null(b, row_b)?) {
                (true, true) => Ordering::Equal,
                (false, false) => {
                    let order = values(*kind, (a, row_a), (b, row_b))?;
                    if direction.descending {
                        order.reverse()
                    } else {
                        order
                    }
                }
                (null, _) if null == direction.nulls_first => Ordering::Less,
                _ => Ordering::Greater,
            };
            if order.is_ne() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }

    /// Whether two rows are one to a grouping: K2, and K3 for NULL.
    pub fn same<V, W>(
        &self,
        a: (Side<'_, V>, usize),
        b: (Side<'_, W>, usize),
    ) -> Result<bool, ExecError>
    where
        V: Borrow<Vector>,
        W: Borrow<Vector>,
    {
        Ok(self.compare(a, b)?.is_eq())
    }

    /// Whether a key of the row is NULL: `=` holds for it and no other row.
    pub fn has_null<V>(&self, side: Side<'_, V>, row: usize) -> Result<bool, ExecError>
    where
        V: Borrow<Vector>,
    {
        for key in 0..self.keys.len() {
            if is_null(side.column(key)?, row)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The hash of each of these rows, in `into` after what that held is dropped.
    pub fn hash<V, R>(
        &self,
        side: Side<'_, V>,
        rows: R,
        into: &mut List<u64>,
    ) -> Result<(), ExecError>
    where
        V: Borrow<Vector>,
        R: ExactSizeIterator<Item = usize> + Clone,
    {
        into.truncate(0);
        into.extend(rows.clone().map(|_| SEED))?;
        for (key, (kind, _)) in self.keys.iter().enumerate() {
            let column = side.column(key)?;
            for (hash, row) in into.iter_mut().zip(rows.clone()) {
                *hash = if is_null(column, row)? {
                    mix(*hash, NULL)
                } else {
                    hashed(*kind, column, row, *hash)?
                };
            }
        }
        Ok(())
    }
}

const JSONB: u32 = 3802;

#[cold]
fn no_value() -> ExecError {
    ExecError::Internal("a key of another type, or outside its vector")
}

/// [`Vector::is_null`] of a row that is there: that says NULL of one that is not.
#[inline]
fn is_null(vector: &Vector, row: usize) -> Result<bool, ExecError> {
    if row * vector.stride() >= vector.len() {
        return Err(no_value());
    }
    Ok(vector.is_null(row))
}

/// The cell of a row.
#[inline]
fn cell<T: Copy>(cells: &[T], vector: &Vector, row: usize) -> Result<T, ExecError> {
    let cell = cells.get(row * vector.stride());
    cell.copied().ok_or_else(no_value)
}

/// The order of two values that are not NULL, each of this kind or an array of it.
fn values(
    kind: Kind,
    (a, row_a): (&Vector, usize),
    (b, row_b): (&Vector, usize),
) -> Result<Ordering, ExecError> {
    if let (Data::Array(x, of_x), Data::Array(y, of_y)) = (a.data(), b.data()) {
        let (x, y) = (cell(x, a, row_a)?, cell(y, b, row_b)?);
        let shapes = (a.bytes(x.shape)?, b.bytes(y.shape)?);
        return arrays(kind, (of_x, x, shapes.0), (of_y, y, shapes.1));
    }
    scalars(kind, (a, row_a), (b, row_b))
}

fn scalars(
    kind: Kind,
    (a, row_a): (&Vector, usize),
    (b, row_b): (&Vector, usize),
) -> Result<Ordering, ExecError> {
    /// The two cells, when both vectors are of this form.
    macro_rules! cells {
        ($form:ident) => {
            match (a.data(), b.data()) {
                (Data::$form(x), Data::$form(y)) => (cell(x, a, row_a)?, cell(y, b, row_b)?),
                _ => return Err(no_value()),
            }
        };
    }
    /// The order of `x` and `y`, for `$do` of each.
    macro_rules! by {
        ($form:ident, $do:expr) => {{
            let (x, y) = cells!($form);
            $do(x).cmp(&$do(y))
        }};
    }
    Ok(match kind {
        Kind::Bool => by!(Bool, |x| x),
        Kind::Int2 => by!(Int2, |x| x),
        Kind::Int4 => by!(Int4, |x| x),
        Kind::Int8 => by!(Int8, |x| x),
        Kind::Uuid => by!(Uuid, |x| x),
        Kind::Interval => by!(Interval, micros),
        Kind::Float4 => {
            let (x, y) = cells!(Float4);
            floats(f64::from(x), f64::from(y))
        }
        Kind::Float8 => {
            let (x, y) = cells!(Float8);
            floats(x, y)
        }
        Kind::Bytes => {
            let (x, y) = cells!(Bytes);
            a.bytes(x)?.cmp(b.bytes(y)?)
        }
        Kind::Numeric => {
            let (x, y) = cells!(Numeric);
            numerics((x, a), (y, b))?
        }
    })
}

/// NaN is the same as NaN and above all else, and `-0` is `0`.
fn floats(x: f64, y: f64) -> Ordering {
    x.partial_cmp(&y)
        .unwrap_or_else(|| x.is_nan().cmp(&y.is_nan()))
}

/// How long an interval is, a month being 30 days and a day 24 hours. Of the two that have no
/// end PG 17 makes the least and the greatest fields there are, so they need no rule.
fn micros(interval: Interval) -> i128 {
    let days = i64::from(interval.months) * 30 + i64::from(interval.days);
    i128::from(days) * 86_400_000_000 + i128::from(interval.micros)
}

/// Element by element, NULL above all else whatever the key's direction; then the number of
/// elements, of dimensions, each length and each lower bound.
fn arrays(
    kind: Kind,
    (of_x, x, shape_x): (&Vector, ArrayCell, &[u8]),
    (of_y, y, shape_y): (&Vector, ArrayCell, &[u8]),
) -> Result<Ordering, ExecError> {
    for at in 0..x.elements.len.min(y.elements.len) as usize {
        let a = (of_x, x.elements.start as usize + at);
        let b = (of_y, y.elements.start as usize + at);
        let order = match (is_null(a.0, a.1)?, is_null(b.0, b.1)?) {
            (false, false) => scalars(kind, a, b)?,
            (x, y) => x.cmp(&y),
        };
        if order.is_ne() {
            return Ok(order);
        }
    }
    let (len_x, len_y) = (x.elements.len, y.elements.len);
    let field = |field: fn((i32, i32)) -> i32| {
        let x = dimensions(shape_x, len_x).map(field);
        x.cmp(dimensions(shape_y, len_y).map(field))
    };
    Ok(len_x
        .cmp(&len_y)
        .then_with(|| {
            let count = |shape, len| dimensions(shape, len).count();
            count(shape_x, len_x).cmp(&count(shape_y, len_y))
        })
        .then_with(|| field(|(len, _)| len))
        .then_with(|| field(|(_, lower)| lower)))
}

/// The length and the lower bound of each dimension ([`ArrayCell::shape`]).
fn dimensions(shape: &[u8], elements: u32) -> impl Iterator<Item = (i32, i32)> + '_ {
    // Without a shape an array has one dimension from 1, or no element and no dimension.
    let one = (shape.is_empty() && elements > 0)
        .then(|| (i32::try_from(elements).unwrap_or(i32::MAX), 1));
    let (words, _) = shape.as_chunks::<4>();
    let (pairs, _) = words.as_chunks::<2>();
    let pairs = pairs.iter();
    one.into_iter()
        .chain(pairs.map(|[len, lower]| (i32::from_le_bytes(*len), i32::from_le_bytes(*lower))))
}

/// A finite numeric as `0.d1 d2 … dn × 10^exponent`, with neither the first nor the last digit
/// 0: one form for each value, whatever its display scale. Zero has no digit.
struct Digits<'a> {
    negative: bool,
    exponent: i64,
    digits: &'a [u8],
}

impl<'a> Digits<'a> {
    fn new(negative: bool, scale: i64, digits: &'a [u8]) -> Digits<'a> {
        let zeros = digits.iter().take_while(|digit| **digit == 0).count();
        let digits = &digits[zeros..];
        let exponent = i64::try_from(digits.len()).unwrap_or(i64::MAX) - scale;
        let end = digits.iter().rposition(|digit| *digit != 0);
        let digits = &digits[..end.map_or(0, |last| last + 1)];
        Digits {
            negative: negative && !digits.is_empty(),
            exponent: if digits.is_empty() { 0 } else { exponent },
            digits,
        }
    }

    /// Of an `i64`'s digits, which are put in `into`.
    fn small(digits: i64, scale: u16, into: &'a mut [u8; 19]) -> Digits<'a> {
        let mut left = digits.unsigned_abs();
        for digit in into.iter_mut().rev() {
            // Below 10.
            *digit = (left % 10) as u8;
            left /= 10;
        }
        Digits::new(digits < 0, i64::from(scale), into)
    }

    /// Of a [`Num::Big`]'s bytes: whether it is negative (1), its scale and the count of its
    /// digits (4 each, the first byte the highest), and a byte for each digit, as the row
    /// format has them.
    fn big(bytes: &'a [u8]) -> Result<Digits<'a>, ExecError> {
        let parts = bytes.split_first_chunk::<9>();
        let Some(([negative, a, b, c, d, count @ ..], digits)) = parts else {
            return Err(no_value());
        };
        if u32::from_be_bytes(*count) as usize != digits.len() {
            return Err(no_value());
        }
        let scale = i32::from_be_bytes([*a, *b, *c, *d]);
        Ok(Digits::new(*negative != 0, i64::from(scale), digits))
    }

    fn cmp(&self, other: &Digits<'_>) -> Ordering {
        let sign = |of: &Digits<'_>| match (of.negative, of.digits.is_empty()) {
            (true, _) => -1,
            (false, empty) => i32::from(!empty),
        };
        let size = || {
            let exponents = self.exponent.cmp(&other.exponent);
            exponents.then_with(|| self.digits.cmp(other.digits))
        };
        sign(self).cmp(&sign(other)).then_with(|| {
            if self.negative {
                size().reverse()
            } else {
                size()
            }
        })
    }
}

/// `-Infinity`, the finite ones, `Infinity`, NaN.
fn rank(num: Num) -> u64 {
    match num {
        Num::NegInfinity => 0,
        Num::Small { .. } | Num::Big(_) => 1,
        Num::Infinity => 2,
        Num::NaN => 3,
    }
}

/// `$do` with the [`Digits`] of a finite numeric of a vector.
macro_rules! digits {
    ($num:expr, $vector:expr, $digits:ident => $do:expr) => {{
        let mut small = [0; 19];
        let $digits = match $num {
            Num::Small { digits, scale } => Digits::small(digits, scale, &mut small),
            Num::Big(span) => Digits::big($vector.bytes(span)?)?,
            _ => return Err(no_value()),
        };
        $do
    }};
}

/// The order of two numerics.
pub(crate) fn numerics(
    (x, a): (Num, &Vector),
    (y, b): (Num, &Vector),
) -> Result<Ordering, ExecError> {
    if let (
        Num::Small { digits: x, scale },
        Num::Small {
            digits: y,
            scale: other,
        },
    ) = (x, y)
        && scale == other
    {
        return Ok(x.cmp(&y));
    }
    let ranks = rank(x).cmp(&rank(y));
    if ranks.is_ne() || rank(x) != 1 {
        return Ok(ranks);
    }
    Ok(digits!(x, a, x => digits!(y, b, y => x.cmp(&y))))
}

const SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const NULL: u64 = 0xd6e8_feb8_6659_fd93;

/// One word more in a hash: the two halves of a product, folded.
#[inline]
fn mix(hash: u64, word: u64) -> u64 {
    let product = u128::from(hash ^ word ^ 0xa076_1d64_78bd_642f) * 0xe703_7ed1_a0b4_28db;
    // The halves, on purpose.
    (product as u64) ^ ((product >> 64) as u64)
}

/// The length goes in first: what is behind the last whole word is filled up with zeros.
fn mix_bytes(hash: u64, bytes: &[u8]) -> u64 {
    let (words, rest) = bytes.as_chunks::<8>();
    let hash = words
        .iter()
        .fold(mix(hash, bytes.len() as u64), |hash, word| {
            mix(hash, u64::from_le_bytes(*word))
        });
    if rest.is_empty() {
        return hash;
    }
    let mut last = [0; 8];
    last[..rest.len()].copy_from_slice(rest);
    mix(hash, u64::from_le_bytes(last))
}

/// The hash so far with a value that is not NULL.
fn hashed(kind: Kind, vector: &Vector, row: usize, hash: u64) -> Result<u64, ExecError> {
    let Data::Array(cells, elements) = vector.data() else {
        return hashed_scalar(kind, vector, row, hash);
    };
    // Arrays of other dimensions have the same hash: they are few.
    let Span { start, len } = cell(cells, vector, row)?.elements;
    (0..len as usize).try_fold(mix(hash, u64::from(len)), |hash, at| {
        let row = start as usize + at;
        if is_null(elements, row)? {
            return Ok(mix(hash, NULL));
        }
        hashed_scalar(kind, elements, row, hash)
    })
}

fn hashed_scalar(kind: Kind, vector: &Vector, row: usize, hash: u64) -> Result<u64, ExecError> {
    macro_rules! value {
        ($form:ident) => {
            match vector.data() {
                Data::$form(cells) => cell(cells, vector, row)?,
                _ => return Err(no_value()),
            }
        };
    }
    let float = |value: f64| {
        // K2: one for all NaNs, and one for both zeros.
        let value = if value.is_nan() {
            f64::NAN
        } else {
            value + 0.0
        };
        value.to_bits()
    };
    Ok(match kind {
        Kind::Bool => mix(hash, u64::from(value!(Bool))),
        Kind::Int2 => mix(hash, i64::from(value!(Int2)).cast_unsigned()),
        Kind::Int4 => mix(hash, i64::from(value!(Int4)).cast_unsigned()),
        Kind::Int8 => mix(hash, value!(Int8).cast_unsigned()),
        Kind::Float4 => mix(hash, float(f64::from(value!(Float4)))),
        Kind::Float8 => mix(hash, float(value!(Float8))),
        Kind::Uuid => mix_bytes(hash, &value!(Uuid)),
        Kind::Interval => mix_bytes(hash, &micros(value!(Interval)).to_le_bytes()),
        Kind::Bytes => mix_bytes(hash, vector.bytes(value!(Bytes))?),
        Kind::Numeric => {
            let num = value!(Numeric);
            if rank(num) != 1 {
                return Ok(mix(hash, rank(num)));
            }
            digits!(num, vector, digits => {
                let exponent = digits.exponent.cast_unsigned();
                let hash = mix(mix(hash, u64::from(digits.negative)), exponent);
                mix_bytes(hash, digits.digits)
            })
        }
    })
}
