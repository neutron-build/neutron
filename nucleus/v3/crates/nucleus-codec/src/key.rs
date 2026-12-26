//! The bytes of keys (`C-Q3s-types-ordering.md` 2 to 7): a table's primary key and an index's
//! columns.
//!
//! Invariants owned:
//! - **O1, order**: the bytes of two keys compare as the keys do. The rules are those of
//!   `nucleus_exec::keys` K1 and K2, and for jsonb, which has no order there yet, PostgreSQL's.
//! - **O2, one form**: what is the same to K2 has the same bytes. So a key does not give back
//!   what a row has: the scale of `1.50`, the sign of `-0`, the days of `1 mon`.
//! - **O3, no key begins another**: the columns of a key follow one another, and a row's key
//!   an index's, without a mark between them. DESC inverts every byte of a value.
//!
//! No key begins with a byte above 2, so a relation's chunks can lie behind its rows
//! (docs/C-T6-rehost.md 2.1).

use crate::bytes::{Reader, length, set_null, sized, text, whole};
use crate::error::{CodecError, Result};
use crate::jsonb::{self, Jsonb, Node, Walk};
use crate::types::{Scalar, Type};
use crate::value::{
    Array, DAY, Decimal, Dimension, FINITE, Interval, MOST_BEFORE, MOST_SCALE, Numeric, Value,
    elements_of, without_zeros,
};

/// One column of a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyColumn {
    /// Its type.
    pub ty: Type,
    /// `DESC`.
    pub descending: bool,
    /// `NULLS FIRST`, whatever `descending` says.
    pub nulls_first: bool,
}

const NULL_FIRST: u8 = 0;
const PRESENT: u8 = 1;
const NULL_LAST: u8 = 2;

const NEG_INFINITY: u8 = 1;
const NEGATIVE: u8 = 2;
const ZERO: u8 = 3;
const POSITIVE: u8 = 4;
const INFINITY: u8 = 5;
const NAN: u8 = 6;

const END: u8 = 0;
const ELEMENT: u8 = 1;
const NULL_ELEMENT: u8 = 2;

const EMPTY_ARRAY: u8 = 1;
const ONE_SCALAR: u8 = 2;
const CONTAINER: u8 = 3;

const SIGN: u8 = 0x80;

const NO_KEY: CodecError = CodecError::Corrupt("a stored key is none");

impl KeyColumn {
    /// `ASC NULLS LAST`, a primary key's.
    pub fn ascending(ty: impl Into<Type>) -> KeyColumn {
        KeyColumn {
            ty: ty.into(),
            descending: false,
            nulls_first: false,
        }
    }

    /// Add the bytes of this column's value, or of NULL, to a key.
    ///
    /// # Errors
    /// [`CodecError::Invalid`] for a value that the column's type does not have.
    pub fn encode(&self, value: Option<&Value<'_>>, out: &mut Vec<u8>) -> Result<()> {
        let Some(value) = value else {
            out.push(if self.nulls_first {
                NULL_FIRST
            } else {
                NULL_LAST
            });
            return Ok(());
        };
        value.check(self.ty)?;
        whole(out, |out| {
            out.push(PRESENT);
            let start = out.len();
            put(value, out)?;
            if self.descending {
                out.iter_mut().skip(start).for_each(|byte| *byte = !*byte);
            }
            Ok(())
        })
    }
}

/// The key of a row in a table without a primary key, whose `rowid` is
/// [`crate::unique_id`]'s.
pub fn rowid_key(rowid: &[u8; 20], out: &mut Vec<u8>) {
    out.push(PRESENT);
    escaped(rowid, out);
}

/// The bytes of a number with its sign the other way round, so that they compare as it does.
macro_rules! flipped {
    ($value:expr, $out:expr) => {{
        let mut bytes = $value.to_be_bytes();
        bytes[0] ^= SIGN;
        $out.extend(bytes);
    }};
}

/// The bits of a float: every NaN one, both zeros one, and below 0 all of them inverted.
macro_rules! float {
    ($value:expr, $nan:expr, $out:expr) => {{
        let value = if $value.is_nan() { $nan } else { $value + 0.0 };
        let mut bytes = value.to_bits().to_be_bytes();
        if bytes[0] & SIGN == 0 {
            bytes[0] ^= SIGN;
        } else {
            bytes.iter_mut().for_each(|byte| *byte = !*byte);
        }
        $out.extend(bytes);
    }};
}

const NAN4: f32 = f32::from_bits(0x7FC0_0000);
const NAN8: f64 = f64::from_bits(0x7FF8_0000_0000_0000);

/// The value's bytes for ASC.
fn put(value: &Value<'_>, out: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Bool(value) => out.push(u8::from(*value)),
        Value::Int2(value) => flipped!(value, out),
        Value::Int4(value) | Value::Date(value) => flipped!(value, out),
        Value::Int8(value)
        | Value::Time(value)
        | Value::Timestamp(value)
        | Value::TimestampTz(value) => flipped!(value, out),
        Value::Float4(value) => float!(*value, NAN4, out),
        Value::Float8(value) => float!(*value, NAN8, out),
        Value::Numeric(Numeric::NegInfinity) => out.push(NEG_INFINITY),
        Value::Numeric(Numeric::Infinity) => out.push(INFINITY),
        Value::Numeric(Numeric::NaN) => out.push(NAN),
        Value::Numeric(Numeric::Finite(decimal)) => number(decimal, out),
        Value::Text(value) => escaped(value.as_bytes(), out),
        Value::Bytea(value) => escaped(value, out),
        Value::Interval(value) => flipped!(span(value), out),
        Value::Uuid(value) => out.extend(value),
        Value::Jsonb(value) => json(value, out)?,
        Value::Array(value) => array(value, out)?,
    }
    Ok(())
}

/// A zero byte is followed by 0xFF and the end is 0x00 0x01, so that what is shorter is first.
fn escaped(bytes: &[u8], out: &mut Vec<u8>) {
    for (at, part) in bytes.split(|byte| *byte == 0).enumerate() {
        if at > 0 {
            out.extend([0x00, 0xFF]);
        }
        out.extend(part);
    }
    out.extend([0x00, 0x01]);
}

/// How long an interval is, a month being 30 days and a day 24 hours.
fn span(interval: &Interval) -> i128 {
    let days = i128::from(interval.months) * 30 + i128::from(interval.days);
    days * i128::from(DAY) + i128::from(interval.micros)
}

/// `0.d1 d2 … dn × 10^exponent`, neither the first nor the last digit 0: the exponent, then two
/// digits in a byte from 1 to 100, then 0. Below 0 all of it is inverted.
fn number(decimal: &Decimal<'_>, out: &mut Vec<u8>) {
    let digits = without_zeros(decimal.digits);
    let end = digits.iter().rposition(|digit| *digit != 0);
    let Some(end) = end else {
        return out.push(ZERO);
    };
    // Both are below 2^18: `Value::check`.
    let exponent = digits.len() as i32 - i32::from(decimal.scale);
    out.push(if decimal.negative { NEGATIVE } else { POSITIVE });
    let start = out.len();
    flipped!(exponent, out);
    for pair in digits.get(..=end).unwrap_or_default().chunks(2) {
        let (high, low) = match pair {
            [high, low] => (*high, *low),
            pair => (pair.first().copied().unwrap_or(0), 0),
        };
        out.push(10 * high + low + 1);
    }
    out.push(0);
    if decimal.negative {
        out.iter_mut().skip(start).for_each(|byte| *byte = !*byte);
    }
}

/// The elements, then what PostgreSQL compares when they are the same: the number of
/// dimensions, each length, each lower bound.
fn array(array: &Array<'_>, out: &mut Vec<u8>) -> Result<()> {
    for element in array.elements()? {
        match element? {
            Some(element) => {
                out.push(ELEMENT);
                put(&element, out)?;
            }
            None => out.push(NULL_ELEMENT),
        }
    }
    out.push(END);
    let dimensions = array.dimensions();
    out.push(dimensions.len() as u8); // At most 6.
    dimensions.clone().for_each(|d| flipped!(d.len, out));
    dimensions.for_each(|d| flipped!(d.lower, out));
    Ok(())
}

/// A node, and how many nodes it is with those in it.
struct Tree<'a> {
    key: Option<&'a str>,
    node: Node<'a>,
    size: usize,
}

/// PostgreSQL's order of jsonb, two of whose rules want a look at the whole: an empty array is
/// less than any scalar when it is outermost, and an object's keys are compared as sorted by
/// length first, each with the last value it was given.
fn json(value: &Jsonb<'_>, out: &mut Vec<u8>) -> Result<()> {
    let mut trees: Vec<Tree<'_>> = Vec::new();
    let mut open: Vec<usize> = Vec::new();
    let mut walk = Walk::new(value.bytes());
    while let Some(place) = walk.next()? {
        close(&mut trees, &mut open, place.depth);
        open.push(trees.len());
        trees.push(Tree {
            key: place.key,
            node: place.node,
            size: 1,
        });
    }
    close(&mut trees, &mut open, 0);
    out.push(match trees.first().map(|tree| tree.node) {
        Some(Node::Array(0)) => EMPTY_ARRAY,
        Some(Node::Array(_) | Node::Object(_)) => CONTAINER,
        _ => ONE_SCALAR,
    });
    node(&trees, out)
}

/// Every tree but the outermost `depth` that are open has all of its nodes.
fn close(trees: &mut [Tree<'_>], open: &mut Vec<usize>, depth: usize) {
    let nodes = trees.len();
    for at in open.drain(depth..) {
        if let Some(tree) = trees.get_mut(at) {
            tree.size = nodes - at;
        }
    }
}

/// The trees that lie side by side in `within`.
fn beside<'t, 'a>(mut within: &'t [Tree<'a>]) -> impl Iterator<Item = &'t [Tree<'a>]> {
    std::iter::from_fn(move || {
        let (tree, rest) = within.split_at_checked(within.first()?.size)?;
        within = rest;
        Some(tree)
    })
}

/// What is still to be written of a jsonb's key: a pair's key, and a node with what is in it.
type Part<'t, 'a> = (Option<&'a str>, &'t [Tree<'a>]);

/// The first of `trees` with what is in it. What is to come waits in a list, not on the stack: a
/// jsonb may be 1,000 deep, and a browser gives 1 MiB.
fn node(trees: &[Tree<'_>], out: &mut Vec<u8>) -> Result<()> {
    let mut parts: Vec<Part<'_, '_>> = vec![(None, trees)];
    while let Some((key, trees)) = parts.pop() {
        if let Some(key) = key {
            escaped(key.as_bytes(), out);
        }
        let Some((first, within)) = trees.split_first() else {
            continue;
        };
        let begin = parts.len();
        match first.node {
            Node::Null => out.push(1),
            Node::String(value) => {
                out.push(2);
                escaped(value.as_bytes(), out);
            }
            Node::Number(value) => {
                out.push(3);
                number(&value, out);
            }
            Node::Bool(value) => out.extend([4, u8::from(value)]),
            Node::Array(count) => {
                out.push(5);
                out.extend(count.to_be_bytes());
                parts.extend(beside(within).map(|tree| (None, tree)));
            }
            Node::Object(_) => {
                let mut pairs: Vec<Part<'_, '_>> = beside(within)
                    .map(|tree| (tree.first().and_then(|tree| tree.key), tree))
                    .collect();
                // The last of those with one key: a sort leaves them in their order.
                pairs.sort_by(|a, b| storage_order(a.0, b.0));
                for pair in pairs {
                    match parts.get_mut(begin..).and_then(<[_]>::last_mut) {
                        Some(before) if before.0 == pair.0 => *before = pair,
                        _ => parts.push(pair),
                    }
                }
                out.push(6);
                out.extend(length(parts.len() - begin)?);
            }
        }
        // The first is taken next.
        if let Some(new) = parts.get_mut(begin..) {
            new.reverse();
        }
    }
    Ok(())
}

/// The order in which PostgreSQL stores the keys of an object.
fn storage_order(a: Option<&str>, b: Option<&str>) -> std::cmp::Ordering {
    let len = |key: Option<&str>| key.map(str::len);
    len(a).cmp(&len(b)).then_with(|| a.cmp(&b))
}

/// A key read column by column. An index's entry goes on behind its columns with the row's
/// key: [`KeyReader::rest`].
#[derive(Debug, Clone, Copy)]
pub struct KeyReader<'a> {
    from: Reader<'a>,
    /// 0xFF while a DESC value is read.
    mask: u8,
}

impl<'a> KeyReader<'a> {
    /// The columns of `key`, from the first.
    pub fn new(key: &'a [u8]) -> KeyReader<'a> {
        KeyReader {
            from: Reader(key),
            mask: 0,
        }
    }

    /// What is behind the columns that were read.
    pub fn rest(&self) -> &'a [u8] {
        self.from.0
    }

    /// Read the next column, which is `column`. `false` for a NULL; else the bytes that its
    /// value has in a row are added to `out`: of all that are the same, those of one (O2).
    ///
    /// # Errors
    /// [`CodecError::Corrupt`] when [`KeyColumn::encode`] gave no such bytes.
    pub fn column(&mut self, column: &KeyColumn, out: &mut Vec<u8>) -> Result<bool> {
        let null = if column.nulls_first {
            NULL_FIRST
        } else {
            NULL_LAST
        };
        match self.from.u8()? {
            PRESENT => {}
            marker if marker == null => return Ok(false),
            _ => return Err(NO_KEY),
        }
        self.mask = if column.descending { 0xFF } else { 0 };
        whole(out, |out| {
            if column.ty.array {
                self.elements(column.ty.scalar, out)
            } else {
                self.scalar(column.ty.scalar, out)
            }
        })?;
        Ok(true)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.from.u8()? ^ self.mask)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.from.array()?.map(|byte| byte ^ self.mask))
    }

    /// A number, its sign turned back.
    fn flipped<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut bytes = self.array()?;
        if let Some(first) = bytes.first_mut() {
            *first ^= SIGN;
        }
        Ok(bytes)
    }

    fn i32(&mut self) -> Result<i32> {
        self.flipped().map(i32::from_be_bytes)
    }

    /// The bits of a float, turned back.
    fn float<const N: usize>(&mut self) -> Result<[u8; N]> {
        let bytes: [u8; N] = self.array()?;
        if bytes.first().is_some_and(|first| first & SIGN == 0) {
            return Ok(bytes.map(|byte| !byte));
        }
        let mut bytes = bytes;
        if let Some(first) = bytes.first_mut() {
            *first ^= SIGN;
        }
        Ok(bytes)
    }

    fn escaped(&mut self, out: &mut Vec<u8>) -> Result<()> {
        loop {
            match self.u8()? {
                0 => match self.u8()? {
                    0xFF => out.push(0),
                    0x01 => return Ok(()),
                    _ => return Err(NO_KEY),
                },
                byte => out.push(byte),
            }
        }
    }

    /// A text behind its length.
    fn string(&mut self, out: &mut Vec<u8>) -> Result<()> {
        sized(out, |out| {
            let start = out.len();
            self.escaped(out)?;
            text(out.get(start..).unwrap_or_default()).map(drop)
        })
    }

    fn scalar(&mut self, scalar: Scalar, out: &mut Vec<u8>) -> Result<()> {
        match scalar {
            Scalar::Bool => match self.u8()? {
                value @ 0..=1 => out.push(value),
                _ => return Err(NO_KEY),
            },
            Scalar::Int2 => out.extend(self.flipped::<2>()?),
            Scalar::Int4 | Scalar::Date => out.extend(self.flipped::<4>()?),
            Scalar::Int8 | Scalar::Timestamp | Scalar::TimestampTz => {
                out.extend(self.flipped::<8>()?);
            }
            Scalar::Time => {
                let bytes = self.flipped()?;
                if !(0..=DAY).contains(&i64::from_be_bytes(bytes)) {
                    return Err(NO_KEY);
                }
                out.extend(bytes);
            }
            Scalar::Float4 => {
                let bytes = self.float()?;
                let value = f32::from_be_bytes(bytes);
                if value.is_nan() && bytes != NAN4.to_be_bytes() || bytes == [SIGN, 0, 0, 0] {
                    return Err(NO_KEY);
                }
                out.extend(bytes);
            }
            Scalar::Float8 => {
                let bytes = self.float()?;
                let value = f64::from_be_bytes(bytes);
                let zero = bytes == (-0.0_f64).to_be_bytes();
                if value.is_nan() && bytes != NAN8.to_be_bytes() || zero {
                    return Err(NO_KEY);
                }
                out.extend(bytes);
            }
            Scalar::Numeric => {
                let special = match self.u8()? {
                    NEG_INFINITY => Numeric::NegInfinity,
                    INFINITY => Numeric::Infinity,
                    NAN => Numeric::NaN,
                    tag => {
                        out.push(FINITE);
                        return self.finite(tag, out);
                    }
                };
                Value::Numeric(special).encode(Scalar::Numeric, out)?;
            }
            Scalar::Text => {
                let start = out.len();
                self.escaped(out)?;
                text(out.get(start..).unwrap_or_default())?;
            }
            Scalar::Bytea => self.escaped(out)?,
            Scalar::Interval => {
                let interval = shortest(i128::from_be_bytes(self.flipped()?)).ok_or(NO_KEY)?;
                Value::Interval(interval).encode(Scalar::Interval, out)?;
            }
            Scalar::Uuid => out.extend(self.array::<16>()?),
            Scalar::Jsonb => self.json(out)?,
        }
        Ok(())
    }

    /// A finite numeric whose tag was read, with as few digits as show it. Seven bytes of a key
    /// may be 131,072 digits.
    fn finite(&mut self, tag: u8, out: &mut Vec<u8>) -> Result<()> {
        let inverted = match tag {
            NEGATIVE => 0xFF,
            ZERO | POSITIVE => 0,
            _ => return Err(NO_KEY),
        };
        let mut digits = Vec::new();
        let mut scale = 0;
        if tag != ZERO {
            let mut exponent = self.array::<4>()?.map(|byte| byte ^ inverted);
            exponent[0] ^= SIGN;
            let exponent = i64::from(i32::from_be_bytes(exponent));
            loop {
                match self.u8()? ^ inverted {
                    0 => break,
                    pair @ 1..=100 => digits.extend([(pair - 1) / 10, (pair - 1) % 10]),
                    _ => return Err(NO_KEY),
                }
            }
            if digits.last() == Some(&0) {
                digits.pop();
            }
            if matches!(digits.first(), None | Some(0)) || digits.last() == Some(&0) {
                return Err(NO_KEY);
            }
            let behind = digits.len() as i64 - exponent;
            if exponent > MOST_BEFORE as i64 || behind > i64::from(MOST_SCALE) {
                return Err(NO_KEY);
            }
            // Zeros up to the point.
            digits.resize(digits.len() + usize::try_from(-behind).unwrap_or(0), 0);
            scale = u16::try_from(behind).unwrap_or(0);
        }
        Decimal {
            negative: tag == NEGATIVE,
            scale,
            digits: &digits,
        }
        .encode(out)
    }

    fn elements(&mut self, scalar: Scalar, out: &mut Vec<u8>) -> Result<()> {
        // The row has the dimensions first and the key has them last.
        let (mut elements, mut nulls, mut count) = (Vec::new(), Vec::new(), 0_usize);
        loop {
            if count % 8 == 0 {
                nulls.push(0);
            }
            match self.u8()? {
                END => break,
                NULL_ELEMENT => set_null(&mut nulls, 0, count),
                ELEMENT => sized(&mut elements, |out| self.scalar(scalar, out))?,
                _ => return Err(NO_KEY),
            }
            count += 1;
        }
        nulls.truncate(count.div_ceil(8));
        let some = usize::from(self.u8()?);
        if some > 6 {
            return Err(NO_KEY);
        }
        let mut dimensions = [Dimension { len: 0, lower: 0 }; 6];
        for dimension in dimensions.iter_mut().take(some) {
            dimension.len = self.i32()?;
        }
        for dimension in dimensions.iter_mut().take(some) {
            dimension.lower = self.i32()?;
        }
        let dimensions = dimensions.iter().take(some);
        if elements_of(dimensions.clone().copied()) != Some(count) {
            return Err(NO_KEY);
        }
        out.push(some as u8); // At most 6.
        for dimension in dimensions {
            out.extend(dimension.len.to_be_bytes());
            out.extend(dimension.lower.to_be_bytes());
        }
        out.extend(length(count)?);
        out.extend(nulls);
        out.extend(elements);
        Ok(())
    }

    fn json(&mut self, out: &mut Vec<u8>) -> Result<()> {
        let class = self.u8()?;
        let start = out.len();
        // For each open container how many nodes are to come, and in an object where its last
        // key is.
        let mut open: Vec<(u32, bool, Option<std::ops::Range<usize>>)> = Vec::new();
        loop {
            let depth = open.len();
            if let Some((left, object, last)) = open.last_mut() {
                *left -= 1;
                if *object {
                    let at = out.len() + 4;
                    self.string(out)?;
                    let key = |range| text(out.get(range).unwrap_or_default());
                    let now = at..out.len();
                    if let Some(before) = last.replace(now.clone())
                        && storage_order(Some(key(before)?), Some(key(now)?)).is_ge()
                    {
                        return Err(NO_KEY);
                    }
                }
            }
            if depth > jsonb::DEEPEST {
                return Err(NO_KEY);
            }
            match self.u8()? {
                1 => out.push(jsonb::NULL),
                2 => {
                    out.push(jsonb::STRING);
                    self.string(out)?;
                }
                3 => {
                    out.push(jsonb::NUMBER);
                    let tag = self.u8()?;
                    self.finite(tag, out)?;
                }
                4 => out.push(match self.u8()? {
                    0 => jsonb::FALSE,
                    1 => jsonb::TRUE,
                    _ => return Err(NO_KEY),
                }),
                tag @ 5..=6 => {
                    let count = self.array()?;
                    out.push(if tag == 5 {
                        jsonb::ARRAY
                    } else {
                        jsonb::OBJECT
                    });
                    out.extend(count);
                    open.push((u32::from_be_bytes(count), tag == 6, None));
                }
                _ => return Err(NO_KEY),
            }
            while open.last().is_some_and(|(left, ..)| *left == 0) {
                open.pop();
            }
            if open.is_empty() {
                break;
            }
        }
        let expected = match out.get(start..).unwrap_or_default() {
            [jsonb::ARRAY, 0, 0, 0, 0, ..] => EMPTY_ARRAY,
            [jsonb::ARRAY | jsonb::OBJECT, ..] => CONTAINER,
            _ => ONE_SCALAR,
        };
        (class == expected).then_some(()).ok_or(NO_KEY)
    }
}

/// The interval of this length that has as many months as go into it, then days. So the
/// infinities are themselves again. None when it is longer than any.
fn shortest(length: i128) -> Option<Interval> {
    let day = i128::from(DAY);
    let (days, rest) = (length.div_euclid(day), length.rem_euclid(day));
    let clamp = |value: i128| value.clamp(i128::from(i32::MIN), i128::from(i32::MAX));
    let months = clamp(days / 30);
    let left = days - months * 30;
    let days = clamp(left);
    Some(Interval {
        months: i32::try_from(months).ok()?,
        days: i32::try_from(days).ok()?,
        micros: i64::try_from(rest + (left - days) * day).ok()?,
    })
}
