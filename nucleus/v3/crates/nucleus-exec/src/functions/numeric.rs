//! numeric: input and output, comparison, arithmetic, rounding, the scales, and the casts to it (PG 17
//! `numeric.c`). Those from it to an integer are here too, for all their work is on its digits; those
//! to a float are read from its text, as PG 17 does it.
//!
//! Two that are [`Num::Small`] are computed in an `i128`; what does not fit there, and a
//! [`Num::Big`], goes through [`crate::decimal`]. Both give the same value and the same scale, which
//! is 17.11's in every case. The powers and the logarithms, whose steps are rounded, are in
//! [`super::powers`].

use std::cmp::Ordering;
use std::sync::Arc;

use super::float::{self, Float};
use super::{Call, Function, Pace, Stop, invalid, mapped, word, zero};
use crate::decimal::{Big, Cut, Decimal, MOST_BEFORE, MOST_SCALE, Room, TENS, overflow};
use crate::error::ExecError;
use crate::keys;
use crate::memory::{Account, List};
use crate::vector::{Cell, Num, Vector};

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(1376, "factorial", 1, factorial),
    Function::strict(1701, "numeric_in", 1, input),
    Function::strict(1702, "numeric_out", 1, output),
    Function::strict(1703, "numeric", 2, fit),
    Function::strict(1704, "numeric_abs", 1, |c| signed(c, |_| false)),
    Function::strict(1705, "abs", 1, |c| signed(c, |_| false)),
    Function::strict(1706, "sign", 1, sign),
    Function::strict(1707, "round", 2, |c| cut(c, Cut::Half)),
    Function::strict(1708, "round", 1, |c| cut(c, Cut::Half)),
    Function::strict(1709, "trunc", 2, |c| cut(c, Cut::Down)),
    Function::strict(1710, "trunc", 1, |c| cut(c, Cut::Down)),
    Function::strict(1711, "ceil", 1, |c| whole(c, false)),
    Function::strict(1712, "floor", 1, |c| whole(c, true)),
    Function::strict(1718, "numeric_eq", 2, |c| compare(c, Ordering::is_eq)),
    Function::strict(1719, "numeric_ne", 2, |c| compare(c, Ordering::is_ne)),
    Function::strict(1720, "numeric_gt", 2, |c| compare(c, Ordering::is_gt)),
    Function::strict(1721, "numeric_ge", 2, |c| compare(c, Ordering::is_ge)),
    Function::strict(1722, "numeric_lt", 2, |c| compare(c, Ordering::is_lt)),
    Function::strict(1723, "numeric_le", 2, |c| compare(c, Ordering::is_le)),
    Function::strict(1724, "numeric_add", 2, |c| compute(c, &ADD)),
    Function::strict(1725, "numeric_sub", 2, |c| compute(c, &SUBTRACT)),
    Function::strict(1726, "numeric_mul", 2, |c| compute(c, &MULTIPLY)),
    Function::strict(1727, "numeric_div", 2, |c| compute(c, &DIVIDE)),
    Function::strict(1728, "mod", 2, |c| compute(c, &REMAINDER)),
    Function::strict(1729, "numeric_mod", 2, |c| compute(c, &REMAINDER)),
    Function::strict(1730, "sqrt", 1, square_root),
    Function::strict(1731, "numeric_sqrt", 1, square_root),
    Function::strict(1740, "numeric", 1, |c| mapped(c, of_int::<i32>)),
    Function::strict(1742, "numeric", 1, of_float::<f32>),
    Function::strict(1743, "numeric", 1, of_float::<f64>),
    Function::strict(1744, "int4", 1, to_int::<i32>),
    Function::strict(1745, "float4", 1, to_float::<f32>),
    Function::strict(1746, "float8", 1, to_float::<f64>),
    Function::strict(1769, "numeric_cmp", 2, |c| compare(c, |order| order as i32)),
    Function::strict(1771, "numeric_uminus", 1, |c| signed(c, |sign| !sign)),
    Function::strict(1779, "int8", 1, to_int::<i64>),
    Function::strict(1781, "numeric", 1, |c| mapped(c, of_int::<i64>)),
    Function::strict(1782, "numeric", 1, |c| mapped(c, of_int::<i16>)),
    Function::strict(1783, "int2", 1, to_int::<i16>),
    Function::strict(1915, "numeric_uplus", 1, |c| signed(c, |sign| sign)),
    Function::strict(1973, "div", 2, |c| compute(c, &QUOTIENT)),
    Function::strict(1980, "numeric_div_trunc", 2, |c| compute(c, &QUOTIENT)),
    Function::strict(2167, "ceiling", 1, |c| whole(c, false)),
    Function::strict(2170, "width_bucket", 4, bucket),
    Function::strict(3281, "scale", 1, |c| scales(c, |_, scale| scale)),
    Function::strict(5042, "min_scale", 1, |c| {
        scales(c, |value, _| value.needs())
    }),
    Function::strict(5043, "trim_scale", 1, trim_scale),
    Function::strict(5048, "gcd", 2, |c| compute(c, &DIVISOR)),
    Function::strict(5049, "lcm", 2, |c| compute(c, &MULTIPLE)),
];

type Done = Result<(), Stop>;

/// What the kernels of one call work in: buffers are used again from row to row.
struct Work<'a> {
    pace: Pace<'a>,
    a: Decimal,
    b: Decimal,
    c: Decimal,
    rest: Decimal,
    sums: List<u64>,
    room: Room,
}

impl<'a> Work<'a> {
    fn new(call: &Call<'a>) -> Work<'a> {
        let account = &call.cx.account;
        let new = || Decimal::new(account);
        Work {
            pace: Pace::new(call.cx),
            a: new(),
            b: new(),
            c: new(),
            rest: new(),
            sums: List::new(account),
            room: Room::new(account),
        }
    }
}

/// The cell of a row.
pub(super) fn cell(of: &Vector, row: usize) -> Result<Num, ExecError> {
    let none = ExecError::Internal("a numeric that is not there");
    of.cells::<Num>()?
        .get(row * of.stride())
        .copied()
        .ok_or(none)
}

pub(super) fn set(out: &mut Vector, row: usize, num: Num) -> Result<(), ExecError> {
    out.cells_mut::<Num>()?[row] = num;
    Ok(())
}

/// Write `± digits × 10^-scale`: as [`Num::Small`] whenever it is one (V5 of [`crate::vector`]),
/// else with a byte for each digit.
pub(crate) fn write(
    out: &mut Vector,
    row: usize,
    negative: bool,
    digits: u128,
    scale: u16,
) -> Result<(), ExecError> {
    let small = i128::try_from(digits).map(|digits| if negative { -digits } else { digits });
    let small = small.ok().and_then(|digits| i64::try_from(digits).ok());
    if let Some(digits) = small {
        return set(out, row, Num::Small { digits, scale });
    }
    // A u128 has at most 39 digits.
    let mut bytes = [0; Big::HEAD + 39];
    let (mut left, mut from) = (digits, bytes.len());
    while left > 0 {
        from -= 1;
        // Below 10.
        bytes[from] = (left % 10) as u8;
        left /= 10;
    }
    let count = (bytes.len() - from) as u32;
    let start = from - Big::HEAD;
    bytes[start..from].copy_from_slice(&Big::head(negative, scale.into(), count));
    let span = out.store(&bytes[start..])?;
    set(out, row, Num::Big(span))
}

/// PG 17 `make_result`: write a value that has no digit behind its scale. 22003 when the format does
/// not hold it.
pub(crate) fn give(
    out: &mut Vector,
    row: usize,
    value: &Decimal,
    scale: i64,
) -> Result<(), ExecError> {
    let power = value.power().unwrap_or(0);
    let of_format = u16::try_from(scale).ok().filter(|_| scale <= MOST_SCALE);
    let Some(places) = of_format.filter(|_| power < MOST_BEFORE) else {
        return Err(overflow());
    };
    if let Some(digits) = value.whole(scale) {
        return write(out, row, value.negative, digits, places);
    }
    let count = u32::try_from(power + scale + 1).map_err(|_| overflow())?;
    let mut writer = out.writer();
    writer.push(&Big::head(value.negative, places.into(), count))?;
    value.digits(scale, |digits| writer.push(digits))?;
    let span = writer.span()?;
    set(out, row, Num::Big(span))
}

/// -1, 0 or 1; 0 for NaN.
pub(super) fn sign_of(num: Num, of: &Vector) -> Result<i8, ExecError> {
    Ok(match num {
        Num::Small { digits, .. } => digits.signum() as i8,
        // It is not 0 (V5).
        Num::Big(span) if Big::new(of.bytes(span)?)?.negative => -1,
        Num::Big(_) | Num::Infinity => 1,
        Num::NegInfinity => -1,
        Num::NaN => 0,
    })
}

pub(super) fn is_finite(num: Num) -> bool {
    matches!(num, Num::Small { .. } | Num::Big(_))
}

/// `digits × 10^-from` as so many units of 10^-`to`, when these are more and an i128 holds them.
fn aligned(digits: i64, from: u16, to: u16) -> Option<i128> {
    let more = usize::from(to - from);
    // 10^18 × 2^63 is below 2^123.
    (more <= 18).then(|| i128::from(digits) * i128::from(TENS[more]))
}

/// Digits, and how many of them stand behind the point.
type Scaled<T> = (T, u16);
/// What there is of the left and of the right argument.
type Both<T> = (T, T);

/// An operator of two numerics.
struct Operator {
    /// For two finite ones that are [`Num::Small`]: the digits and the scale, unless they are too
    /// long.
    small: fn(Scaled<i64>, Scaled<i64>) -> Option<Scaled<i128>>,
    /// For two finite ones: into `c`, and its scale.
    long: fn(&mut Work<'_>, (i64, i64)) -> Result<i64, ExecError>,
    /// With an infinity on a side or both, and their signs.
    infinite: fn(Both<bool>, Both<i8>) -> Result<Special, ExecError>,
    /// Whether the right one must not be 0.
    divides: bool,
}

/// What comes of infinities.
enum Special {
    Is(Num),
    /// The left argument.
    Left,
}

const ZERO: Num = Num::Small {
    digits: 0,
    scale: 0,
};

fn infinity(sign: i8) -> Num {
    match sign {
        0 => Num::NaN,
        1.. => Num::Infinity,
        _ => Num::NegInfinity,
    }
}

const ADD: Operator = Operator {
    small: |a, b| plus(a, b, 1),
    long: |work, scales| long_plus(work, scales, false),
    infinite: |infinite, signs| Ok(Special::Is(infinite_plus(infinite, signs))),
    divides: false,
};

const SUBTRACT: Operator = Operator {
    small: |a, b| plus(a, b, -1),
    long: |work, scales| long_plus(work, scales, true),
    infinite: |infinite, (a, b)| Ok(Special::Is(infinite_plus(infinite, (a, -b)))),
    divides: false,
};

fn plus((a, x): (i64, u16), (b, y): (i64, u16), sign: i128) -> Option<(i128, u16)> {
    let scale = x.max(y);
    Some((aligned(a, x, scale)? + sign * aligned(b, y, scale)?, scale))
}

fn long_plus(work: &mut Work<'_>, (x, y): (i64, i64), minus: bool) -> Result<i64, ExecError> {
    let Work { a, b, c, pace, .. } = work;
    c.sum(a, b, minus, &mut |limbs| pace.work(limbs))?;
    Ok(x.max(y))
}

fn infinite_plus((left, right): (bool, bool), (a, b): (i8, i8)) -> Num {
    match (left, right) {
        (true, true) if a != b => Num::NaN,
        (true, _) => infinity(a),
        _ => infinity(b),
    }
}

const MULTIPLY: Operator = Operator {
    small: |(a, x), (b, y)| {
        let scale = x
            .checked_add(y)
            .filter(|scale| i64::from(*scale) <= MOST_SCALE);
        Some((i128::from(a) * i128::from(b), scale?))
    },
    long: |work, (x, y)| {
        let Work {
            a,
            b,
            c,
            sums,
            pace,
            ..
        } = work;
        c.product(a, b, sums, &mut |limbs| pace.work(limbs))?;
        // More digits than the format has behind the point are rounded off.
        let scale = (x + y).min(MOST_SCALE);
        c.cut(-scale, Cut::Half)?;
        Ok(scale)
    },
    infinite: |_, (a, b)| Ok(Special::Is(infinity(a * b))),
    divides: false,
};

/// PG 17 `select_div_scale`: 16 digits that count at least, in steps of its digits, which are four of
/// ours, and as many behind the point as either side has. The sides' first digits of base 10,000 with
/// their weights, and their scales.
pub(crate) fn quotient_scale(
    ((over, a), x): ((i64, u32), i64),
    ((under, b), y): ((i64, u32), i64),
) -> i64 {
    let weight = over - under - i64::from(a <= b);
    (16 - weight * 4).max(x).max(y).clamp(0, 1000)
}

/// [`Decimal::leading`] of a short one.
fn leading(digits: i64, scale: u16) -> (i64, u32) {
    let digits = digits.unsigned_abs();
    let Some(last) = digits.checked_ilog10() else {
        return (0, 0);
    };
    let power = i64::from(last) - i64::from(scale);
    let weight = power.div_euclid(4);
    // One to four digits stand from there on.
    let wanted = power.rem_euclid(4) as u32;
    let first = if last >= wanted {
        digits / TENS[(last - wanted) as usize]
    } else {
        digits * TENS[(wanted - last) as usize]
    };
    // Below 10,000.
    (weight, first as u32)
}

/// `a ÷ b × 10^more`, the half away from 0; `b` is not 0.
fn divided(a: i64, b: i64, more: i64) -> Option<i128> {
    let by = u128::from(b.unsigned_abs());
    let (mut digits, mut left) = (
        u128::from(a.unsigned_abs()) / by,
        u128::from(a.unsigned_abs()) % by,
    );
    let mut more = usize::try_from(more).ok()?;
    while more > 0 {
        // What is left is below 2^63, and times 10^19 below 2^127.
        let step = more.min(19);
        let ten = u128::from(TENS[step]);
        left *= ten;
        digits = digits.checked_mul(ten)?.checked_add(left / by)?;
        left %= by;
        more -= step;
    }
    digits += u128::from(left * 2 >= by);
    let digits = i128::try_from(digits).ok()?;
    Some(if (a < 0) == (b < 0) { digits } else { -digits })
}

const DIVIDE: Operator = Operator {
    small: |(a, x), (b, y)| {
        let sides = ((leading(a, x), x.into()), (leading(b, y), y.into()));
        let scale = quotient_scale(sides.0, sides.1);
        let digits = divided(a, b, scale + i64::from(y) - i64::from(x))?;
        // At most 1000.
        Some((digits, scale as u16))
    },
    long: |work, (x, y)| {
        let scale = quotient_scale((work.a.leading(), x), (work.b.leading(), y));
        long_quotient(work, scale, Cut::Half)?;
        Ok(scale)
    },
    infinite: |infinite, (a, b)| match infinite {
        (true, true) => Ok(Special::Is(Num::NaN)),
        (true, _) if b == 0 => Err(zero()),
        (true, _) => Ok(Special::Is(infinity(a * b))),
        _ => Ok(Special::Is(ZERO)),
    },
    divides: true,
};

/// `a ÷ b` into `c`, to so many digits behind the point.
fn long_quotient(work: &mut Work<'_>, scale: i64, by: Cut) -> Result<(), ExecError> {
    let Work {
        a,
        b,
        c,
        rest,
        room,
        pace,
        ..
    } = work;
    quotient(c, rest, (a, b), (scale, by), room, &mut |limbs| {
        pace.work(limbs)
    })
}

/// The same for whoever has the numbers.
pub(crate) fn quotient(
    into: &mut Decimal,
    rest: &mut Decimal,
    sides: (&Decimal, &Decimal),
    (scale, by): (i64, Cut),
    room: &mut Room,
    work: &mut impl FnMut(usize) -> Result<(), ExecError>,
) -> Result<(), ExecError> {
    // The limb of the first digit that goes.
    let lowest = (-scale - 1).div_euclid(crate::decimal::PLACES);
    into.divide(rest, sides, lowest, room, work)?;
    into.cut(-scale, by)
}

const REMAINDER: Operator = Operator {
    small: |(a, x), (b, y)| {
        let scale = x.max(y);
        Some((aligned(a, x, scale)? % aligned(b, y, scale)?, scale))
    },
    long: |work, (x, y)| {
        let Work {
            a,
            b,
            c,
            rest,
            room,
            pace,
            ..
        } = work;
        rest.divide(c, (a, b), 0, room, &mut |limbs| pace.work(limbs))?;
        Ok(x.max(y))
    },
    infinite: |(left, _), (_, b)| match (left, b) {
        (true, 0) => Err(zero()),
        (true, _) => Ok(Special::Is(Num::NaN)),
        _ => Ok(Special::Left),
    },
    divides: true,
};

const QUOTIENT: Operator = Operator {
    small: |(a, x), (b, y)| {
        let scale = x.max(y);
        Some((aligned(a, x, scale)? / aligned(b, y, scale)?, 0))
    },
    long: |work, _| {
        long_quotient(work, 0, Cut::Down)?;
        Ok(0)
    },
    infinite: DIVIDE.infinite,
    divides: true,
};

/// The greatest number that divides both.
fn divisor(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

/// The sizes of both in units of the finer scale's last digit.
fn sizes((a, x): Scaled<i64>, (b, y): Scaled<i64>) -> Option<Scaled<Both<u128>>> {
    let scale = x.max(y);
    let size = |digits, from| Some(aligned(digits, from, scale)?.unsigned_abs());
    Some(((size(a, x)?, size(b, y)?), scale))
}

const DIVISOR: Operator = Operator {
    small: |a, b| {
        let ((a, b), scale) = sizes(a, b)?;
        Some((i128::try_from(divisor(a, b)).ok()?, scale))
    },
    long: |work, (x, y)| {
        long_divisor(work)?;
        std::mem::swap(&mut work.a, &mut work.c);
        Ok(x.max(y))
    },
    infinite: |_, _| Ok(Special::Is(Num::NaN)),
    divides: false,
};

/// Euclid's, as PG 17 `gcd_var`: into `a`, and `b` is 0 then.
fn long_divisor(work: &mut Work<'_>) -> Result<(), ExecError> {
    let Work {
        a,
        b,
        c,
        rest,
        room,
        pace,
        ..
    } = work;
    while !b.is_empty() {
        c.divide(rest, (a, b), 0, room, &mut |limbs| pace.work(limbs))?;
        std::mem::swap(a, b);
        std::mem::swap(b, rest);
    }
    a.negative = false;
    Ok(())
}

const MULTIPLE: Operator = Operator {
    small: |a, b| {
        let ((a, b), scale) = sizes(a, b)?;
        let once = if a == 0 { 0 } else { a / divisor(a, b) };
        Some((i128::try_from(once.checked_mul(b)?).ok()?, scale))
    },
    long: |work, (x, y)| {
        let account = &work.pace.cx.account;
        let (mut first, mut second) = (Decimal::new(account), Decimal::new(account));
        first.copy(&work.a)?;
        second.copy(&work.b)?;
        long_divisor(work)?;
        let Work {
            a,
            b,
            c,
            rest,
            sums,
            room,
            pace,
        } = work;
        c.clear();
        if !first.is_empty() && !second.is_empty() {
            let mut each = |limbs| pace.work(limbs);
            // The divisor goes into it without a rest.
            b.divide(rest, (&first, a), 0, room, &mut each)?;
            c.product(b, &second, sums, &mut each)?;
            c.negative = false;
        }
        Ok(x.max(y))
    },
    infinite: DIVISOR.infinite,
    divides: false,
};

fn compute(call: &mut Call<'_>, operator: &Operator) -> Done {
    let (left, right) = (&*call.args[0], &*call.args[1]);
    let mut work = Work::new(call);
    let out = &mut *call.out;
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let (a, b) = (cell(left, row)?, cell(right, row)?);
        if let (
            Num::Small {
                digits: x,
                scale: s,
            },
            Num::Small {
                digits: y,
                scale: t,
            },
        ) = (a, b)
            && !(operator.divides && y == 0)
            && let Some((digits, scale)) = (operator.small)((x, s), (y, t))
        {
            write(out, row, digits < 0, digits.unsigned_abs(), scale)?;
            continue;
        }
        let mut long = || {
            if a == Num::NaN || b == Num::NaN {
                return set(out, row, Num::NaN);
            }
            let signs = (sign_of(a, left)?, sign_of(b, right)?);
            let infinite = (!is_finite(a), !is_finite(b));
            if infinite.0 || infinite.1 {
                return match (operator.infinite)(infinite, signs)? {
                    Special::Is(num) => set(out, row, num),
                    Special::Left => out.copy(row, left, row),
                };
            }
            if operator.divides && signs.1 == 0 {
                return Err(zero());
            }
            let x = work.a.load(a, left, &mut |limbs| work.pace.work(limbs))?;
            let y = work.b.load(b, right, &mut |limbs| work.pace.work(limbs))?;
            let scale = (operator.long)(&mut work, (x, y))?;
            give(out, row, &work.c, scale)
        };
        long().map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

fn compare<R: Cell>(call: &mut Call<'_>, is: fn(Ordering) -> R) -> Done {
    let (a, b) = (&*call.args[0], &*call.args[1]);
    let mut pace = Pace::new(call.cx);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let (x, y) = (cell(a, row)?, cell(b, row)?);
        if let (Num::Big(x), Num::Big(y)) = (x, y) {
            pace.work(x.len.min(y.len) as usize)?;
        }
        call.out.cells_mut::<R>()?[row] = is(keys::numerics((x, a), (y, b))?);
    }
    Ok(())
}

/// The digits of a finite value of one row and their scale, short or long; `None` has the kernel go
/// the long way.
type Short = Option<Scaled<i64>>;

/// A kernel of one numeric, and of one int4 when it takes two. `short` computes what is
/// [`Num::Small`] before and after, `long` any finite value and its scale, and `other` says what
/// NaN and the infinities become.
fn each(
    call: &mut Call<'_>,
    short: impl Fn(i64, u16, i32) -> Short,
    mut long: impl FnMut(&mut Decimal, i64, i32) -> Result<i64, ExecError>,
    other: impl Fn(Num, i32) -> Result<Num, ExecError>,
) -> Done {
    let of = &*call.args[0];
    let by = call
        .args
        .get(1)
        .map(|by| Ok::<_, ExecError>((by.cells::<i32>()?, by.stride())));
    let by = by.transpose()?;
    let mut pace = Pace::new(call.cx);
    let mut value = Decimal::new(&call.cx.account);
    let out = &mut *call.out;
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let num = cell(of, row)?;
        let by = by.map_or(0, |(cells, stride)| cells[row * stride]);
        if let Num::Small { digits, scale } = num
            && let Some((digits, scale)) = short(digits, scale, by)
        {
            set(out, row, Num::Small { digits, scale })?;
            continue;
        }
        let mut one = || {
            if !is_finite(num) {
                return set(out, row, other(num, by)?);
            }
            let scale = value.load(num, of, &mut |limbs| pace.work(limbs))?;
            let scale = long(&mut value, scale, by)?;
            give(out, row, &value, scale)
        };
        one().map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

/// What stays as it is.
#[allow(clippy::unnecessary_wraps)] // As `each` takes it.
fn same(num: Num, _: i32) -> Result<Num, ExecError> {
    Ok(num)
}

/// To so many digits behind the point, for a short one; more digits are zeros.
fn cut_short(digits: i64, scale: u16, to: i32, by: Cut) -> Short {
    let to = u16::try_from(to)
        .ok()
        .filter(|to| i64::from(*to) <= MOST_SCALE)?;
    if to >= scale {
        let ten = TENS.get(usize::from(to - scale))?;
        return Some((digits.checked_mul(i64::try_from(*ten).ok()?)?, to));
    }
    let Some(ten) = TENS.get(usize::from(scale - to)) else {
        // Less than a tenth of the last place.
        return Some((0, to));
    };
    let size = digits.unsigned_abs();
    let up = by == Cut::Half && size % ten >= ten / 2;
    // Below a tenth of 2^63.
    let size = (size / ten + u64::from(up)) as i64;
    Some((if digits < 0 { -size } else { size }, to))
}

/// The same for any; below 0 it is so many digits before the point.
fn cut_long(value: &mut Decimal, to: i32, by: Cut) -> Result<i64, ExecError> {
    // One digit more before the point than there are: that one may be rounded up to.
    let to = i64::from(to).clamp(-MOST_BEFORE - 1, MOST_SCALE);
    value.cut(-to, by)?;
    Ok(to.max(0))
}

fn cut(call: &mut Call<'_>, by: Cut) -> Done {
    each(
        call,
        |digits, scale, to| cut_short(digits, scale, to, by),
        |value, _, to| cut_long(value, to, by),
        same,
    )
}

fn whole(call: &mut Call<'_>, down: bool) -> Done {
    each(
        call,
        |digits, scale, _| {
            let ten = i64::try_from(*TENS.get(usize::from(scale))?).ok()?;
            let more = digits % ten != 0 && (digits < 0) == down;
            let away = if down { -1 } else { 1 };
            Some((digits / ten + if more { away } else { 0 }, 0))
        },
        |value, _, _| {
            let away = value.negative == down;
            value.cut(0, if away { Cut::Up } else { Cut::Down })?;
            Ok(0)
        },
        same,
    )
}

fn trim_scale(call: &mut Call<'_>) -> Done {
    each(
        call,
        |mut digits, mut scale, _| {
            if digits == 0 {
                return Some((0, 0));
            }
            while scale > 0 && digits % 10 == 0 {
                digits /= 10;
                scale -= 1;
            }
            Some((digits, scale))
        },
        |value, _, _| Ok(value.needs()),
        same,
    )
}

/// The sign is what `f` makes of whether there is a minus.
fn signed(call: &mut Call<'_>, f: impl Fn(bool) -> bool) -> Done {
    each(
        call,
        |digits, scale, _| {
            let turned = f(digits < 0) != (digits < 0);
            Some((
                if turned {
                    digits.checked_neg()?
                } else {
                    digits
                },
                scale,
            ))
        },
        |value, scale, _| {
            value.negative = f(value.negative);
            Ok(scale)
        },
        |num, _| {
            Ok(match num {
                Num::NaN => num,
                _ if f(num == Num::NegInfinity) => Num::NegInfinity,
                _ => Num::Infinity,
            })
        },
    )
}

fn sign(call: &mut Call<'_>) -> Done {
    let of = &*call.args[0];
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let num = cell(of, row)?;
        let sign = match num {
            Num::NaN => num,
            _ => Num::Small {
                digits: sign_of(num, of)?.into(),
                scale: 0,
            },
        };
        set(call.out, row, sign)?;
    }
    Ok(())
}

/// PG 17 `numeric_sqrt`: 16 digits that count at least, and as many behind the point as there were.
fn square_root(call: &mut Call<'_>) -> Done {
    let account = &call.cx.account;
    let mut root = Decimal::new(account);
    let (mut sums, mut room) = (List::new(account), Room::new(account));
    let mut pace = Pace::new(call.cx);
    let scale_of = |weight: i64, scale: i64| (15 - weight * 2).max(scale).clamp(0, 1000);
    let negative = || ExecError::data("2201F", "cannot take square root of a negative number");
    each(
        call,
        |digits, scale, _| {
            let to = scale_of(leading(digits, scale).0, scale.into());
            let ten = 10_u128.checked_pow(u32::try_from(2 * to - i64::from(scale)).ok()?)?;
            let square = u128::try_from(digits).ok()?.checked_mul(ten)?;
            let root = square.isqrt();
            // `(root + ½)² = root² + root + ¼`.
            let root = root + u128::from(square - root * root > root);
            // At most 1000.
            Some((i64::try_from(root).ok()?, to as u16))
        },
        |value, scale, _| {
            if value.negative {
                return Err(negative());
            }
            let scale = scale_of(value.leading().0, scale);
            let lowest = (-scale - 1).div_euclid(crate::decimal::PLACES);
            let mut work = |limbs| pace.work(limbs);
            root.root(value, lowest, (&mut sums, &mut room), &mut work)?;
            root.cut(-scale, Cut::Half)?;
            std::mem::swap(value, &mut root);
            Ok(scale)
        },
        |num, _| {
            if num == Num::NegInfinity {
                return Err(negative());
            }
            Ok(num)
        },
    )
}

fn factorial(call: &mut Call<'_>) -> Done {
    let of = &*call.args[0];
    let mut pace = Pace::new(call.cx);
    let mut value = Decimal::new(&call.cx.account);
    let out = &mut *call.out;
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let last = of.cells::<i64>()?[row * of.stride()];
        let mut one = || {
            if last < 0 {
                let message = "factorial of a negative number is undefined";
                return Err(ExecError::data("22003", message));
            }
            // PG 17's bound: the next one is longer than the format.
            let last = u32::try_from(last).ok().filter(|last| *last <= 32_177);
            let last = last.ok_or_else(overflow)?;
            if last <= 34 {
                return write(out, row, false, (1..=u128::from(last)).product(), 0);
            }
            value.set_small(1, 0)?;
            let mut some = 1_u32;
            for factor in 2..=last {
                // As many factors at a time as a u32 holds.
                some = match some.checked_mul(factor) {
                    Some(more) => more,
                    None => {
                        pace.work(value.len())?;
                        value.shift_in(some, 0)?;
                        factor
                    }
                };
            }
            value.shift_in(some, 0)?;
            value.settle(false);
            give(out, row, &value, 0)
        };
        one().map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

/// PG 17 `width_bucket_numeric`: which of `count` parts of one width between the bounds the value is
/// in, 0 before them and `count + 1` behind them.
fn bucket(call: &mut Call<'_>) -> Done {
    let (value, first, last) = (&*call.args[0], &*call.args[1], &*call.args[2]);
    let (count, stride) = (call.args[3].cells::<i32>()?, call.args[3].stride());
    let mut work = Work::new(call);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let refused = |message| Err(ExecError::data("2201G", message));
        let mut one = || {
            let count = count[row * stride];
            if count <= 0 {
                return refused("count must be greater than zero");
            }
            let sides = [
                (cell(value, row)?, value),
                (cell(first, row)?, first),
                (cell(last, row)?, last),
            ];
            for (num, _) in sides {
                if let Num::Big(span) = num {
                    // They are compared below.
                    work.pace.work(span.len as usize)?;
                }
            }
            if sides.iter().any(|(num, _)| *num == Num::NaN) {
                return refused("operand, lower bound, and upper bound cannot be NaN");
            }
            let [value, first, last] = sides;
            if !is_finite(first.0) || !is_finite(last.0) {
                return refused("lower and upper bounds must be finite");
            }
            let bounds = keys::numerics(first, last)?;
            if bounds.is_eq() {
                return refused("lower bound cannot equal upper bound");
            }
            let before = keys::numerics(value, first)?;
            if before.is_ne() && before != bounds.reverse() {
                return Ok(0);
            }
            if keys::numerics(value, last)? != bounds {
                let out_of_range = || ExecError::data("22003", i32::RANGE);
                return count.checked_add(1).ok_or_else(out_of_range);
            }
            within(&mut work, [value, first, last], count)
        };
        let part = one().map_err(|error| Stop::at(row, error))?;
        call.out.cells_mut::<i32>()?[row] = part;
    }
    Ok(())
}

/// PG 17 `compute_bucket`, for a value between the bounds: its share is rounded as a quotient is.
fn within(work: &mut Work<'_>, sides: [(Num, &Vector); 3], count: i32) -> Result<i32, ExecError> {
    let Work {
        a,
        b,
        c,
        rest,
        sums,
        room,
        pace,
    } = work;
    let mut each = |limbs| pace.work(limbs);
    let [value, first, last] = sides;
    let x = a.load(value.0, value.1, &mut each)?;
    let y = b.load(first.0, first.1, &mut each)?;
    let z = rest.load(last.0, last.1, &mut each)?;
    // Both are below 0 when the bounds go down.
    c.sum(a, b, true, &mut each)?;
    a.sum(rest, b, true, &mut each)?;
    rest.set_small(count.into(), 0)?;
    b.product(c, rest, sums, &mut each)?;
    let scale = quotient_scale((b.leading(), x.max(y)), (a.leading(), z.max(y)));
    quotient(c, rest, (b, a), (scale, Cut::Half), room, &mut each)?;
    c.cut(0, Cut::Down)?;
    // Below 2^31, for the share is at most 1.
    let before = c.whole(0).and_then(|before| i32::try_from(before).ok());
    Ok(before.unwrap_or(count).min(count - 1) + 1)
}

/// The precision and the scale of `numeric(precision, scale)`.
fn modifier(typmod: i32) -> Option<(i32, i32)> {
    let of = typmod.checked_sub(4).filter(|of| *of >= 0)?;
    // The scale has eleven bits, the highest its sign.
    Some((of >> 16 & 0xffff, (of & 0x7ff ^ 1024) - 1024))
}

fn field_overflow() -> ExecError {
    ExecError::data("22003", "numeric field overflow")
}

/// PG 17 `apply_typmod` for a short one, when it fits.
fn fit_short(digits: i64, scale: u16, typmod: i32) -> Short {
    let Some((precision, to)) = modifier(typmod) else {
        return Some((digits, scale));
    };
    let (digits, scale) = cut_short(digits, scale, to, Cut::Half)?;
    // No i64 has 20 digits.
    let most = TENS.get(usize::try_from(precision).ok()?);
    let fits = most.is_none_or(|most| digits.unsigned_abs() < *most);
    fits.then_some((digits, scale))
}

/// PG 17 `apply_typmod`.
fn fit_long(
    value: &mut Decimal,
    scale: i64,
    typmod: i32,
    account: &Arc<dyn Account>,
) -> Result<i64, ExecError> {
    let Some((precision, to)) = modifier(typmod) else {
        return Ok(scale);
    };
    let scale = cut_long(value, to, Cut::Half)?;
    let before = precision - to;
    if value.power().is_some_and(|power| power >= before.into()) {
        let (ten, most) = if before == 0 {
            ("", 1)
        } else {
            ("10^", before)
        };
        let detail = format_args!(
            "A field with precision {precision}, scale {to} must round to an absolute value less \
             than {ten}{most}."
        );
        return Err(field_overflow().detail(detail, account));
    }
    Ok(scale)
}

/// PG 17 `apply_typmod_special`.
fn fit_other(num: Num, typmod: i32, account: &Arc<dyn Account>) -> Result<Num, ExecError> {
    match modifier(typmod) {
        Some((precision, scale)) if num != Num::NaN => {
            let detail = format_args!(
                "A field with precision {precision}, scale {scale} cannot hold an infinite value."
            );
            Err(field_overflow().detail(detail, account))
        }
        _ => Ok(num),
    }
}

/// The length coercion of `numeric(precision, scale)`.
fn fit(call: &mut Call<'_>) -> Done {
    let account = &call.cx.account;
    each(
        call,
        fit_short,
        |value, scale, typmod| fit_long(value, scale, typmod, account),
        |num, typmod| fit_other(num, typmod, account),
    )
}

/// `f` of a finite value and its scale; NULL for NaN and the infinities.
fn scales(call: &mut Call<'_>, f: impl Fn(&Decimal, i64) -> i64) -> Done {
    let of = &*call.args[0];
    let mut pace = Pace::new(call.cx);
    let mut value = Decimal::new(&call.cx.account);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let num = cell(of, row)?;
        if !is_finite(num) {
            call.out.set_null(row, true)?;
            continue;
        }
        let scale = value.load(num, of, &mut |limbs| pace.work(limbs))?;
        // No more than MOST_SCALE.
        call.out.cells_mut::<i32>()?[row] = f(&value, scale) as i32;
    }
    Ok(())
}

fn of_int<A: Cell + Into<i64>>(a: A) -> Num {
    Num::Small {
        digits: a.into(),
        scale: 0,
    }
}

/// An integer's type, for the casts to it.
trait Int: Cell + TryFrom<i64> {
    const RANGE: &'static str;
    const NAN: &'static str;
    const INFINITY: &'static str;
}

macro_rules! int {
    ($int:ty, $name:literal) => {
        impl Int for $int {
            const RANGE: &'static str = concat!($name, " out of range");
            const NAN: &'static str = concat!("cannot convert NaN to ", $name);
            const INFINITY: &'static str = concat!("cannot convert infinity to ", $name);
        }
    };
}

int!(i16, "smallint");
int!(i32, "integer");
int!(i64, "bigint");

/// To the nearest whole number, the half away from 0.
fn to_int<R: Int>(call: &mut Call<'_>) -> Done {
    let of = &*call.args[0];
    let mut pace = Pace::new(call.cx);
    let mut value = Decimal::new(&call.cx.account);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let refused = |sqlstate, message| Err(Stop::at(row, ExecError::data(sqlstate, message)));
        let num = cell(of, row)?;
        let digits = match num {
            Num::NaN => return refused("0A000", R::NAN),
            Num::Infinity | Num::NegInfinity => return refused("0A000", R::INFINITY),
            Num::Small { digits, scale } => {
                cut_short(digits, scale, 0, Cut::Half).map(|(digits, _)| digits)
            }
            Num::Big(_) => {
                value.load(num, of, &mut |limbs| pace.work(limbs))?;
                value.cut(0, Cut::Half)?;
                let size = value.whole(0).and_then(|size| i128::try_from(size).ok());
                let digits = size.map(|size| if value.negative { -size } else { size });
                digits.and_then(|digits| i64::try_from(digits).ok())
            }
        };
        let Some(int) = digits.and_then(|digits| R::try_from(digits).ok()) else {
            return refused("22003", R::RANGE);
        };
        call.out.cells_mut::<R>()?[row] = int;
    }
    Ok(())
}

/// PG 17 writes the number and reads it as the float's input function does.
fn to_float<R: Float>(call: &mut Call<'_>) -> Done {
    let of = &*call.args[0];
    let mut pace = Pace::new(call.cx);
    let mut text = List::new(&call.cx.account);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let num = cell(of, row)?;
        let mut one = || {
            if let Num::Small { digits, scale } = num
                && digits.unsigned_abs() >> R::PRECISION == 0
                && scale <= R::TENS
            {
                // Both are values of the type, so their quotient is rounded once.
                return Ok(R::near(digits as f64) / R::near(TENS[usize::from(scale)] as f64));
            }
            text.truncate(0);
            tell(num, of, |piece| {
                pace.work(piece.len())?;
                text.extend(piece.iter().copied())
            })?;
            let text = std::str::from_utf8(&text);
            float::parse::<R>(&mut pace, text.unwrap_or_default())
        };
        let value = one().map_err(|error| Stop::at(row, error))?;
        call.out.cells_mut::<R>()?[row] = value;
    }
    Ok(())
}

/// PG 17 takes the 6 or 15 digits that the type is sure to hold.
fn of_float<A: Float>(call: &mut Call<'_>) -> Done {
    let of = &*call.args[0];
    let mut work = Work::new(call);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let mut room = [0; 40];
        let text = float::written(of.cells::<A>()?[row * of.stride()], 0, &mut room);
        let text = std::str::from_utf8(text).unwrap_or_default();
        read(&mut work, call.out, row, text, -1).map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

/// The text of a value, in pieces.
fn tell(
    num: Num,
    of: &Vector,
    mut piece: impl FnMut(&[u8]) -> Result<(), ExecError>,
) -> Result<(), ExecError> {
    let mut small = [0; 20];
    let (negative, digits, scale) = match num {
        Num::NaN => return piece(b"NaN"),
        Num::Infinity => return piece(b"Infinity"),
        Num::NegInfinity => return piece(b"-Infinity"),
        Num::Small { digits, scale } => {
            let (mut left, mut from) = (digits.unsigned_abs(), small.len());
            while left > 0 {
                from -= 1;
                // Below 10.
                small[from] = (left % 10) as u8;
                left /= 10;
            }
            (digits < 0, &small[from..], usize::from(scale))
        }
        Num::Big(span) => {
            let big = Big::new(of.bytes(span)?)?;
            let scale = usize::try_from(big.scale).unwrap_or(0);
            (big.negative, big.digits, scale)
        }
    };
    if negative {
        piece(b"-")?;
    }
    fn letters(
        digits: &[u8],
        piece: &mut impl FnMut(&[u8]) -> Result<(), ExecError>,
    ) -> Result<(), ExecError> {
        for some in digits.chunks(64) {
            let mut text = [b'0'; 64];
            for (letter, digit) in text.iter_mut().zip(some) {
                *letter += digit;
            }
            piece(&text[..some.len()])?;
        }
        Ok(())
    }
    let before = digits.len().saturating_sub(scale);
    letters(
        if before == 0 { &[0] } else { &digits[..before] },
        &mut piece,
    )?;
    if scale == 0 {
        return Ok(());
    }
    piece(b".")?;
    let mut zeros = scale.saturating_sub(digits.len());
    while zeros > 0 {
        let some = zeros.min(64);
        letters(&[0; 64][..some], &mut piece)?;
        zeros -= some;
    }
    letters(&digits[before..], &mut piece)
}

fn output(call: &mut Call<'_>) -> Done {
    let of = &*call.args[0];
    let mut pace = Pace::new(call.cx);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let num = cell(of, row)?;
        let mut writer = call.out.writer();
        tell(num, of, |piece| {
            pace.work(piece.len())?;
            writer.push(piece)
        })?;
        writer.finish(row)?;
    }
    Ok(())
}

fn input(call: &mut Call<'_>) -> Done {
    let of = &*call.args[0];
    let mut work = Work::new(call);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let text = of.get_text(row)?;
        let done = read(&mut work, call.out, row, text, call.result.typmod);
        done.map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

/// Digits with single underscores between them, from `at` on: how many there are, and where they
/// end. None when an underscore has no digit behind it.
fn run_of(
    pace: &mut Pace<'_>,
    text: &[u8],
    mut at: usize,
    base: u32,
) -> Result<Option<(usize, usize)>, ExecError> {
    let digit = |at: usize| {
        text.get(at)
            .is_some_and(|byte| char::from(*byte).is_digit(base))
    };
    let mut count = 0;
    loop {
        if digit(at) {
            count += 1;
            at += 1;
            if count % 1024 == 0 {
                pace.work(1024)?;
            }
        } else if text.get(at) == Some(&b'_') {
            if !digit(at + 1) {
                return Ok(None);
            }
            at += 1;
        } else {
            return Ok(Some((count, at)));
        }
    }
}

/// PG 17 `numeric_in`: spaces, a sign, and a decimal number, a whole one in base 16, 8 or 2, or one
/// of the names. Between two digits there may be an underscore.
fn read(
    work: &mut Work<'_>,
    out: &mut Vector,
    row: usize,
    text: &str,
    typmod: i32,
) -> Result<(), ExecError> {
    let Work { pace, a, .. } = work;
    let account = &pace.cx.account;
    let invalid = || invalid(account, "numeric", text);
    let word = word(pace, text)?.as_bytes();
    let negative = word.first() == Some(&b'-');
    let signed = usize::from(matches!(word.first(), Some(b'+' | b'-')));
    let bare = &word[signed..];
    let first = bare.first().copied().unwrap_or_default();
    if !first.is_ascii_digit() && first != b'.' {
        let is = |name: &str| bare.eq_ignore_ascii_case(name.as_bytes());
        let num = if signed == 0 && is("nan") {
            Num::NaN
        } else if is("infinity") || is("inf") {
            infinity(if negative { -1 } else { 1 })
        } else {
            return Err(invalid());
        };
        return set(out, row, fit_other(num, typmod, account)?);
    }
    let base = match bare {
        [b'0', b'x' | b'X', ..] => 16,
        [b'0', b'o' | b'O', ..] => 8,
        [b'0', b'b' | b'B', ..] => 2,
        _ => 10,
    };
    let mut scale = 0;
    if base == 10 {
        let Some(number) = Written::new(pace, bare)? else {
            return Err(invalid());
        };
        let exponent = number.exponent.ok_or_else(overflow)?;
        if number.end < bare.len() {
            return Err(invalid());
        }
        let digits = bare[..number.digits]
            .iter()
            .filter(|byte| byte.is_ascii_digit());
        let digits = digits.map(|digit| digit - b'0');
        let after = number.after as i64;
        scale = (after - exponent).max(0);
        if number.count <= 18 && scale <= 18 && after >= exponent {
            let size = digits.fold(0, |all, digit| all * 10 + i64::from(digit));
            let size = if negative { -size } else { size };
            // It is no more than MOST_SCALE.
            if let Some((digits, scale)) = fit_short(size, scale as u16, typmod) {
                return set(out, row, Num::Small { digits, scale });
            }
            a.set_small(size, scale as u16)?;
        } else {
            let mut each = |limbs| pace.work(limbs);
            a.set_digits(digits, number.count, exponent - after, &mut each)?;
            a.settle(negative);
        }
    } else {
        let Some((count, end)) = run_of(pace, bare, 2, base)?.filter(|(count, _)| *count > 0)
        else {
            return Err(invalid());
        };
        a.clear();
        // As many digits at a time as a limb's worth.
        let (mut factor, mut some, mut left) = (1, 0, count);
        let digits = bare[2..end].iter();
        for digit in digits.filter_map(|byte| char::from(*byte).to_digit(base)) {
            (factor, some, left) = (factor * base, some * base + digit, left - 1);
            if factor >= 1 << 24 || left == 0 {
                pace.work(a.len())?;
                a.shift_in(factor, some)?;
                (factor, some) = (1, 0);
                if a.power().is_some_and(|power| power >= MOST_BEFORE) {
                    return Err(overflow());
                }
            }
        }
        a.settle(negative);
        if end < bare.len() {
            return Err(invalid());
        }
    }
    let scale = fit_long(a, scale, typmod, account)?;
    give(out, row, a, scale)
}

/// Where the parts of a decimal number without its sign are in a text.
struct Written {
    /// Where its digits end, the point among them.
    digits: usize,
    /// How many digits there are, and how many behind the point.
    count: usize,
    after: usize,
    /// None when PG 17 finds it too great to go on.
    exponent: Option<i64>,
    end: usize,
}

impl Written {
    /// The number at the start; none when it is not written as one.
    fn new(pace: &mut Pace<'_>, bare: &[u8]) -> Result<Option<Written>, ExecError> {
        // An underscore stands behind a digit.
        let Some((before, mut end)) = run_of(pace, bare, 0, 10)? else {
            return Ok(None);
        };
        let mut after = 0;
        if bare.get(end) == Some(&b'.') {
            if bare.get(end + 1) == Some(&b'_') {
                return Ok(None);
            }
            let Some(run) = run_of(pace, bare, end + 1, 10)? else {
                return Ok(None);
            };
            (after, end) = run;
        }
        if before + after == 0 {
            return Ok(None);
        }
        let mut number = Written {
            digits: end,
            count: before + after,
            after,
            exponent: Some(0),
            end,
        };
        if !matches!(bare.get(end), Some(b'e' | b'E')) {
            return Ok(Some(number));
        }
        let sign = matches!(bare.get(end + 1), Some(b'+' | b'-'));
        let start = end + 1 + usize::from(sign);
        if !bare.get(start).is_some_and(u8::is_ascii_digit) {
            return Ok(None);
        }
        let mut exponent = 0_i64;
        number.end = start;
        while let Some(byte) = bare.get(number.end) {
            pace.work(1)?;
            if byte.is_ascii_digit() {
                exponent = exponent * 10 + i64::from(byte - b'0');
                if exponent > i64::from(i32::MAX / 2) {
                    number.exponent = None;
                    return Ok(Some(number));
                }
            } else if *byte != b'_' {
                break;
            } else if !bare.get(number.end + 1).is_some_and(u8::is_ascii_digit) {
                return Ok(None);
            }
            number.end += 1;
        }
        let minus = bare.get(end + 1) == Some(&b'-');
        number.exponent = Some(if minus { -exponent } else { exponent });
        Ok(Some(number))
    }
}
