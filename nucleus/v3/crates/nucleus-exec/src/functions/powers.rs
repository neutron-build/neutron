//! `exp`, `ln`, `log` and `power` of numeric (PG 17 `numeric.c`, whose algorithms these are, under
//! the PostgreSQL licence).
//!
//! What they print is the end of a series whose steps are rounded, and in rare cases the last digit
//! depends on how. So the steps are 17.11's own: its digits of base 10,000, its scale for each step,
//! the two digits more that a product is computed to and the four of a quotient. The roots on the
//! way, and what is divided by a short number, are exact there, so any exact way gives the same.
//!
//! 17.11 estimates how long a result is in double precision. The sums and products of that are the
//! same on each machine, but a logarithm of the machine's library is not. [`log10`] tells how the
//! library's error is kept out.

use std::cmp::Ordering;
use std::io::Write;

use super::numeric::{cell, give, is_finite, set, sign_of};
use super::{Call, Function, Pace, Stop, zero};
use crate::decimal::{Cut, Decimal, PLACES, Room, overflow};
use crate::error::ExecError;
use crate::memory::List;
use crate::vector::{Num, Vector};

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(1481, "log10", 1, |c| {
        one(c, |s, a| s.log(&ten(s)?, a), log_10)
    }),
    Function::strict(1732, "exp", 1, |c| one(c, |s, a| s.exp_of(a), exp_infinite)),
    Function::strict(1733, "numeric_exp", 1, |c| {
        one(c, |s, a| s.exp_of(a), exp_infinite)
    }),
    Function::strict(1734, "ln", 1, |c| one(c, |s, a| s.ln_of(a), log_10)),
    Function::strict(1735, "numeric_ln", 1, |c| one(c, |s, a| s.ln_of(a), log_10)),
    Function::strict(1736, "log", 2, |c| {
        two(c, |s, a, b| s.log(a, b), log_infinite)
    }),
    Function::strict(1737, "numeric_log", 2, |c| {
        two(c, |s, a, b| s.log(a, b), log_infinite)
    }),
    Function::strict(1738, "pow", 2, |c| {
        two(c, |s, a, b| s.power(a, b), power_infinite)
    }),
    Function::strict(1739, "numeric_power", 2, |c| {
        two(c, |s, a, b| s.power(a, b), power_infinite)
    }),
    Function::strict(1741, "log", 1, |c| {
        one(c, |s, a| s.log(&ten(s)?, a), log_10)
    }),
    Function::strict(2169, "power", 2, |c| {
        two(c, |s, a, b| s.power(a, b), power_infinite)
    }),
];

type Done = Result<(), Stop>;
type Got = Result<Var, ExecError>;

/// The base of the digits here.
const BASE: u32 = 10_000;
/// The digits that count which a result has at least.
const SIGNIFICANT: i64 = 16;
/// The most digits behind the point that a result has.
const MOST_SCALE: i64 = 1000;
/// The highest weight of the format.
const MOST_WEIGHT: i64 = 32_767;
/// The logarithm to the base 10 of e, as 17.11 writes it: its last bits are others than the constant's
/// of the library, and so are those of the next two.
#[allow(clippy::approx_constant)]
const LOG10_E: f64 = 0.434_294_481_903_252;
/// That of 2.
#[allow(clippy::approx_constant)]
const LOG10_2: f64 = 0.301_029_995_663_981;
/// The natural logarithm of 10.
#[allow(clippy::approx_constant)]
const LN_10: f64 = 2.302_585_092_994_046;

#[cold]
fn not_positive(sign: i8) -> ExecError {
    ExecError::data(
        "2201E",
        if sign == 0 {
            "cannot take logarithm of zero"
        } else {
            "cannot take logarithm of a negative number"
        },
    )
}

#[cold]
fn zero_to_negative() -> ExecError {
    let message = "zero raised to a negative power is undefined";
    ExecError::data("2201F", message)
}

#[cold]
fn complex() -> ExecError {
    let message = "a negative number raised to a non-integer power yields a complex result";
    ExecError::data("2201F", message)
}

/// PG 17's `NumericVar`: `± Σ digits[i] × 10,000^(weight - i)`, printed with `scale` digits behind
/// the point. Neither the first digit nor the last is 0; zero has none, the weight 0 and no minus.
#[derive(Debug)]
struct Var {
    negative: bool,
    digits: List<u16>,
    weight: i64,
    scale: i64,
}

impl Var {
    fn is_zero(&self) -> bool {
        self.digits.is_empty()
    }

    /// Whether it has no digit behind the point that is not 0.
    fn is_whole(&self) -> bool {
        self.digits.len() as i64 <= self.weight + 1
    }

    /// Of a whole number: whether it is odd.
    fn is_odd(&self) -> bool {
        self.digits.len() as i64 == self.weight + 1
            && self.digits.last().is_some_and(|d| d % 2 == 1)
    }

    fn is_one(&self) -> bool {
        self.digits[..] == [1] && self.weight == 0 && !self.negative
    }

    /// The digit of this weight.
    fn at(&self, weight: i64) -> u32 {
        let at = usize::try_from(self.weight - weight).ok();
        at.and_then(|at| self.digits.get(at))
            .map_or(0, |digit| u32::from(*digit))
    }

    /// The order without the signs, to a number of these digits and this weight.
    fn cmp_size(&self, digits: &[u16], weight: i64) -> Ordering {
        // Digits that end before others are followed by zeros, and those by one that is not 0.
        let sizes = self.is_zero().cmp(&digits.is_empty()).reverse();
        sizes
            .then(self.weight.cmp(&weight))
            .then_with(|| self.digits[..].cmp(digits))
    }

    /// The nearest double, as `strtod` reads it from the text.
    fn near(&self) -> f64 {
        /// More digits than any double needs to be told from its neighbours.
        const MOST: usize = 200;
        let mut text = [0; 4 * MOST + 24];
        let mut left = &mut text[..];
        let used = self.digits.len().min(MOST);
        let mut power = (self.weight + 1 - used as i64) * 4;
        // The room is enough, and nothing else fails.
        let mut done = Ok(());
        for digit in &self.digits[..used] {
            done = done.and(write!(left, "{digit:04}"));
        }
        if used < self.digits.len() {
            // Something is behind these.
            done = done.and(write!(left, "1"));
            power -= 1;
        }
        done = done.and(write!(left, "e{power}"));
        let end = left.len();
        let text = &text[..text.len() - end];
        let size = std::str::from_utf8(text)
            .ok()
            .filter(|_| done.is_ok() && used > 0);
        let size = size.and_then(|text| text.parse().ok()).unwrap_or(0.0);
        if self.negative { -size } else { size }
    }
}

fn ten(steps: &Steps<'_>) -> Got {
    steps.var(&[10], 0, 0)
}

/// The scale of a result of so many digits before the point, and no less than those of what it is
/// made from.
fn scale_for(before: i64, a: i64, b: i64) -> i64 {
    (SIGNIFICANT - before).max(a).max(b).clamp(0, MOST_SCALE)
}

/// What the numbers of one call are computed with.
struct Steps<'a> {
    pace: Pace<'a>,
    /// The digits of a result before they are rounded.
    sums: List<u32>,
    /// For the roots.
    decimals: [Decimal; 2],
    wide: List<u64>,
    room: Room,
}

impl<'a> Steps<'a> {
    fn new(call: &Call<'a>) -> Steps<'a> {
        let account = &call.cx.account;
        Steps {
            pace: Pace::new(call.cx),
            sums: List::new(account),
            decimals: [Decimal::new(account), Decimal::new(account)],
            wide: List::new(account),
            room: Room::new(account),
        }
    }

    fn var(&self, digits: &[u16], weight: i64, scale: i64) -> Got {
        Ok(Var {
            negative: false,
            digits: List::of(digits.iter().copied(), &self.pace.cx.account)?,
            weight: if digits.is_empty() { 0 } else { weight },
            scale,
        })
    }

    /// The same with another scale, and nothing rounded.
    fn copy(&self, of: &Var, scale: i64) -> Got {
        let mut copy = self.var(&of.digits, of.weight, scale)?;
        copy.negative = of.negative;
        Ok(copy)
    }

    fn load(&mut self, num: Num, of: &Vector) -> Got {
        let Steps {
            pace,
            decimals: [value, _],
            ..
        } = self;
        let scale = value.load(num, of, &mut |limbs| pace.work(limbs))?;
        self.of_decimal(0, scale)
    }

    fn of_decimal(&self, which: usize, scale: i64) -> Got {
        let value = &self.decimals[which];
        let mut digits = List::new(&self.pace.cx.account);
        let (count, fours) = value.fours();
        digits.room(count)?;
        for four in fours {
            digits.push(four)?;
        }
        Ok(Var {
            negative: value.negative,
            digits,
            weight: value.leading().0,
            scale,
        })
    }

    /// So many zeros in `sums`.
    fn clear(&mut self, count: usize) -> Result<(), ExecError> {
        self.pace.work(count)?;
        self.sums.truncate(0);
        self.sums.extend(std::iter::repeat_n(0, count))
    }

    /// The number whose digits are in `sums`, the first of this weight.
    #[allow(clippy::cast_possible_truncation)] // Below 10,000.
    fn made(&self, negative: bool, weight: i64, scale: i64) -> Got {
        let sums = &self.sums[..];
        let from = sums.iter().take_while(|digit| **digit == 0).count();
        let to = sums
            .iter()
            .rposition(|digit| *digit != 0)
            .map_or(from, |last| last + 1);
        let digits = sums[from..to].iter().map(|digit| *digit as u16);
        let digits = List::of(digits, &self.pace.cx.account)?;
        let zero = digits.is_empty();
        Ok(Var {
            negative: negative && !zero,
            digits,
            weight: if zero { 0 } else { weight - from as i64 },
            scale,
        })
    }

    /// The same, rounded to that scale: PG 17 `round_var`, which looks at one digit alone.
    #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)] // From 0 to 3.
    fn rounded(&mut self, negative: bool, weight: i64, scale: i64) -> Got {
        // The decimal digits that stay.
        let stay = (weight + 1) * 4 + scale;
        let Ok(stay) = usize::try_from(stay) else {
            return self.var(&[], 0, scale);
        };
        let (keep, part) = (stay.div_ceil(4), stay % 4);
        if keep > self.sums.len() || keep == self.sums.len() && part == 0 {
            return self.made(negative, weight, scale);
        }
        let mut at = keep;
        let mut carry = if part == 0 {
            self.sums[keep] >= BASE / 2
        } else {
            at -= 1;
            let ten = 10_u32.pow(4 - part as u32);
            let extra = self.sums[at] % ten;
            self.sums[at] -= extra;
            if extra >= ten / 2 {
                self.sums[at] += ten;
            }
            self.sums[at] >= BASE
        };
        if part > 0 && carry {
            self.sums[at] -= BASE;
        }
        self.sums.truncate(keep);
        while carry && at > 0 {
            at -= 1;
            self.sums[at] += 1;
            carry = self.sums[at] == BASE;
            if carry {
                self.sums[at] = 0;
            }
        }
        if carry {
            // All that stayed were nines.
            let mut one = self.var(&[1], weight + 1, scale)?;
            one.negative = negative;
            return Ok(one);
        }
        self.made(negative, weight, scale)
    }

    fn round(&mut self, of: &Var, scale: i64) -> Got {
        self.sums.truncate(0);
        self.sums
            .extend(of.digits.iter().map(|digit| u32::from(*digit)))?;
        self.rounded(of.negative, of.weight, scale)
    }

    /// `a + b`, or `a - b`: exact.
    fn sum(&mut self, a: &Var, b: &Var, minus: bool) -> Got {
        let other = b.negative != minus;
        let adds = a.negative == other;
        let (a, b, negative) = if adds || a.cmp_size(&b.digits, b.weight).is_ge() {
            (a, b, a.negative)
        } else {
            (b, a, other)
        };
        let top = a.weight.max(b.weight) + 1;
        let end = |of: &Var| of.weight + 1 - of.digits.len() as i64;
        let count = usize::try_from(top + 1 - end(a).min(end(b))).unwrap_or(0);
        self.clear(count)?;
        let mut carry = 0;
        for (at, sum) in self.sums.iter_mut().enumerate().rev() {
            let weight = top - at as i64;
            let (x, y) = (a.at(weight), b.at(weight) + carry);
            *sum = if adds { x + y } else { x + BASE - y };
            carry = u32::from((*sum >= BASE) == adds);
            if *sum >= BASE {
                *sum -= BASE;
            }
        }
        self.made(negative, top, a.scale.max(b.scale))
    }

    /// PG 17 `mul_var`: `a × b` rounded to that scale, from two digits more than it takes. What
    /// comes from still lower ones is not carried to these.
    fn product(&mut self, a: &Var, b: &Var, scale: i64) -> Got {
        /// The digits more.
        const GUARD: i64 = 2;
        /// So many times `BASE - 1` squared, and what a carry leaves, fit a u32.
        const FULL: u32 = (u32::MAX - u32::MAX / BASE) / (BASE - 1);
        let (a, b) = if a.digits.len() > b.digits.len() {
            (b, a)
        } else {
            (a, b)
        };
        // The first two places take the carries.
        let weight = a.weight + b.weight + 2;
        let most = weight + 1 + (scale + 3) / 4 + GUARD;
        let count = usize::try_from(most)
            .unwrap_or(0)
            .min(a.digits.len() + b.digits.len() + 1);
        if a.is_zero() || b.is_zero() || count < 3 {
            return self.var(&[], 0, scale);
        }
        self.clear(count)?;
        let mut full = 0;
        for (at, x) in a.digits.iter().enumerate().take(count - 2).rev() {
            let x = u32::from(*x);
            full += x;
            if full > FULL {
                carried(&mut self.sums);
                full = 1 + x;
            }
            self.pace.work(b.digits.len())?;
            for (sum, y) in self.sums[at + 2..].iter_mut().zip(b.digits.iter()) {
                *sum += x * u32::from(*y);
            }
        }
        carried(&mut self.sums);
        self.rounded(a.negative != b.negative, weight, scale)
    }

    /// `a ÷ by × 10,000^-weight`, rounded to that scale: PG 17 `div_var_int`. `by` is not 0, and at
    /// most 10^16.
    fn over(&mut self, a: &Var, (by, weight): (u64, i64), scale: i64) -> Got {
        let weight = a.weight - weight;
        // One digit more, to round by.
        let count = (weight + 1 + (scale + 3) / 4).max(1) + 1;
        if a.is_zero() {
            return self.var(&[], 0, scale);
        }
        self.clear(usize::try_from(count).unwrap_or(0))?;
        let digits = a.digits.iter().copied().chain(std::iter::repeat(0));
        if by <= u64::MAX / u64::from(BASE) {
            let mut left = 0;
            for (sum, digit) in self.sums.iter_mut().zip(digits) {
                left = left * u64::from(BASE) + u64::from(digit);
                // What was left is below `by`.
                (*sum, left) = ((left / by) as u32, left % by);
            }
        } else {
            let (mut left, by) = (0, u128::from(by));
            for (sum, digit) in self.sums.iter_mut().zip(digits) {
                left = left * u128::from(BASE) + u128::from(digit);
                (*sum, left) = ((left / by) as u32, left % by);
            }
        }
        self.rounded(a.negative, weight, scale)
    }

    /// PG 17 `div_var_fast`: `a ÷ b` rounded to that scale. Each digit is guessed in double
    /// precision and at most one off, which a carry puts right in the end; the last ones, four more
    /// than the scale takes, stay as they were guessed.
    #[allow(clippy::cast_possible_truncation)] // As 17.11 does.
    fn quotient(&mut self, a: &Var, b: &Var, scale: i64) -> Got {
        /// The digits more.
        const GUARD: i64 = 4;
        const NBASE: i32 = BASE as i32;
        const FULL: i32 = (i32::MAX - i32::MAX / NBASE - 1) / (NBASE - 1);
        let size = b.digits.len();
        if size <= 4 {
            let by = b
                .digits
                .iter()
                .fold(0, |all, digit| all * u64::from(BASE) + u64::from(*digit));
            if by == 0 {
                return Err(zero());
            }
            let mut quotient = self.over(a, (by, b.weight + 1 - size as i64), scale)?;
            quotient.negative = a.negative != b.negative && !quotient.is_zero();
            return Ok(quotient);
        }
        if a.is_zero() {
            return self.var(&[], 0, scale);
        }
        let weight = a.weight - b.weight + 1;
        let count = (weight + 1 + (scale + 3) / 4).max(0) + GUARD;
        let count = usize::try_from(count).unwrap_or(0);
        self.pace.work(count)?;
        let mut left: List<i32> = List::new(&self.pace.cx.account);
        left.extend(std::iter::repeat_n(0, count + 1))?;
        for (left, digit) in left[1..].iter_mut().zip(a.digits.iter()) {
            *left = i32::from(*digit);
        }
        let first = |of: &dyn Fn(usize) -> f64| {
            (1..4).fold(of(0), |all, at| all * f64::from(BASE) + of(at))
        };
        let inverse = 1.0 / first(&|at| f64::from(b.digits[at]));
        let guess = |left: &[i32]| {
            let over = first(&|at| left.get(at).copied().map_or(0.0, f64::from));
            // Toward zero, and one less below it.
            let digit = over * inverse;
            digit as i32 - i32::from(digit < 0.0)
        };
        // What no digit behind the first is greater than, in units of BASE - 1.
        let mut full = 1;
        for at in 0..count {
            let mut digit = guess(&left[at..]);
            if digit != 0 {
                full += digit.abs();
                if full > FULL {
                    let mut carry = 0;
                    let end = (at + size - 2).min(count);
                    for left in left[at + 1..=end].iter_mut().rev() {
                        (*left, carry) = split(*left + carry);
                    }
                    left[at] += carry;
                    digit = guess(&left[at..]);
                    full = 1 + digit.abs();
                }
                self.pace.work(size)?;
                let by = i32::from(digit as i16);
                for (left, digit) in left[at..].iter_mut().zip(b.digits.iter()) {
                    *left = left.wrapping_sub(by.wrapping_mul(i32::from(*digit)));
                }
            }
            left[at + 1] = left[at + 1].wrapping_add(left[at].wrapping_mul(NBASE));
            left[at] = digit;
        }
        left[count] = guess(&left[count..]);
        self.clear(count + 1)?;
        let mut carry = 0;
        for (sum, left) in self.sums.iter_mut().zip(left.iter()).rev() {
            let (digit, over) = split(*left + carry);
            carry = over;
            *sum = digit.unsigned_abs();
        }
        self.rounded(a.negative != b.negative, weight, scale)
    }

    /// PG 17 `sqrt_var`; the scale may be below 0.
    fn root(&mut self, a: &Var, scale: i64) -> Got {
        let Steps {
            pace,
            decimals: [of, root],
            wide,
            room,
            ..
        } = self;
        of.set_fours(&a.digits, a.weight)?;
        let lowest = (-scale - 1).div_euclid(PLACES);
        root.root(of, lowest, (wide, room), &mut |limbs| pace.work(limbs))?;
        root.cut(-scale, Cut::Half)?;
        self.of_decimal(1, scale)
    }

    fn exp_of(&mut self, a: &Var) -> Got {
        // The digits before the point, as far as they matter.
        let before = (a.near() * LOG10_E).clamp(-2000.0, 2000.0) as i64;
        self.exp(a, scale_for(before, a.scale, 0))
    }

    /// PG 17 `exp_var`: the series of a 2^n-th of the exponent, squared n times.
    #[allow(clippy::cast_possible_truncation)] // As 17.11 does.
    fn exp(&mut self, a: &Var, scale: i64) -> Got {
        let mut size = a.near();
        if size.abs() >= 6000.0 {
            if size > 0.0 {
                return Err(overflow());
            }
            return self.var(&[], 0, scale);
        }
        let before = (size * LOG10_E) as i64;
        let mut halves = 0;
        while size.abs() > 0.01 {
            halves += 1;
            size /= 2.0;
        }
        let x = if halves > 0 {
            self.over(a, (1 << halves, 0), a.scale + halves)?
        } else {
            self.copy(a, a.scale)?
        };
        let digits = 1 + before + scale + (halves as f64 * LOG10_2) as i64;
        let digits = digits.max(0) + 8;
        let step = digits - 1;
        let one = self.var(&[1], 0, 0)?;
        let mut result = self.sum(&one, &x, false)?;
        let mut item = self.product(&x, &x, step)?;
        let mut nth = 2;
        item = self.over(&item, (nth, 0), step)?;
        while !item.is_zero() {
            result = self.sum(&result, &item, false)?;
            item = self.product(&item, &x, step)?;
            nth += 1;
            item = self.over(&item, (nth, 0), step)?;
        }
        for _ in 0..halves {
            let step = (digits - result.weight * 2 * 4).max(0);
            result = self.product(&result, &result, step)?;
        }
        self.round(&result, scale)
    }

    /// PG 17 `estimate_ln_dweight`: the power of ten of the first digit of `a`'s logarithm, about.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // Below 10^6.
    fn ln_power(&mut self, a: &Var) -> Result<i64, ExecError> {
        if a.negative || a.is_zero() {
            return Ok(0);
        }
        if a.cmp_size(&[9000], -1).is_ge() && a.cmp_size(&[1, 1000], 0).is_le() {
            // Near 1 it is what is more than 1.
            let one = self.var(&[1], 0, 0)?;
            let more = self.sum(a, &one, true)?;
            let first = more.digits.first().map_or(0, |digit| digit.ilog10());
            return Ok(more.weight * 4 + i64::from(first));
        }
        let (mut digits, mut power) = (f64::from(a.digits[0]), a.weight * 4);
        if let Some(second) = a.digits.get(1) {
            digits = digits * f64::from(BASE) + f64::from(*second);
            power -= 4;
        }
        // No two digits and power come nearer to a power of ten than 10^-9, so the last bits of
        // the library's logarithm do not matter.
        let size = (digits.ln() + power as f64 * LN_10).abs();
        // It is above 0.09.
        Ok(if size >= 1.0 {
            i64::from((size as u64).ilog10())
        } else {
            -i64::from(size <= 0.1)
        })
    }

    fn ln_of(&mut self, a: &Var) -> Got {
        let before = self.ln_power(a)?;
        self.ln(a, scale_for(before, a.scale, 0))
    }

    /// PG 17 `ln_var`: roots until the number is near 1, then the series of the area tangent.
    #[allow(clippy::cast_possible_truncation)] // As 17.11 does.
    fn ln(&mut self, a: &Var, scale: i64) -> Got {
        if a.is_zero() || a.negative {
            return Err(not_positive(-i8::from(a.negative)));
        }
        let mut x = self.copy(a, a.scale)?;
        // At most 2^21: the longest number has 131,072 digits before the point or 16,383 behind it.
        let (mut factor, mut roots) = (2_u32, 0);
        while x.cmp_size(&[9000], -1).is_le() || x.cmp_size(&[1, 1000], 0).is_ge() {
            x = self.root(&x, scale - x.weight * 4 / 2 + 8)?;
            factor *= 2;
            roots += 1;
        }
        let step = scale + ((roots + 1) as f64 * LOG10_2) as i64 + 8;
        let one = self.var(&[1], 0, 0)?;
        let (less, more) = (self.sum(&x, &one, true)?, self.sum(&x, &one, false)?);
        let mut result = self.quotient(&less, &more, step)?;
        let square = self.product(&result, &result, step)?;
        let mut item = self.copy(&result, step)?;
        let mut nth = 1;
        loop {
            nth += 2;
            item = self.product(&item, &square, step)?;
            let some = self.over(&item, (nth, 0), step)?;
            if some.is_zero() {
                break;
            }
            result = self.sum(&result, &some, false)?;
            if some.weight < result.weight - step * 2 / 4 {
                break;
            }
        }
        let digits = [factor / (BASE * BASE), factor / BASE % BASE, factor % BASE];
        self.sums.truncate(0);
        self.sums.extend(digits)?;
        let factor = self.made(false, 2, 0)?;
        self.product(&result, &factor, scale)
    }

    /// PG 17 `log_var`: `log(base, a)`.
    fn log(&mut self, base: &Var, a: &Var) -> Got {
        let (under, over) = (self.ln_power(base)?, self.ln_power(a)?);
        let before = over - under;
        let scale = scale_for(before, base.scale, a.scale);
        let under = self.ln(base, (scale + before - under + 8).max(0))?;
        let over = self.ln(a, (scale + before - over + 8).max(0))?;
        self.quotient(&over, &under, scale)
    }

    /// PG 17 `numeric_power` of finite numbers, and its `power_var`.
    #[allow(clippy::cast_possible_truncation)] // As 17.11 does.
    fn power(&mut self, base: &Var, exponent: &Var) -> Got {
        if base.is_zero() && exponent.negative {
            return Err(zero_to_negative());
        }
        if exponent.is_whole() && exponent.weight < 4 {
            let whole = (0..=exponent.weight.max(0)).rev();
            let size = whole.fold(0, |all, weight| {
                all * i64::from(BASE) + i64::from(exponent.at(weight))
            });
            let whole = if exponent.negative { -size } else { size };
            if let Ok(whole) = i32::try_from(whole) {
                return self.power_whole(base, whole, exponent.scale);
            }
        }
        if base.is_zero() {
            return self.var(&[], 0, SIGNIFICANT);
        }
        if base.negative && !exponent.is_whole() {
            return Err(complex());
        }
        let size = self.var(&base.digits, base.weight, base.scale)?;
        let power = self.ln_power(&size)?;
        // Eight digits of the result's logarithm say how long it is.
        let step = (8 - power).max(0);
        let ln = self.ln(&size, step)?;
        let before = self.product(&ln, exponent, step)?.near();
        // A little more than what is an overflow for sure.
        if before.abs() > 2000.0 * 3.01 {
            if before > 0.0 {
                return Err(overflow());
            }
            return self.var(&[], 0, MOST_SCALE);
        }
        let before = (before * LOG10_E) as i64;
        let scale = scale_for(before, base.scale, exponent.scale);
        let step = ((scale + before).max(0) - power + 8).max(0);
        let ln = self.ln(&size, step)?;
        let ln = self.product(&ln, exponent, step)?;
        let mut result = self.exp(&ln, scale)?;
        result.negative = base.negative && exponent.is_odd() && !result.is_zero();
        Ok(result)
    }

    /// PG 17 `power_var_int`: squares and products, each to as many digits as the result takes.
    #[allow(clippy::cast_possible_truncation)] // As 17.11 does.
    fn power_whole(&mut self, base: &Var, exponent: i32, scale: i64) -> Got {
        let before = match self.power_before(base, exponent)? {
            Before::Digits(before) => before,
            Before::TooMany => return Err(overflow()),
            Before::None => return self.var(&[], 0, MOST_SCALE),
        };
        let scale = scale_for(before, base.scale, scale);
        match exponent {
            0 => return self.var(&[1], 0, scale),
            1 => return self.round(base, scale),
            -1 => return self.inverse(base, scale),
            2 => return self.product(base, base, scale),
            _ => {}
        }
        if base.is_zero() {
            return self.var(&[], 0, scale);
        }
        let mut left = exponent.unsigned_abs();
        // No whole number's logarithm is so near to a whole number that the library decides it.
        let digits = 1 + scale + before + f64::from(left).ln() as i64 + 8;
        let mut power = self.copy(base, base.scale)?;
        let mut result = if left % 2 == 1 {
            self.copy(base, base.scale)?
        } else {
            self.var(&[1], 0, 0)?
        };
        left /= 2;
        while left > 0 {
            let step = (digits - 2 * power.weight * 4).min(2 * power.scale).max(0);
            power = self.product(&power, &power, step)?;
            if left % 2 == 1 {
                let step = digits - (power.weight + result.weight) * 4;
                let step = step.min(power.scale + result.scale).max(0);
                result = self.product(&power, &result, step)?;
            }
            if power.weight > MOST_WEIGHT || result.weight > MOST_WEIGHT {
                if exponent > 0 {
                    return Err(overflow());
                }
                return self.var(&[], 0, scale);
            }
            left /= 2;
        }
        if exponent < 0 {
            let one = self.var(&[1], 0, 0)?;
            return self.quotient(&one, &result, scale);
        }
        self.round(&result, scale)
    }

    /// `1 ÷ a`, exact but for the rounding.
    fn inverse(&mut self, a: &Var, scale: i64) -> Got {
        if a.is_zero() {
            return Err(zero());
        }
        let account = &self.pace.cx.account;
        let (mut one, mut rest) = (Decimal::new(account), Decimal::new(account));
        one.set_small(1, 0)?;
        let Steps {
            pace,
            decimals: [of, quotient],
            room,
            ..
        } = self;
        of.set_fours(&a.digits, a.weight)?;
        of.settle(a.negative);
        let work = &mut |limbs| pace.work(limbs);
        super::numeric::quotient(
            quotient,
            &mut rest,
            (&one, of),
            (scale, Cut::Half),
            room,
            work,
        )?;
        self.of_decimal(1, scale)
    }

    /// How many digits a whole power has before the point, about.
    #[allow(clippy::cast_possible_truncation)] // As 17.11 does.
    fn power_before(&mut self, base: &Var, exponent: i32) -> Result<Before, ExecError> {
        let decided = |digits: f64| {
            if digits > 131_072.0 {
                Before::TooMany
            } else if digits + 1.0 < -1000.0 {
                Before::None
            } else {
                Before::Digits(digits as i64)
            }
        };
        if base.is_zero() {
            return Ok(Before::Digits(0));
        }
        let first = &base.digits[..base.digits.len().min(4)];
        let digits = first
            .iter()
            .fold(0.0, |all, digit| all * f64::from(BASE) + f64::from(*digit));
        let power = (base.weight + 1 - first.len() as i64) * 4;
        let of = |log: f64| decided(f64::from(exponent) * (log + power as f64));
        if let Some(log) = whole_log10(digits) {
            return Ok(of(log));
        }
        // Any library's logarithm is within this of the true one, and most are far from an edge.
        let near = digits.log10();
        let (low, high) = (of(near - 1e-13), of(near + 1e-13));
        if low == high {
            return Ok(low);
        }
        Ok(of(self.log10(digits)?))
    }

    /// `log10` of a whole number below 10^17 as glibc computes it for 17.11 (`e_log10.c`): from the
    /// natural logarithm of its first 53 bits, which is the nearest double here.
    fn log10(&mut self, digits: f64) -> Result<f64, ExecError> {
        const LN_INVERSE: f64 = f64::from_bits(0x3fdb_cb7b_1526_e50e);
        const LOG10_2_HIGH: f64 = f64::from_bits(0x3fd3_4413_509f_6000);
        const LOG10_2_LOW: f64 = f64::from_bits(0x3d59_fef3_11f1_2b36);
        /// Digits enough for the nearest double of the logarithm of any double but 1.
        const DIGITS: i64 = 56;
        let whole = digits as u64;
        let power = whole.checked_ilog2().unwrap_or(0);
        let mut rest = whole;
        self.sums.truncate(0);
        self.sums.extend([0; 5])?;
        for digit in self.sums.iter_mut().rev() {
            (*digit, rest) = ((rest % u64::from(BASE)) as u32, rest / u64::from(BASE));
        }
        let whole = self.made(false, 4, 0)?;
        let first = self.over(&whole, (1 << power, 0), DIGITS)?;
        let ln = self.ln(&first, DIGITS)?.near();
        let power = f64::from(power);
        Ok(power * LOG10_2_LOW + LN_INVERSE * ln + power * LOG10_2_HIGH)
    }
}

/// What is known of a power before it is computed.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Before {
    /// So many digits before the point.
    Digits(i64),
    /// More than the format has.
    TooMany,
    /// Zeros alone, and a thousand more behind it.
    None,
}

/// `log10` of a power of ten below 10^17, which glibc gives as the whole number that it is.
fn whole_log10(digits: f64) -> Option<f64> {
    let whole = digits as u64;
    let log = whole.checked_ilog10()?;
    (10_u64.pow(log) == whole).then_some(f64::from(log))
}

/// Each digit below the base, and what is above it carried to the one before.
fn carried(sums: &mut [u32]) {
    let mut carry = 0;
    for sum in sums.iter_mut().rev() {
        *sum += carry;
        carry = *sum / BASE;
        *sum %= BASE;
    }
}

/// A digit from 0 to below the base, and what is carried.
fn split(sum: i32) -> (i32, i32) {
    let base = BASE.cast_signed();
    (sum.rem_euclid(base), sum.div_euclid(base))
}

fn store(out: &mut Vector, row: usize, value: &Var, room: &mut Decimal) -> Result<(), ExecError> {
    room.set_fours(&value.digits, value.weight)?;
    room.settle(value.negative);
    give(out, row, room, value.scale)
}

/// A kernel of one numeric: `finite` of its digits, `other` of NaN and the infinities.
fn one(
    call: &mut Call<'_>,
    finite: impl Fn(&mut Steps<'_>, &Var) -> Got,
    other: fn(Num) -> Result<Num, ExecError>,
) -> Done {
    let of = &*call.args[0];
    let mut steps = Steps::new(call);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let mut one = || {
            let num = cell(of, row)?;
            if !is_finite(num) {
                return set(call.out, row, other(num)?);
            }
            let value = steps.load(num, of)?;
            let result = finite(&mut steps, &value)?;
            store(call.out, row, &result, &mut steps.decimals[0])
        };
        one().map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

/// A number and its sign, and its digits when it is finite.
struct Side {
    num: Num,
    sign: i8,
    finite: Option<Var>,
}

/// The same of two, where `other` has at least one that is not finite.
fn two(
    call: &mut Call<'_>,
    finite: fn(&mut Steps<'_>, &Var, &Var) -> Got,
    other: fn(&Side, &Side) -> Result<Num, ExecError>,
) -> Done {
    let sides = (&*call.args[0], &*call.args[1]);
    let mut steps = Steps::new(call);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let mut one = || {
            let mut side = |of: &Vector| -> Result<Side, ExecError> {
                let num = cell(of, row)?;
                let finite = is_finite(num).then(|| steps.load(num, of));
                Ok(Side {
                    num,
                    sign: sign_of(num, of)?,
                    finite: finite.transpose()?,
                })
            };
            let (a, b) = (side(sides.0)?, side(sides.1)?);
            let (Some(x), Some(y)) = (&a.finite, &b.finite) else {
                return set(call.out, row, other(&a, &b)?);
            };
            let result = finite(&mut steps, x, y)?;
            store(call.out, row, &result, &mut steps.decimals[0])
        };
        one().map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

const ZERO: Num = Num::Small {
    digits: 0,
    scale: 0,
};
const ONE: Num = Num::Small {
    digits: 1,
    scale: 0,
};

#[allow(clippy::unnecessary_wraps)] // As `one` takes it.
fn exp_infinite(num: Num) -> Result<Num, ExecError> {
    Ok(if num == Num::NegInfinity { ZERO } else { num })
}

fn log_10(num: Num) -> Result<Num, ExecError> {
    if num == Num::NegInfinity {
        return Err(not_positive(-1));
    }
    Ok(num)
}

fn log_infinite(base: &Side, a: &Side) -> Result<Num, ExecError> {
    if base.num == Num::NaN || a.num == Num::NaN {
        return Ok(Num::NaN);
    }
    let least = base.sign.min(a.sign);
    if least <= 0 {
        return Err(not_positive(least));
    }
    Ok(match (base.num, a.num) {
        (Num::Infinity, Num::Infinity) => Num::NaN,
        (Num::Infinity, _) => ZERO,
        _ => Num::Infinity,
    })
}

/// POSIX's `pow`, but that an error of a finite number is one here.
fn power_infinite(base: &Side, exponent: &Side) -> Result<Num, ExecError> {
    let is = |side: &Side, f: fn(&Var) -> bool| side.finite.as_ref().is_some_and(f);
    if base.num == Num::NaN {
        return Ok(if is(exponent, Var::is_zero) {
            ONE
        } else {
            Num::NaN
        });
    }
    if exponent.num == Num::NaN {
        return Ok(if is(base, Var::is_one) { ONE } else { Num::NaN });
    }
    if base.sign == 0 && exponent.sign < 0 {
        return Err(zero_to_negative());
    }
    if base.sign < 0 && is(exponent, |exponent| !exponent.is_whole()) {
        return Err(complex());
    }
    if is(base, Var::is_one) || exponent.sign == 0 {
        return Ok(ONE);
    }
    if base.sign == 0 {
        return Ok(ZERO);
    }
    let grows = match &base.finite {
        // The exponent is an infinity then.
        Some(base) => match base.cmp_size(&[1], 0) {
            Ordering::Equal => return Ok(ONE),
            order => order.is_gt() == (exponent.sign > 0),
        },
        None => exponent.sign > 0,
    };
    Ok(if !grows {
        ZERO
    } else if base.sign < 0 && is(exponent, Var::is_odd) {
        Num::NegInfinity
    } else {
        Num::Infinity
    })
}
