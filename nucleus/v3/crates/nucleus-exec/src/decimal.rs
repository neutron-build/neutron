//! The exact arithmetic of numeric's finite values (PG 17 `numeric.c`, its `NumericVar`).
//!
//! Invariants owned:
//! - **N1** — a [`Decimal`] is `± Σ limbs[i] × 10^(8 × (low + i))`, each limb below 10^8. Its
//!   limbs stand on the point as PG 17's digits of base 10,000 do, two of them in one, so what
//!   PG 17 derives from its first digit and weight is read off here ([`Decimal::leading`]).
//! - **N2** — zero has no limb and is not negative; any other number has neither a highest nor a
//!   lowest limb of 0.
//! - **N3** — nothing is rounded but by [`Decimal::cut`], and [`Decimal::divide`] says how far it
//!   goes. The display scale is the caller's.
//! - Whatever grows with the digits is charged (M1 of [`crate::memory`]), and a loop over them says
//!   to `work` how many limbs it is about to go through (F5 of [`crate::functions`]).

use std::cmp::Ordering;
use std::sync::Arc;

use crate::error::ExecError;
use crate::memory::{Account, List};
use crate::vector::{Num, Vector};

/// A limb's base.
pub const BASE: u32 = 100_000_000;
/// How many digits a limb has.
pub const PLACES: i64 = 8;
/// The most digits before the point that PG 17's format holds.
pub const MOST_BEFORE: i64 = 131_072;
/// The most digits behind it.
pub const MOST_SCALE: i64 = 16_383;

/// Ten to a power below 20.
pub const TENS: [u64; 20] = {
    let mut tens = [1; 20];
    let mut at = 1;
    while at < 20 {
        tens[at] = tens[at - 1] * 10;
        at += 1;
    }
    tens
};

const WIDE: u64 = BASE as u64;

/// 22003.
#[cold]
pub fn overflow() -> ExecError {
    ExecError::data("22003", "value overflows numeric format")
}

fn broken() -> ExecError {
    ExecError::Internal("a numeric whose bytes are no digits")
}

/// Ten to the place that an exponent has in its limb, and the limb.
#[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)] // From 0 to 7.
fn place(exponent: i64) -> (i64, u32) {
    let within = exponent.rem_euclid(PLACES) as usize;
    (exponent.div_euclid(PLACES), TENS[within] as u32)
}

/// What becomes of the digits that are cut off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cut {
    /// They are dropped.
    Down,
    /// The nearest number is taken, of two the one that is farther from 0.
    Half,
    /// The next one away from 0, when any of them is not 0.
    Up,
}

/// A finite number of any length (N1).
#[derive(Debug)]
pub struct Decimal {
    /// Whether it is below 0.
    pub negative: bool,
    limbs: List<u32>,
    low: i64,
}

impl Decimal {
    /// Zero, without a buffer.
    pub fn new(account: &Arc<dyn Account>) -> Decimal {
        Decimal {
            negative: false,
            limbs: List::new(account),
            low: 0,
        }
    }

    /// How many limbs it has.
    pub fn len(&self) -> usize {
        self.limbs.len()
    }

    /// Whether it is 0.
    pub fn is_empty(&self) -> bool {
        self.limbs.is_empty()
    }

    /// Make it 0.
    pub fn clear(&mut self) {
        self.limbs.truncate(0);
        (self.negative, self.low) = (false, 0);
    }

    /// N2.
    fn trim(&mut self) {
        let used = self.limbs.iter().rposition(|limb| *limb != 0);
        self.limbs.truncate(used.map_or(0, |last| last + 1));
        let zeros = self.limbs.iter().take_while(|limb| **limb == 0).count();
        if zeros > 0 {
            self.drop_low(zeros);
        }
        if self.is_empty() {
            (self.negative, self.low) = (false, 0);
        }
    }

    fn drop_low(&mut self, count: usize) {
        let left = self.limbs.len() - count;
        self.limbs.copy_within(count.., 0);
        self.limbs.truncate(left);
        self.low += count as i64;
    }

    /// The place above the highest limb.
    fn top(&self) -> i64 {
        self.low + self.limbs.len() as i64
    }

    fn at(&self, place: i64) -> u32 {
        let at = usize::try_from(place - self.low).ok();
        at.and_then(|at| self.limbs.get(at)).copied().unwrap_or(0)
    }

    /// The power of ten of its first digit; none for 0.
    pub fn power(&self) -> Option<i64> {
        let last = self.limbs.last()?;
        Some((self.top() - 1) * PLACES + i64::from(last.ilog10()))
    }

    /// The weight and the value of the first digit of base 10,000, both 0 for 0.
    pub fn leading(&self) -> (i64, u32) {
        let Some(last) = self.limbs.last() else {
            return (0, 0);
        };
        let weight = (self.top() - 1) * 2;
        if *last >= 10_000 {
            (weight + 1, last / 10_000)
        } else {
            (weight, *last)
        }
    }

    /// Its digits of base 10,000 from the first to the last that is not 0, as PG 17 keeps them, and how
    /// many there are. The first one's weight is [`Decimal::leading`]'s.
    #[allow(clippy::cast_possible_truncation)] // Below 10,000.
    pub fn fours(&self) -> (usize, impl Iterator<Item = u16>) {
        let before = usize::from(self.limbs.last().is_some_and(|limb| *limb < 10_000));
        let after = usize::from(self.limbs.first().is_some_and(|limb| limb % 10_000 == 0));
        let count = 2 * self.limbs.len() - before - after;
        let halves = |limb: &u32| [(limb / 10_000) as u16, (limb % 10_000) as u16];
        let fours = self.limbs.iter().rev().flat_map(halves);
        (count, fours.skip(before).take(count))
    }

    /// Of digits of base 10,000, the first of which has this weight.
    pub fn set_fours(&mut self, fours: &[u16], weight: i64) -> Result<(), ExecError> {
        self.clear();
        let four = |place: i64| {
            let at = usize::try_from(weight - place).ok();
            at.and_then(|at| fours.get(at))
                .map_or(0, |four| u32::from(*four))
        };
        self.limbs.room(fours.len() / 2 + 1)?;
        let low = (weight + 1 - fours.len() as i64).div_euclid(2);
        for place in low..=weight.div_euclid(2) {
            self.limbs
                .push(four(2 * place + 1) * 10_000 + four(2 * place))?;
        }
        self.low = low;
        self.trim();
        Ok(())
    }

    /// What `other` is.
    pub fn copy(&mut self, other: &Decimal) -> Result<(), ExecError> {
        self.clear();
        self.limbs.extend(other.limbs.iter().copied())?;
        (self.negative, self.low) = (other.negative, other.low);
        Ok(())
    }

    /// Of `digits × 10^-scale`.
    #[allow(clippy::cast_possible_truncation)] // Remainders of BASE.
    pub fn set_small(&mut self, digits: i64, scale: u16) -> Result<(), ExecError> {
        let (limbs, low) = small(digits.unsigned_abs(), scale);
        self.clear();
        self.limbs.extend(limbs)?;
        (self.negative, self.low) = (digits < 0, low);
        self.trim();
        Ok(())
    }

    /// Of `digits`, each from 0 to 9 and the highest first, whose last one is of 10^`last`.
    /// There are exactly `count`.
    pub fn set_digits(
        &mut self,
        digits: impl Iterator<Item = u8>,
        count: usize,
        last: i64,
        work: &mut impl FnMut(usize) -> Result<(), ExecError>,
    ) -> Result<(), ExecError> {
        self.clear();
        if count == 0 {
            return Ok(());
        }
        let mut left = count as i64;
        let (low, _) = place(last);
        let (top, _) = place(last + left - 1);
        let len = usize::try_from(top - low + 1).map_err(|_| broken())?;
        self.limbs.extend(std::iter::repeat_n(0, len))?;
        self.low = low;
        for digit in digits {
            left -= 1;
            let (at, ten) = place(last + left);
            let at = usize::try_from(at - low).map_err(|_| broken())?;
            *self.limbs.get_mut(at).ok_or_else(broken)? += u32::from(digit) * ten;
            if left % 1024 == 0 {
                work(1024)?;
            }
        }
        self.trim();
        Ok(())
    }

    /// Of a finite cell, and its display scale.
    pub fn load(
        &mut self,
        num: Num,
        of: &Vector,
        work: &mut impl FnMut(usize) -> Result<(), ExecError>,
    ) -> Result<i64, ExecError> {
        match num {
            Num::Small { digits, scale } => {
                self.set_small(digits, scale)?;
                Ok(scale.into())
            }
            Num::Big(span) => {
                let big = Big::new(of.bytes(span)?)?;
                self.set_digits(
                    big.digits.iter().copied(),
                    big.digits.len(),
                    -big.scale,
                    work,
                )?;
                self.negative = big.negative;
                Ok(big.scale)
            }
            _ => Err(ExecError::Internal("the digits of what is not finite")),
        }
    }

    /// Times `factor`, and `more` to it: for a whole number that is read in another base.
    pub fn shift_in(&mut self, factor: u32, more: u32) -> Result<(), ExecError> {
        let mut carry = u64::from(more);
        for limb in self.limbs.iter_mut() {
            let sum = u64::from(*limb) * u64::from(factor) + carry;
            (*limb, carry) = split(sum);
        }
        while carry > 0 {
            let (limb, rest) = split(carry);
            self.limbs.push(limb)?;
            carry = rest;
        }
        Ok(())
    }

    /// The end of what [`Decimal::shift_in`] made, and its sign.
    pub fn settle(&mut self, negative: bool) {
        self.negative = negative;
        self.trim();
    }

    /// Keep the digits of `10^exponent` and above.
    pub fn cut(&mut self, exponent: i64, by: Cut) -> Result<(), ExecError> {
        let Some(first) = self.power() else {
            return Ok(());
        };
        if exponent <= self.low * PLACES {
            return Ok(());
        }
        // The first digit that goes.
        let (next, ten) = place(exponent - 1);
        let up = match by {
            Cut::Down => false,
            Cut::Half => self.at(next) / ten % 10 >= 5,
            Cut::Up => self.last().is_some_and(|last| last < exponent),
        };
        if exponent > first {
            // Nothing is left but what is rounded up.
            let negative = self.negative;
            self.clear();
            if up {
                let (low, ten) = place(exponent);
                self.limbs.push(ten)?;
                (self.negative, self.low) = (negative, low);
            }
            return Ok(());
        }
        let (keep, ten) = place(exponent);
        // The place is one of its limbs, for the first digit stays.
        let drop = usize::try_from(keep - self.low).map_err(|_| broken())?;
        self.drop_low(drop);
        if let Some(limb) = self.limbs.first_mut() {
            *limb -= *limb % ten;
        }
        if up {
            let mut carry = ten;
            for limb in self.limbs.iter_mut() {
                *limb += carry;
                carry = u32::from(*limb >= BASE);
                *limb -= carry * BASE;
                if carry == 0 {
                    break;
                }
            }
            if carry > 0 {
                self.limbs.push(carry)?;
            }
        }
        self.trim();
        Ok(())
    }

    /// The power of ten of its last digit that is not 0; none for 0.
    fn last(&self) -> Option<i64> {
        let mut limb = *self.limbs.first()?;
        let mut power = self.low * PLACES;
        while limb.is_multiple_of(10) {
            limb /= 10;
            power += 1;
        }
        Some(power)
    }

    /// How many digits behind the point it needs.
    pub fn needs(&self) -> i64 {
        self.last().map_or(0, |last| (-last).max(0))
    }

    /// Their order without the signs.
    pub fn cmp_size(&self, other: &Decimal) -> Ordering {
        let tops = match (self.is_empty(), other.is_empty()) {
            (false, false) => self.top().cmp(&other.top()),
            (zero, none) => none.cmp(&zero),
        };
        tops.then_with(|| {
            let low = self.low.min(other.low);
            let places = (low..self.top().max(low)).rev();
            let mut orders = places.map(|place| self.at(place).cmp(&other.at(place)));
            orders
                .find(|order| order.is_ne())
                .unwrap_or(Ordering::Equal)
        })
    }

    /// `a + b`, or `a - b`.
    pub fn sum(
        &mut self,
        a: &Decimal,
        b: &Decimal,
        minus: bool,
        work: &mut impl FnMut(usize) -> Result<(), ExecError>,
    ) -> Result<(), ExecError> {
        self.clear();
        let other = b.negative != minus;
        let (a, b, negative, adds) = if a.negative == other || a.is_empty() || b.is_empty() {
            (a, b, if a.is_empty() { other } else { a.negative }, true)
        } else if a.cmp_size(b).is_ge() {
            (a, b, a.negative, false)
        } else {
            (b, a, other, false)
        };
        let (low, top) = match (a.is_empty(), b.is_empty()) {
            (true, _) => (b.low, b.top()),
            (_, true) => (a.low, a.top()),
            _ => (a.low.min(b.low), a.top().max(b.top())),
        };
        let len = usize::try_from(top - low + 1).map_err(|_| broken())?;
        self.limbs.room(len)?;
        work(len)?;
        let mut carry = 0;
        for place in low..top {
            let (x, y) = (a.at(place), b.at(place));
            let limb = if adds {
                let sum = x + y + carry;
                carry = u32::from(sum >= BASE);
                sum - carry * BASE
            } else {
                let gone = y + carry;
                carry = u32::from(x < gone);
                x + carry * BASE - gone
            };
            self.limbs.push(limb)?;
        }
        if carry > 0 {
            self.limbs.push(carry)?;
        }
        (self.negative, self.low) = (negative, low);
        self.trim();
        Ok(())
    }

    /// `a × b`. `sums` is room for the work.
    pub fn product(
        &mut self,
        a: &Decimal,
        b: &Decimal,
        sums: &mut List<u64>,
        work: &mut impl FnMut(usize) -> Result<(), ExecError>,
    ) -> Result<(), ExecError> {
        /// So many products of two limbs, and what a carry leaves, fit a u64.
        const ROWS: usize = 1800;
        self.clear();
        let (a, b) = if a.limbs.len() > b.limbs.len() {
            (b, a)
        } else {
            (a, b)
        };
        sums.truncate(0);
        sums.extend(std::iter::repeat_n(0, a.limbs.len() + b.limbs.len()))?;
        for (at, x) in a.limbs.iter().enumerate() {
            work(b.limbs.len())?;
            for (sum, y) in sums[at..].iter_mut().zip(b.limbs.iter()) {
                *sum += u64::from(*x) * u64::from(*y);
            }
            if at % ROWS == ROWS - 1 {
                carry_over(sums);
            }
        }
        carry_over(sums);
        self.limbs.extend(sums.iter().map(|sum| split(*sum).0))?;
        (self.negative, self.low) = (a.negative != b.negative, a.low + b.low);
        self.trim();
        Ok(())
    }

    /// `a ÷ b`, whose digits below the limb `lowest` are cut off; and what is left of `a` then,
    /// with its sign. `b` is not 0. (Knuth, volume 2, 4.3.1, algorithm D.)
    pub fn divide(
        &mut self,
        rest: &mut Decimal,
        (a, b): (&Decimal, &Decimal),
        lowest: i64,
        room: &mut Room,
        work: &mut impl FnMut(usize) -> Result<(), ExecError>,
    ) -> Result<(), ExecError> {
        self.clear();
        rest.clear();
        let [.., highest] = b.limbs[..] else {
            return Err(ExecError::Internal("a division by 0"));
        };
        // Both as whole numbers, in units of these places; what `a` has below is only left over.
        let unit = lowest + b.low;
        let count = usize::try_from(a.top() - unit).unwrap_or(0);
        let below = usize::try_from(unit - a.low)
            .unwrap_or(0)
            .min(a.limbs.len());
        let size = b.limbs.len();
        // So large a first limb that a quotient's limb is guessed at most 2 too great.
        let factor = WIDE / (u64::from(highest) + 1);
        let (left, by) = (&mut room.left, &mut room.by);
        left.truncate(0);
        by.truncate(0);
        left.room(count + 1)?;
        let mut carry = 0;
        for place in 0..count as i64 {
            let sum = u64::from(a.at(unit + place)) * factor + carry;
            left.push(sum % WIDE)?;
            carry = sum / WIDE;
        }
        left.push(carry)?;
        by.room(size)?;
        carry = 0;
        for limb in b.limbs.iter() {
            let sum = u64::from(*limb) * factor + carry;
            by.push(sum % WIDE)?;
            carry = sum / WIDE;
        }
        let steps = (count + 1).saturating_sub(size);
        self.limbs.extend(std::iter::repeat_n(0, steps))?;
        let (first, second) = (by[size - 1], if size > 1 { by[size - 2] } else { 0 });
        for step in (0..steps).rev() {
            work(size)?;
            let part = &mut left[step..=step + size];
            let two = part[size] * WIDE + part[size - 1];
            let third = if size > 1 { part[size - 2] } else { 0 };
            let (mut guess, mut over) = (two / first, two % first);
            while guess >= WIDE || guess * second > over * WIDE + third {
                guess -= 1;
                over += first;
                if over >= WIDE {
                    break;
                }
            }
            let (mut carry, mut borrow) = (0, 0);
            for (limb, by) in part.iter_mut().zip(by.iter().chain([&0])) {
                let product = guess * by + carry;
                carry = product / WIDE;
                let gone = product % WIDE + borrow;
                borrow = u64::from(*limb < gone);
                *limb = *limb + borrow * WIDE - gone;
            }
            if borrow > 0 {
                // One too great.
                guess -= 1;
                let mut carry = 0;
                for (limb, by) in part.iter_mut().zip(by.iter().chain([&0])) {
                    let sum = *limb + by + carry;
                    carry = sum / WIDE;
                    *limb = sum % WIDE;
                }
            }
            self.limbs[step] = split(guess).0;
        }
        (self.negative, self.low) = (a.negative != b.negative, lowest);
        self.trim();
        // What is left, less the factor, on what was below the unit.
        let kept = size.min(left.len());
        let mut over = 0;
        for limb in left[..kept].iter_mut().rev() {
            let two = over * WIDE + *limb;
            (*limb, over) = (two / factor, two % factor);
        }
        rest.limbs.room(below + kept)?;
        rest.limbs.extend(a.limbs[..below].iter().copied())?;
        // `a` may begin above the unit, or end below it.
        rest.low = if below > 0 { a.low } else { unit };
        let gap = unit - rest.low - below as i64;
        if gap > 0 && left[..kept].iter().any(|limb| *limb > 0) {
            return Err(ExecError::Internal("a remainder with a hole"));
        }
        if gap <= 0 {
            rest.limbs
                .extend(left[..kept].iter().map(|limb| split(*limb).0))?;
        }
        rest.negative = a.negative;
        rest.trim();
        Ok(())
    }

    /// The square root of `a`, which is not below 0, without its digits below the limb `lowest`.
    ///
    /// What is known of the root is doubled, less one limb, by each step (P. Zimmermann, "Karatsuba
    /// Square Root", 1999, as PG 17's `sqrt_var` does it). As that is no less than the base to the
    /// power of the limbs that a step adds, a root is at most 1 too great.
    pub fn root(
        &mut self,
        a: &Decimal,
        lowest: i64,
        (sums, room): (&mut List<u64>, &mut Room),
        work: &mut impl FnMut(usize) -> Result<(), ExecError>,
    ) -> Result<(), ExecError> {
        self.clear();
        let account = Arc::clone(self.limbs.account());
        let new = || Decimal::new(&account);
        let top = (a.top() + 1).div_euclid(2);
        let size = top - lowest;
        if a.is_empty() || size <= 0 {
            return Ok(());
        }
        // The lengths of the root behind the first step, the last one first: no list has 2^64 limbs.
        let (mut sizes, mut steps, mut known) = ([0; 64], 0, size);
        while known > 2 {
            sizes[steps] = known;
            steps += 1;
            known = known / 2 + 1;
        }
        let first = (2 * (top - known)..2 * top).rev();
        // At most four limbs.
        let first = first.fold(0, |all: u128, place| {
            all * u128::from(BASE) + u128::from(a.at(place))
        });
        let of = |mut number: u128| -> Result<Decimal, ExecError> {
            let mut whole = new();
            while number > 0 {
                whole.limbs.push((number % u128::from(BASE)) as u32)?;
                number /= u128::from(BASE);
            }
            whole.trim();
            Ok(whole)
        };
        let one = of(1)?;
        let (mut root, mut left) = (of(first.isqrt())?, of(first - first.isqrt().pow(2))?);
        // The limbs of `a` below this place are still to be read.
        let mut read = 2 * (top - known);
        for size in sizes[..steps].iter().rev() {
            let more = size - known;
            known = *size;
            let mut next = || -> Result<Decimal, ExecError> {
                let mut some = new();
                some.limbs
                    .extend((0..more as usize).map(|at| a.at(read - more + at as i64)))?;
                read -= more;
                some.trim();
                Ok(some)
            };
            let (high, low) = (next()?, next()?);
            let (mut over, mut twice, mut digits) = (new(), new(), new());
            left.shift(more);
            over.sum(&left, &high, false, work)?;
            twice.sum(&root, &root, false, work)?;
            digits.divide(&mut left, (&over, &twice), 0, room, work)?;
            root.shift(more);
            over.sum(&root, &digits, false, work)?;
            std::mem::swap(&mut root, &mut over);
            left.shift(more);
            over.sum(&left, &low, false, work)?;
            twice.product(&digits, &digits, sums, work)?;
            left.sum(&over, &twice, true, work)?;
            while left.negative {
                over.sum(&root, &one, true, work)?;
                twice.sum(&root, &over, false, work)?;
                std::mem::swap(&mut root, &mut over);
                over.sum(&left, &twice, false, work)?;
                std::mem::swap(&mut left, &mut over);
            }
        }
        root.shift(lowest);
        std::mem::swap(self, &mut root);
        Ok(())
    }

    /// Times the base to that power.
    fn shift(&mut self, limbs: i64) {
        if !self.is_empty() {
            self.low += limbs;
        }
    }

    /// Of the limbs of a sum, which may be negative and longer than [`BASE`], from the place `low`
    /// on.
    pub fn set_sum(&mut self, limbs: &[i64], low: i64) -> Result<(), ExecError> {
        self.clear();
        self.limbs.room(limbs.len() + 3)?;
        let base = i64::from(BASE);
        // The highest place that is not 0 has the whole number's sign, once all below are carried.
        for negative in [false, true] {
            self.limbs.truncate(0);
            let mut carry = 0;
            for limb in limbs {
                let sum = if negative { -limb } else { *limb } + carry;
                carry = sum.div_euclid(base);
                self.limbs.push(rest(sum))?;
            }
            while carry > 0 {
                self.limbs.push(rest(carry))?;
                carry /= base;
            }
            if carry == 0 {
                (self.negative, self.low) = (negative, low);
                break;
            }
        }
        self.trim();
        Ok(())
    }

    /// `value × 10^scale`, when it is a whole number of at most 38 digits.
    pub fn whole(&self, scale: i64) -> Option<u128> {
        let Some(power) = self.power() else {
            return Some(0);
        };
        if power + scale >= 38 {
            return None;
        }
        let (last, ten) = place(-scale);
        let mut number = 0_u128;
        for place in (last + 1..self.top()).rev() {
            number = number * u128::from(BASE) + u128::from(self.at(place));
        }
        Some(number * u128::from(BASE / ten) + u128::from(self.at(last) / ten))
    }

    /// The digits from the first to that of `10^-scale`, eight at a time and in the first and the
    /// last piece fewer.
    pub fn digits(
        &self,
        scale: i64,
        mut each: impl FnMut(&[u8]) -> Result<(), ExecError>,
    ) -> Result<(), ExecError> {
        let Some(power) = self.power() else {
            return Ok(());
        };
        let (last, ten) = place(-scale);
        for place in (last..self.top()).rev() {
            let mut limb = self.at(place);
            let mut digits = [0; PLACES as usize];
            for digit in digits.iter_mut().rev() {
                *digit = split_ten(&mut limb);
            }
            let from = if place == self.top() - 1 {
                // The first digit's place in its limb.
                usize::try_from(PLACES - 1 - power.rem_euclid(PLACES)).unwrap_or(0)
            } else {
                0
            };
            let to = if place == last {
                digits.len() - ten.ilog10() as usize
            } else {
                digits.len()
            };
            each(digits.get(from..to).unwrap_or_default())?;
        }
        Ok(())
    }
}

/// Buffers for the work of a division.
#[derive(Debug)]
pub struct Room {
    left: List<u64>,
    by: List<u64>,
}

impl Room {
    /// None yet.
    pub fn new(account: &Arc<dyn Account>) -> Room {
        Room {
            left: List::new(account),
            by: List::new(account),
        }
    }
}

/// The limbs of `digits × 10^-scale`, the lowest first, and the place of that.
#[allow(clippy::cast_possible_truncation)] // Remainders of BASE.
pub fn small(digits: u64, scale: u16) -> ([u32; 4], i64) {
    let low = -i64::from(scale.div_ceil(8));
    // How many of its digits the lowest limb has.
    let within = usize::from(scale % 8);
    let within = if within == 0 { 8 } else { within };
    let mut left = digits / TENS[within];
    let first = digits % TENS[within] * TENS[8 - within];
    let mut limbs = [first as u32, 0, 0, 0];
    for limb in &mut limbs[1..] {
        *limb = (left % WIDE) as u32;
        left /= WIDE;
    }
    (limbs, low)
}

/// A [`Num::Big`]'s bytes: whether it is negative (1), its scale and the count of its digits (4
/// each, the first byte the highest), and a byte for each digit.
#[derive(Debug, Clone, Copy)]
pub struct Big<'a> {
    /// Whether it is below 0.
    pub negative: bool,
    /// The display scale.
    pub scale: i64,
    /// The digits, from 0 to 9, the highest first.
    pub digits: &'a [u8],
}

impl<'a> Big<'a> {
    /// The length of what stands before the digits.
    pub const HEAD: usize = 9;

    /// The parts of the bytes.
    pub fn new(bytes: &'a [u8]) -> Result<Big<'a>, ExecError> {
        let parts = bytes.split_first_chunk::<{ Big::HEAD }>();
        let Some(([negative, a, b, c, d, count @ ..], digits)) = parts else {
            return Err(broken());
        };
        if u32::from_be_bytes(*count) as usize != digits.len() {
            return Err(broken());
        }
        Ok(Big {
            negative: *negative != 0,
            scale: i32::from_be_bytes([*a, *b, *c, *d]).into(),
            digits,
        })
    }

    /// What stands before `count` digits.
    pub fn head(negative: bool, scale: u32, count: u32) -> [u8; Big::HEAD] {
        let mut head = [0; Big::HEAD];
        head[0] = u8::from(negative);
        head[1..5].copy_from_slice(&scale.to_be_bytes());
        head[5..].copy_from_slice(&count.to_be_bytes());
        head
    }
}

/// The lowest limb, and what is above it.
#[allow(clippy::cast_possible_truncation)] // A remainder of BASE.
fn split(number: u64) -> (u32, u64) {
    ((number % WIDE) as u32, number / WIDE)
}

/// The lowest digit, which is taken off.
#[allow(clippy::cast_possible_truncation)] // Below 10.
fn split_ten(number: &mut u32) -> u8 {
    let digit = (*number % 10) as u8;
    *number /= 10;
    digit
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // From 0 to below BASE.
fn rest(sum: i64) -> u32 {
    sum.rem_euclid(i64::from(BASE)) as u32
}

fn carry_over(sums: &mut [u64]) {
    let mut carry = 0;
    for sum in sums {
        let all = *sum + carry;
        (*sum, carry) = (all % WIDE, all / WIDE);
    }
}
