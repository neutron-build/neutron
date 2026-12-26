//! `sum` and `avg` of numeric (PG 17 `numeric.c`, `NumericSumAccum`).
//!
//! A group's sum is exact, and only its result is measured against the format. It is kept in limbs of
//! base 10^8 that stand on the point, as [`crate::decimal`] has them, but signed and with room above:
//! a value is added limb by limb without a carry, and the carries are taken now and then.
//!
//! The limbs of all groups lie in one list. A group whose values want more of them than it has gets a
//! new place at the end in [`States::prepare`], with its sum as it was; so [`States::apply`] asks for
//! nothing and a refusal has nothing to undo (A1). What was left behind goes when it is the more.

use std::ops::Range;
use std::sync::Arc;

use super::{Input, States};
use crate::decimal::{BASE, Big, Decimal, MOST_BEFORE, PLACES, Room, overflow, small};
use crate::error::ExecError;
use crate::functions::Fault;
use crate::functions::numeric::{give, quotient, quotient_scale};
use crate::memory::{Account, List};
use crate::types::Type;
use crate::vector::{Kind, Num, Vector};

/// `sum(numeric)`, and with `AVERAGE` `avg(numeric)`.
#[derive(Debug)]
struct Sums<const AVERAGE: bool> {
    groups: List<Sum>,
    limbs: List<i64>,
    /// How many of these no group has any more.
    left: usize,
    account: Arc<dyn Account>,
}

/// A group's sum.
#[derive(Debug, Clone, Copy, Default)]
struct Sum {
    /// Where its limbs begin, the lowest first, and how many there are.
    at: usize,
    len: u32,
    /// The place of the lowest one.
    low: i32,
    /// The greatest display scale.
    scale: u16,
    /// Which of NaN, Infinity and -Infinity it was given.
    nan: bool,
    above: bool,
    below: bool,
    /// How many values were added since the carries were taken.
    since: u32,
    count: i64,
}

impl Sum {
    fn range(&self) -> Range<usize> {
        self.at..self.at + self.len as usize
    }
}

/// So many values are added at most before the carries are taken. Each adds less than 10^8 to a limb,
/// which an i64 holds far longer.
const BETWEEN: u32 = 1 << 16;
/// So many, and what the last carries left, fit it a million times over.
const _: () = assert!((BETWEEN as i64 + 1) * BASE as i64 <= i64::MAX / 1_000_000);

pub(super) fn sum(_: Option<Type>, account: &Arc<dyn Account>) -> super::Made {
    make::<false>(account)
}

pub(super) fn average(_: Option<Type>, account: &Arc<dyn Account>) -> super::Made {
    make::<true>(account)
}

#[allow(clippy::unnecessary_wraps)] // As the table wants it.
fn make<const AVERAGE: bool>(account: &Arc<dyn Account>) -> super::Made {
    Ok(Box::new(Sums::<AVERAGE> {
        groups: List::new(account),
        limbs: List::new(account),
        left: 0,
        account: Arc::clone(account),
    }))
}

fn cells<'a>(input: &Input<'a>) -> Result<(&'a Vector, &'a [Num], usize), ExecError> {
    let column = input.column()?;
    Ok((column, column.cells::<Num>()?, column.stride()))
}

fn no_row() -> ExecError {
    ExecError::Internal("a row that an aggregate's argument does not have")
}

/// The first and the last place, that one excluded, of the limbs that a finite value may have.
fn places(num: Num, of: &Vector) -> Result<Option<(i64, i64)>, ExecError> {
    Ok(match num {
        Num::Small { digits: 0, .. } => None,
        Num::Small { digits, scale } => {
            let (limbs, low) = small(digits.unsigned_abs(), scale);
            let used = limbs.iter().rposition(|limb| *limb > 0).unwrap_or(0);
            Some((low, low + used as i64 + 1))
        }
        Num::Big(span) => {
            let big = Big::new(of.bytes(span)?)?;
            let first = big.digits.len() as i64 - 1 - big.scale;
            let last = (-big.scale).div_euclid(PLACES);
            Some((last, first.div_euclid(PLACES) + 1))
        }
        _ => None,
    })
}

impl<const AVERAGE: bool> Sums<AVERAGE> {
    /// Leave out the limbs that no group has any more, when they are the more.
    fn tidy(&mut self) -> Result<(), ExecError> {
        if self.left <= self.limbs.len() / 2 {
            return Ok(());
        }
        let mut limbs = List::new(&self.account);
        limbs.room(self.limbs.len() - self.left)?;
        for sum in self.groups.iter_mut() {
            let at = limbs.len();
            limbs.extend(self.limbs[sum.range()].iter().copied())?;
            sum.at = at;
        }
        (self.limbs, self.left) = (limbs, 0);
        Ok(())
    }

    /// Room for a group's limbs from the place `low` to `top`, that one excluded, and one above for
    /// what the carries bring.
    fn widen(&mut self, group: u32, (low, top): (i64, i64)) -> Result<(), ExecError> {
        let none = ExecError::Internal("a group that its aggregate does not have");
        let sum = self.groups.get_mut(group as usize).ok_or(none)?;
        let (from, to) = (i64::from(sum.low), i64::from(sum.low) + i64::from(sum.len));
        let top = top + 1;
        if sum.len > 0 && low >= from && top <= to {
            return Ok(());
        }
        let (low, top) = if sum.len == 0 {
            (low, top)
        } else {
            (low.min(from), top.max(to))
        };
        // The format's places are few.
        let far = |_| ExecError::Internal("a sum with a limb of no place");
        let len = u32::try_from(top - low).map_err(far)?;
        let at = self.limbs.len();
        self.limbs.extend(std::iter::repeat_n(0, len as usize))?;
        if sum.len > 0 {
            let shift = usize::try_from(from - low).map_err(far)?;
            self.limbs.copy_within(sum.range(), at + shift);
        }
        self.left += sum.len as usize;
        (sum.at, sum.len, sum.low) = (at, len, i32::try_from(low).map_err(far)?);
        Ok(())
    }
}

/// Take the carries of all limbs but the highest, which holds what is above it.
fn carry(limbs: &mut [i64]) {
    let base = i64::from(BASE);
    let mut over = 0;
    let Some((highest, others)) = limbs.split_last_mut() else {
        return;
    };
    for limb in others {
        let all = *limb + over;
        (*limb, over) = (all.rem_euclid(base), all.div_euclid(base));
    }
    *highest += over;
}

/// Add a value to the limbs, the lowest of which is of the place `low`.
fn add(limbs: &mut [i64], low: i64, num: Num, of: &Vector) -> Result<(), ExecError> {
    let outside = || ExecError::Internal("a sum without room for its value");
    let at = |place: i64| usize::try_from(place - low).map_err(|_| outside());
    match num {
        Num::Small { digits, scale } if digits != 0 => {
            let (some, first) = small(digits.unsigned_abs(), scale);
            let from = at(first)?;
            for (limb, more) in limbs
                .get_mut(from..)
                .ok_or_else(outside)?
                .iter_mut()
                .zip(some)
            {
                let more = i64::from(more);
                *limb += if digits < 0 { -more } else { more };
            }
        }
        Num::Big(span) => {
            let big = Big::new(of.bytes(span)?)?;
            // From the last digit on, as many as each limb has.
            let mut place = (-big.scale).div_euclid(PLACES);
            let within = (-big.scale).rem_euclid(PLACES);
            let mut ten = 10_i64.pow(within as u32);
            let mut limb = 0;
            for digit in big.digits.iter().rev() {
                limb += i64::from(*digit) * ten;
                ten *= 10;
                if ten == i64::from(BASE) {
                    *limbs.get_mut(at(place)?).ok_or_else(outside)? +=
                        if big.negative { -limb } else { limb };
                    (limb, ten, place) = (0, 1, place + 1);
                }
            }
            if limb > 0 {
                *limbs.get_mut(at(place)?).ok_or_else(outside)? +=
                    if big.negative { -limb } else { limb };
            }
        }
        _ => {}
    }
    Ok(())
}

impl<const AVERAGE: bool> States for Sums<AVERAGE> {
    fn prepare(&mut self, input: Input<'_>, groups: usize) -> Result<(), ExecError> {
        match self.tidy() {
            // As it was: it asks again before the next batch.
            Ok(()) | Err(ExecError::OutOfMemory { .. }) => {}
            other => return other,
        }
        super::basic::resize(&mut self.groups, groups)?;
        if input.rows.is_empty() {
            return Ok(());
        }
        let (column, cells, stride) = cells(&input)?;
        for (row, group) in input.rows {
            let num = *cells.get(usize::from(*row) * stride).ok_or_else(no_row)?;
            if let Some(places) = places(num, column)? {
                self.widen(*group, places)?;
            }
        }
        Ok(())
    }

    fn apply(&mut self, input: Input<'_>) -> Result<Option<Fault>, ExecError> {
        if input.rows.is_empty() {
            return Ok(None);
        }
        let (column, cells, stride) = cells(&input)?;
        for (row, group) in input.rows {
            let num = *cells.get(usize::from(*row) * stride).ok_or_else(no_row)?;
            let none = || ExecError::Internal("a group that its aggregate does not have");
            let sum = self.groups.get_mut(*group as usize).ok_or_else(none)?;
            sum.count += 1;
            let scale = match num {
                Num::NaN => {
                    sum.nan = true;
                    continue;
                }
                Num::Infinity => {
                    sum.above = true;
                    continue;
                }
                Num::NegInfinity => {
                    sum.below = true;
                    continue;
                }
                Num::Small { scale, .. } => scale,
                // A value's scale is one that the format holds.
                Num::Big(span) => Big::new(column.bytes(span)?)?.scale as u16,
            };
            sum.scale = sum.scale.max(scale);
            let limbs = self.limbs.get_mut(sum.range()).ok_or_else(none)?;
            add(limbs, sum.low.into(), num, column)?;
            sum.since += 1;
            if sum.since == BETWEEN {
                carry(limbs);
                sum.since = 0;
            }
        }
        Ok(None)
    }

    fn truncate(&mut self, groups: usize) {
        let gone = self.groups.get(groups..).unwrap_or_default();
        self.left += gone.iter().map(|sum| sum.len as usize).sum::<usize>();
        self.groups.truncate(groups);
        if groups == 0 {
            self.limbs.truncate(0);
            self.left = 0;
        }
    }

    fn give(&self, groups: Range<usize>, account: &Arc<dyn Account>) -> Result<Vector, ExecError> {
        let none = || ExecError::Internal("a group that its aggregate does not have");
        let sums = self.groups.get(groups).ok_or_else(none)?;
        let mut out = Vector::new(Kind::Numeric, sums.len(), account)?;
        let new = || Decimal::new(account);
        let (mut value, mut count, mut mean, mut rest) = (new(), new(), new(), new());
        let mut room = Room::new(account);
        for (row, sum) in sums.iter().enumerate() {
            let special = match (sum.nan, sum.above, sum.below) {
                (true, ..) | (_, true, true) => Some(Num::NaN),
                (_, true, _) => Some(Num::Infinity),
                (.., true) => Some(Num::NegInfinity),
                _ => None,
            };
            if sum.count == 0 {
                out.set_null(row, true)?;
                continue;
            } else if let Some(num) = special {
                out.cells_mut::<Num>()?[row] = num;
                continue;
            }
            let limbs = self.limbs.get(sum.range()).ok_or_else(none)?;
            value.set_sum(limbs, sum.low.into())?;
            let scale = i64::from(sum.scale);
            if !AVERAGE {
                give(&mut out, row, &value, scale)?;
                continue;
            }
            // PG 17 makes a numeric of the sum first.
            if value.power().is_some_and(|power| power >= MOST_BEFORE) {
                return Err(overflow());
            }
            count.set_small(sum.count, 0)?;
            let to = quotient_scale((value.leading(), scale), (count.leading(), 0));
            quotient(
                &mut mean,
                &mut rest,
                (&value, &count),
                (to, crate::decimal::Cut::Half),
                &mut room,
                &mut |_| Ok(()),
            )?;
            give(&mut out, row, &mean, to)?;
        }
        Ok(out)
    }
}
