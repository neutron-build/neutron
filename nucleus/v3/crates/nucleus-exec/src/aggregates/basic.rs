//! count, sum, avg, min, max, bool_and and bool_or (PG 17 `int.c`, `int8.c`, `numeric.c`,
//! `float.c`, `bool.c` and the `_larger` and `_smaller` of each type).

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use super::{Aggregate, Input, States};
use crate::error::ExecError;
use crate::functions::Fault;
use crate::keys::{Direction, Keys, Side};
use crate::memory::{Account, List};
use crate::rows::RowStore;
use crate::types::Type;
use crate::vector::{Cell, Form, Kind, Num, Vector};

/// In the order of the names. The OIDs are those of 17.11's `pg_proc`.
pub(super) const AGGREGATES: &[Aggregate] = &[
    Aggregate::new(2803, "count", 0, count),
    Aggregate::new(2147, "count", 1, count),
    Aggregate::new(2109, "sum", 1, fold::<SumInt<i16>>),
    Aggregate::new(2108, "sum", 1, fold::<SumInt<i32>>),
    Aggregate::new(2107, "sum", 1, fold::<SumNumeric>),
    Aggregate::new(2110, "sum", 1, fold::<SumFloat4>),
    Aggregate::new(2111, "sum", 1, fold::<SumFloat8>),
    Aggregate::new(2102, "avg", 1, fold::<AvgInt<i16>>),
    Aggregate::new(2101, "avg", 1, fold::<AvgInt<i32>>),
    Aggregate::new(2100, "avg", 1, fold::<AvgInt<i64>>),
    Aggregate::new(2104, "avg", 1, fold::<AvgFloat<f32>>),
    Aggregate::new(2105, "avg", 1, fold::<AvgFloat<f64>>),
    Aggregate::new(2517, "bool_and", 1, fold::<Bools<true>>),
    Aggregate::new(2518, "bool_or", 1, fold::<Bools<false>>),
    Aggregate::new(2519, "every", 1, fold::<Bools<true>>),
    // Of bigint, int4, int2, float4, float8, date, time, timestamp, timestamptz, interval, text,
    // numeric, and of any array.
    Aggregate::new(2115, "max", 1, largest),
    Aggregate::new(2116, "max", 1, largest),
    Aggregate::new(2117, "max", 1, largest),
    Aggregate::new(2119, "max", 1, largest),
    Aggregate::new(2120, "max", 1, largest),
    Aggregate::new(2122, "max", 1, largest),
    Aggregate::new(2123, "max", 1, largest),
    Aggregate::new(2126, "max", 1, largest),
    Aggregate::new(2127, "max", 1, largest),
    Aggregate::new(2128, "max", 1, largest),
    Aggregate::new(2129, "max", 1, largest),
    Aggregate::new(2130, "max", 1, largest),
    Aggregate::new(2050, "max", 1, largest),
    Aggregate::new(2131, "min", 1, smallest),
    Aggregate::new(2132, "min", 1, smallest),
    Aggregate::new(2133, "min", 1, smallest),
    Aggregate::new(2135, "min", 1, smallest),
    Aggregate::new(2136, "min", 1, smallest),
    Aggregate::new(2138, "min", 1, smallest),
    Aggregate::new(2139, "min", 1, smallest),
    Aggregate::new(2142, "min", 1, smallest),
    Aggregate::new(2143, "min", 1, smallest),
    Aggregate::new(2144, "min", 1, smallest),
    Aggregate::new(2145, "min", 1, smallest),
    Aggregate::new(2146, "min", 1, smallest),
    Aggregate::new(2051, "min", 1, smallest),
];

type Made = Result<Box<dyn States>, ExecError>;

fn no_group() -> ExecError {
    ExecError::Internal("a group that its aggregate does not have")
}

/// `items` to `len` of them, the new ones empty.
fn resize<T: Default>(items: &mut List<T>, len: usize) -> Result<(), ExecError> {
    items.room(len.saturating_sub(items.len()))?;
    while items.len() < len {
        items.push(T::default())?;
    }
    Ok(())
}

/// How many rows a group has.
#[derive(Debug)]
struct Count {
    groups: List<i64>,
}

fn count(_: Option<Type>, account: &Arc<dyn Account>) -> Made {
    Ok(Box::new(Count {
        groups: List::new(account),
    }))
}

impl States for Count {
    fn prepare(&mut self, _: Input<'_>, groups: usize) -> Result<(), ExecError> {
        resize(&mut self.groups, groups)
    }

    fn apply(&mut self, input: Input<'_>) -> Result<Option<Fault>, ExecError> {
        for (_, group) in input.rows {
            *self.groups.get_mut(*group as usize).ok_or_else(no_group)? += 1;
        }
        Ok(None)
    }

    fn truncate(&mut self, groups: usize) {
        self.groups.truncate(groups);
    }

    fn give(&self, groups: Range<usize>, account: &Arc<dyn Account>) -> Result<Vector, ExecError> {
        let counts = self.groups.get(groups).ok_or_else(no_group)?;
        let mut out = Vector::new(Kind::Int8, counts.len(), account)?;
        out.cells_mut::<i64>()?.copy_from_slice(counts);
        Ok(out)
    }
}

/// An aggregate whose state is a few numbers.
trait Step: std::fmt::Debug + Send + 'static {
    /// A cell of the argument.
    type Of: Cell;
    /// A group's state; the default is that of a group without a row.
    type State: Copy + Default + std::fmt::Debug + Send;
    /// The form of the result.
    const RESULT: Kind;

    /// The transition function.
    fn step(state: &mut Self::State, value: Self::Of) -> Result<(), ExecError>;

    /// The final function, which writes a cell that is not NULL yet.
    fn end(state: Self::State, out: &mut Vector, row: usize) -> Result<(), ExecError>;
}

#[derive(Debug)]
struct Fold<S: Step> {
    groups: List<S::State>,
}

fn fold<S: Step>(_: Option<Type>, account: &Arc<dyn Account>) -> Made {
    Ok(Box::new(Fold::<S> {
        groups: List::new(account),
    }))
}

impl<S: Step> States for Fold<S> {
    fn prepare(&mut self, _: Input<'_>, groups: usize) -> Result<(), ExecError> {
        resize(&mut self.groups, groups)
    }

    fn apply(&mut self, input: Input<'_>) -> Result<Option<Fault>, ExecError> {
        let column = input.column()?;
        let (cells, stride) = (column.cells::<S::Of>()?, column.stride());
        for (row, group) in input.rows {
            let row = usize::from(*row);
            let none = ExecError::Internal("a row that an aggregate's argument does not have");
            let value = *cells.get(row * stride).ok_or(none)?;
            let state = self.groups.get_mut(*group as usize).ok_or_else(no_group)?;
            if let Err(error) = S::step(state, value) {
                return Ok(Some(Fault { row, error }));
            }
        }
        Ok(None)
    }

    fn truncate(&mut self, groups: usize) {
        self.groups.truncate(groups);
    }

    fn give(&self, groups: Range<usize>, account: &Arc<dyn Account>) -> Result<Vector, ExecError> {
        let states = self.groups.get(groups).ok_or_else(no_group)?;
        let mut out = Vector::new(S::RESULT, states.len(), account)?;
        for (row, state) in states.iter().enumerate() {
            S::end(*state, &mut out, row)?;
        }
        Ok(out)
    }
}

/// The cell of a value, NULL when there is none.
fn put<T: Cell>(value: Option<T>, out: &mut Vector, row: usize) -> Result<(), ExecError> {
    match value {
        Some(value) => out.cells_mut::<T>()?[row] = value,
        None => out.set_null(row, true)?,
    }
    Ok(())
}

/// `sum(int2)` and `sum(int4)`, a bigint. More rows than there can be would not fill it, and PG 17
/// does not look.
#[derive(Debug)]
struct SumInt<T>(std::marker::PhantomData<T>);

impl<T> Step for SumInt<T>
where
    T: Cell + Into<i64> + std::fmt::Debug + Send + 'static,
{
    type Of = T;
    type State = Option<i64>;
    const RESULT: Kind = Kind::Int8;

    fn step(state: &mut Option<i64>, value: T) -> Result<(), ExecError> {
        *state = Some(state.unwrap_or(0).wrapping_add(value.into()));
        Ok(())
    }

    fn end(state: Option<i64>, out: &mut Vector, row: usize) -> Result<(), ExecError> {
        put(state, out, row)
    }
}

/// The sum of bigints and how many there were. The sum of as many as can be counted fits.
#[derive(Debug, Clone, Copy, Default)]
struct Total {
    sum: i128,
    count: i64,
}

impl Total {
    fn add(&mut self, value: i64) {
        self.sum += i128::from(value);
        self.count += 1;
    }
}

/// `sum(int8)`, a numeric.
#[derive(Debug)]
struct SumNumeric;

impl Step for SumNumeric {
    type Of = i64;
    type State = Total;
    const RESULT: Kind = Kind::Numeric;

    fn step(state: &mut Total, value: i64) -> Result<(), ExecError> {
        state.add(value);
        Ok(())
    }

    fn end(state: Total, out: &mut Vector, row: usize) -> Result<(), ExecError> {
        if state.count == 0 {
            return out.set_null(row, true);
        }
        numeric(
            out,
            row,
            state.sum.is_negative(),
            state.sum.unsigned_abs(),
            0,
        )
    }
}

/// `avg` of int2, int4 and int8, a numeric.
#[derive(Debug)]
struct AvgInt<T>(std::marker::PhantomData<T>);

impl<T> Step for AvgInt<T>
where
    T: Cell + Into<i64> + std::fmt::Debug + Send + 'static,
{
    type Of = T;
    type State = Total;
    const RESULT: Kind = Kind::Numeric;

    fn step(state: &mut Total, value: T) -> Result<(), ExecError> {
        state.add(value.into());
        Ok(())
    }

    fn end(state: Total, out: &mut Vector, row: usize) -> Result<(), ExecError> {
        if state.count == 0 {
            return out.set_null(row, true);
        }
        let (sum, count) = (state.sum.unsigned_abs(), state.count.unsigned_abs().into());
        let scale = quotient_scale(sum, count);
        let (mut digits, mut left) = (sum / count, sum % count);
        for _ in 0..scale {
            left *= 10;
            digits = digits * 10 + left / count;
            left %= count;
        }
        // Half goes away from 0.
        digits += u128::from(left * 2 >= count);
        numeric(out, row, state.sum.is_negative(), digits, scale)
    }
}

/// How many digits after the point PG 17 gives the quotient of two whole numbers
/// (`select_div_scale`): 16 that count at least, in steps of its digits, which are four of ours.
fn quotient_scale(sum: u128, count: u128) -> u16 {
    let first = |mut number: u128| {
        let mut weight = 0;
        while number >= 10_000 {
            number /= 10_000;
            weight += 1;
        }
        (weight, number)
    };
    let ((over, a), (under, b)) = (first(sum), first(count));
    let weight: i32 = over - under - i32::from(a <= b);
    // From 0 to 36.
    u16::try_from(16 - weight * 4).unwrap_or(0)
}

/// Write a finite numeric of these digits, so many of them after the point: as [`Num::Small`]
/// whenever it is one (V5 of [`crate::vector`]), else with a byte for each digit.
fn numeric(
    out: &mut Vector,
    row: usize,
    negative: bool,
    digits: u128,
    scale: u16,
) -> Result<(), ExecError> {
    let small = i128::try_from(digits).map(|digits| if negative { -digits } else { digits });
    let small = small.ok().and_then(|digits| i64::try_from(digits).ok());
    let cell = match small {
        Some(digits) => Num::Small { digits, scale },
        None => {
            // The sign, the scale and the count in 9 bytes, then at most 39 digits.
            let mut bytes = [0; 48];
            let (mut left, mut from) = (digits, bytes.len());
            while left > 0 {
                from -= 1;
                // Below 10.
                bytes[from] = (left % 10) as u8;
                left /= 10;
            }
            let count = (bytes.len() - from) as u32;
            let head = from - 9;
            bytes[head] = u8::from(negative);
            bytes[head + 1..head + 5].copy_from_slice(&u32::from(scale).to_be_bytes());
            bytes[head + 5..from].copy_from_slice(&count.to_be_bytes());
            Num::Big(out.store(&bytes[head..])?)
        }
    };
    out.cells_mut::<Num>()?[row] = cell;
    Ok(())
}

#[cold]
fn overflow() -> ExecError {
    ExecError::data("22003", "value out of range: overflow")
}

/// `sum` of a float: its own type's addition, from the first value on, so `-0` stays.
macro_rules! sum_float {
    ($name:ident, $float:ty, $kind:ident) => {
        #[derive(Debug)]
        struct $name;

        impl Step for $name {
            type Of = $float;
            type State = Option<$float>;
            const RESULT: Kind = Kind::$kind;

            fn step(state: &mut Option<$float>, value: $float) -> Result<(), ExecError> {
                *state = Some(match *state {
                    None => value,
                    Some(before) => {
                        let sum = before + value;
                        if sum.is_infinite() && !before.is_infinite() && !value.is_infinite() {
                            return Err(overflow());
                        }
                        sum
                    }
                });
                Ok(())
            }

            fn end(state: Option<$float>, out: &mut Vector, row: usize) -> Result<(), ExecError> {
                put(state, out, row)
            }
        }
    };
}

sum_float!(SumFloat4, f32, Float4);
sum_float!(SumFloat8, f64, Float8);

/// PG 17's state for the average and the variance of floats (`float8_accum`): how many, their sum,
/// and the sum of the squares of their distances from the mean. The average does not read the
/// last, but it is an error when finite values take it past what a float8 holds.
#[derive(Debug, Clone, Copy, Default)]
struct Spread {
    count: f64,
    sum: f64,
    squares: f64,
}

/// `avg` of float4 and float8, a float8.
#[derive(Debug)]
struct AvgFloat<T>(std::marker::PhantomData<T>);

impl<T> Step for AvgFloat<T>
where
    T: Cell + Into<f64> + std::fmt::Debug + Send + 'static,
{
    type Of = T;
    type State = Spread;
    const RESULT: Kind = Kind::Float8;

    fn step(state: &mut Spread, value: T) -> Result<(), ExecError> {
        let (before, value) = (*state, value.into());
        state.count += 1.0;
        state.sum += value;
        if before.count > 0.0 {
            let distance = value * state.count - state.sum;
            state.squares += distance * distance / (state.count * before.count);
            if state.sum.is_infinite() || state.squares.is_infinite() {
                if !before.sum.is_infinite() && !value.is_infinite() {
                    return Err(overflow());
                }
                state.squares = f64::NAN;
            }
        }
        Ok(())
    }

    fn end(state: Spread, out: &mut Vector, row: usize) -> Result<(), ExecError> {
        put(
            (state.count > 0.0).then(|| state.sum / state.count),
            out,
            row,
        )
    }
}

/// `bool_and`, and `bool_or`.
#[derive(Debug)]
struct Bools<const AND: bool>;

impl<const AND: bool> Step for Bools<AND> {
    type Of = bool;
    type State = Option<bool>;
    const RESULT: Kind = Kind::Bool;

    fn step(state: &mut Option<bool>, value: bool) -> Result<(), ExecError> {
        let before = state.unwrap_or(AND);
        *state = Some(if AND {
            before && value
        } else {
            before || value
        });
        Ok(())
    }

    fn end(state: Option<bool>, out: &mut Vector, row: usize) -> Result<(), ExecError> {
        put(state, out, row)
    }
}

/// `max` and `min` of any type that has an order. Of values that are the same and look different
/// (`1.0` and `1.00`, `-0` and `0`) the last that came is the answer, as in PG 17.
///
/// A batch's best row of each group is found before anything of it is kept (A1). What a better one
/// takes the place of stays in the store until there is more of that than of what lives.
#[derive(Debug)]
struct Extreme {
    keys: Keys,
    form: Form,
    /// What a kept value is to a new one that does not take its place.
    better: Ordering,
    groups: List<Best>,
    /// The groups with a new best row in the batch in hand.
    fresh: List<u32>,
    values: RowStore,
    /// How many values there were before those of the batch in hand.
    settled: usize,
    account: Arc<dyn Account>,
}

/// Where a group's best value is.
#[derive(Debug, Clone, Copy, Default)]
struct Best {
    /// In the store.
    kept: Option<u32>,
    /// In the batch in hand.
    fresh: Option<u16>,
}

fn largest(argument: Option<Type>, account: &Arc<dyn Account>) -> Made {
    extreme(argument, Ordering::Greater, account)
}

fn smallest(argument: Option<Type>, account: &Arc<dyn Account>) -> Made {
    extreme(argument, Ordering::Less, account)
}

fn extreme(argument: Option<Type>, better: Ordering, account: &Arc<dyn Account>) -> Made {
    let ty = argument.ok_or(ExecError::Internal("min or max of nothing"))?;
    let form = ty
        .form()
        .ok_or(ExecError::Internal("min or max of no value"))?;
    Ok(Box::new(Extreme {
        keys: Keys::new([(ty, Direction::ASC)], account)?,
        form,
        better,
        groups: List::new(account),
        fresh: List::new(account),
        values: RowStore::new([form], account)?,
        settled: 0,
        account: Arc::clone(account),
    }))
}

impl Extreme {
    /// Leave out the values that are nobody's best any more, when they are the more.
    fn tidy(&mut self) -> Result<(), ExecError> {
        if self.values.len() / 2 <= self.groups.len() {
            return Ok(());
        }
        let mut kept = List::new(&self.account);
        kept.room(self.groups.len())?;
        for at in self.groups.iter().filter_map(|best| best.kept) {
            kept.push(at as usize)?;
        }
        let mut values = RowStore::new([self.form], &self.account)?;
        values.add_rows(self.values.columns(), kept.iter().copied())?;
        let with = self.groups.iter_mut().filter(|best| best.kept.is_some());
        for (best, at) in with.zip(0..) {
            best.kept = Some(at);
        }
        (self.settled, self.values) = (values.len(), values);
        Ok(())
    }
}

impl States for Extreme {
    fn prepare(&mut self, input: Input<'_>, groups: usize) -> Result<(), ExecError> {
        resize(&mut self.groups, groups)?;
        if input.rows.is_empty() {
            return Ok(());
        }
        self.fresh.room(input.rows.len().min(groups))?;
        let column = [input.column()?];
        let new = Side {
            columns: &column,
            at: &[0],
        };
        let old = Side {
            columns: self.values.columns(),
            at: &[0],
        };
        for (row, group) in input.rows {
            let best = self.groups.get_mut(*group as usize).ok_or_else(no_group)?;
            let this = (new, usize::from(*row));
            let order = match (best.fresh, best.kept) {
                (Some(at), _) => Some(self.keys.compare((new, usize::from(at)), this)?),
                (None, Some(at)) => Some(self.keys.compare((old, at as usize), this)?),
                (None, None) => None,
            };
            if order != Some(self.better) {
                if best.fresh.is_none() {
                    self.fresh.push(*group)?;
                }
                best.fresh = Some(*row);
            }
        }
        if self.values.len() + self.fresh.len() > u32::MAX as usize {
            return Err(ExecError::OutOfMemory {
                wanted: self.fresh.len(),
            });
        }
        let groups = &self.groups;
        let rows = self.fresh.iter().map(|group| {
            let fresh = groups[*group as usize].fresh;
            usize::from(fresh.unwrap_or_default())
        });
        self.values.add_rows(&column, rows)?;
        Ok(())
    }

    fn apply(&mut self, _: Input<'_>) -> Result<Option<Fault>, ExecError> {
        for (group, at) in self.fresh.iter().zip(self.settled..) {
            // Below what was seen to be there.
            self.groups[*group as usize] = Best {
                kept: Some(at as u32),
                fresh: None,
            };
        }
        self.fresh.truncate(0);
        self.settled = self.values.len();
        match self.tidy() {
            // As it was: it asks again after the next batch.
            Err(ExecError::OutOfMemory { .. }) => Ok(None),
            done => done.map(|()| None),
        }
    }

    fn truncate(&mut self, groups: usize) {
        for group in self.fresh.iter() {
            if let Some(best) = self.groups.get_mut(*group as usize) {
                best.fresh = None;
            }
        }
        self.fresh.truncate(0);
        self.groups.truncate(groups);
        if groups == 0 {
            self.settled = 0;
        }
        self.values.truncate(self.settled);
    }

    fn give(&self, groups: Range<usize>, account: &Arc<dyn Account>) -> Result<Vector, ExecError> {
        let groups = self.groups.get(groups).ok_or_else(no_group)?;
        let mut out = Vector::new(self.form, groups.len(), account)?;
        for (row, best) in groups.iter().enumerate() {
            match (best.kept, self.values.columns()) {
                (None, _) => out.set_null(row, true)?,
                (Some(at), [values]) => out.copy(row, values, at as usize)?,
                _ => return Err(no_group()),
            }
        }
        Ok(out)
    }
}
