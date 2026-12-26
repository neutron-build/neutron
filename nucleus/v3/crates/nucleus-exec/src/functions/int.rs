//! int2, int4 and int8: comparison, arithmetic, bits, the casts between them, input and output
//! (PG 17 `int.c`, `int8.c`, `numutils.c`), and the casts from the floats and `width_bucket`
//! (`float.c`).
//!
//! One kernel stands for all widths. An operator of two widths computes in the wider one, which is
//! its result's, so a value of the narrower never overflows by itself.

use std::fmt::{Display, Write};

use super::{Call, Function, Pace, Stop, Volatility, binary, mapped, total, unary, word, zero};
use crate::error::ExecError;
use crate::vector::Cell;

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(38, "int2in", 1, input::<i16>),
    Function::strict(39, "int2out", 1, output::<i16>),
    Function::strict(42, "int4in", 1, input::<i32>),
    Function::strict(43, "int4out", 1, output::<i32>),
    Function::strict(63, "int2eq", 2, equal::<i16, i16>),
    Function::strict(64, "int2lt", 2, less::<i16, i16>),
    Function::strict(65, "int4eq", 2, equal::<i32, i32>),
    Function::strict(66, "int4lt", 2, less::<i32, i32>),
    Function::strict(141, "int4mul", 2, multiply::<i32, i32, i32>),
    Function::strict(144, "int4ne", 2, unequal::<i32, i32>),
    Function::strict(145, "int2ne", 2, unequal::<i16, i16>),
    Function::strict(146, "int2gt", 2, greater::<i16, i16>),
    Function::strict(147, "int4gt", 2, greater::<i32, i32>),
    Function::strict(148, "int2le", 2, at_most::<i16, i16>),
    Function::strict(149, "int4le", 2, at_most::<i32, i32>),
    Function::strict(150, "int4ge", 2, at_least::<i32, i32>),
    Function::strict(151, "int2ge", 2, at_least::<i16, i16>),
    Function::strict(152, "int2mul", 2, multiply::<i16, i16, i16>),
    Function::strict(153, "int2div", 2, divide::<i16, i16, i16>),
    Function::strict(154, "int4div", 2, divide::<i32, i32, i32>),
    Function::strict(155, "int2mod", 2, remainder::<i16>),
    Function::strict(156, "int4mod", 2, remainder::<i32>),
    Function::strict(158, "int24eq", 2, equal::<i16, i32>),
    Function::strict(159, "int42eq", 2, equal::<i32, i16>),
    Function::strict(160, "int24lt", 2, less::<i16, i32>),
    Function::strict(161, "int42lt", 2, less::<i32, i16>),
    Function::strict(162, "int24gt", 2, greater::<i16, i32>),
    Function::strict(163, "int42gt", 2, greater::<i32, i16>),
    Function::strict(164, "int24ne", 2, unequal::<i16, i32>),
    Function::strict(165, "int42ne", 2, unequal::<i32, i16>),
    Function::strict(166, "int24le", 2, at_most::<i16, i32>),
    Function::strict(167, "int42le", 2, at_most::<i32, i16>),
    Function::strict(168, "int24ge", 2, at_least::<i16, i32>),
    Function::strict(169, "int42ge", 2, at_least::<i32, i16>),
    Function::strict(170, "int24mul", 2, multiply::<i16, i32, i32>),
    Function::strict(171, "int42mul", 2, multiply::<i32, i16, i32>),
    Function::strict(172, "int24div", 2, divide::<i16, i32, i32>),
    Function::strict(173, "int42div", 2, divide::<i32, i16, i32>),
    Function::strict(176, "int2pl", 2, add::<i16, i16, i16>),
    Function::strict(177, "int4pl", 2, add::<i32, i32, i32>),
    Function::strict(178, "int24pl", 2, add::<i16, i32, i32>),
    Function::strict(179, "int42pl", 2, add::<i32, i16, i32>),
    Function::strict(180, "int2mi", 2, subtract::<i16, i16, i16>),
    Function::strict(181, "int4mi", 2, subtract::<i32, i32, i32>),
    Function::strict(182, "int24mi", 2, subtract::<i16, i32, i32>),
    Function::strict(183, "int42mi", 2, subtract::<i32, i16, i32>),
    Function::strict(212, "int4um", 1, negate::<i32>),
    Function::strict(213, "int2um", 1, negate::<i16>),
    Function::strict(237, "int2", 1, rounded::<f64, i16>),
    Function::strict(238, "int2", 1, rounded::<f32, i16>),
    Function::strict(313, "int4", 1, cast::<i16, i32>),
    Function::strict(314, "int2", 1, cast::<i32, i16>),
    Function::strict(317, "int4", 1, rounded::<f64, i32>),
    Function::strict(319, "int4", 1, rounded::<f32, i32>),
    Function::strict(320, "width_bucket", 4, bucket),
    Function::strict(460, "int8in", 1, input::<i64>),
    Function::strict(461, "int8out", 1, output::<i64>),
    Function::strict(462, "int8um", 1, negate::<i64>),
    Function::strict(463, "int8pl", 2, add::<i64, i64, i64>),
    Function::strict(464, "int8mi", 2, subtract::<i64, i64, i64>),
    Function::strict(465, "int8mul", 2, multiply::<i64, i64, i64>),
    Function::strict(466, "int8div", 2, divide::<i64, i64, i64>),
    Function::strict(467, "int8eq", 2, equal::<i64, i64>),
    Function::strict(468, "int8ne", 2, unequal::<i64, i64>),
    Function::strict(469, "int8lt", 2, less::<i64, i64>),
    Function::strict(470, "int8gt", 2, greater::<i64, i64>),
    Function::strict(471, "int8le", 2, at_most::<i64, i64>),
    Function::strict(472, "int8ge", 2, at_least::<i64, i64>),
    Function::strict(474, "int84eq", 2, equal::<i64, i32>),
    Function::strict(475, "int84ne", 2, unequal::<i64, i32>),
    Function::strict(476, "int84lt", 2, less::<i64, i32>),
    Function::strict(477, "int84gt", 2, greater::<i64, i32>),
    Function::strict(478, "int84le", 2, at_most::<i64, i32>),
    Function::strict(479, "int84ge", 2, at_least::<i64, i32>),
    Function::strict(480, "int4", 1, cast::<i64, i32>),
    Function::strict(481, "int8", 1, cast::<i32, i64>),
    Function::strict(483, "int8", 1, rounded::<f64, i64>),
    Function::strict(653, "int8", 1, rounded::<f32, i64>),
    Function::strict(714, "int2", 1, cast::<i64, i16>),
    Function::strict(754, "int8", 1, cast::<i16, i64>),
    Function::strict(837, "int82pl", 2, add::<i64, i16, i64>),
    Function::strict(838, "int82mi", 2, subtract::<i64, i16, i64>),
    Function::strict(839, "int82mul", 2, multiply::<i64, i16, i64>),
    Function::strict(840, "int82div", 2, divide::<i64, i16, i64>),
    Function::strict(841, "int28pl", 2, add::<i16, i64, i64>),
    Function::strict(852, "int48eq", 2, equal::<i32, i64>),
    Function::strict(853, "int48ne", 2, unequal::<i32, i64>),
    Function::strict(854, "int48lt", 2, less::<i32, i64>),
    Function::strict(855, "int48gt", 2, greater::<i32, i64>),
    Function::strict(856, "int48le", 2, at_most::<i32, i64>),
    Function::strict(857, "int48ge", 2, at_least::<i32, i64>),
    Function::strict(940, "mod", 2, remainder::<i16>),
    Function::strict(941, "mod", 2, remainder::<i32>),
    Function::strict(942, "int28mi", 2, subtract::<i16, i64, i64>),
    Function::strict(943, "int28mul", 2, multiply::<i16, i64, i64>),
    Function::strict(945, "int8mod", 2, remainder::<i64>),
    Function::strict(947, "mod", 2, remainder::<i64>),
    Function::strict(948, "int28div", 2, divide::<i16, i64, i64>),
    Function::strict(1230, "int8abs", 1, magnitude::<i64>),
    Function::strict(1251, "int4abs", 1, magnitude::<i32>),
    Function::strict(1253, "int2abs", 1, magnitude::<i16>),
    Function::strict(1274, "int84pl", 2, add::<i64, i32, i64>),
    Function::strict(1275, "int84mi", 2, subtract::<i64, i32, i64>),
    Function::strict(1276, "int84mul", 2, multiply::<i64, i32, i64>),
    Function::strict(1277, "int84div", 2, divide::<i64, i32, i64>),
    Function::strict(1278, "int48pl", 2, add::<i32, i64, i64>),
    Function::strict(1279, "int48mi", 2, subtract::<i32, i64, i64>),
    Function::strict(1280, "int48mul", 2, multiply::<i32, i64, i64>),
    Function::strict(1281, "int48div", 2, divide::<i32, i64, i64>),
    Function::strict(1396, "abs", 1, magnitude::<i64>),
    Function::strict(1397, "abs", 1, magnitude::<i32>),
    Function::strict(1398, "abs", 1, magnitude::<i16>),
    Function::strict(1850, "int28eq", 2, equal::<i16, i64>),
    Function::strict(1851, "int28ne", 2, unequal::<i16, i64>),
    Function::strict(1852, "int28lt", 2, less::<i16, i64>),
    Function::strict(1853, "int28gt", 2, greater::<i16, i64>),
    Function::strict(1854, "int28le", 2, at_most::<i16, i64>),
    Function::strict(1855, "int28ge", 2, at_least::<i16, i64>),
    Function::strict(1856, "int82eq", 2, equal::<i64, i16>),
    Function::strict(1857, "int82ne", 2, unequal::<i64, i16>),
    Function::strict(1858, "int82lt", 2, less::<i64, i16>),
    Function::strict(1859, "int82gt", 2, greater::<i64, i16>),
    Function::strict(1860, "int82le", 2, at_most::<i64, i16>),
    Function::strict(1861, "int82ge", 2, at_least::<i64, i16>),
    Function::strict(1892, "int2and", 2, and::<i16>),
    Function::strict(1893, "int2or", 2, or::<i16>),
    Function::strict(1894, "int2xor", 2, xor::<i16>),
    Function::strict(1895, "int2not", 1, not::<i16>),
    Function::strict(1896, "int2shl", 2, shift_left::<i16>),
    Function::strict(1897, "int2shr", 2, shift_right::<i16>),
    Function::strict(1898, "int4and", 2, and::<i32>),
    Function::strict(1899, "int4or", 2, or::<i32>),
    Function::strict(1900, "int4xor", 2, xor::<i32>),
    Function::strict(1901, "int4not", 1, not::<i32>),
    Function::strict(1902, "int4shl", 2, shift_left::<i32>),
    Function::strict(1903, "int4shr", 2, shift_right::<i32>),
    Function::strict(1904, "int8and", 2, and::<i64>),
    Function::strict(1905, "int8or", 2, or::<i64>),
    Function::strict(1906, "int8xor", 2, xor::<i64>),
    Function::strict(1907, "int8not", 1, not::<i64>),
    Function::strict(1908, "int8shl", 2, shift_left::<i64>),
    Function::strict(1909, "int8shr", 2, shift_right::<i64>),
    Function::strict(1910, "int8up", 1, same::<i64>),
    Function::strict(1911, "int2up", 1, same::<i16>),
    Function::strict(1912, "int4up", 1, same::<i32>),
    Function::strict(2558, "int4", 1, |c| mapped(c, |a: bool| i32::from(a))),
    Function::strict(5044, "gcd", 2, divisor::<i32>),
    Function::strict(5045, "gcd", 2, divisor::<i64>),
    Function::strict(5046, "lcm", 2, multiple::<i32>),
    Function::strict(5047, "lcm", 2, multiple::<i64>),
    Function::strict(6339, "random", 2, random::<i32>).with(Volatility::Volatile),
    Function::strict(6340, "random", 2, random::<i64>).with(Volatility::Volatile),
];

/// One of the three widths.
trait Int: Cell + Into<i64> + TryFrom<i64> + Display + PartialEq {
    /// The type's name in a message.
    const NAME: &'static str;
    /// The text of 22003 for a result that does not fit.
    const RANGE: &'static str;
    const BITS: u32;
    const ZERO: Self;
    const ONE: Self;
    fn adds(self, other: Self) -> (Self, bool);
    fn subtracts(self, other: Self) -> (Self, bool);
    fn multiplies(self, other: Self) -> (Self, bool);
    fn divides(self, other: Self) -> (Self, bool);
    fn remains(self, other: Self) -> Self;
    fn negates(self) -> (Self, bool);
    fn and(self, other: Self) -> Self;
    fn or(self, other: Self) -> Self;
    fn xor(self, other: Self) -> Self;
    fn not(self) -> Self;
    /// By the lowest bits of `by`, as the machine shifts for PG 17: five of them for int2 too,
    /// which C shifts as an int4.
    fn left(self, by: i32) -> Self;
    fn right(self, by: i32) -> Self;
}

macro_rules! int {
    ($int:ident, $shifted:ident, $name:literal) => {
        impl Int for $int {
            const NAME: &'static str = $name;
            const RANGE: &'static str = concat!($name, " out of range");
            const BITS: u32 = $int::BITS;
            const ZERO: $int = 0;
            const ONE: $int = 1;
            fn adds(self, other: $int) -> ($int, bool) {
                self.overflowing_add(other)
            }
            fn subtracts(self, other: $int) -> ($int, bool) {
                self.overflowing_sub(other)
            }
            fn multiplies(self, other: $int) -> ($int, bool) {
                self.overflowing_mul(other)
            }
            fn divides(self, other: $int) -> ($int, bool) {
                self.overflowing_div(other)
            }
            fn remains(self, other: $int) -> $int {
                self.wrapping_rem(other)
            }
            fn negates(self) -> ($int, bool) {
                self.overflowing_neg()
            }
            fn and(self, other: $int) -> $int {
                self & other
            }
            fn or(self, other: $int) -> $int {
                self | other
            }
            fn xor(self, other: $int) -> $int {
                self ^ other
            }
            fn not(self) -> $int {
                !self
            }
            #[allow(clippy::cast_possible_truncation)]
            fn left(self, by: i32) -> $int {
                $shifted::from(self).wrapping_shl(by.cast_unsigned()) as $int
            }
            #[allow(clippy::cast_possible_truncation)]
            fn right(self, by: i32) -> $int {
                $shifted::from(self).wrapping_shr(by.cast_unsigned()) as $int
            }
        }
    };
}

int!(i16, i32, "smallint");
int!(i32, i32, "integer");
int!(i64, i64, "bigint");

fn range<R: Int>() -> ExecError {
    ExecError::data("22003", R::RANGE)
}

type Done = Result<(), Stop>;

fn equal<A: Int, B: Int>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| a.into() == b.into())
}

fn unequal<A: Int, B: Int>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| a.into() != b.into())
}

fn less<A: Int, B: Int>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| a.into() < b.into())
}

fn greater<A: Int, B: Int>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| a.into() > b.into())
}

fn at_most<A: Int, B: Int>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| a.into() <= b.into())
}

fn at_least<A: Int, B: Int>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| a.into() >= b.into())
}

fn add<A: Cell + Into<R>, B: Cell + Into<R>, R: Int>(call: &mut Call<'_>) -> Done {
    binary(
        call,
        |a: A, b: B| a.into().adds(b.into()),
        |_, _| range::<R>(),
    )
}

fn subtract<A: Cell + Into<R>, B: Cell + Into<R>, R: Int>(call: &mut Call<'_>) -> Done {
    binary(
        call,
        |a: A, b: B| a.into().subtracts(b.into()),
        |_, _| range::<R>(),
    )
}

fn multiply<A: Cell + Into<R>, B: Cell + Into<R>, R: Int>(call: &mut Call<'_>) -> Done {
    binary(
        call,
        |a: A, b: B| a.into().multiplies(b.into()),
        |_, _| range::<R>(),
    )
}

/// The divisor for a cell that may be of no row, or of one that fails: never 0.
fn divisible<R: Int>(by: R) -> (R, bool) {
    if by == R::ZERO {
        (R::ONE, true)
    } else {
        (by, false)
    }
}

fn divide<A: Cell + Into<R>, B: Cell + Into<R>, R: Int>(call: &mut Call<'_>) -> Done {
    binary(
        call,
        |a: A, b: B| {
            let (by, none) = divisible::<R>(b.into());
            let (value, over) = a.into().divides(by);
            (value, over | none)
        },
        |_, b| {
            if b.into() == R::ZERO {
                zero()
            } else {
                range::<R>()
            }
        },
    )
}

fn remainder<R: Int>(call: &mut Call<'_>) -> Done {
    binary(
        call,
        |a: R, b: R| {
            let (by, none) = divisible(b);
            (a.remains(by), none)
        },
        |_, _| zero(),
    )
}

fn and<R: Int>(call: &mut Call<'_>) -> Done {
    total(call, R::and)
}

fn or<R: Int>(call: &mut Call<'_>) -> Done {
    total(call, R::or)
}

fn xor<R: Int>(call: &mut Call<'_>) -> Done {
    total(call, R::xor)
}

fn not<R: Int>(call: &mut Call<'_>) -> Done {
    mapped(call, R::not)
}

fn shift_left<R: Int>(call: &mut Call<'_>) -> Done {
    total(call, R::left)
}

fn shift_right<R: Int>(call: &mut Call<'_>) -> Done {
    total(call, R::right)
}

fn same<R: Int>(call: &mut Call<'_>) -> Done {
    mapped(call, |a: R| a)
}

fn negate<R: Int>(call: &mut Call<'_>) -> Done {
    unary(call, R::negates, |_| range::<R>())
}

fn magnitude<R: Int>(call: &mut Call<'_>) -> Done {
    let positive = |a: R| {
        if a.into() < 0 {
            a.negates()
        } else {
            (a, false)
        }
    };
    unary(call, positive, |_| range::<R>())
}

fn cast<A: Int, R: Int>(call: &mut Call<'_>) -> Done {
    unary(call, |a: A| fitting::<R>(Some(a.into())), |_| range::<R>())
}

/// A float's nearest whole number, the even one of two.
#[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
fn rounded<A: Cell + Into<f64>, R: Int>(call: &mut Call<'_>) -> Done {
    // Two to the 63rd, the least value's size and just too great for the greatest.
    let end = -(i64::MIN as f64);
    let of = |a: A| {
        let whole = a.into().round_ties_even();
        fitting::<R>((-end..end).contains(&whole).then_some(whole as i64))
    };
    unary(call, of, |_| range::<R>())
}

/// `width_bucket(value, first, last, count)`: which of `count` parts of one width between the
/// bounds the value is in, 0 before them and `count + 1` behind them.
#[allow(clippy::cast_possible_truncation)]
fn bucket(call: &mut Call<'_>) -> Done {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let float = |place: usize| -> Result<f64, ExecError> {
            let arg = &call.args[place];
            Ok(arg.cells::<f64>()?[row * arg.stride()])
        };
        let (mut value, mut first, mut last) = (float(0)?, float(1)?, float(2)?);
        let count = call.args[3].cells::<i32>()?[row * call.args[3].stride()];
        let refused = |message| Err(Stop::at(row, ExecError::data("2201G", message)));
        if count <= 0 {
            return refused("count must be greater than zero");
        }
        if value.is_nan() || first.is_nan() || last.is_nan() {
            return refused("operand, lower bound, and upper bound cannot be NaN");
        }
        if first.is_infinite() || last.is_infinite() {
            return refused("lower and upper bounds must be finite");
        }
        if first == last {
            return refused("lower bound cannot equal upper bound");
        }
        if first > last {
            // Bounds that go down are those that go up of what is below zero for above.
            (value, first, last) = (-value, -first, -last);
        }
        let at = if value < first {
            0
        } else if value >= last {
            let behind = count.checked_add(1);
            behind.ok_or_else(|| Stop::at(row, range::<i32>()))?
        } else {
            let share = if (last - first).is_infinite() {
                (value / 2.0 - first / 2.0) / (last / 2.0 - first / 2.0)
            } else {
                (value - first) / (last - first)
            };
            // The share may be rounded up to 1.
            let before = (f64::from(count) * share) as i32;
            before.min(count - 1) + 1
        };
        call.out.cells_mut::<i32>()?[row] = at;
    }
    Ok(())
}

/// The value in this width, and whether it has none there.
fn fitting<R: Int>(value: Option<i64>) -> (R, bool) {
    let value = value.and_then(|value| R::try_from(value).ok());
    (value.unwrap_or(R::ZERO), value.is_none())
}

/// The greatest common divisor. At most 92 turns for the widest values, so no look at a cancel.
fn common<R: Int>(a: R, b: R) -> u64 {
    let (mut a, mut b) = (a.into().unsigned_abs(), b.into().unsigned_abs());
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

fn divisor<R: Int>(call: &mut Call<'_>) -> Done {
    let of = |a: R, b: R| fitting::<R>(i64::try_from(common(a, b)).ok());
    binary(call, of, |_, _| range::<R>())
}

/// The least common multiple; 0 when one of them is 0.
fn multiple<R: Int>(call: &mut Call<'_>) -> Done {
    let of = |a: R, b: R| {
        let parts = a.into().unsigned_abs() / common(a, b).max(1);
        let value = parts.checked_mul(b.into().unsigned_abs());
        fitting::<R>(value.and_then(|value| i64::try_from(value).ok()))
    };
    binary(call, of, |_, _| range::<R>())
}

/// `random(least, most)`: each value between them, both among them, as likely as another. The
/// bytes are the host's, so nothing repeats them: `setseed` is refused.
fn random<R: Int>(call: &mut Call<'_>) -> Done {
    let (least, most) = (call.args[0].stride(), call.args[1].stride());
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let least: i64 = call.args[0].cells::<R>()?[row * least].into();
        let most: i64 = call.args[1].cells::<R>()?[row * most].into();
        if least > most {
            let message = "lower bound must be less than or equal to upper bound";
            return Err(Stop::at(row, ExecError::data("22023", message)));
        }
        // How far above the least it may lie, and that many bits at once until they are no more.
        let span = most.wrapping_sub(least).cast_unsigned();
        let above = loop {
            let mut bytes = [0; 8];
            call.cx.host.random(&mut bytes)?;
            let bits = u64::from_le_bytes(bytes);
            let above = bits.checked_shr(span.leading_zeros()).unwrap_or(0);
            if above <= span {
                break above;
            }
            call.cx.interrupted()?;
        };
        let (value, over) = fitting::<R>(Some(least.wrapping_add_unsigned(above)));
        if over {
            return Err(ExecError::Internal("a random number beyond its bounds").into());
        }
        call.out.cells_mut::<R>()?[row] = value;
    }
    Ok(())
}

fn input<R: Int>(call: &mut Call<'_>) -> Done {
    let mut pace = Pace::new(call.cx);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = parse::<R>(&mut pace, call.args[0].get_text(row)?);
        call.out.cells_mut::<R>()?[row] = value.map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

/// PG 17 `pg_strtoint32_safe` and its two like: spaces, a sign, digits in base 10, 16, 8 or 2,
/// with one underscore between two digits or before the first of another base.
fn parse<R: Int>(pace: &mut Pace<'_>, text: &str) -> Result<R, ExecError> {
    let account = &pace.cx.account;
    let invalid = || super::invalid(account, R::NAME, text);
    let word = word(pace, text)?;
    let (negative, word) = match word.as_bytes() {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        all => (false, all),
    };
    let (base, digits) = match word {
        [b'0', b'x' | b'X', rest @ ..] => (16, rest),
        [b'0', b'o' | b'O', rest @ ..] => (8, rest),
        [b'0', b'b' | b'B', rest @ ..] => (2, rest),
        _ => (10, word),
    };
    let range = || {
        let message = format_args!("value \"{text}\" is out of range for type {}", R::NAME);
        ExecError::quoting("22003", message, account)
    };
    // How far below zero the type goes.
    let most = 1_u64 << (R::BITS - 1);
    let (mut value, mut last) = (0_u64, if base == 10 { b'_' } else { b'0' });
    for some in digits.chunks(Pace::PIECE) {
        pace.work(some.len())?;
        for digit in some {
            match char::from(*digit).to_digit(base) {
                // Before what follows is looked at, as PG 17 does.
                Some(_) if value > most / u64::from(base) => return Err(range()),
                Some(digit) => value = value * u64::from(base) + u64::from(digit),
                None if *digit == b'_' && last != b'_' => {}
                None => return Err(invalid()),
            }
            last = *digit;
        }
    }
    if last == b'_' || digits.is_empty() {
        return Err(invalid());
    }
    let value = if negative {
        0_i64.checked_sub_unsigned(value)
    } else {
        i64::try_from(value).ok()
    };
    value
        .and_then(|value| R::try_from(value).ok())
        .ok_or_else(range)
}

fn output<A: Int>(call: &mut Call<'_>) -> Done {
    let step = call.args[0].stride();
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = call.args[0].cells::<A>()?[row * step];
        let mut out = call.out.writer();
        // A refusal is what `finish` gives.
        let _ = write!(out, "{value}");
        out.finish(row)?;
    }
    Ok(())
}
