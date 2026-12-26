//! float4 and float8: comparison, arithmetic, casts to them, whole numbers near a value, `random()`,
//! input and output (PG 17 `float.c`, `float.h`, `d2s.c`, `f2s.c`). Whatever is here is fixed to the
//! last bit by IEEE 754, so it is the same on every machine: +, -, *, /, the square root, the
//! roundings, and the reading and writing of decimals. exp, ln, the powers and the angles are not,
//! and are card C-4b-F1c's.
//!
//! One kernel stands for both widths. An operator of two widths computes in float8, which is its
//! result's.

use std::fmt::LowerExp;
use std::io::Write as _;
use std::ops::{Add, Div, Mul, Neg, Sub};
use std::str::FromStr;

use super::{Call, Function, Pace, Stop, Volatility, binary, mapped, total, unary, word, zero};
use crate::error::ExecError;
use crate::vector::Cell;

/// The family's table.
#[allow(clippy::cast_precision_loss)] // To the nearest one, as C casts for PG 17.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(200, "float4in", 1, input::<f32>),
    Function::strict(201, "float4out", 1, output::<f32>),
    Function::strict(202, "float4mul", 2, multiply::<f32, f32, f32>),
    Function::strict(203, "float4div", 2, divide::<f32, f32, f32>),
    Function::strict(204, "float4pl", 2, add::<f32, f32, f32>),
    Function::strict(205, "float4mi", 2, subtract::<f32, f32, f32>),
    Function::strict(206, "float4um", 1, negate::<f32>),
    Function::strict(207, "float4abs", 1, magnitude::<f32>),
    Function::strict(214, "float8in", 1, input::<f64>),
    Function::strict(215, "float8out", 1, output::<f64>),
    Function::strict(216, "float8mul", 2, multiply::<f64, f64, f64>),
    Function::strict(217, "float8div", 2, divide::<f64, f64, f64>),
    Function::strict(218, "float8pl", 2, add::<f64, f64, f64>),
    Function::strict(219, "float8mi", 2, subtract::<f64, f64, f64>),
    Function::strict(220, "float8um", 1, negate::<f64>),
    Function::strict(221, "float8abs", 1, magnitude::<f64>),
    Function::strict(228, "dround", 1, |c| mapped(c, f64::round_ties_even)),
    Function::strict(229, "dtrunc", 1, |c| mapped(c, f64::trunc)),
    Function::strict(230, "dsqrt", 1, root),
    Function::strict(235, "float8", 1, |c| mapped(c, |a: i16| f64::from(a))),
    Function::strict(236, "float4", 1, |c| mapped(c, |a: i16| f32::from(a))),
    Function::strict(279, "float48mul", 2, multiply::<f32, f64, f64>),
    Function::strict(280, "float48div", 2, divide::<f32, f64, f64>),
    Function::strict(281, "float48pl", 2, add::<f32, f64, f64>),
    Function::strict(282, "float48mi", 2, subtract::<f32, f64, f64>),
    Function::strict(283, "float84mul", 2, multiply::<f64, f32, f64>),
    Function::strict(284, "float84div", 2, divide::<f64, f32, f64>),
    Function::strict(285, "float84pl", 2, add::<f64, f32, f64>),
    Function::strict(286, "float84mi", 2, subtract::<f64, f32, f64>),
    Function::strict(287, "float4eq", 2, equal::<f32, f32>),
    Function::strict(288, "float4ne", 2, unequal::<f32, f32>),
    Function::strict(289, "float4lt", 2, less::<f32, f32>),
    Function::strict(290, "float4le", 2, at_most::<f32, f32>),
    Function::strict(291, "float4gt", 2, greater::<f32, f32>),
    Function::strict(292, "float4ge", 2, at_least::<f32, f32>),
    Function::strict(293, "float8eq", 2, equal::<f64, f64>),
    Function::strict(294, "float8ne", 2, unequal::<f64, f64>),
    Function::strict(295, "float8lt", 2, less::<f64, f64>),
    Function::strict(296, "float8le", 2, at_most::<f64, f64>),
    Function::strict(297, "float8gt", 2, greater::<f64, f64>),
    Function::strict(298, "float8ge", 2, at_least::<f64, f64>),
    Function::strict(299, "float48eq", 2, equal::<f32, f64>),
    Function::strict(300, "float48ne", 2, unequal::<f32, f64>),
    Function::strict(301, "float48lt", 2, less::<f32, f64>),
    Function::strict(302, "float48le", 2, at_most::<f32, f64>),
    Function::strict(303, "float48gt", 2, greater::<f32, f64>),
    Function::strict(304, "float48ge", 2, at_least::<f32, f64>),
    Function::strict(305, "float84eq", 2, equal::<f64, f32>),
    Function::strict(306, "float84ne", 2, unequal::<f64, f32>),
    Function::strict(307, "float84lt", 2, less::<f64, f32>),
    Function::strict(308, "float84le", 2, at_most::<f64, f32>),
    Function::strict(309, "float84gt", 2, greater::<f64, f32>),
    Function::strict(310, "float84ge", 2, at_least::<f64, f32>),
    Function::strict(311, "float8", 1, |c| mapped(c, |a: f32| f64::from(a))),
    Function::strict(312, "float4", 1, narrow),
    Function::strict(316, "float8", 1, |c| mapped(c, |a: i32| f64::from(a))),
    Function::strict(318, "float4", 1, |c| mapped(c, |a: i32| a as f32)),
    Function::strict(482, "float8", 1, |c| mapped(c, |a: i64| a as f64)),
    Function::strict(652, "float4", 1, |c| mapped(c, |a: i64| a as f32)),
    Function::strict(1342, "round", 1, |c| mapped(c, f64::round_ties_even)),
    Function::strict(1343, "trunc", 1, |c| mapped(c, f64::trunc)),
    Function::strict(1344, "sqrt", 1, root),
    Function::strict(1394, "abs", 1, magnitude::<f32>),
    Function::strict(1395, "abs", 1, magnitude::<f64>),
    Function::strict(1598, "random", 0, random).with(Volatility::Volatile),
    Function::strict(1608, "degrees", 1, degrees),
    Function::strict(1609, "radians", 1, radians),
    Function::strict(1610, "pi", 0, pi),
    Function::strict(1913, "float4up", 1, same::<f32>),
    Function::strict(1914, "float8up", 1, same::<f64>),
    Function::strict(2308, "ceil", 1, |c| mapped(c, f64::ceil)),
    Function::strict(2309, "floor", 1, |c| mapped(c, f64::floor)),
    Function::strict(2310, "sign", 1, sign),
    Function::strict(2320, "ceiling", 1, |c| mapped(c, f64::ceil)),
];

/// One of the two widths.
pub(super) trait Float:
    Cell
    + Into<f64>
    + PartialEq
    + Add<Output = Self>
    + Sub<Output = Self>
    + Mul<Output = Self>
    + Div<Output = Self>
    + Neg<Output = Self>
    + LowerExp
    + FromStr
{
    /// The type's name in a message.
    const NAME: &'static str;
    /// So many decimal digits always live through this type (`FLT_DIG`, `DBL_DIG`).
    const DIGITS: i32;
    /// So many are always enough to tell a value from its neighbours.
    const ENOUGH: usize;
    /// The bits of a value that is not denormal.
    const PRECISION: u32;
    /// The exponent of the lowest bit that there is.
    const LOWEST: i32;
    /// It has every power of ten up to this one.
    const TENS: u16;
    const ZERO: Self;
    fn is_infinite(self) -> bool;
    fn is_nan(self) -> bool;
    fn magnitude(self) -> Self;
    /// The nearest one.
    fn near(value: f64) -> Self;
    /// A finite value's bits as a whole number, and the exponent of the lowest of them.
    fn parts(self) -> (u64, i32);
}

macro_rules! float {
    ($float:ident, $name:literal, $digits:literal, $enough:literal, $tens:literal) => {
        impl Float for $float {
            const NAME: &'static str = $name;
            const DIGITS: i32 = $digits;
            const ENOUGH: usize = $enough;
            const PRECISION: u32 = $float::MANTISSA_DIGITS;
            const LOWEST: i32 = $float::MIN_EXP - $float::MANTISSA_DIGITS.cast_signed();
            const TENS: u16 = $tens;
            const ZERO: $float = 0.0;
            fn is_infinite(self) -> bool {
                self.is_infinite()
            }
            fn is_nan(self) -> bool {
                self.is_nan()
            }
            fn magnitude(self) -> $float {
                self.abs()
            }
            #[allow(clippy::cast_possible_truncation)]
            fn near(value: f64) -> $float {
                value as $float
            }
            fn parts(self) -> (u64, i32) {
                let (bits, stored) = (u64::from(self.to_bits()), Self::PRECISION - 1);
                let rest = bits & ((1 << stored) - 1);
                // A sign and an exponent: the exponent's bits alone.
                let exponent =
                    (bits >> stored) & u64::from($float::MAX_EXP.cast_unsigned() * 2 - 1);
                match i32::try_from(exponent) {
                    Ok(above @ 1..) => (rest | 1 << stored, Self::LOWEST + above - 1),
                    _ => (rest, Self::LOWEST),
                }
            }
        }
    };
}

float!(f32, "real", 6, 9, 10);
// Up to 22, but no u64 has more than 19.
float!(f64, "double precision", 15, 17, 19);

fn overflow() -> ExecError {
    ExecError::data("22003", "value out of range: overflow")
}

fn underflow() -> ExecError {
    ExecError::data("22003", "value out of range: underflow")
}

type Done = Result<(), Stop>;

/// NaN is the same as NaN and above all else.
fn equal<A: Float, B: Float>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| same_value(a.into(), b.into()))
}

fn unequal<A: Float, B: Float>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| !same_value(a.into(), b.into()))
}

fn less<A: Float, B: Float>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| below(a.into(), b.into()))
}

fn greater<A: Float, B: Float>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| below(b.into(), a.into()))
}

fn at_most<A: Float, B: Float>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| !below(b.into(), a.into()))
}

fn at_least<A: Float, B: Float>(call: &mut Call<'_>) -> Done {
    total(call, |a: A, b: B| !below(a.into(), b.into()))
}

#[allow(clippy::float_cmp)] // SQL's = is of the very value.
fn same_value(a: f64, b: f64) -> bool {
    (a == b) | (a.is_nan() & b.is_nan())
}

fn below(a: f64, b: f64) -> bool {
    (a < b) | (b.is_nan() & !a.is_nan())
}

/// An operator of two widths, in the wider one.
fn wide<A: Float + Into<R>, B: Float + Into<R>, R: Float>(
    call: &mut Call<'_>,
    of: impl Fn(R, R) -> (R, bool),
    fail: impl Fn(R, R) -> ExecError,
) -> Done {
    binary(
        call,
        |a: A, b: B| of(a.into(), b.into()),
        |a: A, b: B| fail(a.into(), b.into()),
    )
}

/// Whether finite numbers gave one that is not.
fn over<R: Float>(value: R, a: R, b: R) -> bool {
    value.is_infinite() & !a.is_infinite() & !b.is_infinite()
}

fn add<A: Float + Into<R>, B: Float + Into<R>, R: Float>(call: &mut Call<'_>) -> Done {
    let of = |a: R, b: R| (a + b, over(a + b, a, b));
    wide::<A, B, R>(call, of, |_, _| overflow())
}

fn subtract<A: Float + Into<R>, B: Float + Into<R>, R: Float>(call: &mut Call<'_>) -> Done {
    let of = |a: R, b: R| (a - b, over(a - b, a, b));
    wide::<A, B, R>(call, of, |_, _| overflow())
}

fn multiply<A: Float + Into<R>, B: Float + Into<R>, R: Float>(call: &mut Call<'_>) -> Done {
    let of = |a: R, b: R| {
        let value = a * b;
        let lost = (value == R::ZERO) & (a != R::ZERO) & (b != R::ZERO);
        (value, over(value, a, b) | lost)
    };
    wide::<A, B, R>(call, of, |a, b| {
        if (a * b).is_infinite() {
            overflow()
        } else {
            underflow()
        }
    })
}

fn divide<A: Float + Into<R>, B: Float + Into<R>, R: Float>(call: &mut Call<'_>) -> Done {
    let of = |a: R, b: R| {
        let value = a / b;
        let lost = (value == R::ZERO) & (a != R::ZERO) & !b.is_infinite();
        let none = (b == R::ZERO) & !a.is_nan();
        (
            value,
            (value.is_infinite() & !a.is_infinite()) | lost | none,
        )
    };
    wide::<A, B, R>(call, of, |a, b| {
        if b == R::ZERO {
            zero()
        } else if (a / b).is_infinite() {
            overflow()
        } else {
            underflow()
        }
    })
}

fn same<R: Float>(call: &mut Call<'_>) -> Done {
    mapped(call, |a: R| a)
}

fn negate<R: Float>(call: &mut Call<'_>) -> Done {
    mapped(call, |a: R| -a)
}

fn magnitude<R: Float>(call: &mut Call<'_>) -> Done {
    mapped(call, R::magnitude)
}

/// float8 to float4.
fn narrow(call: &mut Call<'_>) -> Done {
    let of = |a: f64| {
        let value = f32::near(a);
        let lost = (value == 0.0) & (a != 0.0);
        (value, (value.is_infinite() & !a.is_infinite()) | lost)
    };
    unary(call, of, |a| {
        if a.magnitude() > 1.0 {
            overflow()
        } else {
            underflow()
        }
    })
}

fn root(call: &mut Call<'_>) -> Done {
    unary(
        call,
        |a: f64| (a.sqrt(), a < 0.0),
        |_| ExecError::data("2201F", "cannot take square root of a negative number"),
    )
}

/// NaN has the sign 0, as in PG 17.
fn sign(call: &mut Call<'_>) -> Done {
    mapped(call, |a: f64| {
        f64::from(i8::from(a > 0.0) - i8::from(a < 0.0))
    })
}

/// PG 17's own constant, a degree in radians.
const DEGREE: f64 = 0.017_453_292_519_943_295;

fn degrees(call: &mut Call<'_>) -> Done {
    let of = |a: f64| {
        let value = a / DEGREE;
        (value, value.is_infinite() & !a.is_infinite())
    };
    unary(call, of, |_| overflow())
}

fn radians(call: &mut Call<'_>) -> Done {
    let of = |a: f64| {
        let value = a * DEGREE;
        (value, (value == 0.0) & (a != 0.0))
    };
    unary(call, of, |_| underflow())
}

fn pi(call: &mut Call<'_>) -> Done {
    let out = call.out.cells_mut::<f64>()?;
    for row in call.rows {
        out[usize::from(*row)] = std::f64::consts::PI;
    }
    Ok(())
}

/// `random()`: a multiple of 2^-53 from 0 on and below 1, each as likely as another, as PG 17
/// makes it. The bits are the host's, so nothing repeats them: `setseed` is refused.
#[allow(clippy::cast_precision_loss)] // 53 bits fit.
fn random(call: &mut Call<'_>) -> Done {
    for row in call.rows {
        let mut bytes = [0; 8];
        call.cx.host.random(&mut bytes)?;
        let bits = u64::from_le_bytes(bytes) >> 11;
        call.out.cells_mut::<f64>()?[usize::from(*row)] = bits as f64 / (1_u64 << 53) as f64;
    }
    Ok(())
}

fn input<R: Float>(call: &mut Call<'_>) -> Done {
    let mut pace = Pace::new(call.cx);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = parse::<R>(&mut pace, call.args[0].get_text(row)?);
        call.out.cells_mut::<R>()?[row] = value.map_err(|error| Stop::at(row, error))?;
    }
    Ok(())
}

/// How many bytes at the start are taken.
fn run(
    pace: &mut Pace<'_>,
    text: &[u8],
    mut takes: impl FnMut(u8) -> bool,
) -> Result<usize, ExecError> {
    let mut end = 0;
    for some in text.chunks(Pace::PIECE) {
        pace.work(some.len())?;
        let taken = some.iter().take_while(|byte| takes(**byte)).count();
        end += taken;
        if taken < some.len() {
            break;
        }
    }
    Ok(end)
}

fn starts(text: &[u8], with: &str) -> bool {
    let start = text.get(..with.len());
    start.is_some_and(|start| start.eq_ignore_ascii_case(with.as_bytes()))
}

/// PG 17 `float8in` and `float4in` upon glibc's `strtod`: spaces, a sign, and a decimal or a
/// hexadecimal number, `inf`, `infinity`, `nan` or `nan(letters)`, whatever the case. A number out
/// of range is one before what follows it is looked at.
pub(super) fn parse<R: Float>(pace: &mut Pace<'_>, text: &str) -> Result<R, ExecError> {
    let account = &pace.cx.account;
    let invalid = || super::invalid(account, R::NAME, text);
    let word = word(pace, text)?;
    let signed = usize::from(word.starts_with(['+', '-']));
    let bare = &word.as_bytes()[signed..];
    let (value, end) = if starts(bare, "infinity") {
        (f64::INFINITY, 8)
    } else if starts(bare, "inf") {
        (f64::INFINITY, 3)
    } else if starts(bare, "nan") {
        let mut end = 3;
        if bare.get(3) == Some(&b'(') {
            let letters = run(pace, &bare[4..], |c| c.is_ascii_alphanumeric() || c == b'_')?;
            if bare.get(4 + letters) == Some(&b')') {
                end = letters + 5;
            }
        }
        (f64::NAN, end)
    } else {
        let number = Number::new(pace, bare)?.ok_or_else(invalid)?;
        let value = number.value::<R>(pace)?;
        if value.is_infinite() || value == 0.0 && !number.zero {
            let number = &word[..signed + number.end];
            let message = format_args!("\"{number}\" is out of range for type {}", R::NAME);
            return Err(ExecError::quoting("22003", message, account));
        }
        (value, number.end)
    };
    if end < bare.len() {
        return Err(invalid());
    }
    let value = if word.starts_with('-') { -value } else { value };
    Ok(R::near(value))
}

/// Where the parts of a number without its sign are in a text.
struct Number<'a> {
    text: &'a str,
    hex: bool,
    /// Where the digits and the point begin and end.
    digits: std::ops::Range<usize>,
    /// Of ten, or of two; so far from 0 that no text has digits enough to make up for more.
    exponent: i64,
    end: usize,
    /// No digit but 0.
    zero: bool,
}

impl<'a> Number<'a> {
    /// The longest number at the start, if there is one.
    fn new(pace: &mut Pace<'_>, bare: &'a [u8]) -> Result<Option<Number<'a>>, ExecError> {
        let of = |hex: bool, start: usize, pace: &mut Pace<'_>| {
            let (mut count, mut points, mut zero) = (0_usize, 0, true);
            let length = run(pace, &bare[start..], |byte| {
                if byte == b'.' {
                    points += 1;
                    return points == 1;
                }
                let digit = char::from(byte).to_digit(if hex { 16 } else { 10 });
                count += usize::from(digit.is_some());
                zero &= digit.unwrap_or_default() == 0;
                digit.is_some()
            })?;
            Ok::<_, ExecError>((count > 0).then_some((start..start + length, zero)))
        };
        let hex = if starts(bare, "0x") {
            of(true, 2, pace)?
        } else {
            None
        };
        // `0x` alone is the number 0 and an x.
        let decimal = if hex.is_none() {
            of(false, 0, pace)?
        } else {
            None
        };
        let is_hex = hex.is_some();
        let Some((digits, zero)) = hex.or(decimal) else {
            return Ok(None);
        };
        let (mut end, mut exponent) = (digits.end, 0_i64);
        let letter = if is_hex { b'p' } else { b'e' };
        if bare
            .get(end)
            .is_some_and(|byte| byte.to_ascii_lowercase() == letter)
        {
            let sign = bare
                .get(end + 1)
                .filter(|sign| matches!(**sign, b'+' | b'-'));
            let start = end + 1 + usize::from(sign.is_some());
            let length = run(pace, &bare[start..], |byte| {
                if byte.is_ascii_digit() {
                    let more = exponent.saturating_mul(10);
                    exponent = more.saturating_add(i64::from(byte - b'0'));
                }
                byte.is_ascii_digit()
            })?;
            if length > 0 {
                end = start + length;
                // Half of it, so that what the digits add cannot run over.
                exponent = exponent.min(i64::MAX / 2);
                if sign == Some(&b'-') {
                    exponent = -exponent;
                }
            }
        }
        Ok(Some(Number {
            // It holds nothing but ASCII.
            text: std::str::from_utf8(&bare[..end]).unwrap_or_default(),
            hex: is_hex,
            digits,
            exponent,
            end,
            zero,
        }))
    }

    /// The nearest value of the type, the even one of two; infinite when it is beyond the greatest.
    fn value<R: Float>(&self, pace: &mut Pace<'_>) -> Result<f64, ExecError> {
        /// The most digits of a number halfway between two values. Of float8 it is m × 2^-k with m
        /// below 2^54 and k at most 1075, so its digits are those of m × 5^k, which is below
        /// 10^768; of float4, below 2^25 × 5^150, they are 113. So with this many digits kept, and
        /// a mark that more came, a text is on the side of every such number that it was on: none
        /// lies between two neighbours of so many digits.
        const MOST: usize = 768;
        if self.zero {
            return Ok(0.0);
        }
        if self.hex {
            return self.binary::<R>(pace);
        }
        let read = |text: &str| text.parse::<R>().map_or(f64::NAN, Into::into);
        if self.end <= MOST {
            return Ok(read(self.text));
        }
        // Its first digits, a 1 for all behind them that is not 0, and where the point stands.
        let (mut kept, mut count) = ([0; MOST + 24], 0);
        let (mut exponent, mut point, mut more) = (self.exponent, false, false);
        run(pace, &self.text.as_bytes()[self.digits.clone()], |byte| {
            if byte == b'.' {
                point = true;
                return true;
            }
            let leads = count == 0 && byte == b'0';
            if !leads && count < MOST {
                kept[count] = byte;
                count += 1;
                exponent -= i64::from(point);
            } else {
                more |= byte != b'0';
                exponent += if leads {
                    -i64::from(point)
                } else {
                    i64::from(!point)
                };
            }
            true
        })?;
        if more {
            kept[count] = b'1';
            count += 1;
            exponent -= 1;
        }
        // No value has so many digits before or behind the point.
        let exponent = exponent.clamp(-9999, 9999);
        // There is room for `e-9999`.
        let _ = write!(&mut kept[count..], "e{exponent}");
        let end = kept.iter().position(|byte| *byte == 0);
        let text = std::str::from_utf8(&kept[..end.unwrap_or_default()]);
        Ok(read(text.unwrap_or_default()))
    }

    fn binary<R: Float>(&self, pace: &mut Pace<'_>) -> Result<f64, ExecError> {
        // The first 60 bits or more, and in the lowest whether any behind them is set.
        let (mut bits, mut exponent, mut point) = (0_u64, self.exponent, false);
        run(pace, &self.text.as_bytes()[self.digits.clone()], |byte| {
            let Some(digit) = char::from(byte).to_digit(16) else {
                point = true;
                return true;
            };
            if bits >> 60 == 0 {
                bits = bits << 4 | u64::from(digit);
                exponent -= 4 * i64::from(point);
            } else {
                bits |= u64::from(digit != 0);
                exponent += 4 * i64::from(!point);
            }
            true
        })?;
        // The exponents of the highest bit and of the lowest that the type keeps.
        let highest = exponent + i64::from(bits.ilog2());
        let lowest = i64::from(R::LOWEST).max(highest + 1 - i64::from(R::PRECISION));
        if highest > 1100 {
            return Ok(f64::INFINITY);
        }
        let away = lowest - exponent;
        if away <= 0 {
            // It has no more bits than fit.
            return Ok(R::near(scaled(bits, exponent)).into());
        }
        if away > 64 {
            return Ok(0.0);
        }
        let kept = u128::from(bits) >> away;
        let (rest, half) = (u128::from(bits) - (kept << away), 1_u128 << (away - 1));
        let up = rest > half || rest == half && kept & 1 == 1;
        let kept = u64::try_from(kept).unwrap_or_default() + u64::from(up);
        Ok(R::near(scaled(kept, lowest)).into())
    }
}

/// `bits` times two to the `exponent`, of which a float8 has the value or which is beyond it.
#[allow(clippy::cast_precision_loss)]
fn scaled(bits: u64, exponent: i64) -> f64 {
    // In two steps, for the lowest powers alone are denormal, and the highest are none.
    let power = |n: i64| f64::from_bits(u64::try_from(n + 1023).unwrap_or_default() << 52);
    let first = exponent.clamp(-1000, 1000);
    bits as f64 * power(first) * power((exponent - first).clamp(-1000, 1000))
}

fn output<A: Float>(call: &mut Call<'_>) -> Done {
    let step = call.args[0].stride();
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = call.args[0].cells::<A>()?[row * step];
        let mut room = [0; 40];
        let text = written(value, call.cx.settings.extra_float_digits, &mut room);
        call.out.set_bytes(row, text)?;
    }
    Ok(())
}

/// The digits of a value without the zeros at their end, and the power of ten of the first.
struct Decimal {
    digits: [u8; 24],
    count: usize,
    power: i32,
}

impl Decimal {
    /// From what `{:e}` or, with so many digits, `{:.*e}` writes: `1.25e-7`.
    fn new<A: Float>(value: A, digits: Option<usize>) -> Decimal {
        let mut room = [0; 40];
        let _ = match digits {
            None => write!(&mut room[..], "{value:e}"),
            Some(digits) => write!(&mut room[..], "{value:.*e}", digits - 1),
        };
        let end = room.iter().position(|byte| *byte == 0).unwrap_or_default();
        let text = std::str::from_utf8(&room[..end]).unwrap_or_default();
        let (digits, power) = text.split_once('e').unwrap_or_default();
        let mut decimal = Decimal {
            digits: [b'0'; 24],
            count: 1,
            power: power.parse().unwrap_or_default(),
        };
        let digits = digits.bytes().filter(|digit| *digit != b'.');
        for (at, digit) in digits.take(24).enumerate() {
            decimal.digits[at] = digit;
            if digit != b'0' {
                decimal.count = at + 1;
            }
        }
        decimal
    }

    /// The digits as one number.
    fn number(&self) -> u64 {
        let digits = self.digits[..self.count].iter();
        digits.fold(0, |all, digit| all * 10 + u64::from(digit - b'0'))
    }

    /// Whether the value is what an input function reads from it.
    fn reads_as<A: Float>(&self, value: A) -> bool {
        let mut room = [0; 40];
        let _ = write!(&mut room[..], "{}e{}", self.number(), self.last());
        let end = room.iter().position(|byte| *byte == 0).unwrap_or_default();
        let text = std::str::from_utf8(&room[..end]).unwrap_or_default();
        text.parse::<A>().is_ok_and(|read| read == value)
    }

    /// The power of ten of the last digit.
    fn last(&self) -> i32 {
        self.power + 1 - i32::try_from(self.count).unwrap_or_default()
    }

    /// Whether it is just halfway between the value and a neighbour. A reader that rounds to the
    /// even one still finds the value, but PG 17 does not count on that.
    fn is_halfway<A: Float>(&self, value: A) -> bool {
        let (bits, exponent) = value.parts();
        let (number, ten) = (self.number(), self.last());
        // Below a power of two the neighbour is only half as far.
        let near = bits == 1 << (A::PRECISION - 1) && exponent > A::LOWEST;
        is_same((number, ten), (2 * bits + 1, exponent - 1))
            || !near && is_same((number, ten), (2 * bits - 1, exponent - 1))
            || near && is_same((number, ten), (4 * bits - 1, exponent - 2))
    }

    /// When the value is just between two texts of so many digits, the one whose last digit is
    /// even, as PG 17 takes it; Rust takes the greater.
    fn even<A: Float>(mut self, value: A) -> Decimal {
        let (bits, exponent) = value.parts();
        let (number, last) = (self.number(), self.count - 1);
        if number % 2 == 1 && is_same((2 * number - 1, self.last()), (bits, exponent + 1)) {
            self.digits[last] -= 1;
            // The lower one of a power of two may be nearer to the neighbour.
            if !self.reads_as(value) {
                self.digits[last] += 1;
            }
        }
        self
    }
}

/// Whether a number times a power of ten is another times a power of two, neither being 0.
fn is_same((decimal, ten): (u64, i32), (binary, two): (u64, i32)) -> bool {
    // Beyond this the fives alone have more bits than the other side.
    if ten.abs() > 27 {
        return false;
    }
    let fives = 5_u128.pow(ten.unsigned_abs());
    // The exponents of two are taken out of both, so what is left is odd.
    let odd = |number: u128, power: i32| {
        let zeros = number.trailing_zeros();
        (number >> zeros, power + zeros.cast_signed())
    };
    let (decimal, binary) = (u128::from(decimal), u128::from(binary));
    if ten < 0 {
        odd(decimal, ten) == odd(binary * fives, two)
    } else {
        odd(decimal * fives, ten) == odd(binary, two)
    }
}

/// PG 17 `float8out` and `float4out`: with `extra_float_digits` above 0 the fewest digits that tell
/// the value from its neighbours, the nearest to it; else so many more or fewer than
/// [`Float::DIGITS`], as `%g` writes them.
pub(super) fn written<A: Float>(value: A, extra: i32, room: &mut [u8; 40]) -> &[u8] {
    let number: f64 = value.into();
    if number.is_nan() {
        return b"NaN";
    }
    if number.is_infinite() {
        return if number > 0.0 {
            b"Infinity"
        } else {
            b"-Infinity"
        };
    }
    let size = value.magnitude();
    let (decimal, limit) = if extra > 0 {
        let mut decimal = Decimal::new(size, None);
        if number == 0.0 {
            // It has no neighbour's text near it.
        } else if decimal.is_halfway(size) {
            // With more digits there is always one: this many tell all values apart.
            for digits in decimal.count..=A::ENOUGH {
                decimal = Decimal::new(size, Some(digits));
                if !decimal.is_halfway(size) && decimal.reads_as(size) {
                    break;
                }
            }
        } else {
            decimal = decimal.even(size);
        }
        (decimal, A::DIGITS)
    } else {
        let digits = (A::DIGITS + extra).max(1);
        let decimal = Decimal::new(size, usize::try_from(digits).ok());
        (decimal, digits)
    };
    let digits = &decimal.digits[..decimal.count];
    let (first, rest) = digits.split_at(1);
    let sign: &[u8] = if number.is_sign_negative() { b"-" } else { b"" };
    let mut left = &mut room[..];
    // 40 bytes hold a sign, 17 digits, a point and `e-324`, or the zeros of four places.
    let mut put = |piece: &[u8]| _ = left.write_all(piece);
    put(sign);
    let point = usize::try_from(decimal.power + 1).unwrap_or_default();
    if !(-4..limit).contains(&decimal.power) {
        put(first);
        if !rest.is_empty() {
            put(b".");
            put(rest);
        }
        put(if decimal.power < 0 { b"e-" } else { b"e+" });
        let power = decimal.power.unsigned_abs();
        for place in [100, 10, 1] {
            if place < 100 || power >= 100 {
                put(&[b'0' + u8::try_from(power / place % 10).unwrap_or_default()]);
            }
        }
    } else if decimal.power < 0 {
        put(b"0.");
        put(&b"000"[..usize::try_from(-1 - decimal.power).unwrap_or_default()]);
        put(digits);
    } else if point >= digits.len() {
        put(digits);
        put(&b"00000000000000000"[..point - digits.len()]);
    } else {
        put(&digits[..point]);
        put(b".");
        put(&digits[point..]);
    }
    let left = left.len();
    &room[..40 - left]
}
