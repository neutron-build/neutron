//! What hash indexes, hash partitions and `SELECT` call to hash a value (PG 17 `hashfunc.c` and
//! `hashfn.c`): of the numbers so far. The values are PG 17's, for which partition a
//! row is in follows from them. The executor's own tables hash by [`crate::keys`].
//!
//! Values that are the same hash the same, whichever width they have.

use super::numeric::{cell, is_finite};
use super::{Call, Function, Pace, Stop, mapped, total};
use crate::decimal::Decimal;
use crate::error::ExecError;
use crate::vector::{Cell, Num, Vector};

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(425, "hashint4extended", 2, |c| {
        seeded(c, |a: i32| Some(one(a)))
    }),
    Function::strict(432, "hash_numeric", 1, |c| {
        numbers(c, |hash| (hash as u32).cast_signed())
    }),
    Function::strict(441, "hashint2extended", 2, |c| {
        seeded(c, |a: i16| Some(one(a.into())))
    }),
    Function::strict(442, "hashint8extended", 2, |c| {
        seeded(c, |a: i64| Some(one(folded(a))))
    }),
    Function::strict(443, "hashfloat4extended", 2, |c| {
        seeded(c, |a: f32| two(a.into()))
    }),
    Function::strict(444, "hashfloat8extended", 2, |c| seeded(c, two)),
    Function::strict(449, "hashint2", 1, |c| {
        plain(c, |a: i16| Some(one(a.into())))
    }),
    Function::strict(450, "hashint4", 1, |c| plain(c, |a: i32| Some(one(a)))),
    Function::strict(451, "hashfloat4", 1, |c| plain(c, |a: f32| two(a.into()))),
    Function::strict(452, "hashfloat8", 1, |c| plain(c, two)),
    Function::strict(780, "hash_numeric_extended", 2, |c| {
        numbers(c, u64::cast_signed)
    }),
    Function::strict(949, "hashint8", 1, |c| {
        plain(c, |a: i64| Some(one(folded(a))))
    }),
];

/// What is hashed: at most two words, and how many bytes they are.
type Words = (u32, u32, u32);

fn one(value: i32) -> Words {
    (value.cast_unsigned(), 0, 4)
}

/// A bigint that is an integer has the integer's hash.
#[allow(clippy::cast_possible_truncation)] // The two halves of it.
fn folded(value: i64) -> i32 {
    let (low, high) = (value as i32, (value >> 32) as i32);
    low ^ if value >= 0 { high } else { !high }
}

/// None for both zeros; one value for all NaNs.
#[allow(clippy::cast_possible_truncation)] // The two halves of it.
fn two(value: f64) -> Option<Words> {
    let bits = if value.is_nan() { f64::NAN } else { value }.to_bits();
    (value != 0.0).then_some((bits as u32, (bits >> 32) as u32, 8))
}

fn plain<A: Cell>(call: &mut Call<'_>, of: impl Fn(A) -> Option<Words>) -> Result<(), Stop> {
    mapped(call, |a: A| {
        of(a).map_or(0, |words| hashed(words, 0).1.cast_signed())
    })
}

fn seeded<A: Cell>(call: &mut Call<'_>, of: impl Fn(A) -> Option<Words>) -> Result<(), Stop> {
    total(call, |a: A, seed: i64| {
        of(a).map_or(seed, |words| {
            let (high, low) = hashed(words, seed.cast_unsigned());
            (u64::from(high) << 32 | u64::from(low)).cast_signed()
        })
    })
}

/// The hash of up to eight bytes.
fn hashed((first, second, bytes): Words, seed: u64) -> (u32, u32) {
    let mut hash = Lookup::new(bytes, seed);
    hash.add([first, second, 0]);
    hash.end()
}

/// Bob Jenkins' hash (lookup3), as `hash_bytes_extended` runs it, and `hash_bytes` with the seed 0.
struct Lookup {
    a: u32,
    b: u32,
    c: u32,
}

impl Lookup {
    /// For so many bytes.
    #[allow(clippy::cast_possible_truncation)] // The two halves of the seed.
    fn new(bytes: u32, seed: u64) -> Lookup {
        let start = 0x9e37_79b9_u32.wrapping_add(bytes).wrapping_add(3_923_095);
        let mut hash = Lookup {
            a: start,
            b: start,
            c: start,
        };
        if seed != 0 {
            hash.add([(seed >> 32) as u32, seed as u32, 0]);
            hash.mix();
        }
        hash
    }

    /// The next twelve bytes, the first of each four the lowest. Between two of them comes a
    /// [`Lookup::mix`]. Of the last ones, less than twelve, the third four begin at the second byte.
    fn add(&mut self, [a, b, c]: [u32; 3]) {
        self.a = self.a.wrapping_add(a);
        self.b = self.b.wrapping_add(b);
        self.c = self.c.wrapping_add(c);
    }

    fn mix(&mut self) {
        let Lookup { a, b, c } = self;
        for turn in [[4, 6, 8], [16, 19, 4]] {
            *a = a.wrapping_sub(*c) ^ c.rotate_left(turn[0]);
            *c = c.wrapping_add(*b);
            *b = b.wrapping_sub(*a) ^ a.rotate_left(turn[1]);
            *a = a.wrapping_add(*c);
            *c = c.wrapping_sub(*b) ^ b.rotate_left(turn[2]);
            *b = b.wrapping_add(*a);
        }
    }

    fn end(self) -> (u32, u32) {
        let Lookup {
            mut a,
            mut b,
            mut c,
        } = self;
        for turn in [[14, 11, 25], [16, 4, 14]] {
            c = (c ^ b).wrapping_sub(b.rotate_left(turn[0]));
            a = (a ^ c).wrapping_sub(c.rotate_left(turn[1]));
            b = (b ^ a).wrapping_sub(a.rotate_left(turn[2]));
        }
        c = (c ^ b).wrapping_sub(b.rotate_left(24));
        (b, c)
    }
}

/// PG 17 `hash_numeric_extended`: of the digits of base 10,000, two bytes each, and of the first
/// one's weight; neither the scale nor the sign is in it. A special value has no digits to hash.
#[allow(clippy::cast_possible_truncation)] // At most 32,768 digits.
fn number(
    (num, of): (Num, &Vector),
    seed: u64,
    value: &mut Decimal,
    pace: &mut Pace<'_>,
) -> Result<u64, ExecError> {
    if !is_finite(num) {
        return Ok(seed);
    }
    value.load(num, of, &mut |limbs| pace.work(limbs))?;
    if value.is_empty() {
        return Ok(seed.wrapping_sub(1));
    }
    let (mut left, mut fours) = value.fours();
    let mut hash = Lookup::new(2 * left as u32, seed);
    loop {
        // The iterator ends where the digits do.
        let mut next = || u32::from(fours.next().unwrap_or(0));
        let [a, b, mut c] = [(); 3].map(|()| next() | next() << 16);
        if left < 6 {
            // The lowest byte is left out.
            c <<= 8;
        }
        hash.add([a, b, c]);
        if left < 6 {
            break;
        }
        pace.work(6)?;
        hash.mix();
        left -= 6;
    }
    let (high, low) = hash.end();
    let weight = value.leading().0.cast_unsigned();
    Ok((u64::from(high) << 32 | u64::from(low)) ^ weight)
}

fn numbers<R: Cell>(call: &mut Call<'_>, of: impl Fn(u64) -> R) -> Result<(), Stop> {
    let nums = &*call.args[0];
    let seeds = call.args.get(1);
    let seeds = seeds.map(|by| Ok::<_, ExecError>((by.cells::<i64>()?, by.stride())));
    let seeds = seeds.transpose()?;
    let mut pace = Pace::new(call.cx);
    let mut value = Decimal::new(&call.cx.account);
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let seed = seeds.map_or(0, |(cells, stride)| cells[row * stride].cast_unsigned());
        let num = cell(nums, row)?;
        let hash = number((num, nums), seed, &mut value, &mut pace)?;
        call.out.cells_mut::<R>()?[row] = of(hash);
    }
    Ok(())
}
