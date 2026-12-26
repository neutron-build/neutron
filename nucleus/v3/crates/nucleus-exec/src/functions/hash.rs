//! What hash indexes, hash partitions and `SELECT` call to hash a value (PG 17 `hashfunc.c` and
//! `hashfn.c`): of the integers and the floats so far. The values are PG 17's, for which partition a
//! row is in follows from them. The executor's own tables hash by [`crate::keys`].
//!
//! Values that are the same hash the same, whichever width they have.

use super::{Call, Function, Stop, mapped, total};

/// The family's table.
pub const FUNCTIONS: &[Function] = &[
    Function::strict(425, "hashint4extended", 2, |c| {
        seeded(c, |a: i32| Some(one(a)))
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

fn plain<A: crate::vector::Cell>(
    call: &mut Call<'_>,
    of: impl Fn(A) -> Option<Words>,
) -> Result<(), Stop> {
    mapped(call, |a: A| {
        of(a).map_or(0, |words| hashed(words, 0).1.cast_signed())
    })
}

fn seeded<A: crate::vector::Cell>(
    call: &mut Call<'_>,
    of: impl Fn(A) -> Option<Words>,
) -> Result<(), Stop> {
    total(call, |a: A, seed: i64| {
        of(a).map_or(seed, |words| {
            let (high, low) = hashed(words, seed.cast_unsigned());
            (u64::from(high) << 32 | u64::from(low)).cast_signed()
        })
    })
}

/// Bob Jenkins' hash (lookup3) of up to eight bytes, as `hash_bytes_extended` runs it.
#[allow(clippy::cast_possible_truncation)] // The two halves of the seed.
fn hashed((first, second, bytes): Words, seed: u64) -> (u32, u32) {
    let start = 0x9e37_79b9_u32.wrapping_add(bytes).wrapping_add(3_923_095);
    let (mut a, mut b, mut c) = (start, start, start);
    if seed != 0 {
        a = a.wrapping_add((seed >> 32) as u32);
        b = b.wrapping_add(seed as u32);
        for turn in [[4, 6, 8], [16, 19, 4]] {
            a = a.wrapping_sub(c) ^ c.rotate_left(turn[0]);
            c = c.wrapping_add(b);
            b = b.wrapping_sub(a) ^ a.rotate_left(turn[1]);
            a = a.wrapping_add(c);
            c = c.wrapping_sub(b) ^ b.rotate_left(turn[2]);
            b = b.wrapping_add(a);
        }
    }
    a = a.wrapping_add(first);
    b = b.wrapping_add(second);
    for turn in [[14, 11, 25], [16, 4, 14]] {
        c = (c ^ b).wrapping_sub(b.rotate_left(turn[0]));
        a = (a ^ c).wrapping_sub(c.rotate_left(turn[1]));
        b = (b ^ a).wrapping_sub(a.rotate_left(turn[2]));
    }
    c = (c ^ b).wrapping_sub(b.rotate_left(24));
    (b, c)
}
