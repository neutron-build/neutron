//! The file's `wal_key` and all that is made of it (card A-7d-W1; S-STORE
//! §2.1 "The WAL key", §12.2; I-WAL-KEY).
//!
//! # Invariants this module owns
//!
//! - **One keyed hash.** The key is used through `h` alone: SipHash-2-4 of a
//!   number, as its authors publish it (`tests/wal_key.rs`: `siphash_vectors`).
//! - **A record's marks depend on its `lsn`**: its magic and the pad over its
//!   CRC come from different halves of `h(lsn)`, so one place's marks tell
//!   nothing of another's, and a told `crc` tells nothing of a magic (mutants
//!   MAGIC-CONSTANT, MAGIC-ONE-PLACE, PAD-FROM-MAGIC).
//! - **No magic has a zero byte**, so zeros never are nor complete one, and a
//!   magic with a byte zeroed is none (mutant MAGIC-ZERO-BYTE).
//! - **The key is told to nobody**: its bytes leave this module for the codec of
//!   page 0 and the metas alone, and its debug form shows none (mutant KEY-TOLD).
//!
//! # What it does not own
//!
//! Where the key comes from ([`crate::ckpt`]), where it stands and what its check
//! guards ([`crate::meta`]).

use core::fmt;

/// The secret of a file from which its WAL records take their marks (S-STORE
/// §2.1): 16 random bytes, drawn at creation and never changed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct WalKey([u8; WalKey::LEN]);

/// Nothing of the key.
impl fmt::Debug for WalKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WalKey(secret)")
    }
}

/// What a record at one `lsn` carries of the key (S-STORE §12.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Marks {
    /// The record's first four bytes. None of them is zero.
    pub magic: [u8; 4],
    /// What is xored into the CRC32C to give the `crc` field.
    pub pad: u32,
}

impl WalKey {
    /// Its length.
    pub const LEN: usize = 16;

    /// The key with these bytes.
    pub const fn new(bytes: [u8; WalKey::LEN]) -> WalKey {
        WalKey(bytes)
    }

    /// The bytes, for the codec of a header record.
    pub(crate) fn bytes(&self) -> &[u8; WalKey::LEN] {
        &self.0
    }

    /// The `key_check` that belongs to this key: the hash of 2^64 − 1, which is no
    /// record's `lsn` (§2.1).
    pub const fn check(&self) -> u64 {
        self.hash(u64::MAX)
    }

    /// The marks of a record whose own `lsn` field is `lsn` (§12.2).
    pub fn marks(&self, lsn: u64) -> Marks {
        let [m0, m1, m2, m3, p0, p1, p2, p3] = self.hash(lsn).to_le_bytes();
        Marks {
            magic: [m0, m1, m2, m3].map(|b| if b == 0 { 1 } else { b }),
            pad: u32::from_le_bytes([p0, p1, p2, p3]),
        }
    }

    /// `h(m)`: SipHash-2-4 (Aumasson and Bernstein, 2012) of `m`'s eight bytes,
    /// little-endian as the function takes and gives its numbers.
    const fn hash(&self, m: u64) -> u64 {
        let key = u128::from_le_bytes(self.0);
        // The halves: the cast keeps the low 64 bits.
        let (k0, k1) = (key as u64, (key >> 64) as u64);
        let v = [
            k0 ^ 0x736f_6d65_7073_6575,
            k1 ^ 0x646f_7261_6e64_6f6d,
            k0 ^ 0x6c79_6765_6e65_7261,
            k1 ^ 0x7465_6462_7974_6573,
        ];
        let v = word(v, m);
        // The last word: the message's length, 8, in the top byte.
        let [v0, v1, v2, v3] = word(v, 8 << 56);
        let [v0, v1, v2, v3] = round(round(round(round([v0, v1, v2 ^ 0xff, v3]))));
        v0 ^ v1 ^ v2 ^ v3
    }
}

/// Takes in one word of the message: two rounds.
const fn word([v0, v1, v2, v3]: [u64; 4], m: u64) -> [u64; 4] {
    let [v0, v1, v2, v3] = round(round([v0, v1, v2, v3 ^ m]));
    [v0 ^ m, v1, v2, v3]
}

/// SipHash's round.
const fn round([mut v0, mut v1, mut v2, mut v3]: [u64; 4]) -> [u64; 4] {
    v0 = v0.wrapping_add(v1);
    v1 = v1.rotate_left(13) ^ v0;
    v0 = v0.rotate_left(32);
    v2 = v2.wrapping_add(v3);
    v3 = v3.rotate_left(16) ^ v2;
    v0 = v0.wrapping_add(v3);
    v3 = v3.rotate_left(21) ^ v0;
    v2 = v2.wrapping_add(v1);
    v1 = v1.rotate_left(17) ^ v2;
    v2 = v2.rotate_left(32);
    [v0, v1, v2, v3]
}
