//! The two-phase seal (S-STORE §12.2's order of sealing and design note;
//! card A-6a, Work 4).
//!
//! A record's `crc` covers its `lsn`, `prev_lsn`, `prev_crc` and `stamp`, which
//! are known only when its position is reserved, inside the append critical
//! section (§12.4), and its `commit_ts`, which a commit draws in the
//! I-WAL-TS-ORDER section around that reservation. CRC32C is affine, so the
//! work splits in two:
//! - [`encode`](crate::wal::encode) writes the record with those fields, the
//!   magic and `crc` zero and computes the CRC of the payload, bytes 57..`len`:
//!   the O(len) work, done before either section is entered;
//! - [`Unsealed::seal`] writes the three chain fields and the stamp, and
//!   `Unsealed::seal_at` the header's `commit_ts` as well (card A-6c); then
//!   the CRC of the header's bytes 12..57, 45 bytes, is taken and combined
//!   with the payload's by the CRC32C combine, and last the magic and the pad of
//!   the record's `lsn` go in: O(log len) work and one keyed hash, taking no
//!   lock, starting no I/O and waiting for nothing, so it may run inside the
//!   append critical section (§12.4).
//!
//! Invariants this file owns:
//! - a [`Sealed`] record's `crc` field is the CRC32C of its bytes 12..`len` xor
//!   the pad of its `lsn` (§12.2; mutant STAMP-UNSEEDED), and [`Sealed::crc`]
//!   returns it: the field as it stands, which the next record names;
//! - a stamp is the distance from the `durable_end` it was given up to the
//!   record's `lsn`, under the `crc`, or all-ones, no claim, where that does not
//!   fit (§12.2; mutants STAMP-WRAPS, STAMP-OUTSIDE-CRC);
//! - [`crc32c_combine`] gives the CRC32C of `A ‖ B` from the CRCs of `A`
//!   and `B` and the length of `B`.
//!
//! Sealing order is the writer's discipline: a record's `crc` is final only
//! once its predecessor's is (§12.2; mutant SEAL-STALE-HEAD, card A-6c).
//! [`Unsealed::seal`] takes `prev_crc` and `durable_end` as given; the codec
//! cannot see the order, nor what is durable.

use crate::crc::crc32c;
use crate::key::WalKey;
use crate::store::StoreError;
use crate::wal::record::{
    COMMIT_TS_AT, CRC_AT, LSN_AT, PREV_CRC_AT, PREV_LSN_AT, RECORD_HEADER_LEN, STAMP_AT,
};

/// The reflected Castagnoli polynomial, as in `crate::crc` (§2.1
/// `checksum_alg` 1), whose constant is private to that module.
pub(crate) const POLY: u32 = 0x82F6_3B78;

/// The chain head at reservation (§12.2): the record's reserved position,
/// and the start and `crc` of the record reserved just before it; and how far the
/// log was durable by then.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Chain {
    /// The record's own start position (§12.2 `lsn`).
    pub lsn: u64,
    /// The start of the record reserved just before it; all-ones if none
    /// (§12.2 `prev_lsn`; [`PREV_NONE`](crate::wal::PREV_NONE)).
    pub prev_lsn: u64,
    /// The `crc` field of that record, once sealed; 0 if none (§12.2
    /// `prev_crc`).
    pub prev_crc: u32,
    /// `durable_end` (§12.4) as read at some time before the seal: every byte
    /// below it is durable. It is never above `lsn`.
    pub durable_end: u64,
}

impl Chain {
    /// The `stamp` field: the distance from `durable_end` up to `lsn`, all-ones if
    /// that is `2^32 − 1` or more (§12.2).
    fn stamp(&self) -> u32 {
        self.lsn
            .checked_sub(self.durable_end)
            .and_then(|d| u32::try_from(d).ok())
            .unwrap_or(u32::MAX)
    }
}

/// A record [`encode`](crate::wal::encode) wrote with the seal's fields zero,
/// carrying the CRC32C of its payload (§12.2's design note). It holds at least
/// the 57-byte header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsealed {
    /// The whole record; the magic, `crc`, `lsn`, `prev_lsn`, `prev_crc` and
    /// `stamp` zero.
    bytes: Vec<u8>,
    /// `bytes.len()`, the record's `len`, at least 57.
    len: u32,
    /// The CRC32C of the payload, bytes 57..`len`.
    payload_crc: u32,
}

impl Unsealed {
    /// Wraps an encoded record and computes the CRC of its payload. `Invalid` if
    /// `bytes` is shorter than a header or longer than `u32::MAX`, which `encode`
    /// never makes.
    pub(crate) fn new(bytes: Vec<u8>) -> Result<Self, StoreError> {
        let len = u32::try_from(bytes.len()).ok();
        let payload = bytes.get(RECORD_HEADER_LEN..);
        let (Some(len), Some(payload)) = (len, payload) else {
            return Err(StoreError::Invalid(format!(
                "an unsealed WAL record of {} bytes is not between 57 and u32::MAX bytes",
                bytes.len()
            )));
        };
        let payload_crc = crc32c(0, payload);
        Ok(Self {
            bytes,
            len,
            payload_crc,
        })
    }

    /// The record's length in bytes, its `len` field (§12.2): what the
    /// placement rule needs at reservation ([`place`](crate::wal::place)).
    #[expect(
        clippy::len_without_is_empty,
        reason = "a record is never empty: it holds at least its 57-byte header"
    )]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Finishes the record at reservation (§12.2's design note) for the file
    /// whose key is `key`: writes `chain`'s `lsn`, `prev_lsn` and `prev_crc` at
    /// bytes 12..32, the stamp at 32..36, the magic at 0..4, and at bytes 8..12
    /// the CRC32C of bytes 12..`len` xor the pad, computed as the combine of
    /// the CRC of bytes 12..57 with the CRC [`encode`](crate::wal::encode)
    /// took of the payload, bytes 57..`len`. The header's `commit_ts` stays
    /// as encoded. Its cost is a 45-byte CRC, an O(log len) combine and one keyed
    /// hash; it takes no lock, starts no I/O and waits for nothing (§12.4).
    pub fn seal(self, chain: Chain, key: &WalKey) -> Sealed {
        self.finish(chain, key, None)
    }

    /// [`Unsealed::seal`] with the header's `commit_ts`, bytes 49..57, set
    /// to `ts` first (§12.4, I-WAL-TS-ORDER: the ts is assigned in the
    /// critical section that holds the reservation, after the record was
    /// encoded). The caller keeps [`encode`](crate::wal::encode)'s rule: a
    /// Commit or a CommitMarker, and a `ts` neither 0 nor `u64::MAX`.
    pub(crate) fn seal_at(self, chain: Chain, key: &WalKey, ts: u64) -> Sealed {
        self.finish(chain, key, Some(ts))
    }

    /// The seal: the header's late fields, then the CRC of bytes 12..57
    /// combined with the payload's, then the marks of the record's place.
    fn finish(self, chain: Chain, key: &WalKey, ts: Option<u64>) -> Sealed {
        let Unsealed {
            mut bytes,
            len,
            payload_crc,
        } = self;
        overwrite(&mut bytes, LSN_AT, &chain.lsn.to_le_bytes());
        overwrite(&mut bytes, PREV_LSN_AT, &chain.prev_lsn.to_le_bytes());
        overwrite(&mut bytes, PREV_CRC_AT, &chain.prev_crc.to_le_bytes());
        overwrite(&mut bytes, STAMP_AT, &chain.stamp().to_le_bytes());
        if let Some(ts) = ts {
            overwrite(&mut bytes, COMMIT_TS_AT, &ts.to_le_bytes());
        }
        // `new` checked that the header is there, so the range exists.
        let header = bytes.get(LSN_AT..RECORD_HEADER_LEN).unwrap_or_default();
        let payload_len = u64::from(len).saturating_sub(RECORD_HEADER_LEN as u64);
        let marks = key.marks(chain.lsn);
        let crc = crc32c_combine(crc32c(0, header), payload_crc, payload_len) ^ marks.pad;
        overwrite(&mut bytes, 0, &marks.magic);
        overwrite(&mut bytes, CRC_AT, &crc.to_le_bytes());
        Sealed {
            bytes,
            crc,
            lsn: chain.lsn,
        }
    }
}

/// A finished record: every field written, its magic and its `crc` those of its
/// place (§12.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sealed {
    /// The whole record.
    bytes: Vec<u8>,
    /// Its `crc` field.
    crc: u32,
    /// Its `lsn` field.
    lsn: u64,
}

impl Sealed {
    /// The record's bytes, ready to be written at its `lsn` (§12.2).
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The record's bytes, owned, ready to be written at its `lsn` (§12.2).
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// The record's `crc` field: the value the next record's `prev_crc`
    /// takes, once this one is sealed (§12.2, the chain head).
    pub fn crc(&self) -> u32 {
        self.crc
    }

    /// The record's `lsn`, its reserved position (§12.2).
    pub fn lsn(&self) -> u64 {
        self.lsn
    }
}

/// Writes `src` over `dst` from byte `at`. The caller keeps `at +
/// src.len()` within `dst`: an [`Unsealed`] record holds its whole header.
fn overwrite(dst: &mut [u8], at: usize, src: &[u8]) {
    for (d, s) in dst.iter_mut().skip(at).zip(src) {
        *d = *s;
    }
}

/// The CRC32C of `A ‖ B` from `crc1 = crc32c(0, A)`, `crc2 = crc32c(0, B)`
/// and `len2 = |B|` (card A-6a, Work 4).
///
/// zlib's `crc32_combine` algorithm, written new for the reflected
/// Castagnoli polynomial: running `|B|` zero bytes through the CRC register
/// is linear over GF(2), so it is a 32 × 32 matrix, built here by repeated
/// squaring from the operator for one zero bit and applied to `crc1` for
/// each set bit of `len2`; the pre- and post-inversion that both CRCs carry
/// cancel, leaving that product XOR `crc2`. Its cost is O(log `len2`)
/// matrix squarings of 32 rows each, and it takes no lock, starts no I/O
/// and waits for nothing.
fn crc32c_combine(crc1: u32, crc2: u32, len2: u64) -> u32 {
    // The operator for one zero bit: row 0 is the polynomial, and row n
    // (n ≥ 1) is 1 << (n − 1).
    let mut odd = [0u32; 32];
    let rows = core::iter::once(POLY).chain((0..31).map(|n| 1u32 << n));
    for (row, v) in odd.iter_mut().zip(rows) {
        *row = v;
    }
    // Two zero bits, then four.
    let mut even = gf2_square(&odd);
    odd = gf2_square(&even);
    let mut crc1 = crc1;
    let mut len2 = len2;
    // Each pass squares the operator once more (the first gives one zero
    // byte) and applies it when the matching bit of `len2` is set, with
    // `even` and `odd` taking turns.
    while len2 != 0 {
        even = gf2_square(&odd);
        if len2 & 1 != 0 {
            crc1 = gf2_times(&even, crc1);
        }
        len2 >>= 1;
        if len2 == 0 {
            break;
        }
        odd = gf2_square(&even);
        if len2 & 1 != 0 {
            crc1 = gf2_times(&odd, crc1);
        }
        len2 >>= 1;
    }
    crc1 ^ crc2
}

/// The product of the 32 × 32 GF(2) matrix `mat` (row `n` is the image of
/// bit `n`) with the vector `vec`.
fn gf2_times(mat: &[u32; 32], vec: u32) -> u32 {
    let mut sum = 0;
    let mut vec = vec;
    for row in mat {
        if vec == 0 {
            break;
        }
        if vec & 1 != 0 {
            sum ^= row;
        }
        vec >>= 1;
    }
    sum
}

/// The square of the 32 × 32 GF(2) matrix `mat`.
fn gf2_square(mat: &[u32; 32]) -> [u32; 32] {
    let mut square = [0u32; 32];
    for (s, row) in square.iter_mut().zip(mat) {
        *s = gf2_times(mat, *row);
    }
    square
}
