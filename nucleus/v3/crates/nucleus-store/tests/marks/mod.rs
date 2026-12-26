//! What a record carries of its file's key, from S-STORE §12.2's sentences and
//! never from `nucleus_store::key`: the hash is std's own SipHash-2-4.

/// `h(m)` of §2.1 with the key `key`.
#[allow(deprecated)] // std's only SipHash-2-4 with a key of one's own.
pub fn h(key: &[u8; 16], m: u64) -> u64 {
    use std::hash::{Hasher, SipHasher};
    let half = |at: usize| u64::from_le_bytes(std::array::from_fn(|i| key[at + i]));
    let mut hasher = SipHasher::new_with_keys(half(0), half(8));
    hasher.write(&m.to_le_bytes());
    hasher.finish()
}

/// The magic and the pad of a record whose `lsn` field is `lsn`: the first four
/// bytes of `h(lsn)`, a zero byte replaced by 1, and the last four.
pub fn marks(key: &[u8; 16], lsn: u64) -> ([u8; 4], u32) {
    let b = h(key, lsn).to_le_bytes();
    let magic = [b[0], b[1], b[2], b[3]].map(|x| x.max(1));
    (magic, u32::from_le_bytes([b[4], b[5], b[6], b[7]]))
}
