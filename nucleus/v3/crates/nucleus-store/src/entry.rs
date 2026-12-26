// Provenance (card A-4a): written from S-STORE §7.1–§7.3. The reference is
// card X-2's codec, nucleus/v3/spikes/e1-arm-b/src/encode.rs at
// 7ccd1cff8ef926f95a240b15d4b9c6a346251efe (`prefix_of`, `encode_key`,
// `encode_seek_newest`, `encode_key_upper`, `decode_key`), whose proptest and
// directed cases tests/entry_codec.rs ports. What the spike does not have,
// because S-STORE §7.3 assigns it later (card S-2, C-T0 v8 §2.4), is here:
// tags 2–8, the bodies their tags imply, and the write-side check.

//! Versioned entries (S-STORE §7.1–§7.3; N3 = (b), decided by X-4): the
//! entry key, the entry value's tag and body, and the check a write makes of
//! both, as byte functions. One entry is one version of one user key, or a
//! provisional entry; the tree (cards A-4a-B, A-4a-C) puts each in a Leaf
//! cell as `(entry key, entry value)`. Nothing here touches a frame, a
//! latch, the pool or the clock.
//!
//! Invariants owned here:
//! - **I-ENC-ORDER** (§7.2): "For any user keys and timestamps, the memcmp
//!   order of entry keys is (user key ascending, ts **descending**)." Why:
//!   - Escaping is a byte homomorphism, and it emits `0x00` only as the
//!     first byte of a `0x00 0xFF` pair, so `0x00 0x00` occurs in an entry
//!     key only as the terminator.
//!   - For `k1 < k2`, the whole group of `k1` sorts below the whole group of
//!     `k2`. If `k1` is a proper prefix of `k2`, the terminator's second
//!     `0x00` loses against the `0xFF` follower of an escaped zero, or
//!     against any non-zero byte.
//!   - `!ts` big-endian inverts ts order within a group.
//!   - `upper(k)` is above every entry of `k`, since `0xFF × 9` is longer
//!     than any 8-byte suffix, and below every entry of any `k' > k`, by
//!     the same argument.
//! - **I-ENC-ROUNDTRIP** (§7.2–§7.3): `decode ∘ encode = id`. An entry key
//!   is split from the right: the last 8 bytes are `!ts`, the 2 before them
//!   must be `0x00 0x00`, and the rest must unescape. A key, or a value,
//!   that does not decode is [`StoreError::Corrupt`] (XX001), never a panic,
//!   whatever its bytes.
//! - **The write side** (§7.1, §7.3; I-TAG-RESERVED's refusals, before the
//!   entry reaches a page): [`validate_entry`] refuses an entry whose key
//!   does not decode, whose suffix is `0` ("`ts = 0` and `ts = u64::MAX`
//!   are never commit timestamps"), whose value does not decode, whose tag
//!   is provisional (6–8) without the suffix `u64::MAX` or ordinary (0–5)
//!   with it, or whose tag holds an overflow chain (4, 5, 8): the caller
//!   gives the logical value, and the tree stores an overflow chain itself
//!   (§6.7).
//!
//! Tests `row_i_enc_order` and `row_i_enc_roundtrip` (tests/entry_codec.rs),
//! S-STORE §15.1's rows I-ENC-ORDER (A-4a, full) and I-ENC-ROUNDTRIP (A-4a,
//! full, with fuzz). Mutants TS-ASC, ESCAPE-OFF, TOMBSTONE-AS-VALUE,
//! DECODE-PANIC.

use crate::store::StoreError;

/// The two bytes that end the escaped user key in every entry key (§7.2).
const TERMINATOR: [u8; 2] = [0x00, 0x00];
/// What one `0x00` byte of a user key becomes (§7.2).
const ESCAPED_ZERO: [u8; 2] = [0x00, 0xFF];
/// The length of the `!ts` suffix, a big-endian `u64` (§7.2).
const TS_BYTES: usize = 8;

/// An XX001 of this module: bytes that are not an entry key or an entry
/// value (S-STORE §7.2: "A key that does not decode is XX001").
fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("an entry {what}"))
}

/// `prefix(k) = escape(k) ‖ 0x00 0x00` (S-STORE §7.2): every entry of `k`
/// starts with these bytes and no other key's entry does. Each `0x00` of
/// `k` is emitted as `0x00 0xFF`.
pub fn prefix(k: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(k.len().saturating_mul(2).saturating_add(TERMINATOR.len()));
    for &b in k {
        if b == 0x00 {
            out.extend_from_slice(&ESCAPED_ZERO);
        } else {
            out.push(b);
        }
    }
    out.extend_from_slice(&TERMINATOR);
    out
}

/// `entry_key(k, ts) = prefix(k) ‖ be64(!ts)` (S-STORE §7.2): the key of the
/// version of `k` committed at `ts`, and of the provisional entry of `k`
/// when `ts` is `u64::MAX` (§7.1). `page::entry_key_len` gives its length.
pub fn entry_key(k: &[u8], ts: u64) -> Vec<u8> {
    let mut out = prefix(k);
    out.extend_from_slice(&(!ts).to_be_bytes());
    out
}

/// `upper(k) = prefix(k) ‖ 0xFF × 9` (S-STORE §7.2): the exclusive upper
/// bound of `k`'s group. It lies above every entry of `k`, whose suffix is
/// 8 bytes, and below every entry of a key greater than `k`.
pub fn upper(k: &[u8]) -> Vec<u8> {
    let mut out = prefix(k);
    out.extend([0xFF; TS_BYTES + 1]);
    out
}

/// `seek(k, s) = entry_key(k, s)` (S-STORE §7.2): the first entry of `k`'s
/// group at or above it is the newest version of `k` with `ts ≤ s`.
pub fn seek(k: &[u8], s: u64) -> Vec<u8> {
    entry_key(k, s)
}

/// `seek_newest(k) = entry_key(k, u64::MAX) = prefix(k) ‖ 0x00 × 8`
/// (S-STORE §7.2): the head of `k`'s group, where its provisional entry is
/// and behind which its newest version is. `!u64::MAX` is 0.
pub fn seek_newest(k: &[u8]) -> Vec<u8> {
    entry_key(k, u64::MAX)
}

/// Split an entry key into its user key and its ts suffix (S-STORE §7.2
/// "Decoding"): from the right, the last 8 bytes are `!ts`, the 2 before
/// them must be `0x00 0x00`, and the rest must unescape (every `0x00`
/// followed by `0xFF`). No schema is needed. Every suffix is returned, `0`
/// and `u64::MAX` included: whether an entry with it is valid is
/// [`validate_entry`]'s to say (§7.1, §7.3).
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) for a key shorter than the terminator
/// and the suffix (10 bytes), a wrong terminator, a `0x00` of the escaped
/// part that is not followed by `0xFF` (a lone one or a trailing one), and
/// for any other bytes that are not an entry key; never a panic.
pub fn decode_key(e: &[u8]) -> Result<(Vec<u8>, u64), StoreError> {
    let split = e
        .len()
        .checked_sub(TS_BYTES)
        .ok_or_else(|| corrupt("key shorter than its ts suffix"))?;
    let ts_bytes = e
        .get(split..)
        .ok_or_else(|| corrupt("key shorter than its ts suffix"))?;
    let mut ts = [0u8; TS_BYTES];
    ts.copy_from_slice(ts_bytes);
    let ts = !u64::from_be_bytes(ts);
    // The body before the suffix: its last two bytes are the terminator.
    let body = e
        .get(..split)
        .ok_or_else(|| corrupt("key shorter than its ts suffix"))?;
    let escaped_len = body
        .len()
        .checked_sub(TERMINATOR.len())
        .ok_or_else(|| corrupt("key shorter than its terminator"))?;
    let escaped = body
        .get(..escaped_len)
        .ok_or_else(|| corrupt("key shorter than its terminator"))?;
    let terminator = body
        .get(escaped_len..)
        .ok_or_else(|| corrupt("key shorter than its terminator"))?;
    if terminator != TERMINATOR {
        return Err(corrupt("key whose terminator is not 0x00 0x00"));
    }
    // Unescape: a `0x00` in the escaped part is always the lead of a
    // `0x00 0xFF` pair, so a lone `0x00` (or a trailing one) is not ours.
    let mut key = Vec::with_capacity(escaped.len());
    let mut i = 0usize;
    while let Some(&b) = escaped.get(i) {
        if b == 0x00 {
            match escaped.get(i + 1) {
                Some(0xFF) => key.push(0x00),
                _ => {
                    return Err(corrupt(
                        "key whose escaped part has a 0x00 not followed by 0xFF",
                    ));
                }
            }
            i += 2;
        } else {
            key.push(b);
            i += 1;
        }
    }
    Ok((key, ts))
}

/// The bytes every entry key holds besides its user key's escaped bytes: the
/// terminator and the ts suffix (§7.2), so the least length of an entry key.
const ENTRY_KEY_MIN: usize = TERMINATOR.len() + TS_BYTES;

/// Whether `a` and `b` are entries of one user key (S-STORE §1 "group",
/// §7.2): both at least the terminator and the suffix (10 bytes), and equal
/// but for their last 8 bytes, the ts suffixes, which makes them of one
/// length. It reads bytes only: it does not decode, so what it answers of a
/// key that is not one is not defined.
pub fn same_group(a: &[u8], b: &[u8]) -> bool {
    // `checked_sub`: a key shorter than the terminator and the suffix is in
    // no group. Slices of different lengths are unequal, so one length is
    // part of the comparison.
    let prefixes = match (
        a.len().checked_sub(ENTRY_KEY_MIN),
        b.len().checked_sub(ENTRY_KEY_MIN),
    ) {
        (Some(_), Some(_)) => (a.get(..a.len() - TS_BYTES), b.get(..b.len() - TS_BYTES)),
        _ => return false,
    };
    prefixes.0 == prefixes.1
}

/// The bytes of a provisional value's header (S-STORE §7.3): `txn (u32, u64),
/// seq u32, data_seq u32, flags u8`.
pub const PROV_HEAD: usize = 21;

/// The tag of an entry value: what the one byte before the body says the
/// entry is (S-STORE §7.3's table).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Tag {
    /// 0: a live value; the body is the value bytes.
    Live = 0,
    /// 1: a tombstone; no body.
    Tombstone = 1,
    /// 2: a live value of a write whose `key_changed` is set; the body is
    /// the value bytes.
    LiveKeyChanged = 2,
    /// 3: a moved tombstone (an UPDATE moved the row to a new primary key);
    /// no body.
    MovedTombstone = 3,
    /// 4: a live value in an overflow chain; the body is `len u64, first
    /// LPID u64, value_check u32` (§6.7).
    Chain = 4,
    /// 5: a live value in an overflow chain whose `key_changed` is set; the
    /// body as tag 4's.
    ChainKeyChanged = 5,
    /// 6: a provisional live value (C-T0 v8 §2.4); the body is `txn (u32
    /// boot id, u64 n), seq u32, data_seq u32, flags u8`, then the value
    /// bytes.
    ProvLive = 6,
    /// 7: a provisional tombstone; the body is `txn, seq, data_seq, flags`.
    ProvTombstone = 7,
    /// 8: a provisional live value in an overflow chain; the body is `txn,
    /// seq, data_seq, flags, len u64, first LPID u64, value_check u32`.
    ProvChain = 8,
}

impl Tag {
    /// The tag a value's first byte names; `None` for the reserved tags
    /// 9–255 (§7.3: I-TAG-RESERVED).
    fn from_byte(b: u8) -> Option<Tag> {
        Some(match b {
            0 => Tag::Live,
            1 => Tag::Tombstone,
            2 => Tag::LiveKeyChanged,
            3 => Tag::MovedTombstone,
            4 => Tag::Chain,
            5 => Tag::ChainKeyChanged,
            6 => Tag::ProvLive,
            7 => Tag::ProvTombstone,
            8 => Tag::ProvChain,
            _ => return None,
        })
    }

    /// The lengths of the body §7.3's table allows for this tag: any, exactly
    /// one, or at least one.
    fn body_rule(self) -> BodyRule {
        match self {
            Tag::Live | Tag::LiveKeyChanged => BodyRule::Any,
            Tag::Tombstone | Tag::MovedTombstone => BodyRule::Exactly(0),
            Tag::Chain | Tag::ChainKeyChanged => BodyRule::Exactly(20),
            Tag::ProvLive => BodyRule::AtLeast(21),
            Tag::ProvTombstone => BodyRule::Exactly(21),
            Tag::ProvChain => BodyRule::Exactly(41),
        }
    }

    /// Whether a body of `len` bytes is one this tag's row allows.
    fn admits_body(self, len: usize) -> bool {
        match self.body_rule() {
            BodyRule::Any => true,
            BodyRule::Exactly(n) => len == n,
            BodyRule::AtLeast(n) => len >= n,
        }
    }
}

/// What §7.3's table says of a tag's body length.
enum BodyRule {
    /// The value bytes: any length.
    Any,
    /// A fixed header.
    Exactly(usize),
    /// A fixed header, then the value bytes.
    AtLeast(usize),
}

/// A decoded entry value (S-STORE §7.3): its tag and its body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValueView<'v> {
    /// The value's tag.
    pub tag: Tag,
    /// The bytes after the tag, as the table's row for `tag` lays them out.
    pub body: &'v [u8],
}

impl ValueView<'_> {
    /// Whether the entry is a tombstone (§7.3: "Tombstone means tag 1 or
    /// 3", and a provisional one is tag 7): tags 1, 3 and 7.
    pub fn is_tombstone(&self) -> bool {
        matches!(
            self.tag,
            Tag::Tombstone | Tag::MovedTombstone | Tag::ProvTombstone
        )
    }

    /// Whether the entry holds a value and not a tombstone: tags 0, 2, 4
    /// and 5, and the provisional live ones 6 and 8. (§10's "live" is the
    /// ordinary half of these, tags 0, 2, 4 and 5, since a provisional entry
    /// is not a version there.)
    pub fn is_live(&self) -> bool {
        matches!(
            self.tag,
            Tag::Live
                | Tag::LiveKeyChanged
                | Tag::Chain
                | Tag::ChainKeyChanged
                | Tag::ProvLive
                | Tag::ProvChain
        )
    }

    /// Whether the entry's value is in an overflow chain (§6.7): tags 4, 5
    /// and 8, whose body names the chain.
    pub fn holds_chain(&self) -> bool {
        matches!(self.tag, Tag::Chain | Tag::ChainKeyChanged | Tag::ProvChain)
    }

    /// Whether the entry is provisional (§7.1, §7.3: tags 6–8, which occur
    /// only with the ts suffix `u64::MAX`).
    pub fn is_provisional(&self) -> bool {
        matches!(
            self.tag,
            Tag::ProvLive | Tag::ProvTombstone | Tag::ProvChain
        )
    }
}

/// Decode an entry value (S-STORE §7.3): its tag byte and the body its row
/// allows. Tags 1 and 3 have no body, 4 and 5 exactly 20 bytes (`len u64,
/// first LPID u64, value_check u32`), 6 at least 21 (`txn, seq, data_seq,
/// flags`, then the value bytes), 7 exactly 21 and 8 exactly 41; tags 0 and 2
/// any.
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) for an empty value, a reserved tag
/// (9–255) or a body its tag's row contradicts (I-TAG-RESERVED); never a
/// panic.
pub fn decode_value(v: &[u8]) -> Result<ValueView<'_>, StoreError> {
    let (&tag_byte, body) = match v.split_first() {
        Some(pair) => pair,
        None => return Err(corrupt("value with no tag byte")),
    };
    let tag = Tag::from_byte(tag_byte)
        .ok_or_else(|| corrupt(&format!("value with the reserved tag {tag_byte}")))?;
    if !tag.admits_body(body.len()) {
        return Err(corrupt(&format!(
            "value of tag {tag_byte} with a body of {} bytes, which its row refuses",
            body.len()
        )));
    }
    Ok(ValueView { tag, body })
}

/// Encode an entry value (S-STORE §7.3): the tag byte, then the body its
/// row allows.
///
/// # Errors
/// [`StoreError::Invalid`] (a caller's bug, XX000) for a body of a length
/// the tag's row refuses: [`decode_value`] would answer `Corrupt` to it.
pub fn encode_value(tag: Tag, body: &[u8]) -> Result<Vec<u8>, StoreError> {
    if !tag.admits_body(body.len()) {
        return Err(StoreError::Invalid(format!(
            "an entry value of tag {} cannot have a body of {} bytes (S-STORE §7.3)",
            tag as u8,
            body.len()
        )));
    }
    let mut out = Vec::with_capacity(body.len().saturating_add(1));
    out.push(tag as u8);
    out.extend_from_slice(body);
    Ok(out)
}

/// The check a write makes of an entry before it reaches a page (S-STORE
/// §7.1, §7.3): the entry is one the tree may hold.
///
/// The entry is refused unless:
/// - its key decodes (§7.2);
/// - its ts suffix is not `0` (§7.1: "`ts = 0` and `ts = u64::MAX` are never
///   commit timestamps"; `u64::MAX` is the provisional suffix);
/// - its value decodes (§7.3);
/// - its tag is provisional (6–8) exactly when its suffix is `u64::MAX`
///   (§7.3: "Tags 6–8 ... occur only with the ts suffix `u64::MAX`");
/// - its tag is not 4, 5 or 8: the caller gives the logical value, whatever
///   its length, and the tree stores an overflow chain itself (§6.7), so
///   nobody hands it an LPID.
///
/// # Errors
/// [`StoreError::Invalid`] (XX000: a write the engine itself made wrong,
/// never damaged data read back) naming the check that refused.
pub fn validate_entry(key: &[u8], value: &[u8]) -> Result<(), StoreError> {
    let (_user_key, ts) = decode_key(key)
        .map_err(|e| StoreError::Invalid(format!("the entry key does not decode: {e}")))?;
    if ts == 0 {
        return Err(StoreError::Invalid(
            "an entry's ts suffix is 0, which is never a commit timestamp (S-STORE §7.1)".into(),
        ));
    }
    let view = decode_value(value)
        .map_err(|e| StoreError::Invalid(format!("the entry value does not decode: {e}")))?;
    let provisional = view.is_provisional();
    if provisional != (ts == u64::MAX) {
        return Err(StoreError::Invalid(format!(
            "an entry value of tag {} is {}, but its ts suffix is {} (S-STORE §7.1, §7.3)",
            view.tag as u8,
            if provisional {
                "provisional, which occurs only with the suffix u64::MAX"
            } else {
                "ordinary, which never occurs with the suffix u64::MAX"
            },
            ts
        )));
    }
    if view.holds_chain() {
        return Err(StoreError::Invalid(format!(
            "an entry value of tag {} holds an overflow chain: the caller gives the logical \
             value; the tree stores an overflow chain itself (S-STORE §6.7)",
            view.tag as u8
        )));
    }
    Ok(())
}
