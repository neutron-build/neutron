//! `entry_codec.rs` (card A-4a): S-STORE §15.1's rows I-ENC-ORDER and
//! I-ENC-ROUNDTRIP at A-4a, both in full (I-ENC-ROUNDTRIP "full, with
//! fuzz"): §7.1's reserved suffixes, §7.2's entry key, order and decoding,
//! §7.3's tags and bodies, and the write-side check.
//!
//! `row_i_enc_order` is card X-2's proptest, ported (`spikes/e1-arm-b/src/
//! encode.rs`, `proptest_encoded_order_is_key_asc_then_ts_desc`), with its
//! directed cases (`escape_orders_zeros_and_prefixes_correctly`) and the
//! prefix ranges of §7.2. `row_i_enc_roundtrip` is X-2's
//! `encode_decode_roundtrip`, grown to §7.3's nine tags, the refusals of
//! §7.2, §7.3 and §7.1 and `validate_entry`; two fuzz drivers feed
//! `fuzz_entry`, which never panics.
//!
//! The oracles are this file's own, written from §7.2's and §7.3's formulas
//! and tables: `oracle_prefix`, `oracle_entry_key`, `oracle_upper`,
//! `oracle_decode_key`, `oracle_body_rule` and `oracle_class` read and judge
//! the bytes without `entry`. The expected order of `row_i_enc_order` is a
//! sort of the pairs by (key ascending, ts descending).
//!
//! Mutants (S-STORE §15): TS-ASC and ESCAPE-OFF (I-ENC-ORDER);
//! TOMBSTONE-AS-VALUE and DECODE-PANIC (I-ENC-ROUNDTRIP); VALIDATE-ZERO-TS.

use nucleus_store::StoreError;
use nucleus_store::entry::{self, Tag, ValueView};
use nucleus_store::page;
use proptest::prelude::*;

// ---------------------------------------------------------------------------
// The oracles: S-STORE §7.2 and §7.3 read from their formulas and tables
// ---------------------------------------------------------------------------

/// `escape(k) ‖ 0x00 0x00` (§7.2): each `0x00` of `k` becomes `0x00 0xFF`.
fn oracle_prefix(k: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for &b in k {
        if b == 0x00 {
            out.extend_from_slice(&[0x00, 0xFF]);
        } else {
            out.push(b);
        }
    }
    out.extend_from_slice(&[0x00, 0x00]);
    out
}

/// `escape(k) ‖ 0x00 0x00 ‖ be64(!ts)` (§7.2).
fn oracle_entry_key(k: &[u8], ts: u64) -> Vec<u8> {
    let mut out = oracle_prefix(k);
    out.extend_from_slice(&(!ts).to_be_bytes());
    out
}

/// `prefix(k) ‖ 0xFF × 9` (§7.2).
fn oracle_upper(k: &[u8]) -> Vec<u8> {
    let mut out = oracle_prefix(k);
    out.extend_from_slice(&[0xFF; 9]);
    out
}

/// §7.2 "Decoding" by its text: the last 8 bytes are `!ts`, the 2 before
/// them `0x00 0x00`, and the rest unescapes (every `0x00` followed by
/// `0xFF`). `None` for any other bytes.
fn oracle_decode_key(e: &[u8]) -> Option<(Vec<u8>, u64)> {
    let n = e.len();
    if n < 10 {
        return None;
    }
    let (body, ts_bytes) = e.split_at(n - 8);
    let (escaped, terminator) = body.split_at(body.len() - 2);
    if terminator != [0x00, 0x00] {
        return None;
    }
    let mut key = Vec::new();
    let mut i = 0;
    while i < escaped.len() {
        if escaped[i] == 0x00 {
            if escaped.get(i + 1) != Some(&0xFF) {
                return None;
            }
            key.push(0x00);
            i += 2;
        } else {
            key.push(escaped[i]);
            i += 1;
        }
    }
    let ts = !ts_bytes
        .iter()
        .fold(0u64, |acc, &b| (acc << 8) | u64::from(b));
    Some((key, ts))
}

/// §7.3's table for a tag byte: the least body length its row allows and,
/// where the row fixes the length, the greatest. `None` for the reserved
/// tags.
fn oracle_body_rule(tag: u8) -> Option<(usize, Option<usize>)> {
    Some(match tag {
        0 | 2 => (0, None),
        1 | 3 => (0, Some(0)),
        4 | 5 => (16, Some(16)),
        6 => (21, None),
        7 => (21, Some(21)),
        8 => (37, Some(37)),
        _ => return None,
    })
}

/// Whether §7.3's rows make the tag a tombstone, a live value, a chain
/// holder and a provisional entry. `None` for the reserved tags.
fn oracle_class(tag: u8) -> Option<(bool, bool, bool, bool)> {
    Some(match tag {
        0 => (false, true, false, false),
        1 => (true, false, false, false),
        2 => (false, true, false, false),
        3 => (true, false, false, false),
        4 => (false, true, true, false),
        5 => (false, true, true, false),
        6 => (false, true, false, true),
        7 => (true, false, false, true),
        8 => (false, true, true, true),
        _ => return None,
    })
}

/// Whether §7.3's table admits a body of `len` bytes after `tag`.
fn oracle_admits_body(tag: u8, len: usize) -> bool {
    match oracle_body_rule(tag) {
        Some((least, None)) => len >= least,
        Some((least, Some(most))) => (least..=most).contains(&len),
        None => false,
    }
}

/// The nine tags of §7.3.
const TAGS: [Tag; 9] = [
    Tag::Live,
    Tag::Tombstone,
    Tag::LiveKeyChanged,
    Tag::MovedTombstone,
    Tag::Chain,
    Tag::ChainKeyChanged,
    Tag::ProvLive,
    Tag::ProvTombstone,
    Tag::ProvChain,
];

/// The byte of a tag.
fn byte_of(tag: Tag) -> u8 {
    tag as u8
}

/// A body of `len` bytes for `tag`: the same bytes every time, so that two
/// values compare as their tag and length.
fn body_of(tag: Tag, len: usize) -> Vec<u8> {
    let fill = byte_of(tag).wrapping_mul(17) | 0x50;
    vec![fill; len]
}

/// A valid value of `tag` with a body of `len` bytes, which its row allows:
/// the tag byte, then the body.
fn value_of(tag: Tag, len: usize) -> Vec<u8> {
    let mut value = vec![byte_of(tag)];
    value.extend_from_slice(&body_of(tag, len));
    value
}

/// Whether `res` is `Corrupt`.
fn is_corrupt<T>(res: &Result<T, StoreError>) -> bool {
    matches!(res, Err(StoreError::Corrupt(_)))
}

/// Assert `res` is `Corrupt`.
fn expect_corrupt<T: std::fmt::Debug>(res: Result<T, StoreError>, ctx: &str) {
    assert!(is_corrupt(&res), "{ctx}: expected Corrupt, got {res:?}");
}

/// Assert `res` is `Invalid` and that its message names the check, `needle`.
fn expect_invalid<T: std::fmt::Debug>(res: &Result<T, StoreError>, needle: &str, ctx: &str) {
    assert!(
        matches!(res, Err(StoreError::Invalid(msg)) if msg.contains(needle)),
        "{ctx}: expected Invalid naming {needle:?}, got {res:?}"
    );
}

// ---------------------------------------------------------------------------
// §15.1's rows
// ---------------------------------------------------------------------------

/// A user key of 0 to 12 bytes from the five bytes the order's proof turns
/// on (card A-4a): a zero, the byte above it, a letter, and the two top
/// bytes.
fn user_key() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(
        prop_oneof![Just(0x00u8), Just(0x01), Just(0x61), Just(0xFE), Just(0xFF)],
        0..=12,
    )
}

/// A commit timestamp, or the greatest there is (card A-4a): 1 to 1000, or
/// `u64::MAX − 1`.
fn commit_ts() -> impl Strategy<Value = u64> {
    prop_oneof![1u64..=1000, Just(u64::MAX - 1)]
}

/// The ts values the directed cases pair with every key: two commit
/// timestamps and the greatest (card A-4a).
const TS: [u64; 3] = [1, 7, u64::MAX - 1];

// `row_i_enc_order` is a `proptest!` function; its doc is on the function.
proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        rng_seed: proptest::test_runner::RngSeed::Fixed(0x0A4A_0001),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// §15.1 I-ENC-ORDER, A-4a, full (S-STORE §7.2; I-ENC-ORDER's four
    /// bullets): the memcmp order of entry keys is (user key ascending, ts
    /// descending). X-2's proptest, ported: 1 to 40 pairs of a user key of 0
    /// to 12 bytes and a ts, deduplicated; sorting the encoded keys equals
    /// sorting the pairs by (key ascending, ts descending), and each decodes
    /// back. Directed: X-2's seven pairs, with every ts pair of {1, 7,
    /// `u64::MAX − 1`}: the smaller key's whole group sorts below the
    /// larger's; `upper(k)` lies above every entry of `k` and below every
    /// entry of the pair's larger key; `seek_newest(k) == entry_key(k,
    /// u64::MAX) == prefix(k) ‖ 0x00 × 8`; and for each of the pairs' keys
    /// and each one-byte extension of it, the extension's entries are at or
    /// above `prefix(p)`. Mutants TS-ASC, ESCAPE-OFF.
    #[test]
    fn row_i_enc_order(pairs in prop::collection::vec((user_key(), commit_ts()), 1..=40)) {
        // X-2's proptest: the encoded order equals the `(key asc, Reverse(ts))`
        // order.
        let mut model: Vec<(Vec<u8>, u64)> = pairs;
        model.sort();
        model.dedup();
        // The expected order: user key ascending, then ts descending.
        let mut want = model.clone();
        want.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
        for (k, ts) in &model {
            prop_assert_eq!(entry::entry_key(k, *ts), oracle_entry_key(k, *ts));
            prop_assert_eq!(page::entry_key_len(k), entry::entry_key(k, *ts).len());
        }
        let mut got: Vec<Vec<u8>> = model.iter().map(|(k, ts)| entry::entry_key(k, *ts)).collect();
        got.sort();
        let expect: Vec<Vec<u8>> = want.iter().map(|(k, ts)| entry::entry_key(k, *ts)).collect();
        prop_assert!(
            got == expect,
            "encoded order != (key asc, ts desc): got {:?}, want {:?}",
            got,
            expect
        );
        // I-ENC-ROUNDTRIP on the same corpus, in expected order.
        for (e, (key, ts)) in expect.iter().zip(want.iter()) {
            prop_assert_eq!(entry::decode_key(e).ok(), Some((key.clone(), *ts)));
        }

        // Directed: X-2's seven pairs, around the escape's hard corners (a
        // `0x00` against a `0x01` at the differing byte, and a key that is a
        // proper prefix of another).
        let cases: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (vec![0x00], vec![0x01]),
            (vec![0x00, 0x00], vec![0x00, 0x01]),
            (vec![0x00, 0xFF], vec![0x01]),
            (vec![], vec![0x00]),
            (vec![0x61], vec![0x61, 0x00]),
            (vec![0x61, 0x00], vec![0x61, 0x00, 0x00]),
            (vec![0x61, 0x00], vec![0x61, 0x01]),
        ];
        for (small, big) in &cases {
            prop_assert!(
                small < big,
                "precondition: {:?} < {:?} as user keys",
                small,
                big
            );
            // The whole group of `small` (any ts) sorts below the whole
            // group of `big` (any ts).
            for ts_small in TS {
                for ts_big in TS {
                    prop_assert!(
                        entry::entry_key(small, ts_small) < entry::entry_key(big, ts_big),
                        "group of {:?}@{} must sort below {:?}@{}",
                        small,
                        ts_small,
                        big,
                        ts_big
                    );
                }
            }
            // `upper(k)` is above every entry of `k`, and below every entry
            // of the pair's larger key; every suffix, the two reserved ones
            // included, since `!0` is `0xFF × 8`, the greatest suffix there
            // is, which `upper` exceeds by its ninth byte alone.
            for ts in [0u64, 1, 7, u64::MAX - 1, u64::MAX] {
                prop_assert!(
                    entry::entry_key(small, ts) < entry::upper(small),
                    "upper({:?}) is not above its entry @{}",
                    small,
                    ts
                );
                prop_assert!(
                    entry::upper(small) < entry::entry_key(big, ts),
                    "upper({:?}) is not below {:?}@{}",
                    small,
                    big,
                    ts
                );
            }
            // The bytes are §7.2's formulas'.
            prop_assert_eq!(entry::upper(small), oracle_upper(small));
            prop_assert_eq!(entry::upper(big), oracle_upper(big));
        }
        // Inside a group the newest version is first: ts descending, the
        // provisional head (suffix `u64::MAX`) before every version.
        for key in cases.iter().flat_map(|(a, b)| [a, b]) {
            for ts in TS.into_iter().chain([u64::MAX]) {
                prop_assert_eq!(entry::seek(key, ts), entry::entry_key(key, ts));
                for other in TS.into_iter().chain([u64::MAX]) {
                    prop_assert_eq!(
                        entry::entry_key(key, ts) < entry::entry_key(key, other),
                        ts > other,
                        "inside the group of {:?}: {} against {}",
                        key,
                        ts,
                        other
                    );
                }
            }
            // The bytes are §7.2's formulas'.
            prop_assert_eq!(entry::prefix(key), oracle_prefix(key));
            for ts in TS.into_iter().chain([u64::MAX]) {
                prop_assert_eq!(entry::entry_key(key, ts), oracle_entry_key(key, ts));
            }
            // The seek for the newest version is the all-zero ts suffix (the
            // smallest), inside the key's own group.
            let mut zero_suffix = oracle_prefix(key);
            zero_suffix.extend_from_slice(&[0u8; 8]);
            prop_assert!(entry::seek_newest(key).starts_with(&oracle_prefix(key)));
            prop_assert_eq!(entry::seek_newest(key), entry::entry_key(key, u64::MAX));
            prop_assert_eq!(entry::seek_newest(key), zero_suffix);
            // §7.2 "Prefix ranges": every key that extends `key` encodes at
            // or above `prefix(key)`, whatever byte extends it.
            let prefix = entry::prefix(key);
            for b in 0..=255u8 {
                let mut ext = key.clone();
                ext.push(b);
                for ts in TS {
                    prop_assert!(
                        entry::entry_key(&ext, ts) >= prefix,
                        "the entries of {:?} are below prefix({:?})",
                        ext,
                        key
                    );
                }
            }
        }
    }
}

/// §15.1 I-ENC-ROUNDTRIP, A-4a, full (S-STORE §7.2–§7.3: "decode∘encode =
/// id; undecodable → XX001, never a panic"). (a) X-2's five keys at five
/// suffixes, `0` and `u64::MAX` included, decode to themselves, with the
/// bytes §7.2's formula gives. (b) Every tag 0–8 with a body of each length
/// §7.3 allows encodes and decodes, with `is_tombstone`, `is_live`,
/// `holds_chain` and `is_provisional` as §7.3's rows say (tags 1, 3 and 7
/// are tombstones). (c) The reserved tags 9, 10, 128 and 255, and bodies
/// one byte longer or shorter than the table's, are `Corrupt` (and
/// `Invalid` to encode). (d) Keys of every length 0 to 9, a wrong
/// terminator, a lone `0x00`, a trailing `0x00` and `0x00 0x01` inside the
/// escaped part are `Corrupt`. (e) `validate_entry` refuses, with `Invalid`,
/// a suffix of 0, an ordinary tag with the suffix `u64::MAX`, a provisional
/// tag without it, tags 4, 5 and 8, and a key or a value that does not
/// decode; it admits every other entry. Mutants TOMBSTONE-AS-VALUE,
/// DECODE-PANIC, VALIDATE-ZERO-TS.
#[test]
fn row_i_enc_roundtrip() {
    // (a) The directed round trip: an empty key, zero-heavy keys, both ts
    // extremes, and a plain key.
    let keys: Vec<Vec<u8>> = vec![
        vec![],
        vec![0x00],
        vec![0x00, 0x00, 0x01],
        vec![0xFF, 0x00, 0xFE],
        b"a plain key".to_vec(),
    ];
    for key in &keys {
        for ts in [0u64, 1, 42, u64::MAX - 1, u64::MAX] {
            let ctx = format!("{key:?} @ {ts}");
            let e = entry::entry_key(key, ts);
            assert_eq!(e, oracle_entry_key(key, ts), "{ctx}: the bytes");
            assert_eq!(page::entry_key_len(key), e.len(), "{ctx}: entry_key_len");
            assert_eq!(
                entry::decode_key(&e).ok(),
                Some((key.clone(), ts)),
                "{ctx}: decode"
            );
            assert_eq!(entry::seek(key, ts), e, "{ctx}: seek");
        }
    }
    // The value of a version: the tag byte, then the body (X-2's cases).
    for (tag, body) in [(Tag::Live, &b"value"[..]), (Tag::Tombstone, &b""[..])] {
        assert_eq!(
            entry::decode_value(&entry::encode_value(tag, body).unwrap()).ok(),
            Some(ValueView { tag, body })
        );
    }
    assert_eq!(entry::encode_value(Tag::Tombstone, b"").unwrap(), vec![1]);
    assert_eq!(entry::encode_value(Tag::Live, b"").unwrap(), vec![0]);

    // (b) Every tag with each kind of body length its row allows, the
    // bounds included.
    for tag in TAGS {
        let byte = byte_of(tag);
        let (tombstone, live, chain, provisional) = oracle_class(byte).unwrap();
        let lens: Vec<usize> = match tag {
            Tag::Live | Tag::LiveKeyChanged => vec![0, 1, 7, 100],
            Tag::Tombstone | Tag::MovedTombstone => vec![0],
            Tag::Chain | Tag::ChainKeyChanged => vec![16],
            Tag::ProvLive => vec![21, 22, 40],
            Tag::ProvTombstone => vec![21],
            Tag::ProvChain => vec![37],
        };
        for len in lens {
            let ctx = format!("tag {byte}, a body of {len} bytes");
            assert!(oracle_admits_body(byte, len), "{ctx}: oracle");
            let body = body_of(tag, len);
            let mut want = vec![byte];
            want.extend_from_slice(&body);
            assert_eq!(
                entry::encode_value(tag, &body).unwrap(),
                want,
                "{ctx}: encode"
            );
            let view = entry::decode_value(&want).unwrap();
            assert_eq!(
                view,
                ValueView {
                    tag,
                    body: body.as_slice()
                },
                "{ctx}: decode"
            );
            assert_eq!(
                (
                    view.is_tombstone(),
                    view.is_live(),
                    view.holds_chain(),
                    view.is_provisional()
                ),
                (tombstone, live, chain, provisional),
                "{ctx}: the classes"
            );
        }
    }

    // (c) Refusals of a value: a reserved tag, an empty value, and a body
    // one byte off its row's length.
    for byte in [9u8, 10, 128, 255] {
        for body in [vec![], vec![0x11; 16], vec![0x22; 21]] {
            let mut v = vec![byte];
            v.extend_from_slice(&body);
            expect_corrupt(entry::decode_value(&v), &format!("the reserved tag {byte}"));
        }
    }
    expect_corrupt(entry::decode_value(&[]), "an empty value");
    for tag in TAGS {
        let byte = byte_of(tag);
        let least = oracle_body_rule(byte).unwrap().0;
        let shorter = least.checked_sub(1);
        let longer = oracle_body_rule(byte)
            .filter(|(_, most)| most.is_some())
            .map(|_| least + 1);
        for len in shorter.iter().chain(longer.iter()) {
            assert!(!oracle_admits_body(byte, *len), "tag {byte}: oracle");
            let ctx = format!("tag {byte} with a body of {len} bytes");
            let mut v = vec![byte];
            v.extend_from_slice(&body_of(tag, *len));
            expect_corrupt(entry::decode_value(&v), &ctx);
            expect_invalid(
                &entry::encode_value(tag, &body_of(tag, *len)),
                "cannot have a body",
                &ctx,
            );
        }
    }

    // (d) Refusals of a key: every length below the terminator and the
    // suffix, and bytes that are no entry key.
    for len in 0..=9usize {
        for fill in [0x00u8, 0x61, 0xFF] {
            let e = vec![fill; len];
            let ctx = format!("a key of {len} bytes of {fill:#x}");
            assert_eq!(oracle_decode_key(&e), None, "{ctx}: oracle");
            expect_corrupt(entry::decode_key(&e), &ctx);
        }
    }
    let mut bad_keys: Vec<(&str, Vec<u8>)> = Vec::new();
    for ts in [1u64, u64::MAX] {
        let t = (!ts).to_be_bytes();
        for (what, body) in [
            ("a wrong terminator, 0x00 0x01", vec![0x61, 0x00, 0x01]),
            ("a wrong terminator, 0x01 0x00", vec![0x61, 0x01, 0x00]),
            ("a lone 0x00", vec![0x61, 0x00, 0x62, 0x00, 0x00]),
            ("a trailing 0x00", vec![0x61, 0x00, 0x00, 0x00]),
            (
                "0x00 0x01 inside the escaped part",
                vec![0x61, 0x00, 0x01, 0x62, 0x00, 0x00],
            ),
            (
                "a body whose last two bytes are not the terminator",
                vec![0x61, 0x00, 0x00, 0x00, 0x62],
            ),
        ] {
            let mut e = body;
            e.extend_from_slice(&t);
            bad_keys.push((what, e));
        }
    }
    for (what, e) in &bad_keys {
        assert_eq!(oracle_decode_key(e), None, "{what}: oracle");
        expect_corrupt(entry::decode_key(e), what);
    }
    // The controls, written as bytes rather than through `entry_key`: an
    // escaped zero is a zero of the key, whatever the bytes after it; the
    // split is from the right, so a suffix of zeros is read as the suffix
    // `u64::MAX` and never as the terminator's; and the empty key is the
    // bare terminator.
    let mut escaped = vec![0x61, 0x00, 0xFF, 0x62, 0x00, 0x00];
    escaped.extend_from_slice(&(!5u64).to_be_bytes());
    assert_eq!(
        entry::decode_key(&escaped).ok(),
        Some((vec![0x61, 0x00, 0x62], 5))
    );
    let mut zeros = vec![0x00, 0xFF, 0x00, 0xFF, 0x00, 0x00];
    zeros.extend_from_slice(&[0u8; 8]);
    assert_eq!(
        entry::decode_key(&zeros).ok(),
        Some((vec![0x00, 0x00], u64::MAX))
    );
    let mut one_zero = vec![0x00, 0xFF, 0x00, 0x00];
    one_zero.extend_from_slice(&[0u8; 8]);
    assert_eq!(
        entry::decode_key(&one_zero).ok(),
        Some((vec![0x00], u64::MAX))
    );
    let mut bare = vec![0x00, 0x00];
    bare.extend_from_slice(&[0u8; 8]);
    assert_eq!(entry::decode_key(&bare).ok(), Some((vec![], u64::MAX)));

    // (e) The write side.
    let k = b"k";
    let check = |ts: u64, tag: Tag, len: usize, admits: bool, needle: &str| {
        let ctx = format!("suffix {ts}, tag {}", byte_of(tag));
        let got = entry::validate_entry(&entry::entry_key(k, ts), &value_of(tag, len));
        assert_eq!(got.is_ok(), admits, "{ctx}: {got:?}");
        if !admits {
            expect_invalid(&got, needle, &ctx);
        }
    };
    for tag in [
        Tag::Live,
        Tag::Tombstone,
        Tag::LiveKeyChanged,
        Tag::MovedTombstone,
    ] {
        for ts in [1u64, 7, 42, u64::MAX - 1] {
            check(ts, tag, 0, true, "");
        }
        // The suffix 0 is never a commit timestamp (§7.1).
        check(0, tag, 0, false, "ts suffix is 0");
        // An ordinary tag never occurs with the provisional suffix (§7.3).
        check(u64::MAX, tag, 0, false, "ordinary");
    }
    check(5, Tag::Live, 9, true, "");
    check(5, Tag::LiveKeyChanged, 9, true, "");
    for tag in [Tag::ProvLive, Tag::ProvTombstone] {
        check(u64::MAX, tag, 21, true, "");
        // A provisional tag occurs only with the provisional suffix (§7.3).
        for ts in [1u64, 7, 42, u64::MAX - 1] {
            check(ts, tag, 21, false, "provisional");
        }
    }
    // Overflow chains are card A-5's: tags 4, 5 and 8, whatever the suffix.
    for tag in [Tag::Chain, Tag::ChainKeyChanged] {
        check(7, tag, 16, false, "overflow chain");
        check(u64::MAX, tag, 16, false, "ordinary");
    }
    check(u64::MAX, Tag::ProvChain, 37, false, "overflow chain");
    check(7, Tag::ProvChain, 37, false, "provisional");
    // A key or a value that does not decode is the writer's bug.
    expect_invalid(
        &entry::validate_entry(b"no terminator", &[0]),
        "does not decode",
        "a key that does not decode",
    );
    for (what, value) in [
        ("a reserved tag", vec![9u8]),
        ("an empty value", vec![]),
        ("a tombstone with a body", vec![1, 0]),
    ] {
        expect_invalid(
            &entry::validate_entry(&entry::entry_key(k, 1), &value),
            "does not decode",
            what,
        );
    }
    // `same_group` (§1 "group"): of one length, equal but for the suffix.
    let e = |k: &[u8], ts: u64| entry::entry_key(k, ts);
    assert!(entry::same_group(&e(b"ab", 1), &e(b"ab", 9)));
    assert!(entry::same_group(&e(b"a\x00", 1), &e(b"a\x00", u64::MAX)));
    assert!(!entry::same_group(&e(b"ab", 1), &e(b"ac", 1)));
    assert!(!entry::same_group(&e(b"a", 1), &e(b"aa", 1)));
    assert!(!entry::same_group(&e(b"a", 1), &e(b"a\x00", 1)));
    assert!(!entry::same_group(&e(b"a", 1), &e(b"a", 1)[..9]));
    // The least length of an entry key is the terminator and the suffix.
    assert!(entry::same_group(&[0u8; 10], &[0u8; 10]));
    assert!(entry::same_group(&bare, &bare));
    assert!(!entry::same_group(&[0u8; 9], &[0u8; 9]));
    assert!(!entry::same_group(&[0u8; 10], &[0u8; 11]));
    assert!(!entry::same_group(&[0u8; 10], &[1u8; 10]));
    assert!(!entry::same_group(&[], &[]));
    assert!(entry::same_group(&e(b"\x00", 1), &e(b"\x00", u64::MAX)));
}

// ---------------------------------------------------------------------------
// The fuzz target and its drivers (PLAN-v3 §6.2's "row codec")
// ---------------------------------------------------------------------------

/// The fuzz target (card A-4a): whatever bytes `key` and `value` hold,
/// nothing panics, and every answer is the oracle's. `Ok` from `decode_key`
/// implies `entry_key` of its result reproduces the input; `Ok` from
/// `decode_value` implies `encode_value` does; a refusal is `Corrupt`;
/// `encode_value` answers exactly as §7.3's table says, `Invalid` where it
/// refuses; and `validate_entry` admits exactly the entries the oracle says
/// are valid, refusing the others with `Invalid`.
fn fuzz_entry(key: &[u8], value: &[u8]) -> Result<(), String> {
    let want_key = oracle_decode_key(key);
    match (&entry::decode_key(key), &want_key) {
        (Ok(got), Some(want)) => {
            if got != want {
                return Err(format!("decode_key gave {got:?}, the oracle {want:?}"));
            }
            let again = entry::entry_key(&got.0, got.1);
            if again != key {
                return Err(format!(
                    "entry_key of {got:?} is {again:?}, not the input {key:?}"
                ));
            }
            if entry::decode_key(&again).ok() != Some((*got).clone()) {
                return Err("decode_key is not the same after a re-encoding".into());
            }
            if page::entry_key_len(&got.0) != key.len() {
                return Err("entry_key_len does not give the entry key's length".into());
            }
        }
        (Err(StoreError::Corrupt(_)), None) => {}
        (got, want) => {
            return Err(format!(
                "decode_key gave {got:?}, the oracle {want:?}, for {key:?}"
            ));
        }
    }
    // `same_group` is a byte rule: it needs no decodable key.
    if entry::same_group(key, key) != (key.len() >= 10) {
        return Err("same_group of a key with itself is not its length's".into());
    }
    let want_value = oracle_decode_value(value);
    match (&entry::decode_value(value), &want_value) {
        (Ok(got), Some((tag, body))) => {
            if (byte_of(got.tag), got.body) != (*tag, *body) {
                return Err(format!(
                    "decode_value gave {got:?}, the oracle ({tag}, {body:?})"
                ));
            }
            if entry::encode_value(got.tag, got.body).ok().as_deref() != Some(value) {
                return Err("encode_value of a decoded value is not the input".into());
            }
            let classes = oracle_class(*tag)
                .ok_or_else(|| format!("the oracle has no class for tag {tag}"))?;
            if (
                got.is_tombstone(),
                got.is_live(),
                got.holds_chain(),
                got.is_provisional(),
            ) != classes
            {
                return Err(format!("the classes of tag {tag} are not the table's"));
            }
        }
        (Err(StoreError::Corrupt(_)), None) => {}
        (got, want) => {
            return Err(format!(
                "decode_value gave {got:?}, the oracle {want:?}, for {value:?}"
            ));
        }
    }
    // §7.3's table for the encoder: `value` as the body of every tag.
    for tag in TAGS {
        let byte = byte_of(tag);
        let got = entry::encode_value(tag, value);
        if oracle_admits_body(byte, value.len()) {
            let mut want = vec![byte];
            want.extend_from_slice(value);
            if got.as_ref().ok() != Some(&want) {
                return Err(format!(
                    "encode_value({tag:?}, a body of {} bytes) gave {got:?}, the oracle {want:?}",
                    value.len()
                ));
            }
        } else if !matches!(got, Err(StoreError::Invalid(_))) {
            return Err(format!(
                "encode_value({tag:?}, a body of {} bytes) gave {got:?}, the oracle a refusal",
                value.len()
            ));
        }
    }
    // The write side, by the oracle: an entry is valid when its key and its
    // value decode, its suffix is not 0, its tag is provisional exactly with
    // the suffix `u64::MAX`, and its tag holds no chain (§7.1, §7.3).
    let valid = match (&want_key, want_value) {
        (Some((_, ts)), Some((tag, _))) => {
            let classes = oracle_class(tag)
                .ok_or_else(|| format!("the oracle has no class for tag {tag}"))?;
            *ts != 0 && classes.3 == (*ts == u64::MAX) && !classes.2
        }
        _ => false,
    };
    match (entry::validate_entry(key, value), valid) {
        (Ok(()), true) => {}
        (Err(StoreError::Invalid(_)), false) => {}
        (got, want) => {
            return Err(format!(
                "validate_entry gave {got:?} where valid is {want}, for key {key:?} and value {value:?}"
            ));
        }
    }
    Ok(())
}

/// §7.3 by its table: a value is a tag byte and a body its row allows.
fn oracle_decode_value(v: &[u8]) -> Option<(u8, &[u8])> {
    let (&tag, body) = v.split_first()?;
    if !oracle_admits_body(tag, body.len()) {
        return None;
    }
    Some((tag, body))
}

/// The user keys of the mutation corpus: X-2's five and two more around
/// the escape.
const CORPUS_KEYS: [&[u8]; 7] = [
    &[],
    &[0x00],
    &[0x00, 0x00, 0x01],
    &[0xFF, 0x00, 0xFE],
    b"a plain key",
    &[0x61, 0x00],
    &[0x00, 0xFF, 0x00],
];

/// The commit timestamps of the mutation corpus's ordinary entries.
const CORPUS_TS: [u64; 3] = [1, 42, u64::MAX - 1];

/// How many valid encodings the mutation corpus holds: each key with each
/// tag.
const CORPUS: usize = CORPUS_KEYS.len() * 9;

/// The `which`th valid encoding of the mutation corpus: its entry key and
/// its entry value.
fn corpus(which: usize) -> (Vec<u8>, Vec<u8>) {
    let key = CORPUS_KEYS[which / 9];
    let byte = (which % 9) as u8;
    let provisional = matches!(byte, 6..=8);
    let ts = if provisional {
        u64::MAX
    } else {
        CORPUS_TS[which % 3]
    };
    let body: &[u8] = match byte {
        0 | 2 => b"a value",
        1 | 3 => b"",
        4 | 5 => &[0xCD; 16],
        6 => &[0xCE; 24],
        7 => &[0xCF; 21],
        _ => &[0xD0; 37],
    };
    let mut value = vec![byte];
    value.extend_from_slice(body);
    (entry::entry_key(key, ts), value)
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 512,
        rng_seed: proptest::test_runner::RngSeed::Fixed(0x0A4A_0002),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// I-ENC-ROUNDTRIP's fuzz, driver 1: a random key and a random value,
    /// each of 0 to 64 bytes (512 cases, seed `0x0A4A_0002`).
    #[test]
    fn row_i_enc_roundtrip_fuzz_bytes(
        key in proptest::collection::vec(any::<u8>(), 0..=64),
        value in proptest::collection::vec(any::<u8>(), 0..=64),
    ) {
        if let Err(m) = fuzz_entry(&key, &value) {
            prop_assert!(false, "{m}");
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        rng_seed: proptest::test_runner::RngSeed::Fixed(0x0A4A_0002),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// I-ENC-ROUNDTRIP's fuzz, driver 2: a valid encoding of the corpus,
    /// its key or its value changed by 1 to 4 byte overwrites (256 cases,
    /// seed `0x0A4A_0002`).
    #[test]
    fn row_i_enc_roundtrip_fuzz_mutated(
        which in 0usize..CORPUS,
        edits in proptest::collection::vec((any::<bool>(), 0usize..80, any::<u8>()), 1..=4),
    ) {
        let (mut key, mut value) = corpus(which);
        if let Err(m) = fuzz_entry(&key, &value) {
            prop_assert!(false, "the corpus entry {which}: {m}");
        }
        for (in_key, at, b) in edits {
            let buf = if in_key { &mut key } else { &mut value };
            if let Some(place) = buf.get_mut(at) {
                *place = b;
            }
        }
        if let Err(m) = fuzz_entry(&key, &value) {
            prop_assert!(false, "{m}");
        }
    }
}
