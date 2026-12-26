//! `page_format.rs` (card A-2): the page header and I-INTEGRITY (S-STORE
//! §3.1, §3.3), the size limits and I-KEY-SIZE (§3.2), the slotted body on
//! the new header, and the page map's pages and positions (§4.1).
//!
//! The oracles are this file's own, built from the spec's field lists and
//! the card's tables, not from the crate's encoders: a bitwise CRC32C, raw
//! little-endian offsets, and byte-level models of the header, the map
//! page and the B+tree header that decide acceptance independently.
//!
//! Every test is a pure function of bytes: no I/O, no `Env`, no thread, no
//! clock, no hook. Randomness is confined to the two fuzz drivers at the
//! end (`page_fuzz_bytes`, `page_fuzz_mutated`), which feed the four fuzz
//! targets of PLAN-v3 §6.2's "page decoder, page-map decoder"; every
//! mutant this card names is caught by a deterministic test above them.

use nucleus_store::StoreError;
use nucleus_store::map::{self, MapGeometry, Radix};
use nucleus_store::meta::Ref;
use nucleus_store::page::{self, Kind, PageHeader, PageKind};
use nucleus_store::store::PageId;
use proptest::prelude::*;

/// The allowed page sizes (S-STORE §2.1): every test runs at each.
const SIZES: [usize; 5] = [4096, 8192, 16384, 32768, 65536];

/// Lengths that are no allowed page size: below and inside the header,
/// one byte either side of an allowed size, and sizes between and beyond.
const BAD_LENS: [usize; 13] = [
    0, 1, 4, 23, 24, 44, 4095, 4097, 8191, 12288, 65535, 65537, 131072,
];

/// Work 3's table: page size, `U`, `Q`, `K_MAX`, `V_INLINE`, the maximum
/// leaf cell and the maximum inner cell (each with its slot).
const LIMITS: [[usize; 7]; 5] = [
    [4096, 4052, 1013, 334, 669, 1013, 348],
    [8192, 8148, 2037, 675, 1352, 2037, 689],
    [16384, 16340, 4085, 1358, 2717, 4085, 1372],
    [32768, 32724, 8181, 2723, 5448, 8181, 2737],
    [65536, 65492, 16373, 5454, 10909, 16373, 5468],
];

// ---------------------------------------------------------------------------
// Independent oracles
// ---------------------------------------------------------------------------

/// CRC32C, bitwise over the reflected Castagnoli polynomial 0x82F63B78:
/// independent of the crate's table-driven `crc32c`.
fn crc32c_bitwise(data: &[u8]) -> u32 {
    let mut c = !0u32;
    for &b in data {
        c ^= u32::from(b);
        for _ in 0..8 {
            c = if c & 1 != 0 {
                (c >> 1) ^ 0x82F6_3B78
            } else {
                c >> 1
            };
        }
    }
    !c
}

/// The little-endian u32 at `at`.
fn le_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

/// The little-endian u64 at `at`.
fn le_u64(b: &[u8], at: usize) -> u64 {
    u64::from(le_u32(b, at)) | (u64::from(le_u32(b, at + 4)) << 32)
}

/// The 16 bytes of a ref: `slot u64, epoch u32, crc u32`, little-endian
/// (§2.2, §4.1).
fn ref_bytes(r: Ref) -> Vec<u8> {
    let mut v = r.slot.to_le_bytes().to_vec();
    v.extend_from_slice(&r.epoch.to_le_bytes());
    v.extend_from_slice(&r.crc.to_le_bytes());
    v
}

/// Lower-case hex of `b`.
fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// §3.1's header read from raw bytes by this file's own reading of the
/// spec: `Some((crc, kind byte, id, epoch))` exactly when the length is an
/// allowed page size, the kind is 3–9, and `flags` and the reserved bytes
/// 6..8 and 20..24 are zero.
fn oracle_header(page: &[u8]) -> Option<(u32, u8, u64, u32)> {
    if !SIZES.contains(&page.len()) {
        return None;
    }
    let kind = page[4];
    let zeros = page[5] == 0 && page[6..8] == [0, 0] && page[20..24] == [0; 4];
    ((3..=9).contains(&kind) && zeros)
        .then(|| (le_u32(page, 0), kind, le_u64(page, 8), le_u32(page, 16)))
}

/// §3.3's four comparisons for `page` read through `r` as `id`, from raw
/// bytes: the self CRC, the reference's crc, the id and the epoch. `page`
/// must be at least 24 bytes.
fn four_checks(page: &[u8], r: &Ref, id: u64) -> [bool; 4] {
    let stored = le_u32(page, 0);
    [
        stored == crc32c_bitwise(&page[4..]),
        stored == r.crc,
        le_u64(page, 8) == id,
        le_u32(page, 16) == r.epoch,
    ]
}

/// §4.1's map page at `(level, index)` with fanout `f`, judged from raw
/// bytes: the header decodes, the kind is 6 at level 0 and 7 above, the id
/// is `level << 56 | index`, every ref whose slot is 0 is all zero, and
/// every byte after the `f` refs is zero.
fn oracle_map_ok(page: &[u8], f: usize, level: u8, index: u64) -> bool {
    let Some((_, kind, id, _)) = oracle_header(page) else {
        return false;
    };
    let want_kind = if level == 0 { 6 } else { 7 };
    let end = 24 + 16 * f;
    kind == want_kind
        && id == ((u64::from(level) << 56) | index)
        && page[24..end]
            .chunks(16)
            .all(|r| le_u64(r, 0) != 0 || r.iter().all(|&b| b == 0))
        && page[end..].iter().all(|&b| b == 0)
}

/// The slotted body's B+tree header judged from raw bytes (card A-2's
/// table): `Some((kind byte, nslots, free_start, free_end))` exactly when
/// the page header decodes with kind 3 or 4, bytes 26..28 are zero,
/// `44 + 4·nslots ≤ free_start ≤ free_end ≤ len`, and (card A-4a, A-2-F2:
/// the same table's "0 in a Leaf") a Leaf's right-child bytes 36..44 are
/// zero. That last clause makes the oracle stricter by exactly the refusal
/// `header` gained; without it `fuzz_slotted` reported a disagreement on
/// every mutated Leaf whose bytes 36..44 a random overwrite had set.
fn oracle_slotted(page: &[u8]) -> Option<(u8, usize, usize, usize)> {
    let (_, kind, _, _) = oracle_header(page)?;
    let nslots = usize::from(u16::from_le_bytes([page[24], page[25]]));
    let free_start = le_u32(page, 28) as usize;
    let free_end = le_u32(page, 32) as usize;
    ((kind == 3 || kind == 4)
        && (kind == 4 || page[36..44] == [0; 8])
        && page[26..28] == [0, 0]
        && 44 + 4 * nslots <= free_start
        && free_start <= free_end
        && free_end <= page.len())
    .then_some((kind, nslots, free_start, free_end))
}

// ---------------------------------------------------------------------------
// Fixtures and assertions
// ---------------------------------------------------------------------------

/// The first 44 bytes `init` writes (card A-2's two tables): `crc` 0, the
/// kind, `flags` and reserved 0, `id` 0, `epoch` 0, reserved 0; `nslots`
/// 0, reserved 0, `free_start` 44, `free_end` the page size, right child 0.
fn init_bytes(ps: usize, kind: u8) -> Vec<u8> {
    let mut v = vec![0u8; 44];
    v[4] = kind;
    v[28..32].copy_from_slice(&44u32.to_le_bytes());
    v[32..36].copy_from_slice(&(ps as u32).to_le_bytes());
    v
}

/// A `len`-byte buffer of non-zero pattern bytes.
fn patterned(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 31 % 251 + 1) as u8).collect()
}

/// `data` cut or zero-padded to `len` bytes.
fn fit(data: &[u8], len: usize) -> Vec<u8> {
    let mut v: Vec<u8> = data.iter().copied().take(len).collect();
    v.resize(len, 0);
    v
}

/// A `len`-byte key: the big-endian counter `c`, then constant padding.
/// `len ≥ 4`, so keys order by `c` whatever their lengths.
fn ckey(c: u32, len: usize) -> Vec<u8> {
    let mut k = c.to_be_bytes().to_vec();
    k.resize(len, 0x33);
    k
}

/// A length in `lo..=hi` that varies with `i`, the maximum one in three.
fn mixed(i: u32, lo: usize, hi: usize) -> usize {
    if i.is_multiple_of(3) {
        hi
    } else {
        lo + (i as usize * 7919 + 13) % (hi - lo + 1)
    }
}

/// Assert `res` is `Corrupt` and its reason contains `needle`.
fn expect_corrupt<T: std::fmt::Debug>(res: Result<T, StoreError>, needle: &str, ctx: &str) {
    let msg = match &res {
        Err(StoreError::Corrupt(msg)) => msg.as_str(),
        _ => "",
    };
    assert!(
        matches!(res, Err(StoreError::Corrupt(_))),
        "{ctx}: expected Corrupt, got {res:?}"
    );
    assert!(
        msg.contains(needle),
        "{ctx}: Corrupt for another reason: {msg:?} (expected {needle:?})"
    );
}

/// Assert `res` is `Corrupt`, whatever its reason.
fn expect_any_corrupt<T: std::fmt::Debug>(res: Result<T, StoreError>, ctx: &str) {
    assert!(
        matches!(res, Err(StoreError::Corrupt(_))),
        "{ctx}: expected Corrupt, got {res:?}"
    );
}

/// Assert `res` is `Invalid`.
fn expect_invalid<T: std::fmt::Debug>(res: Result<T, StoreError>, ctx: &str) {
    assert!(
        matches!(res, Err(StoreError::Invalid(_))),
        "{ctx}: expected Invalid, got {res:?}"
    );
}

// ---------------------------------------------------------------------------
// §15.1's rows
// ---------------------------------------------------------------------------

/// §15.1 I-INTEGRITY, A-2, full (S-STORE §3.3): at every allowed page size
/// and for every kind 3–9, `verify` passes an intact page read through its
/// reference, and each of cases (b)–(e) fails exactly one of the four
/// comparisons (shown by the raw-byte oracle first), so each of CRC-SKIP,
/// REFCRC-SKIP, ID-SKIP and EPOCH-SKIP turns one case into `Ok`.
#[test]
fn row_i_integrity() {
    const ID: u64 = 0x0102_0304_0506_0708;
    for ps in SIZES {
        for kb in 3u8..=9 {
            let kind = Kind::from_byte(kb).unwrap();
            let ctx = format!("{ps} bytes, kind {kb}");
            let mut pg = patterned(ps);
            page::write_header(&mut pg, kind, ID, 11).unwrap();
            let crc = page::seal(&mut pg).unwrap();
            assert_eq!(crc, crc32c_bitwise(&pg[4..]), "{ctx}: seal");
            let r = Ref {
                slot: 77,
                epoch: 11,
                crc,
            };

            // (a) intact.
            assert_eq!(four_checks(&pg, &r, ID), [true; 4], "{ctx}: (a) fixture");
            let h = page::verify(&pg, &r, ID).unwrap();
            assert_eq!(
                h,
                PageHeader {
                    crc,
                    kind,
                    id: ID,
                    epoch: 11
                },
                "{ctx}: (a)"
            );

            // (b) self-CRC: one body byte flipped, header untouched.
            let mut b = pg.clone();
            b[24 + (usize::from(kb) * 1009) % (ps - 24)] ^= 0x01;
            assert_eq!(
                four_checks(&b, &r, ID),
                [false, true, true, true],
                "{ctx}: (b) fixture"
            );
            expect_corrupt(
                page::verify(&b, &r, ID),
                "CRC32C of its bytes",
                &format!("{ctx}: (b)"),
            );

            // (c) reference CRC: one body byte changed and the page
            // re-sealed; the reference still names the old crc.
            let mut c = pg.clone();
            c[ps - 1] ^= 0x40;
            let c_crc = page::seal(&mut c).unwrap();
            assert_eq!(c_crc, crc32c_bitwise(&c[4..]), "{ctx}: (c) seal");
            assert_eq!(
                four_checks(&c, &r, ID),
                [true, false, true, true],
                "{ctx}: (c) fixture"
            );
            expect_corrupt(
                page::verify(&c, &r, ID),
                "reference's crc",
                &format!("{ctx}: (c)"),
            );

            // (d) id: the page read as another LPID or position.
            assert_eq!(
                four_checks(&pg, &r, ID + 1),
                [true, true, false, true],
                "{ctx}: (d) fixture"
            );
            expect_corrupt(
                page::verify(&pg, &r, ID + 1),
                "expected id",
                &format!("{ctx}: (d)"),
            );

            // (e) epoch: a reference of another content epoch.
            let r12 = Ref { epoch: 12, ..r };
            assert_eq!(
                four_checks(&pg, &r12, ID),
                [true, true, true, false],
                "{ctx}: (e) fixture"
            );
            expect_corrupt(
                page::verify(&pg, &r12, ID),
                "reference's epoch",
                &format!("{ctx}: (e)"),
            );

            // (b2)-(e2) every bit of each compared field: a stored crc, a
            // reference crc, an expected id or a reference epoch that
            // differs in one bit fails that one check, so a check that
            // compares part of its field (a truncating cast, a mask) is
            // caught. In (b2) the reference names the altered stored crc,
            // so only the self CRC fails.
            for bit in 0..32 {
                let flip = 1u32 << bit;
                let mut b2 = pg.clone();
                b2[..4].copy_from_slice(&(crc ^ flip).to_le_bytes());
                let rb2 = Ref {
                    crc: crc ^ flip,
                    ..r
                };
                expect_corrupt(
                    page::verify(&b2, &rb2, ID),
                    "CRC32C of its bytes",
                    &format!("{ctx}: (b2) bit {bit}"),
                );
                expect_corrupt(
                    page::verify(&pg, &rb2, ID),
                    "reference's crc",
                    &format!("{ctx}: (c2) bit {bit}"),
                );
                let re2 = Ref {
                    epoch: 11 ^ flip,
                    ..r
                };
                expect_corrupt(
                    page::verify(&pg, &re2, ID),
                    "reference's epoch",
                    &format!("{ctx}: (e2) bit {bit}"),
                );
            }
            for bit in 0..64 {
                expect_corrupt(
                    page::verify(&pg, &r, ID ^ (1u64 << bit)),
                    "expected id",
                    &format!("{ctx}: (d2) bit {bit}"),
                );
            }
            // (d3), (e3) every bit of the page's own id and epoch: the page
            // with that field one bit off, re-sealed, and read through a
            // reference naming its new crc, fails that one check, so a
            // check that reads part of the page's field (a narrowed read, a
            // mask) is caught. (d2) and (e2) alter only the other side.
            for bit in 0..64 {
                let mut d3 = pg.clone();
                d3[8..16].copy_from_slice(&(ID ^ (1u64 << bit)).to_le_bytes());
                let rd3 = Ref {
                    crc: page::seal(&mut d3).unwrap(),
                    ..r
                };
                expect_corrupt(
                    page::verify(&d3, &rd3, ID),
                    "expected id",
                    &format!("{ctx}: (d3) bit {bit}"),
                );
            }
            for bit in 0..32 {
                let mut e3 = pg.clone();
                e3[16..20].copy_from_slice(&(11u32 ^ (1u32 << bit)).to_le_bytes());
                let re3 = Ref {
                    crc: page::seal(&mut e3).unwrap(),
                    ..r
                };
                expect_corrupt(
                    page::verify(&e3, &re3, ID),
                    "reference's epoch",
                    &format!("{ctx}: (e3) bit {bit}"),
                );
            }

            // (f) a page of a length outside PAGE_SIZES: cut by one byte,
            // grown by one byte, and every length of BAD_LENS.
            let mut grown = pg.clone();
            grown.push(0);
            let cut = &pg[..ps - 1];
            for bad in [cut, grown.as_slice()] {
                expect_corrupt(
                    page::verify(bad, &r, ID),
                    "not an allowed page size",
                    &format!("{ctx}: (f) {} bytes", bad.len()),
                );
            }

            // (g) the structure, checked after the four comparisons: a
            // header byte made malformed and the page re-sealed, read
            // through a reference to the new crc, passes all four and is
            // refused by the structural checks.
            // (h) the order: the same byte damaged without re-sealing
            // fails the self CRC first, before the structure is looked at.
            for (at, v) in [(4, 0u8), (4, 10), (5, 1), (7, 0x80), (22, 1)] {
                let mut g = pg.clone();
                g[at] = v;
                let mut sealed = g.clone();
                let g_crc = page::seal(&mut sealed).unwrap();
                let rg = Ref { crc: g_crc, ..r };
                assert_eq!(
                    four_checks(&sealed, &rg, ID),
                    [true; 4],
                    "{ctx}: (g) fixture"
                );
                assert_eq!(oracle_header(&sealed), None, "{ctx}: (g) byte {at} = {v}");
                expect_any_corrupt(
                    page::verify(&sealed, &rg, ID),
                    &format!("{ctx}: (g) byte {at}"),
                );
                assert_eq!(
                    four_checks(&g, &r, ID),
                    [false, true, true, true],
                    "{ctx}: (h) fixture"
                );
                expect_corrupt(
                    page::verify(&g, &r, ID),
                    "CRC32C of its bytes",
                    &format!("{ctx}: (h) byte {at}"),
                );
            }
        }
    }
    for len in BAD_LENS {
        let r = Ref {
            slot: 77,
            epoch: 11,
            crc: 0,
        };
        expect_corrupt(
            page::verify(&vec![0u8; len], &r, 0),
            "not an allowed page size",
            &format!("(f) {len} bytes"),
        );
    }
}

/// §15.1 I-KEY-SIZE, A-2, full: the formula and its values (Work 3's
/// table), the four-cell guarantee on real pages, and the size check.
#[test]
fn row_i_key_size() {
    for [ps, u, q, k, v, leaf, inner] in LIMITS {
        let ctx = format!("{ps} bytes");
        // (a) the formula's values.
        assert_eq!(page::usable(ps), u, "{ctx}: U");
        assert_eq!(page::k_max(ps), k, "{ctx}: K_MAX");
        assert_eq!(page::v_inline(ps), v, "{ctx}: V_INLINE");
        assert_eq!(page::max_leaf_cost(ps), leaf, "{ctx}: max leaf cell");
        assert_eq!(page::max_inner_cost(ps), inner, "{ctx}: max inner cell");
        assert_eq!(leaf, q, "{ctx}: a maximum leaf cell costs Q");
        assert_eq!(4 * q, u, "{ctx}: four maximum cells fill U exactly");
        assert_eq!(
            u / inner,
            11,
            "{ctx}: an inner page holds eleven separators"
        );

        // (b) four maximum leaf cells fill an `init`ed leaf exactly.
        let mut lf = vec![0u8; ps];
        page::init(&mut lf, PageKind::Leaf).unwrap();
        let val = vec![0x5Au8; v];
        for i in 0..4u32 {
            // A leaf with room for exactly one more maximum cell is safe.
            assert!(page::is_safe(&lf).unwrap(), "{ctx}: {i} cells, not safe");
            let key = ckey(i, k);
            let pos = page::leaf_find(&lf, &key).unwrap().unwrap_err();
            assert!(
                page::leaf_insert(&mut lf, pos, &key, &val).unwrap(),
                "{ctx}: maximum leaf cell {i} refused"
            );
        }
        assert_eq!(page::free_bytes(&lf).unwrap(), 0, "{ctx}: leaf free bytes");
        assert!(
            !page::is_safe(&lf).unwrap(),
            "{ctx}: a full leaf is not safe"
        );
        assert!(
            !page::leaf_insert(&mut lf, 4, &ckey(4, k), &val).unwrap(),
            "{ctx}: a fifth maximum cell fits"
        );
        // ... and four (indeed eleven) maximum separators an inner page.
        let mut ip = vec![0u8; ps];
        page::init(&mut ip, PageKind::Inner).unwrap();
        for i in 0..11u32 {
            assert!(
                page::inner_insert(&mut ip, i as usize, PageId(u64::from(i) + 1), &ckey(i, k))
                    .unwrap(),
                "{ctx}: maximum separator {i} refused"
            );
        }
        assert!(
            !page::inner_insert(&mut ip, 11, PageId(12), &ckey(11, k)).unwrap(),
            "{ctx}: a twelfth maximum separator fits"
        );

        // (c) the size check: `|k| + zeros(k) + 10 ≤ K_MAX` (§7.2).
        assert_eq!(
            page::check_key_size(ps, &vec![0x41; k - 10]).unwrap(),
            k,
            "{ctx}"
        );
        match page::check_key_size(ps, &vec![0x41; k - 9]) {
            Err(StoreError::KeyTooLarge(n)) => assert_eq!(n, k + 1, "{ctx}"),
            other => panic!("{ctx}: a key one byte over K_MAX gave {other:?}"),
        }
        let z = (k - 10) / 2;
        assert_eq!(
            page::check_key_size(ps, &vec![0; z]).unwrap(),
            2 * z + 10,
            "{ctx}"
        );
        match page::check_key_size(ps, &vec![0; z + 1]) {
            Err(StoreError::KeyTooLarge(n)) => assert_eq!(n, 2 * z + 12, "{ctx}"),
            other => panic!("{ctx}: {} zero bytes gave {other:?}", z + 1),
        }
        let mixed_key = [7u8, 0, 0, 9, 0, 1, 2, 0];
        assert_eq!(page::entry_key_len(&mixed_key), 8 + 4 + 10, "{ctx}");
        assert_eq!(page::check_key_size(ps, &mixed_key).unwrap(), 22, "{ctx}");
    }
    assert_eq!(page::entry_key_len(&[]), 10);
    // (d) the check at a size outside PAGE_SIZES.
    for len in BAD_LENS {
        expect_invalid(page::check_key_size(len, b"k"), &format!("(d) {len}"));
    }
}

// ---------------------------------------------------------------------------
// The header codec and the slotted body (card A-2's own tests)
// ---------------------------------------------------------------------------

/// A-0-F2: `header` refuses `free_start > free_end` and `free_end > len`
/// itself, and `free_bytes` and `is_safe` are `Corrupt` too (their checked
/// subtraction alone would be, without `header`'s check: HEADER-ORDER-OFF).
#[test]
fn header_order_corrupt() {
    let mut base = vec![0u8; 8192];
    page::init(&mut base, PageKind::Leaf).unwrap();
    page::header(&base).unwrap();

    let mut p = base.clone();
    p[28..32].copy_from_slice(&100u32.to_le_bytes());
    p[32..36].copy_from_slice(&90u32.to_le_bytes());
    expect_any_corrupt(page::header(&p), "free_start 100 > free_end 90: header");
    expect_any_corrupt(
        page::free_bytes(&p),
        "free_start 100 > free_end 90: free_bytes",
    );
    expect_any_corrupt(page::is_safe(&p), "free_start 100 > free_end 90: is_safe");

    let mut q = base.clone();
    q[32..36].copy_from_slice(&8193u32.to_le_bytes());
    expect_any_corrupt(page::header(&q), "free_end 8193: header");
    expect_any_corrupt(page::free_bytes(&q), "free_end 8193: free_bytes");
    expect_any_corrupt(page::is_safe(&q), "free_end 8193: is_safe");
}

/// §3.1's 24 header bytes: `write_header`, `seal` and `read_header`
/// round-trip for every kind at every size, each byte where the spec puts
/// it; every malformed header is `Corrupt`; Work 1's golden vectors.
#[test]
fn page_header_codec() {
    for b in 0..=255u8 {
        let kind = Kind::from_byte(b);
        assert_eq!(kind.is_some(), (3..=9).contains(&b), "kind byte {b}");
        if let Some(k) = kind {
            assert_eq!(k as u8, b, "kind byte {b}");
        }
    }
    for ps in SIZES {
        for kb in 3u8..=9 {
            let kind = Kind::from_byte(kb).unwrap();
            let id = 0xF0E1_D2C3_B4A5_9687 ^ u64::from(kb);
            let epoch = 0x8000_0001 ^ u32::from(kb);
            let ctx = format!("{ps} bytes, kind {kb}");
            let mut pg = patterned(ps);
            page::write_header(&mut pg, kind, id, epoch).unwrap();
            assert_eq!(pg[..4], patterned(ps)[..4], "{ctx}: write_header left crc");
            assert_eq!(pg[4], kb, "{ctx}: kind @4");
            assert_eq!(pg[5], 0, "{ctx}: flags @5");
            assert_eq!(pg[6..8], [0, 0], "{ctx}: reserved @6");
            assert_eq!(pg[8..16], id.to_le_bytes(), "{ctx}: id @8");
            assert_eq!(pg[16..20], epoch.to_le_bytes(), "{ctx}: epoch @16");
            assert_eq!(pg[20..24], [0; 4], "{ctx}: reserved @20");
            assert_eq!(pg[24..], patterned(ps)[24..], "{ctx}: body untouched");
            let crc = page::seal(&mut pg).unwrap();
            assert_eq!(crc, crc32c_bitwise(&pg[4..]), "{ctx}: seal's crc");
            assert_eq!(pg[..4], crc.to_le_bytes(), "{ctx}: crc @0");
            assert_eq!(
                page::read_header(&pg).unwrap(),
                PageHeader {
                    crc,
                    kind,
                    id,
                    epoch
                },
                "{ctx}: round trip"
            );
            assert_eq!(
                oracle_header(&pg),
                Some((crc, kb, id, epoch)),
                "{ctx}: oracle"
            );
        }

        let mut good = patterned(ps);
        page::write_header(&mut good, Kind::Leaf, 7, 3).unwrap();
        page::seal(&mut good).unwrap();
        page::read_header(&good).unwrap();
        let mut bad_pages: Vec<(String, Vec<u8>)> = Vec::new();
        for k in [0u8, 1, 2, 10, 255] {
            let mut p = good.clone();
            p[4] = k;
            bad_pages.push((format!("kind {k}"), p));
        }
        for (at, v) in [(5, 1u8), (5, 0x80), (6, 1), (7, 0x80)] {
            let mut p = good.clone();
            p[at] = v;
            bad_pages.push((format!("byte {at} = {v:#x}"), p));
        }
        for at in 20..24 {
            let mut p = good.clone();
            p[at] = 0x10;
            bad_pages.push((format!("byte {at}"), p));
        }
        // Every kind byte outside 3-9, and every bit of `flags` and of
        // both reserved fields set alone, so that each is judged whole.
        for k in (0..=255u8).filter(|k| !(3..=9).contains(k)) {
            let mut p = good.clone();
            p[4] = k;
            bad_pages.push((format!("kind byte {k}"), p));
        }
        for at in (5..8).chain(20..24) {
            for bit in 0..8 {
                let mut p = good.clone();
                p[at] |= 1 << bit;
                bad_pages.push((format!("byte {at} bit {bit}"), p));
            }
        }
        for (what, mut p) in bad_pages {
            // Re-sealed, so only the structure can refuse it.
            page::seal(&mut p).unwrap();
            assert_eq!(oracle_header(&p), None, "{ps} bytes, {what}: oracle");
            expect_any_corrupt(page::read_header(&p), &format!("{ps} bytes, {what}"));
        }
        let mut grown = good.clone();
        grown.push(0);
        expect_any_corrupt(
            page::read_header(&good[..ps - 1]),
            &format!("{ps} bytes cut"),
        );
        expect_any_corrupt(page::read_header(&grown), &format!("{ps} bytes grown"));
    }
    for len in BAD_LENS {
        let mut p = vec![0u8; len];
        if len > 4 {
            p[4] = 3;
        }
        expect_any_corrupt(page::read_header(&p), &format!("{len} bytes"));
        let before = p.clone();
        expect_invalid(
            page::write_header(&mut p, Kind::Leaf, 1, 1),
            &format!("{len}"),
        );
        expect_invalid(page::seal(&mut p), &format!("seal {len}"));
        assert_eq!(p, before, "{len} bytes: a refused write changed the buffer");
    }

    // Work 1's golden vectors: `init(Leaf)`, `write_header(Leaf, 7, 3)`,
    // `seal`, on a zeroed page.
    let golden = [
        (
            4096,
            0x64EB_FE3B_u32,
            "3bfeeb640300000007000000000000000300000000000000000000002c000000001000000000000000000000",
        ),
        (
            65536,
            0x3349_45A7,
            "a74549330300000007000000000000000300000000000000000000002c000000000001000000000000000000",
        ),
    ];
    for (ps, crc, first44) in golden {
        let mut pg = vec![0u8; ps];
        page::init(&mut pg, PageKind::Leaf).unwrap();
        page::write_header(&mut pg, Kind::Leaf, 7, 3).unwrap();
        assert_eq!(page::seal(&mut pg).unwrap(), crc, "{ps}: golden crc");
        assert_eq!(hex(&pg[..44]), first44, "{ps}: golden bytes");
        assert!(pg[44..].iter().all(|&b| b == 0), "{ps}: golden tail");
    }
}

/// The slotted body on the new header at every allowed size (§3.1: "every
/// in-page offset field must address the whole page at every allowed page
/// size"): an empty page's pointers, a fill to refusal with cells of mixed
/// sizes, a removal of every cell and a compaction, and P-SPLIT's promise
/// that both halves of a split accept one more maximum cell, for leaves
/// and for inner pages. At 65536 bytes `free_end` is 65536, and a corrupt
/// empty cell whose compacted offset would be 65536 is refused.
#[test]
fn slotted_every_page_size() {
    for ps in SIZES {
        let (kmax, vmax) = (page::k_max(ps), page::v_inline(ps));
        let ctx = format!("{ps} bytes");

        // The empty pages `init` writes, byte for byte, over any old bytes;
        // and what `header` refuses in the B+tree header.
        for (kind, kb) in [(PageKind::Leaf, 3u8), (PageKind::Inner, 4)] {
            let mut e = patterned(ps);
            page::init(&mut e, kind).unwrap();
            assert_eq!(e[..44], init_bytes(ps, kb), "{ctx}: init({kind:?})");
            assert_eq!(e[44..], patterned(ps)[44..], "{ctx}: init({kind:?}) body");
            let mut bad: Vec<(String, Vec<u8>)> = Vec::new();
            for at in [26, 27] {
                let mut p = e.clone();
                p[at] = 1;
                bad.push((format!("byte {at}"), p));
            }
            let mut p = e.clone();
            p[24..26].copy_from_slice(&1u16.to_le_bytes());
            bad.push(("nslots 1 with free_start 44".into(), p));
            // The high bytes of free_start and free_end: free_start at or
            // above 2^16 (bytes 30, 31) and free_end past the page (bytes 34,
            // 35), so each u32 is read whole.
            for (at, v) in [(30, 1u8), (31, 1), (34, 2), (35, 1)] {
                let mut p = e.clone();
                p[at] = v;
                bad.push((format!("byte {at} = {v}"), p));
            }
            for k in [5u8, 6, 7, 8, 9] {
                let mut p = e.clone();
                p[4] = k;
                bad.push((format!("kind {k}"), p));
            }
            // Every bit of `nslots` and of bytes 26..28, and the high bits
            // of `free_start` (16..32, past every page's end) and of
            // `free_end` (17..32), each set alone, so that each field is
            // read and compared whole.
            for bit in 0..16 {
                let mut p = e.clone();
                p[24..26].copy_from_slice(&(1u16 << bit).to_le_bytes());
                bad.push((format!("nslots bit {bit}"), p));
                let mut p = e.clone();
                p[26..28].copy_from_slice(&(1u16 << bit).to_le_bytes());
                bad.push((format!("bytes 26..28 bit {bit}"), p));
            }
            for bit in 16..32 {
                let mut p = e.clone();
                p[28..32].copy_from_slice(&(44u32 | (1 << bit)).to_le_bytes());
                bad.push((format!("free_start bit {bit}"), p));
                if bit > 16 {
                    let mut p = e.clone();
                    p[32..36].copy_from_slice(&(ps as u32 | (1 << bit)).to_le_bytes());
                    bad.push((format!("free_end bit {bit}"), p));
                }
            }
            for (what, p) in bad {
                assert_eq!(oracle_slotted(&p), None, "{ctx}: {kind:?}, {what}: oracle");
                expect_any_corrupt(page::header(&p), &format!("{ctx}: {kind:?}, {what}"));
            }
        }

        // The cell readers on raw pages: a Leaf and an Inner page of one
        // cell each, written byte by byte at the page's end, with a second
        // well-formed copy of the cell just below the cell area. Each bound
        // `slot` checks, a leaf's right-most child, and every bit of the
        // slot's and the cell's length fields are judged, so a dropped
        // bound or a narrowed read is caught.
        let child = 0x0102_0304_0506_0708u64;
        for (kb, cell, want) in [
            (
                3u8,
                [&1u16.to_le_bytes()[..], &3u32.to_le_bytes(), b"k", b"vvv"].concat(),
                (b"k".to_vec(), b"vvv".to_vec()),
            ),
            (
                4u8,
                [&1u16.to_le_bytes()[..], &child.to_le_bytes(), b"k"].concat(),
                (child.to_le_bytes().to_vec(), b"k".to_vec()),
            ),
        ] {
            let n = cell.len();
            let at = ps - n;
            let mut raw = vec![0u8; ps];
            raw[..44].copy_from_slice(&init_bytes(ps, kb));
            raw[24..26].copy_from_slice(&1u16.to_le_bytes());
            raw[28..32].copy_from_slice(&48u32.to_le_bytes());
            raw[32..36].copy_from_slice(&(at as u32).to_le_bytes());
            raw[44..46].copy_from_slice(&(at as u16).to_le_bytes());
            raw[46..48].copy_from_slice(&(n as u16).to_le_bytes());
            raw[at..].copy_from_slice(&cell);
            raw[at - n..at].copy_from_slice(&cell);
            let read = |p: &[u8]| -> Result<(Vec<u8>, Vec<u8>), StoreError> {
                if kb == 3 {
                    page::leaf_cell(p, 0).map(|(k, v)| (k.to_vec(), v.to_vec()))
                } else {
                    page::inner_cell(p, 0).map(|(c, k)| (c.0.to_le_bytes().to_vec(), k.to_vec()))
                }
            };
            let ctx = format!("{ctx}: raw kind {kb}");
            assert_eq!(oracle_slotted(&raw), Some((kb, 1, 48, at)), "{ctx}: oracle");
            assert_eq!(page::slot(&raw, 0).unwrap(), (at, n), "{ctx}: slot 0");
            assert_eq!(read(&raw).unwrap(), want, "{ctx}: cell 0");
            if kb == 3 {
                expect_any_corrupt(page::right_child(&raw), &format!("{ctx}: right child"));
            }
            // Slots `slot` refuses: an index past `nslots` (0, with
            // `free_start` 44, the slot's bytes left), an offset below
            // `free_end`, and a cell one byte past the page.
            let mut slot_bad: Vec<(&str, Vec<u8>)> = Vec::new();
            let mut p = raw.clone();
            p[24..26].fill(0);
            p[28..32].copy_from_slice(&44u32.to_le_bytes());
            slot_bad.push(("slot 0 past nslots 0", p));
            let mut p = raw.clone();
            p[44..46].copy_from_slice(&((at - n) as u16).to_le_bytes());
            slot_bad.push(("a slot below free_end", p));
            let mut p = raw.clone();
            p[46..48].copy_from_slice(&((n + 1) as u16).to_le_bytes());
            slot_bad.push(("a cell one byte past the page", p));
            for (what, p) in slot_bad {
                page::header(&p).unwrap();
                expect_any_corrupt(page::slot(&p, 0), &format!("{ctx}: {what}: slot"));
                expect_any_corrupt(read(&p), &format!("{ctx}: {what}: cell"));
            }
            // Every bit of the slot's `len`, of the cell's `klen` and of a
            // leaf cell's `vlen`, each flipped alone: the lengths no longer
            // agree, so the cell is refused.
            let mut cell_bad: Vec<(String, Vec<u8>)> = Vec::new();
            for bit in 0..16 {
                let mut p = raw.clone();
                p[46..48].copy_from_slice(&((n as u16) ^ (1 << bit)).to_le_bytes());
                cell_bad.push((format!("slot len bit {bit}"), p));
                let mut p = raw.clone();
                p[at..at + 2].copy_from_slice(&(1u16 ^ (1 << bit)).to_le_bytes());
                cell_bad.push((format!("klen bit {bit}"), p));
            }
            if kb == 3 {
                for bit in 0..32 {
                    let mut p = raw.clone();
                    p[at + 2..at + 6].copy_from_slice(&(3u32 ^ (1 << bit)).to_le_bytes());
                    cell_bad.push((format!("vlen bit {bit}"), p));
                }
            }
            for (what, p) in cell_bad {
                expect_any_corrupt(read(&p), &format!("{ctx}: {what}"));
            }
        }

        // --- Leaf ---
        let mut lf = vec![0u8; ps];
        page::init(&mut lf, PageKind::Leaf).unwrap();
        let h = page::header(&lf).unwrap();
        assert_eq!(
            (h.kind, h.nslots, h.free_start, h.free_end),
            (PageKind::Leaf, 0, 44, ps),
            "{ctx}"
        );
        assert_eq!(
            oracle_slotted(&lf),
            Some((3, 0, 44, ps)),
            "{ctx}: raw B+tree header"
        );
        assert_eq!(
            le_u32(&lf, 32) as usize,
            ps,
            "{ctx}: free_end @32 is the page size"
        );
        let cell = |i: u32| {
            (
                ckey(2 * i, mixed(i, 4, kmax)),
                vec![(i % 251) as u8; mixed(i + 1, 0, vmax)],
            )
        };
        let mut n = 0u32;
        let pending = loop {
            let (k, v) = cell(n);
            let pos = page::leaf_find(&lf, &k).unwrap().unwrap_err();
            assert_eq!(pos, n as usize, "{ctx}: ascending keys append");
            if !page::leaf_insert(&mut lf, pos, &k, &v).unwrap() {
                break (k, v);
            }
            n += 1;
        };
        assert!(
            n >= 4,
            "{ctx}: a leaf took only {n} cells of at most maximum size"
        );
        for i in 0..n {
            let (k, v) = cell(i);
            assert_eq!(
                page::leaf_cell(&lf, i as usize).unwrap(),
                (k.as_slice(), v.as_slice()),
                "{ctx}: cell {i}"
            );
        }
        // Remove every cell, then compact: the page is empty again.
        let mut emptied = lf.clone();
        for i in 0..n {
            page::leaf_remove(&mut emptied, ((i * 7) % (n - i)) as usize).unwrap();
        }
        page::compact(&mut emptied).unwrap();
        let h = page::header(&emptied).unwrap();
        assert_eq!(
            (h.nslots, h.free_start, h.free_end),
            (0, 44, ps),
            "{ctx}: emptied leaf"
        );
        assert_eq!(
            page::hole_bytes(&emptied).unwrap(),
            0,
            "{ctx}: emptied leaf holes"
        );
        // Split the full leaf with the pending cell (P-SPLIT).
        let (mut left, mut right) = (lf.clone(), vec![0u8; ps]);
        let sep = page::leaf_split(&mut left, &mut right, (&pending.0, &pending.1)).unwrap();
        let (hl, hr) = (page::header(&left).unwrap(), page::header(&right).unwrap());
        assert_eq!(
            hl.nslots + hr.nslots,
            n as usize + 1,
            "{ctx}: split keeps every cell"
        );
        assert!(
            hl.nslots > 0 && hr.nslots > 0,
            "{ctx}: both halves non-empty"
        );
        assert_eq!(
            page::leaf_cell(&right, 0).unwrap().0,
            sep.as_slice(),
            "{ctx}: separator"
        );
        let max_val = vec![0xC3u8; vmax];
        for (half, key) in [
            (&mut left, ckey(1, kmax)),
            (&mut right, ckey(2 * n + 1, kmax)),
        ] {
            let pos = page::leaf_find(half, &key).unwrap().unwrap_err();
            assert!(
                page::leaf_insert(half, pos, &key, &max_val).unwrap(),
                "{ctx}: a half of a leaf split refused a maximum cell"
            );
        }

        // --- Inner ---
        let mut ip = vec![0u8; ps];
        page::init(&mut ip, PageKind::Inner).unwrap();
        let h = page::header(&ip).unwrap();
        assert_eq!(
            (h.kind, h.nslots, h.free_start, h.free_end),
            (PageKind::Inner, 0, 44, ps),
            "{ctx}"
        );
        assert_eq!(
            oracle_slotted(&ip),
            Some((4, 0, 44, ps)),
            "{ctx}: raw inner header"
        );
        let sep_of = |i: u32| ckey(2 * i, mixed(i, 4, kmax));
        // Child ids whose top six bytes are all non-zero (the low two count
        // the cells), so a cell's u64 child is read whole.
        let child_of = |i: u32| PageId(0xA1B2_C3D4_E5F6_0000 + u64::from(i));
        let mut m = 0u32;
        let pending = loop {
            let s = sep_of(m);
            let pos = page::inner_cell_position(&ip, &s).unwrap().unwrap_err();
            if !page::inner_insert(&mut ip, pos, child_of(m), &s).unwrap() {
                break (child_of(m), s);
            }
            m += 1;
        };
        // A right-most child with every byte non-zero, so the u64 at 36
        // is read whole.
        let rc = PageId(0xF1E2_D3C4_B5A6_9788);
        page::set_right_child(&mut ip, rc).unwrap();
        assert_eq!(le_u64(&ip, 36), rc.0, "{ctx}: right child @36");
        assert_eq!(page::right_child(&ip).unwrap(), rc, "{ctx}: right child");
        assert!(m >= 4, "{ctx}: an inner page took only {m} separators");
        for i in 0..m {
            assert_eq!(
                page::inner_cell(&ip, i as usize).unwrap(),
                (child_of(i), sep_of(i).as_slice()),
                "{ctx}: inner cell {i}"
            );
        }
        let mut emptied = ip.clone();
        for _ in 0..m {
            page::inner_remove(&mut emptied, 0).unwrap();
        }
        page::compact(&mut emptied).unwrap();
        let h = page::header(&emptied).unwrap();
        assert_eq!(
            (h.nslots, h.free_start, h.free_end),
            (0, 44, ps),
            "{ctx}: emptied inner"
        );
        let (mut left, mut right) = (ip.clone(), vec![0u8; ps]);
        let up = page::inner_split(&mut left, &mut right, (pending.0, &pending.1)).unwrap();
        let (hl, hr) = (page::header(&left).unwrap(), page::header(&right).unwrap());
        assert_eq!(
            hl.nslots + hr.nslots + 1,
            m as usize + 1,
            "{ctx}: inner split keeps every cell"
        );
        assert!(
            hl.nslots > 0 && hr.nslots > 0,
            "{ctx}: both inner halves non-empty"
        );
        assert_eq!(
            page::right_child(&right).unwrap(),
            rc,
            "{ctx}: right child moves right"
        );
        assert_eq!(
            page::inner_route(&left, &up).unwrap().0,
            hl.nslots,
            "{ctx}: up routes past left"
        );
        for (half, s) in [
            (&mut left, ckey(1, kmax)),
            (&mut right, ckey(2 * m + 1, kmax)),
        ] {
            let pos = page::inner_cell_position(half, &s).unwrap().unwrap_err();
            assert!(
                page::inner_insert(half, pos, PageId(7), &s).unwrap(),
                "{ctx}: a half of an inner split refused a maximum separator"
            );
        }
    }

    // A corrupt empty cell at the end of a 65536-byte page: its compacted
    // offset would be 65536, which a u16 slot cannot hold. `compact`
    // refuses it and leaves the page as it was.
    let mut p = vec![0u8; 65536];
    page::init(&mut p, PageKind::Leaf).unwrap();
    p[24..26].copy_from_slice(&1u16.to_le_bytes());
    p[28..32].copy_from_slice(&48u32.to_le_bytes());
    p[32..36].copy_from_slice(&65535u32.to_le_bytes());
    p[44..46].copy_from_slice(&65535u16.to_le_bytes());
    p[46..48].copy_from_slice(&0u16.to_le_bytes());
    assert_eq!(
        page::slot(&p, 0).unwrap(),
        (65535, 0),
        "the empty cell is in bounds"
    );
    let before = p.clone();
    expect_any_corrupt(page::compact(&mut p), "compact of an empty cell at 65536");
    assert_eq!(p, before, "a refused compaction changed the page");
}

// ---------------------------------------------------------------------------
// The slotted body's refusals and the tree's page helpers (card A-4a)
// ---------------------------------------------------------------------------

/// A Leaf of 8192 bytes whose three slots name the same `len` bytes at
/// offset 200: each cell lies inside `[free_end, len)` with `free_end` 200,
/// so `header` accepts the page and `slot` each cell, and the three overlap.
fn overlapping_cells_page(len: usize) -> Result<Vec<u8>, StoreError> {
    let mut p = vec![0u8; 8192];
    page::init(&mut p, PageKind::Leaf)?;
    p[24..26].copy_from_slice(&3u16.to_le_bytes());
    p[28..32].copy_from_slice(&((44 + 3 * 4) as u32).to_le_bytes());
    p[32..36].copy_from_slice(&200u32.to_le_bytes());
    for i in 0..3 {
        p[44 + 4 * i..44 + 4 * i + 2].copy_from_slice(&200u16.to_le_bytes());
        p[44 + 4 * i + 2..44 + 4 * i + 4].copy_from_slice(&(len as u16).to_le_bytes());
    }
    p[200..200 + len].copy_from_slice(&patterned(len));
    Ok(p)
}

/// A-2-F1 (card A-4a; verdict A-2, finding (a)): three overlapping cells at
/// offset 200 of an 8192-byte Leaf, of 2716, 2727, 2730 and 2700 bytes each,
/// the gate's four probes. Each is refused with `Corrupt`, byte for byte
/// unchanged. Three of 2716 fill the page's usable bytes (their compacted
/// top is 44, the slot array's); three of 2727 and of 2730 would write over
/// the page header; three of 2700 leave 92 bytes, where the unguarded
/// compaction laid the cells out and returned `Ok`. Non-overlapping cells
/// fill at most the cell area, so their top is never below `free_end`.
/// Mutant COMPACT-OVERLAP-UNGUARDED.
#[test]
fn compact_overlapping_cells() {
    for len in [2716usize, 2727, 2730, 2700] {
        let ctx = format!("three cells of {len} bytes at 200");
        let mut p = overlapping_cells_page(len).unwrap();
        // The fixture: a page and cells every reader accepts, one by one.
        assert_eq!(page::header(&p).unwrap().nslots, 3, "{ctx}: header");
        for i in 0..3 {
            assert_eq!(page::slot(&p, i).unwrap(), (200, len), "{ctx}: slot {i}");
        }
        let before = p.clone();
        expect_any_corrupt(page::compact(&mut p), &ctx);
        assert_eq!(p, before, "{ctx}: a refused compaction changed the page");
    }
}

/// A-2-F2 (card A-4a; verdict A-2, judgment call 6): the B+tree header's
/// table says "right-most child page id (inner pages; 0 in a leaf)". At
/// every page size, an `init`ed Leaf with any one bit of bytes 36..44 set
/// is `Corrupt` from `header`, and so from the readers that go through it;
/// an Inner page with the same bit set is a page whose right-most child is
/// that value. Mutant LEAF-RIGHT-CHILD-UNCHECKED.
///
/// This file's raw-byte oracle `oracle_slotted` carries the same Leaf rule
/// (card A-4a, ESCALATE 1's fix), so `fuzz_slotted` holds `header` to it on
/// every mutated Leaf.
#[test]
fn leaf_right_child_nonzero() {
    for ps in SIZES {
        for bit in 0..64 {
            let v = 1u64 << bit;
            let ctx = format!("{ps} bytes, bit {bit}");
            let mut leaf = vec![0u8; ps];
            page::init(&mut leaf, PageKind::Leaf).unwrap();
            leaf[36..44].copy_from_slice(&v.to_le_bytes());
            expect_any_corrupt(page::header(&leaf), &format!("{ctx}: Leaf, header"));
            expect_any_corrupt(page::free_bytes(&leaf), &format!("{ctx}: Leaf, free_bytes"));
            expect_any_corrupt(page::slot(&leaf, 0), &format!("{ctx}: Leaf, slot"));
            let mut inner = vec![0u8; ps];
            page::init(&mut inner, PageKind::Inner).unwrap();
            inner[36..44].copy_from_slice(&v.to_le_bytes());
            let h = page::header(&inner).unwrap();
            assert_eq!(
                (h.kind, h.nslots, h.right_child),
                (PageKind::Inner, 0, PageId(v)),
                "{ctx}: Inner"
            );
            assert_eq!(page::right_child(&inner).unwrap(), PageId(v), "{ctx}");
        }
    }
}

/// `init_body` keeps a page's identity (card A-4a; S-STORE §3.1, §3.3): at
/// every page size, over a header `write_header` wrote with an id and an
/// epoch and any `crc`, it leaves bytes 0..4 and 8..20 as they were, writes
/// the kind it is asked for, the reserved bytes 0 and an empty B+tree body,
/// and leaves the rest of the page alone; `header` then accepts the page
/// with no slot. A length outside `PAGE_SIZES` is `Invalid` and writes
/// nothing. Mutants on `reset_body` (REBUILD-RESETS-IDENTITY among them).
#[test]
fn init_body_keeps_identity() {
    const ID: u64 = 0x0102_0304_0506_0708;
    const EPOCH: u32 = 9;
    const CRC: u32 = 0xDEAD_BEEF;
    for ps in SIZES {
        for (kind, kb) in [(PageKind::Leaf, 3u8), (PageKind::Inner, 4)] {
            let ctx = format!("{ps} bytes, {kind:?}");
            let mut p = patterned(ps);
            page::write_header(&mut p, Kind::Leaf, ID, EPOCH).unwrap();
            p[..4].copy_from_slice(&CRC.to_le_bytes());
            let before = p.clone();
            page::init_body(&mut p, kind).unwrap();
            assert_eq!(p[..4], CRC.to_le_bytes(), "{ctx}: crc @0 kept");
            assert_eq!(p[4], kb, "{ctx}: kind @4");
            assert_eq!(p[5..8], [0; 3], "{ctx}: flags and reserved @5");
            assert_eq!(p[8..16], ID.to_le_bytes(), "{ctx}: id @8 kept");
            assert_eq!(p[16..20], EPOCH.to_le_bytes(), "{ctx}: epoch @16 kept");
            assert_eq!(p[20..24], [0; 4], "{ctx}: reserved @20");
            assert_eq!(p[24..44], init_bytes(ps, kb)[24..44], "{ctx}: body");
            assert_eq!(p[44..], before[44..], "{ctx}: the rest untouched");
            let h = page::header(&p).unwrap();
            assert_eq!(
                (h.kind, h.nslots, h.free_start, h.free_end, h.right_child),
                (kind, 0, 44, ps, PageId(0)),
                "{ctx}: header"
            );
            assert_eq!(
                page::read_header(&p).unwrap(),
                PageHeader {
                    crc: CRC,
                    kind: Kind::from_byte(kb).unwrap(),
                    id: ID,
                    epoch: EPOCH,
                },
                "{ctx}: page header"
            );
        }
    }
    for len in BAD_LENS {
        let mut p = patterned(len);
        let before = p.clone();
        expect_invalid(
            page::init_body(&mut p, PageKind::Leaf),
            &format!("{len} bytes"),
        );
        assert_eq!(
            p, before,
            "{len} bytes: a refused init_body changed the page"
        );
    }
}

/// A page's identity as its header carries it: `(crc field, id, epoch)`.
fn identity(p: &[u8]) -> Result<(Vec<u8>, u64, u32), StoreError> {
    let h = page::read_header(p)?;
    Ok((p[..4].to_vec(), h.id, h.epoch))
}

/// `write_header` over a patterned page, then a `crc` field of its own, so
/// that all three identity fields are non-zero and no two are alike.
fn named_page(ps: usize, kind: Kind, id: u64, epoch: u32, crc: u8) -> Result<Vec<u8>, StoreError> {
    let mut p = patterned(ps);
    page::write_header(&mut p, kind, id, epoch)?;
    p[..4].fill(crc);
    Ok(p)
}

/// Splits and rebuilds keep a page's identity (card A-4a Work 1.4; S-STORE
/// §3.3: the next read of a page compares its `id` and `epoch` to the
/// reference): `leaf_split_at`, `inner_split` and `inner_split_list` on pages
/// whose headers carry ids 7 and 8 and epoch 3 leave both pages' `crc`, `id`
/// and `epoch` as they were, the right page's included, and split the cells
/// as they say. Mutant REBUILD-RESETS-IDENTITY.
#[test]
fn split_keeps_identity() {
    const EPOCH: u32 = 3;
    for ps in SIZES {
        let ctx = format!("{ps} bytes");
        let (id_left, id_right) = (7u64, 8u64);
        let (crc_left, crc_right) = (0xC1u8, 0xC2u8);
        let val = |b: u8| vec![b; 30];

        // A leaf of five cells, and the pending one after them: six cells,
        // of which `leaf_split_at` keeps 3 on the left.
        let mut lf = vec![0u8; ps];
        page::init(&mut lf, PageKind::Leaf).unwrap();
        let mut leaf_cells: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for i in 0..5u32 {
            let (k, v) = (ckey(2 * i, 20), val(i as u8));
            let pos = page::leaf_find(&lf, &k).unwrap().unwrap_err();
            assert!(page::leaf_insert(&mut lf, pos, &k, &v).unwrap(), "{ctx}");
            leaf_cells.push((k, v));
        }
        let pending = (ckey(9, 20), val(0xEE));
        leaf_cells.push(pending.clone());
        {
            let (mut left, mut right) = (
                named_page(ps, Kind::Leaf, id_left, EPOCH, crc_left).unwrap(),
                named_page(ps, Kind::Leaf, id_right, EPOCH, crc_right).unwrap(),
            );
            // The left page's body is the leaf's.
            left[24..].copy_from_slice(&lf[24..]);
            let (want_left, want_right) = (identity(&left).unwrap(), identity(&right).unwrap());
            let sep =
                page::leaf_split_at(&mut left, &mut right, (&pending.0, &pending.1), 3).unwrap();
            assert_eq!(identity(&left).unwrap(), want_left, "{ctx}: leaf, left");
            assert_eq!(identity(&right).unwrap(), want_right, "{ctx}: leaf, right");
            assert_eq!(
                (
                    page::header(&left).unwrap().nslots,
                    page::header(&right).unwrap().nslots
                ),
                (3, 3),
                "{ctx}: leaf, three cells each"
            );
            for (page, cells) in [(&left, &leaf_cells[..3]), (&right, &leaf_cells[3..])] {
                for (i, (k, v)) in cells.iter().enumerate() {
                    assert_eq!(
                        page::leaf_cell(page, i).unwrap(),
                        (k.as_slice(), v.as_slice()),
                        "{ctx}: leaf, cell {i}"
                    );
                }
            }
            // The shortest separator of the cells at the split, ckey(4) and
            // ckey(6): the counter's four bytes, one past the three they share.
            assert_eq!(sep, 6u32.to_be_bytes().to_vec(), "{ctx}: separator");
        }
        // A split point that leaves a page empty is the caller's bug: nothing
        // is then written. Six cells with the pending one: `m` is 1 to 5.
        for m in [0usize, 6, 7] {
            let (mut left, mut right) = (
                named_page(ps, Kind::Leaf, id_left, EPOCH, crc_left).unwrap(),
                named_page(ps, Kind::Inner, id_right, EPOCH, crc_right).unwrap(),
            );
            left[24..].copy_from_slice(&lf[24..]);
            let (before_left, before_right) = (left.clone(), right.clone());
            expect_invalid(
                page::leaf_split_at(&mut left, &mut right, (&pending.0, &pending.1), m),
                &format!("{ctx}: m = {m}"),
            );
            assert_eq!(
                (left, right),
                (before_left, before_right),
                "{ctx}: m = {m}: a refused split changed a page"
            );
        }

        // An inner page of four cells and a right-most child, and the
        // pending cell between the second and the third.
        let rc = PageId(0xF1E2_D3C4_B5A6_9788);
        let child_of = |i: u64| PageId(0xA1B2_C3D4_E5F6_0000 + i);
        let base: Vec<(PageId, Vec<u8>)> = (0..4u64)
            .map(|i| (child_of(i), ckey(u32::try_from(i).unwrap(), 20)))
            .collect();
        let mut between = ckey(1, 20);
        *between.last_mut().unwrap() = 0x34;
        let inner_pending = (child_of(9), between);
        let mut inner_cells = base.clone();
        inner_cells.insert(2, inner_pending.clone());
        for via_split in [true, false] {
            let (mut left, mut right) = (
                named_page(ps, Kind::Inner, id_left, EPOCH, crc_left).unwrap(),
                named_page(ps, Kind::Inner, id_right, EPOCH, crc_right).unwrap(),
            );
            // The left page's body: an empty one over the header just
            // written, then the four cells through `inner_insert`.
            left[24..44].copy_from_slice(&init_bytes(ps, 4)[24..44]);
            for (i, (child, sep)) in base.iter().enumerate() {
                assert!(
                    page::inner_insert(&mut left, i, *child, sep).unwrap(),
                    "{ctx}: inner fixture"
                );
            }
            page::set_right_child(&mut left, rc).unwrap();
            let (want_left, want_right) = (identity(&left).unwrap(), identity(&right).unwrap());
            let up = if via_split {
                page::inner_split(&mut left, &mut right, (inner_pending.0, &inner_pending.1))
            } else {
                page::inner_split_list(&mut left, &mut right, &inner_cells, rc)
            }
            .unwrap();
            let what = if via_split {
                "inner_split"
            } else {
                "inner_split_list"
            };
            assert_eq!(identity(&left).unwrap(), want_left, "{ctx}: {what}, left");
            assert_eq!(
                identity(&right).unwrap(),
                want_right,
                "{ctx}: {what}, right"
            );
            // The cell that moved up, and where each side starts.
            let s = inner_cells
                .iter()
                .position(|(_, k)| k.as_slice() == up.as_slice())
                .unwrap();
            assert!(
                (1..inner_cells.len() - 1).contains(&s),
                "{ctx}: {what}, split point"
            );
            let (hl, hr) = (page::header(&left).unwrap(), page::header(&right).unwrap());
            assert_eq!(
                (hl.nslots, hr.nslots, hl.right_child, hr.right_child),
                (s, inner_cells.len() - s - 1, inner_cells[s].0, rc),
                "{ctx}: {what}, cells and children"
            );
            for (page, cells) in [(&left, &inner_cells[..s]), (&right, &inner_cells[s + 1..])] {
                for (i, (child, sep)) in cells.iter().enumerate() {
                    assert_eq!(
                        page::inner_cell(page, i).unwrap(),
                        (*child, sep.as_slice()),
                        "{ctx}: {what}, cell {i}"
                    );
                }
            }
        }
    }
}

/// A split of the other kind of page is refused by its own name, both pages
/// left as they were (SCALE-1-F1 (a)): `leaf_split` and `leaf_split_at` on an
/// Inner page, `inner_split` on a Leaf, each empty and with four cells.
/// Mutants LEAF-SPLIT-ANY-KIND, INNER-SPLIT-ANY-KIND.
#[test]
fn splits_refuse_the_other_kind() {
    for ps in SIZES {
        for n in [0u32, 4] {
            let mut leaf = named_page(ps, Kind::Leaf, 7, 3, 0xC1).unwrap();
            leaf[24..44].copy_from_slice(&init_bytes(ps, 3)[24..44]);
            let mut inner = named_page(ps, Kind::Inner, 7, 3, 0xC1).unwrap();
            inner[24..44].copy_from_slice(&init_bytes(ps, 4)[24..44]);
            for i in 0..n {
                let (at, k) = (i as usize, ckey(i, 20));
                assert!(page::leaf_insert(&mut leaf, at, &k, &[0xEE; 30]).unwrap());
                assert!(page::inner_insert(&mut inner, at, PageId(9), &k).unwrap());
            }
            page::set_right_child(&mut inner, PageId(10)).unwrap();
            let right = named_page(ps, Kind::Leaf, 8, 3, 0xC2).unwrap();
            let k = ckey(9, 20);
            type Split<'a> = &'a dyn Fn(&mut [u8], &mut [u8]) -> Result<Vec<u8>, StoreError>;
            let splits: [(&str, &str, &[u8], Split<'_>); 3] = [
                (
                    "leaf_split",
                    "leaf_split on an inner page",
                    &inner,
                    &|l, r| page::leaf_split(l, r, (&k, b"v")),
                ),
                (
                    "leaf_split_at",
                    "leaf_split on an inner page",
                    &inner,
                    &|l, r| page::leaf_split_at(l, r, (&k, b"v"), 1),
                ),
                ("inner_split", "inner_split on a leaf", &leaf, &|l, r| {
                    page::inner_split(l, r, (PageId(9), &k))
                }),
            ];
            for (what, text, before, split) in splits {
                let ctx = format!("{ps} bytes, {n} cells: {what}");
                let (mut l, mut r) = (before.to_vec(), right.clone());
                expect_corrupt(split(&mut l, &mut r), text, &ctx);
                assert!(l == before && r == right, "{ctx}: a refusal wrote");
            }
        }
    }
}

/// The inner page's helpers over a cell list (card A-4a): `inner_rebuild`
/// and `inner_split_list` at every page size. `inner_rebuild` of a list that
/// fits gives a page whose cells and right child read back as the list, with
/// the page's identity kept; of one that does not fit it answers `false`
/// with the page byte for byte unchanged; of an out-of-order list it is
/// `Corrupt`, nothing written. `inner_split_list` of an overfull list leaves
/// every cell on exactly one side or moved up, both sides non-empty, keys in
/// order. Mutant INNER-LIST-UNORDERED.
#[test]
fn inner_list_helpers() {
    for ps in SIZES {
        let (kmax, u) = (page::k_max(ps), page::usable(ps));
        let ctx = format!("{ps} bytes");
        let child_of = |i: usize| PageId(0xA1B2_C3D4_E5F6_0000 + i as u64);
        let rc = PageId(0xF1E2_D3C4_B5A6_9788);
        // The cost of a list, by the test's own sum: a slot and a 10-byte
        // cell header per cell, then the separators.
        let cost =
            |cells: &[(PageId, Vec<u8>)]| cells.iter().map(|(_, k)| 14 + k.len()).sum::<usize>();

        // A leaf root's page, named: `inner_rebuild` makes it an Inner page
        // under the same name.
        let root = || named_page(ps, Kind::Leaf, 42, 7, 0x7B).unwrap();
        let read_back = |p: &[u8], cells: &[(PageId, Vec<u8>)]| {
            assert_eq!(
                page::header(p).unwrap().nslots,
                cells.len(),
                "{ctx}: nslots"
            );
            for (i, (child, sep)) in cells.iter().enumerate() {
                assert_eq!(
                    page::inner_cell(p, i).unwrap(),
                    (*child, sep.as_slice()),
                    "{ctx}: cell {i}"
                );
            }
            assert_eq!(page::right_child(p).unwrap(), rc, "{ctx}: right child");
        };

        // (0) The costs the tree budgets with: a leaf cell's is its slot, its
        // 6-byte header, its key and its value; an inner cell's is its slot,
        // its 10-byte header and its separator. The maximum cells are A-2's
        // (`LIMITS`), and no cost passes `usize`.
        for [ps, _, _, k, v, leaf, inner] in LIMITS {
            assert_eq!(page::leaf_cell_cost(k, v).unwrap(), leaf, "{ps} bytes");
            assert_eq!(page::inner_cell_cost(k).unwrap(), inner, "{ps} bytes");
            assert_eq!(page::max_leaf_cost(ps), leaf, "{ps} bytes");
            assert_eq!(page::max_inner_cost(ps), inner, "{ps} bytes");
        }
        assert_eq!(page::leaf_cell_cost(334, 669).unwrap(), 4 + 6 + 334 + 669);
        assert_eq!(page::inner_cell_cost(334).unwrap(), 4 + 10 + 334);
        expect_invalid(
            page::leaf_cell_cost(usize::MAX, 1),
            "a leaf cost past usize",
        );
        expect_invalid(
            page::leaf_cell_cost(1, usize::MAX),
            "a leaf cost past usize",
        );
        expect_invalid(
            page::inner_cell_cost(usize::MAX),
            "an inner cost past usize",
        );

        // (a) Eleven maximum separators, the most that fit.
        let eleven: Vec<(PageId, Vec<u8>)> = (0..11)
            .map(|i| (child_of(i), ckey(i as u32, kmax)))
            .collect();
        assert_eq!(cost(&eleven), 11 * page::max_inner_cost(ps), "{ctx}");
        // (b) Twelve cells that fill the page exactly, and the same list one
        // byte longer: the one that does not fit.
        let (n, overhead) = (12usize, 14 * 12);
        let (base, extra) = ((u - overhead) / n, (u - overhead) % n);
        assert!(base < kmax, "{ctx}: the fixture's separators are legal");
        let full: Vec<(PageId, Vec<u8>)> = (0..n)
            .map(|i| (child_of(i), ckey(i as u32, base + usize::from(i < extra))))
            .collect();
        assert_eq!(cost(&full), u, "{ctx}: the full list");
        let mut over = full.clone();
        let last = over.last_mut().unwrap();
        last.1.push(0x35);
        assert_eq!(cost(&over), u + 1, "{ctx}: the list one byte over");

        for cells in [&eleven, &full] {
            let mut p = root();
            let want = identity(&p).unwrap();
            assert!(page::inner_rebuild(&mut p, cells, rc).unwrap(), "{ctx}");
            assert_eq!(identity(&p).unwrap(), want, "{ctx}: identity kept");
            assert_eq!(page::read_header(&p).unwrap().kind, Kind::Inner, "{ctx}");
            read_back(&p, cells);
            // A rebuilt page is contiguous: what is left is its free space.
            assert_eq!(
                page::free_bytes(&p).unwrap(),
                u - cost(cells),
                "{ctx}: free"
            );
        }
        // (c) The list that does not fit: `false`, the page unchanged.
        {
            let mut p = root();
            let before = p.clone();
            assert!(!page::inner_rebuild(&mut p, &over, rc).unwrap(), "{ctx}");
            assert_eq!(p, before, "{ctx}: a refused rebuild changed the page");
            // Twelve maximum separators do not fit either.
            let twelve: Vec<(PageId, Vec<u8>)> = (0..12)
                .map(|i| (child_of(i), ckey(i as u32, kmax)))
                .collect();
            assert!(cost(&twelve) > u, "{ctx}");
            assert!(!page::inner_rebuild(&mut p, &twelve, rc).unwrap(), "{ctx}");
            assert_eq!(p, before, "{ctx}: a refused rebuild changed the page");
        }
        // (d) No cell: an Inner page with the right-most child only.
        {
            let mut p = root();
            assert!(page::inner_rebuild(&mut p, &[], rc).unwrap(), "{ctx}");
            read_back(&p, &[]);
        }
        // (e) Not strictly ascending: refused, nothing written.
        {
            let (mut up, mut same) = (full.clone(), full.clone());
            up.swap(0, 1);
            same[1].1 = same[0].1.clone();
            let mut tail = full.clone();
            tail.last_mut().unwrap().1 = tail[0].1.clone();
            let reversed: Vec<(PageId, Vec<u8>)> = full.iter().rev().cloned().collect();
            for cells in [&up, &same, &tail, &reversed] {
                let mut p = root();
                let before = p.clone();
                expect_any_corrupt(page::inner_rebuild(&mut p, cells, rc), &ctx);
                assert_eq!(p, before, "{ctx}: a refused rebuild changed the page");
            }
        }
        // (f) A page of a length outside PAGE_SIZES.
        for len in BAD_LENS {
            let mut p = patterned(len);
            let before = p.clone();
            expect_invalid(
                page::inner_rebuild(&mut p, &eleven, rc),
                &format!("{len} bytes"),
            );
            assert_eq!(p, before, "{len} bytes: a refused rebuild changed the page");
        }

        // (g) `inner_split_list` of an overfull list: twelve maximum
        // separators, with a right-most child.
        let twelve: Vec<(PageId, Vec<u8>)> = (0..12)
            .map(|i| (child_of(i), ckey(i as u32, kmax)))
            .collect();
        for cells in [&twelve, &over] {
            let (mut left, mut right) = (
                named_page(ps, Kind::Inner, 7, 3, 0xC1).unwrap(),
                named_page(ps, Kind::Inner, 8, 3, 0xC2).unwrap(),
            );
            let (want_left, want_right) = (identity(&left).unwrap(), identity(&right).unwrap());
            let up = page::inner_split_list(&mut left, &mut right, cells, rc).unwrap();
            assert_eq!(identity(&left).unwrap(), want_left, "{ctx}: split, left");
            assert_eq!(identity(&right).unwrap(), want_right, "{ctx}: split, right");
            // The cell that moved up is one of the list's, not an end one.
            let s = cells
                .iter()
                .position(|(_, k)| k.as_slice() == up.as_slice())
                .unwrap_or_else(|| panic!("{ctx}: the separator that moved up is not in the list"));
            assert!((1..cells.len() - 1).contains(&s), "{ctx}: split point {s}");
            let (hl, hr) = (page::header(&left).unwrap(), page::header(&right).unwrap());
            assert_eq!(
                (hl.nslots, hr.nslots, hl.right_child, hr.right_child),
                (s, cells.len() - s - 1, cells[s].0, rc),
                "{ctx}: every cell on one side or moved up, both sides non-empty"
            );
            for (page, part) in [(&left, &cells[..s]), (&right, &cells[s + 1..])] {
                for (i, (child, sep)) in part.iter().enumerate() {
                    assert_eq!(
                        page::inner_cell(page, i).unwrap(),
                        (*child, sep.as_slice()),
                        "{ctx}: split, cell {i}"
                    );
                }
                // Keys in order on the page, and on the right of what moved up.
                for i in 1..page::header(page).unwrap().nslots {
                    assert!(
                        page::inner_cell(page, i - 1).unwrap().1
                            < page::inner_cell(page, i).unwrap().1,
                        "{ctx}: split, separators in order"
                    );
                }
            }
            assert!(
                page::inner_cell(&left, s - 1).unwrap().1 < up.as_slice()
                    && up.as_slice() < page::inner_cell(&right, 0).unwrap().1,
                "{ctx}: what moved up lies between the sides"
            );
        }
        // (h) Fewer than three cells: no split, both pages unchanged.
        for keep in [0usize, 1, 2] {
            let cells: Vec<(PageId, Vec<u8>)> = twelve.iter().take(keep).cloned().collect();
            let (mut left, mut right) = (root(), named_page(ps, Kind::Inner, 8, 3, 0xC2).unwrap());
            let (before_left, before_right) = (left.clone(), right.clone());
            expect_any_corrupt(
                page::inner_split_list(&mut left, &mut right, &cells, rc),
                &ctx,
            );
            assert_eq!(
                (left, right),
                (before_left, before_right),
                "{ctx}: {keep} cells"
            );
        }
    }
}

/// A small generator for the test's own keys (card A-4a: SplitMix64, so the
/// pairs are the same on every run).
struct Rng(u64);

impl Rng {
    /// The next 64 random bits.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A random byte of `alphabet`.
    fn byte(&mut self, alphabet: &[u8]) -> u8 {
        alphabet[(self.next() % alphabet.len() as u64) as usize]
    }
}

/// Whether `s` separates `a` from `b` (S-STORE §6.4): `a < s ≤ b`.
fn separates(a: &[u8], s: &[u8], b: &[u8]) -> bool {
    a < s && s <= b
}

/// The test's own oracle for a shortest separator: `s` separates `a` from
/// `b`, and no proper prefix of `s` does.
fn is_shortest_separator(a: &[u8], s: &[u8], b: &[u8]) -> bool {
    separates(a, s, b) && (0..s.len()).all(|l| !separates(a, &s[..l], b))
}

/// `shortest_separator` (card A-4a; S-STORE §6.4: "the shortest byte string
/// `s` with `last(left) < s ≤ first(right)`"): the card's directed cases,
/// with what the function gives for each; the two refusals; and 2,000 pairs
/// from a fixed-seed generator, checked against the test's own oracle, which
/// asks only what §6.4 says. Mutant SEP-NOT-SHORTEST (the larger key whole,
/// which separates in every directed case but is shortest in none but the
/// 334-byte one, and is caught by the pairs and by `("a", "abc")`).
#[test]
fn shortest_separator_cases() {
    // A 334-byte pair differing in its last byte only: all 334 are needed.
    let mut long_b = vec![0x41u8; 334];
    *long_b.last_mut().unwrap() = 0x42;
    let long_a = vec![0x41u8; 334];
    let cases: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> = vec![
        (b"a".to_vec(), b"b".to_vec(), b"b".to_vec()),
        (b"abc".to_vec(), b"abd".to_vec(), b"abd".to_vec()),
        (b"ab".to_vec(), b"abc".to_vec(), b"abc".to_vec()),
        (
            vec![0x61, 0x62, 0x00],
            vec![0x61, 0x62, 0x01],
            vec![0x61, 0x62, 0x01],
        ),
        (vec![0x61, 0xFF], b"b".to_vec(), b"b".to_vec()),
        // Not in the card's list, and the one directed case where the larger
        // key whole is no separator: its prefix "ab" is the shortest.
        (b"a".to_vec(), b"abc".to_vec(), b"ab".to_vec()),
        (long_a, long_b.clone(), long_b.clone()),
    ];
    for (a, b, want) in &cases {
        assert!(a < b, "the fixture: {a:?} < {b:?}");
        assert_eq!(
            page::shortest_separator(a, b).unwrap(),
            *want,
            "for {a:?} and {b:?}"
        );
        assert!(
            is_shortest_separator(a, want, b),
            "oracle for {a:?} and {b:?}"
        );
    }
    for (a, b) in [
        (b"b".to_vec(), b"a".to_vec()),
        (b"a".to_vec(), b"a".to_vec()),
    ] {
        expect_invalid(page::shortest_separator(&a, &b), "unless a < b");
    }
    // 2,000 pairs: keys of 0 to 40 bytes from three alphabets, the second
    // built to share a prefix of any length with the first.
    let alphabets: [&[u8]; 3] = [
        &(0u8..=255).collect::<Vec<u8>>(),
        &[0x00, 0x01, 0x61, 0xFE, 0xFF],
        &[0x00, 0x01],
    ];
    let mut rng = Rng(0x0A4A_0001_0000_0001);
    let mut pairs = 0usize;
    while pairs < 2000 {
        let alphabet = alphabets[(rng.next() % 3) as usize];
        let a: Vec<u8> = (0..rng.next() % 41).map(|_| rng.byte(alphabet)).collect();
        let shared = rng.next() % (a.len() as u64 + 1);
        let mut b: Vec<u8> = a[..shared as usize].to_vec();
        b.extend((0..rng.next() % 41).map(|_| rng.byte(alphabet)));
        if a == b {
            continue;
        }
        pairs += 1;
        let (a, b) = if a < b { (a, b) } else { (b, a) };
        let s = page::shortest_separator(&a, &b).unwrap();
        assert!(
            is_shortest_separator(&a, &s, &b),
            "for {a:?} and {b:?}: {s:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// map.rs: positions, geometry, map pages
// ---------------------------------------------------------------------------

/// §3.1's positions, card A-2's encoding `radix << 63 | level << 56 |
/// index`: the card's values, the bounds, and a sample in which the two
/// radixes never share an id and `position_of` inverts both.
#[test]
fn position_ids() {
    assert_eq!(map::position_id(Radix::Map, 0, 5).unwrap(), 5);
    assert_eq!(map::position_id(Radix::Map, 1, 0).unwrap(), 1 << 56);
    assert_eq!(map::position_id(Radix::FreeSet, 0, 0).unwrap(), 1 << 63);
    let top = map::position_id(Radix::Map, 127, (1 << 56) - 1).unwrap();
    assert_eq!(top, (127 << 56) | ((1 << 56) - 1));
    assert_eq!(map::position_of(top), (Radix::Map, 127, (1 << 56) - 1));
    expect_invalid(map::position_id(Radix::Map, 128, 0), "level 128");
    expect_invalid(map::position_id(Radix::FreeSet, 255, 0), "level 255");
    expect_invalid(map::position_id(Radix::Map, 0, 1 << 56), "index 2^56");
    // Every index bit from 56 up, alone, is refused at both radixes, so
    // the index check reads the whole u64 and no index reaches the level
    // or the radix bits.
    for bit in 56..64 {
        for radix in [Radix::Map, Radix::FreeSet] {
            expect_invalid(
                map::position_id(radix, 0, 1 << bit),
                &format!("{radix:?} index bit {bit}"),
            );
        }
    }
    expect_invalid(
        map::position_id(Radix::FreeSet, 0, u64::MAX),
        "index u64::MAX",
    );
    let mut seen = std::collections::HashSet::new();
    for level in [0u8, 1, 2, 63, 126, 127] {
        for index in [0u64, 1, 509, 510, 1 << 32, (1 << 56) - 1] {
            let m = map::position_id(Radix::Map, level, index).unwrap();
            let f = map::position_id(Radix::FreeSet, level, index).unwrap();
            assert_eq!(
                m,
                (u64::from(level) << 56) | index,
                "map ({level}, {index})"
            );
            assert_eq!(
                f,
                (1 << 63) | (u64::from(level) << 56) | index,
                "free set ({level}, {index})"
            );
            assert_ne!(m, f);
            assert_eq!(map::position_of(m), (Radix::Map, level, index));
            assert_eq!(map::position_of(f), (Radix::FreeSet, level, index));
            assert!(
                seen.insert(m) && seen.insert(f),
                "({level}, {index}) shares an id"
            );
        }
    }
    for id in [
        0u64,
        1,
        u64::MAX,
        1 << 63,
        (1 << 63) - 1,
        0x0123_4567_89AB_CDEF,
        0xFEDC_BA98_7654_3210,
    ] {
        let (r, l, i) = map::position_of(id);
        assert_eq!(
            map::position_id(r, l, i).unwrap(),
            id,
            "position_of({id:#x}) is total"
        );
    }
}

/// §4.1's geometry: the fanout at each size, a test fanout's bounds, the
/// LPID entry, child and parent, the root level and a cover's overflow.
#[test]
fn map_geometry() {
    for (ps, f) in SIZES.into_iter().zip([254u64, 510, 1022, 2046, 4094]) {
        assert_eq!(map::max_fanout(ps), f, "{ps}");
        let fu = f as usize;
        assert!(
            24 + 16 * fu <= ps && 24 + 16 * (fu + 1) > ps,
            "{ps}: the most refs that fit"
        );
        assert_eq!(MapGeometry::new(ps).unwrap().fanout(), f, "{ps}");
        assert_eq!(MapGeometry::with_fanout(ps, f).unwrap().fanout(), f, "{ps}");
        expect_invalid(MapGeometry::with_fanout(ps, f + 1), &format!("{ps}: f + 1"));
    }
    expect_invalid(MapGeometry::with_fanout(4096, 0), "f = 0");
    expect_invalid(MapGeometry::with_fanout(4096, 1), "f = 1");
    expect_invalid(MapGeometry::with_fanout(4096, 255), "f = 255");
    assert_eq!(MapGeometry::with_fanout(4096, 2).unwrap().fanout(), 2);
    for len in BAD_LENS {
        expect_invalid(MapGeometry::new(len), &format!("new({len})"));
        expect_invalid(
            MapGeometry::with_fanout(len, 2),
            &format!("with_fanout({len}, 2)"),
        );
    }

    let g = MapGeometry::new(8192).unwrap();
    assert_eq!(g.fanout(), 510);
    assert_eq!(g.lpid_entry(0), (0, 0));
    assert_eq!(g.lpid_entry(509), (0, 509));
    assert_eq!(g.lpid_entry(510), (1, 0));
    assert_eq!(
        g.lpid_entry(u64::MAX),
        (u64::MAX / 510, (u64::MAX % 510) as usize)
    );
    for (level, index, slot) in [
        (1u8, 0u64, 0u64),
        (1, 0, 509),
        (2, 3, 17),
        (5, 1000, 509),
        (127, 7, 1),
    ] {
        let (cl, ci) = g.child(level, index, slot).unwrap();
        assert_eq!(
            (cl, ci),
            (level - 1, index * 510 + slot),
            "child of ({level}, {index})"
        );
        assert_eq!(
            g.parent(cl, ci),
            (level, index, slot),
            "parent of ({cl}, {ci})"
        );
    }
    expect_invalid(g.child(0, 0, 0), "a MapLeaf's child");
    expect_invalid(g.child(1, 0, 510), "slot f");
    expect_invalid(g.child(1, u64::MAX, 0), "index overflow");
    assert_eq!(g.root_level_for(0), 1);
    assert_eq!(g.root_level_for(509), 1);
    assert_eq!(g.root_level_for(510), 2);
    assert_eq!(g.root_level_for(510 * 510 - 1), 2);
    assert_eq!(g.root_level_for(510 * 510), 3);
    assert_eq!(g.leaf_cover(0), Some(1));
    assert_eq!(g.leaf_cover(1), Some(510));
    assert_eq!(g.leaf_cover(2), Some(510 * 510));

    let t = MapGeometry::with_fanout(4096, 2).unwrap();
    let levels: Vec<u8> = [1u64, 2, 3, 4]
        .iter()
        .map(|&i| t.root_level_for(i))
        .collect();
    assert_eq!(levels, [1, 2, 2, 3]);
    assert_eq!(t.root_level_for(0), 1);
    assert_eq!(t.root_level_for(u64::MAX), 64);
    assert_eq!(t.leaf_cover(63), Some(1 << 63));
    assert_eq!(t.leaf_cover(64), None);
    assert_eq!(t.lpid_entry(5), (2, 1));
}

/// §4.1's map page body at every size, for a MapLeaf and a MapInner, at the
/// full fanout and a test fanout of 3: the refs round-trip at `24 + 16·i`,
/// the sealed page passes `verify` and `check_map_page`, every refusal is
/// the right error, and Work 4's golden vectors.
#[test]
fn map_page_codec() {
    let first = Ref {
        slot: 300,
        epoch: 8,
        crc: 0xCAFE_BABE,
    };
    let last = Ref {
        slot: 301,
        epoch: 9,
        crc: 0x0102_0304,
    };
    for ps in SIZES {
        for geom in [
            MapGeometry::new(ps).unwrap(),
            MapGeometry::with_fanout(ps, 3).unwrap(),
        ] {
            let f = geom.fanout();
            let fu = f as usize;
            for (level, index) in [(0u8, 2u64), (1, 0)] {
                let ctx = format!("{ps} bytes, f {f}, level {level}");
                let id = (u64::from(level) << 56) | index;
                let mut pg = vec![0xEEu8; ps];
                map::init_map_page(&mut pg, &geom, level, index, 9).unwrap();
                assert!(
                    pg[..4].iter().chain(&pg[24..]).all(|&b| b == 0),
                    "{ctx}: init zeroes"
                );
                assert_eq!(
                    oracle_header(&pg),
                    Some((0, if level == 0 { 6 } else { 7 }, id, 9)),
                    "{ctx}"
                );
                map::set_map_ref(&mut pg, &geom, 0, first).unwrap();
                map::set_map_ref(&mut pg, &geom, f - 1, last).unwrap();
                assert_eq!(pg[24..40], ref_bytes(first), "{ctx}: ref 0 @24");
                let at = 24 + 16 * (fu - 1);
                assert_eq!(pg[at..at + 16], ref_bytes(last), "{ctx}: ref f-1");
                let crc = page::seal(&mut pg).unwrap();
                let r = Ref {
                    slot: 1234,
                    epoch: 9,
                    crc,
                };
                let h = page::verify(&pg, &r, id).unwrap();
                let want_kind = if level == 0 {
                    Kind::MapLeaf
                } else {
                    Kind::MapInner
                };
                assert_eq!(h.kind, want_kind, "{ctx}");
                assert!(oracle_map_ok(&pg, fu, level, index), "{ctx}: oracle");
                map::check_map_page(&pg, &geom, level, index).unwrap();
                for i in 0..f {
                    let want = if i == 0 {
                        first
                    } else if i == f - 1 {
                        last
                    } else {
                        Ref::NULL
                    };
                    assert_eq!(map::map_ref(&pg, &geom, i).unwrap(), want, "{ctx}: ref {i}");
                }

                // Every bit of a mapped ref's slot: ref 0 with its slot
                // bytes set to `1 << bit` (its epoch and crc kept) is still
                // mapped, so the page stays well formed and `map_ref` reads
                // the ref back whole; a check or read that narrows the slot
                // is caught.
                for bit in 0..64 {
                    let mut p = pg.clone();
                    p[24..32].copy_from_slice(&(1u64 << bit).to_le_bytes());
                    page::seal(&mut p).unwrap();
                    assert!(
                        oracle_map_ok(&p, fu, level, index),
                        "{ctx}: slot bit {bit}: oracle"
                    );
                    assert!(
                        map::check_map_page(&p, &geom, level, index).is_ok(),
                        "{ctx}: slot bit {bit}: check_map_page"
                    );
                    assert_eq!(
                        map::map_ref(&p, &geom, 0).unwrap(),
                        Ref {
                            slot: 1u64 << bit,
                            ..first
                        },
                        "{ctx}: slot bit {bit}: map_ref"
                    );
                }

                // Refusals of a caller's bug: Invalid, the page unchanged.
                let mut w = pg.clone();
                expect_invalid(
                    map::set_map_ref(&mut w, &geom, f, first),
                    &format!("{ctx}: ref f"),
                );
                let slot0 = Ref {
                    slot: 0,
                    epoch: 1,
                    crc: 0,
                };
                expect_invalid(
                    map::set_map_ref(&mut w, &geom, 1, slot0),
                    &format!("{ctx}: slot 0, epoch 1"),
                );
                let slot0 = Ref {
                    slot: 0,
                    epoch: 0,
                    crc: 5,
                };
                expect_invalid(
                    map::set_map_ref(&mut w, &geom, 1, slot0),
                    &format!("{ctx}: slot 0, crc 5"),
                );
                // Every power of two at or past the fanout, which a
                // narrowed index check would take for an index below it, is
                // a caller's bug for `map_ref` and for `set_map_ref`.
                for bit in 0..64 {
                    let i = 1u64 << bit;
                    if i < f {
                        continue;
                    }
                    expect_invalid(map::map_ref(&pg, &geom, i), &format!("{ctx}: map_ref {i}"));
                    expect_invalid(
                        map::set_map_ref(&mut w, &geom, i, first),
                        &format!("{ctx}: set ref {i}"),
                    );
                }
                // Every bit of a mapped ref's slot, alone, is accepted and
                // written whole; every bit of an unmapped ref's epoch and
                // crc, alone, is refused.
                for bit in 0..64 {
                    let mut s = pg.clone();
                    let mapped = Ref {
                        slot: 1u64 << bit,
                        ..first
                    };
                    map::set_map_ref(&mut s, &geom, 1, mapped).unwrap();
                    assert_eq!(s[40..56], ref_bytes(mapped), "{ctx}: set slot bit {bit}");
                    let unmapped = Ref {
                        slot: 0,
                        epoch: if bit < 32 { 1 << bit } else { 0 },
                        crc: if bit < 32 { 0 } else { 1 << (bit - 32) },
                    };
                    expect_invalid(
                        map::set_map_ref(&mut w, &geom, 1, unmapped),
                        &format!("{ctx}: set slot 0 with bit {bit} of its epoch or crc"),
                    );
                }
                assert_eq!(w, pg, "{ctx}: a refused set changed the page");
                // A page of the wrong length: one byte short, the map page
                // in a page of another allowed size, and 2^16 bytes longer.
                // Reads are Corrupt, the write Invalid, the page unchanged.
                let other = if ps < 65536 { 2 * ps } else { 32768 };
                let mut resized = vec![0u8; other];
                let k = ps.min(other);
                resized[..k].copy_from_slice(&pg[..k]);
                let mut longer = pg.clone();
                longer.resize(ps + 65536, 0);
                for (what, p) in [
                    ("one byte short", pg[..ps - 1].to_vec()),
                    ("in a page of another allowed size", resized),
                    ("2^16 bytes longer", longer),
                ] {
                    expect_any_corrupt(
                        map::check_map_page(&p, &geom, level, index),
                        &format!("{ctx}: {what}: check_map_page"),
                    );
                    expect_any_corrupt(
                        map::map_ref(&p, &geom, 0),
                        &format!("{ctx}: {what}: map_ref"),
                    );
                    let mut q = p.clone();
                    expect_invalid(
                        map::set_map_ref(&mut q, &geom, 0, first),
                        &format!("{ctx}: {what}: set_map_ref"),
                    );
                    assert_eq!(q, p, "{ctx}: {what}: a refused set changed the page");
                }
                expect_invalid(map::map_ref(&pg, &geom, f), &format!("{ctx}: map_ref f"));

                // Refusals of damaged bytes: Corrupt (each re-sealed, so
                // only the body check can refuse it).
                let mut bad: Vec<(&str, Vec<u8>)> = Vec::new();
                let mut p = pg.clone();
                p[4] = if level == 0 { 7 } else { 6 };
                bad.push(("the other map kind", p));
                let mut p = pg.clone();
                p[8..16].copy_from_slice(&(id + 1).to_le_bytes());
                bad.push(("the id of index + 1", p));
                let mut p = pg.clone();
                p[8..16].copy_from_slice(&((1 << 63) | id).to_le_bytes());
                bad.push(("the free set's id", p));
                // Every bit of the header id, so that the whole id (radix,
                // level and index) is compared.
                for bit in 0..64 {
                    let mut p = pg.clone();
                    p[8..16].copy_from_slice(&(id ^ (1u64 << bit)).to_le_bytes());
                    bad.push(("an id one bit off the position's", p));
                }
                // The first and the last ref with slot 0 but their epoch
                // and crc kept, so that every ref is checked.
                for (i, what) in [
                    (0, "ref 0 with slot 0 and a non-zero epoch and crc"),
                    (fu - 1, "ref f-1 with slot 0 and a non-zero epoch and crc"),
                ] {
                    let mut p = pg.clone();
                    p[24 + 16 * i..24 + 16 * i + 8].fill(0);
                    bad.push((what, p));
                }
                let mut p = pg.clone();
                p[24 + 16 + 12] = 1;
                bad.push(("an unmapped entry with a non-zero crc", p));
                let mut p = pg.clone();
                p[24 + 16 + 8] = 1;
                bad.push(("an unmapped entry with a non-zero epoch", p));
                // Every bit of an unmapped ref's epoch and crc (ref 1, slot
                // 0), each set alone, so that all of their eight bytes are
                // judged.
                for bit in 0..64 {
                    let mut p = pg.clone();
                    p[24 + 16 + 8 + bit / 8] |= 1u8 << (bit % 8);
                    bad.push(("an unmapped ref with one bit of its epoch or crc set", p));
                }
                let mut p = pg.clone();
                p[ps - 1] = 1;
                bad.push(("the last byte", p));
                let mut p = pg.clone();
                p[24 + 16 * fu] = 1;
                bad.push(("the first byte past the refs", p));
                // Every bit of those two bytes, alone, so that the tail
                // rule judges each byte whole.
                for bit in 0..8 {
                    let mut p = pg.clone();
                    p[24 + 16 * fu] = 1 << bit;
                    bad.push(("a bit of the first byte past the refs", p));
                    let mut p = pg.clone();
                    p[ps - 1] = 1 << bit;
                    bad.push(("a bit of the last byte", p));
                }
                if f == 3 {
                    let mut p = pg.clone();
                    p[24 + 16 * 3..24 + 16 * 4].copy_from_slice(&ref_bytes(first));
                    bad.push(("a ref at index f", p));
                }
                for (what, mut p) in bad {
                    page::seal(&mut p).unwrap();
                    assert!(
                        !oracle_map_ok(&p, fu, level, index),
                        "{ctx}, {what}: oracle"
                    );
                    expect_any_corrupt(
                        map::check_map_page(&p, &geom, level, index),
                        &format!("{ctx}: {what}"),
                    );
                }
                expect_any_corrupt(
                    map::check_map_page(&pg[..ps - 1], &geom, level, index),
                    &format!("{ctx}: cut"),
                );
                expect_invalid(
                    map::check_map_page(&pg, &geom, 128, 0),
                    &format!("{ctx}: level 128"),
                );
            }
        }
    }
    // A test fanout's page is no full-fanout page, and the reverse.
    let mut p3 = vec![0u8; 4096];
    let g3 = MapGeometry::with_fanout(4096, 3).unwrap();
    map::init_map_page(&mut p3, &g3, 0, 0, 1).unwrap();
    map::set_map_ref(&mut p3, &MapGeometry::new(4096).unwrap(), 200, first).unwrap();
    expect_any_corrupt(
        map::check_map_page(&p3, &g3, 0, 0),
        "a full-fanout ref on a test-fanout page",
    );

    // Work 4's golden vectors, at 4096 bytes and f = 254.
    let g = MapGeometry::new(4096).unwrap();
    let mut leaf = vec![0u8; 4096];
    map::init_map_page(&mut leaf, &g, 0, 2, 9).unwrap();
    map::set_map_ref(&mut leaf, &g, 0, first).unwrap();
    map::set_map_ref(&mut leaf, &g, 253, last).unwrap();
    assert_eq!(
        page::seal(&mut leaf).unwrap(),
        0x5885_22FF,
        "golden MapLeaf"
    );
    let mut inner = vec![0u8; 4096];
    map::init_map_page(&mut inner, &g, 1, 0, 9).unwrap();
    assert_eq!(page::read_header(&inner).unwrap().id, 0x0100_0000_0000_0000);
    map::set_map_ref(&mut inner, &g, 0, first).unwrap();
    assert_eq!(
        page::seal(&mut inner).unwrap(),
        0xB60D_78CB,
        "golden MapInner"
    );
}

// ---------------------------------------------------------------------------
// Fuzz targets (PLAN-v3 §6.2: "the page decoder, page-map decoder") and
// their proptest drivers. None may panic; each returns `Err` with the
// property it found broken.
// ---------------------------------------------------------------------------

/// The page-header decoder: `read_header` on `data` cut or zero-padded to
/// 4096 bytes agrees with the raw-byte oracle, and a header it accepts
/// writes back to the same bytes 4..24 (canonical).
fn fuzz_header(data: &[u8]) -> Result<(), String> {
    let page = fit(data, 4096);
    let got = page::read_header(&page);
    match (&got, oracle_header(&page)) {
        (Ok(h), Some((crc, kb, id, epoch))) => {
            if (h.crc, h.kind as u8, h.id, h.epoch) != (crc, kb, id, epoch) {
                return Err(format!(
                    "read_header gave {h:?}, the bytes say {:?}",
                    (crc, kb, id, epoch)
                ));
            }
            let mut z = vec![0u8; 4096];
            page::write_header(&mut z, h.kind, h.id, h.epoch).map_err(|e| e.to_string())?;
            if z[4..24] != page[4..24] {
                return Err("a decoded header does not write back to its bytes".into());
            }
            Ok(())
        }
        (Err(StoreError::Corrupt(_)), None) => Ok(()),
        (got, want) => Err(format!("read_header gave {got:?}, the oracle {want:?}")),
    }
}

/// I-INTEGRITY's check: `verify` of the bytes before `data`'s last 24,
/// with the reference (`slot`, `epoch`, `crc`) and the expected id taken
/// from those last 24 bytes (little-endian; zero-padded when `data` is
/// shorter). It returns `Ok` exactly when the length is an allowed size,
/// the four comparisons hold and the header decodes, by the oracles.
fn fuzz_verify(data: &[u8]) -> Result<(), String> {
    let (page, tail) = data.split_at(data.len().saturating_sub(24));
    let tail = fit(tail, 24);
    let r = Ref {
        slot: le_u64(&tail, 0),
        epoch: le_u32(&tail, 8),
        crc: le_u32(&tail, 12),
    };
    let id = le_u64(&tail, 16);
    let want_ok = SIZES.contains(&page.len())
        && four_checks(page, &r, id) == [true; 4]
        && oracle_header(page).is_some();
    match page::verify(page, &r, id) {
        Ok(h) if want_ok => {
            let want = oracle_header(page).ok_or("no oracle header")?;
            if (h.crc, h.kind as u8, h.id, h.epoch) == want {
                Ok(())
            } else {
                Err(format!("verify gave {h:?}, the bytes say {want:?}"))
            }
        }
        Ok(h) => Err(format!("verify accepted a page the oracle refuses: {h:?}")),
        Err(StoreError::Corrupt(m)) if want_ok => Err(format!("verify refused a good page: {m}")),
        Err(StoreError::Corrupt(_)) => Ok(()),
        Err(e) => Err(format!("verify gave a non-Corrupt error: {e:?}")),
    }
}

/// The page-map decoder: on `data` cut or zero-padded to 4096 bytes, at
/// `f` = 254 and at a test fanout of 3, `map_ref` reads every index as the
/// raw bytes say, and `check_map_page` agrees with the oracle at the
/// position the header names and at two fixed ones.
fn fuzz_map(data: &[u8]) -> Result<(), String> {
    let page = fit(data, 4096);
    for f in [254u64, 3] {
        let geom = MapGeometry::with_fanout(4096, f).map_err(|e| e.to_string())?;
        for i in 0..f {
            let at = 24 + 16 * i as usize;
            let want = Ref {
                slot: le_u64(&page, at),
                epoch: le_u32(&page, at + 8),
                crc: le_u32(&page, at + 12),
            };
            match map::map_ref(&page, &geom, i) {
                Ok(r) if r == want => {}
                other => {
                    return Err(format!(
                        "map_ref {i} at f {f}: {other:?}, bytes say {want:?}"
                    ));
                }
            }
        }
        let (_, level, index) = map::position_of(le_u64(&page, 8));
        for (l, ix) in [(level, index), (0, 0), (1, 0)] {
            let want = oracle_map_ok(&page, f as usize, l, ix);
            match (map::check_map_page(&page, &geom, l, ix), want) {
                (Ok(()), true) | (Err(StoreError::Corrupt(_)), false) => {}
                (got, want) => {
                    return Err(format!(
                        "check_map_page ({l}, {ix:#x}) at f {f}: {got:?}, oracle ok = {want}"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// The slotted-body decoder: on `data` cut or zero-padded to 4096 bytes,
/// `header` agrees with the raw-byte oracle, and `slot`, `leaf_cell` and
/// `inner_cell` for every slot `header` admits, `free_bytes`,
/// `hole_bytes`, `is_safe`, `leaf_find`, `inner_route` and `compact` on a
/// copy each return `Ok` or `Corrupt`. A compaction that returns `Ok`
/// leaves a page `header` accepts (card A-4a, A-2-F1).
fn fuzz_slotted(data: &[u8]) -> Result<(), String> {
    let page = fit(data, 4096);
    fn ok_or_corrupt<T: std::fmt::Debug>(
        what: &str,
        r: Result<T, StoreError>,
    ) -> Result<(), String> {
        match r {
            Ok(_) | Err(StoreError::Corrupt(_)) => Ok(()),
            Err(e) => Err(format!("{what}: a non-Corrupt error {e:?}")),
        }
    }
    let h = page::header(&page);
    match (&h, oracle_slotted(&page)) {
        (Ok(h), Some((kb, nslots, fs, fe))) => {
            let kind = if kb == 3 {
                PageKind::Leaf
            } else {
                PageKind::Inner
            };
            if (h.kind, h.nslots, h.free_start, h.free_end) != (kind, nslots, fs, fe) {
                return Err(format!(
                    "header gave {h:?}, the bytes say {:?}",
                    (kb, nslots, fs, fe)
                ));
            }
            if page::free_bytes(&page).map_err(|e| e.to_string())? != fe - fs {
                return Err("free_bytes is not free_end - free_start".into());
            }
            for i in 0..h.nslots {
                ok_or_corrupt("slot", page::slot(&page, i))?;
                ok_or_corrupt("leaf_cell", page::leaf_cell(&page, i))?;
                ok_or_corrupt("inner_cell", page::inner_cell(&page, i))?;
            }
            if !matches!(page::slot(&page, h.nslots), Err(StoreError::Corrupt(_))) {
                return Err("the slot past nslots is not Corrupt".into());
            }
        }
        (Err(StoreError::Corrupt(_)), None) => {}
        (got, want) => return Err(format!("header gave {got:?}, the oracle {want:?}")),
    }
    ok_or_corrupt("free_bytes", page::free_bytes(&page))?;
    ok_or_corrupt("hole_bytes", page::hole_bytes(&page))?;
    ok_or_corrupt("is_safe", page::is_safe(&page))?;
    ok_or_corrupt("leaf_find", page::leaf_find(&page, &page[100..120]))?;
    ok_or_corrupt("inner_route", page::inner_route(&page, &page[200..230]))?;
    let mut copy = page.clone();
    let compacted = page::compact(&mut copy);
    let compact_ok = compacted.is_ok();
    ok_or_corrupt("compact", compacted)?;
    if compact_ok {
        // Card A-4a (A-2-F1): `compact` returning `Ok` implies `header` is
        // `Ok` on the copy.
        page::header(&copy)
            .map_err(|e| format!("compact returned Ok but header refuses the copy: {e:?}"))?;
    }
    Ok(())
}

/// Every target on one page; `tail` is the 24 reference bytes `fuzz_verify`
/// reads after it.
fn run_all(page: &[u8], tail: &[u8]) -> Result<(), String> {
    fuzz_header(page)?;
    fuzz_map(page)?;
    fuzz_slotted(page)?;
    let mut with_ref = page.to_vec();
    with_ref.extend_from_slice(tail);
    fuzz_verify(&with_ref)
}

/// The 24 bytes `fuzz_verify` reads as a reference and an expected id.
fn ref_tail(r: Ref, id: u64) -> Vec<u8> {
    let mut v = ref_bytes(r);
    v.extend_from_slice(&id.to_le_bytes());
    v
}

/// The mutation corpus, built in code: a leaf and an inner page with cells,
/// a MapLeaf and a MapInner with refs, each with a header `id` and
/// `epoch`, sealed; with the reference and id that read it.
fn corpus(which: usize) -> Result<(Vec<u8>, Ref, u64), StoreError> {
    let mut p = vec![0u8; 4096];
    let (id, epoch) = match which {
        0 => {
            page::init(&mut p, PageKind::Leaf)?;
            for i in 0..6u32 {
                let k = ckey(2 * i, mixed(i, 4, 120));
                let v = vec![i as u8; mixed(i + 1, 0, 300)];
                let pos = page::leaf_find(&p, &k)?.unwrap_or_else(|at| at);
                if !page::leaf_insert(&mut p, pos, &k, &v)? {
                    return Err(StoreError::Invalid("corpus leaf overflow".into()));
                }
            }
            page::write_header(&mut p, Kind::Leaf, 42, 5)?;
            (42, 5)
        }
        1 => {
            page::init(&mut p, PageKind::Inner)?;
            for i in 0..5u32 {
                let s = ckey(2 * i, mixed(i, 4, 90));
                if !page::inner_insert(&mut p, i as usize, PageId(u64::from(i) + 50), &s)? {
                    return Err(StoreError::Invalid("corpus inner overflow".into()));
                }
            }
            page::set_right_child(&mut p, PageId(99))?;
            page::write_header(&mut p, Kind::Inner, 43, 6)?;
            (43, 6)
        }
        _ => {
            let level = if which == 2 { 0 } else { 1 };
            let g = MapGeometry::new(4096)?;
            map::init_map_page(&mut p, &g, level, 2, 7)?;
            for i in [0u64, 1, 100, 253] {
                let r = Ref {
                    slot: 1000 + i,
                    epoch: 7,
                    crc: 0xA5A5_0000 | i as u32,
                };
                map::set_map_ref(&mut p, &g, i, r)?;
            }
            (map::position_id(Radix::Map, level, 2)?, 7)
        }
    };
    let crc = page::seal(&mut p)?;
    Ok((
        p,
        Ref {
            slot: 3,
            epoch,
            crc,
        },
        id,
    ))
}

/// The drivers' configuration: 256 cases, and no regression file written
/// into the source tree on a failure (the case is in the failure message).
fn fuzz_config() -> ProptestConfig {
    ProptestConfig {
        cases: 256,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

proptest! {
    #![proptest_config(fuzz_config())]

    /// Driver 1: a random 4096-byte page (shape 0), or a valid empty leaf
    /// (1) or inner page (2) whose first 64 bytes are random, each with a
    /// random 24-byte reference tail, into all four targets.
    #[test]
    fn page_fuzz_bytes(
        shape in 0u8..3,
        random in proptest::collection::vec(any::<u8>(), 4096),
        prefix in proptest::collection::vec(any::<u8>(), 64),
        tail in proptest::collection::vec(any::<u8>(), 24),
    ) {
        let pg = match shape {
            0 => random,
            s => {
                let mut p = vec![0u8; 4096];
                let kind = if s == 1 { PageKind::Leaf } else { PageKind::Inner };
                page::init(&mut p, kind).unwrap();
                p[..64].copy_from_slice(&prefix);
                p
            }
        };
        if let Err(m) = run_all(&pg, &tail) {
            prop_assert!(false, "{}", m);
        }
    }

    /// Driver 2: the corpus's valid pages, mutated by 1–8 random byte
    /// overwrites and re-sealed in about half the cases, so that `verify`
    /// reaches the structural checks, read through the page's reference.
    #[test]
    fn page_fuzz_mutated(
        which in 0usize..4,
        edits in proptest::collection::vec((0usize..4096, any::<u8>()), 1..=8),
        reseal in any::<bool>(),
    ) {
        let (mut p, mut r, id) = corpus(which).unwrap();
        for (at, b) in edits {
            p[at] = b;
        }
        if reseal {
            r.crc = page::seal(&mut p).unwrap();
        }
        if let Err(m) = run_all(&p, &ref_tail(r, id)) {
            prop_assert!(false, "{}", m);
        }
    }
}
