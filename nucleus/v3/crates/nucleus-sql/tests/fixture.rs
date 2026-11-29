//! The committed fixture (card C-2a, Work 4, Work 10): PG 17.11's rows as
//! the author extracted them, read back through the double's `Catalog`.

mod support;

use nucleus_sql::{CastContext, Catalog};
use support::MemCatalog;

/// `t_fixture_pg17_rows`: the committed files are the author's, with their
/// counts; the rows the card names are present and `text(xml)` is absent;
/// and §3.4's table read back from `Catalog::cast` equals the doc's 59 rows.
#[test]
fn t_fixture_pg17_rows() {
    let sql = include_bytes!("support/pg17_catalog.sql");
    let tsv = include_bytes!("support/pg17_fixture.tsv");
    assert_eq!(
        hex(&sha256(sql)),
        "180469f12e3aa11eeaa11acaaa95f180383f171a598bf81e9bb880e35ce05bad"
    );
    assert_eq!(
        hex(&sha256(tsv)),
        "eb205dc67a9ee3fd17b678b4e028e8ec8b77ce81ae4fd68be1fa4338060f3eff"
    );
    let text = std::str::from_utf8(tsv).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 640);
    assert_eq!(lines.iter().filter(|l| l.starts_with('#')).count(), 6);
    assert_eq!(lines.iter().filter(|l| l.starts_with("type\t")).count(), 30);
    assert_eq!(lines.iter().filter(|l| l.starts_with("cast\t")).count(), 59);
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("oper\t")).count(),
        215
    );
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("func\t")).count(),
        330
    );

    let c = MemCatalog::new();
    let pg = c.namespace("pg_catalog").unwrap();
    let f = |name: &str, args: &[u32]| c.function(name, args).is_some();
    // The rows the card names are present.
    assert!(f("int4pl", &[23, 23]));
    assert!(f("int4lt", &[23, 23]));
    assert!(f("int8", &[23]));
    assert!(f("int4", &[16]));
    assert!(f("text", &[16]));
    assert!(f("count", &[2276]));
    assert!(f("array_length", &[2277, 23]));
    let concat: Vec<_> = c.operators(pg, "||", 2);
    assert!(
        concat
            .iter()
            .any(|o| o.left == Some(25) && o.right == 2776 && o.function.name == "textanycat")
    );
    assert!(
        concat
            .iter()
            .any(|o| o.left == Some(2776) && o.right == 25 && o.function.name == "anytextcat")
    );
    let eq: Vec<_> = c.operators(pg, "=", 2);
    assert!(
        eq.iter()
            .any(|o| o.left == Some(2277) && o.right == 2277 && o.function.name == "array_eq")
    );
    // The zero-argument rows and `<>`, which the first extraction lost
    // (`string_agg` over no arguments is NULL; `<>` was not among the names).
    assert!(
        c.function("now", &[])
            .is_some_and(|r| r.id.0 == 1299 && r.result == 1184)
    );
    assert!(
        c.function("count", &[])
            .is_some_and(|r| r.id.0 == 2803 && r.result == 20 && r.aggregate)
    );
    assert!(
        c.operators(pg, "<>", 2)
            .iter()
            .any(|o| o.left == Some(23) && o.right == 23 && o.function.name == "int4ne")
    );
    // A row with an argument outside §3.1 is absent.
    assert!(!f("text", &[142]));
    // The polymorphic, VARIADIC and defaulted rows are kept for the collection.
    assert!(f("max", &[2277]));
    assert!(f("max", &[3500]));
    assert!(
        c.function("jsonb_delete", &[3802, 1009])
            .is_some_and(|r| r.variadic.is_some())
    );

    // §3.4's table: source, target, context (i, a, e), and `b` for binary.
    let table: &[(&str, &str, CastContext, bool)] = &[
        ("bool", "int4", CastContext::Explicit, false),
        ("bool", "text", CastContext::Assignment, false),
        ("bool", "varchar", CastContext::Assignment, false),
        ("int2", "int4", CastContext::Implicit, false),
        ("int2", "int8", CastContext::Implicit, false),
        ("int2", "float4", CastContext::Implicit, false),
        ("int2", "float8", CastContext::Implicit, false),
        ("int2", "numeric", CastContext::Implicit, false),
        ("int4", "int2", CastContext::Assignment, false),
        ("int4", "int8", CastContext::Implicit, false),
        ("int4", "float4", CastContext::Implicit, false),
        ("int4", "float8", CastContext::Implicit, false),
        ("int4", "numeric", CastContext::Implicit, false),
        ("int4", "bool", CastContext::Explicit, false),
        ("int8", "int2", CastContext::Assignment, false),
        ("int8", "int4", CastContext::Assignment, false),
        ("int8", "float4", CastContext::Implicit, false),
        ("int8", "float8", CastContext::Implicit, false),
        ("int8", "numeric", CastContext::Implicit, false),
        ("float4", "int2", CastContext::Assignment, false),
        ("float4", "int4", CastContext::Assignment, false),
        ("float4", "int8", CastContext::Assignment, false),
        ("float4", "float8", CastContext::Implicit, false),
        ("float4", "numeric", CastContext::Assignment, false),
        ("float8", "int2", CastContext::Assignment, false),
        ("float8", "int4", CastContext::Assignment, false),
        ("float8", "int8", CastContext::Assignment, false),
        ("float8", "float4", CastContext::Assignment, false),
        ("float8", "numeric", CastContext::Assignment, false),
        ("numeric", "int2", CastContext::Assignment, false),
        ("numeric", "int4", CastContext::Assignment, false),
        ("numeric", "int8", CastContext::Assignment, false),
        ("numeric", "float4", CastContext::Implicit, false),
        ("numeric", "float8", CastContext::Implicit, false),
        ("numeric", "numeric", CastContext::Implicit, false),
        ("text", "varchar", CastContext::Implicit, true),
        ("varchar", "text", CastContext::Implicit, true),
        ("varchar", "varchar", CastContext::Implicit, false),
        ("date", "timestamp", CastContext::Implicit, false),
        ("date", "timestamptz", CastContext::Implicit, false),
        ("time", "interval", CastContext::Implicit, false),
        ("time", "time", CastContext::Implicit, false),
        ("timestamp", "date", CastContext::Assignment, false),
        ("timestamp", "time", CastContext::Assignment, false),
        ("timestamp", "timestamptz", CastContext::Implicit, false),
        ("timestamp", "timestamp", CastContext::Implicit, false),
        ("timestamptz", "date", CastContext::Assignment, false),
        ("timestamptz", "time", CastContext::Assignment, false),
        ("timestamptz", "timestamp", CastContext::Assignment, false),
        ("timestamptz", "timestamptz", CastContext::Implicit, false),
        ("interval", "time", CastContext::Assignment, false),
        ("interval", "interval", CastContext::Implicit, false),
        ("jsonb", "bool", CastContext::Explicit, false),
        ("jsonb", "int2", CastContext::Explicit, false),
        ("jsonb", "int4", CastContext::Explicit, false),
        ("jsonb", "int8", CastContext::Explicit, false),
        ("jsonb", "float4", CastContext::Explicit, false),
        ("jsonb", "float8", CastContext::Explicit, false),
        ("jsonb", "numeric", CastContext::Explicit, false),
    ];
    assert_eq!(table.len(), 59);
    let oid = |name: &str| {
        c.type_named(pg, name)
            .map(|t| t.oid)
            .unwrap_or_else(|| panic!("type {name}"))
    };
    let mut found: Vec<((u32, u32), CastContext, bool)> = c
        .all_casts()
        .into_iter()
        .map(|(pair, row)| (pair, row.context, row.binary))
        .collect();
    found.sort_by_key(|(pair, _, _)| *pair);
    let mut wanted: Vec<((u32, u32), CastContext, bool)> = table
        .iter()
        .map(|(s, t, ctx, b)| ((oid(s), oid(t)), *ctx, *b))
        .collect();
    wanted.sort_by_key(|(pair, _, _)| *pair);
    assert_eq!(found, wanted);
    // The same-type rows carry the length-coercion functions of §3.4.
    let varchar = oid("varchar");
    let row = c.cast(varchar, varchar).unwrap();
    assert_eq!(row.function.map(|f| f.name).as_deref(), Some("varchar"));
    let numeric = oid("numeric");
    assert_eq!(
        c.cast(numeric, numeric)
            .unwrap()
            .function
            .map(|f| f.name)
            .as_deref(),
        Some("numeric")
    );
}

/// A small SHA-256 for the fixture's digests (FIPS 180-4), so the test needs
/// no dependency beyond the card's two.
fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = data.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    for block in padded.chunks(64) {
        let mut w = [0u32; 64];
        for (i, word) in block.chunks(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh) =
            (h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }
    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
