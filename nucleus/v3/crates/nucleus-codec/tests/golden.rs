//! The formats against bytes that another program wrote, from the spec and not with this crate
//! (`golden/values.tsv`, `golden/rows.tsv`): what is on disk for ever. A line that no longer holds is a change of the format.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_codec::{KeyColumn, KeyReader, TableDef, Value, read_rowid_key, rowid_key, unique_id};
use support::{chain, encode_row, hex, row_bytes, show_row, ty, types, unhex};

/// The lines of a file, each in its fields.
fn lines(file: &str) -> Vec<Vec<&str>> {
    let lines = file.lines().filter(|line| !line.starts_with('#'));
    lines.map(|line| line.split('\t').collect()).collect()
}

#[test]
fn values_have_the_bytes_of_the_spec() {
    let lines = lines(include_str!("golden/values.tsv"));
    for line in &lines {
        let [name, text, row, key] = line[..] else {
            panic!("{line:?}")
        };
        let ty = ty(name);
        assert_eq!(hex(&row_bytes(ty, text)), row, "{name} {text}");
        let bytes = unhex(row);
        let value = Value::decode(ty, &bytes).unwrap();
        let mut again = Vec::new();
        value.encode(ty, &mut again).unwrap();
        assert_eq!(again, bytes, "{name} {text}");

        let column = KeyColumn::ascending(ty);
        let mut bytes = Vec::new();
        column.encode(Some(&value), &mut bytes).unwrap();
        assert_eq!(hex(&bytes), key, "{name} {text}");
        // And back, with another key behind it, to a value that is the same.
        bytes.extend([1, 2, 3]);
        let (mut reader, mut back) = (KeyReader::new(&bytes), Vec::new());
        assert!(reader.column(&column, &mut back).unwrap());
        assert_eq!(reader.rest(), [1, 2, 3], "{name} {text}");
        let (value, mut again) = (Value::decode(ty, &back).unwrap(), Vec::new());
        column.encode(Some(&value), &mut again).unwrap();
        assert_eq!(hex(&again), key, "{name} {text}");
    }
    let of = |one| lines.iter().filter(|line| ty(line[0]) == one).count();
    assert!(types().all(|ty| of(ty) >= 2), "a type without its lines");
}

#[test]
fn definitions_and_rows_have_the_bytes_of_the_spec() {
    let (mut damaged, mut refused, mut older) = (0, 0, 0);
    for line in lines(include_str!("golden/rows.tsv")) {
        let [ddl, at, values, bytes, row, shown] = line[..] else {
            panic!("{line:?}")
        };
        let defs = chain(ddl);
        let last = defs.last().unwrap();
        assert_eq!(hex(&last.encode().unwrap()), bytes, "{ddl}");
        assert_eq!(TableDef::decode(&unhex(bytes)).as_ref(), Ok(last), "{ddl}");

        let at: usize = at.parse().unwrap();
        match encode_row(&defs[at - 1], values) {
            Ok(own) => assert_eq!(hex(&own), row, "{ddl}, {at}, {values}"),
            // A NULL that was planted: no encoder writes it, and that program was made to.
            Err(error) => {
                assert_eq!(error.sqlstate(), "23502", "{ddl}, {at}, {values}");
                refused += 1;
            }
        }
        assert_eq!(show_row(last, &unhex(row)), shown, "{ddl}, {at}, {values}");
        damaged += usize::from(shown == "XX001");
        older += usize::from(at < defs.len() && shown != "XX001");
    }
    assert!(
        damaged > 9 && refused > 9 && older > 50,
        "{damaged} {refused} {older}"
    );
}

/// docs/C-T6-rehost.md 4.2: `be32(boot) be64(n) be32(seq0) be32(ord)`.
#[test]
fn an_id_is_its_four_numbers() {
    let id = unique_id(1, 0x0203, 4, 0x0506_0708);
    assert_eq!(hex(&id), "0000000100000000000002030000000405060708");
}

/// docs/C-T6-rehost.md 3.4: each number as 1 + how many bytes it has, and those.
#[test]
fn a_hidden_row_key_is_short_and_in_the_order_of_its_numbers() {
    let key = |(boot, txn, statement, ordinal)| {
        let mut out = vec![9];
        rowid_key(&unique_id(boot, txn, statement, ordinal), &mut out);
        assert_eq!(out.remove(0), 9);
        out
    };
    for (numbers, bytes) in [
        ((0, 0, 0, 0), "01010101"),
        ((1000, 1_000_000, 1, 500), "0303e8040f424002010301f4"),
        ((256, 1 << 32, 0, 65_536), "030100060100000000010401 0000"),
        (
            (u32::MAX, u64::MAX, u32::MAX, u32::MAX),
            "05ffffffff09ffffffffffffffff05ffffffff05ffffffff",
        ),
    ] {
        assert_eq!(hex(&key(numbers)), bytes.replace(' ', ""));
    }
    let small = [0, 1, 0xFF, 0x100, 0x01FF, 0xFFFF, 0x1_0000, u32::MAX];
    let large = [
        0,
        0xFF,
        0x100,
        u64::from(u32::MAX),
        1 << 32,
        1 << 56,
        u64::MAX,
    ];
    let mut all = Vec::new();
    for boot in small {
        for txn in large {
            for statement in [0, 1, 0x100] {
                all.extend(small.map(|ordinal| (boot, txn, statement, ordinal)));
            }
        }
    }
    all.sort_unstable();
    let keys: Vec<Vec<u8>> = all.iter().map(|numbers| key(*numbers)).collect();
    for two in keys.windows(2) {
        // O1, O3.
        assert!(two[0] < two[1] && !two[1].starts_with(&two[0]), "{two:?}");
    }
    for ((boot, txn, statement, ordinal), key) in all.iter().zip(&keys) {
        let id = unique_id(*boot, *txn, *statement, *ordinal);
        assert_eq!(read_rowid_key(key), Ok(id));
        // Before the chunks of the values outside.
        assert!((1..=5).contains(&key[0]) && key.len() <= 24);
    }
    for damaged in [
        "",
        "00010101",
        // No end, and more than that.
        "010101",
        "0101010101",
        "01010102",
        // A zero in front, and a length that no number of its kind has.
        "0200010101",
        "01020001 01",
        "060101010101010101",
        "010a010101010101010101 0101",
        "01010601010101 0101",
        "ff01010101",
    ] {
        let bytes = damaged.replace(' ', "");
        let read = read_rowid_key(&unhex(&bytes));
        assert_eq!(read.unwrap_err().sqlstate(), "XX001", "{damaged}");
    }
}
