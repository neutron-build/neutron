//! The formats against bytes that v2's codec wrote (`golden/values.tsv`, `golden/rows.tsv`): what
//! is on disk for ever. A line that no longer holds is a change of the format.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_codec::{KeyColumn, KeyReader, TableDef, Value, rowid_key, unique_id};
use support::{chain, encode_row, hex, row_bytes, show_row, ty, types, unhex};

/// The lines of a file, each in its fields.
fn lines(file: &str) -> Vec<Vec<&str>> {
    let lines = file.lines().filter(|line| !line.starts_with('#'));
    lines.map(|line| line.split('\t').collect()).collect()
}

#[test]
fn values_have_the_bytes_of_v2() {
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
fn definitions_and_rows_have_the_bytes_of_v2() {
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
            // A NULL that was planted: no encoder writes it, and v2's was made to.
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

/// docs/C-T6-rehost.md 4.2: `be32(boot) be64(n) be32(seq0) be32(ord)`; 2.1: such an id as the key
/// of a row is that of one bytea column.
#[test]
fn an_id_is_its_four_numbers_and_a_key() {
    let id = unique_id(1, 0x0203, 4, 0x0506_0708);
    assert_eq!(hex(&id), "0000000100000000000002030000000405060708");
    let (mut own, mut bytea) = (vec![9], vec![9]);
    rowid_key(&id, &mut own);
    let column = KeyColumn::ascending(ty("bytea"));
    column.encode(Some(&Value::Bytea(&id)), &mut bytea).unwrap();
    assert_eq!(own, bytea);
}
