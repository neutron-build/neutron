//! B1 to B3: bytes that no encoder wrote are XX001, whatever they are, and what does decode is
//! encoded again to the same bytes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_codec::{
    CodecError, Decimal, Dimension, Jsonb, KeyColumn, KeyReader, Numeric, Scalar, TableDef, Type,
    Value, encode_array, toast_pointers,
};
use support::{Dice, chain, encode_row, hex, row_bytes, show_row, ty, types, unhex};

/// Damage, or the value and its bytes again.
fn value(ty: Type, bytes: &[u8]) -> bool {
    match Value::decode(ty, bytes) {
        Ok(value) => {
            let mut again = Vec::new();
            value.encode(ty, &mut again).unwrap();
            assert_eq!(again, bytes, "{ty:?}");
            true
        }
        Err(error) => {
            assert_eq!(error.sqlstate(), "XX001", "{ty:?} {}", hex(bytes));
            false
        }
    }
}

fn key(column: &KeyColumn, bytes: &[u8]) -> bool {
    let (mut reader, mut out) = (KeyReader::new(bytes), vec![7]);
    match reader.column(column, &mut out) {
        Ok(some) => {
            assert_eq!(out[0], 7);
            let value = some.then(|| Value::decode(column.ty, &out[1..]).unwrap());
            let mut again = Vec::new();
            column.encode(value.as_ref(), &mut again).unwrap();
            assert_eq!(
                again,
                bytes[..bytes.len() - reader.rest().len()],
                "{column:?}"
            );
            true
        }
        Err(error) => {
            assert_eq!(error.sqlstate(), "XX001", "{column:?} {}", hex(bytes));
            assert_eq!(out, [7], "B3");
            false
        }
    }
}

fn definition(bytes: &[u8]) -> bool {
    match TableDef::decode(bytes) {
        Ok(def) => {
            assert_eq!(def.encode().unwrap(), bytes);
            true
        }
        Err(error) => {
            assert_eq!(error.sqlstate(), "XX001", "{}", hex(bytes));
            false
        }
    }
}

/// The same bytes shorter by any number, with one more, and with each byte another; and what
/// becomes of them by chance.
fn near(bytes: &[u8], dice: &mut Dice, mut judge: impl FnMut(&[u8])) {
    for len in 0..bytes.len() {
        judge(&bytes[..len]);
    }
    judge(&[bytes, &[0]].concat());
    let mut other = bytes.to_vec();
    for at in 0..bytes.len() {
        for byte in [0, 1, bytes[at] ^ 0x80, bytes[at].wrapping_add(1), 0xFF] {
            other[at] = byte;
            judge(&other);
        }
        other[at] = bytes[at];
    }
    for _ in 0..20 {
        let mut other = bytes.to_vec();
        for _ in 0..3 {
            let at = usize::try_from(dice.below(other.len() as u64 + 1)).unwrap();
            let byte = u8::try_from(dice.below(256)).unwrap();
            if dice.below(2) == 0 {
                other.insert(at, byte);
            } else {
                other.truncate(at);
                other.extend_from_slice(&bytes[at.min(bytes.len())..]);
                other.extend(vec![byte; usize::try_from(dice.below(5)).unwrap()]);
            }
        }
        judge(&other);
    }
}

#[test]
fn damaged_bytes_are_an_error_and_nothing_else() {
    let mut dice = Dice(5);
    let mut read = [0; 4];
    let mut count = |n: usize, was_read: bool| read[n] += usize::from(was_read);
    for ty in types() {
        for descending in [false, true] {
            for _ in 0..8 {
                let bytes = row_bytes(ty, &dice.value(ty));
                near(&bytes, &mut dice, |bytes| count(0, value(ty, bytes)));
                let column = KeyColumn {
                    ty,
                    descending,
                    nulls_first: descending,
                };
                let mut bytes_of_key = Vec::new();
                let whole = Value::decode(ty, &bytes).unwrap();
                column.encode(Some(&whole), &mut bytes_of_key).unwrap();
                near(&bytes_of_key, &mut dice, |bytes| {
                    count(1, key(&column, bytes))
                });
            }
        }
    }
    for _ in 0..60 {
        let defs = chain(&dice.ddl());
        let last = defs.last().unwrap();
        near(&last.encode().unwrap(), &mut dice, |bytes| {
            count(2, definition(bytes))
        });
        let row = encode_row(&defs[0], &dice.row(&defs[0], false)).unwrap();
        near(&row, &mut dice, |bytes| {
            count(3, show_row(last, bytes) != "XX001");
            if let Err(error) = toast_pointers(bytes) {
                assert_eq!(error.sqlstate(), "XX001");
                assert_eq!(show_row(last, bytes), "XX001");
            }
        });
    }
    // Among them were some that are another value.
    assert!(read.iter().all(|read| *read > 100), "{read:?}");
}

#[test]
fn bytes_of_nothing_in_particular_are_an_error() {
    let mut dice = Dice(6);
    for _ in 0..2500 {
        let len = dice.below(40);
        let small = dice.below(2) == 0;
        let bytes: Vec<u8> = (0..len)
            .map(|_| u8::try_from(dice.below(if small { 8 } else { 256 })).unwrap())
            .collect();
        for ty in types() {
            value(ty, &bytes);
            key(&KeyColumn::ascending(ty), &bytes);
        }
        definition(&[&[0x54, 1, 0, 0, 0], &bytes[..]].concat());
    }
}

/// One of each kind of damage that a decoder looks for: without the look it would be read.
#[test]
fn each_damage_is_found() {
    let zeros = |count: usize| "00".repeat(count);
    let values = [
        ("bool", "02".to_owned()),
        ("bool", "0100".to_owned()),
        ("text", "ff".to_owned()),
        ("time", "ffffffffffffffff".to_owned()),
        ("time", format!("{:016x}", 86_400_000_001_u64)),
        ("numeric", "04".to_owned()),
        ("numeric", "0000".to_owned()),
        // A sign that is none, a digit above 9, a scale below 0, one too large, and 131,073 digits
        // before the point.
        ("numeric", "03020000000000000000".to_owned()),
        ("numeric", "0300000000000000000 10a".replace(' ', "")),
        ("numeric", "0300ffffffff0000000101".to_owned()),
        ("numeric", "0300000040000000000101".to_owned()),
        (
            "numeric",
            format!("0300000000000002000101{}", zeros(131_072)),
        ),
        // A dimension of no length, one that ends above the last index, seven dimensions, more
        // elements than they have, none in one dimension; a NULL behind the last.
        ("int4[]", "0100000000000000010000000000".to_owned()),
        ("int4[]", "01000000027fffffff0000000203".to_owned()),
        (
            "int4[]",
            format!("07{}0000000101", "0000000100000001".repeat(7)),
        ),
        ("int4[]", "0100000001000000010000000203".to_owned()),
        ("int4[]", "0000000000 00".replace(' ', "")),
        ("int4[]", "0100000001000000010000000103".to_owned()),
        // An element of another length, and one that is none.
        (
            "int4[]",
            "0100000001000000010000000100000000020000".to_owned(),
        ),
        (
            "bool[]",
            "01000000010000000100000001000000000102".to_owned(),
        ),
        ("jsonb", "07".to_owned()),
        ("jsonb", "0000".to_owned()),
        ("jsonb", "0400000001ff".to_owned()),
        ("jsonb", "060000000100000001ff00".to_owned()),
        ("jsonb", "05ffffffff00".to_owned()),
    ];
    for (name, bytes) in values {
        assert!(!value(ty(name), &unhex(&bytes)), "{name} {bytes}");
    }
    assert!(value(ty("numeric"), &unhex("030000003fff0000000101")));
    assert!(value(
        ty("time"),
        &unhex(&format!("{:016x}", 86_400_000_000_u64))
    ));
    assert!(value(ty("int4[]"), &unhex("0100000001000000010000000101")));

    let keys = [
        // The marker of a NULL that stands first, and one that is none.
        ("int4", "00"),
        ("int4", "03"),
        ("bool", "0102"),
        // -0, a NaN with other bits, and one below 0.
        ("float4", "017fffffff"),
        ("float4", "01ffc00001"),
        ("float4", "01003fffff"),
        ("float8", "017fffffffffffffff"),
        ("float8", "01fff8000000000001"),
        ("text", "01ff0001"),
        ("text", "01610002"),
        ("time", "017fffffffffffffff"),
        ("time", "01800000141dd76001"),
        ("numeric", "0107"),
        // No digits, a first or a last one of 0, a pair above 100.
        ("numeric", "01048000000000"),
        ("numeric", "0104800000010200"),
        ("numeric", "0104800000010b0100"),
        ("numeric", "0104800000016500"),
        // More digits before the point, and behind it, than there may be.
        ("numeric", "0104800200010b00"),
        ("numeric", "01047fffc0010b00"),
        ("interval", "01ffffffffffffffffffffffffffffffff"),
        ("int4[]", "0103"),
        ("int4[]", "01010000000000018000000280000001"),
        ("int4[]", "010007"),
        // An empty array that is said to be a scalar, a scalar that is said to be a container, keys
        // of an object out of their order, one twice, and NaN.
        ("jsonb", "01020500000000"),
        ("jsonb", "010301"),
        ("jsonb", "01030600000002620001016100 0101"),
        ("jsonb", "0103060000000261000101610001 01"),
        ("jsonb", "01020306"),
        ("jsonb", "010207"),
        ("jsonb", "01020402"),
    ];
    for (name, bytes) in keys {
        let bytes = unhex(&bytes.replace(' ', ""));
        assert!(
            !key(&KeyColumn::ascending(ty(name)), &bytes),
            "{name} {}",
            hex(&bytes)
        );
    }
    assert!(key(
        &KeyColumn::ascending(ty("numeric")),
        &unhex("0104800200000b00")
    ));
    assert!(key(
        &KeyColumn::ascending(ty("jsonb")),
        &unhex("010306000000026100010162000101")
    ));

    // `a int4 NOT NULL, b text`, the primary key a, version 2: a is NOT NULL since 1.
    let good =
        "5401 00000002 00 0002 0001 00000001 61 03 11 00000001 0002 00000001 62 0801 00 0001 0001";
    assert!(definition(&unhex(&good.replace(' ', ""))));
    for (from, to) in [
        ("5401", "5402"),
        ("00000002 00", "00000000 00"),
        // A table that says it has no primary key, and whose first column has the number 3.
        ("00000002 00 0002", "00000002 01 0002"),
        ("0001 00000001 61", "0003 00000001 61"),
        ("61 03", "ff 03"),
        ("61 03", "61 12"),
        ("61 03", "61 1111 03"),
        ("0801", "0802"),
        // NOT NULL since 0, since a version to come, since this one, which is not written; a column
        // that may be NULL with such a word; a flag that is none.
        ("11 00000001", "11 00000000"),
        ("11 00000001", "11 00000003"),
        ("11 00000001", "11 00000002"),
        ("0801 00", "0801 10 00000001"),
        ("0801 00", "0801 08"),
        // A dropped column that is NOT NULL, or has a default; a default that is none.
        ("0801 00", "0801 03"),
        ("0801 00", "0801 06 00000001 61"),
        ("0801 00", "0801 04 00000001 ff"),
        // A primary key of no column, of one that is not there, that may be NULL, and one twice.
        ("0001 0001", "0001 0000"),
        ("0001 0001", "0001 0003"),
        ("0001 0001", "0001 0002"),
        ("0001 0001", "0002 0001 0001"),
        ("0001 0001", "0001 0001 00"),
    ] {
        let (before, last) = good.rsplit_once(from).unwrap();
        let bad = format!("{before}{to}{last}").replace(' ', "");
        assert!(!definition(&unhex(&bad)), "{from} -> {to}");
    }

    let table = chain("create a:int4! b:text").remove(0);
    let good = "5201 00000001 0002 00 00 00000004 00000007 00 00000001 61";
    let same = |row: &str| show_row(&table, &unhex(&row.replace(' ', "")));
    assert_eq!(same(good), "=00000007 =61");
    for (from, to) in [
        ("5201", "5101"),
        ("5201", "5202"),
        ("00000001 0002", "00000002 0002"),
        ("00000001 0002", "00000000 0002"),
        ("0002 00", "0003 00"),
        ("0002 00", "0002 04"),
        ("00 00000004", "02 00000004"),
        ("00000001 61", "00000001 ff"),
        ("00000001 61", "00000001 61 00"),
        ("00000001 61", "00000002 61"),
        ("00 00 00000004 00000007", "01"),
    ] {
        assert_eq!(same(&good.replace(from, to)), "XX001", "{from} -> {to}");
    }
}

/// 1,601 columns in a definition and in a row.
#[test]
fn more_columns_than_a_table_has_are_damage() {
    let of = |count: u16| {
        let mut def = unhex("54010000000101");
        def.extend(count.to_be_bytes());
        for number in 1..=count {
            def.extend(number.to_be_bytes());
            def.extend(unhex("00000000"));
            def.extend([0x01, 0x02]);
        }
        def.extend([0, 0]);
        let mut row = unhex("520100000001");
        row.extend(count.to_be_bytes());
        row.extend(vec![0xFF; usize::from(count) / 8]);
        row.extend([1].iter().filter(|_| count % 8 == 1));
        (def, row)
    };
    let (def, row) = of(1600);
    assert!(definition(&def));
    assert_eq!(show_row(&TableDef::decode(&def).unwrap(), &row), "");
    assert_eq!(toast_pointers(&row), Ok(vec![]));
    let (def, row) = of(1601);
    assert!(!definition(&def));
    assert!(toast_pointers(&row).is_err());
}

/// A jsonb of 1,001 nodes, one in another, is one, and its key too, on the 1 MiB of stack that a
/// browser gives; one more is none.
#[test]
fn a_jsonb_is_a_thousand_deep() {
    let deep = |containers: usize| [[5, 0, 0, 0, 1].repeat(containers), vec![0]].concat();
    let deep_key = |containers: usize| {
        let marks = [vec![1, 3], [5, 0, 0, 0, 1].repeat(containers)];
        [marks.concat(), vec![1]].concat()
    };
    let small = std::thread::Builder::new().stack_size(1 << 20);
    let run = move || {
        let column = KeyColumn::ascending(Scalar::Jsonb);
        assert!(value(column.ty, &deep(1000)));
        assert!(!value(column.ty, &deep(1001)));
        let mut out = Vec::new();
        let bytes = deep(1000);
        let whole = Value::Jsonb(Jsonb::new(&bytes).unwrap());
        column.encode(Some(&whole), &mut out).unwrap();
        assert_eq!(out, deep_key(1000));
        assert!(key(&column, &deep_key(1000)));
        assert!(!key(&column, &deep_key(1001)));
    };
    small.spawn(run).unwrap().join().unwrap();
}

/// What no caller should give is refused before a byte is written.
#[test]
fn an_encoder_refuses_what_a_type_has_not() {
    let decimal = |scale, digits| {
        Value::Numeric(Numeric::Finite(Decimal {
            negative: false,
            scale,
            digits,
        }))
    };
    let many = vec![1; 131_073];
    let int = Type::from(Scalar::Int4);
    let mut out = vec![9];
    for (ty, value) in [
        (int, Value::Int8(1)),
        (int, Value::Date(1)),
        (Type::array(Scalar::Int4), Value::Int4(1)),
        (Scalar::Time.into(), Value::Time(-1)),
        (Scalar::Time.into(), Value::Time(86_400_000_001)),
        (Scalar::Numeric.into(), decimal(16_384, &[1])),
        (Scalar::Numeric.into(), decimal(0, &[10])),
        (Scalar::Numeric.into(), decimal(0, &many)),
    ] {
        let refused = value.encode(ty, &mut out).unwrap_err();
        assert_eq!(refused.sqlstate(), "XX000");
        let refused = KeyColumn::ascending(ty)
            .encode(Some(&value), &mut out)
            .unwrap_err();
        assert_eq!(refused.sqlstate(), "XX000");
        assert_eq!(out, [9]);
    }
    let two = [Dimension { len: 2, lower: 1 }];
    let (one, bool) = (Some(Value::Int4(1)), Some(Value::Bool(true)));
    for (dimensions, elements) in [
        (&two[..], vec![one]),
        (&two[..], vec![one, None, one]),
        (&two[..], vec![one, bool]),
        (&[], vec![one]),
        (&[Dimension { len: 0, lower: 1 }], vec![]),
        (&[Dimension { len: 1, lower: 1 }; 7], vec![one]),
    ] {
        let refused = encode_array(Scalar::Int4, dimensions, elements, &mut out).unwrap_err();
        assert!(matches!(refused, CodecError::Invalid(_)));
        assert_eq!(out, [9]);
    }
}

/// A numeric as the executor has most of them: an `i64` and a scale.
#[test]
fn small_numerics_are_an_i64() {
    for (digits, scale, bytes) in [
        (150, 2, "0300000000020000000 3010500"),
        (-7, 0, "0301000000000000000 107"),
        (0, 3, "0300000000030000000 0"),
        (
            i64::MIN,
            0,
            "0301000000000000001 309020203030702000306080504070705080008",
        ),
    ] {
        let mut buffer = [0; 19];
        let decimal = Decimal::small(digits, scale, &mut buffer);
        assert_eq!(decimal.to_small(), Some(digits));
        let mut out = Vec::new();
        let value = Value::Numeric(Numeric::Finite(decimal));
        value.encode(Scalar::Numeric, &mut out).unwrap();
        assert_eq!(hex(&out), bytes.replace(' ', ""));
    }
    let above: Vec<u8> = "9223372036854775808"
        .bytes()
        .map(|digit| digit - b'0')
        .collect();
    let of = |negative| Decimal {
        negative,
        scale: 0,
        digits: &above,
    };
    assert_eq!(of(false).to_small(), None);
    assert_eq!(of(true).to_small(), Some(i64::MIN));
}
