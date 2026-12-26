//! B1 to B3: bytes that no encoder wrote are XX001, whatever they are, and what does decode is
//! encoded again to the same bytes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use nucleus_codec::{
    CodecError, Decimal, Dimension, Jsonb, KeyColumn, KeyReader, Numeric, Scalar, TableDef, Type,
    Value, encode_array,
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
            if let Err(error) = last.toast_pointers(bytes) {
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
        definition(&[&[0x54, 2, 1, 0, 0, 0], &bytes[..]].concat());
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
        ("bpchar", "ff".to_owned()),
        ("numeric", String::new()),
        ("numeric", "83".to_owned()),
        ("numeric", "8000".to_owned()),
        // A pair above 99, a first one of 0, a zero below 0, a scale that has a shorter form, one
        // too large, and 131,073 digits before the point.
        ("numeric", "0064".to_owned()),
        ("numeric", "000001".to_owned()),
        ("numeric", "40".to_owned()),
        ("numeric", "3f003e01".to_owned()),
        ("numeric", "3f400001".to_owned()),
        ("numeric", format!("0001{}", zeros(65_536))),
        // A dimension of no length, one that ends above the last index, seven dimensions, more
        // elements than they have, a bit that says nothing; a NULL behind the last.
        ("int4[]", "0100000000".to_owned()),
        ("int4[]", format!("11000000027fffffff{}", zeros(8))),
        ("int4[]", format!("07{}{}", "00000001".repeat(7), zeros(4))),
        ("int4[]", format!("0100000001{}", zeros(8))),
        ("int4[]", format!("2100000001{}", zeros(4))),
        ("int4[]", "090000000103".to_owned()),
        // A null map without a NULL, lower bounds that are 1, and both without an element.
        ("int4[]", format!("090000000100{}", zeros(4))),
        ("int4[]", format!("110000000100000001{}", zeros(4))),
        ("int4[]", "08".to_owned()),
        ("int4[]", "10".to_owned()),
        // An element that is none, one whose length has a shorter form, and one outside.
        ("bool[]", "010000000102".to_owned()),
        ("text[]", "0100000001fd000161".to_owned()),
        ("text[]", "0100000001ff".to_owned()),
        ("jsonb", String::new()),
        ("jsonb", "0000".to_owned()),
        ("jsonb", "0200".to_owned()),
        ("jsonb", "0107".to_owned()),
        ("jsonb", "010000".to_owned()),
        ("jsonb", "010401ff".to_owned()),
        ("jsonb", "01060101ff00".to_owned()),
        ("jsonb", "0105feffffffff00".to_owned()),
        ("jsonb", "0104fd000161".to_owned()),
        ("jsonb", "0104fe0000000161".to_owned()),
        ("jsonb", "0105ff".to_owned()),
        // NaN; keys out of their order, a longer one first, and one twice.
        ("jsonb", "01030180".to_owned()),
        ("jsonb", "010602016200016100".to_owned()),
        ("jsonb", "01060202616100016200".to_owned()),
        ("jsonb", "010602016100016100".to_owned()),
    ];
    for (name, bytes) in values {
        assert!(!value(ty(name), &unhex(&bytes)), "{name} {bytes}");
    }
    for (name, bytes) in [
        ("numeric", "3f3fff01".to_owned()),
        ("numeric", "3f003f01".to_owned()),
        ("numeric", format!("000a{}", zeros(65_535))),
        ("time", format!("{:016x}", 86_400_000_000_u64)),
        ("int4[]", "00".to_owned()),
        ("int4[]", "090000000101".to_owned()),
        ("int4[]", format!("110000000100000002{}", zeros(4))),
        ("jsonb", "010602016100016200".to_owned()),
        ("jsonb", "01060201620002616100".to_owned()),
    ] {
        assert!(value(ty(name), &unhex(&bytes)), "{name} {bytes}");
    }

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
        ("bpchar", "0161200001"),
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
    let good = "540201 00000002 00 0002 \
        0001 00000001 61 00000017 ffffffff 00000000 11 00000001 \
        0002 00000001 62 00000019 ffffffff 00000064 00 0001 0001";
    let packed = |text: &str| unhex(&text.replace(' ', ""));
    assert!(definition(&packed(good)));
    for (from, to) in [
        ("540201", "530201"),
        ("540201", "540101"),
        ("540201", "540202"),
        ("00000002 00", "00000000 00"),
        // A table that says it has no primary key, and whose first column has the number 3.
        ("00000002 00 0002", "00000002 01 0002"),
        ("0001 00000001 61", "0003 00000001 61"),
        ("61 00000017", "ff 00000017"),
        // A type that is none, a modifier and a collation that it has not.
        ("00000017", "00000072"),
        ("00000017 ffffffff", "00000017 00000008"),
        ("ffffffff 00000000", "ffffffff 00000064"),
        ("00000019 ffffffff", "00000019 00000008"),
        ("00000064 00", "00000000 00"),
        ("00000064 00", "00000065 00"),
        // NOT NULL since 0, since a version to come, since this one, which is not written; a column
        // that may be NULL with such a word; a flag that is none.
        ("11 00000001", "11 00000000"),
        ("11 00000001", "11 00000003"),
        ("11 00000001", "11 00000002"),
        ("00000064 00", "00000064 10 00000001"),
        ("00000064 00", "00000064 08"),
        // A dropped column that is NOT NULL, or has a default; a default that is none.
        ("00000064 00", "00000064 03"),
        ("00000064 00", "00000064 06 00000001 61"),
        ("00000064 00", "00000064 04 00000001 ff"),
        // A primary key of no column, of one that is not there, that may be NULL, and one twice.
        ("0001 0001", "0001 0000"),
        ("0001 0001", "0001 0003"),
        ("0001 0001", "0001 0002"),
        ("0001 0001", "0002 0001 0001"),
        ("0001 0001", "0001 0001 00"),
    ] {
        let (before, last) = good.rsplit_once(from).unwrap();
        assert!(
            !definition(&packed(&format!("{before}{to}{last}"))),
            "{from} -> {to}"
        );
    }

    let table = chain("create a:int4! b:text").remove(0);
    let good = "01 01 02 00 00000007 01 61";
    let same = |row: &str| show_row(&table, &packed(row));
    assert_eq!(same(good), "=00000007 =61");
    let id = "00".repeat(20);
    let outside = format!("ff 01 {id} 00000001");
    assert_eq!(
        same(&good.replace("01 61", &outside)),
        format!("=00000007 @{id}/1")
    );
    for (from, to) in [
        ("01 01 02", "02 01 02"),
        ("01 01 02", "01 02 02"),
        ("01 01 02", "01 00 02"),
        ("01 01 02", "01 ff 02"),
        ("01 01 02", "01 01 03"),
        ("01 01 02", "01 01 ff"),
        // Lengths that have a shorter form.
        ("01 01 02", "01 fd0001 02"),
        ("01 01 02", "01 01 fe00000002"),
        ("01 61", "fd0001 61"),
        ("02 00", "02 04"),
        ("00 00000007", "01"),
        ("01 61", "01 ff"),
        ("01 61", "01 61 00"),
        ("01 61", "02 61"),
        // A row without its last column.
        ("02 00 00000007 01 61", "01 00 00000007"),
        // A pointer of another form, and one to nothing.
        ("01 61", &outside.replace("ff 01", "ff 02")),
        ("01 61", &outside.replace("00000001", "00000000")),
    ] {
        let bad = good.replacen(from, to, 1);
        assert_ne!(bad, good);
        assert_eq!(same(&bad), "XX001", "{from} -> {to}");
        assert_eq!(table.toast_pointers(&packed(good)), Ok(vec![]));
    }
}

/// docs/C-T6-rehost.md 3.3, "a row with too few columns".
#[test]
fn a_row_lacks_only_what_came_later() {
    let table = chain("create a:int4 / add b int4 ! 7 / add c int4 - 8").remove(2);
    for (row, shown) in [
        ("01 01 01 00 00000001", "=00000001 =00000007 =00000008"),
        (
            "01 02 02 00 00000001 00000002",
            "=00000001 =00000002 =00000008",
        ),
        // b was there and NOT NULL at version 2, and at 3 there was c.
        ("01 02 01 00 00000001", "XX001"),
        ("01 03 02 00 00000001 00000002", "XX001"),
    ] {
        assert_eq!(
            show_row(&table, &unhex(&row.replace(' ', ""))),
            shown,
            "{row}"
        );
    }
}

/// The lengths of docs/C-T6-rehost.md 3.1 at their ends, and nothing past the end of the bytes.
#[test]
fn a_length_has_its_shortest_form() {
    let table = chain("create a:bytea").remove(0);
    for (len, head) in [
        (0, "00"),
        (252, "fc"),
        (253, "fd00fd"),
        (65_535, "fdffff"),
        (65_536, "fe00010000"),
    ] {
        let value = vec![7; len];
        let row = encode_row(&table, &hex(&value)).unwrap();
        assert_eq!(row, [&unhex("01010100")[..], &unhex(head), &value].concat());
        assert_eq!(show_row(&table, &row), format!("={}", hex(&value)));
    }
    // The longest that a shorter form has.
    for (len, head) in [(252, "fd00fc"), (65_535, "fe0000ffff")] {
        let row = [&unhex("01010100")[..], &unhex(head), &vec![7; len]].concat();
        assert_eq!(show_row(&table, &row), "XX001", "{head}");
    }
}

/// 1,601 columns in a definition and in a row.
#[test]
fn more_columns_than_a_table_has_are_damage() {
    let of = |count: u16| {
        let mut def = unhex("5402010000000101");
        def.extend(count.to_be_bytes());
        for number in 1..=count {
            def.extend(number.to_be_bytes());
            def.extend(unhex("00000000"));
            def.extend(unhex("00000010ffffffff0000000002"));
        }
        def.extend([0, 0]);
        let mut row = unhex("0101fd");
        row.extend(count.to_be_bytes());
        row.extend(vec![0xFF; usize::from(count) / 8]);
        row.extend([1].iter().filter(|_| count % 8 == 1));
        (def, row)
    };
    let (def, row) = of(1600);
    assert!(definition(&def));
    let table = TableDef::decode(&def).unwrap();
    assert_eq!(show_row(&table, &row), "");
    assert_eq!(table.toast_pointers(&row), Ok(vec![]));
    let (def, row) = of(1601);
    assert!(!definition(&def));
    assert!(table.toast_pointers(&row).is_err());
}

/// A jsonb of 1,001 nodes, one in another, is one, and its key too, on the 1 MiB of stack that a
/// browser gives; one more is none.
#[test]
fn a_jsonb_is_a_thousand_deep() {
    let deep = |containers: usize| [vec![1], [5, 1].repeat(containers), vec![0]].concat();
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
    let int = Type::from(Scalar::Int4);
    let mut out = vec![9];
    for (ty, value) in [
        (int, Value::Int8(1)),
        (int, Value::Date(1)),
        (Scalar::Text.into(), Value::Bpchar("a")),
        (Type::array(Scalar::Int4), Value::Int4(1)),
        (Scalar::Time.into(), Value::Time(-1)),
        (Scalar::Time.into(), Value::Time(86_400_000_001)),
    ] {
        let refused = value.encode(ty, &mut out).unwrap_err();
        assert_eq!(refused.sqlstate(), "XX000");
        let refused = KeyColumn::ascending(ty)
            .encode(Some(&value), &mut out)
            .unwrap_err();
        assert_eq!(refused.sqlstate(), "XX000");
        assert_eq!(out, [9]);
    }
    // A fixed width is never outside, and nothing is.
    let table = chain("create a:int4 b:text").remove(0);
    for (values, refused) in [("@{}/1 61", true), ("1 @{}/0", true), ("1 @{}/1", false)] {
        let values = values.replace("{}", &"00".repeat(20));
        let row = encode_row(&table, &values);
        assert_eq!(row.is_err_and(|e| e.sqlstate() == "XX000"), refused);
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
        (150, 2, "020132"),
        (-7, 0, "4007"),
        (0, 3, "03"),
        (5, 62, "3e05"),
        (5, 63, "3f003f05"),
        (999_999_999_999_999_999, 0, "00636363636363636363"),
        (i64::MAX, 0, "0009162148034436 4d3a07"),
        (i64::MIN, 0, "4009162148034436 4d3a08"),
    ] {
        let mut buffer = [0; 10];
        let decimal = Decimal::small(digits, scale, &mut buffer).unwrap();
        assert_eq!(decimal.to_small(), Some(digits));
        let mut out = Vec::new();
        let value = Value::Numeric(Numeric::Finite(decimal));
        value.encode(Scalar::Numeric, &mut out).unwrap();
        assert_eq!(hex(&out), bytes.replace(' ', ""));
    }
    assert!(Decimal::small(1, 16_384, &mut [0; 10]).is_err());
}

/// Any other: digits from anywhere, of which PostgreSQL's numeric has no room for some.
#[test]
fn a_numeric_is_made_of_its_digits() {
    let mut into = vec![7];
    let above = [9, 2, 2, 3, 3, 7, 2, 0, 3, 6, 8, 5, 4, 7, 7, 5, 8, 0, 8];
    for (negative, small) in [(false, None), (true, Some(i64::MIN))] {
        let decimal = Decimal::of_digits(negative, 0, &above, &mut into).unwrap();
        assert_eq!(decimal.to_small(), small);
        assert_eq!(decimal.digits().collect::<Vec<_>>(), above);
    }
    let longer = [&above[..], &[0, 0]].concat();
    let decimal = Decimal::of_digits(true, 2, &longer, &mut into).unwrap();
    assert_eq!((decimal.to_small(), decimal.len()), (None, 21));
    let decimal = Decimal::of_digits(true, 4, &[0, 0, 0], &mut into).unwrap();
    assert!(decimal.is_empty() && !decimal.negative());
    assert_eq!((decimal.scale(), decimal.to_small()), (4, Some(0)));
    let decimal = Decimal::of_digits(true, 1, &[0, 0, 1, 5, 0], &mut into).unwrap();
    assert_eq!(decimal.digits().collect::<Vec<_>>(), [1, 5, 0]);
    assert_eq!((decimal.negative(), decimal.to_small()), (true, Some(-150)));

    let many = vec![1; 131_073];
    assert!(Decimal::of_digits(false, 1, &many, &mut into).is_ok());
    for (scale, digits) in [(16_384, &[1][..]), (0, &[10]), (0, &many)] {
        let refused = Decimal::of_digits(false, scale, digits, &mut into);
        assert_eq!(refused.unwrap_err().sqlstate(), "XX000");
    }
}
