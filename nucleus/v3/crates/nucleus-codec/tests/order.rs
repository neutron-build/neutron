//! O1 to O3: the bytes of keys compare as the executor's `Keys` do, whose order was compared with
//! PostgreSQL's (crates/nucleus-exec/tests/keys.rs). jsonb, which has no order there yet, is
//! compared with PostgreSQL 17.11's itself (`golden/jsonb.tsv`).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::sync::Arc;

use nucleus_codec::{
    CodecError, KeyColumn, KeyReader, NewColumn, Numeric, Scalar, TableDef, Type, Value,
};
use nucleus_exec::keys::{Direction, Keys, Side};
use nucleus_exec::memory::{Account, Capped};
use nucleus_exec::vector::{Interval, Num, Span};
use nucleus_exec::{Kind, Vector};
use support::{Dice, SCALARS, array_of, declared, oid, row_bytes, types};

const JSONB: Type = Type {
    scalar: Scalar::Jsonb,
    array: false,
};

/// Put values, each by its bytes in a row, into a vector as a scan does.
fn vector(scalar: Scalar, values: &[Option<Vec<u8>>], account: &Arc<dyn Account>) -> Vector {
    let kind = Kind::of(oid(scalar.into())).unwrap();
    let mut vector = Vector::new(kind, values.len(), account).unwrap();
    for (row, bytes) in values.iter().enumerate() {
        let Some(bytes) = bytes else {
            vector.set_null(row, true).unwrap();
            continue;
        };
        match Value::decode(scalar, bytes).unwrap() {
            Value::Bool(value) => vector.cells_mut::<bool>().unwrap()[row] = value,
            Value::Int2(value) => vector.cells_mut::<i16>().unwrap()[row] = value,
            Value::Int4(value) | Value::Date(value) => {
                vector.cells_mut::<i32>().unwrap()[row] = value;
            }
            Value::Int8(value)
            | Value::Time(value)
            | Value::Timestamp(value)
            | Value::TimestampTz(value) => vector.cells_mut::<i64>().unwrap()[row] = value,
            Value::Float4(value) => vector.cells_mut::<f32>().unwrap()[row] = value,
            Value::Float8(value) => vector.cells_mut::<f64>().unwrap()[row] = value,
            Value::Uuid(value) => vector.cells_mut::<[u8; 16]>().unwrap()[row] = value,
            Value::Interval(value) => {
                vector.cells_mut::<Interval>().unwrap()[row] = Interval {
                    months: value.months,
                    days: value.days,
                    micros: value.micros,
                };
            }
            Value::Text(value) | Value::Bpchar(value) => {
                vector.set_bytes(row, value.as_bytes()).unwrap();
            }
            Value::Bytea(value) => vector.set_bytes(row, value).unwrap(),
            Value::Jsonb(value) => vector.set_bytes(row, value.bytes()).unwrap(),
            Value::Numeric(value) => {
                let num = match value {
                    Numeric::NaN => Num::NaN,
                    Numeric::Infinity => Num::Infinity,
                    Numeric::NegInfinity => Num::NegInfinity,
                    Numeric::Finite(decimal) => match decimal.to_small() {
                        Some(digits) => Num::Small {
                            digits,
                            scale: decimal.scale(),
                        },
                        // As the executor has them: the sign, the scale, the count, the digits.
                        None => {
                            let digits: Vec<u8> = decimal.digits().collect();
                            assert_eq!(digits.len(), decimal.len());
                            let mut big = vec![u8::from(decimal.negative())];
                            big.extend(u32::from(decimal.scale()).to_be_bytes());
                            big.extend(u32::try_from(digits.len()).unwrap().to_be_bytes());
                            big.extend(digits);
                            Num::Big(vector.store(&big).unwrap())
                        }
                    },
                };
                vector.cells_mut::<Num>().unwrap()[row] = num;
            }
            Value::Array(_) => panic!("an array of no array type"),
        }
    }
    vector
}

fn column(ty: Type, values: &[Option<Vec<u8>>], account: &Arc<dyn Account>) -> Vector {
    if !ty.array {
        return vector(ty.scalar, values, account);
    }
    let kind = Kind::of(oid(ty.scalar.into())).unwrap();
    let mut arrays = Vector::arrays(kind, values.len(), account).unwrap();
    for (row, bytes) in values.iter().enumerate() {
        let Some(bytes) = bytes else {
            arrays.set_null(row, true).unwrap();
            continue;
        };
        let array = array_of(&Value::decode(ty, bytes).unwrap());
        let own = |value: Value<'_>| {
            let mut bytes = Vec::new();
            value.encode(ty.scalar, &mut bytes).unwrap();
            bytes
        };
        let elements = array.elements().unwrap();
        let elements: Vec<_> = elements.map(|one| one.unwrap().map(own)).collect();
        let shape = array.dimensions();
        let shape = shape.flat_map(|d| [d.len.to_le_bytes(), d.lower.to_le_bytes()].concat());
        let of = Span {
            start: 0,
            len: u32::try_from(elements.len()).unwrap(),
        };
        let elements = vector(ty.scalar, &elements, account);
        arrays
            .set_array(row, &elements, of, &shape.collect::<Vec<_>>())
            .unwrap();
    }
    arrays
}

fn directions() -> impl Iterator<Item = Direction> {
    [false, true].into_iter().flat_map(|descending| {
        [false, true].map(|nulls_first| Direction {
            descending,
            nulls_first,
        })
    })
}

fn key(columns: &[KeyColumn], row: &[Option<Vec<u8>>]) -> Vec<u8> {
    let mut out = Vec::new();
    for (column, bytes) in columns.iter().zip(row) {
        let value = bytes.as_ref().map(|b| Value::decode(column.ty, b).unwrap());
        column.encode(value.as_ref(), &mut out).unwrap();
    }
    out
}

/// Every row with every other: the keys' bytes against `Keys`. The number that were the same and
/// not of one text comes back.
fn compare(columns: &[(Type, Direction)], rows: &[Vec<Option<Vec<u8>>>]) -> usize {
    let account: Arc<dyn Account> = Capped::new(1 << 30, None);
    let types = columns
        .iter()
        .map(|(ty, _)| nucleus_exec::Type::of(oid(*ty)));
    let judge = types.zip(columns.iter().map(|column| column.1));
    let judge = Keys::new(judge, &account).unwrap();
    let vectors: Vec<Vector> = (0..columns.len())
        .map(|n| {
            let values: Vec<_> = rows.iter().map(|row| row[n].clone()).collect();
            column(columns[n].0, &values, &account)
        })
        .collect();
    let at: Vec<usize> = (0..columns.len()).collect();
    let side = Side {
        columns: &vectors,
        at: &at,
    };
    let columns: Vec<KeyColumn> = columns
        .iter()
        .map(|(ty, direction)| KeyColumn {
            ty: *ty,
            descending: direction.descending,
            nulls_first: direction.nulls_first,
        })
        .collect();
    let keys: Vec<Vec<u8>> = rows.iter().map(|row| key(&columns, row)).collect();
    let mut same = 0;
    for (a, x) in keys.iter().enumerate() {
        for (b, y) in keys.iter().enumerate() {
            let expected = judge.compare((side, a), (side, b)).unwrap();
            assert_eq!(
                x.cmp(y),
                expected,
                "{columns:?} {:?} {:?}",
                rows[a],
                rows[b]
            );
            // O3.
            assert!(
                expected.is_eq() || !y.starts_with(x),
                "{:?} {:?}",
                rows[a],
                rows[b]
            );
            same += usize::from(expected.is_eq() && rows[a] != rows[b]);
        }
        // Column by column to the end, and the same key again.
        let mut reader = KeyReader::new(x);
        let back: Vec<Option<Vec<u8>>> = columns
            .iter()
            .map(|column| {
                let mut out = Vec::new();
                reader.column(column, &mut out).unwrap().then_some(out)
            })
            .collect();
        assert_eq!(reader.rest(), b"");
        assert_eq!(key(&columns, &back), *x);
        assert!(
            back.iter()
                .zip(&rows[a])
                .all(|(x, y)| x.is_some() == y.is_some())
        );
    }
    same
}

/// A value of the type by its bytes, or NULL.
fn one(ty: Type, dice: &mut Dice) -> Option<Vec<u8>> {
    let text = dice.value(ty);
    (dice.below(12) > 0).then(|| row_bytes(ty, &text))
}

#[test]
fn a_key_of_every_type_is_in_the_executors_order() {
    // char(n) is none that it has: below.
    let none = [Scalar::Jsonb, Scalar::Bpchar];
    for ty in types().filter(|ty| !none.contains(&ty.scalar)) {
        let mut dice = Dice(3);
        let rows: Vec<_> = (0..90).map(|_| vec![one(ty, &mut dice)]).collect();
        let same: usize = directions()
            .map(|direction| compare(&[(ty, direction)], &rows))
            .sum();
        let many = [
            Scalar::Float4,
            Scalar::Float8,
            Scalar::Numeric,
            Scalar::Interval,
        ];
        // Values that are the same and look different were among them.
        assert!(same > 0 || ty.array || !many.contains(&ty.scalar), "{ty:?}");
    }
}

#[test]
fn keys_of_several_columns_are_in_the_executors_order() {
    let mut dice = Dice(8);
    let scalars = SCALARS.iter().map(|one| one.0);
    let none = [Scalar::Jsonb, Scalar::Bpchar];
    let scalars: Vec<Scalar> = scalars.filter(|one| !none.contains(one)).collect();
    let directions: Vec<Direction> = directions().collect();
    for _ in 0..60 {
        let columns: Vec<(Type, Direction)> = (0..2 + dice.below(3))
            .map(|_| {
                let scalar = dice.one_of(&scalars);
                let array = dice.below(5) == 0;
                (Type { scalar, array }, dice.one_of(&directions))
            })
            .collect();
        // Few values in the first columns, so that the last ones decide.
        let few: Vec<Vec<_>> = columns
            .iter()
            .map(|(ty, _)| (0..3).map(|_| one(*ty, &mut dice)).collect())
            .collect();
        let rows: Vec<Vec<_>> = (0..50)
            .map(|_| {
                let pick = |few: &Vec<Option<Vec<u8>>>| {
                    few[usize::try_from(dice.below(3)).unwrap()].clone()
                };
                few.iter().map(pick).collect()
            })
            .collect();
        compare(&columns, &rows);
    }
}

#[test]
fn jsonb_is_in_the_order_of_postgresql() {
    let lines = include_str!("golden/jsonb.tsv").lines().skip(2);
    let of = |line: &str| {
        let (text, rank) = line.split_once('\t').unwrap();
        (row_bytes(JSONB, text), rank.parse::<u32>().unwrap())
    };
    let all: Vec<(Vec<u8>, u32)> = lines.map(of).collect();
    assert_eq!(all.len(), 400);
    for descending in [false, true] {
        let column = KeyColumn {
            ty: JSONB,
            descending,
            nulls_first: false,
        };
        let key = |row: &Vec<u8>| key(&[column], &[Some(row.clone())]);
        let keys: Vec<(Vec<u8>, u32)> = all.iter().map(|(row, rank)| (key(row), *rank)).collect();
        for (n, (x, a)) in keys.iter().enumerate() {
            for (m, (y, b)) in keys.iter().enumerate() {
                let expected = if descending { b.cmp(a) } else { a.cmp(b) };
                assert_eq!(x.cmp(y), expected, "{:?} {:?}", all[n].0, all[m].0);
            }
        }
    }
}

/// PostgreSQL's `bpcharcmp`: the texts without the spaces at their ends, and no others.
#[test]
fn spaces_at_the_end_of_a_char_say_nothing() {
    let key = |value: Value<'_>| {
        let mut out = Vec::new();
        let column = KeyColumn::ascending(value.ty());
        column.encode(Some(&value), &mut out).unwrap();
        out
    };
    for text in ["", " ", "a", "a  ", " a ", "a b ", "a\t", "a\t ", "a\0 "] {
        let own = key(Value::Text(text.trim_end_matches(' ')));
        assert_eq!(key(Value::Bpchar(text)), own, "{text:?}");
        assert_eq!(
            row_bytes(Scalar::Bpchar.into(), &support::hex(text.as_bytes())),
            text.as_bytes()
        );
    }
}

/// The key of a row is that of its primary key's columns in the key's order, and needs them all.
#[test]
fn a_rows_key_is_its_primary_keys() {
    let new = |name: &str, scalar: Scalar| NewColumn {
        name: name.to_owned(),
        ty: declared(SCALARS.iter().find(|one| one.0 == scalar).unwrap().1),
        not_null: false,
    };
    let columns = vec![
        new("a", Scalar::Int4),
        new("b", Scalar::Text),
        new("c", Scalar::Int8),
    ];
    let table = TableDef::create(columns.clone(), vec![3, 2]).unwrap();
    // The first column goes, and the numbers of the others stay.
    let table = table.drop_column(1).unwrap();
    let values = [Some(Value::Text("x")), Some(Value::Int8(7))];
    let (mut own, mut expected) = (vec![5], vec![5]);
    table.row_key(&values, &mut own).unwrap();
    let c = KeyColumn::ascending(Scalar::Int8);
    c.encode(values[1].as_ref(), &mut expected).unwrap();
    let b = KeyColumn::ascending(Scalar::Text);
    b.encode(values[0].as_ref(), &mut expected).unwrap();
    assert_eq!(own, expected);

    let refused = [
        (vec![None, values[1]], CodecError::NotNull(2)),
        (
            vec![values[0]],
            CodecError::Invalid("a row with other columns than its table"),
        ),
        (
            vec![values[0], values[0]],
            CodecError::Invalid("a value of another type than its column"),
        ),
    ];
    for (values, error) in refused {
        assert_eq!(table.row_key(&values, &mut own), Err(error));
        assert_eq!(own, expected, "B3");
    }
    let table = TableDef::create(columns, vec![]).unwrap();
    table.row_key(&[None, None, None], &mut own).unwrap();
    assert_eq!(own, expected, "a table without a primary key");
}
