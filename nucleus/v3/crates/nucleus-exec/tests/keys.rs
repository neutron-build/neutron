//! K1 to K4 and R1 to R3. The order is compared with PG 17.11's: this file makes values of every
//! type that has one, and rows of several, by a generator without chance, and the statements that
//! rank and sort them (`support/pg17_keys.sql`); `support/pg17_keys.out` is what the pinned image
//! answered. After a change here `NUCLEUS_KEYS_SQL=<file>` has the statements written, to be
//! recorded again.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::cmp::Ordering;
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use nucleus_exec::keys::{Direction, Keys, Side};
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::rows::RowStore;
use nucleus_exec::table::{HashTable, Nulls};
use nucleus_exec::vector::{Interval, Num, Span};
use nucleus_exec::{Batch, ExecError, Form, Kind, Type, Vector};
use nucleus_exec_testkit::values::{self, Value, read};

fn account() -> Arc<dyn Account> {
    Capped::new(1 << 30, None)
}

/// Numbers that look like chance and are the same in every run.
struct Dice(u64);

impl Dice {
    fn below(&mut self, end: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % end
    }

    fn one_of<T: Copy>(&mut self, all: &[T]) -> T {
        all[usize::try_from(self.below(all.len() as u64)).unwrap()]
    }

    /// Between `-end` and `end`, near 0 as often as not.
    fn near(&mut self, end: i64) -> i64 {
        let end = if self.below(2) == 0 { 3 } else { end };
        let below = self.below(end.unsigned_abs() * 2 + 1);
        i64::try_from(below).unwrap() - end
    }
}

/// A value as SQL writes it, and as a vector has it.
#[derive(Clone, Debug)]
struct Made {
    sql: String,
    cell: Cell,
}

#[derive(Clone, Debug)]
enum Cell {
    One(Value),
    /// The elements, and each dimension's length and lower bound when they are written.
    Array(Vec<Value>, Vec<(i32, i32)>),
}

fn made(sql: impl Into<String>, value: Value) -> Made {
    Made {
        sql: sql.into(),
        cell: Cell::One(value),
    }
}

/// `digits × 10^-scale` in the form that V5 gives it.
fn numeric(negative: bool, digits: &str, scale: usize) -> Made {
    let digits = format!("{digits:0>0$}", scale + 1);
    let (whole, part) = digits.split_at(digits.len() - scale);
    let point = if scale > 0 { "." } else { "" };
    let sign = if negative { "-" } else { "" };
    let sql = format!("{sign}{whole}{point}{part}");
    let small: Result<i64, _> = format!("{sign}{digits}").parse();
    let value = match (small, u16::try_from(scale)) {
        (Ok(digits), Ok(scale)) => Value::Num(Num::Small { digits, scale }),
        _ => {
            let mut bytes = vec![u8::from(negative)];
            bytes.extend(i32::try_from(scale).unwrap().to_be_bytes());
            bytes.extend(u32::try_from(digits.len()).unwrap().to_be_bytes());
            bytes.extend(digits.bytes().map(|digit| digit - b'0'));
            Value::Big(bytes.leak())
        }
    };
    made(sql, value)
}

/// The types, by their names and OIDs, that values are made of.
const TYPES: [(&str, u32); 15] = [
    ("bool", 16),
    ("int2", 21),
    ("int4", 23),
    ("int8", 20),
    ("float4", 700),
    ("float8", 701),
    ("numeric", 1700),
    ("interval", 1186),
    ("uuid", 2950),
    ("text", 25),
    ("bytea", 17),
    ("int4[]", 1007),
    ("text[]", 1009),
    ("numeric[]", 1231),
    ("float8[]", 1022),
];

fn value(ty: &str, dice: &mut Dice) -> Made {
    if let Some(element) = ty.strip_suffix("[]") {
        return array(element, dice);
    }
    match ty {
        "bool" => {
            let value = dice.below(2) == 1;
            made(value.to_string(), Value::Bool(value))
        }
        "int2" => {
            let value = i16::try_from(dice.near(32_767)).unwrap();
            made(value.to_string(), Value::Int2(value))
        }
        "int4" => {
            let value = i32::try_from(dice.near(i64::from(i32::MAX))).unwrap();
            made(value.to_string(), Value::Int(value))
        }
        "int8" => {
            let value = dice.near(i64::MAX / 2) * 2;
            made(value.to_string(), Value::Int8(value))
        }
        "float4" => {
            let some = [0.0, -0.0, f32::NAN, f32::INFINITY, f32::NEG_INFINITY];
            let value = match dice.below(3) {
                0 => dice.one_of(&some),
                1 => dice.near(100) as f32 / 8.0,
                _ => f32::from_bits((dice.below(1 << 32) as u32) & 0xbfff_ffff),
            };
            made(format!("{value:e}"), Value::Float4(value))
        }
        "float8" => {
            let some = [0.0, -0.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
            let value = match dice.below(3) {
                0 => dice.one_of(&some),
                1 => dice.near(100) as f64 / 8.0,
                _ => f64::from_bits(dice.below(u64::MAX) & 0xbfff_ffff_ffff_ffff),
            };
            made(format!("{value:e}"), Value::Float8(value))
        }
        "numeric" => {
            let some = [Num::NaN, Num::Infinity, Num::NegInfinity];
            let few = ["0", "1", "12", "9", "99", "101", "9223372036854775807"];
            let digits = match dice.below(8) {
                0 => {
                    let value = dice.one_of(&some);
                    let name = match value {
                        Num::NaN => "NaN",
                        Num::Infinity => "Infinity",
                        _ => "-Infinity",
                    };
                    return made(name, Value::Num(value));
                }
                1 => (0..dice.below(45) + 1).fold(String::new(), |mut digits, _| {
                    write!(digits, "{}", dice.below(10)).unwrap();
                    digits
                }),
                2 => "9223372036854775808".to_owned(),
                _ => dice.one_of(&few).to_owned(),
            };
            // Zeros behind the point: the same value again with another scale.
            let scale = usize::try_from(dice.below(4)).unwrap();
            let zeros = dice.one_of(&[0, 0, 1, 2, 17, 25, 120]);
            let more = if dice.below(2) == 0 { zeros } else { 0 };
            let digits = digits + &"0".repeat(zeros);
            numeric(dice.below(3) == 0, &digits, scale + more)
        }
        "interval" => {
            let ends = [(i32::MAX, i64::MAX), (i32::MIN, i64::MIN)];
            if dice.below(3) == 0 {
                // Each field at an end of its type or near 0: their sum needs more than 64 bits.
                let months = dice.one_of(&[i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX - 1]);
                let days = dice.one_of(&[i32::MIN, -30, 0, 30, i32::MAX]);
                let micros = dice.one_of(&[i64::MIN, -1, 0, 1, i64::MAX]);
                let value = Interval {
                    months,
                    days,
                    micros,
                };
                let sql = format!("{months} mons {days} days {micros} us");
                let endless = (months, days, micros) == (i32::MIN, i32::MIN, i64::MIN);
                let sql = if endless { "-infinity" } else { &sql };
                return made(sql, Value::Interval(value));
            }
            if dice.below(12) == 0 {
                let (days, micros) = dice.one_of(&ends);
                let sql = if days > 0 { "infinity" } else { "-infinity" };
                let months = days;
                let value = Interval {
                    months,
                    days,
                    micros,
                };
                return made(sql, Value::Interval(value));
            }
            let months = i32::try_from(dice.near(3000)).unwrap();
            let days = i32::try_from(dice.near(3)).unwrap() * dice.one_of(&[1, 30]);
            let micros = dice.near(2) * dice.one_of(&[1, 86_400_000_000]);
            let sql = format!("{months} mons {days} days {micros} us");
            let value = Interval {
                months,
                days,
                micros,
            };
            made(sql, Value::Interval(value))
        }
        "uuid" => {
            let mut value = [0; 16];
            value[usize::try_from(dice.below(16)).unwrap()] = dice.one_of(&[1, 127, 128, 255]);
            let hex = value.iter().fold(String::new(), |mut hex, byte| {
                write!(hex, "{byte:02x}").unwrap();
                hex
            });
            made(hex, Value::Uuid(value))
        }
        "text" => {
            let some = ["a", "b", "B", "é", " ", "~", "日", "-", "aaaaaaa"];
            let text: String = (0..dice.below(5)).map(|_| dice.one_of(&some)).collect();
            made(text.clone(), Value::Text(text.leak()))
        }
        "bytea" => {
            let some = [0, 1, 127, 128, 255];
            let bytes: Vec<u8> = (0..dice.below(10)).map(|_| dice.one_of(&some)).collect();
            let sql = bytes.iter().fold("\\x".to_owned(), |mut hex, byte| {
                write!(hex, "{byte:02x}").unwrap();
                hex
            });
            made(sql, Value::Bytes(bytes.leak()))
        }
        other => panic!("{other}"),
    }
}

fn array(element: &str, dice: &mut Dice) -> Made {
    let shapes: [&[(i32, i32)]; 9] = [
        &[],
        &[(1, 1)],
        &[(2, 1)],
        &[(2, 0)],
        &[(3, 1)],
        &[(1, 1), (2, 1)],
        &[(2, 1), (1, 1)],
        &[(2, 1), (1, -5)],
        &[(4, 1)],
    ];
    let shape = dice.one_of(&shapes);
    // Few values, so that arrays differ by their shapes alone too.
    let mut few = Dice(7);
    let few: Vec<Made> = (0..3).map(|_| value(element, &mut few)).collect();
    let count = shape.iter().map(|(len, _)| *len).product::<i32>();
    let count = if shape.is_empty() { 0 } else { count };
    let mut texts = Vec::new();
    let mut elements = Vec::new();
    for _ in 0..count {
        let at = usize::try_from(dice.below(4)).unwrap();
        let (text, value) = few
            .get(at)
            .map_or(("NULL".to_owned(), Value::Null), |made| {
                let Cell::One(value) = made.cell else {
                    panic!("an array in an array")
                };
                (format!("\"{}\"", made.sql), value)
            });
        texts.push(text);
        elements.push(value);
    }
    for (len, _) in shape.iter().rev() {
        let len = usize::try_from(*len).unwrap();
        texts = texts
            .chunks(len)
            .map(|part| format!("{{{}}}", part.join(",")))
            .collect();
    }
    let bounds = shape.iter().fold(String::new(), |mut bounds, (len, low)| {
        write!(bounds, "[{low}:{}]", low + len - 1).unwrap();
        bounds
    });
    let body = texts.first().map_or("{}", String::as_str);
    let plain = shape.is_empty() || matches!(shape, [(_, 1)]);
    let sql = if plain {
        body.to_owned()
    } else {
        format!("{bounds}={body}")
    };
    Made {
        sql,
        cell: Cell::Array(elements, if plain { Vec::new() } else { shape.to_vec() }),
    }
}

/// These values, `None` for NULL, as a column of the type.
fn column(oid: u32, all: &[Option<Made>], account: &Arc<dyn Account>) -> Vector {
    let form = Type::of(oid).form().unwrap();
    let mut vector = Vector::new(form, all.len(), account).unwrap();
    for (row, value) in all.iter().enumerate() {
        match value.as_ref().map(|made| &made.cell) {
            None => vector.set_null(row, true).unwrap(),
            Some(Cell::One(value)) => {
                let one = values::vector(form, &[*value], account).unwrap();
                vector.copy(row, &one, 0).unwrap();
            }
            Some(Cell::Array(elements, shape)) => {
                let Form::Array(kind) = form else {
                    panic!("an array of no array type")
                };
                // Behind another one, so that they do not start at 0.
                let all = [&[Value::Null], elements.as_slice()].concat();
                let from = values::vector(kind, &all, account).unwrap();
                let shape: Vec<u8> = shape
                    .iter()
                    .flat_map(|(len, low)| [len.to_le_bytes(), low.to_le_bytes()].concat())
                    .collect();
                let of = Span {
                    start: 1,
                    len: u32::try_from(elements.len()).unwrap(),
                };
                vector.set_array(row, &from, of, &shape).unwrap();
            }
        }
    }
    vector
}

const VALUES: usize = 120;

/// The values of the `n`-th type.
fn of_type(n: usize) -> Vec<Made> {
    let mut dice = Dice(n as u64);
    (0..VALUES).map(|_| value(TYPES[n].0, &mut dice)).collect()
}

fn literal(value: Option<&Made>, ty: &str) -> String {
    value.map_or("NULL".to_owned(), |made| format!("'{}'::{ty}", made.sql))
}

/// `COLLATE "C"`, which is the collation here, for a type that has one.
fn collate(ty: &str) -> &str {
    if ty.starts_with("text") {
        " COLLATE \"C\""
    } else {
        ""
    }
}

/// The columns of the table that is sorted, by their places in [`TYPES`].
const TABLE: [usize; 5] = [2, 9, 6, 5, 11];
const ROWS: usize = 400;

/// The columns of the table: a few values each, so that many rows share theirs, and NULLs.
fn table() -> Vec<Vec<Option<Made>>> {
    let mut dice = Dice(1000);
    TABLE
        .iter()
        .map(|n| {
            let few: Vec<Made> = (0..5).map(|_| value(TYPES[*n].0, &mut dice)).collect();
            (0..ROWS)
                .map(|_| few.get(usize::try_from(dice.below(6)).unwrap()).cloned())
                .collect()
        })
        .collect()
}

/// Which columns of the table a sort has, and how.
fn sorts() -> Vec<Vec<(usize, Direction)>> {
    let mut dice = Dice(2000);
    let mut sorts = Vec::new();
    for _ in 0..40 {
        let mut left: Vec<usize> = (0..TABLE.len()).collect();
        let count = 1 + dice.below(4);
        let keys = (0..count).map(|_| {
            let at = dice.below(left.len() as u64);
            let column = left.remove(usize::try_from(at).unwrap());
            let direction = Direction {
                descending: dice.below(2) == 1,
                nulls_first: dice.below(2) == 1,
            };
            (column, direction)
        });
        sorts.push(keys.collect());
    }
    sorts
}

/// The keys of the groupings and the joins: those of some of the sorts.
fn groupings() -> Vec<Vec<usize>> {
    let sorts = sorts().into_iter().take(16);
    let columns = |keys: Vec<(usize, Direction)>| keys.into_iter().map(|key| key.0).collect();
    sorts.map(columns).collect()
}

fn statements() -> String {
    let mut sql = "-- Card C-4-1: what PostgreSQL 17.11 (docker.io/library/postgres:17@sha256:2d2b8998d31037bf721cfdf764d76ba74171b4fab3431b7f72c27c56ddbdf9e3)\n\
        -- answers. tests/keys.rs writes these statements: psql -X -q -At -f pg17_keys.sql > pg17_keys.out 2>&1.\n"
        .to_owned();
    for (n, (ty, _)) in TYPES.iter().enumerate() {
        let of = of_type(n);
        let rows = of.iter().enumerate();
        let rows: Vec<String> = rows
            .map(|(row, made)| format!("({row},{})", literal(Some(made), ty)))
            .collect();
        writeln!(
            sql,
            "SELECT string_agg(r::text, ' ' ORDER BY n) FROM (SELECT n, dense_rank() OVER (ORDER BY v{}) AS r FROM (VALUES {}) AS v(n, v)) AS q;",
            collate(ty),
            rows.join(",")
        )
        .unwrap();
    }
    let table = table();
    let names: Vec<String> = (0..TABLE.len()).map(|n| format!("c{n}")).collect();
    let rows: Vec<String> = (0..ROWS)
        .map(|row| {
            let columns = table.iter().zip(TABLE);
            let texts = columns.map(|(all, n)| literal(all[row].as_ref(), TYPES[n].0));
            format!("({row},{})", texts.collect::<Vec<_>>().join(","))
        })
        .collect();
    writeln!(
        sql,
        "CREATE TEMP TABLE t AS SELECT * FROM (VALUES {}) AS v(n,{});",
        rows.join(","),
        names.join(",")
    )
    .unwrap();
    for keys in sorts() {
        let mut order = String::new();
        for (column, direction) in keys {
            write!(
                order,
                "c{column}{} {} NULLS {}, ",
                collate(TYPES[TABLE[column]].0),
                if direction.descending { "DESC" } else { "ASC" },
                if direction.nulls_first {
                    "FIRST"
                } else {
                    "LAST"
                }
            )
            .unwrap();
        }
        writeln!(
            sql,
            "SELECT string_agg(n::text, ' ' ORDER BY {order}n) FROM t;"
        )
        .unwrap();
    }
    for keys in groupings() {
        let list = |text: &dyn Fn(usize) -> String, between: &str| {
            let texts: Vec<String> = keys.iter().map(|column| text(*column)).collect();
            texts.join(between)
        };
        let named = |column: usize| format!("c{column}{}", collate(TYPES[TABLE[column]].0));
        writeln!(
            sql,
            "SELECT string_agg(m || ' ' || c, ' ' ORDER BY m) FROM (SELECT min(n) AS m, count(*) AS c FROM t GROUP BY {}) AS q;",
            list(&named, ", ")
        )
        .unwrap();
        let equal = |column| format!("a.{} = b.c{column}", named(column));
        writeln!(
            sql,
            "SELECT string_agg(c || ' ' || s, ' ' ORDER BY n) FROM (SELECT a.n, count(b.n) AS c, coalesce(sum(b.n), 0) AS s FROM t AS a LEFT JOIN t AS b ON {} GROUP BY a.n) AS q;",
            list(&equal, " AND ")
        )
        .unwrap();
    }
    sql
}

/// The numbers of each line that 17.11 answered.
fn answers() -> Vec<Vec<usize>> {
    let lines = include_str!("support/pg17_keys.out").lines();
    let numbers = |line: &str| line.split(' ').map(|n| n.parse().unwrap()).collect();
    lines.map(numbers).collect()
}

#[test]
fn the_recorded_statements_are_these() {
    if let Ok(path) = std::env::var("NUCLEUS_KEYS_SQL") {
        std::fs::write(path, statements()).unwrap();
        return;
    }
    assert!(statements() == include_str!("support/pg17_keys.sql"));
    let wanted = TYPES.len() + sorts().len() + 2 * groupings().len();
    assert_eq!(answers().len(), wanted);
}

fn hashes<V: std::borrow::Borrow<Vector>>(keys: &Keys, side: Side<'_, V>, rows: usize) -> Vec<u64> {
    let mut into = List::new(&account());
    // What was there goes.
    into.push(1).unwrap();
    keys.hash(side, 0..rows, &mut into).unwrap();
    into.to_vec()
}

/// K1 and K2 for every type: each pair of values as 17.11 ranks them, and one hash for those
/// that are the same and for no others.
#[test]
fn values_stand_as_17_has_them() {
    let account = account();
    let answers = answers();
    for (n, (ty, oid)) in TYPES.into_iter().enumerate() {
        let ranks = &answers[n];
        assert_eq!(ranks.len(), VALUES, "{ty}");
        let all: Vec<Option<Made>> = of_type(n).into_iter().map(Some).collect();
        let columns = [column(oid, &all, &account)];
        let side = Side {
            columns: &columns,
            at: &[0],
        };
        let up = Keys::new([(Type::of(oid), Direction::ASC)], &account).unwrap();
        let down = Keys::new([(Type::of(oid), Direction::DESC)], &account).unwrap();
        let hashes = hashes(&up, side, VALUES);
        let shapes = ty.ends_with("[]");
        for a in 0..VALUES {
            for b in 0..VALUES {
                let what = || format!("{ty}: {:?} and {:?}", all[a], all[b]);
                let wanted = ranks[a].cmp(&ranks[b]);
                let (x, y) = ((side, a), (side, b));
                assert_eq!(up.compare(x, y).unwrap(), wanted, "{}", what());
                assert_eq!(down.compare(x, y).unwrap(), wanted.reverse(), "{}", what());
                assert_eq!(up.same(x, y).unwrap(), wanted.is_eq(), "{}", what());
                if wanted.is_eq() {
                    assert_eq!(hashes[a], hashes[b], "{}", what());
                } else if !shapes {
                    assert_ne!(hashes[a], hashes[b], "{}", what());
                }
            }
        }
    }
}

/// A store with the table in it, that came in batches of `size` with rows between that are not
/// there.
fn store(size: usize, account: &Arc<dyn Account>) -> RowStore {
    let table = table();
    let forms = TABLE.map(|n| Type::of(TYPES[n].1).form().unwrap());
    let mut store = RowStore::new(forms, account).unwrap();
    for from in (0..ROWS).step_by(size) {
        let rows = from..ROWS.min(from + size);
        let columns = table.iter().zip(TABLE).map(|(all, n)| {
            let mut twice: Vec<Option<Made>> = Vec::new();
            for made in &all[rows.clone()] {
                twice.extend([None, made.clone()]);
            }
            Arc::new(column(TYPES[n].1, &twice, account))
        });
        let there: Vec<u16> = (0..rows.len())
            .map(|n| u16::try_from(2 * n + 1).unwrap())
            .collect();
        let batch = values::batch(columns.collect(), Some(&there)).unwrap();
        assert_eq!(store.add(&batch).unwrap(), rows);
    }
    assert_eq!((store.len(), store.is_empty()), (ROWS, false));
    store
}

/// K1 and K3 for rows: every sort as 17.11 sorts, from a store and against a batch that has the
/// columns in other places.
#[test]
fn rows_are_sorted_as_17_sorts_them() {
    let account = account();
    let store = store(64, &account);
    let backwards = store.take((0..ROWS).rev(), &account).unwrap();
    let backwards: Vec<Arc<Vector>> = backwards.iter().rev().cloned().collect();
    for (keys, wanted) in sorts().into_iter().zip(answers().split_off(TYPES.len())) {
        let at: Vec<usize> = keys.iter().map(|(column, _)| *column).collect();
        let there: Vec<usize> = at.iter().map(|column| TABLE.len() - 1 - column).collect();
        let types = keys.iter();
        let types = types.map(|(column, way)| (Type::of(TYPES[TABLE[*column]].1), *way));
        let sort = Keys::new(types, &account).unwrap();
        let side = Side {
            columns: store.columns(),
            at: &at,
        };
        let other = Side {
            columns: &backwards,
            at: &there,
        };
        let mut rows: Vec<usize> = (0..ROWS).collect();
        rows.sort_by(|a, b| {
            let order = sort.compare((side, *a), (side, *b)).unwrap();
            let across = sort.compare((side, *a), (other, ROWS - 1 - b)).unwrap();
            assert_eq!(order, across);
            order.then(a.cmp(b))
        });
        assert_eq!(rows, wanted, "{keys:?}");
        let (mine, mut theirs) = (hashes(&sort, side, ROWS), hashes(&sort, other, ROWS));
        theirs.reverse();
        assert_eq!(mine, theirs);
        for pair in rows.windows(2) {
            let same = sort.same((side, pair[0]), (side, pair[1])).unwrap();
            let one = mine[pair[0]] == mine[pair[1]];
            // Arrays that differ by their dimensions alone have one hash.
            let arrays = at.iter().any(|column| TYPES[TABLE[*column]].0 == "int4[]");
            assert!(one == same || one && arrays, "{keys:?} {pair:?}");
        }
        for row in 0..ROWS {
            let null = at
                .iter()
                .any(|column| store.columns()[*column].is_null(row));
            assert_eq!(sort.has_null(side, row).unwrap(), null);
        }
    }
}

/// T1 to T4 of the hash table over every type of key in the table: the groups, each by its
/// first row, and the partners of each row, as 17.11 has them.
#[test]
fn groups_and_partners_are_those_of_17() {
    let account = account();
    let (cx, _) = values::context(1 << 30, 64);
    let answers = answers().split_off(TYPES.len() + sorts().len());
    for (keys, wanted) in groupings().into_iter().zip(answers.chunks(2)) {
        let types = keys.iter().map(|column| Type::of(TYPES[TABLE[*column]].1));
        let forms = types.clone().map(|ty| ty.form().unwrap());
        let new = || Keys::new(types.clone().map(|ty| (ty, Direction::ASC)), &account).unwrap();
        for size in [1, 64, ROWS] {
            let all = store(size, &account);
            let picked = all.take(0..ROWS, &account).unwrap();
            let picked: Vec<Arc<Vector>> = keys.iter().map(|n| Arc::clone(&picked[*n])).collect();
            let rows = RowStore::new(forms.clone(), &account).unwrap();
            let at = List::of(0..keys.len(), &account).unwrap();
            let mut groups = HashTable::new(rows, new(), at, Nulls::Same, &account).unwrap();
            let mut into = List::new(&account);
            let (mut first, mut count) = (Vec::new(), Vec::new());
            for from in (0..ROWS).step_by(size) {
                let rows = from..ROWS.min(from + size);
                groups.group(&cx, &picked, rows.clone(), &mut into).unwrap();
                for (row, group) in rows.zip(into.iter()) {
                    if *group == first.len() {
                        first.push(row);
                        count.push(0);
                    }
                    count[*group] += 1;
                }
            }
            assert_eq!(groups.rows().len(), first.len());
            let got = first.iter().zip(&count).flat_map(|(m, c)| [*m, *c]);
            assert_eq!(got.collect::<Vec<_>>(), wanted[0], "{keys:?}");

            let forms = TABLE.map(|n| Type::of(TYPES[n].1).form().unwrap());
            let rows = RowStore::new(forms, &account).unwrap();
            let at = List::of(keys.iter().copied(), &account).unwrap();
            let mut side = HashTable::new(rows, new(), at, Nulls::Never, &account).unwrap();
            let batch = Batch::new(ROWS, all.take(0..ROWS, &account).unwrap()).unwrap();
            for from in (0..ROWS).step_by(size) {
                let part = batch.part(from, size.min(ROWS - from));
                side.add(&cx, &part).unwrap();
            }
            let places: Vec<usize> = (0..keys.len()).collect();
            let probe = Side {
                columns: &picked,
                at: &places,
            };
            let mut found = List::new(&account);
            side.find(&cx, probe, 0..ROWS, &mut found).unwrap();
            let got = found.iter().flat_map(|newest| {
                let rows = std::iter::successors(*newest, |row| side.older(*row));
                let rows: Vec<usize> = rows.collect();
                assert!(rows.windows(2).all(|two| two[0] > two[1]), "{rows:?}");
                [rows.len(), rows.iter().sum()]
            });
            assert_eq!(got.collect::<Vec<_>>(), wanted[1], "{keys:?}");
        }
    }
}

/// K2 where SQL has no text for it: a NaN with a sign and bits of its own.
#[test]
fn one_nan_is_as_good_as_another() {
    let account = account();
    let other = f64::from_bits(0xfff8_0000_0000_0001);
    let all = [f64::NAN, other].map(Value::Float8);
    let columns = [values::vector(Kind::Float8, &all, &account).unwrap()];
    let side = Side {
        columns: &columns,
        at: &[0],
    };
    let keys = Keys::new([(Type::of(701), Direction::ASC)], &account).unwrap();
    assert!(keys.same((side, 0), (side, 1)).unwrap());
    let hashes = hashes(&keys, side, 2);
    assert_eq!(hashes[0], hashes[1]);
}

/// A constant's one cell is every row's, and the hash of numbers in a row fills a table evenly
/// by its lowest bits and by its highest.
#[test]
fn hashes_are_spread() {
    const TABLE: usize = 1 << 12;
    let account = account();
    let mut columns =
        [Kind::Int4, Kind::Int4].map(|kind| Vector::new(kind, TABLE, &account).unwrap());
    for (row, cell) in columns[0]
        .cells_mut::<i32>()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        *cell = i32::try_from(row).unwrap() * 1024;
    }
    let one = values::vector(Kind::Int4, &[Value::Int(0)], &account).unwrap();
    let constant = [one.into_constant().unwrap()];
    let int = (Type::of(23), Direction::ASC);
    let keys = Keys::new([int], &account).unwrap();
    let side = |at| Side {
        columns: &columns,
        at,
    };
    let zeros = hashes(&keys, side(&[1]), TABLE);
    let of = Side {
        columns: &constant,
        at: &[0],
    };
    assert_eq!(hashes(&keys, of, TABLE), zeros);
    assert_eq!(
        keys.compare((of, 77), (side(&[0]), 0)).unwrap(),
        Ordering::Equal
    );
    for shift in [0, 52] {
        let mut chains = vec![0; TABLE];
        for hash in hashes(&keys, side(&[0]), TABLE) {
            chains[usize::try_from(hash >> shift).unwrap() % TABLE] += 1;
        }
        assert!(
            chains.iter().max().unwrap() < &12,
            "{:?}",
            chains.iter().max()
        );
    }
    // The keys' places count: (0, 1024) is not (1024, 0).
    let two = Keys::new([int, int], &account).unwrap();
    let (a, b) = (
        hashes(&two, side(&[0, 1]), 2),
        hashes(&two, side(&[1, 0]), 2),
    );
    assert!(a[0] == b[0] && a[1] != b[1]);
}

#[test]
fn what_has_no_order_and_what_is_broken() {
    let account = account();
    for oid in [1043, 1082, 1083, 1114, 1184, 1015, 1187] {
        assert!(Keys::new([(Type::of(oid), Direction::ASC)], &account).is_ok());
    }
    for oid in [3802, 3807, 705] {
        let refused = Keys::new([(Type::of(oid), Direction::ASC)], &account).unwrap_err();
        assert_eq!(refused.parts().sqlstate, "0A000", "{oid}");
    }
    let columns = [Vector::new(Kind::Int4, 1, &account).unwrap()];
    let long = Keys::new([(Type::of(20), Direction::ASC)], &account).unwrap();
    let int = Keys::new([(Type::of(23), Direction::ASC)], &account).unwrap();
    let side = |at| Side {
        columns: &columns,
        at,
    };
    let (here, nowhere) = (side(&[0]), side(&[1]));
    for (keys, side, row) in [(&long, here, 0), (&int, here, 1), (&int, nowhere, 0)] {
        let broken = keys.compare((side, row), (side, row)).unwrap_err();
        assert!(matches!(broken, ExecError::Internal(_)), "{broken}");
        let mut into = List::new(&account);
        let broken = keys.hash(side, row..row + 1, &mut into).unwrap_err();
        assert!(matches!(broken, ExecError::Internal(_)), "{broken}");
    }
}

/// A row that is not there is an error, though the column has a NULL and its list of them would
/// say that this is one more; in an array's elements too.
#[test]
fn a_row_that_is_not_there_is_no_null() {
    let account = account();
    let some = values::vector(Kind::Int4, &[Value::Int(1), Value::Null], &account).unwrap();
    let mut array = Vector::new(Form::Array(Kind::Int4), 2, &account).unwrap();
    array.set_null(0, true).unwrap();
    let shape = Span { start: 0, len: 2 };
    array.set_array(1, &some, shape, &[]).unwrap();
    for (oid, column) in [(23, some), (1007, array)] {
        let keys = Keys::new([(Type::of(oid), Direction::ASC)], &account).unwrap();
        let side = Side {
            columns: &[column],
            at: &[0],
        };
        for there in [0, 1] {
            assert!(keys.compare((side, there), (side, there)).unwrap().is_eq());
            for (a, b) in [(there, 2), (2, there), (2, 3)] {
                let broken = keys.same((side, a), (side, b)).unwrap_err();
                assert!(matches!(broken, ExecError::Internal(_)), "{broken}");
            }
        }
        let broken = keys.has_null(side, 2).unwrap_err();
        assert!(matches!(broken, ExecError::Internal(_)), "{broken}");
        let broken = keys.hash(side, 1..3, &mut List::new(&account)).unwrap_err();
        assert!(matches!(broken, ExecError::Internal(_)), "{broken}");
    }
}

/// An account that refuses its `at`-th charge from now, and each after it.
#[derive(Debug)]
struct Turn {
    below: Arc<Capped>,
    left: AtomicUsize,
}

impl Account for Turn {
    fn charge(&self, bytes: usize) -> Result<(), ExecError> {
        let left = self.left.load(Relaxed);
        if left == 0 {
            return Err(ExecError::OutOfMemory { wanted: bytes });
        }
        self.left.store(left - 1, Relaxed);
        self.below.charge(bytes)
    }

    fn credit(&self, bytes: usize) {
        self.below.credit(bytes);
    }
}

fn texts(store: &RowStore) -> Vec<String> {
    let columns = store.columns().iter();
    columns
        .map(|column| {
            assert_eq!(column.len(), store.len(), "a row without a column");
            let all: Vec<_> = (0..column.len()).map(|row| read(column, row)).collect();
            format!("{all:?}")
        })
        .collect()
}

/// R1 and R3: whichever charge is refused, a batch is there whole or not at all, and can be
/// added again; what the store holds goes back with it.
#[test]
fn a_batch_is_added_whole_or_not_at_all() {
    let mine = account();
    let more = store(64, &mine);
    let batch = Batch::new(ROWS, more.take(0..ROWS, &mine).unwrap()).unwrap();
    let forms = TABLE.map(|n| Type::of(TYPES[n].1).form().unwrap());
    let mut refusals = 0;
    for nulls in [false, true] {
        for at in 0.. {
            let below = Capped::new(1 << 30, None);
            let turn = Arc::new(Turn {
                below: Arc::clone(&below),
                left: AtomicUsize::new(usize::MAX),
            });
            let of: Arc<dyn Account> = Arc::<Turn>::clone(&turn);
            let mut store = RowStore::new(forms, &of).unwrap();
            assert_eq!(
                store
                    .add_rows(more.columns(), [3, 1, 3].into_iter())
                    .unwrap(),
                0..3
            );
            let before = texts(&store);
            let mut add = || {
                if nulls {
                    store.add_nulls(5)
                } else {
                    store.add(&batch)
                }
            };
            turn.left.store(at, Relaxed);
            let first = add();
            turn.left.store(usize::MAX, Relaxed);
            if let Err(refused) = &first {
                assert_eq!(refused.parts().sqlstate, "53200");
                refusals += 1;
                assert_eq!(texts(&store), before, "refused at charge {at}");
                assert_eq!(store.len(), 3);
                let mut add = || {
                    if nulls {
                        store.add_nulls(5)
                    } else {
                        store.add(&batch)
                    }
                };
                assert_eq!(add().unwrap().start, 3);
            }
            let whole = texts(&store);
            if nulls {
                assert_eq!(store.len(), 8);
                let columns = store.columns().iter();
                assert!(columns.clone().all(|c| (3..8).all(|row| c.is_null(row))));
            } else {
                assert_eq!(store.len(), 3 + ROWS);
                for (n, column) in store.columns().iter().enumerate() {
                    let theirs = &more.columns()[n];
                    assert!((0..ROWS).all(|row| read(column, 3 + row) == read(theirs, row)));
                }
            }
            store.truncate(100);
            store.truncate(3);
            assert_eq!(texts(&store), before);
            let held = below.used();
            assert!(held > 0);
            // The room is still there: nothing is asked for.
            turn.left.store(0, Relaxed);
            let again = if nulls {
                store.add_nulls(5)
            } else {
                store.add(&batch)
            };
            again.unwrap();
            assert_eq!((below.used(), texts(&store)), (held, whole));
            // A copy is charged to who takes it, and to nobody when it is refused.
            assert!(store.take(0..3, &of).is_err());
            assert_eq!(
                store.take([2, 0, 2].into_iter(), &mine).unwrap()[0].len(),
                3
            );
            assert_eq!(below.used(), held);
            drop(store);
            assert_eq!(below.used(), 0);
            if first.is_ok() {
                break;
            }
        }
    }
    assert!(refusals > 2 * TABLE.len(), "{refusals}");
}

/// R1 where the last column has had no NULL: it is refused after its cells have grown, at the
/// list that says which are NULL.
#[test]
fn a_last_column_without_a_null_is_cut_back_too() {
    let mut refusals = 0;
    for at in 0.. {
        let turn = Arc::new(Turn {
            below: Capped::new(1 << 30, None),
            left: AtomicUsize::new(usize::MAX),
        });
        let of: Arc<dyn Account> = Arc::<Turn>::clone(&turn);
        let mut store = RowStore::new([Kind::Int4.into(), Kind::Int8.into()], &of).unwrap();
        let mine = account();
        let ints = values::vector(Kind::Int4, &[Value::Int(1); 3], &mine).unwrap();
        let longs = values::vector(Kind::Int8, &[Value::Int8(2); 3], &mine).unwrap();
        store.add_rows(&[ints, longs], 0..3).unwrap();
        let before = texts(&store);
        turn.left.store(at, Relaxed);
        let added = store.add_nulls(4);
        turn.left.store(usize::MAX, Relaxed);
        if added.is_ok() {
            break;
        }
        refusals += 1;
        assert_eq!(texts(&store), before, "refused at charge {at}");
        assert_eq!(store.add_nulls(4).unwrap(), 3..7);
        assert_eq!(texts(&store).concat().matches("Null").count(), 8);
    }
    assert!(refusals >= 4, "{refusals}");
}

/// R3 for what is taken out: each column's bytes are the taker's, and go back with the columns.
#[test]
fn who_takes_rows_pays_for_every_column() {
    let theirs = account();
    let store = store(64, &theirs);
    let taker = Capped::new(1 << 30, None);
    let of: Arc<dyn Account> = Arc::<Capped>::clone(&taker);
    let columns = store.take(0..ROWS, &of).unwrap();
    let held: usize = columns.iter().map(|column| column.charged()).sum();
    assert!(columns.iter().all(|column| column.charged() > ROWS));
    assert_eq!(taker.used(), held + columns.charged());
    drop(columns);
    assert_eq!(taker.used(), 0);
}

#[test]
fn rows_without_a_column_are_counted() {
    let account = account();
    let mut store = RowStore::new([], &account).unwrap();
    let batch = Batch::new(7, List::new(&account)).unwrap();
    assert_eq!(store.add(&batch).unwrap(), 0..7);
    assert_eq!(store.add(&batch.part(2, 3)).unwrap(), 7..10);
    assert!(store.take(0..10, &account).unwrap().is_empty());
    store.truncate(1);
    assert_eq!(store.len(), 1);
    let one = [Vector::new(Kind::Int4, 1, &account).unwrap()];
    let refused = store.add_rows(&one, 0..1).unwrap_err();
    assert!(matches!(refused, ExecError::Internal(_)));
    // Of a wrong form nothing is taken, of no column.
    let mut store = RowStore::new([Kind::Int4.into(), Kind::Bool.into()], &account).unwrap();
    let two = [one[0].charged(), 0].map(|_| Vector::new(Kind::Int4, 1, &account).unwrap());
    assert!(store.add_rows(&two, 0..1).is_err());
    assert!(store.is_empty() && store.columns().iter().all(Vector::is_empty));
}
