//! What the tests of this crate share: values made without chance, and the notation that
//! `golden/*.tsv` writes them in, so that a test makes the value itself and has only the bytes
//! from the file.
//!
//! bool `t` `f`; integers and times as numbers; floats as their bits in hex; numeric `NaN`
//! `inf` `-inf` `-150:2` for -1.50; text, bytea and uuid in hex; interval `months/days/micros`;
//! jsonb `n` `t` `f` `#150:2` `"hex` `[a,b]` `{hex=a,hex=b}`; arrays `2@1*3@0|a;b;N;…`.
//! A type is its name, `[]` for the array, `#n` for a modifier, `~n` for a collation.
#![allow(dead_code)]

use std::collections::BTreeMap;

use nucleus_codec::{
    Array, CodecError, Datum, Decimal, Declared, Dimension, Interval, NewColumn, Numeric, Scalar,
    Stored, TableDef, ToastPointer, Type, Value, encode_array, unique_id,
};

pub const SCALARS: [(Scalar, &str); 17] = [
    (Scalar::Bool, "bool"),
    (Scalar::Int2, "int2"),
    (Scalar::Int4, "int4"),
    (Scalar::Int8, "int8"),
    (Scalar::Float4, "float4"),
    (Scalar::Float8, "float8"),
    (Scalar::Numeric, "numeric"),
    (Scalar::Text, "text"),
    (Scalar::Bpchar, "bpchar"),
    (Scalar::Bytea, "bytea"),
    (Scalar::Date, "date"),
    (Scalar::Time, "time"),
    (Scalar::Timestamp, "timestamp"),
    (Scalar::TimestampTz, "timestamptz"),
    (Scalar::Interval, "interval"),
    (Scalar::Uuid, "uuid"),
    (Scalar::Jsonb, "jsonb"),
];

/// Every type there is.
pub fn types() -> impl Iterator<Item = Type> {
    let scalars = SCALARS.iter().map(|(scalar, _)| *scalar);
    scalars.flat_map(|scalar| [Type::from(scalar), Type::array(scalar)])
}

/// The type of a column.
pub fn declared(name: &str) -> Declared {
    let (name, collation) = name.split_once('~').unwrap_or((name, ""));
    let (name, typmod) = name.split_once('#').unwrap_or((name, "-1"));
    let (name, array) = name.strip_suffix("[]").map_or((name, false), |n| (n, true));
    let known = SCALARS.iter().find(|(_, known)| *known == name);
    let ty = known.map_or(Scalar::Text, |known| known.0);
    let own = Type { scalar: ty, array };
    let oid = match (name, array) {
        ("varchar", false) => 1043,
        ("varchar", true) => 1015,
        _ => oid(own),
    };
    let collates = matches!(ty, Scalar::Text | Scalar::Bpchar);
    let collation = match collation {
        "" if collates => 100,
        "" => 0,
        other => other.parse().unwrap(),
    };
    let declared = Declared::new(oid, typmod.parse().unwrap(), collation).unwrap();
    assert_eq!(declared.ty(), own, "{name}");
    declared
}

pub fn ty(name: &str) -> Type {
    declared(name).ty()
}

/// Its OID; text's for text and varchar.
pub fn oid(ty: Type) -> u32 {
    let mut oids = (0..5000).filter(|oid| Type::of(*oid) == Some(ty));
    oids.next().unwrap()
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn unhex(text: &str) -> Vec<u8> {
    let digits = text.as_bytes().chunks(2);
    digits
        .map(|two| u8::from_str_radix(std::str::from_utf8(two).unwrap(), 16).unwrap())
        .collect()
}

/// The bytes that a value in the notation has in a row.
pub fn row_bytes(ty: Type, text: &str) -> Vec<u8> {
    let mut out = Vec::new();
    if ty.array {
        let (shape, elements) = text.split_once('|').unwrap();
        let shape: Vec<Dimension> = shape
            .split('*')
            .filter(|one| !one.is_empty())
            .map(|one| {
                let (len, lower) = one.split_once('@').unwrap();
                Dimension {
                    len: len.parse().unwrap(),
                    lower: lower.parse().unwrap(),
                }
            })
            .collect();
        let elements = elements.split(';').filter(|_| !shape.is_empty());
        let elements: Vec<Option<Vec<u8>>> = elements
            .map(|one| (one != "N").then(|| row_bytes(ty.scalar.into(), one)))
            .collect();
        let values = elements.iter().map(|one| {
            let bytes = one.as_ref()?;
            Some(Value::decode(ty.scalar, bytes).unwrap())
        });
        encode_array(ty.scalar, &shape, values, &mut out).unwrap();
        return out;
    }
    let mut pairs = Vec::new();
    let bytes;
    let value = match ty.scalar {
        Scalar::Bool => Value::Bool(text == "t"),
        Scalar::Int2 => Value::Int2(text.parse().unwrap()),
        Scalar::Int4 => Value::Int4(text.parse().unwrap()),
        Scalar::Int8 => Value::Int8(text.parse().unwrap()),
        Scalar::Date => Value::Date(text.parse().unwrap()),
        Scalar::Time => Value::Time(text.parse().unwrap()),
        Scalar::Timestamp => Value::Timestamp(text.parse().unwrap()),
        Scalar::TimestampTz => Value::TimestampTz(text.parse().unwrap()),
        Scalar::Float4 => Value::Float4(f32::from_bits(u32::from_str_radix(text, 16).unwrap())),
        Scalar::Float8 => Value::Float8(f64::from_bits(u64::from_str_radix(text, 16).unwrap())),
        Scalar::Numeric => Value::Numeric(match text {
            "NaN" => Numeric::NaN,
            "inf" => Numeric::Infinity,
            "-inf" => Numeric::NegInfinity,
            _ => Numeric::Finite(decimal(text, &mut pairs)),
        }),
        Scalar::Text => {
            bytes = unhex(text);
            Value::Text(std::str::from_utf8(&bytes).unwrap())
        }
        Scalar::Bpchar => {
            bytes = unhex(text);
            Value::Bpchar(std::str::from_utf8(&bytes).unwrap())
        }
        Scalar::Bytea => {
            bytes = unhex(text);
            Value::Bytea(&bytes)
        }
        Scalar::Uuid => Value::Uuid(unhex(text).try_into().unwrap()),
        Scalar::Interval => {
            let mut parts = text.split('/');
            let mut part = || parts.next().unwrap();
            Value::Interval(Interval {
                months: part().parse().unwrap(),
                days: part().parse().unwrap(),
                micros: part().parse().unwrap(),
            })
        }
        Scalar::Jsonb => {
            let (node, rest) = json(text);
            assert_eq!(rest, "");
            return [vec![1], node].concat();
        }
    };
    value.encode(ty, &mut out).unwrap();
    out
}

fn decimal<'b>(text: &str, pairs: &'b mut Vec<u8>) -> Decimal<'b> {
    let (digits, scale) = text.split_once(':').unwrap();
    let digits = digits.strip_prefix('-').unwrap_or(digits);
    let digits: Vec<u8> = digits.bytes().map(|digit| digit - b'0').collect();
    let negative = text.starts_with('-');
    Decimal::of_digits(negative, scale.parse().unwrap(), &digits, pairs).unwrap()
}

/// `len(x)` of docs/C-T6-rehost.md 3.1, by hand.
fn length(len: usize) -> Vec<u8> {
    match u8::try_from(len) {
        Ok(len) if len <= 252 => vec![len],
        _ => [&[0xFD], &u16::try_from(len).unwrap().to_be_bytes()[..]].concat(),
    }
}

/// The bytes of a node as docs/C-T6-rehost.md 3.1 says, by hand, and what follows it. An input
/// function's work is done too: the keys in their order, the last of those that are the same.
fn json(text: &str) -> (Vec<u8>, &str) {
    let end = text.find([',', ']', '}', '=']).unwrap_or(text.len());
    let (word, rest) = text.split_at(end);
    let sized = |bytes: Vec<u8>| [length(bytes.len()), bytes].concat();
    let node = match text.as_bytes()[0] {
        b'n' => vec![0],
        b'f' => vec![1],
        b't' => vec![2],
        b'#' => [
            vec![3],
            sized(row_bytes(Scalar::Numeric.into(), &word[1..])),
        ]
        .concat(),
        b'"' => [vec![4], sized(unhex(&word[1..]))].concat(),
        open => {
            let mut left = &text[1..];
            let (mut elements, mut pairs) = (Vec::new(), BTreeMap::new());
            while !left.starts_with([']', '}']) {
                left = left.strip_prefix(',').unwrap_or(left);
                if open == b'[' {
                    let (node, rest) = json(left);
                    elements.push(node);
                    left = rest;
                } else {
                    let (key, value) = left.split_once('=').unwrap();
                    let (node, rest) = json(value);
                    pairs.insert((key.len(), unhex(key)), node);
                    left = rest;
                }
            }
            let count = length(elements.len() + pairs.len());
            let pairs = pairs.into_iter();
            elements.extend(pairs.map(|((_, key), node)| [sized(key), node].concat()));
            let tag = if open == b'[' { 5 } else { 6 };
            return ([vec![tag], count, elements.concat()].concat(), &left[1..]);
        }
    };
    (node, rest)
}

/// A value of a row in the notation: `N`, `@id/len` for one outside, or a value.
pub fn datum<'b>(ty: Type, text: &str, bytes: &'b mut Vec<u8>) -> Option<Datum<'b>> {
    if text == "N" {
        return None;
    }
    if let Some(pointer) = text.strip_prefix('@') {
        let parts: Vec<&str> = pointer.split('/').collect();
        return Some(Datum::Toast(ToastPointer {
            id: unhex(parts[0]).try_into().unwrap(),
            len: parts[1].parse().unwrap(),
        }));
    }
    *bytes = row_bytes(ty, text);
    Some(Datum::Inline(Value::decode(ty, bytes).unwrap()))
}

/// Numbers that look like chance and are the same in every run.
pub struct Dice(pub u64);

impl Dice {
    pub fn below(&mut self, end: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % end
    }

    pub fn one_of<T: Copy>(&mut self, all: &[T]) -> T {
        all[usize::try_from(self.below(all.len() as u64)).unwrap()]
    }

    /// Any number of `bits` bits, an end of them or one near 0.
    fn number(&mut self, bits: u32) -> i64 {
        let most = i64::MAX >> (64 - bits);
        match self.below(4) {
            0 => self.one_of(&[-most - 1, -most, most - 1, most, 255, 256, -256, -257]),
            1 => self.below(u64::MAX).cast_signed() >> (64 - bits),
            _ => self.one_of(&[-3, -2, -1, 0, 1, 2, 3]),
        }
    }

    fn bytes(&mut self, of: &[&str]) -> String {
        let long = if self.below(20) == 0 { 40 } else { 5 };
        (0..self.below(long)).map(|_| self.one_of(of)).collect()
    }

    fn finite(&mut self) -> String {
        let sign = self.one_of(&["", "", "-"]);
        let whole = match self.below(5) {
            0 => (0..self.below(45))
                .map(|_| self.one_of(&["0", "1", "5", "9"]))
                .collect(),
            _ => self
                .one_of(&[
                    "",
                    "0",
                    "1",
                    "10",
                    "12",
                    "9",
                    "99",
                    "101",
                    "009",
                    "123456789",
                ])
                .to_owned(),
        };
        // Zeros at the end with as much more scale: the same value again.
        let zeros = self.one_of(&[0, 0, 1, 2, 17]);
        let scale = self.one_of(&[0, 0, 1, 2, 3, 20]) + zeros;
        format!("{sign}{whole}{}:{scale}", "0".repeat(zeros))
    }

    fn json(&mut self, depth: u64) -> String {
        let keys = ["", "61", "62", "c3a9", "6161", "6163", "00"];
        match self.below(if depth > 3 { 5 } else { 9 }) {
            0 => "n".to_owned(),
            1 => "t".to_owned(),
            2 => "f".to_owned(),
            3 => format!("#{}", self.finite()),
            4 => format!("\"{}", self.bytes(&keys[1..])),
            kind => {
                let count = self.below(4);
                let some = (0..count).map(|_| {
                    let node = self.json(depth + 1);
                    if kind < 7 {
                        node
                    } else {
                        format!("{}={node}", self.one_of(&keys))
                    }
                });
                let some = some.collect::<Vec<_>>().join(",");
                if kind < 7 {
                    format!("[{some}]")
                } else {
                    format!("{{{some}}}")
                }
            }
        }
    }

    /// A value of this type in the notation: many are the same, and many nearly.
    pub fn value(&mut self, ty: Type) -> String {
        if ty.array {
            let shapes = [
                "",
                "1@1",
                "2@1",
                "2@0",
                "3@1",
                "1@1*2@1",
                "2@1*1@1",
                "2@1*1@-5",
                "9@1",
                "2@2147483646",
                "1@1*1@1*1@1*1@1*1@1*2@1",
            ];
            let shape = self.one_of(&shapes);
            let lengths = shape.split('*').filter_map(|one| one.split_once('@'));
            let count: u64 = lengths
                .map(|(len, _)| len.parse::<u64>().unwrap())
                .product();
            let count = if shape.is_empty() { 0 } else { count };
            // Few elements, so that arrays differ by their shapes and their lengths too.
            let few = [
                Dice(1).value(ty.scalar.into()),
                Dice(5).value(ty.scalar.into()),
            ];
            let elements = (0..count).map(|_| match self.below(6) {
                0 => "N".to_owned(),
                1 => self.value(ty.scalar.into()),
                n => few[usize::try_from(n % 2).unwrap()].clone(),
            });
            let elements = elements.collect::<Vec<_>>().join(";");
            return format!("{shape}|{elements}");
        }
        match ty.scalar {
            Scalar::Bool => self.one_of(&["t", "f"]).to_owned(),
            Scalar::Int2 => self.number(16).to_string(),
            Scalar::Int4 | Scalar::Date => self.number(32).to_string(),
            Scalar::Int8 | Scalar::Timestamp | Scalar::TimestampTz => self.number(64).to_string(),
            Scalar::Time => match self.below(2) {
                0 => self
                    .one_of(&[0_i64, 1, 255, 86_399_999_999, 86_400_000_000])
                    .to_string(),
                _ => self.below(86_400_000_001).to_string(),
            },
            Scalar::Float4 => {
                let some = [
                    0.0,
                    -0.0,
                    f32::NAN,
                    -f32::NAN,
                    f32::INFINITY,
                    f32::NEG_INFINITY,
                    1.5,
                    -1.5,
                    f32::MIN_POSITIVE,
                    f32::MAX,
                    f32::MIN,
                ];
                let bits = match self.below(3) {
                    0 => u32::try_from(self.below(1 << 32)).unwrap(),
                    _ => self.one_of(&some).to_bits(),
                };
                format!("{bits:08x}")
            }
            Scalar::Float8 => {
                let some = [
                    0.0,
                    -0.0,
                    f64::NAN,
                    -f64::NAN,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    1.5,
                    -1.5,
                    f64::MIN_POSITIVE,
                    f64::MAX,
                    f64::MIN,
                    f64::from_bits(1),
                ];
                let bits = match self.below(3) {
                    0 => self.below(u64::MAX),
                    _ => self.one_of(&some).to_bits(),
                };
                format!("{bits:016x}")
            }
            Scalar::Numeric => match self.below(8) {
                0 => self.one_of(&["NaN", "inf", "-inf"]).to_owned(),
                _ => self.finite(),
            },
            Scalar::Text | Scalar::Bpchar => {
                self.bytes(&["61", "62", "42", "c3a9", "20", "7e", "e697a5", "00", "01"])
            }
            Scalar::Bytea => self.bytes(&["00", "01", "7f", "80", "ff"]),
            Scalar::Interval => {
                if self.below(12) == 0 {
                    let ends = [
                        "2147483647/2147483647/9223372036854775807",
                        "-2147483648/-2147483648/-9223372036854775808",
                    ];
                    return self.one_of(&ends).to_owned();
                }
                let days = self.number(32).clamp(-1 << 31, (1 << 31) - 1);
                let days = self.one_of(&[0, 1, -1, 30, 60, days]);
                let day = self.one_of(&[1, 86_400_000_000]);
                let micros = self.number(64);
                let micros = self.one_of(&[0, 1, -1, day, 30 * day, micros]);
                format!("{}/{days}/{micros}", self.number(32))
            }
            Scalar::Uuid => {
                let mut value = [0; 16];
                value[usize::try_from(self.below(16)).unwrap()] = self.one_of(&[1, 127, 128, 255]);
                hex(&value)
            }
            Scalar::Jsonb => self.json(0),
        }
    }
}

/// The array of a value that is one.
pub fn array_of<'a>(value: &Value<'a>) -> Array<'a> {
    match value {
        Value::Array(array) => *array,
        other => panic!("{other:?} is no array"),
    }
}

/// What one DDL of a chain makes of a definition: `create a:int4! b:text pk=1`,
/// `add c int4 ! 5` (`-` for a column that may be NULL, and no value for no default), `drop 2`,
/// `set 2`, `unset 2`.
pub fn apply(def: Option<&TableDef>, op: &str) -> Result<TableDef, CodecError> {
    let words: Vec<&str> = op.split(' ').collect();
    let number = || words[1].parse().unwrap();
    let new = |name: &str, of: &str, not_null| NewColumn {
        name: name.to_owned(),
        ty: declared(of),
        not_null,
    };
    let Some(def) = def else {
        assert_eq!(words[0], "create");
        let (mut columns, mut key) = (Vec::new(), Vec::new());
        for word in &words[1..] {
            if let Some(numbers) = word.strip_prefix("pk=") {
                key = numbers.split(',').map(|one| one.parse().unwrap()).collect();
            } else {
                let (name, of) = word.split_once(':').unwrap();
                columns.push(new(name, of.trim_end_matches('!'), of.ends_with('!')));
            }
        }
        return TableDef::create(columns, key);
    };
    match words[0] {
        "add" => {
            let bytes = words.get(4).map(|text| row_bytes(ty(words[2]), text));
            let missing = bytes
                .as_ref()
                .map(|b| Value::decode(ty(words[2]), b).unwrap());
            def.add_column(new(words[1], words[2], words[3] == "!"), missing.as_ref())
        }
        "drop" => def.drop_column(number()),
        "set" => def.set_not_null(number(), true),
        "unset" => def.set_not_null(number(), false),
        other => panic!("{other}"),
    }
}

/// The definitions that a chain goes through, `ddl` being its DDLs with ` / ` between them.
pub fn chain(ddl: &str) -> Vec<TableDef> {
    let mut defs: Vec<TableDef> = Vec::new();
    for op in ddl.split(" / ") {
        defs.push(apply(defs.last(), op).unwrap());
    }
    defs
}

/// Encode a row of these values, in the notation with a space between them.
pub fn encode_row(def: &TableDef, values: &str) -> Result<Vec<u8>, CodecError> {
    let types: Vec<Type> = def.live_columns().map(|(_, column)| column.ty()).collect();
    let mut buffers = vec![Vec::new(); types.len()];
    let datums = types.iter().zip(values.split(' ')).zip(&mut buffers);
    let datums: Vec<_> = datums
        .map(|((ty, text), bytes)| datum(*ty, text, bytes))
        .collect();
    let mut out = Vec::new();
    def.encode_row(&datums, &mut out).map(|()| out)
}

/// What a row shows under a definition: for each column that is there `N`, `=` and its value's
/// bytes, or `@id/len`; and `XX001` for one that is damaged. Every value is decoded.
pub fn show_row(def: &TableDef, row: &[u8]) -> String {
    let read = || -> Result<String, CodecError> {
        let mut reader = def.read_row(row)?;
        let mut shown = Vec::new();
        while let Some(field) = reader.next_field()? {
            assert_eq!(def.columns()[usize::from(field.number) - 1], *field.column);
            shown.push(match field.stored {
                None => "N".to_owned(),
                Some(Stored::Toast(ToastPointer { id, len })) => format!("@{}/{len}", hex(&id)),
                Some(Stored::Inline(bytes)) => {
                    Value::decode(field.column.ty(), bytes)?;
                    format!("={}", hex(bytes))
                }
            });
        }
        Ok(shown.join(" "))
    };
    read().unwrap_or_else(|error| error.sqlstate().to_owned())
}

impl Dice {
    /// A chain of DDLs, of which each can be done.
    pub fn ddl(&mut self) -> String {
        let all: Vec<String> = SCALARS
            .iter()
            .flat_map(|(_, name)| [(*name).to_owned(), (*name).to_owned(), format!("{name}[]")])
            .chain(["varchar#24", "numeric#786438", "text[]~950"].map(str::to_owned))
            .collect();
        let all: Vec<&str> = all.iter().map(String::as_str).collect();
        let most = self.one_of(&[5, 5, 5, 5, 5, 20]);
        let count = self.below(most);
        let mut words = vec!["create".to_owned()];
        for n in 0..count {
            words.push(format!(
                "c{n}:{}{}",
                self.one_of(&all),
                self.one_of(&["", "!"])
            ));
        }
        if count > 1 && self.below(2) == 0 {
            words.push(self.one_of(&["pk=1", "pk=2", "pk=2,1"]).to_owned());
        }
        let mut ops = vec![words.join(" ")];
        let mut def = apply(None, &ops[0]).unwrap();
        for n in 0..self.below(7) {
            let number = self.below(def.columns().len() as u64 + 1);
            let op = match self.below(6) {
                0 => format!("drop {number}"),
                1 | 2 => format!("set {number}"),
                3 => format!("unset {number}"),
                _ => {
                    let (of, bound) = (self.one_of(&all), self.one_of(&["!", "-"]));
                    let value = self.value(ty(of));
                    let missing = self.below(2) == 0;
                    let missing = if missing {
                        format!(" {value}")
                    } else {
                        String::new()
                    };
                    format!("add a{n} {of} {bound}{missing}")
                }
            };
            if let Ok(next) = apply(Some(&def), &op) {
                def = next;
                ops.push(op);
            }
        }
        ops.join(" / ")
    }

    /// The values of a row. `planted` has a NULL here and there where none may be.
    pub fn row(&mut self, def: &TableDef, planted: bool) -> String {
        let values = def.live_columns().map(|(_, column)| {
            let may = planted || !column.not_null();
            match self.below(8) {
                0 | 1 if may => "N".to_owned(),
                2 if column.ty().width().is_none() => {
                    let id = unique_id(1, self.below(1000), 2, 3);
                    format!("@{}/{}", hex(&id), 1 + self.below((1 << 32) - 1))
                }
                _ => self.value(column.ty()),
            }
        });
        values.collect::<Vec<_>>().join(" ")
    }
}
