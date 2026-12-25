//! Contexts, vectors from literals and their text.

use std::fmt::Write;
use std::sync::Arc;

use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::vector::{Data, Interval, Num, Span};
use nucleus_exec::{Batch, Context, ExecError, Form, Vector};

/// A context with an account of `cap` bytes.
pub fn context(cap: usize, batch_rows: usize) -> (Context, Arc<Capped>) {
    let account = Capped::new(cap, None);
    let mut cx = Context::new(Arc::<Capped>::clone(&account));
    cx.batch_rows = batch_rows;
    (cx, account)
}

/// A value of a test's table, one for each form a vector has.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Value {
    /// NULL.
    Null,
    /// An int4.
    Int(i32),
    /// A bool.
    Bool(bool),
    /// A text, or the bytes of another type of this form that are UTF-8.
    Text(&'static str),
    /// The bytes of a bytea or a jsonb.
    Bytes(&'static [u8]),
    /// An int2.
    Int2(i16),
    /// An int8.
    Int8(i64),
    /// A float4.
    Float4(f32),
    /// A float8.
    Float8(f64),
    /// A numeric that has no bytes in the heap.
    Num(Num),
    /// The bytes of one that has: [`Num::Big`].
    Big(&'static [u8]),
    /// An interval.
    Interval(Interval),
    /// A uuid.
    Uuid([u8; 16]),
    /// An array of one dimension with lower bound 1, or an empty one.
    Array(&'static [Value]),
}

/// A column of these values.
pub fn vector(
    form: impl Into<Form>,
    values: &[Value],
    account: &Arc<dyn Account>,
) -> Result<Vector, ExecError> {
    let mut vector = Vector::new(form, values.len(), account)?;
    for (row, value) in values.iter().enumerate() {
        match value {
            Value::Null => vector.set_null(row, true)?,
            Value::Int(value) => vector.cells_mut::<i32>()?[row] = *value,
            Value::Bool(value) => vector.cells_mut::<bool>()?[row] = *value,
            Value::Text(value) => vector.set_bytes(row, value.as_bytes())?,
            Value::Bytes(value) => vector.set_bytes(row, value)?,
            Value::Int2(value) => vector.cells_mut::<i16>()?[row] = *value,
            Value::Int8(value) => vector.cells_mut::<i64>()?[row] = *value,
            Value::Float4(value) => vector.cells_mut::<f32>()?[row] = *value,
            Value::Float8(value) => vector.cells_mut::<f64>()?[row] = *value,
            Value::Num(Num::Big(_)) => panic!("a numeric with bytes is a Value::Big"),
            Value::Num(value) => vector.cells_mut::<Num>()?[row] = *value,
            Value::Big(value) => {
                let span = vector.store(value)?;
                vector.cells_mut::<Num>()?[row] = Num::Big(span);
            }
            Value::Interval(value) => vector.cells_mut::<Interval>()?[row] = *value,
            Value::Uuid(value) => vector.cells_mut::<[u8; 16]>()?[row] = *value,
            Value::Array(values) => {
                let Form::Array(kind) = vector.form() else {
                    panic!("an array in a vector of {:?}", vector.form())
                };
                let elements = self::vector(kind, values, account)?;
                let len = u32::try_from(values.len()).unwrap();
                vector.set_array(row, &elements, Span { start: 0, len }, b"")?;
            }
        }
    }
    Ok(vector)
}

/// These things as a list that an account of its own pays for.
pub fn list<T>(items: Vec<T>) -> Result<List<T>, ExecError> {
    let account: Arc<dyn Account> = Capped::new(1 << 30, None);
    List::of(items, &account)
}

/// The rows `rows` of a batch of these columns, which are of one length: all of them for
/// `None`.
pub fn batch(columns: Vec<Arc<Vector>>, rows: Option<&[u16]>) -> Result<Batch, ExecError> {
    let len = columns.first().map_or(0, |column| column.len());
    let batch = Batch::new(len, list(columns)?)?;
    match rows {
        Some(rows) => batch.select(list(rows.to_vec())?),
        None => Ok(batch),
    }
}

/// A value for a test to compare, NULL as `NULL`: no two that differ look alike. bool, the
/// integers, text, uuid and a numeric without bytes are as `psql -At` prints them. The others
/// are in words of this file's own, for PG's need the type and the session, and are the type's
/// output function's to give.
pub fn text(vector: &Vector, row: usize) -> String {
    if vector.is_null(row) {
        return "NULL".to_owned();
    }
    let at = row * vector.stride();
    match vector.data() {
        Data::Bool(cells) => if cells[at] { "t" } else { "f" }.to_owned(),
        Data::Int2(cells) => cells[at].to_string(),
        Data::Int4(cells) => cells[at].to_string(),
        Data::Int8(cells) => cells[at].to_string(),
        Data::Float4(cells) => cells[at].to_string(),
        Data::Float8(cells) => cells[at].to_string(),
        Data::Numeric(cells) => match cells[at] {
            Num::Small { digits, scale } => decimal(digits, usize::from(scale)),
            Num::Big(span) => format!("big {}", hex(vector.bytes(span).unwrap())),
            other => format!("{other:?}"),
        },
        Data::Interval(cells) => {
            let of = cells[at];
            format!("{} mons {} days {} us", of.months, of.days, of.micros)
        }
        Data::Uuid(cells) => {
            let hex = hex(&cells[at]);
            let part = |from: usize, to: usize| &hex[from..to];
            [
                part(0, 8),
                part(8, 12),
                part(12, 16),
                part(16, 20),
                part(20, 32),
            ]
            .join("-")
        }
        Data::Bytes(_) => {
            let bytes = vector.get_bytes(row).unwrap();
            let text = std::str::from_utf8(bytes);
            text.map_or_else(|_| format!("\\x{}", hex(bytes)), str::to_owned)
        }
        Data::Array(cells, elements) => {
            let of = cells[at].elements;
            let all = of.start as usize..(of.start + of.len) as usize;
            let all: Vec<String> = all.map(|at| text(elements, at)).collect();
            let shape = vector.bytes(cells[at].shape).unwrap();
            let shape = if shape.is_empty() {
                String::new()
            } else {
                format!("{}=", hex(shape))
            };
            format!("{shape}{{{}}}", all.join(","))
        }
        other => panic!("no text for {other:?}"),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut hex, byte| {
        write!(hex, "{byte:02x}").unwrap();
        hex
    })
}

fn decimal(digits: i64, scale: usize) -> String {
    let sign = if digits < 0 { "-" } else { "" };
    let mut all = format!("{:0>1$}", digits.unsigned_abs(), scale + 1);
    if scale > 0 {
        all.insert(all.len() - scale, '.');
    }
    format!("{sign}{all}")
}
