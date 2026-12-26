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

/// A value as it stands in a vector, for the kit to compare one answer with another: two are
/// equal when their forms are, both are NULL or neither, and so is what they hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Got {
    form: Form,
    cell: Cell,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Cell {
    Null,
    /// One without bytes in the heap, in words of which each value has its own.
    Fixed(String),
    Bytes(Vec<u8>),
    Big(Vec<u8>),
    Array(Vec<u8>, Vec<Got>),
}

/// The value of a row.
pub fn read(vector: &Vector, row: usize) -> Got {
    let form = vector.form();
    if vector.is_null(row) {
        let cell = Cell::Null;
        return Got { form, cell };
    }
    let at = row * vector.stride();
    let bytes = |span: Span| vector.bytes(span).unwrap().to_vec();
    let cell = match vector.data() {
        Data::Bool(cells) => Cell::Fixed(if cells[at] { "t" } else { "f" }.to_owned()),
        Data::Int2(cells) => Cell::Fixed(cells[at].to_string()),
        Data::Int4(cells) => Cell::Fixed(cells[at].to_string()),
        Data::Int8(cells) => Cell::Fixed(cells[at].to_string()),
        Data::Float4(cells) => Cell::Fixed(cells[at].to_string()),
        Data::Float8(cells) => Cell::Fixed(cells[at].to_string()),
        Data::Numeric(cells) => match cells[at] {
            Num::Small { digits, scale } => Cell::Fixed(decimal(digits, usize::from(scale))),
            Num::Big(span) => Cell::Big(bytes(span)),
            other => Cell::Fixed(format!("{other:?}")),
        },
        Data::Interval(cells) => {
            let of = cells[at];
            Cell::Fixed(format!(
                "{} mons {} days {} us",
                of.months, of.days, of.micros
            ))
        }
        Data::Uuid(cells) => {
            let hex = hex(&cells[at]);
            let part = |from: usize, to: usize| &hex[from..to];
            let parts = [
                part(0, 8),
                part(8, 12),
                part(12, 16),
                part(16, 20),
                part(20, 32),
            ];
            Cell::Fixed(parts.join("-"))
        }
        Data::Bytes(cells) => Cell::Bytes(bytes(cells[at])),
        Data::Array(cells, elements) => {
            let of = cells[at].elements;
            let all = of.start as usize..(of.start + of.len) as usize;
            let all = all.map(|at| read(elements, at)).collect();
            Cell::Array(bytes(cells[at].shape), all)
        }
        other => panic!("no text for {other:?}"),
    };
    Got { form, cell }
}

/// The text of a value: bool, the integers, text, uuid and a numeric without bytes as
/// `psql -At` prints them, NULL as `NULL`, and an array of one dimension with lower bound 1 as
/// `array_out` of 17.11 puts its elements' texts together. The others, an array of any
/// other shape among them, are in words of this file's own, for PG's need the type and the session, and are the type's output function's to
/// give.
///
/// As in `psql`, two values may look alike: the text `NULL` and a NULL that is no element, and
/// bytes that are no UTF-8 and the text of their digits. What must tell these apart compares
/// [`Got`]s.
impl std::fmt::Display for Got {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.cell {
            Cell::Null => f.write_str("NULL"),
            Cell::Fixed(words) => f.write_str(words),
            Cell::Big(bytes) => write!(f, "big {}", hex(bytes)),
            Cell::Bytes(bytes) => match std::str::from_utf8(bytes) {
                Ok(text) => f.write_str(text),
                Err(_) => write!(f, "\\x{}", hex(bytes)),
            },
            Cell::Array(shape, elements) => {
                if !shape.is_empty() {
                    write!(f, "{}=", hex(shape))?;
                }
                let all: Vec<String> = elements.iter().map(Got::element).collect();
                write!(f, "{{{}}}", all.join(","))
            }
        }
    }
}

impl Got {
    /// As an array's element: in quotes when the text would else read as something other than
    /// itself, by the rules of `array_out`.
    fn element(&self) -> String {
        let text = self.to_string();
        let special = |c: char| matches!(c, '{' | '}' | ',' | '"' | '\\' | ' ' | '\t'..='\r');
        let plain = !text.is_empty() && !text.eq_ignore_ascii_case("null");
        if self.cell == Cell::Null || (plain && !text.contains(special)) {
            return text;
        }
        let escaped = text.replace('\\', "\\\\").replace('"', "\\\"");
        format!("\"{escaped}\"")
    }
}

/// The text of a row's value, as [`Got`] prints it.
pub fn text(vector: &Vector, row: usize) -> String {
    read(vector, row).to_string()
}

/// The text of a numeric that is not NULL as `numeric_out` of 17.11 has it, also of one with bytes,
/// which [`Got`] shows by these.
pub fn numeric_text(vector: &Vector, row: usize) -> String {
    let cell = vector.cells::<Num>().unwrap()[row * vector.stride()];
    let span = match cell {
        Num::Small { digits, scale } => return decimal(digits, usize::from(scale)),
        Num::NegInfinity => return "-Infinity".to_owned(),
        Num::Big(span) => span,
        other => return format!("{other:?}"),
    };
    // The sign, the scale and the count of the digits, and a byte for each.
    let bytes = vector.bytes(span).unwrap();
    let (head, digits) = bytes.split_at(9);
    let scale = u32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
    let digits: String = digits
        .iter()
        .map(|digit| char::from(b'0' + digit))
        .collect();
    let mut all = format!("{digits:0>0$}", scale + 1);
    if scale > 0 {
        all.insert(all.len() - scale, '.');
    }
    format!("{}{all}", if head[0] == 0 { "" } else { "-" })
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
