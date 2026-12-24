//! Contexts, vectors from literals and their text.

use std::sync::Arc;

use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::vector::Data;
use nucleus_exec::{Batch, Context, ExecError, Kind, Vector};

/// A context with an account of `cap` bytes.
pub fn context(cap: usize, batch_rows: usize) -> (Context, Arc<Capped>) {
    let account = Capped::new(cap, None);
    let mut cx = Context::new(Arc::<Capped>::clone(&account));
    cx.batch_rows = batch_rows;
    (cx, account)
}

/// A value of a test's table.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Value {
    /// NULL.
    Null,
    /// An int4.
    Int(i32),
    /// A bool.
    Bool(bool),
    /// A text.
    Text(&'static str),
}

/// A column of these values.
pub fn vector(
    kind: Kind,
    values: &[Value],
    account: &Arc<dyn Account>,
) -> Result<Vector, ExecError> {
    let mut vector = Vector::new(kind, values.len(), account)?;
    for (row, value) in values.iter().enumerate() {
        match value {
            Value::Null => vector.set_null(row, true)?,
            Value::Int(value) => vector.cells_mut::<i32>()?[row] = *value,
            Value::Bool(value) => vector.cells_mut::<bool>()?[row] = *value,
            Value::Text(value) => vector.set_bytes(row, value.as_bytes())?,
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

/// A value as `psql -At` prints it, NULL as `NULL`.
pub fn text(vector: &Vector, row: usize) -> String {
    if vector.is_null(row) {
        return "NULL".to_owned();
    }
    let at = row * vector.stride();
    match vector.data() {
        Data::Bool(cells) => if cells[at] { "t" } else { "f" }.to_owned(),
        Data::Int4(cells) => cells[at].to_string(),
        Data::Bytes(_) => String::from_utf8(vector.get_bytes(row).unwrap().to_vec()).unwrap(),
        other => panic!("no text for {other:?}"),
    }
}
