//! `nucleus-codec`: the bytes that the row layer puts into the store, which stay for ever
//! (docs/C-T6-rehost.md 3.1 to 3.4, card SQL-1).
//!
//! - [`Value`]: a value's bytes in a row. They keep all that a value shows: the display scale of
//!   a numeric, the fields of an interval, the sign of a float's zero.
//! - [`TableDef`]: a table's definition and its bytes, the rows written under it, and what DDL
//!   makes of it. No DDL rewrites rows: a row is read by the version it was written at.
//! - [`KeyColumn`]: a value's bytes in a key. They compare as the values do, and equal values
//!   have the same ones. The order is the one of `nucleus_exec::keys`.
//!
//! Invariants owned:
//! - **B1, no panic**: whatever the bytes, a decoder ends, after time in proportion to their
//!   length, with a value or with [`CodecError::Corrupt`] (XX001).
//! - **B2, one form**: a definition or a key that decodes is encoded again to the same bytes.
//!   So is a row that has every column of its definition and its version.
//! - **B3, nothing half written**: an encoder that refuses leaves `out` as it was.
//!
//! `#[inline]` stands where a scan of another crate passes for each value: a quarter of its time.
//!
//! The formats are docs/C-T6-rehost.md's (3.1 to 3.4), and for keys
//! nucleus/v2/docs/C-Q3s-types-ordering.md's (2 to 7).
#![forbid(unsafe_code)]
#![deny(clippy::indexing_slicing)]

mod bytes;
mod def;
mod error;
mod jsonb;
mod key;
mod row;
mod types;
mod value;

pub use def::{Column, MAX_COLUMNS, NewColumn, TableDef};
pub use error::CodecError;
pub use jsonb::Jsonb;
pub use key::{KeyColumn, KeyReader, read_rowid_key, rowid_key};
pub use row::{Datum, Field, ROW_LIMIT, RowReader, Stored, ToastPointer, unique_id};
pub use types::{Declared, Scalar, Type};
pub use value::{Array, Decimal, Dimension, Elements, Interval, Numeric, Value, encode_array};
