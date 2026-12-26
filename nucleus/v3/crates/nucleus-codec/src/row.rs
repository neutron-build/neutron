//! Rows (docs/C-T6-rehost.md 3.1 and 3.3).
//!
//! ```text
//! row     = 0x01 len(version) len(columns) null map, datum for each that is not NULL
//! datum   = the value's bytes, of a type of fixed width
//!         | len(n) the value's bytes  |  0xFF 0x01 toast id(20) length(4)
//! ```
//!
//! The definition says which types have a fixed width, so a row is read with one.
//!
//! Invariants owned:
//! - **L1, lazy**: a row is written with every column of the definition at hand and its version,
//!   and read by a later one. A column that the row is too old for has its default, or NULL; one
//!   that was dropped is passed over.
//! - **L2, NOT NULL**: a NULL in a column that is NOT NULL since the row's version, or longer,
//!   is damage: no encoder let it through. In an older row it is what the client wrote, and is
//!   served. [`RowReader::next_field`] is the one place that says so.
//! - **L3, whole**: a row of the definition's own version has all of its columns, and an older one
//!   each that was NOT NULL then. One that lacks some is damage, not a row with their defaults.
//! - **L4**: a row is at most [`ROW_LIMIT`] long, so that a record of the WAL holds it.

use crate::bytes::{NullMap, OUTSIDE, Reader, put_length, set_null, whole};
use crate::def::{Column, TableDef};
use crate::error::{CodecError, Result};
use crate::key::KeyColumn;
use crate::value::Value;

/// The most bytes that a row may have (docs/C-T6-rehost.md 4.1).
pub const ROW_LIMIT: usize = 1 << 20;

/// The form of a row and of all that is in it.
const FORM: u8 = 1;
/// The form of a pointer: its chunks are the value's bytes of [`FORM`], in pieces of 256 KiB. It
/// has its own, since a pointer goes from an old row into a new one and its chunks stay.
const CHUNKS: u8 = 1;

/// A value that lies outside its row, in chunks (docs/C-T6-rehost.md 4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToastPointer {
    /// Its id: [`unique_id`]'s.
    pub id: [u8; 20],
    /// The length of the value's bytes, at least 1.
    pub len: u32,
}

/// A value of a row that is written.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Datum<'a> {
    /// In the row.
    Inline(Value<'a>),
    /// Outside it.
    Toast(ToastPointer),
}

/// What a row has of a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stored<'a> {
    /// The value's bytes, which nobody has looked at: [`Value::decode`].
    Inline(&'a [u8]),
    /// Where they are.
    Toast(ToastPointer),
}

/// A column of a row that is read.
#[derive(Debug, Clone, Copy)]
pub struct Field<'a> {
    /// The column's number.
    pub number: u16,
    /// The column.
    pub column: &'a Column,
    /// What the row has there; none is NULL.
    pub stored: Option<Stored<'a>>,
}

/// The number, for ever its own, of a value outside its row or of a row without a primary key:
/// the transaction (its boot and its count in that), the statement, and a count in that.
pub fn unique_id(boot: u32, txn: u64, statement: u32, ordinal: u32) -> [u8; 20] {
    let mut id = [0; 20];
    let parts = [
        boot.to_be_bytes(),
        statement.to_be_bytes(),
        ordinal.to_be_bytes(),
    ];
    let [boot, statement, ordinal] = parts;
    let bytes = boot.into_iter().chain(txn.to_be_bytes());
    let bytes = bytes.chain(statement).chain(ordinal);
    id.iter_mut().zip(bytes).for_each(|(to, byte)| *to = byte);
    id
}

impl TableDef {
    /// Add the bytes of a row to `out`: a value for each of [`TableDef::live_columns`].
    ///
    /// # Errors
    /// [`CodecError::NotNull`]; [`CodecError::TooLong`] above [`ROW_LIMIT`];
    /// [`CodecError::Invalid`] for more or fewer values than columns and one of another type.
    pub fn encode_row(&self, values: &[Option<Datum<'_>>], out: &mut Vec<u8>) -> Result<()> {
        let mut values = values.iter();
        whole(out, |out| {
            let start = out.len();
            out.push(FORM);
            put_length(self.version as usize, out)?;
            put_length(self.columns.len(), out)?;
            let map = out.len();
            out.resize(map + self.columns.len().div_ceil(8), 0);
            for (at, column) in self.columns.iter().enumerate() {
                let value = if column.dropped {
                    &None
                } else {
                    values.next().ok_or(OTHER_COLUMNS)?
                };
                match value {
                    Some(Datum::Inline(value)) => value.encode_among(column.ty(), out)?,
                    Some(Datum::Toast(pointer)) => {
                        if column.ty().width().is_some() || pointer.len == 0 {
                            return Err(CodecError::Invalid("a value that is never outside"));
                        }
                        out.extend([OUTSIDE, CHUNKS]);
                        out.extend(pointer.id);
                        out.extend(pointer.len.to_be_bytes());
                    }
                    None if column.not_null() => return Err(CodecError::NotNull(at as u16 + 1)),
                    None => set_null(out, map, at),
                }
            }
            if values.next().is_some() {
                return Err(OTHER_COLUMNS);
            }
            let (size, most) = (out.len() - start, ROW_LIMIT);
            if size > most {
                return Err(CodecError::TooLong { size, most });
            }
            Ok(())
        })
    }

    /// Add the key of a row to `out`, of the values that [`TableDef::encode_row`] is given,
    /// none of them outside. It is empty for a table without a primary key.
    ///
    /// # Errors
    /// [`CodecError::NotNull`] and [`CodecError::Invalid`], as there.
    pub fn row_key(&self, values: &[Option<Value<'_>>], out: &mut Vec<u8>) -> Result<()> {
        whole(out, |out| {
            for number in self.primary_key() {
                let mut live = self.live_columns().zip(values);
                let ((_, column), value) = live
                    .find(|((live, _), _)| live == number)
                    .ok_or(OTHER_COLUMNS)?;
                let value = value.as_ref().ok_or(CodecError::NotNull(*number))?;
                KeyColumn::ascending(column.ty()).encode(Some(value), out)?;
            }
            Ok(())
        })
    }

    /// Read a row that was written under this definition or an older one.
    ///
    /// # Errors
    /// [`CodecError::Corrupt`] for bytes that are no row, and for one that is newer or has more
    /// columns.
    pub fn read_row<'a>(&'a self, row: &'a [u8]) -> Result<RowReader<'a>> {
        let (version, datums) = self.datums(row)?;
        Ok(RowReader {
            columns: self.columns.iter(),
            number: 0,
            version,
            datums,
        })
    }

    /// The pointers to values outside a row, with their columns' numbers, those of dropped
    /// columns too: what goes with the row.
    ///
    /// # Errors
    /// [`CodecError::Corrupt`].
    pub fn toast_pointers(&self, row: &[u8]) -> Result<Vec<(u16, ToastPointer)>> {
        let (_, mut datums) = self.datums(row)?;
        let mut pointers = Vec::new();
        for (number, column) in (1..).zip(&self.columns).take(datums.count) {
            if let Some(Stored::Toast(pointer)) = datums.next(column.ty().width())? {
                pointers.push((number, pointer));
            }
        }
        datums.from.end()?;
        Ok(pointers)
    }

    /// A row's version, and what it has for each of its columns.
    fn datums<'a>(&self, row: &'a [u8]) -> Result<(u32, Datums<'a>)> {
        let mut from = Reader(row);
        if from.u8()? != FORM {
            return Err(CodecError::Corrupt("a stored row is none"));
        }
        let (version, count) = (from.count()? as u32, from.count()?);
        let (newest, columns) = (self.version, self.columns.len());
        if version == 0 || version > newest || count > columns {
            return Err(CodecError::Corrupt("a stored row is newer than its table"));
        }
        if version == newest && count < columns {
            return Err(TOO_SHORT);
        }
        let nulls = NullMap::read(count, &mut from)?;
        let at = 0;
        let datums = Datums {
            at,
            count,
            nulls,
            from,
        };
        Ok((version, datums))
    }
}

const TOO_SHORT: CodecError = CodecError::Corrupt("a stored row lacks columns of its version");

const OTHER_COLUMNS: CodecError = CodecError::Invalid("a row with other columns than its table");

/// The columns of a row, one after another. Reading one costs nothing but finding its bytes, so
/// a scan passes over those that it does not want.
#[derive(Debug, Clone)]
pub struct RowReader<'a> {
    columns: std::slice::Iter<'a, Column>,
    /// The number of the last column that was read.
    number: u16,
    version: u32,
    datums: Datums<'a>,
}

impl<'a> RowReader<'a> {
    /// The version of the definition it was written under.
    pub fn version(&self) -> u32 {
        self.version
    }

    /// The next of the columns that are there now, or none behind the last. Then the row's
    /// bytes were seen to end with it: who stops before that has not looked at the rest.
    ///
    /// # Errors
    /// [`CodecError::Corrupt`].
    #[inline]
    pub fn next_field(&mut self) -> Result<Option<Field<'a>>> {
        for column in self.columns.by_ref() {
            self.number += 1; // At most 1,600.
            let old = self.datums.at < self.datums.count;
            let stored = if old {
                self.datums.next(column.ty().width())?
            } else {
                column.missing.as_deref().map(Stored::Inline)
            };
            if column.dropped {
                continue;
            }
            let bound = column.not_null() && self.version >= column.not_null_since;
            if bound && !old {
                return Err(TOO_SHORT);
            }
            if bound && stored.is_none() {
                return Err(CodecError::Corrupt(
                    "a stored row has a NULL that is NOT NULL",
                ));
            }
            return Ok(Some(Field {
                number: self.number,
                column,
                stored,
            }));
        }
        self.datums.from.end().map(|()| None)
    }
}

/// What a row has for each of its columns.
#[derive(Debug, Clone)]
struct Datums<'a> {
    at: usize,
    count: usize,
    nulls: NullMap<'a>,
    from: Reader<'a>,
}

impl<'a> Datums<'a> {
    /// The next, of a type of this width or of none.
    #[inline]
    fn next(&mut self, width: Option<usize>) -> Result<Option<Stored<'a>>> {
        let null = self.nulls.is_null(self.at);
        self.at += 1;
        if null {
            return Ok(None);
        }
        if let Some(width) = width {
            return self
                .from
                .take(width)
                .map(|bytes| Some(Stored::Inline(bytes)));
        }
        if let Some(len) = self.from.length()? {
            return self.from.take(len).map(|bytes| Some(Stored::Inline(bytes)));
        }
        let form = self.from.u8()?;
        let pointer = ToastPointer {
            id: self.from.array()?,
            len: self.from.u32()?,
        };
        if form != CHUNKS || pointer.len == 0 {
            return Err(CodecError::Corrupt("a stored value is nowhere"));
        }
        Ok(Some(Stored::Toast(pointer)))
    }
}
