//! Rows (docs/C-T6-rehost.md 3.1 and 3.3).
//!
//! ```text
//! row     = 0x52 0x01 version(4) columns(2) null map, datum for each that is not NULL
//! datum   = 0x00 length(4) value's bytes  |  0x01 toast id(20) length(4) chunks(4)
//! ```
//!
//! Invariants owned:
//! - **L1, lazy**: a row is written with every column of the definition at hand and its version,
//!   and read by a later one. A column that the row is too old for has its default, or NULL; one
//!   that was dropped is passed over.
//! - **L2, NOT NULL**: a NULL in a column that is NOT NULL since the row's version, or longer,
//!   is damage: no encoder let it through. In an older row it is what the client wrote, and is
//!   served. [`RowReader::next_field`] is the one place that says so.
//! - **L3** — a row is at most [`ROW_LIMIT`] long, so that a record of the WAL holds it.

use crate::bytes::{NullMap, Reader, set_null, sized, whole};
use crate::def::{Column, MAX_COLUMNS, TableDef};
use crate::error::{CodecError, Result};
use crate::key::KeyColumn;
use crate::value::Value;

/// The most bytes that a row may have (docs/C-T6-rehost.md 4.1).
pub const ROW_LIMIT: usize = 1 << 20;

const MAGIC: [u8; 2] = [0x52, 0x01];
const INLINE: u8 = 0;
const TOAST: u8 = 1;

/// A value that lies outside its row, in chunks (docs/C-T6-rehost.md 4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToastPointer {
    /// Its id: [`unique_id`]'s.
    pub id: [u8; 20],
    /// The length of the value's bytes.
    pub len: u32,
    /// The number of its chunks.
    pub chunks: u32,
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
            out.extend(MAGIC);
            out.extend(self.version.to_be_bytes());
            out.extend((self.columns.len() as u16).to_be_bytes()); // At most 1,600.
            let map = out.len();
            out.resize(map + self.columns.len().div_ceil(8), 0);
            for (at, column) in self.columns.iter().enumerate() {
                let value = if column.dropped {
                    &None
                } else {
                    values.next().ok_or(OTHER_COLUMNS)?
                };
                match value {
                    Some(Datum::Inline(value)) => {
                        out.push(INLINE);
                        sized(out, |out| value.encode(column.ty, out))?;
                    }
                    Some(Datum::Toast(pointer)) => {
                        out.push(TOAST);
                        out.extend(pointer.id);
                        out.extend(pointer.len.to_be_bytes());
                        out.extend(pointer.chunks.to_be_bytes());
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
                KeyColumn::ascending(column.ty).encode(Some(value), out)?;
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
        let (version, datums) = Datums::new(row)?;
        if version == 0 || version > self.version || datums.count > self.columns.len() {
            return Err(CodecError::Corrupt("a stored row is newer than its table"));
        }
        Ok(RowReader {
            columns: self.columns.iter(),
            number: 0,
            version,
            datums,
        })
    }
}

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
    pub fn next_field(&mut self) -> Result<Option<Field<'a>>> {
        for column in self.columns.by_ref() {
            self.number += 1; // At most 1,600.
            let old = self.datums.at < self.datums.count;
            let stored = if old {
                self.datums.next()?
            } else {
                column.missing.as_deref().map(Stored::Inline)
            };
            if column.dropped {
                continue;
            }
            let bound = column.not_null() && self.version >= column.not_null_since;
            if stored.is_none() && old && bound {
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

/// The pointers to values outside a row, those of dropped columns too: what goes with the row.
/// It needs no definition.
///
/// # Errors
/// [`CodecError::Corrupt`].
pub fn toast_pointers(row: &[u8]) -> Result<Vec<(u16, ToastPointer)>> {
    let (_, mut datums) = Datums::new(row)?;
    let mut pointers = Vec::new();
    while datums.at < datums.count {
        if let Some(Stored::Toast(pointer)) = datums.next()? {
            pointers.push((datums.at as u16, pointer)); // At most 1,600.
        }
    }
    datums.from.end()?;
    Ok(pointers)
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
    /// And the row's version.
    fn new(row: &'a [u8]) -> Result<(u32, Datums<'a>)> {
        let mut from = Reader(row);
        if from.array()? != MAGIC {
            return Err(CodecError::Corrupt("a stored row is none"));
        }
        let version = from.u32()?;
        let count = usize::from(from.u16()?);
        if count > MAX_COLUMNS {
            return Err(CodecError::Corrupt("a stored row has too many columns"));
        }
        let nulls = NullMap::read(count, &mut from)?;
        let at = 0;
        Ok((
            version,
            Datums {
                at,
                count,
                nulls,
                from,
            },
        ))
    }

    fn next(&mut self) -> Result<Option<Stored<'a>>> {
        let null = self.nulls.is_null(self.at);
        self.at += 1;
        if null {
            return Ok(None);
        }
        Ok(Some(match self.from.u8()? {
            INLINE => Stored::Inline(self.from.sized()?),
            TOAST => Stored::Toast(ToastPointer {
                id: self.from.array()?,
                len: self.from.u32()?,
                chunks: self.from.u32()?,
            }),
            _ => return Err(CodecError::Corrupt("a stored value is nowhere")),
        }))
    }
}
