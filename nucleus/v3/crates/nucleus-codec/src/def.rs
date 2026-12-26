//! A table's definition: its bytes (docs/C-T6-rehost.md 3.2), and what DDL makes of it.
//!
//! Invariants owned:
//! - **T1, a definition is whole**: whoever has a [`TableDef`] has one that [`check`] passed, by
//!   whatever way it came. No code asks again.
//! - **T2, numbers stay**: a column keeps its number, its place in the list from 1 on, when it
//!   is dropped, and no other gets it. So a row says how many columns there were and no more.
//! - **T3, the version**: 1 at first, one more after each DDL.
//! - **T4, since when**: a column is NOT NULL since the version whose DDL made it so, 0 being
//!   never. Doing it again changes nothing; ending it and beginning anew does. A row of an
//!   older version may have a NULL there ([`crate::row`]).
//!
//! The scans, locks and messages of a DDL are the catalog's, and so is the length of the bytes
//! (docs/C-T6-rehost.md 5.1).

use crate::bytes::{Reader, length, sized, text};
use crate::error::{CodecError, Result};
use crate::types::{Declared, Type};
use crate::value::Value;

/// How many columns a table can have, dropped ones included.
pub const MAX_COLUMNS: usize = 1600;

/// A column of a [`TableDef`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub(crate) name: String,
    pub(crate) ty: Declared,
    pub(crate) not_null_since: u32,
    pub(crate) dropped: bool,
    pub(crate) missing: Option<Vec<u8>>,
}

/// A column as CREATE TABLE and ADD COLUMN name it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewColumn {
    /// Its name.
    pub name: String,
    /// Its type.
    pub ty: Declared,
    /// NOT NULL.
    pub not_null: bool,
}

/// A table's definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDef {
    pub(crate) version: u32,
    pub(crate) columns: Vec<Column>,
    primary_key: Vec<u16>,
}

/// A definition's mark, its form, and the form of the row keys in its tree. The last stays when
/// the definition is written anew.
const MAGIC: [u8; 3] = [0x54, 0x02, 0x01];

const NOT_NULL: u8 = 1;
const DROPPED: u8 = 1 << 1;
const MISSING: u8 = 1 << 2;
const SINCE: u8 = 1 << 4;

impl Column {
    /// Its name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// What its values' bytes are.
    #[inline]
    pub fn ty(&self) -> Type {
        self.ty.ty()
    }

    /// Its type as the client declared it. A value has its modifier applied before it comes here.
    pub fn declared(&self) -> Declared {
        self.ty
    }

    /// Whether it is NOT NULL.
    pub fn not_null(&self) -> bool {
        self.not_null_since > 0
    }

    /// Whether it was dropped.
    pub fn dropped(&self) -> bool {
        self.dropped
    }

    /// The bytes that its value has in rows from before the column: the default it was added
    /// with. None stands for NULL.
    pub fn missing(&self) -> Option<&[u8]> {
        self.missing.as_deref()
    }
}

/// T1, or what is wrong.
fn check(columns: &[Column], primary_key: &[u16]) -> std::result::Result<(), &'static str> {
    for (at, number) in primary_key.iter().enumerate() {
        let column = usize::from(*number).checked_sub(1);
        match column.and_then(|column| columns.get(column)) {
            Some(column) if !column.dropped && column.not_null() => {}
            _ => return Err("a primary key's column is not there, or may be NULL"),
        }
        if primary_key.iter().take(at).any(|other| other == number) {
            return Err("a primary key has a column twice");
        }
    }
    Ok(())
}

impl TableDef {
    /// CREATE TABLE. The columns of the primary key, which are named by their numbers in its
    /// order, become NOT NULL. A table without one has its rows keyed by [`crate::rowid_key`].
    ///
    /// # Errors
    /// [`CodecError::TooManyColumns`]; [`CodecError::Invalid`] for two columns of one name and
    /// a primary key with a column that is not there or stands in it twice.
    pub fn create(columns: Vec<NewColumn>, primary_key: Vec<u16>) -> Result<TableDef> {
        let mut def = TableDef {
            version: 1,
            columns: Vec::with_capacity(columns.len()),
            primary_key: Vec::new(),
        };
        for (number, mut column) in (1..).zip(columns) {
            column.not_null |= primary_key.contains(&number);
            def.push(column, None)?;
        }
        check(&def.columns, &primary_key).map_err(CodecError::Invalid)?;
        def.primary_key = primary_key;
        Ok(def)
    }

    /// Its version.
    pub fn version(&self) -> u32 {
        self.version
    }

    /// Every column there ever was; the number of the first is 1.
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// The columns that are there, with their numbers: a row's values are given in this order.
    pub fn live_columns(&self) -> impl Iterator<Item = (u16, &Column)> {
        (1..).zip(&self.columns).filter(|(_, c)| !c.dropped)
    }

    /// The numbers of the primary key's columns, in its order; empty for a table without one.
    pub fn primary_key(&self) -> &[u16] {
        &self.primary_key
    }

    /// ADD COLUMN. `missing` is the default's value, worked out once, for the rows that are
    /// there. That there is no row when a NOT NULL column has none is the caller's to see to.
    ///
    /// # Errors
    /// [`CodecError::TooManyColumns`]; [`CodecError::Invalid`] for a name that a column has and
    /// a default of another type.
    pub fn add_column(&self, column: NewColumn, missing: Option<&Value<'_>>) -> Result<TableDef> {
        let mut next = self.next()?;
        let missing = match missing {
            Some(value) => {
                let mut bytes = Vec::new();
                value.encode(column.ty.ty(), &mut bytes)?;
                Some(bytes)
            }
            None => None,
        };
        next.push(column, missing)?;
        Ok(next)
    }

    /// DROP COLUMN. Its name is free for another, its number is not.
    ///
    /// # Errors
    /// [`CodecError::Invalid`] for a column that is not there or is in the primary key.
    pub fn drop_column(&self, number: u16) -> Result<TableDef> {
        let mut next = self.next()?;
        let column = next.column_mut(number)?;
        column.dropped = true;
        column.not_null_since = 0;
        column.missing = None;
        next.checked()
    }

    /// SET NOT NULL, or DROP NOT NULL. That no row has a NULL there is the caller's to see to.
    ///
    /// # Errors
    /// [`CodecError::Invalid`] for a column that is not there, and for one that may be NULL and
    /// is in the primary key.
    pub fn set_not_null(&self, number: u16, not_null: bool) -> Result<TableDef> {
        let mut next = self.next()?;
        let version = next.version;
        let column = next.column_mut(number)?;
        column.not_null_since = match (not_null, column.not_null_since) {
            (false, _) => 0,
            (true, 0) => version,
            (true, since) => since,
        };
        next.checked()
    }

    fn next(&self) -> Result<TableDef> {
        let version = self.version.checked_add(1);
        let version = version.ok_or(CodecError::Invalid("a definition's versions are used up"))?;
        Ok(TableDef {
            version,
            ..self.clone()
        })
    }

    fn checked(self) -> Result<TableDef> {
        check(&self.columns, &self.primary_key).map_err(CodecError::Invalid)?;
        Ok(self)
    }

    fn column_mut(&mut self, number: u16) -> Result<&mut Column> {
        let at = usize::from(number).checked_sub(1);
        at.and_then(|at| self.columns.get_mut(at))
            .filter(|column| !column.dropped)
            .ok_or(CodecError::Invalid("a column that is not there"))
    }

    fn push(&mut self, column: NewColumn, missing: Option<Vec<u8>>) -> Result<()> {
        if self.columns.len() >= MAX_COLUMNS {
            return Err(CodecError::TooManyColumns);
        }
        if self.live_columns().any(|(_, c)| c.name == column.name) {
            return Err(CodecError::Invalid("two columns of one name"));
        }
        self.columns.push(Column {
            name: column.name,
            ty: column.ty,
            not_null_since: if column.not_null { self.version } else { 0 },
            dropped: false,
            missing,
        });
        Ok(())
    }

    /// What `not_null_since` is where the bytes do not say it.
    fn implied(&self, not_null: bool) -> u32 {
        if not_null { self.version } else { 0 }
    }

    /// Its bytes.
    ///
    /// # Errors
    /// [`CodecError::TooLong`] for a name or a default of 4 GiB.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        out.extend(MAGIC);
        out.extend(self.version.to_be_bytes());
        out.push(u8::from(self.primary_key.is_empty()));
        out.extend((self.columns.len() as u16).to_be_bytes()); // At most 1,600.
        for (number, column) in (1_u16..).zip(&self.columns) {
            out.extend(number.to_be_bytes());
            out.extend(length(column.name.len())?);
            out.extend(column.name.as_bytes());
            column.ty.encode(&mut out);
            let since = column.not_null_since;
            let says_since = since != self.implied(column.not_null());
            let flag = |is: bool, flag: u8| if is { flag } else { 0 };
            out.push(
                flag(column.not_null(), NOT_NULL)
                    | flag(column.dropped, DROPPED)
                    | flag(column.missing.is_some(), MISSING)
                    | flag(says_since, SINCE),
            );
            if says_since {
                out.extend(since.to_be_bytes());
            }
            if let Some(missing) = &column.missing {
                sized(&mut out, |out| {
                    out.extend(missing);
                    Ok(())
                })?;
            }
        }
        out.extend((self.primary_key.len() as u16).to_be_bytes()); // Each column once.
        for number in &self.primary_key {
            out.extend(number.to_be_bytes());
        }
        Ok(out)
    }

    /// The definition that these bytes, all of them, are.
    ///
    /// # Errors
    /// [`CodecError::Corrupt`] when [`TableDef::encode`] gives no such bytes.
    pub fn decode(bytes: &[u8]) -> Result<TableDef> {
        let mut from = Reader(bytes);
        if from.array()? != MAGIC {
            return Err(CodecError::Corrupt("a stored definition is none"));
        }
        let version = from.u32()?;
        let hidden = from.u8()?;
        let count = usize::from(from.u16()?);
        if version == 0 || count > MAX_COLUMNS {
            return Err(CodecError::Corrupt("a stored definition is none"));
        }
        let mut def = TableDef {
            version,
            columns: Vec::with_capacity(count),
            primary_key: Vec::new(),
        };
        for number in 1..=count {
            if usize::from(from.u16()?) != number {
                return Err(CodecError::Corrupt("a stored column has another's number"));
            }
            let column = def.column(&mut from)?;
            def.columns.push(column);
        }
        for _ in 0..from.u16()? {
            def.primary_key.push(from.u16()?);
        }
        from.end()?;
        if hidden != u8::from(def.primary_key.is_empty()) {
            return Err(CodecError::Corrupt("a stored definition has two keys"));
        }
        check(&def.columns, &def.primary_key).map_err(CodecError::Corrupt)?;
        Ok(def)
    }

    fn column(&self, from: &mut Reader<'_>) -> Result<Column> {
        let name = text(from.sized()?)?.to_owned();
        let ty = Declared::decode(from)?;
        let flags = from.u8()?;
        let (not_null, dropped) = (flags & NOT_NULL != 0, flags & DROPPED != 0);
        if flags & !(NOT_NULL | DROPPED | MISSING | SINCE) != 0 || dropped && flags != DROPPED {
            return Err(CodecError::Corrupt(
                "a stored column has flags that none has",
            ));
        }
        let mut not_null_since = self.implied(not_null);
        if flags & SINCE != 0 {
            let since = from.u32()?;
            // One that is implied is not written: B2.
            if !not_null || since == 0 || since >= self.version {
                return Err(CodecError::Corrupt(
                    "a stored column is NOT NULL since no version",
                ));
            }
            not_null_since = since;
        }
        let missing = if flags & MISSING != 0 {
            let bytes = from.sized()?;
            Value::decode(ty.ty(), bytes)?;
            Some(bytes.to_vec())
        } else {
            None
        };
        Ok(Column {
            name,
            ty,
            not_null_since,
            dropped,
            missing,
        })
    }
}
