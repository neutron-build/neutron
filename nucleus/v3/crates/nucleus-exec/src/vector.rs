//! One column of a batch: PG-typed cells, which of them are NULL, and the bytes the
//! variable-length ones point into (PLAN-v3 §3.6 "our own `Vector`").
//!
//! Invariants owned:
//! - **V1** — a vector holds a cell for every physical row of its batch, or one cell for all
//!   of them ([`Vector::is_constant`]). A cell is never read by a row number alone but
//!   through [`Vector::stride`].
//! - **V2** — the cell under a NULL, and the cell of a row outside the selection, hold a
//!   value of the type and no meaning. No function may raise for one or read it as data.
//! - **V3** — a span lies inside the heap of its own vector. A heap only grows.
//! - **V4** — every buffer was charged before it was allocated, capacity included
//!   ([`crate::memory`]).
//! - **V5** — a finite numeric whose digits fit an `i64` and whose scale fits a `u16` is
//!   [`Num::Small`], so that one value with one display scale has one cell form.
//!
//! The logical type is the plan's, not the vector's: text and varchar, or timestamp and
//! int8, are one [`Kind`] and a relabelling cast copies nothing.

use std::sync::Arc;

use crate::error::ExecError;
use crate::memory::{Account, Reservation};

/// Where a variable-length value lies in its vector's heap.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Span {
    /// The first byte.
    pub start: u32,
    /// The number of bytes.
    pub len: u32,
}

/// A numeric's cell, 16 bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Num {
    /// `digits × 10^-scale`, `scale` being PG 17's display scale.
    Small {
        /// The digits, with the sign.
        digits: i64,
        /// The display scale.
        scale: u16,
    },
    /// A finite value that does not fit [`Num::Small`], in the heap.
    Big(Span),
    /// NaN.
    NaN,
    /// Infinity.
    Infinity,
    /// -Infinity.
    NegInfinity,
}

impl Default for Num {
    fn default() -> Num {
        Num::Small {
            digits: 0,
            scale: 0,
        }
    }
}

/// An interval's cell: PG 17's three fields.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Interval {
    /// Months.
    pub months: i32,
    /// Days.
    pub days: i32,
    /// Microseconds.
    pub micros: i64,
}

/// An array's cell: its elements in the element vector, in row-major order, and its shape.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArrayCell {
    /// The elements' rows in the element vector.
    pub elements: Span,
    /// In the heap, for each dimension its length and its lower bound, each an `i32` in
    /// little-endian bytes. Empty for no dimension, and for one with lower bound 1.
    pub shape: Span,
}

/// The physical form of a type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// bool.
    Bool,
    /// int2.
    Int2,
    /// int4, and date as days since 2000-01-01.
    Int4,
    /// int8, and time, timestamp and timestamptz in microseconds.
    Int8,
    /// float4.
    Float4,
    /// float8.
    Float8,
    /// numeric.
    Numeric,
    /// interval.
    Interval,
    /// uuid.
    Uuid,
    /// text, varchar, bytea, and jsonb in the row format's value bytes.
    Bytes,
}

impl Kind {
    /// The form of a scalar type of docs/C-2-binder.md §3.1, by its OID.
    pub fn of(oid: u32) -> Option<Kind> {
        Some(match oid {
            16 => Kind::Bool,
            21 => Kind::Int2,
            23 | 1082 => Kind::Int4,
            20 | 1083 | 1114 | 1184 => Kind::Int8,
            700 => Kind::Float4,
            701 => Kind::Float8,
            1700 => Kind::Numeric,
            1186 => Kind::Interval,
            2950 => Kind::Uuid,
            25 | 1043 | 17 | 3802 => Kind::Bytes,
            _ => return None,
        })
    }
}

/// The cells of a vector.
#[derive(Debug)]
pub enum Data {
    /// [`Kind::Bool`].
    Bool(Vec<bool>),
    /// [`Kind::Int2`].
    Int2(Vec<i16>),
    /// [`Kind::Int4`].
    Int4(Vec<i32>),
    /// [`Kind::Int8`].
    Int8(Vec<i64>),
    /// [`Kind::Float4`].
    Float4(Vec<f32>),
    /// [`Kind::Float8`].
    Float8(Vec<f64>),
    /// [`Kind::Numeric`].
    Numeric(Vec<Num>),
    /// [`Kind::Interval`].
    Interval(Vec<Interval>),
    /// [`Kind::Uuid`].
    Uuid(Vec<[u8; 16]>),
    /// [`Kind::Bytes`].
    Bytes(Vec<Span>),
    /// An array type: a cell for each array, and the elements of them all.
    Array(Vec<ArrayCell>, Box<Vector>),
}

/// A cell type of [`Data`].
pub trait Cell: Copy + Default {
    /// The cells, when the vector is of this form.
    fn cells(data: &Data) -> Option<&[Self]>;
    /// The cells to write, when the vector is of this form.
    fn cells_mut(data: &mut Data) -> Option<&mut [Self]>;
}

macro_rules! cell {
    ($($type:ty => $form:ident),* $(,)?) => {$(
        impl Cell for $type {
            fn cells(data: &Data) -> Option<&[$type]> {
                match data { Data::$form(cells) => Some(cells), _ => None }
            }
            fn cells_mut(data: &mut Data) -> Option<&mut [$type]> {
                match data { Data::$form(cells) => Some(cells), _ => None }
            }
        }
    )*};
}
cell!(bool => Bool, i16 => Int2, i32 => Int4, i64 => Int8, f32 => Float4, f64 => Float8,
    Num => Numeric, Interval => Interval, [u8; 16] => Uuid, Span => Bytes);

/// `$do` with the cells, whatever their form.
macro_rules! each {
    ($data:expr, $cells:ident => $do:expr) => {
        match $data {
            Data::Bool($cells) => $do,
            Data::Int2($cells) => $do,
            Data::Int4($cells) => $do,
            Data::Int8($cells) => $do,
            Data::Float4($cells) => $do,
            Data::Float8($cells) => $do,
            Data::Numeric($cells) => $do,
            Data::Interval($cells) => $do,
            Data::Uuid($cells) => $do,
            Data::Bytes($cells) => $do,
            Data::Array($cells, _) => $do,
        }
    };
}

/// One column of a batch.
#[derive(Debug)]
pub struct Vector {
    data: Data,
    /// Which cells are not NULL; `None` when none is.
    valid: Option<Vec<bool>>,
    heap: Vec<u8>,
    constant: bool,
    memory: Reservation,
}

/// `len` default cells, charged first.
fn cells<T: Copy + Default>(memory: &mut Reservation, len: usize) -> Result<Vec<T>, ExecError> {
    memory.grow(len.saturating_mul(size_of::<T>()))?;
    Ok(vec![T::default(); len])
}

/// Give `cells` the room for `len` of them, twice what it had when the account has that. The
/// new buffer is charged while the old one is still held, as both exist during the move.
fn room<T: Copy>(
    cells: &mut Vec<T>,
    len: usize,
    memory: &mut Reservation,
) -> Result<(), ExecError> {
    let old = cells.capacity();
    if len > old {
        let bytes = |capacity: usize| capacity.saturating_mul(size_of::<T>());
        let mut capacity = len.max(old.saturating_mul(2));
        if memory.grow(bytes(capacity)).is_err() {
            capacity = len;
            memory.grow(bytes(capacity))?;
        }
        let mut grown = Vec::with_capacity(capacity);
        grown.extend_from_slice(cells);
        *cells = grown;
        memory.shrink(bytes(old));
    }
    Ok(())
}

/// The largest heap that [`Vector::reuse`] keeps, so that one long value does not hold its
/// memory for the rest of a statement.
const KEPT_HEAP: usize = 1 << 16;

const WRONG_FORM: ExecError = ExecError::Internal("a vector of another type");
const NO_ROW: ExecError = ExecError::Internal("a row outside its vector");

impl Vector {
    /// A vector of `len` rows, none NULL, their cells the type's default.
    pub fn new(kind: Kind, len: usize, account: &Arc<dyn Account>) -> Result<Vector, ExecError> {
        let mut memory = Reservation::new(account);
        let m = &mut memory;
        let data = match kind {
            Kind::Bool => Data::Bool(cells(m, len)?),
            Kind::Int2 => Data::Int2(cells(m, len)?),
            Kind::Int4 => Data::Int4(cells(m, len)?),
            Kind::Int8 => Data::Int8(cells(m, len)?),
            Kind::Float4 => Data::Float4(cells(m, len)?),
            Kind::Float8 => Data::Float8(cells(m, len)?),
            Kind::Numeric => Data::Numeric(cells(m, len)?),
            Kind::Interval => Data::Interval(cells(m, len)?),
            Kind::Uuid => Data::Uuid(cells(m, len)?),
            Kind::Bytes => Data::Bytes(cells(m, len)?),
        };
        Ok(Vector::of(data, memory))
    }

    /// A vector of `len` empty arrays whose elements are of `element`.
    pub fn arrays(
        element: Kind,
        len: usize,
        account: &Arc<dyn Account>,
    ) -> Result<Vector, ExecError> {
        let mut memory = Reservation::new(account);
        let arrays = cells(&mut memory, len)?;
        let elements = Box::new(Vector::new(element, 0, account)?);
        Ok(Vector::of(Data::Array(arrays, elements), memory))
    }

    fn of(data: Data, memory: Reservation) -> Vector {
        Vector {
            data,
            valid: None,
            heap: Vec::new(),
            constant: false,
            memory,
        }
    }

    /// This vector again as a new one of `len` rows, when it is of `kind` and has the room;
    /// `false`, and nothing changed, when not. No cell of the old content stays (V2, V3).
    pub fn reuse(&mut self, kind: Kind, len: usize) -> bool {
        fn again<T: Copy + Default>(cells: &mut Vec<T>, len: usize) -> bool {
            let room = cells.capacity() >= len;
            if room {
                cells.clear();
                cells.resize(len, T::default());
            }
            room
        }
        let room = self.heap.capacity() <= KEPT_HEAP
            && self.kind() == Some(kind)
            && each!(&mut self.data, cells => again(cells, len));
        if room {
            if let Some(valid) = self.valid.take() {
                self.memory.shrink(valid.capacity());
            }
            self.heap.clear();
            self.constant = false;
        }
        room
    }

    /// This vector of one row as the value of every row of any batch.
    pub fn into_constant(mut self) -> Result<Vector, ExecError> {
        if self.len() != 1 {
            return Err(NO_ROW);
        }
        self.constant = true;
        Ok(self)
    }

    /// Whether its one cell is every row's.
    pub fn is_constant(&self) -> bool {
        self.constant
    }

    /// What a row number is multiplied by to give its cell: 0 for a constant, else 1.
    pub fn stride(&self) -> usize {
        usize::from(!self.constant)
    }

    /// How many cells it holds.
    pub fn len(&self) -> usize {
        each!(&self.data, cells => cells.len())
    }

    /// Whether it holds no cell.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The cells and their form.
    pub fn data(&self) -> &Data {
        &self.data
    }

    /// The cells as `T`, indexed by a row number times [`Vector::stride`].
    pub fn cells<T: Cell>(&self) -> Result<&[T], ExecError> {
        T::cells(&self.data).ok_or(WRONG_FORM)
    }

    /// The cells as `T`, to write.
    pub fn cells_mut<T: Cell>(&mut self) -> Result<&mut [T], ExecError> {
        T::cells_mut(&mut self.data).ok_or(WRONG_FORM)
    }

    /// Which cells are not NULL, by cell; `None` when no cell is NULL.
    pub fn valid(&self) -> Option<&[bool]> {
        self.valid.as_deref()
    }

    /// Whether the row's value is NULL.
    pub fn is_null(&self, row: usize) -> bool {
        let cell = row * self.stride();
        self.valid
            .as_ref()
            .is_some_and(|valid| valid.get(cell) != Some(&true))
    }

    /// Make the row's value NULL, or not.
    pub fn set_null(&mut self, row: usize, null: bool) -> Result<(), ExecError> {
        if self.valid.is_none() {
            if !null {
                return Ok(());
            }
            self.memory.grow(self.len())?;
            self.valid = Some(vec![true; self.len()]);
        }
        let valid = self.valid.as_mut().and_then(|valid| valid.get_mut(row));
        *valid.ok_or(NO_ROW)? = !null;
        Ok(())
    }

    /// Make every row before `end` NULL where one of `args` is.
    pub fn set_nulls_of(&mut self, args: &[Arc<Vector>], end: usize) -> Result<(), ExecError> {
        if self.valid.is_none() {
            self.memory.grow(self.len())?;
        }
        let mut valid = self.valid.take().unwrap_or_else(|| vec![true; self.len()]);
        for (arg, theirs) in args.iter().filter_map(|arg| Some((arg, arg.valid()?))) {
            if arg.is_constant() {
                if !theirs[0] {
                    valid.fill(false);
                }
            } else {
                valid
                    .iter_mut()
                    .zip(theirs)
                    .take(end)
                    .for_each(|(mine, theirs)| *mine &= theirs);
            }
        }
        self.valid = Some(valid);
        Ok(())
    }

    /// The form of its cells, when it is not an array type's.
    pub fn kind(&self) -> Option<Kind> {
        Some(match &self.data {
            Data::Bool(_) => Kind::Bool,
            Data::Int2(_) => Kind::Int2,
            Data::Int4(_) => Kind::Int4,
            Data::Int8(_) => Kind::Int8,
            Data::Float4(_) => Kind::Float4,
            Data::Float8(_) => Kind::Float8,
            Data::Numeric(_) => Kind::Numeric,
            Data::Interval(_) => Kind::Interval,
            Data::Uuid(_) => Kind::Uuid,
            Data::Bytes(_) => Kind::Bytes,
            Data::Array(..) => return None,
        })
    }

    /// Make every value NULL.
    pub fn set_all_null(&mut self) -> Result<(), ExecError> {
        if let Some(valid) = &mut self.valid {
            valid.fill(false);
            return Ok(());
        }
        self.memory.grow(self.len())?;
        self.valid = Some(vec![false; self.len()]);
        Ok(())
    }

    /// The bytes of a span of this vector.
    pub fn bytes(&self, span: Span) -> Result<&[u8], ExecError> {
        let from = self.heap.get(span.start as usize..).ok_or(NO_ROW)?;
        from.get(..span.len as usize).ok_or(NO_ROW)
    }

    /// Put bytes in the heap and give their span.
    pub fn store(&mut self, bytes: &[u8]) -> Result<Span, ExecError> {
        let (start, end) = (self.heap.len(), self.heap.len().saturating_add(bytes.len()));
        let full = ExecError::OutOfMemory {
            wanted: bytes.len(),
        };
        let span = Span {
            start: u32::try_from(start).map_err(|_| full.clone())?,
            len: u32::try_from(bytes.len()).map_err(|_| full.clone())?,
        };
        u32::try_from(end).map_err(|_| full)?;
        room(&mut self.heap, end, &mut self.memory)?;
        self.heap.extend_from_slice(bytes);
        Ok(span)
    }

    /// Write a [`Kind::Bytes`] value.
    pub fn set_bytes(&mut self, row: usize, bytes: &[u8]) -> Result<(), ExecError> {
        if !matches!(self.data, Data::Bytes(_)) {
            return Err(WRONG_FORM);
        }
        let span = self.store(bytes)?;
        *self.cells_mut::<Span>()?.get_mut(row).ok_or(NO_ROW)? = span;
        self.set_null(row, false)
    }

    /// The bytes of a [`Kind::Bytes`] value, whatever its NULL says.
    pub fn get_bytes(&self, row: usize) -> Result<&[u8], ExecError> {
        let span = self
            .cells::<Span>()?
            .get(row * self.stride())
            .ok_or(NO_ROW)?;
        self.bytes(*span)
    }

    /// Add `more` rows at the end, none NULL. When it is refused the vector has the rows it had.
    pub fn extend(&mut self, more: usize) -> Result<(), ExecError> {
        fn fill<T: Copy + Default>(cells: &mut Vec<T>, len: usize) {
            cells.resize(len, T::default());
        }
        let full = ExecError::OutOfMemory { wanted: more };
        let len = self.len().checked_add(more).ok_or(full)?;
        let memory = &mut self.memory;
        each!(&mut self.data, cells => room(cells, len, memory))?;
        if let Some(valid) = &mut self.valid {
            room(valid, len, memory)?;
            valid.resize(len, true);
        }
        each!(&mut self.data, cells => fill(cells, len));
        Ok(())
    }

    /// Copy one value of `from`, NULL included, into `row`.
    pub fn copy(&mut self, row: usize, from: &Vector, from_row: usize) -> Result<(), ExecError> {
        if from.is_null(from_row) {
            return self.set_null(row, true);
        }
        let at = from_row * from.stride();
        fn put<T: Copy>(to: &mut [T], row: usize, from: &[T], at: usize) -> Result<(), ExecError> {
            *to.get_mut(row).ok_or(NO_ROW)? = *from.get(at).ok_or(NO_ROW)?;
            Ok(())
        }
        match (&mut self.data, &from.data) {
            (Data::Bool(to), Data::Bool(of)) => put(to, row, of, at)?,
            (Data::Int2(to), Data::Int2(of)) => put(to, row, of, at)?,
            (Data::Int4(to), Data::Int4(of)) => put(to, row, of, at)?,
            (Data::Int8(to), Data::Int8(of)) => put(to, row, of, at)?,
            (Data::Float4(to), Data::Float4(of)) => put(to, row, of, at)?,
            (Data::Float8(to), Data::Float8(of)) => put(to, row, of, at)?,
            (Data::Interval(to), Data::Interval(of)) => put(to, row, of, at)?,
            (Data::Uuid(to), Data::Uuid(of)) => put(to, row, of, at)?,
            (Data::Bytes(_), Data::Bytes(_)) => {
                return self.set_bytes(row, from.get_bytes(from_row)?);
            }
            (Data::Numeric(_), Data::Numeric(of)) => {
                let cell = match *of.get(at).ok_or(NO_ROW)? {
                    Num::Big(span) => Num::Big(self.store(from.bytes(span)?)?),
                    other => other,
                };
                *self.cells_mut::<Num>()?.get_mut(row).ok_or(NO_ROW)? = cell;
            }
            (Data::Array(_, _), Data::Array(of, elements)) => {
                let cell = *of.get(at).ok_or(NO_ROW)?;
                let shape = from.bytes(cell.shape)?;
                return self.set_array(row, elements, cell.elements, shape);
            }
            _ => return Err(WRONG_FORM),
        }
        self.set_null(row, false)
    }

    /// Write an array: the elements at `of` in `elements`, and its shape's bytes
    /// ([`ArrayCell::shape`]).
    pub fn set_array(
        &mut self,
        row: usize,
        elements: &Vector,
        of: Span,
        shape: &[u8],
    ) -> Result<(), ExecError> {
        let shape = self.store(shape)?;
        let Data::Array(arrays, mine) = &mut self.data else {
            return Err(WRONG_FORM);
        };
        let first = mine.len();
        // As a heap's bytes: the elements of all the arrays are counted by a u32.
        let full = |_| ExecError::OutOfMemory {
            wanted: of.len as usize,
        };
        let start = u32::try_from(first).map_err(full)?;
        u32::try_from(first.saturating_add(of.len as usize)).map_err(full)?;
        mine.extend(of.len as usize)?;
        for n in 0..of.len as usize {
            mine.copy(first + n, elements, of.start as usize + n)?;
        }
        let elements = Span { start, len: of.len };
        *arrays.get_mut(row).ok_or(NO_ROW)? = ArrayCell { elements, shape };
        self.set_null(row, false)
    }

    /// The bytes it has charged, its elements' included.
    pub fn charged(&self) -> usize {
        self.memory.bytes()
            + match &self.data {
                Data::Array(_, elements) => elements.charged(),
                _ => 0,
            }
    }
}
