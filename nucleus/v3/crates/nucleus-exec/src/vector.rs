//! One column of a batch: PG-typed cells, which of them are NULL, and the bytes the
//! variable-length ones point into (PLAN-v3 §3.6 "our own `Vector`").
//!
//! Invariants owned:
//! - **V1** — a vector holds a cell for every physical row of its batch, or one cell for all
//!   of them ([`Vector::is_constant`]). A cell is never read by a row number alone but
//!   through [`Vector::stride`].
//! - **V2** — the cell under a NULL, and the cell of a row outside the selection, hold a
//!   value of the type and no meaning. No function may raise for one or read it as data.
//! - **V3** — a span lies inside the heap of its own vector. Values that are written over one
//!   another leave their bytes behind: who replaces values, as `max(text)` does for its
//!   groups, calls [`Vector::tidy`] as it goes.
//! - **V4** — every buffer was charged before it was allocated, capacity included, and the
//!   vector's own struct with them ([`crate::memory`]).
//! - **V5** — a finite numeric whose digits fit an `i64` and whose scale fits a `u16` is
//!   [`Num::Small`], so that one value with one display scale has one cell form.
//!
//! The logical type is the plan's, not the vector's: text and varchar, or timestamp and
//! int8, are one [`Kind`] and a relabelling cast copies nothing.

use std::sync::Arc;

use crate::error::ExecError;
use crate::memory::{Account, Reservation, filled, room};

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
#[non_exhaustive]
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

/// The physical form of a type or of an array type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Form {
    /// A scalar type's.
    Scalar(Kind),
    /// An array's, with elements of this one.
    Array(Kind),
}

impl From<Kind> for Form {
    fn from(kind: Kind) -> Form {
        Form::Scalar(kind)
    }
}

/// The cells of a vector.
#[derive(Debug)]
#[non_exhaustive]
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
    /// What [`Vector::written`] was when [`Vector::tidy`] last looked at the values.
    settled: u32,
    constant: bool,
    memory: Reservation,
}

/// What a vector is charged with beside its buffers: its struct, and the two counts of the
/// `Arc` that a batch holds it by.
const OWN: usize = size_of::<Vector>() + 2 * size_of::<usize>();

/// The largest heap that [`Vector::reuse`] keeps, so that one long value does not hold its
/// memory for the rest of a statement.
const KEPT_HEAP: usize = 1 << 16;

// Functions, not constants for `ok_or`: that would make and drop an error for every call
// that succeeds, which took `get_bytes` four times as long.
#[cold]
fn wrong_form() -> ExecError {
    ExecError::Internal("a vector of another type")
}

#[cold]
fn no_row() -> ExecError {
    ExecError::Internal("a row outside its vector")
}

#[cold]
fn full(wanted: usize) -> ExecError {
    ExecError::OutOfMemory { wanted }
}

impl Span {
    /// Where it lies. Counted as a `u32`, so that one that has no end is none on wasm32 too,
    /// where a `usize` is no wider.
    #[inline]
    fn range(self) -> Option<std::ops::Range<usize>> {
        let end = self.start.checked_add(self.len)?;
        Some(self.start as usize..end as usize)
    }
}

impl Vector {
    /// A vector of `len` rows, none NULL, their cells the type's default.
    pub fn new(
        form: impl Into<Form>,
        len: usize,
        account: &Arc<dyn Account>,
    ) -> Result<Vector, ExecError> {
        fn cells<T: Copy + Default>(m: &mut Reservation, len: usize) -> Result<Vec<T>, ExecError> {
            filled(T::default(), len, OWN, m)
        }
        let kind = match form.into() {
            Form::Scalar(kind) => kind,
            Form::Array(element) => return Vector::arrays(element, len, account),
        };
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
        let arrays = filled(ArrayCell::default(), len, OWN, &mut memory)?;
        let elements = Box::new(Vector::new(element, 0, account)?);
        Ok(Vector::of(Data::Array(arrays, elements), memory))
    }

    fn of(data: Data, memory: Reservation) -> Vector {
        Vector {
            data,
            valid: None,
            heap: Vec::new(),
            settled: 0,
            constant: false,
            memory,
        }
    }

    /// This vector again as a new one of `len` rows, when it is of `form` and has the room;
    /// `false`, and nothing changed, when not. No cell of the old content stays (V2, V3).
    pub fn reuse(&mut self, form: impl Into<Form>, len: usize) -> bool {
        fn again<T: Copy + Default>(cells: &mut Vec<T>, len: usize) -> bool {
            let room = cells.capacity() >= len;
            if room {
                cells.clear();
                cells.resize(len, T::default());
            }
            room
        }
        let room = self.heap.capacity() <= KEPT_HEAP
            && self.form() == form.into()
            && self.elements_mut().is_none_or(|e| e.charged() <= KEPT_HEAP)
            && each!(&mut self.data, cells => again(cells, len));
        if room {
            if let Some(elements) = self.elements_mut() {
                // The elements of the arrays that were here go with them.
                elements.truncate(0);
            }
            self.forget_nulls();
            self.heap.clear();
            self.settled = 0;
            self.constant = false;
        }
        room
    }

    /// This vector of one row as the value of every row of any batch.
    pub fn into_constant(mut self) -> Result<Vector, ExecError> {
        self.make_constant()?;
        Ok(self)
    }

    /// [`Vector::into_constant`] where it is, so that one behind an `Arc` that nobody else
    /// holds is written again and again: `reuse`, the value, `make_constant`.
    pub fn make_constant(&mut self) -> Result<(), ExecError> {
        if self.len() != 1 {
            return Err(no_row());
        }
        self.constant = true;
        Ok(())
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
        T::cells(&self.data).ok_or_else(wrong_form)
    }

    /// The cells as `T`, to write.
    pub fn cells_mut<T: Cell>(&mut self) -> Result<&mut [T], ExecError> {
        T::cells_mut(&mut self.data).ok_or_else(wrong_form)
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
            if row >= self.len() {
                return Err(no_row());
            }
            if null {
                self.valid = Some(filled(true, self.len(), 0, &mut self.memory)?);
            }
        }
        self.mark(row, null)
    }

    /// [`Vector::set_null`] of a row that is known to be there, with a value now.
    #[inline]
    fn has_value(&mut self, row: usize) -> Result<(), ExecError> {
        if self.valid.is_none() {
            return Ok(());
        }
        self.mark(row, false)
    }

    fn mark(&mut self, row: usize, null: bool) -> Result<(), ExecError> {
        if let Some(valid) = &mut self.valid {
            *valid.get_mut(row).ok_or_else(no_row)? = !null;
        }
        Ok(())
    }

    /// Every value there is one, whatever was said of it. The list goes, and its charge.
    pub(crate) fn forget_nulls(&mut self) {
        if let Some(valid) = self.valid.take() {
            self.memory.shrink(valid.capacity());
        }
    }

    /// Make every row before `end` NULL where one of `args` is.
    pub fn set_nulls_of(&mut self, args: &[Arc<Vector>], end: usize) -> Result<(), ExecError> {
        let mut valid = match self.valid.take() {
            Some(valid) => valid,
            None => filled(true, self.len(), 0, &mut self.memory)?,
        };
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
        match self.form() {
            Form::Scalar(kind) => Some(kind),
            Form::Array(_) => None,
        }
    }

    /// The form of its cells.
    pub fn form(&self) -> Form {
        Form::Scalar(match &self.data {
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
            Data::Array(_, elements) => {
                // The elements of an array are never arrays: no other call makes them.
                return Form::Array(elements.kind().unwrap_or(Kind::Bytes));
            }
        })
    }

    /// Make every value NULL.
    pub fn set_all_null(&mut self) -> Result<(), ExecError> {
        if let Some(valid) = &mut self.valid {
            valid.fill(false);
            return Ok(());
        }
        self.valid = Some(filled(false, self.len(), 0, &mut self.memory)?);
        Ok(())
    }

    /// The bytes of a span of this vector.
    #[inline]
    pub fn bytes(&self, span: Span) -> Result<&[u8], ExecError> {
        let range = span.range();
        range
            .and_then(|range| self.heap.get(range))
            .ok_or_else(no_row)
    }

    /// Put bytes in the heap and give their span.
    pub fn store(&mut self, bytes: &[u8]) -> Result<Span, ExecError> {
        let start = self.heap.len();
        self.put(bytes)?;
        self.since(start)
    }

    /// Add bytes to the heap, which stays within what a [`Span`] can name.
    #[inline]
    fn put(&mut self, bytes: &[u8]) -> Result<(), ExecError> {
        let end = self.heap.len().saturating_add(bytes.len());
        if u32::try_from(end).is_err() {
            return Err(full(bytes.len()));
        }
        room(&mut self.heap, end, &mut self.memory)?;
        self.heap.extend_from_slice(bytes);
        Ok(())
    }

    /// The span from `start` to the heap's end.
    #[inline]
    fn since(&self, start: usize) -> Result<Span, ExecError> {
        let len = self.heap.len() - start;
        match (u32::try_from(start), u32::try_from(len)) {
            (Ok(start), Ok(len)) => Ok(Span { start, len }),
            _ => Err(full(len)),
        }
    }

    /// Begin a value that is written piece by piece, straight into the heap.
    pub fn writer(&mut self) -> Writer<'_> {
        Writer {
            start: self.heap.len(),
            vector: self,
            refused: None,
            finished: false,
        }
    }

    /// Write a [`Kind::Bytes`] value. When it is refused the vector is as it was.
    pub fn set_bytes(&mut self, row: usize, bytes: &[u8]) -> Result<(), ExecError> {
        // First, for what is in the heap is not taken out again.
        if row >= self.cells::<Span>()?.len() {
            return Err(no_row());
        }
        let span = self.store(bytes)?;
        self.set_span(row, span)
    }

    #[inline]
    fn set_span(&mut self, row: usize, span: Span) -> Result<(), ExecError> {
        *self.cells_mut::<Span>()?.get_mut(row).ok_or_else(no_row)? = span;
        self.has_value(row)
    }

    /// The bytes of a [`Kind::Bytes`] value, whatever its NULL says.
    #[inline]
    pub fn get_bytes(&self, row: usize) -> Result<&[u8], ExecError> {
        let cells = self.cells::<Span>()?;
        let span = cells.get(row * self.stride()).ok_or_else(no_row)?;
        self.bytes(*span)
    }

    /// [`Vector::get_bytes`] of a text.
    pub fn get_text(&self, row: usize) -> Result<&str, ExecError> {
        std::str::from_utf8(self.get_bytes(row)?)
            .map_err(|_| ExecError::Internal("a text that is not UTF-8"))
    }

    /// Add `more` rows at the end, none NULL. When it is refused the vector has the rows it had.
    /// A constant has one row for all, and takes none.
    pub fn extend(&mut self, more: usize) -> Result<(), ExecError> {
        fn fill<T: Copy + Default>(cells: &mut Vec<T>, len: usize) {
            cells.resize(len, T::default());
        }
        if self.constant {
            return Err(ExecError::Internal("a constant with more than its row"));
        }
        let len = self.len().checked_add(more).ok_or_else(|| full(more))?;
        let memory = &mut self.memory;
        each!(&mut self.data, cells => room(cells, len, memory))?;
        if let Some(valid) = &mut self.valid {
            room(valid, len, memory)?;
            valid.resize(len, true);
        }
        each!(&mut self.data, cells => fill(cells, len));
        Ok(())
    }

    /// Drop the rows from `len` on, and what lies in the heap behind the values that are left.
    /// The buffers stay, and their charge. So an operator that keeps rows in several vectors
    /// takes back those that one of them was granted when the next is refused. It goes through
    /// the rows that are left.
    pub fn truncate(&mut self, len: usize) {
        if len >= self.len() {
            return;
        }
        fn end(spans: impl Iterator<Item = Span>) -> usize {
            let ends = spans.map(|span| span.range().map_or(0, |range| range.end));
            ends.max().unwrap_or(0)
        }
        self.cut(len);
        let heap = match &self.data {
            Data::Bytes(cells) => end(cells.iter().copied()),
            Data::Numeric(cells) => end(cells.iter().filter_map(|cell| match cell {
                Num::Big(span) => Some(*span),
                _ => None,
            })),
            Data::Array(cells, _) => end(cells.iter().map(|cell| cell.shape)),
            _ => 0,
        };
        self.heap.truncate(heap);
        if let Data::Array(cells, elements) = &mut self.data {
            elements.truncate(end(cells.iter().map(|cell| cell.elements)));
        }
        // One that has no row left is a column again.
        self.constant &= len > 0;
    }

    /// The rows from `len` on go, and what they point to stays.
    fn cut(&mut self, len: usize) {
        each!(&mut self.data, cells => cells.truncate(len));
        if let Some(valid) = &mut self.valid {
            valid.truncate(len);
        }
    }

    /// What values have taken of the heap, and for arrays how many elements and what those have
    /// taken.
    fn written(&self) -> usize {
        self.heap.len()
            + match &self.data {
                Data::Array(_, elements) => elements.len() + elements.written(),
                _ => 0,
            }
    }

    /// What the value of a row has of what is [`Vector::written`]: nothing when it is NULL.
    fn living(&self, row: usize) -> usize {
        if self.is_null(row) {
            return 0;
        }
        match &self.data {
            Data::Bytes(cells) => cells[row].len as usize,
            Data::Numeric(cells) => match cells[row] {
                Num::Big(span) => span.len as usize,
                _ => 0,
            },
            Data::Array(cells, elements) => {
                let ArrayCell {
                    elements: of,
                    shape,
                } = cells[row];
                let own = (of.len as usize).saturating_add(shape.len as usize);
                let all = of.range().into_iter().flatten();
                let all = all.filter(|at| *at < elements.len());
                all.fold(own, |sum, at| sum.saturating_add(elements.living(at)))
            }
            _ => 0,
        }
    }

    /// Give back the memory of values that were written over, when that is more than half of
    /// what is there. An operator calls it after every batch, or after every value where one
    /// may be long: it compares two numbers, and looks at the values only when twice as much
    /// is there as when it last did. No span of before is good after it. When it is refused the
    /// vector is as it was.
    pub fn tidy(&mut self) -> Result<(), ExecError> {
        let written = self.written();
        let settled = |count| u32::try_from(count).unwrap_or(u32::MAX);
        if written / 2 <= (self.settled as usize).max(self.len()) {
            return Ok(());
        }
        let living =
            (0..self.len()).fold(0, |sum: usize, row| sum.saturating_add(self.living(row)));
        if living > written / 2 {
            self.settled = settled(written);
            return Ok(());
        }
        let account = Arc::clone(self.memory.account());
        let mut new = Vector::new(self.form(), 0, &account)?;
        new.append(self, 0..self.len())?;
        (new.settled, new.constant) = (settled(living), self.constant);
        *self = new;
        Ok(())
    }

    /// Add these rows of `from`, NULLs included, at the end: how an operator copies what it
    /// keeps into a vector of its own account. When it is refused the vector has the rows it
    /// had. Values of another form are refused, though there be none of them.
    pub fn append<R>(&mut self, from: &Vector, rows: R) -> Result<(), ExecError>
    where
        R: ExactSizeIterator<Item = usize> + Clone,
    {
        fn pick<T: Copy>(
            to: &mut [T],
            of: &[T],
            rows: impl Iterator<Item = usize>,
        ) -> Result<(), ExecError> {
            for (to, at) in to.iter_mut().zip(rows) {
                *to = *of.get(at).ok_or_else(no_row)?;
            }
            Ok(())
        }
        if self.form() != from.form() {
            return Err(wrong_form());
        }
        let (first, step) = (self.len(), from.stride());
        let (bytes, elements) = (self.heap.len(), self.elements_mut().map(|e| e.len()));
        self.extend(rows.len())?;
        let cells = rows.clone().map(|row| row * step);
        let done = match (&mut self.data, &from.data) {
            (Data::Bool(to), Data::Bool(of)) => pick(&mut to[first..], of, cells),
            (Data::Int2(to), Data::Int2(of)) => pick(&mut to[first..], of, cells),
            (Data::Int4(to), Data::Int4(of)) => pick(&mut to[first..], of, cells),
            (Data::Int8(to), Data::Int8(of)) => pick(&mut to[first..], of, cells),
            (Data::Float4(to), Data::Float4(of)) => pick(&mut to[first..], of, cells),
            (Data::Float8(to), Data::Float8(of)) => pick(&mut to[first..], of, cells),
            (Data::Interval(to), Data::Interval(of)) => pick(&mut to[first..], of, cells),
            (Data::Uuid(to), Data::Uuid(of)) => pick(&mut to[first..], of, cells),
            // What has bytes or elements of its own, value by value, its NULL with it.
            _ => {
                let mut rows = rows.clone().zip(first..);
                rows.try_for_each(|(row, to)| self.copy(to, from, row))
            }
        };
        let done = done.and_then(|()| {
            if from.valid.is_none() {
                return Ok(());
            }
            let mut nulls = rows.zip(first..).filter(|(row, _)| from.is_null(*row));
            nulls.try_for_each(|(_, to)| self.set_null(to, true))
        });
        if done.is_err() {
            self.cut(first);
            self.heap.truncate(bytes);
            if let (Some(mine), Some(len)) = (self.elements_mut(), elements) {
                mine.truncate(len);
            }
        }
        done
    }

    fn elements_mut(&mut self) -> Option<&mut Vector> {
        match &mut self.data {
            Data::Array(_, elements) => Some(elements),
            _ => None,
        }
    }

    /// Copy one value of `from`, NULL included, into `row`.
    pub fn copy(&mut self, row: usize, from: &Vector, from_row: usize) -> Result<(), ExecError> {
        let at = from_row * from.stride();
        if from.is_null(from_row) {
            // A row that is not there, or a value of another type, is no NULL.
            if at >= from.len() {
                return Err(no_row());
            }
            if self.form() != from.form() {
                return Err(wrong_form());
            }
            return self.set_null(row, true);
        }
        fn put<T: Copy>(to: &mut [T], row: usize, from: &[T], at: usize) -> Result<(), ExecError> {
            *to.get_mut(row).ok_or_else(no_row)? = *from.get(at).ok_or_else(no_row)?;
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
                let cell = match *of.get(at).ok_or_else(no_row)? {
                    Num::Big(_) if row >= self.len() => return Err(no_row()),
                    Num::Big(span) => Num::Big(self.store(from.bytes(span)?)?),
                    other => other,
                };
                *self.cells_mut::<Num>()?.get_mut(row).ok_or_else(no_row)? = cell;
            }
            (Data::Array(_, _), Data::Array(of, elements)) => {
                let cell = *of.get(at).ok_or_else(no_row)?;
                let shape = from.bytes(cell.shape)?;
                return self.set_array(row, elements, cell.elements, shape);
            }
            _ => return Err(wrong_form()),
        }
        self.has_value(row)
    }

    /// Write an array: the elements at `of` in `elements`, and its shape's bytes
    /// ([`ArrayCell::shape`]). When it is refused the vector has the values it had.
    pub fn set_array(
        &mut self,
        row: usize,
        elements: &Vector,
        of: Span,
        shape: &[u8],
    ) -> Result<(), ExecError> {
        let Data::Array(arrays, mine) = &self.data else {
            return Err(wrong_form());
        };
        if row >= arrays.len() {
            return Err(no_row());
        }
        // As a heap's bytes: the elements of all the arrays are counted by a u32.
        let (first, len) = (mine.len(), of.len as usize);
        let start = u32::try_from(first).map_err(|_| full(len))?;
        u32::try_from(first.saturating_add(len)).map_err(|_| full(len))?;
        let bytes = self.heap.len();
        let shape = self.store(shape)?;
        let Data::Array(arrays, mine) = &mut self.data else {
            return Err(wrong_form());
        };
        let done = match of.range() {
            Some(rows) => mine.append(elements, rows),
            None => Err(no_row()),
        };
        done.inspect_err(|_| self.heap.truncate(bytes))?;
        let elements = Span { start, len: of.len };
        arrays[row] = ArrayCell { elements, shape };
        self.has_value(row)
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

/// A variable-length value while it is written: digits, an array's text, a text put together
/// from many. Its pieces go into the vector's heap at once, so nothing is held twice and
/// nothing uncharged. Dropped before it is finished, it leaves nothing behind.
///
/// A piece that was refused is never passed over: [`Writer::finish`] and [`Writer::span`] give
/// the refusal again, so that no value has a hole. That is how `write!` is used, which cannot
/// say why it failed.
#[derive(Debug)]
pub struct Writer<'v> {
    vector: &'v mut Vector,
    start: usize,
    refused: Option<ExecError>,
    finished: bool,
}

impl Writer<'_> {
    /// Add a piece.
    #[inline]
    pub fn push(&mut self, piece: &[u8]) -> Result<(), ExecError> {
        self.vector
            .put(piece)
            .inspect_err(|refused| self.refused = Some(refused.clone()))
    }

    /// What is written so far.
    pub fn written(&self) -> &[u8] {
        &self.vector.heap[self.start..]
    }

    /// End the value and give its span, for a cell that holds one, as [`Num::Big`].
    pub fn span(mut self) -> Result<Span, ExecError> {
        let span = self.end()?;
        self.finished = true;
        Ok(span)
    }

    /// End the value: it is the row's of a [`Kind::Bytes`] vector.
    pub fn finish(mut self, row: usize) -> Result<(), ExecError> {
        let span = self.end()?;
        self.vector.set_span(row, span)?;
        self.finished = true;
        Ok(())
    }

    fn end(&mut self) -> Result<Span, ExecError> {
        match self.refused.take() {
            Some(refused) => Err(refused),
            None => self.vector.since(self.start),
        }
    }
}

impl std::fmt::Write for Writer<'_> {
    fn write_str(&mut self, piece: &str) -> std::fmt::Result {
        self.push(piece.as_bytes()).map_err(|_| std::fmt::Error)
    }
}

impl Drop for Writer<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.vector.heap.truncate(self.start);
        }
    }
}
