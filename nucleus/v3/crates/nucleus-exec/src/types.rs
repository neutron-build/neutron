//! A type as a call knows it: its OID and modifier, and from these the form of its values,
//! its element type and its input and output functions (docs/C-2-binder.md §3.1).
//!
//! Invariant owned: **the form says how a value is stored, the type what it is.** date and
//! int4 are one [`Kind`] and print differently, text and jsonb are quoted differently in an
//! array. So whatever a function does by the type of a value, it does by a [`Type`] that its
//! call names, never by the form of a vector.

use crate::functions::{Function, function};
use crate::vector::{Form, Kind};

/// A type: its `pg_type` OID and its modifier, -1 for none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Type {
    /// Its OID.
    pub oid: u32,
    /// Its modifier. An array's is its elements'.
    pub typmod: i32,
}

/// `pg_type` of PG 17 for a type and its array: `oid`, `typarray`, `typinput`, `typoutput`.
struct Row(u32, u32, u32, u32);

const TYPES: &[Row] = &[
    Row(16, 1000, 1242, 1243),
    Row(17, 1001, 1244, 31),
    Row(20, 1016, 460, 461),
    Row(21, 1005, 38, 39),
    Row(23, 1007, 42, 43),
    Row(25, 1009, 46, 47),
    Row(700, 1021, 200, 201),
    Row(701, 1022, 214, 215),
    Row(1043, 1015, 1046, 1047),
    Row(1082, 1182, 1084, 1085),
    Row(1083, 1183, 1143, 1144),
    Row(1114, 1115, 1312, 1313),
    Row(1184, 1185, 1150, 1151),
    Row(1186, 1187, 1160, 1161),
    Row(1700, 1231, 1701, 1702),
    Row(2950, 2951, 2952, 2953),
    Row(3802, 3807, 3806, 3804),
];

/// `array_in` and `array_out`, every array type's.
const ARRAY: (u32, u32) = (750, 751);

impl Type {
    /// The type of that OID, without a modifier.
    pub const fn of(oid: u32) -> Type {
        Type { oid, typmod: -1 }
    }

    /// The form of its values; `None` for a type that no value here is of.
    pub fn form(self) -> Option<Form> {
        match self.element() {
            Some(element) => Kind::of(element.oid).map(Form::Array),
            None => Kind::of(self.oid).map(Form::Scalar),
        }
    }

    /// The type of its elements, when it is an array type.
    pub fn element(self) -> Option<Type> {
        let row = TYPES.iter().find(|row| row.1 == self.oid)?;
        Some(Type {
            oid: row.0,
            typmod: self.typmod,
        })
    }

    /// Its input function, when a family has it. It takes the text alone: the element type
    /// and the modifier, which PG 17 gives some of them as arguments, are
    /// [`crate::functions::Call::result`]'s.
    pub fn input(self) -> Option<&'static Function> {
        self.functions().and_then(|(input, _)| function(input))
    }

    /// Its output function, when a family has it.
    pub fn output(self) -> Option<&'static Function> {
        self.functions().and_then(|(_, output)| function(output))
    }

    fn functions(self) -> Option<(u32, u32)> {
        if self.element().is_some() {
            return Some(ARRAY);
        }
        let row = TYPES.iter().find(|row| row.0 == self.oid)?;
        Some((row.2, row.3))
    }
}
