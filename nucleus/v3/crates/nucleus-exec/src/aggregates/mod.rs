//! The aggregates: what each keeps of a group, one row for each of PG 17's by its `pg_proc` OID.
//!
//! Invariants owned:
//! - **A1, two steps**: [`States::prepare`] asks for all the memory that a batch wants, and may be
//!   refused; [`States::apply`] asks for none. So an operator prepares all its aggregates, takes
//!   back what was prepared when one is refused ([`States::truncate`]), and is given the batch
//!   again in halves: no row is ever counted twice, and none is left out.
//! - **A2** — rows are applied in the order they come, as PG 17's transition function is called.
//!   The fault told of is the first row's.
//! - **A3, NULL**: every aggregate here has a strict transition: it is given no row whose argument
//!   is NULL. A group that was given none is NULL, and 0 for `count`.
//!
//! An aggregate that is not here has no row: its caller says so by its OID, 0A000. `sum` and `avg`
//! of numeric want the arithmetic of card C-4b-F2, those of interval that of card C-4b-F4.

pub mod basic;

use std::ops::Range;
use std::sync::Arc;

use crate::error::ExecError;
use crate::functions::Fault;
use crate::memory::Account;
use crate::types::Type;
use crate::vector::Vector;

/// Rows of a batch for one aggregate, those alone that it counts.
#[derive(Debug, Clone, Copy)]
pub struct Input<'a> {
    /// The argument; none for `count(*)`.
    pub argument: Option<&'a Vector>,
    /// Each row and its group, in the order the rows came.
    pub rows: &'a [(u16, u32)],
}

impl<'a> Input<'a> {
    pub(crate) fn column(&self) -> Result<&'a Vector, ExecError> {
        let none = ExecError::Internal("an aggregate without its argument");
        self.argument.ok_or(none)
    }
}

/// What one aggregate keeps of each group.
pub trait States: std::fmt::Debug + Send {
    /// Room for so many groups, the new ones without a row, and for what these rows bring. After an
    /// `Err` the caller calls [`States::truncate`]; after `Ok` that, or [`States::apply`].
    fn prepare(&mut self, input: Input<'_>, groups: usize) -> Result<(), ExecError>;

    /// Count the rows that were prepared. The fault of the first that has one ends it: that is the
    /// statement's error, so what the groups hold after it has no meaning.
    fn apply(&mut self, input: Input<'_>) -> Result<Option<Fault>, ExecError>;

    /// Back to the first `groups` groups, with nothing prepared. It charges nothing.
    fn truncate(&mut self, groups: usize);

    /// The values of these groups, charged to `account`.
    fn give(&self, groups: Range<usize>, account: &Arc<dyn Account>) -> Result<Vector, ExecError>;
}

/// The states of one call in a plan, for an argument of this type.
type Make = fn(Option<Type>, &Arc<dyn Account>) -> Result<Box<dyn States>, ExecError>;

/// An aggregate.
#[derive(Debug)]
pub struct Aggregate {
    /// Its `pg_proc` OID.
    pub oid: u32,
    /// Its name, for a message to a developer.
    pub name: &'static str,
    /// How many arguments it takes.
    pub args: usize,
    make: Make,
}

impl Aggregate {
    const fn new(oid: u32, name: &'static str, args: usize, make: Make) -> Aggregate {
        Aggregate {
            oid,
            name,
            args,
            make,
        }
    }

    /// The states of a call, without a group. 0A000 for an argument of a type whose values it
    /// cannot tell apart yet.
    pub fn states(
        &self,
        argument: Option<Type>,
        account: &Arc<dyn Account>,
    ) -> Result<Box<dyn States>, ExecError> {
        if usize::from(argument.is_some()) != self.args {
            return Err(ExecError::Internal(
                "an aggregate with a number of arguments it does not take",
            ));
        }
        (self.make)(argument, account)
    }
}

/// All aggregates.
pub fn aggregates() -> impl Iterator<Item = &'static Aggregate> {
    basic::AGGREGATES.iter()
}

/// The aggregate with this OID, when there is one here.
pub fn aggregate(oid: u32) -> Option<&'static Aggregate> {
    aggregates().find(|aggregate| aggregate.oid == oid)
}
