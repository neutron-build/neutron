//! UNION, INTERSECT and EXCEPT: the card after C-4e-1.

use nucleus_exec::ExecError;
use nucleus_exec::pipeline::Operator;

use super::build::{Build, Built};
use super::{Making, unsupported};
use crate::statement::{SetExpr, SetOp};

/// The step. There is none yet.
#[derive(Debug)]
pub enum Set {}

impl Set {
    pub(super) fn operator(&self, _: &Making<'_>) -> Result<Box<dyn Operator>, ExecError> {
        match *self {}
    }
}

/// The rows of a chain of set operations, from left to right. Each step converts the rows so far and
/// its right side to its common types first ([`SetOp::left_casts`], [`SetOp::right_casts`]).
pub(super) fn combined(
    _: &mut Build<'_, '_>,
    _: &SetExpr,
    _: &[SetOp],
) -> Result<Built, ExecError> {
    Err(unsupported("UNION, INTERSECT and EXCEPT"))
}
