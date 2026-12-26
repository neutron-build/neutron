//! GROUP BY, the aggregates and HAVING: card C-4e-1.

use nucleus_exec::ExecError;
use nucleus_exec::pipeline::Operator;

use super::build::{Build, Built};
use super::{Making, unsupported};
use crate::BoundSelect;

/// The step. There is none yet.
#[derive(Debug)]
pub enum Aggregate {}

impl Aggregate {
    pub(super) fn operator(&self, _: &Making<'_>) -> Result<Box<dyn Operator>, ExecError> {
        match *self {}
    }
}

/// The groups of these rows, for which HAVING is true. What comes after reads the keys and the
/// aggregates as columns.
pub(super) fn grouped(
    _: &mut Build<'_, '_>,
    _: &BoundSelect,
    _: Built,
) -> Result<Built, ExecError> {
    Err(unsupported("GROUP BY and aggregates"))
}
