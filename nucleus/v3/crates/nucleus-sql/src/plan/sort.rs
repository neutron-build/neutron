//! ORDER BY, DISTINCT and WITH TIES: card C-4f-1.

use nucleus_exec::ExecError;
use nucleus_exec::pipeline::Operator;

use super::build::{Build, Built};
use super::{Making, unsupported};
use crate::{BoundQuery, BoundSelect};

/// The step. There is none yet.
#[derive(Debug)]
pub enum Sort {}

impl Sort {
    pub(super) fn operator(&self, _: &Making<'_>) -> Result<Box<dyn Operator>, ExecError> {
        match *self {}
    }
}

/// The select list over these rows, sorted by the ORDER BY of `query` and without what DISTINCT
/// drops. The keys are evaluated with the select list, and are gone after. Without a `select` the
/// rows are those of a VALUES list or a set operation, and the keys are columns of them.
pub(super) fn sorted(
    _: &mut Build<'_, '_>,
    _: &BoundQuery,
    _: Option<&BoundSelect>,
    _: Built,
) -> Result<Built, ExecError> {
    Err(unsupported("ORDER BY, DISTINCT and WITH TIES"))
}
