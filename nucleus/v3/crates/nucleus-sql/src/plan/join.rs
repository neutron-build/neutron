//! Joins: cards C-4c-1 (hash) and C-4d-1 (nested loop, merge).

use nucleus_exec::ExecError;
use nucleus_exec::pipeline::Operator;

use super::build::{Build, Built};
use super::{Making, unsupported};
use crate::statement::FromItem;

/// The step. There is none yet.
#[derive(Debug)]
pub enum Join {}

impl Join {
    pub(super) fn operator(&self, _: &Making<'_>) -> Result<Box<dyn Operator>, ExecError> {
        match *self {}
    }
}

/// The rows of a FROM of several entries. [`Build::entry`] gives those of one, and the layout of
/// two is one after the other.
pub(super) fn joined(_: &mut Build<'_, '_>, _: &[FromItem]) -> Result<Built, ExecError> {
    Err(unsupported("a join"))
}
