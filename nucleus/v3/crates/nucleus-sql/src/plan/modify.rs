//! INSERT, UPDATE and DELETE: card C-4g.

use nucleus_exec::ExecError;
use nucleus_exec::pipeline::Operator;

use super::build::{Build, Built};
use super::{Making, unsupported};
use crate::BoundStatement;

/// The step. There is none yet.
#[derive(Debug)]
pub enum Modify {}

impl Modify {
    pub(super) fn operator(&self, _: &Making<'_>) -> Result<Box<dyn Operator>, ExecError> {
        match *self {}
    }
}

/// The rows of RETURNING, and the change.
pub(super) fn changed(_: &mut Build<'_, '_>, _: &BoundStatement) -> Result<Built, ExecError> {
    Err(unsupported("INSERT, UPDATE and DELETE"))
}
