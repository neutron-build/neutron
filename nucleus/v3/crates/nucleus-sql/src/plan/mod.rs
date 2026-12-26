//! From a bound statement to its rows: the physical plan and its run (PLAN-v3 §3.6).
//!
//! Invariants owned:
//! - **H1** — the plan is the statement **as it is written**: FROM, WHERE, GROUP BY, HAVING, the
//!   select list, DISTINCT, ORDER BY, OFFSET and LIMIT, each evaluated where it stands. No rule
//!   is here. What PG 17's planner changes first (constants folded, conditions moved or put in
//!   another order, subqueries pulled up, columns nobody reads left out) are the cards C-3-1
//!   to C-3-6, each a file beside this one. Until they are there a statement that
//!   raises nothing has the rows of 17.11, but it may raise an error that 17.11 never comes to, or
//!   miss one that 17.11 raises as it folds, and its volatile calls may be others.
//! - **H2** — a plan holds nothing of a run. It can be kept, shared by threads and run again with
//!   other parameters, as a prepared statement is.
//! - **H3** — a form that has no operator yet is 0A000 with its name when the plan is built, so
//!   that nothing of the statement has run.
//! - **H4** — what an operator keeps is charged to an account of its own of `op_mem` bytes below
//!   the statement's ([`Making::account`]), which lives as long as the operator.
//! - **H5** — a plan that calls a volatile function runs with batches of one row, so that its
//!   calls come in the order of PG 17's.
//!
//! **An arm** is the file of one operator: how it is planned, and how it is made for a run. Each
//! of [`join`], [`aggregate`], [`sort`], [`set`] and [`modify`] refuses until its card fills it,
//! and that card changes no other file here: the step has its variant and its calls already.

use std::sync::Arc;

use nucleus_exec::ExecError;
use nucleus_exec::memory::List;
use nucleus_exec::program::Program;
use nucleus_exec::scan::RelationId;

mod build;
mod run;

pub mod aggregate;
pub mod join;
pub mod modify;
pub mod set;
pub mod sort;

pub use build::Planner;
pub use run::{Making, Run};

/// How a statement's rows are made.
#[derive(Debug)]
pub struct Plan {
    root: Node,
    volatile: bool,
}

/// One pipeline: where its rows come from, and what they go through, the first step first.
#[derive(Debug)]
pub struct Node {
    /// The source.
    pub origin: Origin,
    /// The operators.
    pub steps: List<Step>,
}

/// Where the rows of a pipeline come from.
#[derive(Debug)]
pub enum Origin {
    /// Columns of a table, by their attribute numbers.
    Scan {
        /// The table.
        relation: RelationId,
        /// The columns, in the order the scan gives them.
        columns: Vec<u16>,
    },
    /// Rows that the statement writes: a program for each, which reads no column.
    Values(Arc<List<Program>>),
}

/// One operator of a plan.
#[derive(Debug)]
pub enum Step {
    /// The rows for which a program's conditions are true.
    Filter(Arc<Program>),
    /// Conditions that read no column, asked once before the first row.
    Once(Arc<Program>),
    /// A program's outputs as the columns.
    Project(Arc<Program>),
    /// OFFSET and LIMIT, each the first output of a program that reads no column.
    Limit {
        /// How many rows are left out.
        offset: Option<Arc<Program>>,
        /// How many are given.
        count: Option<Arc<Program>>,
    },
    /// Cards C-4c-1 and C-4d-1.
    Join(join::Join),
    /// Card C-4e-1.
    Aggregate(aggregate::Aggregate),
    /// Card C-4f-1.
    Sort(sort::Sort),
    /// The card after C-4e-1.
    Set(set::Set),
    /// Card C-4g.
    Modify(modify::Modify),
}

fn unsupported(what: &str) -> ExecError {
    ExecError::NotSupported(what.to_owned())
}
