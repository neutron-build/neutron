//! A run of a plan: its operators, made anew.

use std::sync::Arc;

use nucleus_exec::memory::{Account, Capped};
use nucleus_exec::ops::{filter::Filter, limit::Limit, project::Project, values::Values};
use nucleus_exec::pipeline::{Operator, Pipeline};
use nucleus_exec::scan::{Source, Storage};
use nucleus_exec::{Batch, Context, ExecError};

use super::{Node, Origin, Plan, Step};

/// What the operators of a run are made with.
#[derive(Debug, Clone, Copy)]
pub struct Making<'a> {
    /// The run's.
    pub cx: &'a Context,
    /// The storage, in the statement's snapshot.
    pub storage: &'a dyn Storage,
    /// The most bytes that one operator keeps (docs/R-1-memory.md §7.1).
    pub op_mem: usize,
}

impl Making<'_> {
    /// An operator's own account (H4). Its constructor is given it, and an operator that holds
    /// more than one thing has them all in one.
    pub fn account(&self) -> Arc<dyn Account> {
        Capped::new(self.op_mem, Some(Arc::clone(&self.cx.account)))
    }

    /// The pipeline of a node, which is a source for an operator that pulls from it.
    pub fn pipeline(&self, node: &Node) -> Result<Pipeline, ExecError> {
        let source: Box<dyn Source> = match &node.origin {
            Origin::Scan { relation, columns } => self.storage.scan(self.cx, *relation, columns)?,
            Origin::Values(rows) => Box::new(Values::new(Arc::clone(rows))),
        };
        let mut operators: Vec<Box<dyn Operator>> = Vec::with_capacity(node.steps.len());
        for step in node.steps.iter() {
            operators.push(match step {
                Step::Filter(program) => Box::new(Filter::new(Arc::clone(program))),
                Step::Once(program) => Box::new(Filter::once(Arc::clone(program))),
                Step::Project(program) => Box::new(Project::new(Arc::clone(program))),
                Step::Limit { offset, count } => {
                    Box::new(Limit::new(offset.clone(), count.clone()))
                }
                Step::Join(step) => step.operator(self)?,
                Step::Aggregate(step) => step.operator(self)?,
                Step::Sort(step) => step.operator(self)?,
                Step::Set(step) => step.operator(self)?,
                Step::Modify(step) => step.operator(self)?,
            });
        }
        Ok(Pipeline::new(source, operators))
    }
}

/// One run of a plan. It is a cursor: it stands still between two batches, and may be dropped
/// at any time.
#[derive(Debug)]
pub struct Run {
    pipeline: Pipeline,
    cx: Context,
}

impl Run {
    /// A run with the account, the cancel, the parameters and the settings of `cx`. The rows are
    /// not asked for before [`Run::next_batch`], but the scans' places are charged here.
    pub fn new(
        plan: &Plan,
        cx: &Context,
        storage: &dyn Storage,
        op_mem: usize,
    ) -> Result<Run, ExecError> {
        let mut cx = cx.clone();
        if plan.volatile {
            // H5.
            cx.batch_rows = 1;
        }
        let making = Making {
            cx: &cx,
            storage,
            op_mem,
        };
        let pipeline = making.pipeline(&plan.root)?;
        Ok(Run { pipeline, cx })
    }

    /// The next rows, or `None` after the last. An error is final: it comes again.
    pub fn next_batch(&mut self) -> Result<Option<Batch>, ExecError> {
        self.pipeline.next(&self.cx)
    }

    /// Back to before the first row, whatever came of the run.
    pub fn reset(&mut self) {
        self.pipeline.reset();
    }
}
