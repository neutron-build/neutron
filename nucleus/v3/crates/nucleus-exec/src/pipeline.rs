//! A pipeline: one source and the operators its rows are pushed through (PLAN-v3 §3.6).
//!
//! Invariants owned:
//! - **D1** — batches go through depth first: everything that comes of a batch has left the
//!   last operator before the next is asked for. So a row's effects, an error included, come
//!   in the order PG 17's row at a time gives them.
//! - **D2** — an operator's fault is raised after the rows it gave before it have gone
//!   through all operators below, and not at all when one of these has had enough.
//! - **D3** — an operator that is refused memory for a batch is given its halves, and 53200 is
//!   the statement's only when one row is refused.
//! - **D4** — a cancel is seen before each step.
//! - **D5** — an error is final: asked again, a pipeline gives it again and never the end.
//!
//! The driver holds what is left to do in a list, so its depth of calls does not grow with
//! the number of operators, and charges the list, which does; and it stops between two
//! batches whenever the caller likes, which is a cursor.

use crate::batch::Batch;
use crate::context::Context;
use crate::error::ExecError;
use crate::memory::List;
use crate::scan::Source;

/// What an operator gives for one call.
#[derive(Debug, Default)]
pub struct Given {
    /// Rows.
    pub batch: Option<Batch>,
    /// There are more for the same input: [`Operator::more`] is called when these are through.
    pub more: bool,
    /// The error of the row after those given, and after those of [`Given::more`].
    pub fault: Option<ExecError>,
    /// It needs no further input, whatever is left of it: it is given no batch after this and
    /// is not told of the end. What it has itself still comes, the rest that `more` promises
    /// and its `fault` too.
    pub enough: bool,
}

/// An operator of a pipeline.
///
/// An `Err` is of the whole call. [`ExecError::OutOfMemory`] from [`Operator::push`] must
/// leave the operator as it was, for it is given the batch again in halves (D3); one that
/// cannot be undone goes in [`Given::fault`], which is raised as it is. A row's own error
/// goes there too, with the rows before it in [`Given::batch`].
pub trait Operator: std::fmt::Debug + Send {
    /// Take a batch, which has a row.
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError>;

    /// Whether it needs any input at all. It is asked once, before the first row: LIMIT 0
    /// evaluates nothing.
    fn wants_input(&self) -> bool {
        true
    }

    /// Go on with what [`Given::more`] promised.
    fn more(&mut self, _cx: &Context) -> Result<Given, ExecError> {
        Err(ExecError::Internal("an operator promised more than it has"))
    }

    /// The input is at its end. An operator is not told of it once it has had enough
    /// ([`Given::enough`]) or when it wants no input: what it owes then it promises by
    /// [`Given::more`], and rows kept for here would be lost without an error.
    fn finish(&mut self, _cx: &Context) -> Result<Given, ExecError> {
        Ok(Given::default())
    }
}

#[derive(Debug)]
enum Work {
    Push(usize, Batch),
    More(usize),
    Finish(usize),
    Raise(usize, ExecError),
}

impl Work {
    fn operator(&self) -> usize {
        match self {
            Work::Push(at, _) | Work::More(at) | Work::Finish(at) | Work::Raise(at, _) => *at,
        }
    }
}

/// A source and its operators. It is a source itself, so an operator that must see all of
/// its other input (a sort, a hash join's build side) pulls it from a pipeline of its own.
#[derive(Debug)]
pub struct Pipeline {
    source: Box<dyn Source>,
    operators: Vec<Box<dyn Operator>>,
    /// What is left to do, the next last; no list before the first call, which brings the
    /// account.
    work: Option<List<Work>>,
    started: bool,
    ended: bool,
    /// The error it ended with.
    failed: Option<ExecError>,
}

impl Pipeline {
    /// A pipeline that has not started.
    pub fn new(source: Box<dyn Source>, operators: Vec<Box<dyn Operator>>) -> Pipeline {
        Pipeline {
            source,
            operators,
            work: None,
            started: false,
            ended: false,
            failed: None,
        }
    }

    fn work(&mut self, cx: &Context) -> &mut List<Work> {
        self.work.get_or_insert_with(|| List::new(&cx.account))
    }

    /// No input after this, and [`Operator::finish`] for the operators from `first` on.
    fn end(&mut self, cx: &Context, first: usize) -> Result<(), ExecError> {
        if !std::mem::replace(&mut self.ended, true) {
            let finish = (first..self.operators.len()).rev();
            let count = finish.len();
            let work = self.work(cx);
            work.extend(finish.map(Work::Finish))?;
            // Behind all that is left to do.
            work.rotate_right(count);
        }
        Ok(())
    }

    fn given(&mut self, cx: &Context, at: usize, given: Given) -> Result<(), ExecError> {
        if given.enough {
            // Its input goes, and what gives it. The error it told of before stays: that is
            // of rows it has taken.
            self.work(cx).retain(|work| match work {
                Work::Raise(by, _) => *by >= at,
                other => other.operator() > at,
            });
            self.end(cx, at + 1)?;
        }
        let work = self.work(cx);
        if let Some(error) = given.fault {
            work.push(Work::Raise(at, error))?;
        }
        if given.more {
            work.push(Work::More(at))?;
        }
        if let Some(batch) = given.batch {
            work.push(Work::Push(at + 1, batch))?;
        }
        Ok(())
    }

    fn step(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        if cx.batch_rows == 0 {
            // A batch would be cut into nothing and itself for ever.
            return Err(ExecError::Internal("batches of no row"));
        }
        if !std::mem::replace(&mut self.started, true) {
            let mut operators = self.operators.iter();
            if let Some(at) = operators.rposition(|operator| !operator.wants_input()) {
                self.end(cx, at + 1)?;
            }
        }
        loop {
            cx.interrupted()?;
            let Some(work) = self.work(cx).pop() else {
                if self.ended {
                    return Ok(None);
                }
                match self.source.next(cx)? {
                    Some(batch) => self.work(cx).push(Work::Push(0, batch))?,
                    None => self.end(cx, 0)?,
                }
                continue;
            };
            let at = work.operator();
            let given = match work {
                Work::Raise(_, error) => return Err(error),
                Work::Push(_, batch) if batch.is_empty() => continue,
                Work::Push(_, batch) if batch.count() > cx.batch_rows => {
                    self.halves(cx, at, &batch, cx.batch_rows)?;
                    continue;
                }
                Work::Push(_, batch) => match self.operators.get_mut(at) {
                    None => return Ok(Some(batch)),
                    Some(operator) => match operator.push(cx, &batch) {
                        Err(ExecError::OutOfMemory { .. }) if batch.count() > 1 => {
                            let half = batch.count() / 2;
                            self.halves(cx, at, &batch, half)?;
                            continue;
                        }
                        given => given?,
                    },
                },
                Work::More(_) => self.operators[at].more(cx)?,
                Work::Finish(_) => self.operators[at].finish(cx)?,
            };
            self.given(cx, at, given)?;
        }
    }

    /// The first `first` rows of a batch now and the rest after them. They are the same
    /// batch's, so that a cut for want of memory wants a place in this list at most.
    fn halves(
        &mut self,
        cx: &Context,
        at: usize,
        batch: &Batch,
        first: usize,
    ) -> Result<(), ExecError> {
        let work = self.work(cx);
        work.push(Work::Push(at, batch.part(first, usize::MAX)))?;
        work.push(Work::Push(at, batch.part(0, first)))
    }
}

impl Source for Pipeline {
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        if let Some(error) = &self.failed {
            // An operator that pulled from this pipeline and was given its rows again (D3)
            // would take `None` for the end of an input it has seen a part of.
            return Err(error.clone());
        }
        let next = self.step(cx);
        if let Err(error) = &next {
            self.work = None;
            self.failed = Some(error.clone());
        }
        next
    }
}
