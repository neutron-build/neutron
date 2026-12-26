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
//! - **D4** — a cancel is seen before each step. An operator that goes through more than a
//!   batch of small values in one call (it sorts, it reads back what it spilled, it looks for a
//!   row that fits in a long list) asks [`Context::interrupted`] as it goes, about once for a
//!   batch's worth of it; what it pulls from a [`Source`] looks for itself.
//! - **D5** — an error is final: asked again, a pipeline gives it again and never the end.
//! - **D6** — before a row is asked for, every operator starts, the last one first, as PG 17
//!   goes down from the top of a plan. One that wants no input ends the start: what lies above
//!   it in the rows' way is neither started nor told of the end.
//! - **D7** — put back to its start, a pipeline gives what a new one would, whatever the run
//!   before came to: the end, an error or a caller that wanted no more.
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

/// What an operator says at its start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// It takes rows.
    Input,
    /// It needs none, as LIMIT 0 or an inner join with nothing on its other side. It is given no
    /// batch and is not told of the end, so it gives nothing; those below it end after it.
    Enough,
}

/// An operator of a pipeline.
///
/// A run is [`Operator::start`], then a `push` for each batch and `more` as often as it was
/// promised, then `finish`; or a part of this, for a run may end anywhere. Between two runs is
/// a [`Operator::reset`].
///
/// An `Err` is of the whole call. [`ExecError::OutOfMemory`] from [`Operator::push`] must
/// leave the operator as it was, for it is given the batch again in halves (D3); one that
/// cannot be undone goes in [`Given::fault`], which is raised as it is. **Memory refused while a
/// `push` reads another input is one of these**: the batch pulled there is gone and halves of
/// its own do not bring it back, so an `Err` would be an answer that lacks rows. A row's own
/// error goes there too, with the rows before it in [`Given::batch`].
///
/// Only a `push` has halves. Memory refused in `start`, `more` or `finish` is the statement's
/// 53200, though one row might have fitted: there the operator itself makes fewer rows, half
/// as many and half of that, and gives the refusal on only for one.
///
/// Its card proves it with the testkit's `Proof`.
pub trait Operator: std::fmt::Debug + Send {
    /// Before the first row of a run (D6), with this run's parameters: evaluate what PG 17
    /// evaluates before it asks for a row (LIMIT's and OFFSET's counts, a one-time filter, a
    /// window frame's offset), and pull the other side of a join where the plan has PG 17 read
    /// that first. **A one-time filter** is a WHERE, a HAVING or an inner join's ON that reads no
    /// column and no aggregate and calls nothing volatile: one with a volatile call is asked for
    /// each row, or each group, and for none when there is none.
    ///
    /// **A sub-select goes with the expression that it stands in.** In one of those it is
    /// evaluated here, when the evaluation comes to it, and its error comes though there is no
    /// row. Anywhere else (any other filter, an output, a sort key) it waits for the first row
    /// that comes to it, though it be one value for the whole run or a table made once, and when
    /// none does, its error never shows. What an index is searched for is the scan's, and is
    /// evaluated without a row too.
    ///
    /// A join that PG 17 has ask for a row of its input first pulls the other side at the first
    /// `push` instead, so that the error of that row comes first and none of the other side's
    /// comes when there is no row. Which it is, the plan says, as 17.11 does it:
    ///
    /// - a hash join that keeps the unmatched rows of the other side (RIGHT, FULL, RIGHT ANTI)
    ///   reads that side here, whatever the costs;
    /// - one that keeps those of its own input alone (LEFT, ANTI) reads its own first row first;
    /// - any other hash join, a semijoin too, goes by the costs: its own first row first when the
    ///   other side is dear;
    /// - a merge join and a nested loop read their own first row first, whichever rows they keep.
    ///
    /// A join that keeps the other side's unmatched rows and has seen none of its own by the end
    /// reads that side in [`Operator::finish`], whose errors come then.
    ///
    /// **Not as 17.11**: a hash join that has run before and keeps no unmatched rows reads its
    /// other side first there from the second run on. Here every run is as the first (D7), so
    /// when both sides have an error it may tell the other one of the two.
    ///
    /// An `Err` is the run's: memory that is refused here is 53200, unless the operator spills.
    fn start(&mut self, _cx: &Context) -> Result<Start, ExecError> {
        Ok(Start::Input)
    }

    /// Take a batch, which has a row.
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError>;

    /// Back to before the start, from wherever the run is: in the middle of `more`, after an
    /// error, or never begun. The next run gives what a new operator would. It keeps the
    /// buffers it can use again, and its own account, and charges nothing, so it cannot fail; it
    /// drops the batches it has in hand and resets the sources it pulls from. What it holds
    /// after any number of runs is what it holds after two.
    ///
    /// The next run is of the same statement, but may have other parameters: those of the
    /// outer row, in a nested loop. What was made from rows that read no parameter may be kept,
    /// as a hash table, but not what a run has marked in it, as the rows that had a match; what
    /// read one may be kept with the values it read, and be thrown away at the start when they
    /// are others. There is no default, so that nobody forgets it: an
    /// operator with nothing of a run in it says so with an empty body.
    fn reset(&mut self);

    /// Go on with what [`Given::more`] promised. An `Err` is final: see the trait's docs on
    /// memory that is refused here.
    fn more(&mut self, _cx: &Context) -> Result<Given, ExecError> {
        Err(ExecError::Internal("an operator promised more than it has"))
    }

    /// The input is at its end. An operator is not told of it once it has had enough
    /// ([`Given::enough`]): what it owes then it promises by [`Given::more`], and rows kept for
    /// here would be lost without an error. Nor is it told after [`Start::Enough`]. This may be
    /// the first call after the start, when there was no row: what a first `push` would have
    /// done and is still owed (a FULL JOIN's other side) is done here. An `Err` is final, as
    /// that of `more`.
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
            for at in (0..self.operators.len()).rev() {
                cx.interrupted()?;
                if self.operators[at].start(cx)? == Start::Enough {
                    self.end(cx, at + 1)?;
                    break;
                }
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

    fn reset(&mut self) {
        self.source.reset();
        for operator in &mut self.operators {
            operator.reset();
        }
        if let Some(work) = &mut self.work {
            // The batches go; the list's room stays.
            work.truncate(0);
        }
        (self.started, self.ended, self.failed) = (false, false, None);
    }
}
