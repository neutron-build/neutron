//! A table in memory behind the scan seam, LIMIT, a check of what an operator owes, and what a
//! pipeline gives as text.
//!
//! **Nothing here counts towards a phase criterion** (PLAN-v3 §8) or towards a test that a
//! spec names: the rows of a table come from the storage engine there, and LIMIT is card
//! C-4g's.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use nucleus_exec::context::{Cause, Interrupt};
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::pipeline::{Given, Operator, Pipeline, Start};
use nucleus_exec::scan::{RelationId, Source, Storage};
use nucleus_exec::{Batch, Context, ExecError, Kind, MAX_ROWS, Vector};

use crate::values::{Got, Value, read, vector};

/// A table of the double.
#[derive(Debug, Clone)]
pub struct Table {
    /// By attribute number from 1.
    pub kinds: Vec<Kind>,
    /// The rows, in their order.
    pub rows: Vec<Vec<Value>>,
    /// Put this row between the others, outside the selection, `between` times before each:
    /// what a version that is not visible looks like.
    pub hidden: Option<(Vec<Value>, usize)>,
    /// Fail after the rows.
    pub broken: bool,
}

/// The storage double.
#[derive(Debug, Default)]
pub struct MemStorage {
    /// By the id a scan names.
    pub tables: HashMap<RelationId, Table>,
}

#[derive(Debug)]
struct MemScan {
    table: Table,
    columns: List<u16>,
    at: usize,
    /// The error it ended with (C5).
    failed: Option<ExecError>,
}

impl Storage for MemStorage {
    fn scan(
        &self,
        cx: &Context,
        relation: RelationId,
        columns: &[u16],
    ) -> Result<Box<dyn Source>, ExecError> {
        let table = self
            .tables
            .get(&relation)
            .ok_or(ExecError::Internal("no such table"))?
            .clone();
        Ok(Box::new(MemScan {
            table,
            columns: List::of(columns.iter().copied(), &cx.account)?,
            at: 0,
            failed: None,
        }))
    }
}

impl Source for MemScan {
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let next = self.read(cx);
        self.failed = next.as_ref().err().cloned();
        next
    }

    fn reset(&mut self) {
        (self.at, self.failed) = (0, None);
    }
}

impl MemScan {
    fn read(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        cx.interrupted()?;
        if cx.batch_rows == 0 {
            return Err(ExecError::Internal("batches of no row"));
        }
        let left = self.table.rows.len() - self.at;
        if left == 0 {
            return if self.table.broken {
                Err(ExecError::data("XX001", "a broken page"))
            } else {
                Ok(None)
            };
        }
        let mut count = left.min(cx.batch_rows);
        loop {
            match self.rows(cx, count) {
                // C6.
                Err(ExecError::OutOfMemory { .. }) if count > 1 => count /= 2,
                Err(error) => return Err(error),
                Ok(batch) => {
                    self.at += count;
                    return Ok(Some(batch));
                }
            }
        }
    }

    fn rows(&self, cx: &Context, count: usize) -> Result<Batch, ExecError> {
        let (mut all, mut selected) = (Vec::new(), Vec::new());
        for row in &self.table.rows[self.at..self.at + count] {
            if let Some((hidden, between)) = &self.table.hidden {
                all.extend(std::iter::repeat_n(hidden, *between));
            }
            selected.push(u16::try_from(all.len()).unwrap());
            all.push(row);
        }
        let mut columns = List::new(&cx.account);
        for column in self.columns.iter() {
            let column = usize::from(*column) - 1;
            let values: Vec<Value> = all.iter().map(|row| row[column]).collect();
            columns.push(Arc::new(vector(
                self.table.kinds[column],
                &values,
                &cx.account,
            )?))?;
        }
        let batch = Batch::new(all.len(), columns)?;
        if self.table.hidden.is_none() {
            return Ok(batch);
        }
        batch.select(List::of(selected, &cx.account)?)
    }
}

/// OFFSET and LIMIT.
#[derive(Debug)]
pub struct Limit {
    skip: usize,
    take: usize,
    /// How many rows of this run it was given.
    seen: usize,
}

impl Limit {
    /// Leave `skip` rows out and give `take`.
    pub fn of(skip: usize, take: usize) -> Limit {
        Limit {
            skip,
            take,
            seen: 0,
        }
    }
}

impl Operator for Limit {
    fn start(&mut self, _: &Context) -> Result<Start, ExecError> {
        Ok(if self.take > 0 {
            Start::Input
        } else {
            Start::Enough
        })
    }

    fn push(&mut self, _: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let end = self.skip.saturating_add(self.take);
        let from = self.skip.saturating_sub(self.seen);
        let count = end - self.seen.max(self.skip);
        self.seen += batch.count();
        Ok(Given {
            batch: Some(batch.part(from, count)),
            enough: self.seen >= end,
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        self.seen = 0;
    }
}

/// The columns of the batch that was made last for an operator.
#[derive(Debug, Default)]
struct Lent(Vec<Weak<Vector>>);

impl Lent {
    fn lend(&mut self, batch: &Batch) {
        self.0 = batch.columns().iter().map(Arc::downgrade).collect();
    }

    /// The batch before is gone: the operator has none in hand, and what it gave on is through.
    fn gone(&mut self) {
        let kept = self.0.drain(..).any(|column| column.strong_count() > 0);
        assert!(
            !kept,
            "keeps a batch, or its puller does as it asks for the next"
        );
    }
}

/// An operator that is looked at when it says that it has had enough. One that then keeps rows
/// for [`Operator::finish`] loses them, at every batch size alike and without an error; so it
/// is asked for its end here all the same, and the test fails when it gives something there.
/// So is one that wants no input, which the driver tells of no end either, at its start.
///
/// It gives the operator a copy of each batch in a shape that an author may not think of
/// ([`Disguised`]), which has to be gone when the operator is called for the next: one that
/// keeps it pays for its rows from the statement's account and never spills (docs of
/// `nucleus_exec::memory`, "Who pays"). A filter gives those columns on, so whoever pulls from
/// one has to drop its batch too before it asks for the next. Every operator's own tests run it
/// in this, by [`crate::proof::Proof`].
#[derive(Debug)]
pub struct Checked {
    operator: Box<dyn Operator>,
    enough: bool,
    given: Lent,
}

impl Checked {
    /// This operator, looked at.
    pub fn of(operator: Box<dyn Operator>) -> Box<dyn Operator> {
        Box::new(Checked {
            operator,
            enough: false,
            given: Lent::default(),
        })
    }

    fn look(&mut self, cx: &Context, given: Given) -> Given {
        self.enough |= given.enough;
        if self.enough && !given.more && given.fault.is_none() {
            nothing_owed(&mut *self.operator, cx);
        }
        given
    }
}

fn nothing_owed(operator: &mut dyn Operator, cx: &Context) {
    let owes = match operator.finish(cx) {
        Ok(end) => end.more || end.fault.is_some() || end.batch.is_some_and(|b| !b.is_empty()),
        // The memory for an empty answer: nothing is seen of what it owes.
        Err(ExecError::OutOfMemory { .. }) => false,
        Err(_) => true,
    };
    assert!(!owes, "had enough, and owes what it did not promise");
}

impl Operator for Checked {
    fn start(&mut self, cx: &Context) -> Result<Start, ExecError> {
        self.given.gone();
        let start = self.operator.start(cx)?;
        if start == Start::Enough {
            nothing_owed(&mut *self.operator, cx);
        }
        Ok(start)
    }

    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        self.given.gone();
        let odd = disguised(cx, batch);
        if let Some(odd) = &odd {
            self.given.lend(odd);
        }
        let given = self.operator.push(cx, odd.as_ref().unwrap_or(batch))?;
        Ok(self.look(cx, given))
    }

    fn more(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let given = self.operator.more(cx)?;
        Ok(self.look(cx, given))
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.given.gone();
        self.operator.finish(cx)
    }

    fn reset(&mut self) {
        self.enough = false;
        self.operator.reset();
    }
}

/// A source whose batches have shapes that a scan's seldom have and a plan's often: for what an
/// operator pulls itself. A batch of one row is of constants, its row not the first; any other
/// has a row outside the selection before each of its rows, a NULL or a copy of it. Each has to
/// be gone when the next is asked for.
#[derive(Debug)]
pub struct Disguised {
    source: Box<dyn Source>,
    given: Lent,
}

impl Disguised {
    /// This source, in other shapes.
    pub fn of(source: Box<dyn Source>) -> Box<dyn Source> {
        let given = Lent::default();
        Box::new(Disguised { source, given })
    }
}

impl Source for Disguised {
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        self.given.gone();
        let Some(batch) = self.source.next(cx)? else {
            return Ok(None);
        };
        let odd = disguised(cx, &batch);
        if let Some(odd) = &odd {
            self.given.lend(odd);
        }
        Ok(Some(odd.unwrap_or(batch)))
    }

    fn reset(&mut self) {
        self.source.reset();
    }
}

/// The same rows in another shape, when there is memory for them.
fn disguised(cx: &Context, batch: &Batch) -> Option<Batch> {
    let count = batch.count();
    if count == 0 || 2 * count > MAX_ROWS {
        return None;
    }
    let twice: Vec<usize> = batch.rows().flat_map(|row| [usize::from(row); 2]).collect();
    let mut columns = List::new(&cx.account);
    for from in batch.columns() {
        let mut to = Vector::new(from.form(), 0, &cx.account).ok()?;
        if count == 1 {
            to.append(from, twice[1..].iter().copied()).ok()?;
            to.make_constant().ok()?;
        } else {
            to.append(from, twice.iter().copied()).ok()?;
            for row in (0..2 * count).step_by(2).filter(|_| count % 2 == 1) {
                to.set_null(row, true).ok()?;
            }
        }
        columns.push(Arc::new(to)).ok()?;
    }
    let rows = (0..count).map(|row| u16::try_from(2 * row + 1).unwrap());
    let odd = Batch::new(2 * count, columns).ok()?;
    odd.select(List::of(rows, &cx.account).ok()?).ok()
}

/// What a run gives: its rows, and the error it ends with.
pub type Run = (Vec<String>, Option<ExecError>);

/// [`drain`], and a look at one plan that was made already, for a test of the driver or of many
/// plans. **An operator's own proof is [`crate::proof::Proof`]**, which sees more. The plan runs
/// again from wherever a run ends (D7): put back after its end, after each number of batches a
/// caller may have taken, after a cancel at each of them, and after each of its charges was
/// refused, it gives the same values once more; and the memory it holds between two runs does
/// not grow with their number. A plan whose answer is another at every run (a volatile function,
/// a log) goes by [`drain`].
pub fn every_run(pipeline: &mut Pipeline, cx: &Context) -> Run {
    let own = Capped::new(usize::MAX, Some(Arc::clone(&cx.account)));
    let mut mine = cx.clone();
    mine.account = Arc::<Capped>::clone(&own);
    let first = rows(pipeline, &mine);
    let again = |pipeline: &mut Pipeline, after: &str| {
        pipeline.reset();
        assert_eq!(rows(pipeline, &mine), first, "run again after {after}");
        pipeline.reset();
        own.used()
    };
    let held = again(pipeline, "its end");
    assert!(again(pipeline, "its second end") <= held, "it holds more");
    for stop in 0.. {
        // The caller that wants no more, and the one that is stopped.
        let taken = (0..stop).all(|_| matches!(pipeline.next(&mine), Ok(Some(_))));
        again(pipeline, "an early end");
        if !taken {
            break;
        }
        (0..stop).for_each(|_| drop(pipeline.next(&mine)));
        let mut stopped = mine.clone();
        stopped.interrupt = Arc::new(Interrupt::default());
        stopped.interrupt.set(Cause::Request);
        let canceled = Err(ExecError::Canceled(Cause::Request));
        assert_eq!(pipeline.next(&stopped).map(|_| ()), canceled);
        again(pipeline, "a cancel");
    }
    for nth in 1.. {
        let account = Nth::new(nth, Arc::<Capped>::clone(&own));
        let mut short = mine.clone();
        short.account = Arc::<Nth>::clone(&account);
        drain(pipeline, &short);
        let refused = account.hit();
        // What the operator keeps of this run may be charged to it in the next, which is
        // counted for nothing.
        account.disarm();
        again(pipeline, "a refusal");
        if !refused {
            break;
        }
    }
    lines(first)
}

/// An account that refuses its n-th charge, and no other.
#[derive(Debug)]
pub struct Nth {
    left: AtomicUsize,
    above: Arc<dyn Account>,
}

impl Nth {
    /// Refuse the `nth` charge, from 1; the others are the account's `above`.
    pub fn new(nth: usize, above: Arc<dyn Account>) -> Arc<Nth> {
        Arc::new(Nth {
            left: AtomicUsize::new(nth),
            above,
        })
    }

    /// Refuse none from now on.
    pub fn disarm(&self) {
        self.left.store(0, Ordering::Relaxed);
    }

    /// Whether there were so many.
    pub fn hit(&self) -> bool {
        self.left.load(Ordering::Relaxed) == 0
    }
}

impl Account for Nth {
    fn charge(&self, bytes: usize) -> Result<(), ExecError> {
        let left = self.left.load(Ordering::Relaxed);
        self.left.store(left.saturating_sub(1), Ordering::Relaxed);
        if left == 1 {
            return Err(ExecError::OutOfMemory { wanted: bytes });
        }
        self.above.charge(bytes)
    }

    fn credit(&self, bytes: usize) {
        self.above.credit(bytes);
    }
}

/// The rows a pipeline gives, as values, and the error it ends with.
pub(crate) type Rows = (Vec<Vec<Got>>, Option<ExecError>);

pub(crate) fn rows(pipeline: &mut Pipeline, cx: &Context) -> Rows {
    let mut rows = Vec::new();
    loop {
        match pipeline.next(cx) {
            Ok(None) => return (rows, None),
            Err(error) => return (rows, Some(error)),
            Ok(Some(batch)) => {
                assert!(batch.count() <= cx.batch_rows && !batch.is_empty());
                rows.extend(batch.rows().map(|row| {
                    let columns = batch.columns().iter();
                    let row = columns.map(|column| read(column, usize::from(row)));
                    row.collect::<Vec<_>>()
                }));
            }
        }
    }
}

pub(crate) fn lines((rows, error): Rows) -> Run {
    let line = |row: &Vec<Got>| row.iter().map(Got::to_string).collect::<Vec<_>>().join("|");
    (rows.iter().map(line).collect(), error)
}

/// Every row a pipeline gives, as `psql -At` prints them, and the error it ends with.
pub fn drain(pipeline: &mut Pipeline, cx: &Context) -> Run {
    lines(rows(pipeline, cx))
}
