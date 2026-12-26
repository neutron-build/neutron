//! The proof of an operator ([`Proof`]): it lets pass a join, a sort and a sub-plan that are
//! right, and a projection whose kernel makes a vector, and notices each thing that an author can forget.
#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use nucleus_exec::eval::Evaluator;
use nucleus_exec::functions::{Call, Function, Stop};
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::pipeline::{Given, Operator, Pipeline, Start};
use nucleus_exec::program::{Builder, Program};
use nucleus_exec::scan::{Source, Storage};
use nucleus_exec::{Batch, Context, ExecError, Kind, Type, Vector};
use nucleus_exec_testkit::proof::{Below, Parameters, Proof};
use nucleus_exec_testkit::table::{Checked, Disguised, MemStorage, Run, Table};
use nucleus_exec_testkit::values::Value::{self, Int, Null, Text};

/// What an author forgets.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Slip {
    Nothing,
    // Of any operator that keeps rows.
    TakesOneColumnBack,
    ReadsUnselected,
    ReadsConstantByRow,
    KeepsTheBatch,
    // Of the join.
    LosesABatch,
    KeepsMatched,
    KeepsTheTable,
    KeepsTheTableOnError,
    StartsAllTheSame,
    ErrorIsTheEnd,
    TellsAnotherError,
    AsksForEver,
    // Of the sort.
    LeaksWhenRefused,
    LeaksWhenCanceled,
    LeaksWhenBroken,
    ResetCharges,
    LeaksOnce,
    OtherRowsThenRefused,
    OtherOrderWhenShort,
    TwiceWhenShort,
    KeepsRowsWhenCanceled,
    // Of the others.
    LeaksWhenStopped,
    SeesOneBatch,
    InnerNotReset,
}
use Slip::*;

/// Rows of an int4 and a text that an operator keeps, in its own account.
#[derive(Debug)]
struct Side {
    keys: Vector,
    texts: Vector,
    kept: Option<Batch>,
    slip: Slip,
}

fn key(keys: &Vector, row: usize) -> Option<i32> {
    (!keys.is_null(row)).then(|| keys.cells::<i32>().unwrap()[row * keys.stride()])
}

impl Side {
    fn new(own: &Arc<dyn Account>, slip: Slip) -> Side {
        Side {
            keys: Vector::new(Kind::Int4, 0, own).unwrap(),
            texts: Vector::new(Kind::Bytes, 0, own).unwrap(),
            kept: None,
            slip,
        }
    }

    fn len(&self) -> usize {
        self.texts.len()
    }

    fn add(&mut self, batch: &Batch) -> Result<(), ExecError> {
        let had = self.keys.len();
        let mut rows: Vec<usize> = batch.rows().map(usize::from).collect();
        match self.slip {
            ReadsUnselected => rows = (0..rows.len()).collect(),
            ReadsConstantByRow => {
                let cells = batch.columns()[0].cells::<i32>().unwrap();
                assert!(rows.iter().all(|row| *row < cells.len()), "no such cell");
            }
            KeepsTheBatch => self.kept = Some(batch.clone()),
            _ => {}
        }
        self.keys
            .append(&batch.columns()[0], rows.iter().copied())?;
        let done = self.texts.append(&batch.columns()[1], rows.iter().copied());
        if done.is_err() && self.slip != TakesOneColumnBack {
            self.keys.truncate(had);
        }
        done
    }

    fn clear(&mut self) {
        self.keys.truncate(0);
        self.texts.truncate(0);
        self.kept = None;
    }
}

/// The columns of `from` at these rows, NULLs where there is none.
fn columns(
    from: [&Vector; 2],
    rows: &[Option<usize>],
    to: &mut List<Arc<Vector>>,
    cx: &Context,
) -> Result<(), ExecError> {
    for from in from {
        let mut column = Vector::new(from.form(), rows.len(), &cx.account)?;
        for (row, at) in rows.iter().enumerate() {
            match at {
                Some(at) => column.copy(row, from, *at)?,
                None => column.set_null(row, true)?,
            }
        }
        to.push(Arc::new(column))?;
    }
    Ok(())
}

/// As many rows as there is memory for, half of `most` and half of that when it is refused.
fn fewer<T>(
    cx: &Context,
    mut most: usize,
    mut give: impl FnMut(usize) -> Result<T, ExecError>,
) -> Result<T, ExecError> {
    loop {
        cx.interrupted()?;
        match give(most) {
            Err(ExecError::OutOfMemory { .. }) if most > 1 => most /= 2,
            given => return given,
        }
    }
}

/// A FULL JOIN by the first columns. It keeps its table for the runs of the same parameter 1.
#[derive(Debug)]
struct Join {
    other: Pipeline,
    at_start: bool,
    side: Side,
    matched: List<bool>,
    built: Option<Option<i32>>,
    /// The run before ended with an error.
    failed: bool,
    /// The batch in hand; none when the rows of the other side come that had no match.
    hand: Option<Batch>,
    /// The next row, and the next match of it.
    at: (usize, usize),
}

/// Rows of the two sides.
type Pairs = (Vec<Option<usize>>, Vec<Option<usize>>);

impl Join {
    fn build(&mut self, cx: &Context) -> Result<(), ExecError> {
        let slip = self.side.slip;
        let for_this = key(&cx.parameters[1], 0);
        let keeps = slip == KeepsTheTable || (slip == KeepsTheTableOnError && self.failed);
        if self.built == Some(for_this) || (self.built.is_some() && keeps) {
            return Ok(());
        }
        if self.built.take().is_some() {
            self.side.clear();
        }
        loop {
            match self.other.next(cx) {
                Ok(Some(batch)) => self.side.add(&batch)?,
                Err(ExecError::Data(_)) if slip == ErrorIsTheEnd => break,
                Err(ExecError::Data(_)) if slip == TellsAnotherError => {
                    return Err(ExecError::Internal("no other side"));
                }
                end => break end.map(|_| ())?,
            }
        }
        self.matched.truncate(0);
        let none = vec![false; self.side.len()];
        while let Err(error) = self.matched.extend(none.iter().copied()) {
            if slip != AsksForEver {
                return Err(error);
            }
        }
        self.built = Some(for_this);
        Ok(())
    }

    fn pairs(&self, most: usize) -> (Pairs, (usize, usize)) {
        let (mut mine, mut theirs, (mut at, mut hit)) = (vec![], vec![], self.at);
        let Some(batch) = &self.hand else {
            let none = (at..self.side.len()).filter(|row| !self.matched[*row]);
            theirs.extend(none.take(most).map(Some));
            let next = theirs
                .last()
                .map_or(self.side.len(), |row| row.unwrap() + 1);
            return ((vec![None; theirs.len()], theirs), (next, 0));
        };
        for row in batch.rows().skip(at).map(usize::from) {
            let of = key(&batch.columns()[0], row);
            let all =
                (0..self.side.len()).filter(|at| of.is_some() && key(&self.side.keys, *at) == of);
            let all: Vec<usize> = all.collect();
            while mine.len() < most && (hit < all.len() || hit == 0) {
                mine.push(Some(row));
                theirs.push(all.get(hit).copied());
                hit += 1;
            }
            if hit < all.len().max(1) {
                break;
            }
            (at, hit) = (at + 1, 0);
        }
        ((mine, theirs), (at, hit))
    }

    fn give(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.failed = true;
        let (batch, theirs, next) = fewer(cx, cx.batch_rows, |most| {
            let ((mine, theirs), next) = self.pairs(most);
            let mut all = List::new(&cx.account);
            let hand = self.hand.as_ref().map(|batch| batch.columns());
            let own = hand.map_or([&self.side.keys, &self.side.texts], |of| [&*of[0], &*of[1]]);
            columns(own, &mine, &mut all, cx)?;
            columns([&self.side.keys, &self.side.texts], &theirs, &mut all, cx)?;
            Ok((Batch::new(mine.len(), all)?, theirs, next))
        })?;
        self.failed = false;
        for row in theirs.into_iter().flatten() {
            self.matched[row] = true;
        }
        self.at = next;
        let rows = self.hand.as_ref().map_or(self.side.len(), Batch::count);
        let more = next.0 < rows;
        if !more {
            (self.hand, self.at) = (None, (0, 0));
        }
        Ok(Given {
            batch: Some(batch),
            more,
            ..Given::default()
        })
    }
}

impl Operator for Join {
    fn start(&mut self, cx: &Context) -> Result<Start, ExecError> {
        if self.at_start {
            let built = self.build(cx);
            if self.side.slip != StartsAllTheSame {
                built?;
            }
        }
        Ok(Start::Input)
    }

    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        if let Err(error) = self.build(cx) {
            // A part of the other side is read, which halves of this batch do not undo.
            if self.side.slip == LosesABatch {
                return Err(error);
            }
            return Ok(Given {
                fault: Some(error),
                ..Given::default()
            });
        }
        (self.hand, self.at) = (Some(batch.clone()), (0, 0));
        self.give(cx).inspect_err(|_| self.hand = None)
    }

    fn more(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.give(cx)
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.build(cx)?;
        self.give(cx)
    }

    fn reset(&mut self) {
        self.other.reset();
        if self.built.is_none() {
            self.side.clear();
        }
        self.side.kept = None;
        if self.side.slip != KeepsMatched {
            self.matched.fill(false);
        }
        (self.hand, self.at) = (None, (0, 0));
    }
}

/// ORDER BY the first column.
#[derive(Debug)]
struct Sort {
    side: Side,
    own: Arc<dyn Account>,
    order: List<usize>,
    at: usize,
    room: Option<Vector>,
    leaked: Vec<Option<Vector>>,
    end: Option<Slip>,
}

impl Sort {
    fn sort(&mut self) -> Result<(), ExecError> {
        self.order.extend(0..self.side.len())?;
        let keys = &self.side.keys;
        self.order.sort_by_key(|row| key(keys, *row));
        Ok(())
    }

    fn give(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let len = self.side.len();
        let twice = usize::from(self.side.slip == TwiceWhenShort);
        let short = |at: usize| at & !twice;
        let given = fewer(cx, cx.batch_rows.min(len - self.at), |count| {
            let rows = self.at..self.at + count;
            let of = |at: usize| Some(self.order.get(at).copied().unwrap_or(short(at)));
            let rows: Vec<_> = rows.map(of).collect();
            let mut all = List::new(&cx.account);
            columns([&self.side.keys, &self.side.texts], &rows, &mut all, cx)?;
            Batch::new(count, all)
        });
        self.end = match &given {
            Ok(_) => None,
            Err(ExecError::OutOfMemory { .. }) => Some(LeaksWhenRefused),
            Err(ExecError::Canceled(_)) => Some(LeaksWhenCanceled),
            Err(_) => Some(LeaksWhenBroken),
        };
        let batch = given?;
        self.at += batch.count();
        Ok(Given {
            batch: Some(batch),
            more: self.at < len,
            ..Given::default()
        })
    }
}

impl Operator for Sort {
    fn start(&mut self, _cx: &Context) -> Result<Start, ExecError> {
        self.room = Some(Vector::new(Kind::Int8, 9, &self.own)?);
        Ok(Start::Input)
    }

    fn push(&mut self, _cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        self.side.add(batch)?;
        Ok(Given::default())
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let sorted = self.sort();
        if ![OtherOrderWhenShort, TwiceWhenShort].contains(&self.side.slip) {
            match sorted {
                Err(error) if self.side.slip == OtherRowsThenRefused => {
                    let given = self.give(cx)?;
                    return Ok(Given {
                        more: false,
                        fault: Some(error),
                        ..given
                    });
                }
                sorted => sorted?,
            }
        }
        self.give(cx)
    }

    fn more(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.give(cx)
    }

    fn reset(&mut self) {
        let end = self.end.take();
        if end == Some(self.side.slip) {
            self.leaked.push(self.room.take());
        }
        if self.side.slip == ResetCharges {
            let _ = Vector::new(Kind::Int8, 9, &self.own);
        }
        let canceled = end == Some(LeaksWhenCanceled);
        if !(canceled && self.side.slip == KeepsRowsWhenCanceled) {
            self.side.clear();
        }
        self.order = List::new(&self.own);
        (self.at, self.room) = (0, None);
    }
}

/// Gives each row alone, but for one that is like the row before.
#[derive(Debug)]
struct Unlike {
    slip: Slip,
    before: Option<Option<i32>>,
    hand: Option<Batch>,
    at: usize,
    leaked: Vec<Option<Batch>>,
}

impl Operator for Unlike {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        (self.hand, self.at) = (Some(batch.keep(&cx.account)?), 0);
        if self.slip == SeesOneBatch {
            self.before = None;
        }
        self.more(cx)
    }

    fn more(&mut self, _cx: &Context) -> Result<Given, ExecError> {
        let hand = self.hand.as_ref().unwrap();
        let one = hand.part(self.at, 1);
        let this = one
            .rows()
            .next()
            .map(|row| key(&one.columns()[0], usize::from(row)));
        let like = std::mem::replace(&mut self.before, this) == this;
        self.at += 1;
        let more = self.at < hand.count();
        if !more {
            self.hand = None;
        }
        Ok(Given {
            batch: (!like).then_some(one),
            more,
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        let hand = self.hand.take();
        if self.slip == LeaksWhenStopped {
            self.leaked.push(hand);
        }
        self.before = None;
    }
}

/// WHERE EXISTS: the rows whose first column, given to another plan as parameter 0, makes that
/// give a row.
#[derive(Debug)]
struct Exists(Pipeline, Slip);

impl Operator for Exists {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let mut rows = List::new(&cx.account);
        for row in batch.rows() {
            let mut inner = cx.clone();
            let mut of = Vector::new(Kind::Int4, 1, &cx.account)?;
            of.copy(0, &batch.columns()[0], usize::from(row))?;
            inner.parameters = Arc::new(List::of([Arc::new(of)], &cx.account)?);
            if self.1 != InnerNotReset {
                self.0.reset();
            }
            if self.0.next(&inner)?.is_some() {
                rows.push(row)?;
            }
        }
        Ok(Given {
            batch: Some(batch.clone().select(rows)?),
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        self.0.reset();
    }
}

/// The own side's texts, by a program.
#[derive(Debug)]
struct Project(Program, Evaluator);

impl Operator for Project {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let done = self.1.run(&self.0, batch, cx)?;
        Ok(Given {
            batch: Some(Batch::new(batch.len(), done.columns)?.select(done.rows)?),
            fault: done.fault.map(|fault| fault.error),
            ..Given::default()
        })
    }

    fn reset(&mut self) {}
}

/// A right kernel with a vector of its own, as one over an array's elements has.
fn by_a_vector(call: &mut Call<'_>) -> Result<(), Stop> {
    let mut mine = Vector::new(Kind::Bytes, call.out.len(), &call.cx.account)?;
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        mine.copy(row, &call.args[0], row)?;
        call.out.copy(row, &mine, row)?;
    }
    Ok(())
}

static BY_A_VECTOR: Function = Function::strict(46, "by_a_vector", 1, by_a_vector);

const OWN: &[(Value, &str)] = &[
    (Int(1), "a"),
    (Int(2), "b"),
    (Int(2), "c"),
    (Int(9), ""),
    (Int(3), "NULL"),
];
const OTHER: &[(Value, &str)] = &[
    (Int(2), "x"),
    (Int(3), "a longer text of the other side"),
    (Int(2), "y"),
    (Null, "never"),
    (Int(7), "z"),
];
/// All rows of both sides, less of the other, and none of the own.
const RUNS: &[Parameters<'static>] = &[
    &[(Kind::Int4, Int(100)), (Kind::Int4, Int(100))],
    &[(Kind::Int4, Int(100)), (Kind::Int4, Int(3))],
    &[(Kind::Int4, Null), (Kind::Int4, Int(100))],
];

/// The rows of a table whose first column is below this parameter.
fn below(rows: &[(Value, &'static str)], parameter: usize, cx: &Context) -> Pipeline {
    let table = Table {
        kinds: vec![Kind::Int4, Kind::Bytes],
        rows: rows
            .iter()
            .map(|(key, text)| vec![*key, Text(text)])
            .collect(),
        hidden: None,
        broken: false,
    };
    let tables = [(1, table)].into();
    let scan = MemStorage { tables }.scan(cx, 1, &[1, 2]).unwrap();
    Pipeline::new(scan, vec![Box::new(Below(parameter))])
}

/// An operator over the own side.
fn over(operator: Box<dyn Operator>, cx: &Context) -> Pipeline {
    Pipeline::new(Box::new(below(OWN, 0, cx)), vec![Checked::of(operator)])
}

fn own(cx: &Context) -> Arc<dyn Account> {
    Capped::new(usize::MAX, Some(Arc::clone(&cx.account)))
}

fn join(at_start: bool, slip: Slip) -> impl Fn(&Context) -> Pipeline {
    move |cx| {
        let own = own(cx);
        let other: Box<dyn Source> = Box::new(below(OTHER, 1, cx));
        // What is pulled looks at its batches itself, or a filter's `Checked` does: not both.
        let (other, filter) = if at_start {
            (Disguised::of(other), vec![])
        } else {
            (other, vec![Checked::of(Box::new(Below(1)))])
        };
        let join = Join {
            other: Pipeline::new(other, filter),
            at_start,
            side: Side::new(&own, slip),
            matched: List::new(&own),
            built: None,
            failed: false,
            hand: None,
            at: (0, 0),
        };
        over(Box::new(join), cx)
    }
}

fn sort(slip: Slip) -> impl Fn(&Context) -> Pipeline {
    move |cx| {
        let own = own(cx);
        if slip == LeaksOnce {
            std::mem::forget(Vector::new(Kind::Int8, 9, &own));
        }
        let sort = Sort {
            side: Side::new(&own, slip),
            order: List::new(&own),
            own,
            at: 0,
            room: None,
            leaked: vec![],
            end: None,
        };
        over(Box::new(sort), cx)
    }
}

fn unlike(slip: Slip) -> impl Fn(&Context) -> Pipeline {
    move |cx| {
        let unlike = Unlike {
            slip,
            before: None,
            hand: None,
            at: 0,
            leaked: vec![],
        };
        over(Box::new(unlike), cx)
    }
}

fn exists(slip: Slip) -> impl Fn(&Context) -> Pipeline {
    move |cx| over(Box::new(Exists(below(OTHER, 0, cx), slip)), cx)
}

fn project(cx: &Context) -> Pipeline {
    let mut program = Builder::new(&cx.account);
    program.column(1);
    program.call(&BY_A_VECTOR, &[Type::of(25)], Type::of(25));
    program.output();
    let program = program.finish().unwrap();
    over(Box::new(Project(program, Evaluator::new())), cx)
}

fn run(rows: &[&str]) -> Run {
    (rows.iter().map(|row| (*row).to_owned()).collect(), None)
}

#[test]
fn operators_that_are_right_pass() {
    for at_start in [true, false] {
        let answers = Proof::of(&join(at_start, Nothing), RUNS).run();
        let long = "2|b|2|x,2|b|2|y,2|c|2|x,2|c|2|y,9||NULL|NULL,3|NULL|3|a longer text of the other side,NULL|NULL|7|z";
        let mut all = vec!["1|a|NULL|NULL"];
        all.extend(long.split(','));
        assert_eq!(answers[0], run(&all));
        all.truncate(6);
        all.push("3|NULL|NULL|NULL");
        assert_eq!(answers[1], run(&all));
        let none =
            "NULL|NULL|2|x,NULL|NULL|3|a longer text of the other side,NULL|NULL|2|y,NULL|NULL|7|z";
        assert_eq!(answers[2], run(&none.split(',').collect::<Vec<_>>()));
    }
    let answers = Proof::of(&sort(Nothing), RUNS).run();
    let sorted = run(&["1|a", "2|b", "2|c", "3|NULL", "9|"]);
    assert_eq!(answers, [sorted.clone(), sorted, run(&[])]);
    let answers = Proof::of(&unlike(Nothing), RUNS).run();
    assert_eq!(answers[0], run(&["1|a", "2|b", "9|", "3|NULL"]));
    let answers = Proof::of(&exists(Nothing), RUNS).run();
    assert_eq!(answers[0], run(&["9|", "3|NULL"]));
    let answers = Proof::of(&project, RUNS).run();
    assert_eq!(answers[0], run(&["a", "b", "c", "", "NULL"]));
}

/// What the proof says of a plan that is wrong.
fn said(proof: &Proof<'_>) -> String {
    let Err(said) = catch_unwind(AssertUnwindSafe(|| proof.run())) else {
        return "it passes".to_owned();
    };
    said.downcast_ref::<String>().cloned().unwrap_or_else(|| {
        let said = said.downcast_ref::<&str>();
        (*said.unwrap()).to_owned()
    })
}

#[test]
fn each_thing_that_is_forgotten_is_noticed() {
    let mut others = vec![];
    let mut wrong = |make: &(dyn Fn(&Context) -> Pipeline + Sync), slip: Slip, words: &str| {
        let said = said(&Proof::of(make, RUNS));
        println!("{slip:?}: {}", &said[..said.len().min(200)]);
        if !said.contains(words) {
            others.push((slip, said));
        }
    };
    for (slip, words) in [
        (LosesABatch, "at charge"),
        (KeepsMatched, "after another run"),
        (KeepsTheTable, "after another run"),
        (KeepsTheTableOnError, "after Refuse(1) at charge"),
        (ErrorIsTheEnd, "Error at charge"),
        (TellsAnotherError, "Error at charge"),
        // Held while it pulls the next, over a filter.
        (KeepsTheBatch, "or its puller does"),
        (AsksForEver, "asks for ever"),
        (ReadsUnselected, "not"),
        (ReadsConstantByRow, "no such cell"),
    ] {
        wrong(&join(false, slip), slip, words);
    }
    // The same over a source.
    wrong(
        &join(true, KeepsTheBatch),
        KeepsTheBatch,
        "or its puller does",
    );
    wrong(&join(true, StartsAllTheSame), StartsAllTheSame, "at charge");
    for (slip, words) in [
        (TakesOneColumnBack, "Refuse(2) at charge"),
        (KeepsTheBatch, "keeps a batch"),
        (LeaksWhenRefused, "holds more after Some(Refuse"),
        (LeaksWhenCanceled, "holds more after Some(Cancel"),
        (LeaksWhenBroken, "holds more after Some(Error"),
        (ResetCharges, "a reset that charges"),
        (LeaksOnce, "charged after the plan is gone"),
        (OtherRowsThenRefused, "Refuse("),
        (OtherOrderWhenShort, "Refuse("),
        (KeepsRowsWhenCanceled, "after Cancel at charge"),
    ] {
        wrong(&sort(slip), slip, words);
    }
    let words = "holds more after None";
    wrong(&unlike(LeaksWhenStopped), LeaksWhenStopped, words);
    wrong(&unlike(SeesOneBatch), SeesOneBatch, "batches of 2:");
    wrong(
        &exists(InnerNotReset),
        InnerNotReset,
        "every run gives the same",
    );
    assert!(others.is_empty(), "told in other words: {others:#?}");
}

#[test]
fn another_order_passes_where_it_may() {
    let short = sort(OtherOrderWhenShort);
    let answers = Proof::of(&short, RUNS).in_any_order().run();
    assert_eq!(answers[0].0.len(), 5);
    for slip in [TakesOneColumnBack, TwiceWhenShort] {
        let said = said(&Proof::of(&sort(slip), RUNS).in_any_order());
        assert_ne!(said, "it passes", "{slip:?}");
    }
    let same = &RUNS[..1];
    assert!(said(&Proof::of(&sort(Nothing), same)).contains("every run gives the same"));
}
