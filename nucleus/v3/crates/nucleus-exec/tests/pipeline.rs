//! D1–D5 and C1–C5, with the double's operators.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use nucleus_exec::memory::Account;
use nucleus_exec::pipeline::{Given, Operator, Pipeline};
use nucleus_exec::scan::{Source, Storage};
use nucleus_exec::{Batch, Context, ExecError, Kind, Vector};
use nucleus_exec_testkit::table::{Limit, MemStorage, Table, drain};
use nucleus_exec_testkit::values::{Value, Value::Int, context, vector};

/// OFFSET and LIMIT.
type Limits = Option<(usize, usize)>;

const SIZES: [usize; 6] = [1, 2, 3, 7, 100, 1024];

fn storage(rows: &[(i32, i32)], broken: bool) -> MemStorage {
    let table = Table {
        kinds: vec![Kind::Int4, Kind::Int4],
        rows: rows.iter().map(|(a, b)| vec![Int(*a), Int(*b)]).collect(),
        hidden: Some((vec![Int(1), Int(0)], 1)),
        broken,
    };
    MemStorage {
        tables: [(1, table)].into(),
    }
}

/// An operator of one row at a time: `f` gives a row's value, none to drop the row, or 22012.
#[derive(Debug)]
struct Rows(fn(i32, i32) -> Result<Option<i32>, ()>);

const NOT_THREE: Rows = Rows(|a, _| Ok((a != 3).then_some(a)));
const DIVIDE: Rows = Rows(|a, b| a.checked_div(b).map(Some).ok_or(()));

impl Operator for Rows {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let [a, b] = batch.columns() else {
            panic!("two columns")
        };
        let mut out = Vector::new(Kind::Int4, batch.len(), &cx.account)?;
        let (mut rows, mut fault) = (Vec::new(), None);
        for row in batch.rows() {
            let at = usize::from(row);
            match (self.0)(a.cells::<i32>()?[at], b.cells::<i32>()?[at]) {
                Ok(None) => {}
                Ok(Some(value)) => {
                    out.cells_mut::<i32>()?[at] = value;
                    rows.push(row);
                }
                Err(()) => {
                    fault = Some(ExecError::data("22012", "division by zero"));
                    break;
                }
            }
        }
        let batch = batch.with_columns(vec![Arc::new(out), Arc::clone(b)])?;
        Ok(Given {
            batch: Some(batch.select(&rows)?),
            fault,
            ..Given::default()
        })
    }
}

fn answer(
    rows: &[(i32, i32)],
    broken: bool,
    limit: Limits,
    cap: usize,
    size: usize,
) -> (String, String) {
    let (cx, account) = context(cap, size);
    let mut operators = vec![Box::new(NOT_THREE) as Box<dyn Operator>, Box::new(DIVIDE)];
    if let Some((skip, take)) = limit {
        operators.push(Box::new(Limit { skip, take }));
    }
    let scan = storage(rows, broken).scan(1, &[1, 2]).unwrap();
    let mut pipeline = Pipeline::new(scan, operators);
    let (lines, error) = drain(&mut pipeline, &cx);
    let again = pipeline.next(&cx).map(|batch| batch.map(|b| b.count()));
    let last = error.clone().map_or(Ok(None), Err);
    assert_eq!(
        again, last,
        "nothing after the end, and an error is no end (D5)"
    );
    drop(pipeline);
    assert_eq!(account.used(), 0, "all memory is given back");
    (
        lines
            .iter()
            .map(|line| line.split('|').next().unwrap())
            .collect::<Vec<_>>()
            .join(" "),
        error.map_or(String::new(), |e| e.parts().sqlstate.into_owned()),
    )
}

#[test]
fn a_statement_gives_the_same_whatever_the_batch_size() {
    let rows = [(8, 2), (3, 0), (9, 3), (5, 5), (7, 0), (4, 1)];
    let cases: [(Limits, &str, &str); 6] = [
        (None, "4 3 1", "22012"),
        (Some((0, 3)), "4 3 1", ""),
        (Some((0, 4)), "4 3 1", "22012"),
        (Some((2, 1)), "1", ""),
        (Some((3, 1)), "", "22012"),
        (Some((0, 1)), "4", ""),
    ];
    for size in SIZES {
        for (limit, lines, error) in cases {
            let got = answer(&rows, false, limit, 1 << 20, size);
            assert_eq!(
                (got.0.as_str(), got.1.as_str()),
                (lines, error),
                "{size} {limit:?}"
            );
        }
        // The scan's own error comes after its rows, and not when they are enough.
        assert_eq!(
            answer(&rows[..3], true, None, 1 << 20, size),
            ("4 3".into(), "XX001".into()),
            "{size}"
        );
        assert_eq!(
            answer(&rows[..3], true, Some((0, 2)), 1 << 20, size),
            ("4 3".into(), String::new()),
            "{size}"
        );
    }
}

#[test]
fn limit_zero_evaluates_nothing() {
    for size in SIZES {
        let got = answer(&[(1, 0)], true, Some((0, 0)), 1 << 20, size);
        assert_eq!(got, (String::new(), String::new()), "{size}");
    }
    // Of two that want no input the last counts: what lies between is not told of the end.
    let log = Arc::new(Mutex::new(Vec::new()));
    let repeat = |name| Repeat {
        most: 9,
        times: 1,
        left: None,
        log: Arc::clone(&log),
        name,
    };
    let zero = || Box::new(Limit { skip: 0, take: 0 });
    let operators: Vec<Box<dyn Operator>> =
        vec![zero(), Box::new(repeat("a")), zero(), Box::new(repeat("b"))];
    let scan = storage(&[(1, 0)], true).scan(1, &[1]).unwrap();
    let (cx, _) = context(1 << 20, 2);
    let got = drain(&mut Pipeline::new(scan, operators), &cx);
    assert_eq!(got, (vec!["-1".to_owned()], None));
    assert_eq!(*log.lock().unwrap(), ["b end"]);
    // Batches of no row at all are a broken plan, not a statement without an end.
    let (cx, _) = context(1 << 20, 0);
    for broken in [false, true] {
        let source = storage(&[(1, 1)], false).scan(1, &[1]).unwrap();
        let source = if broken {
            source
        } else {
            Box::new(Greedy(source))
        };
        let (lines, error) = drain(&mut Pipeline::new(source, Vec::new()), &cx);
        assert_eq!(
            (lines.len(), error.unwrap().parts().sqlstate),
            (0, "XX000".into())
        );
    }
}

#[test]
fn a_batch_that_does_not_fit_goes_through_in_halves() {
    let rows: Vec<(i32, i32)> = (0..64).map(|n| (n * 2, 1)).collect();
    let wanted = answer(&rows, false, None, 1 << 20, 32);
    assert_eq!(wanted.1, "");
    let mut refused = 0;
    for cap in (0..2000).rev().step_by(10) {
        let got = answer(&rows, false, None, cap, 32);
        if got.1.is_empty() {
            assert_eq!(got, wanted, "{cap}");
        } else {
            assert_eq!(got.1, "53200", "{cap}");
            assert!(wanted.0.starts_with(&got.0), "{cap}");
            refused += 1;
        }
    }
    assert!((1..200).contains(&refused), "{refused}");
    // Refused while it pulls its other input, an operator has changed; given its rows again
    // it must not take what it has for all of that input.
    let mut whole = 0;
    for cap in (0..4000).step_by(50) {
        let (cx, account) = context(cap, 8);
        let scan = |rows| storage(rows, false).scan(1, &[1, 2]).unwrap();
        let build = Build {
            input: Box::new(Pipeline::new(scan(&rows), Vec::new())),
            held: Vec::new(),
        };
        let mut pipeline = Pipeline::new(scan(&rows[..5]), vec![Box::new(build)]);
        let (lines, error) = drain(&mut pipeline, &cx);
        match error {
            None => assert_eq!(lines, vec!["64"; 5], "{cap}"),
            Some(error) => assert_eq!(error.parts().sqlstate, "53200", "{cap}"),
        }
        whole += usize::from(!lines.is_empty());
        drop(pipeline);
        assert_eq!(account.used(), 0);
    }
    assert!((1..80).contains(&whole), "{whole}");
    // The same over a bare scan, each charge refused once: an error is final for every source.
    let mut refused = 0;
    for bare in [true, false] {
        for nth in 1..200 {
            let account = Nth::new(nth);
            let mut cx = context(0, 2).0;
            cx.account = Arc::<Nth>::clone(&account);
            let scan = |rows| storage(rows, false).scan(1, &[1, 2]).unwrap();
            let input = if bare {
                scan(&rows[..8])
            } else {
                Box::new(Pipeline::new(scan(&rows[..8]), Vec::new()))
            };
            let held = Vec::new();
            let build = Build { input, held };
            let mut pipeline = Pipeline::new(scan(&rows[..5]), vec![Box::new(build)]);
            let (lines, error) = drain(&mut pipeline, &cx);
            assert!(
                lines.iter().all(|line| line == "8"),
                "{bare} {nth} {lines:?}"
            );
            match error {
                None => assert_eq!(lines.len(), 5, "{bare} {nth}"),
                Some(error) => assert_eq!(error.parts().sqlstate, "53200"),
            }
            refused += usize::from(account.hit());
        }
    }
    // Asked again, the scan itself: refused at its second column, and cancelled.
    let mut cx = context(50, 4).0;
    let mut small = storage(&rows, true).scan(1, &[1, 2]).unwrap();
    let first = small.next(&cx).unwrap_err();
    cx.account = context(1 << 20, 4).1;
    assert_eq!(small.next(&cx).unwrap_err(), first);
    let mut stopped = storage(&rows, true).scan(1, &[1, 2]).unwrap();
    cx.interrupt.store(true, Ordering::Relaxed);
    stopped.next(&cx).unwrap_err();
    cx.interrupt.store(false, Ordering::Relaxed);
    assert_eq!(stopped.next(&cx).unwrap_err(), ExecError::Canceled);
    assert!(refused > 10, "{refused}");
}

/// Refuses the n-th charge, and no other.
#[derive(Debug)]
struct Nth {
    left: AtomicUsize,
    used: AtomicUsize,
}

impl Nth {
    fn new(nth: usize) -> Arc<Nth> {
        Arc::new(Nth {
            left: AtomicUsize::new(nth),
            used: AtomicUsize::new(0),
        })
    }

    fn hit(&self) -> bool {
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
        self.used.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn credit(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::Relaxed);
    }
}

/// Pulls all of another input at the first batch, as a hash join its build side, and gives
/// the number of its rows for each row.
#[derive(Debug)]
struct Build {
    input: Box<dyn Source>,
    held: Vec<Batch>,
}

impl Operator for Build {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        while let Some(more) = self.input.next(cx)? {
            self.held.push(more);
        }
        let count: usize = self.held.iter().map(Batch::count).sum();
        let count = Int(i32::try_from(count).unwrap());
        let one = vector(Kind::Int4, &[count], &cx.account)?.into_constant()?;
        Ok(Given {
            batch: Some(batch.with_columns(vec![Arc::new(one)])?),
            ..Given::default()
        })
    }
}

/// Takes a batch of at most `most` rows, gives each row `times` times, and says at the end
/// how many it took.
#[derive(Debug)]
struct Repeat {
    most: usize,
    times: usize,
    left: Option<(Batch, usize)>,
    log: Arc<Mutex<Vec<String>>>,
    name: &'static str,
}

impl Operator for Repeat {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        if batch.count() > self.most {
            return Err(ExecError::OutOfMemory {
                wanted: batch.count(),
            });
        }
        self.log
            .lock()
            .unwrap()
            .push(format!("{}{}", self.name, batch.count()));
        self.left = Some((batch.clone(), self.times));
        self.more(cx)
    }

    fn more(&mut self, _: &Context) -> Result<Given, ExecError> {
        let Some((batch, times)) = self.left.take() else {
            return Ok(Given::default());
        };
        if times > 1 {
            self.left = Some((batch.clone(), times - 1));
        }
        Ok(Given {
            batch: Some(batch),
            more: times > 1,
            ..Given::default()
        })
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.log.lock().unwrap().push(format!("{} end", self.name));
        let last = vector(Kind::Int4, &[Int(-1)], &cx.account)?;
        let batch = Batch::new(1, vec![Arc::new(last)])?;
        Ok(Given {
            batch: Some(batch),
            ..Given::default()
        })
    }
}

/// A source that gives all it has at once, whatever it is asked for.
#[derive(Debug)]
struct Greedy(Box<dyn Source>);

impl Source for Greedy {
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        let batch_rows = 1024;
        self.0.next(&Context {
            batch_rows,
            ..cx.clone()
        })
    }
}

fn repeats(size: usize, most: usize, take: Option<usize>) -> (String, String) {
    let log = Arc::new(Mutex::new(Vec::new()));
    let repeat = |name, most, times| -> Box<dyn Operator> {
        Box::new(Repeat {
            most,
            times,
            left: None,
            log: Arc::clone(&log),
            name,
        })
    };
    let mut operators = vec![repeat("a", most, 2)];
    if let Some(take) = take {
        operators.push(Box::new(Limit { skip: 0, take }));
    }
    operators.push(repeat("b", 9, 1));
    let (cx, _) = context(1 << 20, size);
    let scan = storage(&[(1, 0), (2, 0), (3, 0)], false)
        .scan(1, &[1])
        .unwrap();
    let (lines, error) = drain(&mut Pipeline::new(scan, operators), &cx);
    assert_eq!(error, None);
    let log = log.lock().unwrap().join(",");
    (
        lines
            .iter()
            .map(|line| line.split('|').next().unwrap())
            .collect::<Vec<_>>()
            .join(" "),
        log,
    )
}

#[test]
fn batches_go_depth_first_and_the_ends_in_order() {
    let ends = "a end,b1,b end";
    assert_eq!(
        repeats(1, 2, None),
        (
            "1 1 2 2 3 3 -1 -1".into(),
            format!("a1,b1,b1,a1,b1,b1,a1,b1,b1,{ends}")
        )
    );
    // A batch that is longer than was asked for reaches no operator, and no caller.
    let (cx, _) = context(1 << 20, 2);
    let all: Vec<(i32, i32)> = (4..9).map(|n| (n, 1)).collect();
    for operators in [Vec::new(), vec![Box::new(NOT_THREE) as Box<dyn Operator>]] {
        let scan = Greedy(storage(&all, false).scan(1, &[1, 2]).unwrap());
        let mut pipeline = Pipeline::new(Box::new(scan), operators);
        let mut counts = Vec::new();
        while let Some(batch) = pipeline.next(&cx).unwrap() {
            counts.push(batch.count());
        }
        assert_eq!(counts, [2, 2, 1]);
    }
    // Three rows, two at most: one, then two.
    assert_eq!(
        repeats(9, 2, None),
        (
            "1 1 2 3 2 3 -1 -1".into(),
            format!("a1,b1,b1,a2,b2,b2,{ends}")
        )
    );
    // One at most: down to a single row.
    assert_eq!(repeats(9, 1, None), repeats(1, 2, None));
}

#[test]
fn enough_stops_what_is_above_and_nothing_below() {
    // The operator above LIMIT is neither asked for more nor told of the end.
    assert_eq!(
        repeats(1, 2, Some(3)),
        ("1 1 2 -1".into(), "a1,b1,b1,a1,b1,b end".into())
    );
    assert_eq!(
        repeats(1, 2, Some(1)),
        ("1 -1".into(), "a1,b1,b end".into())
    );
    // Enough at the end above: what is below is still told of its own.
    assert_eq!(repeats(1, 2, Some(7)), repeats(1, 2, None));
    every_answer_gives_what_one_row_at_a_time_gives();
}

/// What an operator has to say to a row, or at the end: rows, then an error, then that it
/// needs no more.
#[derive(Debug, Clone, Default)]
struct Answer {
    rows: Vec<i32>,
    fault: bool,
    enough: bool,
}

/// In which answers a [`Say`] says it.
#[derive(Debug, Clone, Copy)]
struct Pack {
    /// The rows of the first answer, and of each one after it (then at least one).
    rows: usize,
    /// The error, or that it is enough, comes with the first answer though there are more.
    fault_first: bool,
    enough_first: bool,
    /// No rows are an empty batch, not none.
    empty: bool,
    /// It refuses a batch of more than one row.
    refuse: bool,
}

/// An operator that hands rows on, and has `answer` for the row `on` and `end` for the end.
#[derive(Debug, Clone)]
struct Say {
    on: i32,
    answer: Answer,
    end: Answer,
    pack: Pack,
    left: VecDeque<i32>,
    fault: bool,
    enough: bool,
}

impl Say {
    fn new(on: i32, answer: Answer, end: Answer, pack: Pack) -> Say {
        Say {
            on,
            answer,
            end,
            pack,
            left: VecDeque::new(),
            fault: false,
            enough: false,
        }
    }

    fn to(&self, row: i32) -> Answer {
        if row == self.on {
            return self.answer.clone();
        }
        Answer {
            rows: vec![row],
            ..Answer::default()
        }
    }

    fn take(&mut self, answer: Answer) -> bool {
        self.left.extend(answer.rows);
        (self.fault, self.enough) = (answer.fault, answer.enough);
        !(answer.fault || answer.enough)
    }

    /// The next `most` rows. When it is refused nothing has changed.
    fn piece(&mut self, cx: &Context, most: usize) -> Result<Given, ExecError> {
        let count = most.min(self.left.len());
        let rows: Vec<Value> = self.left.iter().take(count).map(|row| Int(*row)).collect();
        let batch = if count > 0 || self.pack.empty {
            let column = vector(Kind::Int4, &rows, &cx.account)?;
            Some(Batch::new(count, vec![Arc::new(column)])?)
        } else {
            None
        };
        self.left.drain(..count);
        let more = !self.left.is_empty();
        let say = |what: &mut bool, first| (first || !more) && std::mem::take(what);
        let fault = say(&mut self.fault, self.pack.fault_first);
        Ok(Given {
            batch,
            more,
            fault: fault.then(|| ExecError::data("22012", "division by zero")),
            enough: say(&mut self.enough, self.pack.enough_first),
        })
    }
}

impl Operator for Say {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        if self.pack.refuse && batch.count() > 1 {
            return Err(ExecError::OutOfMemory { wanted: 1 });
        }
        for row in batch.rows() {
            let row = batch.columns()[0].cells::<i32>()?[usize::from(row)];
            if !self.take(self.to(row)) {
                break;
            }
        }
        let given = self.piece(cx, self.pack.rows);
        if given.is_err() {
            self.left.clear();
            self.take(Answer::default());
        }
        given
    }

    fn more(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.piece(cx, self.pack.rows.max(1))
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.take(self.end.clone());
        self.piece(cx, self.pack.rows)
    }
}

#[derive(Debug, Clone)]
enum Plan {
    Say(Say),
    Limit(usize, usize),
}

impl Plan {
    fn operator(&self) -> Box<dyn Operator> {
        match self.clone() {
            Plan::Say(say) => Box::new(say),
            Plan::Limit(skip, take) => Box::new(Limit { skip, take }),
        }
    }
}

/// The reference: one row at a time through all the operators, each asked for no more than
/// what those below it want. The operator that has had enough, when one has; `Err` for 22012.
fn give(plan: &mut [Plan], at: usize, row: i32, out: &mut Vec<i32>) -> Result<Option<usize>, ()> {
    let answer = match plan.get_mut(at) {
        None => {
            out.push(row);
            return Ok(None);
        }
        Some(Plan::Say(say)) => say.to(row),
        Some(Plan::Limit(skip, take)) => {
            let given = *skip == 0;
            *skip -= usize::from(!given);
            *take -= usize::from(given);
            Answer {
                rows: if given { vec![row] } else { Vec::new() },
                fault: false,
                enough: *take == 0,
            }
        }
    };
    pass(plan, at, answer, out)
}

fn pass(
    plan: &mut [Plan],
    at: usize,
    answer: Answer,
    out: &mut Vec<i32>,
) -> Result<Option<usize>, ()> {
    for row in answer.rows {
        if let Some(enough) = give(plan, at + 1, row, out)? {
            return Ok(Some(enough));
        }
    }
    if answer.fault {
        return Err(());
    }
    Ok(answer.enough.then_some(at))
}

fn one_by_one(plan: &[Plan], rows: &[i32], broken: bool) -> (Vec<i32>, &'static str) {
    let (mut plan, mut out) = (plan.to_vec(), Vec::new());
    let idle = |plan: &Plan| matches!(plan, Plan::Limit(_, 0));
    let mut from = plan.iter().rposition(idle).map(|at| at + 1);
    for row in rows {
        if from.is_none() {
            match give(&mut plan, 0, *row, &mut out) {
                Ok(enough) => from = enough.map(|at| at + 1),
                Err(()) => return (out, "22012"),
            }
        }
    }
    if from.is_none() && broken {
        return (out, "XX001");
    }
    let mut at = from.unwrap_or(0);
    while at < plan.len() {
        let end = match &plan[at] {
            Plan::Say(say) => say.end.clone(),
            Plan::Limit(..) => Answer::default(),
        };
        match pass(&mut plan, at, end, &mut out) {
            Ok(enough) => at = enough.unwrap_or(at) + 1,
            Err(()) => return (out, "22012"),
        }
    }
    (out, "")
}

fn through(plan: &[Plan], rows: &[i32], broken: bool, cx: &Context) -> (Vec<i32>, String) {
    let rows: Vec<(i32, i32)> = rows.iter().map(|row| (*row, 0)).collect();
    let scan = storage(&rows, broken).scan(1, &[1]).unwrap();
    let operators = plan.iter().map(Plan::operator).collect();
    let mut pipeline = Pipeline::new(scan, operators);
    let (lines, error) = drain(&mut pipeline, cx);
    let error = error.map_or(String::new(), |e| e.parts().sqlstate.into_owned());
    (
        lines.iter().map(|line| line.parse().unwrap()).collect(),
        error,
    )
}

/// The plan at every batch size, and with each of its charges refused once.
fn check(plan: &[Plan], rows: &[i32], broken: bool, refusals: bool) {
    let wanted = one_by_one(plan, rows, broken);
    let wanted = (wanted.0, wanted.1.to_owned());
    for size in [1, 2, 3, 1024] {
        let (cx, account) = context(1 << 20, size);
        let got = through(plan, rows, broken, &cx);
        assert_eq!(got, wanted, "batches of {size}: {plan:?}");
        assert_eq!(account.used(), 0);
        for nth in 1.. {
            let mut cx = context(0, size).0;
            let account = Nth::new(nth);
            cx.account = Arc::<Nth>::clone(&account);
            if !refusals {
                break;
            }
            let got = through(plan, rows, broken, &cx);
            let gone = got.1 == "53200" && wanted.0.starts_with(&got.0);
            assert!(got == wanted || gone, "charge {nth}: {got:?} {plan:?}");
            assert_eq!(account.used.load(Ordering::Relaxed), 0);
            if !account.hit() {
                break;
            }
        }
    }
}

/// Every answer from push, more and finish: with no rows, an empty batch, some and more than
/// a batch, with the rest, the error and the end of its input said at once or later, alone
/// and together; an operator below that has its own end to tell of, and LIMIT between them.
fn every_answer_gives_what_one_row_at_a_time_gives() {
    let bits = |n: usize, bit: usize| n >> bit & 1 == 1;
    for n in 0..1 << 7 {
        for (rows, count) in [(0, 0), (0, 3), (1, 3), (2, 3), (5, 5), (5, 0)] {
            let pack = Pack {
                rows,
                fault_first: bits(n, 0),
                enough_first: bits(n, 1),
                empty: bits(n, 2),
                refuse: bits(n, 3),
            };
            let answer = Answer {
                rows: (0..count).map(|n| 20 + n).collect(),
                fault: bits(n, 4),
                enough: bits(n, 5),
            };
            let say = if bits(n, 6) {
                Say::new(2, answer, Answer::default(), pack)
            } else {
                Say::new(0, Answer::default(), answer, pack)
            };
            let own = Answer {
                rows: vec![7],
                ..Answer::default()
            };
            let last = Plan::Say(Say::new(0, Answer::default(), own, pack));
            for take in [1, 2, 3, 4, 9] {
                let plan = [Plan::Say(say.clone()), Plan::Limit(0, take), last.clone()];
                check(&plan, &[1, 2, 3], bits(n, 0), take > 3 && n % 3 == 0);
            }
        }
    }
}

#[test]
fn a_cancel_is_seen_between_two_batches() {
    let rows = [(8, 2), (9, 3), (5, 5)];
    let (cx, account) = context(1 << 20, 1);
    let scan = storage(&rows, false).scan(1, &[1, 2]).unwrap();
    let mut pipeline = Pipeline::new(scan, vec![Box::new(DIVIDE)]);
    assert_eq!(pipeline.next(&cx).unwrap().map(|b| b.count()), Some(1));
    cx.interrupt.store(true, Ordering::Relaxed);
    assert_eq!(pipeline.next(&cx).unwrap_err().parts().sqlstate, "57014");
    drop(pipeline);
    assert_eq!(account.used(), 0);
    // And while an operator has more to give, though no source is asked.
    let (cx, _) = context(1 << 20, 1);
    let twice = Repeat {
        most: 1,
        times: 2,
        left: None,
        log: Arc::default(),
        name: "a",
    };
    let scan = storage(&rows, false).scan(1, &[1]).unwrap();
    let mut pipeline = Pipeline::new(scan, vec![Box::new(twice)]);
    assert_eq!(pipeline.next(&cx).unwrap().map(|b| b.count()), Some(1));
    cx.interrupt.store(true, Ordering::Relaxed);
    assert_eq!(pipeline.next(&cx).unwrap_err().parts().sqlstate, "57014");
}

#[test]
fn many_operators_and_pipelines_do_not_nest_calls() {
    let rows = [(8, 2)];
    let done = std::thread::Builder::new()
        .stack_size(128 << 10)
        .spawn(move || {
            let (cx, account) = context(1 << 24, 1);
            let operators = (0..20_000)
                .map(|_| Box::new(NOT_THREE) as Box<dyn Operator>)
                .collect();
            let scan = storage(&rows, false).scan(1, &[1, 2]).unwrap();
            let got = drain(&mut Pipeline::new(scan, operators), &cx);
            // The list of what is left to do, here the ends of them all, is charged.
            assert!(account.peak() > 20_000 * size_of::<usize>());
            assert_eq!(account.used(), 0);
            got
        });
    assert_eq!(
        done.unwrap().join().unwrap(),
        (vec!["8|2".to_owned()], None)
    );
}

#[test]
fn everything_a_run_holds_can_go_to_another_thread() {
    fn send<T: Send>() {}
    send::<Pipeline>();
    send::<Context>();
    send::<Value>();
}
