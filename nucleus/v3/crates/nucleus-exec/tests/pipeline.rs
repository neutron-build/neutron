//! D1–D7 and C1–C7, with the double's operators.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use nucleus_exec::context::{Cause, Interrupt};
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::pipeline::{Given, Operator, Pipeline, Start};
use nucleus_exec::scan::{Source, Storage};
use nucleus_exec::{Batch, Context, ExecError, Kind, Vector};
use nucleus_exec_testkit::table::Run;
use nucleus_exec_testkit::table::{Checked, Limit, MemStorage, Nth, Table, drain, every_run};
use nucleus_exec_testkit::values::{Value, Value::Int, context, list, vector};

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

/// The scan of these rows, or a source that gives the refusal it met.
fn open(rows: &[(i32, i32)], broken: bool, columns: &[u16], cx: &Context) -> Box<dyn Source> {
    let scan = storage(rows, broken).scan(cx, 1, columns);
    scan.unwrap_or_else(|error| Box::new(Refused(error)))
}

#[derive(Debug)]
struct Refused(ExecError);

impl Source for Refused {
    fn next(&mut self, _: &Context) -> Result<Option<Batch>, ExecError> {
        Err(self.0.clone())
    }

    fn reset(&mut self) {}
}

/// The int4 of a row, of a constant too.
fn int(column: &Vector, row: usize) -> Result<i32, ExecError> {
    Ok(column.cells::<i32>()?[row * column.stride()])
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
            match (self.0)(int(a, at)?, int(b, at)?) {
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
        let columns = List::of([Arc::new(out), Arc::clone(b)], &cx.account)?;
        let batch = batch.with_columns(columns)?;
        Ok(Given {
            batch: Some(batch.select(List::of(rows, &cx.account)?)?),
            fault,
            ..Given::default()
        })
    }

    fn reset(&mut self) {}
}

fn answer(
    rows: &[(i32, i32)],
    broken: bool,
    limit: Limits,
    cap: usize,
    size: usize,
) -> (String, String) {
    let (cx, account) = context(cap, size);
    let mut operators: Vec<Box<dyn Operator>> = vec![Box::new(NOT_THREE), Box::new(DIVIDE)];
    if let Some((skip, take)) = limit {
        operators.push(Box::new(Limit::of(skip, take)));
    }
    let scan = open(rows, broken, &[1, 2], &cx);
    let operators = operators.into_iter().map(Checked::of).collect();
    let mut pipeline = Pipeline::new(scan, operators);
    if cap == 1 << 20 {
        // Where memory is short, less may fit beside what is kept from the run before.
        every_run(&mut pipeline, &cx);
    }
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
    let zero = || Box::new(Limit::of(0, 0));
    let operators: Vec<Box<dyn Operator>> =
        vec![zero(), Box::new(repeat("a")), zero(), Box::new(repeat("b"))];
    let (cx, _) = context(1 << 20, 2);
    let scan = open(&[(1, 0)], true, &[1], &cx);
    let got = drain(&mut Pipeline::new(scan, operators), &cx);
    assert_eq!(got, (vec!["-1".to_owned()], None));
    assert_eq!(*log.lock().unwrap(), ["b end"]);
    // Batches of no row at all are a broken plan, not a statement without an end.
    let (cx, _) = context(1 << 20, 0);
    let scan = || open(&[(1, 1)], false, &[1], &cx);
    let mut pipeline = Pipeline::new(Box::new(Greedy(scan())), Vec::new());
    for source in [&mut pipeline as &mut dyn Source, scan().as_mut()] {
        let error = source.next(&cx).unwrap_err();
        assert_eq!(error.parts().sqlstate, "XX000");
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
    for cap in (0..8000).step_by(100) {
        let (cx, account) = context(cap, 8);
        let scan = |rows| open(rows, false, &[1, 2], &cx);
        let build = Build {
            input: Box::new(Pipeline::new(scan(&rows), Vec::new())),
            held: Vec::new(),
            pulled: false,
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
            let (mut cx, _) = context(1 << 20, 2);
            let account = Nth::new(nth, Arc::clone(&cx.account));
            cx.account = Arc::<Nth>::clone(&account);
            let scan = |rows| open(rows, false, &[1, 2], &cx);
            let input = if bare {
                scan(&rows[..8])
            } else {
                Box::new(Pipeline::new(scan(&rows[..8]), Vec::new()))
            };
            let build = Build {
                input,
                held: Vec::new(),
                pulled: false,
            };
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
    // Asked again, the scan itself: refused at the second column of its one row, and cancelled.
    let mut cx = context(200, 4).0;
    let mut small = open(&rows, true, &[1, 2], &cx);
    let first = small.next(&cx).unwrap_err();
    cx.account = context(1 << 20, 4).1;
    assert_eq!(small.next(&cx).unwrap_err(), first);
    let mut stopped = open(&rows, true, &[1, 2], &cx);
    cx.interrupt.set(Cause::Request);
    stopped.next(&cx).unwrap_err();
    cx.interrupt = Arc::default();
    let error = stopped.next(&cx).unwrap_err();
    assert_eq!(error, ExecError::Canceled(Cause::Request));
    assert!(refused > 10, "{refused}");
}

/// Pulls all of another input at the first batch, as a hash join its build side, and gives
/// the number of its rows for each row.
#[derive(Debug)]
struct Build {
    input: Box<dyn Source>,
    held: Vec<Batch>,
    pulled: bool,
}

impl Operator for Build {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        while !self.pulled {
            match self.input.next(cx)? {
                Some(more) => self.held.push(more),
                None => self.pulled = true,
            }
        }
        let count: usize = self.held.iter().map(Batch::count).sum();
        let count = Int(i32::try_from(count).unwrap());
        let one = vector(Kind::Int4, &[count], &cx.account)?.into_constant()?;
        Ok(Given {
            batch: Some(batch.with_columns(List::of([Arc::new(one)], &cx.account)?)?),
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        self.input.reset();
        self.held.clear();
        self.pulled = false;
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
        let batch = Batch::new(1, List::of([Arc::new(last)], &cx.account)?)?;
        Ok(Given {
            batch: Some(batch),
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        self.left = None;
    }
}

/// Needs no more input from 3 on and has 100 and 101 to give then, as a merge join whose other
/// side goes on. It promises them, or keeps them for its end.
#[derive(Debug)]
struct Owes {
    promises: bool,
    owed: Vec<Value>,
    paid: bool,
}

impl Operator for Owes {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let (cells, step) = (
            batch.columns()[0].cells::<i32>()?,
            batch.columns()[0].stride(),
        );
        let rows = batch
            .rows()
            .filter(|row| cells[usize::from(*row) * step] < 3);
        let rows: Vec<u16> = rows.collect();
        let enough = rows.len() < batch.count();
        Ok(Given {
            batch: Some(batch.clone().select(List::of(rows, &cx.account)?)?),
            more: enough && self.promises,
            enough,
            ..Given::default()
        })
    }

    fn more(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let owed = if self.paid { &[][..] } else { &self.owed };
        let column = Arc::new(vector(Kind::Int4, owed, &cx.account)?);
        let batch = Batch::new(owed.len(), List::of([column], &cx.account)?)?;
        self.paid = true;
        Ok(Given {
            batch: Some(batch),
            ..Given::default()
        })
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.more(cx)
    }

    fn reset(&mut self) {
        self.paid = false;
    }
}

fn owes(size: usize, promises: bool, look: fn(Box<dyn Operator>) -> Box<dyn Operator>) -> String {
    let (cx, _) = context(1 << 20, size);
    let scan = open(&[(1, 0), (2, 0), (3, 0), (4, 0)], false, &[1], &cx);
    let owed = vec![Int(100), Int(101)];
    let paid = false;
    let operator = look(Box::new(Owes {
        promises,
        owed,
        paid,
    }));
    let (lines, error) = every_run(&mut Pipeline::new(scan, vec![operator]), &cx);
    assert_eq!(error, None);
    lines.join(" ")
}

#[test]
fn an_operator_that_had_enough_is_not_asked_for_its_end() {
    for size in SIZES {
        assert_eq!(owes(size, false, |operator| operator), "1 2", "{size}");
        assert_eq!(owes(size, true, Checked::of), "1 2 100 101", "{size}");
    }
}

#[test]
fn what_an_operator_owes_and_did_not_promise_is_noticed() {
    for size in SIZES {
        let asked = std::panic::catch_unwind(|| owes(size, false, Checked::of));
        let said = asked.unwrap_err();
        let said = said.downcast_ref::<&str>().unwrap();
        assert!(said.contains("did not promise"), "{size} {said}");
    }
    // Nor does the driver tell one of its end that wants no input.
    #[derive(Debug)]
    struct Idle(Vec<Value>);
    impl Operator for Idle {
        fn start(&mut self, _: &Context) -> Result<Start, ExecError> {
            Ok(Start::Enough)
        }
        fn push(&mut self, _: &Context, _: &Batch) -> Result<Given, ExecError> {
            Err(ExecError::Internal("a row that it does not want"))
        }
        fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
            let column = Arc::new(vector(Kind::Int4, &self.0, &cx.account)?);
            let batch = Batch::new(self.0.len(), List::of([column], &cx.account)?)?;
            Ok(Given {
                batch: Some(batch),
                ..Given::default()
            })
        }
        fn reset(&mut self) {}
    }
    let start = |owed| {
        let (cx, _) = context(1 << 20, 4);
        Checked::of(Box::new(Idle(owed))).start(&cx)
    };
    assert_eq!(start(Vec::new()), Ok(Start::Enough));
    // One that is not looked at: what it would say at its end is never asked for.
    let (cx, _) = context(1 << 20, 4);
    let scan = open(&[(1, 0)], false, &[1], &cx);
    let mut idle = Pipeline::new(scan, vec![Box::new(Idle(vec![Int(1)]))]);
    assert_eq!(every_run(&mut idle, &cx), (Vec::new(), None));
    let said = std::panic::catch_unwind(|| start(vec![Int(1)])).unwrap_err();
    assert!(
        said.downcast_ref::<&str>()
            .unwrap()
            .contains("did not promise")
    );
}

/// A source that gives all it has at once, whatever it is asked for.
#[derive(Debug)]
struct Greedy(Box<dyn Source>);

impl Source for Greedy {
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        let mut cx = cx.clone();
        cx.batch_rows = 1024;
        self.0.next(&cx)
    }

    fn reset(&mut self) {
        self.0.reset();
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
        operators.push(Box::new(Limit::of(0, take)));
    }
    operators.push(repeat("b", 9, 1));
    let (cx, _) = context(1 << 20, size);
    let scan = open(&[(1, 0), (2, 0), (3, 0)], false, &[1], &cx);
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
        let scan = Greedy(open(&all, false, &[1, 2], &cx));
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
            Some(Batch::new(
                count,
                List::of([Arc::new(column)], &cx.account)?,
            )?)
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
            let row = int(&batch.columns()[0], usize::from(row))?;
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

    fn reset(&mut self) {
        self.left.clear();
        self.take(Answer::default());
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
            Plan::Limit(skip, take) => Box::new(Limit::of(skip, take)),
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

fn through(
    plan: &[Plan],
    rows: &[i32],
    broken: bool,
    cx: &Context,
    run: fn(&mut Pipeline, &Context) -> Run,
) -> (Vec<i32>, String) {
    let rows: Vec<(i32, i32)> = rows.iter().map(|row| (*row, 0)).collect();
    let scan = open(&rows, broken, &[1], cx);
    let operators = plan.iter().map(Plan::operator).collect();
    let mut pipeline = Pipeline::new(scan, operators);
    let (lines, error) = run(&mut pipeline, cx);
    let error = error.map_or(String::new(), |e| e.parts().sqlstate.into_owned());
    (
        lines.iter().map(|line| line.parse().unwrap()).collect(),
        error,
    )
}

/// The plan at every batch size, and run again after every way a run can end, with each of its
/// charges refused once and what it gives then.
fn check(plan: &[Plan], rows: &[i32], broken: bool, refusals: bool) {
    let wanted = one_by_one(plan, rows, broken);
    let wanted = (wanted.0, wanted.1.to_owned());
    // Side by side: a size's run shares nothing with another's.
    std::thread::scope(|sizes| {
        for size in [1, 2, 3, 1024] {
            let wanted = &wanted;
            sizes.spawn(move || check_at(size, plan, rows, broken, refusals, wanted));
        }
    });
}

fn check_at(
    size: usize,
    plan: &[Plan],
    rows: &[i32],
    broken: bool,
    refusals: bool,
    wanted: &(Vec<i32>, String),
) {
    let (cx, account) = context(1 << 20, size);
    let run = if refusals { every_run } else { drain };
    let got = through(plan, rows, broken, &cx, run);
    assert_eq!(&got, wanted, "batches of {size}: {plan:?}");
    assert_eq!(account.used(), 0);
    for nth in 1.. {
        let (mut cx, own) = context(1 << 20, size);
        let account = Nth::new(nth, Arc::clone(&cx.account));
        cx.account = Arc::<Nth>::clone(&account);
        if !refusals {
            break;
        }
        let got = through(plan, rows, broken, &cx, drain);
        let gone = got.1 == "53200" && wanted.0.starts_with(&got.0);
        assert!(got == *wanted || gone, "charge {nth}: {got:?} {plan:?}");
        assert_eq!(own.used(), 0);
        if !account.hit() {
            break;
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
    let scan = open(&rows, false, &[1, 2], &cx);
    let mut pipeline = Pipeline::new(scan, vec![Box::new(DIVIDE)]);
    assert_eq!(pipeline.next(&cx).unwrap().map(|b| b.count()), Some(1));
    cx.interrupt.set(Cause::Request);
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
    let scan = open(&rows, false, &[1], &cx);
    let mut pipeline = Pipeline::new(scan, vec![Box::new(twice)]);
    assert_eq!(pipeline.next(&cx).unwrap().map(|b| b.count()), Some(1));
    cx.interrupt.set(Cause::Request);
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
            let scan = open(&rows, false, &[1, 2], &cx);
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

/// C6: whatever the memory, all the rows in their order, or as many as fit one by one and
/// then 53200; and a cut for want of memory wants none itself (D3).
#[test]
fn a_scan_that_is_refused_memory_gives_fewer_rows() {
    let rows: Vec<(i32, i32)> = (0..64).map(|n| (n, 1)).collect();
    let whole: Vec<String> = (0..64).map(|n| format!("{n}|1")).collect();
    let (mut all, mut none) = (0, 0);
    for cap in 0..1500 {
        let (cx, account) = context(cap, 64);
        let mut pipeline = Pipeline::new(open(&rows, false, &[1, 2], &cx), Vec::new());
        let (lines, error) = drain(&mut pipeline, &cx);
        match error {
            None => assert_eq!(lines, whole, "{cap}"),
            // One row takes as much as another: the first is refused, or none.
            Some(error) => assert_eq!((error.parts().sqlstate, lines.len()), ("53200".into(), 0)),
        }
        all += usize::from(!lines.is_empty());
        none += usize::from(lines.is_empty());
        drop(pipeline);
        assert_eq!(account.used(), 0);
    }
    assert!(all > 500 && none > 200, "{all} {none}");
    // An operator that takes a row at a time cuts a batch of 1,024 without a byte more.
    let (cx, account) = context(1 << 20, 1024);
    let columns = vec![Arc::new(
        vector(Kind::Int4, &[Int(1); 1024], &cx.account).unwrap(),
    )];
    let batch = Batch::new(1024, List::of(columns, &cx.account).unwrap()).unwrap();
    let used = account.used();
    for from in 0..1024 {
        let part = batch.part(from, 1);
        assert_eq!(
            (part.count(), part.rows().next()),
            (1, u16::try_from(from).ok())
        );
        assert_eq!(account.used(), used);
    }
}

/// Every cause has PG 17's words, and of two the stronger is told, whichever came first.
#[test]
fn a_statement_is_stopped_for_a_cause() {
    let causes = [
        (Cause::Request, false),
        (Cause::StatementTimeout, false),
        (Cause::IdleInTransaction, true),
        (Cause::TransactionTimeout, true),
    ];
    for (n, (cause, ends)) in causes.into_iter().enumerate() {
        assert_eq!(cause.ends_session(), ends);
        for (weaker, _) in &causes[..=n] {
            for both in [[cause, *weaker], [*weaker, cause]] {
                let (cx, _) = context(1 << 20, 4);
                assert_eq!((cx.interrupted(), cx.interrupt.cause()), (Ok(()), None));
                let mut pipeline = Pipeline::new(open(&[(1, 1)], false, &[1], &cx), Vec::new());
                let theirs = Arc::clone(&cx.interrupt);
                std::thread::spawn(move || both.map(|cause| theirs.set(cause)))
                    .join()
                    .unwrap();
                assert_eq!(cx.interrupt.cause(), Some(cause));
                let stopped = pipeline.next(&cx).unwrap_err();
                assert_eq!(stopped, ExecError::Canceled(cause));
            }
        }
    }
    // Two threads at once, neither before the other: each waits for the other at every flag,
    // awake, for the time between a load and a store is short.
    let turns = [AtomicUsize::new(0), AtomicUsize::new(0)];
    let flags: Vec<Interrupt> = (0..20_000).map(|_| Interrupt::default()).collect();
    std::thread::scope(|scope| {
        for (mine, cause) in [(0, Cause::Request), (1, Cause::TransactionTimeout)] {
            let (turns, flags) = (&turns, &flags);
            scope.spawn(move || {
                for (n, flag) in flags.iter().enumerate() {
                    turns[mine].store(n + 1, Ordering::SeqCst);
                    let mut looks = 0;
                    while turns[1 - mine].load(Ordering::SeqCst) <= n {
                        looks += 1;
                        if looks % 1000 == 0 {
                            std::thread::yield_now();
                        }
                    }
                    flag.set(cause);
                }
            });
        }
    });
    let told = |flag: &Interrupt| flag.cause() == Some(Cause::TransactionTimeout);
    assert!(flags.iter().all(told));
}

/// What an operator keeps is a copy without the rows that were filtered out, and its own
/// account pays for all of it (docs of `nucleus_exec::memory`, "Who pays").
#[test]
fn a_batch_that_is_kept_is_paid_for_by_who_keeps_it() {
    let (cx, statement) = context(1 << 20, 4);
    let own = Capped::new(1 << 20, None);
    let mine: Arc<dyn Account> = Arc::<Capped>::clone(&own);
    let rows = [(1, 5), (2, 6), (3, 7)];
    let mut scan = open(&rows, false, &[2, 1], &cx);
    let batch = scan.next(&cx).unwrap().unwrap().part(1, 2);
    assert_eq!((batch.len(), batch.count()), (6, 2));
    let kept = batch.keep(&mine).unwrap();
    drop((batch, scan));
    assert_eq!(statement.used(), 0);
    assert_eq!((kept.len(), kept.count()), (2, 2));
    let column = |n: usize| kept.columns()[n].cells::<i32>().unwrap().to_vec();
    assert_eq!((column(0), column(1)), (vec![6, 7], vec![2, 3]));
    assert!(own.used() > 2 * size_of::<Vector>());
    drop(kept);
    assert_eq!(own.used(), 0);
    let mut scan = open(&rows, false, &[1], &cx);
    let batch = scan.next(&cx).unwrap().unwrap();
    let small: Arc<dyn Account> = Capped::new(100, None);
    assert_eq!(batch.keep(&small).unwrap_err().parts().sqlstate, "53200");
}

/// One side of a hash join on the first column: the other side is pulled at the start, or at the
/// first batch, and for an inner join there is an end when it is empty.
#[derive(Debug)]
struct Joins {
    other: Pipeline,
    at_start: bool,
    held: Option<Vec<i32>>,
}

impl Joins {
    fn build(&mut self, cx: &Context) -> Result<bool, ExecError> {
        if self.held.is_none() {
            let mut held = Vec::new();
            while let Some(batch) = self.other.next(cx)? {
                for row in batch.rows() {
                    held.push(int(&batch.columns()[0], usize::from(row))?);
                }
            }
            self.held = Some(held);
        }
        Ok(self.held.iter().all(Vec::is_empty))
    }
}

impl Operator for Joins {
    fn start(&mut self, cx: &Context) -> Result<Start, ExecError> {
        let empty = self.at_start && self.build(cx)?;
        Ok(if empty { Start::Enough } else { Start::Input })
    }

    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        if self.build(cx)? {
            return Ok(Given {
                enough: true,
                ..Given::default()
            });
        }
        let held = self.held.iter().flatten().collect::<Vec<_>>();
        let (cells, step) = (
            batch.columns()[0].cells::<i32>()?,
            batch.columns()[0].stride(),
        );
        let rows = batch
            .rows()
            .filter(|row| held.contains(&&cells[usize::from(*row) * step]));
        let rows: Vec<u16> = rows.collect();
        Ok(Given {
            batch: Some(batch.clone().select(List::of(rows, &cx.account)?)?),
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        self.other.reset();
        self.held = None;
    }
}

/// D6 with 17.11's answers: a join whose other side is read first gives neither row nor error
/// when that is empty; one that asks for its own first row has that row's error, and none of the
/// other side's when it has no row; and LIMIT 0 above keeps both from being asked.
#[test]
fn a_join_reads_its_other_side_before_a_row_or_after_the_first() {
    let bad = &[(2, 0), (4, 1)][..];
    let good = &[(4, 2), (3, 1), (5, 1)][..];
    let cases: [(&[_], &[_], bool, &str, &str); 9] = [
        (bad, &[], true, "", ""),
        (bad, &[], false, "", "22012"),
        (good, &[], false, "", ""),
        (&[], bad, true, "", "22012"),
        (&[], bad, false, "", ""),
        (good, bad, true, "", "22012"),
        (good, good, true, "2 3 5", ""),
        (good, good, false, "2 3 5", ""),
        (bad, good, true, "", "22012"),
    ];
    for size in SIZES {
        for (mine, others, at_start, lines, state) in cases {
            for take in [None, Some(9), Some(0)] {
                let (cx, account) = context(1 << 20, size);
                let side = |rows| (open(rows, false, &[1, 2], &cx), Box::new(DIVIDE));
                let (scan, divide) = side(others);
                let joins = Joins {
                    other: Pipeline::new(scan, vec![divide]),
                    at_start,
                    held: None,
                };
                let (scan, divide) = side(mine);
                let mut operators: Vec<Box<dyn Operator>> = vec![divide, Box::new(joins)];
                operators.extend(take.map(|take| Box::new(Limit::of(0, take)) as Box<_>));
                let operators = operators.into_iter().map(Checked::of).collect();
                let mut pipeline = Pipeline::new(scan, operators);
                let (got, error) = every_run(&mut pipeline, &cx);
                let got: Vec<&str> = got.iter().map(|l| l.split('|').next().unwrap()).collect();
                let error = error.map_or(String::new(), |e| e.parts().sqlstate.into_owned());
                let wanted = if take == Some(0) {
                    ("", "")
                } else {
                    (lines, state)
                };
                let which = format!("{size} {mine:?} {others:?} {at_start} {take:?}");
                assert_eq!((&*got.join(" "), &*error), wanted, "{which}");
                drop(pipeline);
                assert_eq!(account.used(), 0);
            }
        }
    }
}

/// LIMIT by a parameter that it reads at its start, and says in a log that it did.
#[derive(Debug)]
struct By {
    parameter: usize,
    limit: Limit,
    log: Arc<Mutex<Vec<String>>>,
}

impl Operator for By {
    fn start(&mut self, cx: &Context) -> Result<Start, ExecError> {
        let count = cx.parameters[self.parameter].cells::<i32>()?[0];
        self.log
            .lock()
            .unwrap()
            .push(format!("{}: {count}", self.parameter));
        let count = usize::try_from(count);
        let negative = |_| ExecError::data("2201W", "LIMIT must not be negative");
        self.limit = Limit::of(0, count.map_err(negative)?);
        self.limit.start(cx)
    }

    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        self.limit.push(cx, batch)
    }

    fn reset(&mut self) {
        self.limit.reset();
    }
}

/// D6: the last operator first; an error is the statement's before any row is asked for; and
/// what lies above one that wants no input does not start. And a nested loop: the next run has
/// the parameters of the next outer row, in the vectors of the one before.
#[test]
fn a_run_starts_from_the_last_operator_with_its_own_parameters() {
    let (cx, _) = context(1 << 20, 2);
    let log = Arc::new(Mutex::new(Vec::new()));
    let by = |parameter| -> Box<dyn Operator> {
        Box::new(By {
            parameter,
            limit: Limit::of(0, 0),
            log: Arc::clone(&log),
        })
    };
    // The scan would fail behind its rows, and does when it is asked for them all.
    let scan = open(&[(1, 0), (2, 0), (3, 0)], true, &[1], &cx);
    let mut pipeline = Pipeline::new(scan, vec![by(0), by(1)]);
    let parameter = || Arc::new(Vector::new(Kind::Int4, 1, &cx.account).unwrap());
    let mut mine = cx.clone();
    mine.parameters = Arc::new(list(vec![parameter(), parameter()]).unwrap());
    for ([first, last], rows, state, started) in [
        ([9, 9], 3, "XX001", "1: 9,0: 9"),
        ([3, 9], 3, "", "1: 9,0: 3"),
        ([1, 2], 1, "", "1: 2,0: 1"),
        ([-1, 0], 0, "", "1: 0"),
        ([-1, 2], 0, "2201W", "1: 2,0: -1"),
        ([2, 1], 1, "", "1: 1,0: 2"),
        ([2, -1], 0, "2201W", "1: -1"),
        ([2, 2], 2, "", "1: 2,0: 2"),
    ] {
        let parameters = Arc::get_mut(&mut mine.parameters).unwrap();
        for (place, value) in parameters.iter_mut().zip([first, last]) {
            let place = Arc::get_mut(place).unwrap();
            assert!(place.reuse(Kind::Int4, 1));
            place.cells_mut::<i32>().unwrap()[0] = value;
            place.make_constant().unwrap();
        }
        let (lines, error) = drain(&mut pipeline, &mine);
        let error = error.map_or(String::new(), |e| e.parts().sqlstate.into_owned());
        assert_eq!((lines.len(), &*error), (rows, state), "{first} {last}");
        assert_eq!(std::mem::take(&mut *log.lock().unwrap()).join(","), started);
        pipeline.reset();
    }
    // A cancel is seen between two starts, too.
    mine.interrupt.set(Cause::Request);
    let error = pipeline.next(&mine).unwrap_err();
    assert_eq!(
        (error, log.lock().unwrap().len()),
        (ExecError::Canceled(Cause::Request), 0)
    );
}

/// An operator that goes on for ever, and is stopped by the session at its third answer.
#[derive(Debug)]
struct Endless(usize);

impl Operator for Endless {
    fn push(&mut self, cx: &Context, _: &Batch) -> Result<Given, ExecError> {
        self.more(cx)
    }

    fn more(&mut self, cx: &Context) -> Result<Given, ExecError> {
        self.0 += 1;
        if self.0 == 3 {
            cx.interrupt.set(Cause::Request);
        }
        assert!(self.0 < 10, "a cancel that nobody sees");
        Ok(Given {
            more: true,
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        self.0 = 0;
    }
}

#[test]
fn a_cancel_is_seen_while_an_operator_goes_on_without_a_row() {
    let (cx, _) = context(1 << 20, 1);
    let scan = open(&[(1, 0)], false, &[1], &cx);
    let mut pipeline = Pipeline::new(scan, vec![Box::new(Endless(0))]);
    let error = pipeline.next(&cx).unwrap_err();
    assert_eq!(error, ExecError::Canceled(Cause::Request));
}

/// What a `reset` can forget.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Forgets {
    Nothing,
    /// The number of rows so far, which it gives at its end.
    Count,
    /// That it was refused memory.
    Refusal,
    /// Rows that it had still to give, when the run ends between two batches.
    Rest,
    /// Memory of every run.
    Memory,
}

/// Gives every row twice and the number of them at its end.
#[derive(Debug)]
struct Forgetful {
    forgets: Forgets,
    count: i32,
    rest: Option<Batch>,
    refused: bool,
    held: Vec<Vector>,
}

impl Operator for Forgetful {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        if self.refused {
            return Err(ExecError::Internal("asked again after a refusal"));
        }
        if let Some(rest) = self.rest.take() {
            return Ok(Given {
                batch: Some(rest),
                ..Given::default()
            });
        }
        let held = Vector::new(Kind::Int4, 1, &cx.account);
        // It cannot be undone, so it says so in `fault` (D3).
        match held {
            Ok(held) => self.held.push(held),
            Err(error) => {
                self.refused = true;
                return Ok(Given {
                    fault: Some(error),
                    ..Given::default()
                });
            }
        }
        self.count += i32::try_from(batch.count()).unwrap();
        self.rest = Some(batch.clone());
        Ok(Given {
            batch: Some(batch.clone()),
            more: true,
            ..Given::default()
        })
    }

    fn more(&mut self, _: &Context) -> Result<Given, ExecError> {
        Ok(Given {
            batch: self.rest.take(),
            ..Given::default()
        })
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let count = vector(Kind::Int4, &[Int(self.count)], &cx.account)?;
        let columns = List::of([Arc::new(count)], &cx.account)?;
        Ok(Given {
            batch: Some(Batch::new(1, columns)?),
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        let does = |what| self.forgets != what;
        if does(Forgets::Count) {
            self.count = 0;
        }
        if does(Forgets::Refusal) {
            self.refused = false;
        }
        if does(Forgets::Rest) {
            self.rest = None;
        }
        if does(Forgets::Memory) {
            self.held.clear();
        }
    }
}

/// Gives one row at its end, in the buffer that it made ready in the run before, and makes the
/// next one ready: what a run writes is charged to the account of the run before.
#[derive(Debug)]
struct Ahead(Option<Vector>);

impl Operator for Ahead {
    fn push(&mut self, _: &Context, _: &Batch) -> Result<Given, ExecError> {
        Ok(Given::default())
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let ready = || Vector::new(Kind::Int4, 1, &cx.account);
        let mut row = match self.0.take() {
            Some(row) => row,
            None => ready()?,
        };
        row.set_null(0, true)?;
        self.0 = Some(ready()?);
        Ok(Given {
            batch: Some(Batch::new(1, List::of([Arc::new(row)], &cx.account)?)?),
            ..Given::default()
        })
    }

    fn reset(&mut self) {}
}

/// Gives a NULL in its first run and in every later one the text that looks like it.
#[derive(Debug)]
struct Alike(Value);

impl Operator for Alike {
    fn push(&mut self, _: &Context, _: &Batch) -> Result<Given, ExecError> {
        Ok(Given::default())
    }

    fn finish(&mut self, cx: &Context) -> Result<Given, ExecError> {
        let row = Arc::new(vector(Kind::Bytes, &[self.0], &cx.account)?);
        Ok(Given {
            batch: Some(Batch::new(1, List::of([row], &cx.account)?)?),
            ..Given::default()
        })
    }

    fn reset(&mut self) {
        self.0 = Value::Text("NULL");
    }
}

/// D7, and that the kit sees it where it is not kept, and does not where it is.
#[test]
fn an_operator_that_forgets_to_go_back_is_noticed() {
    let run = |forgets| {
        move || {
            let (cx, _) = context(1 << 20, 2);
            let scan = open(&[(1, 0), (2, 0), (3, 0)], false, &[1], &cx);
            let operator = Forgetful {
                forgets,
                count: 0,
                rest: None,
                refused: false,
                held: Vec::new(),
            };
            let mut pipeline = Pipeline::new(scan, vec![Box::new(operator)]);
            every_run(&mut pipeline, &cx)
        }
    };
    let rows = ["1", "2", "1", "2", "3", "3", "3"].map(str::to_owned);
    assert_eq!(run(Forgets::Nothing)(), (rows.into(), None));
    for (forgets, words) in [
        (Forgets::Count, "run again after its end"),
        (Forgets::Refusal, "run again after a refusal"),
        (Forgets::Rest, "run again after an early end"),
        (Forgets::Memory, "it holds more"),
    ] {
        let said = std::panic::catch_unwind(run(forgets)).unwrap_err();
        let said = said.downcast_ref::<String>().cloned().unwrap_or_else(|| {
            let said = said.downcast_ref::<&str>().unwrap();
            (*said).to_owned()
        });
        assert!(said.contains(words), "{forgets:?} {said}");
    }
    let one = |operator: fn() -> Box<dyn Operator>| {
        move || {
            let (cx, _) = context(1 << 20, 2);
            let scan = open(&[(1, 0)], false, &[1], &cx);
            every_run(&mut Pipeline::new(scan, vec![operator()]), &cx)
        }
    };
    // It keeps D7, and what it charges to an account of a run that is over is not refused.
    let null = (vec!["NULL".to_owned()], None);
    assert_eq!(one(|| Box::new(Ahead(None)))(), null);
    // Another value with the same text is another answer.
    let alike = one(|| Box::new(Alike(Value::Null)));
    assert!(std::panic::catch_unwind(alike).is_err());
}
