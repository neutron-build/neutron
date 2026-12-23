//! D1–D5 and C1–C4, with the double's operators.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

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
            input: Pipeline::new(scan(&rows), Vec::new()),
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
}

/// Pulls all of another input at the first batch, as a hash join its build side, and gives
/// the number of its rows for each row.
#[derive(Debug)]
struct Build {
    input: Pipeline,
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
