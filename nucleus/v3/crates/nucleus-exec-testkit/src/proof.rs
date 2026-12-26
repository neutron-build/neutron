//! The proof of an operator: a plan run in every way a run can go wrong, and run again.
//!
//! It is given how to **make** the plan, for a plan that has run holds buffers and tables
//! whose charges are never made, and so never refused, again. What it sees, by what an
//! operator's author can forget:
//! - an answer that hangs on where the batches were cut: every size of [`SIZES`] gives the same;
//! - a refusal that was half undone, of one charge or of two in a row, for growth
//!   asks a second time for less, or at every charge from one on, or by a budget: the
//!   run gives all its rows, or the first of them and then 53200;
//! - an error or a cancel that a source tells of, or that comes in the middle of a call, and is
//!   taken for the end of an input;
//! - anything left behind for the next run, which has other parameters, and the one after it;
//! - memory that grows with the number of runs, however they end; a `reset` that charges; what
//!   is still charged when the plan is gone.
//!
//! What it does not see, so that the operator's own card tests it:
//! - a long loop that never looks at a cancel: with an input that is long;
//! - **an operator that gives up at the first refusal**, where fewer rows or a second try would
//!   have done: with a budget that has room for some rows, under which it must give them all;
//! - **memory that grows within a run**, as of one that keeps what it gave on until its `reset`:
//!   by the peak of its account, for an input and for one that is many times as long;
//! - **an `enough` that is never said**, as by a LIMIT that has all its rows and reads on: by
//!   the batches that its source was asked for;
//! - memory that nobody charged; an operator that pays for its rows from the statement's
//!   account and not from its own; the order of errors against PG 17's.

use std::sync::{Arc, Mutex};

use nucleus_exec::context::{Cause, Interrupt};
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::pipeline::{Given, Operator, Pipeline};
use nucleus_exec::scan::Source;
use nucleus_exec::{Batch, Context, ExecError, Kind};

use crate::table::{Rows, Run, lines, rows};
use crate::values::{Value, context, list, vector};

/// The sizes of a batch at which a plan is run.
pub const SIZES: [usize; 4] = [1, 2, 3, 1024];

/// The parameters of a run, each with its type's form.
pub type Parameters<'a> = &'a [(Kind, Value)];

/// More charges than this after a fault are a loop without an end.
const FOR_EVER: usize = 100_000;

/// A plan to prove. See the file's own words.
pub struct Proof<'a> {
    make: &'a (dyn Fn(&Context) -> Pipeline + Sync),
    runs: &'a [Parameters<'a>],
    any_order: bool,
}

impl<'a> Proof<'a> {
    /// The plan that `make` makes, whose operators are each in [`crate::table::Checked`], run
    /// with each of these parameters. An operator's own account is made in `make`, below the
    /// context's.
    ///
    /// Two of the runs must differ in their answer: what one leaves behind is not seen in one
    /// that gives the same anyway. [`Below`] makes any plan's rows hang on a parameter.
    pub fn of(
        make: &'a (dyn Fn(&Context) -> Pipeline + Sync),
        runs: &'a [Parameters<'a>],
    ) -> Proof<'a> {
        Proof {
            make,
            runs,
            any_order: false,
        }
    }

    /// The order of the rows is the operator's to choose, and may be another when it is short of
    /// memory, as that of a hash table which spills.
    #[must_use]
    pub fn in_any_order(self) -> Proof<'a> {
        Proof {
            any_order: true,
            ..self
        }
    }

    /// Prove it, or panic with what went wrong. The answer of each run, for the test to compare
    /// with what is right: that much the kit cannot know.
    pub fn run(&self) -> Vec<Run> {
        let wanted: Vec<Rows> = std::thread::scope(|scope| {
            // Side by side: a size's plans share nothing with another's.
            let sizes = SIZES.map(|size| scope.spawn(move || self.at(size)));
            let done = sizes.map(|size| {
                size.join()
                    .unwrap_or_else(|said| std::panic::resume_unwind(said))
            });
            for (size, answers) in SIZES.iter().zip(&done) {
                for (answer, first) in answers.iter().zip(&done[0]) {
                    let same = self.same(answer, first);
                    assert!(same, "batches of {size}: {}", differ(answer, first));
                }
            }
            let [first, ..] = done;
            first
        });
        let others = wanted.iter().any(|answer| *answer != wanted[0]);
        assert!(others, "every run gives the same");
        wanted.into_iter().map(lines).collect()
    }

    fn at(&self, size: usize) -> Vec<Rows> {
        let runs = 0..self.runs.len();
        let new = |run| Plan::new(self, size).run(run, None);
        let wanted: Vec<Rows> = runs.clone().map(new).collect();
        // Each run after each, with nothing wrong.
        let mut plan = Plan::new(self, size);
        for run in runs.clone().chain(runs.clone().rev()) {
            plan.again(run, &wanted, "another run");
        }
        let peak = plan.own.peak();
        let budgets = (0..40).map(|n| Fault::Budget(peak * n / 40));
        for run in runs {
            for fault in [
                Fault::Refuse(1),
                Fault::Refuse(2),
                Fault::Refuse(usize::MAX),
                Fault::Error,
                Fault::Cancel,
            ] {
                let mut nth = 0;
                while self.new_plan(size, run, (nth, fault), &wanted) {
                    nth += 1;
                }
            }
            for budget in budgets.clone() {
                self.new_plan(size, run, (0, budget), &wanted);
            }
            let ends = [Fault::Refuse(usize::MAX), Fault::Error, Fault::Cancel];
            for end in [None].into_iter().chain(ends.map(Some)) {
                self.held(size, run, end, &wanted);
            }
        }
        wanted
    }

    /// One plan whose runs end this way at every place, by a fault at a charge or by a caller that
    /// has had so many batches. It holds no more after it than before; when it does, for a buffer
    /// may have got its size only now, it ends there twice more, and must not grow each time.
    fn held(&self, size: usize, run: usize, end: Option<Fault>, wanted: &[Rows]) {
        let mut plan = Plan::new(self, size);
        plan.again(run, wanted, "nothing");
        plan.again(run, wanted, "one run");
        let mut held = plan.own.used();
        for nth in 0.. {
            let what = format!("{end:?} at {nth}, batches of {size}");
            let (mut there, mut grown) = (true, 0);
            loop {
                there &= match end {
                    None => plan.stop(run, nth),
                    Some(fault) => {
                        plan.run(run, Some((nth, fault)));
                        plan.faults.disarm()
                    }
                };
                plan.reset();
                plan.again(run, wanted, &what);
                if plan.own.used() <= held {
                    break;
                }
                (held, grown) = (plan.own.used(), grown + 1);
                assert!(grown < 3, "it holds more after {what}");
            }
            if !there {
                break;
            }
        }
    }

    /// One fault in the run of a new plan, and what the plan gives then. Whether there was one.
    fn new_plan(&self, size: usize, run: usize, fault: (usize, Fault), wanted: &[Rows]) -> bool {
        let mut plan = Plan::new(self, size);
        let got = plan.run(run, Some(fault));
        let hit = plan.faults.disarm();
        let first = self.starts(&got.0, &wanted[run].0);
        let cut = match (&got.1, fault.1) {
            (Some(ExecError::OutOfMemory { .. }), Fault::Refuse(_) | Fault::Budget(_)) => first,
            (Some(ExecError::Canceled(_)), Fault::Cancel) => first,
            (Some(error), Fault::Error) => first && (*error == broken() || *error == in_kernel()),
            _ => false,
        };
        let whole = self.same(&got, &wanted[run]);
        let what = format!("{:?} at charge {}, batches of {size}", fault.1, fault.0);
        let right = whole || (hit && cut);
        assert!(right, "{what}: {}", differ(&got, &wanted[run]));
        plan.reset();
        plan.again((run + 1) % self.runs.len(), wanted, &what);
        plan.again(run, wanted, &what);
        drop(plan.pipeline);
        assert_eq!(plan.own.used(), 0, "{what}: charged after the plan is gone");
        hit
    }

    fn same(&self, got: &Rows, wanted: &Rows) -> bool {
        got.1 == wanted.1 && got.0.len() == wanted.0.len() && self.starts(&got.0, &wanted.0)
    }

    /// Whether these are the first of the rows, or in any order some of them.
    fn starts<T: PartialEq>(&self, got: &[T], wanted: &[T]) -> bool {
        if !self.any_order {
            return wanted.starts_with(got);
        }
        let mut left: Vec<&T> = wanted.iter().collect();
        got.iter().all(|row| {
            let at = left.iter().position(|one| *one == row);
            at.map(|at| left.swap_remove(at)).is_some()
        })
    }
}

/// What goes wrong in a run, from a charge on that is counted from 0.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Fault {
    /// So many charges in a row are refused.
    Refuse(usize),
    /// Those that would take the plan above so many bytes are refused, whichever they are.
    Budget(usize),
    /// Whoever asks for memory, a scan or an operator, has an error that is none of memory's. Once:
    /// one that passed it over would meet the next, and look right.
    Error,
    /// The session cancels the statement.
    Cancel,
}

/// As text, though two values may look alike in it that are not.
fn differ(got: &Rows, wanted: &Rows) -> String {
    let [got, wanted] = [got, wanted].map(|rows| lines(rows.clone()));
    format!("{got:?}, not {wanted:?}")
}

fn broken() -> ExecError {
    ExecError::data("XX001", "a broken page")
}

/// What [`broken`] becomes in a kernel that makes a vector of its own: it cannot say which row's
/// error that is, and `nucleus_exec::functions` (F1) tells of a value's error only with its row.
fn in_kernel() -> ExecError {
    ExecError::Internal("a value's error from a kernel that does not say which row's")
}

/// The one account of a plan for all its runs, as a statement's is.
#[derive(Debug)]
struct Faults {
    above: Arc<Capped>,
    now: Mutex<Now>,
}

#[derive(Debug, Default)]
struct Now {
    fault: Option<(usize, Fault)>,
    /// Charges since the fault, its own the first.
    since: usize,
    interrupt: Arc<Interrupt>,
    resets: bool,
}

impl Faults {
    /// No fault from now on. Whether there was one.
    fn disarm(&self) -> bool {
        let mut now = self.now.lock().unwrap();
        now.fault = None;
        std::mem::take(&mut now.since) > 0
    }

    fn fault(&self, bytes: usize) -> Result<(), ExecError> {
        let mut now = self.now.lock().unwrap();
        let resets = now.resets;
        let Some((left, fault)) = &mut now.fault else {
            drop(now);
            assert!(!resets, "a reset that charges");
            return Ok(());
        };
        let (left, fault) = (std::mem::replace(left, left.saturating_sub(1)), *fault);
        let fits = match fault {
            Fault::Budget(most) => self.above.used() + bytes <= most,
            _ => false,
        };
        if left > 0 || fits {
            return Ok(());
        }
        now.since += 1;
        let since = now.since;
        if fault == Fault::Cancel {
            now.interrupt.set(Cause::Request);
        }
        drop(now);
        assert!(since < FOR_EVER, "{fault:?}, and it asks for ever");
        match fault {
            Fault::Refuse(most) if since > most => Ok(()),
            Fault::Refuse(_) | Fault::Budget(_) => Err(ExecError::OutOfMemory { wanted: bytes }),
            Fault::Error if since == 1 => Err(broken()),
            Fault::Error | Fault::Cancel => Ok(()),
        }
    }
}

impl Account for Faults {
    fn charge(&self, bytes: usize) -> Result<(), ExecError> {
        self.fault(bytes)?;
        self.above.charge(bytes)
    }

    fn credit(&self, bytes: usize) {
        self.above.credit(bytes);
    }
}

struct Plan<'a> {
    proof: &'a Proof<'a>,
    pipeline: Pipeline,
    cx: Context,
    faults: Arc<Faults>,
    own: Arc<Capped>,
}

impl<'a> Plan<'a> {
    fn new(proof: &'a Proof<'a>, size: usize) -> Plan<'a> {
        let (mut cx, own) = context(usize::MAX, size);
        let faults = Arc::new(Faults {
            above: Arc::clone(&own),
            now: Mutex::default(),
        });
        cx.account = Arc::<Faults>::clone(&faults);
        Plan {
            proof,
            pipeline: (proof.make)(&cx),
            cx,
            faults,
            own,
        }
    }

    /// The context of the run with these parameters, which another account pays for.
    fn context(&self, run: usize) -> Context {
        let mut cx = self.cx.clone();
        let (own, _) = context(usize::MAX, 1);
        let one = |(kind, value): &(Kind, Value)| {
            let one = vector(*kind, &[*value], &own.account).unwrap();
            Arc::new(one.into_constant().unwrap())
        };
        cx.parameters = Arc::new(list(self.proof.runs[run].iter().map(one).collect()).unwrap());
        cx.interrupt = Arc::default();
        cx
    }

    fn run(&mut self, run: usize, fault: Option<(usize, Fault)>) -> Rows {
        let cx = self.context(run);
        let interrupt = Arc::clone(&cx.interrupt);
        *self.faults.now.lock().unwrap() = Now {
            fault,
            interrupt,
            ..Now::default()
        };
        rows(&mut self.pipeline, &cx)
    }

    fn again(&mut self, run: usize, wanted: &[Rows], after: &str) {
        let got = self.run(run, None);
        let wanted = &wanted[run];
        let same = self.proof.same(&got, wanted);
        assert!(same, "run {run} after {after}: {}", differ(&got, wanted));
        self.reset();
    }

    /// Take so many batches and no more. Whether there were so many.
    fn stop(&mut self, run: usize, batches: usize) -> bool {
        let cx = self.context(run);
        (0..batches).all(|_| matches!(self.pipeline.next(&cx), Ok(Some(_))))
    }

    fn reset(&mut self) {
        self.faults.now.lock().unwrap().resets = true;
        self.pipeline.reset();
        self.faults.now.lock().unwrap().resets = false;
    }
}

/// Gives on the rows whose first column, an int4, is below this parameter of the run: what
/// makes a plan's answer hang on its parameters.
#[derive(Debug)]
pub struct Below(pub usize);

impl Operator for Below {
    fn push(&mut self, cx: &Context, batch: &Batch) -> Result<Given, ExecError> {
        let end = &cx.parameters[self.0];
        let below = batch.rows().filter(|row| {
            let (of, row) = (&batch.columns()[0], usize::from(*row));
            let cell = of.cells::<i32>().unwrap()[row * of.stride()];
            !of.is_null(row) && !end.is_null(0) && cell < end.cells::<i32>().unwrap()[0]
        });
        let below: Vec<u16> = below.collect();
        Ok(Given {
            batch: Some(batch.clone().select(List::of(below, &cx.account)?)?),
            ..Given::default()
        })
    }

    fn reset(&mut self) {}
}
