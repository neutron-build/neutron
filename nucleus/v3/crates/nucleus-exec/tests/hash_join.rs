//! J1 to J4 against a join that is two loops, and what [`Proof`] does not see. Whole statements
//! against 17.11 are in `nucleus-sql` (`tests/exec_plan.rs`).
#![allow(clippy::unwrap_used, clippy::panic)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use nucleus_exec::context::Cause;
use nucleus_exec::functions::function;
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::ops::hash_join::{HashJoin, Hashed, JoinKind, Shape};
use nucleus_exec::pipeline::{Operator, Pipeline};
use nucleus_exec::program::{Builder, Program};
use nucleus_exec::scan::{Source, Storage};
use nucleus_exec::{Batch, Context, ExecError, Form, Kind, Type};
use nucleus_exec_testkit::proof::{Below, Parameters, Proof};
use nucleus_exec_testkit::table::{Checked, Disguised, MemStorage, Run, Table, drain};
use nucleus_exec_testkit::values::{Value, context};

use JoinKind::{Anti, Full, Inner, Left, Right, Semi};

const KINDS: [JoinKind; 6] = [Inner, Left, Right, Full, Semi, Anti];

/// A row's number, which [`Below`] reads, a key of two columns and a number for the condition.
type Row = (i32, Option<i32>, Option<&'static str>, Option<i32>);

const FORMS: [Kind; 4] = [Kind::Int4, Kind::Int4, Kind::Bytes, Kind::Int4];

/// The other conditions of an ON.
#[derive(Debug, Clone, Copy, PartialEq)]
enum On {
    Keys,
    /// `6 / own.v > other.v`: an error for an own row of 0, and NULL for a NULL.
    Divided,
    /// `6 / (own.v - other.v) > 0`: an error for some of a row's pairs.
    Apart,
}

impl On {
    fn of(self, own: &Row, other: &Row) -> Result<bool, ()> {
        let (Some(a), Some(b)) = (own.3, other.3) else {
            // 6 / 0 is asked before the comparison with a NULL.
            let error = self == On::Divided && own.3 == Some(0);
            return if error { Err(()) } else { Ok(self == On::Keys) };
        };
        match self {
            On::Keys => Ok(true),
            On::Divided => 6_i32.checked_div(a).map(|n| n > b).ok_or(()),
            On::Apart => 6_i32.checked_div(a - b).map(|n| n > 0).ok_or(()),
        }
    }

    /// Over the four own columns and the four others.
    fn program(self, account: &Arc<dyn Account>) -> Option<Arc<Program>> {
        let int = Type::of(23);
        let mut program = Builder::new(account);
        let constant = |value| {
            let one = nucleus_exec_testkit::values::vector(Kind::Int4, &[value], account);
            Arc::new(one.unwrap().into_constant().unwrap())
        };
        match self {
            On::Keys => return None,
            On::Divided => {
                program.constant(constant(Value::Int(6)));
                program.column(3);
                program.call(function(154).unwrap(), &[int, int], int);
                program.column(7);
            }
            On::Apart => {
                program.constant(constant(Value::Int(6)));
                program.column(3);
                program.column(7);
                program.call(function(181).unwrap(), &[int, int], int);
                program.call(function(154).unwrap(), &[int, int], int);
                program.constant(constant(Value::Int(0)));
            }
        }
        program.call(function(147).unwrap(), &[int, int], Type::of(16));
        program.filter();
        Some(Arc::new(program.finish().unwrap()))
    }
}

fn hashed(kind: JoinKind, on: On, other_first: bool) -> Arc<Hashed> {
    let account: Arc<dyn Account> = Capped::new(1 << 20, None);
    let shape = |at: [usize; 2]| Shape {
        forms: List::of(FORMS.map(Form::from), &account).unwrap(),
        at: List::of(at, &account).unwrap(),
    };
    Arc::new(Hashed {
        kind,
        types: List::of([23, 25].map(Type::of), &account).unwrap(),
        own: shape([1, 2]),
        other: shape([1, 2]),
        condition: on.program(&account),
        other_first,
    })
}

fn storage(own: &[Row], other: &[Row]) -> MemStorage {
    let int = |value: Option<i32>| value.map_or(Value::Null, Value::Int);
    let row = |row: &Row| {
        let text = row.2.map_or(Value::Null, Value::Text);
        vec![Value::Int(row.0), int(row.1), text, int(row.3)]
    };
    let table = |rows: &[Row]| Table {
        kinds: FORMS.to_vec(),
        rows: rows.iter().map(row).collect(),
        hidden: None,
        broken: false,
    };
    MemStorage {
        tables: [(1, table(own)), (2, table(other))].into(),
    }
}

/// The join of the tables 1 and 2 of `storage`, whose first columns are below the parameters.
fn plan(
    join: &Arc<Hashed>,
    storage: &MemStorage,
    own: &Arc<dyn Account>,
    cx: &Context,
) -> Pipeline {
    let scan = |table| storage.scan(cx, table, &[1, 2, 3, 4]).unwrap();
    let below = |nth| Checked::of(Box::new(Below(nth)));
    let other = Pipeline::new(scan(2), vec![below(1)]);
    let other = Disguised::of(Box::new(other));
    let join = HashJoin::new(Arc::clone(join), other, own).unwrap();
    Pipeline::new(scan(1), vec![below(0), Checked::of(Box::new(join))])
}

fn shown(row: Option<&Row>) -> String {
    let Some(row) = row else {
        return ["NULL"; 4].join("|");
    };
    let int = |value: Option<i32>| value.map_or("NULL".to_owned(), |v| v.to_string());
    format!(
        "{}|{}|{}|{}",
        row.0,
        int(row.1),
        row.2.unwrap_or("NULL"),
        int(row.3)
    )
}

/// J1 to J3 by two loops.
fn loops(kind: JoinKind, on: On, own: &[Row], other: &[Row]) -> Run {
    let mut met = vec![false; other.len()];
    let mut rows = Vec::new();
    for row in own {
        let mut matched = false;
        for (at, partner) in other.iter().enumerate().rev() {
            let same =
                row.1.is_some() && row.1 == partner.1 && row.2.is_some() && row.2 == partner.2;
            if !same || (matched && matches!(kind, Semi | Anti)) {
                continue;
            }
            match on.of(row, partner) {
                Err(()) => return (rows, Some(ExecError::data("22012", "division by zero"))),
                Ok(false) => {}
                Ok(true) => {
                    (matched, met[at]) = (true, true);
                    if !matches!(kind, Semi | Anti) {
                        rows.push(format!("{}|{}", shown(Some(row)), shown(Some(partner))));
                    }
                }
            }
        }
        match kind {
            Semi if matched => rows.push(shown(Some(row))),
            Anti if !matched => rows.push(shown(Some(row))),
            Left | Full if !matched => rows.push(format!("{}|{}", shown(Some(row)), shown(None))),
            _ => {}
        }
    }
    if matches!(kind, Right | Full) {
        let unmet = other.iter().zip(&met).filter(|(_, met)| !**met);
        rows.extend(unmet.map(|(row, _)| format!("{}|{}", shown(None), shown(Some(row)))));
    }
    (rows, None)
}

/// `count` rows, of keys that some share, some are NULL in and some have alone.
fn some(count: i32, seed: u64) -> Vec<Row> {
    let mut state = seed;
    let mut below = |end: u64| {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        i32::try_from((z ^ (z >> 29)) % end).unwrap()
    };
    let one = |n| {
        let (key, text, value) = (below(4), below(5), below(8));
        let text = match text {
            0 => None,
            1 => Some("a longer text"),
            _ => Some("a"),
        };
        (
            n,
            (key > 0).then_some(key),
            text,
            (value > 0).then_some(value - 1),
        )
    };
    (0..count).map(one).collect()
}

/// Every kind with every condition, by the proof of an operator, whose runs have other rows on
/// both sides: so some are filtered out of a batch that is looked up.
#[test]
fn every_kind_is_two_loops() {
    let a = Some("a");
    let own = [
        (0, Some(1), a, Some(3)),
        (1, None, a, Some(1)),
        (2, Some(1), a, Some(7)),
        (3, Some(2), a, None),
        (4, Some(1), a, Some(0)),
    ];
    let other = [
        (0, Some(1), a, Some(5)),
        (1, Some(3), a, Some(1)),
        (2, Some(1), a, Some(0)),
        (3, Some(2), None, Some(1)),
    ];
    let proof = |kind: JoinKind, on: On| {
        let (join, storage) = (hashed(kind, on, on == On::Keys), storage(&own, &other));
        let make = |cx: &Context| plan(&join, &storage, &cx.account, cx);
        let int = |n| (Kind::Int4, Value::Int(n));
        let runs: [Parameters<'_>; 3] = [&[int(9), int(9)], &[int(4), int(2)], &[int(2), int(0)]];
        let got = Proof::of(&make, &runs).run();
        let mut errors = 0;
        for (run, (a, b)) in got.iter().zip([(5, 4), (4, 2), (2, 0)]) {
            assert_eq!(
                *run,
                loops(kind, on, &own[..a], &other[..b]),
                "{kind:?} {on:?}"
            );
            errors += usize::from(run.1.is_some());
        }
        errors
    };
    let errors: usize = std::thread::scope(|scope| {
        let all = KINDS.map(|kind| {
            let all = move || [On::Keys, On::Divided, On::Apart].map(|on| proof(kind, on));
            scope.spawn(all)
        });
        let of = |one: std::thread::ScopedJoinHandle<'_, [usize; 3]>| match one.join() {
            Ok(errors) => errors.iter().sum::<usize>(),
            Err(said) => std::panic::resume_unwind(said),
        };
        all.map(of).iter().sum()
    });
    assert!(errors > 5, "{errors}");
}

fn run(join: &Arc<Hashed>, tables: (&[Row], &[Row]), size: usize) -> Run {
    let (mut cx, _) = context(1 << 30, size);
    let end = |n| nucleus_exec_testkit::values::vector(Kind::Int4, &[Value::Int(n)], &cx.account);
    let end = || Arc::new(end(i32::MAX).unwrap().into_constant().unwrap());
    cx.parameters = Arc::new(List::of([end(), end()], &cx.account).unwrap());
    let mut plan = plan(join, &storage(tables.0, tables.1), &cx.account, &cx);
    drain(&mut plan, &cx)
}

/// More rows than one batch and one step have, and rows of very many partners.
#[test]
fn many_rows_are_two_loops_too() {
    // Partners of key 1: 700, of which the oldest alone is far from the own rows' values; of 2, one.
    let far = |n: i32| (n, Some(1), Some("a"), Some(if n == 0 { 1 } else { 9 }));
    let mut other: Vec<Row> = (0..700).map(far).collect();
    other.push((700, Some(2), Some("a"), Some(1)));
    other.push((701, None, Some("a"), Some(1)));
    let mut own: Vec<Row> = (0..7)
        .map(|n| (n, Some(n % 3), Some("a"), Some(2 + n % 2)))
        .collect();
    // Without a partner by the keys, the condition is not asked: `6 / 0` would raise.
    own.push((7, Some(0), Some("a"), Some(0)));
    let mixed = (some(1500, 5), some(130, 6));
    for kind in KINDS {
        for on in [On::Keys, On::Divided, On::Apart] {
            for size in [1, 100, 1024] {
                let got = run(&hashed(kind, on, false), (&own, &other), size);
                assert_eq!(got, loops(kind, on, &own, &other), "{kind:?} {on:?} {size}");
            }
            let got = run(&hashed(kind, on, true), (&mixed.0, &mixed.1), 1024);
            let wanted = loops(kind, on, &mixed.0, &mixed.1);
            assert_eq!(got, wanted, "{kind:?} {on:?} mixed");
        }
    }
}

/// J3: a semijoin and an antijoin are done with a row at its first partner, whatever error a
/// later pair of its has, and go on with the next row, whose own error counts.
#[test]
fn a_later_pair_has_no_error() {
    let of = |n, v| (n, Some(1), Some("a"), Some(v));
    // Asked the newest first: 3 - 1 is a partner, 3 - 3 would raise.
    let other = [of(0, 3), of(1, 1)];
    let own = [of(0, 3), of(1, 2), of(2, 3), of(3, 1), of(4, 3)];
    for size in [1, 2, 1024] {
        let (rows, error) = run(&hashed(Semi, On::Apart, false), (&own, &other), size);
        assert_eq!((rows.len(), error.is_some()), (3, true), "{size}");
        let (rows, error) = run(&hashed(Anti, On::Apart, false), (&own, &other), size);
        assert_eq!((rows.len(), error.is_some()), (0, true), "{size}");
        let (rows, error) = run(&hashed(Inner, On::Apart, false), (&own, &other), size);
        assert_eq!((rows.len(), error.is_some()), (1, true), "{size}");
    }
}

/// Counts what is asked of a source, which ends with an error of its own when it has one.
#[derive(Debug)]
struct Asked {
    source: Box<dyn Source>,
    count: Arc<AtomicUsize>,
}

impl Source for Asked {
    fn next(&mut self, cx: &Context) -> Result<Option<Batch>, ExecError> {
        self.count.fetch_add(1, Relaxed);
        self.source.next(cx)
    }

    fn reset(&mut self) {
        self.source.reset();
    }
}

/// The rows of a join whose sides may be broken at their end, and how often each was asked.
fn sides(
    (kind, other_first): (JoinKind, bool),
    own: (&[Row], bool),
    other: (&[Row], bool),
) -> (Run, [usize; 2]) {
    let (cx, account) = context(1 << 20, 1);
    let account: Arc<dyn Account> = account;
    let mut storage = storage(own.0, other.0);
    storage.tables.get_mut(&1).unwrap().broken = own.1;
    storage.tables.get_mut(&2).unwrap().broken = other.1;
    let counts = [(); 2].map(|()| Arc::new(AtomicUsize::new(0)));
    let scan = |table: usize| Asked {
        source: storage.scan(&cx, table as u64, &[1, 2, 3, 4]).unwrap(),
        count: Arc::clone(&counts[table - 1]),
    };
    let join = hashed(kind, On::Keys, other_first);
    let join = HashJoin::new(join, Box::new(scan(2)), &account).unwrap();
    let mut plan = Pipeline::new(Box::new(scan(1)), vec![Checked::of(Box::new(join))]);
    let run = drain(&mut plan, &cx);
    (run, counts.map(|count| count.load(Relaxed)))
}

/// J4: which side is read first, and what an empty one spares.
#[test]
fn a_side_without_a_row_spares_the_other() {
    let rows = [(0, Some(1), Some("a"), None), (1, Some(1), Some("a"), None)];
    let null = [(0, None, Some("a"), None)];
    let none: &[Row] = &[];
    for kind in KINDS {
        for first in [false, true] {
            // Of the kinds that the costs decide, by the plan; of the others, always the same.
            let other_first =
                matches!(kind, Right | Full) || (first && matches!(kind, Inner | Semi));
            let kind = (kind, first);
            // An own side without a row: the other is not read, or it was first.
            let ((_, error), asked) = sides(kind, (none, false), (&rows, false));
            assert_eq!(error, None);
            assert_eq!(asked, [1, if other_first { 3 } else { 0 }], "{kind:?}");
            // Another side without a row, or for some without one that has its keys.
            let others: [(&[Row], bool); 2] =
                [(none, true), (&null, !matches!(kind.0, Right | Full))];
            for (other, no_use) in others {
                let ((given, _), asked) = sides(kind, (&rows, false), (other, false));
                let goes_on = matches!(kind.0, Left | Full | Anti) || !no_use;
                let own = match (goes_on, other_first) {
                    (true, _) => 3,
                    (false, true) => 0,
                    (false, false) => 1,
                };
                assert_eq!(asked, [own, other.len() + 1], "{kind:?}");
                let kept = matches!(kind.0, Left | Full | Anti);
                let kept = if kept { 2 } else { 0 };
                let met = usize::from(!other.is_empty() && matches!(kind.0, Right | Full));
                assert_eq!(given.len(), kept + met, "{kind:?}");
            }
            // The first row of the first side comes before an error of the second.
            let (_, asked) = sides(kind, (&rows, true), (&rows, true));
            assert_eq!(asked, if other_first { [0, 3] } else { [1, 3] }, "{kind:?}");
            let ((given, error), _) = sides(kind, (&rows, true), (&rows, false));
            assert!(error.is_some() && given.len() == [4, 4, 4, 4, 2, 0][kind.0 as usize]);
        }
    }
}

/// What a join of rows of one key keeps, however long it runs, is the other side: the pairs that
/// it gave are gone.
#[test]
fn the_pairs_are_not_kept() {
    let of = |n| (n, Some(1), Some("a"), Some(n));
    let peak = |count: i32| {
        let own: Vec<Row> = (1..=count).map(of).collect();
        let other: Vec<Row> = (0..50).map(of).collect();
        let (cx, all) = context(1 << 30, 64);
        let mine = Capped::new(1 << 30, Some(Arc::clone(&cx.account)));
        let account: Arc<dyn Account> = Arc::<Capped>::clone(&mine);
        let storage = storage(&own, &other);
        let scan = |table| storage.scan(&cx, table, &[1, 2, 3, 4]).unwrap();
        let join = HashJoin::new(hashed(Full, On::Keys, false), scan(2), &account).unwrap();
        let mut plan = Pipeline::new(scan(1), vec![Box::new(join)]);
        let mut rows = 0;
        while let Some(batch) = plan.next(&cx).unwrap() {
            rows += batch.count();
        }
        assert_eq!(rows, own.len() * 50);
        (mine.peak(), all.peak())
    };
    assert_eq!(peak(64), peak(6400));
}

/// The other side is the operator's own to pay for. When it has the memory for that and for
/// little more, the join gives all its rows, a few at a time; when it has not, it is 53200.
#[test]
fn it_goes_on_with_little_memory() {
    let of = |n| (n, Some(n % 5), Some("a"), Some(1));
    let own: Vec<Row> = (0..300).map(of).collect();
    let other: Vec<Row> = (0..200).map(of).collect();
    for kind in KINDS {
        let run = |mine: usize, all: usize| {
            let (cx, _) = context(all, 1024);
            let mine = Capped::new(mine, Some(Arc::clone(&cx.account)));
            let account: Arc<dyn Account> = Arc::<Capped>::clone(&mine);
            let storage = storage(&own, &other);
            let scan = |table| storage.scan(&cx, table, &[1, 2, 3, 4]).unwrap();
            let join = hashed(kind, On::Divided, true);
            let got = match HashJoin::new(join, scan(2), &account) {
                Ok(join) => drain(&mut Pipeline::new(scan(1), vec![Box::new(join)]), &cx),
                Err(refused) => (Vec::new(), Some(refused)),
            };
            (got, mine.peak())
        };
        let wanted = loops(kind, On::Divided, &own, &other);
        let (got, most) = run(1 << 30, 1 << 30);
        assert_eq!(got, wanted, "{kind:?}");
        // Its lists for a batch are a part of what it had: with fewer rows at once it needs less.
        let least = (0..most)
            .step_by(256)
            .find(|mine| run(*mine, 1 << 30).0 == wanted);
        let least = least.unwrap();
        assert!(least * 10 < most * 9, "{kind:?}: {least} of {most}");
        for mine in [least / 4, least / 2] {
            let ((_, error), peak) = run(mine, 1 << 30);
            assert!(
                matches!(error, Some(ExecError::OutOfMemory { .. })),
                "{kind:?}"
            );
            assert!(peak <= mine);
        }
        assert_eq!(run(1 << 30, most + (24 << 10)).0, wanted, "{kind:?}");
    }
}

/// A cancel ends the join itself, not the pipeline around it, in the middle of one own row whose
/// partners the condition refuses, and among the rows that all had one.
#[test]
fn a_cancel_is_seen_in_a_long_step() {
    let of = |n| (n, Some(1), Some("a"), Some(1));
    let other: Vec<Row> = (0..40_000).map(of).collect();
    let long = [(1, Some(1), Some("a"), Some(6))];
    for (kind, on) in [
        (Semi, On::Divided),
        (Anti, On::Divided),
        (Right, On::Keys),
        (Full, On::Keys),
    ] {
        let (cx, account) = context(1 << 30, 1024);
        let account: Arc<dyn Account> = account;
        let storage = storage(&long, &other);
        let scan = |table| storage.scan(&cx, table, &[1, 2, 3, 4]).unwrap();
        let mut join = Arc::into_inner(hashed(kind, on, true)).unwrap();
        if on != On::Keys {
            // Never true, and no call of a function, which would look at the cancel as well.
            let no =
                nucleus_exec_testkit::values::vector(Kind::Bool, &[Value::Bool(false)], &account);
            let mut never = Builder::new(&account);
            never.constant(Arc::new(no.unwrap().into_constant().unwrap()));
            never.filter();
            join.condition = Some(Arc::new(never.finish().unwrap()));
        }
        let mut join = HashJoin::new(Arc::new(join), scan(2), &account).unwrap();
        // The other side is read before the cancel comes.
        join.start(&cx).unwrap();
        let own = scan(1).next(&cx).unwrap().unwrap();
        let ended = if on == On::Keys {
            let mut given = join.push(&cx, &own).unwrap();
            while given.more {
                given = join.more(&cx).unwrap();
            }
            cx.interrupt.set(Cause::Request);
            join.finish(&cx)
        } else {
            join.push(&cx, &own.part(0, 0)).unwrap();
            cx.interrupt.set(Cause::Request);
            join.push(&cx, &own)
        };
        let ended = ended.err();
        assert_eq!(ended, Some(ExecError::Canceled(Cause::Request)), "{kind:?}");
    }
}

/// One own row with very many partners: there is nothing smaller to be given again, so the join
/// itself gives fewer pairs at once when there is no memory for a batch of them.
#[test]
fn a_row_of_many_partners_needs_no_whole_batch() {
    let of = |n| (n, Some(1), Some("a"), Some(1));
    let other: Vec<Row> = (0..1000).map(of).collect();
    let own = [of(0)];
    for kind in [Inner, Left, Right, Full] {
        for on in [On::Keys, On::Divided] {
            let run = |all: usize| {
                let (cx, _) = context(all, 1024);
                let mine = Capped::new(1 << 30, Some(Arc::clone(&cx.account)));
                let account: Arc<dyn Account> = Arc::<Capped>::clone(&mine);
                let storage = storage(&own, &other);
                let scan = |table| storage.scan(&cx, table, &[1, 2, 3, 4]).unwrap();
                let join = HashJoin::new(hashed(kind, on, true), scan(2), &account).unwrap();
                let got = drain(&mut Pipeline::new(scan(1), vec![Box::new(join)]), &cx);
                (got, mine.peak())
            };
            let wanted = loops(kind, on, &own, &other);
            let (got, most) = run(1 << 30);
            assert_eq!(got, wanted, "{kind:?}");
            // A whole step is 1,000 pairs of eight columns, 80 bytes each.
            assert_eq!(run(most + (40 << 10)).0, wanted, "{kind:?} {on:?}");
        }
    }
}

#[test]
fn a_plan_without_keys_is_broken() {
    let (cx, account) = context(1 << 20, 1);
    let account: Arc<dyn Account> = account;
    let storage = storage(&[], &[]);
    let list = |at: &[usize]| List::of(at.iter().copied(), &account).unwrap();
    let broken = [
        (vec![], vec![], vec![]),
        (vec![23], vec![1], vec![]),
        (vec![23], vec![], vec![1]),
    ];
    for (types, own, other) in broken {
        let shape = |at: &[usize]| Shape {
            forms: List::of(FORMS.map(Form::from), &account).unwrap(),
            at: list(at),
        };
        let join = Arc::new(Hashed {
            kind: Inner,
            types: List::of(types.iter().map(|oid| Type::of(*oid)), &account).unwrap(),
            own: shape(&own),
            other: shape(&other),
            condition: None,
            other_first: false,
        });
        let scan = storage.scan(&cx, 1, &[1, 2, 3, 4]).unwrap();
        let refused = HashJoin::new(join, scan, &account).err();
        assert!(
            matches!(refused, Some(ExecError::Internal(_))),
            "{refused:?}"
        );
    }
}
