//! E1–E4, F1–F3 and P1–P2 on programs made by hand. The answers of PG 17.11 to whole
//! statements are `nucleus-sql`'s test `exec_oracle`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::cell::RefCell;
use std::sync::Arc;

use nucleus_exec::context::Cause;
use nucleus_exec::eval::{Evaluator, Outcome};
use nucleus_exec::functions::{Call, Function, Stop, Volatility, function};
use nucleus_exec::program::{Builder, Keep, Program, Test};
use nucleus_exec::vector::Span;
use nucleus_exec::{ExecError, Form, Kind, Type, Vector};
use nucleus_exec_testkit::values::{
    Value, Value::Bool, Value::Int, Value::Null, batch, context, list, text, vector,
};

const PLUS: u32 = 177;
const DIVIDE: u32 = 154;
const EQUAL: u32 = 65;

const BOOL: Type = Type::of(16);
const INT4: Type = Type::of(23);
const TEXT: Type = Type::of(25);

/// A call with int4 arguments.
fn call(program: &mut Builder, oid: u32, result: Type) {
    let function = function(oid).unwrap();
    program.call(function, &vec![INT4; function.args], result);
}

/// A builder whose lists an account of its own pays for.
fn builder() -> Builder {
    Builder::new(&context(1 << 20, 1).0.account)
}

fn int(value: i32) -> Arc<Vector> {
    let (cx, _) = context(1 << 10, 1);
    Arc::new(
        vector(Kind::Int4, &[Int(value)], &cx.account)
            .unwrap()
            .into_constant()
            .unwrap(),
    )
}

fn build(f: impl FnOnce(&mut Builder)) -> Program {
    let mut program = builder();
    f(&mut program);
    program.output();
    program.finish().unwrap()
}

/// Run over columns of ints, the rows of `rows` selected.
fn run(program: &Program, columns: &[&[Value]], rows: &[u16]) -> Outcome {
    let (mut cx, account) = context(1 << 20, 1024);
    cx.parameters = Arc::new(list(vec![int(100)]).unwrap());
    let kind = |values: &[Value]| {
        if values.iter().any(|v| matches!(v, Bool(_))) {
            Kind::Bool
        } else {
            Kind::Int4
        }
    };
    let vectors = columns
        .iter()
        .map(|c| Arc::new(vector(kind(c), c, &cx.account).unwrap()))
        .collect();
    let batch = batch(vectors, Some(rows)).unwrap();
    let done = Evaluator::new().run(program, &batch, &cx).unwrap();
    drop(batch);
    assert!(account.used() > 0 || done.rows.is_empty());
    done
}

fn values(done: &Outcome) -> Vec<String> {
    done.rows
        .iter()
        .map(|row| text(&done.columns[0], usize::from(*row)))
        .collect()
}

fn fault(done: &Outcome) -> Option<(usize, String)> {
    done.fault
        .as_ref()
        .map(|f| (f.row, f.error.parts().sqlstate.into_owned()))
}

/// column 0 / column 1.
fn ratio(program: &mut Builder) {
    program.column(0);
    program.column(1);
    call(program, DIVIDE, INT4);
}

#[test]
fn only_a_selected_row_raises_and_the_first_of_them_does() {
    let program = build(ratio);
    let (a, b) = (
        [Int(8), Int(8), Int(8), Null, Int(8)],
        [Int(2), Int(0), Int(4), Int(0), Int(0)],
    );
    let done = run(&program, &[&a, &b], &[0, 2, 3]);
    assert_eq!(
        (values(&done), fault(&done)),
        (vec!["4".into(), "2".into(), "NULL".into()], None)
    );
    let done = run(&program, &[&a, &b], &[0, 2, 3, 4]);
    assert_eq!(
        (done.rows.to_vec(), fault(&done)),
        (vec![0, 2, 3], Some((4, "22012".into())))
    );
    let done = run(&program, &[&a, &b], &[0, 1, 2, 3, 4]);
    assert_eq!(
        (done.rows.to_vec(), fault(&done)),
        (vec![0], Some((1, "22012".into())))
    );
    // One row far behind: the pass over the rows by number.
    let done = run(&program, &[&a, &b], &[4]);
    assert_eq!(
        (done.rows.to_vec(), fault(&done)),
        (vec![], Some((4, "22012".into())))
    );
}

#[test]
fn the_fault_is_the_first_rows_and_of_a_row_the_first_steps() {
    // (a / b) + (c + c), the sum over the range at an earlier row than the division.
    let program = build(|p| {
        ratio(p);
        p.column(2);
        p.column(2);
        call(p, PLUS, INT4);
        call(p, PLUS, INT4);
    });
    let one = [Int(1), Int(1), Int(1)];
    let done = run(
        &program,
        &[
            &one,
            &[Int(1), Int(1), Int(0)],
            &[Int(1), Int(i32::MAX), Int(1)],
        ],
        &[0, 1, 2],
    );
    assert_eq!(
        (values(&done), fault(&done)),
        (vec!["3".into()], Some((1, "22003".into())))
    );
    // Both in one row: the division comes first.
    let done = run(
        &program,
        &[
            &one,
            &[Int(1), Int(0), Int(1)],
            &[Int(1), Int(i32::MAX), Int(1)],
        ],
        &[0, 1, 2],
    );
    assert_eq!(
        (values(&done), fault(&done)),
        (vec!["3".into()], Some((1, "22012".into())))
    );
}

#[test]
fn and_or_stop_at_what_decides_and_go_on_after_a_null() {
    // c AND (a / b = 1), then the same with OR.
    let construct = |and: bool| {
        build(|p| {
            p.blank(Kind::Bool, Some(and));
            let result = p.last();
            p.open();
            p.column(2);
            p.fold(and);
            p.refine(result, if and { Keep::NotFalse } else { Keep::NotTrue });
            ratio(p);
            p.constant(int(1));
            call(p, EQUAL, BOOL);
            p.fold(and);
            p.close();
        })
    };
    let ones = [Int(1), Int(1), Int(1), Int(1)];
    let c = [Bool(false), Bool(true), Null, Null];
    let done = run(
        &construct(true),
        &[&ones, &[Int(0), Int(1), Int(1), Int(2)], &c],
        &[0, 1, 2, 3],
    );
    assert_eq!(
        (values(&done).join(" "), fault(&done)),
        ("f t NULL f".into(), None)
    );
    let done = run(
        &construct(false),
        &[&ones, &[Int(2), Int(0), Int(1), Int(2)], &c],
        &[0, 1, 2, 3],
    );
    assert_eq!(
        (values(&done).join(" "), fault(&done)),
        ("f t t NULL".into(), None)
    );
    let done = run(
        &construct(true),
        &[&ones, &[Int(0), Int(1), Int(0), Int(2)], &c],
        &[0, 1, 2, 3],
    );
    assert_eq!(
        (values(&done).join(" "), fault(&done)),
        ("f t".into(), Some((2, "22012".into())))
    );
}

/// CASE WHEN `when` THEN `then` ELSE -1 END, of int4, its result left as the last value.
fn case(p: &mut Builder, when: usize, then: impl FnOnce(&mut Builder)) {
    p.blank(Kind::Int4, None);
    let result = p.last();
    p.open();
    p.column(when);
    let condition = p.last();
    p.open();
    p.refine(condition, Keep::True);
    then(p);
    p.copy_to(result);
    p.close();
    p.refine(condition, Keep::NotTrue);
    p.forget();
    p.constant(int(-1));
    p.copy_to(result);
    p.close();
}

/// A part inside a part has the rows that the outer one left, not the batch's.
#[test]
fn a_part_inside_a_part_begins_with_the_rows_the_outer_one_left() {
    // CASE WHEN c THEN CASE WHEN d THEN a / b ELSE -1 END ELSE -1 END: rows 1 and 4 would
    // divide by zero, but c takes them out before d is asked.
    let program = build(|p| case(p, 2, |p| case(p, 3, ratio)));
    let a = [Int(8), Int(8), Int(6), Int(6), Int(1)];
    let b = [Int(2), Int(0), Int(0), Int(3), Int(0)];
    let c = [Bool(true), Bool(false), Bool(true), Bool(true), Null];
    let d = [Bool(true), Bool(true), Bool(false), Bool(true), Bool(true)];
    let rows = [0, 1, 2, 3, 4];
    let done = run(&program, &[&a, &b, &c, &d], &rows);
    assert_eq!(
        (values(&done).join(" "), fault(&done)),
        ("4 -1 -1 2 -1".into(), None)
    );
    // c OR (d AND a / b = 4): the division only where c is not true and d is not false.
    let program = build(|p| {
        p.blank(Kind::Bool, Some(false));
        let or = p.last();
        p.open();
        p.column(2);
        p.fold(false);
        p.refine(or, Keep::NotTrue);
        p.blank(Kind::Bool, Some(true));
        let and = p.last();
        p.open();
        p.column(3);
        p.fold(true);
        p.refine(and, Keep::NotFalse);
        ratio(p);
        p.constant(int(4));
        call(p, EQUAL, BOOL);
        p.fold(true);
        p.close();
        p.fold(false);
        p.close();
    });
    let c = [Bool(false), Bool(true), Null, Bool(false), Bool(true)];
    let done = run(&program, &[&a, &b, &c, &d], &rows);
    assert_eq!(
        (values(&done).join(" "), fault(&done)),
        ("t t NULL f t".into(), None)
    );
    // The same with a row that reaches the division: its error, and the rows before it.
    let c = [Bool(false), Bool(true), Null, Bool(false), Bool(false)];
    let done = run(&program, &[&a, &b, &c, &d], &rows);
    assert_eq!(
        (values(&done).join(" "), fault(&done)),
        ("t t NULL f".into(), Some((4, "22012".into())))
    );
}

/// What stands behind a part runs for every row, though no row was left in the part.
#[test]
fn a_part_that_every_row_left_ends_where_it_ends() {
    let ones = [Int(1), Int(2), Int(3)];
    let zeros = [Int(0); 3];
    for when in [
        [Bool(false); 3],
        [Null, Bool(false), Null],
        [Bool(true); 3],
        [Bool(true), Null, Bool(false)],
    ] {
        // CASE WHEN c THEN a ELSE -1 END + a, and once more with the part alone.
        let program = build(|p| {
            case(p, 2, |p| p.column(0));
            p.column(0);
            call(p, PLUS, INT4);
        });
        let wanted = |row: usize| {
            let a = i32::try_from(row).unwrap() + 1;
            (if when[row] == Bool(true) {
                2 * a
            } else {
                a - 1
            })
            .to_string()
        };
        let done = run(&program, &[&ones, &zeros, &when], &[0, 1, 2]);
        assert_eq!(values(&done), [wanted(0), wanted(1), wanted(2)], "{when:?}");
        // An error behind the part is every row's own again.
        let program = build(|p| {
            case(p, 2, |p| p.column(0));
            p.forget();
            ratio(p);
        });
        let done = run(&program, &[&ones, &zeros, &when], &[1, 2]);
        assert_eq!(fault(&done), Some((1, "22012".into())), "{when:?}");
    }
}

#[test]
fn a_refinement_keeps_what_it_says_with_and_without_nulls() {
    let (cx, _) = context(1 << 10, 1);
    let yes = vector(Kind::Bool, &[Bool(true)], &cx.account).unwrap();
    let yes = Arc::new(yes.into_constant().unwrap());
    for (keep, nullable, not_null) in [
        (Keep::True, "t f f", "t f"),
        (Keep::NotTrue, "f t t", "f t"),
        (Keep::NotFalse, "t f t", "t f"),
        (Keep::Null, "f f t", "f f"),
    ] {
        let program = build(|p| {
            p.column(0);
            p.blank(Kind::Bool, Some(false));
            let result = p.last();
            p.open();
            p.refine(0, keep);
            p.constant(Arc::clone(&yes));
            p.copy_to(result);
            p.close();
        });
        let values = |c: &[Value], rows: &[u16]| values(&run(&program, &[c], rows)).join(" ");
        assert_eq!(
            values(&[Bool(true), Bool(false), Null], &[0, 1, 2]),
            nullable,
            "{keep:?}"
        );
        assert_eq!(
            values(&[Bool(true), Bool(false)], &[0, 1]),
            not_null,
            "{keep:?}"
        );
    }
}

#[test]
fn a_filter_ends_the_row_for_what_follows() {
    let mut p = builder();
    p.column(2);
    p.filter();
    ratio(&mut p);
    p.output();
    let program = p.finish().unwrap();
    let c = [Bool(true), Null, Bool(false), Bool(true)];
    let done = run(
        &program,
        &[&[Int(1); 4], &[Int(1), Int(0), Int(0), Int(1)], &c],
        &[0, 1, 2, 3],
    );
    assert_eq!(
        (done.rows.to_vec(), values(&done), fault(&done)),
        (vec![0, 3], vec!["1".into(), "1".into()], None)
    );
    // No row left: still a column, and nothing evaluated.
    let done = run(
        &program,
        &[&[Int(1); 2], &[Int(0); 2], &[Bool(false), Null]],
        &[0, 1],
    );
    assert_eq!(
        (done.rows.len(), done.columns.len(), fault(&done)),
        (0, 1, None)
    );
}

#[test]
fn tests_and_null_constructs() {
    let c = [Bool(true), Bool(false), Null];
    for (test, wanted) in [
        (Test::Null, "f f t"),
        (Test::NotNull, "t t f"),
        (Test::True, "t f f"),
        (Test::NotTrue, "f t t"),
        (Test::False, "f t f"),
        (Test::NotFalse, "t f t"),
    ] {
        let program = build(|p| {
            p.column(0);
            p.is(test);
        });
        assert_eq!(
            values(&run(&program, &[&c], &[0, 1, 2])).join(" "),
            wanted,
            "{test:?}"
        );
    }
    let program = build(|p| {
        p.column(0);
        p.not();
    });
    assert_eq!(
        values(&run(&program, &[&c], &[0, 1, 2])).join(" "),
        "f t NULL"
    );
    let both = |last: fn(&mut Builder)| {
        build(|p| {
            p.column(0);
            p.column(1);
            p.again(0);
            p.again(1);
            call(p, EQUAL, BOOL);
            last(p);
        })
    };
    let (a, b) = (
        [Int(1), Int(1), Int(1), Null, Null],
        [Int(1), Int(2), Null, Int(1), Null],
    );
    let done = run(&both(Builder::distinct), &[&a, &b], &[0, 1, 2, 3, 4]);
    assert_eq!(values(&done).join(" "), "f t t t f");
    let done = run(&both(Builder::null_where), &[&a, &b], &[0, 1, 2, 3, 4]);
    assert_eq!(values(&done).join(" "), "NULL 1 1 NULL NULL");
}

thread_local!(static SEEN: RefCell<Vec<i32>> = const { RefCell::new(Vec::new()) });

fn seen(call: &mut Call<'_>) -> Result<(), Stop> {
    let step = call.args[0].stride();
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        let value = call.args[0].cells::<i32>()?[row * step];
        SEEN.with_borrow_mut(|seen| seen.push(value));
        call.out.cells_mut::<i32>()?[row] = value;
    }
    Ok(())
}

static VOLATILE: Function = Function::strict(0, "seen", 1, seen).with(Volatility::Volatile);

fn or_seven(call: &mut Call<'_>) -> Result<(), Stop> {
    for row in call.rows.iter().map(|row| usize::from(*row)) {
        call.out.copy(row, &call.args[0], row)?;
        if call.args[0].is_null(row) {
            call.out.set_null(row, false)?;
            call.out.cells_mut::<i32>()?[row] = 7;
        }
    }
    Ok(())
}

static OR_SEVEN: Function = Function::nullable(0, "or_seven", 1, or_seven);

#[test]
fn a_volatile_function_runs_once_for_each_row_and_not_for_a_null() {
    let program = build(|p| {
        p.column(0);
        p.call(&VOLATILE, &[INT4], INT4);
    });
    assert!(program.is_volatile() && !build(ratio).is_volatile());
    // `now()` is one time for the whole statement: its rows need not come one by one.
    static STABLE: Function = Function::strict(0, "seen", 1, seen).with(Volatility::Stable);
    let stable = build(|p| {
        p.column(0);
        p.call(&STABLE, &[INT4], INT4);
    });
    assert!(!stable.is_volatile());
    let done = run(
        &program,
        &[&[Int(5), Int(6), Null, Int(8), Int(9)]],
        &[0, 2, 3, 4],
    );
    assert_eq!(values(&done).join(" "), "5 NULL 8 9");
    assert_eq!(SEEN.take(), [5, 8, 9]);
    // One that is not strict is given the NULLs too, and says itself what comes of them.
    let program = build(|p| {
        p.column(0);
        p.call(&OR_SEVEN, &[INT4], INT4);
    });
    let done = run(&program, &[&[Int(5), Null, Int(6), Null]], &[0, 1, 2]);
    assert_eq!(values(&done).join(" "), "5 7 6");
}

#[test]
fn a_parameter_and_a_constant_stand_for_every_row() {
    let program = build(|p| {
        p.parameter(0);
        p.column(0);
        call(p, PLUS, INT4);
        p.constant(int(1));
        call(p, PLUS, INT4);
    });
    assert_eq!(
        values(&run(&program, &[&[Int(1), Null, Int(3)]], &[0, 1, 2])).join(" "),
        "102 NULL 104"
    );
    // One that is a column of its own length is refused, not read beyond its end.
    let (mut cx, _) = context(1 << 10, 1024);
    let two = vector(Kind::Int4, &[Int(1), Int(2)], &cx.account).unwrap();
    cx.parameters = Arc::new(list(vec![Arc::new(two)]).unwrap());
    let input = Arc::new(vector(Kind::Int4, &[Int(1); 3], &cx.account).unwrap());
    let batch = batch(vec![input], None).unwrap();
    let refused = Evaluator::new().run(&program, &batch, &cx).unwrap_err();
    assert_eq!(refused.parts().sqlstate, "XX000");
}

#[test]
fn buffers_are_used_again_and_none_that_is_still_held() {
    let program = build(ratio);
    let (cx, account) = context(1 << 20, 1024);
    let mut evaluator = Evaluator::new();
    let input = |b: i32| {
        let columns =
            [Int(100), Int(b)].map(|v| Arc::new(vector(Kind::Int4, &[v], &cx.account).unwrap()));
        batch(columns.to_vec(), None).unwrap()
    };
    let first = evaluator.run(&program, &input(5), &cx).unwrap();
    let second = evaluator.run(&program, &input(10), &cx).unwrap();
    assert_eq!(
        (values(&first), values(&second)),
        (vec!["20".into()], vec!["10".into()])
    );
    drop((first, second));
    let used = account.used();
    for b in 1..100 {
        evaluator.run(&program, &input(b), &cx).unwrap();
        assert!(account.used() <= used, "{b}");
    }
    drop(evaluator);
    assert_eq!(account.used(), 0);
    // A column of the input that is an output is not the evaluator's to keep or to write.
    // Nor one that was read again: it is still the input's.
    let again: fn(&mut Builder) = |p| {
        p.column(0);
        p.again(0);
    };
    for program in [build(|p| p.column(0)), build(again)] {
        let mut evaluator = Evaluator::new();
        let input = input(5);
        let column = Arc::downgrade(&input.columns()[0]);
        let done = evaluator.run(&program, &input, &cx).unwrap();
        assert_eq!(values(&done), ["100"]);
        drop(done);
        drop(input);
        assert!(column.upgrade().is_none());
    }
}

#[test]
fn memory_is_refused_for_the_batch_and_not_for_a_row() {
    let program = build(ratio);
    let (cx, _) = context(1 << 20, 1024);
    let column = Arc::new(vector(Kind::Int4, &vec![Int(1); 1000], &cx.account).unwrap());
    let ones = batch(vec![Arc::clone(&column), column], None).unwrap();
    let (small, account) = context(5999, 1024);
    let refused = Evaluator::new().run(&program, &ones, &small).unwrap_err();
    assert_eq!(
        (refused, account.used()),
        // The cells and the vector's struct.
        (ExecError::OutOfMemory { wanted: 4128 }, 0)
    );
    // What the evaluator keeps for the next batch, here a long text, does not stand in the way
    // of one that has more rows.
    let program = build(|p| {
        p.column(0);
        p.call(function(47).unwrap(), &[TEXT], TEXT);
    });
    let mut long = Vector::new(Kind::Bytes, 1, &cx.account).unwrap();
    long.set_bytes(0, &[b'x'; 50_000]).unwrap();
    let short = vector(Kind::Bytes, &vec![Value::Text("a"); 1000], &cx.account).unwrap();
    let (small, account) = context(52_000, 1024);
    let mut evaluator = Evaluator::new();
    for texts in [long, short] {
        let batch = batch(vec![Arc::new(texts)], None).unwrap();
        evaluator.run(&program, &batch, &small).unwrap();
    }
    assert!(account.peak() > 50_000);
    // Another program with other registers starts afresh, and gives back what it had.
    let other = build(|p| {
        p.column(0);
        p.column(0);
        p.column(0);
    });
    let one = vector(Kind::Int4, &[Int(1)], &cx.account).unwrap();
    let batch = batch(vec![Arc::new(one)], None).unwrap();
    evaluator.run(&other, &batch, &small).unwrap();
    assert!(account.used() < 500, "{}", account.used());
}

#[test]
fn a_program_that_is_not_well_formed_is_not_made() {
    let broken: [fn(&mut Builder); 20] = [
        // Read after the part whose rows alone it has a value for.
        |p| {
            p.column(0);
            p.open();
            p.refine(0, Keep::True);
            p.column(1);
            p.close();
            p.output();
        },
        |p| {
            p.column(0);
            p.open();
            p.column(1);
            p.close();
            p.open();
            p.refine(1, Keep::True);
            p.close();
        },
        // One for every row, replaced for the rows of a part.
        |p| {
            p.column(0);
            p.open();
            p.refine(0, Keep::True);
            p.not();
            p.close();
        },
        |p| {
            p.column(0);
            p.open();
            p.forget();
            p.close();
        },
        // Written into, though it is a column, or is held by another register, or was given.
        |p| {
            p.column(0);
            p.column(0);
            p.fold(true);
        },
        |p| {
            p.blank(Kind::Bool, None);
            p.again(0);
            p.column(0);
            p.copy_to(0);
        },
        |p| {
            p.blank(Kind::Bool, None);
            p.output();
            p.column(0);
            p.copy_to(0);
        },
        // An output taken off, or of a part.
        |p| {
            p.column(0);
            p.output();
            p.forget();
            p.column(1);
            p.output();
        },
        |p| {
            p.column(0);
            p.output();
            p.not();
        },
        |p| {
            p.open();
            p.column(0);
            p.output();
            p.close();
        },
        // A call with fewer or more arguments than its function has, or of no type.
        |p| {
            p.column(0);
            p.call(function(PLUS).unwrap(), &[INT4], INT4);
        },
        |p| {
            p.column(0);
            p.column(0);
            p.call(function(47).unwrap(), &[INT4; 2], TEXT);
        },
        |p| {
            p.column(0);
            p.column(0);
            p.call(function(PLUS).unwrap(), &[INT4; 2], Type::of(26));
        },
        |p| {
            p.column(0);
            call(p, PLUS, INT4);
        },
        |p| p.not(),
        |p| p.again(0),
        |p| p.open(),
        |p| {
            p.column(0);
            p.refine(0, Keep::True);
        },
        |p| {
            p.column(0);
            p.fold(true);
        },
        |p| {
            p.open();
            p.column(0);
            p.filter();
            p.close();
        },
    ];
    for (n, make) in broken.iter().enumerate() {
        let mut program = builder();
        make(&mut program);
        assert!(program.finish().is_err(), "{n}");
    }
}

/// The rows and the list of columns of an outcome are its holder's, and charged as long.
#[test]
fn what_a_program_gives_is_charged_until_it_is_dropped() {
    let mut program = builder();
    program.column(0);
    program.column(0);
    program.output();
    let program = program.finish().unwrap();
    let (cx, account) = context(1 << 20, 1024);
    let column = Arc::new(vector(Kind::Int4, &[Int(1); 1000], &cx.account).unwrap());
    let ones = batch(vec![column], None).unwrap();
    let mut evaluator = Evaluator::new();
    evaluator.run(&program, &ones, &cx).unwrap();
    let before = account.used();
    let mut held = Vec::new();
    for n in 1..10 {
        held.push(evaluator.run(&program, &ones, &cx).unwrap());
        assert_eq!(account.used(), before + n * (2 * 1000 + 8));
    }
    drop(held);
    assert_eq!(account.used(), before);
    // Refused at any of its charges: nothing is kept that is not charged, and with one byte
    // more than the most it ever had it runs.
    let mut most = None;
    for cap in (0..20_000).rev().step_by(64) {
        let (small, account) = context(cap, 1024);
        let mut evaluator = Evaluator::new();
        let done = evaluator.run(&program, &ones, &small);
        match &done {
            Ok(done) => assert_eq!((done.rows.len(), most), (1000, None), "{cap}"),
            Err(error) => {
                assert_eq!(error.parts().sqlstate, "53200", "{cap}");
                most = most.or(Some(cap));
                // Nor kept, for the rows come again in halves.
                assert_eq!(account.used(), 0, "{cap}");
            }
        }
        drop((done, evaluator));
        assert_eq!(account.used(), 0, "{cap}");
    }
    assert!(most.is_some_and(|cap| cap < 10_000), "{most:?}");
    // The text of an error is not kept either when a step behind it is refused: row 1 is no
    // bool, and for row 0 there is no room for a text as long.
    let mut program = builder();
    program.column(0);
    program.call(function(1242).unwrap(), &[TEXT], BOOL);
    program.output();
    program.column(1);
    program.call(function(47).unwrap(), &[TEXT], TEXT);
    program.output();
    let program = program.finish().unwrap();
    let mut texts = [b"t", b"x"].map(|word| {
        let mut texts = Vector::new(Kind::Bytes, 2, &cx.account).unwrap();
        texts.set_bytes(0, word).unwrap();
        texts
    });
    for texts in &mut texts {
        let row = usize::from(texts.get_bytes(0).unwrap() == b"t");
        texts.set_bytes(row, &[b'9'; 50_000]).unwrap();
    }
    let input = batch(texts.map(Arc::new).to_vec(), None).unwrap();
    for (cap, fits) in [(60_000, false), (110_000, true)] {
        let (small, account) = context(cap, 1024);
        let mut evaluator = Evaluator::new();
        let done = evaluator.run(&program, &input, &small);
        assert!(account.peak() > 50_000);
        assert_eq!((done.is_ok(), account.used() == 0), (fits, !fits));
        assert!(done.is_err() || fault(&done.unwrap()).is_some_and(|(row, _)| row == 1));
    }
}

/// Without a row left an output is still of its own form: whoever asks for its cells first
/// is not answered XX000 in the place of the statement's own error.
#[test]
fn an_output_without_a_row_is_of_its_own_form() {
    let mut p = builder();
    ratio(&mut p);
    p.output();
    p.column(2);
    p.output();
    p.constant(int(1));
    p.output();
    p.parameter(0);
    p.output();
    p.blank(Form::Array(Kind::Int8), None);
    p.output();
    p.column(0);
    p.is(Test::Null);
    p.output();
    p.again(1);
    p.output();
    p.column(0);
    p.column(1);
    p.column(2);
    p.null_where();
    p.output();
    let program = p.finish().unwrap();
    let columns: [&[Value]; 3] = [&[Int(1); 2], &[Int(0); 2], &[Bool(true), Null]];
    for rows in [&[0, 1][..], &[1], &[]] {
        let done = run(&program, &columns, rows);
        let first = rows.first().map(|row| (usize::from(*row), "22012".into()));
        assert_eq!((done.rows.len(), fault(&done)), (0, first));
        let forms: Vec<Form> = done.columns.iter().map(|column| column.form()).collect();
        let (int4, bool) = (Form::Scalar(Kind::Int4), Form::Scalar(Kind::Bool));
        let array = Form::Array(Kind::Int8);
        assert_eq!(forms, [int4, bool, int4, int4, array, bool, bool, int4]);
        assert!(done.columns.iter().all(|c| c.is_constant() || c.len() == 2));
    }
}

/// CASE and NULLIF of arrays: a result is made of any form.
#[test]
fn a_construct_gives_an_array_as_it_gives_a_scalar() {
    let (cx, _) = context(1 << 20, 1024);
    let mut arrays = Vector::new(Form::Array(Kind::Int4), 2, &cx.account).unwrap();
    let elements = vector(Kind::Int4, &[Int(1), Int(2), Int(3)], &cx.account).unwrap();
    for (row, len) in [(0, 2), (1, 3)] {
        let span = Span { start: 0, len };
        arrays.set_array(row, &elements, span, b"").unwrap();
    }
    let by = vector(Kind::Bool, &[Bool(true), Bool(false)], &cx.account).unwrap();
    let input = batch(vec![Arc::new(arrays), Arc::new(by)], None).unwrap();
    let nullif = build(|p| {
        p.column(0);
        p.column(0);
        p.column(1);
        p.null_where();
    });
    let case = build(|p| {
        p.blank(Form::Array(Kind::Int4), None);
        p.open();
        p.column(1);
        p.refine(p.last(), Keep::NotTrue);
        p.column(0);
        p.copy_to(0);
        p.close();
        p.forget();
    });
    for program in [nullif, case] {
        let done = Evaluator::new().run(&program, &input, &cx).unwrap();
        let column = &done.columns[0];
        assert_eq!((column.is_null(0), column.is_null(1)), (true, false));
        let nucleus_exec::vector::Data::Array(cells, _) = column.data() else {
            panic!("no array")
        };
        assert_eq!(cells[1].elements.len, 3);
    }
}

/// The lists of a program are the statement's memory, while it is built and after.
#[test]
fn a_program_is_charged_for_its_steps() {
    let long = |account: &Arc<dyn nucleus_exec::memory::Account>| {
        let mut p = Builder::new(account);
        p.column(0);
        for _ in 0..1000 {
            p.column(1);
            call(&mut p, PLUS, INT4);
        }
        p.output();
        p.finish()
    };
    let (cx, account) = context(1 << 20, 1);
    let program = long(&cx.account).unwrap();
    assert_eq!(program.len(), 2001);
    // Two types for each call and a word at least for each step.
    assert!(account.used() > 2000 * size_of::<Type>() + 2001 * size_of::<usize>());
    let most = account.peak();
    drop(program);
    assert_eq!(account.used(), 0);
    let mut refused = 0;
    for cap in (0..most).step_by(997) {
        let (cx, account) = context(cap, 1);
        // Refused is not the same as not well formed.
        if let Err(error) = long(&cx.account) {
            assert_eq!(error.parts().sqlstate, "53200", "{cap}");
            refused += 1;
        }
        assert_eq!(account.used(), 0);
    }
    assert!(refused > 20, "{refused}");
}

/// Each call is told its own types, the modifier of its result with them.
#[test]
fn a_kernel_is_told_the_types_of_its_own_step() {
    fn told(call: &mut Call<'_>) -> Result<(), Stop> {
        let types: Vec<i64> = call.types.iter().map(|ty| i64::from(ty.oid)).collect();
        let result = call.result;
        let all = types.iter().sum::<i64>() + i64::from(result.oid) + i64::from(result.typmod);
        call.out.cells_mut::<i64>()?.fill(all);
        Ok(())
    }
    static TOLD: Function = Function::strict(0, "told", 2, told);
    let (int8, date) = (Type::of(20), Type::of(1082));
    let modified = Type {
        typmod: 1000,
        ..int8
    };
    let mut p = builder();
    for (types, result) in [([INT4, date], int8), ([BOOL, TEXT], modified)] {
        p.column(0);
        p.column(0);
        p.call(&TOLD, &types, result);
        p.output();
    }
    let done = run(&p.finish().unwrap(), &[&[Int(1)]], &[0]);
    let given = |n: usize| done.columns[n].cells::<i64>().unwrap()[0];
    assert_eq!(
        (given(0), given(1)),
        (23 + 1082 + 20 - 1, 16 + 25 + 20 + 1000)
    );
}

/// E4: a program of many calls ends at the one before which the cancel came, not after the
/// last, and gives nothing for its rows.
#[test]
fn a_cancel_is_seen_between_two_calls_of_a_program() {
    thread_local!(static CALLS: RefCell<usize> = const { RefCell::new(0) });
    static THIRD: Function = Function::strict(0, "third", 1, |call| {
        CALLS.with_borrow_mut(|calls| *calls += 1);
        if CALLS.with_borrow(|calls| *calls == 3) {
            call.cx.interrupt.set(Cause::Request);
        }
        Ok(())
    });
    let program = build(|p| {
        p.column(0);
        for _ in 0..1000 {
            p.call(&THIRD, &[INT4], INT4);
        }
    });
    let (cx, account) = context(1 << 20, 1024);
    let input = Arc::new(vector(Kind::Int4, &[Int(1); 3], &cx.account).unwrap());
    let input = batch(vec![input], None).unwrap();
    let before = account.used();
    let mut evaluator = Evaluator::new();
    let stopped = evaluator.run(&program, &input, &cx).unwrap_err();
    assert_eq!(stopped, ExecError::Canceled(Cause::Request));
    assert_eq!((CALLS.take(), account.used()), (3, before));
}

/// What an evaluator keeps from batch to batch: its lists are the statement's memory; an
/// output that it lent comes back; a buffer that fits nothing goes before a new one is made.
#[test]
fn what_an_evaluator_keeps_is_charged_and_used_again() {
    let (outer, _) = context(1 << 24, 1024);
    let ints = |len: usize| {
        let ints = vector(Kind::Int4, &vec![Int(1); len], &outer.account).unwrap();
        batch(vec![Arc::new(ints)], None).unwrap()
    };
    // A program of many registers, each a column of the input that it gives: nothing but the
    // lists is held of it.
    let mut wide = builder();
    for _ in 0..1000 {
        wide.column(0);
        wide.output();
    }
    let wide = wide.finish().unwrap();
    let (cx, account) = context(1 << 24, 1024);
    let mut evaluator = Evaluator::new();
    drop(evaluator.run(&wide, &ints(1), &cx).unwrap());
    // The registers, which of them are its own, and room to use a vector again for each of
    // them, for each output, and for each output that is lent.
    let lists = 1000 * (4 * size_of::<Arc<Vector>>() + size_of::<bool>());
    let used = account.used();
    assert!((lists..lists + 1000).contains(&used), "{used} {lists}");
    // The output of the batch before is written again, when nobody holds it.
    let twice = build(|p| {
        p.column(0);
        p.column(0);
        call(p, PLUS, INT4);
    });
    let mut evaluator = Evaluator::new();
    let mut before = None;
    for n in 0..5 {
        let done = evaluator.run(&twice, &ints(1000), &cx).unwrap();
        let mine = Arc::as_ptr(&done.columns[0]);
        assert!(before.is_none_or(|before| before == mine), "{n}");
        before = Some(mine);
    }
    // For longer batches the shorter vector goes: one alone is held, whatever came before.
    let (cx, account) = context(1 << 24, 1024);
    let mut evaluator = Evaluator::new();
    let mut held = Vec::new();
    for len in [100, 200, 400, 800] {
        drop(evaluator.run(&twice, &ints(len), &cx).unwrap());
        held.push(account.used());
    }
    let mut fresh = Evaluator::new();
    let before = account.used();
    drop(fresh.run(&twice, &ints(800), &cx).unwrap());
    let alone = account.used() - before;
    // The list of rows may have doubled where a new one is as long as it must be.
    assert!(held[3] <= alone + 2 * 800, "{held:?} {alone}");
}
