//! V1–V5 and S1–S3, and M1 for the vectors' own buffers.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use nucleus_exec::batch::Rows;
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::vector::{ArrayCell, Data, Form, Interval, Num, Span};
use nucleus_exec::{Batch, ExecError, Kind, MAX_ROWS, Vector};
use nucleus_exec_testkit::values::{self, Value};

fn account(cap: usize) -> (Arc<Capped>, Arc<dyn Account>) {
    let capped = Capped::new(cap, None);
    (Arc::clone(&capped), capped)
}

/// What a vector is charged with beside its cells: its struct.
fn own() -> usize {
    let (_, of) = account(1 << 10);
    let own = Vector::new(Kind::Bool, 0, &of).unwrap().charged();
    assert!((size_of::<Vector>()..=128).contains(&own), "{own}");
    own
}

const KINDS: [Kind; 10] = [
    Kind::Bool,
    Kind::Int2,
    Kind::Int4,
    Kind::Int8,
    Kind::Float4,
    Kind::Float8,
    Kind::Numeric,
    Kind::Interval,
    Kind::Uuid,
    Kind::Bytes,
];

#[test]
fn cells_have_the_sizes_the_card_counts_on() {
    let sizes = [1, 2, 4, 8, 4, 8, 16, 16, 16, 8];
    for (kind, size) in KINDS.into_iter().zip(sizes) {
        let (capped, account) = account(1 << 20);
        let vector = Vector::new(kind, 100, &account).unwrap();
        assert_eq!((vector.kind(), vector.len()), (Some(kind), 100));
        assert_eq!(capped.used(), 100 * size + own(), "{kind:?}");
        drop(vector);
        assert_eq!(capped.used(), 0, "{kind:?}");
    }
}

#[test]
fn every_scalar_type_of_the_slice_has_a_form() {
    for oid in [
        16, 21, 23, 20, 700, 701, 1700, 25, 1043, 17, 1082, 1083, 1114, 1184, 1186, 2950, 3802,
    ] {
        assert!(Kind::of(oid).is_some(), "{oid}");
    }
    assert_eq!(Kind::of(1007), None);
    // What a type's values are stored in, for two types of one form as for one: a wrong form
    // would be read as a value of the right one, days as microseconds.
    let forms = [
        (Kind::Bool, &[16][..]),
        (Kind::Int2, &[21]),
        (Kind::Int4, &[23, 1082]),
        (Kind::Int8, &[20, 1083, 1114, 1184]),
        (Kind::Float4, &[700]),
        (Kind::Float8, &[701]),
        (Kind::Numeric, &[1700]),
        (Kind::Interval, &[1186]),
        (Kind::Uuid, &[2950]),
        (Kind::Bytes, &[25, 1043, 17, 3802]),
    ];
    for (kind, oids) in forms {
        for oid in oids {
            assert_eq!(Kind::of(*oid), Some(kind), "{oid}");
        }
    }
}

#[test]
fn a_null_argument_makes_every_row_null_that_reads_it() {
    let (_, of) = account(1 << 16);
    let int4 = |len: usize, nulls: &[usize]| {
        let mut vector = Vector::new(Kind::Int4, len, &of).unwrap();
        for row in nulls {
            vector.set_null(*row, true).unwrap();
        }
        vector
    };
    let constant = |null: bool| {
        let one = int4(1, if null { &[0] } else { &[] });
        Arc::new(one.into_constant().unwrap())
    };
    let column = Arc::new(int4(6, &[1, 4]));
    let nulls = |args: &[Arc<Vector>]| {
        let mut out = int4(6, &[]);
        out.set_nulls_of(args, 6).unwrap();
        (0..6).filter(|row| out.is_null(*row)).collect::<Vec<_>>()
    };
    assert_eq!(nulls(&[Arc::clone(&column), constant(false)]), [1, 4]);
    let every = [0, 1, 2, 3, 4, 5];
    assert_eq!(nulls(&[Arc::clone(&column), constant(true)]), every);
    assert_eq!(nulls(&[constant(true), column]), every);
}

#[test]
fn a_heap_is_charged_before_it_grows_and_keeps_its_values() {
    let (capped, of) = account(1 << 16);
    let mut vector = Vector::new(Kind::Bytes, 300, &of).unwrap();
    for row in 0..300 {
        vector
            .set_bytes(row, format!("value {row}").as_bytes())
            .unwrap();
    }
    for row in 0..300 {
        assert_eq!(
            vector.get_bytes(row).unwrap(),
            format!("value {row}").as_bytes()
        );
    }
    assert_eq!(vector.charged(), capped.used());
    // The cells and one heap, at most twice what lies in it, and the struct.
    let bytes: usize = (0..300).map(|row| format!("value {row}").len()).sum();
    let used = capped.used() - own();
    assert!((300 * 8 + bytes..=300 * 8 + 2 * bytes).contains(&used));
    // A value that does not fit: refused, and the vector is as it was.
    let used = capped.used();
    let refused = vector.set_bytes(0, &vec![b'x'; 1 << 16]).unwrap_err();
    assert_eq!(
        refused,
        ExecError::OutOfMemory {
            wanted: refused_bytes(&refused)
        }
    );
    assert_eq!(
        (vector.get_bytes(0).unwrap(), capped.used()),
        (&b"value 0"[..], used)
    );
    for (start, len) in [(u32::MAX, 1), (0, u32::MAX), (u32::MAX, u32::MAX)] {
        assert!(vector.bytes(Span { start, len }).is_err());
    }
}

fn refused_bytes(error: &ExecError) -> usize {
    match error {
        ExecError::OutOfMemory { wanted } => *wanted,
        other => panic!("{other:?}"),
    }
}

#[test]
fn copies_keep_the_value_the_null_and_what_lies_in_the_heap() {
    let (capped, of) = account(1 << 16);
    for kind in KINDS {
        let mut from = Vector::new(kind, 2, &of).unwrap();
        from.set_null(1, true).unwrap();
        if kind == Kind::Numeric {
            let digits = from.store(b"digits").unwrap();
            from.cells_mut::<Num>().unwrap()[0] = Num::Big(digits);
        }
        if kind == Kind::Bytes {
            from.set_bytes(0, b"digits").unwrap();
        }
        let mut to = Vector::new(kind, 2, &of).unwrap();
        to.store(b"before").unwrap();
        to.copy(1, &from, 0).unwrap();
        to.copy(0, &from, 1).unwrap();
        assert_eq!((to.is_null(0), to.is_null(1)), (true, false), "{kind:?}");
        if kind == Kind::Numeric {
            let Num::Big(span) = to.cells::<Num>().unwrap()[1] else {
                panic!("not in the heap")
            };
            assert_eq!(to.bytes(span).unwrap(), b"digits");
        }
        if kind == Kind::Bytes {
            assert_eq!(to.get_bytes(1).unwrap(), b"digits");
        }
        let other = Vector::new(
            if kind == Kind::Bool {
                Kind::Int2
            } else {
                Kind::Bool
            },
            1,
            &of,
        )
        .unwrap();
        assert!(to.copy(0, &other, 0).is_err(), "{kind:?}");
    }
    assert_eq!(capped.used(), 0);
}

#[test]
fn an_array_is_copied_with_its_elements() {
    let (capped, of) = account(1 << 16);
    let array = |values: &[Option<&str>]| {
        let mut vector = Vector::arrays(Kind::Bytes, 1, &of).unwrap();
        let mut elements = Vector::new(Kind::Bytes, values.len(), &of).unwrap();
        for (row, value) in values.iter().enumerate() {
            match value {
                Some(value) => elements.set_bytes(row, value.as_bytes()).unwrap(),
                None => elements.set_null(row, true).unwrap(),
            }
        }
        let all = Span {
            start: 0,
            len: u32::try_from(values.len()).unwrap(),
        };
        vector.set_array(0, &elements, all, &[]).unwrap();
        vector
    };
    let mut all = Vector::arrays(Kind::Bytes, 2, &of).unwrap();
    all.copy(1, &array(&[Some("a"), None]), 0).unwrap();
    all.copy(0, &array(&[Some("bc")]), 0).unwrap();
    let Data::Array(cells, elements) = all.data() else {
        panic!("no array")
    };
    let spans: Vec<(u32, u32)> = cells
        .iter()
        .map(|ArrayCell { elements, .. }| (elements.start, elements.len))
        .collect();
    assert_eq!(spans, [(2, 1), (0, 2)]);
    assert_eq!(
        (elements.get_bytes(0).unwrap(), elements.is_null(1)),
        (&b"a"[..], true)
    );
    assert_eq!(elements.get_bytes(2).unwrap(), b"bc");
    // An array of two dimensions, by its own lower bounds, keeps its shape in every copy.
    let shape: Vec<u8> = [2_i32, -5, 1, 7].map(i32::to_le_bytes).concat();
    let mut square = Vector::arrays(Kind::Bytes, 1, &of).unwrap();
    let two = Span { start: 0, len: 2 };
    square.set_array(0, elements, two, &shape).unwrap();
    let mut copy = Vector::arrays(Kind::Bytes, 3, &of).unwrap();
    copy.copy(2, &square, 0).unwrap();
    let Data::Array(cells, _) = copy.data() else {
        panic!("no array")
    };
    assert_eq!(copy.bytes(cells[2].shape).unwrap(), shape);
    drop((square, copy));
    assert_eq!(all.charged(), capped.used());
    // Rows added one by one, some of them NULL: the cells and what says which are NULL grow
    // alike, at most to the double, and what holds them is what is charged.
    let mut rows = Vector::new(Kind::Int4, 1, &of).unwrap();
    rows.set_null(0, true).unwrap();
    let others = all.charged();
    for len in 2..1000 {
        rows.extend(1).unwrap();
        assert_eq!((rows.len(), rows.valid().unwrap().len()), (len, len));
        assert_eq!(capped.used() - others, rows.charged());
        let buffers = rows.charged() - own();
        assert!((len * 5..=len * 10).contains(&buffers), "{len}");
    }
    assert!(rows.is_null(0) && !rows.is_null(998));
    // Refused, whichever of the two buffers does not fit: the rows it had. The double is not
    // insisted on: two bools and one more fit in nine bytes.
    let sizes = [
        (9, 4, false),
        (13, 4, false),
        (14, 4, true),
        (8, 1, false),
        (9, 1, true),
    ];
    for (cap, more, grows) in sizes {
        let (capped, of) = account(own() + cap);
        let mut rows = Vector::new(Kind::Bool, 2, &of).unwrap();
        rows.set_null(1, true).unwrap();
        assert_eq!(rows.extend(more).is_ok(), grows, "{cap} {more}");
        let len = if grows { 2 + more } else { 2 };
        assert_eq!((rows.len(), rows.valid().unwrap().len()), (len, len));
        assert_eq!(capped.used(), rows.charged());
        assert!(rows.is_null(1));
    }
}

#[test]
fn a_constant_is_every_rows() {
    let (_, of) = account(1 << 16);
    let mut one = Vector::new(Kind::Int4, 1, &of).unwrap();
    one.cells_mut::<i32>().unwrap()[0] = 7;
    one.set_null(0, true).unwrap();
    one.set_null(0, false).unwrap();
    let one = one.into_constant().unwrap();
    assert_eq!((one.stride(), one.is_null(5)), (0, false));
    // Made NULL as a whole, whether some of it was or not, in one buffer.
    let (capped, account) = account(own() + 12 * 5);
    for first in [false, true] {
        let mut all = Vector::new(Kind::Int4, 12, &account).unwrap();
        all.set_null(3, first).unwrap();
        all.set_all_null().unwrap();
        assert!((0..12).all(|row| all.is_null(row)));
        let whole = own() + 60;
        assert_eq!((all.charged(), capped.peak()), (whole, whole));
    }
    Batch::new(MAX_ROWS, List::of([Arc::new(one)], &of).unwrap()).unwrap();
    assert!(
        Vector::new(Kind::Int4, 2, &of)
            .unwrap()
            .into_constant()
            .is_err()
    );
}

#[test]
fn a_used_vector_comes_back_empty() {
    let (capped, of) = account(1 << 20);
    let mut vector = Vector::new(Kind::Bytes, 8, &of).unwrap();
    vector.set_bytes(0, b"old").unwrap();
    vector.set_null(1, true).unwrap();
    assert!(!vector.reuse(Kind::Int4, 8) && !vector.reuse(Kind::Bytes, 9));
    assert!(vector.reuse(Kind::Bytes, 4));
    assert_eq!(
        (
            vector.len(),
            vector.valid().is_none(),
            vector.get_bytes(0).unwrap()
        ),
        (4, true, &b""[..])
    );
    vector.set_bytes(3, b"new").unwrap();
    assert_eq!(
        vector.cells::<Span>().unwrap()[3],
        Span { start: 0, len: 3 },
        "the old bytes are gone"
    );
    vector.set_bytes(0, &[b'x'; 70_000]).unwrap();
    assert!(
        !vector.reuse(Kind::Bytes, 4),
        "a long value's memory is not kept"
    );
    drop(vector);
    assert_eq!(capped.used(), 0);
    // With its NULLs gone, their charge is too; and a constant is a column again.
    let mut vector = Vector::new(Kind::Int4, 8, &of).unwrap();
    let fresh = vector.charged();
    for _ in 0..3 {
        vector.set_null(1, true).unwrap();
        assert_eq!(vector.charged(), fresh + 8);
        assert!(vector.reuse(Kind::Int4, 8));
        assert_eq!((vector.charged(), capped.used()), (fresh, fresh));
    }
    let mut one = Vector::new(Kind::Int4, 1, &of).unwrap();
    one.cells_mut::<i32>().unwrap()[0] = 7;
    let mut one = one.into_constant().unwrap();
    assert!(one.reuse(Kind::Int4, 1));
    assert_eq!((one.is_constant(), one.stride()), (false, 1));
}

#[test]
fn a_selection_is_ascending_and_inside_its_batch() {
    let (_, of) = account(1 << 16);
    let column = Arc::new(Vector::new(Kind::Int4, 4, &of).unwrap());
    let columns = || List::of([Arc::clone(&column)], &of).unwrap();
    let batch = Batch::new(4, columns()).unwrap();
    let select = |batch: &Batch, rows: &[u16]| {
        let rows = List::of(rows.iter().copied(), &of).unwrap();
        batch.clone().select(rows)
    };
    let rows = |batch: &Batch| {
        let mut into = List::of([9], &of).unwrap();
        batch.rows_into(&mut into).unwrap();
        assert_eq!(
            (into.len(), batch.is_empty()),
            (batch.count(), into.is_empty())
        );
        assert!(batch.rows().eq(into.iter().copied()));
        into.to_vec()
    };
    assert_eq!(rows(&batch), [0, 1, 2, 3]);
    let some = select(&batch, &[1, 3]).unwrap();
    assert_eq!((some.len(), rows(&some)), (4, vec![1, 3]));
    assert_eq!(rows(&some.with_columns(columns()).unwrap()), [1, 3]);
    // A row taken out does not come back.
    assert_eq!(rows(&select(&some, &[3]).unwrap()), [3]);
    for gone in [&[0][..], &[1, 2], &[2, 3], &[0, 1, 3]] {
        assert!(select(&some, gone).is_err(), "{gone:?}");
    }
    assert!(select(&batch, &[]).unwrap().is_empty());
    for wrong in [&[1, 1][..], &[2, 1], &[4]] {
        assert!(select(&batch, wrong).is_err(), "{wrong:?}");
    }
    // A part of the rows, and a part of that; none of it gives a row that it has not.
    for (whole, all) in [(&batch, vec![0, 1, 2, 3]), (&some, vec![1, 3])] {
        for (from, count) in (0..6).flat_map(|from| (0..6).map(move |count| (from, count))) {
            let part = whole.part(from, count);
            let wanted: Vec<u16> = all.iter().copied().skip(from).take(count).collect();
            assert_eq!((part.len(), rows(&part)), (4, wanted.clone()));
            let rest = wanted.get(1..).unwrap_or_default();
            assert_eq!(rows(&part.part(1, usize::MAX)), rest);
            for row in 0..5 {
                assert_eq!(select(&part, &[row]).is_ok(), wanted.contains(&row));
            }
            let other = part.with_columns(columns()).unwrap();
            assert_eq!(rows(&other), wanted);
        }
    }
    // Nor do columns that are shorter than the batch take the place of its own.
    let short = Arc::new(Vector::new(Kind::Int4, 3, &of).unwrap());
    for columns in [vec![Arc::clone(&short)], vec![Arc::clone(&column), short]] {
        assert!(some.with_columns(List::of(columns, &of).unwrap()).is_err());
    }
    // The list of the columns and the rows are charged, and shared by the parts.
    let (capped, mine) = account(1 << 16);
    let columns = List::of([Arc::clone(&column)], &mine).unwrap();
    let batch = Batch::new(4, columns).unwrap();
    let one = capped.used();
    assert!(one > 8 + size_of::<List<u16>>());
    let both = batch.select(List::of([1, 2, 3], &mine).unwrap()).unwrap();
    assert!(capped.used() >= one + 6 + size_of::<List<u16>>());
    let used = capped.used();
    let part = both.part(1, 1);
    drop(both);
    assert_eq!(capped.used(), used);
    drop(part);
    assert_eq!(capped.used(), 0);
    let columns = || List::of([Arc::clone(&column)], &of).unwrap();
    assert!(Batch::new(5, columns()).is_err());
    assert!(Batch::new(MAX_ROWS + 1, List::new(&of)).is_err());
    let some = |rows| Rows::new(rows).unwrap();
    assert!(some(&[0, 1, 2]).is_dense() && !some(&[0, 2]).is_dense());
    assert_eq!((some(&[0, 2]).bound(), some(&[]).bound()), (3, 0));
    assert_eq!(*some(&[1, 3, 5]).before(3), [1]);
}

/// Three rows of every form, the last NULL and the second with bytes or elements of its own.
fn three(form: Form, of: &Arc<dyn Account>) -> Vector {
    let mut three = Vector::new(form, 3, of).unwrap();
    match form {
        Form::Scalar(Kind::Bytes) => three.set_bytes(1, b"digits").unwrap(),
        Form::Scalar(Kind::Numeric) => {
            let digits = three.store(b"digits").unwrap();
            three.cells_mut::<Num>().unwrap()[1] = Num::Big(digits);
        }
        Form::Scalar(Kind::Int4) => three.cells_mut::<i32>().unwrap()[1] = 9,
        Form::Scalar(_) => {}
        Form::Array(kind) => {
            let elements = self::three(kind.into(), of);
            let all = Span { start: 0, len: 3 };
            three.set_array(1, &elements, all, b"").unwrap();
        }
        other => panic!("{other:?}"),
    }
    three.set_null(2, true).unwrap();
    three
}

/// A row for a reader: its cell with what it points to.
fn seen(vector: &Vector, row: usize) -> String {
    if vector.is_null(row) {
        return "NULL".into();
    }
    let bytes = |span: Span| String::from_utf8(vector.bytes(span).unwrap().to_vec()).unwrap();
    match vector.data() {
        Data::Bytes(cells) => bytes(cells[row]),
        Data::Numeric(cells) => match cells[row] {
            Num::Big(span) => bytes(span),
            other => format!("{other:?}"),
        },
        Data::Int4(cells) => cells[row].to_string(),
        Data::Array(cells, elements) => {
            let of = cells[row].elements;
            let all = of.start as usize..(of.start + of.len) as usize;
            all.map(|at| seen(elements, at) + ",").collect()
        }
        _ => "a value".into(),
    }
}

/// What an operator keeps is a copy that its own account pays for, whatever becomes of the
/// batch it came from; and a refusal leaves the rows that were there, with nothing behind them.
#[test]
fn rows_that_are_kept_are_charged_to_who_keeps_them() {
    let forms = KINDS.into_iter().map(Form::Scalar);
    for form in forms.chain(KINDS.into_iter().map(Form::Array)) {
        let (statement, of) = account(1 << 16);
        let (operator, mine) = account(1 << 16);
        let from = three(form, &of);
        let wanted = [1, 2, 0, 1].map(|row| seen(&from, row));
        let mut kept = Vector::new(form, 0, &mine).unwrap();
        kept.append(&from, [1, 2].into_iter()).unwrap();
        kept.append(&from, [0, 1].into_iter()).unwrap();
        drop(from);
        assert_eq!(statement.used(), 0);
        assert_eq!((kept.form(), kept.len()), (form, 4));
        assert_eq!([0, 1, 2, 3].map(|row| seen(&kept, row)), wanted, "{form:?}");
        assert_eq!(kept.charged(), operator.used());
        // One row more or less than the vector: refused, and it is what it was.
        let (from, before) = (three(form, &of), kept.charged());
        let elements = |vector: &Vector| match vector.data() {
            Data::Array(_, elements) => elements.len(),
            _ => 0,
        };
        let held = elements(&kept);
        assert!(kept.append(&from, [0, 3].into_iter()).is_err(), "{form:?}");
        assert_eq!(elements(&kept), held);
        assert_eq!((kept.len(), seen(&kept, 3)), (4, wanted[3].clone()));
        let other = if form == Kind::Bool.into() {
            Kind::Int2
        } else {
            Kind::Bool
        };
        for null in [false, true] {
            let mut other = Vector::new(other, 1, &of).unwrap();
            other.set_null(0, null).unwrap();
            assert!(kept.append(&other, [0].into_iter()).is_err(), "{form:?}");
            assert!(kept.append(&other, 0..0).is_err(), "{form:?}");
            assert!(kept.copy(0, &other, 0).is_err(), "{form:?}");
        }
        assert!(kept.copy(0, &from, 3).is_err() && kept.copy(4, &from, 0).is_err());
        assert_eq!([0, 1, 2, 3].map(|row| seen(&kept, row)), wanted, "{form:?}");
        // Refused at each of its charges in turn.
        let mut refused = 0;
        for cap in before..before + 2000 {
            let (small, mine) = account(cap);
            let mut kept = Vector::new(form, 0, &mine).unwrap();
            kept.append(&from, [1, 2].into_iter()).unwrap();
            let held = elements(&kept);
            let rows = [1, 0, 2].into_iter().cycle().take(90);
            let rows: Vec<usize> = rows.collect();
            let done = kept.append(&from, rows.iter().copied());
            let len = if done.is_ok() { 92 } else { 2 };
            refused += usize::from(done.is_err());
            assert!(done.is_ok() || elements(&kept) == held, "{form:?}");
            assert_eq!((kept.len(), kept.charged()), (len, small.used()));
            assert_eq!([0, 1].map(|row| seen(&kept, row)), wanted[..2]);
        }
        assert!(refused > 0, "{form:?}");
    }
    // Every row of a constant is its one.
    for form in KINDS
        .map(Form::Scalar)
        .into_iter()
        .chain(KINDS.map(Form::Array))
    {
        let (_, of) = account(1 << 16);
        let (from, mut one) = (three(form, &of), Vector::new(form, 0, &of).unwrap());
        one.append(&from, [1].into_iter()).unwrap();
        let mut one = one.into_constant().unwrap();
        assert!(one.append(&from, 0..1).is_err() && one.len() == 1);
        let mut kept = Vector::new(form, 0, &of).unwrap();
        kept.append(&one, 5..8).unwrap();
        let rows = [0, 1, 2].map(|row| seen(&kept, row));
        assert_eq!(rows, [1; 3].map(|row| seen(&from, row)), "{form:?}");
    }
}

#[test]
fn a_vector_of_arrays_is_made_and_used_again_by_its_form() {
    let (capped, of) = account(1 << 20);
    let mut arrays = three(Form::Array(Kind::Bytes), &of);
    let before = arrays.charged();
    for other in [Form::Array(Kind::Int4), Kind::Bytes.into()] {
        assert!(!arrays.reuse(other, 3));
    }
    assert_eq!(seen(&arrays, 1), ",digits,NULL,");
    assert!(arrays.reuse(Form::Array(Kind::Bytes), 3));
    let Data::Array(_, elements) = arrays.data() else {
        panic!("no array")
    };
    assert_eq!((elements.len(), arrays.is_null(2)), (0, false));
    assert!(capped.used() == arrays.charged() && arrays.charged() < before);
    // Elements that take much memory are not kept.
    let mut long = Vector::new(Kind::Bytes, 1, &of).unwrap();
    long.set_bytes(0, &[b'x'; 70_000]).unwrap();
    let all = Span { start: 0, len: 1 };
    arrays.set_array(0, &long, all, b"").unwrap();
    assert!(!arrays.reuse(Form::Array(Kind::Bytes), 3));
    // What is no array is not written as one, nor charged for it.
    let used = capped.used();
    assert!(long.set_array(0, &arrays, all, b"shape").is_err());
    assert_eq!(capped.used(), used);
    // Refused for its elements or its row, nothing of a value stays in the heap.
    let ints = Vector::new(Kind::Int4, 1, &of).unwrap();
    let ends = [&mut arrays, &mut long].map(|vector| vector.store(b"").unwrap());
    assert!(arrays.set_array(0, &ints, all, b"shape").is_err());
    assert!(arrays.set_array(3, &long, all, b"shape").is_err());
    assert!(long.set_bytes(1, b"no row").is_err());
    let after = [&mut arrays, &mut long].map(|vector| vector.store(b"").unwrap());
    assert_eq!(after, ends);
}

#[test]
fn a_value_is_written_piece_by_piece() {
    use std::fmt::Write;
    let (capped, of) = account(own() + 2 * 8 + 1 + 40);
    let mut vector = Vector::new(Kind::Bytes, 2, &of).unwrap();
    let mut out = vector.writer();
    out.push(b"ab").unwrap();
    write!(out, "{}-é", 7).unwrap();
    assert_eq!(out.written(), "ab7-é".as_bytes());
    out.finish(1).unwrap();
    // One given up leaves nothing.
    vector.writer().push(b"gone").unwrap();
    let mut out = vector.writer();
    out.push(b"c").unwrap();
    let span = out.span().unwrap();
    assert_eq!(span, Span { start: 6, len: 1 });
    vector.writer().finish(0).unwrap();
    assert_eq!(
        (vector.get_text(0), vector.get_text(1)),
        (Ok(""), Ok("ab7-é"))
    );
    // Refused in the middle: `write!` cannot say why, the end of it does.
    let mut out = vector.writer();
    assert!(write!(out, "{:>90}", 1).is_err());
    let refused = out.finish(0).unwrap_err();
    assert_eq!(refused.parts().sqlstate, "53200");
    assert_eq!(vector.get_text(0), Ok(""));
    // Nor is there a value with a hole where a refusal was passed over.
    let mut out = vector.writer();
    assert!(out.push(&[b'x'; 90]).is_err());
    out.push(b"y").unwrap();
    assert!(out.finish(0).is_err());
    let mut one = vector.writer();
    one.push(b"d").unwrap();
    assert_eq!(one.span().unwrap(), Span { start: 7, len: 1 });
    assert_eq!(vector.charged(), capped.used());
    // Of another form, or a row it has not: no value and no bytes that somebody sees.
    let mut out = vector.writer();
    out.push(b"\xff").unwrap();
    assert!(out.finish(2).is_err());
    assert_eq!(vector.writer().span().unwrap(), Span { start: 8, len: 0 });
    let mut raw = vector.writer();
    raw.push(b"\xff").unwrap();
    raw.finish(0).unwrap();
    assert!(vector.get_text(0).is_err() && vector.get_bytes(0).is_ok());
    let mut ints = Vector::new(Kind::Int4, 1, &account(1 << 10).1).unwrap();
    assert!(ints.writer().finish(0).is_err());
}

/// The operator's way back when one of its columns is refused a row that another was granted.
#[test]
fn rows_are_taken_back_from_every_column() {
    let (_, of) = account(1 << 20);
    let forms = KINDS.into_iter().map(Form::Scalar);
    for form in forms.chain(KINDS.into_iter().map(Form::Array)) {
        let from = three(form, &of);
        let mut both = [Vector::new(form, 0, &of), Vector::new(form, 0, &of)].map(Result::unwrap);
        for held in &mut both {
            held.append(&from, [1, 2, 0].into_iter()).unwrap();
        }
        let [held, never] = &mut both;
        held.append(&from, [1, 0, 1].into_iter()).unwrap();
        held.truncate(9);
        assert_eq!(held.len(), 6);
        held.truncate(3);
        assert_eq!(
            [0, 1, 2].map(|row| seen(held, row)),
            [1, 2, 0].map(|row| seen(&from, row))
        );
        // Nothing of the rows that went is left behind those that stay.
        for more in [&[1, 1][..], &[2]] {
            for held in [&mut *held, &mut *never] {
                held.append(&from, more.iter().copied()).unwrap();
            }
        }
        assert_eq!(lies(held), lies(never), "{form:?}");
        held.truncate(0);
        assert_eq!((lies(held), held.len()), ((0, 0), 0));
    }
    // A value written over an early row lies behind the later ones, and stays.
    let mut texts = Vector::new(Kind::Bytes, 3, &of).unwrap();
    for (row, text) in [(0, "a"), (1, "b"), (2, "c"), (0, "later")] {
        texts.set_bytes(row, text.as_bytes()).unwrap();
    }
    texts.truncate(1);
    assert_eq!(texts.get_text(0), Ok("later"));
    assert_eq!(lies(&mut texts), (8, 0));
    // Two columns, of which the second is refused.
    let (_, small) = account(2 * own() + 1200);
    let mut held = [Kind::Int4, Kind::Bytes].map(|kind| Vector::new(kind, 0, &small).unwrap());
    let ints = Vector::new(Kind::Int4, 64, &of).unwrap();
    let mut texts = Vector::new(Kind::Bytes, 64, &of).unwrap();
    for row in 0..64 {
        texts.set_bytes(row, b"0123456789").unwrap();
    }
    let granted = [&ints, &texts].map(|_| ());
    assert_eq!(granted.len(), held.len());
    for (from, count, fits) in [(0, 8, true), (8, 56, false), (8, 8, true)] {
        let before = held[0].len();
        let rows = from..from + count;
        let mut both = held.iter_mut().zip([&ints, &texts]);
        let done = both.try_for_each(|(mine, column)| mine.append(column, rows.clone()));
        assert_eq!(done.is_ok(), fits);
        if !fits {
            assert_eq!([held[0].len(), held[1].len()], [64, 8]);
            held.iter_mut().for_each(|column| column.truncate(before));
        }
    }
    assert_eq!([held[0].len(), held[1].len()], [16, 16]);
    // A constant that has no row is a column.
    let mut one = Vector::new(Kind::Int4, 1, &of).unwrap();
    one.make_constant().unwrap();
    one.truncate(1);
    assert!(one.is_constant());
    one.truncate(0);
    assert!(!one.is_constant() && one.extend(2).is_ok());
}

/// Where the next bytes would lie, and the next element.
fn lies(vector: &mut Vector) -> (u32, usize) {
    let elements = match vector.data() {
        Data::Array(_, elements) => elements.len(),
        _ => 0,
    };
    (vector.store(b"").unwrap().start, elements)
}

/// A nested loop gives its inner side a row's value by the vector of the row before.
#[test]
fn a_constant_is_written_again_where_it_is() {
    let (capped, of) = account(1 << 16);
    for form in [
        Kind::Int4.into(),
        Kind::Bytes.into(),
        Form::Array(Kind::Bytes),
    ] {
        let from = three(form, &of);
        let mut one = Arc::new(Vector::new(form, 1, &of).unwrap());
        let before = Arc::as_ptr(&one);
        let mut used = None;
        for n in 0..200 {
            let mine = Arc::get_mut(&mut one).unwrap();
            assert!(mine.reuse(form, 1));
            mine.copy(0, &from, n % 3).unwrap();
            mine.make_constant().unwrap();
            assert_eq!((one.stride(), seen(&one, 0)), (0, seen(&from, n % 3)));
            // After it had each of the values once.
            used = used.or((n == 2).then(|| capped.peak()));
            assert!(used.is_none_or(|used| capped.peak() == used), "{n}");
        }
        assert_eq!(Arc::as_ptr(&one), before);
    }
    for len in [0, 2] {
        let mut other = Vector::new(Kind::Int4, len, &of).unwrap();
        assert!(other.make_constant().is_err() && !other.is_constant());
    }
}

/// `max(text)` over many rows takes the memory of its groups, not that of its rows; whatever
/// way the values are written.
#[test]
fn values_that_were_written_over_are_given_back() {
    let bytes = |vector: &mut Vector, group: usize, n: usize| {
        vector.set_bytes(group, format!("value {n:08}").as_bytes())
    };
    let digits = |vector: &mut Vector, group: usize, n: usize| {
        let span = vector.store(format!("value {n:08}").as_bytes())?;
        vector.cells_mut::<Num>()?[group] = Num::Big(span);
        Ok(())
    };
    let array = |vector: &mut Vector, group: usize, n: usize| {
        let (_, of) = account(1 << 10);
        let mut elements = Vector::new(Kind::Bytes, 2, &of)?;
        elements.set_bytes(1, format!("value {n:08}").as_bytes())?;
        vector.set_array(group, &elements, Span { start: 0, len: 2 }, b"")
    };
    type Write = fn(&mut Vector, usize, usize) -> Result<(), ExecError>;
    let ways: [(Form, Write); 3] = [
        (Kind::Bytes.into(), bytes),
        (Kind::Numeric.into(), digits),
        (Form::Array(Kind::Bytes), array),
    ];
    for (form, write) in ways {
        let (capped, of) = account(1 << 20);
        let mut most = Vector::new(form, 100, &of).unwrap();
        let mut copies = 0;
        for n in 0..50_000 {
            write(&mut most, n % 100, n).unwrap();
            if n % 10 == 9 {
                let before = lies(&mut most);
                most.tidy().unwrap();
                copies += usize::from(lies(&mut most) != before);
            }
        }
        // Not at every call, but when there is twice as much as lives.
        assert!((100..=500).contains(&copies), "{form:?} {copies}");
        assert!(capped.peak() < 30_000, "{form:?} {}", capped.peak());
        assert_eq!(capped.used(), most.charged());
        for group in 0..100 {
            let wanted = format!("value {:08}", 49_900 + group);
            assert!(seen(&most, group).contains(&wanted), "{form:?}");
        }
        // NULL is no value that lives, and stays; a refusal leaves everything as it was.
        for n in 0..1000 {
            write(&mut most, n % 100, n).unwrap();
        }
        most.set_all_null().unwrap();
        write(&mut most, 7, 7).unwrap();
        most.set_null(7, false).unwrap();
        let before = (lies(&mut most), capped.used());
        let mut held = Vec::new();
        for size in [1 << 16, 1 << 10, 1] {
            while let Ok(()) = of.charge(size) {
                held.push(size);
            }
        }
        assert_eq!(most.tidy().unwrap_err().parts().sqlstate, "53200");
        held.into_iter().for_each(|size| of.credit(size));
        assert_eq!((lies(&mut most), capped.used()), before);
        // Asked again after a refusal it is not content with what it saw.
        most.tidy().unwrap();
        assert!(lies(&mut most) < before.0);
        assert!(most.is_null(6) && seen(&most, 7).contains("value 00000007"));
    }
    // What lay behind a NULL is dead; but it is looked for only when twice as much is there as
    // at the last look.
    for looked in [false, true] {
        let (_, of) = account(1 << 20);
        let mut four = Vector::new(Kind::Bytes, 4, &of).unwrap();
        for row in 0..4 {
            four.set_bytes(row, &[b'x'; 1000]).unwrap();
        }
        if looked {
            four.tidy().unwrap();
        }
        for row in 0..3 {
            four.set_null(row, true).unwrap();
        }
        four.tidy().unwrap();
        let wanted = if looked { 4000 } else { 1000 };
        assert_eq!(lies(&mut four), (wanted, 0));
    }
    // A vector that is used again has not been looked at.
    let (_, of) = account(1 << 20);
    let mut four = Vector::new(Kind::Bytes, 4, &of).unwrap();
    for _ in 0..2 {
        assert!(four.reuse(Kind::Bytes, 4));
        for row in 0..4 {
            four.set_bytes(row, &[b'x'; 1000]).unwrap();
        }
        four.set_null(0, true).unwrap();
        four.tidy().unwrap();
        assert_eq!(lies(&mut four), (4000, 0));
    }
    assert!(four.reuse(Kind::Bytes, 4));
    four.set_bytes(0, &[b'x'; 1000]).unwrap();
    four.set_bytes(0, &[b'x'; 1000]).unwrap();
    four.tidy().unwrap();
    assert_eq!(lies(&mut four), (1000, 0));
    // One that was only added to is never copied; and a constant stays one.
    let (capped, of) = account(1 << 20);
    let mut rows = Vector::new(Kind::Bytes, 0, &of).unwrap();
    for n in 0..5000 {
        rows.extend(1).unwrap();
        bytes(&mut rows, n, n).unwrap();
        let before = (lies(&mut rows), capped.used());
        rows.tidy().unwrap();
        assert_eq!((lies(&mut rows), capped.used()), before);
    }
    let mut one = Vector::new(Kind::Bytes, 1, &of).unwrap();
    for n in 0..5 {
        bytes(&mut one, 0, n).unwrap();
    }
    one.make_constant().unwrap();
    one.tidy().unwrap();
    assert_eq!((one.is_constant(), lies(&mut one)), (true, (14, 0)));
    assert_eq!(one.get_text(9), Ok("value 00000004"));
}

/// One group of many whose value is long and written over: an array's texts, digits and shape
/// count by their bytes, as a text's do.
#[test]
fn long_values_that_were_written_over_are_given_back() {
    let long = [b'x'; 100_000];
    let array = |vector: &mut Vector, elements: &Vector, shape: &[u8]| {
        vector.set_array(7, elements, Span { start: 0, len: 1 }, shape)
    };
    let (_, of) = account(1 << 20);
    let mut text = Vector::new(Kind::Bytes, 1, &of).unwrap();
    text.set_bytes(0, &long).unwrap();
    let mut digits = Vector::new(Kind::Numeric, 1, &of).unwrap();
    let span = digits.store(&long).unwrap();
    digits.cells_mut::<Num>().unwrap()[0] = Num::Big(span);
    let bool = Vector::new(Kind::Bool, 1, &of).unwrap();
    type Write<'a> = &'a dyn Fn(&mut Vector) -> Result<(), ExecError>;
    let ways: [(Form, Write<'_>); 4] = [
        (Kind::Bytes.into(), &|to| to.set_bytes(7, &long)),
        (Form::Array(Kind::Bytes), &|to| array(to, &text, b"")),
        (Form::Array(Kind::Numeric), &|to| array(to, &digits, b"")),
        (Form::Array(Kind::Bool), &|to| array(to, &bool, &long)),
    ];
    for (form, write) in ways {
        let (capped, of) = account(1 << 26);
        let mut most = Vector::new(form, 1000, &of).unwrap();
        let mut copies = 0;
        for _ in 0..100 {
            write(&mut most).unwrap();
            let before = capped.used();
            most.tidy().unwrap();
            copies += usize::from(capped.used() < before);
        }
        println!("{form:?}: {copies} copies, peak {}", capped.peak());
        assert!(capped.peak() < 800_000, "{form:?} {}", capped.peak());
        assert!((10..=50).contains(&copies), "{form:?} {copies}");
    }
}

#[test]
fn a_value_takes_the_place_of_a_null_and_a_refusal_leaves_nothing() {
    let (capped, of) = account(1 << 16);
    let (texts, arrays) = (
        three(Kind::Bytes.into(), &of),
        three(Form::Array(Kind::Bytes), &of),
    );
    let Data::Array(cells, elements) = arrays.data() else {
        panic!("no array")
    };
    let mut to = [texts.form(), arrays.form()].map(|form| Vector::new(form, 2, &of).unwrap());
    for to in &mut to {
        to.set_all_null().unwrap();
    }
    to[0].set_bytes(1, b"digits").unwrap();
    to[1]
        .set_array(1, elements, cells[1].elements, b"")
        .unwrap();
    for (to, from) in to.iter().zip([&texts, &arrays]) {
        assert_eq!(
            [0, 1].map(|row| seen(to, row)),
            ["NULL".to_owned(), seen(from, 1)]
        );
    }
    // An array whose elements end behind the last row there can be, counted in 32 bits.
    for start in [u32::MAX, u32::MAX - 1] {
        let of = Span { start, len: 2 };
        assert!(to[1].set_array(0, elements, of, b"").is_err() && to[1].is_null(0));
    }
    // A row that is not there makes no list of NULLs, and an append that is refused leaves no
    // bytes and no elements of the rows it had copied.
    for from in [&texts, &arrays] {
        let mut to = Vector::new(from.form(), 0, &of).unwrap();
        to.append(from, 0..2).unwrap();
        let before = (lies(&mut to), capped.used());
        assert!(to.set_null(2, true).is_err());
        assert_eq!(capped.used(), before.1);
        assert!(to.append(from, [1, 1, 3].into_iter()).is_err());
        assert_eq!(lies(&mut to), before.0);
    }
}

/// Every form has values and texts, so that a family's card writes none of its own.
#[test]
fn the_kit_has_a_value_of_every_form() {
    let interval = |months, days, micros| {
        Value::Interval(Interval {
            months,
            days,
            micros,
        })
    };
    let small = |digits, scale| Value::Num(Num::Small { digits, scale });
    const NESTED: &[Value] = &[Value::Text("a"), Value::Null, Value::Text("")];
    let uuid = "00010203-0405-0607-0809-0a0b0c0d0eff";
    let mut bytes: [u8; 16] = std::array::from_fn(|n| u8::try_from(n).unwrap());
    bytes[15] = 0xff;
    let rows: [(Form, &[Value], &str); 11] = [
        (
            Kind::Bool.into(),
            &[Value::Bool(true), Value::Null],
            "t NULL",
        ),
        (Kind::Int2.into(), &[Value::Int2(-7)], "-7"),
        (Kind::Int4.into(), &[Value::Int(i32::MIN)], "-2147483648"),
        (
            Kind::Int8.into(),
            &[Value::Int8(i64::MAX)],
            "9223372036854775807",
        ),
        (
            Kind::Float4.into(),
            &[Value::Float4(1.5), Value::Float4(-0.0)],
            "1.5 -0",
        ),
        (
            Kind::Float8.into(),
            &[
                Value::Float8(0.1),
                Value::Float8(f64::NAN),
                Value::Float8(-0.0),
            ],
            "0.1 NaN -0",
        ),
        (
            Kind::Numeric.into(),
            &[
                small(-5, 2),
                small(1200, 2),
                small(3, 0),
                Value::Num(Num::NegInfinity),
                Value::Big(&[1, 0xab]),
            ],
            "-0.05 12.00 3 NegInfinity big 01ab",
        ),
        (
            Kind::Interval.into(),
            &[interval(1, -2, 3)],
            "1 mons -2 days 3 us",
        ),
        (Kind::Uuid.into(), &[Value::Uuid(bytes)], uuid),
        (
            Kind::Bytes.into(),
            &[Value::Text("x"), Value::Bytes(&[0xff, 0])],
            "x \\xff00",
        ),
        (
            Form::Array(Kind::Bytes),
            &[Value::Array(NESTED), Value::Array(&[]), Value::Null],
            "{a,NULL,\"\"} {} NULL",
        ),
    ];
    let (_, of) = account(1 << 16);
    for (form, values, wanted) in rows {
        let vector = values::vector(form, values, &of).unwrap();
        let all: Vec<String> = (0..values.len())
            .map(|n| values::text(&vector, n))
            .collect();
        assert_eq!((all.join(" "), vector.form()), (wanted.to_owned(), form));
    }
    the_kit_tells_values_apart(&of);
}

/// What `array_out` of 17.11 gives for arrays of text, and that no two values are equal which
/// `psql` may print alike.
fn the_kit_tells_values_apart(of: &Arc<dyn Account>) {
    use Value::{Array, Bytes, Null, Text};
    let one = |value| {
        let form = match value {
            Array(_) => Form::Array(Kind::Bytes),
            _ => Kind::Bytes.into(),
        };
        values::vector(form, &[value], of).unwrap()
    };
    let arrays: [(&[Value], &str); 19] = [
        (&[Text("a,b")], r#"{"a,b"}"#),
        (&[Text("a"), Text("b")], "{a,b}"),
        (&[Text("NULL")], r#"{"NULL"}"#),
        (&[Text("null"), Text("Nulls")], r#"{"null",Nulls}"#),
        (&[Null], "{NULL}"),
        (&[Text("")], r#"{""}"#),
        (&[], "{}"),
        (&[Text("a\"b")], r#"{"a\"b"}"#),
        (&[Text("a\\b")], r#"{"a\\b"}"#),
        (&[Text("{")], r#"{"{"}"#),
        (&[Text("}")], r#"{"}"}"#),
        (&[Text("a b")], r#"{"a b"}"#),
        (&[Text("a\tb")], "{\"a\tb\"}"),
        (&[Text("a\nb")], "{\"a\nb\"}"),
        (&[Text("a\rb")], "{\"a\rb\"}"),
        (&[Text("a\x0bb")], "{\"a\x0bb\"}"),
        (&[Text("a\x0cb")], "{\"a\x0cb\"}"),
        (&[Text("a\u{a0}b")], "{a\u{a0}b}"),
        (&[Text("x'y;z|w"), Bytes(&[0xff])], r#"{x'y;z|w,"\\xff"}"#),
    ];
    for (n, (elements, wanted)) in arrays.into_iter().enumerate() {
        let mine = one(Array(elements));
        assert_eq!(values::text(&mine, 0), wanted);
        for (_, (others, _)) in arrays.into_iter().enumerate().filter(|(m, _)| *m != n) {
            assert_ne!(values::read(&mine, 0), values::read(&one(Array(others)), 0));
        }
    }
    // The same elements in two shapes.
    let one_of = one(Text("a"));
    let mut shapes = Vector::new(Form::Array(Kind::Bytes), 3, of).unwrap();
    for (row, shape) in [&b""[..], &[2], &[3]].into_iter().enumerate() {
        shapes
            .set_array(row, &one_of, Span { start: 0, len: 1 }, shape)
            .unwrap();
    }
    let [plain, two, three] = [0, 1, 2].map(|row| values::read(&shapes, row));
    assert!(plain != two && two != three);
    assert_eq!(
        [two, three].map(|got| got.to_string()),
        ["02={a}", "03={a}"]
    );
    for (left, right, words) in [
        (Text("NULL"), Null, "NULL"),
        (Text("\\xff"), Bytes(&[0xff]), "\\xff"),
        (
            Array(&[Text("\\xff")]),
            Array(&[Bytes(&[0xff])]),
            r#"{"\\xff"}"#,
        ),
    ] {
        let (left, right) = (one(left), one(right));
        assert_eq!([&left, &right].map(|v| values::text(v, 0)), [words; 2]);
        assert_eq!(values::read(&left, 0), values::read(&left, 0));
        assert_ne!(values::read(&left, 0), values::read(&right, 0));
    }
    // The form counts: a 7 of one type is no 7 of another.
    let seven = |form: Kind, value| values::vector(form, &[value], of).unwrap();
    let (int, short) = (
        seven(Kind::Int4, Value::Int(7)),
        seven(Kind::Int2, Value::Int2(7)),
    );
    assert_eq!(values::text(&int, 0), values::text(&short, 0));
    assert_ne!(values::read(&int, 0), values::read(&short, 0));
}
