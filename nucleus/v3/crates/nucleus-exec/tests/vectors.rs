//! V1–V5 and S1–S3, and M1 for the vectors' own buffers.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use nucleus_exec::batch::{before, bound, is_dense};
use nucleus_exec::memory::{Account, Capped};
use nucleus_exec::vector::{ArrayCell, Data, Num, Span};
use nucleus_exec::{Batch, ExecError, Kind, MAX_ROWS, Vector};

fn account(cap: usize) -> (Arc<Capped>, Arc<dyn Account>) {
    let capped = Capped::new(cap, None);
    (Arc::clone(&capped), capped)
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
        assert_eq!(capped.used(), 100 * size, "{kind:?}");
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
    // The cells and one heap, at most twice what lies in it.
    let bytes: usize = (0..300).map(|row| format!("value {row}").len()).sum();
    assert!((300 * 8 + bytes..=300 * 8 + 2 * bytes).contains(&capped.used()));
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
        assert!((len * 5..=len * 10).contains(&rows.charged()), "{len}");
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
        let (capped, of) = account(cap);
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
    let (capped, account) = account(12 * 5);
    for first in [false, true] {
        let mut all = Vector::new(Kind::Int4, 12, &account).unwrap();
        all.set_null(3, first).unwrap();
        all.set_all_null().unwrap();
        assert!((0..12).all(|row| all.is_null(row)));
        assert_eq!((all.charged(), capped.peak()), (60, 60));
    }
    Batch::new(MAX_ROWS, vec![Arc::new(one)]).unwrap();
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
    let batch = Batch::new(4, vec![Arc::clone(&column)]).unwrap();
    assert_eq!((batch.count(), batch.rows()), (4, vec![0, 1, 2, 3]));
    let some = batch.clone().select(&[1, 3]).unwrap();
    assert_eq!((some.len(), some.count(), some.rows()), (4, 2, vec![1, 3]));
    assert_eq!(some.with_columns(vec![column]).unwrap().rows(), [1, 3]);
    // A row taken out does not come back.
    assert_eq!(some.clone().select(&[3]).unwrap().rows(), [3]);
    for gone in [&[0][..], &[1, 2], &[2, 3], &[0, 1, 3]] {
        assert!(some.clone().select(gone).is_err(), "{gone:?}");
    }
    assert!(batch.clone().select(&[]).unwrap().is_empty());
    for wrong in [&[1, 1][..], &[2, 1], &[4]] {
        assert!(batch.clone().select(wrong).is_err(), "{wrong:?}");
    }
    assert!(Batch::new(5, batch.columns().to_vec()).is_err());
    assert!(Batch::new(MAX_ROWS + 1, Vec::new()).is_err());
    assert_eq!(
        (
            is_dense(&[0, 1, 2]),
            is_dense(&[0, 2]),
            bound(&[0, 2]),
            bound(&[])
        ),
        (true, false, 3, 0)
    );
    assert_eq!(before(&[1, 3, 5], 3), [1]);
}
