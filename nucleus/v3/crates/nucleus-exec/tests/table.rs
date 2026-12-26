//! T1 to T4 against a table that is a list and a loop. What 17.11 says of groups and partners,
//! for keys of every type, is in `keys.rs`.
#![allow(clippy::unwrap_used, clippy::panic)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use nucleus_exec::context::Cause;
use nucleus_exec::keys::{Direction, Keys, Side};
use nucleus_exec::memory::{Account, Capped, List};
use nucleus_exec::rows::RowStore;
use nucleus_exec::table::{HashTable, Nulls};
use nucleus_exec::vector::Span;
use nucleus_exec::{Batch, Context, ExecError, Form, Kind, Type, Vector};
use nucleus_exec_testkit::values::{self, Value};

/// A key of two columns, an int4 and a text, each NULL now and then.
type Key = (Option<i32>, Option<&'static str>);

/// Rows of few keys, so that many share one, or of many.
fn some(count: usize, keys: u64, seed: u64) -> Vec<Key> {
    let mut state = seed;
    let mut below = |end: u64| {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (z ^ (z >> 29)) % end
    };
    let texts = [None, Some(""), Some("a"), Some("a longer text than others")];
    let one = |_| {
        let key = i32::try_from(below(keys)).unwrap();
        ((key > 0).then_some(key), texts[below(4) as usize])
    };
    (0..count).map(one).collect()
}

/// The columns of these keys: the texts first, a column of no key, and the numbers.
fn columns(rows: &[Key], account: &Arc<dyn Account>) -> Vec<Arc<Vector>> {
    let texts = rows
        .iter()
        .map(|row| row.1.map_or(Value::Null, Value::Text));
    let ints = rows.iter().map(|row| row.0.map_or(Value::Null, Value::Int));
    let numbers = (0..rows.len()).map(|n| Value::Int8(n as i64));
    let of = |kind: Kind, all: Vec<Value>| Arc::new(values::vector(kind, &all, account).unwrap());
    vec![
        of(Kind::Bytes, texts.collect()),
        of(Kind::Int8, numbers.collect()),
        of(Kind::Int4, ints.collect()),
    ]
}

const AT: [usize; 2] = [2, 0];

fn table(nulls: Nulls, account: &Arc<dyn Account>) -> Result<HashTable, ExecError> {
    let forms: [Form; 3] = [Kind::Bytes.into(), Kind::Int8.into(), Kind::Int4.into()];
    let types = [23, 25].map(|oid| (Type::of(oid), Direction::ASC));
    let rows = RowStore::new(forms, account)?;
    HashTable::new(
        rows,
        Keys::new(types, account)?,
        List::of(AT, account)?,
        nulls,
        account,
    )
}

fn context() -> (Context, Arc<dyn Account>) {
    let (cx, account) = values::context(1 << 30, 1024);
    (cx, account)
}

/// The number of each row's group, and each group's first row.
fn grouped(rows: &[Key]) -> (Vec<usize>, Vec<Key>) {
    let mut groups: Vec<Key> = Vec::new();
    let number = |row: &Key| {
        let at = groups.iter().position(|group| group == row);
        at.unwrap_or_else(|| {
            groups.push(*row);
            groups.len() - 1
        })
    };
    (rows.iter().map(number).collect(), groups)
}

/// The partners of a key, the newest first.
fn partners(rows: &[Key], key: Key) -> Vec<usize> {
    let whole = key.0.is_some() && key.1.is_some();
    let all = (0..rows.len()).rev();
    all.filter(|row| whole && rows[*row] == key).collect()
}

/// What a join finds for each of these keys, whose columns stand in another order.
fn found(table: &mut HashTable, cx: &Context, keys: &[Key]) -> Vec<Vec<usize>> {
    let account = context().1;
    let mut columns = columns(keys, &account);
    columns.reverse();
    let side = Side {
        columns: &columns,
        at: &[0, 2],
    };
    let mut into = List::new(&account);
    // What was there goes.
    into.push(Some(77)).unwrap();
    table.find(cx, side, 0..keys.len(), &mut into).unwrap();
    let chain = |newest: &Option<usize>| std::iter::successors(*newest, |row| table.older(*row));
    into.iter().map(|newest| chain(newest).collect()).collect()
}

fn wanted(rows: &[Key], keys: &[Key]) -> Vec<Vec<usize>> {
    keys.iter().map(|key| partners(rows, *key)).collect()
}

/// Every key of `rows`, and one that none has.
fn asked(rows: &[Key]) -> Vec<Key> {
    let mut keys = grouped(rows).1;
    keys.extend([(Some(-1), Some("a")), (None, Some("a")), (None, None)]);
    keys
}

fn batch(rows: &[Key], account: &Arc<dyn Account>) -> Batch {
    values::batch(columns(rows, account), None).unwrap()
}

/// The numbers of the rows as they came, which each row brought with it.
fn numbers(table: &HashTable) -> Vec<i64> {
    let numbers = table.rows().columns()[1].cells::<i64>().unwrap();
    assert_eq!(numbers.len(), table.rows().len());
    numbers.to_vec()
}

#[test]
fn a_loop_over_all_rows_finds_the_same() {
    for (count, keys) in [(1, 1), (300, 4), (900, 40), (1500, 3000)] {
        let rows = some(count, keys, keys);
        let (numbers_of, groups) = grouped(&rows);
        for size in [1, 7, 1024] {
            let (cx, account) = context();
            let mut groups_of = table(Nulls::Same, &account).unwrap();
            let mut side = table(Nulls::Never, &account).unwrap();
            let mut into = List::new(&account);
            let all = columns(&rows, &account);
            for from in (0..count).step_by(size) {
                let end = count.min(from + size);
                groups_of.group(&cx, &all, from..end, &mut into).unwrap();
                assert_eq!(into.to_vec(), numbers_of[from..end]);
                let part = batch(&rows[from..end], &account);
                let added = side.add(&cx, &part).unwrap();
                assert_eq!(added, from..end);
            }
            let first = |group: &Key| rows.iter().position(|row| row == group).unwrap() as i64;
            let first: Vec<i64> = groups.iter().map(first).collect();
            assert_eq!(numbers(&groups_of), first);
            let keys = asked(&rows);
            assert_eq!(found(&mut side, &cx, &keys), wanted(&rows, &keys));
        }
    }
}

/// A constant's one cell is the key of every row.
#[test]
fn a_constant_finds_as_a_column_does() {
    let (cx, account) = context();
    let mut side = table(Nulls::Never, &account).unwrap();
    let rows = [(Some(1), Some("a")), (Some(2), Some("a"))];
    side.add(&cx, &batch(&rows, &account)).unwrap();
    let constant = |kind, value| {
        let one = values::vector(kind, &[value], &account).unwrap();
        one.into_constant().unwrap()
    };
    let columns = [
        constant(Kind::Int4, Value::Int(2)),
        constant(Kind::Bytes, Value::Text("a")),
    ];
    let probe = Side {
        columns: &columns,
        at: &[0, 1],
    };
    let mut into = List::new(&account);
    side.find(&cx, probe, 5..8, &mut into).unwrap();
    assert_eq!(into.to_vec(), [Some(1); 3]);
}

/// Some of a batch's rows, as a filter leaves them, each with its own key's rows (C-4-1b-F1).
#[test]
fn some_rows_of_a_batch_find_their_own() {
    let (cx, account) = context();
    let rows: Vec<Key> = (0..9).map(|n| (Some(n), Some("a"))).collect();
    let mut side = table(Nulls::Never, &account).unwrap();
    side.add(&cx, &batch(&rows, &account)).unwrap();
    let columns = columns(&rows, &account);
    let probe = Side {
        columns: &columns,
        at: &AT,
    };
    let (some, mut into) = ([1, 4, 5, 8], List::new(&account));
    side.find(&cx, probe, some.into_iter(), &mut into).unwrap();
    assert_eq!(into.to_vec(), some.map(Some));
    let mut groups = table(Nulls::Same, &account).unwrap();
    let mut of = List::new(&account);
    groups
        .group(&cx, &columns, some.into_iter(), &mut of)
        .unwrap();
    groups
        .group(&cx, &columns, [5, 8, 0].into_iter(), &mut of)
        .unwrap();
    assert_eq!(of.to_vec(), [2, 3, 4]);
    assert_eq!(numbers(&groups), [1, 4, 5, 8, 0]);
}

/// An account that refuses `most` charges, from its `left`-th on.
#[derive(Debug)]
struct Turn {
    below: Arc<Capped>,
    left: AtomicUsize,
    most: AtomicUsize,
}

impl Account for Turn {
    fn charge(&self, bytes: usize) -> Result<(), ExecError> {
        let left = self.left.load(Relaxed);
        if left > 0 {
            self.left.store(left - 1, Relaxed);
        } else if self.most.load(Relaxed) > 0 {
            self.most.fetch_sub(1, Relaxed);
            return Err(ExecError::OutOfMemory { wanted: bytes });
        }
        self.below.charge(bytes)
    }

    fn credit(&self, bytes: usize) {
        self.below.credit(bytes);
    }
}

/// T1: whichever charge is refused, one alone, two in a row or all from there on, the batch is
/// there whole or not at all, and its groups with it; it can be added again.
#[test]
fn a_batch_that_is_refused_leaves_no_row() {
    let rows = some(120, 30, 3);
    let (numbers_of, _) = grouped(&rows);
    let (mut refused, mut managed) = (0, 0);
    for (nulls, most) in [Nulls::Same, Nulls::Never]
        .into_iter()
        .flat_map(|nulls| [1, 2, usize::MAX].map(|most| (nulls, most)))
    {
        for at in 0.. {
            let turn = Arc::new(Turn {
                below: Capped::new(1 << 30, None),
                left: AtomicUsize::new(0),
                most: AtomicUsize::new(0),
            });
            let of: Arc<dyn Account> = Arc::<Turn>::clone(&turn);
            let (cx, account) = context();
            let mut table = table(nulls, &of).unwrap();
            let all = columns(&rows, &account);
            let whole = batch(&rows, &account);
            let mut into = List::new(&account);
            let mut add = |table: &mut HashTable, from: usize, end: usize| {
                if nulls == Nulls::Same {
                    table.group(&cx, &all, from..end, &mut into)?;
                    assert_eq!(into.to_vec(), numbers_of[from..end]);
                    return Ok(());
                }
                table.add(&cx, &whole.part(from, end - from)).map(|_| ())
            };
            add(&mut table, 0, 12).unwrap();
            let before = numbers(&table);
            turn.left.store(at, Relaxed);
            turn.most.store(most, Relaxed);
            let done = add(&mut table, 12, 120);
            let met = turn.most.swap(0, Relaxed) < most;
            if let Err(error) = &done {
                assert!(matches!(error, ExecError::OutOfMemory { .. }), "{error}");
                assert_eq!(numbers(&table), before, "refused at charge {at}");
                refused += 1;
                // First another batch, which would meet what was left behind.
                add(&mut table, 0, 12).unwrap();
                if nulls == Nulls::Same {
                    assert_eq!(numbers(&table), before);
                } else {
                    table.truncate(12);
                }
                add(&mut table, 12, 120).unwrap();
            }
            managed += usize::from(met && done.is_ok());
            if nulls == Nulls::Never {
                let keys = asked(&rows);
                assert_eq!(found(&mut table, &cx, &keys), wanted(&rows, &keys));
            }
            drop(table);
            assert_eq!(turn.below.used(), 0);
            if !met {
                break;
            }
        }
    }
    assert!(refused > 60, "{refused}");
    // More places for the hashes, and a second try for less.
    assert!(managed > 10, "{managed}");
}

/// Rows that are dropped leave the table as if they had never come.
#[test]
fn dropped_rows_are_forgotten() {
    for (keys, seed) in [(3, 1), (50, 2), (4000, 3)] {
        let rows = some(600, keys, seed);
        let (cx, account) = context();
        let all = columns(&rows, &account);
        let whole = batch(&rows, &account);
        for len in [0, 1, 299, 300, 599, 600, 700] {
            let mut side = table(Nulls::Never, &account).unwrap();
            side.add(&cx, &whole).unwrap();
            side.truncate(len);
            let left = &rows[..len.min(600)];
            let asked = asked(&rows);
            assert_eq!(found(&mut side, &cx, &asked), wanted(left, &asked));
            side.add(&cx, &whole).unwrap();
            let both = [left, &rows].concat();
            assert_eq!(found(&mut side, &cx, &asked), wanted(&both, &asked));

            let mut groups = table(Nulls::Same, &account).unwrap();
            let mut into = List::new(&account);
            groups.group(&cx, &all, 0..600, &mut into).unwrap();
            groups.truncate(len);
            let (_, mut first) = grouped(&rows);
            first.truncate(len);
            let (numbers_of, _) = grouped(&[&first[..], &rows].concat());
            groups.group(&cx, &all, 0..600, &mut into).unwrap();
            assert_eq!(into.to_vec(), numbers_of[first.len()..]);
        }
    }
}

/// Arrays that differ by their lower bound alone: all have one hash.
fn one_hash(lows: std::ops::Range<i32>, account: &Arc<dyn Account>) -> Batch {
    let form = Form::Array(Kind::Int4);
    let mut arrays = Vector::new(form, lows.len(), account).unwrap();
    let element = values::vector(Kind::Int4, &[Value::Int(7)], account).unwrap();
    for (row, low) in lows.enumerate() {
        let shape = [1_i32.to_le_bytes(), low.to_le_bytes()].concat();
        let of = Span { start: 0, len: 1 };
        arrays.set_array(row, &element, of, &shape).unwrap();
    }
    values::batch(vec![Arc::new(arrays)], None).unwrap()
}

fn by_array(nulls: Nulls, account: &Arc<dyn Account>) -> HashTable {
    let rows = RowStore::new([Form::Array(Kind::Int4)], account).unwrap();
    let keys = Keys::new([(Type::of(1007), Direction::ASC)], account).unwrap();
    let at = List::of([0], account).unwrap();
    HashTable::new(rows, keys, at, nulls, account).unwrap()
}

/// T2 for keys that have one hash: each is found, and the walk along them is one that a cancel
/// ends. What was in the middle of a change is not used again before it is cleared.
#[test]
fn keys_of_one_hash_are_told_apart_and_the_walk_can_be_canceled() {
    let (cx, account) = context();
    let few = one_hash(0..200, &account);
    let mut side = by_array(Nulls::Never, &account);
    side.add(&cx, &few).unwrap();
    side.add(&cx, &few).unwrap();
    let mut into = List::new(&account);
    let probe = Side {
        columns: few.columns(),
        at: &[0],
    };
    side.find(&cx, probe, 0..200, &mut into).unwrap();
    for (row, newest) in into.iter().enumerate() {
        assert_eq!(*newest, Some(200 + row));
        assert_eq!(side.older(200 + row), Some(row));
        assert_eq!(side.older(row), None);
    }

    let many = [0..1000, 1000..2000, 2000..3000].map(|lows| one_hash(lows, &account));
    let probe = Side {
        columns: many[0].columns(),
        at: &[0],
    };
    side.clear();
    let add = |side: &mut HashTable, cx: &Context| {
        many.iter()
            .try_for_each(|part| side.add(cx, part).map(|_| ()))
    };
    add(&mut side, &cx).unwrap();
    let mut groups = by_array(Nulls::Same, &account);
    let mut of = List::new(&account);
    cx.interrupt.set(Cause::Request);
    let canceled = |error: &ExecError| matches!(error, ExecError::Canceled(_));
    // The oldest is the last in the chain. To look for it changes nothing.
    let found = side.find(&cx, probe, 0..1, &mut into);
    assert!(canceled(&found.unwrap_err()));
    let mut parts = many.iter();
    let grouped = parts.try_for_each(|part| groups.group(&cx, part.columns(), 0..1000, &mut of));
    assert!(canceled(&grouped.unwrap_err()));
    side.clear();
    assert!(canceled(&add(&mut side, &cx).unwrap_err()));

    let (cx, _) = context();
    for error in [
        side.add(&cx, &few).unwrap_err(),
        side.find(&cx, probe, 0..1, &mut into).unwrap_err(),
        groups.group(&cx, few.columns(), 0..1, &mut of).unwrap_err(),
    ] {
        assert!(matches!(error, ExecError::Internal(_)), "{error}");
    }
    side.clear();
    groups.clear();
    assert_eq!(side.add(&cx, &few).unwrap(), 0..200);
    groups.group(&cx, few.columns(), 0..200, &mut of).unwrap();
    assert_eq!(of.to_vec(), (0..200).collect::<Vec<_>>());
}

/// T2 for a key that many rows share, and for many keys: no walk is so long that it looks at
/// the cancel, which is there all the time.
#[test]
fn no_walk_is_long_for_rows_of_one_key_or_of_many() {
    const ROWS: usize = 30_000;
    for many in [false, true] {
        let (cx, account) = context();
        cx.interrupt.set(Cause::Request);
        let one = |n: usize| (Some(if many { n as i32 } else { 1 }), Some("a"));
        let rows: Vec<Key> = (0..ROWS).map(one).collect();
        let mut side = table(Nulls::Never, &account).unwrap();
        // One row first: the places it gets are far too few for the others.
        side.add(&cx, &batch(&rows[..1], &account)).unwrap();
        for part in rows[1..].chunks(1000) {
            side.add(&cx, &batch(part, &account)).unwrap();
        }
        let keys = [one(5), one(ROWS - 1), (Some(-1), Some("a"))];
        assert_eq!(found(&mut side, &cx, &keys), wanted(&rows, &keys));
    }
}

/// What a table keeps between two runs is what it had room for, and it asks for none again.
#[test]
fn a_table_that_is_cleared_is_a_new_one() {
    let rows = some(500, 60, 9);
    let below = Capped::new(1 << 30, None);
    let turn = Arc::new(Turn {
        below: Arc::clone(&below),
        left: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
    });
    let of: Arc<dyn Account> = Arc::<Turn>::clone(&turn);
    let (cx, account) = context();
    let mut side = table(Nulls::Never, &of).unwrap();
    let all = batch(&rows, &account);
    let keys = asked(&rows);
    side.add(&cx, &all).unwrap();
    assert_eq!(found(&mut side, &cx, &keys), wanted(&rows, &keys));
    let held = below.used();
    turn.most.store(usize::MAX, Relaxed);
    side.clear();
    assert!(side.rows().is_empty());
    assert_eq!(found(&mut side, &cx, &keys), vec![vec![]; keys.len()]);
    side.add(&cx, &all).unwrap();
    assert_eq!(found(&mut side, &cx, &keys), wanted(&rows, &keys));
    assert_eq!(below.used(), held);
}

/// T1: when there is memory for the rows and only more places for the hashes are refused, the
/// batch is added, and found along longer chains.
#[test]
fn more_places_are_only_a_wish() {
    const ROWS: usize = 900;
    let turn = Arc::new(Turn {
        below: Capped::new(1 << 30, None),
        left: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
    });
    let of: Arc<dyn Account> = Arc::<Turn>::clone(&turn);
    let (cx, account) = context();
    let mut side = table(Nulls::Never, &of).unwrap();
    // Room for the rows, one by one, and for their hashes at once, but places for one key.
    let one_key = vec![(Some(1), Some("a")); ROWS];
    for row in &one_key {
        side.add(&cx, &batch(&[*row], &account)).unwrap();
    }
    found(&mut side, &cx, &one_key);
    side.clear();
    let rows: Vec<Key> = (0..ROWS).map(|n| (Some(n as i32), Some("a"))).collect();
    let all = batch(&rows, &account);
    turn.most.store(usize::MAX, Relaxed);
    side.add(&cx, &all).unwrap();
    assert!(turn.most.load(Relaxed) < usize::MAX, "nothing was refused");
    assert_eq!(found(&mut side, &cx, &rows), wanted(&rows, &rows));
}

#[test]
fn what_is_broken() {
    let (cx, account) = context();
    let rows = [(Some(1), Some("a"))];
    let mut store = RowStore::new([Kind::Int4.into()], &account).unwrap();
    store.add_nulls(1).unwrap();
    let keys = Keys::new([(Type::of(23), Direction::ASC)], &account).unwrap();
    let at = List::of([0], &account).unwrap();
    let refused = HashTable::new(store, keys, at, Nulls::Same, &account).unwrap_err();
    assert!(matches!(refused, ExecError::Internal(_)), "{refused}");
    let mut side = table(Nulls::Never, &account).unwrap();
    let mut into = List::new(&account);
    let refused = side.group(&cx, &columns(&rows, &account), 0..1, &mut into);
    assert!(matches!(refused, Err(ExecError::Internal(_))));
    assert_eq!(side.older(0), None);
}
