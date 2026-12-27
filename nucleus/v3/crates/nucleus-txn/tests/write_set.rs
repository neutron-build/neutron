//! The write set (docs/C-T0-txn-protocol.md §2.1) against a model that is written from v7.8
//! §2.1's text and shares nothing with the code: it keeps every change and works each answer out
//! of all of them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use nucleus_mem::{Account, Capped};
use nucleus_store::page::k_max;
use nucleus_store::wal::{Body, Op, RECORD_HEADER_LEN, Record, TxnId, encode, max_record_len};
use nucleus_txn::write_set::{At, Change, Data, Exclusive, Limits, Merge, Own, Row, WriteSet};
use nucleus_txn::{Seq, TreeId, TxnError};
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

const PAGE: usize = 8192;
/// More than any test here needs.
const WIDE: Limits = Limits {
    page_size: PAGE,
    rows: 1 << 20,
    bytes: 1 << 24,
    record: 1 << 24,
};

fn account(cap: usize) -> (Arc<Capped>, Arc<dyn Account>) {
    let capped = Capped::new(cap, None);
    (Arc::clone(&capped), capped)
}

fn new(limits: Limits) -> WriteSet {
    WriteSet::new(limits, &account(usize::MAX).1).unwrap()
}

fn write(value: &[u8]) -> Change<'_> {
    Change::Write {
        value,
        key_changed: false,
    }
}

// ---- The model.

#[derive(Debug, Clone, PartialEq)]
enum Did {
    Write(Vec<u8>, bool),
    Delete(bool),
    Lock(Exclusive),
}

impl Did {
    fn change(&self) -> Change<'_> {
        match self {
            Did::Write(value, key_changed) => Change::Write {
                value,
                key_changed: *key_changed,
            },
            Did::Delete(moved) => Change::Delete { moved: *moved },
            Did::Lock(mode) => Change::Lock(*mode),
        }
    }
}

/// A layer as v7.8 §2.1 writes it: a value with `key_changed`, a delete with `moved`, or none.
#[derive(Debug, Clone, PartialEq)]
struct Told {
    seq: Seq,
    data_seq: Seq,
    lock: Exclusive,
    write: Option<(Vec<u8>, bool)>,
    delete: Option<bool>,
}

#[derive(Debug, Clone)]
struct Event {
    /// The seq of the layer it went to.
    layer: Seq,
    tree: TreeId,
    key: Vec<u8>,
    at: At,
    did: Did,
}

#[derive(Debug, Clone, Default)]
struct Model(Vec<Event>);

impl Model {
    fn layers(&self, tree: TreeId, key: &[u8]) -> Vec<Told> {
        let mut layers: Vec<Told> = Vec::new();
        for event in self.0.iter().filter(|e| e.tree == tree && e.key == key) {
            let last = layers.last().cloned();
            let held = last.as_ref().map(|layer| layer.lock);
            let mut layer = Told {
                seq: event.at.seq.max(last.as_ref().map_or(0, |layer| layer.seq)),
                data_seq: event.at.data_seq,
                lock: Exclusive::NoKeyUpdate,
                write: None,
                delete: None,
            };
            match &event.did {
                Did::Write(value, changed) => {
                    let any = layers.iter().any(|l| matches!(l.write, Some((_, true))));
                    let deleted = last.as_ref().is_some_and(|l| l.delete.is_some());
                    let changed = any || deleted || *changed;
                    layer.write = Some((value.clone(), changed));
                    if changed {
                        layer.lock = Exclusive::Update;
                    }
                }
                Did::Delete(moved) => {
                    layer.delete = Some(*moved);
                    layer.lock = Exclusive::Update;
                }
                Did::Lock(mode) => {
                    layer.lock = *mode;
                    layer.data_seq = last.as_ref().map_or(0, |l| l.data_seq);
                    layer.write = last.as_ref().and_then(|l| l.write.clone());
                    layer.delete = last.as_ref().and_then(|l| l.delete);
                }
            }
            layer.lock = layer.lock.max(held.unwrap_or(layer.lock));
            if last.is_some_and(|last| last.seq == layer.seq) {
                layers.pop();
            }
            layers.push(layer);
        }
        layers
    }

    fn change(&mut self, tree: TreeId, key: &[u8], at: At, did: Did) {
        let top = self.layers(tree, key).last().map_or(0, |layer| layer.seq);
        self.0.push(Event {
            layer: at.seq.max(top),
            tree,
            key: key.to_vec(),
            at,
            did,
        });
    }

    fn rollback_to(&mut self, s: Seq) {
        self.0.retain(|event| event.layer < s);
    }

    fn keys(&self) -> Vec<(TreeId, Vec<u8>)> {
        let mut keys: Vec<_> = self.0.iter().map(|e| (e.tree, e.key.clone())).collect();
        keys.sort();
        keys.dedup();
        keys
    }

    /// `None` for nothing, `Some(None)` for a delete.
    fn get(&self, tree: TreeId, key: &[u8], seq0: Seq) -> Option<Option<Vec<u8>>> {
        let layers = self.layers(tree, key);
        let seen = layers.into_iter().rfind(|layer| layer.seq < seq0)?;
        match (seen.write, seen.delete) {
            (Some((value, _)), _) => Some(Some(value)),
            (None, Some(_)) => Some(None),
            (None, None) => None,
        }
    }
}

fn seen(own: Own<'_>) -> Option<Option<Vec<u8>>> {
    match own {
        Own::Value(value) => Some(Some(value.to_vec())),
        Own::Deleted => Some(None),
        Own::Nothing => None,
    }
}

/// What the set answers of a key: always `Ok` today (C-10), so an `Err` is a failure of the test.
fn got(set: &WriteSet, tree: TreeId, key: &[u8], seq0: Seq) -> Option<Option<Vec<u8>>> {
    match set.get(tree, key, seq0) {
        Ok(own) => seen(own),
        Err(e) => panic!("an own read failed where nothing can: {e}"),
    }
}

fn told(set: &WriteSet, tree: TreeId, key: &[u8]) -> Vec<Told> {
    let told = |layer: &nucleus_txn::write_set::Layer| Told {
        seq: layer.seq,
        data_seq: layer.data_seq,
        lock: layer.lock,
        write: match &layer.data {
            Data::Write { value, key_changed } => Some((value.to_vec(), *key_changed)),
            _ => None,
        },
        delete: match &layer.data {
            Data::Delete { moved } => Some(*moved),
            _ => None,
        },
    };
    set.layers(tree, key).map(told).collect()
}

/// The set's own ops as the store encodes them.
fn encoded(set: &WriteSet) -> u64 {
    let ops: Vec<Op<'_>> = set.ops().collect();
    let txn = TxnId { boot: 1, n: 1 };
    let body = Body::Commit { commit_ts: 9, ops };
    encode(&Record { txn, body }).unwrap().len() as u64
}

/// Everything the set can be asked, against the model.
fn same(set: &WriteSet, model: &Model, last: Seq) {
    let keys = model.keys();
    let mut ops = Vec::new();
    for (tree, key) in &keys {
        let layers = model.layers(*tree, key);
        assert_eq!(told(set, *tree, key), layers);
        for seq0 in 0..=last + 1 {
            assert_eq!(
                got(set, *tree, key, seq0),
                model.get(*tree, key, seq0),
                "{tree} {key:?} at {seq0}"
            );
        }
        let top = layers.last().unwrap().clone();
        let op = match (top.write, top.delete) {
            (Some((value, changed)), _) => Some((Some(value), changed)),
            (None, Some(moved)) => Some((None, moved)),
            (None, None) => None,
        };
        ops.extend(op.map(|(value, flag)| (*tree, key.clone(), value, flag)));
    }
    let got = set.ops().map(|op| match op {
        Op::Put {
            tree_id,
            key,
            key_changed,
            value,
            before: None,
        } => (tree_id, key.to_vec(), Some(value.to_vec()), key_changed),
        Op::Delete {
            tree_id,
            key,
            moved,
            revert: false,
            before: None,
        } => (tree_id, key.to_vec(), None, moved),
        other => panic!("{other:?}"),
    });
    let got: Vec<_> = got.collect();
    assert_eq!(got, ops);
    assert_eq!(set.record_len(), encoded(set));
    let some = !keys.is_empty();
    assert!(!some || set.record_len() <= set.bytes() as u64);
    for tree in 0..3 {
        for seq0 in [0, last / 2, last, last + 1] {
            let all = set.range(tree, (Bound::Unbounded, Bound::Unbounded), seq0);
            let all: Vec<_> = all
                .map(|row| {
                    let (key, own) =
                        row.unwrap_or_else(|e| panic!("an own read failed where nothing can: {e}"));
                    (key.to_vec(), seen(own))
                })
                .collect();
            let of = keys.iter().filter(|(t, _)| *t == tree);
            let wanted = of.filter_map(|(t, k)| Some((k.clone(), Some(model.get(*t, k, seq0)?))));
            assert_eq!(all, wanted.collect::<Vec<_>>());
        }
    }
}

// ---- Generated runs.

#[derive(Debug, Clone)]
enum Step {
    /// A change by the statement; `later` when a trigger that ran within it, at a later command,
    /// makes it, and `attempt` when it is an attempt with a command of its own.
    Change {
        tree: TreeId,
        key: Vec<u8>,
        did: Did,
        later: bool,
        attempt: bool,
    },
    Statement,
    Rollback(prop::sample::Index),
}

fn key() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(prop::sample::select(vec![0_u8, 1, 255]), 0..3)
}

fn did() -> impl Strategy<Value = Did> {
    let mode = prop::sample::select(vec![Exclusive::NoKeyUpdate, Exclusive::Update]);
    prop_oneof![
        4 => (prop::collection::vec(any::<u8>(), 0..40), prop::bool::weighted(0.2))
            .prop_map(|(value, changed)| Did::Write(value, changed)),
        2 => prop::bool::weighted(0.3).prop_map(Did::Delete),
        2 => mode.prop_map(Did::Lock),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        8 => (0..3_u64, key(), did(), prop::bool::weighted(0.2), prop::bool::weighted(0.1))
            .prop_map(|(tree, key, did, later, attempt)| Step::Change { tree, key, did, later, attempt }),
        4 => Just(Step::Statement),
        1 => any::<prop::sample::Index>().prop_map(Step::Rollback),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 400, failure_persistence: None, rng_seed: RngSeed::Fixed(0xB1C0_0002), ..ProptestConfig::default() })]

    /// Any run gives what the text says, whatever the account and the limits refuse on the way:
    /// a refused change has changed nothing.
    #[test]
    fn a_run_is_as_the_text_says(
        steps in prop::collection::vec(step(), 1..60),
        cap in prop_oneof![3 => Just(usize::MAX), 1 => 500..20_000_usize],
        rows in prop_oneof![3 => Just(1 << 20), 1 => 1..12_usize],
        bytes in prop_oneof![3 => Just(1 << 24), 1 => 2_000..20_000_usize],
    ) {
        let (capped, of) = account(cap);
        let mut set = WriteSet::new(Limits { rows, bytes, ..WIDE }, &of).unwrap();
        let mut model = Model::default();
        // `last` is the newest command, `now` the statement's: a trigger may have run since.
        let (mut last, mut now): (Seq, Seq) = (1, 1);
        for step in steps {
            match step {
                Step::Statement => {
                    last += 1;
                    now = last;
                }
                Step::Rollback(to) => {
                    let s = 1 + to.index(last as usize) as Seq;
                    set.rollback_to(s);
                    model.rollback_to(s);
                    last += 1;
                    now = last;
                }
                Step::Change { tree, key, did, later, attempt } => {
                    if later || attempt {
                        last += 1;
                    }
                    let at = match (later, attempt) {
                        (true, _) => At::command(last),
                        (_, true) => At { seq: last, data_seq: now },
                        _ => At::command(now),
                    };
                    let before = (set.bytes(), set.rows(), set.record_len());
                    match set.change(tree, &key, at, did.change()) {
                        Ok(()) => model.change(tree, &key, at, did),
                        Err(error) => {
                            let small = cap < usize::MAX || rows < 1 << 20 || bytes < 1 << 24;
                            prop_assert!(small && matches!(error.sqlstate(), "53200" | "0A000"));
                            prop_assert_eq!((set.bytes(), set.rows(), set.record_len()), before);
                        }
                    }
                }
            }
            prop_assert!(set.bytes() <= capped.used().min(bytes) && set.rows() <= rows);
        }
        same(&set, &model, last);
        // Its counts hang on what is there, not on the way there.
        let mut again = new(WIDE);
        for event in &model.0 {
            again.change(event.tree, &event.key, event.at, event.did.change()).unwrap();
        }
        let counts = |set: &WriteSet| (set.bytes(), set.rows(), set.record_len());
        prop_assert_eq!(counts(&set), counts(&again));
        set.rollback_to(1);
        prop_assert_eq!(counts(&set), counts(&new(WIDE)));
        drop(set);
        prop_assert_eq!(capped.used(), 0);
    }

    /// Own rows over committed ones, within bounds, as a map with both in it gives them; and
    /// the first error of either side is the last thing given (card B-1c-A, C-10; mutant
    /// OWN-ERROR-LOST). The rows before an own error are those up to the own row before it, and
    /// the rows before a committed error those up to the committed row before it: an error
    /// stands for a row of unknown key, and goes through as soon as it is at the head of its
    /// side. Of two errors, the committed one comes first when the own row before the own
    /// error has the greater key: the own error is then still behind that row when the
    /// committed error stands at its head. Otherwise the own side's comes first, as it does
    /// when both stand at the head at once.
    #[test]
    fn a_merged_scan_is_the_map_of_both(
        own in prop::collection::btree_map(key(), prop::option::of(any::<[u8; 2]>()), 0..9),
        committed in prop::collection::btree_map(key(), any::<[u8; 1]>(), 0..9),
        low in bound(),
        high in bound(),
        fails in prop::option::weighted(0.4, any::<prop::sample::Index>()),
        own_fails in prop::option::weighted(0.4, any::<prop::sample::Index>()),
    ) {
        let mut set = new(WIDE);
        let mut wanted: BTreeMap<Vec<u8>, Vec<u8>> =
            committed.iter().map(|(k, v)| (k.clone(), v.to_vec())).collect();
        for (key, value) in &own {
            let did = value.map_or(Did::Delete(false), |value| Did::Write(value.to_vec(), false));
            set.change(1, key, At::command(1), did.change()).unwrap();
            match value {
                Some(value) => wanted.insert(key.clone(), value.to_vec()),
                None => wanted.remove(key),
            };
        }
        // What a later command wrote is not seen, nor another tree's.
        set.change(1, b"\x01", At::command(2), write(b"later")).unwrap();
        set.change(2, b"\x01", At::command(1), write(b"another")).unwrap();
        let above = |key: &[u8]| match &low {
            Bound::Unbounded => true,
            Bound::Included(low) => key >= &low[..],
            Bound::Excluded(low) => key > &low[..],
        };
        let below = |key: &[u8]| match &high {
            Bound::Unbounded => true,
            Bound::Included(high) => key <= &high[..],
            Bound::Excluded(high) => key < &high[..],
        };
        let inside = |key: &[u8]| above(key) && below(key);
        let slices = |bound: &Bound<Vec<u8>>| bound.clone();
        let (l, h) = (slices(&low), slices(&high));
        let range = (l.as_ref().map(|k| &k[..]), h.as_ref().map(|k| &k[..]));
        let wanted: Vec<_> = wanted.into_iter().filter(|(k, _)| inside(k)).collect();
        let mut rows: Vec<Result<Pair, &str>> = committed
            .iter()
            .filter(|(k, _)| inside(k))
            .map(|(k, v)| Ok((k.clone(), v.to_vec())))
            .collect();
        // Each error goes anywhere in its side: before the first row, between two, after the last.
        let fails = fails.map(|at| at.index(rows.len() + 1));
        // How many of `wanted` stand up to a key.
        let before = |key: &Vec<u8>| {
            wanted
                .iter()
                .filter(|(k, _)| k.as_slice() <= key.as_slice())
                .count()
        };
        // The key of the committed row before the committed error (none if it comes first), and
        // how many of `wanted` stand before that error: those up to that row.
        let (mut key_committed, mut before_committed) = (None, usize::MAX);
        if let Some(at) = fails {
            key_committed = at
                .checked_sub(1)
                .and_then(|last| rows.get(last))
                .and_then(|row| row.as_ref().ok())
                .map(|(key, _)| key.clone());
            before_committed = key_committed.as_ref().map_or(0, before);
            rows.insert(at, Err("broken"));
        }
        // The own side's rows in the range, in their order, and where its error goes: the key
        // of the own row before it, and how many of `wanted` stand before it.
        let own_in: Vec<&Vec<u8>> = own.keys().filter(|k| inside(k)).collect();
        let own_fails = own_fails.map(|at| at.index(own_in.len() + 1));
        let (mut key_own, mut before_own) = (None, usize::MAX);
        if let Some(at) = own_fails {
            key_own = at
                .checked_sub(1)
                .and_then(|last| own_in.get(last))
                .map(|key| (*key).clone());
            before_own = key_own.as_ref().map_or(0, before);
        }
        // Of two errors, the own one unless the row before it is above the committed row before
        // the committed one; with no row before the own error, the own one.
        let (broken_at, which) = match (own_fails, fails) {
            (None, None) => (wanted.len(), None),
            (Some(_), None) => (before_own, Some("own")),
            (None, Some(_)) => (before_committed, Some("broken")),
            (Some(_), Some(_)) => {
                let own_first = key_own.as_ref().is_none_or(|own_key| {
                    key_committed
                        .as_ref()
                        .is_some_and(|key| own_key <= key)
                });
                if own_first {
                    (before_own, Some("own"))
                } else {
                    (before_committed, Some("broken"))
                }
            }
        };
        // An own read answers `Ok` today (C-10): the only error of the own side is the test's.
        let own_side = set.range(1, range, 2).map(|row| match row {
            Ok(row) => Ok(row),
            Err(e) => panic!("an own read failed where nothing can: {e}"),
        });
        let mut merge = Merge::new(Failing::new(own_side, own_fails), rows.into_iter());
        let mut got = Vec::new();
        let mut broken = None;
        for row in &mut merge {
            match row {
                Ok(Row::Own(k, v)) => got.push((k.to_vec(), v.to_vec())),
                Ok(Row::Committed(k, v)) => got.push((k, v)),
                Err(e) => {
                    broken = Some(e);
                    break;
                }
            }
        }
        prop_assert_eq!(broken, which);
        prop_assert!(merge.next().is_none(), "a row came after the error");
        prop_assert_eq!(
            got.as_slice(),
            &wanted[..broken_at],
            "the rows before the error (own error after {}, committed after {})",
            before_own,
            before_committed
        );
    }
}

type Pair = (Vec<u8>, Vec<u8>);

/// One side of a [`Merge`], with an error put in at `at`: the rows before it, the error, and
/// the rows after it, which a correct merge never asks for.
struct Failing<I> {
    rows: I,
    at: Option<usize>,
    seen: usize,
}

impl<I> Failing<I> {
    fn new(rows: I, at: Option<usize>) -> Self {
        Failing { rows, at, seen: 0 }
    }
}

impl<I, T> Iterator for Failing<I>
where
    I: Iterator<Item = Result<T, &'static str>>,
{
    type Item = Result<T, &'static str>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.at == Some(self.seen) {
            self.at = None;
            self.seen += 1;
            return Some(Err("own"));
        }
        self.seen += 1;
        self.rows.next()
    }
}

fn bound() -> impl Strategy<Value = Bound<Vec<u8>>> {
    prop_oneof![
        Just(Bound::Unbounded),
        key().prop_map(Bound::Included),
        key().prop_map(Bound::Excluded),
    ]
}

// ---- Tables, each with the rule it is of.

const LOW: Exclusive = Exclusive::NoKeyUpdate;
const HIGH: Exclusive = Exclusive::Update;

/// One key's changes, each by a command of its own, and the top layer after them.
fn top(changes: &[Change<'_>]) -> (Data, Exclusive, Seq) {
    let mut set = new(WIDE);
    for (seq, change) in (1..).zip(changes) {
        set.change(1, b"k", At::command(seq), *change).unwrap();
    }
    let top = set.layers(1, b"k").next_back().unwrap();
    (top.data.clone(), top.lock, top.data_seq)
}

#[test]
fn what_a_change_makes_of_a_layer() {
    let changed = |value| Change::Write {
        value,
        key_changed: true,
    };
    let made = |value: &[u8], key_changed| Data::Write {
        value: value.into(),
        key_changed,
    };
    let delete = Change::Delete { moved: false };
    let gone = Data::Delete { moved: false };
    for (changes, wanted) in [
        (&[write(b"a")][..], (made(b"a", false), LOW, 1)),
        (&[changed(b"a")], (made(b"a", true), HIGH, 1)),
        // Sticky, also through a lock.
        (&[changed(b"a"), write(b"b")], (made(b"b", true), HIGH, 2)),
        (
            &[changed(b"a"), Change::Lock(LOW), write(b"b")],
            (made(b"b", true), HIGH, 3),
        ),
        // A delete and a new row are a changed key, even of one that this transaction made.
        (
            &[write(b"a"), delete, write(b"b")],
            (made(b"b", true), HIGH, 3),
        ),
        (&[delete, Change::Lock(LOW)], (gone, HIGH, 1)),
        (
            &[Change::Delete { moved: true }],
            (Data::Delete { moved: true }, HIGH, 1),
        ),
        // A lock alone, then a write: the mode is kept.
        (&[Change::Lock(LOW)], (Data::Absent, LOW, 0)),
        (
            &[Change::Lock(HIGH), write(b"a")],
            (made(b"a", false), HIGH, 2),
        ),
        // A lock never replaces data.
        (
            &[write(b"a"), Change::Lock(HIGH)],
            (made(b"a", false), HIGH, 1),
        ),
        (
            &[write(b"a"), Change::Lock(LOW)],
            (made(b"a", false), LOW, 1),
        ),
    ] {
        assert_eq!(top(changes), wanted, "{changes:?}");
    }
}

/// I-HALLOWEEN: an update that meets its own new rows would go on for ever.
#[test]
fn a_statement_never_sees_its_own_writes() {
    let mut set = new(WIDE);
    set.change(1, b"a", At::command(3), write(b"three"))
        .unwrap();
    set.change(1, b"a", At::command(5), write(b"five")).unwrap();
    set.change(1, b"b", At::command(5), Change::Delete { moved: false })
        .unwrap();
    set.change(1, b"c", At::command(5), Change::Lock(HIGH))
        .unwrap();
    let at = |tree: TreeId, key: &[u8], seq0| got(&set, tree, key, seq0);
    assert_eq!(at(1, b"a", 3), None);
    assert_eq!(
        (at(1, b"a", 4), at(1, b"a", 5)),
        (Some(Some(b"three".to_vec())), Some(Some(b"three".to_vec())))
    );
    assert_eq!(
        (at(1, b"a", 6), at(1, b"a", Seq::MAX)),
        (Some(Some(b"five".to_vec())), Some(Some(b"five".to_vec())))
    );
    // A delete is seen, as a delete.
    assert_eq!((at(1, b"b", 5), at(1, b"b", 6)), (None, Some(None)));
    // A lock lets the committed row through.
    assert_eq!(at(1, b"c", 6), None);
    assert_eq!((at(2, b"a", 9), at(1, b"", 9)), (None, None));
    // Always `Ok` today, and in the shape the scan will read.
    assert_eq!(set.get(1, b"a", 6), Ok(Own::Value(b"five")));
    assert_eq!(set.get(1, b"zz", 6), Ok(Own::Nothing));
    assert_eq!(
        set.range(1, (Bound::Unbounded, Bound::Unbounded), 6)
            .collect::<Vec<_>>(),
        [
            Ok((&b"a"[..], Own::Value(b"five"))),
            Ok((&b"b"[..], Own::Deleted)),
        ]
    );
}

/// A BEFORE trigger writes the row at a later command than the statement that then goes on.
#[test]
fn a_statement_writes_behind_its_trigger() {
    let mut set = new(WIDE);
    set.change(1, b"k", At::command(7), write(b"trigger"))
        .unwrap();
    set.change(1, b"k", At::command(5), write(b"statement"))
        .unwrap();
    // The next key's record in the log goes back to 5, behind one of 7.
    set.change(1, b"l", At::command(5), write(b"statement"))
        .unwrap();
    let layers: Vec<_> = set.layers(1, b"k").map(|l| (l.seq, l.data_seq)).collect();
    assert_eq!(layers, [(7, 5)]);
    set.rollback_to(6);
    assert_eq!(
        (got(&set, 1, b"k", 9), got(&set, 1, b"l", 9)),
        (None, Some(Some(b"statement".to_vec())))
    );
    set.rollback_to(5);
    assert_eq!(
        (got(&set, 1, b"l", 9), set.rows(), set.bytes()),
        (None, 0, 0)
    );
}

/// I-KEY-SIZE: 54000 at the write. Each zero byte of a key takes two in the page.
#[test]
fn a_key_that_no_page_holds_is_refused_at_the_write() {
    for page_size in [4096, 8192, 16384, 32768, 65536] {
        let mut set = new(Limits { page_size, ..WIDE });
        let most = k_max(page_size) - 10;
        for (byte, longest) in [(1, most), (0, most / 2)] {
            for change in [
                write(b"v"),
                Change::Delete { moved: false },
                Change::Lock(LOW),
            ] {
                set.change(1, &vec![byte; longest], At::command(1), change)
                    .unwrap();
                let bytes = set.bytes();
                let error = set.change(1, &vec![byte; longest + 1], At::command(2), change);
                let error = error.unwrap_err();
                assert_eq!(error.sqlstate(), "54000", "{error}");
                assert!(
                    matches!(error, TxnError::KeyTooLong { max, .. } if max == k_max(page_size))
                );
                assert_eq!(set.bytes(), bytes);
            }
        }
    }
}

/// A record that is too long stops the store in the WAL, so none may come of a write set.
#[test]
fn no_record_is_longer_than_the_wal_takes() {
    // The least segment (docs/C-T6-rehost.md): 8 MiB.
    let record = max_record_len(8 << 20);
    let limits = Limits {
        rows: usize::MAX,
        bytes: record as usize,
        record,
        ..WIDE
    };
    // One write that no record can hold is never a large transaction's either.
    let mut set = new(limits);
    let overhead = RECORD_HEADER_LEN + 19 + 1;
    let longest = record as usize - overhead;
    let error = set
        .change(1, b"k", At::command(1), write(&vec![7; longest + 1]))
        .unwrap_err();
    let len = record + 1;
    assert_eq!(error, TxnError::WriteTooLong { len, max: record });
    assert_eq!(error.sqlstate(), "54000");
    let error = set
        .change(1, b"k", At::command(1), write(&vec![7; longest]))
        .unwrap_err();
    assert_eq!((&error, error.sqlstate()), (&TxnError::Large, "0A000"));
    assert_eq!((set.bytes(), set.rows()), (0, 0));
    // As full as it gets, with values of any length: the record fits, by the store's own word.
    for len in [0, 1, 100, 5_000, 300_000] {
        let mut set = new(limits);
        let value = vec![7; len];
        let done = (0_u32..).find_map(|n| {
            set.change(1, &n.to_be_bytes(), At::command(1), write(&value))
                .err()
        });
        assert_eq!(done, Some(TxnError::Large), "{len}");
        let encoded = encoded(&set);
        assert_eq!(set.record_len(), encoded);
        assert!(encoded <= record, "{len}: {encoded}");
        assert!(set.rows() > 2, "{len}");
    }
}

/// The charge comes before the memory: at any cap a write is made whole or refused, and what is
/// charged covers the values, the keys and the record, three times the bytes at least.
#[test]
fn a_write_is_charged_before_it_is_made() {
    let (key, value) = ([1; 300], [2; 5000]);
    let need = {
        let (capped, of) = account(usize::MAX);
        let mut set = WriteSet::new(WIDE, &of).unwrap();
        set.change(1, &key, At::command(1), write(&value)).unwrap();
        assert!(set.bytes() >= 2 * (key.len() + value.len()) + 19 + RECORD_HEADER_LEN);
        capped.peak()
    };
    for cap in (0..need).step_by(97).chain([need - 1]) {
        let (capped, of) = account(cap);
        let mut set = WriteSet::new(WIDE, &of).unwrap();
        let error = set
            .change(1, &key, At::command(1), write(&value))
            .unwrap_err();
        assert_eq!(error.sqlstate(), "53200", "{cap}");
        assert_eq!(
            (set.bytes(), set.rows(), set.get(1, &key, 9).unwrap()),
            (0, 0, Own::Nothing)
        );
        drop(set);
        assert_eq!(capped.used(), 0);
    }
    let (_, of) = account(need);
    let mut set = WriteSet::new(WIDE, &of).unwrap();
    set.change(1, &key, At::command(1), write(&value)).unwrap();
    // A lock above it holds the same value, and pays for no second one; a new value does.
    let bytes = set.bytes();
    let (_, of) = account(usize::MAX);
    let mut set = WriteSet::new(WIDE, &of).unwrap();
    set.change(1, &key, At::command(1), write(&value)).unwrap();
    set.change(1, &key, At::command(2), Change::Lock(HIGH))
        .unwrap();
    assert!(set.bytes() - bytes < 400, "{}", set.bytes() - bytes);
    assert_eq!(set.rows(), 1);
    set.change(1, &key, At::command(3), write(&value)).unwrap();
    assert!(set.bytes() - bytes > 2 * value.len());
    assert_eq!(set.rows(), 2);
}

/// The row that makes a transaction large is refused; those before it stay, and may change.
#[test]
fn the_row_after_the_last_is_a_large_transactions() {
    let mut set = new(Limits { rows: 3, ..WIDE });
    for key in [b"a", b"b", b"c"] {
        set.change(1, key, At::command(1), write(b"v")).unwrap();
    }
    let refused = |set: &mut WriteSet, key: &[u8], seq| {
        let error = set
            .change(1, key, At::command(seq), write(b"w"))
            .unwrap_err();
        assert_eq!(error, TxnError::Large);
    };
    refused(&mut set, b"d", 1);
    // The same command changes a layer of its own; the next one would add one.
    set.change(1, b"a", At::command(1), write(b"w")).unwrap();
    refused(&mut set, b"a", 2);
    set.change(1, b"d", At::command(2), Change::Lock(LOW))
        .unwrap();
    set.rollback_to(1);
    assert_eq!((set.rows(), set.bytes()), (0, 0));
    set.change(1, b"d", At::command(3), write(b"v")).unwrap();
}

/// The log counts too: a command that writes one row again and again adds nothing else.
#[test]
fn the_log_is_part_of_the_set() {
    let bytes = 10_000;
    let mut set = new(Limits { bytes, ..WIDE });
    let writes = (0..1000).find(|_| set.change(1, b"a", At::command(1), write(b"v")).is_err());
    assert!((100..400).contains(&writes.unwrap()), "{writes:?}");
    assert!((bytes - 100..=bytes).contains(&set.bytes()));
}

#[test]
fn limits_that_no_store_has_are_refused() {
    let of = account(usize::MAX).1;
    let least = RECORD_HEADER_LEN as u64;
    for limits in [
        Limits {
            page_size: 0,
            ..WIDE
        },
        Limits {
            page_size: 8191,
            ..WIDE
        },
        Limits {
            bytes: WIDE.record as usize + 1,
            ..WIDE
        },
        Limits {
            bytes: 0,
            record: least - 1,
            ..WIDE
        },
        Limits {
            record: u64::from(u32::MAX) + 1,
            ..WIDE
        },
    ] {
        let error = WriteSet::new(limits, &of).unwrap_err();
        assert_eq!(error.sqlstate(), "22023", "{limits:?}");
    }
    for limits in [
        Limits {
            bytes: WIDE.record as usize,
            ..WIDE
        },
        Limits {
            bytes: 0,
            record: least,
            ..WIDE
        },
        Limits {
            record: u64::from(u32::MAX),
            ..WIDE
        },
    ] {
        assert!(WriteSet::new(limits, &of).is_ok(), "{limits:?}");
    }
}
