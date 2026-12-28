//! The tests of the newest probe (card B-1c-E): I-NEWEST against a plain map, on real commits.
//!
//! A child of `commit::tests`, declared there with `#[path]`, for that module's fixtures: the
//! probe is asked of a store its `two_trees` makes, and its commits are `Txn::commit`'s. The
//! module `commit::tests` is private to `commit`, and `commit.rs` is not to be touched.
//!
//! A commit of these tests puts or deletes a few of six keys in tree 1 and commits through
//! [`Txn::commit`]; after each, [`Txns::newest`] of every key is what the map says, in tree 1
//! and in tree 2, which nothing writes. The keys are chosen for the entry key's order (S-STORE
//! §7.2, I-ENC-ORDER): one that is the prefix of another, the empty one, and ones with a zero
//! byte, whose escaping puts `0x00 0xFF` against the terminator's `0x00 0x00`.
#![allow(clippy::indexing_slicing)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use proptest::prelude::*;
use proptest::test_runner::{RngSeed, TestRunner};

use super::super::{Txn, Txns};
use super::{Std, limits, mem, put, two_trees};
use crate::TxnError;
use crate::newest::Newest;
use crate::write_set::Change;
use nucleus_env::{Env, MemEnv};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::Primitives;
use nucleus_store::wal::writer::CommitMode;

/// The few keys of the probe's tests.
const KEYS: [&[u8]; 6] = [b"", b"a", b"ab", b"a\0", b"\0", b"b"];

/// The cases the card names, as [`t_newest`] reaches them; each is asserted above 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
enum Case {
    /// A commit with a put.
    Puts,
    /// A commit with a delete.
    Deletes,
    /// A live key deleted: its tombstone's ts answers, not the value's.
    Tombstoned,
    /// A deleted key written again.
    Reborn,
    /// A key never written, asked.
    Never,
    /// The prefix of a written key, never written itself.
    Prefix,
    /// The empty key, written.
    Empty,
    /// A key with a zero byte, written.
    Zero,
    /// A key written in tree 1, asked of tree 2.
    OtherTree,
}

const CASES: [Case; 9] = [
    Case::Puts,
    Case::Deletes,
    Case::Tombstoned,
    Case::Reborn,
    Case::Never,
    Case::Prefix,
    Case::Empty,
    Case::Zero,
    Case::OtherTree,
];

impl Case {
    fn name(self) -> &'static str {
        match self {
            Case::Puts => "a commit with a put",
            Case::Deletes => "a commit with a delete",
            Case::Tombstoned => "a live key deleted",
            Case::Reborn => "a deleted key written again",
            Case::Never => "a key never written, asked",
            Case::Prefix => "the prefix of a written key, asked while it is `None`",
            Case::Empty => "the empty key, written",
            Case::Zero => "a key with a zero byte, written",
            Case::OtherTree => "a key of tree 1, asked of tree 2",
        }
    }
}

static REACHED: [AtomicUsize; 9] = [
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
];

fn reached(case: Case) {
    REACHED[case as usize].fetch_add(1, Ordering::Relaxed);
}

/// One op of a commit: a put of the value, or a delete.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Op {
    /// A live value, `key_changed` unset.
    Put(Vec<u8>),
    /// A tombstone, not moved.
    Delete,
}

/// One commit: at most one op for each key, as the write set gives them to the record,
/// ascending. A key chosen twice keeps its last op (C-T0 §2.1).
fn one_commit() -> impl Strategy<Value = Vec<(usize, Op)>> {
    let op = prop_oneof![
        prop::collection::vec(any::<u8>(), 0..40).prop_map(Op::Put),
        Just(Op::Delete),
    ];
    prop::collection::vec((0..KEYS.len(), op), 1..6).prop_map(|ops| {
        let last: BTreeMap<usize, Op> = ops.into_iter().collect();
        last.into_iter().collect()
    })
}

/// A failing case, with its text.
fn fail(what: String) -> TestCaseError {
    TestCaseError::fail(what)
}

/// Puts the ops into the transaction, as a write would, and commits it: its ts.
fn commit<E, P>(txn: Txn<'_, E, P>, ops: &[(usize, Op)]) -> Result<u64, TestCaseError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let mut txn = txn;
    for (k, op) in ops {
        let with = match op {
            Op::Put(value) => Change::Write {
                value,
                key_changed: false,
            },
            Op::Delete => Change::Delete { moved: false },
        };
        put(&mut txn, 1, KEYS[*k], with).map_err(|e| fail(format!("the put: {e}")))?;
    }
    match txn.commit(CommitMode::On) {
        Ok(Some(ts)) => Ok(ts),
        Ok(None) => Err(fail("a commit with ops got no ts".into())),
        Err(e) => Err(fail(format!("the commit: {e}"))),
    }
}

/// The map's answer for each key: the newest version's ts and whether it is live, or none.
type Map = [Option<(u64, bool)>; KEYS.len()];

/// What the probe answers for every key of `tree`, as the map keeps it.
fn ask<E, P>(t: &Txns<E, P>, tree: u64) -> Result<Map, TestCaseError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let mut out = [None; KEYS.len()];
    for (k, key) in KEYS.iter().enumerate() {
        out[k] = match t
            .newest(tree, key)
            .map_err(|e| fail(format!("newest of {key:02x?}: {e}")))?
        {
            Newest::None => None,
            Newest::Live { ts } => Some((ts, true)),
            Newest::Tombstone { ts } => Some((ts, false)),
        };
    }
    Ok(out)
}

/// One generated history, on a store of its own: every commit against the map.
fn the_probe_is_the_map(commits: &[Vec<(usize, Op)>]) -> Result<(), TestCaseError> {
    let t = two_trees::<MemEnv, Std>(&Arc::new(MemEnv::new(7)), 4, 2).map_err(fail)?;
    let mut map: Map = [None; KEYS.len()];
    for ops in commits {
        let ts = {
            let mut s = t.session().map_err(|e| fail(format!("the session: {e}")))?;
            let txn = t
                .begin(&mut s, limits(), &mem(), &mem())
                .map_err(|e| fail(format!("the begin: {e}")))?;
            commit(txn, ops)?
        };
        let mut puts = false;
        let mut deletes = false;
        for (k, op) in ops {
            match op {
                Op::Put(_) => {
                    puts = true;
                    if map[*k].is_some_and(|(_, live)| !live) {
                        reached(Case::Reborn);
                    }
                    if KEYS[*k].is_empty() {
                        reached(Case::Empty);
                    }
                    if KEYS[*k].contains(&0) {
                        reached(Case::Zero);
                    }
                    map[*k] = Some((ts, true));
                }
                Op::Delete => {
                    deletes = true;
                    if map[*k].is_some_and(|(_, live)| live) {
                        reached(Case::Tombstoned);
                    }
                    map[*k] = Some((ts, false));
                }
            }
        }
        reached_if(Case::Puts, puts);
        reached_if(Case::Deletes, deletes);
        // Tree 1: every key is what the map says, a tombstone at its own ts.
        let got = ask(&t, 1)?;
        if got != map {
            return Err(fail(format!(
                "after the commit at {ts} of {ops:?}: {got:?} for {map:?}"
            )));
        }
        // Tree 2, which nothing writes: every key is `None`.
        let other = ask(&t, 2)?;
        if !other.iter().all(Option::is_none) {
            return Err(fail(format!("tree 2 after the commit at {ts}: {other:?}")));
        }
        for (k, _) in KEYS.iter().enumerate() {
            reached(match map[k] {
                Some(_) => Case::OtherTree,
                None => Case::Never,
            });
        }
        // `a` is the prefix of `ab` and of `a\0`: asked while it is `None` and one of them is
        // written, the probe of `a` lands on that entry and must not answer with it.
        if map[1].is_none() && (map[2].is_some() || map[3].is_some()) {
            reached(Case::Prefix);
        }
    }
    Ok(())
}

fn reached_if(case: Case, yes: bool) {
    if yes {
        reached(case);
    }
}

/// I-NEWEST (S-STORE §8.2; card B-1c-E): commits of puts and deletes over the few keys, each
/// followed by the probe of every key against the map (mutants NEWEST-SKIPS-TOMB,
/// UNIQUE-TOMB-LIVE, NEWEST-NO-PREFIX-CHECK). A deleted key gives its tombstone's ts; a key
/// never written `None`; a key of tree 1 is `None` in tree 2. 256 histories of a fixed seed;
/// the cases the card names are counted, and each is reached.
#[test]
fn t_newest() {
    let config = ProptestConfig {
        cases: 256,
        rng_seed: RngSeed::Fixed(0xB1CE_0001),
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    let mut runner = TestRunner::new(config);
    let histories = prop::collection::vec(one_commit(), 1..12);
    let failed = runner.run(&histories, |commits| the_probe_is_the_map(&commits));
    failed.unwrap_or_else(|e| panic!("t_newest: {e}"));
    let counted: Vec<(&'static str, usize)> = CASES
        .iter()
        .map(|c| (c.name(), REACHED[*c as usize].load(Ordering::Relaxed)))
        .collect();
    println!("t_newest: 256 histories; {counted:?}");
    for (what, n) in counted {
        assert!(n > 0, "never reached: {what}");
    }
}

/// A tree that is not there is a read's XX001, and the store goes on (card B-1c-E; S-STORE
/// §6.8, §9.2 "Client reads never poison"): the probe of it tells [`TxnError::Read`], the mark
/// is not made, and a commit is served after it.
#[test]
fn a_tree_that_is_not_there_is_a_reads_xx001() {
    let env = Arc::new(MemEnv::new(7));
    let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
    let got = t.newest(3, b"k");
    assert!(
        matches!(
            got,
            Err(TxnError::Read {
                class: Sqlstate::DataCorrupted,
                ..
            })
        ),
        "{got:?}"
    );
    assert_eq!(got.as_ref().unwrap_err().sqlstate(), "XX001");
    assert_eq!(t.store().pool.poison().class(), None);
    let mut s = t.session().unwrap();
    let mut txn = t.begin(&mut s, limits(), &mem(), &mem()).unwrap();
    put(
        &mut txn,
        2,
        b"k",
        Change::Write {
            value: b"v",
            key_changed: false,
        },
    )
    .unwrap();
    assert_eq!(txn.commit(CommitMode::On), Ok(Some(2)));
}

#[test]
fn a_read_error_prints_its_class() {
    let e = TxnError::Read {
        class: Sqlstate::DataCorrupted,
        detail: "a page".into(),
    };
    assert_eq!(e.sqlstate(), "XX001");
    assert!(e.to_string().contains("XX001"), "{e}");
    assert!(e.to_string().contains("a page"), "{e}");
}
