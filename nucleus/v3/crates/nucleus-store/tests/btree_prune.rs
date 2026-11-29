//! `tree_model_prune` (card A-4a-D, Work 4; S-STORE §10.2's read rule over
//! the tree, which is I-GC-READEQ's in-process half: I-GC-LOCAL is card B-3's
//! to judge; §6.4, §10.3): a proptest of mixed operations with a watermark,
//! whose oracle holds every version ever inserted and `w`.
//!
//! The operations, over 24 user keys (eight 8-byte counters, eight with
//! embedded zero bytes, eight sharing a 200-byte prefix): `Put(u, len)` and
//! `Tomb(u)`, each a version at the next ts of a strictly increasing counter,
//! `AdvanceW(d)`, which raises `w` to a ts at most the last inserted and
//! never lowers it (§10.1), and `Check`. Every insert passes the current
//! `w`, so the page-local prune may delete, before a split, a version that a
//! newer version with `ts ≤ w` shadows on the same leaf (§10.3), and may
//! elide a newest-`≤ w` tombstone with the versions it shadows.
//!
//! After each operation: every entry the walk finds is an oracle entry with
//! its value; every oracle entry with `ts > w` is found by `get`; and for
//! every user key and each distinct `S` of {`w`, the midpoint of `w` and the
//! last ts, the last ts, `u64::MAX − 1`} (`w` rises to the last ts and stays
//! there, which makes the first three one snapshot for most of a case),
//! `newest_at` equals the oracle's newest version `≤ S`. Every 25 operations
//! and at the end, `check()` and `leak_check`. The store is at 4096 bytes
//! with 34 frames and fanout 4; the proptest runs 48 cases from a fixed
//! seed, with persistence off, so a failure replays.
//!
//! Mutants: PRUNE-W-MAX (L3 marks with `u64::MAX`: an oracle entry with
//! `ts > w` is gone, and a key's newest version `≤ S` reads as an older one),
//! TOMBSTONE-AS-VALUE (`decode_value` reads tag 1 as live: a tombstone's key
//! reads as present).

mod btree_support;

use std::collections::BTreeMap;

use btree_support::{FANOUT, TreeFile, f_min, leak_check, live, store, tomb, walk};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::btree::Inserted;
use nucleus_store::buf::Pool;
use nucleus_store::entry;
use nucleus_store::page;
use proptest::prelude::*;
use proptest::test_runner::{RngSeed, TestCaseError};

/// How many user keys the model has: eight counters, eight with embedded
/// zero bytes, eight sharing a 200-byte prefix.
const KEYS: usize = 24;

/// The cases of the proptest.
const CASES: u32 = 48;

/// The user keys of the model, by index.
fn user_key(i: usize) -> Result<Vec<u8>, StoreError> {
    match i {
        0..8 => Ok((i as u64).to_be_bytes().to_vec()),
        8..16 => {
            let n = u8::try_from(i - 8).map_err(|_| invalid("a key index"))?;
            Ok(vec![0x00, n, 0x00, 0x00, n.wrapping_add(1), 0x00, 0x7A])
        }
        _ => {
            let j = i - 16;
            let tail = page::k_max(4096)
                .checked_sub(10 + j + 201)
                .ok_or_else(|| invalid("a key index"))?;
            let mut k = vec![0x7F; 200];
            // `j + 1`, never a zero byte: a zero would be escaped to two
            // (§7.2) and the key would not be the length the model wants.
            k.push(u8::try_from(j + 1).map_err(|_| invalid("a key index"))?);
            k.extend(vec![0x01; tail]);
            Ok(k)
        }
    }
}

/// One generated operation; the test resolves its indexes against its state.
#[derive(Debug, Clone)]
enum Op {
    /// A put into user key `key`: a tag-0 value of `len` bytes.
    Put {
        /// The user key's index.
        key: usize,
        /// The value's length.
        len: usize,
    },
    /// A tombstone of user key `key`.
    Tomb {
        /// The user key's index.
        key: usize,
    },
    /// Raise `w` by `by`, to at most the last inserted ts.
    AdvanceW {
        /// By how much.
        by: u64,
    },
    /// A `check()` with `leak_check`.
    Check,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        2 => (0..KEYS, 0..VALUE_MAX).prop_map(|(key, len)| Op::Put { key, len }),
        1 => (0..KEYS).prop_map(|key| Op::Tomb { key }),
        2 => (1..=16u64).prop_map(|by| Op::AdvanceW { by }),
        1 => Just(Op::Check),
    ]
}

/// A put's value has fewer than this many bytes: small enough that a leaf
/// holds a dozen versions and the tree fits the 34 frames, so every split
/// is a prune before it, and each read after an operation is cheap.
const VALUE_MAX: usize = 200;

/// The model's state: the oracle and what the operations resolve against.
struct Model {
    /// Every version ever inserted: its entry key to its value.
    oracle: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Each user key's versions, in ts order: `(ts, the value's body, or
    /// `None` for a tombstone)`.
    versions: Vec<Vec<(u64, Option<Vec<u8>>)>>,
    /// The user keys, by index.
    users: Vec<Vec<u8>>,
    /// The next ts of a strictly increasing counter.
    next_ts: u64,
    /// The watermark: 0 until an `AdvanceW` raises it.
    w: u64,
}

impl Model {
    /// An empty model.
    fn new() -> Result<Model, StoreError> {
        let users = (0..KEYS).map(user_key).collect::<Result<Vec<_>, _>>()?;
        Ok(Model {
            oracle: BTreeMap::new(),
            versions: vec![Vec::new(); KEYS],
            users,
            next_ts: 1,
            w: 0,
        })
    }

    /// The last ts inserted, 0 before the first.
    fn last_ts(&self) -> u64 {
        self.next_ts - 1
    }

    /// A version's value as the tree holds it: a live value's bytes under
    /// tag 0, or a tombstone's.
    fn value(body: Option<&[u8]>) -> Result<Vec<u8>, StoreError> {
        match body {
            Some(bytes) => live(bytes),
            None => tomb(),
        }
    }

    /// The body of the value of user key `u`'s version at `ts`: `len` bytes,
    /// each a byte of a mix of `u`, `ts` and the byte's offset, so that two
    /// versions differ in their values as far as their lengths allow.
    fn body(u: usize, ts: u64, len: usize) -> Vec<u8> {
        const M: u64 = 0x9E37_79B9_7F4A_7C15;
        let mix = ts.wrapping_mul(M) ^ ((u as u64).wrapping_mul(M.rotate_left(17)));
        (0..len)
            .map(|i| {
                let byte = mix ^ ((i as u64).wrapping_mul(M.rotate_left(31)));
                (byte >> ((i % 8) * 8)) as u8
            })
            .collect()
    }

    /// The oracle's newest version of user key `u` at or below `s`, as a
    /// read answers it: a live value's bytes under tag 0, and absent for a
    /// tombstone or for no version.
    fn newest(&self, u: usize, s: u64) -> Result<Option<Vec<u8>>, StoreError> {
        let versions = self
            .versions
            .get(u)
            .ok_or_else(|| invalid("a user key index"))?;
        let Some((_, body)) = versions.iter().rev().find(|(ts, _)| *ts <= s) else {
            return Ok(None);
        };
        match body {
            Some(bytes) => live(bytes).map(Some),
            None => Ok(None),
        }
    }

    /// Insert a version of user key `u` and record it: `body` is `None` for
    /// a tombstone.
    fn insert(
        &mut self,
        tree: &BTree<'_, TreeFile>,
        u: usize,
        body: Option<Vec<u8>>,
    ) -> Result<(), TestCaseError> {
        let user = self
            .users
            .get(u)
            .ok_or_else(|| TestCaseError::fail("a user key index"))?;
        let ts = self.next_ts;
        let value =
            Model::value(body.as_deref()).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let key = entry::entry_key(user, ts);
        let out = tree.insert(&key, &value, self.w);
        prop_assert!(
            matches!(out, Ok(Inserted::New)),
            "insert of user key {u} at ts {ts} with w {}: {:?}",
            self.w,
            out.map_err(said)
        );
        self.next_ts += 1;
        if let Some(versions) = self.versions.get_mut(u) {
            versions.push((ts, body));
        }
        self.oracle.insert(key, value);
        Ok(())
    }
}

/// An `Invalid` error with `what`: the form a fixture's own refusals take.
fn invalid(what: &str) -> StoreError {
    StoreError::Invalid(what.to_string())
}

/// An error as text.
fn said<E: std::fmt::Debug>(e: E) -> String {
    format!("{e:?}")
}

/// The value of the newest version of user key `user` at or below `s`, as
/// test code over `seek_ge` reads it: `seek_ge(seek(user, s))`, and the value
/// if the entry starts with the user key's prefix and decodes live, else
/// absent. This is not §8.1's read, which is card A-4e's.
fn newest_at(
    tree: &BTree<'_, TreeFile>,
    user: &[u8],
    s: u64,
) -> Result<Option<Vec<u8>>, StoreError> {
    let p = entry::prefix(user);
    match tree.seek_ge(&entry::seek(user, s))? {
        Some((k, v)) if k.starts_with(&p) => match entry::decode_value(&v) {
            Ok(view) if view.is_live() => Ok(Some(v)),
            _ => Ok(None),
        },
        _ => Ok(None),
    }
}

/// The oracle after each operation (§10.2's read rule): every entry the walk
/// finds is an oracle entry with its value, in strictly ascending key order;
/// every oracle entry with `ts > w` is found by `get`; and for every user
/// key and each `S` of the four, `newest_at` equals the oracle's newest
/// version `≤ S`.
fn reads_hold(tree: &BTree<'_, TreeFile>, model: &Model, at: usize) -> Result<(), TestCaseError> {
    let fail = |what: String| TestCaseError::fail(format!("op {at}: {what}"));
    // The walk.
    let mut last: Option<Vec<u8>> = None;
    for (k, v) in walk(tree, model.oracle.len() + 1).map_err(|e| fail(e.to_string()))? {
        if last.as_ref().is_some_and(|l| *l >= k) {
            return Err(fail(format!("the walk went back at {k:?}")));
        }
        last = Some(k.clone());
        match model.oracle.get(&k) {
            Some(want) if *want == v => {}
            Some(want) => {
                return Err(fail(format!(
                    "the walk's {k:?} holds {v:?}, the oracle {want:?}"
                )));
            }
            None => return Err(fail(format!("the walk found {k:?}, which no insert wrote"))),
        }
    }
    // Every version above `w` is found by `get`.
    for (key, want) in &model.oracle {
        let (_, ts) = entry::decode_key(key).map_err(|e| fail(e.to_string()))?;
        if ts > model.w {
            let got = tree.get(key).map_err(|e| fail(e.to_string()))?;
            if got.as_ref() != Some(want) {
                return Err(fail(format!(
                    "get of the version at ts {ts} > w {} answered {got:?}",
                    model.w
                )));
            }
        }
    }
    // Each user key's newest version at or below each `S`. The four are
    // asked in ascending order, and one asked already is not asked again:
    // `w` rises to the last ts and stays there for most of a case, which
    // makes `w`, the midpoint and the last ts one snapshot.
    let last_ts = model.last_ts();
    let mid = model.w + (last_ts - model.w) / 2;
    let mut snapshots: Vec<u64> = Vec::with_capacity(4);
    for s in [model.w, mid, last_ts, u64::MAX - 1] {
        if snapshots.last() != Some(&s) {
            snapshots.push(s);
        }
    }
    for &s in &snapshots {
        for (u, user) in model.users.iter().enumerate() {
            let got = newest_at(tree, user, s).map_err(|e| fail(e.to_string()))?;
            let want = model.newest(u, s).map_err(|e| fail(e.to_string()))?;
            if got != want {
                return Err(fail(format!(
                    "newest_at of user key {u} at S {s}: {got:?} where the oracle has {want:?}"
                )));
            }
        }
    }
    Ok(())
}

/// The tree's shape as the model expects it: `check()` passes and nothing
/// leaks.
fn shape_holds(
    pool: &Pool<TreeFile>,
    tree: &BTree<'_, TreeFile>,
    at: usize,
) -> Result<(), TestCaseError> {
    tree.check()
        .map_err(|e| TestCaseError::fail(format!("op {at}: check failed: {e}")))?;
    leak_check(pool, std::slice::from_ref(tree))
        .map_err(|e| TestCaseError::fail(format!("op {at}: {e}")))?;
    Ok(())
}

// `tree_model_prune` is a `proptest!` function; its doc is on the function.
proptest! {
    #![proptest_config(ProptestConfig {
        cases: CASES,
        rng_seed: RngSeed::Fixed(0x0A4A_0004),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// §10.2's read rule over the tree (card A-4a-D, Work 4; S-STORE §6.4,
    /// §10.1–§10.3): 48 cases of 1 to 400 operations on one tree of a store
    /// at 4096 bytes with 34 frames and fanout 4, every insert passing the
    /// current `w`; after each operation the oracle holds, and every 25
    /// operations the tree's shape holds. Mutants PRUNE-W-MAX,
    /// TOMBSTONE-AS-VALUE.
    #[test]
    fn tree_model_prune(ops in proptest::collection::vec(op(), 1..=400)) {
        assert_eq!(f_min(1, 5), 34);
        let (_file, pool) = store(4096, 34, FANOUT, 1).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let tree = BTree::create(&pool).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(tree.root(), 1, "the first tree's root is LPID 1");
        let mut model = Model::new().map_err(|e| TestCaseError::fail(e.to_string()))?;
        for (at, op) in ops.iter().enumerate() {
            match op {
                Op::Put { key, len } => {
                    let u = *key % KEYS;
                    let body = Model::body(u, model.next_ts, *len);
                    model.insert(&tree, u, Some(body))?;
                }
                Op::Tomb { key } => {
                    model.insert(&tree, *key % KEYS, None)?;
                }
                Op::AdvanceW { by } => {
                    // `w` rises by `by`, to at most the last inserted ts,
                    // and never falls.
                    model.w = (model.w + *by).min(model.last_ts());
                }
                Op::Check => {
                    shape_holds(&pool, &tree, at)?;
                }
            }
            reads_hold(&tree, &model, at)?;
            if (at + 1).is_multiple_of(25) {
                shape_holds(&pool, &tree, at)?;
            }
        }
        shape_holds(&pool, &tree, ops.len())?;
        prop_assert_eq!(pool.poison().class(), None, "the store was marked");
    }
}
