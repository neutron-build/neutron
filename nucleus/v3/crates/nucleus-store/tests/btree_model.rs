//! `insert` against a `BTreeMap` and the stable root (card A-4a-C, Work 7;
//! S-STORE §15.1's rows I-TREE and I-ROOT-STABLE at A-4a; §6.1, §6.2, §6.3,
//! §6.4, §9.1; A-0-F4): a proptest of mixed operations whose oracle is a
//! `BTreeMap` driven by §6.1 and §9.1 alone, then a tall phase that takes the
//! same tree to three levels, so that non-root parents take splits (verdict
//! A-4a-C-F3 (a); the rework's row 2); the T-COUPLING refusal, asserted on
//! the structure; and three root splits under one root LPID.
//!
//! Every store is at 4096 bytes and fanout 4. No test waits on time. The
//! proptest's seed is fixed, so a failure replays.
//!
//! Mutants: SPLIT-OFF-BY-ONE, SEP-NOT-UPDATED, COUPLING-EARLY-RELEASE,
//! LEAF-SAFE-INNER-COST, RESERVE-OVER and ROOT-RESERVE-ONE (`tree_model_exact`,
//! the last two through `leak_check`; SEP-NOT-UPDATED in its card form, a
//! non-root parent, through the tall phase); G-ERR-AS-ROOT
//! (`split_without_retained_ancestor_refused`); ROOT-MOVES and
//! SPLIT-OFF-BY-ONE (`row_i_root_stable`).
//!
//! Card A-4b (Work 11) adds `tree_model_exact_delete`, §15.1's row I-TREE at
//! A-4b, "full (splits and packs)", and its drain: the same operations with
//! a `Delete` among them, the tall phase unchanged, then every key of the
//! oracle deleted in two passes until the tree holds nothing. Its mutants:
//! SPLIT-OFF-BY-ONE, SEP-NOT-UPDATED (the tall phase), PACK-SEP-STALE,
//! ROOT-MOVES (its collapse form), LEAK-ON-PACK (through `leak_check`).

mod btree_support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use btree_support::tomb as tombstone;
use btree_support::{FANOUT, Steer, TreeFile, invalid, leak_check, live, pin, said, store, walk};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Deleted, Inserted, PackOutcome, TreeEvent, TreeHook};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::entry;
use nucleus_store::page;
use nucleus_store::poison::Sqlstate;
use proptest::prelude::*;
use proptest::test_runner::{RngSeed, TestCaseError};

/// How many user keys the model's space has.
const KEYS: usize = 48;

/// The long groups the tall phase of `tree_model_exact` inserts into: the
/// last `TALL_KEYS` of the model's, whose separators are 200 bytes or more.
const TALL_KEYS: usize = 12;

/// How many splits under a non-root parent the tall phase waits for, once
/// the tree is three levels high.
const TALL_SPLITS: usize = 12;

/// The most inserts the tall phase makes.
const TALL_INSERTS: usize = 4_000;

/// The ts the model gives an entry no insert can have: `get`'s and `seek_ge`'s
/// "never inserted".
const NEVER: u64 = 1 << 40;

/// The model's user keys: 24 eight-byte counters, 12 keys with embedded
/// zeros, and 12 keys of `K_MAX − 10 − j` bytes sharing a 200-byte prefix.
fn user_key(i: usize) -> Result<Vec<u8>, StoreError> {
    match i {
        0..24 => Ok((i as u64).to_be_bytes().to_vec()),
        24..36 => {
            let n = u8::try_from(i - 24).map_err(|_| invalid("a key index"))?;
            Ok(vec![0x00, n, 0x00, 0x00, n.wrapping_add(1), 0x00, 0x7A])
        }
        _ => {
            let j = i - 36;
            let tail = page::k_max(4096)
                .checked_sub(10 + j + 201)
                .ok_or_else(|| invalid("a key index"))?;
            let mut k = vec![0x7F; 200];
            // `j + 1`, never a zero byte: a zero would be escaped to two
            // (§7.2) and the key would not be `K_MAX − 10 − j` bytes once
            // encoded.
            k.push(u8::try_from(j + 1).map_err(|_| invalid("a key index"))?);
            k.extend(vec![0x01; tail]);
            Ok(k)
        }
    }
}

/// One generated operation; the test resolves its indexes against its state.
#[derive(Debug, Clone)]
enum Op {
    /// An insert into user key `key`: a tag-0 value of `vlen` random bytes
    /// (`bytes`), a tombstone, or a provisional entry when the key holds none.
    Insert {
        /// The user key's index.
        key: usize,
        /// The value's random bytes.
        bytes: Vec<u8>,
        /// Whether this is a tombstone.
        tomb: bool,
        /// Whether to make it a provisional entry when the key holds none.
        provisional: Option<bool>,
    },
    /// A re-insert of the `at`-th entry the tree holds.
    ReInsert {
        /// Which inserted entry, by position among them.
        at: usize,
    },
    /// A `get` of an inserted entry or of one never inserted.
    Get {
        /// The user key's index.
        key: usize,
        /// Which inserted entry, by position; `None` for one never inserted.
        at: Option<usize>,
    },
    /// A `seek_ge` from a prefix, an upper bound, an entry key or random bytes.
    SeekGe {
        /// The user key's index.
        key: usize,
        /// Which of the four forms.
        form: u8,
        /// Which inserted entry, by position, for the entry-key form.
        at: usize,
        /// The random bytes' seed.
        bytes: Vec<u8>,
    },
    /// A `check`.
    Check,
    /// A `delete` of an inserted entry or of one never inserted (card A-4b,
    /// Work 11), resolved as `Get`'s key is.
    Delete {
        /// The user key's index.
        key: usize,
        /// Which inserted entry, by position; `None` for one never inserted.
        at: Option<usize>,
    },
}

fn op() -> impl Strategy<Value = Op> {
    let key = 0..KEYS;
    prop_oneof![
        5 => (
            key.clone(),
            proptest::collection::vec(any::<u8>(), 0..page::v_inline(4096) - 1),
            any::<bool>(),
            any::<bool>(),
        )
            .prop_map(|(key, bytes, tomb, provisional)| Op::Insert {
                key,
                bytes,
                tomb,
                provisional: Some(provisional),
            }),
        1 => (0..600usize).prop_map(|at| Op::ReInsert { at }),
        2 => (key.clone(), prop_oneof![1 => Just(None), 1 => (0..600usize).prop_map(Some)])
            .prop_map(|(key, at)| Op::Get { key, at }),
        2 => (
            key,
            0u8..4,
            0..600usize,
            proptest::collection::vec(any::<u8>(), 0..40),
        )
            .prop_map(|(key, form, at, bytes)| Op::SeekGe {
                key,
                form,
                at,
                bytes,
            }),
        1 => Just(Op::Check),
    ]
}

/// The strategy of `tree_model_exact_delete` (card A-4b, Work 11): `op()`
/// twice to a `Delete` drawn as `Get`'s key is. `op()` itself is not edited,
/// since an arm more would change the cases its seed draws.
fn op_d() -> impl Strategy<Value = Op> {
    prop_oneof![
        2 => op(),
        1 => (0..KEYS, prop_oneof![1 => Just(None), 1 => (0..600usize).prop_map(Some)])
            .prop_map(|(key, at)| Op::Delete { key, at })
    ]
}

/// The model's state: the oracle and what the operations resolve against.
struct Model {
    /// The oracle: every entry's key to its value.
    oracle: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The entry keys in insertion order.
    inserted: Vec<Vec<u8>>,
    /// The next ts of a strictly increasing counter.
    next_ts: u64,
}

impl Model {
    /// An empty model.
    fn new() -> Model {
        Model {
            oracle: BTreeMap::new(),
            inserted: Vec::new(),
            next_ts: 1,
        }
    }

    /// The `at`-th inserted entry's key, if there is one.
    fn inserted_at(&self, at: usize) -> Option<Vec<u8>> {
        self.inserted.get(at % self.inserted.len().max(1)).cloned()
    }
}

impl Op {
    /// A number for the tall phase's seed to fold in: the operation's key
    /// index and, where it has one, the position it names.
    fn tag(&self) -> u64 {
        match self {
            Op::Insert { key, .. } | Op::Get { key, at: None } | Op::Delete { key, at: None } => {
                *key as u64
            }
            Op::Get { key, at: Some(at) }
            | Op::SeekGe { key, at, .. }
            | Op::Delete { key, at: Some(at) } => *key as u64 + *at as u64,
            Op::ReInsert { at } => *at as u64,
            Op::Check => 0,
        }
    }
}

/// What the tall phase of `tree_model_exact` counts from the tree's events
/// (verdict A-4a-C-F3 (a)).
#[derive(Default)]
struct Tall {
    /// How many root splits made the tree three levels high.
    roots: AtomicUsize,
    /// How many plans were made for a leaf three levels down, which is under
    /// a non-root parent.
    under: AtomicUsize,
}

/// The tree hook that counts into `tall`. `PlanReady` fires once per attempt,
/// so a split that restarted before its allocation is counted more than
/// once; the phase compares the count before and after each insert.
fn tall_hook(tall: Arc<Tall>) -> TreeHook {
    Arc::new(move |event: &TreeEvent| match event {
        TreeEvent::RootSplit { height_after: 3 } => {
            tall.roots.fetch_add(1, Ordering::SeqCst);
        }
        TreeEvent::PlanReady { height: 3, .. } => {
            tall.under.fetch_add(1, Ordering::SeqCst);
        }
        _ => {}
    })
}

/// Where the tall phase inserts, drawn per case: a xorshift64* generator
/// seeded from the case's operations. The proptest's random values are all
/// spent in them, and a failure must replay from the seed alone, so the
/// phase's positions come from the case's own content.
struct Draw(u64);

impl Draw {
    /// A generator seeded from `ops`' tags.
    fn new(ops: &[Op]) -> Draw {
        let mut seed = 0x9E37_79B9_7F4A_7C15u64 ^ ((ops.len() as u64) << 7);
        for op in ops {
            seed = seed
                .wrapping_mul(0x100_0000_01B3)
                .wrapping_add(op.tag() + 1);
        }
        Draw(seed | 1)
    }

    /// The next value.
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

/// The tree's shape as the model expects it: `check` passes, the walk equals
/// the oracle, nothing leaks and the root is the LPID `create` returned.
fn shape_holds(
    pool: &Pool<TreeFile>,
    tree: &BTree<'_, TreeFile>,
    model: &Model,
    original: u64,
    at: usize,
) -> Result<(), TestCaseError> {
    let stats = tree
        .check()
        .map_err(|e| TestCaseError::fail(format!("op {at}: check failed: {e}")))?;
    prop_assert!(stats.height >= 1, "op {at}: height {}", stats.height);
    let got = walk(tree, model.oracle.len() + 1)
        .map_err(|e| TestCaseError::fail(format!("op {at}: walk: {e}")))?;
    let want: Vec<(Vec<u8>, Vec<u8>)> = model
        .oracle
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    prop_assert_eq!(got, want, "op {}: the walk", at);
    leak_check(pool, std::slice::from_ref(tree))
        .map_err(|e| TestCaseError::fail(format!("op {at}: {e}")))?;
    prop_assert_eq!(tree.root(), original, "op {}: the root LPID", at);
    Ok(())
}

/// The generated operations (the loop body of `tree_model_exact`, card
/// A-4a-C, Work 7, and of `tree_model_exact_delete`, card A-4b, Work 11):
/// each resolved against the model and made on the tree, `shape_holds`
/// every 50 operations and at the end. A `Delete` (card A-4b) is resolved
/// as `Get`'s key is: the `at`-th inserted key, or the key at `NEVER`; the
/// tree answers `Removed` iff the oracle held the key, which then leaves
/// the oracle and `inserted`, else `Absent`.
fn run_ops(
    pool: &Pool<TreeFile>,
    tree: &BTree<'_, TreeFile>,
    model: &mut Model,
    ops: &[Op],
    original: u64,
) -> Result<(), TestCaseError> {
    for (at, op) in ops.iter().enumerate() {
        match op {
            Op::Insert {
                key,
                bytes,
                tomb,
                provisional,
            } => {
                let user = user_key(key % KEYS).map_err(|e| TestCaseError::fail(e.to_string()))?;
                let provisional_key = entry::entry_key(&user, u64::MAX);
                let make_provisional =
                    *provisional == Some(true) && !model.oracle.contains_key(&provisional_key);
                let (key, value) = if make_provisional {
                    // A provisional tag-6 or tag-7 entry at the suffix
                    // u64::MAX: 21 bytes of header, then the value for 6.
                    let tag = if bytes.first().copied().unwrap_or(0) % 2 == 0 {
                        entry::Tag::ProvLive
                    } else {
                        entry::Tag::ProvTombstone
                    };
                    let body = if tag == entry::Tag::ProvLive {
                        let mut body = vec![0u8; 21];
                        body.extend(bytes.iter().take(8));
                        body
                    } else {
                        vec![0u8; 21]
                    };
                    (
                        provisional_key,
                        entry::encode_value(tag, &body)
                            .map_err(|e| TestCaseError::fail(e.to_string()))?,
                    )
                } else {
                    let ts = model.next_ts;
                    model.next_ts += 1;
                    let value = if *tomb {
                        tombstone().map_err(|e| TestCaseError::fail(e.to_string()))?
                    } else {
                        live(bytes).map_err(|e| TestCaseError::fail(e.to_string()))?
                    };
                    (entry::entry_key(&user, ts), value)
                };
                prop_assert!(
                    !model.oracle.contains_key(&key),
                    "op {at}: the entry is fresh"
                );
                let out = tree.insert(&key, &value, 0);
                prop_assert!(
                    matches!(out, Ok(Inserted::New)),
                    "op {at}: insert: {:?}",
                    out.map_err(said)
                );
                model.oracle.insert(key.clone(), value);
                model.inserted.push(key);
            }
            Op::ReInsert { at: pick } => {
                let Some(key) = model.inserted_at(*pick) else {
                    continue;
                };
                let value = model.oracle.get(&key).cloned();
                prop_assert!(value.is_some(), "op {at}: an inserted entry");
                let out = tree.insert(&key, &value.unwrap_or_default(), 0);
                prop_assert!(
                    matches!(out, Ok(Inserted::Identical)),
                    "op {at}: re-insert: {:?}",
                    out.map_err(said)
                );
            }
            Op::Get { key: ki, at: pick } => {
                let key = match pick {
                    Some(at) => match model.inserted_at(*at) {
                        Some(key) => key,
                        None => continue,
                    },
                    None => entry::entry_key(
                        &user_key(ki % KEYS).map_err(|e| TestCaseError::fail(e.to_string()))?,
                        NEVER,
                    ),
                };
                let got = tree
                    .get(&key)
                    .map_err(|e| TestCaseError::fail(format!("op {at}: {e}")))?;
                prop_assert_eq!(got, model.oracle.get(&key).cloned(), "op {}: get", at);
            }
            Op::SeekGe {
                key: ki,
                form,
                at: pick,
                bytes,
            } => {
                let user = user_key(ki % KEYS).map_err(|e| TestCaseError::fail(e.to_string()))?;
                let from = match form % 4 {
                    0 => entry::prefix(&user),
                    1 => entry::upper(&user),
                    2 => match model.inserted_at(*pick) {
                        Some(key) => key,
                        None => continue,
                    },
                    _ => bytes.clone(),
                };
                let got = tree
                    .seek_ge(&from)
                    .map_err(|e| TestCaseError::fail(format!("op {at}: {e}")))?;
                let want = model
                    .oracle
                    .range(from.clone()..)
                    .next()
                    .map(|(k, v)| (k.clone(), v.clone()));
                prop_assert_eq!(got, want, "op {}: seek_ge from {:?}", at, from);
            }
            Op::Delete { key: ki, at: pick } => {
                let key = match pick {
                    Some(at) => match model.inserted_at(*at) {
                        Some(key) => key,
                        None => continue,
                    },
                    None => entry::entry_key(
                        &user_key(ki % KEYS).map_err(|e| TestCaseError::fail(e.to_string()))?,
                        NEVER,
                    ),
                };
                let held = model.oracle.remove(&key);
                let out = tree.delete(&key);
                prop_assert_eq!(
                    matches!(out, Ok(Deleted::Removed)),
                    held.is_some(),
                    "op {}: delete: {:?}; the oracle held the key: {}",
                    at,
                    out.map_err(said),
                    held.is_some()
                );
                if held.is_some() {
                    model.inserted.retain(|k| *k != key);
                }
            }
            Op::Check => {
                tree.check()
                    .map_err(|e| TestCaseError::fail(format!("op {at}: check failed: {e}")))?;
            }
        }
        if (at + 1) % 50 == 0 {
            shape_holds(pool, tree, model, original, at)?;
        }
    }
    shape_holds(pool, tree, model, original, ops.len())
}

/// The tall phase of `tree_model_exact` (card A-4a-C's rework, row 2; verdict
/// A-4a-C-F3 (a)): maximum cells of the long groups, at drawn positions,
/// until three levels and `TALL_SPLITS` splits under a non-root parent.
/// `tree_model_exact_delete` (card A-4b) runs it unchanged, with no delete
/// in it, so that it reaches height 3. Answers how many inserts it made.
fn tall_phase(
    pool: &Pool<TreeFile>,
    tree: &BTree<'_, TreeFile>,
    model: &mut Model,
    ops: &[Op],
    tall: &Tall,
    original: u64,
) -> Result<usize, TestCaseError> {
    // The tall phase: maximum cells of the long groups, at drawn
    // positions, until three levels and `TALL_SPLITS` splits under a
    // non-root parent.
    let value = live(&vec![0u8; page::v_inline(4096) - 1])
        .map_err(|e| TestCaseError::fail(e.to_string()))?;
    let mut draw = Draw::new(ops);
    let (mut three, mut splits, mut made) = (0usize, 0usize, 0usize);
    for i in 0..TALL_INSERTS {
        if three > 0 && splits >= TALL_SPLITS {
            break;
        }
        let group = KEYS - TALL_KEYS + (draw.next() % TALL_KEYS as u64) as usize;
        let user = user_key(group).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let ts = model.next_ts;
        model.next_ts += 1;
        let key = entry::entry_key(&user, ts);
        prop_assert!(
            !model.oracle.contains_key(&key),
            "tall {i}: the entry is fresh"
        );
        let (roots, under) = (
            tall.roots.load(Ordering::SeqCst),
            tall.under.load(Ordering::SeqCst),
        );
        let out = tree.insert(&key, &value, 0);
        prop_assert!(
            matches!(out, Ok(Inserted::New)),
            "tall {i}: insert: {:?}",
            out.map_err(said)
        );
        model.oracle.insert(key.clone(), value.clone());
        model.inserted.push(key);
        if tall.roots.load(Ordering::SeqCst) > roots {
            three += 1;
        }
        if three > 0 && tall.under.load(Ordering::SeqCst) > under {
            splits += 1;
        }
        made += 1;
    }
    prop_assert!(
        three >= 1,
        "the tall phase: the tree is not three levels high after {made} inserts"
    );
    prop_assert!(
        splits >= TALL_SPLITS,
        "the tall phase: {splits} splits under a non-root parent in {made} inserts, \
         fewer than {TALL_SPLITS}"
    );
    prop_assert_eq!(three, 1, "the tall phase: one root split, to three levels");
    shape_holds(pool, tree, model, original, ops.len() + made)?;
    let height = tree
        .check()
        .map_err(|e| TestCaseError::fail(format!("tall: check failed: {e}")))?
        .height;
    prop_assert_eq!(
        height,
        3,
        "the tall phase leaves the tree three levels high"
    );
    Ok(made)
}

/// The tree hook of `tree_model_exact_delete` (card A-4b, Work 11): counts
/// the pack steps that merged, and forwards every event to `inner`, the tall
/// phase's hook.
fn merged_hook(merged: Arc<AtomicUsize>, inner: TreeHook) -> TreeHook {
    Arc::new(move |event: &TreeEvent| {
        if matches!(
            event,
            TreeEvent::PackReady {
                outcome: PackOutcome::Merged,
                ..
            }
        ) {
            merged.fetch_add(1, Ordering::SeqCst);
        }
        inner(event);
    })
}

// `tree_model_exact` is a `proptest!` function; its doc is on the function.
proptest! {
    #![proptest_config(ProptestConfig {
        cases: 64,
        rng_seed: RngSeed::Fixed(0x0A4A_0005),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// §15.1's row I-TREE at A-4a (card A-4a-C, Work 7; S-STORE §6.1, §9.1): a
    /// proptest of 64 cases against a `BTreeMap` oracle driven by §6.1 and §9.1
    /// alone, on a store at 4096 bytes with 34 frames and fanout 4 and one tree
    /// from `create`, 1 to 600 operations weighted `Insert` 5, `ReInsert` 1,
    /// `Get` 2, `SeekGe` 2 and `Check` 1, with `w = 0`. Every 50 operations
    /// and at the end the tree's shape holds.
    ///
    /// Then the tall phase (card A-4a-C's rework, row 2; verdict A-4a-C-F3
    /// (a)). The generated operations leave the tree two levels high: at most
    /// 600 of them are fewer than 300 inserts, and two hundred leaves of
    /// these keys fit one root. No leaf is then three levels down, so no
    /// non-root parent ever takes a split, and §6.2's separator change for a
    /// child under one is never driven (the gate's detector D1). So the model
    /// goes on from where the operations left it: it inserts maximum cells
    /// of the long groups (keys 36..48), a fresh version at the next ts of
    /// its counter, into groups drawn by [`Draw`] from the case, until the
    /// tree is three levels high and `TALL_SPLITS` inserts since have each
    /// split a leaf under a non-root parent, at most `TALL_INSERTS` inserts.
    /// Then the tree's shape holds and the tree is three levels high. Mutant
    /// SEP-NOT-UPDATED in its card form, a non-root parent left without its
    /// split child's separator change, orphans the new page: the walk lacks
    /// its entries and `leak_check` finds its LPID.
    #[test]
    fn tree_model_exact(ops in proptest::collection::vec(op(), 1..=600)) {
        let (_file, pool) = store(4096, 34, FANOUT, 1).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let tall = Arc::new(Tall::default());
        let tree = BTree::create_with_hook(&pool, tall_hook(Arc::clone(&tall)))
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        let original = tree.root();
        prop_assert_eq!(original, 1, "the first tree's root is LPID 1");
        let mut model = Model::new();
        run_ops(&pool, &tree, &mut model, &ops, original)?;
        tall_phase(&pool, &tree, &mut model, &ops, &tall, original)?;
    }
}

// `tree_model_exact_delete` is a `proptest!` function; its doc is on the function.
proptest! {
    #![proptest_config(ProptestConfig {
        cases: 64,
        rng_seed: RngSeed::Fixed(0x0A4A_0006),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// §15.1's row I-TREE at A-4b, "full (splits and packs)" (card A-4b,
    /// Work 11; S-STORE §6.1, §9.1; Notes Q8, Q18): the operations of
    /// `tree_model_exact` with a `Delete` among them, drawn by [`op_d`]
    /// (`op()` twice to a `Delete` once), 64 cases, seed `0x0A4A_0006`, the
    /// next free one of this file's family, against the same `BTreeMap`
    /// oracle; persistence off. Every 50 operations and at the end the tree's
    /// shape holds. Then the tall phase unchanged, with no delete in it, so
    /// that it reaches height 3 and SPLIT-OFF-BY-ONE and SEP-NOT-UPDATED are
    /// judged as at A-4a. Then the drain: every key of the oracle, ascending,
    /// deleted in two passes (every second key, then the rest), `shape_holds`
    /// every 50 deletes and at the end, when the tree holds nothing. Over the
    /// case at least one `PackReady` with outcome `Merged` fired. No
    /// assertion names the height after the drain (card A-4b-B lowers it).
    /// Mutants SPLIT-OFF-BY-ONE, SEP-NOT-UPDATED (the tall phase),
    /// PACK-SEP-STALE, ROOT-MOVES (its collapse form), LEAK-ON-PACK.
    #[test]
    fn tree_model_exact_delete(ops in proptest::collection::vec(op_d(), 1..=600)) {
        let (_file, pool) = store(4096, 34, FANOUT, 1).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let tall = Arc::new(Tall::default());
        let merged = Arc::new(AtomicUsize::new(0));
        let tree = BTree::create_with_hook(
            &pool,
            merged_hook(Arc::clone(&merged), tall_hook(Arc::clone(&tall))),
        )
        .map_err(|e| TestCaseError::fail(e.to_string()))?;
        let original = tree.root();
        prop_assert_eq!(original, 1, "the first tree's root is LPID 1");
        let mut model = Model::new();
        run_ops(&pool, &tree, &mut model, &ops, original)?;
        tall_phase(&pool, &tree, &mut model, &ops, &tall, original)?;
        // The drain: two passes over the oracle's keys, ascending.
        let keys: Vec<Vec<u8>> = model.oracle.keys().cloned().collect();
        prop_assert!(!keys.is_empty(), "the tree holds entries to drain");
        let mut deletes = 0usize;
        for pass in 0..2usize {
            for (i, key) in keys.iter().enumerate().filter(|(i, _)| i % 2 == pass) {
                let out = tree.delete(key);
                prop_assert!(
                    matches!(out, Ok(Deleted::Removed)),
                    "drain {deletes} (key {i}): {:?}",
                    out.map_err(said)
                );
                let held = model.oracle.remove(key);
                prop_assert!(held.is_some(), "drain {deletes}: the oracle held the key");
                model.inserted.retain(|k| k != key);
                deletes += 1;
                if deletes.is_multiple_of(50) {
                    shape_holds(&pool, &tree, &model, original, ops.len() + deletes)?;
                }
            }
        }
        shape_holds(&pool, &tree, &model, original, ops.len() + deletes)?;
        prop_assert!(model.oracle.is_empty(), "the tree holds nothing after the drain");
        prop_assert!(
            merged.load(Ordering::SeqCst) >= 1,
            "at least one pack step merged over the case"
        );
    }
}

/// A counter as `n` bytes that are never zero (a zero byte of a user key is
/// escaped to two, §7.2, and the key would not be the length the fixture
/// wants): its digits in base 255, each from 1, most significant first, so
/// ascending in the counter.
fn counter_bytes(i: u64, n: usize) -> Result<Vec<u8>, StoreError> {
    let mut digits = Vec::with_capacity(n);
    let mut rest = i;
    for _ in 0..n {
        digits.insert(
            0,
            u8::try_from(rest % 255 + 1).map_err(|_| invalid("a counter"))?,
        );
        rest /= 255;
    }
    if rest != 0 {
        return Err(invalid("a counter past its bytes"));
    }
    Ok(digits)
}

/// A maximum cell at 8192 bytes for user key `prefix ‖ padding`: a
/// `K_MAX`-byte entry key (a 2-byte counter padded with a constant byte) and
/// a `V_INLINE`-byte value.
fn max_cell_8k(counter: [u8; 2]) -> Result<(Vec<u8>, Vec<u8>), StoreError> {
    let mut user = counter.to_vec();
    user.resize(page::k_max(8192) - 10, 0xA5);
    let value = live(&vec![0u8; page::v_inline(8192) - 1])?;
    Ok((entry::entry_key(&user, 5), value))
}

/// The T-COUPLING pin (A-0-F4: the structure, not a message; card A-4a-C,
/// Work 7; §6.2: a split never reaches past its retained path). Ascending
/// inserts of maximum cells at 8192 bytes go on until the tree is two levels
/// high and its right-most leaf, read through the pool, is not safe
/// (`page::is_safe` false). Then `insert_early_release`, the seed's test hook
/// that reports every child safe, inserts a key that routes to that leaf: the
/// leaf splits and the plan finds no retained parent, an engine invariant
/// violation (XX000) that poisons the store, with no `FirstMutation` for it.
/// If that leaf had room the insert would succeed and this test fail. Mutants
/// G-ERR-AS-ROOT, COUPLING-EARLY-RELEASE.
#[test]
fn split_without_retained_ancestor_refused() {
    let (_file, pool) = store(8192, 34, FANOUT, 1).expect("a store");
    let tree = BTree::create(&pool).expect("a tree");
    let mut inserted = 0usize;
    let mut ready = false;
    for i in 0..64u16 {
        let counter: [u8; 2] = counter_bytes(u64::from(i), 2)
            .expect("a counter")
            .try_into()
            .expect("two bytes");
        let (key, value) = max_cell_8k(counter).expect("a maximum cell");
        assert!(
            matches!(tree.insert(&key, &value, 0), Ok(Inserted::New)),
            "the coupled insert {i}"
        );
        inserted += 1;
        let stats = tree.check().expect("the tree checks");
        if stats.height < 2 {
            continue;
        }
        // The root's right child, read through the pool.
        let p = pin(&pool, PageKey::Lpid(tree.root()), &Hold::nothing()).expect("the root pinned");
        let g = p.latch_shared().expect("the root latched");
        let right = page::right_child(&g).expect("the right child").0;
        drop(g);
        drop(p);
        let p = pin(&pool, PageKey::Lpid(right), &Hold::nothing()).expect("the right leaf pinned");
        let g = p.latch_shared().expect("the right leaf latched");
        let safe = page::is_safe(&g).expect("is_safe");
        drop(g);
        drop(p);
        if !safe {
            ready = true;
            break;
        }
    }
    assert!(
        ready,
        "no two-level tree with an unsafe right-most leaf in 64 inserts"
    );
    assert!(inserted >= 6, "the fixture's shape: {inserted} inserts");
    let steer = Steer::new();
    steer.restart_budget(8);
    let tree = tree.with_hook(steer.hook());
    let before = steer.log().len();
    let (key, value) = max_cell_8k([0xFF, 0xF0]).expect("the cell that routes right");
    let err = tree
        .insert_early_release(&key, &value, 0)
        .expect_err("a split with no retained ancestor");
    assert_eq!(err.sqlstate(), Sqlstate::InternalError, "{err:?}");
    let later = steer.log()[before..].to_vec();
    assert!(
        !later.iter().any(|e| matches!(e, TreeEvent::FirstMutation)),
        "the refused insert mutated: {later:?}"
    );
    assert_eq!(pool.poison().class(), Some(Sqlstate::InternalError));
    let got = tree.get(&key).expect_err("get on a stopped store");
    assert!(
        matches!(got, StoreError::Stopped(Sqlstate::InternalError)),
        "{got:?}"
    );
}

/// §15.1's row I-ROOT-STABLE at A-4a (card A-4a-C, Work 7; S-STORE §6.3: "A
/// tree's root LPID is fixed when the tree is created and never changes";
/// "Root split: move the root's cells into two new pages and rewrite the root
/// as an inner page with two children"). At 4096 bytes, maximum cells whose
/// user keys share all but their last 4 bytes (a big-endian counter,
/// ascending), so separators are long, are inserted until three root splits
/// (height 4), at most 20,000 of them; after each insert that fired one the
/// root is the original LPID, a descent from that LPID reads every inserted
/// entry, and `check` passes. Mutant ROOT-MOVES.
#[test]
fn row_i_root_stable() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let steer = Steer::new();
    steer.restart_budget(1_000_000);
    let tree = BTree::create_with_hook(&pool, steer.hook()).expect("a tree");
    let original = tree.root();
    let k_len = page::k_max(4096) - 10;
    let value = live(&vec![0u8; page::v_inline(4096) - 1]).expect("a maximum value");
    let mut splits = 0usize;
    let mut seen = 0usize;
    let mut done = false;
    for i in 0..20_000u64 {
        if done {
            break;
        }
        let mut user = vec![0x41; k_len - 4];
        user.extend(counter_bytes(i, 4).expect("a counter"));
        let key = entry::entry_key(&user, 5);
        assert_eq!(key.len(), page::k_max(4096), "a maximum cell's key");
        assert!(
            matches!(tree.insert(&key, &value, 0), Ok(Inserted::New)),
            "insert {i}"
        );
        let fired = steer
            .log()
            .iter()
            .skip(seen)
            .filter(|e| matches!(e, TreeEvent::RootSplit { .. }))
            .count();
        seen = steer.log().len();
        if fired > 0 {
            splits += fired;
            assert_eq!(fired, 1, "one root split per insert, at {i}");
            assert_eq!(tree.root(), original, "the root LPID after split {splits}");
            let stats = tree.check().expect("the tree checks after a root split");
            assert_eq!(stats.height, splits + 1, "the height after split {splits}");
            // A descent from the original LPID reads every inserted entry.
            let from_original = BTree::at(&pool, original);
            for j in 0..=i {
                let mut user = vec![0x41; k_len - 4];
                user.extend(counter_bytes(j, 4).expect("a counter"));
                let want = entry::entry_key(&user, 5);
                assert_eq!(
                    from_original
                        .get(&want)
                        .expect("a get from the original root"),
                    Some(value.clone()),
                    "entry {j} after split {splits}"
                );
            }
            if splits == 3 {
                leak_check(&pool, std::slice::from_ref(&tree)).expect("no leak");
                done = true;
            }
        }
    }
    assert_eq!(splits, 3, "three root splits in 20,000 inserts");
    assert_eq!(
        tree.check().expect("the tree checks").height,
        4,
        "height 4 after three"
    );
}
