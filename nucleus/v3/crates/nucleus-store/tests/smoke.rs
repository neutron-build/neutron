//! `smoke_insert_get_range_check`, ported onto `btree` (card A-4a-D, Work 2;
//! the seed's `tests/smoke.rs`, card A-0, which it replaces): 5,000 user keys
//! with one version each, each read back with `newest_at`; a window of the
//! walk against the model; then a tombstone for every even key (S-STORE §6.5:
//! a logical delete is a tombstone insert), after which the even keys read
//! absent and the odd keys as before, the full walk reduced to each key's
//! newest version equals the model, and `check()` and `leak_check` pass.
//!
//! The store is 8192 bytes with 64 frames (`F_min(1)` = 34) and fanout 510.
//! Every insert passes `w = 0`, which prunes nothing, so the tree keeps every
//! version written. Mutant COUPLING-EARLY-RELEASE: with W4's safety test
//! always true, the first split of a non-root leaf reaches the plan with no
//! retained parent, an engine invariant violation (XX000) that stops the
//! store, and that insert answers the error.

mod btree_support;

use std::collections::BTreeMap;

use btree_support::{TreeFile, f_min, leak_check, live, newest_at, store, tomb, walk};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::btree::Inserted;
use nucleus_store::entry;

/// The page size of the store.
const PS: u32 = 8192;

/// The store's frames: `F_min(1)` = 34 at the build's height floor.
const FRAMES: u32 = 64;

/// The map's fanout: 510 entries at 8 KiB (S-STORE §4.1), so every page of
/// this tree has its entry on MapLeaf 0.
const FANOUT: u64 = 510;

/// How many user keys: `0..KEYS`, each as 8 big-endian bytes.
const KEYS: u64 = 5_000;

/// The ts of every first version.
const TS: u64 = 2;

/// The ts of every tombstone.
const TOMB_TS: u64 = 3;

/// The model's value of user key `i`: `(i % 251)` repeated `i % 300` times.
fn model_value(i: u64) -> Vec<u8> {
    vec![(i % 251) as u8; (i % 300) as usize]
}

/// A user key as written, `i` as 8 big-endian bytes, read back as `i`.
fn user_as_u64(user: &[u8]) -> Result<u64, StoreError> {
    let bytes: [u8; 8] = user
        .try_into()
        .map_err(|_| invalid("a user key that is not 8 bytes"))?;
    Ok(u64::from_be_bytes(bytes))
}

/// An `Invalid` error with `what`: the form a fixture's own refusals take.
fn invalid(what: &str) -> StoreError {
    StoreError::Invalid(what.to_string())
}

/// The walk of `tree`, reduced to each user key's newest version: the first
/// entry of a group, since entry keys order a group's versions newest first
/// (§7.2). A live entry value gives `Some` of its body; a tombstone `None`.
fn newest_per_key(
    tree: &BTree<'_, TreeFile>,
) -> Result<BTreeMap<u64, Option<Vec<u8>>>, StoreError> {
    let mut view: BTreeMap<u64, Option<Vec<u8>>> = BTreeMap::new();
    for (k, v) in walk(tree, 2 * KEYS as usize + 1)? {
        let (user, _ts) = entry::decode_key(&k)?;
        let u = user_as_u64(&user)?;
        if view.contains_key(&u) {
            continue;
        }
        let value = entry::decode_value(&v)?;
        let newest = if value.is_live() {
            Some(value.body.to_vec())
        } else {
            None
        };
        view.insert(u, newest);
    }
    Ok(view)
}

/// The seed's smoke test on the B+tree: enough keys for leaf splits, inner
/// splits and a root split, then the tombstones, each read as the model says.
#[test]
fn smoke_insert_get_range_check() {
    assert_eq!(f_min(1, 5), 34);
    let (_file, pool) = store(PS, FRAMES, FANOUT, 1).expect("a store");
    let tree = BTree::create(&pool).expect("a tree");
    let mut model: BTreeMap<u64, Vec<u8>> = BTreeMap::new();

    // One version of each key at ts 2.
    for i in 0..KEYS {
        let v = model_value(i);
        let out = tree
            .insert(
                &entry::entry_key(&i.to_be_bytes(), TS),
                &live(&v).expect("a live value"),
                0,
            )
            .expect("the insert");
        assert_eq!(out, Inserted::New, "insert {i}");
        model.insert(i, v);
    }
    // Each key's newest version is its only one.
    for i in 0..KEYS {
        assert_eq!(
            newest_at(&tree, i, u64::MAX - 1).expect("newest_at"),
            Some(live(model[&i].as_slice()).expect("the model's value")),
            "newest_at of key {i}"
        );
    }
    // The walk, restricted to user keys in [1000, 2000), equals the model's.
    let mut window: Vec<(u64, Vec<u8>)> = Vec::new();
    for (k, v) in walk(&tree, KEYS as usize + 1).expect("the walk") {
        let (user, ts) = entry::decode_key(&k).expect("an entry key");
        let u = user_as_u64(&user).expect("a user key");
        assert_eq!(ts, TS, "every entry is at ts {TS}: user key {u}");
        if (1000..2000).contains(&u) {
            window.push((u, v));
        }
    }
    let want: Vec<(u64, Vec<u8>)> = (1000..2000)
        .map(|u| (u, live(model[&u].as_slice()).expect("the model's value")))
        .collect();
    assert_eq!(window, want, "the walk over [1000, 2000)");
    let stats = tree.check().expect("check() after the inserts");
    // 5000 keys of 1–300-byte values fill ~60–150 leaves of 8 KiB; sanity only.
    assert!(stats.pages >= 60, "suspiciously few pages: {stats:?}");
    assert!(
        (2..=4).contains(&stats.height),
        "the height after the inserts: {stats:?}"
    );

    // A tombstone for every even key at ts 3: a logical delete (§6.5).
    for i in (0..KEYS).step_by(2) {
        let out = tree
            .insert(
                &entry::entry_key(&i.to_be_bytes(), TOMB_TS),
                &tomb().expect("a tombstone"),
                0,
            )
            .expect("the tombstone");
        assert_eq!(out, Inserted::New, "tombstone {i}");
        model.remove(&i);
    }
    // The even keys read absent, the odd ones as before.
    for i in 0..KEYS {
        let want = model
            .get(&i)
            .map(|v| live(v.as_slice()).expect("the model's value"));
        assert_eq!(
            newest_at(&tree, i, u64::MAX - 1).expect("newest_at"),
            want,
            "newest_at of key {i} after the tombstones"
        );
    }
    // The full walk, reduced to each key's newest version, equals the model.
    let view = newest_per_key(&tree).expect("the walk's newest-per-key view");
    let want: BTreeMap<u64, Option<Vec<u8>>> =
        (0..KEYS).map(|i| (i, model.get(&i).cloned())).collect();
    assert_eq!(view, want, "the walk's newest-per-key view");

    tree.check().expect("check() at the end");
    leak_check(&pool, std::slice::from_ref(&tree)).expect("no leak");
}
