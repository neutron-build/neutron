//! `big_insert_delete_scan`, ported onto `btree` (card A-4a-D, Work 2; the
//! seed's `tests/big.rs`, card X-0 Work 6, which it replaces): 200,000
//! random 8-byte user keys with 0–300-byte values, one version each, then
//! 50,000 tombstones of randomly chosen inserted keys (S-STORE §6.5: a
//! logical delete is a tombstone insert); the walk reduced to each key's
//! newest version equals the model; `newest_at` of every 997th key; and
//! `check()` finds a tree of height 3 or more, more than 2,000 pages and a
//! fill below 1.
//!
//! One thread over a 64-frame store at 8192 bytes (`F_min(1)` = 34), fanout
//! 510, so the tree (thousands of pages) evicts constantly: the dirty
//! write-back path runs on nearly every descent. Every insert passes `w = 0`,
//! which prunes nothing, so the walk holds every version ever inserted.

mod btree_support;

use std::collections::BTreeMap;

use btree_support::{TreeFile, f_min, leak_check, live, newest_at, store, tomb, walk};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::btree::Inserted;
use nucleus_store::entry;

/// The page size of the store.
const PS: u32 = 8192;

/// The store's frames: the seed's capacity, and `F_min(1)` = 34.
const FRAMES: u32 = 64;

/// The map's fanout: 510 entries at 8 KiB (S-STORE §4.1).
const FANOUT: u64 = 510;

/// The inserts of the first phase.
const INSERTS: usize = 200_000;

/// The tombstones of the second phase.
const TOMBSTONES: usize = 50_000;

/// The ts of every first version, and of every tombstone.
const TS: u64 = 2;
const TOMB_TS: u64 = 3;

/// Deterministic splitmix64 (no external RNG dependency), the seed's stream.
struct Sm(u64);

impl Sm {
    /// A new stream from a seed.
    fn new(seed: u64) -> Self {
        Sm(seed)
    }

    /// The next value in the stream.
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value of `len` random bytes.
    fn value(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next_u64() as u8).collect()
    }
}

/// An `Invalid` error with `what`: the form a fixture's own refusals take.
fn invalid(what: &str) -> StoreError {
    StoreError::Invalid(what.to_string())
}

/// A user key as written, 8 big-endian bytes, read back as its `u64`.
fn user_as_u64(user: &[u8]) -> Result<u64, StoreError> {
    let bytes: [u8; 8] = user
        .try_into()
        .map_err(|_| invalid("a user key that is not 8 bytes"))?;
    Ok(u64::from_be_bytes(bytes))
}

/// Each user key's newest version, as the walk and the model state it: the
/// body of a live value, or `None` for a tombstone.
type View = BTreeMap<u64, Option<Vec<u8>>>;

/// The walk of `tree`, reduced to each user key's newest version: the first
/// entry of a group, since entry keys order a group's versions newest first
/// (§7.2). A live entry value gives `Some` of its body; a tombstone `None`.
/// Answers the view and how many entries the walk held.
fn newest_per_key(tree: &BTree<'_, TreeFile>) -> Result<(View, usize), StoreError> {
    let mut view: View = BTreeMap::new();
    let walked = walk(tree, INSERTS + TOMBSTONES + 1)?;
    for (k, v) in &walked {
        let (user, ts) = entry::decode_key(k)?;
        let u = user_as_u64(&user)?;
        if ts != TS && ts != TOMB_TS {
            return Err(invalid(&format!(
                "an entry of user key {u} at ts {ts}, which no phase wrote"
            )));
        }
        if view.contains_key(&u) {
            continue;
        }
        let value = entry::decode_value(v)?;
        let newest = if value.is_live() {
            Some(value.body.to_vec())
        } else {
            None
        };
        view.insert(u, newest);
    }
    Ok((view, walked.len()))
}

/// The seed's 200k-insert, 50k-delete test on the B+tree, the deletes as
/// tombstones.
#[test]
fn big_insert_delete_scan() {
    assert_eq!(f_min(1, 5), 34);
    let mut rng = Sm::new(0xE0_E0_E0_E0_E0_E0_E0_E0);
    let (_file, pool) = store(PS, FRAMES, FANOUT, 1).expect("a store");
    let tree = BTree::create(&pool).expect("a tree");
    let mut model: View = BTreeMap::new();

    // 200k random 8-byte keys with random 0–300 byte values, in random
    // order (the splitmix stream is shuffled by construction).
    let keys: Vec<u64> = (0..INSERTS).map(|_| rng.next_u64()).collect();
    for &k in &keys {
        let vlen = (rng.next_u64() % 301) as usize;
        let v = rng.value(vlen);
        let out = tree
            .insert(
                &entry::entry_key(&k.to_be_bytes(), TS),
                &live(&v).expect("a live value"),
                0,
            )
            .expect("the insert");
        assert_eq!(out, Inserted::New, "insert of key {k:#x}");
        let fresh = model.insert(k, Some(v));
        assert!(
            fresh.is_none(),
            "keys must be unique: key {k:#x} inserted twice"
        );
    }
    assert_eq!(model.len(), INSERTS, "keys must be unique");

    // 50k tombstones of randomly chosen inserted keys. A key the tree holds
    // live gets `New`; one already tombstoned gets `Identical` (§9.1), as
    // the seed's second delete of a key removed nothing.
    for _ in 0..TOMBSTONES {
        let k = keys[(rng.next_u64() as usize) % INSERTS];
        let was_live = model[&k].is_some();
        let out = tree
            .insert(
                &entry::entry_key(&k.to_be_bytes(), TOMB_TS),
                &tomb().expect("a tombstone"),
                0,
            )
            .expect("the tombstone");
        assert_eq!(
            out,
            if was_live {
                Inserted::New
            } else {
                Inserted::Identical
            },
            "the tombstone of key {k:#x}"
        );
        model.insert(k, None);
    }

    // The walk, reduced to each key's newest version, equals the model; with
    // `w = 0` it holds every version and every distinct tombstone.
    let tombstoned = model.values().filter(|v| v.is_none()).count();
    let (view, walked) = newest_per_key(&tree).expect("the walk's newest-per-key view");
    assert_eq!(
        walked,
        INSERTS + tombstoned,
        "the walk holds every version and every distinct tombstone"
    );
    assert_eq!(view, model, "the walk's newest-per-key view");

    // Spot reads on both survivors and tombstoned keys.
    for (i, &k) in keys.iter().enumerate() {
        if !i.is_multiple_of(997) {
            continue;
        }
        assert_eq!(
            newest_at(&tree, k, u64::MAX - 1).expect("newest_at"),
            model[&k]
                .as_ref()
                .map(|v| live(v.as_slice()).expect("a live value")),
            "key {k:#x}"
        );
    }

    let stats = tree.check().expect("check() at the end");
    assert!(stats.height >= 3, "{stats:?}");
    assert!(stats.pages > 2_000, "{stats:?}");
    assert!(stats.fill_factor < 1.0, "{stats:?}");
    leak_check(&pool, std::slice::from_ref(&tree)).expect("no leak");
}
