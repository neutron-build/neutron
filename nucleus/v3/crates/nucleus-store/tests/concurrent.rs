//! `concurrent_writers_and_readers`, ported onto `btree` (card A-4a-D, Work 2;
//! the seed's `tests/concurrent.rs`, card X-0 Work 6, which it replaces): 8
//! writers over interleaved key spaces (`k % 8 == t`, so every leaf and inner
//! page is shared), each with its own model, and 4 readers walking windows
//! until the writers set a stop flag.
//!
//! Phase 1 inserts one version of each own key; phase 2 makes three rounds
//! per key of a tombstone, a new version or a `newest_at` read against the
//! own model (S-STORE §6.5: a logical delete is a tombstone insert). Each
//! writer's timestamps are `1 + t + 8·seq`: unique across writers, increasing
//! per writer and never 0. Every value encodes its key, its writer and its
//! sequence, so a reader checks that each value decodes and agrees with its
//! entry key: a torn or misrouted value fails that check. At the end each
//! writer's keys read as its model, `check()` passes, `leak_check` passes and
//! the store was never poisoned.
//!
//! The store is 8192 bytes with 512 frames for 12 callers (`F_min(12)` =
//! 364) and fanout 510. The stop flag is the only signal between threads: a
//! reader repeats its walks until it is set, and every other wait is a join.
//! No thread asserts: each answers a `Result`, and the test asserts after the
//! joins, so a failing writer cannot leave a reader walking. The seed's pause
//! between scans and its `E0_TRACE` read are gone. Every insert passes `w = 0`.

mod btree_support;

use std::sync::atomic::{AtomicBool, Ordering};

use btree_support::{TreeFile, f_min, leak_check, live, newest_at, store, tomb, ukey};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::btree::Inserted;
use nucleus_store::buf::Pool;
use nucleus_store::entry;

/// The writers: each owns the user keys `k < KEY_SPACE` with `k % WRITERS`
/// its index.
const WRITERS: u64 = 8;

/// The readers.
const READERS: u64 = 4;

/// The user keys: `k.to_be_bytes()` for `k < KEY_SPACE`.
const KEY_SPACE: u64 = 24_000;

/// The page size of the store.
const PS: u32 = 8192;

/// The store's frames: `F_min(12)` = 364 at the build's height floor.
const FRAMES: u32 = 512;

/// The map's fanout: 510 entries at 8 KiB (S-STORE §4.1).
const FANOUT: u64 = 510;

/// The rounds of the second phase, each over every own key.
const ROUNDS: u64 = 3;

/// The bytes of a live value that are not its filler: the key, the writer
/// and the sequence.
const VALUE_HEAD: usize = 17;

/// Deterministic splitmix64, the seed's stream.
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

    /// A number below `n`.
    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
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

/// A value that encodes its own key, its writer and its sequence: the key's
/// 8 bytes, the writer's byte, the sequence's 8 bytes, then writer-tagged
/// filler whose length is the sequence modulo 64.
fn value_of(key: u64, writer: u64, seq: u64) -> Vec<u8> {
    let mut v = key.to_be_bytes().to_vec();
    v.push(writer as u8);
    v.extend_from_slice(&seq.to_be_bytes());
    v.extend(std::iter::repeat_n((seq % 251) as u8, (seq % 64) as usize));
    v
}

/// A user key as written, 8 big-endian bytes, read back as its `u64`.
fn user_as_u64(user: &[u8]) -> Result<u64, StoreError> {
    let bytes: [u8; 8] = user
        .try_into()
        .map_err(|_| invalid("a user key that is not 8 bytes"))?;
    Ok(u64::from_be_bytes(bytes))
}

/// One writer's model: for each own key, the body of its newest live value,
/// or `None` when a tombstone is its newest version. Key `k` is at `k /
/// WRITERS`.
type Model = Vec<Option<Vec<u8>>>;

/// The ts of writer `t`'s entry number `seq`.
fn ts_of(t: u64, seq: u64) -> u64 {
    1 + t + WRITERS * seq
}

/// Write the next version of key `k` as writer `t`: a tombstone, or a live
/// value that encodes the key, the writer and the sequence. The model and the
/// counter move with the tree.
fn put(
    tree: &BTree<'_, TreeFile>,
    model: &mut Model,
    t: u64,
    k: u64,
    seq: &mut u64,
    tombstone: bool,
) -> Result<(), String> {
    *seq += 1;
    let ts = ts_of(t, *seq);
    let key = entry::entry_key(&ukey(k), ts);
    let value = if tombstone {
        tomb().map_err(said)?
    } else {
        live(&value_of(k, t, *seq)).map_err(said)?
    };
    let out = tree.insert(&key, &value, 0).map_err(said)?;
    if out != Inserted::New {
        return Err(format!(
            "writer {t}: the entry of key {k} at ts {ts} gave {out:?}"
        ));
    }
    let at = usize::try_from(k / WRITERS).map_err(|_| said("a key index"))?;
    let slot = model
        .get_mut(at)
        .ok_or_else(|| format!("writer {t}: key {k} is not own"))?;
    *slot = if tombstone {
        None
    } else {
        Some(value_of(k, t, *seq))
    };
    Ok(())
}

/// Read key `k` as writer `t` and compare it with the model.
fn own_key_reads(tree: &BTree<'_, TreeFile>, model: &Model, t: u64, k: u64) -> Result<(), String> {
    let at = usize::try_from(k / WRITERS).map_err(|_| said("a key index"))?;
    let want = model
        .get(at)
        .ok_or_else(|| format!("writer {t}: key {k} is not own"))?
        .as_ref()
        .map(|body| live(body).map_err(said))
        .transpose()
        .map_err(said)?;
    let got = newest_at(tree, k, u64::MAX - 1).map_err(said)?;
    if got != want {
        return Err(format!(
            "writer {t}: key {k} reads {got:?} where the model has {want:?}"
        ));
    }
    Ok(())
}

/// One writer `t`: phase 1 inserts one version of each own key, in a
/// per-thread random order; phase 2 makes `ROUNDS` rounds over the own keys,
/// each round in a fresh order, of a tombstone, a new version or a read
/// against the model. Answers the model.
fn writer(pool: &Pool<TreeFile>, root: u64, t: u64) -> Result<Model, String> {
    let tree = BTree::at(pool, root);
    let mut rng = Sm::new(0xDEAD_0000 + t);
    let order: Vec<u64> = (0..KEY_SPACE).filter(|k| k % WRITERS == t).collect();
    let mut model: Model = vec![None; order.len()];
    let mut order = order;
    shuffle(&mut order, &mut rng);
    let mut seq = 0u64;
    for &k in &order {
        put(&tree, &mut model, t, k, &mut seq, false)?;
    }
    for round in 0..ROUNDS {
        shuffle(&mut order, &mut rng);
        for &k in &order {
            let pick = rng.below(3);
            if pick == 0 || (round == 0 && k % 3 == 0) {
                // A delete, as the seed's: a third by the draw, and in the
                // first round every third key, so tombstones surely happen.
                put(&tree, &mut model, t, k, &mut seq, true)?;
            } else if pick == 1 {
                put(&tree, &mut model, t, k, &mut seq, false)?;
            } else {
                own_key_reads(&tree, &model, t, k)?;
            }
        }
    }
    Ok(model)
}

/// Walk the window of user keys `[lo, hi)`: every entry from the prefix of
/// `lo` up to the upper bound of `hi − 1` (§7.2), by `seek_ge` from each
/// entry's successor, at most `ROUNDS + 1` versions per key. Every entry key
/// is strictly above the one before it; every entry key decodes to a key of
/// the window at a ts of the writer owning it; every value decodes, and a
/// live one names the entry's key, writer and sequence.
fn window(tree: &BTree<'_, TreeFile>, lo: u64, hi: u64) -> Result<(), String> {
    let mut from = entry::prefix(&ukey(lo));
    let end = entry::upper(&ukey(hi - 1));
    let width = usize::try_from(hi - lo).map_err(|_| said("a window width"))?;
    let bound = (ROUNDS as usize + 1) * width;
    let mut seen = 0usize;
    let mut last: Option<Vec<u8>> = None;
    loop {
        let Some((k, v)) = tree.seek_ge(&from).map_err(said)? else {
            return Ok(());
        };
        if k >= end {
            return Ok(());
        }
        if seen >= bound {
            return Err(format!(
                "the window [{lo}, {hi}) passed its bound of {bound} entries"
            ));
        }
        seen += 1;
        if let Some(before) = &last
            && *before >= k
        {
            return Err(format!("the walk went back: {before:?} is not below {k:?}"));
        }
        last = Some(k.clone());
        check_entry(lo, hi, &k, &v)?;
        from = k;
        from.push(0x00);
    }
}

/// The reader's check of one entry of the window `[lo, hi)`.
fn check_entry(lo: u64, hi: u64, k: &[u8], v: &[u8]) -> Result<(), String> {
    let (user, ts) = entry::decode_key(k).map_err(said)?;
    let u = user_as_u64(&user).map_err(said)?;
    if u < lo || u >= hi {
        return Err(format!("entry {k:?} is user key {u}, outside [{lo}, {hi})"));
    }
    let t = u % WRITERS;
    if ts == 0 || ts % WRITERS != (1 + t) % WRITERS {
        return Err(format!(
            "entry {k:?} is user key {u} at ts {ts}, which no writer owns"
        ));
    }
    let value = entry::decode_value(v).map_err(said)?;
    if value.is_tombstone() {
        return if value.body.is_empty() {
            Ok(())
        } else {
            Err(format!("a tombstone with a body: {k:?}"))
        };
    }
    if !value.is_live() {
        return Err(format!("entry {k:?} holds tag {}", value.tag as u8));
    }
    let body = value.body;
    let head = body
        .get(..VALUE_HEAD)
        .ok_or_else(|| format!("a short value: {k:?}"))?;
    let (key_bytes, rest) = head.split_at(8);
    let (writer_bytes, seq_bytes) = rest.split_at(1);
    if key_bytes != user {
        return Err(format!(
            "a torn or misrouted value: entry {k:?} holds the key {key_bytes:?}"
        ));
    }
    if writer_bytes[0] != t as u8 {
        return Err(format!(
            "entry {k:?} of writer {t}'s key holds writer {}'s value",
            writer_bytes[0]
        ));
    }
    let seq = u64::from_be_bytes(seq_bytes.try_into().map_err(|_| said("a sequence"))?);
    if ts != ts_of(t, seq) {
        return Err(format!(
            "entry {k:?} is at ts {ts} where its sequence {seq} says {}",
            ts_of(t, seq)
        ));
    }
    if body.len() != VALUE_HEAD + (seq % 64) as usize {
        return Err(format!("entry {k:?} holds a value of {} bytes", body.len()));
    }
    Ok(())
}

/// One reader `r`: windows from its own stream until the stop flag is set.
fn reader(pool: &Pool<TreeFile>, root: u64, r: u64, stop: &AtomicBool) -> Result<(), String> {
    let tree = BTree::at(pool, root);
    let mut rng = Sm::new(0xBEEF_0000 + WRITERS + r);
    while !stop.load(Ordering::Relaxed) {
        let lo = rng.below(KEY_SPACE);
        let width = 1 + rng.below(1_000);
        window(&tree, lo, (lo + width).min(KEY_SPACE))?;
    }
    Ok(())
}

/// Sets the stop flag when dropped, so the readers end on every path out of
/// the scope that spawned them, a panic included.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Fisher–Yates with the stream.
fn shuffle(keys: &mut [u64], rng: &mut Sm) {
    for i in (1..keys.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        keys.swap(i, j);
    }
}

/// The seed's 8-writer, 4-reader test on the B+tree, the deletes as
/// tombstones and the seed's range scans as window walks.
#[test]
fn concurrent_writers_and_readers() {
    assert_eq!(f_min(12, 5), 364);
    let (_file, pool) = store(PS, FRAMES, FANOUT, (WRITERS + READERS) as u32).expect("a store");
    let tree = BTree::create(&pool).expect("a tree");
    let root = tree.root();
    let stop = AtomicBool::new(false);
    let (written, read) = std::thread::scope(|s| {
        let _stop = StopOnDrop(&stop);
        let writers: Vec<_> = (0..WRITERS)
            .map(|t| {
                let pool = &pool;
                move || writer(pool, root, t)
            })
            .map(|f| s.spawn(f))
            .collect();
        let readers: Vec<_> = (0..READERS)
            .map(|r| {
                let (pool, stop) = (&pool, &stop);
                move || reader(pool, root, r, stop)
            })
            .map(|f| s.spawn(f))
            .collect();
        let written: Vec<Result<Model, String>> = writers
            .into_iter()
            .map(|h| match h.join() {
                Ok(out) => out,
                Err(e) => Err(format!("a writer panicked: {e:?}")),
            })
            .collect();
        // The writers are done: the readers stop.
        stop.store(true, Ordering::Release);
        let read: Vec<Result<(), String>> = readers
            .into_iter()
            .map(|h| match h.join() {
                Ok(out) => out,
                Err(e) => Err(format!("a reader panicked: {e:?}")),
            })
            .collect();
        (written, read)
    });
    for (t, out) in written.iter().enumerate() {
        assert!(out.as_ref().is_ok(), "writer {t}: {out:?}");
    }
    for (r, out) in read.iter().enumerate() {
        assert!(out.as_ref().is_ok(), "reader {r}: {out:?}");
    }

    // Each writer's keys read as its model.
    for (t, model) in written.into_iter().enumerate() {
        let model = model.expect("a writer's model");
        let t = t as u64;
        for k in (0..KEY_SPACE).filter(|k| k % WRITERS == t) {
            own_key_reads(&tree, &model, t, k).expect("an own key reads as its model");
        }
    }
    let stats = tree.check().expect("check()");
    assert!(stats.height >= 2, "{stats:?}");
    leak_check(&pool, std::slice::from_ref(&tree)).expect("no leak");
    assert_eq!(pool.poison().class(), None, "the store was poisoned");
}
