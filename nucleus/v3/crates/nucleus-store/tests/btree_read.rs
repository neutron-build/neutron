//! The reader's descent on `btree` (card A-4a-B, Work 11; S-STORE §6.2, §5.3,
//! §5.4, §6.6): `get` and `seek_ge` against a `BTreeMap` on built trees at
//! every page size, resident and cold; the two races that are card evidence
//! for S-STORE §15.1's `t_root_latch_fair` cold variant; the height bound's
//! descent half; the reads that never poison; and the two height seams.
//!
//! Each threaded test: a 34-frame store at 4096 bytes, fanout 4 (`F_min(1)`),
//! `std::thread::scope`, a `Pauser` installed with `set_hook`. Every pause
//! names what each party holds there. The controller records what it sees,
//! releases every paused thread, joins, and only then asserts; while a thread
//! is paused it calls the pool only in ways that cannot wait on what that
//! thread holds. No test waits on time.
//!
//! Mutants: SEEK-BOUND-EXCLUSIVE (`get_seek_on_built_trees`),
//! READER-IO-UNDER-LATCH (`reader_restarts_on_cold_child`),
//! READER-WAIT-UNDER-LATCH (`reader_waits_for_load_unlatched`),
//! HEIGHT-DESCENT-UNCHECKED and H-LOWER-IGNORED (`reader_height_bound`),
//! READ-POISONS (`read_faults_never_poison`), H-LOWER-IGNORED
//! (`height_bound_seams`), H-MIN-IGNORED (`test_h_min_knob`).

mod btree_support;
mod buf_support;

use std::collections::BTreeMap;

use btree_support::{
    FANOUT, PS, Shape, Steer, TS, TreeFile, build, ek, evict_all, evict_out, f_min, height_for,
    invalid, leaf, over, pin, prefix_of, probe, store, store_at_floor, upper_of, value_of, walk,
};
use buf_support::{Event, Pauser, spawn};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, TreeEvent};
use nucleus_store::buf::{Fault, FaultPoint, Hold, HookPoint, PageKey, Pool};
use nucleus_store::poison::Sqlstate;

/// The seed of the test's random byte strings: fixed, so a failure replays.
const SEED: u64 = 0x5EED_A4A0_4B00_0011;

/// A leaf of the user keys `a..=b` at `TS`, each with its value.
fn leaf_of(a: u64, b: u64) -> Result<Shape, StoreError> {
    leaf(&(a..=b).map(|u| (u, TS)).collect::<Vec<_>>())
}

/// The card's tree of height 1: a leaf root holding one entry.
fn shape_h1() -> Result<Shape, StoreError> {
    leaf_of(1, 1)
}

/// The card's tree of height 2: a root over three leaves of three.
fn shape_h2() -> Result<Shape, StoreError> {
    over(vec![leaf_of(1, 3)?, leaf_of(4, 6)?, leaf_of(7, 9)?])
}

/// The card's tree of height 3: a root over two inner pages, each over four
/// leaves of five.
fn shape_h3() -> Result<Shape, StoreError> {
    let mut inners: Vec<Shape> = Vec::new();
    for i in 0..2u64 {
        let first = 1 + i * 20;
        let mut leaves: Vec<Shape> = Vec::new();
        for j in 0..4u64 {
            leaves.push(leaf_of(first + j * 5, first + j * 5 + 4)?);
        }
        inners.push(over(leaves)?);
    }
    over(inners)
}

/// The oracle: a `BTreeMap` of the entry keys `1..=entries` at `TS` to their
/// values, built from the shapes' own rule and from nothing of the tree's.
fn oracle_of(entries: u64) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, StoreError> {
    let mut oracle = BTreeMap::new();
    for u in 1..=entries {
        oracle.insert(ek(u, TS), value_of(u)?);
    }
    Ok(oracle)
}

/// A generator of the test's random byte strings (splitmix64): the same seed
/// yields the same strings, so a failure replays.
struct Rng(u64);

impl Rng {
    /// The next word.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `n`.
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// A byte.
    fn byte(&mut self) -> u8 {
        u8::try_from(self.next() & 0xFF).unwrap_or(0)
    }

    /// A random byte string: empty, a user key's prefix, its upper bound or
    /// one of its entry keys, with a tail of random bytes after it.
    fn string(&mut self, user_keys: u64) -> Vec<u8> {
        let mut s = match self.below(4) {
            0 => Vec::new(),
            1 => prefix_of(1 + self.below(user_keys + 4)),
            2 => upper_of(1 + self.below(user_keys + 4)),
            _ => ek(1 + self.below(user_keys + 4), TS + self.below(3)),
        };
        for _ in 0..self.below(12) {
            s.push(self.byte());
        }
        s
    }
}

/// Every read of `get_seek_on_built_trees` on one tree, against the oracle.
fn reads_match(
    tree: &BTree<'_, TreeFile>,
    oracle: &BTreeMap<Vec<u8>, Vec<u8>>,
    height: u32,
    pages: &[u64],
) -> Result<(), StoreError> {
    let user_keys = u64::try_from(oracle.len()).unwrap_or(u64::MAX);
    // `get` of every entry key returns its value.
    for u in 1..=user_keys {
        assert_eq!(
            tree.get(&ek(u, TS))?,
            Some(value_of(u)?),
            "get of user key {u}"
        );
    }
    // Of 20 absent entry keys, none.
    for u in 1..=20u64 {
        assert_eq!(tree.get(&ek(u, TS + 1))?, None, "get of an absent key {u}");
    }
    // `seek_ge` from every entry key, every `prefix(u)` and `upper(u)`, the
    // empty key, and 50 random byte strings.
    let mut froms: Vec<Vec<u8>> = oracle.keys().cloned().collect();
    for u in 1..=user_keys {
        froms.push(prefix_of(u));
        froms.push(upper_of(u));
    }
    froms.push(Vec::new());
    let mut rng = Rng(SEED);
    for _ in 0..50 {
        froms.push(rng.string(user_keys));
    }
    for from in &froms {
        let got = tree.seek_ge(from)?;
        let want = oracle
            // `BTreeMap::range(from..)`'s first, at an owned bound.
            .range(from.to_vec()..)
            .next()
            .map(|(k, v)| (k.clone(), v.clone()));
        assert_eq!(got, want, "seek_ge from {from:?}");
    }
    // `walk` equals the oracle.
    let walked = walk(tree, 200)?;
    let want: Vec<(Vec<u8>, Vec<u8>)> =
        oracle.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    assert_eq!(walked, want, "the walk");
    // `check()` passes with the built height, and `pages()` lists the built
    // pages.
    let stats = match tree.check() {
        Ok(stats) => stats,
        Err(e) => return Err(invalid(&format!("check: {e}"))),
    };
    assert_eq!(
        stats.height,
        usize::try_from(height).unwrap_or(usize::MAX),
        "the height"
    );
    assert_eq!(tree.pages()?, pages.to_vec(), "the pages");
    Ok(())
}

/// A store: its file and its pool.
type Store = (std::sync::Arc<TreeFile>, Pool<TreeFile>);

/// The two races' fixture: the pool, the root, the leaf on the key's path,
/// the key, and the pauser.
type Race = (Pool<TreeFile>, u64, PageKey, Vec<u8>, Pauser);

/// `read_faults_never_poison`'s fixture: the store, the root and the key.
type Cold = (std::sync::Arc<TreeFile>, Pool<TreeFile>, u64, Vec<u8>);

/// A store at 4096 bytes, fanout 4, 34 frames: `F_min(1)`.
fn one_caller_store() -> Result<Store, StoreError> {
    assert_eq!(f_min(1, 5), 34);
    store(4096, 34, FANOUT, 1)
}

/// At every page size, `build` trees of heights 1, 2 and 3 holding 1, 9 and 40
/// entries; every read equals the oracle; then `evict_all` and the same reads
/// again, every page loading cold.
#[test]
fn get_seek_on_built_trees() {
    for ps in PS {
        let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
        let shapes = [
            (1u32, shape_h1(), 1u64),
            (2, shape_h2(), 9),
            (3, shape_h3(), 40),
        ];
        for (height, shape, entries) in shapes {
            let shape = shape.expect("the shape");
            let start = pool.lpid_stats().expect("stats").next_lpid;
            let root = build(&pool, &shape).expect("the built tree");
            let tree = BTree::at(&pool, root);
            let oracle = oracle_of(entries).expect("the oracle");
            let pages: Vec<u64> = (start..start + shape.page_count()).collect();
            reads_match(&tree, &oracle, height, &pages).expect("reads on resident pages");
            evict_all(&pool).expect("everything evicted");
            assert_eq!(pool.stats().expect("stats").resident, 0);
            reads_match(&tree, &oracle, height, &pages).expect("reads on cold pages");
        }
    }
}

/// The fixture of the two races: a height-2 built tree, the leaf on key 4's
/// path evicted, and a `Pauser` on the pool. Answers the pool, the root, the
/// leaf and the key.
fn race_fixture() -> Result<Race, StoreError> {
    let (_file, pool) = one_caller_store()?;
    let shape = shape_h2()?;
    let start = pool.lpid_stats()?.next_lpid;
    let root = build(&pool, &shape)?;
    let leaf = PageKey::Lpid(start + shape.leaf_position(1).ok_or_else(|| invalid("no leaf"))?);
    let key = ek(4, TS);
    let pauser = Pauser::new();
    pool.set_hook(Some(pauser.hook()));
    Ok((pool, root, leaf, key, pauser))
}

/// A reader under the root meets a non-resident child (card evidence for
/// READER-IO-UNDER-LATCH; S-STORE §15.1's cold variant, judged at A-4a-E):
/// the reader releases the root's latch before it loads the leaf.
#[test]
fn reader_restarts_on_cold_child() {
    let (pool, root, leaf, key, pauser) = race_fixture().expect("the fixture");
    // The controller's pin on the root, taken before T1 started.
    let root_pin = pin(&pool, PageKey::Lpid(root), &Hold::nothing()).expect("the root pinned");
    evict_out(&pool, leaf).expect("the leaf evicted");
    pauser.pause_at(HookPoint::LoadPublished, leaf);
    let steer = Steer::new();
    let (event, probe_at_pause, got) = std::thread::scope(|s| {
        // T1 runs `get(k)`.
        let t1 = spawn(s, &pauser, "T1", || {
            BTree::at(&pool, root).with_hook(steer.hook()).get(&key)
        });
        let event = pauser.next_event();
        // At the pause the controller holds its root pin, probes it, records,
        // releases; it joins before the test asserts.
        let probe_at_pause: Option<Result<bool, String>> = match &event {
            Event::Arrived(point, at, _) if *point == HookPoint::LoadPublished && *at == leaf => {
                Some(probe(&root_pin).map_err(|e| format!("{e:?}")))
            }
            _ => None,
        };
        pauser.release_all();
        let got = t1.join();
        (event, probe_at_pause, got)
    });
    assert!(
        matches!(event, Event::Arrived(point, at, _) if point == HookPoint::LoadPublished && at == leaf),
        "T1 did not pause at the leaf's LoadPublished: {event:?}"
    );
    assert_eq!(
        probe_at_pause,
        Some(Ok(true)),
        "the reader holds the root's latch while it loads the leaf"
    );
    let got = got.expect("T1 did not panic").expect("get");
    assert_eq!(got, Some(value_of(4).expect("the value")));
    assert_eq!(steer.log(), vec![TreeEvent::ReaderRestart { cold: leaf }]);
}

/// A reader finds the page it needs being loaded by another thread (card
/// evidence for READER-WAIT-UNDER-LATCH; the cold variant's second run): the
/// reader releases the root's latch before it waits for that load.
#[test]
fn reader_waits_for_load_unlatched() {
    let (pool, root, leaf, key, pauser) = race_fixture().expect("the fixture");
    // The controller's pin on the root, taken before either thread started.
    let root_pin = pin(&pool, PageKey::Lpid(root), &Hold::nothing()).expect("the root pinned");
    evict_out(&pool, leaf).expect("the leaf evicted");
    pauser.pause_at(HookPoint::LoadPublished, leaf);
    pauser.report(HookPoint::LoadWaiting, leaf);
    let steer = Steer::new();
    let (arrived, seen, probe_at_report, got) = std::thread::scope(|s| {
        // T2, a test-only pin (S3), loads the leaf and is paused once its
        // frame is published.
        let t2 = spawn(s, &pauser, "T2", || {
            pool.pin_page(leaf, &Hold::nothing()).map(|_| ())
        });
        let arrived = pauser.next_event();
        // Then T1 reads.
        let t1 = spawn(s, &pauser, "T1", || {
            BTree::at(&pool, root).with_hook(steer.hook()).get(&key)
        });
        // T1's `LoadWaiting` for the leaf: T2 is the loader and fires none.
        let seen = pauser.next_event();
        let probe_at_report: Option<Result<bool, String>> = match &seen {
            Event::Seen(point, at, _) if *point == HookPoint::LoadWaiting && *at == leaf => {
                Some(probe(&root_pin).map_err(|e| format!("{e:?}")))
            }
            _ => None,
        };
        pauser.release_all();
        let loaded = t2.join();
        let got = t1.join();
        let _ = loaded;
        (arrived, seen, probe_at_report, got)
    });
    assert!(
        matches!(arrived, Event::Arrived(point, at, _) if point == HookPoint::LoadPublished && at == leaf),
        "T2 did not pause at the leaf's LoadPublished: {arrived:?}"
    );
    assert!(
        matches!(seen, Event::Seen(point, at, _) if point == HookPoint::LoadWaiting && at == leaf),
        "T1 did not report LoadWaiting for the leaf: {seen:?}"
    );
    assert_eq!(
        probe_at_report,
        Some(Ok(true)),
        "the reader holds the root's latch while it waits for the load"
    );
    let got = got.expect("T1 did not panic").expect("get");
    assert_eq!(got, Some(value_of(4).expect("the value")));
    assert_eq!(steer.log(), vec![TreeEvent::ReaderRestart { cold: leaf }]);
}

/// The descent half of HEIGHT-DESCENT-UNCHECKED (`t_height_bound` in full is
/// A-4a-C's): a tree taller than the lowered bound answers 53200 before the
/// pin at depth `H + 1`, and nothing poisons.
#[test]
fn reader_height_bound() {
    let (_file, pool) = one_caller_store().expect("a store");
    // X, of height 3, and Y, of height 1 (S5).
    let x = build(&pool, &shape_h3().expect("X's shape")).expect("X built");
    let y = build(&pool, &shape_h1().expect("Y's shape")).expect("Y built");
    let tx = BTree::at(&pool, x);
    let ty = BTree::at(&pool, y);
    pool.lower_height_bound_for_tests(2)
        .expect("the bound lowered");
    match tx.get(&ek(1, TS)) {
        Err(e) if matches!(e, StoreError::HeightBound { depth: 3, bound: 2 }) => {
            assert_eq!(e.sqlstate().code(), "53200");
        }
        other => panic!("an entry of X under the bound 2: {other:?}"),
    }
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's 53200 poisons nothing"
    );
    assert_eq!(
        ty.get(&ek(1, TS)).expect("Y's entry under the bound 2"),
        Some(value_of(1).expect("the value"))
    );
    let err = tx.check().expect_err("check names the bound");
    assert!(err.contains("height bound 2"), "unexpected message: {err}");
    assert_eq!(pool.poison().class(), None);
}

/// The fixture of `read_faults_never_poison`: a height-2 built tree,
/// `evict_all`, then the root and the leaf's MapLeaf pinned resident again, so
/// the next `read_at` is the leaf's own load ("a key whose leaf loads through
/// that read").
fn cold_leaf() -> Result<Cold, StoreError> {
    let (file, pool) = one_caller_store()?;
    let shape = shape_h2()?;
    let start = pool.lpid_stats()?.next_lpid;
    let root = build(&pool, &shape)?;
    let leaf = start + shape.leaf_position(1).ok_or_else(|| invalid("no leaf"))?;
    let key = ek(4, TS);
    evict_all(&pool)?;
    // The leaf on the key's path stays cold; the pages above it are made
    // resident again, with no other read.
    drop(pin(&pool, PageKey::Lpid(root), &Hold::nothing())?);
    drop(pin(
        &pool,
        PageKey::MapLeaf(leaf / FANOUT),
        &Hold::nothing(),
    )?);
    Ok((file, pool, root, key))
}

/// A client read's device damage never poisons (S-STORE §9.2; mutant
/// READ-POISONS): a failed read and a page that fails §3.3 give their error
/// and leave the store usable; and an XX000, which marks wherever it is
/// raised, ends the read at once.
#[test]
fn read_faults_never_poison() {
    for flip in [false, true] {
        let (file, pool, root, key) = cold_leaf().expect("the fixture");
        let tree = BTree::at(&pool, root);
        // The next `read_at`: the leaf's load.
        let n = file.reads() + 1;
        if flip {
            file.flip_read_at(n);
        } else {
            file.fail_read_at(n);
        }
        let first = tree.get(&key).expect_err("the leaf's load meets the fault");
        if flip {
            assert!(matches!(first, StoreError::Corrupt(_)), "{first:?}");
            assert_eq!(first.sqlstate().code(), "XX001");
        } else {
            assert!(matches!(first, StoreError::Env(_)), "{first:?}");
            assert_eq!(first.sqlstate().code(), "58030");
        }
        assert_eq!(
            pool.poison().class(),
            None,
            "a client read's {first:?} poisoned the store"
        );
        // The fault was spent: the same read returns the entry.
        assert_eq!(
            tree.get(&key).expect("the second read"),
            Some(value_of(4).expect("the value"))
        );
    }
    // Third: an XX000 from A-3c-B's `PinHit` fault makes `get` return it at
    // once, with no `ReaderRestart`, and the store is poisoned.
    let (_file, pool, root, key) = cold_leaf().expect("the fixture");
    let steer = Steer::new();
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    pool.set_fault(Some(Fault {
        point: FaultPoint::PinHit,
        key: PageKey::Lpid(root),
    }));
    let got = tree.get(&key).expect_err("the injected fault");
    assert!(matches!(got, StoreError::Internal(_)), "{got:?}");
    assert_eq!(got.sqlstate().code(), "XX000");
    assert!(
        steer.log().is_empty(),
        "the read restarted: {:?}",
        steer.log()
    );
    assert_eq!(pool.poison().class(), Some(Sqlstate::InternalError));
}

/// The two height seams of `buf` (card A-4a-B, Work 2; R-1-memory §4.2,
/// §4.5): `height_bound` is the open's `H`, and a test build lowers it while
/// `sizing()` keeps reporting the open's numbers; outside `1..=H` the call is
/// an engine invariant violation.
#[test]
fn height_bound_seams() {
    let (_file, pool) = one_caller_store().expect("a store");
    let sizing = pool.sizing();
    assert_eq!(height_for(34, 1, 5), 5);
    assert_eq!((sizing.height, sizing.height_floor), (5, 5));
    // The build's `s` and `n_s`, as the fixtures' formulas state them.
    assert_eq!((sizing.step2_frames, sizing.own_threads), (1, 0));
    assert_eq!(pool.height_bound(), 5);
    assert_eq!(pool.sizing().height, 5);
    pool.lower_height_bound_for_tests(3)
        .expect("the bound lowered to 3");
    assert_eq!(pool.height_bound(), 3);
    assert_eq!(pool.sizing().height, 5);
    for h in [0u32, 6] {
        let (_file, pool) = one_caller_store().expect("a fresh store");
        let err = pool
            .lower_height_bound_for_tests(h)
            .expect_err("a bound outside 1..=H is refused");
        assert!(matches!(err, StoreError::Invalid(_)), "{err:?}");
        assert_eq!(err.sqlstate().code(), "XX000");
        assert_eq!(pool.poison().class(), Some(Sqlstate::InternalError));
    }
}

/// R-1-memory §4.2's "A test build may lower `H_min`" (Work 2's third seam):
/// a pool at its `F_min` for the lowered floor opens there and reports the
/// floor's height; one frame below is refused with the floor's minimum, and
/// the default floor still refuses it with its own.
#[test]
fn test_h_min_knob() {
    assert_eq!(f_min(1, 3), 26);
    assert_eq!(height_for(26, 1, 3), 3);
    let (_file, pool) = store_at_floor(4096, 26, FANOUT, 1, 3).expect("it opens at 26 frames");
    let sizing = pool.sizing();
    assert_eq!((sizing.height, sizing.height_floor), (3, 3));
    assert_eq!(pool.height_bound(), 3);
    match store_at_floor(4096, 25, FANOUT, 1, 3) {
        Err(e) => {
            assert!(
                matches!(
                    e,
                    StoreError::BelowMinimum {
                        frames: 25,
                        minimum: 26
                    }
                ),
                "{e:?}"
            );
            assert_eq!(e.sqlstate().code(), "53200");
        }
        Ok(_) => panic!("a pool one frame below the lowered floor opened"),
    }
    match store(4096, 26, FANOUT, 1) {
        Err(e) => assert!(
            matches!(
                e,
                StoreError::BelowMinimum {
                    frames: 26,
                    minimum: 34
                }
            ),
            "{e:?}"
        ),
        Ok(_) => panic!("a pool below the default floor opened"),
    }
}
