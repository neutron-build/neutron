//! `prune_marks.rs` (card A-4a): S-STORE §10.3's page-local prune as a
//! function of a leaf's cells and `w` (`prune::marks`), by its rules P1–P5.
//!
//! `prune_marks_exhaustive`: `w = 10`, and every global entry list of one
//! or two user keys `a < b`, each key's group one of 64 shapes (a subset of
//! the versions ts {15, 10, 4}, newest first, each with a tag from {0 live,
//! 1 tombstone, 4 chain}; a chain's body is 16 bytes), with every contiguous
//! window of the list taken as the leaf. For each leaf: (i) `marks` equals
//! an independent implementation of §10.3 written here from the text of
//! P2–P4; (ii) no marked entry has tag 4, 5 or 8, or is provisional; (iii)
//! deleting the marks from the global list is read-equivalent: for each key
//! and each `S` in {10, 12, 15, 20, `u64::MAX − 1`}, the newest ordinary
//! version `≤ S` reads the same (a live value, or absent for a tombstone or
//! nothing). Directed cases add a provisional head (tags 6 and 8, suffix
//! `u64::MAX`) to each group shape, and run `w = 0` on ten lists (nothing
//! marked). `prune_marks_three_keys` is a proptest sample of three-key
//! lists (512 cases, seed `0x0A4A_0003`) through the same (i)–(iii).
//!
//! The oracles are the test's own, over its description of the entries (a
//! key, a ts and a tag), never over `prune::marks` or `entry`:
//! `oracle_marks` is §10.3 "What it may do" by its text, and `read` is
//! §10.2's read rule. `entry::entry_key` encodes the keys of the cells the
//! function under test reads (a value is its tag byte and its body), and
//! nothing else is asked of `entry`.
//!
//! Mutants (S-STORE §15): PRUNE-FIRST-ENTRY, PRUNE-ELIDES-OVER-CHAIN,
//! PRUNE-MARKS-CHAIN, PRUNE-ELIDES-OPEN-GROUP, PRUNE-IGNORES-W,
//! PRUNE-MARKS-PROVISIONAL.

use nucleus_store::entry::{self, Tag};
use nucleus_store::prune;
use proptest::prelude::*;

/// The watermark of the exhaustive part (card A-4a).
const W: u64 = 10;

/// The snapshots (iii) reads at: `w`, and above it up to the greatest
/// commit timestamp (card A-4a).
const SNAPSHOTS: [u64; 5] = [10, 12, 15, 20, u64::MAX - 1];

/// The tag of each byte 0 to 8.
const TAG_BYTES: [Tag; 9] = [
    Tag::Live,
    Tag::Tombstone,
    Tag::LiveKeyChanged,
    Tag::MovedTombstone,
    Tag::Chain,
    Tag::ChainKeyChanged,
    Tag::ProvLive,
    Tag::ProvTombstone,
    Tag::ProvChain,
];

/// One entry of the test's lists, by what §10.3 reads of it: its user key
/// (the list's `key`th), its ts suffix and its value's tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Ver {
    /// Which user key: the index of the key among the list's keys.
    key: u8,
    /// The ts suffix; `u64::MAX` for a provisional entry.
    ts: u64,
    /// The value's tag.
    tag: Tag,
}

/// Whether a tag is a tombstone's (§10.3: "a tombstone ... tag 1 or 3"; a
/// provisional tombstone is not a version).
fn tombstone(tag: Tag) -> bool {
    matches!(tag, Tag::Tombstone | Tag::MovedTombstone)
}

/// Whether a tag is one the prune deletes: "entries that hold no chain
/// reference: tags 0–3".
fn no_chain(tag: Tag) -> bool {
    matches!(
        tag,
        Tag::Live | Tag::Tombstone | Tag::LiveKeyChanged | Tag::MovedTombstone
    )
}

/// The body of an entry's value, by its tag's row (§7.3), and one that
/// tells the entry from another of its tag.
fn body_of(v: &Ver) -> Vec<u8> {
    let head = [v.key, v.ts as u8, (v.ts >> 8) as u8, (v.ts >> 16) as u8];
    match v.tag {
        Tag::Live | Tag::LiveKeyChanged => head.to_vec(),
        Tag::Tombstone | Tag::MovedTombstone => Vec::new(),
        Tag::Chain | Tag::ChainKeyChanged => vec![v.key; 16],
        Tag::ProvLive => vec![v.key; 24],
        Tag::ProvTombstone => vec![v.key; 21],
        Tag::ProvChain => vec![v.key; 37],
    }
}

// ---------------------------------------------------------------------------
// The oracles: §10.3 and §10.2 by their text, over the test's entries
// ---------------------------------------------------------------------------

/// §10.3 "What it may do", for each entry of a leaf in turn:
/// - "delete a version when a newer version of the same key with `ts ≤ w`
///   precedes it **on the same leaf**", which holds of the ordinary entries
///   that hold no chain reference ("tags 0–3");
/// - "elide a newest-`≤ w` tombstone only when an entry of a **different
///   key follows its group on the same leaf**, which proves the group ends
///   here, **and** none of the group's older versions holds a chain".
///
/// A provisional entry "is not a version here" (§10.2): never deleted, never
/// a newer version.
fn oracle_marks(leaf: &[Ver], w: u64) -> Vec<usize> {
    let mut marked = Vec::new();
    for (j, v) in leaf.iter().enumerate() {
        if v.ts == u64::MAX {
            continue;
        }
        let shadowed = leaf[..j]
            .iter()
            .any(|u| u.key == v.key && u.ts != u64::MAX && u.ts <= w);
        if shadowed && no_chain(v.tag) {
            marked.push(j);
        }
        let newest_le_w = v.ts <= w && !shadowed;
        let different_key_follows = leaf[j + 1..].iter().any(|u| u.key != v.key);
        let older_chain = leaf[j + 1..]
            .iter()
            .any(|u| u.key == v.key && matches!(u.tag, Tag::Chain | Tag::ChainKeyChanged));
        if tombstone(v.tag) && newest_le_w && different_key_follows && !older_chain {
            marked.push(j);
        }
    }
    marked
}

/// What a read at `S` returns for a key (§10.2: "A read at `S` sees, per
/// user key, the newest version with `ts ≤ S`"): the newest ordinary version
/// `≤ S` as a live value, or absent for a tombstone or for no version. A
/// provisional entry is not a version. A live value is its tag and the entry
/// whose value it is: `body_of` is a function of the entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Read {
    /// The newest version `≤ S` holds a value: its tag, and the entry.
    Live(Tag, Ver),
    /// A tombstone, or no version `≤ S`.
    Absent,
}

/// The read of `key` at `s` over `list`.
fn read(list: &[Ver], key: u8, s: u64) -> Read {
    list.iter()
        .filter(|v| v.key == key && v.ts != u64::MAX && v.ts <= s)
        .max_by_key(|v| v.ts)
        .map_or(Read::Absent, |v| {
            if tombstone(v.tag) {
                Read::Absent
            } else {
                Read::Live(v.tag, *v)
            }
        })
}

// ---------------------------------------------------------------------------
// The fixtures
// ---------------------------------------------------------------------------

/// The user key of the list's `key`th group: `a`, `b`, `c`.
fn user_key(key: u8) -> Vec<u8> {
    vec![b'a' + key]
}

/// The 64 shapes of one key's group (card A-4a): each subset of the
/// versions ts {15, 10, 4}, newest first, with each of them a tag from
/// {0 live, 1 tombstone, 4 chain}. The empty subset is one shape.
fn shapes() -> Vec<Vec<Ver>> {
    let versions: [u64; 3] = [15, 10, 4];
    let tags = [Tag::Live, Tag::Tombstone, Tag::Chain];
    let mut out = Vec::new();
    for mask in 0..8u32 {
        let present: Vec<u64> = versions
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(_, &ts)| ts)
            .collect();
        for code in 0..3u32.pow(present.len() as u32) {
            let mut code = code;
            let group = present
                .iter()
                .map(|&ts| {
                    let tag = tags[(code % 3) as usize];
                    code /= 3;
                    Ver { key: 0, ts, tag }
                })
                .collect();
            out.push(group);
        }
    }
    out
}

/// Each shape with a provisional head before it, of tag 6 and of tag 8:
/// 128 groups.
fn headed_shapes(shapes: &[Vec<Ver>]) -> Vec<Vec<Ver>> {
    shapes
        .iter()
        .flat_map(|shape| {
            [Tag::ProvLive, Tag::ProvChain].into_iter().map(move |tag| {
                std::iter::once(Ver {
                    key: 0,
                    ts: u64::MAX,
                    tag,
                })
                .chain(shape.iter().copied())
                .collect()
            })
        })
        .collect()
}

/// The global entry list of `groups`, one per user key in order, with its
/// cells: the list's entry `i` is `cells[i]`, `(entry key, entry value)`.
struct Encoded {
    /// The entries, in the tree's order.
    list: Vec<Ver>,
    /// The entries' cells.
    cells: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Encode the global entry list of `groups`, one per user key in order.
fn encode_groups(groups: &[&[Ver]]) -> Encoded {
    let list: Vec<Ver> = groups
        .iter()
        .enumerate()
        .flat_map(|(key, group)| {
            group.iter().map(move |&v| Ver {
                key: key as u8,
                ..v
            })
        })
        .collect();
    // The cells: `entry::entry_key` for each key (§7.2's formula), and a
    // value as its tag byte and its body (§7.3).
    let cells: Vec<(Vec<u8>, Vec<u8>)> = list
        .iter()
        .map(|v| {
            let mut value = vec![v.tag as u8];
            value.extend_from_slice(&body_of(v));
            (entry::entry_key(&user_key(v.key), v.ts), value)
        })
        .collect();
    Encoded { list, cells }
}

/// Run (i)–(iii) on every contiguous window of the global list of `groups`
/// as the leaf, at the watermark `w`, reading at `snapshots`: `Err` with the
/// first violation.
fn check_windows(groups: &[&[Ver]], w: u64, snapshots: &[u64], what: &str) -> Result<(), String> {
    let enc = encode_groups(groups);
    let list: &[Ver] = &enc.list;
    let refs: Vec<(&[u8], &[u8])> = enc
        .cells
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    for lo in 0..list.len() {
        for hi in lo + 1..=list.len() {
            // The context of a violation, made when there is one.
            let ctx = || format!("{what}, w = {w}, the window {lo}..{hi} of {list:?}");
            let sub: &[Ver] = &list[lo..hi];
            let got = prune::marks(&refs[lo..hi], w).map_err(|e| format!("{}: {e:?}", ctx()))?;
            let want = oracle_marks(sub, w);
            // (i) The marks are the oracle's, ascending, and of this leaf.
            if got != want {
                return Err(format!(
                    "{}: (i) marks {got:?}, the oracle's {want:?}",
                    ctx()
                ));
            }
            if !got.windows(2).all(|p| p[0] < p[1]) {
                return Err(format!("{}: the marks are not ascending: {got:?}", ctx()));
            }
            if got.last().is_some_and(|&j| j >= hi - lo) {
                return Err(format!("{}: a mark past the leaf: {got:?}", ctx()));
            }
            // (ii) No chain holder and nothing provisional is marked.
            for &j in &got {
                let v = &sub[j];
                if v.ts == u64::MAX {
                    return Err(format!("{}: (ii) a provisional entry is marked", ctx()));
                }
                if !no_chain(v.tag) {
                    return Err(format!(
                        "{}: (ii) the entry of tag {:?} is marked",
                        ctx(),
                        v.tag
                    ));
                }
            }
            // (iii) Deleting the marks from the global list changes no read
            // at any snapshot.
            let mut after = list.to_vec();
            for &j in got.iter().rev() {
                after.remove(lo + j);
            }
            for key in 0..groups.len() {
                let key = key as u8;
                for &s in snapshots {
                    let (before, since) = (read(list, key, s), read(&after, key, s));
                    if before != since {
                        return Err(format!(
                            "{}: (iii) the read of key {key} at {s}: {before:?} before, {since:?} after",
                            ctx()
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Check that nothing is marked on any window of the global list of
/// `groups` at the watermark `w`, by the function and by the oracle: `Err`
/// with the first violation.
fn check_nothing_marked(groups: &[&[Ver]], w: u64, what: &str) -> Result<(), String> {
    let enc = encode_groups(groups);
    let list: &[Ver] = &enc.list;
    let refs: Vec<(&[u8], &[u8])> = enc
        .cells
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let mut windows = 0usize;
    for lo in 0..list.len() {
        for hi in lo + 1..=list.len() {
            windows += 1;
            let ctx = || format!("{what}, w = {w}, the window {lo}..{hi}");
            let got = prune::marks(&refs[lo..hi], w).map_err(|e| format!("{}: {e:?}", ctx()))?;
            if !got.is_empty() {
                return Err(format!("{}: the marks {got:?}", ctx()));
            }
            let want = oracle_marks(&list[lo..hi], w);
            if !want.is_empty() {
                return Err(format!("{}: the oracle's marks {want:?}", ctx()));
            }
        }
    }
    if windows < list.len() {
        return Err(format!("{what}: the fixture has no window"));
    }
    Ok(())
}

/// S-STORE §10.3's page-local prune as a function (card A-4a; `prune`'s
/// P1–P5). `w = 10`. Every global entry list of one or two user keys, each
/// key's group one of the 64 shapes, with every contiguous window of the
/// list as the leaf, through (i)–(iii) of this file's doc: (i) `marks`
/// equals the oracle; (ii) no marked entry has tag 4, 5 or 8, or is
/// provisional; (iii) deleting the marks from the global list is
/// read-equivalent at each `S` of {10, 12, 15, 20, `u64::MAX − 1`}. Directed:
/// a provisional head (tags 6 and 8, suffix `u64::MAX`) on each group shape,
/// alone, before another key's group and after one, every window (the
/// two-entry windows among them); and `w = 0` on ten lists, nothing marked.
/// Mutants PRUNE-FIRST-ENTRY, PRUNE-ELIDES-OVER-CHAIN, PRUNE-MARKS-CHAIN,
/// PRUNE-ELIDES-OPEN-GROUP, PRUNE-IGNORES-W, PRUNE-MARKS-PROVISIONAL.
#[test]
fn prune_marks_exhaustive() {
    let shapes = shapes();
    assert_eq!(shapes.len(), 64, "64 shapes: (1 + 3)^3");
    assert!(
        shapes.iter().any(|g| g.is_empty()),
        "the empty subset is a shape"
    );
    // Each version is in 4 subsets with 3 tags of its own: Σ_k C(3,k)·k·3^k
    // = 9 + 54 + 81 entries over the shapes.
    assert_eq!(shapes.iter().map(|g| g.len()).sum::<usize>(), 144);

    // Every global entry list of one key, and of two keys a < b.
    for a in &shapes {
        check_windows(&[a.as_slice()], W, &SNAPSHOTS, "one key").unwrap();
        for b in &shapes {
            check_windows(&[a, b], W, &SNAPSHOTS, "two keys").unwrap();
        }
    }

    // Directed: a provisional head (tags 6 and 8, suffix `u64::MAX`) on a
    // group shape: alone, before another key's group, and after one.
    let headed = headed_shapes(&shapes);
    assert_eq!(headed.len(), 128);
    for h in &headed {
        assert_eq!(h.first().map(|v| v.ts), Some(u64::MAX));
        check_windows(
            &[h.as_slice()],
            W,
            &SNAPSHOTS,
            "one key with a provisional head",
        )
        .unwrap();
        for b in &shapes {
            check_windows(&[h, b], W, &SNAPSHOTS, "a headed a, b").unwrap();
            check_windows(&[b, h], W, &SNAPSHOTS, "a, a headed b").unwrap();
        }
    }

    // `w = 0` marks nothing (P5): ten headed shapes with ten plain ones,
    // every window.
    for i in 0..10u32 {
        let h = &headed[usize::try_from(i * 13).unwrap()];
        let s = &shapes[usize::try_from(i * 6).unwrap()];
        check_nothing_marked(&[h.as_slice()], 0, "one key with a provisional head").unwrap();
        check_nothing_marked(&[s.as_slice()], 0, "one key").unwrap();
        check_nothing_marked(&[h, s], 0, "two keys").unwrap();
        check_nothing_marked(&[s, h], 0, "two keys, the head on b").unwrap();
    }
}

/// A three-key list's group (card A-4a's proptest): 0 to 4 ordinary versions
/// of distinct ts in 1..=20, newest first, each with a tag of 0 to 5, and in
/// a third of the groups a provisional head of tag 6, 7 or 8.
fn group() -> impl Strategy<Value = Vec<Ver>> {
    let versions = prop::collection::vec((1u64..=20, 0u8..=5), 0..=4);
    let head = prop::option::of(prop_oneof![Just(6u8), Just(7), Just(8)]);
    (versions, head).prop_map(|(versions, head)| {
        let mut by_ts: Vec<(u64, u8)> = versions;
        by_ts.sort_by_key(|&(ts, _)| std::cmp::Reverse(ts));
        by_ts.dedup_by_key(|(ts, _)| *ts);
        let mut entries: Vec<Ver> = Vec::new();
        if let Some(tag) = head {
            entries.push(Ver {
                key: 0,
                ts: u64::MAX,
                tag: TAG_BYTES[usize::from(tag)],
            });
        }
        entries.extend(by_ts.into_iter().map(|(ts, tag)| Ver {
            key: 0,
            ts,
            tag: TAG_BYTES[usize::from(tag)],
        }));
        entries
    })
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 512,
        rng_seed: proptest::test_runner::RngSeed::Fixed(0x0A4A_0003),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// A proptest sample of three-key lists (card A-4a): the groups of `a`,
    /// `b` and `c` drawn by `group`, at a `w` of 0 to 20, every window of
    /// the list through (i)–(iii), read at `w`, `w + 5`, 25 and
    /// `u64::MAX − 1`.
    #[test]
    fn prune_marks_three_keys(a in group(), b in group(), c in group(), w in 0u64..=20) {
        let snapshots = [w, w + 5, 25, u64::MAX - 1];
        if let Err(m) = check_windows(&[&a, &b, &c], w, &snapshots, "three keys") {
            prop_assert!(false, "{m}");
        }
    }
}
