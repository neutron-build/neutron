// Provenance (card A-4a): written from S-STORE §10.2 and §10.3. The rule is
// X-2's as S-STORE §10 corrects it (X-2-F1: a newest-`≤ w` tombstone is
// elided in every case, whether or not versions above `w` exist). No tree
// code is here: the marks are a function of a leaf's cells and `w`, which
// the tree (card A-4a-C) applies.

//! The page-local prune's marks (S-STORE §10.3): which entries of one leaf a
//! prune may delete, given the watermark `w`, decided from that leaf alone.
//!
//! The prune's marks are "a function of the latched leaf and `w` alone"
//! (§6.4 "The decision is exact"), so the tree can make them before it
//! mutates anything, decide from them whether its insert must split, and
//! then apply exactly those marks in one page mutation. This module is that
//! function over the leaf's cells, each `(entry key, entry value)` in slot
//! order: it reads those bytes and nothing else, and touches no frame, no
//! latch and no clock. The tree applies the marks (card A-4a-C, with
//! `page::leaf_remove`).
//!
//! What a marked entry is (§10.3 "What it may do", under a `w` that
//! satisfies §10.1), over each group, the entries of one user key in ts
//! order, newest first (§1, §7.2):
//! - **P1.** A provisional entry (ts suffix `u64::MAX`; §7.1, §7.3 tags
//!   6–8) "is not a version here" (§10.2): it is never marked and it never
//!   counts as one. No dead provisional entry is marked either: that "may"
//!   of §10.2 needs C-T0 v8's boot id (card B-1d's).
//! - **P2.** Let `i` be the group's first ordinary entry on this leaf with
//!   `ts ≤ w`. Every later ordinary entry of the group on this leaf with
//!   tag 0–3 is marked: "a newer version of the same key with `ts ≤ w`
//!   precedes it on the same leaf". Entry `i` is never marked by this
//!   rule, whatever lies left of the leaf: "the leaf's first entry is never
//!   pruned as 'not newest' unless a newer `≤ w` entry precedes it on this
//!   leaf: its group may continue from the left" (I-GC-LOCAL).
//! - **P3.** Entry `i` is marked too (elided) only when it is a tombstone
//!   (tag 1 or 3), an entry of a different key follows the group on this
//!   leaf, which proves the group ends here, and no later entry of the
//!   group on this leaf holds a chain (tag 4 or 5). The same mutation then
//!   deletes the group's older versions, which P2 marked.
//! - **P4.** Tags 4, 5 and 8 are never marked: "The prune frees no chain",
//!   so it deletes only "entries that hold no chain reference" (§10.3
//!   "Chains"). Chain-bearing garbage is left to the sweep (§10.4).
//! - **P5.** `w = 0` marks nothing. No version has `ts` 0 (§7.1), so no
//!   entry has `ts ≤ 0`, and P2 finds no `i`.
//!
//! A marked entry is shadowed by a kept newer version on the leaf (P2), or
//! is a tombstone followed on the leaf by a kept entry of another key while
//! every older version of its key is marked with it (P3). So applying the
//! marks never empties a leaf, and it leaves every read at every `S ≥ w`
//! unchanged (I-GC-READEQ, §10.2).
//!
//! The prune is incomplete by design: "a group that spans leaves keeps its
//! garbage until the sweep reaches it, and so does every chain-bearing
//! entry" (§10.3). I-GC-LOCAL is judged in full at card B-3
//! (`t_prune_split_shape`); here it has this function and its test.
//!
//! The cells are entries as the tree wrote them, each one `validate_entry`
//! admits (tags 4, 5 and 8 included, which the tree will hold once card A-5
//! builds chains). What another cell gets is not specified, beyond this: a
//! cell whose key or value does not decode is [`StoreError::Corrupt`].
//!
//! Test `prune_marks_exhaustive` (tests/prune_marks.rs), with its proptest
//! of three-key lists. Mutants PRUNE-FIRST-ENTRY, PRUNE-ELIDES-OVER-CHAIN,
//! PRUNE-MARKS-CHAIN, PRUNE-ELIDES-OPEN-GROUP, PRUNE-IGNORES-W,
//! PRUNE-MARKS-PROVISIONAL.

use crate::entry::{self, Tag};
use crate::store::StoreError;

/// The ts suffix of a provisional entry (S-STORE §7.1): never a commit
/// timestamp, and the largest there is, so a provisional entry is at the
/// head of its group (§7.2).
const PROVISIONAL_SUFFIX: u64 = u64::MAX;

/// Whether a tag is one P2 marks, the ordinary tags that hold no chain
/// reference (S-STORE §10.3 "Chains": "tags 0–3").
fn is_prunable(tag: Tag) -> bool {
    matches!(
        tag,
        Tag::Live | Tag::Tombstone | Tag::LiveKeyChanged | Tag::MovedTombstone
    )
}

/// Whether a tag is a tombstone's (S-STORE §10.3: "a tombstone ... tag 1 or
/// 3").
fn is_tombstone(tag: Tag) -> bool {
    matches!(tag, Tag::Tombstone | Tag::MovedTombstone)
}

/// Whether a tag's entry holds an overflow chain (S-STORE §10.3: "none of
/// the group's older versions holds a chain"; §7.3 tags 4 and 5).
fn holds_chain(tag: Tag) -> bool {
    matches!(tag, Tag::Chain | Tag::ChainKeyChanged)
}

/// The marks of the page-local prune (S-STORE §10.3): the indexes, in
/// ascending order, of the `cells` that a prune with the watermark `w` may
/// delete, by P1–P5 of this module's doc. Each cell is `(entry key, entry
/// value)`, in slot order.
///
/// The marks are a function of `cells` and `w` alone: no other leaf is
/// consulted, and no entry is marked on the strength of one this leaf
/// cannot show (I-GC-LOCAL).
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) when a cell's entry key or entry value
/// does not decode (§7.2, §7.3). Every cell is decoded before any is
/// judged, so a leaf with such a cell gets no marks.
pub fn marks(cells: &[(&[u8], &[u8])], w: u64) -> Result<Vec<usize>, StoreError> {
    // Each cell with its ts suffix and its tag.
    let mut decoded: Vec<(&[u8], u64, Tag)> = Vec::with_capacity(cells.len());
    for (key, value) in cells {
        let (_user_key, ts) = entry::decode_key(key)?;
        decoded.push((key, ts, entry::decode_value(value)?.tag));
    }
    let n = decoded.len();
    let mut marked: Vec<usize> = Vec::new();
    let mut start = 0usize;
    while let Some(&(group_key, _, _)) = decoded.get(start) {
        // The group: cell `start` and each following cell of the same key.
        let mut end = start + 1;
        while decoded
            .get(end)
            .is_some_and(|(key, _, _)| entry::same_group(group_key, key))
        {
            end += 1;
        }
        // P2's `i` of this group with its tag, once met; P3's fact about
        // the group's later entries; and P2's marks, in slot order.
        let mut first_kept: Option<(usize, Tag)> = None;
        let mut later_chain = false;
        let mut later_marks: Vec<usize> = Vec::new();
        for (j, &(_, ts, tag)) in decoded.iter().enumerate().take(end).skip(start) {
            if ts == PROVISIONAL_SUFFIX {
                // P1: a provisional entry is never marked and never counts.
                continue;
            }
            match first_kept {
                None => {
                    if ts <= w {
                        first_kept = Some((j, tag));
                    }
                }
                Some(_) => {
                    if holds_chain(tag) {
                        later_chain = true;
                    }
                    // P2 for the tags 0–3; P4 for 4 and 5.
                    if is_prunable(tag) {
                        later_marks.push(j);
                    }
                }
            }
        }
        // P3: `i` is elided only when it is a tombstone, an entry of
        // another key follows the group on this leaf (`end < n`), and no
        // later entry of the group holds a chain.
        if let Some((i, tag)) = first_kept
            && is_tombstone(tag)
            && end < n
            && !later_chain
        {
            marked.push(i);
        }
        marked.extend_from_slice(&later_marks);
        start = end;
    }
    // Ascending by construction: the groups come in slot order, and within
    // a group `i` precedes the entries after it.
    Ok(marked)
}
