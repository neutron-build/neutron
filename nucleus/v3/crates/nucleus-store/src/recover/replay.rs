//! Pass 2 of a read-write open (S-STORE §14 step 4; card A-7d-E): the walk that
//! pass 1 made, once more, applying every `Commit` above `T`.
//!
//! # Invariants this module owns
//!
//! - **I-REPLAY-IDEM** (§14, §9.1): an op becomes the entry that the commit path
//!   made of it, at the record's ts, and an entry that is there already is left as
//!   it is; one with another value is XX001 (mutants REPLAY-DUP-CONFLICT,
//!   DUP-DIFFERENT-ACCEPTED). So an image that holds part of a commit above `T` is
//!   completed, and an open that was cut is made again.
//! - **LSN order** (§14 step 4): a tree is made before the writes into it.
//! - **It ends where pass 1 did** (§14 step 4): at the same place, after the same
//!   record; anything else is 58030, since bytes that pass 1 read are gone (mutants
//!   PASS2-END-UNCHECKED, PASS2-READ-ERROR-AS-END). Nothing past pass 1's end is
//!   applied (mutant PASS2-PAST-END).
//! - **Nothing is skipped in silence.** [`Whole::check_built`] refuses, before the
//!   open's first write, a WAL that holds what this build cannot apply: a chunked
//!   transaction with a marker above `T`, a `DropTree` above `T` (mutants
//!   CHUNK-SKIPPED, DROP-SKIPPED). A chunk without such a marker is not applied,
//!   as §14 step 4 orders, and is counted.
//! - **No watermark is raised**: the page-local prune of a replayed insert (§10.3)
//!   runs at the opened meta's `gc_w`, which every image from here on records
//!   already (§10.5). Every insert at or below it is in the image (mutant
//!   REPLAY-PRUNE-AT-FRONTIER).
//!
//! # What it does not own
//!
//! The memory of a new tree's root-table entry, which [`super::open`] charges. The
//! fence is [`super::header`]'s: a page that pass 2 changes may be evicted, which
//! writes, so [`Whole::replay`] asks for the [`Fenced`].

use nucleus_env::{Env, File};

use super::header::Fenced;
use super::scan::Whole;
use crate::btree::{BTree, Directory, TreeKind};
use crate::buf::Pool;
use crate::entry::{Tag, encode_value, entry_key};
use crate::store::StoreError;
use crate::sync::Primitives;
use crate::wal::segment::WalDir;
use crate::wal::walk::{Accepted, WalkStart, walk};
use crate::wal::{Body, Op};

/// What pass 2 did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Replayed {
    /// The `Commit` records above `T`, each applied.
    pub commits: u64,
    /// Their `Put`s and `Delete`s.
    pub writes: u64,
    /// The `Chunk` records, none of them applied: their transaction has no
    /// marker, or one at or below `T`, and then it is in the image.
    pub chunks: u64,
}

impl Whole<'_> {
    /// Refuses a WAL that pass 2 cannot apply whole, before anything is written.
    ///
    /// # Errors
    /// [`StoreError::NotBuilt`].
    pub(super) fn check_built(&self) -> Result<(), StoreError> {
        if let Some(((boot, n), ts)) = self.facts.markers.first_key_value() {
            return Err(StoreError::NotBuilt(format!(
                "transaction ({boot}, {n}), committed at {ts}, is chunked, and pass 2 does not \
                 replay chunks yet (card A-7d-G)"
            )));
        }
        if let Some(lsn) = self.facts.drops {
            return Err(StoreError::NotBuilt(format!(
                "the record at LSN {lsn} drops a tree, and pass 2 does not replay a DropTree \
                 yet (card A-7d-G)"
            )));
        }
        Ok(())
    }

    /// Pass 2 into `pool` and its directory. `_fence` is the proof that this open
    /// may write.
    ///
    /// # Errors
    /// 58030 for a read that fails and for a walk that ends elsewhere than pass 1;
    /// XX001 for damage in a page and for a record that contradicts the image; what
    /// an insert or a tree's making answers, which has marked `pool`. The open has
    /// failed after any of them.
    pub(super) fn replay<E: Env, P: Primitives>(
        &self,
        env: &E,
        pool: &Pool<E::File, P>,
        directory: &Directory<P>,
        _fence: &Fenced<E::File>,
    ) -> Result<Replayed, StoreError> {
        let facts = self.facts;
        let meta = &facts.meta;
        let mut done = Replayed::default();
        let mut visit = |a: &Accepted<'_>| {
            let lsn = a.frame.lsn;
            if lsn >= facts.end {
                return Err(self.elsewhere(&format!("goes on with a record at {lsn}")));
            }
            match &a.record.body {
                Body::Commit { commit_ts, ops } if *commit_ts > meta.t => {
                    done.commits += 1;
                    for op in ops {
                        done.writes +=
                            u64::from(apply(pool, directory, meta.gc_w, lsn, *commit_ts, op)?);
                    }
                }
                Body::Chunk { .. } => done.chunks += 1,
                _ => {}
            }
            Ok(())
        };
        let walked = walk(
            env,
            WalDir::of(&meta.identity),
            u64::from(meta.identity.wal_seg_size),
            &WalkStart::from_meta(meta),
            &mut visit,
        )?;
        if walked.valid_end() != Some(facts.end) || walked.last != facts.last {
            return Err(self.elsewhere(&format!(
                "ends with {:?} after {:?}",
                walked.end, walked.last
            )));
        }
        Ok(done)
    }

    /// The error of a pass 2 that did not end where pass 1 did.
    fn elsewhere(&self, how: &str) -> StoreError {
        StoreError::Io(std::io::Error::other(format!(
            "the WAL changed between the two passes: the second {how}, and the first ended at {} \
             after {:?} (S-STORE §14 step 4)",
            self.facts.end, self.facts.last
        )))
    }
}

/// Applies one op of the `Commit` at `lsn`, whose ts is `ts` (§9.1). Whether it
/// was a write into a tree.
fn apply<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    directory: &Directory<P>,
    w: u64,
    lsn: u64,
    ts: u64,
    op: &Op<'_>,
) -> Result<bool, StoreError> {
    let (tree_id, key, tag, body) = match *op {
        Op::CreateTree { tree_id, kind } => {
            let kind = TreeKind::from_byte(kind).ok_or_else(|| {
                StoreError::Corrupt(format!(
                    "the record at LSN {lsn} makes tree {tree_id} of kind {kind}, which is none"
                ))
            })?;
            directory.create_tree(pool, tree_id, kind)?;
            return Ok(false);
        }
        // Step 3b has compared it with the opened checkpoint.
        Op::RequireCkpt { .. } => return Ok(false),
        // The catalog's own bytes; what they mean for a tree is logged as ops.
        Op::Ddl { .. } => return Ok(false),
        Op::DropTree { tree_id, .. } => {
            return Err(StoreError::Internal(format!(
                "pass 2 met the DropTree of tree {tree_id} at LSN {lsn}, which the open refuses"
            )));
        }
        Op::Put {
            tree_id,
            key,
            key_changed,
            value,
            ..
        } => {
            let tag = if key_changed {
                Tag::LiveKeyChanged
            } else {
                Tag::Live
            };
            (tree_id, key, tag, value)
        }
        Op::Delete {
            tree_id,
            key,
            moved,
            ..
        } => {
            let tag = if moved {
                Tag::MovedTombstone
            } else {
                Tag::Tombstone
            };
            (tree_id, key, tag, &[][..])
        }
    };
    let name = directory.tree(tree_id)?.and_then(|tree| tree.name());
    let name = name.ok_or_else(|| {
        StoreError::Corrupt(format!(
            "the record at LSN {lsn} writes into tree {tree_id}, which neither the image nor a \
             record before it holds"
        ))
    })?;
    let value = encode_value(tag, body)?;
    BTree::at(pool, name.root).insert(&entry_key(key, ts), &value, w)?;
    Ok(true)
}
