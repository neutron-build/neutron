//! Step 5 of a read-write open (S-STORE §14; card A-7d-C): the WAL is cut at
//! its valid end, durably, and the writer starts there (§12.4 "After
//! recovery").
//!
//! # Invariants this module owns
//!
//! - **I-BOOT-DURABLE**: [`Whole::truncate`] returns the writer's start only
//!   once every write and removal is synced (mutant TRUNC-NOT-DURABLE), and it
//!   is the only way to one. `durable_end` starts at the walk's start, never at
//!   the valid end (mutant BOOT-DURABLE-AT-VALID-END).
//! - **Nothing that was only read is trusted** (I-OPEN-TRUST): the zeros are
//!   written over zeros too (mutant TRUNC-SKIPS-ZEROS), and every segment at or
//!   above the valid end goes, but for the meta's start segment (mutant
//!   SEG-UNPROVEN-KEPT).
//! - **No segment file gets shorter or longer** (§12.5 "Short segments"; mutant
//!   TRUNC-SHORTENS-SEGMENT).
//! - **Cut anywhere, the next walk ends at the same place.** Some of the zeros
//!   alone could complete the record at the valid end: one that a crash tore
//!   over old bytes, where it had zeros of its own. So its magic goes first,
//!   with a sync of its own, whatever the walk stopped at: a magic belongs to the
//!   record's `lsn` field (§12.2), so a torn `lsn` makes a right magic look wrong,
//!   and the zeros could mend it. No magic has a zero byte, so one that is zeroed,
//!   in part or whole, is none (mutants TRUNC-MAGIC-LATE, TRUNC-MAGIC-TRUSTED).
//!
//! - **A `Close` at the valid end goes the same way** (§12.2; mutant CLOSE-KEPT): no
//!   life appends while it stands.
//!
//! The fence (§14 step 1) comes first: [`Whole::truncate`] asks for the
//! [`Fenced`] that only it gives out (A-7d-B2R-F1). The retire write after a
//! fall-back (step 4a) is the caller's to make before it calls.

use nucleus_env::{Env, File, OpenMode};

use super::header::Fenced;
use super::scan::Whole;
use crate::meta::boot_id_older;
use crate::store::StoreError;
use crate::wal::append::Resume;
use crate::wal::segment::{WalDir, list_segments, segment_first, segment_path};
use crate::wal::{RECORD_MAGIC_LEN, SEGMENT_END_LEN};

/// Zeros, written a piece at a time.
static ZEROS: [u8; 1 << 16] = [0; 1 << 16];

/// Where this boot's writer starts, and what its boot checkpoint takes from
/// recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterStart {
    /// The append position, the chain head and `durable_end`.
    pub at: Resume,
    /// The last commit ts before this boot.
    pub frontier: u64,
    /// The boot id (§14 step 8).
    pub boot: u32,
}

impl Whole<'_> {
    /// Refuses a valid end that leaves a tail in which no record fits: only a
    /// faulty writer leaves one (§12.2), and its records may go on in the next
    /// segment. [`Pass1::whole`](super::scan::Pass1::whole) asks, so before an
    /// open's first write (A-7d-C-F5).
    ///
    /// # Errors
    /// [`StoreError::Corrupt`].
    pub(super) fn check_tail(&self) -> Result<(), StoreError> {
        let end = self.facts.end;
        let seg_size = u64::from(self.facts.meta.identity.wal_seg_size);
        let left = seg_size - (end - segment_first(end, seg_size));
        if left < SEGMENT_END_LEN {
            return Err(StoreError::Corrupt(format!(
                "the WAL's valid end {end} leaves {left} bytes of its segment, fewer than a \
                 SegmentEnd (S-STORE §12.2)"
            )));
        }
        Ok(())
    }

    /// Truncates the WAL at the valid end, durably. `_fence` is the proof that
    /// this open may write.
    ///
    /// # Errors
    /// [`StoreError::Env`], with the truncation in part done: the open fails
    /// and writes nothing more, and the next one ends its walk at the same
    /// place. [`StoreError::Corrupt`], before anything is written, for a tail in
    /// which no record fits.
    pub fn truncate<E: Env>(
        self,
        env: &E,
        _fence: &Fenced<E::File>,
    ) -> Result<WriterStart, StoreError> {
        self.cut(env)
    }

    /// [`Whole::truncate`] of a WAL that has no page file (`test-hooks` only).
    ///
    /// # Errors
    /// As [`Whole::truncate`].
    #[cfg(feature = "test-hooks")]
    pub fn truncate_for_tests<E: Env>(self, env: &E) -> Result<WriterStart, StoreError> {
        self.cut(env)
    }

    fn cut<E: Env>(self, env: &E) -> Result<WriterStart, StoreError> {
        let meta = &self.facts.meta;
        let end = self.facts.end;
        let seg_size = u64::from(meta.identity.wal_seg_size);
        let dir = WalDir::of(&meta.identity);
        let segment = segment_first(end, seg_size);
        let at = end - segment;
        self.check_tail()?;
        let start_segment = segment_first(meta.wal_start_lsn, seg_size);
        let segments = list_segments(env, dir, seg_size)?;

        if at > 0 || segment == start_segment {
            let file = env.open(&segment_path(dir, segment), OpenMode::ReadWrite)?;
            let len = file.len()?;
            zero(&file, at, len.min(at + RECORD_MAGIC_LEN as u64))?;
            file.sync_data()?;
            zero(&file, at, len)?;
            file.sync_data()?;
        }

        let mut removed = false;
        for first in segments {
            if first >= end && first != start_segment {
                env.remove(&segment_path(dir, first))?;
                removed = true;
            }
        }
        if removed {
            env.sync_dir(&dir.path())?;
        }

        let (prev_lsn, prev_crc) = self.facts.chain_head();
        Ok(WriterStart {
            at: Resume {
                append_pos: end,
                prev_lsn,
                prev_crc,
                durable_end: meta.wal_start_lsn,
            },
            frontier: self.facts.frontier(),
            boot: self.boot_id(),
        })
    }

    /// The boot id (§14 step 8): the newest, in serial order, of the boot
    /// checkpoint's `ckpt_id`, one above the meta's `boot_id`, one above the newest
    /// record's, and one above that of a `Close` at the valid end (mutants
    /// BOOT-ID-CKPT-ONLY, BOOT-ID-NO-META-FLOOR, CLOSE-BOOT-UNCOUNTED).
    fn boot_id(&self) -> u32 {
        let meta = &self.facts.meta;
        // `epoch` is the low 32 bits of `ckpt_id` (§2.2).
        let ckpt = meta.epoch.wrapping_add(1);
        let records = self.facts.newest_boot.map(|b| b.wrapping_add(1));
        let close = self.facts.closed().map(|b| b.wrapping_add(1));
        [Some(meta.boot_id.wrapping_add(1)), records, close]
            .into_iter()
            .flatten()
            .fold(ckpt, |a, b| if boot_id_older(a, b) { b } else { a })
    }
}

/// Writes zeros into `file` from `from` to `to`.
fn zero<F: File>(file: &F, mut from: u64, to: u64) -> Result<(), StoreError> {
    while from < to {
        let left = usize::try_from(to - from).unwrap_or(usize::MAX);
        let piece = ZEROS.get(..left.min(ZEROS.len())).unwrap_or(&ZEROS);
        file.write_at(from, piece)?;
        from += piece.len() as u64;
    }
    Ok(())
}
