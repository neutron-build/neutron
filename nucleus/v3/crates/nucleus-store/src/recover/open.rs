//! The read-write open (S-STORE §14, steps 1 to 8; card A-7d-E): a store that was
//! closed, or cut anywhere, comes back with every commit that was acknowledged.
//!
//! [`open`] is one function, and its order is the point of it. Everything that can
//! refuse without having written comes first; then the fence; then what writes.
//!
//! | §14 | What | Writes |
//! |---|---|---|
//! | 1 | the lock, the choice of the meta ([`header`](super::header)) | no |
//! | 2 | the pool from the image, the root table from its directory | no |
//! | 3 to 3b | pass 1 and every reason not to trust the WAL ([`scan`](super::scan)) | no |
//! | 1 | the fence, and a new store's name made again | yes |
//! | 4 | pass 2 (`replay`), whose pages may be evicted | yes |
//! | 5 | the WAL cut at its valid end ([`truncate`](super::truncate)) | yes |
//! | 8 | the writer, and the boot checkpoint | yes |
//!
//! # Invariants this module owns
//!
//! - **A refusal writes nothing** (§14.2): every check that needs no replay is made
//!   before [`ReadWrite::begin_writes`](super::header::ReadWrite::begin_writes), those
//!   of the caller's options and of the memory included (mutants CHECK-AFTER-FENCE,
//!   COVER-AFTER-TRUNCATE, CREATE-CHARGE-LATE). Pass 2 can still fail, on a page
//!   of the image or on a read; it has then written the fence and evictions, into
//!   slots that neither image names, and the next open begins again.
//! - **The fence comes before the first eviction** (§14 step 1; mutant
//!   FENCE-AFTER-REPLAY).
//! - **Nothing is given out before the boot checkpoint's meta is durable** (§14 step
//!   8): the store is this function's result (mutant NO-BOOT-CHECKPOINT). From
//!   then on the WAL's start is past every record of an earlier boot.
//! - **I-BOOT-DURABLE**: the writer starts at [`WriterStart`](super::truncate::WriterStart),
//!   whose `durable_end` is the walk's start, so the boot checkpoint's step 1 syncs
//!   the records that pass 1 accepted (mutant BOOT-DURABLE-AT-VALID-END).
//! - **Charge first** (R-1-memory §2.2, §5.3; D9 of A-7d): the root table's bytes
//!   and pass 1's each have a limit; an entry of the root table is charged before it
//!   is made, those of the `CreateTree`s that pass 2 applies before the fence. The
//!   pool's frames are the caller's number. A store of any size opens in a pool of
//!   the least size.
//!
//! # What it does not do yet
//!
//! It refuses what it cannot recover, with [`StoreError::NotBuilt`] (0A000) and
//! without a write: a chunked transaction or a `DropTree` above `T`, and a tree
//! whose drop had begun, whose walk step 6 resumes (card A-7d-G). An image that
//! fails is XX001, or 58030 for a read error, though the image before it may be
//! whole (the fall-back, card A-7d-F). amcheck, step 7, is card A-8's.

use std::sync::Arc;

use nucleus_env::{Env, EnvError};

use super::header::open_read_write;
use super::look::Unread;
use super::replay::Replayed;
use super::scan::pass1;
use crate::btree::{Directory, ROOT_ENTRY_BYTES, ROOT_TABLE_BYTES, TreeState};
use crate::buf::{NotOpened, Opened as OpenedPool, Pool, PoolConfig, Previous};
use crate::ckpt::Checkpointer;
use crate::map;
use crate::meta::Meta;
use crate::store::StoreError;
use crate::sync::{Primitives, StdPrimitives};
use crate::wal::store::{Frontier, StoreWal, WalOptions};
use crate::wal::{SEGMENT_END_LEN, max_record_len, segment::WalDir};

/// What an open is given.
#[derive(Debug, Clone, Copy)]
pub struct OpenOptions {
    /// The pool's frames, R-1's `F`.
    pub frames: u32,
    /// The threads that will call the pool at once.
    pub callers: u32,
    /// The most bytes that pass 1 may hold, R-1's `M`: 48 for a chunked
    /// transaction above `T`, 8 for a tree made above it, and the longest record.
    /// Where the WAL behind its end holds what looks like the proof of a loss, the
    /// look at it needs about 5 MiB more for segments of 64 MiB (`tests/look_time.rs`).
    pub recovery_bytes: u64,
    /// The most bytes of the root table: [`ROOT_TABLE_BYTES`], and
    /// [`ROOT_ENTRY_BYTES`] for each tree.
    pub table_bytes: u64,
    /// The WAL writer's buffer, `W_buf`.
    pub wal_buffer: u64,
}

/// A store that is open for reading and writing. The page file stays locked for as
/// long as the pool lives.
pub struct Store<E, P: Primitives = StdPrimitives>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
{
    /// The pool.
    pub pool: Arc<Pool<E::File, P>>,
    /// The tree directory and its root table.
    pub directory: Directory<P>,
    /// The checkpointer, whose side is the store's WAL.
    pub checkpointer: Checkpointer<E::File, StoreWal<E, P>, P>,
    /// What the open found and did.
    pub report: Report,
}

impl<E, P: Primitives> Store<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
{
    /// The clean close (§12.4): makes every commit durable and ends the WAL with a
    /// `Close`, which saves the next open its look behind the end. The answer is
    /// where that is, or `None` if the WAL's segment there is missing or short.
    ///
    /// The caller has ended its transactions, its checkpoints and whatever runs
    /// through a clone of [`Store::pool`]. A store that is dropped without this call,
    /// or whose close failed, is one whose process was killed: the next open recovers
    /// it. No checkpoint is made: a caller that wants the next open short runs one
    /// first.
    ///
    /// # Errors
    /// The failure that had stopped the store before, or the close's own.
    pub fn close(self) -> Result<Option<u64>, StoreError> {
        self.checkpointer.side().close()
    }
}

/// What an open found and did (§14 step 4a "reports", §14.1).
#[derive(Debug)]
pub struct Report {
    /// The meta it recovered from.
    pub meta: Meta,
    /// The image before that one. If its free set could not be read, there is no
    /// image to fall back to until the next checkpoint.
    pub previous: Previous,
    /// The meta places that could not be read, by offset, with each error. The open
    /// has zeroed them (§14 step 1, the fence): a newer meta may have been there.
    /// An unreadable page 0 is not told yet (A-7d-B2-F2).
    pub unread: Vec<(u64, EnvError)>,
    /// The WAL's valid end: what lay behind it is gone.
    pub valid_end: u64,
    /// The stretches behind it that could not be read, with each error. One of them
    /// may have held the proof that synced commits are lost (§14 step 3a "A read error
    /// in the look"), and the open has overwritten them.
    pub unread_wal: Vec<Unread>,
    /// The records between the meta's replay start and there.
    pub records: u64,
    /// What pass 2 did with them.
    pub replayed: Replayed,
    /// The apply frontier: the last commit that the store holds. The sequencer
    /// goes on above it (§14 "Afterwards").
    pub frontier: u64,
    /// `gc_w_used`: no snapshot below it may be read (§10.5 "After open").
    pub gc_w: u64,
    /// This boot's id, which its records carry.
    pub boot: u32,
    /// The boot checkpoint's `ckpt_id`.
    pub checkpoint: u64,
    /// The bytes of the root table that count against the limit; the maker of the
    /// next tree goes on from there.
    pub table_bytes: u64,
}

/// Open the store in `env` for reading and writing. `frontier` is given the
/// recovered apply frontier and answers with the commit path's own, which starts
/// there ([`Report::frontier`]).
///
/// # Errors
/// Nothing is written with [`StoreError::NoStore`], `Locked`,
/// [`StoreError::LaterFormat`] and [`StoreError::LastImage`] (step 1);
/// [`StoreError::Parameter`] and [`StoreError::BelowMinimum`] for options that this
/// file cannot be opened with; [`StoreError::OutOfMemory`] for a limit of theirs;
/// [`StoreError::NotBuilt`]; [`StoreError::Corrupt`] (XX001) and a read's 58030 up
/// to step 3b. A failure after that leaves a store that the next open recovers.
pub fn open<E, P>(
    env: &Arc<E>,
    opts: &OpenOptions,
    frontier: impl FnOnce(u64) -> Frontier,
) -> Result<Store<E, P>, StoreError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    open_with(env, opts, frontier, map::max_fanout)
}

/// [`open`] of a file whose map has the fanout `fanout` (`test-hooks` only).
///
/// # Errors
/// As [`open`].
#[cfg(feature = "test-hooks")]
pub fn open_for_tests<E, P>(
    env: &Arc<E>,
    opts: &OpenOptions,
    frontier: impl FnOnce(u64) -> Frontier,
    fanout: u64,
) -> Result<Store<E, P>, StoreError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    open_with(env, opts, frontier, |_| fanout)
}

fn open_with<E, P>(
    env: &Arc<E>,
    opts: &OpenOptions,
    frontier: impl FnOnce(u64) -> Frontier,
    fanout: impl FnOnce(usize) -> u64,
) -> Result<Store<E, P>, StoreError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    // Step 1.
    let header = open_read_write(&**env)?;
    let meta = header.header.selection.newest.clone();
    let seg_size = u64::from(meta.identity.wal_seg_size);
    let least = max_record_len(seg_size).saturating_add(SEGMENT_END_LEN);
    if opts.wal_buffer < least {
        return Err(StoreError::Parameter(format!(
            "a WAL buffer of {} bytes, where this file needs {least}",
            opts.wal_buffer
        )));
    }

    // Step 2: image `k`, and what is protected of the one before it.
    let mut table = Charge {
        used: 0,
        limit: opts.table_bytes,
    };
    table.take(ROOT_TABLE_BYTES)?;
    let page_size = meta.identity.page_size;
    let OpenedPool { pool, previous } = Pool::open_image(
        Arc::clone(&header.header.file),
        PoolConfig {
            frames: opts.frames,
            page_size,
            callers: opts.callers,
        },
        fanout(usize::try_from(page_size).unwrap_or(0)),
        &meta,
        header.header.selection.previous.as_ref(),
    )
    .map_err(|e| image_failed(&meta, *e))?;
    let directory = Directory::open(&pool, meta.dir_root, &mut || table.take(ROOT_ENTRY_BYTES))?;
    let dropping = |(_, name): &(u64, crate::btree::RootName)| name.state == TreeState::Dropping;
    if let Some((id, _)) = directory.trees()?.into_iter().find(dropping) {
        return Err(StoreError::NotBuilt(format!(
            "the drop of tree {id} had begun, and no open resumes one yet (card A-7d-G)"
        )));
    }

    // Steps 3 to 3b, and what the steps after them could refuse.
    let facts = pass1(&**env, &meta, &header.header.boots, opts.recovery_bytes)?;
    let wal = facts.whole()?;
    wal.check_built()?;
    for id in &facts.creates {
        if directory.tree(*id)?.is_none() {
            table.take(ROOT_ENTRY_BYTES)?;
        }
    }

    // From here on the open writes.
    let unread = header.unread();
    let fenced = header.begin_writes(&**env, &meta)?;

    // Step 4.
    let replayed = wal.replay(&**env, &pool, &directory, &fenced)?;

    // Step 5.
    let start = wal.truncate(&**env, &fenced)?;

    // Step 8. Step 6 has nothing to resume; step 7 is card A-8's.
    let pool = Arc::new(pool);
    let side = StoreWal::new(
        Arc::clone(env),
        Arc::clone(&pool),
        &WalOptions {
            dir: WalDir::of(&meta.identity),
            seg_size,
            boot: start.boot,
            at: start.at,
            frontier: start.frontier,
            w_buf: opts.wal_buffer,
        },
        frontier(start.frontier),
    )?;
    let checkpointer = Checkpointer::new(Arc::clone(&pool), side, &meta, start.boot);
    let checkpoint = checkpointer.checkpoint()?;
    Ok(Store {
        pool,
        directory,
        checkpointer,
        report: Report {
            previous,
            unread,
            valid_end: facts.end,
            unread_wal: facts.unread,
            records: facts.records,
            replayed,
            frontier: start.frontier,
            gc_w: meta.gc_w,
            boot: start.boot,
            checkpoint,
            table_bytes: table.used,
            meta,
        },
    })
}

/// Bytes against a limit.
struct Charge {
    used: u64,
    limit: u64,
}

impl Charge {
    fn take(&mut self, bytes: u64) -> Result<(), StoreError> {
        let want = self.used.saturating_add(bytes);
        if want > self.limit {
            return Err(StoreError::OutOfMemory(format!(
                "the root table needs more than its limit of {} bytes, of which {} are used",
                self.limit, self.used
            )));
        }
        self.used = want;
        Ok(())
    }
}

/// The error of an image that failed in step 2, with what is known of the one
/// before it.
fn image_failed(meta: &Meta, failed: NotOpened) -> StoreError {
    let NotOpened { error, previous } = failed;
    match error {
        StoreError::Corrupt(what) => {
            let before = match previous {
                Previous::None => "there is no image before it".into(),
                Previous::Read => format!(
                    "image {} is there, but this build does not fall back (card A-7d-F)",
                    meta.ckpt_id.saturating_sub(1)
                ),
                Previous::Unread(e) => format!("the image before it cannot be read: {e}"),
            };
            StoreError::Corrupt(format!("image {} fails: {what}; {before}", meta.ckpt_id))
        }
        other => other,
    }
}
