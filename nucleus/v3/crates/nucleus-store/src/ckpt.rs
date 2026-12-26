//! The checkpoint (card A-7c; S-STORE §13): steps 0 to 6 in their binding
//! order, both copies of the meta (§2.2), and the creation of a store (§2.3),
//! whose images 0 and 1 come from the same steps.
//!
//! # Invariants this module owns
//!
//! - **The order** (§13: "the step order is binding"). One function,
//!   [`steps`], runs the flip, the WAL's sync, the image, the page file's sync,
//!   the two copies, their sync, and only then step 6. A failure at any step
//!   ends it with the mark made, and no later step runs (§9.2 item 5: the mark
//!   is looked at immediately before each write and sync).
//! - **A checkpoint that fails is the store's last** (§9.2; verdict A-7b-E).
//!   Step 2 of checkpoint `k+1` forgets what image `k` stopped naming, so if
//!   step 6 of `k` had not run, slots that image `k−1` names would be lost or
//!   freed early. So every way out of [`steps`] but its end makes the mark: an
//!   error of any class ([`step`]) and a panic ([`MarkIfPanicking`]) (mutants
//!   FAILURE-UNMARKED, ODD-CLASS-UNMARKED, PANIC-UNMARKED).
//! - **I-META-ATOMIC** (§13): the image's `sync_all` returns before the first
//!   byte of its meta is written (mutant META-BEFORE-SYNC).
//! - **I-TWO-GEN** (§4.4), one generation behind: step 6 of checkpoint `k`
//!   frees what image `k−2` named and image `k−1` does not, and recycles below
//!   meta `k−1`'s `wal_start_lsn`, both only once meta `k` is synced (mutants
//!   FREE-EARLY, FREE-ONE-GEN, RECYCLE-ONE-GEN).
//! - **I-META-COPIES, the write side** (§2.2): both copies of meta `k` go to
//!   places of `k`'s parity, between steps 3 and 5 (mutants REPLICA-SKIP,
//!   COPY-INDEX-OFF).
//! - **Nothing malformed is written** (§2.2, §9.2). The bytes of page 0 and of
//!   both copies are decoded again before the first of them is written, and the
//!   ranges are compared; a refusal is XX000, an engine bug, never XX001
//!   (mutants WRITE-MALFORMED, WRITE-CHECK-AS-CORRUPT, GCW-BOUND-SKIP).
//! - **I-CKPT-AT-T, the cut** (§13 step 0): `T`, `gc_w`, the WAL's cut and the
//!   map's root are read while the gate is held exclusively (mutants
//!   FLIP-NO-GATE, GCW-NOT-RECORDED).
//! - **At most one checkpoint** (§13): [`Checkpointer`]'s mutex is held for a
//!   checkpoint's life. A caller that finds it held waits, holding nothing; the
//!   holder's own waits have the mark in their predicates, so it ends.
//!
//! - **I-CREATE-WHOLE, the creation's side** (§2.3; card A-7d-B). [`create`]
//!   works on files that carry its own `creation_uuid` and that it made new; the
//!   page file gets its name once image 0 and meta 0 are synced; the creation
//!   lock is held from the look at that name to the sync that makes it durable;
//!   and the store it returns has meta 1. It removes nothing (mutants
//!   CREATE-IN-PLACE, CREATE-NAME-EARLY, CREATE-TAKES-OVER, CREATE-DIR-UNSYNCED,
//!   CREATE-NO-LOCK, CREATE-NO-BOOT).
//! - **I-WAL-KEY, where the key comes from** (§2.1; card A-7d-W1). A creation
//!   draws the file's `wal_key` from [`Env::secret`], before it makes a file of
//!   the store's; never from `Env::rand` (mutant KEY-FROM-RAND).
//! - **I-ONE-OWNER, the creation's side** (§14.1; card A-7d-B). The page file's
//!   exclusive lock is taken on the handle that the pool keeps, before a byte is
//!   written.
//!
//! # What it does not own
//!
//! What the WAL and the commit path do at a checkpoint: [`CommitSide`], whose
//! implementation over the group-commit writer is
//! [`StoreWal`](crate::wal::store::StoreWal); when a
//! checkpoint runs, since nothing here starts one by itself; the open, which
//! makes a [`Checkpointer`] from the meta it opened and whose first checkpoint
//! is the boot's (§14 step 8; A-7d-E), and which makes a file's name again
//! (§14 step 1; `recover::header`).

use nucleus_env::{Env, EnvError, File, OpenMode};

use crate::btree::Directory;
use crate::buf::{
    H_MIN, Hold, OWN_PINNING_THREADS, Pool, PoolConfig, PoolSizing, STEP2_RESERVE_FRAMES,
};
use crate::key::WalKey;
use crate::map;
use crate::meta::{
    self, CHECKSUM_CRC32C, FORMAT_VERSION, Identity, Meta, MetaCopy, REPLICA_BLOCK_LEN,
    REPLICA_OFFSETS,
};
use crate::poison::{Context, ENGINE_INVARIANT, thread_panicking};
use crate::store::StoreError;
use std::sync::Arc;

use crate::sync::{Mutex, Primitives, StdPrimitives};
use crate::wal::PREV_NONE;
#[cfg(feature = "test-hooks")]
use crate::wal::segment::MIN_WAL_SEG_SIZE;
use crate::wal::segment::{WalDir, create_wal, hex_id};

/// The page file's name in the store's `Env` (§2: a directory holds one store).
pub const PAGE_FILE: &str = "pages";

/// The creation lock's file (§2.3). It holds nothing, and nobody removes it.
pub const CREATION_LOCK: &str = "creation.lock";

/// The page file's name until it is whole and durable (§2.3).
pub fn unfinished_name(identity: &Identity) -> String {
    format!("{PAGE_FILE}.{}.new", hex_id(&identity.creation_uuid))
}

/// The least `wal_seg_size` a file is created with (§2.3): 8 MiB, so that
/// every row-layer op fits one record.
pub const MIN_CREATED_WAL_SEG_SIZE: u32 = 8 << 20;

/// The WAL at a flip (§13 step 0 item 2; §12.6): what meta `k` records of it.
/// Every field is of one entry to the append critical section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalCut {
    /// `wal_ckpt_end`: the append position.
    pub ckpt_end: u64,
    /// `ts_ckpt_hi`: the last commit ts appended, or the frontier the boot
    /// started from.
    pub ts_hi: u64,
    /// `wal_start_lsn`: the replay start (§12.6).
    pub start: u64,
    /// The start of the record before `start`; all-ones if none.
    pub start_prev: u64,
    /// That record's `crc`; 0 if none.
    pub start_prev_crc: u32,
}

/// What a checkpoint asks of the commit path and the WAL. A failure is raised
/// as a checkpoint step's (§9.2). No method is called again after one failed.
pub trait CommitSide {
    /// `T`: the apply frontier now (§13 step 0). Called with the epoch gate held
    /// exclusively, so no apply is in flight, and before [`CommitSide::cut`].
    ///
    /// # Errors
    /// Any failure of the provider's.
    fn applied(&self) -> Result<u64, StoreError>;

    /// The WAL's cut for a flip at `t`, under the same hold of the gate
    /// (§13 step 0 item 2). It waits for no gated operation and no page.
    ///
    /// # Errors
    /// Any failure of the provider's.
    fn cut(&self, t: u64) -> Result<WalCut, StoreError>;

    /// Step 1: once this returns, every byte below `cut.ckpt_end` is written
    /// and synced, and the segment that holds `cut.start` exists durably with
    /// its length. The answer is `durable_end`.
    ///
    /// # Errors
    /// Any failure of the provider's.
    fn make_durable(&self, cut: &WalCut) -> Result<u64, StoreError>;

    /// Step 6: recycle the segments wholly below `bound`, lowest first, each
    /// rename durable before the next.
    ///
    /// # Errors
    /// Any failure of the provider's.
    fn recycle_below(&self, bound: u64) -> Result<(), StoreError>;
}

/// Where a checkpoint stands when a test's hook is called (`test-hooks` only).
#[cfg(feature = "test-hooks")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CkptPoint {
    /// The gate is held exclusively and the epoch has not moved.
    Gated,
    /// The gate is released, the epoch moved.
    Flipped,
    /// Step 1 is done.
    WalSynced,
    /// Step 2's data phase is done.
    DataWritten,
    /// Step 2's map phase is done, the current homes set.
    MapWritten,
    /// The free set is written: step 2 is done.
    ImageWritten,
    /// Step 3 is done.
    ImageSynced,
    /// Step 4 is done.
    MetaWritten,
    /// Step 5 is done.
    MetaSynced,
    /// Step 6 has released the slots.
    SlotsReleased,
    /// Step 6 is done.
    Done,
}

/// A test's hook (`test-hooks` only): called with the point and the meta being
/// made, which it may forge at [`CkptPoint::ImageSynced`].
#[cfg(feature = "test-hooks")]
pub type CkptHook = Arc<dyn Fn(CkptPoint, &mut Meta) + Send + Sync>;

/// The last meta written, as the next checkpoint needs it.
#[derive(Debug, Clone, Copy)]
struct Newest {
    /// Its `ckpt_id`.
    ckpt_id: u64,
    /// Its `wal_start_lsn`, step 6's bound one checkpoint later.
    wal_start: u64,
}

/// What does not change from one checkpoint of a boot to the next.
#[derive(Debug, Clone, Copy)]
struct Fixed {
    identity: Identity,
    dir_root: u64,
    boot_id: u32,
}

/// The store's checkpointer: the pool, the commit side and the last meta.
pub struct Checkpointer<H: File, L: CommitSide, P: Primitives = StdPrimitives> {
    pool: Arc<Pool<H, P>>,
    side: L,
    fixed: Fixed,
    newest: Mutex<P, Newest>,
    #[cfg(feature = "test-hooks")]
    hook: Mutex<P, Option<CkptHook>>,
}

impl<H: File, L: CommitSide, P: Primitives> Checkpointer<H, L, P> {
    /// The checkpointer of a store whose durable meta is `newest` and whose
    /// pool is at the epoch after it: a store just created ([`create`]) or an
    /// open. `boot_id` goes into every meta it writes.
    pub fn new(pool: Arc<Pool<H, P>>, side: L, newest: &Meta, boot_id: u32) -> Self {
        Checkpointer {
            pool,
            side,
            fixed: Fixed {
                identity: newest.identity,
                dir_root: newest.dir_root,
                boot_id,
            },
            newest: Mutex::new(Newest {
                ckpt_id: newest.ckpt_id,
                wal_start: newest.wal_start_lsn,
            }),
            #[cfg(feature = "test-hooks")]
            hook: Mutex::new(None),
        }
    }

    /// The commit side.
    pub fn side(&self) -> &L {
        &self.side
    }

    /// Run a checkpoint (§13), also when nothing is dirty, and answer its
    /// `ckpt_id`, whose image is durable now. The caller holds no gate, latch
    /// or pin; its thread pins pages, so it is one of the pool's callers
    /// ([`PoolConfig::callers`]).
    ///
    /// # Errors
    /// The first failure, which poisoned the store (§9.2);
    /// [`StoreError::Stopped`] if an earlier one had, that of a checkpoint this
    /// one waited for included, since the gate looks at the mark.
    pub fn checkpoint(&self) -> Result<u64, StoreError> {
        let out = self.under_lock();
        // Every guard is dropped, so a failure's broadcast is made here.
        self.pool.after_nothing(&Hold::nothing(), out)
    }

    fn under_lock(&self) -> Result<u64, StoreError> {
        self.pool.poison().check()?;
        let held = self
            .newest
            .lock()
            .map_err(|_| StoreError::Poisoned("the checkpointer's mutex".into()));
        let mut newest = step(&self.pool, held)?;
        // Declared after the guard, so dropped before it.
        let _panic = MarkIfPanicking { pool: &self.pool };
        let hook = |_at: Point, _meta: &mut Meta| {
            #[cfg(feature = "test-hooks")]
            {
                let hook = self.hook.lock().ok().and_then(|h| h.clone());
                if let Some(hook) = hook {
                    hook(_at, _meta);
                }
            }
        };
        let meta = steps(&self.pool, &self.side, &self.fixed, Some(*newest), &hook)?;
        *newest = Newest {
            ckpt_id: meta.ckpt_id,
            wal_start: meta.wal_start_lsn,
        };
        Ok(meta.ckpt_id)
    }

    /// Install or remove the hook (`test-hooks` only).
    #[cfg(feature = "test-hooks")]
    pub fn set_hook(&self, hook: Option<CkptHook>) {
        if let Ok(mut h) = self.hook.lock() {
            *h = hook;
        }
    }
}

/// The hook's points: in a build without `test-hooks` nothing reads them.
#[cfg(feature = "test-hooks")]
use CkptPoint as Point;

/// The hook's points, in a build that has no hook.
#[cfg(not(feature = "test-hooks"))]
#[derive(Clone, Copy)]
enum Point {
    Gated,
    Flipped,
    WalSynced,
    DataWritten,
    MapWritten,
    ImageWritten,
    ImageSynced,
    MetaWritten,
    MetaSynced,
    SlotsReleased,
    Done,
}

/// A result of a checkpoint step, raised (§9.2) before anything is released.
/// Whatever the error, the mark is made: one of a class that poisons nowhere,
/// or a restart that escaped, is an engine invariant violation inside a
/// checkpoint step (§9.2 "No logical failures"), and a commit side that says it
/// has stopped stops the pool too, with its class if that is one that marks.
fn step<H: File, P: Primitives, T>(
    pool: &Pool<H, P>,
    out: Result<T, StoreError>,
) -> Result<T, StoreError> {
    out.map_err(|e| {
        if let StoreError::Stopped(class) = e
            && class.poisons_in_operation()
        {
            pool.poison().mark(class);
            return e;
        }
        let e = match e {
            StoreError::Restart(_) => broken(format!("a checkpoint step restarted: {e}")),
            e if !e.sqlstate().poisons_in_operation() => broken(format!(
                "a checkpoint step failed with a caller's error: {e}"
            )),
            e => e,
        };
        pool.raise(e, Context::Operation)
    })
}

/// Makes the mark and broadcasts when a panic unwinds through a checkpoint
/// (§9.2 item 4): between two steps the thread holds no latch, pin or gate whose
/// guard would do it.
struct MarkIfPanicking<'a, H: File, P: Primitives> {
    pool: &'a Pool<H, P>,
}

impl<H: File, P: Primitives> Drop for MarkIfPanicking<'_, H, P> {
    fn drop(&mut self) {
        if thread_panicking() {
            self.pool.poison().mark(ENGINE_INVARIANT);
            self.pool.broadcast();
        }
    }
}

/// An engine invariant violation.
fn broken(what: String) -> StoreError {
    StoreError::Internal(format!("{what} (S-STORE §13)"))
}

/// Steps 0 to 6 of the checkpoint that closes the pool's epoch, run with
/// nothing held; `newest` is the last meta, or `None` when a file is created.
/// The answer is the meta written.
fn steps<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    side: &impl CommitSide,
    fixed: &Fixed,
    newest: Option<Newest>,
    hook: &dyn Fn(Point, &mut Meta),
) -> Result<Meta, StoreError> {
    let file = pool.file();

    // Step 0. Everything the meta says of the moment of the flip.
    let mut flip = pool.gate_exclusive()?;
    let k = u64::from(step(pool, flip.epoch())?);
    let follows = newest.map_or(0, |n| n.ckpt_id.saturating_add(1));
    if k != follows {
        let what = format!("epoch {k} closes where image {follows} is due");
        return Err(pool.raise(broken(what), Context::Operation));
    }
    let t = step(pool, side.applied())?;
    let gc_w = step(pool, flip.gc_w())?;
    let cut = step(pool, side.cut(t))?;
    let mut meta = Meta {
        identity: fixed.identity,
        ckpt_id: k,
        t,
        gc_w,
        epoch: step(pool, flip.epoch())?,
        map_root: meta::Ref::NULL,
        map_level: 0,
        free_root: meta::Ref::NULL,
        dir_root: fixed.dir_root,
        next_lpid: 0,
        slot_count: 0,
        wal_start_lsn: cut.start,
        wal_start_prev: cut.start_prev,
        wal_start_prev_crc: cut.start_prev_crc,
        wal_ckpt_end: cut.ckpt_end,
        ts_ckpt_hi: cut.ts_hi,
        boot_id: fixed.boot_id,
    };
    hook(Point::Gated, &mut meta);
    let level = step(pool, pool.map_shape())?.root_level;
    step(pool, flip.record_image_root(level))?;
    flip.advance_epoch()?;
    drop(flip);
    hook(Point::Flipped, &mut meta);

    // Step 1.
    pool.poison().check()?;
    let durable_end = step(pool, side.make_durable(&cut))?;
    hook(Point::WalSynced, &mut meta);

    // Step 2.
    step(pool, pool.step2_data())?;
    hook(Point::DataWritten, &mut meta);
    let map = step(pool, pool.step2_map())?;
    hook(Point::MapWritten, &mut meta);
    let free = step(pool, pool.step2_free())?;
    hook(Point::ImageWritten, &mut meta);
    if u64::from(map.image) != k || u64::from(free.image) != k {
        return Err(pool.raise(
            broken(format!("{map:?} and {free:?} are not image {k}'s")),
            Context::Operation,
        ));
    }
    meta.map_root = map.root;
    meta.map_level = map.level;
    meta.free_root = free.root;
    meta.next_lpid = free.next_lpid;
    meta.slot_count = free.slot_count;

    // Step 3.
    sync_all(pool)?;
    hook(Point::ImageSynced, &mut meta);

    // Step 4: both copies are checked before the first is written.
    let copies = step(pool, meta_blocks(&meta, durable_end))?;
    let primary = meta::meta_slot(k).checked_mul(u64::from(pool.page_size()));
    let replica = REPLICA_OFFSETS.get(meta::meta_parity(k)).copied();
    let places = [primary, replica];
    for (block, place) in copies.iter().zip(places) {
        let at = place.ok_or_else(|| broken(format!("meta {k} has no place")));
        let at = step(pool, at)?;
        pool.poison().check()?;
        step(pool, file.write_at(at, block).map_err(StoreError::Env))?;
    }
    hook(Point::MetaWritten, &mut meta);

    // Step 5.
    sync_all(pool)?;
    hook(Point::MetaSynced, &mut meta);

    // Step 6, one generation behind.
    pool.release_superseded()?;
    hook(Point::SlotsReleased, &mut meta);
    if let Some(n) = newest {
        pool.poison().check()?;
        step(pool, side.recycle_below(n.wal_start))?;
    }
    hook(Point::Done, &mut meta);
    Ok(meta)
}

/// Steps 3 and 5: `sync_all` of the page file, the mark looked at before it.
fn sync_all<H: File, P: Primitives>(pool: &Pool<H, P>) -> Result<(), StoreError> {
    pool.poison().check()?;
    step(pool, pool.file().sync_all().map_err(StoreError::Env))
}

/// The two copies of `meta`, the primary first, checked as step 4 orders: the
/// ranges, and that each block decodes to the meta it was made from (§2.2's
/// domains).
fn meta_blocks(meta: &Meta, durable_end: u64) -> Result<[[u8; REPLICA_BLOCK_LEN]; 2], StoreError> {
    // §10.5: a `gc_w` above `T` is an engine bug at a boot checkpoint too, since
    // the open refused every such meta.
    let ranges = meta.gc_w <= meta.t
        && meta.t <= meta.ts_ckpt_hi
        && meta.wal_start_lsn <= meta.wal_ckpt_end
        && meta.wal_ckpt_end <= durable_end;
    if !ranges {
        return Err(broken(format!(
            "{meta:?}, with durable_end {durable_end}, is out of range"
        )));
    }
    let mut blocks = [[0u8; REPLICA_BLOCK_LEN]; 2];
    for (block, copy) in blocks
        .iter_mut()
        .zip([MetaCopy::Primary, MetaCopy::Replica])
    {
        for (to, from) in block.iter_mut().zip(meta::encode_meta(meta, copy)) {
            *to = from;
        }
        match meta::decode_meta(block) {
            Ok((read, c)) if read == *meta && c == copy => {}
            Ok(_) => return Err(broken(format!("{meta:?} reads back as another"))),
            Err(e) => return Err(broken(format!("a malformed meta: {e}"))),
        }
    }
    Ok(blocks)
}

/// What a file is created with (§2.1, §2.3).
#[derive(Debug, Clone, Copy)]
pub struct CreateOptions {
    /// The page size: one of [`meta::PAGE_SIZES`].
    pub page_size: u32,
    /// Bytes per WAL segment: at least [`MIN_CREATED_WAL_SEG_SIZE`].
    pub wal_seg_size: u32,
    /// The pool's frames.
    pub frames: u32,
    /// The pool's callers.
    pub callers: u32,
}

/// What a test may lower or forge at creation.
#[derive(Debug, Clone, Copy)]
struct Lowered {
    /// The least `wal_seg_size`.
    seg_floor: u64,
    /// The map's fanout.
    fanout: u64,
    /// The `page_size` written into page 0, where a test forges it after the
    /// caller's parameters were checked.
    forged_page_size: Option<u32>,
}

/// A store just created: its pool, at epoch 2, over the page file's locked
/// handle, and meta 1.
pub struct Created<H: File, P: Primitives = StdPrimitives> {
    /// The pool.
    pub pool: Arc<Pool<H, P>>,
    /// Meta 1, of boot id [`CREATING_BOOT`]. Its identity names the WAL's
    /// directory ([`WalDir::of`]).
    pub meta: Meta,
}

/// The boot id of the session that creates a store (§2.3 step 6), from its boot
/// checkpoint on: its records carry it, and its [`Checkpointer`] writes it.
pub const CREATING_BOOT: u32 = 1;

/// Create a store in `env` (§2.3), under the creation lock and on files that
/// nobody else uses: page 0; segment 0; image 0, an empty tree directory under a
/// map of one MapInner, by the checkpoint's own steps; and meta 0. Then the page
/// file gets its name, and the boot checkpoint writes meta 1. When it returns,
/// all of it is durable. The page file is locked for as long as the pool lives.
///
/// After a failure there may be a store or none: a page file under its name is
/// whole. What else is left blocks no later creation, and nothing uses it.
///
/// # Errors
/// [`StoreError::Parameter`] (22023) for a page size or a segment size that a
/// file cannot have, and [`StoreError::BelowMinimum`] for a pool below its
/// minimum, each before anything is written; [`StoreError::Env`], among them
/// `AlreadyExists` if there is a page file, `Locked` (55006) if another
/// creation, or a first open, runs, and the failure of the generator for secrets,
/// before a file of the store is made.
pub fn create<E: Env, P: Primitives>(
    env: &E,
    opts: &CreateOptions,
) -> Result<Created<E::File, P>, StoreError> {
    let lowered = Lowered {
        seg_floor: u64::from(MIN_CREATED_WAL_SEG_SIZE),
        fanout: map::max_fanout(usize::try_from(opts.page_size).unwrap_or(0)),
        forged_page_size: None,
    };
    create_with(env, opts, lowered)
}

/// [`create`] with §12.1's floor of 228 for a segment, the map fanout `fanout`,
/// and, if given, a page size that page 0 gets behind the parameters' check
/// (`test-hooks` only).
///
/// # Errors
/// As [`create`].
#[cfg(feature = "test-hooks")]
pub fn create_for_tests<E: Env, P: Primitives>(
    env: &E,
    opts: &CreateOptions,
    fanout: u64,
    forged_page_size: Option<u32>,
) -> Result<Created<E::File, P>, StoreError> {
    let lowered = Lowered {
        seg_floor: MIN_WAL_SEG_SIZE,
        fanout,
        forged_page_size,
    };
    create_with(env, opts, lowered)
}

fn create_with<E: Env, P: Primitives>(
    env: &E,
    opts: &CreateOptions,
    lowered: Lowered,
) -> Result<Created<E::File, P>, StoreError> {
    // The caller's values, before anything is written.
    if !meta::is_page_size(opts.page_size) {
        return Err(StoreError::Parameter(format!(
            "page_size {} is not one of {:?}",
            opts.page_size,
            meta::PAGE_SIZES
        )));
    }
    if u64::from(opts.wal_seg_size) < lowered.seg_floor {
        return Err(StoreError::Parameter(format!(
            "wal_seg_size {} is below {}",
            opts.wal_seg_size, lowered.seg_floor
        )));
    }
    let cfg = PoolConfig {
        frames: opts.frames,
        page_size: opts.page_size,
        callers: opts.callers,
    };
    PoolSizing::compute(
        cfg.frames,
        cfg.callers,
        OWN_PINNING_THREADS,
        STEP2_RESERVE_FRAMES,
        H_MIN,
    )?;
    // 0. The creation lock, the look at the name, and files of our own.
    let creation = creation_lock(env)?;
    if env.exists(PAGE_FILE)? {
        return Err(StoreError::Env(EnvError::AlreadyExists {
            path: PAGE_FILE.into(),
        }));
    }
    let wal_key = draw_key(env)?;
    let (file, identity) = own_page_file(env, |creation_uuid| Identity {
        format_version: FORMAT_VERSION,
        page_size: lowered.forged_page_size.unwrap_or(opts.page_size),
        checksum_alg: CHECKSUM_CRC32C,
        wal_seg_size: opts.wal_seg_size,
        creation_uuid,
        key_check: wal_key.check(),
        wal_key,
    })?;
    file.lock_exclusive()?;
    let file = Arc::new(file);
    // 1. Page 0, the bytes checked before they are written.
    let page0 = meta::encode_page0(&identity);
    match meta::decode_page0(&page0) {
        Ok(read) if read == identity => {}
        Ok(_) => return Err(broken("page 0 reads back as another".into())),
        Err(e) => return Err(broken(format!("a malformed page 0: {e}"))),
    }
    let slots = meta::min_file_slots(opts.page_size)?;
    let len = slots
        .checked_mul(u64::from(opts.page_size))
        .ok_or_else(|| broken("the new file's length is past u64".into()))?;
    file.write_at(0, &page0)?;
    file.set_len(len)?;
    file.sync_all()?;
    // 2. The WAL directory, its entry synced, and segment 0.
    create_wal(env, WalDir::of(&identity), u64::from(opts.wal_seg_size))?;
    // 3 and 4. Image 0 and meta 0, by the checkpoint's steps, in a pool at
    // epoch 0.
    let pool = Arc::new(Pool::<E::File, P>::for_creation(
        file,
        cfg,
        lowered.fanout,
        slots,
    )?);
    let dir_root = Directory::create(&pool)?.root();
    let fixed = Fixed {
        identity,
        dir_root,
        boot_id: 0,
    };
    let run = |fixed: &Fixed, newest: Option<Newest>| {
        let out = steps(&pool, &NoCommits, fixed, newest, &|_, _| {});
        pool.after_nothing(&Hold::nothing(), out)
    };
    let meta = run(&fixed, None)?;
    // 5. The name, once everything under it is durable.
    env.rename(&unfinished_name(&identity), PAGE_FILE)?;
    env.sync_dir("")?;
    drop(creation);
    // 6. The boot checkpoint. Its meta 1 says that the name is durable.
    let newest = Newest {
        ckpt_id: meta.ckpt_id,
        wal_start: meta.wal_start_lsn,
    };
    let boot_id = CREATING_BOOT;
    let meta = run(&Fixed { boot_id, ..fixed }, Some(newest))?;
    Ok(Created { pool, meta })
}

/// The creation lock (§2.3), held until the answer is dropped: an exclusive lock
/// on [`CREATION_LOCK`], which is made if it is missing.
pub(crate) fn creation_lock<E: Env>(env: &E) -> Result<E::File, StoreError> {
    let open = |mode| env.open(CREATION_LOCK, mode);
    let file = match open(OpenMode::ReadWrite) {
        Err(EnvError::NotFound { .. }) => match open(OpenMode::CreateNew) {
            // Another one made it in between.
            Err(EnvError::AlreadyExists { .. }) => open(OpenMode::ReadWrite),
            made => made,
        },
        found => found,
    }?;
    file.lock_exclusive()?;
    Ok(file)
}

/// A new file's `wal_key` (§2.1 "Where it comes from"). 16 zero bytes are what a
/// generator gives that does not work, so they are its failure.
fn draw_key<E: Env>(env: &E) -> Result<WalKey, StoreError> {
    let mut bytes = [0; WalKey::LEN];
    env.secret(&mut bytes)?;
    if bytes == [0; WalKey::LEN] {
        return Err(StoreError::Env(EnvError::Io {
            op: "secret",
            path: String::new(),
            kind: std::io::ErrorKind::InvalidData,
            detail: "the generator for secrets gave zeros alone".into(),
        }));
    }
    Ok(WalKey::new(bytes))
}

/// How many names a creation tries. Only an `Env` whose random values repeat
/// comes near it.
const DRAWS: usize = 1000;

/// The page file, made new under its unfinished name, and its identity: that of
/// a `creation_uuid` whose two names nobody has (§2.3 step 0). What an earlier
/// creation left is not touched.
fn own_page_file<E: Env>(
    env: &E,
    identity: impl Fn([u8; 16]) -> Identity,
) -> Result<(E::File, Identity), StoreError> {
    for _ in 0..DRAWS {
        let drawn = u128::from(env.rand()) << 64 | u128::from(env.rand());
        let identity = identity(drawn.to_be_bytes());
        if env.exists(&WalDir::of(&identity).path())? {
            continue;
        }
        match env.open(&unfinished_name(&identity), OpenMode::CreateNew) {
            Ok(file) => return Ok((file, identity)),
            Err(EnvError::AlreadyExists { .. }) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Err(broken(format!(
        "{DRAWS} creation_uuids drawn, and each has a file"
    )))
}

/// The commit side of a file being created: no commit, an empty WAL.
struct NoCommits;

impl CommitSide for NoCommits {
    fn applied(&self) -> Result<u64, StoreError> {
        Ok(0)
    }

    fn cut(&self, _t: u64) -> Result<WalCut, StoreError> {
        Ok(WalCut {
            ckpt_end: 0,
            ts_hi: 0,
            start: 0,
            start_prev: PREV_NONE.0,
            start_prev_crc: PREV_NONE.1,
        })
    }

    fn make_durable(&self, _cut: &WalCut) -> Result<u64, StoreError> {
        Ok(0)
    }

    fn recycle_below(&self, _bound: u64) -> Result<(), StoreError> {
        Ok(())
    }
}
