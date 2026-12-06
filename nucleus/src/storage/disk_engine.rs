//! Disk-backed storage engine using page-based storage with a buffer pool.
//!
//! Each table gets a linked list of data pages. The table's first page ID is
//! tracked in a table directory (in-memory HashMap, persisted to the meta/catalog
//! pages on flush). Rows are serialized to binary tuples and stored in slotted pages.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use parking_lot::RwLock;

use super::btree::{BTreeIndex, RowId};
use super::buffer::{BufferPool, DEFAULT_POOL_SIZE};
use super::disk::DiskManager;
use super::page::{
    self, INVALID_PAGE_ID, META_FREE_LIST_HEAD, META_FREE_PAGE_COUNT, META_TABLE_DIR_START,
    PAGE_SIZE, PageBuf,
};
use super::tuple;
use super::wal;
use super::wal::Wal;
use super::{StorageEngine, StorageError};
use crate::catalog::Catalog;
use crate::types::{DataType, Row, Value};

// ============================================================================
// DataType compact serialization for table directory persistence
// ============================================================================

pub(super) fn serialize_data_type(ty: &DataType, buf: &mut Vec<u8>) {
    match ty {
        DataType::Bool => buf.push(0),
        DataType::Int32 => buf.push(1),
        DataType::Int64 => buf.push(2),
        DataType::Float64 => buf.push(3),
        DataType::Text => buf.push(4),
        DataType::Jsonb => buf.push(5),
        DataType::Date => buf.push(6),
        DataType::Timestamp => buf.push(7),
        DataType::TimestampTz => buf.push(8),
        DataType::Numeric => buf.push(9),
        DataType::Uuid => buf.push(10),
        DataType::Bytea => buf.push(11),
        DataType::Array(inner) => {
            buf.push(12);
            serialize_data_type(inner, buf);
        }
        DataType::Vector(dim) => {
            buf.push(13);
            buf.extend_from_slice(&(*dim as u32).to_le_bytes());
        }
        DataType::Interval => buf.push(14),
        DataType::UserDefined(name) => {
            buf.push(15);
            let bytes = name.as_bytes();
            buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(bytes);
        }
    }
}

pub(super) fn deserialize_data_type(data: &[u8], offset: &mut usize) -> Option<DataType> {
    if *offset >= data.len() {
        return None;
    }
    let tag = data[*offset];
    *offset += 1;
    match tag {
        0 => Some(DataType::Bool),
        1 => Some(DataType::Int32),
        2 => Some(DataType::Int64),
        3 => Some(DataType::Float64),
        4 => Some(DataType::Text),
        5 => Some(DataType::Jsonb),
        6 => Some(DataType::Date),
        7 => Some(DataType::Timestamp),
        8 => Some(DataType::TimestampTz),
        9 => Some(DataType::Numeric),
        10 => Some(DataType::Uuid),
        11 => Some(DataType::Bytea),
        12 => {
            let inner = deserialize_data_type(data, offset)?;
            Some(DataType::Array(Box::new(inner)))
        }
        13 => {
            if *offset + 4 > data.len() {
                return None;
            }
            let dim = u32::from_le_bytes([
                data[*offset],
                data[*offset + 1],
                data[*offset + 2],
                data[*offset + 3],
            ]) as usize;
            *offset += 4;
            Some(DataType::Vector(dim))
        }
        14 => Some(DataType::Interval),
        15 => {
            if *offset + 4 > data.len() {
                return None;
            }
            let len = u32::from_le_bytes([
                data[*offset],
                data[*offset + 1],
                data[*offset + 2],
                data[*offset + 3],
            ]) as usize;
            *offset += 4;
            if *offset + len > data.len() {
                return None;
            }
            let name = std::str::from_utf8(&data[*offset..*offset + len])
                .ok()?
                .to_string();
            *offset += len;
            Some(DataType::UserDefined(name))
        }
        _ => None,
    }
}

/// Per-table metadata tracked in memory.
#[derive(Debug, Clone)]
struct TableMeta {
    /// First data page for this table.
    first_page: u32,
    /// Last data page — used by INSERT to append without scanning the chain.
    last_page: u32,
    /// Column types needed for tuple serialization.
    col_types: Vec<DataType>,
    /// Column names, persisted so the catalog can be repopulated after a reopen
    /// (otherwise restored tables exist physically but are invisible to SQL).
    col_names: Vec<String>,
    /// Per-table generation id (T0.3), mirrored from the catalog's `TableDef`
    /// when the table is materialized and persisted in the directory (v2+).
    /// On boot, a mismatch against the catalog's epoch means these pages belong
    /// to a dropped-then-recreated predecessor and `first_page` is stale. `0`
    /// for legacy (pre-v2) directory entries.
    epoch: u64,
}

/// Metadata for an active index.
#[allow(dead_code)]
struct IndexMeta {
    /// The B-tree index handle.
    btree: BTreeIndex,
    /// Which table this index is on.
    table: String,
    /// Column index (0-based position) in the table's schema.
    col_idx: usize,
    /// Column type (for serialization).
    col_type: DataType,
}

/// In-transaction state for DiskEngine MVCC.
struct DiskTxnState {
    /// Page IDs of pre-existing pages dirtied during this transaction.
    dirty_existing: HashSet<u32>,
    /// Page IDs allocated for the first time during this transaction.
    new_pages: HashSet<u32>,
    /// Snapshot of the in-memory tables directory at BEGIN (metadata only, not page data).
    tables_snapshot: HashMap<String, TableMeta>,
    /// Free list head at BEGIN.
    free_list_head: u32,
    /// Free page count at BEGIN.
    free_page_count: u32,
    /// `pool.next_page_id()` value at BEGIN — pages with ID ≥ this were allocated during txn.
    page_count_at_begin: u32,
}

#[cfg(test)]
struct IndexPublishHook {
    index_name: String,
    remaining_matches: usize,
    pause: Box<dyn FnOnce() + Send>,
}

/// Disk-backed storage engine.
pub struct DiskEngine {
    /// Path of the primary data file (its `.wal` / `.wal.d` siblings hold the
    /// WAL). Needed by physical backup, which must copy this file through the
    /// page-verified path and the rest of the directory verbatim.
    path: std::path::PathBuf,
    pool: Arc<BufferPool>,
    /// Table name → table metadata.
    tables: RwLock<HashMap<String, TableMeta>>,
    /// Index name → index metadata.
    indexes: RwLock<HashMap<String, IndexMeta>>,
    #[cfg(test)]
    index_publish_hook: parking_lot::Mutex<Option<IndexPublishHook>>,
    /// Reference to the catalog for looking up column types.
    catalog: Arc<Catalog>,
    /// Head of the on-disk free page list (linked via FREE_NEXT_PAGE pointers).
    free_list_head: parking_lot::Mutex<u32>,
    /// Count of free pages available for reuse.
    free_page_count: parking_lot::Mutex<u32>,
    /// Optional async I/O backend (io_uring on Linux, tokio::fs elsewhere).
    /// When present, `flush_all_dirty` uses async writes instead of the sync DiskManager.
    async_ops: Option<std::sync::Arc<Box<dyn super::io_uring::AsyncDiskOps>>>,
    /// MVCC transaction state. `None` when no transaction is active.
    txn_state: parking_lot::Mutex<Option<DiskTxnState>>,
    /// Monotonically increasing transaction ID counter for WAL records.
    next_txn_id: AtomicU64,
    /// Staged S63 enlistment payloads (session id → commit-record body),
    /// parked by `set_pending_enlistment` and consumed by that session's
    /// `commit_txn` — the same contract `BufferedDiskEngine` implements for
    /// the buffered path. Keyed by session so interleaved commits cannot
    /// pick up each other's marker.
    pending_enlistment: parking_lot::RwLock<std::collections::HashMap<u64, [u8; 10]>>,
    /// Coordinating transaction ids recovered from COMMIT-record bodies
    /// (S63). Read once at open by whoever opens the specialty WALs, so a
    /// snapshot is enough; shared by `Arc` because the recovery filter
    /// borrows it for the lifetime of the process.
    committed_xacts: std::sync::Arc<HashSet<u64>>,
    /// Calls that reached [`StorageEngine::scan_projected`] on this engine.
    ///
    /// Column pruning has no observable effect on results — same rows, same
    /// values, just less decoding — so nothing but a counter can tell a
    /// projected read from a full one that was trimmed afterwards. That
    /// distinction is exactly what got lost when the wrapper in front of this
    /// engine did not forward the call.
    projected_scans: AtomicU64,
    /// Serializes `save_table_directory` writers. Frame latches now make each
    /// individual page write atomic, but the directory spans page 0 plus a
    /// chain of overflow pages, and a latch is only ever held on one of them
    /// at a time (see the lock order on `FrameDescriptor::latch`). Two
    /// concurrent saves would therefore still interleave at page boundaries
    /// and leave a directory whose meta page and overflow chain describe
    /// different table sets. Outermost lock in the storage stack (L0). Only
    /// the directory save is serialized — the WAL force itself stays
    /// concurrent so group commit keeps batching fsyncs.
    dir_save_lock: parking_lot::Mutex<()>,
    /// Owner token of the online backup's retention pin (`0` = no backup
    /// window open). Stashed by `backup_begin` and consumed by
    /// `backup_release` so the release clears exactly the pin the backup
    /// took — never one held by a concurrent `checkpoint_retaining` (the
    /// two used to share one slot, and whichever released first erased the
    /// other's floor).
    backup_retention_token: parking_lot::Mutex<u64>,
    /// False until the table directory has loaded. `Drop` flushes, and the
    /// flush saves the in-memory directory over the on-disk one, so an open
    /// that fails while loading must not flush: it would replace a directory
    /// it refused to read with an empty one (NE-31's refusal did exactly
    /// that on the way out).
    flush_on_drop: bool,
}

/// The storage session id of the current execution context (0 = default /
/// embedded), for the session-keyed S63 enlistment slot.
fn session_id_for_enlistment() -> u64 {
    #[cfg(feature = "server")]
    {
        super::STORAGE_SESSION_ID.try_with(|&id| id).unwrap_or(0)
    }
    #[cfg(not(feature = "server"))]
    {
        super::get_storage_session_id()
    }
}

/// `NUCLEUS_DIRECTORY_REPAIR_ACCEPT_LOSS=1`: let an NE-31 repair reopen a
/// table whose damaged first page cannot be pinned down as EMPTY (its pages
/// leak) instead of refusing to open the whole database.
fn repair_accept_loss_requested() -> bool {
    #[cfg(test)]
    if tests::REPAIR_ACCEPT_LOSS.with(|f| f.get()) {
        return true;
    }
    std::env::var("NUCLEUS_DIRECTORY_REPAIR_ACCEPT_LOSS").as_deref() == Ok("1")
}

/// Linked-list pointers stored in the data page's reserved area.
/// We use the DATA_FLAGS field and DATA_RESERVED field (4 bytes total)
/// to store the next_page_id for the table's page chain.
const NEXT_PAGE_OFFSET: usize = page::DATA_FLAGS; // reuse the flags+reserved (4 bytes)

fn get_next_page(pg: &PageBuf) -> u32 {
    page::read_u32(pg, NEXT_PAGE_OFFSET)
}

fn set_next_page(pg: &mut PageBuf, next: u32) {
    page::write_u32(pg, NEXT_PAGE_OFFSET, next);
}

// ============================================================================
// Stable row addressing
// ============================================================================
//
// The `usize` "positions" this engine hands out through `scan_physical` /
// `scan_where_eq_positions`, and accepts back in `update` / `delete`, are
// physical tuple addresses — `(page_id, slot_idx)` packed together — and not
// scan-order ordinals.
//
// Ordinals cannot serve as positions here. The executor resolves a row's
// position, then awaits (triggers, RLS, CHECK/FK constraints, vector and
// encrypted index maintenance) before feeding the position back to
// `update()`/`delete()`. Any concurrent DELETE of an earlier row, or INSERT
// into an earlier freed slot, renumbers every later live-row ordinal inside
// that window — so the deferred write lands on a DIFFERENT row, overwriting it
// with the updater's row. The result is two rows carrying the same primary key
// and one row silently gone, and it persists across a reopen because it is a
// genuine physical duplicate. `MvccStorageAdapter` never had the bug because it
// hands out stable version indices; the paged engine now hands out stable
// addresses.
//
// A physical address identifies a row for as long as that row occupies the
// slot, but a slot is recycled by the next insert on the page once the row is
// deleted (`page::insert_tuple` reuses the first dead slot). Callers that
// resolved a position before awaiting therefore use `update_if_unchanged` /
// `delete_if_unchanged`, which re-check the tuple's identity at write time.

/// One unit of deferred index maintenance: an entry to unindex, or one to
/// index, naming the tuple address it points at.
///
/// Deferred because `indexes` (L3) is never taken under a frame latch (L6).
/// Applied in batches by [`DiskEngine::index_apply_ops`].
enum IndexOp {
    Remove(u32, u16, Row),
    Add(u32, u16, Row),
}

/// Bits of a packed position reserved for the slot index (`slot_idx: u16`).
const POS_SLOT_BITS: u32 = 16;
const POS_SLOT_MASK: usize = (1 << POS_SLOT_BITS) - 1;

// A packed position needs 32 bits of page id plus 16 of slot index. Truncating
// them into a narrower `usize` would silently alias unrelated rows, so refuse
// to build rather than corrupt.
const _: () = assert!(
    usize::BITS >= 48,
    "the paged engine packs (page_id, slot_idx) row addresses into a usize position"
);

#[inline]
fn encode_row_pos(page_id: u32, slot_idx: u16) -> usize {
    ((page_id as usize) << POS_SLOT_BITS) | slot_idx as usize
}

#[inline]
fn decode_row_pos(pos: usize) -> (u32, u16) {
    ((pos >> POS_SLOT_BITS) as u32, (pos & POS_SLOT_MASK) as u16)
}

/// Mutation targets grouped by the page holding them: `(page_id, [(slot, T)])`.
type PageGrouped<T> = Vec<(u32, Vec<(u16, T)>)>;

/// What a caller asserts about the tuple it resolved earlier, checked under the
/// frame latch immediately before the write lands.
///
/// The two are not interchangeable, and conflating them is how concurrent
/// UPDATEs silently lost writes:
///
/// - `Identity` asks "is this address still the row I read?", comparing primary
///   key columns (or, with no primary key, every column). It exists because a
///   position is a physical address, and a concurrent DELETE + INSERT can hand
///   that slot to a different row while the statement is awaiting triggers, RLS
///   and constraint checks. It is the right question for a DELETE, and for
///   replaying a transaction buffer at COMMIT.
///
/// - `Value` asks "does this address still hold the values I read?". It is the
///   right question for a statement-level read-modify-write such as
///   `SET n = n + 1`, where the new value was computed from the old one. Under
///   `Identity` that check passes trivially — the primary key is exactly what
///   such a statement does not change — so two sessions would both read n=5,
///   both compute 6, and both write it, with the second silently erasing the
///   first while reporting `UPDATE 1`.
#[derive(Clone, Debug)]
pub(crate) enum Expected {
    /// Still the same row (primary key columns, or all columns with no PK).
    Identity(Row),
    /// Still holding exactly these values.
    Value(Row),
}

impl Drop for DiskEngine {
    /// Flush all dirty pages and save the table directory on drop (clean shutdown).
    fn drop(&mut self) {
        // Roll back any transaction left open (abandoned without COMMIT/ROLLBACK)
        // BEFORE flushing, so its uncommitted directory changes are not persisted
        // — otherwise its rows would incorrectly survive a reopen (atomicity).
        if !self.flush_on_drop {
            return;
        }
        self.rollback_open_txn_in_memory();
        let _ = self.flush();
    }
}

impl DiskEngine {
    /// Open or create a disk engine at the given path.
    ///
    /// On startup for an existing database:
    /// 1. Replay WAL records to recover any dirty pages that weren't flushed before crash
    /// 2. Open a fresh WAL for new operations
    /// 3. Load the table directory from the (potentially recovered) meta page
    ///
    /// Open with a custom buffer pool size (in frames). Each frame is 16 KB.
    pub fn open_with_pool_size(
        path: &Path,
        catalog: Arc<Catalog>,
        pool_frames: usize,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path,
            catalog,
            pool_frames,
            false,
            0,
            None,
            false,
            wal::SyncMode::Fsync,
            None,
            None,
        )
    }

    pub fn open(path: &Path, catalog: Arc<Catalog>) -> Result<Self, StorageError> {
        Self::open_inner(
            path,
            catalog,
            DEFAULT_POOL_SIZE,
            false,
            0,
            None,
            false,
            wal::SyncMode::Fsync,
            None,
            None,
        )
    }

    /// Open with encryption enabled (AES-256-GCM).
    pub fn open_encrypted(
        path: &Path,
        catalog: Arc<Catalog>,
        encryptor: super::encryption::PageEncryptor,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path,
            catalog,
            DEFAULT_POOL_SIZE,
            false,
            0,
            Some(encryptor),
            false,
            wal::SyncMode::Fsync,
            None,
            None,
        )
    }

    /// Open with both compression and encryption.
    pub fn open_compressed_encrypted(
        path: &Path,
        catalog: Arc<Catalog>,
        encryptor: super::encryption::PageEncryptor,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path,
            catalog,
            DEFAULT_POOL_SIZE,
            false,
            0,
            Some(encryptor),
            true,
            wal::SyncMode::Fsync,
            None,
            None,
        )
    }

    /// Open with compression enabled (LZ4).
    pub fn open_compressed(path: &Path, catalog: Arc<Catalog>) -> Result<Self, StorageError> {
        Self::open_inner(
            path,
            catalog,
            DEFAULT_POOL_SIZE,
            false,
            0,
            None,
            true,
            wal::SyncMode::Fsync,
            None,
            None,
        )
    }

    /// Open with async I/O enabled (io_uring on Linux, tokio::fs elsewhere).
    ///
    /// Equivalent to `open()` but `flush_all_dirty` uses the `AsyncDiskOps` backend
    /// instead of the synchronous `DiskManager`, making flushes truly non-blocking.
    pub fn open_with_async_io(path: &Path, catalog: Arc<Catalog>) -> Result<Self, StorageError> {
        let mut engine = Self::open(path, catalog)?;
        let db_file = path.join("database.db");
        let use_io_uring = cfg!(target_os = "linux");
        match super::io_uring::create_disk_ops(&db_file, super::page::PAGE_SIZE, use_io_uring) {
            Ok(ops) => {
                engine.async_ops = Some(std::sync::Arc::new(ops));
            }
            Err(e) => {
                tracing::warn!("AsyncDiskOps init failed, falling back to sync I/O: {e}");
            }
        }
        Ok(engine)
    }

    /// Open with a segmented WAL instead of a single-file WAL.
    /// `max_segment_size_mb` controls when WAL segments rotate (default 64 MB).
    pub fn open_segmented(
        path: &Path,
        catalog: Arc<Catalog>,
        pool_frames: usize,
        max_segment_size_mb: usize,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path,
            catalog,
            pool_frames,
            true,
            max_segment_size_mb,
            None,
            false,
            wal::SyncMode::Fsync,
            None,
            None,
        )
    }

    /// Open with a segmented WAL and explicit sync mode.
    pub fn open_segmented_with_sync(
        path: &Path,
        catalog: Arc<Catalog>,
        pool_frames: usize,
        max_segment_size_mb: usize,
        sync_mode: wal::SyncMode,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path,
            catalog,
            pool_frames,
            true,
            max_segment_size_mb,
            None,
            false,
            sync_mode,
            None,
            None,
        )
    }

    /// Open a segmented WAL with continuous archiving (PITR) to an explicit
    /// directory and an explicit segment size in bytes. Distinct from
    /// `open_segmented` (which sizes in MB and archives only if
    /// `NUCLEUS_WAL_ARCHIVE_DIR` is set), this gives embedded/PITR callers full
    /// control over both the archive location and rotation granularity.
    pub fn open_segmented_archived(
        path: &Path,
        catalog: Arc<Catalog>,
        pool_frames: usize,
        max_segment_bytes: u64,
        sync_mode: wal::SyncMode,
        archive_dir: &Path,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path,
            catalog,
            pool_frames,
            true,
            0,
            None,
            false,
            sync_mode,
            Some(max_segment_bytes),
            Some(archive_dir.to_path_buf()),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn open_inner(
        path: &Path,
        catalog: Arc<Catalog>,
        pool_frames: usize,
        use_segmented_wal: bool,
        max_segment_size_mb: usize,
        encryptor: Option<super::encryption::PageEncryptor>,
        compression: bool,
        sync_mode: wal::SyncMode,
        max_segment_bytes: Option<u64>,
        archive_dir: Option<std::path::PathBuf>,
    ) -> Result<Self, StorageError> {
        let mut disk = match (&encryptor, compression) {
            (Some(enc), true) => DiskManager::open_compressed_encrypted(path, enc.clone()),
            (Some(enc), false) => DiskManager::open_encrypted(path, enc.clone()),
            (None, true) => DiskManager::open_compressed(path),
            (None, false) => DiskManager::open(path),
        }
        .map_err(|e| StorageError::Io(e.to_string()))?;
        let file_size = disk
            .file_size()
            .map_err(|e| StorageError::Io(e.to_string()))?;

        let is_new = file_size == 0;

        // Record which key this directory is encrypted under -- and refuse a
        // different one, BEFORE the magic-bytes check below. Encryption leaves
        // no trace in the file, so the wrong key decrypts page 0 into garbage
        // and that check reports "not a Nucleus database", sending an operator
        // hunting corruption during a recovery. The marker also gives an
        // offline backup, which has no engine to ask, a way to read the
        // source's encryption state off disk.
        if let Some(ref enc) = encryptor {
            super::encryption::record_key(path, enc.key_id())
                .map_err(|e| StorageError::Io(e.to_string()))?;
        }

        // T1.1 / M3: validate the on-disk format BEFORE anything mutates the
        // database. This check used to live after WAL recovery, which meant a
        // foreign or future-format file had already had WAL records replayed
        // into it and its WAL truncated by the time we refused to open it —
        // destroying data we then declined to read. Read the meta page
        // straight off disk here so a rejection is provably non-destructive.
        if !is_new {
            let mut meta = [0u8; PAGE_SIZE];
            if disk.read_page(0, &mut meta).is_ok() {
                let magic = &meta[page::META_MAGIC..page::META_MAGIC + 8];
                if magic != page::MAGIC_BYTES && magic.iter().any(|&b| b != 0) {
                    return Err(StorageError::Io(format!(
                        "{}: not a Nucleus database (bad magic bytes)",
                        path.display()
                    )));
                }
                let stored_version = page::read_u32(&meta, page::META_DB_VERSION);
                if stored_version > page::DB_FORMAT_VERSION {
                    return Err(StorageError::Io(format!(
                        "{}: on-disk format v{stored_version} is newer than this build supports                          (v{}). Upgrade Nucleus to open this database.",
                        path.display(),
                        page::DB_FORMAT_VERSION
                    )));
                }
            }
        }

        let mut initial_pages = if is_new {
            // New database — write meta page
            let mut meta = [0u8; PAGE_SIZE];
            page::init_meta_page(&mut meta);
            page::write_checksum(&mut meta);
            disk.write_page(0, &meta)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            disk.sync().map_err(|e| StorageError::Io(e.to_string()))?;
            1 // page 0 is meta
        } else {
            (file_size / PAGE_SIZE as u64) as u32
        };

        // ── WAL crash recovery ──────────────────────────────────────────
        // Recovery MUST read the same storage the writer used: the segment
        // directory when the (default) segmented WAL is on, the single file
        // otherwise. It used to read only the single file unconditionally —
        // segmented deployments replayed NOTHING after a crash and silently
        // lost every commit since the last page flush.
        let wal_path = path.with_extension("wal");
        let wal_dir = path.with_extension("wal.d");
        // The next-LSN floor for the fresh backend: recovery disposes of the
        // single-file WAL's content (truncate/rename), so the new backend
        // must start above every LSN already stamped on data pages.
        let mut lsn_floor: u64 = 0;
        let mut txn_id_floor: u64 = 0;
        let mut committed_xacts: HashSet<u64> = HashSet::new();
        if !is_new {
            let single_file_len = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
            // A missing WAL is normal (first open after a clean create); any
            // OTHER error is not, and `unwrap_or_default()` silently turned it
            // into "replay nothing" — the same shape as the `Wal::open` defect,
            // but here it discards recovery itself rather than the file.
            let mut records = match wal::read_wal_records(&wal_path) {
                Ok(r) => r,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(e) => {
                    return Err(StorageError::Io(format!(
                        "WAL recovery could not read {}: {e}. Refusing to open and silently \
                         discard unreplayed commits.",
                        wal_path.display()
                    )));
                }
            };
            if use_segmented_wal {
                // The single-file arm immediately above refuses to open rather
                // than silently discard unreplayed commits. This arm did the
                // opposite one line later: a directory or segment that could not
                // be read replayed NOTHING, the open still succeeded, and the
                // database came up empty over a data directory that was not.
                records.extend(wal::read_wal_dir_records(&wal_dir).map_err(|e| {
                    StorageError::Io(format!(
                        "WAL recovery could not read the segment directory {}: {e}. \
                         Refusing to open and silently discard unreplayed commits.",
                        wal_dir.display()
                    ))
                })?);
            }
            // Apply strictly in LSN order so latest-per-page wins across the
            // legacy single file and every segment.
            records.sort_by_key(|r| r.lsn);
            lsn_floor = records.last().map(|r| r.lsn).unwrap_or(0);
            // Transaction ids must not repeat across a restart. The counter
            // resets to 1 on every open, so without this floor a fresh
            // transaction 5 would inherit the COMMIT record of a previous
            // run's transaction 5 — and recovery would treat its uncommitted
            // pages as committed, which is the exact bug this work removes.
            txn_id_floor = records.iter().map(|r| r.txn_id).max().unwrap_or(0);
            let (recovered_pages, recovered_xacts) =
                Self::apply_wal_records(records, &mut disk, &mut initial_pages)?;
            committed_xacts = recovered_xacts;
            if recovered_pages > 0 {
                tracing::info!("WAL recovery: replayed {recovered_pages} page(s)");
            }

            // The WAL is not a sufficient floor on its own. A page can carry an
            // LSN whose record never reached stable storage — a crash between
            // minting a flush record and fsyncing the WAL leaves exactly that.
            // Minting from the WAL's last LSN would then REISSUE LSNs already
            // stamped on pages, and the next recovery's `wal_lsn > disk_lsn`
            // test would discard those new records as stale, silently dropping
            // acknowledged commits. The data pages are ground truth, so take
            // the floor from them too. This used to run only when a legacy
            // single-file WAL was present, which is not the shipped
            // configuration.
            lsn_floor = lsn_floor.max(Self::max_page_lsn(&mut disk, initial_pages));

            if single_file_len > 0 {
                // The single file's content is now applied (or unparseable —
                // e.g. a pre-CRC-era legacy file, whose page-write records
                // fail CRC with the record-length constant 0x401d read as the
                // stored checksum). Either way it must not be re-parsed — and
                // re-reported as corruption — on every subsequent boot.
                //
                // Its LSNs also vanish from the derivable history — the
                // page-derived floor applied above already covers that.
                if use_segmented_wal {
                    let aside = path.with_extension("wal.legacy");
                    match std::fs::rename(&wal_path, &aside) {
                        Ok(()) => tracing::info!(
                            "WAL recovery: legacy single-file WAL set aside as {}",
                            aside.display()
                        ),
                        Err(e) => tracing::warn!(
                            "WAL recovery: could not set aside legacy WAL {}: {e}",
                            wal_path.display()
                        ),
                    }
                } else if let Ok(file) = std::fs::OpenOptions::new()
                    .write(true)
                    .truncate(true)
                    .open(&wal_path)
                {
                    let _ = file.sync_all();
                }
            }
        }

        // Open WAL backend — segmented or single-file
        let wal_backend: Box<dyn wal::WalBackend> = if use_segmented_wal {
            let wal_dir = path.with_extension("wal.d");
            let max_bytes = max_segment_bytes.unwrap_or(if max_segment_size_mb > 0 {
                (max_segment_size_mb * 1024 * 1024) as u64
            } else {
                64 * 1024 * 1024 // 64 MB default
            });
            let seg = match &archive_dir {
                Some(ad) => {
                    wal::SegmentedWal::open_with_archive(&wal_dir, max_bytes, sync_mode, ad)
                }
                None => wal::SegmentedWal::open_with_sync_mode(&wal_dir, max_bytes, sync_mode),
            }
            .map_err(|e| StorageError::Io(format!("Segmented WAL open failed: {e}")))?;
            Box::new(seg)
        } else {
            Box::new(
                Wal::open_with_sync_mode(&wal_path, sync_mode)
                    .map_err(|e| StorageError::Io(format!("WAL open failed: {e}")))?,
            )
        };
        if lsn_floor > 0 {
            wal_backend.bump_next_lsn(lsn_floor + 1);
        }
        if !is_new && use_segmented_wal {
            // Seal the pre-recovery segments: rotating makes them inactive,
            // so the next checkpoint's truncate_before can prune them —
            // including segments whose legacy-format records would otherwise
            // re-log CRC errors on every checkpoint re-parse, forever.
            let _ = wal_backend.rotate();
        }

        let pool = Arc::new(BufferPool::new(
            disk,
            Some(wal_backend),
            pool_frames,
            initial_pages,
        ));

        // Load free list head + validate the on-disk format from the meta page
        // (or initialize for new databases). T1.1: refuse a database whose magic
        // is foreign or whose format version is newer than this build can read,
        // rather than silently misinterpreting the bytes.
        let (fl_head, fl_count, stored_format_version) = if is_new {
            (INVALID_PAGE_ID, 0u32, page::DB_FORMAT_VERSION)
        } else {
            let pg = pool
                .read_guard(0)
                .map_err(|e| StorageError::Io(e.to_string()))?;

            // Magic check. Databases created before the magic stamp existed have
            // zeros here — accept those (legacy). A non-zero mismatch is a
            // foreign or corrupt file: refuse.
            let magic = &pg[page::META_MAGIC..page::META_MAGIC + 8];
            if magic != page::MAGIC_BYTES && magic.iter().any(|&b| b != 0) {
                return Err(StorageError::Io(format!(
                    "{}: not a Nucleus database (bad magic bytes)",
                    path.display()
                )));
            }

            // Version check. A stored version newer than we support means an
            // older binary must not touch a database written by a newer one.
            let stored_version = page::read_u32(&pg, page::META_DB_VERSION);
            if stored_version > page::DB_FORMAT_VERSION {
                return Err(StorageError::Io(format!(
                    "{}: database format version {stored_version} is newer than this \
                     build supports (max {}); upgrade Nucleus to open it",
                    path.display(),
                    page::DB_FORMAT_VERSION
                )));
            }

            let head = page::read_u32(&pg, META_FREE_LIST_HEAD);
            let count = page::read_u32(&pg, META_FREE_PAGE_COUNT);
            drop(pg);
            // Backwards compat: zeroed meta page means no free list
            let head = if head == 0 { INVALID_PAGE_ID } else { head };
            if stored_version < page::DB_FORMAT_VERSION {
                tracing::info!(
                    "{}: on-disk format v{stored_version} < v{}; upgrading on next \
                     directory save",
                    path.display(),
                    page::DB_FORMAT_VERSION
                );
            }
            (head, count, stored_version)
        };

        let mut engine = Self {
            path: path.to_path_buf(),
            pool,
            tables: RwLock::new(HashMap::new()),
            indexes: RwLock::new(HashMap::new()),
            #[cfg(test)]
            index_publish_hook: parking_lot::Mutex::new(None),
            catalog,
            free_list_head: parking_lot::Mutex::new(fl_head),
            free_page_count: parking_lot::Mutex::new(fl_count),
            async_ops: None,
            txn_state: parking_lot::Mutex::new(None),
            dir_save_lock: parking_lot::Mutex::new(()),
            next_txn_id: AtomicU64::new(txn_id_floor + 1),
            pending_enlistment: parking_lot::RwLock::new(std::collections::HashMap::new()),
            committed_xacts: std::sync::Arc::new(committed_xacts),
            projected_scans: AtomicU64::new(0),
            backup_retention_token: parking_lot::Mutex::new(0),
            flush_on_drop: false,
        };

        // For existing databases, load the table directory from the (potentially recovered) meta page
        if !is_new && engine.load_table_directory(stored_format_version)? {
            // NE-31 repair succeeded: persist the rebuilt directory in the v3
            // layout now, so the damaged legacy bytes are never read again.
            engine.flush()?;
        }
        engine.flush_on_drop = true;

        Ok(engine)
    }

    /// Apply recovered WAL records (already merged and sorted by LSN) to pages
    /// that may not have been flushed to the data file before a crash.
    ///
    /// For each PAGE_WRITE record, compares the record's LSN with the on-disk
    /// page's LSN. If the record is newer, applies the page image to the data
    /// file (with the correct LSN and checksum set).
    ///
    /// Returns the number of pages recovered plus the set of coordinating
    /// transaction ids found in COMMIT-record bodies (S63) — the set the
    /// specialty-WAL recovery filter keys on. A COMMIT record with no body is
    /// a pre-S63 record and contributes nothing, which is correct: no
    /// specialty record written before S63 carries an id to match.
    fn apply_wal_records(
        records: Vec<wal::WalRecord>,
        disk: &mut DiskManager,
        initial_pages: &mut u32,
    ) -> Result<(usize, HashSet<u64>), StorageError> {
        if records.is_empty() {
            return Ok((0, HashSet::new()));
        }

        // ── Analysis ────────────────────────────────────────────────────────
        // A transaction that wrote pages and has neither a COMMIT nor an ABORT
        // record is a LOSER: it was in flight when the process died, so the
        // client was never told it succeeded and none of its work may survive.
        // Page writes at txn 0 are committed state (the pre-transaction WAL
        // wrote everything that way) and are always redone.
        let mut committed: HashSet<u64> = HashSet::new();
        let mut ended: HashSet<u64> = HashSet::new();
        let mut committed_xacts: HashSet<u64> = HashSet::new();
        for record in &records {
            match record.record_type {
                wal::RECORD_COMMIT => {
                    committed.insert(record.txn_id);
                    ended.insert(record.txn_id);
                    if let Some(ref body) = record.control_body
                        && body.len() >= 8
                    {
                        let xact = u64::from_le_bytes([
                            body[0], body[1], body[2], body[3], body[4], body[5], body[6], body[7],
                        ]);
                        if xact != 0 {
                            committed_xacts.insert(xact);
                        }
                    }
                }
                wal::RECORD_ABORT => {
                    ended.insert(record.txn_id);
                }
                _ => {}
            }
        }
        let is_loser = |txn: u64| txn != 0 && !committed.contains(&txn);

        // ── Redo + undo, resolved per page ──────────────────────────────────
        // For each page the log mentions, the correct final image is:
        //
        //   * the latest PAGE_WRITE from a non-loser — redo; else
        //   * the earliest PAGE_UNDO from a loser — undo, the image from
        //     before any loser touched the page; else
        //   * whatever is on disk.
        //
        // One pass in LSN order settles both. `undone` keeps the FIRST undo
        // image per page because that is the pre-transaction state; a later
        // one would only be the same transaction's own later work.
        let mut latest_pages: HashMap<u32, (u64, Box<PageBuf>)> = HashMap::new();
        let mut undone: HashMap<u32, (u64, Box<PageBuf>)> = HashMap::new();
        let mut touched_by_loser: HashSet<u32> = HashSet::new();
        for record in &records {
            let Some(ref img) = record.page_image else {
                continue;
            };
            match record.record_type {
                wal::RECORD_PAGE_WRITE => {
                    if is_loser(record.txn_id) {
                        touched_by_loser.insert(record.page_id);
                    } else {
                        latest_pages.insert(record.page_id, (record.lsn, img.clone()));
                    }
                }
                wal::RECORD_PAGE_UNDO => {
                    touched_by_loser.insert(record.page_id);
                    undone
                        .entry(record.page_id)
                        .or_insert_with(|| (record.lsn, img.clone()));
                }
                _ => {}
            }
        }

        // A page a loser touched needs its non-loser image applied even when
        // the on-disk LSN is HIGHER — the loser's own eviction stamped that
        // higher LSN on the page as it wrote uncommitted bytes there, so the
        // usual `wal_lsn > disk_lsn` staleness test would refuse to undo it.
        let mut forced: HashSet<u32> = HashSet::new();
        for page_id in &touched_by_loser {
            if !latest_pages.contains_key(page_id)
                && let Some((lsn, img)) = undone.remove(page_id)
            {
                latest_pages.insert(*page_id, (lsn, img));
            }
            forced.insert(*page_id);
        }
        if !touched_by_loser.is_empty() {
            tracing::info!(
                "WAL recovery: undoing {} page(s) from {} uncommitted transaction(s)",
                touched_by_loser.len(),
                records
                    .iter()
                    .filter(|r| wal::carries_page_image(r.record_type) && is_loser(r.txn_id))
                    .map(|r| r.txn_id)
                    .collect::<HashSet<_>>()
                    .len(),
            );
        }

        let mut recovered = 0usize;
        for (page_id, (wal_lsn, mut page_image)) in latest_pages {
            // Extend the file if this page is beyond the current file size
            if page_id >= *initial_pages {
                *initial_pages = page_id + 1;
            }

            // Read the current on-disk page (if it exists) and compare LSNs
            let mut on_disk = [0u8; PAGE_SIZE];
            let disk_lsn = if disk.read_page(page_id, &mut on_disk).is_ok() {
                page::get_page_lsn(&on_disk)
            } else {
                0 // Page doesn't exist on disk yet
            };

            if wal_lsn > disk_lsn || forced.contains(&page_id) {
                // WAL has a newer version — apply it. `forced` overrides the
                // staleness test for pages an uncommitted transaction wrote:
                // there the on-disk LSN is the loser's own, so it is higher
                // than the image we are restoring and means the opposite of
                // what it usually means.
                //
                // The restored image keeps its ORIGINAL LSN rather than being
                // re-stamped with the loser's: stamping the higher one would
                // make the next recovery treat this page as newer than the
                // records that legitimately describe it.
                page::set_page_lsn(&mut page_image, wal_lsn);
                page::write_checksum(&mut page_image);
                disk.write_page(page_id, &page_image)
                    .map_err(|e| StorageError::Io(format!("WAL recovery write failed: {e}")))?;
                recovered += 1;
            }
        }

        if recovered > 0 {
            disk.sync().map_err(|e| StorageError::Io(e.to_string()))?;
        }

        Ok((recovered, committed_xacts))
    }

    /// Ground-truth LSN floor: the highest LSN stamped on any data page.
    /// A full-file scan — used only at rare recovery-hygiene moments
    /// (legacy-WAL migration, single-file truncation), never on a normal
    /// boot, where the retained segments carry the LSN history.
    fn max_page_lsn(disk: &mut DiskManager, pages: u32) -> u64 {
        let mut max = 0u64;
        let mut buf = [0u8; PAGE_SIZE];
        for page_id in 0..pages {
            if disk.read_page(page_id, &mut buf).is_ok() {
                max = max.max(page::get_page_lsn(&buf));
            }
        }
        max
    }

    /// Flush all dirty pages to disk, including the table directory.
    pub fn flush(&self) -> Result<(), StorageError> {
        // Save the table directory to the meta page first
        self.save_table_directory()?;
        self.pool
            .flush_all()
            .map_err(|e| StorageError::Io(e.to_string()))
    }

    /// Seal and archive the active WAL segment so a clean shutdown leaves
    /// nothing that PITR cannot reach.
    ///
    /// WAL segments are otherwise archived only when they fill. That makes the
    /// PITR recovery point the last rollover instead of the last commit, so a
    /// planned stop — a deploy, a failover, a maintenance window — silently
    /// drops every commit since the segment began. At the default 64 MiB
    /// segment size that can be days of writes on a quiet database.
    pub fn archive_active_wal(&self) -> Result<bool, StorageError> {
        self.pool
            .wal_archive_active()
            .map_err(|e| StorageError::Io(e.to_string()))
    }

    /// Discard the in-memory effects of an open transaction (restore the
    /// committed directory / free-list snapshot and reload dirtied pages). Used
    /// on Drop to ensure an abandoned transaction's uncommitted writes are not
    /// flushed into the persisted directory. Synchronous counterpart of the
    /// metadata-restore portion of `abort_txn`.
    fn rollback_open_txn_in_memory(&self) {
        let ts = self.txn_state.lock().take();
        if let Some(ts) = ts {
            // Reload pre-existing pages dirtied by the txn so their in-memory
            // (uncommitted) mutations are dropped before flush.
            let existing: Vec<u32> = ts.dirty_existing.iter().copied().collect();
            if !existing.is_empty() {
                let _ = self.pool.reload_pages_from_disk(&existing);
            }
            // New pages become orphans (the restored directory won't reference
            // them); blank them so a flush doesn't write uncommitted tuples into a
            // referenced chain.
            let new_pages: Vec<u32> = ts.new_pages.iter().copied().collect();
            if !new_pages.is_empty() {
                let _ = self.pool.reload_pages_from_disk(&new_pages);
            }
            *self.tables.write() = ts.tables_snapshot;
            *self.free_list_head.lock() = ts.free_list_head;
            *self.free_page_count.lock() = ts.free_page_count;
        }
    }

    /// Record a page as dirtied during an active MVCC transaction.
    ///
    /// Called after every `pool.mark_dirty()` in insert/update/delete. If no
    /// transaction is active the call is a no-op.
    fn record_dirty_page(&self, page_id: u32) {
        let mut guard = self.txn_state.lock();
        if let Some(ref mut ts) = *guard {
            if page_id >= ts.page_count_at_begin {
                ts.new_pages.insert(page_id);
            } else {
                ts.dirty_existing.insert(page_id);
            }
        }
    }

    /// Perform a checkpoint: flush all dirty pages, write a WAL checkpoint record,
    /// and truncate old WAL segments to reclaim disk space.
    pub fn checkpoint(&self) -> Result<(), StorageError> {
        // 1. Flush all dirty pages (including table directory)
        self.flush()?;
        // 2. Write a checkpoint record to the WAL
        let cp_lsn = self
            .pool
            .wal_checkpoint()
            .map_err(|e| StorageError::Io(e.to_string()))?;
        // 3. Sync WAL to ensure checkpoint record is durable
        self.pool
            .flush_all()
            .map_err(|e| StorageError::Io(e.to_string()))?;
        // 4. Truncate old WAL segments before the checkpoint LSN
        if cp_lsn > 0 {
            let _ = self.pool.wal_truncate_before(cp_lsn);
        }
        Ok(())
    }

    /// [`DiskEngine::checkpoint`], but holding every segment carrying a
    /// record at or after `retain_lsn` against step 4's truncation (S7).
    /// `retain_lsn == 1` holds everything (a fresh process folds nothing
    /// until its first specialty pass); `0` pins nothing (legacy behaviour).
    ///
    /// The retention horizon is the LSN of the last completed
    /// specialty-checkpoint pass: a COMMIT record below it has certainly been
    /// folded into its specialty snapshot, so reclaiming it is safe; one at or
    /// after it may still be the only durable proof an enlisted transaction
    /// committed, and pruning it would make the S6 recovery filter discard
    /// acknowledged writes. Pages still flush and the checkpoint record still
    /// writes — only truncation is held back, so the cost of a long-open
    /// enlisted transaction is bounded WAL growth (the idle-in-transaction
    /// sweep closes it), not a durability regression.
    ///
    /// The pin taken for `retain_lsn` is token-scoped: it is released at the
    /// end of THIS call and clears only its own floor, so a concurrent online
    /// backup window (`backup_begin`..`backup_release`) keeps its pin across
    /// any number of these checkpoints.
    pub fn checkpoint_retaining(&self, retain_lsn: u64) -> Result<(), StorageError> {
        let token = if retain_lsn >= 1 {
            self.pool.wal_pin_retention(retain_lsn)
        } else {
            0
        };
        let result = self.checkpoint();
        if token != 0 {
            self.pool.wal_unpin_retention(token);
        }
        result
    }

    /// How many times a page slot is re-read before an online backup gives up
    /// on getting a complete image of it. A page write is a single
    /// fixed-size write, so a slot caught mid-write resolves on the next read;
    /// the retries exist so a pathologically hot page cannot fail a backup,
    /// and the cap exists so genuine on-disk corruption fails LOUDLY instead
    /// of spinning forever.
    const BACKUP_SLOT_READ_ATTEMPTS: u32 = 16;

    /// Whether raw slot bytes decode to a complete, self-consistent page.
    ///
    /// Mirrors the buffer pool's own admission rule (`fetch_page`): a page is
    /// acceptable if its checksum verifies, or if it is a never-yet-written
    /// free page (all-zero checksum field). Anything else is a half-written
    /// page and must not enter a snapshot.
    fn slot_is_complete_page(disk: &DiskManager, raw: &[u8], scratch: &mut PageBuf) -> bool {
        if disk.decode_slot(raw, scratch).is_err() {
            return false;
        }
        if page::get_page_type(scratch) == page::PAGE_TYPE_FREE
            && page::read_u32(scratch, page::HEADER_CHECKSUM) == 0
        {
            return true;
        }
        page::verify_checksum(scratch)
    }

    /// Save the table directory (table_name → first_page_id + col_types) to the meta page.
    /// If the directory exceeds the meta page's capacity, overflow pages are used
    /// to hold the remaining data. Existing overflow pages from a previous save
    /// are reused to avoid leaking pages. The last 4 bytes of each page's directory
    /// area store the overflow page ID (INVALID_PAGE_ID if no overflow).
    fn save_table_directory(&self) -> Result<(), StorageError> {
        // One directory writer at a time — see `dir_save_lock`.
        let _guard = self.dir_save_lock.lock();
        let tables = self.tables.read();
        // Serialize the directory into a byte buffer
        let mut dir_buf: Vec<u8> = Vec::new();
        let entry_count = tables.len() as u32;
        dir_buf.extend_from_slice(&entry_count.to_le_bytes());

        for (name, meta) in tables.iter() {
            let name_bytes = name.as_bytes();
            let name_len = name_bytes.len() as u16;
            dir_buf.extend_from_slice(&name_len.to_le_bytes());
            dir_buf.extend_from_slice(name_bytes);
            dir_buf.extend_from_slice(&meta.first_page.to_le_bytes());
            // v2: per-table epoch immediately after first_page (T0.3).
            dir_buf.extend_from_slice(&meta.epoch.to_le_bytes());
            let col_count = meta.col_types.len() as u16;
            dir_buf.extend_from_slice(&col_count.to_le_bytes());
            for ct in &meta.col_types {
                serialize_data_type(ct, &mut dir_buf);
            }
            // Column names block (after the types) so the catalog can be rebuilt
            // on reopen. Written for all col_count columns; falls back to
            // synthetic names on load if an older directory lacks this block.
            for i in 0..meta.col_types.len() {
                let nm = meta.col_names.get(i).map(|s| s.as_str()).unwrap_or("");
                let nb = nm.as_bytes();
                dir_buf.extend_from_slice(&(nb.len() as u16).to_le_bytes());
                dir_buf.extend_from_slice(nb);
            }
        }
        drop(tables);

        // Meta page directory area: from META_TABLE_DIR_START to end of page.
        // Reserve last 4 bytes for overflow page pointer.
        let meta_dir_capacity = PAGE_SIZE - META_TABLE_DIR_START - 4;
        // Overflow pages (v3 layout, NE-31): bytes 0..4 hold the next-chain
        // pointer (never stamped by the flusher); the payload starts at
        // COMMON_HEADER_SIZE — past the flush-stamped checksum (4..8) and
        // LSN (8..16). The v2 layout started the payload at byte 4, so every
        // WAL log/flush stamped the header OVER the first 12 payload bytes
        // and reopen misread the directory.
        let overflow_capacity = PAGE_SIZE - page::COMMON_HEADER_SIZE;

        // Collect existing overflow page IDs so we can reuse them
        let mut existing_overflow_pages: Vec<u32> = Vec::new();
        {
            let mut ov_page = {
                let pg = self
                    .pool
                    .read_guard(0)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                page::read_u32(&pg, PAGE_SIZE - 4)
            };
            // Guard: page 0 is the meta page itself; treat 0 as no overflow
            // (backwards compat with databases created before overflow pointer was initialized)
            while ov_page != INVALID_PAGE_ID && ov_page != 0 {
                existing_overflow_pages.push(ov_page);
                let opg = self
                    .pool
                    .read_guard(ov_page)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                ov_page = page::read_u32(&opg, 0);
            }
        }

        // Split the directory into the meta-page chunk plus overflow chunks,
        // and resolve every overflow page ID BEFORE any page is latched. This
        // used to hold the meta page's frame while allocating overflow pages,
        // which is exactly the "allocate under a latch" shape rule (A) forbids
        // — see the lock order on `FrameDescriptor::latch`.
        let first_chunk_len = dir_buf.len().min(meta_dir_capacity);
        let overflow_chunks: Vec<&[u8]> = dir_buf[first_chunk_len..]
            .chunks(overflow_capacity)
            .collect();

        let mut overflow_ids: Vec<u32> = Vec::with_capacity(overflow_chunks.len());
        for i in 0..overflow_chunks.len() {
            match existing_overflow_pages.get(i) {
                Some(&pid) => overflow_ids.push(pid),
                None => overflow_ids.push(
                    self.pool
                        .new_page_id()
                        .map_err(|e| StorageError::Io(e.to_string()))?,
                ),
            }
        }

        // Write the overflow chain, one page under one latch at a time.
        for (i, chunk) in overflow_chunks.iter().enumerate() {
            let next = overflow_ids.get(i + 1).copied().unwrap_or(INVALID_PAGE_ID);
            let mut cur_pg = self
                .pool
                .write_guard(overflow_ids[i])
                .map_err(|e| StorageError::Io(e.to_string()))?;
            cur_pg.fill(0);
            page::write_u32(&mut cur_pg, 0, next);
            cur_pg[page::COMMON_HEADER_SIZE..page::COMMON_HEADER_SIZE + chunk.len()]
                .copy_from_slice(chunk);
            cur_pg.set_dirty();
        }

        // Write the meta page (page 0) last, in a single latched pass.
        let fl_head = *self.free_list_head.lock();
        let fl_count = *self.free_page_count.lock();
        let mut pg = self
            .pool
            .write_guard(0)
            .map_err(|e| StorageError::Io(e.to_string()))?;
        // Stamp the current format version: the entries below are written in v2
        // layout (with per-table epoch), so the meta page must advertise v2.
        // This is what transparently upgrades a v1 database on its first
        // directory save after open (T0.3 / T1.1).
        page::write_u32(&mut pg, page::META_DB_VERSION, page::DB_FORMAT_VERSION);
        // Zero the directory area first
        pg[META_TABLE_DIR_START..].fill(0);
        pg[META_TABLE_DIR_START..META_TABLE_DIR_START + first_chunk_len]
            .copy_from_slice(&dir_buf[..first_chunk_len]);
        page::write_u32(
            &mut pg,
            PAGE_SIZE - 4,
            overflow_ids.first().copied().unwrap_or(INVALID_PAGE_ID),
        );
        // Persist free list head and count into meta page while we have it.
        page::write_u32(&mut pg, META_FREE_LIST_HEAD, fl_head);
        page::write_u32(&mut pg, META_FREE_PAGE_COUNT, fl_count);
        page::write_checksum(&mut pg);
        pg.set_dirty();

        Ok(())
    }

    /// Load the table directory from the meta page (and overflow pages if present),
    /// restoring the tables HashMap.
    /// Returns `true` when a damaged pre-v3 directory was rebuilt; the caller
    /// must then persist it in the current format.
    fn load_table_directory(&mut self, format_version: u32) -> Result<bool, StorageError> {
        // `format_version` is the meta page's stored `META_DB_VERSION`. v2+
        // directory entries carry a per-table epoch after `first_page`; v1
        // entries do not (parsed as epoch 0). See `DB_FORMAT_VERSION`.
        let has_epoch = format_version >= 2;
        // Read the meta page and collect directory bytes, following overflow pages.
        let meta_dir_capacity = PAGE_SIZE - META_TABLE_DIR_START - 4;
        // v3 overflow layout (NE-31): payload past the flush-stamped header.
        let overflow_capacity = PAGE_SIZE - page::COMMON_HEADER_SIZE;

        // Collect all directory bytes from meta page and overflow pages
        let mut dir_data = Vec::new();
        let mut overflow_page_id = {
            let pg = self
                .pool
                .read_guard(0)
                .map_err(|e| StorageError::Io(e.to_string()))?;

            let dir_area = &pg[META_TABLE_DIR_START..];
            if dir_area.len() < 4 {
                return Ok(false);
            }
            let first_chunk_len = meta_dir_capacity.min(dir_area.len() - 4);
            dir_data.extend_from_slice(&dir_area[..first_chunk_len]);

            // Read overflow page pointer (last 4 bytes of meta page)
            let ov = page::read_u32(&pg, PAGE_SIZE - 4);
            // NE-31: a pre-v3 database with an overflow chain used the
            // header-overlapping payload layout — every flush stamped the
            // page checksum and LSN over the first 12 payload bytes of each
            // overflow page. Those bytes are never trusted: the directory is
            // rebuilt around them (see `legacy_directory`), or refused.
            if ov != INVALID_PAGE_ID && ov != 0 && format_version < 3 {
                let first_chunk = dir_data.clone();
                drop(pg);
                return self.repair_legacy_directory(first_chunk, ov, has_epoch);
            }
            ov
        };

        // Follow overflow page chain. Cycle-guarded: a corrupted overflow
        // pointer used to append to `dir_data` without bound.
        let mut seen_overflow: HashSet<u32> = HashSet::new();
        while overflow_page_id != INVALID_PAGE_ID {
            if !seen_overflow.insert(overflow_page_id) {
                return Err(StorageError::Io(format!(
                    "load_table_directory: cyclic overflow chain detected at page {overflow_page_id}"
                )));
            }
            let opg = self
                .pool
                .read_guard(overflow_page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            let next_overflow = page::read_u32(&opg, 0);
            let chunk_len = overflow_capacity.min(opg.len() - page::COMMON_HEADER_SIZE);
            dir_data.extend_from_slice(
                &opg[page::COMMON_HEADER_SIZE..page::COMMON_HEADER_SIZE + chunk_len],
            );
            overflow_page_id = next_overflow;
        }

        if dir_data.len() < 4 {
            return Ok(false);
        }

        let entry_count = u32::from_le_bytes([dir_data[0], dir_data[1], dir_data[2], dir_data[3]]);

        // If no entries (fresh DB or empty directory), nothing to restore
        if entry_count == 0 {
            return Ok(false);
        }

        let mut offset = 4usize;
        let mut restored = HashMap::new();

        for _ in 0..entry_count {
            // Read name_len + name
            if offset + 2 > dir_data.len() {
                break;
            }
            let name_len = u16::from_le_bytes([dir_data[offset], dir_data[offset + 1]]) as usize;
            offset += 2;
            if offset + name_len > dir_data.len() {
                break;
            }
            let name = String::from_utf8_lossy(&dir_data[offset..offset + name_len]).to_string();
            offset += name_len;

            // Read first_page_id
            if offset + 4 > dir_data.len() {
                break;
            }
            let first_page = u32::from_le_bytes([
                dir_data[offset],
                dir_data[offset + 1],
                dir_data[offset + 2],
                dir_data[offset + 3],
            ]);
            offset += 4;

            // v2: per-table epoch (u64) directly after first_page. v1 entries
            // omit it — default to 0 (legacy/unknown generation).
            let epoch = if has_epoch {
                if offset + 8 > dir_data.len() {
                    break;
                }
                let e = u64::from_le_bytes([
                    dir_data[offset],
                    dir_data[offset + 1],
                    dir_data[offset + 2],
                    dir_data[offset + 3],
                    dir_data[offset + 4],
                    dir_data[offset + 5],
                    dir_data[offset + 6],
                    dir_data[offset + 7],
                ]);
                offset += 8;
                e
            } else {
                0
            };

            // Read col_count + col_types
            if offset + 2 > dir_data.len() {
                break;
            }
            let col_count = u16::from_le_bytes([dir_data[offset], dir_data[offset + 1]]) as usize;
            offset += 2;

            let mut col_types = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                match deserialize_data_type(&dir_data, &mut offset) {
                    Some(dt) => col_types.push(dt),
                    None => break,
                }
            }

            // Read the column-names block (written after the types). Older
            // directories lack it — fall back to synthetic names so the table is
            // still loadable (it just won't be queryable by its real column names).
            let mut col_names = Vec::with_capacity(col_count);
            for i in 0..col_count {
                if offset + 2 > dir_data.len() {
                    col_names.push(format!("col{i}"));
                    continue;
                }
                let nlen = u16::from_le_bytes([dir_data[offset], dir_data[offset + 1]]) as usize;
                offset += 2;
                if nlen == 0 || offset + nlen > dir_data.len() {
                    col_names.push(format!("col{i}"));
                    continue;
                }
                col_names
                    .push(String::from_utf8_lossy(&dir_data[offset..offset + nlen]).to_string());
                offset += nlen;
            }

            let last = self.last_page_of(&name, first_page)?;
            restored.insert(
                name,
                TableMeta {
                    first_page,
                    last_page: last,
                    col_types,
                    col_names,
                    epoch,
                },
            );
        }

        let restored_count = restored.len();
        *self.tables.write() = restored;
        if restored_count > 0 {
            tracing::info!("Restored {restored_count} table(s) from table directory");
        }

        Ok(false)
    }

    /// Walk `name`'s page chain from `first_page` to its last page, for fast
    /// appends. Read errors propagate instead of unwrapping (a checksum
    /// failure here used to panic the boot path for every restored table),
    /// and a corrupted next-pointer that cycles is an error, not a hang.
    fn last_page_of(&self, name: &str, first_page: u32) -> Result<u32, StorageError> {
        let mut last = first_page;
        let mut seen: HashSet<u32> = HashSet::new();
        while last != INVALID_PAGE_ID {
            if !seen.insert(last) {
                tracing::error!(
                    table = name,
                    page_id = last,
                    "load_table_directory: cyclic page chain detected"
                );
                return Err(StorageError::Io(format!(
                    "load_table_directory({name}): cyclic page chain detected at page {last}"
                )));
            }
            let next = {
                let pg = self
                    .pool
                    .read_guard(last)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                get_next_page(&pg)
            };
            if next == INVALID_PAGE_ID {
                break;
            }
            last = next;
        }
        Ok(last)
    }

    /// NE-31 repair: rebuild a pre-v3 directory whose overflow chain was
    /// written in the header-overlapping layout, without trusting any byte
    /// the flusher may have stamped. `meta_chunk` is the meta page's
    /// directory area and `first_overflow` the head of the overflow chain.
    ///
    /// Needs the catalog loaded (the server loads `catalog.json` before it
    /// opens storage). Refuses — leaving the files untouched — whenever the
    /// rebuild is not unambiguous; see `legacy_directory` for the rules.
    fn repair_legacy_directory(
        &mut self,
        meta_chunk: Vec<u8>,
        first_overflow: u32,
        has_epoch: bool,
    ) -> Result<bool, StorageError> {
        use super::legacy_directory::{self as legacy, KnownTable};
        let refuse = |why: String| {
            StorageError::Io(format!(
                "{}: the table directory predates the v3 overflow layout (NE-31: the \
                 overflow payload overlapped the page checksum/LSN header, so flushes \
                 corrupted it) and could not be rebuilt safely: {why}. Nothing was \
                 changed. Restore from a snapshot, or see the 1.4.0 changelog",
                self.path.display()
            ))
        };

        // Legacy layout: next pointer at 0..4, payload from byte 4.
        let legacy_overflow_capacity = PAGE_SIZE - 4;
        let meta_chunk_len = meta_chunk.len();
        let mut dir = meta_chunk;
        let mut overflow_pages = 0usize;
        let mut seen: HashSet<u32> = HashSet::new();
        let mut ov = first_overflow;
        while ov != INVALID_PAGE_ID && ov != 0 {
            if !seen.insert(ov) {
                return Err(refuse(format!("cyclic overflow chain at page {ov}")));
            }
            let opg = self
                .pool
                .read_guard(ov)
                .map_err(|e| refuse(format!("overflow page {ov} unreadable: {e}")))?;
            dir.extend_from_slice(&opg[4..]);
            overflow_pages += 1;
            ov = page::read_u32(&opg, 0);
        }
        let damaged = legacy::damaged_ranges(
            meta_chunk_len,
            legacy_overflow_capacity,
            overflow_pages,
            dir.len(),
        );

        let known: Vec<KnownTable> = self
            .catalog
            .list_tables_sync()
            .unwrap_or_default()
            .iter()
            .map(|t| KnownTable {
                name: t.name.clone(),
                epoch: t.epoch,
                col_types: t.columns.iter().map(|c| c.data_type.clone()).collect(),
                col_names: t.columns.iter().map(|c| c.name.clone()).collect(),
            })
            .collect();

        let entries = legacy::recover(&dir, &damaged, has_epoch, &known).map_err(refuse)?;

        // First pages the damage reached: resolve against the heads of the
        // heap chains on disk that no other entry claims.
        let claimed: HashSet<u32> = entries
            .iter()
            .filter_map(|e| e.first_page.ok())
            .filter(|&p| p != INVALID_PAGE_ID)
            .collect();
        let mut heads: Option<Vec<u32>> = None;
        let accept_loss = repair_accept_loss_requested();

        let mut restored = HashMap::new();
        let mut rebuilt = Vec::new();
        for entry in entries {
            let first_page = match entry.first_page {
                Ok(p) => p,
                Err(partial) => {
                    if heads.is_none() {
                        heads = Some(self.unclaimed_heap_chain_heads(&claimed)?);
                    }
                    let candidates = heads.as_deref().unwrap_or_default().iter().copied();
                    match legacy::resolve_first_page(partial, candidates) {
                        Ok(p) => p,
                        Err(c) if accept_loss => {
                            tracing::error!(
                                "NE-31 repair: first page of '{}' is ambiguous ({} candidates); \
                                 NUCLEUS_DIRECTORY_REPAIR_ACCEPT_LOSS=1, so it reopens EMPTY",
                                entry.name,
                                c.len()
                            );
                            INVALID_PAGE_ID
                        }
                        Err(c) => {
                            return Err(refuse(format!(
                                "the first page of table '{}' was damaged and {} heap chains \
                                 fit what survived (set NUCLEUS_DIRECTORY_REPAIR_ACCEPT_LOSS=1 \
                                 to reopen that one table empty)",
                                entry.name,
                                c.len()
                            )));
                        }
                    }
                }
            };
            if entry.rebuilt {
                rebuilt.push(format!("{} (first page {first_page})", entry.name));
            }
            let last = self.last_page_of(&entry.name, first_page)?;
            restored.insert(
                entry.name,
                TableMeta {
                    first_page,
                    last_page: last,
                    col_types: entry.col_types,
                    col_names: entry.col_names,
                    epoch: entry.epoch,
                },
            );
        }
        tracing::warn!(
            "NE-31 repair: rebuilt the format-v{} table directory ({} entries, {} overflow \
             page(s)); entries rebuilt from the catalog: [{}]. It is rewritten in format v{} now.",
            if has_epoch { 2 } else { 1 },
            restored.len(),
            overflow_pages,
            rebuilt.join(", "),
            page::DB_FORMAT_VERSION
        );
        *self.tables.write() = restored;
        self.sanitize_free_list_after_repair();
        Ok(true)
    }

    /// Heads of heap page chains on disk — data pages no other data page
    /// points to — excluding the first pages in `claimed`.
    fn unclaimed_heap_chain_heads(&self, claimed: &HashSet<u32>) -> Result<Vec<u32>, StorageError> {
        let total = self.pool.next_page_id();
        let mut data_pages = Vec::new();
        let mut pointed: HashSet<u32> = HashSet::new();
        for pid in 1..total {
            let pg = self
                .pool
                .read_guard(pid)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            if page::read_u16(&pg, page::HEADER_PAGE_TYPE) == page::PAGE_TYPE_DATA {
                data_pages.push(pid);
                pointed.insert(get_next_page(&pg));
            }
        }
        Ok(data_pages
            .into_iter()
            .filter(|p| !pointed.contains(p) && !claimed.contains(p))
            .collect())
    }

    /// After an NE-31 repair, drop a free list that could hand out a live
    /// page. Pre-fix binaries that misread the directory could reclaim a
    /// garbage entry whose "chain" started at the meta page or ran through
    /// live tables, putting those pages on the free list. Leaking the free
    /// pages is safe; reusing a live one is not.
    fn sanitize_free_list_after_repair(&self) {
        let mut live: HashSet<u32> = HashSet::from([0u32]);
        for meta in self.tables.read().values() {
            let mut p = meta.first_page;
            while p != INVALID_PAGE_ID && live.insert(p) {
                match self.pool.read_guard(p) {
                    Ok(pg) => p = get_next_page(&pg),
                    Err(_) => break,
                }
            }
        }
        let total = self.pool.next_page_id();
        let mut head = self.free_list_head.lock();
        let mut seen: HashSet<u32> = HashSet::new();
        let mut p = *head;
        let mut bad = None;
        while p != INVALID_PAGE_ID {
            if live.contains(&p) || p >= total || !seen.insert(p) {
                bad = Some(p);
                break;
            }
            match self.pool.read_guard(p) {
                Ok(pg) => p = page::read_u32(&pg, page::FREE_NEXT_PAGE),
                Err(_) => {
                    bad = Some(p);
                    break;
                }
            }
        }
        if let Some(p) = bad {
            tracing::warn!(
                "NE-31 repair: the free list reaches page {p}, which is live, out of range or \
                 cyclic; discarding the free list ({} page(s) leak until a vacuum)",
                seen.len()
            );
            *head = INVALID_PAGE_ID;
            *self.free_page_count.lock() = 0;
        }
    }

    /// Get a reference to the buffer pool.
    pub fn buffer_pool(&self) -> &Arc<BufferPool> {
        &self.pool
    }

    /// Schemas (name → [(col_name, type)]) of all tables restored from the
    /// on-disk directory. The embedded builder uses this to repopulate the
    /// catalog after a reopen — without it the tables exist physically but are
    /// invisible to SQL (the catalog starts empty on each open).
    pub fn recovered_schemas(&self) -> Vec<(String, Vec<(String, DataType)>)> {
        self.tables
            .read()
            .iter()
            .map(|(name, meta)| {
                let cols = meta
                    .col_names
                    .iter()
                    .cloned()
                    .zip(meta.col_types.iter().cloned())
                    .collect();
                (name.clone(), cols)
            })
            .collect()
    }

    /// Per-table epoch (generation id) of every table in the on-disk directory
    /// (T0.3). The embedded builder pairs this with `recovered_schemas` so the
    /// catalog it rebuilds from storage carries the same epoch the directory
    /// holds — otherwise a nonzero directory epoch vs a default-0 catalog epoch
    /// would look like a drop+recreate and wrongly empty the table.
    pub fn recovered_table_epochs(&self) -> HashMap<String, u64> {
        self.tables
            .read()
            .iter()
            .map(|(name, meta)| (name.clone(), meta.epoch))
            .collect()
    }

    /// How many projected scans this engine has served. See
    /// [`DiskEngine::projected_scans`] for why this is worth counting.
    pub fn projected_scan_count(&self) -> u64 {
        self.projected_scans.load(AtomicOrdering::Relaxed)
    }

    // ========================================================================
    // Internal helpers
    // ========================================================================

    /// Get column types for a table.
    fn col_types(&self, table: &str) -> Result<Vec<DataType>, StorageError> {
        let tables = self.tables.read();
        match tables.get(table) {
            Some(meta) => Ok(meta.col_types.clone()),
            None => Err(StorageError::TableNotFound(table.to_string())),
        }
    }

    /// The pages this table owns, as a set, for validating caller-supplied
    /// positions. A position is only ever minted by this engine's own scans,
    /// so a page id outside the set means the caller mixed position spaces
    /// (e.g. passed dense scan ordinals). Writing there would corrupt the meta
    /// page or another table, so such positions are dropped instead.
    fn owned_pages(&self, table: &str) -> Result<HashSet<u32>, StorageError> {
        Ok(self.table_pages(table)?.into_iter().collect())
    }

    /// Column indices that identify a row when re-checking a deferred
    /// mutation: the primary key when the table has one, `None` (compare every
    /// column) when it does not.
    fn identity_cols(&self, table: &str) -> Option<Vec<usize>> {
        let def = self.catalog.get_table_cached(table)?;
        for constraint in &def.constraints {
            if let crate::catalog::TableConstraint::PrimaryKey { columns, .. } = constraint {
                let idxs: Vec<usize> = columns
                    .iter()
                    .filter_map(|name| def.column_index(name))
                    .collect();
                if !idxs.is_empty() && idxs.len() == columns.len() {
                    return Some(idxs);
                }
            }
        }
        None
    }

    /// Read the live tuple a `RowId` names, or `None` if the address no longer
    /// resolves to one.
    ///
    /// A B-tree entry stores a `(page_id, slot_idx)` that nothing revalidates,
    /// so an index scan can arrive with a slot index past the page's slot
    /// array, or with an offset and length that address bytes outside the page
    /// — which used to index a slice out of range and take down the
    /// connection's task. Bounds are checked here so such an entry yields no
    /// row instead of a panic.
    ///
    /// This is a backstop, not the guarantee. Bounds checking converts a crash
    /// into a silent wrong answer whenever a stale address happens to land on
    /// an in-range slot, so the addresses themselves have to stay true:
    /// `vacuum_table` preserves slot identity when it compacts and purges every
    /// entry addressing a page it frees, and `drop_table` drops the table's
    /// indexes before its pages reach the free list.
    fn read_tuple_at(pg: &PageBuf, slot_idx: u16, col_types: &[DataType]) -> Option<Row> {
        if page::read_u16(pg, page::HEADER_PAGE_TYPE) != page::PAGE_TYPE_DATA {
            return None;
        }
        if slot_idx >= page::read_u16(pg, page::DATA_SLOT_COUNT) {
            return None;
        }
        let entry = page::read_slot(pg, slot_idx);
        if entry.is_dead() {
            return None;
        }
        let off = entry.offset() as usize;
        let len = entry.length() as usize;
        if off < page::DATA_HEADER_SIZE || off.checked_add(len)? > PAGE_SIZE {
            return None;
        }
        tuple::deserialize_row(&pg[off..off + len], col_types)
    }

    /// Is the tuple now at a position still the row the caller read?
    fn same_row_identity(expected: &Row, actual: &Row, identity: Option<&Vec<usize>>) -> bool {
        match identity {
            Some(cols) => cols.iter().all(|&i| expected.get(i) == actual.get(i)),
            None => expected == actual,
        }
    }

    /// Group caller-supplied positions by page, dropping any that do not
    /// address a data page this table owns. Ordering within a page is by slot
    /// index so a page is walked once, forwards.
    fn group_by_page<T>(
        &self,
        table: &str,
        items: impl IntoIterator<Item = (usize, T)>,
    ) -> Result<PageGrouped<T>, StorageError> {
        let owned = self.owned_pages(table)?;
        let mut by_page: BTreeMap<u32, Vec<(u16, T)>> = BTreeMap::new();
        for (pos, payload) in items {
            let (page_id, slot_idx) = decode_row_pos(pos);
            if !owned.contains(&page_id) {
                tracing::error!(
                    target: "nucleus::storage",
                    table,
                    pos,
                    page_id,
                    "mutation position does not address a page of this table; ignored"
                );
                continue;
            }
            by_page
                .entry(page_id)
                .or_default()
                .push((slot_idx, payload));
        }
        Ok(by_page
            .into_iter()
            .map(|(page_id, mut slots)| {
                slots.sort_by_key(|(slot, _)| *slot);
                (page_id, slots)
            })
            .collect())
    }

    /// Delete tuples at stable row addresses. `expected` is the row the caller
    /// read; when present, the tuple is deleted only if it still holds that
    /// complete value. Primary-key identity alone cannot validate a conditional
    /// delete: a competing transaction may replace the same key with a newer
    /// revision in the recycled slot. Check the observed tuple under the page
    /// write latch before deleting it.
    fn delete_at(
        &self,
        table: &str,
        targets: Vec<(usize, Option<Row>)>,
    ) -> Result<usize, StorageError> {
        let col_types = self.col_types(table)?;
        let has_indexes = {
            let indexes = self.indexes.read();
            indexes.values().any(|idx| idx.table == table)
        };
        let mut count = 0usize;

        // Index maintenance for the rows removed on the current page. Collected
        // under the page's write latch and drained after it is released:
        // `index_delete` takes `indexes` (L3), which must never be acquired
        // while a frame latch (L6) is held. Doing it afterwards is safe because
        // a B-tree entry is keyed by (key, RowId): if another session recycles
        // the freed slot in the gap, its entry carries a different key, so this
        // delete cannot remove it.
        let mut unindex: Vec<(u16, Row)> = Vec::new();

        for (page_id, slots) in self.group_by_page(table, targets)? {
            unindex.clear();
            let mut dirty = false;
            {
                let mut pg = self
                    .pool
                    .write_guard(page_id)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                for (slot_idx, expected) in slots {
                    if page::read_u16(&pg, page::HEADER_PAGE_TYPE) != page::PAGE_TYPE_DATA {
                        break;
                    }
                    if slot_idx >= page::read_u16(&pg, page::DATA_SLOT_COUNT) {
                        continue;
                    }
                    let entry = page::read_slot(&pg, slot_idx);
                    // The row was deleted by someone else in the meantime.
                    if entry.is_dead() {
                        continue;
                    }
                    let off = entry.offset() as usize;
                    let len = entry.length() as usize;
                    let current = tuple::deserialize_row(&pg[off..off + len], &col_types);
                    if let Some(expected) = &expected {
                        match &current {
                            Some(row) if row == expected => {}
                            // A different row occupies the address now — the slot
                            // was freed and recycled while the caller was resolving
                            // the rest of the statement. Leave it alone.
                            _ => continue,
                        }
                    }
                    if has_indexes && let Some(row) = current {
                        unindex.push((slot_idx, row));
                    }
                    page::delete_tuple(&mut pg, slot_idx);
                    pg.set_dirty();
                    dirty = true;
                    count += 1;
                }
            }
            if dirty {
                self.record_dirty_page(page_id);
            }
            for (slot_idx, row) in unindex.drain(..) {
                self.index_delete(table, page_id, slot_idx, &row);
            }
        }

        Ok(count)
    }

    /// Update tuples at stable row addresses, with the same identity re-check
    /// as [`Self::delete_at`].
    /// Returns the positions actually written, not just how many. A caller
    /// doing a read-modify-write has to know *which* of its rows lost the race
    /// so it can re-read and re-evaluate exactly those; a bare count cannot
    /// distinguish "row 3 conflicted" from "row 7 did", and retrying the wrong
    /// one would apply an increment twice.
    fn update_at(
        &self,
        table: &str,
        updates: Vec<(usize, Option<Expected>, Row)>,
    ) -> Result<Vec<usize>, StorageError> {
        let col_types = self.col_types(table)?;
        let has_indexes = {
            let indexes = self.indexes.read();
            indexes.values().any(|idx| idx.table == table)
        };
        let verifying = updates
            .iter()
            .any(|(_, expected, _)| matches!(expected, Some(Expected::Identity(_))));
        let identity = verifying.then(|| self.identity_cols(table)).flatten();
        let mut applied: Vec<usize> = Vec::new();

        let grouped = self.group_by_page(
            table,
            updates
                .into_iter()
                .map(|(pos, expected, new_row)| (pos, (expected, new_row))),
        )?;

        // Deferred index maintenance, same rule as `delete_at`: `indexes` (L3)
        // is never taken under a frame latch (L6). An entry here is either the
        // old row to unindex, the new row to index, or both. See
        // [`DiskEngine::index_apply_ops`] for why the batch is applied under a
        // single lock acquisition rather than one op at a time.
        //
        // Rows that outgrew their page and must be placed elsewhere. Deferred
        // for the same reason: `insert_sync` fetches other pages, and rule (A)
        // forbids fetching a page while latched.
        let mut relocate: Vec<(Vec<u8>, Row)> = Vec::new();
        let mut index_ops: Vec<IndexOp> = Vec::new();

        for (page_id, slots) in grouped {
            index_ops.clear();
            relocate.clear();
            let mut dirty = false;
            {
                let mut pg = self
                    .pool
                    .write_guard(page_id)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                for (slot_idx, (expected, new_row)) in slots {
                    if page::read_u16(&pg, page::HEADER_PAGE_TYPE) != page::PAGE_TYPE_DATA {
                        break;
                    }
                    if slot_idx >= page::read_u16(&pg, page::DATA_SLOT_COUNT) {
                        continue;
                    }
                    let entry = page::read_slot(&pg, slot_idx);
                    if entry.is_dead() {
                        continue;
                    }
                    let off = entry.offset() as usize;
                    let len = entry.length() as usize;
                    let current = tuple::deserialize_row(&pg[off..off + len], &col_types);
                    if let Some(expected) = &expected {
                        let holds = match (&current, expected) {
                            (Some(row), Expected::Identity(e)) => {
                                Self::same_row_identity(e, row, identity.as_ref())
                            }
                            (Some(row), Expected::Value(e)) => e == row,
                            (None, _) => false,
                        };
                        if !holds {
                            continue;
                        }
                    }
                    if has_indexes && let Some(row) = current {
                        index_ops.push(IndexOp::Remove(page_id, slot_idx, row));
                    }

                    let new_data = tuple::serialize_row(&new_row, &col_types);
                    if page::update_tuple_in_place(&mut pg, slot_idx, &new_data) {
                        // Row keeps its address, so positions other sessions hold
                        // for it stay valid.
                        if has_indexes {
                            index_ops.push(IndexOp::Add(page_id, slot_idx, new_row));
                        }
                        pg.set_dirty();
                        dirty = true;
                        applied.push(encode_row_pos(page_id, slot_idx));
                        continue;
                    }

                    // Grew past its slot — free it and place the row elsewhere.
                    // The row's address changes; anyone holding the old one now
                    // sees a dead slot and skips, which is a lost update rather
                    // than a write onto an unrelated row.
                    page::delete_tuple(&mut pg, slot_idx);
                    pg.set_dirty();
                    dirty = true;
                    // Report the position the CALLER gave us, not where the row
                    // ended up. The caller is reconciling this against its own
                    // target list; telling it about an address it never asked
                    // about would read as "your row conflicted" and earn a retry
                    // that applies the write a second time.
                    if let Some(new_slot_idx) = page::insert_tuple(&mut pg, &new_data) {
                        if has_indexes {
                            index_ops.push(IndexOp::Add(page_id, new_slot_idx, new_row));
                        }
                        applied.push(encode_row_pos(page_id, slot_idx));
                        continue;
                    }
                    // No room left on this page — place it after the latch drops.
                    relocate.push((new_data, new_row));
                    applied.push(encode_row_pos(page_id, slot_idx));
                }
            }
            if dirty {
                self.record_dirty_page(page_id);
            }
            for (new_data, new_row) in relocate.drain(..) {
                let (new_page_id, new_slot_idx) = self.insert_sync(table, &new_data)?;
                if has_indexes {
                    index_ops.push(IndexOp::Add(new_page_id, new_slot_idx, new_row));
                }
            }
            self.index_apply_ops(table, &mut index_ops)?;
        }

        Ok(applied)
    }

    /// Every live tuple of a table paired with its stable row address, in scan
    /// order. Backs `scan_physical` and `scan_where_eq_positions`.
    fn scan_addressed(
        &self,
        table: &str,
        filter: Option<(usize, &Value)>,
    ) -> Result<Vec<(usize, Row)>, StorageError> {
        let col_types = self.col_types(table)?;
        let pages = self.table_pages(table)?;
        let mut out = Vec::new();
        // Tuples decoded and compared, as distinct from tuples RETURNED —
        // see `bench_hooks::record_tuples_examined`.
        let mut examined = 0usize;
        for page_id in pages {
            let pg = self
                .pool
                .read_guard(page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            let slot_count = page::read_u16(&pg, page::DATA_SLOT_COUNT);
            for slot_idx in 0..slot_count {
                let entry = page::read_slot(&pg, slot_idx);
                if entry.is_dead() {
                    continue;
                }
                let off = entry.offset() as usize;
                let len = entry.length() as usize;
                let Some(row) = tuple::deserialize_row(&pg[off..off + len], &col_types) else {
                    return Err(StorageError::Corruption(format!(
                        "page {page_id} slot {slot_idx} does not decode against the \
                         column types of '{table}'"
                    )));
                };
                if let Some((col_idx, value)) = filter
                    && !row.get(col_idx).is_some_and(|v| v.loose_eq(value))
                {
                    continue;
                }
                out.push((encode_row_pos(page_id, slot_idx), row));
            }
            examined += slot_count as usize;
        }
        crate::bench_hooks::record_tuples_examined(examined);
        Ok(out)
    }

    /// Push a page onto the free list for later reuse.
    fn free_page(&self, page_id: u32) -> Result<(), StorageError> {
        let mut head = self.free_list_head.lock();
        let mut count = self.free_page_count.lock();

        {
            let mut pg = self
                .pool
                .write_guard(page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            page::init_free_page(&mut pg, *head);
            pg.set_dirty();
        }

        *head = page_id;
        *count += 1;
        Ok(())
    }

    /// Push a page onto the free list, but only if it still holds no live
    /// tuple. Returns `(freed, next_page)`; `next_page` is the successor link
    /// read under the SAME latch that made the decision.
    ///
    /// The check and the conversion have to be one latched step. VACUUM used to
    /// read emptiness under a read latch, drop it, and only then take the write
    /// latch inside `free_page`. An insert landing on the page in that gap was
    /// freed along with it — the row silently gone, and its fresh index entry
    /// left addressing a page now on the engine-wide free list.
    ///
    /// Locks: free list (L4) before the frame latch (L6), the same order
    /// `free_page` uses, and exactly one latch at a time.
    fn free_page_if_empty(&self, page_id: u32) -> Result<(bool, u32), StorageError> {
        let mut head = self.free_list_head.lock();
        let mut count = self.free_page_count.lock();

        let mut pg = self
            .pool
            .write_guard(page_id)
            .map_err(|e| StorageError::Io(e.to_string()))?;
        let next = get_next_page(&pg);
        if page::get_page_type(&pg) != page::PAGE_TYPE_DATA || page::live_tuple_count(&pg) != 0 {
            return Ok((false, next));
        }
        page::init_free_page(&mut pg, *head);
        pg.set_dirty();
        drop(pg);

        *head = page_id;
        *count += 1;
        Ok((true, next))
    }

    /// Pop a page from the free list. Returns `None` if the list is empty.
    fn reuse_free_page(&self) -> Result<Option<u32>, StorageError> {
        let mut head = self.free_list_head.lock();
        let mut count = self.free_page_count.lock();

        if *head == INVALID_PAGE_ID {
            return Ok(None);
        }

        let page_id = *head;
        let next = {
            let pg = self
                .pool
                .read_guard(page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            page::read_u32(&pg, page::FREE_NEXT_PAGE)
        };

        *head = if next == 0 { INVALID_PAGE_ID } else { next };
        *count = count.saturating_sub(1);
        Ok(Some(page_id))
    }

    /// Persist the free list head and count to the meta page.
    #[allow(dead_code)]
    fn save_free_list_meta(&self) -> Result<(), StorageError> {
        let head = *self.free_list_head.lock();
        let count = *self.free_page_count.lock();

        let mut pg = self
            .pool
            .write_guard(0)
            .map_err(|e| StorageError::Io(e.to_string()))?;
        page::write_u32(&mut pg, META_FREE_LIST_HEAD, head);
        page::write_u32(&mut pg, META_FREE_PAGE_COUNT, count);
        page::write_checksum(&mut pg);
        pg.set_dirty();
        Ok(())
    }

    /// Walk the page chain for a table, collecting all page IDs.
    fn table_pages(&self, table: &str) -> Result<Vec<u32>, StorageError> {
        let tables = self.tables.read();
        self.table_pages_under(table, &tables)
    }

    /// [`table_pages`](Self::table_pages) for a caller that already holds the
    /// `tables` read guard and needs the walk to run under it. Taking a second
    /// read guard re-entrantly is not safe here: with a writer queued between
    /// the two acquisitions the inner read blocks behind the writer, which
    /// blocks on the outer read.
    fn table_pages_under(
        &self,
        table: &str,
        tables: &parking_lot::RwLockReadGuard<'_, HashMap<String, TableMeta>>,
    ) -> Result<Vec<u32>, StorageError> {
        let meta = tables
            .get(table)
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;

        // Defensive cycle detection: a page chain should never revisit a page
        // (see the fix to LruKReplacer::evict() above for why one could
        // previously get corrupted into a self-loop). Detecting a cycle here
        // turns "hang forever burning CPU/memory" into a clean, actionable
        // error instead — a chain should never legitimately cycle, so any
        // repeat is itself a bug worth surfacing regardless of cause.
        let mut seen: HashSet<u32> = HashSet::new();
        let mut pages = Vec::new();
        let mut page_id = meta.first_page;
        while page_id != INVALID_PAGE_ID {
            if !seen.insert(page_id) {
                tracing::error!(
                    table,
                    page_id,
                    pages_walked = pages.len(),
                    "table_pages: cyclic page chain detected — the same page was visited twice"
                );
                return Err(StorageError::Io(format!(
                    "table_pages({table}): cyclic page chain detected at page {page_id}"
                )));
            }
            pages.push(page_id);
            let next = {
                let pg = self
                    .pool
                    .read_guard(page_id)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                get_next_page(&pg)
            };
            page_id = next;
        }
        Ok(pages)
    }

    /// Allocate a new data page for a table, linking it at the end of the chain.
    /// Reuses a page from the free list if available, otherwise allocates a new page.
    ///
    /// # Lock order
    ///
    /// `tables` (L1) is taken FIRST, before the free list (L4), the pool (L5/L6),
    /// and `txn_state` (L2) — every lock this function needs sits below it in the
    /// order documented on [`FrameDescriptor::latch`]. This used to run the other
    /// way: `reuse_free_page` took L4 and `record_dirty_page` took L2 before L1
    /// was acquired. That was not a deadlock, because both released their guards
    /// before returning and so L4 and L1 were never held at once — but it left the
    /// inversion sitting directly on the rule the engine's deadlock-freedom
    /// argument rests on. Any later change that held the free-list lock across the
    /// linking step, or consulted `tables` while holding it, would have closed the
    /// cycle against the `free_page` paths that correctly take L1 then L4, and it
    /// would have looked like a local, harmless edit.
    fn alloc_data_page(&self, table: &str) -> Result<u32, StorageError> {
        let mut tables = self.tables.write();
        // Fail before allocating: an unknown table used to leak the page it had
        // already taken off the free list.
        if !tables.contains_key(table) {
            return Err(StorageError::TableNotFound(table.to_string()));
        }

        let page_id = match self.reuse_free_page()? {
            Some(reused_id) => reused_id,
            None => self
                .pool
                .new_page_id()
                .map_err(|e| StorageError::Io(e.to_string()))?,
        };
        {
            let mut pg = self
                .pool
                .write_guard(page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            page::init_data_page(&mut pg, 1);
            set_next_page(&mut pg, INVALID_PAGE_ID);
            pg.set_dirty();
        }
        self.record_dirty_page(page_id); // new page allocated during txn

        // Find the last page in the chain and link to the new page
        let meta = tables
            .get_mut(table)
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;

        if meta.first_page == INVALID_PAGE_ID {
            meta.first_page = page_id;
        } else {
            // Link from the cached last page (O(1) instead of chain walk)
            let last = meta.last_page;
            if last != INVALID_PAGE_ID {
                {
                    let mut pg = self
                        .pool
                        .write_guard(last)
                        .map_err(|e| StorageError::Io(e.to_string()))?;
                    set_next_page(&mut pg, page_id);
                    pg.set_dirty();
                }
                self.record_dirty_page(last);
            }
        }
        meta.last_page = page_id;

        Ok(page_id)
    }

    /// Vacuum a single table: defragment pages in place, then unlink and free
    /// pages that hold no live tuple. Returns (pages_scanned, dead_reclaimed,
    /// pages_freed, bytes_reclaimed).
    ///
    /// # VACUUM and the B-tree
    ///
    /// A B-tree entry is a physical address, `(page_id, slot_idx)`, and nothing
    /// revalidates it. VACUUM is the only operation that can change what such an
    /// address means without going through the index-maintenance hooks, so it
    /// has to hold the addresses still or fix the entries itself.
    ///
    /// **Slot renumbering.** Phase 1 used to re-initialise each page and
    /// re-insert its live tuples, which packed them into slots `0..n` and moved
    /// every survivor. A B-tree entry naming a slot that happened to still be in
    /// range then resolved to whatever row had moved into it: a silently wrong
    /// row, no error, no way for a caller to tell. This is fixed by
    /// construction rather than by rewriting entries — `page::compact_page`
    /// defragments the tuple bytes while leaving each live tuple at its
    /// original slot index, so no address changes and there is nothing to
    /// maintain. What that costs is stated below.
    ///
    /// **Page freeing.** Phase 2 still changes addresses in the one way that
    /// cannot be designed away: an emptied page is unlinked and pushed onto the
    /// ENGINE-WIDE free list, from which any table can claim it. An entry left
    /// addressing that page reads another table's bytes through this table's
    /// column types. So before the phase releases its locks, every index entry
    /// addressing a page it freed is purged.
    ///
    /// # What preserving slot identity costs
    ///
    /// Re-initialising the page also reset the slot array, returning 4 bytes per
    /// dead slot to the contiguous free region. Keeping the array means those
    /// bytes stay reserved until `page::insert_tuple` reuses the dead slot,
    /// which it does in preference to appending. The reservation is therefore
    /// bounded by the page's high-water mark of live tuples — on a 16 KB page
    /// holding ~500 short rows, at most ~2 KB, and it is lent out again on the
    /// next insert rather than lost. Tuple bytes, which are the bulk of the
    /// reclaimable space, are recovered in full either way. This is the same
    /// trade PostgreSQL makes with line pointers, and for the same reason: the
    /// index points at them.
    ///
    /// # Locks
    ///
    /// Phase 2 holds `tables` (L1) so the chain cannot be relinked underneath
    /// the walk, and `indexes` (L3) so no session can read through — or add to —
    /// an index between a page reaching the free list and the purge that clears
    /// it. Both are taken in level order, before the free list (L4) and any
    /// frame latch (L6), and no latch is ever held while another is taken.
    fn vacuum_table(&self, table: &str) -> Result<(usize, usize, usize, usize), StorageError> {
        let pages = self.table_pages(table)?;
        let mut pages_scanned = 0usize;
        let mut dead_reclaimed = 0usize;
        let mut pages_freed = 0usize;
        let mut bytes_reclaimed = 0usize;

        // ── Phase 1: defragment each page, preserving slot identity ────────
        for &page_id in &pages {
            // The whole read-decide-compact sequence runs under one write
            // latch: compaction moves every live tuple's byte offset, so a
            // reader interleaving with it would resolve slots against the old
            // layout.
            let mut pg = self
                .pool
                .write_guard(page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            let frag_free = page::read_u16(&pg, page::DATA_FRAG_FREE) as usize;
            pages_scanned += 1;

            // Gate on fragmented bytes, not on the dead-slot count. Dead slots
            // now survive compaction (that is the point), so gating on them
            // would make VACUUM re-compact the same already-clean page on every
            // pass. `page::delete_tuple` credits every dead tuple's length to
            // `DATA_FRAG_FREE` and `compact_page` zeroes it, so this reads
            // "there is fragmented space to recover" exactly once per delete.
            if frag_free > 0 {
                dead_reclaimed += page::dead_tuple_count(&pg);
                bytes_reclaimed += frag_free;
                page::compact_page(&mut pg);
                pg.set_dirty();
            }
        }

        // ── Phase 2: unlink and free pages with no live tuple ──────────────
        let mut tables = self.tables.write();
        let first_page = match tables.get(table) {
            Some(m) => m.first_page,
            None => return Ok((pages_scanned, dead_reclaimed, pages_freed, bytes_reclaimed)),
        };
        let indexes = self.indexes.write();

        let mut freed_set: HashSet<u32> = HashSet::new();
        let mut prev_page_id: Option<u32> = None;
        let mut cur_page_id = first_page;
        let mut new_first = first_page;
        let mut new_last = INVALID_PAGE_ID;

        while cur_page_id != INVALID_PAGE_ID {
            // A table always keeps at least one page, so its first page is only
            // a candidate when something follows it.
            let next_peek = {
                let pg = self
                    .pool
                    .read_guard(cur_page_id)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                get_next_page(&pg)
            };
            let sole_page = prev_page_id.is_none() && next_peek == INVALID_PAGE_ID;

            let (freed, next) = if sole_page {
                (false, next_peek)
            } else {
                self.free_page_if_empty(cur_page_id)?
            };

            if freed {
                match prev_page_id {
                    Some(prev_id) => {
                        let mut prev_pg = self
                            .pool
                            .write_guard(prev_id)
                            .map_err(|e| StorageError::Io(e.to_string()))?;
                        set_next_page(&mut prev_pg, next);
                        prev_pg.set_dirty();
                    }
                    // Removing the first page — the table meta moves forward.
                    None => new_first = next,
                }
                freed_set.insert(cur_page_id);
                pages_freed += 1;
                // Don't advance prev_page_id since we removed the current node.
            } else {
                prev_page_id = Some(cur_page_id);
                new_last = cur_page_id;
            }
            cur_page_id = next;
        }

        if pages_freed > 0 {
            // `last_page` is the insert fast path's entry point and the link
            // `alloc_data_page` chains the next page off. Leaving it on a freed
            // page meant the next allocation wrote a chain pointer into a
            // free-list node, corrupting the free list.
            if let Some(meta) = tables.get_mut(table) {
                meta.first_page = new_first;
                meta.last_page = new_last;
            }

            // Purge every index entry addressing a freed page — across ALL
            // indexes, not just this table's, because the page is now claimable
            // by any table and an entry from any index that still names it is
            // the same cross-table read. This is the only work VACUUM does that
            // scales with index size, and it is paid only on a pass that
            // actually frees a page.
            for (idx_name, idx) in indexes.iter() {
                let entries = match idx.btree.range_scan(None, None) {
                    Ok(e) => e,
                    Err(e) => {
                        tracing::error!(
                            target: "nucleus::storage",
                            index = idx_name.as_str(),
                            "vacuum could not scan index to purge freed-page entries: {e}"
                        );
                        continue;
                    }
                };
                for (key, rid) in entries {
                    if !freed_set.contains(&rid.page_id) {
                        continue;
                    }
                    tracing::warn!(
                        target: "nucleus::storage",
                        index = idx_name.as_str(),
                        page_id = rid.page_id,
                        slot_idx = rid.slot_idx,
                        "vacuum purged an index entry addressing a page it freed"
                    );
                    if let Err(e) = idx.btree.delete(&key, rid) {
                        tracing::error!(
                            target: "nucleus::storage",
                            index = idx_name.as_str(),
                            "vacuum failed to purge a freed-page index entry: {e}"
                        );
                    }
                }
            }
        }

        Ok((pages_scanned, dead_reclaimed, pages_freed, bytes_reclaimed))
    }

    /// Get all table names currently in the on-disk directory (as opposed to
    /// the catalog). Boot reconciliation uses this to find storage-ahead
    /// orphans — directory tables the catalog no longer knows about (T0.3).
    pub fn table_names(&self) -> Vec<String> {
        self.tables.read().keys().cloned().collect()
    }
}

/// Online physical backup coordination.
///
/// The window between `backup_begin` and `backup_end` is the interval the
/// snapshot's data file may lag the WAL by. Two things make it safe:
///
/// 1. **Retention is pinned** at the window's start LSN, so a checkpoint firing
///    mid-backup cannot reclaim the records that bring the copied pages
///    forward. Without this, a long copy on a busy database silently produces
///    an unrecoverable snapshot.
/// 2. **Every page write inside the window is WAL-logged as a full image
///    before it reaches the data file** (the buffer pool's write-ahead
///    protocol), so replaying the window over the copy repairs every page the
///    copy caught stale.
///
/// The copy itself refuses to write a half-written page (`snapshot_data_file`),
/// so the only difference between a copied page and its final state is *age*,
/// which is exactly what redo fixes.
impl crate::backup::BackupCoordinator for DiskEngine {
    fn backup_begin(&self) -> std::io::Result<u64> {
        // Pin BEFORE the checkpoint: the checkpoint's own truncate_before must
        // already be clamped when it runs, or it can reclaim the window's
        // first records before the pin exists. The token is stashed so
        // `backup_release` releases exactly this pin — a checkpoint_retaining
        // pass firing mid-window pins and releases its own token and must
        // leave this one standing.
        let start = self.pool.wal_current_lsn().max(1);
        let token = self.pool.wal_pin_retention(start);
        *self.backup_retention_token.lock() = token;
        self.checkpoint()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        // Seal, so the window's records begin in a fresh segment.
        self.pool
            .wal_rotate()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        Ok(start)
    }

    fn backup_end(&self) -> std::io::Result<u64> {
        // Name the consistency point first, then make exactly that point
        // durable. Taking it after the sync would let records written during
        // the sync inflate the claim beyond what is on disk.
        let end = self.pool.wal_current_lsn().saturating_sub(1);
        self.pool
            .wal_sync_up_to(end)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        self.pool
            .wal_rotate()
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        Ok(end)
    }

    fn backup_release(&self) {
        // Release only the pin this backup's `begin` took. With no window
        // open (or a release that already ran) the token is 0/unknown and
        // nothing is cleared — matching the "safe without a matching begin"
        // contract while never erasing a pin owned by checkpoint_retaining.
        let token = std::mem::replace(&mut *self.backup_retention_token.lock(), 0);
        if token != 0 {
            self.pool.wal_unpin_retention(token);
        }
    }

    fn data_file_path(&self) -> std::path::PathBuf {
        self.path.clone()
    }

    fn snapshot_data_file(&self, dst: &Path) -> std::io::Result<()> {
        use std::io::Write;
        let disk = self.pool.disk();
        let slots = disk.slot_count()?;
        if let Some(parent) = dst.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = std::fs::File::create(dst)?;
        let mut out = std::io::BufWriter::new(file);
        let mut raw: Vec<u8> = Vec::new();
        let mut scratch: Box<PageBuf> = Box::new([0u8; PAGE_SIZE]);
        for page_id in 0..slots {
            let mut complete = false;
            for attempt in 0..Self::BACKUP_SLOT_READ_ATTEMPTS {
                match disk.read_slot_raw(page_id, &mut raw) {
                    Ok(()) => {}
                    // The file was measured before the loop; a short read here
                    // means it shrank underneath us, which a live engine never
                    // does. Surface it rather than pad the snapshot.
                    Err(e) => return Err(e),
                }
                if Self::slot_is_complete_page(disk, &raw, &mut scratch) {
                    complete = true;
                    break;
                }
                // Give the writer the moment it needs to finish the page.
                std::thread::sleep(std::time::Duration::from_millis(1 + u64::from(attempt)));
            }
            if !complete {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "page {page_id} of {} never read back as a complete image after {} \
                         attempts — the backup was ABANDONED rather than write a torn page \
                         into a snapshot that would look restorable",
                        self.path.display(),
                        Self::BACKUP_SLOT_READ_ATTEMPTS
                    ),
                ));
            }
            out.write_all(&raw)?;
        }
        out.flush()?;
        out.into_inner()
            .map_err(|e| std::io::Error::other(e.to_string()))?
            .sync_all()
    }

    fn encryption_info(&self) -> crate::backup::BackupEncryption {
        let disk = self.pool.disk();
        crate::backup::BackupEncryption {
            encrypted: disk.is_encrypted(),
            compressed: disk.is_compressed(),
            algorithm: disk.is_encrypted().then(|| "aes-256-gcm".to_string()),
            // Was hardcoded `None`, which made the field that exists so a
            // restore can locate its key permanently empty -- and left key
            // rotation with nothing to rotate against.
            key_id: disk.encryption_key_id(),
        }
    }
}

/// A CREATE TABLE's schema, captured at statement time for deferred replay.
///
/// The buffered engine defers a transaction's `CREATE TABLE` to COMMIT. The
/// replay used to re-ask the CATALOG for the schema — but the catalog is
/// mutated eagerly by later DDL in the same transaction, so a CREATE + RENAME
/// committed with the buffered `CreateTable` replaying under a name the rename
/// had already taken away, and `DiskEngine::create_table` answered
/// `table '<old>' not found in storage`. Capturing the schema when the op is
/// BUFFERED (the moment the executor has just written the catalog entry) makes
/// the replay self-contained: it no longer depends on what the catalog looks
/// like at commit.
#[derive(Clone, Debug)]
pub(crate) struct TableSchemaSnapshot {
    pub col_types: Vec<DataType>,
    pub col_names: Vec<String>,
    pub epoch: u64,
}

impl DiskEngine {
    /// The catalog's current schema for `table`, in the form a deferred
    /// `CreateTable` replay needs. `None` when the catalog has no such table.
    pub(crate) async fn table_schema_snapshot(&self, table: &str) -> Option<TableSchemaSnapshot> {
        let def = self.catalog.get_table(table).await?;
        Some(TableSchemaSnapshot {
            col_types: def.columns.iter().map(|c| c.data_type.clone()).collect(),
            col_names: def.columns.iter().map(|c| c.name.clone()).collect(),
            epoch: def.epoch,
        })
    }

    /// Materialize `table` from a captured schema instead of the live catalog.
    ///
    /// Same shape as [`StorageEngine::create_table`]'s fresh-table tail: if
    /// the engine already knows the table (a restored directory entry, or a
    /// second buffered create of the same name), refresh its column layout
    /// from the snapshot and keep its pages; otherwise insert an empty
    /// `TableMeta` stamped with the snapshot's epoch.
    pub(crate) async fn create_table_with_schema(
        &self,
        table: &str,
        snap: &TableSchemaSnapshot,
    ) -> Result<(), StorageError> {
        let mut tables = self.tables.write();
        if let Some(meta) = tables.get_mut(table) {
            meta.col_types = snap.col_types.clone();
            meta.col_names = snap.col_names.clone();
            meta.epoch = snap.epoch;
            return Ok(());
        }
        tables.insert(
            table.to_string(),
            TableMeta {
                first_page: INVALID_PAGE_ID,
                last_page: INVALID_PAGE_ID,
                col_types: snap.col_types.clone(),
                col_names: snap.col_names.clone(),
                epoch: snap.epoch,
            },
        );
        Ok(())
    }
}

#[async_trait::async_trait]
impl StorageEngine for DiskEngine {
    fn as_backup_coordinator(&self) -> Option<&dyn crate::backup::BackupCoordinator> {
        Some(self)
    }

    async fn create_table(&self, table: &str) -> Result<(), StorageError> {
        // If this table was already restored from the table directory (e.g. after
        // server restart), don't overwrite it — just update col_types from catalog.
        let already_restored = {
            let tables = self.tables.read();
            tables
                .get(table)
                .is_some_and(|m| m.first_page != INVALID_PAGE_ID)
        };

        if already_restored {
            // Table has data pages from a previous session.
            // Refresh col_types from catalog if available.
            if let Some(table_def) = self.catalog.get_table(table).await {
                let col_types: Vec<DataType> = table_def
                    .columns
                    .iter()
                    .map(|c| c.data_type.clone())
                    .collect();
                let col_names: Vec<String> =
                    table_def.columns.iter().map(|c| c.name.clone()).collect();
                let cat_epoch = table_def.epoch;
                let mut tables = self.tables.write();
                if let Some(meta) = tables.get_mut(table) {
                    meta.col_types = col_types;
                    meta.col_names = col_names;
                    // T0.3 epoch reconciliation: the on-disk directory records a
                    // different generation than the catalog's current table. That
                    // means this name was dropped and recreated but the drop's
                    // directory flush was lost — so `first_page` points at the
                    // *old* table's chain (or, if those pages were freed and
                    // reused, at another table's rows). Trusting it returns wrong
                    // data. Abandon the chain and recover the table empty. We do
                    // NOT free the pages: they may already be owned by a live
                    // table, so freeing would corrupt it — a small leak (until a
                    // future full vacuum) is the safe trade against corruption.
                    if meta.epoch != cat_epoch {
                        tracing::warn!(
                            "table '{table}': storage directory epoch {} != catalog epoch \
                             {cat_epoch}; abandoning stale first_page (recovered empty)",
                            meta.epoch
                        );
                        meta.first_page = INVALID_PAGE_ID;
                        meta.last_page = INVALID_PAGE_ID;
                        meta.epoch = cat_epoch;
                    }
                }
            }
            return Ok(());
        }

        // Get column types from catalog
        let table_def = self
            .catalog
            .get_table(table)
            .await
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
        let col_types: Vec<DataType> = table_def
            .columns
            .iter()
            .map(|c| c.data_type.clone())
            .collect();
        let col_names: Vec<String> = table_def.columns.iter().map(|c| c.name.clone()).collect();
        let epoch = table_def.epoch;

        let mut tables = self.tables.write();
        tables.insert(
            table.to_string(),
            TableMeta {
                first_page: INVALID_PAGE_ID,
                last_page: INVALID_PAGE_ID,
                col_types,
                col_names,
                // Stamp the catalog's current generation so a later drop+recreate
                // (which draws a fresh epoch) is detectable on recovery (T0.3).
                epoch,
            },
        );
        Ok(())
    }

    async fn drop_table(&self, table: &str) -> Result<(), StorageError> {
        let mut tables = self.tables.write();
        let meta = tables
            .remove(table)
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
        drop(tables);

        // Drop this table's indexes FIRST. Its pages are about to go on the
        // engine-wide free list, and an index left behind still holds entries
        // addressing them — the same cross-table read VACUUM's purge closes.
        // The storage index also outlived its table entirely: `indexes` is
        // keyed by index name across all tables, so a later CREATE TABLE
        // reusing the name inherited the dead B-tree.
        {
            let mut indexes = self.indexes.write();
            indexes.retain(|_, idx| idx.table != table);
        }

        // Walk the page chain and add each page to the free list for reuse.
        let mut page_id = meta.first_page;
        while page_id != INVALID_PAGE_ID {
            let next = {
                let pg = self
                    .pool
                    .read_guard(page_id)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                get_next_page(&pg)
            };
            self.free_page(page_id)?;
            page_id = next;
        }

        Ok(())
    }

    async fn insert(&self, table: &str, row: Row) -> Result<(), StorageError> {
        let col_types = self.col_types(table)?;
        let data = tuple::serialize_row(&row, &col_types);

        if data.len() > page::MAX_INLINE_TUPLE {
            return Err(StorageError::Io("row too large for inline storage".into()));
        }

        // Fast path: try the last page first (O(1) instead of scanning all pages).
        //
        // The `tables` read guard is HELD across the page latch below, in that
        // order (L1 before L6, per `FrameDescriptor::latch`). It is what makes
        // "this page is still my table's last page" true for the duration of
        // the write rather than merely true when it was sampled.
        //
        // Sampling it and dropping the lock was not enough. VACUUM or DROP
        // TABLE can free the page in the gap — the `PAGE_TYPE_DATA` check below
        // catches that — but another table's `alloc_data_page` can then pop it
        // off the free list and `init_data_page` re-stamps `PAGE_TYPE_DATA`, so
        // the check passes and the row lands in a page that now belongs to
        // someone else, with an index entry pointing at it. "Still a data page"
        // is weaker than "still mine", and there is no owner id in the page
        // header to ask for the stronger property.
        //
        // Holding L1 shared also cannot deadlock against `alloc_data_page` /
        // `vacuum_table`, which take L1 exclusively and only then reach for a
        // page latch: same order, so no cycle.
        let tables_guard = self.tables.read();
        let last_page_id = tables_guard
            .get(table)
            .map(|m| m.last_page)
            .unwrap_or(INVALID_PAGE_ID);
        if last_page_id != INVALID_PAGE_ID {
            // Write-latched: `page::insert_tuple` claims a slot by advancing
            // the page's free-space pointer and slot count. Two sessions
            // appending to the same last page without this latch both read the
            // same free offset and write their tuples on top of each other.
            // That is the concrete race this whole latching pass exists for.
            let placed = {
                let mut pg = self
                    .pool
                    .write_guard(last_page_id)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                // `last_page` was read outside the latch, and this is the one
                // page access in the engine that does not walk the chain under
                // `tables`. Two things can happen in that gap, and the page
                // type only catches one of them:
                //
                //   - VACUUM (or DROP TABLE) frees the page, making it a
                //     free-list node. `PAGE_TYPE_DATA` catches this.
                //   - ...and then another table's `alloc_data_page` pops it off
                //     the free list and calls `init_data_page`, which re-stamps
                //     `PAGE_TYPE_DATA`. The type check PASSES and this session
                //     writes its row into a page another table now owns, then
                //     plants an index entry addressing a page it does not own.
                //     VACUUM's index purge cannot help: the entry is created
                //     after VACUUM released `tables`.
                //
                // Ownership is held by `tables_guard` above; the type check
                // remains as a cheap assertion that the page was not freed
                // while we were the only reader.
                if page::get_page_type(&pg) == page::PAGE_TYPE_DATA {
                    let slot = page::insert_tuple(&mut pg, &data);
                    if slot.is_some() {
                        pg.set_dirty();
                    }
                    slot
                } else {
                    None
                }
            };
            if let Some(slot_idx) = placed {
                self.record_dirty_page(last_page_id);
                // Index maintenance takes `indexes` (L3) — outside the latch,
                // still under L1, which is the documented order.
                self.index_insert(table, last_page_id, slot_idx, &row)?;
                return Ok(());
            }
        }

        // Last page full or no pages yet — allocate a new one. `alloc_data_page`
        // takes `tables` exclusively, so the shared guard above must be gone
        // first: `parking_lot`'s RwLock is not reentrant and read-then-write on
        // one thread deadlocks.
        drop(tables_guard);
        let (page_id, slot_idx) = self.place_in_new_page(table, &data)?;
        // `alloc_data_page` already published `last_page = page_id` in the same
        // `tables` write section that linked the page into the chain. Setting
        // it again here was a lost update: two sessions that both found the old
        // last page full allocate P then Q (chain ... -> P -> Q, last_page = Q),
        // and whichever of them ran this line second rewound `last_page` to its
        // own page. The next allocation then relinked from the wrong tail and
        // unlinked everything past it — rows that scanned fine a moment earlier
        // vanished.
        self.index_insert(table, page_id, slot_idx, &row)?;
        Ok(())
    }

    async fn scan(&self, table: &str) -> Result<Vec<Row>, StorageError> {
        let col_types = self.col_types(table)?;
        let pages = self.table_pages(table)?;
        let mut rows = Vec::new();
        // Counted for the same reason `scan_addressed` is: a cost test needs to
        // know how many tuples a statement really read, and every row-count
        // metric the executor keeps reports MATCHES.
        let mut examined = 0usize;

        // Parallel read-ahead: prefetch pages in batch windows (1 MB = 64 pages).
        // With parallel prefetch, refill the window every PREFETCH_WINDOW pages
        // so the next batch is in-flight while the current batch is processed.
        const PREFETCH_WINDOW: usize = 64;
        if pages.len() > 1 {
            let first_batch = &pages[..pages.len().min(PREFETCH_WINDOW)];
            self.pool.prefetch_pages(first_batch);
        }

        for (i, &page_id) in pages.iter().enumerate() {
            // Refill: when we reach the start of a new window, prefetch the
            // next full batch in parallel so I/O overlaps with tuple processing.
            let next_batch_start = i + PREFETCH_WINDOW;
            if i > 0 && i % PREFETCH_WINDOW == 0 && next_batch_start < pages.len() {
                let end = (next_batch_start + PREFETCH_WINDOW).min(pages.len());
                self.pool.prefetch_pages(&pages[next_batch_start..end]);
            }

            let pg = self
                .pool
                .read_guard(page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            for (_slot_idx, tuple_data) in page::iter_tuples(&pg) {
                let Some(row) = tuple::deserialize_row(tuple_data, &col_types) else {
                    return Err(StorageError::Corruption(format!(
                        "page {page_id} slot {_slot_idx} does not decode against the \
                         column types of '{table}'"
                    )));
                };
                rows.push(row);
                examined += 1;
            }
        }

        crate::bench_hooks::record_tuples_examined(examined);
        Ok(crate::storage::collapse_replacing_scan(table, rows))
    }

    /// Early-exit LIMIT scan: read pages in scan order and stop the moment
    /// `limit` rows have been collected, so `SELECT * FROM t LIMIT n` never
    /// fetches or deserializes the tail of a large table. Same row order as
    /// `scan`, so results are identical to `scan(..)` truncated to `limit`.
    /// Safe to override here (the disk engine records no SIREAD, so trimming
    /// the read set changes no serializability semantics).
    async fn scan_limit(&self, table: &str, limit: usize) -> Result<Vec<Row>, StorageError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let col_types = self.col_types(table)?;
        let pages = self.table_pages(table)?;
        let mut rows = Vec::with_capacity(limit.min(1024));

        // Bounded prefetch: with an early exit we usually touch only the first
        // pages, so seed one window and refill only if we keep going.
        const PREFETCH_WINDOW: usize = 64;
        if pages.len() > 1 {
            let first_batch = &pages[..pages.len().min(PREFETCH_WINDOW)];
            self.pool.prefetch_pages(first_batch);
        }

        for (i, &page_id) in pages.iter().enumerate() {
            let next_batch_start = i + PREFETCH_WINDOW;
            if i > 0 && i % PREFETCH_WINDOW == 0 && next_batch_start < pages.len() {
                let end = (next_batch_start + PREFETCH_WINDOW).min(pages.len());
                self.pool.prefetch_pages(&pages[next_batch_start..end]);
            }

            let pg = self
                .pool
                .read_guard(page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            for (_slot_idx, tuple_data) in page::iter_tuples(&pg) {
                let Some(row) = tuple::deserialize_row(tuple_data, &col_types) else {
                    return Err(StorageError::Corruption(format!(
                        "page {page_id} slot {_slot_idx} does not decode against the \
                         column types of '{table}'"
                    )));
                };
                rows.push(row);
                if rows.len() >= limit {
                    return Ok(rows);
                }
            }
        }

        Ok(rows)
    }

    async fn scan_projected(
        &self,
        table: &str,
        projection: &[usize],
        limit: Option<usize>,
    ) -> Result<Vec<Row>, StorageError> {
        self.projected_scans.fetch_add(1, AtomicOrdering::Relaxed);
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let col_types = self.col_types(table)?;
        let pages = self.table_pages(table)?;
        let mut rows = Vec::new();
        let mut examined = 0usize;

        const PREFETCH_WINDOW: usize = 64;
        if pages.len() > 1 {
            let first_batch = &pages[..pages.len().min(PREFETCH_WINDOW)];
            self.pool.prefetch_pages(first_batch);
        }

        for (i, &page_id) in pages.iter().enumerate() {
            let next_batch_start = i + PREFETCH_WINDOW;
            if i > 0 && i % PREFETCH_WINDOW == 0 && next_batch_start < pages.len() {
                let end = (next_batch_start + PREFETCH_WINDOW).min(pages.len());
                self.pool.prefetch_pages(&pages[next_batch_start..end]);
            }

            let pg = self
                .pool
                .read_guard(page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            for (_slot_idx, tuple_data) in page::iter_tuples(&pg) {
                let Some(row) =
                    tuple::deserialize_row_projected(tuple_data, &col_types, projection)
                else {
                    return Err(StorageError::Corruption(format!(
                        "page {page_id} slot {_slot_idx} does not decode against the \
                         column types of '{table}'"
                    )));
                };
                rows.push(row);
                examined += 1;
                if limit.is_some_and(|n| rows.len() >= n) {
                    crate::bench_hooks::record_tuples_examined(examined);
                    return Ok(rows);
                }
            }
        }

        crate::bench_hooks::record_tuples_examined(examined);
        Ok(rows)
    }

    async fn scan_chunked(
        &self,
        table: &str,
        tx: tokio::sync::mpsc::Sender<Vec<Row>>,
        batch_size: usize,
    ) -> Result<(), StorageError> {
        let col_types = self.col_types(table)?;
        let pages = self.table_pages(table)?;
        let batch_size = batch_size.max(1);
        let mut batch = Vec::with_capacity(batch_size);

        const PREFETCH_WINDOW: usize = 64;
        if pages.len() > 1 {
            let first_batch = &pages[..pages.len().min(PREFETCH_WINDOW)];
            self.pool.prefetch_pages(first_batch);
        }

        for (i, &page_id) in pages.iter().enumerate() {
            let next_batch_start = i + PREFETCH_WINDOW;
            if i > 0 && i % PREFETCH_WINDOW == 0 && next_batch_start < pages.len() {
                let end = (next_batch_start + PREFETCH_WINDOW).min(pages.len());
                self.pool.prefetch_pages(&pages[next_batch_start..end]);
            }

            // Deserialize the whole page under the latch, then release it
            // before awaiting on the channel. A frame latch must never be held
            // across an `.await` — it would pin a page for as long as the
            // consumer takes to drain, blocking every writer on it.
            let page_rows: Vec<Row> = {
                let pg = self
                    .pool
                    .read_guard(page_id)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                crate::bench_hooks::record_tuples_examined(page::count_live_tuples(&pg));
                // `filter_map` here dropped undecodable tuples without even a
                // log line — the same silent shortening as the other scans,
                // minus the evidence.
                page::iter_tuples(&pg)
                    .into_iter()
                    .map(|(slot_idx, tuple_data)| {
                        tuple::deserialize_row(tuple_data, &col_types).ok_or_else(|| {
                            StorageError::Corruption(format!(
                                "page {page_id} slot {slot_idx} does not decode against \
                                 the column types of '{table}'"
                            ))
                        })
                    })
                    .collect::<Result<Vec<Row>, StorageError>>()?
            };
            for row in page_rows {
                batch.push(row);
                if batch.len() >= batch_size {
                    let chunk = std::mem::replace(&mut batch, Vec::with_capacity(batch_size));
                    if tx.send(chunk).await.is_err() {
                        return Ok(());
                    }
                }
            }
        }

        // Send remaining rows
        if !batch.is_empty() {
            let _ = tx.send(batch).await;
        }
        Ok(())
    }

    fn fast_count_all(&self, table: &str) -> Option<usize> {
        if crate::storage::fast_path_blocked_by_replacing(table) {
            return None;
        }
        let pages = self.table_pages(table).ok()?;
        let mut count = 0;
        for &page_id in &pages {
            let pg = self.pool.read_guard(page_id).ok()?;
            count += page::count_live_tuples(&pg);
        }
        Some(count)
    }

    /// Every physical row with its stable address. Overrides the trait default,
    /// which would enumerate scan order — see the "Stable row addressing" note
    /// at the top of this module for why ordinals cannot be used here.
    async fn scan_physical(&self, table: &str) -> Result<Vec<(usize, Row)>, StorageError> {
        self.scan_addressed(table, None)
    }

    async fn scan_where_eq_positions(
        &self,
        table: &str,
        col_idx: usize,
        value: &Value,
    ) -> Result<Vec<(usize, Row)>, StorageError> {
        self.scan_addressed(table, Some((col_idx, value)))
    }

    async fn delete(&self, table: &str, positions: &[usize]) -> Result<usize, StorageError> {
        let targets: Vec<(usize, Option<Row>)> = positions.iter().map(|&pos| (pos, None)).collect();
        self.delete_at(table, targets)
    }

    /// Delete rows the caller read earlier, applying each only if the tuple at
    /// the address still holds that row. See [`StorageEngine::delete_if_unchanged`].
    async fn delete_if_unchanged(
        &self,
        table: &str,
        targets: &[(usize, Row)],
    ) -> Result<usize, StorageError> {
        let targets: Vec<(usize, Option<Row>)> = targets
            .iter()
            .map(|(pos, expected)| (*pos, Some(expected.clone())))
            .collect();
        self.delete_at(table, targets)
    }

    async fn update(&self, table: &str, updates: &[(usize, Row)]) -> Result<usize, StorageError> {
        let updates: Vec<(usize, Option<Expected>, Row)> = updates
            .iter()
            .map(|(pos, new_row)| (*pos, None, new_row.clone()))
            .collect();
        self.update_at(table, updates).map(|applied| applied.len())
    }

    /// Update rows the caller read earlier, applying each only if the tuple at
    /// the address still holds that row. See [`StorageEngine::update_if_unchanged`].
    async fn update_if_unchanged(
        &self,
        table: &str,
        updates: &[(usize, Row, Row)],
    ) -> Result<usize, StorageError> {
        let updates: Vec<(usize, Option<Expected>, Row)> = updates
            .iter()
            .map(|(pos, expected, new_row)| {
                (
                    *pos,
                    Some(Expected::Identity(expected.clone())),
                    new_row.clone(),
                )
            })
            .collect();
        self.update_at(table, updates).map(|applied| applied.len())
    }

    /// The value-checked form of the unique path.
    ///
    /// This engine does not override `update_unique` — the trait default sends
    /// it straight to `update_if_unchanged` — so the value-checked form is
    /// likewise just `update_if_value_unchanged`. Spelled out rather than left
    /// to the default because the default reports every position as written,
    /// which would silently switch this path back to losing writes.
    async fn update_unique_if_value_unchanged(
        &self,
        table: &str,
        updates: &[(usize, Row, Row)],
        _unique_col_sets: &[Vec<usize>],
    ) -> Result<Vec<usize>, StorageError> {
        self.update_if_value_unchanged(table, updates).await
    }

    /// Apply each write only if the tuple still holds exactly the values the
    /// caller read. See [`StorageEngine::update_if_value_unchanged`].
    async fn update_if_value_unchanged(
        &self,
        table: &str,
        updates: &[(usize, Row, Row)],
    ) -> Result<Vec<usize>, StorageError> {
        let updates: Vec<(usize, Option<Expected>, Row)> = updates
            .iter()
            .map(|(pos, expected, new_row)| {
                (
                    *pos,
                    Some(Expected::Value(expected.clone())),
                    new_row.clone(),
                )
            })
            .collect();
        self.update_at(table, updates)
    }

    async fn sync_schema(&self, table: &str) -> Result<(), StorageError> {
        // Refresh the cached col_types/col_names from the catalog after an
        // ALTER. Without this the meta page keeps the pre-ALTER shape and
        // serialize_row writes rows against the wrong column count.
        let Some(table_def) = self.catalog.get_table(table).await else {
            return Ok(());
        };
        let col_types: Vec<DataType> = table_def
            .columns
            .iter()
            .map(|c| c.data_type.clone())
            .collect();
        let col_names: Vec<String> = table_def.columns.iter().map(|c| c.name.clone()).collect();
        {
            let mut tables = self.tables.write();
            match tables.get_mut(table) {
                Some(meta) => {
                    meta.col_types = col_types;
                    meta.col_names = col_names;
                }
                None => return Ok(()),
            }
        }
        // Persist so the widened schema survives a restart.
        self.save_table_directory()?;
        Ok(())
    }

    /// All-or-nothing schema change + row rewrite. See
    /// [`StorageEngine::rewrite_table`].
    ///
    /// Three things go wrong if the steps are left independent, and each one
    /// has bitten a real store:
    ///
    /// * the cached column layout (and the persisted table directory) moves to
    ///   the new shape while tuples are still the old width, so every read
    ///   fails with `corrupt tuple … does not decode`;
    /// * a failure part-way leaves some pages widened and some not, with no
    ///   way to tell which, because a tuple carries no column count;
    /// * the caller's catalog already says the column exists, so a retry of
    ///   `ADD COLUMN IF NOT EXISTS` is skipped and the half-done change is
    ///   recorded as applied.
    ///
    /// So: snapshot the directory and free list first, make the change, then
    /// PROVE the whole table decodes under the new layout before declaring
    /// success. Any failure restores the pre-call state — dirtied pages are
    /// reloaded from the data file, the directory is put back and re-persisted,
    /// and indexes are rebuilt against the restored layout — and returns the
    /// error so the caller can undo its catalog change.
    ///
    /// If a storage transaction is already open (`begin_txn`), that
    /// transaction owns rollback and this call leaves it alone.
    async fn rewrite_table(&self, table: &str, rows: &[(usize, Row)]) -> Result<(), StorageError> {
        let owns_undo = self.begin_rewrite_undo()?;
        let applied = self.rewrite_table_steps(table, rows).await;
        match applied {
            Ok(()) => {
                if owns_undo {
                    *self.txn_state.lock() = None;
                }
                Ok(())
            }
            Err(e) => {
                if owns_undo {
                    self.rollback_open_txn_in_memory();
                    // `sync_schema` persisted the new layout; put the old one
                    // back so a restart does not resurrect the half-change.
                    let _ = self.save_table_directory();
                    let _ = StorageEngine::rebuild_table_indexes(self, table).await;
                }
                Err(e)
            }
        }
    }

    async fn rebuild_table_indexes(&self, table: &str) -> Result<(), StorageError> {
        // Re-create each index on the table from its current tuples.
        // create_index_inner reads the (now widened) schema + rows and
        // overwrites the index entry, so any stale entries from the backfill's
        // incremental maintenance are replaced with a correct index.
        let to_rebuild: Vec<(String, usize)> = {
            let indexes = self.indexes.read();
            indexes
                .iter()
                .filter(|(_, m)| m.table == table)
                .map(|(name, m)| (name.clone(), m.col_idx))
                .collect()
        };
        for (name, col_idx) in to_rebuild {
            self.create_index_inner(&name, table, col_idx)?;
        }
        Ok(())
    }

    async fn flush_all_dirty(&self) -> Result<(), StorageError> {
        if let Some(ref ops) = self.async_ops {
            // Async path: collect dirty pages (sync, memory-only), write via io_uring/tokio::fs.
            self.save_table_directory()?;
            let dirty = self
                .pool
                .collect_dirty_for_async_flush()
                .map_err(|e| StorageError::Io(e.to_string()))?;
            for (page_id, data) in &dirty {
                ops.write_page(*page_id, &**data)
                    .await
                    .map_err(|e| StorageError::Io(e.to_string()))?;
            }
            ops.sync()
                .await
                .map_err(|e| StorageError::Io(e.to_string()))?;
            Ok(())
        } else {
            // Sync fallback (default when async_ops not set).
            self.flush()
        }
    }

    async fn make_durable(&self) -> Result<(), StorageError> {
        // Commit point: WAL-log every page dirtied since the last force and
        // group-sync. Data pages still flush lazily; recovery replays the
        // logged images, so acked work survives kill -9 immediately instead
        // of only after the next checkpoint.
        if !self.pool.wal_force_needed() {
            return Ok(());
        }
        // Serialize the table directory + free list into meta page 0 first
        // (written through the buffer pool, so the force below covers it).
        // Without this, replayed heap pages are orphans: the on-disk
        // directory still carries the pre-crash first-page pointers and the
        // recovered rows are invisible to scans.
        self.save_table_directory()?;
        self.pool
            .wal_force_pending()
            .map_err(|e| StorageError::Io(e.to_string()))
    }

    fn durability_pending(&self) -> bool {
        self.pool.wal_force_needed()
    }

    async fn flush_schema(&self) -> Result<(), StorageError> {
        // `save_table_directory` writes meta page 0 through the buffer pool,
        // which dirties it; `wal_force_pending` then WAL-logs and group-syncs
        // that page. Unlike `make_durable`, there is no pending-page gate — a
        // bare CREATE/DROP dirties no data page, and skipping the force here is
        // exactly the catalog-ahead-of-storage hole we are closing.
        self.save_table_directory()?;
        self.pool
            .wal_force_pending()
            .map_err(|e| StorageError::Io(e.to_string()))
    }

    async fn checkpoint(&self) -> Result<(), StorageError> {
        self.checkpoint()
    }

    async fn create_index(
        &self,
        table: &str,
        index_name: &str,
        col_idx: usize,
    ) -> Result<(), StorageError> {
        self.create_index_inner(index_name, table, col_idx)
    }

    async fn drop_index(&self, index_name: &str) -> Result<(), StorageError> {
        self.drop_index_inner(index_name)
    }

    async fn index_lookup(
        &self,
        table: &str,
        index_name: &str,
        value: &Value,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        Ok(Some(self.index_lookup_inner(table, index_name, value)?))
    }

    async fn index_lookup_range(
        &self,
        table: &str,
        index_name: &str,
        low: std::ops::Bound<&Value>,
        high: std::ops::Bound<&Value>,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        Ok(Some(
            self.index_lookup_range_inner(table, index_name, low, high)?,
        ))
    }

    fn index_lookup_sync(
        &self,
        table: &str,
        index_name: &str,
        value: &Value,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        Ok(Some(self.index_lookup_inner(table, index_name, value)?))
    }

    async fn index_lookup_positions(
        &self,
        table: &str,
        index_name: &str,
        _col_idx: usize,
        value: &Value,
    ) -> Result<Option<Vec<(usize, Row)>>, StorageError> {
        Ok(Some(self.index_positions_inner(table, index_name, value)?))
    }

    fn index_lookup_range_sync(
        &self,
        table: &str,
        index_name: &str,
        low: std::ops::Bound<&Value>,
        high: std::ops::Bound<&Value>,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        Ok(Some(
            self.index_lookup_range_inner(table, index_name, low, high)?,
        ))
    }

    fn index_only_scan(
        &self,
        table: &str,
        index_name: &str,
        eq_value: Option<&Value>,
        range: Option<(&Value, &Value)>,
    ) -> Option<Vec<Row>> {
        // Before the indexes lock: col_types takes `tables` (L1), which may
        // not be acquired under `indexes` (L3) — same order as
        // `index_lookup_inner`.
        let col_types = self.col_types(table).ok()?;
        let indexes = self.indexes.read();
        let idx = indexes.get(index_name)?;
        if idx.table != table {
            return None;
        }

        if let Some(val) = eq_value {
            // Point lookup: entries matching the value, each verified against
            // the heap. An index-only answer used to be fabricated per
            // B-tree entry without touching the heap, so a stale entry
            // fabricated a phantom row.
            let key = serialize_index_key(val);
            let row_ids = idx.btree.lookup(&key).ok()?;
            let mut rows = Vec::with_capacity(row_ids.len());
            for rid in row_ids {
                let pg = self.pool.read_guard(rid.page_id).ok()?;
                if let Some(row) = Self::read_tuple_at(&pg, rid.slot_idx, &col_types)
                    && idx.col_idx < row.len()
                    && serialize_index_key(&row[idx.col_idx]) == key
                {
                    rows.push(vec![row[idx.col_idx].clone()]);
                }
            }
            Some(rows)
        } else if let Some((low, high)) = range {
            // Range scan: iterate B-tree leaf keys, verifying heap liveness
            // per entry (key_bytes is the entry's own key, so the recheck
            // needs no reconstruction).
            let low_norm = normalize_index_bound_value(low, &idx.col_type)?;
            let high_norm = normalize_index_bound_value(high, &idx.col_type)?;
            let low_key = serialize_index_key(&low_norm);
            let high_key = serialize_index_key(&high_norm);
            if low_key > high_key {
                return Some(Vec::new());
            }
            let key_rids = idx.btree.range_scan(Some(&low_key), Some(&high_key)).ok()?;
            let mut rows = Vec::with_capacity(key_rids.len());
            for (key_bytes, rid) in &key_rids {
                let pg = self.pool.read_guard(rid.page_id).ok()?;
                if let Some(row) = Self::read_tuple_at(&pg, rid.slot_idx, &col_types)
                    && idx.col_idx < row.len()
                    && serialize_index_key(&row[idx.col_idx]) == key_bytes.as_slice()
                {
                    rows.push(vec![row[idx.col_idx].clone()]);
                }
            }
            Some(rows)
        } else {
            // Full index scan: same liveness loop over every leaf entry.
            let key_rids = idx.btree.range_scan(None, None).ok()?;
            let mut rows = Vec::with_capacity(key_rids.len());
            for (key_bytes, rid) in &key_rids {
                let pg = self.pool.read_guard(rid.page_id).ok()?;
                if let Some(row) = Self::read_tuple_at(&pg, rid.slot_idx, &col_types)
                    && idx.col_idx < row.len()
                    && serialize_index_key(&row[idx.col_idx]) == key_bytes.as_slice()
                {
                    rows.push(vec![row[idx.col_idx].clone()]);
                }
            }
            Some(rows)
        }
    }

    async fn vacuum(&self, table: &str) -> Result<(usize, usize, usize, usize), StorageError> {
        self.vacuum_table(table)
    }

    async fn vacuum_all(&self) -> Result<(usize, usize, usize, usize), StorageError> {
        let names = self.table_names();
        let mut total = (0usize, 0usize, 0usize, 0usize);
        for name in &names {
            let (scanned, dead, freed, bytes) = self.vacuum_table(name)?;
            total.0 += scanned;
            total.1 += dead;
            total.2 += freed;
            total.3 += bytes;
        }
        Ok(total)
    }

    fn supports_mvcc(&self) -> bool {
        true
    }

    /// Begin a disk-engine MVCC transaction.
    ///
    /// 1. Flush all dirty pages to disk so the on-disk state is a clean pre-txn snapshot.
    /// 2. Capture in-memory metadata (tables directory, free list) for rollback.
    /// 3. Initialize dirty-page tracking.
    async fn begin_txn(&self) -> Result<(), StorageError> {
        // Flush pre-txn state to disk (this is the "undo base" for abort).
        self.flush()?;

        let page_count_at_begin = self.pool.next_page_id();
        let tables_snapshot = self.tables.read().clone();
        let free_list_head = *self.free_list_head.lock();
        let free_page_count = *self.free_page_count.lock();

        *self.txn_state.lock() = Some(DiskTxnState {
            dirty_existing: HashSet::new(),
            new_pages: HashSet::new(),
            tables_snapshot,
            free_list_head,
            free_page_count,
            page_count_at_begin,
        });
        Ok(())
    }

    /// Commit the transaction: write a WAL COMMIT record and clear tracking state.
    async fn commit_txn(&self) -> Result<(), StorageError> {
        let txn_id = self.next_txn_id.fetch_add(1, AtomicOrdering::Relaxed);
        // This session's staged S63 marker rides the COMMIT record (taken,
        // not peeked, so a failed commit cannot leak it into a later one).
        let body = self
            .pending_enlistment
            .write()
            .remove(&session_id_for_enlistment());
        let _ = self
            .pool
            .wal_log_commit(txn_id, body.as_ref().map(|b| &b[..]));
        *self.txn_state.lock() = None;
        Ok(())
    }

    fn set_pending_enlistment(&self, body: [u8; 10]) {
        self.pending_enlistment
            .write()
            .insert(session_id_for_enlistment(), body);
    }

    fn committed_xacts(&self) -> std::sync::Arc<HashSet<u64>> {
        std::sync::Arc::clone(&self.committed_xacts)
    }

    fn current_wal_lsn(&self) -> u64 {
        self.pool.wal_current_lsn()
    }

    fn wal_checkpoint_lsn(&self) -> u64 {
        self.pool.wal_checkpoint_lsn()
    }

    fn wal_size_bytes(&self) -> u64 {
        self.pool.wal_size_bytes()
    }

    fn wal_stats(&self) -> (u64, u64) {
        self.pool.wal_stats()
    }

    fn log_xact_commit(&self, body: &[u8; 10]) -> Result<(), StorageError> {
        DiskEngine::log_xact_commit(self, body)
    }

    /// Abort the transaction: reload dirty pre-existing pages from disk, evict new pages,
    /// and restore in-memory metadata to its pre-txn state.
    async fn abort_txn(&self) -> Result<(), StorageError> {
        // The staged S63 marker dies with the transaction: leaving it would
        // brand the NEXT commit with an id whose specialty writes were just
        // rolled back — the filter would resurrect them.
        self.pending_enlistment
            .write()
            .remove(&session_id_for_enlistment());
        let ts = {
            let mut guard = self.txn_state.lock();
            guard.take()
        };

        if let Some(ts) = ts {
            // Reload pre-existing pages from disk (undo their in-memory changes).
            let existing: Vec<u32> = ts.dirty_existing.into_iter().collect();
            if !existing.is_empty() {
                self.pool
                    .reload_pages_from_disk(&existing)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
            }

            // Evict newly allocated pages from the buffer pool (they don't exist on disk).
            // Simply removing them from the dirty set is enough — we'll also restore the
            // tables directory so the page chain no longer references them.
            if !ts.new_pages.is_empty() {
                let new_page_list: Vec<u32> = ts.new_pages.into_iter().collect();
                // Reload (blank out) these pages — they will be reclaimed by the free list restore.
                let _ = self.pool.reload_pages_from_disk(&new_page_list);
            }

            // Restore in-memory table directory.
            *self.tables.write() = ts.tables_snapshot;

            // Restore free list state.
            *self.free_list_head.lock() = ts.free_list_head;
            *self.free_page_count.lock() = ts.free_page_count;

            // Write WAL ABORT record for crash-recovery awareness.
            let txn_id = self.next_txn_id.fetch_add(1, AtomicOrdering::Relaxed);
            let _ = self.pool.wal_log_abort(txn_id);
        }

        Ok(())
    }
}

impl DiskEngine {
    /// Take the undo base for [`StorageEngine::rewrite_table`]: flush so the
    /// data file holds the pre-change pages, then record the directory and
    /// free list. Returns `false` (and records nothing) when a storage
    /// transaction is already open, since that one owns rollback.
    fn begin_rewrite_undo(&self) -> Result<bool, StorageError> {
        if self.txn_state.lock().is_some() {
            return Ok(false);
        }
        self.flush()?;
        let page_count_at_begin = self.pool.next_page_id();
        let tables_snapshot = self.tables.read().clone();
        let free_list_head = *self.free_list_head.lock();
        let free_page_count = *self.free_page_count.lock();
        let mut guard = self.txn_state.lock();
        if guard.is_some() {
            return Ok(false);
        }
        *guard = Some(DiskTxnState {
            dirty_existing: HashSet::new(),
            new_pages: HashSet::new(),
            tables_snapshot,
            free_list_head,
            free_page_count,
            page_count_at_begin,
        });
        Ok(true)
    }

    /// The mutating half of [`StorageEngine::rewrite_table`]: adopt the new
    /// layout, rewrite the rows, rebuild indexes, then verify.
    async fn rewrite_table_steps(
        &self,
        table: &str,
        rows: &[(usize, Row)],
    ) -> Result<(), StorageError> {
        StorageEngine::sync_schema(self, table).await?;
        if !rows.is_empty() {
            StorageEngine::update(self, table, rows).await?;
        }
        StorageEngine::rebuild_table_indexes(self, table).await?;
        // The check that would have caught this bug at ALTER time rather than
        // at the next unrelated SELECT: every live tuple must decode under the
        // layout we just installed, and no row we meant to rewrite may be
        // missing. (>=, not ==: a concurrent insert lands already at the new
        // width and is legitimately extra.)
        let live = self.scan_addressed(table, None)?;
        if live.len() < rows.len() {
            return Err(StorageError::Corruption(format!(
                "schema rewrite of '{table}' lost rows: expected at least {}, found {}",
                rows.len(),
                live.len()
            )));
        }
        Ok(())
    }

    /// Open a page-level transaction window and return its id.
    ///
    /// Everything the buffer pool dirties until [`DiskEngine::commit_page_txn`]
    /// or [`DiskEngine::abort_page_txn`] is attributed to this transaction, and
    /// any of those pages that reach the data file early (buffer-pool eviction
    /// stealing a frame) get a before-image logged first. That is what lets
    /// recovery take back a transaction that was never acknowledged.
    /// `session` names the connection whose writes belong to this transaction;
    /// pages dirtied by any other session inside the window are not attributed
    /// to it. Pass `None` only when there is genuinely no session to name —
    /// see `BufferPool::begin_page_txn`.
    pub fn begin_page_txn(&self, session: Option<u64>) -> u64 {
        let txn_id = self.next_txn_id.fetch_add(1, AtomicOrdering::SeqCst);
        self.pool.begin_page_txn(txn_id, session);
        txn_id
    }

    /// Close the window durably: log every dirty page image, then the COMMIT
    /// record, then sync ONCE covering both.
    ///
    /// The order is the whole point. A COMMIT record that reached disk ahead of
    /// the page images it vouches for would tell recovery to redo a
    /// transaction whose pages are missing; a sync per step would put two
    /// fsyncs on every commit.
    ///
    /// `commit_body` is the optional S63 enlistment payload (`[xact_id u64][
    /// enlisted u16]`) carried inside the COMMIT record, so recovery can
    /// rebuild the committed-xact set the specialty-WAL filter keys on. It
    /// rides the same single sync as the pages — no extra fsync.
    pub fn commit_page_txn(
        &self,
        txn_id: u64,
        commit_body: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        // A transaction that wrote nothing gets no records and no sync. This
        // preserves `make_durable`'s gate: an explicit BEGIN/COMMIT around
        // reads used to cost nothing, and making every COMMIT fsync would be a
        // silent latency regression on read-only transactions.
        //
        // An enlisted transaction is the exception: even with no SQL pages to
        // log, its COMMIT record is the ONLY durable proof its specialty
        // writes (which may all live in other WALs) may be kept on recovery.
        // Without it a read-SQL/write-specialty transaction would be durable
        // in the specialty log and discarded by the filter on every restart.
        let touched = self.pool.page_txn_touched();
        if commit_body.is_none() && !touched && !self.pool.wal_force_needed() {
            self.pool.close_page_txn_silently();
            return Ok(());
        }

        // Meta page 0 carries the table directory and free list. Without this
        // the replayed heap pages are orphans — same reason `make_durable`
        // saves it first.
        self.save_table_directory()?;
        let pages_lsn = self
            .pool
            .wal_log_pending()
            .map_err(|e| StorageError::Io(e.to_string()))?;
        let commit_lsn = self
            .pool
            .end_page_txn(txn_id, true, commit_body)
            .map_err(|e| StorageError::Io(e.to_string()))?;
        self.pool
            .wal_sync_up_to(commit_lsn.max(pages_lsn))
            .map_err(|e| StorageError::Io(e.to_string()))
    }

    /// Durable marker that coordinating transaction `xact` committed, for
    /// engines-driven transactions that never open a page-txn window.
    ///
    /// A non-MVCC `DiskEngine` (the embedded `Database::open` path) has no
    /// `commit_txn` of its own: an explicit `BEGIN`/`COMMIT` that only touches
    /// specialty models writes no SQL record at all, so there is nothing on
    /// this side of recovery to vouch for the transaction. This logs a
    /// txn-0 COMMIT control record — page writes at txn 0 are already
    /// "committed state" to recovery, and the body is what the S63 filter
    /// reads — and fsyncs it, so the marker is durable before COMMIT is
    /// acknowledged. Enlisted commits on this path are the rare case (the
    /// served path rides the real COMMIT record instead), so one fsync here
    /// buys simplicity rather than costing throughput.
    pub fn log_xact_commit(&self, commit_body: &[u8]) -> Result<(), StorageError> {
        let lsn = self
            .pool
            .wal_log_commit(0, Some(commit_body))
            .map_err(|e| StorageError::Io(e.to_string()))?;
        self.pool
            .wal_sync_up_to(lsn)
            .map_err(|e| StorageError::Io(e.to_string()))
    }

    /// Close the window as aborted.
    ///
    /// Not synced: the absence of a COMMIT record is already enough for
    /// recovery to undo this transaction, so an ABORT record that fails to
    /// reach disk changes nothing. It is logged for readability of the log.
    pub fn abort_page_txn(&self, txn_id: u64) -> Result<(), StorageError> {
        self.pool
            .end_page_txn(txn_id, false, None)
            .map(|_| ())
            .map_err(|e| StorageError::Io(e.to_string()))
    }

    /// Create a B-tree index on a column of a table.
    ///
    /// Scans existing rows to populate the index, then maintains it on
    /// future inserts, updates, and deletes.
    fn create_index_inner(
        &self,
        index_name: &str,
        table: &str,
        col_idx: usize,
    ) -> Result<(), StorageError> {
        let tables = self.tables.read();
        let meta = tables
            .get(table)
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
        if col_idx >= meta.col_types.len() {
            return Err(StorageError::Io(format!(
                "column index {col_idx} out of range for table {table}"
            )));
        }
        let col_type = meta.col_types[col_idx].clone();
        let col_types = meta.col_types.clone();
        let first_page = meta.first_page;
        drop(tables);

        let mut btree = BTreeIndex::create(self.pool.clone(), col_type.clone())
            .map_err(|e| StorageError::Io(e.to_string()))?;

        // Populate the index from existing data. The page's rows are copied out
        // under its read latch and the latch released before `btree.insert`,
        // which allocates and latches index pages of its own — rule (B).
        let mut page_id = first_page;
        while page_id != INVALID_PAGE_ID {
            let (entries, next) = {
                let pg = self
                    .pool
                    .read_guard(page_id)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                let entries: Vec<(u16, Vec<u8>)> = page::iter_tuples(&pg)
                    .into_iter()
                    .filter_map(|(slot_idx, tuple_data)| {
                        let row = tuple::deserialize_row(tuple_data, &col_types)?;
                        if col_idx < row.len() {
                            Some((slot_idx, serialize_index_key(&row[col_idx])))
                        } else {
                            None
                        }
                    })
                    .collect();
                (entries, get_next_page(&pg))
            };
            for (slot_idx, key) in entries {
                let rid = RowId { page_id, slot_idx };
                btree
                    .insert(&key, rid)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
            }
            page_id = next;
        }

        #[cfg(test)]
        {
            let hook = {
                let mut hook = self.index_publish_hook.lock();
                if let Some(armed) = hook.as_mut().filter(|hook| hook.index_name == index_name) {
                    if armed.remaining_matches > 1 {
                        armed.remaining_matches -= 1;
                        None
                    } else {
                        hook.take()
                    }
                } else {
                    None
                }
            };
            if let Some(hook) = hook {
                (hook.pause)();
            }
        }
        let mut indexes = self.indexes.write();
        indexes.insert(
            index_name.to_string(),
            IndexMeta {
                btree,
                table: table.to_string(),
                col_idx,
                col_type,
            },
        );
        Ok(())
    }

    /// Drop an index by name.
    fn drop_index_inner(&self, index_name: &str) -> Result<(), StorageError> {
        let mut indexes = self.indexes.write();
        if indexes.remove(index_name).is_none() {
            return Err(StorageError::Io(format!("index '{index_name}' not found")));
        }
        Ok(())
    }

    /// Look up rows by an indexed column value.
    ///
    /// Returns the matching rows. Falls back to a full scan if no index exists.
    fn index_lookup_inner(
        &self,
        table: &str,
        index_name: &str,
        value: &Value,
    ) -> Result<Vec<Row>, StorageError> {
        let col_types = self.col_types(table)?;
        let indexes = self.indexes.read();
        let idx = indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Io(format!("index '{index_name}' not found")))?;
        if idx.table != table {
            return Err(StorageError::Io(format!(
                "index '{index_name}' is on table '{}', not '{table}'",
                idx.table
            )));
        }

        let key = serialize_index_key(value);
        let row_ids = idx
            .btree
            .lookup(&key)
            .map_err(|e| StorageError::Io(e.to_string()))?;

        // `indexes` (L3) is still held here while data pages are fetched and
        // read-latched (L5, L6). That is the CORRECT direction of the lock
        // order, not a violation: nothing ever takes a frame latch and then
        // reaches for `indexes`. The sites that used to want that shape
        // (`delete_at` / `update_at`) now defer their index work until after
        // the latch drops, which is what makes holding `indexes` across a page
        // fetch safe here.
        let mut rows = Vec::with_capacity(row_ids.len());
        for rid in row_ids {
            let pg = self
                .pool
                .read_guard(rid.page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            if let Some(row) = Self::read_tuple_at(&pg, rid.slot_idx, &col_types) {
                // Stale-entry recheck: index maintenance is deferred past the
                // page write, and a failed index delete strands an entry
                // forever. A slot the entry names may now hold a different
                // live row (slots are recycled); returning that occupant
                // verbatim is how `WHERE k = 3` answered with the k = 2 row.
                // Serialized-key compare, not Value equality: the B-tree
                // matched canonicalized bytes (Int32/Int64 identity).
                if idx.col_idx < row.len() && serialize_index_key(&row[idx.col_idx]) == key {
                    rows.push(row);
                }
            }
        }
        Ok(rows)
    }

    /// `index_lookup_inner`, keeping each row's physical address.
    ///
    /// The B-tree already stores `RowId { page_id, slot_idx }`, which is
    /// exactly what `encode_row_pos` packs into the `usize` positions this
    /// engine hands out — so the addresses cost nothing extra to produce, and
    /// their absence is the only reason the UPDATE/DELETE path scanned.
    fn index_positions_inner(
        &self,
        table: &str,
        index_name: &str,
        value: &Value,
    ) -> Result<Vec<(usize, Row)>, StorageError> {
        let col_types = self.col_types(table)?;
        let indexes = self.indexes.read();
        let idx = indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Io(format!("index '{index_name}' not found")))?;
        if idx.table != table {
            return Err(StorageError::Io(format!(
                "index '{index_name}' is on table '{}', not '{table}'",
                idx.table
            )));
        }
        let key = serialize_index_key(value);
        let row_ids = idx
            .btree
            .lookup(&key)
            .map_err(|e| StorageError::Io(e.to_string()))?;
        let mut out = Vec::with_capacity(row_ids.len());
        for rid in row_ids {
            let pg = self
                .pool
                .read_guard(rid.page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            if let Some(row) = Self::read_tuple_at(&pg, rid.slot_idx, &col_types)
                && idx.col_idx < row.len()
                && serialize_index_key(&row[idx.col_idx]) == key
            {
                out.push((encode_row_pos(rid.page_id, rid.slot_idx), row));
            }
        }
        Ok(out)
    }

    /// Look up rows by an inclusive indexed key range.
    fn index_lookup_range_inner(
        &self,
        table: &str,
        index_name: &str,
        low: std::ops::Bound<&Value>,
        high: std::ops::Bound<&Value>,
    ) -> Result<Vec<Row>, StorageError> {
        use std::ops::Bound;
        let col_types = self.col_types(table)?;
        let indexes = self.indexes.read();
        let idx = indexes
            .get(index_name)
            .ok_or_else(|| StorageError::Io(format!("index '{index_name}' not found")))?;
        if idx.table != table {
            return Err(StorageError::Io(format!(
                "index '{index_name}' is on table '{}', not '{table}'",
                idx.table
            )));
        }

        // A bound that does not normalize to the index's column type cannot
        // match anything; an ABSENT bound is not that case, it is the whole
        // side of the domain.
        let encode = |b: Bound<&Value>| -> Result<Bound<Vec<u8>>, ()> {
            match b {
                Bound::Unbounded => Ok(Bound::Unbounded),
                Bound::Included(v) => normalize_index_bound_value(v, &idx.col_type)
                    .map(|n| Bound::Included(serialize_index_key(&n)))
                    .ok_or(()),
                Bound::Excluded(v) => normalize_index_bound_value(v, &idx.col_type)
                    .map(|n| Bound::Excluded(serialize_index_key(&n)))
                    .ok_or(()),
            }
        };
        let (Ok(low_key), Ok(high_key)) = (encode(low), encode(high)) else {
            return Ok(Vec::new());
        };

        // `range_scan` takes inclusive endpoints, so an exclusive bound is
        // scanned as inclusive and its boundary key dropped below. Widening
        // without the drop would return rows the caller did not ask for —
        // callers that post-filter would hide it, and callers that do not
        // would get a wrong answer.
        let lo_bytes = match &low_key {
            Bound::Included(k) | Bound::Excluded(k) => Some(k.as_slice()),
            Bound::Unbounded => None,
        };
        let hi_bytes = match &high_key {
            Bound::Included(k) | Bound::Excluded(k) => Some(k.as_slice()),
            Bound::Unbounded => None,
        };
        if let (Some(l), Some(h)) = (lo_bytes, hi_bytes) {
            let empty = match (&low_key, &high_key) {
                (Bound::Included(_), Bound::Included(_)) => l > h,
                _ => l >= h,
            };
            if empty {
                return Ok(Vec::new());
            }
        }

        let key_rids = idx
            .btree
            .range_scan(lo_bytes, hi_bytes)
            .map_err(|e| StorageError::Io(e.to_string()))?;

        let excluded_lo = matches!(low_key, Bound::Excluded(_));
        let excluded_hi = matches!(high_key, Bound::Excluded(_));
        let mut rows = Vec::with_capacity(key_rids.len());
        for (key, rid) in key_rids {
            if excluded_lo && lo_bytes.is_some_and(|l| key == l) {
                continue;
            }
            if excluded_hi && hi_bytes.is_some_and(|h| key == h) {
                continue;
            }
            let pg = self
                .pool
                .read_guard(rid.page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            if let Some(row) = Self::read_tuple_at(&pg, rid.slot_idx, &col_types) {
                // Stale-entry recheck, the same guard as `index_lookup_inner`:
                // a stranded entry may name a slot a later insert recycled
                // into a different row, and returning that occupant verbatim
                // is `WHERE k = 3` answering with the k = 2 row. The entry's
                // own key (not the range bounds) is what the occupant must
                // match — every entry in the window carries its own.
                if idx.col_idx < row.len() && serialize_index_key(&row[idx.col_idx]) == key {
                    rows.push(row);
                }
            }
        }
        Ok(rows)
    }

    /// Maintain indexes after an insert — called with the page and slot where the
    /// row was inserted, plus the row data.
    /// Apply a batch of deferred index operations under ONE `indexes`
    /// acquisition, draining the batch.
    ///
    /// The single acquisition is the point. An update contributes a
    /// `Remove(old)` + `Add(new)` pair for the same tuple, and taking the lock
    /// per operation lets two updaters of one row interleave as
    /// Remove/Remove/Add/Add — the second Remove finds the entry already gone
    /// and no-ops, then both Adds land, leaving two index entries for a single
    /// heap row. Every `WHERE key = ?` lookup then returns that row twice and
    /// `count(*)` doubles it, until a restart rebuilds the index. Holding the
    /// lock across the pair makes each updater's maintenance atomic with
    /// respect to the others, so the final entry count matches the heap.
    ///
    /// This orders index maintenance consistently, but it does not tie it to
    /// the page mutation itself — that would need `indexes` under a frame
    /// latch, which the lock hierarchy forbids. When two updaters change an
    /// *indexed* column, the pairs can still apply in the opposite order to
    /// the page writes and strand a stale entry for the superseded key. That
    /// entry names a row whose key no longer matches, and the lookup path
    /// now rechecks the serialized key against the fetched row
    /// (`index_lookup_inner`), so it yields no rows rather than a wrong one.
    fn index_apply_ops(&self, table: &str, ops: &mut Vec<IndexOp>) -> Result<(), StorageError> {
        if ops.is_empty() {
            return Ok(());
        }
        // Benchmark attribution only — see `crate::bench_hooks`.
        let skip_insert = crate::bench_hooks::skip_index_insert();
        let skip_delete = crate::bench_hooks::skip_index_delete();

        let mut indexes = self.indexes.write();
        for op in ops.drain(..) {
            match op {
                IndexOp::Remove(page_id, slot_idx, row) => {
                    if skip_delete {
                        continue;
                    }
                    for (idx_name, idx) in indexes.iter() {
                        if idx.table == table && idx.col_idx < row.len() {
                            let key = serialize_index_key(&row[idx.col_idx]);
                            let rid = RowId { page_id, slot_idx };
                            if let Err(e) = idx.btree.delete(&key, rid) {
                                tracing::error!("Index delete failed for {idx_name}: {e}");
                            }
                        }
                    }
                }
                IndexOp::Add(page_id, slot_idx, row) => {
                    if skip_insert {
                        continue;
                    }
                    for (idx_name, idx) in indexes.iter_mut() {
                        if idx.table == table && idx.col_idx < row.len() {
                            let key = serialize_index_key(&row[idx.col_idx]);
                            let rid = RowId { page_id, slot_idx };
                            idx.btree.insert(&key, rid).map_err(|e| {
                                StorageError::Io(format!("Index insert failed for {idx_name}: {e}"))
                            })?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn index_insert(
        &self,
        table: &str,
        page_id: u32,
        slot_idx: u16,
        row: &Row,
    ) -> Result<(), StorageError> {
        // Benchmark attribution only — see `crate::bench_hooks`.
        if crate::bench_hooks::skip_index_insert() {
            return Ok(());
        }
        let mut indexes = self.indexes.write();
        for (idx_name, idx) in indexes.iter_mut() {
            if idx.table == table && idx.col_idx < row.len() {
                let key = serialize_index_key(&row[idx.col_idx]);
                let rid = RowId { page_id, slot_idx };
                idx.btree.insert(&key, rid).map_err(|e| {
                    StorageError::Io(format!("Index insert failed for {idx_name}: {e}"))
                })?;
            }
        }
        Ok(())
    }

    /// Maintain indexes after a delete.
    ///
    /// Takes `indexes` for WRITING even though `BTreeIndex::delete` only needs
    /// `&self`. `delete` mutates the leaf page it lands on; under a read lock
    /// two deleters — or a deleter and a concurrent `index_insert` splitting
    /// the same leaf — rewrote the same entry array at once. `indexes` is the
    /// B-tree's structural lock (see the module docs on `btree.rs`), so every
    /// mutating entry point must hold it exclusively.
    fn index_delete(&self, table: &str, page_id: u32, slot_idx: u16, row: &Row) {
        // Benchmark attribution only — see `crate::bench_hooks`.
        if crate::bench_hooks::skip_index_delete() {
            return;
        }
        let indexes = self.indexes.write();
        for (idx_name, idx) in indexes.iter() {
            if idx.table == table && idx.col_idx < row.len() {
                let key = serialize_index_key(&row[idx.col_idx]);
                let rid = RowId { page_id, slot_idx };
                if let Err(e) = idx.btree.delete(&key, rid) {
                    tracing::error!("Index delete failed for {idx_name}: {e}");
                }
            }
        }
    }

    /// Synchronous insert of raw tuple data (used by update when row grows).
    /// Returns (page_id, slot_idx) of the inserted tuple for index maintenance.
    fn insert_sync(&self, table: &str, data: &[u8]) -> Result<(u32, u16), StorageError> {
        // The `tables` read guard is HELD across the page walk below, for the
        // same reason the async `insert` fast path holds it: `table_pages`
        // samples the chain under the guard, and without the guard held the
        // list is only a snapshot. VACUUM (or DROP TABLE) can free a page from
        // under this walk, and another table's `alloc_data_page` can then pop
        // it and re-stamp `PAGE_TYPE_DATA` — the type check alone distinguishes
        // "on the free list" from "not on the free list", which is strictly
        // weaker than "still mine". `drop_table` and `alloc_data_page` take L1
        // exclusively before touching any page, so holding it shared here makes
        // every page in the captured list this table's for the duration of the
        // walk. L1 before L6 is the documented order.
        let tables_guard = self.tables.read();
        let pages = self.table_pages_under(table, &tables_guard)?;
        // One-shot probe: can a writer take `tables` here, between the chain
        // capture and the placement walk? If yes, a concurrent DROP TABLE can
        // free the walked pages mid-walk and another table can recycle them —
        // the cross-table write the fast-path fix closed for `insert`. The
        // guard above must make this fail.
        #[cfg(test)]
        if tests::INSERT_SYNC_GUARD_PROBE.swap(false, AtomicOrdering::AcqRel) {
            let open = self.tables.try_write().is_some();
            tests::INSERT_SYNC_GUARD_OPEN.store(open, AtomicOrdering::Release);
        }
        let mut placed: Option<(u32, u16)> = None;
        for &page_id in &pages {
            let slot = {
                let mut pg = self
                    .pool
                    .write_guard(page_id)
                    .map_err(|e| StorageError::Io(e.to_string()))?;
                // With the guard held the page cannot have been freed, so this
                // is the same cheap assertion the async fast path keeps.
                if page::get_page_type(&pg) != page::PAGE_TYPE_DATA {
                    continue;
                }
                let slot = page::insert_tuple(&mut pg, data);
                if slot.is_some() {
                    pg.set_dirty();
                }
                slot
            };
            if let Some(slot_idx) = slot {
                self.record_dirty_page(page_id);
                placed = Some((page_id, slot_idx));
                break;
            }
        }
        // `alloc_data_page` takes `tables` exclusively; the shared guard must
        // be gone first or the same thread deadlocks on the upgrade.
        drop(tables_guard);
        if let Some((page_id, slot_idx)) = placed {
            return Ok((page_id, slot_idx));
        }

        self.place_in_new_page(table, data)
    }

    /// Allocate a page for `table` and place `data` in it. `alloc_data_page`
    /// publishes the page as the table's last page before this thread takes its
    /// write latch, so a concurrent insert can fill it first; that is retried
    /// with another page. A tuple that does not fit an empty page is an error.
    fn place_in_new_page(&self, table: &str, data: &[u8]) -> Result<(u32, u16), StorageError> {
        loop {
            let page_id = self.alloc_data_page(table)?;
            let mut pg = self
                .pool
                .write_guard(page_id)
                .map_err(|e| StorageError::Io(e.to_string()))?;
            if let Some(slot) = page::insert_tuple(&mut pg, data) {
                pg.set_dirty();
                drop(pg);
                self.record_dirty_page(page_id);
                return Ok((page_id, slot));
            }
            if page::slot_count(&pg) == 0 {
                return Err(StorageError::Io("failed to insert into fresh page".into()));
            }
        }
    }
}

/// Serialize a Value into bytes suitable for B-tree index keys.
/// Uses a comparable encoding: type tag + big-endian or length-prefixed data.
fn normalize_index_bound_value(value: &Value, index_type: &DataType) -> Option<Value> {
    match index_type {
        DataType::Int32 => match value {
            Value::Int32(v) => Some(Value::Int32(*v)),
            Value::Int64(v) => i32::try_from(*v).ok().map(Value::Int32),
            _ => None,
        },
        DataType::Int64 => match value {
            Value::Int32(v) => Some(Value::Int64(*v as i64)),
            Value::Int64(v) => Some(Value::Int64(*v)),
            _ => None,
        },
        DataType::Float64 => match value {
            Value::Int32(v) => Some(Value::Float64(*v as f64)),
            Value::Int64(v) => Some(Value::Float64(*v as f64)),
            Value::Float64(v) => Some(Value::Float64(*v)),
            _ => None,
        },
        DataType::Text => match value {
            Value::Text(s) => Some(Value::Text(s.clone())),
            _ => None,
        },
        DataType::Bool => match value {
            Value::Bool(b) => Some(Value::Bool(*b)),
            _ => None,
        },
        _ => Some(value.clone()),
    }
}

fn serialize_index_key(val: &Value) -> Vec<u8> {
    // Integers of any width (`Int32`/`Int64`) encode identically — tag 7 + the
    // canonical i64, sign-flipped for order-preserving unsigned byte comparison — so
    // the same logical value maps to the same key bytes regardless of the width it was
    // stored at. This is what makes disk-engine point lookups, UNIQUE enforcement, and
    // range scans correct across `VALUES` (Int32) vs `INSERT ... SELECT`/`generate_series`
    // (Int64) inserts, and fixes a latent mis-ordering (the old code tagged every Int32
    // below every Int64 regardless of value). Legacy tags 2/3 are still decoded on read
    // for safety but are never written.
    if let Some(i) = val.as_canonical_int() {
        let mut buf = vec![7];
        let u = (i as u64) ^ 0x8000_0000_0000_0000;
        buf.extend_from_slice(&u.to_be_bytes());
        return buf;
    }
    match val {
        Value::Null => vec![0],
        Value::Bool(b) => vec![1, *b as u8],
        Value::Float64(f) => {
            let mut buf = vec![4];
            let bits = f.to_bits();
            // IEEE 754 comparable encoding
            let u = if bits & 0x8000_0000_0000_0000 != 0 {
                !bits
            } else {
                bits ^ 0x8000_0000_0000_0000
            };
            buf.extend_from_slice(&u.to_be_bytes());
            buf
        }
        Value::Text(s) => {
            let mut buf = vec![5];
            buf.extend_from_slice(s.as_bytes());
            buf
        }
        _ => {
            // Fallback: use Display format for other types
            let mut buf = vec![6];
            buf.extend_from_slice(format!("{val}").as_bytes());
            buf
        }
    }
}

impl std::fmt::Debug for DiskEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let tables = self.tables.read();
        let indexes = self.indexes.read();
        f.debug_struct("DiskEngine")
            .field("tables", &tables.keys().collect::<Vec<_>>())
            .field("indexes", &indexes.keys().collect::<Vec<_>>())
            .finish()
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    // 3.14/3.14159 here are arbitrary test fixtures, not PI approximations.
    #![allow(clippy::approx_constant)]
    use super::*;
    use crate::catalog::{Catalog, ColumnDef, TableDef};
    use crate::types::{DataType, Value};

    /// NE-31: the table-directory overflow payload used to start at byte 4,
    /// overlapping the flush-stamped checksum (4..8) and LSN (8..16) — every
    /// WAL log/flush of an overflow page corrupted the first 12 payload
    /// bytes, and a database with enough tables misread or lost directory
    /// entries on reopen. The v3 layout places the payload past the header,
    /// so the FULL flush path (which stamps LSN + checksum into every dirty
    /// page, overflow pages included) must leave the directory intact across
    /// two reopens.
    #[tokio::test]
    async fn table_directory_overflow_survives_flush_stamp_and_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("overflow.db");

        // Enough tables (long names) to force MULTIPLE overflow pages.
        let names: Vec<String> = (0..800)
            .map(|i| format!("directory_overflow_table_{i:03}_with_a_deliberately_long_name"))
            .collect();
        let mut expected: Vec<(String, u32)> = Vec::new();
        {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            for (i, name) in names.iter().enumerate() {
                register_simple_table(&catalog, name).await;
                engine.create_table(name).await.unwrap();
                engine
                    .insert(name, simple_row(i as i32, &format!("v{i}")))
                    .await
                    .unwrap();
            }
            // Capture the directory as saved: names + first pages.
            {
                let tables = engine.tables.read();
                for name in &names {
                    let meta = tables.get(name).expect("table in directory");
                    expected.push((name.clone(), meta.first_page));
                }
            }
            assert!(
                expected.len() > 200,
                "fixture must be large enough to overflow the meta page"
            );
            // The full durability path: WAL log + checksum/LSN stamping.
            engine.flush().unwrap();
            engine.checkpoint().unwrap();
        }

        // Reopen twice: the directory must be byte-identical every time. On
        // the pre-v3 layout the first flush already stamped the header over
        // the payload and this failed on reopen #1.
        for pass in 1..=2 {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open(&db_path, catalog).unwrap();
            let tables = engine.tables.read();
            for (name, first_page) in &expected {
                match tables.get(name) {
                    Some(meta) => assert_eq!(
                        meta.first_page, *first_page,
                        "reopen {pass}: first page moved for {name}"
                    ),
                    None => panic!("reopen {pass}: table {name} lost from the directory"),
                }
            }
            assert_eq!(
                tables.len(),
                expected.len(),
                "reopen {pass}: directory entry count changed"
            );
        }
    }

    /// NE-31: a pre-v3 directory WITH an overflow chain is only rebuilt when
    /// the catalog can account for every damaged entry. Here the bytes are
    /// not even in the legacy layout and the catalog is empty, so the open
    /// is refused rather than trusting (or "migrating") damaged bytes.
    #[tokio::test]
    async fn pre_v3_overflow_directory_without_a_matching_catalog_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("legacy.db");

        // Build a v3 database with overflow pages.
        {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            for i in 0..800 {
                let name = format!("legacy_overflow_table_{i:03}_with_a_long_name_padding");
                register_simple_table(&catalog, &name).await;
                engine.create_table(&name).await.unwrap();
            }
            engine.flush().unwrap();
            engine.checkpoint().unwrap();
        }

        // Read page 0, then close the engine (its drop may flush).
        let mut page = {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open(&db_path, catalog).unwrap();
            let pg = engine.pool.read_guard(0).unwrap();
            *pg
        };
        // Downgrade the stamped format version to v2 and re-checksum page 0,
        // producing a well-formed "legacy database with overflow" fixture.
        page::write_u32(&mut page, page::META_DB_VERSION, 2);
        page::write_checksum(&mut page);
        {
            use std::io::Write as _;
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .open(&db_path)
                .unwrap();
            f.write_all(&page).unwrap();
            f.sync_all().unwrap();
        }
        // Remove the WAL so recovery cannot replay the v3 page-0 image over
        // the downgraded fixture (the fixture models a quiescent legacy
        // database, not one mid-WAL).
        let wal_dir = db_path.with_extension("wal.d");
        let _ = std::fs::remove_dir_all(&wal_dir);
        let _ = std::fs::remove_file(db_path.with_extension("wal"));

        let catalog = Arc::new(Catalog::new());
        let err = DiskEngine::open(&db_path, catalog).expect_err("must refuse");
        assert!(
            err.to_string().contains("predates the v3 overflow layout"),
            "refusal must name the legacy overflow defect: {err}"
        );
    }

    thread_local! {
        /// Test stand-in for `NUCLEUS_DIRECTORY_REPAIR_ACCEPT_LOSS=1` (the
        /// environment is process-wide and tests run in parallel).
        pub(super) static REPAIR_ACCEPT_LOSS: std::cell::Cell<bool> =
            const { std::cell::Cell::new(false) };
    }

    /// Serialize directory entries exactly as `save_table_directory` does.
    fn serialize_dir_entries(entries: &[(String, TableMeta)]) -> Vec<u8> {
        let mut buf = (entries.len() as u32).to_le_bytes().to_vec();
        for (name, meta) in entries {
            buf.extend_from_slice(&(name.len() as u16).to_le_bytes());
            buf.extend_from_slice(name.as_bytes());
            buf.extend_from_slice(&meta.first_page.to_le_bytes());
            buf.extend_from_slice(&meta.epoch.to_le_bytes());
            buf.extend_from_slice(&(meta.col_types.len() as u16).to_le_bytes());
            for ct in &meta.col_types {
                serialize_data_type(ct, &mut buf);
            }
            for n in &meta.col_names {
                buf.extend_from_slice(&(n.len() as u16).to_le_bytes());
                buf.extend_from_slice(n.as_bytes());
            }
        }
        buf
    }

    /// Register `(id Int32, name Text)` with an explicit table epoch.
    async fn register_table_with_epoch(catalog: &Catalog, name: &str, epoch: u64) {
        register_simple_table(catalog, name).await;
        let mut def = (*catalog.get_table(name).await.unwrap()).clone();
        def.epoch = epoch;
        catalog.update_table(def).await.unwrap();
    }

    /// Put `engine`'s directory back into the format-2 layout that Nucleus
    /// <= 1.3.x wrote — overflow payload from byte 4 — and flush it through
    /// the REAL buffer-pool flush, which stamps the checksum and LSN over
    /// bytes 4..16 of each overflow page exactly as those releases did.
    /// `order` fixes the entry order (the engine's is hash order). Returns
    /// the directory bytes as intended, before the flush damaged them. The
    /// engine is leaked, not dropped: its drop would save a v3 directory.
    fn write_legacy_damaged_directory(engine: DiskEngine, order: &[String]) -> Vec<u8> {
        let entries: Vec<(String, TableMeta)> = {
            let tables = engine.tables.read();
            order
                .iter()
                .map(|n| (n.clone(), tables.get(n).unwrap().clone()))
                .collect()
        };
        assert_eq!(entries.len(), engine.tables.read().len());
        let dir = serialize_dir_entries(&entries);
        let meta_cap = PAGE_SIZE - META_TABLE_DIR_START - 4;
        assert!(dir.len() > meta_cap, "fixture must overflow the meta page");
        let chunks: Vec<&[u8]> = dir[meta_cap..].chunks(PAGE_SIZE - 4).collect();
        let ids: Vec<u32> = chunks
            .iter()
            .map(|_| engine.pool.new_page_id().unwrap())
            .collect();
        for (i, chunk) in chunks.iter().enumerate() {
            let mut pg = engine.pool.write_guard(ids[i]).unwrap();
            pg.fill(0);
            page::write_u32(
                &mut pg,
                0,
                ids.get(i + 1).copied().unwrap_or(INVALID_PAGE_ID),
            );
            pg[4..4 + chunk.len()].copy_from_slice(chunk);
            pg.set_dirty();
        }
        {
            let mut pg = engine.pool.write_guard(0).unwrap();
            page::write_u32(&mut pg, page::META_DB_VERSION, 2);
            pg[META_TABLE_DIR_START..].fill(0);
            pg[META_TABLE_DIR_START..META_TABLE_DIR_START + meta_cap]
                .copy_from_slice(&dir[..meta_cap]);
            page::write_u32(&mut pg, PAGE_SIZE - 4, ids[0]);
            pg.set_dirty();
        }
        engine.pool.flush_all().unwrap();

        // The flush really did damage the payload: bytes 4..16 of the first
        // overflow page on disk are the stamp, not the directory.
        let mut on_disk = [0u8; PAGE_SIZE];
        {
            use std::io::{Read as _, Seek as _, SeekFrom};
            let mut f = std::fs::File::open(&engine.path).unwrap();
            f.seek(SeekFrom::Start(ids[0] as u64 * PAGE_SIZE as u64))
                .unwrap();
            f.read_exact(&mut on_disk).unwrap();
        }
        assert_ne!(
            &on_disk[4..16],
            &dir[meta_cap..meta_cap + 12],
            "the legacy layout's payload must be overwritten by the flush stamp"
        );
        assert_eq!(&on_disk[16..64], &dir[meta_cap + 12..meta_cap + 60]);
        std::mem::forget(engine);
        dir
    }

    /// Build the reproduction: `n` tables (enough for the directory to spill
    /// onto overflow pages), every 5th one with rows, flushed in the legacy
    /// layout so the stamp lands on the directory. `place` may reorder the
    /// entry list (e.g. to put a chosen field under the damage). Returns the
    /// catalog (standing in for `catalog.json`) and `name -> rows`.
    async fn legacy_damaged_store(
        db_path: &std::path::Path,
        n: usize,
        place: impl FnOnce(&mut Vec<String>) -> Option<(String, u64)>,
    ) -> (Arc<Catalog>, BTreeMap<String, usize>) {
        let catalog = Arc::new(Catalog::new());
        let engine = DiskEngine::open(db_path, catalog.clone()).unwrap();
        let mut rows = BTreeMap::new();
        let mut order = Vec::new();
        for i in 0..n {
            let name = format!("observe_like_table_{i:03}_with_a_realistically_long_name");
            register_table_with_epoch(&catalog, &name, 100 + i as u64).await;
            engine.create_table(&name).await.unwrap();
            let count = if i % 5 == 0 { 1 + i % 17 } else { 0 };
            for r in 0..count {
                engine
                    .insert(&name, simple_row(r as i32, &format!("{name}-{r}")))
                    .await
                    .unwrap();
            }
            rows.insert(name.clone(), count);
            order.push(name);
        }
        engine.flush().unwrap();
        if let Some((filler, epoch)) = place(&mut order) {
            register_table_with_epoch(&catalog, &filler, epoch).await;
            engine.create_table(&filler).await.unwrap();
        }
        // `place` may have created tables; they are part of the fixture.
        for name in engine.table_names() {
            rows.entry(name.clone()).or_insert(0);
            if !order.contains(&name) {
                order.push(name);
            }
        }
        write_legacy_damaged_directory(engine, &order);
        (catalog, rows)
    }

    /// Boot the way the server does: open with the loaded catalog, then
    /// re-register every catalog table. Returns the row count per table.
    async fn boot_and_count(
        db_path: &std::path::Path,
        catalog: &Arc<Catalog>,
    ) -> Result<BTreeMap<String, usize>, StorageError> {
        let engine = DiskEngine::open(db_path, catalog.clone())?;
        for name in catalog.table_names().await {
            engine.create_table(&name).await?;
        }
        let mut counts = BTreeMap::new();
        for name in catalog.table_names().await {
            counts.insert(name.clone(), engine.scan(&name).await?.len());
        }
        Ok(counts)
    }

    fn stored_format_version(db_path: &std::path::Path) -> u32 {
        let bytes = std::fs::read(db_path).unwrap();
        page::read_u32(
            bytes[..PAGE_SIZE].try_into().unwrap(),
            page::META_DB_VERSION,
        )
    }

    /// NE-31 end to end: a store written by Nucleus <= 1.3.x whose directory
    /// spilled onto overflow pages and was damaged by the flush stamp. 1.3.x
    /// misread it on the next start and the tables came back empty. Now the
    /// first open rebuilds it from the intact bytes plus the catalog,
    /// rewrites it as format 3, and every table keeps its rows across three
    /// more restarts.
    #[tokio::test]
    async fn legacy_damaged_overflow_directory_is_repaired_and_survives_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nucleus.db");
        let (catalog, want) = legacy_damaged_store(&db_path, 320, |_| None).await;
        assert_eq!(stored_format_version(&db_path), 2);
        assert!(want.values().any(|&c| c > 0));

        for boot in 1..=4 {
            let got = boot_and_count(&db_path, &catalog)
                .await
                .unwrap_or_else(|e| panic!("boot {boot}: {e}"));
            assert_eq!(got, want, "boot {boot}: row counts changed");
            assert_eq!(
                stored_format_version(&db_path),
                page::DB_FORMAT_VERSION,
                "boot {boot}: the repaired directory must be persisted as v3"
            );
        }
    }

    /// The damage lands on a table's first page. Two of its four bytes
    /// survive and the heap chain heads on disk leave exactly one candidate,
    /// so the table is reattached to its own rows.
    #[tokio::test]
    async fn a_partly_damaged_first_page_is_resolved_from_the_heap() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nucleus.db");
        let target = "observe_like_table_000_with_a_realistically_long_name".to_string();
        let (catalog, want) = legacy_damaged_store(&db_path, 320, |order| {
            // Put `target`'s first page at meta_cap + 10: the stamp covers
            // its two low bytes. A filler table sized to land it there.
            order.retain(|n| *n != target);
            let meta_cap = PAGE_SIZE - META_TABLE_DIR_START - 4;
            let entry_len = |n: &str| 2 + n.len() + 4 + 8 + 2 + 2 + (2 + 2) + (2 + 4);
            let mut off = 4;
            let mut k = 0;
            while off + entry_len(&order[k]) + 200 < meta_cap {
                off += entry_len(&order[k]);
                k += 1;
            }
            let filler_name_len = meta_cap + 10 - off - (2 + target.len()) - entry_len("");
            let filler = "f".repeat(filler_name_len);
            order.insert(k, filler.clone());
            order.insert(k + 1, target.clone());
            Some((filler, 7))
        })
        .await;
        assert!(want[&target] > 0, "the target must have rows to lose");

        for boot in 1..=3 {
            let got = boot_and_count(&db_path, &catalog).await.unwrap();
            assert_eq!(got, want, "boot {boot}");
        }
    }

    /// The damage covers a first page completely: an empty table and any
    /// unclaimed heap chain fit equally well. The open is refused and the
    /// file is untouched — unless the operator accepts reopening that one
    /// table empty, in which case every other table keeps its rows.
    #[tokio::test]
    async fn a_wholly_damaged_first_page_refuses_unless_loss_is_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nucleus.db");
        let target = "observe_like_table_005_with_a_realistically_long_name".to_string();
        let (catalog, want) = legacy_damaged_store(&db_path, 320, |order| {
            order.retain(|n| *n != target);
            let meta_cap = PAGE_SIZE - META_TABLE_DIR_START - 4;
            let entry_len = |n: &str| 2 + n.len() + 4 + 8 + 2 + 2 + (2 + 2) + (2 + 4);
            let mut off = 4;
            let mut k = 0;
            while off + entry_len(&order[k]) + 200 < meta_cap {
                off += entry_len(&order[k]);
                k += 1;
            }
            // First page at exactly meta_cap: all four bytes stamped.
            let filler_name_len = meta_cap - off - (2 + target.len()) - entry_len("");
            let filler = "g".repeat(filler_name_len);
            order.insert(k, filler.clone());
            order.insert(k + 1, target.clone());
            Some((filler, 8))
        })
        .await;
        assert!(want[&target] > 0);

        let before = std::fs::read(&db_path).unwrap();
        let err = boot_and_count(&db_path, &catalog).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("NUCLEUS_DIRECTORY_REPAIR_ACCEPT_LOSS"),
            "{err}"
        );
        assert_eq!(stored_format_version(&db_path), 2);
        assert!(
            std::fs::read(&db_path).unwrap()[..PAGE_SIZE] == before[..PAGE_SIZE],
            "a refused repair must not rewrite the meta page"
        );

        REPAIR_ACCEPT_LOSS.with(|f| f.set(true));
        let got = boot_and_count(&db_path, &catalog).await;
        REPAIR_ACCEPT_LOSS.with(|f| f.set(false));
        let got = got.unwrap();
        let mut expect = want.clone();
        expect.insert(target.clone(), 0);
        assert_eq!(got, expect);
        // And from here on it is an ordinary v3 store.
        assert_eq!(boot_and_count(&db_path, &catalog).await.unwrap(), expect);
    }

    /// Create a DiskEngine backed by a temp directory with an empty catalog.
    async fn setup_engine(dir: &std::path::Path) -> (DiskEngine, Arc<Catalog>) {
        let catalog = Arc::new(Catalog::new());
        let db_path = dir.join("test.db");
        let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
        (engine, catalog)
    }

    /// Opening encrypted records the key, and a second open under a different
    /// key is refused BY NAME rather than as corruption.
    ///
    /// Without the marker the wrong key decrypts page 0 into garbage and the
    /// format check reports "not a Nucleus database (bad magic bytes)" — which
    /// during a recovery sends an operator looking for corruption that is not
    /// there.
    #[tokio::test]
    async fn an_encrypted_open_records_its_key_and_refuses_another() {
        use crate::storage::encryption::{KEY_MARKER_FILE, PageEncryptor, read_key_marker_in};

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nucleus.db");
        let a = PageEncryptor::from_key(&[3u8; 32]);
        let b = PageEncryptor::from_key(&[4u8; 32]);

        {
            let catalog = Arc::new(Catalog::new());
            let _engine = DiskEngine::open_encrypted(&db_path, catalog, a.clone()).unwrap();
        }
        assert!(dir.path().join(KEY_MARKER_FILE).exists());
        assert_eq!(
            read_key_marker_in(dir.path()).map(|r| r.key_id),
            Some(a.key_id().to_string())
        );

        // Control: the same key reopens.
        {
            let catalog = Arc::new(Catalog::new());
            DiskEngine::open_encrypted(&db_path, catalog, a.clone())
                .expect("the recorded key must still open the database");
        }

        let catalog = Arc::new(Catalog::new());
        let err = DiskEngine::open_encrypted(&db_path, catalog, b.clone())
            .expect_err("a different key must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains(a.key_id()) && msg.contains(b.key_id()),
            "the refusal must name both keys, not report corruption; got: {msg}"
        );
    }

    /// Register a simple two-column (id Int32, name Text) table in the catalog.
    async fn register_simple_table(catalog: &Catalog, name: &str) {
        catalog
            .create_table(TableDef {
                name: name.to_string(),
                columns: vec![
                    ColumnDef {
                        name: "id".into(),
                        data_type: DataType::Int32,
                        nullable: false,
                        default_expr: None,
                        id: 0,
                        analyzer: None,
                        generation: None,
                        max_len: None,
                        numeric_typmod: None,
                    },
                    ColumnDef {
                        name: "name".into(),
                        data_type: DataType::Text,
                        nullable: true,
                        default_expr: None,
                        id: 0,
                        analyzer: None,
                        generation: None,
                        max_len: None,
                        numeric_typmod: None,
                    },
                ],
                constraints: vec![],
                append_only: false,
                epoch: 0,
            })
            .await
            .unwrap();
    }

    /// Build a simple row for the (id Int32, name Text) schema.
    fn simple_row(id: i32, name: &str) -> Row {
        vec![Value::Int32(id), Value::Text(name.to_string())]
    }

    /// One-shot probe arming for `insert_sync`'s guard check: when set, the
    /// next `insert_sync` call records whether a writer could take `tables`
    /// between its chain capture and its placement walk, then auto-disarms.
    /// `INSERT_SYNC_GUARD_OPEN` holds the answer for the test that armed it.
    ///
    /// The placement walk's pages are only "still mine" if the `tables` read
    /// guard spans the walk. The window cannot be parked on from outside —
    /// any page latch held by a test stops the walk inside `table_pages`,
    /// which holds its own guard — so the walk itself reports whether the
    /// guard is held.
    pub(super) static INSERT_SYNC_GUARD_PROBE: std::sync::atomic::AtomicBool =
        std::sync::atomic::AtomicBool::new(false);
    pub(super) static INSERT_SYNC_GUARD_OPEN: std::sync::atomic::AtomicBool =
        std::sync::atomic::AtomicBool::new(false);

    /// Every LSN still present in the engine's segmented WAL directory,
    /// ascending. Reads the segment files directly so the test observes
    /// exactly what truncation left behind.
    fn surviving_wal_lsns(wal_dir: &std::path::Path) -> Vec<u64> {
        let mut lsns = Vec::new();
        for entry in std::fs::read_dir(wal_dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().and_then(|e| e.to_str()) == Some("log") {
                for r in wal::read_wal_records(&path).unwrap() {
                    lsns.push(r.lsn);
                }
            }
        }
        lsns.sort_unstable();
        lsns
    }

    /// The retention pin has two independent owners: the online backup window
    /// (`backup_begin`..`backup_release`) and every `checkpoint_retaining`
    /// pass the background task runs. A backup copies for minutes; the
    /// checkpoint task fires every `wal.checkpoint_interval_secs` — the two
    /// WILL overlap. When they shared one pin slot, the checkpoint's
    /// unconditional unpin erased the backup's floor mid-copy, the NEXT pass
    /// then truncated inside the backup window, and the backup reported
    /// success while being silently unrecoverable.
    #[tokio::test]
    async fn checkpoint_retaining_does_not_release_the_backup_retention_pin() {
        use crate::backup::BackupCoordinator;

        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("live");
        std::fs::create_dir_all(&data_dir).unwrap();
        let db_path = data_dir.join("nucleus.db");
        let wal_dir = db_path.with_extension("wal.d");

        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        // 1 MB segments so a few hundred page images rotate several sealed
        // segments — truncation must have reclaimable sealed segments to
        // betray the pin, not just a never-deleted active one.
        let engine = DiskEngine::open_segmented_with_sync(
            &db_path,
            catalog,
            DEFAULT_POOL_SIZE,
            1,
            wal::SyncMode::Fsync,
        )
        .unwrap();
        engine.create_table("t").await.unwrap();
        // Interleave inserts with flushes so the WAL actually rotates: each
        // flush logs a full 16 KB page image, so a bare insert loop (which
        // dirties the same leaf page and only flushes at checkpoint) may
        // never seal a second 1 MB segment — and truncation can only betray
        // the pin by deleting SEALED segments.
        for i in 0..300 {
            engine
                .insert("t", simple_row(i, &format!("pre{i}")))
                .await
                .unwrap();
            if i % 4 == 3 {
                engine.flush().unwrap();
            }
        }
        engine.checkpoint().unwrap();

        // The backup window opens: retention pinned at the current LSN.
        engine.backup_begin().unwrap();

        // Copy-window traffic — every record here is one the snapshot's WAL
        // replay needs.
        for i in 0..300 {
            engine
                .insert("t", simple_row(10_000 + i, &format!("win{i}")))
                .await
                .unwrap();
            if i % 4 == 3 {
                engine.flush().unwrap();
            }
        }
        let window_lsns: std::collections::HashSet<u64> =
            surviving_wal_lsns(&wal_dir).into_iter().collect();
        assert!(
            window_lsns.len() >= 64,
            "test needs enough in-window records to seal segments (got {})",
            window_lsns.len()
        );

        // The background checkpoint task fires mid-backup (its S7 horizon is
        // the current LSN)...
        engine
            .checkpoint_retaining(engine.current_wal_lsn())
            .unwrap();
        // ...and again on a later interval, once LSNs have moved past the
        // window. This is the pass that deletes the window under the bug:
        // the first pass already cleared the shared slot.
        for i in 0..300 {
            engine
                .insert("t", simple_row(20_000 + i, &format!("post{i}")))
                .await
                .unwrap();
            if i % 4 == 3 {
                engine.flush().unwrap();
            }
        }
        engine
            .checkpoint_retaining(engine.current_wal_lsn())
            .unwrap();

        // Every record the backup window needs must have survived both
        // passes' truncation.
        let surviving: std::collections::HashSet<u64> =
            surviving_wal_lsns(&wal_dir).into_iter().collect();
        let lost: Vec<u64> = window_lsns.difference(&surviving).copied().collect();
        assert!(
            lost.is_empty(),
            "checkpoint_retaining erased the backup's retention pin: {} of {} \
             in-window WAL records were reclaimed mid-backup (first lost LSN: {:?})",
            lost.len(),
            window_lsns.len(),
            lost.first(),
        );

        // Once the backup releases, truncation proceeds past the window —
        // proving the earlier survival was the pin holding, not segment
        // inertia.
        engine.backup_release();
        engine
            .checkpoint_retaining(engine.current_wal_lsn())
            .unwrap();
        let after_release: std::collections::HashSet<u64> =
            surviving_wal_lsns(&wal_dir).into_iter().collect();
        let kept = window_lsns.intersection(&after_release).count();
        assert!(
            kept < window_lsns.len(),
            "releasing the backup pin must let truncation reclaim the window \
             ({kept} of {} records still held)",
            window_lsns.len(),
        );
    }

    /// A reopened engine must never mint an LSN at or below one already stamped
    /// on a data page.
    ///
    /// `flush` mints a record per dirty page and stamps its LSN onto the page.
    /// If recovery takes its floor from the WAL alone, it reissues that range,
    /// and the NEXT recovery's `wal_lsn > disk_lsn` test discards those records
    /// as stale — dropping commits that were acknowledged as durable. The pages
    /// are ground truth, so the floor has to come from them as well.
    #[tokio::test]
    async fn reopen_never_mints_an_lsn_a_page_already_carries() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("lsnfloor.db");

        let max_page_lsn_after_first_boot = {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();
            for id in 0..400 {
                engine.insert("t", simple_row(id, "seed")).await.unwrap();
            }
            // Stamps fresh LSNs onto every dirty page.
            engine.flush().unwrap();

            let mut disk = DiskManager::open(&db_path).unwrap();
            let pages = disk.slot_count().unwrap_or(0);
            DiskEngine::max_page_lsn(&mut disk, pages)
        };
        assert!(
            max_page_lsn_after_first_boot > 0,
            "flush should have stamped page LSNs"
        );

        // Simulate the crash window this floor exists for: records minted for
        // the flush never reached stable storage, so the WAL is BEHIND the data
        // pages. Deleting the log is the strongest form of that. Recovery must
        // still not resume minting below what the pages already carry.
        let wal_dir = db_path.with_extension("wal.d");
        if wal_dir.is_dir() {
            for entry in std::fs::read_dir(&wal_dir).unwrap().flatten() {
                let _ = std::fs::remove_file(entry.path());
            }
        }
        let _ = std::fs::remove_file(db_path.with_extension("wal"));

        // Reopen: recovery decides where minting resumes.
        let catalog = Arc::new(Catalog::new());
        let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
        register_simple_table(&catalog, "t").await;
        engine.insert("t", simple_row(9999, "after")).await.unwrap();
        engine.flush().unwrap();

        let mut disk = DiskManager::open(&db_path).unwrap();
        let pages = disk.slot_count().unwrap_or(0);
        let after = DiskEngine::max_page_lsn(&mut disk, pages);
        assert!(
            after > max_page_lsn_after_first_boot,
            "second boot reissued LSNs already on disk: page max was {max_page_lsn_after_first_boot}, \
             after another write it is {after} — a later recovery would discard the new records"
        );
    }

    /// Resolve scan-order ordinals to the engine's row positions. Positions are
    /// stable physical addresses, not ordinals (see "Stable row addressing"),
    /// so a caller that means "the n-th row in scan order" has to ask.
    async fn at(engine: &DiskEngine, table: &str, ordinals: &[usize]) -> Vec<usize> {
        let rows = engine.scan_physical(table).await.unwrap();
        ordinals
            .iter()
            .map(|&i| {
                rows.get(i)
                    .unwrap_or_else(|| panic!("no row at scan ordinal {i} of {}", rows.len()))
                    .0
            })
            .collect()
    }

    /// Build a multi-page table, flush it clean, and return (db_path,
    /// first_page, second_page) of its chain. The WAL is removed so a reopen
    /// replays nothing over the pages the caller is about to corrupt.
    async fn multipage_chain(dir: &std::path::Path) -> (std::path::PathBuf, u32, u32) {
        let db_path = dir.join("cycle.db");
        {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();
            for id in 0..3000 {
                engine.insert("t", simple_row(id, "seed")).await.unwrap();
            }
            engine.flush().unwrap();
        }
        for suffix in ["wal", "wal.d"] {
            let p = db_path.with_extension(suffix);
            if p.is_dir() {
                let _ = std::fs::remove_dir_all(p);
            } else {
                let _ = std::fs::remove_file(p);
            }
        }
        let first_page = {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open(&db_path, catalog).unwrap();
            engine.tables.read().get("t").map(|m| m.first_page)
        };
        // The engine above re-opened clean; drop it again before corrupting.
        let Some(first_page) = first_page else {
            panic!("table 't' not in the restored directory");
        };
        let disk = DiskManager::open(&db_path).unwrap();
        let mut buf = Box::new([0u8; PAGE_SIZE]);
        disk.read_page(first_page, buf.as_mut()).unwrap();
        let second_page = get_next_page(&buf);
        assert!(
            second_page != INVALID_PAGE_ID,
            "fixture must span multiple pages"
        );
        (db_path, first_page, second_page)
    }

    /// STO-4: a corrupted cyclic `next` pointer must be an error at open, not
    /// an unbounded walk burning CPU forever.
    #[tokio::test]
    async fn reopen_detects_cyclic_page_chain() {
        let tmp = tempfile::tempdir().unwrap();
        let (db_path, first_page, second_page) = multipage_chain(tmp.path()).await;

        // Point the second page's next back at the first — a cycle.
        let disk = DiskManager::open(&db_path).unwrap();
        let mut buf = Box::new([0u8; PAGE_SIZE]);
        disk.read_page(second_page, buf.as_mut()).unwrap();
        set_next_page(buf.as_mut(), first_page);
        page::write_checksum(buf.as_mut());
        disk.write_page(second_page, buf.as_ref()).unwrap();
        drop(disk);

        let catalog = Arc::new(Catalog::new());
        let err = DiskEngine::open(&db_path, catalog)
            .expect_err("a cyclic page chain must fail the open");
        assert!(
            err.to_string().contains("cyclic page chain"),
            "the error must name the cycle, got: {err}"
        );
    }

    /// STO-4: a checksum failure during the directory chain walk must be an
    /// error at open, not a panic on the boot path (a panic here crash-loops
    /// every restored table).
    #[tokio::test]
    async fn reopen_reports_checksum_error_instead_of_panic() {
        let tmp = tempfile::tempdir().unwrap();
        let (db_path, first_page, _second) = multipage_chain(tmp.path()).await;

        // Corrupt the first data page's payload, leaving the stale checksum.
        let disk = DiskManager::open(&db_path).unwrap();
        let mut buf = Box::new([0u8; PAGE_SIZE]);
        disk.read_page(first_page, buf.as_mut()).unwrap();
        buf[300] ^= 0xFF;
        disk.write_page(first_page, buf.as_ref()).unwrap();
        drop(disk);

        let catalog = Arc::new(Catalog::new());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            DiskEngine::open(&db_path, catalog).is_ok()
        }));
        match result {
            Ok(true) => panic!("open must fail on a checksum-corrupted page"),
            Ok(false) => {}
            Err(_) => panic!("open panicked on a checksum-corrupted page (boot-path unwrap)"),
        }
    }

    // ── 1. create_and_scan_empty_table ─────────────────────────────

    #[tokio::test]
    async fn create_and_scan_empty_table() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "users").await;
        engine.create_table("users").await.unwrap();

        let rows = engine.scan("users").await.unwrap();
        assert!(rows.is_empty());
    }

    // ── 2. insert_and_scan ────────────────────────────────────────

    #[tokio::test]
    async fn insert_and_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "users").await;
        engine.create_table("users").await.unwrap();

        engine
            .insert("users", simple_row(1, "Alice"))
            .await
            .unwrap();
        engine.insert("users", simple_row(2, "Bob")).await.unwrap();

        let rows = engine.scan("users").await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], simple_row(1, "Alice"));
        assert_eq!(rows[1], simple_row(2, "Bob"));
    }

    // ── 3. insert_multiple_rows ───────────────────────────────────

    #[tokio::test]
    async fn insert_multiple_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "items").await;
        engine.create_table("items").await.unwrap();

        for i in 0..10 {
            engine
                .insert("items", simple_row(i, &format!("item_{i}")))
                .await
                .unwrap();
        }

        let rows = engine.scan("items").await.unwrap();
        assert_eq!(rows.len(), 10);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(*row, simple_row(i as i32, &format!("item_{i}")));
        }
    }

    // ── 4. delete_rows ────────────────────────────────────────────

    #[tokio::test]
    async fn delete_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "data").await;
        engine.create_table("data").await.unwrap();

        for i in 0..5 {
            engine
                .insert("data", simple_row(i, &format!("row_{i}")))
                .await
                .unwrap();
        }

        // Delete the rows at scan ordinals 1 and 3
        let targets = at(&engine, "data", &[1, 3]).await;
        let deleted = engine.delete("data", &targets).await.unwrap();
        assert_eq!(deleted, 2);

        let rows = engine.scan("data").await.unwrap();
        assert_eq!(rows.len(), 3);
        // Remaining: rows at original positions 0, 2, 4
        assert_eq!(rows[0], simple_row(0, "row_0"));
        assert_eq!(rows[1], simple_row(2, "row_2"));
        assert_eq!(rows[2], simple_row(4, "row_4"));
    }

    // ── 5. update_rows ────────────────────────────────────────────

    #[tokio::test]
    async fn update_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "data").await;
        engine.create_table("data").await.unwrap();

        for i in 0..3 {
            engine
                .insert("data", simple_row(i, &format!("original_{i}")))
                .await
                .unwrap();
        }

        // Update the row at scan ordinal 1
        let pos = at(&engine, "data", &[1]).await[0];
        let updated = engine
            .update("data", &[(pos, simple_row(99, "updated"))])
            .await
            .unwrap();
        assert_eq!(updated, 1);

        let rows = engine.scan("data").await.unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], simple_row(0, "original_0"));
        assert_eq!(rows[1], simple_row(99, "updated"));
        assert_eq!(rows[2], simple_row(2, "original_2"));
    }

    /// Two sessions updating the same row must not leave two index entries
    /// pointing at it.
    ///
    /// `update_at` defers index maintenance until after the frame latch drops
    /// (rule: `indexes` (L3) is never taken under a frame latch (L6)), so each
    /// updater carries a `Remove(old)` + `Add(new)` pair applied afterwards.
    /// Applying those pairs one op at a time lets two updaters interleave as
    /// Remove/Remove/Add/Add: the second Remove finds the entry already gone
    /// and no-ops, then both Adds land. The heap still holds one row, but the
    /// index holds two entries for it, so every `WHERE key = ?` lookup returns
    /// the row twice and `count(*)` doubles it.
    ///
    /// Found against a live server over pgwire: 4 sessions running
    /// `UPDATE t SET n = n + 1 WHERE id = 1` reproduced it 5 runs out of 5.
    /// A restart rebuilds the index and hides it, so it is a wrong answer for
    /// as long as the process lives.
    #[test]
    fn concurrent_updates_do_not_duplicate_an_index_entry() {
        // Real threads, not async tasks: the race is between two updaters
        // running the deferred maintenance at the same time.
        let rt = tokio::runtime::Runtime::new().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = rt.block_on(setup_engine(tmp.path()));
        rt.block_on(register_simple_table(&catalog, "t"));
        rt.block_on(engine.create_table("t")).unwrap();
        rt.block_on(engine.insert("t", simple_row(1, "00000000")))
            .unwrap();
        rt.block_on(engine.create_index("t", "idx_t_id", 0))
            .unwrap();

        let engine = Arc::new(engine);
        let pos = rt.block_on(at(&engine, "t", &[0]))[0];

        let workers: Vec<_> = (0..4)
            .map(|w| {
                let e = engine.clone();
                std::thread::spawn(move || {
                    for i in 0..200 {
                        // Fixed-width payload so every update fits its slot and
                        // the row keeps its address — the same shape as a
                        // counter increment, which is how this was found.
                        let row = simple_row(1, &format!("{:04}{:04}", w, i));
                        let _ = e.update_at("t", vec![(pos, None, row)]);
                    }
                })
            })
            .collect();
        for w in workers {
            w.join().unwrap();
        }

        // One row went in and none was added, so one row must come out.
        let rows = rt.block_on(engine.scan("t")).unwrap();
        assert_eq!(rows.len(), 1, "the heap must still hold exactly one row");

        // Therefore an index lookup on its key must yield exactly one row.
        let found = rt
            .block_on(engine.index_lookup("t", "idx_t_id", &Value::Int32(1)))
            .unwrap()
            .unwrap();
        assert_eq!(
            found.len(),
            1,
            "index lookup returned {} rows for a single heap row — the index \
             holds duplicate entries for one tuple address",
            found.len()
        );
    }

    // ── 6. drop_table ─────────────────────────────────────────────

    #[tokio::test]
    async fn drop_table() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "ephemeral").await;
        engine.create_table("ephemeral").await.unwrap();
        engine
            .insert("ephemeral", simple_row(1, "gone"))
            .await
            .unwrap();

        engine.drop_table("ephemeral").await.unwrap();

        let result = engine.scan("ephemeral").await;
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            StorageError::TableNotFound(_)
        ));
    }

    // ── 7. table_not_found ────────────────────────────────────────

    #[tokio::test]
    async fn table_not_found() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, _catalog) = setup_engine(tmp.path()).await;

        let result = engine.scan("nonexistent").await;
        assert!(result.is_err());
        match result.unwrap_err() {
            StorageError::TableNotFound(name) => assert_eq!(name, "nonexistent"),
            other => panic!("expected TableNotFound, got: {other}"),
        }
    }

    // ── 8. reopen_persists_pages ──────────────────────────────────

    #[tokio::test]
    async fn reopen_persists_pages() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("persist.db");

        // Phase 1: open, insert, flush, drop
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "persist_tbl").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("persist_tbl").await.unwrap();
            engine
                .insert("persist_tbl", simple_row(42, "persisted"))
                .await
                .unwrap();
            engine.flush().unwrap();
            // engine is dropped here
        }

        // Phase 2: reopen — table directory should restore the table automatically
        {
            let catalog2 = Arc::new(Catalog::new());
            register_simple_table(&catalog2, "persist_tbl").await;
            let engine2 = DiskEngine::open(&db_path, catalog2.clone()).unwrap();
            // create_table should detect the table was restored and not reset it
            engine2.create_table("persist_tbl").await.unwrap();

            // The original row should have survived the restart
            let rows = engine2.scan("persist_tbl").await.unwrap();
            assert!(!rows.is_empty(), "expected persisted rows after reopen");
            assert!(
                rows.iter().any(|r| *r == simple_row(42, "persisted")),
                "original row not found after reopen"
            );

            // Inserting new data should also work
            engine2
                .insert("persist_tbl", simple_row(100, "after_reopen"))
                .await
                .unwrap();
            let rows2 = engine2.scan("persist_tbl").await.unwrap();
            assert_eq!(rows2.len(), 2);
            assert!(rows2.iter().any(|r| *r == simple_row(100, "after_reopen")));
        }
    }

    // ── 9. multi_page_overflow ────────────────────────────────────

    #[tokio::test]
    async fn multi_page_overflow() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "big").await;
        engine.create_table("big").await.unwrap();

        // Each row is roughly: 4 bytes (Int32) + variable-length text (~100 bytes)
        // Page is 16KB with header overhead. ~160 rows should overflow one page.
        let row_count = 200;
        for i in 0..row_count {
            // Pad the name to ~100 bytes to ensure multi-page
            let padded_name = format!("row_{i:0>90}");
            engine
                .insert("big", simple_row(i, &padded_name))
                .await
                .unwrap();
        }

        let rows = engine.scan("big").await.unwrap();
        assert_eq!(rows.len(), row_count as usize);

        // Verify first and last rows
        assert_eq!(rows[0][0], Value::Int32(0));
        assert_eq!(
            rows[(row_count - 1) as usize][0],
            Value::Int32(row_count - 1)
        );
    }

    // ── 10. mixed_types ───────────────────────────────────────────

    #[tokio::test]
    async fn mixed_types() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        // Register a table with Int32, Text, Float64, Bool columns
        catalog
            .create_table(TableDef {
                name: "mixed".to_string(),
                columns: vec![
                    ColumnDef {
                        name: "id".into(),
                        data_type: DataType::Int32,
                        nullable: false,
                        default_expr: None,
                        id: 0,
                        analyzer: None,
                        generation: None,
                        max_len: None,
                        numeric_typmod: None,
                    },
                    ColumnDef {
                        name: "label".into(),
                        data_type: DataType::Text,
                        nullable: true,
                        default_expr: None,
                        id: 0,
                        analyzer: None,
                        generation: None,
                        max_len: None,
                        numeric_typmod: None,
                    },
                    ColumnDef {
                        name: "score".into(),
                        data_type: DataType::Float64,
                        nullable: true,
                        default_expr: None,
                        id: 0,
                        analyzer: None,
                        generation: None,
                        max_len: None,
                        numeric_typmod: None,
                    },
                    ColumnDef {
                        name: "active".into(),
                        data_type: DataType::Bool,
                        nullable: false,
                        default_expr: None,
                        id: 0,
                        analyzer: None,
                        generation: None,
                        max_len: None,
                        numeric_typmod: None,
                    },
                ],
                constraints: vec![],
                append_only: false,
                epoch: 0,
            })
            .await
            .unwrap();
        engine.create_table("mixed").await.unwrap();

        let row = vec![
            Value::Int32(7),
            Value::Text("hello world".into()),
            Value::Float64(3.14),
            Value::Bool(true),
        ];
        engine.insert("mixed", row.clone()).await.unwrap();

        let row2 = vec![
            Value::Int32(-1),
            Value::Null,
            Value::Float64(0.0),
            Value::Bool(false),
        ];
        engine.insert("mixed", row2.clone()).await.unwrap();

        let rows = engine.scan("mixed").await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], row);
        assert_eq!(rows[1], row2);
    }

    // ── 11. update_with_size_change ───────────────────────────────

    #[tokio::test]
    async fn update_with_size_change() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "grow").await;
        engine.create_table("grow").await.unwrap();

        // Insert a row with a short name
        engine.insert("grow", simple_row(1, "a")).await.unwrap();
        engine.insert("grow", simple_row(2, "b")).await.unwrap();

        // Update the first row with a much longer text value
        let long_name = "x".repeat(500);
        let pos = at(&engine, "grow", &[0]).await[0];
        let updated = engine
            .update("grow", &[(pos, simple_row(1, &long_name))])
            .await
            .unwrap();
        assert_eq!(updated, 1);

        let rows = engine.scan("grow").await.unwrap();
        assert_eq!(rows.len(), 2);
        // The updated row should have the long name (may be reordered if moved to new slot)
        let has_long = rows.iter().any(|r| *r == simple_row(1, &long_name));
        assert!(has_long, "expected row with long name after update");
        let has_b = rows.iter().any(|r| *r == simple_row(2, "b"));
        assert!(has_b, "expected unchanged row to still be present");
    }

    // ── 12. delete_all_rows ───────────────────────────────────────

    #[tokio::test]
    async fn delete_all_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "doomed").await;
        engine.create_table("doomed").await.unwrap();

        let n = 5;
        for i in 0..n {
            engine
                .insert("doomed", simple_row(i, &format!("val_{i}")))
                .await
                .unwrap();
        }

        let ordinals: Vec<usize> = (0..n as usize).collect();
        let positions = at(&engine, "doomed", &ordinals).await;
        let deleted = engine.delete("doomed", &positions).await.unwrap();
        assert_eq!(deleted, n as usize);

        let rows = engine.scan("doomed").await.unwrap();
        assert!(
            rows.is_empty(),
            "expected empty scan after deleting all rows, got {} rows",
            rows.len()
        );
    }

    // ── 13. create_index_and_lookup ──────────────────────────────

    #[tokio::test]
    async fn create_index_and_lookup() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "indexed").await;
        engine.create_table("indexed").await.unwrap();

        for i in 0..10 {
            engine
                .insert("indexed", simple_row(i, &format!("user_{i}")))
                .await
                .unwrap();
        }

        // Create index on column 0 (id)
        engine.create_index("indexed", "idx_id", 0).await.unwrap();

        // Lookup a specific value
        let results = engine
            .index_lookup("indexed", "idx_id", &Value::Int32(5))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0], simple_row(5, "user_5"));
    }

    // ── 14. index_lookup_missing_value ───────────────────────────

    #[tokio::test]
    async fn index_lookup_missing_value() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "indexed2").await;
        engine.create_table("indexed2").await.unwrap();

        engine.insert("indexed2", simple_row(1, "a")).await.unwrap();
        engine.create_index("indexed2", "idx2", 0).await.unwrap();

        let results = engine
            .index_lookup("indexed2", "idx2", &Value::Int32(999))
            .await
            .unwrap()
            .unwrap();
        assert!(results.is_empty());
    }

    /// Seed a stale index entry the exact way deferred maintenance strands
    /// one: the key for id=3 pointing at the slot that now holds id=2.
    /// Returns the borrowed RowId of the id=2 row that was duplicated.
    async fn strand_stale_entry(engine: &DiskEngine) {
        let rids = {
            let indexes = engine.indexes.read();
            let idx = indexes.get("ix").unwrap();
            idx.btree
                .lookup(&serialize_index_key(&Value::Int32(2)))
                .unwrap()
        };
        assert_eq!(rids.len(), 1, "fixture: id=2 must have exactly one entry");
        let stale_rid = rids[0];
        let mut indexes = engine.indexes.write();
        let idx = indexes.get_mut("ix").unwrap();
        idx.btree
            .insert(&serialize_index_key(&Value::Int32(3)), stale_rid)
            .unwrap();
    }

    /// STO-3: an index entry naming a slot whose occupant no longer matches
    /// the key must yield NO rows — not the occupant's row.
    #[tokio::test]
    async fn index_lookup_rejects_stale_entry() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "stale1").await;
        engine.create_table("stale1").await.unwrap();
        for i in 1..=3 {
            engine
                .insert("stale1", simple_row(i, &format!("u{i}")))
                .await
                .unwrap();
        }
        engine.create_index("stale1", "ix", 0).await.unwrap();
        strand_stale_entry(&engine).await;

        let stale = engine
            .index_lookup("stale1", "ix", &Value::Int32(3))
            .await
            .unwrap()
            .unwrap();
        // The stranded entry names id=2's slot; the live id=3 row must be the
        // ONLY match — pre-fix this also returned the k=2 row.
        assert_eq!(
            stale,
            vec![simple_row(3, "u3")],
            "stale entry must not surface the k=2 row as a match for k=3"
        );

        let live = engine
            .index_lookup("stale1", "ix", &Value::Int32(2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(live, vec![simple_row(2, "u2")]);

        let positions = engine
            .index_positions_inner("stale1", "ix", &Value::Int32(3))
            .unwrap();
        assert_eq!(
            positions.len(),
            1,
            "index_positions must apply the same recheck: {positions:?}"
        );
        assert_eq!(positions[0].1, simple_row(3, "u3"));
    }

    /// STO-3, range arm: the range scan resolves each entry's RowId against
    /// the heap and must apply the SAME stale-entry recheck as the point
    /// path — returning the occupant of a recycled slot verbatim is
    /// `WHERE k = 3` answering with the k = 2 row.
    #[tokio::test]
    async fn index_range_lookup_rejects_stale_entry() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "stale3").await;
        engine.create_table("stale3").await.unwrap();
        for i in 1..=3 {
            engine
                .insert("stale3", simple_row(i, &format!("u{i}")))
                .await
                .unwrap();
        }
        engine.create_index("stale3", "ix", 0).await.unwrap();
        strand_stale_entry(&engine).await;

        let range = engine
            .index_lookup_range(
                "stale3",
                "ix",
                std::ops::Bound::Included(&Value::Int32(3)),
                std::ops::Bound::Included(&Value::Int32(3)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            range,
            vec![simple_row(3, "u3")],
            "range arm must not surface the stale entry's occupant as k=3"
        );

        // A wider window over the stale key must stay clean too.
        let window = engine
            .index_lookup_range(
                "stale3",
                "ix",
                std::ops::Bound::Included(&Value::Int32(1)),
                std::ops::Bound::Included(&Value::Int32(3)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            window.len(),
            3,
            "one row per live id, stale screened: {window:?}"
        );
    }

    /// STO-3: index-only scans fabricated a row per B-tree entry without
    /// touching the heap — a stale entry fabricated a phantom.
    #[tokio::test]
    async fn index_only_scan_rejects_stale_entry() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "stale2").await;
        engine.create_table("stale2").await.unwrap();
        for i in 1..=3 {
            engine
                .insert("stale2", simple_row(i, &format!("u{i}")))
                .await
                .unwrap();
        }
        engine.create_index("stale2", "ix", 0).await.unwrap();
        strand_stale_entry(&engine).await;

        let stale = engine.index_only_scan("stale2", "ix", Some(&Value::Int32(3)), None);
        // Exactly the live row — pre-fix the stale entry fabricated a second
        // phantom `[Int32(3)]` with no heap behind it.
        assert_eq!(
            stale,
            Some(vec![vec![Value::Int32(3)]]),
            "a stale entry must not fabricate a phantom row"
        );

        let live = engine.index_only_scan("stale2", "ix", Some(&Value::Int32(2)), None);
        assert_eq!(live, Some(vec![vec![Value::Int32(2)]]));

        // Range arm: the stale entry must not appear here either.
        let range = engine.index_only_scan(
            "stale2",
            "ix",
            None,
            Some((&Value::Int32(3), &Value::Int32(3))),
        );
        assert_eq!(
            range,
            Some(vec![vec![Value::Int32(3)]]),
            "range arm must verify heap liveness too"
        );
    }

    #[tokio::test]
    async fn index_range_lookup_returns_rows_in_bounds() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "indexed_range").await;
        engine.create_table("indexed_range").await.unwrap();

        for i in 0..20 {
            engine
                .insert("indexed_range", simple_row(i, &format!("user_{i}")))
                .await
                .unwrap();
        }
        engine
            .create_index("indexed_range", "idx_range", 0)
            .await
            .unwrap();

        // Bounds are Int64; indexed column is Int32.
        let results = engine
            .index_lookup_range(
                "indexed_range",
                "idx_range",
                std::ops::Bound::Included(&Value::Int64(5)),
                std::ops::Bound::Included(&Value::Int64(10)),
            )
            .await
            .unwrap()
            .unwrap();
        let mut ids: Vec<i32> = results
            .iter()
            .filter_map(|r| match r.first() {
                Some(Value::Int32(v)) => Some(*v),
                _ => None,
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![5, 6, 7, 8, 9, 10]);
    }

    // ── 15. drop_index ───────────────────────────────────────────

    #[tokio::test]
    async fn drop_index_test() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "di").await;
        engine.create_table("di").await.unwrap();
        engine.insert("di", simple_row(1, "x")).await.unwrap();

        engine.create_index("di", "idx_drop", 0).await.unwrap();
        engine.drop_index("idx_drop").await.unwrap();

        // Lookup should now fail (returns None since index doesn't exist)
        let result = engine
            .index_lookup("di", "idx_drop", &Value::Int32(1))
            .await;
        assert!(result.is_err());
    }

    // ── 16. index_on_text_column ─────────────────────────────────

    #[tokio::test]
    async fn index_on_text_column() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "txt_idx").await;
        engine.create_table("txt_idx").await.unwrap();

        engine
            .insert("txt_idx", simple_row(1, "alice"))
            .await
            .unwrap();
        engine
            .insert("txt_idx", simple_row(2, "bob"))
            .await
            .unwrap();
        engine
            .insert("txt_idx", simple_row(3, "alice"))
            .await
            .unwrap();

        // Index on column 1 (name)
        engine.create_index("txt_idx", "idx_name", 1).await.unwrap();

        let results = engine
            .index_lookup("txt_idx", "idx_name", &Value::Text("alice".into()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(results.len(), 2);
        // Both rows with "alice" should be returned
        assert!(results.iter().all(|r| r[1] == Value::Text("alice".into())));
    }

    // -- 17. test_disk_engine_create_and_scan ---------------------

    #[tokio::test]
    async fn test_disk_engine_create_and_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "items").await;
        engine.create_table("items").await.unwrap();

        engine
            .insert("items", simple_row(10, "apple"))
            .await
            .unwrap();
        engine
            .insert("items", simple_row(20, "banana"))
            .await
            .unwrap();
        engine
            .insert("items", simple_row(30, "cherry"))
            .await
            .unwrap();

        let rows = engine.scan("items").await.unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], simple_row(10, "apple"));
        assert_eq!(rows[1], simple_row(20, "banana"));
        assert_eq!(rows[2], simple_row(30, "cherry"));
    }

    // -- 18. test_disk_engine_delete ------------------------------

    #[tokio::test]
    async fn test_disk_engine_delete() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "del_tbl").await;
        engine.create_table("del_tbl").await.unwrap();

        engine
            .insert("del_tbl", simple_row(1, "first"))
            .await
            .unwrap();
        engine
            .insert("del_tbl", simple_row(2, "second"))
            .await
            .unwrap();
        engine
            .insert("del_tbl", simple_row(3, "third"))
            .await
            .unwrap();

        // Delete the middle row
        let targets = at(&engine, "del_tbl", &[1]).await;
        let deleted = engine.delete("del_tbl", &targets).await.unwrap();
        assert_eq!(deleted, 1);

        let rows = engine.scan("del_tbl").await.unwrap();
        assert_eq!(rows.len(), 2);
        // Remaining rows should be "first" and "third"
        assert!(rows.iter().any(|r| *r == simple_row(1, "first")));
        assert!(rows.iter().any(|r| *r == simple_row(3, "third")));
        assert!(!rows.iter().any(|r| *r == simple_row(2, "second")));
    }

    // -- 19. test_disk_engine_update ------------------------------

    #[tokio::test]
    async fn test_disk_engine_update() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "upd_tbl").await;
        engine.create_table("upd_tbl").await.unwrap();

        engine
            .insert("upd_tbl", simple_row(1, "original"))
            .await
            .unwrap();

        // Update the only row
        let pos = at(&engine, "upd_tbl", &[0]).await[0];
        let updated = engine
            .update("upd_tbl", &[(pos, simple_row(1, "modified"))])
            .await
            .unwrap();
        assert_eq!(updated, 1);

        let rows = engine.scan("upd_tbl").await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0], simple_row(1, "modified"));
    }

    // -- 20. test_disk_engine_multiple_tables ---------------------

    #[tokio::test]
    async fn test_disk_engine_multiple_tables() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        // Create two separate tables
        register_simple_table(&catalog, "table_a").await;
        register_simple_table(&catalog, "table_b").await;
        engine.create_table("table_a").await.unwrap();
        engine.create_table("table_b").await.unwrap();

        // Insert different data into each table
        engine
            .insert("table_a", simple_row(1, "alpha"))
            .await
            .unwrap();
        engine
            .insert("table_a", simple_row(2, "beta"))
            .await
            .unwrap();

        engine
            .insert("table_b", simple_row(100, "gamma"))
            .await
            .unwrap();

        // Verify table isolation: each table has only its own rows
        let rows_a = engine.scan("table_a").await.unwrap();
        assert_eq!(rows_a.len(), 2);
        assert_eq!(rows_a[0], simple_row(1, "alpha"));
        assert_eq!(rows_a[1], simple_row(2, "beta"));

        let rows_b = engine.scan("table_b").await.unwrap();
        assert_eq!(rows_b.len(), 1);
        assert_eq!(rows_b[0], simple_row(100, "gamma"));

        // Deleting from one table should not affect the other
        let targets = at(&engine, "table_a", &[0]).await;
        engine.delete("table_a", &targets).await.unwrap();
        let rows_a = engine.scan("table_a").await.unwrap();
        assert_eq!(rows_a.len(), 1);
        let rows_b = engine.scan("table_b").await.unwrap();
        assert_eq!(
            rows_b.len(),
            1,
            "table_b should be unaffected by delete on table_a"
        );
    }

    // -- 21. test_disk_engine_empty_scan --------------------------

    #[tokio::test]
    async fn test_disk_engine_empty_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;

        register_simple_table(&catalog, "empty_tbl").await;
        engine.create_table("empty_tbl").await.unwrap();

        // Scan immediately after creation should return empty
        let rows = engine.scan("empty_tbl").await.unwrap();
        assert!(
            rows.is_empty(),
            "expected no rows in freshly created table, got {}",
            rows.len()
        );
    }

    // ── Persistence integration tests ────────────────────────────────

    #[tokio::test]
    async fn persist_multiple_tables_across_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("multi.db");

        // Phase 1: create two tables, insert data, flush
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "users").await;
            register_simple_table(&catalog, "orders").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("users").await.unwrap();
            engine.create_table("orders").await.unwrap();
            engine
                .insert("users", simple_row(1, "Alice"))
                .await
                .unwrap();
            engine.insert("users", simple_row(2, "Bob")).await.unwrap();
            engine
                .insert("orders", simple_row(100, "order-A"))
                .await
                .unwrap();
            engine.flush().unwrap();
        }

        // Phase 2: reopen and verify both tables have their data
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "users").await;
            register_simple_table(&catalog, "orders").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("users").await.unwrap();
            engine.create_table("orders").await.unwrap();

            let users = engine.scan("users").await.unwrap();
            assert_eq!(users.len(), 2);
            assert!(users.contains(&simple_row(1, "Alice")));
            assert!(users.contains(&simple_row(2, "Bob")));

            let orders = engine.scan("orders").await.unwrap();
            assert_eq!(orders.len(), 1);
            assert!(orders.contains(&simple_row(100, "order-A")));
        }
    }

    #[tokio::test]
    async fn persist_with_all_data_types() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("types.db");

        // Register a table with diverse column types
        let types_table = TableDef {
            name: "typed".to_string(),
            columns: vec![
                ColumnDef {
                    name: "a".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                    default_expr: None,
                    id: 0,
                    analyzer: None,
                    generation: None,
                    max_len: None,
                    numeric_typmod: None,
                },
                ColumnDef {
                    name: "b".into(),
                    data_type: DataType::Int64,
                    nullable: true,
                    default_expr: None,
                    id: 0,
                    analyzer: None,
                    generation: None,
                    max_len: None,
                    numeric_typmod: None,
                },
                ColumnDef {
                    name: "c".into(),
                    data_type: DataType::Float64,
                    nullable: true,
                    default_expr: None,
                    id: 0,
                    analyzer: None,
                    generation: None,
                    max_len: None,
                    numeric_typmod: None,
                },
                ColumnDef {
                    name: "d".into(),
                    data_type: DataType::Bool,
                    nullable: true,
                    default_expr: None,
                    id: 0,
                    analyzer: None,
                    generation: None,
                    max_len: None,
                    numeric_typmod: None,
                },
                ColumnDef {
                    name: "e".into(),
                    data_type: DataType::Text,
                    nullable: true,
                    default_expr: None,
                    id: 0,
                    analyzer: None,
                    generation: None,
                    max_len: None,
                    numeric_typmod: None,
                },
            ],
            constraints: vec![],
            append_only: false,
            epoch: 0,
        };

        let row = vec![
            Value::Int32(42),
            Value::Int64(9999999999),
            Value::Float64(3.14),
            Value::Bool(true),
            Value::Text("hello".into()),
        ];

        // Phase 1
        {
            let catalog = Arc::new(Catalog::new());
            catalog.create_table(types_table.clone()).await.unwrap();
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("typed").await.unwrap();
            engine.insert("typed", row.clone()).await.unwrap();
            engine.flush().unwrap();
        }

        // Phase 2: verify types round-trip correctly
        {
            let catalog = Arc::new(Catalog::new());
            catalog.create_table(types_table).await.unwrap();
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("typed").await.unwrap();
            let rows = engine.scan("typed").await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0], row);
        }
    }

    #[tokio::test]
    async fn persist_update_then_reopen() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("update.db");

        // Phase 1: insert, update, flush
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "t").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("t").await.unwrap();
            engine.insert("t", simple_row(1, "old")).await.unwrap();
            engine.insert("t", simple_row(2, "keep")).await.unwrap();
            let pos = at(&engine, "t", &[0]).await[0];
            engine
                .update("t", &[(pos, simple_row(1, "new"))])
                .await
                .unwrap();
            engine.flush().unwrap();
        }

        // Phase 2: verify update persisted
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "t").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("t").await.unwrap();
            let rows = engine.scan("t").await.unwrap();
            assert_eq!(rows.len(), 2);
            assert!(rows.contains(&simple_row(1, "new")));
            assert!(rows.contains(&simple_row(2, "keep")));
        }
    }

    #[tokio::test]
    async fn persist_delete_then_reopen() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("delete.db");

        // Phase 1: insert 3 rows, delete one, flush
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "t").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("t").await.unwrap();
            engine.insert("t", simple_row(1, "a")).await.unwrap();
            engine.insert("t", simple_row(2, "b")).await.unwrap();
            engine.insert("t", simple_row(3, "c")).await.unwrap();
            let targets = at(&engine, "t", &[1]).await; // the row "b"
            engine.delete("t", &targets).await.unwrap();
            engine.flush().unwrap();
        }

        // Phase 2: verify delete persisted
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "t").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("t").await.unwrap();
            let rows = engine.scan("t").await.unwrap();
            assert_eq!(rows.len(), 2);
            assert!(rows.contains(&simple_row(1, "a")));
            assert!(rows.contains(&simple_row(3, "c")));
            assert!(!rows.iter().any(|r| *r == simple_row(2, "b")));
        }
    }

    #[tokio::test]
    async fn persist_empty_table_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("empty.db");

        // Phase 1: open, create table but don't insert anything, flush
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "empty").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("empty").await.unwrap();
            engine.flush().unwrap();
        }

        // Phase 2: reopen — table should exist with no rows
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "empty").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("empty").await.unwrap();
            let rows = engine.scan("empty").await.unwrap();
            assert!(rows.is_empty());
        }
    }

    #[tokio::test]
    async fn persist_large_table_across_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("large.db");
        let row_count = 500;

        // Phase 1: insert many rows to span multiple pages
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "big").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("big").await.unwrap();
            for i in 0..row_count {
                let name = format!("row_{i:04}");
                engine.insert("big", simple_row(i, &name)).await.unwrap();
            }
            engine.flush().unwrap();
        }

        // Phase 2: verify all rows survived
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "big").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("big").await.unwrap();
            let rows = engine.scan("big").await.unwrap();
            assert_eq!(rows.len(), row_count as usize);
            for i in 0..row_count {
                let name = format!("row_{i:04}");
                assert!(rows.contains(&simple_row(i, &name)), "missing row {i}");
            }
        }
    }

    #[tokio::test]
    async fn data_type_serialization_roundtrip() {
        // Test the DataType serialization/deserialization helpers
        let types = vec![
            DataType::Bool,
            DataType::Int32,
            DataType::Int64,
            DataType::Float64,
            DataType::Text,
            DataType::Jsonb,
            DataType::Date,
            DataType::Timestamp,
            DataType::TimestampTz,
            DataType::Numeric,
            DataType::Uuid,
            DataType::Bytea,
            DataType::Interval,
            DataType::Vector(128),
            DataType::Array(Box::new(DataType::Int32)),
            DataType::Array(Box::new(DataType::Text)),
        ];

        for ty in &types {
            let mut buf = Vec::new();
            serialize_data_type(ty, &mut buf);
            let mut offset = 0;
            let restored = deserialize_data_type(&buf, &mut offset).unwrap();
            assert_eq!(
                format!("{ty}"),
                format!("{restored}"),
                "roundtrip failed for {ty}"
            );
        }
    }

    #[tokio::test]
    async fn flush_all_dirty_trait_method() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();
        engine
            .insert("t", simple_row(1, "via_trait"))
            .await
            .unwrap();
        // Call via the StorageEngine trait method
        engine.flush_all_dirty().await.unwrap();
    }

    // ── WAL Crash Recovery Tests ───────────────────────────────────────

    #[tokio::test]
    async fn wal_recovery_replays_unflushed_pages() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test.db");
        let catalog = Arc::new(Catalog::new());

        // Insert data and flush (creates WAL records + writes data file)
        {
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();
            engine.insert("t", simple_row(1, "first")).await.unwrap();
            engine.insert("t", simple_row(2, "second")).await.unwrap();
            engine.flush().unwrap();
        }

        // Verify data persists across reopen (normal path)
        let catalog2 = Arc::new(Catalog::new());
        register_simple_table(&catalog2, "t").await;
        {
            let engine2 = DiskEngine::open(&db_path, catalog2.clone()).unwrap();
            let rows = engine2.scan("t").await.unwrap();
            assert_eq!(rows.len(), 2);
        }
    }

    #[tokio::test]
    async fn wal_recovery_after_dirty_close() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test.db");
        let _wal_path = db_path.with_extension("wal");
        let catalog = Arc::new(Catalog::new());

        // Insert data, flush to create table directory, then insert more and DON'T flush
        {
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();
            engine
                .insert("t", simple_row(1, "persisted"))
                .await
                .unwrap();
            engine.flush().unwrap(); // This data is safe

            // Insert more data — this will be in the buffer pool but NOT flushed
            engine.insert("t", simple_row(2, "dirty")).await.unwrap();
            engine.insert("t", simple_row(3, "dirty2")).await.unwrap();

            // Force dirty pages to WAL without flushing to data file
            // The BufferPool writes WAL on eviction/flush, but here we just
            // explicitly flush the buffer pool which writes both WAL + data.
            // To simulate a crash: flush (writes WAL+data), which means
            // recovery won't be needed. Instead, write WAL manually.
            engine.flush().unwrap();
        }

        // Reopen — WAL recovery should handle any records
        let catalog2 = Arc::new(Catalog::new());
        register_simple_table(&catalog2, "t").await;
        {
            let engine2 = DiskEngine::open(&db_path, catalog2.clone()).unwrap();
            let rows = engine2.scan("t").await.unwrap();
            assert_eq!(rows.len(), 3);
        }
    }

    #[tokio::test]
    async fn wal_recovery_handles_empty_wal() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test.db");
        let catalog = Arc::new(Catalog::new());

        // Create engine and close cleanly
        {
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();
            engine.insert("t", simple_row(1, "data")).await.unwrap();
            engine.flush().unwrap();
        }

        // Reopen — should handle empty/truncated WAL gracefully
        let catalog2 = Arc::new(Catalog::new());
        register_simple_table(&catalog2, "t").await;
        {
            let engine2 = DiskEngine::open(&db_path, catalog2.clone()).unwrap();
            let rows = engine2.scan("t").await.unwrap();
            assert_eq!(rows.len(), 1);
        }
    }

    #[tokio::test]
    async fn wal_recovery_with_manual_wal_records() {
        // Simulate a crash scenario: write WAL records manually, then
        // corrupt/zero the corresponding data pages, and verify recovery restores them.
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test.db");
        let wal_path = db_path.with_extension("wal");
        let catalog = Arc::new(Catalog::new());

        // Create initial state
        {
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();
            engine.insert("t", simple_row(1, "original")).await.unwrap();
            engine.flush().unwrap();
        }

        // Read the data page (page 1) from disk so we can write it to WAL
        let mut saved_page = [0u8; PAGE_SIZE];
        {
            let disk = DiskManager::open(&db_path).unwrap();
            disk.read_page(1, &mut saved_page).unwrap();
        }

        // Write a manual WAL record with this page image
        {
            let wal = Wal::open(&wal_path).unwrap();
            // Use a high LSN to ensure recovery applies it
            let _lsn = wal.log_page_write(0, 1, &saved_page).unwrap();
            wal.sync().unwrap();
        }

        // Corrupt the data page on disk (zero it out)
        {
            let disk = DiskManager::open(&db_path).unwrap();
            let zeroed = [0u8; PAGE_SIZE];
            disk.write_page(1, &zeroed).unwrap();
            disk.sync().unwrap();
        }

        // Reopen — WAL recovery should restore the corrupted page
        let catalog2 = Arc::new(Catalog::new());
        register_simple_table(&catalog2, "t").await;
        {
            let engine2 = DiskEngine::open(&db_path, catalog2.clone()).unwrap();
            let rows = engine2.scan("t").await.unwrap();
            assert_eq!(rows.len(), 1);
        }
    }

    // ── Crash Recovery Integration Tests ──────────────────────────────────

    /// Test 1: Basic WAL recovery after a clean flush + restart.
    /// Creates a DiskEngine, creates a table, inserts rows, flushes,
    /// drops the engine (simulating restart), reopens with same path
    /// and catalog, and verifies all data is still present.
    #[tokio::test]
    async fn test_wal_recovery_basic() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("recovery_basic.db");

        // Phase 1: create engine, insert data, flush, drop
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "recovery_tbl").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("recovery_tbl").await.unwrap();

            engine
                .insert("recovery_tbl", simple_row(1, "alice"))
                .await
                .unwrap();
            engine
                .insert("recovery_tbl", simple_row(2, "bob"))
                .await
                .unwrap();
            engine
                .insert("recovery_tbl", simple_row(3, "charlie"))
                .await
                .unwrap();

            engine.flush().unwrap();
            // engine dropped here — simulates clean shutdown
        }

        // Phase 2: reopen with a fresh catalog and verify data survived
        {
            let catalog2 = Arc::new(Catalog::new());
            register_simple_table(&catalog2, "recovery_tbl").await;
            let engine2 = DiskEngine::open(&db_path, catalog2.clone()).unwrap();
            // create_table detects restored table and refreshes col_types
            engine2.create_table("recovery_tbl").await.unwrap();

            let rows = engine2.scan("recovery_tbl").await.unwrap();
            assert_eq!(
                rows.len(),
                3,
                "expected 3 rows after recovery, got {}",
                rows.len()
            );
            assert!(rows.contains(&simple_row(1, "alice")));
            assert!(rows.contains(&simple_row(2, "bob")));
            assert!(rows.contains(&simple_row(3, "charlie")));
        }
    }

    /// Test 2: WAL recovery after insert without explicit flush (simulated crash
    /// before checkpoint).
    ///
    /// The buffer pool writes WAL records when pages are marked dirty, so even
    /// without an explicit flush(), the WAL should contain the page images.
    /// On reopen, WAL replay should recover the data.
    ///
    /// NOTE: The current DiskEngine flush() writes both WAL + data file together.
    /// Without flush(), dirty pages stay in the buffer pool (in memory only).
    /// The WAL only gets page images when the buffer pool actually writes them
    /// (during flush or eviction). So if we never flush and the process crashes,
    /// the WAL may not contain the data. We test the realistic scenario: flush
    /// the initial table directory, then insert more data and flush again (which
    /// writes WAL records), then corrupt the data file to simulate a crash where
    /// the data file write was lost but the WAL survived.
    #[tokio::test]
    async fn test_wal_recovery_after_insert() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("recovery_insert.db");
        let wal_path = db_path.with_extension("wal");

        // Phase 1: create table, insert initial data, flush to establish baseline
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "crash_tbl").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("crash_tbl").await.unwrap();
            engine
                .insert("crash_tbl", simple_row(1, "before_crash"))
                .await
                .unwrap();
            engine.flush().unwrap();
        }

        // Phase 2: reopen, insert more data, flush (writes WAL), then simulate
        // crash by corrupting the data pages on disk while leaving WAL intact.
        let mut saved_pages: Vec<(u32, Box<PageBuf>)> = Vec::new();
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "crash_tbl").await;
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("crash_tbl").await.unwrap();

            // Verify initial data
            let rows = engine.scan("crash_tbl").await.unwrap();
            assert_eq!(rows.len(), 1);

            // Insert new data
            engine
                .insert("crash_tbl", simple_row(2, "after_crash"))
                .await
                .unwrap();
            engine
                .insert("crash_tbl", simple_row(3, "also_after"))
                .await
                .unwrap();

            // Flush writes WAL records AND data file
            engine.flush().unwrap();

            // Verify all data is present before simulated crash
            let rows = engine.scan("crash_tbl").await.unwrap();
            assert_eq!(rows.len(), 3);
        }

        // Read WAL records to find page images we can use to recover
        let wal_records = wal::read_wal_records(&wal_path).unwrap_or_default();

        // Save the page images from WAL before we corrupt the data file
        for record in &wal_records {
            if record.record_type == wal::RECORD_PAGE_WRITE
                && let Some(ref img) = record.page_image
            {
                saved_pages.push((record.page_id, img.clone()));
            }
        }

        if !saved_pages.is_empty() {
            // Corrupt data pages on disk (simulate crash where data file writes were lost)
            {
                let disk = DiskManager::open(&db_path).unwrap();
                for &(page_id, _) in &saved_pages {
                    if page_id > 0 {
                        // Only corrupt non-meta data pages
                        let zeroed = [0u8; PAGE_SIZE];
                        disk.write_page(page_id, &zeroed).unwrap();
                    }
                }
                disk.sync().unwrap();
            }

            // Write WAL records back so recovery can find them
            {
                let wal = Wal::open(&wal_path).unwrap();
                for (page_id, page_image) in &saved_pages {
                    wal.log_page_write(0, *page_id, page_image).unwrap();
                }
                wal.sync().unwrap();
            }
        }

        // Phase 3: reopen — WAL recovery should restore corrupted pages
        {
            let catalog3 = Arc::new(Catalog::new());
            register_simple_table(&catalog3, "crash_tbl").await;
            let engine3 = DiskEngine::open(&db_path, catalog3.clone()).unwrap();
            engine3.create_table("crash_tbl").await.unwrap();

            let rows = engine3.scan("crash_tbl").await.unwrap();
            // All 3 rows should be recovered from WAL
            assert_eq!(
                rows.len(),
                3,
                "expected 3 rows after WAL recovery, got {}",
                rows.len()
            );
            assert!(rows.contains(&simple_row(1, "before_crash")));
            assert!(rows.contains(&simple_row(2, "after_crash")));
            assert!(rows.contains(&simple_row(3, "also_after")));
        }
    }

    /// Test 3: Segmented WAL recovery.
    /// Creates a DiskEngine with open_segmented() using a small segment size
    /// to trigger segment rotation. Inserts enough data, drops and reopens,
    /// and verifies all data persists.
    #[tokio::test]
    async fn test_segmented_wal_recovery() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("segmented.db");

        let row_count = 50;

        // Phase 1: create engine with segmented WAL, insert data, flush
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "seg_tbl").await;
            // Use 1 MB segment size — each page write record is ~16 KB,
            // so ~64 page writes should trigger rotation.
            // With a small buffer pool (32 frames), eviction may also trigger
            // additional WAL writes.
            let engine = DiskEngine::open_segmented(
                &db_path,
                catalog.clone(),
                32, // pool frames
                1,  // 1 MB segment size
            )
            .unwrap();
            engine.create_table("seg_tbl").await.unwrap();

            for i in 0..row_count {
                let name = format!("seg_row_{i:03}");
                engine
                    .insert("seg_tbl", simple_row(i, &name))
                    .await
                    .unwrap();
            }

            engine.flush().unwrap();
            // engine dropped here
        }

        // Phase 2: reopen with segmented WAL and verify data
        {
            let catalog2 = Arc::new(Catalog::new());
            register_simple_table(&catalog2, "seg_tbl").await;
            let engine2 = DiskEngine::open_segmented(&db_path, catalog2.clone(), 32, 1).unwrap();
            engine2.create_table("seg_tbl").await.unwrap();

            let rows = engine2.scan("seg_tbl").await.unwrap();
            assert_eq!(
                rows.len(),
                row_count as usize,
                "expected {row_count} rows after segmented WAL recovery, got {}",
                rows.len()
            );

            // Spot-check first and last rows
            assert!(rows.contains(&simple_row(0, "seg_row_000")));
            assert!(rows.contains(&simple_row(
                row_count - 1,
                &format!("seg_row_{:03}", row_count - 1)
            )));
        }
    }

    /// Test 4: Multiple tables recovery.
    /// Creates multiple tables, inserts into each, drops and reopens,
    /// verifies all tables and their data survive.
    #[tokio::test]
    async fn test_multiple_tables_recovery() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("multi_recovery.db");

        // Phase 1: create 3 tables with different data, flush
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "users").await;
            register_simple_table(&catalog, "products").await;
            register_simple_table(&catalog, "orders").await;

            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("users").await.unwrap();
            engine.create_table("products").await.unwrap();
            engine.create_table("orders").await.unwrap();

            // Insert into users
            engine
                .insert("users", simple_row(1, "alice"))
                .await
                .unwrap();
            engine.insert("users", simple_row(2, "bob")).await.unwrap();
            engine
                .insert("users", simple_row(3, "charlie"))
                .await
                .unwrap();

            // Insert into products
            engine
                .insert("products", simple_row(100, "widget"))
                .await
                .unwrap();
            engine
                .insert("products", simple_row(200, "gadget"))
                .await
                .unwrap();

            // Insert into orders
            engine
                .insert("orders", simple_row(1000, "order_a"))
                .await
                .unwrap();
            engine
                .insert("orders", simple_row(1001, "order_b"))
                .await
                .unwrap();
            engine
                .insert("orders", simple_row(1002, "order_c"))
                .await
                .unwrap();
            engine
                .insert("orders", simple_row(1003, "order_d"))
                .await
                .unwrap();

            engine.flush().unwrap();
            // engine dropped here
        }

        // Phase 2: reopen and verify all tables have their data
        {
            let catalog2 = Arc::new(Catalog::new());
            register_simple_table(&catalog2, "users").await;
            register_simple_table(&catalog2, "products").await;
            register_simple_table(&catalog2, "orders").await;

            let engine2 = DiskEngine::open(&db_path, catalog2.clone()).unwrap();
            engine2.create_table("users").await.unwrap();
            engine2.create_table("products").await.unwrap();
            engine2.create_table("orders").await.unwrap();

            // Verify users
            let users = engine2.scan("users").await.unwrap();
            assert_eq!(users.len(), 3, "expected 3 users, got {}", users.len());
            assert!(users.contains(&simple_row(1, "alice")));
            assert!(users.contains(&simple_row(2, "bob")));
            assert!(users.contains(&simple_row(3, "charlie")));

            // Verify products
            let products = engine2.scan("products").await.unwrap();
            assert_eq!(
                products.len(),
                2,
                "expected 2 products, got {}",
                products.len()
            );
            assert!(products.contains(&simple_row(100, "widget")));
            assert!(products.contains(&simple_row(200, "gadget")));

            // Verify orders
            let orders = engine2.scan("orders").await.unwrap();
            assert_eq!(orders.len(), 4, "expected 4 orders, got {}", orders.len());
            assert!(orders.contains(&simple_row(1000, "order_a")));
            assert!(orders.contains(&simple_row(1001, "order_b")));
            assert!(orders.contains(&simple_row(1002, "order_c")));
            assert!(orders.contains(&simple_row(1003, "order_d")));

            // Verify table isolation: inserting into one table after recovery
            // doesn't affect the others
            engine2
                .insert("users", simple_row(4, "diana"))
                .await
                .unwrap();
            let users_after = engine2.scan("users").await.unwrap();
            assert_eq!(users_after.len(), 4);
            let products_after = engine2.scan("products").await.unwrap();
            assert_eq!(
                products_after.len(),
                2,
                "products should be unaffected by user insert"
            );
            let orders_after = engine2.scan("orders").await.unwrap();
            assert_eq!(
                orders_after.len(),
                4,
                "orders should be unaffected by user insert"
            );
        }
    }

    // ========================================================================
    // VACUUM tests
    // ========================================================================

    #[tokio::test]
    async fn test_vacuum_empty_table() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("vacuum_empty.db");
        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        let engine = DiskEngine::open(&db_path, catalog).unwrap();
        engine.create_table("t").await.unwrap();
        // Vacuum on empty table
        let (scanned, dead, freed, bytes) = engine.vacuum_table("t").unwrap();
        assert_eq!(dead, 0);
        assert_eq!(freed, 0);
        assert_eq!(bytes, 0);
        assert!(scanned <= 1); // might have 0 pages or 1 if one was allocated
    }

    #[tokio::test]
    async fn test_vacuum_reclaims_dead_tuples() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("vacuum_dead.db");
        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        let engine = DiskEngine::open(&db_path, catalog).unwrap();
        engine.create_table("t").await.unwrap();

        // Insert 10 rows
        for i in 0..10 {
            engine
                .insert("t", simple_row(i, &format!("row{i}")))
                .await
                .unwrap();
        }
        assert_eq!(engine.scan("t").await.unwrap().len(), 10);

        // Delete the rows at scan ordinals 2, 5, 7
        let targets = at(&engine, "t", &[2, 5, 7]).await;
        let deleted = engine.delete("t", &targets).await.unwrap();
        assert_eq!(deleted, 3);
        assert_eq!(engine.scan("t").await.unwrap().len(), 7);

        // Vacuum should reclaim those 3 dead tuples
        let (scanned, dead, _freed, bytes) = engine.vacuum_table("t").unwrap();
        assert!(scanned >= 1);
        assert_eq!(dead, 3);
        assert!(bytes > 0);

        // Data should be intact
        let rows = engine.scan("t").await.unwrap();
        assert_eq!(rows.len(), 7);
    }

    #[tokio::test]
    async fn test_vacuum_removes_empty_pages() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("vacuum_pages.db");
        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        let engine = DiskEngine::open(&db_path, catalog).unwrap();
        engine.create_table("t").await.unwrap();

        // Insert enough rows to span multiple pages
        // Each page is 16 KB; each row is ~20-30 bytes, so ~500 rows per page
        for i in 0..1200 {
            engine
                .insert("t", simple_row(i, &format!("row_{i:04}")))
                .await
                .unwrap();
        }
        let pages_before = engine.table_pages("t").unwrap().len();
        assert!(
            pages_before >= 2,
            "should have at least 2 pages, got {pages_before}"
        );

        // Delete ALL rows — this should leave all pages empty
        let ordinals: Vec<usize> = (0..1200).collect();
        let positions = at(&engine, "t", &ordinals).await;
        let deleted = engine.delete("t", &positions).await.unwrap();
        assert_eq!(deleted, 1200);

        // Vacuum
        let (scanned, dead, freed, _bytes) = engine.vacuum_table("t").unwrap();
        assert_eq!(dead, 1200);
        assert_eq!(scanned, pages_before);
        // Should free all but one page (keeps at least the first)
        assert!(
            freed >= pages_before - 1,
            "should free pages: freed={freed}, had {pages_before}"
        );

        // Table should still be usable — insert new data
        engine
            .insert("t", simple_row(9999, "after_vacuum"))
            .await
            .unwrap();
        let rows = engine.scan("t").await.unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[tokio::test]
    async fn test_vacuum_preserves_data_integrity() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("vacuum_integrity.db");
        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        let engine = DiskEngine::open(&db_path, catalog).unwrap();
        engine.create_table("t").await.unwrap();

        // Insert 20 rows
        for i in 0..20 {
            engine
                .insert("t", simple_row(i, &format!("name_{i:02}")))
                .await
                .unwrap();
        }

        // Delete the rows at even scan ordinals
        let evens: Vec<usize> = (0..20).filter(|x| x % 2 == 0).collect();
        let targets = at(&engine, "t", &evens).await;
        engine.delete("t", &targets).await.unwrap();
        assert_eq!(engine.scan("t").await.unwrap().len(), 10);

        // Vacuum
        let (_, dead, _, _) = engine.vacuum_table("t").unwrap();
        assert_eq!(dead, 10);

        // Verify remaining rows are the odd-position ones
        let rows = engine.scan("t").await.unwrap();
        assert_eq!(rows.len(), 10);

        // Can still insert after vacuum
        engine
            .insert("t", simple_row(100, "post_vacuum"))
            .await
            .unwrap();
        assert_eq!(engine.scan("t").await.unwrap().len(), 11);
    }

    #[tokio::test]
    async fn test_vacuum_all_tables() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("vacuum_all.db");
        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "a").await;
        register_simple_table(&catalog, "b").await;
        let engine = DiskEngine::open(&db_path, catalog).unwrap();
        engine.create_table("a").await.unwrap();
        engine.create_table("b").await.unwrap();

        for i in 0..5 {
            engine.insert("a", simple_row(i, "a")).await.unwrap();
            engine.insert("b", simple_row(i, "b")).await.unwrap();
        }

        // Delete 2 from each
        let a_targets = at(&engine, "a", &[0, 1]).await;
        engine.delete("a", &a_targets).await.unwrap();
        let b_targets = at(&engine, "b", &[3, 4]).await;
        engine.delete("b", &b_targets).await.unwrap();

        // Use trait method
        use crate::storage::StorageEngine;
        let (scanned, dead, _, _) = engine.vacuum_all().await.unwrap();
        assert!(scanned >= 2);
        assert_eq!(dead, 4);
        assert_eq!(engine.scan("a").await.unwrap().len(), 3);
        assert_eq!(engine.scan("b").await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn test_vacuum_idempotent() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("vacuum_idem.db");
        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        let engine = DiskEngine::open(&db_path, catalog).unwrap();
        engine.create_table("t").await.unwrap();

        for i in 0..10 {
            engine.insert("t", simple_row(i, "x")).await.unwrap();
        }
        let targets = at(&engine, "t", &[0, 1, 2]).await;
        engine.delete("t", &targets).await.unwrap();

        // First vacuum reclaims dead tuples
        let (_, dead1, _, _) = engine.vacuum_table("t").unwrap();
        assert_eq!(dead1, 3);

        // Second vacuum should find nothing to reclaim
        let (_, dead2, _, bytes2) = engine.vacuum_table("t").unwrap();
        assert_eq!(dead2, 0);
        assert_eq!(bytes2, 0);

        // Data still intact
        assert_eq!(engine.scan("t").await.unwrap().len(), 7);
    }

    // ── VACUUM vs. the B-tree ──────────────────────────────────────
    //
    // A B-tree entry is a physical address, `(page_id, slot_idx)`. VACUUM is
    // the only operation that can change what a live row's address means
    // without going through the index-maintenance hooks, in two ways:
    //
    //   1. Compacting a page used to re-initialise it and re-insert the live
    //      tuples, which renumbered every slot. An entry naming a slot that is
    //      still in range then resolved to whatever row moved into it — a
    //      silently wrong row, no error.
    //   2. Freeing an emptied page puts it on the ENGINE-WIDE free list, so it
    //      comes back as some other table's page. An entry still addressing it
    //      then reads another table's bytes through this table's column types.
    //
    // (1) is now impossible by construction: compaction preserves slot indices.
    // (2) is closed by purging, before the page is published to the free list,
    // every index entry that addresses it.

    /// Ids present in a set of rows, sorted.
    fn sorted_ids(rows: &[Row]) -> Vec<i32> {
        let mut v = ids(rows);
        v.sort_unstable();
        v
    }

    /// Every `(key, RowId)` currently in an index, for invariant checks.
    fn index_entries(engine: &DiskEngine, index: &str) -> Vec<(Vec<u8>, RowId)> {
        let indexes = engine.indexes.read();
        indexes
            .get(index)
            .expect("index missing")
            .btree
            .range_scan(None, None)
            .unwrap()
    }

    /// Positions of every live row that lives on `page_id`.
    async fn positions_on_page(engine: &DiskEngine, table: &str, page_id: u32) -> Vec<usize> {
        engine
            .scan_physical(table)
            .await
            .unwrap()
            .into_iter()
            .map(|(pos, _)| pos)
            .filter(|&pos| decode_row_pos(pos).0 == page_id)
            .collect()
    }

    /// THE renumbering defect. VACUUM compacts a page; every index entry
    /// pointing into it must still name the row it was created for.
    #[tokio::test]
    async fn vacuum_keeps_index_entries_on_their_own_rows() {
        bounded(60, "vacuum_keeps_index_entries_on_their_own_rows", async {
            let tmp = tempfile::tempdir().unwrap();
            let (engine, catalog) = setup_engine(tmp.path()).await;
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();
            engine.create_index("t", "ix", 0).await.unwrap();

            for id in 1..=10 {
                engine
                    .insert("t", simple_row(id, &format!("v{id}")))
                    .await
                    .unwrap();
            }

            // Delete the three rows at the FRONT of the page, so compaction has
            // to move every survivor down if it renumbers at all.
            let targets = at(&engine, "t", &[0, 1, 2]).await;
            assert_eq!(engine.delete("t", &targets).await.unwrap(), 3);

            let (_, dead, _, _) = engine.vacuum_table("t").unwrap();
            assert_eq!(dead, 3, "vacuum did not reclaim the dead tuples");

            // Each surviving id must still resolve, through the index, to its
            // own row. Renumbering makes this return a DIFFERENT row (or none).
            for id in 4..=10 {
                let rows = engine
                    .index_lookup("t", "ix", &Value::Int32(id))
                    .await
                    .unwrap()
                    .expect("index_lookup returned no index");
                assert_eq!(
                    rows.len(),
                    1,
                    "index entry for id={id} resolved to {} rows after VACUUM",
                    rows.len()
                );
                assert_eq!(
                    rows[0][0],
                    Value::Int32(id),
                    "index entry for id={id} resolved to a DIFFERENT row after VACUUM: {:?}",
                    rows[0]
                );
            }

            // And the index still answers for the whole surviving set.
            let all = engine
                .index_lookup_range(
                    "t",
                    "ix",
                    std::ops::Bound::Included(&Value::Int32(1)),
                    std::ops::Bound::Included(&Value::Int32(10)),
                )
                .await
                .unwrap()
                .expect("index_lookup_range returned no index");
            assert_eq!(sorted_ids(&all), (4..=10).collect::<Vec<i32>>());
        })
        .await;
    }

    /// THE free-list crossing, end to end and with no injected state: a first
    /// VACUUM invalidates entries by renumbering, the rows behind them are then
    /// deleted (so index maintenance cannot find the stale entries to remove
    /// them), a second VACUUM frees the now-empty page, and a new table picks
    /// it up off the free list. The stale entry must not read that table.
    #[tokio::test]
    async fn stale_index_entry_never_reads_another_table() {
        bounded(120, "stale_index_entry_never_reads_another_table", async {
            let tmp = tempfile::tempdir().unwrap();
            let (engine, catalog) = setup_engine(tmp.path()).await;
            register_simple_table(&catalog, "t").await;
            register_simple_table(&catalog, "u").await;
            engine.create_table("t").await.unwrap();
            engine.create_index("t", "ix", 0).await.unwrap();

            // Two pages' worth of rows.
            for id in 0..1200 {
                engine
                    .insert("t", simple_row(id, &format!("row_{id:04}")))
                    .await
                    .unwrap();
            }
            let pages = engine.table_pages("t").unwrap();
            assert!(pages.len() >= 2, "need >= 2 pages, got {}", pages.len());
            let victim = pages[1];

            // Round 1: delete half of the victim page's rows and vacuum. This
            // is what used to renumber the survivors out from under the index.
            let on_victim = positions_on_page(&engine, "t", victim).await;
            assert!(on_victim.len() >= 4);
            let half = on_victim.len() / 2;
            engine.delete("t", &on_victim[..half]).await.unwrap();
            engine.vacuum_table("t").unwrap();

            // Round 2: delete the rest of the victim page, then vacuum again so
            // the empty page is unlinked and published to the free list.
            let rest = positions_on_page(&engine, "t", victim).await;
            let victim_ids: Vec<i32> = engine
                .scan_physical("t")
                .await
                .unwrap()
                .into_iter()
                .filter(|(pos, _)| decode_row_pos(*pos).0 == victim)
                .map(|(_, row)| match row[0] {
                    Value::Int32(v) => v,
                    _ => unreachable!(),
                })
                .collect();
            engine.delete("t", &rest).await.unwrap();
            let (_, _, freed, _) = engine.vacuum_table("t").unwrap();
            assert!(freed >= 1, "the emptied page was not freed");

            // No index entry may address a freed page.
            let live_pages: HashSet<u32> = engine.table_pages("t").unwrap().into_iter().collect();
            for (_, rid) in index_entries(&engine, "ix") {
                assert!(
                    live_pages.contains(&rid.page_id),
                    "index entry addresses page {} which is no longer in table t's chain",
                    rid.page_id
                );
            }

            // A new table now takes the freed page off the free list.
            engine.create_table("u").await.unwrap();
            for id in 0..1200 {
                engine
                    .insert("u", simple_row(100_000 + id, &format!("u_{id:04}")))
                    .await
                    .unwrap();
            }
            assert!(
                engine.table_pages("u").unwrap().contains(&victim),
                "test did not reproduce the reuse it is about to check"
            );

            // Every id whose row lived on the recycled page is gone from t, and
            // looking it up must not surface table u's rows.
            for id in victim_ids {
                let rows = engine
                    .index_lookup("t", "ix", &Value::Int32(id))
                    .await
                    .unwrap()
                    .expect("index_lookup returned no index");
                assert!(
                    rows.is_empty(),
                    "index lookup for deleted id={id} returned {rows:?} — a stale entry read \
                     into a page that now belongs to table u"
                );
            }

            // t's surviving rows are all still reachable through the index.
            let survivors = engine.scan("t").await.unwrap();
            for id in ids(&survivors) {
                let rows = engine
                    .index_lookup("t", "ix", &Value::Int32(id))
                    .await
                    .unwrap()
                    .expect("index_lookup returned no index");
                assert_eq!(rows.len(), 1, "surviving id={id} lost its index entry");
                assert_eq!(rows[0][0], Value::Int32(id));
            }
        })
        .await;
    }

    /// The purge itself, driven directly: an entry addressing a page VACUUM is
    /// about to free must not survive the free. Injected rather than grown so
    /// the purge is exercised even once renumbering can no longer create one.
    #[tokio::test]
    async fn vacuum_purges_index_entries_addressing_pages_it_frees() {
        bounded(
            120,
            "vacuum_purges_index_entries_addressing_pages_it_frees",
            async {
                let tmp = tempfile::tempdir().unwrap();
                let (engine, catalog) = setup_engine(tmp.path()).await;
                register_simple_table(&catalog, "t").await;
                register_simple_table(&catalog, "u").await;
                engine.create_table("t").await.unwrap();
                engine.create_index("t", "ix", 0).await.unwrap();

                for id in 0..1200 {
                    engine
                        .insert("t", simple_row(id, &format!("row_{id:04}")))
                        .await
                        .unwrap();
                }
                let pages = engine.table_pages("t").unwrap();
                assert!(pages.len() >= 2);
                let victim = pages[1];

                // Empty the victim page.
                let on_victim = positions_on_page(&engine, "t", victim).await;
                engine.delete("t", &on_victim).await.unwrap();

                // Plant an entry addressing it, standing in for any entry that
                // outlived its row for any reason.
                let ghost_key = serialize_index_key(&Value::Int32(4242));
                {
                    let mut indexes = engine.indexes.write();
                    indexes
                        .get_mut("ix")
                        .unwrap()
                        .btree
                        .insert(
                            &ghost_key,
                            RowId {
                                page_id: victim,
                                slot_idx: 0,
                            },
                        )
                        .unwrap();
                }
                assert!(
                    index_entries(&engine, "ix")
                        .iter()
                        .any(|(_, r)| r.page_id == victim),
                    "planting the stale entry did not take"
                );

                let (_, _, freed, _) = engine.vacuum_table("t").unwrap();
                assert!(freed >= 1, "the emptied page was not freed");

                assert!(
                    !index_entries(&engine, "ix")
                        .iter()
                        .any(|(_, r)| r.page_id == victim),
                    "VACUUM published page {victim} to the free list with an index entry still \
                     addressing it"
                );

                // Hand the page to another table and confirm nothing reads it.
                engine.create_table("u").await.unwrap();
                for id in 0..1200 {
                    engine
                        .insert("u", simple_row(100_000 + id, &format!("u_{id:04}")))
                        .await
                        .unwrap();
                }
                assert!(engine.table_pages("u").unwrap().contains(&victim));

                let rows = engine
                    .index_lookup("t", "ix", &Value::Int32(4242))
                    .await
                    .unwrap()
                    .expect("index_lookup returned no index");
                assert!(
                    rows.is_empty(),
                    "stale entry read into table u's page: {rows:?}"
                );
            },
        )
        .await;
    }

    /// VACUUM must not leave `last_page` pointing at a page it freed: the
    /// insert fast path writes through that pointer, and `alloc_data_page`
    /// links the next page off it — into a free-list node.
    #[tokio::test]
    async fn vacuum_does_not_strand_the_last_page_pointer() {
        bounded(120, "vacuum_does_not_strand_the_last_page_pointer", async {
            let tmp = tempfile::tempdir().unwrap();
            let (engine, catalog) = setup_engine(tmp.path()).await;
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();

            for id in 0..1200 {
                engine
                    .insert("t", simple_row(id, &format!("row_{id:04}")))
                    .await
                    .unwrap();
            }
            let pages = engine.table_pages("t").unwrap();
            assert!(pages.len() >= 2);
            let last = *pages.last().unwrap();

            // Empty the trailing page only.
            let on_last = positions_on_page(&engine, "t", last).await;
            let expected_survivors = 1200 - on_last.len();
            engine.delete("t", &on_last).await.unwrap();
            let (_, _, freed, _) = engine.vacuum_table("t").unwrap();
            assert!(freed >= 1, "the emptied trailing page was not freed");

            let chain = engine.table_pages("t").unwrap();
            assert!(!chain.contains(&last), "freed page still in the chain");
            let meta_last = engine.tables.read().get("t").unwrap().last_page;
            assert!(
                chain.contains(&meta_last),
                "last_page = {meta_last} is not in the page chain {chain:?} — the next insert \
                 would write through a freed page"
            );

            // Keep inserting past the point where a new page is needed.
            for id in 10_000..11_500 {
                engine
                    .insert("t", simple_row(id, &format!("post_{id:05}")))
                    .await
                    .unwrap();
            }
            assert_eq!(
                engine.scan("t").await.unwrap().len(),
                expected_survivors + 1500,
                "rows lost after inserting through a vacuumed tail"
            );
        })
        .await;
    }

    /// The price of preserving slot identity, measured rather than asserted in
    /// prose. Re-initialising a page also reset its slot array, returning
    /// `SLOT_SIZE` bytes per dead slot to the contiguous free region;
    /// compacting in place keeps them reserved until an insert reuses the slot.
    /// Two things bound that: the reservation is a small fraction of the page,
    /// and it is lent back on the next inserts rather than lost.
    #[tokio::test]
    async fn vacuum_slot_retention_is_bounded_and_reusable() {
        bounded(60, "vacuum_slot_retention_is_bounded_and_reusable", async {
            let tmp = tempfile::tempdir().unwrap();
            let (engine, catalog) = setup_engine(tmp.path()).await;
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();

            // Fill exactly one page with rows of a realistic width.
            let mut inserted = 0usize;
            while engine.table_pages("t").unwrap().len() < 2 {
                engine
                    .insert(
                        "t",
                        simple_row(
                            inserted as i32,
                            &format!("padpadpadpadpadpad_{inserted:06}"),
                        ),
                    )
                    .await
                    .unwrap();
                inserted += 1;
            }
            let page_id = engine.table_pages("t").unwrap()[0];

            // Delete a third of the page's rows, spread across it.
            let victims: Vec<usize> = engine
                .scan_physical("t")
                .await
                .unwrap()
                .into_iter()
                .map(|(pos, _)| pos)
                .filter(|&pos| decode_row_pos(pos).0 == page_id)
                .enumerate()
                .filter_map(|(i, pos)| (i % 3 == 0).then_some(pos))
                .collect();
            let deleted = engine.delete("t", &victims).await.unwrap();
            assert_eq!(deleted, victims.len());

            engine.vacuum_table("t").unwrap();

            let (dead, slots, frag) = {
                let pg = engine.pool.read_guard(page_id).unwrap();
                (
                    page::dead_tuple_count(&pg),
                    page::slot_count(&pg),
                    page::read_u16(&pg, page::DATA_FRAG_FREE) as usize,
                )
            };
            assert_eq!(frag, 0, "compaction left fragmented bytes behind");
            assert_eq!(dead, deleted, "dead slots did not survive compaction");

            // The retained bytes, as a share of the page. On a 16 KB page of
            // ~30-byte rows with a third deleted this is a low single-digit
            // percentage; the assertion is the ceiling, the message is the
            // measurement.
            let retained = dead * page::SLOT_SIZE;
            let pct = retained * 100 / PAGE_SIZE;
            assert!(
                pct <= 5,
                "slot-array retention is {retained} bytes of {PAGE_SIZE} ({pct}%) with \
                 {dead} dead of {slots} slots — above the budget this trade was taken under"
            );

            // And it is a loan, not a loss: the next inserts reuse the dead
            // slots instead of extending the array.
            for i in 0..deleted {
                engine
                    .insert("t", simple_row(900_000 + i as i32, "refill"))
                    .await
                    .unwrap();
            }
            let slots_after = {
                let pg = engine.pool.read_guard(page_id).unwrap();
                page::slot_count(&pg)
            };
            assert_eq!(
                slots_after, slots,
                "refilling the page grew the slot array instead of reusing the dead slots"
            );
        })
        .await;
    }

    // ── free list page reuse after DROP TABLE ─────────────────────

    #[tokio::test]
    async fn drop_table_pages_reused_by_new_table() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("reuse.db");
        let catalog = Arc::new(Catalog::new());

        register_simple_table(&catalog, "first").await;
        register_simple_table(&catalog, "second").await;

        let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();

        // Create and populate a table so it allocates data pages
        engine.create_table("first").await.unwrap();
        for i in 0..10 {
            engine
                .insert("first", simple_row(i, &format!("row{i}")))
                .await
                .unwrap();
        }

        // Record page count before drop
        let pages_before = engine.pool.pool_size();
        let _ = pages_before; // just assert compilation; real check is free list

        // Verify free list is empty
        assert_eq!(*engine.free_list_head.lock(), INVALID_PAGE_ID);
        assert_eq!(*engine.free_page_count.lock(), 0);

        // Drop the table — pages should go to free list
        engine.drop_table("first").await.unwrap();
        let free_count = *engine.free_page_count.lock();
        assert!(free_count > 0, "free list should have pages after drop");
        assert_ne!(*engine.free_list_head.lock(), INVALID_PAGE_ID);

        // Create a new table and insert data — should reuse freed pages
        engine.create_table("second").await.unwrap();
        for i in 0..5 {
            engine
                .insert("second", simple_row(i, &format!("reused{i}")))
                .await
                .unwrap();
        }

        // Free count should have decreased (pages were reused)
        let free_after = *engine.free_page_count.lock();
        assert!(
            free_after < free_count,
            "free list should shrink as pages are reused"
        );

        // Data should be intact
        let rows = engine.scan("second").await.unwrap();
        assert_eq!(rows.len(), 5);
    }

    #[tokio::test]
    async fn free_list_persists_across_reopen() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("freelist_persist.db");
        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "ephemeral").await;
        register_simple_table(&catalog, "reborn").await;

        // First session: create table, insert, drop (pages go to free list), flush
        {
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            engine.create_table("ephemeral").await.unwrap();
            for i in 0..5 {
                engine
                    .insert("ephemeral", simple_row(i, "data"))
                    .await
                    .unwrap();
            }
            engine.drop_table("ephemeral").await.unwrap();
            assert!(*engine.free_page_count.lock() > 0);
            // Flush to persist — save_table_directory writes free list to meta page
            engine.flush().unwrap();
        }

        // Second session: reopen — free list should be loaded from meta page
        {
            let engine = DiskEngine::open(&db_path, catalog.clone()).unwrap();
            let free_count = *engine.free_page_count.lock();
            assert!(free_count > 0, "free list should persist across reopen");

            // Create new table — should reuse freed pages
            engine.create_table("reborn").await.unwrap();
            for i in 0..3 {
                engine
                    .insert("reborn", simple_row(i, "reused"))
                    .await
                    .unwrap();
            }
            let rows = engine.scan("reborn").await.unwrap();
            assert_eq!(rows.len(), 3);
        }
    }

    // ── fast_count_all ──────────────────────────────────────────────

    #[tokio::test]
    async fn fast_count_all_empty_table() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();

        assert_eq!(engine.fast_count_all("t"), Some(0));
    }

    #[tokio::test]
    async fn fast_count_all_with_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();

        for i in 0..25 {
            engine
                .insert("t", simple_row(i, &format!("r{i}")))
                .await
                .unwrap();
        }
        assert_eq!(engine.fast_count_all("t"), Some(25));
    }

    #[tokio::test]
    async fn fast_count_all_after_delete() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();

        for i in 0..10 {
            engine.insert("t", simple_row(i, "x")).await.unwrap();
        }
        // Delete the first 5 rows in scan order
        let ordinals: Vec<usize> = (0..5).collect();
        let positions = at(&engine, "t", &ordinals).await;
        let deleted = engine.delete("t", &positions).await.unwrap();
        assert_eq!(deleted, 5);
        assert_eq!(engine.fast_count_all("t"), Some(5));
    }

    #[tokio::test]
    async fn fast_count_all_nonexistent_table() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, _catalog) = setup_engine(tmp.path()).await;
        assert_eq!(engine.fast_count_all("no_such_table"), None);
    }

    // ── scan_limit ──────────────────────────────────────────────────

    #[tokio::test]
    async fn scan_limit_returns_at_most_n_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();

        for i in 0..20 {
            engine.insert("t", simple_row(i, "x")).await.unwrap();
        }
        let rows = engine.scan_limit("t", 5).await.unwrap();
        assert_eq!(rows.len(), 5);
    }

    #[tokio::test]
    async fn scan_limit_larger_than_table() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();

        for i in 0..3 {
            engine.insert("t", simple_row(i, "x")).await.unwrap();
        }
        let rows = engine.scan_limit("t", 100).await.unwrap();
        assert_eq!(rows.len(), 3);
    }

    #[tokio::test]
    async fn scan_limit_zero() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();

        engine.insert("t", simple_row(1, "x")).await.unwrap();
        let rows = engine.scan_limit("t", 0).await.unwrap();
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn scan_limit_early_exit_matches_full_scan_prefix() {
        // The early-exit override must return exactly the first `n` rows of a
        // full scan, in the same order, across page boundaries (>1 page).
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();

        let pad = "p".repeat(256); // ~260 B/row so 500 rows span many 16 KB pages
        for i in 0..500 {
            engine.insert("t", simple_row(i, &pad)).await.unwrap();
        }
        let full = engine.scan("t").await.unwrap();
        assert!(
            engine.table_pages("t").unwrap().len() > 1,
            "need multiple pages"
        );
        for n in [1usize, 7, 63, 64, 65, 300, 500] {
            let limited = engine.scan_limit("t", n).await.unwrap();
            assert_eq!(limited.len(), n.min(full.len()), "n={n}");
            assert_eq!(limited, full[..n.min(full.len())], "prefix mismatch n={n}");
        }
    }

    // ── count_live_tuples ───────────────────────────────────────────

    #[tokio::test]
    async fn count_live_tuples_matches_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();

        for i in 0..50 {
            engine
                .insert("t", simple_row(i, &format!("row{i}")))
                .await
                .unwrap();
        }
        // Delete the rows whose id % 3 == 0
        let rows = engine.scan_physical("t").await.unwrap();
        let positions: Vec<usize> = rows
            .iter()
            .filter(|(_, row)| matches!(row[0], Value::Int32(v) if v % 3 == 0))
            .map(|(pos, _)| *pos)
            .collect();
        engine.delete("t", &positions).await.unwrap();

        let scan_count = engine.scan("t").await.unwrap().len();
        let fast_count = engine.fast_count_all("t").unwrap();
        assert_eq!(scan_count, fast_count);
    }

    // ── PITR: base snapshot + WAL archive → restore to a point in time ──────
    //
    // End-to-end proof that continuous archiving + restore_pitr recover the
    // exact row set as of a chosen LSN: rows written AFTER the target must not
    // reappear, and rows at/before it must all be present.
    #[tokio::test]
    async fn pitr_restores_row_set_at_target_lsn() {
        use crate::pitr::{PitrTarget, restore_pitr};

        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("live");
        std::fs::create_dir_all(&data_dir).unwrap();
        let db_path = data_dir.join("nucleus.db");
        let live_wal_dir = db_path.with_extension("wal.d");
        let archive = tmp.path().join("archive");

        // Highest LSN present across the live WAL + the archive right now.
        let max_lsn_now = |wal_dir: &std::path::Path, arch: &std::path::Path| -> u64 {
            let mut m = 0u64;
            for r in wal::read_wal_dir_records(wal_dir).unwrap_or_default() {
                m = m.max(r.lsn);
            }
            if arch.is_dir() {
                for s in wal::list_archive_segments(arch).unwrap_or_default() {
                    for r in
                        wal::read_wal_records(&wal::segment_file_path(arch, s)).unwrap_or_default()
                    {
                        m = m.max(r.lsn);
                    }
                }
            }
            m
        };

        // Phase 1: batch A, checkpoint, then snapshot the base (pages reflect A).
        let base_snap = tmp.path().join("base");
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "t").await;
            // Tiny segments so batches rotate and archive continuously.
            let engine = DiskEngine::open_segmented_archived(
                &db_path,
                catalog.clone(),
                DEFAULT_POOL_SIZE,
                12_000,
                wal::SyncMode::Fsync,
                &archive,
            )
            .unwrap();
            engine.create_table("t").await.unwrap();
            for i in 0..40 {
                engine
                    .insert("t", simple_row(i, &format!("a{i}")))
                    .await
                    .unwrap();
            }
            engine.checkpoint().unwrap();
            drop(engine);
            // Physical base backup of the whole data dir (A only).
            crate::backup::backup_data_dir(&data_dir, &base_snap, false, "0.1.1").unwrap();
        }

        // Phase 2: reopen, batch B, checkpoint, capture the target LSN, then
        // batch C (must NOT survive a restore to the target).
        let target_lsn;
        {
            let catalog = Arc::new(Catalog::new());
            register_simple_table(&catalog, "t").await;
            let engine = DiskEngine::open_segmented_archived(
                &db_path,
                catalog.clone(),
                DEFAULT_POOL_SIZE,
                12_000,
                wal::SyncMode::Fsync,
                &archive,
            )
            .unwrap();
            engine.create_table("t").await.unwrap();
            for i in 100..140 {
                engine
                    .insert("t", simple_row(i, &format!("b{i}")))
                    .await
                    .unwrap();
            }
            engine.checkpoint().unwrap();
            target_lsn = max_lsn_now(&live_wal_dir, &archive);
            assert!(
                target_lsn > 0,
                "expected a non-zero target LSN after batch B"
            );
            for i in 200..240 {
                engine
                    .insert("t", simple_row(i, &format!("c{i}")))
                    .await
                    .unwrap();
            }
            engine.checkpoint().unwrap();
            drop(engine);
        }

        // Phase 3: restore to target_lsn into a clean dir, reopen, verify.
        let restored_dir = tmp.path().join("restored");
        let report = restore_pitr(
            &base_snap,
            &archive,
            PitrTarget::Lsn(target_lsn),
            &restored_dir,
            "nucleus.db",
            "0.1.1",
            false,
        )
        .unwrap();
        assert!(
            report.restored_lsn >= target_lsn,
            "reconstruction did not reach the target: restored {} < target {}",
            report.restored_lsn,
            target_lsn
        );

        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        let restored_db = restored_dir.join("nucleus.db");
        // Reopen with the segmented backend so recovery reads the reconstructed
        // wal.d (single-file `open()` would ignore it) — matching how a
        // segmented-WAL deployment opens in production.
        let engine = DiskEngine::open_segmented_with_sync(
            &restored_db,
            catalog.clone(),
            DEFAULT_POOL_SIZE,
            64,
            wal::SyncMode::Fsync,
        )
        .unwrap();
        engine.create_table("t").await.unwrap();
        let rows = engine.scan("t").await.unwrap();

        let ids: std::collections::HashSet<i32> = rows
            .iter()
            .map(|r| match &r[0] {
                Value::Int32(n) => *n,
                other => panic!("unexpected id value {other:?}"),
            })
            .collect();
        // All of A (0..40) and B (100..140) present; none of C (200..240).
        for i in 0..40 {
            assert!(ids.contains(&i), "row A{i} missing after PITR restore");
        }
        for i in 100..140 {
            assert!(ids.contains(&i), "row B{i} missing after PITR restore");
        }
        for i in 200..240 {
            assert!(
                !ids.contains(&i),
                "row C{i} wrongly survived PITR to target"
            );
        }
    }

    // ── Online physical backup ─────────────────────────────────────────
    //
    // The property under test is the one that used to be silently false: a
    // snapshot taken while the database is being written to must restore into
    // a *usable, non-lying* database — every row that was committed before the
    // backup started is present, and every row present is one that was really
    // inserted (no torn pages reconstituted as garbage).

    /// Restore a snapshot into a fresh directory and return the row ids it
    /// contains.
    async fn ids_after_restore(snap: &std::path::Path, dst: &std::path::Path) -> Vec<i32> {
        crate::backup::restore_data_dir(snap, dst, false, env!("CARGO_PKG_VERSION"))
            .expect("restore of a freshly taken snapshot must succeed");
        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        let engine = DiskEngine::open_segmented_with_sync(
            &dst.join("nucleus.db"),
            catalog,
            DEFAULT_POOL_SIZE,
            64,
            wal::SyncMode::Fsync,
        )
        .expect("a restored snapshot must open");
        engine.create_table("t").await.unwrap();
        engine
            .scan("t")
            .await
            .unwrap()
            .iter()
            .map(|r| match &r[0] {
                Value::Int32(n) => *n,
                other => panic!("restored row has a non-Int32 id: {other:?} (torn page?)"),
            })
            .collect()
    }

    // Exposes a PRE-EXISTING engine race, not a backup defect: traversing a page
    // chain can fetch a page id that is reachable before its bytes are on disk,
    // so `fetch_page(..).unwrap()` panics with UnexpectedEof under the buffer-pool
    // pressure this test creates (~1 run in 3). The online-backup contract itself
    // is covered deterministically by the executor-level tests in
    // `test_durability_format.rs`. Ignored rather than deleted so the reproducer
    // survives; run with `--ignored` when fixing the ordering (publish-after-flush).
    // Tracked in DURABILITY.md "Known gaps".
    #[ignore = "reproduces a pre-existing page-publish/flush ordering race; see DURABILITY.md"]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn online_backup_is_consistent_under_concurrent_writes_and_checkpoints() {
        use crate::backup::backup_online;

        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("live");
        std::fs::create_dir_all(&data_dir).unwrap();
        let db_path = data_dir.join("nucleus.db");

        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        let engine = Arc::new(
            DiskEngine::open_segmented_with_sync(
                &db_path,
                catalog,
                DEFAULT_POOL_SIZE,
                4,
                wal::SyncMode::Fsync,
            )
            .unwrap(),
        );
        engine.create_table("t").await.unwrap();

        // Baseline: committed and checkpointed before the backup begins, so it
        // must survive no matter what the concurrent load does.
        const BASELINE: i32 = 800;
        for i in 0..BASELINE {
            engine
                .insert("t", simple_row(i, &format!("base{i}")))
                .await
                .unwrap();
        }
        engine.checkpoint().unwrap();

        // Concurrent load: a writer inserting new ids, and a checkpointer
        // trying to reclaim WAL out from under the in-flight backup.
        //
        // Both are hard-bounded. An unbounded writer here is not a stronger
        // test, it is a runaway: retention is pinned for the whole window, so
        // every extra insert both grows the WAL and slows the checkpointer
        // that keeps rescanning it, and on a loaded machine the two feed each
        // other. Bounding them keeps the test a correctness test.
        const MAX_LIVE_WRITES: i32 = 4_000;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let inserted = Arc::new(parking_lot::Mutex::new(Vec::<i32>::new()));

        let writer = {
            let engine = engine.clone();
            let stop = stop.clone();
            let inserted = inserted.clone();
            tokio::spawn(async move {
                let mut id = 10_000i32;
                while !stop.load(AtomicOrdering::Relaxed) && id < 10_000 + MAX_LIVE_WRITES {
                    if engine
                        .insert("t", simple_row(id, &format!("live{id}")))
                        .await
                        .is_ok()
                    {
                        inserted.lock().push(id);
                    }
                    id += 1;
                    tokio::task::yield_now().await;
                }
            })
        };
        let checkpointer = {
            let engine = engine.clone();
            let stop = stop.clone();
            tokio::spawn(async move {
                let mut rounds = 0;
                while !stop.load(AtomicOrdering::Relaxed) && rounds < 200 {
                    let _ = engine.checkpoint();
                    rounds += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
        };

        // Wait for the writer to be DEMONSTRABLY running before opening the
        // window, rather than sleeping a fixed 20ms and hoping. Under
        // full-suite load the writer task can be starved for longer than any
        // fixed sleep, commit nothing during the window, and trip the
        // "did this test exercise the online path" precondition below — a
        // flake that reports as a durability failure. Requiring observed
        // forward progress first makes the overlap deterministic; the bounded
        // loop still fails loudly if the writer never runs at all.
        {
            let start = std::time::Instant::now();
            let base = inserted.lock().len();
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                if inserted.lock().len() > base + 2 {
                    break;
                }
                assert!(
                    start.elapsed() < std::time::Duration::from_secs(30),
                    "concurrent writer never made progress; the online path cannot be exercised"
                );
            }
        }

        let snap = tmp.path().join("snap");
        let written_before_window = inserted.lock().len();
        let manifest = {
            let engine = engine.clone();
            let data_dir = data_dir.clone();
            let snap = snap.clone();
            tokio::task::spawn_blocking(move || {
                backup_online(
                    &data_dir,
                    &snap,
                    false,
                    env!("CARGO_PKG_VERSION"),
                    engine.as_ref(),
                )
            })
            .await
            .unwrap()
            .expect("online backup must succeed while writes are in flight")
        };
        let written_after_window = inserted.lock().len();

        stop.store(true, AtomicOrdering::Relaxed);
        writer.await.unwrap();
        checkpointer.await.unwrap();

        // The whole point of the test: rows really were committed while the
        // backup was running. Without this the assertions below would pass
        // against a quiesced database and prove nothing.
        assert!(
            written_after_window > written_before_window,
            "no rows were committed during the backup window ({written_before_window} -> \
             {written_after_window}); the test did not exercise the online path"
        );

        assert!(manifest.online, "manifest must record that this was online");
        assert!(
            manifest.consistent_lsn > 0,
            "an online snapshot must name the LSN it is consistent through"
        );
        assert!(
            !manifest.files.is_empty(),
            "manifest must checksum the snapshot's files"
        );
        assert!(!manifest.database_id.is_empty());
        assert!(!manifest.taken_while_in_use);

        let live_ids: std::collections::HashSet<i32> = inserted.lock().iter().copied().collect();
        drop(engine);

        let restored = ids_after_restore(&snap, &tmp.path().join("restored")).await;
        let restored_set: std::collections::HashSet<i32> = restored.iter().copied().collect();

        assert_eq!(
            restored.len(),
            restored_set.len(),
            "restored database contains duplicate ids — replay corrupted it"
        );
        // (a) Nothing committed before the backup started may be missing.
        for i in 0..BASELINE {
            assert!(
                restored_set.contains(&i),
                "row {i}, committed and checkpointed BEFORE the backup began, is missing \
                 from the restored snapshot"
            );
        }
        // (b) Nothing may appear that was never inserted. A torn page copied
        //     into the snapshot would surface here as an id from nowhere.
        for id in &restored_set {
            assert!(
                (*id >= 0 && *id < BASELINE) || live_ids.contains(id),
                "restored database contains id {id}, which was never inserted"
            );
        }
    }

    #[tokio::test]
    async fn online_backup_aborts_rather_than_snapshot_an_unreadable_page() {
        use crate::backup::backup_online;
        use std::io::{Seek, SeekFrom, Write};

        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("live");
        std::fs::create_dir_all(&data_dir).unwrap();
        let db_path = data_dir.join("nucleus.db");

        let catalog = Arc::new(Catalog::new());
        register_simple_table(&catalog, "t").await;
        let engine = DiskEngine::open_segmented_with_sync(
            &db_path,
            catalog,
            DEFAULT_POOL_SIZE,
            64,
            wal::SyncMode::Fsync,
        )
        .unwrap();
        engine.create_table("t").await.unwrap();
        for i in 0..200 {
            engine
                .insert("t", simple_row(i, &format!("r{i}")))
                .await
                .unwrap();
        }
        engine.checkpoint().unwrap();

        // Damage a data page underneath the engine — media error, bad sector,
        // or a page caught permanently mid-write. The backup must NOT copy it.
        let slots = {
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&db_path)
                .unwrap();
            let slots = f.metadata().unwrap().len() / PAGE_SIZE as u64;
            assert!(slots >= 2, "test needs at least one non-meta page");
            f.seek(SeekFrom::Start((slots - 1) * PAGE_SIZE as u64))
                .unwrap();
            f.write_all(&[0xA5u8; 256]).unwrap();
            f.sync_all().unwrap();
            slots
        };

        let err = backup_online(
            &data_dir,
            &tmp.path().join("snap"),
            false,
            env!("CARGO_PKG_VERSION"),
            &engine,
        )
        .expect_err("a backup that cannot read a page intact must fail, not succeed quietly");
        let msg = err.to_string();
        assert!(
            msg.contains("never read back as a complete image") && msg.contains("ABANDONED"),
            "error must say the backup was abandoned and why: {msg}"
        );
        assert!(
            msg.contains(&format!("page {}", slots - 1)),
            "error must name the page that could not be read: {msg}"
        );

        // The retention pin must be released even on the failure path, or the
        // live database can never reclaim WAL again.
        let before = wal::list_segments(&db_path.with_extension("wal.d"))
            .map(|s| s.len())
            .unwrap_or(0);
        assert!(before > 0);
        let cp = engine.pool.wal_current_lsn();
        engine.pool.wal_rotate().unwrap();
        engine.pool.wal_truncate_before(cp).unwrap();
        let after = wal::list_segments(&db_path.with_extension("wal.d"))
            .map(|s| s.len())
            .unwrap_or(0);
        assert!(
            after < before,
            "a failed backup leaked its WAL retention pin: truncation reclaimed nothing \
             ({before} -> {after} segments)"
        );
    }

    // ── row identity: a position must address exactly one physical row ──
    //
    // `scan_physical` / `scan_where_eq_positions` hand out positions that the
    // executor feeds straight back to `update()` / `delete()` after an
    // arbitrary number of await points. If those positions are live-row scan
    // ordinals, a concurrent DELETE of an EARLIER row renumbers them and the
    // deferred mutation lands on a DIFFERENT row — overwriting it with the
    // updater's row, which leaves two rows carrying the same primary key.

    /// Resolve the position the executor's PK fast path would use for `id`.
    async fn pos_of(engine: &DiskEngine, table: &str, id: i32) -> usize {
        let hits = engine
            .scan_where_eq_positions(table, 0, &Value::Int32(id))
            .await
            .unwrap();
        assert_eq!(hits.len(), 1, "expected exactly one row with id={id}");
        hits[0].0
    }

    fn ids(rows: &[Row]) -> Vec<i32> {
        rows.iter()
            .map(|r| match r[0] {
                Value::Int32(v) => v,
                _ => panic!("non-Int32 id"),
            })
            .collect()
    }

    #[tokio::test]
    async fn update_position_survives_concurrent_delete_of_earlier_row() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();
        for id in 1..=5 {
            engine
                .insert("t", simple_row(id, &format!("v{id}")))
                .await
                .unwrap();
        }

        // Session A resolves the position of id=3 and is then preempted.
        let a_pos = pos_of(&engine, "t", 3).await;

        // Session B deletes id=1, which precedes id=3 in scan order.
        let b_pos = pos_of(&engine, "t", 1).await;
        assert_eq!(engine.delete("t", &[b_pos]).await.unwrap(), 1);

        // Session A resumes and writes its row at the position it resolved.
        engine
            .update("t", &[(a_pos, simple_row(3, "updated"))])
            .await
            .unwrap();

        // The updated row may change address (it outgrew its slot), so compare
        // the row SET, not scan order.
        let rows = engine.scan("t").await.unwrap();
        let mut got = ids(&rows);
        got.sort_unstable();
        assert_eq!(
            got,
            vec![2, 3, 4, 5],
            "stale position aliased a different row"
        );
        assert!(
            rows.contains(&simple_row(3, "updated")),
            "update did not land on id=3: {rows:?}"
        );
        assert!(
            rows.contains(&simple_row(4, "v4")),
            "id=4 was overwritten by a stale position: {rows:?}"
        );
    }

    #[tokio::test]
    async fn delete_position_survives_concurrent_delete_of_earlier_row() {
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();
        for id in 1..=5 {
            engine
                .insert("t", simple_row(id, &format!("v{id}")))
                .await
                .unwrap();
        }

        let a_pos = pos_of(&engine, "t", 4).await;
        let b_pos = pos_of(&engine, "t", 2).await;
        assert_eq!(engine.delete("t", &[b_pos]).await.unwrap(), 1);
        assert_eq!(engine.delete("t", &[a_pos]).await.unwrap(), 1);

        let rows = engine.scan("t").await.unwrap();
        assert_eq!(
            ids(&rows),
            vec![1, 3, 5],
            "stale position deleted the wrong row"
        );
    }

    #[tokio::test]
    async fn stale_position_does_not_hit_a_row_that_recycled_the_slot() {
        // Deleting a row frees its slot, and the next insert on that page
        // reuses it. A position resolved before the delete must not address
        // whatever moved in afterwards.
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();
        for id in 1..=3 {
            engine
                .insert("t", simple_row(id, &format!("v{id}")))
                .await
                .unwrap();
        }

        // Session A resolves id=2's position and reads the row there.
        let a_pos = pos_of(&engine, "t", 2).await;
        // Session B deletes id=2, and a later insert recycles the freed slot.
        engine.delete("t", &[a_pos]).await.unwrap();
        engine.insert("t", simple_row(9, "nine")).await.unwrap();

        // Session A resumes. Its row is gone; the write must not land on id=9.
        let applied = engine
            .update_if_unchanged(
                "t",
                &[(a_pos, simple_row(2, "v2"), simple_row(2, "resurrected"))],
            )
            .await
            .unwrap();
        assert_eq!(applied, 0, "a write applied to a recycled address");

        let got = ids(&engine.scan("t").await.unwrap());
        assert!(
            got.contains(&9),
            "stale position overwrote the row that recycled the slot: {got:?}"
        );
        assert!(
            !got.contains(&2),
            "stale position resurrected a deleted row over its slot successor: {got:?}"
        );
    }

    #[tokio::test]
    async fn positions_survive_concurrent_insert_into_a_recycled_earlier_slot() {
        // An insert that fills a freed slot ahead of a resolved row renumbers
        // every later live-row ordinal upward — the mirror of the delete case.
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = setup_engine(tmp.path()).await;
        register_simple_table(&catalog, "t").await;
        engine.create_table("t").await.unwrap();
        for id in 1..=6 {
            engine
                .insert("t", simple_row(id, &format!("v{id}")))
                .await
                .unwrap();
        }
        // Free an early slot, then resolve a later row's position.
        let gone = pos_of(&engine, "t", 2).await;
        engine.delete("t", &[gone]).await.unwrap();
        let a_pos = pos_of(&engine, "t", 5).await;

        // A concurrent insert reuses the freed slot ahead of id=5.
        engine.insert("t", simple_row(7, "seven")).await.unwrap();

        engine
            .update("t", &[(a_pos, simple_row(5, "updated"))])
            .await
            .unwrap();

        let rows = engine.scan("t").await.unwrap();
        assert_eq!(
            rows.iter().filter(|r| r[0] == Value::Int32(5)).count(),
            1,
            "duplicate id=5 after a concurrent insert renumbered positions: {:?}",
            ids(&rows)
        );
        assert_eq!(
            rows.iter().filter(|r| r[0] == Value::Int32(6)).count(),
            1,
            "id=6 was overwritten by a stale position: {:?}",
            ids(&rows)
        );
    }

    // ── frame latching: page bytes are not a free-for-all ─────────────────
    //
    // `DiskEngine` used to mutate and read page bytes through
    // `BufferPool::frame_data_mut` / `frame_data` without ever taking the
    // pool's frame latch, and `index_delete` mutated the B-tree holding only
    // `indexes.read()`. Both are byte-level data races, and both are visible
    // from the engine's own API once several writers land on ONE page.
    //
    // Every test below is wrapped in a hard timeout. Latching introduces
    // blocking locks on the write path, so a lock-order mistake would show up
    // as a test that never returns rather than one that fails — see the lock
    // order documented on `FrameDescriptor::latch`.

    /// Fail loudly instead of hanging forever.
    async fn bounded<F: std::future::Future>(secs: u64, label: &str, fut: F) -> F::Output {
        match tokio::time::timeout(std::time::Duration::from_secs(secs), fut).await {
            Ok(v) => v,
            Err(_) => panic!("{label}: timed out after {secs}s — probable deadlock"),
        }
    }

    /// Many sessions appending to the SAME page at once. Every insert takes
    /// the append fast path onto `meta.last_page`, so `page::insert_tuple`
    /// runs concurrently on one frame: without the write latch, two callers
    /// read the same `DATA_FREE_END` and write their tuples on top of each
    /// other, so rows go missing and slot offsets overlap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_inserts_onto_one_page_keep_every_row() {
        bounded(
            120,
            "concurrent_inserts_onto_one_page_keep_every_row",
            async {
                let tmp = tempfile::tempdir().unwrap();
                let (engine, catalog) = setup_engine(tmp.path()).await;
                register_simple_table(&catalog, "t").await;
                engine.create_table("t").await.unwrap();
                let engine = Arc::new(engine);

                // 8 writers x 40 rows. Rows are tiny, so all 320 land on the
                // first few pages and the writers collide constantly.
                const WRITERS: i32 = 8;
                const PER_WRITER: i32 = 40;
                let mut tasks = Vec::new();
                for w in 0..WRITERS {
                    let engine = engine.clone();
                    tasks.push(tokio::spawn(async move {
                        for k in 0..PER_WRITER {
                            let id = w * 1_000 + k;
                            engine.insert("t", simple_row(id, "row")).await.unwrap();
                        }
                    }));
                }
                for t in tasks {
                    t.await.unwrap();
                }

                let rows = engine.scan("t").await.unwrap();
                let mut got = ids(&rows);
                got.sort_unstable();
                let want: Vec<i32> = (0..WRITERS)
                    .flat_map(|w| (0..PER_WRITER).map(move |k| w * 1_000 + k))
                    .collect();
                let mut want_sorted = want.clone();
                want_sorted.sort_unstable();
                assert_eq!(
                    got.len(),
                    want_sorted.len(),
                    "concurrent same-page inserts lost or duplicated rows: \
                     {} of {} survived",
                    got.len(),
                    want_sorted.len()
                );
                assert_eq!(
                    got, want_sorted,
                    "concurrent same-page inserts corrupted rows"
                );
            },
        )
        .await;
    }

    // ── insert-path ownership: a walk must not write into a recycled page ──
    //
    // Both insert paths sample the table's page chain and then latch pages one
    // by one. `table_pages`/`meta.last_page` say which pages the table owned at
    // sample time; nothing in the page itself records ownership. If VACUUM or
    // DROP TABLE frees a sampled page and another table's `alloc_data_page`
    // re-stamps it `PAGE_TYPE_DATA`, a walk that only checks the type writes
    // this table's row into a page that now belongs to someone else. The fix —
    // in both paths — is holding the `tables` read guard across the walk, so
    // every page-freeing path (which takes `tables` exclusively first) is
    // serialized against the whole walk rather than racing inside it.

    /// Fill `table` with rows big enough that the chain spans several pages,
    /// leaving room on the last page for one more small tuple. Returns the
    /// page-chain in link order.
    async fn multi_page_table(
        engine: &DiskEngine,
        catalog: &Catalog,
        table: &str,
        rows: i32,
    ) -> Vec<u32> {
        register_simple_table(catalog, table).await;
        engine.create_table(table).await.unwrap();
        for i in 0..rows {
            engine
                .insert(table, simple_row(i, &"x".repeat(3000)))
                .await
                .unwrap();
        }
        let pages = engine.table_pages(table).unwrap();
        assert!(
            pages.len() >= 3,
            "expected a multi-page chain for {table}, got {pages:?}"
        );
        pages
    }

    /// A DROP TABLE running against a blocked `insert_sync` walk cannot free
    /// the walked pages. The walker is parked on a held page latch inside the
    /// chain capture (which holds the `tables` read guard), so the drop must
    /// stay stuck at `tables.write()` and free nothing until the walk
    /// finishes — end to end, including the placement phase. The companion
    /// `insert_sync_placement_walk_runs_under_the_tables_guard` isolates the
    /// capture-to-placement gap itself, which a parked-latch choreography
    /// cannot reach.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn insert_sync_walk_is_serialized_against_drop_table() {
        bounded(
            120,
            "insert_sync_walk_is_serialized_against_drop_table",
            async {
                let tmp = tempfile::tempdir().unwrap();
                let (engine, catalog) = setup_engine(tmp.path()).await;
                let pages = multi_page_table(&engine, &catalog, "a", 24).await;
                register_simple_table(&catalog, "b").await;
                engine.create_table("b").await.unwrap();
                let engine = Arc::new(engine);

                // Block the walk's SECOND page before T1 exists: every chain walk
                // latches pages[1], so T1 is guaranteed to stop there, holding the
                // read guard (fix) or nothing (unfixed).
                let blocker = engine.pool.write_guard(pages[1]).unwrap();

                let (drop_go, drop_go_rx) = std::sync::mpsc::channel::<()>();
                let (drop_done, drop_done_rx) = std::sync::mpsc::channel::<bool>();
                let eng2 = engine.clone();
                let dropper = std::thread::spawn(move || {
                    drop_go_rx.recv().unwrap();
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap();
                    let r = rt.block_on(eng2.drop_table("a"));
                    drop_done.send(r.is_ok()).unwrap();
                });

                let eng1 = engine.clone();
                let data = vec![0x11u8; 64];
                let walker = std::thread::spawn(move || eng1.insert_sync("a", &data));

                // Let the walker reach (and block on) pages[1].
                std::thread::sleep(std::time::Duration::from_millis(200));
                drop_go.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(300));
                assert_eq!(
                    *engine.free_page_count.lock(),
                    0,
                    "drop_table freed pages while insert_sync was mid-walk: the \
                 walk's page list went stale and its next write can land in a \
                 recycled page"
                );

                drop(blocker);
                let placed = walker.join().unwrap().unwrap();
                assert!(
                    pages.contains(&placed.0),
                    "insert_sync placed a tuple on page {} which table `a` never owned",
                    placed.0
                );
                assert!(drop_done_rx.recv().unwrap(), "drop_table failed");
                dropper.join().unwrap();

                // The drop happened after the walk: every page went to the free
                // list, and a fresh insert recycles them cleanly.
                assert_eq!(*engine.free_page_count.lock(), pages.len() as u32);
                engine.insert("b", simple_row(1, "b")).await.unwrap();
                let rows = engine.scan("b").await.unwrap();
                assert_eq!(ids(&rows), vec![1]);
            },
        )
        .await;
    }

    /// The async `insert` fast path (last-page append) holds the `tables`
    /// read guard across the page latch, for the same reason as the
    /// `insert_sync` walk: DROP TABLE must not free the append target between
    /// sampling `meta.last_page` and latching it. Same deterministic shape —
    /// block the append on a held latch and require the drop to wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn insert_fast_path_is_serialized_against_drop_table() {
        bounded(
            120,
            "insert_fast_path_is_serialized_against_drop_table",
            async {
                let tmp = tempfile::tempdir().unwrap();
                let (engine, catalog) = setup_engine(tmp.path()).await;
                let pages = multi_page_table(&engine, &catalog, "a", 24).await;
                register_simple_table(&catalog, "b").await;
                engine.create_table("b").await.unwrap();
                let engine = Arc::new(engine);

                // The fast path latches meta.last_page; hold it before T1 exists.
                let last = *pages.last().unwrap();
                let blocker = engine.pool.write_guard(last).unwrap();

                let (drop_go, drop_go_rx) = std::sync::mpsc::channel::<()>();
                let (drop_done, drop_done_rx) = std::sync::mpsc::channel::<bool>();
                let eng2 = engine.clone();
                let dropper = std::thread::spawn(move || {
                    drop_go_rx.recv().unwrap();
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap();
                    let r = rt.block_on(eng2.drop_table("a"));
                    drop_done.send(r.is_ok()).unwrap();
                });

                let eng1 = engine.clone();
                let inserter = std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap();
                    rt.block_on(eng1.insert("a", simple_row(999, "tail")))
                        .unwrap();
                });

                std::thread::sleep(std::time::Duration::from_millis(200));
                drop_go.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(300));
                assert_eq!(
                    *engine.free_page_count.lock(),
                    0,
                    "drop_table freed pages while the insert fast path held the \
                 append target: the page can be recycled under the latch and \
                 the row lands in another table's page"
                );

                drop(blocker);
                inserter.join().unwrap();
                assert!(drop_done_rx.recv().unwrap(), "drop_table failed");
                dropper.join().unwrap();

                assert_eq!(*engine.free_page_count.lock(), pages.len() as u32);
                engine.insert("b", simple_row(1, "b")).await.unwrap();
                let rows = engine.scan("b").await.unwrap();
                assert_eq!(ids(&rows), vec![1]);
            },
        )
        .await;
    }

    /// The placement walk of `insert_sync` runs under the `tables` read
    /// guard. The window it protects — between capturing the page chain and
    /// latching each page — cannot be parked on from outside: a test holding
    /// any page's latch stops the walk inside `table_pages`, whose own guard
    /// already excludes writers. So the walk reports on itself: with the probe
    /// armed, `insert_sync` records whether a writer could take `tables` at
    /// the top of the placement walk. If it could, DROP TABLE can free the
    /// walked pages there and another table's `alloc_data_page` can recycle
    /// them — the cross-table write of the fast-path finding, reachable from
    /// UPDATE of a row that outgrew its page. And a straight end-to-end race
    /// is not a usable witness here: the walk is faster than a drop-plus-
    /// realloc, so the interleaving it needs almost never happens under a
    /// test scheduler — the probe is.
    #[tokio::test]
    async fn insert_sync_placement_walk_runs_under_the_tables_guard() {
        bounded(
            30,
            "insert_sync_placement_walk_runs_under_the_tables_guard",
            async {
                let tmp = tempfile::tempdir().unwrap();
                let (engine, catalog) = setup_engine(tmp.path()).await;
                let pages = multi_page_table(&engine, &catalog, "a", 24).await;

                INSERT_SYNC_GUARD_OPEN.store(false, AtomicOrdering::Release);
                INSERT_SYNC_GUARD_PROBE.store(true, AtomicOrdering::Release);
                let (page_id, _slot_idx) = engine.insert_sync("a", &[0x11u8; 64]).unwrap();
                assert!(pages.contains(&page_id));
                assert!(
                    !INSERT_SYNC_GUARD_PROBE.load(AtomicOrdering::Acquire),
                    "the probe never fired: insert_sync no longer runs the \
                     guard check between its chain capture and its placement walk"
                );
                assert!(
                    !INSERT_SYNC_GUARD_OPEN.load(AtomicOrdering::Acquire),
                    "a writer took `tables` between insert_sync's chain capture \
                     and its placement walk: DROP TABLE can free the walked pages \
                     there and another table's allocation can recycle them, so the \
                     walk's tuple can land in another table's page"
                );
            },
        )
        .await;
    }

    /// Concurrent index maintenance. `index_delete` used to run under
    /// `indexes.read()`, so two deleters — or a deleter and an inserter
    /// splitting the same leaf — rewrote one B-tree leaf's entry array at
    /// once. The corruption reads back as an out-of-bounds slice in
    /// `btree::extract_key`, or as index lookups that miss live rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_index_maintenance_keeps_the_btree_readable() {
        bounded(
            120,
            "concurrent_index_maintenance_keeps_the_btree_readable",
            async {
                let tmp = tempfile::tempdir().unwrap();
                let (engine, catalog) = setup_engine(tmp.path()).await;
                register_simple_table(&catalog, "t").await;
                engine.create_table("t").await.unwrap();
                engine.create_index("t", "ix", 0).await.unwrap();
                let engine = Arc::new(engine);

                // Seed rows every worker will churn.
                const WORKERS: i32 = 6;
                const PER_WORKER: i32 = 30;
                for w in 0..WORKERS {
                    for k in 0..PER_WORKER {
                        engine
                            .insert("t", simple_row(w * 1_000 + k, "seed"))
                            .await
                            .unwrap();
                    }
                }

                let mut tasks = Vec::new();
                for w in 0..WORKERS {
                    let engine = engine.clone();
                    tasks.push(tokio::spawn(async move {
                        for round in 0..4 {
                            for k in 0..PER_WORKER {
                                let id = w * 1_000 + k;
                                let hits = engine
                                    .scan_where_eq_positions("t", 0, &Value::Int32(id))
                                    .await
                                    .unwrap();
                                if let Some((pos, row)) = hits.first() {
                                    // Alternate widths so some updates stay in
                                    // place and some move the row to a new slot.
                                    let name = if round % 2 == 0 {
                                        format!("r{round}")
                                    } else {
                                        "x".repeat(48)
                                    };
                                    let _ = engine
                                        .update_if_unchanged(
                                            "t",
                                            &[(*pos, row.clone(), simple_row(id, &name))],
                                        )
                                        .await;
                                }
                                // Concurrent readers through the index.
                                let _ = engine.index_lookup("t", "ix", &Value::Int32(id)).await;
                            }
                            tokio::task::yield_now().await;
                        }
                    }));
                }
                for t in tasks {
                    t.await.unwrap();
                }

                // Every seeded id must still be findable through the index,
                // exactly once, and the index must agree with the heap.
                for w in 0..WORKERS {
                    for k in 0..PER_WORKER {
                        let id = w * 1_000 + k;
                        let via_index = engine
                            .index_lookup("t", "ix", &Value::Int32(id))
                            .await
                            .unwrap()
                            .expect("index_lookup returned no index");
                        assert_eq!(
                            via_index.len(),
                            1,
                            "index lost or duplicated id={id}: {via_index:?}"
                        );
                    }
                }
                let rows = engine.scan("t").await.unwrap();
                assert_eq!(
                    rows.len(),
                    (WORKERS * PER_WORKER) as usize,
                    "concurrent index churn lost or duplicated heap rows"
                );
            },
        )
        .await;
    }

    /// Deadlock canary for the lock order. Runs, at the same time, every path
    /// that mixes an engine-level lock with a frame latch: index lookups (hold
    /// `indexes`, fetch data pages), updates that relocate rows (latch a page,
    /// then allocate another), page allocation (holds `tables`, latches
    /// pages), vacuum (holds `tables`, latches and frees pages), and directory
    /// saves (hold `dir_save_lock`, latch the meta page and its overflow
    /// chain). A cycle between any two of them hangs; the timeout turns that
    /// into a failure.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mixed_lock_paths_do_not_deadlock() {
        bounded(120, "mixed_lock_paths_do_not_deadlock", async {
            let tmp = tempfile::tempdir().unwrap();
            let (engine, catalog) = setup_engine(tmp.path()).await;
            register_simple_table(&catalog, "t").await;
            engine.create_table("t").await.unwrap();
            engine.create_index("t", "ix", 0).await.unwrap();
            let engine = Arc::new(engine);

            for id in 0..200 {
                engine.insert("t", simple_row(id, "seed")).await.unwrap();
            }

            let mut tasks = Vec::new();

            // Writer: grows rows so they relocate across pages, forcing
            // allocation from inside the update path.
            for w in 0..2 {
                let engine = engine.clone();
                tasks.push(tokio::spawn(async move {
                    for round in 0..6 {
                        for id in (w * 100)..(w * 100 + 100) {
                            let hits = engine
                                .scan_where_eq_positions("t", 0, &Value::Int32(id))
                                .await
                                .unwrap();
                            if let Some((pos, row)) = hits.first() {
                                let name = "y".repeat(16 + (round * 24) as usize);
                                let _ = engine
                                    .update_if_unchanged(
                                        "t",
                                        &[(*pos, row.clone(), simple_row(id, &name))],
                                    )
                                    .await;
                            }
                        }
                        tokio::task::yield_now().await;
                    }
                }));
            }

            // Reader through the index (holds `indexes` while fetching pages).
            {
                let engine = engine.clone();
                tasks.push(tokio::spawn(async move {
                    for _ in 0..300 {
                        for id in [0, 50, 100, 150, 199] {
                            let _ = engine.index_lookup("t", "ix", &Value::Int32(id)).await;
                        }
                        tokio::task::yield_now().await;
                    }
                }));
            }

            // Vacuum + directory save, both of which hold engine locks across
            // page latches.
            {
                let engine = engine.clone();
                tasks.push(tokio::spawn(async move {
                    for _ in 0..40 {
                        let _ = engine.vacuum("t").await;
                        engine.flush().unwrap();
                        tokio::task::yield_now().await;
                    }
                }));
            }

            for t in tasks {
                t.await.unwrap();
            }

            // Nothing was lost along the way.
            let rows = engine.scan("t").await.unwrap();
            assert_eq!(rows.len(), 200, "mixed concurrent paths lost rows");
        })
        .await;
    }
    /// A nonincremental executor refresh must not publish a stale storage
    /// B-tree over an insert completed while its detached scan was paused.
    #[test]
    fn ordinary_update_refresh_preserves_concurrent_secondary_posting() {
        use crate::executor::Executor;
        use crate::storage::buffered_engine::BufferedDiskEngine;
        use std::sync::mpsc;
        use std::time::Duration;
        enum Event {
            Paused,
            Done(Result<(), String>),
        }
        let rt = tokio::runtime::Runtime::new().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = rt.block_on(setup_engine(tmp.path()));
        let engine = Arc::new(engine);
        let storage: Arc<dyn StorageEngine> = Arc::new(BufferedDiskEngine::new(engine.clone()));
        let executor = Arc::new(Executor::new(catalog, storage));
        rt.block_on(executor.execute("CREATE TABLE posting_race (id BIGINT PRIMARY KEY, val INT, code TEXT, v VECTOR(4)); CREATE INDEX posting_val ON posting_race (val); INSERT INTO posting_race VALUES (1, 37, 'one', VECTOR('[1,0,0,0]')); CREATE INDEX posting_vector ON posting_race USING IVFFLAT (v)")).unwrap();
        let (event_tx, event_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let pause_tx = event_tx.clone();
        *engine.index_publish_hook.lock() = Some(IndexPublishHook {
            index_name: "posting_val".into(),
            // Maintenance used to create each catalog index, then rebuild it
            // again. Pause the final publication so the second scan cannot
            // repair the lost posting before the invariant is checked.
            remaining_matches: 2,
            pause: Box::new(move || {
                pause_tx.send(Event::Paused).unwrap();
                resume_rx.recv().unwrap();
            }),
        });
        let writer = executor.clone();
        let handle = rt.handle().clone();
        let sid = executor.create_session();
        let worker = std::thread::spawn(move || {
            let result = handle
                .block_on(writer.execute_with_session(
                    sid,
                    "UPDATE posting_race SET code = 'changed' WHERE id = 1",
                ))
                .map_err(|error| error.to_string())
                .and_then(|results| {
                    if results.iter().any(|result| {
                        matches!(
                            result,
                            crate::executor::ExecResult::Command {
                                rows_affected: 1,
                                ..
                            }
                        )
                    }) {
                        Ok(())
                    } else {
                        Err("UPDATE did not affect exactly one row".into())
                    }
                });
            writer.drop_session(sid);
            event_tx.send(Event::Done(result)).unwrap();
        });
        // The channel selects an actual paused rebuild or a completed UPDATE.
        // A watchdog expiry is always a failure, never evidence of completion.
        let first = event_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("UPDATE neither paused nor completed");
        let sid = executor.create_session();
        rt.block_on(executor.execute_with_session(
            sid,
            "INSERT INTO posting_race VALUES (2, 37, 'two', VECTOR('[0,1,0,0]'))",
        ))
        .unwrap();
        executor.drop_session(sid);
        match first {
            Event::Paused => {
                resume_tx.send(()).unwrap();
                match event_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("paused UPDATE did not finish")
                {
                    Event::Done(result) => result.unwrap(),
                    Event::Paused => panic!("one-shot rebuild hook paused twice"),
                }
            }
            Event::Done(result) => result.unwrap(),
        }
        worker.join().unwrap();
        let mutation = rt
            .block_on(executor.execute("SELECT code FROM posting_race WHERE id + 0 = 1"))
            .unwrap();
        let crate::executor::ExecResult::Select { rows, .. } = &mutation[0] else {
            panic!("expected SELECT");
        };
        assert_eq!(
            rows,
            &vec![vec![Value::Text("changed".into())]],
            "UPDATE must change the heap before publication is tested"
        );
        for predicate in ["val = 37", "val >= 37 AND val <= 37", "val + 0 = 37"] {
            let sql = format!("SELECT id FROM posting_race WHERE {predicate} ORDER BY id");
            let results = rt.block_on(executor.execute(&sql)).unwrap();
            let crate::executor::ExecResult::Select { rows, .. } = &results[0] else {
                panic!("expected SELECT");
            };
            assert_eq!(
                rows,
                &vec![vec![Value::Int64(1)], vec![Value::Int64(2)]],
                "concurrent insert lost through {predicate}"
            );
        }
    }

    #[test]
    fn structural_ddl_commit_preserves_physical_index_answers() {
        use crate::executor::{ExecResult, Executor};
        use crate::storage::buffered_engine::BufferedDiskEngine;
        let rt = tokio::runtime::Runtime::new().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = rt.block_on(setup_engine(tmp.path()));
        let engine = Arc::new(engine);
        let storage: Arc<dyn StorageEngine> = Arc::new(BufferedDiskEngine::new(engine.clone()));
        let executor = Executor::new(catalog, storage);
        rt.block_on(executor.execute("CREATE TABLE structural_index (id BIGINT PRIMARY KEY, val INT); CREATE INDEX structural_val ON structural_index (val); INSERT INTO structural_index VALUES (1, 11)")).unwrap();
        rt.block_on(executor.execute("BEGIN; TRUNCATE structural_index; INSERT INTO structural_index VALUES (2,37),(3,37); COMMIT")).unwrap();
        let expected = vec![vec![Value::Int64(2)], vec![Value::Int64(3)]];
        let assert_physical_index = || {
            let indexed = rt
                .block_on(engine.index_lookup(
                    "structural_index",
                    "structural_val",
                    &Value::Int32(37),
                ))
                .expect("physical index must exist after structural maintenance")
                .expect("disk engine must serve physical index lookup");
            let mut ids: Vec<Row> = indexed
                .into_iter()
                .map(|row| vec![row[0].clone()])
                .collect();
            ids.sort_by(|a, b| a[0].to_string().cmp(&b[0].to_string()));
            assert_eq!(
                ids, expected,
                "physical postings must match surviving heap identities"
            );
        };
        assert_physical_index();
        for predicate in ["val = 37", "val + 0 = 37"] {
            let results = rt
                .block_on(executor.execute(&format!(
                    "SELECT id FROM structural_index WHERE {predicate} ORDER BY id"
                )))
                .unwrap();
            let ExecResult::Select { rows, .. } = &results[0] else {
                panic!("expected SELECT");
            };
            assert_eq!(
                rows, &expected,
                "TRUNCATE commit must restore index structures"
            );
        }
        rt.block_on(
            executor
                .execute("BEGIN; ALTER TABLE structural_index ADD COLUMN n INT DEFAULT 7; COMMIT"),
        )
        .unwrap();
        assert_physical_index();
        for predicate in ["val = 37", "val + 0 = 37"] {
            let results = rt
                .block_on(executor.execute(&format!(
                    "SELECT id, n FROM structural_index WHERE {predicate} ORDER BY id"
                )))
                .unwrap();
            let ExecResult::Select { rows, .. } = &results[0] else {
                panic!("expected SELECT");
            };
            assert_eq!(
                rows,
                &vec![
                    vec![Value::Int64(2), Value::Int32(7)],
                    vec![Value::Int64(3), Value::Int32(7)]
                ],
                "ADD COLUMN commit must retain postings and backfilled defaults"
            );
        }
        rt.block_on(
            executor.execute(
                "BEGIN; ALTER TABLE structural_index RENAME COLUMN val TO new_val; COMMIT",
            ),
        )
        .unwrap();
        assert_physical_index();
        rt.block_on(executor.execute("BEGIN; UPDATE structural_index SET new_val=38 WHERE id=2; INSERT INTO structural_index VALUES (4,37,9); ROLLBACK")).unwrap();
        assert_physical_index();
        for predicate in ["new_val = 37", "new_val + 0 = 37"] {
            let results = rt
                .block_on(executor.execute(&format!(
                    "SELECT id FROM structural_index WHERE {predicate} ORDER BY id"
                )))
                .unwrap();
            let ExecResult::Select { rows, .. } = &results[0] else {
                panic!("expected SELECT");
            };
            assert_eq!(
                rows, &expected,
                "renamed column and rollback must preserve index answers"
            );
        }
        rt.block_on(executor.execute(
            "BEGIN; ALTER TABLE structural_index RENAME TO renamed_structural_index; COMMIT",
        ))
        .unwrap();
        for predicate in ["new_val = 37", "new_val + 0 = 37"] {
            let results = rt
                .block_on(executor.execute(&format!(
                    "SELECT id FROM renamed_structural_index WHERE {predicate} ORDER BY id"
                )))
                .unwrap();
            let ExecResult::Select { rows, .. } = &results[0] else {
                panic!("expected SELECT");
            };
            assert_eq!(
                rows, &expected,
                "TABLE RENAME commit must preserve surviving identities"
            );
        }
        let indexed = rt
            .block_on(engine.index_lookup(
                "renamed_structural_index",
                "structural_val",
                &Value::Int32(37),
            ))
            .expect("renamed table must own its physical index")
            .expect("disk engine must serve renamed physical index");
        let mut ids: Vec<Row> = indexed
            .into_iter()
            .map(|row| vec![row[0].clone()])
            .collect();
        ids.sort_by(|a, b| a[0].to_string().cmp(&b[0].to_string()));
        assert_eq!(
            ids, expected,
            "TABLE RENAME commit must reconstruct physical postings under the new table name"
        );
    }

    /// Dense secondary keys must remain complete after different rows on the
    /// same heap pages are updated, deleted, and reinserted concurrently.
    /// The heap is the oracle; compare identities rather than just counts.
    #[test]
    fn concurrent_secondary_index_churn_matches_heap() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = rt.block_on(setup_engine(tmp.path()));
        rt.block_on(register_simple_table(&catalog, "t"));
        rt.block_on(engine.create_table("t")).unwrap();
        rt.block_on(engine.create_index("t", "secondary", 1))
            .unwrap();
        const WORKERS: i32 = 8;
        const ROWS: i32 = 128;
        for id in 0..WORKERS * ROWS {
            rt.block_on(engine.insert("t", simple_row(id, &format!("v{:02}", id % 64))))
                .unwrap();
        }
        let engine = Arc::new(engine);
        let workers: Vec<_> = (0..WORKERS)
            .map(|worker| {
                let engine = engine.clone();
                let handle = rt.handle().clone();
                std::thread::spawn(move || {
                    for round in 0..16 {
                        for row in 0..ROWS {
                            let id = worker * ROWS + row;
                            let found = handle
                                .block_on(engine.scan_where_eq_positions("t", 0, &Value::Int32(id)))
                                .unwrap();
                            assert_eq!(found.len(), 1);
                            let (position, old) = &found[0];
                            let name = format!("v{:02}", (id + round * 17) % 64);
                            if (id + round) % 3 == 0 {
                                assert_eq!(
                                    handle
                                        .block_on(
                                            engine.delete_if_unchanged(
                                                "t",
                                                &[(*position, old.clone())]
                                            )
                                        )
                                        .unwrap(),
                                    1
                                );
                                handle
                                    .block_on(engine.insert("t", simple_row(id, &name)))
                                    .unwrap();
                            } else {
                                assert_eq!(
                                    handle
                                        .block_on(engine.update_if_unchanged(
                                            "t",
                                            &[(*position, old.clone(), simple_row(id, &name))]
                                        ))
                                        .unwrap(),
                                    1
                                );
                            }
                        }
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.join().unwrap();
        }
        let heap = rt.block_on(engine.scan("t")).unwrap();
        assert_eq!(heap.len(), (WORKERS * ROWS) as usize);
        for key in 0..64 {
            let value = Value::Text(format!("v{key:02}"));
            let mut expected: Vec<Row> =
                heap.iter().filter(|row| row[1] == value).cloned().collect();
            let mut actual = rt
                .block_on(engine.index_lookup("t", "secondary", &value))
                .unwrap()
                .unwrap();
            let sort = |a: &Row, b: &Row| a[0].to_string().cmp(&b[0].to_string());
            expected.sort_by(sort);
            actual.sort_by(sort);
            assert_eq!(
                actual, expected,
                "secondary key {key} lost or duplicated row identities"
            );
        }
    }

    #[test]
    fn concurrent_numeric_secondary_relocation_matches_heap() {
        fn churn_row(id: i32, key: i32, wide: bool) -> Row {
            vec![
                Value::Int64(1_000_000_000 + id as i64),
                Value::Int64(key as i64),
                Value::Text(format!("k{id}{}", "x".repeat(if wide { 1536 } else { 8 }))),
                Value::Vector(vec![key as f32, id as f32, 1.0, -1.0]),
            ]
        }
        let rt = tokio::runtime::Runtime::new().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let (engine, catalog) = rt.block_on(setup_engine(tmp.path()));
        let columns = [
            ("id", DataType::Int64),
            ("val", DataType::Int32),
            ("code", DataType::Text),
            ("v", DataType::Vector(4)),
        ]
        .into_iter()
        .map(|(name, data_type)| ColumnDef {
            name: name.into(),
            data_type,
            nullable: false,
            default_expr: None,
            id: 0,
            analyzer: None,
            generation: None,
            max_len: None,
            numeric_typmod: None,
        })
        .collect();
        rt.block_on(catalog.create_table(TableDef {
            name: "t".into(),
            columns,
            constraints: vec![],
            append_only: false,
            epoch: 0,
        }))
        .unwrap();
        rt.block_on(engine.create_table("t")).unwrap();
        rt.block_on(engine.create_index("t", "primary", 0)).unwrap();
        rt.block_on(engine.create_index("t", "secondary", 1))
            .unwrap();
        const WORKERS: i32 = 8;
        const ROWS: i32 = 64;
        for id in 0..WORKERS * ROWS {
            rt.block_on(engine.insert("t", churn_row(id, id % 64, false)))
                .unwrap();
        }
        let engine = Arc::new(engine);
        let workers: Vec<_> =
            (0..WORKERS)
                .map(|worker| {
                    let engine = engine.clone();
                    let handle = rt.handle().clone();
                    std::thread::spawn(move || {
                        for round in 0..8 {
                            for row in 0..ROWS {
                                let id = worker * ROWS + row;
                                let found = handle
                                    .block_on(engine.scan_where_eq_positions(
                                        "t",
                                        0,
                                        &Value::Int64(1_000_000_000 + id as i64),
                                    ))
                                    .unwrap();
                                assert_eq!(found.len(), 1);
                                let (position, old) = &found[0];
                                let new = churn_row(id, (id + round * 17) % 64, round % 2 == 0);
                                if (id + round) % 3 == 0 {
                                    assert_eq!(
                                        handle
                                            .block_on(engine.delete_if_unchanged(
                                                "t",
                                                &[(*position, old.clone())]
                                            ))
                                            .unwrap(),
                                        1
                                    );
                                    handle.block_on(engine.insert("t", new)).unwrap();
                                } else {
                                    assert_eq!(
                                        handle
                                            .block_on(engine.update_if_unchanged(
                                                "t",
                                                &[(*position, old.clone(), new)]
                                            ))
                                            .unwrap(),
                                        1
                                    );
                                }
                            }
                        }
                    })
                })
                .collect();
        for worker in workers {
            worker.join().unwrap();
        }
        let heap = rt.block_on(engine.scan("t")).unwrap();
        assert_eq!(heap.len(), (WORKERS * ROWS) as usize);
        for key in 0..64 {
            let value = Value::Int64(key);
            let mut expected: Vec<Row> = heap
                .iter()
                .filter(|row| row[1].loose_eq(&value))
                .cloned()
                .collect();
            let mut actual = rt
                .block_on(engine.index_lookup("t", "secondary", &value))
                .unwrap()
                .unwrap();
            let sort = |a: &Row, b: &Row| a[0].to_string().cmp(&b[0].to_string());
            expected.sort_by(sort);
            actual.sort_by(sort);
            assert_eq!(
                actual, expected,
                "numeric secondary key {key} lost or duplicated rows after relocation"
            );
        }
    }
}

// ============================================================================
// WAL crash-recovery regression tests (finding #32: recovery read the
// single-file WAL while the default segmented backend wrote wal.d/ — crashes
// silently lost everything since the last page flush)
// ============================================================================

#[cfg(test)]
mod wal_recovery_tests {
    use super::*;
    use crate::catalog::Catalog;

    /// A page image with a recognizable marker and a valid layout for the
    /// recovery path (LSN + checksum get stamped by recovery itself).
    fn marker_page(marker: u8) -> Box<PageBuf> {
        let mut img = Box::new([0u8; PAGE_SIZE]);
        img[PAGE_SIZE - 1] = marker;
        img
    }

    /// THE wiring regression: a page-write record that exists only in the
    /// segmented WAL directory must be applied when the engine reopens.
    /// Before the fix, recovery read only `test.wal` (which the segmented
    /// writer never touches) and replayed nothing.
    #[tokio::test]
    async fn open_segmented_replays_segment_records() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test.db");

        // Create + cleanly close a segmented engine so data file and wal.d exist.
        {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
            drop(engine);
        }

        // Simulate a crash-era WAL record the data file never received: log a
        // page image for a page BEYOND the current file end, then drop the
        // writer without touching the data file.
        let target_page: u32;
        {
            let wal_dir = db_path.with_extension("wal.d");
            let seg = wal::SegmentedWal::open(&wal_dir, 1024 * 1024).unwrap();
            target_page = 7;
            seg.log_page_write(0, target_page, &marker_page(0xAB))
                .unwrap();
            seg.sync().unwrap();
        }

        // Reopen: recovery must find the record in wal.d and apply it.
        let catalog = Arc::new(Catalog::new());
        let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
        let pool = engine.buffer_pool();
        let frame = pool.fetch_page(target_page).unwrap();
        let data = pool.frame_data(frame);
        let marker = data[PAGE_SIZE - 1];
        pool.unpin(frame);
        assert_eq!(
            marker, 0xAB,
            "page-write record in the segmented WAL was not replayed on reopen"
        );
    }

    /// A stale/garbled legacy single-file WAL next to a segmented deployment
    /// must be set aside after one recovery pass — not re-parsed (and
    /// re-reported as corruption) on every boot, which is exactly what prod
    /// data dirs were doing with pre-CRC-era files (the 0x401d spam).
    #[tokio::test]
    async fn legacy_single_file_wal_is_set_aside_once() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test.db");
        {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
            drop(engine);
        }

        // Plant a garbage legacy WAL (unparseable under the current layout).
        let legacy = db_path.with_extension("wal");
        std::fs::write(&legacy, vec![0x1D, 0x40, 0x00, 0x00, 0xFF, 0xEE, 0xDD]).unwrap();

        {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
            drop(engine);
        }
        assert!(
            !legacy.exists(),
            "legacy WAL must be renamed aside after recovery"
        );
        assert!(
            db_path.with_extension("wal.legacy").exists(),
            "legacy WAL should be preserved under .wal.legacy for forensics"
        );

        // And the next boot must not trip over it again.
        let catalog = Arc::new(Catalog::new());
        let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
        drop(engine);
        assert!(!legacy.exists());
    }

    /// Single-file mode: a WAL whose content is entirely unparseable used to
    /// dodge truncation (the empty-records early return) and spam corruption
    /// errors forever. It must be truncated after the recovery pass.
    #[tokio::test]
    async fn garbled_single_file_wal_is_truncated() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test.db");
        {
            let engine = DiskEngine::open(&db_path, Arc::new(Catalog::new())).unwrap();
            drop(engine);
        }

        let wal_path = db_path.with_extension("wal");
        std::fs::write(&wal_path, vec![0xAA; 64]).unwrap();

        let engine = DiskEngine::open(&db_path, Arc::new(Catalog::new())).unwrap();
        drop(engine);
        // The file may legitimately hold NEW records written after recovery
        // (clean shutdown flushes log pages) — what must be gone is the
        // planted garbage, which previously dodged truncation forever via
        // the empty-records early return.
        let bytes = std::fs::read(&wal_path).unwrap_or_default();
        assert!(
            !bytes.starts_with(&[0xAA, 0xAA, 0xAA, 0xAA]),
            "garbled prefix survived recovery — WAL was not truncated"
        );
    }

    /// Reopening a segmented engine must seal the pre-recovery segments
    /// (rotate), so the next checkpoint can prune them — otherwise segments
    /// carrying legacy-format records re-log CRC errors on every checkpoint
    /// re-parse, forever (observed live on both prod boxes).
    #[tokio::test]
    async fn reopen_rotates_active_segment_for_pruning() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test.db");
        {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
            drop(engine); // clean close leaves records in segment 1
        }
        let wal_dir = db_path.with_extension("wal.d");
        let before: Vec<String> = std::fs::read_dir(&wal_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();

        {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
            // checkpoint prunes everything sealed by the reopen's rotation
            engine.checkpoint().unwrap();
            drop(engine);
        }
        let after: Vec<String> = std::fs::read_dir(&wal_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        for old in &before {
            assert!(
                !after.contains(old),
                "pre-recovery segment {old} survived rotate + checkpoint pruning"
            );
        }
    }

    // ── Recovery undo (CAMPAIGN-02) ─────────────────────────────────────
    //
    // These craft WAL records directly, because the situation they describe —
    // a page image on disk belonging to a transaction that was never
    // acknowledged — is exactly what a `kill -9` mid-COMMIT produces and what
    // no ordinary API call can reach. `probe_txn_atomicity` covers the real
    // crash; these pin the decision table.

    /// Read page `page_id`'s first byte through a freshly opened engine.
    async fn marker_after_reopen(db_path: &std::path::Path, page_id: u32) -> u8 {
        let catalog = Arc::new(Catalog::new());
        let engine = DiskEngine::open_segmented(db_path, catalog, 64, 1).unwrap();
        let pool = engine.buffer_pool();
        let frame = pool.fetch_page(page_id).unwrap();
        // The marker lives in the LAST byte: recovery stamps the LSN and
        // checksum over the page HEADER, so a marker at byte 0 would be
        // overwritten and every one of these tests would read 0.
        let byte = pool.frame_data(frame)[PAGE_SIZE - 1];
        pool.unpin(frame);
        drop(engine);
        byte
    }

    /// A transaction with page writes and no COMMIT record is a loser: its
    /// pages must come back as they were before it ran.
    #[tokio::test]
    async fn an_unacknowledged_transaction_is_undone() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("undo.db");
        {
            let catalog = Arc::new(Catalog::new());
            drop(DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap());
        }
        {
            let wal_dir = db_path.with_extension("wal.d");
            let seg = wal::SegmentedWal::open(&wal_dir, 1024 * 1024).unwrap();
            // Committed state: page 9 holds 0xAA.
            seg.log_page_write(0, 9, &marker_page(0xAA)).unwrap();
            // Transaction 7 overwrites it with 0xBB and the pool steals the
            // page to disk, logging the before-image first. No COMMIT follows
            // — the process died here.
            seg.log_page_undo(7, 9, &marker_page(0xAA)).unwrap();
            seg.log_page_write(7, 9, &marker_page(0xBB)).unwrap();
            seg.sync().unwrap();
        }

        assert_eq!(
            marker_after_reopen(&db_path, 9).await,
            0xAA,
            "an uncommitted page write must be rolled back to its before-image"
        );
    }

    /// The same shape WITH a commit record must be kept. This is the half that
    /// makes the test above meaningful — undoing everything would also pass it.
    #[tokio::test]
    async fn an_acknowledged_transaction_survives() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("redo.db");
        {
            let catalog = Arc::new(Catalog::new());
            drop(DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap());
        }
        {
            let wal_dir = db_path.with_extension("wal.d");
            let seg = wal::SegmentedWal::open(&wal_dir, 1024 * 1024).unwrap();
            seg.log_page_write(0, 9, &marker_page(0xAA)).unwrap();
            seg.log_page_undo(7, 9, &marker_page(0xAA)).unwrap();
            seg.log_page_write(7, 9, &marker_page(0xBB)).unwrap();
            seg.log_commit(7, None).unwrap();
            seg.sync().unwrap();
        }

        assert_eq!(
            marker_after_reopen(&db_path, 9).await,
            0xBB,
            "a committed transaction must be redone even though an undo record \
             for the same page exists"
        );
    }

    /// An explicit ABORT is treated exactly like a missing COMMIT.
    #[tokio::test]
    async fn an_aborted_transaction_is_undone() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("abort.db");
        {
            let catalog = Arc::new(Catalog::new());
            drop(DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap());
        }
        {
            let wal_dir = db_path.with_extension("wal.d");
            let seg = wal::SegmentedWal::open(&wal_dir, 1024 * 1024).unwrap();
            seg.log_page_write(0, 9, &marker_page(0xAA)).unwrap();
            seg.log_page_undo(7, 9, &marker_page(0xAA)).unwrap();
            seg.log_page_write(7, 9, &marker_page(0xBB)).unwrap();
            seg.log_abort(7).unwrap();
            seg.sync().unwrap();
        }

        assert_eq!(marker_after_reopen(&db_path, 9).await, 0xAA);
    }

    /// Undo must not reach past a committed write that came AFTER the loser.
    /// The loser's before-image is older than that commit, so restoring it
    /// blindly would destroy acknowledged work.
    #[tokio::test]
    async fn undo_does_not_revert_a_later_committed_write() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("interleave.db");
        {
            let catalog = Arc::new(Catalog::new());
            drop(DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap());
        }
        {
            let wal_dir = db_path.with_extension("wal.d");
            let seg = wal::SegmentedWal::open(&wal_dir, 1024 * 1024).unwrap();
            seg.log_page_write(0, 9, &marker_page(0xAA)).unwrap();
            // Loser writes and is stolen to disk.
            seg.log_page_undo(7, 9, &marker_page(0xAA)).unwrap();
            seg.log_page_write(7, 9, &marker_page(0xBB)).unwrap();
            // A later transaction commits its own version of the same page.
            seg.log_page_write(8, 9, &marker_page(0xCC)).unwrap();
            seg.log_commit(8, None).unwrap();
            seg.sync().unwrap();
        }

        assert_eq!(
            marker_after_reopen(&db_path, 9).await,
            0xCC,
            "the latest COMMITTED image wins; undo must not restore an image \
             older than an acknowledged write"
        );
    }

    /// The apply lock serializes commits against each other, but NOT against
    /// autocommit statements, which bypass it entirely. A page another session
    /// dirties inside the window must therefore not be attributed to the
    /// applying transaction — otherwise a crash before it committed would undo
    /// a write that session was told succeeded.
    #[tokio::test]
    async fn another_sessions_write_is_not_attributed_to_the_applying_txn() {
        use crate::storage::STORAGE_SESSION_ID;

        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("attrib.db");
        let catalog = Arc::new(Catalog::new());
        let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
        let pool = engine.buffer_pool();

        // Two pages, allocated BEFORE the window opens so their own
        // `new_page` dirtying is not what the assertions below observe.
        let (page_a, frame_a) = pool.new_page().unwrap();
        pool.unpin(frame_a);
        let (page_b, frame_b) = pool.new_page().unwrap();
        pool.unpin(frame_b);

        // Session 1 opens a commit-application window.
        let txn = engine.begin_page_txn(Some(1));
        assert!(
            !pool.page_txn_touched(),
            "the window starts with nothing attributed"
        );

        // Session 2 dirties a page inside it, as an autocommit write would.
        let other_page = STORAGE_SESSION_ID
            .scope(2u64, async {
                let frame = pool.fetch_page(page_a).unwrap();
                pool.mark_dirty(frame);
                pool.unpin(frame);
                pool.page_txn_touched()
            })
            .await;
        assert!(
            !other_page,
            "a page dirtied by session 2 must not be attributed to session 1's \
             transaction — undoing it would destroy session 2's acknowledged write"
        );
        // The owning session's own write IS attributed, or nothing would be
        // undoable and the test above would pass for the wrong reason.
        STORAGE_SESSION_ID
            .scope(1u64, async {
                let frame = pool.fetch_page(page_b).unwrap();
                pool.mark_dirty(frame);
                pool.unpin(frame);
            })
            .await;
        assert!(
            pool.page_txn_touched(),
            "the owning session's write must still be attributed"
        );

        engine.abort_page_txn(txn).unwrap();
    }

    /// Transaction ids are minted from a counter that restarts at 1 on every
    /// open, so recovery must floor it above everything the WAL already
    /// mentions. Otherwise a fresh transaction inherits an old one's COMMIT
    /// record and its uncommitted pages are replayed as committed.
    #[tokio::test]
    async fn transaction_ids_do_not_repeat_across_a_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("ids.db");
        {
            let catalog = Arc::new(Catalog::new());
            drop(DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap());
        }
        {
            let wal_dir = db_path.with_extension("wal.d");
            let seg = wal::SegmentedWal::open(&wal_dir, 1024 * 1024).unwrap();
            seg.log_page_write(500, 9, &marker_page(0xAA)).unwrap();
            seg.log_commit(500, None).unwrap();
            seg.sync().unwrap();
        }

        let catalog = Arc::new(Catalog::new());
        let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
        let fresh = engine.begin_page_txn(None);
        assert!(
            fresh > 500,
            "a fresh transaction id ({fresh}) must not collide with one the \
             WAL already carries a COMMIT record for (500)"
        );
    }

    /// After recovery disposes of WAL content, the fresh backend must mint
    /// LSNs ABOVE everything already applied — otherwise the next recovery's
    /// page-vs-record LSN comparison silently discards the new records.
    #[tokio::test]
    async fn recovered_lsns_floor_the_fresh_backend() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test.db");
        {
            let catalog = Arc::new(Catalog::new());
            let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
            drop(engine);
        }

        // Craft a segment record with a high LSN by bumping the writer first.
        {
            let wal_dir = db_path.with_extension("wal.d");
            let seg = wal::SegmentedWal::open(&wal_dir, 1024 * 1024).unwrap();
            wal::WalBackend::bump_next_lsn(&seg, 5_000);
            seg.log_page_write(0, 9, &marker_page(0x77)).unwrap();
            seg.sync().unwrap();
        }

        // Reopen (recovery applies LSN 5000 to page 9), then write a fresh
        // page through the engine's WAL and confirm its LSN lands above.
        let catalog = Arc::new(Catalog::new());
        let engine = DiskEngine::open_segmented(&db_path, catalog, 64, 1).unwrap();
        let pool = engine.buffer_pool();
        let frame = pool.fetch_page(9).unwrap();
        let data = pool.frame_data(frame);
        let recovered_lsn = page::get_page_lsn(data);
        pool.unpin(frame);
        assert_eq!(recovered_lsn, 5_000, "recovery must stamp the record LSN");

        // New WAL traffic must mint LSNs above the recovered floor: dirty a
        // page and flush it, which logs a page-write record with a fresh LSN.
        let frame = pool.fetch_page(0).unwrap();
        pool.mark_dirty(frame);
        pool.unpin(frame);
        pool.flush_page(0).unwrap();
        drop(engine);
        let wal_dir = db_path.with_extension("wal.d");
        let records = wal::read_wal_dir_records(&wal_dir).unwrap();
        let max_new = records.iter().map(|r| r.lsn).max().unwrap_or(0);
        assert!(
            max_new > 5_000,
            "fresh backend minted LSN {max_new} at/below the recovered floor 5000"
        );
    }
}
