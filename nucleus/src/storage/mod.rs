//! Storage engine — manages actual row data.
//!
//! Provides both in-memory (MemoryEngine) and disk-based (DiskEngine) backends.
//! All storage access goes through the StorageEngine trait.
//! Principle 1: subsystems interact through clean abstractions.

pub mod atomic_write;

#[cfg(feature = "server")]
pub mod btree;
#[cfg(feature = "server")]
pub mod buffer;
#[cfg(feature = "server")]
pub mod buffered_engine;
#[cfg(feature = "server")]
pub mod columnar_engine;
pub mod columnar_wal;
pub mod compression;
#[cfg(feature = "server")]
pub mod disk;
// Crash injection is pure `std` and is called from durability paths that exist
// in every build, so it is not server-only. Gating it forced its call sites to
// be gated instead, which is backwards: the point of this module is that the
// hooks ship in the artifact that actually runs.
pub mod crashpoint;
// Paged storage needs the whole server-only stack — btree, buffer pool, disk,
// crashpoint, io_uring — and a multi-threaded tokio runtime. Its re-export
// below was already gated; the module declaration was not, so a core-only
// build tried to compile it against modules that do not exist there.
#[cfg(feature = "server")]
pub mod disk_engine;
pub mod encrypted_index;
pub mod encryption;
pub mod fsm;
pub mod granule_stats;
#[cfg(feature = "server")]
pub mod io_uring;
#[cfg(feature = "server")]
pub mod kv_wal;
#[cfg(feature = "server")]
pub(crate) mod legacy_directory;
pub mod lock_manager;
pub mod lsm;
#[cfg(feature = "server")]
pub mod lsm_engine;
pub mod mvcc;
#[cfg(feature = "server")]
pub mod mvcc_wal;
pub mod page;
#[cfg(feature = "server")]
pub mod persistence;
pub mod tuple;
pub mod txn;
pub mod value_codec;
pub mod wal;
pub(crate) mod wal_util;

use std::collections::{BTreeMap, HashMap};
use tokio::sync::RwLock;

use crate::types::{Row, Value};

// Sync RwLock for index structures (never held across .await points).
use parking_lot::RwLock as SyncRwLock;
pub use std::ops::Bound;

#[cfg(feature = "server")]
pub use columnar_engine::ColumnarStorageEngine;
#[cfg(feature = "server")]
pub use disk_engine::DiskEngine;
#[cfg(feature = "server")]
pub use lsm_engine::LsmStorageEngine;

#[cfg(feature = "server")]
tokio::task_local! {
    /// Session ID for per-connection storage isolation.
    /// Set by the executor when running within a session scope.
    /// 0 or unset = default/embedded (no explicit session).
    pub static STORAGE_SESSION_ID: u64;
}

#[cfg(not(feature = "server"))]
std::thread_local! {
    static STORAGE_SESSION_ID_CELL: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(not(feature = "server"))]
pub fn get_storage_session_id() -> u64 {
    STORAGE_SESSION_ID_CELL.with(|c| c.get())
}

/// Core/WASM builds: set the thread's storage session id, returning the
/// previous value so scoped callers can restore it (see
/// `Transaction::run`).
#[cfg(not(feature = "server"))]
pub fn set_storage_session_id(id: u64) -> u64 {
    STORAGE_SESSION_ID_CELL.with(|c| c.replace(id))
}

/// True when an aggregate fast path must decline `table`.
///
/// The fast paths (`fast_count_all`, `fast_sum_f64`, `fast_group_by`, …) read
/// PHYSICAL rows. For a `replacing_mergetree` table that is every superseded
/// version, so a `COUNT(*)`/`SUM(...)` answered this way over-reports — which is
/// exactly the shape of the live analytics double-count: 158 where the raw
/// events proved 72. The columnar engine's own fast paths collapse versions
/// first and so do not consult this; every other engine must, because a table
/// created before per-table engine routing existed keeps its rows in the
/// default engine and boot reconciliation deliberately leaves them there.
///
/// Declining is always safe: the executor falls back to the scan path, which
/// applies the dedup.
pub fn fast_path_blocked_by_replacing(table: &str) -> bool {
    crate::columnar::replacing_config(table).is_some()
}

/// Collapse superseded `replacing_mergetree` versions in a FULL-scan result.
///
/// A no-op for every table that is not registered as a replacing table, which
/// is all of them but a handful. Engines that store physical rows call this at
/// the end of `scan()` — the logical read — and leave `scan_physical()`,
/// `scan_where_eq_positions()` and the index-position paths untouched, because
/// UPDATE/DELETE address rows by physical identity and must see every version.
///
/// This lives at the engine boundary rather than in the executor because
/// `scan()` has many callers and only one meaning: "the rows of this table".
/// The columnar engine has always answered it that way; the others answered
/// with every superseded version, which is only invisible for as long as a
/// replacing table is always served by the columnar engine — and a table
/// created before per-table engine routing existed is not.
pub fn collapse_replacing_scan(table: &str, rows: Vec<Row>) -> Vec<Row> {
    match crate::columnar::replacing_config(table) {
        Some(cfg) => crate::columnar::dedup_replacing_rows(rows, &cfg),
        None => rows,
    }
}

/// The current session, or `None` when it cannot be determined.
///
/// `None` means "unknown", NOT "no session", and callers must treat it that
/// way. The buffer pool uses this to decide whether a dirtied page belongs to
/// the transaction currently applying, and answering "different session" on a
/// missing task-local would drop the page's undo record — silently restoring
/// the torn-transaction bug for exactly the writes that run off-task.
pub fn current_storage_session() -> Option<u64> {
    #[cfg(feature = "server")]
    {
        STORAGE_SESSION_ID.try_with(|&id| id).ok()
    }
    #[cfg(not(feature = "server"))]
    {
        // Embedded/core-only has no concurrent sessions to confuse.
        None
    }
}

/// Comparison operator for predicate-filtered fast aggregates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl FilterOp {
    /// Flip operand order: `lit OP col` is equivalent to `col OP.flip() lit`.
    pub fn flip(self) -> Self {
        match self {
            FilterOp::Lt => FilterOp::Gt,
            FilterOp::Le => FilterOp::Ge,
            FilterOp::Gt => FilterOp::Lt,
            FilterOp::Ge => FilterOp::Le,
            other => other,
        }
    }
}

/// Transaction isolation levels, ordered weakest to strongest.
///
/// `READ UNCOMMITTED` is absent on purpose: like PostgreSQL, Nucleus treats a
/// request for it as `READ COMMITTED` rather than offering dirty reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IsolationLevel {
    ReadCommitted,
    RepeatableRead,
    Snapshot,
    Serializable,
}

impl IsolationLevel {
    pub fn parse(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "read uncommitted" | "read committed" => Some(Self::ReadCommitted),
            "repeatable read" => Some(Self::RepeatableRead),
            "snapshot" => Some(Self::Snapshot),
            "serializable" => Some(Self::Serializable),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadCommitted => "read committed",
            Self::RepeatableRead => "repeatable read",
            Self::Snapshot => "snapshot",
            Self::Serializable => "serializable",
        }
    }
}

/// True when no key can lie inside `low..=high`, so a `BTreeMap::range` over it
/// must not be attempted.
///
/// `range(low..=high)` **panics** when `low > high`, and ordinary SQL produces
/// that: a contradictory predicate (`id >= 20 AND id <= -5`), or a bound whose
/// type does not match the indexed column — a comparison's open end is a
/// sentinel derived from the *literal's* type, so `v < '2'` on an INT column
/// yields `Text("")..=Int32(2)`, which is reversed under `Value`'s type-rank
/// ordering. Either way the answer is "no rows", never a crashed query.
///
/// The comparison deliberately uses the same `Ord` the map is keyed by. A
/// coercing comparison can call these two bounds equal or incomparable and let
/// the panic straight through.
pub(crate) fn range_cannot_match(low: Bound<&Value>, high: Bound<&Value>) -> bool {
    match (low, high) {
        (Bound::Included(l), Bound::Included(h)) => l > h,
        // Any strict side makes an equal pair empty rather than single-valued.
        (Bound::Included(l), Bound::Excluded(h))
        | (Bound::Excluded(l), Bound::Included(h))
        | (Bound::Excluded(l), Bound::Excluded(h)) => l >= h,
        // An open side can always be satisfied.
        _ => false,
    }
}

/// Narrow a materialized row to `projection`, in projection order.
///
/// An index past the row's width reads as NULL rather than shrinking the row:
/// the caller pairs these rows with column metadata built from the same
/// projection, and a row that silently loses a column stops lining up with it.
/// (Schema evolution is the real source of a short row — a column added after
/// this one was written.)
pub(crate) fn project_row(row: &Row, projection: &[usize]) -> Row {
    projection
        .iter()
        .map(|&i| row.get(i).cloned().unwrap_or(Value::Null))
        .collect()
}

/// The storage engine trait. All storage backends implement this.
/// Principle 1: subsystems interact through clean abstractions.
#[async_trait::async_trait]
pub trait StorageEngine: Send + Sync {
    /// The backup coordinator for this engine, when it has one.
    ///
    /// This is the route a RUNNING server uses to back itself up. An external
    /// process cannot take a consistent snapshot of a live data directory —
    /// it holds no locks and sees no LSNs — which is why PostgreSQL has
    /// `pg_basebackup` talk to the server rather than read its files. The
    /// executor holds an `Arc<dyn StorageEngine>` with no path to the concrete
    /// engine underneath, so the trait must offer the handle explicitly.
    /// Engines with no physical snapshot (memory, MVCC) correctly return None.
    fn as_backup_coordinator(&self) -> Option<&dyn crate::backup::BackupCoordinator> {
        None
    }

    /// This engine as a columnar engine, when it is one.
    ///
    /// Columnar/MergeTree tables are served by a per-table engine, and DDL
    /// needs the concrete type to register a sort key on the store that
    /// actually serves the table's reads. Same shape as
    /// [`as_backup_coordinator`](Self::as_backup_coordinator): the executor
    /// holds `Arc<dyn StorageEngine>` and has no other route back.
    #[cfg(feature = "server")]
    fn as_columnar(&self) -> Option<&columnar_engine::ColumnarStorageEngine> {
        None
    }

    /// The engine family this instance belongs to, for kind-safety checks that
    /// must not depend on the concrete type: "default", "lsm", or "columnar"
    /// (the columnar family: columnar/mergetree/replacing_mergetree). The
    /// lsm-vs-columnar distinction is the one that matters on disk -- both
    /// read the SAME per-table directory in different formats.
    fn engine_kind(&self) -> &'static str {
        "default"
    }

    /// Whether this engine collapses `replacing_mergetree` versions on its own
    /// read paths. See [`fast_path_blocked_by_replacing`].
    ///
    /// Only the columnar engine does. That was fine for as long as a
    /// `replacing_mergetree` table was always served by one — but a table
    /// created before per-table engine routing existed has its rows in the
    /// DEFAULT engine, and boot reconciliation deliberately leaves them there
    /// rather than pointing reads at an empty columnar engine. For those, the
    /// executor applies the dedup instead, and the aggregate fast paths (which
    /// count PHYSICAL rows) must decline. See
    /// `Executor::needs_executor_replacing_dedup`.
    fn dedups_replacing(&self) -> bool {
        false
    }

    async fn create_table(&self, table: &str) -> Result<(), StorageError>;
    async fn drop_table(&self, table: &str) -> Result<(), StorageError>;
    async fn insert(&self, table: &str, row: Row) -> Result<(), StorageError>;
    /// Insert a row, atomically enforcing the given UNIQUE/PRIMARY KEY column sets
    /// (each is a list of column indices) so that two concurrent transactions
    /// cannot both insert the same key. Returns `StorageError::UniqueViolation` on
    /// conflict. Default: plain `insert()` — engines without atomic unique support
    /// rely on the executor's snapshot check (correct single-threaded, but racy).
    async fn insert_unique(
        &self,
        table: &str,
        row: Row,
        _unique_col_sets: &[Vec<usize>],
    ) -> Result<(), StorageError> {
        self.insert(table, row).await
    }
    /// Update rows enforcing the given UNIQUE/PK column sets atomically on the new
    /// values (so concurrent updates can't move two rows to the same key).
    /// `updates` are `(position, new_row)`. Default: plain `update()`.
    /// Update rows that change a PRIMARY KEY or UNIQUE column.
    ///
    /// Takes `(position, read row, new row)` for the same reason
    /// [`update_if_unchanged`](Self::update_if_unchanged) does: the executor
    /// resolves a position and then awaits before writing, and on the paged
    /// engines a position is a physical address whose slot a concurrent
    /// DELETE + INSERT can hand to a different row inside that window. The
    /// default delegates to `update_if_unchanged`, so an engine that checks
    /// identity there checks it here too.
    ///
    /// This used to take `(position, new row)` and call `update()` directly,
    /// which left the identity re-check absent on exactly the updates where
    /// writing the wrong row produces a duplicate primary key.
    async fn update_unique(
        &self,
        table: &str,
        updates: &[(usize, Row, Row)],
        _unique_col_sets: &[Vec<usize>],
    ) -> Result<usize, StorageError> {
        self.update_if_unchanged(table, updates).await
    }
    async fn scan(&self, table: &str) -> Result<Vec<Row>, StorageError>;
    /// Scan all visible rows WITHOUT recording SIREAD locks. For INTERNAL
    /// maintenance reads (zone-map rebuild, stats refresh) that are not part of
    /// the transaction's logical read set and so must not create SSI
    /// rw-conflicts. Default: same as `scan()`.
    async fn scan_for_maintenance(&self, table: &str) -> Result<Vec<Row>, StorageError> {
        self.scan(table).await
    }
    /// Scan with an early-exit limit. Returns at most `limit` rows.
    /// Default: delegates to scan() + truncate.
    async fn scan_limit(&self, table: &str, limit: usize) -> Result<Vec<Row>, StorageError> {
        let mut rows = self.scan(table).await?;
        rows.truncate(limit);
        Ok(rows)
    }
    /// Stream rows in batches through an mpsc channel. Default implementation
    /// delegates to `scan()` and sends all rows as a single chunk. Engines with
    /// page-level access (e.g. DiskEngine) can override to send rows as pages
    /// are read, enabling O(batch_size) peak memory for consumers.
    async fn scan_chunked(
        &self,
        table: &str,
        tx: tokio::sync::mpsc::Sender<Vec<Row>>,
        batch_size: usize,
    ) -> Result<(), StorageError> {
        let rows = self.scan(table).await?;
        for chunk in rows.chunks(batch_size.max(1)) {
            if tx.send(chunk.to_vec()).await.is_err() {
                break; // Receiver dropped — consumer is done
            }
        }
        Ok(())
    }

    /// Delete rows at the given scan-order positions. Returns number deleted.
    async fn delete(&self, table: &str, positions: &[usize]) -> Result<usize, StorageError>;
    /// Update rows at the given scan-order positions with new row values.
    async fn update(&self, table: &str, updates: &[(usize, Row)]) -> Result<usize, StorageError>;

    /// Update rows the caller resolved earlier, carrying the row it read
    /// (`(position, read, new)`), and apply each write only if the position
    /// still addresses that row.
    ///
    /// A statement resolves positions, then awaits — triggers, RLS, CHECK/FK
    /// constraints, derived-index maintenance — before writing. On an engine
    /// whose positions are physical addresses, the row can be deleted and its
    /// address handed to a different row inside that window, and a write that
    /// trusted the address alone would overwrite an unrelated row (leaving two
    /// rows with the same primary key). Engines whose positions are stable row
    /// identities for the life of the row need no re-check.
    ///
    /// Default: ignore the read row and delegate to `update()`.
    async fn update_if_unchanged(
        &self,
        table: &str,
        updates: &[(usize, Row, Row)],
    ) -> Result<usize, StorageError> {
        let plain: Vec<(usize, Row)> = updates
            .iter()
            .map(|(pos, _read, new_row)| (*pos, new_row.clone()))
            .collect();
        self.update(table, &plain).await
    }

    /// [`update_unique`](Self::update_unique) with the value check of
    /// [`update_if_value_unchanged`](Self::update_if_value_unchanged).
    ///
    /// An UPDATE that changes a PRIMARY KEY or UNIQUE column goes through
    /// `update_unique`, and it inherits the same lost-update problem: a
    /// concurrent session can change a different column of the same row between
    /// this statement's read and its write, and the identity check — which
    /// compares key columns — does not notice.
    ///
    /// Default: delegate to `update_unique` and report every position as
    /// written, which is exactly today's behaviour. Only an engine that can say
    /// WHICH rows it refused should claim any of them did.
    async fn update_unique_if_value_unchanged(
        &self,
        table: &str,
        updates: &[(usize, Row, Row)],
        unique_col_sets: &[Vec<usize>],
    ) -> Result<Vec<usize>, StorageError> {
        self.update_unique(table, updates, unique_col_sets).await?;
        Ok(updates.iter().map(|(pos, _, _)| *pos).collect())
    }

    /// Apply each write only if the row still holds exactly the values the
    /// caller read, and report the positions that were written.
    ///
    /// This is the check a statement-level read-modify-write needs.
    /// [`update_if_unchanged`](Self::update_if_unchanged) asks whether the
    /// address still holds the same ROW, comparing primary key columns — which
    /// is what `UPDATE t SET n = n + 1 WHERE id = 1` leaves alone, so that
    /// check passes even when another session has already changed `n` since
    /// this statement read it. Both writes then land, the second erasing the
    /// first, and both report `UPDATE 1`. Measured at 4 sessions x 100
    /// increments landing 380-392 of 400, every statement acknowledged.
    ///
    /// The default applies everything and reports every position as written,
    /// which is the pre-existing behaviour: an engine that cannot say which
    /// individual rows lost a race must not claim one did. A caller that
    /// re-evaluated and retried a row that had in fact been written would apply
    /// the increment twice, so an imprecise answer here is worse than none.
    async fn update_if_value_unchanged(
        &self,
        table: &str,
        updates: &[(usize, Row, Row)],
    ) -> Result<Vec<usize>, StorageError> {
        self.update_if_unchanged(table, updates).await?;
        Ok(updates.iter().map(|(pos, _, _)| *pos).collect())
    }

    /// Delete counterpart of [`update_if_unchanged`](Self::update_if_unchanged):
    /// `(position, row the caller read)`. The complete observed value must
    /// still match; retaining the same primary key does not preserve a revision
    /// predicate after a competing replacement.
    ///
    /// Default: ignore the positions and re-resolve each target against a fresh
    /// scan by matching the row. An engine whose positions are dense scan
    /// ordinals (`MemoryEngine` removes from a `Vec`, so every later ordinal
    /// shifts down) renumbers on every delete, including the ones a cascade
    /// performs partway through this same statement, so an ordinal resolved
    /// earlier means nothing by the time it is used. Each target consumes at
    /// most one row, so a target list that is a subset of several identical
    /// rows deletes only as many as were asked for.
    async fn delete_if_unchanged(
        &self,
        table: &str,
        targets: &[(usize, Row)],
    ) -> Result<usize, StorageError> {
        let mut current = self.scan_physical(table).await?;
        let mut positions = Vec::with_capacity(targets.len());
        for (_, wanted) in targets {
            if let Some(i) = current.iter().position(|(_, row)| row == wanted) {
                positions.push(current.remove(i).0);
            }
        }
        self.delete(table, &positions).await
    }

    /// Re-read a table's column schema from the catalog into any cache the
    /// engine keeps. Called after ALTER TABLE so an engine that caches its own
    /// column types (e.g. the disk engine's meta page) stays consistent with
    /// the catalog — otherwise it serializes rows against the stale shape.
    /// Default: no-op, for engines that read the catalog on every access.
    async fn sync_schema(&self, _table: &str) -> Result<(), StorageError> {
        Ok(())
    }

    /// Rebuild every secondary index on `table` from its current rows. Called
    /// after ALTER TABLE ADD COLUMN so indexes recover from the row rewrite the
    /// backfill performs (the incremental index maintenance during that rewrite
    /// reads pre-widen tuples against the post-widen schema and can leave stale
    /// entries). Default: no-op, for engines that don't keep secondary indexes.
    /// Bracket a wholesale table REWRITE (e.g. ALTER TABLE ADD COLUMN's
    /// scan→update→rebuild). While at least one rewrite is active, engines
    /// whose unique checks consult secondary structures must fall back to
    /// authoritative row scans — mid-rewrite those structures are not a
    /// reliable superset of live rows. Default: no-op.
    fn begin_table_rewrite(&self, _table: &str) {}
    /// See [`begin_table_rewrite`](Self::begin_table_rewrite). Default: no-op.
    fn end_table_rewrite(&self, _table: &str) {}

    async fn rebuild_table_indexes(&self, _table: &str) -> Result<(), StorageError> {
        Ok(())
    }

    /// Move `table` to the catalog's CURRENT column list and rewrite every
    /// physical row to match, as one step: `rows` is the complete set of
    /// `(address, widened-or-narrowed row)` pairs from `scan_physical`.
    ///
    /// ALTER TABLE ADD/DROP COLUMN calls this after updating the catalog.
    /// Engines that cache a column layout and write tuples against it MUST NOT
    /// let the layout change take effect without the rows following it, and
    /// must not leave half of each behind on failure: a tuple written at the
    /// old width fails to decode against the new column list (`corrupt tuple:
    /// … does not decode`), and the whole table stops being readable.
    ///
    /// The default is the legacy three-step sequence, correct for engines
    /// whose rows carry no layout (the in-memory engines). The disk stack
    /// overrides it to make the sequence all-or-nothing and to keep it out of
    /// a transaction's write buffer.
    async fn rewrite_table(&self, table: &str, rows: &[(usize, Row)]) -> Result<(), StorageError> {
        self.sync_schema(table).await?;
        if !rows.is_empty() {
            self.update(table, rows).await?;
        }
        self.rebuild_table_indexes(table).await
    }

    /// Scan returning only rows where column `col_idx` equals `value`, with
    /// their scan-order positions. Enables UPDATE/DELETE by PK without
    /// materialising the entire table. Default: full scan + filter.
    async fn scan_where_eq_positions(
        &self,
        table: &str,
        col_idx: usize,
        value: &crate::types::Value,
    ) -> Result<Vec<(usize, Row)>, StorageError> {
        let rows = self.scan(table).await?;
        Ok(rows
            .into_iter()
            .enumerate()
            // Coercing eq (loose_eq), matching the slow WHERE path and Postgres:
            // a text-bound BIGINT PK (Int64) must still match an Int32/text
            // literal, else UPDATE/DELETE by PK silently no-ops.
            .filter(|(_, row)| row.get(col_idx).is_some_and(|v| v.loose_eq(value)))
            .collect())
    }

    /// Scan returning every *physical* row with its physical scan-order
    /// position — for UPDATE/DELETE, whose returned positions are fed back to
    /// `update()`/`delete()` (which index physical storage). Unlike `scan()`,
    /// this must NOT apply read-time dedup: on a replacing/aggregating
    /// MergeTree, `scan()` collapses and reorders rows, so its positions would
    /// not map to physical rows and a mutation would hit the wrong row or
    /// silently no-op. Default: full physical scan (engines without read-time
    /// dedup are already physical, so `scan()` is correct for them).
    async fn scan_physical(&self, table: &str) -> Result<Vec<(usize, Row)>, StorageError> {
        let rows = self.scan(table).await?;
        Ok(rows.into_iter().enumerate().collect())
    }

    /// Notify the storage engine of a table's column schema (for WAL persistence).
    /// Default: no-op. Durable engines override this to log schema to WAL.
    fn store_table_schema(&self, _table: &str, _columns: &[(String, crate::types::DataType)]) {}

    /// Batch-insert multiple rows. Default implementation loops over `insert()`.
    /// Override for engines that can hold one lock / one transaction for the batch.
    async fn insert_batch(&self, table: &str, rows: Vec<Row>) -> Result<(), StorageError> {
        for row in rows {
            self.insert(table, row).await?;
        }
        Ok(())
    }

    // -- Index operations (default: no-op / unsupported) --

    /// Build a B-tree index on the given column. `col_idx` is the 0-based
    /// column position in the table schema.
    async fn create_index(
        &self,
        _table: &str,
        _index_name: &str,
        _col_idx: usize,
    ) -> Result<(), StorageError> {
        Ok(())
    }
    /// Drop an index by name.
    async fn drop_index(&self, _index_name: &str) -> Result<(), StorageError> {
        Ok(())
    }
    /// Point-lookup rows via a named index. Returns matching rows.
    async fn index_lookup(
        &self,
        _table: &str,
        _index_name: &str,
        _value: &Value,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        Ok(None)
    }
    /// Look up rows via a named index and return their tuple ADDRESSES as well
    /// as their contents.
    ///
    /// `index_lookup` returns rows, which is enough for a `SELECT` and useless
    /// for an `UPDATE`/`DELETE`: those hand a position back to `update()` /
    /// `delete()`. Without this, the DML path had no way to use an index and
    /// fell back to `scan_where_eq_positions` — a full page scan with an inline
    /// filter — so a single-row `DELETE ... WHERE id = K` read the whole table,
    /// once per statement, quadratic over a batch.
    ///
    /// `Ok(None)` means "this engine cannot answer that from an index", which
    /// is NOT the same as "no rows matched" (`Ok(Some(vec![]))`). A caller that
    /// conflates them turns an unsupported engine into an empty result set, so
    /// every caller must fall back on `None` rather than treat it as empty.
    ///
    /// `col_idx` is the indexed column's position in the row. It is passed
    /// rather than derived because a wrapping engine has to apply its own
    /// uncommitted state to the answer — rows this transaction inserted have
    /// no index entry at all — and it cannot ask the inner engine which column
    /// an index is on.
    async fn index_lookup_positions(
        &self,
        _table: &str,
        _index_name: &str,
        _col_idx: usize,
        _value: &Value,
    ) -> Result<Option<Vec<(usize, Row)>>, StorageError> {
        Ok(None)
    }
    /// Range-lookup rows via a named index.
    ///
    /// Bounds are `std::ops::Bound`, not a `&Value` pair, because SQL can ask
    /// for ranges this layer previously could not express. A one-sided
    /// predicate (`id < 100`) has no opposite bound, and synthesizing one is
    /// impossible for an unbounded domain like TEXT. The planner therefore had
    /// nowhere to put a single bound, so it emitted the predicate as a
    /// `lookup_key` the executor could only interpret as an equality — which it
    /// is not — and every one-sided range on an indexed column declined the
    /// index scan and re-ran the whole query on the AST path.
    async fn index_lookup_range(
        &self,
        _table: &str,
        _index_name: &str,
        _low: Bound<&Value>,
        _high: Bound<&Value>,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        Ok(None)
    }
    /// Synchronous point-lookup for use in contexts where `.await` is unsafe
    /// (e.g. deeply nested `Box::pin` futures on single-threaded runtimes).
    /// Engines with synchronous internals should override this.
    fn index_lookup_sync(
        &self,
        _table: &str,
        _index_name: &str,
        _value: &Value,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        Ok(None)
    }
    /// Scan a table returning only the projected columns.
    ///
    /// `projection` contains 0-based column indices into the table schema.
    /// The returned rows contain only those columns, in projection order.
    /// `limit`, when set, stops as soon as that many rows are assembled —
    /// same contract as `scan_limit`, so a projected scan never gives up the
    /// early exit a `LIMIT` would otherwise have had.
    /// Default: delegates to `scan()`/`scan_limit()` and post-filters columns.
    /// Engines with page-level access (e.g. DiskEngine) override this to
    /// skip decoding non-projected columns during deserialization.
    async fn scan_projected(
        &self,
        table: &str,
        projection: &[usize],
        limit: Option<usize>,
    ) -> Result<Vec<Row>, StorageError> {
        let rows = match limit {
            Some(n) => self.scan_limit(table, n).await?,
            None => self.scan(table).await?,
        };
        Ok(rows
            .into_iter()
            .map(|row| project_row(&row, projection))
            .collect())
    }

    /// Scan only the projected columns, skipping data the engine can PROVE
    /// cannot match `prune`.
    ///
    /// `prune` is `(column name, predicate)` and is purely advisory: the caller
    /// applies the full predicate to whatever comes back, so an engine that
    /// ignores the hint is correct and an engine that uses it must never skip
    /// data that could match. Default: ignore it.
    ///
    /// This exists because zone maps were being consulted *after* the rows were
    /// materialized, where they can discard rows but cannot save any of the
    /// work of producing them. Statistics can only pay for themselves below the
    /// scan, which means the predicate has to get down here.
    async fn scan_projected_pruned(
        &self,
        table: &str,
        projection: &[usize],
        limit: Option<usize>,
        _prune: Option<(&str, &crate::storage::granule_stats::FilterPredicate)>,
    ) -> Result<Vec<Row>, StorageError> {
        self.scan_projected(table, projection, limit).await
    }

    /// Synchronous range lookup for index scans.
    fn index_lookup_range_sync(
        &self,
        _table: &str,
        _index_name: &str,
        _low: Bound<&Value>,
        _high: Bound<&Value>,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        Ok(None)
    }

    /// Index-only scan: return all distinct key values from the named index
    /// without touching the heap/table data. Each returned row contains a
    /// single element — the indexed column value. Returns `None` if the
    /// engine does not support this operation.
    ///
    /// When `eq_value` is `Some`, returns only entries matching that key
    /// (equivalent to a point lookup but returning only the index column).
    /// When `range` is `Some((low, high))`, returns entries in [low, high].
    /// When both are `None`, returns all index entries (full index scan).
    fn index_only_scan(
        &self,
        _table: &str,
        _index_name: &str,
        _eq_value: Option<&Value>,
        _range: Option<(&Value, &Value)>,
    ) -> Option<Vec<Row>> {
        None
    }

    // -- Transaction lifecycle (default: auto-commit / no-op) --

    /// The strongest isolation level this engine can actually honour.
    ///
    /// The caller REFUSES anything stronger. Silently accepting a level an
    /// engine does not implement is how `BEGIN ISOLATION LEVEL SERIALIZABLE`
    /// came to run at read-committed on the shipping engine: two transactions
    /// doing a read-modify-write both committed and one increment was lost,
    /// where PostgreSQL aborts one with 40001. Nothing surfaced it, because
    /// `set_next_isolation_level` has a no-op default and the engine that
    /// `main.rs` builds never overrode it.
    ///
    /// The default is the weakest level, so an engine that implements nothing
    /// promises nothing. Raise it only with evidence — over-claiming here costs
    /// users data, under-claiming costs them an error message.
    /// Bound how long a transaction may block acquiring a lock, in
    /// milliseconds (0 = wait forever). Default: no-op — an optimistic engine
    /// has nothing to time out, and an engine with no isolation machinery has
    /// no locks to wait on.
    fn set_lock_timeout_ms(&self, _ms: u64) {}

    /// Bound one session's lock waits (`None` = the engine default again).
    /// Per session so that `SET lock_timeout` cannot change another
    /// connection's behaviour. Default: no-op, as above.
    fn set_session_lock_timeout_ms(&self, _session: u64, _ms: Option<u64>) {}

    fn max_isolation_level(&self) -> IsolationLevel {
        IsolationLevel::ReadCommitted
    }

    /// Set the isolation level for the next BEGIN. Only ever called with a
    /// level at or below [`max_isolation_level`](Self::max_isolation_level).
    fn set_next_isolation_level(&self, _level: &str) {}
    /// Fsync the WAL to stable storage. Ensures all auto-committed writes are
    /// durable against OS/power crashes. No-op for engines without a WAL.
    fn sync(&self) -> Result<(), StorageError> {
        Ok(())
    }
    /// Make all work applied so far durable before the client is acked.
    ///
    /// This is the commit point: called at the end of an autocommit write
    /// statement, or at COMMIT of an explicit transaction, when
    /// `synchronous_commit` is on. Unlike `sync`, engines whose WAL is written
    /// lazily (page-image logging at flush time) must first LOG the images of
    /// pages dirtied since the last force, then group-sync — otherwise the
    /// fsync covers nothing. Engines without a WAL no-op.
    async fn make_durable(&self) -> Result<(), StorageError> {
        Ok(())
    }
    /// Cheap check: does `make_durable` currently have work to do? Lets the
    /// executor skip per-engine durability calls on engines a statement never
    /// touched. Default: false (no-op engines never have pending work).
    fn durability_pending(&self) -> bool {
        false
    }

    /// Force the on-disk schema/directory (table→first-page map + free list)
    /// durable, regardless of whether any data page is WAL-pending.
    ///
    /// This is the DDL commit primitive. A bare `CREATE TABLE` (or dropping an
    /// empty table) dirties no data page, so `make_durable`'s pending-page gate
    /// would skip forcing the directory — leaving the catalog, which is fsync'd
    /// on every DDL, ahead of storage. On a crash there, storage would either
    /// not know a just-created table or trust a stale first-page pointer. Called
    /// before the catalog is persisted so storage is never behind it. Engines
    /// without a persistent directory no-op.
    async fn flush_schema(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// The next LSN this engine's WAL will assign (`0` when it has no LSNs).
    /// Read once at executor construction for the S7 reclaim horizon.
    fn current_wal_lsn(&self) -> u64 {
        0
    }
    /// The most recent checkpoint LSN — the horizon below which WAL segments
    /// are reclaimable (`0` when the engine has no WAL or tracks no horizon).
    /// Operator surface for `SHOW WAL_STATUS`; not used for reclaim decisions.
    fn wal_checkpoint_lsn(&self) -> u64 {
        0
    }
    /// Total bytes the WAL currently occupies on disk (`0` when the engine
    /// has no WAL). Feeds the `nucleus_wal_size_bytes` gauge.
    fn wal_size_bytes(&self) -> u64 {
        0
    }
    /// Cumulative WAL statistics for this engine: `(bytes_written, syncs)`
    /// since the engine was opened. Engines without a WAL return `(0, 0)`.
    fn wal_stats(&self) -> (u64, u64) {
        (0, 0)
    }
    /// Begin an explicit transaction. Engines that support MVCC will take a
    /// snapshot; simple engines do nothing.
    async fn begin_txn(&self) -> Result<(), StorageError> {
        Ok(())
    }
    /// Stage the S63 enlistment payload to be written into this session's
    /// next COMMIT record. Called by the executor's commit path immediately
    /// before [`StorageEngine::commit_txn`], under the same session scope the
    /// commit itself runs in; the engine keys the slot by that session so two
    /// concurrent committers cannot pick up each other's marker. Engines
    /// without a transactional commit record ignore it.
    fn set_pending_enlistment(&self, _body: [u8; 10]) {}
    /// The coordinating transaction ids recovered from this engine's commit
    /// records (S63) — the set the specialty-WAL recovery filter keys on.
    /// Engines that cannot recover one (in-memory, or no commit record at
    /// all) return an empty set, which makes the filter discard every
    /// id-carrying specialty record; only engines that really do persist
    /// commit markers should override this.
    fn committed_xacts(&self) -> std::sync::Arc<std::collections::HashSet<u64>> {
        std::sync::Arc::new(std::collections::HashSet::new())
    }
    /// Durable marker that a coordinating transaction committed, for engines
    /// where an explicit transaction writes no commit record of its own (the
    /// non-MVCC disk engine): without it, a BEGIN/COMMIT touching only
    /// specialty models leaves nothing on the SQL side to vouch for the
    /// transaction at recovery. Errors fail the COMMIT.
    fn log_xact_commit(&self, _body: &[u8; 10]) -> Result<(), StorageError> {
        Ok(())
    }
    /// Commit the current transaction.
    async fn commit_txn(&self) -> Result<(), StorageError> {
        Ok(())
    }
    /// Abort (rollback) the current transaction.
    async fn abort_txn(&self) -> Result<(), StorageError> {
        Ok(())
    }
    /// Create a savepoint within the current transaction.
    async fn savepoint(&self, _name: &str) -> Result<(), StorageError> {
        Ok(())
    }
    /// Rollback to a named savepoint.
    async fn rollback_to_savepoint(&self, _name: &str) -> Result<(), StorageError> {
        Ok(())
    }
    /// Release a named savepoint.
    async fn release_savepoint(&self, _name: &str) -> Result<(), StorageError> {
        Ok(())
    }
    /// Whether this engine supports real MVCC transactions.
    fn supports_mvcc(&self) -> bool {
        false
    }
    /// Refresh the current transaction's read snapshot for a new statement.
    /// Under READ COMMITTED each statement must see data committed since the
    /// previous statement, so the snapshot is re-taken at statement start. A
    /// no-op for SNAPSHOT/SERIALIZABLE (snapshot is fixed at BEGIN) and for
    /// engines without MVCC. Default: no-op.
    fn refresh_statement_snapshot(&self) {}
    /// Whether `session_id`'s open transaction holds uncommitted writes
    /// inside THIS engine (buffered ops, undo-logged versions). The
    /// snapshot-lease acquire path drains such transactions before taking
    /// the lease (Consumer-2 follow-up): on engines without versioning a
    /// parked writer's uncommitted rows are already visible to readers, and
    /// on every engine its COMMIT could land mid-window. Engines whose
    /// in-transaction writes are the executor's responsibility (before-images
    /// in `TxnState::engine_snapshots`, cross-model enlistment) keep the
    /// default — the executor's drain predicate covers those.
    fn session_has_uncommitted_writes(&self, _session_id: u64) -> bool {
        false
    }
    /// Pin the current session's transaction read snapshot to the CURRENT
    /// committed moment, regardless of isolation level (snapshot-lease
    /// acquire): the lease's point-in-time view is the ACQUIRE moment, not
    /// the BEGIN moment, so a versioning engine re-takes the snapshot here
    /// and suppresses the per-statement READ COMMITTED refresh for the rest
    /// of the transaction. No-op for engines without snapshots (the lease's
    /// writer gate + drain freeze the committed state for them).
    fn refresh_txn_snapshot(&self) {}
    /// Flush all dirty data to stable storage. Engines that don't persist
    /// can no-op (the default).
    async fn flush_all_dirty(&self) -> Result<(), StorageError> {
        Ok(())
    }
    /// Perform a checkpoint: flush dirty pages, write a WAL checkpoint record,
    /// and truncate old WAL segments. Engines without WAL can no-op (the default).
    async fn checkpoint(&self) -> Result<(), StorageError> {
        Ok(())
    }
    /// Vacuum a table: reclaim dead tuples and compact pages.
    /// Returns (pages_scanned, dead_tuples_reclaimed, pages_freed, bytes_reclaimed).
    async fn vacuum(&self, _table: &str) -> Result<(usize, usize, usize, usize), StorageError> {
        Ok((0, 0, 0, 0))
    }
    /// Vacuum all tables. Returns total (pages_scanned, dead_tuples_reclaimed, pages_freed, bytes_reclaimed).
    async fn vacuum_all(&self) -> Result<(usize, usize, usize, usize), StorageError> {
        Ok((0, 0, 0, 0))
    }

    // ── Aggregate fast paths (default: None = engine doesn't support it) ──────

    /// Fast COUNT(*) without scanning rows. Returns None if unsupported.
    fn fast_count_all(&self, _table: &str) -> Option<usize> {
        None
    }

    /// Fast SUM + non-null-count for a numeric column addressed by scan-order
    /// index. Returns `(sum, non_null_count)` so the caller can derive AVG.
    /// Returns None if unsupported or if the column is non-numeric.
    fn fast_sum_f64(&self, _table: &str, _col_idx: usize) -> Option<(f64, usize)> {
        None
    }

    /// Fast GROUP BY: `(key_value, row_count, avg_of_val_col)` triples.
    /// `key_col` and `val_col` are scan-order column indexes.
    /// Returns None if unsupported.
    fn fast_group_by(
        &self,
        _table: &str,
        _key_col: usize,
        _val_col: Option<usize>,
    ) -> Option<Vec<(crate::types::Value, i64, Option<f64>)>> {
        None
    }

    /// Fast COUNT where `filter_col == filter_val`. Returns None if unsupported.
    fn fast_count_filtered(
        &self,
        _table: &str,
        _filter_col: usize,
        _filter_val: &crate::types::Value,
    ) -> Option<usize> {
        None
    }

    /// Fast SUM + non-null-count filtered by a single equality predicate.
    /// Returns `(sum, count)` over rows where `filter_col == filter_val`.
    fn fast_sum_f64_filtered(
        &self,
        _table: &str,
        _val_col: usize,
        _filter_col: usize,
        _filter_val: &crate::types::Value,
    ) -> Option<(f64, usize)> {
        None
    }

    /// Fast MIN over a numeric column. Returns None if unsupported or column is empty.
    fn fast_min_f64(&self, _table: &str, _col_idx: usize) -> Option<f64> {
        None
    }

    /// Fast MAX over a numeric column. Returns None if unsupported or column is empty.
    fn fast_max_f64(&self, _table: &str, _col_idx: usize) -> Option<f64> {
        None
    }

    /// Scan rows matching a single equality predicate, avoiding full materialization.
    /// Returns `None` if the engine does not support this optimisation (caller falls
    /// back to full scan + filter). The returned rows always include ALL columns.
    ///
    /// On success returns `(matched_rows, rows_examined)` where `rows_examined` is the
    /// number of visible rows the engine had to inspect to evaluate the predicate —
    /// i.e. the size of the sequential scan. Callers must report `rows_examined` (not
    /// `matched_rows.len()`) to the `rows_scanned` metric so it reflects rows EXAMINED,
    /// matching Postgres `EXPLAIN ANALYZE` Seq Scan semantics and the cost-based index
    /// advisor's selectivity model.
    fn fast_scan_where_eq(
        &self,
        _table: &str,
        _filter_col: usize,
        _filter_val: &Value,
    ) -> Option<(Vec<Row>, usize)> {
        None
    }

    /// Scan rows where `filter_col` is between `low` and `high` (inclusive).
    /// Returns `None` if the engine does not support this optimisation.
    fn fast_scan_where_range(
        &self,
        _table: &str,
        _filter_col: usize,
        _low: &Value,
        _high: &Value,
    ) -> Option<Vec<Row>> {
        None
    }

    /// Scan+filter+top-K in a single pass. Returns the top `k` rows matching
    /// `filter_col == filter_val`, ordered by `sort_col` (descending if `desc`).
    /// Default returns None (caller falls back to scan + sort + truncate).
    fn fast_scan_where_eq_topk(
        &self,
        _table: &str,
        _filter_col: usize,
        _filter_val: &Value,
        _sort_col: usize,
        _desc: bool,
        _k: usize,
    ) -> Option<Vec<Row>> {
        None
    }

    /// Top-k rows ordered by a single numeric `sort_col` (no filter). Scans only
    /// the sort column, partitions for the k largest (`desc`) / smallest values,
    /// and materializes just those k rows in sort order — avoiding a full
    /// materialize-and-sort of the whole table for `ORDER BY col LIMIT k`.
    /// Returns `None` when unsupported (non-numeric column, NULLs present, etc.),
    /// so the caller falls back to the general sort.
    fn fast_topk(
        &self,
        _table: &str,
        _sort_col: usize,
        _desc: bool,
        _k: usize,
    ) -> Option<Vec<Row>> {
        None
    }

    /// Count rows where `filter_col OP filter_val`, vectorized over columns.
    /// Generalizes equality-filtered count to any comparison. The default
    /// delegates the `=` case to `fast_count_filtered`, so an engine that only
    /// implements equality (e.g. the MVCC row engine) keeps its fast path for
    /// `col = val`; only ordered comparisons need an override. None = unsupported.
    fn fast_count_cmp(
        &self,
        table: &str,
        filter_col: usize,
        op: FilterOp,
        filter_val: &Value,
    ) -> Option<usize> {
        match op {
            FilterOp::Eq => self.fast_count_filtered(table, filter_col, filter_val),
            _ => None,
        }
    }

    /// Sum of `val_col` (and a non-null count) over rows where
    /// `filter_col OP filter_val`, vectorized. Default delegates `=` to
    /// `fast_sum_f64_filtered` (see `fast_count_cmp`). None = unsupported.
    fn fast_sum_f64_cmp(
        &self,
        table: &str,
        val_col: usize,
        filter_col: usize,
        op: FilterOp,
        filter_val: &Value,
    ) -> Option<(f64, usize)> {
        match op {
            FilterOp::Eq => self.fast_sum_f64_filtered(table, val_col, filter_col, filter_val),
            _ => None,
        }
    }

    // ── Per-connection session lifecycle (default: no-op) ──────

    /// Create per-connection storage state for a new session.
    /// Engines with per-session transaction isolation (e.g. MVCC) override this.
    fn create_storage_session(&self, _id: u64) {}
    /// Drop per-connection storage state when a connection closes.
    fn drop_storage_session(&self, _id: u64) {}
}

/// In-memory index: maps a value to the rows that match it.
/// BTreeMap keeps keys sorted for O(log n + k) range lookups.
struct MemIdx {
    col_idx: usize,
    map: BTreeMap<Value, Vec<Row>>,
}

/// In-memory storage engine. Simple HashMap of table name → rows.
/// Useful for testing and for when persistence is not needed.
pub struct MemoryEngine {
    tables: RwLock<HashMap<String, Vec<Row>>>,
    /// index_name → MemIdx
    indexes: SyncRwLock<HashMap<String, MemIdx>>,
    /// table → [index_name] for fast index lookup during insert
    table_idx_names: SyncRwLock<HashMap<String, Vec<String>>>,
}

impl Default for MemoryEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryEngine {
    pub fn new() -> Self {
        Self {
            tables: RwLock::new(HashMap::new()),
            indexes: SyncRwLock::new(HashMap::new()),
            table_idx_names: SyncRwLock::new(HashMap::new()),
        }
    }

    /// Rebuild all indexes for a table from its current rows.
    /// Call after any mutation that changes row positions (delete, update).
    async fn rebuild_indexes(&self, table: &str) {
        // Clone rows out of the async lock before taking sync locks.
        let rows = {
            let tables = self.tables.read().await;
            match tables.get(table) {
                Some(r) => r.clone(),
                None => return,
            }
        };
        let names: Vec<String> = {
            let m = self.table_idx_names.read();
            m.get(table).cloned().unwrap_or_default()
        };
        if names.is_empty() {
            return;
        }
        let mut indexes = self.indexes.write();
        for name in &names {
            if let Some(idx) = indexes.get_mut(name) {
                idx.map.clear();
                for row in &rows {
                    let val = row.get(idx.col_idx).cloned().unwrap_or(Value::Null);
                    idx.map.entry(val).or_default().push(row.clone());
                }
            }
        }
    }

    /// Update all indexes for a table when new rows are appended.
    fn update_indexes_for_new_rows(&self, table: &str, new_rows: &[Row]) {
        let names: Vec<String> = {
            let m = self.table_idx_names.read();
            m.get(table).cloned().unwrap_or_default()
        };
        if names.is_empty() {
            return;
        }
        let mut indexes = self.indexes.write();
        for name in &names {
            if let Some(idx) = indexes.get_mut(name) {
                for row in new_rows {
                    let val = row.get(idx.col_idx).cloned().unwrap_or(Value::Null);
                    idx.map.entry(val).or_default().push(row.clone());
                }
            }
        }
    }
}

impl std::fmt::Debug for MemoryEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryEngine").finish()
    }
}

#[async_trait::async_trait]
impl StorageEngine for MemoryEngine {
    async fn create_table(&self, table: &str) -> Result<(), StorageError> {
        let mut tables = self.tables.write().await;
        // `insert` here REPLACED the table, discarding every row, and returned
        // success — so a duplicate, replayed or raced CREATE emptied a
        // populated table with no error anywhere. This is reachable through
        // the shipped embedded API (`StorageMode::Memory`), not only in tests.
        //
        // Idempotent rather than `TableAlreadyExists`, deliberately: every
        // other engine already treats a repeat create as a no-op that keeps
        // its rows (`MvccEngine` and the columnar store use `or_insert`,
        // `LsmEngine` returns early on `contains_key`, `DiskEngine` checks
        // whether the table was already restored), and recovery paths replay
        // creates. Erroring here would make this one engine reject what the
        // other four accept. (NU-251)
        tables.entry(table.to_string()).or_default();
        Ok(())
    }

    async fn drop_table(&self, table: &str) -> Result<(), StorageError> {
        let mut tables = self.tables.write().await;
        if tables.remove(table).is_none() {
            return Err(StorageError::TableNotFound(table.to_string()));
        }
        Ok(())
    }

    async fn insert(&self, table: &str, row: Row) -> Result<(), StorageError> {
        {
            let mut tables = self.tables.write().await;
            let rows = tables
                .get_mut(table)
                .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
            rows.push(row.clone());
        }
        self.update_indexes_for_new_rows(table, std::slice::from_ref(&row));
        Ok(())
    }

    async fn insert_batch(&self, table: &str, rows: Vec<Row>) -> Result<(), StorageError> {
        if rows.is_empty() {
            return Ok(());
        }
        {
            let mut tables = self.tables.write().await;
            let tbl = tables
                .get_mut(table)
                .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
            for row in &rows {
                tbl.push(row.clone());
            }
        }
        self.update_indexes_for_new_rows(table, &rows);
        Ok(())
    }

    async fn scan(&self, table: &str) -> Result<Vec<Row>, StorageError> {
        let tables = self.tables.read().await;
        let rows = tables
            .get(table)
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
        Ok(collapse_replacing_scan(table, rows.clone()))
    }

    /// Narrow each row as it is copied out of the table. The default
    /// implementation would clone every row whole and then throw most of it
    /// away, which makes a projected scan of a wide table *more* expensive
    /// than an unprojected one.
    async fn scan_projected(
        &self,
        table: &str,
        projection: &[usize],
        limit: Option<usize>,
    ) -> Result<Vec<Row>, StorageError> {
        let tables = self.tables.read().await;
        let rows = tables
            .get(table)
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
        Ok(rows
            .iter()
            .take(limit.unwrap_or(usize::MAX))
            .map(|row| project_row(row, projection))
            .collect())
    }

    async fn scan_limit(&self, table: &str, limit: usize) -> Result<Vec<Row>, StorageError> {
        // Early-exit: clone only the first `limit` rows instead of the whole
        // table. Same order as scan(), so equals scan()[..limit]. Safe here (the
        // in-memory engine records no SIREAD).
        let tables = self.tables.read().await;
        let rows = tables
            .get(table)
            .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
        Ok(rows.iter().take(limit).cloned().collect())
    }

    async fn delete(&self, table: &str, positions: &[usize]) -> Result<usize, StorageError> {
        let count = {
            let mut tables = self.tables.write().await;
            let rows = tables
                .get_mut(table)
                .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
            let mut sorted = positions.to_vec();
            sorted.sort_unstable();
            sorted.dedup();
            let count = sorted.len();
            for &pos in sorted.iter().rev() {
                if pos < rows.len() {
                    rows.remove(pos);
                }
            }
            count
        };
        self.rebuild_indexes(table).await;
        Ok(count)
    }

    async fn update(&self, table: &str, updates: &[(usize, Row)]) -> Result<usize, StorageError> {
        let count = {
            let mut tables = self.tables.write().await;
            let rows = tables
                .get_mut(table)
                .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
            let mut count = 0;
            for (pos, new_row) in updates {
                if *pos < rows.len() {
                    rows[*pos] = new_row.clone();
                    count += 1;
                }
            }
            count
        };
        self.rebuild_indexes(table).await;
        Ok(count)
    }

    async fn create_index(
        &self,
        table: &str,
        index_name: &str,
        col_idx: usize,
    ) -> Result<(), StorageError> {
        // Build index from existing rows.
        let rows = {
            let tables = self.tables.read().await;
            tables.get(table).cloned().unwrap_or_default()
        };
        let mut map: BTreeMap<Value, Vec<Row>> = BTreeMap::new();
        for row in &rows {
            let val = row.get(col_idx).cloned().unwrap_or(Value::Null);
            map.entry(val).or_default().push(row.clone());
        }
        {
            let mut indexes = self.indexes.write();
            indexes.insert(index_name.to_string(), MemIdx { col_idx, map });
        }
        {
            let mut tnames = self.table_idx_names.write();
            let names = tnames.entry(table.to_string()).or_default();
            // Idempotent: re-creating an existing index (e.g. a derived-state
            // rebuild) must not double-register the name, or per-name index
            // maintenance would insert every row twice.
            if !names.iter().any(|n| n == index_name) {
                names.push(index_name.to_string());
            }
        }
        Ok(())
    }

    async fn drop_index(&self, index_name: &str) -> Result<(), StorageError> {
        self.indexes.write().remove(index_name);
        let mut tnames = self.table_idx_names.write();
        for names in tnames.values_mut() {
            names.retain(|n| n != index_name);
        }
        Ok(())
    }

    /// Index-accelerated scan_where_eq_positions: if a B-tree index exists on
    /// the filter column, use it for O(log n) lookup instead of full table scan.
    /// Falls back to the default linear scan when no index covers the column.
    async fn scan_where_eq_positions(
        &self,
        table: &str,
        col_idx: usize,
        value: &Value,
    ) -> Result<Vec<(usize, Row)>, StorageError> {
        // Check if any index covers this column for this table.
        let index_name = {
            let tnames = self.table_idx_names.read();
            let indexes = self.indexes.read();
            tnames.get(table).and_then(|names| {
                names
                    .iter()
                    .find(|name| indexes.get(*name).is_some_and(|idx| idx.col_idx == col_idx))
                    .cloned()
            })
        };

        if let Some(idx_name) = index_name {
            // Use the B-tree index for O(log n) lookup.
            let matching_rows = {
                let indexes = self.indexes.read();
                indexes
                    .get(&idx_name)
                    .and_then(|idx| idx.map.get(value).cloned())
                    .unwrap_or_default()
            };
            // We need scan-order positions for UPDATE/DELETE compatibility.
            // Match the indexed rows against the table to find their positions.
            if matching_rows.is_empty() {
                return Ok(Vec::new());
            }
            let tables = self.tables.read().await;
            let rows = tables
                .get(table)
                .ok_or_else(|| StorageError::TableNotFound(table.to_string()))?;
            let mut result = Vec::with_capacity(matching_rows.len());
            for (pos, row) in rows.iter().enumerate() {
                if row.get(col_idx).is_some_and(|v| v == value) {
                    result.push((pos, row.clone()));
                    if result.len() == matching_rows.len() {
                        break; // Found all matches, stop early
                    }
                }
            }
            Ok(result)
        } else {
            // No index — fall back to linear scan (default trait behavior).
            let rows = self.scan(table).await?;
            Ok(rows
                .into_iter()
                .enumerate()
                .filter(|(_, row)| row.get(col_idx).is_some_and(|v| v == value))
                .collect())
        }
    }

    async fn index_lookup(
        &self,
        _table: &str,
        index_name: &str,
        value: &Value,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        self.index_lookup_sync(_table, index_name, value)
    }

    async fn index_lookup_range(
        &self,
        _table: &str,
        index_name: &str,
        low: Bound<&Value>,
        high: Bound<&Value>,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        self.index_lookup_range_sync(_table, index_name, low, high)
    }

    fn index_lookup_sync(
        &self,
        _table: &str,
        index_name: &str,
        value: &Value,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        let indexes = self.indexes.read();
        match indexes.get(index_name) {
            Some(idx) => Ok(Some(idx.map.get(value).cloned().unwrap_or_default())),
            None => Ok(None),
        }
    }

    fn index_lookup_range_sync(
        &self,
        _table: &str,
        index_name: &str,
        low: Bound<&Value>,
        high: Bound<&Value>,
    ) -> Result<Option<Vec<Row>>, StorageError> {
        if range_cannot_match(low, high) {
            return Ok(Some(Vec::new()));
        }
        let indexes = self.indexes.read();
        match indexes.get(index_name) {
            Some(idx) => {
                // BTreeMap::range gives O(log n) seek + O(k) scan — no sort needed since
                // BTreeMap iterates in key order (= index column order).
                let rows: Vec<Row> = idx
                    .map
                    .range((low, high))
                    .flat_map(|(_, r)| r.iter().cloned())
                    .collect();
                Ok(Some(rows))
            }
            None => Ok(None),
        }
    }

    // ── Aggregate fast paths ─────────────────────────────────────────────────
    //
    // These are sync methods. MemoryEngine's `tables` field uses a
    // tokio::sync::RwLock (async), so we use `try_read()` to attempt a
    // non-blocking lock acquisition. If a writer holds the lock (rare —
    // only during concurrent inserts/deletes), we return `None` to fall
    // back to the normal scan path. This is safe and correct: returning
    // `None` just means "engine can't answer quickly right now".

    fn fast_count_all(&self, table: &str) -> Option<usize> {
        if fast_path_blocked_by_replacing(table) {
            return None;
        }
        let guard = self.tables.try_read().ok()?;
        guard.get(table).map(|rows| rows.len())
    }

    fn fast_sum_f64(&self, table: &str, col_idx: usize) -> Option<(f64, usize)> {
        if fast_path_blocked_by_replacing(table) {
            return None;
        }
        let guard = self.tables.try_read().ok()?;
        let rows = guard.get(table)?;
        let mut sum = 0.0f64;
        let mut count = 0usize;
        for row in rows {
            if let Some(val) = row.get(col_idx) {
                match val {
                    Value::Int32(n) => {
                        sum += *n as f64;
                        count += 1;
                    }
                    Value::Int64(n) => {
                        sum += *n as f64;
                        count += 1;
                    }
                    Value::Float64(f) => {
                        sum += f;
                        count += 1;
                    }
                    Value::Null => {}
                    _ => return None, // non-numeric column — bail
                }
            }
        }
        Some((sum, count))
    }

    fn fast_count_filtered(
        &self,
        table: &str,
        filter_col: usize,
        filter_val: &Value,
    ) -> Option<usize> {
        if fast_path_blocked_by_replacing(table) {
            return None;
        }
        let guard = self.tables.try_read().ok()?;
        let rows = guard.get(table)?;
        let count = rows
            .iter()
            .filter(|row| row.get(filter_col) == Some(filter_val))
            .count();
        Some(count)
    }

    fn fast_sum_f64_filtered(
        &self,
        table: &str,
        val_col: usize,
        filter_col: usize,
        filter_val: &Value,
    ) -> Option<(f64, usize)> {
        if fast_path_blocked_by_replacing(table) {
            return None;
        }
        let guard = self.tables.try_read().ok()?;
        let rows = guard.get(table)?;
        let mut sum = 0.0f64;
        let mut count = 0usize;
        for row in rows {
            if row.get(filter_col) == Some(filter_val)
                && let Some(val) = row.get(val_col)
            {
                match val {
                    Value::Int32(n) => {
                        sum += *n as f64;
                        count += 1;
                    }
                    Value::Int64(n) => {
                        sum += *n as f64;
                        count += 1;
                    }
                    Value::Float64(f) => {
                        sum += f;
                        count += 1;
                    }
                    Value::Null => {}
                    _ => return None,
                }
            }
        }
        Some((sum, count))
    }

    fn fast_min_f64(&self, table: &str, col_idx: usize) -> Option<f64> {
        if fast_path_blocked_by_replacing(table) {
            return None;
        }
        let guard = self.tables.try_read().ok()?;
        let rows = guard.get(table)?;
        let mut min_val: Option<f64> = None;
        for row in rows {
            if let Some(val) = row.get(col_idx) {
                let f = match val {
                    Value::Int32(n) => *n as f64,
                    Value::Int64(n) => *n as f64,
                    Value::Float64(f) => *f,
                    Value::Null => continue,
                    _ => return None,
                };
                min_val = Some(match min_val {
                    Some(cur) => cur.min(f),
                    None => f,
                });
            }
        }
        min_val
    }

    fn fast_max_f64(&self, table: &str, col_idx: usize) -> Option<f64> {
        if fast_path_blocked_by_replacing(table) {
            return None;
        }
        let guard = self.tables.try_read().ok()?;
        let rows = guard.get(table)?;
        let mut max_val: Option<f64> = None;
        for row in rows {
            if let Some(val) = row.get(col_idx) {
                let f = match val {
                    Value::Int32(n) => *n as f64,
                    Value::Int64(n) => *n as f64,
                    Value::Float64(f) => *f,
                    Value::Null => continue,
                    _ => return None,
                };
                max_val = Some(match max_val {
                    Some(cur) => cur.max(f),
                    None => f,
                });
            }
        }
        max_val
    }

    fn fast_group_by(
        &self,
        table: &str,
        key_col: usize,
        val_col: Option<usize>,
    ) -> Option<Vec<(Value, i64, Option<f64>)>> {
        if fast_path_blocked_by_replacing(table) {
            return None;
        }
        let guard = self.tables.try_read().ok()?;
        let rows = guard.get(table)?;
        // Accumulate per-group: (count, sum, non_null_count)
        let mut groups: HashMap<Value, (i64, f64, usize)> = HashMap::new();
        for row in rows {
            let key = row.get(key_col).cloned().unwrap_or(Value::Null);
            let entry = groups.entry(key).or_insert((0, 0.0, 0));
            entry.0 += 1;
            if let Some(vc) = val_col
                && let Some(val) = row.get(vc)
            {
                match val {
                    Value::Int32(n) => {
                        entry.1 += *n as f64;
                        entry.2 += 1;
                    }
                    Value::Int64(n) => {
                        entry.1 += *n as f64;
                        entry.2 += 1;
                    }
                    Value::Float64(f) => {
                        entry.1 += f;
                        entry.2 += 1;
                    }
                    Value::Null => {}
                    _ => return None,
                }
            }
        }
        Some(
            groups
                .into_iter()
                .map(|(key, (count, sum, nn))| {
                    let avg = if nn > 0 { Some(sum / nn as f64) } else { None };
                    (key, count, avg)
                })
                .collect(),
        )
    }

    fn fast_scan_where_eq(
        &self,
        table: &str,
        filter_col: usize,
        filter_val: &Value,
    ) -> Option<(Vec<Row>, usize)> {
        if fast_path_blocked_by_replacing(table) {
            return None;
        }
        let guard = self.tables.try_read().ok()?;
        let rows = guard.get(table)?;
        // Every row in the table is examined by the scan; the returned vec holds
        // only those that matched. Report `rows.len()` as the examined count.
        let examined = rows.len();
        let matched = rows
            .iter()
            .filter(|row| row.get(filter_col) == Some(filter_val))
            .cloned()
            .collect();
        Some((matched, examined))
    }

    fn fast_scan_where_range(
        &self,
        table: &str,
        filter_col: usize,
        low: &Value,
        high: &Value,
    ) -> Option<Vec<Row>> {
        if fast_path_blocked_by_replacing(table) {
            return None;
        }
        let guard = self.tables.try_read().ok()?;
        let rows = guard.get(table)?;
        Some(
            rows.iter()
                .filter(|row| row.get(filter_col).is_some_and(|v| v >= low && v <= high))
                .cloned()
                .collect(),
        )
    }

    fn index_only_scan(
        &self,
        _table: &str,
        index_name: &str,
        eq_value: Option<&Value>,
        range: Option<(&Value, &Value)>,
    ) -> Option<Vec<Row>> {
        let indexes = self.indexes.read();
        let idx = indexes.get(index_name)?;
        if let Some(val) = eq_value {
            // Point lookup: return one row per matching entry with just the key
            let entries = idx.map.get(val)?;
            Some(entries.iter().map(|_| vec![val.clone()]).collect())
        } else if let Some((low, high)) = range {
            if range_cannot_match(Bound::Included(low), Bound::Included(high)) {
                return Some(Vec::new());
            }
            // Range scan: iterate BTreeMap range, return key values only
            let mut rows = Vec::new();
            for (key, entries) in idx.map.range(low..=high) {
                for _ in entries {
                    rows.push(vec![key.clone()]);
                }
            }
            Some(rows)
        } else {
            // Full index scan: return all key values
            let mut rows = Vec::new();
            for (key, entries) in &idx.map {
                for _ in entries {
                    rows.push(vec![key.clone()]);
                }
            }
            Some(rows)
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("table '{0}' not found in storage")]
    TableNotFound(String),
    #[error("I/O error: {0}")]
    Io(String),
    #[error("write-write conflict: {0}")]
    WriteConflict(String),
    #[error("no active transaction")]
    NoActiveTransaction,
    #[error("ERROR: {0}")]
    SerializationFailure(String),
    #[error("duplicate key value violates unique constraint: {0}")]
    UniqueViolation(String),
    #[error("transaction ID space exhausted; restart from a fresh logical backup")]
    TransactionIdExhausted,
    /// A stored tuple could not be decoded against its table's column types.
    ///
    /// Scans used to log this and CONTINUE, which turned any storage-format
    /// defect into missing rows with no error reaching the client: a table
    /// whose tuples all failed to decode answered `SELECT id` from the index
    /// with every row and `SELECT *` from the heap with none. Two clients
    /// disagreeing about how many rows a table holds, silently, is a worse
    /// outcome than a failed query, so a scan that cannot read a row now
    /// fails instead of quietly shortening its answer.
    #[error("corrupt tuple: {0}")]
    Corruption(String),
}

pub use mvcc::MvccStorageAdapter;
