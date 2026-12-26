// Provenance (card A-0): nucleus/v3/spikes/e0-btree/src/store.rs at 7ccd1cff8ef926f95a240b15d4b9c6a346251efe lines 1-166.
// Edits: the module doc drops its FileStore sentence; the three imports only FileStore used are deleted; FileStore itself (source lines 167-251) is not copied, so I/O reaches disk only through nucleus-env (card A-1a).
// Card A-4a-D: the page-store trait and its in-memory store (source lines 73-166), their imports and the module doc's lines about them are deleted with the seed's `pool` and `tree`; what remains is the page id and the error type, and page I/O is `buf`'s, over nucleus-env.
//! The page id and the crate's error type, from the E0 spike (card X-0 Work
//! 2; PLAN-v3 §3.3 pages and buffer manager).
//!
//! Invariants owned here:
//! - [`StoreError::Corrupt`] is the only answer bad on-disk bytes may
//!   produce (PLAN-v3 §6.1: corruption never panics and never is UB).

use std::io;

/// A page's LPID (S-STORE §1): the tree names its children by LPID, never
/// by slot (N1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PageId(pub u64);

/// The crate's error type: one `thiserror` enum per crate (PLAN-v3 §6.1).
/// Its SQLSTATE mapping is `StoreError::sqlstate` in `poison` (card A-3c-B).
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// An I/O error from the underlying store or file.
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    /// A page failed its structural checks. Never a panic, never UB
    /// (PLAN-v3 §6.1); `XX001` territory in the future engine.
    #[error("corrupt page: {0}")]
    Corrupt(String),
    /// A value longer than `V_INLINE` (S-STORE §3.2). The tree never answers
    /// it: it stores such a value's data in an overflow chain (§6.7).
    #[error("value of {0} bytes exceeds V_INLINE (S-STORE §3.2)")]
    ValueTooLarge(usize),
    /// A key longer than `K_MAX` (S-STORE §3.2, I-KEY-SIZE): SQLSTATE 54000.
    #[error("key of {0} bytes exceeds K_MAX (S-STORE §3.2)")]
    KeyTooLarge(usize),
    /// A page id was never allocated in this store.
    #[error("page {0:?} was never allocated")]
    OutOfRange(PageId),
    /// No frame is free and none can be evicted (SQLSTATE 53200, N16):
    /// `buf::Pool`'s acquisition (card A-3b-0) finds every unpinned frame
    /// dirty and not writable now.
    #[error("buffer pool starved: no frame is free and none can be evicted")]
    PoolStarved,
    /// A pool or store was constructed with unusable parameters.
    #[error("invalid configuration: {0}")]
    Invalid(String),
    /// A caller's parameter that no file can have, refused by the creation of
    /// a file before it writes anything (S-STORE §2.3; card A-7c): 22023.
    #[error("invalid parameter: {0}")]
    Parameter(String),
    /// A mutex needed for correctness was poisoned by a panic elsewhere.
    #[error("poisoned lock: {0}")]
    Poisoned(String),
    /// A `nucleus-env` call failed (card A-3a: a page read through
    /// `buf::Pool`). Its SQLSTATE is the `EnvError`'s (S-STORE's error
    /// table): 58030, or 53100 for `NoSpace`.
    #[error("env: {0}")]
    Env(#[from] nucleus_env::EnvError),
    /// There is no page file to open (S-STORE §2.3 "What an open does without the
    /// name"; card A-7d-B2): SQLSTATE 58030. The text lists the unfinished files.
    #[error("no store: {0}")]
    NoStore(String),
    /// A later format version has written to the file (S-STORE §2.2; card
    /// A-7d-B2): SQLSTATE 55000, for every open. The remedy is that version's build.
    #[error(
        "the file was written by a later format version: format_version {format_version} in {place}"
    )]
    LaterFormat {
        /// Where the record is.
        place: crate::open::Place,
        /// Its `format_version`.
        format_version: u32,
    },
    /// The newest image is the last one that a file can hold (S-STORE §14 step 1;
    /// card A-7d-B2): SQLSTATE 54000, for a read-write open only.
    #[error(
        "image {0} is the last that this file can hold, so it cannot be opened for writing; \
         a read-only open still serves all of it"
    )]
    LastImage(u64),
    /// The file is sound, and opening it needs a part of recovery that this build
    /// does not have (card A-7d-E): SQLSTATE 0A000. The open has written nothing.
    #[error("this build cannot recover the store: {0}")]
    NotBuilt(String),
    /// An allocation the store makes once, at construction, failed (card
    /// A-3a: `buf::Pool`'s frames and page table): SQLSTATE 53200 (N16).
    #[error("out of memory: {0}")]
    OutOfMemory(String),
    /// The pool is below S-STORE §5.4's minimum with R-1-memory's values
    /// (card A-3b-0): SQLSTATE 53200. The open is refused and writes nothing.
    #[error(
        "buffer pool of {frames} frames is below its minimum of {minimum} frames (S-STORE §5.4)"
    )]
    BelowMinimum {
        /// The frame count asked for.
        frames: u32,
        /// `threads × 3 × (H_min + 2) + R_EPOCH + R_MAP` (R-1-memory §4.2).
        minimum: u64,
    },
    /// A descent would pin a tree page at depth `depth`, one past the open's
    /// height bound `bound` (S-STORE §5.4; R-1-memory §4.5): SQLSTATE 53200.
    /// A client read returns it to its caller and poisons nothing; raised
    /// inside a gated operation it poisons the store (S-STORE §9.2). The root
    /// is depth 1 (card A-4a-B).
    #[error("a descent to depth {depth} passes the height bound {bound} (S-STORE §5.4)")]
    HeightBound {
        /// The depth the descent was about to pin.
        depth: u32,
        /// The bound `H` it passes.
        bound: u32,
    },
    /// The operation must release what it holds and restart (S-STORE §5.2,
    /// §5.3): no frame could be obtained without blocking where the caller
    /// may not block. Never returned to a client (card A-3c).
    #[error("restart: {0:?}")]
    Restart(crate::buf::Restart),
    /// An engine invariant violation that the store's own bookkeeping
    /// found, or one a test-only fault seam raised as that bookkeeping
    /// would (S-STORE §9.2 "Engine invariant violations"): XX000, and it
    /// poisons the store wherever it is raised (card A-3c-B).
    #[error("internal error: {0}")]
    Internal(String),
    /// The store is poisoned (S-STORE §9.2 items 1–2): every call after
    /// the mark returns the mark's class. Never the error of the call that
    /// made the mark (card A-3c-B).
    #[error("the store is stopped by an earlier failure: SQLSTATE {}", .0.code())]
    Stopped(crate::poison::Sqlstate),
}
