//! Storage engine for Nucleus v3 (PLAN-v3 §3.3).
//!
//! One page file plus a `wal/` segment directory: pages addressed by logical
//! page id through a persisted page map, a buffer manager, B+trees, a logical
//! redo-only WAL, copy-on-write checkpoints and recovery. Normative design:
//! `docs/S-STORE.md` (card S-1). Implementation: Phase A cards.
//!
//! Invariants owned by this crate as a whole (the E0 spike's crate doc,
//! restated by card A-2):
//! - no `unsafe` (`unsafe_code = "forbid"`), and no panic on a path data can
//!   reach: every malformed byte sequence is `StoreError::Corrupt`, which is
//!   XX001 (S-STORE §3.1, §3.3; PLAN-v3 §6.1);
//! - no storage code calls `std::fs` or `std::time`: all I/O goes through
//!   `nucleus-env` (S-STORE §2; PLAN-v3 §3.2);
//! - B+tree keys are uninterpreted byte strings ordered by `memcmp`
//!   (S-STORE §6.1).
//!
//! # What is built
//!
//! - `crc`, `meta` and `open` (card A-2-0): CRC32C; page 0, the two meta
//!   copies, the replica region and the open rule (S-STORE §2), as codecs
//!   with no I/O.
//! - `page`'s header, `verify` and size limits, and `map` (card A-2): the
//!   page header (§3.1), I-INTEGRITY (§3.3), `K_MAX` and `V_INLINE` (§3.2),
//!   and the page-map pages and their positions (§4.1), as codecs with no
//!   I/O.
//! - `buf` (card A-3a): the buffer manager's frames, page table and pins
//!   (S-STORE §5.1, §5.4): a fixed pool, a page table that never grows,
//!   and loads through a page's current reference, checked by
//!   `page::verify` (§3.3). The B+tree (`btree`, cards A-4a-B and A-4a-C) runs on it.
//! - `buf`'s write-back (card A-3c): the epoch gate (S-STORE §5.6), the
//!   current page map with its growth (§4.1), §4.1's MapLeaf pins, slot and
//!   LPID allocation with the two-generation pending frees (§4.2–§4.5,
//!   §13 step 6), and dirty eviction to fresh slots (§5.2), in pools built
//!   with `Pool::with_writeback`.
//! - `poison` (card A-3c-B): the poison mark and `StoreError::sqlstate`
//!   (S-STORE §9.2 and its error table); `buf` marks before its first
//!   release, checks the mark at every acquisition and in its waits, and
//!   broadcasts through the sync layer's `notify_all_under`.
//! - `buf`'s image-record list and the epoch-copy reserve's frames (card
//!   A-3c-C): the reserve set apart from ordinary use and the list a flip
//!   opens (S-STORE §5.6, §13); the reserve's draw and claim, S3's first
//!   touch, §5.2's previous-epoch write and step 2's data phase (card
//!   A-3c-C-B); step 2's map phase and the image refs (card A-3c-C-C); card
//!   A-7a: `write_guard` (§5.6), the epoch copy-on-write every page mutation
//!   goes through.
//! - `buf`'s frame acquisition and pool sizing (card A-3b-0): clock
//!   eviction of clean victims with `try_latch`, the wait for an unpin,
//!   and the minimum pool size at open with R-1-memory's values
//!   (S-STORE §5.2, §5.4).
//! - `buf`'s frame latch (card A-3b): A-4c0's task-fair `latch::Latch`
//!   with a bypass bound of 1 and a fixed waiter queue, beside a content
//!   cell, and `buf` on the store's sync layer (S-STORE §5.3, §15).
//! - `entry` and `prune` (card A-4a): §7.2's entry keys and §7.3's values
//!   with the write-side check (I-ENC-ORDER, I-ENC-ROUNDTRIP), and §10.3's
//!   page-local prune marks, as byte functions; `page` gains the shortest
//!   separator (§6.4), identity-keeping splits and rebuilds, and A-2-F1's
//!   and A-2-F2's refusals.
//! - `btree` (cards A-4a-B, A-4a-C): the B+tree on `buf` (S-STORE §6): the
//!   handle `BTree` over a write-back pool, named by a root LPID that is
//!   fixed at creation (§6.3); `create`, which takes its root's LPID through
//!   §5.6's allocation arm and its restarts and makes an empty leaf there;
//!   the reader's descent of `get` and `seek_ge`, shared latches top-down,
//!   a cold child pinned holding nothing after every latch is released
//!   (§6.2, §5.3, §5.4), with the height bound's depth check; and `check`
//!   and `pages`. Card A-4a-C adds the writer: `insert`, whose descent
//!   latches exclusively and releases each ancestor once its child is safe
//!   (§6.2), whose leaf step decides from the prune's marks on owned copies
//!   whether it inserts, prunes or splits (§6.4, §10.3), whose split plan
//!   takes the shortest separator and prefers a group boundary in the middle
//!   third (§6.4), keeps the root's LPID (§6.3), reserves exactly its pages
//!   and LPIDs before its first mutation, pins the MapLeaf of each clean page
//!   it dirties before that mutation and keeps those pins across a restart
//!   (§5.6, card S-MU), restarts for a cold page, a cold MapLeaf, a frame or
//!   its allocation only before that mutation, and refuses a descent or a
//!   root split past the height bound (§5.4); and the §15.1 forms that judge
//!   these rules. Card A-4b adds `delete`, which removes one entry and, when
//!   its leaf falls under `U/4`, packs it with a neighbour while it holds the
//!   parent (§6.5); the pack step; the free of a merged page, through
//!   `write_guard`, in the operation that unlinks it (§4.2, §5.6
//!   I-LINK-ATOMIC); and the root collapse (§6.3).
//! - `wal` (cards A-6a, A-6b, A-6c): the record codec, segments, the walk,
//!   and the group-commit writer: one leaf critical section that places and
//!   seals a record, writes and syncs outside it, `written_end` and
//!   `durable_end` over the contiguous prefix, and the `synchronous_commit`
//!   acks (§12).
//! - `page`'s slotted body and `store` (card A-0, re-based on §3.1 by card
//!   A-2): the E0 spike's page format with its page id and error type,
//!   copied with provenance from `spikes/e0-btree`. They meet E0's
//!   invariants (P-PARSE, P-LAYOUT, P-ORDER, P-SPLIT, each stated in its
//!   module), not yet S-STORE's. The seed's `pool` and `tree` were retired
//!   by card A-4a-D, which re-exports `btree`'s handle here.
//!
//! # Seed status (card A-0; completed by card A-2)
//!
//! The known departures from S-STORE, each with the card that removes it:
//!
//! - ids: write-back pools hold the current page map (§4.1), LPID allocation
//!   (§4.2), the free set in memory (§4.3) and slot reuse (§4.4, §4.5) (card
//!   A-3c); step 2 writes image `k`'s map and free set (`Pool::step2_map`,
//!   `Pool::step2_free`, card A-7b), which no meta names yet: A-7c;
//! - the file header is encoded and selected (`meta`, `open`), written
//!   by the checkpoint (`ckpt`, card A-7c) and read by the open's first step
//!   (`recover::header`, card A-7d-B2); the read-write open (`recover::open`,
//!   card A-7d-E) has no fall-back (A-7d-F) and replays no `Chunk` and no
//!   `DropTree` (A-7d-G); no read-only open: A-7d-H;
//! - `buf` (card A-3c): in a pool built with `Pool::new`, dirty victims are
//!   not evicted, so a pool whose unpinned frames are all dirty answers
//!   `PoolStarved` (§5.2), for good: such a pool writes none (a write-back
//!   pool writes a dirty victim from before the last flip, card A-3c-C-B);
//!   no current page map behind its `CurrentRef` in a pool built with
//!   `Pool::new` (card A-3c builds one for `Pool::with_writeback`);
//! - latch scope (§5.3 "No latch escapes a call"; §5.6's restart rule):
//!   `buf` leaves both to its callers (its blocking `pin` may read a page,
//!   so a caller under latches uses it only where §5.3 allows a read); the
//!   tests' tracker checks the callers (`tests/latch_scope.rs`);
//! - fail-stop (§9.2), beyond `buf` (cards A-3c-B, A-4c): the WAL writer's
//!   errors: A-7c; C-T0 v8's waits: B-1b, B-1c;
//! - `btree`: the sweep's traversal (§10.4) is built, its GC rule and its
//!   job (§10.2) are not: B-3; no
//!   parked cursor or scan, only `seek_ge` (§6.6, §8): A-4e; no prefix
//!   truncation: A-4d; the prune's `w` is its caller's argument (§10.1): B-1c;
//! - the tree directory (§6.8): a drop's walk stops at a leaf that names an
//!   overflow chain: A-7b-D; the read-write open builds the root table, but
//!   refuses a `DropTree` above `T` and an image that holds a tree whose drop
//!   had begun, so it goes on with no walk: A-7d-G;
//! - WAL: the record codec (§12.2, §12.3) is card A-6a's; segments, the
//!   serial appender and the walk (§12.1, §12.5), card A-6b's;
//!   the group-commit writer (§12.4), card A-6c's; chunked transactions
//!   (§12.6, §12.7): A-6d.
//!
//! Every later A-card that removes a departure deletes or narrows its line.
#![deny(clippy::indexing_slicing)]

// Provenance (card A-0): the module list and the re-exports were
// nucleus/v3/spikes/e0-btree/src/lib.rs at 7ccd1cff8ef926f95a240b15d4b9c6a346251efe
// lines 27-34, without the spike's file-backed store, which is not copied.
// Card A-4a-D removed the seed's `pool` and `tree` and their re-exports:
// `BTree` and `TreeStats` are `btree`'s now, with `Inserted`.

pub mod btree;
pub mod buf;
pub mod ckpt;
mod codec;
pub mod crc;
pub mod entry;
pub mod freeset;
pub mod key;
pub mod map;
pub mod meta;
pub mod open;
pub mod overflow;
pub mod page;
pub mod poison;
pub mod prune;
pub mod recover;
pub mod store;
pub mod wal;

pub use btree::{BTree, Inserted, TreeStats};
pub use store::{PageId, StoreError};

// Card A-4c0: the sync facade and the task-fair latch of S-STORE 5.3.
pub mod latch;
pub mod sync;
