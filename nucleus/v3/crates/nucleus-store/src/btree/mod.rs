//! The B+tree on `buf` (S-STORE §6; card A-4a-B, row A-4a's second card):
//! the handle over a write-back pool, the operation context of a gated
//! operation and its restarts, the reader's descent, §5.6's allocation arm
//! with the `create` that uses it, and `check`. At this card the tree has no
//! insert: card A-4a-C adds the writer, and card A-4a-D retires the seed's
//! `tree` and `pool` and re-exports this module's handle at the crate root.
//!
//! The tree adds no synchronisation of its own (Limit 1): every latch, pin,
//! gate hold and wait it reaches is one of `buf`'s, each with the poison mark
//! in its predicate and reached by the broadcast (card A-3c-B), so the tree
//! runs under the interleaving harness wherever the pool does (S-STORE §15).
//!
//! # Invariants owned here
//!
//! Each names the tests that pin it and the mutants they kill. Tests are in
//! `tests/btree_read.rs`, `tests/btree_check.rs` and `tests/btree_create.rs`.
//!
//! - **I-TREE's read side** (§6.1: "Every key below child `i` lies in
//!   `[sep(i−1), sep(i))`"; "Leaves hold entries with strictly ascending
//!   keys"), through [`BTree::check`] (`check.rs`), which ports the seed's
//!   `check` as cards X-0-F3 and X-0-F3-F1 tightened it and adds that every
//!   page is read through the pool, is a Leaf or an Inner page named by its
//!   own LPID, and holds entries that decode. Tests
//!   `check_accepts_a_valid_three_level_tree`,
//!   `check_rejects_key_below_leftmost_subtree_bound`,
//!   `check_rejects_separator_outside_inherited_bounds`,
//!   `check_rejects_separator_below_inherited_bound`,
//!   `check_rejects_key_below_previous_separator_in_inner_page`,
//!   `check_rejects_undecodable_entry`, `check_rejects_reserved_tag`,
//!   `check_rejects_wrong_kind_or_id`; and, from card A-4a-B's rework, one
//!   test for each rule that had none that sees it reject:
//!   `check_rejects_leaf_keys_out_of_order`, `check_rejects_equal_leaf_keys`,
//!   `check_rejects_separators_out_of_order`, `check_rejects_page_reached_twice`,
//!   `check_rejects_leaves_at_two_depths`, `check_rejects_empty_inner_page`,
//!   `check_rejects_overlapping_cells`, `check_rejects_key_at_or_above_leaf_bound`,
//!   `check_rejects_key_above_rightmost_inherited_bound`; mutants
//!   CHILD0-LO-NONE, SEP-HI-UNCHECKED, G-SEP-LO-SKIPPED, G-LO-PRECEDENCE,
//!   CHECK-NO-DECODE, CHECK-NO-HEADER.
//! - **Reader coupling and the cold-page restart** (§6.2: "Readers use shared
//!   latches, top-down. They hold the parent while they latch the child"; §5.3:
//!   "A reader's hold includes no page read"; §5.4 "The load": "A page being
//!   loaded is not resident"). A reader holds no gate, latches each parent
//!   shared until its child is latched, and on a child that is not resident
//!   releases every latch and pin before it pins the child holding nothing
//!   (`read.rs`), and keeps the cold page's pin until the next descent has
//!   pinned that page again. Test `get_seek_on_built_trees` (the oracle is a
//!   `BTreeMap`); `reader_restarts_on_cold_child` and
//!   `reader_waits_for_load_unlatched`, which are card evidence for S-STORE
//!   §15.1's `t_root_latch_fair` cold variant, judged there at A-4a-E;
//!   `reader_keeps_its_cold_pin` (card A-4a-B's rework); mutants
//!   READER-IO-UNDER-LATCH, READER-WAIT-UNDER-LATCH, SEEK-BOUND-EXCLUSIVE.
//! - **The height bound's descent half** (§5.4: "A descent that would pin a
//!   page at depth `H + 1` stops with 53200 before that pin, which a client
//!   read returns to its caller"; R-1-memory §4.5). `H` is
//!   [`Pool::height_bound`], read at each descent from the root: a tree of
//!   exactly `H` levels reads and checks, and the page at depth `H + 1` is
//!   never pinned. Tests `reader_height_bound` (HEIGHT-DESCENT-UNCHECKED's
//!   reader half; `t_height_bound` in full is A-4a-C's),
//!   `height_bound_admits_a_tree_of_h_levels` (card A-4a-B's rework: the
//!   boundary), `height_bound_seams`, `test_h_min_knob`; mutants
//!   HEIGHT-DESCENT-UNCHECKED, H-LOWER-IGNORED, H-MIN-IGNORED.
//! - **§5.6's allocation arm, A1–A5** (`alloc.rs`): the allocation is the
//!   operation's first mutation, taken under the gate in one hold of the
//!   free-set lock; a restart happens only before it, keeps the reserved
//!   frames and the MapLeaf pins it still needs, drops an emptied MapLeaf's
//!   pin before it pins another, and makes the MapLeaf resident in a gated
//!   operation of its own, the frame first and the MapInner's latch released
//!   before any load or wait, and a restart for a frame reserves holding
//!   nothing and keeps the frame across the retry. Tests
//!   `create_makes_empty_leaf_root`, `create_grows_map`,
//!   `restart_finds_mapleaf_made`, `restart_drops_emptied_mapleaf` (card
//!   evidence for RESTART-KEEPS-EMPTY-MAPLEAF, S-STORE §15.1's pool-floor
//!   variant at A-4a-E), `create_restart_bound` (card evidence for
//!   ALLOC-RETRY-LOWEST, judged at A-4a-C), `create_waits_for_load_unlatched`
//!   (card evidence for CREATE-WAIT-UNDER-MAPLEAF, S-STORE §15.1's case (l)
//!   at A-4a-E); and, from card A-4a-B's rework,
//!   `create_keeps_the_mapleaf_pins_from_taken` (A2's pins),
//!   `restart_drops_emptied_pin_before_pinning_another` (the order, and the
//!   reserved frame kept), `create_restarts_for_no_frame`; mutants
//!   RESTART-KEEPS-EMPTY-MAPLEAF, ALLOC-RETRY-LOWEST, CREATE-WAIT-UNDER-
//!   MAPLEAF, MAPLEAF-CREATE-AGAIN, A4-NO-GROWTH.
//! - **I-ROOT-STABLE's creation half** (§6.3: "A tree's root LPID is fixed
//!   when the tree is created and never changes"; §6.8 "allocates a root
//!   leaf"). [`BTree::create`] returns a handle whose root is the one LPID it
//!   allocated, and records it nowhere: card A-7b's CreateTree wraps this with
//!   the directory entry, so until then the caller keeps the root LPID and the
//!   call is S-STORE §15's stand-in S5, a second tree made by a test-only call.
//!   Tests `create_makes_empty_leaf_root` (the root is LPID 1 and `pages()` is
//!   `[1]`), `create_grows_map` (each root is the LPID `create` returned).
//! - **Fail-stop** (§9.2; the table below). Tests `read_faults_never_poison`,
//!   `create_exists_is_damage`, `create_restart_meets_poison`; and, from card
//!   A-4a-B's rework, `read_broadcasts_after_releasing` (a read's XX000 is
//!   followed by the broadcast, after the release),
//!   `read_rejects_cell_naming_lpid_zero` and `read_rejects_unmapped_child`
//!   (a read's XX001 marks nothing); mutants READ-POISONS,
//!   CREATE-EXISTS-ACCEPTED, POISON-AFTER-RELEASE, RESTART-ON-STOPPED.
//!
//! # Fail-stop (§9.2), kept by every function
//!
//! | Call | Error | Poisons |
//! |---|---|---|
//! | any call on a poisoned store | `Stopped(class)`, from the entry check ([`Poison::check`]) before anything | no: it is marked already |
//! | [`BTree::create`], from the gate's first acquisition to its end, restarts included | every error, a lower layer's included | yes: [`Pool::fail_stop`] with the whole context, which marks with [`Context::Operation`] before the context is dropped and broadcasts after (an error of a class outside §9.2's five becomes XX000) |
//! | [`BTree::get`], [`BTree::seek_ge`], [`BTree::check`], [`BTree::pages`] | `Corrupt` (XX001), `Env` (58030), [`StoreError::HeightBound`] (53200) | no ("Client reads never poison"; §5.4: "which a client read returns to its caller") |
//! | the same | an XX000 a lower layer raised, which marked already | the read drops what it holds, then calls [`Pool::broadcast`] (§9.2 item 4: the poisoner releases, **then** broadcasts) |
//!
//! Every acquisition the tree makes is a `buf` call, and each checks the mark
//! before it acts and again once it holds what it took (card A-3c-B's
//! BUF-CHECK); the tree adds no acquisition and no wait of its own, so every
//! wait it reaches has the mark in its predicate and is reached by the
//! broadcast (BUF-WAIT-MARK, BUF-BROADCAST). Every error the tree itself makes
//! inside `create` (`Corrupt` for a creation that finds its LPID live,
//! `Internal` for a restart after a mutation) is raised through `fail_stop`
//! while the context is still held. A read raises nothing of its own above
//! XX001 and 53200: an LPID a page references that a pin finds unmapped is
//! `Corrupt` ("a pin that finds a referenced LPID unmapped has found damage
//! (XX001, §9.2)"), and so is an inner cell that names LPID 0.
//!
//! [`Poison::check`]: crate::poison::Poison::check
//! [`Context::Operation`]: crate::poison::Context::Operation

mod alloc;
mod check;
mod op;
mod read;

use core::fmt;

#[cfg(not(feature = "test-hooks"))]
use core::marker::PhantomData;

use nucleus_env::File;

#[cfg(feature = "test-hooks")]
use std::sync::Arc;

#[cfg(feature = "test-hooks")]
use crate::buf::PageKey;
use crate::buf::Pool;
use crate::store::StoreError;
use crate::sync::{Primitives, StdPrimitives};

/// A tree's shape, as [`BTree::check`] reports it: the seed's `TreeStats`
/// (card A-0), ported.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TreeStats {
    /// The tree's height in pages: a leaf root alone is 1.
    pub height: usize,
    /// How many pages are reachable from the root.
    pub pages: usize,
    /// The bytes the pages' slots and cells occupy, over the usable bytes of
    /// every page (`pages × (page_size − 44)`).
    pub fill_factor: f64,
}

/// An entry as [`BTree::seek_ge`] answers it: its entry key and its entry
/// value, copied out of the leaf (S-STORE §6.1; §7).
pub type EntryPair = (Vec<u8>, Vec<u8>);

/// A B+tree (S-STORE §6) over a write-back [`Pool`]: every page is read
/// through the pool (§3.3 checked on every load), and the tree is named by its
/// root LPID, which is fixed at creation (§6.3).
///
/// `H` is the pool's page file and `P` the pool's sync-layer backend, so the
/// tree runs under the interleaving harness wherever the pool does (S-STORE
/// §15). The handle holds no latch, no pin and no gate between calls (§5.3
/// "Latch scope").
pub struct BTree<'p, H: File, P: Primitives = StdPrimitives> {
    /// The pool every page is read through.
    pool: &'p Pool<H, P>,
    /// The root's LPID.
    root: u64,
    /// The test hook of the handle (Work 1), in a `test-hooks` build.
    #[cfg(feature = "test-hooks")]
    hook: Option<TreeHook>,
}

/// An event of a gated operation or of a read, fired at a test hook (card
/// A-4a-B, Work 1; S-STORE §15's hook-placed interleavings; `test-hooks`
/// only). Each variant's doc says when it fires and what the firing thread
/// holds then.
#[cfg(feature = "test-hooks")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TreeEvent {
    /// After the gate's shared acquire, before anything else of the attempt.
    /// The thread holds the gate, the pins a restart kept and the reserved
    /// frames.
    GateAcquired,
    /// Before `alloc_lpids`, which is asked for `lpids` LPIDs. The thread
    /// holds the gate, the reserved frames and the held MapLeaf pins.
    BeforeAlloc {
        /// How many LPIDs the attempt asks for.
        lpids: u32,
    },
    /// Once per operation, right after `alloc_lpids` answered `Taken`: the
    /// allocation is its first mutation (§5.6 "Restart": "an LPID allocation
    /// counts as one"). The thread holds the gate, the reservation and the new
    /// MapLeaf pins.
    FirstMutation,
    /// After [`TreeEvent::FirstMutation`], the free-set lock released: the
    /// LPIDs taken. The thread holds as for `FirstMutation`.
    Allocated {
        /// The LPIDs taken, in the order taken.
        lpids: Vec<u64>,
    },
    /// Just before the gate is released, at a restart or at the end. The
    /// thread holds the gate and no latch.
    GateReleased {
        /// Whether the operation has mutated.
        mutated: bool,
    },
    /// After a restart released the gate. The thread holds the kept pins and
    /// the reserved frames only. In a correct build `mutated` is false at
    /// every `Restart`.
    Restart {
        /// Why the operation restarted.
        cause: RestartCause,
        /// Whether the operation had mutated: false in a correct build.
        mutated: bool,
    },
    /// After the restart pinned what its cause needs, before the operation
    /// takes the gate again. The thread holds the kept pins, the reserved
    /// frames and the new pin; no latch, no gate.
    RestartPinned,
    /// A read, after releasing every latch and pin, before pinning the page
    /// `cold`, which it found not resident (§5.3, §5.4 "The load"). The
    /// thread holds nothing.
    ReaderRestart {
        /// The page the read is about to pin.
        cold: PageKey,
    },
}

/// Why a gated operation restarted (card A-4a-B, Work 1; `test-hooks` only).
/// At this card these three; card A-4a-C adds the writer's.
#[cfg(feature = "test-hooks")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartCause {
    /// No frame could be taken without blocking where the caller may not
    /// block (§5.2, §5.3): the restart reserves one holding nothing.
    NoFrame,
    /// The MapLeaf at this index is not resident, or not made: the restart
    /// makes it resident (§5.6 "Restart").
    NeedMapLeaf(u64),
    /// The held MapLeaf at this index, the first of those the allocator found
    /// left with no free LPID, is not pinned through the retry: the restart
    /// drops its pin before it pins another (§5.6 "Restart").
    EmptiedMapLeaf(u64),
}

/// A test hook of the tree: called with every [`TreeEvent`] the handle's
/// operations fire (card A-4a-B, Work 1; `test-hooks` only).
#[cfg(feature = "test-hooks")]
pub type TreeHook = Arc<dyn Fn(&TreeEvent) + Send + Sync>;

/// Where an operation's events go (card A-4a-B, Work 1): in a `test-hooks`
/// build the handle's hook, if it has one; without the feature an empty
/// marker, since [`TreeEvent`] does not exist and every firing is nothing.
#[cfg(feature = "test-hooks")]
#[derive(Clone, Copy)]
pub(crate) struct Events<'a>(pub(crate) Option<&'a TreeHook>);

/// Where an operation's events go, without the `test-hooks` feature: nothing.
#[cfg(not(feature = "test-hooks"))]
#[derive(Clone, Copy)]
pub(crate) struct Events<'a>(pub(crate) PhantomData<&'a ()>);

impl<'a> Events<'a> {
    /// No hook: a handle without one.
    #[cfg(feature = "test-hooks")]
    pub(crate) fn none() -> Self {
        Events(None)
    }

    /// No events, in a build without the `test-hooks` feature.
    #[cfg(not(feature = "test-hooks"))]
    pub(crate) fn none() -> Self {
        Events(PhantomData)
    }
}

/// Fire an event at `events` (card A-4a-B, Work 1). In a `test-hooks` build
/// the hook is called with the event, which is built here, when there is a
/// hook; without the feature the whole statement is nothing, the event's
/// construction included, since `TreeEvent` does not exist.
macro_rules! fire {
    ($events:expr, $($event:tt)*) => {{
        #[cfg(feature = "test-hooks")]
        if let Some(hook) = $events.0 {
            hook(&$crate::btree::TreeEvent::$($event)*);
        }
        #[cfg(not(feature = "test-hooks"))]
        let _ = $events;
    }};
}
pub(crate) use fire;

/// The cause an event reports for an allocation's restart (card A-4a-B, Work
/// 6's A3): the cause "names only what the event reports", the first MapLeaf
/// the allocator found emptied, if any, else the MapLeaf the retry will make
/// resident.
#[cfg(feature = "test-hooks")]
pub(crate) fn restart_cause(r: &crate::buf::AllocRestart) -> RestartCause {
    match r.emptied.first() {
        Some(first) => RestartCause::EmptiedMapLeaf(*first),
        None => RestartCause::NeedMapLeaf(r.leaf),
    }
}

impl<'p, H: File, P: Primitives> BTree<'p, H, P> {
    /// Make a tree and return its handle (S-STORE §6.8 "CreateTree", page
    /// half; §6.3): one gated operation takes an LPID through §5.6's
    /// allocation arm and makes an empty Leaf page there, born dirty at the
    /// gate's epoch. The root LPID is the one the operation allocated.
    ///
    /// The tree is recorded nowhere: card A-7b's CreateTree wraps this with the
    /// directory entry, so the caller keeps the root LPID
    /// ([`BTree::root`]). Until then this is S-STORE §15's stand-in S5, a
    /// second tree made by a test-only call.
    ///
    /// # Errors
    ///
    /// The first error of the operation, a lower layer's included, after
    /// [`Pool::fail_stop`] marked the store with it and released everything
    /// the operation held (§9.2); [`StoreError::Stopped`] once a failure was
    /// marked.
    pub fn create(pool: &'p Pool<H, P>) -> Result<Self, StoreError> {
        let root = alloc::create_root(pool, Events::none())?;
        Ok(Self::at(pool, root))
    }

    /// A handle on the tree whose root page is `root`: no I/O, no check that
    /// `root` names a Leaf page. A root that is not a tree page is `Corrupt`
    /// at the first read; LPID 0, which is null (§1), is the pool's own
    /// `Invalid`, as for any key that names no page.
    pub fn at(pool: &'p Pool<H, P>, root: u64) -> Self {
        #[cfg(not(feature = "test-hooks"))]
        return BTree { pool, root };
        #[cfg(feature = "test-hooks")]
        return BTree {
            pool,
            root,
            hook: None,
        };
    }

    /// [`BTree::create`] with a hook that fires during the creation and stays
    /// on the handle (card A-4a-B, Work 1; `test-hooks` only).
    ///
    /// # Errors
    ///
    /// As [`BTree::create`].
    #[cfg(feature = "test-hooks")]
    pub fn create_with_hook(pool: &'p Pool<H, P>, hook: TreeHook) -> Result<Self, StoreError> {
        let root = alloc::create_root(pool, Events(Some(&hook)))?;
        Ok(Self::at(pool, root).with_hook(hook))
    }

    /// Keep `hook` on the handle: every later operation fired by it reports to
    /// the hook (card A-4a-B, Work 1; `test-hooks` only).
    #[cfg(feature = "test-hooks")]
    pub fn with_hook(mut self, hook: TreeHook) -> Self {
        self.hook = Some(hook);
        self
    }

    /// The events of the handle's operations.
    #[cfg(feature = "test-hooks")]
    fn events(&self) -> Events<'_> {
        Events(self.hook.as_ref())
    }

    /// The events of the handle's operations: none, without the feature.
    #[cfg(not(feature = "test-hooks"))]
    fn events(&self) -> Events<'_> {
        Events::none()
    }

    /// The root's LPID, fixed at creation (§6.3).
    pub fn root(&self) -> u64 {
        self.root
    }

    /// The entry check of every call (the fail-stop table): on a marked store
    /// every call answers `Stopped`, before anything is touched (§9.2 item 2).
    fn entry(&self) -> Result<(), StoreError> {
        self.pool.poison().check()
    }

    /// The entry value of the exact entry key `key` (S-STORE §6.1: keys are
    /// memcmp-ordered byte strings), or `None` when the tree holds no entry
    /// with that key. A client read: it holds no gate, and its errors do not
    /// poison the store (§9.2 "Client reads never poison").
    ///
    /// # Errors
    ///
    /// [`StoreError::Corrupt`] (XX001) for a page that fails to decode or a
    /// referenced LPID a pin finds unmapped; [`StoreError::Env`] (58030) for a
    /// failed read; [`StoreError::HeightBound`] (53200) for a tree taller than
    /// the pool's height bound (§5.4); [`StoreError::Stopped`] once a failure
    /// was marked.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        let out = self
            .entry()
            .and_then(|()| read::get(self.pool, self.root, key, self.events()));
        match out {
            Ok(found) => Ok(found),
            Err(e) => Err(read::read_error(self.pool, e)),
        }
    }

    /// The first entry whose key is at or after `from`, any byte string, as
    /// `(key, value)`, or `None` when the tree holds none (S-STORE §6.6: "reach
    /// the next leaf by re-descent"). A client read, as [`BTree::get`].
    ///
    /// # Errors
    ///
    /// As [`BTree::get`].
    pub fn seek_ge(&self, from: &[u8]) -> Result<Option<EntryPair>, StoreError> {
        let out = self
            .entry()
            .and_then(|()| read::seek_ge(self.pool, self.root, from, self.events()));
        match out {
            Ok(found) => Ok(found),
            Err(e) => Err(read::read_error(self.pool, e)),
        }
    }

    /// Validate the whole tree and return its shape (card A-4a-B, Work 7; the
    /// seed's `check`, ported): I-TREE's bounds end to end, strictly ascending
    /// keys, every page reachable exactly once, all leaves at one depth, no
    /// empty inner page, every page a Leaf or an Inner page named by its own
    /// LPID, every entry decodable (§7.2, §7.3) and no depth past the pool's
    /// height bound (§5.4).
    ///
    /// Call it quiescently: it holds one page latch at a time and reads one
    /// page after another, so under concurrency it may see a torn multi-page
    /// view even when both interleavings are legal. It is a client read:
    /// device damage gives `Err`, never poison (§9.2).
    ///
    /// # Errors
    ///
    /// A description of the first violation found, or of the error a page's
    /// read gave.
    pub fn check(&self) -> Result<TreeStats, String> {
        let out = self
            .entry()
            .and_then(|()| check::walk(self.pool, self.root, true));
        match out {
            Ok((stats, _)) => Ok(stats),
            Err(e) => Err(read::read_error(self.pool, e).to_string()),
        }
    }

    /// The LPIDs of every page reachable from the root, ascending: the walk of
    /// [`BTree::check`] without its rules. A client read, as [`BTree::get`].
    ///
    /// # Errors
    ///
    /// As [`BTree::get`], and [`StoreError::Corrupt`] for a page that is not
    /// a tree page or is reachable more than once.
    pub fn pages(&self) -> Result<Vec<u64>, StoreError> {
        self.entry()
            .and_then(|()| check::walk(self.pool, self.root, false))
            .map(|(_, pages)| pages)
            .map_err(|e| read::read_error(self.pool, e))
    }
}

impl<H: File, P: Primitives> fmt::Debug for BTree<'_, H, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BTree")
            .field("pool", self.pool)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}
