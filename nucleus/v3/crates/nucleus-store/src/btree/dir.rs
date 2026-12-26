//! The tree directory (S-STORE §6.8; card A-7b-B): the system tree that maps
//! `tree_id (u64 BE) → (root LPID u64, kind u8, state u8)`, its open, and
//! CreateTree. DropTree is `droptree.rs`'s.
//!
//! What is on disk is the directory's pages and, in the meta, `dir_root`, which
//! [`Directory::create`] answers once for a file and which never changes
//! (§6.3). The root table (`roots.rs`) is built from them.
//!
//! Invariants owned here:
//! - **One operation makes the root and its entry** (§6.8: CreateTree
//!   "allocates a root leaf and inserts the directory entry, in one gated
//!   operation"; I-LINK-ATOMIC): the flip waits for the gate, so an image holds
//!   both or neither. Tests `t_create_tree_images`,
//!   `create_tree_beside_a_checkpoint`, `create_tree_makes_root_entry_and_name`;
//!   mutant CREATE-TREE-SPLIT. What a crash leaves of it: `tests/dir_crash.rs`.
//! - **Every restart lies before the allocation** (§6.8, §5.6), which is one
//!   hold of the free-set lock for the root and for the directory's split. Test
//!   `create_tree_restarts_before_its_allocation`; mutants CREATE-ROOT-APART,
//!   DIR-MAPLEAF-UNPINNED, DIR-MAPLEAF-LEAF-ONLY.
//! - **An id that exists changes nothing** (§6.8 "It is idempotent"), whatever
//!   its state. Test `create_tree_again_changes_nothing`; mutants
//!   CREATE-AGAIN-REWRITES, CREATE-REVIVES-DROPPING.
//! - **The name comes last** (§6.8: "after the root page is initialised and
//!   while it holds the new root's latch exclusively"), so who reads the entry
//!   finds the root mapped and, under its latch, an empty leaf. Tests
//!   `create_tree_makes_root_entry_and_name`, `create_tree_race`; mutants
//!   NAME-BEFORE-ROOT, NAME-AFTER-RELEASE.
//! - **What the open refuses** (XX001, unmarked, §14 step 2): a `dir_root` or a
//!   root that is null or has no map position (`lpid.rs`; the walk asks it of
//!   `dir_root`), a root that is a page of
//!   the directory (a directory change would wait for a page it holds, §5.3), a
//!   key or value of another length, another kind or state. A root that is
//!   unmapped, freed or of another kind is met by the first operation on its
//!   tree (§6.8 "Root names"). Test `open_refuses_damage`.
//! - **No pruning here**: the entries are not versioned (§6.8), so a full leaf
//!   splits with no marks. Test `directory_model`.

use core::iter;

use nucleus_env::File;

use super::check::{self, Entries};
use super::op::{Op, Progress, internal};
use super::roots::{Root, RootName, RootTable, Tree, TreeKind, TreeState};
use super::write::{self, Safe};
use super::{Events, alloc, fire, lpid, plan, read};
use crate::buf::{PageKey, Pool};
use crate::codec::{Reader, Writer};
use crate::page::{self, Body, Kind, PageKind};
use crate::store::StoreError;
use crate::sync::{Primitives, StdPrimitives};

/// An entry value's length: the root's LPID, the kind and the state.
const VALUE_BYTES: usize = 10;

/// What [`Directory::create_tree`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Created {
    /// The tree was made.
    New,
    /// The id was there, `live` or `dropping`; nothing changed.
    Exists,
}

/// The tree directory of one store and its root table (S-STORE §6.8). Every
/// call is given the store's one pool.
pub struct Directory<P: Primitives = StdPrimitives> {
    root: u64,
    table: RootTable<P>,
    #[cfg(feature = "test-hooks")]
    hook: Option<super::TreeHook>,
}

impl<P: Primitives> Directory<P> {
    /// The directory of a new file (§2.2, §14's creation): an empty tree. Its
    /// [`Directory::root`] is the `dir_root` of the file's first meta. The caller
    /// has charged [`super::ROOT_TABLE_BYTES`] before (R-1-memory §5.1).
    ///
    /// # Errors
    ///
    /// As [`BTree::create`](super::BTree::create).
    pub fn create<H: File>(pool: &Pool<H, P>) -> Result<Self, StoreError> {
        Ok(Self::on(alloc::create_root(pool, Events::none())?))
    }

    /// Read the directory whose root is `dir_root` and build the root table
    /// from it (§14 step 2), `dropping` entries included. The caller has charged
    /// [`super::ROOT_TABLE_BYTES`] before (R-1-memory §5.1). `charge` is called
    /// for each entry before it goes into the table and charges
    /// [`super::ROOT_ENTRY_BYTES`] (R-1-memory §5.2); it is called under a page's
    /// latch and must not call the pool. The walk's own list and set of the
    /// directory's pages, which end with the open, are not charged. Nothing is
    /// written, and no error marks the store, so §14 step 4a may still open
    /// from the previous meta.
    ///
    /// # Errors
    ///
    /// [`StoreError::Corrupt`] (XX001) for what the module doc lists and for a
    /// page or a shape that a tree's check refuses; [`StoreError::Env`] (58030)
    /// for a failed read; [`StoreError::HeightBound`]; what `charge` answers.
    pub fn open<H: File>(
        pool: &Pool<H, P>,
        dir_root: u64,
        charge: &mut dyn FnMut() -> Result<(), StoreError>,
    ) -> Result<Self, StoreError> {
        Self::build(pool, dir_root, charge).map_err(|e| read::read_error(pool, e))
    }

    fn build<H: File>(
        pool: &Pool<H, P>,
        dir_root: u64,
        charge: &mut dyn FnMut() -> Result<(), StoreError>,
    ) -> Result<Self, StoreError> {
        pool.poison().check()?;
        let dir = Self::on(dir_root);
        let mut entry = |named: PageKey, k: &[u8], v: &[u8]| {
            let (id, name) = decode(k, v).map_err(|e| read::damaged(named, e))?;
            lpid::key(pool, name.root, iter::empty(), || {
                format!("the directory entry of tree {id}")
            })?;
            dir.table.install_charged(id, name, charge)
        };
        let (_, pages) = check::walk(pool, dir_root, Entries::Directory(&mut entry))?;
        let own = |name: &RootName| pages.binary_search(&name.root).is_ok();
        if let Some((id, name)) = dir.table.find(own)? {
            return Err(StoreError::Corrupt(format!(
                "the directory entry of tree {id} names LPID {}, a page of the directory \
                 (S-STORE §6.8)",
                name.root
            )));
        }
        Ok(dir)
    }

    /// The directory at `root` with an empty table.
    fn on(root: u64) -> Self {
        Directory {
            root,
            table: RootTable::new(),
            #[cfg(feature = "test-hooks")]
            hook: None,
        }
    }

    /// Report the events of the directory's operations to `hook`
    /// (`test-hooks` only).
    #[cfg(feature = "test-hooks")]
    pub fn with_hook(mut self, hook: super::TreeHook) -> Self {
        self.hook = Some(hook);
        self
    }

    /// The events of the directory's operations.
    #[cfg(feature = "test-hooks")]
    pub(super) fn events(&self) -> Events<'_> {
        Events(self.hook.as_ref())
    }

    /// The events of the directory's operations: none, without the feature.
    #[cfg(not(feature = "test-hooks"))]
    pub(super) fn events(&self) -> Events<'_> {
        Events::none()
    }

    /// The root table.
    pub(super) fn table(&self) -> &RootTable<P> {
        &self.table
    }

    /// The directory's root LPID: the meta's `dir_root`, fixed for the file's
    /// life (§6.3).
    pub fn root(&self) -> u64 {
        self.root
    }

    /// A handle on tree `id`'s entry in the root table, or `None` when the
    /// directory holds no such tree.
    ///
    /// # Errors
    ///
    /// [`StoreError::Poisoned`] for a lock a panic poisoned.
    pub fn tree(&self, id: u64) -> Result<Option<Tree<P>>, StoreError> {
        self.table.tree(id)
    }

    /// Set the state of tree `id` in the root table alone, or with `None` take
    /// its entry out: a stand-in for tests, which leaves the directory's pages as
    /// they are. Whether the entry was there.
    /// Never call outside tests.
    ///
    /// # Errors
    ///
    /// As [`Directory::tree`].
    #[cfg(feature = "test-hooks")]
    pub fn set_state_for_tests(
        &self,
        id: u64,
        state: Option<TreeState>,
    ) -> Result<bool, StoreError> {
        self.table.set(id, state)
    }

    /// Every tree, by ascending id: what §14 step 6 looks through for
    /// `dropping` entries. Beside a directory change the list may hold that
    /// change or not.
    ///
    /// # Errors
    ///
    /// As [`Directory::tree`].
    pub fn trees(&self) -> Result<Vec<(u64, RootName)>, StoreError> {
        self.table.names()
    }

    /// CreateTree (§6.8): make an empty tree `id` of kind `kind`, its root, its
    /// directory entry and its root-table entry in one gated operation; an id
    /// that exists changes nothing. The caller has charged the entry's
    /// [`super::ROOT_ENTRY_BYTES`] before (§6.8, R-1-memory §5.2).
    ///
    /// # Errors
    ///
    /// The first error of the operation, after [`Pool::fail_stop`] marked the
    /// store with it (§9.2); [`StoreError::Stopped`] once a failure was marked.
    pub fn create_tree<H: File>(
        &self,
        pool: &Pool<H, P>,
        id: u64,
        kind: TreeKind,
    ) -> Result<Created, StoreError> {
        pool.poison().check()?;
        Op::new(pool, 0)
            .run(self.events(), |op, events| {
                self.attempt(op, events, id, kind)
            })?
            .fixed(pool)
    }

    /// One attempt of CreateTree: the descent, the look for the id, the plan
    /// and everything that may restart, then the allocation and the changes.
    fn attempt<'o, H: File>(
        &self,
        op: &mut Op<'o, H, P>,
        events: Events<'_>,
        id: u64,
        kind: TreeKind,
    ) -> Result<Progress<Created>, StoreError> {
        op.take_gate()?;
        fire!(events, GateAcquired);
        let e = op.gate()?.epoch();
        let h_max = op.pool.height_bound();
        let key = id.to_be_bytes();
        let safe = Some(Safe::Insert);
        let root = Root::Fixed(self.root);
        if let Some(end) = write::descend(op, events, root, &key, safe, u32::MAX, h_max)?.ends() {
            return Ok(end);
        }

        // The id, in the directory and in the table, which change together.
        if self.entry(op, id)?.is_some() {
            return Ok(Progress::Done(Created::Exists));
        }

        // The plan, on a value of the right length: the root's LPID is not
        // known before the allocation, and no plan looks at a value's bytes.
        let mut name = RootName {
            root: 0,
            kind,
            state: TreeState::Live,
        };
        let blank = encode(name);
        let mut copy = write::top(op)?.page.to_vec();
        let split = if write::accepts(&mut copy, &key, &blank, &[])? {
            None
        } else {
            let plan = plan::make(&op.path, &key, &blank, &[])?;
            write::height_admits(&plan, h_max)?;
            Some(plan)
        };
        let mut to_dirty = vec![op.path.len().saturating_sub(1)];
        to_dirty.extend(split.iter().flat_map(|p| p.levels.iter().map(|l| l.at)));
        if !write::pin_mapleafs(op, events, &to_dirty)? {
            return Ok(Progress::Retry);
        }
        // The split's pages and the tree's root, taken together (§6.8).
        let pages = split.as_ref().map_or(0, |p| p.new_pages).saturating_add(1);
        if !write::reserve(op, events, pages)? {
            return Ok(Progress::Retry);
        }
        let Some(lpids) = write::allocate(op, events, pages)? else {
            return Ok(Progress::Retry);
        };

        // The root: the allocation's last LPID, so the split's keep their
        // places in the plan's order.
        name.root = *lpids
            .last()
            .ok_or_else(|| internal("the allocation gave CreateTree no LPID"))?;
        let made = write::create_page(op, name.root, Kind::Leaf, e)?;
        page::init_body(op.created.insert(made), PageKind::Leaf)?;

        // The entry, then the name, under the leaf's and the root's latches.
        let value = encode(name);
        match &split {
            None => write::place(op, events, (&key, &value), e, &[])?,
            Some(plan) => write::split(op, events, (&key, &value), e, plan, &[], &lpids)?,
        }
        self.table.install(id, name)?;
        fire!(
            events,
            TreeNamed {
                id,
                root: name.root
            }
        );
        Ok(Progress::Done(Created::New))
    }

    /// The entry of tree `id` in the directory leaf the operation holds: its
    /// slot and its name. The root table must say the same: the two change
    /// together, under this leaf's exclusive latch (§6.8).
    pub(super) fn entry<H: File>(
        &self,
        op: &Op<'_, H, P>,
        id: u64,
    ) -> Result<Option<(usize, RootName)>, StoreError> {
        let found = entry_in(op, &id.to_be_bytes())?;
        let named = self.table.tree(id)?.and_then(|tree| tree.name());
        if found.map(|(_, name)| name) != named {
            return Err(StoreError::Corrupt(format!(
                "tree {id}: the directory holds {found:?} and the root table {named:?} \
                 (S-STORE §6.8)"
            )));
        }
        Ok(found)
    }
}

/// The entry of `key` in the directory leaf the operation holds, and its slot.
fn entry_in<H: File, P: Primitives>(
    op: &Op<'_, H, P>,
    key: &[u8],
) -> Result<Option<(usize, RootName)>, StoreError> {
    let leaf = write::top(op)?;
    let named = leaf.page.key();
    let body = Body::parse(&leaf.page).map_err(|e| write::damaged(named, e))?;
    let found = match body.leaf_find(key) {
        Ok(Err(_)) => return Ok(None),
        Ok(Ok(i)) => body.leaf_cell(i).map(|cell| (i, cell)),
        Err(e) => Err(e),
    };
    found
        .and_then(|(i, (k, v))| Ok(Some((i, decode(k, v)?.1))))
        .map_err(|e| write::damaged(named, e))
}

/// An entry's value: the root's LPID, little-endian, the kind, the state.
fn encode(name: RootName) -> Vec<u8> {
    let mut w = Writer::with_capacity(VALUE_BYTES);
    w.u64(name.root);
    w.u8(name.kind as u8);
    w.u8(name.state as u8);
    w.into_vec()
}

/// An entry's tree id and name. Total: anything [`encode`] and a big-endian id
/// do not give is `Corrupt`.
fn decode(k: &[u8], v: &[u8]) -> Result<(u64, RootName), StoreError> {
    let id = <[u8; 8]>::try_from(k)
        .map(u64::from_be_bytes)
        .map_err(|_| {
            StoreError::Corrupt(format!(
                "a directory key of {} bytes, not a tree id's 8 (S-STORE §6.8)",
                k.len()
            ))
        })?;
    let mut r = Reader::new(v);
    let (root, kind, state) = (r.u64()?, r.u8()?, r.u8()?);
    r.finish()?;
    match (TreeKind::from_byte(kind), TreeState::from_byte(state)) {
        (Some(kind), Some(state)) => Ok((id, RootName { root, kind, state })),
        _ => Err(StoreError::Corrupt(format!(
            "tree {id}: the directory entry's kind {kind} or state {state} is none (S-STORE \
             §6.8, C-T6-rehost §2.4)"
        ))),
    }
}
