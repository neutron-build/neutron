//! The handle on a tree of the directory (S-STORE §6.8 "Root names"; card
//! A-7b-N): [`BTree`](super::BTree)'s operations, with the root named through
//! the root table at each descent. The rule itself is `roots.rs`'s.
//!
//! Invariant owned here:
//! - **A tree that is not `live` answers [`Rooted::Gone`]**, read or written,
//!   and that is no error and marks nothing (C-T6-rehost §7.5: "A cleanup
//!   delete in a `dropping` or absent tree does nothing"; "a running sweep stops
//!   at its next step"). A reader of an older snapshot meets a retired tree while
//!   it is still `live`, and gets its rows: the drop that marks it waits until
//!   the watermark is past the DDL that retired it, so past every snapshot that
//!   names it (§10.5 "Drops", C-T6-rehost §7.4). So a registered reader never
//!   meets `Gone`; the store cannot check that, and a caller that gets it for a
//!   tree its snapshot names has found a fault. Tests
//!   `a_live_tree_answers_as_its_btree`, `a_tree_that_is_not_live_is_gone`.

use nucleus_env::File;

#[cfg(feature = "test-hooks")]
use super::TreeHook;
use super::roots::{Root, Rooted, Tree};
use super::{BTree, Deleted, EntryPair, Events, GcStep, Inserted, Over, Put, SweepPos, Swept};
use super::{delete, inserted, read, sweep, write};
use crate::buf::Pool;
use crate::store::StoreError;
use crate::sync::{Primitives, StdPrimitives};

/// A tree of the directory (S-STORE §6.8), for the operations that need it
/// `live`. It holds no root LPID, no latch, no pin and no gate: each operation
/// reads the root's name from `tree`, and reads it again under the root's latch.
/// [`Rooted::Gone`] says that the tree is `dropping` or absent.
pub struct LiveTree<'p, H: File, P: Primitives = StdPrimitives> {
    /// The pool every page is read through.
    pool: &'p Pool<H, P>,
    /// The tree's entry in the root table.
    tree: &'p Tree<P>,
    /// The test hook of the handle, in a `test-hooks` build.
    #[cfg(feature = "test-hooks")]
    hook: Option<TreeHook>,
}

impl<'p, H: File, P: Primitives> LiveTree<'p, H, P> {
    /// The operations on `tree`, whose pages `pool` holds: the store's one pool,
    /// and [`Directory::tree`](super::Directory::tree)'s answer (S-STORE §6.8).
    pub fn new(pool: &'p Pool<H, P>, tree: &'p Tree<P>) -> Self {
        LiveTree {
            pool,
            tree,
            #[cfg(feature = "test-hooks")]
            hook: None,
        }
    }

    /// Keep `hook` on the handle, as [`BTree::with_hook`] (§15; `test-hooks`
    /// only).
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

    /// The root as an operation names it.
    fn root(&self) -> Root<'p, P> {
        Root::Named(self.tree)
    }

    /// [`BTree::get`] (S-STORE §6.1, §6.8).
    ///
    /// # Errors
    ///
    /// As [`BTree::get`].
    pub fn get(&self, key: &[u8]) -> Result<Rooted<Option<Vec<u8>>>, StoreError> {
        self.pool.poison().check()?;
        read::get(self.pool, self.root(), key, self.events())
    }

    /// [`BTree::seek_ge`] (S-STORE §6.6, §6.8). A tree that is dropped between
    /// two of its descents is gone.
    ///
    /// # Errors
    ///
    /// As [`BTree::get`].
    pub fn seek_ge(&self, from: &[u8]) -> Result<Rooted<Option<EntryPair>>, StoreError> {
        self.pool.poison().check()?;
        read::seek_ge(self.pool, self.root(), from, self.events())
    }

    /// [`BTree::read_chain`] (S-STORE §6.7). It names no root: the snapshot the
    /// caller holds registered keeps the chain, and the tree `live`.
    ///
    /// # Errors
    ///
    /// As [`BTree::read_chain`].
    pub fn read_chain(&self, value: &[u8]) -> Result<Vec<u8>, StoreError> {
        BTree::chain_data(self.pool, value)
    }

    /// [`BTree::insert`] (S-STORE §9.1, §6.8). No committed insert can come to a
    /// tree that is not `live`, so an apply or a replay makes `Gone` XX001.
    ///
    /// # Errors
    ///
    /// As [`BTree::insert`].
    pub fn insert(&self, key: &[u8], value: &[u8], w: u64) -> Result<Rooted<Inserted>, StoreError> {
        Ok(match self.put(key, value, w, Over::Nothing)? {
            Rooted::Live(put) => Rooted::Live(inserted(put)?),
            Rooted::Gone => Rooted::Gone,
        })
    }

    /// [`BTree::put`] (S-STORE §6.7, §9.1, §6.8); `Gone` as for
    /// [`LiveTree::insert`].
    ///
    /// # Errors
    ///
    /// As [`BTree::put`].
    pub fn put(
        &self,
        key: &[u8],
        value: &[u8],
        w: u64,
        over: Over<'_>,
    ) -> Result<Rooted<Put>, StoreError> {
        let entry = (key, value);
        write::insert(self.pool, self.root(), entry, w, over, false, self.events())
    }

    /// [`BTree::delete`] (S-STORE §6.5, §6.8). `Gone` says that nothing was
    /// removed: a tree that is dropped after the entry went and before the inner
    /// pages are packed answers `Live`, and its packing stops.
    ///
    /// # Errors
    ///
    /// As [`BTree::delete`].
    pub fn delete(&self, key: &[u8]) -> Result<Rooted<Deleted>, StoreError> {
        delete::delete(self.pool, self.root(), key, None, self.events())
    }

    /// [`BTree::delete_same`] (S-STORE §10.4, §6.8); `Gone` as for
    /// [`LiveTree::delete`].
    ///
    /// # Errors
    ///
    /// As [`BTree::delete`].
    pub fn delete_same(&self, key: &[u8], was: &[u8]) -> Result<Rooted<Deleted>, StoreError> {
        delete::delete(self.pool, self.root(), key, Some(was), self.events())
    }

    /// [`BTree::sweep_step`] (S-STORE §10.4, §6.8). `Gone` leaves `pos` as it
    /// was: the sweep stops. A finished token answers `Done` and names no tree.
    ///
    /// # Errors
    ///
    /// As [`BTree::sweep_step`].
    pub fn sweep_step(
        &self,
        pos: &mut SweepPos,
        gc: &mut dyn GcStep,
    ) -> Result<Rooted<Swept>, StoreError> {
        sweep::step(self.pool, self.root(), pos, gc, self.events())
    }
}
