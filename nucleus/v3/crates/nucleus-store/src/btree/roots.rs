//! The root table (S-STORE §6.8 "The root table"; card A-7b-B): in memory, one
//! entry for each entry of the tree directory, built from it at the open and
//! changed only inside a directory change. It is never written: the directory
//! is the one record of a tree's root.
//!
//! Invariants owned here:
//! - **An entry is exact without a counter** (§6.8: "tree ids are never reused
//!   and an entry only goes `live` → `dropping` → absent, so comparing (root
//!   LPID, kind, state) is exact, and no unrelated directory change makes a
//!   reader retry"): a tree's root and kind never change, so an entry's object
//!   holds them as plain values and its state in one atomic. A [`Tree`] is a
//!   handle on that object. Test `directory_model`; mutant
//!   ROOT-TABLE-GLOBAL-GEN, on `a_name_holds_beside_other_trees`.
//! - **A root-name read stores nothing** (§6.8: "A root-name read performs no
//!   store to memory common to all trees"): [`Tree::name`] is one atomic load
//!   of the tree's own object. Taking the handle by id takes the lock of one
//!   shard, once for a handle and not for each operation.
//! - **A root name is good for one latch hold** (§6.8 "Root names"; card
//!   A-7b-N): [`Root::read`] names the root, or the tree is [`Rooted::Gone`];
//!   the page is pinned and latched; [`Root::still`] reads the entry again
//!   before anything of the page is read; and what a pin or the page then shows
//!   is damage only if the entry is unchanged ([`sound`]). A changed entry
//!   starts at the read again, which finds the tree gone, since an entry never
//!   comes back to `live`. The reader's and the writers' descents
//!   (`read.rs`, `write.rs`) and the restart for a cold page (`op.rs`) ask it.
//!   Tests in `tests/root_names.rs` and `tests/root_race.rs`; mutants
//!   ROOT-NAME-UNVALIDATED, ROOT-DECODE-BEFORE-VALIDATE,
//!   ROOT-HEADER-MISMATCH-FATAL, ROOT-PIN-UNMAPPED-FATAL,
//!   ROOT-PIN-UNMAPPED-SPIN, ROOT-TABLE-GLOBAL-GEN, DROPPING-ADMITTED,
//!   COLD-CHILD-FATAL, ROOT-DAMAGE-SERVED.
//! - **The shards' locks are leaf locks** (§6.8: "nothing is acquired under
//!   it"): no function here takes anything else while it holds one.

use std::collections::BTreeMap;
use std::sync::Arc;

use nucleus_env::File;

use super::op::internal;
use super::read::damaged;
use super::{Events, fire};
use crate::buf::{PageKey, Pool};
use crate::page;
use crate::store::StoreError;
use crate::sync::{AtomicU64, Mutex, Primitives, StdPrimitives};

/// How many locks the table has; ids ascend, so `id % SHARDS` spreads them.
const SHARDS: u64 = 16;

/// What one tree's entry is charged to `R_file` (R-1-memory §5.2: "An entry's
/// charge bounds the table's bytes per entry at any instant, its growth
/// included"): the entry's object with its allocation's header, and its share
/// of a map node at the least fill a map node has. A shard with few entries
/// has a node that is less full than that; [`ROOT_TABLE_BYTES`] pays for it.
pub const ROOT_ENTRY_BYTES: u64 = 128;

/// What the table itself is charged to `R_fixed` (R-1-memory §5.1), once, before
/// the directory is made or opened: the shards, and for each the first node of
/// its map, which a map keeps when it is empty again. With it and
/// [`ROOT_ENTRY_BYTES`] an entry, the charge bounds the table at any number of
/// trees. Test `root_table_charge_bounds_its_bytes`.
pub const ROOT_TABLE_BYTES: u64 = 4096;

/// A tree's kind, the directory entry's `kind u8` (S-STORE §6.8; the values
/// are C-T6-rehost §2.4's). The store carries it and does nothing with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TreeKind {
    /// A system tree.
    System = 1,
    /// A relation's tree.
    Relation = 2,
    /// An index's tree.
    Index = 3,
}

impl TreeKind {
    /// The kind a byte names, or `None`: "Any other value is XX001 at open
    /// and in amcheck" (C-T6-rehost §2.4), as in a replayed `CreateTree`.
    pub fn from_byte(b: u8) -> Option<TreeKind> {
        match b {
            1 => Some(TreeKind::System),
            2 => Some(TreeKind::Relation),
            3 => Some(TreeKind::Index),
            _ => None,
        }
    }
}

/// A tree's state, the directory entry's `state u8` (S-STORE §6.8).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TreeState {
    /// The tree is in use.
    Live = 1,
    /// The tree is being dropped.
    Dropping = 2,
}

impl TreeState {
    /// The state a byte names, or `None`.
    pub fn from_byte(b: u8) -> Option<TreeState> {
        match b {
            1 => Some(TreeState::Live),
            2 => Some(TreeState::Dropping),
            _ => None,
        }
    }
}

/// What a tree id maps to (S-STORE §6.8): "(root LPID, kind, state)".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RootName {
    /// The root's LPID.
    pub root: u64,
    /// The tree's kind.
    pub kind: TreeKind,
    /// The tree's state.
    pub state: TreeState,
}

/// The bit of an entry's state that a `dropping` tree's one walk sets (S-STORE
/// §6.8 "One walk per tree"; card A-7b-C). No name shows it.
const WALKING: u64 = 1 << 8;

/// One tree's entry: its root and kind, which never change, and its state.
struct RootEntry<P: Primitives> {
    root: u64,
    kind: TreeKind,
    /// The [`TreeState`]'s byte, with [`WALKING`] while a walk has its claim; 0
    /// is an entry removed.
    state: AtomicU64<P>,
}

impl<P: Primitives> RootEntry<P> {
    /// The entry as it is now, or `None` once it is removed.
    fn name(&self) -> Option<RootName> {
        let state = u8::try_from(self.state.load() & !WALKING)
            .ok()
            .and_then(TreeState::from_byte)?;
        Some(RootName {
            root: self.root,
            kind: self.kind,
            state,
        })
    }
}

/// A handle on one tree's entry in the root table (S-STORE §6.8). It keeps no
/// root LPID for its holder: [`Tree::name`] reads the entry at every use, as
/// "Root names" item (4) asks.
pub struct Tree<P: Primitives = StdPrimitives> {
    id: u64,
    entry: Arc<RootEntry<P>>,
}

impl<P: Primitives> Tree<P> {
    /// The tree's id.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// The tree's entry now, or `None` once the tree is gone. One atomic load;
    /// nothing is stored.
    pub fn name(&self) -> Option<RootName> {
        self.entry.name()
    }

    /// Take the claim on the tree's walk (§6.8 "One walk per tree"): false if
    /// the tree is not `dropping` or its walk has been claimed.
    pub(super) fn claim(&self) -> bool {
        let free = u64::from(TreeState::Dropping as u8);
        let taken = self.entry.state.compare_exchange(free, free | WALKING);
        taken.is_ok()
    }

    /// Give the claim back; nothing if the entry is gone.
    pub(super) fn unclaim(&self) {
        let free = u64::from(TreeState::Dropping as u8);
        let _gone = self.entry.state.compare_exchange(free | WALKING, free);
    }
}

impl<P: Primitives> Clone for Tree<P> {
    fn clone(&self) -> Self {
        Tree {
            id: self.id,
            entry: Arc::clone(&self.entry),
        }
    }
}

/// What an operation on a tree named through the root table answers (S-STORE
/// §6.8 "Root names"; card A-7b-N).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Rooted<T> {
    /// The tree was `live`: the operation's answer.
    Live(T),
    /// The tree is `dropping` or absent. The operation read and changed no
    /// page of it and marked nothing. It is no error of the store's: a sweep
    /// and a cleanup delete stop here (C-T6-rehost §7.5), and a caller to
    /// which no such tree may come, an apply or a replay, makes it XX001.
    Gone,
}

impl<T> Rooted<T> {
    /// The answer on a [`Root::Fixed`], which is never gone.
    pub(super) fn fixed<H: File, P: Primitives>(self, pool: &Pool<H, P>) -> Result<T, StoreError> {
        match self {
            Rooted::Live(answer) => Ok(answer),
            Rooted::Gone => Err(pool.raise_own(internal("a tree with a fixed root is gone"))),
        }
    }

    /// `f` of the answer.
    pub(super) fn map<U>(self, f: impl FnOnce(T) -> U) -> Rooted<U> {
        match self {
            Rooted::Live(answer) => Rooted::Live(f(answer)),
            Rooted::Gone => Rooted::Gone,
        }
    }
}

/// How an operation names its tree's root (S-STORE §6.8 "Root names"; card
/// A-7b-N). It is asked anew at each descent, so no root LPID outlives one.
pub(super) enum Root<'t, P: Primitives> {
    /// The LPID itself: the directory's root, which no entry names (§6.3), and
    /// §15's stand-in S5.
    Fixed(u64),
    /// A tree's entry, whose state must be `live`.
    Named(&'t Tree<P>),
    /// A tree's entry, whose state must be `dropping`: the drop's walk (§6.8
    /// step 2; card A-7b-C).
    Dropping(&'t Tree<P>),
}

impl<P: Primitives> Clone for Root<'_, P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P: Primitives> Copy for Root<'_, P> {}

impl<P: Primitives> Root<'_, P> {
    /// Step (1): the root's LPID, or `None` if the tree is not in the state the
    /// operation needs: one read gives the state and the root.
    fn lpid(self) -> Option<u64> {
        let (tree, state) = match self {
            Root::Fixed(x) => return Some(x),
            Root::Named(tree) => (tree, TreeState::Live),
            Root::Dropping(tree) => (tree, TreeState::Dropping),
        };
        let name = tree.name().filter(|name| name.state == state)?;
        Some(name.root)
    }

    /// Step (1) of a descent, which the test hook sees.
    pub(super) fn read(self, events: Events<'_>) -> Option<u64> {
        let x = self.lpid()?;
        if !matches!(self, Root::Fixed(_)) {
            fire!(events, RootRead { root: x });
        }
        Some(x)
    }

    /// Step (3): whether the entry still says what gave `x`. The root and the
    /// kind of an entry never change, so its state decides.
    pub(super) fn still(self, x: u64) -> bool {
        self.lpid() == Some(x)
    }
}

/// The page latched for the root `key`, once the entry was read again under
/// its latch and is unchanged: a freed page, or one whose header names another
/// LPID, is damage now and not before (§6.8 "Root names" (2), (3)).
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001), unmarked: the caller's context decides.
pub(super) fn sound(page: &[u8], freed: bool, key: PageKey) -> Result<(), StoreError> {
    let id = page::read_header(page).map_err(|e| damaged(key, e))?.id;
    if freed || PageKey::Lpid(id) != key {
        return Err(damaged(
            key,
            StoreError::Corrupt(format!(
                "the tree's root, which its unchanged entry names, is freed ({freed}) or has the \
                 header id {id} (S-STORE §6.8)"
            )),
        ));
    }
    Ok(())
}

/// One shard: the entries whose id it takes.
type Shard<P> = Mutex<P, BTreeMap<u64, Arc<RootEntry<P>>>>;

/// The table.
pub(super) struct RootTable<P: Primitives> {
    shards: Vec<Shard<P>>,
}

impl<P: Primitives> RootTable<P> {
    /// An empty table.
    pub(super) fn new() -> Self {
        RootTable {
            shards: (0..SHARDS).map(|_| Mutex::new(BTreeMap::new())).collect(),
        }
    }

    /// The shard that takes `id`.
    fn shard(&self, id: u64) -> Result<&Shard<P>, StoreError> {
        usize::try_from(id % SHARDS)
            .ok()
            .and_then(|at| self.shards.get(at))
            .ok_or_else(|| internal("the root table has no shard for an id"))
    }

    /// A handle on the entry of `id`, if there is one.
    pub(super) fn tree(&self, id: u64) -> Result<Option<Tree<P>>, StoreError> {
        let shard = self.shard(id)?.lock()?;
        Ok(shard.get(&id).map(|entry| Tree {
            id,
            entry: Arc::clone(entry),
        }))
    }

    /// Put the entry of `id` in. An id that is there is an engine fault: a
    /// directory holds an id once.
    pub(super) fn install(&self, id: u64, name: RootName) -> Result<(), StoreError> {
        let entry = Arc::new(RootEntry {
            root: name.root,
            kind: name.kind,
            state: AtomicU64::new(u64::from(name.state as u8)),
        });
        let mut shard = self.shard(id)?.lock()?;
        if shard.contains_key(&id) {
            return Err(internal("the root table holds the tree it is given"));
        }
        shard.insert(id, entry);
        Ok(())
    }

    /// [`RootTable::install`] at an open, which charges each entry before it
    /// goes in: a charge that is refused leaves the table as it was
    /// (R-1-memory §2.2, §5.2).
    pub(super) fn install_charged(
        &self,
        id: u64,
        name: RootName,
        charge: &mut dyn FnMut() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        charge()?;
        self.install(id, name)
    }

    /// Set the state of tree `id`'s entry, or with `None` remove the entry: the
    /// drop's mark and last step (card A-7b-C). Whether the entry was there.
    pub(super) fn set(&self, id: u64, state: Option<TreeState>) -> Result<bool, StoreError> {
        let mut shard = self.shard(id)?.lock()?;
        let Some(entry) = shard.get(&id) else {
            return Ok(false);
        };
        entry.state.store(state.map_or(0, |s| u64::from(s as u8)));
        if state.is_none() {
            shard.remove(&id);
        }
        Ok(true)
    }

    /// An entry whose name `is` accepts, if there is one, found with no list of
    /// the names: an open's memory is charged first (R-1-memory §2.2).
    pub(super) fn find(
        &self,
        is: impl Fn(&RootName) -> bool,
    ) -> Result<Option<(u64, RootName)>, StoreError> {
        for shard in &self.shards {
            let shard = shard.lock()?;
            let mut names = shard.iter().filter_map(|(id, e)| Some((*id, e.name()?)));
            if let Some(found) = names.find(|(_, name)| is(name)) {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    /// Every entry, by ascending id. The shards are read one after another, so
    /// beside a directory change the list may hold that change or not.
    pub(super) fn names(&self) -> Result<Vec<(u64, RootName)>, StoreError> {
        let mut all = Vec::new();
        for shard in &self.shards {
            let shard = shard.lock()?;
            all.extend(shard.iter().filter_map(|(id, e)| Some((*id, e.name()?))));
        }
        all.sort_unstable_by_key(|(id, _)| *id);
        Ok(all)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::mem::size_of;

    /// The bytes an allocation of `n` bytes takes in glibc: an 8-byte header,
    /// rounded up to 16, 32 at least.
    fn chunk(n: usize) -> usize {
        ((n + 8).next_multiple_of(16)).max(32)
    }

    /// The most bytes one shard's map and entries can take with `k` entries.
    /// The standard library's map has nodes of up to 11 entries, 5 at least but
    /// in the root, and an inner node has 12 child pointers more. The entry has
    /// 16 bytes more here for C-T0 §9.4's two numbers.
    fn shard_most(k: usize) -> usize {
        let word = size_of::<usize>();
        let leaf = 11 * (size_of::<u64>() + size_of::<Arc<RootEntry<StdPrimitives>>>()) + 2 * word;
        let inner = leaf + 12 * word;
        let entry = 2 * word + size_of::<RootEntry<StdPrimitives>>() + 16;
        // Each leaf but one has a separator above it: 5 + 1 entries a leaf.
        let mut level = ((k + 1) / 6).max(1);
        let mut bytes = k * chunk(entry) + level * chunk(leaf);
        while level > 1 {
            level = (level / 6).max(1);
            bytes += level * chunk(inner);
        }
        bytes
    }

    /// R-1-memory §2.2: the charge comes first, so a refused one leaves nothing
    /// in the table, and what was there stays. Mutant CHARGE-AFTER-INSTALL.
    #[test]
    fn a_refused_charge_installs_nothing() {
        let table = RootTable::<StdPrimitives>::new();
        let name = |root| RootName {
            root,
            kind: TreeKind::Relation,
            state: TreeState::Live,
        };
        table.install_charged(1, name(10), &mut || Ok(())).unwrap();
        let mut refuse = || Err(StoreError::OutOfMemory("a test's budget".into()));
        let got = table.install_charged(2, name(20), &mut refuse);
        assert!(matches!(got, Err(StoreError::OutOfMemory(_))), "{got:?}");
        assert!(table.tree(2).unwrap().is_none());
        assert_eq!(table.names().unwrap(), [(1, name(10))]);
    }

    /// R-1-memory §5.2: the charge bounds the table's bytes, at few trees too
    /// and however the ids fall on the shards: what one shard can take beyond
    /// its entries' charge, times the shards, fits the fixed term. It computes
    /// the bytes from the sizes of the types; it does not measure them.
    #[test]
    fn root_table_charge_bounds_its_bytes() {
        let shards = usize::try_from(SHARDS).unwrap();
        let each = usize::try_from(ROOT_ENTRY_BYTES).unwrap();
        let fixed = usize::try_from(ROOT_TABLE_BYTES).unwrap();
        assert_eq!(RootTable::<StdPrimitives>::new().shards.len(), shards);
        let table = chunk(shards * size_of::<Shard<StdPrimitives>>());
        let over = (0..=20_000)
            .map(|k| shard_most(k).saturating_sub(k * each))
            .max()
            .unwrap();
        assert!(
            over > 0,
            "the entries' charge alone falls short at few trees"
        );
        let most = table + shards * over;
        assert!(most <= fixed, "{most} bytes over the entries' charge");
    }
}
