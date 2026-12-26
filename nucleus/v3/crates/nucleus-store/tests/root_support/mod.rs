//! What `root_names` and `root_race` share (card A-7b-N): the operations of a
//! named tree as one enum, so that a test asks each the same question, and the
//! stand-in for a drop's last step.

use nucleus_store::StoreError;
use nucleus_store::btree::{
    Directory, GcStep, LiveTree, Marks, Over, Rooted, SweepPos, TreeKind, TreeState,
};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::meta::Ref;
use nucleus_store::sync::Primitives;

use crate::btree_support::{ek, live};
use crate::btree_wb_support::{invalid, pin};
use crate::wb_support::WbFile;

/// The map's fanout.
pub const FANOUT: u64 = 4;

/// One operation on a tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Do {
    Get,
    Seek,
    Insert,
    Put,
    Delete,
    DeleteSame,
    Sweep,
}

impl Do {
    /// Run it at user key `u`, whose entry, if there is one, is `(ek(u, 5),
    /// live([1; 9]))`. The answer as text.
    pub fn run<P: Primitives>(
        self,
        t: &LiveTree<'_, WbFile, P>,
        u: u64,
    ) -> Result<Rooted<String>, StoreError> {
        /// An answer as text, `Gone` as it is.
        fn text<T: std::fmt::Debug>(got: Rooted<T>) -> Rooted<String> {
            match got {
                Rooted::Live(x) => Rooted::Live(format!("{x:?}")),
                Rooted::Gone => Rooted::Gone,
            }
        }
        let (key, value) = (ek(u, 5), live(&[1; 9])?);
        Ok(match self {
            Do::Get => text(t.get(&key)?),
            Do::Seek => text(t.seek_ge(&key)?),
            Do::Insert => text(t.insert(&ek(u, 6), &value, 0)?),
            Do::Put => text(t.put(&key, &live(&[2; 7])?, 0, Over::Any)?),
            Do::Delete => text(t.delete(&key)?),
            Do::DeleteSame => text(t.delete_same(&key, &value)?),
            Do::Sweep => text(t.sweep_step(&mut SweepPos::start(), &mut Only(key))?),
        })
    }
}

/// A rule that marks the entry with this key and no other.
pub struct Only(pub Vec<u8>);

impl GcStep for Only {
    fn marks(&mut self, l: &[(&[u8], &[u8])], r: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        let of = |leaf: &[(&[u8], &[u8])]| {
            let marked = |(i, e): (usize, &(&[u8], &[u8]))| (e.0 == self.0).then_some(i);
            leaf.iter().enumerate().filter_map(marked).collect()
        };
        Ok(Marks { l: of(l), r: of(r) })
    }
}

/// The stand-in for the root's half of DropTree's last step (§6.8 step 3), for
/// a tree `id` whose root is its only page: in one gated operation, under the
/// root's exclusive latch, the root-table entry goes and then the page is freed.
/// The directory's page keeps its entry, so no test that uses it opens the
/// directory again or takes a checkpoint. Answers the root's LPID.
pub fn take_down<P: Primitives>(
    pool: &Pool<WbFile, P>,
    dir: &Directory<P>,
    id: u64,
) -> Result<u64, StoreError> {
    let name = dir.tree(id)?.and_then(|t| t.name());
    let r = name.ok_or_else(|| invalid("no tree to take down"))?.root;
    let gate = pool.gate_shared()?;
    let leaf = pin(pool, PageKey::MapLeaf(r / FANOUT), &Hold::gated(&gate))?;
    let root = pin(pool, PageKey::Lpid(r), &Hold::gated(&gate))?;
    let mut g = root.latch_exclusive()?;
    if !dir.set_state_for_tests(id, None)? {
        return Err(invalid("the entry went meanwhile"));
    }
    let old = pool.set_entry(r, Ref::NULL, &gate)?;
    g.mark_freed()?;
    pool.supersede(old, &gate)?;
    pool.release_lpid(r)?;
    drop(g);
    drop(root);
    drop(leaf);
    drop(gate);
    Ok(r)
}

/// Make tree `id`; its root's LPID.
pub fn make<P: Primitives>(
    pool: &Pool<WbFile, P>,
    dir: &Directory<P>,
    id: u64,
) -> Result<u64, StoreError> {
    dir.create_tree(pool, id, TreeKind::Relation)?;
    let name = dir.tree(id)?.and_then(|t| t.name());
    match name {
        Some(name) if name.state == TreeState::Live => Ok(name.root),
        other => Err(invalid(&format!("tree {id} is {other:?}"))),
    }
}
