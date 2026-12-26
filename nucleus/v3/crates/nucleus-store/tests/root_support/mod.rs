//! What the tests of root names and of cold pages share (cards A-7b-N and
//! A-7b-N-COLD): a tree's creation, and the stand-in for a drop's last step.

use nucleus_store::StoreError;
use nucleus_store::btree::{Directory, TreeKind, TreeState};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::meta::Ref;
use nucleus_store::sync::Primitives;

use crate::btree_wb_support::{invalid, pin};
use crate::wb_support::WbFile;

/// The map's fanout.
pub const FANOUT: u64 = 4;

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
