//! What the tests of root names and of cold pages share (cards A-7b-N and
//! A-7b-N-COLD): a tree's creation, and its drop.

use nucleus_store::StoreError;
use nucleus_store::btree::{Directory, Dropped, TreeKind, TreeState, Walked};
use nucleus_store::buf::Pool;
use nucleus_store::sync::Primitives;

use crate::btree_wb_support::invalid;
use crate::wb_support::WbFile;

/// The map's fanout.
pub const FANOUT: u64 = 4;

/// Drop tree `id`, marked `live` until now, and free its pages: DropTree and its
/// whole walk (§6.8; card A-7b-C). Answers the root's LPID.
pub fn take_down<P: Primitives>(
    pool: &Pool<WbFile, P>,
    dir: &Directory<P>,
    id: u64,
) -> Result<u64, StoreError> {
    let name = dir.tree(id)?.and_then(|t| t.name());
    let r = name.ok_or_else(|| invalid("no tree to take down"))?.root;
    if dir.drop_tree(pool, id, 0)? != Dropped::Marked {
        return Err(invalid("the tree went meanwhile"));
    }
    let mut walk = dir.walk(id)?.ok_or_else(|| invalid("no walk"))?;
    loop {
        match walk.step(pool)? {
            Walked::Step => {}
            Walked::Done => return Ok(r),
            other => return Err(invalid(&format!("{other:?}"))),
        }
    }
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
