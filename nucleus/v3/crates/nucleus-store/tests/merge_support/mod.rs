//! What the tests share that make a merge beside another operation (cards
//! A-7b-N-COLD and A-4b-SWEEP): the way to a key, and a merge of a chosen page.

use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::buf::{PageKey, Pool};
use nucleus_store::sync::StdPrimitives;

use crate::btree_wb_support::{Cells, cells_of, evict_out, invalid, pages_of};
use crate::wb_support::WbFile;

type StdPool = Pool<WbFile, StdPrimitives>;
type Res<T> = Result<T, StoreError>;

/// Evict every page that nobody has pinned.
pub fn chill(pool: &StdPool) -> Res<()> {
    for x in 1..pool.lpid_stats()?.next_lpid {
        let at = PageKey::Lpid(x);
        if let Some(f) = pool.frame_of(at)?
            && pool.frame_info(f)?.pins == 0
        {
            evict_out(pool, at)?;
        }
    }
    Ok(())
}

/// The pages on the way to `k` in the tree at `root`, the root first.
pub fn way(pool: &StdPool, root: u64, k: &[u8]) -> Res<Vec<u64>> {
    let mut way = vec![root];
    let mut x = root;
    while let Cells::Inner(kids, right) = cells_of(pool, x)? {
        x = kids.iter().find(|c| k < &c.1[..]).map_or(right, |c| c.0);
        way.push(x);
    }
    Ok(way)
}

/// Every key under page `x`.
fn under(pool: &StdPool, x: u64) -> Res<Vec<Vec<u8>>> {
    match cells_of(pool, x)? {
        Cells::Leaf(cells) => Ok(cells.into_iter().map(|c| c.0).collect()),
        Cells::Inner(kids, right) => {
            let mut keys = Vec::new();
            for kid in kids.iter().map(|c| c.0).chain([right]) {
                keys.extend(under(pool, kid)?);
            }
            Ok(keys)
        }
    }
}

/// The page before `x` under its parent, if there is one.
fn before(pool: &StdPool, root: u64, x: u64) -> Res<Option<u64>> {
    for p in pages_of(pool, root)? {
        if let Cells::Inner(kids, right) = cells_of(pool, p)? {
            let kids: Vec<u64> = kids.iter().map(|c| c.0).chain([right]).collect();
            if let Some(i) = kids.iter().position(|kid| *kid == x) {
                return Ok(i.checked_sub(1).map(|i| kids[i]));
            }
        }
    }
    Err(invalid("no page names it"))
}

/// Merge page `x` away: delete the keys under the page before it until that one
/// takes `x`'s entries and frees it. The keys deleted, and whether `x` went: the
/// first child of its parent does not, since no merge frees it.
pub fn merge_away(pool: &StdPool, root: u64, x: u64) -> Res<(Vec<Vec<u8>>, bool)> {
    let Some(left) = before(pool, root, x)? else {
        return Ok((Vec::new(), false));
    };
    let tree = BTree::at(pool, root);
    let mut keys = Vec::new();
    // A pack that moves entries instead makes `x` smaller, and the next fits.
    for _ in 0..4 {
        for k in under(pool, left)? {
            if !pages_of(pool, root)?.contains(&x) {
                break;
            }
            tree.delete(&k)?;
            keys.push(k);
        }
    }
    if pages_of(pool, root)?.contains(&x) {
        return Ok((keys, false));
    }
    chill(pool)?;
    if pool.frame_of(PageKey::Lpid(x))?.is_some() || !pool.entry_of(x)?.is_null() {
        return Err(invalid("a page that was merged away is there"));
    }
    Ok((keys, true))
}
