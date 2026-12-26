//! What the drop's tests share (card A-7b-C): the model that judges it, and
//! trees of a given shape under a directory entry.
//!
//! The model is one sentence: the pages in use are the directory's, those of
//! the `live` trees and those a walk has not freed yet, each reached once from
//! the directory's root. [`whole`] reads that off the pages' own bytes, from the
//! pool or from an image, and asks nothing of the store's own walks.

#![allow(dead_code)]
// Each test binary uses a part.

use std::collections::{BTreeMap, BTreeSet};

use nucleus_env::File;
use nucleus_store::btree::{Directory, TreeKind};
use nucleus_store::buf::{Hold, PageKey, PinOutcome, Pool};
use nucleus_store::page::{self, PageKind};
use nucleus_store::sync::Primitives;
use nucleus_store::{PageId, StoreError};

use crate::btree_support::{Shape, ek, live};
use crate::btree_wb_support::{Cells, build, cells_in, invalid, rewrite};
use crate::wb_support::WbFile;

/// A set of LPIDs.
pub type Pages = BTreeSet<u64>;

/// A tree's entries, in order.
pub type Entries = Vec<(Vec<u8>, Vec<u8>)>;

/// The map's fanout.
pub const FANOUT: u64 = 4;

/// The states' bytes (§6.8).
pub const LIVE: u8 = 1;
pub const DROPPING: u8 = 2;

/// One tree as the pages show it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen {
    pub root: u64,
    pub state: u8,
    pub pages: Pages,
    pub entries: Entries,
}

/// Everything the directory at one root leads to.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Whole {
    pub trees: BTreeMap<u64, Seen>,
    /// Every page reached, the directory's own among them.
    pub pages: Pages,
}

/// The pages and entries below `root`, in key order; `all` takes the pages too
/// and refuses one it has.
fn below(
    root: u64,
    cells: &impl Fn(u64) -> Result<Cells, StoreError>,
    all: &mut Pages,
) -> Result<(Pages, Entries), StoreError> {
    let (mut pages, mut entries, mut todo) = (Pages::new(), Vec::new(), vec![root]);
    while let Some(x) = todo.pop() {
        if !all.insert(x) {
            return Err(invalid(&format!("page {x} is reached twice")));
        }
        pages.insert(x);
        match cells(x)? {
            Cells::Leaf(leaf) => entries.extend(leaf),
            Cells::Inner(children, right) => {
                todo.push(right);
                todo.extend(children.iter().rev().map(|c| c.0));
            }
        }
    }
    Ok((pages, entries))
}

/// What the directory at `dir_root` leads to, page by page as `cells` gives
/// them.
pub fn whole(
    dir_root: u64,
    cells: impl Fn(u64) -> Result<Cells, StoreError>,
) -> Result<Whole, StoreError> {
    let mut out = Whole::default();
    let (_, entries) = below(dir_root, &cells, &mut out.pages)?;
    for (k, v) in entries {
        let id = <[u8; 8]>::try_from(&k[..]).map_err(|_| invalid("a directory key"))?;
        let v = <[u8; 10]>::try_from(&v[..]).map_err(|_| invalid("a directory value"))?;
        let [root @ .., _kind, state] = v;
        let root = u64::from_le_bytes(root);
        let (pages, entries) = below(root, &cells, &mut out.pages)?;
        let seen = Seen {
            root,
            state,
            pages,
            entries,
        };
        out.trees.insert(u64::from_be_bytes(id), seen);
    }
    Ok(out)
}

/// The LPIDs in use.
pub fn used<H: File, P: Primitives>(pool: &Pool<H, P>) -> Result<Pages, StoreError> {
    let mut used = Pages::new();
    for x in 1..pool.lpid_stats()?.next_lpid {
        if !pool.lpid_is_free(x)? {
            used.insert(x);
        }
    }
    Ok(used)
}

/// The cells of page `x`, read through the pool.
fn read<H: File, P: Primitives>(pool: &Pool<H, P>, x: u64) -> Result<Cells, StoreError> {
    match pool.pin_page(PageKey::Lpid(x), &Hold::nothing())? {
        PinOutcome::Pinned(p) => cells_in(&p.latch_shared()?),
        PinOutcome::Unmapped => Err(invalid(&format!("page {x} is not mapped"))),
    }
}

/// The model on a quiet pool: the LPIDs in use are those the directory leads
/// to, and the root table says what the directory's pages say.
pub fn exact<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    dir: &Directory<P>,
) -> Result<Whole, StoreError> {
    let got = whole(dir.root(), |x| read(pool, x))?;
    let used = used(pool)?;
    if used != got.pages {
        return Err(invalid(&format!(
            "in use {used:?}, reached {:?}",
            got.pages
        )));
    }
    let table = dir.trees()?;
    let table: Vec<_> = table
        .iter()
        .map(|(id, n)| (*id, n.root, n.state as u8))
        .collect();
    let pages: Vec<_> = got
        .trees
        .iter()
        .map(|(id, t)| (*id, t.root, t.state))
        .collect();
    if table != pages {
        return Err(invalid(&format!("table {table:?}, directory {pages:?}")));
    }
    Ok(got)
}

/// Make tree `id`; its root's LPID.
pub fn make<P: Primitives>(
    pool: &Pool<WbFile, P>,
    dir: &Directory<P>,
    id: u64,
) -> Result<u64, StoreError> {
    dir.create_tree(pool, id, TreeKind::Relation)?;
    let name = dir.tree(id)?.and_then(|t| t.name());
    Ok(name
        .ok_or_else(|| invalid("a tree just made is gone"))?
        .root)
}

/// Give the empty root `root` the content of `shape`, its children made anew.
pub fn plant<P: Primitives>(
    pool: &Pool<WbFile, P>,
    root: u64,
    shape: &Shape,
) -> Result<(), StoreError> {
    match shape {
        Shape::Leaf(cells) => rewrite(pool, root, |g| {
            for (i, c) in cells.iter().enumerate() {
                if !page::leaf_insert(g, i, &c.key, &c.value)? {
                    return Err(invalid("the shape's leaf does not fit"));
                }
            }
            Ok(())
        }),
        Shape::Inner(children, right) => {
            let mut list = Vec::new();
            for (child, sep) in children {
                list.push((PageId(build(pool, child)?), sep.clone()));
            }
            let right = PageId(build(pool, right)?);
            rewrite(pool, root, |g| {
                page::init_body(g, PageKind::Inner)?;
                if !page::inner_rebuild(g, &list, right)? {
                    return Err(invalid("the shape's inner page does not fit"));
                }
                Ok(())
            })
        }
    }
}

/// A leaf of `n` entries, whose user keys go on from `next`, as `root_ops`
/// knows them.
pub fn leaf(next: &mut u64, n: u64) -> Result<Shape, StoreError> {
    let mut cells = Vec::new();
    for _ in 0..n {
        let (key, value) = (ek(*next, 5), live(&[1; 9])?);
        cells.push(crate::btree_support::Cell { key, value });
        *next += 1;
    }
    Ok(Shape::leaf(cells))
}

/// A tree of `levels` levels, each inner page over `width` pages, two entries a
/// leaf.
pub fn even(next: &mut u64, levels: u32, width: usize) -> Result<Shape, StoreError> {
    if levels == 1 {
        return leaf(next, 2);
    }
    let children: Result<Vec<Shape>, StoreError> =
        (0..width).map(|_| even(next, levels - 1, width)).collect();
    crate::btree_support::over(children?)
}

/// `inner` pages of one child each, one above the other, over `below`.
pub fn thin(inner: usize, below: Shape) -> Shape {
    (0..inner).fold(below, |s, _| Shape::inner(Vec::new(), s))
}
