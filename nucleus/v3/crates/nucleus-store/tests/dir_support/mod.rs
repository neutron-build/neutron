//! What the directory's tests share (card A-7b-B): a store with a directory, a
//! directory that is one entry short of a split, and the readers that judge
//! it: the directory's pages by their cells, an image's by its bytes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nucleus_store::StoreError;
use nucleus_store::btree::{Directory, RootName};
use nucleus_store::buf::{ImageMapRoot, Pool};
use nucleus_store::page::{self, Kind};
use nucleus_store::sync::Primitives;

use super::btree_wb_support::{
    Cells, cells_in, cells_of, fresh_page, geometry, inner_with_free, invalid, rewrite,
    s2_tree_pages, usable,
};
use super::wb_support::WbFile;

/// The map's fanout: a MapLeaf for each four LPIDs, so allocations meet
/// MapLeafs that are not made.
pub const FANOUT: u64 = 4;

/// An id whose first byte is not zero, above every separator
/// `inner_with_free` makes.
pub const BASE: u64 = 1 << 56;

/// A directory as a test expects it, by tree id.
pub type Model = BTreeMap<u64, RootName>;

/// An entry's bytes as §6.8 says them, written here and not by the store.
pub fn entry(root: u64, kind: u8, state: u8) -> Vec<u8> {
    let mut v = root.to_le_bytes().to_vec();
    v.extend([kind, state]);
    v
}

/// How a directory starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// Empty, as a new file's.
    Empty,
    /// One leaf that takes no further entry: the next splits a leaf root.
    FullLeaf,
    /// Two levels, the right-most leaf and the root full: the next entry above
    /// [`BASE`] splits the leaf and the inner root.
    FullRoot,
}

/// Whether tree `id` is one that [`directory`] put in.
pub fn filler(id: u64) -> bool {
    id > BASE && (id - BASE).is_multiple_of(10)
}

/// How many entries fill a directory leaf.
pub fn leaf_full() -> Result<usize, StoreError> {
    Ok(usable() / page::leaf_cell_cost(8, 10)?)
}

/// A directory that starts as `start`, opened from its pages, its trees' ids
/// `BASE + 10, BASE + 20, …`, and its model. Those trees share one root page:
/// no test uses them, and the harness makes a store for each execution.
pub fn directory<P: Primitives>(
    pool: &Pool<WbFile, P>,
    start: Start,
) -> Result<(Directory<P>, Model), StoreError> {
    if start == Start::Empty {
        let dir = Directory::create(pool)?;
        return Ok((dir, Model::new()));
    }
    let leaf = fresh_page(pool)?;
    let shared = fresh_page(pool)?;
    let ids: Vec<u64> = (1..=leaf_full()? as u64).map(|i| BASE + 10 * i).collect();
    rewrite(pool, leaf, |g| {
        for (i, id) in ids.iter().enumerate() {
            if !page::leaf_insert(g, i, &id.to_be_bytes(), &entry(shared, 2, 1))? {
                return Err(invalid("the full leaf is not that full"));
            }
        }
        Ok(())
    })?;
    let root = if start == Start::FullLeaf {
        leaf
    } else {
        let mut left = Vec::new();
        for _ in 0..16 {
            left.push(fresh_page(pool)?);
        }
        inner_with_free(pool, &left, leaf, 0, &[0x00])?
    };
    let dir = Directory::open(pool, root, &mut || Ok(()))?;
    let model = dir.trees()?.into_iter().collect();
    Ok((dir, model))
}

/// A directory's entries as raw values by tree id.
pub type Raw = BTreeMap<u64, Vec<u8>>;

/// The directory below `root` as `cells` gives its pages: its entries' raw
/// values by id, and its pages.
pub fn raw(
    root: u64,
    cells: impl Fn(u64) -> Result<Cells, StoreError>,
) -> Result<(Raw, BTreeSet<u64>), StoreError> {
    let (mut entries, mut pages, mut todo) = (BTreeMap::new(), BTreeSet::new(), vec![root]);
    while let Some(x) = todo.pop() {
        if !pages.insert(x) {
            return Err(invalid(&format!("the directory reaches {x} twice")));
        }
        match cells(x)? {
            Cells::Leaf(leaf) => {
                for (k, v) in leaf {
                    let k = <[u8; 8]>::try_from(k.as_slice()).map_err(|_| invalid("a key"))?;
                    entries.insert(u64::from_be_bytes(k), v);
                }
            }
            Cells::Inner(children, right) => {
                todo.extend(children.iter().map(|c| c.0));
                todo.push(right);
            }
        }
    }
    Ok((entries, pages))
}

/// A model's entries as raw values.
fn raw_of(model: &Model) -> Raw {
    let raw = |n: &RootName| entry(n.root, n.kind as u8, n.state as u8);
    model.iter().map(|(id, n)| (*id, raw(n))).collect()
}

/// The whole check of a quiet store: the table, the pages' own bytes and an
/// open from them agree with `model`, and the LPIDs in use are the directory's
/// pages and the roots, each once.
pub fn agrees<P: Primitives>(
    pool: &Pool<WbFile, P>,
    dir: &Directory<P>,
    model: &Model,
) -> Result<(), StoreError> {
    let want: Vec<(u64, RootName)> = model.iter().map(|(id, n)| (*id, *n)).collect();
    let (entries, mut lpids) = raw(dir.root(), |x| cells_of(pool, x))?;
    let mut charged = 0;
    let opened = Directory::open(pool, dir.root(), &mut || {
        charged += 1;
        Ok(())
    })?;
    if dir.trees()? != want || opened.trees()? != want || entries != raw_of(model) {
        return Err(invalid(&format!(
            "table {:?}, opened {:?}, pages {entries:?}, expected {want:?}",
            dir.trees()?,
            opened.trees()?
        )));
    }
    if charged != want.len() {
        return Err(invalid(&format!(
            "{charged} charges for {} trees",
            want.len()
        )));
    }
    for (id, name) in &want {
        if !lpids.insert(name.root) && !filler(*id) {
            return Err(invalid(&format!("tree {id}'s root is another page too")));
        }
    }
    let next = pool.lpid_stats()?.next_lpid;
    for x in 1..next {
        if pool.lpid_is_free(x)? == lpids.contains(&x) {
            return Err(invalid(&format!("LPID {x} is leaked or free in use")));
        }
    }
    Ok(())
}

/// The directory in an image, read from the file and not through the pool
/// (S2). It must be whole: the image maps the directory's pages and the roots
/// its entries name, each an empty leaf, and nothing else.
pub fn image<P: Primitives>(
    file: &Arc<WbFile>,
    dir: &Directory<P>,
    at: ImageMapRoot,
) -> Result<Raw, StoreError> {
    let geom = geometry(FANOUT)?;
    let pages = s2_tree_pages(file, at, &geom).map_err(|e| invalid(&e))?;
    let page = |x: u64| {
        let bytes = pages.get(&x);
        bytes.ok_or_else(|| invalid(&format!("image {} does not map {x}", at.image)))
    };
    let (entries, mut lpids) = raw(dir.root(), |x| cells_in(page(x)?))?;
    for (id, value) in &entries {
        let root = value.first_chunk().map(|b| u64::from_le_bytes(*b));
        let root = root.ok_or_else(|| invalid("a short entry"))?;
        let bytes = page(root)?;
        if page::read_header(bytes)?.kind != Kind::Leaf || page::header(bytes)?.nslots != 0 {
            return Err(invalid(&format!(
                "tree {id}'s root {root} is no empty leaf"
            )));
        }
        lpids.insert(root);
    }
    if !pages.keys().eq(lpids.iter()) {
        return Err(invalid(&format!(
            "image {} maps {:?}, its directory reaches {lpids:?}",
            at.image,
            pages.keys()
        )));
    }
    Ok(entries)
}
