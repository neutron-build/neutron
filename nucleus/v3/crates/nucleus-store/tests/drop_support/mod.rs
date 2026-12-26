//! What the drop's tests share (cards A-7b-C, A-7b-D and A-5-OWNER): the model
//! that judges it, trees of a given shape under a directory entry, and the tests'
//! own reading of an overflow chain by S-STORE §6.7 and §7.3.
//!
//! The model is one sentence: the pages in use are the directory's, those of
//! the `live` trees and those a walk has not freed yet, each reached once from
//! the directory's root, the pages of overflow chains with the entries that name
//! them. [`whole`] reads that off the pages' own bytes, from the pool or from an
//! image, and asks nothing of the store's own walks.

#![allow(dead_code)]
// Each test binary uses a part.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use nucleus_env::File;
use nucleus_store::btree::{BTree, Directory, TreeKind};
use nucleus_store::buf::{Hold, PageKey, PinOutcome, Pool};
use nucleus_store::entry::{self, Tag};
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
    /// The entries, a value in a chain as if it stood in the leaf.
    pub entries: Entries,
    /// The pages of its chains, by the key of the entry that names each; `pages`
    /// has them too.
    pub chains: Vec<(Vec<u8>, Vec<u64>)>,
}

/// Everything the directory at one root leads to.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Whole {
    pub trees: BTreeMap<u64, Seen>,
    /// Every page reached, the directory's own among them.
    pub pages: Pages,
}

/// Eight bytes at `at`, little-endian.
pub fn word(b: &[u8], at: usize) -> Result<u64, StoreError> {
    let w = b.get(at..).and_then(|b| b.first_chunk());
    Ok(u64::from_le_bytes(
        *w.ok_or_else(|| invalid("a short page"))?,
    ))
}

/// Four bytes at `at`, little-endian.
fn half(b: &[u8], at: usize) -> Result<u32, StoreError> {
    let w = b.get(at..).and_then(|b| b.first_chunk());
    Ok(u32::from_le_bytes(
        *w.ok_or_else(|| invalid("a short page"))?,
    ))
}

/// The CRC32C of `bytes`, by the tests' own table.
pub fn crc32c(bytes: &[u8]) -> u32 {
    static TABLE: OnceLock<Vec<u32>> = OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let by_bit = |c: u32, _| (c >> 1) ^ (0x82F6_3B78 * (c & 1));
        (0..256).map(|b| (0..8).fold(b, by_bit)).collect()
    });
    !bytes
        .iter()
        .fold(!0, |c: u32, b| table[usize::from(c as u8 ^ b)] ^ (c >> 8))
}

/// Where an overflow page's fields and its payload are (§3.1, §6.7).
pub const NEXT: usize = 24;
pub const INDEX: usize = 32;
pub const USED: usize = 36;
pub const OWNER: usize = 40;
pub const CHECK: usize = 48;
pub const DATA: usize = 52;

/// What an entry value says of its chain (§7.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Named {
    /// The tag the value would have in the leaf, 0, 2 or 6, and the provisional
    /// header of a 6.
    pub head: Vec<u8>,
    pub len: u64,
    pub first: u64,
    pub check: u32,
}

impl Named {
    /// `None` for a value that names no chain.
    pub fn of(v: &[u8]) -> Result<Option<Named>, StoreError> {
        let (head, r) = match v {
            [4, r @ ..] if r.len() == 20 => (vec![0], r),
            [5, r @ ..] if r.len() == 20 => (vec![2], r),
            [8, r @ ..] if r.len() == 41 => ([&[6], &r[..21]].concat(), &r[21..]),
            [4 | 5 | 8, ..] => return Err(invalid("a reference of another length")),
            _ => return Ok(None),
        };
        let (len, first, check) = (word(r, 0)?, word(r, 8)?, half(r, 16)?);
        Ok(Some(Named {
            head,
            len,
            first,
            check,
        }))
    }

    /// §6.7's walk by the pages' bytes, each page compared with what the entry
    /// says and nothing summed: the pages it accepts in order and their data, and
    /// whether it reaches the end.
    pub fn walk(&self, bytes: &impl Fn(u64) -> Option<Vec<u8>>) -> (Vec<u64>, Vec<u8>, bool) {
        let (mut pages, mut data, mut x) = (Vec::new(), Vec::new(), self.first);
        while (data.len() as u64) < self.len {
            let index = pages.len() as u32;
            let part = bytes(x).and_then(|b| {
                let h = page::read_header(&b).ok()?;
                let room = b.len() - DATA;
                let due = usize::try_from(self.len).map_or(room, |n| room.min(n - data.len()));
                let next = word(&b, NEXT).ok()?;
                let ends = data.len() as u64 + due as u64 == self.len;
                let fits = self.len.div_ceil(room as u64) <= u64::from(u32::MAX)
                    && h.kind == page::Kind::Overflow
                    && h.id == x
                    && half(&b, INDEX).ok()? == index
                    && half(&b, USED).ok()? as usize == due
                    && (next == 0) == ends
                    && word(&b, OWNER).ok()? == self.first
                    && half(&b, CHECK).ok()? == self.check;
                fits.then(|| (next, b[DATA..DATA + due].to_vec()))
            });
            let Some((next, part)) = part else {
                return (pages, data, false);
            };
            pages.push(x);
            data.extend(part);
            x = next;
        }
        (pages, data, self.len > 0)
    }
}

/// The pages of a chain in order, and the value as it would stand in the leaf.
type Chained = (Vec<u64>, Vec<u8>);

/// The chain that the entry value `v` names, by S-STORE §6.7 "Format" and §7.3.
/// `None` if `v` names none.
fn chain(
    v: &[u8],
    bytes: &impl Fn(u64) -> Result<Vec<u8>, StoreError>,
) -> Result<Option<Chained>, StoreError> {
    let Some(named) = Named::of(v)? else {
        return Ok(None);
    };
    let (pages, data, whole) = named.walk(&|x| bytes(x).ok());
    if !whole {
        return Err(invalid(&format!("{named:?} ends after {pages:?}")));
    }
    if crc32c(&data) != named.check {
        return Err(invalid(&format!("the bytes of {named:?} are others")));
    }
    Ok(Some((pages, [named.head, data].concat())))
}

/// What is below `root`, in key order, the values of its chains with it if it is no
/// directory; `all` takes the pages too and refuses one it has.
fn below(
    root: u64,
    directory: bool,
    bytes: &impl Fn(u64) -> Result<Vec<u8>, StoreError>,
    all: &mut Pages,
) -> Result<Seen, StoreError> {
    let (mut pages, mut entries, mut todo) = (Pages::new(), Vec::new(), vec![root]);
    while let Some(x) = todo.pop() {
        if !all.insert(x) {
            return Err(invalid(&format!("page {x} is reached twice")));
        }
        pages.insert(x);
        match cells_in(&bytes(x)?)? {
            Cells::Leaf(leaf) => entries.extend(leaf),
            Cells::Inner(children, right) => {
                todo.push(right);
                todo.extend(children.iter().rev().map(|c| c.0));
            }
        }
    }
    let mut chains = Vec::new();
    for (key, value) in entries.iter_mut().filter(|_| !directory) {
        if let Some((own, whole)) = chain(value, bytes)? {
            for x in &own {
                if !all.insert(*x) {
                    return Err(invalid(&format!("chain page {x} is reached twice")));
                }
                pages.insert(*x);
            }
            chains.push((key.clone(), own));
            *value = whole;
        }
    }
    Ok(Seen {
        root,
        state: 0,
        pages,
        entries,
        chains,
    })
}

/// What the directory at `dir_root` leads to, by the pages' bytes as `bytes` gives
/// them.
pub fn whole(
    dir_root: u64,
    bytes: impl Fn(u64) -> Result<Vec<u8>, StoreError>,
) -> Result<Whole, StoreError> {
    let mut out = Whole::default();
    for (k, v) in below(dir_root, true, &bytes, &mut out.pages)?.entries {
        let id = <[u8; 8]>::try_from(&k[..]).map_err(|_| invalid("a directory key"))?;
        let v = <[u8; 10]>::try_from(&v[..]).map_err(|_| invalid("a directory value"))?;
        let [root @ .., _kind, state] = v;
        let root = u64::from_le_bytes(root);
        let seen = Seen {
            state,
            ..below(root, false, &bytes, &mut out.pages)?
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

/// The bytes of page `x`, read through the pool.
fn read<H: File, P: Primitives>(pool: &Pool<H, P>, x: u64) -> Result<Vec<u8>, StoreError> {
    match pool.pin_page(PageKey::Lpid(x), &Hold::nothing())? {
        PinOutcome::Pinned(p) => Ok(p.latch_shared()?.to_vec()),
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

/// The data of user key `u`'s long value of `len` bytes.
pub fn long(u: u64, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (u as usize * 31 + i % 251) as u8)
        .collect()
}

/// The entry that holds `data` as user key `u`'s long value, the tag by turns 0, 2
/// and 6, whose chains have the tags 4, 5 and 8 (§7.3).
pub fn long_entry(u: u64, data: &[u8]) -> Result<(Vec<u8>, Vec<u8>), StoreError> {
    Ok(match u % 3 {
        1 => (ek(u, 4), live(data)?),
        2 => (ek(u, 4), entry::encode_value(Tag::LiveKeyChanged, data)?),
        _ => {
            let body = [&[0x11; entry::PROV_HEAD], data].concat();
            (ek(u, u64::MAX), entry::encode_value(Tag::ProvLive, &body)?)
        }
    })
}

/// Give each user key of `keys` a long value of `len` bytes beside its entry, in
/// the same leaf: a cell with a reference and a chain.
pub fn lengthen<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    root: u64,
    keys: &[u64],
    len: usize,
) -> Result<(), StoreError> {
    for u in keys {
        let (key, value) = long_entry(*u, &long(*u, len))?;
        BTree::at(pool, root).insert(&key, &value, 0)?;
    }
    Ok(())
}

/// `inner` pages of one child each, one above the other, over `below`.
pub fn thin(inner: usize, below: Shape) -> Shape {
    (0..inner).fold(below, |s, _| Shape::inner(Vec::new(), s))
}
