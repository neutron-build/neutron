//! What an open makes of a disk, written from S-STORE (§2.2, §3.3, §4, §12.5,
//! §14 steps 1 to 3): the meta it opens, the tree its image holds, and the
//! commits the WAL gives after it.

use std::collections::{BTreeMap, BTreeSet};

use nucleus_env::{Env, EnvError, File, MemEnv, OpenMode};
use nucleus_store::ckpt::PAGE_FILE;
use nucleus_store::freeset::read_free_set;
use nucleus_store::map::{self, MapGeometry, Radix};
use nucleus_store::meta::{
    self, Meta, MetaCopy, REPLICA_BLOCK_LEN, REPLICA_OFFSETS, Ref, decode_meta,
};
use nucleus_store::open::{Block, HeaderBlocks, OpenDecision, locate_page_size, select_meta};
use nucleus_store::page;
use nucleus_store::wal::segment::WalDir;
use nucleus_store::wal::walk::{WalkStart, walk};

use super::disk::Files;
use super::said;

/// A tree's entries.
pub type Tree = BTreeMap<Vec<u8>, Vec<u8>>;

/// The meta an open selects in `files`, with the previous one.
pub fn select(files: &Files) -> Result<(Meta, Option<Meta>), String> {
    let page = files.get(PAGE_FILE).ok_or("no page file")?;
    let at = |off: usize, len: usize| {
        page.get(off..off + len)
            .map_or(Block::Unreadable, Block::Read)
    };
    let page0 = at(0, REPLICA_BLOCK_LEN);
    let replicas = REPLICA_OFFSETS.map(|o| at(o as usize, REPLICA_BLOCK_LEN));
    let slots = locate_page_size(&page0, &replicas).map(|ps| {
        let ps = ps as usize;
        [at(ps, ps), at(2 * ps, ps)]
    });
    match select_meta(&HeaderBlocks {
        page0,
        replicas,
        slots,
    }) {
        OpenDecision::Open(s) => Ok((s.newest, s.previous)),
        other => Err(said(other)),
    }
}

/// Meta `k`'s two copies as they lie on the disk: each decodes, at its place, to
/// the same meta, with its own index.
pub fn both_copies(files: &Files, k: u64) -> Result<Meta, String> {
    let page = files.get(PAGE_FILE).ok_or("no page file")?;
    let read = |off: u64| {
        let at = off as usize;
        let block = page.get(at..at + REPLICA_BLOCK_LEN).ok_or("no block")?;
        decode_meta(block).map_err(said)
    };
    let one = files_page_size(page)?;
    let (m, c) = read((1 + k % 2) * one)?;
    let (r, d) = read([1_048_576, 1_052_672][(k % 2) as usize])?;
    if m != r || m.ckpt_id != k || (c, d) != (MetaCopy::Primary, MetaCopy::Replica) {
        return Err(format!("the copies of meta {k}: {m:?} {c:?}, {r:?} {d:?}"));
    }
    Ok(m)
}

fn files_page_size(page: &[u8]) -> Result<u64, String> {
    let id = meta::decode_page0(page.get(..4096).ok_or("no page 0")?).map_err(said)?;
    Ok(u64::from(id.page_size))
}

/// A `File` over bytes, to read only.
pub struct Bytes<'a>(pub &'a [u8]);

impl File for Bytes<'_> {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        let from = self.0.get(off as usize..).unwrap_or_default();
        let n = from.len().min(buf.len());
        buf[..n].copy_from_slice(&from[..n]);
        Ok(n)
    }
    fn len(&self) -> Result<u64, EnvError> {
        Ok(self.0.len() as u64)
    }
    fn write_at(&self, _: u64, _: &[u8]) -> Result<(), EnvError> {
        unreachable!()
    }
    fn sync_data(&self) -> Result<(), EnvError> {
        unreachable!()
    }
    fn sync_all(&self) -> Result<(), EnvError> {
        unreachable!()
    }
    fn set_len(&self, _: u64) -> Result<(), EnvError> {
        unreachable!()
    }
    fn lock_exclusive(&self) -> Result<(), EnvError> {
        unreachable!()
    }
    fn lock_shared(&self) -> Result<(), EnvError> {
        unreachable!()
    }
    fn unlock(&self) -> Result<(), EnvError> {
        unreachable!()
    }
}

/// An image read whole.
pub struct Image {
    /// Its tree's entries.
    pub tree: Tree,
    /// How many pages that tree has.
    pub tree_pages: usize,
    /// Every slot it names, FreeSet pages included.
    pub slots: BTreeSet<u64>,
    /// The bytes of every page it maps, by LPID.
    pub pages: BTreeMap<u64, Vec<u8>>,
}

/// What the tree at `dir_root` is to [`read_image`].
#[derive(Clone, Copy, PartialEq)]
enum Is {
    /// A tree by itself.
    Tree,
    /// The directory, over new trees.
    OfNew,
    /// The directory, over any trees.
    OfAny,
}

/// Read the image `m` names: every map page and every page the map names passes
/// §3.3's checks; the tree at `dir_root` is whole and holds every mapped page;
/// the free set is exact (I-FREE-EXACT).
pub fn image(files: &Files, m: &Meta, fanout: u64) -> Result<Image, String> {
    read_image(files, m, fanout, Is::Tree)
}

/// As [`image`], where the tree at `dir_root` is the directory (§6.8) and every
/// tree in it is new: each entry's root is mapped, an empty leaf and named once.
pub fn directory(files: &Files, m: &Meta, fanout: u64) -> Result<Image, String> {
    read_image(files, m, fanout, Is::OfNew)
}

/// As [`directory`], where the trees have pages: every page the image maps is the
/// directory's or one of its trees', reached once, a chain's pages by the entry that
/// names it (cards A-7b-C and A-7b-D).
pub fn trees(files: &Files, m: &Meta, fanout: u64) -> Result<Image, String> {
    read_image(files, m, fanout, Is::OfAny)
}

fn read_image(files: &Files, m: &Meta, fanout: u64, is: Is) -> Result<Image, String> {
    let file = files.get(PAGE_FILE).ok_or("no page file")?;
    let ps = m.identity.page_size as usize;
    let geom = MapGeometry::with_fanout(ps, fanout).map_err(said)?;
    let mut slots = BTreeSet::new();
    let mut page_at = |r: Ref, id: u64| -> Result<&[u8], String> {
        let at = r.slot as usize * ps;
        let bytes = file.get(at..at + ps).ok_or("a page past the file")?;
        page::verify(bytes, &r, id).map_err(|e| format!("slot {}: {e:?}", r.slot))?;
        if !slots.insert(r.slot) {
            return Err(format!("slot {} is named twice", r.slot));
        }
        Ok(bytes)
    };
    // The map.
    let mut lpids = BTreeMap::new();
    let mut todo = vec![(m.map_level, 0u64, m.map_root)];
    while let Some((level, index, r)) = todo.pop() {
        let id = map::position_id(Radix::Map, level, index).map_err(said)?;
        let bytes = page_at(r, id)?;
        map::check_map_page(bytes, &geom, level, index).map_err(said)?;
        for c in 0..fanout {
            let child = map::map_ref(bytes, &geom, c).map_err(said)?;
            if child.is_null() {
                continue;
            }
            if level == 0 {
                lpids.insert(index * fanout + c, child);
            } else {
                todo.push((level - 1, index * fanout + c, child));
            }
        }
    }
    let lpids_all = lpids.clone();
    // The tree.
    let mut tree = Tree::new();
    let mapped: BTreeSet<u64> = lpids.keys().copied().collect();
    let (mut todo, mut roots, mut tree_pages) = (vec![m.dir_root], Vec::new(), 0);
    while let Some(x) = todo.pop() {
        let r = lpids
            .remove(&x)
            .ok_or_else(|| format!("page {x} is unmapped, or reached twice"))?;
        tree_pages += 1;
        let bytes = page_at(r, x)?;
        let h = page::header(bytes).map_err(said)?;
        if h.kind == page::PageKind::Leaf {
            for i in 0..h.nslots {
                let (k, v) = page::leaf_cell(bytes, i).map_err(said)?;
                if is != Is::Tree {
                    let root = v.first_chunk().ok_or("an entry with no root")?;
                    roots.push(u64::from_le_bytes(*root));
                }
                if tree.insert(k.to_vec(), v.to_vec()).is_some() {
                    return Err("a key lies in two leaves".into());
                }
            }
        } else {
            for i in 0..h.nslots {
                todo.push(page::inner_cell(bytes, i).map_err(said)?.0.0);
            }
            todo.push(h.right_child.0);
        }
    }
    let mut pages = BTreeMap::new();
    for (x, r) in &lpids_all {
        let at = r.slot as usize * ps;
        pages.insert(
            *x,
            file.get(at..at + ps)
                .ok_or("a page past the file")?
                .to_vec(),
        );
    }
    while let Some(x) = roots.pop() {
        let r = lpids
            .remove(&x)
            .ok_or_else(|| format!("root {x} is unmapped, or reached twice"))?;
        let h = page::header(page_at(r, x)?).map_err(said)?;
        if is == Is::OfAny {
            if h.kind == page::PageKind::Inner {
                let bytes = pages.get(&x).ok_or("a page not kept")?;
                for i in 0..h.nslots {
                    roots.push(page::inner_cell(bytes, i).map_err(said)?.0.0);
                }
                roots.push(h.right_child.0);
            } else {
                let bytes = pages.get(&x).ok_or("a page not kept")?;
                for i in 0..h.nslots {
                    let (_, v) = page::leaf_cell(bytes, i).map_err(said)?;
                    // Tags 4, 5 and 8 end with the value's length, its chain's first
                    // page and its check (§7.3); each page has the next one's LPID, and
                    // that first page and that check again (§6.7).
                    let named = match v {
                        [4 | 5 | 8, .., _] => v.last_chunk::<12>(),
                        _ => None,
                    };
                    let mut next = named.and_then(|r| r.first_chunk());
                    while let Some(y) = next.map(|n| u64::from_le_bytes(*n)).filter(|y| *y != 0) {
                        let r = lpids.remove(&y).ok_or_else(|| {
                            format!("chain page {y} is unmapped, or reached twice")
                        })?;
                        let bytes = page_at(r, y)?;
                        if bytes.get(40..52) != named.map(|r| &r[..]) {
                            return Err(format!("chain page {y} is another value's"));
                        }
                        next = bytes.get(24..).and_then(|b| b.first_chunk());
                    }
                }
            }
            continue;
        }
        if h.kind != page::PageKind::Leaf || h.nslots != 0 {
            return Err(format!("root {x} is no empty leaf"));
        }
    }
    if !lpids.is_empty() {
        return Err(format!("pages no tree reaches: {:?}", lpids.keys()));
    }
    // The free set.
    let free = read_free_set(
        &Bytes(file),
        m.identity.page_size,
        &geom,
        m.free_root,
        m.slot_count,
        m.next_lpid,
    )
    .map_err(said)?;
    for s in free.pages() {
        if !slots.insert(*s) {
            return Err(format!("slot {s} is named twice"));
        }
    }
    let reserved = meta::reserved_slots(m.identity.page_size).map_err(said)?;
    for s in 3..m.slot_count {
        let want = !slots.contains(&s) && !reserved.contains(&s);
        if free.slot_free(s) != want {
            return Err(format!("slot {s} is free: {}", free.slot_free(s)));
        }
    }
    for x in 1..m.next_lpid {
        if free.lpid_free(x) == mapped.contains(&x) {
            return Err(format!("LPID {x} is free: {}", free.lpid_free(x)));
        }
    }
    Ok(Image {
        tree,
        tree_pages,
        slots,
        pages,
    })
}

/// The commits a walk from `m` accepts, in order, after the checks of §14 step
/// 3: the start segment is there, and the walk reaches `wal_ckpt_end`.
pub fn commits(files: &Files, m: &Meta) -> Result<Vec<u64>, String> {
    let env = MemEnv::new(1);
    // The directory that the file's own identity names, and no other.
    let dir = WalDir::of(&m.identity);
    env.create_dir(&dir.path()).map_err(said)?;
    let of = format!("{}/", dir.path());
    for (name, bytes) in files.iter().filter(|(n, _)| n.starts_with(&of)) {
        let f = env.open(name, OpenMode::CreateNew).map_err(said)?;
        f.write_at(0, bytes).map_err(said)?;
    }
    let mut seen = Vec::new();
    let size = u64::from(m.identity.wal_seg_size);
    let w = walk(&env, dir, size, &WalkStart::from_meta(m), &mut |a| {
        if a.frame.commit_ts != 0 {
            seen.push(a.frame.commit_ts);
        }
        Ok(())
    })
    .map_err(said)?;
    match w.valid_end() {
        Some(end) if end >= m.wal_ckpt_end => Ok(seen),
        _ => Err(format!(
            "the walk from {} ended with {:?}, below wal_ckpt_end {}",
            m.wal_start_lsn, w.end, m.wal_ckpt_end
        )),
    }
}
