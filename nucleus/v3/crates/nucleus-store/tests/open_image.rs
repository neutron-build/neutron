//! The pool of an opened file (card A-7d-A; S-STORE §14 step 2): what it takes
//! from the image, what it protects, and that the checkpoints after it leave the
//! images whole. `ckpt_support::judge`, written from the spec, says what each
//! image holds.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ckpt_support;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use ckpt_support::disk::{Crash, Files, Keep, LogEnv, Note, Op};
use ckpt_support::judge::{self, Image, Tree};
use ckpt_support::work::{BOOT, FANOUT, FRAMES, PS, Work, puts};
use ckpt_support::{in_parallel, lock, said};
use nucleus_env::{Env, EnvError, File, MemEnv, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::buf::{
    Hold, ImageKey, NotOpened, Opened, PageKey, PinOutcome, Pool, PoolConfig, Previous, SlotUse,
};
use nucleus_store::ckpt::{Checkpointer, CkptPoint, CommitSide, PAGE_FILE, WalCut};
use nucleus_store::entry::{Tag, encode_value, entry_key};
use nucleus_store::map::{self, MapGeometry};
use nucleus_store::meta::{Meta, Ref, reserved_slots};
use nucleus_store::page;
use nucleus_store::sync::StdPrimitives;

type MemFile = <MemEnv as Env>::File;
type ThePool = Pool<Disk, StdPrimitives>;

const CFG: PoolConfig = PoolConfig {
    frames: FRAMES,
    page_size: PS,
    callers: 1,
};

/// The page file, with slots whose reads fail.
struct Disk {
    file: MemFile,
    unreadable: Mutex<BTreeSet<u64>>,
    /// How many calls it had.
    calls: Mutex<u64>,
    /// How many of them asked for its length, and the one of these that fails.
    lens: Mutex<(u64, Option<u64>)>,
}

impl std::fmt::Debug for Disk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Disk")
    }
}

impl Disk {
    fn new(files: &Files) -> Arc<Disk> {
        let env = MemEnv::new(1);
        let file = env.open(PAGE_FILE, OpenMode::CreateNew).unwrap();
        file.write_at(0, &files[PAGE_FILE]).unwrap();
        Arc::new(Disk {
            file,
            unreadable: Mutex::default(),
            calls: Mutex::default(),
            lens: Mutex::default(),
        })
    }

    fn now(&self) -> Files {
        let mut bytes = vec![0; self.file.len().unwrap() as usize];
        assert_eq!(self.file.read_at(0, &mut bytes).unwrap(), bytes.len());
        Files::from([(PAGE_FILE.to_string(), bytes)])
    }
}

impl File for Disk {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        *lock(&self.calls) += 1;
        if lock(&self.unreadable).contains(&(off / u64::from(PS))) {
            return Err(EnvError::Io {
                op: "read_at",
                path: PAGE_FILE.into(),
                kind: std::io::ErrorKind::Other,
                detail: "unreadable".into(),
            });
        }
        self.file.read_at(off, buf)
    }
    fn write_at(&self, off: u64, buf: &[u8]) -> Result<(), EnvError> {
        self.file.write_at(off, buf)
    }
    fn sync_data(&self) -> Result<(), EnvError> {
        self.file.sync_data()
    }
    fn sync_all(&self) -> Result<(), EnvError> {
        self.file.sync_all()
    }
    fn set_len(&self, len: u64) -> Result<(), EnvError> {
        self.file.set_len(len)
    }
    fn len(&self) -> Result<u64, EnvError> {
        *lock(&self.calls) += 1;
        let mut lens = lock(&self.lens);
        lens.0 += 1;
        if lens.1 == Some(lens.0) {
            return Err(EnvError::Io {
                op: "len",
                path: PAGE_FILE.into(),
                kind: std::io::ErrorKind::Other,
                detail: "no length".into(),
            });
        }
        self.file.len()
    }
    fn lock_exclusive(&self) -> Result<(), EnvError> {
        self.file.lock_exclusive()
    }
    fn lock_shared(&self) -> Result<(), EnvError> {
        self.file.lock_shared()
    }
    fn unlock(&self) -> Result<(), EnvError> {
        self.file.unlock()
    }
}

/// The commit side of a store at rest: the opened meta's own values.
struct Rest(Meta);

impl CommitSide for Rest {
    fn applied(&self) -> Result<u64, StoreError> {
        Ok(self.0.t)
    }
    fn cut(&self, _: u64) -> Result<WalCut, StoreError> {
        Ok(WalCut {
            ckpt_end: self.0.wal_ckpt_end,
            ts_hi: self.0.ts_ckpt_hi,
            start: self.0.wal_start_lsn,
            start_prev: self.0.wal_start_prev,
            start_prev_crc: self.0.wal_start_prev_crc,
        })
    }
    fn make_durable(&self, cut: &WalCut) -> Result<u64, StoreError> {
        Ok(cut.ckpt_end)
    }
    fn recycle_below(&self, _: u64) -> Result<(), StoreError> {
        Ok(())
    }
}

/// Every disk a crash can leave at a point of a checkpoint, in a run of them:
/// with nothing of what was not synced, and with all of it.
fn crashes(ckpts: u64) -> Vec<Files> {
    let env = LogEnv::new(None);
    let to = env.clone();
    Work::run(&env, ckpts, Arc::new(move |n| to.note(n))).unwrap();
    let mut crash = Crash::default();
    let mut out = Vec::new();
    for op in env.ops() {
        crash.step(&op);
        if let Op::Note(Note::Created(_) | Note::Point(..) | Note::Returned(_)) = op {
            out.push(crash.files(Keep::None));
            out.push(crash.files(Keep::All));
        }
    }
    out
}

/// The last disk of a run.
fn last(ckpts: u64) -> Files {
    crashes(ckpts).pop().unwrap()
}

/// A larger file: the last disk of a run, opened, grown and closed by two
/// checkpoints. Its map has a root over two levels of MapInners.
fn grown(seed: u64) -> Files {
    let files = last(3);
    let (newest, previous) = judge::select(&files).unwrap();
    let disk = Disk::new(&files);
    let pool = Arc::new(open(&disk, &newest, previous.as_ref()).unwrap().pool);
    let ckpt = Checkpointer::new(Arc::clone(&pool), Rest(newest.clone()), &newest, BOOT);
    let tree = BTree::at(&pool, newest.dir_root);
    for round in 0..2 {
        for i in 0..150 {
            let user = (seed * 31 + round * 150 + i) * 7919 % 1009;
            let value = encode_value(Tag::Live, &[i as u8; 500]).unwrap();
            let key = entry_key(&user.to_be_bytes(), 500 + i);
            tree.insert(&key, &value, 0).unwrap();
        }
        ckpt.checkpoint().unwrap();
    }
    let files = disk.now();
    assert_eq!(judge::select(&files).unwrap().0.map_level, 3);
    files
}

fn geom() -> MapGeometry {
    MapGeometry::with_fanout(PS as usize, FANOUT).unwrap()
}

fn open(
    disk: &Arc<Disk>,
    newest: &Meta,
    previous: Option<&Meta>,
) -> Result<Opened<Disk, StdPrimitives>, Box<NotOpened>> {
    Pool::open_image(Arc::clone(disk), CFG, FANOUT, newest, previous)
}

/// The tree's entries, read through the pool.
fn entries(pool: &ThePool, root: u64) -> Result<Tree, String> {
    let tree = BTree::at(pool, root);
    tree.check()?;
    let mut out = Tree::new();
    let mut from = Vec::new();
    while let Some((k, v)) = tree.seek_ge(&from).map_err(said)? {
        from.clone_from(&k);
        from.push(0);
        out.insert(k, v);
    }
    Ok(out)
}

/// Write back and drop every page of the tree, with the map's leaves if `map`.
fn evict(pool: &ThePool, root: u64, map: bool) -> Result<(), String> {
    for x in BTree::at(pool, root).pages().map_err(said)? {
        let leaf = map.then_some(PageKey::MapLeaf(x / FANOUT));
        for key in [Some(PageKey::Lpid(x)), leaf].into_iter().flatten() {
            if let Some(f) = pool.frame_of(key).map_err(said)? {
                drop(pool.evict_frame(f, &Hold::nothing()).map_err(said)?);
            }
        }
    }
    Ok(())
}

/// Every home of the current map is in use and one page's, and no other slot is
/// in use but those in `images`. The pages are written back and their MapLeafs
/// resident or not.
fn homes(pool: &ThePool, images: &[&Image]) -> Result<(), String> {
    let mut held = BTreeSet::new();
    let next = pool.lpid_stats().map_err(said)?.next_lpid;
    let mut refs = Vec::new();
    for x in 1..next {
        if pool.leaf_parent_id(x / FANOUT).map_err(said)?.is_some() {
            refs.push(pool.entry_of(x).map_err(said)?);
            if x % FANOUT == FANOUT - 1 || x + 1 == next {
                refs.push(pool.latch_leaf_parent(x / FANOUT).map_err(said)?.leaf_ref());
            }
        }
    }
    for r in refs.into_iter().filter(|r| !r.is_null()) {
        let is = pool.slot_use(r.slot).map_err(said)?;
        // The open's home of a MapLeaf that changed since may be freed (§4.4).
        if is == SlotUse::Used && !held.insert(r.slot) {
            return Err(format!("home {r:?} is shared"));
        }
    }
    held.extend(images.iter().flat_map(|i| i.slots.iter().copied()));
    for s in 3..pool.slot_stats().map_err(said)?.slot_count {
        if pool.slot_use(s).map_err(said)? == SlotUse::Used && !held.contains(&s) {
            return Err(format!("slot {s} is in use, and nothing names it"));
        }
    }
    Ok(())
}

/// Change the tree and its model: some entries go, new ones come.
fn change(pool: &ThePool, root: u64, model: &mut Tree, ts: u64) -> Result<(), String> {
    let tree = BTree::at(pool, root);
    let gone: Vec<_> = model.keys().step_by(5).take(3).cloned().collect();
    for k in gone {
        tree.delete(&k).map_err(said)?;
        model.remove(&k);
    }
    for (k, v) in puts(ts) {
        tree.insert(&k, &v, 0).map_err(said)?;
        model.insert(k, v);
    }
    Ok(())
}

/// What the pool took from the metas' images, slot by slot.
fn took(pool: &ThePool, newest: &Meta, now: &Image, was: Option<&Image>) -> Result<(), String> {
    let reserved = reserved_slots(PS).unwrap();
    let stats = pool.slot_stats().map_err(said)?;
    for s in 0..stats.slot_count + 2 {
        let want = if s < 3 {
            SlotUse::Fixed
        } else if reserved.contains(&s) {
            SlotUse::Reserved
        } else if s >= stats.slot_count {
            SlotUse::PastEnd
        } else if now.slots.contains(&s) {
            SlotUse::Used
        } else if was.is_some_and(|w| w.slots.contains(&s)) {
            SlotUse::Pending
        } else {
            SlotUse::Free
        };
        let is = pool.slot_use(s).map_err(said)?;
        if is != want {
            return Err(format!("slot {s} is {is:?}, not {want:?}"));
        }
    }
    // Every LPID but 0 is a page of the tree or free (I-FREE-EXACT).
    let pages = BTree::at(pool, newest.dir_root).pages().map_err(said)?;
    let lpids = pool.lpid_stats().map_err(said)?;
    let free = newest.next_lpid - 1 - pages.len() as u64;
    if (lpids.next_lpid, lpids.free) != (newest.next_lpid, free) {
        return Err(format!(
            "{lpids:?}, not {free} free of {}",
            newest.next_lpid
        ));
    }
    let level = pool.map_shape().map_err(said)?.root_level;
    let root = pool.image_ref(level, 0).map_err(said)?;
    if (level, root) != (newest.map_level, newest.map_root) {
        return Err(format!("the map's root is {root:?} at {level}"));
    }
    for i in 0..newest.next_lpid.div_ceil(FANOUT) {
        if pool.leaf_parent_id(i).map_err(said)?.is_some() {
            let current = pool.latch_leaf_parent(i).map_err(said)?.leaf_ref();
            let image = pool.image_ref(0, i).map_err(said)?;
            if current != image {
                return Err(format!("MapLeaf {i}: {current:?}, {image:?} in the image"));
            }
        }
    }
    Ok(())
}

/// Open `files` and live on: every entry is there; the opened image and the one
/// before it stay whole until the first checkpoint after the open has its meta
/// synced, and the opened one until the second has; each new image is exact; and
/// no slot is lost. With `map`, the map's leaves are written back too.
fn live_on(files: &Files, map: bool) -> Result<bool, String> {
    let Ok((newest, previous)) = judge::select(files) else {
        return Ok(false);
    };
    let k = newest.ckpt_id;
    let now = judge::image(files, &newest, FANOUT)?;
    let was = previous
        .as_ref()
        .map(|m| judge::image(files, m, FANOUT))
        .transpose()?;
    let disk = Disk::new(files);
    let Opened {
        pool,
        previous: seen,
    } = open(&disk, &newest, previous.as_ref()).map_err(said)?;
    if !matches!(
        (&seen, &previous),
        (Previous::Read, Some(_)) | (Previous::None, None)
    ) {
        return Err(format!("the previous image: {seen:?}"));
    }
    took(&pool, &newest, &now, was.as_ref())?;
    let root = newest.dir_root;
    if entries(&pool, root)? != now.tree {
        return Err("the tree is not the image's".into());
    }
    let mut model = now.tree.clone();
    change(&pool, root, &mut model, 40 + k)?;
    evict(&pool, root, map)?;
    let pool = Arc::new(pool);
    let ckpt = Checkpointer::new(Arc::clone(&pool), Rest(newest.clone()), &newest, BOOT + 1);
    // The metas that must be whole now, the newest last.
    let whole: Arc<Mutex<Vec<Meta>>> = Arc::new(Mutex::new(
        previous.iter().chain([&newest]).cloned().collect(),
    ));
    let failed = Arc::new(Mutex::new(None));
    {
        let (whole, failed, disk) = (Arc::clone(&whole), Arc::clone(&failed), Arc::clone(&disk));
        ckpt.set_hook(Some(Arc::new(move |at, m| {
            let mut whole = lock(&whole);
            if at == CkptPoint::MetaSynced {
                whole.push(m.clone());
                if whole.len() > 2 {
                    whole.remove(0);
                }
            }
            let files = disk.now();
            for m in whole.iter() {
                if let Err(e) = judge::image(&files, m, FANOUT) {
                    lock(&failed).get_or_insert(format!("at {at:?}, image {}: {e}", m.ckpt_id));
                }
            }
        })));
    }
    for i in 1..=4 {
        if ckpt.checkpoint().map_err(said)? != k + i {
            return Err("the ids do not go on".into());
        }
        if let Some(e) = lock(&failed).take() {
            return Err(e);
        }
        let files = disk.now();
        let made = judge::both_copies(&files, k + i)?;
        let images: Vec<Image> = lock(&whole)
            .iter()
            .map(|m| judge::image(&files, m, FANOUT))
            .collect::<Result<_, _>>()?;
        if judge::image(&files, &made, FANOUT)?.tree != model {
            return Err(format!("image {} is not the tree at its flip", k + i));
        }
        if map {
            homes(&pool, &images.iter().collect::<Vec<_>>())?;
        }
        change(&pool, root, &mut model, 50 + 7 * i + k)?;
        evict(&pool, root, map)?;
    }
    if entries(&pool, root)? != model {
        return Err("the tree is not the changed one".into());
    }
    Ok(true)
}

/// §14 step 2, §4.4, §4.5: every disk a crash leaves at any point of a checkpoint.
/// Mutants PENDING-AS-FREE, PENDING-DROPPED, IMAGE-REFS-UNSET, FREESET-PAGES-LOST,
/// EPOCH-NOT-NEXT, USED-NOT-TAKEN, MAPPED-NOT-TAKEN, NEXT-LPID-ONE,
/// OPEN-HOME-FREED, PREVIOUS-UNASKED.
#[test]
fn every_crash_opens() {
    let all = crashes(5);
    let said = in_parallel(all.len() * 2, |i| live_on(&all[i / 2], i % 2 == 0));
    let mut opened = 0;
    for (i, r) in said.iter().enumerate() {
        match r {
            Ok(yes) => opened += usize::from(*yes),
            Err(e) => panic!("state {}, map leaves out: {}: {e}", i / 2, i % 2 == 0),
        }
    }
    assert!(opened > 200, "{opened}");
}

/// §4.4 "The home a MapLeaf had from the open" (§15.1 `open_mapleaf_home`, its
/// second form; the first is [`every_crash_opens`]'s): one MapLeaf stays dirty in
/// its frame until step 6 has freed its home from the open, `h`, and its own epoch
/// copy is written to that slot. After the next checkpoint `h` is free or in an
/// image, and no slot is lost. Mutant LISTED-HOME-BY-SLOT.
#[test]
fn open_mapleaf_home() {
    let files = grown(0);
    let (newest, previous) = judge::select(&files).unwrap();
    let root = newest.dir_root;
    let disk = Disk::new(&files);
    // Every page and MapLeaf has a frame, so none is written back unasked.
    let cfg = PoolConfig { frames: 320, ..CFG };
    let opened = Pool::open_image(Arc::clone(&disk), cfg, FANOUT, &newest, previous.as_ref());
    let pool: Arc<ThePool> = Arc::new(opened.unwrap().pool);
    let ckpt = Checkpointer::new(Arc::clone(&pool), Rest(newest.clone()), &newest, BOOT + 1);
    let mut model = entries(&pool, root).unwrap();
    // The MapLeaf changes, and nothing else does: an entry is set to itself.
    let touch = |pool: &ThePool, leaf: u64| {
        let x = (leaf * FANOUT..(leaf + 1) * FANOUT)
            .find(|x| *x > 0 && !pool.entry_of(*x).unwrap().is_null())
            .unwrap();
        let page = pool.pin_page(PageKey::Lpid(x), &Hold::nothing()).unwrap();
        let map = pool
            .pin_page(PageKey::MapLeaf(leaf), &Hold::nothing())
            .unwrap();
        let (PinOutcome::Pinned(page), PinOutcome::Pinned(_map)) = (page, map) else {
            panic!("LPID {x}")
        };
        let _latch = page.latch_exclusive().unwrap();
        let r = pool.entry_of(x).unwrap();
        pool.set_entry(x, r, &pool.gate_shared().unwrap()).unwrap();
    };
    // The MapLeaf whose home is the lowest of them.
    let mut leaves: Vec<u64> = BTree::at(&pool, root).pages().unwrap();
    leaves.iter_mut().for_each(|x| *x /= FANOUT);
    leaves.sort_unstable();
    leaves.dedup();
    let home = |i: u64| pool.latch_leaf_parent(i).unwrap().leaf_ref();
    leaves.sort_by_key(|i| home(*i).slot);
    let leaf = leaves[0];
    let h = home(leaf);
    assert_eq!(h, pool.image_ref(0, leaf).unwrap());
    touch(&pool, leaf);
    ckpt.checkpoint().unwrap();
    assert_eq!(pool.slot_use(h.slot).unwrap(), SlotUse::Pending);
    ckpt.checkpoint().unwrap();
    assert_eq!(pool.slot_use(h.slot).unwrap(), SlotUse::Free);
    // `h` becomes the lowest free slot.
    let lowest =
        |pool: &ThePool| (3..=h.slot).find(|s| pool.slot_use(*s).unwrap() == SlotUse::Free);
    for i in 0u64.. {
        assert!(i < 400, "{:?} is free below {}", lowest(&pool), h.slot);
        if lowest(&pool) == Some(h.slot) {
            break;
        }
        // Each new page takes a slot when it is written.
        let key = entry_key(&(5000 + i).to_be_bytes(), 900);
        let value = encode_value(Tag::Live, &[1; 500]).unwrap();
        BTree::at(&pool, root).insert(&key, &value, 0).unwrap();
        model.insert(key, value);
        for x in BTree::at(&pool, root).pages().unwrap() {
            let new = pool.entry_of(x).unwrap().is_null();
            let f = pool.frame_of(PageKey::Lpid(x)).unwrap();
            if let Some(f) = f.filter(|_| new && lowest(&pool) != Some(h.slot)) {
                drop(pool.evict_frame(f, &Hold::nothing()).unwrap());
            }
        }
    }
    // More MapLeafs than the reserve has frames, each dirty at the flip.
    let reserve = pool.reserve_info().unwrap().frames;
    assert!(leaves.len() as u64 > u64::from(reserve), "{leaves:?}");
    leaves.iter().for_each(|i| touch(&pool, *i));
    assert_eq!(lowest(&pool), Some(h.slot));
    assert_eq!(pool.latch_leaf_parent(leaf).unwrap().leaf_ref(), h);
    let copied = Arc::new(Mutex::new(None));
    {
        let (pool, copied) = (Arc::clone(&pool), Arc::clone(&copied));
        ckpt.set_hook(Some(Arc::new(move |at, _| {
            if at == CkptPoint::Flipped {
                leaves.iter().for_each(|i| touch(&pool, *i));
                *lock(&copied) = pool.image_record(ImageKey::map(0, leaf)).unwrap();
            }
        })));
    }
    let mut metas = vec![ckpt.checkpoint().unwrap()];
    ckpt.set_hook(None);
    let copied = lock(&copied).unwrap();
    assert_eq!(
        copied.slot, h.slot,
        "the copy is not in the MapLeaf's old home"
    );
    assert_ne!(copied.epoch, h.epoch);
    evict(&pool, root, true).unwrap();
    for _ in 0..3 {
        metas.push(ckpt.checkpoint().unwrap());
        let files = disk.now();
        let images: Vec<Image> = metas[metas.len() - 2..]
            .iter()
            .map(|k| judge::both_copies(&files, *k).unwrap())
            .map(|m| judge::image(&files, &m, FANOUT).unwrap())
            .collect();
        homes(&pool, &images.iter().collect::<Vec<_>>()).unwrap();
    }
    assert_eq!(entries(&pool, root).unwrap(), model);
}

fn at(slot: u64) -> usize {
    slot as usize * PS as usize
}

/// `files` with a byte of `slot` changed: one of its first ref's crc, if it is a map
/// page, which only the page's own checksum tells.
fn damaged(files: &Files, slot: u64) -> Files {
    let mut files = files.clone();
    files.get_mut(PAGE_FILE).unwrap()[at(slot) + 36] ^= 1;
    files
}

/// §14 step 2: "the open protects every slot below meta `k−1`'s `slot_count` that
/// image `k` does not reference instead, until the first step 6 after the open
/// ...; its allocations meanwhile take slots at or above that `slot_count`".
/// Mutants UNREAD-NOT-PROTECTED, UNREAD-REFUSED.
#[test]
fn previous_free_set_unread() {
    let files = last(4);
    let (newest, previous) = judge::select(&files).unwrap();
    let previous = previous.unwrap();
    let now = judge::image(&files, &newest, FANOUT).unwrap();
    let root = previous.free_root.slot;
    for damage in [true, false] {
        let disk = Disk::new(&if damage {
            damaged(&files, root)
        } else {
            files.clone()
        });
        if !damage {
            lock(&disk.unreadable).insert(root);
        }
        let got = open(&disk, &newest, Some(&previous)).unwrap();
        match got.previous {
            Previous::Unread(StoreError::Corrupt(_)) if damage => {}
            Previous::Unread(StoreError::Env(_)) if !damage => {}
            other => panic!("{other:?}"),
        }
        let pool = Arc::new(got.pool);
        for s in (3..previous.slot_count).filter(|s| !(256..258).contains(s)) {
            let want = if now.slots.contains(&s) {
                SlotUse::Used
            } else {
                SlotUse::Pending
            };
            assert_eq!(pool.slot_use(s).unwrap(), want, "slot {s}");
        }
        let mut model = now.tree.clone();
        change(&pool, newest.dir_root, &mut model, 40).unwrap();
        evict(&pool, newest.dir_root, true).unwrap();
        let after = disk.now();
        let same = at(3)..at(previous.slot_count);
        assert_eq!(
            after[PAGE_FILE][same.clone()],
            disk_bytes(&files, damage, root)[same]
        );
        let ckpt = Checkpointer::new(Arc::clone(&pool), Rest(newest.clone()), &newest, BOOT);
        for i in 1..4 {
            let k = ckpt.checkpoint().unwrap();
            assert_eq!(k, newest.ckpt_id + i);
            let files = disk.now();
            let m = judge::both_copies(&files, k).unwrap();
            assert_eq!(judge::image(&files, &m, FANOUT).unwrap().tree, model);
        }
        let low = (3..previous.slot_count).filter(|s| pool.slot_use(*s).unwrap() == SlotUse::Free);
        assert!(low.count() > 50, "step 6 gave the slots back");
    }
}

fn disk_bytes(files: &Files, damage: bool, slot: u64) -> Vec<u8> {
    let files = if damage {
        damaged(files, slot)
    } else {
        files.clone()
    };
    files[PAGE_FILE].clone()
}

/// §4.5: the length is the larger of the metas' counts, never the file's; of an
/// unread previous image it is no more than the whole slots the file has. Mutants
/// COUNT-FROM-FILE, UNREAD-COUNT-IGNORED, UNREAD-COUNT-UNBOUNDED,
/// UNREAD-PART-OF-A-SLOT.
#[test]
fn the_length_is_the_metas() {
    let mut files = last(4);
    let (newest, previous) = judge::select(&files).unwrap();
    let count = newest.slot_count;
    let bytes = files.get_mut(PAGE_FILE).unwrap();
    bytes.resize(at(count + 40) + at(1) / 2, 0);
    let mut long = previous.unwrap();
    let opened = |m: Option<&Meta>| {
        let got = open(&Disk::new(&files), &newest, m).unwrap();
        let unread = matches!(got.previous, Previous::Unread(_));
        (unread, got.pool.slot_stats().unwrap().slot_count)
    };
    assert_eq!(opened(Some(&long)), (false, count));
    assert_eq!(opened(None), (false, count));
    // A count its free set does not have: the shape is another.
    long.free_root.crc ^= 1;
    long.slot_count = count + 7;
    assert_eq!(opened(Some(&long)), (true, count + 7));
    long.slot_count = 1 << 50;
    assert_eq!(opened(Some(&long)), (true, count + 40));
}

/// The same with a previous image that is longer than the opened one, which its
/// own free set shows: what it names past the opened image's end is pending, and
/// the rest there is free. Mutant COUNT-NEWEST-ONLY.
#[test]
fn a_longer_previous_image() {
    let files = grown(0);
    let (short, previous) = judge::select(&files).unwrap();
    let disk = Disk::new(&files);
    let pool = Arc::new(open(&disk, &short, previous.as_ref()).unwrap().pool);
    let tree = BTree::at(&pool, short.dir_root);
    for i in 0u64.. {
        if pool.slot_stats().unwrap().slot_count > short.slot_count {
            break;
        }
        let value = encode_value(Tag::Live, &[1; 500]).unwrap();
        let key = entry_key(&(5000 + i).to_be_bytes(), 900);
        tree.insert(&key, &value, 0).unwrap();
    }
    evict(&pool, short.dir_root, true).unwrap();
    let ckpt = Checkpointer::new(Arc::clone(&pool), Rest(short.clone()), &short, BOOT);
    let k = ckpt.checkpoint().unwrap();
    let files = disk.now();
    let long = judge::both_copies(&files, k).unwrap();
    assert!(long.slot_count > short.slot_count);
    // The older image as if a later checkpoint had made it.
    let mut newest = short.clone();
    newest.ckpt_id = k + 1;
    let now = judge::image(&files, &short, FANOUT).unwrap();
    let was = judge::image(&files, &long, FANOUT).unwrap();
    assert!(was.slots.iter().any(|s| *s >= short.slot_count));
    let pool = open(&Disk::new(&files), &newest, Some(&long)).unwrap().pool;
    assert_eq!(pool.slot_stats().unwrap().slot_count, long.slot_count);
    took(&pool, &newest, &now, Some(&was)).unwrap();
    let pool = Arc::new(pool);
    let ckpt = Checkpointer::new(Arc::clone(&pool), Rest(newest.clone()), &newest, BOOT);
    let tree = now.tree;
    for _ in 0..2 {
        ckpt.checkpoint().unwrap();
        assert_eq!(entries(&pool, newest.dir_root).unwrap(), tree);
    }
}

/// The slots of image `m`'s map pages above the leaves, by level, and its leaves'.
fn map_pages(files: &Files, m: &Meta) -> (Vec<u64>, Vec<u64>) {
    let (mut inner, mut leaves) = (Vec::new(), Vec::new());
    let mut todo = vec![(m.map_level, m.map_root)];
    while let Some((level, r)) = todo.pop() {
        if level == 0 {
            leaves.push(r.slot);
            continue;
        }
        inner.push(r.slot);
        let bytes = &files[PAGE_FILE][at(r.slot)..at(r.slot + 1)];
        for c in 0..FANOUT {
            let child = map::map_ref(bytes, &geom(), c).unwrap();
            if !child.is_null() {
                todo.push((level - 1, child));
            }
        }
    }
    (inner, leaves)
}

/// §14 steps 2 and 4a: a page of image `k` that fails is `k`'s failure, of its own
/// class, and the previous free set is read all the same. Nothing is written. A
/// MapLeaf is met at its first pin. Mutants MAP-UNVERIFIED,
/// PREVIOUS-UNREAD-ON-FAILURE.
#[test]
fn a_failing_image() {
    let files = grown(0);
    let (newest, previous) = judge::select(&files).unwrap();
    let before = previous.as_ref().unwrap().free_root.slot;
    let (mut pages, leaves) = map_pages(&files, &newest);
    assert!(pages.len() > 3 && leaves.len() > 4);
    pages.push(newest.free_root.slot);
    for slot in pages {
        for both in [false, true] {
            let mut bad = damaged(&files, slot);
            if both {
                bad = damaged(&bad, before);
            }
            let disk = Disk::new(&bad);
            let e = open(&disk, &newest, previous.as_ref()).unwrap_err();
            assert!(matches!(e.error, StoreError::Corrupt(_)), "{e:?}");
            assert_eq!(matches!(e.previous, Previous::Read), !both, "{e:?}");
            assert_eq!(matches!(e.previous, Previous::Unread(_)), both, "{e:?}");
            assert_eq!(disk.now(), only_pages(&bad));
        }
        let disk = Disk::new(&files);
        lock(&disk.unreadable).insert(slot);
        let e = open(&disk, &newest, previous.as_ref()).unwrap_err();
        assert!(matches!(e.error, StoreError::Env(_)), "{e:?}");
        assert!(matches!(e.previous, Previous::Read), "{e:?}");
    }
    let mut bad = files.clone();
    for slot in &leaves {
        bad = damaged(&bad, *slot);
    }
    let pool = open(&Disk::new(&bad), &newest, previous.as_ref())
        .unwrap()
        .pool;
    let e = BTree::at(&pool, newest.dir_root).get(b"x").unwrap_err();
    assert!(matches!(e, StoreError::Corrupt(_)), "{e:?}");
}

/// A map page that passes §3.3 and is no map page, and a root so high that no
/// MapLeaf index reaches its last child. Mutants MAP-BODY-UNCHECKED,
/// MAP-LEVEL-UNCOVERED.
#[test]
fn a_malformed_map() {
    let files = last(4);
    let (newest, previous) = judge::select(&files).unwrap();
    let root = newest.map_root;
    for high in [false, true] {
        let mut files = files.clone();
        let mut m = newest.clone();
        let bytes = files.get_mut(PAGE_FILE).unwrap();
        let page = &mut bytes[at(root.slot)..at(root.slot + 1)];
        if high {
            m.map_level = 33;
            map::init_map_page(page, &geom(), 33, 0, root.epoch).unwrap();
        } else {
            page[PS as usize - 1] = 1;
        }
        m.map_root.crc = page::seal(page).unwrap();
        let e = open(&Disk::new(&files), &m, previous.as_ref()).unwrap_err();
        assert!(matches!(e.error, StoreError::Corrupt(_)), "{e:?}");
    }
}

fn only_pages(files: &Files) -> Files {
    Files::from([(PAGE_FILE.to_string(), files[PAGE_FILE].clone())])
}

/// Write `r` for the first child of the map page at `path`'s end, from the root
/// down by first children, and seal every page above it.
fn forge(files: &mut Files, root: &mut Ref, depth: usize, change: impl FnOnce(&mut Ref)) {
    let bytes = files.get_mut(PAGE_FILE).unwrap();
    let mut path = vec![*root];
    for _ in 0..depth {
        let s = path.last().unwrap().slot;
        path.push(map::map_ref(&bytes[at(s)..at(s + 1)], &geom(), 0).unwrap());
    }
    let mut r = path.pop().unwrap();
    change(&mut r);
    while let Some(up) = path.pop() {
        let page = &mut bytes[at(up.slot)..at(up.slot + 1)];
        map::set_map_ref(page, &geom(), 0, r).unwrap();
        r = Ref {
            crc: page::seal(page).unwrap(),
            ..up
        };
    }
    *root = r;
}

/// The module's rule "a map ref names a slot in use", at every level: the page is
/// whole where the ref says, in a slot that is free in the image, past it, fixed
/// or reserved. Mutants MAP-REF-MAYBE-FREE, MAP-REF-PAST, MAP-REF-NO-HOME,
/// MAP-ROOT-UNLOOKED.
#[test]
fn a_map_ref_to_an_unused_slot() {
    let files = grown(0);
    let (newest, previous) = judge::select(&files).unwrap();
    let image = judge::image(&files, &newest, FANOUT).unwrap();
    let count = newest.slot_count;
    let free = (3..256).find(|s| !image.slots.contains(s)).unwrap();
    for depth in 0..=usize::from(newest.map_level) {
        for to in [None, Some(free), Some(2), Some(256), Some(count)] {
            let mut files = files.clone();
            files.get_mut(PAGE_FILE).unwrap().resize(at(count + 1), 0);
            let mut m = newest.clone();
            let mut from = 0;
            forge(&mut files, &mut m.map_root, depth, |r| {
                from = r.slot;
                r.slot = to.unwrap_or(from);
            });
            if let Some(to) = to {
                let bytes = files.get_mut(PAGE_FILE).unwrap();
                bytes.copy_within(at(from)..at(from + 1), at(to));
            }
            match (open(&Disk::new(&files), &m, previous.as_ref()), to) {
                (Ok(_), None) => {}
                (Err(e), Some(to)) => assert!(
                    matches!(&e.error, StoreError::Corrupt(w)
                        if w.contains(&format!("names slot {to},"))
                            && w.contains(&format!("at level {}:", newest.map_level as usize - depth))),
                    "{e:?}"
                ),
                (got, _) => panic!("depth {depth}, {to:?}: {got:?}"),
            }
        }
    }
}

/// §4.5 "A file shorter than a meta says": the slots from the file's end up to
/// an unread previous image's count are handed out once the file has grown over
/// them, and what is written there never passes for that image's pages. Shorter
/// than the opened image, the file does not open.
#[test]
fn a_file_shorter_than_a_meta_says() {
    let files = grown(0);
    let (short, previous) = judge::select(&files).unwrap();
    let disk = Disk::new(&files);
    let pool = Arc::new(open(&disk, &short, previous.as_ref()).unwrap().pool);
    let tree = BTree::at(&pool, short.dir_root);
    for i in 0u64.. {
        if pool.slot_stats().unwrap().slot_count > short.slot_count {
            break;
        }
        let value = encode_value(Tag::Live, &[1; 500]).unwrap();
        let key = entry_key(&(5000 + i).to_be_bytes(), 900);
        tree.insert(&key, &value, 0).unwrap();
    }
    evict(&pool, short.dir_root, true).unwrap();
    let ckpt = Checkpointer::new(Arc::clone(&pool), Rest(short.clone()), &short, BOOT);
    let k = ckpt.checkpoint().unwrap();
    let mut files = disk.now();
    let long = judge::both_copies(&files, k).unwrap();
    let was = judge::image(&files, &long, FANOUT).unwrap();
    let end = short.slot_count;
    let lost: Vec<u64> = was.slots.iter().copied().filter(|s| *s >= end).collect();
    assert!(!lost.is_empty());
    let mut newest = short.clone();
    newest.ckpt_id = k + 1;
    let now = judge::image(&files, &short, FANOUT).unwrap();

    files.get_mut(PAGE_FILE).unwrap().truncate(at(end));
    let e = open(&Disk::new(&files), &long, None).unwrap_err();
    assert!(matches!(e.error, StoreError::Corrupt(_)), "{e:?}");
    let disk = Disk::new(&files);
    let got = open(&disk, &newest, Some(&long)).unwrap();
    assert!(matches!(
        got.previous,
        Previous::Unread(StoreError::Corrupt(_))
    ));
    let pool = Arc::new(got.pool);
    assert_eq!(pool.slot_stats().unwrap().slot_count, end);
    let mut model = now.tree;
    change(&pool, newest.dir_root, &mut model, 5000).unwrap();
    evict(&pool, newest.dir_root, true).unwrap();
    let files = disk.now();
    let bytes = &files[PAGE_FILE];
    assert!(bytes.len() >= at(long.slot_count), "the file grew again");
    let taken = |s: &&u64| bytes[at(**s)..at(**s + 1)].iter().any(|b| *b != 0);
    assert!(lost.iter().any(|s| taken(&s)), "one was handed out");
    assert!(judge::image(&files, &long, FANOUT).is_err());
    match open(&Disk::new(&files), &long, None) {
        Err(e) => assert!(matches!(e.error, StoreError::Corrupt(_)), "{e:?}"),
        Ok(got) => {
            let read = entries(&got.pool, long.dir_root);
            assert!(read.is_err(), "the image before is served");
        }
    }
}

/// §10.5 "At open, `gc_w_used` starts at the recovered `gc_w`"; §1: the next
/// checkpoint closes epoch `k + 1`. Mutants GCW-FROM-ZERO.
#[test]
fn gc_w_goes_on() {
    let files = last(4);
    let (mut newest, previous) = judge::select(&files).unwrap();
    newest.gc_w = newest.t - 1;
    let disk = Disk::new(&files);
    let pool = Arc::new(open(&disk, &newest, previous.as_ref()).unwrap().pool);
    let ckpt = Checkpointer::new(pool, Rest(newest.clone()), &newest, BOOT);
    let k = ckpt.checkpoint().unwrap();
    let m = judge::both_copies(&disk.now(), k).unwrap();
    assert_eq!((m.ckpt_id, m.gc_w), (newest.ckpt_id + 1, newest.gc_w));
}

/// What a caller must not ask, refused before the file is read. Mutants
/// METAS-UNCHECKED, CONFIG-AFTER-READ; past the last image (§2.2), a meta is
/// damage. Mutants LAST-IMAGE-AS-INVALID, EPOCH-NOT-NEXT.
#[test]
fn refusals() {
    let files = last(4);
    let (newest, previous) = judge::select(&files).unwrap();
    let previous = previous.unwrap();
    let disk = Disk::new(&files);
    let refused = |cfg: PoolConfig, newest: &Meta, previous: Option<&Meta>| {
        let e = Pool::<Disk, StdPrimitives>::open_image(
            Arc::clone(&disk),
            cfg,
            FANOUT,
            newest,
            previous,
        )
        .unwrap_err();
        assert!(matches!(e.previous, Previous::None), "{e:?}");
        assert_eq!(*lock(&disk.calls), 0, "{e:?}");
        e.error
    };
    let is_invalid = |e: StoreError| assert!(matches!(e, StoreError::Invalid(_)), "{e:?}");
    is_invalid(refused(CFG, &newest, Some(&newest)));
    is_invalid(refused(CFG, &previous, Some(&newest)));
    let mut other = previous.clone();
    other.identity.creation_uuid = [1; 16];
    is_invalid(refused(CFG, &newest, Some(&other)));
    let wide = PoolConfig {
        page_size: 8192,
        ..CFG
    };
    is_invalid(refused(wide, &newest, None));
    let mut end = newest.clone();
    for past in [u64::from(u32::MAX), 1 << 32, u64::MAX] {
        end.ckpt_id = past;
        let e = refused(CFG, &end, None);
        assert!(matches!(e, StoreError::Corrupt(_)), "{e:?}");
    }
    // The last image opens, and no checkpoint follows it (§13 step 0).
    end.ckpt_id = u64::from(u32::MAX) - 1;
    let last = Arc::new(open(&Disk::new(&files), &end, None).unwrap().pool);
    let ckpt = Checkpointer::new(last, Rest(end.clone()), &end, BOOT);
    is_invalid(ckpt.checkpoint().unwrap_err());
    let few = PoolConfig { frames: 8, ..CFG };
    refused(few, &newest, Some(&previous));
}

/// Ordinary growth: the image before the opened one ends lower, and what neither
/// of them names past its end is free (card A-7d-A-F1; mutant
/// FREE-NOT-MASKED).
#[test]
fn a_shorter_image_before() {
    let files = grown(0);
    let (first, before) = judge::select(&files).unwrap();
    let disk = Disk::new(&files);
    let pool = Arc::new(open(&disk, &first, before.as_ref()).unwrap().pool);
    let tree = BTree::at(&pool, first.dir_root);
    let value = encode_value(Tag::Live, &[1; 500]).unwrap();
    let mut i = 5000u64;
    while pool.slot_stats().unwrap().slot_count <= first.slot_count {
        let key = entry_key(&i.to_be_bytes(), 900);
        tree.insert(&key, &value, 0).unwrap();
        i += 1;
    }
    let ckpt = Checkpointer::new(Arc::clone(&pool), Rest(first.clone()), &first, BOOT);
    let k = ckpt.checkpoint().unwrap();
    let files = disk.now();
    let newest = judge::both_copies(&files, k).unwrap();
    assert!(newest.slot_count > first.slot_count);
    let image = |m: &Meta| judge::image(&files, m, FANOUT).unwrap();
    let opened = open(&Disk::new(&files), &newest, Some(&first)).unwrap();
    took(&opened.pool, &newest, &image(&newest), Some(&image(&first))).unwrap();
}

/// The free set of the image before is damaged, and one of the length reads fails:
/// the open fails with 58030, or, where that read belongs to the free set alone,
/// it opens and says that it could not read it. No open protects nothing for want
/// of a length (card A-7d-A-F1; mutant LEN-ERROR-DROPPED).
#[test]
fn a_length_read_that_fails() {
    let files = last(4);
    let (newest, before) = judge::select(&files).unwrap();
    let before = before.unwrap();
    let files = damaged(&files, before.free_root.slot);
    let disk = Disk::new(&files);
    open(&disk, &newest, Some(&before)).unwrap();
    let lens = lock(&disk.lens).0;
    let opens: Vec<bool> = (1..=lens)
        .map(|n| {
            let disk = Disk::new(&files);
            lock(&disk.lens).1 = Some(n);
            match open(&disk, &newest, Some(&before)) {
                Err(e) => assert!(matches!(e.error, StoreError::Env(_)), "{n}: {:?}", e.error),
                Ok(o) => {
                    assert!(matches!(o.previous, Previous::Unread(StoreError::Env(_))));
                    return true;
                }
            }
            false
        })
        .collect();
    assert_eq!(opens, [false, true, false]);
}
