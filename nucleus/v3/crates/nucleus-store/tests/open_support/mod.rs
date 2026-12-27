//! What the tests of card A-7d-E share: a store of several trees that commits,
//! applies and checkpoints over any `Env`, the history it must keep, and two
//! judges of what an open gives back. One reads through the store ([`Session::judge`]),
//! the other reads the files' bytes ([`image`]), written from S-STORE alone.
#![allow(dead_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use nucleus_env::{Env, File, MemEnv, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Created, Directory, TreeKind};
use nucleus_store::buf::Hold;
use nucleus_store::ckpt::{CkptPoint, CreateOptions, PAGE_FILE, create_for_tests};
use nucleus_store::entry::{Tag, decode_key, decode_value, encode_value, entry_key};
use nucleus_store::map::{self, MapGeometry, Radix};
use nucleus_store::meta::{self, Meta, Ref};
use nucleus_store::page;
use nucleus_store::recover::open::{OpenOptions, Store, open_for_tests};
use nucleus_store::sync::StdPrimitives;
use nucleus_store::wal::segment::WalDir;
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId};

use super::ckpt_support::disk::Files;
use super::ckpt_support::{judge, lock, said};
use super::recover_support::{Disk, Rng};

/// The page size of the tests.
pub const PS: u32 = 4096;
/// The map's fanout: a map of several levels.
pub const FANOUT: u64 = 4;
/// The frames of a one-caller pool at its minimum.
pub const FRAMES: u32 = 34;

/// What the tests open a store with: the least pool.
pub fn options(seg: u32) -> OpenOptions {
    OpenOptions {
        frames: FRAMES,
        callers: 1,
        recovery_bytes: 1 << 20,
        table_bytes: 1 << 20,
        wal_buffer: u64::from(seg / 4 + 57).max(4096),
    }
}

/// The files of a store just created, closed again.
pub fn new_store(seg: u32) -> Files {
    let env = MemEnv::new(7);
    let opts = CreateOptions {
        page_size: PS,
        wal_seg_size: seg,
        frames: FRAMES,
        callers: 1,
    };
    let made = create_for_tests::<_, StdPrimitives>(&env, &opts, FANOUT, None).unwrap();
    let wal = WalDir::of(&made.meta.identity).path();
    drop(made);
    let mut names = vec![PAGE_FILE.to_string()];
    names.extend(
        env.list_dir(&wal)
            .unwrap()
            .iter()
            .map(|n| format!("{wal}/{n}")),
    );
    let read = |n: String| {
        let f = env.open(&n, OpenMode::Read).unwrap();
        let mut bytes = vec![0; f.len().unwrap() as usize];
        assert_eq!(f.read_at(0, &mut bytes).unwrap(), bytes.len());
        (n, bytes)
    };
    names.into_iter().map(read).collect()
}

/// A disk that holds `files`, all durable.
pub fn disk_of(files: &Files) -> Disk {
    let disk = Disk::default();
    for (name, bytes) in files {
        disk.plant(name, bytes.clone());
    }
    disk
}

// ------------------------------------------------------------- the history

/// One write of a commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Act {
    Make(u64),
    Put(u64, Vec<u8>, bool, Vec<u8>),
    Delete(u64, Vec<u8>, bool),
}

/// The commits so far: commit `ts` is at `ts − 1`.
pub type History = Vec<Arc<Vec<Act>>>;

/// A tree's entries: the entry key, then the tag and the value, chains read.
pub type Tree = BTreeMap<Vec<u8>, Entry>;
/// An entry's tag and value.
pub type Entry = (u8, Vec<u8>);
/// Every tree, by id.
pub type Trees = BTreeMap<u64, Tree>;

/// What commits `1..=c` leave when nothing is pruned.
pub fn model(history: &[Arc<Vec<Act>>]) -> Trees {
    let mut all = Trees::new();
    for (i, commit) in history.iter().enumerate() {
        let ts = i as u64 + 1;
        for act in commit.iter() {
            match act {
                Act::Make(t) => assert!(all.insert(*t, Tree::new()).is_none()),
                Act::Put(t, k, changed, v) => {
                    let tag = if *changed { 2 } else { 0 };
                    let e = (tag, v.clone());
                    let was = all.get_mut(t).unwrap().insert(entry_key(k, ts), e);
                    assert!(was.is_none());
                }
                Act::Delete(t, k, moved) => {
                    let e = (if *moved { 3 } else { 1 }, Vec::new());
                    let was = all.get_mut(t).unwrap().insert(entry_key(k, ts), e);
                    assert!(was.is_none());
                }
            }
        }
    }
    all
}

/// What a read of every key at `s` finds: no tombstones.
fn read_at(tree: &Tree, s: u64) -> Tree {
    let mut newest: BTreeMap<Vec<u8>, (u64, Entry)> = BTreeMap::new();
    for (k, v) in tree {
        let (user, ts) = decode_key(k).unwrap();
        if ts <= s && newest.get(&user).is_none_or(|(t, _)| *t < ts) {
            newest.insert(user, (ts, v.clone()));
        }
    }
    let live = |(_, (_, (tag, _))): &(_, (u64, Entry))| *tag != 1 && *tag != 3;
    newest
        .into_iter()
        .filter(live)
        .map(|(k, (_, v))| (k, v))
        .collect()
}

/// `got` is what the commits of `want` left, where entries that no snapshot at
/// or above `floor` reads may have been pruned.
pub fn same(got: &Trees, want: &Trees, floor: u64, last: u64) -> Result<(), String> {
    if !got.keys().eq(want.keys()) {
        let (a, b) = (got.keys(), want.keys());
        return Err(format!("the trees are {a:?}, not {b:?}"));
    }
    for (id, tree) in got {
        let whole = &want[id];
        if let Some((k, _)) = tree.iter().find(|(k, v)| whole.get(*k) != Some(v)) {
            return Err(format!("tree {id} holds {:?} too much", decode_key(k)));
        }
        if floor == 0 {
            if let Some(k) = whole.keys().find(|k| !tree.contains_key(*k)) {
                return Err(format!("tree {id} lost {:?}", decode_key(k)));
            }
            continue;
        }
        for s in floor..=last {
            if read_at(tree, s) != read_at(whole, s) {
                return Err(format!("tree {id} reads another at {s}, floor {floor}"));
            }
        }
    }
    Ok(())
}

/// The two tags of a chain are those of its value.
fn plain(tag: Tag) -> u8 {
    match tag {
        Tag::Chain => 0,
        Tag::ChainKeyChanged => 2,
        t => t as u8,
    }
}

// ------------------------------------------------------------ the byte judge

/// An image, read from the file's bytes.
pub struct Image {
    pub trees: Trees,
    /// The pages of the trees, their chains and the directory.
    pub pages: usize,
    pub chains: usize,
}

/// Reads the image that `m` names: every map page and every page it maps passes
/// §3.3's checks; the directory and each tree in it are whole, their chains too,
/// and they reach every mapped page once; the free set is exact (I-FREE-EXACT,
/// I-LPID-EXACT).
pub fn image(files: &Files, m: &Meta, fanout: u64) -> Result<Image, String> {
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
    let mut lpids = BTreeMap::new();
    let mut todo = vec![(m.map_level, 0u64, m.map_root)];
    while let Some((level, index, r)) = todo.pop() {
        let id = map::position_id(Radix::Map, level, index).map_err(said)?;
        let bytes = page_at(r, id)?;
        map::check_map_page(bytes, &geom, level, index).map_err(said)?;
        for c in 0..fanout {
            let child = map::map_ref(bytes, &geom, c).map_err(said)?;
            match (child.is_null(), level) {
                (true, _) => {}
                (_, 0) => drop(lpids.insert(index * fanout + c, child)),
                _ => todo.push((level - 1, index * fanout + c, child)),
            }
        }
    }
    let mapped: BTreeSet<u64> = lpids.keys().copied().collect();
    let mut reach = |x: u64| -> Result<&[u8], String> {
        let r = lpids.remove(&x);
        page_at(
            r.ok_or_else(|| format!("page {x} is unmapped, or reached twice"))?,
            x,
        )
    };
    let mut cells = |root: u64| -> Result<BTreeMap<Vec<u8>, Vec<u8>>, String> {
        let (mut out, mut todo) = (BTreeMap::new(), vec![root]);
        while let Some(x) = todo.pop() {
            let bytes = reach(x)?;
            let h = page::header(bytes).map_err(said)?;
            for i in 0..h.nslots {
                if h.kind != page::PageKind::Leaf {
                    todo.push(page::inner_cell(bytes, i).map_err(said)?.0.0);
                    continue;
                }
                let (k, v) = page::leaf_cell(bytes, i).map_err(said)?;
                if out.insert(k.to_vec(), v.to_vec()).is_some() {
                    return Err("a key lies in two leaves".into());
                }
            }
            if h.kind != page::PageKind::Leaf {
                todo.push(h.right_child.0);
            }
        }
        Ok(out)
    };
    let mut raw = BTreeMap::new();
    for (k, v) in cells(m.dir_root)? {
        let root = u64::from_le_bytes(v[..8].try_into().unwrap());
        if v[9] != 1 {
            return Err(format!("a tree's state is {}", v[9]));
        }
        raw.insert(u64::from_be_bytes(k.try_into().unwrap()), cells(root)?);
    }
    let (mut trees, mut chains) = (Trees::new(), 0);
    let u64_at = |b: &[u8], at: usize| u64::from_le_bytes(b[at..at + 8].try_into().unwrap());
    let u32_at = |b: &[u8], at: usize| u32::from_le_bytes(b[at..at + 4].try_into().unwrap());
    for (id, entries) in raw {
        let mut tree = Tree::new();
        for (k, v) in entries {
            let view = decode_value(&v).map_err(said)?;
            let mut value = view.body.to_vec();
            if view.holds_chain() {
                // The reference is the end of the body, behind a tag 8's header.
                let named = view.body.last_chunk::<20>().ok_or("a short reference")?;
                let (len, mut next) = (u64_at(named, 0), u64_at(named, 8));
                value.clear();
                chains += 1;
                for index in 0.. {
                    let bytes = reach(next)?;
                    let used = u32_at(bytes, 36) as usize;
                    if (bytes[4], u32_at(bytes, 32)) != (5, index) || used > ps - 52 {
                        return Err(format!("page {next} is no page {index} of a chain"));
                    }
                    if bytes[40..52] != named[8..] {
                        return Err(format!("page {next} is another value's"));
                    }
                    value.extend(&bytes[52..52 + used]);
                    next = u64_at(bytes, 24);
                    if value.len() as u64 >= len {
                        break;
                    }
                }
                if (value.len() as u64, next) != (len, 0) {
                    return Err(format!("a chain of {len} bytes has {}", value.len()));
                }
            }
            tree.insert(k, (plain(view.tag), value));
        }
        trees.insert(id, tree);
    }
    if !lpids.is_empty() {
        return Err(format!("pages no tree reaches: {:?}", lpids.keys()));
    }
    let free = nucleus_store::freeset::read_free_set(
        &judge::Bytes(file),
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
        if free.slot_free(s) == (slots.contains(&s) || reserved.contains(&s)) {
            return Err(format!("slot {s} is free: {}", free.slot_free(s)));
        }
    }
    for x in 1..m.next_lpid {
        if free.lpid_free(x) == mapped.contains(&x) {
            return Err(format!("LPID {x} is free: {}", free.lpid_free(x)));
        }
    }
    let pages = mapped.len();
    Ok(Image {
        trees,
        pages,
        chains,
    })
}

/// Both images that an open could use are whole: an open that was cut has taken no
/// page of either.
pub fn both_whole(files: &Files) -> Result<(), String> {
    let (newest, previous) = judge::select(files)?;
    image(files, &newest, FANOUT)?;
    match previous {
        Some(m) => image(files, &m, FANOUT)
            .map(drop)
            .map_err(|e| format!("the previous image, {}: {e}", m.ckpt_id)),
        None => Ok(()),
    }
}

// --------------------------------------------------------------- a session

/// What the commit path would count.
#[derive(Debug, Default)]
struct Book {
    history: History,
    /// The end of each commit's record, once its append returned.
    ends: BTreeMap<u64, u64>,
    frontier: u64,
    above: BTreeSet<u64>,
    /// The commit that makes each tree.
    made: BTreeMap<u64, u64>,
    /// The highest ts acked for a crash of any kind, and for one that leaves
    /// the page cache.
    on: u64,
    off: u64,
    /// The prune watermark.
    w: u64,
    txns: u64,
}

/// What a run of commits looks like.
#[derive(Debug, Clone, Copy)]
pub struct Shape {
    pub seg: u32,
    /// The user keys of a tree.
    pub users: u64,
    /// The most writes of a commit.
    pub writes: u64,
    /// Whether inserts prune.
    pub prune: bool,
}

/// What the session before left behind: what an open must give back.
#[derive(Debug, Clone, Default)]
pub struct Past {
    pub history: History,
    /// The highest commit that must be there.
    pub need: u64,
    /// The same if the process died and the page cache did not.
    pub need_cached: u64,
}

pub type TheStore<E> = Store<E, StdPrimitives>;

/// An open store and its book.
pub struct Session<E>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
{
    pub store: TheStore<E>,
    book: Arc<Mutex<Book>>,
    shape: Shape,
}

impl<E> Session<E>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
{
    /// Opens the store in `env`.
    pub fn open(
        env: &Arc<E>,
        shape: Shape,
        opts: &OpenOptions,
        past: &Past,
    ) -> Result<Session<E>, StoreError> {
        let book: Arc<Mutex<Book>> = Arc::default();
        let of = Arc::clone(&book);
        let store = open_for_tests::<E, StdPrimitives>(
            env,
            opts,
            move |recovered| {
                lock(&of).frontier = recovered;
                Arc::new(move || Ok(lock(&of).frontier))
            },
            FANOUT,
        )?;
        {
            let mut b = lock(&book);
            let c = b.frontier;
            b.history = past.history.iter().take(c as usize).cloned().collect();
            (b.on, b.off, b.w) = (c, c, store.report.gc_w);
            b.made = makes(&b.history);
        }
        Ok(Session { store, book, shape })
    }

    /// The open gave back every commit that must be there, nothing after a gap,
    /// and nothing of any other; each tree passes its check.
    pub fn judge(&self, past: &Past, cached: bool) -> Result<(), String> {
        let r = &self.store.report;
        let need = if cached { past.need_cached } else { past.need };
        if r.frontier < need || r.frontier > past.history.len() as u64 {
            let len = past.history.len();
            return Err(format!(
                "recovered {}, acked {need}, given {len}",
                r.frontier
            ));
        }
        let want = model(&past.history[..r.frontier as usize]);
        same(&self.entries()?, &want, r.gc_w, r.frontier)
    }

    /// The same from the bytes that the device holds, `files`: the image that the
    /// open made holds it exactly, and the image that it opened is still whole. With
    /// `log`, so is the WAL from there: a fall-back would lose no commit.
    pub fn judge_bytes(&self, files: &Files, past: &Past, log: bool) -> Result<Image, String> {
        let r = &self.store.report;
        let (newest, previous) = judge::select(files)?;
        let previous = previous.ok_or("no image is left to fall back to")?;
        if (newest.ckpt_id, previous.ckpt_id) != (r.checkpoint, r.meta.ckpt_id)
            || r.checkpoint != r.meta.ckpt_id + 1
            || newest.boot_id != r.boot
            || r.boot <= r.meta.boot_id
        {
            return Err(format!(
                "metas {} and {}: {r:?}",
                newest.ckpt_id, previous.ckpt_id
            ));
        }
        if (newest.t, newest.ts_ckpt_hi) != (r.frontier, r.frontier) {
            return Err(format!("the boot checkpoint's T: {newest:?}"));
        }
        let want = model(&past.history[..r.frontier as usize]);
        let made = image(files, &newest, FANOUT)?;
        same(&made.trees, &want, newest.gc_w, r.frontier)?;
        if !judge::commits(files, &newest)?.is_empty() {
            return Err("commits after the boot checkpoint".into());
        }
        if log {
            let c = judge::commits(files, &previous)?;
            let c = c.last().copied().unwrap_or(0).max(previous.t);
            if c != r.frontier {
                return Err(format!("the WAL behind the opened meta ends at commit {c}"));
            }
        }
        let old = image(files, &previous, FANOUT)?;
        // Of the image before it: every commit up to its T, and none unknown.
        for (id, tree) in &old.trees {
            let whole = want.get(id).ok_or("an unknown tree")?;
            if tree.iter().any(|(k, v)| whole.get(k) != Some(v)) {
                return Err(format!(
                    "image {} holds too much in tree {id}",
                    previous.ckpt_id
                ));
            }
        }
        Ok(made)
    }

    /// Every entry of every tree, read through the store.
    pub fn entries(&self) -> Result<Trees, String> {
        let mut out = Trees::new();
        for (id, name) in self.store.directory.trees().map_err(said)? {
            let tree = BTree::at(&self.store.pool, name.root);
            tree.check()?;
            let (mut all, mut from) = (Tree::new(), Vec::new());
            while let Some((k, v)) = tree.seek_ge(&from).map_err(said)? {
                let view = decode_value(&v).map_err(said)?;
                let body = if view.holds_chain() {
                    tree.read_chain(&v).map_err(said)?
                } else {
                    view.body.to_vec()
                };
                from.clone_from(&k);
                from.push(0);
                all.insert(k, (plain(view.tag), body));
            }
            out.insert(id, all);
        }
        Ok(out)
    }

    /// Appends the next commit with `acts` and waits for what `mode` says.
    pub fn commit(&self, acts: Vec<Act>, mode: Option<CommitMode>) -> Result<u64, StoreError> {
        let acts = Arc::new(acts);
        let ops = acts.iter().map(|a| match a {
            Act::Make(tree_id) => Op::CreateTree {
                tree_id: *tree_id,
                kind: TreeKind::Relation as u8,
            },
            Act::Put(tree_id, key, key_changed, value) => Op::Put {
                tree_id: *tree_id,
                key,
                key_changed: *key_changed,
                value,
                before: None,
            },
            Act::Delete(tree_id, key, moved) => Op::Delete {
                tree_id: *tree_id,
                key,
                moved: *moved,
                revert: false,
                before: None,
            },
        });
        let n = {
            let mut b = lock(&self.book);
            b.txns += 1;
            b.txns
        };
        let record = Record {
            txn: self.txn(n),
            body: Body::Commit {
                commit_ts: 1,
                ops: ops.collect(),
            },
        };
        let wal = self.store.checkpointer.side();
        let (at, ts, ()) = wal.append_commit(wal.admit(&record)?, (), |()| {
            let mut b = lock(&self.book);
            b.history.push(Arc::clone(&acts));
            let ts = b.history.len() as u64;
            for a in acts.iter() {
                if let Act::Make(t) = a {
                    b.made.insert(*t, ts);
                }
            }
            Ok(ts)
        })?;
        lock(&self.book).ends.insert(ts, at.end);
        if let Some(mode) = mode {
            wal.commit(at.end, mode)?;
            let mut b = lock(&self.book);
            b.off = b.off.max(ts);
            if mode == CommitMode::On {
                b.on = b.on.max(ts);
            }
        }
        Ok(ts)
    }

    /// Transaction `n` of this boot.
    pub fn txn(&self, n: u64) -> TxnId {
        let boot = self.store.report.boot;
        TxnId { boot, n }
    }

    /// Appends a record that ends a transaction, durable; the history has a commit
    /// without writes for it.
    pub fn raw(&self, n: u64, body: Body<'_>) -> Result<u64, StoreError> {
        let wal = self.store.checkpointer.side();
        let txn = self.txn(n);
        let room = wal.admit(&Record { txn, body })?;
        let (at, ts, ()) = wal.append_commit(room, (), |()| {
            let mut b = lock(&self.book);
            b.history.push(Arc::default());
            Ok(b.history.len() as u64)
        })?;
        lock(&self.book).ends.insert(ts, at.end);
        wal.commit(at.end, CommitMode::On)?;
        lock(&self.book).on = ts;
        lock(&self.book).off = ts;
        Ok(ts)
    }

    /// Appends one chunk of transaction `n`.
    pub fn chunk(&self, n: u64, seq: u32, ops: Vec<Op<'_>>) -> Result<(), StoreError> {
        let body = Body::Chunk { seq, ops };
        let record = Record {
            txn: self.txn(n),
            body,
        };
        let wal = self.store.checkpointer.side();
        wal.append_chunk(&record, &Hold::nothing()).map(drop)
    }

    /// Applies a commit not applied yet, the oldest or, with `newest`, the last
    /// whose trees are there.
    pub fn apply(&self, newest: bool) -> Result<bool, StoreError> {
        let (ts, acts, w) = {
            let b = lock(&self.book);
            let done = |ts: u64| ts <= b.frontier || b.above.contains(&ts);
            let mut open = b.ends.range(b.frontier + 1..).map(|(ts, _)| *ts);
            let ready = |ts: &u64| {
                !done(*ts)
                    && b.history[*ts as usize - 1].iter().all(|a| match a {
                        Act::Make(_) => true,
                        Act::Put(t, ..) | Act::Delete(t, ..) => b.made[t] == *ts || done(b.made[t]),
                    })
            };
            let ts = if newest {
                open.rfind(ready)
            } else {
                open.find(ready)
            };
            let Some(ts) = ts else {
                return Ok(false);
            };
            (ts, Arc::clone(&b.history[ts as usize - 1]), b.w)
        };
        apply_acts(&self.store.pool, &self.store.directory, &acts, ts, w)?;
        let upto = {
            let mut b = lock(&self.book);
            b.above.insert(ts);
            while let Some(next) = Some(b.frontier + 1).filter(|n| b.above.contains(n)) {
                b.above.remove(&next);
                b.frontier = next;
            }
            if self.shape.prune {
                b.w = b.w.max(b.frontier.saturating_sub(3));
            }
            b.frontier
        };
        self.store.checkpointer.side().applied(upto)?;
        Ok(true)
    }

    /// The next commit, drawn from `rng` ([`draw`]).
    pub fn draw(&self, rng: &mut Rng, n: u64) -> Vec<Act> {
        let trees = lock(&self.book).made.keys().copied().collect();
        draw(self.shape, trees, rng, n)
    }

    /// A checkpoint, with `beside` called at each of its points past the gate.
    pub fn checkpoint(
        self: &Arc<Self>,
        beside: impl Fn(&Self, CkptPoint) -> Result<(), StoreError> + Send + Sync + 'static,
    ) -> Result<u64, StoreError> {
        let failed = Arc::new(Mutex::new(None));
        let (me, to) = (Arc::downgrade(self), Arc::clone(&failed));
        self.store
            .checkpointer
            .set_hook(Some(Arc::new(move |at, _| {
                if at != CkptPoint::Gated
                    && lock(&to).is_none()
                    && let Some(me) = me.upgrade()
                    && let Err(e) = beside(&me, at)
                {
                    *lock(&to) = Some(e);
                }
            })));
        let k = self.store.checkpointer.checkpoint();
        self.store.checkpointer.set_hook(None);
        match lock(&failed).take() {
            Some(e) => Err(e),
            None => k,
        }
    }

    /// What the next open must give back.
    pub fn past(&self) -> Past {
        let b = lock(&self.book);
        Past {
            history: b.history.clone(),
            need: b.on,
            need_cached: b.off,
        }
    }

    /// The clean close: `None` in the answer if no `Close` was written. After it
    /// every commit that was appended must come back.
    pub fn close(self: Arc<Self>) -> (Past, Result<Option<u64>, StoreError>) {
        let mut past = self.past();
        let me = Arc::into_inner(self).expect("the session is shared");
        let closed = me.store.close();
        if closed.is_ok() {
            past.need = past.history.len() as u64;
            past.need_cached = past.need;
        }
        (past, closed)
    }

    /// Where the record of commit `ts` ends.
    pub fn end_of(&self, ts: u64) -> u64 {
        lock(&self.book).ends[&ts]
    }

    pub fn frontier(&self) -> u64 {
        lock(&self.book).frontier
    }
}

/// A commit drawn from `rng`: writes into `trees`, those there are, and now and
/// then a new one. `n` numbers its values, so that no two commits ever
/// write the same.
pub fn draw(shape: Shape, mut trees: Vec<u64>, rng: &mut Rng, n: u64) -> Vec<Act> {
    let mut acts = Vec::new();
    if trees.is_empty() || (trees.len() < 6 && rng.one_in(12)) {
        let id = trees.last().map_or(1, |t| t + 1 + rng.below(3));
        acts.push(Act::Make(id));
        trees.push(id);
    }
    let room = (shape.seg / 4) as usize - 57;
    let mut len = 32;
    let mut keys = BTreeSet::new();
    for i in 0..1 + rng.below(shape.writes) {
        let tree = trees[rng.below(trees.len() as u64) as usize];
        let user = rng.below(shape.users);
        let mut key = user.to_be_bytes()[6..].to_vec();
        key.resize(2 + user as usize % 40, 7);
        if !keys.insert((tree, key.clone())) {
            continue;
        }
        let size = if rng.one_in(6) {
            800 + rng.below(6000)
        } else {
            rng.below(300)
        } as usize;
        let left = room.saturating_sub(len + key.len() + 64);
        if left < 16 {
            break;
        }
        let size = size.min(left);
        len += key.len() + size + 40;
        if rng.one_in(5) {
            acts.push(Act::Delete(tree, key, rng.one_in(3)));
        } else {
            let mut value = (n << 8 | i).to_le_bytes().to_vec();
            value.resize(size.max(8), (n * 31 + i) as u8);
            acts.push(Act::Put(tree, key, rng.one_in(3), value));
        }
    }
    acts
}

/// The commit that made each tree.
pub fn makes(history: &[Arc<Vec<Act>>]) -> BTreeMap<u64, u64> {
    let mut out = BTreeMap::new();
    for (i, commit) in history.iter().enumerate() {
        for a in commit.iter() {
            if let Act::Make(t) = a {
                out.insert(*t, i as u64 + 1);
            }
        }
    }
    out
}

/// The commit path's apply (§9.1).
pub fn apply_acts<H: File>(
    pool: &nucleus_store::buf::Pool<H, StdPrimitives>,
    directory: &Directory<StdPrimitives>,
    acts: &[Act],
    ts: u64,
    w: u64,
) -> Result<(), StoreError> {
    for act in acts {
        let (tree, key, tag, body): (u64, _, _, &[u8]) = match act {
            Act::Make(id) => {
                let made = directory.create_tree(pool, *id, TreeKind::Relation)?;
                assert_eq!(made, Created::New);
                continue;
            }
            Act::Put(t, k, true, v) => (*t, k, Tag::LiveKeyChanged, v),
            Act::Put(t, k, false, v) => (*t, k, Tag::Live, v),
            Act::Delete(t, k, true) => (*t, k, Tag::MovedTombstone, &[]),
            Act::Delete(t, k, false) => (*t, k, Tag::Tombstone, &[]),
        };
        let root = directory.tree(tree)?.unwrap().name().unwrap().root;
        BTree::at(pool, root).insert(&entry_key(key, ts), &encode_value(tag, body)?, w)?;
    }
    Ok(())
}
