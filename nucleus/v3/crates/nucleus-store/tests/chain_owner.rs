//! I-CHAIN-OWNER (S-STORE §6.7 "Whose page it is"; card A-5-OWNER): every page of
//! an overflow chain holds the LPID of its chain's first page and the CRC32C of
//! its value, the entry's reference holds the same check, and whoever takes a
//! chain page compares both with the reference before it uses or frees the page.
//!
//! The judge is `drop_support`'s reading of a chain, with a CRC32C of its own.
//! What an operation freed is read from its `Freed` events, never from what it
//! answered. A page is damaged through the pool, so that its checksum is made
//! right when it is written (§3.3 finds nothing).
//!
//! Mutants: OWNER-NOT-WRITTEN, OWNER-UNCHECKED, OWNER-AFTER-FREE,
//! VALUE-CHECK-NOT-WRITTEN, VALUE-CHECK-UNCHECKED, VALUE-CHECK-PAGE-ONLY,
//! VALUE-CHECK-WITH-HEAD, AMCHECK-UNSUMMED, COMPARE-EQUAL-BY-CHECK,
//! COMPARE-DIFF-UNSUMMED.

mod btree_support;
mod btree_wb_support;
mod drop_support;
mod wb_support;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use btree_support::{ek, f_min, live};
use btree_wb_support::{
    PS, evict_everything, fresh_page, geometry, invalid, pin, rewrite, s2_tree_pages,
    store_at_floor,
};
use drop_support::{
    CHECK, DATA, FANOUT, INDEX, NEXT, Named, OWNER, USED, Whole, crc32c, exact, make, used, whole,
    word,
};
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Deleted, Directory, Dropped, Inserted, Over, Put, TreeEvent, Walked,
};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::entry::{self, Tag};
use nucleus_store::meta::Ref;
use nucleus_store::page;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::WbFile;
use wb_support::drive::s1_flip;

type Res<T = ()> = Result<T, StoreError>;
type StdPool = Pool<WbFile, StdPrimitives>;
/// An entry's key, and the value a caller gives for it.
type Entry = (Vec<u8>, Vec<u8>);

/// The tree whose chains are damaged.
const X: u64 = 7;

/// The payload of a page of 4 KiB.
const ROOM: usize = 4044;

/// The three tags whose values take a chain, and the tag that names it.
const TAGS: [(Tag, Tag); 3] = [
    (Tag::Live, Tag::Chain),
    (Tag::LiveKeyChanged, Tag::ChainKeyChanged),
    (Tag::ProvLive, Tag::ProvChain),
];

/// User key `u`'s entry of `tag` that holds `data`.
fn entry_of(tag: Tag, u: u64, data: &[u8]) -> Res<Entry> {
    let (ts, head) = match tag {
        Tag::ProvLive => (u64::MAX, &[0x11; entry::PROV_HEAD][..]),
        _ => (4, &[][..]),
    };
    let value = entry::encode_value(tag, &[head, data].concat())?;
    Ok((ek(u, ts), value))
}

/// `n` bytes that differ from page to page and from seed to seed.
fn bytes(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u32).wrapping_mul(2_654_435_761).to_le_bytes()[3] ^ seed)
        .collect()
}

/// A store whose directory holds X, and the events of the operations on it.
struct World {
    file: Arc<WbFile>,
    pool: StdPool,
    dir: Directory,
    x: u64,
    log: Arc<Mutex<Vec<TreeEvent>>>,
}

impl World {
    fn new(frames: u32, h_min: u32, entries: &[Entry]) -> Res<World> {
        let (file, pool) = store_at_floor(frames, FANOUT, 1, h_min)?;
        let log = Arc::<Mutex<Vec<_>>>::default();
        let sink = Arc::clone(&log);
        let hook = move |e: &TreeEvent| {
            sink.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(e.clone());
        };
        let dir = Directory::create(&pool)?.with_hook(Arc::new(hook));
        let x = make(&pool, &dir, X)?;
        let w = World {
            file,
            pool,
            dir,
            x,
            log,
        };
        for (k, v) in entries {
            assert_eq!(w.tree().insert(k, v, 0)?, Inserted::New);
        }
        Ok(w)
    }

    fn tree(&self) -> BTree<'_, WbFile, StdPrimitives> {
        let sink = Arc::clone(&self.log);
        BTree::at(&self.pool, self.x).with_hook(Arc::new(move |e: &TreeEvent| {
            sink.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(e.clone());
        }))
    }

    /// The events since the last look.
    fn events(&self) -> Vec<TreeEvent> {
        std::mem::take(&mut *self.log.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The LPIDs freed since the last look, in order.
    fn freed(&self) -> Vec<u64> {
        let of = |e| match e {
            TreeEvent::Freed { lpid } => Some(lpid),
            _ => None,
        };
        self.events().into_iter().filter_map(of).collect()
    }

    /// The bytes of page `x`, `None` where no page is.
    fn page(&self, x: u64) -> Option<Vec<u8>> {
        if x == 0
            || x >= self.pool.lpid_stats().ok()?.next_lpid
            || self.pool.lpid_is_free(x).ok()?
        {
            return None;
        }
        let p = pin(&self.pool, PageKey::Lpid(x), &Hold::nothing()).ok()?;
        Some(p.latch_shared().ok()?.to_vec())
    }

    /// The value the leaf holds for `key`.
    fn held(&self, key: &[u8]) -> Res<Vec<u8>> {
        BTree::at(&self.pool, self.x)
            .get(key)?
            .ok_or_else(|| invalid("no such entry"))
    }

    fn named(&self, key: &[u8]) -> Res<Named> {
        Named::of(&self.held(key)?)?.ok_or_else(|| invalid("no chain"))
    }

    /// The pages of the chain that `key` names.
    fn chain(&self, key: &[u8]) -> Res<Vec<u64>> {
        let (pages, _, whole) = self.named(key)?.walk(&|x| self.page(x));
        whole
            .then_some(pages)
            .ok_or_else(|| invalid("a broken chain"))
    }

    fn poke(&self, x: u64, at: usize, with: &[u8]) -> Res {
        rewrite(&self.pool, x, |page| {
            let to = page.get_mut(at..at + with.len());
            to.ok_or_else(|| invalid("a poke past the page"))?
                .copy_from_slice(with);
            Ok(())
        })
    }

    /// Give `key`'s entry the reference `to`; X is one leaf.
    fn refer(&self, key: &[u8], to: &Named) -> Res {
        let tail = [
            &to.len.to_le_bytes()[..],
            &to.first.to_le_bytes(),
            &to.check.to_le_bytes(),
        ]
        .concat();
        rewrite(&self.pool, self.x, |page| {
            let i = page::leaf_find(page, key)?.map_err(|_| invalid("no such entry"))?;
            page::leaf_patch_tail(page, i, &tail)
        })
    }

    /// Take a checkpoint's image of the store, and give the reader of it.
    fn image(&self) -> Res<impl Fn() -> Res<Whole> + use<'_>> {
        s1_flip(&self.pool)?;
        self.pool.step2_data()?;
        let at = self.pool.step2_map()?;
        self.pool.step2_free()?;
        Ok(move || {
            let pages =
                s2_tree_pages(&self.file, at, &geometry(FANOUT)?).map_err(|e| invalid(&e))?;
            whole(self.dir.root(), |x| {
                let page = pages.get(&x).cloned();
                page.ok_or_else(|| invalid(&format!("the image does not map {x}")))
            })
        })
    }

    /// amcheck, as far as there is one (§15.1).
    fn check(&self) -> Res {
        let said = self.tree().check();
        said.map(|_| ()).map_err(StoreError::Corrupt)
    }

    /// X's whole drop, as far as it goes.
    fn drop_x(&self) -> Res {
        assert_eq!(self.dir.drop_tree(&self.pool, X, 0)?, Dropped::Marked);
        let mut walk = self
            .dir
            .walk(X)?
            .ok_or_else(|| invalid("no walk of a dropping tree"))?;
        while walk.step(&self.pool)? != Walked::Done {}
        Ok(())
    }
}

/// Who takes the pages of a chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum How {
    Read,
    Check,
    Compare,
    Delete,
    Replace,
    Drop,
}

const HOWS: [How; 6] = [
    How::Read,
    How::Check,
    How::Compare,
    How::Delete,
    How::Replace,
    How::Drop,
];

impl How {
    fn run(self, w: &World, (key, value): &Entry) -> Res {
        match self {
            How::Read => w.tree().read_chain(&w.held(key)?).map(|_| ()),
            How::Check => w.check(),
            How::Compare => w.tree().insert(key, value, 0).map(|_| ()),
            How::Delete => w.tree().delete(key).map(|_| ()),
            How::Replace => {
                let new = match value.first() {
                    Some(6) => entry::encode_value(Tag::ProvLive, &[0x22; 30])?,
                    _ => live(b"new")?,
                };
                w.tree().put(key, &new, 0, Over::Any).map(|_| ())
            }
            How::Drop => w.drop_x(),
        }
    }

    /// Whether it holds the gate, so that an error marks the store (§9.2).
    fn gated(self) -> bool {
        !matches!(self, How::Read | How::Check)
    }
}

/// `r` is XX001 in the words `by`.
fn refused(r: &Res, by: &str) -> bool {
    matches!(r, Err(StoreError::Corrupt(why)) if why.contains(by))
}

/// The words of a refusal by `owner`, by `value_check`, by a value's sum, of a
/// value that is another, and of a page that is not there.
const OWNER_SAYS: &str = "(owner)";
const CHECK_SAYS: &str = "(value_check)";
const SUM_SAYS: &str = "have the CRC32C";
const OTHER_VALUE: &str = "holds a different value";
const GONE: &str = "is unmapped or freed";

#[test]
fn t_chain_owner() {
    written().unwrap();
    crossed().unwrap();
    summed().unwrap();
    colliding().unwrap();
    open_cases().unwrap();
    moved().unwrap();
}

/// *Written:* both fields of every page, and the entry's check, as the test
/// computes them; one value has one check under all three tags.
fn written() -> Res {
    for len in [ROOM, ROOM + 1, 2 * ROOM, 30 * ROOM + 7] {
        let data = bytes(len, 5);
        let mut checks = BTreeSet::new();
        for (tag, named) in TAGS {
            let e = entry_of(tag, 1, &data)?;
            let w = World::new(200, 3, std::slice::from_ref(&e))?;
            let held = w.held(&e.0)?;
            let head = e.1.len() - len;
            assert_eq!((held[0], held.len()), (named as u8, head + 20));
            assert_eq!(held[1..head], e.1[1..head], "{tag:?}: the header");
            assert_eq!(held[head..head + 8], (len as u64).to_le_bytes());
            let mut x = word(&held, head + 8)?;
            let first = x;
            assert_eq!(held[head + 16..], crc32c(&data).to_le_bytes(), "{tag:?}");
            for (i, part) in data.chunks(ROOM).enumerate() {
                let p = w.page(x).ok_or_else(|| invalid("no page"))?;
                assert_eq!(p[INDEX..USED], (i as u32).to_le_bytes());
                assert_eq!(p[USED..OWNER], (part.len() as u32).to_le_bytes());
                assert_eq!(p[OWNER..CHECK], first.to_le_bytes(), "{tag:?}, page {i}");
                assert_eq!(p[CHECK..DATA], crc32c(&data).to_le_bytes(), "{tag:?} {i}");
                assert!(p[DATA..].starts_with(part), "{tag:?}, page {i}: the bytes");
                x = word(&p, NEXT)?;
            }
            assert_eq!(x, 0, "{tag:?}: the end");
            checks.insert(held[head + 16..].to_vec());
        }
        assert_eq!(checks.len(), 1, "{len}");
    }
    Ok(())
}

/// The ways a chain leads into another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    /// A `next` to the same place of a chain of another value.
    NextOther,
    /// A `next` to the same place of a chain of the same bytes.
    NextSame,
    /// The entry names the first page of another key's chain, of its length.
    RefKey,
    /// The entry names the first page of the chain of another version of its key.
    RefVersion,
}

/// *Crossed:* whoever takes the pages answers XX001 by the field that says so; no
/// page of another chain is freed; the image from before holds every chain whole.
fn crossed() -> Res {
    use Way::*;
    for (tag, _) in TAGS {
        for way in [NextOther, NextSame, RefKey, RefVersion] {
            for how in HOWS {
                for cold in [false, true] {
                    cross(tag, way, how, cold)
                        .map_err(|e| invalid(&format!("{tag:?} {way:?} {how:?} {cold}: {e}")))?;
                }
            }
        }
    }
    Ok(())
}

fn cross(tag: Tag, way: Way, how: How, cold: bool) -> Res {
    let at = format!("{tag:?} {way:?} {how:?}, cold: {cold}");
    let len = 2 * ROOM + 100;
    let own = entry_of(tag, 1, &bytes(len, 1))?;
    let version = (ek(1, 9), live(&bytes(len, 2))?);
    let key = entry_of(Tag::Live, 2, &bytes(len, 3))?;
    let twin = entry_of(Tag::Live, 3, &bytes(len, 1))?;
    let all = [&own, &version, &key, &twin].map(Clone::clone);
    let w = World::new(200, 3, &all)?;
    let was = exact(&w.pool, &w.dir)?;
    let mine = w.chain(&own.0)?;
    let theirs = w.chain(match way {
        Way::NextOther | Way::RefKey => &key.0,
        Way::NextSame => &twin.0,
        Way::RefVersion => &version.0,
    })?;
    let image = w.image()?;
    assert_eq!(image()?, was, "{at}: the image");

    // What may go first, each page proved, and who refuses the rest.
    let (mut due, mut by) = match way {
        Way::NextOther | Way::NextSame => {
            w.poke(mine[1], NEXT, &theirs[2].to_le_bytes())?;
            (mine[..2].to_vec(), OWNER_SAYS)
        }
        Way::RefKey | Way::RefVersion => {
            let first = theirs[0];
            w.refer(
                &own.0,
                &Named {
                    first,
                    ..w.named(&own.0)?
                },
            )?;
            (Vec::new(), CHECK_SAYS)
        }
    };
    if how == How::Drop && tag != Tag::ProvLive {
        // The newer version stands first in the leaf, and goes with its own entry.
        due.splice(..0, w.chain(&version.0)?);
        if way == Way::RefVersion {
            by = GONE;
        }
    }
    if cold {
        evict_everything(&w.pool)?;
    }
    w.events();
    let got = how.run(&w, &own);
    assert!(refused(&got, by), "{at}: {got:?}");
    if how.gated() {
        assert_eq!(w.pool.poison().class(), Some(Sqlstate::DataCorrupted));
    } else {
        assert_eq!(w.pool.poison().class(), None, "{at}");
        for (k, v) in [&version, &key, &twin] {
            assert!(w.tree().read_chain(&w.held(k)?)? == v[1..], "{at}");
        }
    }
    if how == How::Compare || !how.gated() {
        due.clear();
    }
    assert_eq!(w.freed(), due, "{at}: freed");
    assert_eq!(image()?, was, "{at}: the last image");
    Ok(())
}

/// *Summed:* a payload byte changed under a right page checksum. amcheck and a
/// compare with the value that was stored find it, a read serves it (§6.7 "Who
/// sums the bytes").
fn summed() -> Res {
    let data = bytes(2 * ROOM + 100, 1);
    for (tag, _) in TAGS {
        for page in 0..3 {
            let e = entry_of(tag, 1, &data)?;
            let w = World::new(200, 3, std::slice::from_ref(&e))?;
            assert_eq!(w.tree().insert(&e.0, &e.1, 0)?, Inserted::Identical);
            w.check()?;
            let x = w.chain(&e.0)?[page];
            let mut changed = data.clone();
            changed[page * ROOM + 9] ^= 0x40;
            w.poke(x, DATA + 9, &[changed[page * ROOM + 9]])?;
            evict_everything(&w.pool)?;
            assert!(w.tree().read_chain(&w.held(&e.0)?)? == changed);
            let got = How::Check.run(&w, &e);
            assert!(refused(&got, SUM_SAYS), "{tag:?} {page}: {got:?}");
            assert_eq!(w.pool.poison().class(), None);
            let got = How::Compare.run(&w, &e);
            assert!(refused(&got, SUM_SAYS), "{tag:?} {page}: {got:?}");
            assert_eq!(w.pool.poison().class(), Some(Sqlstate::DataCorrupted));
            assert_eq!(w.freed(), []);
        }
    }
    Ok(())
}

/// *Summed*, its last half: two values of one length and one CRC32C are
/// different, wherever they differ.
fn colliding() -> Res {
    let data = bytes(2 * ROOM + 100, 1);
    // The polynomial itself, x^32 first, the bits of a byte from the lowest: a
    // multiple of it changes no CRC32C.
    let poly = (1u64 | 0x82F6_3B78 << 1).to_le_bytes();
    for (tag, _) in TAGS {
        for at in [0, ROOM - 2, ROOM, 2 * ROOM - 5, data.len() - 5] {
            let mut other = data.clone();
            for (b, p) in other[at..].iter_mut().zip(&poly[..5]) {
                *b ^= p;
            }
            assert!(other != data && crc32c(&other) == crc32c(&data), "{at}");
            let e = entry_of(tag, 1, &data)?;
            let w = World::new(200, 3, std::slice::from_ref(&e))?;
            let got = How::Compare.run(&w, &entry_of(tag, 1, &other)?);
            assert!(refused(&got, OTHER_VALUE), "{tag:?} {at}: {got:?}");
        }
    }
    Ok(())
}

/// *Open:* what §6.7 "What stays open" says of (1), a reference to a chain of the
/// same bytes, and (2), a whole reference copied to another key.
fn open_cases() -> Res {
    let data = bytes(2 * ROOM + 100, 1);
    for (tag, _) in TAGS {
        for copied in [false, true] {
            let own = entry_of(tag, 1, &data)?;
            let there = if copied {
                bytes(ROOM + 1, 8)
            } else {
                data.clone()
            };
            let other = entry_of(Tag::Live, 2, &there)?;
            let w = World::new(200, 3, &[own.clone(), other.clone()])?;
            let theirs = w.chain(&other.0)?;
            w.refer(&own.0, &w.named(&other.0)?)?;
            evict_everything(&w.pool)?;
            for (k, _) in [&own, &other] {
                assert!(w.tree().read_chain(&w.held(k)?)? == there, "{tag:?}");
            }
            let got = How::Check.run(&w, &own);
            assert!(refused(&got, "more than once"), "{tag:?}: {got:?}");
            w.events();
            assert_eq!(w.tree().delete(&own.0)?, Deleted::Removed);
            assert_eq!(w.freed(), theirs, "{tag:?}");
            let got = How::Read.run(&w, &other);
            assert!(refused(&got, GONE), "{tag:?}: {got:?}");
        }
    }
    Ok(())
}

/// *Moved:* splits and packs copy the references whole, and every value reads.
fn moved() -> Res {
    let w = World::new(300, 4, &[])?;
    let data = |u: u64| bytes(3000 + 700 * (u as usize % 9), u as u8);
    let of = |u: u64| entry_of(TAGS[u as usize % 3].0, u, &data(u));
    // Between them entries that fill the leaves.
    let pad = |u: u64| Ok::<Entry, StoreError>((ek(u, 2), live(&[7; 300])?));
    for i in 0..90 {
        let u = i * 37 % 90;
        for (k, v) in [of(u)?, pad(u)?] {
            assert_eq!(w.tree().insert(&k, &v, 0)?, Inserted::New);
        }
    }
    let reads = |w: &World| -> Res {
        evict_everything(&w.pool)?;
        for u in 0..90 {
            let held = w.held(&of(u)?.0)?;
            assert!(w.tree().read_chain(&held)? == data(u), "{u}");
        }
        w.check()?;
        // The model sums every value too.
        exact(&w.pool, &w.dir).map(|_| ())
    };
    let seen = |is: fn(&TreeEvent) -> bool| w.events().iter().any(is);
    assert!(seen(|e| matches!(e, TreeEvent::PlanReady { .. })), "splits");
    reads(&w)?;
    for u in 0..90 {
        assert_eq!(w.tree().delete(&pad(u)?.0)?, Deleted::Removed);
    }
    assert!(seen(|e| matches!(e, TreeEvent::PackReady { .. })), "packs");
    reads(&w)
}

// ---------------------------------------------------------------------------
// Every field, every value: the crate against the model
// ---------------------------------------------------------------------------

/// One change of one field.
#[derive(Debug, Clone)]
enum Damage {
    /// Page `x`, which is entry `e`'s, at an offset; which field that is.
    Page(usize, u64, usize, Vec<u8>, &'static str),
    /// Entry `e`'s reference, and which field of it.
    Refer(usize, Named, &'static str),
}

/// The model's store: chains of three pages, two of them with the same bytes and
/// one that differs in its last page, of two pages and of one, two with the same
/// bytes. LPIDs of a tree page, a freed page, and two leaked ends of an earlier
/// chain, which has the first LPID of the first one and once its bytes.
struct Field {
    w: World,
    entries: Vec<Entry>,
    chains: Vec<Vec<u64>>,
    leaked: [u64; 4],
    free: u64,
}

fn field() -> Res<Field> {
    let long = bytes(2 * ROOM + 100, 1);
    let mut near = long.clone();
    near[2 * ROOM + 3] ^= 1;
    let one = bytes(ROOM - 9, 3);
    let values = [
        long.clone(),
        near,
        long,
        bytes(ROOM + 100, 4),
        one.clone(),
        one,
        bytes(ROOM - 9, 5),
    ];
    let entries = (1..)
        .zip(&values)
        .map(|(u, v)| entry_of(TAGS[u as usize % 3].0, u, v))
        .collect::<Res<Vec<_>>>()?;
    let w = World::new(100, 3, &entries)?;
    let chains = entries
        .iter()
        .map(|e| w.chain(&e.0))
        .collect::<Res<Vec<_>>>()?;
    let mut leaked = [0; 4];
    for x in &mut leaked {
        *x = fresh_page(&w.pool)?;
    }
    for (i, x) in leaked.into_iter().enumerate() {
        let (pair, from) = (i / 2, chains[0][1 + i % 2]);
        let mut p = w.page(from).ok_or_else(|| invalid("no page"))?;
        if i % 2 == 0 {
            p[NEXT..INDEX].copy_from_slice(&leaked[i + 1].to_le_bytes());
        }
        if pair == 1 {
            p[CHECK] ^= 1;
            p[DATA] ^= 1;
        }
        let epoch = w.pool.epoch()?;
        rewrite(&w.pool, x, |page| {
            page.copy_from_slice(&p);
            page::write_header(page, page::Kind::Overflow, x, epoch)
        })?;
    }
    let free = fresh_page(&w.pool)?;
    btree_wb_support::free_lpid(&w.pool, free, FANOUT)?;
    // Loaded again, a leaked page is an overflow page by the page table too.
    evict_everything(&w.pool)?;
    w.events();
    Ok(Field {
        w,
        entries,
        chains,
        leaked,
        free,
    })
}

impl Field {
    fn damages(&self) -> Res<Vec<Damage>> {
        let mut out = Vec::new();
        let mut lpids: Vec<u64> = self.chains.concat();
        lpids.extend(self.leaked);
        lpids.extend([0, self.w.x, self.free, self.free + 50, u64::MAX]);
        let named = self
            .entries
            .iter()
            .map(|e| self.w.named(&e.0))
            .collect::<Res<Vec<_>>>()?;
        let mut checks: Vec<u32> = named.iter().map(|n| n.check).collect();
        checks.extend([0, u32::MAX, named[0].check ^ 1]);
        for (e, chain) in self.chains.iter().enumerate() {
            for x in chain {
                let page = self.w.page(*x).ok_or_else(|| invalid("no page"))?;
                let mut add = |at: usize, with: &[u8], what| {
                    if page[at..at + with.len()] != *with {
                        out.push(Damage::Page(e, *x, at, with.to_vec(), what));
                    }
                };
                add(4, &[3], "kind");
                add(8, &(x + 1).to_le_bytes(), "id");
                for to in &lpids {
                    add(NEXT, &to.to_le_bytes(), "next");
                    add(OWNER, &to.to_le_bytes(), "owner");
                }
                for i in (0..4).chain([u32::MAX]) {
                    add(INDEX, &i.to_le_bytes(), "index");
                }
                for n in [0, 1, 99, 100, 101, 4035, 4043, 4044, 4045, u32::MAX] {
                    add(USED, &n.to_le_bytes(), "used");
                }
                for c in &checks {
                    add(CHECK, &c.to_le_bytes(), "value_check");
                }
                add(DATA + 1, &[!page[DATA + 1]], "payload");
            }
        }
        for (e, own) in named.iter().enumerate() {
            let mut add = |to: Named, what| {
                if to != *own {
                    out.push(Damage::Refer(e, to, what));
                }
            };
            for first in &lpids {
                add(
                    Named {
                        first: *first,
                        ..own.clone()
                    },
                    "first",
                );
            }
            let lens = named.iter().flat_map(|n| [n.len, n.len - 1, n.len + 1]);
            for len in lens.chain([0, u64::MAX, 1 << 40, 3 * ROOM as u64 + 1]) {
                add(Named { len, ..own.clone() }, "len");
            }
            for check in &checks {
                add(
                    Named {
                        check: *check,
                        ..own.clone()
                    },
                    "check",
                );
            }
            for other in &named {
                add(
                    Named {
                        head: own.head.clone(),
                        ..other.clone()
                    },
                    "whole",
                );
            }
        }
        Ok(out)
    }

    /// Do `d`, and give what undoes it.
    fn apply(&self, d: &Damage) -> Res<Damage> {
        match d {
            Damage::Page(e, x, at, with, what) => {
                let page = self.w.page(*x).ok_or_else(|| invalid("no page"))?;
                let was = page[*at..at + with.len()].to_vec();
                self.w.poke(*x, *at, with)?;
                Ok(Damage::Page(*e, *x, *at, was, what))
            }
            Damage::Refer(e, to, what) => {
                let was = self.w.named(&self.entries[*e].0)?;
                self.w.refer(&self.entries[*e].0, to)?;
                Ok(Damage::Refer(*e, was, what))
            }
        }
    }

    /// Entry `e`'s bytes as the caller gave them.
    fn data(&self, e: usize) -> &[u8] {
        let v = &self.entries[e].1;
        &v[if v[0] == 6 { 22 } else { 1 }..]
    }
}

/// Every field of every chain page and of every reference takes each value the
/// other pages and references have there, and values that nothing has. A read
/// answers what the model of §6.7 answers, for every entry; amcheck finds each
/// damage; a delete frees the pages the model passed and no other. What the model
/// passes although it is wrong is §6.7's list of what stays open.
#[test]
fn every_field_is_judged_as_the_model_says() {
    let f = field().unwrap();
    let damages = f.damages().unwrap();
    let mut open = BTreeSet::new();
    let reached = f.w.tree().pages().unwrap();
    for d in &damages {
        let undo = f.apply(d).unwrap();
        for (i, e) in f.entries.iter().enumerate() {
            let named = f.w.named(&e.0).unwrap();
            let (pages, data, whole) = named.walk(&|x| f.w.page(x));
            match f.w.tree().read_chain(&f.w.held(&e.0).unwrap()) {
                Ok(got) => assert!(whole && got == data, "{d:?}, entry {i}"),
                Err(StoreError::Corrupt(_)) => assert!(!whole, "{d:?}, entry {i}"),
                Err(e) => panic!("{d:?}, entry {i}: {e:?}"),
            }
            if whole && (pages != f.chains[i] || data != f.data(i)) {
                let (Damage::Page(_, _, _, _, what) | Damage::Refer(_, _, what)) = d;
                let others: BTreeSet<u64> = f.chains.concat().into_iter().collect();
                let own: BTreeSet<u64> = f.chains[i].iter().copied().collect();
                let takes = pages.iter().any(|x| others.contains(x) && !own.contains(x));
                open.insert((*what, data != f.data(i), takes));
            }
        }
        let found = match f.w.tree().pages() {
            Err(StoreError::Corrupt(_)) => f.w.tree().check().is_err(),
            Err(e) => panic!("{d:?}: {e:?}"),
            // Leaked pages in the place of its own: what is in use is not what
            // is reached.
            Ok(pages) => pages != reached,
        };
        assert!(found, "amcheck does not find {d:?}");
        assert_eq!(f.w.pool.poison().class(), None, "{d:?}");
        f.apply(&undo).unwrap();
    }
    assert!(f.w.tree().check().is_ok());
    // (field, other bytes served, another value's pages taken)
    let list = [
        ("first", false, true),   // (1)
        ("next", false, false),   // (6)
        ("payload", true, false), // (5)
        ("whole", false, true),   // (2), of the same bytes
        ("whole", true, true),    // (2)
    ];
    assert_eq!(open, BTreeSet::from(list));
    println!("{} damages", damages.len());

    for d in &damages {
        let f = field().unwrap();
        f.apply(d).unwrap();
        let (Damage::Page(e, ..) | Damage::Refer(e, ..)) = d;
        let key = &f.entries[*e].0;
        let before = used(&f.w.pool).unwrap();
        let (pages, _, whole) = f.w.named(key).unwrap().walk(&|x| f.w.page(x));
        f.w.events();
        match f.w.tree().delete(key) {
            Ok(Deleted::Removed) => assert!(whole, "{d:?}"),
            Err(StoreError::Corrupt(_)) => {
                assert!(!whole, "{d:?}");
                assert_eq!(f.w.pool.poison().class(), Some(Sqlstate::DataCorrupted));
            }
            other => panic!("{d:?}: {other:?}"),
        }
        assert_eq!(f.w.freed(), pages, "{d:?}");
        let gone = before.difference(&used(&f.w.pool).unwrap()).count();
        assert_eq!(gone, pages.len(), "{d:?}");
    }
}

// ---------------------------------------------------------------------------
// A replay, the least pool, the golden bytes
// ---------------------------------------------------------------------------

/// A replay's insert (§14 step 4) over an image that holds the entry and only a
/// part of its value: one page of the chain, whichever it is, is not mapped. It
/// answers neither "identical" nor "different" but XX001; a put over it does so
/// too, and frees no page past the hole. Over an image with the whole value it
/// changes nothing, and over one without the entry it builds the chain.
#[test]
fn a_replay_over_a_part_of_a_value() {
    let run = |tag: Tag, hole: Option<usize>, how: How| -> Res {
        let e = entry_of(tag, 1, &bytes(3 * ROOM + 9, 1))?;
        let w = World::new(200, 3, std::slice::from_ref(&e))?;
        let chain = w.chain(&e.0)?;
        assert_eq!(chain.len(), 4);
        evict_everything(&w.pool)?;
        if let Some(i) = hole {
            let gate = w.pool.gate_shared()?;
            let map = PageKey::MapLeaf(chain[i] / FANOUT);
            let _leaf = pin(&w.pool, map, &Hold::gated(&gate))?;
            w.pool.set_entry(chain[i], Ref::NULL, &gate)?;
        }
        w.events();
        let got = how.run(&w, &e);
        let freed = w.freed();
        match hole {
            Some(i) => {
                assert!(refused(&got, GONE), "{tag:?} {i} {how:?}: {got:?}");
                assert_eq!(w.pool.poison().class(), Some(Sqlstate::DataCorrupted));
                let due = if how == How::Compare { 0 } else { i };
                assert_eq!(freed, chain[..due], "{tag:?} {i} {how:?}");
            }
            None => {
                got?;
                assert_eq!(freed, [], "{tag:?} {how:?}");
                assert_eq!(w.tree().insert(&e.0, &e.1, 0)?, Inserted::Identical);
                exact(&w.pool, &w.dir)?;
                assert_eq!(w.tree().delete(&e.0)?, Deleted::Removed);
                assert_eq!(w.tree().insert(&e.0, &e.1, 0)?, Inserted::New);
                exact(&w.pool, &w.dir)?;
            }
        }
        Ok(())
    };
    for (tag, _) in TAGS {
        run(tag, None, How::Compare).unwrap();
        for hole in 0..4 {
            for how in [How::Compare, How::Replace, How::Delete] {
                run(tag, Some(hole), how).unwrap();
            }
        }
    }
}

/// The least pool, one caller at the floor: values of 1 MiB, 260 pages, under each
/// tag, are built, read, compared, checked, replaced, deleted and dropped.
#[test]
fn long_values_in_the_least_pool() {
    let run = || -> Res {
        let w = World::new(f_min(1, 3), 3, &[])?;
        let data = bytes(1 << 20, 1);
        let mut all = Vec::new();
        for (u, (tag, _)) in (1..).zip(TAGS) {
            let e = entry_of(tag, u, &data)?;
            assert_eq!(w.tree().insert(&e.0, &e.1, 0)?, Inserted::New);
            assert_eq!(w.chain(&e.0)?.len(), 260);
            assert!(w.tree().read_chain(&w.held(&e.0)?)? == data);
            assert_eq!(w.tree().insert(&e.0, &e.1, 0)?, Inserted::Identical);
            all.push(e);
        }
        w.check()?;
        let new = entry_of(TAGS[1].0, 2, &bytes(1 << 20, 2))?;
        w.events();
        assert_eq!(w.tree().put(&new.0, &new.1, 0, Over::Any)?, Put::Replaced);
        assert_eq!(w.freed().len(), 260);
        assert_eq!(w.tree().delete(&all[0].0)?, Deleted::Removed);
        assert_eq!(w.freed().len(), 260);
        exact(&w.pool, &w.dir)?;
        w.drop_x()?;
        exact(&w.pool, &w.dir)?;
        Ok(())
    };
    run().unwrap();
}

/// The bytes `hex` spells.
fn hex(hex: &str) -> Vec<u8> {
    let digits: Vec<u32> = hex.chars().filter_map(|c| c.to_digit(16)).collect();
    digits.chunks(2).map(|d| (d[0] * 16 + d[1]) as u8).collect()
}

/// A chain of two pages as it lies in the image, and the entry values of tags 4
/// and 8, against bytes that a program of its own computed from S-STORE §3.1, §6.7
/// and §7.3 (Python; its text is in card A-5-OWNER). The first page's are its
/// first 52, whose checksum covers the rest; the last page's all that are not 0.
#[test]
fn golden_bytes_of_a_chain() {
    const PAGE_2: &str = "840770a6 05000000 02000000 00000000 01000000 00000000 03000000 00000000 00000000 cc0f0000 02000000 00000000 957aca0f";
    const PAGE_3: &str = "\
        2b4e6f57 05000000 03000000 00000000 01000000 00000000 00000000 00000000 01000000 24000000 02000000 00000000 957aca0f 979ea5ac b3bac1c8 cfd6dde4 ebf2f900 070e151c 232a3138 3f464d54 5b626970 777e858c";
    const TAG_4: &str = "04f00f00 00000000 00020000 00000000 00957aca 0f";
    const TAG_8: &str = "08070000 00080706 05040302 01090000 000a0000 0001f00f 00000000 00000400 00000000 0000957a ca0f";
    let run = || -> Res {
        let data: Vec<u8> = (0..ROOM + 36).map(|i| (7 * i + 3) as u8).collect();
        let (file, pool) = store_at_floor::<StdPrimitives>(100, FANOUT, 1, 3)?;
        let tree = BTree::create(&pool)?;
        assert_eq!(tree.root(), 1);
        let head = [
            &7u32.to_le_bytes()[..],
            &0x0102_0304_0506_0708u64.to_le_bytes(),
            &9u32.to_le_bytes(),
            &10u32.to_le_bytes(),
            &[1],
            &data,
        ]
        .concat();
        let prov = entry::encode_value(Tag::ProvLive, &head)?;
        for (key, value, golden) in [
            (ek(1, 9), live(&data)?, TAG_4),
            (ek(2, u64::MAX), prov, TAG_8),
        ] {
            tree.insert(&key, &value, 0)?;
            assert_eq!(tree.get(&key)?, Some(hex(golden)));
        }
        s1_flip(&pool)?;
        let at = wb_support::ckpt::s1_checkpoint(&pool)?;
        let pages = s2_tree_pages(&file, at, &geometry(FANOUT)?).map_err(|e| invalid(&e))?;
        let mut first = hex(PAGE_2);
        first.extend(&data[..ROOM]);
        let mut last = hex(PAGE_3);
        assert_eq!((first.len(), last.len()), (PS as usize, 88));
        last.resize(PS as usize, 0);
        assert!(pages.get(&2) == Some(&first), "{:02x?}", &pages[&2][..52]);
        assert!(pages.get(&3) == Some(&last), "{:02x?}", &pages[&3][..88]);
        Ok(())
    };
    run().unwrap();
}
