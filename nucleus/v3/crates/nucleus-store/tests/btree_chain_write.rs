//! The writer's side of overflow chains (S-STORE §6.7): the build inside an
//! insert (card A-5-B), the compare of an entry that is there already (card
//! A-5-E), the replace, the delete and the free (card A-5-C), and what each
//! does with a damaged reference while it holds the entry's leaf.

mod btree_support;
mod btree_wb_support;
mod wb_support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};

use btree_support::{Cell, FANOUT, Shape, ek};
use btree_wb_support::{
    PS, build, evict_everything, geometry, invalid, leak_check, pages_of, pin, s2_tree_pages,
    store_at_floor,
};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Deleted, Inserted, Over, Put, TreeEvent};
use nucleus_store::buf::{Hold, HookPoint, PageKey, PinOutcome, Pool};
use nucleus_store::entry::{self, Tag};
use nucleus_store::latch::{Holders, LatchInfo};
use nucleus_store::overflow::{self, Reference};
use nucleus_store::page;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::WbFile;
use wb_support::ckpt::s1_checkpoint;
use wb_support::drive::s1_flip;

type Wb = (Arc<WbFile>, Arc<Pool<WbFile, StdPrimitives>>);

fn wb(fanout: u64) -> Result<Wb, StoreError> {
    let (file, pool) = store_at_floor(34, fanout, 1, 3)?;
    Ok((file, Arc::new(pool)))
}

/// `n` bytes no two of which windows repeat soon.
fn bytes(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u32).wrapping_mul(2_654_435_761).to_le_bytes()[3] ^ seed)
        .collect()
}

fn live(data: &[u8]) -> Result<Vec<u8>, StoreError> {
    entry::encode_value(Tag::Live, data)
}

fn prov(n: u64, seq: u32, data: &[u8]) -> Result<Vec<u8>, StoreError> {
    let mut body = Vec::new();
    body.extend_from_slice(&7u32.to_le_bytes());
    body.extend_from_slice(&n.to_le_bytes());
    body.extend_from_slice(&seq.to_le_bytes());
    body.extend_from_slice(&seq.to_le_bytes());
    body.push(0);
    body.extend_from_slice(data);
    entry::encode_value(Tag::ProvLive, &body)
}

/// A guard whatever panicked under the lock before.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

type Tree<'p> = BTree<'p, WbFile, StdPrimitives>;

fn data_of(tree: &Tree<'_>, key: &[u8]) -> Result<Vec<u8>, StoreError> {
    let raw = tree
        .get(key)?
        .ok_or_else(|| invalid("the entry is absent"))?;
    tree.read_chain(&raw)
}

/// Every page of the tree and its chains, raw.
fn raw(
    pool: &Pool<WbFile, StdPrimitives>,
    root: u64,
) -> Result<BTreeMap<u64, Vec<u8>>, StoreError> {
    pages_of(pool, root)?
        .into_iter()
        .map(|x| {
            let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
            let g = p.latch_shared()?;
            Ok((x, g[page::PAGE_HEADER..].to_vec()))
        })
        .collect()
}

fn dirty_in(pool: &Pool<WbFile, StdPrimitives>, root: u64, e: u32) -> Result<(), StoreError> {
    for x in pages_of(pool, root)? {
        let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
        let g = p.latch_shared()?;
        assert!(
            g.is_dirty() && g.content_epoch() == e,
            "page {x} is dirty in {e}"
        );
    }
    Ok(())
}

fn image(w: &Wb, fanout: u64) -> Result<BTreeMap<u64, Vec<u8>>, StoreError> {
    let root = s1_checkpoint(&w.1)?;
    Ok(s2_tree_pages(&w.0, root, &geometry(fanout)?)
        .map_err(|e| invalid(&e))?
        .into_iter()
        .map(|(x, b)| (x, b[page::PAGE_HEADER..].to_vec()))
        .collect())
}

/// Both sides of `V_INLINE` and of a page boundary, read back hot and cold,
/// at page size 4096; then the bound at every page size.
#[test]
fn chain_round_trip() {
    let v = page::v_inline(PS as usize);
    let room = overflow::payload(PS as usize);
    let w = wb(FANOUT).unwrap();
    let tree = BTree::create(&w.1).unwrap();
    let lens = [
        v - 1,
        v,
        room - 1,
        room,
        room + 1,
        3 * room,
        3 * room + 1,
        1 << 20,
    ];
    for (u, len) in lens.into_iter().enumerate() {
        let d = bytes(len, u as u8);
        let key = ek(u as u64, 9);
        assert_eq!(
            tree.insert(&key, &live(&d).unwrap(), 0).unwrap(),
            Inserted::New
        );
        let got = tree.get(&key).unwrap().unwrap();
        if len < v {
            assert_eq!(got, live(&d).unwrap());
        } else {
            let view = entry::decode_value(&got).unwrap();
            assert_eq!(view.tag, Tag::Chain);
            assert_eq!(view.body[..8], (len as u64).to_le_bytes());
            assert!(tree.read_chain(&got).unwrap() == d, "{len}");
        }
    }
    // Tags 2 and 6 become 5 and 8, the provisional header kept (§7.3).
    let changed = entry::encode_value(Tag::LiveKeyChanged, &bytes(v, 1)).unwrap();
    let owned = prov(3, 4, &bytes(v, 2)).unwrap();
    for (key, value, tag, head) in [
        (ek(20, 9), changed, Tag::ChainKeyChanged, 0),
        (owner(), owned, Tag::ProvChain, entry::PROV_HEAD),
    ] {
        let data = &value[1 + head..];
        assert_eq!(tree.insert(&key, &value, 0).unwrap(), Inserted::New);
        let got = tree.get(&key).unwrap().unwrap();
        assert_eq!((got[0], got.len()), (tag as u8, 21 + head));
        assert_eq!(got[1..=head], value[1..=head], "{tag:?}");
        assert_eq!(got[1 + head..][..8], (data.len() as u64).to_le_bytes());
        assert!(tree.read_chain(&got).unwrap() == data, "{tag:?}");
    }
    evict_everything(&w.1).unwrap();
    for (u, len) in lens.into_iter().enumerate().skip(1) {
        assert!(data_of(&tree, &ek(u as u64, 9)).unwrap() == bytes(len, u as u8));
    }
    tree.check().unwrap();
    leak_check(&w.1, &[tree.root()]).unwrap();
}

/// An entry that is there and differs in the length, the tag, the
/// provisional header or the form is XX001 before its chain is read (§9.1).
/// Last, a new entry whose chain meets a live page under a free LPID is XX001
/// too.
#[test]
fn chain_reinsert_is_refused() {
    let d = bytes(9000, 1);
    let old = live(&d).unwrap();
    let changed = entry::encode_value(Tag::LiveKeyChanged, &d).unwrap();
    let mine = prov(1, 2, &d).unwrap();
    let (key, own) = (ek(1, 9), owner());
    let bad = Sqlstate::DataCorrupted;
    for (name, key, old, new, class) in [
        (
            "the length",
            &key,
            &old,
            live(&bytes(9001, 1)).unwrap(),
            bad,
        ),
        ("the form", &key, &old, live(&bytes(10, 1)).unwrap(), bad),
        ("the tag", &key, &old, changed, bad),
        ("the header", &own, &mine, prov(1, 3, &d).unwrap(), bad),
    ] {
        let w = wb(FANOUT).unwrap();
        let events: Arc<Mutex<Vec<TreeEvent>>> = Arc::default();
        let sink = events.clone();
        let tree = BTree::create(&w.1).unwrap();
        tree.insert(key, old, 0).unwrap();
        let tree = tree.with_hook(Arc::new(move |e: &TreeEvent| lock(&sink).push(e.clone())));
        let before = w.1.lpid_stats().unwrap();
        tree.insert(key, &new, 0).unwrap_err();
        assert_eq!(w.1.poison().class(), Some(class), "{name}");
        assert_eq!(w.1.lpid_stats().unwrap(), before, "{name}");
        assert!(!lock(&events).contains(&TreeEvent::FirstMutation), "{name}");
    }
    build_meets_a_live_page().unwrap();
}

/// §9.1: the identical entry is compared by its chain's bytes, cold, and
/// changes nothing, under tags 4, 5 and 8; one byte of the last page
/// different is XX001.
#[test]
fn chain_identical_and_different() {
    let (d, mut other) = (bytes(9000, 1), bytes(9000, 1));
    other[8999] ^= 1;
    let moved = |data: &[u8]| entry::encode_value(Tag::LiveKeyChanged, data);
    for (key, value, different) in [
        (ek(1, 9), live(&d).unwrap(), live(&other).unwrap()),
        (ek(1, 9), moved(&d).unwrap(), moved(&other).unwrap()),
        (
            owner(),
            prov(1, 2, &d).unwrap(),
            prov(1, 2, &other).unwrap(),
        ),
    ] {
        let w = wb(FANOUT).unwrap();
        let tree = BTree::create(&w.1).unwrap();
        tree.insert(&key, &value, 0).unwrap();
        evict_everything(&w.1).unwrap();
        let before = w.1.lpid_stats().unwrap();
        assert_eq!(tree.insert(&key, &value, 0).unwrap(), Inserted::Identical);
        assert_eq!(w.1.lpid_stats().unwrap(), before);
        assert_eq!(w.1.poison().class(), None);
        tree.insert(&key, &different, 0).unwrap_err();
        assert_eq!(w.1.poison().class(), Some(Sqlstate::DataCorrupted));
        assert_eq!(w.1.lpid_stats().unwrap(), before);
    }
}

/// §6.7 "Comparing": a value of the stored length and other bytes has another
/// check, so the compare says "different" and reads no page of the cold chain,
/// whichever page the difference is in.
#[test]
fn chain_compare_stops_at_a_difference() {
    let d = bytes(5 * 4044, 1);
    for at in [0usize, 2, 4] {
        let w = wb(FANOUT).unwrap();
        let tree = BTree::create(&w.1).unwrap();
        let key = ek(1, 9);
        tree.insert(&key, &live(&d).unwrap(), 0).unwrap();
        assert_eq!(pages_of(&w.1, tree.root()).unwrap().len(), 6);
        evict_everything(&w.1).unwrap();
        let read = Arc::new(AtomicUsize::new(0));
        let (sum, root) = (Arc::clone(&read), tree.root());
        w.1.set_hook(Some(Arc::new(move |point, key, _| {
            if point == HookPoint::LoadPublished && matches!(key, PageKey::Lpid(x) if x != root) {
                sum.fetch_add(1, Relaxed);
            }
        })));
        let mut other = d.clone();
        other[at * 4044] ^= 1;
        let e = tree.insert(&key, &live(&other).unwrap(), 0).unwrap_err();
        w.1.set_hook(None);
        assert!(refused(&e, "holds a different value"), "{at}: {e:?}");
        assert_eq!(read.load(Relaxed), 0, "a difference in page {at}");
        assert_eq!(w.1.poison().class(), Some(Sqlstate::DataCorrupted));
    }
}

/// Run `op` on this thread. At its pin number `nth` of LPID `x` another
/// thread latches that page exclusively and keeps it until `op` has
/// returned; `nth` 0 is no such thread. `own` is how many pins of `x`, each
/// with a request for its latch, the descent makes: one request more ends the
/// test, before it can wait, and one pin more is let go only once the store
/// is marked (§9.2 item 1).
fn against_holder(
    pool: &Arc<Pool<WbFile, StdPrimitives>>,
    x: u64,
    nth: usize,
    own: usize,
    op: impl FnOnce(),
) -> Result<(), StoreError> {
    let me = std::thread::current().id();
    let (go, start) = mpsc::channel::<()>();
    let (held, ready) = mpsc::channel::<()>();
    let (done, ended) = mpsc::channel::<()>();
    let (go, ready) = (Mutex::new(go), Mutex::new(ready));
    let (pins, latches) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let early = Arc::new(AtomicBool::new(false));
    let (unmarked, poison) = (Arc::clone(&early), Arc::clone(pool.poison()));
    std::thread::scope(|scope| {
        let holder = scope.spawn(move || -> Result<bool, StoreError> {
            if start.recv().is_err() {
                return Ok(false);
            }
            let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
            let g = p.latch_exclusive()?;
            held.send(()).map_err(|_| invalid("nobody inserts"))?;
            // Ends when `done` is dropped.
            let _ = ended.recv();
            drop(g);
            Ok(true)
        });
        pool.set_hook(Some(Arc::new(move |point, key, _| {
            if key != PageKey::Lpid(x) || std::thread::current().id() != me {
                return;
            }
            if point == HookPoint::Pinned && pins.fetch_add(1, Relaxed) + 1 == nth {
                let met = lock(&go).send(()).is_ok() && lock(&ready).recv().is_ok();
                assert!(met, "the page was not latched");
            }
            if point == HookPoint::LatchTaking {
                let asked = latches.fetch_add(1, Relaxed) + 1;
                assert!(asked <= own, "it asks for the latch of LPID {x}");
            }
            if point == HookPoint::Unpinned && pins.load(Relaxed) > own && poison.class().is_none()
            {
                unmarked.store(true, Relaxed);
            }
        })));
        let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(op));
        // Drops the hook's senders, so that the holder ends whatever `op` did.
        pool.set_hook(None);
        drop(done);
        let latched = holder.join();
        if let Err(p) = ran {
            std::panic::resume_unwind(p);
        }
        let latched = latched.map_err(|_| invalid("the holder panicked"))??;
        assert_eq!(latched, nth > 0, "LPID {x}: the holder");
        assert!(!early.load(Relaxed), "LPID {x} is let go before the mark");
        Ok(())
    })
}

/// A tree of two leaves, LPIDs 1 and 2 under the root 3, whose first leaf
/// holds at `ek(1, 9)` a chain of `data` that names LPID `first`; LPID
/// 4 is another tree's leaf, and 5 is free with its frame resident. The leaf
/// has room for the largest cell and stays over `U/4` without one, so that an
/// insert and a delete release the root when they latch the leaf.
fn crossed(data: &[u8], first: u64) -> Result<Wb, StoreError> {
    let w = wb(FANOUT)?;
    let built = Reference::to_build(data)?;
    let chain = entry::encode_value(Tag::Chain, &Reference { first, ..built }.to_bytes())?;
    let cell = |u: u64, value: Vec<u8>| Cell {
        key: ek(u, 9),
        value,
    };
    let fat = || live(&[0x5A; 600]);
    let left = Shape::leaf(vec![
        cell(1, chain),
        cell(2, fat()?),
        cell(3, fat()?),
        cell(4, fat()?),
        cell(5, fat()?),
    ]);
    let right = Shape::leaf(vec![cell(9, live(b"r")?), cell(10, live(b"r")?)]);
    let root = build(&w.1, &Shape::inner(vec![(left, ek(9, u64::MAX))], right))?;
    assert_eq!(root, 3);
    for x in [4, 5] {
        assert_eq!(btree_wb_support::fresh_page(&w.1)?, x);
    }
    btree_wb_support::free_lpid(&w.1, 5, FANOUT)?;
    Ok(w)
}

/// Who refuses a damaged reference, by its words: `chain::of_held`, while the
/// path is held and before a pin; or the walk, by the look at a page of
/// another kind or freed, or by a pin that finds none.
const NAMED: &str = "reference names LPID";
const LOOKED: &str = "page or another page's image";
const GONE: &str = "is unmapped or freed";

/// What `crossed`'s reference names; the caller's pin of it that the walk
/// makes, 0 for no other thread; the descent's own pins of it; the refusal.
const CROSSED: [(u64, usize, usize, &str); 8] = [
    (3, 2, 1, LOOKED),
    (2, 1, 0, LOOKED),
    (4, 1, 0, LOOKED),
    (5, 0, 0, GONE),
    (99, 0, 0, GONE),
    (1, 0, 1, NAMED),
    (0, 0, 0, NAMED),
    (u64::MAX, 0, 0, NAMED),
];

/// `e` is XX001 in the words `by`.
fn refused(e: &StoreError, by: &str) -> bool {
    matches!(e, StoreError::Corrupt(why) if why.contains(by))
}

/// A tree of one leaf, LPID 1, whose entry at `ek(1, 9)` holds `v` in a chain
/// of the pages 2, 3 and 4, of which the first names the leaf as the next.
fn turned_to_its_leaf(v: &[u8]) -> Result<Wb, StoreError> {
    let w = wb(FANOUT)?;
    let tree = BTree::create(&w.1)?;
    tree.insert(&ek(1, 9), v, 0)?;
    assert_eq!(pages_of(&w.1, tree.root())?.len(), 4);
    btree_wb_support::rewrite(&w.1, 2, |page| {
        page[page::PAGE_HEADER..][..8].copy_from_slice(&1u64.to_le_bytes());
        Ok(())
    })?;
    Ok(w)
}

/// §6.7 "Format", §15's CHAIN-KIND-AFTER-LATCH, the compare's half: a
/// reference that names a tree page is refused under the leaf's latch with no
/// request for that page's, whoever holds it: XX001, and the store is
/// poisoned. So it is for the entry's own leaf, whose latch it holds, named
/// by the entry or by a page of its chain.
#[test]
fn chain_compare_waits_for_no_tree_page() {
    let v = live(&bytes(5000, 1)).unwrap();
    for (x, nth, own, by) in CROSSED {
        let w = crossed(&bytes(5000, 1), x).unwrap();
        let tree = BTree::at(&w.1, 3);
        against_holder(&w.1, x, nth, own, || {
            let e = tree.insert(&ek(1, 9), &v, 0).unwrap_err();
            assert!(refused(&e, by), "{x}: {e:?}");
        })
        .unwrap();
        assert_eq!(w.1.poison().class(), Some(Sqlstate::DataCorrupted), "{x}");
        assert!(tree.get(&ek(9, 9)).is_err(), "{x}: the store is stopped");
    }
    let v = live(&bytes(9000, 1)).unwrap();
    let w = turned_to_its_leaf(&v).unwrap();
    against_holder(&w.1, 1, 0, 1, || {
        let e = BTree::at(&w.1, 1).insert(&ek(1, 9), &v, 0).unwrap_err();
        assert!(refused(&e, LOOKED), "{e:?}");
    })
    .unwrap();
    assert_eq!(w.1.poison().class(), Some(Sqlstate::DataCorrupted));
}

/// Run `op`, which walks a chain with its leaf held: at its request for the
/// latch of the chain page `x`, after the look, another thread frees `x`,
/// which only a second reference to it can bring about. `op` answers XX001,
/// and the mark comes before the page is let go (§9.2 item 1).
fn freed_after_the_look(
    pool: &Arc<Pool<WbFile, StdPrimitives>>,
    x: u64,
    op: impl FnOnce() -> StoreError,
) {
    let me = std::thread::current().id();
    let freed = Arc::new(AtomicBool::new(false));
    let (once, other) = (Arc::clone(&freed), Arc::clone(pool));
    let early = Arc::new(AtomicBool::new(false));
    let unmarked = Arc::clone(&early);
    pool.set_hook(Some(Arc::new(move |point, key, _| {
        if point == HookPoint::Unpinned
            && key == PageKey::Lpid(x)
            && std::thread::current().id() == me
            && other.poison().class().is_none()
        {
            unmarked.store(true, Relaxed);
        }
        if point == HookPoint::LatchTaking
            && key == PageKey::Lpid(x)
            && std::thread::current().id() == me
            && !once.swap(true, Relaxed)
        {
            let ran = std::thread::scope(|s| {
                s.spawn(|| btree_wb_support::free_lpid(&other, x, FANOUT))
                    .join()
            });
            assert!(matches!(ran, Ok(Ok(_))), "the page was not freed");
        }
    })));
    let e = op();
    pool.set_hook(None);
    assert!(freed.load(Relaxed), "the walk asked for no latch");
    assert!(!early.load(Relaxed), "the page is let go before the mark");
    assert!(matches!(e, StoreError::Corrupt(_)), "{e:?}");
    assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
}

/// A tree whose one entry, at `ek(1, 9)`, has a chain of two pages, and the
/// LPID of one of them.
fn one_chain(v: &[u8]) -> Result<(Wb, u64, u64), StoreError> {
    let w = wb(FANOUT)?;
    let root = BTree::create(&w.1)?.root();
    BTree::at(&w.1, root).insert(&ek(1, 9), v, 0)?;
    let x = pages_of(&w.1, root)?.into_iter().find(|x| *x != root);
    Ok((w, root, x.ok_or_else(|| invalid("no chain page"))?))
}

/// The compare: XX001, not `Identical`.
#[test]
fn chain_compare_sees_a_page_freed_after_the_look() {
    let v = live(&bytes(5000, 1)).unwrap();
    let (w, root, x) = one_chain(&v).unwrap();
    let tree = BTree::at(&w.1, root);
    freed_after_the_look(&w.1, x, || tree.insert(&ek(1, 9), &v, 0).unwrap_err());
}

/// The free, of a delete and of a put: no page is freed twice.
#[test]
fn chain_free_sees_a_page_freed_after_the_look() {
    let v = live(&bytes(5000, 1)).unwrap();
    let new = live(b"new").unwrap();
    for put in [false, true] {
        let (w, root, x) = one_chain(&v).unwrap();
        let tree = BTree::at(&w.1, root);
        freed_after_the_look(&w.1, x, || {
            if put {
                tree.put(&ek(1, 9), &new, 0, Over::Any).unwrap_err()
            } else {
                tree.delete(&ek(1, 9)).unwrap_err()
            }
        });
    }
}

/// The pages let go, each with the store's mark and the pool's reserved
/// frames at that moment.
type Released = Arc<Mutex<Vec<(PageKey, Option<Sqlstate>, Option<u32>)>>>;

/// §5.4 "The load", §9.2: the bitmap calls the LPID of a live page free, the
/// second a chain takes. Another thread's latch on that page (here this
/// thread's own, which a request would wait for) is not asked for, and the
/// mark comes before the build's first release after it met the page, and
/// before the leaf's. The frame the page was to have goes back after both.
fn build_meets_a_live_page() -> Result<(), StoreError> {
    let w = wb(FANOUT)?;
    let tree = BTree::create(&w.1)?;
    let (a, x) = (
        btree_wb_support::fresh_page(&w.1)?,
        btree_wb_support::fresh_page(&w.1)?,
    );
    assert_eq!((tree.root(), a, x), (1, 2, 3));
    btree_wb_support::free_lpid(&w.1, a, FANOUT)?;
    w.1.release_lpid(x)?;
    let held = pin(&w.1, PageKey::Lpid(x), &Hold::nothing())?;
    let latched = held.latch_exclusive()?;
    let met = AtomicBool::new(false);
    let released: Released = Arc::default();
    let (sink, poison) = (released.clone(), Arc::clone(w.1.poison()));
    // The epoch-copy reserve's frames count as reserved too.
    let stock = w.1.stats()?.reserved;
    let peek = Arc::clone(&w.1);
    w.1.set_hook(Some(Arc::new(move |point, key, _frame| {
        if point == HookPoint::Pinned && key == PageKey::Lpid(x) {
            met.store(true, Relaxed);
        }
        if point == HookPoint::Unpinned && met.load(Relaxed) {
            let reserved = peek.stats().ok().map(|s| s.reserved);
            lock(&sink).push((key, poison.class(), reserved));
        }
    })));
    let out = tree.insert(&ek(1, 9), &live(&bytes(9000, 1))?, 0);
    w.1.set_hook(None);
    drop(latched);
    drop(held);
    assert!(matches!(out, Err(StoreError::Corrupt(_))), "{out:?}");
    let released = lock(&released).clone();
    assert!(
        released.iter().any(|(key, _, _)| *key == PageKey::Lpid(1)),
        "the leaf: {released:?}"
    );
    let marked = Some(Sqlstate::DataCorrupted);
    assert!(
        released.iter().all(|(_, class, _)| *class == marked),
        "{released:?}"
    );
    assert!(
        released.iter().all(|(_, _, n)| *n == Some(stock + 1)),
        "{stock} reserved before: {released:?}"
    );
    assert_eq!(w.1.stats()?.reserved, stock);
    Ok(())
}

/// A build whose LPIDs run past every MapLeaf and MapInner made so far.
#[test]
fn chain_build_makes_mapleafs() {
    let w = wb(4).unwrap();
    let tree = BTree::create(&w.1).unwrap();
    let before = w.1.map_shape().unwrap();
    let d = bytes(80 * 4044, 3);
    tree.insert(&ek(1, 9), &live(&d).unwrap(), 0).unwrap();
    assert_ne!(w.1.map_shape().unwrap(), before);
    assert!(data_of(&tree, &ek(1, 9)).unwrap() == d);
    leak_check(&w.1, &[tree.root()]).unwrap();
}

/// Image 1 after a flip and one insert that builds a chain: the tree as it
/// was at the flip, mapped set and bytes; image 2 holds the chain.
#[test]
fn chain_build_after_flip_images() {
    let w = wb(FANOUT).unwrap();
    let tree = BTree::create(&w.1).unwrap();
    tree.insert(&ek(1, 9), &live(&bytes(4 * 4044, 1)).unwrap(), 0)
        .unwrap();
    let was = raw(&w.1, tree.root()).unwrap();
    dirty_in(&w.1, tree.root(), 1).unwrap();
    assert_eq!(s1_flip(&w.1).unwrap(), 2);
    let d = bytes(9000, 2);
    assert_eq!(
        tree.insert(&ek(3, 9), &live(&d).unwrap(), 0).unwrap(),
        Inserted::New
    );
    let after = raw(&w.1, tree.root()).unwrap();
    assert!(image(&w, FANOUT).unwrap() == was, "image 1");
    assert_eq!(s1_flip(&w.1).unwrap(), 3);
    assert!(image(&w, FANOUT).unwrap() == after, "image 2");
    leak_check(&w.1, &[tree.root()]).unwrap();
}

/// §13 step 2: image `k`'s map phase walks from the root level the flip
/// recorded. A build after the flip grows the map above it, so no walk of
/// image 1 reaches the new MapLeafs, and their content must be epoch 2's: one
/// of an earlier epoch would have an epoch copy installed for image 1 when an
/// eviction sets an entry, which nobody takes. Image 2 is the tree, with
/// every page of the chain evicted before checkpoint 1, or only those that
/// the pool's size has pushed out.
#[test]
fn chain_image_after_map_growth() {
    for all in [true, false] {
        let w = wb(4).unwrap();
        let tree = BTree::create(&w.1).unwrap();
        tree.insert(&ek(1, 9), &live(&bytes(9000, 1)).unwrap(), 0)
            .unwrap();
        let was = raw(&w.1, tree.root()).unwrap();
        assert_eq!(s1_flip(&w.1).unwrap(), 2);
        let recorded = w.1.map_shape().unwrap().root_level;
        let d = bytes(80 * 4044, 3);
        tree.insert(&ek(2, 9), &live(&d).unwrap(), 0).unwrap();
        assert!(w.1.map_shape().unwrap().root_level > recorded);
        if all {
            evict_everything(&w.1).unwrap();
        }
        assert!(image(&w, 4).unwrap() == was, "image 1, all: {all}");
        assert_eq!(s1_flip(&w.1).unwrap(), 3);
        let img = image(&w, 4).unwrap();
        assert!(
            img == raw(&w.1, tree.root()).unwrap(),
            "image 2, all: {all}"
        );
        assert!(data_of(&tree, &ek(2, 9)).unwrap() == d);
        leak_check(&w.1, &[tree.root()]).unwrap();
    }
}

/// The same where a restart makes the MapLeafs, in gated operations of their
/// own: creations of trees, no chain.
#[test]
fn created_pages_image_after_map_growth() {
    let w = wb(4).unwrap();
    let mut roots = vec![BTree::create(&w.1).unwrap().root()];
    let was = raw(&w.1, roots[0]).unwrap();
    assert_eq!(s1_flip(&w.1).unwrap(), 2);
    let recorded = w.1.map_shape().unwrap().root_level;
    for _ in 0..80 {
        roots.push(BTree::create(&w.1).unwrap().root());
    }
    assert!(w.1.map_shape().unwrap().root_level > recorded);
    evict_everything(&w.1).unwrap();
    assert!(image(&w, 4).unwrap() == was, "image 1");
    assert_eq!(s1_flip(&w.1).unwrap(), 3);
    let img = image(&w, 4).unwrap();
    let mut after = BTreeMap::new();
    for root in &roots {
        after.extend(raw(&w.1, *root).unwrap());
    }
    assert!(img == after, "image 2");
    leak_check(&w.1, &roots).unwrap();
}

/// 120 inserts, a quarter of them chains, over cold pages: the splits' two
/// halves each get their own chain's reference.
#[test]
fn chain_build_after_splits() {
    let w = wb(FANOUT).unwrap();
    let tree = BTree::create(&w.1).unwrap();
    let val = |u: u64| bytes(if u.is_multiple_of(4) { 6000 } else { 300 }, u as u8);
    for i in 0..120u64 {
        let u = i * 37 % 120;
        assert_eq!(
            tree.insert(&ek(u, 9), &live(&val(u)).unwrap(), 0).unwrap(),
            Inserted::New
        );
        if i % 40 == 39 {
            evict_everything(&w.1).unwrap();
        }
    }
    for u in (0..120u64).step_by(4) {
        assert!(data_of(&tree, &ek(u, 9)).unwrap() == val(u), "entry {u}");
    }
    assert!(tree.check().unwrap().height > 1);
    leak_check(&w.1, &[tree.root()]).unwrap();
}

/// §15's fixture (§6.7): under a root of two leaves, `L` (LPID 1), where the
/// owner's entry is or goes at `KEY`, with as much room as the row asks;
/// spares hold LPIDs 4 to 6; 7 is free, the last of its MapLeaf; and 8 to 27
/// are the old chain's or free, their pages and MapLeafs evicted.
struct Shape2 {
    w: Wb,
    root: u64,
    spares: Vec<u64>,
}

const KEY: &[u8] = &[0x01, 0x80];

fn owner() -> Vec<u8> {
    entry::entry_key(KEY, u64::MAX)
}

/// Fill `leaf`, where keys from `01 02` on go, until it keeps `free` bytes:
/// cells of 300 bytes of cost, then one of the rest.
fn fill(
    tree: &Tree<'_>,
    pool: &Pool<WbFile, StdPrimitives>,
    leaf: u64,
    free: usize,
) -> Result<(), StoreError> {
    let has = {
        let p = pin(pool, PageKey::Lpid(leaf), &Hold::nothing())?;
        let g = p.latch_shared()?;
        page::free_bytes(&g)?
    };
    let mut left = has - free;
    let mut i = 0u8;
    while left > 0 {
        let cost = if left >= 700 { 300 } else { left.min(350) };
        let c = btree_wb_support::cell_of_cost(&[0x01, 0x02, 1 + i], 5, cost)?;
        tree.insert(&c.key, &c.value, 0)?;
        left -= cost;
        i += 1;
    }
    Ok(())
}

/// `old` is the owner's entry, if it is there already; `free` is how many
/// bytes `L` keeps free.
fn shape(old: Option<&[u8]>, free: usize) -> Result<Shape2, StoreError> {
    let (file, pool) = store_at_floor(48, FANOUT, 1, 3)?;
    let w = (file, Arc::new(pool));
    let pool = &w.1;
    let cell = |k: &[u8], n: usize| -> Result<Cell, StoreError> {
        Ok(Cell {
            key: entry::entry_key(k, 5),
            value: live(&vec![0x5A; n])?,
        })
    };
    let right = Shape::leaf(vec![cell(&[0x03], 10)?]);
    let left = Shape::leaf(vec![cell(&[0x01, 0x01], 10)?]);
    let root = build(pool, &Shape::inner(vec![(left, vec![0x03])], right))?;
    assert_eq!(root, 3);
    let mut spares = (0..4)
        .map(|_| btree_wb_support::fresh_page(pool))
        .collect::<Result<Vec<u64>, StoreError>>()?;
    assert_eq!(spares, vec![4, 5, 6, 7]);
    let tree = BTree::at(pool, root);
    if let Some(old) = old {
        assert_eq!(tree.insert(&owner(), old, 0)?, Inserted::New);
    }
    fill(&tree, pool, 1, free)?;
    // LPIDs 8 to 27 exist, whoever holds them.
    let mut later = Vec::new();
    while pool.lpid_stats()?.next_lpid < 28 {
        later.push(btree_wb_support::fresh_page(pool)?);
    }
    for x in later {
        btree_wb_support::free_lpid(pool, x, FANOUT)?;
    }
    btree_wb_support::free_lpid(pool, 7, FANOUT)?;
    spares.pop();
    evict_everything(pool)?;
    // The path, the free LPID and the spares are resident again.
    for x in [1, 2, 3, 4, 5, 6] {
        drop(pin(pool, PageKey::Lpid(x), &Hold::nothing())?);
    }
    Ok(Shape2 { w, root, spares })
}

/// The tree events, what the hook found wrong, and the number of reads.
type Seen = (Vec<TreeEvent>, Vec<String>, usize);

/// Run `op` with a flip pending from its gate on; answer its tree events
/// and what the hook found wrong.
fn under_flip(
    s: &Shape2,
    op: impl FnOnce(&BTree<'_, WbFile, StdPrimitives>),
) -> Result<Seen, StoreError> {
    let me = std::thread::current().id();
    let (go, start) = mpsc::channel::<()>();
    let (told, waiting) = mpsc::channel::<()>();
    let (told, waiting) = (Mutex::new(told), Mutex::new(waiting));
    let events: Arc<Mutex<Vec<TreeEvent>>> = Arc::default();
    let bad: Arc<Mutex<Vec<String>>> = Arc::default();
    let loads: Arc<Mutex<Vec<PageKey>>> = Arc::default();
    let pool = &s.w.1;
    let leaf_only = Arc::new(AtomicBool::new(false));
    let placed = Arc::new(AtomicU64::new(0));
    let inner = pool
        .frame_of(PageKey::Lpid(s.root))?
        .ok_or_else(|| invalid("the root is not resident"))?;
    let epoch = std::thread::scope(|scope| {
        let flip = scope.spawn(move || {
            start
                .recv()
                .map_err(|_| invalid("the other thread is gone"))?;
            s1_flip(pool)
        });
        {
            let (bad, loads) = (bad.clone(), loads.clone());
            let peek = pool.clone();
            let mine: Mutex<Vec<PageKey>> = Mutex::default();
            let only = Arc::clone(&leaf_only);
            let placed = Arc::clone(&placed);
            pool.set_hook(Some(Arc::new(move |point, key, _frame| {
                if point == HookPoint::GateExclusiveWaiting {
                    assert!(lock(&told).send(()).is_ok(), "nobody waits for the flip");
                }
                if std::thread::current().id() != me {
                    return;
                }
                match point {
                    HookPoint::Pinned => lock(&mine).push(key),
                    HookPoint::Unpinned => {
                        let mut mine = lock(&mine);
                        if let Some(i) = mine.iter().position(|k| *k == key) {
                            mine.swap_remove(i);
                        }
                    }
                    _ => {}
                }
                let held = lock(&mine).len();
                if only.load(Relaxed) && held > 4 {
                    lock(&bad).push(format!("{held} pins at {point:?}"));
                }
                // The cell's leaf is never let go before the operation ends.
                if only.load(Relaxed)
                    && !lock(&mine).contains(&PageKey::Lpid(placed.load(Relaxed)))
                    && point != HookPoint::Unpinned
                {
                    lock(&bad).push(format!("the leaf is let go at {point:?} of {key:?}"));
                }
                if point == HookPoint::LoadPublished {
                    lock(&loads).push(key);
                    // An error counts as the fault.
                    let free = |i: LatchInfo| i.holders != Holders::Exclusive;
                    if !peek.latch_info(inner).is_ok_and(free) {
                        lock(&bad).push(format!("{key:?} read under the root's latch"));
                    }
                }
            })));
        }
        let sink = events.clone();
        let go = Mutex::new(Some(go));
        let tree = BTree::at(pool, s.root).with_hook(Arc::new(move |e: &TreeEvent| {
            if *e == TreeEvent::GateAcquired
                && let Some(go) = lock(&go).take()
            {
                let met = go.send(()).is_ok() && lock(&waiting).recv().is_ok();
                assert!(met, "the flip did not start");
            }
            match e {
                TreeEvent::LeafOnly { leaf } => {
                    placed.store(*leaf, Relaxed);
                    leaf_only.store(true, Relaxed);
                }
                TreeEvent::GateReleased { .. } => leaf_only.store(false, Relaxed),
                _ => {}
            }
            lock(&sink).push(e.clone());
        }));
        op(&tree);
        flip.join().map_err(|_| invalid("the flip panicked"))?
    })?;
    assert_eq!(epoch, 2);
    pool.set_hook(None);
    let (events, bad) = (lock(&events).clone(), lock(&bad).clone());
    let n = lock(&loads).len();
    Ok((events, bad, n))
}

/// §6.7 "Building", a flip waiting for the gate from the operation's start:
/// a build whose insert split, one that fits, one that makes MapLeafs, and
/// one of more pages than the pool has frames, which evicts its own.
/// `P` is released before the first allocation, no page is read under the
/// root's latch, no pin set passes 4, and nothing restarts.
#[test]
fn t_chain_build_shape() {
    // (name, free bytes in L, pages, splits, the MapLeafs resident)
    let rows = [
        ("split", 4, 6, true, false),
        ("fits", 200, 6, false, false),
        ("new MapLeafs", 200, 32, false, false),
        ("resident MapLeafs", 200, 20, false, true),
        ("longer than the pool", 200, 60, false, false),
    ];
    for (name, free, n, splits, warm) in rows {
        let v = prov(1, 2, &bytes(n * 4044, 3)).unwrap();
        let s = shape(None, free).unwrap();
        let pool = &s.w.1;
        if warm {
            for m in 2..=6 {
                drop(pin(pool, PageKey::MapLeaf(m), &Hold::nothing()).unwrap());
            }
        }
        let before = pool.map_shape().unwrap();
        let (events, bad, loads) = under_flip(&s, |tree| {
            assert_eq!(tree.insert(&owner(), &v, 0).unwrap(), Inserted::New);
        })
        .unwrap();
        assert!(bad.is_empty(), "{name}: {bad:?}");
        assert_eq!(loads == 0, warm, "{name}: cold reads");
        let at = |f: fn(&TreeEvent) -> bool| events.iter().position(f);
        assert!(
            at(|e| matches!(e, TreeEvent::LeafOnly { .. })).is_some(),
            "{name}"
        );
        assert!(
            at(|e| matches!(e, TreeEvent::Restart { .. })).is_none(),
            "{name}: {events:?}"
        );
        assert_eq!(
            at(|e| matches!(e, TreeEvent::PlanReady { .. })).is_some(),
            splits,
            "{name}: {events:?}"
        );
        assert_eq!(
            pool.map_shape().unwrap() != before,
            n >= 32,
            "{name}: MapLeafs"
        );
        let tree = BTree::at(pool, s.root);
        assert!(data_of(&tree, &owner()).unwrap() == v[22..], "{name}");
        let mut all = vec![s.root];
        all.extend(&s.spares);
        leak_check(pool, &all).unwrap();
        // The cut: the flip ran once the operation had ended, so image 1 is
        // the whole of it.
        let after = raw(pool, s.root).unwrap();
        let mut img = image(&s.w, FANOUT).unwrap();
        img.retain(|x, _| !s.spares.contains(x));
        assert!(img == after, "{name}: image 1");
    }
    // The identical entry again, in the same unsafe leaf, its chain cold:
    // compared with `P` released, and nothing changed.
    let s = shape(None, 200).unwrap();
    let pool = &s.w.1;
    let v = prov(1, 2, &bytes(6 * 4044, 3)).unwrap();
    BTree::at(pool, s.root).insert(&owner(), &v, 0).unwrap();
    evict_everything(pool).unwrap();
    for x in 1..=3 {
        drop(pin(pool, PageKey::Lpid(x), &Hold::nothing()).unwrap());
    }
    let (events, bad, loads) = under_flip(&s, |tree| {
        assert_eq!(tree.insert(&owner(), &v, 0).unwrap(), Inserted::Identical);
    })
    .unwrap();
    assert!(bad.is_empty(), "identical: {bad:?}");
    assert!(loads > 0, "identical: nothing was read cold");
    assert!(
        !events.contains(&TreeEvent::FirstMutation),
        "identical: {events:?}"
    );
}

/// §6.7 "Building": the build keeps the page the cell went to and lets the
/// split's others go. The page is the leaf that was there, whose new right
/// sibling is let go; then, where the root itself splits, the left and the
/// right of the two leaves made.
#[test]
fn chain_split_keeps_the_left_leaf() {
    let v = live(&bytes(9000, 3)).unwrap();
    let low = entry::entry_key(&[0x01], 5);
    let s = shape(None, 4).unwrap();
    let pool = &s.w.1;
    let (events, bad, _) = under_flip(&s, |tree| {
        assert_eq!(tree.insert(&low, &v, 0).unwrap(), Inserted::New);
    })
    .unwrap();
    assert!(bad.is_empty(), "{bad:?}");
    let split = |e: &TreeEvent| matches!(e, TreeEvent::PlanReady { .. });
    assert!(events.iter().any(split), "{events:?}");
    assert!(
        events.contains(&TreeEvent::LeafOnly { leaf: 1 }),
        "{events:?}"
    );
    let tree = BTree::at(pool, s.root);
    assert!(data_of(&tree, &low).unwrap() == v[1..]);
    tree.check().unwrap();
    let mut all = vec![s.root];
    all.extend(&s.spares);
    leak_check(pool, &all).unwrap();

    for key in [low, entry::entry_key(KEY, 5)] {
        let w = wb(FANOUT).unwrap();
        let tree = BTree::create(&w.1).unwrap();
        fill(&tree, &w.1, tree.root(), 4).unwrap();
        assert_eq!(tree.check().unwrap().height, 1);
        tree.insert(&key, &v, 0).unwrap();
        assert_eq!(tree.check().unwrap().height, 2);
        assert!(data_of(&tree, &key).unwrap() == v[1..], "{key:?}");
        leak_check(&w.1, &[tree.root()]).unwrap();
    }
}

/// A rule that marks a chain-bearing entry, of `L` or of `R`, is refused
/// before a mutation (§10.4 "Chains first").
#[test]
fn sweep_refuses_a_chain_mark() {
    use nucleus_store::btree::{GcStep, Marks, SweepPos};
    struct All;
    impl GcStep for All {
        fn marks(
            &mut self,
            l: &[(&[u8], &[u8])],
            r: &[(&[u8], &[u8])],
        ) -> Result<Marks, StoreError> {
            Ok(Marks {
                l: (0..l.len()).collect(),
                r: (0..r.len()).collect(),
            })
        }
    }
    // The chain's entry goes left or right of the separator.
    for (u, name) in [(1, "L"), (9, "R")] {
        let w = wb(FANOUT).unwrap();
        let cell = |u: u64| Cell {
            key: ek(u, 9),
            value: live(&[1]).unwrap(),
        };
        let left = Shape::leaf(vec![cell(2)]);
        let right = Shape::leaf(vec![cell(8)]);
        let shape = Shape::inner(vec![(left, ek(5, u64::MAX))], right);
        let root = build(&w.1, &shape).unwrap();
        let events: Arc<Mutex<Vec<TreeEvent>>> = Arc::default();
        let sink = events.clone();
        let tree = BTree::at(&w.1, root);
        tree.insert(&ek(u, 9), &live(&bytes(9000, 1)).unwrap(), 0)
            .unwrap();
        let tree = tree.with_hook(Arc::new(move |e: &TreeEvent| lock(&sink).push(e.clone())));
        let e = tree
            .sweep_step(&mut SweepPos::start(), &mut All)
            .unwrap_err();
        let said = format!("{e:?}");
        assert!(matches!(e, StoreError::Invalid(_)), "{said}");
        assert!(said.contains(&format!("marked {name}[")), "{said}");
        assert_eq!(w.1.poison().class(), Some(Sqlstate::InternalError));
        assert!(!lock(&events).contains(&TreeEvent::FirstMutation), "{name}");
    }
}

/// Overwrite bytes of a page, past every check.
fn poke(
    pool: &Pool<WbFile, StdPrimitives>,
    x: u64,
    at: usize,
    with: &[u8],
) -> Result<(), StoreError> {
    btree_wb_support::rewrite(pool, x, |page| {
        page[at..at + with.len()].copy_from_slice(with);
        Ok(())
    })
}

/// Give page `to` the body of page `from`, its header kept.
fn copy_body(pool: &Pool<WbFile, StdPrimitives>, from: u64, to: u64) -> Result<(), StoreError> {
    let body = {
        let p = pin(pool, PageKey::Lpid(from), &Hold::nothing())?;
        let g = p.latch_shared()?;
        g[page::PAGE_HEADER..].to_vec()
    };
    poke(pool, to, page::PAGE_HEADER, &body)
}

/// `put` over the same, a changed and an absent entry, to an inline value and
/// back, and `delete_same`: each answer, the data, and every old chain freed.
#[test]
fn chain_put_and_delete_forms() {
    let w = wb(FANOUT).unwrap();
    let tree = BTree::create(&w.1).unwrap();
    let key = entry::entry_key(b"k", u64::MAX);
    let (a, b) = (
        prov(1, 1, &bytes(9000, 1)).unwrap(),
        prov(1, 2, &bytes(20000, 2)).unwrap(),
    );
    assert_eq!(tree.put(&key, &a, 0, Over::Same(&a)).unwrap(), Put::Changed);
    assert_eq!(tree.put(&key, &a, 0, Over::Any).unwrap(), Put::New);
    let was = tree.get(&key).unwrap().unwrap();
    assert_eq!(tree.put(&key, &b, 0, Over::Same(&a)).unwrap(), Put::Changed);
    assert_eq!(
        tree.put(&key, &b, 0, Over::Same(&was)).unwrap(),
        Put::Replaced
    );
    assert!(data_of(&tree, &key).unwrap() == bytes(20000, 2));
    leak_check(&w.1, &[tree.root()]).unwrap();
    // To an inline value and back.
    let small = prov(1, 3, b"x").unwrap();
    assert_eq!(tree.put(&key, &small, 0, Over::Any).unwrap(), Put::Replaced);
    assert_eq!(pages_of(&w.1, tree.root()).unwrap().len(), 1);
    leak_check(&w.1, &[tree.root()]).unwrap();
    assert_eq!(
        tree.put(&key, &a, 0, Over::Same(&small)).unwrap(),
        Put::Replaced
    );
    assert_eq!(tree.delete_same(&key, &small).unwrap(), Deleted::Absent);
    let was = tree.get(&key).unwrap().unwrap();
    assert_eq!(tree.delete_same(&key, &was).unwrap(), Deleted::Removed);
    assert_eq!(pages_of(&w.1, tree.root()).unwrap().len(), 1);
    leak_check(&w.1, &[tree.root()]).unwrap();
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Step {
    Delete,
    DeleteCold,
    Smaller,
    Larger,
    Inline,
    InlineToChain,
    NewChain,
}

/// Image 1 after a flip and one operation: the pages, all of them dirty in
/// epoch 1 (or, for the cold form, written and evicted in it), as they were
/// at the flip, mapped set and bytes; image 2 holds the tree after it.
#[test]
fn chain_after_flip_images() {
    for step in [
        Step::Delete,
        Step::DeleteCold,
        Step::Smaller,
        Step::Larger,
        Step::Inline,
        Step::InlineToChain,
        Step::NewChain,
    ] {
        let w = wb(FANOUT).unwrap();
        let tree = BTree::create(&w.1).unwrap();
        let (key, small) = (ek(1, 9), ek(2, 9));
        tree.insert(&key, &live(&bytes(4 * 4044, 1)).unwrap(), 0)
            .unwrap();
        tree.insert(&small, &live(b"small").unwrap(), 0).unwrap();
        let was = raw(&w.1, tree.root()).unwrap();
        dirty_in(&w.1, tree.root(), 1).unwrap();
        if step == Step::DeleteCold {
            evict_everything(&w.1).unwrap();
        }
        assert_eq!(s1_flip(&w.1).unwrap(), 2);
        match step {
            Step::Delete | Step::DeleteCold => {
                assert_eq!(tree.delete(&key).unwrap(), Deleted::Removed);
            }
            Step::Smaller | Step::Larger => {
                let n = if step == Step::Smaller { 5000 } else { 30000 };
                let v = live(&bytes(n, 2)).unwrap();
                assert_eq!(tree.put(&key, &v, 0, Over::Any).unwrap(), Put::Replaced);
            }
            Step::Inline => {
                assert_eq!(
                    tree.put(&key, &live(b"i").unwrap(), 0, Over::Any).unwrap(),
                    Put::Replaced
                );
            }
            Step::InlineToChain => {
                let v = live(&bytes(9000, 2)).unwrap();
                assert_eq!(tree.put(&small, &v, 0, Over::Any).unwrap(), Put::Replaced);
            }
            Step::NewChain => {
                tree.insert(&ek(3, 9), &live(&bytes(9000, 2)).unwrap(), 0)
                    .unwrap();
            }
        }
        let after = raw(&w.1, tree.root()).unwrap();
        assert!(image(&w, FANOUT).unwrap() == was, "{step:?}: image 1");
        assert_eq!(s1_flip(&w.1).unwrap(), 3);
        assert!(image(&w, FANOUT).unwrap() == after, "{step:?}: image 2");
        leak_check(&w.1, &[tree.root()]).unwrap();
    }
}

/// 120 entries inserted, replaced by longer chains and deleted: no page of a
/// chain is left, and no page a tree still holds is freed.
#[test]
fn chain_put_and_delete_many() {
    let w = wb(FANOUT).unwrap();
    let tree = BTree::create(&w.1).unwrap();
    for u in 0..120u64 {
        let v = bytes(if u % 4 == 0 { 6000 } else { 300 }, u as u8);
        tree.insert(&ek(u * 37 % 120, 9), &live(&v).unwrap(), 0)
            .unwrap();
    }
    for u in 0..120u64 {
        let v = bytes(7000 + 100 * u as usize, 5);
        assert_eq!(
            tree.put(&ek(u, 9), &live(&v).unwrap(), 0, Over::Any)
                .unwrap(),
            Put::Replaced
        );
        assert!(data_of(&tree, &ek(u, 9)).unwrap() == v);
    }
    tree.check().unwrap();
    leak_check(&w.1, &[tree.root()]).unwrap();
    for u in 0..120u64 {
        assert_eq!(tree.delete(&ek(u, 9)).unwrap(), Deleted::Removed);
    }
    leak_check(&w.1, &[tree.root()]).unwrap();
}

/// A row's name, the old value, the free bytes in `L`, the new value (`None`
/// deletes), and whether the leaf splits.
type ShapeRow = (&'static str, Vec<u8>, usize, Option<Vec<u8>>, bool);

/// §15 I-LINK-ATOMIC's shape test (§6.7 "Freeing", "Building"), a flip
/// waiting for the gate from the operation's start and the chain and its
/// MapLeafs cold.
#[test]
fn t_replace_free_shape() {
    let chain = |seq| prov(1, seq, &bytes(4 * 4044, 9)).unwrap();
    let long = || prov(1, 1, &bytes(20 * 4044, 9)).unwrap();
    let big = page::v_inline(PS as usize) - 22;
    let rows: Vec<ShapeRow> = vec![
        (
            "replace, split",
            chain(1),
            40,
            Some(prov(1, 2, &bytes(big, 3)).unwrap()),
            true,
        ),
        (
            "replace, fits",
            chain(1),
            40,
            Some(prov(1, 2, &bytes(6 * 4044, 3)).unwrap()),
            false,
        ),
        ("delete", long(), 40, None, false),
        // One delete can leave this leaf under `U/4`, so the descent keeps `P`.
        ("delete, P kept", chain(1), 3300, None, false),
        (
            "build, new MapLeafs",
            chain(1),
            40,
            Some(prov(1, 2, &bytes(32 * 4044, 3)).unwrap()),
            false,
        ),
        (
            "build, split",
            prov(1, 1, b"").unwrap(),
            4,
            Some(prov(1, 2, &bytes(6 * 4044, 3)).unwrap()),
            true,
        ),
    ];
    for (name, old, free, new, splits) in rows {
        let s = shape(Some(&old), free).unwrap();
        let pool = &s.w.1;
        let held = BTree::at(pool, s.root).get(&owner()).unwrap().unwrap();
        // Image 1 is taken after the operation: its pages are read now, by a
        // twin made the same way, so that this one's chain stays evicted.
        let twin = shape(Some(&old), free).unwrap();
        let is_chain = entry::decode_value(&new.clone().unwrap_or_default()).is_ok_and(|_| {
            new.as_ref()
                .is_some_and(|v| v.len() > page::v_inline(PS as usize))
        });
        let (events, bad, loads) = under_flip(&s, |tree| match &new {
            Some(v) => {
                assert_eq!(
                    tree.put(&owner(), v, 0, Over::Same(&held)).unwrap(),
                    Put::Replaced
                );
            }
            None => assert_eq!(tree.delete_same(&owner(), &held).unwrap(), Deleted::Removed),
        })
        .unwrap();
        assert!(bad.is_empty(), "{name}: {bad:?}");
        assert!(
            events
                .iter()
                .any(|e| matches!(e, TreeEvent::LeafOnly { .. })),
            "{name}"
        );
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, TreeEvent::PackReady { .. })),
            "{name}"
        );
        assert!(loads > 0, "{name}: nothing was read cold");
        assert_eq!(
            events
                .iter()
                .any(|e| matches!(e, TreeEvent::PlanReady { .. })),
            splits,
            "{name}: {events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, TreeEvent::Restart { .. })),
            "{name}: {events:?}"
        );
        let tree = BTree::at(pool, s.root);
        match &new {
            Some(v) if is_chain => assert!(data_of(&tree, &owner()).unwrap() == v[22..]),
            Some(v) => assert_eq!(tree.get(&owner()).unwrap().as_ref(), Some(v)),
            None => assert_eq!(tree.get(&owner()).unwrap(), None),
        }
        let mut all = vec![s.root];
        all.extend(&s.spares);
        leak_check(pool, &all).unwrap();
        // The cut: the flip ran once the operation had ended, so image 1 is
        // the whole of it.
        let after = raw(pool, s.root).unwrap();
        let mut img = image(&s.w, FANOUT).unwrap();
        img.retain(|x, _| !s.spares.contains(x));
        assert!(img == after, "{name}: image 1");
        // The twin: the flip first, so image 1 is the tree before.
        let was = raw(&twin.w.1, twin.root).unwrap();
        s1_flip(&twin.w.1).unwrap();
        let tree = BTree::at(&twin.w.1, twin.root);
        match &new {
            Some(v) => {
                assert_eq!(tree.put(&owner(), v, 0, Over::Any).unwrap(), Put::Replaced);
            }
            None => assert_eq!(tree.delete(&owner()).unwrap(), Deleted::Removed),
        }
        let mut img = image(&twin.w, FANOUT).unwrap();
        img.retain(|x, _| !twin.spares.contains(x));
        assert!(img == was, "{name}: the twin's image 1");
    }
}

/// Each damage of a chain of three pages (its leaf is LPID 1): a delete
/// answers XX001, returns, and poisons the store, since the entry's removal
/// is a mutation (§9.2).
#[test]
fn chain_damage_frees() {
    let h = page::PAGE_HEADER;
    // The root is LPID 1, the chain 2, 3, 4.
    let rows: Vec<(&str, u64, usize, Vec<u8>)> = vec![
        ("ends early", 3, h, 0u64.to_le_bytes().to_vec()),
        ("runs on", 4, h, 2u64.to_le_bytes().to_vec()),
        ("turns back", 3, h, 2u64.to_le_bytes().to_vec()),
        ("names itself", 3, h, 3u64.to_le_bytes().to_vec()),
        ("names its leaf", 3, h, 1u64.to_le_bytes().to_vec()),
        ("names an unmapped page", 3, h, 99u64.to_le_bytes().to_vec()),
        (
            "names a page past every map",
            3,
            h,
            u64::MAX.to_le_bytes().to_vec(),
        ),
        ("names a freed page", 3, h, 5u64.to_le_bytes().to_vec()),
        (
            "names another tree's leaf",
            3,
            h,
            6u64.to_le_bytes().to_vec(),
        ),
        ("another index", 3, h + 8, 2u32.to_le_bytes().to_vec()),
        ("fewer bytes", 3, h + 12, 4043u32.to_le_bytes().to_vec()),
        ("more bytes", 4, h + 12, u32::MAX.to_le_bytes().to_vec()),
    ];
    for (name, x, at, with) in rows {
        let w = wb(FANOUT).unwrap();
        let tree = BTree::create(&w.1).unwrap();
        let key = ek(1, 9);
        tree.insert(&key, &live(&bytes(2 * 4044 + 100, 1)).unwrap(), 0)
            .unwrap();
        let freed = btree_wb_support::fresh_page(&w.1).unwrap();
        assert_eq!(freed, 5);
        assert_eq!(btree_wb_support::fresh_page(&w.1).unwrap(), 6);
        btree_wb_support::free_lpid(&w.1, freed, FANOUT).unwrap();
        poke(&w.1, x, at, &with).unwrap();
        let e = tree.delete(&key).unwrap_err();
        assert!(matches!(e, StoreError::Corrupt(_)), "{name}: delete: {e:?}");
        assert!(w.1.poison().class().is_some(), "{name}: the delete poisons");
    }
    let w = wb(FANOUT).unwrap();
    let tree = BTree::create(&w.1).unwrap();
    let key = ek(1, 9);
    tree.insert(&key, &live(&bytes(2 * 4044 + 100, 1)).unwrap(), 0)
        .unwrap();
    assert_eq!(btree_wb_support::fresh_page(&w.1).unwrap(), 5);
    copy_body(&w.1, 3, 5).unwrap();
    poke(&w.1, 2, h, &5u64.to_le_bytes()).unwrap();
    let e = tree.delete(&key).unwrap_err();
    assert!(matches!(e, StoreError::Corrupt(_)), "another kind: {e:?}");
}

/// A length no chain has, or not this one's, in the entry itself, under tags
/// 4, 5 and 8: the reference's own check does not look at it, so the free
/// refuses it, XX001 (§6.7), for a delete and for a put.
#[test]
fn chain_free_refuses_a_wrong_length() {
    let len = 2 * 4044 + 100u64;
    let d = bytes(len as usize, 1);
    let moved = entry::encode_value(Tag::LiveKeyChanged, &d).unwrap();
    let new = live(b"new").unwrap();
    let values = [
        (ek(1, 9), live(&d).unwrap(), new.clone()),
        (ek(1, 9), moved, new),
        (owner(), prov(1, 2, &d).unwrap(), prov(1, 3, b"").unwrap()),
    ];
    // One byte or one page away either way, none, and more than any chain has.
    let wrong = [
        len - 1,
        len + 1,
        2 * 4044,
        3 * 4044 + 1,
        0,
        1 << 40,
        u64::MAX,
    ];
    for (key, v, new) in &values {
        for wrong in wrong {
            for put in [false, true] {
                let w = wb(FANOUT).unwrap();
                let tree = BTree::create(&w.1).unwrap();
                tree.insert(key, v, 0).unwrap();
                btree_wb_support::rewrite(&w.1, tree.root(), |page| {
                    let i = page::leaf_find(page, key)?.map_err(|_| invalid("no entry"))?;
                    let was = Reference::at_end(page::leaf_cell(page, i)?.1)?;
                    let other = Reference { len: wrong, ..was };
                    page::leaf_patch_tail(page, i, &other.to_bytes())
                })
                .unwrap();
                let e = if put {
                    tree.put(key, new, 0, Over::Any).map(|_| ())
                } else {
                    tree.delete(key).map(|_| ())
                }
                .unwrap_err();
                assert!(matches!(e, StoreError::Corrupt(_)), "{wrong}: {e:?}");
                assert_eq!(w.1.poison().class(), Some(Sqlstate::DataCorrupted));
            }
        }
    }
}

/// §10.5 I-GCW: a put that finds no room, prunes nothing and splits is no GC
/// mutation at its `w`, though the slot it replaces goes as a pruned one does.
#[test]
fn chain_replace_is_no_gc_mutation() {
    let s = shape(Some(&prov(1, 1, b"").unwrap()), 4).unwrap();
    let pool = &s.w.1;
    let v = prov(1, 2, &bytes(6 * 4044, 3)).unwrap();
    let split = Arc::new(AtomicBool::new(false));
    let sink = Arc::clone(&split);
    let tree = BTree::at(pool, s.root).with_hook(Arc::new(move |e: &TreeEvent| {
        if matches!(e, TreeEvent::PlanReady { .. }) {
            sink.store(true, Relaxed);
        }
    }));
    assert_eq!(tree.put(&owner(), &v, 7, Over::Any).unwrap(), Put::Replaced);
    assert!(split.load(Relaxed), "the put found room");
    assert_eq!(pool.gate_exclusive().unwrap().gc_w().unwrap(), 0);
}

/// §15's CHAIN-KIND-AFTER-LATCH, the free's half: as
/// `chain_compare_waits_for_no_tree_page`, for a delete and for a put over
/// anything. The reference's own refusal comes before any mutation, the
/// walk's after the reference is gone.
#[test]
fn chain_free_waits_for_no_tree_page() {
    let new = live(b"new").unwrap();
    let old = live(&bytes(9000, 1)).unwrap();
    for put in [false, true] {
        let run = |w: &Wb, root: u64, x: u64, nth: usize, own: usize, by: &str| {
            let mutated = Arc::new(AtomicBool::new(false));
            let sink = Arc::clone(&mutated);
            let tree = BTree::at(&w.1, root).with_hook(Arc::new(move |e: &TreeEvent| {
                if matches!(e, TreeEvent::FirstMutation) {
                    sink.store(true, Relaxed);
                }
            }));
            against_holder(&w.1, x, nth, own, || {
                let e = if put {
                    tree.put(&ek(1, 9), &new, 0, Over::Any).unwrap_err()
                } else {
                    tree.delete(&ek(1, 9)).unwrap_err()
                };
                assert!(refused(&e, by), "{x}: {e:?}");
            })
            .unwrap();
            assert_eq!(mutated.load(Relaxed), by != NAMED, "{x}: a mutation");
            assert_eq!(w.1.poison().class(), Some(Sqlstate::DataCorrupted), "{x}");
            assert!(tree.get(&ek(9, 9)).is_err(), "{x}: the store is stopped");
        };
        for (x, nth, own, by) in CROSSED {
            run(&crossed(&bytes(5000, 1), x).unwrap(), 3, x, nth, own, by);
        }
        run(&turned_to_its_leaf(&old).unwrap(), 1, 1, 0, 1, LOOKED);
    }
}

/// Run `op` in a pool that has no frame left, a flip pending, from the
/// operation's `LeafOnly` on, or from its first pin of MapLeaf `from` after
/// that; the frames come back when the operation waits for one, or ends.
/// Answers whether it waited.
fn starved(
    w: &Wb,
    root: u64,
    from: Option<u64>,
    op: impl FnOnce(&BTree<'_, WbFile, StdPrimitives>),
) -> Result<bool, StoreError> {
    let pool = &w.1;
    let me = std::thread::current().id();
    let (starve, begin) = mpsc::channel::<()>();
    let (told, ready) = mpsc::channel::<()>();
    let (pending, flip_waits) = mpsc::channel::<()>();
    let (feed, waited) = mpsc::channel::<bool>();
    let done = feed.clone();
    let (feed, pending) = (Mutex::new(feed), Mutex::new(pending));
    let (starve, ready) = (Mutex::new(starve), Mutex::new(ready));
    let begun = AtomicBool::new(false);
    let take_all: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        if !begun.swap(true, Relaxed) {
            let met = lock(&starve).send(()).is_ok() && lock(&ready).recv().is_ok();
            assert!(met, "the frames were not taken");
        }
    });
    let leaf_only = Arc::new(AtomicBool::new(false));
    let (take, only) = (Arc::clone(&take_all), Arc::clone(&leaf_only));
    pool.set_hook(Some(Arc::new(move |point, key, _| {
        if point == HookPoint::GateExclusiveWaiting {
            assert!(lock(&pending).send(()).is_ok(), "nobody waits for the flip");
        }
        if std::thread::current().id() != me || !only.load(Relaxed) {
            return;
        }
        if point == HookPoint::UnpinWait {
            // Only the first wait has a listener.
            let _ = lock(&feed).send(true);
        }
        if point == HookPoint::Pinned && from.is_some_and(|m| key == PageKey::MapLeaf(m)) {
            take();
        }
    })));
    let out = std::thread::scope(|scope| {
        let thief = scope.spawn(move || -> Result<bool, StoreError> {
            begin
                .recv()
                .map_err(|_| invalid("the other thread is gone"))?;
            let mut taken = Vec::new();
            while let Some(frame) = pool.try_reserve()? {
                taken.push(frame);
            }
            let flip = scope.spawn(move || s1_flip(pool));
            flip_waits
                .recv()
                .map_err(|_| invalid("the other thread is gone"))?;
            told.send(())
                .map_err(|_| invalid("the other thread is gone"))?;
            let first = waited
                .recv()
                .map_err(|_| invalid("the other thread is gone"))?;
            drop(taken);
            let epoch = flip.join().map_err(|_| invalid("the flip panicked"))??;
            assert_eq!(epoch, 2);
            Ok(first)
        });
        let tree = BTree::at(pool, root).with_hook(Arc::new(move |e: &TreeEvent| {
            if matches!(e, TreeEvent::LeafOnly { .. }) {
                leaf_only.store(true, Relaxed);
                if from.is_none() {
                    take_all();
                }
            }
        }));
        let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| op(&tree)));
        let _ = done.send(false);
        let first = thief.join();
        // The operation's own panic first: the thief's follows from it.
        if let Err(p) = ran {
            std::panic::resume_unwind(p);
        }
        first.map_err(|_| invalid("the thief panicked"))?
    })?;
    pool.set_hook(None);
    Ok(out)
}

/// §5.6: past its first mutation an operation never restarts. With no frame
/// to be had and a flip pending, each frame request of a chain's build or free waits
/// for an unpin and goes on.
#[test]
fn chain_waits_for_a_frame() {
    let d = bytes(2 * 4044, 3);
    // The chain's pages lie under the root's MapLeaf, which is resident: the
    // first request is a page's. Then under one nobody has made. Then the
    // first under a resident one's last LPID and the second under one nobody
    // has made: the first page's MapLeaf stays pinned while the second's is
    // made, or the pool would take its frame.
    for (taken, from) in [(0, None), (2, None), (5, Some(1))] {
        let w = wb(FANOUT).unwrap();
        let root = BTree::create(&w.1).unwrap().root();
        for _ in 0..taken {
            btree_wb_support::fresh_page(&w.1).unwrap();
        }
        let waited = starved(&w, root, from, |tree| {
            assert_eq!(
                tree.insert(&ek(1, 9), &live(&d).unwrap(), 0).unwrap(),
                Inserted::New
            );
        })
        .unwrap();
        assert!(waited, "{taken}");
        assert!(
            data_of(&BTree::at(&w.1, root), &ek(1, 9)).unwrap() == d,
            "{taken}"
        );
    }
    // A free, its pages cold.
    let w = wb(FANOUT).unwrap();
    let root = BTree::create(&w.1).unwrap().root();
    let tree = BTree::at(&w.1, root);
    tree.insert(&ek(1, 9), &live(&d).unwrap(), 0).unwrap();
    evict_everything(&w.1).unwrap();
    let waited = starved(&w, root, None, |tree| {
        assert_eq!(tree.delete(&ek(1, 9)).unwrap(), Deleted::Removed);
    })
    .unwrap();
    assert!(waited, "the free");
    leak_check(&w.1, &[root]).unwrap();
    build_waits_for_a_load().unwrap();
    build_keeps_no_frame().unwrap();
}

/// §6.7 "Building": the build holds no reserved frame but its next page's.
/// An insert that must split finds no frame, and its restart reserves the
/// split's; before its next attempt another thread's delete has made room, so
/// it fits, and gives the frames back before it builds.
fn build_keeps_no_frame() -> Result<(), StoreError> {
    let w = wb(FANOUT)?;
    let pool = &w.1;
    let root = BTree::create(pool)?.root();
    fill(&BTree::at(pool, root), pool, root, 4)?;
    let gone = btree_wb_support::cell_of_cost(&[0x01, 0x02, 1], 5, 300)?.key;
    let key = entry::entry_key(KEY, 5);
    let stock = pool.stats()?.reserved;
    // The leaf and its MapLeaf stay resident while every frame is taken.
    let stay = (
        pin(pool, PageKey::Lpid(root), &Hold::nothing())?,
        pin(pool, PageKey::MapLeaf(root / FANOUT), &Hold::nothing())?,
    );
    let (full, ready) = mpsc::channel::<()>();
    let (feed, restarted) = mpsc::channel::<()>();
    let (fed, room) = mpsc::channel::<()>();
    let (feed, room) = (Mutex::new(Some(feed)), Mutex::new(room));
    let events: Arc<Mutex<Vec<TreeEvent>>> = Arc::default();
    let held: Arc<Mutex<Vec<u32>>> = Arc::default();
    let v = live(&bytes(9000, 3))?;
    std::thread::scope(|scope| {
        let thief = scope.spawn(move || -> Result<(), StoreError> {
            let mut taken = Vec::new();
            while let Some(frame) = pool.try_reserve()? {
                taken.push(frame);
            }
            let lost = |_| invalid("the other thread is gone");
            full.send(()).map_err(|_| invalid("nobody inserts"))?;
            restarted.recv().map_err(lost)?;
            drop(taken);
            BTree::at(pool, root).delete(&gone)?;
            fed.send(()).map_err(|_| invalid("nobody inserts"))
        });
        // An error of the thief ends its side of the channels, and is its
        // join's answer.
        let _ = ready.recv();
        let (sink, reserved, peek) = (events.clone(), held.clone(), Arc::clone(pool));
        let tree = BTree::at(pool, root).with_hook(Arc::new(move |e: &TreeEvent| {
            if matches!(e, TreeEvent::Restart { .. })
                && let Some(feed) = lock(&feed).take()
            {
                let met = feed.send(()).is_ok() && lock(&room).recv().is_ok();
                assert!(met, "the delete did not run");
            }
            if matches!(e, TreeEvent::LeafOnly { .. }) {
                lock(&reserved).extend(peek.stats().map(|s| s.reserved));
            }
            lock(&sink).push(e.clone());
        }));
        let out = tree.insert(&key, &v, 0);
        // The thief ends even when nothing restarted.
        drop(tree);
        let ran = thief.join().map_err(|_| invalid("the thief panicked"))?;
        // The insert's own error first: the thief's may follow from it.
        assert_eq!(out?, Inserted::New);
        ran
    })?;
    drop(stay);
    let events = lock(&events).clone();
    let count = |f: fn(&TreeEvent) -> bool| events.iter().filter(|e| f(e)).count();
    // One plan, one restart for its frames, and then no plan.
    let plans = count(|e| matches!(e, TreeEvent::PlanReady { .. }));
    let restarts = count(|e| matches!(e, TreeEvent::Restart { .. }));
    assert_eq!((plans, restarts), (1, 1), "{events:?}");
    assert_eq!(*lock(&held), [stock], "{events:?}");
    let tree = BTree::at(pool, root);
    assert!(data_of(&tree, &key)? == v[1..]);
    leak_check(pool, &[root])
}

/// §5.4 "The load": a stale name's pin is loading the LPID the chain's first
/// page takes, of which no page is mapped. The build waits until that load
/// has ended, and goes on.
fn build_waits_for_a_load() -> Result<(), StoreError> {
    let w = wb(FANOUT)?;
    let pool = &w.1;
    let root = BTree::create(pool)?.root();
    let k = PageKey::Lpid(pool.lpid_stats()?.next_lpid);
    let me = std::thread::current().id();
    let (told, loading) = mpsc::channel::<()>();
    let (go, end) = mpsc::channel::<bool>();
    let (told, end) = (Mutex::new(told), Mutex::new(end));
    let (waits, done) = (Mutex::new(go.clone()), go);
    let met = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&met);
    pool.set_hook(Some(Arc::new(move |point, key, _frame| {
        let mine = std::thread::current().id() == me;
        if key == k && point == HookPoint::LoadPublished && !mine {
            let paused = lock(&told).send(()).is_ok() && lock(&end).recv().is_ok();
            assert!(paused, "nobody waits for the load");
        }
        if key == k && point == HookPoint::LoadWaiting && mine {
            seen.store(true, Relaxed);
            let _ = lock(&waits).send(true);
        }
    })));
    let d = bytes(9000, 1);
    let out = std::thread::scope(|scope| {
        let stale = scope.spawn(|| {
            let out = pool.pin_page(k, &Hold::nothing())?;
            Ok::<bool, StoreError>(matches!(out, PinOutcome::Unmapped))
        });
        loading
            .recv()
            .map_err(|_| invalid("the load did not start"))?;
        let out = live(&d).and_then(|v| BTree::at(pool, root).insert(&ek(1, 9), &v, 0));
        let _ = done.send(false);
        let unmapped = stale
            .join()
            .map_err(|_| invalid("the stale pin panicked"))??;
        assert!(unmapped, "no page of that LPID is mapped");
        out
    });
    pool.set_hook(None);
    assert_eq!(out?, Inserted::New);
    assert!(met.load(Relaxed), "the build met no load");
    assert!(data_of(&BTree::at(pool, root), &ek(1, 9))? == d);
    leak_check(pool, &[root])
}
