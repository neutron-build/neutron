//! LPIDs that a tree's inner pages name (S-STORE §3.1, §5.3 "No recursive
//! latch", §5.4, §9.2; card A-5-D): every cell of every inner page of a tree
//! of height 4 is made to name each page it may not, at every page size, hot
//! and cold. A read answers and marks nothing; a writer marks and answers; no
//! call asks for a latch it may not wait for: a hook panics at the request,
//! before the thread can wait.
//!
//! The damage is written through the pool: the page is intact on the device
//! and wrong, since a torn one is the pool's to refuse (§3.3).

mod btree_support;
mod btree_wb_support;
mod wb_support;

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};

use btree_support::{Cell, Shape, ek, live};
use btree_wb_support::{
    Cells, SLOTS, build, cells_of, evict_everything, free_lpid, fresh_page, invalid, pin, rewrite,
};
use nucleus_env::File;
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, GcStep, Marks, Position, SweepPos, Swept};
use nucleus_store::buf::{
    CreateOutcome, Hold, HookPoint, PageKey, Pool, PoolConfig, WriteBackConfig,
};
use nucleus_store::entry::{self, Tag};
use nucleus_store::map::max_fanout;
use nucleus_store::meta::PAGE_SIZES;
use nucleus_store::overflow::{self, Reference};
use nucleus_store::page::{self, Kind};
use nucleus_store::poison::Sqlstate;
use nucleus_store::store::PageId;
use nucleus_store::sync::StdPrimitives;
use wb_support::WbFile;

type WbPool = Pool<WbFile, StdPrimitives>;

/// An LPID that was never allocated and has a map position.
const UNMAPPED: u64 = 900;

/// The leaves of a tree of height 4 with two children to an inner page: user
/// keys 1 to 8, one to a leaf.
const LEAVES: u64 = 8;

/// A rule that marks nothing.
struct NoGc;

impl GcStep for NoGc {
    fn marks(&mut self, _: &[(&[u8], &[u8])], _: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        Ok(Marks {
            l: Vec::new(),
            r: Vec::new(),
        })
    }
}

/// The subtree over the user keys `lo..lo + n`, one to a leaf, two children
/// to an inner page.
fn shape(lo: u64, n: u64) -> Result<Shape, StoreError> {
    if n == 1 {
        return Ok(Shape::leaf(vec![Cell {
            key: ek(lo, 9),
            value: live(b"v")?,
        }]));
    }
    let half = n / 2;
    let sep = btree_support::prefix_of(lo + half);
    Ok(Shape::inner(
        vec![(shape(lo, half)?, sep)],
        shape(lo + half, half)?,
    ))
}

/// One child reference: the pages from the root down to the one that holds
/// it, which child it is and its LPID, and the user keys that route through it.
#[derive(Debug, Clone)]
struct Slot {
    path: Vec<u64>,
    at: usize,
    child: u64,
    keys: std::ops::Range<u64>,
}

/// Every child reference of the tree under `path`'s last page, which routes
/// the user keys `keys`.
fn slots(pool: &WbPool, path: &[u64], keys: std::ops::Range<u64>) -> Result<Vec<Slot>, StoreError> {
    let x = *path.last().ok_or_else(|| invalid("no page"))?;
    let Cells::Inner(cells, right) = cells_of(pool, x)? else {
        return Ok(Vec::new());
    };
    let mid = keys.start + (keys.end - keys.start) / 2;
    let left = cells.first().ok_or_else(|| invalid("no cell"))?.0;
    let mut out = Vec::new();
    for (at, child, keys) in [(0, left, keys.start..mid), (1, right, mid..keys.end)] {
        let mut below = path.to_vec();
        out.push(Slot {
            path: below.clone(),
            at,
            child,
            keys: keys.clone(),
        });
        below.push(child);
        out.extend(slots(pool, &below, keys)?);
    }
    Ok(out)
}

/// Make child `at` of page `x` name `lpid`.
fn forge(pool: &WbPool, x: u64, at: usize, lpid: u64) -> Result<(), StoreError> {
    let Cells::Inner(cells, right) = cells_of(pool, x)? else {
        return Err(invalid("not an inner page"));
    };
    let mut list: Vec<(PageId, Vec<u8>)> = cells
        .into_iter()
        .map(|(child, sep)| (PageId(child), sep))
        .collect();
    let mut right = right;
    match list.get_mut(at) {
        Some(cell) => cell.0 = PageId(lpid),
        None => right = lpid,
    }
    rewrite(pool, x, |p| {
        page::init_body(p, page::PageKind::Inner)?;
        if page::inner_rebuild(p, &list, PageId(right))? {
            Ok(())
        } else {
            Err(invalid("the damaged page does not fit"))
        }
    })
}

/// The reference to a chain of the five bytes `chain` whose one page is LPID `x`.
fn alone(x: u64) -> Result<Reference, StoreError> {
    let built = Reference::to_build(b"chain")?;
    Ok(Reference { first: x, ..built })
}

/// Make LPID `x`, free with its frame resident, an overflow page.
fn make_overflow(pool: &WbPool, x: u64, fanout: u64) -> Result<(), StoreError> {
    let gate = pool.gate_shared()?;
    let _leaf = pin(pool, PageKey::MapLeaf(x / fanout), &Hold::gated(&gate))?;
    let res = pool.reserve_with(&Hold::gated(&gate))?;
    let CreateOutcome::Created(mut page) =
        pool.create(res, PageKey::Lpid(x), Kind::Overflow, gate.epoch())?
    else {
        return Err(invalid("the page is there"));
    };
    overflow::write(&mut page, alone(x)?, b"chain", 0, 0)
}

/// The map fanout of a one-page test.
const FANOUT: u64 = 4;

/// The LPID of a store's overflow page.
const OVERFLOW: u64 = 2;

/// [`store_of`] the tree of height 4.
fn store(ps: u32, fanout: u64) -> Result<(WbPool, u64, u64), StoreError> {
    store_of(ps, fanout, &shape(1, LEAVES)?)
}

/// A store, the root of its tree of `shape` and a freed LPID; LPID
/// [`OVERFLOW`] is a chain's.
fn store_of(ps: u32, fanout: u64, shape: &Shape) -> Result<(WbPool, u64, u64), StoreError> {
    let file = Arc::new(WbFile::new().map_err(StoreError::Env)?);
    file.set_len(SLOTS * u64::from(ps))
        .map_err(StoreError::Env)?;
    let config = PoolConfig {
        frames: 48,
        page_size: ps,
        callers: 1,
    };
    let write_back = WriteBackConfig::fresh(ps, fanout, SLOTS);
    let pool = Pool::with_writeback_at_floor_for_tests(file, config, write_back, 5)?;
    let freed = fresh_page(&pool)?;
    if fresh_page(&pool)? != OVERFLOW {
        return Err(invalid("the second LPID is another"));
    }
    let root = build(&pool, shape)?;
    free_lpid(&pool, OVERFLOW, fanout)?;
    make_overflow(&pool, OVERFLOW, fanout)?;
    free_lpid(&pool, freed, fanout)?;
    Ok((pool, root, freed))
}

/// What a damaged slot names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Name {
    /// LPID 0.
    Null,
    /// The least LPID that has no map position, if the page size has one.
    PastTheMap,
    /// `u64::MAX`.
    Greatest,
    /// An LPID never allocated.
    Unmapped,
    /// A freed one, its frame evicted.
    Freed,
    /// A freed one whose frame still holds the page.
    FreedHot,
    /// A page of an overflow chain.
    Overflow,
    /// The page that holds the slot.
    Itself,
    /// The page above it.
    Parent,
    /// The root.
    Root,
}

const NAMES: [Name; 10] = [
    Name::Null,
    Name::PastTheMap,
    Name::Greatest,
    Name::Unmapped,
    Name::Freed,
    Name::FreedHot,
    Name::Overflow,
    Name::Itself,
    Name::Parent,
    Name::Root,
];

/// The LPID `name` is for `slot`; `None` where it has none of its own.
fn lpid(name: Name, slot: &Slot, fanout: u64, freed: u64) -> Option<u64> {
    let n = slot.path.len();
    // The least LPID whose MapLeaf index is 2^56 (§3.1).
    let edge = (1u64 << 56).checked_mul(fanout);
    match name {
        Name::Null => Some(0),
        Name::PastTheMap => edge,
        Name::Greatest => Some(u64::MAX),
        Name::Unmapped => Some(UNMAPPED),
        Name::Freed | Name::FreedHot => Some(freed),
        Name::Overflow => Some(OVERFLOW),
        Name::Itself => slot.path.last().copied(),
        Name::Parent => n.checked_sub(2).and_then(|i| slot.path.get(i)).copied(),
        Name::Root if n >= 3 => slot.path.first().copied(),
        Name::Root => None,
    }
}

/// Whether `r` is XX001; or, for the name of a page that the descent has let
/// go (`deep`), the height bound's 53200, which ends such a descent (§5.3,
/// §5.4).
fn refused<T: std::fmt::Debug>(r: Result<T, StoreError>, deep: bool) -> Result<Sqlstate, String> {
    match r {
        Err(StoreError::Corrupt(_)) if !deep => Ok(Sqlstate::DataCorrupted),
        Err(StoreError::HeightBound { .. }) if deep => Ok(Sqlstate::OutOfMemory),
        other => Err(format!("answered {other:?}")),
    }
}

/// Run `op` with a hook on every latch request of this thread, which panics,
/// before the thread can wait, on a request for `never`, and on one for a
/// page the thread holds. What it holds: the pages requested and not unpinned
/// since; a `reader` keeps the pins of the pages it has let go, and holds the
/// last alone.
fn watched<T>(pool: &WbPool, never: Option<u64>, reader: bool, op: impl FnOnce() -> T) -> T {
    let me = std::thread::current().id();
    let held: Mutex<Vec<PageKey>> = Mutex::new(Vec::new());
    pool.set_hook(Some(Arc::new(move |point, key, _| {
        if std::thread::current().id() != me || !matches!(key, PageKey::Lpid(_)) {
            return;
        }
        let mut held = held.lock().unwrap_or_else(|e| e.into_inner());
        match point {
            HookPoint::LatchTaking => {
                assert_ne!(
                    Some(key),
                    never.map(PageKey::Lpid),
                    "a wait for a wrong page"
                );
                let twice = if reader {
                    held.last() == Some(&key)
                } else {
                    held.contains(&key)
                };
                assert!(!twice, "a wait for {key:?}, which this thread holds");
                held.push(key);
            }
            HookPoint::Unpinned => held.retain(|h| *h != key),
            _ => {}
        }
    })));
    let out = op();
    pool.set_hook(None);
    out
}

/// The page that a slot named `name` leads to and no call may wait for.
fn never(name: Name, freed: u64) -> Option<u64> {
    match name {
        Name::Freed | Name::FreedHot => Some(freed),
        Name::Overflow => Some(OVERFLOW),
        _ => None,
    }
}

/// The reads over one damaged slot: every one that meets it is refused, none
/// marks, and one that does not meet it answers.
fn reads(pool: &WbPool, root: u64, slot: &Slot, name: Name) -> Result<(), String> {
    let tree = BTree::at(pool, root);
    let deep = matches!(name, Name::Parent | Name::Root);
    let hit = ek(slot.keys.start, 9);
    refused(tree.get(&hit), deep).map_err(|e| format!("get {e}"))?;
    refused(tree.seek_ge(&hit), deep).map_err(|e| format!("seek_ge {e}"))?;
    refused(tree.pages(), false).map_err(|e| format!("pages {e}"))?;
    if let Ok(stats) = tree.check() {
        return Err(format!("check answered {stats:?}"));
    }
    for u in (1..=LEAVES).filter(|u| !slot.keys.contains(u)) {
        match tree.get(&ek(u, 9)) {
            Ok(Some(_)) => {}
            other => return Err(format!("get of key {u} answered {other:?}")),
        }
    }
    match pool.poison().class() {
        None => Ok(()),
        Some(class) => Err(format!("a read marked {class:?}")),
    }
}

/// A gated operation over one damaged slot, on a store of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Writer {
    /// An insert that routes through the slot.
    Insert,
    /// A delete that routes through it.
    Delete,
    /// A delete that routes through the page's other child, and packs it
    /// with the page the slot names.
    Beside,
    /// Sweep steps from the tree's start, which meet the page the slot names
    /// as their leaf's neighbour too.
    Sweep,
    /// A sweep step whose descent routes through the slot. It keeps its whole
    /// path, so it holds the page's parent.
    SweepAt,
}

/// Run `writer`; a sweep that ends without meeting the damage is an error of
/// this file's own, `Invalid`.
fn write(pool: &WbPool, root: u64, slot: &Slot, writer: Writer) -> Result<(), StoreError> {
    let tree = BTree::at(pool, root);
    let width = slot.keys.end - slot.keys.start;
    match writer {
        Writer::Insert => tree
            .insert(&ek(slot.keys.start, 8), &live(b"w")?, 0)
            .map(|_| ()),
        Writer::Delete => tree.delete(&ek(slot.keys.start, 9)).map(|_| ()),
        Writer::Beside => {
            let other = if slot.at == 0 {
                slot.keys.start + width
            } else {
                slot.keys.start - width
            };
            tree.delete(&ek(other, 9)).map(|_| ())
        }
        Writer::Sweep | Writer::SweepAt => {
            let mut pos = SweepPos::start();
            if writer == Writer::SweepAt {
                pos.position = Position::From(Some(ek(slot.keys.start, 9)));
            }
            for _ in 0..64 {
                if let Swept::Done { .. } = tree.sweep_step(&mut pos, &mut NoGc)? {
                    return Err(invalid("the sweep passed the damage"));
                }
            }
            Err(invalid("the sweep did not end"))
        }
    }
}

/// Make the slot name what `name` says: `false` where it says nothing of
/// its own. `cold`: every page is on the device afterwards.
fn damage(
    pool: &WbPool,
    fanout: u64,
    freed: u64,
    slot: &Slot,
    (name, cold): (Name, bool),
) -> Result<bool, StoreError> {
    let Some(to) = lpid(name, slot, fanout, freed) else {
        return Ok(false);
    };
    match name {
        Name::Freed => evict_everything(pool)?,
        // Taken again and freed again, whatever became of its frame.
        Name::FreedHot => {
            if fresh_page(pool)? != freed {
                return Err(invalid("the lowest free LPID is another"));
            }
            free_lpid(pool, freed, fanout)?;
        }
        _ => {}
    }
    let page = slot.path.last().ok_or_else(|| invalid("no page"))?;
    forge(pool, *page, slot.at, to)?;
    if cold {
        evict_everything(pool)?;
    }
    Ok(true)
}

/// Judge the writers over one case, each on a store of its own; what each
/// got wrong goes to `wrong`.
fn writers(
    (ps, fanout): (u32, u64),
    slot: &Slot,
    case: (Name, bool),
    judged: &mut [u32; 6],
    wrong: &mut Vec<String>,
) -> Result<(), StoreError> {
    let all = [
        Writer::Insert,
        Writer::Delete,
        Writer::Beside,
        Writer::Sweep,
        Writer::SweepAt,
    ];
    for (i, writer) in all.into_iter().enumerate() {
        // A leaf's sibling alone is latched whatever it holds: an inner page
        // packs only after a merge below it.
        if writer == Writer::Beside && slot.path.len() < 3 {
            continue;
        }
        // Every writer descends alike: one judges the larger pages.
        if writer != Writer::Insert && ps != 4096 {
            continue;
        }
        let (pool, root, freed) = store(ps, fanout)?;
        if !damage(&pool, fanout, freed, slot, case)? {
            continue;
        }
        let deep = matches!(case.0, Name::Parent | Name::Root)
            && matches!(writer, Writer::Insert | Writer::Delete);
        let told = match refused(
            watched(&pool, never(case.0, freed), false, || {
                write(&pool, root, slot, writer)
            }),
            deep,
        ) {
            Ok(class) if pool.poison().class() == Some(class) => None,
            Ok(class) => Some(format!("{class:?}, unmarked")),
            Err(e) => Some(e),
        };
        if let Some(e) = told {
            wrong.push(format!("{ps}/{fanout} {slot:?} {case:?} {writer:?}: {e}"));
        }
        judged[i + 1] += 1;
    }
    Ok(())
}

/// N1 to N4 of `lpid.rs` over every child reference of every inner page, at
/// map fanout 4 and at two sizes' own: every LPID has a position at 65536's.
/// The reads meet every name at every page size. The writers meet every name
/// at 4096; at the other sizes an insert meets the edge of the map and a page
/// held.
#[test]
fn t_damaged_child() {
    let mut judged = [0u32; 6];
    let mut wrong: Vec<String> = Vec::new();
    let grid = PAGE_SIZES
        .iter()
        .map(|ps| (*ps, 4))
        .chain([4096, 65536].map(|ps| (ps, max_fanout(ps as usize))));
    for (ps, fanout) in grid {
        let (pool, root, _) = store(ps, fanout).unwrap();
        let all = slots(&pool, &[root], 1..LEAVES + 1).unwrap();
        assert_eq!(all.len(), 14, "seven inner pages of two children");
        for slot in &all {
            let (pool, root, freed) = store(ps, fanout).unwrap();
            let page = *slot.path.last().unwrap();
            for name in NAMES {
                for cold in [false, true] {
                    if cold && name == Name::FreedHot {
                        continue;
                    }
                    let case = (name, cold);
                    if damage(&pool, fanout, freed, slot, case).unwrap() {
                        let reads = || reads(&pool, root, slot, name);
                        if let Err(e) = watched(&pool, never(name, freed), true, reads) {
                            wrong.push(format!("{ps}/{fanout} {slot:?} {case:?}: {e}"));
                        }
                        judged[0] += 1;
                        forge(&pool, page, slot.at, slot.child).unwrap();
                    }
                    let edge = matches!(name, Name::PastTheMap | Name::Itself) && !cold;
                    if fanout == 4 && (ps == 4096 || edge) {
                        writers((ps, fanout), slot, case, &mut judged, &mut wrong).unwrap();
                    }
                }
            }
            BTree::at(&pool, root).check().unwrap();
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    // How many cases each kind of call judged: no row is skipped unseen.
    assert_eq!(judged, [1722, 362, 250, 152, 250, 250]);
}

/// A root that nothing but a caller's word, and from card A-7b on the meta
/// page, names: 0, past the map, unmapped.
#[test]
fn a_root_that_names_no_tree() {
    let edge = 4u64 << 56;
    for root in [0, edge, u64::MAX, UNMAPPED] {
        let (pool, ..) = store(4096, 4).unwrap();
        let tree = BTree::at(&pool, root);
        for r in [
            tree.get(&ek(1, 9)).map(|_| ()),
            tree.seek_ge(&ek(1, 9)).map(|_| ()),
            tree.pages().map(|_| ()),
        ] {
            assert!(matches!(r, Err(StoreError::Corrupt(_))), "{root:#x}: {r:?}");
        }
        assert!(tree.check().is_err(), "{root:#x}");
        assert_eq!(pool.poison().class(), None, "{root:#x}");
        let r = tree.delete(&ek(1, 9));
        assert!(matches!(r, Err(StoreError::Corrupt(_))), "{root:#x}: {r:?}");
        assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
    }
}

/// N4 (S-STORE §5.3 "A child that damage names", the race run): page X names
/// a leaf of another subtree; between an operation's look at that leaf and
/// its latch request another thread's delete merges the leaf away under its
/// true parent. None serves the freed page's old bytes: not a read, `check`
/// or an insert that descend to it, nor a delete that takes it for its
/// leaf's right or left neighbour.
#[test]
fn t_damaged_child_freed_after_the_look() {
    // (operation, the user key whose leaf's reference is forged, writes)
    for (op, forged, writer) in [
        ("get", 7, false),
        ("check", 7, false),
        ("insert", 7, true),
        ("delete, right neighbour", 8, true),
        ("delete, left neighbour", 7, true),
    ] {
        let (pool, root, _) = store(4096, 4).unwrap();
        let pool = Arc::new(pool);
        let all = slots(&pool, &[root], 1..LEAVES + 1).unwrap();
        let leaf = |u: u64| all.iter().find(|s| s.keys == (u..u + 1)).unwrap();
        let (slot, named) = (leaf(forged), leaf(2).child);
        forge(&pool, *slot.path.last().unwrap(), slot.at, named).unwrap();
        let me = std::thread::current().id();
        let armed = AtomicBool::new(true);
        let other = Arc::clone(&pool);
        pool.set_hook(Some(Arc::new(move |point, key, _| {
            if point == HookPoint::LatchTaking
                && key == PageKey::Lpid(named)
                && std::thread::current().id() == me
                && armed.swap(false, SeqCst)
            {
                std::thread::scope(|s| {
                    let merge = s.spawn(|| BTree::at(&other, root).delete(&ek(2, 9)));
                    merge.join().unwrap().unwrap();
                });
            }
        })));
        let tree = BTree::at(&pool, root);
        let said = |e: StoreError| format!("{e:?}");
        // `check` answers the error's text; the others the error.
        let r: Result<(), String> = match op {
            "get" => tree.get(&ek(7, 9)).map(|_| ()).map_err(said),
            "check" => tree.check().map(|_| ()),
            "insert" => {
                let v = live(b"w").unwrap();
                tree.insert(&ek(7, 8), &v, 0).map(|_| ()).map_err(said)
            }
            // The leaf beside the reference, emptied, is packed with it.
            _ => tree.delete(&ek(15 - forged, 9)).map(|_| ()).map_err(said),
        };
        pool.set_hook(None);
        let why = r.unwrap_err();
        // That leaf, not a page the same delete freed further up, which `check`
        // would meet later.
        let that = format!("names LPID {named}, which is freed");
        assert!(why.contains(&that), "{op}: {why}");
        assert!(op == "check" || why.starts_with("Corrupt("), "{op}: {why}");
        let marked = writer.then_some(Sqlstate::DataCorrupted);
        assert_eq!(pool.poison().class(), marked, "{op}");
        // The leaf was freed meanwhile, so the case is the one it says.
        let p = pin(&pool, PageKey::Lpid(named), &Hold::nothing());
        assert!(writer || p.unwrap().seen().kind.is_none());
    }
}

/// The kind the page table keeps (S-STORE §5.3; `Pin::seen`) is the
/// page's from its creation or its load to its free, in a frame that is
/// remade as another kind too.
#[test]
fn frame_kind_follows_the_page() {
    let (pool, ..) = store(4096, FANOUT).unwrap();
    let kind = |x: u64| pin(&pool, PageKey::Lpid(x), &Hold::nothing()).map(|p| p.seen().kind);
    let x = fresh_page(&pool).unwrap();
    assert_eq!(kind(x).unwrap(), Some(Kind::Leaf), "created");
    let p = pin(&pool, PageKey::Lpid(x), &Hold::nothing()).unwrap();
    free_lpid(&pool, x, FANOUT).unwrap();
    assert_eq!(kind(x).unwrap(), None, "freed under a pin");
    drop(p);
    // The LPID again, as a chain's page, while its freed frame is resident.
    let frame = pool.frame_of(PageKey::Lpid(x)).unwrap();
    assert!(frame.is_some());
    let gate = pool.gate_shared().unwrap();
    let _leaf = pin(&pool, PageKey::MapLeaf(x / FANOUT), &Hold::gated(&gate)).unwrap();
    let res = pool.reserve_with(&Hold::gated(&gate)).unwrap();
    let made = pool
        .create(res, PageKey::Lpid(x), Kind::Overflow, gate.epoch())
        .unwrap();
    let CreateOutcome::Created(mut page) = made else {
        panic!("the freed page was not remade");
    };
    overflow::write(&mut page, alone(x).unwrap(), b"chain", 0, 0).unwrap();
    drop(page);
    assert_eq!(pool.frame_of(PageKey::Lpid(x)).unwrap(), frame);
    assert_eq!(kind(x).unwrap(), Some(Kind::Overflow), "remade");
    drop(_leaf);
    drop(gate);
    evict_everything(&pool).unwrap();
    assert_eq!(kind(x).unwrap(), Some(Kind::Overflow), "loaded");
    let leaf = pin(&pool, PageKey::MapLeaf(0), &Hold::nothing()).unwrap();
    assert_eq!(leaf.seen().kind, Some(Kind::MapLeaf), "a map page");
}

/// N1 and N2 of an entry's chain, asked by the operations that follow none: a
/// re-insert and a delete of an entry whose first LPID is null, past the map
/// or its own leaf's (S-STORE §6.7 "Format") meet damage, XX001, not an entry
/// whose chain they may not touch.
#[test]
fn a_chain_reference_is_checked_by_its_writers() {
    let len = 9000u64;
    let given = live(&vec![7; len as usize]).unwrap();
    let leaf = |first: u64| {
        let data = Reference::to_build(&given[1..]).unwrap();
        let body = Reference { first, ..data }.to_bytes();
        Shape::leaf(vec![Cell {
            key: ek(1, 9),
            value: entry::encode_value(Tag::Chain, &body).unwrap(),
        }])
    };
    let (_, own, _) = store_of(4096, FANOUT, &leaf(0)).unwrap();
    for first in [0, FANOUT << 56, u64::MAX, own] {
        for what in ["insert", "delete"] {
            let (pool, root, _) = store_of(4096, FANOUT, &leaf(first)).unwrap();
            assert_eq!(root, own);
            let tree = BTree::at(&pool, root);
            let e = match what {
                "insert" => tree.insert(&ek(1, 9), &given, 0).map(|_| ()),
                _ => tree.delete(&ek(1, 9)).map(|_| ()),
            }
            .unwrap_err();
            assert!(matches!(e, StoreError::Corrupt(_)), "{what} {first}: {e:?}");
            let that = format!("reference names LPID {first}, which");
            assert!(format!("{e:?}").contains(&that), "{what}: {e:?}");
            assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
        }
    }
}

/// §9.2 item 1 for a refusal by the look (`Op::look`): the store is marked
/// before the refused page's pin, or any page of the path, is let go; for a
/// child, a right neighbour and a left one, each an overflow page or a freed
/// one.
#[test]
fn a_refused_look_marks_before_it_releases() {
    // One root over three leaves, of the user keys 1, 2 and 3.
    let leaf = |u: u64| shape(u, 1).unwrap();
    let sep = btree_support::prefix_of;
    let three = Shape::inner(vec![(leaf(1), sep(2)), (leaf(2), sep(3))], leaf(3));
    for what in ["child", "right neighbour", "left neighbour"] {
        for freed_page in [false, true] {
            let (pool, root, freed) = store_of(4096, FANOUT, &three).unwrap();
            let to = if freed_page { freed } else { OVERFLOW };
            forge(&pool, root, 1, to).unwrap();
            // The pages let go, each with whether the store was marked.
            let let_go: Arc<Mutex<Vec<(PageKey, bool)>>> = Arc::default();
            let (sink, poison) = (Arc::clone(&let_go), Arc::clone(pool.poison()));
            pool.set_hook(Some(Arc::new(move |point, key, _| {
                if point == HookPoint::Unpinned && matches!(key, PageKey::Lpid(_)) {
                    sink.lock().unwrap().push((key, poison.class().is_some()));
                }
            })));
            let tree = BTree::at(&pool, root);
            let r = match what {
                "child" => tree.insert(&ek(2, 8), &live(b"w").unwrap(), 0).map(|_| ()),
                "right neighbour" => tree.delete(&ek(1, 9)).map(|_| ()),
                _ => tree.delete(&ek(3, 9)).map(|_| ()),
            };
            pool.set_hook(None);
            assert!(matches!(r, Err(StoreError::Corrupt(_))), "{what}: {r:?}");
            let let_go = let_go.lock().unwrap();
            for page in [to, root] {
                assert!(let_go.contains(&(PageKey::Lpid(page), true)), "{what}");
            }
            assert!(let_go.iter().all(|p| p.1), "{what} {to}: {let_go:?}");
        }
    }
}

/// `Pin::seen` of a pin that waited for another thread's load: the page's
/// kind, as the loader's own. Two threads `check` one sound, cold tree; the
/// first is stopped inside its load of a child until the second waits for it.
#[test]
fn a_pin_that_waited_sees_the_kind() {
    let (pool, root, _) = store(4096, FANOUT).unwrap();
    evict_everything(&pool).unwrap();
    let (loading, met) = mpsc::channel();
    let (go, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    let child: Mutex<Option<PageKey>> = Mutex::new(None);
    let waited = Arc::new(AtomicBool::new(false));
    let (seen, wake) = (Arc::clone(&waited), go.clone());
    pool.set_hook(Some(Arc::new(move |point, key, _| {
        if !matches!(key, PageKey::Lpid(x) if x != root) {
            return;
        }
        match point {
            HookPoint::LoadRead => {
                let first = child.lock().unwrap().is_none();
                if first {
                    *child.lock().unwrap() = Some(key);
                    loading.send(()).unwrap();
                    gate.lock().unwrap().recv().unwrap();
                }
            }
            HookPoint::LoadWaiting if *child.lock().unwrap() == Some(key) => {
                seen.store(true, SeqCst);
                wake.send(()).unwrap();
            }
            _ => {}
        }
    })));
    let (one, two) = std::thread::scope(|s| {
        let one = s.spawn(|| BTree::at(&pool, root).check().map(|_| ()));
        met.recv().unwrap();
        let two = BTree::at(&pool, root).check().map(|_| ());
        // Whatever became of the second, the first goes on.
        go.send(()).unwrap();
        (one.join().unwrap(), two)
    });
    pool.set_hook(None);
    assert!(waited.load(SeqCst), "no pin waited for the load");
    assert_eq!((one, two), (Ok(()), Ok(())));
}
