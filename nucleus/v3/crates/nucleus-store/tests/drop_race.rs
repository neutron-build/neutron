//! The drop beside everything else, on the interleaving harness (S-STORE §6.8,
//! §15 "The interleaving harness"; cards A-7b-C and A-7b-D): DropTree and
//! its whole walk run beside readers, writers and a sweep of the tree, a tree
//! that takes the freed pages, a second drop of the same tree, and a checkpoint.
//! At the end, and in the image, the pages in use are exactly what `drop_support`'s model
//! says. Before the first `Gone` an operation answers as on a tree nobody
//! drops, and after it always `Gone`.
//!
//! - `t_drop_race`: the operations, and Y's splits on the freed pages.
//! - `t_drop_race_cold`: the same with X in no frame at the start.
//! - `two_drops`: two threads drop X and take the walk; one has it at a time.
//! - `a_drop_beside_a_checkpoint`: the image of a flip among the steps.
//! - `a_dropping_name`: §15's stand-in, a root-name read that accepts
//!   `dropping`, beside the drop and a split that can take the root
//!   (`t_root_name_reuse`'s exploration; its other mode is `root_race.rs`).
//! - `long_values`, `long_values_cold`: X has overflow chains. A registered reader
//!   is in the middle of one of them when the drop is asked for, which waits for
//!   it as §10.5 says; an unregistered one goes on beside the walk; and a writer
//!   replaces another tree's long value on the pages the walk frees, beside its
//!   reader.
//! - `long_values_beside_a_checkpoint`: a flip among the steps that free chains.
//! - `t_dir_root_no_stall` (I-LATCH).
//!
//! All but the cold long values and the last run under A-4c's latch-scope
//! tracker, at the least pool.
//!
//! Mutants DROP-UNLINK-SPLIT, DROP-ENTRY-SPLIT, DROP-SECOND-WALK,
//! ROOT-UNPUBLISH-LATE, DROP-CHAIN-SPLIT, DROP-CHAIN-LEAKED, DIR-LATCH-ON-READ.

mod btree_support;
mod btree_wb_support;
mod drop_support;
use nucleus_store_testkit as harness;
mod root_ops;
mod scope_support;
mod wb_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use btree_support::{ek, f_min, live};
use btree_wb_support::{
    Cells, cells_in, evict_everything, evict_out, geometry, invalid, s2_tree_pages, said,
    shuttle_tag, store_at_floor,
};
use drop_support::{
    DROPPING, FANOUT, LIVE, Pages, even, exact, leaf, lengthen, long, long_entry, make, plant,
    whole,
};
use harness::{
    Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, at_yield, check,
};
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Directory, DropWalk, Dropped, LiveTree, Over, Put, Rooted, TreeEvent, TreeHook,
    TreeKind, Walked,
};
use nucleus_store::buf::{Hold, HookPoint, PageKey, Pool};
use root_ops::Do;
use scope_support::Tracker;
use wb_support::WbFile;
use wb_support::drive::s1_flip;

/// The tree that is dropped, and the others.
const X: u64 = 7;
const Y: u64 = 8;

/// PCT at the harness's floor.
const fn bounds(seed: u64) -> Bounds {
    Bounds {
        explore: Explore::Pct {
            seed,
            depth: FLOOR_PCT_DEPTH,
            executions: FLOOR_EXECUTIONS,
        },
        max_steps: 400_000,
    }
}

/// How often the interleaving a test is about came up.
type Met = Arc<AtomicU64>;

/// 1,000 executions of `body`; each must pass, and some must count.
fn explore(
    seed: u64,
    body: impl Fn(&Met) -> Result<(), String> + Send + Sync + 'static,
) -> Result<(), String> {
    let met = Met::default();
    let count = Arc::clone(&met);
    let report = check(bounds(seed), move || body(&count)).map_err(|f| f.to_string())?;
    if report.executions != FLOOR_EXECUTIONS {
        return Err(format!("{report:?}"));
    }
    match met.load(Ordering::Relaxed) {
        0 => Err("the interleaving never came up".into()),
        n => {
            println!("{n} times in {FLOOR_EXECUTIONS}");
            Ok(())
        }
    }
}

/// A store at its least pool for `callers` threads, X of two levels and three
/// leaves with user keys 1 to 6, and Y one entry short of a split.
struct Store<P: nucleus_store::sync::Primitives> {
    file: Arc<WbFile>,
    pool: Pool<WbFile, P>,
    dir: Directory<P>,
    x: u64,
    y: u64,
}

/// Y's entries at the start: the next splits it.
const FULL: u64 = 7;

fn y_value() -> Result<Vec<u8>, StoreError> {
    live(&[3; 480])
}

fn store<H: Harness>(callers: u32) -> Result<Store<H>, StoreError> {
    store_in(callers, f_min(callers, 3))
}

fn store_in<H: Harness>(callers: u32, frames: u32) -> Result<Store<H>, StoreError> {
    let (file, pool) = store_at_floor::<H>(frames, FANOUT, callers, 3)?;
    let dir = Directory::create(&pool)?;
    let x = make(&pool, &dir, X)?;
    plant(&pool, x, &even(&mut 1, 2, 3)?)?;
    let y = make(&pool, &dir, Y)?;
    for u in 1..=FULL {
        BTree::at(&pool, y).insert(&ek(u, 6), &y_value()?, 0)?;
    }
    if let Cells::Inner(..) = btree_wb_support::cells_of(&pool, y)? {
        return Err(invalid("Y has split already"));
    }
    Ok(Store {
        file,
        pool,
        dir,
        x,
        y,
    })
}

/// The tracker of §5.3 on a store, from here on.
fn tracked<H: Harness>(s: &Store<H>) -> Result<Tracker, StoreError> {
    let tracker = Tracker::new(shuttle_tag);
    tracker.learn(&s.pool, &[s.dir.root(), s.x, s.y])?;
    tracker.directory(s.dir.root());
    Ok(tracker)
}

/// Install it: every pool event, and every yield.
fn watch<H: Harness>(s: &Store<H>, tracker: &Tracker) {
    s.pool.set_probe(tracker.probe());
    let yields = tracker.clone();
    at_yield(Arc::new(move || yields.yields()));
}

/// DropTree and the walk to its end, whoever marks; how many walks at once is
/// counted in `walks`.
fn drop_all<H: Harness>(s: &Store<H>, tracker: &Tracker, walks: &AtomicU64) -> Result<(), String> {
    let _marked = s.dir.drop_tree(&s.pool, X, 0).map_err(said)?;
    tracker.returned(0);
    while s.dir.tree(X).map_err(said)?.is_some() {
        let Some(mut walk) = s.dir.walk(X).map_err(said)? else {
            H::yield_now();
            continue;
        };
        if walks.fetch_add(1, Ordering::Relaxed) != 0 {
            return Err("two walks of one tree".into());
        }
        let done = some_steps(s, tracker, &mut walk);
        walks.fetch_sub(1, Ordering::Relaxed);
        done?;
    }
    Ok(())
}

/// Two steps of a walk, which then is another's to take.
fn some_steps<H: Harness>(
    s: &Store<H>,
    tracker: &Tracker,
    walk: &mut DropWalk<'_, H>,
) -> Result<(), String> {
    for _ in 0..2 {
        let got = walk.step(&s.pool).map_err(said)?;
        tracker.returned(0);
        match got {
            Walked::Step => {}
            Walked::Done => return Ok(()),
            other => return Err(format!("{other:?}")),
        }
    }
    Ok(())
}

/// Y takes `n` more entries: its split takes the lowest free LPIDs.
fn fill_y<H: Harness>(s: &Store<H>, tracker: &Tracker, n: u64) -> Result<(), String> {
    for u in FULL + 1..=FULL + n {
        let y = BTree::at(&s.pool, s.y);
        y.insert(&ek(u, 6), &y_value().map_err(said)?, 0)
            .map_err(said)?;
        tracker.returned(0);
        H::yield_now();
    }
    Ok(())
}

/// The operations of `ops` on X, each with what a live tree answers.
fn ask<H: Harness>(
    s: &Store<H>,
    tracker: &Tracker,
    met: &Met,
    ops: &[(Do, u64, &str)],
) -> Result<(), String> {
    let mut gone = false;
    for (op, u, want) in ops {
        let Some(tree) = s.dir.tree(X).map_err(said)? else {
            return Ok(());
        };
        let named = Arc::new(AtomicU64::new(0));
        let n = Arc::clone(&named);
        let hook: TreeHook = Arc::new(move |e: &TreeEvent| {
            if matches!(e, TreeEvent::RootRead { .. }) {
                n.fetch_add(1, Ordering::Relaxed);
            }
        });
        let got = op.run(&LiveTree::new(&s.pool, &tree).with_hook(hook), *u);
        tracker.returned(0);
        match got.map_err(|e| format!("{op:?}: {e:?}"))? {
            Rooted::Gone => {
                gone = true;
                met.fetch_add(named.load(Ordering::Relaxed).min(1), Ordering::Relaxed);
            }
            Rooted::Live(got) if !gone && got.contains(want) => {}
            other => return Err(format!("{op:?} at {u}, gone {gone}: {other:?}")),
        }
    }
    Ok(())
}

/// The quiet store at the end: the model, X gone, Y with its entries, no
/// violation and no mark.
fn settled<H: Harness>(s: &Store<H>, tracker: &Tracker, n: u64) -> Result<(), String> {
    tracker.check()?;
    if let Some(class) = s.pool.poison().class() {
        return Err(format!("the store is marked {class:?}"));
    }
    let got = exact(&s.pool, &s.dir).map_err(said)?;
    if got.trees.keys().any(|id| *id == X) {
        return Err(format!("trees {:?}", got.trees.keys()));
    }
    let y = got.trees.get(&Y).ok_or("Y is gone")?;
    let mut want = Vec::new();
    for u in 1..=FULL + n {
        want.push((ek(u, 6), y_value().map_err(said)?));
    }
    if y.entries != want || y.state != LIVE {
        return Err(format!("Y holds {} entries", y.entries.len()));
    }
    Ok(())
}

#[test]
fn t_drop_race() {
    explore(0xA7BC_0001, |met| race::<Shuttle>(false, met)).unwrap();
}

#[test]
fn t_drop_race_cold() {
    explore(0xA7BC_0002, |met| race::<Shuttle>(true, met)).unwrap();
}

fn race<H: Harness>(cold: bool, met: &Met) -> Result<(), String> {
    let s = store::<H>(5).map_err(said)?;
    let tracker = tracked(&s).map_err(said)?;
    if cold {
        // The MapLeafs stay: a load that waits for another's load of its page's
        // MapLeaf breaks the tracker's rule *wait*, and no drop is needed for it.
        for x in exact(&s.pool, &s.dir).map_err(said)?.pages {
            evict_out(&s.pool, PageKey::Lpid(x)).map_err(said)?;
        }
    }
    watch(&s, &tracker);
    let s = Arc::new(s);
    let scripts: [&'static [(Do, u64, &'static str)]; 3] = [
        &[(Do::Get, 1, "Some"), (Do::Seek, 5, "Some")],
        &[(Do::Insert, 20, "New"), (Do::Delete, 2, "Removed")],
        &[
            (Do::Put, 3, "Replaced"),
            (Do::Sweep, 3, ""),
            (Do::DeleteSame, 40, "Absent"),
        ],
    ];
    let users = scripts.map(|ops| {
        let (s, tracker, met) = (Arc::clone(&s), tracker.clone(), Arc::clone(met));
        H::spawn(move || ask(&s, &tracker, &met, ops))
    });
    let dropper = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        H::spawn(move || drop_all(&s, &tracker, &AtomicU64::new(0)))
    };
    let taker = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        H::spawn(move || fill_y(&s, &tracker, 3))
    };
    for user in users {
        H::join(user).map_err(said)??;
    }
    H::join(dropper).map_err(said)??;
    H::join(taker).map_err(said)??;
    settled(&s, &tracker, 3)
}

#[test]
fn two_drops() {
    explore(0xA7BC_0003, two::<Shuttle>).unwrap();
}

fn two<H: Harness>(met: &Met) -> Result<(), String> {
    let s = Arc::new(store::<H>(2).map_err(said)?);
    let tracker = tracked(&s).map_err(said)?;
    watch(&s, &tracker);
    let walks = Arc::new(AtomicU64::new(0));
    let droppers = [0, 1].map(|_| {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        let (walks, met) = (Arc::clone(&walks), Arc::clone(met));
        H::spawn(move || {
            let done = drop_all(&s, &tracker, &walks);
            met.fetch_add(1, Ordering::Relaxed);
            done
        })
    });
    for d in droppers {
        H::join(d).map_err(said)??;
    }
    settled(&s, &tracker, 0)
}

#[test]
fn a_drop_beside_a_checkpoint() {
    explore(0xA7BC_0004, checkpoint::<Shuttle>).unwrap();
}

/// The image is judged by the bytes on the file. It counts when the flip fell
/// between the mark and the end.
fn checkpoint<H: Harness>(met: &Met) -> Result<(), String> {
    checkpoint_of(store::<H>(3).map_err(said)?, met)
}

fn checkpoint_of<H: Harness>(s: Store<H>, met: &Met) -> Result<(), String> {
    let tracker = tracked(&s).map_err(said)?;
    let before = exact(&s.pool, &s.dir).map_err(said)?;
    watch(&s, &tracker);
    let s = Arc::new(s);
    let dropper = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        H::spawn(move || drop_all(&s, &tracker, &AtomicU64::new(0)))
    };
    let taker = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        H::spawn(move || fill_y(&s, &tracker, 2))
    };
    let ckpt = {
        let s = Arc::clone(&s);
        H::spawn(move || {
            // The flip among the steps, not only before them.
            H::yield_now();
            s1_flip(&s.pool)?;
            s.pool.step2_data()?;
            s.pool.step2_map()
        })
    };
    H::join(dropper).map_err(said)??;
    H::join(taker).map_err(said)??;
    let at = H::join(ckpt).map_err(said)?.map_err(said)?;
    let geom = geometry(FANOUT).map_err(said)?;
    let pages = s2_tree_pages(&s.file, at, &geom)?;
    let got = whole(s.dir.root(), |x| match pages.get(&x) {
        Some(bytes) => Ok(bytes.clone()),
        None => Err(invalid(&format!("the image does not map {x}"))),
    });
    let got = got.map_err(said)?;
    let mapped: Pages = pages.keys().copied().collect();
    if got.pages != mapped {
        return Err(format!("mapped {mapped:?}, reached {:?}", got.pages));
    }
    let was = before.trees.get(&X).ok_or("no X")?;
    match got.trees.get(&X) {
        None => {}
        Some(x) if x.state == LIVE && x == was => {}
        Some(x) if x.state == DROPPING && x.pages.is_subset(&was.pages) => {
            met.fetch_add(1, Ordering::Relaxed);
        }
        Some(x) => return Err(format!("the image holds X as {x:?}")),
    }
    settled(&s, &tracker, 2)
}

#[test]
fn long_values_beside_a_checkpoint() {
    explore(0xA7BD_0003, |met| {
        checkpoint_of(chained::<Shuttle>(3, 200).map_err(said)?, met)
    })
    .unwrap();
}

/// The tree whose long values are read and replaced beside the drop of X.
const Z: u64 = 9;

/// The data of a long value of `pages` pages, the last not full.
fn data(u: u64, pages: usize) -> Vec<u8> {
    long(u, 4044 * pages - 100)
}

/// [`store`], in `frames` frames, where X has three long values of two pages, one
/// for each of the tags 4, 5 and 8, and Z two of three.
fn chained<H: Harness>(callers: u32, frames: u32) -> Result<Store<H>, StoreError> {
    let s = store_in::<H>(callers, frames)?;
    for u in [1, 2, 6] {
        lengthen(&s.pool, s.x, &[u], data(u, 2).len())?;
    }
    let z = make(&s.pool, &s.dir, Z)?;
    for u in [1, 2] {
        lengthen(&s.pool, z, &[u], data(u, 3).len())?;
    }
    Ok(s)
}

#[test]
fn long_values() {
    explore(0xA7BD_0001, |met| long_race::<Shuttle>(false, met)).unwrap();
}

#[test]
fn long_values_cold() {
    explore(0xA7BD_0002, |met| long_race::<Shuttle>(true, met)).unwrap();
}

/// The long value of user key `u` in tree `id`, read as a reader does: the entry,
/// then its chain with nothing held.
fn read_long<H: Harness>(
    s: &Store<H>,
    id: u64,
    u: u64,
) -> Result<Rooted<Result<Vec<u8>, StoreError>>, String> {
    let Some(tree) = s.dir.tree(id).map_err(said)? else {
        return Ok(Rooted::Gone);
    };
    let t = LiveTree::new(&s.pool, &tree);
    match t.get(&long_entry(u, &[]).map_err(said)?.0).map_err(said)? {
        Rooted::Gone => Ok(Rooted::Gone),
        Rooted::Live(None) => Err(format!("tree {id} has no long value {u}")),
        Rooted::Live(Some(v)) => {
            H::yield_now();
            Ok(Rooted::Live(t.read_chain(&v)))
        }
    }
}

/// It counts when the unregistered reader lost its chain in the middle.
fn long_race<H: Harness>(cold: bool, met: &Met) -> Result<(), String> {
    let frames = if cold { f_min(5, 3) } else { 200 };
    let s = chained::<H>(5, frames).map_err(said)?;
    let tracker = tracked(&s).map_err(said)?;
    if cold {
        // No tracker: a load that waits for another's load of its page's MapLeaf
        // breaks its rule *wait*.
        evict_everything(&s.pool).map_err(said)?;
    } else {
        watch(&s, &tracker);
    }
    let s = Arc::new(s);
    // One reader's snapshot, registered.
    let registered = Arc::new(AtomicU64::new(1));
    let reader = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        let registered = Arc::clone(&registered);
        H::spawn(move || -> Result<(), String> {
            let got = read_long(&s, X, 1)?;
            tracker.returned(0);
            registered.store(0, Ordering::Relaxed);
            match got {
                Rooted::Live(Ok(v)) if v == data(1, 2) => Ok(()),
                other => Err(format!("a registered reader got {other:?}")),
            }
        })
    };
    let stranger = {
        let (s, tracker, met) = (Arc::clone(&s), tracker.clone(), Arc::clone(met));
        H::spawn(move || -> Result<(), String> {
            for u in [6, 2] {
                match read_long(&s, X, u)? {
                    Rooted::Live(Ok(v)) if v == data(u, 2) => {}
                    Rooted::Live(Err(StoreError::Corrupt(_))) => {
                        met.fetch_add(1, Ordering::Relaxed);
                    }
                    Rooted::Gone => return Ok(()),
                    other => return Err(format!("an unregistered reader got {other:?}")),
                }
                tracker.returned(0);
            }
            Ok(())
        })
    };
    let other = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        H::spawn(move || -> Result<(), String> {
            for _ in 0..2 {
                match read_long(&s, Z, 2)? {
                    Rooted::Live(Ok(v)) if v == data(2, 3) => {}
                    got => return Err(format!("beside a drop, Z's reader got {got:?}")),
                }
                tracker.returned(0);
            }
            Ok(())
        })
    };
    let writer = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        H::spawn(move || -> Result<(), String> {
            // X's own long value, before or after the mark; then Z's, twice.
            for (id, u, new) in [(X, 6, data(6, 2)), (Z, 1, data(7, 3)), (Z, 1, data(8, 3))] {
                let Some(tree) = s.dir.tree(id).map_err(said)? else {
                    continue;
                };
                let (key, v) = long_entry(u, &new).map_err(said)?;
                let got = LiveTree::new(&s.pool, &tree).put(&key, &v, 0, Over::Any);
                tracker.returned(0);
                match got.map_err(said)? {
                    Rooted::Live(Put::Replaced) => {}
                    Rooted::Gone if id == X => {}
                    got => return Err(format!("a put into {id} gave {got:?}")),
                }
            }
            Ok(())
        })
    };
    let dropper = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        H::spawn(move || {
            while registered.load(Ordering::Relaxed) != 0 {
                H::yield_now();
            }
            drop_all(&s, &tracker, &AtomicU64::new(0))
        })
    };
    for t in [reader, stranger, other, writer, dropper] {
        H::join(t).map_err(said)??;
    }
    tracker.check()?;
    if let Some(class) = s.pool.poison().class() {
        return Err(format!("the store is marked {class:?}"));
    }
    let got = exact(&s.pool, &s.dir).map_err(said)?;
    if got.trees.keys().ne(&[Y, Z]) {
        return Err(format!("trees {:?}", got.trees.keys()));
    }
    let mut want = Vec::new();
    for (u, v) in [(1, data(8, 3)), (2, data(2, 3))] {
        want.push(long_entry(u, &v).map_err(said)?);
    }
    match got.trees.get(&Z) {
        Some(z) if z.entries == want => Ok(()),
        z => Err(format!("Z has {:?} pages", z.map(|z| &z.pages))),
    }
}

#[test]
fn a_dropping_name() {
    explore(0xA7BC_0005, dropping_name::<Shuttle>).unwrap();
}

/// A name that is `dropping` and stays unchanged under the root's latch names
/// X's own root: a page in use, whose entries are X's. Y's keys have another ts.
/// It counts such reads.
fn dropping_name<H: Harness>(met: &Met) -> Result<(), String> {
    let s = store::<H>(3).map_err(said)?;
    let tracker = tracked(&s).map_err(said)?;
    watch(&s, &tracker);
    let s = Arc::new(s);
    let reader = {
        let (s, tracker, met) = (Arc::clone(&s), tracker.clone(), Arc::clone(met));
        let tree = s.dir.tree(X).map_err(said)?.ok_or("no X")?;
        H::spawn(move || -> Result<(), String> {
            while let Some(name) = tree.name() {
                H::yield_now();
                let key = PageKey::Lpid(name.root);
                let found = s.pool.pin_page(key, &Hold::nothing()).map_err(said)?;
                let nucleus_store::buf::PinOutcome::Pinned(p) = found else {
                    if tree.name() == Some(name) {
                        return Err("an entry that stays names an unmapped root".into());
                    }
                    continue;
                };
                let g = p.latch_shared().map_err(said)?;
                if tree.name() == Some(name) {
                    let ours = |k: &[u8]| (1..=6).any(|u| k == ek(u, 5));
                    let right = match cells_in(&g).map_err(said)? {
                        Cells::Leaf(_) => false,
                        Cells::Inner(kids, _) => kids.iter().all(|(_, sep)| ours(sep)),
                    };
                    if g.is_freed() || !right {
                        return Err(format!("{name:?} was valid on another's page"));
                    }
                    met.fetch_add(u64::from(name.state as u8 == DROPPING), Ordering::Relaxed);
                }
                drop(g);
                drop(p);
                tracker.returned(0);
            }
            Ok(())
        })
    };
    let dropper = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        H::spawn(move || drop_all(&s, &tracker, &AtomicU64::new(0)))
    };
    let taker = {
        let (s, tracker) = (Arc::clone(&s), tracker.clone());
        H::spawn(move || fill_y(&s, &tracker, 2))
    };
    H::join(reader).map_err(said)??;
    H::join(dropper).map_err(said)??;
    H::join(taker).map_err(said)??;
    settled(&s, &tracker, 2)
}

/// The steps of `t_dir_root_no_stall`'s fixture, each set once.
#[derive(Default)]
struct Stage {
    /// The sweep has read D's name.
    named: AtomicU64,
    /// The walk's first operation of the end is over: the last step follows.
    last: AtomicU64,
    /// The sweep holds D's root and stays.
    held: AtomicU64,
    /// The last step waits for D's root, and holds the directory's leaf.
    waits: AtomicU64,
    /// Readers and writers of Y that are through.
    through: AtomicU64,
}

/// Wait until `flag` is `n`.
fn until<H: Harness>(flag: &AtomicU64, n: u64) {
    while flag.load(Ordering::Relaxed) < n {
        H::yield_now();
    }
}

#[test]
fn t_dir_root_no_stall() {
    explore(0xA7BC_0006, no_stall::<Shuttle>).unwrap();
}

/// §15's I-LATCH fixture. X, D and Y have their entries in one directory leaf. A
/// chain's insert holds X's leaf root, a sweep step that named D while it was
/// `live` stays under D's root's latch, the drop's last step holds the directory
/// leaf and waits for that root, and a CreateTree waits for the leaf. The sweep
/// lets go only once a reader and a writer of Y are through. No thread but the
/// dropper and the creator may ask for a directory page.
fn no_stall<H: Harness>(met: &Met) -> Result<(), String> {
    const D: u64 = 9;
    let s = store::<H>(6).map_err(said)?;
    let d = make(&s.pool, &s.dir, D).map_err(said)?;
    // The chain needs a leaf root, so X is another tree here.
    let x = make(&s.pool, &s.dir, 6).map_err(said)?;
    plant(&s.pool, x, &leaf(&mut 1, 2).map_err(said)?).map_err(said)?;
    let dir_root = s.dir.root();
    let stage = Arc::new(Stage::default());
    // Which task is which, by the harness's tag.
    let sweeper = Arc::new(AtomicU64::new(u64::MAX));
    let changers = Arc::new(std::sync::Mutex::new(Vec::<usize>::new()));
    let wrong = Arc::new(AtomicU64::new(0));
    {
        let (stage, sweeper) = (Arc::clone(&stage), Arc::clone(&sweeper));
        let (changers, wrong) = (Arc::clone(&changers), Arc::clone(&wrong));
        s.pool.set_probe(Arc::new(move |point, key, _| {
            let me = shuttle_tag();
            let changes = changers.lock().map(|c| c.contains(&me)).unwrap_or_default();
            let asks = matches!(point, HookPoint::LatchTaking | HookPoint::LatchBlocking);
            if asks && key == PageKey::Lpid(dir_root) && !changes {
                wrong.fetch_add(1, Ordering::Relaxed);
            }
            if key != PageKey::Lpid(d) {
                return;
            }
            if point == HookPoint::LatchGranted && me as u64 == sweeper.load(Ordering::Relaxed) {
                stage.held.store(1, Ordering::Relaxed);
                until::<H>(&stage.waits, 1);
                until::<H>(&stage.through, 2);
            }
            if point == HookPoint::LatchQueued && changes {
                stage.waits.store(1, Ordering::Relaxed);
            }
        }));
    }
    // The walk's first operation finds the last step due; the last step begins
    // once the sweep has D's root.
    let dir = {
        let stage = Arc::clone(&stage);
        s.dir.with_hook(Arc::new(move |e: &TreeEvent| {
            if matches!(e, TreeEvent::GateReleased { mutated: false })
                && stage.last.load(Ordering::Relaxed) == 1
            {
                stage.last.store(2, Ordering::Relaxed);
                until::<H>(&stage.held, 1);
            }
        }))
    };
    let s = Arc::new(Store { dir, ..s });
    let tag = |list: &Arc<std::sync::Mutex<Vec<usize>>>| {
        if let Ok(mut list) = list.lock() {
            list.push(shuttle_tag());
        }
    };

    let chain = {
        let s = Arc::clone(&s);
        H::spawn(move || -> Result<(), String> {
            let tree = s.dir.tree(6).map_err(said)?.ok_or("no X")?;
            let long = live(&[1; 6000]).map_err(said)?;
            let got = LiveTree::new(&s.pool, &tree).insert(&ek(50, 5), &long, 0);
            got.map(|_| ()).map_err(said)
        })
    };
    let sweep = {
        let (s, stage, sweeper) = (Arc::clone(&s), Arc::clone(&stage), Arc::clone(&sweeper));
        H::spawn(move || -> Result<(), String> {
            sweeper.store(shuttle_tag() as u64, Ordering::Relaxed);
            let tree = s.dir.tree(D).map_err(said)?.ok_or("no D")?;
            let hook: TreeHook = Arc::new(move |e: &TreeEvent| {
                if matches!(e, TreeEvent::RootRead { .. }) {
                    stage.named.store(1, Ordering::Relaxed);
                    until::<H>(&stage.last, 2);
                }
            });
            let got = Do::Sweep.run(&LiveTree::new(&s.pool, &tree).with_hook(hook), 1);
            match got.map_err(said)? {
                Rooted::Gone => Ok(()),
                other => Err(format!("the sweep of a dropping tree gave {other:?}")),
            }
        })
    };
    let dropper = {
        let (s, stage) = (Arc::clone(&s), Arc::clone(&stage));
        let (changers, met) = (Arc::clone(&changers), Arc::clone(met));
        H::spawn(move || -> Result<(), String> {
            tag(&changers);
            until::<H>(&stage.named, 1);
            if s.dir.drop_tree(&s.pool, D, 0).map_err(said)? != Dropped::Marked {
                return Err("D was not live".into());
            }
            let mut walk = s.dir.walk(D).map_err(said)?.ok_or("no walk")?;
            stage.last.store(1, Ordering::Relaxed);
            let got = walk.step(&s.pool).map_err(said)?;
            met.fetch_add(1, Ordering::Relaxed);
            match got {
                Walked::Done => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
    };
    let creator = {
        let (s, stage, changers) = (Arc::clone(&s), Arc::clone(&stage), Arc::clone(&changers));
        H::spawn(move || -> Result<(), String> {
            tag(&changers);
            until::<H>(&stage.waits, 1);
            let made = s.dir.create_tree(&s.pool, 10, TreeKind::Relation);
            made.map(|_| ()).map_err(said)
        })
    };
    let users = [Do::Get, Do::Insert].map(|op| {
        let (s, stage) = (Arc::clone(&s), Arc::clone(&stage));
        H::spawn(move || -> Result<(), String> {
            until::<H>(&stage.waits, 1);
            let tree = s.dir.tree(Y).map_err(said)?.ok_or("no Y")?;
            let got = op.run(&LiveTree::new(&s.pool, &tree), 90);
            stage.through.fetch_add(1, Ordering::Relaxed);
            match got.map_err(said)? {
                Rooted::Live(_) => Ok(()),
                Rooted::Gone => Err("Y is gone".into()),
            }
        })
    });
    for t in [chain, sweep, dropper, creator] {
        H::join(t).map_err(said)??;
    }
    for t in users {
        H::join(t).map_err(said)??;
    }
    match wrong.load(Ordering::Relaxed) {
        0 => {}
        n => return Err(format!("{n} latches of the directory by others")),
    }
    if let Some(class) = s.pool.poison().class() {
        return Err(format!("the store is marked {class:?}"));
    }
    // The chain is no page the model reads, so each tree's own walk says it.
    let mut pages = Pages::from([dir_root]);
    let mut ids = Vec::new();
    for (id, name) in s.dir.trees().map_err(said)? {
        ids.push(id);
        pages.extend(BTree::at(&s.pool, name.root).pages().map_err(said)?);
    }
    let used = drop_support::used(&s.pool).map_err(said)?;
    if ids != [6, X, Y, 10] || used != pages {
        return Err(format!("trees {ids:?}, in use {used:?}, reached {pages:?}"));
    }
    Ok(())
}
