//! A page found cold and then unmapped (S-STORE §5.3 "Pins guarantee residency,
//! not identity", §5.4 "What a pin finds"; card A-7b-N-COLD). An operation that
//! needs a page that is not resident lets go of its path and pins the page
//! holding nothing; another operation may merge the page away in between.
//!
//! A first run of each operation, from a store with no page resident, lists its
//! cold restarts and says of each page whether it is an inner page and
//! whether it lies on the way to the key or beside it. Then the operation runs
//! again once for each kind of restart, and at that restart the page goes: deletes
//! in the page before it make a merge that frees it, its frame is evicted, and in
//! some tests its LPID goes to another page. The answer and the tree must be those of
//! a run after the deletes. Or the page's map entry is cleared under a parent
//! that still names it, which is damage.
//!
//! Mutants, `-R` in the reader and `-W` in the writers' restart where there are
//! two: COLD-UNMAPPED-FATAL, COLD-JUDGE-UNLATCHED, COLD-UNMAPPED-SPIN,
//! COLD-JUDGE-BY-PIN, COLD-KEPT-FOR-ANOTHER. The races are `cold_race.rs`'s.

mod btree_support;
mod btree_wb_support;
mod root_support;
mod wb_support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use btree_support::live;
use btree_wb_support::{Cells, cells_of, evict_out, invalid, pages_of, pin, store_at_floor};
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Directory, GcStep, LiveTree, Marks, Over, RestartCause, Rooted, SweepPos, Swept,
    TreeEvent, TreeHook,
};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::entry;
use nucleus_store::meta::Ref;
use nucleus_store::page::{self, Kind};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use root_support::{FANOUT, make, take_down};
use wb_support::WbFile;

type Res<T = ()> = Result<T, StoreError>;
type StdPool = Pool<WbFile, StdPrimitives>;
type Entries = Vec<(Vec<u8>, Vec<u8>)>;

/// The tree every test is about, one whose root has a lower LPID, and others.
const X: u64 = 7;
const LOW: u64 = 8;
const Z: u64 = 100;

/// X's user keys are the even numbers up to twice this.
const N: u64 = 200;

/// The key the single operations go to: in the middle of X, on a leaf and under
/// an inner page that are not the first below their parents, so that a merge
/// frees them, which [`world`] checks.
const AT: u64 = 200;

struct World {
    pool: StdPool,
    dir: Directory,
    root: u64,
    /// The user key the operation is at.
    at: AtomicU64,
}

/// The entry key of user key `u`: long, so that three levels take few pages.
fn key(u: u64) -> Vec<u8> {
    entry::entry_key(&[&[7u8; 290][..], &u.to_be_bytes()].concat(), 5)
}

/// X with three levels.
fn world() -> Res<Arc<World>> {
    let (_file, pool) = store_at_floor(300, FANOUT, 3, 4)?;
    let dir = Directory::create(&pool)?;
    make(&pool, &dir, LOW)?;
    let root = make(&pool, &dir, X)?;
    let x = BTree::at(&pool, root);
    for u in 1..=N {
        x.insert(&key(2 * u), &live(&[1; 9])?, 0)?;
    }
    let at = AtomicU64::new(AT);
    let w = Arc::new(World {
        pool,
        dir,
        root,
        at,
    });
    let way = way(&w, &key(AT))?;
    for pair in way.windows(2) {
        if !matches!(cells_of(&w.pool, pair[0])?, Cells::Inner(kids, _) if kids[0].0 != pair[1]) {
            return Err(invalid("the way to the key goes by a first child"));
        }
    }
    if way.len() != 3 {
        return Err(invalid(&format!("X has {} levels", way.len())));
    }
    Ok(w)
}

/// Evict every page that nobody has pinned.
fn chill(pool: &StdPool) -> Res {
    for x in 1..pool.lpid_stats()?.next_lpid {
        let at = PageKey::Lpid(x);
        if let Some(f) = pool.frame_of(at)?
            && pool.frame_info(f)?.pins == 0
        {
            evict_out(pool, at)?;
        }
    }
    Ok(())
}

/// The pages that are resident.
fn resident(pool: &StdPool) -> Res<BTreeSet<u64>> {
    let mut out = BTreeSet::new();
    for x in 1..pool.lpid_stats()?.next_lpid {
        if pool.frame_of(PageKey::Lpid(x))?.is_some() {
            out.insert(x);
        }
    }
    Ok(out)
}

/// Every entry of the tree at `root`, which must be sound.
fn entries(w: &World, root: u64) -> Res<Entries> {
    let tree = BTree::at(&w.pool, root);
    tree.check().map_err(StoreError::Corrupt)?;
    let (mut out, mut from) = (Vec::new(), Vec::new());
    while let Some((k, v)) = tree.seek_ge(&from)? {
        from = [&k[..], &[0]].concat();
        out.push((k, v));
    }
    Ok(out)
}

/// What an operation of the tests is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum What {
    Get,
    Seek,
    /// A seek past the last key of its leaf, so that it goes on at the bound.
    SeekOn,
    Insert,
    Put,
    Delete,
    DeleteSame,
    /// Deletes of the 40 keys from [`AT`] on: packs of leaves and inner pages,
    /// with their neighbours on both sides.
    Deletes,
    /// A whole sweep that leaves one entry of eight: junctions and cascades.
    Sweep,
}

const ALL: [What; 9] = [
    What::Get,
    What::Seek,
    What::SeekOn,
    What::Insert,
    What::Put,
    What::Delete,
    What::DeleteSame,
    What::Deletes,
    What::Sweep,
];

/// The sweep's rule.
struct Most;

impl GcStep for Most {
    fn marks(&mut self, l: &[(&[u8], &[u8])], r: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        let of = |leaf: &[(&[u8], &[u8])]| {
            let kept: Vec<Vec<u8>> = (1..=N / 8).map(|u| key(16 * u)).collect();
            let marked =
                |(i, e): (usize, &(&[u8], &[u8]))| (!kept.iter().any(|k| k == e.0)).then_some(i);
            leaf.iter().enumerate().filter_map(marked).collect()
        };
        Ok(Marks { l: of(l), r: of(r) })
    }
}

impl What {
    fn reads(self) -> bool {
        matches!(self, What::Get | What::Seek | What::SeekOn)
    }

    /// Run it; the answer as text.
    fn run(self, w: &World, hook: TreeHook) -> Res<String> {
        let entry = w.dir.tree(X)?.ok_or_else(|| invalid("no X"))?;
        let t = LiveTree::new(&w.pool, &entry).with_hook(hook);
        w.at.store(AT, Ordering::SeqCst);
        chill(&w.pool)?;
        let (k, v) = (key(AT), live(&[1; 9])?);
        Ok(match self {
            What::Get => format!("{:?}", t.get(&k)?),
            What::Seek => format!("{:?}", t.seek_ge(&k)?),
            What::SeekOn => format!(
                "{:?}",
                t.seek_ge(&[&last_beside(world()?.as_ref())?[..], &[0]].concat())?
            ),
            What::Insert => format!("{:?}", t.insert(&key(AT + 1), &v, 0)?),
            What::Put => format!("{:?}", t.put(&k, &live(&[2; 7])?, 0, Over::Any)?),
            What::Delete => format!("{:?}", t.delete(&k)?),
            What::DeleteSame => format!("{:?}", t.delete_same(&k, &v)?),
            What::Deletes => {
                for i in 0..40 {
                    w.at.store(AT + 2 * i, Ordering::SeqCst);
                    let Rooted::Live(_) = t.delete(&key(AT + 2 * i))? else {
                        return Err(invalid("a live tree is gone"));
                    };
                    chill(&w.pool)?;
                }
                String::new()
            }
            What::Sweep => {
                let mut pos = SweepPos::start();
                while t.sweep_step(&mut pos, &mut Most)? == Rooted::Live(Swept::Step) {
                    chill(&w.pool)?;
                }
                String::new()
            }
        })
    }
}

/// The pages on the way to `k`, the root first.
fn way(w: &World, k: &[u8]) -> Res<Vec<u64>> {
    let mut way = vec![w.root];
    let mut x = w.root;
    while let Cells::Inner(kids, right) = cells_of(&w.pool, x)? {
        x = kids.iter().find(|c| k < &c.1[..]).map_or(right, |c| c.0);
        way.push(x);
    }
    Ok(way)
}

/// The last key of the leaf that holds [`AT`].
fn last_beside(w: &World) -> Res<Vec<u8>> {
    let leaf = way(w, &key(AT))?.pop().ok_or_else(|| invalid("no way"))?;
    let Cells::Leaf(cells) = cells_of(&w.pool, leaf)? else {
        return Err(invalid("an inner page"));
    };
    Ok(cells
        .last()
        .ok_or_else(|| invalid("an empty leaf"))?
        .0
        .clone())
}

/// Every key under page `x`.
fn under(w: &World, x: u64) -> Res<Vec<Vec<u8>>> {
    match cells_of(&w.pool, x)? {
        Cells::Leaf(cells) => Ok(cells.into_iter().map(|c| c.0).collect()),
        Cells::Inner(kids, right) => {
            let mut keys = Vec::new();
            for kid in kids.iter().map(|c| c.0).chain([right]) {
                keys.extend(under(w, kid)?);
            }
            Ok(keys)
        }
    }
}

/// The page before `x` under its parent, if there is one.
fn before(w: &World, x: u64) -> Res<Option<u64>> {
    for p in pages_of(&w.pool, w.root)? {
        if let Cells::Inner(kids, right) = cells_of(&w.pool, p)? {
            let kids: Vec<u64> = kids.iter().map(|c| c.0).chain([right]).collect();
            if let Some(i) = kids.iter().position(|kid| *kid == x) {
                return Ok(i.checked_sub(1).map(|i| kids[i]));
            }
        }
    }
    Err(invalid("no page names it"))
}

/// Merge page `x` away: delete the keys under the page before it until that one
/// takes `x`'s entries and frees it. The keys deleted; `None` if `x` is the
/// first child of its parent, which no merge frees.
fn merge_away(w: &World, x: u64) -> Res<Option<Vec<Vec<u8>>>> {
    let Some(left) = before(w, x)? else {
        return Ok(None);
    };
    let tree = BTree::at(&w.pool, w.root);
    let mut keys = Vec::new();
    // A pack that moves entries instead makes `x` smaller, and the next fits.
    for _ in 0..4 {
        for k in under(w, left)? {
            if !pages_of(&w.pool, w.root)?.contains(&x) {
                break;
            }
            tree.delete(&k)?;
            keys.push(k);
        }
    }
    if pages_of(&w.pool, w.root)?.contains(&x) {
        return Ok(None);
    }
    chill(&w.pool)?;
    if w.pool.frame_of(PageKey::Lpid(x))?.is_some() || !w.pool.entry_of(x)?.is_null() {
        return Err(invalid("a page that was merged away is there"));
    }
    Ok(Some(keys))
}

/// Clear the map entry of `x`, which no frame holds.
fn unmap(w: &World, x: u64) -> Res {
    let gate = w.pool.gate_shared()?;
    let leaf = pin(&w.pool, PageKey::MapLeaf(x / FANOUT), &Hold::gated(&gate))?;
    w.pool.set_entry(x, Ref::NULL, &gate)?;
    drop(leaf);
    drop(gate);
    Ok(())
}

/// Which page a restart is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Role {
    inner: bool,
    /// Not on the way to the operation's key.
    beside: bool,
}

/// What happens to the page at the chosen restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Then {
    /// It is merged away.
    Goes,
    /// The same, and its LPID is another tree's root then.
    Root,
    /// Or a page of a chain of another tree's.
    Chain,
    /// Or a leaf of X in another place.
    Leaf,
    /// Or an inner page of X.
    Inner,
    /// Its parent names it still, and it is unmapped.
    Damaged,
}

/// Give the free LPID `x` to what `then` says.
fn reuse(w: &World, x: u64, then: Then) -> Res {
    let kind = |x| -> Res<Kind> {
        let p = pin(&w.pool, PageKey::Lpid(x), &Hold::nothing())?;
        Ok(page::read_header(&p.latch_shared()?)?.kind)
    };
    let mapped = |x| Ok::<_, StoreError>(!w.pool.lpid_is_free(x)?);
    let tree = BTree::at(&w.pool, w.root);
    let v = live(&[1; 9])?;
    match then {
        Then::Goes | Then::Damaged => return Ok(()),
        Then::Root => {
            for z in Z.. {
                if make(&w.pool, &w.dir, z)? == x {
                    break;
                }
            }
        }
        Then::Chain => {
            let z = BTree::at(&w.pool, make(&w.pool, &w.dir, Z)?);
            for u in 1.. {
                if mapped(x)? {
                    break;
                }
                z.insert(&key(u), &live(&[1; 6000])?, 0)?;
            }
            // The tree's own root took the LPID: that is `Root`'s case.
            if kind(x)? != Kind::Overflow && x != z.root() {
                return Err(invalid("no chain page"));
            }
        }
        Then::Leaf => {
            for u in 1.. {
                if mapped(x)? {
                    break;
                }
                tree.insert(&key(10_000 + u), &v, 0)?;
            }
            if kind(x)? != Kind::Leaf {
                return Err(invalid("no leaf"));
            }
        }
        Then::Inner => {
            // Two trees keep `x` and a lower LPID until an insert allocates two
            // pages: the leaf takes the lower and the inner page the other.
            let mut z = Z;
            while make(&w.pool, &w.dir, z)? != x {
                z += 1;
            }
            for u in 1.. {
                let (pool, hook) = (&w.pool, Arc::new(AtomicU64::new(0)));
                let two = Arc::clone(&hook);
                let on: TreeHook = Arc::new(move |e: &TreeEvent| {
                    if matches!(e, TreeEvent::BeforeAlloc { lpids: 2.. }) {
                        two.store(1, Ordering::SeqCst);
                    }
                });
                // One insert ahead of the split, on a key that splits nothing.
                let full = splits_inner(w)?;
                if full {
                    take_down(pool, &w.dir, LOW)?;
                    take_down(pool, &w.dir, z)?;
                }
                BTree::at(pool, w.root)
                    .with_hook(on)
                    .insert(&key(10_000 + u), &v, 0)?;
                if full {
                    if hook.load(Ordering::SeqCst) == 0 {
                        return Err(invalid("no split of two levels"));
                    }
                    break;
                }
            }
            if kind(x)? != Kind::Inner {
                return Err(invalid("no inner page"));
            }
        }
    }
    chill(&w.pool)
}

/// Whether the next insert past every key splits a leaf and the page above it.
fn splits_inner(w: &World) -> Res<bool> {
    let way = way(w, &key(99_999))?;
    let [.., above, leaf] = way[..] else {
        return Err(invalid("X has one level"));
    };
    let room = |x: u64| -> Res<usize> {
        let p = pin(&w.pool, PageKey::Lpid(x), &Hold::nothing())?;
        let h = page::header(&p.latch_shared()?)?;
        Ok(h.free_end - h.free_start)
    };
    // A cell of either page is under 350 bytes and above 300.
    Ok(room(leaf)? < 300 && room(above)? < 300)
}

/// What a run did.
struct Ran {
    got: Res<String>,
    /// The page and the role of each cold restart.
    colds: Vec<(u64, Role)>,
    /// The keys that went at the chosen restart.
    went: Option<Vec<Vec<u8>>>,
}

/// Run `what`; at its `nth` cold restart below the root, `then`.
fn run(w: &Arc<World>, what: What, nth: usize, then: Then) -> Res<Ran> {
    let state = Arc::new(Mutex::new((Vec::new(), None)));
    let (of, to) = (Arc::clone(w), Arc::clone(&state));
    let on_cold = move |x: u64| -> Res {
        let was = resident(&of.pool)?;
        let at = key(of.at.load(Ordering::SeqCst));
        let role = Role {
            inner: matches!(cells_of(&of.pool, x)?, Cells::Inner(..)),
            beside: !way(&of, &at)?.contains(&x),
        };
        // Only what this look loaded goes: an operation whose pages all went at
        // each restart would never end.
        for x in resident(&of.pool)?.difference(&was) {
            evict_out(&of.pool, PageKey::Lpid(*x))?;
        }
        let mut state = to.lock().unwrap_or_else(PoisonError::into_inner);
        state.0.push((x, role));
        if state.0.len() > 2_000 {
            return Err(invalid("the operation restarts without end"));
        }
        if state.0.len() == nth {
            if then == Then::Damaged {
                state.1 = Some(Vec::new());
                return unmap(&of, x);
            }
            state.1 = merge_away(&of, x)?;
            if state.1.is_some() {
                reuse(&of, x, then)?;
            }
        }
        Ok(())
    };
    let root = w.root;
    let hook: TreeHook = Arc::new(move |e: &TreeEvent| {
        let cold = match e {
            TreeEvent::ReaderRestart { cold } => *cold,
            TreeEvent::Restart {
                cause: RestartCause::ColdPage(cold),
                ..
            } => *cold,
            _ => return,
        };
        if let PageKey::Lpid(x) = cold
            && x != root
        {
            // On a thread of its own: this one is inside an operation.
            let done = thread::scope(|s| s.spawn(|| on_cold(x)).join());
            assert!(matches!(done, Ok(Ok(()))), "{done:?}");
        }
    });
    let got = what.run(w, hook);
    let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
    Ok(Ran {
        got,
        colds: std::mem::take(&mut state.0),
        went: state.1.take(),
    })
}

/// The restarts of `what` to try: of each role the first `most`, by number.
fn chosen(what: What, most: usize) -> Res<Vec<(usize, Role)>> {
    let all = run(&world()?, what, 0, Then::Goes)?.colds;
    let mut out: Vec<(usize, Role)> = Vec::new();
    for (i, (_, role)) in all.into_iter().enumerate() {
        if out.iter().filter(|(_, r)| *r == role).count() < most {
            out.push((i + 1, role));
        }
    }
    Ok(out)
}

/// `what` with its page gone at restart `nth`, against `what` after the same
/// deletes. Whether the page went.
fn gone(what: What, nth: usize, then: Then) -> Res<bool> {
    let w = world()?;
    let ran = run(&w, what, nth, then)?;
    let Some(went) = ran.went else {
        return Ok(false);
    };
    let got = ran.got?;
    assert_eq!(w.pool.poison().class(), None);
    // The same with no restart in between, before the deletes and after them:
    // a delete packs once its entry has gone, so the deletes may come later.
    let quiet: TreeHook = Arc::new(|_: &TreeEvent| {});
    let (before, after) = (world()?, world()?);
    let first = what.run(&before, Arc::clone(&quiet))?;
    for k in &went {
        BTree::at(&after.pool, after.root).delete(k)?;
    }
    let second = what.run(&after, quiet)?;
    assert!(
        got == second || (what == What::Delete && got == first),
        "{got}"
    );
    // What `reuse` put into X lies past every other key.
    let mut held = entries(&w, w.root)?;
    held.retain(|e| e.0 < key(10_000));
    let want = entries(&after, after.root)?;
    let of = |list: &Entries| -> Vec<u64> {
        let user = |k: &[u8]| (1..=2 * N + 1).find(|u| key(*u) == k);
        list.iter().filter_map(|e| user(&e.0)).collect()
    };
    // A cascade ends at the fence of the pages it finds, so a sweep may pass
    // over entries that a merge moved under a page it had done: then it leaves
    // entries, and takes none it should not.
    let left = |e: &(Vec<u8>, Vec<u8>)| want.contains(e) || !went.contains(&e.0);
    let swept = what == What::Sweep && want.iter().all(|e| held.contains(e));
    assert!(
        held == want || (swept && held.iter().all(left)),
        "{what:?} {nth}: {:?}, not {:?}; went {}",
        of(&held),
        of(&want),
        went.len()
    );
    Ok(true)
}

/// Rulings 1 and 2: at every kind of cold restart of every operation the page
/// is merged away and leaves its frame.
#[test]
fn a_page_merged_away_is_no_damage() {
    let mut seen = BTreeSet::new();
    thread::scope(|s| {
        let one = |what: What| {
            let mut roles = Vec::new();
            for (nth, role) in chosen(what, 20).unwrap() {
                if gone(what, nth, Then::Goes).unwrap() {
                    roles.push(role);
                }
            }
            (what, roles)
        };
        let runs = ALL.map(|what| s.spawn(move || one(what)));
        for run in runs {
            let (what, roles) = run.join().unwrap();
            assert!(roles.iter().any(|r| !r.inner), "{what:?}: {roles:?}");
            assert!(roles.iter().any(|r| r.inner), "{what:?}: {roles:?}");
            if matches!(what, What::Deletes | What::Sweep) {
                seen.extend(roles);
            }
        }
    });
    // Leaves and inner pages, on the way and beside it.
    assert_eq!(seen.len(), 4, "{seen:?}");
}

/// Ruling 2: the LPID is taken again, by a page of another tree, by a chain, or
/// by X itself at the same level or another. The parent does not name it at the
/// key, so it is never read there.
#[test]
fn a_page_reused_elsewhere_is_not_read() {
    thread::scope(|s| {
        for then in [Then::Root, Then::Chain, Then::Leaf, Then::Inner] {
            s.spawn(move || {
                for what in ALL {
                    let leaf = chosen(what, 6).unwrap().into_iter();
                    let went = leaf
                        .filter(|(_, role)| !role.inner)
                        .find(|(nth, _)| gone(what, *nth, then).unwrap());
                    assert!(went.is_some(), "{what:?} {then:?}");
                }
            });
        }
    });
}

/// Ruling 4: a parent that names an unmapped page is damage, XX001, at the
/// second look and with no further restart for that page. A read marks nothing,
/// a gated operation marks.
#[test]
fn a_named_page_that_is_unmapped_is_damage() {
    for what in ALL {
        for (nth, role) in chosen(what, 1).unwrap() {
            let w = world().unwrap();
            let ran = run(&w, what, nth, Then::Damaged).unwrap();
            let got = ran.got;
            assert!(
                matches!(&got, Err(StoreError::Corrupt(why)) if why.contains("unmapped")),
                "{what:?} {role:?}: {got:?}"
            );
            assert_eq!(ran.colds.len(), nth, "{what:?} {role:?}: {:?}", ran.colds);
            let class = (!what.reads()).then_some(Sqlstate::DataCorrupted);
            assert_eq!(w.pool.poison().class(), class, "{what:?} {role:?}");
        }
    }
}

/// Ruling 1's other half, and ruling 3: the page goes, a pin finds it unmapped,
/// and before the next descent X takes the LPID again for the page that holds the
/// key, which is evicted. It is named, not resident, and mapped: a cold page like
/// any other. At that restart it goes once more, and the operation ends.
#[test]
fn a_page_that_comes_back_is_found() {
    for what in [
        What::Get,
        What::Seek,
        What::Insert,
        What::Put,
        What::Delete,
        What::DeleteSame,
    ] {
        let w = world().unwrap();
        let (of, state) = (Arc::clone(&w), Arc::new(Mutex::new((0u32, 0u64))));
        let to = Arc::clone(&state);
        let step = move |named: Option<u64>| -> Res {
            let mut state = to.lock().unwrap_or_else(PoisonError::into_inner);
            let tree = BTree::at(&of.pool, of.root);
            match (state.0, named) {
                (0, Some(x)) if matches!(cells_of(&of.pool, x)?, Cells::Leaf(_)) => {
                    if merge_away(&of, x)?.is_none() {
                        return Err(invalid("the leaf stayed"));
                    }
                    *state = (1, x);
                }
                // The pin has found it unmapped; the name is read again.
                (1, None) => {
                    let x = state.1;
                    for u in (AT - 21..AT).rev().step_by(2) {
                        if !of.pool.lpid_is_free(x)? {
                            break;
                        }
                        tree.put(&key(u), &live(&[4])?, 0, Over::Any)?;
                    }
                    if way(&of, &key(AT))?.last() != Some(&x) {
                        return Err(invalid("the key is not on the page that came back"));
                    }
                    state.0 = 2;
                    // The pages above stay, so that the next descent gets to it.
                    return evict_out(&of.pool, PageKey::Lpid(x));
                }
                (2, Some(x)) if x == state.1 => {
                    if merge_away(&of, x)?.is_none() {
                        return Err(invalid("the leaf stayed"));
                    }
                    state.0 = 3;
                }
                _ => return Ok(()),
            }
            chill(&of.pool)
        };
        let root = w.root;
        let hook: TreeHook = Arc::new(move |e: &TreeEvent| {
            let named = match e {
                TreeEvent::ReaderRestart {
                    cold: PageKey::Lpid(x),
                }
                | TreeEvent::Restart {
                    cause: RestartCause::ColdPage(PageKey::Lpid(x)),
                    ..
                } if *x != root => Some(*x),
                TreeEvent::RootRead { .. } => None,
                _ => return,
            };
            let done = thread::scope(|s| s.spawn(|| step(named)).join());
            assert!(matches!(done, Ok(Ok(()))), "{done:?}");
        });
        let got = what.run(&w, hook);
        assert!(got.is_ok(), "{what:?}: {got:?}");
        assert_eq!(state.lock().unwrap().0, 3, "{what:?}");
        assert_eq!(w.pool.poison().class(), None, "{what:?}");
        BTree::at(&w.pool, w.root).check().unwrap();
    }
}
