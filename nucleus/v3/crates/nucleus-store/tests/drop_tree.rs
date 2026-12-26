//! DropTree (S-STORE §6.8 "DropTree(id)", §6.7, §5.4, §9.2, §10.5 "Drops";
//! cards A-7b-C and A-7b-D), one thread: the mark, the walk step by step against
//! `drop_support`'s model, the last step's restarts, the claim, the height
//! bound, the images of flips between the steps, and case B of
//! `t_root_name_reuse`. The races are `drop_race.rs`'s, a crash is
//! `drop_crash.rs`'s; the other cases of `t_root_name_reuse` run on the real
//! drop in `root_names.rs` and `root_race.rs`.
//!
//! Mutants: DROP-NO-GCW, DROP-GCW-AT-WALK, DROP-GCW-AGAIN, MARK-TABLE-ONLY,
//! DROP-UNLINK-SPLIT, DROP-EMPTY-PARENT-KEPT, DROP-ENTRY-SPLIT,
//! DROP-FREE-BEFORE-REMOVE, DROP-LAST-MAPLEAF-UNPINNED,
//! DROP-UNLINK-MAPLEAF-UNPINNED, ROOT-UNPUBLISH-LATE, DROP-SECOND-WALK,
//! DROP-CLAIM-KEPT, DROP-WRONG-CELL, DROP-DIR-PATH-KEPT, DROP-COLD-DEPTH,
//! DROP-CHAIN-LEAKED, DROP-CHAIN-FIRST-ONLY, DROP-LEAF-CHAINS, DROP-CHAIN-SPLIT,
//! DROP-CHAIN-UNDER-P, DROP-CHAIN-MAPLEAF-UNPINNED, HEIGHT-SKIP-POISONS,
//! HEIGHT-SKIP-ANY-OP, HEIGHT-SKIP-SILENT, HEIGHT-SKIP-STICKY.

mod btree_support;
mod btree_wb_support;
mod drop_support;
mod wb_support;

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use btree_support::{Shape, ek, f_min, live, over};
use btree_wb_support::{
    evict_everything, evict_out, geometry, invalid, pin, rewrite, s2_tree_pages, store_at_floor,
};
use drop_support::{
    DROPPING, FANOUT, LIVE, Pages, Seen, Whole, even, exact, leaf, lengthen, long, make, plant,
    thin, used, whole,
};
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Created, Directory, DropWalk, Dropped, GcStep, LiveTree, Marks, RestartCause, Rooted,
    SweepPos, Swept, TreeEvent, TreeKind, TreeState, Walked,
};
use nucleus_store::buf::{Hold, HookPoint, ImageSlot, PageKey, Pool};
use nucleus_store::meta::Ref;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::WbFile;
use wb_support::drive::{s1_flip, s3_release};

type Res<T = ()> = Result<T, StoreError>;
type StdPool = Pool<WbFile, StdPrimitives>;
type Act = Box<dyn FnMut(&TreeEvent) + Send>;

/// The tree that is dropped, and one beside it.
const X: u64 = 7;
const Y: u64 = 8;

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A store with X of one shape and Y.
struct World {
    file: Arc<WbFile>,
    pool: Arc<StdPool>,
    dir: Directory,
    /// The directory's events since the last look.
    log: Arc<Mutex<Vec<TreeEvent>>>,
    /// Called with each of them.
    act: Arc<Mutex<Option<Act>>>,
    /// How many entries Y was given.
    y: u64,
}

impl World {
    fn new(frames: u32, callers: u32, h_min: u32, shape: &Shape) -> Res<World> {
        let (file, pool) = store_at_floor(frames, FANOUT, callers, h_min)?;
        let (log, act) = (Arc::<Mutex<Vec<_>>>::default(), Arc::<Mutex<_>>::default());
        let hook = {
            let (log, act) = (Arc::clone(&log), Arc::clone(&act));
            move |e: &TreeEvent| {
                lock(&log).push(e.clone());
                let act: &mut Option<Act> = &mut lock(&act);
                if let Some(act) = act {
                    act(e);
                }
            }
        };
        let dir = Directory::create(&pool)?.with_hook(Arc::new(hook));
        let x = make(&pool, &dir, X)?;
        plant(&pool, x, shape)?;
        make(&pool, &dir, Y)?;
        let mut w = World {
            file,
            pool: Arc::new(pool),
            dir,
            log,
            act,
            y: 0,
        };
        w.grow_y(9)?;
        lock(&w.log).clear();
        Ok(w)
    }

    /// Long values for X, of 2 to 4 pages: leaves with none, with one and with two.
    fn lengthen_x(&self) -> Res {
        let x = self.root(X)?;
        let n = self.exact()?.trees.get(&X).map_or(0, |x| x.entries.len()) as u64;
        for u in (1..=n.max(1)).filter(|u| u % 4 < 2 || n < 4) {
            lengthen(&self.pool, x, &[u], 5000 + 4000 * (u as usize % 3))?;
        }
        Ok(())
    }

    fn root(&self, id: u64) -> Res<u64> {
        let name = self.dir.tree(id)?.and_then(|t| t.name());
        Ok(name.ok_or_else(|| invalid("no such tree"))?.root)
    }

    /// `n` entries more in Y, of which few fill a leaf, so that its splits take
    /// what the drop freed.
    fn grow_y(&mut self, n: u64) -> Res {
        let y = self.root(Y)?;
        for _ in 0..n {
            self.y += 1;
            BTree::at(&self.pool, y).insert(&ek(self.y, 6), &live(&[3; 480])?, 0)?;
        }
        Ok(())
    }

    /// The model, and Y as it was made.
    fn exact(&self) -> Res<Whole> {
        let got = exact(&self.pool, &self.dir)?;
        let y = got.trees.get(&Y).ok_or_else(|| invalid("Y is gone"))?;
        let mut want = Vec::new();
        for u in 1..=self.y {
            want.push((ek(u, 6), live(&[3; 480])?));
        }
        if (y.state, &y.entries) != (LIVE, &want) {
            return Err(invalid("Y changed"));
        }
        Ok(got)
    }

    fn walk(&self, id: u64) -> Res<DropWalk<'_>> {
        let walk = self.dir.walk(id)?;
        walk.ok_or_else(|| invalid("the walk was not given"))
    }

    /// One step: what it answered and which pages it freed, all by one
    /// operation, the only one that mutated, with no restart after a mutation
    /// (§5.6, I-LINK-ATOMIC). One that frees a chain frees one and nothing else,
    /// holding only its leaf (§6.8 step 2 "Chains first").
    fn step(&self, walk: &mut DropWalk<'_>) -> Res<(Walked, Vec<u64>)> {
        lock(&self.log).clear();
        let tree = self.dir.tree(walk.id())?;
        let named = Arc::new(Mutex::new(false));
        let bad = Arc::clone(&named);
        let own = Arc::new(Mutex::new(lock(&self.act).take()));
        let also = Arc::clone(&own);
        *lock(&self.act) = Some(Box::new(move |e| {
            if let Some(act) = &mut *lock(&also) {
                act(e);
            }
            // When an LPID is free, nothing names it (§5.6 I-LINK-ATOMIC).
            let name = tree.as_ref().and_then(|t| t.name());
            if matches!(e, TreeEvent::Freed { lpid } if name.is_some_and(|n| n.root == *lpid)) {
                *lock(&bad) = true;
            }
        }));
        let got = walk.step(&self.pool);
        let own = lock(&own).take();
        *lock(&self.act) = own;
        let got = got?;
        if *lock(&named) {
            return Err(invalid("the root was freed under its name"));
        }
        let (mut freed, mut done, mut now) = (Vec::new(), 0, 0);
        let (mut alone, mut chains) = (0, Vec::new());
        for e in lock(&self.log).iter() {
            match e {
                TreeEvent::Freed { lpid } => {
                    freed.push(*lpid);
                    now += 1;
                }
                TreeEvent::LeafOnly { .. } => alone += 1,
                TreeEvent::ChainFreed { pages, .. } => chains.push(*pages as usize),
                TreeEvent::Restart { mutated: true, .. } => {
                    return Err(invalid("a restart after a mutation"));
                }
                TreeEvent::GateReleased { mutated } => {
                    done += u32::from(*mutated);
                    if now > 0 && !mutated {
                        return Err(invalid("a free in no mutation"));
                    }
                    now = 0;
                }
                _ => {}
            }
        }
        if done != u32::from(matches!(got, Walked::Step | Walked::Done)) {
            return Err(invalid(&format!("{got:?} after {done} mutations")));
        }
        if alone != chains.len() || (alone > 0 && chains != [freed.len()]) {
            return Err(invalid(&format!("chains of {chains:?} among {freed:?}")));
        }
        Ok((got, freed))
    }

    /// Every step of X's walk, `between` before each.
    fn walk_out(&mut self, mut between: impl FnMut(&mut World) -> Res) -> Res<usize> {
        let before = self.exact()?.trees.remove(&X);
        let mut was = before.ok_or_else(|| invalid("no X"))?;
        let mut left = was.pages.clone();
        for n in 1.. {
            between(self)?;
            let (got, freed) = {
                let mut walk = self.walk(X)?;
                self.step(&mut walk)?
            };
            for x in &freed {
                if !left.remove(x) {
                    return Err(invalid(&format!("step {n} freed {x}, not X's or again")));
                }
            }
            // A chain goes whole, with the first entry that names one and no other;
            // a leaf goes when it has none.
            if let Some((key, _)) = was.chains.iter().find(|c| c.1 == freed) {
                let first = was.chains.first().map(|c| &c.0);
                if first != Some(key) {
                    return Err(invalid(&format!("step {n} took a later chain")));
                }
                was.entries.retain(|e| e.0 != *key);
                was.chains.remove(0);
            } else if let Some(x) = freed
                .iter()
                .find(|x| was.chains.iter().any(|c| c.1.contains(x)))
            {
                return Err(invalid(&format!(
                    "step {n} freed {x}, of a chain, by itself"
                )));
            } else {
                let last = |x: &Seen| x.entries.last().cloned();
                let now = self.exact()?.trees.remove(&X);
                let kept = now.as_ref().map_or(Vec::new(), |x| x.entries.clone());
                if !was.entries.ends_with(&kept) || now.is_some_and(|x| last(&x) != last(&was)) {
                    return Err(invalid(&format!("step {n} left other entries")));
                }
                was.entries = kept;
            }
            let now = self.exact()?;
            match (got, now.trees.get(&X)) {
                (Walked::Step, Some(x))
                    if x.state == DROPPING
                        && x.pages == left
                        && (&x.entries, &x.chains) == (&was.entries, &was.chains) =>
                {
                    BTree::at(&self.pool, x.root)
                        .check()
                        .map_err(StoreError::Corrupt)?;
                }
                (Walked::Done, None) if left.is_empty() => return Ok(n),
                other => return Err(invalid(&format!("step {n}: {other:?}, left {left:?}"))),
            }
        }
        Err(invalid("no end"))
    }
}

/// The shapes a drop meets: a leaf root with and without entries, even trees,
/// and trees with pages of one child at each place.
fn shapes() -> Res<Vec<(&'static str, Shape)>> {
    let n = &mut 1;
    Ok(vec![
        ("empty", leaf(n, 0)?),
        ("leaf", leaf(n, 3)?),
        ("two levels", even(n, 2, 5)?),
        ("three levels", even(n, 3, 3)?),
        ("four levels", even(n, 4, 2)?),
        ("thin root", thin(3, leaf(n, 2)?)),
        ("thin over wide", thin(1, even(n, 2, 3)?)),
        (
            "thin first",
            over(vec![thin(2, leaf(n, 1)?), even(n, 3, 2)?])?,
        ),
        (
            "thin last",
            over(vec![even(n, 3, 2)?, thin(2, leaf(n, 1)?)])?,
        ),
        (
            "thin beside thin",
            over(vec![
                thin(1, leaf(n, 1)?),
                thin(1, leaf(n, 1)?),
                even(n, 2, 2)?,
            ])?,
        ),
    ])
}

/// At every step the pages in use are those of the live trees, the directory's
/// and those the walk has not freed yet; each page of the tree goes once; the
/// other tree is as if alone, though it takes the freed pages, and the walk goes
/// on under a new claim each time. With everything in frames and with nothing,
/// without long values and with some.
#[test]
fn t_drop_model() {
    let run = |shape: &Shape, cold: bool, reuse: bool, long: bool| -> Res {
        let mut w = World::new(300, 2, 5, shape)?;
        if long {
            w.lengthen_x()?;
        }
        let r = w.root(X)?;
        let leaves = w.exact()?.trees.remove(&X).map_or(0, |x| x.pages.len());
        assert_eq!(w.dir.drop_tree(&w.pool, X, 3)?, Dropped::Marked);
        let steps = w.walk_out(|w| {
            if reuse {
                w.grow_y(8)?;
            }
            if cold {
                evict_everything(&w.pool)?;
            }
            Ok(())
        })?;
        assert!(steps <= leaves, "{steps} steps for {leaves} pages");
        assert!(w.dir.tree(X)?.is_none());
        assert_eq!(w.dir.drop_tree(&w.pool, X, 3)?, Dropped::Absent);
        // The root's LPID is anybody's now.
        let made = w.dir.create_tree(&w.pool, 9, TreeKind::Relation)?;
        assert_eq!(made, Created::New);
        if !reuse && !cold {
            assert!(w.root(9)? <= r, "a freed LPID was not taken");
        }
        w.exact()?;
        assert_eq!(w.pool.poison().class(), None);
        Ok(())
    };
    for (name, shape) in shapes().unwrap() {
        for (cold, reuse) in [(false, false), (true, false), (false, true), (true, true)] {
            for long in [false, true] {
                run(&shape, cold, reuse, long)
                    .unwrap_or_else(|e| panic!("{name}, {cold} {reuse} {long}: {e}"));
            }
        }
    }
}

/// A tree that inserts and deletes made, of three levels.
#[test]
fn a_drop_of_a_grown_tree() {
    let run = || -> Res {
        let mut w = World::new(300, 2, 4, &leaf(&mut 1, 0)?)?;
        let r = w.root(X)?;
        let t = BTree::at(&w.pool, r);
        let key = |i: u64| {
            let u = i * 7919 % 1009;
            [&[7u8; 300][..], &ek(u, 5)].concat()
        };
        for i in 0..260 {
            t.insert(&key(i), &live(&[1; 40])?, 0)?;
        }
        for i in (0..260).filter(|i| i % 3 != 0) {
            t.delete(&key(i))?;
        }
        assert!(t.check().map_err(StoreError::Corrupt)?.height >= 3);
        assert_eq!(w.dir.drop_tree(&w.pool, X, 0)?, Dropped::Marked);
        w.walk_out(|_| Ok(()))?;
        Ok(())
    };
    run().unwrap();
}

/// The mark changes one directory page once, and a second or a late DropTree
/// changes nothing and raises nothing (§6.8 step 1; §10.5 "Drops": "a
/// `dropping` or absent entry was marked before").
#[test]
fn a_drop_again_changes_nothing() {
    let run = || -> Res {
        let w = World::new(200, 2, 4, &even(&mut 1, 2, 3)?)?;
        let before = w.exact()?;
        assert_eq!(w.dir.drop_tree(&w.pool, X, 5)?, Dropped::Marked);
        let marked = w.exact()?;
        let mut want = before;
        if let Some(x) = want.trees.get_mut(&X) {
            x.state = DROPPING;
        }
        assert_eq!(marked, want);
        lock(&w.log).clear();
        assert_eq!(w.dir.drop_tree(&w.pool, X, 90)?, Dropped::Dropping);
        assert_eq!(w.dir.drop_tree(&w.pool, 77, 90)?, Dropped::Absent);
        let mutates = |e: &TreeEvent| matches!(e, TreeEvent::GateReleased { mutated: true });
        assert!(!lock(&w.log).iter().any(mutates));
        assert_eq!(w.exact()?, marked);
        assert_eq!(w.pool.gate_exclusive()?.gc_w()?, 5);
        // The id is not free for a new tree either.
        let again = w.dir.create_tree(&w.pool, X, TreeKind::Relation)?;
        assert_eq!(again, Created::Exists);
        // What the pages say, an open finds.
        let opened = Directory::open(&w.pool, w.dir.root(), &mut || Ok(()))?;
        let name = opened.tree(X)?.and_then(|t| t.name());
        assert_eq!(name.map(|n| n.state), Some(TreeState::Dropping));
        Ok(())
    };
    run().unwrap();
}

/// I-GCW (§10.5 "Drops"): after the mark alone, before any step of the walk,
/// `gc_w_used` is the op's `w` or more, and never less than it was. S3 gives the
/// `w`.
#[test]
fn t_drop_restart_floor() {
    let run = || -> Res {
        let w = World::new(200, 2, 4, &even(&mut 1, 2, 3)?)?;
        let floor = || -> Res<u64> { w.pool.gate_exclusive()?.gc_w() };
        let was = floor()?;
        assert_eq!(w.dir.drop_tree(&w.pool, X, was + 40)?, Dropped::Marked);
        assert_eq!(floor()?, was + 40);
        assert_eq!(w.dir.drop_tree(&w.pool, Y, was + 7)?, Dropped::Marked);
        assert_eq!(floor()?, was + 40);
        Ok(())
    };
    run().unwrap();
}

/// §6.8 "One walk per tree": no walk of a tree that is `live` or absent, one of
/// a `dropping` one, and another only once the first has gone, wherever it was.
#[test]
fn one_walk_per_tree() {
    let run = || -> Res {
        let w = World::new(200, 2, 4, &even(&mut 1, 2, 4)?)?;
        assert!(w.dir.walk(X)?.is_none());
        assert!(w.dir.walk(77)?.is_none());
        w.dir.drop_tree(&w.pool, X, 0)?;
        w.dir.drop_tree(&w.pool, Y, 0)?;
        let mut walk = w.walk(X)?;
        assert_eq!(walk.id(), X);
        assert!(w.dir.walk(X)?.is_none());
        assert_eq!(walk.step(&w.pool)?, Walked::Step);
        assert_eq!(w.dir.drop_tree(&w.pool, X, 0)?, Dropped::Dropping);
        assert!(w.dir.walk(X)?.is_none());
        drop(w.walk(Y)?);
        drop(walk);
        let mut walk = w.walk(X)?;
        while walk.step(&w.pool)? != Walked::Done {}
        // The end stays the end, and the claim goes with the entry.
        assert_eq!(walk.step(&w.pool)?, Walked::Done);
        drop(walk);
        assert!(w.dir.walk(X)?.is_none());
        exact(&w.pool, &w.dir)?;
        Ok(())
    };
    run().unwrap();
}

/// Every page clean, those the pool can hold in their frames, and no MapLeaf in
/// any: what an unlink and the last step pin first.
fn no_maps(pool: &StdPool) -> Res {
    evict_everything(pool)?;
    let next = pool.lpid_stats()?.next_lpid;
    for x in (1..next).filter(|x| !pool.lpid_is_free(*x).unwrap_or(true)) {
        drop(pin(pool, PageKey::Lpid(x), &Hold::nothing())?);
    }
    for i in 0..=next / FANOUT {
        if let Some(f) = pool.frame_of(PageKey::MapLeaf(i))? {
            drop(pool.evict_frame(f, &Hold::nothing())?);
        }
    }
    Ok(())
}

/// The pins one thread holds, by page, and what it did wrong with them.
#[derive(Default)]
struct Pins {
    now: HashMap<PageKey, usize>,
    /// The most pages and the most MapLeafs at once, a page pinned twice twice.
    pages: usize,
    maps: usize,
    /// The page a restart pins, until the retry has its latch: its pin stays
    /// (§5.4's path term).
    cold: Option<PageKey>,
    /// The page a restart is about to pin: its load latches it too.
    wanted: Option<PageKey>,
    /// The leaf whose chain is being freed (§6.7 "Freeing").
    leaf: Option<u64>,
    chains: usize,
    wrong: Vec<String>,
}

impl Pins {
    fn count(&self, maps: bool) -> usize {
        let of = |k: &&PageKey| matches!(k, PageKey::MapLeaf(_)) == maps;
        self.now.keys().filter(of).map(|k| self.now[k]).sum()
    }

    fn pool(&mut self, point: HookPoint, key: PageKey) {
        match point {
            HookPoint::Pinned => *self.now.entry(key).or_default() += 1,
            HookPoint::Unpinned => {
                if let Some(n) = self.now.get_mut(&key) {
                    *n -= 1;
                    if *n == 0 {
                        self.now.remove(&key);
                    }
                }
                if self.cold == Some(key) && !self.now.contains_key(&key) {
                    self.wrong
                        .push(format!("{key:?} let go before its retry came"));
                }
            }
            HookPoint::LatchGranted if self.cold == Some(key) => self.cold = None,
            _ => {}
        }
        self.pages = self.pages.max(self.count(false));
        self.maps = self.maps.max(self.count(true));
        // The load of a chain page pins the MapLeaf that the free holds once more.
        let maps = self.now.keys().filter(|k| matches!(k, PageKey::MapLeaf(_)));
        if self.leaf.is_some() && (self.count(false) > 2 || maps.count() > 1) {
            self.wrong
                .push(format!("a chain's free holds {:?}", self.now));
        }
    }

    fn event(&mut self, e: &TreeEvent) {
        match e {
            TreeEvent::Restart {
                cause: RestartCause::ColdPage(key),
                ..
            } => self.wanted = Some(*key),
            TreeEvent::RestartPinned if self.wanted.is_some() => {
                self.cold = self.wanted.take();
            }
            TreeEvent::LeafOnly { leaf } => {
                self.leaf = Some(*leaf);
                if self.now != HashMap::from([(PageKey::Lpid(*leaf), 1)]) {
                    self.wrong
                        .push(format!("beside leaf {leaf}: {:?}", self.now));
                }
            }
            TreeEvent::ChainFreed { .. } => {
                self.leaf = None;
                self.chains += 1;
            }
            _ => {}
        }
    }
}

/// Watch the pins of `pool` from here on; the tree's events are the caller's to
/// give.
fn watch(pool: &StdPool) -> Arc<Mutex<Pins>> {
    let pins = Arc::new(Mutex::new(Pins::default()));
    let seen = Arc::clone(&pins);
    pool.set_probe(Arc::new(move |point, key, _| lock(&seen).pool(point, key)));
    pins
}

/// Trees dropped under a directory of two levels, one from each leaf in turn
/// (card A-7b-C-F1): the mark and the last step change the leaf that holds the
/// entry, and no other page of the directory, and none of it is freed; the page a
/// cold last step waited for keeps its pin through the retry's descent of the
/// directory. With everything in frames, and at the least pool with nothing.
#[test]
fn a_drop_under_a_tall_directory() {
    const TREES: u64 = 260;
    let run = |cold: bool| -> Res {
        let frames = if cold { f_min(1, 3) } else { 900 };
        let w = World::new(frames, 1, 3, &even(&mut 1, 2, 2)?)?;
        for id in 100..100 + TREES {
            let root = make(&w.pool, &w.dir, id)?;
            if id % 7 == 0 {
                plant(&w.pool, root, &even(&mut 1, 2, 2)?)?;
            }
        }
        let own = |all: &Whole| -> Pages {
            let theirs: Pages = all.trees.values().flat_map(|t| t.pages.clone()).collect();
            all.pages.difference(&theirs).copied().collect()
        };
        let mut want = w.exact()?;
        let pages = own(&want);
        assert!(pages.len() >= 3, "a directory of {} pages", pages.len());
        let pins = watch(&w.pool);
        let held = Arc::clone(&pins);
        let (pool, mut retry) = (Arc::clone(&w.pool), false);
        *lock(&w.act) = Some(Box::new(move |e| {
            lock(&held).event(e);
            match e {
                // Each operation begins with nothing in a frame, the last step
                // too, which follows another in the same call.
                TreeEvent::GateAcquired if cold && !retry => {
                    evict_everything(&pool).unwrap();
                }
                TreeEvent::Restart { .. } => retry = true,
                TreeEvent::GateReleased { .. } => retry = false,
                _ => {}
            }
        }));
        for id in (0..20).map(|i| 100 + (i * 77) % TREES) {
            assert_eq!(w.dir.drop_tree(&w.pool, id, 0)?, Dropped::Marked);
            if let Some(x) = want.trees.get_mut(&id) {
                x.state = DROPPING;
            }
            assert_eq!(w.exact()?, want);
            let mut walk = w.walk(id)?;
            while w.step(&mut walk)?.0 != Walked::Done {}
            drop(walk);
            if let Some(x) = want.trees.remove(&id) {
                want.pages.retain(|p| !x.pages.contains(p));
            }
            assert_eq!(w.exact()?, want);
        }
        assert_eq!(own(&want), pages);
        let pins = lock(&pins);
        assert_eq!((&pins.now, &pins.wrong), (&HashMap::new(), &Vec::new()));
        Ok(())
    };
    run(false).unwrap();
    run(true).unwrap();
}

/// The step before the last and the last each meet every page they need out of
/// its frame, and every MapLeaf: they restart before they change anything
/// (§5.6, §6.8 step 3), at the least pool one thread may have, with no more pins
/// than §5.4 counts for it: `H + 2` pages and `H + 2` MapLeafs. A chain goes under
/// its leaf's latch alone, one page and one MapLeaf at a time, however long it is.
#[test]
fn a_cold_walk_restarts_before_it_changes() {
    let run = |shape: &Shape, h: u32, maps: bool, long: &[(u64, usize)]| -> Res {
        let mut w = World::new(f_min(1, h), 1, h, shape)?;
        for (u, len) in long {
            lengthen(&w.pool, w.root(X)?, &[*u], *len)?;
        }
        assert_eq!(w.pool.height_bound(), h);
        let chill = move |w: &World| {
            if maps {
                no_maps(&w.pool)
            } else {
                evict_everything(&w.pool)
            }
        };
        chill(&w)?;
        w.dir.drop_tree(&w.pool, X, 0)?;
        let pins = watch(&w.pool);
        evict_everything(&w.pool)?;
        let restarts = Arc::new(Mutex::new(0));
        let (count, held) = (Arc::clone(&restarts), Arc::clone(&pins));
        *lock(&w.act) = Some(Box::new(move |e| {
            *lock(&count) += u32::from(matches!(e, TreeEvent::Restart { .. }));
            lock(&held).event(e);
        }));
        w.walk_out(|w| chill(w))?;
        *lock(&w.act) = None;
        assert!(*lock(&restarts) > 0);
        let limit = h as usize + 2;
        let pins = lock(&pins);
        assert_eq!((&pins.now, &pins.wrong), (&HashMap::new(), &Vec::new()));
        println!("pages {}, MapLeafs {} of {limit}", pins.pages, pins.maps);
        assert!(pins.pages <= limit && pins.maps <= limit);
        assert_eq!(pins.chains, long.len());
        Ok(())
    };
    let n = &mut 1;
    let shapes = [
        (thin(3, leaf(n, 2).unwrap()), 4),
        (even(n, 4, 2).unwrap(), 4),
        (leaf(n, 2).unwrap(), 3),
    ];
    for (shape, h) in &shapes {
        for maps in [false, true] {
            run(shape, *h, maps, &[]).unwrap();
        }
    }
    // More pages than the pool has frames, over many MapLeafs.
    let long = 4056 * (f_min(1, 4) as usize + 9);
    let n = &mut 1;
    let shapes = [
        (thin(3, leaf(n, 2).unwrap()), 4, [(1, 9000), (2, long)]),
        (even(n, 3, 2).unwrap(), 4, [(4, long), (9, 4057)]),
        (leaf(n, 2).unwrap(), 3, [(11, 4056 * 3), (12, long)]),
    ];
    for (shape, h, long) in &shapes {
        for maps in [false, true] {
            run(shape, *h, maps, long).unwrap();
        }
    }
}

/// I-LPID-EXACT of every image (§6.8, §14 step 6): a flip between any two
/// steps, with a step beside step 2's two halves, gives an image that leads to
/// exactly the pages it maps, X `dropping` with what was left at the flip, or
/// neither X's entry nor a page of it. A walk begun from it goes on: that is
/// `drop_crash.rs`'s.
#[test]
fn t_drop_images() {
    let run = |shape: &Shape, evict: bool, long: bool| -> Res {
        let mut w = World::new(300, 2, 5, shape)?;
        if long {
            w.lengthen_x()?;
        }
        s1_flip(&w.pool)?;
        w.pool.step2_data()?;
        w.pool.step2_map()?;
        w.pool.step2_free()?;
        assert_eq!(w.dir.drop_tree(&w.pool, X, 0)?, Dropped::Marked);
        let mut states = BTreeSet::new();
        for _ in 0..80 {
            if evict {
                evict_everything(&w.pool)?;
            }
            let want = w.exact()?;
            let step = |w: &mut World| -> Res {
                {
                    let walk = w.dir.walk(X)?;
                    if let Some(mut walk) = walk {
                        let _more = w.step(&mut walk)?;
                    }
                }
                w.grow_y(2)
            };
            s1_flip(&w.pool)?;
            step(&mut w)?;
            w.pool.step2_data()?;
            step(&mut w)?;
            let at = w.pool.step2_map()?;
            let pages = s2_tree_pages(&w.file, at, &geometry(FANOUT)?).map_err(|e| invalid(&e))?;
            let got = whole(w.dir.root(), |x| match pages.get(&x) {
                Some(bytes) => Ok(bytes.clone()),
                None => Err(invalid(&format!("the image does not map {x}"))),
            })?;
            assert_eq!(got, want);
            assert_eq!(got.pages, pages.keys().copied().collect::<Pages>());
            states.insert(got.trees.get(&X).map(|x| x.pages.len()));
            w.pool.step2_free()?;
            let mut old = Vec::new();
            for s in 0..w.pool.slot_stats()?.slot_count {
                if w.pool.image_slot(s)? == Some(ImageSlot::Superseded) {
                    old.push(s);
                }
            }
            s3_release(&w.pool, &old)?;
            w.exact()?;
            if !got.trees.contains_key(&X) {
                assert!(states.len() > 1, "{states:?}");
                return Ok(());
            }
        }
        Err(invalid("the walk does not end"))
    };
    for (name, shape) in shapes().unwrap() {
        for evict in [false, true] {
            for long in [false, true] {
                run(&shape, evict, long).unwrap_or_else(|e| panic!("{name}, {evict} {long}: {e}"));
            }
        }
    }
}

/// Case B of `t_root_name_reuse` (§6.8 "Root names"): in the last step, once it
/// has let the root's latch go and before it ends, a split of Y takes the
/// root's LPID. A thread that accepts a `dropping` tree, as §15's stand-in does,
/// then finds no entry to name it by.
#[test]
fn t_root_name_reuse() {
    let run = || -> Res {
        let w = World::new(200, 3, 4, &leaf(&mut 1, 3)?)?;
        let r = w.root(X)?;
        w.dir.drop_tree(&w.pool, X, 0)?;
        let tree = w.dir.tree(X)?.ok_or_else(|| invalid("no X"))?;
        let y = w.root(Y)?;
        let mut walk = w.walk(X)?;
        let ran = Arc::new(Mutex::new(false));
        thread::scope(|s| -> Res {
            let (tx, rx) = std::sync::mpsc::channel::<()>();
            let (back, done) = std::sync::mpsc::channel::<()>();
            let ran = Arc::clone(&ran);
            let (pool, first) = (&w.pool, w.y + 1);
            let beside = s.spawn(move || -> Res {
                let _woken = rx.recv();
                // The split, in its own gated operation.
                let t = BTree::at(pool, y);
                for u in first..first + 9 {
                    t.insert(&ek(u, 6), &live(&[3; 480])?, 0)?;
                }
                assert!(t.pages()?.contains(&r), "Y did not take {r}");
                // The name, as "Root names" (1) to (3) say, `dropping` accepted.
                if let Some(name) = tree.name() {
                    let p = pin(pool, PageKey::Lpid(name.root), &Hold::nothing())?;
                    let _g = p.latch_shared()?;
                    assert_ne!(tree.name(), Some(name), "{r} is named, and is Y's");
                }
                *lock(&ran) = true;
                let _gone = back.send(());
                Ok(())
            });
            *lock(&w.act) = Some(Box::new(move |e| {
                if matches!(e, TreeEvent::GateReleased { mutated: true }) {
                    let _woken = tx.send(());
                    let _ended = done.recv();
                }
            }));
            let got = walk.step(&w.pool);
            *lock(&w.act) = None;
            assert_eq!(got?, Walked::Done);
            let ended = beside.join();
            ended.unwrap_or_else(|_| Err(invalid("the thread beside panicked")))
        })?;
        assert!(*lock(&ran), "nothing ran beside the last step");
        exact(&w.pool, &w.dir)?;
        Ok(())
    };
    run().unwrap();
}

/// A sweep's rule that removes nothing.
struct Keep;

impl GcStep for Keep {
    fn marks(&mut self, _: &[(&[u8], &[u8])], _: &[(&[u8], &[u8])]) -> Res<Marks> {
        let (l, r) = (Vec::new(), Vec::new());
        Ok(Marks { l, r })
    }
}

/// (c) of `t_height_bound` (§5.4, §9.2 "A tree too tall for a background
/// step"): with the bound below two trees' height (S3), a sweep step over each
/// and the drop's walk of one skip and say so, and the store serves; with the
/// bound raised the walk frees the tree and the sweep goes on from its token. An
/// insert past the bound still stops the store.
#[test]
fn t_height_bound_background() {
    const V: u64 = 9;
    let run = || -> Res {
        let n = &mut 1;
        let w = World::new(300, 1, 5, &even(n, 5, 2)?)?;
        let own = w.pool.height_bound();
        let v = make(&w.pool, &w.dir, V)?;
        let first = *n;
        plant(&w.pool, v, &even(n, 5, 2)?)?;
        let before = w.exact()?;
        w.pool.lower_height_bound_for_tests(4)?;

        let trees = [X, V].map(|id| w.dir.tree(id));
        let [Some(u), Some(v)] = [&trees[0], &trees[1]].map(|t| t.as_ref().ok().cloned().flatten())
        else {
            return Err(invalid("a tree is missing"));
        };
        let y = w.root(Y)?;
        let serves = || BTree::at(&w.pool, y).get(&ek(1, 6)).map(|v| v.is_some());
        let mut token = SweepPos::start();
        let mut none = Keep;
        for tree in [&u, &v] {
            let mut pos = token.clone();
            let got = LiveTree::new(&w.pool, tree).sweep_step(&mut pos, &mut none);
            assert!(
                matches!(got, Err(StoreError::HeightBound { depth: 5, bound: 4 })),
                "{got:?}"
            );
            assert_eq!(pos, token);
            assert!(serves()?);
        }
        assert_eq!(w.dir.drop_tree(&w.pool, X, 0)?, Dropped::Marked);
        let (got, freed) = w.step(&mut w.walk(X)?)?;
        let skip = Walked::Skipped {
            tree: X,
            depth: 5,
            bound: 4,
        };
        assert_eq!((got, freed.len()), (skip, 0));
        assert!(serves()?);
        w.pool.lower_height_bound_for_tests(own)?;
        let mut want = before;
        if let Some(x) = want.trees.get_mut(&X) {
            x.state = DROPPING;
        }
        assert_eq!(w.exact()?, want);

        // A second DropTree walks it now.
        w.pool.lower_height_bound_for_tests(5)?;
        assert_eq!(w.dir.drop_tree(&w.pool, X, 0)?, Dropped::Dropping);
        let mut walk = w.walk(X)?;
        let mut all = Pages::new();
        loop {
            let (got, freed) = w.step(&mut walk)?;
            all.extend(freed);
            match got {
                Walked::Step => {}
                Walked::Done => break,
                other => return Err(invalid(&format!("{other:?}"))),
            }
        }
        assert_eq!(Some(&all), want.trees.get(&X).map(|x| &x.pages));
        let was = token.clone();
        let got = LiveTree::new(&w.pool, &v).sweep_step(&mut token, &mut none)?;
        assert_eq!(got, Rooted::Live(Swept::Step));
        assert_ne!(token, was);
        w.exact()?;

        w.pool.lower_height_bound_for_tests(4)?;
        let got = LiveTree::new(&w.pool, &v).insert(&ek(first, 9), &live(&[1])?, 0);
        assert!(
            matches!(got, Err(StoreError::HeightBound { .. })),
            "{got:?}"
        );
        assert_eq!(w.pool.poison().class(), Some(Sqlstate::OutOfMemory));
        assert!(serves().is_err());
        Ok(())
    };
    run().unwrap();
}

/// Damage under a `dropping` entry that stays (§6.8 "Root names", §9.2): a root
/// that no frame holds and the map does not name, and a child likewise. XX001,
/// and the store is marked.
#[test]
fn a_walk_that_meets_damage_marks() {
    let run = |shape: &Shape, below: bool| -> Res {
        let w = World::new(200, 2, 4, shape)?;
        let x = w.exact()?.trees.remove(&X).ok_or_else(|| invalid("no X"))?;
        let at = if below {
            x.pages.iter().find(|p| **p != x.root)
        } else {
            Some(&x.root)
        };
        let at = *at.ok_or_else(|| invalid("no page"))?;
        w.dir.drop_tree(&w.pool, X, 0)?;
        evict_out(&w.pool, PageKey::Lpid(at))?;
        {
            let gate = w.pool.gate_shared()?;
            let _leaf = pin(&w.pool, PageKey::MapLeaf(at / FANOUT), &Hold::gated(&gate))?;
            w.pool.set_entry(at, Ref::NULL, &gate)?;
        }
        let mut walk = w.walk(X)?;
        let got = (0..20).find_map(|_| walk.step(&w.pool).err());
        assert!(matches!(got, Some(StoreError::Corrupt(_))), "{got:?}");
        assert_eq!(w.pool.poison().class(), Some(Sqlstate::DataCorrupted));
        let got = walk.step(&w.pool);
        assert!(matches!(got, Err(StoreError::Stopped(_))), "{got:?}");
        Ok(())
    };
    let n = &mut 1;
    run(&leaf(n, 2).unwrap(), false).unwrap();
    run(&even(n, 2, 3).unwrap(), false).unwrap();
    run(&even(n, 2, 3).unwrap(), true).unwrap();
    run(&thin(2, leaf(n, 2).unwrap()), true).unwrap();
}

/// The bytes of page `x` changed past every check.
fn poke(pool: &StdPool, x: u64, at: usize, with: &[u8]) -> Res {
    rewrite(pool, x, |page| {
        let to = page.get_mut(at..at + with.len());
        to.ok_or_else(|| invalid("a poke past the page"))?
            .copy_from_slice(with);
        Ok(())
    })
}

/// A damaged chain (§6.7 "Format"): a page that names another kind of page, its
/// own leaf, a page before it, itself, one this free has freed already, one of
/// another chain at another place, a free one or none. The step ends in XX001 and
/// the mark; it has freed no page but the chain's own before the damage; the image
/// from before is whole. A page of another chain at the same place is not told
/// from its own (S-STORE §5.3 "One case is left open"): the other chain's own free
/// then finds it gone.
#[test]
fn a_damaged_chain_marks() {
    const Z: u64 = 9;
    const NEXT: usize = 24;
    let run = |what: &str| -> Res {
        let w = World::new(200, 2, 4, &even(&mut 1, 2, 2)?)?;
        let z = make(&w.pool, &w.dir, Z)?;
        for root in [w.root(X)?, z] {
            lengthen(&w.pool, root, &[1], 4056 * 4)?;
        }
        let was = w.exact()?;
        let chain = |id: u64| -> Res<Vec<u64>> {
            let chains = was.trees.get(&id).map(|t| &t.chains);
            let first = chains.and_then(|c| c.first());
            Ok(first.ok_or_else(|| invalid("no chain"))?.1.clone())
        };
        let (own, other) = (chain(X)?, chain(Z)?);
        s1_flip(&w.pool)?;
        w.pool.step2_data()?;
        let at = w.pool.step2_map()?;
        w.pool.step2_free()?;

        let x = was.trees.get(&X).ok_or_else(|| invalid("no X"))?;
        let leaf = BTree::at(&w.pool, x.root).pages()?;
        let leaf = leaf.iter().find(|p| **p != x.root && !own.contains(p));
        // Page `at` of the chain names `to`; the pages before `freed` go first.
        let (at_page, to, freed) = match what {
            "another kind" => (1, w.root(Y)?, 2),
            "its leaf" => (1, *leaf.ok_or_else(|| invalid("no leaf"))?, 2),
            "the page before" => (2, own[1], 3),
            "itself" => (1, own[1], 2),
            "its first" => (2, own[0], 3),
            "another's, elsewhere" => (1, other[1], 2),
            "a free page" => (1, w.pool.lpid_stats()?.next_lpid, 2),
            "none" => (1, 0, 2),
            "another's, the same place" => (1, other[2], 2),
            _ => return Err(invalid(what)),
        };
        poke(&w.pool, own[at_page], NEXT, &to.to_le_bytes())?;
        assert_eq!(w.dir.drop_tree(&w.pool, X, 0)?, Dropped::Marked);
        let before = used(&w.pool)?;
        let mut walk = w.walk(X)?;
        let got = walk.step(&w.pool);
        let after = used(&w.pool)?;
        let gone: Pages = before.difference(&after).copied().collect();
        let mut proved: Pages = own[..freed].iter().copied().collect();
        if what == "another's, the same place" {
            assert_eq!(got?, Walked::Step);
            proved.extend(&other[2..]);
            assert_eq!(gone, proved);
            drop(walk);
            w.dir.drop_tree(&w.pool, Z, 0)?;
            let got = w.walk(Z)?.step(&w.pool);
            assert!(matches!(got, Err(StoreError::Corrupt(_))), "{got:?}");
        } else {
            assert!(matches!(got, Err(StoreError::Corrupt(_))), "{got:?}");
            // The page that names the wrong one may be refused by its own fields.
            assert!(gone.is_subset(&proved), "{gone:?}, not {proved:?}");
            assert!(matches!(walk.step(&w.pool), Err(StoreError::Stopped(_))));
        }
        assert_eq!(w.pool.poison().class(), Some(Sqlstate::DataCorrupted));
        let pages = s2_tree_pages(&w.file, at, &geometry(FANOUT)?).map_err(|e| invalid(&e))?;
        let image = whole(w.dir.root(), |x| match pages.get(&x) {
            Some(bytes) => Ok(bytes.clone()),
            None => Err(invalid(&format!("the image does not map {x}"))),
        })?;
        assert_eq!(image, was);
        Ok(())
    };
    for what in [
        "another kind",
        "its leaf",
        "the page before",
        "itself",
        "its first",
        "another's, elsewhere",
        "a free page",
        "none",
        "another's, the same place",
    ] {
        run(what).unwrap_or_else(|e| panic!("{what}: {e}"));
    }
}

/// Long values among short ones, of one page and of many, in a tree that inserts
/// made, and one of the longest a leaf's worth of them; what the walk leaves is
/// read back whole at each step.
#[test]
fn a_drop_of_long_values() {
    let run = || -> Res {
        let mut w = World::new(300, 2, 4, &leaf(&mut 1, 0)?)?;
        let x = w.root(X)?;
        for u in 1..=60 {
            let len = [40, 4056, 4057, 30_000][u as usize % 4];
            BTree::at(&w.pool, x).insert(&ek(u, 5), &live(&long(u, len))?, 0)?;
        }
        let all = w.exact()?.trees.remove(&X).ok_or_else(|| invalid("no X"))?;
        assert_eq!(all.chains.len(), 45);
        assert_eq!(w.dir.drop_tree(&w.pool, X, 0)?, Dropped::Marked);
        let steps = w.walk_out(|w| w.grow_y(1))?;
        // One for each chain, and one or more for the leaves.
        assert!(steps > 45, "{steps}");
        Ok(())
    };
    run().unwrap();
}
