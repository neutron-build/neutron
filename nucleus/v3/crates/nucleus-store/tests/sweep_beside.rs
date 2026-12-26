//! A sweep beside other operations on its tree (S-STORE §10.4; I-GC-COMPLETE,
//! §10.2; card A-4b-SWEEP). Between two steps a merge may move entries that the
//! sweep has not seen below a page it has done, and a split may move some that
//! it has. After a full pass no entry at or below the sweep's watermark is
//! left, and every other entry is as the other operations left it.
//!
//! No insert writes at or below the watermark (§10.1), so whatever is left there
//! was passed over. The first two tests place each case at every step of a sweep;
//! the third runs several sweeps, inserts and deletes in 400 random orders, one
//! operation at a time, from a stated seed. The races are `sweep_race.rs`'s.
//!
//! Mutants FENCE-REREAD, FENCE-REREAD-JUNCTION, FENCE-DONE-BY-PATH.

mod btree_support;
mod btree_wb_support;
mod merge_support;
mod root_support;
mod wb_support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use btree_support::{Cell, Shape, live};
use btree_wb_support::{Cells, build, cells_of, invalid, pages_of, store_at_floor};
use merge_support::{chill, merge_away, way};
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Directory, GcStep, Marks, Position, SweepPos, Swept, TreeEvent, TreeHook,
};
use nucleus_store::buf::Pool;
use nucleus_store::entry;
use nucleus_store::sync::StdPrimitives;
use root_support::{FANOUT, make, take_down};
use wb_support::WbFile;

type Res<T = ()> = Result<T, StoreError>;
type Keys = BTreeSet<Vec<u8>>;

/// The watermark, and the ts of what it leaves.
const W: u64 = 10;
const NEW: u64 = 20;

/// User keys are the even numbers up to twice this.
const N: u64 = 160;

struct World {
    pool: Pool<WbFile, StdPrimitives>,
    dir: Directory,
    root: u64,
    /// The entries above the watermark, as the operations beside the sweep
    /// leave them.
    kept: Mutex<Keys>,
    /// The root of the tree made since, if one was.
    other: AtomicU64,
}

/// The entry key of `u` at `ts`: long, so that three levels take few pages.
fn key(u: u64, ts: u64) -> Vec<u8> {
    entry::entry_key(&[&[7u8; 290][..], &u.to_be_bytes()].concat(), ts)
}

/// A tree of three levels: an entry below the watermark for each user key, at 4
/// or at 8 in turn, and one above it for the lower ones and every fourth, so
/// that the sweep leaves an inner page which does not take the next.
fn world() -> Res<World> {
    let (_file, pool) = store_at_floor(300, FANOUT, 3, 4)?;
    let dir = Directory::create(&pool)?;
    let root = make(&pool, &dir, 7)?;
    let tree = BTree::at(&pool, root);
    let mut kept = Keys::new();
    for u in 1..=N {
        tree.insert(&key(2 * u, 4 + 4 * (u % 2)), &live(&[1; 9])?, 0)?;
        if u % 4 == 0 || u <= 60 {
            tree.insert(&key(2 * u, NEW), &live(&[1; 9])?, 0)?;
            kept.insert(key(2 * u, NEW));
        }
    }
    if way(&pool, root, &key(N, W))?.len() != 3 {
        return Err(invalid("the tree does not have three levels"));
    }
    Ok(World {
        pool,
        dir,
        root,
        kept: Mutex::new(kept),
        other: AtomicU64::new(0),
    })
}

/// A tree of four levels in which a junction walk ends at an inner page (S-STORE
/// §10.4): the root over two pages, the left one over a page of ten leaves and
/// one of two, the right one over one of two. The sweep merges the two pages, and
/// the walk is due. The page of ten is too full to take the next one whole, so
/// the tree keeps three levels when the merges beside the sweep are done.
fn tall() -> Res<World> {
    let (_file, pool) = store_at_floor(300, FANOUT, 3, 4)?;
    let dir = Directory::create(&pool)?;
    let mut kept = Keys::new();
    let mut leaf = |from: u64, news: u64, olds: u64| -> Res<Shape> {
        let mut cells = Vec::new();
        for i in 0..news + olds {
            let ts = if i < news { NEW } else { 4 + 4 * (i % 2) };
            let key = key(2 * (from + i), ts);
            if ts > W {
                kept.insert(key.clone());
            }
            let value = live(&[1; 9])?;
            cells.push(Cell { key, value });
        }
        Ok(Shape::leaf(cells))
    };
    let before = |u: u64| key(2 * u, u64::MAX);
    let mut many = Vec::new();
    for u in (1..109).step_by(12) {
        many.push((leaf(u, 10, 2)?, before(u + 12)));
    }
    let first = Shape::inner(many, leaf(109, 10, 2)?);
    let (a, b) = (leaf(121, 8, 2)?, leaf(133, 8, 2)?);
    let second = Shape::inner(vec![(a, before(133))], b);
    let (c, d) = (leaf(145, 2, 3)?, leaf(157, 2, 3)?);
    let third = Shape::inner(vec![(c, before(157))], d);
    let left = Shape::inner(vec![(first, before(121))], second);
    let right = Shape::inner(vec![], third);
    let root = build(&pool, &Shape::inner(vec![(left, before(145))], right))?;
    Ok(World {
        pool,
        dir,
        root,
        kept: Mutex::new(kept),
        other: AtomicU64::new(0),
    })
}

/// The rule of a sweep at this watermark: nothing at or below it stays.
struct Below(u64);

impl GcStep for Below {
    fn marks(&mut self, l: &[(&[u8], &[u8])], r: &[(&[u8], &[u8])]) -> Result<Marks, StoreError> {
        let of = |leaf: &[(&[u8], &[u8])]| -> Result<Vec<usize>, StoreError> {
            let mut marks = Vec::new();
            for (i, (k, _)) in leaf.iter().enumerate() {
                if entry::decode_key(k)?.1 <= self.0 {
                    marks.push(i);
                }
            }
            Ok(marks)
        };
        Ok(Marks {
            l: of(l)?,
            r: of(r)?,
        })
    }
}

impl World {
    fn tree(&self) -> BTree<'_, WbFile, StdPrimitives> {
        BTree::at(&self.pool, self.root)
    }

    fn insert(&self, u: u64) -> Res {
        let k = key(u, NEW);
        self.tree().insert(&k, &live(&[1; 9])?, 0)?;
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.insert(k);
        Ok(())
    }

    /// The deletes of the entries `gone` are made.
    fn deleted(&self, gone: &[Vec<u8>]) {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.retain(|k| !gone.contains(k));
    }

    /// How many entries at or below `w` there are. The tree must be sound, and
    /// the entries above the watermark must be those that the others left.
    fn left(&self, w: u64) -> Res<usize> {
        let tree = self.tree();
        tree.check().map_err(StoreError::Corrupt)?;
        let (mut above, mut left, mut from) = (Keys::new(), 0, Vec::new());
        while let Some((k, _)) = tree.seek_ge(&from)? {
            from = [&k[..], &[0]].concat();
            let ts = entry::decode_key(&k)?.1;
            left += usize::from(ts <= w);
            if ts > W {
                above.insert(k);
            }
        }
        if above != *self.kept.lock().unwrap_or_else(PoisonError::into_inner) {
            return Err(invalid("an entry above the watermark went or came"));
        }
        Ok(left)
    }

    /// No page leaked, and the store is not marked.
    fn sound(&self) -> Res {
        // The directory is one page, and so is the tree made since.
        let mut named: BTreeSet<u64> = pages_of(&self.pool, self.root)?.into_iter().collect();
        named.insert(self.dir.root());
        named.extend(Some(self.other.load(Ordering::SeqCst)).filter(|x| *x > 0));
        for x in 1..self.pool.lpid_stats()?.next_lpid {
            if self.pool.lpid_is_free(x)? == named.contains(&x) {
                return Err(invalid(&format!("page {x} leaked, or is named and free")));
            }
        }
        match self.pool.poison().class() {
            None => Ok(()),
            Some(class) => Err(invalid(&format!("the store is marked {class:?}"))),
        }
    }

    /// The page after the one at `level` on the way to `at`, if its parent has
    /// one. A leaf is at level 1.
    fn after(&self, at: &[u8], level: usize) -> Res<Option<u64>> {
        let way = way(&self.pool, self.root, at)?;
        let Some(i) = way.len().checked_sub(level).filter(|i| *i > 0) else {
            return Ok(None);
        };
        let Cells::Inner(kids, right) = cells_of(&self.pool, way[i - 1])? else {
            return Err(invalid("a leaf over a page"));
        };
        let kids: Vec<u64> = kids.iter().map(|c| c.0).chain([right]).collect();
        let here = kids.iter().position(|x| *x == way[i]);
        Ok(here.and_then(|i| kids.get(i + 1).copied()))
    }

    /// The lowest separator to the right of the way to `at`.
    fn fence(&self, at: &[u8]) -> Res<Option<Vec<u8>>> {
        let mut fence = None;
        for x in way(&self.pool, self.root, at)? {
            if let Cells::Inner(kids, _) = cells_of(&self.pool, x)? {
                let next = kids.into_iter().find(|c| at < &c.1[..]);
                fence = next.map(|c| c.1).or(fence);
            }
        }
        Ok(fence)
    }

    /// Merge page `x` into the one before it. Whether it went.
    fn merge(&self, x: Option<u64>) -> Res<bool> {
        let Some(x) = x else {
            return Ok(false);
        };
        let (gone, went) = merge_away(&self.pool, self.root, x)?;
        self.deleted(&gone);
        Ok(went)
    }
}

/// What happens between two steps, at the key the sweep's next step goes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Beside {
    /// The page there takes the entries of the one after it.
    TakesRight,
    /// The page there goes into the one before it.
    GoesLeft,
    /// The page above the leaf takes the one after it, then the leaf the next.
    Twice,
    /// The page above the leaf splits.
    Splits,
    /// As `TakesRight`, and the LPID of the page that went is a new tree's root.
    Reused,
    /// As `TakesRight`, while the step restarts for a cold page.
    Restarted,
}

const ALL: [Beside; 6] = [
    Beside::TakesRight,
    Beside::GoesLeft,
    Beside::Twice,
    Beside::Splits,
    Beside::Reused,
    Beside::Restarted,
];

impl Beside {
    /// Do it on level `level`. Whether it could be done.
    fn run(self, w: &World, at: &[u8], level: usize) -> Res<bool> {
        match self {
            Beside::TakesRight | Beside::Restarted => w.merge(w.after(at, level)?),
            Beside::GoesLeft => {
                let way = way(&w.pool, w.root, at)?;
                let i = way.len().checked_sub(level).filter(|i| *i > 0);
                w.merge(i.map(|i| way[i]))
            }
            Beside::Twice => Ok(w.merge(w.after(at, 2)?)? && w.merge(w.after(at, 1)?)?),
            Beside::Splits => {
                let inner = |w: &World| -> Res<usize> {
                    let mut n = 0;
                    for x in pages_of(&w.pool, w.root)? {
                        n += usize::from(matches!(cells_of(&w.pool, x)?, Cells::Inner(..)));
                    }
                    Ok(n)
                };
                let (was, near) = (inner(w)?, near(at)?);
                // New user keys around the place, until an inner page came.
                for d in 0..N {
                    for u in [near.saturating_sub(2 * d + 1), near + 2 * d + 1] {
                        if u < 2 * N && w.tree().get(&key(u, NEW))?.is_none() {
                            w.insert(u)?;
                        }
                    }
                    if inner(w)? > was {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Beside::Reused => {
                let Some(x) = w.after(at, level)? else {
                    return Ok(false);
                };
                if !w.merge(Some(x))? {
                    return Ok(false);
                }
                for id in 100.. {
                    if make(&w.pool, &w.dir, id)? == x {
                        w.other.store(x, Ordering::SeqCst);
                        for id in 100..id {
                            take_down(&w.pool, &w.dir, id)?;
                        }
                        break;
                    }
                }
                Ok(true)
            }
        }
    }
}

/// The even user key next to the place `at`.
fn near(at: &[u8]) -> Res<u64> {
    for u in 0..=N {
        if &key(2 * u, W)[..] >= at {
            return Ok(2 * u);
        }
    }
    Ok(2 * N)
}

/// The key that the token's next step goes to; none at the tree's end.
fn place(pos: &SweepPos) -> Option<Vec<u8>> {
    match &pos.position {
        Position::After(x) => Some(x.clone()),
        Position::From(f) => f.clone(),
    }
}

/// What one sweep with `case` before its step `n` did.
#[derive(Default)]
struct Ran {
    /// The sweep had such a step.
    long: bool,
    /// The case was done there, and a cascade was under way.
    done: bool,
    cascade: bool,
    /// A junction walk was.
    junction: bool,
    /// The fence of the way to the step's key is another since.
    moved: bool,
    /// How many entries the pass left at or below the watermark.
    left: usize,
}

/// One full pass over the tree `of` with `case` on `level` before step `n`.
fn pass(of: fn() -> Res<World>, case: Beside, level: usize, n: usize) -> Res<Ran> {
    let w = Arc::new(of()?);
    let (mut pos, mut ran) = (SweepPos::start(), Ran::default());
    let mut step = 0;
    loop {
        let mut tree = w.tree();
        let done = Arc::new(AtomicBool::new(false));
        let at = (step == n).then(|| place(&pos)).flatten();
        let was = at.as_ref().map(|at| w.fence(at)).transpose()?;
        if let Some(at) = &at {
            (ran.long, ran.cascade) = (true, pos.cascade.is_some());
            ran.junction = pos.cascade.as_ref().is_some_and(|c| c.junction);
            if case == Beside::Restarted {
                chill(&w.pool)?;
                let (of, at, first) = (Arc::clone(&w), at.clone(), AtomicBool::new(true));
                let done = Arc::clone(&done);
                let hook: TreeHook = Arc::new(move |e: &TreeEvent| {
                    if matches!(e, TreeEvent::Restart { .. }) && first.swap(false, Ordering::SeqCst)
                    {
                        // On a thread of its own: this one is in an operation.
                        let run = || case.run(&of, &at, level);
                        let ran = thread::scope(|s| s.spawn(run).join());
                        assert!(matches!(ran, Ok(Ok(_))), "{ran:?}");
                        done.store(matches!(ran, Ok(Ok(true))), Ordering::SeqCst);
                    }
                });
                tree = tree.with_hook(hook);
            } else {
                done.store(case.run(&w, at, level)?, Ordering::SeqCst);
                ran.moved = Some(w.fence(at)?) != was;
            }
        }
        let answer = tree.sweep_step(&mut pos, &mut Below(W))?;
        drop(tree);
        ran.done |= done.load(Ordering::SeqCst);
        if answer != Swept::Step {
            break;
        }
        step += 1;
    }
    ran.left = w.left(W)?;
    w.sound()?;
    Ok(ran)
}

/// How often a case was done, how often in a cascade, and how often it moved the
/// fence there; then each step at which it made the pass leave entries, and how
/// many.
type Tally = ([usize; 3], Vec<(usize, usize)>);

/// Every case, on the leaf's level and the one above it, before every step of a
/// sweep: the pass leaves nothing at or below the watermark. On the code before
/// card A-4b-SWEEP `TakesRight`, `Twice`, `Reused` and `Restarted` leave some.
#[test]
fn a_pass_misses_no_entry_beside_a_merge_or_a_split() {
    let one = |case: Beside, level: usize| -> Res<Tally> {
        let ([mut done, mut cascades, mut moved], mut missed) = ([0; 3], Vec::new());
        for n in 0.. {
            let ran = pass(world, case, level, n)?;
            if !ran.long {
                break;
            }
            done += usize::from(ran.done);
            cascades += usize::from(ran.done && ran.cascade);
            moved += usize::from(ran.done && ran.cascade && ran.moved);
            if ran.left > 0 {
                missed.push((n, ran.left));
            }
        }
        Ok(([done, cascades, moved], missed))
    };
    thread::scope(|s| {
        let runs: Vec<_> = ALL
            .iter()
            .flat_map(|case| [(*case, 1), (*case, 2)])
            // `Twice` and `Splits` name their levels themselves.
            .filter(|(case, level)| *level == 2 || !matches!(case, Beside::Twice | Beside::Splits))
            .map(|(case, level)| (case, level, s.spawn(move || one(case, level))))
            .collect();
        let mut wrong = Vec::new();
        for (case, level, run) in runs {
            let ([done, cascades, moved], missed) = run.join().unwrap().unwrap();
            println!("{case:?} {level}: done {done}, in a cascade {cascades}, moved {moved}");
            // A leaf that ends its parent has no page after it.
            let in_cascade = level == 2 || case == Beside::GoesLeft;
            assert!(done > 0, "{case:?} {level}");
            assert!(cascades > 0 || !in_cascade, "{case:?} {level}");
            if case == Beside::Twice {
                assert!(moved > 0, "{case:?} {level}: the fence never moved");
            }
            if !missed.is_empty() {
                wrong.push((case, level, missed));
            }
        }
        assert!(wrong.is_empty(), "(step, entries left): {wrong:?}");
    });
}

/// The same in a junction walk: the page it goes to next takes the one after it,
/// and then the leaf the next leaf.
#[test]
fn a_pass_misses_no_entry_beside_a_junction_walk() {
    let mut walks = 0;
    for n in 0.. {
        let ran = pass(tall, Beside::Twice, 2, n).unwrap();
        if !ran.long {
            break;
        }
        walks += usize::from(ran.done && ran.junction && ran.moved);
        assert_eq!(ran.left, 0, "step {n}");
    }
    assert!(walks > 0, "no merge came in a junction walk");
}

/// Numbers from a seed (SplitMix64).
struct Numbers(u64);

impl Numbers {
    /// One below `n`.
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

/// One random order of three sweeps (two at the watermark and one at a lower
/// one, each with its own token; §10.4 allows one at a time and a pass must not
/// need that), inserts, runs of deletes and evictions, until every sweep has made
/// one full pass. How many entries at or below its watermark each pass left.
fn schedule(seed: u64) -> Res<[usize; 3]> {
    let w = world()?;
    let mut r = Numbers(seed);
    let mut sweeps = [(W, 0), (W, 1), (5, 2)].map(|(at, i)| (at, i, Some(SweepPos::start())));
    let mut left = [0; 3];
    while sweeps.iter().any(|s| s.2.is_some()) {
        match r.below(10) {
            0..=5 => {
                let (at, i, token) = &mut sweeps[usize::from(r.below(3) as u8)];
                if let Some(pos) = token
                    && w.tree().sweep_step(pos, &mut Below(*at))? != Swept::Step
                {
                    *token = None;
                    left[*i] = w.left(*at)?;
                }
            }
            6..=7 => {
                let from = r.below(2 * N);
                let mut gone = Vec::new();
                let mut k = key(from, u64::MAX);
                for _ in 0..=r.below(24) {
                    let Some((found, _)) = w.tree().seek_ge(&k)? else {
                        break;
                    };
                    w.tree().delete(&found)?;
                    k.clone_from(&found);
                    gone.push(found);
                }
                w.deleted(&gone);
            }
            8 => {
                let from = r.below(2 * N) | 1;
                for u in (from..from + 2 * r.below(12)).step_by(2) {
                    if w.tree().get(&key(u, NEW))?.is_none() {
                        w.insert(u)?;
                    }
                }
            }
            _ => chill(&w.pool)?,
        }
    }
    w.sound()?;
    Ok(left)
}

/// 400 random orders from one seed. No pass leaves an entry at or below its
/// watermark, and none takes one above it.
#[test]
fn no_pass_misses_an_entry_in_any_order() {
    let wrong: Vec<(u64, [usize; 3])> = thread::scope(|s| {
        let part = |at: u64| -> Res<Vec<(u64, [usize; 3])>> {
            let mut wrong = Vec::new();
            for seed in (at..400).step_by(4) {
                let left = schedule(0xA4B5_0000 + seed)?;
                if left != [0; 3] {
                    wrong.push((seed, left));
                }
            }
            Ok(wrong)
        };
        let parts = [0, 1, 2, 3].map(|at| s.spawn(move || part(at)));
        let ran = parts.map(|p| p.join().unwrap().unwrap());
        ran.concat()
    });
    assert!(wrong.is_empty(), "{} of 400: {wrong:?}", wrong.len());
}
