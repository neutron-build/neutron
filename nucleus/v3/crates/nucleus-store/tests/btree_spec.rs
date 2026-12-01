//! S-STORE §15.1's forms with one operating thread (card A-4a-C, Work 8;
//! I-LINK-ATOMIC's `t_split_reserve_order` and `t_alloc_restart_progress`,
//! I-POOL-BOUND's `t_height_bound`), on the stand-ins S1 (the flip) and S3 (a
//! test-only caller), with `tests/btree_support`'s `s1_flip` and `make_mapleaf`
//! as `wb_support::drive` has them.
//!
//! Every threaded test: `std::thread::scope` and one controller ([`Ctl`]),
//! whose hooks see the pool's hook points, the tree's events and each
//! thread's end on one channel, so a script that waits for the next event
//! never waits on a channel nothing more can come on. Each pause names what
//! the paused thread holds there. The controller records what it sees,
//! releases every paused thread, joins, and only then asserts; while a thread
//! is paused the controller calls the pool only in table-only reads and
//! `probe`s. No test waits on time: a runaway restart loop fails the
//! controller's budget.
//!
//! Three tests come from the rework. Two of them record, release, join and
//! only then assert.
//! `reader_holds_its_parent_against_a_split` races a reader against a
//! writer's split on a 128-frame store for three callers:
//! the reader is paused just before it latches its child, the controller
//! probes the parent there, and only its probe decides whether the controller
//! waits for the writer's end.
//! `writer_restarts_on_cold_child` pauses the writer at the load it
//! publishes and at the first pin it lowers on its cold child, where the
//! controller probes. The third, `writer_drops_the_cold_pin_its_descent_passes`,
//! runs on one thread: a tree hook splits the cold page between the restart
//! and its retry, and records the pins left on it.
//!
//! S1 (Limit 4): a test makes one flip per store and, after it, only the
//! insert it judges. That insert creates pages and pins MapLeafs, and sets no
//! map entry; the pool has frames to spare, so nothing is evicted after the
//! flip, no LPID is freed and no MapLeaf is mutated in the new epoch.
//!
//! Mutants: SPLIT-RESERVE-AFTER-PRUNE, ALLOC-READ-UNDER-P,
//! DIRTY-MAPLEAF-UNDER-P and DIRTY-MAPLEAF-UNPINNED
//! (`t_split_reserve_order` and its variants), SPLIT-RESERVE-ALWAYS
//! (`t_split_reserve_order_marks_fit`), ALLOC-RETRY-LOWEST
//! (`t_alloc_restart_progress`), ALLOC-NEW-MAPLEAF-IN-PLACE
//! (`t_alloc_restart_progress_no_free`), DIRTY-MAPLEAF-PIN-DROPPED
//! (`t_alloc_restart_progress_dirty`), HEIGHT-SPLIT-UNCHECKED and
//! HEIGHT-DESCENT-UNCHECKED (`t_height_bound`, `t_height_bound_lowered`).
//! From card A-4a-C's rework, for A-4a-B-F2: READER-PARENT-EARLY-RELEASE
//! (card A-4a-B's G03; `reader_holds_its_parent_against_a_split`, a reader
//! against a split).
//! Also from the rework, the optional A-4a-C-F2 (a):
//! `writer_restarts_on_cold_child` (the gate's G03, G05, G42 and G53 on the
//! cold-page path) and `writer_drops_the_cold_pin_its_descent_passes` (G48,
//! with G05 and G53).

mod btree_support;
mod buf_support;

use std::collections::BTreeMap;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::thread::{Scope, ScopedJoinHandle};

use btree_support::{
    FANOUT, Shape, Steer, TreeFile, build, build_inner_over, evict_all, evict_out, evicted, f_min,
    free_lpid, height_for, invalid, leak_check, live, make_mapleaf, pin, pins_on, probe, rewrite,
    s1_flip, said, store, store_at_floor, walk,
};
use nucleus_store::PageId;
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Inserted, RestartCause, TreeEvent, TreeHook};
use nucleus_store::buf::{FrameId, FrameState, Hold, Hook, HookPoint, PageKey, Pool};
use nucleus_store::entry;
use nucleus_store::page::{self, PageKind};
use nucleus_store::poison::Sqlstate;

/// Lock a test mutex, recovering from poison: a panicking test thread must
/// not turn a record into a second panic.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of the MapLeaf at index `i`.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// `U`, the usable bytes of a 4096-byte page.
const U: usize = 4096 - 44;

/// A fixture's leaf cell, as `build` takes it.
type Cell = btree_support::Cell;

/// Entry keys with their values, as a test reads them.
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// What an insert makes: the tree's height, how many root splits, how many
/// LPIDs.
type Outcome = (usize, usize, u64);

/// A fixture's layout: the root, the leaf, the restarts, the outcome, the
/// spares.
type Layout = (u64, u64, Vec<RestartCause>, Outcome, Vec<u64>);

/// One probe round of `probe_script`: the pause's tag, the page T1 was
/// loading or creating, and the probes of `P` and of the leaf.
type Probe = (
    &'static str,
    PageKey,
    Result<bool, String>,
    Result<bool, String>,
);

/// A cell of the entry `(user_key, ts)` whose live value fills it to `cost`
/// bytes: `cost − 10` split between the key the entry layout gives and the
/// value (the tag byte, then `0x5A` bytes).
fn cell_of_cost(user_key: &[u8], ts: u64, cost: usize) -> Result<Cell, StoreError> {
    let key = entry::entry_key(user_key, ts);
    let vlen = cost
        .checked_sub(10)
        .and_then(|c| c.checked_sub(key.len()))
        .ok_or_else(|| invalid("a cell's cost is below its key's"))?;
    if vlen == 0 {
        return Err(invalid("a cell's value would have no tag byte"));
    }
    let value = live(&vec![0x5A; vlen - 1])?;
    Ok(Cell { key, value })
}

/// The cost of a leaf cell.
fn cell_cost(c: &Cell) -> usize {
    4 + 6 + c.key.len() + c.value.len()
}

/// The first key of `cells`, the smallest.
fn first_key(cells: &[Cell]) -> Result<Vec<u8>, StoreError> {
    cells
        .first()
        .map(|c| c.key.clone())
        .ok_or_else(|| invalid("a shape over an empty leaf list"))
}

/// A leaf's shape.
fn leaf_shape(cells: Vec<Cell>) -> Shape {
    Shape::leaf(cells)
}

/// The versions a target leaf holds that a prune at `w = 30` marks: `x/30`
/// is kept, `x/20` and `x/10` go, 39 bytes each.
fn prunable(user_key: &[u8]) -> Result<Vec<Cell>, StoreError> {
    [30u64, 20, 10]
        .iter()
        .map(|ts| cell_of_cost(user_key, *ts, 39))
        .collect()
}

/// The target leaf's cells: the prunable versions and filler cells of
/// `K_MAX`-byte keys that leave exactly `free` bytes free.
fn target_cells(free: usize, prunable: &[Cell]) -> Result<Vec<Cell>, StoreError> {
    let used: usize = prunable.iter().map(cell_cost).sum();
    let fill = U
        .checked_sub(free)
        .and_then(|f| f.checked_sub(used))
        .ok_or_else(|| invalid("the target's cells leave more than that free"))?;
    let per = fill.div_ceil(4);
    let mut cells: Vec<Cell> = Vec::new();
    let mut left = fill;
    for i in 0..4 {
        let cost = left.min(per);
        left -= cost;
        let mut key = vec![0x01; page::k_max(4096) - 11];
        key.push(u8::try_from(1 + i).map_err(|_| invalid("a filler"))?);
        cells.push(cell_of_cost(&key, 5, cost)?);
    }
    cells.extend(prunable.iter().map(|c| Cell {
        key: c.key.clone(),
        value: c.value.clone(),
    }));
    cells.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(cells)
}

/// The cell the inserts under test add: the largest key of its leaf, at
/// `cost` bytes.
fn new_cell(cost: usize) -> Result<Cell, StoreError> {
    cell_of_cost(&[0xFF; 20], 7, cost)
}

/// An empty leaf.
fn empty_leaf(pool: &Pool<TreeFile>) -> Result<u64, StoreError> {
    build(pool, &leaf_shape(Vec::new()))
}

/// A root over one empty leaf and `right`: the smallest tree of height 2
/// with `right` as its right-most child.
fn root_over(pool: &Pool<TreeFile>, right: u64, bound: &[u8]) -> Result<u64, StoreError> {
    let x = empty_leaf(pool)?;
    build_inner_over(pool, &[(x, bound.to_vec())], right)
}

/// A fixture's separator below every key of the target leaf (whose keys
/// start with `0x01`): `0x00`, then `i + 1`, then zeros to `len` bytes, so
/// that the separators ascend and each lies under the target's keys.
fn sep_at(i: usize, len: usize) -> Result<Vec<u8>, StoreError> {
    if len < 2 {
        return Err(invalid("a separator of two bytes or more"));
    }
    let mut sep = vec![0x00; len];
    if let Some(second) = sep.get_mut(1) {
        *second = u8::try_from(i + 1).map_err(|_| invalid("too many fillers"))?;
    }
    Ok(sep)
}

/// How long each of an inner page's `n` separators must be so that the page
/// has exactly `free` bytes free.
fn separator_lengths(free: usize, n: usize) -> Result<Vec<usize>, StoreError> {
    let seps = U
        .checked_sub(free)
        .and_then(|u| u.checked_sub(14 * n))
        .ok_or_else(|| invalid("the fixture's inner page cannot leave that much free"))?;
    if n == 0 || seps < n || seps > n * page::k_max(4096) {
        return Err(invalid(&format!(
            "the fixture's inner page needs {seps} separator bytes over {n} cells"
        )));
    }
    let (q, r) = (seps / n, seps % n);
    Ok((0..n).map(|i| q + usize::from(i < r)).collect())
}

/// An inner page over `children` and `right`, its separators sized so that
/// the page has exactly `free` bytes free. Answers the page's LPID.
fn inner_with_free(
    pool: &Pool<TreeFile>,
    children: &[u64],
    right: u64,
    free: usize,
) -> Result<u64, StoreError> {
    let lens = separator_lengths(free, children.len())?;
    let mut cells: Vec<(u64, Vec<u8>)> = Vec::with_capacity(children.len());
    for (i, c) in children.iter().enumerate() {
        let len = *lens.get(i).ok_or_else(|| invalid("a length"))?;
        cells.push((*c, sep_at(i, len)?));
    }
    build_inner_over(pool, &cells, right)
}

/// Pin page `x` holding nothing and drop the pin: its load leaves it
/// resident and, for an LPID page, its MapLeaf resident too.
fn reload(pool: &Pool<TreeFile>, x: u64) -> Result<(), StoreError> {
    drop(pin(pool, lpid(x), &Hold::nothing())?);
    Ok(())
}

/// Whether some thread holds the page `x` (`probe` through a pin).
fn probe_page(pool: &Pool<TreeFile>, x: u64) -> Result<bool, StoreError> {
    let p = pin(pool, lpid(x), &Hold::nothing())?;
    probe(&p)
}

/// What the controller receives: a pool hook point, a tree event, or a
/// thread's end.
#[derive(Debug, Clone, PartialEq)]
enum Msg {
    /// The pool's hook fired.
    Pool(HookPoint, PageKey, FrameId),
    /// The tree's hook fired.
    Tree(TreeEvent),
}

/// What a script takes from the controller.
#[derive(Debug, Clone, PartialEq)]
enum Seen {
    /// A thread reached an armed pause and is blocked there until released.
    Arrived(&'static str, Msg),
    /// A reported event fired, and the thread went on.
    Reported(&'static str, Msg),
    /// A thread's closure ended.
    Done(&'static str),
    /// No sender is left (never expected: the controller holds one).
    Disconnected,
}

type Pred = Arc<dyn Fn(&Msg) -> bool + Send + Sync>;

struct Pause {
    tag: &'static str,
    pred: Pred,
    /// Whether the pause is one-shot.
    once: bool,
    spent: bool,
    go: bool,
}

struct Shared {
    pauses: Mutex<Vec<Pause>>,
    reports: Mutex<Vec<(&'static str, Pred)>>,
    wake: Condvar,
    tx: Mutex<Sender<Seen>>,
    log: Mutex<Vec<Msg>>,
    /// The restart budget and how many `Restart` events were seen under it.
    budget: Mutex<Option<(usize, usize)>>,
}

impl Shared {
    fn send(&self, e: Seen) {
        // The controller keeps the receiver for the whole test.
        let _ = lock(&self.tx).send(e);
    }

    /// The hooks' body: the budget first, then the log, then one armed pause
    /// whose predicate matches (it sends `Arrived` and blocks until
    /// released), else every report whose predicate matches. A pause waits on
    /// the condition variable with the pause list released, so no other
    /// thread's hook call is held by it.
    fn fire(&self, msg: Msg) {
        if let Msg::Tree(TreeEvent::Restart { .. }) = &msg {
            let mut budget = lock(&self.budget);
            if let Some((limit, seen)) = budget.as_mut() {
                *seen += 1;
                // The budget is a panic: at the (limit + 1)-th `Restart` the
                // operation is looping, and the test must fail, not hang.
                assert!(
                    *seen <= *limit,
                    "restart budget {limit} exceeded: this is Restart number {seen}"
                );
            }
        }
        lock(&self.log).push(msg.clone());
        let mut pauses = lock(&self.pauses);
        let armed = pauses.iter().position(|p| !p.spent && (p.pred)(&msg));
        if let Some(at) = armed {
            if let Some(p) = pauses.get_mut(at)
                && p.once
            {
                p.spent = true;
            }
            let tag = pauses.get(at).map(|p| p.tag).unwrap_or("");
            self.send(Seen::Arrived(tag, msg));
            while pauses.get(at).is_some_and(|p| !p.go) {
                pauses = self
                    .wake
                    .wait(pauses)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            if let Some(p) = pauses.get_mut(at) {
                p.go = false;
            }
            return;
        }
        drop(pauses);
        let tags: Vec<&'static str> = lock(&self.reports)
            .iter()
            .filter(|(_, pred)| pred(&msg))
            .map(|(tag, _)| *tag)
            .collect();
        for tag in tags {
            self.send(Seen::Reported(tag, msg.clone()));
        }
    }
}

/// The controller of a threaded test: one-shot and recurring pauses by a
/// predicate on [`Msg`], reports, a log of every message, and a restart
/// budget. A thread it controls is started by [`Ctl::spawn`], which sends
/// `Done(name)` when the thread's closure ends, by a panic included. A
/// predicate must not call the `Ctl` it belongs to: it runs under the
/// controller's own lock, never a lock of the pool's.
#[derive(Clone)]
struct Ctl {
    shared: Arc<Shared>,
    rx: Arc<Mutex<Receiver<Seen>>>,
}

impl Ctl {
    /// A controller with nothing armed.
    fn new() -> Ctl {
        let (tx, rx) = mpsc::channel();
        Ctl {
            shared: Arc::new(Shared {
                pauses: Mutex::new(Vec::new()),
                reports: Mutex::new(Vec::new()),
                wake: Condvar::new(),
                tx: Mutex::new(tx),
                log: Mutex::new(Vec::new()),
                budget: Mutex::new(None),
            }),
            rx: Arc::new(Mutex::new(rx)),
        }
    }

    /// Arm a one-shot pause: the first message for which `pred` answers true
    /// sends `Arrived(tag)` and blocks its thread until `release(tag)`.
    fn pause_when(&self, tag: &'static str, pred: impl Fn(&Msg) -> bool + Send + Sync + 'static) {
        lock(&self.shared.pauses).push(Pause {
            tag,
            pred: Arc::new(pred),
            once: true,
            spent: false,
            go: false,
        });
    }

    /// Arm a recurring pause: every message for which `pred` answers true
    /// sends `Arrived(tag)` and blocks its thread until `release(tag)`; the
    /// pause stays armed for the next one.
    fn pause_each(&self, tag: &'static str, pred: impl Fn(&Msg) -> bool + Send + Sync + 'static) {
        lock(&self.shared.pauses).push(Pause {
            tag,
            pred: Arc::new(pred),
            once: false,
            spent: false,
            go: false,
        });
    }

    /// Make every message for which `pred` answers true send `Reported(tag, msg)`.
    fn report(&self, tag: &'static str, pred: impl Fn(&Msg) -> bool + Send + Sync + 'static) {
        lock(&self.shared.reports).push((tag, Arc::new(pred)));
    }

    /// Bound the restarts: at the `(n + 1)`-th `Restart` event the hook
    /// panics with "restart budget", so a runaway restart loop fails its test
    /// instead of hanging it.
    fn restart_budget(&self, n: usize) {
        *lock(&self.shared.budget) = Some((n, 0));
    }

    /// The pool's hook.
    fn pool_hook(&self) -> Hook {
        let shared = Arc::clone(&self.shared);
        Arc::new(move |point, key, frame| shared.fire(Msg::Pool(point, key, frame)))
    }

    /// The tree's hook.
    fn tree_hook(&self) -> TreeHook {
        let shared = Arc::clone(&self.shared);
        Arc::new(move |event: &TreeEvent| shared.fire(Msg::Tree(event.clone())))
    }

    /// Run `f` on scope `s` as thread `name`: it sends `Done(name)` when its
    /// closure ends.
    fn spawn<'scope, 'env, T: Send + 'scope>(
        &self,
        s: &'scope Scope<'scope, 'env>,
        name: &'static str,
        f: impl FnOnce() -> T + Send + 'scope,
    ) -> ScopedJoinHandle<'scope, T> {
        let ctl = self.clone();
        s.spawn(move || {
            let _done = DoneOnDrop { ctl, name };
            f()
        })
    }

    /// The next event, blocking until one comes.
    fn next(&self) -> Seen {
        lock(&self.rx).recv().unwrap_or(Seen::Disconnected)
    }

    /// Unblock the thread paused at `tag`.
    fn release(&self, tag: &'static str) {
        let mut pauses = lock(&self.shared.pauses);
        for p in pauses.iter_mut() {
            if p.tag == tag {
                p.go = true;
            }
        }
        self.shared.wake.notify_all();
    }

    /// Unblock every paused thread and disarm every pause and report.
    fn release_all(&self) {
        let mut pauses = lock(&self.shared.pauses);
        for p in pauses.iter_mut() {
            p.spent = true;
            p.go = true;
        }
        lock(&self.shared.reports).clear();
        self.shared.wake.notify_all();
    }

    /// Every message the hooks have seen, in order.
    fn log(&self) -> Vec<Msg> {
        lock(&self.shared.log).clone()
    }

    /// The `Restart` causes, in order, with the flag each reported.
    fn restarts(&self) -> Vec<(RestartCause, bool)> {
        self.log()
            .into_iter()
            .filter_map(|m| match m {
                Msg::Tree(TreeEvent::Restart { cause, mutated }) => Some((cause, mutated)),
                _ => None,
            })
            .collect()
    }
}

/// Sends `Done(name)` when dropped: at the end of a thread's closure, and on
/// its way out of a panic. It is made first in the closure, so it drops last,
/// after every latch and pin the closure held.
struct DoneOnDrop {
    ctl: Ctl,
    name: &'static str,
}

impl Drop for DoneOnDrop {
    fn drop(&mut self) {
        self.ctl.shared.send(Seen::Done(self.name));
    }
}

/// A record a controller keeps and a test asserts on after the join.
#[derive(Debug, Default)]
struct Record {
    /// The events the controller took, in order.
    events: Vec<Seen>,
    /// Each probe of `P`, with the page T1 was loading.
    probes: Vec<(PageKey, Result<bool, String>)>,
}

/// The variant of `t_split_reserve_order` a run takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Variant {
    /// The base form: the leaf splits, `P` absorbs, and the allocation's
    /// MapLeaf is cold.
    Base,
    /// `P` is full too: the cascade splits the root, three LPIDs, and the
    /// second one's MapLeaf is an empty one S3 made and evicted.
    ParentSplit,
    /// The leaf and `P` are clean under evicted MapLeafs: the insert dirties
    /// both (card S-MU).
    Dirty,
}

/// What a fixture leaves its test: the tree's root, the target leaf, the
/// restarts a correct build makes, the new cell's key and value, the tree's
/// height and how many root splits and LPIDs the insert makes, and every
/// entry the tree holds after it, in key order.
struct Fixture {
    /// The root `P`'s LPID.
    p: u64,
    /// The restarts a correct build makes, in order.
    restarts: Vec<RestartCause>,
    /// The new cell's entry key and value.
    new: (Vec<u8>, Vec<u8>),
    /// The tree's height after the insert.
    height: usize,
    /// How many root splits the insert makes.
    root_splits: usize,
    /// How many LPIDs the insert takes.
    lpids: u64,
    /// The LPIDs a fixture allocated for its layout that no tree reaches:
    /// the leak check counts them.
    spares: Vec<u64>,
    /// Every entry the tree holds after the insert, in key order.
    oracle: Vec<(Vec<u8>, Vec<u8>)>,
}

/// The fixture of `t_split_reserve_order` for `variant` (card A-4a-C, Work
/// 8; §15 I-LINK-ATOMIC): a height-2 tree whose target leaf is full and
/// holds prunable versions too small for the new cell, under a root `P`;
/// `evict_all`, then the leaf and `P` pinned and dropped (their loads leave
/// their MapLeafs resident and clean), and what else the variant needs.
fn fixture(pool: &Pool<TreeFile>, variant: Variant) -> Result<Fixture, StoreError> {
    let xk = vec![0x02u8];
    let prunable = prunable(&xk)?;
    let new = new_cell(200)?;
    let (p, leaf, restarts, shape, spares): Layout = match variant {
        Variant::Base => {
            // LPIDs 1–3 under MapLeaf 0, 4 and 5 under MapLeaf 1 (the
            // fanout is 4): the next free LPID, 6, lies under a MapLeaf that
            // exists (4 and 5 were allocated there), maps no page the insert
            // changes, and is left cold.
            let target = target_cells(30, &prunable)?;
            let bound = first_key(&target)?;
            let leaf = build(pool, &leaf_shape(target))?;
            let p = root_over(pool, leaf, &bound)?;
            for _ in 0..2 {
                drop(BTree::create(pool)?);
            }
            assert_eq!(pool.lpid_stats()?.next_lpid, 6, "the base layout");
            (
                p,
                leaf,
                vec![RestartCause::NeedMapLeaf(1)],
                (2, 0, 1),
                vec![4, 5],
            )
        }
        Variant::ParentSplit => {
            // Twelve empty leaves (2–13) under `P` with it, 14; the target
            // is 1. `P` has no room. The next free LPIDs are 15, under
            // MapLeaf 3, then 16 and 17 under MapLeaf 4, which S3 makes
            // empty and the eviction leaves cold. One restart pins MapLeafs 3
            // and 4 (S-STORE 7.28).
            let leaf = build(pool, &leaf_shape(target_cells(30, &prunable)?))?;
            let children: Vec<u64> = (0..12)
                .map(|_| empty_leaf(pool))
                .collect::<Result<_, _>>()?;
            let p = inner_with_free(pool, &children, leaf, 0)?;
            assert_eq!(pool.lpid_stats()?.next_lpid, 15, "the parent-split layout");
            make_mapleaf(pool, 4)?;
            (
                p,
                leaf,
                vec![RestartCause::NeedMapLeaf(4)],
                (3, 1, 3),
                Vec::new(),
            )
        }
        Variant::Dirty => {
            // LPIDs 1–4 under MapLeaf 0, 5–8 under MapLeaf 1: the target is
            // 1, `P` 5, and the next free LPID, 9, lies under MapLeaf 2,
            // which a dropped `create` at 8 made.
            let target = target_cells(30, &prunable)?;
            let bound = first_key(&target)?;
            let leaf = build(pool, &leaf_shape(target))?;
            let p = {
                let x = empty_leaf(pool)?;
                for _ in 0..2 {
                    drop(BTree::create(pool)?);
                }
                let p = build_inner_over(pool, &[(x, bound)], leaf)?;
                for _ in 0..3 {
                    drop(BTree::create(pool)?);
                }
                p
            };
            assert_eq!(pool.lpid_stats()?.next_lpid, 9, "the dirty layout");
            (
                p,
                leaf,
                vec![RestartCause::ColdMapLeaf(0), RestartCause::ColdMapLeaf(1)],
                (2, 0, 1),
                vec![3, 4, 6, 7, 8],
            )
        }
    };
    evict_all(pool)?;
    reload(pool, leaf)?;
    reload(pool, p)?;
    match variant {
        Variant::Base | Variant::ParentSplit => {}
        Variant::Dirty => {
            // The leaf's and `P`'s MapLeafs, evicted again and mapping no
            // dirty page; the next free LPID's, resident.
            evict_out(pool, mapleaf(0))?;
            evict_out(pool, mapleaf(1))?;
            drop(pin(pool, mapleaf(2), &Hold::nothing())?);
        }
    }
    let mut oracle: Vec<(Vec<u8>, Vec<u8>)> = leaf_cells_of(pool, leaf)?;
    oracle.push((new.key.clone(), new.value.clone()));
    oracle.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(Fixture {
        p,
        restarts,
        new: (new.key, new.value),
        height: shape.0,
        root_splits: shape.1,
        lpids: shape.2,
        spares,
        oracle,
    })
}

/// A leaf's cells as `(key, value)`, in slot order.
fn leaf_cells_of(pool: &Pool<TreeFile>, x: u64) -> Result<Pairs, StoreError> {
    let p = pin(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let h = page::header(&g)?;
    let mut cells = Vec::with_capacity(h.nslots);
    for i in 0..h.nslots {
        let (k, v) = page::leaf_cell(&g, i)?;
        if [20u64, 10]
            .iter()
            .any(|ts| k == entry::entry_key(&[0x02], *ts))
        {
            // The pruned versions: gone after the insert.
            continue;
        }
        cells.push((k.to_vec(), v.to_vec()));
    }
    Ok(cells)
}

/// The script of `t_split_reserve_order`: a record and nothing else. T1 is
/// paused at its first `GateAcquired` with the gate held shared; S's flip
/// registers behind it (`GateExclusiveWaiting`); the controller lets T1 go,
/// and at every `LoadPublished` of T1's it probes `P` and lets T1 go. It
/// stops at the first event that says T1 ended.
fn script(ctl: &Ctl, pool: &Pool<TreeFile>, fx: &Fixture, record: &mut Record) {
    // S has started behind T1's hold: the next thing is its registration.
    loop {
        let seen = ctl.next();
        let ended = matches!(seen, Seen::Done("T1") | Seen::Disconnected);
        record.events.push(seen.clone());
        match &seen {
            Seen::Reported("flip", _) => {
                // Every shared acquire now waits for the flip: T1 may go.
                ctl.release("gate");
            }
            Seen::Arrived("load", Msg::Pool(HookPoint::LoadPublished, key, _)) => {
                // T1 holds no latch of the tree's here: a probe of `P` must
                // answer `true`, that no thread holds it.
                let probed = probe_page(pool, fx.p);
                if matches!(probed, Ok(false)) {
                    // A page is read under the tree's latches: end every wait
                    // (§9.2) and let the test fail on its record.
                    let _ = pool.fail_stop(
                        StoreError::Corrupt("S3: a stand-in gated operation".into()),
                        (),
                    );
                }
                record
                    .probes
                    .push((*key, probed.map_err(|e| format!("{e:?}"))));
                ctl.release("load");
            }
            _ => {}
        }
        if ended {
            return;
        }
    }
}

/// S-STORE §15.1's `t_split_reserve_order` (card A-4a-C, Work 8; §15
/// I-LINK-ATOMIC; S1, full under S1's rule): a height-2 tree whose target
/// leaf is full and holds prunable versions too small for the new cell, so
/// the insert splits, under a root `P` with room; `next_lpid` inside a
/// MapLeaf that exists, maps no page the insert changes, and is left cold.
/// S1's flip is pending behind T1's first gate hold. T1 inserts with `w`
/// covering the prunable versions; at every page T1 loads, the controller
/// probes `P`. Pass: every `Restart` has `mutated: false`, the restarts are
/// the ones the fixture's cold MapLeafs ask for, every probe is `true`, the
/// insert returns `New`, the pruned versions are gone and `check` passes.
/// The parent-split variant has `P` full too (the cascade splits the root)
/// and the second LPID's MapLeaf an empty one S3 made; the dirty variant
/// (card S-MU) has the leaf and `P` clean under evicted MapLeafs, so the
/// insert dirties both. Mutants SPLIT-RESERVE-AFTER-PRUNE,
/// ALLOC-READ-UNDER-P, DIRTY-MAPLEAF-UNDER-P, DIRTY-MAPLEAF-UNPINNED,
/// PRUNE-NOT-APPLIED.
#[test]
fn t_split_reserve_order() {
    for variant in [Variant::Base, Variant::ParentSplit, Variant::Dirty] {
        let (_file, pool) = store(4096, 136, FANOUT, 3).expect("a store");
        let fx = fixture(&pool, variant).expect("the fixture");
        let ctl = Ctl::new();
        ctl.restart_budget(8);
        pool.set_hook(Some(ctl.pool_hook()));
        let gates = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let gates_for_pause = Arc::clone(&gates);
        ctl.pause_when("gate", move |m| {
            matches!(m, Msg::Tree(TreeEvent::GateAcquired))
                && gates_for_pause.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
        });
        ctl.report("flip", |m| {
            matches!(m, Msg::Pool(HookPoint::GateExclusiveWaiting, _, _))
        });
        ctl.pause_each("load", |m| {
            matches!(m, Msg::Pool(HookPoint::LoadPublished, _, _))
        });
        let tree = BTree::at(&pool, fx.p).with_hook(ctl.tree_hook());
        let (key, value) = fx.new.clone();
        let before = pool.lpid_stats().expect("stats").next_lpid;
        let (t1_out, record, flipped) = thread::scope(|s| {
            let t1 = ctl.spawn(s, "T1", || tree.insert(&key, &value, 30));
            let mut record = Record::default();
            // 1. T1 holds the gate shared, paused at its first acquisition.
            let first = ctl.next();
            let at_gate = matches!(first, Seen::Arrived("gate", _));
            let ended = matches!(first, Seen::Done("T1") | Seen::Disconnected);
            record.events.push(first);
            let flip = if at_gate {
                // 2. S's flip registers behind T1: from now on every shared
                // acquire waits for it.
                Some(ctl.spawn(s, "S", || s1_flip(&pool)))
            } else {
                None
            };
            if !ended {
                script(&ctl, &pool, &fx, &mut record);
            }
            ctl.release_all();
            let flipped = flip.map(|s| s.join());
            let t1_out = t1.join();
            (t1_out, record, flipped)
        });
        let name = format!("{variant:?}");
        assert!(
            matches!(flipped, Some(Ok(Ok(2)))),
            "{name}: S's flip made e = 2: {:?}",
            flipped.map(|f| f.map_err(said))
        );
        let out = t1_out.expect("T1 did not panic");
        assert!(
            matches!(out, Ok(Inserted::New)),
            "{name}: the insert: {:?}; record {:?}",
            out.map_err(said),
            record.events
        );
        // The flip registered behind T1's first hold.
        assert!(
            record
                .events
                .iter()
                .any(|e| matches!(e, Seen::Reported("flip", _))),
            "{name}: S's flip did not register: {:?}",
            record.events
        );
        assert!(
            !record.probes.is_empty(),
            "{name}: T1 loaded no page: {:?} restarts {:?} log {:?}",
            record.events,
            ctl.restarts(),
            ctl.log()
        );
        assert!(
            record.probes.iter().all(|(_, p)| matches!(p, Ok(true))),
            "{name}: a probe found P latched, or failed: {:?}",
            record.probes
        );
        let loads: Vec<PageKey> = record
            .events
            .iter()
            .filter_map(|e| match e {
                Seen::Arrived("load", Msg::Pool(HookPoint::LoadPublished, key, _)) => Some(*key),
                _ => None,
            })
            .collect();
        assert!(
            loads.iter().all(|k| matches!(k, PageKey::MapLeaf(_))),
            "{name}: T1 loaded a page that is not a MapLeaf: {loads:?}"
        );
        let restarts = ctl.restarts();
        assert!(
            restarts.iter().all(|(_, mutated)| !mutated),
            "{name}: a restart followed a mutation: {restarts:?}"
        );
        let causes: Vec<RestartCause> = restarts.iter().map(|(c, _)| *c).collect();
        assert_eq!(causes, fx.restarts, "{name}: the restarts, in order");
        assert!(
            !pool.poison().class().is_some(),
            "{name}: the store was poisoned"
        );
        // The pruned versions are gone.
        let got: BTreeMap<Vec<u8>, Vec<u8>> =
            walk(&tree, 64).expect("the walk").into_iter().collect();
        let oracle: BTreeMap<Vec<u8>, Vec<u8>> = fx.oracle.iter().cloned().collect();
        assert_eq!(got, oracle, "{name}: the walk");
        let stats = tree.check().expect("the tree checks");
        assert_eq!(stats.height, fx.height, "{name}: the height");
        assert_eq!(
            ctl.log()
                .iter()
                .filter(|m| matches!(m, Msg::Tree(TreeEvent::RootSplit { .. })))
                .count(),
            fx.root_splits,
            "{name}: the root splits"
        );
        assert_eq!(
            pool.lpid_stats().expect("stats").next_lpid,
            before + fx.lpids,
            "{name}: the LPIDs the insert took"
        );
        let mut trees: Vec<BTree<'_, TreeFile>> = vec![BTree::at(&pool, fx.p)];
        trees.extend(fx.spares.iter().map(|x| BTree::at(&pool, *x)));
        leak_check(&pool, &trees).expect("no leak");
    }
}

/// What the hook of `alloc_restarts_once_for_k_mapleafs` recorded: at each
/// `RestartPinned`, the pins on MapLeafs 4, 5 and 6, each an answer or the
/// error as text.
type KPins = Arc<Mutex<Vec<[Result<u64, String>; 3]>>>;

/// One restart for `k` = 3 MapLeafs (card A-4a-F; A-4a-C-F1; S-STORE 7.28
/// §5.6 "Restart": "with no concurrent allocation and no change to its path,
/// an allocation restarts at most once in all, however many MapLeafs its LPIDs
/// lie under, since its one restart pins them all"). The fixture is
/// `t_split_reserve_order`'s ParentSplit: a height-2 tree whose target leaf 1
/// is full under a full root `P` (LPID 14), so the insert prunes, splits the
/// leaf and cascades to the root: three LPIDs, to height 3. Twelve spares at
/// LPIDs 15 to 26, their handles dropped; 16, 20 and 24 are freed, one under
/// each of MapLeafs 4, 5 and 6; `evict_all`, then the leaf and `P` reloaded,
/// so MapLeafs 0 and 3 are resident and MapLeafs 4, 5 and 6 are not. The
/// allocation's three LPIDs lie under three MapLeafs. A `Steer` bounds the
/// restarts, and a tree hook records, at each `RestartPinned`, the pins on
/// MapLeafs 4, 5 and 6.
///
/// On the Base this restarted three times, `NeedMapLeaf(4)`, `(5)` and `(6)`:
/// an L3 pin failure named one MapLeaf, and the restart pinned that one.
///
/// Pass: one restart, `NeedMapLeaf(4)`, and one `RestartPinned`, where
/// MapLeafs 4, 5 and 6 each hold one pin, the restart's (each maps no dirty
/// page); `Allocated` names `[16, 20, 24]`; `New`; height 3; the root LPID
/// unchanged; the walk equals the fixture's oracle; `check()`; `leak_check`
/// with the nine other spares counted. Mutant RESTART-PINS-FIRST-ONLY makes
/// the three restarts again.
#[test]
fn alloc_restarts_once_for_k_mapleafs() {
    let pool = Arc::new(store(4096, 136, FANOUT, 3).expect("a store").1);
    let fx = fixture(&pool, Variant::ParentSplit).expect("the fixture");
    assert_eq!(
        (fx.p, fx.height, fx.lpids),
        (14, 3, 3),
        "the parent-split layout: P at 14, and a root split of three LPIDs to height 3"
    );
    assert_eq!(
        pool.lpid_stats().expect("stats").next_lpid,
        15,
        "before the spares"
    );
    // Twelve spares at LPIDs 15 to 26, their handles dropped; then 16, 20 and
    // 24 freed, one under each of MapLeafs 4, 5 and 6.
    let (a, b, c) = (16u64, 20, 24);
    assert_eq!((a / FANOUT, b / FANOUT, c / FANOUT), (4, 5, 6));
    for _ in 0..12 {
        drop(BTree::create(&pool).expect("a spare"));
    }
    for x in [a, b, c] {
        free_lpid(&pool, x, FANOUT).expect("a spare freed");
    }
    evict_all(&pool).expect("everything evicted");
    reload(&pool, 1).expect("the leaf reloaded");
    reload(&pool, fx.p).expect("P reloaded");
    {
        let stats = pool.lpid_stats().expect("stats");
        assert_eq!(
            (stats.next_lpid, stats.free),
            (27, 3),
            "next_lpid 27 and three free LPIDs"
        );
    }
    for x in 1..27 {
        let free = pool.lpid_is_free(x).expect("lpid_is_free");
        assert_eq!(free, [a, b, c].contains(&x), "LPID {x}'s bit");
    }
    let leaves = [4u64, 5, 6];
    for &i in &leaves {
        assert!(
            pool.frame_of(mapleaf(i)).expect("frame_of").is_none(),
            "MapLeaf {i} is evicted"
        );
    }
    let steer = Steer::new();
    steer.restart_budget(4);
    let inner = steer.hook();
    let pins: KPins = Arc::new(Mutex::new(Vec::new()));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let pins = Arc::clone(&pins);
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            if let TreeEvent::RestartPinned = event {
                let row = leaves.map(|i| pins_on(&pool, mapleaf(i)).map_err(said));
                lock(&pins).push(row);
            }
        })
    };
    let (key, value) = fx.new.clone();
    let tree = BTree::at(&pool, fx.p).with_hook(hook);
    let out = tree.insert(&key, &value, 30);
    let restarts: Vec<(RestartCause, bool)> = steer
        .log()
        .into_iter()
        .filter_map(|e| match e {
            TreeEvent::Restart { cause, mutated } => Some((cause, mutated)),
            _ => None,
        })
        .collect();
    assert_eq!(
        restarts,
        vec![(RestartCause::NeedMapLeaf(4), false)],
        "one restart, for MapLeaf 4: it pins MapLeafs 4, 5 and 6, all three the retry needs"
    );
    assert_eq!(
        *lock(&pins),
        vec![[Ok(1), Ok(1), Ok(1)]],
        "one RestartPinned, where each of MapLeafs 4, 5 and 6 holds the restart's one pin"
    );
    let allocs: Vec<Vec<u64>> = steer
        .log()
        .into_iter()
        .filter_map(|e| match e {
            TreeEvent::Allocated { lpids } => Some(lpids),
            _ => None,
        })
        .collect();
    assert_eq!(
        allocs,
        vec![vec![a, b, c]],
        "the allocation takes the three freed LPIDs"
    );
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    let stats = tree.check().expect("the tree checks");
    assert_eq!(stats.height, 3, "the height");
    assert_eq!(tree.root(), fx.p, "the root LPID is unchanged");
    let got: BTreeMap<Vec<u8>, Vec<u8>> = walk(&tree, 64).expect("the walk").into_iter().collect();
    let oracle: BTreeMap<Vec<u8>, Vec<u8>> = fx.oracle.iter().cloned().collect();
    assert_eq!(got, oracle, "the walk");
    // The spares 15, 17, 18, 19, 21, 22, 23, 25 and 26 are allocated and
    // unreachable: counted as such; 16, 20 and 24 are the split's pages.
    let mut trees: Vec<BTree<'_, TreeFile>> = vec![BTree::at(&pool, fx.p)];
    trees.extend(
        [15u64, 17, 18, 19, 21, 22, 23, 25, 26]
            .iter()
            .map(|x| BTree::at(&pool, *x)),
    );
    leak_check(&pool, &trees).expect("no leak");
}

/// Its second variant (card A-4a-C, Work 8; §6.4 "Atomicity": "An insert
/// that does not split reserves nothing"; S-STORE §15 I-LINK-ATOMIC): a full,
/// dirty leaf, so L5 pins nothing (its MapLeaf is held by §4.1's pin), whose
/// marks free just enough room for the new cell, with the path resident, so
/// the insert loads nothing (a load pins its page's MapLeaf). A `Steer` and a
/// pool hook assert that during the insert no `Allocated`, no `PlanReady` and
/// no `Pinned` of any MapLeaf key fire. Mutant SPLIT-RESERVE-ALWAYS.
#[test]
fn t_split_reserve_order_marks_fit() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let xk = vec![0x02u8];
    let prunable = prunable(&xk).expect("the prunable versions");
    // 100 bytes free; the marks free 78 more; the new cell is 178 bytes.
    let root = build(
        &pool,
        &leaf_shape(target_cells(100, &prunable).expect("the cells")),
    )
    .expect("the leaf root");
    {
        let p = pin(&pool, lpid(root), &Hold::nothing()).expect("the root pinned");
        let g = p.latch_shared().expect("the root latched");
        assert!(g.is_dirty(), "the leaf root is dirty: built, never evicted");
        assert_eq!(page::free_bytes(&g).expect("free"), 100);
    }
    let before = pool.lpid_stats().expect("stats").next_lpid;
    let steer = Steer::new();
    steer.restart_budget(4);
    let pinned: Arc<Mutex<Vec<PageKey>>> = Arc::new(Mutex::new(Vec::new()));
    let rec = Arc::clone(&pinned);
    pool.set_hook(Some(Arc::new(move |point, key, _frame| {
        if point == HookPoint::Pinned {
            lock(&rec).push(key);
        }
    })));
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let new = new_cell(178).expect("the new cell");
    let out = tree.insert(&new.key, &new.value, 30);
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    let log = steer.log();
    assert!(
        log.iter()
            .all(|e| !matches!(e, TreeEvent::Allocated { .. } | TreeEvent::PlanReady { .. })),
        "the insert allocated or planned a split: {log:?}"
    );
    let pinned = lock(&pinned).clone();
    assert!(
        pinned.iter().all(|k| matches!(k, PageKey::Lpid(_))),
        "the insert pinned a MapLeaf: {pinned:?}"
    );
    assert_eq!(
        pool.lpid_stats().expect("stats").next_lpid,
        before,
        "nothing allocated"
    );
    assert_eq!(tree.check().expect("checks").height, 1);
    // The pruned versions are gone; the new entry is in.
    let got: BTreeMap<Vec<u8>, Vec<u8>> = walk(&tree, 16).expect("the walk").into_iter().collect();
    for ts in [20u64, 10] {
        assert!(
            !got.contains_key(&entry::entry_key(&xk, ts)),
            "the pruned version at ts {ts} remains"
        );
    }
    assert_eq!(got.get(&new.key), Some(&new.value));
    leak_check(&pool, std::slice::from_ref(&tree)).expect("no leak");
}

/// The tree of `t_alloc_restart_progress`'s forms: a target leaf `1` that is
/// full with prunable versions too small for the new cell, an empty leaf `2`
/// under the root `3`, which has room. Answers the root's LPID.
fn small_tree(pool: &Pool<TreeFile>) -> Result<u64, StoreError> {
    let xk = vec![0x02u8];
    let prunable = prunable(&xk)?;
    let target = target_cells(30, &prunable)?;
    let bound = first_key(&target)?;
    let leaf = build(pool, &leaf_shape(target))?;
    root_over(pool, leaf, &bound)
}

/// S-STORE §15.1's `t_alloc_restart_progress`, base form (card A-4a-C, Work
/// 8; §15 I-LINK-ATOMIC; S3 for the frees, as A-4b's free will make them):
/// a leaf split whose LPID's MapLeaf (`next_lpid`'s, mapping no page the
/// insert changes) is evicted, with the path and the MapLeafs of the pages
/// the insert changes resident. Spares below `next_lpid`, each under a
/// MapLeaf that maps only spares. At each `Restart` a hook on T1's thread,
/// which holds no latch and no gate there, frees the next spare with
/// `free_lpid` and evicts its MapLeaf, up to three times. Pass: `New` after
/// exactly one restart (§5.6's bound: a free only adds LPIDs, and the retry
/// takes the LPIDs under the MapLeafs it holds first); `check` passes;
/// `leak_check` passes with the spares counted. Mutant ALLOC-RETRY-LOWEST,
/// on A-3c's allocator.
#[test]
fn t_alloc_restart_progress() {
    let pool = Arc::new(store(4096, 68, FANOUT, 1).expect("a store").1);
    let p = small_tree(&pool).expect("the tree");
    // LPID 4 fills MapLeaf 0; spares 5, 6 and 7 lie under MapLeaf 1, alone;
    // LPID 8 makes MapLeaf 2, so `next_lpid` 9 lies under a MapLeaf that
    // exists and maps no page the insert changes.
    drop(BTree::create(&pool).expect("a pad"));
    let spares: Vec<BTree<'_, TreeFile>> = (0..3)
        .map(|_| BTree::create(&pool).expect("a spare"))
        .collect();
    let spare_at: Vec<u64> = spares.iter().map(BTree::root).collect();
    drop(spares);
    drop(BTree::create(&pool).expect("a pad"));
    assert_eq!(spare_at, vec![5, 6, 7]);
    let next = pool.lpid_stats().expect("stats").next_lpid;
    assert_eq!((next, next / FANOUT), (9, 2));
    evict_all(&pool).expect("everything evicted");
    reload(&pool, 1).expect("the leaf reloaded");
    reload(&pool, p).expect("the root reloaded");
    assert!(
        pool.frame_of(mapleaf(2)).expect("frame_of").is_none(),
        "the next LPID's MapLeaf is evicted"
    );
    let steer = Steer::new();
    steer.restart_budget(4);
    let freed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let inner = steer.hook();
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let freed = Arc::clone(&freed);
        let errors = Arc::clone(&errors);
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            if !matches!(event, TreeEvent::Restart { .. }) {
                return;
            }
            // The same thread, holding no latch and no gate: a free takes no
            // LPID and changes no path.
            let n = freed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n < 3
                && let Some(spare) = spare_at.get(n)
            {
                let out =
                    free_lpid(&pool, *spare, FANOUT).and_then(|_old| evict_out(&pool, mapleaf(1)));
                if let Err(e) = out {
                    lock(&errors).push(format!("at restart {n}: {e:?}"));
                }
            }
        })
    };
    let tree = BTree::at(&pool, p).with_hook(hook);
    let new = new_cell(200).expect("the new cell");
    let out = tree.insert(&new.key, &new.value, 30);
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert!(
        lock(&errors).is_empty(),
        "the hook's free or eviction failed: {:?}",
        lock(&errors)
    );
    assert_eq!(
        freed.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the hook ran once"
    );
    assert_eq!(steer.restarts(), 1, "exactly one restart");
    let causes: Vec<RestartCause> = steer
        .log()
        .into_iter()
        .filter_map(|e| match e {
            TreeEvent::Restart {
                cause,
                mutated: false,
            } => Some(cause),
            _ => None,
        })
        .collect();
    assert_eq!(causes, vec![RestartCause::NeedMapLeaf(2)], "the restarts");
    // The retry took the LPID under the MapLeaf it held, not the freed spare.
    assert_eq!(next, 9);
    assert!(
        tree.pages().expect("pages").contains(&next),
        "the split's page is the next LPID, not a spare: {:?}",
        tree.pages()
    );
    assert!(
        pool.lpid_is_free(5).expect("lpid_is_free"),
        "spare 5 is free"
    );
    assert!(
        !pool.lpid_is_free(6).expect("lpid_is_free"),
        "spare 6 is allocated"
    );
    tree.check().expect("the tree checks");
    // Spares 6 and 7 are allocated and unreachable: counted as such.
    let mut trees: Vec<BTree<'_, TreeFile>> = vec![BTree::at(&pool, p)];
    trees.extend([4u64, 6, 7, 8].iter().map(|x| BTree::at(&pool, *x)));
    leak_check(&pool, &trees).expect("no leak");
}

/// Evict every resident MapLeaf of the pool, each with no pin on it.
fn evict_mapleafs(pool: &Pool<TreeFile>) -> Result<(), StoreError> {
    let frames = pool.frames();
    for f in 0..frames {
        let info = pool.frame_info(FrameId(f))?;
        if info.state == FrameState::Resident && matches!(info.key, Some(PageKey::MapLeaf(_))) {
            let key = info.key.ok_or_else(|| invalid("a resident frame's key"))?;
            evict_out(pool, key)?;
        }
    }
    Ok(())
}

/// The script of `t_alloc_restart_progress_no_free`: at every pause (a load
/// T1 publishes, or the MapLeaf it is about to create) the controller probes
/// `P` and the leaf, records, and lets T1 go, until T1 ends.
fn probe_script(ctl: &Ctl, pool: &Pool<TreeFile>, p: u64, leaf: u64, record: &mut Vec<Probe>) {
    loop {
        let seen = ctl.next();
        let ended = matches!(seen, Seen::Done("T1") | Seen::Disconnected);
        if let Seen::Arrived(tag, Msg::Pool(_, key, _)) = &seen {
            let on_p = probe_page(pool, p).map_err(|e| format!("{e:?}"));
            let on_leaf = probe_page(pool, leaf).map_err(|e| format!("{e:?}"));
            if matches!((&on_p, &on_leaf), (Ok(false), _) | (_, Ok(false))) {
                // A page is read or created under the tree's latches: end
                // every wait (§9.2) and let the test fail on its record.
                let _ = pool.fail_stop(
                    StoreError::Corrupt("S3: a stand-in gated operation".into()),
                    (),
                );
            }
            record.push((*tag, *key, on_p, on_leaf));
            ctl.release(tag);
        }
        if ended {
            return;
        }
    }
}

/// S-STORE §15.1's `t_alloc_restart_progress`, no-free variant (card A-4a-C,
/// Work 8; §5.6 "Restart"; §5.3): no LPID free, `next_lpid` at a MapLeaf
/// boundary whose MapLeaf does not exist, the path resident and clean and
/// every MapLeaf evicted. A controller pauses T1 at `CreateReady` for that
/// MapLeaf and at every `LoadPublished`, and probes `P` and the leaf. Pass:
/// every probe answers `true` (no page read or created under the tree's
/// latches); `New`; T1's restarts number at most the cold MapLeafs of the
/// clean pages it changes, plus one. Mutant ALLOC-NEW-MAPLEAF-IN-PLACE.
#[test]
fn t_alloc_restart_progress_no_free() {
    let pool = Arc::new(store(4096, 68, FANOUT, 2).expect("a store").1);
    let xk = vec![0x02u8];
    let prunable = prunable(&xk).expect("the prunable versions");
    // The target 1 and an empty leaf 2 under MapLeaf 0 with pads 3 and 4;
    // the root 5 under MapLeaf 1, over them, with pads 6 and 7 beside it:
    // `next_lpid` is 8, a boundary, and MapLeaf 2 does not exist.
    let target = target_cells(30, &prunable).expect("the cells");
    let bound = first_key(&target).expect("the bound");
    let leaf = build(&pool, &leaf_shape(target)).expect("the target");
    let x = empty_leaf(&pool).expect("an empty leaf");
    for _ in 0..2 {
        drop(BTree::create(&pool).expect("a pad"));
    }
    let p = build_inner_over(&pool, &[(x, bound)], leaf).expect("the root");
    for _ in 0..2 {
        drop(BTree::create(&pool).expect("a pad"));
    }
    assert_eq!((leaf, p), (1, 5));
    assert_eq!(pool.lpid_stats().expect("stats").next_lpid, 8);
    evict_all(&pool).expect("everything evicted");
    reload(&pool, leaf).expect("the leaf reloaded");
    reload(&pool, p).expect("the root reloaded");
    evict_mapleafs(&pool).expect("every MapLeaf evicted");
    let ctl = Ctl::new();
    ctl.restart_budget(8);
    pool.set_hook(Some(ctl.pool_hook()));
    ctl.pause_each("load", |m| {
        matches!(m, Msg::Pool(HookPoint::LoadPublished, _, _))
    });
    ctl.pause_each("create", |m| {
        matches!(m, Msg::Pool(HookPoint::CreateReady, PageKey::MapLeaf(2), _))
    });
    let tree = BTree::at(&pool, p).with_hook(ctl.tree_hook());
    let new = new_cell(200).expect("the new cell");
    let (t1_out, record) = thread::scope(|s| {
        let t1 = ctl.spawn(s, "T1", || tree.insert(&new.key, &new.value, 30));
        let mut record = Vec::new();
        probe_script(&ctl, &pool, p, leaf, &mut record);
        ctl.release_all();
        let t1_out = t1.join();
        (t1_out, record)
    });
    assert!(
        !record.is_empty(),
        "T1 published no load and created no MapLeaf: {:?}",
        ctl.log()
    );
    assert!(
        record
            .iter()
            .all(|(_, _, on_p, on_leaf)| { matches!((on_p, on_leaf), (Ok(true), Ok(true))) }),
        "a probe found P or the leaf latched, or failed: {record:?}"
    );
    assert!(
        record.iter().any(|(tag, _, _, _)| *tag == "create"),
        "the restart's MapLeaf step created no MapLeaf: {record:?}"
    );
    let restarts = ctl.restarts();
    assert!(
        restarts.iter().all(|(_, mutated)| !mutated),
        "a restart followed a mutation: {restarts:?}"
    );
    // Two clean pages change, the leaf and `P`, under two MapLeafs; then
    // the allocation's own restart.
    assert_eq!(restarts.len(), 3, "the restarts: {restarts:?}");
    let causes: Vec<RestartCause> = restarts.iter().map(|(c, _)| *c).collect();
    assert_eq!(
        causes,
        vec![
            RestartCause::ColdMapLeaf(0),
            RestartCause::ColdMapLeaf(1),
            RestartCause::NeedMapLeaf(2)
        ]
    );
    let out = t1_out.expect("T1 did not panic");
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    tree.check().expect("the tree checks");
    assert!(
        tree.pages().expect("pages").contains(&8),
        "the split's page is LPID 8"
    );
    // Pads 3, 4, 6 and 7 are allocated and unreachable: counted as such.
    let mut trees: Vec<BTree<'_, TreeFile>> = vec![BTree::at(&pool, p)];
    trees.extend([3u64, 4, 6, 7].iter().map(|x| BTree::at(&pool, *x)));
    leak_check(&pool, &trees).expect("no leak");
}

/// S-STORE §15.1's `t_alloc_restart_progress`, dirty-MapLeaf variant (card
/// A-4a-C, Work 8; card S-MU; §5.6 "Restart": "A restart keeps these pins
/// with its reservation's"): the split's leaf and `P` are clean and
/// resident, their MapLeafs evicted; the MapLeaf of its LPID is resident and
/// pinned by §4.1's pin of a dirty page of the same tree off the insert's
/// path, so the hook cannot evict it. At each `RestartPinned` (the restart
/// has pinned what it needs; T1 holds no latch and no gate) a hook evicts
/// every MapLeaf no pin holds, at most three times. Pass: `New` after at most
/// two restarts, one for each MapLeaf found cold. Mutant
/// DIRTY-MAPLEAF-PIN-DROPPED (four restarts).
#[test]
fn t_alloc_restart_progress_dirty() {
    let pool = Arc::new(store(4096, 68, FANOUT, 1).expect("a store").1);
    let xk = vec![0x02u8];
    let prunable = prunable(&xk).expect("the prunable versions");
    // The target `B` is 1 (keys from 0x01 on); `A` is 2, the leaf of the
    // empty user key; pads 3 and 4 fill MapLeaf 0; the root `P` is 5 under
    // MapLeaf 1; pads 6, 7 and 8; `C` is 9 under MapLeaf 2, the leaf of the
    // user key 0x00, so `next_lpid` 10 lies under MapLeaf 2 with it.
    let target = target_cells(30, &prunable).expect("the cells");
    let b_bound = first_key(&target).expect("B's first key");
    let b = build(&pool, &leaf_shape(target)).expect("the target B");
    let a_cell = cell_of_cost(&[], 5, 60).expect("A's entry");
    let a = build(&pool, &leaf_shape(vec![a_cell])).expect("A");
    for _ in 0..2 {
        drop(BTree::create(&pool).expect("a pad"));
    }
    let p = BTree::create(&pool).expect("the root's page").root();
    for _ in 0..3 {
        drop(BTree::create(&pool).expect("a pad"));
    }
    let c_cell = cell_of_cost(&[0x00], 5, 60).expect("C's entry");
    let c = build(&pool, &leaf_shape(vec![c_cell])).expect("C");
    assert_eq!((a, b, p, c), (2, 1, 5, 9));
    let c_bound = entry::entry_key(&[0x00], 5);
    rewrite(&pool, p, |g| {
        page::init_body(g, PageKind::Inner)?;
        if !page::inner_rebuild(
            g,
            &[(PageId(a), c_bound.clone()), (PageId(c), b_bound.clone())],
            PageId(b),
        )? {
            return Err(invalid("the root's cells do not fit"));
        }
        Ok(())
    })
    .expect("the root rewritten");
    let next = pool.lpid_stats().expect("stats").next_lpid;
    assert_eq!((next, next / FANOUT), (10, 2));
    evict_all(&pool).expect("everything evicted");
    reload(&pool, b).expect("B reloaded");
    reload(&pool, p).expect("P reloaded");
    evict_out(&pool, mapleaf(0)).expect("MapLeaf 0 evicted");
    evict_out(&pool, mapleaf(1)).expect("MapLeaf 1 evicted");
    // `C`, off the insert's path, is dirtied by an insert that fits: its
    // §4.1 pin keeps MapLeaf 2, the next LPID's, resident.
    let tree = BTree::at(&pool, p);
    // ts 3: the entry sorts after C's bound (`C/5`) and before B's.
    let c_new = cell_of_cost(&[0x00], 3, 60).expect("C's new entry");
    assert!(
        matches!(tree.insert(&c_new.key, &c_new.value, 0), Ok(Inserted::New)),
        "the insert into C"
    );
    assert!(
        pool.frame_of(mapleaf(2)).expect("frame_of").is_some(),
        "the next LPID's MapLeaf is resident"
    );
    assert!(
        pool.frame_of(mapleaf(0)).expect("frame_of").is_none()
            && pool.frame_of(mapleaf(1)).expect("frame_of").is_none(),
        "B's and P's MapLeafs are evicted"
    );
    // The hook: at each `RestartPinned`, evict every MapLeaf no pin holds,
    // at most three times.
    let steer = Steer::new();
    steer.restart_budget(6);
    let rounds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let inner = steer.hook();
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let rounds = Arc::clone(&rounds);
        let errors = Arc::clone(&errors);
        Arc::new(move |event: &TreeEvent| {
            inner(event);
            if !matches!(event, TreeEvent::RestartPinned) {
                return;
            }
            let n = rounds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n >= 3 {
                return;
            }
            let out = (|| -> Result<(), StoreError> {
                let frames = pool.frames();
                for f in 0..frames {
                    let info = pool.frame_info(FrameId(f))?;
                    if info.state == FrameState::Resident
                        && matches!(info.key, Some(PageKey::MapLeaf(_)))
                        && info.pins == 0
                        && let Some(key) = info.key
                    {
                        evict_out(&pool, key)?;
                    }
                }
                Ok(())
            })();
            if let Err(e) = out {
                lock(&errors).push(format!("at restart {n}: {e:?}"));
            }
        })
    };
    let tree = BTree::at(&pool, p).with_hook(hook);
    let new = new_cell(200).expect("the new cell");
    let out = tree.insert(&new.key, &new.value, 30);
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert!(
        lock(&errors).is_empty(),
        "the hook's eviction failed: {:?}",
        lock(&errors)
    );
    let restarts = steer.restarts();
    assert!(
        restarts <= 2,
        "at most two restarts, one per cold MapLeaf: {restarts}"
    );
    assert_eq!(restarts, 2, "one restart for each MapLeaf found cold");
    let causes: Vec<RestartCause> = steer
        .log()
        .into_iter()
        .filter_map(|e| match e {
            TreeEvent::Restart {
                cause,
                mutated: false,
            } => Some(cause),
            _ => None,
        })
        .collect();
    assert_eq!(
        causes,
        vec![RestartCause::ColdMapLeaf(0), RestartCause::ColdMapLeaf(1)]
    );
    let stats = tree.check().expect("the tree checks");
    assert_eq!(stats.height, 2);
    assert!(
        tree.pages().expect("pages").contains(&next),
        "the split's page is LPID 10"
    );
    let mut trees: Vec<BTree<'_, TreeFile>> = vec![BTree::at(&pool, p)];
    trees.extend([3u64, 4, 6, 7, 8].iter().map(|x| BTree::at(&pool, *x)));
    leak_check(&pool, &trees).expect("no leak");
}

/// The entry key of the `i`-th insert of `t_height_bound`'s forms: one user
/// key of `K_MAX − 10` bytes, ts descending from `u64::MAX − 1`, so the entry
/// keys ascend and share all but their last 8 bytes.
fn tall_key(i: u64) -> Result<(Vec<u8>, Vec<u8>), StoreError> {
    let user = vec![0x41; page::k_max(4096) - 10];
    let value = live(&[0x42])?;
    Ok((entry::entry_key(&user, u64::MAX - 1 - i), value))
}

/// S-STORE §15.1's `t_height_bound`, form (a), full (card A-4a-C, Work 8;
/// §15 I-POOL-BOUND; §5.4: "An operation whose reservation includes a root
/// split of a tree of `H` levels raises 53200 before its first mutation ...
/// which poisons it"): at 4096 bytes, one caller, a store at the lowered
/// floor `h_min = 3` with 26 frames (`F_min(1)` at `H_min = 3`), so `H = 3`;
/// ascending inserts of `K_MAX`-byte keys sharing all but their last 8 bytes
/// with a one-byte live value, `w = 0`, until one fails. Pass: every
/// `RootSplit` has `height_after ≤ 3`; the failing insert returns
/// `HeightBound { depth: 4, bound: 3 }`, its `PlanReady` said `root_split:
/// true` at height 3, and no `FirstMutation` fired for it; the store is
/// poisoned and every later call returns `Stopped`; the file's write count
/// does not change after it. Mutant HEIGHT-SPLIT-UNCHECKED.
#[test]
fn t_height_bound() {
    let (file, pool) = store_at_floor(4096, 26, FANOUT, 1, 3).expect("a store at the floor");
    assert_eq!(f_min(1, 3), 26, "F_min(1) at H_min = 3");
    assert_eq!(height_for(26, 1, 3), 3, "H at 26 frames");
    assert_eq!(pool.height_bound(), 3);
    let steer = Steer::new();
    steer.restart_budget(1_000);
    let tree = BTree::create_with_hook(&pool, steer.hook()).expect("a tree");
    let mut inserted = 0u64;
    let mut failing: Option<(u64, StoreError, usize)> = None;
    for i in 0..2000u64 {
        let (key, value) = tall_key(i).expect("a key");
        let before = steer.log().len();
        let out = tree.insert(&key, &value, 0);
        match out {
            Ok(Inserted::New) => inserted += 1,
            Err(e) => {
                failing = Some((i, e, before));
                break;
            }
            other => panic!("insert {i}: {other:?}"),
        }
    }
    let (at, err, before) = failing.expect("an insert fails at H = 3");
    let log = steer.log();
    let mine = log.get(before..).unwrap_or(&[]).to_vec();
    assert!(
        matches!(err, StoreError::HeightBound { depth: 4, bound: 3 }),
        "the failing insert, number {at}: {err:?}"
    );
    let roots: Vec<u32> = log
        .iter()
        .filter_map(|e| match e {
            TreeEvent::RootSplit { height_after } => Some(*height_after),
            _ => None,
        })
        .collect();
    assert!(
        roots.iter().all(|h| *h <= 3),
        "a tree reached H + 1 levels: {roots:?}"
    );
    assert_eq!(roots.len(), 2, "two root splits take the tree to H = 3");
    // The plan fired before the check; the failure then released the gate
    // through `fail_stop`, which fires no `GateReleased`.
    assert_eq!(
        mine,
        vec![
            TreeEvent::GateAcquired,
            TreeEvent::PlanReady {
                new_pages: 4,
                root_split: true,
                height: 3
            },
        ],
        "the failing insert's events"
    );
    assert!(
        !mine.iter().any(|e| matches!(e, TreeEvent::FirstMutation)),
        "the failing insert mutated"
    );
    assert_eq!(
        pool.poison().class(),
        Some(Sqlstate::OutOfMemory),
        "53200 poisons a gated operation"
    );
    // Every later call returns it, and nothing more is written.
    let writes = file.writes();
    let later = tree.get(&tall_key(0).expect("a key").0);
    assert!(
        matches!(later, Err(StoreError::Stopped(Sqlstate::OutOfMemory))),
        "{later:?}"
    );
    assert!(
        matches!(
            tree.insert(&tall_key(at).expect("a key").0, &[0, 1], 0),
            Err(StoreError::Stopped(Sqlstate::OutOfMemory))
        ),
        "a later insert"
    );
    assert_eq!(file.writes(), writes, "a write after the mark");
    assert!(at >= 3, "the fixture's size: {inserted} inserts");
}

/// S-STORE §15.1's `t_height_bound`, form (b), on S3 and S5 (card A-4a-C,
/// Work 8; §5.4: "A descent that would pin a page at depth `H + 1` stops with
/// 53200 before that pin, which a client read returns to its caller and which
/// poisons a gated operation"): a store of (a)'s shape at the smallest pool
/// whose `H` is 4 at `h_min = 3` (30 frames); inserts as in (a) until the
/// tree has 4 levels; a second tree of two levels (S5); then
/// `lower_height_bound_for_tests(3)` (S3). Pass: a `get` of an entry of the
/// tall tree returns `HeightBound { depth: 4, bound: 3 }` and poisons
/// nothing (a `get` of the second tree succeeds after it); then an insert
/// into the tall tree returns `HeightBound` and poisons the store. Mutant
/// HEIGHT-DESCENT-UNCHECKED.
#[test]
fn t_height_bound_lowered() {
    let (_file, pool) = store_at_floor(4096, 30, FANOUT, 1, 3).expect("a store at the floor");
    assert_eq!(height_for(30, 1, 3), 4, "H at 30 frames");
    assert_eq!(pool.height_bound(), 4);
    let tall = BTree::create(&pool).expect("the tall tree");
    let mut inserted = 0u64;
    let mut last: Option<(Vec<u8>, Vec<u8>)> = None;
    for i in 0..2000u64 {
        let (key, value) = tall_key(i).expect("a key");
        assert!(
            matches!(tall.insert(&key, &value, 0), Ok(Inserted::New)),
            "insert {i}"
        );
        inserted += 1;
        last = Some((key, value));
        if tall.check().expect("checks").height == 4 {
            break;
        }
    }
    assert_eq!(tall.check().expect("checks").height, 4, "four levels");
    assert!(inserted >= 12, "the fixture's size: {inserted} inserts");
    // A second tree with two levels (S5): a leaf holds eleven of these
    // cells, so the twelfth splits its root.
    let second = BTree::create(&pool).expect("the second tree");
    let mut second_inserts = 0u64;
    loop {
        let (key, value) = tall_key(second_inserts).expect("a key");
        assert!(matches!(second.insert(&key, &value, 0), Ok(Inserted::New)));
        second_inserts += 1;
        if second.check().expect("checks").height == 2 {
            break;
        }
        assert!(second_inserts < 64, "the second tree stays one leaf");
    }
    assert_eq!(
        second_inserts, 12,
        "the inserts that split the second tree's root"
    );
    let (some_key, some_value) = last.expect("an entry of the tall tree");
    assert_eq!(
        tall.get(&some_key).expect("a get"),
        Some(some_value.clone())
    );
    // S3: the bound lowered, as an open with the smaller pool sets it.
    pool.lower_height_bound_for_tests(3)
        .expect("the bound lowered");
    assert_eq!(pool.height_bound(), 3);
    let got = tall.get(&some_key).expect_err("a read of the tall tree");
    assert!(
        matches!(got, StoreError::HeightBound { depth: 4, bound: 3 }),
        "{got:?}"
    );
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's 53200 poisons nothing"
    );
    let (key, value) = tall_key(0).expect("a key");
    assert_eq!(
        second.get(&key).expect("a get of the second tree"),
        Some(value),
        "the second tree reads after it"
    );
    let (key, _value) = tall_key(inserted).expect("a key");
    let err = tall
        .insert(&key, &[0, 1], 0)
        .expect_err("an insert into the tall tree");
    assert!(
        matches!(err, StoreError::HeightBound { depth: 4, bound: 3 }),
        "{err:?}"
    );
    assert_eq!(
        pool.poison().class(),
        Some(Sqlstate::OutOfMemory),
        "the gated operation's 53200 poisons"
    );
}

/// What the controller of `reader_holds_its_parent_against_a_split`
/// recorded, in the order it saw it.
#[derive(Debug)]
struct ReaderRecord {
    /// T2's arrival at `LatchTaking(B)`.
    arrived: Option<Seen>,
    /// The probe of `P` while T2 was held there.
    on_p: Option<Result<bool, String>>,
    /// Every event the controller took after it started T1, when it waited
    /// for T1's end; nothing when it did not.
    events: Vec<Seen>,
}

/// A reader holds its parent while it latches its child, so a split cannot
/// move the entry it reads (card A-4a-C's rework, for A-4a-B-F2; S-STORE
/// §6.2: "Readers use shared latches, top-down. They hold the parent while
/// they latch the child"; §6.1: "Every key below child `i` lies in
/// `[sep(i−1), sep(i))`"; card A-4a-B's mutant G03,
/// READER-PARENT-EARLY-RELEASE): a root `P` over an empty leaf and a full
/// leaf `B` of four maximum cells. T2 reads `B`'s third entry and is paused
/// at `LatchTaking(B)`, just before it latches `B`: it holds `P` shared and a
/// pin on `B`, and no latch on `B`. The controller probes `P` there, then
/// starts T1, whose insert splits `B` and moves that entry to the new page.
/// Pass: the probe finds `P` latched, since the reader holds its parent;
/// released, T2 answers the entry's value and T1 answers `New`. If the probe
/// found `P` free, the parent went before the child was latched: nothing
/// then holds T1, and the controller waits for T1's end before it releases
/// T2, so that the record shows what the reader answers, an entry moved
/// under a pin it holds. The controller records, releases, joins, and only
/// then does the test assert. Mutant G03.
#[test]
fn reader_holds_its_parent_against_a_split() {
    // Three callers: T1, T2 and the controller.
    let pool = Arc::new(store(4096, 128, FANOUT, 3).expect("a store").1);
    let k_len = page::k_max(4096) - 10;
    let key_of = |last: u8| {
        let mut key = vec![0xFF];
        key.extend(vec![0x01; k_len - 2]);
        key.push(last);
        key
    };
    let cells: Vec<Cell> = (1..=4u8)
        .map(|i| cell_of_cost(&key_of(i), 5, U / 4))
        .collect::<Result<_, _>>()
        .expect("B's cells");
    // B's third entry: the split at two cells moves it to the new page.
    let (key, value) = {
        let third = cells.get(2).expect("B's third cell");
        (third.key.clone(), third.value.clone())
    };
    let new = cell_of_cost(&key_of(5), 7, U / 4).expect("the new cell");
    let bound = first_key(&cells).expect("B's first key");
    let b = build(&pool, &leaf_shape(cells)).expect("B");
    let a = empty_leaf(&pool).expect("A");
    let p = build_inner_over(&pool, &[(a, bound)], b).expect("P");
    let ctl = Ctl::new();
    pool.set_hook(Some(ctl.pool_hook()));
    ctl.pause_when(
        "child",
        move |m| matches!(m, Msg::Pool(HookPoint::LatchTaking, k, _) if *k == lpid(b)),
    );
    let tree = BTree::at(&pool, p).with_hook(ctl.tree_hook());
    let (t1_out, t2_out, record) = thread::scope(|s| {
        let t2 = ctl.spawn(s, "T2", || tree.get(&key));
        // 1. T2 is about to latch B: it holds P shared and a pin on B.
        let mut record = ReaderRecord {
            arrived: Some(ctl.next()),
            on_p: None,
            events: Vec::new(),
        };
        record.on_p = Some(probe_page(&pool, p).map_err(|e| format!("{e:?}")));
        // 2. T1's insert splits B and moves the entry T2 reads.
        let t1 = ctl.spawn(s, "T1", || tree.insert(&new.key, &new.value, 0));
        if record.on_p.as_ref() == Some(&Ok(true)) {
            // The reader let its parent go: nothing holds T1. Let T1 end,
            // that the record show what T2 then answers; the test fails on
            // the probe.
            loop {
                let seen = ctl.next();
                let ended = matches!(seen, Seen::Done("T1") | Seen::Disconnected);
                record.events.push(seen);
                if ended {
                    break;
                }
            }
        }
        ctl.release("child");
        let t2_out = t2.join();
        let t1_out = t1.join();
        (t1_out, t2_out, record)
    });
    assert!(
        matches!(
            &record.arrived,
            Some(Seen::Arrived("child", Msg::Pool(HookPoint::LatchTaking, k, _))) if *k == lpid(b)
        ),
        "T2 did not pause just before it latches B: {:?}",
        record.arrived
    );
    assert_eq!(
        record.on_p,
        Some(Ok(false)),
        "the reader holds P while it is about to latch B; T1's events {:?}",
        record.events
    );
    let got = t2_out.expect("T2 did not panic");
    assert!(
        matches!(&got, Ok(found) if *found == Some(value.clone())),
        "the reader's answer: {:?}",
        got.map_err(said)
    );
    assert!(
        matches!(t1_out.expect("T1 did not panic"), Ok(Inserted::New)),
        "T1's insert"
    );
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    let stats = tree.check().expect("the tree checks");
    assert_eq!(stats.height, 2, "the leaf split under P");
    assert_eq!(walk(&tree, 16).expect("the walk").len(), 5, "five entries");
    assert_eq!(tree.root(), p, "the root LPID is unchanged");
    leak_check(&pool, &[tree]).expect("no leak");
}

/// S-STORE §5.3's cold page on the writer's side (card A-4a-C's rework, the
/// optional A-4a-C-F2 (a); §5.3: "An operation that needs a non-resident page
/// releases its latches, pins the page (loading it), and restarts from the
/// root"; §5.4's path term: the cold pin lasts "which its retry's descent
/// reaches or releases"; §5.6 "Restart": "keeping no pin but the page it
/// found cold"; the writer's twin of `reader_restarts_on_cold_child`): a
/// height-2 tree whose full target leaf `B` is evicted, with its root `P`
/// and every MapLeaf the insert needs resident. T1 inserts a cell `B`
/// cannot take, so it splits. Pass: one restart, `ColdPage(B)`, not mutated;
/// at the load T1 publishes, `P` is free, since T1 holds no latch there; at
/// `RestartPinned`, `B` cannot be evicted, since the restart's pin holds it;
/// at `B`'s first `Unpinned`, `B` is latched, since the retry's descent
/// holds it while the kept pin goes; `New`; the tree checks. Mutants (the
/// gate's sweep): COLD-PAGE-PIN-UNDER-LATCH (G03: a load under the
/// latches), COLDPAGE-NOT-KEPT (G42: `B` evicted, a second restart),
/// PASSED-NEVER and W4-PASSED-OFF (G05, G53: `B`'s first `Unpinned` finds
/// it free). It cannot reach the depth arm of `Op::passed`, since the
/// descent latches the cold page itself:
/// `writer_drops_the_cold_pin_its_descent_passes` does. The `Unpinned` pause
/// is one shot: the controller's own probe of `B` lowers a pin on it too.
#[test]
fn writer_restarts_on_cold_child() {
    // Two callers: T1 and the controller.
    let pool = Arc::new(store(4096, 68, FANOUT, 2).expect("a store").1);
    let p = small_tree(&pool).expect("the tree");
    // The target `B` is 1, the empty leaf 2, `P` 3; a pad at 4 makes MapLeaf
    // 1, so `next_lpid` 5 lies under a MapLeaf that exists.
    drop(BTree::create(&pool).expect("a pad"));
    let b = 1u64;
    let next = pool.lpid_stats().expect("stats").next_lpid;
    assert_eq!((next, next / FANOUT), (5, 1));
    evict_all(&pool).expect("everything evicted");
    reload(&pool, p).expect("P reloaded");
    drop(pin(&pool, mapleaf(1), &Hold::nothing()).expect("the next LPID's MapLeaf resident"));
    assert!(
        pool.frame_of(lpid(b)).expect("frame_of").is_none(),
        "B is cold"
    );
    let ctl = Ctl::new();
    ctl.restart_budget(4);
    pool.set_hook(Some(ctl.pool_hook()));
    ctl.pause_each(
        "load",
        move |m| matches!(m, Msg::Pool(HookPoint::LoadPublished, k, _) if *k == lpid(b)),
    );
    ctl.pause_when(
        "unpin",
        move |m| matches!(m, Msg::Pool(HookPoint::Unpinned, k, _) if *k == lpid(b)),
    );
    // At each `RestartPinned` (T1 holds no latch and no gate): can `B` be
    // evicted? Not while the restart's pin holds it.
    let kept: Arc<Mutex<Vec<Result<bool, String>>>> = Arc::new(Mutex::new(Vec::new()));
    let inner = ctl.tree_hook();
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let kept = Arc::clone(&kept);
        Arc::new(move |event: &TreeEvent| {
            if matches!(event, TreeEvent::RestartPinned) {
                lock(&kept).push(evicted(&pool, lpid(b)).map_err(|e| format!("{e:?}")));
            }
            inner(event);
        })
    };
    let tree = BTree::at(&pool, p).with_hook(hook);
    let new = new_cell(200).expect("the new cell");
    let (t1_out, record) = thread::scope(|s| {
        let t1 = ctl.spawn(s, "T1", || tree.insert(&new.key, &new.value, 30));
        let mut record: Vec<(&'static str, Result<bool, String>)> = Vec::new();
        loop {
            let seen = ctl.next();
            let ended = matches!(seen, Seen::Done("T1") | Seen::Disconnected);
            if let Seen::Arrived(tag, _) = &seen {
                // At "load" T1 publishes `B`'s load: probe `P`. At "unpin" T1
                // lowered a pin on `B`: probe `B`.
                let probed = match *tag {
                    "load" => probe_page(&pool, p),
                    _ => probe_page(&pool, b),
                }
                .map_err(|e| format!("{e:?}"));
                if *tag == "load" && matches!(probed, Ok(false)) {
                    // A page is read under the tree's latches: end every wait
                    // (§9.2) and let the test fail on its record.
                    let _ = pool.fail_stop(
                        StoreError::Corrupt("S3: a stand-in gated operation".into()),
                        (),
                    );
                }
                record.push((*tag, probed));
                ctl.release(tag);
            }
            if ended {
                break;
            }
        }
        ctl.release_all();
        let t1_out = t1.join();
        (t1_out, record)
    });
    assert_eq!(
        record,
        vec![("load", Ok(true)), ("unpin", Ok(false))],
        "at B's load P is free, since T1 holds no latch; at B's first Unpinned B is latched, since the descent holds it"
    );
    assert_eq!(
        lock(&kept).clone(),
        vec![Ok(false)],
        "at RestartPinned the restart's pin holds B"
    );
    let restarts = ctl.restarts();
    assert!(
        restarts.iter().all(|(_, mutated)| !mutated),
        "a restart followed a mutation: {restarts:?}"
    );
    let causes: Vec<RestartCause> = restarts.iter().map(|(c, _)| *c).collect();
    assert_eq!(
        causes,
        vec![RestartCause::ColdPage(lpid(b))],
        "one restart, for the cold child"
    );
    let out = t1_out.expect("T1 did not panic");
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    let stats = tree.check().expect("the tree checks");
    assert_eq!(stats.height, 2);
    assert!(
        tree.pages().expect("pages").contains(&next),
        "the split's page is LPID {next}"
    );
    // The pad 4 and the empty leaf's spare 2 are allocated: 2 is reached.
    // Pad 4 is allocated and unreachable: counted as such.
    leak_check(&pool, &[tree, BTree::at(&pool, 4)]).expect("no leak");
}

/// The kept cold pin goes once the retry's descent has passed its page (card
/// A-4a-C's rework, the optional A-4a-C-F2 (a); §5.4's path term: the cold
/// page's pin lasts until the retry's descent "reaches or releases" it; the
/// depth arm of [`Op::passed`], which `writer_restarts_on_cold_child` cannot
/// reach: there the descent latches the cold page itself): the fixture of
/// that test, and a tree hook that, at the restart's `RestartPinned` (the
/// thread holds the cold pin, no latch and no gate), splits `B` from the same
/// thread with an insert of its own. The retry's descent then routes past
/// `B`, to the new page `N` that now holds its key's range. Pass: one
/// restart, `ColdPage(B)`; the nested insert answers `New`; at the insert's
/// `FirstMutation`, the first moment the descent is over, no pin is left on
/// `B`, since it went when the descent latched `N`, a page at the cold
/// page's depth; `New`; the tree checks. Mutants (the gate's sweep):
/// PASSED-DEPTH-LT (G48: the pin is kept for a page at the same depth), with
/// PASSED-NEVER and W4-PASSED-OFF (G05, G53).
#[test]
fn writer_drops_the_cold_pin_its_descent_passes() {
    let pool = Arc::new(store(4096, 68, FANOUT, 2).expect("a store").1);
    let p = small_tree(&pool).expect("the tree");
    drop(BTree::create(&pool).expect("a pad"));
    let b = 1u64;
    evict_all(&pool).expect("everything evicted");
    reload(&pool, p).expect("P reloaded");
    drop(pin(&pool, mapleaf(1), &Hold::nothing()).expect("the next LPID's MapLeaf resident"));
    assert!(
        pool.frame_of(lpid(b)).expect("frame_of").is_none(),
        "B is cold"
    );
    // The nested insert's cell sorts after B's own cells and before the
    // insert's key, so the split sends that key's range to the new page.
    let nested = cell_of_cost(&[0x03; 20], 7, 200).expect("the nested insert's cell");
    let new = new_cell(200).expect("the new cell");
    let steer = Steer::new();
    steer.restart_budget(4);
    let nested_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let nested_out: Arc<Mutex<Option<Result<(), String>>>> = Arc::new(Mutex::new(None));
    let pins: Arc<Mutex<Vec<Result<u64, String>>>> = Arc::new(Mutex::new(Vec::new()));
    let inner = steer.hook();
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let once = Arc::clone(&nested_once);
        let out = Arc::clone(&nested_out);
        let pins = Arc::clone(&pins);
        let nested = Cell {
            key: nested.key.clone(),
            value: nested.value.clone(),
        };
        Arc::new(move |event: &TreeEvent| {
            match event {
                TreeEvent::RestartPinned
                    if !once.swap(true, std::sync::atomic::Ordering::SeqCst) =>
                {
                    // A handle without the hook: the nested insert's own events
                    // do not reach it.
                    *lock(&out) = Some(
                        BTree::at(&pool, p)
                            .insert(&nested.key, &nested.value, 0)
                            .map(|_| ())
                            .map_err(|e| format!("{e:?}")),
                    );
                }
                TreeEvent::FirstMutation => {
                    lock(&pins).push(pins_on(&pool, lpid(b)).map_err(|e| format!("{e:?}")));
                }
                _ => {}
            }
            // Every event reaches the `Steer`'s log too.
            inner(event);
        })
    };
    let tree = BTree::at(&pool, p).with_hook(hook);
    let out = tree.insert(&new.key, &new.value, 30);
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert_eq!(
        lock(&nested_out).clone(),
        Some(Ok(())),
        "the nested insert that splits B"
    );
    assert_eq!(
        lock(&pins).clone(),
        vec![Ok(0)],
        "at the insert's FirstMutation B has no pin: the descent passed it"
    );
    let restarts = steer.restarts();
    let causes: Vec<RestartCause> = steer
        .log()
        .into_iter()
        .filter_map(|e| match e {
            TreeEvent::Restart {
                cause,
                mutated: false,
            } => Some(cause),
            _ => None,
        })
        .collect();
    assert_eq!(causes, vec![RestartCause::ColdPage(lpid(b))]);
    assert_eq!(restarts, 1, "one restart");
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    let stats = tree.check().expect("the tree checks");
    assert_eq!(stats.height, 2);
    let got = walk(&tree, 32).expect("the walk");
    assert_eq!(
        got.len(),
        9,
        "B's seven cells, the nested insert's and the new one"
    );
    assert!(
        got.iter()
            .any(|(k, v)| *k == nested.key && *v == nested.value),
        "the nested insert's entry"
    );
    assert!(
        got.iter().any(|(k, v)| *k == new.key && *v == new.value),
        "the insert's entry"
    );
    assert_eq!(tree.pages().expect("pages").len(), 4, "A, B, N and P");
    // Pad 4 is allocated and unreachable: counted as such.
    leak_check(&pool, &[tree, BTree::at(&pool, 4)]).expect("no leak");
}
