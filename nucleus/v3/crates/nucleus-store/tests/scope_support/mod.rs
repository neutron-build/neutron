//! The latch-scope tracker (card A-4c-B; S-STORE §5.3, §15 I-LATCH's
//! `t_latch_scope`): what each thread holds, fed by the pool's probe
//! ([`Pool::set_probe`]) on the acting thread, and the rules checked at each
//! point. It is written from §5.3's sentences and from nothing in the store.
//! It adds no scheduling point: its state is under a `std` mutex that no task
//! holds across one.
//!
//! The rules, each named at the start of its violation's text:
//! - **scope:** at a storage call's return the thread holds no latch, no page
//!   being loaded, and no pin and no reserved frame but the ones its test says
//!   ([`Tracker::returned`], [`Tracker::returned_with`]; the frames are card
//!   A-4c-B-F2's: §5.4 counts a reservation's pages for one gated operation).
//! - **yield:** at a yield it holds no latch and no page being loaded
//!   ("a storage call never yields ... while it holds a latch, nor while it
//!   holds a page being loaded"). Finished pins and reserved frames are
//!   allowed there: a restarted allocation keeps the ones §5.4 counts.
//! - **recursive:** no blocking request for a frame it already holds.
//! - **tree:** no blocking request for one tree's page under another's, but for
//!   a tree's under the directory's, once a test has named the directory
//!   ([`Tracker::directory`]): "directory pages only by a directory change, then
//!   one tree's pages" (§5.3 "Order"; card A-7b-C).
//! - **order:** a blocking request ranks after every latch held: a tree's
//!   pages by depth, then left to right; then map pages, a MapInner before a
//!   MapLeaf, MapLeafs by index. A page made by a running operation has no
//!   rank yet and is passed, as is a frame that has no page yet.
//! - **map:** no MapInner's latch is requested under a MapLeaf's or another
//!   MapInner's (§4.1: "releases the page's latch before it latches the
//!   parent"), nor a MapLeaf's home left to be set under its own latch.
//! - **wait:** no wait for a load or for an unpin while it holds a page being
//!   loaded or a map latch (§5.3: map latches' "holders wait for no frame or
//!   load"), none for the gate under any latch.
//! - **gate** (card SCALE-3A; §5.6 "Acquisition"): a thread that holds the gate
//!   does not take it again, and gives it back only after the last latch it
//!   took under it; a latch it held before, as an evictor holds its victim's
//!   before it tries the gate, may stay. At a storage call's return it holds
//!   no gate (the rule *scope*).
//!
//! A try is never judged as a request (§5.3's `try_latch` exception), and what
//! it granted is held like any other latch.

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use nucleus_store::StoreError;
use nucleus_store::buf::{FrameId, Hold, Hook, HookPoint, PageKey, Pool};
use nucleus_store::sync::Primitives;

use super::btree_wb_support::{Cells, cells_in, pin};
use super::wb_support::WbFile;

/// Where a tree page lies: its tree's root, its depth, its place in its level.
type Place = (u64, u32, u32);

/// What one thread holds.
#[derive(Debug, Default)]
struct Held {
    latches: Vec<(PageKey, FrameId)>,
    inners: u32,
    loading: Vec<(PageKey, FrameId)>,
    pins: Vec<PageKey>,
    /// The frames of the reservations it made and that have not ended.
    reserved: Vec<FrameId>,
    /// The gate, if it holds it: the frames it had latched, and the MapInners,
    /// when it was granted.
    gate: Option<(Vec<FrameId>, u32)>,
}

#[derive(Default)]
struct State {
    places: BTreeMap<u64, Place>,
    /// The directory's root, once named.
    directory: Option<u64>,
    threads: HashMap<usize, Held>,
    violations: Vec<String>,
}

/// The tracker, shared by its test and the pool's probe.
#[derive(Clone)]
pub struct Tracker {
    tag: fn() -> usize,
    state: Arc<Mutex<State>>,
}

impl Tracker {
    /// A tracker that knows a thread by what `tag` answers on it.
    pub fn new(tag: fn() -> usize) -> Self {
        Self {
            tag,
            state: Arc::default(),
        }
    }

    fn with<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        f(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Learns where every page of the trees at `roots` lies now. Call it while
    /// no operation runs; it forgets what it knew.
    pub fn learn<P: Primitives>(
        &self,
        pool: &Pool<WbFile, P>,
        roots: &[u64],
    ) -> Result<(), StoreError> {
        let mut places = BTreeMap::new();
        for &root in roots {
            let mut level = vec![root];
            let mut depth = 1;
            while !level.is_empty() {
                let mut below = Vec::new();
                for (at, &x) in (0u32..).zip(&level) {
                    places.insert(x, (root, depth, at));
                    let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
                    if let Cells::Inner(list, right) = cells_in(&p.latch_shared()?)? {
                        below.extend(list.into_iter().map(|(child, _)| child));
                        below.push(right);
                    }
                }
                level = below;
                depth += 1;
            }
        }
        self.with(|s| s.places = places);
        Ok(())
    }

    /// `root` is the directory's: the rule *tree* lets a tree's page follow one
    /// of its pages.
    pub fn directory(&self, root: u64) {
        self.with(|s| s.directory = Some(root));
    }

    /// The probe to install with [`Pool::set_probe`].
    pub fn probe(&self) -> Hook {
        let me = self.clone();
        Arc::new(move |point, key, frame| me.see(point, key, frame))
    }

    /// The calling thread yields.
    pub fn yields(&self) {
        let tag = (self.tag)();
        self.with(|s| {
            let State {
                threads,
                violations,
                ..
            } = s;
            let held = threads.entry(tag).or_default();
            if !held.latches.is_empty() || held.inners > 0 || !held.loading.is_empty() {
                violations.push(format!("yield: thread {tag} yields holding {held:?}"));
            }
        });
    }

    /// A storage call of the calling thread has returned; it still holds
    /// `pins` pins, which the test took itself, and no reserved frame.
    pub fn returned(&self, pins: usize) {
        self.returned_with(pins, 0);
    }

    /// [`Tracker::returned`] on a thread whose test also reserved `frames`
    /// frames itself.
    pub fn returned_with(&self, pins: usize, frames: usize) {
        let tag = (self.tag)();
        self.with(|s| {
            let State {
                threads,
                violations,
                ..
            } = s;
            let held = threads.entry(tag).or_default();
            if !held.latches.is_empty()
                || held.inners > 0
                || !held.loading.is_empty()
                || held.gate.is_some()
                || held.pins.len() != pins
                || held.reserved.len() != frames
            {
                violations.push(format!(
                    "scope: thread {tag}'s call returned holding {held:?}, where {pins} pins and \
                     {frames} frames are its own"
                ));
            }
        });
    }

    /// `Err` with the first violation, if any.
    pub fn check(&self) -> Result<(), String> {
        self.with(|s| match s.violations.first() {
            None => Ok(()),
            Some(first) => Err(format!("{first} ({} in all)", s.violations.len())),
        })
    }

    fn see(&self, point: HookPoint, key: PageKey, frame: FrameId) {
        use HookPoint as At;
        let tag = (self.tag)();
        self.with(|s| {
            let State {
                places,
                directory,
                threads,
                violations,
            } = s;
            let held = threads.entry(tag).or_default();
            let mut broken = |rule: &str, held: &Held| {
                violations.push(format!(
                    "{rule}: thread {tag} at {point:?} for {key:?} in {frame:?} holds {held:?}"
                ));
            };
            let map_leaf = |held: &Held| {
                held.latches
                    .iter()
                    .any(|(k, _)| matches!(k, PageKey::MapLeaf(_)))
            };
            match point {
                // A creation reuses a freed page's LPID, not its place.
                At::CreateReady | At::FreedClaimed => {
                    if let PageKey::Lpid(x) = key {
                        places.remove(&x);
                    }
                    // The frame it latched without a key holds this page now.
                    for latch in &mut held.latches {
                        if latch.1 == frame {
                            latch.0 = key;
                        }
                    }
                }
                At::LatchBlocking => {
                    if held.latches.iter().any(|&(_, f)| f == frame) {
                        broken("recursive", held);
                    }
                    // LPID 0 names no page: a frame no other thread can reach
                    // yet, which a creation latches before it has a key.
                    if held.inners > 0 && matches!(key, PageKey::Lpid(1..)) {
                        broken("order", held);
                    }
                    for (above, _) in &held.latches {
                        match judged(places, *directory, *above, key) {
                            Ok(()) => {}
                            Err(rule) => broken(rule, held),
                        }
                    }
                }
                At::LatchGranted => held.latches.push((key, frame)),
                At::LatchReleased => {
                    forget(&mut held.latches, |&(_, f)| f == frame);
                    if let Some((before, _)) = &mut held.gate {
                        before.retain(|&f| f != frame);
                    }
                }
                At::MapLatching if held.inners > 0 || map_leaf(held) => broken("map", held),
                At::MapLatched => held.inners += 1,
                At::MapUnlatched => {
                    held.inners = held.inners.saturating_sub(1);
                    if let Some((_, before)) = &mut held.gate {
                        *before = held.inners.min(*before);
                    }
                }
                At::MapLeafRefSetting if held.latches.iter().any(|&(_, f)| f == frame) => {
                    broken("map", held);
                }
                At::LoadPublished => held.loading.push((key, frame)),
                At::LoadEnded => forget(&mut held.loading, |&(_, f)| f == frame),
                At::LoadWaiting
                    if held.inners > 0 || map_leaf(held) || !held.loading.is_empty() =>
                {
                    broken("wait", held);
                }
                At::UnpinWait if held.inners > 0 || map_leaf(held) || !held.loading.is_empty() => {
                    broken("wait", held);
                }
                At::GateSharedBlocking | At::GateExclusiveWaiting
                    if !held.latches.is_empty() || held.inners > 0 =>
                {
                    broken("wait", held);
                }
                At::GateSharedBlocking | At::GateExclusiveWaiting if held.gate.is_some() => {
                    broken("gate", held);
                }
                At::GateGranted => {
                    if held.gate.is_some() {
                        broken("gate", held);
                    }
                    let before = held.latches.iter().map(|&(_, f)| f).collect();
                    held.gate = Some((before, held.inners));
                }
                At::GateReleased => {
                    if let Some((before, inners)) = &held.gate
                        && (held.inners > *inners
                            || held.latches.iter().any(|(_, f)| !before.contains(f)))
                    {
                        broken("gate", held);
                    }
                    held.gate = None;
                }
                At::Pinned => held.pins.push(key),
                At::Unpinned => forget(&mut held.pins, |&k| k == key),
                At::FrameReserved => held.reserved.push(frame),
                At::FrameUnreserved => forget(&mut held.reserved, |&f| f == frame),
                _ => {}
            }
        });
    }
}

/// Drops the last entry `is` answers true for.
fn forget<T>(list: &mut Vec<T>, is: impl Fn(&T) -> bool) {
    if let Some(at) = list.iter().rposition(is) {
        list.remove(at);
    }
}

/// Whether a thread that holds `above` may block on `key`: the rule it breaks.
fn judged(
    places: &BTreeMap<u64, Place>,
    directory: Option<u64>,
    above: PageKey,
    key: PageKey,
) -> Result<(), &'static str> {
    match (above, key) {
        (PageKey::Lpid(a), PageKey::Lpid(b)) => match (places.get(&a), places.get(&b)) {
            (Some(a), Some(b)) if a.0 != b.0 && directory == Some(a.0) => Ok(()),
            (Some(a), Some(b)) if a.0 != b.0 => Err("tree"),
            (Some(a), Some(b)) if a >= b => Err("order"),
            _ => Ok(()),
        },
        (PageKey::Lpid(_), PageKey::MapLeaf(_)) => Ok(()),
        (PageKey::MapLeaf(_), PageKey::Lpid(_)) => Err("order"),
        (PageKey::MapLeaf(a), PageKey::MapLeaf(b)) if a >= b => Err("order"),
        (PageKey::MapLeaf(_), PageKey::MapLeaf(_)) => Ok(()),
    }
}
