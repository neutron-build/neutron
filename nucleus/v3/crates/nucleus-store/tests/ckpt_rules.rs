//! The checkpoint's rules one by one (card A-7c-A): what a malformed meta or
//! page 0 meets (§2.2, §9.2), a creation's parameters (§2.3), `gc_w` (§10.5),
//! what is read under the gate (§13 step 0), checkpoints asked for at once, and
//! a slot that is superseded while step 6 already waits to free it (§4.4).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ckpt_support;
mod wb_support;

use std::collections::BTreeSet;
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};

use ckpt_support::disk::{Crash, Keep, LogEnv, Note, Op};
use ckpt_support::judge;
use ckpt_support::work::{Ckpt, FANOUT, OPTIONS, SEG, Work, oracle};
use ckpt_support::{Idle, in_parallel, lock, meta_0};
use nucleus_env::EnvError;
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::buf::{Hold, ImageMapRoot, PageKey, Pool, SlotUse};
use nucleus_store::ckpt::{
    Checkpointer, CkptHook, CkptPoint, CreateOptions, PAGE_FILE, create, create_for_tests,
};
use nucleus_store::entry::{Tag, encode_value, entry_key};
use nucleus_store::map::MapGeometry;
use nucleus_store::meta::{Meta, Ref};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::{first_touch, s2_read_image};
use wb_support::drive::{evict_if_resident, s3_new_page};
use wb_support::file::WbFile;
use wb_support::{H_MIN_TEST, min_f, pin, wb_pool};

fn quiet() -> Arc<dyn Fn(Note) + Send + Sync> {
    Arc::new(|_| {})
}

fn store() -> (LogEnv, Arc<Work<LogEnv>>, Ckpt<LogEnv>) {
    let env = LogEnv::new(None);
    let (work, ckpt) = Work::create(&env, quiet()).unwrap();
    (env, work, ckpt)
}

/// The writes to a meta's four places since `from`.
fn meta_writes(env: &LogEnv, from: usize) -> usize {
    env.ops()[from..]
        .iter()
        .filter(|o| matches!(o, Op::Write(1, 4096 | 8192 | 1_048_576 | 1_052_672, _)))
        .count()
}

/// `t_meta_copies`, the write form: a meta that would not read back, or whose
/// ranges do not hold, is an engine bug: XX000, and neither place is written.
#[test]
fn malformed_meta_is_not_written() {
    type Forge = fn(&mut Meta);
    let forgeries: [(&str, Forge); 7] = [
        ("map_level 0", |m| m.map_level = 0),
        ("page_size 12288", |m| m.identity.page_size = 12_288),
        ("another epoch", |m| m.epoch += 1),
        ("ts_ckpt_hi below T", |m| m.ts_ckpt_hi = m.t - 1),
        ("a start past the end", |m| {
            m.wal_start_lsn = m.wal_ckpt_end + 1
        }),
        ("an end past durable_end", |m| m.wal_ckpt_end += 1000),
        ("gc_w above T", |m| m.gc_w = m.t + 1),
    ];
    for (what, forge) in forgeries {
        let (env, work, ckpt) = store();
        work.commit(false).unwrap();
        assert!(work.apply().unwrap());
        assert_eq!(ckpt.checkpoint().unwrap(), 2);
        ckpt.set_hook(Some(Arc::new(move |at, m| {
            if at == CkptPoint::ImageSynced {
                forge(m);
            }
        })));
        let from = env.ops().len();
        let e = ckpt.checkpoint().expect_err(what);
        assert_eq!(e.sqlstate(), Sqlstate::InternalError, "{what}: {e:?}");
        assert_eq!(meta_writes(&env, from), 0, "{what}");
        assert!(work.pool.poison().check().is_err(), "{what}");
        assert!(
            matches!(ckpt.checkpoint(), Err(StoreError::Stopped(_))),
            "{what}: a later checkpoint"
        );
    }
}

/// `t_wal_seg_size`, creation, and the write form of page 0: what a file cannot
/// have is refused before anything is written.
#[test]
fn creation_refuses() {
    let real = CreateOptions {
        wal_seg_size: 8 << 20,
        ..OPTIONS
    };
    let cases = [
        (
            CreateOptions {
                wal_seg_size: (8 << 20) - 1,
                ..real
            },
            Sqlstate::InvalidParameterValue,
        ),
        (
            CreateOptions {
                wal_seg_size: 212,
                ..real
            },
            Sqlstate::InvalidParameterValue,
        ),
        (
            CreateOptions {
                page_size: 12_288,
                ..real
            },
            Sqlstate::InvalidParameterValue,
        ),
        (
            CreateOptions {
                page_size: 2048,
                ..real
            },
            Sqlstate::InvalidParameterValue,
        ),
        (CreateOptions { frames: 33, ..real }, Sqlstate::OutOfMemory),
    ];
    for (opts, state) in cases {
        let env = LogEnv::new(None);
        let e = create::<_, StdPrimitives>(&env, &opts).err().unwrap();
        assert_eq!(e.sqlstate(), state, "{opts:?}: {e:?}");
        assert_eq!(env.calls(), 0, "{opts:?}");
    }
    // The floor itself is a size, and a file at the full fanout opens.
    let env = LogEnv::new(None);
    let made = create::<_, StdPrimitives>(&env, &real).unwrap();
    let mut crash = Crash::default();
    env.ops().iter().for_each(|o| crash.step(o));
    let files = crash.files(Keep::None);
    let (meta, _) = judge::select(&files).unwrap();
    assert_eq!(meta, made.meta);
    judge::image(&files, &meta, 254).unwrap();
    judge::commits(&files, &meta).unwrap();
    // §12.1's floor holds under the lowered one.
    let small = CreateOptions {
        wal_seg_size: 211,
        ..OPTIONS
    };
    let env = LogEnv::new(None);
    let e = create_for_tests::<_, StdPrimitives>(&env, &small, FANOUT, None)
        .err()
        .unwrap();
    assert_eq!(e.sqlstate(), Sqlstate::InvalidParameterValue);
    assert_eq!(env.calls(), 0);
    // A page 0 forged behind the parameters' check.
    let env = LogEnv::new(None);
    let e = create_for_tests::<_, StdPrimitives>(&env, &OPTIONS, FANOUT, Some(12_288))
        .err()
        .unwrap();
    assert_eq!(e.sqlstate(), Sqlstate::InternalError, "{e:?}");
    assert!(!env.ops().iter().any(|o| matches!(o, Op::Write(..))));
    // A file that is there is left as it is.
    let env = LogEnv::new(None);
    create_for_tests::<_, StdPrimitives>(&env, &OPTIONS, FANOUT, None).unwrap();
    let before = env.ops();
    let e = create_for_tests::<_, StdPrimitives>(&env, &OPTIONS, FANOUT, None)
        .err()
        .unwrap();
    assert!(
        matches!(&e, StoreError::Env(EnvError::AlreadyExists { path }) if path == PAGE_FILE),
        "{e:?}"
    );
    assert!(env.ops()[before.len()..].iter().all(|o| !o.acts()));
}

/// I-GCW: the meta records the greatest watermark an operation used in its
/// epoch or before; one above `T` is never written.
#[test]
fn gc_w_is_recorded() {
    let (env, work, ckpt) = store();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let to = Arc::clone(&seen);
    ckpt.set_hook(Some(Arc::new(move |at, m| {
        if at == CkptPoint::MetaSynced {
            lock(&to).push(m.gc_w);
        }
    })));
    let raise = |w: u64| work.pool.gate_shared().unwrap().raise_gc_w(w).unwrap();
    for _ in 0..4 {
        work.commit(false).unwrap();
        work.apply().unwrap();
    }
    ckpt.checkpoint().unwrap();
    // An insert's page-local prune at w = 2 (§10.3): of versions 1 and 2 the
    // older one goes once their leaf is full. Nothing else raises it.
    let tree = BTree::at(&work.pool, work.root);
    let value = encode_value(Tag::Live, &[0; 600]).unwrap();
    for ts in [1, 2] {
        tree.insert(&entry_key(b"x", ts), &value, 0).unwrap();
    }
    let mut ts = 1000;
    while tree.get(&entry_key(b"x", 1)).unwrap().is_some() {
        ts += 1;
        assert!(ts < 1100, "no prune");
        tree.insert(&entry_key(b"x", ts), &value, 2).unwrap();
    }
    ckpt.checkpoint().unwrap();
    raise(3);
    ckpt.checkpoint().unwrap();
    raise(4);
    raise(3);
    ckpt.checkpoint().unwrap();
    ckpt.checkpoint().unwrap();
    assert_eq!(*lock(&seen), [0, 2, 3, 4, 4]);
    raise(5);
    let from = env.ops().len();
    let e = ckpt.checkpoint().unwrap_err();
    assert_eq!(e.sqlstate(), Sqlstate::InternalError, "{e:?}");
    assert!(e.to_string().contains("gc_w"), "{e}");
    assert_eq!(meta_writes(&env, from), 0);
    // A new store's first checkpoint, a boot's or not: an engine bug too, since
    // an open refuses every meta that could bring such a floor (§10.5).
    let (env, work, ckpt) = store();
    work.pool.gate_shared().unwrap().raise_gc_w(1).unwrap();
    let from = env.ops().len();
    let e = ckpt.checkpoint().unwrap_err();
    assert_eq!(e.sqlstate(), Sqlstate::InternalError, "{e:?}");
    assert!(e.to_string().contains("gc_w"), "{e}");
    assert_eq!(meta_writes(&env, from), 0);
}

/// §13 step 0: `T` and the WAL's cut are read with the gate held exclusively;
/// so a flip waits for a running gated operation, which then lies whole in the
/// image.
#[test]
fn cut_under_the_gate() {
    let (_, work, ckpt) = store();
    let asked = Arc::new(Mutex::new(0));
    let (to, pool) = (Arc::clone(&asked), Arc::clone(&work.pool));
    *lock(&work.side.under_gate) = Some(Box::new(move || {
        assert!(
            pool.gate_try_shared().unwrap().is_none(),
            "the gate is not held"
        );
        *lock(&to) += 1;
    }));
    ckpt.checkpoint().unwrap();
    assert_eq!(*lock(&asked), 2);
}

/// Checkpoints asked for at once run one after another, beside commits; one with
/// nothing to write is a checkpoint too.
#[test]
fn asked_for_at_once() {
    // The commits' thread, and the one of the three whose checkpoint runs.
    let env = LogEnv::new(None);
    let (work, ckpt) = Work::create_for(&env, 2, quiet()).unwrap();
    let ids: Mutex<Vec<u64>> = Mutex::default();
    std::thread::scope(|s| {
        for _ in 0..3 {
            s.spawn(|| {
                for _ in 0..4 {
                    lock(&ids).push(ckpt.checkpoint().unwrap());
                }
            });
        }
        s.spawn(|| {
            for _ in 0..40 {
                work.commit(false).unwrap();
                work.apply().unwrap();
            }
        });
    });
    let mut ids = ids.into_inner().unwrap();
    ids.sort_unstable();
    assert_eq!(ids, (2..=13).collect::<Vec<_>>());
    for k in 14..17 {
        assert_eq!(ckpt.checkpoint().unwrap(), k);
        let mut crash = Crash::default();
        env.ops().iter().for_each(|o| crash.step(o));
        let files = crash.files(Keep::None);
        let m = judge::both_copies(&files, k).unwrap();
        let image = judge::image(&files, &m, FANOUT).unwrap();
        assert_eq!((m.t, image.tree), (40, oracle(40).pop().unwrap()));
        assert_eq!(m.wal_seg(), SEG);
    }
}

/// §13 step 6: what it makes pending is exactly what image `k−1` names and image
/// `k` does not, and what was pending becomes free; with pages that are written
/// back after every flip, and with pages that stay in their frames and change
/// again after every flip (S-PHI C6).
#[test]
fn step_6_hands_over_exactly() {
    for evicting in [true, false] {
        let (env, work, ckpt) = store();
        // The slots of the last two images, and those pending since the last
        // step 6; what is wrong, and how much was handed over.
        type Seen = (Vec<BTreeSet<u64>>, BTreeSet<u64>, Vec<String>, usize);
        let seen: Arc<Mutex<Seen>> = Arc::default();
        let (to, by) = (Arc::clone(&seen), Arc::clone(&work));
        let disk = env.clone();
        ckpt.set_hook(Some(Arc::new(move |at, m| match at {
            CkptPoint::Flipped | CkptPoint::MapWritten => {
                by.commit(false).unwrap();
                by.apply().unwrap();
                if evicting {
                    by.evict(1).unwrap();
                }
            }
            CkptPoint::MetaSynced => {
                let mut crash = Crash::default();
                disk.ops().iter().for_each(|o| crash.step(o));
                let image = judge::image(&crash.files(Keep::All), m, FANOUT).unwrap();
                lock(&to).0.push(image.slots);
            }
            CkptPoint::SlotsReleased => {
                let mut seen = lock(&to);
                let (images, last, wrong, handed) = &mut *seen;
                let [.., before, now] = &images[..] else {
                    return;
                };
                let want: BTreeSet<u64> = before.difference(now).copied().collect();
                for s in 3..m.slot_count {
                    let is = by.pool.slot_use(s).unwrap();
                    if (is == SlotUse::Pending) != want.contains(&s) {
                        wrong.push(format!("image {}, slot {s}: {is:?}", m.ckpt_id));
                    }
                    if last.contains(&s) && is != SlotUse::Free {
                        wrong.push(format!("image {}, slot {s} stays {is:?}", m.ckpt_id));
                    }
                }
                *handed += want.len();
                *last = want;
            }
            _ => {}
        })));
        for _ in 0..8 {
            for _ in 0..3 {
                work.commit(false).unwrap();
                work.apply().unwrap();
            }
            ckpt.checkpoint().unwrap();
        }
        let seen = lock(&seen);
        assert!(seen.2.is_empty(), "evicting: {evicting}: {:#?}", seen.2);
        assert!(seen.3 >= 40, "{} slots handed over", seen.3);
    }
}

trait Seg {
    fn wal_seg(&self) -> u32;
}
impl Seg for Meta {
    fn wal_seg(&self) -> u32 {
        self.identity.wal_seg_size
    }
}

/// How old the home is that a free supersedes late.
#[derive(Debug, Clone, Copy)]
enum Home {
    /// The page changed in the epoch that closes: image `k−1` names its home,
    /// image `k` another one. Step 6 of `k` makes it pending.
    LastOnly,
    /// The page did not change: images `k−1` and `k` name its home.
    Both,
    /// The page changed and was evicted in the epoch that closes: image `k`
    /// alone names its home.
    NewOnly,
    /// The page was evicted in the epoch that closes and changed again in it: no
    /// image names its home, which is in doubt once it is superseded.
    None,
}

/// The points at which a hook may run beside step 1 to 6, in order; the last is
/// after the checkpoint.
const POINTS: [CkptPoint; 10] = [
    CkptPoint::Flipped,
    CkptPoint::WalSynced,
    CkptPoint::DataWritten,
    CkptPoint::MapWritten,
    CkptPoint::ImageWritten,
    CkptPoint::ImageSynced,
    CkptPoint::MetaWritten,
    CkptPoint::MetaSynced,
    CkptPoint::SlotsReleased,
    CkptPoint::Done,
];

/// One case: page `x`, whose home is as `home` says, is freed in the epoch after
/// flip `k`: its entry is set at `POINTS[set]` and its old home superseded at
/// `POINTS[late]`. The home's slot must be freed exactly once, and not while
/// one of the last two images names it.
fn late_supersede(home: Home, set: usize, late: usize) -> Result<bool, String> {
    let (file, pool) = wb_pool::<StdPrimitives>(min_f(1), FANOUT, 300, 1, H_MIN_TEST)?;
    let pool = Arc::new(pool);
    let geom = MapGeometry::with_fanout(4096, FANOUT).unwrap();
    let ckpt: Checkpointer<WbFile, Idle> = Checkpointer::new(Arc::clone(&pool), Idle, &meta_0(), 0);
    let p: &Pool<WbFile> = &pool;
    let touch = |x: u64, m: u8| {
        let leaf = pin(p, PageKey::MapLeaf(x / FANOUT), &Hold::nothing()).unwrap();
        first_touch(p, PageKey::Lpid(x), m).unwrap();
        drop(leaf);
    };
    let evict = |x: u64| {
        evict_if_resident(p, PageKey::Lpid(x)).unwrap();
    };
    let new = |m: u8| s3_new_page(p, m).map(|(x, _)| x).unwrap();
    let (stay, x) = (new(1), new(2));
    // The images' slots, as they are built.
    let images: Arc<Mutex<Vec<BTreeSet<u64>>>> = Arc::default();
    let look = {
        let (images, file) = (Arc::clone(&images), Arc::clone(&file));
        move |m: &Meta| {
            let root = ImageMapRoot {
                image: m.epoch,
                root: m.map_root,
                level: m.map_level,
            };
            let read = s2_read_image(&file, root, &geom).unwrap();
            lock(&images).push(read.slots);
        }
    };
    let watch: CkptHook = {
        let look = look.clone();
        Arc::new(move |at, m| {
            if at == CkptPoint::ImageSynced {
                look(m);
            }
        })
    };
    ckpt.set_hook(Some(Arc::clone(&watch)));
    ckpt.checkpoint().unwrap();
    // The page made ready for checkpoint 2.
    match home {
        Home::LastOnly => touch(x, 3),
        Home::Both => {}
        Home::NewOnly => {
            touch(x, 3);
            evict(x);
        }
        Home::None => {
            touch(x, 3);
            evict(x);
            touch(x, 4);
        }
    }
    touch(stay, 6);
    let slot = Mutex::new(0);
    let mut pending = false;
    std::thread::scope(|s| {
        let (go, wait) = channel::<()>();
        let (done, seen) = channel::<()>();
        let slot = &slot;
        // The operation that frees `x`, in its own thread: half at one signal,
        // half at the next.
        s.spawn(move || {
            wait.recv().unwrap();
            let g = p.gate_shared().unwrap();
            let leaf = pin(p, PageKey::MapLeaf(x / FANOUT), &Hold::gated(&g)).unwrap();
            let page = pin(p, PageKey::Lpid(x), &Hold::gated(&g)).unwrap();
            let mut guard = page.latch_exclusive().unwrap();
            // The flip's content is the image's still (§5.6).
            guard.write_guard(g.epoch()).unwrap();
            let old = p.set_entry(x, Ref::NULL, &g).unwrap();
            guard.mark_freed().unwrap();
            drop(guard);
            *lock(slot) = old.slot;
            done.send(()).unwrap();
            wait.recv().unwrap();
            p.supersede(old, &g).unwrap();
            p.release_lpid(x).unwrap();
            drop(page);
            drop(leaf);
            drop(g);
            done.send(()).unwrap();
        });
        let talk = Mutex::new((go, seen));
        let look = look.clone();
        ckpt.set_hook(Some(Arc::new(move |at, m| {
            if at == CkptPoint::ImageSynced {
                look(m);
            }
            let i = POINTS.iter().position(|p| *p == at);
            for step in [set, late] {
                if i == Some(step) {
                    let t = lock(&talk);
                    t.0.send(()).unwrap();
                    t.1.recv().unwrap();
                }
            }
        })));
        ckpt.checkpoint().map_err(|e| format!("{e:?}"))?;
        pending = p.slot_use(*lock(slot)).unwrap() == SlotUse::Pending;
        Ok::<(), String>(())
    })?;
    let slot = *lock(&slot);
    ckpt.set_hook(Some(watch));
    // The home's slot from here on: used or pending while an image of the last
    // two names it, then free, and free for good once nothing takes it.
    let mut freed = 0;
    let mut was_free = p.slot_use(slot).unwrap() == SlotUse::Free;
    freed += usize::from(was_free);
    for round in 0..4 {
        let named = lock(&images)
            .iter()
            .rev()
            .take(2)
            .any(|i| i.contains(&slot));
        let free = p.slot_use(slot).unwrap() == SlotUse::Free;
        if named && free {
            return Err(format!(
                "round {round}: slot {slot} is free and an image names it"
            ));
        }
        ckpt.checkpoint()
            .map_err(|e| format!("round {round}: {e:?}"))?;
        let free = p.slot_use(slot).unwrap() == SlotUse::Free;
        freed += usize::from(free && !was_free);
        was_free = free;
    }
    // Nothing leaks: what is used is what the last image names, the fixed and
    // reserved slots apart, and the FreeSet pages.
    if freed == 0 {
        return Err(format!("slot {slot} is never freed"));
    }
    Ok(pending)
}

/// §4.4: a slot superseded while it is pending, at every pair of points.
#[test]
fn superseded_while_pending() {
    let mut cases = Vec::new();
    for home in [Home::LastOnly, Home::Both, Home::NewOnly, Home::None] {
        for set in 0..POINTS.len() {
            for late in set + 1..POINTS.len() {
                cases.push((home, set, late));
            }
        }
    }
    let got = in_parallel(cases.len(), |i| {
        let (home, set, late) = cases[i];
        late_supersede(home, set, late)
            .map_err(|e| format!("{home:?}, {:?} to {:?}: {e}", POINTS[set], POINTS[late]))
    });
    let wrong: Vec<&String> = got.iter().filter_map(|g| g.as_ref().err()).collect();
    let pending = got.iter().filter(|g| matches!(g, Ok(true))).count();
    println!(
        "{} cases, {pending} with the slot pending after, {} wrong",
        got.len(),
        wrong.len()
    );
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(8)]);
    assert!(pending >= 15, "the window was hit {pending} times");
}
