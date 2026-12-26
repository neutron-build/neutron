//! The tree directory, the root table and CreateTree (S-STORE §6.8; card
//! A-7b-B), one thread at a time but for a wait: the shape and bytes of what
//! CreateTree makes, its restarts, an id that exists, the height bound, the
//! images of checkpoints between CreateTrees, and what the open refuses. The
//! races are `dir_race.rs`'s.
//!
//! Mutants: CREATE-TREE-SPLIT, CREATE-ROOT-APART, DIR-MAPLEAF-UNPINNED,
//! DIR-MAPLEAF-LEAF-ONLY,
//! CREATE-AGAIN-REWRITES, CREATE-REVIVES-DROPPING, NAME-BEFORE-ROOT,
//! NAME-AFTER-RELEASE, ROOT-NOT-LAST, DIR-HEIGHT-UNCHECKED,
//! TABLE-DIFFERENCE-IGNORED, OPEN-SKIPS-DROPPING, OPEN-ROOT-UNCHECKED,
//! OPEN-DIR-PAGE-ROOT, CREATION-ROOT-OTHER, OPEN-DIR-ROOT-UNCHECKED, KIND-ANY, STATE-ANY,
//! FIND-FIRST-SHARD,
//! ID-LITTLE-ENDIAN, DIR-WALK-NO-RULES, OPEN-UNCHARGED, OPEN-MARKS.

mod btree_support;
mod btree_wb_support;
mod dir_support;
mod wb_support;

use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;

use btree_support::f_min;
use btree_wb_support::{
    Ctl, Msg, Seen, Tag, evict_everything, evict_out, fresh_page, invalid, pin, rewrite, spawn,
    store_at_floor, tag,
};
use dir_support::{BASE, FANOUT, Model, Start, agrees, directory, entry, filler, image, leaf_full};
use nucleus_env::MemEnv;
use nucleus_store::StoreError;
use nucleus_store::btree::{
    Created, Directory, RestartCause, RootName, TreeEvent, TreeKind, TreeState,
};
use nucleus_store::buf::{Hold, ImageSlot, PageKey, Pool};
use nucleus_store::ckpt::{CreateOptions, MIN_CREATED_WAL_SEG_SIZE, create};
use nucleus_store::page::{self, PageKind};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::WbFile;
use wb_support::drive::{s1_flip, s3_release};

type Res = Result<(), StoreError>;
type StdPool = Pool<WbFile, StdPrimitives>;
type Log = Arc<Mutex<Vec<TreeEvent>>>;

/// A store of 200 frames for two threads.
fn store() -> Result<(Arc<WbFile>, StdPool), StoreError> {
    store_at_floor(200.max(f_min(2, 3)), FANOUT, 2, 3)
}

/// `dir` with a hook that logs every event.
fn logged(dir: Directory) -> (Directory, Log) {
    let log = Log::default();
    let to = Arc::clone(&log);
    let hook = move |e: &TreeEvent| {
        to.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(e.clone())
    };
    (dir.with_hook(Arc::new(hook)), log)
}

/// The events logged since the last call.
fn taken(log: &Log) -> Vec<TreeEvent> {
    std::mem::take(&mut *log.lock().unwrap_or_else(PoisonError::into_inner))
}

/// Make tree `id` and put what the table then says into `model`.
fn make(pool: &StdPool, dir: &Directory, model: &mut Model, id: u64, kind: TreeKind) -> Res {
    if dir.create_tree(pool, id, kind)? != Created::New {
        return Err(invalid(&format!("tree {id} was there")));
    }
    let name = dir.tree(id)?.and_then(|t| t.name());
    let name = name.ok_or_else(|| invalid("a tree just made has no name"))?;
    if (name.kind, name.state) != (kind, TreeState::Live) || model.insert(id, name).is_some() {
        return Err(invalid(&format!("tree {id} is {name:?}")));
    }
    Ok(())
}

/// A sequence of distinct ids in no order.
fn scattered(n: u64) -> impl Iterator<Item = u64> {
    (1..=n).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
}

/// §6.8 against a map: random and ascending ids, leaf splits, evictions of
/// everything, and at each step the table, the pages and an open agree, the
/// LPIDs in use are exact and `dir_root` stays. A handle taken early keeps
/// answering for its own tree.
#[test]
fn directory_model() {
    let run = |ids: Vec<u64>| -> Res {
        let (_file, pool) = store()?;
        let (dir, mut model) = directory(&pool, Start::Empty)?;
        let root = dir.root();
        let first = ids.first().copied().unwrap_or_default();
        let kinds = [TreeKind::System, TreeKind::Relation, TreeKind::Index];
        let mut early = None;
        for (i, (id, kind)) in ids.iter().zip(kinds.iter().cycle()).enumerate() {
            make(&pool, &dir, &mut model, *id, *kind)?;
            if i % 90 == 7 {
                early = early.or(dir.tree(first)?);
                agrees(&pool, &dir, &model)?;
                evict_everything(&pool)?;
                agrees(&pool, &dir, &model)?;
            }
        }
        agrees(&pool, &dir, &model)?;
        let early = early.ok_or_else(|| invalid("no handle was taken"))?;
        assert_eq!(
            (early.id(), early.name()),
            (first, model.get(&first).copied())
        );
        assert_eq!(dir.root(), root);
        assert!(dir.tree(0)?.is_none());
        Ok(())
    };
    let n = 2 * leaf_full().unwrap() as u64 + 20;
    run(scattered(n).collect()).unwrap();
    run((1..=n).collect()).unwrap();
}

#[test]
fn an_empty_directory_opens() {
    let (_file, pool) = store().unwrap();
    let (dir, model) = directory(&pool, Start::Empty).unwrap();
    evict_everything(&pool).unwrap();
    agrees(&pool, &dir, &model).unwrap();
}

/// The meta of a file just created names its directory (S-STORE §2.3): it opens
/// empty by the meta's `dir_root`, takes a tree, and opens with that tree.
#[test]
fn a_created_file_names_its_directory() {
    let opts = CreateOptions {
        page_size: 4096,
        wal_seg_size: MIN_CREATED_WAL_SEG_SIZE,
        creation_uuid: [7; 16],
        frames: 200.max(f_min(2, nucleus_store::buf::H_MIN)),
        callers: 2,
    };
    let made = create::<_, StdPrimitives>(&MemEnv::new(7), &opts).unwrap();
    let open = || Directory::open(&made.pool, made.meta.dir_root, &mut || Ok(()));
    let dir = open().unwrap();
    assert_eq!(dir.trees().unwrap(), []);
    let new = dir.create_tree(&made.pool, 7, TreeKind::System).unwrap();
    assert_eq!(new, Created::New);
    let trees = dir.trees().unwrap();
    assert_eq!((trees.len(), trees[0].0), (1, 7));
    assert_eq!(open().unwrap().trees().unwrap(), trees);
}

/// One allocation takes the tree's root with the split's pages; the name is
/// there only after the root is made and while root and directory leaf are
/// latched; no restart in between. For no split, a leaf root's split and an
/// inner root's.
#[test]
fn create_tree_makes_root_entry_and_name() {
    struct World {
        pool: StdPool,
        dir: OnceLock<Directory>,
        seen: Mutex<Vec<(&'static str, Option<RootName>, bool)>>,
    }
    let run = |start: Start, pages: usize| -> Res {
        let id = BASE + 11;
        let (_file, pool) = store()?;
        let (dir, mut model) = directory(&pool, start)?;
        let w = Arc::new(World {
            pool,
            dir: OnceLock::new(),
            seen: Mutex::default(),
        });
        let lpids = Arc::new(Mutex::new(Vec::new()));
        let (in_hook, took) = (Arc::clone(&w), Arc::clone(&lpids));
        let dir = dir.with_hook(Arc::new(move |e: &TreeEvent| {
            let w = &in_hook;
            let at = match e {
                TreeEvent::Allocated { lpids } => {
                    took.lock().unwrap().push(lpids.clone());
                    "allocated"
                }
                TreeEvent::TreeNamed { .. } => "named",
                TreeEvent::GateReleased { mutated: true } => "released",
                _ => return,
            };
            let Some(dir) = w.dir.get() else { return };
            let name = dir.tree(id).unwrap().and_then(|t| t.name());
            let root = name.map_or(dir.root(), |n| n.root);
            let p = pin(&w.pool, PageKey::Lpid(root), &Hold::nothing()).unwrap();
            let free = p.try_latch_shared().unwrap().is_some();
            w.seen.lock().unwrap().push((at, name, free));
        }));
        let _ = w.dir.set(dir);
        let dir = w.dir.get().ok_or_else(|| invalid("no directory"))?;
        make(&w.pool, dir, &mut model, id, TreeKind::Index)?;
        let name = model.get(&id).copied();
        let lpids = lpids.lock().unwrap().clone();
        assert_eq!(lpids.len(), 1, "{start:?}: allocations");
        assert_eq!(lpids[0].len(), pages, "{start:?}");
        assert_eq!(lpids[0].last().copied(), name.map(|n| n.root));
        assert_eq!(
            *w.seen.lock().unwrap(),
            [
                ("allocated", None, false),
                ("named", name, false),
                ("released", name, true)
            ],
            "{start:?}"
        );
        agrees(&w.pool, dir, &model)
    };
    run(Start::Empty, 1).unwrap();
    run(Start::FullLeaf, 3).unwrap();
    run(Start::FullRoot, 4).unwrap();
}

/// §6.8: "if the id already exists, nothing happens", for a live and a
/// dropping entry and whatever kind is asked for: nothing is allocated and no
/// page changes.
#[test]
fn create_tree_again_changes_nothing() {
    let (_file, pool) = store().unwrap();
    let (dir, mut model) = directory(&pool, Start::Empty).unwrap();
    make(&pool, &dir, &mut model, 7, TreeKind::Relation).unwrap();
    make(&pool, &dir, &mut model, 8, TreeKind::Relation).unwrap();
    // Tree 8 as a drop's mark leaves it (card A-7b-C), read by an open.
    let mut dying = model[&8];
    dying.state = TreeState::Dropping;
    model.insert(8, dying);
    rewrite(&pool, dir.root(), |g| {
        page::leaf_remove(g, 1)?;
        page::leaf_insert(g, 1, &8u64.to_be_bytes(), &entry(dying.root, 2, 2)).map(|_| ())
    })
    .unwrap();
    let (dir, log) = logged(Directory::open(&pool, dir.root(), &mut || Ok(())).unwrap());
    evict_everything(&pool).unwrap();
    for id in [7, 8] {
        let again = dir.create_tree(&pool, id, TreeKind::Index).unwrap();
        assert_eq!(again, Created::Exists);
        let events = taken(&log);
        assert_eq!(
            events.last(),
            Some(&TreeEvent::GateReleased { mutated: false })
        );
        let changes =
            |e: &TreeEvent| matches!(e, TreeEvent::FirstMutation | TreeEvent::BeforeAlloc { .. });
        assert!(!events.iter().any(changes), "{events:?}");
    }
    agrees(&pool, &dir, &model).unwrap();
}

/// §6.8, §5.6: each thing CreateTree may miss restarts it before its one
/// allocation: the directory's root and leaf, the MapLeaf of each page it will
/// dirty, the leaf's and, where the split goes up, the root's, the MapLeaf of the LPIDs it will take, a frame.
#[test]
fn create_tree_restarts_before_its_allocation() {
    type Prepare = fn(&StdPool, &Directory, u64) -> Result<PageKey, StoreError>;
    /// Let clean pages stay and the directory leaf's MapLeaf go.
    fn no_dirty_mapleaf(pool: &StdPool, _: &Directory, leaf: u64) -> Result<PageKey, StoreError> {
        evict_everything(pool)?;
        drop(pin(pool, PageKey::Lpid(leaf), &Hold::nothing())?);
        let gone = PageKey::MapLeaf(leaf / FANOUT);
        if pool.frame_of(gone)?.is_some() {
            evict_out(pool, gone)?;
        }
        Ok(gone)
    }
    /// Leave the root and the leaf with its MapLeaf, and let the root's go.
    fn no_root_mapleaf(pool: &StdPool, dir: &Directory, leaf: u64) -> Result<PageKey, StoreError> {
        evict_everything(pool)?;
        let (stays, gone) = (leaf / FANOUT, dir.root() / FANOUT);
        assert_ne!(stays, gone, "one MapLeaf for both");
        for page in [dir.root(), leaf] {
            drop(pin(pool, PageKey::Lpid(page), &Hold::nothing())?);
        }
        evict_out(pool, PageKey::MapLeaf(gone))?;
        for there in [
            PageKey::Lpid(dir.root()),
            PageKey::Lpid(leaf),
            PageKey::MapLeaf(stays),
        ] {
            assert!(pool.frame_of(there)?.is_some(), "{there:?} is not resident");
        }
        Ok(PageKey::MapLeaf(gone))
    }
    let cold: [(&str, Start, Prepare); 4] = [
        ("root", Start::FullRoot, |pool, dir, _| {
            evict_everything(pool)?;
            Ok(PageKey::Lpid(dir.root()))
        }),
        ("leaf", Start::FullRoot, |pool, _, leaf| {
            evict_out(pool, PageKey::Lpid(leaf))?;
            Ok(PageKey::Lpid(leaf))
        }),
        ("the leaf's MapLeaf", Start::FullLeaf, no_dirty_mapleaf),
        ("the root's MapLeaf", Start::FullRoot, no_root_mapleaf),
    ];
    let judge = |what: &str, log: &Log, want: &dyn Fn(&RestartCause) -> bool| {
        let events = taken(log);
        let mut hit = false;
        for e in &events {
            if let TreeEvent::Restart { cause, mutated } = e {
                assert!(!mutated, "{what}: {events:?}");
                hit |= want(cause);
            }
        }
        assert!(hit, "{what}: {events:?}");
        let is = |e: &&TreeEvent| matches!(e, TreeEvent::Allocated { .. });
        assert_eq!(events.iter().filter(is).count(), 1, "{what}: {events:?}");
    };
    for (what, start, prepare) in cold {
        let run = || -> Res {
            let (_file, pool) = store()?;
            let (dir, mut model) = directory(&pool, start)?;
            let (dir, log) = logged(dir);
            // The full leaf is the first page `directory` made.
            let key = prepare(&pool, &dir, 1)?;
            make(&pool, &dir, &mut model, BASE + 11, TreeKind::Index)?;
            judge(what, &log, &|c| match key {
                PageKey::MapLeaf(i) => *c == RestartCause::ColdMapLeaf(i),
                page => *c == RestartCause::ColdPage(page),
            });
            agrees(&pool, &dir, &model)
        };
        run().unwrap();
    }
    // The MapLeaf of the next LPID is not made: LPIDs 0 to 3 are used up.
    let run = || -> Res {
        let (_file, pool) = store()?;
        let (dir, mut model) = directory(&pool, Start::Empty)?;
        let (dir, log) = logged(dir);
        make(&pool, &dir, &mut model, 1, TreeKind::Index)?;
        make(&pool, &dir, &mut model, 2, TreeKind::Index)?;
        taken(&log);
        make(&pool, &dir, &mut model, 3, TreeKind::Index)?;
        judge("a new MapLeaf", &log, &|c| {
            *c == RestartCause::NeedMapLeaf(1)
        });
        agrees(&pool, &dir, &model)
    };
    run().unwrap();
}

/// The same for a frame: the controller holds every free frame until the
/// restart asks for one.
#[test]
fn create_tree_restarts_for_a_frame() {
    let run = || -> Res {
        let (_file, pool) = store()?;
        let (dir, mut model) = directory(&pool, Start::FullRoot)?;
        evict_everything(&pool)?;
        // The directory's path and its MapLeafs stay resident and pinned.
        let mut pins = Vec::new();
        for x in [dir.root(), 1] {
            for key in [PageKey::Lpid(x), PageKey::MapLeaf(x / FANOUT)] {
                pins.push(pin(&pool, key, &Hold::nothing())?);
            }
        }
        let mut frames = Vec::new();
        while let Some(f) = pool.try_reserve_with(&Hold::nothing())? {
            frames.push(f);
        }
        let ctl = Ctl::<Tag>::new(tag).map_err(|e| invalid(&e))?;
        ctl.pause_when("frame", |m| {
            matches!(
                m,
                Msg::Tree {
                    event: TreeEvent::Restart { mutated: false, .. },
                    ..
                }
            )
        })
        .map_err(|e| invalid(&e))?;
        let dir = dir.with_hook(ctl.tree_hook());
        let made = thread::scope(|s| {
            let a = spawn(s, &ctl, Tag::A, || {
                dir.create_tree(&pool, BASE + 11, TreeKind::Index)
            });
            let first = ctl.next_event();
            frames.clear();
            pins.clear();
            let _ = ctl.release_all();
            (first, a.join())
        });
        let (first, made) = made;
        assert!(
            matches!(
                first,
                Ok(Seen::Arrived(
                    _,
                    Msg::Tree {
                        event: TreeEvent::Restart {
                            cause: RestartCause::NoFrame,
                            ..
                        },
                        ..
                    }
                ))
            ),
            "{first:?}"
        );
        assert_eq!(made.map_err(|_| invalid("a panic"))??, Created::New);
        let name = dir.tree(BASE + 11)?.and_then(|t| t.name());
        model.extend(name.map(|n| (BASE + 11, n)));
        agrees(&pool, &dir, &model)
    };
    run().unwrap();
}

/// Every image holds the trees made before its flip, each with its root, and
/// nothing of a later one (I-LINK-ATOMIC): CreateTrees before the flip,
/// between the flip and the data phase, and between the two phases, over six
/// checkpoints with step 6, from an empty directory and from ones whose next
/// entry splits the leaf root or the inner root on either side of a flip.
#[test]
fn t_create_tree_images() {
    let run = |start: Start, split_after: bool, evict: bool| -> Res {
        let (file, pool) = store()?;
        let (dir, mut model) = directory(&pool, start)?;
        let mut ids = (0..).map(|i| BASE + 1000 * (i % 7) + i);
        let mut some = |model: &mut Model, n: usize| -> Res {
            for id in ids.by_ref().filter(|id| !filler(*id)).take(n) {
                make(&pool, &dir, model, id, TreeKind::Relation)?;
            }
            Ok(())
        };
        for k in 1..=6u32 {
            if k > 1 || !split_after {
                some(&mut model, 9)?;
            }
            if evict {
                evict_everything(&pool)?;
            }
            let want: Vec<(u64, Vec<u8>)> = model
                .iter()
                .map(|(id, n)| (*id, entry(n.root, n.kind as u8, n.state as u8)))
                .collect();
            s1_flip(&pool)?;
            some(&mut model, 9)?;
            pool.step2_data()?;
            some(&mut model, 9)?;
            let at = pool.step2_map()?;
            assert_eq!(at.image, k);
            let got: Vec<(u64, Vec<u8>)> = image(&file, &dir, at)?.into_iter().collect();
            assert_eq!(got, want, "image {k} of {start:?}");
            pool.step2_free()?;
            let mut old = Vec::new();
            for s in 0..pool.slot_stats()?.slot_count {
                if pool.image_slot(s)? == Some(ImageSlot::Superseded) {
                    old.push(s);
                }
            }
            s3_release(&pool, &old)?;
            agrees(&pool, &dir, &model)?;
        }
        Ok(())
    };
    for start in [Start::Empty, Start::FullLeaf, Start::FullRoot] {
        for (split_after, evict) in [(false, false), (true, true), (true, false)] {
            run(start, split_after, evict)
                .unwrap_or_else(|e| panic!("{start:?} {split_after} {evict}: {e}"));
        }
    }
}

/// §5.4: a CreateTree that would split the root of a directory of `H` levels
/// is 53200, marked, before its first mutation; below the bound it is made.
#[test]
fn the_directory_keeps_the_height_bound() {
    for (start, h) in [(Start::FullLeaf, 1), (Start::FullRoot, 2)] {
        for bound in [h, h + 1] {
            let (_file, pool) = store().unwrap();
            let (dir, model) = directory(&pool, start).unwrap();
            let (dir, log) = logged(dir);
            pool.lower_height_bound_for_tests(bound).unwrap();
            let got = dir.create_tree(&pool, BASE + 11, TreeKind::Index);
            if bound > h {
                assert_eq!(got.unwrap(), Created::New);
                continue;
            }
            assert!(
                matches!(got, Err(StoreError::HeightBound { .. })),
                "{got:?}"
            );
            assert_eq!(pool.poison().class(), Some(Sqlstate::OutOfMemory));
            assert!(!taken(&log).contains(&TreeEvent::FirstMutation));
            assert_eq!(dir.trees().unwrap().len(), model.len());
        }
    }
}

/// The directory and the table change together, so a leaf that holds an entry
/// the table lacks, lacks one it holds, or holds another root is damage:
/// XX001, marked, with nothing taken.
#[test]
fn create_tree_refuses_a_table_that_differs() {
    type Forge = fn(&mut [u8]) -> Res;
    let forgeries: [Forge; 3] = [
        |g| page::leaf_insert(g, 1, &6u64.to_be_bytes(), &entry(3, 2, 1)).map(|_| ()),
        |g| page::leaf_remove(g, 0),
        |g| {
            page::leaf_remove(g, 0)?;
            page::leaf_insert(g, 0, &5u64.to_be_bytes(), &entry(3, 2, 1)).map(|_| ())
        },
    ];
    for (i, forge) in forgeries.into_iter().enumerate() {
        let (_file, pool) = store().unwrap();
        let (dir, mut model) = directory(&pool, Start::Empty).unwrap();
        make(&pool, &dir, &mut model, 5, TreeKind::Relation).unwrap();
        let (dir, log) = logged(dir);
        rewrite(&pool, dir.root(), forge).unwrap();
        let id = if i == 0 { 6 } else { 5 };
        let got = dir.create_tree(&pool, id, TreeKind::Relation);
        assert!(matches!(got, Err(StoreError::Corrupt(_))), "{i}: {got:?}");
        assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
        assert!(!taken(&log).contains(&TreeEvent::FirstMutation));
    }
}

#[test]
fn create_tree_on_a_stopped_store() {
    let (_file, pool) = store().unwrap();
    let (dir, model) = directory(&pool, Start::Empty).unwrap();
    let _ = pool.fail_stop(StoreError::Internal("a test's".into()), ());
    let got = dir.create_tree(&pool, 5, TreeKind::Relation);
    assert!(matches!(got, Err(StoreError::Stopped(_))), "{got:?}");
    let got = Directory::open(&pool, dir.root(), &mut || Ok(())).map(|_| ());
    assert!(matches!(got, Err(StoreError::Stopped(_))), "{got:?}");
    assert_eq!(dir.trees().unwrap().len(), model.len());
}

/// §14 step 2: what an open refuses, each XX001 and unmarked, so that step 4a
/// can open the previous image; and the entry it accepts beside them.
#[test]
fn open_refuses_damage() {
    // The least LPID with no map position (§3.1) at the fixture's fanout.
    let past = (1u64 << 56) * FANOUT;
    let (_file, pool) = store().unwrap();
    let tree = fresh_page(&pool).unwrap();
    let leaf = fresh_page(&pool).unwrap();
    let other = fresh_page(&pool).unwrap();
    let top = fresh_page(&pool).unwrap();
    let five = 5u64.to_be_bytes().to_vec();
    let open = |root: u64| {
        let got = Directory::open(&pool, root, &mut || Ok(())).and_then(|d| d.trees());
        assert_eq!(pool.poison().class(), None, "an open marked the store");
        got
    };
    // A directory of two leaves whose left one holds `(k, v)`.
    let holding = |k: &[u8], v: &[u8]| {
        rewrite(&pool, leaf, |g| {
            page::init_body(g, PageKind::Leaf)?;
            page::leaf_insert(g, 0, k, v).map(|_| ())
        })
        .unwrap();
        let kids = [(nucleus_store::PageId(leaf), vec![0x01])];
        rewrite(&pool, top, |g| {
            page::init_body(g, PageKind::Inner)?;
            page::inner_rebuild(g, &kids, nucleus_store::PageId(other)).map(|_| ())
        })
        .unwrap();
        open(top)
    };
    for state in [TreeState::Live, TreeState::Dropping] {
        for kind in [TreeKind::System, TreeKind::Relation, TreeKind::Index] {
            let name = RootName {
                root: tree,
                kind,
                state,
            };
            let got = holding(&five, &entry(tree, kind as u8, state as u8));
            assert_eq!(got.unwrap(), [(5, name)]);
        }
    }
    let mut short = entry(tree, 2, 1);
    short.pop();
    let long = [entry(tree, 2, 1), vec![0]].concat();
    let refused = [
        ("a short key", five[..7].to_vec(), entry(tree, 2, 1)),
        ("a long key", [&five[..], &[0]].concat(), entry(tree, 2, 1)),
        ("a short value", five.clone(), short),
        ("a long value", five.clone(), long),
        ("kind 0", five.clone(), entry(tree, 0, 1)),
        ("kind 4", five.clone(), entry(tree, 4, 1)),
        ("state 0", five.clone(), entry(tree, 2, 0)),
        ("state 3", five.clone(), entry(tree, 2, 3)),
        ("a null root", five.clone(), entry(0, 2, 1)),
        ("a root past the map", five.clone(), entry(past, 2, 1)),
        ("dir_root", five.clone(), entry(top, 2, 1)),
        ("a directory leaf", five.clone(), entry(leaf, 2, 1)),
        ("another directory leaf", five.clone(), entry(other, 2, 1)),
    ];
    for (what, k, v) in &refused {
        let got = holding(k, v);
        assert!(
            matches!(got, Err(StoreError::Corrupt(_))),
            "{what}: {got:?}"
        );
    }
    // The last LPID with a map position passes: its page is not looked at.
    assert!(holding(&five, &entry(past - 1, 2, 1)).is_ok());
    holding(&five, &entry(tree, 2, 1)).unwrap();
    for dir_root in [0, past, u64::MAX, 1000] {
        let got = open(dir_root);
        assert!(
            matches!(got, Err(StoreError::Corrupt(_))),
            "{dir_root}: {got:?}"
        );
    }
    // A charge that is refused ends the open with its own error (R-1 §2.2).
    let refuse = || Err(StoreError::OutOfMemory("a test's budget".into()));
    let got = Directory::open(&pool, top, &mut { refuse }).map(|_| ());
    assert!(matches!(got, Err(StoreError::OutOfMemory(_))), "{got:?}");
    assert_eq!(pool.poison().class(), None);
}

/// §14 step 2: entries that are each good, in a tree that is not: an id out of
/// order or twice in a leaf, an id on the wrong side of a separator, leaves at
/// two depths. Each XX001 and unmarked. A walk without the shape's rules
/// (mutant DIR-WALK-NO-RULES) serves them all.
#[test]
fn open_refuses_a_bad_shape() {
    let (_file, pool) = store().unwrap();
    let page = || fresh_page(&pool).unwrap();
    let (tree, left, right, inner, top) = (page(), page(), page(), page(), page());
    let leaf = |at: u64, ids: &[u64]| {
        rewrite(&pool, at, |g| {
            page::init_body(g, PageKind::Leaf)?;
            for (i, id) in ids.iter().enumerate() {
                page::leaf_insert(g, i, &id.to_be_bytes(), &entry(tree, 2, 1))?;
            }
            Ok(())
        })
        .unwrap();
    };
    // An inner page: `l` holds the ids under 8, `r` the others.
    let parent = |at: u64, l: u64, r: u64| {
        let kids = [(nucleus_store::PageId(l), 8u64.to_be_bytes().to_vec())];
        rewrite(&pool, at, |g| {
            page::init_body(g, PageKind::Inner)?;
            page::inner_rebuild(g, &kids, nucleus_store::PageId(r)).map(|_| ())
        })
        .unwrap();
    };
    let open = |l: &[u64], r: &[u64]| {
        leaf(left, l);
        leaf(right, r);
        let got = Directory::open(&pool, top, &mut || Ok(())).and_then(|d| d.trees());
        assert_eq!(pool.poison().class(), None, "an open marked the store");
        got.map(|t| t.iter().map(|(id, _)| *id).collect::<Vec<_>>())
    };
    parent(top, left, right);
    assert_eq!(open(&[5, 6], &[8, 9]).unwrap(), [5, 6, 8, 9]);
    let refused: [(&str, &[u64], &[u64]); 4] = [
        ("out of order", &[6, 5], &[8, 9]),
        ("an id twice", &[5, 5], &[8, 9]),
        ("above the separator", &[5, 8], &[9]),
        ("below the separator", &[5], &[6, 9]),
    ];
    for (what, l, r) in refused {
        let got = open(l, r);
        assert!(
            matches!(got, Err(StoreError::Corrupt(_))),
            "{what}: {got:?}"
        );
    }
    // The right leaf one level deeper than the left one.
    parent(top, left, inner);
    rewrite(&pool, inner, |g| {
        page::init_body(g, PageKind::Inner)?;
        page::inner_rebuild(g, &[], nucleus_store::PageId(right)).map(|_| ())
    })
    .unwrap();
    let got = open(&[5], &[8]);
    assert!(
        matches!(got, Err(StoreError::Corrupt(_))),
        "depths: {got:?}"
    );
}
