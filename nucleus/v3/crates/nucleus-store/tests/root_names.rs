//! Root names in the ordinary operations (S-STORE §6.8 "Root names"; card
//! A-7b-N): what read, insert, delete and sweep do when their tree's entry
//! changes under them, each case of `t_root_name_reuse` that needs no real drop
//! (A, C, D, E, F and the churn), for each operation. A hook stands between the
//! read of the entry and the pin of the root. The races are `root_race.rs`'s;
//! the drop is `root_support::take_down`, DropTree and its whole walk (card
//! A-7b-C). Case B is `drop_tree.rs`'s.
//!
//! Mutants, `-R` in the reader and `-W` in the writers where there are two:
//! ROOT-NAME-UNVALIDATED, ROOT-DECODE-BEFORE-VALIDATE,
//! ROOT-HEADER-MISMATCH-FATAL, ROOT-PIN-UNMAPPED-FATAL, ROOT-PIN-UNMAPPED-SPIN,
//! COLD-CHILD-FATAL, ROOT-DAMAGE-SERVED, ROOT-FREED-SERVED, ROOT-ID-SERVED,
//! ROOT-TABLE-GLOBAL-GEN, DROPPING-ADMITTED, GONE-IS-CORRUPT,
//! NAME-ACROSS-RESTART, NAME-ACROSS-ROUNDS, GONE-AFTER-REMOVE, SEEK-NAME-KEPT,
//! SEEK-CUT-SHORT, SWEEP-GONE-IS-DONE.

mod btree_support;
mod btree_wb_support;
mod root_ops;
mod root_support;
mod wb_support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use btree_support::{ek, f_min, live};
use btree_wb_support::{
    Cells, cells_of, evict_everything, evict_out, free_lpid, invalid, pin, rewrite, store_at_floor,
};
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Deleted, Directory, LiveTree, Over, RestartCause, Rooted, SweepPos, Swept, TreeEvent,
    TreeHook, TreeState,
};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::entry;
use nucleus_store::meta::Ref;
use nucleus_store::page::{self, Kind};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use root_ops::{Do, Only};
use root_support::{FANOUT, make, take_down};
use wb_support::WbFile;

type Res<T = ()> = Result<T, StoreError>;
type StdPool = Pool<WbFile, StdPrimitives>;

/// The tree every test is about, and the others'.
const X: u64 = 7;
const Y: u64 = 8;
const Z: u64 = 9;

/// Every operation.
const ALL: [Do; 7] = [
    Do::Get,
    Do::Seek,
    Do::Insert,
    Do::Put,
    Do::Delete,
    Do::DeleteSame,
    Do::Sweep,
];

/// A client read, which marks nothing and holds no gate.
fn reads(op: Do) -> bool {
    matches!(op, Do::Get | Do::Seek)
}

/// A store whose directory has the trees X and Y.
struct World {
    pool: StdPool,
    dir: Directory,
    /// X's root.
    r: u64,
}

/// X holds user keys 1 to 3, its root a leaf; Y is empty.
fn world() -> Res<Arc<World>> {
    let (_file, pool) = store_at_floor(200.max(f_min(3, 3)), FANOUT, 3, 3)?;
    let dir = Directory::create(&pool)?;
    let r = make(&pool, &dir, X)?;
    make(&pool, &dir, Y)?;
    for u in 1..=3 {
        BTree::at(&pool, r).insert(&ek(u, 5), &live(&[1; 9])?, 0)?;
    }
    Ok(Arc::new(World { pool, dir, r }))
}

/// Clear the map entry of `x`, which no frame holds: damage, or what a drop's
/// walk leaves of a page.
fn unmap(pool: &StdPool, x: u64) -> Res {
    let gate = pool.gate_shared()?;
    let leaf = pin(pool, PageKey::MapLeaf(x / FANOUT), &Hold::gated(&gate))?;
    pool.set_entry(x, Ref::NULL, &gate)?;
    drop(leaf);
    drop(gate);
    Ok(())
}

/// Every entry of the tree at `root`.
fn entries(w: &World, root: u64) -> Res<Vec<(Vec<u8>, Vec<u8>)>> {
    let tree = BTree::at(&w.pool, root);
    tree.check().map_err(StoreError::Corrupt)?;
    let (mut out, mut from) = (Vec::new(), Vec::new());
    while let Some((k, v)) = tree.seek_ge(&from)? {
        from = [&k[..], &[0]].concat();
        out.push((k, v));
    }
    Ok(out)
}

/// `f` on a thread of its own, to its end: the caller may hold the gate, which
/// one thread takes once.
fn aside(f: impl FnOnce() -> Res + Send) -> Res {
    let ended = thread::scope(|s| s.spawn(f).join());
    ended.unwrap_or_else(|_| Err(invalid("the thread beside panicked")))
}

/// What an operation did under a hook: its answer and its events.
struct Did {
    got: Res<Rooted<String>>,
    log: Vec<TreeEvent>,
}

impl Did {
    /// How often it read the entry and went on to name the root.
    fn names(&self) -> usize {
        let named = |e: &&TreeEvent| matches!(e, TreeEvent::RootRead { .. });
        self.log.iter().filter(named).count()
    }
}

/// A hook that logs, and at the `nth` event that `at` takes runs `act`, aside.
fn hooked(
    at: impl Fn(&TreeEvent) -> bool + Send + Sync + 'static,
    nth: usize,
    act: impl Fn() -> Res + Send + Sync + 'static,
) -> (TreeHook, Arc<Mutex<Vec<TreeEvent>>>) {
    let log = Arc::new(Mutex::new(Vec::new()));
    let to = Arc::clone(&log);
    let hook = move |e: &TreeEvent| {
        let n = {
            let mut log = to.lock().unwrap_or_else(PoisonError::into_inner);
            log.push(e.clone());
            log.iter().filter(|e| at(e)).count()
        };
        if at(e) && n == nth {
            let done = aside(&act);
            assert!(done.is_ok(), "{done:?}");
        }
    };
    (Arc::new(hook), log)
}

/// Run `op` on X at user key `u`, with `act` at the `nth` event `at` takes.
fn during(
    w: &Arc<World>,
    (op, u): (Do, u64),
    at: impl Fn(&TreeEvent) -> bool + Send + Sync + 'static,
    nth: usize,
    act: impl Fn(&World) -> Res + Send + Sync + 'static,
) -> Res<Did> {
    let tree = w.dir.tree(X)?.ok_or_else(|| invalid("no X"))?;
    let inner = Arc::clone(w);
    let (hook, log) = hooked(at, nth, move || act(&inner));
    let got = op.run(&LiveTree::new(&w.pool, &tree).with_hook(hook), u);
    let log = std::mem::take(&mut *log.lock().unwrap_or_else(PoisonError::into_inner));
    Ok(Did { got, log })
}

/// The event between the read of the entry and the pin.
fn named(e: &TreeEvent) -> bool {
    matches!(e, TreeEvent::RootRead { .. })
}

/// No event of `log` is a mutation.
fn unmutated(log: &[TreeEvent]) -> bool {
    !log.iter().any(|e| {
        matches!(
            e,
            TreeEvent::FirstMutation | TreeEvent::GateReleased { mutated: true }
        )
    })
}

/// Every operation answers as `BTree`'s do, against a map: splits, chains,
/// evictions, deletes and sweeps, and each read of the entry finds it `live`.
#[test]
fn a_live_tree_answers_as_its_btree() {
    let run = || -> Res {
        let w = world()?;
        let entry = w.dir.tree(Y)?.ok_or_else(|| invalid("no Y"))?;
        let tree = LiveTree::new(&w.pool, &entry);
        let mut model = BTreeMap::new();
        for i in 1..=15000u64 {
            let u = i.wrapping_mul(7919) % 211;
            let (key, len) = (
                ek(u, 5),
                if i % 40 == 0 {
                    9000
                } else {
                    100 + (i % 90) as usize
                },
            );
            let value = live(&vec![(i % 251) as u8; len])?;
            match i % 4 {
                0 | 1 => {
                    let Rooted::Live(_) = tree.put(&key, &value, 0, Over::Any)? else {
                        return Err(invalid("a live tree is gone"));
                    };
                    model.insert(key.clone(), value);
                }
                2 => {
                    let want = match model.remove(&key) {
                        Some(_) => Deleted::Removed,
                        None => Deleted::Absent,
                    };
                    assert_eq!(tree.delete(&key)?, Rooted::Live(want));
                }
                _ => {
                    let new = ek(u, 1000 + i);
                    let got = tree.insert(&new, &live(&[3])?, 0)?;
                    assert!(matches!(got, Rooted::Live(_)), "{got:?}");
                    model.insert(new, live(&[3])?);
                }
            }
            if i % 97 == 0 {
                evict_everything(&w.pool)?;
            }
            let Rooted::Live(held) = tree.get(&key)? else {
                return Err(invalid("a live tree is gone"));
            };
            let held = match held {
                Some(v) if entry::decode_value(&v)?.holds_chain() => {
                    Some(live(&tree.read_chain(&v)?)?)
                }
                other => other,
            };
            assert_eq!(held.as_ref(), model.get(&key));
        }
        let (mut from, mut keys) = (Vec::new(), Vec::new());
        while let Rooted::Live(Some((k, _))) = tree.seek_ge(&from)? {
            from = [&k[..], &[0]].concat();
            keys.push(k);
        }
        assert!(keys.iter().eq(model.keys()));
        assert!(entries(&w, entry.name().ok_or_else(|| invalid("Y"))?.root)?.len() > 100);
        Ok(())
    };
    run().unwrap();
}

/// C-T6-rehost §7.5: a `dropping` tree and an absent one are `Gone` to every
/// operation, which names no page, changes nothing and marks nothing.
#[test]
fn a_tree_that_is_not_live_is_gone() {
    for state in [Some(TreeState::Dropping), None] {
        for op in ALL {
            let w = world().unwrap();
            let tree = w.dir.tree(X).unwrap().unwrap();
            let before = entries(&w, w.r).unwrap();
            evict_out(&w.pool, PageKey::Lpid(w.r)).unwrap();
            assert!(w.dir.set_state_for_tests(X, state).unwrap());
            let (hook, log) = hooked(|_| false, 1, || Ok(()));
            let got = op.run(&LiveTree::new(&w.pool, &tree).with_hook(hook), 2);
            assert_eq!(got.unwrap(), Rooted::Gone, "{op:?} {state:?}");
            let log = log.lock().unwrap();
            assert!(unmutated(&log) && !log.iter().any(named), "{op:?}: {log:?}");
            assert!(w.pool.frame_of(PageKey::Lpid(w.r)).unwrap().is_none());
            assert_eq!(w.pool.poison().class(), None);
            assert_eq!(entries(&w, w.r).unwrap(), before, "{op:?}");
        }
    }
}

/// What a drop leaves of X's root before the operation goes on.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Then {
    /// Freed, its frame still there.
    Freed,
    /// Case C: freed and in no frame, so a pin finds it unmapped.
    Unmapped,
    /// Case A: another tree's root.
    Root,
    /// Case D: a leaf of Y that is not its root.
    Leaf,
    /// Case D's variant: a page of a chain of Y's.
    Chain,
}

/// Drop X and do what `then` says; the tree it gave the page to.
fn drop_x(w: &World, then: Then) -> Res {
    let r = take_down(&w.pool, &w.dir, X)?;
    assert_eq!(r, w.r);
    let y = w.dir.tree(Y)?.and_then(|t| t.name());
    let y = BTree::at(&w.pool, y.ok_or_else(|| invalid("no Y"))?.root);
    match then {
        Then::Freed => {}
        Then::Unmapped => evict_out(&w.pool, PageKey::Lpid(r))?,
        Then::Root => assert_eq!(make(&w.pool, &w.dir, Z)?, r, "Z's root"),
        Then::Leaf => {
            for u in 1.. {
                y.insert(&ek(u, 5), &live(&[1; 9])?, 0)?;
                if let Cells::Inner(kids, right) = cells_of(&w.pool, y.root())? {
                    let took = right == r || kids.iter().any(|(kid, _)| *kid == r);
                    assert!(took, "the split did not take {r}: {kids:?} {right}");
                    break;
                }
            }
        }
        Then::Chain => {
            y.insert(&ek(2, 5), &live(&[1; 6000])?, 0)?;
            let p = pin(&w.pool, PageKey::Lpid(r), &Hold::nothing())?;
            let kind = page::read_header(&p.latch_shared()?)?.kind;
            assert_eq!(kind, Kind::Overflow, "the chain did not take {r}");
        }
    }
    Ok(())
}

/// Cases A, C and D of `t_root_name_reuse`, and a root freed in its frame:
/// between the read of the entry and the pin the tree goes, and its page goes
/// to another. Each operation answers `Gone`, no page of the other changes and
/// nothing is marked.
#[test]
fn a_root_that_went_meanwhile_is_gone() {
    for then in [
        Then::Freed,
        Then::Unmapped,
        Then::Root,
        Then::Leaf,
        Then::Chain,
    ] {
        for op in ALL {
            let w = world().unwrap();
            let did = during(&w, (op, 2), named, 1, move |w| drop_x(w, then)).unwrap();
            assert_eq!(did.got.as_ref().unwrap(), &Rooted::Gone, "{op:?} {then:?}");
            assert_eq!(did.names(), 1, "{op:?} {then:?}: {:?}", did.log);
            assert!(unmutated(&did.log), "{op:?} {then:?}: {:?}", did.log);
            assert_eq!(w.pool.poison().class(), None, "{op:?} {then:?}");
            let root = |id| w.dir.tree(id).unwrap().unwrap().name().unwrap().root;
            // The other's content is what `drop_x` gave it.
            let twin = world().unwrap();
            drop_x(&twin, then).unwrap();
            assert_eq!(
                entries(&w, root(Y)).unwrap(),
                entries(&twin, root(Y)).unwrap()
            );
            if then == Then::Root {
                assert_eq!(entries(&w, root(Z)).unwrap(), [], "{op:?}");
            }
        }
    }
}

/// The same while a writer restarts for its cold root: the restart's pin may
/// find it unmapped, and the retry reads the entry anew (§6.8 "Root names" (4)).
#[test]
fn a_root_that_went_during_a_restart_is_gone() {
    let cold = |e: &TreeEvent| {
        matches!(
            e,
            TreeEvent::Restart {
                cause: RestartCause::ColdPage(_),
                ..
            }
        )
    };
    let pinned = |e: &TreeEvent| matches!(e, TreeEvent::RestartPinned);
    for op in ALL.into_iter().filter(|op| !reads(*op)) {
        for (then, late) in [
            (Then::Unmapped, false),
            (Then::Root, false),
            (Then::Root, true),
            (Then::Leaf, true),
        ] {
            let w = world().unwrap();
            evict_out(&w.pool, PageKey::Lpid(w.r)).unwrap();
            let at = if late { pinned } else { cold };
            let did = during(&w, (op, 2), at, 1, move |w| drop_x(w, then)).unwrap();
            assert_eq!(
                did.got.as_ref().unwrap(),
                &Rooted::Gone,
                "{op:?} {then:?} {late}"
            );
            assert_eq!(did.names(), 1, "{op:?} {then:?} {late}: {:?}", did.log);
            assert!(unmutated(&did.log), "{op:?} {then:?} {late}");
            assert_eq!(w.pool.poison().class(), None, "{op:?} {then:?} {late}");
        }
    }
}

/// Case E, and the header's `id` under an unchanged entry: damage, XX001, met
/// at once and not retried. A read marks nothing, a gated operation marks.
#[test]
fn damage_under_an_unchanged_name_is_corrupt() {
    type Damage = fn(&World) -> Res;
    let damages: [(&str, Damage); 3] = [
        ("unmapped", |w| {
            evict_out(&w.pool, PageKey::Lpid(w.r))?;
            unmap(&w.pool, w.r)
        }),
        ("another id", |w| {
            rewrite(&w.pool, w.r, |g| {
                page::write_header(g, Kind::Leaf, w.r + 1, 1)
            })
        }),
        ("freed", |w| free_lpid(&w.pool, w.r, FANOUT).map(|_| ())),
    ];
    for (what, damage) in damages {
        for op in ALL {
            let w = world().unwrap();
            damage(&w).unwrap();
            // A name read too often ends the test, not the machine.
            let over = |_: &World| -> Res { Err(invalid("the name was read ten times")) };
            let did = during(&w, (op, 2), named, 10, over).unwrap();
            assert!(
                matches!(did.got, Err(StoreError::Corrupt(_))),
                "{op:?} {what}: {:?}",
                did.got
            );
            assert!(unmutated(&did.log), "{op:?} {what}");
            let class = (!reads(op)).then_some(Sqlstate::DataCorrupted);
            assert_eq!(w.pool.poison().class(), class, "{op:?} {what}");
        }
    }
}

/// §6.8 (2): a header whose `id` is another's is not acted on before the entry
/// is read again. The frame a stale name finds may be one that its new owner has
/// not initialised; here its header is made so.
#[test]
fn a_foreign_header_under_a_changed_name_is_gone() {
    for op in ALL {
        let w = world().unwrap();
        let did = during(&w, (op, 2), named, 1, |w| {
            rewrite(&w.pool, w.r, |g| {
                page::write_header(g, Kind::Overflow, 77, 1)
            })?;
            w.dir.set_state_for_tests(X, None).map(|_| ())
        })
        .unwrap();
        assert_eq!(did.got.as_ref().unwrap(), &Rooted::Gone, "{op:?}");
        assert_eq!(w.pool.poison().class(), None, "{op:?}");
    }
}

/// The churn: a CreateTree of another tree between the read and the re-read, at
/// each attempt, makes nobody retry (§6.8: "no unrelated directory change makes a
/// reader retry"), nor does another tree's drop.
#[test]
fn a_name_holds_beside_other_trees() {
    for op in ALL {
        let w = world().unwrap();
        let tree = w.dir.tree(X).unwrap().unwrap();
        let (log, of) = (Arc::new(Mutex::new(0u64)), Arc::clone(&w));
        let n = Arc::clone(&log);
        let hook: TreeHook = Arc::new(move |e: &TreeEvent| {
            if named(e) {
                let i = {
                    let mut n = n.lock().unwrap();
                    *n += 1;
                    *n
                };
                assert!(i < 10, "the operation retries without end");
                aside(|| -> Res {
                    make(&of.pool, &of.dir, 100 + i)?;
                    make(&of.pool, &of.dir, 200 + i)?;
                    take_down(&of.pool, &of.dir, 200 + i).map(|_| ())
                })
                .unwrap();
            }
        });
        let got = op.run(&LiveTree::new(&w.pool, &tree).with_hook(hook), 2);
        assert!(matches!(got, Ok(Rooted::Live(_))), "{op:?}: {got:?}");
        assert_eq!(*log.lock().unwrap(), 1, "{op:?}");
    }
}

/// The LPID of the leaf that holds user key 1 in the two-level tree at `root`.
fn first_leaf(w: &World, root: u64) -> Res<u64> {
    match cells_of(&w.pool, root)? {
        Cells::Inner(kids, _) => Ok(kids[0].0),
        Cells::Leaf(_) => Err(invalid("the tree has one level")),
    }
}

/// A drop's walk frees the children before the root. An operation that let its
/// path go to load a cold child finds the child unmapped then: `Gone`, not the
/// damage it would be in a tree that is `live`.
#[test]
fn a_child_the_walk_freed_is_no_damage() {
    let cold = |e: &TreeEvent| {
        matches!(
            e,
            TreeEvent::ReaderRestart { .. }
                | TreeEvent::Restart {
                    cause: RestartCause::ColdPage(_),
                    ..
                }
        )
    };
    for op in ALL {
        for dropped in [true, false] {
            let w = world().unwrap();
            let x = BTree::at(&w.pool, w.r);
            for u in 10..300 {
                x.insert(&ek(u, 5), &live(&[1; 9]).unwrap(), 0).unwrap();
            }
            let kid = first_leaf(&w, w.r).unwrap();
            evict_out(&w.pool, PageKey::Lpid(kid)).unwrap();
            let did = during(&w, (op, 1), cold, 1, move |w| {
                if dropped {
                    w.dir.set_state_for_tests(X, Some(TreeState::Dropping))?;
                }
                unmap(&w.pool, kid)
            })
            .unwrap();
            let class = w.pool.poison().class();
            if dropped {
                assert_eq!(did.got.as_ref().unwrap(), &Rooted::Gone, "{op:?}");
                assert_eq!(class, None, "{op:?}");
            } else {
                let got = did.got;
                assert!(matches!(got, Err(StoreError::Corrupt(_))), "{op:?} {got:?}");
                assert_eq!(class.is_some(), !reads(op), "{op:?}");
            }
        }
    }
}

/// `seek_ge` names the tree at each of its descents: one dropped between two of
/// them is gone, not cut short.
#[test]
fn a_seek_names_its_tree_at_each_descent() {
    let run = |mark: bool| -> Res<Did> {
        let w = world()?;
        let x = BTree::at(&w.pool, w.r);
        for u in 10..300 {
            x.insert(&ek(u, 5), &live(&[1; 9])?, 0)?;
        }
        // From past the last entry of the first leaf, under its bound.
        let leaf = first_leaf(&w, w.r)?;
        let Cells::Leaf(cells) = cells_of(&w.pool, leaf)? else {
            return Err(invalid("an inner child"));
        };
        let last = cells.last().ok_or_else(|| invalid("an empty leaf"))?;
        let from = [&last.0[..], &[0]].concat();
        let tree = w.dir.tree(X)?.ok_or_else(|| invalid("no X"))?;
        let inner = Arc::clone(&w);
        let (hook, log) = hooked(named, 2, move || {
            if mark {
                inner
                    .dir
                    .set_state_for_tests(X, Some(TreeState::Dropping))?;
            }
            Ok(())
        });
        let got = LiveTree::new(&w.pool, &tree).with_hook(hook).seek_ge(&from);
        let got = got.map(|g| match g {
            Rooted::Live(found) => Rooted::Live(format!("{}", found.is_some())),
            Rooted::Gone => Rooted::Gone,
        });
        let log = std::mem::take(&mut *log.lock().unwrap());
        Ok(Did { got, log })
    };
    let live = run(false).unwrap();
    assert_eq!(live.names(), 2, "the seek does not cross a bound");
    assert_eq!(live.got.unwrap(), Rooted::Live("true".into()));
    assert_eq!(run(true).unwrap().got.unwrap(), Rooted::Gone);
}

/// A delete packs inner pages in gated operations after the one that removed the
/// entry, and each names the tree. One that is dropped in between ends the
/// packing with nothing more changed, and the answer is still `Removed`.
#[test]
fn a_delete_whose_tree_goes_has_removed() {
    // Long keys, so that a tree of three levels has few pages.
    let key = |u: u64| entry::entry_key(&[&[7u8; 290][..], &u.to_be_bytes()].concat(), 5);
    let released = |e: &TreeEvent| matches!(e, TreeEvent::GateReleased { mutated: true });
    // Delete keys in turn; at the `stop`-th mark the tree at the first release.
    let run = |stop: Option<u64>| -> Res<(u64, Vec<TreeEvent>)> {
        let w = world()?;
        let entry = w.dir.tree(Y)?.ok_or_else(|| invalid("no Y"))?;
        let y = LiveTree::new(&w.pool, &entry);
        for u in 1..=1500 {
            let _ = y.insert(&key(u), &live(&[1; 9])?, 0)?;
        }
        for u in 1..=1500 {
            let inner = Arc::clone(&w);
            let (hook, log) = hooked(released, 1, move || {
                if stop == Some(u) {
                    inner
                        .dir
                        .set_state_for_tests(Y, Some(TreeState::Dropping))?;
                }
                Ok(())
            });
            let y = LiveTree::new(&w.pool, &entry).with_hook(hook);
            assert_eq!(y.delete(&key(u))?, Rooted::Live(Deleted::Removed), "{u}");
            let log = std::mem::take(&mut *log.lock().unwrap());
            let mutations = log.iter().filter(|e| released(e)).count();
            if stop == Some(u) || (stop.is_none() && mutations > 1) {
                assert_eq!(w.pool.poison().class(), None);
                return Ok((u, log));
            }
        }
        Err(invalid("no delete packed an inner page"))
    };
    let (u, log) = run(None).unwrap();
    // How often the delete names its tree after the operation that removed.
    let after = |log: &[TreeEvent]| {
        let rest = log.iter().skip_while(|e| !released(e));
        rest.filter(|e| named(e)).count()
    };
    assert!(after(&log) > 0, "{log:?}");
    let (_, log) = run(Some(u)).unwrap();
    assert_eq!(log.iter().filter(|e| released(e)).count(), 1, "{log:?}");
    assert_eq!(after(&log), 0, "{log:?}");
}

/// C-T6-rehost §7.5: "a running sweep stops at its next step", its token as it
/// was.
#[test]
fn a_sweep_stops_at_its_next_step() {
    for state in [Some(TreeState::Dropping), None] {
        let w = world().unwrap();
        let x = BTree::at(&w.pool, w.r);
        for u in 10..600 {
            x.insert(&ek(u, 5), &live(&[1; 9]).unwrap(), 0).unwrap();
        }
        let tree = w.dir.tree(X).unwrap().unwrap();
        let tree = LiveTree::new(&w.pool, &tree);
        let mut pos = SweepPos::start();
        let step = tree.sweep_step(&mut pos, &mut Only(ek(10, 5))).unwrap();
        assert_eq!(step, Rooted::Live(Swept::Step));
        let before = entries(&w, w.r).unwrap();
        assert!(!before.is_empty());
        w.dir.set_state_for_tests(X, state).unwrap();
        let was = pos.clone();
        for _ in 0..2 {
            let step = tree.sweep_step(&mut pos, &mut Only(ek(10, 5))).unwrap();
            assert_eq!(step, Rooted::Gone);
        }
        assert_eq!(pos, was);
        assert_eq!(entries(&w, w.r).unwrap(), before);
        assert_eq!(w.pool.poison().class(), None);
    }
}
