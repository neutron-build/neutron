//! A drop under checkpoints and a crash (S-STORE §6.8, §13, §14 steps 2 and 6;
//! cards A-7b-C and A-7b-D). A tree with long values among its short ones is
//! marked and walked with a checkpoint before, between and inside the steps,
//! and the run is cut at every call it makes of the disk. What each cut leaves
//! is judged by `ckpt_support::judge`, which is written from the spec: the
//! image an open selects, and the one before it, lead to exactly the pages they
//! map, and hold what the store held at their flips. The selected image is then
//! opened, and a walk of its `dropping` tree goes on to the end, a checkpoint
//! after it is whole, and nothing but the drop is gone.
//!
//! The replay of the log over the image is card A-7d-E's and A-7d-G's.
//!
//! Mutants DROP-ENTRY-SPLIT, DROP-UNLINK-SPLIT and DROP-CHAIN-SPLIT pass here,
//! since one thread takes the steps and the checkpoints: `drop_race.rs` judges
//! them. MARK-TABLE-ONLY and DROP-CHAIN-LEAKED fail.

mod btree_support;
mod btree_wb_support;
mod ckpt_support;
mod drop_support;
mod wb_support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use btree_support::{ek, live};
use btree_wb_support::invalid;
use ckpt_support::disk::{Crash, Files, Keep, LogEnv, Note, Op, disk};
use ckpt_support::work::{BOOT, FANOUT, FRAMES, OPTIONS, PS};
use ckpt_support::{Idle, in_parallel, judge, lock, said};
use drop_support::{DROPPING, LIVE, Whole, exact, lengthen, whole};
use nucleus_env::{Env, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Directory, Dropped, TreeKind, Walked};
use nucleus_store::buf::PoolConfig;
use nucleus_store::ckpt::{Checkpointer, CkptPoint, PAGE_FILE, create_for_tests};
use nucleus_store::meta::{Meta, REPLICA_OFFSETS};
use nucleus_store::sync::StdPrimitives;

/// The tree that is dropped, and one beside it.
const X: u64 = 7;
const Y: u64 = 8;

/// What the store held at each image's flip.
type AtFlip = Arc<Mutex<BTreeMap<u64, Whole>>>;

/// X of two levels, with five long values in chains, Y beside it, the mark, and
/// the walk to its end: a checkpoint after every other step, a step after the
/// flip and one after the map in it.
fn life(env: &LogEnv, at_flip: &AtFlip) -> Result<(), StoreError> {
    let store = create_for_tests::<_, StdPrimitives>(env, &OPTIONS, FANOUT, None)?;
    env.note(Note::Created(store.meta.clone()));
    let pool = Arc::clone(&store.pool);
    let dir = Arc::new(Directory::open(&pool, store.meta.dir_root, &mut || Ok(()))?);
    lock(at_flip).insert(0, exact(&pool, &dir)?);
    lock(at_flip).insert(1, exact(&pool, &dir)?);
    let ckpt = Checkpointer::new(Arc::clone(&pool), Idle, &store.meta, BOOT);
    let mut roots = Vec::new();
    for (id, n) in [(X, 60), (Y, 12)] {
        dir.create_tree(&pool, id, TreeKind::Relation)?;
        let root = dir.tree(id)?.and_then(|t| t.name());
        let root = root.ok_or_else(|| invalid("no root"))?.root;
        for u in 1..=n {
            BTree::at(&pool, root).insert(&ek(u, id), &live(&[3; 480])?, 0)?;
        }
        roots.push(root);
    }
    for (u, len) in [(1, 5000), (2, 13_000), (20, 5000), (41, 9000), (45, 4057)] {
        lengthen(&pool, roots[0], &[u], len)?;
    }
    // One step of the walk, if there is one to take, and an entry for Y, whose
    // splits take what the walk frees.
    let step = {
        let (pool, dir) = (Arc::clone(&pool), Arc::clone(&dir));
        let (y, next) = (roots[1], Mutex::new(100));
        move || -> Result<(), StoreError> {
            if let Some(mut walk) = dir.walk(X)? {
                let _more = walk.step(&pool)?;
            }
            let mut u = lock(&next);
            *u += 1;
            BTree::at(&pool, y).insert(&ek(*u, Y), &live(&[3; 480])?, 0)?;
            Ok(())
        }
    };
    let step = Arc::new(step);
    let failed = Arc::new(Mutex::new(None));
    {
        let (step, failed, env) = (Arc::clone(&step), Arc::clone(&failed), env.clone());
        ckpt.set_hook(Some(Arc::new(move |at, m| {
            env.note(Note::Point(at, m.clone()));
            if matches!(at, CkptPoint::Flipped | CkptPoint::MapWritten)
                && let Err(e) = step()
            {
                lock(&failed).get_or_insert(e);
            }
        })));
    }
    for k in 2.. {
        // One thread: nothing comes between this and the flip.
        lock(at_flip).insert(k, exact(&pool, &dir)?);
        let got = ckpt.checkpoint();
        if let Some(e) = lock(&failed).take() {
            return Err(e);
        }
        assert_eq!(got?, k);
        env.note(Note::Returned(k));
        if dir.tree(X)?.is_none() {
            // One more, whose image has nothing of X.
            if !lock(at_flip)
                .get(&k)
                .is_some_and(|w| w.trees.contains_key(&X))
            {
                return Ok(());
            }
            continue;
        }
        if k == 2 {
            let marked = dir.drop_tree(&pool, X, 0)?;
            assert_eq!(marked, Dropped::Marked);
        } else {
            step()?;
        }
    }
    Ok(())
}

/// What the log says about a cut: the metas an open may give.
#[derive(Clone, Default)]
struct Known {
    /// The newest meta an open must find, if the store exists.
    sure: Option<u64>,
    /// Whether a byte of the meta after it was written.
    begun: bool,
}

impl Known {
    fn step(&mut self, op: &Op) {
        let slots = [u64::from(PS), 2 * u64::from(PS)];
        match op {
            Op::Write(1, off, _) if slots.contains(off) || REPLICA_OFFSETS.contains(off) => {
                self.begun = true;
            }
            Op::Note(Note::Created(m) | Note::Point(CkptPoint::MetaSynced, m)) => {
                (self.sure, self.begun) = (Some(m.ckpt_id), false);
            }
            _ => {}
        }
    }
}

/// What the image of `m` holds, and that it is what the store held at its flip.
fn image(files: &Files, m: &Meta, at_flip: &BTreeMap<u64, Whole>) -> Result<Whole, String> {
    let k = m.ckpt_id;
    let read = judge::trees(files, m, FANOUT).map_err(|e| format!("image {k}: {e}"))?;
    let got = whole(m.dir_root, |x| match read.pages.get(&x) {
        Some(bytes) => Ok(bytes.clone()),
        None => Err(invalid(&format!("image {k} does not map {x}"))),
    });
    let got = got.map_err(said)?;
    if at_flip.get(&k) != Some(&got) {
        return Err(format!("image {k} is not the store at its flip"));
    }
    Ok(got)
}

/// Open what a cut left and end the drop from there: how many steps it took, or
/// `None` if there is no store or no `dropping` tree in it.
fn go_on(
    files: &Files,
    known: &Known,
    at_flip: &BTreeMap<u64, Whole>,
) -> Result<Option<usize>, String> {
    let Some(sure) = known.sure else {
        return Ok(None);
    };
    let (m, previous) = judge::select(files).map_err(|e| format!("no open: {e}"))?;
    if m.ckpt_id != sure && !(known.begun && m.ckpt_id == sure + 1) {
        return Err(format!("meta {} opens, {sure} was sure", m.ckpt_id));
    }
    let mut want = image(files, &m, at_flip)?;
    if let Some(m) = &previous {
        image(files, m, at_flip).map_err(|e| format!("the image before: {e}"))?;
    }

    // §14 steps 2 and 6, without the replay.
    let env = disk(files);
    let file = env.open(PAGE_FILE, OpenMode::ReadWrite).map_err(said)?;
    let cfg = PoolConfig {
        frames: FRAMES,
        page_size: PS,
        callers: 1,
    };
    let opened = nucleus_store::buf::Pool::<_, StdPrimitives>::open_image(
        Arc::new(file),
        cfg,
        FANOUT,
        &m,
        previous.as_ref(),
    );
    let pool = Arc::new(opened.map_err(said)?.pool);
    let dir = Directory::open(&pool, m.dir_root, &mut || Ok(())).map_err(said)?;
    if exact(&pool, &dir).map_err(said)? != want {
        return Err("the open store is not its image".into());
    }
    let mut steps = None;
    for (id, name) in dir.trees().map_err(said)? {
        if name.state as u8 != DROPPING {
            continue;
        }
        let mut walk = dir.walk(id).map_err(said)?.ok_or("no walk after an open")?;
        for n in 1.. {
            match walk.step(&pool).map_err(said)? {
                Walked::Step => {}
                Walked::Done => {
                    steps = Some(n);
                    break;
                }
                other => return Err(format!("{other:?}")),
            }
            exact(&pool, &dir).map_err(|e| format!("step {n}: {e}"))?;
        }
        if let Some(x) = want.trees.remove(&id) {
            want.pages.retain(|p| !x.pages.contains(p));
        }
    }
    if exact(&pool, &dir).map_err(said)? != want {
        return Err("the end is not the image without the dropped tree".into());
    }
    let ckpt = Checkpointer::new(Arc::clone(&pool), Idle, &m, BOOT + 1);
    ckpt.checkpoint().map_err(said)?;
    let files = env.now_there();
    let m = judge::both_copies(&files, m.ckpt_id + 1)?;
    image(&files, &m, &BTreeMap::from([(m.ckpt_id, want)]))?;
    Ok(steps)
}

#[test]
fn every_cut_goes_on() {
    let (env, at_flip) = (LogEnv::new(None), AtFlip::default());
    life(&env, &at_flip).unwrap();
    let at_flip = lock(&at_flip).clone();
    // The images are what the workload says: X `live`, then `dropping` with
    // fewer pages each time, then gone.
    let states: Vec<_> = at_flip
        .values()
        .map(|w| w.trees.get(&X).map(|x| (x.state, x.pages.len())))
        .collect();
    println!("{states:?}");
    // Images with some of its chains gone, and with none left.
    let chains: Vec<_> = at_flip
        .values()
        .filter_map(|w| w.trees.get(&X).map(|x| x.chains.len()))
        .collect();
    println!("{chains:?} chains");
    assert!([5, 0].iter().all(|n| chains.contains(n)) && chains.iter().any(|n| (1..5).contains(n)));
    assert!(states.iter().flatten().any(|s| s.0 == LIVE));
    let walked: Vec<_> = states
        .iter()
        .flatten()
        .filter(|s| s.0 == DROPPING)
        .collect();
    assert!(walked.len() >= 3 && walked.windows(2).all(|w| w[1].1 < w[0].1));

    let (mut crash, mut known) = (Crash::default(), Known::default());
    let mut cuts = Vec::new();
    for op in env.ops() {
        crash.step(&op);
        known.step(&op);
        if op.acts() {
            cuts.push((crash.clone(), known.clone()));
        }
    }
    let out = in_parallel(cuts.len(), |i| {
        let (crash, known) = &cuts[i];
        [Keep::None, Keep::All].map(|keep| {
            let got = go_on(&crash.files(keep), known, &at_flip);
            got.map_err(|e| format!("cut {i}, {keep:?}: {e}"))
        })
    });
    let out: Vec<_> = out.into_iter().flatten().collect();
    let wrong: Vec<_> = out.iter().filter_map(|r| r.as_ref().err()).collect();
    assert!(
        wrong.is_empty(),
        "{} cuts, the first: {}",
        wrong.len(),
        wrong[0]
    );
    let walks = out.iter().flatten().flatten().count();
    println!(
        "{} cuts, {} disks, {walks} walks went on",
        cuts.len(),
        out.len()
    );
    assert!(walks > 0);
}
