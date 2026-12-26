//! CreateTree under checkpoints and a crash (S-STORE §6.8 "one gated operation",
//! §13; card A-7b-B): trees are made between checkpoints and at every point
//! inside one, and what a crash leaves is opened by `ckpt_support::judge`, which
//! is written from the spec. The image an open selects, and the one before it,
//! hold exactly the trees made before their flips: each entry with its root, an
//! empty leaf, and no other page. The replay of the log over them is card A-7d's.
//!
//! From the card's gate, which wrote it as its own check.
//!
//! One thread makes the trees and takes the checkpoints, so no flip falls inside
//! a CreateTree: that the operation is one (mutant CREATE-TREE-SPLIT, which
//! passes here) is judged by `dir_race.rs`.
//!
//! Mutant: ROOT-NOT-LAST.

mod ckpt_support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use ckpt_support::disk::{Crash, Files, Keep, LogEnv, Note, Op};
use ckpt_support::work::{BOOT, FANOUT, OPTIONS, PS};
use ckpt_support::{Idle, in_parallel, judge, lock, said};
use nucleus_store::StoreError;
use nucleus_store::btree::{Created, Directory, TreeKind};
use nucleus_store::buf::{Hold, PageKey};
use nucleus_store::ckpt::{Checkpointer, CkptPoint, create_for_tests};
use nucleus_store::meta::{Meta, REPLICA_OFFSETS};
use nucleus_store::sync::StdPrimitives;

/// The trees made before the first checkpoint in [`every_cut`]: the directory's
/// one leaf is full soon after, so it splits before the second flip.
const FIRST: usize = 110;

/// What a run made: its trees and their roots in order, and how many of them
/// there were at each image's flip.
#[derive(Default)]
struct Made {
    trees: Vec<(u64, u64)>,
    at_flip: BTreeMap<u64, usize>,
}

/// A run: its log, what it made, and how it ended.
type Run = (LogEnv, Arc<Mutex<Made>>, Result<(), StoreError>);

/// `ckpts` checkpoints, `first` trees before the first of them and 15 before
/// each other one, with the `fail`-th call failing.
fn run(fail: Option<usize>, first: usize, ckpts: u64) -> Run {
    let env = LogEnv::new(fail);
    let made = Arc::new(Mutex::new(Made::default()));
    // Images 0 and 1 are the creation's.
    lock(&made).at_flip.extend([(0, 0), (1, 0)]);
    let out = life(&env, &made, first, ckpts);
    (env, made, out)
}

fn life(env: &LogEnv, made: &Arc<Mutex<Made>>, first: usize, ckpts: u64) -> Result<(), StoreError> {
    let store = create_for_tests::<_, StdPrimitives>(env, &OPTIONS, FANOUT, None)?;
    env.note(Note::Created(store.meta.clone()));
    let pool = Arc::clone(&store.pool);
    let dir = Arc::new(Directory::open(&pool, store.meta.dir_root, &mut || Ok(()))?);
    let ckpt = Checkpointer::new(Arc::clone(&pool), Idle, &store.meta, BOOT);
    let make = {
        let (pool, dir, made) = (Arc::clone(&pool), Arc::clone(&dir), Arc::clone(made));
        move |n: usize| -> Result<(), StoreError> {
            for _ in 0..n {
                let i = lock(&made).trees.len() as u64 + 1;
                // Two in three ascend; the others fall among the older ids.
                let id = if i.is_multiple_of(3) {
                    i * 2_654_435_761 % 9_973 + 1
                } else {
                    1_000_000 + i
                };
                let got = dir.create_tree(&pool, id, TreeKind::Relation)?;
                assert_eq!(got, Created::New, "{id}");
                let name = dir.tree(id)?.and_then(|t| t.name());
                let name = name.ok_or_else(|| StoreError::Internal(format!("{id} is nameless")))?;
                let root = name.root;
                lock(&made).trees.push((id, root));
            }
            Ok(())
        }
    };
    // Some of the directory's pages, its root and some MapLeafs, if clean.
    let evict = {
        let (pool, root) = (Arc::clone(&pool), dir.root());
        move || -> Result<(), StoreError> {
            for x in [root, 2, 3, 5, 9] {
                for key in [PageKey::Lpid(x), PageKey::MapLeaf(x / FANOUT)] {
                    if let Some(f) = pool.frame_of(key)? {
                        drop(pool.evict_frame(f, &Hold::nothing())?);
                    }
                }
            }
            Ok(())
        }
    };
    let failed = Arc::new(Mutex::new(None));
    {
        let (make, failed) = (make.clone(), Arc::clone(&failed));
        let (env, made) = (env.clone(), Arc::clone(made));
        ckpt.set_hook(Some(Arc::new(move |at, m| {
            env.note(Note::Point(at, m.clone()));
            if at == CkptPoint::Gated {
                let mut made = lock(&made);
                let n = made.trees.len();
                made.at_flip.insert(m.ckpt_id, n);
                return;
            }
            if lock(&failed).is_some() {
                return;
            }
            let evicts = matches!(at, CkptPoint::Flipped | CkptPoint::MapWritten);
            let got = make(4).and_then(|()| if evicts { evict() } else { Ok(()) });
            if let Err(e) = got {
                *lock(&failed) = Some(e);
            }
        })));
    }
    for k in 1..=ckpts {
        make(if k == 1 { first } else { 15 })?;
        let got = ckpt.checkpoint();
        if let Some(e) = lock(&failed).take() {
            return Err(e);
        }
        assert_eq!(got?, k + 1);
        env.note(Note::Returned(k + 1));
    }
    Ok(())
}

/// What the log says about a cut: the metas an open may give.
#[derive(Clone, Default)]
struct Known {
    metas: BTreeMap<u64, Meta>,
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
            Op::Note(Note::Created(m)) => {
                self.metas.insert(m.ckpt_id, m.clone());
                (self.sure, self.begun) = (Some(m.ckpt_id), false);
            }
            Op::Note(Note::Point(CkptPoint::ImageSynced, m)) => {
                self.metas.insert(m.ckpt_id, m.clone());
            }
            Op::Note(Note::Point(CkptPoint::MetaSynced, m)) => {
                (self.sure, self.begun) = (Some(m.ckpt_id), false);
            }
            _ => {}
        }
    }

    /// The open selects a meta it may, and that image and the one before it are
    /// whole.
    fn check(&self, files: &Files, made: &Made) -> Result<(), String> {
        let Some(sure) = self.sure else {
            return Ok(());
        };
        let (m, previous) = judge::select(files).map_err(|e| format!("no open: {e}"))?;
        if m.ckpt_id != sure && !(self.begun && m.ckpt_id == sure + 1) {
            return Err(format!("meta {} opens, {sure} was sure", m.ckpt_id));
        }
        whole(files, &m, made)?;
        // The creation's meta 0 is in no note.
        let before = m.ckpt_id.checked_sub(1);
        let known = before.and_then(|k| self.metas.get(&k));
        if let Some(m) = known.or(previous.as_ref()) {
            whole(files, m, made).map_err(|e| format!("the image before: {e}"))?;
        }
        Ok(())
    }
}

/// The image holds exactly the trees made before its flip; the judge refuses any
/// other mapped page. How many pages its directory has.
fn whole(files: &Files, m: &Meta, made: &Made) -> Result<usize, String> {
    let k = m.ckpt_id;
    let got = judge::directory(files, m, FANOUT).map_err(|e| format!("image {k}: {e}"))?;
    let n = *made.at_flip.get(&k).ok_or("no flip")?;
    let want: judge::Tree = made.trees[..n]
        .iter()
        .map(|(id, root)| {
            let entry = [&root.to_le_bytes()[..], &[2, 1]].concat();
            (id.to_be_bytes().to_vec(), entry)
        })
        .collect();
    if got.tree != want {
        return Err(format!(
            "image {k}: {} trees, {n} at its flip",
            got.tree.len()
        ));
    }
    Ok(got.tree_pages)
}

/// Every cut between two calls of three checkpoints. From the sync of the first
/// one's meta to the second's, with the leaf's split between the two images, each cut is
/// taken with every loss of `Crash::choices`; at the others all or none of the
/// unsynced calls are lost, which keeps the test short.
#[test]
fn every_cut() {
    let (env, made, out) = run(None, FIRST, 3);
    out.map_err(said).unwrap();
    let made: &Made = &lock(&made);
    let (mut crash, mut known) = (Crash::default(), Known::default());
    let (mut cuts, mut pages) = (Vec::new(), Vec::new());
    for op in env.ops() {
        crash.step(&op);
        known.step(&op);
        if op.acts() {
            cuts.push((crash.clone(), known.clone()));
        }
        if let Op::Note(Note::Returned(_)) = op {
            let files = crash.files(Keep::None);
            let m = known.metas.values().last().unwrap();
            pages.push(whole(&files, m, made).unwrap());
        }
    }
    // The workload is what it says: the leaf splits between two images.
    assert_eq!(pages.first(), Some(&1), "{pages:?}");
    assert!(pages.last() >= Some(&3), "{pages:?}");
    let out = in_parallel(cuts.len(), |i| {
        let (crash, known) = &cuts[i];
        let choices = if known.sure == Some(2) {
            crash.choices(true)
        } else {
            vec![Keep::None, Keep::All]
        };
        let wrong = choices.iter().find_map(|keep| {
            let got = known.check(&crash.files(*keep), made);
            got.err().map(|e| format!("cut {i}, {keep:?}: {e}"))
        });
        (choices.len(), wrong)
    });
    let states: usize = out.iter().map(|(n, _)| n).sum();
    println!(
        "{} cuts, {states} states, {:?}, {pages:?}",
        cuts.len(),
        made.at_flip
    );
    let wrong: Vec<&String> = out.iter().filter_map(|(_, w)| w.as_ref()).collect();
    assert!(
        wrong.is_empty(),
        "{} cuts, the first: {}",
        wrong.len(),
        wrong[0]
    );
}

/// Every call of two checkpoints failing: the run ends with an error and makes no
/// call after it, and what is on the disk then opens as at a crash.
#[test]
fn every_call_fails() {
    let (env, _, out) = run(None, 60, 2);
    out.map_err(said).unwrap();
    let calls = env.calls();
    let wrong: Vec<String> = in_parallel(calls, |i| {
        let (env, made, out) = run(Some(i), 60, 2);
        if out.is_ok() {
            return Some(format!("call {i} failed, the run did not"));
        }
        let (mut crash, mut known) = (Crash::default(), Known::default());
        let mut failed = false;
        for op in env.ops() {
            if failed && op.acts() {
                return Some(format!("call {i} failed, and a call came after it"));
            }
            failed |= matches!(op, Op::Failed(_, true));
            crash.step(&op);
            known.step(&op);
        }
        let made = lock(&made);
        [Keep::None, Keep::All].iter().find_map(|keep| {
            let got = known.check(&crash.files(*keep), &made);
            got.err().map(|e| format!("call {i}, {keep:?}: {e}"))
        })
    })
    .into_iter()
    .flatten()
    .collect();
    println!("{calls} calls");
    assert!(
        wrong.is_empty(),
        "{} calls, the first: {}",
        wrong.len(),
        wrong[0]
    );
}
