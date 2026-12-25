//! The checkpoint's binding order (card A-7c-A; S-STORE §13, §2.2, §2.3, §4.4,
//! §10.5): what an open finds after a crash at any step.
//!
//! [`matrix`] is the exhaustive half: every cut between two calls of a run of
//! checkpoints, times every loss of one unsynced operation. Each state is opened
//! by `ckpt_support::judge`, written from the spec.

mod ckpt_support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use ckpt_support::disk::{Crash, Files, Keep, LogEnv, Note, Op};
use ckpt_support::judge::{self, Tree};
use ckpt_support::work::{BOOT, FANOUT, Work, oracle, replay};
use ckpt_support::{in_parallel, lock, said};
use nucleus_env::sim::{DirLoss, FaultKnobs, Sim};
use nucleus_env::{Env, EnvError, File, OpenMode};
use nucleus_store::ckpt::CkptPoint;
use nucleus_store::meta::Meta;

/// The checkpoints of a matrix run.
const CKPTS: u64 = 5;

/// What the log says about a cut: which metas an open may give, which commits
/// it must, and where in the checkpoint the cut lies.
#[derive(Clone, Default)]
struct Known {
    /// Every meta written so far, or being written.
    metas: Vec<Meta>,
    /// The newest meta an open must find, if the store exists.
    sure: Option<u64>,
    /// Whether a byte of the meta after it was written.
    begun: bool,
    /// The last commit reported durable, and the last one appended.
    acked: u64,
    appended: u64,
    /// The last point passed.
    at: Option<CkptPoint>,
}

/// The place of a meta's copy (§2.2, §2.4), at 4096-byte pages.
fn is_meta_place(off: u64) -> bool {
    [4096, 8192, 1_048_576, 1_052_672].contains(&off)
}

impl Known {
    fn step(&mut self, op: &Op) {
        match op {
            Op::Write(1, off, _) if is_meta_place(*off) => self.begun = true,
            Op::Note(Note::Created(m)) => {
                self.metas.push(m.clone());
                self.sure = Some(0);
                self.begun = false;
            }
            Op::Note(Note::Point(at, m)) => {
                self.at = Some(*at);
                match at {
                    CkptPoint::ImageSynced => self.metas.push(m.clone()),
                    CkptPoint::MetaSynced => {
                        self.sure = Some(m.ckpt_id);
                        self.begun = false;
                    }
                    _ => {}
                }
            }
            Op::Note(Note::Returned(_)) => self.at = None,
            Op::Note(Note::Appended(ts)) => self.appended = *ts,
            Op::Note(Note::Acked(ts)) => self.acked = *ts,
            _ => {}
        }
    }

    /// Open `files` and hold it to what is known. `whole` asks for the image
    /// before the opened one too, which no step may touch (§4.4).
    fn check(&self, files: &Files, oracle: &[Tree]) -> Result<(), String> {
        let (meta, _) = match (judge::select(files), self.sure) {
            (Ok(open), _) => open,
            (Err(_), None) => return Ok(()),
            (Err(e), Some(k)) => return Err(format!("no open, where meta {k} is durable: {e}")),
        };
        let k = meta.ckpt_id;
        let ok = match self.sure {
            Some(sure) => k == sure || (self.begun && k == sure + 1),
            None => self.begun && k == 0,
        };
        if !ok {
            return Err(format!(
                "meta {k} opens, where {:?} is durable (begun: {})",
                self.sure, self.begun
            ));
        }
        if self.sure.is_some() && self.metas.get(k as usize) != Some(&meta) {
            return Err(format!("meta {k} is not the one written: {meta:?}"));
        }
        if self.sure == Some(k) && !self.begun {
            judge::both_copies(files, k)?;
        }
        if meta.boot_id != if k == 0 { 0 } else { BOOT } {
            return Err(format!("meta {k} is of boot {}", meta.boot_id));
        }
        self.recovers(files, &meta, oracle)?;
        // One generation behind: the image and the WAL of the meta before the
        // opened one are whole as well.
        if let Some(before) = k.checked_sub(1).and_then(|b| self.metas.get(b as usize)) {
            self.recovers(files, before, oracle)
                .map_err(|e| format!("the generation before: {e}"))?;
        }
        Ok(())
    }

    /// Meta `m`'s image and WAL give a state that lost no acknowledged commit.
    fn recovers(&self, files: &Files, m: &Meta, oracle: &[Tree]) -> Result<(), String> {
        let k = m.ckpt_id;
        let image = judge::image(files, m, FANOUT).map_err(|e| format!("image {k}: {e}"))?;
        let commits = judge::commits(files, m).map_err(|e| format!("meta {k}'s WAL: {e}"))?;
        // Commits at or below T are in the image; the others follow it.
        let after: Vec<u64> = commits.iter().copied().filter(|ts| *ts > m.t).collect();
        let end = m.t + after.len() as u64;
        if after != (m.t + 1..=end).collect::<Vec<_>>() {
            return Err(format!("after T = {} the WAL gives {after:?}", m.t));
        }
        if end < self.acked || end > self.appended {
            return Err(format!(
                "the recovery of meta {k} ends at {end}: {} was acknowledged, {} appended",
                self.acked, self.appended
            ));
        }
        // The image, with those replayed, is the state at the end: nothing of a
        // commit at or below T lacks in it, and nothing lies above the end.
        let mut tree = image.tree;
        after.iter().for_each(|ts| replay(&mut tree, *ts));
        if oracle.get(end as usize) != Some(&tree) {
            return Err(format!("meta {k}, T = {}: not the state at {end}", m.t));
        }
        if m.ts_ckpt_hi < m.t || m.ts_ckpt_hi > end {
            return Err(format!("ts_ckpt_hi {} of meta {k}", m.ts_ckpt_hi));
        }
        Ok(())
    }
}

/// One run of the workload, logged; `fail` is the call that fails.
fn logged(fail: Option<usize>) -> (LogEnv, Result<(), String>) {
    let env = LogEnv::new(fail);
    let to = env.clone();
    let out = Work::run(&env, CKPTS, Arc::new(move |n| to.note(n)));
    (env, out.map_err(said))
}

/// Row I-META-ATOMIC, and the crash half of `t_two_gen`, I-CKPT-AT-T and
/// `t_meta_copies`: every step times every cut.
#[test]
fn matrix() {
    let (env, out) = logged(None);
    out.unwrap();
    let ops = env.ops();
    let oracle = oracle(200);
    // The cuts: before each call that acts, and the end. Each with the disk and
    // the knowledge there.
    let (mut crash, mut known) = (Crash::default(), Known::default());
    let mut cuts = vec![(crash.clone(), known.clone(), true)];
    for op in &ops {
        crash.step(op);
        known.step(op);
        if op.acts() || matches!(op, Op::Note(_)) {
            cuts.push((crash.clone(), known.clone(), op.acts()));
        }
    }
    let found = in_parallel(cuts.len(), |i| {
        let (crash, known, fresh) = &cuts[i];
        let choices = if *fresh || known.at == Some(CkptPoint::MetaSynced) {
            crash.choices(true)
        } else {
            vec![Keep::None, Keep::All]
        };
        let mut wrong = Vec::new();
        for keep in &choices {
            if let Err(e) = known.check(&crash.files(*keep), &oracle) {
                wrong.push(format!("{:?} {keep:?}: {e}", known.at));
            }
        }
        (known.at, choices.len(), wrong)
    });
    // The table: cuts and states per point of the checkpoint.
    let mut table: BTreeMap<Option<CkptPoint>, (usize, usize, usize)> = BTreeMap::new();
    for (at, states, wrong) in &found {
        let row = table.entry(*at).or_default();
        row.0 += 1;
        row.1 += states;
        row.2 += wrong.len();
    }
    for (at, (cuts, states, wrong)) in &table {
        println!("after {at:?}: {cuts} cuts, {states} states, {wrong} wrong");
    }
    let wrong: Vec<&String> = found.iter().flat_map(|f| &f.2).collect();
    let mut kinds: BTreeMap<String, (usize, &String)> = BTreeMap::new();
    for w in &wrong {
        let kind = w.replace(|c: char| c.is_ascii_digit(), "");
        kinds.entry(kind).or_insert((0, w)).0 += 1;
    }
    assert!(
        wrong.is_empty(),
        "{} wrong: {:#?}",
        wrong.len(),
        kinds.values().take(12).collect::<Vec<_>>()
    );
    // No step is without a cut, and the run did what the steps are for.
    assert_eq!(table.len(), 12, "a step without a cut");
    let renames = ops.iter().filter(|o| matches!(o, Op::Rename(..))).count();
    assert!(renames >= CKPTS as usize, "{renames} recycled");
    let homes: BTreeSet<u64> = ops
        .iter()
        .filter_map(|o| match o {
            Op::Write(1, off, _) => Some(*off),
            _ => None,
        })
        .collect();
    let writes = ops.iter().filter(|o| matches!(o, Op::Write(1, ..))).count();
    assert!(
        writes > 2 * homes.len(),
        "{writes} writes to {} slots",
        homes.len()
    );
}

/// Every call that fails: the store stops there, and what lies on the disk
/// opens (§9.2).
#[test]
fn every_call_fails_once() {
    let (env, out) = logged(None);
    out.unwrap();
    let calls = env.calls();
    let oracle = oracle(200);
    let found = in_parallel(calls, |n| {
        let (env, out) = logged(Some(n));
        let ops = env.ops();
        let (mut crash, mut known) = (Crash::default(), Known::default());
        let mut failed = None;
        for op in &ops {
            if let (Some(what), true) = (failed, op.acts()) {
                return Err(format!(
                    "call {n}, {what}, failed after {:?}, and then {op:?}",
                    known.at
                ));
            }
            if let Op::Failed(what, true) = op {
                failed = Some(*what);
            }
            crash.step(op);
            known.step(op);
        }
        if out.is_ok() {
            return Err(format!("call {n} failed and the run did not"));
        }
        for keep in [Keep::None, Keep::All] {
            known
                .check(&crash.files(keep), &oracle)
                .map_err(|e| format!("call {n}, {keep:?}: {e}"))?;
        }
        Ok(())
    });
    let wrong: Vec<String> = found.into_iter().filter_map(Result::err).collect();
    println!("{calls} calls, {} wrong", wrong.len());
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(8)]);
}

/// The row's own form: `SimEnv` stops the run at every yield, as a process crash
/// and as a power cut that keeps none, half or all of the unsynced sectors and
/// each directory operation or not.
#[test]
fn sim_crash_at_every_yield() {
    let oracle = oracle(200);
    let life = |crash: Option<u64>, keep: Option<u32>| {
        let knobs = FaultKnobs {
            keep_latest_pm: keep.unwrap_or(0),
            tear_pm: 200,
        };
        let mut sim = Sim::new(crash.unwrap_or(0), knobs);
        sim.set_dir_loss(DirLoss::Independent);
        let notes = Arc::new(Mutex::new(Vec::new()));
        let to = Arc::clone(&notes);
        let out = sim.run_life(1, crash, move |env, _| {
            let to = Arc::clone(&to);
            let say = Arc::new(move |n| lock(&to).push(Op::Note(n)));
            Work::run(env, 3, say).map_err(|_| EnvError::Crashed)
        });
        if keep.is_some() {
            sim.power_cut();
        }
        let files = Mutex::new(Files::new());
        let read = sim.run_life(1, None, |env, _| {
            for dir in ["", "wal"] {
                for name in env.list_dir(dir).unwrap_or_default() {
                    let path = if dir.is_empty() {
                        name
                    } else {
                        format!("wal/{name}")
                    };
                    if let Ok(f) = env.open(&path, OpenMode::Read) {
                        let mut bytes = vec![0; f.len()? as usize];
                        f.read_at(0, &mut bytes)?;
                        lock(&files).insert(path, bytes);
                    }
                }
            }
            Ok(())
        });
        assert_eq!(read.results, vec![Ok(())]);
        let mut known = Known::default();
        for op in lock(&notes).iter() {
            known.step(op);
        }
        // The notes do not say which writes were made.
        known.begun = matches!(
            known.at,
            Some(CkptPoint::ImageSynced | CkptPoint::MetaWritten)
        ) || known.sure.is_none();
        let files = files.into_inner().unwrap();
        (out.yields, known.check(&files, &oracle))
    };
    let (yields, whole) = life(None, None);
    whole.unwrap();
    let modes = [None, Some(0), Some(500), Some(1000)];
    let wrong: Vec<String> = in_parallel(yields as usize * modes.len(), |i| {
        let at = (i / modes.len()) as u64 + 1;
        let mode = modes[i % modes.len()];
        life(Some(at), mode)
            .1
            .map_err(|e| format!("yield {at}, keep {mode:?}: {e}"))
    })
    .into_iter()
    .filter_map(Result::err)
    .collect();
    println!("{yields} yields, {} wrong", wrong.len());
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(8)]);
}
