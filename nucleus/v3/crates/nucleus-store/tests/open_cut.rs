//! Card A-7d-E (A-7d-B2R-F1): opens that remove segments (S-STORE §14 step 5). A
//! WAL breaks off segments before its last one; the open is cut at every call that
//! acts, and what a power cut may leave is opened again, that open cut too, and
//! the store goes on over the names that went.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod ckpt_support;
mod open_support;
mod recover_support;

use std::sync::Arc;

use ckpt_support::disk::{Crash, Files, Keep, LogEnv, Op, disk};
use ckpt_support::in_parallel;
use nucleus_store::wal::segment::{WalDir, segment_first, segment_path};
use nucleus_store::wal::writer::CommitMode;
use open_support::{Past, Session, Shape, new_store, options};
use recover_support::Rng;

const SEG: u64 = 4096;
const SHAPE: Shape = Shape {
    seg: SEG as u32,
    users: 30,
    writes: 6,
    prune: false,
};

fn open(env: &LogEnv, past: &Past) -> Result<Arc<Session<LogEnv>>, String> {
    let env = Arc::new(env.clone());
    let s = Session::open(&env, SHAPE, &options(SHAPE.seg), past);
    s.map(Arc::new).map_err(|e| format!("{e:?}"))
}

/// Where the WAL breaks off.
#[derive(Debug, Clone, Copy)]
enum Break {
    /// Zeros from a record on, to the end of its segment: a write that was lost.
    Lost,
    /// One wrong byte in a record's body.
    Torn,
    /// Zeros from the first record of a segment on.
    FirstLost,
}

/// A store of which `c` commits come back, and segments past the last of them.
struct Base {
    files: Files,
    past: Past,
    c: u64,
}

fn base(how: Break) -> Base {
    let env = disk(&new_store(SHAPE.seg));
    let s = open(&env, &Past::default()).unwrap();
    let mut rng = Rng(9);
    let mut commit = |n: u64, mode| {
        let ts = s.commit(s.draw(&mut rng, n), Some(mode));
        s.apply(false).unwrap();
        ts.unwrap()
    };
    for n in 0..8 {
        commit(n, CommitMode::On);
    }
    s.checkpoint(|_, _| Ok(())).unwrap();
    // From here on nothing is synced, as in a crash: what breaks off below is no loss
    // that a later record could prove (I-WAL-WITNESS).
    let first = commit(8, CommitMode::Off);
    let mut last = first;
    while s.end_of(last) < s.end_of(first) + 7 * SEG {
        last = commit(last + 1, CommitMode::Off);
    }
    // The segment of the record of commit `ts + 1`, and whether it is its first.
    let seg_of = |ts: u64| segment_first(s.end_of(ts + 1) - 1, SEG);
    let is_first = |ts: u64| seg_of(ts) != segment_first(s.end_of(ts), SEG);
    let c = (first + 3..last)
        .find(|ts| is_first(*ts) == matches!(how, Break::FirstLost))
        .unwrap();
    let at = if is_first(c) { seg_of(c) } else { s.end_of(c) };
    let mut files = env.now_there();
    let dir = WalDir::of(&s.store.report.meta.identity);
    let bytes = files.get_mut(&segment_path(dir, seg_of(c))).unwrap();
    let at = (at - seg_of(c)) as usize;
    match how {
        Break::Torn => bytes[at + 60] ^= 1,
        _ => bytes[at..].fill(0),
    }
    let past = Past {
        need: c,
        need_cached: c,
        ..s.past()
    };
    Base { files, past, c }
}

fn crash(ops: &[Op]) -> Crash {
    let mut out = Crash::default();
    ops.iter().for_each(|op| out.step(op));
    out
}

/// The store on `env` opens and holds exactly the first `c` commits of `past`.
fn judged(env: &LogEnv, past: &Past, c: u64) -> Result<Arc<Session<LogEnv>>, String> {
    let s = open(env, past)?;
    s.judge(past, false)?;
    let r = &s.store.report;
    if r.frontier != c {
        return Err(format!("{} commits, not {c}", r.frontier));
    }
    s.judge_bytes(&crash(&env.ops()).files(Keep::None), past, true)?;
    Ok(s)
}

/// What an open of `files` leaves, whole or cut again, then a store that goes on.
fn go_on(files: &Files, b: &Base, rng: &mut Rng) -> Result<(), String> {
    let env = disk(files);
    let before = env.ops().len();
    drop(judged(&env, &b.past, b.c)?);
    let ops = env.ops();
    let to = before + rng.below((ops.len() - before) as u64) as usize;
    let left = crash(&ops[..to]);
    let ways = left.choices(true);
    let keep = ways[rng.below(ways.len() as u64) as usize];
    let env = disk(&left.files(keep));
    let s = judged(&env, &b.past, b.c).map_err(|e| format!("then {to}, {keep:?}: {e}"))?;
    // Over the names of the segments that went.
    let from = s.store.report.valid_end;
    let mut n = 1 << 20;
    loop {
        n += 1;
        let ts = s.commit(s.draw(rng, n), Some(CommitMode::On)).unwrap();
        s.apply(false).unwrap();
        if s.end_of(ts) > from + 7 * SEG {
            break;
        }
    }
    let past = s.past();
    drop(s);
    let env = disk(&crash(&env.ops()).files(Keep::None));
    let c = past.history.len() as u64;
    judged(&env, &past, c)
        .map(drop)
        .map_err(|e| format!("and after {c} commits: {e}"))
}

fn every_cut(how: Break) {
    let b = base(how);
    let env = disk(&b.files);
    let before = env.ops().len();
    drop(judged(&env, &b.past, b.c).unwrap());
    let ops = env.ops();
    let gone = ops.iter().filter(|o| matches!(o, Op::Remove(_))).count();
    let mut at = crash(&ops[..before]);
    let mut cuts = Vec::new();
    let mut parts = 0;
    for (i, op) in ops[before..].iter().enumerate() {
        at.step(op);
        if !op.acts() {
            continue;
        }
        let ways = if at.removals() > 0 {
            parts += 1;
            at.subsets()
        } else {
            at.choices(true)
        };
        let state = Arc::new(at.clone());
        cuts.extend(ways.into_iter().map(|k| (i, Arc::clone(&state), k)));
    }
    let got = in_parallel(cuts.len(), |i| {
        let (at, state, keep) = &cuts[i];
        go_on(&state.files(*keep), &b, &mut Rng(i as u64))
            .map_err(|e| format!("call {at}, {keep:?}: {e}"))
    });
    let wrong: Vec<_> = got.into_iter().filter_map(Result::err).collect();
    println!(
        "{how:?}: {} commits come back, {gone} segments removed, {} states, {parts} cuts with \
         removals not synced; wrong {}",
        b.c,
        cuts.len(),
        wrong.len()
    );
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(8)]);
    assert!(gone >= 3 && parts >= gone, "{gone} removals, {parts} cuts");
}

#[test]
fn a_write_was_lost() {
    every_cut(Break::Lost);
}

#[test]
fn a_record_is_torn() {
    every_cut(Break::Torn);
}

#[test]
fn a_segment_lost_its_first_record() {
    every_cut(Break::FirstLost);
}

/// The model of a removal: lost or kept until its directory's sync, final after
/// it, whatever an earlier failed sync left in doubt about the same name.
#[test]
fn a_removal_until_its_sync() {
    let (a, b) = ("wal-x/a".to_string(), "wal-x/b".to_string());
    let start = [
        Op::CreateDir("wal-x".into()),
        Op::SyncDir(String::new(), 1),
        Op::Create(a.clone(), 1),
        Op::SyncDir("wal-x".into(), 3),
    ];
    let names = |ops: &[Op], keep| -> Vec<String> { crash(ops).files(keep).into_keys().collect() };
    let mut ops = start.to_vec();
    ops.push(Op::Remove(a.clone()));
    assert_eq!(names(&ops, Keep::None), [a.as_str()]);
    assert!(names(&ops, Keep::All).is_empty());
    ops.push(Op::SyncDir("wal-x".into(), 5));
    assert!(names(&ops, Keep::None).is_empty());

    // A rename whose sync failed, then the removal of the new name, synced: the
    // new name is gone, and the old one may be there.
    let mut ops = start.to_vec();
    ops.extend([
        Op::Rename(a.clone(), b.clone()),
        Op::Lost(Box::new(Op::SyncDir("wal-x".into(), 5))),
        Op::Remove(b),
        Op::SyncDir("wal-x".into(), 7),
    ]);
    assert_eq!(names(&ops, Keep::None), [a.as_str()]);
    assert!(names(&ops, Keep::All).is_empty());
}
