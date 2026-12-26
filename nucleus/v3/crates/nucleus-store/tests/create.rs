//! The creation of a store (card A-7d-B; S-STORE §2.3): `t_create_cut` and
//! `t_store_lock` as far as they need no open. What a creation leaves when it is
//! cut, when a call of it fails and when another one runs beside it; that the
//! next one succeeds beside that and touches nothing of it; and that a store
//! which was returned, and a commit that was acknowledged in it, survive a power
//! cut. `ckpt_support::judge`, written from the spec, says what a disk holds.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ckpt_support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use ckpt_support::disk::{Crash, Files, Keep, LogEnv, Note, Op, When};
use ckpt_support::judge::{self, Tree};
use ckpt_support::known::Known;
use ckpt_support::work::{FANOUT, OPTIONS, SEG, Work, oracle};
use ckpt_support::{in_parallel, lock, said};
use nucleus_env::sim::{DirLoss, FaultKnobs, Sim, SimEnv};
use nucleus_env::{Env, EnvError, File, OpenMode, StdEnv};
use nucleus_store::StoreError;
use nucleus_store::ckpt::{CREATION_LOCK, Created, PAGE_FILE, create_for_tests, unfinished_name};
use nucleus_store::meta::Identity;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use nucleus_store::wal::segment::WalDir;

/// A creation.
fn make<E: Env>(env: &E) -> Result<Created<E::File>, StoreError> {
    create_for_tests::<_, StdPrimitives>(env, &OPTIONS, FANOUT, None)
}

/// A creation, and a commit in its store that is acknowledged: the notes tell the
/// judge what was promised.
fn make_and_use(env: &LogEnv) -> Result<Arc<Work<LogEnv>>, StoreError> {
    let to = env.clone();
    let (work, _) = Work::create(env, Arc::new(move |n| to.note(n)))?;
    work.commit(true)?;
    Ok(work)
}

/// The log replayed: the disk, and what the judge knows.
fn replayed(ops: &[Op]) -> (Crash, Known) {
    let (mut crash, mut known) = (Crash::default(), Known::default());
    for op in ops {
        crash.step(op);
        known.step(op);
    }
    (crash, known)
}

/// A disk that holds `files`, all of it durable. Its random values are those of
/// every other `LogEnv`: the next creation draws the id of the first one again.
fn disk(files: &Files) -> LogEnv {
    let env = LogEnv::new(None);
    let mut dirs = BTreeSet::from([""]);
    for (name, bytes) in files {
        if let Some((dir, _)) = name.split_once('/')
            && dirs.insert(dir)
        {
            env.create_dir(dir).unwrap();
        }
        let f = env.open(name, OpenMode::CreateNew).unwrap();
        f.write_at(0, bytes).unwrap();
        f.sync_all().unwrap();
    }
    dirs.iter().for_each(|d| env.sync_dir(d).unwrap());
    env
}

/// All that `before` holds, but the lock's file, is in `after` as it was.
fn untouched(before: &Files, after: &Files) -> Result<(), String> {
    match before
        .iter()
        .filter(|(name, _)| *name != CREATION_LOCK)
        .find(|(name, bytes)| after.get(*name) != Some(bytes))
    {
        Some((name, _)) => Err(format!("{name} was changed or removed")),
        None => Ok(()),
    }
}

/// After a creation that left `files` behind: another one says that the store
/// exists, or it succeeds, and a commit in it survives, whatever of its own
/// unsynced calls a power cut keeps. Whether it succeeded.
fn next_creation(files: &Files, oracle: &[Tree]) -> Result<bool, String> {
    let env = disk(files);
    let from = env.ops().len();
    let made = make_and_use(&env);
    let ops = env.ops();
    if files.contains_key(PAGE_FILE) {
        let exists = matches!(&made, Err(StoreError::Env(EnvError::AlreadyExists { path })) if path == PAGE_FILE);
        let acts = |o: &Op| o.acts() && *o != Op::Create(CREATION_LOCK.into(), 0);
        if !exists || ops[from..].iter().any(acts) {
            return Err(format!("a second creation: {:?}", made.err()));
        }
        return Ok(false);
    }
    made.map_err(|e| format!("the next creation: {e:?}"))?;
    let (crash, known) = replayed(&ops);
    for keep in [Keep::None, Keep::All] {
        let after = crash.files(keep);
        known.check(&after, oracle)?;
        untouched(files, &after)?;
    }
    Ok(true)
}

/// `t_create_cut`, the cuts: before every call of a creation that acts, with
/// every loss of one unsynced call, torn writes among them. A page file under its
/// name is a whole store; without one the next creation succeeds. Mutants
/// CREATE-IN-PLACE, CREATE-NAME-EARLY, CREATE-DIR-UNSYNCED.
#[test]
fn cut_anywhere() {
    let env = LogEnv::new(None);
    let to = env.clone();
    Work::create(&env, Arc::new(move |n| to.note(n))).unwrap();
    let oracle = oracle(4);
    let (mut crash, mut known) = (Crash::default(), Known::default());
    let mut cuts = vec![(crash.clone(), known.clone())];
    for op in env.ops() {
        crash.step(&op);
        known.step(&op);
        if op.acts() || matches!(op, Op::Note(_)) {
            cuts.push((crash.clone(), known.clone()));
        }
    }
    let found = in_parallel(cuts.len(), |i| {
        let (crash, known) = &cuts[i];
        let (mut nothing, mut stores, mut wrong) = (0, 0, Vec::new());
        for keep in crash.choices(true) {
            let files = crash.files(keep);
            let next = known
                .check(&files, &oracle)
                .and_then(|()| next_creation(&files, &oracle));
            match next {
                Ok(true) => nothing += 1,
                Ok(false) => stores += 1,
                Err(e) => wrong.push(format!("cut {i}, {keep:?}: {e}")),
            }
        }
        (nothing, stores, wrong)
    });
    let sum = |f: fn(&(usize, usize, Vec<String>)) -> usize| found.iter().map(f).sum::<usize>();
    let (nothing, stores, wrong) = (sum(|f| f.0), sum(|f| f.1), sum(|f| f.2.len()));
    println!(
        "{} cuts: {nothing} states without a store, {stores} with one, {wrong} wrong",
        cuts.len()
    );
    let first: Vec<_> = found.iter().flat_map(|f| &f.2).take(6).collect();
    assert_eq!(wrong, 0, "{first:#?}");
    assert!(nothing > 100 && stores > 50);
}

/// `t_create_cut`, the failed calls: each call of a creation fails once, with no
/// power cut after it, and nothing acts after it. What its syncs lost stays lost,
/// but the next creation in the same process, and its commit, do not rest on it.
/// Mutant CREATE-TAKES-OVER.
#[test]
fn a_failed_call_harms_no_next_creation() {
    let env = LogEnv::new(None);
    make(&env).map_err(said).err();
    let calls = env.calls();
    let oracle = oracle(4);
    let found = in_parallel(calls, |n| {
        let env = LogEnv::new(Some(n));
        let first = make(&env);
        if first.is_ok() {
            return Err(format!("call {n} failed and the creation did not"));
        }
        let ops = env.ops();
        let failed = ops.iter().position(|o| matches!(o, Op::Failed(..)));
        if ops[failed.unwrap() + 1..].iter().any(Op::acts) {
            return Err(format!("the creation goes on after call {n}"));
        }
        let named = env.exists(PAGE_FILE).unwrap();
        let left = replayed(&ops).0.files(Keep::All);
        match (named, make_and_use(&env)) {
            (true, Err(StoreError::Env(EnvError::AlreadyExists { path }))) if path == PAGE_FILE => {
            }
            (false, Ok(_)) => {}
            (_, next) => return Err(format!("call {n}, then {:?}", next.err())),
        }
        let (crash, known) = replayed(&env.ops());
        for keep in crash.choices(true) {
            let files = crash.files(keep);
            // The first one's store, if it is one, was promised to nobody.
            if !named {
                known
                    .check(&files, &oracle)
                    .map_err(|e| format!("call {n}, {keep:?}: {e}"))?;
            } else if files.contains_key(PAGE_FILE) {
                let (meta, _) = judge::select(&files)?;
                judge::image(&files, &meta, FANOUT)?;
                judge::commits(&files, &meta)?;
            }
        }
        if !named {
            untouched(&left, &crash.files(Keep::All))?;
        }
        Ok(named)
    });
    let wrong: Vec<_> = found.iter().filter_map(|f| f.as_ref().err()).collect();
    let named = found.iter().filter(|f| **f == Ok(true)).count();
    println!(
        "{calls} calls, {named} after the name, {} wrong",
        wrong.len()
    );
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(6)]);
    assert!(named > 0 && named < calls);
}

/// `t_create_cut` and `t_store_lock`: at each call of a creation, another one
/// runs whole beside it. While the first has the creation lock it is refused with
/// 55006 and changes nothing; before that it makes the store, and the first is
/// refused; after it the store exists. The page file of the first is locked from
/// its first name on. Mutants CREATE-NO-LOCK, LOCK-HANDLE-DROPPED,
/// LOOK-BEFORE-LOCK.
#[test]
fn another_one_at_each_call() {
    let env = LogEnv::new(None);
    make(&env).map_err(said).err();
    let oracle = oracle(4);
    let answers: Vec<&str> = (0..env.calls())
        .map(|n| {
            let env = LogEnv::new(None);
            let seen = Arc::new(Mutex::new(None));
            let (to, disk) = (Arc::clone(&seen), env.clone());
            env.during(When::Call(n), move || {
                let from = disk.ops().len();
                let beside = make(&disk);
                let acted = disk.ops()[from..].iter().any(Op::acts);
                let class = beside.as_ref().err().map(StoreError::sqlstate);
                // An open: no file, or a lock that is held.
                let open = disk.open(PAGE_FILE, OpenMode::Read);
                let open = open.and_then(|f| f.lock_shared());
                *lock(&to) = Some((class, acted, open, beside.ok(), disk.ops().len()));
            });
            let first = make_and_use(&env);
            let (class, acted, open, beside, then) = lock(&seen).take().unwrap();
            let locked = matches!(open, Err(EnvError::Locked { .. }));
            let none = matches!(open, Err(EnvError::NotFound { .. }));
            if beside.is_some() {
                assert!(locked, "call {n}: {open:?}");
                let first = first.err().map(|e| e.sqlstate());
                assert_eq!(first, Some(Sqlstate::IoError), "call {n}");
                // It looks under the lock, so it has made nothing.
                assert!(!env.ops()[then..].iter().any(Op::acts), "call {n}");
                return "makes it";
            }
            assert!(!acted, "call {n}: {class:?}, and it acted");
            first.unwrap();
            let (crash, known) = replayed(&env.ops());
            known.check(&crash.files(Keep::None), &oracle).unwrap();
            match class.unwrap() {
                Sqlstate::ObjectInUse => {
                    assert!(none || locked, "call {n}: {open:?}");
                    if none { "55006" } else { "55006, named" }
                }
                Sqlstate::IoError => {
                    assert!(locked, "call {n}: {open:?}");
                    "exists"
                }
                other => panic!("call {n}: {other:?}"),
            }
        })
        .collect();
    let mut kinds = answers.clone();
    kinds.dedup();
    let mut count = BTreeMap::new();
    answers
        .iter()
        .for_each(|a| *count.entry(a).or_insert(0) += 1);
    println!("{} calls: {count:?}", answers.len());
    assert_eq!(kinds, ["makes it", "55006", "55006, named", "exists"]);
}

/// Every unsynced operation is drawn.
const DRAWN: FaultKnobs = FaultKnobs {
    keep_latest_pm: 500,
    tear_pm: 200,
};

/// All files of a `SimEnv`.
fn sim_files(sim: &mut Sim) -> Files {
    let files = Mutex::new(Files::new());
    let read = sim.run_life(1, None, |env: &SimEnv, _| {
        for dir in env.list_dir("")?.into_iter().chain([String::new()]) {
            for name in env.list_dir(&dir).unwrap_or_default() {
                let path = if dir.is_empty() {
                    name
                } else {
                    format!("{dir}/{name}")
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
    assert_eq!(read.results, [Ok(())]);
    files.into_inner().unwrap()
}

/// `t_create_cut`, two at once: two creations under random schedules, with one
/// sync of either failing in most runs, then a power cut. At most one returns,
/// and its store is there afterwards. Without the creation lock the other's
/// failed sync of the store's directory takes its name away. Mutant
/// CREATE-NO-LOCK.
#[test]
fn two_at_once() {
    const RUNS: usize = 6000;
    let found = in_parallel(RUNS, |i| {
        let mut sim = Sim::new(i as u64, DRAWN);
        sim.set_dir_loss(DirLoss::Independent);
        let nth = (i % 16) as u64;
        if nth > 0 {
            sim.fail_syncs(&[nth]);
        }
        let classes = Mutex::new(Vec::new());
        let out = sim.run_life(2, None, |env, _| match make(env) {
            Ok(_) => Ok(()),
            Err(e) => {
                lock(&classes).push(e.sqlstate());
                Err(match e {
                    StoreError::Env(e) => e,
                    _ => EnvError::Crashed,
                })
            }
        });
        let returned = out.results.iter().filter(|r| r.is_ok()).count();
        sim.power_cut();
        let files = sim_files(&mut sim);
        let whole = || -> Result<u64, String> {
            let (meta, _) = judge::select(&files)?;
            judge::image(&files, &meta, FANOUT)?;
            judge::commits(&files, &meta)?;
            Ok(meta.ckpt_id)
        };
        let is = match (returned, files.contains_key(PAGE_FILE)) {
            (0, false) => Ok(()),
            (0, true) => whole().map(|_| ()),
            (1, _) => match whole() {
                Ok(1) => Ok(()),
                other => Err(format!("a store was returned, and then {other:?}")),
            },
            (n, _) => Err(format!("{n} returned")),
        };
        let held = lock(&classes).contains(&Sqlstate::ObjectInUse);
        (returned, held, is.map_err(|e| format!("run {i}: {e}")))
    });
    let returned: usize = found.iter().map(|f| f.0).sum();
    let held = found.iter().filter(|f| f.1).count();
    let wrong: Vec<_> = found.iter().filter_map(|f| f.2.as_ref().err()).collect();
    println!(
        "{RUNS} runs: {returned} returned a store, {held} met the lock, {} wrong",
        wrong.len()
    );
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(6)]);
    assert!(returned > RUNS / 4 && held > RUNS / 4);
}

/// §2.3's order as the calls show it, and what a creation returns: the store has
/// meta 1 of boot id 1, both copies synced, and the directory holds its three
/// names and no other. The page file is locked before anything is written, on the
/// handle that the pool keeps, until that goes. Mutants CREATE-NO-BOOT,
/// LOCK-HANDLE-DROPPED, LOCK-AFTER-WRITE.
#[test]
fn what_a_creation_returns() {
    let env = LogEnv::new(None);
    let made = make(&env).map_err(said).unwrap();
    let ops = env.ops();
    let id = &made.meta.identity;
    let at = |what: &str, f: &dyn Fn(&Op) -> bool| {
        ops.iter()
            .position(f)
            .unwrap_or_else(|| panic!("no {what}"))
    };
    let new = unfinished_name(id);
    let dir = WalDir::of(id).path();
    let order = [
        at("creation lock", &|o| *o == Op::Lock(0, true)),
        at("page file", &|o| *o == Op::Create(new.clone(), 1)),
        at("page file's lock", &|o| *o == Op::Lock(1, true)),
        at("write", &|o| matches!(o, Op::Write(..))),
        at("WAL directory", &|o| *o == Op::CreateDir(dir.clone())),
        at("rename", &|o| {
            *o == Op::Rename(new.clone(), PAGE_FILE.into())
        }),
        at("lock's end", &|o| *o == Op::Lock(0, false)),
        at("meta 1", &|o| matches!(o, Op::Write(1, 8192, _))),
    ];
    assert!(order.is_sorted(), "{order:?}");
    assert!(!ops.contains(&Op::Lock(1, false)));
    assert_eq!((made.meta.ckpt_id, made.meta.boot_id), (1, 1));
    let files = replayed(&ops).0.files(Keep::None);
    assert_eq!(judge::both_copies(&files, 1).unwrap(), made.meta);
    let names = env.list_dir("").unwrap();
    assert_eq!(names, [CREATION_LOCK, PAGE_FILE, &dir]);
    let other = env.open(PAGE_FILE, OpenMode::ReadWrite).unwrap();
    assert!(matches!(other.lock_shared(), Err(EnvError::Locked { .. })));
    drop(made);
    other.lock_exclusive().unwrap();
}

/// The names (§2, §2.3): the id as 32 lowercase hexadecimal digits, leading zeros
/// included.
#[test]
fn names_from_the_id() {
    let made = make(&LogEnv::new(None)).map_err(said).unwrap();
    let mut creation_uuid = [0; 16];
    (creation_uuid[1], creation_uuid[15]) = (0xAB, 0x0C);
    let id = Identity {
        creation_uuid,
        ..made.meta.identity
    };
    let hex = "00ab000000000000000000000000000c";
    assert_eq!(WalDir::of(&id).path(), format!("wal-{hex}"));
    assert_eq!(unfinished_name(&id), format!("pages.{hex}.new"));
}

/// An id is drawn again if either of its names is there, whatever has it.
#[test]
fn a_taken_id_is_drawn_again() {
    let drawn = make(&LogEnv::new(None)).map_err(said).unwrap();
    let (new, dir) = (
        unfinished_name(&drawn.meta.identity),
        WalDir::of(&drawn.meta.identity).path(),
    );
    for (file, taken) in [(true, &new), (false, &new), (true, &dir), (false, &dir)] {
        let env = LogEnv::new(None);
        if file {
            let f = env.open(taken, OpenMode::CreateNew).unwrap();
            f.write_at(0, b"mine").unwrap();
        } else {
            env.create_dir(taken).unwrap();
        }
        let made = make(&env).map_err(said).unwrap();
        assert_ne!(made.meta.identity, drawn.meta.identity, "{taken}");
        assert_eq!(env.list_dir("").unwrap().len(), 4);
        if file {
            let mut bytes = [0; 5];
            let f = env.open(taken, OpenMode::Read).unwrap();
            assert_eq!(f.read_at(0, &mut bytes).unwrap(), 4);
        } else {
            assert_eq!(env.list_dir(taken).unwrap(), [""; 0]);
        }
    }
}

/// On the operating system's files: a creation, a second one beside its store and
/// one after it; and one that finds the creation lock held.
#[test]
fn on_real_files() {
    let dir = format!(
        "{}/create-{}",
        env!("CARGO_TARGET_TMPDIR"),
        std::process::id()
    );
    std::fs::create_dir_all(&dir).unwrap();
    let env = StdEnv::new(&dir).unwrap();
    let held = env.open(CREATION_LOCK, OpenMode::CreateNew).unwrap();
    held.lock_exclusive().unwrap();
    let class = |r: Result<Created<_>, StoreError>| r.err().map(|e| e.sqlstate());
    assert_eq!(class(make(&env)), Some(Sqlstate::ObjectInUse));
    assert_eq!(env.list_dir("").unwrap(), [CREATION_LOCK]);
    drop(held);
    let made = make(&env).map_err(said).unwrap();
    assert_eq!(class(make(&env)), Some(Sqlstate::IoError));
    let wal = WalDir::of(&made.meta.identity).path();
    assert_eq!(env.list_dir("").unwrap(), [CREATION_LOCK, PAGE_FILE, &wal]);
    let segment = env.open(&format!("{wal}/0000000000000000.log"), OpenMode::Read);
    assert_eq!(segment.unwrap().len().unwrap(), u64::from(SEG));
    let other = env.open(PAGE_FILE, OpenMode::Read).unwrap();
    assert!(matches!(other.lock_shared(), Err(EnvError::Locked { .. })));
    drop(made);
    other.lock_shared().unwrap();
    assert_eq!(class(make(&env)), Some(Sqlstate::IoError));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// What the notes of a creation say.
#[test]
fn the_judge_wants_a_whole_store() {
    let env = LogEnv::new(None);
    make_and_use(&env).map_err(said).unwrap();
    let ops = env.ops();
    let (crash, known) = replayed(&ops);
    let oracle = oracle(4);
    let files = crash.files(Keep::None);
    known.check(&files, &oracle).unwrap();
    assert!(ops.iter().any(|o| matches!(o, Op::Note(Note::Acked(1)))));
    // Without its name, its WAL's directory or its WAL's name, it is none.
    let gone = |n: &str| {
        let mut files = files.clone();
        files.retain(|name, _| !name.starts_with(n));
        known.check(&files, &oracle)
    };
    assert!(gone(PAGE_FILE).is_err());
    assert!(gone("wal-").is_err());
    let mut other = files.clone();
    let (name, bytes) = other
        .iter()
        .find(|(n, _)| n.starts_with("wal-"))
        .map(|(n, b)| (n.clone(), b.clone()))
        .unwrap();
    other.remove(&name);
    other.insert(name.replacen("wal-", "wal-0", 1), bytes);
    assert!(known.check(&other, &oracle).is_err());
}
