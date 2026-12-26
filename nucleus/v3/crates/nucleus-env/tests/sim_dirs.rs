//! Directories by name whose own entry a power cut or a failed sync can lose
//! (card A-1-SIMDIR): S-ENV "Namespace" and "A directory's own entry", and
//! `disk.rs` D6. S-STORE §2.3 is what needs them: `wal-<id>` for each
//! creation, beside `pages.<id>.new` and `creation.lock`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use nucleus_env::rng::Rng;
use nucleus_env::sim::{DirLoss, FaultKnobs, LifeOutcome, Sim, SimEnv};
use nucleus_env::{Env, EnvError, File, OpenMode};
use std::collections::BTreeMap;
use std::sync::Mutex;

/// Every unsynced operation is lost.
const NONE: FaultKnobs = FaultKnobs {
    keep_latest_pm: 0,
    tear_pm: 0,
};
/// Every unsynced operation is kept.
const KEEP: FaultKnobs = FaultKnobs {
    keep_latest_pm: 1000,
    tear_pm: 0,
};
/// Every unsynced operation is drawn.
const HALF: FaultKnobs = FaultKnobs {
    keep_latest_pm: 500,
    tear_pm: 500,
};

fn sim(seed: u64, knobs: FaultKnobs) -> Sim {
    let mut s = Sim::new(seed, knobs);
    s.set_dir_loss(DirLoss::Independent);
    s
}

fn life(s: &mut Sim, body: impl Fn(&SimEnv) -> Result<(), EnvError> + Send + Sync) -> LifeOutcome {
    let out = s.run_life(1, None, |env, _| body(env));
    assert!(out.results.iter().all(Result::is_ok), "{:?}", out.results);
    assert!(!out.panicked && out.halts.is_empty());
    out
}

/// A file made, written and synced; its name is not.
fn write(env: &SimEnv, path: &str, bytes: &[u8]) -> Result<(), EnvError> {
    let f = env.open(path, OpenMode::CreateNew)?;
    f.write_at(0, bytes)?;
    f.sync_all()
}

fn read(env: &SimEnv, path: &str) -> Result<Vec<u8>, EnvError> {
    let f = env.open(path, OpenMode::Read)?;
    let mut b = vec![0; f.len()? as usize];
    f.read_at(0, &mut b)?;
    Ok(b)
}

/// E-DURABLE: "a `create_dir` ... only after `sync_dir` of its parent". The
/// file in the directory is synced and so is the directory: neither says
/// anything about the directory's own entry. Without the root's sync the
/// power cut takes both; with it, before or after the file was made, neither.
/// A sync of the root before the `create_dir` covers nothing. Mutants
/// DIR-DURABLE-AT-ONCE, SUBDIR-SYNC-COVERS-ENTRY, LOST-DIR-KEEPS-FILES.
#[test]
fn a_directory_is_lost_without_its_parents_sync() {
    // Which of the three places sync the root, and whether the store stays.
    for (at, stays) in [
        (None, false),
        (Some(0), false),
        (Some(1), true),
        (Some(2), true),
    ] {
        let mut s = sim(1, NONE);
        life(&mut s, |env| {
            let root = |n| {
                if at == Some(n) {
                    env.sync_dir("")
                } else {
                    Ok(())
                }
            };
            root(0)?;
            env.create_dir("wal-1")?;
            root(1)?;
            write(env, "wal-1/a", b"synced")?;
            env.sync_dir("wal-1")?;
            root(2)
        });
        assert_eq!(s.disk().dir_is_durable("/wal-1/"), stays);
        s.power_cut();
        assert_eq!(s.file_id("wal-1/a").unwrap().is_some(), stays, "{at:?}");
        life(&mut s, |env| {
            assert_eq!(env.exists("wal-1")?, stays);
            assert_eq!(env.list_dir("")?.len(), usize::from(stays));
            if stays {
                assert_eq!(read(env, "wal-1/a")?, b"synced");
                return Ok(());
            }
            assert!(matches!(
                env.list_dir("wal-1"),
                Err(EnvError::NotFound { .. })
            ));
            assert!(matches!(
                env.open("wal-1/a", OpenMode::CreateNew),
                Err(EnvError::NotFound { .. })
            ));
            // Made anew, it is another directory, with nothing in it.
            env.create_dir("wal-1")?;
            assert_eq!(env.list_dir("wal-1")?, [""; 0]);
            env.sync_dir("")
        });
        s.power_cut();
        assert!(s.disk().dir_exists("/wal-1/"));
        assert_eq!(s.file_id("wal-1/a").unwrap().is_some(), stays);
    }
}

/// The same under the default loss, a prefix of the root's operations: over 64
/// seeds an unsynced directory is sometimes lost and sometimes kept, and never
/// kept when a file made before it in the root is lost. A process crash loses
/// none.
#[test]
fn a_directory_is_one_of_the_roots_operations() {
    let (mut lost, mut kept) = (0, 0);
    for seed in 0..64 {
        let mut s = Sim::new(seed, HALF);
        let out = s.run_life(1, Some(5), |env, _| {
            env.open("before", OpenMode::CreateNew)?;
            env.create_dir("wal-1")?;
            env.create_dir("wal-2")?;
            env.open("after", OpenMode::CreateNew)?;
            env.sync_dir("")
        });
        assert!(out.crashed);
        life(&mut s, |env| {
            let all = ["after", "before", "wal-1", "wal-2"];
            assert_eq!(env.list_dir("")?, all);
            Ok(())
        });
        let dropped = s.power_cut();
        let disk = s.disk();
        let have = [
            disk.stat("/before").is_some(),
            disk.dir_exists("/wal-1/"),
            disk.dir_exists("/wal-2/"),
            disk.stat("/after").is_some(),
        ];
        let n = have.iter().filter(|h| **h).count();
        assert_eq!(have, [n > 0, n > 1, n > 2, n > 3], "seed {seed}");
        assert_eq!(dropped, 4 - n as u64);
        lost += usize::from(!have[1]);
        kept += usize::from(have[1]);
    }
    assert!(lost > 8 && kept > 8, "{lost} lost, {kept} kept");
}

/// A failed sync of the root loses the entry on the device alone: the view, a
/// second `create_dir`, every later sync and a process crash say nothing of
/// it, and the power cut takes the directory with what was synced in it. Only
/// a directory with another name is durable afterwards. Mutants
/// SYNC-DIR-HEALS-DIR, FAILED-SYNC-SPARES-DIR.
#[test]
fn a_failed_root_sync_loses_a_directory() {
    let mut s = sim(2, NONE);
    s.fail_syncs(&[1]);
    let out = s.run_life(1, Some(9), |env, _| {
        env.create_dir("wal-1")?;
        env.sync_dir("").expect_err("the armed sync");
        assert!(matches!(
            env.create_dir("wal-1"),
            Err(EnvError::AlreadyExists { .. })
        ));
        write(env, "wal-1/a", b"synced")?;
        env.sync_dir("wal-1")?;
        env.sync_dir("")?;
        env.yield_now("the crash")
    });
    assert!(out.crashed);
    assert_eq!(out.results, [Err(EnvError::Crashed)]);
    life(&mut s, |env| {
        assert_eq!(read(env, "wal-1/a")?, b"synced");
        env.sync_dir("wal-1")?;
        env.create_dir("wal-2")?;
        write(env, "wal-2/b", b"synced")?;
        env.sync_dir("wal-2")?;
        env.sync_dir("")
    });
    s.power_cut();
    life(&mut s, |env| {
        assert_eq!(env.list_dir("")?, ["wal-2"]);
        assert_eq!(read(env, "wal-2/b")?, b"synced");
        // The view is the device's again, so the first name works too.
        env.create_dir("wal-1")?;
        env.sync_dir("")
    });
    s.power_cut();
    assert_eq!(s.disk().root_dirs(), ["wal-1", "wal-2"]);
}

/// The names S-STORE §2.3 uses, side by side: they list sorted, a file handle
/// and its lock follow the renames, and the kinds are told apart in every
/// directory. One level is the model's limit.
#[test]
fn a_store_directory_holds_many_names() {
    const IDS: [&str; 3] = [
        "00000000000000000000000000000001",
        "0123456789abcdef0123456789abcdef",
        "fedcba9876543210fedcba9876543210",
    ];
    let mut s = sim(3, NONE);
    life(&mut s, |env| {
        let lock = env.open("creation.lock", OpenMode::CreateNew)?;
        lock.lock_exclusive()?;
        let again = env.open("creation.lock", OpenMode::ReadWrite)?;
        assert!(matches!(
            again.lock_exclusive(),
            Err(EnvError::Locked { .. })
        ));
        for id in IDS.iter().rev() {
            let (page, wal) = (format!("pages.{id}.new"), format!("wal-{id}"));
            write(env, &page, id.as_bytes())?;
            env.create_dir(&wal)?;
            let seg = format!("{wal}/0000000000000000.log");
            assert!(matches!(
                env.open(&seg, OpenMode::ReadWrite),
                Err(EnvError::NotFound { .. })
            ));
            write(env, &seg, id.as_bytes())?;
            env.sync_dir(&wal)?;
        }
        let mut want = vec!["creation.lock".to_string()];
        want.extend(IDS.map(|id| format!("pages.{id}.new")));
        want.extend(IDS.map(|id| format!("wal-{id}")));
        assert_eq!(env.list_dir("")?, want);
        // The name made again, as a first open does (§14 step 1).
        let new = format!("pages.{}.new", IDS[0]);
        let f = env.open(&new, OpenMode::ReadWrite)?;
        f.lock_exclusive()?;
        for (from, to) in [(&*new, "pages"), ("pages", &*new), (&*new, "pages")] {
            env.rename(from, to)?;
            let other = env.open(to, OpenMode::ReadWrite)?;
            assert!(matches!(other.lock_shared(), Err(EnvError::Locked { .. })));
        }
        env.sync_dir("")?;
        // Kinds and names.
        let [a, b, _] = IDS.map(|id| format!("wal-{id}"));
        let exists = |r: Result<(), EnvError>| {
            assert!(matches!(r, Err(EnvError::AlreadyExists { .. })), "{r:?}");
        };
        exists(env.create_dir(&a));
        exists(env.create_dir("pages"));
        exists(env.open(&a, OpenMode::CreateNew).map(drop));
        exists(env.rename("pages", &a));
        let is_dir = |r: Result<(), EnvError>| {
            let dir = std::io::ErrorKind::IsADirectory;
            assert!(
                matches!(r, Err(EnvError::Io { kind, .. }) if kind == dir),
                "{r:?}"
            );
        };
        is_dir(env.open(&a, OpenMode::ReadWrite).map(drop));
        is_dir(env.remove(&a));
        is_dir(env.rename(&a, "wal-x"));
        let refused = |r: Result<(), EnvError>| {
            assert!(matches!(r, Err(EnvError::InvalidPath { .. })), "{r:?}");
        };
        refused(env.create_dir(&format!("{a}/deeper")));
        refused(env.open(&format!("{a}/b/c"), OpenMode::CreateNew).map(drop));
        let log = "0000000000000000.log";
        refused(env.rename(&format!("{a}/{log}"), &format!("{b}/{log}")));
        assert!(!env.exists("wal-x")? && !env.exists("wal-x/a")?);
        Ok(())
    });
    s.power_cut();
    life(&mut s, |env| {
        for id in IDS {
            let seg = format!("wal-{id}/0000000000000000.log");
            assert_eq!(read(env, &seg)?, id.as_bytes());
        }
        assert_eq!(read(env, "pages")?, IDS[0].as_bytes());
        // The power cut gave every lock back.
        env.open("creation.lock", OpenMode::ReadWrite)?
            .lock_exclusive()
    });
}

/// A file removed and a directory made with its name, both unsynced: where the
/// remove is lost the directory is lost too, whatever its own draw was, since the
/// name is taken. Mutant DIR-KEPT-OVER-A-FILE.
#[test]
fn a_directory_takes_no_files_name() {
    let (mut files, mut dirs, mut neither) = (0, 0, 0);
    for seed in 0..64 {
        let mut s = sim(seed, HALF);
        life(&mut s, |env| {
            write(env, "a", b"synced")?;
            env.sync_dir("")
        });
        life(&mut s, |env| {
            env.remove("a")?;
            env.create_dir("a")
        });
        let dropped = s.power_cut();
        let (file, dir) = (s.disk().stat("/a").is_some(), s.disk().dir_exists("/a/"));
        match (file, dir, dropped) {
            (true, false, 2) => files += 1,
            (false, true, 0) => dirs += 1,
            (false, false, 1) => neither += 1,
            other => panic!("seed {seed}: {other:?}"),
        }
    }
    assert!(files > 8 && dirs > 4 && neither > 4);
}

/// `media_wal` damages durable writes in every directory, and none in the root.
/// Mutant MEDIA-ONE-DIR.
#[test]
fn media_wal_reaches_every_directory() {
    let mut hit = BTreeMap::new();
    for seed in 0..32 {
        let mut s = sim(seed, NONE);
        life(&mut s, |env| {
            write(env, "pages", &[1; 4096])?;
            for d in ["wal", "wal-1", "wal-2"] {
                env.create_dir(d)?;
                write(env, &format!("{d}/a"), &[2; 4096])?;
                env.sync_dir(d)?;
            }
            env.sync_dir("")
        });
        let faults = s.media_wal();
        assert!(!faults.is_empty());
        for f in faults {
            let of = ["wal", "wal-1", "wal-2"]
                .into_iter()
                .find(|d| s.file_id(&format!("{d}/a")).unwrap() == Some(f.inode));
            *hit.entry(of.expect("a file of the root")).or_insert(0) += 1;
        }
    }
    assert_eq!(hit.len(), 3, "{hit:?}");
}

// ---- a creation in small ----

/// What a creation leaves out or does otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// Nothing: S-STORE §2.3's steps 0 to 5.
    Whole,
    /// Step 2 without the store directory's sync (CREATE-DIR-UNSYNCED).
    DirUnsynced,
    /// Step 2 without the WAL directory's.
    SegmentUnsynced,
    /// Step 5 without the store directory's.
    NameUnsynced,
    /// Names without an id, and what is there is used (CREATE-TAKES-OVER).
    TakesOver,
}

const PAGE: [u8; 1024] = [0xA5; 1024];

/// S-STORE §2.3 in small, without locks: one creation at a time runs here.
fn create(env: &SimEnv, id: u64, fault: Fault) -> Result<(), EnvError> {
    let over = fault == Fault::TakesOver;
    let (new, wal) = match over {
        true => ("pages.new".to_string(), "wal".to_string()),
        false => (format!("pages.{id}.new"), format!("wal-{id}")),
    };
    let open = |p: &str| match env.open(p, OpenMode::CreateNew) {
        Err(EnvError::AlreadyExists { .. }) if over => env.open(p, OpenMode::ReadWrite),
        r => r,
    };
    let page = open(&new)?;
    match env.create_dir(&wal) {
        Err(EnvError::AlreadyExists { .. }) if over => {}
        r => r?,
    }
    if fault != Fault::DirUnsynced {
        env.sync_dir("")?;
    }
    let seg = open(&format!("{wal}/0"))?;
    seg.set_len(4096)?;
    seg.sync_all()?;
    if fault != Fault::SegmentUnsynced {
        env.sync_dir(&wal)?;
    }
    // Which WAL directory is this file's: §2 takes it from the file.
    page.write_at(0, &PAGE)?;
    page.write_at(1024, &id.to_be_bytes())?;
    page.sync_all()?;
    env.rename(&new, "pages")?;
    if fault != Fault::NameUnsynced {
        env.sync_dir("")?;
    }
    Ok(())
}

/// What a power cut left: a page file that has its name is whole, and so is its
/// WAL (I-CREATE-WHOLE); and a creation that returned left one.
fn judge(s: &mut Sim, returned: bool, fault: Fault) -> Result<(), String> {
    let found = Mutex::new(Err(String::new()));
    life(s, |env| {
        *found.lock().unwrap() = match read(env, "pages") {
            Err(EnvError::NotFound { .. }) if returned => Err("no page file".to_string()),
            Err(EnvError::NotFound { .. }) => Ok(()),
            Err(e) => return Err(e),
            Ok(b) if b.len() != 1032 || b[..1024] != PAGE => Err("a torn page file".to_string()),
            Ok(b) => {
                let id = u64::from_be_bytes(b[1024..].try_into().unwrap());
                let wal = match fault {
                    Fault::TakesOver => "wal".to_string(),
                    _ => format!("wal-{id}"),
                };
                match read(env, &format!("{wal}/0")) {
                    Ok(seg) if seg.len() == 4096 => Ok(()),
                    Ok(_) => Err("a short segment".to_string()),
                    Err(EnvError::NotFound { .. }) if env.exists(&wal)? => {
                        Err("no segment".to_string())
                    }
                    Err(EnvError::NotFound { .. }) => Err("no WAL directory".to_string()),
                    Err(e) => return Err(e),
                }
            }
        };
        Ok(())
    });
    found.into_inner().unwrap()
}

/// One creation, cut at each of its calls or with one of its syncs failing, and
/// in half the runs, if it did not get as far as the name, another one after it;
/// then a power cut. The broken stores, by what is wrong.
fn broken_stores(fault: Fault) -> BTreeMap<String, u32> {
    let mut broken = BTreeMap::new();
    let calls = {
        let mut s = sim(0, HALF);
        life(&mut s, |env| create(env, 1, fault)).yields
    };
    for seed in 0..40 {
        for at in 0..=calls + 4 {
            let mut s = sim(seed * 100 + at, HALF);
            // A cut at call `at`, or, past the last call, a failing sync.
            let crash = (1..=calls).contains(&at).then_some(at);
            if at > calls {
                s.fail_syncs(&[at - calls]);
            }
            let mut out = s.run_life(1, crash, |env, _| create(env, 1, fault));
            if seed % 2 == 1 && s.file_id("pages").unwrap().is_none() {
                out = life(&mut s, |env| create(env, 2, fault));
            }
            s.power_cut();
            if let Err(e) = judge(&mut s, out.results[0].is_ok(), fault) {
                *broken.entry(e).or_insert(0) += 1;
            }
        }
    }
    eprintln!("{fault:?}: {broken:?}");
    broken
}

/// The loss can really occur, and only where a sync is missing: S-STORE §2.3's
/// creation leaves no broken store in any run, and each form without one of its
/// syncs, or with names that are taken over, leaves some. `no WAL directory` is
/// what no SimEnv could show before this card.
#[test]
fn a_creation_is_whole_only_with_every_sync() {
    assert_eq!(broken_stores(Fault::Whole), BTreeMap::new());
    for (fault, what) in [
        (Fault::DirUnsynced, "no WAL directory"),
        (Fault::TakesOver, "no WAL directory"),
        (Fault::SegmentUnsynced, "no segment"),
        (Fault::NameUnsynced, "no page file"),
    ] {
        let broken = broken_stores(fault);
        assert!(broken.get(what).is_some_and(|n| *n > 3), "{fault:?}");
    }
}

// ---- the model ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Entry {
    File(usize),
    Dir,
}

/// A name taken away, a name given, or both at once: a rename.
type NameOp = (Option<String>, Option<(String, Entry)>);
type Names = BTreeMap<String, Entry>;

/// One directory's names as the tasks see them and as the device has them.
#[derive(Debug, Default, Clone)]
struct ModelDir {
    view: Names,
    device: Names,
    log: Vec<NameOp>,
}

impl ModelDir {
    fn apply(names: &mut Names, op: &NameOp) {
        if let Some(n) = &op.0 {
            names.remove(n);
        }
        if let Some((n, e)) = &op.1 {
            names.insert(n.clone(), *e);
        }
    }

    fn change(&mut self, op: NameOp) {
        Self::apply(&mut self.view, &op);
        self.log.push(op);
    }

    fn settle(&mut self, reaches: bool) {
        for op in std::mem::take(&mut self.log) {
            if reaches {
                Self::apply(&mut self.device, &op);
            }
        }
    }
}

/// Random makings of directories and files, renames, removes and directory
/// syncs over few names in the root and in its directories, some syncs
/// failing; process crashes and power cuts between. After each life and each
/// cut the view and the device are the model's, name for name, in every
/// directory. A name that was a file's may become a directory's, also where the
/// device never heard of the remove.
#[test]
fn directories_model() {
    let (mut cuts_with_loss, mut failed, mut turned) = (0, 0, 0);
    for seed in 0..200u64 {
        let keep = seed % 3 == 2;
        let mut s = sim(seed, if keep { KEEP } else { NONE });
        // By directory: "" and the root's.
        let mut state = Mutex::new(BTreeMap::from([(String::new(), ModelDir::default())]));
        let mut r = Rng::new(seed ^ 0xD1);
        for l in 0..8 {
            let plan: Vec<[u64; 4]> = (0..30)
                .map(|_| [r.below(12), r.below(4), r.below(4), r.below(4)])
                .collect();
            let armed: Vec<u64> = (0..r.below(3)).map(|_| 1 + r.below(5)).collect();
            s.fail_syncs(&armed);
            let crash = (r.below(3) == 0).then(|| 1 + r.below(30));
            let counts = Mutex::new((0u64, 0u64));
            let out = s.run_life(1, crash, |env, _| {
                for &[what, d, p, q] in &plan {
                    // Half of the calls are in the root.
                    let dir = if d < 2 {
                        String::new()
                    } else {
                        format!("n{}", d - 2)
                    };
                    let at = |n: u64| match dir.as_str() {
                        "" => format!("n{n}"),
                        d => format!("{d}/n{n}"),
                    };
                    let (name, to) = (format!("n{p}"), format!("n{q}"));
                    let change = |op: NameOp| {
                        state.lock().unwrap().get_mut(&dir).unwrap().change(op);
                    };
                    let done = match what {
                        0..=2 => env.create_dir(&at(p)).map(|()| {
                            if state.lock().unwrap()[""].device.contains_key(&name) {
                                counts.lock().unwrap().1 += 1;
                            }
                            change((None, Some((name.clone(), Entry::Dir))));
                            let mut m = state.lock().unwrap();
                            m.insert(name.clone(), ModelDir::default());
                        }),
                        3..=5 => env.open(&at(p), OpenMode::CreateNew).map(|f| {
                            change((None, Some((name, Entry::File(f.id())))));
                        }),
                        6 | 7 => env.remove(&at(p)).map(|()| change((Some(name), None))),
                        8 => env.rename(&at(p), &at(q)).map(|()| {
                            let e = state.lock().unwrap()[&dir].view[&name];
                            change((Some(name), Some((to, e))));
                        }),
                        _ => match env.sync_dir(&dir) {
                            Err(EnvError::NotFound { .. }) => Ok(()),
                            Err(EnvError::Io {
                                kind: std::io::ErrorKind::NotADirectory,
                                ..
                            }) => Ok(()),
                            Err(EnvError::Crashed) => Err(EnvError::Crashed),
                            r => {
                                let n = &mut counts.lock().unwrap().0;
                                *n += 1;
                                assert_eq!(r.is_err(), armed.contains(n), "{r:?}");
                                let mut m = state.lock().unwrap();
                                m.get_mut(&dir).unwrap().settle(r.is_ok() || keep);
                                Ok(())
                            }
                        },
                    };
                    // The other answers changed nothing, which the comparison
                    // below holds them to.
                    if done == Err(EnvError::Crashed) {
                        return done;
                    }
                }
                Ok(())
            });
            assert!(!out.panicked && out.halts.is_empty(), "{seed} {l}");
            let (syncs, turns) = counts.into_inner().unwrap();
            assert_eq!(out.syncs, syncs);
            failed += armed.iter().filter(|a| **a <= syncs).count();
            turned += turns;
            let m = state.get_mut().unwrap();
            if r.below(3) == 0 {
                s.power_cut();
                m.values_mut().for_each(|d| d.settle(keep));
                let device = m[""].device.clone();
                let before = m.len();
                m.retain(|n, _| n.is_empty() || device.get(n) == Some(&Entry::Dir));
                cuts_with_loss += usize::from(m.len() < before);
                m.values_mut().for_each(|d| d.view = d.device.clone());
            }
            let m = &*m;
            let disk = s.disk();
            let entries = |of: &Names, dir: bool| -> Vec<String> {
                let is = |e: &Entry| (*e == Entry::Dir) == dir;
                let of = of.iter().filter(|(_, e)| is(e));
                of.map(|(n, _)| n.clone()).collect()
            };
            assert_eq!(disk.root_dirs(), entries(&m[""].view, true), "{seed} {l}");
            for (name, d) in m {
                let path = if name.is_empty() {
                    "/".into()
                } else {
                    format!("/{name}/")
                };
                let durable = name.is_empty() || m[""].device.get(name) == Some(&Entry::Dir);
                assert_eq!(disk.dir_is_durable(&path), durable, "{seed} {l} {name}");
                assert_eq!(disk.dir_names(&path), entries(&d.view, false), "{seed} {l}");
                let files: Names = (disk.durable_dir_bindings(&path).into_iter())
                    .map(|(n, id)| (n, Entry::File(id)))
                    .collect();
                let mut want = d.device.clone();
                want.retain(|_, e| *e != Entry::Dir);
                assert_eq!(files, want, "{seed} {l} {name}");
            }
        }
    }
    assert!(
        cuts_with_loss > 50 && failed > 100 && turned > 10,
        "{cuts_with_loss} cuts lost a directory, {failed} syncs failed, {turned} names turned"
    );
}
