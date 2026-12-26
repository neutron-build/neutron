//! Failed syncs (card ENV-SYNCFAIL-1): `Sim::fail_syncs`, S-ENV "Failed
//! syncs" and `disk.rs` F-SYNC. Each test names the mutant it kills.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use nucleus_env::rng::Rng;
use nucleus_env::sim::{
    DirLoss, DiskEvent, FaultKnobs, LifeOutcome, MediaFault, MediaKind, Sim, SimEnv,
};
use nucleus_env::{Env, EnvError, File, OpenMode};
use std::collections::BTreeMap;
use std::sync::Mutex;

/// Every unsynced sector, length and operation is lost.
const NONE: FaultKnobs = FaultKnobs {
    keep_latest_pm: 0,
    tear_pm: 0,
};
/// Every unsynced sector and operation is kept, a length only with its data.
const KEEP: FaultKnobs = FaultKnobs {
    keep_latest_pm: 1000,
    tear_pm: 0,
};
/// Every sector is drawn: latest, some earlier state, or the device's.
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

/// A file `f` of `len` bytes `fill`, durable with its name.
fn durable_file(s: &mut Sim, len: usize, fill: u8) {
    life(s, |env| {
        let f = env.open("f", OpenMode::CreateNew)?;
        f.write_at(0, &vec![fill; len])?;
        f.sync_all()?;
        env.sync_dir("")
    });
}

fn is_sync_failure<T>(r: Result<T, EnvError>, want: &str) {
    match r {
        Err(EnvError::Io { op, detail, .. }) => {
            assert_eq!((op, detail.as_str()), (want, "simulated sync failure"));
        }
        _ => panic!("{want} did not fail as armed"),
    }
}

fn contents(s: &mut Sim) -> Vec<u8> {
    let got = Mutex::new(Vec::new());
    life(s, |env| {
        let f = env.open("f", OpenMode::Read)?;
        let mut b = vec![0u8; f.len()? as usize];
        let n = f.read_at(0, &mut b)?;
        assert_eq!(n, b.len());
        *got.lock().unwrap() = b;
        Ok(())
    });
    got.into_inner().unwrap()
}

fn wal_names(s: &mut Sim) -> Vec<String> {
    let got = Mutex::new(Vec::new());
    life(s, |env| {
        *got.lock().unwrap() = env.list_dir("wal")?;
        Ok(())
    });
    got.into_inner().unwrap()
}

/// The loss, for both file syncs: the view keeps the write, a later sync of
/// either kind succeeds, in this life and in the next, and the power cut
/// shows the old bytes. SYNC-FAIL-KEEPS-VOLATILE, SYNC-ALL-HEALS and
/// SYNC-FAIL-REVERTS-VIEW fail it.
#[test]
fn sync_fail_loses_under_a_later_success() {
    for all in [false, true] {
        for later_all in [false, true] {
            for restart in [false, true] {
                let mut s = sim(1, NONE);
                durable_file(&mut s, 1024, 1);
                s.fail_syncs(&[1]);
                let out = life(&mut s, |env| {
                    let f = env.open("f", OpenMode::ReadWrite)?;
                    f.write_at(0, &[2; 1024])?;
                    is_sync_failure(
                        if all { f.sync_all() } else { f.sync_data() },
                        if all { "sync_all" } else { "sync_data" },
                    );
                    let mut b = [0u8; 1024];
                    f.read_at(0, &mut b)?;
                    assert_eq!(b, [2; 1024], "the view keeps the write");
                    if restart {
                        return Ok(());
                    }
                    if later_all {
                        f.sync_all()
                    } else {
                        f.sync_data()
                    }
                });
                assert_eq!(out.syncs, if restart { 1 } else { 2 });
                if restart {
                    // The life ended with no power cut: a process crash.
                    let out = life(&mut s, |env| {
                        let f = env.open("f", OpenMode::ReadWrite)?;
                        let mut b = [0u8; 1024];
                        f.read_at(0, &mut b)?;
                        assert_eq!(b, [2; 1024], "the page cache survives");
                        if later_all {
                            f.sync_all()
                        } else {
                            f.sync_data()
                        }
                    });
                    assert_eq!(out.syncs, 1);
                }
                s.power_cut();
                assert_eq!(contents(&mut s), [1; 1024], "{all} {later_all} {restart}");
            }
        }
    }
}

/// The same bytes written again and synced are durable, and only they:
/// LOST-CLEARED-WHOLE fails it.
#[test]
fn sync_fail_is_healed_by_a_new_write_alone() {
    for all in [false, true] {
        let mut s = sim(2, NONE);
        durable_file(&mut s, 2048, 1);
        s.fail_syncs(&[1]);
        life(&mut s, |env| {
            let f = env.open("f", OpenMode::ReadWrite)?;
            f.write_at(0, &[2; 2048])?;
            is_sync_failure(f.sync_data(), "sync_data");
            f.write_at(512, &[2; 1024])?;
            if all { f.sync_all() } else { f.sync_data() }
        });
        s.power_cut();
        let want: Vec<u8> = [[1u8; 512], [2; 512], [2; 512], [1; 512]].concat();
        assert_eq!(contents(&mut s), want);
    }
}

/// Lengths: a growth lost by a failed sync of either kind stays lost under a
/// later `sync_all` and under a `set_len` to the length the view shows; a cut
/// followed by a growth is durable, and so is data written past the
/// device's end, with the length it needs. LEN-SAME-HEALS and
/// LOST-LEN-CUTS-DATA fail it.
#[test]
fn sync_fail_loses_a_length() {
    // What the next life does before its `sync_all`, and the length after
    // the power cut.
    type Step = fn(&dyn File) -> Result<(), EnvError>;
    let cases: [(Step, usize); 5] = [
        (|_| Ok(()), 512),
        (|f| f.set_len(4096), 512),
        (|f| f.set_len(512).and_then(|()| f.set_len(4096)), 4096),
        (|f| f.write_at(1024, &[3; 512]), 1536),
        (|f| f.set_len(2048), 2048),
    ];
    for (i, (step, want)) in cases.iter().chain(&cases).enumerate() {
        let (n, all) = (i % cases.len(), i < cases.len());
        let mut s = sim(3, NONE);
        durable_file(&mut s, 512, 1);
        s.fail_syncs(&[1]);
        life(&mut s, |env| {
            let f = env.open("f", OpenMode::ReadWrite)?;
            f.set_len(4096)?;
            if all {
                is_sync_failure(f.sync_all(), "sync_all");
            } else {
                is_sync_failure(f.sync_data(), "sync_data");
            }
            Ok(())
        });
        life(&mut s, |env| {
            let f = env.open("f", OpenMode::ReadWrite)?;
            assert_eq!(f.len()?, 4096);
            step(&f)?;
            f.sync_all()
        });
        s.power_cut();
        let got = contents(&mut s);
        assert_eq!(got.len(), *want, "case {n} {all}");
        assert_eq!(got[..512], [1; 512]);
        if n == 3 {
            assert_eq!(got[1024..], [3; 512]);
        }
    }
}

/// Lost bytes that a cut takes off and a growth gives back are zeros, durable
/// like any new length; those below the cut stay lost. CUT-STAYS-LOST fails
/// it. But when the cut and the growth were themselves under the failed sync,
/// their zeros are lost like written bytes. CUT-ZEROS-HEAL fails it.
#[test]
fn sync_fail_then_a_cut() {
    let mut s = sim(8, NONE);
    durable_file(&mut s, 1024, 1);
    s.fail_syncs(&[1]);
    life(&mut s, |env| {
        let f = env.open("f", OpenMode::ReadWrite)?;
        f.write_at(0, &[2; 1024])?;
        is_sync_failure(f.sync_all(), "sync_all");
        f.set_len(512)?;
        f.set_len(1024)?;
        f.sync_all()
    });
    s.power_cut();
    assert_eq!(contents(&mut s), [[1u8; 512], [0; 512]].concat());

    for all in [false, true] {
        let mut s = sim(8, NONE);
        durable_file(&mut s, 1024, 1);
        s.fail_syncs(&[1]);
        life(&mut s, |env| {
            let f = env.open("f", OpenMode::ReadWrite)?;
            f.set_len(512)?;
            f.set_len(1024)?;
            is_sync_failure(
                if all { f.sync_all() } else { f.sync_data() },
                if all { "sync_all" } else { "sync_data" },
            );
            f.sync_all()
        });
        assert_eq!(contents(&mut s), [[1u8; 512], [0; 512]].concat());
        s.power_cut();
        assert_eq!(contents(&mut s), [1; 1024], "{all}");
    }
}

/// A shrink lost by a failed sync: the device keeps the length and the
/// bytes past the cut, under a later `sync_all` too. LOST-SHRINK-ZEROS
/// fails it.
#[test]
fn sync_fail_loses_a_shrink() {
    let mut s = sim(6, NONE);
    durable_file(&mut s, 1024, 1);
    s.fail_syncs(&[1]);
    life(&mut s, |env| {
        let f = env.open("f", OpenMode::ReadWrite)?;
        f.set_len(512)?;
        is_sync_failure(f.sync_all(), "sync_all");
        assert_eq!(f.len()?, 512);
        f.sync_all()
    });
    s.power_cut();
    assert_eq!(contents(&mut s), [1; 1024]);
}

/// The bytes after a LOST media fault on the file's newest durable write,
/// which must be `fill`; `writes` are the durable writes there must be.
fn lose_newest(s: &mut Sim, writes: usize, fill: u8) -> Vec<u8> {
    let id = s.file_id("f").unwrap().unwrap();
    let all = s.disk().dwrites_of(id);
    assert_eq!(all.len(), writes, "a failed sync covers none");
    let w = all.last().unwrap().clone();
    assert!(w.bytes.iter().all(|&b| b == fill));
    s.media_one(&MediaFault {
        inode: id,
        off: w.off,
        len: w.bytes.len() as u64,
        bytes: w.bytes,
        pre: w.pre,
        kind: MediaKind::Lost,
    });
    contents(s)
}

/// A LOST media fault on a write made after a loss restores what the device
/// held: not the lost bytes (LOST-FAULT-FROM-VIEW fails it), the write before
/// it if there was one (WRITE-STAYS-LOST), the zeros of a cut made since
/// (CUT-STAYS-LOST), and past a lost shrink the bytes cut off.
#[test]
fn sync_fail_then_a_media_fault() {
    type Step = fn(&dyn File) -> Result<(), EnvError>;
    let cases: [(Step, usize, u8); 3] = [
        (|_| Ok(()), 2, 1),
        (|f| f.write_at(0, &[4; 512]), 3, 4),
        (|f| f.set_len(0).and_then(|()| f.set_len(512)), 2, 0),
    ];
    for (step, writes, want) in cases {
        let mut s = sim(7, NONE);
        durable_file(&mut s, 512, 1);
        s.fail_syncs(&[1]);
        life(&mut s, |env| {
            let f = env.open("f", OpenMode::ReadWrite)?;
            f.write_at(0, &[2; 512])?;
            is_sync_failure(f.sync_data(), "sync_data");
            step(&f)?;
            f.write_at(0, &[3; 512])?;
            f.sync_all()
        });
        assert_eq!(lose_newest(&mut s, writes, 3), [want; 512]);
    }
    let mut s = sim(7, NONE);
    durable_file(&mut s, 1024, 1);
    s.fail_syncs(&[1]);
    life(&mut s, |env| {
        let f = env.open("f", OpenMode::ReadWrite)?;
        f.set_len(512)?;
        is_sync_failure(f.sync_all(), "sync_all");
        f.write_at(512, &[3; 512])?;
        f.sync_data()
    });
    assert_eq!(lose_newest(&mut s, 2, 3), [1; 1024]);
}

/// Directories (S-SIGMA-F9's case): the failed sync of one making loses its
/// name, the next making's sync succeeds, and the power cut takes the first
/// one away; so for a remove and a rename. A name made again is durable.
/// SYNC-DIR-HEALS fails it.
#[test]
fn sync_fail_loses_names() {
    let mut s = sim(4, NONE);
    life(&mut s, |env| {
        env.create_dir("wal")?;
        env.sync_dir("")?;
        for n in ["wal/a", "wal/b"] {
            env.open(n, OpenMode::CreateNew)?;
        }
        env.sync_dir("wal")
    });
    s.fail_syncs(&[1]);
    life(&mut s, |env| {
        env.open("wal/c", OpenMode::CreateNew)?;
        env.open("wal/d", OpenMode::CreateNew)?;
        env.remove("wal/a")?;
        env.rename("wal/b", "wal/b2")?;
        is_sync_failure(env.sync_dir("wal"), "sync_dir");
        assert_eq!(env.list_dir("wal")?, ["b2", "c", "d"]);
        env.sync_dir("wal")
    });
    life(&mut s, |env| {
        env.open("wal/e", OpenMode::CreateNew)?;
        env.remove("wal/d")?;
        env.open("wal/d", OpenMode::CreateNew)?;
        env.sync_dir("wal")
    });
    s.power_cut();
    assert_eq!(wal_names(&mut s), ["a", "b", "d", "e"]);
    // After the power cut the view is the device's: nothing is lost any more.
    life(&mut s, |env| {
        env.remove("wal/a")?;
        env.sync_dir("wal")
    });
    s.power_cut();
    assert_eq!(wal_names(&mut s), ["b", "d", "e"]);

    // A lost rename, then a durable one of the same file: the device has the
    // oldest name beside the newest, for one file. The other directory's
    // names and the files' own syncs are not touched.
    s.fail_syncs(&[2]);
    life(&mut s, |env| {
        env.rename("wal/b", "wal/b2")?;
        let f = env.open("wal/b2", OpenMode::ReadWrite)?;
        f.write_at(0, &[7])?;
        f.sync_all()?;
        env.open("g", OpenMode::CreateNew)?;
        is_sync_failure(env.sync_dir("wal"), "sync_dir");
        env.sync_dir("")?;
        env.rename("wal/b2", "wal/b3")
    });
    life(&mut s, |env| env.sync_dir("wal"));
    assert_eq!(wal_names(&mut s), ["b3", "d", "e"]);
    s.power_cut();
    assert_eq!(wal_names(&mut s), ["b", "b3", "d", "e"]);
    assert!(s.file_id("g").unwrap().is_some());
    let b = s.file_id("wal/b").unwrap().unwrap();
    assert_eq!(s.file_id("wal/b3").unwrap(), Some(b));
    assert_eq!(s.disk().durable_read(b, 0, 1), [7]);
}

/// The numbering: the three syncs count together, from 1 in each life, and
/// a refused one does not count; exactly the armed ones fail, and arming
/// lasts one life. SYNC-FAIL-STAYS-ARMED fails it.
#[test]
fn sync_fail_numbers_the_syncs_of_one_life() {
    let mut s = sim(5, NONE);
    let round = |env: &SimEnv| -> Vec<bool> {
        let f = env.open("f", OpenMode::ReadWrite).unwrap();
        assert!(matches!(
            env.open("f", OpenMode::Read).unwrap().sync_all(),
            Err(EnvError::ReadOnly { .. })
        ));
        assert!(matches!(
            env.sync_dir("wal"),
            Err(EnvError::NotFound { .. })
        ));
        [f.sync_data(), f.sync_all(), env.sync_dir(""), f.sync_data()]
            .iter()
            .map(Result::is_err)
            .collect()
    };
    durable_file(&mut s, 1, 1);
    s.fail_syncs(&[4]);
    s.fail_syncs(&[1, 3, 9]);
    for want in [[true, false, true, false], [false; 4]] {
        let out = life(&mut s, |env| {
            assert_eq!(round(env), want);
            Ok(())
        });
        assert_eq!(out.syncs, 4);
        // An observer sees a failed file sync issued and never returned.
        let events = &s.disk().events;
        let count = |f: fn(&DiskEvent) -> bool| events.iter().filter(|e| f(e)).count();
        assert_eq!(count(|e| matches!(e, DiskEvent::SyncIssued { .. })), 3);
        let returned = count(|e| {
            matches!(
                e,
                DiskEvent::SyncReturned { .. } | DiskEvent::SyncDirReturned { .. }
            )
        });
        assert_eq!(returned, want.iter().filter(|failed| !**failed).count());
    }
}

/// Seeded and partial: the same seed leaves the same device, some seeds
/// keep a sector and lose another, no byte is one that was never written
/// there, and the syncs' stream moves no other: the schedule, `rand` and a
/// later power cut's draws are those of the run without the failure.
/// SYNC-FAIL-DRAWS-CRASH fails it.
#[test]
fn sync_fail_is_seeded_and_alone() {
    let run = |seed: u64, fail: bool| {
        let mut s = sim(seed, HALF);
        durable_file(&mut s, 4096, 1);
        if fail {
            s.fail_syncs(&[1]);
        }
        let rands = Mutex::new(Vec::new());
        let out = s.run_life(2, None, |env, t| {
            if t == 1 {
                let f = env.open("f", OpenMode::ReadWrite)?;
                f.write_at(0, &[2; 4096])?;
                assert_eq!(f.sync_data().is_err(), fail);
            }
            let r = env.rand();
            rands.lock().unwrap().push(r);
            Ok(())
        });
        // The first power cut finds nothing volatile in either run.
        s.power_cut();
        let first = contents(&mut s);
        life(&mut s, |env| {
            let f = env.open("f", OpenMode::ReadWrite)?;
            f.write_at(0, &[1; 4096])?;
            f.sync_all()?;
            f.write_at(0, &[3; 4096])
        });
        s.power_cut();
        let second = contents(&mut s);
        (first, second, out.trace, rands.into_inner().unwrap())
    };
    let mut mixed = 0;
    for seed in 0..64 {
        let failed = run(seed, true);
        assert_eq!(failed, run(seed, true), "seed {seed}");
        let clean = run(seed, false);
        assert_eq!(clean.0, [2; 4096]);
        assert_eq!(
            (&failed.1, &failed.2, &failed.3),
            (&clean.1, &clean.2, &clean.3)
        );
        assert!(failed.0.chunks(512).all(|c| c == [1; 512] || c == [2; 512]));
        mixed += u32::from(failed.0.contains(&1) && failed.0.contains(&2));
    }
    assert!(mixed > 32, "{mixed} of 64 seeds kept a part");
}

/// A change of one file since its last `sync_all` or failed sync.
enum Change {
    Write(usize, Vec<u8>),
    Len(usize, usize),
}

/// One file of the model: what a reader sees, and the device. The device is
/// never derived from the view: a `sync_all` replays the changes since the
/// last sync that covered them, or failed to, over what the device held then.
#[derive(Default)]
struct ModelFile {
    view: Vec<u8>,
    /// The device's bytes and length; bytes past the length are not part of
    /// the file until a later write's sync takes the length over them.
    raw: Vec<u8>,
    len: usize,
    base: Vec<u8>,
    log: Vec<Change>,
    /// How much of `log` a `sync_data` has written.
    written: usize,
}

impl ModelFile {
    fn put(to: &mut Vec<u8>, off: usize, bytes: &[u8]) {
        to.resize(to.len().max(off + bytes.len()), 0);
        to[off..off + bytes.len()].copy_from_slice(bytes);
    }

    fn write(&mut self, off: usize, bytes: Vec<u8>) {
        if off + bytes.len() > self.view.len() {
            self.set_len(off + bytes.len());
        }
        Self::put(&mut self.view, off, &bytes);
        self.log.push(Change::Write(off, bytes));
    }

    fn set_len(&mut self, n: usize) {
        if n != self.view.len() {
            self.log.push(Change::Len(self.view.len(), n));
            self.view.resize(n, 0);
        }
    }

    /// The writes not yet on the device go there; the end of the last one.
    fn write_out(&mut self) -> usize {
        let mut end = 0;
        for c in &self.log[self.written..] {
            if let Change::Write(off, bytes) = c {
                Self::put(&mut self.raw, *off, bytes);
                end = end.max(off + bytes.len());
            }
        }
        self.written = self.log.len();
        end
    }

    fn sync_data(&mut self) {
        let end = self.write_out().min(self.view.len());
        self.len = self.len.max(end);
    }

    fn sync_all(&mut self) {
        let mut d = std::mem::take(&mut self.base);
        for c in &self.log {
            match c {
                Change::Write(off, bytes) => Self::put(&mut d, *off, bytes),
                Change::Len(from, to) => {
                    d.truncate(*from.min(to));
                    d.resize(*to, 0);
                }
            }
        }
        self.len = d.len();
        self.raw = d;
        self.settle();
    }

    /// A failed sync, or a power cut before the view goes.
    fn fail(&mut self, keep: bool) {
        if keep {
            self.len = self.write_out().max(self.len);
        }
        self.settle();
    }

    fn settle(&mut self) {
        self.raw.resize(self.len, 0);
        self.base = self.raw.clone();
        self.log.clear();
        self.written = 0;
    }
}

/// A name taken away, a name given, or both at once: a rename.
type NameOp = (Option<String>, Option<(String, usize)>);

/// The model of the disk: its files by `FileId`, and the names in `wal/`.
#[derive(Default)]
struct Model {
    files: Vec<ModelFile>,
    view: BTreeMap<String, usize>,
    device: BTreeMap<String, usize>,
    /// Since the last `sync_dir`, or failed one.
    log: Vec<NameOp>,
    syncs: u64,
    failed: usize,
}

impl Model {
    fn name(&mut self, gone: Option<&str>, new: Option<(&str, usize)>) {
        let op = (gone.map(String::from), new.map(|(n, i)| (n.to_string(), i)));
        Self::apply(&mut self.view, &op);
        self.log.push(op);
    }

    fn apply(names: &mut BTreeMap<String, usize>, op: &NameOp) {
        if let Some(n) = &op.0 {
            names.remove(n);
        }
        if let Some((n, i)) = &op.1 {
            names.insert(n.clone(), *i);
        }
    }

    fn sync_dir(&mut self, reaches: bool) {
        for op in std::mem::take(&mut self.log) {
            if reaches {
                Self::apply(&mut self.device, &op);
            }
        }
    }

    /// Whether this sync failed, checked against the armed numbers.
    fn failed(&mut self, r: Result<(), EnvError>, op: &str, armed: &[u64]) -> bool {
        self.syncs += 1;
        let fails = armed.contains(&self.syncs);
        if fails {
            is_sync_failure(r, op);
            self.failed += 1;
        } else {
            r.unwrap();
        }
        fails
    }
}

/// One random operation of a task; `Err` once the life has crashed. The
/// model moves when the call has returned: the task still holds the baton,
/// so the model's order is the disk's.
fn model_op(
    env: &SimEnv,
    state: &Mutex<(Model, Rng)>,
    armed: &[u64],
    keep: bool,
) -> Result<(), EnvError> {
    let (what, p, q, off, n, fill) = {
        let r = &mut state.lock().unwrap().1;
        let mut name = || format!("n{}", r.below(4));
        let (p, q) = (name(), name());
        (r.below(12), p, q, r.below(3000), r.below(1500), r.below(9))
    };
    let (wp, wq) = (format!("wal/{p}"), format!("wal/{q}"));
    let model = || state.lock().unwrap();
    if what == 0 {
        let r = env.sync_dir("wal");
        if matches!(r, Err(EnvError::Crashed)) {
            return r;
        }
        let m = &mut model().0;
        let failed = m.failed(r, "sync_dir", armed);
        m.sync_dir(!failed || keep);
        return Ok(());
    }
    if what <= 2 {
        let r = if what == 1 {
            env.rename(&wp, &wq)
        } else {
            env.remove(&wp)
        };
        match r {
            Ok(()) => {
                let m = &mut model().0;
                let id = m.view[&p];
                m.name(Some(&p), (what == 1).then_some((&q, id)));
            }
            Err(EnvError::NotFound { .. } | EnvError::AlreadyExists { .. }) => {}
            Err(e) => return Err(e),
        }
        return Ok(());
    }
    let f = match env.open(&wp, OpenMode::ReadWrite) {
        Err(EnvError::NotFound { .. }) => match env.open(&wp, OpenMode::CreateNew) {
            Ok(f) => {
                let m = &mut model().0;
                assert_eq!(f.id(), m.files.len());
                m.files.push(ModelFile::default());
                m.name(None, Some((&p, f.id())));
                f
            }
            // The other task made it first.
            Err(EnvError::AlreadyExists { .. }) => return Ok(()),
            Err(e) => return Err(e),
        },
        r => r?,
    };
    match what {
        3..=6 => {
            let bytes = vec![fill as u8; n as usize + 1];
            f.write_at(off, &bytes)?;
            model().0.files[f.id()].write(off as usize, bytes);
        }
        7 | 8 => {
            // One in three keeps the length the file has.
            let to = if fill < 3 { f.len()? } else { off };
            f.set_len(to)?;
            model().0.files[f.id()].set_len(to as usize);
        }
        _ => {
            let all = what < 11;
            let r = if all { f.sync_all() } else { f.sync_data() };
            if matches!(r, Err(EnvError::Crashed)) {
                return r;
            }
            let m = &mut model().0;
            let failed = m.failed(r, if all { "sync_all" } else { "sync_data" }, armed);
            let file = &mut m.files[f.id()];
            match (failed, all) {
                (true, _) => file.fail(keep),
                (false, true) => file.sync_all(),
                (false, false) => file.sync_data(),
            }
        }
    }
    Ok(())
}

/// Two tasks on four names of one directory: writes, cuts, growths, renames,
/// removes and the three syncs, any of which may fail, several in one life;
/// process crashes and power cuts in any order. After each life the view and
/// the device are the model's, byte for byte, length for length and name for
/// name. It fails under every mutant of what is lost and what stays.
#[test]
fn sync_fail_model() {
    let mut failed = 0;
    for seed in 0..100u64 {
        let keep = seed % 4 == 3;
        let mut s = sim(seed, if keep { KEEP } else { NONE });
        life(&mut s, |env| {
            env.create_dir("wal")?;
            env.sync_dir("")
        });
        let mut r = Rng::new(seed ^ 0x5F);
        let mut state = Mutex::new((Model::default(), Rng::new(seed ^ 0xF5)));
        for l in 0..10 {
            let armed: Vec<u64> = (0..r.below(4)).map(|_| 1 + r.below(7)).collect();
            let crash = (r.below(3) == 0).then(|| 5 + r.below(50));
            s.fail_syncs(&armed);
            state.get_mut().unwrap().0.syncs = 0;
            let out = s.run_life(2, crash, |env, _| {
                (0..12).try_for_each(|_| model_op(env, &state, &armed, keep))
            });
            assert!(!out.panicked && out.halts.is_empty(), "{seed} {l}");
            assert!(out.crashed || out.results.iter().all(Result::is_ok));
            let m = &mut state.get_mut().unwrap().0;
            assert_eq!(out.syncs, m.syncs);
            if r.below(3) == 0 {
                let ops = m.log.len() as u64;
                assert_eq!(s.power_cut(), if keep { 0 } else { ops });
                m.sync_dir(keep);
                m.view = m.device.clone();
                for f in &mut m.files {
                    f.fail(keep);
                    f.view = f.base.clone();
                }
            }
            assert_eq!(s.disk().durable_dir_bindings("/wal/"), m.device);
            for &id in m.view.values().chain(m.device.values()) {
                let f = &m.files[id];
                assert_eq!(s.disk().durable_len(id), f.len as u64, "{seed} {l} {id}");
                let device = s.disk().durable_read(id, 0, f.len as u64);
                assert!(device == f.raw[..f.len.min(f.raw.len())], "{seed} {l} {id}");
            }
            let m = &*m;
            life(&mut s, |env| {
                assert!(env.list_dir("wal")?.iter().eq(m.view.keys()));
                for (n, &id) in &m.view {
                    let f = env.open(&format!("wal/{n}"), OpenMode::Read)?;
                    let mut b = vec![0; f.len()? as usize];
                    f.read_at(0, &mut b)?;
                    assert!(f.id() == id && b == m.files[id].view, "{seed} {l} {n}");
                }
                Ok(())
            });
        }
        failed += state.into_inner().unwrap().0.failed;
    }
    assert!(failed > 500, "{failed} syncs failed");
}
