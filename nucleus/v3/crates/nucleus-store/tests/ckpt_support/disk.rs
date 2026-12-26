//! A disk that logs every call, and what a power cut may leave of it.
//!
//! [`LogEnv`] passes every call to a `MemEnv` and logs it; one call may be made
//! to fail. [`Crash`] replays a log up to a cut and keeps, for each file and for
//! each directory, what is durable and what is not yet synced (E-DURABLE:
//! `sync_data` covers written bytes, `sync_all` a `set_len` too, `sync_dir` a
//! directory's entries). Each crash state is the durable part and some of the
//! unsynced operations, one of which may be torn.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nucleus_env::{Env, EnvError, File, MemEnv, MemFile, OpenMode};
use nucleus_store::ckpt::CkptPoint;
use nucleus_store::meta::Meta;

use super::lock;

/// What the workload says between two calls.
#[derive(Debug, Clone, PartialEq)]
pub enum Note {
    /// `create` returned: meta 0.
    Created(Meta),
    /// The checkpoint reached a point, with the meta as it stands.
    Point(CkptPoint, Meta),
    /// `checkpoint` returned this `ckpt_id`.
    Returned(u64),
    /// Commit `ts` is being appended: a crash may keep it.
    Appended(u64),
    /// The commits up to `ts` were reported durable.
    Acked(u64),
}

/// One logged call. Files are named by a number, their identity.
#[derive(Debug, Clone, PartialEq)]
pub enum Op {
    CreateDir(String),
    Create(String, usize),
    Rename(String, String),
    SyncDir(String),
    Write(usize, u64, Vec<u8>),
    SetLen(usize, u64),
    SyncData(usize),
    SyncAll(usize),
    /// A call that changes nothing: a read, a length, an open, a listing.
    Quiet,
    /// The call that was made to fail, and whether it could change anything.
    Failed(&'static str, bool),
    Note(Note),
}

impl Op {
    /// A call that can change the disk or make a change durable.
    pub fn acts(&self) -> bool {
        !matches!(self, Op::Quiet | Op::Note(_) | Op::Failed(_, false))
    }
}

/// The log, and the call to fail.
#[derive(Default)]
struct Log {
    ops: Vec<Op>,
    names: BTreeMap<String, usize>,
    files: usize,
    calls: usize,
    fail: Option<usize>,
}

/// A `MemEnv` that logs.
#[derive(Clone)]
pub struct LogEnv {
    inner: MemEnv,
    log: Arc<Mutex<Log>>,
}

/// A file of a [`LogEnv`].
pub struct LogFile {
    inner: MemFile,
    id: usize,
    log: Arc<Mutex<Log>>,
}

/// Count a call; fail it if it is the one.
fn enter(log: &Mutex<Log>, op: &'static str, acts: bool) -> Result<(), EnvError> {
    let mut l = lock(log);
    let n = l.calls;
    l.calls += 1;
    if l.fail == Some(n) {
        l.ops.push(Op::Failed(op, acts));
        return Err(EnvError::Io {
            op,
            path: "injected".into(),
            kind: std::io::ErrorKind::Other,
            detail: format!("call {n}"),
        });
    }
    Ok(())
}

impl LogEnv {
    /// An empty disk; call number `fail` fails.
    pub fn new(fail: Option<usize>) -> LogEnv {
        LogEnv {
            inner: MemEnv::new(7),
            log: Arc::new(Mutex::new(Log {
                fail,
                ..Log::default()
            })),
        }
    }

    /// Add a note.
    pub fn note(&self, n: Note) {
        lock(&self.log).ops.push(Op::Note(n));
    }

    /// The log so far.
    pub fn ops(&self) -> Vec<Op> {
        lock(&self.log).ops.clone()
    }

    /// How many calls were made.
    pub fn calls(&self) -> usize {
        lock(&self.log).calls
    }

    fn push(&self, op: Op) {
        lock(&self.log).ops.push(op);
    }
}

impl Env for LogEnv {
    type File = LogFile;

    fn open(&self, path: &str, mode: OpenMode) -> Result<LogFile, EnvError> {
        let new = mode == OpenMode::CreateNew;
        enter(&self.log, "open", new)?;
        let inner = self.inner.open(path, mode)?;
        let mut l = lock(&self.log);
        let id = if new {
            l.files += 1;
            let id = l.files;
            l.names.insert(path.into(), id);
            l.ops.push(Op::Create(path.into(), id));
            id
        } else {
            l.ops.push(Op::Quiet);
            l.names[path]
        };
        drop(l);
        Ok(LogFile {
            inner,
            id,
            log: Arc::clone(&self.log),
        })
    }

    fn create_dir(&self, path: &str) -> Result<(), EnvError> {
        enter(&self.log, "create_dir", true)?;
        self.inner.create_dir(path)?;
        self.push(Op::CreateDir(path.into()));
        Ok(())
    }

    fn sync_dir(&self, path: &str) -> Result<(), EnvError> {
        enter(&self.log, "sync_dir", true)?;
        self.inner.sync_dir(path)?;
        self.push(Op::SyncDir(path.into()));
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> Result<(), EnvError> {
        enter(&self.log, "rename", true)?;
        self.inner.rename(from, to)?;
        let mut l = lock(&self.log);
        let id = l.names.remove(from).unwrap();
        l.names.insert(to.into(), id);
        l.ops.push(Op::Rename(from.into(), to.into()));
        Ok(())
    }

    fn remove(&self, _path: &str) -> Result<(), EnvError> {
        panic!("a store removes no file")
    }

    fn exists(&self, path: &str) -> Result<bool, EnvError> {
        enter(&self.log, "exists", false)?;
        self.inner.exists(path)
    }

    fn list_dir(&self, path: &str) -> Result<Vec<String>, EnvError> {
        enter(&self.log, "list_dir", false)?;
        self.inner.list_dir(path)
    }

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, d: Duration) {
        self.inner.sleep(d);
    }

    fn rand(&self) -> u64 {
        self.inner.rand()
    }
}

impl LogFile {
    fn did(&self, op: Op) -> Result<(), EnvError> {
        lock(&self.log).ops.push(op);
        Ok(())
    }
}

impl File for LogFile {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        enter(&self.log, "read_at", false)?;
        self.inner.read_at(off, buf)
    }

    fn write_at(&self, off: u64, buf: &[u8]) -> Result<(), EnvError> {
        enter(&self.log, "write_at", true)?;
        self.inner.write_at(off, buf)?;
        self.did(Op::Write(self.id, off, buf.to_vec()))
    }

    fn sync_data(&self) -> Result<(), EnvError> {
        enter(&self.log, "sync_data", true)?;
        self.did(Op::SyncData(self.id))
    }

    fn sync_all(&self) -> Result<(), EnvError> {
        enter(&self.log, "sync_all", true)?;
        self.did(Op::SyncAll(self.id))
    }

    fn len(&self) -> Result<u64, EnvError> {
        enter(&self.log, "len", false)?;
        self.inner.len()
    }

    fn set_len(&self, len: u64) -> Result<(), EnvError> {
        enter(&self.log, "set_len", true)?;
        self.inner.set_len(len)?;
        self.did(Op::SetLen(self.id, len))
    }

    fn lock_exclusive(&self) -> Result<(), EnvError> {
        self.inner.lock_exclusive()
    }

    fn lock_shared(&self) -> Result<(), EnvError> {
        self.inner.lock_shared()
    }

    fn unlock(&self) -> Result<(), EnvError> {
        self.inner.unlock()
    }
}

/// The files of a disk after a crash, by name.
pub type Files = BTreeMap<String, Vec<u8>>;

/// An unsynced operation.
#[derive(Debug, Clone)]
enum Loose {
    Write(usize, u64, Vec<u8>),
    SetLen(usize, u64),
    /// The entry `to` for a file, and the entry it leaves, if it was renamed.
    Entry(usize, Option<String>, String),
    Dir(String),
}

/// What of the unsynced operations a crash state keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    None,
    All,
    /// All but the `i`-th.
    AllBut(usize),
    /// The `i`-th alone.
    Only(usize),
    /// All, the `i`-th, a write, with every second sector only.
    AllTorn(usize),
    /// The `i`-th alone, with every second sector only.
    OnlyTorn(usize),
}

/// A log replayed up to a cut.
#[derive(Debug, Clone, Default)]
pub struct Crash {
    durable: BTreeMap<usize, Vec<u8>>,
    entries: BTreeMap<String, usize>,
    dirs: Vec<String>,
    loose: Vec<Loose>,
    /// The name each file has now.
    names: BTreeMap<String, usize>,
}

/// The directory of `path`.
fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(d, _)| d)
}

/// `bytes` written into `file` at `off`; with `torn`, every second sector.
fn put(file: &mut Vec<u8>, off: u64, bytes: &[u8], torn: bool) {
    let off = off as usize;
    if file.len() < off + bytes.len() {
        file.resize(off + bytes.len(), 0);
    }
    for (i, sector) in bytes.chunks(512).enumerate() {
        if !torn || i % 2 == 1 {
            file[off + i * 512..][..sector.len()].copy_from_slice(sector);
        }
    }
}

impl Crash {
    /// The next operation of the log happened.
    pub fn step(&mut self, op: &Op) {
        match op {
            Op::CreateDir(d) => self.loose.push(Loose::Dir(d.clone())),
            Op::Create(name, id) => {
                self.durable.insert(*id, Vec::new());
                self.names.insert(name.clone(), *id);
                self.loose.push(Loose::Entry(*id, None, name.clone()));
            }
            Op::Rename(from, to) => {
                let id = self.names.remove(from).unwrap();
                self.names.insert(to.clone(), id);
                self.loose
                    .push(Loose::Entry(id, Some(from.clone()), to.clone()));
            }
            Op::Write(id, off, bytes) => self.loose.push(Loose::Write(*id, *off, bytes.clone())),
            Op::SetLen(id, len) => self.loose.push(Loose::SetLen(*id, *len)),
            Op::SyncData(id) => self.settle(|l| matches!(l, Loose::Write(i, ..) if i == id)),
            Op::SyncAll(id) => {
                self.settle(|l| matches!(l, Loose::Write(i, ..) | Loose::SetLen(i, _) if i == id))
            }
            Op::SyncDir(d) => self.settle(|l| match l {
                Loose::Entry(_, _, to) => parent(to) == d,
                Loose::Dir(name) => parent(name) == d,
                _ => false,
            }),
            Op::Quiet | Op::Failed(..) | Op::Note(_) => {}
        }
    }

    /// The loose operations that `which` picks become durable.
    fn settle(&mut self, which: impl Fn(&Loose) -> bool) {
        let loose = std::mem::take(&mut self.loose);
        for l in loose {
            if which(&l) {
                self.apply(&l, false);
            } else {
                self.loose.push(l);
            }
        }
    }

    fn apply(&mut self, l: &Loose, torn: bool) {
        match l {
            Loose::Write(id, off, bytes) => {
                put(self.durable.get_mut(id).unwrap(), *off, bytes, torn);
            }
            Loose::SetLen(id, len) => self.durable.get_mut(id).unwrap().resize(*len as usize, 0),
            Loose::Entry(id, from, to) => {
                if let Some(from) = from {
                    self.entries.remove(from);
                }
                self.entries.insert(to.clone(), *id);
            }
            Loose::Dir(d) => self.dirs.push(d.clone()),
        }
    }

    /// How many operations are not synced.
    pub fn loose(&self) -> usize {
        self.loose.len()
    }

    /// Every choice this module makes at this cut. `fresh` says whether the last
    /// step added a loose operation; if not, the choices that keep one
    /// operation alone were made at an earlier cut.
    pub fn choices(&self, fresh: bool) -> Vec<Keep> {
        let n = self.loose.len();
        let write = |i: &usize| matches!(self.loose[*i], Loose::Write(..));
        let mut out = vec![Keep::None, Keep::All];
        if n == 0 {
            return vec![Keep::None];
        }
        out.extend((0..n).map(Keep::AllBut));
        out.extend((0..n).filter(write).map(Keep::AllTorn));
        if fresh {
            out.push(Keep::Only(n - 1));
            out.extend(Some(n - 1).filter(write).map(Keep::OnlyTorn));
        }
        out
    }

    /// The files a crash leaves that keeps `keep`.
    pub fn files(&self, keep: Keep) -> Files {
        let mut after = self.clone();
        let loose = std::mem::take(&mut after.loose);
        for (i, l) in loose.iter().enumerate() {
            let (kept, torn) = match keep {
                Keep::None => (false, false),
                Keep::All => (true, false),
                Keep::AllBut(j) => (i != j, false),
                Keep::Only(j) => (i == j, false),
                Keep::AllTorn(j) => (true, i == j),
                Keep::OnlyTorn(j) => (i == j, true),
            };
            if kept {
                after.apply(l, torn);
            }
        }
        let Crash {
            mut durable,
            entries,
            dirs,
            ..
        } = after;
        entries
            .into_iter()
            .filter(|(name, _)| parent(name).is_empty() || dirs.iter().any(|d| d == parent(name)))
            .map(|(name, id)| (name, durable.remove(&id).unwrap_or_default()))
            .collect()
    }
}
