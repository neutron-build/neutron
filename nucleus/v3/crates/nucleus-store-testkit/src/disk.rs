#![allow(clippy::unwrap_used, clippy::panic)]
//! A disk that logs every call, and what a power cut may leave of it.
//!
//! Where the code came from: card A-7c-A wrote it as
//! `crates/nucleus-store/tests/ckpt_support/disk.rs`, for the store's own
//! tests, and cards A-7c-B, A-7d-B, A-7d-B2, A-7d-W1 and FLAKE-3 grew it. Card
//! B-1c-F moved it here unchanged, so that the tests of another crate (card
//! B-1c-B) judge the commit path with power cuts from the one disk; the
//! store's tests keep their notes in that file, which now holds them alone.
//! S-STORE §15, "Crash runs with more than one thread", names this disk. Of
//! the store it names one plain const, the creation lock's file name, and no
//! `test-hooks` item, as the crate may not. It is for tests alone, as the
//! crate is: its `unwrap`s and `assert`s are on what the store's own calls
//! leave true (a name is renamed that was created), and a failure of one is a
//! failure of the test, which is why the crate's lint on `unwrap` and `panic`
//! is allowed for this module.
//!
//! [`LogEnv`] passes every call to a `MemEnv` and logs it; one call may be made
//! to fail. [`Crash`] replays a log up to a cut and keeps, for each file and for
//! each directory, what is durable and what is not yet synced (E-DURABLE:
//! `sync_data` covers written bytes, `sync_all` a `set_len` too, `sync_dir` a
//! directory's entries). Each crash state is the durable part and some of the
//! unsynced operations, one of which may be torn.
//!
//! A sync covers what was there when it began, and one that fails loses it: no
//! later sync makes it durable, though a crash may still keep it (the least
//! ENV-SYNCFAIL-1 promises), until something newer in its place is durable. A
//! test may run something inside a call, and may yield in each call that acts,
//! for a harness; it may have each call that acts note its beginning too, with
//! what the store was then ([`LogEnv::begins`]).
//!
//! # What a workload notes
//!
//! The disk is generic in `N`, what a workload says between two calls
//! ([`Op::Note`]): the store's tests note where a checkpoint stands, a type
//! that only the store's `test-hooks` feature has, which this crate may not
//! name. [`Said`] is what the disk needs of a note. The beginning of a call
//! that acts is the one note the disk makes itself, by the rule of
//! [`LogEnv::begins`]: it knows that note as [`Began`], and a workload whose
//! note can be made from it (`N: From<Began>`) gets it as its own type.
//!
//! # What a crash may leave of a write
//!
//! A write of more than one sector may be torn. The first torn form of this
//! disk keeps every second sector of the write's own grid, from the second on,
//! so it always loses the write's first sector ([`Keep::AllTorn`],
//! [`Keep::OnlyTorn`]). Card B-1c-F added a second (verdict S-2a-7, F1; its
//! sentence corrected by verdict B-1c-F): the store's writer does not write a
//! group batch with one `write_at`; `Writer::reserve` makes a flight of its own
//! for each record, and `write_ready` one `write_at` for each of a flight's
//! parts. So what the form is for is a record, or a page, of more than one
//! sector, whose beginning is there and whose end is not. For a write that
//! touches more than one sector of the file's grid, [`Keep::AllHead`] and
//! [`Keep::OnlyHead`] keep the first `s` of those sectors and lose the rest:
//! `s` is 1, half and all but the last, each once. A sector is 512 bytes of the
//! file, not of the write: a write that begins inside a sector is cut at the
//! file's boundaries. The old form keeps its own grid, so no state it made
//! changed.
//!
//! # Random states where the sets are too many
//!
//! Every set of the loose operations is made only while they are 7 or fewer.
//! Above that [`Crash::choices`] alone was left, which loses one piece or
//! keeps one: no state with two or more pieces lost beside two or more kept
//! (verdict S-2a-7). So there [`Crash::subsets`] adds a fixed number of
//! seeded random states ([`RANDOM`]; card B-1c-F): each loose operation is
//! kept, lost, or, if a write, kept sector by sector, each sector of the
//! file's grid that it touches by a draw of its own. The seed is made from
//! the cut's own number, a constant and the state's number, never from a
//! clock. The state is the [`Keep::Random`] itself, which a failing test
//! prints, and it is made again from the seed: so one state can be made again
//! alone. It is not a [`Keep::These`] mask, which has 64 bits, fewer than
//! there may be operations.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::Duration;

use nucleus_env::{Env, EnvError, File, MemEnv, MemFile, OpenMode};
use nucleus_store::ckpt::CREATION_LOCK;

/// Lock a test's mutex, recovering from poison.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the disk needs of a note: what a log is read by.
pub trait Said: Clone + std::fmt::Debug + PartialEq + Send + 'static {}
impl<N: Clone + std::fmt::Debug + PartialEq + Send + 'static> Said for N {}

/// The beginning of a call that acts, as [`LogEnv::begins`] knows it: the note
/// a workload makes from it says that the call began.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Began {
    /// The call's name.
    pub op: &'static str,
    /// Whether the store had stopped when the call began.
    pub stopped: bool,
    /// The thread that made the call.
    pub thread: ThreadId,
}

/// One logged call. Files are named by a number, their identity: the creation
/// lock's is 0, so a store's page file is 1.
#[derive(Debug, Clone, PartialEq)]
pub enum Op<N> {
    /// A directory was made.
    CreateDir(String),
    /// A file was made: its name and its number.
    Create(String, usize),
    /// A file was renamed, from and to.
    Rename(String, String),
    /// A file's name was removed.
    Remove(String),
    /// The syncs, each with the length of the log when it began.
    SyncDir(String, usize),
    /// A write: the file, where, and the bytes.
    Write(usize, u64, Vec<u8>),
    /// A file was made this long.
    SetLen(usize, u64),
    /// The bytes written to a file were made durable.
    SyncData(usize, usize),
    /// A file's bytes and its length were made durable.
    SyncAll(usize, usize),
    /// The sync that failed: what it covered is lost.
    Lost(Box<Op<N>>),
    /// The exclusive lock of a file was taken, or given back with its handle.
    Lock(usize, bool),
    /// The shared lock of a file was taken.
    Shared(usize),
    /// A call that changes nothing, by name: a read, a length, an open, a listing.
    Quiet(&'static str),
    /// The call that was made to fail, and whether it could change anything.
    Failed(&'static str, bool),
    /// What the workload said between two calls.
    Note(N),
}

impl<N> Op<N> {
    /// A call that can change the disk or make a change durable.
    pub fn acts(&self) -> bool {
        !matches!(
            self,
            Op::Quiet(_)
                | Op::Note(_)
                | Op::Lost(_)
                | Op::Failed(_, false)
                | Op::Lock(..)
                | Op::Shared(_)
        )
    }
}

/// The log, and the call to fail.
struct Log<N> {
    ops: Vec<Op<N>>,
    names: BTreeMap<String, usize>,
    files: usize,
    calls: usize,
    fail: Option<usize>,
    /// The calls of each name.
    of: BTreeMap<&'static str, usize>,
    /// The calls to fail, by name and count.
    fail_of: Vec<(&'static str, usize)>,
    /// What runs inside a call, by its number, or by its name and count.
    during: Vec<(When, Box<dyn FnOnce() + Send>)>,
    /// Called inside each call that acts.
    pause: Option<fn()>,
    /// The note each call that acts begins with, made from its name, once the
    /// test asked for it ([`LogEnv::begins`]).
    stopped: Option<Arc<dyn Fn(&'static str) -> N + Send + Sync>>,
    /// Runs on the thread of the call that failed, once the failure is in the
    /// log ([`LogEnv::after_failure`]).
    after_failure: Option<Box<dyn FnOnce() + Send>>,
    /// Where the page file cannot be read.
    blind: Vec<u64>,
}

impl<N> Default for Log<N> {
    fn default() -> Self {
        Log {
            ops: Vec::new(),
            names: BTreeMap::new(),
            files: 0,
            calls: 0,
            fail: None,
            of: BTreeMap::new(),
            fail_of: Vec::new(),
            during: Vec::new(),
            pause: None,
            stopped: None,
            after_failure: None,
            blind: Vec::new(),
        }
    }
}

/// A call to run something in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum When {
    /// The call of this number.
    Call(usize),
    /// The call of this name, the `n`-th from 0.
    Of(&'static str, usize),
}

/// A `MemEnv` that logs.
#[derive(Clone)]
pub struct LogEnv<N> {
    inner: MemEnv,
    log: Arc<Mutex<Log<N>>>,
}

/// A file of a [`LogEnv`].
pub struct LogFile<N> {
    inner: MemFile,
    id: usize,
    log: Arc<Mutex<Log<N>>>,
}

/// Count a call, run what the test placed in it, and fail it if it is the one.
/// The answer is the length of the log when it began.
fn enter<N>(log: &Mutex<Log<N>>, op: &'static str, acts: bool) -> Result<usize, EnvError> {
    // The beginning of a call that acts, for a test that judges by it. The
    // note is made before the log is taken, and with nothing held: it may wait
    // for a lock of the store's, or drop the store. Another thread's entry may
    // lie between the note and its place in the log, so a note is true to the
    // moment its call began, not to its place in the log.
    let began = acts
        .then(|| lock(log).stopped.clone())
        .flatten()
        .map(|began| began(op));
    if let Some(n) = began {
        lock(log).ops.push(Op::Note(n));
    }
    let (from, n, of, run, pause) = {
        let mut l = lock(log);
        let n = l.calls;
        l.calls += 1;
        let count = l.of.entry(op).or_insert(0);
        let of = *count;
        *count += 1;
        let at = l
            .during
            .iter()
            .position(|(w, _)| [When::Call(n), When::Of(op, of)].contains(w));
        let run = at.map(|i| l.during.remove(i).1);
        (l.ops.len(), n, of, run, l.pause.filter(|_| acts))
    };
    if let Some(run) = run {
        run();
    }
    if let Some(pause) = pause {
        pause();
    }
    let mut l = lock(log);
    if l.fail == Some(n) || l.fail_of.contains(&(op, of)) {
        l.ops.push(Op::Failed(op, acts));
        // With nothing held, so that other threads act meanwhile.
        let after = l.after_failure.take();
        drop(l);
        if let Some(after) = after {
            after();
        }
        return Err(EnvError::Io {
            op,
            path: "injected".into(),
            kind: std::io::ErrorKind::Other,
            detail: format!("call {n}"),
        });
    }
    if !acts {
        l.ops.push(Op::Quiet(op));
    }
    Ok(from)
}

/// A sync: logged with where it began, or lost.
fn sync<N>(
    log: &Mutex<Log<N>>,
    name: &'static str,
    op: impl Fn(usize) -> Op<N>,
) -> Result<(), EnvError> {
    let from = lock(log).ops.len();
    match enter(log, name, true) {
        Ok(_) => {
            lock(log).ops.push(op(from));
            Ok(())
        }
        Err(e) => {
            lock(log).ops.push(Op::Lost(Box::new(op(from))));
            Err(e)
        }
    }
}

impl<N: Said> LogEnv<N> {
    /// An empty disk; call number `fail` fails.
    pub fn new(fail: Option<usize>) -> LogEnv<N> {
        LogEnv {
            inner: MemEnv::new(7),
            log: Arc::new(Mutex::new(Log {
                fail,
                ..Log::default()
            })),
        }
    }

    /// Add a note.
    pub fn note(&self, n: N) {
        lock(&self.log).ops.push(Op::Note(n));
    }

    /// The log so far.
    pub fn ops(&self) -> Vec<Op<N>> {
        lock(&self.log).ops.clone()
    }

    /// How many calls were made.
    pub fn calls(&self) -> usize {
        lock(&self.log).calls
    }

    /// Run `f` inside the call `when`, before it does anything.
    pub fn during(&self, when: When, f: impl FnOnce() + Send + 'static) {
        lock(&self.log).during.push((when, Box::new(f)));
    }

    /// From now on every call that acts notes, as it begins, a note made from
    /// [`Began`] with what `stopped` says of the store then: whether a call
    /// into it would be refused. The store's tests note it as their own
    /// `Note::Began`; a workload that needs it makes its note from [`Began`].
    /// A test that made a call fail judges what came after the failure by what
    /// was begun once the store had stopped, not by where a call ended in the
    /// log: a call the failure overtook ends after it, and until the failing
    /// thread has stopped the store, others may still begin calls. `stopped`
    /// is asked with nothing of the log's held, by the thread that makes the
    /// call, and the note is made before the log is taken: a note is true to
    /// the moment its call began, not to its place in the log.
    pub fn begins(&self, stopped: impl Fn() -> bool + Send + Sync + 'static)
    where
        N: From<Began>,
    {
        let began = move |op: &'static str| {
            let stopped = stopped();
            let thread = std::thread::current().id();
            N::from(Began {
                op,
                stopped,
                thread,
            })
        };
        lock(&self.log).stopped = Some(Arc::new(began));
    }

    /// Run `f` on the thread of the call that is made to fail, after the
    /// failure is in the log and before the call returns. Nothing has acted on
    /// the error then: on the WAL path the store has neither stopped nor
    /// marked, so other threads may still begin calls, and what they begin is
    /// the test's to judge.
    pub fn after_failure(&self, f: impl FnOnce() + Send + 'static) {
        lock(&self.log).after_failure = Some(Box::new(f));
    }

    /// Fail the `n`-th call of `op` from now on, counted from 0. The answer is
    /// that call, for [`LogEnv::during`].
    pub fn fail_next(&self, op: &'static str, n: usize) -> When {
        let mut l = lock(&self.log);
        let at = l.of.get(op).copied().unwrap_or(0) + n;
        l.fail_of.push((op, at));
        When::Of(op, at)
    }

    /// Fail the `n`-th call from now on, counted from 0, or none.
    pub fn fail_after(&self, n: Option<usize>) {
        let mut l = lock(&self.log);
        l.fail = n.map(|n| l.calls + n);
    }

    /// What a process sees of the files now, synced or not.
    pub fn now_there(&self) -> Files {
        let read = |path: &str| {
            let f = self.inner.open(path, OpenMode::Read).unwrap();
            let mut bytes = vec![0; f.len().unwrap() as usize];
            assert_eq!(f.read_at(0, &mut bytes).unwrap(), bytes.len());
            (path.to_string(), bytes)
        };
        let mut out = Files::new();
        for name in self.inner.list_dir("").unwrap() {
            match self.inner.list_dir(&name) {
                Ok(inside) => out.extend(inside.iter().map(|n| read(&format!("{name}/{n}")))),
                Err(_) => out.extend([read(&name)]),
            }
        }
        out
    }

    /// The same disk, with its log, for another process: no handle is open.
    pub fn again(&self) -> LogEnv<N> {
        let env = LogEnv::new(None);
        let ops = self.ops();
        for op in &ops {
            if let Op::CreateDir(dir) = op {
                env.inner.create_dir(dir).unwrap();
            }
        }
        for (name, bytes) in self.now_there() {
            let f = env.inner.open(&name, OpenMode::CreateNew).unwrap();
            f.write_at(0, &bytes).unwrap();
        }
        let l = lock(&self.log);
        *lock(&env.log) = Log {
            ops,
            names: l.names.clone(),
            files: l.files,
            ..Log::default()
        };
        env
    }

    /// Forget the calls that [`LogEnv::fail_next`] would still fail.
    pub fn fail_no_more(&self) {
        lock(&self.log).fail_of.clear();
    }

    /// The `n`-th call of `op` from now on, counted from 0.
    pub fn next(&self, op: &'static str, n: usize) -> When {
        When::Of(op, lock(&self.log).of.get(op).copied().unwrap_or(0) + n)
    }

    /// From now on a read of the page file that begins at one of `at` fails.
    pub fn blind(&self, at: &[u64]) {
        lock(&self.log).blind = at.to_vec();
    }

    /// Yield inside each call that acts, from now on.
    pub fn pausing(&self, pause: fn()) {
        lock(&self.log).pause = Some(pause);
    }

    fn push(&self, op: Op<N>) {
        lock(&self.log).ops.push(op);
    }
}

impl<N: Said> Env for LogEnv<N> {
    type File = LogFile<N>;

    fn open(&self, path: &str, mode: OpenMode) -> Result<LogFile<N>, EnvError> {
        let new = mode == OpenMode::CreateNew;
        enter(&self.log, "open", new)?;
        let inner = self.inner.open(path, mode)?;
        let mut l = lock(&self.log);
        let id = if new {
            let id = if path == CREATION_LOCK {
                0
            } else {
                l.files += 1;
                l.files
            };
            l.names.insert(path.into(), id);
            l.ops.push(Op::Create(path.into(), id));
            id
        } else {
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
        sync(&self.log, "sync_dir", |from| Op::SyncDir(path.into(), from))?;
        self.inner.sync_dir(path)
    }

    fn rename(&self, from: &str, to: &str) -> Result<(), EnvError> {
        enter(&self.log, "rename", true)?;
        self.inner.rename(from, to)?;
        let mut l = lock(&self.log);
        let id = l.names.remove(from).unwrap();
        // S-STORE §12.1: a recycling takes a name that no segment file holds.
        assert!(l.names.insert(to.into(), id).is_none(), "{to} is taken");
        l.ops.push(Op::Rename(from.into(), to.into()));
        Ok(())
    }

    fn remove(&self, path: &str) -> Result<(), EnvError> {
        // S-STORE §14 step 5: an open takes segments away; no store removes else.
        assert!(parent(path).starts_with("wal-"), "{path} is removed");
        enter(&self.log, "remove", true)?;
        self.inner.remove(path)?;
        let mut l = lock(&self.log);
        l.names.remove(path).unwrap();
        l.ops.push(Op::Remove(path.into()));
        Ok(())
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

    fn secret(&self, buf: &mut [u8]) -> Result<(), EnvError> {
        self.inner.secret(buf)
    }
}

impl<N> LogFile<N> {
    fn did(&self, op: Op<N>) -> Result<(), EnvError> {
        lock(&self.log).ops.push(op);
        Ok(())
    }
}

impl<N: Said> File for LogFile<N> {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        enter(&self.log, "read_at", false)?;
        if self.id == 1 && lock(&self.log).blind.contains(&off) {
            return Err(EnvError::Io {
                op: "read_at",
                path: "blind".into(),
                kind: std::io::ErrorKind::Other,
                detail: format!("at {off}"),
            });
        }
        self.inner.read_at(off, buf)
    }

    fn write_at(&self, off: u64, buf: &[u8]) -> Result<(), EnvError> {
        enter(&self.log, "write_at", true)?;
        self.inner.write_at(off, buf)?;
        self.did(Op::Write(self.id, off, buf.to_vec()))
    }

    fn sync_data(&self) -> Result<(), EnvError> {
        sync(&self.log, "sync_data", |from| Op::SyncData(self.id, from))
    }

    fn sync_all(&self) -> Result<(), EnvError> {
        sync(&self.log, "sync_all", |from| Op::SyncAll(self.id, from))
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
        enter(&self.log, "lock_exclusive", false)?;
        self.inner.lock_exclusive()?;
        self.did(Op::Lock(self.id, true))
    }

    fn lock_shared(&self) -> Result<(), EnvError> {
        enter(&self.log, "lock_shared", false)?;
        self.inner.lock_shared()?;
        self.did(Op::Shared(self.id))
    }

    fn unlock(&self) -> Result<(), EnvError> {
        self.inner.unlock()
    }
}

impl<N> Drop for LogFile<N> {
    fn drop(&mut self) {
        lock(&self.log).ops.push(Op::Lock(self.id, false));
    }
}

/// The files of a disk after a crash, by name.
pub type Files = BTreeMap<String, Vec<u8>>;

/// A disk that holds `files`, all of it durable. Its random values are those of
/// every other `LogEnv`: the next creation draws the id of the first one again.
pub fn disk<N: Said>(files: &Files) -> LogEnv<N> {
    let env = LogEnv::<N>::new(None);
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

/// An unsynced operation.
#[derive(Debug, Clone)]
enum Loose {
    Write(usize, u64, Vec<u8>),
    SetLen(usize, u64),
    /// The entry `to` for a file, and the entry it leaves, if it was renamed.
    Entry(usize, Option<String>, String),
    /// The entry of a file that was removed.
    Gone(String),
    Dir(String),
}

impl Loose {
    /// The directory entries it changes.
    fn entries(&self) -> impl Iterator<Item = &String> {
        let (one, other) = match self {
            Loose::Entry(_, from, to) => (Some(to), from.as_ref()),
            Loose::Gone(name) => (Some(name), None),
            _ => (None, None),
        };
        one.into_iter().chain(other)
    }
}

/// What of the unsynced operations a crash state keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    /// Nothing that is not synced.
    None,
    /// Everything that is not synced, whole.
    All,
    /// All but the `i`-th.
    AllBut(usize),
    /// The `i`-th alone.
    Only(usize),
    /// All, the `i`-th, a write, with every second sector only.
    AllTorn(usize),
    /// The `i`-th alone, with every second sector only.
    OnlyTorn(usize),
    /// All, the `i`-th, a write, with its first `s` sectors of the file's grid
    /// only; the rest of it is lost.
    AllHead(usize, usize),
    /// The `i`-th alone, a write, with its first `s` sectors of the file's
    /// grid only.
    OnlyHead(usize, usize),
    /// The `nth`-th of the seeded random states of the cut number `cut`
    /// ([`Crash::subsets`]): each loose operation kept, lost, or, if a write,
    /// kept sector by sector, as the seed says. Made again from these two
    /// numbers, so the state is made again alone.
    Random {
        /// The cut's own number: how many operations of the log were stepped.
        cut: usize,
        /// Which of that cut's random states, from 0.
        nth: usize,
    },
    /// Those whose bit is set, the first one's the lowest.
    These(u64),
}

/// How many seeded random states [`Crash::subsets`] makes where the loose
/// operations are too many for every set (card B-1c-F: start with 16).
pub const RANDOM: usize = 16;

/// A log replayed up to a cut.
#[derive(Debug, Clone, Default)]
pub struct Crash {
    durable: BTreeMap<usize, Vec<u8>>,
    entries: BTreeMap<String, usize>,
    dirs: Vec<String>,
    loose: Vec<Loose>,
    /// When each of `loose` was logged; `usize::MAX` once a sync lost it.
    when: Vec<usize>,
    steps: usize,
    /// The name each file has now.
    names: BTreeMap<String, usize>,
}

/// The directory of `path`.
fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(d, _)| d)
}

/// A sector of a disk: 512 bytes, counted from the start of the file.
const SECTOR: u64 = 512;

/// How much of a loose write a crash state keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Kept {
    /// Every byte.
    Whole,
    /// Every second sector of the write's own grid, from the second on: the
    /// first torn form.
    Odd,
    /// The first `s` sectors of the file's grid that the write touches; the
    /// rest of the write is lost.
    Head(usize),
    /// Each sector of the file's grid that the write touches, where its bit is
    /// set.
    Sectors(Vec<bool>),
}

/// How many sectors of the file's grid the write `off`, `bytes` touches.
fn sectors(off: u64, bytes: &[u8]) -> usize {
    if bytes.is_empty() {
        return 0;
    }
    ((off + bytes.len() as u64 - 1) / SECTOR - off / SECTOR + 1) as usize
}

/// Where the `i`-th of those sectors lies in the write: its bytes `from..to`.
fn part(off: u64, bytes: &[u8], i: usize) -> (usize, usize) {
    let from = ((off / SECTOR + i as u64) * SECTOR).max(off);
    let to = ((off / SECTOR + i as u64 + 1) * SECTOR).min(off + bytes.len() as u64);
    ((from - off) as usize, (to - off) as usize)
}

/// A generator (splitmix64): each value is a function of the one before, so of
/// the seed alone. For the random states of [`Crash::subsets`].
struct Seed(u64);

impl Seed {
    /// The next value.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value below `n`.
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// The constant a random state's seed is made from, with the cut's number and
/// the state's.
const SEEDED: u64 = 0x6A09_E667_F3BC_C909;

/// How many of `bytes`, written at `off`, lie in the first `s` sectors of the
/// file's grid that the write touches.
fn head(off: u64, bytes: &[u8], s: usize) -> usize {
    part(off, bytes, s - 1).1
}

/// `bytes` written into `file` at `off`, with `kept` of it there. The file
/// grows to the write's end in every state: what is lost is zeros.
fn put(file: &mut Vec<u8>, off: u64, bytes: &[u8], kept: Kept) {
    let (off, end) = (off as usize, off as usize + bytes.len());
    if file.len() < end {
        file.resize(end, 0);
    }
    // `bytes[from..to]`, each sector of 512 from `from` on, or each second one.
    let mut there = |from: usize, to: usize, every: usize| {
        for (i, sector) in bytes[from..to].chunks(512).enumerate() {
            if every == 1 || i % 2 == 1 {
                file[off + from + i * 512..][..sector.len()].copy_from_slice(sector);
            }
        }
    };
    match kept {
        Kept::Whole => there(0, bytes.len(), 1),
        Kept::Odd => there(0, bytes.len(), 2),
        Kept::Head(s) => there(0, head(off as u64, bytes, s), 1),
        Kept::Sectors(mask) => {
            for (i, kept) in mask.iter().enumerate() {
                let (from, to) = part(off as u64, bytes, i);
                if *kept && from < to {
                    file[off + from..off + to].copy_from_slice(&bytes[from..to]);
                }
            }
        }
    }
}

/// The numbers of sectors the torn form that keeps a beginning offers for
/// `l`: 1, half, and all but the last, each once, of the sectors of the file's
/// grid that a write touches, when they are more than one; none otherwise.
fn heads(l: &Loose) -> Vec<usize> {
    let Loose::Write(_, off, bytes) = l else {
        return Vec::new();
    };
    if bytes.is_empty() {
        return Vec::new();
    }
    // Sectors of the file's grid that the write touches: more than one, or none is offered.
    let n = sectors(*off, bytes);
    let mut out = Vec::new();
    for s in [1, n / 2, n - 1] {
        if n > 1 && !out.contains(&s) {
            out.push(s);
        }
    }
    out
}

/// Whether `sync` covers `l`, logged at `when`.
fn covers<N>(sync: &Op<N>, l: &Loose, when: usize) -> bool {
    let (of, from) = match (sync, l) {
        (Op::SyncData(id, from), Loose::Write(i, ..)) => (i == id, from),
        (Op::SyncAll(id, from), Loose::Write(i, ..) | Loose::SetLen(i, _)) => (i == id, from),
        (Op::SyncDir(d, from), Loose::Entry(_, _, to)) => (parent(to) == d, from),
        (Op::SyncDir(d, from), Loose::Dir(name) | Loose::Gone(name)) => (parent(name) == d, from),
        _ => return false,
    };
    of && when < *from
}

impl Crash {
    /// The next operation of the log happened.
    pub fn step<N>(&mut self, op: &Op<N>) {
        self.happened(op);
        self.when.resize(self.loose.len(), self.steps);
        self.steps += 1;
    }

    fn happened<N>(&mut self, op: &Op<N>) {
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
            Op::Remove(name) => {
                self.names.remove(name).unwrap();
                self.loose.push(Loose::Gone(name.clone()));
            }
            Op::Write(id, off, bytes) => self.loose.push(Loose::Write(*id, *off, bytes.clone())),
            Op::SetLen(id, len) => self.loose.push(Loose::SetLen(*id, *len)),
            Op::SyncData(..) | Op::SyncAll(..) | Op::SyncDir(..) => self.settle(op),
            Op::Lost(sync) => {
                for (l, when) in self.loose.iter().zip(&mut self.when) {
                    if covers(sync, l, *when) {
                        *when = usize::MAX;
                    }
                }
            }
            Op::Quiet(_) | Op::Failed(..) | Op::Note(_) | Op::Lock(..) | Op::Shared(_) => {}
        }
    }

    /// The loose operations that `sync` covers become durable.
    fn settle<N>(&mut self, sync: &Op<N>) {
        let loose = std::mem::take(&mut self.loose);
        for (l, when) in loose.into_iter().zip(std::mem::take(&mut self.when)) {
            if covers(sync, &l, when) {
                self.supersede(&l);
                self.apply(&l, Kept::Whole);
            } else {
                self.loose.push(l);
                self.when.push(when);
            }
        }
    }

    /// `newer` becomes durable: what an older operation, lost by a failed sync,
    /// did in the same place is gone for good.
    fn supersede(&mut self, newer: &Loose) {
        let loose = std::mem::take(&mut self.loose);
        for (l, when) in loose.into_iter().zip(std::mem::take(&mut self.when)) {
            let mut keep = |l| {
                self.loose.push(l);
                self.when.push(when);
            };
            match (&l, newer) {
                (Loose::Write(id, off, bytes), Loose::Write(new, at, over)) if id == new => {
                    let (end, to) = (off + bytes.len() as u64, at + over.len() as u64);
                    if to <= *off || end <= *at {
                        keep(l);
                        continue;
                    }
                    if off < at {
                        keep(Loose::Write(
                            *id,
                            *off,
                            bytes[..(at - off) as usize].to_vec(),
                        ));
                    }
                    if to < end {
                        keep(Loose::Write(*id, to, bytes[(to - off) as usize..].to_vec()));
                    }
                }
                (Loose::SetLen(id, _), Loose::SetLen(new, _)) if id == new => {}
                (Loose::Entry(..) | Loose::Gone(_), Loose::Entry(..) | Loose::Gone(_))
                    if l.entries().all(|n| newer.entries().any(|m| m == n)) => {}
                // Of a rename onto a name that is gone, the old name's end is left.
                (Loose::Entry(_, Some(from), to), Loose::Gone(gone)) if to == gone => {
                    keep(Loose::Gone(from.clone()));
                }
                _ => keep(l),
            }
        }
    }

    fn apply(&mut self, l: &Loose, kept: Kept) {
        match l {
            Loose::Write(id, off, bytes) => {
                put(self.durable.get_mut(id).unwrap(), *off, bytes, kept);
            }
            Loose::SetLen(id, len) => self.durable.get_mut(id).unwrap().resize(*len as usize, 0),
            Loose::Entry(id, from, to) => {
                if let Some(from) = from {
                    self.entries.remove(from);
                }
                self.entries.insert(to.clone(), *id);
            }
            Loose::Gone(name) => {
                self.entries.remove(name);
            }
            Loose::Dir(d) => self.dirs.push(d.clone()),
        }
    }

    /// What the `nth`-th seeded random state of the cut number `cut` keeps of
    /// each loose operation, in order: kept and how much of it.
    fn drawn(&self, cut: usize, nth: usize) -> Vec<(bool, Kept)> {
        let mut seed = Seed(
            SEEDED
                ^ (cut as u64).wrapping_mul(SEEDED)
                ^ (nth as u64).wrapping_mul(SEEDED.rotate_left(17)),
        );
        self.loose
            .iter()
            .map(|l| match l {
                Loose::Write(_, off, bytes) => match seed.below(3) {
                    0 => (false, Kept::Whole),
                    1 => (true, Kept::Whole),
                    _ => (
                        true,
                        Kept::Sectors(
                            (0..sectors(*off, bytes))
                                .map(|_| seed.below(2) == 1)
                                .collect(),
                        ),
                    ),
                },
                _ => (seed.below(2) == 1, Kept::Whole),
            })
            .collect()
    }

    /// How many removals are not synced.
    pub fn removals(&self) -> usize {
        let gone = |l: &&Loose| matches!(l, Loose::Gone(_));
        self.loose.iter().filter(gone).count()
    }

    /// How many operations are not synced.
    pub fn loose(&self) -> usize {
        self.loose.len()
    }

    /// Every choice this module makes at this cut. `fresh` says whether the last
    /// step added a loose operation; if not, the choices that keep one
    /// operation alone were made at an earlier cut. The choices of the first
    /// form of this disk come first, each as it was; then the torn form that
    /// keeps a write's beginning ([`Keep::AllHead`], [`Keep::OnlyHead`]).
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
        out.extend((0..n).flat_map(|i| {
            heads(&self.loose[i])
                .into_iter()
                .map(move |s| Keep::AllHead(i, s))
        }));
        if fresh {
            out.extend(
                heads(&self.loose[n - 1])
                    .into_iter()
                    .map(|s| Keep::OnlyHead(n - 1, s)),
            );
        }
        out
    }

    /// Every set of the operations that are not synced, if they are few, and
    /// then each write torn, by either torn form; else [`Crash::choices`] and
    /// [`RANDOM`] seeded random states ([`Crash::subsets_with`] says which).
    pub fn subsets(&self) -> Vec<Keep> {
        self.subsets_with(RANDOM)
    }

    /// [`Crash::subsets`], with `random` seeded random states where the loose
    /// operations are too many for every set. Each loose operation is kept,
    /// lost, or, if a write, kept sector by sector. A test whose binary takes
    /// too long asks for fewer here, by its own call.
    pub fn subsets_with(&self, random: usize) -> Vec<Keep> {
        if self.loose.len() > 7 {
            let mut out = self.choices(true);
            out.extend((0..random).map(|nth| Keep::Random {
                cut: self.steps,
                nth,
            }));
            return out;
        }
        let torn = self
            .choices(true)
            .into_iter()
            .filter(|k| matches!(k, Keep::AllTorn(_) | Keep::AllHead(..)));
        (0..1 << self.loose.len())
            .map(Keep::These)
            .chain(torn)
            .collect()
    }

    /// The files a crash leaves that keeps `keep`.
    pub fn files(&self, keep: Keep) -> Files {
        let random = match keep {
            Keep::Random { cut, nth } => {
                assert_eq!(
                    cut, self.steps,
                    "a random state is of the cut it names: this one names cut {cut}, the disk is at {}",
                    self.steps
                );
                Some(self.drawn(cut, nth))
            }
            _ => None,
        };
        let mut after = self.clone();
        let loose = std::mem::take(&mut after.loose);
        for (i, l) in loose.iter().enumerate() {
            let (kept, part) = match keep {
                Keep::None => (false, Kept::Whole),
                Keep::All => (true, Kept::Whole),
                Keep::AllBut(j) => (i != j, Kept::Whole),
                Keep::Only(j) => (i == j, Kept::Whole),
                Keep::AllTorn(j) => (true, if i == j { Kept::Odd } else { Kept::Whole }),
                Keep::OnlyTorn(j) => (i == j, Kept::Odd),
                Keep::AllHead(j, s) => (true, if i == j { Kept::Head(s) } else { Kept::Whole }),
                Keep::OnlyHead(j, s) => (i == j, Kept::Head(s)),
                Keep::Random { .. } => random
                    .as_ref()
                    .map_or((false, Kept::Whole), |d| (d[i].0, d[i].1.clone())),
                Keep::These(set) => (set >> i & 1 == 1, Kept::Whole),
            };
            if kept {
                after.apply(l, part);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// `len` bytes that tell where they are: the `i`-th sector from `from` is
    /// `from + i + 1`, never 0, which is what a lost sector leaves.
    fn block(from: usize, len: usize) -> Vec<u8> {
        (0..len).map(|i| (from + i / 512 + 1) as u8).collect()
    }

    /// A crash state at the end of a log made by hand: file `wal-1`, id 1, was
    /// created and its entry synced, then `ops` came, none of them synced.
    fn at(ops: &[Op<()>]) -> Crash {
        let mut crash = Crash::default();
        [Op::Create("wal-1".into(), 1), Op::SyncDir(String::new(), 1)]
            .iter()
            .chain(ops)
            .for_each(|op| crash.step(op));
        crash
    }

    /// What the crash leaves of file `wal-1`.
    fn file(crash: &Crash, keep: Keep) -> Vec<u8> {
        crash.files(keep).remove("wal-1").unwrap()
    }

    /// Whether `got` is `n` zero bytes.
    fn zeros(got: &[u8], n: usize) -> bool {
        got.len() == n && got.iter().all(|b| *b == 0)
    }

    /// The `s` of each `Keep::AllHead(i, s)` in `ways`, for the write `i`.
    fn heads_in(ways: &[Keep], i: usize) -> Vec<usize> {
        ways.iter()
            .filter_map(|k| match k {
                Keep::AllHead(j, s) if *j == i => Some(*s),
                _ => None,
            })
            .collect()
    }

    /// S-2a-7 F1, as verdict B-1c-F corrects its sentence: the store's writer
    /// makes one `write_at` for each record, never one for a group batch, so
    /// this disk's first torn form, which always loses the write's first
    /// sector, can cut a record's beginning but cannot keep a beginning and
    /// tear what follows it. The form that keeps a beginning is for a record,
    /// or a page, of more than one sector whose beginning is there and whose
    /// end is not. Here two records' bytes lie in one write: a state with the
    /// first whole and the second cut inside it is made, by the new choices
    /// and by none of the old ones. The test is right as a test of the disk.
    #[test]
    fn t_torn_keeps_its_beginning() {
        // 1024 + 600 bytes from 0: the sectors 0 to 3 of the file.
        let (first, second) = ([0xAA; 1024], [0xBB; 600]);
        let mut batch = first.to_vec();
        batch.extend_from_slice(&second);
        let crash = at(&[Op::Write(1, 0, batch.clone())]);
        let torn = |keep: Keep| {
            let got = file(&crash, keep);
            got.len() == batch.len()
                && got[..1024] == first[..]
                && got[1024..1536] == second[..512]
                && got[1536..].iter().all(|b| *b == 0)
        };
        let ways = crash.choices(true);
        let found: Vec<Keep> = ways.iter().copied().filter(|k| torn(*k)).collect();
        assert_eq!(
            found,
            [Keep::AllHead(0, 3), Keep::OnlyHead(0, 3)],
            "the states with the first record whole and the second torn, of {ways:?}"
        );
        // The half: the first record whole and the second wholly lost.
        let got = file(&crash, Keep::AllHead(0, 2));
        assert!(got[..1024] == first[..] && got[1024..].iter().all(|b| *b == 0));
    }

    /// A sector is 512 bytes of the file, not of the write. A write that begins
    /// inside a sector is cut at the file's boundaries, and the sectors it is
    /// said to touch are the file's.
    #[test]
    fn t_torn_on_the_files_grid() {
        // [100, 1300): 1200 bytes, two sectors and a piece of the write's own
        // grid, but the sectors 0, 1 and 2 of the file.
        let (off, bytes) = (100usize, block(7, 1200));
        let crash = at(&[Op::Write(1, off as u64, bytes.clone())]);
        let ways = crash.choices(true);
        assert_eq!(heads_in(&ways, 0), [1, 2], "{ways:?}");
        for s in [1usize, 2] {
            // The write's bytes inside the file's sectors 0 to `s`.
            let there = (s * 512 - off).min(bytes.len());
            let want = |got: &[u8]| {
                got.len() == off + bytes.len()
                    && got[off..off + there] == bytes[..there]
                    && got[..off]
                        .iter()
                        .chain(got[off + there..].iter())
                        .all(|b| *b == 0)
            };
            assert!(want(&file(&crash, Keep::AllHead(0, s))), "AllHead(0, {s})");
            assert!(
                want(&file(&crash, Keep::OnlyHead(0, s))),
                "OnlyHead(0, {s})"
            );
        }
        // A write inside one sector of the file touches one sector: no such choice.
        let one = at(&[Op::Write(1, 300, block(3, 212))]);
        assert!(heads_in(&one.choices(true), 0).is_empty());
        // [300, 800) touches two: `s` is 1 alone, which keeps [300, 512).
        let two = at(&[Op::Write(1, 300, block(3, 500))]);
        assert_eq!(heads_in(&two.choices(true), 0), [1]);
        let got = file(&two, Keep::AllHead(0, 1));
        assert_eq!(&got[300..512], &block(3, 500)[..212]);
        assert!(got[512..800].iter().all(|b| *b == 0));
        // [300, 1336) touches three (1036 bytes): `s` is 1 and 2.
        let three = at(&[Op::Write(1, 300, block(3, 1036))]);
        assert_eq!(heads_in(&three.choices(true), 0), [1, 2]);
    }

    /// Card B-1c-F changes no state that the disk made before: every old
    /// choice is still made, first and in its order, and gives the files it
    /// gave; the torn form that keeps a beginning comes beside the old ones.
    #[test]
    fn t_old_choices_stay() {
        // Three loose operations of file 1: a write of 4 sectors, a set_len
        // and a write of 2.
        let (a, b) = (block(1, 2000), block(5, 600));
        let crash = at(&[
            Op::Write(1, 0, a.clone()),
            Op::SetLen(1, 4096),
            Op::Write(1, 4096, b.clone()),
        ]);
        let old = [
            Keep::None,
            Keep::All,
            Keep::AllBut(0),
            Keep::AllBut(1),
            Keep::AllBut(2),
            Keep::AllTorn(0),
            Keep::AllTorn(2),
            Keep::Only(2),
            Keep::OnlyTorn(2),
        ];
        let ways = crash.choices(true);
        assert_eq!(&ways[..old.len()], &old[..], "{ways:?}");
        let added = [
            Keep::AllHead(0, 1),
            Keep::AllHead(0, 2),
            Keep::AllHead(0, 3),
            Keep::AllHead(2, 1),
            Keep::OnlyHead(2, 1),
        ];
        assert_eq!(&ways[old.len()..], &added[..], "{ways:?}");
        // Without a fresh operation the choices that keep one alone are not
        // made, the new one no more than the old.
        let old = [
            Keep::None,
            Keep::All,
            Keep::AllBut(0),
            Keep::AllBut(1),
            Keep::AllBut(2),
            Keep::AllTorn(0),
            Keep::AllTorn(2),
        ];
        let ways = crash.choices(false);
        assert_eq!(&ways[..old.len()], &old[..], "{ways:?}");
        assert_eq!(&ways[old.len()..], &added[..4], "{ways:?}");

        // What the old choices give, by hand.
        let mut whole = a.clone();
        whole.resize(4096, 0);
        whole.extend_from_slice(&b);
        assert_eq!(file(&crash, Keep::All), whole, "all");
        assert!(file(&crash, Keep::None).is_empty(), "none");
        let got = file(&crash, Keep::AllBut(1));
        assert_eq!(got.len(), 4696);
        assert_eq!(
            &got[..2000],
            &a[..],
            "AllBut(1): the set_len lost, the writes there"
        );
        assert_eq!(&got[2000..], &whole[2000..]);
        let got = file(&crash, Keep::Only(2));
        assert_eq!(got.len(), 4096 + 600);
        assert!(zeros(&got[..4096], 4096));
        assert_eq!(&got[4096..], &b[..]);
        // The old torn form keeps every second sector of the write's own grid,
        // from the second on.
        let got = file(&crash, Keep::AllTorn(0));
        assert!(zeros(&got[..512], 512));
        assert_eq!(&got[512..1024], &a[512..1024]);
        assert!(zeros(&got[1024..1536], 512));
        assert_eq!(&got[1536..2000], &a[1536..2000]);
        assert_eq!(&got[4096..], &b[..]);
        let got = file(&crash, Keep::OnlyTorn(2));
        assert!(zeros(&got[..4096], 4096));
        assert!(zeros(&got[4096..4608], 512));
        assert_eq!(&got[4608..], &b[512..]);
        // Even for a write that begins inside a sector: its own grid.
        let (w, off) = (block(9, 1200), 100usize);
        let inside = at(&[Op::Write(1, off as u64, w.clone())]);
        let got = file(&inside, Keep::AllTorn(0));
        assert_eq!(got.len(), 1300);
        assert!(zeros(&got[off..off + 512], 512));
        assert_eq!(&got[off + 512..off + 1024], &w[512..1024]);
        assert!(zeros(&got[off + 1024..], 176));

        // The sets of few operations: every set, then each write torn by the
        // old form and by the new.
        let sets = crash.subsets();
        let each: Vec<Keep> = (0..8).map(Keep::These).collect();
        assert_eq!(&sets[..8], &each);
        let torn = [
            Keep::AllTorn(0),
            Keep::AllTorn(2),
            Keep::AllHead(0, 1),
            Keep::AllHead(0, 2),
            Keep::AllHead(0, 3),
            Keep::AllHead(2, 1),
        ];
        assert_eq!(&sets[8..], &torn[..]);
        // The new form cuts its write and keeps the others whole.
        let got = file(&crash, Keep::AllHead(0, 3));
        assert_eq!(got.len(), 4696);
        assert_eq!(&got[..1536], &a[..1536]);
        assert!(zeros(&got[1536..4096], 2560));
        assert_eq!(&got[4096..], &b[..]);
        let got = file(&crash, Keep::OnlyHead(2, 1));
        assert_eq!(got.len(), 4096 + 600);
        assert!(zeros(&got[..4096], 4096));
        assert_eq!(&got[4096..4608], &b[..512]);
        assert!(zeros(&got[4608..], 88));

        // What one `These` keeps, by hand (card B-1c-B, B-1c-F's NIT): the
        // set_len lost, both writes there; then the writes lost, the set_len
        // there, which leaves the file at its new length, all zeros.
        let got = file(&crash, Keep::These(0b101));
        assert_eq!(got.len(), 4696);
        assert_eq!(&got[..2000], &a[..]);
        assert!(zeros(&got[2000..4096], 2096));
        assert_eq!(&got[4096..], &b[..]);
        let got = file(&crash, Keep::These(0b010));
        assert_eq!(got.len(), 4096);
        assert!(zeros(&got, 4096));
        // Two overlapping writes: a state keeps what it keeps in the log's
        // order, so the later one's bytes are there where they overlap.
        let (first, second) = (block(1, 600), block(3, 600));
        let over = at(&[
            Op::Write(1, 0, first.clone()),
            Op::Write(1, 300, second.clone()),
        ]);
        // The second lost: the file does not grow to its end, since nothing of it is there.
        assert_eq!(file(&over, Keep::These(0b01)), first);
        let got = file(&over, Keep::These(0b10));
        assert_eq!(got.len(), 900);
        assert!(zeros(&got[..300], 300));
        assert_eq!(&got[300..], &second[..]);
        let got = file(&over, Keep::These(0b11));
        assert_eq!(&got[..300], &first[..300]);
        assert_eq!(&got[300..], &second[..]);
    }

    /// Whether two byte strings are the same.
    fn same(a: &[u8], b: &[u8]) -> bool {
        a == b
    }

    /// What a state keeps of one loose operation.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Piece {
        Lost,
        Part,
        Whole,
    }

    /// The loose operations of `t_random_subsets_are_seeded`: nine, a
    /// `set_len` in the middle and eight writes of two sectors each, 2048
    /// bytes apart.
    fn nine() -> Vec<Op<()>> {
        (0..9)
            .map(|i| {
                if i == 4 {
                    Op::SetLen(1, 9 * 2048)
                } else {
                    Op::Write(1, (i * 2048) as u64, block(i * 2, 1024))
                }
            })
            .collect()
    }

    /// What the state `keep` keeps of each of the nine: whole, in part or
    /// lost, read from the file.
    fn shape(crash: &Crash, keep: Keep) -> Vec<Piece> {
        let mut got = crash.files(keep).remove("wal-1").unwrap();
        let len = got.len();
        got.resize(9 * 2048, 0);
        (0..9)
            .map(|i| {
                // The `set_len` is there whole, or lost: the file's length says which.
                if i == 4 {
                    return if len == 9 * 2048 {
                        Piece::Whole
                    } else {
                        Piece::Lost
                    };
                }
                let at = i * 2048;
                let whole = same(&got[at..at + 1024], &block(i * 2, 1024));
                match (whole, zeros(&got[at..at + 1024], 1024)) {
                    (true, _) => Piece::Whole,
                    (_, true) => Piece::Lost,
                    _ => Piece::Part,
                }
            })
            .collect()
    }

    /// Above 7 loose operations every set was too many to make, and only the
    /// choices were left, which lose one piece or keep one. The seeded random
    /// states fill that: the same at each run, other at each cut, and among
    /// them a state in which two operations are lost and two others kept, out
    /// of nine.
    #[test]
    fn t_random_subsets_are_seeded() {
        let ops = nine();
        let crash = at(&ops);
        assert_eq!(crash.loose(), 9);
        // The choices as they were, then the random states, each named by the
        // cut's own number and by its own.
        let mut old = vec![Keep::None, Keep::All];
        old.extend((0..9).map(Keep::AllBut));
        old.extend((0..4).chain(5..9).map(Keep::AllTorn));
        old.extend([Keep::Only(8), Keep::OnlyTorn(8)]);
        old.extend((0..4).chain(5..9).map(|i| Keep::AllHead(i, 1)));
        old.push(Keep::OnlyHead(8, 1));
        let cut = 2 + 9;
        let random: Vec<Keep> = (0..RANDOM).map(|nth| Keep::Random { cut, nth }).collect();
        let ways = crash.subsets();
        assert_eq!(&ways[..old.len()], &old[..], "{ways:?}");
        assert_eq!(&ways[old.len()..], &random[..]);
        assert_eq!(ways.len(), old.len() + RANDOM);

        // The same twice, and made again alone from what it names.
        assert_eq!(crash.subsets(), ways);
        let again = at(&ops);
        assert_eq!((crash.steps, again.steps), (cut, cut));
        for keep in &random {
            let got = crash.files(*keep);
            assert_eq!(crash.files(*keep), got, "{keep:?}");
            assert_eq!(again.files(*keep), got, "{keep:?}, made again");
        }
        let distinct: BTreeSet<Files> = random.iter().map(|k| crash.files(*k)).collect();
        assert!(
            distinct.len() >= RANDOM / 2,
            "{} of {RANDOM} states differ",
            distinct.len()
        );

        // Other at each cut: one call more, which leaves the nine as they are.
        let mut next = ops.clone();
        next.push(Op::Quiet("read_at"));
        let next = at(&next);
        assert_eq!(next.loose(), 9);
        let alike = (0..RANDOM)
            .filter(|&nth| {
                crash.files(Keep::Random { cut, nth })
                    == next.files(Keep::Random { cut: cut + 1, nth })
            })
            .count();
        assert_eq!(alike, 0, "random states that the next cut makes the same");
        assert_eq!(
            next.subsets()[old.len()],
            Keep::Random {
                cut: cut + 1,
                nth: 0
            }
        );

        // Each operation kept, lost, or kept sector by sector: a state with
        // two lost and two others kept occurs, and one with a write in part.
        let shapes: Vec<Vec<Piece>> = random.iter().map(|k| shape(&crash, *k)).collect();
        let count = |s: &[Piece], p: Piece| s.iter().filter(|x| **x == p).count();
        let mixed: Vec<usize> = (0..RANDOM)
            .filter(|&nth| {
                count(&shapes[nth], Piece::Lost) >= 2 && count(&shapes[nth], Piece::Whole) >= 2
            })
            .collect();
        assert!(
            !mixed.is_empty(),
            "no state with two lost and two kept: {shapes:?}"
        );
        // And one with exactly two lost and exactly two others kept.
        let exact: Vec<usize> = (0..RANDOM)
            .filter(|&nth| {
                count(&shapes[nth], Piece::Lost) == 2 && count(&shapes[nth], Piece::Whole) == 2
            })
            .collect();
        assert!(
            !exact.is_empty(),
            "no state with exactly two lost and two kept: {shapes:?}"
        );
        let parts: Vec<usize> = (0..RANDOM)
            .filter(|&nth| count(&shapes[nth], Piece::Part) > 0)
            .collect();
        assert!(
            !parts.is_empty(),
            "no state keeps a write sector by sector: {shapes:?}"
        );
        // A write in part is one sector of it, not any other length.
        let nth = parts[0];
        let got = crash
            .files(Keep::Random { cut, nth })
            .remove("wal-1")
            .unwrap();
        let i = (0..9)
            .filter(|i| *i != 4)
            .find(|i| shapes[nth][*i] == Piece::Part)
            .unwrap();
        let (off, w) = (i * 2048, block(i * 2, 1024));
        let one = same(&got[off..off + 512], &w[..512]) && zeros(&got[off + 512..off + 1024], 512);
        let other =
            zeros(&got[off..off + 512], 512) && same(&got[off + 512..off + 1024], &w[512..]);
        assert!(
            one || other,
            "write {i} of state {nth}: neither sector whole"
        );

        // More loose operations than `Keep::These` has bits: no set is made,
        // the random states are, and each is a state of its own.
        let many: Vec<Op<()>> = (0..70)
            .map(|i| Op::Write(1, (i * 512) as u64, block(i, 512)))
            .collect();
        let many = at(&many);
        let ways = many.subsets();
        assert!(ways.iter().all(|k| !matches!(k, Keep::These(_))));
        let states: Vec<&Keep> = ways
            .iter()
            .filter(|k| matches!(k, Keep::Random { .. }))
            .collect();
        assert_eq!(states.len(), RANDOM);
        let first = Keep::Random {
            cut: 2 + 70,
            nth: 0,
        };
        let got = many.files(first).remove("wal-1").unwrap();
        assert_eq!(&got[..512], &block(0, 512)[..], "{first:?}");
        assert!(zeros(&got[1536..2560], 1024), "{first:?}");
        // Fewer, by a parameter of the call and not by a global change.
        assert_eq!(many.subsets_with(3).len(), ways.len() - RANDOM + 3);
        assert_eq!(many.subsets_with(0).len(), ways.len() - RANDOM);
        // Few operations: the sets, and no random state.
        let few = at(&ops[..6]);
        assert!(
            few.subsets()
                .iter()
                .all(|k| !matches!(k, Keep::Random { .. }))
        );
        // 64 sets, and each of the five writes torn by either form.
        assert_eq!(few.subsets().len(), 64 + 2 * 5);
    }
}
