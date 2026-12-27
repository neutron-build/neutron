//! Card A-6c's writer under A-4c0's interleaving harness.
#![allow(dead_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use nucleus_store_testkit as harness;
mod wal_common;

use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::Duration;

use harness::{Bounds, EXHAUSTIVE_CAP, Explore, Harness, Shuttle, check};
use nucleus_env::{Env, EnvError, File, MemEnv, OpenMode};
use nucleus_store::store::StoreError;
use nucleus_store::sync::{Condvar, Mutex};
use nucleus_store::wal::append::Resume;
use nucleus_store::wal::segment::{WalDir, ensure_segment, segment_first, segment_path};
use nucleus_store::wal::walk::{StopReason, WalkEnd};
use nucleus_store::wal::writer::{CommitMode, Writer};
use nucleus_store::wal::{Body, Op, Record, TxnId};
use wal_common::{S, Seen, collect, commit, ddl_payload, io_error, stamp_of, start};

/// What a power cut leaves. A failed sync loses what it covered, and a later
/// one succeeds over the loss, whichever handle it goes through: the least
/// ENV-SYNCFAIL-1 promises.
#[derive(Default)]
struct Platter {
    /// Durable bytes, by segment.
    bytes: BTreeMap<String, Vec<u8>>,
    /// Written, and neither made durable nor lost: `(offset, bytes)`, by
    /// segment and by the write's number.
    dirty: BTreeMap<String, BTreeMap<usize, (u64, Vec<u8>)>>,
    writes: usize,
    /// Created, and their entry neither durable nor lost.
    created: BTreeSet<String>,
    /// Entries of `wal/` that are durable.
    entries: BTreeSet<String>,
    /// The first record that says more was durable than its syncs had made so.
    above: Option<String>,
}
impl Platter {
    /// The writes a sync that starts now covers.
    fn covered(&self, path: &str) -> Vec<usize> {
        let of = self.dirty.get(path);
        of.map_or(Vec::new(), |d| d.keys().copied().collect())
    }
    /// The sync of `covered` ends: whatever another sync has lost since is
    /// not there to be made durable.
    fn synced(&mut self, path: &str, covered: &[usize], ok: bool) {
        let dirty = self.dirty.entry(path.into()).or_default();
        for n in covered {
            if let Some((off, b)) = dirty.remove(n)
                && ok
            {
                let file = self.bytes.entry(path.into());
                let file = file.or_insert_with(|| vec![0; S as usize]);
                file[off as usize..][..b.len()].copy_from_slice(&b);
            }
        }
    }
    /// The file takes its bytes and its unsynced writes to the new name. The
    /// old entry is gone at once and the new one counts as created, so a
    /// `sync_dir` that fails loses it, and one that comes later cannot bring
    /// it back.
    fn renamed(&mut self, from: &str, to: &str) {
        let bytes = self.bytes.remove(from);
        self.bytes.remove(to);
        self.bytes.extend(bytes.map(|b| (to.into(), b)));
        let dirty = self.dirty.remove(from);
        self.dirty.remove(to);
        self.dirty.extend(dirty.map(|d| (to.into(), d)));
        self.created.remove(from);
        self.entries.remove(from);
        self.entries.remove(to);
        self.created.insert(to.into());
    }
}
type Images = Arc<StdMutex<Platter>>;
type Counts = Arc<StdMutex<BTreeMap<&'static str, usize>>>;
type Fail = Option<(&'static str, usize)>;

/// Counts a call of `op`, and fails it if it is the `fail`-th.
fn enter(fail: Fail, counts: &Counts, op: &'static str, path: &str) -> Result<(), EnvError> {
    let n = {
        let mut c = lock(counts);
        let n = c.entry(op).or_insert(0);
        *n += 1;
        *n - 1
    };
    if fail == Some((op, n)) {
        return Err(io_error(op, path));
    }
    Ok(())
}

/// A flag of the model's.
struct Flag<H: Harness>(Mutex<H, bool>, Condvar<H>);
impl<H: Harness> Flag<H> {
    fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(false), Condvar::new()))
    }
    fn set(&self) {
        if let Ok(mut g) = self.0.lock() {
            *g = true;
        }
        self.1.notify_all();
    }
    fn wait(&self) -> Result<(), StoreError> {
        let mut g = self.0.lock()?;
        while !*g {
            g = self.1.wait(g)?;
        }
        Ok(())
    }
}

/// MemEnv over a platter: a sync makes durable what the file held when the
/// sync started, and only once it has returned.
struct RaceEnv<H: Harness> {
    mem: MemEnv,
    durable: Images,
    /// Fails the n-th call of the op, counted from 0.
    fail: Fail,
    counts: Counts,
    /// Held before a segment is created.
    create_gate: Option<Arc<Flag<H>>>,
    /// No scheduling point inside `sync_data`. A yield there puts the thread
    /// behind the others, which hides what follows its return.
    quiet: bool,
    /// Where the WAL starts: from there on each record's stamp is judged.
    from: Option<u64>,
    _h: PhantomData<fn() -> H>,
}
struct RaceFile<H: Harness> {
    inner: <MemEnv as Env>::File,
    path: String,
    durable: Images,
    fail: Fail,
    counts: Counts,
    quiet: bool,
    from: Option<u64>,
    _h: PhantomData<fn() -> H>,
}
fn lock<T>(m: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
impl<H: Harness> RaceEnv<H> {
    fn new() -> Self {
        let mem = MemEnv::new(7);
        mem.create_dir("wal").expect("wal/");
        Self {
            mem,
            durable: Images::default(),
            fail: None,
            counts: Arc::default(),
            create_gate: None,
            quiet: false,
            from: None,
            _h: PhantomData,
        }
    }
}
/// Records whose stamp names a place past the WAL's start: what was judged is not
/// nothing.
static CLAIMS: AtomicUsize = AtomicUsize::new(0);

impl<H: Harness> RaceFile<H> {
    /// I-WAL-WITNESS, the writer's half: of the records in `batch`, none has a
    /// stamped end above what the syncs that have returned made durable.
    fn judge_stamps(&self, mut batch: &[u8]) -> Result<(), String> {
        let Some(from) = self.from else {
            return Ok(());
        };
        // The hop's flight may be written before the first segment is made: until
        // that one's name is durable, nothing past the start is.
        let first = segment_path(WalDir::PLAIN, segment_first(from, S));
        let durable = if lock(&self.durable).entries.contains(&first) {
            walk_image(&self.durable, from)?.0
        } else {
            from
        };
        while !batch.is_empty() {
            let (lsn, claim) = stamp_of(batch);
            let end = claim.map(|d| lsn - d);
            CLAIMS.fetch_add(usize::from(end > Some(from)), Relaxed);
            if end > Some(durable) {
                return Err(format!(
                    "the record at {lsn} says {end:?} is durable, and {durable} is"
                ));
            }
            batch = &batch[u32::from_le_bytes([batch[4], batch[5], batch[6], batch[7]]) as usize..];
        }
        Ok(())
    }
    fn enter(&self, op: &'static str) -> Result<(), EnvError> {
        enter(self.fail, &self.counts, op, &self.path)
    }
    /// `sync_all` is a making's: no scheduling point, it holds the handles.
    fn sync(&self, op: &'static str) -> Result<(), EnvError> {
        let covered = lock(&self.durable).covered(&self.path);
        let r = self.enter(op);
        if r.is_ok() && op == "sync_data" && !self.quiet {
            H::yield_now();
        }
        lock(&self.durable).synced(&self.path, &covered, r.is_ok());
        r
    }
}
impl<H: Harness> Env for RaceEnv<H> {
    type File = RaceFile<H>;
    fn open(&self, path: &str, mode: OpenMode) -> Result<Self::File, EnvError> {
        if mode == OpenMode::CreateNew
            && let Some(g) = &self.create_gate
        {
            g.wait().map_err(|_| io_error("open", path))?;
        }
        let inner = self.mem.open(path, mode)?;
        if mode == OpenMode::CreateNew {
            lock(&self.durable).created.insert(path.into());
        }
        Ok(RaceFile {
            inner,
            path: path.into(),
            durable: Arc::clone(&self.durable),
            fail: self.fail,
            counts: Arc::clone(&self.counts),
            quiet: self.quiet,
            from: self.from,
            _h: PhantomData,
        })
    }
    fn create_dir(&self, p: &str) -> Result<(), EnvError> {
        self.mem.create_dir(p)
    }
    fn sync_dir(&self, p: &str) -> Result<(), EnvError> {
        let mut d = lock(&self.durable);
        let created = std::mem::take(&mut d.created);
        enter(self.fail, &self.counts, "sync_dir", p)?;
        d.entries.extend(created);
        self.mem.sync_dir(p)
    }
    fn rename(&self, a: &str, b: &str) -> Result<(), EnvError> {
        // The platter first: no scheduling point lies between the two.
        let mut d = lock(&self.durable);
        enter(self.fail, &self.counts, "rename", a)?;
        self.mem.rename(a, b)?;
        d.renamed(a, b);
        Ok(())
    }
    fn remove(&self, p: &str) -> Result<(), EnvError> {
        self.mem.remove(p)
    }
    fn exists(&self, p: &str) -> Result<bool, EnvError> {
        self.mem.exists(p)
    }
    fn list_dir(&self, p: &str) -> Result<Vec<String>, EnvError> {
        self.mem.list_dir(p)
    }
    fn now(&self) -> Duration {
        self.mem.now()
    }
    fn sleep(&self, d: Duration) {
        self.mem.sleep(d)
    }
    fn rand(&self) -> u64 {
        self.mem.rand()
    }
    fn secret(&self, b: &mut [u8]) -> Result<(), EnvError> {
        self.mem.secret(b)
    }
}
impl<H: Harness> File for RaceFile<H> {
    fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize, EnvError> {
        self.inner.read_at(o, b)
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
    fn write_at(&self, o: u64, b: &[u8]) -> Result<(), EnvError> {
        self.enter("write_at")?;
        let judged = self.judge_stamps(b);
        if let Err(e) = judged {
            lock(&self.durable).above.get_or_insert(e);
        }
        self.inner.write_at(o, b)?;
        let mut d = lock(&self.durable);
        d.writes += 1;
        let n = d.writes;
        let of = d.dirty.entry(self.path.clone()).or_default();
        of.insert(n, (o, b.to_vec()));
        Ok(())
    }
    fn sync_data(&self) -> Result<(), EnvError> {
        self.sync("sync_data")
    }
    fn sync_all(&self) -> Result<(), EnvError> {
        self.sync("sync_all")
    }
    fn set_len(&self, n: u64) -> Result<(), EnvError> {
        self.inner.set_len(n)
    }
    fn len(&self) -> Result<u64, EnvError> {
        self.inner.len()
    }
}

type W<H> = Writer<Arc<RaceEnv<H>>, H>;

fn text(e: StoreError) -> String {
    e.to_string()
}

/// The writer at `pos`, the first record of its WAL there.
fn writer<H: Harness>(env: RaceEnv<H>, pos: u64, w_buf: u64) -> Result<Arc<W<H>>, String> {
    let at = Resume {
        append_pos: pos,
        prev_lsn: u64::MAX,
        prev_crc: 0,
        durable_end: pos,
    };
    Writer::new(Arc::new(env), WalDir::PLAIN, S, 1, at, 0, w_buf)
        .map(Arc::new)
        .map_err(text)
}

/// Every record a walk of the platter accepts from `pos`, and where it stops.
fn walk_image(image: &Images, pos: u64) -> Result<(u64, Vec<Seen>), String> {
    let env = MemEnv::new(7);
    env.create_dir("wal").map_err(|e| e.to_string())?;
    let disk = lock(image);
    for path in &disk.entries {
        let zeros = vec![0; S as usize];
        let bytes = disk.bytes.get(path).unwrap_or(&zeros);
        let f = env
            .open(path, OpenMode::CreateNew)
            .map_err(|e| e.to_string())?;
        f.set_len(bytes.len() as u64).map_err(|e| e.to_string())?;
        f.write_at(0, bytes).map_err(|e| e.to_string())?;
    }
    walk_env(&env, pos)
}
/// `durable_end` is true: the platter's stream from `pos` reaches it.
fn durable_is_true<H: Harness>(w: &W<H>, image: &Images, pos: u64) -> Result<(), String> {
    let (_, durable) = w.frontiers().map_err(text)?;
    if durable > pos {
        let (end, _) = walk_image(image, pos)?;
        if end < durable {
            return Err(format!("durable_end {durable} over a stream to {end}"));
        }
    }
    Ok(())
}
fn walk_env(env: &MemEnv, pos: u64) -> Result<(u64, Vec<Seen>), String> {
    let (walk, seen) = collect(env, &start(pos, (u64::MAX, 0), 0)).map_err(text)?;
    let end = walk
        .valid_end()
        .ok_or_else(|| format!("the walk reports damage: {:?}", walk.end))?;
    Ok((end, seen))
}

fn chunk<'a>(n: u64, seq: u32, payload: &'a [u8]) -> Record<'a> {
    Record {
        txn: TxnId { boot: 1, n },
        body: Body::Chunk {
            seq,
            ops: vec![Op::Ddl { bytes: payload }],
        },
    }
}

/// The commits' ts source: takes the next number under a std mutex of its
/// own, which holds across no model operation.
#[derive(Clone, Default)]
struct Ts(Arc<StdMutex<u64>>);
impl Ts {
    fn next(&self) -> Result<u64, StoreError> {
        let mut g = lock(&self.0);
        *g += 1;
        Ok(*g)
    }
}

/// The whole stream at the end: every record there, chained, ts in order.
fn whole(w_end: u64, env_end: u64, seen: &[Seen], commits: usize) -> Result<(), String> {
    if w_end != env_end {
        return Err(format!("the walk stops at {env_end}, not {w_end}"));
    }
    let ts: Vec<u64> = seen
        .iter()
        .map(|s| s.commit_ts)
        .filter(|t| *t > 0)
        .collect();
    if ts.len() != commits || !ts.is_sorted_by(|a, b| a < b) {
        return Err(format!("I-WAL-TS-ORDER: {ts:?}"));
    }
    Ok(())
}

/// Each thread appends the commits its row lists and waits for each ack; the
/// oracle is read at the ack. Under the least buffer an append's return is
/// judged too: what is reserved and not below `written_end` fits in it.
fn acks<H: Harness>(
    pos: u64,
    w_buf: u64,
    rows: &'static [&'static [(u64, CommitMode)]],
    fail: Option<(&'static str, usize)>,
) -> Result<(), String> {
    let mut env = RaceEnv::<H>::new();
    env.fail = fail;
    env.from = Some(pos);
    let (durable, mem) = (Arc::clone(&env.durable), env.mem.clone());
    let w = writer(env, pos, w_buf)?;
    let ts = Ts::default();
    let mut threads = Vec::new();
    // `(end, bytes held)` of the appends that have returned.
    let reserved: Arc<StdMutex<Vec<(u64, u64)>>> = Arc::default();
    for (t, row) in rows.iter().enumerate() {
        let reserved = Arc::clone(&reserved);
        let (w, ts, durable, mem) = (
            Arc::clone(&w),
            ts.clone(),
            Arc::clone(&durable),
            mem.clone(),
        );
        threads.push(H::spawn(move || -> Result<(), String> {
            for (i, (len, mode)) in row.iter().enumerate() {
                let p = ddl_payload(*len, i as u64);
                let n = (t * 10 + i + 1) as u64;
                let r = w
                    .append_commit(&commit(1, n, 1, &p), || ts.next())
                    .and_then(|(a, _)| {
                        if w_buf == LEAST && fail.is_none() {
                            let hop = a.segment_end.map_or(0, |_| 57);
                            lock(&reserved).push((a.end, *len + hop));
                            let mine = lock(&reserved).clone();
                            let (written, _) = w.frontiers()?;
                            let live = mine.iter().filter(|r| r.0 > written);
                            let sum: u64 = live.map(|r| r.1).sum();
                            if sum > w_buf {
                                let what = format!("{sum} bytes in a buffer of {w_buf}");
                                return Err(StoreError::Invalid(what));
                            }
                        }
                        w.commit(a.end, *mode).map(|()| a)
                    });
                let a = match r {
                    Ok(a) => a,
                    Err(StoreError::Env(_)) if fail.is_some() => return Ok(()),
                    Err(e) => return Err(text(e)),
                };
                let (end, _) = match mode {
                    CommitMode::On => walk_image(&durable, pos)?,
                    CommitMode::Off => walk_env(&mem, pos)?,
                };
                if end < a.end {
                    return Err(format!(
                        "acked {mode:?} at {} with a stream to {end}",
                        a.end
                    ));
                }
            }
            Ok(())
        }));
    }
    let mut all = Ok(());
    for t in threads {
        let r = H::join(t).and_then(|r| r);
        if all.is_ok() {
            all = r;
        }
    }
    all?;
    durable_is_true(&w, &durable, pos)?;
    if let Some(above) = lock(&durable).above.take() {
        return Err(above);
    }
    if fail.is_some() {
        return match w.commit(w.position().map_err(text)?, CommitMode::On) {
            Err(StoreError::Env(_)) => Ok(()),
            other => Err(format!("the latch: {other:?}")),
        };
    }
    let end = w.position().map_err(text)?;
    w.commit(end, CommitMode::On).map_err(text)?;
    let (got, seen) = walk_image(&durable, pos)?;
    whole(end, got, &seen, rows.iter().map(|r| r.len()).sum())
}

/// Two committers whose flights go into one new segment, whose creation
/// fails once in `op`: neither is acked, and nobody creates it again, since a
/// second `op` may well succeed over what the first one lost.
fn creation_fails<H: Harness>(op: &'static str) -> Result<(), String> {
    let mut env = RaceEnv::<H>::new();
    env.fail = Some((op, 0));
    let counts = Arc::clone(&env.counts);
    let w = writer(env, 0, 4096)?;
    let mut threads = Vec::new();
    let mut ends = Vec::new();
    for n in 1..=2u64 {
        let p = ddl_payload(100, n);
        let (a, _) = w
            .append_commit(&commit(1, n, 1, &p), || Ok(n))
            .map_err(text)?;
        ends.push(a.end);
    }
    for end in ends {
        let w = Arc::clone(&w);
        threads.push(H::spawn(move || match w.commit(end, On) {
            Err(StoreError::Env(_)) => Ok(()),
            other => Err(format!("{other:?} at {end} in a segment never made")),
        }));
    }
    let mut all = Ok(());
    for t in threads {
        let r = H::join(t).and_then(|r| r);
        if all.is_ok() {
            all = r;
        }
    }
    all?;
    match lock(&counts).get(op) {
        Some(1) => Ok(()),
        n => Err(format!("the creation was tried {n:?} times")),
    }
}

/// An earlier boot's record is in segment 0, written and never synced. One
/// thread runs step 1's wait for it (§13) while another writes this boot's
/// first record, whose making of the segment fails. The failure may
/// lose the earlier record: no ack, and no `durable_end`, may cover it then.
fn sync_beside_making<H: Harness>() -> Result<(), String> {
    let mut env = RaceEnv::<H>::new();
    // The earlier boot's making is call 0.
    env.fail = Some(("sync_all", 1));
    let env = Arc::new(env);
    let durable = Arc::clone(&env.durable);
    let mut at = Resume {
        append_pos: 0,
        prev_lsn: u64::MAX,
        prev_crc: 0,
        durable_end: 0,
    };
    let old: W<H> =
        Writer::new(Arc::clone(&env), WalDir::PLAIN, S, 1, at, 0, 4096).map_err(text)?;
    let p = ddl_payload(200, 1);
    let r = old.append_commit(&commit(1, 1, 1, &p), || Ok(1));
    let (a, _) = r.map_err(text)?;
    old.commit(a.end, Off).map_err(text)?;
    (at.append_pos, at.prev_lsn, at.prev_crc) = (a.end, a.lsn, a.crc);
    let w: W<H> = Writer::new(env, WalDir::PLAIN, S, 2, at, 1, 4096).map_err(text)?;
    let w = Arc::new(w);
    let p = ddl_payload(100, 2);
    w.append_commit(&commit(2, 2, 1, &p), || Ok(2))
        .map_err(text)?;
    let step1 = {
        let (w, durable) = (Arc::clone(&w), Arc::clone(&durable));
        H::spawn(move || match w.commit(a.end, On) {
            Err(StoreError::Env(_)) => Ok(()),
            Err(e) => Err(text(e)),
            Ok(()) => match walk_image(&durable, 0)? {
                (end, _) if end >= a.end => Ok(()),
                (end, _) => Err(format!("step 1 is done at {} over {end}", a.end)),
            },
        })
    };
    let making = {
        let w = Arc::clone(&w);
        H::spawn(move || match w.write_ready() {
            Err(StoreError::Env(_)) => Ok(()),
            other => Err(format!("{other:?} from the failed making")),
        })
    };
    let (a, b) = (
        H::join(step1).and_then(|r| r),
        H::join(making).and_then(|r| r),
    );
    a?;
    b?;
    durable_is_true(&w, &durable, 0)
}

/// Step 6's rename beside a commit whose record begins the next segment. The
/// rename fails in `op`. When it came first and its `sync_dir` was the one to
/// fail, the next segment is the renamed file and its entry is lost, and a
/// making's own `sync_dir` would succeed over that: no ack, and no
/// `durable_end`, may cover the record there.
fn sync_beside_rename<H: Harness>(op: &'static str) -> Result<(), String> {
    let mut env = RaceEnv::<H>::new();
    // A yield in the commit's sync would let the recycling go on to its stop.
    env.quiet = true;
    // Before the rename `wal/` is synced twice: for segment 0 and for S.
    env.fail = Some((op, if op == "sync_dir" { 2 } else { 0 }));
    ensure_segment(&env, WalDir::PLAIN, S, 0).map_err(text)?;
    let durable = Arc::clone(&env.durable);
    let w = writer(env, S, 4096)?;
    let put = |w: &W<H>, n| {
        let p = ddl_payload(200, n);
        let r = w.append_commit(&commit(1, n, 1, &p), || Ok(n));
        r.map(|(a, _)| a.end)
    };
    for n in 1..=4 {
        let end = put(&w, n).map_err(text)?;
        w.commit(end, On).map_err(text)?;
    }
    let recycling = {
        let w = Arc::clone(&w);
        H::spawn(move || match w.recycle_below(S) {
            Err(StoreError::Env(_)) => Ok(()),
            other => Err(format!("{other:?} from a recycling that fails")),
        })
    };
    let committing = {
        let (w, durable) = (Arc::clone(&w), Arc::clone(&durable));
        // The append is the thread's own: a recycling's target lies above the
        // append position, so only a later record can reach it.
        H::spawn(move || {
            let r = put(&w, 5).and_then(|end| w.commit(end, On).map(|()| end));
            let end = match r {
                Err(StoreError::Env(_)) => return Ok(()),
                r => r.map_err(text)?,
            };
            match walk_image(&durable, S)? {
                (got, _) if got >= end => Ok(()),
                (got, _) => Err(format!("acked at {end} with a stream to {got}")),
            }
        })
    };
    let (a, b) = (
        H::join(recycling).and_then(|r| r),
        H::join(committing).and_then(|r| r),
    );
    a?;
    b?;
    durable_is_true(&w, &durable, S)
}

/// Two threads sync one written record. One `sync_data` runs: a second is
/// needless after one that ended well, and after one that failed (`fail`) it
/// may succeed over what that one lost.
fn sync_once<H: Harness>(fail: bool) -> Result<(), String> {
    let mut env = RaceEnv::<H>::new();
    env.quiet = true;
    env.fail = fail.then_some(("sync_data", 0));
    let (durable, counts) = (Arc::clone(&env.durable), Arc::clone(&env.counts));
    let w = writer(env, 0, 4096)?;
    let p = ddl_payload(100, 1);
    w.append_commit(&commit(1, 1, 1, &p), || Ok(1))
        .map_err(text)?;
    w.commit(100, Off).map_err(text)?;
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let w = Arc::clone(&w);
            H::spawn(move || match w.sync_ready() {
                Err(StoreError::Env(_)) if fail => Ok(true),
                Ok(true) if !fail => Ok(true),
                Ok(false) => Ok(false),
                other => Err(format!("{other:?} with a sync that fails: {fail}")),
            })
        })
        .collect();
    let mut ran = false;
    for t in threads {
        ran |= H::join(t).and_then(|r| r)?;
    }
    durable_is_true(&w, &durable, 0)?;
    let n = lock(&counts).get("sync_data").copied();
    match (n, w.frontiers().map_err(text)?.1) {
        (Some(1), 100) if ran && !fail => Ok(()),
        (Some(1), 0) if ran && fail => Ok(()),
        other => Err(format!("syncs and durable_end: {other:?}, ran: {ran}")),
    }
}

/// A refused append that held the whole buffer wakes the appender that waits
/// for the room: nothing is reserved, so nothing else ever would.
fn refusal_wakes<H: Harness>() -> Result<(), String> {
    let w = writer(RaceEnv::<H>::new(), 0, LEAST)?;
    let refused = {
        let w = Arc::clone(&w);
        H::spawn(move || {
            let p = ddl_payload(256, 1);
            match w.append_commit(&commit(1, 1, 1, &p), || Ok(0)) {
                Err(StoreError::Invalid(_)) => Ok(()),
                other => Err(format!("ts 0: {other:?}")),
            }
        })
    };
    let waits = {
        let w = Arc::clone(&w);
        H::spawn(move || {
            let p = ddl_payload(256, 2);
            let r = w.append_chunk(&chunk(2, 0, &p[9..]));
            r.map(|_| ()).map_err(text)
        })
    };
    let (a, b) = (
        H::join(refused).and_then(|r| r),
        H::join(waits).and_then(|r| r),
    );
    a?;
    b
}

/// The snapshot is one point of the stream (§13 step 0 item 2): the marker
/// beside it is in all of its fields or in none.
fn snapshot_beside_marker<H: Harness>() -> Result<(), String> {
    let w = writer(RaceEnv::<H>::new(), 0, 4096)?;
    let p = ddl_payload(100, 1);
    let c = w.append_chunk(&chunk(7, 0, &p[9..])).map_err(text)?;
    let marker = {
        let w = Arc::clone(&w);
        H::spawn(move || {
            let body = Body::CommitMarker {
                commit_ts: 1,
                nchunks: 1,
            };
            let txn = TxnId { boot: 1, n: 7 };
            let r = w.append_commit(&Record { txn, body }, || Ok(5));
            r.map(|(a, _)| a).map_err(text)
        })
    };
    let reads = {
        let w = Arc::clone(&w);
        H::spawn(move || w.snapshot().map_err(text))
    };
    let (m, s) = (H::join(marker), H::join(reads));
    let (m, s) = (m.and_then(|r| r)?, s.and_then(|r| r)?);
    let set = s.open.get(&7).and_then(|o| o.marker_ts);
    match (s.position, s.head, s.ts_hi, set) {
        (pos, head, 0, None) if (pos, head) == (c.end, (c.lsn, c.crc)) => Ok(()),
        (pos, head, 5, Some(5)) if (pos, head) == (m.end, (m.lsn, m.crc)) => Ok(()),
        other => Err(format!("two points in one snapshot: {other:?}")),
    }
}

/// Two commits reserved at once and nothing written until both are.
fn order<H: Harness>() -> Result<(), String> {
    let env = RaceEnv::<H>::new();
    let mem = env.mem.clone();
    let w = writer(env, 0, 4096)?;
    let ts = Ts::default();
    let threads: Vec<_> = (1..=2u64)
        .map(|n| {
            let (w, ts) = (Arc::clone(&w), ts.clone());
            H::spawn(move || {
                let p = ddl_payload(100, n);
                w.append_commit(&commit(1, n, 1, &p), || ts.next())
                    .map(|_| ())
                    .map_err(text)
            })
        })
        .collect();
    for t in threads {
        H::join(t).and_then(|r| r)?;
    }
    w.commit(200, CommitMode::Off).map_err(text)?;
    let (end, seen) = walk_env(&mem, 0)?;
    whole(200, end, &seen, 2)
}

/// Two appenders that share no order section: a commit and a chunk. The
/// chain holds only if each reads the head inside its own critical section.
fn head<H: Harness>() -> Result<(), String> {
    let env = RaceEnv::<H>::new();
    let mem = env.mem.clone();
    let w = writer(env, 0, 4096)?;
    let a = {
        let w = Arc::clone(&w);
        H::spawn(move || {
            let p = ddl_payload(100, 1);
            w.append_commit(&commit(1, 1, 1, &p), || Ok(5))
                .map(|_| ())
                .map_err(text)
        })
    };
    let b = {
        let w = Arc::clone(&w);
        H::spawn(move || {
            let p = ddl_payload(100, 2);
            w.append_chunk(&chunk(2, 0, &p[9..]))
                .map(|_| ())
                .map_err(text)
        })
    };
    let (a, b) = (H::join(a).and_then(|r| r), H::join(b).and_then(|r| r));
    a?;
    b?;
    let end = w.position().map_err(text)?;
    w.commit(end, CommitMode::Off).map_err(text)?;
    let (got, seen) = walk_env(&mem, 0)?;
    whole(end, got, &seen, 1)
}

/// A buffer of one record: three appenders, nobody commits.
fn room<H: Harness>(threads: u64, each: u64) -> Result<(), String> {
    let env = RaceEnv::<H>::new();
    let mem = env.mem.clone();
    let w = writer(env, 0, 313)?;
    let handles: Vec<_> = (1..=threads)
        .map(|n| {
            let w = Arc::clone(&w);
            H::spawn(move || {
                for seq in 0..each {
                    let p = ddl_payload(256, seq);
                    w.append_chunk(&chunk(n, seq as u32, &p[9..]))
                        .map_err(text)?;
                }
                Ok::<(), String>(())
            })
        })
        .collect();
    for t in handles {
        H::join(t).and_then(|r| r)?;
    }
    let end = w.position().map_err(text)?;
    w.commit(end, CommitMode::Off).map_err(text)?;
    let (got, seen) = walk_env(&mem, 0)?;
    if seen.iter().filter(|s| s.commit_ts == 0 && s.n > 0).count() != (threads * each) as usize {
        return Err("a chunk is missing".into());
    }
    whole(end, got, &seen, 0)
}

/// G4 (the S-GAMMA gate's rule): a chunk's append, hopping, returns while a
/// committer inside the I-WAL-TS-ORDER section waits for it.
fn chunk_in_order_section<H: Harness>() -> Result<(), String> {
    let env = RaceEnv::<H>::new();
    let mem = env.mem.clone();
    let w = writer(env, HOPS, 4096)?;
    let (inside, returned) = (Flag::<H>::new(), Flag::<H>::new());
    let a = {
        let (w, inside, returned) = (Arc::clone(&w), Arc::clone(&inside), Arc::clone(&returned));
        H::spawn(move || {
            let p = ddl_payload(100, 1);
            w.append_commit(&commit(1, 1, 1, &p), || {
                inside.set();
                returned.wait()?;
                Ok(5)
            })
            .map(|_| ())
            .map_err(text)
        })
    };
    let b = {
        let w = Arc::clone(&w);
        H::spawn(move || {
            let p = ddl_payload(200, 2);
            let r = inside
                .wait()
                .and_then(|()| w.append_chunk(&chunk(2, 0, &p[9..])));
            returned.set();
            r.map(|_| ()).map_err(text)
        })
    };
    let (a, b) = (H::join(a).and_then(|r| r), H::join(b).and_then(|r| r));
    a?;
    b?;
    let end = w.position().map_err(text)?;
    w.commit(end, CommitMode::Off).map_err(text)?;
    let (got, seen) = walk_env(&mem, HOPS)?;
    whole(end, got, &seen, 1)
}

/// Two committers of one reserved record, `Off`: one writes it, the other
/// must not sleep through the publish.
fn wake_commit<H: Harness>() -> Result<(), String> {
    let w = writer(RaceEnv::<H>::new(), 0, 4096)?;
    let p = ddl_payload(100, 1);
    w.append_commit(&commit(1, 1, 1, &p), || Ok(5))
        .map_err(text)?;
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let w = Arc::clone(&w);
            H::spawn(move || w.commit(100, CommitMode::Off).map_err(text))
        })
        .collect();
    for t in threads {
        H::join(t).and_then(|r| r)?;
    }
    Ok(())
}

/// Two flights written by two threads, whose publishes may reach the
/// frontier in either order: it never goes back.
fn publish_twice<H: Harness>() -> Result<(), String> {
    let w = writer(RaceEnv::<H>::new(), 0, 4096)?;
    let mut end = 0;
    for n in 1..=2u64 {
        let p = ddl_payload(100, n);
        let r = w.append_commit(&commit(1, n, 1, &p), || Ok(n));
        end = r.map_err(text)?.0.end;
    }
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let w = Arc::clone(&w);
            H::spawn(move || w.write_ready().map_err(text))
        })
        .collect();
    for t in threads {
        if !H::join(t).and_then(|r| r)? {
            return Err("two flights for two threads".into());
        }
    }
    match w.frontiers().map_err(text)? {
        (written, 0) if written == end => Ok(()),
        other => Err(format!("{other:?} after both writes to {end}")),
    }
}

/// A full buffer: one thread writes what fills it, an appender needs the
/// room and must not sleep through the publish.
fn wake_room<H: Harness>() -> Result<(), String> {
    let w = writer(RaceEnv::<H>::new(), 0, LEAST)?;
    let p = ddl_payload(256, 1);
    w.append_chunk(&chunk(1, 0, &p[9..])).map_err(text)?;
    let a = {
        let w = Arc::clone(&w);
        H::spawn(move || w.write_ready().map(|_| ()).map_err(text))
    };
    let b = {
        let w = Arc::clone(&w);
        H::spawn(move || {
            let p = ddl_payload(256, 2);
            w.append_chunk(&chunk(2, 0, &p[9..]))
                .map(|_| ())
                .map_err(text)
        })
    };
    let (a, b) = (H::join(a).and_then(|r| r), H::join(b).and_then(|r| r));
    a?;
    b
}

/// Two rooms are held and fill the buffer, and a chunk needs one of them. A
/// checkpoint's flip and its sync wait for neither. The first room then goes, by a
/// drop or by its append, and the chunk goes through though the other room is held
/// until it has.
fn held_rooms<H: Harness>(drops: bool) -> Result<(), String> {
    let w = writer(RaceEnv::<H>::new(), 0, 2 * LEAST)?;
    let p = [1, 2, 3].map(|n| ddl_payload(256, n));
    let one = w.admit(&commit(1, 1, 1, &p[0])).map_err(text)?;
    let two = w.admit(&commit(1, 2, 1, &p[1])).map_err(text)?;
    let c = {
        let (w, p) = (Arc::clone(&w), p[2].clone());
        H::spawn(move || {
            let done = w.append_chunk(&chunk(3, 0, &p[9..]));
            done.map(|_| ()).map_err(text)
        })
    };
    w.flip_begins().map_err(text)?;
    let cut = w.flip(0).map_err(text)?;
    w.make_durable(&cut).map_err(text)?;
    if drops {
        drop(one);
    } else {
        w.append_admitted(one, || Ok(1)).map_err(text)?;
    }
    H::join(c).and_then(|r| r)?;
    let (done, _) = w.append_admitted(two, || Ok(2)).map_err(text)?;
    w.commit(done.end, CommitMode::On).map_err(text)
}

/// Commits that hold rooms and then queue for one mutex, as C-T0 §3.1 step 1 has
/// them: `n` that append and one that is found doomed there. The buffer has room for
/// two of them, and a chunk asks for room beside.
fn rooms_and_a_mutex<H: Harness>(n: u64) -> Result<(), String> {
    let w = writer(RaceEnv::<H>::new(), 0, 2 * LEAST)?;
    let last = Arc::new(Mutex::<H, u64>::new(0));
    let mut threads: Vec<_> = (0..=n)
        .map(|i| {
            let (w, last) = (Arc::clone(&w), Arc::clone(&last));
            H::spawn(move || {
                let p = ddl_payload(256, i);
                let room = w.admit(&commit(1, 1 + i, 1, &p)).map_err(text)?;
                let mut last = last.lock().map_err(|e| e.to_string())?;
                if i == 0 {
                    return Ok(());
                }
                let done = w.append_admitted(room, || {
                    *last += 1;
                    Ok(*last)
                });
                drop(last);
                let end = done.map_err(text)?.0.end;
                w.commit(end, CommitMode::On).map_err(text)
            })
        })
        .collect();
    threads.push({
        let w = Arc::clone(&w);
        H::spawn(move || {
            let p = ddl_payload(256, 9);
            let done = w.append_chunk(&chunk(9, 0, &p[9..]));
            done.map(|_| ()).map_err(text)
        })
    });
    for t in threads {
        H::join(t).and_then(|r| r)?;
    }
    let end = w.position().map_err(text)?;
    // Each record is 256 bytes, four to a segment, and none hops.
    if end == (n + 1) * 256 {
        Ok(())
    } else {
        Err(format!("the WAL ends at {end}"))
    }
}

/// The next segment's creation is held until the append that hopped into it
/// has returned (§15.1, `t_append_section_leaf`), while a writer thread
/// writes whatever is reserved.
fn hop_while_creating<H: Harness>() -> Result<(), String> {
    let mut env = RaceEnv::<H>::new();
    // Segment 0 is there; only the hop's segment is created under the hold.
    let first = env
        .mem
        .open("wal/0000000000000000.log", OpenMode::CreateNew);
    first.map_err(|e| e.to_string())?;
    let returned = Flag::<H>::new();
    env.create_gate = Some(Arc::clone(&returned));
    let mem = env.mem.clone();
    let w = writer(env, HOPS, 4096)?;
    let a = {
        let w = Arc::clone(&w);
        H::spawn(move || {
            let p = ddl_payload(200, 2);
            let r = (0..2).try_for_each(|seq| w.append_chunk(&chunk(2, seq, &p[9..])).map(|_| ()));
            returned.set();
            r.map_err(text)
        })
    };
    let b = {
        let w = Arc::clone(&w);
        H::spawn(move || w.write_ready().map(|_| ()).map_err(text))
    };
    let (a, b) = (H::join(a).and_then(|r| r), H::join(b).and_then(|r| r));
    a?;
    b?;
    let end = w.position().map_err(text)?;
    w.commit(end, CommitMode::Off).map_err(text)?;
    let (got, seen) = walk_env(&mem, HOPS)?;
    whole(end, got, &seen, 0)
}

/// A position a 200-byte record hops from.
const HOPS: u64 = 1024 - 150;
use CommitMode::{Off, On};
/// Three committers, four commits across a hop, both modes.
const MIXED: &[&[(u64, CommitMode)]] = &[&[(100, On)], &[(200, Off), (100, On)], &[(100, On)]];
const PAIR: &[&[(u64, CommitMode)]] = &[&[(100, On)], &[(100, On)]];
/// Two committers that wait for their first ack before the second commit, whose
/// stamp then names more than the start.
const ACKED: &[&[(u64, CommitMode)]] = &[&[(100, On), (100, On)], &[(100, On), (100, On)]];
/// A position from which t_ack_prefix's four records reach the next segment.
const NEAR_END: u64 = 1024 - 250;
const LEAST: u64 = 313;

const fn pct(seed: u64) -> Bounds {
    Bounds {
        explore: Explore::Pct {
            seed,
            depth: 3,
            executions: 1_000,
        },
        max_steps: 10_000,
    }
}
/// An append beside a clean close (I-WAL-CLOSE, "the last record"): it lies before the
/// `Close` and is durable with it, or it is refused.
fn close_beside_append<H: Harness>(pos: u64) -> Result<(), String> {
    let mut env = RaceEnv::<H>::new();
    env.from = Some(pos);
    let (durable, mem) = (Arc::clone(&env.durable), env.mem.clone());
    let w = writer(env, pos, 4096)?;
    // The segment is there: the close makes none.
    let p = ddl_payload(70, 1);
    let first = w.append_commit(&commit(1, 1, 1, &p), || Ok(1));
    let end = first.map_err(text)?.0.end;
    w.commit(end, On).map_err(text)?;
    let other = Arc::clone(&w);
    let appends = H::spawn(move || {
        let p = ddl_payload(80, 2);
        match other.append_commit(&commit(1, 2, 1, &p), || Ok(2)) {
            Ok((a, _)) => Ok(Some(a.end)),
            Err(StoreError::Invalid(e)) if e.contains("clean close") => Ok(None),
            Err(e) => Err(text(e)),
        }
    });
    let closed = w.close().map_err(text);
    let appended = H::join(appends).and_then(|r| r)?;
    let Some(at) = closed? else {
        return Err("no Close in a segment that is there".into());
    };
    let want = appended.unwrap_or(end);
    if at != want {
        return Err(format!(
            "the Close is at {at}, and the appends end at {want}"
        ));
    }
    if w.position().map_err(text)? != at {
        return Err("a reservation behind the Close".into());
    }
    let commits = 1 + usize::from(appended.is_some());
    let (got, seen) = walk_image(&durable, pos)?;
    whole(at, got, &seen, commits)?;
    let (walk, _) = collect(&mem, &start(pos, (u64::MAX, 0), 0)).map_err(text)?;
    match walk.end {
        WalkEnd::Stop {
            valid_end,
            reason: StopReason::Close { boot: 1 },
            ..
        } if valid_end == at => Ok(()),
        end => Err(format!("no Close at {at}: {end:?}")),
    }
}

const ALL: Bounds = Bounds {
    explore: Explore::Exhaustive {
        max_executions: EXHAUSTIVE_CAP,
    },
    max_steps: 10_000,
};

fn run(name: &str, bounds: Bounds, body: impl Fn() -> Result<(), String> + Send + Sync + 'static) {
    match check(bounds, body) {
        Ok(r) => println!("{name}: {} executions", r.executions),
        Err(f) => panic!(
            "{name}: {:?} at {}: {}",
            f.class,
            f.execution,
            f.message.lines().next().unwrap_or("")
        ),
    }
}

#[test]
fn t_ack_prefix() {
    run("t_ack_prefix", pct(0xA6C0_0001), || {
        acks::<Shuttle>(NEAR_END, 4096, MIXED, None)
    });
}
/// `t_wal_witness`, the writer's form (§15.1; card A-7d-W1): what a stamp says was
/// durable was so, under every interleaving, on both sides of a hop.
#[test]
fn t_wal_witness() {
    let before = CLAIMS.load(Relaxed);
    run("t_wal_witness", pct(0xA7D0_0001), || {
        acks::<Shuttle>(NEAR_END, 4096, MIXED, None)
    });
    run("t_wal_witness, from a hop", pct(0xA7D0_0002), || {
        acks::<Shuttle>(HOPS, 4096, ACKED, None)
    });
    run("t_wal_witness, to a hop", pct(0xA7D0_0003), || {
        acks::<Shuttle>(NEAR_END, 4096, ACKED, None)
    });
    assert!(CLAIMS.load(Relaxed) > before + 1000);
}
/// `t_wal_close`, the race (card A-7d-W2; mutant CLOSE-NOT-LAST), in a segment and
/// over a hop.
#[test]
fn t_wal_close() {
    run("t_wal_close", pct(0xA7D0_0004), || {
        close_beside_append::<Shuttle>(0)
    });
    run("t_wal_close, a hop", pct(0xA7D0_0005), || {
        close_beside_append::<Shuttle>(S - 140)
    });
}
#[test]
fn wal_ack_room() {
    run("wal_ack_room", pct(0xA6C0_0002), || {
        acks::<Shuttle>(NEAR_END, LEAST, MIXED, None)
    });
}
#[test]
fn t_wal_ts_order() {
    run("t_wal_ts_order", ALL, order::<Shuttle>);
}
#[test]
fn wal_head_in_section() {
    run("wal_head_in_section", ALL, head::<Shuttle>);
}
#[test]
fn wal_chunk_takes_no_order() {
    run(
        "wal_chunk_takes_no_order",
        ALL,
        chunk_in_order_section::<Shuttle>,
    );
}
#[test]
fn wal_wake_commit() {
    run("wal_wake_commit", pct(0xA6C0_0008), wake_commit::<Shuttle>);
    run(
        "wal_wake_commit, two publishers",
        pct(0xA6C0_000B),
        publish_twice::<Shuttle>,
    );
}
#[test]
fn wal_wake_room() {
    run("wal_wake_room", pct(0xA6C0_0009), wake_room::<Shuttle>);
    // The room is gone and its flight not there yet: the appender must see
    // the flight come.
    run("wal_wake_room, two appenders", pct(0xA6C0_000C), || {
        room::<Shuttle>(2, 1)
    });
}
/// Card T-0. Mutants ROOM-KEPT-ON-DROP, ROOM-DROP-SILENT, APPEND-WAITS-FOR-ROOM.
#[test]
fn wal_held_rooms() {
    run("wal_held_rooms, a drop", pct(0xA6C0_0016), || {
        held_rooms::<Shuttle>(true)
    });
    run("wal_held_rooms, an append", pct(0xA6C0_0017), || {
        held_rooms::<Shuttle>(false)
    });
    run("wal_held_rooms, a mutex", pct(0xA6C0_0015), || {
        rooms_and_a_mutex::<Shuttle>(2)
    });
}
#[test]
fn wal_hop_waits_for_nothing() {
    run(
        "wal_hop_waits_for_nothing",
        pct(0xA6C0_0007),
        hop_while_creating::<Shuttle>,
    );
}
#[test]
fn wal_stop_wakes_write() {
    run("wal_stop_wakes_write", pct(0xA6C0_0003), || {
        acks::<Shuttle>(0, 4096, PAIR, Some(("write_at", 0)))
    });
}
#[test]
fn wal_stop_wakes_sync() {
    run("wal_stop_wakes_sync", pct(0xA6C0_0004), || {
        acks::<Shuttle>(0, 4096, PAIR, Some(("sync_data", 0)))
    });
    // The sync that makes a segment, which two flights may be waiting for.
    run("wal_stop_wakes_sync, creation", pct(0xA6C0_000A), || {
        creation_fails::<Shuttle>("sync_all")
    });
}
#[test]
fn wal_stop_wakes_room() {
    run("wal_stop_wakes_room", pct(0xA6C0_0006), || {
        acks::<Shuttle>(NEAR_END, LEAST, MIXED, Some(("write_at", 1)))
    });
}
#[test]
fn wal_room() {
    run("wal_room", pct(0xA6C0_0005), || room::<Shuttle>(3, 2));
}
#[test]
fn wal_creation_entry_lost() {
    run("wal_creation_entry_lost", pct(0xA6C0_0010), || {
        creation_fails::<Shuttle>("sync_dir")
    });
}
#[test]
fn wal_sync_beside_failed_making() {
    run(
        "wal_sync_beside_failed_making",
        pct(0xA6C0_0011),
        sync_beside_making::<Shuttle>,
    );
    // The failed call is a recycling's (§13 step 6), not a making's.
    for (op, seed) in [("sync_dir", 0xA7C0_0011), ("rename", 0xA7C0_0012)] {
        let name = format!("wal_sync_beside_failed_making, a recycling's {op}");
        run(&name, pct(seed), move || sync_beside_rename::<Shuttle>(op));
    }
}
#[test]
fn wal_failed_sync_is_final() {
    run("wal_failed_sync_is_final", ALL, || {
        sync_once::<Shuttle>(true)
    });
}
#[test]
fn wal_one_sync_at_a_time() {
    run("wal_one_sync_at_a_time", ALL, || {
        sync_once::<Shuttle>(false)
    });
}
#[test]
fn wal_refusal_wakes_room() {
    run(
        "wal_refusal_wakes_room",
        pct(0xA6C0_0014),
        refusal_wakes::<Shuttle>,
    );
}
#[test]
fn wal_snapshot_one_point() {
    run(
        "wal_snapshot_one_point",
        ALL,
        snapshot_beside_marker::<Shuttle>,
    );
}
