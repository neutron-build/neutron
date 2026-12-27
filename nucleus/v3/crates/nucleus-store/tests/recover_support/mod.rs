//! What the tests of card A-7d-C share: a disk that can be cut at any call, and
//! a WAL on it with the metas that open it.
//!
//! [`Disk`] keeps what a process sees beside what the device holds, and every
//! change between the two (E-DURABLE: `sync_data` covers writes, `sync_all` a
//! `set_len` too, `sync_dir` the entries of a directory). A power cut keeps any
//! of those changes, a `set_len` that nobody synced included, and any 16-byte
//! pieces of a write. A sync that fails loses what it covered: the process goes
//! on seeing it, and no later sync writes it.
#![allow(dead_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

use std::collections::BTreeMap;
use std::ops::{Range, RangeInclusive};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use nucleus_env::{Env, EnvError, File, OpenMode};
use nucleus_store::key::WalKey;
use nucleus_store::meta::{CHECKSUM_CRC32C, FORMAT_VERSION, Identity, Meta, Ref};
use nucleus_store::wal::append::{Appender, Resume};
use nucleus_store::wal::segment::{WalDir, segment_path};
use nucleus_store::wal::{Body, Op, Record, TxnId};

/// The segment size: a record is at most 256 bytes.
pub const S: u64 = 1024;
/// The file every test's WAL belongs to.
pub const FILE: Identity = Identity {
    format_version: FORMAT_VERSION,
    page_size: 4096,
    checksum_alg: CHECKSUM_CRC32C,
    wal_seg_size: S as u32,
    creation_uuid: [7; 16],
    key_check: KEY.check(),
    wal_key: KEY,
};
/// Its `wal_key`.
pub const KEY: WalKey = WalKey::new([0x5E; 16]);

pub fn dir() -> WalDir {
    WalDir::of(&FILE)
}

pub fn seg(first: u64) -> String {
    segment_path(dir(), first)
}

/// A small generator (splitmix64).
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    /// Below `n`.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    /// One time in `n`.
    pub fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

// ---------------------------------------------------------------- the disk

/// No test's process reads as often: a pass 1 that never ends fails here.
const MANY_READS: u64 = 2_000_000;

/// A change the device may not have.
#[derive(Debug, Clone)]
pub enum Loose {
    Write(usize, u64, Vec<u8>),
    SetLen(usize, u64),
    Add(String, usize),
    Remove(String),
    Rename(String, String, usize),
}

/// What a power cut keeps of a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kept {
    No,
    Yes,
    /// Of a write, the 16-byte pieces whose bit is set, by turns.
    Pieces(u64),
    /// Of a write, the bytes from this offset on whose bit is set, one bit each.
    Bytes(u64, u64),
}

#[derive(Debug, Clone, Default)]
struct Inner {
    /// Each file as the process sees it, and as the device has it.
    files: Vec<(Vec<u8>, Vec<u8>)>,
    names: BTreeMap<String, usize>,
    on_device: BTreeMap<String, usize>,
    loose: Vec<Loose>,
    /// The calls that change something or sync, by name.
    acts: Vec<String>,
    /// From this act on, every call fails: the process is dead.
    dies_at: Option<usize>,
    /// This act fails, once.
    fails_at: Option<usize>,
    /// Reads and opens that fail: the call, the path, and which offsets.
    bad: Vec<(&'static str, String, Range<u64>)>,
    dead: bool,
    /// Reads since the process started.
    reads: u64,
}

#[derive(Clone, Default)]
pub struct Disk(Arc<Mutex<Inner>>);

pub struct DiskFile {
    disk: Disk,
    id: usize,
    path: String,
}

fn broken(op: &'static str, path: &str) -> EnvError {
    EnvError::Io {
        op,
        path: path.into(),
        kind: std::io::ErrorKind::Other,
        detail: "injected".into(),
    }
}

impl Disk {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A call that changes nothing.
    fn quiet(
        &self,
        op: &'static str,
        path: &str,
        off: RangeInclusive<u64>,
    ) -> Result<MutexGuard<'_, Inner>, EnvError> {
        let l = self.lock();
        let bad = l.bad.iter().any(|(o, p, bad)| {
            *o == op && p == path && *off.end() >= bad.start && *off.start() < bad.end
        });
        if l.dead || bad {
            return Err(broken(op, path));
        }
        Ok(l)
    }

    /// A call that acts: `Err` with the guard's work undone when it fails.
    fn act(&self, op: &'static str, path: &str) -> Result<MutexGuard<'_, Inner>, EnvError> {
        let mut l = self.lock();
        let n = l.acts.len();
        if l.dies_at.is_some_and(|d| n >= d) {
            l.dead = true;
        }
        if l.dead {
            return Err(broken(op, path));
        }
        l.acts.push(format!("{op} {path}"));
        if l.fails_at == Some(n) {
            if op.starts_with("sync") {
                l.settle(op, path, false);
            }
            return Err(broken(op, path));
        }
        Ok(l)
    }

    /// The acts so far.
    pub fn acts(&self) -> Vec<String> {
        self.lock().acts.clone()
    }

    /// The process dies at its `n`-th act from now on, counted from 0.
    pub fn die_in(&self, n: usize) {
        let mut l = self.lock();
        l.dies_at = Some(l.acts.len() + n);
    }

    /// The `n`-th act from now on fails.
    pub fn fail_in(&self, n: usize) {
        let mut l = self.lock();
        l.fails_at = Some(l.acts.len() + n);
    }

    /// Every `op` of `path` from offset `from` on fails.
    pub fn spoil(&self, op: &'static str, path: &str, from: u64) {
        self.spoil_part(op, path, from..u64::MAX);
    }

    /// Every `op` of `path` that touches a byte of `part` fails.
    pub fn spoil_part(&self, op: &'static str, path: &str, part: Range<u64>) {
        self.lock().bad.push((op, path.into(), part));
    }

    /// How many reads this process has made.
    pub fn reads(&self) -> u64 {
        self.lock().reads
    }

    pub fn is_dead(&self) -> bool {
        self.lock().dead
    }

    /// How many changes the device may not have.
    pub fn loose(&self) -> usize {
        self.lock().loose.len()
    }

    /// The process dies and another starts: it sees the same.
    pub fn restart(&self) -> Disk {
        let mut l = self.lock().clone();
        l.dead = false;
        l.reads = 0;
        l.dies_at = None;
        l.fails_at = None;
        l.bad.clear();
        l.acts.clear();
        Disk(Arc::new(Mutex::new(l)))
    }

    /// The power fails: of each loose change `keep` says what stays.
    pub fn cut(&self, mut keep: impl FnMut(usize, &Loose) -> Kept) -> Disk {
        let mut l = self.lock().clone();
        for (i, change) in std::mem::take(&mut l.loose).iter().enumerate() {
            match keep(i, change) {
                Kept::No => {}
                Kept::Yes => l.persist(change, |_| true),
                Kept::Pieces(bits) => l.persist(change, |at| bits >> ((at / 16) % 64) & 1 == 1),
                Kept::Bytes(from, bits) => l.persist(change, |at| {
                    let i = (at as u64).checked_sub(from).filter(|i| *i < 64);
                    i.is_some_and(|i| bits >> i & 1 == 1)
                }),
            }
        }
        for (seen, held) in &mut l.files {
            seen.clone_from(held);
        }
        l.names = l.on_device.clone();
        Disk(Arc::new(Mutex::new(l))).restart()
    }

    /// Every file, by name.
    pub fn snapshot(&self) -> BTreeMap<String, Vec<u8>> {
        let l = self.lock();
        l.names
            .iter()
            .map(|(n, id)| (n.clone(), l.files[*id].0.clone()))
            .collect()
    }

    /// Changes a file on the device behind everybody's back.
    pub fn forge(&self, path: &str, f: impl FnOnce(&mut Vec<u8>)) {
        let mut l = self.lock();
        let id = l.names[path];
        f(&mut l.files[id].0);
        l.files[id].1 = l.files[id].0.clone();
    }

    /// Takes a file away behind everybody's back.
    pub fn lose(&self, path: &str) {
        let mut l = self.lock();
        l.names.remove(path);
        l.on_device.remove(path);
    }

    /// Puts a file there, on the device too.
    pub fn plant(&self, path: &str, bytes: Vec<u8>) {
        let mut l = self.lock();
        let id = l.files.len();
        l.files.push((bytes.clone(), bytes));
        l.names.insert(path.into(), id);
        l.on_device.insert(path.into(), id);
    }
}

impl Inner {
    fn persist(&mut self, change: &Loose, keeps: impl Fn(usize) -> bool) {
        match change {
            Loose::Write(id, off, bytes) => {
                let held = &mut self.files[*id].1;
                let off = *off as usize;
                for (i, b) in bytes.iter().enumerate() {
                    let at = off + i;
                    if keeps(at) {
                        if held.len() <= at {
                            held.resize(at + 1, 0);
                        }
                        held[at] = *b;
                    }
                }
            }
            Loose::SetLen(id, len) => self.files[*id].1.resize(*len as usize, 0),
            Loose::Add(name, id) => {
                self.on_device.insert(name.clone(), *id);
            }
            Loose::Remove(name) => {
                self.on_device.remove(name);
            }
            Loose::Rename(from, to, id) => {
                self.on_device.remove(from);
                self.on_device.insert(to.clone(), *id);
            }
        }
    }

    /// What a sync covers reaches the device, or, if it failed, never will.
    fn settle(&mut self, op: &str, path: &str, ok: bool) {
        let file = self.names.get(path).copied();
        for change in std::mem::take(&mut self.loose) {
            let covered = match &change {
                Loose::Write(id, ..) => op != "sync_dir" && Some(*id) == file,
                Loose::SetLen(id, _) => op == "sync_all" && Some(*id) == file,
                Loose::Add(n, _) | Loose::Remove(n) | Loose::Rename(n, ..) => {
                    op == "sync_dir" && n.rsplit_once('/').map_or("", |(d, _)| d) == path
                }
            };
            match (covered, ok) {
                (true, true) => self.persist(&change, |_| true),
                (true, false) => {}
                (false, _) => self.loose.push(change),
            }
        }
    }
}

impl Env for Disk {
    type File = DiskFile;

    fn open(&self, path: &str, mode: OpenMode) -> Result<DiskFile, EnvError> {
        let id = if mode == OpenMode::CreateNew {
            let mut l = self.act("create", path)?;
            assert!(!l.names.contains_key(path), "{path} exists");
            let id = l.files.len();
            l.files.push((Vec::new(), Vec::new()));
            l.names.insert(path.into(), id);
            l.loose.push(Loose::Add(path.into(), id));
            id
        } else {
            let l = self.quiet("open", path, 0..=0)?;
            *l.names
                .get(path)
                .ok_or(EnvError::NotFound { path: path.into() })?
        };
        Ok(DiskFile {
            disk: self.clone(),
            id,
            path: path.into(),
        })
    }

    fn create_dir(&self, path: &str) -> Result<(), EnvError> {
        self.act("create_dir", path).map(drop)
    }

    fn sync_dir(&self, path: &str) -> Result<(), EnvError> {
        self.act("sync_dir", path)?.settle("sync_dir", path, true);
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> Result<(), EnvError> {
        let mut l = self.act("rename", from)?;
        let id = l.names.remove(from).unwrap();
        assert!(l.names.insert(to.into(), id).is_none(), "{to} is taken");
        l.loose.push(Loose::Rename(from.into(), to.into(), id));
        Ok(())
    }

    fn remove(&self, path: &str) -> Result<(), EnvError> {
        let mut l = self.act("remove", path)?;
        l.names.remove(path).unwrap();
        l.loose.push(Loose::Remove(path.into()));
        Ok(())
    }

    fn exists(&self, path: &str) -> Result<bool, EnvError> {
        Ok(self.quiet("exists", path, 0..=0)?.names.contains_key(path))
    }

    fn list_dir(&self, path: &str) -> Result<Vec<String>, EnvError> {
        let l = self.quiet("list_dir", path, 0..=0)?;
        let prefix = format!("{path}/");
        Ok(l.names
            .keys()
            .filter_map(|n| n.strip_prefix(&prefix))
            .map(Into::into)
            .collect())
    }

    fn now(&self) -> Duration {
        Duration::ZERO
    }

    fn sleep(&self, _: Duration) {}

    fn rand(&self) -> u64 {
        4
    }

    /// No recovery asks for a secret (S-STORE §2.1).
    fn secret(&self, _: &mut [u8]) -> Result<(), EnvError> {
        panic!("a recovery asked for a secret")
    }
}

impl File for DiskFile {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        let to = off + buf.len() as u64 - 1;
        let mut l = self.disk.quiet("read_at", &self.path, off..=to)?;
        l.reads += 1;
        assert!(l.reads < MANY_READS, "a walk without an end");
        let bytes = &l.files[self.id].0;
        let from = (off as usize).min(bytes.len());
        let n = buf.len().min(bytes.len() - from);
        buf[..n].copy_from_slice(&bytes[from..from + n]);
        Ok(n)
    }

    fn write_at(&self, off: u64, buf: &[u8]) -> Result<(), EnvError> {
        let mut l = self.disk.act("write_at", &self.path)?;
        let seen = &mut l.files[self.id].0;
        let end = off as usize + buf.len();
        if seen.len() < end {
            seen.resize(end, 0);
        }
        seen[off as usize..end].copy_from_slice(buf);
        l.loose.push(Loose::Write(self.id, off, buf.into()));
        Ok(())
    }

    fn sync_data(&self) -> Result<(), EnvError> {
        self.disk
            .act("sync_data", &self.path)?
            .settle("sync_data", &self.path, true);
        Ok(())
    }

    fn sync_all(&self) -> Result<(), EnvError> {
        self.disk
            .act("sync_all", &self.path)?
            .settle("sync_all", &self.path, true);
        Ok(())
    }

    fn len(&self) -> Result<u64, EnvError> {
        Ok(self.disk.quiet("len", &self.path, 0..=0)?.files[self.id]
            .0
            .len() as u64)
    }

    fn set_len(&self, len: u64) -> Result<(), EnvError> {
        let mut l = self.disk.act("set_len", &self.path)?;
        l.files[self.id].0.resize(len as usize, 0);
        l.loose.push(Loose::SetLen(self.id, len));
        Ok(())
    }

    fn lock_exclusive(&self) -> Result<(), EnvError> {
        Ok(())
    }

    fn lock_shared(&self) -> Result<(), EnvError> {
        Ok(())
    }

    fn unlock(&self) -> Result<(), EnvError> {
        Ok(())
    }
}

// ---------------------------------------------------------------- the WAL

/// Meta 0's view of a WAL: replay from 0, nothing checkpointed.
pub fn meta0() -> Meta {
    let r = Ref {
        slot: 3,
        epoch: 0,
        crc: 0,
    };
    Meta {
        identity: FILE,
        ckpt_id: 0,
        t: 0,
        gc_w: 0,
        epoch: 0,
        map_root: r,
        map_level: 1,
        free_root: r,
        dir_root: 1,
        next_lpid: 2,
        slot_count: 300,
        wal_start_lsn: 0,
        wal_start_prev: u64::MAX,
        wal_start_prev_crc: 0,
        wal_ckpt_end: 0,
        ts_ckpt_hi: 0,
        boot_id: 0,
    }
}

/// One record as the test appended it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Put {
    pub lsn: u64,
    pub end: u64,
    pub crc: u32,
    /// Where a walk reads next.
    pub next: u64,
    pub boot: u32,
    pub n: u64,
    /// `Some` of a `Commit` or a marker.
    pub ts: Option<u64>,
    pub kind: Kind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Commit,
    Chunk,
    Marker,
    SegmentEnd,
    Close,
}

/// A stream written by the store's own serial appender, record by record as
/// the test says, and what was written.
pub struct Stream {
    pub disk: Disk,
    pub at: Resume,
    pub puts: Vec<Put>,
}

impl Stream {
    pub fn new() -> Stream {
        Stream {
            disk: Disk::default(),
            at: Resume {
                append_pos: 0,
                prev_lsn: u64::MAX,
                prev_crc: 0,
                durable_end: 0,
            },
            puts: Vec::new(),
        }
    }

    /// Appends one record, written and synced.
    pub fn add(&mut self, boot: u32, n: u64, body: Body<'_>) -> Put {
        let ts = Some(body.commit_ts()).filter(|t| *t > 0);
        let kind = match &body {
            Body::Commit { .. } => Kind::Commit,
            Body::Chunk { .. } => Kind::Chunk,
            Body::CommitMarker { .. } => Kind::Marker,
            Body::SegmentEnd => Kind::SegmentEnd,
            Body::Close => Kind::Close,
        };
        let mut a = Appender::new(&self.disk, dir(), S, boot, self.at).unwrap();
        let record = Record {
            txn: TxnId { boot, n },
            body,
        };
        let done = a.append(&record).unwrap();
        a.sync().unwrap();
        if let Some((lsn, crc)) = done.segment_end {
            self.puts.push(Put {
                lsn,
                end: lsn + 57,
                crc,
                next: lsn - lsn % S + S,
                boot,
                n: 0,
                ts: None,
                kind: Kind::SegmentEnd,
            });
        }
        let put = Put {
            lsn: done.lsn,
            end: done.end,
            crc: done.crc,
            next: done.end,
            boot,
            n,
            ts,
            kind,
        };
        self.puts.push(put);
        self.at = Resume {
            append_pos: done.end,
            prev_lsn: done.lsn,
            prev_crc: done.crc,
            durable_end: done.end,
        };
        put
    }

    /// A commit whose record is `len` bytes long.
    pub fn commit(&mut self, boot: u32, ts: u64, len: usize) -> Put {
        self.commit_of(boot, ts, &[filler(len, ts)])
    }

    pub fn commit_of(&mut self, boot: u32, ts: u64, ops: &[Op<'_>]) -> Put {
        let ops = ops.to_vec();
        self.add(boot, 1000 + ts, Body::Commit { commit_ts: ts, ops })
    }

    pub fn chunk(&mut self, boot: u32, n: u64, seq: u32, ops: &[Op<'_>]) -> Put {
        let ops = ops.to_vec();
        self.add(boot, n, Body::Chunk { seq, ops })
    }

    pub fn marker(&mut self, boot: u32, n: u64, ts: u64, nchunks: u32) -> Put {
        let commit_ts = ts;
        self.add(boot, n, Body::CommitMarker { commit_ts, nchunks })
    }
}

/// Gives `record`, changed by hand, the marks of its `lsn` field and the CRC that
/// belongs to its bytes (§12.2), in the WAL of the file `of`.
pub fn reseal(record: &mut [u8], of: &Identity) {
    let lsn = u64::from_le_bytes(record[12..20].try_into().unwrap());
    let marks = of.wal_key.marks(lsn);
    record[..4].copy_from_slice(&marks.magic);
    let crc = nucleus_store::crc::crc32c(0, &record[12..]) ^ marks.pad;
    record[8..12].copy_from_slice(&crc.to_le_bytes());
}

static BYTES: [u8; 512] = [0xa5; 512];

/// A `Ddl` op that makes a `Commit` of `len` bytes: 57 and 5 are the headers'.
pub fn filler(len: usize, _ts: u64) -> Op<'static> {
    Op::Ddl {
        bytes: &BYTES[..len - 62],
    }
}
