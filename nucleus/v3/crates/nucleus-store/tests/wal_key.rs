//! Card A-7d-W1: a file's `wal_key` (S-STORE §2.1 "The WAL key", §12.2, §15
//! I-WAL-KEY), `t_wal_key` part by part: *drawn*, *used*, *damaged*, *two keys*,
//! *zeroed* and *told*, and the hash's published vectors.
//!
//! What a record must carry is computed by `marks`, on the standard library's
//! hash and never on the crate's.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod ckpt_support;
mod marks;
mod open_support;
mod recover_support;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ckpt_support::disk::Files;
use ckpt_support::{in_parallel, lock};
use marks::{h, marks};
use nucleus_env::{Env, EnvError, File, MemEnv, MemFile, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::ckpt::{CREATION_LOCK, CreateOptions, Created, PAGE_FILE, create_for_tests};
use nucleus_store::crc::crc32c;
use nucleus_store::key::WalKey;
use nucleus_store::meta::{self, Identity};
use nucleus_store::open::{Block, HeaderBlocks, OpenDecision, select_meta};
use nucleus_store::poison::Sqlstate;
use nucleus_store::recover::header::{open_read_only, open_read_write};
use nucleus_store::recover::scan::pass1;
use nucleus_store::sync::StdPrimitives;
use nucleus_store::wal::append::{Appender, Resume};
use nucleus_store::wal::segment::{WalDir, create_wal, segment_first, segment_path};
use nucleus_store::wal::store::WalOptions;
use nucleus_store::wal::walk::{StopReason, WalkEnd, WalkStart, walk};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId};
use open_support::{Act, FANOUT, FRAMES, Past, Session, Shape, Trees, disk_of, options};
use recover_support::{Disk, reseal};

/// The key of every store here, and another. No byte is one that a text holds
/// by chance.
const KEY: [u8; 16] = [
    0xf1, 0x9e, 0xd3, 0x87, 0xb6, 0xea, 0x95, 0xc8, 0xa7, 0xfc, 0x8b, 0xde, 0x92, 0xb1, 0xe5, 0xcd,
];
const OTHER: [u8; 16] = *b"another file's k";

const SEG: u32 = 4096;
const SHAPE: Shape = Shape {
    seg: SEG,
    users: 30,
    writes: 6,
    prune: false,
};
const ON: Option<CommitMode> = Some(CommitMode::On);
const NO_LIMIT: u64 = u64::MAX;

/// The five places of the file's header records (§2.1, §2.2, §2.4) at 4096-byte
/// pages, with the name a refusal gives each.
const PLACES: [(usize, &str); 5] = [
    (0, "page 0"),
    (4096, "slot 1"),
    (1_048_576, "the replica block of parity 0"),
    (8192, "slot 2"),
    (1_052_672, "the replica block of parity 1"),
];
const VERSION_AT: usize = 8;

/// Where the record at `place` has its `key_check`, its `crc` and its key.
fn fields(place: usize) -> (usize, usize, usize) {
    if place == 0 {
        (37, 45, 49)
    } else {
        (38, 171, 175)
    }
}

/// Gives the header record at `place` the CRC of its bytes.
fn refit(file: &mut [u8], place: usize) {
    let crc_at = fields(place).1;
    let crc = crc32c(0, &file[place..place + crc_at]);
    file[place + crc_at..place + crc_at + 4].copy_from_slice(&crc.to_le_bytes());
}

// ------------------------------------------------------------ the environment

/// What the generator for secrets does.
#[derive(Clone, Copy)]
enum Secret {
    Gives([u8; 16]),
    Fails,
}

/// A `MemEnv` whose ids and secrets come from two streams that the test knows.
struct Two {
    inner: MemEnv,
    secret: Secret,
    asked: AtomicUsize,
    /// Every value of the id stream.
    ids: Mutex<Vec<u64>>,
    calls: Arc<AtomicUsize>,
    /// This call fails.
    fail: usize,
}

struct TwoFile {
    inner: MemFile,
    calls: Arc<AtomicUsize>,
    fail: usize,
}

impl std::fmt::Debug for TwoFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TwoFile")
    }
}

fn count(calls: &AtomicUsize, fail: usize, op: &'static str, path: &str) -> Result<(), EnvError> {
    if calls.fetch_add(1, Relaxed) == fail {
        return Err(EnvError::Io {
            op,
            path: path.into(),
            kind: std::io::ErrorKind::Other,
            detail: "injected".into(),
        });
    }
    Ok(())
}

impl Two {
    fn new(secret: Secret, fail: usize) -> Two {
        Two {
            inner: MemEnv::new(7),
            secret,
            asked: AtomicUsize::new(0),
            ids: Mutex::default(),
            calls: Arc::default(),
            fail,
        }
    }

    /// One that holds `files`.
    fn over(files: &Files, fail: usize) -> Two {
        let env = Two::new(Secret::Fails, fail);
        let mut dirs = BTreeSet::new();
        for (name, bytes) in files {
            if let Some((dir, _)) = name.split_once('/')
                && dirs.insert(dir)
            {
                env.inner.create_dir(dir).unwrap();
            }
            let f = env.inner.open(name, OpenMode::CreateNew).unwrap();
            f.write_at(0, bytes).unwrap();
        }
        env
    }

    fn enter(&self, op: &'static str, path: &str) -> Result<(), EnvError> {
        count(&self.calls, self.fail, op, path)
    }

    /// Every file, by name.
    fn files(&self) -> Files {
        let mut names = self.inner.list_dir("").unwrap();
        let dirs = names.clone();
        for dir in dirs.iter().filter(|n| n.starts_with("wal-")) {
            let within = self.inner.list_dir(dir).unwrap();
            names.retain(|n| n != dir);
            names.extend(within.iter().map(|n| format!("{dir}/{n}")));
        }
        let read = |name: String| {
            let f = self.inner.open(&name, OpenMode::Read).unwrap();
            let mut bytes = vec![0; f.len().unwrap() as usize];
            f.read_at(0, &mut bytes).unwrap();
            (name, bytes)
        };
        names.into_iter().map(read).collect()
    }
}

impl Env for Two {
    type File = TwoFile;
    fn open(&self, path: &str, mode: OpenMode) -> Result<TwoFile, EnvError> {
        self.enter("open", path)?;
        Ok(TwoFile {
            inner: self.inner.open(path, mode)?,
            calls: Arc::clone(&self.calls),
            fail: self.fail,
        })
    }
    fn create_dir(&self, path: &str) -> Result<(), EnvError> {
        self.enter("create_dir", path)?;
        self.inner.create_dir(path)
    }
    fn sync_dir(&self, path: &str) -> Result<(), EnvError> {
        self.enter("sync_dir", path)?;
        self.inner.sync_dir(path)
    }
    fn rename(&self, from: &str, to: &str) -> Result<(), EnvError> {
        self.enter("rename", from)?;
        self.inner.rename(from, to)
    }
    fn remove(&self, path: &str) -> Result<(), EnvError> {
        self.enter("remove", path)?;
        self.inner.remove(path)
    }
    fn exists(&self, path: &str) -> Result<bool, EnvError> {
        self.enter("exists", path)?;
        self.inner.exists(path)
    }
    fn list_dir(&self, path: &str) -> Result<Vec<String>, EnvError> {
        self.enter("list_dir", path)?;
        self.inner.list_dir(path)
    }
    fn now(&self) -> Duration {
        self.inner.now()
    }
    fn sleep(&self, d: Duration) {
        self.inner.sleep(d);
    }
    fn rand(&self) -> u64 {
        let id = self.inner.rand();
        lock(&self.ids).push(id);
        id
    }
    fn secret(&self, buf: &mut [u8]) -> Result<(), EnvError> {
        self.enter("secret", "")?;
        self.asked.fetch_add(1, Relaxed);
        match self.secret {
            Secret::Gives(bytes) => buf.copy_from_slice(&bytes),
            Secret::Fails => count(&AtomicUsize::new(0), 0, "secret", "")?,
        }
        Ok(())
    }
}

impl File for TwoFile {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        count(&self.calls, self.fail, "read_at", "")?;
        self.inner.read_at(off, buf)
    }
    fn write_at(&self, off: u64, buf: &[u8]) -> Result<(), EnvError> {
        count(&self.calls, self.fail, "write_at", "")?;
        self.inner.write_at(off, buf)
    }
    fn sync_data(&self) -> Result<(), EnvError> {
        count(&self.calls, self.fail, "sync_data", "")?;
        self.inner.sync_data()
    }
    fn sync_all(&self) -> Result<(), EnvError> {
        count(&self.calls, self.fail, "sync_all", "")?;
        self.inner.sync_all()
    }
    fn len(&self) -> Result<u64, EnvError> {
        count(&self.calls, self.fail, "len", "")?;
        self.inner.len()
    }
    fn set_len(&self, len: u64) -> Result<(), EnvError> {
        count(&self.calls, self.fail, "set_len", "")?;
        self.inner.set_len(len)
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

/// No call fails.
const NONE: usize = usize::MAX;

fn make(env: &Two) -> Result<Created<TwoFile>, StoreError> {
    let opts = CreateOptions {
        page_size: 4096,
        wal_seg_size: SEG,
        frames: FRAMES,
        callers: 1,
    };
    create_for_tests::<_, StdPrimitives>(env, &opts, FANOUT, None)
}

fn open(disk: &Disk, past: &Past) -> Result<Session<Disk>, StoreError> {
    Session::open(&Arc::new(disk.clone()), SHAPE, &options(SEG), past)
}

fn put(tree: u64, key: u8, value: u8) -> Act {
    Act::Put(tree, vec![key], false, vec![value; 200])
}

/// A closed store with the key [`KEY`]: three trees in its images, three commits
/// after the last one, and both parities in use.
fn store() -> (Disk, Past) {
    let env = Two::new(Secret::Gives(KEY), NONE);
    drop(make(&env).unwrap());
    let disk = disk_of(&env.files());
    let s = Arc::new(open(&disk, &Past::default()).unwrap());
    s.commit((1..=3).map(Act::Make).collect(), ON).unwrap();
    for i in 0..20 {
        s.commit(vec![put(1 + i % 3, i as u8, 7)], ON).unwrap();
    }
    while s.apply(false).unwrap() {}
    s.checkpoint(|_, _| Ok(())).unwrap();
    for i in 0..3 {
        s.commit(vec![put(1, 100 + i, 8)], ON).unwrap();
    }
    let past = s.past();
    drop(s);
    (disk.restart(), past)
}

/// The meta that an open of `disk` starts from.
fn newest(disk: &Disk) -> meta::Meta {
    ckpt_support::judge::select(&disk.snapshot()).unwrap().0
}

// ------------------------------------------------------------------ the hash

/// SipHash-2-4 as published: the vectors of its authors for the key 00..0f and the
/// message 00.. of these lengths hold for the hash the tests compute with, and
/// that one agrees with the crate's at random keys and places.
#[test]
#[allow(deprecated)] // std's only SipHash-2-4 with a key of one's own.
fn siphash_vectors() {
    use std::hash::{Hasher, SipHasher};
    let bytes: [u8; 64] = std::array::from_fn(|i| i as u8);
    let key: [u8; 16] = std::array::from_fn(|i| i as u8);
    for (len, want) in [
        (0, 0x726f_db47_dd0e_0e31),
        (1, 0x74f8_39c5_93dc_67fd),
        (8, 0x93f5_f579_9a93_2462),
        (15, 0xa129_ca61_49be_45e5),
        (63, 0x958a_324c_eb06_4572),
    ] {
        let mut hasher = SipHasher::new_with_keys(0x0706_0504_0302_0100, 0x0f0e_0d0c_0b0a_0908);
        hasher.write(&bytes[..len]);
        assert_eq!(hasher.finish(), want, "{len} bytes");
    }
    // The eight bytes are the number 0x07..00: the crate's marks of that place.
    let eight = 0x0706_0504_0302_0100;
    assert_eq!(h(&key, eight), 0x93f5_f579_9a93_2462);
    let got = WalKey::new(key).marks(eight);
    assert_eq!(
        (got.magic, got.pad),
        ([0x62, 0x24, 0x93, 0x9a], 0x93f5_f579)
    );
    let mut rng = recover_support::Rng(0xA7D1);
    for _ in 0..10_000 {
        let mut key = [0; 16];
        key[..8].copy_from_slice(&rng.next().to_le_bytes());
        key[8..].copy_from_slice(&rng.next().to_le_bytes());
        let lsn = rng.next() >> rng.below(64);
        let got = WalKey::new(key).marks(lsn);
        assert_eq!((got.magic, got.pad), marks(&key, lsn), "{key:?} at {lsn}");
        assert_eq!(WalKey::new(key).check(), h(&key, u64::MAX));
    }
}

// --------------------------------------------------------------------- drawn

/// *Drawn*: the key is the secret stream's, stands in page 0 and every meta copy
/// with its check, and is nothing of the ids'; without a secret there is no store.
/// KEY-FROM-RAND fails it, in both forms.
#[test]
fn t_wal_key_drawn() {
    let env = Two::new(Secret::Gives(KEY), NONE);
    let made = make(&env).unwrap();
    let id = made.meta.identity;
    assert_eq!(id.wal_key, WalKey::new(KEY));
    assert_eq!(id.key_check, h(&KEY, u64::MAX));
    assert_eq!(env.asked.load(Relaxed), 1);
    let files = env.files();
    let page = &files[PAGE_FILE];
    // Metas 0 and 1 are there, each twice.
    for (place, name) in PLACES {
        let (check_at, _, key_at) = fields(place);
        assert_eq!(page[place + key_at..][..16], KEY, "{name}");
        let check = h(&KEY, u64::MAX).to_le_bytes();
        assert_eq!(page[place + check_at..][..8], check, "{name}");
    }
    // Nothing of the id stream, nor of the id, is in the key.
    let halves = [&KEY[..8], &KEY[8..]].map(|b| u64::from_le_bytes(b.try_into().unwrap()));
    let ids = lock(&env.ids).clone();
    assert!(!ids.is_empty());
    let of_id = id.creation_uuid.as_chunks::<8>().0;
    for id in ids
        .into_iter()
        .chain(of_id.iter().map(|b| u64::from_le_bytes(*b)))
    {
        for half in halves {
            assert!(![id, id.swap_bytes()].contains(&half));
        }
    }
    // A generator that fails, and one that gives zeros: 58030, and no file.
    for secret in [Secret::Fails, Secret::Gives([0; 16])] {
        let env = Two::new(secret, NONE);
        let e = make(&env).err().expect("a store without a secret");
        assert_eq!(e.sqlstate(), Sqlstate::IoError, "{e}");
        assert!(e.to_string().contains("secret"), "{e}");
        assert_eq!(env.inner.list_dir("").unwrap(), [CREATION_LOCK]);
    }
    // One zero byte is a key.
    let mut key = KEY;
    key[3] = 0;
    assert!(make(&Two::new(Secret::Gives(key), NONE)).is_ok());
}

// ---------------------------------------------------------------------- used

/// A walk from `start`: the start and length of each record, and how it ended.
fn records<E: Env>(env: &E, dir: WalDir, start: &WalkStart) -> (Vec<(u64, usize)>, WalkEnd) {
    let mut seen = Vec::new();
    let end = walk(env, dir, u64::from(SEG), start, &mut |a| {
        seen.push((a.frame.lsn, a.frame.len as usize));
        Ok(())
    });
    (seen, end.unwrap().end)
}

/// The `len` bytes at `lsn` of the WAL in `dir`.
fn read<E: Env>(env: &E, dir: WalDir, lsn: u64, len: usize) -> Vec<u8> {
    let first = segment_first(lsn, SEG.into());
    let f = env.open(&segment_path(dir, first), OpenMode::Read).unwrap();
    let mut bytes = vec![0; len];
    assert_eq!(f.read_at(lsn - first, &mut bytes).unwrap(), len);
    bytes
}

fn write<E: Env>(env: &E, dir: WalDir, lsn: u64, bytes: &[u8]) {
    let first = segment_first(lsn, SEG.into());
    let f = env.open(&segment_path(dir, first), OpenMode::ReadWrite);
    f.unwrap().write_at(lsn - first, bytes).unwrap();
}

/// The bytes on the device are those that the key and the place give. How many
/// bytes of the magics the hash has as zero.
fn judge_marks<E: Env>(env: &E, dir: WalDir, key: &[u8; 16], at: &[(u64, usize)]) -> usize {
    let mut zeros = 0;
    for (lsn, len) in at {
        let b = read(env, dir, *lsn, *len);
        let (magic, pad) = marks(key, *lsn);
        assert_eq!(b[..4], magic, "the magic at {lsn}");
        let crc = u32::from_le_bytes(b[8..12].try_into().unwrap());
        assert_eq!(crc, crc32c(0, &b[12..]) ^ pad, "the crc at {lsn}");
        let hash = h(key, *lsn).to_le_bytes();
        zeros += hash[..4].iter().filter(|b| **b == 0).count();
    }
    zeros
}

/// *Used*: every record on the device has the marks of its file's key and its own
/// place; one of another file, at its own place, ends the walk; and so does one
/// whose magic has any one to four bytes zeroed (*zeroed*). MAGIC-CONSTANT,
/// MAGIC-ONE-PLACE, PAD-FROM-MAGIC and MAGIC-ZERO-BYTE fail it.
#[test]
fn t_wal_key_used() {
    let env = MemEnv::new(7);
    let file = |id: u8, key| {
        let key = WalKey::new(key);
        let dir = WalDir::of(&Identity {
            format_version: 1,
            page_size: 4096,
            checksum_alg: 1,
            wal_seg_size: SEG,
            creation_uuid: [id; 16],
            key_check: key.check(),
            wal_key: key,
        });
        create_wal(&env, dir, SEG.into()).unwrap();
        let fresh = Resume {
            append_pos: 0,
            prev_lsn: u64::MAX,
            prev_crc: 0,
            durable_end: 0,
        };
        let mut a = Appender::new(&env, dir, SEG.into(), 1, fresh).unwrap();
        for n in 1..=1500u64 {
            let bytes = [id; 100];
            let ops = vec![Op::Ddl {
                bytes: &bytes[..(n * 7 % 90) as usize],
            }];
            let txn = TxnId { boot: 1, n };
            let body = Body::Commit { commit_ts: n, ops };
            a.append(&Record { txn, body }).unwrap();
        }
        a.sync().unwrap();
        dir
    };
    let start = WalkStart {
        lsn: 0,
        prev_lsn: u64::MAX,
        prev_crc: 0,
        boot_id: 0,
    };
    let (one, two) = (file(1, KEY), file(2, OTHER));
    let ((at, _), (at_two, _)) = (records(&env, one, &start), records(&env, two, &start));
    assert!(at.len() > 1500, "the hops too");
    assert_eq!(at, at_two, "both files have records at the same places");
    assert!(judge_marks(&env, one, &KEY, &at) > 5);
    assert!(judge_marks(&env, two, &OTHER, &at) > 5);
    let ends_at = |lsn: u64, what: &str| {
        let (_, end) = records(&env, one, &start);
        let stop = WalkEnd::Stop {
            valid_end: lsn,
            segment: segment_first(lsn, SEG.into()),
            reason: StopReason::Magic,
        };
        assert_eq!(end, stop, "{what} at {lsn}");
    };
    for i in [0, 1, 700, at.len() - 1] {
        let (lsn, len) = at[i];
        let own = read(&env, one, lsn, len);
        write(&env, one, lsn, &read(&env, two, lsn, len));
        ends_at(lsn, "another file's record");
        for zeroed in 1..16u8 {
            let mut b = own.clone();
            (0..4)
                .filter(|j| zeroed >> j & 1 == 1)
                .for_each(|j| b[j] = 0);
            write(&env, one, lsn, &b);
            ends_at(lsn, "a magic with zeroed bytes");
        }
        write(&env, one, lsn, &own);
    }
    assert_eq!(records(&env, one, &start).0, at);
    // A store's own WAL, as its writer leaves it.
    let (disk, _) = store();
    let m = newest(&disk);
    let (at, _) = records(&disk, WalDir::of(&m.identity), &WalkStart::from_meta(&m));
    assert!(at.len() >= 3);
    judge_marks(&disk, WalDir::of(&m.identity), &KEY, &at);
}

// ------------------------------------------------------------------- damaged

/// What an open gives: the meta it took, the last commit and every entry; or the
/// refusal.
type Answer = Result<(u64, u64, Trees), (String, String)>;

fn answer(disk: &Disk, past: &Past) -> Answer {
    match open(disk, past) {
        Ok(s) => {
            let r = &s.store.report;
            Ok((r.meta.ckpt_id, r.frontier, s.entries().unwrap()))
        }
        Err(e) => Err((e.sqlstate().code().into(), e.to_string())),
    }
}

/// *Damaged*: a header record whose key is damaged is no more there than one whose
/// `crc` is. For every set of the five the two opens give the same answer, and
/// with one of them damaged every acked commit. KEY-CHECK-SKIP fails it.
#[test]
fn t_wal_key_damaged() {
    let (disk, past) = store();
    let answers = in_parallel(31 * 3, |n| {
        let (set, turn) = (n / 3 + 1, n % 3);
        let damaged = |crc: bool| {
            let d = disk.restart();
            d.forge(PAGE_FILE, |file| {
                for (i, (place, _)) in PLACES.iter().enumerate() {
                    let (_, crc_at, key_at) = fields(*place);
                    // Another byte, and another bit of it, each time.
                    let byte = (set * 5 + turn * 7 + i) % if crc { 4 } else { 16 };
                    let at = place + if crc { crc_at } else { key_at } + byte;
                    if set >> i & 1 == 1 {
                        file[at] ^= 1 << ((byte + turn) % 8);
                    }
                }
            });
            d
        };
        let (key, crc) = (damaged(false), damaged(true));
        let got = answer(&key, &past);
        assert_eq!(got, answer(&crc, &past), "the places {set:#07b}");
        if set.count_ones() == 1 {
            open(&damaged(false), &past)
                .unwrap()
                .judge(&past, true)
                .unwrap();
        }
        got
    });
    let refused = answers.iter().filter(|a| a.is_err()).count();
    assert!(refused > 0 && refused < answers.len(), "{refused} refused");
    let all = answers[30 * 3].as_ref().unwrap_err();
    assert_eq!(all.0, "XX001", "{all:?}");
    // The same of a later format, whose records may mean something else there
    // (§2.2): 55000.
    let d = disk.restart();
    d.forge(PAGE_FILE, |file| {
        for (place, _) in PLACES {
            file[place + VERSION_AT] = 2;
            refit(file, place);
            file[place + fields(place).2] ^= 1;
        }
    });
    assert_eq!(answer(&d, &past).unwrap_err().0, "55000");
}

/// The store with, at the places `at`, another key and the check that fits it.
fn with_two_keys(disk: &Disk, at: &[usize]) -> Disk {
    let d = disk.restart();
    d.forge(PAGE_FILE, |file| {
        for place in at {
            let (check_at, _, key_at) = fields(*place);
            let check = h(&OTHER, u64::MAX).to_le_bytes();
            file[place + check_at..][..8].copy_from_slice(&check);
            file[place + key_at..][..16].copy_from_slice(&OTHER);
            refit(file, *place);
        }
    });
    d
}

/// *Two keys*: a record forged with another key and the check that fits it is
/// intact, and is not the file's: XX001 with the place and the field, and neither
/// check's value (KEY-CHECK-SKIP's second form, KEY-TOLD's fourth).
#[test]
fn t_wal_key_two_keys() {
    let (disk, past) = store();
    for (place, name) in PLACES {
        let d = with_two_keys(&disk, &[place]);
        let e = open(&d, &past).err().unwrap_or_else(|| panic!("{name}"));
        assert_eq!(e.sqlstate(), Sqlstate::DataCorrupted, "{e}");
        let said = e.to_string();
        assert!(said.contains("key_check"), "{name}: {said}");
        // Page 0 says what the file's is, so another one there makes a meta's wrong.
        let named = if place == 0 { "slot 1" } else { name };
        assert!(said.contains(named), "{name}: {said}");
        let decision = format!("{:?}", decide(&d.snapshot()[PAGE_FILE]));
        assert!(decision.contains("key_check"), "{decision}");
        for check in [h(&KEY, u64::MAX), h(&OTHER, u64::MAX)] {
            for text in [&said, &format!("{e:?}"), &decision] {
                for value in [check, check.swap_bytes()] {
                    assert!(!text.contains(&format!("{value}")), "{text}");
                    assert!(
                        !text.to_lowercase().contains(&format!("{value:x}")),
                        "{text}"
                    );
                }
            }
        }
        assert_eq!(d.acts(), [""; 0]);
    }
}

/// The open rule over the file's bytes.
fn decide(file: &[u8]) -> OpenDecision {
    select_meta(&blocks(file))
}

fn blocks(file: &[u8]) -> HeaderBlocks<'_> {
    let at = |place: usize| Block::Read(&file[place..place + 4096]);
    HeaderBlocks {
        page0: at(0),
        replicas: [at(1_048_576), at(1_052_672)],
        slots: Some([at(4096), at(8192)]),
    }
}

// ---------------------------------------------------------------------- told

/// Every way a text could show eight bytes of the key in a row.
struct Hidden(BTreeSet<String>, AtomicUsize);

impl Hidden {
    fn new(key: &[u8; 16]) -> Hidden {
        let mut all = BTreeSet::new();
        for eight in key.windows(8) {
            let eight: [u8; 8] = eight.try_into().unwrap();
            let (low, high) = (u64::from_le_bytes(eight), u64::from_be_bytes(eight));
            all.extend([low, high].map(|n| n.to_string()));
            all.extend([low, high].map(|n| format!("{n:x}")));
            let join = |f: &dyn Fn(&u8) -> String, by: &str| {
                eight.iter().map(f).collect::<Vec<_>>().join(by)
            };
            for by in [", ", " ", ",", ":", ",\n"] {
                all.insert(join(&|b| b.to_string(), by));
                all.insert(join(&|b| format!("{b:x}"), by));
                all.insert(join(&|b| format!("0x{b:x}"), by));
            }
            all.insert(join(&|b| format!("\\x{b:x}"), ""));
        }
        all.extend([u128::from_le_bytes(*key), u128::from_be_bytes(*key)].map(|n| n.to_string()));
        Hidden(all, AtomicUsize::new(0))
    }

    fn shown(&self, text: &str) -> bool {
        // A list of bytes over many lines is one too.
        let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
        [text, &flat]
            .iter()
            .any(|t| self.0.iter().any(|h| t.to_lowercase().contains(h)))
    }

    /// `text` shows nothing of the key.
    fn hear(&self, what: &str, text: &str) {
        self.1.fetch_add(1, Relaxed);
        assert!(!self.shown(text), "{what} tells the key: {text}");
    }

    fn debug(&self, what: &str, of: &dyn std::fmt::Debug) {
        self.hear(what, &format!("{of:?}"));
        self.hear(what, &format!("{of:#?}"));
    }

    fn error(&self, what: &str, e: &StoreError) {
        self.hear(what, &e.to_string());
        self.debug(what, e);
    }

    fn heard(&self) -> usize {
        self.1.load(Relaxed)
    }
}

/// *Told*: no error, no report and no debug form shows the key, whatever is
/// damaged and whichever call fails. KEY-TOLD fails it, in each form.
#[test]
fn nothing_is_told() {
    let hidden = Hidden::new(&KEY);
    // What would show it is seen.
    let numbers = (
        u128::from_le_bytes(KEY),
        u64::from_be_bytes(KEY[4..12].try_into().unwrap()),
    );
    for text in [
        format!("{KEY:?}"),
        format!("{KEY:#?}"),
        format!("{KEY:02X?}"),
        format!("{:?}", &KEY[3..11]),
        format!("{numbers:?}"),
        format!("{:#x}", numbers.0),
        format!("{:x}", numbers.0.swap_bytes()),
        format!("{}", KEY.escape_ascii()),
    ] {
        assert!(hidden.shown(&text), "{text}");
    }
    tell_creation(&hidden);
    let (disk, past) = store();
    tell_headers(&hidden, &disk);
    tell_wal(&hidden, &disk, &past);
    tell_session(&hidden, &disk, &past);
    tell_forms(&hidden, &disk, &past);
    println!("{} texts", hidden.heard());
    assert!(hidden.heard() > 5_000);
}

/// Every call of a creation fails.
fn tell_creation(hidden: &Hidden) {
    for n in 0.. {
        let env = Two::new(Secret::Gives(KEY), n);
        match make(&env) {
            Err(e) => hidden.error("a creation", &e),
            Ok(_) => {
                assert!(n > 30, "{n} calls");
                break;
            }
        }
    }
}

/// Every byte of every header record, changed, with its CRC made to fit and not;
/// and every call of an open of the header fails.
fn tell_headers(hidden: &Hidden, disk: &Disk) {
    let mut files = disk.snapshot();
    files.retain(|name, _| name == PAGE_FILE);
    let mut cases = Vec::new();
    for (place, _) in PLACES {
        let len = fields(place).2 + 16;
        cases.extend((0..len).flat_map(|i| [(place, i, false), (place, i, true)]));
    }
    in_parallel(cases.len(), |i| {
        let (place, byte, fits) = cases[i];
        let mut files = files.clone();
        let file = files.get_mut(PAGE_FILE).unwrap();
        file[place + byte] ^= 0x41;
        if fits {
            refit(file, place);
        }
        let file = &files[PAGE_FILE];
        let what = format!("byte {byte} of the header at {place}");
        hidden.debug(&what, &decide(file));
        let block = &file[place..place + 4096];
        if place == 0 {
            let read = [meta::intact_page0(block), meta::decode_page0(block)];
            read.iter().for_each(|r| hidden.debug(&what, r));
            let errors = read.iter().filter_map(|r| r.as_ref().err());
            errors.for_each(|e| hidden.error(&what, e));
        } else {
            let (a, b) = (meta::intact_meta(block), meta::decode_meta(block));
            hidden.debug(&what, &(&a, &b));
            let errors = [a.err(), b.err()];
            errors.iter().flatten().for_each(|e| hidden.error(&what, e));
        }
        match open_read_only(&Two::over(&files, NONE)) {
            Ok(h) => hidden.debug(&what, &h),
            Err(e) => hidden.error(&what, &e),
        }
        match open_read_write(&Two::over(&files, NONE)) {
            Ok(h) => hidden.debug(&what, &h),
            Err(e) => hidden.error(&what, &e),
        }
    });
    for n in 0..20 {
        for r in [
            open_read_write(&Two::over(&files, n)).map(|h| format!("{h:?}")),
            open_read_only(&Two::over(&files, n)).map(|h| format!("{h:?}")),
        ] {
            match r {
                Ok(form) => hidden.hear("an open of the header", &form),
                Err(e) => hidden.error("an open of the header", &e),
            }
        }
    }
}

/// Bytes of the WAL's records are changed, sealed again and not; its reads fail;
/// and a record that no writer of ours makes.
fn tell_wal(hidden: &Hidden, disk: &Disk, past: &Past) {
    let m = newest(disk);
    let dir = WalDir::of(&m.identity);
    let (at, _) = records(disk, dir, &WalkStart::from_meta(&m));
    let mut cases = Vec::new();
    for (lsn, len) in at {
        for byte in (0..70).chain([len - 1]) {
            cases.extend([(lsn, len, byte, false), (lsn, len, byte, true)]);
        }
    }
    in_parallel(cases.len(), |i| {
        let (lsn, len, byte, sealed) = cases[i];
        let first = segment_first(lsn, SEG.into());
        let d = disk.restart();
        d.forge(&segment_path(dir, first), |b| {
            let record = &mut b[(lsn - first) as usize..][..len];
            record[byte] ^= 0x41;
            if sealed {
                reseal(record, &m.identity);
            }
        });
        let what = format!("byte {byte} of the record at {lsn}");
        let p = pass1(&d, &m, &[], NO_LIMIT).unwrap();
        hidden.hear(&what, &p.report());
        hidden.debug(&what, &p);
        match p.whole() {
            Ok(w) => hidden.debug(&what, &w),
            Err(e) => hidden.error(&what, &e),
        }
        for cause in p.causes() {
            hidden.hear(&what, &cause.to_string());
        }
        match open(&d, past) {
            Ok(s) => hidden.debug(&what, &s.store.report),
            Err(e) => hidden.error(&what, &e),
        }
    });
    let segment = segment_path(dir, segment_first(m.wal_start_lsn, SEG.into()));
    for (op, path) in [
        ("open", &segment),
        ("read_at", &segment),
        ("list_dir", &dir.path()),
    ] {
        let d = disk.restart();
        d.spoil(op, path, 0);
        hidden.error(op, &open(&d, past).err().unwrap());
    }
}

/// Every act of an open, of a checkpoint and of a commit fails; pass 2 meets a
/// tree that nobody made; and the options and the writer refuse.
fn tell_session(hidden: &Hidden, disk: &Disk, past: &Past) {
    for n in 0.. {
        let d = disk.restart();
        d.fail_in(n);
        match open(&d, past) {
            Err(e) => hidden.error("an open", &e),
            Ok(_) => {
                assert!(n > 10, "{n} acts");
                break;
            }
        }
    }
    for n in 0.. {
        let d = disk.restart();
        let s = Arc::new(open(&d, past).unwrap());
        s.commit(vec![put(1, 1, 1)], ON).unwrap();
        d.fail_in(n);
        let done = s.checkpoint(|_, _| Ok(()));
        if let Err(e) = s.commit(vec![put(1, 2, 2)], ON) {
            hidden.error("a commit after it", &e);
        }
        match done {
            Err(e) => hidden.error("a checkpoint", &e),
            Ok(_) => {
                assert!(n > 5, "{n} acts");
                break;
            }
        }
    }
    let d = disk.restart();
    let s = open(&d, past).unwrap();
    let unknown = Op::Put {
        tree_id: 77,
        key: b"k",
        key_changed: false,
        value: b"v",
        before: None,
    };
    for body in [
        Body::SegmentEnd,
        Body::Commit {
            commit_ts: 1,
            ops: vec![Op::Ddl { bytes: &[1; 2000] }],
        },
    ] {
        // Each on a session of its own: some of these stop the store.
        let d = disk.restart();
        let s = open(&d, past).unwrap();
        hidden.error("a refused append", &s.raw(900, body).unwrap_err());
    }
    let ops = vec![unknown];
    s.raw(901, Body::Commit { commit_ts: 1, ops }).unwrap();
    let past = s.past();
    drop(s);
    hidden.error("pass 2", &open(&d.restart(), &past).err().unwrap());
    let mut few = options(SEG);
    few.frames = 1;
    let refused = Session::open(&Arc::new(disk.restart()), SHAPE, &few, &past);
    hidden.error("the options", &refused.err().unwrap());
}

/// The debug form of whatever holds the key or a header record's bytes: each type
/// on [`HOLDERS`] that a test can make, and through these the private ones.
fn tell_forms(hidden: &Hidden, disk: &Disk, past: &Past) {
    let files = disk.snapshot();
    let m = newest(disk);
    let key = WalKey::new(KEY);
    assert_eq!(format!("{key:?}"), "WalKey(secret)");
    hidden.debug("WalKey", &key);
    hidden.debug("Identity", &m.identity);
    hidden.debug("Meta", &m);
    let header = blocks(&files[PAGE_FILE]);
    assert!(format!("{:?}", header.page0).contains("4096 bytes"));
    hidden.debug("Block", &header.page0);
    hidden.debug("HeaderBlocks", &header);
    let decision = select_meta(&header);
    hidden.debug("OpenDecision", &decision);
    match &decision {
        OpenDecision::Open(selection) => hidden.debug("Selection", selection),
        other => panic!("{other:?}"),
    }
    let env = Two::over(&files, NONE);
    let rw = open_read_write(&env).unwrap();
    // Its four places hold what was read there.
    assert_eq!(format!("{rw:?}").matches("found: Bytes").count(), 4);
    hidden.debug("ReadWrite, MetaPlace and Found", &rw);
    hidden.debug("Header", &rw.header);
    let fenced = rw.begin_writes(&env, &m).unwrap();
    assert_eq!(format!("{fenced:?}").matches("found: Bytes").count(), 4);
    hidden.debug("Fenced", &fenced);
    let dir = WalDir::of(&m.identity);
    hidden.debug("WalDir", &dir);
    let start = WalkStart::from_meta(&m);
    let at = Resume {
        append_pos: 0,
        prev_lsn: u64::MAX,
        prev_crc: 0,
        durable_end: 0,
    };
    let new = MemEnv::new(1);
    create_wal(&new, dir, SEG.into()).unwrap();
    let appender = Appender::new(&new, dir, SEG.into(), 1, at).unwrap();
    hidden.debug("Appender", &appender);
    let wal = WalOptions {
        dir,
        seg_size: SEG.into(),
        boot: 1,
        at,
        frontier: 0,
        w_buf: 4096,
    };
    hidden.debug("WalOptions", &wal);
    let walked = walk(disk, dir, SEG.into(), &start, &mut |_| Ok(())).unwrap();
    hidden.debug("Walk and WalkEnd", &walked);
    let p = pass1(disk, &m, &[], NO_LIMIT).unwrap();
    hidden.debug("Pass1", &p);
    hidden.debug("Whole", &p.whole().unwrap());
    let s = open(disk, past).unwrap();
    hidden.debug("Report", &s.store.report);
}

/// Every type of the crate that has a debug form and holds a `WalKey` or the bytes
/// of a header record, itself or through another one: the file, the name, and
/// whether the form is written by hand. [`tell_forms`] shows each, but `Fixed`,
/// which is private to the checkpoint and holds an `Identity`. `WalkEnd`, and
/// `Walk` with it, are here for a name alone: a variant of theirs is called as the
/// writer's `Stop`.
const HOLDERS: [(&str, &str, bool); 21] = [
    ("ckpt.rs", "Fixed", false),
    ("key.rs", "WalKey", true),
    ("meta.rs", "Identity", false),
    ("meta.rs", "Meta", false),
    ("open.rs", "Block", true),
    ("open.rs", "HeaderBlocks", false),
    ("open.rs", "OpenDecision", false),
    ("open.rs", "Selection", false),
    ("recover/header.rs", "Fenced", false),
    ("recover/header.rs", "Found", true),
    ("recover/header.rs", "Header", false),
    ("recover/header.rs", "MetaPlace", false),
    ("recover/header.rs", "ReadWrite", false),
    ("recover/open.rs", "Report", false),
    ("recover/scan.rs", "Pass1", false),
    ("recover/scan.rs", "Whole", false),
    ("wal/append.rs", "Appender", true),
    ("wal/segment.rs", "WalDir", false),
    ("wal/store.rs", "WalOptions", false),
    ("wal/walk.rs", "Walk", false),
    ("wal/walk.rs", "WalkEnd", false),
];

/// A `struct` or an `enum` of the source.
struct Def {
    file: String,
    name: String,
    /// The words of its fields.
    words: BTreeSet<String>,
    derives_debug: bool,
}

fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|w| !w.is_empty())
}

/// Every definition in `text`, the source of `file`.
fn defs(file: &str, text: &str) -> Vec<Def> {
    let mut out = Vec::new();
    let mut attributes = String::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        let code = line.split("//").next().unwrap_or("");
        let indent = &line[..line.len() - line.trim_start().len()];
        let name = {
            let mut w = words(code).skip_while(|w| ["pub", "crate", "super", "in"].contains(w));
            let kind = w.next();
            w.next().filter(|_| matches!(kind, Some("struct" | "enum")))
        };
        let Some(name) = name else {
            match code.trim() {
                "" => {}
                attribute if attribute.starts_with("#[") => attributes.push_str(attribute),
                _ => attributes.clear(),
            }
            continue;
        };
        let mut body = String::new();
        let whole = |l: &str| l.trim_end().ends_with([';', '}']);
        let mut last = code;
        if !whole(code) {
            for next in lines.by_ref() {
                last = next.split("//").next().unwrap_or("");
                body.push_str(last);
                body.push(' ');
                if [format!("{indent}}}"), format!("{indent});")].contains(&last.trim_end().into())
                {
                    break;
                }
            }
        } else {
            body.push_str(last.split_once(name).map_or("", |(_, rest)| rest));
        }
        out.push(Def {
            file: file.into(),
            name: name.into(),
            words: words(&body).map(Into::into).collect(),
            derives_debug: words(&attributes).any(|w| w == "Debug"),
        });
        attributes.clear();
    }
    out
}

fn sources(dir: &Path, root: &Path, out: &mut Vec<(String, String)>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, root, out);
        } else {
            let name = path.strip_prefix(root).unwrap().to_str().unwrap();
            out.push((name.into(), std::fs::read_to_string(&path).unwrap()));
        }
    }
}

/// The list is whole: a type that comes to hold a key or a header's bytes, and can
/// be printed, must be added to it, and so to [`tell_forms`].
#[test]
fn nothing_is_told_by_a_new_type() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    sources(&root, &root, &mut files);
    assert!(files.len() > 40, "{} files", files.len());
    let mut all = Vec::new();
    let mut by_hand = BTreeSet::new();
    for (file, text) in &files {
        all.extend(defs(file, text));
        for line in text.lines().filter(|l| l.starts_with("impl")) {
            if let Some((_, of)) = line.split_once("fmt::Debug for ") {
                by_hand.insert((file.clone(), words(of).next().unwrap().to_string()));
            }
        }
    }
    // Pages have headers, blocks and entries of their own, by the same names as
    // some of these: no file of theirs may hold a key at all.
    let pages =
        |file: &str| file.starts_with("btree/") || file.starts_with("buf/") || file == "page.rs";
    let direct = ["WalKey", "Identity", "Meta"];
    for d in all.iter().filter(|d| pages(&d.file)) {
        let holds = direct.iter().any(|h| d.words.contains(*h));
        assert!(!holds, "{} {} holds a key", d.file, d.name);
    }
    all.retain(|d| !pages(&d.file));
    // Those that hold it themselves, then those that hold one of them.
    let mut holders: BTreeSet<usize> = (0..all.len())
        .filter(|i| ["WalKey", "Block", "Found"].contains(&all[*i].name.as_str()))
        .collect();
    assert_eq!(holders.len(), 3);
    loop {
        let names: BTreeSet<&str> = holders.iter().map(|i| all[*i].name.as_str()).collect();
        let holds = |d: &Def| {
            d.words
                .iter()
                .any(|w| *w != d.name && names.contains(w.as_str()))
        };
        let more: BTreeSet<usize> = (0..all.len()).filter(|i| holds(&all[*i])).collect();
        let before = holders.len();
        holders.extend(more);
        if holders.len() == before {
            break;
        }
    }
    let found: BTreeSet<(&str, &str, bool)> = holders
        .iter()
        .map(|i| &all[*i])
        .filter_map(|d| {
            let hand = by_hand.contains(&(d.file.clone(), d.name.clone()));
            (hand || d.derives_debug).then_some((d.file.as_str(), d.name.as_str(), hand))
        })
        .collect();
    assert_eq!(found, BTreeSet::from(HOLDERS));
    // The readers and writers of a header record have no debug form.
    for name in ["Reader", "Writer"] {
        let codec = all.iter().find(|d| d.file == "codec.rs" && d.name == name);
        assert!(!codec.unwrap().derives_debug, "codec's {name}");
        assert!(!by_hand.contains(&("codec.rs".into(), name.into())));
    }
}
