//! Card A-7d-E: what the read-write open refuses, each refusal without a write
//! where §14.2 says so, and what it does when a page or the WAL fails under its
//! second pass.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod ckpt_support;
mod open_support;
mod recover_support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ckpt_support::disk::Files;
use ckpt_support::{in_parallel, judge, lock};
use nucleus_env::{Env, EnvError, File, MemEnv, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, ROOT_ENTRY_BYTES, ROOT_TABLE_BYTES};
use nucleus_store::buf::Previous;
use nucleus_store::ckpt::PAGE_FILE;
use nucleus_store::entry::{Tag, encode_value, entry_key};
use nucleus_store::meta::Identity;
use nucleus_store::poison::Sqlstate;
use nucleus_store::recover::open::OpenOptions;
use nucleus_store::wal::segment::{WalDir, segment_path};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op};
use open_support::{Act, Past, Session, Shape, disk_of, new_store, options};
use recover_support::{Disk, Kept, reseal};

const SHAPE: Shape = Shape {
    seg: 4096,
    users: 30,
    writes: 6,
    prune: false,
};
const ON: Option<CommitMode> = Some(CommitMode::On);

fn open(disk: &Disk, past: &Past) -> Result<Session<Disk>, StoreError> {
    Session::open(&Arc::new(disk.clone()), SHAPE, &options(SHAPE.seg), past)
}

/// Whether a record of the file `of` starts at `at` of the segment `seg`, whose
/// bytes are `wal`: its `lsn` is the place, and its magic that of the place.
fn starts(wal: &[u8], at: usize, seg: u64, of: &Identity) -> bool {
    let lsn = seg + at as u64;
    wal.get(at..at + 4) == Some(&of.wal_key.marks(lsn).magic[..])
        && wal.get(at + 12..at + 20) == Some(&lsn.to_le_bytes()[..])
}

fn put(tree: u64, key: u8, value: u8) -> Act {
    Act::Put(tree, vec![key], false, vec![value; 200])
}

/// A store with trees 1 to 3 in its image and `more` done to it, closed.
fn store(more: impl FnOnce(&Arc<Session<Disk>>)) -> (Disk, Past) {
    let disk = disk_of(&new_store(SHAPE.seg));
    let s = Arc::new(open(&disk, &Past::default()).unwrap());
    let make = (1..=3).map(Act::Make).collect();
    s.commit(make, ON).unwrap();
    for i in 0..20 {
        s.commit(vec![put(1 + i % 3, i as u8, 7)], ON).unwrap();
    }
    while s.apply(false).unwrap() {}
    s.checkpoint(|_, _| Ok(())).unwrap();
    more(&s);
    let past = s.past();
    drop(s);
    (disk.restart(), past)
}

/// The open is refused with `code`, says `what`, and has called for no change.
fn refused(disk: &Disk, r: Result<Session<Disk>, StoreError>, code: &str, what: &str) {
    let e = r.err().unwrap_or_else(|| panic!("it opened: {what}"));
    assert_eq!(e.sqlstate().code(), code, "{e}");
    assert!(e.to_string().contains(what), "{e}");
    assert_eq!(disk.acts(), [""; 0], "{e}");
}

/// A chunked transaction with a marker above `T`: 0A000, and the store is as it
/// was; again the same.
#[test]
fn a_chunked_transaction() {
    let (disk, past) = store(|s| {
        s.commit(vec![put(1, 1, 1)], ON).unwrap();
        s.chunk(900, 0, vec![chunk_put(1)]).unwrap();
        let commit_ts = 1;
        let nchunks = 1;
        s.raw(900, Body::CommitMarker { commit_ts, nchunks })
            .unwrap();
    });
    for _ in 0..2 {
        refused(&disk, open(&disk, &past), "0A000", "900");
    }
}

fn chunk_put(tree_id: u64) -> Op<'static> {
    Op::Put {
        tree_id,
        key: b"chunked",
        key_changed: false,
        value: b"never",
        before: None,
    }
}

/// Chunks that no marker above `T` ends: a transaction that was open, and one
/// whose marker is at or below `T`. Neither is applied, and both are counted.
#[test]
fn chunks_that_are_not_applied() {
    let (disk, past) = store(|s| {
        s.chunk(900, 0, vec![chunk_put(1)]).unwrap();
        s.chunk(901, 0, vec![chunk_put(2)]).unwrap();
        let commit_ts = 1;
        let nchunks = 1;
        s.raw(901, Body::CommitMarker { commit_ts, nchunks })
            .unwrap();
        while s.apply(false).unwrap() {}
        s.checkpoint(|_, _| Ok(())).unwrap();
        s.commit(vec![put(1, 2, 9)], ON).unwrap();
    });
    let s = open(&disk, &past).unwrap();
    let r = s.store.report.replayed;
    assert_eq!((r.chunks, r.commits, r.writes), (2, 1, 1));
    s.judge(&past, true).unwrap();
}

/// The root of tree 2.
fn root_of_2(disk: &Disk, past: &Past) -> u64 {
    let s = open(&disk.restart(), past).unwrap();
    let tree = s.store.directory.tree(2).unwrap().unwrap();
    tree.name().unwrap().root
}

/// Puts `to` in the place of `from` wherever a page holds it, and gives each page
/// so changed, the references to it and the metas above them their new checksums.
fn rewrite(file: &mut [u8], from: Vec<u8>, to: Vec<u8>) {
    let mut todo = vec![(from, to)];
    let mut metas = 0;
    while let Some((from, to)) = todo.pop() {
        for (slot, page) in file.as_chunks_mut::<4096>().0.iter_mut().enumerate() {
            let Some(at) = page.windows(from.len()).position(|w| w == from) else {
                continue;
            };
            page[at..at + to.len()].copy_from_slice(&to);
            if page.starts_with(b"NUCMETA\0") {
                let crc = nucleus_store::crc::crc32c(0, &page[..171]);
                page[171..175].copy_from_slice(&crc.to_le_bytes());
                metas += 1;
                continue;
            }
            let reference = |page: &[u8]| {
                let mut r = (slot as u64).to_le_bytes().to_vec();
                r.extend(&page[16..20]);
                r.extend(&page[..4]);
                r
            };
            let was = reference(page);
            let crc = nucleus_store::crc::crc32c(0, &page[4..]);
            page[..4].copy_from_slice(&crc.to_le_bytes());
            todo.push((was, reference(page)));
        }
    }
    assert!(metas >= 2, "{metas} metas");
}

/// A `DropTree` above `T`, and a tree whose drop the image holds begun.
#[test]
fn a_dropped_tree() {
    let (disk, past) = store(|s| {
        let (tree_id, w) = (2, 0);
        let ops = vec![Op::DropTree { tree_id, w }];
        s.raw(900, Body::Commit { commit_ts: 1, ops }).unwrap();
    });
    refused(&disk, open(&disk, &past), "0A000", "drops a tree");
    let (disk, past) = store(|_| {});
    // Tree 2's entry says `dropping` (§6.8).
    let entry = |state| {
        let mut e = 2u64.to_be_bytes().to_vec();
        e.extend(root_of_2(&disk, &past).to_le_bytes());
        e.extend([2, state]);
        e
    };
    let (live, dropping) = (entry(1), entry(2));
    disk.forge(PAGE_FILE, |file| rewrite(file, live, dropping));
    refused(&disk, open(&disk, &past), "0A000", "the drop of tree 2");
}

/// A `DropTree` at or below `T` is in the image: no reason to refuse.
#[test]
fn a_drop_below_t() {
    let (disk, past) = store(|s| {
        s.commit(vec![put(1, 1, 1)], ON).unwrap();
        // The commit before it stays unapplied, so the walk starts there.
        let (tree_id, w) = (9, 0);
        let ops = vec![Op::DropTree { tree_id, w }];
        s.chunk(901, 0, vec![chunk_put(1)]).unwrap();
        s.raw(900, Body::Commit { commit_ts: 1, ops }).unwrap();
        while s.apply(false).unwrap() {}
        s.checkpoint(|_, _| Ok(())).unwrap();
    });
    let s = open(&disk, &past).unwrap();
    assert_eq!(s.store.report.records, 2);
    s.judge(&past, true).unwrap();
}

/// The caller's options: 22023 and 53200 before a write, and the least that opens.
#[test]
fn options_and_memory() {
    let (disk, past) = store(|s| {
        s.commit(vec![Act::Make(8), Act::Make(9), put(9, 1, 1)], ON)
            .unwrap();
        s.commit(vec![Act::Make(10)], ON).unwrap();
        // Tree 10 is in the image already, above T.
        assert!(s.apply(true).unwrap());
        s.checkpoint(|_, _| Ok(())).unwrap();
    });
    let base = options(SHAPE.seg);
    let env = Arc::new(disk.clone());
    let with = |o| Session::open(&env, SHAPE, &o, &past);
    // Four trees in the image, and two that the WAL adds.
    let table_bytes = ROOT_TABLE_BYTES + 6 * ROOT_ENTRY_BYTES;
    for (o, code, what) in [
        (
            OpenOptions {
                wal_buffer: 1024 + 56,
                ..base
            },
            "22023",
            "WAL buffer",
        ),
        (OpenOptions { frames: 33, ..base }, "53200", "34"),
        (
            OpenOptions {
                table_bytes: ROOT_TABLE_BYTES - 1,
                ..base
            },
            "53200",
            "root table",
        ),
        (
            OpenOptions {
                table_bytes: ROOT_TABLE_BYTES + 3 * ROOT_ENTRY_BYTES,
                ..base
            },
            "53200",
            "root table",
        ),
        (
            OpenOptions {
                table_bytes: table_bytes - 1,
                ..base
            },
            "53200",
            "root table",
        ),
        (
            OpenOptions {
                recovery_bytes: 100,
                ..base
            },
            "53200",
            "",
        ),
    ] {
        refused(&disk, with(o), code, what);
    }
    let least = OpenOptions {
        wal_buffer: 1024 + 57,
        table_bytes,
        ..base
    };
    let s = with(least).unwrap();
    assert_eq!(s.store.report.table_bytes, table_bytes);
    s.judge(&past, true).unwrap();
}

/// A record no writer of ours makes: a kind that is none, a tree that nobody made.
/// XX001, with the WAL whole.
#[test]
fn records_that_contradict_the_image() {
    let bad_kind = Op::CreateTree {
        tree_id: 50,
        kind: 9,
    };
    for (op, what) in [(bad_kind, "kind 9"), (chunk_put(77), "tree 77")] {
        let (disk, past) = store(|s| {
            let ops = vec![op];
            s.raw(900, Body::Commit { commit_ts: 1, ops }).unwrap();
        });
        let before = disk.snapshot();
        let e = open(&disk, &past).err().unwrap();
        assert_eq!(e.sqlstate(), Sqlstate::DataCorrupted);
        assert!(e.to_string().contains(what), "{e}");
        no_wal_change(&before, &disk);
    }
}

/// The WAL is as it was, and the metas still name what they named.
fn no_wal_change(before: &Files, disk: &Disk) {
    let now = disk.snapshot();
    let wal = |f: &Files| -> Vec<_> {
        f.iter()
            .filter(|(n, _)| *n != PAGE_FILE)
            .map(|(n, b)| (n.clone(), b.clone()))
            .collect()
    };
    assert_eq!(wal(before), wal(&now));
    assert_eq!(judge::select(before), judge::select(&now));
}

/// An entry above `T` that the image holds with another value than the record
/// (§9.1): XX001. With the same value, inline and in a chain, nothing is wrong.
#[test]
fn an_entry_with_another_value() {
    for (len, byte, ok) in [
        (200, 7, true),
        (200, 8, false),
        (900, 7, true),
        (900, 8, false),
    ] {
        let (disk, past) = store(|s| {
            s.commit(vec![put(1, 1, 1)], ON).unwrap();
            let act = Act::Put(1, vec![2], false, vec![7; len]);
            let ts = s.commit(vec![act], ON).unwrap();
            let root = s.store.directory.tree(1).unwrap().unwrap();
            let tree = BTree::at(&s.store.pool, root.name().unwrap().root);
            let value = encode_value(Tag::Live, &vec![byte; len]).unwrap();
            tree.insert(&entry_key(&[2], ts), &value, 0).unwrap();
            s.checkpoint(|_, _| Ok(())).unwrap();
        });
        match open(&disk, &past) {
            Ok(s) if ok => s.judge(&past, true).unwrap(),
            Err(e) if !ok => assert_eq!(e.sqlstate(), Sqlstate::DataCorrupted, "{e}"),
            other => panic!("{len} {byte}: {:?}", other.err()),
        }
    }
}

/// The newest image fails in step 2: XX001, or 58030 for a read, with no write,
/// and the error tells of the image before it.
#[test]
fn an_image_that_fails() {
    let (disk, past) = store(|_| {});
    let (newest, previous) = judge::select(&disk.snapshot()).unwrap();
    let at = |slot: u64| (slot * 4096 + 100) as usize;
    disk.forge(PAGE_FILE, |b| b[at(newest.map_root.slot)] ^= 1);
    let k = newest.ckpt_id;
    refused(&disk, open(&disk, &past), "XX001", &format!("image {k} "));
    refused(
        &disk,
        open(&disk, &past),
        "XX001",
        &format!("image {} is there", k - 1),
    );
    let root = previous.unwrap().free_root;
    disk.forge(PAGE_FILE, |b| b[at(root.slot)] ^= 1);
    refused(&disk, open(&disk, &past), "XX001", "cannot be read");
    // An image before it that fails is no reason not to open, and is reported.
    disk.forge(PAGE_FILE, |b| b[at(newest.map_root.slot)] ^= 1);
    let s = open(&disk, &past).unwrap();
    assert!(matches!(s.store.report.previous, Previous::Unread(_)));
    s.judge(&past, true).unwrap();
}

/// The WAL does not reach what the checkpoint promised: XX001 with no write.
#[test]
fn a_wal_that_lost_what_the_checkpoint_covers() {
    let (disk, past) = store(|s| {
        s.chunk(900, 0, vec![chunk_put(1)]).unwrap();
        s.commit(vec![put(1, 1, 1)], ON).unwrap();
        s.checkpoint(|_, _| Ok(())).unwrap();
    });
    let (m, _) = judge::select(&disk.snapshot()).unwrap();
    assert!(m.wal_start_lsn < m.wal_ckpt_end);
    let seg = m.wal_start_lsn - m.wal_start_lsn % 4096;
    let path = segment_path(WalDir::of(&m.identity), seg);
    let at = (m.wal_start_lsn - seg + 60) as usize;
    disk.forge(&path, |b| b[at] ^= 1);
    refused(&disk, open(&disk, &past), "XX001", "");
}

/// A valid end that leaves less than a `SegmentEnd` (§12.2): XX001 with no write.
#[test]
fn a_tail_too_short_for_a_record() {
    let shape = Shape { seg: 1024, ..SHAPE };
    let disk = disk_of(&new_store(1024));
    let env = Arc::new(disk.clone());
    let s = Session::open(&env, shape, &options(1024), &Past::default()).unwrap();
    let ddl = |n, bytes: &[u8]| {
        let ops = vec![Op::Ddl { bytes }];
        s.raw(n, Body::Commit { commit_ts: 1, ops }).unwrap();
    };
    for n in 1..=3 {
        ddl(n, &[5; 194]);
    }
    ddl(4, &[5; 137]);
    let (m, past) = (s.store.report.meta.identity, s.past());
    drop((s, env));
    let disk = disk.restart();
    disk.forge(&segment_path(WalDir::of(&m), 0), |b| {
        let at = 768;
        assert_eq!(b[at + 4..at + 8], 199u32.to_le_bytes());
        b[at + 4..at + 8].copy_from_slice(&216u32.to_le_bytes());
        b[at + 58..at + 62].copy_from_slice(&154u32.to_le_bytes());
        b[at + 199..at + 216].fill(0);
        reseal(&mut b[at..at + 216], &m);
    });
    let env = Arc::new(disk.clone());
    let r = Session::open(&env, shape, &options(1024), &past);
    refused(&disk, r, "XX001", "leaves 40 bytes");
}

/// The truncation of an open is undone behind it: an older boot's whole record lies
/// where the next one is expected, after the right predecessor (§12.5, §15.1's
/// `t_stale_boot_record`). It does not come back.
#[test]
fn a_record_of_an_older_boot() {
    let (disk, mut past) = store(|s| {
        s.commit(vec![put(1, 1, 1)], ON).unwrap();
        s.commit(vec![put(1, 2, 2)], ON).unwrap();
    });
    let whole = open(&disk.restart(), &past).unwrap().store.report;
    let id = whole.meta.identity;
    // The last record ends at the valid end; its first bytes are found by its marks.
    let seg = (whole.valid_end - 1) / 4096 * 4096;
    let path = segment_path(WalDir::of(&id), seg);
    let bytes = disk.snapshot()[&path].clone();
    let end = (whole.valid_end - seg) as usize;
    let at = (0..end).rev().find(|i| starts(&bytes, *i, seg, &id));
    let at = at.unwrap();
    disk.forge(&path, |b| b[at + 60] ^= 1);
    // An open gives it up, and closes without a commit of its own.
    past.need -= 1;
    past.need_cached -= 1;
    let s = open(&disk, &past).unwrap();
    s.judge(&past, true).unwrap();
    let (c, valid_end) = (s.store.report.frontier, s.store.report.valid_end);
    assert_eq!(c, past.need);
    assert_eq!(valid_end, seg + at as u64);
    past = s.past();
    drop(s);
    let disk = disk.restart();
    disk.forge(&path, |b| b[at..end].copy_from_slice(&bytes[at..end]));
    let s = open(&disk, &past).unwrap();
    assert_eq!((s.store.report.frontier, s.store.report.records), (c, 0));
    s.judge(&past, true).unwrap();
}

/// How a synced record does not read back.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Damage {
    /// Its write never came: zeros.
    Lost,
    /// Its second half did not.
    Torn,
    /// Another record's bytes are in its place.
    Misdirected,
    /// Nor did any after it in its segment.
    ToTheEnd,
}

/// Every record above `wal_ckpt_end`, all of them synced one by one, is damaged in
/// turn (§15 I-WAL-WITNESS): XX001, with the place and the record that proves the
/// loss, in the same segment and in the next, and no byte of any file changes. With no
/// record behind it the store opens and the last commit is gone: the known limit.
#[test]
fn a_lost_synced_record() {
    let (disk, past) = store(|s| {
        for i in 0..34 {
            s.commit(vec![put(1, i, 100 + i)], ON).unwrap();
        }
    });
    let (m, _) = judge::select(&disk.snapshot()).unwrap();
    let base = disk.snapshot();
    let path = |lsn: u64| segment_path(WalDir::of(&m.identity), lsn - lsn % 4096);
    let end = open(&disk.restart(), &past).unwrap().store.report.valid_end;
    let u32_at = |lsn: u64, at: usize| {
        let o = (lsn % 4096) as usize + at;
        u32::from_le_bytes(base[&path(lsn)][o..o + 4].try_into().unwrap())
    };
    // The records behind the flip: each one's start and length.
    let (mut at, mut records) = (m.wal_ckpt_end, Vec::new());
    while at < end {
        assert!(starts(
            &base[&path(at)],
            (at % 4096) as usize,
            at - at % 4096,
            &m.identity
        ));
        let len = u64::from(u32_at(at, 4));
        records.push((at, len));
        let hop = base[&path(at)][(at % 4096) as usize + 36] == 4;
        at = if hop { at - at % 4096 + 4096 } else { at + len };
    }
    let mut seen = [0; 3];
    for (i, (lsn, len)) in records.iter().copied().enumerate() {
        for how in [
            Damage::Lost,
            Damage::Torn,
            Damage::Misdirected,
            Damage::ToTheEnd,
        ] {
            let d = disk.restart();
            let o = (lsn % 4096) as usize;
            let other = records[if i == 0 { 1 } else { i - 1 }].0;
            let from = (other % 4096) as usize;
            let bytes = base[&path(other)][from..from + 57].to_vec();
            d.forge(&path(lsn), |b| match how {
                Damage::Lost => b[o..o + len as usize].fill(0),
                Damage::Torn => b[o + len as usize / 2..o + len as usize].fill(0),
                Damage::Misdirected => b[o..o + 57].copy_from_slice(&bytes),
                Damage::ToTheEnd => b[o..].fill(0),
            });
            // The record that hopped was reserved with its `SegmentEnd`: its stamp says
            // no more than that one's.
            let stamped = |n: u64| n - u64::from(u32_at(n, 32));
            let behind = records[i + 1..].iter().map(|r| r.0);
            let behind = behind.filter(|n| stamped(*n) > lsn);
            let next = match how {
                Damage::ToTheEnd => behind.into_iter().find(|n| path(*n) != path(lsn)),
                _ => behind.into_iter().next(),
            };
            let Some(next) = next else {
                // The known limit.
                let s = open(&d, &past).unwrap();
                assert_eq!(s.store.report.valid_end, lsn, "{how:?}");
                assert!(s.store.report.frontier < past.need);
                seen[2] += 1;
                continue;
            };
            let what = format!(
                "synced records are lost behind the valid end {lsn}: the record at LSN {next} of \
                 boot {} says that everything below {} was durable",
                u32_at(next, 37),
                stamped(next),
            );
            let before = d.snapshot();
            refused(&d, open(&d, &past), "XX001", &what);
            assert_eq!(d.snapshot(), before, "{how:?}: a write");
            seen[usize::from(path(next) != path(lsn))] += 1;
        }
    }
    println!("{seen:?}: a witness in the segment, in the next, none");
    assert!(seen[0] > 80 && seen[1] > 20 && seen[2] >= 4, "{seen:?}");
}

/// One owner at a time; a close gives the lock back; no store, no open.
#[test]
fn the_lock() {
    let env = Arc::new(MemEnv::new(3));
    let past = Past::default();
    let open = || Session::open(&env, SHAPE, &options(SHAPE.seg), &past);
    let e = open().err().unwrap();
    assert!(matches!(e, StoreError::NoStore(_)), "{e:?}");
    for (name, bytes) in new_store(SHAPE.seg) {
        if let Some((dir, _)) = name.split_once('/') {
            env.create_dir(dir).unwrap();
        }
        let f = env.open(&name, OpenMode::CreateNew).unwrap();
        f.write_at(0, &bytes).unwrap();
    }
    for _ in 0..3 {
        let s = open().unwrap();
        assert_eq!(open().err().unwrap().sqlstate().code(), "55006");
        drop(s);
    }
}

// ------------------------------------------------- a world that turns under it

type Turn = Box<dyn FnOnce(&Disk) + Send>;

/// A disk on which something happens just before the first write, so between the
/// open's two passes; reads of the page file in `bad` fail.
#[derive(Clone)]
struct Turning {
    disk: Disk,
    turn: Arc<Mutex<Option<Turn>>>,
    bad: Arc<Vec<u64>>,
}

impl Turning {
    fn new(disk: &Disk, bad: Vec<u64>, turn: impl FnOnce(&Disk) + Send + 'static) -> Turning {
        Turning {
            disk: disk.clone(),
            turn: Arc::new(Mutex::new(Some(Box::new(turn)))),
            bad: Arc::new(bad),
        }
    }
}

struct TurningFile {
    env: Turning,
    file: <Disk as Env>::File,
    pages: bool,
}

impl Env for Turning {
    type File = TurningFile;
    fn open(&self, path: &str, mode: OpenMode) -> Result<TurningFile, EnvError> {
        Ok(TurningFile {
            env: self.clone(),
            file: self.disk.open(path, mode)?,
            pages: path == PAGE_FILE,
        })
    }
    fn create_dir(&self, path: &str) -> Result<(), EnvError> {
        self.disk.create_dir(path)
    }
    fn sync_dir(&self, path: &str) -> Result<(), EnvError> {
        self.disk.sync_dir(path)
    }
    fn rename(&self, from: &str, to: &str) -> Result<(), EnvError> {
        self.disk.rename(from, to)
    }
    fn remove(&self, path: &str) -> Result<(), EnvError> {
        self.disk.remove(path)
    }
    fn exists(&self, path: &str) -> Result<bool, EnvError> {
        self.disk.exists(path)
    }
    fn list_dir(&self, path: &str) -> Result<Vec<String>, EnvError> {
        self.disk.list_dir(path)
    }
    fn now(&self) -> Duration {
        self.disk.now()
    }
    fn sleep(&self, d: Duration) {
        self.disk.sleep(d);
    }
    fn rand(&self) -> u64 {
        self.disk.rand()
    }
    fn secret(&self, buf: &mut [u8]) -> Result<(), EnvError> {
        self.disk.secret(buf)
    }
}

impl File for TurningFile {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        if self.pages && self.env.bad.contains(&off) {
            return Err(EnvError::Io {
                op: "read_at",
                path: PAGE_FILE.into(),
                kind: std::io::ErrorKind::Other,
                detail: "injected".into(),
            });
        }
        self.file.read_at(off, buf)
    }
    fn write_at(&self, off: u64, buf: &[u8]) -> Result<(), EnvError> {
        if let Some(turn) = lock(&self.env.turn).take() {
            turn(&self.env.disk);
        }
        self.file.write_at(off, buf)
    }
    fn sync_data(&self) -> Result<(), EnvError> {
        self.file.sync_data()
    }
    fn sync_all(&self) -> Result<(), EnvError> {
        self.file.sync_all()
    }
    fn len(&self) -> Result<u64, EnvError> {
        self.file.len()
    }
    fn set_len(&self, len: u64) -> Result<(), EnvError> {
        self.file.set_len(len)
    }
    fn lock_exclusive(&self) -> Result<(), EnvError> {
        self.file.lock_exclusive()
    }
    fn lock_shared(&self) -> Result<(), EnvError> {
        self.file.lock_shared()
    }
    fn unlock(&self) -> Result<(), EnvError> {
        self.file.unlock()
    }
}

/// The WAL changes between the passes: a read fails, a record breaks, or a broken
/// one is whole again, so that more follows. 58030 each time, the WAL is not cut,
/// and the next open has every commit (§14 step 4).
#[test]
fn a_second_pass_that_ends_elsewhere() {
    // Nobody waited for them: behind a broken one no record says that it was synced,
    // or pass 1 would refuse it (§14 step 3a).
    let (disk, past) = store(|s| {
        for i in 0..6 {
            let off = Some(CommitMode::Off);
            s.commit(vec![put(1, i, 100 + i)], off).unwrap();
        }
    });
    let (m, _) = judge::select(&disk.snapshot()).unwrap();
    let start = m.wal_start_lsn;
    let seg = start - start % 4096;
    let path = segment_path(WalDir::of(&m.identity), seg);
    let base = disk.snapshot();
    let wal = &base[&path];
    // The records of this segment after the start.
    let mut lsns = vec![(start - seg) as usize];
    loop {
        let at = *lsns.last().unwrap();
        let len = u32::from_le_bytes(wal[at + 4..at + 8].try_into().unwrap());
        if !starts(wal, at, seg, &m.identity) || at + len as usize + 57 > 4096 {
            break;
        }
        lsns.push(at + len as usize);
    }
    assert!(lsns.len() > 3, "{lsns:?}");
    let third = lsns[2];
    let attempt = |disk: &Disk, turn: Turn| {
        let env = Arc::new(Turning::new(disk, Vec::new(), turn));
        let before = disk.restart().snapshot();
        let e = Session::open(&env, SHAPE, &options(SHAPE.seg), &past);
        let e = e.err().expect("it opened");
        assert_eq!(e.sqlstate(), Sqlstate::IoError, "{e}");
        (before, e.to_string())
    };
    // A read error is an error, not an end.
    let d = disk.restart();
    let p = path.clone();
    let (before, e) = attempt(&d, Box::new(move |d| d.spoil("read_at", &p, third as u64)));
    assert!(e.contains("injected"), "{e}");
    no_wal_change(&before, &d.restart());
    let s = open(&d.restart(), &past).unwrap();
    s.judge(&past, true).unwrap();
    // It ends before pass 1 did.
    let d = disk.restart();
    let p = path.clone();
    let break_it = move |d: &Disk| d.forge(&p, |b| b[third + 60] ^= 1);
    let (_, e) = attempt(&d, Box::new(break_it.clone()));
    assert!(e.contains("between the two passes"), "{e}");
    break_it(&d);
    no_wal_change(&base, &d);
    open(&d.restart(), &past)
        .unwrap()
        .judge(&past, true)
        .unwrap();
    // It ends at the same place, after another record: the last one, whole, says
    // something else than in pass 1.
    let end = open(&disk.restart(), &past).unwrap().store.report.valid_end;
    let last_seg = (end - 1) / 4096 * 4096;
    let last_path = segment_path(WalDir::of(&m.identity), last_seg);
    let end = ((end - 1) % 4096 + 1) as usize;
    let d = disk.restart();
    let turn = move |d: &Disk| {
        d.forge(&last_path, |b| {
            let at = (0..end)
                .rev()
                .find(|i| starts(b, *i, last_seg, &m.identity))
                .unwrap();
            // The last byte says that no before-image follows.
            b[end - 2] ^= 1;
            reseal(&mut b[at..end], &m.identity);
        });
    };
    let (_, e) = attempt(&d, Box::new(turn));
    assert!(e.contains("between the two passes"), "{e}");
    // It goes on past pass 1's end: a commit nobody read is not applied.
    let d = disk.restart();
    break_it(&d);
    let (_, e) = attempt(&d, Box::new(break_it));
    assert!(e.contains("goes on"), "{e}");
    no_wal_change(&base, &d);
    open(&d.restart(), &past)
        .unwrap()
        .judge(&past, true)
        .unwrap();
}

/// A page of a tree that pass 2 needs has failed: XX001 or 58030 after the fence;
/// the WAL and the metas stand, and once the page reads again the store opens.
#[test]
fn a_page_that_fails_under_pass_2() {
    let (disk, past) = store(|s| {
        s.commit(vec![put(2, 9, 9)], ON).unwrap();
    });
    let base = disk.snapshot();
    let (m, _) = judge::select(&base).unwrap();
    // Every slot the image can name: those whose failure step 2 does not see.
    let mut seen = [0; 3];
    for slot in 3..m.slot_count {
        let at = slot * 4096;
        for flip in [false, true] {
            let d = disk.restart();
            let bad = if flip { vec![] } else { vec![at] };
            if flip {
                d.forge(PAGE_FILE, |b| b[at as usize + 100] ^= 1);
            }
            let env = Arc::new(Turning::new(&d, bad, |_| {}));
            let before = d.snapshot();
            let code = match Session::open(&env, SHAPE, &options(SHAPE.seg), &past) {
                Ok(_) => {
                    seen[0] += 1;
                    continue;
                }
                Err(e) => e.sqlstate(),
            };
            let want = [Sqlstate::IoError, Sqlstate::DataCorrupted][usize::from(flip)];
            assert_eq!(code, want, "slot {slot}");
            seen[if d.acts().is_empty() { 1 } else { 2 }] += 1;
            no_wal_change(&before, &d);
            drop(env);
            let d = d.restart();
            if flip {
                d.forge(PAGE_FILE, |b| b[at as usize + 100] ^= 1);
            }
            open(&d, &past).unwrap().judge(&past, true).unwrap();
        }
    }
    println!("slots: {seen:?} opened, refused in step 2, failed in pass 2");
    assert!(seen.iter().all(|n| *n > 1), "{seen:?}");
}

/// Both places of the newest meta cannot be read: the open recovers from the one
/// before it. It is cut at every act, and then the places read again: whatever they
/// hold, the next open finds a whole store (§14 step 1, the fence).
#[test]
fn an_unreadable_newest_meta() {
    let shape = Shape {
        users: 400,
        writes: 12,
        ..SHAPE
    };
    let disk = disk_of(&new_store(SHAPE.seg));
    let env = Arc::new(disk.clone());
    let s = Arc::new(Session::open(&env, shape, &options(4096), &Past::default()).unwrap());
    let mut rng = recover_support::Rng(5);
    for n in 0..160 {
        s.commit(s.draw(&mut rng, n), ON).unwrap();
        s.apply(false).unwrap();
        if n == 60 {
            s.checkpoint(|_, _| Ok(())).unwrap();
        }
    }
    s.checkpoint(|_, _| Ok(())).unwrap();
    let past = s.past();
    drop((s, env));
    let k = judge::select(&disk.snapshot()).unwrap().0.ckpt_id;
    let bad = vec![(1 + k % 2) * 4096, [1_048_576, 1_052_672][(k % 2) as usize]];
    let attempt = |i: usize| {
        let d = disk.restart();
        d.die_in(i);
        let env = Arc::new(Turning::new(&d, bad.clone(), |_| {}));
        let opened = Session::open(&env, shape, &options(4096), &past);
        d.die_in(1 << 40);
        let acts = d.acts().len();
        match opened {
            Ok(s) => {
                let r = &s.store.report;
                assert_eq!(r.meta.ckpt_id, k - 1);
                let unread: Vec<u64> = r.unread.iter().map(|(at, _)| *at).collect();
                assert_eq!(unread, bad);
                assert!(s.store.report.replayed.commits > 90);
                s.judge(&past, true).unwrap();
            }
            Err(e) => assert!(d.is_dead(), "{e:?}"),
        }
        for keep in [Kept::No, Kept::Yes] {
            let d = d.cut(|_, _| keep);
            let env = Arc::new(d.clone());
            let s = Session::open(&env, shape, &options(4096), &past)
                .unwrap_or_else(|e| panic!("cut at act {i}, {keep:?}: {e}"));
            let bytes = d.cut(|_, _| Kept::No).snapshot();
            s.judge(&past, false).unwrap();
            s.judge_bytes(&bytes, &past, true).unwrap();
        }
        acts
    };
    let acts = attempt(1 << 30);
    in_parallel(acts, attempt);
    println!("{acts} acts, each the last");
    assert!(acts > 60);
}
