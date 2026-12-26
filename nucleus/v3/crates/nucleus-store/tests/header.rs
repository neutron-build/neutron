//! The header half of an open (card A-7d-B2; S-STORE §2.2, §2.3, §14 step 1,
//! §14.1): what each open chooses under one fault, that a refused one leaves every
//! byte, the lock, the fence and the retire write at every cut, and the name that a
//! first open makes again (`t_create_cut`'s "cut again", `t_store_lock`,
//! `t_meta_copies`' fault form, `t_sync_fail_restart`'s forms (a) to (c), as far as
//! they need no replay).
//!
//! [`serve`] is the open as far as it is built: the header, the walk, the pool of
//! the image (card A-7d-A), the fence, a boot checkpoint and a commit. It counts
//! the log as replayed without changing a tree, so a tree's entries are not
//! compared here, only the image's pages, the commits' ts and the metas. `ckpt_support::judge` says what a disk holds.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ckpt_support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use ckpt_support::disk::{Crash, Files, Keep, LogEnv, LogFile, Note, Op, When, disk};
use ckpt_support::judge;
use ckpt_support::work::{FANOUT, FRAMES, OPTIONS, PS, SEG, Work};
use ckpt_support::{in_parallel, lock, said};
use nucleus_env::{Env, EnvError, File, OpenMode, StdEnv};
use nucleus_store::StoreError;
use nucleus_store::buf::{Pool, PoolConfig};
use nucleus_store::ckpt::{
    CREATION_LOCK, Checkpointer, CommitSide, Created, PAGE_FILE, WalCut, create_for_tests,
    unfinished_name,
};
use nucleus_store::meta::{
    Identity, LAST_CKPT_ID, Meta, MetaCopy, decode_meta, encode_meta, encode_page0,
};
use nucleus_store::recover::header::{Header, open_read_only, open_read_write};
use nucleus_store::sync::StdPrimitives;
use nucleus_store::wal::append::{Appender, Resume};
use nucleus_store::wal::segment::{WalDir, ensure_segment, segment_first, segment_path};
use nucleus_store::wal::walk::{WalkStart, walk};
use nucleus_store::wal::{Body, Op as WalOp, Record, TxnId};

/// The meta places at 4096-byte pages: parity 0's two, then parity 1's.
const PLACES: [u64; 4] = [4096, 1_048_576, 8192, 1_052_672];

/// A creation.
fn make<E: Env>(env: &E) -> Result<Created<E::File>, StoreError> {
    create_for_tests::<_, StdPrimitives>(env, &OPTIONS, FANOUT, None)
}

/// The commit side of an open's boot checkpoint: the walk's end.
struct Boot {
    env: LogEnv,
    dir: WalDir,
    t: u64,
    cut: WalCut,
}

impl CommitSide for Boot {
    fn applied(&self) -> Result<u64, StoreError> {
        Ok(self.t)
    }
    fn cut(&self, _: u64) -> Result<WalCut, StoreError> {
        Ok(self.cut)
    }
    fn make_durable(&self, cut: &WalCut) -> Result<u64, StoreError> {
        let size = u64::from(SEG);
        ensure_segment(&self.env, self.dir, size, segment_first(cut.start, size))?;
        Ok(cut.ckpt_end)
    }
    fn recycle_below(&self, _: u64) -> Result<(), StoreError> {
        Ok(())
    }
}

/// What an open did.
struct Served {
    /// The meta it chose.
    chose: Meta,
    /// The boot id it wrote with.
    boot: u32,
    /// The log's length when the fence began and when it had returned.
    fence: (usize, usize),
    /// The commit it acknowledged.
    ts: u64,
}

/// Open `env`'s store for writing and run its boot checkpoint; with `commit`, a
/// commit follows, acknowledged.
fn serve(env: &LogEnv, commit: bool) -> Result<Served, StoreError> {
    let open = open_read_write(env)?;
    let newest = open.header.selection.newest.clone();
    let previous = open.header.selection.previous.clone();
    let dir = WalDir::of(&newest.identity);
    let start = WalkStart::from_meta(&newest);
    let mut last = newest.t;
    let pass = walk(env, dir, u64::from(SEG), &start, &mut |a| {
        last = last.max(a.frame.commit_ts);
        Ok(())
    })?;
    let end = pass.valid_end().filter(|end| *end >= newest.wal_ckpt_end);
    let end = end.ok_or_else(|| StoreError::Corrupt(format!("the walk: {:?}", pass.end)))?;
    let cfg = PoolConfig {
        frames: FRAMES,
        page_size: PS,
        callers: 1,
    };
    let file = Arc::clone(&open.header.file);
    let pool: Pool<LogFile, StdPrimitives> =
        Pool::open_image(file, cfg, FANOUT, &newest, previous.as_ref())
            .map_err(|e| e.error)?
            .pool;
    let from = env.ops().len();
    let _fenced = open.begin_writes(env, &newest)?;
    let fence = (from, env.ops().len());
    let boot = 1 + pass
        .last
        .map_or(newest.boot_id, |l| l.boot.max(newest.boot_id));
    let head = pass.chain_head(&start);
    let cut = WalCut {
        ckpt_end: end,
        ts_hi: last,
        start: end,
        start_prev: head.0,
        start_prev_crc: head.1,
    };
    let side = Boot {
        env: env.clone(),
        dir,
        t: last,
        cut,
    };
    Checkpointer::new(Arc::new(pool), side, &newest, boot).checkpoint()?;
    if commit {
        let at = Resume {
            append_pos: end,
            prev_lsn: head.0,
            prev_crc: head.1,
            durable_end: end,
        };
        let mut wal = Appender::new(env, dir, u64::from(SEG), boot, at)?;
        wal.append(&Record {
            txn: TxnId { boot, n: 1 },
            body: Body::Commit {
                commit_ts: last + 1,
                ops: vec![WalOp::Ddl { bytes: &[7; 40] }],
            },
        })?;
        wal.sync()?;
        last += 1;
    }
    Ok(Served {
        chose: newest,
        boot,
        fence,
        ts: last,
    })
}

/// The store on this disk is whole, and no commit up to `acked` is lost. The meta
/// it opens.
fn whole(files: &Files, acked: u64) -> Result<Meta, String> {
    let (m, _) = judge::select(files)?;
    judge::image(files, &m, FANOUT).map_err(|e| format!("image {}: {e}", m.ckpt_id))?;
    let last = judge::commits(files, &m)?
        .last()
        .map_or(m.t, |ts| m.t.max(*ts));
    if last < acked {
        return Err(format!(
            "meta {} and its log end at {last}, not {acked}",
            m.ckpt_id
        ));
    }
    Ok(m)
}

fn replayed(ops: &[Op]) -> Crash {
    let mut crash = Crash::default();
    ops.iter().for_each(|op| crash.step(op));
    crash
}

/// A run of three checkpoints, notes and all: its newest meta is 4.
fn run(env: &LogEnv) -> Result<(), StoreError> {
    let to = env.clone();
    Work::run(env, 3, Arc::new(move |n| to.note(n)))
}

/// The disk of a whole [`run`], and the one it left with meta 2's checkpoint, whose
/// places meta 4 has taken.
fn stages() -> (Files, Files) {
    let env = LogEnv::new(None);
    run(&env).unwrap();
    let ops = env.ops();
    let two = ops.iter().position(|o| *o == Op::Note(Note::Returned(2)));
    (
        replayed(&ops).files(Keep::None),
        replayed(&ops[..two.unwrap()]).files(Keep::None),
    )
}

fn page(files: &Files) -> &[u8] {
    &files[PAGE_FILE]
}

fn put(files: &mut Files, at: u64, bytes: &[u8]) {
    let page = files.get_mut(PAGE_FILE).unwrap();
    page[at as usize..][..bytes.len()].copy_from_slice(bytes);
}

fn block(files: &Files, at: u64) -> Vec<u8> {
    page(files)[at as usize..][..4096].to_vec()
}

/// A call, without most of its bytes.
fn short(op: &Op) -> String {
    said(op).chars().take(40).collect()
}

fn code<T>(r: &Result<T, StoreError>) -> Option<&'static str> {
    r.as_ref().err().map(|e| e.sqlstate().code())
}

/// The metas an open chose.
fn chosen<F: File>(h: &Header<F>) -> (u64, Option<u64>) {
    let s = &h.selection;
    (s.newest.ckpt_id, s.previous.as_ref().map(|m| m.ckpt_id))
}

/// `t_meta_copies`' fault form, the choice: one fault on one copy of the newest
/// meta, on page 0 or on both replica blocks, or a foreign copy. Both opens choose
/// what the faultless ones do; the read-only one changes nothing; and after the
/// read-write one, with its boot checkpoint, meta 5 opens.
#[test]
fn one_fault_changes_no_choice() {
    let (now, before) = stages();
    let mut cases: Vec<(String, Files, Vec<u64>)> = vec![("none".into(), now.clone(), vec![])];
    let mut case = |what: String, blind: &[u64], writes: &[(u64, Vec<u8>)]| {
        let mut files = now.clone();
        writes.iter().for_each(|(at, b)| put(&mut files, *at, b));
        cases.push((what, files, blind.to_vec()));
    };
    for at in [PLACES[0], PLACES[1]] {
        let (new, old) = (block(&now, at), block(&before, at));
        let torn = [&new[..80], &old[80..]].concat();
        case(format!("{at} lost"), &[], &[(at, old.clone())]);
        case(format!("{at} torn"), &[], &[(at, torn)]);
        case(format!("{at} zero"), &[], &[(at, vec![0; 4096])]);
        case(format!("{at} unreadable"), &[at], &[]);
        for to in PLACES.into_iter().filter(|to| *to != at) {
            let moved = [(at, old.clone()), (to, new.clone())];
            case(format!("{at} written to {to}"), &[], &moved);
        }
    }
    let mut foreign = whole(&now, 0).unwrap();
    foreign.identity.creation_uuid[3] ^= 1;
    (foreign.ckpt_id, foreign.epoch) = (6, 6);
    for version in [1, 2] {
        foreign.identity.format_version = version;
        let copy = encode_meta(&foreign, MetaCopy::Replica).to_vec();
        let what = format!("a foreign copy of version {version}");
        case(what, &[], &[(PLACES[1], copy)]);
    }
    case("page 0 torn".into(), &[], &[(0, vec![9; 20])]);
    case("page 0 unreadable".into(), &[0], &[]);
    let gone = [(PLACES[1], vec![0; 4096]), (PLACES[3], vec![0; 4096])];
    case("no replica".into(), &[], &gone);
    case("no replica readable".into(), &[PLACES[1], PLACES[3]], &[]);
    let n = cases.len();
    in_parallel(n, |i| {
        let (what, files, blind) = &cases[i];
        let env = disk(files);
        env.blind(blind);
        let from = env.ops().len();
        let ro = open_read_only(&env).unwrap();
        assert_eq!(chosen(&ro), (4, Some(3)), "{what}");
        drop(ro);
        assert!(!env.ops()[from..].iter().any(Op::acts), "{what}");
        let served = serve(&env, false).unwrap_or_else(|e| panic!("{what}: {e:?}"));
        assert_eq!(served.chose.ckpt_id, 4, "{what}");
        env.blind(&[]);
        assert_eq!(open_read_only(&env).unwrap().selection.newest.ckpt_id, 5);
        let m = whole(&replayed(&env.ops()).files(Keep::None), 0).unwrap();
        assert_eq!(m.ckpt_id, 5, "{what}");
    });
    println!("{n} faults");
}

/// Every refusal of §14 step 1 leaves every file as it was, byte by byte, in both
/// modes, gives the lock back, and has its own SQLSTATE and detail; the last image
/// is refused to a writer alone. Mutants FENCE-BEFORE-REFUSAL, LAST-IMAGE-OPENS,
/// LAST-IMAGE-REFUSED-TO-ALL, LATER-FORMAT-AS-CORRUPT, READ-ERROR-AS-CORRUPT.
#[test]
fn a_refused_open_changes_nothing() {
    let (now, _) = stages();
    let four = whole(&now, 0).unwrap();
    let three = judge::select(&now).unwrap().1.unwrap();
    let changed = |m: &Meta, f: &dyn Fn(&mut Meta)| {
        let mut m = m.clone();
        f(&mut m);
        encode_meta(&m, MetaCopy::Primary).to_vec()
    };
    let version = |n: u32| move |m: &mut Meta| m.identity.format_version = n;
    let forged_page0 = |f: &dyn Fn(&mut Identity)| {
        let mut id = four.identity;
        f(&mut id);
        (0, encode_page0(&id).to_vec())
    };
    let numbered = |m: &mut Meta, id: u64| (m.ckpt_id, m.epoch) = (id, id as u32);
    let next = changed(&four, &|m| {
        version(2)(m);
        numbered(m, 5);
    });
    let everywhere = |f: &dyn Fn(&mut Meta)| -> Vec<(u64, Vec<u8>)> {
        let of = |at: u64| {
            if at == 4096 || at == 1_048_576 {
                &four
            } else {
                &three
            }
        };
        PLACES.iter().map(|at| (*at, changed(of(*at), f))).collect()
    };
    let with = |mut v: Vec<(u64, Vec<u8>)>, one| {
        v.push(one);
        v
    };
    let last = changed(&four, &|m| numbered(m, LAST_CKPT_ID));
    let other = |m: &mut Meta| m.identity.creation_uuid[0] ^= 1;
    type Case<'a> = (
        &'a str,
        Vec<u64>,
        Vec<(u64, Vec<u8>)>,
        [Option<&'a str>; 2],
        &'a str,
    );
    let both = |c| [Some(c), Some(c)];
    let cases: Vec<Case<'_>> = vec![
        (
            "a later checkpoint",
            vec![],
            vec![(PLACES[2], next.clone()), (PLACES[3], next.clone())],
            both("55000"),
            "format_version 2 in slot 2",
        ),
        (
            "a later checkpoint, a copy unreadable",
            vec![PLACES[2]],
            vec![(PLACES[3], next)],
            both("55000"),
            "format_version 2 in the replica block of parity 1",
        ),
        (
            "a later page 0",
            vec![PLACES[0]],
            vec![forged_page0(&|i| i.format_version = 2)],
            both("55000"),
            "format_version 2 in page 0",
        ),
        (
            "all later",
            vec![],
            with(
                everywhere(&version(2)),
                forged_page0(&|i| i.format_version = 2),
            ),
            both("55000"),
            "in page 0",
        ),
        (
            "page 0 of version 0",
            vec![PLACES[1]],
            vec![forged_page0(&|i| i.format_version = 0)],
            both("XX001"),
            "page 0 is intact, but its format_version is 0",
        ),
        (
            "segments of 211 bytes",
            vec![],
            with(
                everywhere(&|m| m.identity.wal_seg_size = 211),
                forged_page0(&|i| i.wal_seg_size = 211),
            ),
            both("XX001"),
            "wal_seg_size is 211",
        ),
        (
            "map_level 0",
            vec![PLACES[1]],
            vec![(PLACES[0], changed(&four, &|m| m.map_level = 0))],
            both("XX001"),
            "slot 1 is intact, but its map_level is 0",
        ),
        (
            "gc_w above T",
            vec![PLACES[1]],
            vec![(PLACES[2], changed(&three, &|m| m.gc_w = m.t + 1))],
            both("XX001"),
            "slot 2 is intact, but its gc_w",
        ),
        (
            "another page size",
            vec![PLACES[1]],
            vec![(PLACES[2], changed(&three, &|m| m.identity.page_size = 8192))],
            both("XX001"),
            "page_size is 8192",
        ),
        (
            "a tie",
            vec![PLACES[3]],
            vec![(PLACES[0], changed(&four, &|m| m.next_lpid += 1))],
            both("XX001"),
            "one boot_id",
        ),
        (
            "two ahead, misplaced",
            vec![PLACES[1]],
            vec![(PLACES[2], changed(&four, &|m| numbered(m, 6)))],
            both("XX001"),
            "meta 6 lies past the newest meta 4",
        ),
        (
            "no meta",
            vec![PLACES[1]],
            PLACES.map(|p| (p, vec![0; 4096])).to_vec(),
            both("XX001"),
            "no meta is left",
        ),
        (
            "no identity",
            vec![PLACES[1]],
            vec![(0, vec![9; 20]), (PLACES[3], vec![0; 4096])],
            both("XX001"),
            "neither replica block",
        ),
        (
            "two identities",
            vec![PLACES[2]],
            vec![(0, vec![9; 20]), (PLACES[1], changed(&four, &other))],
            both("XX001"),
            "two files",
        ),
        (
            "no meta readable",
            PLACES.to_vec(),
            vec![],
            both("58030"),
            "at 1048576",
        ),
        (
            "nothing located",
            vec![0, PLACES[1], PLACES[3]],
            vec![],
            both("58030"),
            "at 0",
        ),
        (
            "the last image",
            vec![PLACES[2]],
            vec![(PLACES[0], last.clone()), (PLACES[1], last)],
            [None, Some("54000")],
            "read-only",
        ),
    ];
    for (what, blind, writes, codes, detail) in &cases {
        let mut files = now.clone();
        writes.iter().for_each(|(at, b)| put(&mut files, *at, b));
        let env = disk(&files);
        assert!(env.now_there() == files);
        env.blind(blind);
        let from = env.ops().len();
        for _ in 0..2 {
            let refused = [
                open_read_only(&env).map(drop),
                open_read_write(&env).map(drop),
            ];
            for (got, want) in refused.iter().zip(codes) {
                assert_eq!(code(got), *want, "{what}: {got:?}");
                if let Err(e) = got {
                    assert!(e.to_string().contains(detail), "{what}: {e}");
                }
            }
        }
        assert!(env.now_there() == files, "{what}");
        assert!(!env.ops()[from..].iter().any(Op::acts), "{what}");
    }
    // The next open, whose reads succeed, chooses what the faultless one does.
    let env = disk(&now);
    env.blind(&PLACES);
    open_read_write(&env).map(drop).unwrap_err();
    env.blind(&[]);
    assert_eq!(chosen(&open_read_write(&env).unwrap().header), (4, Some(3)));
    println!("{} refusals, each twice in both modes", cases.len());
}

/// A read error in the look at segment 0 is met before the first write, and so the
/// refused open has written nothing. Mutant LOOK-AFTER-FENCE.
#[test]
fn an_unread_segment_changes_nothing() {
    let env = LogEnv::new(None);
    drop(make(&env).map_err(said).unwrap());
    env.blind(&PLACES[2..]);
    let open = open_read_write(&env).unwrap();
    let from = &open.header.selection.newest.clone();
    assert_eq!(from.ckpt_id, 0);
    let (files, ops) = (env.now_there(), env.ops().len());
    env.fail_next("read_at", 0);
    let e = open.begin_writes(&env, from).map(drop);
    assert_eq!(code(&e), Some("58030"));
    assert!(env.now_there() == files);
    assert!(!env.ops()[ops..].iter().any(Op::acts));
}

/// Without the page file, both opens answer 58030, name the unfinished files they
/// see and nothing else, and make nothing. Mutant NAMES-UNLISTED.
#[test]
fn no_store() {
    let env = LogEnv::new(None);
    let id = "00ab000000000000000000000000000c";
    let new = format!("{PAGE_FILE}.{id}.new");
    let others = [
        format!("{PAGE_FILE}.{id}"),
        format!("{PAGE_FILE}.{}.new", &id[1..]),
        format!("{PAGE_FILE}.{}.new", id.to_uppercase()),
        format!("x{new}"),
    ];
    let both = || {
        let ro = open_read_only(&env).map(drop).unwrap_err();
        let rw = open_read_write(&env).map(drop).unwrap_err();
        assert_eq!(ro.to_string(), rw.to_string());
        assert_eq!(ro.sqlstate().code(), "58030");
        ro.to_string()
    };
    assert_eq!(both(), "no store: no file pages");
    for name in others.iter().chain([&new]) {
        env.open(name, OpenMode::CreateNew).unwrap();
    }
    let said = both();
    assert!(said.contains(&format!("but {new}: left")), "{said}");
    assert!(said.contains("may be removed"), "{said}");
    assert_eq!(env.now_there().len(), 5);
}

/// `t_store_lock`: which opens run beside each other and beside a running store,
/// until the last handle goes; and that an open takes the lock before it does
/// anything else with the file. Mutants LOCK-AFTER-READ, LOCK-HANDLE-DROPPED,
/// READER-UNLOCKED, WRITER-SHARES.
#[test]
fn the_lock() {
    let env = LogEnv::new(None);
    let made = make(&env).map_err(said).unwrap();
    let ro = || code(&open_read_only(&env));
    let rw = || code(&open_read_write(&env));
    let held = Some("55006");
    // A store that a creation returned.
    assert_eq!((ro(), rw()), (held, held));
    drop(made);
    // An open for writing, as long as a use of its file is left.
    let from = env.ops().len();
    let writer = open_read_write(&env).unwrap();
    let ops = env.ops();
    let first = [
        Op::Quiet("open"),
        Op::Quiet("lock_exclusive"),
        Op::Lock(1, true),
        Op::Quiet("read_at"),
    ];
    assert_eq!(ops[from..][..4], first);
    assert_eq!((ro(), rw(), code(&make(&env))), (held, held, Some("58030")));
    let from = writer.header.selection.newest.clone();
    let fenced = writer.begin_writes(&env, &from).unwrap();
    assert_eq!((ro(), rw()), (held, held));
    let file = Arc::clone(&fenced.header.file);
    drop(fenced);
    assert_eq!((ro(), rw()), (held, held));
    drop(file);
    // Two readers at once, and no writer.
    let from = env.ops().len();
    let reader = open_read_only(&env).unwrap();
    let ops = env.ops();
    let first = [
        Op::Quiet("open"),
        Op::Quiet("lock_shared"),
        Op::Shared(1),
        Op::Quiet("read_at"),
    ];
    assert_eq!(ops[from..][..4], first);
    assert_eq!((ro(), rw()), (None, held));
    let file = Arc::clone(&reader.file);
    drop(reader);
    assert_eq!((ro(), rw()), (None, held));
    // The handle of a read-only open cannot write.
    let e = file.write_at(0, &[1]);
    assert!(matches!(e, Err(EnvError::ReadOnly { .. })), "{e:?}");
    drop(file);
    assert_eq!((ro(), rw()), (None, None));
}

/// `t_store_lock`: at each call of a creation, both opens find no store before the
/// rename, and a locked one after it. They change nothing, and the creation
/// succeeds.
#[test]
fn an_open_beside_a_creation() {
    let env = LogEnv::new(None);
    make(&env).map_err(said).unwrap();
    let answers: Vec<_> = (0..env.calls())
        .map(|n| {
            let env = LogEnv::new(None);
            let seen = Arc::new(Mutex::new(None));
            let (to, beside) = (Arc::clone(&seen), env.clone());
            env.during(When::Call(n), move || {
                let from = beside.ops().len();
                let codes = [
                    code(&open_read_only(&beside)),
                    code(&open_read_write(&beside)),
                ];
                assert!(!beside.ops()[from..].iter().any(Op::acts), "call {n}");
                *lock(&to) = Some(codes);
            });
            make(&env).map_err(said).unwrap();
            lock(&seen).take().unwrap()
        })
        .collect();
    let mut kinds = answers.clone();
    kinds.dedup();
    assert_eq!(kinds, [[Some("58030"); 2], [Some("55006"); 2]]);
    println!("{} calls", answers.len());
}

/// The calls of the fence: the opened meta's copies again, as they were read, and a
/// sync; and only if a place failed or gave zeros, zeros there and another sync.
#[test]
fn the_fence() {
    let (now, _) = stages();
    let mut blank = now.clone();
    put(&mut blank, PLACES[2], &[0; 4096]);
    let mut swapped = now.clone();
    let one = block(&now, PLACES[0]);
    put(&mut swapped, PLACES[1], &one);
    let copy = |files: &Files, at: u64| Op::Write(1, at, block(files, at));
    let zero = |at: u64| Op::Write(1, at, vec![0; 4096]);
    // The disk, the unreadable places, the meta to recover from, the writes before
    // the first sync, and those between the two.
    type Case<'a> = (&'a Files, &'a [u64], u64, Vec<Op>, Vec<Op>);
    let [a, b, c, d] = PLACES;
    let cases: [Case<'_>; 6] = [
        (&now, &[], 4, vec![copy(&now, a), copy(&now, b)], vec![]),
        (
            &swapped,
            &[],
            4,
            vec![copy(&swapped, a), copy(&swapped, b)],
            vec![],
        ),
        (&now, &[], 3, vec![copy(&now, c), copy(&now, d)], vec![]),
        (&now, &[b], 4, vec![copy(&now, a)], vec![zero(b)]),
        (
            &now,
            &[a, b],
            3,
            vec![copy(&now, c), copy(&now, d)],
            vec![zero(a), zero(b)],
        ),
        (
            &blank,
            &[d],
            4,
            vec![copy(&now, a), copy(&now, b)],
            vec![zero(c), zero(d)],
        ),
    ];
    for (i, (files, blind, from, first, zeros)) in cases.iter().enumerate() {
        let env = disk(files);
        env.blind(blind);
        let open = open_read_write(&env).unwrap();
        let s = &open.header.selection;
        let from = [Some(&s.newest), s.previous.as_ref()]
            .into_iter()
            .flatten()
            .find(|m| m.ckpt_id == *from)
            .unwrap()
            .clone();
        let start = env.ops().len();
        let fenced = open.begin_writes(&env, &from).unwrap();
        let ops: Vec<Op> = env.ops()[start..].to_vec();
        drop(fenced);
        let syncs: Vec<usize> = (0..ops.len())
            .filter(|i| matches!(ops[*i], Op::SyncAll(1, _)))
            .collect();
        if zeros.is_empty() {
            assert_eq!(syncs, [first.len()], "case {i}");
            assert_eq!(ops.len(), first.len() + 1, "case {i}");
            assert_eq!(ops[..first.len()], first[..], "case {i}");
        } else {
            assert_eq!(syncs, [first.len(), first.len() + 1 + zeros.len()]);
            assert_eq!(ops.len(), syncs[1] + 1, "case {i}");
            assert_eq!(ops[..syncs[0]], first[..], "case {i}");
            assert_eq!(ops[syncs[0] + 1..syncs[1]], zeros[..], "case {i}");
        }
    }
    // Whichever of its writes and syncs fails, the open fails with it, and makes no
    // call that acts after it (mutant G-FENCE-ERROR-LOST).
    let mut failed = 0;
    for (i, (files, blind, from, first, zeros)) in cases.iter().enumerate() {
        let syncs = if zeros.is_empty() { 1 } else { 2 };
        let writes = (0..first.len() + zeros.len()).map(|n| ("write_at", n));
        for (op, n) in writes.chain((0..syncs).map(|n| ("sync_all", n))) {
            let env = disk(files);
            env.blind(blind);
            let open = open_read_write(&env).unwrap();
            let s = &open.header.selection;
            let from = if s.newest.ckpt_id == *from {
                s.newest.clone()
            } else {
                s.previous.clone().unwrap()
            };
            env.fail_next(op, n);
            let got = open.begin_writes(&env, &from);
            assert_eq!(code(&got), Some("58030"), "case {i}: {op} {n}");
            let ops = env.ops();
            let at = ops.iter().rposition(|o| matches!(o, Op::Failed(..)));
            let after = &ops[at.unwrap() + 1..];
            assert!(!after.iter().any(Op::acts), "case {i}: {op} {n}: {after:?}");
            failed += 1;
        }
    }
    println!("{failed} failed calls");
    // A meta that this open did not choose.
    let env = disk(&now);
    let open = open_read_write(&env).unwrap();
    let mut from = open.header.selection.newest.clone();
    from.boot_id += 1;
    let ops = env.ops().len();
    assert_eq!(code(&open.begin_writes(&env, &from)), Some("XX000"));
    assert!(!env.ops()[ops..].iter().any(Op::acts));
}

/// `t_sync_fail_restart` (a) to (c) and `t_meta_copies`' fence variants, as far as
/// they need no replay. A life ends in the last checkpoint's meta: whole, or by a
/// failed write or sync there. The next open cannot read some places, and ends in
/// its fence, or it is itself the last. The last one runs its boot checkpoint. The
/// power is cut after every call of it, and every state opens whole, with every
/// acked commit; and once its fence has returned, no meta comes back that it did
/// not choose. Mutants FENCE-SKIP, META-NOT-REWRITTEN, FENCE-ZEROS-TRUSTED,
/// FENCE-ONE-SYNC, FENCE-UNSYNCED.
#[test]
fn no_meta_comes_back() {
    // The calls of the last checkpoint's steps 3 to 5 on the page file.
    let clean = LogEnv::new(None);
    run(&clean).unwrap();
    let count = |op: &'static str, upto: &Note| {
        let ops = clean.ops();
        let at = ops
            .iter()
            .position(|o| *o == Op::Note(upto.clone()))
            .unwrap();
        let is = |o: &&Op| match op {
            "sync_all" => matches!(o, Op::SyncAll(..)),
            _ => matches!(o, Op::Write(..)),
        };
        ops[..at].iter().filter(is).count()
    };
    let end = Note::Returned(4);
    let (syncs, writes) = (count("sync_all", &end), count("write_at", &end));
    // The two copies of meta 4 are found by what a failing call leaves.
    let mut firsts: Vec<Option<(&'static str, usize)>> = vec![None];
    firsts.extend((syncs - 4..syncs).map(|n| Some(("sync_all", n))));
    firsts.extend((writes - 12..writes).map(|n| Some(("write_at", n))));
    let lives = in_parallel(firsts.len(), |i| {
        let env = LogEnv::new(None);
        if let Some((op, n)) = firsts[i] {
            env.fail_next(op, n);
        }
        assert_eq!(run(&env).is_ok(), firsts[i].is_none(), "{:?}", firsts[i]);
        let ops = env.ops();
        let mut known = ckpt_support::known::Known::default();
        ops.iter().for_each(|op| known.step(op));
        // Only a life that ended in or after meta 4's step 4 is of use.
        let copy = |o: &Op| matches!(o, Op::Write(1, at, _) if PLACES[..2].contains(at));
        let from = ops.iter().rposition(|o| *o == Op::Note(Note::Returned(3)));
        let reached = from.is_some_and(|from| ops[from..].iter().any(copy));
        reached.then(|| {
            (
                firsts[i],
                env.again(),
                replayed(&ops),
                ops.len(),
                known.acked,
            )
        })
    });
    let lives: Vec<_> = lives.into_iter().flatten().collect();
    let pairs: Vec<_> = (0..lives.len() * 16 * 10)
        .map(|i| (&lives[i / 160], i / 10 % 16, i % 10))
        .collect();
    let found = in_parallel(pairs.len(), |i| {
        let ((first, env, crash, len, acked), hidden, stop) = &pairs[i];
        let life = || format!("{first:?} failed, {hidden:04b} hidden, call {stop} failed");
        let hide = (0..4).filter(|b| hidden >> b & 1 == 1).map(|b| PLACES[b]);
        let hide: Vec<_> = hide.collect();
        let mut env = env.again();
        env.blind(&hide);
        let Ok(open) = open_read_write(&env) else {
            return Ok((0, 0));
        };
        let from = open.header.selection.newest.clone();
        let calls = env.calls();
        env.fail_after(Some(*stop));
        let fenced = open.begin_writes(&env, &from).is_ok();
        let made = env.calls() - calls;
        env.fail_after(None);
        env.blind(&[]);
        if fenced && made + 1 < *stop {
            return Ok((0, 0));
        } else if fenced && made < *stop {
            // Each call of this fence was the one that failed, or none was. Now
            // the open that cannot read these places is the one that goes on.
            env = pairs[i].0.1.again();
            env.blind(&hide);
        }
        let start = env.ops().len();
        let served = serve(&env, false).map_err(|e| format!("{}: {e:?}", life()))?;
        let ops = env.ops();
        let mut crash = crash.clone();
        ops[*len..start].iter().for_each(|op| crash.step(op));
        let (mut synced, mut states) = (false, 0);
        for (at, op) in ops.iter().enumerate().skip(start) {
            crash.step(op);
            let fence_done = at + 1 >= served.fence.1;
            synced |= at >= served.fence.0 && matches!(op, Op::SyncAll(1, _));
            if !op.acts() && at + 1 != served.fence.1 {
                continue;
            }
            let keeps = if at < served.fence.1 {
                crash.subsets()
            } else {
                // Torn and single writes of a checkpoint: `tests/ckpt.rs`.
                vec![Keep::None, Keep::All]
            };
            for keep in keeps {
                states += 1;
                let m = whole(&crash.files(keep), *acked)
                    .map_err(|e| format!("{}: cut at {}, {keep:?}: {e}", life(), short(op)))?;
                let ours = m == served.chose || m.boot_id == served.boot;
                let before = !synced && m.ckpt_id < served.chose.ckpt_id;
                if fence_done && !ours && !before {
                    return Err(format!(
                        "{}: cut at {}, {keep:?}: meta {} of boot {} opens, where the open \
                         chose meta {}",
                        life(),
                        short(op),
                        m.ckpt_id,
                        m.boot_id,
                        served.chose.ckpt_id
                    ));
                }
            }
        }
        Ok((1, states))
    });
    let wrong: Vec<_> = found.iter().filter_map(|f| f.as_ref().err()).collect();
    let sum = |f: fn(&(usize, usize)) -> usize| found.iter().flatten().map(f).sum::<usize>();
    let (lives, states) = (sum(|f| f.0), sum(|f| f.1));
    println!(
        "{lives} pairs of lives, {states} states, {} wrong",
        wrong.len()
    );
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(6)]);
    assert!(lives > 100 && states > 10_000);
}

/// I-OPEN-TRUST, form (c) of `t_sync_fail_restart`: the newest meta is on no
/// device, since its own sync failed, and the next open reads it from the page cache
/// but cannot read the one before it. Its fence is cut at every call, and every
/// subset of what was not synced opens a whole store: without the sync between the
/// copies and the zeros none may be left (mutant FENCE-ONE-SYNC).
#[test]
fn a_newest_meta_on_no_device() {
    let (mut opens, mut states) = (0, 0);
    for n in 0..12 {
        let env = LogEnv::new(None);
        env.fail_next("sync_all", n);
        if make(&env).is_ok() || !env.now_there().contains_key(PAGE_FILE) {
            continue;
        }
        let mut crash = replayed(&env.ops());
        let env = env.again();
        env.blind(&PLACES[..2]);
        let Ok(open) = open_read_write(&env) else {
            continue;
        };
        let from = open.header.selection.newest.clone();
        assert_eq!(from.ckpt_id, 1);
        let held = judge::select(&crash.files(Keep::None)).unwrap().0;
        assert_eq!(held.ckpt_id, 0, "meta 1 is on the device");
        let start = env.ops().len();
        drop(open.begin_writes(&env, &from).unwrap());
        opens += 1;
        for op in &env.ops()[start..] {
            crash.step(op);
            for keep in crash.subsets() {
                whole(&crash.files(keep), 0)
                    .map_err(|e| format!("sync {n}, cut at {}, {keep:?}: {e}", short(op)))
                    .unwrap();
                states += 1;
            }
        }
    }
    println!("{opens} opens, {states} states");
    assert!(opens > 0);
}

/// Image `2^32 - 2` is the last, and the one before it still opens for writing
/// (§14 step 1): the last checkpoint follows it (mutant G-LAST-SHUT).
#[test]
fn the_image_before_the_last() {
    let (now, _) = stages();
    // The metas `newest` and the one before it, each in the places of its parity.
    let store = |newest: u64| {
        let mut files = now.clone();
        for (i, at) in PLACES.iter().enumerate() {
            let (mut m, copy) = decode_meta(&block(&now, *at)).unwrap();
            let own = i as u64 / 2 == newest % 2;
            m.ckpt_id = if own { newest } else { newest - 1 };
            m.epoch = m.ckpt_id as u32;
            put(&mut files, *at, &encode_meta(&m, copy));
        }
        disk(&files)
    };
    let last = LAST_CKPT_ID;
    assert_eq!(code(&open_read_write(&store(last))), Some("54000"));
    let open = open_read_write(&store(last - 1)).unwrap();
    assert_eq!(chosen(&open.header), (last - 1, Some(last - 2)));
}

/// The retire write (§14 step 4a): at every cut and with every failed call, the
/// store opens at meta 4 or 3, whole, and never with meta 4 only in a place of the
/// other parity; once it has returned, no place holds meta 4. Mutants
/// RETIRE-MISPLACED-KEPT, RETIRE-ONE-PLACE, RETIRE-UNSYNCED, RETIRE-OWN-FIRST.
#[test]
fn the_retire_write() {
    let (now, _) = stages();
    let mut misplaced = now.clone();
    let four = block(&now, PLACES[0]);
    put(&mut misplaced, PLACES[3], &four);
    let holders = |files: &Files| -> Vec<u64> {
        let is = |at: &u64| decode_meta(&block(files, *at)).is_ok_and(|(m, _)| m.ckpt_id == 4);
        PLACES.into_iter().filter(is).collect()
    };
    let mut states = 0;
    for (files, from) in [(&now, 3), (&now, 4), (&misplaced, 3), (&misplaced, 4)] {
        for stop in 0..20 {
            let env = disk(files);
            let open = open_read_write(&env).unwrap();
            let s = open.header.selection.clone();
            assert_eq!(chosen(&open.header), (4, Some(3)));
            let from = if from == 4 {
                s.newest
            } else {
                s.previous.unwrap()
            };
            let fenced = open.begin_writes(&env, &from).unwrap();
            let (start, calls) = (env.ops().len(), env.calls());
            env.fail_after(Some(stop));
            let done = fenced.retire_newest().is_ok();
            let made = env.calls() - calls;
            assert_eq!(done, made <= stop, "no call after a failed one");
            assert!(done || made == stop + 1);
            let ops = env.ops();
            let mut crash = replayed(&ops[..start]);
            for (at, op) in ops.iter().enumerate().skip(start) {
                crash.step(op);
                for keep in crash.subsets() {
                    states += 1;
                    let files = crash.files(keep);
                    let k = whole(&files, 0).unwrap().ckpt_id;
                    let held = holders(&files);
                    assert!([3, 4].contains(&k), "{k}");
                    let own = held.iter().any(|at| PLACES[..2].contains(at));
                    assert!(held.is_empty() || own, "{op:?}, {keep:?}: {held:?}");
                    assert_eq!(k == 4, own, "{op:?}, {keep:?}");
                    if done && at + 1 == ops.len() {
                        assert_eq!(k, 3, "{op:?}, {keep:?}");
                    }
                }
            }
            if done {
                break;
            }
            assert!(stop < 19);
        }
    }
    println!("{states} states");
    // The only meta is not retired.
    let env = LogEnv::new(None);
    drop(make(&env).map_err(said).unwrap());
    env.blind(&PLACES[2..]);
    let open = open_read_write(&env).unwrap();
    let from = open.header.selection.newest.clone();
    let fenced = open.begin_writes(&env, &from).unwrap();
    let ops = env.ops().len();
    assert_eq!(code(&fenced.retire_newest()), Some("XX000"));
    assert_eq!(env.ops().len(), ops);
}

/// `t_create_cut`, "cut again" and "then used": a creation, with a commit after it,
/// fails at any call; the next open, which can or cannot read meta 1, fails at any
/// call; and the third commits, and the power is cut. No acked commit is lost, and
/// the name goes only from a store in which nothing was committed. Mutants
/// NAME-NOT-REMADE, NAME-ONLY-SYNCED, NAME-REMADE-USED, NAME-REMADE-BEFORE-FENCE,
/// NAME-ONE-RENAME-UNSYNCED.
#[test]
fn a_first_open_cut_anywhere() {
    let first = |fail| {
        let env = LogEnv::new(fail);
        let to = env.clone();
        let made = Work::create(&env, Arc::new(move |n| to.note(n)));
        let acked = made.and_then(|(work, _)| work.commit(true));
        env.fail_after(None);
        (env, u64::from(acked.is_ok()))
    };
    let calls = first(None).0.calls();
    let found = in_parallel(2 * (calls + 1), |i| {
        let (n, blind) = (i / 2, i % 2 == 1);
        let mut count = [0; 4];
        for m in 0.. {
            let life = format!("call {n} failed; meta 1 hidden: {blind}; then call {m}");
            let (env, acked) = first(Some(n));
            if !env.now_there().contains_key(PAGE_FILE) {
                return Ok(count);
            }
            if blind {
                env.blind(&PLACES[2..]);
            }
            let before = env.calls();
            env.fail_after(Some(m));
            let second = serve(&env, true);
            let over = env.calls() - before <= m;
            if over && second.is_err() {
                return Err(format!("{life}: {:?}", second.err()));
            }
            env.fail_after(None);
            env.blind(&[]);
            let acked = second.map_or(acked, |s| s.ts);
            // The power is cut now.
            count[0] += 1;
            let crash = replayed(&env.ops());
            for keep in crash.choices(true) {
                count[1] += 1;
                let files = crash.files(keep);
                if files.contains_key(PAGE_FILE) {
                    whole(&files, acked).map_err(|e| format!("{life}, {keep:?}: {e}"))?;
                } else if acked > 0 {
                    return Err(format!("{life}, {keep:?}: the name is lost with {acked}"));
                }
            }
            // Or the store is opened again, without one.
            if env.now_there().contains_key(PAGE_FILE) {
                let third = serve(&env, true).map_err(|e| format!("{life}, third: {e:?}"))?;
                if third.ts <= acked {
                    return Err(format!("{life}: the third open begins at {}", third.ts));
                }
                let crash = replayed(&env.ops());
                for keep in crash.choices(true) {
                    count[2] += 1;
                    whole(&crash.files(keep), third.ts)
                        .map_err(|e| format!("{life}, third, {keep:?}: {e}"))?;
                }
            } else if acked > 0 {
                return Err(format!("{life}: the name is gone with {acked}"));
            } else {
                // Its unfinished name, or an empty directory of its own: a
                // creation succeeds beside it.
                count[3] += 1;
                make(&env).map_err(|e| format!("{life}, a creation: {e:?}"))?;
            }
            if over {
                break;
            }
        }
        Ok(count)
    });
    let wrong: Vec<_> = found.iter().filter_map(|f| f.as_ref().err()).collect();
    let sum = |i: usize| found.iter().flatten().map(|c| c[i]).sum::<usize>();
    println!(
        "{} pairs of lives, {} states after the second, {} after a third, {} names gone, {} wrong",
        sum(0),
        sum(1),
        sum(2),
        sum(3),
        wrong.len()
    );
    assert!(wrong.is_empty(), "{:#?}", &wrong[..wrong.len().min(6)]);
    assert!(sum(0) > 500 && sum(3) > 0);
}

/// `t_create_cut`, two at once: a creation, whose sync of the directory fails, or
/// an open runs at each call of a first open. It is refused and changes nothing,
/// and the commit of the first survives a power cut. Mutant NAME-REMADE-UNLOCKED.
#[test]
fn beside_a_first_open() {
    let start = || {
        // The sync that follows the creation's rename fails.
        let env = LogEnv::new(None);
        env.fail_next("sync_dir", 2);
        make(&env).map_err(said).err().unwrap();
        env.fail_no_more();
        assert!(env.now_there().contains_key(PAGE_FILE));
        env
    };
    let env = start();
    let before = env.calls();
    let served = serve(&env, true).unwrap();
    assert_eq!(served.chose.ckpt_id, 0);
    let calls = env.calls() - before;
    let mut count = BTreeMap::new();
    for n in 0..calls {
        for beside in ["creation", "creation, its sync failed", "reader", "writer"] {
            let env = start();
            let seen = Arc::new(Mutex::new(None));
            let (to, disk) = (Arc::clone(&seen), env.clone());
            env.during(When::Call(before + n), move || {
                let from = disk.ops().len();
                let got = match beside {
                    "reader" => code(&open_read_only(&disk)),
                    "writer" => code(&open_read_write(&disk)),
                    _ => {
                        if beside != "creation" {
                            disk.fail_next("sync_dir", 0);
                        }
                        let got = code(&make(&disk));
                        disk.fail_no_more();
                        got
                    }
                };
                let made =
                    |o: &Op| o.acts() && !matches!(o, Op::Create(n, _) if n == CREATION_LOCK);
                let acted = disk.ops()[from..].iter().any(made);
                *lock(&to) = Some((got, acted));
            });
            let served = serve(&env, true).unwrap_or_else(|e| panic!("{beside} at {n}: {e:?}"));
            let (got, acted) = lock(&seen).take().unwrap();
            // A reader before the first open has its lock is served.
            assert!(!acted, "{beside} at {n}: {got:?}");
            *count.entry((beside, got)).or_insert(0) += 1;
            let crash = replayed(&env.ops());
            for keep in crash.choices(true) {
                whole(&crash.files(keep), served.ts)
                    .unwrap_or_else(|e| panic!("{beside} at {n}, {keep:?}: {e}"));
            }
        }
    }
    println!("{calls} calls: {count:?}");
    assert!(count[&("creation", Some("55006"))] > 0);
    assert!(count[&("reader", Some("58030"))] > 0);
}

/// Which opens make the name again: those that chose meta 0 beside a whole segment
/// 0 of zeros. The calls are the lock, two renames, the sync and the lock's end.
/// Mutants NAME-REMADE-USED, SHORT-SEGMENT-BLANK, LOOK-FIRST-BYTES-ONLY.
#[test]
fn whose_name_is_made_again() {
    let made = |change: &dyn Fn(&mut Files, &str), blind: &[u64], back: bool| {
        let env = LogEnv::new(None);
        let id = make(&env).map_err(said).unwrap().meta.identity;
        let mut files = env.now_there();
        change(&mut files, &segment_path(WalDir::of(&id), 0));
        let env = disk(&files);
        env.blind(blind);
        let open = open_read_write(&env).unwrap();
        let s = &open.header.selection;
        let from = if back {
            s.previous.clone().unwrap()
        } else {
            s.newest.clone()
        };
        let start = env.ops().len();
        let _open = open.begin_writes(&env, &from).unwrap();
        let ops = env.ops();
        let tail: Vec<Op> = ops[start..]
            .iter()
            .filter(|o| !matches!(o, Op::Quiet(_) | Op::Write(..) | Op::SyncAll(..)))
            .cloned()
            .collect();
        let new = unfinished_name(&id);
        let there = || PAGE_FILE.to_string();
        match &tail[..] {
            // The segment's handle.
            [] => false,
            [Op::Lock(2, false)] => false,
            [
                Op::Lock(2, false),
                Op::Lock(0, true),
                Op::Rename(a, b),
                Op::Rename(c, d),
                Op::SyncDir(root, _),
                Op::Lock(0, false),
            ] => {
                assert_eq!((a, b, c, d), (&there(), &new, &new, &there()));
                assert_eq!(root, "");
                true
            }
            other => panic!("{other:?}"),
        }
    };
    let hidden = &PLACES[2..];
    let byte = |at: usize| move |f: &mut Files, segment: &str| f.get_mut(segment).unwrap()[at] = 1;
    assert!(made(&|_, _| {}, hidden, false));
    assert!(!made(&|_, _| {}, &[], false), "meta 1");
    // A fall-back to meta 0: meta 1 says that the name is durable (mutant
    // G-NAME-BY-FROM).
    assert!(
        !made(&|_, _| {}, &[], true),
        "from meta 0 with meta 1 there"
    );
    assert!(!made(&byte(0), hidden, false), "a record");
    assert!(
        !made(&byte(SEG as usize - 1), hidden, false),
        "the last byte"
    );
    let short = |f: &mut Files, segment: &str| f.get_mut(segment).unwrap().truncate(1000);
    assert!(!made(&short, hidden, false), "a short segment");
    let gone = |f: &mut Files, segment: &str| {
        let bytes = f.remove(segment).unwrap();
        f.insert(segment.replace("0000.log", "0400.log"), bytes);
    };
    assert!(!made(&gone, hidden, false), "no segment 0");
}

/// On the operating system's files: readers beside each other and no writer; a
/// refused open and a reader leave every byte; and a first open keeps its lock over
/// the two renames.
#[test]
fn on_real_files() {
    let dir = format!(
        "{}/header-{}",
        env!("CARGO_TARGET_TMPDIR"),
        std::process::id()
    );
    std::fs::create_dir_all(&dir).unwrap();
    let env = StdEnv::new(&dir).unwrap();
    assert_eq!(code(&open_read_write(&env)), Some("58030"));
    let made = make(&env).map_err(said).unwrap();
    let id = made.meta.identity;
    assert_eq!(code(&open_read_only(&env)), Some("55006"));
    drop(made);
    let path = format!("{dir}/{PAGE_FILE}");
    let bytes = std::fs::read(&path).unwrap();
    let one = open_read_only(&env).unwrap();
    let two = open_read_only(&env).unwrap();
    assert_eq!(chosen(&two), (1, Some(0)));
    assert_eq!(code(&open_read_write(&env)), Some("55006"));
    drop((one, two));
    assert!(std::fs::read(&path).unwrap() == bytes);
    // Without meta 1 this is a store whose creation was cut after the rename.
    let mut cut = bytes;
    for at in &PLACES[2..] {
        cut[*at as usize..][..4096].fill(0);
    }
    std::fs::write(&path, &cut).unwrap();
    let open = open_read_write(&env).unwrap();
    assert_eq!(chosen(&open.header), (0, None));
    let from = open.header.selection.newest.clone();
    let fenced = open.begin_writes(&env, &from).unwrap();
    assert_eq!(code(&open_read_only(&env)), Some("55006"));
    let wal = WalDir::of(&id).path();
    assert_eq!(env.list_dir("").unwrap(), [CREATION_LOCK, PAGE_FILE, &wal]);
    drop(fenced);
    assert!(std::fs::read(&path).unwrap() == cut);
    // The creation lock is held by another.
    let held = env.open(CREATION_LOCK, OpenMode::ReadWrite).unwrap();
    held.lock_exclusive().unwrap();
    let open = open_read_write(&env).unwrap();
    assert_eq!(code(&open.begin_writes(&env, &from)), Some("55006"));
    assert!(std::fs::read(&path).unwrap() == cut);
    std::fs::remove_dir_all(&dir).unwrap();
}
