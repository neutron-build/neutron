//! Card A-7d-E on real files: a process that opens, commits and checkpoints over
//! `StdEnv` is killed by SIGKILL again and again, and the next one must give back
//! every commit it acked; and how long an open takes (`time_an_open`, by hand).
//!
//! What commit `ts` writes follows from `ts` and the commits before it, so the
//! parent, the killed child and the next one know the same history.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod ckpt_support;
mod open_support;
mod recover_support;

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ckpt_support::disk::Files;
use ckpt_support::{in_parallel, judge};
use nucleus_env::StdEnv;
use nucleus_store::btree::TreeKind;
use nucleus_store::ckpt::{CreateOptions, PAGE_FILE, create};
use nucleus_store::recover::header::open_read_write;
use nucleus_store::recover::open::{OpenOptions, Store, open};
use nucleus_store::recover::scan::pass1;
use nucleus_store::sync::StdPrimitives;
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId};
use open_support::{Act, FANOUT, History, Past, Session, Shape, draw, image, model, same};
use open_support::{new_store, options};
use recover_support::Rng;

const SHAPE: Shape = Shape {
    seg: 16384,
    users: 60,
    writes: 6,
    prune: false,
};

/// The first `n` commits of every run.
fn script(n: u64) -> History {
    let (mut all, mut trees) = (History::new(), Vec::new());
    for ts in 1..=n {
        let acts = draw(SHAPE, trees.clone(), &mut Rng(ts), ts);
        trees.extend(acts.iter().filter_map(|a| match a {
            Act::Make(id) => Some(*id),
            _ => None,
        }));
        all.push(Arc::new(acts));
    }
    all
}

fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "\n{line}").unwrap();
    out.flush().unwrap();
}

/// The child: opens the store in `OPEN_DIR`, checks it, and commits until it is
/// killed or its input ends.
#[test]
fn child() {
    let Ok(dir) = std::env::var("OPEN_DIR") else {
        return;
    };
    let env = Arc::new(StdEnv::new(&dir).unwrap());
    let history = script(LAST);
    let past = Past {
        history: history.clone(),
        ..Past::default()
    };
    say("START");
    let s = Arc::new(Session::open(&env, SHAPE, &options(SHAPE.seg), &past).unwrap());
    let r = &s.store.report;
    say(&format!("OPEN {} {}", r.frontier, r.replayed.commits));
    s.judge(&past, true).unwrap();
    let ends = std::thread::spawn(|| std::io::stdin().read_to_end(&mut Vec::new()));
    for (ts, acts) in history.iter().enumerate().skip(r.frontier as usize) {
        if ends.is_finished() {
            break;
        }
        let on = !ts.is_multiple_of(3);
        let mode = [CommitMode::Off, CommitMode::On][usize::from(on)];
        s.commit(acts.to_vec(), Some(mode)).unwrap();
        say(&format!("ACK {}", ts + 1));
        s.apply(ts.is_multiple_of(7)).unwrap();
        if ts % 15 == 14 {
            s.checkpoint(|s, _| s.apply(false).map(drop)).unwrap();
        }
    }
    let end = s.store.checkpointer.side().writer().position().unwrap();
    let (_, closed) = s.close();
    // Only a WAL that ends with its segment can have no place for a `Close`.
    let there = closed.unwrap().is_some_and(|at| at == end);
    assert!(there || end.is_multiple_of(SHAPE.seg.into()), "{end}");
    say(&format!("CLOSED {end}"));
}

/// More commits than a run makes.
const LAST: u64 = 4000;

fn read_dir(dir: &Path) -> Files {
    let mut out = Files::new();
    for e in std::fs::read_dir(dir).unwrap() {
        let e = e.unwrap();
        let name = e.file_name().into_string().unwrap();
        if !e.path().is_dir() {
            out.insert(name, std::fs::read(e.path()).unwrap());
            continue;
        }
        for (f, bytes) in read_dir(&e.path()) {
            out.insert(format!("{name}/{f}"), bytes);
        }
    }
    out
}

fn write_dir(dir: &Path, files: &Files) {
    for (name, bytes) in files {
        let path = dir.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
}

fn spawn(dir: &Path) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["child", "--exact", "--nocapture"])
        .env("OPEN_DIR", dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

fn scratch(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("nv3-a7de-{name}-{}", std::process::id()))
}

/// Real files, a real `flock` and SIGKILL at any moment, that of the open among
/// them. The page cache outlives the process, so every ack counts, that of a
/// commit that is not synced too.
#[test]
fn killed_processes() {
    let root = scratch("kill");
    let files = new_store(SHAPE.seg);
    let end = Instant::now() + Duration::from_secs(25);
    let history = script(LAST);
    let got = in_parallel(4, |lane| {
        let (mut rng, mut n) = (Rng(lane as u64 + 40), [0u64; 6]);
        while Instant::now() < end {
            let dir = root.join(format!("{lane}-{}", n[0]));
            write_dir(&dir, &files);
            n[0] += 1;
            let mut acked = 0;
            for _ in 0..12 {
                let mut child = spawn(&dir);
                let lines = BufReader::new(child.stdout.take().unwrap()).lines();
                let mut lines = lines.map_while(Result::ok);
                assert!(lines.any(|l| l == "START"));
                // Three in four are killed, one of them in its open.
                let kill = rng.below(4) > 0;
                if !rng.one_in(3) {
                    let open = lines.find(|l| l.starts_with("OPEN")).unwrap_or_default();
                    let (_, nums) = open.split_once(' ').expect("no open");
                    let (c, replayed) = nums.split_once(' ').unwrap();
                    let (c, replayed): (u64, u64) = (c.parse().unwrap(), replayed.parse().unwrap());
                    assert!(c >= acked, "acked {acked}, recovered {c}");
                    n[4] += replayed;
                    n[1] += 1;
                    let env = StdEnv::new(&dir).unwrap();
                    let Err(e) = open_read_write(&env) else {
                        panic!("two owners");
                    };
                    assert_eq!(e.sqlstate().code(), "55006");
                }
                std::thread::sleep(Duration::from_micros(rng.below(60_000)));
                if kill {
                    child.kill().unwrap();
                    n[2] += 1;
                } else {
                    drop(child.stdin.take());
                }
                let mut closed = None;
                for l in lines {
                    if let Some(at) = l.strip_prefix("CLOSED ") {
                        closed = at.parse::<u64>().ok();
                    }
                    if let Some(ts) = l.strip_prefix("ACK ") {
                        acked = acked.max(ts.parse().unwrap());
                    }
                }
                let status = child.wait().unwrap();
                let mut err = String::new();
                child
                    .stderr
                    .take()
                    .unwrap()
                    .read_to_string(&mut err)
                    .unwrap();
                assert!(kill || status.success(), "{err}");
                assert!(kill || closed.is_some(), "no Close");
                assert!(!err.contains("panicked"), "{err}");
                n[3] += u64::from(!kill);
                // The newest image as it lies there, by its bytes.
                let now = read_dir(&dir);
                let (m, _) = judge::select(&now).unwrap();
                let i = image(&now, &m, FANOUT).unwrap();
                let c = judge::commits(&now, &m).unwrap();
                let c = c.last().copied().unwrap_or(m.t).max(m.t);
                assert!(c >= acked, "acked {acked}, the files give {c}");
                if m.t == m.ts_ckpt_hi {
                    let want = model(&history[..m.t as usize]);
                    same(&i.trees, &want, 0, m.t).unwrap();
                    n[5] += 1;
                }
            }
            std::fs::remove_dir_all(&dir).unwrap();
        }
        n
    });
    std::fs::remove_dir_all(&root).unwrap();
    let sum = |i: usize| got.iter().map(|n| n[i]).sum::<u64>();
    println!(
        "processes: {} stores, {} opens seen, {} killed, {} closed, {} commits replayed, {} images \
         read whole",
        sum(0),
        sum(1),
        sum(2),
        sum(3),
        sum(4),
        sum(5)
    );
    assert!(sum(2) > 20 && sum(4) > 20);
}

// --------------------------------------------------------------- how long

type Real = Store<StdEnv, StdPrimitives>;

/// Opens the store in `dir` with a pool of `mib` MiB; how long it took.
fn timed(dir: &Path, seg: u32, mib: u32) -> (Real, Duration) {
    let env = Arc::new(StdEnv::new(dir).unwrap());
    let opts = OpenOptions {
        frames: mib * 128,
        callers: 1,
        recovery_bytes: 64 << 20,
        table_bytes: 1 << 20,
        wal_buffer: u64::from(seg / 4 + 57),
    };
    let t = Instant::now();
    let s = open(&env, &opts, |c| Arc::new(move || Ok(c))).unwrap();
    (s, t.elapsed())
}

/// How long an open takes, with nothing to replay and with a tail of 64 MiB.
#[test]
#[ignore = "a measurement: run it with --release"]
fn time_an_open() {
    let mib = std::env::var("OPEN_MIB").map_or(64, |v| v.parse::<u64>().unwrap());
    for (what, value, order, pool, seg) in [
        ("100 B, random", 100, false, 256, 8 << 20),
        ("100 B, random, small pool", 100, false, 16, 8 << 20),
        ("100 B, ascending", 100, true, 256, 8 << 20),
        ("1000 B, random", 1000, false, 256, 8 << 20),
        ("100 B, random, 64 MiB segment", 100, false, 256, 64 << 20),
    ] {
        let dir = scratch("time");
        std::fs::create_dir_all(&dir).unwrap();
        let opts = CreateOptions {
            page_size: 8192,
            wal_seg_size: seg,
            frames: 4096,
            callers: 1,
        };
        let made = create::<_, StdPrimitives>(&StdEnv::new(&dir).unwrap(), &opts).unwrap();
        drop(made);
        let (s, new) = timed(&dir, seg, pool);
        let wal = s.checkpointer.side();
        let (mut rng, mut ts, mut from) = (Rng(9), 0, None);
        let make = Op::CreateTree {
            tree_id: 1,
            kind: TreeKind::Relation as u8,
        };
        let mut ops = vec![make];
        let bytes = vec![5u8; value];
        loop {
            let keys: Vec<_> = (0..10u64)
                .map(|i| if order { ts * 10 + i } else { rng.next() }.to_be_bytes())
                .collect();
            ops.extend(keys.iter().map(|key| Op::Put {
                tree_id: 1,
                key,
                key_changed: false,
                value: &bytes,
                before: None,
            }));
            ts += 1;
            let txn = TxnId {
                boot: s.report.boot,
                n: ts,
            };
            let body = Body::Commit { commit_ts: 1, ops };
            let room = wal.admit(&Record { txn, body }).unwrap();
            let (at, ..) = wal.append_commit(room, (), |()| Ok(ts)).unwrap();
            let from = *from.get_or_insert(at.lsn);
            let full = at.end - from >= mib << 20;
            if full || ts.is_multiple_of(500) {
                let mode = [CommitMode::Off, CommitMode::On][usize::from(full)];
                wal.commit(at.end, mode).unwrap();
            }
            if full {
                break;
            }
            ops = Vec::new();
        }
        drop(s);
        // Pass 1 alone, over the same tail.
        let env = StdEnv::new(&dir).unwrap();
        let h = open_read_write(&env).unwrap();
        let t = Instant::now();
        let p = pass1(&env, &h.header.selection.newest, &[], 64 << 20).unwrap();
        let first = t.elapsed();
        assert_eq!(p.frontier(), ts);
        drop((h, env));
        let (s, full) = timed(&dir, seg, pool);
        let r = s.report.replayed;
        assert_eq!((r.commits, r.writes), (ts, ts * 10));
        drop(s);
        let (s, empty) = timed(&dir, seg, pool);
        assert_eq!(s.report.records, 0);
        drop(s);
        let len = std::fs::metadata(dir.join(PAGE_FILE)).unwrap().len();
        println!(
            "{what}: pool {pool} MiB, {ts} commits, {} puts, file {} MiB: new store {new:.1?}, \
             full tail {full:.1?} (pass 1 alone {first:.1?}), empty tail {empty:.1?}",
            ts * 10,
            len >> 20
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
