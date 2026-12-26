//! Card A-6c's writer on MemEnv, one thread: a test places one step inside
//! another through `HookEnv::during`, so every interleaving is exact.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(dead_code)]

mod wal_common;

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use nucleus_env::{Env, File, MemEnv, OpenMode};
use nucleus_store::store::StoreError;
use nucleus_store::wal::append::{Appended, Resume};
use nucleus_store::wal::segment::{WalDir, create_wal};
use nucleus_store::wal::walk::WalkEnd;
use nucleus_store::wal::writer::{CommitMode, OpenChunk, Writer};
use nucleus_store::wal::{Body, Op, Record, TxnId};
use wal_common::*;

type Hook = HookEnv<MemEnv>;
type W = Arc<Writer<Arc<Hook>>>;

const FRESH: Resume = Resume {
    append_pos: 0,
    prev_lsn: u64::MAX,
    prev_crc: 0,
    durable_end: 0,
};

fn env() -> Arc<Hook> {
    let env = HookEnv::new(MemEnv::new(43));
    create_wal(&env, WalDir::PLAIN, S).expect("create_wal");
    env.forget();
    Arc::new(env)
}

fn writer(env: &Arc<Hook>, at: Resume, w_buf: u64) -> W {
    Arc::new(Writer::new(Arc::clone(env), WalDir::PLAIN, S, 1, at, 100, w_buf).expect("new"))
}

/// Appends the `n`-th commit, `len` bytes long, at ts `100 + n`.
fn put_commit(w: &W, n: u64, len: u64) -> Appended {
    let p = ddl_payload(len, n);
    let (a, ts) = w
        .append_commit(&commit(1, n, 1, &p), || Ok(100 + n))
        .expect("append");
    assert_eq!(ts, 100 + n);
    a
}

fn body(n: u64, body: Body<'static>) -> Record<'static> {
    Record {
        txn: TxnId { boot: 1, n },
        body,
    }
}

fn chunk(n: u64, seq: u32) -> Record<'static> {
    body(
        n,
        Body::Chunk {
            seq,
            ops: vec![Op::Ddl { bytes: &[7; 100] }],
        },
    )
}

fn marker(n: u64) -> Record<'static> {
    body(
        n,
        Body::CommitMarker {
            commit_ts: 1,
            nchunks: 1,
        },
    )
}

/// Where a walk from 0 stops, and the commit timestamps it saw.
fn stream(env: &Hook) -> (u64, Vec<u64>) {
    let (walk, seen) = collect(&env.clone(), &start0()).expect("walk");
    assert!(matches!(walk.end, WalkEnd::Stop { .. }), "{:?}", walk.end);
    let ts = seen.iter().map(|s| s.commit_ts).filter(|t| *t > 0);
    (walk.valid_end().expect("a stop"), ts.collect())
}

fn syncs(env: &Hook) -> Vec<String> {
    let log = env.log().into_iter();
    log.filter(|c| c.op == "sync_data")
        .map(|c| c.path)
        .collect()
}

fn is_invalid<T>(r: Result<T, StoreError>) -> bool {
    matches!(r, Err(StoreError::Invalid(_)))
}

/// Batch 2 is written, and synced as far as a sync may go, inside batch 1's
/// write (§12.4: "advances neither past the earlier one").
#[test]
fn wal_frontiers_are_prefixes() {
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    let a0 = put_commit(&w, 1, 100);
    assert!(w.write_ready().unwrap());
    let a1 = put_commit(&w, 2, 100);
    let a2 = put_commit(&w, 3, 200);
    let (w2, e2) = (Arc::clone(&w), Arc::clone(&e));
    e.during("write_at", &seg_name(0), a1.lsn, move || {
        assert!(w2.write_ready().unwrap(), "batch 2 is claimable");
        assert!(!w2.write_ready().unwrap(), "nothing else is");
        assert_eq!(w2.frontiers().unwrap(), (a0.end, 0));
        assert!(w2.sync_ready().unwrap(), "batch 0 can be synced");
        assert!(!w2.sync_ready().unwrap(), "and nothing past it");
        assert_eq!(w2.frontiers().unwrap(), (a0.end, a0.end));
        // A crash here keeps batch 2's bytes and loses the record.
        assert_eq!(stream(&e2), (a0.end, vec![101]));
    });
    assert!(w.write_ready().unwrap());
    assert_eq!(w.frontiers().unwrap(), (a2.end, a0.end), "batch 1's ack");
    w.commit(a2.end, CommitMode::On).unwrap();
    assert_eq!(w.frontiers().unwrap(), (a2.end, a2.end));
    assert_eq!(stream(&e), (a2.end, vec![101, 102, 103]));
}

/// Every record says how far the log was durable when it was reserved (§12.2,
/// I-WAL-WITNESS; card A-7d-W1): neither how far it was written, nor where it is.
/// STAMP-ABOVE-DURABLE and STAMP-HOP-UNSTAMPED fail it.
#[test]
fn wal_stamps_name_durable_end() {
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    let mut want = vec![(put_commit(&w, 1, 100).lsn, 0)];
    want.push((put_commit(&w, 2, 100).lsn, 0));
    let durable = 200;
    w.commit(durable, CommitMode::On).unwrap();
    // Right after a sync, and behind a batch that is only reserved.
    want.push((put_commit(&w, 3, 100).lsn, durable));
    want.push((put_commit(&w, 4, 100).lsn, durable));
    // Behind one that is written and not synced.
    w.commit(400, CommitMode::Off).unwrap();
    assert_eq!(w.frontiers().unwrap(), (400, durable));
    want.push((put_commit(&w, 5, 200).lsn, durable));
    want.push((put_commit(&w, 6, 200).lsn, durable));
    // Both records of a hop.
    let hop = put_commit(&w, 7, 256);
    want.extend([(hop.segment_end.unwrap().0, durable), (hop.lsn, durable)]);
    w.commit(hop.end, CommitMode::On).unwrap();
    assert_eq!(want.last(), Some(&(1024, durable)));
    // After the hop's sync.
    want.push((put_commit(&w, 8, 100).lsn, hop.end));
    w.commit(w.position().unwrap(), CommitMode::On).unwrap();
    for (lsn, durable) in want {
        let file = e.open(&seg_name(seg_of(lsn)), OpenMode::Read).unwrap();
        let mut header = [0; HEADER];
        file.read_at(lsn % S, &mut header).unwrap();
        assert_eq!(stamp_of(&header), (lsn, Some(lsn - durable)));
    }
}

/// A sync covers what was written when it started, and one runs at a time.
#[test]
fn wal_sync_counts_its_start() {
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    let a0 = put_commit(&w, 1, 100);
    assert!(w.write_ready().unwrap());
    let a1 = put_commit(&w, 2, 100);
    let w2 = Arc::clone(&w);
    e.during("sync_data", &seg_name(0), 0, move || {
        w2.commit(a1.end, CommitMode::Off).unwrap();
        assert!(!w2.sync_ready().unwrap(), "a sync is running");
    });
    assert!(w.sync_ready().unwrap());
    assert_eq!(w.frontiers().unwrap(), (a1.end, a0.end));
    assert!(w.sync_ready().unwrap());
    assert_eq!(w.frontiers().unwrap(), (a1.end, a1.end));
    assert_eq!(syncs(&e).len(), 2);
}

/// After recovery (§12.4): `durable_end` starts below, and the first sync
/// covers segments this boot never wrote.
#[test]
fn wal_sync_covers_earlier_boots() {
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    for (i, p) in fixture_f()[..11].iter().enumerate() {
        put_commit(&w, i as u64 + 1, p.len);
    }
    w.commit(2304, CommitMode::Off).unwrap();
    let (walk, _) = collect(&*e, &start0()).unwrap();
    let head = walk.chain_head(&start0());
    drop(w);
    e.forget();
    let at = Resume {
        append_pos: 2304,
        prev_lsn: head.0,
        prev_crc: head.1,
        durable_end: 0,
    };
    let w = writer(&e, at, u64::MAX);
    assert_eq!(w.frontiers().unwrap(), (2304, 0));
    assert!(e.log().is_empty(), "new does no I/O");
    let a = put_commit(&w, 12, 100);
    w.commit(a.end, CommitMode::On).unwrap();
    assert_eq!(syncs(&e), [seg_name(0), seg_name(1024), seg_name(2048)]);
    assert_eq!(w.frontiers().unwrap(), (a.end, a.end));
    assert_eq!(stream(&e).0, a.end);
}

/// `off` acks at `written_end` with no sync, `on` at `durable_end`, and one
/// sync acks every commit written before it.
#[test]
fn wal_commit_modes() {
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    let a = put_commit(&w, 1, 100);
    let b = put_commit(&w, 2, 100);
    assert!(e.log().is_empty(), "a reservation does no I/O");
    w.commit(b.end, CommitMode::Off).unwrap();
    assert_eq!((w.frontiers().unwrap(), syncs(&e).len()), ((b.end, 0), 0));
    w.commit(a.end, CommitMode::On).unwrap();
    assert_eq!(w.frontiers().unwrap(), (b.end, b.end));
    e.forget();
    w.commit(b.end, CommitMode::On).unwrap();
    assert!(e.log().is_empty(), "group commit: b's ack costs nothing");
    assert!(is_invalid(w.commit(b.end + 1, CommitMode::On)));
    assert!(is_invalid(w.commit(b.end + 1, CommitMode::Off)));
    // The segment is made usable once in this boot, a sync or not between.
    let c = put_commit(&w, 3, 100);
    e.forget();
    w.commit(c.end, CommitMode::Off).unwrap();
    assert_eq!(e.ops(), [("write_at", seg_name(0))]);
}

/// Every way the writer stops: the error is stored, returned by every later
/// call, moves no frontier and is followed by no `Env` call.
#[test]
fn wal_writer_errors() {
    let seg1 = seg_name(1024);
    let cases = [
        ("write_at", seg_name(0), 100),
        ("sync_data", seg_name(0), 0),
        ("open", seg1.clone(), CREATE),
        ("set_len", seg1.clone(), 0),
        ("sync_all", seg1.clone(), 0),
        ("write_at", seg1, 0),
    ];
    for (op, path, at) in cases {
        let e = env();
        let w = writer(&e, FRESH, u64::MAX);
        let mut end = put_commit(&w, 1, 100).end;
        w.commit(end, CommitMode::On).unwrap();
        for n in 2..=6 {
            end = put_commit(&w, n, 200).end;
        }
        e.arm(Arm::once(op, &path, at, io_error(op, &path)));
        let err = w
            .commit(end, CommitMode::On)
            .expect_err("stops")
            .to_string();
        assert!(err.contains("injected"), "{err}");
        let (written, durable) = w.frontiers().unwrap();
        assert_eq!(durable, 100, "{op} {path}");
        assert!(stream(&e).0 >= written);
        e.forget();
        let p = ddl_payload(100, 9);
        let mut drawn = false;
        let r = w.append_commit(&commit(1, 9, 1, &p), || {
            drawn = true;
            Ok(200)
        });
        assert_eq!(r.expect_err("append").to_string(), err);
        assert!(!drawn, "no ts is drawn once the writer has stopped");
        assert_eq!(
            w.append_chunk(&chunk(9, 0)).expect_err("chunk").to_string(),
            err
        );
        // Also when no flight is left to claim, as after the failed sync.
        for _ in 0..8 {
            assert_eq!(w.write_ready().expect_err("write").to_string(), err);
        }
        assert_eq!(w.sync_ready().expect_err("sync").to_string(), err);
        // A frontier already reached is refused too (§9.2 item 2).
        assert_eq!(
            w.commit(50, CommitMode::On)
                .expect_err("commit")
                .to_string(),
            err
        );
        assert!(e.log().is_empty(), "{op} {path}: {:?}", e.log());
        assert_eq!(w.frontiers().unwrap(), (written, durable));
    }
}

/// A panic inside a claimed write or sync stops the writer: nobody else can
/// finish what it claimed.
#[test]
fn wal_writer_abandoned() {
    for op in ["write_at", "sync_data"] {
        let e = env();
        let w = writer(&e, FRESH, u64::MAX);
        let a = put_commit(&w, 1, 100);
        e.during(op, &seg_name(0), 0, || panic!("the test's"));
        let r = catch_unwind(AssertUnwindSafe(|| w.commit(a.end, CommitMode::On)));
        assert!(r.is_err());
        e.forget();
        let r = w.commit(a.end, CommitMode::On);
        assert!(matches!(r, Err(StoreError::Internal(_))), "{op}: {r:?}");
        assert!(e.log().is_empty());
    }
}

/// `W_buf` (R-1-memory §5): an appender over the bound writes what is
/// reserved before it, and a refused append gives its room back.
#[test]
fn wal_buffer_bound() {
    let e = env();
    let least = S / 4 + 57;
    assert!(is_invalid(Writer::<_>::new(
        Arc::clone(&e),
        WalDir::PLAIN,
        S,
        1,
        FRESH,
        0,
        least - 1
    )));
    let w = writer(&e, FRESH, least);
    // 99 + 57 bytes twice is 312, at the bound's 313.
    put_commit(&w, 1, 99);
    put_commit(&w, 2, 99);
    assert!(e.log().is_empty());
    let c = put_commit(&w, 3, 256);
    assert_eq!(w.frontiers().unwrap(), (198, 0), "both writes made room");
    w.commit(c.end, CommitMode::Off).unwrap();
    e.forget();
    // Refusals, each with the whole buffer in its hands.
    let p = ddl_payload(256, 9);
    for ts in [0, u64::MAX, 103, 102] {
        assert!(is_invalid(w.append_commit(&commit(1, 9, 1, &p), || Ok(ts))));
    }
    assert!(is_invalid(w.append_commit(&marker(9), || Ok(200))));
    let before = w.snapshot().unwrap();
    assert_eq!((before.position, before.ts_hi), (c.end, 103));
    put_commit(&w, 4, 256);
    assert!(
        e.log().is_empty(),
        "the refusals held no room: {:?}",
        e.log()
    );
    // 100 bytes held and 200 more are under 313, 57 for a hop are not: this
    // append, which does hop, writes the first.
    w.commit(w.position().unwrap(), CommitMode::Off).unwrap();
    let held = put_commit(&w, 5, 100);
    e.forget();
    assert_eq!(put_commit(&w, 6, 200).lsn, S);
    assert_eq!(e.ops(), [("write_at", seg_name(0))]);
    assert_eq!(w.frontiers().unwrap().0, held.end);
}

/// A hop charges the buffer its `SegmentEnd`'s 57 bytes, never the gap it
/// leaves in the LSNs: a charge of the gap is given back out of others' room.
#[test]
fn wal_buffer_hop() {
    let e = env();
    let w = writer(&e, FRESH, 600);
    for n in 1..=4 {
        put_commit(&w, n, 200);
    }
    w.commit(800, CommitMode::Off).unwrap();
    // Hops at 800, 167 bytes of gap behind the SegmentEnd: 313 bytes held.
    assert_eq!(put_commit(&w, 5, 256).lsn, S);
    put_commit(&w, 6, 200);
    assert!(w.write_ready().unwrap());
    put_commit(&w, 7, 256);
    e.forget();
    // 456 bytes are held; 313 more pass 600, so this append writes one.
    put_commit(&w, 8, 256);
    assert_eq!(e.log().len(), 1, "{:?}", e.log());
    assert_eq!(w.frontiers().unwrap().0, S + 456);
}

/// Misuse is refused before a ts is drawn or anything is reserved.
#[test]
fn wal_append_refusals() {
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    let no_ts = || -> Result<u64, StoreError> { panic!("no ts is drawn") };
    let (p, long) = (ddl_payload(100, 1), ddl_payload(257, 1));
    assert!(is_invalid(w.append_commit(&commit(2, 1, 1, &p), no_ts)));
    assert!(is_invalid(w.append_commit(&commit(1, 1, 1, &long), no_ts)));
    assert!(is_invalid(w.append_commit(&chunk(1, 0), no_ts)));
    assert!(is_invalid(
        w.append_commit(&body(0, Body::SegmentEnd), no_ts)
    ));
    assert!(is_invalid(w.append_commit(&body(0, Body::Close), no_ts)));
    assert!(is_invalid(w.append_chunk(&body(0, Body::Close))));
    assert!(is_invalid(w.append_chunk(&commit(1, 1, 5, &p))));
    assert!(is_invalid(w.append_chunk(&marker(1))));
    // A ts at the frontier this boot started from.
    assert!(is_invalid(
        w.append_commit(&commit(1, 1, 1, &p), || Ok(100))
    ));
    let s = w.snapshot().unwrap();
    assert_eq!((s.position, s.ts_hi), (0, 100));
    assert_eq!(put_commit(&w, 1, 100).lsn, 0);
}

/// The open-chunk set (§12.6): the entry that reserves a first `Chunk` adds
/// its transaction, the marker's records its ts.
#[test]
fn wal_open_chunk_set() {
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    put_commit(&w, 1, 100);
    let c7 = w.append_chunk(&chunk(7, 0)).unwrap();
    let c8 = w.append_chunk(&chunk(8, 0)).unwrap();
    w.append_chunk(&chunk(7, 1)).unwrap();
    let (m, ts) = w.append_commit(&marker(7), || Ok(141)).unwrap();
    assert_eq!(ts, 141);
    let want = |first_lsn, marker_ts| OpenChunk {
        first_lsn,
        marker_ts,
    };
    let s = w.snapshot().unwrap();
    assert_eq!(
        s.open,
        BTreeMap::from([(7, want(c7.lsn, Some(141))), (8, want(c8.lsn, None))])
    );
    assert_eq!((s.position, s.head, s.ts_hi), (m.end, (m.lsn, m.crc), 141));
    assert!(is_invalid(w.append_chunk(&chunk(7, 2))), "after its marker");
    assert!(is_invalid(w.append_commit(&marker(7), || Ok(150))), "twice");
    assert!(
        is_invalid(w.append_commit(&marker(9), || Ok(150))),
        "no chunk"
    );
    assert_eq!(w.snapshot().unwrap(), s, "a refusal changes nothing");
    w.commit(m.end, CommitMode::On).unwrap();
    assert_eq!(stream(&e), (m.end, vec![101, 141]));
}

/// A segment's making fails inside a sync of an earlier boot's bytes in it.
/// The sync's own `sync_data` then succeeds, perhaps over what the making's
/// `sync_all` lost: it witnesses nothing, and `durable_end` stays.
#[test]
fn wal_sync_ends_after_failed_making() {
    let file = seg_name(0);
    for (op, path, panics) in [
        ("sync_all", file.as_str(), false),
        ("sync_dir", "wal", false),
        ("sync_all", file.as_str(), true),
    ] {
        let e = env();
        let w = writer(&e, FRESH, u64::MAX);
        let a = put_commit(&w, 1, 200);
        w.commit(a.end, CommitMode::Off).unwrap();
        drop(w);
        let at = Resume {
            append_pos: a.end,
            prev_lsn: a.lsn,
            prev_crc: a.crc,
            durable_end: 0,
        };
        let w = writer(&e, at, u64::MAX);
        put_commit(&w, 2, 100);
        if panics {
            e.during(op, path, 0, || panic!("the test's"));
        } else {
            e.arm(Arm::once(op, path, 0, io_error(op, path)));
        }
        let w2 = Arc::clone(&w);
        e.during("sync_data", &file, 0, move || {
            let r = catch_unwind(AssertUnwindSafe(|| w2.write_ready()));
            assert!(!matches!(r, Ok(Ok(_))), "the making fails");
        });
        let r = w.sync_ready().expect_err("the sync proves nothing");
        assert_eq!(r.to_string().contains("injected"), !panics, "{r}");
        assert_eq!(w.frontiers().unwrap(), (a.end, 0), "{op}");
        assert!(w.commit(a.end, CommitMode::On).is_err());
        assert_eq!(syncs(&e).len(), 1, "no sync is tried again");
    }
}

/// The stop is looked at before each of a flight's writes and each of a
/// sync's segments, and the first one stays.
#[test]
fn wal_stop_between_steps() {
    // A sync fails inside the write of a hop's SegmentEnd: the record behind
    // it is not written, nor its segment made.
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    for n in 1..=4 {
        put_commit(&w, n, 200);
    }
    w.commit(800, CommitMode::Off).unwrap();
    assert_eq!(put_commit(&w, 5, 256).lsn, S);
    e.forget();
    e.arm(Arm::once(
        "sync_data",
        &seg_name(0),
        0,
        io_error("sync_data", "first"),
    ));
    let w2 = Arc::clone(&w);
    e.during("write_at", &seg_name(0), 800, move || {
        assert!(w2.sync_ready().is_err());
    });
    let first = w.write_ready().expect_err("stopped").to_string();
    assert!(first.contains("first"), "{first}");
    assert_eq!(
        e.ops(),
        [("write_at", seg_name(0)), ("sync_data", seg_name(0))]
    );
    assert_eq!(w.frontiers().unwrap(), (800, 0));

    // A write fails inside the sync of the first of two segments: the second
    // is not synced.
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    for n in 1..=5 {
        put_commit(&w, n, 200);
    }
    let end = put_commit(&w, 6, 200).end;
    w.commit(end, CommitMode::Off).unwrap();
    put_commit(&w, 7, 100);
    e.forget();
    e.arm(Arm::once(
        "write_at",
        &seg_name(S),
        0,
        io_error("write_at", "first"),
    ));
    // The sync's own error comes second, and does not replace the stop.
    let w2 = Arc::clone(&w);
    e.during("sync_data", &seg_name(0), 0, move || {
        assert!(w2.write_ready().is_err());
    });
    assert!(w.sync_ready().is_err());
    assert_eq!(syncs(&e), [seg_name(0)]);
    assert_eq!(w.frontiers().unwrap(), (end, 0));

    // Two errors: the write's comes after the sync's.
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    let a = put_commit(&w, 1, 100);
    w.commit(a.end, CommitMode::Off).unwrap();
    put_commit(&w, 2, 100);
    for op in ["sync_data", "write_at"] {
        e.arm(Arm::once(op, &seg_name(0), 0, io_error(op, op)));
    }
    let w2 = Arc::clone(&w);
    e.during("write_at", &seg_name(0), a.end, move || {
        assert!(w2.sync_ready().is_err());
    });
    let own = w.write_ready().expect_err("its own error").to_string();
    assert!(own.contains("write_at"), "{own}");
    let kept = w.commit(0, CommitMode::Off).expect_err("the stop");
    assert!(kept.to_string().contains("sync_data"), "{kept}");
}

/// A panic in `next_ts` poisons the commits and gives the room back: chunks
/// go on in all of the buffer.
#[test]
fn wal_next_ts_panics() {
    let e = env();
    let w = writer(&e, FRESH, 618);
    let p = ddl_payload(256, 1);
    let r = catch_unwind(AssertUnwindSafe(|| {
        w.append_commit(&commit(1, 1, 1, &p), || panic!("the test's"))
    }));
    assert!(r.is_err());
    let r = w.append_commit(&commit(1, 1, 1, &p), || Ok(200));
    assert!(matches!(r, Err(StoreError::Poisoned(_))), "{r:?}");
    assert!(matches!(w.snapshot(), Err(StoreError::Poisoned(_))));
    let long = || Body::Chunk {
        seq: 0,
        ops: vec![Op::Ddl { bytes: &[7; 190] }],
    };
    // 256 and 313 bytes are under 618; 313 more, never given back, are not.
    for n in 1..=2 {
        assert_eq!(w.append_chunk(&body(n, long())).unwrap().end, n * 256);
    }
    assert!(e.log().is_empty(), "no write made room: {:?}", e.log());
    w.commit(512, CommitMode::On).unwrap();
}

/// A held room (card T-0): it is for a commit alone and for its own writer; an append
/// that fails reserves nothing and gives it back.
#[test]
fn wal_room_refusals() {
    let e = env();
    let (w, other) = (writer(&e, FRESH, 313), writer(&e, FRESH, 313));
    assert!(is_invalid(w.admit(&chunk(1, 0))));
    let p = ddl_payload(256, 1);
    let rec = commit(1, 1, 1, &p);
    for _ in 0..2 {
        let no_ts = || panic!("a ts for another writer's room");
        let room = other.admit(&rec).unwrap();
        assert!(is_invalid(w.append_admitted(room, no_ts)));
        let room = w.admit(&rec).unwrap();
        let r = w.append_admitted(room, || Err(StoreError::Internal("x".into())));
        assert!(matches!(r, Err(StoreError::Internal(_))));
        assert!(is_invalid(
            w.append_admitted(w.admit(&rec).unwrap(), || Ok(100))
        ));
        let none = w.append_admitted(w.admit(&marker(9)).unwrap(), || Ok(200));
        assert!(is_invalid(none), "a marker of no chunk");
        assert_eq!(w.position().unwrap(), 0);
    }
    // The commit's ts is the one given, not the placeholder.
    let (done, ts) = w
        .append_admitted(w.admit(&rec).unwrap(), || Ok(101))
        .unwrap();
    assert_eq!((done.lsn, done.end, ts), (0, 256, 101));
    assert_eq!(w.snapshot().unwrap().ts_hi, 101);
}

/// A first `Chunk` that hops is a member from its own LSN, not from its
/// hop's `SegmentEnd` (§12.6).
#[test]
fn wal_first_chunk_hops() {
    let e = env();
    let w = writer(&e, FRESH, u64::MAX);
    for n in 1..=5 {
        put_commit(&w, n, 180);
    }
    let c = w.append_chunk(&chunk(7, 0)).unwrap();
    assert_eq!((c.lsn, c.segment_end.map(|s| s.0)), (S, Some(900)));
    assert_eq!(w.snapshot().unwrap().open[&7].first_lsn, S);
}
