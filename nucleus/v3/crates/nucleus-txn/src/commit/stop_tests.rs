//! Card B-1c-E: the wake-up race of a commit's two waits (S-STORE §9.2 items 3 and 4,
//! I-FAIL-STOP), and the unique entry on the apply (S-STORE §9.1, I-ENTRY-UNIQUE).
//!
//! A child of `commit::tests`, declared there with `#[path]` beside `poison_tests.rs`, whose
//! fixtures it shares; `commit.rs` itself is not touched.
//!
//! # The bare store
//!
//! A [`bare`] store is a pool, a WAL of small segments and the waits and timeline of a commit,
//! with no store opened: the harness's cheap form. An open costs about 25 ms under the model
//! checker, which 1,000 executions of a suite cannot pay; there the commit's two waits are made
//! by hand, as the commit path makes them, and the form through `Txn::commit` under the harness
//! is a test the suite ignores, run on the tip by hand.
#![allow(clippy::indexing_slicing)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use nucleus_env::{Env, MemEnv, OpenMode};
use nucleus_store::StoreError;
use nucleus_store::btree::{LiveTree, Rooted};
use nucleus_store::buf::{Pool, PoolConfig};
use nucleus_store::entry::{Tag, decode_key, encode_value, entry_key};
use nucleus_store::key::WalKey;
use nucleus_store::meta::{CHECKSUM_CRC32C, FORMAT_VERSION, Identity};
use nucleus_store::page::v_inline;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::{Primitives, yield_now};
use nucleus_store::wal::append::{Appended, Resume};
use nucleus_store::wal::segment::{WalDir, create_wal};
use nucleus_store::wal::store::{StoreWal, WalOptions};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId};
use nucleus_store_testkit::disk as kit;
use nucleus_store_testkit::{Bounds, Explore, Harness, Shuttle, census, check};

use super::super::{CommitError, Txns};
use super::poison_tests::{
    Acked, OwnerOnce, gated_under_harness, tick_model, tick_real, wal_under_harness,
};
use super::{
    Disk, Note, Std, base, begin_unlocked, entries, how, in_time, mem, opts, put, said, text,
    two_trees, within,
};
use crate::TxnError;
use crate::timeline::{Marks, Ticket, Timeline};
use crate::wait::tests::{PCT, run};
use crate::wait::{Session, Waits};
use crate::write_set::Change;

/// The harness's segment, and the least buffer for it (as `tests/timeline.rs`).
const SMALL: u32 = 1024;

const fn buffer(seg: u32) -> u64 {
    seg as u64 / 4 + 57
}

/// A test body's answer as a [`TxnError`], with the error's text printed first.
fn tell(e: impl std::fmt::Display) -> TxnError {
    said(e.to_string())
}

/// A pool, a WAL of small segments and the waits and timeline of a commit, with no store
/// opened: the harness's cheap form of a commit's waits.
struct Bare<P: Primitives> {
    env: Arc<Disk>,
    wal: StoreWal<Disk, P>,
    waits: Arc<Waits<Disk, P>>,
    timeline: Arc<Timeline<Disk, P>>,
    boot: u32,
}

fn bare<P: Primitives>() -> Result<Arc<Bare<P>>, String> {
    let env = Arc::new(kit::LogEnv::<Note>::new(None));
    let wal_key = WalKey::new([7; 16]);
    let dir = WalDir::of(&Identity {
        format_version: FORMAT_VERSION,
        page_size: 4096,
        checksum_alg: CHECKSUM_CRC32C,
        wal_seg_size: SMALL,
        creation_uuid: [7; 16],
        key_check: wal_key.check(),
        wal_key,
    });
    create_wal(&*env, dir, u64::from(SMALL)).map_err(text)?;
    let file = Arc::new(env.open("pages", OpenMode::CreateNew).map_err(text)?);
    let pool = Arc::new(
        Pool::new_with(
            file,
            PoolConfig {
                frames: 128,
                page_size: 4096,
                callers: 4,
            },
        )
        .map_err(text)?,
    );
    let wal = StoreWal::new(
        Arc::clone(&env),
        Arc::clone(&pool),
        &WalOptions {
            dir,
            seg_size: u64::from(SMALL),
            boot: 1,
            at: Resume {
                append_pos: 0,
                prev_lsn: u64::MAX,
                prev_crc: 0,
                durable_end: 0,
            },
            frontier: 0,
            w_buf: buffer(SMALL),
        },
        Arc::new(|| Ok(0)),
    )
    .map_err(text)?;
    let waits = Waits::new(Arc::clone(&env), Arc::clone(&pool), 4, 2).map_err(text)?;
    let marks: Arc<Marks<P>> = Marks::new();
    let _ = (marks.frontier())(0);
    let timeline = Timeline::new(Arc::clone(&waits), marks, 0).map_err(text)?;
    Ok(Arc::new(Bare {
        env,
        wal,
        waits,
        timeline,
        boot: 1,
    }))
}

impl<P: Primitives> Bare<P> {
    /// A session in a transaction.
    fn session(&self) -> Result<Session<Disk, P>, String> {
        let mut session = self.waits.session().map_err(text)?;
        session.begin().map_err(text)?;
        Ok(session)
    }

    /// A commit by hand over the bare WAL, as the commit path makes one from the room to the
    /// owner `Committed(ts)`: the ticket and the append.
    fn step(
        &self,
        session: &mut Session<Disk, P>,
        n: u64,
    ) -> Result<(Ticket<Disk, P>, Appended), String> {
        let rec = Record {
            txn: TxnId { boot: self.boot, n },
            body: Body::Commit {
                commit_ts: 1,
                ops: vec![Op::Ddl {
                    bytes: b"the bare store",
                }],
            },
        };
        let room = self.wal.admit(&rec).map_err(text)?;
        let section = self.timeline.section(()).map_err(text)?;
        let (done, _ts, section) = self
            .wal
            .append_commit(room, section, |s| s.next_ts())
            .map_err(text)?;
        let (ticket, ()) = section.committed(session.owner()).map_err(text)?;
        Ok((ticket, done))
    }
}

/// `t_poison_wakeup_race`'s scenario over a [`bare`] store: one commit (A) asleep for its
/// sync, one (B) for its visibility, while a third thread makes the mark and broadcasts
/// (`stop_with`). Both return with XX001. The sync A sleeps for is S's, held inside its call:
/// A's own record is not covered by it, so A waits for the next. B is done and higher than A,
/// so it sleeps for the prefix. The held sync is let go only after A and B have returned, so
/// that nothing but the broadcast ends their waits: the writer's own progress, when S's sync
/// ends, would wake A whatever the broadcast reached (S-STORE §9.2 items 3 and 4; mutants
/// POISON-WAITER-PARKED, POISON-LOST-WAKEUP).
fn wakeup_race<H: Harness + Primitives>() -> Result<(), String> {
    let b = bare::<H>()?;
    let (mut sa, mut sb, mut ss) = (b.session()?, b.session()?, b.session()?);
    let b_slot = sb.slot();
    let slept = b.waits.slept(b_slot);
    let (syncing, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let when = b.env.next("sync_data", 0);
    {
        let (inside, go) = (Arc::clone(&syncing), Arc::clone(&go));
        b.env.during(when, move || {
            inside.store(true, Ordering::SeqCst);
            while !go.load(Ordering::SeqCst) {
                yield_now::<H>();
            }
        });
    }
    let s = {
        let b = Arc::clone(&b);
        H::spawn(move || -> Result<Acked<H>, String> {
            let (ticket, done) = b.step(&mut ss, 1)?;
            let answer = b.wal.commit(done.end, CommitMode::On);
            Ok((ticket, answer))
        })
    };
    let a_owner: OwnerOnce<H> = Arc::default();
    let a = {
        let (b, a_owner, syncing) = (Arc::clone(&b), Arc::clone(&a_owner), Arc::clone(&syncing));
        H::spawn(move || -> Result<Acked<H>, String> {
            while !syncing.load(Ordering::SeqCst) {
                yield_now::<H>();
            }
            let (ticket, done) = b.step(&mut sa, 2)?;
            let _ = a_owner.set(Arc::clone(sa.owner()));
            let answer = b.wal.commit(done.end, CommitMode::On);
            Ok((ticket, answer))
        })
    };
    let b_answer = {
        let (b, a_owner) = (Arc::clone(&b), Arc::clone(&a_owner));
        H::spawn(move || -> Result<Result<(), TxnError>, String> {
            while a_owner.get().is_none_or(|o| o.commit_ts().is_none()) {
                yield_now::<H>();
            }
            let (ticket, _) = b.step(&mut sb, 3)?;
            let ts = ticket.ts();
            ticket.done(&mut sb).map_err(text)?;
            Ok(b.timeline.wait_visible(&mut sb, ts))
        })
    };
    while b.waits.slept(b_slot) == slept {
        yield_now::<H>();
    }
    for _ in 0..4 {
        yield_now::<H>();
    }
    // The third thread makes the mark and broadcasts.
    let third = {
        let waits = Arc::clone(&b.waits);
        H::spawn(move || -> Result<(), String> {
            waits.stop_with(&StoreError::Corrupt("the test's own".into()));
            Ok(())
        })
    };
    H::join(third).map_err(text)??;
    // A and B return by the broadcast alone: S's sync is held still, so nothing else moves the
    // WAL's queue or the prefix. Only then is it let go.
    let (a_ticket, a) = H::join(a).map_err(text)??;
    let b = H::join(b_answer).map_err(text)??;
    go.store(true, Ordering::SeqCst);
    let (s_ticket, s) = H::join(s).map_err(text)??;
    let stopped = |r: &Result<(), StoreError>| matches!(r, Err(StoreError::Stopped(c)) if *c == Sqlstate::DataCorrupted);
    if !stopped(&a) || !stopped(&s) {
        return Err(format!("A: {a:?}, S: {s:?}"));
    }
    if b != Err(TxnError::Stopped(Sqlstate::DataCorrupted)) {
        return Err(format!("B: {b:?}"));
    }
    drop((s_ticket, a_ticket));
    Ok(())
}

/// `t_poison_wakeup_race` over a real store, through `Txn::commit` (S-STORE §15 I-FAIL-STOP:
/// "under every schedule it returns the error"): S's sync is held inside its call; A, appended
/// once it is, sleeps for its own sync in `commit`; B, appended once A has its ts, commits `off`
/// and sleeps for its visibility; a third thread makes the mark and broadcasts. All three are
/// told unknown XX001.
fn wakeup_race_commit_path<H: Harness + Primitives>(tick: &impl Fn()) -> Result<(), String> {
    let env = Arc::new(kit::disk::<Note>(base()));
    let t = Arc::new(Txns::<Disk, H>::open(&env, &opts(), 8, 2).map_err(text)?);
    let (sa, sb, ss) = (
        t.session().map_err(text)?,
        t.session().map_err(text)?,
        t.session().map_err(text)?,
    );
    let b_slot = sb.slot();
    let slept = t.waits.slept(b_slot);
    let (syncing, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let when = env.next("sync_data", 0);
    {
        let (inside, go) = (Arc::clone(&syncing), Arc::clone(&go));
        env.during(when, move || {
            inside.store(true, Ordering::SeqCst);
            while !go.load(Ordering::SeqCst) {
                yield_now::<H>();
            }
        });
    }
    let s = {
        let t = Arc::clone(&t);
        let mut ss = ss;
        H::spawn(
            move || -> Result<Result<Option<u64>, CommitError>, String> {
                let txn = begin_unlocked(&t, &mut ss, 2).map_err(text)?;
                Ok(txn.commit_as(CommitMode::On))
            },
        )
    };
    let a_owner: OwnerOnce<H> = Arc::default();
    let a = {
        let (t, a_owner, syncing) = (Arc::clone(&t), Arc::clone(&a_owner), Arc::clone(&syncing));
        let mut sa = sa;
        H::spawn(
            move || -> Result<Result<Option<u64>, CommitError>, String> {
                while !syncing.load(Ordering::SeqCst) {
                    yield_now::<H>();
                }
                let txn = begin_unlocked(&t, &mut sa, 4).map_err(text)?;
                let _ = a_owner.set(Arc::clone(txn.session.owner()));
                Ok(txn.commit_as(CommitMode::On))
            },
        )
    };
    let b = {
        let (t, a_owner) = (Arc::clone(&t), Arc::clone(&a_owner));
        let mut sb = sb;
        H::spawn(
            move || -> Result<Result<Option<u64>, CommitError>, String> {
                while a_owner.get().is_none_or(|o| o.commit_ts().is_none()) {
                    yield_now::<H>();
                }
                let txn = begin_unlocked(&t, &mut sb, 6).map_err(text)?;
                Ok(txn.commit_as(CommitMode::Off))
            },
        )
    };
    while t.waits.slept(b_slot) == slept || !syncing.load(Ordering::SeqCst) {
        tick();
    }
    for _ in 0..8 {
        tick();
    }
    let third = {
        let waits = Arc::clone(&t.waits);
        H::spawn(move || -> Result<(), String> {
            waits.stop_with(&StoreError::Corrupt("the test's own".into()));
            Ok(())
        })
    };
    H::join(third).map_err(text)??;
    // A and B return by the broadcast alone, as in the bare store's form.
    let a = H::join(a).map_err(text)??;
    let b = H::join(b).map_err(text)??;
    go.store(true, Ordering::SeqCst);
    let s = H::join(s).map_err(text)??;
    let unknown = Err(CommitError::Unknown(TxnError::Stopped(
        Sqlstate::DataCorrupted,
    )));
    for (who, answer) in [("S", s), ("A", a), ("B", b)] {
        if answer != unknown {
            return Err(format!("{who}: {answer:?}"));
        }
    }
    Ok(())
}

/// A waiter tests its predicate concurrently with the poisoner's mark and broadcast; under
/// every schedule it returns the error (S-STORE §9.2 items 3 and 4, §15 I-FAIL-STOP; mutants
/// POISON-WAITER-PARKED, POISON-LOST-WAKEUP). Under the harness at PCT over a
/// [`bare`] store, where the commit's two waits are made by hand; on real threads over a real
/// store, through `Txn::commit`, 60 s at most. Under the harness over the real store in
/// `t_poison_wakeup_race_under_the_harness`, which the suite ignores.
#[test]
fn t_poison_wakeup_race() {
    run(
        "t_poison_wakeup_race, under the harness",
        PCT,
        wakeup_race::<Shuttle>,
    );
    within(
        "t_poison_wakeup_race, real threads",
        Duration::from_secs(60),
        || wakeup_race_commit_path::<Std>(&tick_real).unwrap(),
    );
}

/// `t_poison_wakeup_race` through `Txn::commit` under the harness at PCT, over the real
/// store: about 25 s, which the suite cannot pay. It is run on the tip by hand.
#[test]
#[ignore = "about 25 s: the suite has the bare store's form and the real threads' form"]
fn t_poison_wakeup_race_under_the_harness() {
    let report = check(PCT, move || wakeup_race_commit_path::<Shuttle>(&tick_model))
        .unwrap_or_else(|f| panic!("t_poison_wakeup_race, under the harness: {f}"));
    println!(
        "t_poison_wakeup_race, under the harness: {} executions",
        report.executions
    );
}

/// The share of 1,000 of `t_poison_wakeup_race`'s two forms under the harness (S-STORE §15:
/// "how many of the executions fail"), printed: 0 of 1,000 on a correct build. A body that
/// deadlocks ends the census's run in a way it cannot restart from, and the test panics then:
/// such a share is `t_pct_one_seed`'s, one process for each seed.
#[test]
#[ignore = "about 30 s: the census of the mutants' runs"]
fn t_poison_wakeup_race_census() {
    let said = census(PCT, wakeup_race::<Shuttle>).unwrap_or_else(|f| panic!("{f}"));
    println!("t_poison_wakeup_race, the bare store: {said:?}");
    let said = census(PCT, || wakeup_race_commit_path::<Shuttle>(&tick_model))
        .unwrap_or_else(|f| panic!("{f}"));
    println!("t_poison_wakeup_race, through Txn::commit: {said:?}");
}
/// Before a commit that will get ts `c`, an entry is at `entry_key(k, c)` by hand (S-STORE §9.1,
/// I-ENTRY-UNIQUE; mutants REPLAY-DUP-CONFLICT, DUP-DIFFERENT-ACCEPTED, CHAIN-LPID-COMPARED).
/// The same tag and value: the commit succeeds and there is one entry, a value in a chain
/// included, whose chain is compared by its bytes and not by its LPID. Another value, the same
/// value with another tag, and a chain of the same length with another last byte: each unknown
/// XX001, and the store has stopped.
#[test]
fn t_entry_unique_on_the_apply() {
    in_time("t_entry_unique_on_the_apply", || -> Result<(), TxnError> {
        let inline = vec![7u8; 30];
        let chained = vec![9u8; 700];
        let mut last = chained.clone();
        *last.last_mut().unwrap() ^= 1;
        let other = vec![8u8; 30];
        type Case = (&'static str, Tag, Vec<u8>, Vec<u8>, bool);
        let cases: [Case; 5] = [
            (
                "the same tag and value",
                Tag::Live,
                inline.clone(),
                inline.clone(),
                true,
            ),
            (
                "the same, a value in a chain",
                Tag::Live,
                chained.clone(),
                chained.clone(),
                true,
            ),
            (
                "another value",
                Tag::Live,
                inline.clone(),
                other.clone(),
                false,
            ),
            (
                "the same value with another tag",
                Tag::LiveKeyChanged,
                inline.clone(),
                inline.clone(),
                false,
            ),
            (
                "a chain of the same length with another last byte",
                Tag::Live,
                chained.clone(),
                last.clone(),
                false,
            ),
        ];
        for (what, tag, held, written, succeeds) in cases {
            let env = Arc::new(MemEnv::new(7));
            let t = two_trees::<MemEnv, Std>(&env, 4, 2).unwrap();
            // The commit gets ts 2: the trees were made at ts 1.
            let c = 2;
            let found = t
                .store()
                .directory
                .tree(1)
                .map_err(tell)?
                .ok_or("no tree 1")
                .map_err(tell)?;
            let live = LiveTree::new(&t.store().pool, &found);
            let inserted = live
                .insert(
                    &entry_key(b"k", c),
                    &encode_value(tag, &held).map_err(tell)?,
                    t.store().report.gc_w,
                )
                .map_err(tell)?;
            assert!(!matches!(inserted, Rooted::Gone), "{what}");
            let mut s = t.session()?;
            let mut txn = t.begin(&mut s, &how(&mem(), &mem()))?;
            put(
                &mut txn,
                1,
                b"k",
                Change::Write {
                    value: &written,
                    key_changed: false,
                },
            )?;
            let answer = txn.commit_as(CommitMode::On);
            let mark = t.store().pool.poison().class();
            if succeeds {
                assert_eq!(answer, Ok(Some(c)), "{what}: the mark {mark:?}");
                assert_eq!(mark, None, "{what}");
                // What the trees hold is read again, as the stopped store's reads are not.
                let kept = entries(&t).map_err(tell)?;
                let mine: Vec<&(u8, Vec<u8>)> = kept
                    .iter()
                    .filter(|((tree, key), _)| {
                        *tree == 1 && decode_key(key).is_ok_and(|(k, ts)| k == b"k" && ts == c)
                    })
                    .map(|(_, v)| v)
                    .collect();
                assert_eq!(
                    mine.len(),
                    1,
                    "{what}: {} entries at k@{c}: {kept:?}",
                    mine.len()
                );
                // The tag the apply gives the value: 0 inline, 4 in a chain (S-STORE §7.3), as
                // `entries` reads a chain now with its own tag (card B-1c-B-F2).
                let tag = if written.len() > v_inline(4096) {
                    Tag::Chain
                } else {
                    Tag::Live
                };
                assert_eq!(mine[0], &(tag as u8, written.clone()), "{what}");
            } else {
                assert_eq!(
                    answer,
                    Err(CommitError::Unknown(TxnError::Stopped(
                        Sqlstate::DataCorrupted
                    ))),
                    "{what}: the mark {mark:?}"
                );
                assert_eq!(answer.err().unwrap().sqlstate(), "XX001", "{what}");
                assert_eq!(mark, Some(Sqlstate::DataCorrupted), "{what}");
                // The store has stopped: its reads are refused, so the tree is not looked at.
                assert!(t.newest(1, b"k").is_err(), "{what}");
            }
        }
        Ok(())
    })
    .unwrap();
}

/// A mutant's share of 1,000 where the testkit's census cannot count (S-STORE §15: "how many of
/// the executions fail"): a body that deadlocks, or runs to the step limit, ends the census's
/// run in a way it cannot restart from. With `NV3_FORM` and `NV3_SEED` set, this runs one PCT
/// execution, depth 3, of that form under that seed, and fails as the form does; a shell runs
/// it once per seed and counts. Without them it does nothing.
#[test]
#[ignore = "the census of the mutants' runs: one execution of one form, by NV3_FORM and NV3_SEED"]
fn t_pct_one_seed() {
    let Ok(form) = std::env::var("NV3_FORM") else {
        return;
    };
    let seed: u64 = std::env::var("NV3_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let bounds = Bounds {
        explore: Explore::Pct {
            seed,
            depth: 3,
            executions: 1,
        },
        max_steps: 100_000,
    };
    let tick = &tick_model;
    let said = match form.as_str() {
        "wake_bare" => check(bounds, wakeup_race::<Shuttle>),
        "wake_commit" => check(bounds, move || {
            wakeup_race_commit_path::<Shuttle>(tick).map(|_| ())
        }),
        "gated_on" => check(bounds, move || {
            gated_under_harness::<Shuttle>(CommitMode::On)
        }),
        "gated_off" => check(bounds, move || {
            gated_under_harness::<Shuttle>(CommitMode::Off)
        }),
        "wal_two" => check(bounds, move || wal_under_harness::<Shuttle>(false)),
        "wal_own" => check(bounds, move || wal_under_harness::<Shuttle>(true)),
        other => panic!("no such form: {other}"),
    };
    if let Err(f) = said {
        panic!("{form}, seed {seed}: {f}");
    }
}
