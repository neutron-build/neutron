//! Card B-1c-E: the damaged leaf, and the commit path that meets it (S-STORE §9.2, I-FAIL-STOP).
//!
//! A child of `commit::tests`, declared there with `#[path]`: it reads that module's fixtures
//! and `commit`'s private fields, and `commit.rs` itself is not touched (the card asks for none
//! of its code to change). `stop_tests.rs`, beside it, has the wake-up race and the unique
//! entry.
//!
//! # The fixture
//!
//! **The damaged leaf** (card B-1c-E, E-5) is one wrong byte in the page file of a closed
//! store: the device's fault, as the spec means it (S-STORE §9.2 "a read whose bytes fail
//! §3.3"). It is found by trying ([`damaged`]): one wrong byte in each slot in turn, until the
//! store opens, tree 2 reads well and the key's read gives XX001. Once found, the files are
//! kept.
//!
//! # The forms over a real store under the harness
//!
//! An open costs about 25 ms under the model checker, which 1,000 executions of a suite cannot
//! pay. So the suite has the real threads' forms, and the harness's forms over the real store
//! are tests it ignores, run on the tip by hand; their share of 1,000 under a mutant is the
//! census test's.
#![allow(clippy::indexing_slicing)]

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use nucleus_env::{Env, MemEnv};
use nucleus_store::StoreError;
use nucleus_store::ckpt::PAGE_FILE;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::{Primitives, yield_now};
use nucleus_store::wal::append::Appended;
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, Record, TxnId};
use nucleus_store_testkit::clock::ModelEnv;
use nucleus_store_testkit::disk as kit;
use nucleus_store_testkit::disk::Files;
use nucleus_store_testkit::{Harness, Shuttle, census, check};

use super::super::{At, CommitError, Txn, Txns};
use super::{
    Disk, Note, Std, base, begin, begin_unlocked, entries, in_time, limits, mem, opts, plain, put,
    said, text, within,
};
use crate::TxnError;
use crate::commit::OpenError;
use crate::newest::Newest;
use crate::row_locks::{Got, Otherwise, RowMode, Want};
use crate::timeline::Ticket;
use crate::wait::tests::{NEVER, PCT, acquire};
use crate::wait::{Owner, Session};
use crate::write_set::Change;

/// A store's page size in these tests.
const PAGE: usize = 4096;

/// The poison's error of a class, as the commit path tells it.
fn stopped(class: Sqlstate) -> TxnError {
    TxnError::Stopped(class)
}

/// A store with two trees and commit 2 in them (tree 1: `a`, and `b2` in a chain; tree 2: `c`),
/// its image made and nothing left open: what the damage is made in (card B-1c-E, E-5).
fn closed() -> Files {
    let env = Arc::new(kit::disk::<Note>(base()));
    let t = Txns::<Disk, Std>::open(&env, &opts(), 4, 2).unwrap();
    let mut s = t.session().unwrap();
    let txn = begin(&t, &mut s, 2).unwrap();
    assert_eq!(txn.commit(CommitMode::On), Ok(Some(2)));
    drop(s);
    t.store().checkpointer.checkpoint().unwrap();
    drop(t);
    env.now_there()
}

/// Whether `files` is the damage the card asks for: the store opens, tree 2 reads well, and the
/// key's read gives XX001. How that XX001 is told, and whether the store goes on, is the tests'
/// own to judge: the fixture is found by the class alone.
fn is_the_damage(files: &Files) -> bool {
    let Ok(t) = Txns::<MemEnv, Std>::open(&plain(files), &opts(), 4, 2) else {
        return false;
    };
    matches!(t.newest(2, b"c"), Ok(Newest::Live { ts: 2 }))
        && t.newest(1, b"a")
            .as_ref()
            .is_err_and(|e| e.sqlstate() == "XX001")
}

/// The damaged leaf, found by trying (card B-1c-E, E-5; S-STORE §9.2 "Physical failures poison
/// the store"): one wrong byte in each slot of the page file in turn, its last byte, which no
/// header holds and the page's CRC covers (§3.1, §3.3), until the store opens, tree 2 reads well
/// and the key's read gives XX001. The first slot that does is the page with A's key in tree 1.
/// The files are then kept.
fn damaged() -> &'static Files {
    static DAMAGED: OnceLock<Files> = OnceLock::new();
    DAMAGED.get_or_init(|| {
        let whole = closed();
        let slots = whole.get(PAGE_FILE).map_or(0, |pages| pages.len() / PAGE);
        for slot in 3..slots {
            let mut files = whole.clone();
            let at = (slot + 1) * PAGE - 1;
            let byte = files
                .get_mut(PAGE_FILE)
                .and_then(|pages| pages.get_mut(at))
                .expect("the page file");
            *byte ^= 0xA5;
            if is_the_damage(&files) {
                println!(
                    "the damaged leaf: slot {slot} of {slots}, its byte {at}, after {} slots tried",
                    slot - 2
                );
                return files;
            }
        }
        panic!("no slot's wrong byte is the damage the card asks for ({slots} slots)");
    })
}

/// One put into the transaction, as a write would make it.
fn one<E, P>(txn: &mut Txn<'_, E, P>, tree: u64, key: &[u8], value: &[u8]) -> Result<(), TxnError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    put(
        txn,
        tree,
        key,
        Change::Write {
            value,
            key_changed: false,
        },
    )
}

/// What `commit` answered a transaction.
pub(super) type Answer = Result<Option<u64>, CommitError>;

/// A commit's answer and the ts its owner was given.
pub(super) type Stamped = (Answer, Option<u64>);

/// An owner, once its transaction has begun: before that the session's owner is its last one,
/// ended.
pub(super) type OwnerOnce<H> = Arc<OnceLock<Arc<Owner<H>>>>;

/// A commit by hand whose ack was asked: its ticket, and what the ack answered.
pub(super) type Acked<H> = (Ticket<Disk, H>, Result<(), StoreError>);

/// What the four of [`gated`] were told.
#[derive(Debug)]
struct Told {
    /// A's answer, and the ts its owner was given.
    a: Stamped,
    /// B's answer, and the ts its owner was given.
    b: Stamped,
    /// C's acquire.
    c: Result<(), TxnError>,
    /// D's answer.
    d: Answer,
}

/// The arrangement of `t_gated_xx001_poisons` (S-STORE §15 I-FAIL-STOP; card B-1c-E), over the
/// damaged `t`, on the threads of `H`: A commits tree 1's `a` and stops at `Stamped`; B, with a
/// higher ts and other keys (tree 2), sleeps for its visibility; C waits for A's row lock; D
/// stands at `Admitted`. Then A goes on, and D after the mark. `tick` is one wait of the
/// coordinator's: a short sleep on real threads, a few yields under the harness.
fn gated<E, H>(t: &Arc<Txns<E, H>>, a_mode: CommitMode, tick: &impl Fn()) -> Result<Told, String>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    H: Harness + Primitives,
{
    let (a_stamped, go_a, d_admitted) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (a_n, d_n) = (
        Arc::new(AtomicU64::new(u64::MAX)),
        Arc::new(AtomicU64::new(u64::MAX)),
    );
    let sb = t.session().map_err(text)?;
    let b_slot = sb.slot();
    let slept = t.waits.slept(b_slot);
    {
        let (a_stamped, go_a, d_admitted, a_n, d_n) = (
            Arc::clone(&a_stamped),
            Arc::clone(&go_a),
            Arc::clone(&d_admitted),
            Arc::clone(&a_n),
            Arc::clone(&d_n),
        );
        let pool = Arc::clone(&t.store().pool);
        *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
            if n == a_n.load(Ordering::SeqCst) && matches!(at, At::Stamped(_)) {
                a_stamped.store(true, Ordering::SeqCst);
                while !go_a.load(Ordering::SeqCst) {
                    yield_now::<H>();
                }
            }
            if n == d_n.load(Ordering::SeqCst) && at == At::Admitted {
                d_admitted.store(true, Ordering::SeqCst);
                while pool.poison().class().is_none() {
                    yield_now::<H>();
                }
            }
        }));
    }
    let a = {
        let (t, a_n) = (Arc::clone(t), Arc::clone(&a_n));
        H::spawn(move || -> Result<Stamped, String> {
            let mut s = t.session().map_err(text)?;
            let mut txn = t.begin(&mut s, limits(), &mem(), &mem()).map_err(text)?;
            a_n.store(txn.id.n, Ordering::SeqCst);
            one(&mut txn, 1, b"a", &[3; 30]).map_err(text)?;
            let owner = Arc::clone(txn.session.owner());
            let answer = txn.commit(a_mode);
            Ok((answer, owner.commit_ts()))
        })
    };
    while !a_stamped.load(Ordering::SeqCst) {
        tick();
    }
    // B has a higher ts: it does not append before A has its ts, which A has at `Stamped`.
    let b_owner: OwnerOnce<H> = Arc::default();
    let b = {
        let (t, b_owner) = (Arc::clone(t), Arc::clone(&b_owner));
        let mut sb = sb;
        H::spawn(move || -> Result<Stamped, String> {
            let mut txn = t.begin(&mut sb, limits(), &mem(), &mem()).map_err(text)?;
            let _ = b_owner.set(Arc::clone(txn.session.owner()));
            one(&mut txn, 2, b"d", b"B's own key, in tree 2").map_err(text)?;
            let owner = Arc::clone(txn.session.owner());
            let answer = txn.commit(CommitMode::On);
            Ok((answer, owner.commit_ts()))
        })
    };
    while t.waits.slept(b_slot) == slept && b_owner.get().is_none_or(|owner| !owner.has_ended()) {
        tick();
    }
    // C waits for A's row lock. Its park cannot be seen from outside; the coordinator gives it
    // time, and under the harness the scheduler explores it.
    let c = {
        let t = Arc::clone(t);
        H::spawn(move || -> Result<Result<(), TxnError>, String> {
            let mut s = t.session().map_err(text)?;
            let mut txn = t.begin(&mut s, limits(), &mem(), &mem()).map_err(text)?;
            let want = Want {
                tree: 1,
                key: b"a",
                mode: RowMode::NoKeyUpdate,
                seq: 1,
                writes: false,
            };
            let got = txn.locks.acquire(
                txn.session,
                want,
                Otherwise::Wait,
                &mut acquire(None, NEVER),
                |_| Ok(()),
            );
            Ok(match got {
                Ok(Got::Held(taken)) => {
                    drop(taken);
                    Ok(())
                }
                Ok(Got::Skipped) => Err(TxnError::Limits("SKIP LOCKED was not asked")),
                Err(e) => Err(e),
            })
        })
    };
    for _ in 0..8 {
        tick();
    }
    // D stands at `Admitted`: it has its room and has not appended.
    let d = {
        let (t, d_n) = (Arc::clone(t), Arc::clone(&d_n));
        H::spawn(
            move || -> Result<Result<Option<u64>, CommitError>, String> {
                let mut s = t.session().map_err(text)?;
                let mut txn = t.begin(&mut s, limits(), &mem(), &mem()).map_err(text)?;
                d_n.store(txn.id.n, Ordering::SeqCst);
                one(&mut txn, 2, b"e", b"D's own key, in tree 2").map_err(text)?;
                Ok(txn.commit(CommitMode::On))
            },
        )
    };
    while !d_admitted.load(Ordering::SeqCst) {
        tick();
    }
    // A goes on: its apply meets the damaged leaf.
    go_a.store(true, Ordering::SeqCst);
    let a = H::join(a).map_err(text)??;
    let mark = t.store().pool.poison().class();
    let d = H::join(d).map_err(text)??;
    let b = H::join(b).map_err(text)??;
    let c = H::join(c).map_err(text)??;
    *t.hook.lock().unwrap() = None;
    if mark != Some(Sqlstate::DataCorrupted) {
        return Err(format!("once A was back the mark was {mark:?}, not XX001"));
    }
    Ok(Told { a, b, c, d })
}

/// What [`gated`] must have told, and what a stopped store refuses (the card's "Then").
fn judge_gated<E, P>(
    told: &Told,
    t: &Arc<Txns<E, P>>,
    later: &mut Session<E, P>,
) -> Result<(), String>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let unknown = Err(CommitError::Unknown(stopped(Sqlstate::DataCorrupted)));
    let aborted = Err(CommitError::Aborted(stopped(Sqlstate::DataCorrupted)));
    if told.a.0 != unknown || told.a.1 != Some(3) {
        return Err(format!("A: {:?} at ts {:?}", told.a.0, told.a.1));
    }
    if told.b.0 != unknown || told.b.1 != Some(4) {
        return Err(format!("B: {:?} at ts {:?}", told.b.0, told.b.1));
    }
    if told.c != Err(stopped(Sqlstate::DataCorrupted)) {
        return Err(format!("C's acquire: {:?}", told.c));
    }
    if told.d != aborted {
        return Err(format!("D: {:?}", told.d));
    }
    if let Err(CommitError::Unknown(e)) | Err(CommitError::Aborted(e)) = &told.a.0
        && e.sqlstate() != "XX001"
    {
        return Err("A's error is not told as XX001".into());
    }
    // A later begin, a read and a checkpoint are refused (S-STORE §9.2 item 2).
    if t.session().map(|_| ()) != Err(stopped(Sqlstate::DataCorrupted)) {
        return Err(format!("a session: {:?}", t.session().map(|_| ())));
    }
    let begun = t.begin(later, limits(), &mem(), &mem()).map(|_| ());
    if begun != Err(stopped(Sqlstate::DataCorrupted)) {
        return Err(format!("a begin: {begun:?}"));
    }
    let read = t.newest(2, b"d");
    if read != Err(stopped(Sqlstate::DataCorrupted)) {
        return Err(format!("a read: {read:?}"));
    }
    let ckpt = t.store().checkpointer.checkpoint();
    if !matches!(ckpt, Err(StoreError::Stopped(Sqlstate::DataCorrupted))) {
        return Err(format!("a checkpoint: {ckpt:?}"));
    }
    // Nothing more became visible: A was never done.
    if t.timeline().visible_ts() != 2 {
        return Err(format!("visible_ts is {}", t.timeline().visible_ts()));
    }
    Ok(())
}

/// What the next open says of the files of a stopped store (the card's "The next open"): the
/// answer, printed, and whether it is XX001.
fn next_open(files: &Files, what: &str) -> Result<(), String> {
    let next = Txns::<MemEnv, Std>::open(&plain(files), &opts(), 4, 2);
    let said = match &next {
        Ok(t) => format!(
            "it replays: frontier {}, visible entries {:?}",
            t.store().report.frontier,
            entries(t).unwrap_or_default().len()
        ),
        Err(OpenError::Txn(e)) => format!("the transactions refuse it: {e}"),
        Err(OpenError::Store(e)) => format!("the store refuses it: {e}"),
    };
    println!("t_gated_xx001_poisons, {what}: the next open says: {said}");
    match &next {
        Err(OpenError::Store(e)) if e.sqlstate() == Sqlstate::DataCorrupted => Ok(()),
        _ => Err(format!("the next open did not refuse with XX001: {said}")),
    }
}

/// A damaged leaf on an apply's path poisons the store, and every commit waiter returns
/// (S-STORE §9.2, I-FAIL-STOP; card B-1c-E; mutants POISON-IGNORED, XX001-NOT-POISON,
/// READ-AS-STOPPED, STOPPED-AS-READ, POISON-WAITER-PARKED, POISON-LOST-WAKEUP). A's commit
/// stops at `Stamped`; B has a higher ts and other keys, and sleeps for its visibility; C waits
/// for A's row lock; D stands at `Admitted`. A goes on, and D after the mark. Then A is told
/// unknown XX001, B unknown XX001, C's acquire XX001, D **aborted** XX001; a later `begin`, a
/// read and a checkpoint are refused; nobody is parked. The next open has B's record and A's,
/// and says what it says (printed). On real threads, 60 s at most; once with A `on`, once with
/// A `off`. Under the harness, over the real store, in
/// `t_gated_xx001_poisons_under_the_harness`, which the suite ignores.
#[test]
fn t_gated_xx001_poisons() {
    for a_mode in [CommitMode::On, CommitMode::Off] {
        within(
            "t_gated_xx001_poisons",
            Duration::from_secs(60),
            move || gated_real(a_mode).unwrap(),
        );
    }
    within(
        "t_gated_xx001_poisons, the WAL variant",
        Duration::from_secs(60),
        || {
            wal_two_need_it_real().unwrap();
            wal_own_waiters_real().unwrap();
        },
    );
}

/// The arrangement over the damaged store on real threads, with what comes after.
fn gated_real(a_mode: CommitMode) -> Result<(), String> {
    let env = Arc::new(kit::disk::<Note>(damaged()));
    let t = Arc::new(Txns::<Disk, Std>::open(&env, &opts(), 8, 2).map_err(text)?);
    // A session for the later begin, made before the stop.
    let mut later = t.session().map_err(text)?;
    // A client read of the damaged leaf first: XX001, told as a read, and the store lives.
    let read = t.newest(1, b"a");
    if !matches!(
        read,
        Err(TxnError::Read {
            class: Sqlstate::DataCorrupted,
            ..
        })
    ) || t.store().pool.poison().class().is_some()
    {
        return Err(format!(
            "the read before the apply: {read:?}, the mark {:?}",
            t.store().pool.poison().class()
        ));
    }
    let told = gated(&t, a_mode, &tick_real)?;
    judge_gated(&told, &t, &mut later)?;
    // The next open.
    drop(later);
    drop(t);
    next_open(&env.now_there(), &format!("A {a_mode:?}"))
}

/// `t_gated_xx001_poisons` under the harness at PCT, over the real store: about 100 s for its
/// three arrangements, which the suite cannot pay (one open is 25 ms under the model checker).
/// It is run on the tip by hand.
/// The coordinator's one wait under the harness: a few yields.
pub(super) fn tick_model() {
    for _ in 0..4 {
        yield_now::<Shuttle>();
    }
}

/// The coordinator's one wait on real threads: a short sleep.
pub(super) fn tick_real() {
    std::thread::sleep(Duration::from_millis(2));
}

/// The arrangement over the damaged store under the harness, with what a stopped store refuses:
/// the body of the harness's forms of `t_gated_xx001_poisons`.
pub(super) fn gated_under_harness<H: Harness + Primitives>(
    a_mode: CommitMode,
) -> Result<(), String> {
    // C's wait for A's lock is a timed wait, as every `wait_for` is; under the harness a timed
    // wait needs a live clock (card B-1c-B says the same of `t_release_after_visible`). The
    // store's own environment stays the logging disk, since the damage is a file's byte.
    let _clock = ModelEnv::new();
    let env = Arc::new(kit::disk::<Note>(damaged()));
    let t = Arc::new(Txns::<Disk, H>::open(&env, &opts(), 8, 2).map_err(text)?);
    // A session for the later begin, made before the stop.
    let mut later = t.session().map_err(text)?;
    let told = gated(&t, a_mode, &tick_model)?;
    judge_gated(&told, &t, &mut later)?;
    Ok(())
}

/// The WAL variant under the harness: `own` chooses its second form, the WAL's own waiters.
pub(super) fn wal_under_harness<H: Harness + Primitives>(own: bool) -> Result<(), String> {
    if own {
        wal_own_waiters::<H>(&tick_model)
    } else {
        wal_two_need_it::<H>(&tick_model)
    }
}

#[test]
#[ignore = "about 100 s: the suite has the real threads' form; the harness's form is run on the tip"]
fn t_gated_xx001_poisons_under_the_harness() {
    for (name, a_mode) in [("A on", CommitMode::On), ("A off", CommitMode::Off)] {
        let report = check(PCT, move || gated_under_harness::<Shuttle>(a_mode))
            .unwrap_or_else(|f| panic!("t_gated_xx001_poisons, {name}, under the harness: {f}"));
        println!(
            "t_gated_xx001_poisons, {name}, under the harness: {} executions",
            report.executions
        );
    }
    for (name, own) in [
        ("two commits need the sync", false),
        ("the WAL's own waiters", true),
    ] {
        let report = check(PCT, move || wal_under_harness::<Shuttle>(own))
            .unwrap_or_else(|f| panic!("the WAL variant, {name}, under the harness: {f}"));
        println!(
            "t_gated_xx001_poisons, the WAL variant, {name}, under the harness: {} executions",
            report.executions
        );
    }
}

/// A commit by hand: the record's room, the section, the ts drawn in it, the append, the owner
/// `Committed(ts)`, the sequencer let go, as `commit` does it and `two_trees` does it for the
/// trees: a `Commit` with one `Op::Ddl`, which needs no tree. The ticket and the append.
fn by_hand<E, P>(
    t: &Txns<E, P>,
    session: &mut Session<E, P>,
    n: u64,
) -> Result<(Ticket<E, P>, Appended), String>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let rec = Record {
        txn: TxnId {
            boot: t.store().report.boot,
            n,
        },
        body: Body::Commit {
            commit_ts: 1,
            ops: vec![Op::Ddl { bytes: b"by hand" }],
        },
    };
    let wal = t.store().checkpointer.side();
    let room = wal.admit(&rec).map_err(text)?;
    let section = t.timeline().section(()).map_err(text)?;
    let (done, ts, section) = wal
        .append_commit(room, section, |s| s.next_ts())
        .map_err(text)?;
    let (ticket, ()) = section.committed(session.owner()).map_err(text)?;
    if ticket.ts() != ts {
        return Err("the ticket's ts is not the appended one".into());
    }
    Ok((ticket, done))
}

/// The WAL variant of `t_gated_xx001_poisons` as the card tells it (S-STORE §15 I-FAIL-STOP,
/// "Its WAL variant"; mutant XX001-NOT-POISON and, with [`wal_own_waiters`],
/// WAL-ERR-NOT-POISON): no damage; the sync fails (58030) while two commits need it and a
/// third sleeps for visibility. All three are told unknown 58030. The two that need the sync,
/// A and B, commit `on`; the third, C, commits `off`, for a commit `on` cannot be done while
/// the two below it wait for the sync that would cover its own record (S-STORE §12.4): it is
/// done at once, and sleeps for the prefix.
///
/// The failing sync is held inside its call until the two are in their waits and C sleeps.
fn wal_two_need_it<H>(tick: &impl Fn()) -> Result<(), String>
where
    H: Harness + Primitives,
{
    let env = Arc::new(kit::disk::<Note>(base()));
    let t = Arc::new(Txns::<Disk, H>::open(&env, &opts(), 8, 2).map_err(text)?);
    let mut later = t.session().map_err(text)?;
    let sc = t.session().map_err(text)?;
    let c_slot = sc.slot();
    let slept = t.waits.slept(c_slot);
    let applied = Arc::new(AtomicUsize::new(0));
    {
        let applied = Arc::clone(&applied);
        *t.hook.lock().unwrap() = Some(Arc::new(move |_, at| {
            if at == At::Applied {
                applied.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }
    let (syncing, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let when = env.fail_next("sync_data", 0);
    {
        let (inside, go) = (Arc::clone(&syncing), Arc::clone(&go));
        env.during(when, move || {
            inside.store(true, Ordering::SeqCst);
            while !go.load(Ordering::SeqCst) {
                yield_now::<H>();
            }
        });
    }
    let (a_owner, b_owner): (OwnerOnce<H>, OwnerOnce<H>) = (Arc::default(), Arc::default());
    let of = |t: &Arc<Txns<Disk, H>>, k: u64, owner: &OwnerOnce<H>| {
        let (t, owner) = (Arc::clone(t), Arc::clone(owner));
        H::spawn(
            move || -> Result<Result<Option<u64>, CommitError>, String> {
                let mut s = t.session().map_err(text)?;
                let txn = begin_unlocked(&t, &mut s, k).map_err(text)?;
                let _ = owner.set(Arc::clone(txn.session.owner()));
                Ok(txn.commit(CommitMode::On))
            },
        )
    };
    let a = of(&t, 2, &a_owner);
    let b = of(&t, 4, &b_owner);
    // Both are past their apply: each is in `commit`, the one who holds the sync inside its
    // call and the other asleep for it.
    while applied.load(Ordering::SeqCst) < 2 || !syncing.load(Ordering::SeqCst) {
        tick();
    }
    let c = {
        let (t, a_owner, b_owner) = (Arc::clone(&t), Arc::clone(&a_owner), Arc::clone(&b_owner));
        let mut sc = sc;
        H::spawn(
            move || -> Result<Result<Option<u64>, CommitError>, String> {
                while a_owner.get().is_none_or(|o| o.commit_ts().is_none())
                    || b_owner.get().is_none_or(|o| o.commit_ts().is_none())
                {
                    yield_now::<H>();
                }
                let txn = begin_unlocked(&t, &mut sc, 6).map_err(text)?;
                Ok(txn.commit(CommitMode::Off))
            },
        )
    };
    while t.waits.slept(c_slot) == slept {
        tick();
    }
    for _ in 0..4 {
        tick();
    }
    // The sync fails.
    go.store(true, Ordering::SeqCst);
    let a = H::join(a).map_err(text)??;
    if t.store().pool.poison().class() != Some(Sqlstate::IoError) {
        return Err(format!(
            "once A was back the mark was {:?}, not 58030",
            t.store().pool.poison().class()
        ));
    }
    let b = H::join(b).map_err(text)??;
    let c = H::join(c).map_err(text)??;
    *t.hook.lock().unwrap() = None;
    let unknown = Err(CommitError::Unknown(stopped(Sqlstate::IoError)));
    for (who, answer) in [("A", a), ("B", b), ("C", c)] {
        if answer != unknown.clone() {
            return Err(format!("{who}: {answer:?}"));
        }
    }
    // A later begin, a read and a checkpoint are refused.
    if t.begin(&mut later, limits(), &mem(), &mem()).map(|_| ()) != Err(stopped(Sqlstate::IoError))
    {
        return Err("a begin in the stopped store".into());
    }
    if t.newest(2, b"c") != Err(stopped(Sqlstate::IoError)) {
        return Err(format!("a read: {:?}", t.newest(2, b"c")));
    }
    match t.store().checkpointer.checkpoint() {
        Err(StoreError::Stopped(Sqlstate::IoError)) => {}
        other => return Err(format!("a checkpoint: {other:?}")),
    }
    Ok(())
}

/// The second form of the WAL variant, for WAL-ERR-NOT-POISON (`StoreWal::fail` leaves the mark
/// out): the same failing sync, but the two who need it are commits by hand
/// ([`by_hand`]), acked by `StoreWal::commit` directly, as a caller that is no `Txn` would be:
/// their error reaches the test and nothing else marks. The third, C, is a `Txn` that sleeps
/// for its visibility, and only the store's broadcast can wake it. A commit through
/// `Txn::commit` marks the store itself through `stop_with` before anything can see the WAL's
/// mark, so the card's form cannot tell that mutant: this one can.
fn wal_own_waiters<H>(tick: &impl Fn()) -> Result<(), String>
where
    H: Harness + Primitives,
{
    let env = Arc::new(kit::disk::<Note>(base()));
    let t = Arc::new(Txns::<Disk, H>::open(&env, &opts(), 8, 2).map_err(text)?);
    let mut later = t.session().map_err(text)?;
    let sc = t.session().map_err(text)?;
    let c_slot = sc.slot();
    let slept = t.waits.slept(c_slot);
    let (syncing, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let when = env.fail_next("sync_data", 0);
    {
        let (syncing, go) = (Arc::clone(&syncing), Arc::clone(&go));
        env.during(when, move || {
            syncing.store(true, Ordering::SeqCst);
            while !go.load(Ordering::SeqCst) {
                yield_now::<H>();
            }
        });
    }
    let owners: [OwnerOnce<H>; 2] = [Arc::default(), Arc::default()];
    let mut waiters = Vec::new();
    for (i, owner) in owners.iter().enumerate() {
        let (t, owner, syncing) = (Arc::clone(&t), Arc::clone(owner), Arc::clone(&syncing));
        waiters.push(H::spawn(move || -> Result<Acked<H>, String> {
            let mut s = t.session().map_err(text)?;
            s.begin().map_err(text)?;
            // The second does not append before the first is inside its sync.
            if i == 1 {
                while !syncing.load(Ordering::SeqCst) {
                    yield_now::<H>();
                }
            }
            let (ticket, done) = by_hand(&t, &mut s, 50 + i as u64)?;
            let _ = owner.set(Arc::clone(s.owner()));
            let answer = t
                .store()
                .checkpointer
                .side()
                .commit(done.end, CommitMode::On);
            Ok((ticket, answer))
        }));
    }
    let c = {
        let (t, owners) = (Arc::clone(&t), owners.each_ref().map(Arc::clone));
        let mut sc = sc;
        H::spawn(
            move || -> Result<Result<Option<u64>, CommitError>, String> {
                while owners
                    .iter()
                    .any(|o| o.get().is_none_or(|o| o.commit_ts().is_none()))
                {
                    yield_now::<H>();
                }
                let txn = begin_unlocked(&t, &mut sc, 6).map_err(text)?;
                Ok(txn.commit(CommitMode::Off))
            },
        )
    };
    while t.waits.slept(c_slot) == slept || !syncing.load(Ordering::SeqCst) {
        tick();
    }
    for _ in 0..4 {
        tick();
    }
    go.store(true, Ordering::SeqCst);
    let (_first, first) = H::join(waiters.remove(0)).map_err(text)??;
    let mark = t.store().pool.poison().class();
    let (_second, second) = H::join(waiters.remove(0)).map_err(text)??;
    let c = H::join(c).map_err(text)??;
    if mark != Some(Sqlstate::IoError) {
        return Err(format!(
            "once the first waiter was back the mark was {mark:?}, not 58030"
        ));
    }
    for (who, answer) in [("the first waiter", first), ("the second waiter", second)] {
        match &answer {
            Err(e) if e.sqlstate() == Sqlstate::IoError => {}
            _ => return Err(format!("{who}: {answer:?}")),
        }
    }
    if c != Err(CommitError::Unknown(stopped(Sqlstate::IoError))) {
        return Err(format!("C: {c:?}"));
    }
    if t.begin(&mut later, limits(), &mem(), &mem()).map(|_| ()) != Err(stopped(Sqlstate::IoError))
    {
        return Err("a begin in the stopped store".into());
    }
    if t.newest(2, b"c") != Err(stopped(Sqlstate::IoError)) {
        return Err(format!("a read: {:?}", t.newest(2, b"c")));
    }
    Ok(())
}

/// The real threads' forms of the WAL variant.
fn wal_two_need_it_real() -> Result<(), String> {
    wal_two_need_it::<Std>(&tick_real)
}

fn wal_own_waiters_real() -> Result<(), String> {
    wal_own_waiters::<Std>(&tick_real)
}

/// The same damage, read: XX001 twice and the store goes on (S-STORE §9.2 "Client reads never
/// poison"; card B-1c-E, E-2; mutants READ-AS-STOPPED, STOPPED-AS-READ, CLIENT-READ-POISONS).
/// Then a commit to tree 2 and a checkpoint succeed; then a commit to the damaged leaf is
/// unknown XX001, and the store has stopped: a read tells the poison's error.
#[test]
fn t_client_read_xx001_no_poison() {
    in_time(
        "t_client_read_xx001_no_poison",
        || -> Result<(), TxnError> {
            let env = Arc::new(kit::disk::<Note>(damaged()));
            let t =
                Txns::<Disk, Std>::open(&env, &opts(), 4, 2).map_err(|e| said(e.to_string()))?;
            let read = |what: &str| {
                let got = t.newest(1, b"a");
                let tell = matches!(
                    got,
                    Err(TxnError::Read {
                        class: Sqlstate::DataCorrupted,
                        ..
                    })
                );
                if !tell || t.store().pool.poison().class().is_some() {
                    return Err(said(format!(
                        "{what}: {got:?}, the mark {:?}",
                        t.store().pool.poison().class()
                    )));
                }
                Ok(())
            };
            // Twice: the read fails and does not stop the store.
            read("the first read")?;
            read("the second read")?;
            // An unrelated commit and a checkpoint both succeed.
            let mut s = t.session()?;
            let mut txn = t.begin(&mut s, limits(), &mem(), &mem())?;
            put(
                &mut txn,
                2,
                b"c",
                Change::Write {
                    value: b"in tree 2",
                    key_changed: false,
                },
            )?;
            assert_eq!(txn.commit(CommitMode::On), Ok(Some(3)));
            t.store()
                .checkpointer
                .checkpoint()
                .map_err(|e| said(e.to_string()))?;
            assert_eq!(t.store().pool.poison().class(), None);
            // Then a commit into the damaged leaf.
            let mut txn = t.begin(&mut s, limits(), &mem(), &mem())?;
            put(
                &mut txn,
                1,
                b"a",
                Change::Write {
                    value: b"into the damaged leaf",
                    key_changed: false,
                },
            )?;
            assert_eq!(
                txn.commit(CommitMode::On),
                Err(CommitError::Unknown(TxnError::Stopped(
                    Sqlstate::DataCorrupted
                )))
            );
            assert_eq!(
                t.store().pool.poison().class(),
                Some(Sqlstate::DataCorrupted)
            );
            // A read in the stopped store tells the poison's error.
            assert_eq!(
                t.newest(2, b"c"),
                Err(TxnError::Stopped(Sqlstate::DataCorrupted))
            );
            drop(s);
            drop(t);
            // The next open: the failed commit's record was never written, since nothing
            // acked it, so nothing is replayed; the store opens, and the leaf is as the device
            // holds it.
            let next = Txns::<MemEnv, Std>::open(&plain(&env.now_there()), &opts(), 4, 2)
                .map_err(|e| said(e.to_string()))?;
            println!(
                "t_client_read_xx001_no_poison: the next open says: it opens, frontier {}",
                next.store().report.frontier
            );
            assert_eq!(next.store().report.frontier, 3);
            assert_eq!(next.newest(2, b"c"), Ok(Newest::Live { ts: 3 }));
            let again = next.newest(1, b"a");
            assert!(
                matches!(
                    again,
                    Err(TxnError::Read {
                        class: Sqlstate::DataCorrupted,
                        ..
                    })
                ),
                "{again:?}"
            );
            assert_eq!(next.store().pool.poison().class(), None);
            Ok(())
        },
    )
    .unwrap();
}

/// The share of 1,000 of `t_gated_xx001_poisons`' arrangements under the harness, printed:
/// 0 of 1,000 on a correct build.
/// The share of 1,000 of `t_gated_xx001_poisons`'s arrangements under the harness (S-STORE §15:
/// "how many of the executions fail"), printed: 0 of 1,000 on a correct build. The testkit's
/// census counts a body that answers `Err`; one that deadlocks, or runs to the step limit, ends
/// its run in a way the census cannot restart from, and this test panics then: such a share is
/// `t_pct_one_seed`'s, one process for each seed.
#[test]
#[ignore = "about 100 s: the census of the mutants' runs"]
fn t_gated_xx001_poisons_census() {
    for (name, a_mode) in [("A on", CommitMode::On), ("A off", CommitMode::Off)] {
        let said = census(PCT, move || gated_under_harness::<Shuttle>(a_mode))
            .unwrap_or_else(|f| panic!("{name}: {f}"));
        println!("t_gated_xx001_poisons, {name}: {said:?}");
    }
    for (name, own) in [
        ("two commits need the sync", false),
        ("the WAL's own waiters", true),
    ] {
        let said = census(PCT, move || wal_under_harness::<Shuttle>(own))
            .unwrap_or_else(|f| panic!("{name}: {f}"));
        println!("t_gated_xx001_poisons, the WAL variant, {name}: {said:?}");
    }
}
