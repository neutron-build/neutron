//! One checkpoint after another (card A-7c-A): asked for at once, under
//! A-4c0's interleaving harness (S-STORE §13: "At most one checkpoint runs at a
//! time"), and asked for after one that failed (§9.2; the card's ruling 5).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ckpt_support;
use nucleus_store_testkit as harness;
mod wb_support;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use ckpt_support::disk::{LogEnv, Op};
use ckpt_support::work::{BOOT, Ckpt, Shared, Work};
use ckpt_support::{Idle, lock, meta_0, said};
use harness::{Bounds, Explore, FLOOR_EXECUTIONS, FLOOR_PCT_DEPTH, Harness, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::buf::{ImageSlot, Restart, SlotUse};
use nucleus_store::ckpt::{Checkpointer, CkptPoint, CommitSide, WalCut};
use nucleus_store::meta::Meta;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::drive::s3_new_page;
use wb_support::file::WbFile;
use wb_support::{H_MIN_TEST, min_f, wb_pool};

/// Two threads each ask for a checkpoint. They run one after the other: no
/// point of the one falls between two points of the other, and each answers an
/// id of its own.
fn scenario<H: Harness>() -> Result<(), String> {
    let (_, pool) = wb_pool::<H>(min_f(2), 4, 300, 1, H_MIN_TEST)?;
    drop(s3_new_page(&pool, 1).map_err(said)?);
    let ckpt: Arc<Checkpointer<WbFile, Idle, H>> =
        Arc::new(Checkpointer::new(Arc::new(pool), Idle, &meta_0(), 0));
    let (inside, most) = (AtomicU32::new(0), Arc::new(AtomicU32::new(0)));
    let to = Arc::clone(&most);
    ckpt.set_hook(Some(Arc::new(move |at, _| match at {
        CkptPoint::Gated => {
            let n = inside.fetch_add(1, Ordering::SeqCst) + 1;
            to.fetch_max(n, Ordering::SeqCst);
        }
        CkptPoint::Done => {
            inside.fetch_sub(1, Ordering::SeqCst);
        }
        _ => {}
    })));
    let ask = || {
        let ckpt = Arc::clone(&ckpt);
        H::spawn(move || ckpt.checkpoint())
    };
    let both = [ask(), ask()];
    let mut ids = Vec::new();
    for one in both {
        ids.push(H::join(one)?.map_err(said)?);
    }
    ids.sort_unstable();
    match (&ids[..], most.load(Ordering::SeqCst)) {
        ([1, 2], 1) => Ok(()),
        (ids, most) => Err(format!("checkpoints {ids:?}, {most} at once")),
    }
}

/// §13: one checkpoint at a time.
#[test]
fn one_at_a_time() {
    let bounds = Bounds {
        explore: Explore::Pct {
            seed: 0xA7CA_0001,
            depth: FLOOR_PCT_DEPTH,
            executions: FLOOR_EXECUTIONS,
        },
        max_steps: 100_000,
    };
    if let Err(failure) = check(bounds, scenario::<Shuttle>) {
        panic!("{failure}");
    }
}

/// A store after two checkpoints, with commits for a third: images 2 and 3 are
/// the last two, and slots are pending.
fn after_two(fail: Option<usize>) -> (LogEnv, Arc<Work<LogEnv>>, Ckpt<LogEnv>) {
    let env = LogEnv::new(fail);
    let (work, ckpt) = Work::create(&env, Arc::new(|_| {})).unwrap();
    for k in 0..3 {
        for _ in 0..8 {
            work.commit(true).unwrap();
            work.apply().unwrap();
        }
        if k < 2 {
            assert_eq!(ckpt.checkpoint().unwrap(), k + 2);
        }
    }
    (env, work, ckpt)
}

/// The slots pending now.
fn pending(work: &Work<LogEnv>) -> Vec<u64> {
    (3..work.pool.slot_stats().unwrap().slot_count)
        .filter(|s| work.pool.slot_use(*s).unwrap() == SlotUse::Pending)
        .collect()
}

/// After checkpoint 3 failed with `class`: a next one is refused before its
/// first step and makes no call, and so is one of a checkpointer that takes
/// `meta` for durable, which no count of its own would stop.
fn refused(
    env: &LogEnv,
    work: &Arc<Work<LogEnv>>,
    ckpt: &Ckpt<LogEnv>,
    meta: &Meta,
    class: Sqlstate,
) -> Result<(), String> {
    if work.pool.poison().class() != Some(class) {
        return Err(format!("marked {:?}", work.pool.poison().class()));
    }
    let (calls, slots) = (env.calls(), pending(work));
    let other = Checkpointer::new(
        Arc::clone(&work.pool),
        Shared(Arc::clone(&work.side)),
        meta,
        BOOT,
    );
    for (which, c) in [("the same", ckpt), ("another", &other)] {
        let points = Arc::new(Mutex::new(Vec::new()));
        let to = Arc::clone(&points);
        c.set_hook(Some(Arc::new(move |at, _| lock(&to).push(at))));
        let next = c.checkpoint();
        if !matches!(&next, Err(StoreError::Stopped(c)) if *c == class) {
            return Err(format!("{which} checkpointer goes on: {next:?}"));
        }
        if !lock(&points).is_empty() || env.calls() != calls || pending(work) != slots {
            return Err(format!("{which} checkpointer ran {:?}", lock(&points)));
        }
    }
    Ok(())
}

/// Ruling 5 (verdict A-7b-E): each call between step 2 and the end of step 6
/// fails once, and so do step 4's check and step 6's release, which call
/// nothing; the next checkpoint is refused before its step 2.
#[test]
fn a_failed_checkpoint_is_the_last() {
    // The calls, from a run in which none fails.
    let (env, _, ckpt) = after_two(None);
    let span = Arc::new(Mutex::new(Vec::new()));
    let (to, disk) = (Arc::clone(&span), env.clone());
    ckpt.set_hook(Some(Arc::new(move |at, _| {
        if matches!(at, CkptPoint::ImageWritten | CkptPoint::Done) {
            lock(&to).push(disk.calls());
        }
    })));
    assert_eq!(ckpt.checkpoint().unwrap(), 4);
    let span = lock(&span).clone();
    let mut failed = Vec::new();
    for n in span[0]..span[1] {
        let (env, work, ckpt) = after_two(Some(n));
        let last = Arc::new(Mutex::new((CkptPoint::Gated, meta_0())));
        let to = Arc::clone(&last);
        ckpt.set_hook(Some(Arc::new(move |at, m| *lock(&to) = (at, m.clone()))));
        ckpt.checkpoint().expect_err("the call failed");
        let (at, meta) = lock(&last).clone();
        let what = env.ops().iter().find_map(|o| match o {
            Op::Failed(what, _) => Some(*what),
            _ => None,
        });
        let what = what.expect("the call was made");
        refused(&env, &work, &ckpt, &meta, Sqlstate::IoError)
            .unwrap_or_else(|e| panic!("call {n}, {what} after {at:?}: {e}"));
        println!("call {n}: {what}, after {at:?}");
        failed.push((at, what));
    }
    use CkptPoint::{ImageSynced, ImageWritten, MetaWritten, SlotsReleased};
    // Step 3, both copies of step 4, step 5, and step 6's recycling of two
    // segments, each in a turn that lists first; the last turn finds none.
    assert_eq!(
        failed,
        [
            (ImageWritten, "sync_all"),
            (ImageSynced, "write_at"),
            (ImageSynced, "write_at"),
            (MetaWritten, "sync_all"),
            (SlotsReleased, "list_dir"),
            (SlotsReleased, "rename"),
            (SlotsReleased, "sync_dir"),
            (SlotsReleased, "list_dir"),
            (SlotsReleased, "rename"),
            (SlotsReleased, "sync_dir"),
            (SlotsReleased, "list_dir"),
        ]
    );

    // The two that call nothing.
    for at_point in [CkptPoint::ImageSynced, CkptPoint::MetaSynced] {
        let (env, work, ckpt) = after_two(None);
        let last = Arc::new(Mutex::new(meta_0()));
        let (to, by) = (Arc::clone(&last), Arc::clone(&work));
        ckpt.set_hook(Some(Arc::new(move |at, m| {
            *lock(&to) = m.clone();
            if at != at_point {
                return;
            }
            if at == CkptPoint::ImageSynced {
                m.map_level = 0;
                return;
            }
            // A slot that image 3 stopped naming is pending already.
            let slot = (3..m.slot_count)
                .find(|s| by.pool.image_slot(*s).unwrap() == Some(ImageSlot::Superseded))
                .unwrap();
            by.pool.release_step6(&[slot]).unwrap();
        })));
        let e = ckpt.checkpoint().expect_err("it is refused");
        assert_eq!(e.sqlstate(), Sqlstate::InternalError, "{e:?}");
        let meta = lock(&last).clone();
        refused(&env, &work, &ckpt, &meta, Sqlstate::InternalError)
            .unwrap_or_else(|e| panic!("after {at_point:?}: {e}"));
    }
}

/// §9.2 item 4: a panic between two steps stops the store as an error does.
#[test]
fn a_panic_ends_the_last_checkpoint() {
    for point in [
        CkptPoint::Flipped,
        CkptPoint::WalSynced,
        CkptPoint::DataWritten,
        CkptPoint::MapWritten,
        CkptPoint::ImageWritten,
        CkptPoint::ImageSynced,
        CkptPoint::MetaWritten,
        CkptPoint::MetaSynced,
        CkptPoint::SlotsReleased,
        CkptPoint::Done,
    ] {
        let (env, work, ckpt) = after_two(None);
        let last = Arc::new(Mutex::new(meta_0()));
        let to = Arc::clone(&last);
        ckpt.set_hook(Some(Arc::new(move |at, m| {
            *lock(&to) = m.clone();
            assert!(at != point, "the test's panic");
        })));
        let before = work.pool.broadcast_count();
        catch_unwind(AssertUnwindSafe(|| ckpt.checkpoint())).expect_err("it panics");
        assert!(work.pool.broadcast_count() > before, "{point:?}");
        let meta = lock(&last).clone();
        refused(&env, &work, &ckpt, &meta, Sqlstate::InternalError)
            .unwrap_or_else(|e| panic!("after {point:?}: {e}"));
    }
}

/// A commit side whose call number `at` fails with `error`.
struct Odd {
    at: usize,
    error: fn() -> StoreError,
}

impl Odd {
    fn call(&self, n: usize) -> Result<(), StoreError> {
        if n == self.at {
            Err((self.error)())
        } else {
            Ok(())
        }
    }
}

impl CommitSide for Odd {
    fn applied(&self) -> Result<u64, StoreError> {
        self.call(0).and_then(|()| Idle.applied())
    }
    fn cut(&self, t: u64) -> Result<WalCut, StoreError> {
        self.call(1).and_then(|()| Idle.cut(t))
    }
    fn make_durable(&self, cut: &WalCut) -> Result<u64, StoreError> {
        self.call(2).and_then(|()| Idle.make_durable(cut))
    }
    fn recycle_below(&self, bound: u64) -> Result<(), StoreError> {
        self.call(3).and_then(|()| Idle.recycle_below(bound))
    }
}

/// §9.2 "No logical failures": an error of a class that poisons nowhere is an
/// engine invariant violation inside a checkpoint step, and a commit side that
/// has stopped stops the pool, with its class or, if that marks nothing, as an
/// invariant violation (card A-7c-A-F2; mutant STOPPED-UNMARKED).
#[test]
fn any_error_stops_the_store() {
    type Error = fn() -> StoreError;
    let errors: [(Error, Sqlstate); 8] = [
        (
            || StoreError::Parameter("x".into()),
            Sqlstate::InternalError,
        ),
        (
            || StoreError::Restart(Restart::FlipPending),
            Sqlstate::InternalError,
        ),
        (
            || StoreError::Stopped(Sqlstate::DiskFull),
            Sqlstate::DiskFull,
        ),
        (
            || StoreError::Stopped(Sqlstate::InvalidParameterValue),
            Sqlstate::InternalError,
        ),
        (
            || StoreError::Stopped(Sqlstate::ProgramLimitExceeded),
            Sqlstate::InternalError,
        ),
        (
            || StoreError::Stopped(Sqlstate::ObjectNotInPrerequisiteState),
            Sqlstate::InternalError,
        ),
        (|| StoreError::Corrupt("x".into()), Sqlstate::DataCorrupted),
        (
            || StoreError::OutOfMemory("x".into()),
            Sqlstate::OutOfMemory,
        ),
    ];
    for (error, class) in errors {
        for at in 0..4 {
            let (_, pool) = wb_pool::<StdPrimitives>(min_f(1), 4, 300, 1, H_MIN_TEST).unwrap();
            drop(s3_new_page(&pool, 1).unwrap());
            let pool = Arc::new(pool);
            let ckpt = Checkpointer::new(Arc::clone(&pool), Odd { at, error }, &meta_0(), 0);
            let e = ckpt.checkpoint().expect_err("it fails");
            assert_eq!(e.sqlstate(), class, "call {at}: {e:?}");
            assert_eq!(pool.poison().class(), Some(class), "call {at}: {e:?}");
            let next = ckpt.checkpoint();
            assert!(matches!(next, Err(StoreError::Stopped(c)) if c == class));
        }
    }
}

/// The places of meta 1's copies at 4096-byte pages (§2.2, §2.4).
const META_1: [u64; 2] = [8192, 1_052_672];

/// §9.2 item 4: a checkpoint that fails with nothing held broadcasts once its
/// guards are dropped, or a thread that waits for the gate or a frame sleeps for
/// ever. Mutant G-ERROR-NO-BROADCAST.
#[test]
fn a_failed_checkpoint_wakes_the_waiters() {
    for place in META_1 {
        let (file, pool) = wb_pool::<StdPrimitives>(min_f(1), 4, 300, 1, H_MIN_TEST).unwrap();
        drop(s3_new_page(&pool, 1).unwrap());
        let pool = Arc::new(pool);
        let ckpt = Checkpointer::new(Arc::clone(&pool), Idle, &meta_0(), 0);
        file.fail_write_at(Some(place));
        let before = pool.broadcast_count();
        let e = ckpt.checkpoint().expect_err("the write fails");
        assert_eq!(e.sqlstate(), Sqlstate::IoError, "{place}: {e:?}");
        assert!(pool.broadcast_count() > before, "the write at {place}");
    }
    for at in 0..4 {
        let (_, pool) = wb_pool::<StdPrimitives>(min_f(1), 4, 300, 1, H_MIN_TEST).unwrap();
        drop(s3_new_page(&pool, 1).unwrap());
        let pool = Arc::new(pool);
        let error = || StoreError::Corrupt("x".into());
        let ckpt = Checkpointer::new(Arc::clone(&pool), Odd { at, error }, &meta_0(), 0);
        let before = pool.broadcast_count();
        ckpt.checkpoint().expect_err("the side fails");
        assert!(pool.broadcast_count() > before, "the side's call {at}");
    }
}

/// §9.2 item 5: the mark is looked at before each of step 4's two writes. A
/// failure elsewhere that marks the store during the first leaves the second
/// unmade. Mutant G-MARK-ONE-COPY.
#[test]
fn a_mark_between_the_copies_stops_the_second() {
    let (file, pool) = wb_pool::<StdPrimitives>(min_f(1), 4, 300, 1, H_MIN_TEST).unwrap();
    drop(s3_new_page(&pool, 1).unwrap());
    let pool = Arc::new(pool);
    let ckpt = Checkpointer::new(Arc::clone(&pool), Idle, &meta_0(), 0);
    let made = Arc::new(Mutex::new(Vec::new()));
    let (to, poison) = (Arc::clone(&made), Arc::clone(pool.poison()));
    file.set_on_write(Some(Arc::new(move |slot, _| {
        let off = slot * 4096;
        if META_1.contains(&off) {
            lock(&to).push(off);
            poison.mark(Sqlstate::IoError);
        }
        Ok(())
    })));
    let out = ckpt.checkpoint();
    assert!(
        matches!(out, Err(StoreError::Stopped(Sqlstate::IoError))),
        "{out:?}"
    );
    assert_eq!(*lock(&made), [META_1[0]]);
}

/// A commit side that says what it was asked.
struct Asked(Arc<Mutex<Vec<&'static str>>>);

impl CommitSide for Asked {
    fn applied(&self) -> Result<u64, StoreError> {
        Idle.applied()
    }
    fn cut(&self, t: u64) -> Result<WalCut, StoreError> {
        Idle.cut(t)
    }
    fn make_durable(&self, cut: &WalCut) -> Result<u64, StoreError> {
        lock(&self.0).push("make_durable");
        Idle.make_durable(cut)
    }
    fn recycle_below(&self, bound: u64) -> Result<(), StoreError> {
        lock(&self.0).push("recycle_below");
        Idle.recycle_below(bound)
    }
}

/// §9.2 item 5: steps 1 and 6 look at the mark before they ask the WAL. The
/// group-commit writer looks again by itself; here the side does not.
#[test]
fn a_marked_store_asks_the_wal_nothing() {
    let all = ["make_durable", "recycle_below"];
    for (at_point, asked) in [
        (None, &all[..]),
        (Some(CkptPoint::Flipped), &[]),
        (Some(CkptPoint::SlotsReleased), &all[..1]),
    ] {
        let (_, pool) = wb_pool::<StdPrimitives>(min_f(1), 4, 300, 1, H_MIN_TEST).unwrap();
        drop(s3_new_page(&pool, 1).unwrap());
        let (pool, said) = (Arc::new(pool), Arc::new(Mutex::new(Vec::new())));
        let ckpt = Checkpointer::new(Arc::clone(&pool), Asked(Arc::clone(&said)), &meta_0(), 0);
        ckpt.set_hook(Some(Arc::new(move |at, _| {
            if Some(at) == at_point {
                pool.poison().mark(Sqlstate::IoError);
            }
        })));
        assert_eq!(
            ckpt.checkpoint().is_ok(),
            at_point.is_none(),
            "{at_point:?}"
        );
        assert_eq!(*lock(&said), asked, "{at_point:?}");
    }
}
