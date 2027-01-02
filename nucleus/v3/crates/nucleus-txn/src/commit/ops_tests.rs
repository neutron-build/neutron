//! Card B-1c-C: what the apply must refuse is refused before `admit` (B-1c-B-F1; verdict
//! B-1c-B), and the tests of the operations that need the crate's own: `step`'s errors seen
//! from inside, the early 23505's rule, and the RR put after the session's own delete.
//!
//! A child of `commit::tests`, declared there with `#[path]` beside `poison_tests.rs`, whose
//! fixtures it shares, and the hook of the commit path.
#![allow(clippy::indexing_slicing)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use nucleus_env::{Env, MemEnv};
use nucleus_mem::{Account, Capped};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::Primitives;
use nucleus_store::wal::writer::CommitMode;

use super::super::{At, CommitError, Txn, Txns};
use super::{
    Disk, Note, Std, Tight, base, disk, done, how, how_with, in_time, limits, mem, opts, plain,
    put, text, two_trees,
};
use crate::TxnError;
use crate::ops::{How, Isolation, Write};
use crate::row_locks::Otherwise;
use crate::wait::Session;
use crate::write_set::Change;

/// The store is opened again from what the disk holds, as a process after a power cut: the
/// frontier, or the open's refusal.
fn reopen(env: &Disk) -> Result<u64, String> {
    let files = env.now_there();
    Txns::<MemEnv, Std>::open(&plain(&files), &opts(), 4, 2)
        .map(|t| t.store().report.frontier)
        .map_err(text)
}

/// What [`beside_the_append`] answers: the commit's answer, whether the record was appended
/// (the refusal did not come before `admit`), and the commit beside it, if it ran.
struct Beside {
    answer: Result<Option<u64>, CommitError>,
    appended: bool,
    beside: Option<Result<Option<u64>, CommitError>>,
}

/// One commit, with another session's `on` commit beside it: the moment the record is appended
/// (the hook at `Stamped`), the other session commits on its own thread, and this one goes on
/// once that commit is at `Told`, its sync over. So a record that reached the apply is durable
/// when the apply refuses it: that is the state of B-1c-B-F1, where the next open replays the
/// refusal and does not open again. In a correct build the hook is never reached, since the
/// refusal comes before `admit`.
fn beside_the_append(t: &Arc<Txns<Disk, Std>>, txn: Txn<'_, Disk, Std>) -> Beside {
    let n = txn.id.n;
    let appended = Arc::new(AtomicBool::new(false));
    type Joined = Option<std::thread::JoinHandle<Result<Option<u64>, CommitError>>>;
    let beside: Arc<std::sync::Mutex<Joined>> = Arc::new(std::sync::Mutex::new(None));
    let (to, from) = mpsc::channel::<()>();
    let told = std::sync::Mutex::new(from);
    {
        let (store, appended, beside, to) = (
            Arc::clone(t),
            Arc::clone(&appended),
            Arc::clone(&beside),
            Arc::new(std::sync::Mutex::new(to)),
        );
        let hook: Arc<dyn Fn(u64, At) + Send + Sync> = Arc::new(move |at_n, at| {
            if at_n == n && matches!(at, At::Stamped(_)) {
                appended.store(true, Ordering::SeqCst);
                let t = Arc::clone(&store);
                let mut beside = beside.lock().unwrap();
                assert!(beside.is_none(), "the commit beside was begun twice");
                *beside = Some(std::thread::spawn(move || {
                    let mut s = match t.session() {
                        Ok(s) => s,
                        Err(e) => return Err(CommitError::Aborted(e)),
                    };
                    let mut txn = match t.begin(&mut s, &how(&mem(), &mem())) {
                        Ok(txn) => txn,
                        Err(e) => return Err(CommitError::Aborted(e)),
                    };
                    if let Err(e) = put(
                        &mut txn,
                        2,
                        b"beside",
                        Change::Write {
                            value: b"b",
                            key_changed: false,
                        },
                    ) {
                        return Err(CommitError::Aborted(e));
                    }
                    txn.commit_as(CommitMode::On)
                }));
                // This commit goes on once the other is at `Told`, its sync over; capped at 60 s.
                if told
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(60))
                    .is_err()
                {
                    panic!("the commit beside did not reach Told in 60 s");
                }
            }
            if at_n != n && at == At::Told {
                let _ = to.lock().unwrap().send(());
            }
        });
        *t.hook.lock().unwrap() = Some(hook);
    }
    let answer = txn.commit_as(CommitMode::On);
    *t.hook.lock().unwrap() = None;
    let beside = beside
        .lock()
        .unwrap()
        .take()
        .map(|joined| joined.join().expect("the thread beside"));
    Beside {
        answer,
        appended: appended.load(Ordering::SeqCst),
        beside,
    }
}

/// What one refusal left: everything a failure has to say.
#[derive(Debug)]
struct After {
    /// What the commit answered.
    answer: Result<Option<u64>, CommitError>,
    /// Whether the record was appended: the refusal did not come before `admit`.
    appended: bool,
    /// What the commit beside it answered, if it ran.
    beside: Option<Result<Option<u64>, CommitError>>,
    /// Whether the WAL moved.
    moved: bool,
    /// A commit of the store afterwards: the store goes on.
    next: Result<Option<u64>, String>,
    /// The next open.
    opened: Result<u64, String>,
}

impl After {
    /// The refusal as the card asks for it: told aborted with XX001, nothing appended, the WAL
    /// at rest, the store going on and opening again.
    fn is_right(&self) -> bool {
        matches!(
            &self.answer,
            Err(CommitError::Aborted(TxnError::Read {
                class: Sqlstate::DataCorrupted,
                ..
            }))
        ) && !self.appended
            && self.beside.is_none()
            && !self.moved
            && matches!(&self.next, Ok(Some(_)))
            && self.opened.is_ok()
    }
}

/// The transaction that `make` fills commits, the store is used once more, and it is opened
/// again after its handles are dropped, as a process's end drops them.
fn refused(
    make: impl FnOnce(&mut Txn<'_, Disk, Std>) -> Result<(), TxnError>,
) -> Result<After, String> {
    let env = Arc::new(disk::<Note>(base()));
    let t = Txns::<Disk, Std>::open(&env, &opts(), 4, 2).map_err(text)?;
    let wal = t.store().checkpointer.side();
    let before = wal.writer().position().map_err(text)?;
    let mut s = t.session().map_err(text)?;
    let mut txn = t.begin(&mut s, &how(&mem(), &mem())).map_err(text)?;
    make(&mut txn).map_err(text)?;
    let Beside {
        answer,
        appended,
        beside,
    } = beside_the_append(&t, txn);
    let moved = wal.writer().position().is_ok_and(|at| at != before);
    // The store goes on: a commit of another key afterwards.
    let next = (|| -> Result<Option<u64>, String> {
        let mut s = t.session().map_err(text)?;
        let mut txn = t.begin(&mut s, &how(&mem(), &mem())).map_err(text)?;
        put(
            &mut txn,
            1,
            b"after",
            Change::Write {
                value: b"a",
                key_changed: false,
            },
        )
        .map_err(text)?;
        txn.commit_as(CommitMode::On).map_err(text)
    })();
    drop(s);
    drop(t);
    let opened = reopen(&env);
    Ok(After {
        answer,
        appended,
        beside,
        moved,
        next,
        opened,
    })
}

/// A failure's text is printed before it fails the test, since a `TxnError` carries a static
/// text only.
fn said(e: String) -> TxnError {
    eprintln!("{e}");
    TxnError::Limits("a case failed; its text is above")
}

/// What the apply must refuse is refused before `admit` (card B-1c-B-F1; mutants
/// LIMITS-OF-THE-CALLER and TREE-UNLOOKED). (a) A tree that is not there, by an entry delete,
/// which never reads the store: told aborted, XX001; the WAL has not moved; the store goes on,
/// commits, and opens again. With the look left out the record is appended, the other session's
/// sync makes it durable, the apply refuses it, and the next open replays it and fails: the
/// test's hook makes that state, and a failure prints what the open said. (b) A caller's page
/// size that is larger, with a key that is too long for the store's page and not for the
/// caller's: `begin` refuses it with 22023 before anything has happened, and the session works
/// afterwards.
#[test]
fn t_refused_before_the_append() {
    done(in_time(
        "t_refused_before_the_append",
        || -> Result<(), TxnError> {
            let after =
                refused(|txn| put(txn, 77, b"k", Change::Delete { moved: false })).map_err(said)?;
            assert!(after.is_right(), "a delete entry in tree 77: {after:?}");
            Ok(())
        },
    ));
    done(in_time(
        "t_refused_before_the_append, the page size",
        || -> Result<(), TxnError> { callers_page().map_err(said) },
    ));
}

/// Case (b): the caller's page size.
fn callers_page() -> Result<(), String> {
    let env = Arc::new(disk::<Note>(base()));
    let t = Txns::<Disk, Std>::open(&env, &opts(), 4, 2).map_err(text)?;
    let (ws, lm) = (Capped::new(1 << 20, None), Capped::new(1 << 20, None));
    let mut big = how_with(
        limits(),
        &(Arc::clone(&ws) as Arc<dyn Account>),
        &(Arc::clone(&lm) as Arc<dyn Account>),
    );
    big.limits.page_size = 8192;
    let mut s = t.session().map_err(text)?;
    // What the store went through where `begin` did not refuse: the mutant's path, with its
    // own borrows, so that the session is free afterwards.
    let taken = (|| -> Result<(), String> {
        let mut txn = match t.begin(&mut s, &big) {
            Ok(txn) => txn,
            Err(e @ TxnError::Limits(_)) => {
                let _ = e;
                return Ok(());
            }
            Err(e) => return Err(format!("another refusal: {e:?}")),
        };
        // The caller's page size was taken (mutant LIMITS-OF-THE-CALLER). The key passes the
        // write set by the caller's page size, and the apply refuses it by the store's.
        let key = [b'k'; 500];
        let wrote = put(
            &mut txn,
            1,
            &key,
            Change::Write {
                value: b"v",
                key_changed: false,
            },
        )
        .map_err(text);
        let Beside {
            answer,
            appended,
            beside,
        } = beside_the_append(&t, txn);
        Err(format!(
            "the write {wrote:?}; the commit {answer:?}, appended {appended}, beside {beside:?}"
        ))
    })();
    if let Err(went) = taken {
        drop(s);
        drop(t);
        let opened = reopen(&env);
        return Err(format!(
            "begin took the caller's page size: {went}; the next open {opened:?}"
        ));
    }
    if (ws.used(), lm.used()) != (0, 0) {
        return Err("a charge was made for a transaction that was not begun".into());
    }
    // The session is as it was: it begins a transaction and ends it.
    let txn = t.begin(&mut s, &how(&mem(), &mem())).map_err(text)?;
    txn.rollback();
    drop(s);
    drop(t);
    reopen(&env).map(|_| ())
}

/// An account that counts what it is charged, and refuses every charge once told to: the
/// commit path's `Tight`. Both accounts of a transaction of these tests are one, so that what
/// is charged is read at any moment.
type Meter = Arc<Tight>;

fn meter() -> Meter {
    Arc::new(Tight {
        used: std::sync::atomic::AtomicUsize::new(0),
        refuse: AtomicBool::new(false),
    })
}

/// A commit of one row through the crate's own helpers: what a test puts into the store.
fn commit_put<E, P>(
    t: &Arc<Txns<E, P>>,
    s: &mut Session<E, P>,
    tree: u64,
    key: &[u8],
) -> Result<(), TxnError>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    let mut txn = t.begin(s, &how(&mem(), &mem()))?;
    put(
        &mut txn,
        tree,
        key,
        Change::Write {
            value: b"v",
            key_changed: false,
        },
    )?;
    txn.commit_as(CommitMode::On).map_err(said_commit)?;
    Ok(())
}

/// How a transaction of `t_step_leaves_nothing` is begun: on its two meters, at the isolation
/// `rr` chooses.
fn on(ws: &Meter, lm: &Meter, rr: bool) -> How {
    let mut how = how_with(
        limits(),
        &(Arc::clone(ws) as Arc<dyn Account>),
        &(Arc::clone(lm) as Arc<dyn Account>),
    );
    how.isolation = if rr {
        Isolation::RepeatableRead
    } else {
        Isolation::ReadCommitted
    };
    how
}

/// What must be as before a failed `step`: the lock table's entries and trees, and the write
/// set's data layers and bytes. (The lock table's directory keeps a tree until the transaction's
/// purge, so it is not compared.)
fn table(x: &Txn<'_, MemEnv, Std>) -> (usize, usize, usize) {
    (x.txns.locks.entries(), x.writes.rows(), x.writes.bytes())
}

/// Each error of `step` (23505, 40001, 0A000, 27000, 54000, 53200 of either account) leaves
/// the lock table, the layers and both accounts as they were (I-UNDO-ACQUIRE; mutant
/// ACQUIRE-LEAK, at an error): the acquire is undone, nothing is charged, and no layer stays.
/// `step` is called in the crate, so that the transaction is still open to look at. The
/// failing step is made twice: the lock table and the write set are as before the first, and
/// the accounts as after it, since the first acquire of a transaction pays for its lists'
/// buffers, which go with the transaction (card B-1b-A).
#[test]
fn t_step_leaves_nothing() {
    use crate::ops::step::{End, Op};
    // The failing step twice, and what must be as before.
    fn twice(
        x: &mut Txn<'_, MemEnv, Std>,
        st: &crate::ops::Statement<MemEnv, Std>,
        key: &[u8],
        op: Op<'_>,
        code: &'static str,
        ws: &Meter,
        lm: &Meter,
    ) -> Result<(), TxnError> {
        let before = table(x);
        let ws_before = ws.used.load(Ordering::SeqCst);
        let mut account = None;
        for _ in 0..2 {
            let e = x
                .step(st, 1, key, op, Otherwise::Wait)
                .err()
                .unwrap_or_else(|| panic!("the step went on: {op:?}"));
            assert_eq!(e.sqlstate(), code, "{op:?}");
            assert_eq!(table(x), before, "after a {code}: {op:?}");
            assert_eq!(
                ws.used.load(Ordering::SeqCst),
                ws_before,
                "ws_mem after a {code}"
            );
            // The lists' buffers were paid by the first acquire; the second changes nothing.
            if let Some(account) = account {
                assert_eq!(
                    lm.used.load(Ordering::SeqCst),
                    account,
                    "lock_mem after the second {code}"
                );
            }
            account = Some(lm.used.load(Ordering::SeqCst));
        }
        Ok(())
    }
    done(in_time(
        "t_step_leaves_nothing",
        || -> Result<(), TxnError> {
            let put = Op::Write(Write::Put {
                value: b"v",
                key_changed: false,
            });
            let fresh = || -> Result<Arc<Txns<MemEnv, Std>>, TxnError> {
                let env = Arc::new(MemEnv::new(7));
                two_trees::<MemEnv, Std>(&env, 4, 2).map_err(|_| TxnError::Limits("the store"))
            };
            // (a) 23505: an insert over a live row. Its acquire made a new entry: undone.
            {
                let t = fresh()?;
                let (ws, lm) = (meter(), meter());
                let mut a = t.session()?;
                commit_put(&t, &mut a, 1, b"a")?;
                let mut x = t.begin(&mut a, &on(&ws, &lm, false))?;
                let st = x.statement()?;
                twice(
                    &mut x,
                    &st,
                    b"a",
                    Op::Write(Write::Insert { value: b"1" }),
                    "23505",
                    &ws,
                    &lm,
                )?;
                drop(x);
            }
            // (b), (c): a put over a version newer than the snapshot, 40001 at RR and 0A000 at RC.
            // Another session commits the row after the statement's snapshot.
            for rr in [true, false] {
                let t = fresh()?;
                let (ws, lm) = (meter(), meter());
                let mut a = t.session()?;
                commit_put(&t, &mut a, 1, b"a")?;
                let mut x = t.begin(&mut a, &on(&ws, &lm, rr))?;
                let st = x.statement()?;
                let mut b = t.session()?;
                commit_put(&t, &mut b, 1, b"a")?;
                twice(
                    &mut x,
                    &st,
                    b"a",
                    put,
                    if rr { "40001" } else { "0A000" },
                    &ws,
                    &lm,
                )?;
                drop(x);
            }
            // (d) 27000: an outer statement writes what a later one wrote; the key is held already.
            {
                let t = fresh()?;
                let (ws, lm) = (meter(), meter());
                let mut a = t.session()?;
                let mut x = t.begin(&mut a, &on(&ws, &lm, false))?;
                let outer = x.statement()?;
                let later = x.statement()?;
                assert_eq!(x.step(&later, 1, b"a", put, Otherwise::Wait)?, End::Applied);
                twice(&mut x, &outer, b"a", put, "27000", &ws, &lm)?;
                drop(x);
            }
            // (e) 54000: a key of 9,000 bytes, refused by the write set after the acquire.
            {
                let t = fresh()?;
                let (ws, lm) = (meter(), meter());
                let mut a = t.session()?;
                let mut x = t.begin(&mut a, &on(&ws, &lm, false))?;
                let st = x.statement()?;
                let long = vec![b'k'; 9_000];
                twice(&mut x, &st, &long, put, "54000", &ws, &lm)?;
                drop(x);
            }
            // (f), (g): 53200 of either account. The write set's charge is refused after the
            // acquire; the entry's price inside it.
            for (refuse_ws, refuse_lm) in [(true, false), (false, true)] {
                let t = fresh()?;
                let (ws, lm) = (meter(), meter());
                let mut a = t.session()?;
                let mut x = t.begin(&mut a, &on(&ws, &lm, false))?;
                let st = x.statement()?;
                ws.refuse.store(refuse_ws, Ordering::SeqCst);
                lm.refuse.store(refuse_lm, Ordering::SeqCst);
                twice(&mut x, &st, b"a", put, "53200", &ws, &lm)?;
                drop(x);
            }
            Ok(())
        },
    ));
}

/// The early 23505's last test (K-6), on the small function: the newest version live at or
/// below `visible_ts` yes; live above it no; a tombstone and none no (mutant BUSY-UNSEEN).
/// And through the store: a live row answers yes; with a lower commit held before its apply
/// by the hook, a row applied above `visible_ts` answers no; a key that was never written no.
#[test]
fn t_busy_rule() {
    use crate::newest::Newest;
    use crate::ops::step::live_at;
    for (newest, visible, want) in [
        (Newest::None, 0, false),
        (Newest::None, 7, false),
        (Newest::Tombstone { ts: 1 }, 7, false),
        (Newest::Tombstone { ts: 9 }, 7, false),
        (Newest::Live { ts: 1 }, 7, true),
        (Newest::Live { ts: 7 }, 7, true),
        (Newest::Live { ts: 8 }, 7, false),
        (Newest::Live { ts: 9 }, 7, false),
    ] {
        assert_eq!(
            live_at(newest, visible),
            want,
            "{newest:?} at visible_ts {visible}"
        );
    }
    done(in_time("t_busy_rule", || -> Result<(), TxnError> {
        let env = Arc::new(MemEnv::new(7));
        let t = two_trees::<MemEnv, Std>(&env, 4, 2).map_err(|_| TxnError::Limits("the store"))?;
        let mut a = t.session()?;
        commit_put(&t, &mut a, 1, b"a")?;
        assert!(t.live_committed(1, b"a")?, "a live row");
        assert!(
            !t.live_committed(1, b"never")?,
            "a key that was never written"
        );
        // A commits on its own thread and is held before its apply: the hook says so and
        // waits for the test. B commits `b` on another thread: applied and done, but
        // `visible_ts` stays below it while A stands.
        let (held_to, held_from) = mpsc::channel::<()>();
        let (told_to, told_from) = mpsc::channel::<()>();
        let c_n: Arc<std::sync::Mutex<Option<u64>>> = Arc::new(std::sync::Mutex::new(None));
        // The hook waits on `let_from`; the test lets go with `let_to`.
        let (let_to, let_from) = mpsc::channel::<()>();
        let let_from = Arc::new(std::sync::Mutex::new(let_from));
        {
            let (c_n, held_to, told_to, let_from) = (
                Arc::clone(&c_n),
                Arc::new(std::sync::Mutex::new(held_to)),
                Arc::new(std::sync::Mutex::new(told_to)),
                Arc::clone(&let_from),
            );
            *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
                let mine = c_n.lock().unwrap().is_some_and(|mine| mine == n);
                if mine && at == At::Applying(0) {
                    let _ = held_to.lock().unwrap().send(());
                    let _ = let_from
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(60));
                }
                if !mine && at == At::Told {
                    let _ = told_to.lock().unwrap().send(());
                }
            }));
        }
        let commit = |t: Arc<Txns<MemEnv, Std>>,
                      key: &'static [u8],
                      n: Arc<std::sync::Mutex<Option<u64>>>| {
            std::thread::spawn(move || -> Result<(), TxnError> {
                let mut s = t.session()?;
                let mut txn = t.begin(&mut s, &how(&mem(), &mem()))?;
                *n.lock().unwrap() = Some(txn.id.n);
                put(
                    &mut txn,
                    1,
                    key,
                    Change::Write {
                        value: b"v",
                        key_changed: false,
                    },
                )?;
                txn.commit_as(CommitMode::On)
                    .map(|_| ())
                    .map_err(said_commit)
            })
        };
        let a_thread = commit(Arc::clone(&t), b"low", Arc::clone(&c_n));
        held_from
            .recv_timeout(Duration::from_secs(20))
            .map_err(|_| TxnError::Limits("A was not held"))?;
        let b_thread = commit(Arc::clone(&t), b"b", Arc::new(std::sync::Mutex::new(None)));
        told_from
            .recv_timeout(Duration::from_secs(20))
            .map_err(|_| TxnError::Limits("B did not reach Told"))?;
        let visible = t.timeline().visible_ts();
        assert!(
            t.live_committed(1, b"a")?,
            "the row at or below visible_ts {visible}"
        );
        // A has the ts above `visible_ts`, held; B the one above A's, applied and done.
        assert_eq!(t.newest(1, b"low")?, Newest::None, "A is not applied");
        assert_eq!(t.newest(1, b"b")?, Newest::Live { ts: visible + 2 });
        assert!(
            !t.live_committed(1, b"b")?,
            "a row applied above visible_ts"
        );
        // Let go: A is applied, and B's commit returns.
        let_to
            .send(())
            .map_err(|_| TxnError::Limits("A was gone"))?;
        *t.hook.lock().unwrap() = None;
        a_thread
            .join()
            .map_err(|_| TxnError::Limits("A's thread"))??;
        b_thread
            .join()
            .map_err(|_| TxnError::Limits("B's thread"))??;
        assert!(t.live_committed(1, b"b")?, "the row once visible");
        Ok(())
    }));
}

/// A commit's error as the test's own type.
fn said_commit(e: CommitError) -> TxnError {
    match e {
        CommitError::Aborted(e) | CommitError::Unknown(e) => e,
    }
}

/// The same tree through the operations, by each kind of write (card B-1c-C, step 3): an
/// insert, a put and a delete meet the tree in the newest probe, under the lock, and are
/// refused there, XX001; an entry delete never reads the store, and is refused by the commit's
/// look before `admit` (mutant TREE-UNLOOKED). Each ends its transaction, the WAL is at rest,
/// and the store goes on.
#[test]
fn t_refused_before_the_append_by_each_write() {
    use crate::ops::Done;
    in_time(
        "t_refused_before_the_append_by_each_write",
        || -> Result<(), String> {
            let env = Arc::new(MemEnv::new(7));
            let t = two_trees::<MemEnv, Std>(&env, 4, 2).map_err(text)?;
            let wal = t.store().checkpointer.side();
            let before = wal.writer().position().map_err(text)?;
            let mut s = t.session().map_err(text)?;
            let read = |e: &TxnError| {
                matches!(
                    e,
                    TxnError::Read {
                        class: Sqlstate::DataCorrupted,
                        ..
                    }
                ) && e.sqlstate() == "XX001"
            };
            for write in [
                Write::Insert { value: b"1" },
                Write::Put {
                    value: b"1",
                    key_changed: false,
                },
                Write::Delete { moved: false },
            ] {
                let mut x = t.begin(&mut s, &how(&mem(), &mem())).map_err(text)?;
                let st = x.statement().map_err(text)?;
                let e = x
                    .write(&st, 77, b"k", write)
                    .err()
                    .unwrap_or_else(|| panic!("{write:?} went into a tree that is not there"));
                assert!(read(&e), "{write:?}: {e:?}");
                assert_eq!(x.commit().err().map(|c| c.sqlstate()), Some("25P02"));
            }
            let mut x = t.begin(&mut s, &how(&mem(), &mem())).map_err(text)?;
            let st = x.statement().map_err(text)?;
            assert_eq!(
                x.write(&st, 77, b"k", Write::DeleteEntry),
                Ok(Done::Applied)
            );
            let e = x.commit().unwrap_err();
            assert!(
                matches!(&e, CommitError::Aborted(e) if read(e)),
                "an entry delete into tree 77: {e:?}"
            );
            assert_eq!(
                wal.writer().position().map_err(text)?,
                before,
                "the WAL moved"
            );
            assert_eq!(
                t.store().pool.poison().class(),
                None,
                "the store was marked"
            );
            // The store goes on.
            let mut x = t.begin(&mut s, &how(&mem(), &mem())).map_err(text)?;
            let st = x.statement().map_err(text)?;
            assert_eq!(
                x.write(
                    &st,
                    1,
                    b"a",
                    Write::Put {
                        value: b"v",
                        key_changed: false
                    }
                )
                .map_err(text)?,
                Done::Applied
            );
            x.commit().map_err(text)?;
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("t_refused_before_the_append_by_each_write: {e}"));
}

/// C-T0 §3.4 "No 40001 against your own delete" (mutant ACK-BEFORE-VISIBLE). `rounds` rounds:
/// a session deletes a key and commits, then begins a REPEATABLE READ transaction and puts the
/// key: never 40001, since the ack waits for `visible_ts ≥ c` and the snapshot is at or above
/// the tombstone. At random, one round in eight, a lower commit of another session is held
/// before its apply by the hook and let go by a third thread: the delete's commit waits for
/// its visibility behind it, and without that wait its own tombstone would be above the next
/// snapshot. How many rounds had a commit held is told: some must.
fn own_delete(rounds: usize, seed: u64) -> Result<usize, TxnError> {
    use crate::ops::step::Op;
    let env = Arc::new(MemEnv::new(7));
    let t = two_trees::<MemEnv, Std>(&env, 8, 4).map_err(|_| TxnError::Limits("the store"))?;
    let (mut rng, mut held) = (seed | 1, 0usize);
    let mut a = t.session()?;
    for _ in 0..rounds {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let lower = if rng % 8 == 0 {
            // C commits on its own thread; the hook holds it at `Applying(0)` until the test.
            let (held_to, held_from) = mpsc::channel::<()>();
            let (let_to, let_from) = mpsc::channel::<()>();
            let c_n: Arc<std::sync::Mutex<Option<u64>>> = Arc::new(std::sync::Mutex::new(None));
            {
                let (c_n, held_to, let_from) = (
                    Arc::clone(&c_n),
                    Arc::new(std::sync::Mutex::new(held_to)),
                    Arc::new(std::sync::Mutex::new(let_from)),
                );
                *t.hook.lock().unwrap() = Some(Arc::new(move |n, at| {
                    if c_n.lock().unwrap().is_some_and(|mine| mine == n) && at == At::Applying(0) {
                        let _ = held_to.lock().unwrap().send(());
                        let _ = let_from
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(60));
                    }
                }));
            }
            let t2 = Arc::clone(&t);
            let c = std::thread::spawn(move || -> Result<(), TxnError> {
                let mut s = t2.session()?;
                let mut txn = t2.begin(&mut s, &how(&mem(), &mem()))?;
                *c_n.lock().unwrap() = Some(txn.id.n);
                put(
                    &mut txn,
                    2,
                    b"other",
                    Change::Write {
                        value: b"o",
                        key_changed: false,
                    },
                )?;
                txn.commit_as(CommitMode::On)
                    .map(|_| ())
                    .map_err(said_commit)
            });
            held_from
                .recv_timeout(Duration::from_secs(20))
                .map_err(|_| TxnError::Limits("the lower commit was not held"))?;
            // The third thread lets it go.
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(2));
                let _ = let_to.send(());
            });
            Some(c)
        } else {
            None
        };
        // A deletes `k` and commits; behind the lower commit, it waits for its visibility.
        let mut x = t.begin(&mut a, &how(&mem(), &mem()))?;
        let st = x.statement()?;
        x.step(
            &st,
            1,
            b"k",
            Op::Write(Write::Delete { moved: false }),
            Otherwise::Wait,
        )?;
        x.commit_as(CommitMode::On).map_err(said_commit)?;
        // A begins REPEATABLE READ and puts `k`: never 40001.
        let mut y = t.begin(&mut a, &how_rr())?;
        let st = y.statement()?;
        y.step(
            &st,
            1,
            b"k",
            Op::Write(Write::Put {
                value: b"v",
                key_changed: false,
            }),
            Otherwise::Wait,
        )?;
        y.rollback();
        if let Some(c) = lower {
            *t.hook.lock().unwrap() = None;
            c.join().map_err(|_| TxnError::Limits("C's thread"))??;
            held += 1;
        }
    }
    Ok(held)
}

/// [`how`] at REPEATABLE READ.
fn how_rr() -> How {
    How {
        isolation: Isolation::RepeatableRead,
        ..how(&mem(), &mem())
    }
}

/// The suite's part: 200 rounds, of which one in eight holds a lower commit. A mutant that
/// lets the ack go before the commit is visible fails at the first held round; the card's
/// 10,000 rounds are the ignored whole. Each round is a commit, which syncs the WAL.
#[test]
fn t_rr_put_after_own_delete() {
    let held = in_time("t_rr_put_after_own_delete", || own_delete(200, 0x5EED_0001))
        .unwrap_or_else(|e| panic!("t_rr_put_after_own_delete: {e:?}"));
    println!("t_rr_put_after_own_delete: 200 rounds, {held} with a lower commit held");
    assert!(held > 0, "no round held a lower commit");
}

/// The whole: the card's 10,000 rounds.
#[test]
#[ignore = "the whole of t_rr_put_after_own_delete: 10,000 rounds; the suite's part runs 200"]
fn t_rr_put_after_own_delete_full() {
    let held = in_time("t_rr_put_after_own_delete_full", || {
        own_delete(10_000, 0x5EED_0002)
    })
    .unwrap_or_else(|e| panic!("t_rr_put_after_own_delete_full: {e:?}"));
    println!("t_rr_put_after_own_delete_full: 10,000 rounds, {held} with a lower commit held");
    assert!(held > 0, "no round held a lower commit");
}
