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

use nucleus_env::MemEnv;
use nucleus_mem::{Account, Capped};
use nucleus_store::poison::Sqlstate;
use nucleus_store::wal::writer::CommitMode;

use super::super::{At, CommitError, Txn, Txns};
use super::{
    Disk, Note, Std, base, disk, done, how, how_with, in_time, limits, mem, opts, plain, put, text,
};
use crate::TxnError;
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
