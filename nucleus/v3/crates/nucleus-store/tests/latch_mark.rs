//! The poison mark in a frame latch's wait (card A-4c; S-STORE §9.2 items 3
//! and 4, §15 I-FAIL-STOP), at the latch: `LatchCore::withdraw` (R5),
//! `Latch::latch_with` and `Latch::broadcast` (W8), with no pool. The pool's
//! own forms are `tests/fs_harness.rs`'s.
//!
//! The mark is an atomic of the sync layer, set as `crate::poison` sets it,
//! before the broadcast, so the model checker schedules it as store code's.
//!
//! - `latch_withdraw_core`: R5's exact answers on [`LatchCore`]: the whole
//!   queue leaves, the holders and a batch's uncollected members stay, a
//!   second withdrawal changes nothing, the capacity comes back, the seqs
//!   wrap. Mutants WITHDRAW-DROPS-HANDED, WITHDRAW-STALE-SEQ, WITHDRAW-TAIL.
//! - `latch_batch_at_once`: R3 grants the head's whole run of shared requests
//!   at one instant (follow-up A-3b-F1-F2). Mutant BATCH-OF-ONE.
//! - `latch_mark_wakeup`: one waiter against the poisoner, under a holder that
//!   lets go only once the waiter has returned, so nothing but the broadcast
//!   ends the wait. Mutants POISON-LOST-WAKEUP, BROADCAST-BEFORE-MARK,
//!   BROADCAST-NO-MUTEX, WITHDRAW-NOT.
//! - `latch_mark_two`: two waiters, both asleep when the mark is made; the
//!   broadcast wakes both, and they withdraw in either order. Mutant
//!   BROADCAST-ONE.
//! - `latch_mark_withdrawn` (card A-4c-F1): a request that comes between the
//!   mark and the broadcast empties the queue while a waiter sleeps, and the
//!   broadcast wakes it all the same. Mutant BROADCAST-IF-WAITING.
//! - `latch_mark_handed`: a shared batch granted by one member, which makes
//!   the mark and is gone before the other looks: the other still takes its
//!   hold. Mutant MARK-BEFORE-GRANT.
//!
//! Every search ends within the cap, so every form is exhaustive (§15).

use nucleus_store_testkit as harness;

use std::cell::RefCell;
use std::sync::Arc;

use harness::{EXHAUSTIVE, EXHAUSTIVE_CAP, Harness, Shuttle, check};
use nucleus_store::StoreError;
use nucleus_store::latch::{Batch, Holders, Kind, Latch, LatchCore, LatchGuard, Mode, TryLatch};
use nucleus_store::sync::AtomicU64;

/// A check that answers with its text instead of panicking.
fn require(condition: bool, what: impl Into<String>) -> Result<(), String> {
    if condition { Ok(()) } else { Err(what.into()) }
}

/// A store error as text.
fn said<T>(result: Result<T, StoreError>) -> Result<T, String> {
    result.map_err(|error| format!("{error:?}"))
}

/// The error the test's mark answers.
fn marked() -> StoreError {
    StoreError::Invalid("the test's mark".to_string())
}

/// Whether `e` is [`marked`]'s.
fn is_marked(e: &StoreError) -> bool {
    matches!(e, StoreError::Invalid(text) if text == "the test's mark")
}

/// Queues `n` requests in `mode` and answers their seqs.
fn queued(c: &mut LatchCore, mode: Mode, n: usize) -> Result<Vec<u32>, String> {
    (0..n).map(|_| said(c.enqueue(mode))).collect()
}

/// `latch_withdraw_core`'s cases, each from a first seq whose queue wraps.
fn withdraw_core() -> Result<(), String> {
    for first in [0, u32::MAX - 1] {
        // (a) The second of three leaves: all three do, and the holder stays.
        let mut c = said(LatchCore::new_at(1, 3, first))?;
        c.grant_arrival(Mode::Exclusive);
        let s = queued(&mut c, Mode::Shared, 2)?;
        let x = queued(&mut c, Mode::Exclusive, 1)?;
        require(c.enqueue(Mode::Shared).is_err(), "(a): the queue is full")?;
        let (Some(&s0), Some(&s1), Some(&x0)) = (s.first(), s.get(1), x.first()) else {
            return Err("(a): three seqs".to_string());
        };
        c.withdraw(s1);
        require(c.waiting() == 0, "(a): the whole queue left")?;
        require(c.holders() == Holders::Exclusive, "(a): the holder stays")?;
        said(c.release(Mode::Exclusive))?;
        for seq in [s0, s1, x0] {
            require(!c.may_grant(seq), "(a): a withdrawn seq has no grant")?;
        }
        // (b) A later request is not one of them, and their own withdrawals
        // leave it queued; the capacity is back.
        c.grant_arrival(Mode::Shared);
        let later = queued(&mut c, Mode::Exclusive, 3)?;
        for seq in [s0, x0, s1] {
            c.withdraw(seq);
        }
        require(c.waiting() == 3, "(b): a stale withdrawal changes nothing")?;
        require(
            !c.admits(Mode::Shared, Kind::Blocking),
            "(b): the later writers block a new reader",
        )?;
        said(c.release(Mode::Shared))?;
        require(
            later.first().is_some_and(|&seq| c.may_grant(seq)),
            "(b): the later head takes its grant",
        )?;
        // (c) A batch's uncollected member keeps its hold when a request
        // behind the batch withdraws.
        let mut c = said(LatchCore::new_at(1, 4, first))?;
        c.grant_arrival(Mode::Exclusive);
        let s = queued(&mut c, Mode::Shared, 2)?;
        let x = queued(&mut c, Mode::Exclusive, 1)?;
        let (Some(&s0), Some(&s1), Some(&x0)) = (s.first(), s.get(1), x.first()) else {
            return Err("(c): three seqs".to_string());
        };
        said(c.release(Mode::Exclusive))?;
        said(c.grant_queued(s0))?;
        c.withdraw(x0);
        require(c.waiting() == 0, "(c): the writer left")?;
        require(c.holders() == Holders::Shared(2), "(c): both readers hold")?;
        c.withdraw(s1);
        require(c.may_grant(s1), "(c): a handed member still collects")?;
        require(
            said(c.grant_queued(s1))? == Batch { first: s1, len: 0 },
            "(c): its collection grants nothing new",
        )?;
        said(c.release(Mode::Shared))?;
        said(c.release(Mode::Shared))?;
        require(c.holders() == Holders::Free, "(c): the latch ends free")?;
    }
    Ok(())
}

#[test]
fn latch_withdraw_core() {
    withdraw_core().unwrap();
}

/// `latch_batch_at_once`: an exclusive holder, three readers, a writer, a
/// reader. After the holder's release each of the three may take its grant,
/// and the one that does, the last of them, makes all three holders before
/// either of the others has collected.
fn batch_at_once() -> Result<(), String> {
    let mut c = said(LatchCore::new(1, 5))?;
    c.grant_arrival(Mode::Exclusive);
    let run = queued(&mut c, Mode::Shared, 3)?;
    let writer = queued(&mut c, Mode::Exclusive, 1)?;
    let behind = queued(&mut c, Mode::Shared, 1)?;
    said(c.release(Mode::Exclusive))?;
    require(
        run.iter().all(|&seq| c.may_grant(seq)),
        "each reader of the head's run may take its grant",
    )?;
    require(
        !writer.iter().chain(&behind).any(|&seq| c.may_grant(seq)),
        "no request behind the run may",
    )?;
    let (Some(&first), Some(&last)) = (run.first(), run.last()) else {
        return Err("three seqs".to_string());
    };
    let batch = said(c.grant_queued(last))?;
    require(
        batch == Batch { first, len: 3 },
        format!("one grant takes the whole run, not {batch:?}"),
    )?;
    require(
        c.holders() == Holders::Shared(3) && c.waiting() == 2,
        format!(
            "three readers hold before two of them collect, not {:?}",
            c.holders()
        ),
    )
}

#[test]
fn latch_batch_at_once() {
    batch_at_once().unwrap();
}

/// A latch and the test's mark.
struct Marked<H: Harness> {
    latch: Latch<H>,
    mark: AtomicU64<H>,
}

impl<H: Harness> Marked<H> {
    /// A latch of `K` 1 for `capacity` waiters, unmarked.
    fn new(capacity: u32) -> Result<Arc<Self>, String> {
        Ok(Arc::new(Self {
            latch: said(Latch::new(1, capacity))?,
            mark: AtomicU64::new(0),
        }))
    }

    /// A blocking request in `mode` with the mark in its wait: its grant, or
    /// `None` when the mark ended it. `on_queued` runs once it is queued,
    /// holding nothing, and `on_park` under the latch's internal mutex just
    /// before each sleep, so whoever takes that mutex next finds it asleep.
    fn request(
        &self,
        mode: Mode,
        on_queued: impl FnOnce(),
        on_park: impl Fn(),
    ) -> Result<Option<LatchGuard<'_, H>>, String> {
        let mark = || match self.mark.load() {
            0 => Ok(()),
            _ => Err(marked()),
        };
        match self.latch.latch_with(mode, mark, on_queued, on_park) {
            Ok(guard) => Ok(Some(guard)),
            Err(e) if is_marked(&e) => Ok(None),
            Err(e) => Err(format!("a request ended with {e:?}")),
        }
    }

    /// §9.2 items 1 and 4: the mark, then the broadcast.
    fn poison(&self) {
        self.mark.store(1);
        self.latch.broadcast();
    }

    /// At the end the latch is free, nobody waits, and a try is granted.
    fn idle(&self) -> Result<(), String> {
        let info = said(self.latch.info())?;
        require(
            info.holders == Holders::Free && info.waiting == 0,
            format!("the latch ends as {info:?}"),
        )?;
        match said(self.latch.try_latch(Mode::Exclusive))? {
            TryLatch::Granted(guard) => said(guard.release()).map(|_| ()),
            TryLatch::Refused(_) => Err("a try on the idle latch was refused".to_string()),
        }
    }
}

/// One waiter in `mode` and the poisoner, unordered, under main's exclusive
/// hold, which ends only once the waiter has returned.
fn wakeup<H: Harness>(mode: Mode) -> Result<(), String> {
    let m = Marked::<H>::new(1)?;
    let hold = said(m.latch.latch(Mode::Exclusive))?;
    let w = Arc::clone(&m);
    let waiter = H::spawn(move || {
        w.request(mode, || {}, || {})
            .map(|granted| granted.is_some())
    });
    m.poison();
    require(
        !H::join(waiter)??,
        "a waiter was granted under main's exclusive hold",
    )?;
    said(hold.release())?;
    m.idle()
}

/// Main and a second thread asleep behind main's own exclusive hold, then the
/// poisoner: each of the three starts the next one as it goes to sleep.
fn two<H: Harness>() -> Result<(), String> {
    let m = Marked::<H>::new(2)?;
    let hold = said(m.latch.latch(Mode::Exclusive))?;
    let second = RefCell::new(None);
    let first = m.request(
        Mode::Exclusive,
        || {},
        || {
            let w = Arc::clone(&m);
            *second.borrow_mut() = Some(H::spawn(move || -> Result<bool, String> {
                let poisoner = RefCell::new(None);
                let granted = w.request(
                    Mode::Shared,
                    || {},
                    || {
                        let p = Arc::clone(&w);
                        *poisoner.borrow_mut() = Some(H::spawn(move || p.poison()));
                    },
                )?;
                H::join(poisoner.take().ok_or("the second waiter never slept")?)?;
                Ok(granted.is_some())
            }));
        },
    )?;
    require(first.is_none(), "main was granted under its own hold")?;
    let second = second.take().ok_or("main never slept")?;
    require(
        !H::join(second)??,
        "the second waiter was granted under main's hold",
    )?;
    said(hold.release())?;
    m.idle()
}

/// Main asleep behind its own exclusive hold; then the mark; a second request,
/// which finds the mark and withdraws the whole queue; then the broadcast.
fn withdrawn<H: Harness>() -> Result<(), String> {
    let m = Marked::<H>::new(2)?;
    let hold = said(m.latch.latch(Mode::Exclusive))?;
    let poisoner = RefCell::new(None);
    let mine = m.request(
        Mode::Exclusive,
        || {},
        || {
            let p = Arc::clone(&m);
            *poisoner.borrow_mut() = Some(H::spawn(move || -> Result<bool, String> {
                p.mark.store(1);
                let granted = p.request(Mode::Shared, || {}, || {})?.is_some();
                p.latch.broadcast();
                Ok(granted)
            }));
        },
    )?;
    require(mine.is_none(), "main was granted under its own hold")?;
    let poisoner = poisoner.take().ok_or("main never slept")?;
    require(
        !H::join(poisoner)??,
        "the second request was granted under main's hold",
    )?;
    said(hold.release())?;
    m.idle()
}

/// Main holds the latch exclusively, queues a shared request, lets the hold
/// go and looks at its request only once another reader has come and gone.
/// That reader's grant makes both of them holders, and it makes the mark.
fn handed<H: Harness>() -> Result<(), String> {
    let m = Marked::<H>::new(2)?;
    let hold = said(m.latch.latch(Mode::Exclusive))?;
    let r = Arc::clone(&m);
    let reader = H::spawn(move || -> Result<bool, String> {
        let Some(guard) = r.request(Mode::Shared, || {}, || {})? else {
            return Ok(false);
        };
        r.poison();
        said(guard.release())?;
        Ok(true)
    });
    let mut came = Err("main's request was never queued".to_string());
    let mine = m.request(
        Mode::Shared,
        || {
            came = said(hold.release()).and_then(|_| H::join(reader)?);
        },
        || {},
    )?;
    require(came?, "the other reader was not granted")?;
    let mine = mine.ok_or("a member of a granted batch lost its hold to the mark")?;
    said(mine.release())?;
    m.idle()
}

/// Runs `body` exhaustively and prints how many executions the search took.
fn exhaustive(
    name: &str,
    body: impl Fn() -> Result<(), String> + Send + Sync + 'static,
) -> Result<(), String> {
    let report = check(EXHAUSTIVE, body).map_err(|failure| format!("{name}: {failure}"))?;
    println!(
        "{name}: EXHAUSTIVE, {} executions (cap {EXHAUSTIVE_CAP})",
        report.executions
    );
    Ok(())
}

#[test]
fn latch_mark_wakeup() {
    exhaustive("latch_mark_wakeup X", || wakeup::<Shuttle>(Mode::Exclusive)).unwrap();
    exhaustive("latch_mark_wakeup S", || wakeup::<Shuttle>(Mode::Shared)).unwrap();
}

#[test]
fn latch_mark_two() {
    exhaustive("latch_mark_two", two::<Shuttle>).unwrap();
}

#[test]
fn latch_mark_withdrawn() {
    exhaustive("latch_mark_withdrawn", withdrawn::<Shuttle>).unwrap();
}

#[test]
fn latch_mark_handed() {
    exhaustive("latch_mark_handed", handed::<Shuttle>).unwrap();
}
