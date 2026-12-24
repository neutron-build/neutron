//! `t_append_section_leaf`, the tracker's form (S-STORE §15.1, §12.4; card
//! A-6c-B): a count of the sync layer's calls inside the append critical
//! section, per entry, and of the `Env` calls a reservation makes. Both must
//! be 0: a wait is one call, so any slack would hide one (APPEND-SECTION-IO).
//!
//! [`Tracked`] is the platform's primitives with the count in front. The
//! writer runs on one thread. The tracker itself is judged last, by every
//! kind of call made under a real guard of a type it takes for the section:
//! a tracker that saw nothing would pass everything else.

#![allow(missing_docs)]
// Test code: the workspace's unwrap/expect/panic allowance covers `#[test]`
// functions only, and the helpers below are called from them alone.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod wal_common;

use std::any::type_name;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use nucleus_env::MemEnv;
use nucleus_store::store::StoreError;
use nucleus_store::sync::{Condvar, Mutex, Poisoned, Primitives, StdPrimitives as Std, WaitEnd};
use nucleus_store::wal::append::Resume;
use nucleus_store::wal::segment::create_wal;
use nucleus_store::wal::writer::{CommitMode, Writer};
use nucleus_store::wal::{Body, Op, Record, TxnId};
use wal_common::*;

thread_local! {
    /// Entries this thread has made to the append critical section.
    static ENTRIES: Cell<usize> = const { Cell::new(0) };
    /// Whether this thread is inside it.
    static INSIDE: Cell<bool> = const { Cell::new(false) };
    /// The sync layer's calls this thread made inside it.
    static CALLS: Cell<usize> = const { Cell::new(0) };
}

/// The platform's primitives, counting. A mutex is the section's when what
/// it guards is the writer's `Section`.
struct Tracked;

/// A guard that says when its thread leaves the section.
struct Guard<'a, T: Send + 'a> {
    /// `None` only inside a wait.
    raw: Option<<Std as Primitives>::RawGuard<'a, T>>,
}

/// The one type of this name the writer's mutexes hold; the test asserts one
/// entry for each append, so a renamed type fails it.
fn is_section<T>() -> bool {
    type_name::<T>().ends_with("wal::writer::Section")
}

/// One call into the sync layer.
fn call() {
    if INSIDE.get() {
        CALLS.set(CALLS.get() + 1);
    }
}

/// A mutex taken: its guard, and an entry if it is the section's.
fn held<'a, T: Send>(raw: <Std as Primitives>::RawGuard<'a, T>) -> Guard<'a, T> {
    if is_section::<T>() {
        INSIDE.set(true);
        ENTRIES.set(ENTRIES.get() + 1);
    }
    Guard { raw: Some(raw) }
}

impl<T: Send> Drop for Guard<'_, T> {
    fn drop(&mut self) {
        // A wait took `raw` out: the thread comes back still inside.
        if self.raw.is_some() && is_section::<T>() {
            INSIDE.set(false);
        }
    }
}
impl<T: Send> Deref for Guard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.raw.as_ref().expect("held")
    }
}
impl<T: Send> DerefMut for Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.raw.as_mut().expect("held")
    }
}

impl Primitives for Tracked {
    type RawMutex<T: Send> = <Std as Primitives>::RawMutex<T>;
    type RawGuard<'a, T: Send + 'a> = Guard<'a, T>;
    type RawCondvar = <Std as Primitives>::RawCondvar;
    type RawAtomicU64 = <Std as Primitives>::RawAtomicU64;
    type RawRwCell<T: Send + Sync> = <Std as Primitives>::RawRwCell<T>;
    type RawReadGuard<'a, T: Send + Sync + 'a> = <Std as Primitives>::RawReadGuard<'a, T>;
    type RawWriteGuard<'a, T: Send + Sync + 'a> = <Std as Primitives>::RawWriteGuard<'a, T>;

    fn mutex_new<T: Send>(value: T) -> Self::RawMutex<T> {
        Std::mutex_new(value)
    }
    fn mutex_lock<T: Send>(m: &Self::RawMutex<T>) -> Result<Guard<'_, T>, Poisoned> {
        call();
        Std::mutex_lock(m).map(held)
    }
    fn mutex_try_lock<T: Send>(m: &Self::RawMutex<T>) -> Result<Option<Guard<'_, T>>, Poisoned> {
        call();
        Std::mutex_try_lock(m).map(|g| g.map(held))
    }
    fn condvar_new() -> Self::RawCondvar {
        Std::condvar_new()
    }
    fn condvar_wait<'a, T: Send>(
        c: &Self::RawCondvar,
        mut g: Self::RawGuard<'a, T>,
    ) -> Result<Self::RawGuard<'a, T>, Poisoned> {
        call();
        Std::condvar_wait(c, g.raw.take().expect("held")).map(held)
    }
    fn condvar_wait_timeout<'a, T: Send>(
        c: &Self::RawCondvar,
        mut g: Self::RawGuard<'a, T>,
        left: Duration,
    ) -> Result<(Self::RawGuard<'a, T>, WaitEnd), Poisoned> {
        call();
        Std::condvar_wait_timeout(c, g.raw.take().expect("held"), left).map(|(g, e)| (held(g), e))
    }
    fn condvar_notify_one(c: &Self::RawCondvar) {
        call();
        Std::condvar_notify_one(c);
    }
    fn condvar_notify_all(c: &Self::RawCondvar) {
        call();
        Std::condvar_notify_all(c);
    }
    fn atomic_u64_new(v: u64) -> Self::RawAtomicU64 {
        Std::atomic_u64_new(v)
    }
    fn atomic_u64_load(a: &Self::RawAtomicU64) -> u64 {
        call();
        Std::atomic_u64_load(a)
    }
    fn atomic_u64_store(a: &Self::RawAtomicU64, v: u64) {
        call();
        Std::atomic_u64_store(a, v);
    }
    fn atomic_u64_fetch_add(a: &Self::RawAtomicU64, v: u64) -> u64 {
        call();
        Std::atomic_u64_fetch_add(a, v)
    }
    fn atomic_u64_fetch_sub(a: &Self::RawAtomicU64, v: u64) -> u64 {
        call();
        Std::atomic_u64_fetch_sub(a, v)
    }
    fn atomic_u64_compare_exchange(a: &Self::RawAtomicU64, c: u64, n: u64) -> Result<u64, u64> {
        call();
        Std::atomic_u64_compare_exchange(a, c, n)
    }
    fn rwcell_new<T: Send + Sync>(value: T) -> Self::RawRwCell<T> {
        Std::rwcell_new(value)
    }
    fn rwcell_try_read<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawReadGuard<'_, T>>, Poisoned> {
        call();
        Std::rwcell_try_read(c)
    }
    fn rwcell_try_write<T: Send + Sync>(
        c: &Self::RawRwCell<T>,
    ) -> Result<Option<Self::RawWriteGuard<'_, T>>, Poisoned> {
        call();
        Std::rwcell_try_write(c)
    }
    fn yield_now() {
        call();
        Std::yield_now();
    }
}

fn record(n: u64, body: Body<'_>) -> Record<'_> {
    Record {
        txn: TxnId { boot: 1, n },
        body,
    }
}

/// A type the tracker takes for the writer's section, which is private.
mod wal {
    pub mod writer {
        pub struct Section;
    }
}

/// How many calls the tracker counts in `run`.
fn counted(run: impl FnOnce()) -> usize {
    let before = CALLS.get();
    run();
    CALLS.get() - before
}

/// The tracker is live: under a guard that `mutex_lock` gave out, each kind
/// of call counts once, and none does before it or after it.
fn tracker_is_live() {
    let section: Mutex<Tracked, _> = Mutex::new(wal::writer::Section);
    let turned: Condvar<Tracked> = Condvar::new();
    let other = Tracked::mutex_new(0u8);
    let word = Tracked::atomic_u64_new(0);
    let cell = Tracked::rwcell_new(0u8);
    let kinds: [(&str, &dyn Fn()); 12] = [
        ("lock", &|| drop(Tracked::mutex_lock(&other))),
        ("try_lock", &|| drop(Tracked::mutex_try_lock(&other))),
        ("notify_one", &|| turned.notify_one()),
        ("notify_all", &|| turned.notify_all()),
        ("load", &|| {
            let _ = Tracked::atomic_u64_load(&word);
        }),
        ("store", &|| Tracked::atomic_u64_store(&word, 1)),
        ("fetch_add", &|| {
            let _ = Tracked::atomic_u64_fetch_add(&word, 1);
        }),
        ("fetch_sub", &|| {
            let _ = Tracked::atomic_u64_fetch_sub(&word, 1);
        }),
        ("compare_exchange", &|| {
            let _ = Tracked::atomic_u64_compare_exchange(&word, 1, 2);
        }),
        ("try_read", &|| drop(Tracked::rwcell_try_read(&cell))),
        ("try_write", &|| drop(Tracked::rwcell_try_write(&cell))),
        ("yield", &Tracked::yield_now),
    ];
    for (kind, run) in kinds {
        assert_eq!(counted(run), 0, "{kind} outside the section");
        let guard = section.lock().expect("free");
        assert_eq!(counted(run), 1, "{kind} inside the section");
        drop(guard);
        assert_eq!(counted(run), 0, "{kind} after the section");
    }
    // The two waits, which come back inside. The other thread gets the mutex
    // only once the wait has given it up, so its notice is never early.
    for timed in [false, true] {
        let guard = section.lock().expect("free");
        std::thread::scope(|s| {
            s.spawn(|| {
                let _held = section.lock().expect("given up by the wait");
                turned.notify_one();
            });
            let mut back = None;
            let calls = counted(|| {
                back = Some(if timed {
                    let day = Duration::from_secs(86_400);
                    turned.wait_timeout(guard, day).expect("woken").0
                } else {
                    turned.wait(guard).expect("woken")
                });
            });
            assert_eq!(calls, 1, "a wait inside the section, timed: {timed}");
            assert_eq!(counted(Tracked::yield_now), 1, "inside after the wait");
            drop(back);
            assert_eq!(counted(Tracked::yield_now), 0, "outside again");
        });
    }
    // The card's form: the flag set by hand.
    INSIDE.set(true);
    let calls = counted(|| {
        drop(Tracked::mutex_lock(&other));
        Tracked::yield_now();
    });
    INSIDE.set(false);
    assert_eq!(calls, 2, "a lock and a yield");
}

/// Every kind of record, hopping and not, with no segment made but segment 0:
/// no reservation makes an `Env` call, none enters the section twice, and
/// none calls the sync layer inside it (§12.4 "Append"; APPEND-SECTION-IO).
#[test]
fn t_append_section_leaf() {
    let env = Arc::new(HookEnv::new(MemEnv::new(43)));
    create_wal(&*env, S).expect("create_wal");
    let fresh = Resume {
        append_pos: 0,
        prev_lsn: u64::MAX,
        prev_crc: 0,
        durable_end: 0,
    };
    let w: Writer<_, Tracked> =
        Writer::new(Arc::clone(&env), S, 1, fresh, 0, u64::MAX).expect("new");
    env.forget();
    // (kind, hopped) of every append.
    let mut met = BTreeSet::new();
    let mut ts = 0u64;
    for n in 1..=60u64 {
        // Lengths of 57 to 242 bytes: a `Commit` and a first `Chunk` that
        // grow, a `Chunk` of one length, a marker of its own.
        for (kind, bytes) in [
            ("commit", n * 3),
            ("first", n * 3),
            ("chunk", 138),
            ("marker", 0),
        ] {
            let bytes = vec![7u8; bytes as usize];
            let ops = vec![Op::Ddl { bytes: &bytes }];
            let (txn, body) = match kind {
                "commit" => (1000 + n, Body::Commit { commit_ts: 1, ops }),
                "first" => (n, Body::Chunk { seq: 0, ops }),
                "chunk" => (n, Body::Chunk { seq: 1, ops }),
                _ => (
                    n,
                    Body::CommitMarker {
                        commit_ts: 1,
                        nchunks: 2,
                    },
                ),
            };
            let rec = record(txn, body);
            let next_ts = || {
                ts += 1;
                Ok::<u64, StoreError>(ts)
            };
            let (entries, calls) = (ENTRIES.get(), CALLS.get());
            let done = match rec.body {
                Body::Chunk { .. } => w.append_chunk(&rec),
                _ => w.append_commit(&rec, next_ts).map(|(done, _)| done),
            }
            .expect("append");
            assert_eq!(
                ENTRIES.get() - entries,
                1,
                "{kind} {n}: one entry, its hop included"
            );
            assert_eq!(CALLS.get() - calls, 0, "{kind} {n}: a call inside it");
            assert_eq!(env.log(), vec![], "{kind} {n}: a reservation did I/O");
            met.insert((kind, done.segment_end.is_some()));
        }
    }
    assert_eq!(met.len(), 8, "every kind hopped and did not: {met:?}");
    // What was reserved is a stream the writer can write.
    w.commit(w.position().unwrap(), CommitMode::On).unwrap();
    tracker_is_live();
}
