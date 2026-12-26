//! `t_append_section_leaf`, the tracker's form (S-STORE §15.1, §12.4; card
//! A-6c-B): a count of the sync layer's calls inside the append critical
//! section, per entry, and of the `Env` calls a reservation makes. Both must
//! be 0: a wait is one call, so any slack would hide one (APPEND-SECTION-IO).
//!
//! The section is a leaf for every entry, not only for a reservation (§12.4;
//! card A-6c-B-F1): `every_entry_is_a_leaf` counts over the claim, the
//! publish, `position` and `snapshot` too, by one thread and by an appender
//! that makes its own room, over an `Env` whose calls count like the sync
//! layer's.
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
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use nucleus_env::{Env, EnvError, File, MemEnv, OpenMode};
use nucleus_store::store::StoreError;
use nucleus_store::sync::{Condvar, Mutex, Poisoned, Primitives, StdPrimitives as Std, WaitEnd};
use nucleus_store::wal::append::{Appended, Resume};
use nucleus_store::wal::segment::{WalDir, create_wal};
use nucleus_store::wal::writer::{CommitMode, Writer};
use nucleus_store::wal::{Body, Op, Record, TxnId};
use wal_common::*;

thread_local! {
    /// Entries this thread has made to the append critical section.
    static ENTRIES: Cell<usize> = const { Cell::new(0) };
    /// Whether this thread is inside it.
    static INSIDE: Cell<bool> = const { Cell::new(false) };
    /// The sync layer's calls this thread made inside it, and [`Flagged`]'s.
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

/// One call into the sync layer, or into [`Flagged`].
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

/// What the next `write_at` does first, and whether it fails.
type During = Arc<StdMutex<Option<Box<dyn FnOnce() -> Result<(), EnvError> + Send>>>>;

/// An `Env` that looks at the flag: a call of its made inside the section
/// counts like one of the sync layer's.
struct Flagged {
    inner: MemEnv,
    during: During,
}

struct FlaggedFile {
    inner: <MemEnv as Env>::File,
    during: During,
}

impl Flagged {
    /// With `wal/` and its first segment.
    fn new(seed: u64) -> Arc<Self> {
        let inner = MemEnv::new(seed);
        create_wal(&inner, WalDir::PLAIN, S).expect("create_wal");
        Arc::new(Self {
            inner,
            during: During::default(),
        })
    }

    /// Runs `f` inside the next `write_at`, before it writes.
    fn during(&self, f: impl FnOnce() -> Result<(), EnvError> + Send + 'static) {
        *self.during.lock().unwrap() = Some(Box::new(f));
    }
}

impl Env for Flagged {
    type File = FlaggedFile;
    fn open(&self, path: &str, mode: OpenMode) -> Result<FlaggedFile, EnvError> {
        call();
        Ok(FlaggedFile {
            inner: self.inner.open(path, mode)?,
            during: Arc::clone(&self.during),
        })
    }
    fn create_dir(&self, path: &str) -> Result<(), EnvError> {
        call();
        self.inner.create_dir(path)
    }
    fn sync_dir(&self, path: &str) -> Result<(), EnvError> {
        call();
        self.inner.sync_dir(path)
    }
    fn rename(&self, from: &str, to: &str) -> Result<(), EnvError> {
        call();
        self.inner.rename(from, to)
    }
    fn remove(&self, path: &str) -> Result<(), EnvError> {
        call();
        self.inner.remove(path)
    }
    fn exists(&self, path: &str) -> Result<bool, EnvError> {
        call();
        self.inner.exists(path)
    }
    fn list_dir(&self, path: &str) -> Result<Vec<String>, EnvError> {
        call();
        self.inner.list_dir(path)
    }
    fn now(&self) -> Duration {
        call();
        self.inner.now()
    }
    fn sleep(&self, d: Duration) {
        call();
        self.inner.sleep(d);
    }
    fn rand(&self) -> u64 {
        call();
        self.inner.rand()
    }
    fn secret(&self, buf: &mut [u8]) -> Result<(), EnvError> {
        call();
        self.inner.secret(buf)
    }
}

impl File for FlaggedFile {
    fn read_at(&self, off: u64, buf: &mut [u8]) -> Result<usize, EnvError> {
        call();
        self.inner.read_at(off, buf)
    }
    fn write_at(&self, off: u64, bytes: &[u8]) -> Result<(), EnvError> {
        call();
        let first = self.during.lock().unwrap().take();
        first.map_or(Ok(()), |f| f())?;
        self.inner.write_at(off, bytes)
    }
    fn sync_data(&self) -> Result<(), EnvError> {
        call();
        self.inner.sync_data()
    }
    fn sync_all(&self) -> Result<(), EnvError> {
        call();
        self.inner.sync_all()
    }
    fn set_len(&self, len: u64) -> Result<(), EnvError> {
        call();
        self.inner.set_len(len)
    }
    fn len(&self) -> Result<u64, EnvError> {
        call();
        self.inner.len()
    }
    fn lock_exclusive(&self) -> Result<(), EnvError> {
        call();
        self.inner.lock_exclusive()
    }
    fn lock_shared(&self) -> Result<(), EnvError> {
        call();
        self.inner.lock_shared()
    }
    fn unlock(&self) -> Result<(), EnvError> {
        call();
        self.inner.unlock()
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
    let env = Flagged::new(44);
    let file = env.open(&seg_name(0), OpenMode::ReadWrite).expect("made");
    let kinds: [(&str, &dyn Fn()); 16] = [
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
        ("a look at the Env's clock", &|| {
            let _ = env.now();
        }),
        ("an open", &|| {
            drop(env.open(&seg_name(0), OpenMode::ReadWrite).expect("made"));
        }),
        ("a file's length", &|| drop(file.len())),
        ("a write", &|| file.write_at(0, &[0]).expect("written")),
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

/// Where a new WAL's writer begins.
const FRESH: Resume = Resume {
    append_pos: 0,
    prev_lsn: u64::MAX,
    prev_crc: 0,
    durable_end: 0,
};

/// Every kind of record, hopping and not, with no segment made but segment 0:
/// no reservation makes an `Env` call, none enters the section twice, and
/// none calls the sync layer inside it (§12.4 "Append"; APPEND-SECTION-IO).
#[test]
fn t_append_section_leaf() {
    let env = Arc::new(HookEnv::new(MemEnv::new(43)));
    create_wal(&*env, WalDir::PLAIN, S).expect("create_wal");
    let w: Writer<_, Tracked> =
        Writer::new(Arc::clone(&env), WalDir::PLAIN, S, 1, FRESH, 0, u64::MAX).expect("new");
    env.forget();
    // (kind, hopped) of every append.
    let mut met = BTreeSet::new();
    let mut ts = 0u64;
    for n in 1..=60u64 {
        // Lengths of 61 to 246 bytes: a `Commit` and a first `Chunk` that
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
    // What was reserved is a stream the writer can write: 240 claims and as
    // many publishes, each an entry of its own.
    let end = entered("position", 1, || w.position().unwrap());
    entered("a commit of 240 flights", 480, || {
        w.commit(end, CommitMode::On).unwrap();
    });
    tracker_is_live();
}

/// Runs `f`, which enters the section `entries` times and calls nothing in it.
fn entered<T>(what: &str, entries: usize, f: impl FnOnce() -> T) -> T {
    let (e, c) = (ENTRIES.get(), CALLS.get());
    let out = f();
    assert_eq!(CALLS.get() - c, 0, "{what}: calls inside the section");
    assert_eq!(ENTRIES.get() - e, entries, "{what}: entries to the section");
    out
}

type W = Writer<Arc<Flagged>, Tracked>;

fn writer(env: &Arc<Flagged>, w_buf: u64) -> Arc<W> {
    Arc::new(Writer::new(Arc::clone(env), WalDir::PLAIN, S, 1, FRESH, 0, w_buf).expect("new"))
}

/// Appends the `n`-th commit, `len` bytes long.
fn put(w: &W, n: u64, len: u64) -> Result<Appended, StoreError> {
    let payload = ddl_payload(len, n);
    w.append_commit(&commit(1, n, 1, &payload), || Ok(n))
        .map(|(done, _)| done)
}

/// §12.4: the section "is a leaf lock", whoever enters it. One thread makes
/// every entry that is not a reservation, on each of its paths: the claim, of a
/// flight and of nothing; the publish, over a hole, of two flights and of one;
/// `position`; `snapshot`; and the entries of `commit`, of a stopped writer and
/// of an appender that has to make its own room; and a reservation that the
/// section refuses. No sync-layer call and no `Env` call falls inside any of
/// them.
#[test]
fn every_entry_is_a_leaf() {
    let env = Flagged::new(45);
    let w = writer(&env, u64::MAX);
    entered("a claim of nothing", 1, || {
        assert!(!w.write_ready().unwrap());
    });
    let ends = [1, 2, 3].map(|n| {
        let done = entered("a reservation", 1, || put(&w, n, 100).unwrap());
        done.end
    });
    entered("position", 1, || assert_eq!(w.position().unwrap(), 300));
    entered("snapshot", 1, || {
        assert_eq!(w.snapshot().unwrap().position, 300);
    });
    entered("a claim and its publish", 2, || {
        assert!(w.write_ready().unwrap());
    });
    // The third flight is written while the second one's write runs, so its
    // publish frees nothing, and the second's frees both.
    let by = Arc::clone(&w);
    env.during(move || {
        entered("a publish over a hole", 2, || {
            assert!(by.write_ready().unwrap());
        });
        assert_eq!(by.frontiers().unwrap(), (100, 0));
        Ok(())
    });
    entered("a publish of two flights", 4, || {
        assert!(w.write_ready().unwrap());
    });
    assert_eq!(w.frontiers().unwrap(), (ends[2], 0));
    entered("a sync", 0, || assert!(w.sync_ready().unwrap()));
    // Two more in segment 0, and one that hops.
    let done = [4, 5, 6].map(|n| put(&w, n, 250).unwrap());
    let end = done[2].end;
    assert!(done[2].segment_end.is_some(), "{done:?}");
    entered("a commit of three flights", 6, || {
        w.commit(end, CommitMode::On).unwrap();
    });
    assert_eq!(w.frontiers().unwrap(), (end, end));
    entered("an ack that needs nothing", 0, || {
        w.commit(end, CommitMode::On).unwrap();
    });
    entered("a wait for what nobody appended", 2, || {
        let r = w.commit(end + 1, CommitMode::On);
        assert!(matches!(r, Err(StoreError::Invalid(_))), "{r:?}");
    });

    // Card A-7c-B's entries: the flip, what the frontier passes, step 1, and
    // a recycling, which reads the position in its turn.
    w.flip_begins().unwrap();
    let cut = entered("the flip", 1, || w.flip(3).unwrap());
    assert_eq!((cut.ckpt_end, cut.start), (end, 300));
    entered("applied", 1, || w.applied(6).unwrap());
    entered("step 1", 0, || {
        w.make_durable(&cut).unwrap();
    });
    // Nothing lies below 0: one turn, which renames nothing.
    entered("a recycling", 1, || w.recycle_below(0).unwrap());

    // What the section itself refuses (card A-6c-B-F1-F1): a `Chunk` after its
    // transaction's marker, a marker of no open transaction, and a place in a
    // segment that would end past u64::MAX.
    let refused = |r: Result<Appended, StoreError>| {
        assert!(matches!(r, Err(StoreError::Invalid(_))), "{r:?}");
    };
    let chunk = |seq| {
        record(
            50,
            Body::Chunk {
                seq,
                ops: vec![Op::Ddl { bytes: &[7; 40] }],
            },
        )
    };
    let marker = |n| {
        record(
            n,
            Body::CommitMarker {
                commit_ts: 1,
                nchunks: 1,
            },
        )
    };
    w.append_chunk(&chunk(0)).unwrap();
    w.append_commit(&marker(50), || Ok(7)).unwrap();
    entered("a Chunk after its marker", 1, || {
        refused(w.append_chunk(&chunk(1)));
    });
    entered("a marker of nothing open", 1, || {
        refused(w.append_commit(&marker(51), || Ok(8)).map(|(a, _)| a));
    });
    let last = Resume {
        append_pos: u64::MAX - (S - 1),
        ..FRESH
    };
    let full: W =
        Writer::new(Flagged::new(47), WalDir::PLAIN, S, 1, last, 0, u64::MAX).expect("new");
    entered("a place past u64::MAX", 1, || refused(put(&full, 1, 100)));
    // They reserved nothing.
    assert_eq!(full.position().unwrap(), last.append_pos);
    let end = w.position().unwrap();
    entered("a commit of the chunked one", 4, || {
        w.commit(end, CommitMode::On).unwrap();
    });

    // The stop: the flight stays unpublished, and later calls still enter.
    put(&w, 9, 100).unwrap();
    env.during(|| Err(io_error("write_at", "wal/")));
    let stopped = |r: Result<bool, StoreError>| {
        assert!(matches!(r, Err(StoreError::Env(_))), "{r:?}");
    };
    entered("a write that fails", 1, || stopped(w.write_ready()));
    entered("a claim after the stop", 1, || stopped(w.write_ready()));
    entered("a snapshot after the stop", 1, || {
        assert_eq!(w.snapshot().unwrap().position, end + 100);
    });

    // The least buffer: every append but the first finds it full, and writes
    // the flight that fills it before it reserves.
    let w = writer(&Flagged::new(46), 313);
    let mut hops = 0;
    for n in 1..=40 {
        let entries = if n == 1 { 1 } else { 3 };
        let done = entered("an append that makes room", entries, || {
            put(&w, n, 250).unwrap()
        });
        hops += usize::from(done.segment_end.is_some());
    }
    assert!(hops > 5, "{hops} hops");
}
