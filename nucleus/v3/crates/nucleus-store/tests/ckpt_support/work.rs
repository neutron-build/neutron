//! The workload: a tree under commits and checkpoints, over any `Env`.
//!
//! Commit `ts` puts three entries at `ts` and takes the ones of `ts − LIFE` away,
//! so the tree's entries after every ts are known in advance ([`oracle`]): a
//! recovery that ends at `R` must give `oracle[R]`, whatever image it began from.
//! The tree is the directory tree the creation made, so that an image holds one
//! tree and every page of it is reached.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use nucleus_env::Env;
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::ckpt::{
    CREATING_BOOT, Checkpointer, CkptPoint, CommitSide, CreateOptions, WalCut, create_for_tests,
};
use nucleus_store::entry::{Tag, encode_value, entry_key};
use nucleus_store::sync::{Primitives, StdPrimitives};
use nucleus_store::wal::append::{Appended, Resume};
use nucleus_store::wal::segment::WalDir;
use nucleus_store::wal::store::{StoreWal, WalOptions};
use nucleus_store::wal::writer::CommitMode;
use nucleus_store::wal::{Body, Op, PREV_NONE, Record, TxnId};

use super::disk::Note;
use super::judge::Tree;
use super::lock;

/// The page size of the tests.
pub const PS: u32 = 4096;
/// The segment size of the tests: a few commits each, so that every checkpoint
/// has segments to recycle.
pub const SEG: u32 = 1024;
/// The map fanout of the tests: a map three levels high.
pub const FANOUT: u64 = 4;
/// How many commits an entry lives.
const LIFE: u64 = 16;
/// The boot id of the session that creates the store and goes on with it.
pub const BOOT: u32 = CREATING_BOOT;
/// The frames of a one-caller pool at its minimum.
pub const FRAMES: u32 = 34;

/// The WAL buffer of the tests.
pub const W_BUF: u64 = 4096;

/// What the tests create a store with.
pub const OPTIONS: CreateOptions = CreateOptions {
    page_size: PS,
    wal_seg_size: SEG,
    frames: FRAMES,
    callers: 1,
};

/// The entries commit `ts` puts: more of them in some runs of commits than in
/// others, so that leaves split and are packed.
pub fn puts(ts: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
    let n = if (ts / 12).is_multiple_of(2) { 4 } else { 1 };
    (0..n)
        .map(|i| {
            let user = (ts * 7919 + i * 104_729) % 97;
            let len = 250 + (ts * 37 + i * 211) % 400;
            let value = vec![(ts + i) as u8; len as usize];
            let key = entry_key(&[&user.to_be_bytes()[..], &[i as u8]].concat(), ts);
            (key, encode_value(Tag::Live, &value).unwrap())
        })
        .collect()
}

/// The tree's entries after each ts, from 0 to `last`.
pub fn oracle(last: u64) -> Vec<Tree> {
    let mut all = vec![Tree::new()];
    for ts in 1..=last {
        let mut t = all[ts as usize - 1].clone();
        t.extend(puts(ts));
        if ts > LIFE {
            for (k, _) in puts(ts - LIFE) {
                t.remove(&k).unwrap();
            }
        }
        all.push(t);
    }
    all
}

/// Commit `ts` replayed on `tree`: a put or a removal made before changes
/// nothing (§9.1).
pub fn replay(tree: &mut Tree, ts: u64) {
    tree.extend(puts(ts));
    if ts > LIFE {
        for (k, _) in puts(ts - LIFE) {
            tree.remove(&k);
        }
    }
}

/// What the workload counts for itself.
#[derive(Default)]
struct Book {
    /// The transactions begun.
    txns: u64,
    /// The last ts given.
    given: u64,
    /// The end of each commit's record, once its append has returned.
    ends: BTreeMap<u64, u64>,
    /// The apply frontier, the commits applied above it, and those that a
    /// thread applies now.
    frontier: u64,
    above: BTreeSet<u64>,
    busy: BTreeSet<u64>,
}

/// The commit side of the tests: the store's WAL over the group-commit writer
/// (card A-7c-B), and the workload's own count of commits and applies.
pub struct Side<E, P: Primitives = StdPrimitives>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
{
    pub wal: StoreWal<E, P>,
    book: Arc<Mutex<Book>>,
    /// Asked at each call under the gate.
    pub under_gate: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

impl<E, P: Primitives> Side<E, P>
where
    E: Env + Clone + Send + Sync + 'static,
    E::File: Send + Sync,
{
    fn new(env: &E, pool: &Arc<Pool<E::File, P>>, dir: WalDir) -> Result<Self, StoreError> {
        let opts = WalOptions {
            dir,
            seg_size: u64::from(SEG),
            boot: BOOT,
            at: Resume {
                append_pos: 0,
                prev_lsn: PREV_NONE.0,
                prev_crc: PREV_NONE.1,
                durable_end: 0,
            },
            frontier: 0,
            w_buf: W_BUF,
        };
        let book: Arc<Mutex<Book>> = Arc::default();
        let from = Arc::clone(&book);
        let frontier = Arc::new(move || Ok(lock(&from).frontier));
        Ok(Side {
            wal: StoreWal::new(Arc::new(env.clone()), Arc::clone(pool), &opts, frontier)?,
            book,
            under_gate: Mutex::new(None),
        })
    }
}

impl<E, P: Primitives> Side<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
{
    /// The apply frontier.
    pub fn frontier(&self) -> u64 {
        lock(&self.book).frontier
    }

    fn asked(&self) {
        if let Some(f) = &*lock(&self.under_gate) {
            f();
        }
    }
}

/// A shared [`Side`], as the checkpointer owns it.
pub struct Shared<E, P: Primitives>(pub Arc<Side<E, P>>)
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync;

impl<E, P: Primitives> CommitSide for Shared<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
{
    fn applied(&self) -> Result<u64, StoreError> {
        self.0.asked();
        CommitSide::applied(&self.0.wal)
    }

    fn cut(&self, t: u64) -> Result<WalCut, StoreError> {
        self.0.asked();
        self.0.wal.cut(t)
    }

    fn make_durable(&self, cut: &WalCut) -> Result<u64, StoreError> {
        self.0.wal.make_durable(cut)
    }

    fn recycle_below(&self, bound: u64) -> Result<(), StoreError> {
        self.0.wal.recycle_below(bound)
    }
}

/// A store under the workload.
pub struct Work<E, P: Primitives = StdPrimitives>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
{
    pub pool: Arc<Pool<E::File, P>>,
    pub side: Arc<Side<E, P>>,
    pub root: u64,
    say: Arc<dyn Fn(Note) + Send + Sync>,
}

/// The checkpointer of a [`Work`].
pub type Ckpt<E, P = StdPrimitives> = Checkpointer<<E as Env>::File, Shared<E, P>, P>;

impl<E> Work<E>
where
    E: Env + Clone + Send + Sync + 'static,
    E::File: Send + Sync,
{
    /// Create a store in `env` and a checkpointer over it, for one thread.
    pub fn create(
        env: &E,
        say: Arc<dyn Fn(Note) + Send + Sync>,
    ) -> Result<(Arc<Work<E>>, Ckpt<E>), StoreError> {
        Self::create_for(env, 1, say)
    }

    /// [`Work::create`] for `callers` threads in the pool at once.
    pub fn create_for(
        env: &E,
        callers: u32,
        say: Arc<dyn Fn(Note) + Send + Sync>,
    ) -> Result<(Arc<Work<E>>, Ckpt<E>), StoreError> {
        Self::create_in(env, callers, say)
    }
}

impl<E, P: Primitives> Work<E, P>
where
    E: Env + Clone + Send + Sync + 'static,
    E::File: Send + Sync,
{
    /// [`Work::create_for`] over any primitives.
    pub fn create_in(
        env: &E,
        callers: u32,
        say: Arc<dyn Fn(Note) + Send + Sync>,
    ) -> Result<(Arc<Self>, Ckpt<E, P>), StoreError> {
        let opts = CreateOptions {
            frames: FRAMES * callers,
            callers,
            ..OPTIONS
        };
        let made = create_for_tests::<E, P>(env, &opts, FANOUT, None)?;
        say(Note::Created(made.meta.clone()));
        let work = Arc::new(Work {
            pool: Arc::clone(&made.pool),
            side: Arc::new(Side::new(env, &made.pool, WalDir::of(&made.meta.identity))?),
            root: made.meta.dir_root,
            say,
        });
        let side = Shared(Arc::clone(&work.side));
        let ckpt = Checkpointer::new(made.pool, side, &made.meta, BOOT);
        Ok((work, ckpt))
    }

    /// Append the next commit and write it; make it durable with `ack`.
    pub fn commit(&self, ack: bool) -> Result<(), StoreError> {
        let (ts, at) = self.append(130)?;
        self.side.wal.commit(at.end, CommitMode::Off)?;
        if ack {
            self.ack(ts, at.end)?;
        }
        Ok(())
    }

    /// Append the next commit, with `len` bytes in its one op.
    pub fn append(&self, len: usize) -> Result<(u64, Appended), StoreError> {
        let n = {
            let mut b = lock(&self.side.book);
            b.txns += 1;
            b.txns
        };
        let bytes = vec![n as u8; len];
        let record = Record {
            txn: TxnId { boot: BOOT, n },
            body: Body::Commit {
                commit_ts: 1,
                ops: vec![Op::Ddl { bytes: &bytes }],
            },
        };
        let room = self.side.wal.admit(&record)?;
        let (at, ts, ()) = self.side.wal.append_commit(room, (), |()| {
            let mut b = lock(&self.side.book);
            b.given += 1;
            (self.say)(Note::Appended(b.given));
            Ok(b.given)
        })?;
        lock(&self.side.book).ends.insert(ts, at.end);
        Ok((ts, at))
    }

    /// Wait until commit `ts`, whose record ends at `end`, is durable.
    pub fn ack(&self, ts: u64, end: u64) -> Result<(), StoreError> {
        self.side.wal.commit(end, CommitMode::On)?;
        (self.say)(Note::Acked(ts));
        Ok(())
    }

    /// Apply the oldest commit not applied yet, if there is one.
    pub fn apply(&self) -> Result<bool, StoreError> {
        self.apply_one(false)
    }

    /// Apply the oldest commit not applied yet, or the `newest`.
    fn apply_one(&self, newest: bool) -> Result<bool, StoreError> {
        let ts = {
            let mut b = lock(&self.side.book);
            let mut open = b.ends.range(b.frontier + 1..).map(|(ts, _)| *ts);
            let done = |ts: u64| ts <= b.frontier || b.above.contains(&ts);
            // A commit takes away what the one `LIFE` before it put, so it
            // waits for that one, as a conflicting apply does.
            let free =
                |ts: &u64| !done(*ts) && !b.busy.contains(ts) && (*ts <= LIFE || done(*ts - LIFE));
            let ts = if newest {
                open.rfind(free)
            } else {
                open.find(free)
            };
            let Some(ts) = ts else {
                return Ok(false);
            };
            b.busy.insert(ts);
            ts
        };
        let tree = BTree::at(&self.pool, self.root);
        for (k, v) in puts(ts) {
            tree.insert(&k, &v, 0)?;
        }
        if ts > LIFE {
            for (k, _) in puts(ts - LIFE) {
                tree.delete(&k)?;
            }
        }
        let upto = {
            let mut b = lock(&self.side.book);
            b.busy.remove(&ts);
            b.above.insert(ts);
            while let Some(next) = Some(b.frontier + 1).filter(|n| b.above.contains(n)) {
                b.above.remove(&next);
                b.frontier = next;
            }
            b.frontier
        };
        self.side.wal.applied(upto)?;
        Ok(true)
    }

    /// Write back and drop every page of the tree but `keep` of them, with the
    /// map's pages under them.
    pub fn evict(&self, keep: usize) -> Result<(), StoreError> {
        for x in BTree::at(&self.pool, self.root)
            .pages()?
            .into_iter()
            .skip(keep)
        {
            for key in [PageKey::Lpid(x), PageKey::MapLeaf(x / FANOUT)] {
                if let Some(f) = self.pool.frame_of(key)? {
                    drop(self.pool.evict_frame(f, &Hold::nothing())?);
                }
            }
        }
        Ok(())
    }

    /// What runs beside a checkpoint at each of its points: a commit is applied
    /// and another one appended, so pages change, split, are packed and are
    /// freed under every step, and the WAL grows past the cut. With `ack` some
    /// of them sync the WAL; without it, step 1 alone does.
    fn beside(&self, at: CkptPoint, ack: bool) -> Result<(), StoreError> {
        match at {
            CkptPoint::Gated => Ok(()),
            CkptPoint::Flipped
            | CkptPoint::MapWritten
            | CkptPoint::MetaWritten
            | CkptPoint::SlotsReleased => {
                self.apply()?;
                self.commit(ack)?;
                self.evict(3)
            }
            _ => {
                self.apply()?;
                self.commit(ack && at == CkptPoint::ImageSynced)
            }
        }
    }
}

impl<E> Work<E>
where
    E: Env + Clone + Send + Sync + 'static,
    E::File: Send + Sync,
{
    /// The whole run: `ckpts` checkpoints, each with commits between. At each
    /// flip the last commit is applied and the one before it is not, so the
    /// image holds entries above `T` (I-CKPT-AT-T (b)).
    pub fn run(
        env: &E,
        ckpts: u64,
        say: Arc<dyn Fn(Note) + Send + Sync>,
    ) -> Result<(), StoreError> {
        Self::run_beside(env, 1, ckpts, say, |_| {})
    }

    /// [`Work::run`] with `callers` threads in the pool, after telling `made`
    /// of the store.
    pub fn run_beside(
        env: &E,
        callers: u32,
        ckpts: u64,
        say: Arc<dyn Fn(Note) + Send + Sync>,
        made: impl FnOnce(&Arc<Work<E>>),
    ) -> Result<(), StoreError> {
        let (work, ckpt) = Work::create_for(env, callers, say)?;
        made(&work);
        let failed = Arc::new(Mutex::new(None));
        {
            let (work, failed) = (Arc::clone(&work), Arc::clone(&failed));
            ckpt.set_hook(Some(Arc::new(move |at, meta| {
                (work.say)(Note::Point(at, meta.clone()));
                if lock(&failed).is_none()
                    && let Err(e) = work.beside(at, meta.ckpt_id.is_multiple_of(2))
                {
                    *lock(&failed) = Some(e);
                }
            })));
        }
        for i in 1..=ckpts {
            for j in 0..3 {
                work.commit(j == 2)?;
                while work.apply()? {}
            }
            work.commit(false)?;
            work.commit(false)?;
            work.apply_one(true)?;
            let k = match ckpt.checkpoint() {
                Ok(k) => k,
                Err(e) => {
                    // Whatever failed, the store stopped before the error was
                    // out (§9.2): the next checkpoint does nothing.
                    ckpt.set_hook(None);
                    let next = ckpt.checkpoint();
                    assert!(
                        matches!(next, Err(StoreError::Stopped(_))),
                        "{e:?}: {next:?}"
                    );
                    return Err(e);
                }
            };
            // The creation's own checkpoint wrote meta 1.
            assert_eq!(k, i + 1);
            (work.say)(Note::Returned(k));
            if let Some(e) = lock(&failed).take() {
                return Err(e);
            }
            while work.apply()? {}
        }
        Ok(())
    }
}
