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
    Checkpointer, CkptPoint, CommitSide, CreateOptions, WalCut, create_for_tests,
};
use nucleus_store::entry::{Tag, encode_value, entry_key};
use nucleus_store::poison::Context;
use nucleus_store::sync::StdPrimitives;
use nucleus_store::wal::append::{Appender, Resume};
use nucleus_store::wal::segment::{ensure_segment, recycle_below, segment_first};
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
/// The boot id of the session that runs after the creation.
pub const BOOT: u32 = 3;
/// The frames of a one-caller pool at its minimum.
pub const FRAMES: u32 = 34;

/// What the tests create a store with.
pub const OPTIONS: CreateOptions = CreateOptions {
    page_size: PS,
    wal_seg_size: SEG,
    creation_uuid: [9; 16],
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

/// The WAL's state in a [`Side`].
struct Wal<E: Env + 'static>
where
    E::File: Send + Sync,
{
    app: Appender<'static, E>,
    /// The last ts appended.
    hi: u64,
    /// Where each commit not yet covered by a flip starts, and the record
    /// before it.
    starts: BTreeMap<u64, (u64, (u64, u32))>,
}

/// The commit side of the tests, over card A-6b's serial appender: the real
/// record bytes, segments, syncs and recycling.
pub struct Side<E: Env + 'static>
where
    E::File: Send + Sync,
{
    env: &'static E,
    wal: Mutex<Wal<E>>,
    /// The apply frontier, and the commits applied above it.
    applied: Mutex<(u64, BTreeSet<u64>)>,
    /// Asked at each call under the gate.
    pub under_gate: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

impl<E: Env + 'static> Side<E>
where
    E::File: Send + Sync,
{
    fn new(env: &'static E) -> Result<Self, StoreError> {
        let at = Resume {
            append_pos: 0,
            prev_lsn: PREV_NONE.0,
            prev_crc: PREV_NONE.1,
            durable_end: 0,
        };
        Ok(Side {
            env,
            wal: Mutex::new(Wal {
                app: Appender::new(env, u64::from(SEG), BOOT, at)?,
                hi: 0,
                starts: BTreeMap::new(),
            }),
            applied: Mutex::default(),
            under_gate: Mutex::new(None),
        })
    }

    /// Append commit `ts`.
    fn append(&self, ts: u64) -> Result<(), StoreError> {
        let mut w = lock(&self.wal);
        let mut prev = w.app.chain_head();
        let bytes = [ts as u8; 130];
        let at = w.app.append(&Record {
            txn: TxnId { boot: BOOT, n: ts },
            body: Body::Commit {
                commit_ts: ts,
                ops: vec![Op::Ddl { bytes: &bytes }],
            },
        })?;
        if let Some(end) = at.segment_end {
            prev = end;
        }
        w.starts.insert(ts, (at.lsn, prev));
        w.hi = ts;
        Ok(())
    }

    fn sync(&self) -> Result<u64, StoreError> {
        lock(&self.wal).app.sync()
    }

    fn asked(&self) {
        if let Some(f) = &*lock(&self.under_gate) {
            f();
        }
    }
}

/// A shared [`Side`], as the checkpointer owns it.
pub struct Shared<E: Env + 'static>(pub Arc<Side<E>>)
where
    E::File: Send + Sync;

impl<E: Env + 'static> CommitSide for Shared<E>
where
    E::File: Send + Sync,
{
    fn applied(&self) -> Result<u64, StoreError> {
        self.0.asked();
        Ok(lock(&self.0.applied).0)
    }

    fn cut(&self, t: u64) -> Result<WalCut, StoreError> {
        self.0.asked();
        let mut w = lock(&self.0.wal);
        w.starts.retain(|ts, _| *ts > t);
        let end = w.app.position();
        let (start, prev) = match w.starts.values().next() {
            Some(first) => *first,
            None => (end, w.app.chain_head()),
        };
        Ok(WalCut {
            ckpt_end: end,
            ts_hi: w.hi,
            start,
            start_prev: prev.0,
            start_prev_crc: prev.1,
        })
    }

    fn make_durable(&self, cut: &WalCut) -> Result<u64, StoreError> {
        let size = u64::from(SEG);
        let done = self.0.sync()?;
        ensure_segment(self.0.env, size, segment_first(cut.start, size))?;
        Ok(done)
    }

    fn recycle_below(&self, bound: u64) -> Result<(), StoreError> {
        let at = lock(&self.0.wal).app.position();
        recycle_below(self.0.env, u64::from(SEG), bound, at).map(|_| ())
    }
}

/// A store under the workload.
pub struct Work<E: Env + 'static>
where
    E::File: Send + Sync,
{
    pub pool: Arc<Pool<E::File, StdPrimitives>>,
    pub side: Arc<Side<E>>,
    pub root: u64,
    say: Arc<dyn Fn(Note) + Send + Sync>,
}

/// The checkpointer of a [`Work`].
pub type Ckpt<E> = Checkpointer<<E as Env>::File, Shared<E>, StdPrimitives>;

impl<E: Env + Clone + 'static> Work<E>
where
    E::File: Send + Sync,
    E: Send + Sync,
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
        let opts = CreateOptions {
            frames: FRAMES * callers,
            callers,
            ..OPTIONS
        };
        let made = create_for_tests::<E, StdPrimitives>(env, &opts, FANOUT, None)?;
        say(Note::Created(made.meta.clone()));
        // A test's few environments may stay for its whole run.
        let env: &'static E = Box::leak(Box::new(env.clone()));
        let work = Arc::new(Work {
            pool: Arc::clone(&made.pool),
            side: Arc::new(Side::new(env)?),
            root: made.meta.dir_root,
            say,
        });
        let side = Shared(Arc::clone(&work.side));
        let ckpt = Checkpointer::new(made.pool, side, &made.meta, BOOT);
        Ok((work, ckpt))
    }

    /// Raise a failure of the test's own commit path as the store's would be.
    fn raised<T>(&self, out: Result<T, StoreError>) -> Result<T, StoreError> {
        out.map_err(|e| {
            let e = self.pool.raise(e, Context::Operation);
            self.pool.broadcast();
            e
        })
    }

    /// Append the next commit, and make every appended one durable with `ack`.
    pub fn commit(&self, ack: bool) -> Result<(), StoreError> {
        self.pool.poison().check()?;
        let ts = lock(&self.side.wal).hi + 1;
        (self.say)(Note::Appended(ts));
        self.raised(self.side.append(ts))?;
        if ack {
            self.raised(self.side.sync())?;
            (self.say)(Note::Acked(ts));
        }
        Ok(())
    }

    /// Apply the oldest commit not applied yet, if there is one.
    pub fn apply(&self) -> Result<bool, StoreError> {
        self.apply_one(false)
    }

    /// Apply the oldest commit not applied yet, or the `newest`.
    fn apply_one(&self, newest: bool) -> Result<bool, StoreError> {
        let hi = lock(&self.side.wal).hi;
        let open: Vec<u64> = {
            let a = lock(&self.side.applied);
            (a.0 + 1..=hi).filter(|ts| !a.1.contains(ts)).collect()
        };
        let Some(&ts) = (if newest { open.last() } else { open.first() }) else {
            return Ok(false);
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
        let mut a = lock(&self.side.applied);
        a.1.insert(ts);
        while let Some(next) = Some(a.0 + 1).filter(|n| a.1.contains(n)) {
            a.1.remove(&next);
            a.0 = next;
        }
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

    /// The whole run: `ckpts` checkpoints, each with commits between. At each
    /// flip the last commit is applied and the one before it is not, so the
    /// image holds entries above `T` (I-CKPT-AT-T (b)).
    pub fn run(
        env: &E,
        ckpts: u64,
        say: Arc<dyn Fn(Note) + Send + Sync>,
    ) -> Result<(), StoreError> {
        let (work, ckpt) = Work::create(env, say)?;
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
            assert_eq!(k, i);
            (work.say)(Note::Returned(k));
            if let Some(e) = lock(&failed).take() {
                return Err(e);
            }
            while work.apply()? {}
        }
        Ok(())
    }
}
