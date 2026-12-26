//! The WAL of a store (card A-7c-B): the group-commit writer and the buffer
//! pool behind one failure, and the checkpoint's [`CommitSide`] over the two.
//!
//! # Invariants this module owns
//!
//! - **One mark** (S-STORE §9.2 "Why the WAL path"). The writer has the pool's
//!   poison mark, so a failed write, sync, making or rename of the WAL fails
//!   every later call into the pool, and a failure in the pool stops the
//!   writer (mutant WAL-ERR-NOT-POISON).
//! - **One broadcast** (§9.2 item 4). The pool's broadcast reaches the writer's
//!   waiters. A call here that fails broadcasts once it holds nothing, as a
//!   call of the pool's does; under a gate the caller's
//!   [`Pool::fail_stop`] does it. [`StoreWal::append_commit`], which a caller makes
//!   inside its own critical section, is given what the caller holds, and drops it
//!   between the mark and the broadcast (mutant BROADCAST-WHILE-HELD).
//! - **A panic leaves the mark** (card S-TAU). One that leaves a call here, in
//!   the caller's `next_ts` included, makes the mark, and the broadcast if the
//!   caller holds nothing.
//! - **Room first** (C-T0 §2.6, §3.1 step 1; card T-0). A commit's record gets its
//!   room in the buffer from [`StoreWal::admit`], before the caller takes a mutex;
//!   [`StoreWal::append_commit`] takes only a room, so it waits for none.
//! - **`T` before the cut, and no commit forgotten between them** (§13 step 0,
//!   §12.6): [`Writer::flip_begins`] precedes the read of the frontier.
//!
//! # What it does not own
//!
//! The apply frontier, which the commit path gives ([`Frontier`]; card B-1c);
//! the writer's own rules ([`super::writer`]); a checkpoint's order
//! ([`crate::ckpt`]).

use std::sync::Arc;

use nucleus_env::{Env, File};

use crate::buf::{BroadcastOnDrop, Hold, Joiner, MarkOnDrop, Pool, Waiters};
use crate::ckpt::{CommitSide, WalCut};
use crate::poison::Context;
use crate::store::StoreError;
use crate::sync::{Primitives, StdPrimitives};
use crate::wal::Record;
use crate::wal::append::{Appended, Resume};
use crate::wal::segment::WalDir;
use crate::wal::writer::{self, CommitMode, Writer};

/// The commit path's apply frontier, C-T0's `M`: every commit at or below it is
/// applied (S-STORE §13 step 0). It never goes back, and it is read under the
/// epoch gate, so it waits for no gated operation.
pub type Frontier = Arc<dyn Fn() -> Result<u64, StoreError> + Send + Sync>;

/// The room of a commit's record in the buffer of a store's WAL
/// ([`StoreWal::admit`]). What its holder may do is told at [`writer::Room`].
pub type Room<'w, E, P = StdPrimitives> = writer::Room<'w, Arc<E>, P>;

/// How a store's WAL is opened: [`Writer::new`]'s arguments.
#[derive(Debug, Clone, Copy)]
pub struct WalOptions {
    /// The store's WAL directory.
    pub dir: WalDir,
    /// `wal_seg_size`.
    pub seg_size: u64,
    /// The boot id of this session's records.
    pub boot: u32,
    /// Where the writer resumes.
    pub at: Resume,
    /// The last commit ts before this session.
    pub frontier: u64,
    /// `W_buf`.
    pub w_buf: u64,
}

/// The store's WAL: every append, ack and checkpoint call goes through it.
pub struct StoreWal<E: Env, P: Primitives = StdPrimitives>
where
    E::File: Send + Sync,
{
    pool: Arc<Pool<E::File, P>>,
    writer: Arc<Writer<Arc<E>, P>>,
    frontier: Frontier,
}

impl<E: Env, P: Primitives> Waiters for Writer<Arc<E>, P>
where
    E: Send + Sync,
    E::File: Send + Sync,
{
    fn wake(&self) {
        Writer::wake(self);
    }
}

impl<E, P: Primitives> StoreWal<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
{
    /// The WAL in `env` of the store whose pool is `pool`. No I/O.
    ///
    /// # Errors
    /// As [`Writer::new`]'s; [`StoreError::Invalid`] if `pool` has a WAL.
    pub fn new(
        env: Arc<E>,
        pool: Arc<Pool<E::File, P>>,
        opts: &WalOptions,
        frontier: Frontier,
    ) -> Result<Self, StoreError> {
        let writer = Writer::new(
            env,
            opts.dir,
            opts.seg_size,
            opts.boot,
            opts.at,
            opts.frontier,
            opts.w_buf,
        )?;
        let writer = Arc::new(writer.in_store(Arc::clone(pool.poison())));
        pool.join_broadcast(Joiner::Wal, Arc::clone(&writer) as Arc<dyn Waiters>)?;
        Ok(StoreWal {
            pool,
            writer,
            frontier,
        })
    }

    /// The writer, for what neither fails nor waits: its frontiers and its
    /// position. An append or a wait through it would miss the broadcast.
    pub fn writer(&self) -> &Writer<Arc<E>, P> {
        &self.writer
    }

    /// Append a `Chunk` ([`Writer::append_chunk`]) for a caller that holds
    /// `hold`: a gated materialisation, or nothing.
    ///
    /// # Errors
    /// As [`Writer::append_chunk`]'s; the store has failed after any of them.
    pub fn append_chunk(
        &self,
        rec: &Record<'_>,
        hold: &Hold<'_, '_, E::File, P>,
    ) -> Result<Appended, StoreError> {
        self.call(hold, || self.writer.append_chunk(rec))
    }

    /// Get the record of a commit, a `Commit` or a `CommitMarker`, its room in the
    /// buffer ([`Writer::admit`]). It may write to the device and wait, so the
    /// caller holds nothing: no gate, no latch, no mutex and no other [`Room`]. A
    /// transaction that is found doomed afterwards drops the room.
    ///
    /// # Errors
    /// As [`Writer::admit`]'s; the store has failed after any of them.
    pub fn admit(&self, rec: &Record<'_>) -> Result<Room<'_, E, P>, StoreError> {
        self.call(&Hold::nothing(), || self.writer.admit(rec))
    }

    /// Append the record that `room` was given for ([`Writer::append_admitted`]). It
    /// waits for nothing but the WAL's own two critical sections.
    ///
    /// `held` is what the caller holds around the call, its critical section's guards
    /// (C-T0 §3.1 step 1), or `()`. `next_ts` is lent it, and it comes back with the
    /// commit. If the append fails or `next_ts` panics, `held` is dropped after the
    /// mark and before the broadcast, as S-STORE §9.2 item 4 orders them. It holds no
    /// gate and no latch: a checkpoint's flip takes the I-WAL-TS-ORDER section while
    /// it holds the gate exclusively.
    ///
    /// # Errors
    /// As [`Writer::append_admitted`]'s; the store has failed after any of them.
    pub fn append_commit<G>(
        &self,
        room: Room<'_, E, P>,
        held: G,
        next_ts: impl FnOnce(&mut G) -> Result<u64, StoreError>,
    ) -> Result<(Appended, u64, G), StoreError> {
        let nothing = Hold::nothing();
        self.call(&nothing, || {
            let mut held = held;
            // Dropped before `held`, if `next_ts` panics.
            let _first = MarkOnDrop { pool: &*self.pool };
            let out = self.writer.append_admitted(room, || next_ts(&mut held));
            let (done, ts) = out.map_err(|e| self.fail(e))?;
            Ok((done, ts, held))
        })
    }

    /// Wait for the ack of the commit whose record ends at `end`
    /// ([`Writer::commit`]), holding nothing.
    ///
    /// # Errors
    /// The stop, or the store's mark.
    pub fn commit(&self, end: u64, mode: CommitMode) -> Result<(), StoreError> {
        self.call(&Hold::nothing(), || self.writer.commit(end, mode))
    }

    /// The clean close ([`Writer::close`]), of a store in which nothing else runs
    /// any more: the `Close`'s start, or `None` if none was written.
    ///
    /// # Errors
    /// As [`Writer::close`]'s; the store has failed after any of them.
    pub fn close(&self) -> Result<Option<u64>, StoreError> {
        self.call(&Hold::nothing(), || self.writer.close())
    }

    /// The apply frontier has reached `upto` ([`Writer::applied`]).
    ///
    /// # Errors
    /// [`StoreError::Poisoned`], raised.
    pub fn applied(&self, upto: u64) -> Result<(), StoreError> {
        self.call(&Hold::nothing(), || self.writer.applied(upto))
    }

    /// Run a call of the writer's for a caller that holds `hold`: an error is
    /// raised as the WAL path's (§9.2) and followed by the broadcast, a panic
    /// by both. Whatever the error, the store has failed: one of a class that
    /// marks nothing, or a restart, is an engine invariant violation here
    /// (§9.2 "No logical failures"; mutant TS-ERROR-UNMARKED).
    fn call<T>(
        &self,
        hold: &Hold<'_, '_, E::File, P>,
        f: impl FnOnce() -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        // Dropped in the reverse order: the mark, then the broadcast.
        let _last = hold
            .is_nothing()
            .then(|| BroadcastOnDrop { pool: &*self.pool });
        let _first = MarkOnDrop { pool: &*self.pool };
        let out = f().map_err(|e| self.fail(e));
        self.pool.after_nothing(hold, out)
    }

    /// Marks the store for `e`, as a checkpoint's step does: a caller's
    /// `next_ts` can give any error, a stop of its own among them.
    fn fail(&self, e: StoreError) -> StoreError {
        let class = e.sqlstate();
        let e = match e {
            StoreError::Stopped(_) if class.poisons_in_operation() => {
                self.pool.poison().mark(class);
                return e;
            }
            StoreError::Restart(_) => StoreError::Internal(format!("the WAL path restarted: {e}")),
            e if !class.poisons_in_operation() => {
                StoreError::Internal(format!("{} on the WAL path: {e}", class.code()))
            }
            e => e,
        };
        self.pool.raise(e, Context::Operation)
    }
}

/// A checkpoint's calls, whose errors [`crate::ckpt`] raises and broadcasts.
impl<E, P: Primitives> CommitSide for StoreWal<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: File + Send + Sync,
{
    fn applied(&self) -> Result<u64, StoreError> {
        self.writer.flip_begins()?;
        (self.frontier)()
    }

    fn cut(&self, t: u64) -> Result<WalCut, StoreError> {
        self.writer.flip(t)
    }

    fn make_durable(&self, cut: &WalCut) -> Result<u64, StoreError> {
        self.writer.make_durable(cut)
    }

    fn recycle_below(&self, bound: u64) -> Result<(), StoreError> {
        self.writer.recycle_below(bound)
    }
}
