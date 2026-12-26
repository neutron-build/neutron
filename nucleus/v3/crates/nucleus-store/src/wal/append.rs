//! A serial appender: the group-commit writer driven by one thread (cards
//! A-6b and A-6c-B; S-STORE §12.4 in its serial form).
//!
//! [`Appender`] is a **driver**, for tests and for a single-threaded caller
//! with a stream of its own making. It holds a [`Writer`] and makes one
//! append and its write, or one sync, per call. Placement, the chain, the
//! write rule (§12.5), the range a sync covers, the frontiers and the stop
//! (§9.2) are the writer's: `super::writer` states and owns those
//! invariants, and there is no second implementation of them here. So the
//! tests that run over an `Appender` judge the writer's code.
//!
//! A store must not append through it. It appends a record as it is, at the
//! record's own `commit_ts`, outside the I-WAL-TS-ORDER section and without
//! the open-chunk set.
//!
//! # Invariants this module owns
//!
//! - **Serial**: `append` returns once the record's bytes are written, so
//!   `written_end` equals the append position between two calls, and at most
//!   one record and its hop's `SegmentEnd` are in flight.
//! - **What it reports is what succeeded**: the append position, the chain
//!   head and `durable_end` are the driver's own copies, moved only by a call
//!   that returns `Ok`. The writer's own move at the reservation, before the
//!   write (§12.4 "Append"), so after a failed write they stand past a
//!   record that is not in the file; these do not.
//!
//! What is durable when `sync` reports `durable_end = L`: every record byte
//! below `L` was written before a `sync_data` of its segment that completed,
//! and every segment holding such a byte had its creation or rename and its
//! length made durable in the boot that wrote it, before its first byte was
//! written. After any power cut that follows the report, a walk's valid end
//! is at or above the end of every record below `L`, or the walk reports
//! damage that is not a stop.
//!
//! # What it does not own
//!
//! Everything `super::writer` owns, and what that module hands on; [`Resume`]
//! and [`Appended`], defined here, are the writer's types too.

use std::fmt;

use crate::store::StoreError;
use crate::wal::Record;
use crate::wal::segment::WalDir;
use crate::wal::writer::{CommitMode, Writer};
use nucleus_env::Env;

/// Where an appender resumes (§12.4 "After recovery"): the append position
/// and `written_end` at the valid end, the chain head from the recovery
/// (§12.2), and `durable_end` at the walk's start, the opened meta's
/// `wal_start_lsn`, never at the valid end.
///
/// A creating session starts at `Resume { append_pos: 0, prev_lsn:
/// u64::MAX, prev_crc: 0, durable_end: 0 }` (§12.2: "The creating session's
/// first record carries meta 0's, all-ones and 0").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Resume {
    /// The append position, where the first record goes.
    pub append_pos: u64,
    /// The start of the record before it (the chain head's `lsn`).
    pub prev_lsn: u64,
    /// That record's `crc` (the chain head's `crc`).
    pub prev_crc: u32,
    /// The largest LSN every record byte below which is known durable.
    pub durable_end: u64,
}

/// What one `append` did (§12.2): where the record went, and the
/// `SegmentEnd` written before it when it hopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Appended {
    /// The record's LSN.
    pub lsn: u64,
    /// The append position after it: `lsn` plus the record's length.
    pub end: u64,
    /// The record's `crc` field.
    pub crc: u32,
    /// The `SegmentEnd` written first at the old append position, its start
    /// and its `crc`; `None` when the record did not hop.
    pub segment_end: Option<(u64, u32)>,
}

/// A single-threaded WAL writer over `env`: the serial driver of a
/// [`Writer`] (the module doc). One thread uses it at a time.
pub struct Appender<'e, E: Env>
where
    E::File: Send + Sync,
{
    /// The writer it drives: `W_buf` unbounded, no frontier.
    writer: Writer<&'e E>,
    /// The append position, as the last call that returned `Ok` left it.
    pos: u64,
    /// The chain head there: the start and `crc` of the record before it.
    head: (u64, u32),
    /// `durable_end`: what the last `sync` that returned `Ok` reported.
    durable: u64,
}

impl<E: Env> fmt::Debug for Appender<'_, E>
where
    E::File: Send + Sync,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Appender")
            .field("pos", &self.pos)
            .field("head", &self.head)
            .field("durable", &self.durable)
            .finish_non_exhaustive()
    }
}

impl<'e, E: Env> Appender<'e, E>
where
    E::File: Send + Sync,
{
    /// An appender of boot `boot` over `env`, resumed at `at`. No I/O.
    ///
    /// `Invalid` for what [`Writer::new`] refuses: a `seg_size` that is no
    /// `wal_seg_size` (§12.1), a `durable_end` above the append position, and
    /// an append position that leaves a tail shorter than 57 bytes (§12.2).
    pub fn new(
        env: &'e E,
        dir: WalDir,
        seg_size: u64,
        boot: u32,
        at: Resume,
    ) -> Result<Self, StoreError> {
        Ok(Self {
            writer: Writer::new(env, dir, seg_size, boot, at, 0, u64::MAX)?,
            pos: at.append_pos,
            head: (at.prev_lsn, at.prev_crc),
            durable: at.durable_end,
        })
    }

    /// Appends `rec`, writes it, and returns where it went (§12.2). A hop's
    /// `SegmentEnd` is written first.
    ///
    /// The stop, once an `Env` call has failed: every later `append` and
    /// `sync` returns that error and makes no `Env` call (§9.2). `Invalid`,
    /// with no I/O and nothing changed, for a record of another boot, a
    /// `SegmentEnd` or a `Close`, one that `encode` refuses or that is longer than
    /// `wal_seg_size / 4`, and a position whose segment would end past
    /// `u64::MAX`.
    pub fn append(&mut self, rec: &Record<'_>) -> Result<Appended, StoreError> {
        let done = self.writer.append_as_is(rec)?;
        self.writer.commit(done.end, CommitMode::Off)?;
        self.pos = done.end;
        self.head = (done.lsn, done.crc);
        Ok(done)
    }

    /// Makes every record byte below `written_end` durable and reports
    /// `durable_end`: the writer's synced report (§12.4), which an `on` ack
    /// takes as its witness (I-ACK-PREFIX).
    ///
    /// It syncs every segment that holds a byte in `[durable_end,
    /// written_end)`, whether or not this appender wrote it, and nothing when
    /// that range is empty. A failed `sync_data` stops the appender as a
    /// failed write does, and `durable_end` stays where it was.
    pub fn sync(&mut self) -> Result<u64, StoreError> {
        self.writer.commit(self.pos, CommitMode::On)?;
        self.durable = self.pos;
        Ok(self.durable)
    }

    /// Closes the stream ([`Writer::close`]): syncs it and writes a `Close` behind
    /// it. Every later append is refused. The answer is the `Close`'s start, or
    /// `None` if its segment is not there whole.
    pub fn close(&mut self) -> Result<Option<u64>, StoreError> {
        let at = self.writer.close()?;
        self.durable = self.pos;
        Ok(at)
    }

    /// The append position: where the next record goes.
    pub fn position(&self) -> u64 {
        self.pos
    }

    /// The chain head: the start and `crc` of the record appended last, or
    /// the resumed pair when nothing was appended (§12.2).
    pub fn chain_head(&self) -> (u64, u32) {
        self.head
    }

    /// `written_end` (§12.4): equal to the append position here.
    pub fn written_end(&self) -> u64 {
        self.pos
    }

    /// `durable_end` (§12.4): what the last `sync` reported, or the resumed
    /// value.
    pub fn durable_end(&self) -> u64 {
        self.durable
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{Body, TxnId};
    use nucleus_env::{EnvError, MemEnv};

    const DIR: WalDir = WalDir::PLAIN;

    /// A record of `boot`'s transaction `n`.
    fn record(boot: u32, n: u64, body: Body<'_>) -> Record<'_> {
        Record {
            txn: TxnId { boot, n },
            body,
        }
    }

    /// The four readers.
    fn reads(app: &Appender<'_, MemEnv>) -> (u64, (u64, u32), u64, u64) {
        (
            app.position(),
            app.chain_head(),
            app.written_end(),
            app.durable_end(),
        )
    }

    /// The error of the environment in `r`.
    fn env_error<T: fmt::Debug>(r: Result<T, StoreError>) -> EnvError {
        match r {
            Err(StoreError::Env(e)) => e,
            other => panic!("not an environment's error: {other:?}"),
        }
    }

    /// Only an `Ok` moves what an appender reports, a failed write's chain
    /// head and a failed sync's `durable_end` included; and once it has
    /// stopped, the stop comes before any refusal (the module doc; §9.2).
    #[test]
    fn a_failed_call_moves_nothing() {
        // No `wal/`, so no segment can be made or opened.
        let env = MemEnv::new(1);
        let at = Resume {
            append_pos: 100,
            prev_lsn: 7,
            prev_crc: 9,
            durable_end: 50,
        };
        let resumed = (100, (7, 9), 100, 50);
        let commit = |boot| {
            let ops = Vec::new();
            record(boot, 1, Body::Commit { commit_ts: 1, ops })
        };

        let mut app = Appender::new(&env, DIR, 1024, 1, at).expect("new");
        assert_eq!(reads(&app), resumed);
        // A refusal: a well-formed `SegmentEnd`, which only a hop places, and a
        // `Close`, which only a close does.
        for body in [Body::SegmentEnd, Body::Close] {
            let own = record(1, 0, body);
            assert!(matches!(app.append(&own), Err(StoreError::Invalid(_))));
        }
        assert_eq!(reads(&app), resumed);
        // A write that fails, then the stop, before another boot's record is
        // refused.
        let stop = env_error(app.append(&commit(1)));
        assert_eq!(reads(&app), resumed);
        assert_eq!(env_error(app.append(&commit(2))), stop);
        assert_eq!(env_error(app.sync()), stop);
        assert_eq!(reads(&app), resumed);

        // A sync that fails.
        let mut app = Appender::new(&env, DIR, 1024, 1, at).expect("new");
        env_error(app.sync());
        assert_eq!(reads(&app), resumed);
    }
}
