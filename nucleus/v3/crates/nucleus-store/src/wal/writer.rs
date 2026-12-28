//! The group-commit WAL writer (card A-6c; S-STORE §12.4, §12.2 "Order of
//! sealing", §12.5's writer rule, §12.6 "When the terms are taken", §9.2).
//!
//! Many threads append and commit at once. An append reserves a position,
//! seals the record and leaves its bytes in memory as a **flight**: one
//! reservation's bytes, a hop's `SegmentEnd` first. Whoever calls
//! [`Writer::commit`], [`Writer::write_ready`] or [`Writer::sync_ready`]
//! writes flights and syncs segments, one flight or one sync per step, so
//! one `sync_data` serves every commit written before it started. The
//! writer owns no thread: committing threads drive it (§12.4 "Writers",
//! "cooperatively by committing threads"), and a writer thread is a loop
//! over the same calls.
//!
//! # The locks
//!
//! Four mutexes and one condition variable, all the sync layer's
//! ([`crate::sync`], F2).
//!
//! | Lock | Guards | Held across |
//! |---|---|---|
//! | `order` | `ts_hi`, the last commit ts (I-WAL-TS-ORDER) | the caller's `next_ts`, and the append critical section inside it |
//! | `section` | the append position, the chain head, the open-chunk set, the commits above the frontier, the flights | nothing: a leaf |
//! | `queue`, with `progressed` | the two frontiers, the bytes in flight, the running sync, the stop | nothing; every wait is made under it |
//! | `handles` | the open segments, which of them this boot made usable, and the failure of a making or a rename: the **turn** of `wal/` | one segment's [`ensure_segment`], one recycling rename with its directory sync, or one `open` for a sync |
//!
//! Two nestings: `order` then `section`, and `handles` then `section` (a
//! rename reads the append position inside its turn, and a clean close reserves
//! its `Close` there). `section` is a leaf, so
//! neither closes a ring. A thread waits only in [`Writer::commit`] and in an
//! append that finds the buffer full, holding no lock of the writer.
//!
//! # Invariants this module owns
//!
//! - **One entry per reservation** (§12.4 "Append"). One hold of `section`
//!   places the record ([`place`]), updates the open-chunk set, seals the
//!   `SegmentEnd` of a hop and then the record, moves the chain head and the
//!   append position, and queues the flight. Every refusal comes before the
//!   first change, so an entry happens whole or not at all (mutant
//!   START-LSN-SPLIT-READ, §14).
//! - **The section is a leaf** (§12.4). Under it the thread takes no lock,
//!   calls no `Env` and waits for nothing, and a hop does nothing about the
//!   next segment (mutant APPEND-SECTION-IO). A `Chunk` never takes `order`,
//!   so a checkpoint that holds it does not hold up a `Chunk`.
//! - **Sealing order is reservation order** (§12.2). A record's `crc` is
//!   final when its reservation ends, so the head the next one reads is
//!   final too, and no batch waits on another's I/O (mutant
//!   SEAL-STALE-HEAD).
//! - **No stamp claims too much** (§12.2 "The durable stamp"; I-WAL-WITNESS). A
//!   record's stamp names the `durable_end` that its admission read under `queue`,
//!   before the reservation that seals it. `durable_end` only grows, and never
//!   passes the append position, so the claim was true, and lies at or below the
//!   record. A hop's `SegmentEnd` makes the same claim (mutants
//!   STAMP-ABOVE-DURABLE, STAMP-HOP-UNSTAMPED).
//! - **I-WAL-TS-ORDER** (§12.4). A `Commit` or a `CommitMarker` draws its ts
//!   and its position in one hold of `order`, and a ts not above the last
//!   one is refused; [`Writer::append_commit`] is the only way to append
//!   either, and [`Writer::append_admitted`] is its second half (mutant
//!   TS-AFTER-APPEND). The one exception is `append_as_is`,
//!   the serial driver's, which takes a record at the ts it carries.
//! - **The frontiers cover a contiguous prefix** (§12.4 "The two
//!   frontiers"). Flights are contiguous in LSN order. `written_end` is the
//!   end of the longest prefix of them whose writes have all returned; a
//!   later flight written first moves nothing (mutant ACK-OVER-HOLE).
//!   `durable_end` only ever takes a value `written_end` had.
//! - **What a sync witnesses.** A sync reads `written_end` before its first
//!   `sync_data` starts, and that value, not a later one, is what
//!   `durable_end` becomes. It syncs every segment that holds a byte of
//!   `[durable_end, written_end)`, whether or not this boot wrote it: after
//!   recovery `durable_end` starts below `written_end` (I-BOOT-DURABLE). It
//!   never goes to the append position, which may stand in a segment that
//!   does not exist yet. One sync runs at a time. A sync that ends after a
//!   making has failed witnesses nothing: its `sync_data` may have succeeded
//!   over what the making's `sync_all` lost. So the last thing before
//!   `durable_end` moves is a look at `handles`, which also waits out a
//!   making that is running (mutant SYNC-IGNORES-FAILED-MAKING).
//! - **The write rule** (§12.5). This boot's first write into a segment
//!   comes after [`ensure_segment`] has returned for it. One that failed is
//!   never run again, not even by a thread that was waiting for it.
//! - **The two acks** (I-ACK-PREFIX). [`CommitMode::On`] is acked once
//!   `durable_end` is at or above the record's end, [`CommitMode::Off`] once
//!   `written_end` is.
//! - **`W_buf`** (R-1-memory §5, §7.1). The bytes admitted and not yet below
//!   `written_end` are at most `w_buf`. An append is admitted before it
//!   takes `order` or `section`. One that finds no room writes the reserved
//!   flights itself, since perhaps nobody else will, and waits only when
//!   every one is claimed. Admitted bytes go back exactly once: with the
//!   flight that holds them, when `written_end` passes it, or by a drop
//!   guard, for what no flight took.
//! - **A held room** (card T-0). [`Writer::admit`] hands the admission out as a
//!   [`Room`], so that a caller's critical section around the append waits for no
//!   room (C-T0 §2.6, §3.1 step 1). At most `w_buf` bytes are held so, and an
//!   appender that finds no room may wait for one of them. What bounds that wait is
//!   the holder's rule, [`Room`]'s doc: it waits for mutexes only, whose holders
//!   wait for no room, so it always gets to its append or its drop, and either
//!   wakes the waiter (mutants ROOM-KEPT-ON-DROP, APPEND-WAITS-FOR-ROOM). A held
//!   room holds up no flight, no frontier and no flip: it is no reservation, and a
//!   checkpoint asks for no room.
//! - **The stop** (§9.2). A claimed flight and a running sync can be
//!   finished by nobody but the thread that has them, and no ack can pass
//!   them. So one that ends in an error or a panic stops the writer for good
//!   and wakes every waiter; the first stop wins. From then on every append,
//!   [`Writer::write_ready`], [`Writer::sync_ready`] and [`Writer::commit`]
//!   returns it, also for a frontier already reached: nothing is retried and
//!   nothing is acked. A call already past its look at the stop may finish
//!   its step: an append that was admitted draws its ts and reserves, a write
//!   makes its segment and writes, a sync ends its `sync_data`. What such a
//!   step moves is true, and acks nobody once the stop is set.
//! - **No lost wake-up.** A waiter reads `epoch` with the state it judged,
//!   and waits only if `epoch` has not moved since. Whatever could end a
//!   wait, a frontier's move, a stop, and room or a new flight for an
//!   appender, moves `epoch` under `queue` and then notifies. The store's
//!   mark (below) moves no `epoch`: a waiter looks at it under `queue` in the
//!   same hold that lets it sleep, and the broadcast ([`Writer::wake`]) takes
//!   `queue` before it notifies.
//! - **The flip's one entry** (§13 step 0 item 2, §12.6). [`Writer::flip`]
//!   reads `ts_hi`, the append position, the chain head and both terms of the
//!   replay start in one hold of `order` and, inside it, one of `section`,
//!   and in that hold drops every commit and every member whose ts is at or
//!   below `T`. It waits for nothing of the WAL there (mutants
//!   CKPT-PAIR-SPLIT-READ, START-LSN-SPLIT-READ).
//! - **One turn for `wal/`** (§12.4 "The stop"). Makings and recycling
//!   renames run one at a time, each in one hold of `handles` from its first
//!   change to the end of its `wal/` sync. One that fails is kept in
//!   `Handles::failed` before the hold ends, and none is begun after it;
//!   a panic poisons `handles`, which does the same. A rename chooses its
//!   source and its target inside its turn (mutant WAL-DIR-TURN-SKIPPED).
//! - **The stop and the store's mark** (§9.2). In a store
//!   ([`Writer::in_store`]) every look at the stop looks at the poison mark
//!   too: before an admission, in both waits, immediately before each write,
//!   making, rename and `sync_data`. The mark from a stop, and the broadcast to
//!   the store's other queues, are the caller's ([`crate::wal::store`],
//!   [`crate::ckpt`]; mutant WAL-ERR-NOT-POISON).
//!
//! - **The `Close` is the last record** (§12.4 "A clean close"; I-WAL-CLOSE).
//!   [`Writer::close`] reserves it in one hold of `handles` and, inside it, one of
//!   `section`, at a position below which all is durable, and that hold closes the
//!   section: no reservation (mutant CLOSE-NOT-LAST) and no recycling rename comes
//!   after it. A writer that has stopped, or whose store has failed, writes none
//!   (mutant CLOSE-AFTER-STOP).
//!
//! # Cost
//!
//! An append encodes the record and takes the CRC of its payload before it
//! enters any section; inside `section` it does one placement, one or two
//! 45-byte CRCs, and as many O(log len) combines and keyed hashes. A commit alone costs one
//! `write_at` and one `sync_data`. One condition variable wakes every
//! waiter at each move. Memory: `w_buf` bounds the records' bytes, each
//! flight and each member of the open-chunk set adds a small constant, and
//! one handle stays open per segment from `durable_end`'s on, so a caller
//! that never syncs keeps every segment it wrote open.
//!
//! # What it does not own
//!
//! The ts source (B-2a), which is `next_ts`; the entry by which a transaction
//! that ends with no marker leaves the open-chunk set (A-6d); `T` and the gate
//! ([`crate::wal::store`], [`crate::ckpt`]); the start state at open, [`Resume`] and `frontier` (A-7d); a
//! background flusher: an `off` commit becomes durable only with a later
//! sync, and flights not yet written are lost when the writer is dropped;
//! `W_buf`'s value, which has no default here.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Deref;
use std::sync::Arc;

use crate::ckpt::WalCut;
use crate::poison::{Poison, Sqlstate};
use crate::store::StoreError;
use crate::sync::{Condvar, Mutex, MutexGuard, Primitives, StdPrimitives};
use crate::wal::append::{Appended, Resume};
use crate::wal::record::SEGMENT_END_LEN;
use crate::wal::segment::{
    WalDir, check_seg_size, ensure_segment, existing_segment, recycle_lowest, segment_first,
    segment_path,
};
use crate::wal::{Body, Chain, Record, TxnId, Unsealed, encode, max_record_len, place};
use nucleus_env::{Env, EnvError, File, OpenMode};

/// The `Invalid` error of this module: a caller's mistake.
fn invalid(what: impl std::fmt::Display) -> StoreError {
    StoreError::Invalid(format!("WAL writer: {what}"))
}

/// The bytes a reservation holds of `W_buf`: its record's and its hop's
/// `SegmentEnd`'s, not the gap a hop leaves in the LSN range.
fn held(done: &Appended) -> u64 {
    let hop = done.segment_end.map_or(0, |_| SEGMENT_END_LEN);
    (done.end - done.lsn).saturating_add(hop)
}

/// The file type of the environment `D` points at.
type FileOf<D> = <<D as Deref>::Target as Env>::File;

/// `synchronous_commit` (§12.4 I-ACK-PREFIX): the frontier an ack waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CommitMode {
    /// Acked once `durable_end` is at or above the record's end: it, and
    /// every byte before it, survives a power cut.
    On,
    /// Acked once `written_end` is, before the sync: it survives a crash of
    /// the process, not a power cut.
    Off,
}

/// A member of the open-chunk set (§12.6): a chunked transaction with a
/// `Chunk` in this boot's stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OpenChunk {
    /// The LSN of its first `Chunk` (§12.6).
    pub first_lsn: u64,
    /// Its `CommitMarker`'s `commit_ts`, once that is reserved (§12.6).
    pub marker_ts: Option<u64>,
}

/// What one entry to the two critical sections reads (§13 step 0 item 2):
/// all of it describes one point of the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// The append position (§13's `wal_ckpt_end`).
    pub position: u64,
    /// The chain head (§12.2): the start and `crc` of the record reserved
    /// last, a `SegmentEnd` included, or the resumed pair.
    pub head: (u64, u32),
    /// The `commit_ts` of the last `Commit` or `CommitMarker` appended, or
    /// the frontier this boot started from (§13's `ts_ckpt_hi`).
    pub ts_hi: u64,
    /// The open-chunk set (§12.6), by `txn.n`.
    pub open: BTreeMap<u64, OpenChunk>,
    /// How many commits above the apply frontier the section still keeps
    /// (§12.6's first term): those that no flip and no [`Writer::applied`] has
    /// dropped. It decides nothing; the commit path's tests read it (card
    /// B-1c-B, C-12).
    pub above: usize,
}

/// The start and the `crc` of the record before another: that one's own
/// `prev_lsn` and `prev_crc` (§12.2).
type Prev = (u64, u32);

/// A member of the open-chunk set as the section keeps it.
struct Member {
    /// What [`Snapshot`] shows of it.
    chunk: OpenChunk,
    /// The record before its first `Chunk`.
    prev: Prev,
}

/// A `Commit` or `CommitMarker` above the apply frontier, as far as the
/// section knows it (§12.6's first term).
struct Above {
    /// Its `commit_ts`.
    ts: u64,
    /// Its LSN.
    lsn: u64,
    /// The record before it.
    prev: Prev,
}

/// One reservation's bytes on their way to the file.
struct Flight {
    /// The append position before the reservation: the previous flight's
    /// `end`, and what names this one.
    first: u64,
    /// The append position after it.
    end: u64,
    /// `(lsn, bytes)`: a hop's `SegmentEnd`, then the record. Moved out by
    /// the claim.
    writes: Vec<(u64, Vec<u8>)>,
    /// What `writes` holds of `W_buf` until `written_end` passes it.
    held: u64,
    /// Every one of `writes` has returned.
    written: bool,
}

/// What the append critical section guards.
struct Section {
    /// The append position.
    pos: u64,
    /// The chain head.
    head: (u64, u32),
    /// The open-chunk set, by `txn.n`.
    open: BTreeMap<u64, Member>,
    /// The commits that no flip and no [`Writer::applied`] has dropped, in ts
    /// order, which is LSN order (I-WAL-TS-ORDER).
    above: VecDeque<Above>,
    /// The highest ts that was dropped from `above`.
    dropped: u64,
    /// A flip is taking `T`: nothing but it drops from `above`.
    flipping: bool,
    /// Reserved and not yet below `written_end`, contiguous, in LSN order.
    flights: VecDeque<Flight>,
    /// How many of `flights`, from the front, are claimed: a claim takes
    /// the lowest unclaimed one, so the claimed are a prefix.
    claimed: usize,
    /// The clean close has begun: nothing is reserved any more.
    closed: bool,
}

/// What a reservation does to the open-chunk set.
#[derive(Clone, Copy)]
enum SetEntry {
    /// Nothing: a `Commit`.
    None,
    /// A `Chunk` of transaction `n`: its first adds the member.
    Chunk(u64),
    /// The `CommitMarker` of transaction `n`: records its ts.
    Marker(u64),
}

/// Why the writer stopped.
#[derive(Clone)]
enum Stop {
    /// The environment failed a write, a creation, an open or a sync.
    Env(EnvError),
    /// A write or a sync ended without a result: a panic, or an error that
    /// is not the environment's.
    Abandoned,
    /// Another part of the store failed, with this class.
    Store(Sqlstate),
}

impl Stop {
    /// The error every later call returns.
    fn error(&self) -> StoreError {
        match self {
            Stop::Env(e) => StoreError::Env(e.clone()),
            Stop::Abandoned => {
                StoreError::Internal("a WAL write or sync was abandoned (S-STORE §9.2)".into())
            }
            Stop::Store(class) => StoreError::Stopped(*class),
        }
    }
}

/// What the waits are about.
struct Queue {
    /// `written_end` (§12.4).
    written: u64,
    /// `durable_end` (§12.4).
    durable: u64,
    /// Bytes admitted and not yet below `written_end`.
    in_flight: u64,
    /// A sync is running.
    syncing: bool,
    /// Appenders waiting for room.
    hungry: usize,
    /// Moves whenever something a waiter could act on happens.
    epoch: u64,
    /// Set once, never cleared.
    stop: Option<Stop>,
}

impl Queue {
    /// The stop, as an error.
    fn check(&self) -> Result<(), StoreError> {
        self.stop.as_ref().map_or(Ok(()), |s| Err(s.error()))
    }

    /// Whether the frontier `mode` waits for is at or above `end`.
    fn reached(&self, end: u64, mode: CommitMode) -> bool {
        match mode {
            CommitMode::On => self.durable >= end,
            CommitMode::Off => self.written >= end,
        }
    }
}

/// The segments' files, by first LSN.
struct Handles<F> {
    /// Open handles, of segments at or above `durable_end`'s.
    files: BTreeMap<u64, Arc<F>>,
    /// The segments [`ensure_segment`] has returned for in this boot: only
    /// these are written to (§12.5).
    ensured: BTreeSet<u64>,
    /// The error a segment's making or a recycling rename failed with. The
    /// failing thread releases this lock before it sets the writer's stop, and a thread that takes
    /// the lock in between must neither make the segment again nor count a
    /// sync of its own: a later `sync_all` or `sync_data` may succeed over
    /// what the failed one lost.
    failed: Option<EnvError>,
}

impl<F> Handles<F> {
    /// The failed making or rename, as an error.
    fn check(&self) -> Result<(), StoreError> {
        self.failed
            .as_ref()
            .map_or(Ok(()), |e| Err(StoreError::Env(e.clone())))
    }
}

/// The group-commit writer over the environment `D` points at, a `&E` or an
/// `Arc<E>` (§12.4; the module doc). Every method takes `&self` and may be
/// called from any thread.
pub struct Writer<D, P: Primitives = StdPrimitives>
where
    D: Deref,
    D::Target: Env + Sized,
    FileOf<D>: Send + Sync,
{
    /// The environment every call goes through (§2).
    env: D,
    /// The store's WAL directory.
    dir: WalDir,
    /// `wal_seg_size`.
    seg_size: u64,
    /// The boot id every record carries (§12.2).
    boot: u32,
    /// The bound on `Queue::in_flight`.
    w_buf: u64,
    /// This boot's `SegmentEnd`, encoded once.
    segment_end: Unsealed,
    /// I-WAL-TS-ORDER's section; its value is `ts_hi`.
    order: Mutex<P, u64>,
    /// The append critical section, a leaf.
    section: Mutex<P, Section>,
    /// The frontiers, the room and the stop.
    queue: Mutex<P, Queue>,
    /// Notified after every move of `Queue::epoch` that a waiter may wait
    /// for.
    progressed: Condvar<P>,
    /// The segments' files.
    handles: Mutex<P, Handles<FileOf<D>>>,
    /// The store's poison mark (§9.2), or none for a writer of its own.
    mark: Option<Arc<Poison<P>>>,
}

impl<D, P: Primitives> Writer<D, P>
where
    D: Deref,
    D::Target: Env + Sized,
    FileOf<D>: Send + Sync,
{
    /// A writer of boot `boot` resumed at `at` (§12.4 "After recovery"),
    /// whose commits come after ts `frontier`, the frontier this boot
    /// started from (§13 step 0 item 2). No I/O.
    ///
    /// `written_end` starts at `at.append_pos`, `durable_end` at
    /// `at.durable_end`, which is never raised to the append position here,
    /// and the open-chunk set is empty (§12.6).
    ///
    /// `Invalid` unless `seg_size` is a `wal_seg_size` (§12.1),
    /// `at.durable_end ≤ at.append_pos`, the append position leaves a tail
    /// of at least 57 bytes (§12.2), and `w_buf` holds one record of the
    /// largest size and its hop's `SegmentEnd`: under a smaller buffer that
    /// record could never be admitted.
    pub fn new(
        env: D,
        dir: WalDir,
        seg_size: u64,
        boot: u32,
        at: Resume,
        frontier: u64,
        w_buf: u64,
    ) -> Result<Self, StoreError> {
        check_seg_size(seg_size)?;
        if at.durable_end > at.append_pos {
            return Err(invalid(format!(
                "durable_end {} is above the append position {}",
                at.durable_end, at.append_pos
            )));
        }
        let room = seg_size - at.append_pos.checked_rem(seg_size).unwrap_or(0);
        if room < SEGMENT_END_LEN {
            return Err(invalid(format!(
                "the append position {} leaves a tail of {room} bytes, shorter than a SegmentEnd \
                 (S-STORE §12.2)",
                at.append_pos
            )));
        }
        let least = max_record_len(seg_size).saturating_add(SEGMENT_END_LEN);
        if w_buf < least {
            return Err(invalid(format!(
                "W_buf {w_buf} is below {least}, one record of the largest size and its hop"
            )));
        }
        let segment_end = encode(&Record {
            txn: TxnId { boot, n: 0 },
            body: Body::SegmentEnd,
        })?;
        Ok(Self {
            env,
            dir,
            seg_size,
            boot,
            w_buf,
            segment_end,
            order: Mutex::new(frontier),
            section: Mutex::new(Section {
                pos: at.append_pos,
                head: (at.prev_lsn, at.prev_crc),
                open: BTreeMap::new(),
                above: VecDeque::new(),
                dropped: 0,
                flipping: false,
                flights: VecDeque::new(),
                claimed: 0,
                closed: false,
            }),
            queue: Mutex::new(Queue {
                written: at.append_pos,
                durable: at.durable_end,
                in_flight: 0,
                syncing: false,
                hungry: 0,
                epoch: 0,
                stop: None,
            }),
            progressed: Condvar::new(),
            handles: Mutex::new(Handles {
                files: BTreeMap::new(),
                ensured: BTreeSet::new(),
                failed: None,
            }),
            mark: None,
        })
    }

    /// The writer of a store whose poison mark is `mark` (§9.2): the mark stops
    /// the writer. Called before the writer is shared. Whoever does so has the
    /// store's broadcast reach [`Writer::wake`], and raises each error a call
    /// here returns, before it releases anything: that makes the mark.
    pub fn in_store(mut self, mark: Arc<Poison<P>>) -> Self {
        self.mark = Some(mark);
        self
    }

    /// The stop, or the store's mark if some other part of it failed.
    fn look(&self, q: &Queue) -> Result<(), StoreError> {
        q.check()?;
        self.marked()
    }

    /// The store's mark, as an error.
    fn marked(&self) -> Result<(), StoreError> {
        self.mark.as_ref().map_or(Ok(()), |m| m.check())
    }

    /// Wakes every waiter, which looks at the stop and at the store's mark:
    /// the writer's part of the store's broadcast (§9.2 item 4).
    pub fn wake(&self) {
        self.progressed.notify_all_under(&self.queue);
    }

    /// Appends a `Chunk` and returns where it went (§12.4 "Append"). Its
    /// transaction's first `Chunk` adds it to the open-chunk set in the same
    /// entry (§12.6). It never takes the I-WAL-TS-ORDER section.
    ///
    /// The bytes are written later. When the buffer is full this call writes
    /// flights itself and may wait for others' writes, so a caller must hold
    /// no lock that a write to the `Env` needs.
    ///
    /// `Invalid`, with nothing reserved, for another kind of record, another
    /// boot's, one that `encode` refuses or that is longer than
    /// `wal_seg_size / 4`, a `Chunk` after its transaction's marker, and a
    /// position whose segment would end past `u64::MAX`. The stop, once the
    /// writer has stopped (§9.2).
    pub fn append_chunk(&self, rec: &Record<'_>) -> Result<Appended, StoreError> {
        if !matches!(rec.body, Body::Chunk { .. }) {
            return Err(invalid("append_chunk takes a Chunk"));
        }
        let bytes = self.encode(rec)?;
        let charge = self.charge(&bytes)?;
        let done = self.reserve(bytes, charge.durable, None, SetEntry::Chunk(rec.txn.n))?;
        charge.settle(&done);
        Ok(done)
    }

    /// The first half of [`Writer::append_commit`], for a caller that must not wait
    /// inside a critical section of its own (C-T0 §3.1 step 1; card T-0): encodes
    /// `rec`, a `Commit` or a `CommitMarker`, and gets it its room in the buffer.
    /// [`Writer::append_admitted`] takes the [`Room`]; dropped, it gives the room
    /// back. The body's own `commit_ts` is a placeholder: any valid one will do.
    ///
    /// When the buffer is full this call writes flights itself and may wait for
    /// others' writes and for others' rooms. So the caller holds no lock that a
    /// write to the `Env` or the holder of a `Room` needs, and no `Room`.
    ///
    /// Errors as [`Writer::append_chunk`]'s. That a marker's transaction has a
    /// `Chunk`, and no marker yet, is judged at the append.
    pub fn admit(&self, rec: &Record<'_>) -> Result<Room<'_, D, P>, StoreError> {
        let set = match rec.body {
            Body::Commit { .. } => SetEntry::None,
            Body::CommitMarker { .. } => SetEntry::Marker(rec.txn.n),
            _ => return Err(invalid("a Room is for a Commit or a CommitMarker")),
        };
        let bytes = self.encode(rec)?;
        let charge = self.charge(&bytes)?;
        Ok(Room { charge, bytes, set })
    }

    /// Appends the record that `room` was given for, at the ts `next_ts` gives, and
    /// returns where it went and that ts (§12.4, I-WAL-TS-ORDER). The ts and the
    /// position are taken in one critical section.
    ///
    /// It waits for no room, no write, no sync and no frontier: only for that
    /// section and the append critical section inside it, whose holders wait for
    /// nothing either. Whatever the outcome, what the record does not fill of the
    /// room goes back.
    ///
    /// `next_ts` runs inside the section, at most once. It must neither wait on the
    /// WAL nor call this writer. If it fails, its error is returned and nothing is
    /// reserved; if it panics, the section is poisoned and every later commit and
    /// snapshot is refused.
    ///
    /// `Invalid` for another writer's room, a ts of `u64::MAX`, a ts not above the
    /// last one, a marker of a transaction with no `Chunk` or with a marker already,
    /// and a position whose segment would end past `u64::MAX`. A ts drawn by an
    /// append that is then refused is a gap: no record carries it. The store's mark
    /// first of all, if it was made since the admission (§9.2 item 2); the writer's
    /// own stop is the admission's and the ack's to see, since it is under `queue`.
    ///
    /// The commit is acked by [`Writer::commit`] on the returned `end`.
    pub fn append_admitted(
        &self,
        room: Room<'_, D, P>,
        next_ts: impl FnOnce() -> Result<u64, StoreError>,
    ) -> Result<(Appended, u64), StoreError> {
        let Room { charge, bytes, set } = room;
        if !std::ptr::eq(self, charge.writer) {
            return Err(invalid("the room of another writer"));
        }
        self.marked()?;
        let (done, ts) = {
            let mut ts_hi = self.order.lock()?;
            let ts = next_ts()?;
            if ts == u64::MAX || ts <= *ts_hi {
                return Err(invalid(format!(
                    "commit_ts {ts} after {} (S-STORE §12.4, I-WAL-TS-ORDER)",
                    *ts_hi
                )));
            }
            let done = self.reserve(bytes, charge.durable, Some(ts), set)?;
            *ts_hi = ts;
            (done, ts)
        };
        charge.settle(&done);
        Ok((done, ts))
    }

    /// [`Writer::admit`] and [`Writer::append_admitted`] in one, for a caller that
    /// holds nothing. `next_ts` runs after every check that needs no ts and after
    /// the record has its room.
    ///
    /// Errors as those two's.
    pub fn append_commit(
        &self,
        rec: &Record<'_>,
        next_ts: impl FnOnce() -> Result<u64, StoreError>,
    ) -> Result<(Appended, u64), StoreError> {
        self.append_admitted(self.admit(rec)?, next_ts)
    }

    /// Appends `rec` as it is, at its own `commit_ts`: the append of the
    /// serial driver [`Appender`](crate::wal::append::Appender), its one
    /// caller. The stop comes first, then the refusals, the admission and the
    /// reservation of any other append; a `SegmentEnd` and a `Close` are
    /// `Invalid`, since only a hop and [`Writer::close`] place them.
    ///
    /// It takes the I-WAL-TS-ORDER section for no kind of record, so nothing
    /// checks a `commit_ts` against the one before it and `ts_hi` does not
    /// move, and it neither reads nor changes the open-chunk set: the
    /// driver's tests append crafted streams. A store must never call it, nor
    /// append through the driver: [`Writer::append_commit`] and
    /// [`Writer::append_chunk`] own those two invariants, and a stream
    /// written past them breaks I-WAL-TS-ORDER and §12.6's replay start.
    pub(crate) fn append_as_is(&self, rec: &Record<'_>) -> Result<Appended, StoreError> {
        self.check()?;
        if matches!(rec.body, Body::SegmentEnd | Body::Close) {
            return Err(invalid(
                "a SegmentEnd or a Close is placed by the writer, never appended by a caller",
            ));
        }
        let bytes = self.encode(rec)?;
        let charge = self.charge(&bytes)?;
        let done = self.reserve(bytes, charge.durable, None, SetEntry::None)?;
        charge.settle(&done);
        Ok(done)
    }

    /// The refusals made before anything is admitted, and the O(len) work.
    fn encode(&self, rec: &Record<'_>) -> Result<Unsealed, StoreError> {
        if rec.txn.boot != self.boot {
            return Err(invalid(format!(
                "a record of boot {} in the WAL of boot {} (S-STORE §12.2)",
                rec.txn.boot, self.boot
            )));
        }
        let bytes = encode(rec)?;
        if bytes.len() as u64 > max_record_len(self.seg_size) {
            return Err(invalid(
                "a record longer than wal_seg_size / 4 (S-STORE §12.2)",
            ));
        }
        Ok(bytes)
    }

    /// Admits a record and its possible hop into `W_buf`, writing claimable
    /// flights itself while there is no room. The stop is returned here,
    /// before anything of the caller's happens.
    fn charge(&self, rec: &Unsealed) -> Result<Charge<'_, D, P>, StoreError> {
        let need = (rec.len() as u64).saturating_add(SEGMENT_END_LEN);
        loop {
            let seen = {
                let mut q = self.queue.lock()?;
                self.look(&q)?;
                let after = q.in_flight.saturating_add(need);
                if after <= self.w_buf {
                    q.in_flight = after;
                    return Ok(Charge {
                        writer: self,
                        left: need,
                        durable: q.durable,
                    });
                }
                q.epoch
            };
            // Nobody else may ever write what fills the buffer, so this
            // thread does.
            if self.write_ready()? {
                continue;
            }
            // Every flight is claimed, or its bytes are admitted and not
            // reserved yet: a publish, a new flight, a returned admission or
            // a stop moves `epoch`.
            let mut q = self.queue.lock()?;
            self.look(&q)?;
            if q.epoch == seen {
                q.hungry += 1;
                let mut q = self.progressed.wait(q)?;
                q.hungry -= 1;
            }
        }
    }

    /// The reservation: one entry to the append critical section, which
    /// takes no lock, does no I/O and waits for nothing (§12.4). `durable` is the
    /// `durable_end` that the admission read, for the stamps.
    fn reserve(
        &self,
        rec: Unsealed,
        durable: u64,
        ts: Option<u64>,
        set: SetEntry,
    ) -> Result<Appended, StoreError> {
        let len = rec.len() as u64;
        let mut s = self.section.lock()?;
        // Every refusal comes first: an entry is all of it or none.
        s.open_for("a record")?;
        let placed = place(s.pos, len, self.seg_size)?;
        let end = placed
            .lsn
            .checked_add(len)
            .ok_or_else(|| invalid("a record that ends past u64::MAX"))?;
        match set {
            SetEntry::None => {}
            SetEntry::Chunk(n) => {
                if s.open.get(&n).is_some_and(|m| m.chunk.marker_ts.is_some()) {
                    return Err(invalid("a Chunk after its transaction's CommitMarker"));
                }
            }
            SetEntry::Marker(n) => match s.open.get_mut(&n) {
                Some(m) if m.chunk.marker_ts.is_none() => m.chunk.marker_ts = ts,
                _ => return Err(invalid("a CommitMarker of no open chunked transaction")),
            },
        }
        // Nothing below can refuse. The head moves with each seal, so the
        // record names its hop's SegmentEnd.
        let first = s.pos;
        let mut writes = Vec::with_capacity(2);
        let mut segment_end = None;
        let key = self.dir.key();
        if let Some(q) = placed.segment_end {
            let sealed = self.segment_end.clone().seal(s.chain(q, durable), key);
            s.head = (q, sealed.crc());
            segment_end = Some(s.head);
            writes.push((q, sealed.into_bytes()));
        }
        let chain = s.chain(placed.lsn, durable);
        let prev = s.head;
        if let SetEntry::Chunk(n) = set {
            s.open.entry(n).or_insert(Member {
                chunk: OpenChunk {
                    first_lsn: placed.lsn,
                    marker_ts: None,
                },
                prev,
            });
        }
        if let Some(ts) = ts {
            s.above.push_back(Above {
                ts,
                lsn: placed.lsn,
                prev,
            });
        }
        let sealed = match ts {
            Some(ts) => rec.seal_at(chain, key, ts),
            None => rec.seal(chain, key),
        };
        let crc = sealed.crc();
        s.head = (placed.lsn, crc);
        s.pos = end;
        writes.push((placed.lsn, sealed.into_bytes()));
        let done = Appended {
            lsn: placed.lsn,
            end,
            crc,
            segment_end,
        };
        s.flights.push_back(Flight {
            first,
            end,
            writes,
            held: held(&done),
            written: false,
        });
        Ok(done)
    }

    /// Writes the lowest reservation nobody has claimed (§12.4 "Writers"):
    /// `true` when it did, `false` when there is none. It never waits for
    /// another thread's write or sync, only for the environment and for a
    /// segment that another thread is making usable.
    ///
    /// An error, or a panic of the environment's, stops the writer (§9.2).
    /// Once it has stopped, the stop is returned.
    pub fn write_ready(&self) -> Result<bool, StoreError> {
        let claim = {
            let mut s = self.section.lock()?;
            let i = s.claimed;
            let claim = s
                .flights
                .get_mut(i)
                .map(|f| (f.first, std::mem::take(&mut f.writes)));
            if claim.is_some() {
                s.claimed += 1;
            }
            claim
        };
        let Some((first, writes)) = claim else {
            self.check()?;
            return Ok(false);
        };
        self.guarded(|| {
            for (lsn, bytes) in writes {
                self.check()?;
                let seg = segment_first(lsn, self.seg_size);
                let file = self.usable(seg)?;
                // The making may have been long: §9.2 item 5's look comes
                // immediately before the write.
                self.marked()?;
                file.write_at(lsn - seg, &bytes)?;
            }
            self.publish(first)
        })?;
        Ok(true)
    }

    /// Marks the flight at `first` written and moves `written_end` over the
    /// contiguous prefix (§12.4 "The two frontiers"). The prefix is popped
    /// under `section` before `queue` moves, so whatever `written_end`
    /// passes has been written.
    fn publish(&self, first: u64) -> Result<(), StoreError> {
        let mut moved = None;
        {
            let mut s = self.section.lock()?;
            if let Some(f) = s.flights.iter_mut().find(|f| f.first == first) {
                f.written = true;
            }
            while s.flights.front().is_some_and(|f| f.written) {
                if let Some(f) = s.flights.pop_front() {
                    s.claimed = s.claimed.saturating_sub(1);
                    let freed = moved.map_or(0, |(_, n)| n) + f.held;
                    moved = Some((f.end, freed));
                }
            }
        }
        if let Some((end, freed)) = moved {
            let mut q = self.queue.lock()?;
            // Two publishers may arrive here in either order.
            q.written = q.written.max(end);
            q.in_flight = q.in_flight.saturating_sub(freed);
            self.progress(q);
        }
        Ok(())
    }

    /// Makes the written prefix durable (§12.4): `true` when it synced,
    /// `false` when all that is written is durable already or a sync is
    /// running. `durable_end` becomes `written_end` as it was when the sync
    /// started. Like [`Writer::write_ready`] it never waits for another
    /// thread's write or sync, only for the environment and for a segment
    /// that another thread is making usable.
    ///
    /// An error, or a panic of the environment's, stops the writer (§9.2): a
    /// failed `sync_data` is never tried again. So does a segment's making
    /// that failed before this sync ended: `durable_end` stays. Once the
    /// writer has stopped, the stop is returned.
    pub fn sync_ready(&self) -> Result<bool, StoreError> {
        let (from, to) = {
            let mut q = self.queue.lock()?;
            self.look(&q)?;
            if q.syncing || q.written <= q.durable {
                return Ok(false);
            }
            q.syncing = true;
            // Read before the sync starts: a byte written during it is not
            // witnessed.
            (q.durable, q.written)
        };
        self.guarded(|| {
            // `to > from`, so `to - 1` is a written byte's LSN.
            let last = segment_first(to - 1, self.seg_size);
            let mut seg = segment_first(from, self.seg_size);
            while seg <= last {
                self.check()?;
                let file = self.syncable(seg)?;
                self.marked()?;
                file.sync_data()?;
                // `last` is below `u64::MAX`, so a saturated sum ends the
                // loop.
                seg = seg.saturating_add(self.seg_size);
            }
            {
                // After the last `sync_data`: a making holds this lock from
                // before its `sync_all` until its failure is kept, so none
                // that failed before a `sync_data` above ended is missed.
                let mut h = self.handles.lock()?;
                h.check()?;
                // Nothing below `to`'s segment is written or synced again.
                let keep = segment_first(to, self.seg_size);
                h.files.retain(|s, _| *s >= keep);
                h.ensured.retain(|s| *s >= keep);
            }
            let mut q = self.queue.lock()?;
            q.durable = to;
            q.syncing = false;
            self.progress(q);
            Ok(())
        })?;
        Ok(true)
    }

    /// Returns once the frontier `mode` names is at or above `end`: the ack
    /// of the commit whose record ends there (I-ACK-PREFIX, §12.4), and
    /// §13's step 1 as `commit(wal_ckpt_end, On)`.
    ///
    /// It writes flights and syncs while there is some to do, and waits
    /// otherwise. While one thread syncs, the others write and wait, and the
    /// next sync covers them all: the group commit.
    ///
    /// The stop, once the writer has stopped, also when the frontier had
    /// reached `end` before (§9.2). `Invalid` for an `end` above the append
    /// position, which nothing would ever reach.
    pub fn commit(&self, end: u64, mode: CommitMode) -> Result<(), StoreError> {
        loop {
            let (seen, written) = {
                let q = self.queue.lock()?;
                self.look(&q)?;
                if q.reached(end, mode) {
                    return Ok(());
                }
                (q.epoch, q.written)
            };
            let worked = if written < end {
                self.write_ready()?
            } else {
                self.sync_ready()?
            };
            if worked {
                continue;
            }
            if written < end && end > self.position()? {
                return Err(invalid(format!("a wait for LSN {end}, never appended")));
            }
            // Others hold what this waits for, claimed or syncing; each ends
            // in a move of `epoch`.
            let q = self.queue.lock()?;
            self.look(&q)?;
            if q.epoch == seen {
                drop(self.progressed.wait(q)?);
            }
        }
    }

    /// The append position, the chain head, the last commit ts and the
    /// open-chunk set, read in one entry to the I-WAL-TS-ORDER section and,
    /// inside it, one to the append critical section (§13 step 0 item 2). It
    /// drops no member of the set: that is the flip's (A-7c). It reports, and
    /// does not look at the stop.
    pub fn snapshot(&self) -> Result<Snapshot, StoreError> {
        let ts_hi = self.order.lock()?;
        let s = self.section.lock()?;
        Ok(Snapshot {
            position: s.pos,
            head: s.head,
            ts_hi: *ts_hi,
            open: s.open.iter().map(|(n, m)| (*n, m.chunk)).collect(),
            above: s.above.len(),
        })
    }

    /// Every commit at or below `upto` is applied: the section forgets them,
    /// so that it keeps no more of them than there are commits between their
    /// append and their apply. The commit path calls it as its apply frontier
    /// moves; `upto` is never above that frontier. It frees memory and decides
    /// nothing: between [`Writer::flip_begins`] and [`Writer::flip`] it does
    /// nothing.
    ///
    /// # Errors
    /// `Poisoned` alone.
    pub fn applied(&self, upto: u64) -> Result<(), StoreError> {
        let mut s = self.section.lock()?;
        if !s.flipping {
            s.drop_through(upto);
        }
        Ok(())
    }

    /// Before a flip reads `T`: from here on nothing is forgotten above the `T`
    /// it will read, though the frontier may move again before
    /// [`Writer::flip`].
    ///
    /// # Errors
    /// `Poisoned` alone.
    pub fn flip_begins(&self) -> Result<(), StoreError> {
        self.section.lock()?.flipping = true;
        Ok(())
    }

    /// The WAL at a flip whose apply frontier is `t` (§13 step 0 item 2), read
    /// in one entry to the I-WAL-TS-ORDER section and, inside it, one to the
    /// append critical section. The caller holds the epoch gate exclusively.
    ///
    /// `start` is §12.6's: the first commit above `t`, or the first `Chunk` of
    /// a transaction with no marker or one above `t`, or the append position,
    /// whichever is lowest, with the record before it. The same entry drops
    /// what is at or below `t`. Like [`Writer::snapshot`] it reports, and does
    /// not look at the stop; nor does it wait for anything of the WAL.
    ///
    /// # Errors
    /// `Internal` if a commit above `t` was forgotten: the caller of
    /// [`Writer::applied`] named one that was not applied.
    pub fn flip(&self, t: u64) -> Result<WalCut, StoreError> {
        let ts_hi = self.order.lock()?;
        let mut s = self.section.lock()?;
        s.flipping = false;
        if s.dropped > t {
            return Err(StoreError::Internal(format!(
                "commit {} is forgotten and the flip's T is {t} (S-STORE §12.6)",
                s.dropped
            )));
        }
        s.drop_through(t);
        s.open
            .retain(|_, m| m.chunk.marker_ts.is_none_or(|ts| ts > t));
        let mut first = (s.pos, s.head);
        if let Some(a) = s.above.front() {
            first = (a.lsn, a.prev);
        }
        for m in s.open.values() {
            if m.chunk.first_lsn < first.0 {
                first = (m.chunk.first_lsn, m.prev);
            }
        }
        Ok(WalCut {
            ckpt_end: s.pos,
            ts_hi: *ts_hi,
            start: first.0,
            start_prev: first.1.0,
            start_prev_crc: first.1.1,
        })
    }

    /// Step 1 (§13): returns once every byte below `cut.ckpt_end` is written
    /// and synced, and the segment that holds `cut.start` exists durably with
    /// its length. The answer is `durable_end`.
    ///
    /// A start below the append position lies in a segment that holds a
    /// record, so it was made before that record was written. One at the
    /// append position, at a segment's first LSN, may have no segment yet: it
    /// is made here, in the turn and by the write rule's own path (mutant
    /// START-SEG-NOT-ENSURED).
    ///
    /// # Errors
    /// As [`Writer::commit`]'s.
    pub fn make_durable(&self, cut: &WalCut) -> Result<u64, StoreError> {
        self.commit(cut.ckpt_end, CommitMode::On)?;
        let seg = segment_first(cut.start, self.seg_size);
        if cut.start == cut.ckpt_end && cut.start == seg {
            self.guarded(|| {
                self.check()?;
                self.usable(seg).map(|_| ())
            })?;
        }
        Ok(self.frontiers()?.1)
    }

    /// Step 6 (§13; §12.1): recycles the segments wholly below `bound`, a
    /// durable meta's `wal_start_lsn`, lowest first. Each rename takes one turn
    /// of `handles`, with the makings: inside it the source and the target are
    /// chosen, the rename and its directory sync are made, and a failure of
    /// either is kept where a sync looks for a failed making, before the turn
    /// ends (A-6c-F3).
    ///
    /// # Errors
    /// The stop; an environment's failure, which stops the writer; `Internal`
    /// for a `bound` above `durable_end`.
    pub fn recycle_below(&self, bound: u64) -> Result<(), StoreError> {
        let durable = self.frontiers()?.1;
        if bound > durable {
            return Err(StoreError::Internal(format!(
                "recycling below {bound}, above durable_end {durable} (S-STORE §13)"
            )));
        }
        while self.recycle_one(bound)? {}
        Ok(())
    }

    /// One turn of [`Writer::recycle_below`]: whether it renamed a segment.
    fn recycle_one(&self, bound: u64) -> Result<bool, StoreError> {
        let mut renamed = false;
        self.guarded(|| {
            self.check()?;
            let mut h = self.handles.lock()?;
            h.check()?;
            let pos = {
                let s = self.section.lock()?;
                s.open_for("a recycling")?;
                s.pos
            };
            let one = recycle_lowest(&*self.env, self.dir, self.seg_size, bound, pos, || {
                self.marked()
            });
            if let Err(StoreError::Env(e)) = &one {
                h.failed = Some(e.clone());
            }
            renamed = one?.is_some();
            Ok(())
        })?;
        Ok(renamed)
    }

    /// The clean close (§12.4 "A clean close"): makes all that was appended
    /// durable, writes a `Close` behind it and syncs that. From its reservation on
    /// every append and every recycling is refused. The answer is the `Close`'s
    /// start.
    ///
    /// `None` if the file of the segment at the append position is missing or short:
    /// no `Close` is written, nothing is made, and that is no error. A life that has
    /// appended nothing may be the first here to write into that segment, so its two
    /// syncs come before the `Close` as they come before any first write (§12.5).
    ///
    /// The caller has ended whatever appends. An append that comes all the same is
    /// before the `Close` or refused. A [`Room`] that is still held is not waited
    /// for, and its append is refused.
    ///
    /// # Errors
    /// The stop or the store's mark, and then no `Close` is written; a failure of
    /// the environment's, after which the file may hold one, whole or torn: no
    /// open's verdict depends on it. `Invalid` for a second close.
    pub fn close(&self) -> Result<Option<u64>, StoreError> {
        let record = encode(&Record {
            txn: TxnId {
                boot: self.boot,
                n: 0,
            },
            body: Body::Close,
        })?;
        loop {
            // The stop comes first; and out here a refusal stops nothing.
            self.check()?;
            let at = {
                let s = self.section.lock()?;
                s.open_for("a second close")?;
                s.pos
            };
            self.commit(at, CommitMode::On)?;
            let mut out = None;
            self.guarded(|| {
                out = self.close_at(at, &record)?;
                Ok(())
            })?;
            if let Some(closed) = out {
                return Ok(closed);
            }
        }
    }

    /// One try of [`Writer::close`] at the position `at`, below which all is
    /// durable: `None` if the position has moved on.
    fn close_at(&self, at: u64, record: &Unsealed) -> Result<Option<Option<u64>>, StoreError> {
        let seg = segment_first(at, self.seg_size);
        self.check()?;
        let (file, bytes) = {
            // Held over the reservation, so that no rename runs beside it.
            let mut h = self.handles.lock()?;
            h.check()?;
            self.marked()?;
            let file = if h.ensured.contains(&seg) {
                h.files.get(&seg).cloned()
            } else {
                let there = existing_segment(&*self.env, self.dir, self.seg_size, seg);
                if let Err(StoreError::Env(e)) = &there {
                    h.failed = Some(e.clone());
                }
                there?.map(Arc::new)
            };
            let mut s = self.section.lock()?;
            s.open_for("a second close")?;
            if s.pos != at {
                return Ok(None);
            }
            s.closed = true;
            let Some(file) = file else {
                return Ok(Some(None));
            };
            // The stamp is 0: `at` is durable.
            let sealed = record.clone().seal(s.chain(at, at), self.dir.key());
            (file, sealed.into_bytes())
        };
        self.check()?;
        file.write_at(at - seg, &bytes)?;
        self.check()?;
        file.sync_data()?;
        Ok(Some(Some(at)))
    }

    /// The append position (§12.4). It reports, and does not look at the
    /// stop.
    pub fn position(&self) -> Result<u64, StoreError> {
        Ok(self.section.lock()?.pos)
    }

    /// `(written_end, durable_end)` (§12.4). It reports, and does not look
    /// at the stop: an ack is [`Writer::commit`]'s, never this pair's.
    pub fn frontiers(&self) -> Result<(u64, u64), StoreError> {
        let q = self.queue.lock()?;
        Ok((q.written, q.durable))
    }

    /// The error the writer stopped with, if it has, or the store's mark.
    fn check(&self) -> Result<(), StoreError> {
        self.look(&*self.queue.lock()?)
    }

    /// Tells every waiter that `q` has changed.
    fn progress(&self, mut q: MutexGuard<'_, P, Queue>) {
        q.epoch += 1;
        drop(q);
        self.progressed.notify_all();
    }

    /// Runs a claimed write or sync. Its end without a result, an error or
    /// a panic, stops the writer and wakes every waiter: nobody else can
    /// finish what it claimed.
    fn guarded(&self, work: impl FnOnce() -> Result<(), StoreError>) -> Result<(), StoreError> {
        let mut guard = StopOnDrop {
            writer: self,
            stop: Some(Stop::Abandoned),
        };
        let r = work();
        guard.stop = match &r {
            Ok(()) => None,
            Err(StoreError::Env(e)) => Some(Stop::Env(e.clone())),
            Err(StoreError::Stopped(class)) => Some(Stop::Store(*class)),
            Err(_) => Some(Stop::Abandoned),
        };
        r
    }

    /// The write rule: the segment's handle, once this boot has made the
    /// segment usable.
    fn usable(&self, seg: u64) -> Result<Arc<FileOf<D>>, StoreError> {
        let mut h = self.handles.lock()?;
        h.check()?;
        // The wait for the turn may have been long: §9.2 item 5's look, for a
        // failure elsewhere in the store.
        self.marked()?;
        if !h.ensured.contains(&seg) {
            let made = ensure_segment(&*self.env, self.dir, self.seg_size, seg);
            if let Err(StoreError::Env(e)) = &made {
                h.failed = Some(e.clone());
            }
            h.files.insert(seg, Arc::new(made?));
            h.ensured.insert(seg);
        }
        h.files
            .get(&seg)
            .cloned()
            .ok_or_else(|| invalid(format!("segment {seg} lost its handle")))
    }

    /// The handle a sync goes through: a segment an earlier boot wrote, and
    /// this one has not, is opened for it. A failed making is not looked for
    /// here: the look that counts comes after the sync.
    fn syncable(&self, seg: u64) -> Result<Arc<FileOf<D>>, StoreError> {
        let mut h = self.handles.lock()?;
        if let Some(f) = h.files.get(&seg) {
            return Ok(Arc::clone(f));
        }
        let file = Arc::new(
            self.env
                .open(&segment_path(self.dir, seg), OpenMode::ReadWrite)?,
        );
        h.files.insert(seg, Arc::clone(&file));
        Ok(file)
    }
}

impl Section {
    /// Forgets the commits at or below `ts`.
    fn drop_through(&mut self, ts: u64) {
        while self.above.front().is_some_and(|a| a.ts <= ts) {
            if let Some(a) = self.above.pop_front() {
                self.dropped = a.ts;
            }
        }
    }

    /// Refuses `what` once the clean close has reserved its `Close`.
    fn open_for(&self, what: &str) -> Result<(), StoreError> {
        if self.closed {
            return Err(invalid(format!("{what} after the clean close")));
        }
        Ok(())
    }

    /// The chain fields of a record reserved at `lsn` now, and the `durable_end`
    /// that it is stamped with.
    fn chain(&self, lsn: u64, durable_end: u64) -> Chain {
        Chain {
            lsn,
            prev_lsn: self.head.0,
            prev_crc: self.head.1,
            durable_end,
        }
    }
}

/// A `Commit` or a `CommitMarker` that has its room in the buffer, and no ts and no
/// position yet ([`Writer::admit`]). Dropped, it gives the room back and wakes who
/// waits for it.
///
/// Whoever finds the buffer full may wait for this room. So its holder goes on to
/// [`Writer::append_admitted`] or drops it, and until then waits for nothing but a
/// mutex whose holder waits for no room, and asks for no second one: that wait
/// could be for the first. A `Room` that is leaked is lost to the buffer.
#[must_use = "dropped, it gives the room back"]
pub struct Room<'w, D, P: Primitives = StdPrimitives>
where
    D: Deref,
    D::Target: Env + Sized,
    FileOf<D>: Send + Sync,
{
    /// The room.
    charge: Charge<'w, D, P>,
    /// The record.
    bytes: Unsealed,
    /// What its reservation does to the open-chunk set.
    set: SetEntry,
}

/// Bytes admitted into `W_buf` and not yet a flight's. Dropped on every way
/// out of an append, a refusal and a panic included, it gives them back.
struct Charge<'w, D, P: Primitives>
where
    D: Deref,
    D::Target: Env + Sized,
    FileOf<D>: Send + Sync,
{
    /// Whose room it is.
    writer: &'w Writer<D, P>,
    /// How much of it no flight holds.
    left: u64,
    /// `durable_end` at the admission.
    durable: u64,
}

impl<D, P: Primitives> Charge<'_, D, P>
where
    D: Deref,
    D::Target: Env + Sized,
    FileOf<D>: Send + Sync,
{
    /// The reservation is made: its bytes are the flight's now, the rest
    /// goes back, and an appender waiting for room learns of a flight it
    /// can write.
    fn settle(mut self, done: &Appended) {
        self.left = self.left.saturating_sub(held(done));
    }
}

impl<D, P: Primitives> Drop for Charge<'_, D, P>
where
    D: Deref,
    D::Target: Env + Sized,
    FileOf<D>: Send + Sync,
{
    fn drop(&mut self) {
        // A poisoned `queue` admits nobody, so there is no room to give back.
        if let Ok(mut q) = self.writer.queue.lock() {
            q.in_flight = q.in_flight.saturating_sub(self.left);
            if q.hungry > 0 {
                self.writer.progress(q);
            } else {
                q.epoch += 1;
            }
        }
    }
}

/// Stops the writer when dropped with a stop still set (§9.2).
struct StopOnDrop<'w, D, P: Primitives>
where
    D: Deref,
    D::Target: Env + Sized,
    FileOf<D>: Send + Sync,
{
    /// The writer to stop.
    writer: &'w Writer<D, P>,
    /// `Abandoned` while the work runs, so a panic leaves it behind.
    stop: Option<Stop>,
}

impl<D, P: Primitives> Drop for StopOnDrop<'_, D, P>
where
    D: Deref,
    D::Target: Env + Sized,
    FileOf<D>: Send + Sync,
{
    fn drop(&mut self) {
        let Some(stop) = self.stop.take() else {
            return;
        };
        if let Ok(mut q) = self.writer.queue.lock() {
            q.stop.get_or_insert(stop);
            self.writer.progress(q);
        } else {
            // `queue` is poisoned, which every waiter returns once woken.
            self.writer.progressed.notify_all();
        }
    }
}
