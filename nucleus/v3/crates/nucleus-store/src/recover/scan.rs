//! Pass 1 of an open (S-STORE §14 steps 3, 3a and 3b; card A-7d-C): one walk
//! of the WAL from a meta's replay start, what pass 2 and the writer need of
//! it, and every reason not to trust it, each with its cut.
//!
//! [`pass1`] gives facts; what an open does with them is the open's. A
//! read-write open goes on only over [`Pass1::whole`], whose error is its
//! refusal. A read-only open serves whatever [`Pass1`] describes: a complete
//! open if [`Pass1::causes`] is empty, else salvage (§14.1).
//!
//! # Invariants this module owns
//!
//! - **It writes nothing**: [`walk`] only opens and reads (§14.2, "nothing
//!   written").
//! - **Every fact is of the records below [`Pass1::end`]** (§14.1): the
//!   markers, the largest ts, the coverage and the dependencies. Where several
//!   cuts apply, `end` is the lowest. A splice's cut and a dependency's lie
//!   below records the walk had accepted, so the walk is made again up to the
//!   cut; each walk ends lower than the one before (mutants
//!   SPLICE-SALVAGE-PAST-CUT, SPLICE-MARKER-PAST-CUT, DEP-SALVAGE-PAST-CUT).
//! - **A cut is no valid end.** Only a [`Whole`] is truncated, and only a pass
//!   1 with no cause gives one, so nothing is cut off behind damage, behind a
//!   read error, or below `wal_ckpt_end`.
//! - **The look comes once, behind the coverage check and before step 3b** (§14
//!   step 3a): at the valid end of a walk without a cause, unless a `Close` that
//!   counts stands there (§12.2; mutants STAMP-IGNORED, CLOSE-AS-PROOF,
//!   CLOSE-OVER-NEWER-META). Its witness is a cause whose cut is that end. What it
//!   could not read is told ([`Pass1::unread`]).
//! - **The read cut** (§12.5 "Read errors"; row A-6b-F1) is where the walk was
//!   to read its next record: the end of the last one, or the next segment's
//!   first LSN after a `SegmentEnd`.
//! - **A transaction ends with its one marker.** A second marker, or a `Chunk`
//!   behind the marker, is damage at that record, as a malformed one is: pass
//!   2 would have two timestamps for one chunk.
//!
//! # What it does not own
//!
//! The walk's checks ([`crate::wal::walk`]); the fence before the first write,
//! the retire write, and pass 2 with the check that it ends where this one did
//! (cards A-7d-B2, A-7d-E, A-7d-F). The memory ledger: [`pass1`] counts what it
//! collects and the longest record against a limit, but the walk's buffer grows
//! before the record is accepted, to at most a segment (R-1-memory §5.3).

use std::collections::BTreeMap;
use std::fmt;

use nucleus_env::{Env, EnvError};

use super::look::{Unread, Witness, look};
use crate::meta::{Meta, boot_id_older};
use crate::store::StoreError;
use crate::wal::segment::{WalDir, check_seg_size, segment_first};
use crate::wal::walk::{Accepted, Last, StopReason, WalkEnd, WalkStart, walk};
use crate::wal::{Body, Op, TxnId};

/// What `M` (R-1-memory §5.3) is charged for a marker above `T`.
const MARKER_BYTES: u64 = 48;
/// The same for a chunked transaction that has no marker yet and carries an op
/// step 3b looks at.
const PENDING_BYTES: u64 = 96;
/// The same for a `CreateTree`.
const CREATE_BYTES: u64 = 8;

/// Why the WAL is not whole (§14 steps 3 to 3b).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cause {
    /// The segment that holds `wal_start_lsn` is missing (I-WAL-START).
    StartSegmentMissing,
    /// A read failed, or an open of a segment that is there (§12.5 "Read
    /// errors"). No damage: a later open may read those bytes.
    ReadError {
        /// The read cut.
        at: u64,
        /// The failure.
        error: EnvError,
    },
    /// A record names another predecessor than the one the walk accepted
    /// (I-WAL-CHAIN).
    Splice {
        /// The record's start.
        lsn: u64,
        /// The `prev_lsn` it carries.
        prev_lsn: u64,
        /// The `prev_crc` it carries.
        prev_crc: u32,
        /// The start of the record before it.
        want_prev_lsn: u64,
        /// That record's `crc`.
        want_prev_crc: u32,
    },
    /// A record that does not decode, or that belongs to a transaction whose
    /// marker is behind it.
    Malformed {
        /// The record's start.
        lsn: u64,
        /// What is wrong with it.
        detail: String,
    },
    /// A segment file ends where the walk needed a byte (§12.5 "Short
    /// segments").
    ShortSegment {
        /// The position the walk had reached.
        lsn: u64,
        /// The segment's first LSN.
        segment: u64,
        /// The file's length.
        file_len: u64,
    },
    /// A commit that pass 2 would apply needs a later checkpoint than the
    /// opened one (I-CKPT-DEP).
    Dependency {
        /// The record with the `RequireCkpt`.
        lsn: u64,
        /// The checkpoint it names.
        ckpt_id: u64,
        /// The commit record of its transaction: the cut.
        commit_lsn: u64,
    },
    /// A `DropTree` that pass 2 would apply has a watermark that is not below
    /// its commit's ts (§10.5 "Bound").
    DropBound {
        /// The record with the `DropTree`.
        lsn: u64,
        /// Its watermark.
        w: u64,
        /// The commit's ts.
        commit_ts: u64,
        /// The commit record of its transaction: the cut.
        commit_lsn: u64,
    },
    /// The WAL does not cover the image (I-WAL-COVER).
    WalLoss,
    /// A record behind the valid end says that bytes from there on had been synced,
    /// and they do not read back (I-WAL-WITNESS).
    Lost {
        /// The valid end: the cut.
        end: u64,
        /// The record.
        witness: Witness,
    },
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Cause::StartSegmentMissing => write!(f, "start segment missing"),
            Cause::ReadError { at, error } => write!(f, "read error at LSN {at}: {error}"),
            Cause::Splice {
                lsn,
                prev_lsn,
                prev_crc,
                want_prev_lsn,
                want_prev_crc,
            } => write!(
                f,
                "WAL splice: the record at LSN {lsn} names {prev_lsn} (crc {prev_crc:#010x}) \
                 before it, and {want_prev_lsn} (crc {want_prev_crc:#010x}) is"
            ),
            Cause::Malformed { lsn, detail } => {
                write!(f, "malformed record at LSN {lsn}: {detail}")
            }
            Cause::ShortSegment {
                lsn,
                segment,
                file_len,
            } => write!(
                f,
                "short segment: the file of segment {segment} has {file_len} bytes, and the walk \
                 had reached LSN {lsn}"
            ),
            Cause::Dependency {
                lsn,
                ckpt_id,
                commit_lsn,
            } => write!(
                f,
                "checkpoint dependency: the record at LSN {lsn}, committed at LSN {commit_lsn}, \
                 needs checkpoint {ckpt_id}"
            ),
            Cause::DropBound {
                lsn,
                w,
                commit_ts,
                commit_lsn,
            } => write!(
                f,
                "the DropTree at LSN {lsn}, committed at LSN {commit_lsn}, has w {w}, not below \
                 its commit_ts {commit_ts}"
            ),
            Cause::WalLoss => write!(f, "WAL loss"),
            Cause::Lost { end, witness } => write!(
                f,
                "synced records are lost behind the valid end {end}: the record at LSN {} of boot \
                 {} says that everything below {} was durable",
                witness.lsn, witness.boot, witness.stamped
            ),
        }
    }
}

/// What pass 1 found, of the records from the meta's `wal_start_lsn` to
/// [`Pass1::end`].
#[derive(Debug, Clone)]
pub struct Pass1 {
    /// The meta it started from.
    pub meta: Meta,
    /// The valid end, or, if there is a cause, the lowest cut (§14.1). Pass 2
    /// ends here.
    pub end: u64,
    /// The last record: pass 2 must end with the same one (§14 step 4).
    pub last: Option<Last>,
    /// The newest boot id among the records.
    pub newest_boot: Option<u32>,
    /// How many records there are, `SegmentEnd`s included.
    pub records: u64,
    /// The `commit_ts` of every `CommitMarker` above `T`, by transaction: pass
    /// 2 applies these transactions' chunks, at that ts, and no others.
    pub markers: BTreeMap<(u32, u64), u64>,
    /// The largest `commit_ts` of a `Commit` or a `CommitMarker`.
    pub largest_ts: Option<u64>,
    /// The tree ids of the `CreateTree`s that pass 2 applies, for the charge of
    /// their root-table entries (§14 step 3b).
    pub creates: Vec<u64>,
    /// The record of a `DropTree` that pass 2 applies, if there is one.
    pub drops: Option<u64>,
    /// The bytes of `M`: what pass 1 collected, and its longest record. What the
    /// look held beside them is given back.
    pub charged: u64,
    /// What the look behind the valid end could not read.
    pub unread: Vec<Unread>,
    /// In the order they were found.
    causes: Vec<Cause>,
    /// Which check ended the walk at `end`, when nothing else did.
    stop: Option<StopReason>,
}

/// A pass 1 without a cause: its end is a valid end, which step 5 may truncate
/// at ([`Whole::truncate`]).
#[derive(Debug, Clone, Copy)]
pub struct Whole<'a> {
    /// The facts.
    pub(super) facts: &'a Pass1,
}

impl Pass1 {
    /// Why the WAL is not whole, in the order found; empty if it is.
    pub fn causes(&self) -> &[Cause] {
        &self.causes
    }

    /// The apply frontier once pass 2 has run (§14 "Afterwards").
    pub fn frontier(&self) -> u64 {
        self.largest_ts.unwrap_or(0).max(self.meta.t)
    }

    /// The chain head (§12.2): the last record, or the meta's pair.
    pub fn chain_head(&self) -> (u64, u32) {
        self.last.map_or(
            (self.meta.wal_start_prev, self.meta.wal_start_prev_crc),
            |last| (last.lsn, last.crc),
        )
    }

    /// The boot id of the `Close` that ended the walk (§12.2), if one did.
    pub(super) fn closed(&self) -> Option<u32> {
        match self.stop {
            Some(StopReason::Close { boot }) => Some(boot),
            _ => None,
        }
    }

    /// Whether the records reach meta `m`'s flip, by position and by ts. Of the
    /// meta pass 1 started from it is the coverage check (§14 step 3a).
    pub fn reaches(&self, m: &Meta) -> bool {
        covers(self.end, self.frontier(), m)
    }

    /// The proof of a fall-back from the failed meta `k` to the one this pass 1
    /// started from (§14 step 4a item 3): nothing of `k`'s image is lost. It
    /// needs no pass 1 from `k`, whose image may have failed before that.
    pub fn proves(&self, k: &Meta) -> bool {
        self.causes.is_empty() && self.reaches(k)
    }

    /// The facts of a whole WAL.
    ///
    /// # Errors
    /// A read-write open's refusal: the read error (58030) if the first cause is
    /// one, else [`StoreError::Corrupt`] (XX001) with every cause; XX001 too for a
    /// valid end that leaves a tail in which no record fits.
    pub fn whole(&self) -> Result<Whole<'_>, StoreError> {
        match (self.causes.first(), self.stop) {
            (None, Some(_)) => {
                let whole = Whole { facts: self };
                whole.check_tail()?;
                Ok(whole)
            }
            (Some(Cause::ReadError { error, .. }), _) => Err(StoreError::Env(error.clone())),
            _ => Err(StoreError::Corrupt(self.report())),
        }
    }

    /// The causes and the coverage in one line.
    pub fn report(&self) -> String {
        let causes: Vec<String> = self.causes.iter().map(Cause::to_string).collect();
        let m = &self.meta;
        format!(
            "WAL from checkpoint {}: {}; read from LSN {} to {}, frontier {}, T {}; \
             the checkpoint's wal_ckpt_end {} and ts_ckpt_hi {} are {}reached",
            m.ckpt_id,
            causes.join("; "),
            m.wal_start_lsn,
            self.end,
            self.frontier(),
            m.t,
            m.wal_ckpt_end,
            m.ts_ckpt_hi,
            if self.reaches(m) { "" } else { "not " },
        )
    }
}

/// Whether a WAL that ends at `end`, with the apply frontier `frontier`, reaches meta
/// `m`'s flip (§14 step 3a).
fn covers(end: u64, frontier: u64, m: &Meta) -> bool {
    end >= m.wal_ckpt_end && frontier >= m.ts_ckpt_hi
}

/// Pass 1 from meta `meta` over the WAL of its file. `boots` are the boot ids of the
/// file's metas ([`Header::boots`](super::header::Header::boots)), whichever of them
/// `meta` is: a `Close` that is older than one of them does not count. `limit` is the
/// most bytes it may hold.
///
/// # Errors
/// [`StoreError::OutOfMemory`] (53200) when `limit` is reached;
/// [`StoreError::Corrupt`] for a `wal_start_lsn` no segment holds;
/// [`StoreError::Invalid`] for a `wal_seg_size` that the open rule refuses. Any
/// other finding is a [`Cause`].
pub fn pass1<E: Env>(env: &E, meta: &Meta, boots: &[u32], limit: u64) -> Result<Pass1, StoreError> {
    let seg_size = u64::from(meta.identity.wal_seg_size);
    check_seg_size(seg_size)?;
    let start = WalkStart::from_meta(meta);
    if segment_first(start.lsn, seg_size)
        .checked_add(seg_size)
        .is_none()
    {
        return Err(StoreError::Corrupt(format!(
            "the WAL segment of wal_start_lsn {} ends past u64::MAX",
            start.lsn
        )));
    }
    let mut causes = Vec::new();
    let mut bound = None;
    let mut unread = Vec::new();
    loop {
        let mut facts = Facts::new(meta, seg_size, limit, bound);
        let dir = WalDir::of(&meta.identity);
        let walked = walk(env, dir, seg_size, &start, &mut |a| facts.see(a));
        let (end, stop) = match facts.halt.take() {
            Some(Halt::Bound(at)) => (at, None),
            Some(Halt::Malformed(lsn, detail)) => {
                causes.push(Cause::Malformed { lsn, detail });
                (lsn, None)
            }
            None => match walked {
                Err(StoreError::Env(error)) => {
                    let at = facts.next;
                    causes.push(Cause::ReadError { at, error });
                    (at, None)
                }
                Err(e) => return Err(e),
                Ok(w) => match w.end {
                    WalkEnd::Stop {
                        valid_end, reason, ..
                    } => (valid_end, Some(reason)),
                    WalkEnd::StartSegmentMissing { wal_start_lsn } => {
                        causes.push(Cause::StartSegmentMissing);
                        (wal_start_lsn, None)
                    }
                    WalkEnd::Malformed { lsn, detail } => {
                        causes.push(Cause::Malformed { lsn, detail });
                        (lsn, None)
                    }
                    WalkEnd::ShortRead {
                        lsn,
                        segment,
                        file_len,
                    } => {
                        causes.push(Cause::ShortSegment {
                            lsn,
                            segment,
                            file_len,
                        });
                        (lsn, None)
                    }
                    WalkEnd::Splice {
                        lsn,
                        prev_lsn,
                        prev_crc,
                        want_prev_lsn,
                        want_prev_crc,
                    } => {
                        causes.push(Cause::Splice {
                            lsn,
                            prev_lsn,
                            prev_crc,
                            want_prev_lsn,
                            want_prev_crc,
                        });
                        // The splice cut (§14 step 3a): no record that ends
                        // after `m` is kept. With none accepted it is `lsn`,
                        // the walk's start.
                        if facts.records > 0 {
                            bound = Some(want_prev_lsn.min(prev_lsn));
                            continue;
                        }
                        (lsn, None)
                    }
                },
            },
        };
        // Step 3a: the coverage, which is a cause below, then the look. A walk that is
        // made again has a cause already.
        let frontier = facts.largest_ts.unwrap_or(0).max(meta.t);
        let counts = match stop {
            Some(StopReason::Close { boot }) => !boots.iter().any(|b| boot_id_older(boot, *b)),
            _ => false,
        };
        if causes.is_empty() && stop.is_some() && covers(end, frontier, meta) && !counts {
            let floor = facts.last.map_or(meta.boot_id, |last| last.boot);
            let room = limit.saturating_sub(facts.charged);
            let looked = look(env, dir, seg_size, end, floor, room)?;
            unread = looked.unread;
            if let Some(witness) = looked.witness {
                causes.push(Cause::Lost { end, witness });
            }
        }
        // Step 3b, over the records below the cut.
        if let Some((cause, commit_lsn)) = facts.failing.take() {
            causes.push(cause);
            bound = Some(commit_lsn);
            continue;
        }
        let mut out = Pass1 {
            meta: meta.clone(),
            end,
            last: facts.last,
            newest_boot: facts.newest_boot,
            records: facts.records,
            markers: facts.markers,
            largest_ts: facts.largest_ts,
            creates: facts.creates,
            drops: facts.drops,
            charged: facts.charged,
            unread,
            causes,
            stop,
        };
        if !out.reaches(meta) {
            out.causes.push(Cause::WalLoss);
        }
        return Ok(out);
    }
}

/// Why the visitor ended the walk.
enum Halt {
    /// The record at this LSN ends after the bound.
    Bound(u64),
    /// The record at this LSN belongs to a transaction that has its marker.
    Malformed(u64, String),
}

/// What step 3b needs of one transaction's ops.
#[derive(Default)]
struct Needs {
    /// The first `RequireCkpt` above the opened `ckpt_id`: its record, its id.
    ckpt: Option<(u64, u64)>,
    /// The `DropTree` with the highest `w`: its record, its `w`.
    drop: Option<(u64, u64)>,
    /// The `CreateTree`s.
    creates: Vec<u64>,
}

impl Needs {
    fn is_empty(&self) -> bool {
        self.ckpt.is_none() && self.drop.is_none() && self.creates.is_empty()
    }
}

/// One walk's facts.
struct Facts {
    seg_size: u64,
    ckpt_id: u64,
    t: u64,
    limit: u64,
    bound: Option<u64>,
    /// Where the walk reads next.
    next: u64,
    last: Option<Last>,
    newest_boot: Option<u32>,
    records: u64,
    markers: BTreeMap<(u32, u64), u64>,
    largest_ts: Option<u64>,
    creates: Vec<u64>,
    drops: Option<u64>,
    /// Chunked transactions with no marker yet that step 3b may have to judge.
    pending: BTreeMap<(u32, u64), Needs>,
    /// The first transaction that step 3b refuses, and its commit record.
    failing: Option<(Cause, u64)>,
    /// The longest record.
    longest: u64,
    /// What stands in `M` now.
    charged: u64,
    halt: Option<Halt>,
}

fn key(txn: TxnId) -> (u32, u64) {
    (txn.boot, txn.n)
}

impl Facts {
    fn new(meta: &Meta, seg_size: u64, limit: u64, bound: Option<u64>) -> Facts {
        Facts {
            seg_size,
            ckpt_id: meta.ckpt_id,
            t: meta.t,
            limit,
            bound,
            next: meta.wal_start_lsn,
            last: None,
            newest_boot: None,
            records: 0,
            markers: BTreeMap::new(),
            largest_ts: None,
            creates: Vec::new(),
            drops: None,
            pending: BTreeMap::new(),
            failing: None,
            longest: 0,
            charged: 0,
            halt: None,
        }
    }

    /// Ends the walk. The error goes no further than [`pass1`], which looks at
    /// `halt` first.
    fn halt(&mut self, why: Halt) -> Result<(), StoreError> {
        self.halt = Some(why);
        Err(StoreError::Internal("pass 1 ended its walk".into()))
    }

    fn charge(&mut self, bytes: u64) -> Result<(), StoreError> {
        let want = self.charged.saturating_add(bytes);
        if want > self.limit {
            return Err(StoreError::OutOfMemory(format!(
                "pass 1 holds {} bytes at LSN {} and needs {bytes} more; its limit is {}",
                self.charged, self.next, self.limit
            )));
        }
        self.charged = want;
        Ok(())
    }

    /// The visitor: one accepted record.
    fn see(&mut self, a: &Accepted<'_>) -> Result<(), StoreError> {
        let lsn = a.frame.lsn;
        let end = lsn.saturating_add(u64::from(a.frame.len));
        if self.bound.is_some_and(|b| end > b) {
            return self.halt(Halt::Bound(lsn));
        }
        let longer = u64::from(a.frame.len).saturating_sub(self.longest);
        self.charge(longer)?;
        self.longest += longer;

        let txn = key(a.frame.txn);
        let behind_marker = matches!(
            a.record.body,
            Body::Chunk { .. } | Body::CommitMarker { .. }
        ) && self.markers.contains_key(&txn);
        if behind_marker {
            let detail = format!("transaction {txn:?} has its CommitMarker before it");
            return self.halt(Halt::Malformed(lsn, detail));
        }
        match &a.record.body {
            // The walk hands no `Close` out: it ends there.
            Body::SegmentEnd | Body::Close => {}
            Body::Commit { commit_ts, ops } => {
                self.largest_ts = self.largest_ts.max(Some(*commit_ts));
                if *commit_ts > self.t {
                    let mut needs = Needs::default();
                    self.gather(&mut needs, lsn, ops)?;
                    self.commits(needs, *commit_ts, lsn)?;
                }
            }
            Body::Chunk { ops, .. } => {
                let known = self.pending.remove(&txn);
                let was_known = known.is_some();
                let mut needs = known.unwrap_or_default();
                self.gather(&mut needs, lsn, ops)?;
                if !needs.is_empty() {
                    if !was_known {
                        self.charge(PENDING_BYTES)?;
                    }
                    self.pending.insert(txn, needs);
                }
            }
            Body::CommitMarker { commit_ts, .. } => {
                self.largest_ts = self.largest_ts.max(Some(*commit_ts));
                let needs = self.pending.remove(&txn);
                if needs.is_some() {
                    self.charged -= PENDING_BYTES;
                }
                let needs = needs.unwrap_or_default();
                if *commit_ts > self.t {
                    self.charge(MARKER_BYTES)?;
                    self.markers.insert(txn, *commit_ts);
                    self.commits(needs, *commit_ts, lsn)?;
                } else {
                    self.charged -= CREATE_BYTES * needs.creates.len() as u64;
                }
            }
        }

        let boot = a.frame.txn.boot;
        let crc = a.frame.crc;
        self.last = Some(Last { lsn, crc, boot });
        // The walk accepts no record older than the one before it.
        self.newest_boot = Some(boot);
        self.records += 1;
        self.next = if matches!(a.record.body, Body::SegmentEnd) {
            segment_first(lsn, self.seg_size).saturating_add(self.seg_size)
        } else {
            end
        };
        Ok(())
    }

    /// Adds what step 3b needs of the ops of the record at `lsn`.
    fn gather(&mut self, needs: &mut Needs, lsn: u64, ops: &[Op<'_>]) -> Result<(), StoreError> {
        for op in ops {
            match *op {
                Op::RequireCkpt { ckpt_id } if ckpt_id > self.ckpt_id => {
                    needs.ckpt.get_or_insert((lsn, ckpt_id));
                }
                Op::DropTree { w, .. } if needs.drop.is_none_or(|(_, max)| w > max) => {
                    needs.drop = Some((lsn, w));
                }
                Op::CreateTree { tree_id, .. } => {
                    self.charge(CREATE_BYTES)?;
                    needs.creates.push(tree_id);
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Pass 2 applies a transaction with these needs at `commit_ts`; its commit
    /// record is at `commit_lsn`. Only the first that fails counts: its commit
    /// record is the lowest.
    fn commits(
        &mut self,
        mut needs: Needs,
        commit_ts: u64,
        commit_lsn: u64,
    ) -> Result<(), StoreError> {
        self.creates.append(&mut needs.creates);
        self.drops = self.drops.or(needs.drop.map(|(lsn, _)| lsn));
        let cause = if let Some((lsn, ckpt_id)) = needs.ckpt {
            Cause::Dependency {
                lsn,
                ckpt_id,
                commit_lsn,
            }
        } else if let Some((lsn, w)) = needs.drop.filter(|&(_, w)| w >= commit_ts) {
            Cause::DropBound {
                lsn,
                w,
                commit_ts,
                commit_lsn,
            }
        } else {
            return Ok(());
        };
        self.failing.get_or_insert((cause, commit_lsn));
        Ok(())
    }
}
