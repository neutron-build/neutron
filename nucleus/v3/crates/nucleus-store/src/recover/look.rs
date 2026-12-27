//! The look behind the valid end (S-STORE §14 step 3a "A witness behind the end";
//! I-WAL-WITNESS; card A-7d-W2): whether a record that lies there proves that
//! synced bytes were lost.
//!
//! A **witness** is an intact record (its `lsn` is its place, its magic and its CRC
//! are that place's under the file's key, its `len` fits), of a boot not older than
//! the walk's last, whose stamped end lies above the valid end `E`: its writer had
//! synced every byte below that end, and at `E` they no longer read back.
//!
//! # Where it looks, in this order
//!
//! 1. At every byte of the rest of `E`'s segment, then of the whole segment behind
//!    it. From an intact record it goes on to the one behind it, from any other place
//!    to the next byte (mutants STAMP-SEGMENT-ONLY, STAMP-HOP-ONLY,
//!    STAMP-NEXT-BY-RECORD).
//! 2. In each further segment that `wal/` lists, in order, record by record from its
//!    first LSN to the first place that holds none.
//!
//! The first witness ends the look.
//!
//! # Invariants this module owns
//!
//! - **A stamp that claims nothing proves nothing.** All-ones is no distance, and
//!   the subtraction is checked: the walk judges no stamp (mutants
//!   STAMP-NO-CLAIM-COUNTS, STAMP-OLD-BOOT-COUNTS).
//! - **It writes nothing**, and a file that is missing or short holds nothing where
//!   it has no bytes.
//! - **A read error is no proof, ends no look and is told** (mutants
//!   STAMP-READ-ERROR-SILENT, STAMP-READ-ERROR-ENDS): [`Looked::unread`] has every
//!   stretch that was not seen for one. A stretch is read in pieces of at most
//!   64 KiB, and no record that reaches into an unread piece is intact.
//! - **Its CRC work is bounded**, whatever a client wrote (mutant LOOK-UNBOUNDED).
//!   See below.
//!
//! # The bound
//!
//! Whoever has the file's key can fill a segment with headers that are right in
//! every field but the CRC, each with a `len` of a quarter of the segment. A CRC over
//! each would take hours. CRC32C is linear, so the state after a record's last byte
//! follows from the state before its first byte and the record's own `crc` field:
//! the look keeps the state at every [`STEP`] bytes of the stretch, computes the
//! state that each candidate asks for at its end, and answers a batch of them in one
//! pass over the stretch, sorted by their ends (mutant LOOK-INDEX-WRONG).
//!
//! A stretch is searched for headers that a witness could have; with none of them
//! intact, there is no witness and no other header gets a CRC. So in a store that
//! only crashed the search costs compares alone, and no memory but one piece. If one
//! is intact, a second search asks after every header, since the one found may lie
//! inside a record that is intact and no witness. The index and the batch are
//! charged before they are made (mutant LOOK-UNCHARGED).

use std::fmt;

use nucleus_env::{Env, EnvError, File, OpenMode};

use crate::crc::crc32c;
use crate::meta::boot_id_older;
use crate::store::StoreError;
use crate::wal::segment::{WalDir, list_segments, segment_first, segment_path};
use crate::wal::{
    BOOT_AT, CRC_AT, LEN_AT, LSN_AT, POLY, RECORD_HEADER_LEN, STAMP_AT, max_record_len,
};

/// The most that one read asks for.
const PIECE: usize = 64 * 1024;
/// The distance between two states of the index. It divides [`PIECE`].
const STEP: usize = 128;
/// The most candidates of one batch.
const BATCH: usize = 1 << 17;
/// The bits of a distance that the first shift table covers.
const LOW_BITS: usize = 13;

const _: () = assert!(PIECE.is_multiple_of(STEP));

/// A record that proves the loss of synced bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Witness {
    /// Its start.
    pub lsn: u64,
    /// Its boot id.
    pub boot: u32,
    /// Its stamped end: every byte below was durable when it was sealed.
    pub stamped: u64,
}

/// A stretch of the WAL that the look could not see for a read error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unread {
    /// Its first LSN.
    pub from: u64,
    /// The LSN behind it; `u64::MAX` if the later segments could not be listed.
    pub to: u64,
    /// The failure.
    pub error: EnvError,
}

impl fmt::Display for Unread {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LSN {} to {}: {}", self.from, self.to, self.error)
    }
}

/// What a look found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Looked {
    /// The first witness.
    pub witness: Option<Witness>,
    /// What it could not read, up to there, in the order found.
    pub unread: Vec<Unread>,
    /// The bytes that went through the CRC.
    pub crc_bytes: u64,
    /// The most bytes of index, batch and tables held at once.
    pub held: u64,
}

/// Look behind the valid end `end` for a witness. `floor` is the boot id of the last
/// record that the walk accepted, or the opened meta's, and `room` the most bytes
/// that the look may hold.
///
/// # Errors
/// [`StoreError::OutOfMemory`] (53200) if `room` is too small.
pub fn look<E: Env>(
    env: &E,
    dir: WalDir,
    seg_size: u64,
    end: u64,
    floor: u32,
    room: u64,
) -> Result<Looked, StoreError> {
    let mut l = Look {
        env,
        dir,
        seg_size,
        end,
        floor,
        room,
        out: Looked::default(),
    };
    l.out.witness = l.run()?;
    Ok(l.out)
}

/// One look, and what it has found so far.
struct Look<'e, E> {
    env: &'e E,
    dir: WalDir,
    seg_size: u64,
    end: u64,
    floor: u32,
    room: u64,
    out: Looked,
}

/// The four fields that a header is judged by before its CRC.
struct Head {
    len: u32,
    crc: u32,
    stamp: u32,
    boot: u32,
}

impl<E: Env> Look<'_, E> {
    fn run(&mut self) -> Result<Option<Witness>, StoreError> {
        let first = segment_first(self.end, self.seg_size);
        // A segment that would end past `u64::MAX` holds no record.
        let Some(second) = first.checked_add(self.seg_size) else {
            return Ok(None);
        };
        for (seg, from) in [(first, self.end - first), (second, 0)] {
            if seg.checked_add(self.seg_size).is_none() {
                return Ok(None);
            }
            if let Some(found) = self.every_byte(seg, from)? {
                return Ok(Some(found));
            }
        }
        let later = match list_segments(self.env, self.dir, self.seg_size) {
            Ok(segments) => segments,
            Err(StoreError::Env(error)) => {
                self.unread(second.saturating_add(self.seg_size), u64::MAX, error);
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        for seg in later {
            if seg > second
                && seg.checked_add(self.seg_size).is_some()
                && let Some(found) = self.by_record(seg)
            {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    fn unread(&mut self, from: u64, to: u64, error: EnvError) {
        self.out.unread.push(Unread { from, to, error });
    }

    /// The segment's file. One that is missing holds nothing; one that cannot be
    /// opened is told, from `at` on.
    fn open(&mut self, seg: u64, at: u64) -> Option<E::File> {
        match self.env.open(&segment_path(self.dir, seg), OpenMode::Read) {
            Ok(file) => Some(file),
            Err(EnvError::NotFound { .. }) => None,
            Err(error) => {
                self.unread(at, seg + self.seg_size, error);
                None
            }
        }
    }

    /// The header at the start of `bytes`, which is at `lsn`, if it is one of that
    /// place and its record ends before `limit`, the segment's end.
    fn head(&self, bytes: &[u8], lsn: u64, limit: u64) -> Option<Head> {
        let bytes = bytes.first_chunk::<RECORD_HEADER_LEN>()?;
        let u32_at = |at: usize| {
            let field = bytes.get(at..)?.first_chunk()?;
            Some(u32::from_le_bytes(*field))
        };
        if u64::from_le_bytes(*bytes.get(LSN_AT..)?.first_chunk()?) != lsn {
            return None;
        }
        let marks = self.dir.key().marks(lsn);
        if bytes.first_chunk() != Some(&marks.magic) {
            return None;
        }
        let len = u32_at(LEN_AT)?;
        let long = u64::from(len);
        let fits = long >= RECORD_HEADER_LEN as u64
            && long <= max_record_len(self.seg_size)
            && long <= limit.saturating_sub(lsn);
        fits.then_some(Head {
            len,
            // The CRC alone: the place's pad is taken off.
            crc: u32_at(CRC_AT)? ^ marks.pad,
            stamp: u32_at(STAMP_AT)?,
            boot: u32_at(BOOT_AT)?,
        })
    }

    /// What an intact record with this header, at `lsn`, proves.
    fn proves(&self, head: &Head, lsn: u64) -> Option<Witness> {
        if head.stamp == u32::MAX || boot_id_older(head.boot, self.floor) {
            return None;
        }
        let stamped = lsn.checked_sub(u64::from(head.stamp))?;
        (stamped > self.end).then_some(Witness {
            lsn,
            boot: head.boot,
            stamped,
        })
    }

    // The two stretches.

    /// The segment `seg` from its byte `from` on, every byte tried.
    fn every_byte(&mut self, seg: u64, from: u64) -> Result<Option<Witness>, StoreError> {
        let Some(file) = self.open(seg, seg + from) else {
            return Ok(None);
        };
        let mut s = Stretch::new(file, seg, from, self.seg_size);
        let mut found = self.search(&mut s, false)?;
        if found.is_some() {
            found = self.search(&mut s, true)?;
        }
        for (at, len, error) in std::mem::take(&mut s.broken) {
            let from = s.first + at as u64;
            self.unread(from, from + len as u64, error);
        }
        Ok(found)
    }

    /// The first witness of the stretch. Not `every`: the first among the headers
    /// that a witness could have, wherever it lies. `every`: the first that the look
    /// comes to on its way from record to record.
    fn search(
        &mut self,
        s: &mut Stretch<E::File>,
        every: bool,
    ) -> Result<Option<Witness>, StoreError> {
        let limit = s.first + s.len as u64;
        let mut index: Option<Index> = None;
        // The first place behind the intact records found so far.
        let mut next = 0;
        // The first place that no window has held a whole header of.
        let mut untried = 0;
        let mut window = Vec::new();
        let mut at = 0;
        while at < s.len {
            // The window: what is left of the piece before, then this one. It begins
            // at a step, so that the index has a state there.
            let kept = window.len().min(RECORD_HEADER_LEN + STEP);
            let kept = kept - kept % STEP;
            window.drain(..window.len() - kept);
            let begins = at - kept;
            let Some(n) = s.read(at, &mut window) else {
                window.clear();
                at += PIECE;
                continue;
            };
            at += PIECE;
            if n == 0 {
                break;
            }
            let mut state = None;
            let mut i = usize::saturating_sub(untried, begins);
            untried = (begins + window.len() + 1).saturating_sub(RECORD_HEADER_LEN);
            while let Some(k) = find(
                window.get(i..).unwrap_or_default(),
                s.first + (begins + i) as u64,
            ) {
                i += k;
                let start = begins + i;
                let lsn = s.first + start as u64;
                let bytes = window.get(i..).unwrap_or_default();
                i += 1;
                let Some(head) = self.head(bytes, lsn, limit) else {
                    continue;
                };
                let proof = self.proves(&head, lsn);
                if !every && proof.is_none() {
                    continue;
                }
                let index = match &mut index {
                    Some(index) => index,
                    none => none.insert(self.index(s)?),
                };
                let before =
                    index.state(&window, begins, start + LSN_AT, &mut state, &mut self.out);
                let end = start + head.len as usize;
                index.batch.push(Candidate {
                    end: end as u32,
                    start: start as u32,
                    // The state behind the record's last byte, if it is intact.
                    want: index.tables.shift(!before, end - start - LSN_AT) ^ !head.crc,
                    proof: proof.is_some(),
                });
                if index.batch.len() == index.most
                    && let Some(found) = self.answer(s, index, every, &mut next)?
                {
                    return Ok(Some(found));
                }
            }
        }
        match &mut index {
            Some(index) => self.answer(s, index, every, &mut next),
            None => Ok(None),
        }
    }

    /// Makes the index of the stretch, charged first: one pass over it.
    fn index(&mut self, s: &mut Stretch<E::File>) -> Result<Index, StoreError> {
        let states = s.len / STEP + 2;
        let longest = usize::try_from(max_record_len(self.seg_size)).unwrap_or(usize::MAX);
        let high = (longest >> LOW_BITS) + 1;
        let most = BATCH.min(s.len);
        let words = states + (1 << LOW_BITS) + high;
        let held = words * size_of::<u32>() + most * size_of::<Candidate>() + PIECE;
        let held = held as u64;
        if held > self.room {
            return Err(StoreError::OutOfMemory(format!(
                "the look behind the WAL's end {} needs {held} bytes and pass 1 has {} left",
                self.end, self.room
            )));
        }
        self.out.held = self.out.held.max(held);
        let mut index = Index {
            states: Vec::with_capacity(states),
            tables: Shifts::new(high),
            batch: Vec::with_capacity(most),
            most,
        };
        let mut piece = Vec::with_capacity(PIECE);
        let mut state = 0;
        for at in (0..s.len).step_by(PIECE) {
            piece.clear();
            if s.read(at, &mut piece).is_none() {
                // Any states will do: nothing over a broken piece is intact.
                piece.resize(PIECE.min(s.len.saturating_sub(at)), 0);
            }
            for step in piece.chunks(STEP) {
                index.states.push(state);
                state = raw(state, step);
            }
            self.out.crc_bytes += piece.len() as u64;
        }
        index.states.push(state);
        Ok(index)
    }

    /// Which candidates of the batch are intact, in one pass over the stretch; and the
    /// first witness among them, as [`Look::search`] has it. The batch is empty then.
    fn answer(
        &mut self,
        s: &mut Stretch<E::File>,
        index: &mut Index,
        every: bool,
        next: &mut usize,
    ) -> Result<Option<Witness>, StoreError> {
        let mut batch = std::mem::take(&mut index.batch);
        batch.sort_unstable_by_key(|c| c.end);
        let mut piece = Vec::with_capacity(PIECE);
        let mut have = None;
        let mut state = None;
        for c in &mut batch {
            let (start, end) = (c.start as usize, c.end as usize);
            // The piece of the record's last byte.
            let of = (end - 1) / PIECE * PIECE;
            if have != Some(of) {
                piece.clear();
                have = Some(of);
                state = None;
                if s.read(of, &mut piece).is_none() {
                    piece.clear();
                }
            }
            let whole = piece.len() >= end - of && !s.breaks(start, end);
            let intact = whole && index.state(&piece, of, end, &mut state, &mut self.out) == c.want;
            if !intact {
                c.end = 0;
            }
        }
        batch.retain(|c| c.end != 0);
        batch.sort_unstable_by_key(|c| c.start);
        let mut found = None;
        for c in &batch {
            let start = c.start as usize;
            if every && start < *next {
                continue;
            }
            *next = c.end as usize;
            if c.proof {
                found = Some(start);
                break;
            }
        }
        batch.clear();
        index.batch = batch;
        let Some(start) = found else {
            return Ok(None);
        };
        // Its header once more, for what it says.
        let lsn = s.first + start as u64;
        let mut bytes = [0; RECORD_HEADER_LEN];
        let head = match s.file.read_at(s.from + start as u64, &mut bytes) {
            Ok(_) => self.head(&bytes, lsn, s.first + s.len as u64),
            Err(error) => {
                self.unread(lsn, lsn + bytes.len() as u64, error);
                None
            }
        };
        Ok(head.and_then(|head| self.proves(&head, lsn)))
    }

    // The segments further on.

    /// The segment `seg`, record by record from its first LSN.
    fn by_record(&mut self, seg: u64) -> Option<Witness> {
        let file = self.open(seg, seg)?;
        let limit = seg + self.seg_size;
        let mut pieces = Pieces {
            file,
            seg,
            at: 0,
            bytes: Vec::new(),
        };
        let mut lsn = seg;
        loop {
            match self.record(&mut pieces, lsn, limit) {
                Ok(Some((end, None))) => lsn = end,
                Ok(Some((_, found))) => return found,
                Ok(None) => return None,
                Err(error) => {
                    // Nor can the records behind it be reached.
                    self.unread(lsn, limit, error);
                    return None;
                }
            }
        }
    }

    /// The intact record at `lsn`: its end, and what it proves.
    fn record(
        &mut self,
        pieces: &mut Pieces<E::File>,
        lsn: u64,
        limit: u64,
    ) -> Result<Option<(u64, Option<Witness>)>, EnvError> {
        let mut bytes = Vec::with_capacity(RECORD_HEADER_LEN);
        while bytes.len() < RECORD_HEADER_LEN {
            let more = pieces.from(lsn + bytes.len() as u64)?;
            let more = more.get(..RECORD_HEADER_LEN - bytes.len()).unwrap_or(more);
            if more.is_empty() {
                return Ok(None);
            }
            bytes.extend_from_slice(more);
        }
        let Some(head) = self.head(&bytes, lsn, limit) else {
            return Ok(None);
        };
        let end = lsn + u64::from(head.len);
        let mut at = lsn + LSN_AT as u64;
        let mut crc = 0;
        while at < end {
            let more = pieces.from(at)?;
            let left = usize::try_from(end - at).unwrap_or(usize::MAX);
            let more = more.get(..left).unwrap_or(more);
            if more.is_empty() {
                return Ok(None);
            }
            crc = crc32c(crc, more);
            at += more.len() as u64;
            self.out.crc_bytes += more.len() as u64;
        }
        Ok((crc == head.crc).then(|| (end, self.proves(&head, lsn))))
    }
}

/// A part of one segment, from some byte to its end or the file's. Places in it are
/// counted from its own first byte, and its pieces begin there.
struct Stretch<F> {
    file: F,
    /// The LSN of its first byte.
    first: u64,
    /// That byte's place in the file.
    from: u64,
    /// Its length, once the file's end is met the bytes there are.
    len: usize,
    /// The pieces that could not be read: place, length, failure.
    broken: Vec<(usize, usize, EnvError)>,
}

impl<F: File> Stretch<F> {
    fn new(file: F, seg: u64, from: u64, seg_size: u64) -> Self {
        Stretch {
            file,
            first: seg + from,
            from,
            len: usize::try_from(seg_size - from).unwrap_or(usize::MAX),
            broken: Vec::new(),
        }
    }

    /// Appends the piece at `at` to `to` and gives its length, or `None` if it cannot
    /// be read, now or before. A short one ends the stretch: the file has no more.
    fn read(&mut self, at: usize, to: &mut Vec<u8>) -> Option<usize> {
        let len = PIECE.min(self.len.saturating_sub(at));
        if self.breaks(at, at + 1) {
            return None;
        }
        if len == 0 {
            return Some(0);
        }
        let had = to.len();
        to.resize(had + len, 0);
        let got = to.get_mut(had..).map_or(Ok(0), |piece| {
            self.file.read_at(self.from + at as u64, piece)
        });
        match got {
            Ok(n) => {
                to.truncate(had + n);
                if n < len {
                    self.len = at + n;
                }
                Some(n)
            }
            Err(error) => {
                to.truncate(had);
                let i = self.broken.partition_point(|(b, ..)| *b < at);
                self.broken.insert(i, (at, len, error));
                None
            }
        }
    }

    /// Whether a byte of `start..end` lies in a piece that could not be read.
    fn breaks(&self, start: usize, end: usize) -> bool {
        let i = self.broken.partition_point(|(b, len, _)| b + len <= start);
        self.broken.get(i).is_some_and(|(b, ..)| *b < end)
    }
}

/// A header whose record may be intact.
struct Candidate {
    /// Where its record ends in the stretch.
    end: u32,
    /// Where it begins.
    start: u32,
    /// The CRC state at `end`, if it is intact.
    want: u32,
    /// Whether it would be a witness.
    proof: bool,
}

/// The CRC states of a stretch, and the candidates that wait for an answer.
struct Index {
    /// The state from 0 at every [`STEP`] bytes.
    states: Vec<u32>,
    tables: Shifts,
    batch: Vec<Candidate>,
    /// How many candidates a batch takes.
    most: usize,
}

impl Index {
    /// The state at the place `at`, which is in or just behind `bytes`; those begin
    /// at the place `begins`, a step's. `last` is the state given last from the same
    /// bytes, and its place: from there on it costs the bytes between.
    fn state(
        &self,
        bytes: &[u8],
        begins: usize,
        at: usize,
        last: &mut Option<(usize, u32)>,
        out: &mut Looked,
    ) -> u32 {
        // One step before `at`, so that the bytes behind it are in `bytes`.
        let step = (at.saturating_sub(1) / STEP * STEP).max(begins);
        let (from, state) = match *last {
            Some((from, state)) if from >= step && from <= at => (from, state),
            _ => (
                step,
                self.states.get(step / STEP).copied().unwrap_or_default(),
            ),
        };
        let between = bytes.get(from - begins..at - begins).unwrap_or_default();
        let state = raw(state, between);
        out.crc_bytes += between.len() as u64;
        *last = Some((at, state));
        state
    }
}

/// The CRC register after `bytes`, from `state`: no inversion before or behind.
fn raw(state: u32, bytes: &[u8]) -> u32 {
    !crc32c(!state, bytes)
}

/// The register's move over any number of zero bytes, by two look-ups.
struct Shifts {
    /// x^(8·i) for `i` below 2^[`LOW_BITS`].
    low: Vec<u32>,
    /// x^(8·i·2^[`LOW_BITS`]).
    high: Vec<u32>,
}

/// The polynomials 1 and x^8, reflected: bit 31 is x^0.
const ONE: u32 = 1 << 31;
const BYTE: u32 = 1 << 23;

impl Shifts {
    fn new(high: usize) -> Shifts {
        let powers = |of: u32, n: usize| {
            let next = |last: &u32| Some(times(*last, of));
            std::iter::successors(Some(ONE), next)
                .take(n)
                .collect::<Vec<u32>>()
        };
        let mut low = powers(BYTE, (1 << LOW_BITS) + 1);
        let block = low.pop().unwrap_or(ONE);
        Shifts {
            low,
            high: powers(block, high),
        }
    }

    /// `state` after `n` zero bytes; `n` is less than a record may be long.
    fn shift(&self, state: u32, n: usize) -> u32 {
        let of = |table: &[u32], i: usize| table.get(i).copied().unwrap_or(ONE);
        let low = of(&self.low, n % (1 << LOW_BITS));
        times(times(state, low), of(&self.high, n >> LOW_BITS))
    }
}

/// The product of two polynomials modulo CRC32C's, four bits of `a` at a time, from
/// its highest powers down.
fn times(a: u32, b: u32) -> u32 {
    let b1 = by_x(b);
    let b2 = by_x(b1);
    let b3 = by_x(b2);
    let (low, high) = ([0, b3, b2, b2 ^ b3], [0, b1, b, b ^ b1]);
    let pick = |of: &[u32; 4], i: u32| of.get(i as usize & 3).copied().unwrap_or_default();
    let mut product = 0;
    for i in 0..u32::BITS / 4 {
        let bits = a >> (4 * i);
        let over = FOUR.get(product as usize & 15).copied();
        product = (product >> 4) ^ over.unwrap_or_default();
        product ^= pick(&low, bits) ^ pick(&high, bits >> 2);
    }
    product
}

/// What the four bits that a move by x^4 pushes out come back as.
const FOUR: [u32; 16] = {
    let mut all = [0; 16];
    let mut rest: &mut [u32] = &mut all;
    let mut i = 0;
    while let [first, more @ ..] = rest {
        *first = by_x(by_x(by_x(by_x(i))));
        rest = more;
        i += 1;
    }
    all
};

/// `a` times x.
const fn by_x(a: u32) -> u32 {
    (a >> 1) ^ (POLY & 0u32.wrapping_sub(a & 1))
}

/// How many places [`find`] tries at a time.
const LANES: usize = 16;

/// The first place in `bytes` whose header has that place's own `lsn`, and is there
/// whole; the first byte's is `lsn`. [`LANES`] places are tried at a time by the low
/// two bytes of the field, and only where one fits is the whole field compared.
fn find(bytes: &[u8], lsn: u64) -> Option<usize> {
    let places = (bytes.len() + 1).checked_sub(RECORD_HEADER_LEN)?;
    let hit = |i: &usize| {
        let field = bytes.get(i + LSN_AT..).and_then(<[u8]>::first_chunk::<8>);
        field.is_some_and(|f| u64::from_le_bytes(*f) == lsn + *i as u64)
    };
    let mut i = 0;
    while i + LANES <= places {
        let lanes = |at: usize| bytes.get(at..).and_then(<[u8]>::first_chunk::<LANES>);
        let (Some(low), Some(high)) = (lanes(i + LSN_AT), lanes(i + LSN_AT + 1)) else {
            break;
        };
        let first = (lsn + i as u64) as u16;
        let mut any = false;
        for ((l, h), k) in low.iter().zip(high).zip(0u16..) {
            any |= u16::from_le_bytes([*l, *h]) == first.wrapping_add(k);
        }
        if any && let Some(found) = (i..i + LANES).find(hit) {
            return Some(found);
        }
        i += LANES;
    }
    (i..places).find(hit)
}

/// A segment's file, read a piece at a time from its first byte on.
struct Pieces<F> {
    file: F,
    seg: u64,
    /// The place of `bytes` in the file.
    at: u64,
    bytes: Vec<u8>,
}

impl<F: File> Pieces<F> {
    /// The bytes from `lsn` on that one piece holds; none at the file's end.
    fn from(&mut self, lsn: u64) -> Result<&[u8], EnvError> {
        let at = lsn - self.seg;
        let piece = segment_first(at, PIECE as u64);
        if self.bytes.is_empty() || piece != self.at {
            self.bytes.resize(PIECE, 0);
            let got = self.file.read_at(piece, &mut self.bytes);
            self.bytes.truncate(*got.as_ref().unwrap_or(&0));
            self.at = piece;
            got?;
        }
        let skip = usize::try_from(at - piece).unwrap_or(usize::MAX);
        Ok(self.bytes.get(skip..).unwrap_or_default())
    }
}
