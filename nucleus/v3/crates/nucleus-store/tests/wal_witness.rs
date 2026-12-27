//! Card A-7d-W2: `t_wal_witness` on crafted files (S-STORE §14 step 3a, §15
//! I-WAL-WITNESS). The look behind the valid end finds every record that proves a
//! loss of synced bytes where the spec says it looks, takes nothing else for one,
//! tells what it could not read, and gives a CRC to a bounded number of bytes.
//!
//! [`plain`] is a second look, written here from the spec's words: it holds whole
//! files in memory and tries every byte. The open's form is in `open_refuse.rs`, the
//! guard over sound stores in `open_store.rs`, `open_cut.rs` and `open_process.rs`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![allow(clippy::indexing_slicing)]

mod recover_support;

use std::collections::BTreeMap;

use nucleus_store::StoreError;
use nucleus_store::crc::crc32c;
use nucleus_store::recover::look::{Looked, Witness, look};
use nucleus_store::wal::segment::segment_path;
use recover_support::{Disk, FILE, KEY, Rng, dir, reseal};

const NO_LIMIT: u64 = u64::MAX;
/// The walk's last boot id in these tests.
const FLOOR: u32 = 5;
const HEAD: usize = 57;

/// One record to craft: a header, and bytes behind it.
#[derive(Clone, Copy, Debug)]
struct Rec {
    lsn: u64,
    len: usize,
    boot: u32,
    stamp: u32,
}

/// A record of the floor's boot whose stamped end is `stamped`.
fn rec(lsn: u64, len: usize, stamped: u64) -> Rec {
    Rec {
        lsn,
        len,
        boot: FLOOR,
        stamp: u32::try_from(lsn - stamped).unwrap(),
    }
}

fn header(r: Rec) -> Vec<u8> {
    let mut b = vec![0x5A; r.len];
    b[4..8].copy_from_slice(&(r.len as u32).to_le_bytes());
    b[12..20].copy_from_slice(&r.lsn.to_le_bytes());
    b[32..36].copy_from_slice(&r.stamp.to_le_bytes());
    b[36] = 1;
    b[37..41].copy_from_slice(&r.boot.to_le_bytes());
    b
}

/// Its bytes, whole.
fn whole(r: Rec) -> Vec<u8> {
    let mut b = header(r);
    reseal(&mut b, &FILE);
    b
}

/// A WAL by its segments' bytes.
struct Wal {
    seg: u64,
    files: BTreeMap<u64, Vec<u8>>,
}

impl Wal {
    /// `n` segments of zeros from LSN `first` on.
    fn new(seg: u64, first: u64, n: u64) -> Wal {
        let files = (0..n).map(|i| (first + i * seg, vec![0; seg as usize]));
        Wal {
            seg,
            files: files.collect(),
        }
    }

    fn write(&mut self, lsn: u64, bytes: &[u8]) {
        let at = (lsn % self.seg) as usize;
        let file = self.files.get_mut(&(lsn - lsn % self.seg)).unwrap();
        file[at..at + bytes.len()].copy_from_slice(bytes);
    }

    fn put(&mut self, r: Rec) {
        self.write(r.lsn, &whole(r));
    }

    fn disk(&self) -> Disk {
        let disk = Disk::default();
        for (first, bytes) in &self.files {
            disk.plant(&segment_path(dir(), *first), bytes.clone());
        }
        disk
    }

    fn look(&self, end: u64) -> Looked {
        at(&self.disk(), self.seg, end)
    }
}

fn at(disk: &Disk, seg: u64, end: u64) -> Looked {
    look(disk, dir(), seg, end, FLOOR, NO_LIMIT).unwrap()
}

// --------------------------------------------------------- the second look

/// The record at `lsn` if it is intact: its end, and what it proves.
fn intact(wal: &Wal, end: u64, lsn: u64) -> Option<(u64, Option<Witness>)> {
    let at = (lsn % wal.seg) as usize;
    let b = &wal.files.get(&(lsn - lsn % wal.seg))?;
    let b = b.get(at..)?;
    let u32_at = |i: usize| u32::from_le_bytes(b[i..i + 4].try_into().unwrap());
    if b.len() < HEAD || b[12..20] != lsn.to_le_bytes() {
        return None;
    }
    let (marks, len) = (KEY.marks(lsn), u32_at(4) as usize);
    if b[..4] != marks.magic || len < HEAD || len > (wal.seg / 4) as usize || len > b.len() {
        return None;
    }
    if crc32c(0, &b[12..len]) ^ marks.pad != u32_at(8) {
        return None;
    }
    let (stamp, boot) = (u32_at(32), u32_at(37));
    let stamped = lsn.checked_sub(stamp.into());
    let young = (boot.wrapping_sub(FLOOR) as i32) >= 0;
    let proof = stamped
        .filter(|s| stamp != u32::MAX && young && *s > end)
        .map(|stamped| Witness { lsn, boot, stamped });
    Some((lsn + len as u64, proof))
}

/// The first witness behind `end`, as §14 step 3a says it is looked for.
fn plain(wal: &Wal, end: u64) -> Option<Witness> {
    let second = end - end % wal.seg + wal.seg;
    for (mut lsn, limit) in [(end, second), (second, second + wal.seg)] {
        while lsn < limit {
            match intact(wal, end, lsn) {
                Some((_, Some(found))) => return Some(found),
                Some((next, None)) => lsn = next,
                None => lsn += 1,
            }
        }
    }
    for first in wal.files.keys().filter(|first| **first > second) {
        let mut lsn = *first;
        while let Some((next, found)) = intact(wal, end, lsn) {
            if found.is_some() {
                return found;
            }
            lsn = next;
            if lsn >= first + wal.seg {
                break;
            }
        }
    }
    None
}

// ---------------------------------------------------------------- the look

/// §15's list of what is found: each witness at its place, with its boot and its
/// stamped end, and the first one if there are more.
#[test]
fn t_wal_witness_found() {
    const S: u64 = 4096;
    const E: u64 = 10 * S + 300;
    let base = || Wal::new(S, 10 * S, 6);
    let mut cases: Vec<(&str, Wal, u64)> = Vec::new();
    let mut case = |name, recs: &[Rec], wrong: &[(u64, &[u8])]| {
        let mut wal = base();
        recs.iter().for_each(|r| wal.put(*r));
        wrong.iter().for_each(|(lsn, b)| wal.write(*lsn, b));
        cases.push((name, wal, recs.last().unwrap().lsn));
    };
    let torn = whole(rec(E, 200, E));
    case(
        "behind a torn record",
        &[rec(E + 200, 100, E + 200)],
        &[(E, &torn[..90])],
    );
    case("behind zeros", &[rec(E + 333, 57, E + 1)], &[]);
    case("a byte behind the end", &[rec(E + 1, 57, E + 1)], &[]);
    case(
        "at the segment's last bytes",
        &[rec(11 * S - 57, 57, E + 1)],
        &[],
    );
    case(
        "at the next segment's start",
        &[rec(11 * S, 1024, 11 * S)],
        &[],
    );
    case(
        "inside the next segment",
        &[rec(11 * S + 1777, 80, E + 7)],
        &[],
    );
    case(
        "at the next segment's last bytes",
        &[rec(12 * S - 57, 57, 11 * S)],
        &[],
    );
    case("a segment further on", &[rec(12 * S, 64, 11 * S)], &[]);
    // From record to record: two that prove nothing, then the one that does.
    let quiet = [rec(14 * S, 300, E), rec(14 * S + 300, 77, E - 5)];
    case(
        "the third record of a segment further on",
        &[quiet[0], quiet[1], rec(14 * S + 377, 1024, E + 1)],
        &[],
    );
    // A boot id newer than the floor.
    let newer = Rec {
        boot: FLOOR + 1,
        ..rec(E + 100, 100, E + 100)
    };
    case("of a newer boot", &[newer], &[]);
    // A record that lies inside one that is whole and proves nothing is not come to.
    let mut wal = base();
    let outer = rec(E + 40, 500, E);
    let mut bytes = header(outer);
    bytes[200..260].copy_from_slice(&whole(rec(E + 240, 60, E + 240)));
    reseal(&mut bytes, &FILE);
    wal.write(E + 40, &bytes);
    wal.put(rec(E + 540, 70, E + 540));
    cases.push(("behind a whole record that holds one", wal, E + 540));

    for (name, wal, lsn) in &cases {
        let got = wal.look(E);
        assert_eq!(got.witness.map(|w| w.lsn), Some(*lsn), "{name}");
        assert_eq!(got.witness, plain(wal, E), "{name}");
        assert_eq!(got.unread, [], "{name}");
        // Without the segments between, what lies further on is found too.
        let mut wal = Wal {
            seg: S,
            files: wal.files.clone(),
        };
        if *lsn >= 12 * S {
            wal.files.remove(&(11 * S));
            wal.files.insert(10 * S, vec![0; 400]);
            assert_eq!(wal.look(E).witness, got.witness, "{name}: segments lost");
        }
    }
    assert_eq!(cases.len(), 11);
    // Two witnesses: the first.
    let mut wal = base();
    wal.put(rec(E + 200, 100, E + 1));
    wal.put(rec(E + 300, 100, E + 200));
    let first = Witness {
        lsn: E + 200,
        boot: FLOOR,
        stamped: E + 1,
    };
    assert_eq!(wal.look(E).witness, Some(first));
}

/// §15's list of what is none.
#[test]
fn t_wal_witness_none() {
    const S: u64 = 4096;
    const E: u64 = 10 * S + 300;
    let good = rec(E + 200, 100, E + 200);
    let mut bad: Vec<(&str, Wal)> = Vec::new();
    let mut none = |name, lsn, bytes: &[u8]| {
        let mut wal = Wal::new(S, 10 * S, 6);
        wal.write(lsn, bytes);
        assert_eq!(plain(&wal, E), None, "{name}");
        bad.push((name, wal));
    };
    for boot in [FLOOR - 1, FLOOR.wrapping_add(1 << 31)] {
        none("an older boot's", good.lsn, &whole(Rec { boot, ..good }));
    }
    none(
        "a stamped end at the end",
        good.lsn,
        &whole(rec(E + 200, 100, E)),
    );
    none(
        "a stamped end below",
        good.lsn,
        &whole(rec(E + 200, 100, E - 1)),
    );
    let no_claim = Rec {
        stamp: u32::MAX,
        ..good
    };
    none("no claim", good.lsn, &whole(no_claim));
    let below_zero = Rec {
        stamp: (E + 201) as u32,
        ..good
    };
    none("a distance past LSN 0", good.lsn, &whole(below_zero));
    // A recycled segment's records, and a record a byte beside its place.
    let old = whole(rec(3 * S + 500, 100, 3 * S + 500));
    none("a recycled segment's", 10 * S + 500, &old);
    none("a recycled segment's, next", 11 * S + 500, &old);
    none("beside its place", good.lsn + 1, &whole(good));
    // A client's value with the magic of its place and the plain CRC, no pad.
    let mut plain_crc = whole(good);
    let crc = crc32c(0, &plain_crc[12..]);
    plain_crc[8..12].copy_from_slice(&crc.to_le_bytes());
    none("the plain CRC", good.lsn, &plain_crc);
    for (name, byte) in [
        ("a wrong magic", 0),
        ("a wrong CRC", 9),
        ("a wrong byte", 99),
    ] {
        let mut b = whole(good);
        b[byte] ^= 1;
        none(name, good.lsn, &b);
    }
    // Lengths: a byte short of a header, over a quarter of a segment, past the end.
    let long = rec(E + 200, 1025, E + 200);
    none("longer than a record may be", good.lsn, &whole(long));
    let mut short = whole(good);
    short[4..8].copy_from_slice(&56u32.to_le_bytes());
    none("shorter than a header", good.lsn, &short);
    let over = whole(rec(11 * S - 90, 100, E + 1));
    none("over the segment's end", 11 * S - 90, &over[..90]);
    // Further on: only from record to record from the first LSN.
    none(
        "further on, behind no record",
        12 * S + 100,
        &whole(rec(12 * S + 100, 80, 11 * S)),
    );
    for (name, wal) in &bad {
        let got = wal.look(E);
        assert_eq!((got.witness, got.unread), (None, vec![]), "{name}");
    }
    assert_eq!(bad.len(), 17);
    // §15: a stamp of all-ones more than 2^32 − 1 bytes past the end, where taken for
    // a distance it would end above it.
    let far = (1 << 33) / S * S;
    let mut wal = Wal::new(S, far, 1);
    wal.files.insert(10 * S, vec![0; S as usize]);
    wal.put(Rec {
        lsn: far,
        ..no_claim
    });
    assert_eq!(wal.look(E).witness, None);
    assert!(far - u64::from(u32::MAX) > E);
    // The last segment there is, and the one whose end would pass `u64::MAX`.
    let top = u64::MAX - u64::MAX % S;
    for end in [top - S + 9, top + 9] {
        let wal = Wal::new(S, top - S, 2);
        assert_eq!(wal.look(end).witness, None);
    }
}

/// What cannot be read is no proof, ends no look, and is told: a piece of either
/// stretch, a segment that cannot be opened, a record of a segment further on, the
/// list of the segments.
#[test]
fn t_wal_witness_unread() {
    const S: u64 = 256 << 10;
    const PIECE: u64 = 64 << 10;
    const E: u64 = 8 * S + 1000;
    let path = |first: u64| segment_path(dir(), first);
    let told = |l: &Looked| l.unread.iter().map(|u| (u.from, u.to)).collect::<Vec<_>>();
    let mut wal = Wal::new(S, 8 * S, 5);
    // Whole records that prove nothing on both sides of the bad place, one that
    // reaches into it, and the witness behind it.
    let quiet = |lsn, len| rec(lsn, len, E - 1);
    wal.put(quiet(E + 100, 5000));
    wal.put(quiet(E + PIECE - 2000, 4000));
    let first = rec(E + 2 * PIECE + 30, 90, E + 2 * PIECE);
    wal.put(first);
    let next = rec(9 * S + PIECE + 17, 2000, 9 * S);
    wal.put(next);
    let reaches = rec(9 * S + PIECE - 100, 117, 9 * S);
    wal.put(reaches);
    wal.put(quiet(10 * S, 3 * PIECE as usize / 4));
    wal.put(rec(10 * S + 3 * PIECE / 4, PIECE as usize, 9 * S));
    let last = rec(12 * S, 60, 9 * S);
    wal.put(last);

    // In the end's segment: one sector goes, and with it one piece.
    let disk = wal.disk();
    let sector = 1000 + PIECE + 4096;
    disk.spoil_part("read_at", &path(8 * S), sector..sector + 512);
    let got = at(&disk, S, E);
    assert_eq!(got.witness.unwrap().lsn, first.lsn);
    assert_eq!(told(&got), [(E + PIECE, E + 2 * PIECE)]);

    // In the next: the rest of the end's segment, and the piece before the record.
    disk.spoil_part("read_at", &path(8 * S), 1000..S);
    disk.spoil_part("read_at", &path(9 * S), 0..1);
    let got = at(&disk, S, E);
    // The record that reaches into the bad piece is not intact.
    assert_eq!(got.witness.unwrap().lsn, next.lsn);
    let end = E - 1000 + S;
    let mut want = vec![
        (E, E + PIECE),
        (E + PIECE, E + 2 * PIECE),
        (E + 2 * PIECE, E + 3 * PIECE),
        (E + 3 * PIECE, end),
        (9 * S, 9 * S + PIECE),
    ];
    assert_eq!(told(&got), want);

    // Further on: a record's body cannot be read, a segment cannot be opened.
    let disk = wal.disk();
    disk.spoil("open", &path(8 * S), 0);
    disk.spoil("open", &path(9 * S), 0);
    disk.spoil_part("read_at", &path(10 * S), PIECE + 9..PIECE + 10);
    disk.spoil("open", &path(11 * S), 0);
    let got = at(&disk, S, E);
    assert_eq!(got.witness.unwrap().lsn, last.lsn);
    want = vec![
        (E, end),
        (9 * S, 10 * S),
        (10 * S + 3 * PIECE / 4, 11 * S),
        (11 * S, 12 * S),
    ];
    assert_eq!(told(&got), want);

    // The list itself.
    let disk = Wal::new(S, 8 * S, 2).disk();
    disk.spoil("list_dir", &dir().path(), 0);
    let got = at(&disk, S, E);
    assert_eq!((got.witness, told(&got)), (None, vec![(10 * S, u64::MAX)]));

    // Nothing there at all is no error.
    let got = at(&Disk::default(), S, E);
    assert_eq!((got.witness, told(&got)), (None, vec![]));
}

/// Random streams with random damage: the look and [`plain`] name the same witness.
#[test]
fn an_oracle() {
    const ROUNDS: u64 = 4000;
    let (mut found, mut further, mut inside, mut short) = (0, 0, 0, 0);
    for round in 0..ROUNDS {
        let mut r = Rng(round);
        let seg = [512, 1024, 4096, 1 << 16, (1 << 16) + 700, 1 << 17][r.below(6) as usize];
        if seg > 5000 && !r.one_in(8) {
            continue;
        }
        let first = seg * r.below(1000);
        let mut wal = Wal::new(seg, first, 2 + r.below(4));
        let end = first + r.below(seg);
        // Segments written as a writer would, stamps now above the end, now below.
        for s in wal.files.keys().copied().collect::<Vec<_>>() {
            if r.one_in(4) {
                continue;
            }
            let mut lsn = s;
            while lsn + 57 <= s + seg {
                let most = (seg / 4).min(s + seg - lsn);
                let len = 57 + r.below(most - 56);
                let stamped = match r.below(12) {
                    0 => lsn.min(end + 1 + r.below(seg)),
                    1 => lsn,
                    _ => lsn.min(end - r.below(end.min(seg) + 1)),
                };
                let mut one = rec(lsn, len as usize, stamped);
                match r.below(12) {
                    0 => one.boot = FLOOR - 1,
                    1 => one.stamp = u32::MAX,
                    2 => one.boot += 1,
                    _ => {}
                }
                let mut bytes = header(one);
                // Whole records inside a value, written by one who has the key.
                if len > 180 && r.one_in(4) {
                    let at = 57 + r.below(len - 57 - 60);
                    let held = whole(rec(lsn + at, 60, (lsn + at).min(end + 5)));
                    bytes[at as usize..at as usize + 60].copy_from_slice(&held);
                    inside += 1;
                }
                reseal(&mut bytes, &FILE);
                wal.write(lsn, &bytes);
                lsn += len;
                if r.one_in(10) {
                    lsn += r.below(100);
                }
            }
        }
        // Damage: zeros, a flipped bit, a file cut short or gone.
        for file in wal.files.values_mut() {
            for _ in 0..r.below(4) {
                let from = r.below(seg) as usize;
                let to = (from + r.below(seg / 2) as usize).min(file.len());
                if r.one_in(2) {
                    file[from..to].fill(0);
                } else {
                    file[from] ^= 1 << r.below(8);
                }
            }
            if r.one_in(10) {
                file.truncate(r.below(seg) as usize);
                short += 1;
            }
        }
        if r.one_in(6) {
            wal.files.remove(&(end - end % seg + seg * r.below(2)));
        }
        let got = wal.look(end);
        assert_eq!(got.witness, plain(&wal, end), "round {round}");
        assert_eq!(got.unread, [], "round {round}");
        if let Some(w) = got.witness {
            found += 1;
            further += u64::from(w.lsn >= end - end % seg + 2 * seg);
        }
    }
    println!("{found} witnesses, {further} further on, {inside} records in values, {short} short");
    assert!(found > 400 && further > 40 && inside > 1000 && short > 100);
}

// --------------------------------------------------------------- the bound

/// A segment full of headers that a witness could have, each with the `lsn` and the
/// magic of its place, 20 bytes apart: a `len` from `len`, and a CRC that is wrong.
/// Its place is chosen so that the headers' other fields, which are the bytes of the
/// two headers behind, claim a loss as often as they can.
fn crafted(seg: u64, first: u64, mut len: impl FnMut(u64) -> u64, magic: bool) -> Vec<u8> {
    let mut b = vec![0; seg as usize];
    for at in (0..seg - 57).step_by(20) {
        let (i, lsn) = (at as usize, first + at);
        b[i..i + 4].copy_from_slice(&KEY.marks(lsn).magic);
        if !magic {
            b[i] ^= 1;
        }
        let len = len((seg / 4).min(seg - at)) as u32;
        b[i + 4..i + 8].copy_from_slice(&len.to_le_bytes());
        b[i + 12..i + 20].copy_from_slice(&lsn.to_le_bytes());
    }
    b
}

/// The look's CRC work on a value made to waste it (the card's ruling 5): a count of
/// bytes, not of time.
#[test]
fn hostile_values() {
    const S: u64 = 8 << 20;
    /// The candidates that one batch takes.
    const BATCH: u64 = 1 << 17;
    // The low half of an `lsn` starts again here, so a stamp made of it is small.
    const NEXT: u64 = 1 << 32;
    const E: u64 = NEXT - 60;
    let mut wal = Wal::new(S, NEXT - S, 2);
    // Without the key: not one byte.
    wal.files.insert(NEXT, crafted(S, NEXT, |most| most, false));
    let got = look(&wal.disk(), dir(), S, E, FLOOR, 0).unwrap();
    assert_eq!((got.witness, got.crc_bytes, got.held), (None, 0, 0));
    let mut r = Rng(3);
    for random in [false, true] {
        let mut sum = 0;
        let mut candidates = 0u64;
        let file = crafted(
            S,
            NEXT,
            |most| {
                if random {
                    57 + r.below(most - 56)
                } else {
                    most
                }
            },
            true,
        );
        for at in (0..S as usize - 57).step_by(20) {
            let u32_at =
                |i: usize| u32::from_le_bytes(file[at + i..at + i + 4].try_into().unwrap());
            let stamped = (NEXT + at as u64).saturating_sub(u32_at(32).into());
            if stamped > E && (u32_at(37).wrapping_sub(FLOOR) as i32) >= 0 {
                candidates += 1;
                sum += u64::from(u32_at(4)) - 12;
            }
        }
        wal.files.insert(NEXT, file);
        let disk = wal.disk();
        let got = at(&disk, S, E);
        assert_eq!(got.witness, None);
        let batches = candidates.div_ceil(BATCH);
        println!("random {random}: {candidates} candidates, {batches} batches, {got:?}, of {sum}");
        assert!(candidates > 150_000 && batches == 2);
        assert!(got.crc_bytes >= S && got.crc_bytes <= S * (3 + batches));
        assert!(sum > 1000 * S * (3 + batches), "{sum}");
        // The memory is charged before it is taken.
        assert!(got.held > 0 && got.held < S, "{}", got.held);
        let e = look(&disk, dir(), S, E, FLOOR, got.held - 1).unwrap_err();
        assert!(matches!(e, StoreError::OutOfMemory(_)), "{e:?}");
        assert_eq!(e.sqlstate().code(), "53200");
        assert_eq!(look(&disk, dir(), S, E, FLOOR, got.held).unwrap(), got);
        // A witness among them is found, in the last batch, and twice the work does it.
        let one = rec(NEXT + S - 100, 100, NEXT);
        wal.write(one.lsn, &whole(one));
        let got = wal.look(E);
        assert_eq!(got.witness.unwrap().lsn, one.lsn);
        let every = (S / 20).div_ceil(BATCH);
        assert!(got.crc_bytes <= S * (6 + batches + every), "{got:?}");
    }
}
