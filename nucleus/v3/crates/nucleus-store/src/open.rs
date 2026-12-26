//! The open rule (cards A-2-0, Work 4, and A-2-0-F1): S-STORE §2.2's "At open (the open
//! rule)" as a pure function of the five header blocks' bytes, "so that
//! every combination is tested with no I/O" (§2.2; `t_meta_copies`' table
//! form, §15.1).
//!
//! # What the caller does (§14 step 1; `recover::header`)
//!
//! The open reads page 0 (the file's first 4096 bytes, §2.1) and the two
//! replica blocks (§2.4), calls [`locate_page_size`], reads slots 1 and 2
//! at that page size when it returned one, and calls [`select_meta`]; a
//! place whose read failed is [`Block::Unreadable`]. Then it fails with
//! one of its own read errors on [`OpenDecision::AllUnreadable`] (58030),
//! with 55000 on [`OpenDecision::LaterFormat`] and with XX001 on
//! [`OpenDecision::Corrupt`], in both modes, before it writes anything, the
//! fence included; a read-write open then zeroes every place whose read
//! failed before its first write (the fence); and it falls back to
//! [`Selection::previous`] only as §14 step 4a allows. None of that is here.
//!
//! # Invariants this module owns
//!
//! - **I-META-COPIES, the selection** (§2.2, §15): each parity's candidate
//!   by §2.2's table and the tie rule, foreign copies ignored, misplaced
//!   copies never opened, and no need of page 0 while a replica copy gives
//!   the identity.
//! - **I-META-SLOT** (§15): the selected meta is a valid copy in a place of
//!   its own parity, and a misplaced copy two or more `ckpt_id`s above it
//!   fails the open.
//! - **"Nothing depends on which copy is read first"** (§2.2): the result
//!   is a function of the five blocks' bytes, all seen at once.
//!
//! - **Magic and CRC decide whether a record exists; its fields decide
//!   whether the open may use it** (§2.2 "Intact and well-formed", card
//!   S-ZETA). Every step here counts intact records. An intact page 0 that is
//!   not well-formed fails the open, and so does an intact copy with the
//!   file's `creation_uuid` that is not well-formed or has another static
//!   field, wherever it is and whatever its `ckpt_id`: no fault within the
//!   file makes one, and passing over it could open a meta older than it. A
//!   foreign copy is ignored, whatever its fields hold. So the selected meta
//!   needs no check of its own afterwards (§14 step 1's ranges among them).
//! - **A later format version is told from damage** (§2.2 "A later format
//!   version", card S-IOTA): `format_version` above 1, in page 0 or in a copy
//!   of the file, is 55000, before every XX001 that another copy would give.
//!   Page 0 is judged first of all.
//!
//! # A corner, as card A-2-0 pins it (its open point 2)
//!
//! Page 0 invalid and every intact copy foreign to one shared identity: the
//! bytes cannot tell those copies from the file's own (§2.2: "with page 0
//! invalid a copy of another file's identity cannot be told apart"), so that
//! identity is the file's, and the newest such copy opens.

use core::fmt;

use crate::meta::{
    BadField, FORMAT_VERSION, Identity, Meta, boot_id_older, check_identity, check_meta,
    intact_meta, intact_page0, is_page_size, meta_parity,
};

/// One header place's bytes as read, or the failure of its read (§2.2: "A
/// place whose read fails holds an invalid copy").
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Block<'a> {
    /// The bytes read: page 0's first 4096 bytes, a replica block or a
    /// slot. Only the record at their start is examined.
    Read(&'a [u8]),
    /// The read failed.
    Unreadable,
}

/// No byte of the block: a header record holds the file's `wal_key` (I-WAL-KEY).
impl fmt::Debug for Block<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Block::Read(bytes) => write!(f, "Read({} bytes)", bytes.len()),
            Block::Unreadable => f.write_str("Unreadable"),
        }
    }
}

/// The five header blocks an open reads (§2.2, §14 step 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeaderBlocks<'a> {
    /// Page 0: the file's first 4096 bytes (§2.1).
    pub page0: Block<'a>,
    /// `replicas[q]`: parity `q`'s replica block, at
    /// `meta::REPLICA_OFFSETS[q]` (§2.4).
    pub replicas: [Block<'a>; 2],
    /// `slots[q]`: slot `1 + q`, parity `q`'s primary place. `None` exactly
    /// when [`locate_page_size`] returned `None`, so the caller could not
    /// tell where slots 1 and 2 are.
    pub slots: Option<[Block<'a>; 2]>,
}

/// What the open rule decides (§2.2).
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
// One value per open, returned once: boxing `Selection` would add an
// allocation and buy nothing (card A-2-0 Work 4 fixes this shape).
#[allow(clippy::large_enum_variant)]
pub enum OpenDecision {
    /// Open the newest meta, with the previous meta if there is one.
    Open(Selection),
    /// The open has seen no damage, only read errors: every place's read
    /// failed, or page 0's and both replica blocks', which leaves slots 1 and
    /// 2 unlocated. 58030. The caller returns one of its own read errors
    /// (S-STORE's error table).
    AllUnreadable,
    /// 55000: a later format version has written to the file (§2.2 "A later
    /// format version").
    LaterFormat {
        /// Where its record is.
        place: Place,
        /// The record's `format_version`, above [`FORMAT_VERSION`].
        format_version: u32,
    },
    /// XX001, for the reason given.
    Corrupt(OpenCorrupt),
}

/// Where a header record is (§2.1, §2.2, §2.4): the detail of a refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    /// Page 0.
    Page0,
    /// Slot 1 or 2: a parity's primary place.
    Slot(u8),
    /// The replica block of parity 0 or 1.
    Replica(u8),
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Place::Page0 => f.write_str("page 0"),
            Place::Slot(n) => write!(f, "slot {n}"),
            Place::Replica(q) => write!(f, "the replica block of parity {q}"),
        }
    }
}

/// The metas the open rule selects (§2.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selection {
    /// The file's identity: page 0's, or the one the copies share.
    pub identity: Identity,
    /// The newest meta `k`: "the candidate with the higher `ckpt_id`".
    pub newest: Meta,
    /// The previous meta: "the other parity's candidate when its `ckpt_id`
    /// is `k−1`". Whether its image is a usable previous image (its free
    /// set reads) is the open's to find (§14 step 2, card A-7d).
    pub previous: Option<Meta>,
}

/// Why the open rule fails the open with XX001 (§2.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenCorrupt {
    /// Page 0 is invalid and neither replica block holds an intact copy: "if
    /// neither holds an intact copy, the open fails with XX001".
    NoIdentity,
    /// Page 0 is invalid and two intact copies differ in `creation_uuid` or in
    /// another static field, so that none of them can be told to be the
    /// file's.
    IdentityConflict,
    /// An intact record of the file that the open may not use: a field is
    /// outside its domain, or a copy's static field is not the file's.
    Refused {
        /// Where the record is.
        place: Place,
        /// The field and its value.
        bad: BadField,
    },
    /// Both places of one parity hold valid copies with one `ckpt_id` that
    /// differ in a byte other than `copy` and `crc`, and neither `boot_id`
    /// is newer: "equal `boot_id`s fail the open with XX001" (the tie rule).
    EqualBootIds {
        /// The parity whose two copies tie.
        parity: u8,
    },
    /// Neither parity has a candidate: "If there is none, the open fails
    /// with XX001".
    NoCandidate,
    /// A misplaced copy lies two or more `ckpt_id`s above the newest meta:
    /// "If a misplaced copy's `ckpt_id` exceeds `k + 1`, the open fails with
    /// XX001 (I-META-SLOT)".
    MisplacedAhead {
        /// The misplaced copy's `ckpt_id` (the highest, if several are).
        ckpt_id: u64,
        /// The newest meta's `ckpt_id`, `k`.
        newest: u64,
    },
}

impl fmt::Display for OpenCorrupt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenCorrupt::NoIdentity => {
                f.write_str("page 0 is damaged and neither replica block holds a meta")
            }
            OpenCorrupt::IdentityConflict => {
                f.write_str("page 0 is damaged and the metas are of two files")
            }
            OpenCorrupt::Refused { place, bad } => {
                write!(f, "{place} is intact, but its {} is ", bad.field)?;
                match bad.value {
                    Some(value) => write!(f, "{value}"),
                    None => f.write_str("not the file's"),
                }
            }
            OpenCorrupt::EqualBootIds { parity } => write!(
                f,
                "the two metas of parity {parity} differ, with one ckpt_id and one boot_id"
            ),
            OpenCorrupt::NoCandidate => f.write_str("no meta is left"),
            OpenCorrupt::MisplacedAhead { ckpt_id, newest } => write!(
                f,
                "a misplaced copy of meta {ckpt_id} lies past the newest meta {newest}"
            ),
        }
    }
}

/// The page size that locates slots 1 and 2 (§2.2): page 0's when page 0 is
/// well-formed; otherwise the one that every intact replica copy shares ("the
/// intact replica copies give the page size, and so the offsets of slots 1
/// and 2"). `None` when the open is refused without them: page 0 is intact
/// and not well-formed, no replica copy is intact, one is of a later format
/// version, or their page sizes differ or are not allowed.
pub fn locate_page_size(page0: &Block<'_>, replicas: &[Block<'_>; 2]) -> Option<u32> {
    locate(page0, replicas).ok()
}

/// §2.2's open rule over the five header blocks (card A-2-0, Work 4's nine
/// steps, each citing its bullet of §2.2, as card A-2-0-F1 left them).
pub fn select_meta(blocks: &HeaderBlocks<'_>) -> OpenDecision {
    match decide(blocks) {
        Ok(selection) => OpenDecision::Open(selection),
        Err(refusal) => refusal,
    }
}

/// The four places with an intact record each, or `None`: slot 1, parity 0's
/// replica block, slot 2, parity 1's.
type Copies = [(Place, Option<Held>); 4];

/// An intact meta copy: its fields, unjudged, and its `copy` byte.
type Held = (Meta, u8);

/// The rule itself; `Err` is a refusal, never [`OpenDecision::Open`].
#[allow(clippy::result_large_err)] // one value per open, as `OpenDecision` is
fn decide(blocks: &HeaderBlocks<'_>) -> Result<Selection, OpenDecision> {
    // Steps 1 and 2 up to the page size: page 0, then the replica blocks.
    // A caller that located no slots stops here, or passes them unlocated
    // against `HeaderBlocks::slots`: they then hold no copy.
    locate(&blocks.page0, &blocks.replicas)?;
    // Step 1, 58030: "if every place's read fails and page 0 is intact and
    // well-formed". With page 0 invalid, `locate` found an intact replica.
    if let Some(slots) = &blocks.slots
        && blocks
            .replicas
            .iter()
            .chain(slots)
            .all(|b| *b == Block::Unreadable)
    {
        return Err(OpenDecision::AllUnreadable);
    }

    // Each place's copy, decoded once.
    let [replica0, replica1] = blocks.replicas.map(|b| copy_in(&b));
    let [slot1, slot2] = match blocks.slots {
        Some(slots) => slots.map(|b| copy_in(&b)),
        None => [None, None],
    };
    let copies: Copies = [
        (Place::Slot(1), slot1),
        (Place::Replica(0), replica0),
        (Place::Slot(2), slot2),
        (Place::Replica(1), replica1),
    ];

    // Step 2, the identity (§2.2 "The file's identity").
    let identity = file_identity(&blocks.page0, &copies)?;

    // Step 3, the classes (§2.2 "A valid copy"). A later format version is
    // looked for in every place first: it fails the open "whatever XX001
    // another copy would give".
    let uuid = identity.creation_uuid;
    refuse_later(copies.iter().filter(|(_, c)| {
        c.as_ref()
            .is_some_and(|(m, _)| m.identity.creation_uuid == uuid)
    }))?;
    let [slot1, replica0, slot2, replica1] = copies;
    let parity0 = [
        classify(slot1, 0, &identity)?,
        classify(replica0, 0, &identity)?,
    ];
    let parity1 = [
        classify(slot2, 1, &identity)?,
        classify(replica1, 1, &identity)?,
    ];

    // Step 4, each parity's candidate (§2.2 "Each parity's candidate", the
    // table and the tie rule).
    let candidate0 = candidate(0, &parity0).map_err(OpenDecision::Corrupt)?;
    let candidate1 = candidate(1, &parity1).map_err(OpenDecision::Corrupt)?;

    // Steps 5 and 6. "The newest meta k is the candidate with the higher
    // ckpt_id. If there is none, the open fails with XX001." The two
    // candidates never share a ckpt_id: each has its own parity's.
    let (newest, other) = match (candidate0, candidate1) {
        (None, None) => return Err(OpenDecision::Corrupt(OpenCorrupt::NoCandidate)),
        (Some(only), None) | (None, Some(only)) => (only, None),
        (Some(a), Some(b)) if a.ckpt_id > b.ckpt_id => (a, Some(b)),
        (Some(a), Some(b)) => (b, Some(a)),
    };

    // Step 7, misplaced copies (I-META-SLOT). "If a misplaced copy's
    // ckpt_id exceeds k + 1, the open fails with XX001"; one at k + 1 or
    // below is ignored. At k = u64::MAX no ckpt_id exceeds k + 1.
    if let Some(bound) = newest.ckpt_id.checked_add(1) {
        let ahead = parity0
            .iter()
            .chain(&parity1)
            .filter_map(Class::misplaced_ckpt_id)
            .filter(|&c| c > bound)
            .max();
        if let Some(ckpt_id) = ahead {
            return Err(OpenDecision::Corrupt(OpenCorrupt::MisplacedAhead {
                ckpt_id,
                newest: newest.ckpt_id,
            }));
        }
    }

    // Step 8. "The previous meta is the other parity's candidate when its
    // ckpt_id is k−1."
    let previous = other.filter(|m| newest.ckpt_id.checked_sub(1) == Some(m.ckpt_id));

    // Step 9.
    Ok(Selection {
        identity,
        newest,
        previous,
    })
}

/// Steps 1 and 2 as far as page 0 and the replica blocks decide them: the
/// page size, or the refusal that needs no slot.
#[allow(clippy::result_large_err)] // as `decide`
fn locate(page0: &Block<'_>, replicas: &[Block<'_>; 2]) -> Result<u32, OpenDecision> {
    // "when page 0 is intact and of a later format version, the open fails
    // with 55000, and when it is otherwise intact but not well-formed, with
    // XX001, whatever the meta places hold."
    if let Some(id) = page0_in(page0) {
        refuse_later_version(Place::Page0, &id)?;
        check_identity(&id).map_err(|bad| refused(Place::Page0, bad))?;
        return Ok(id.page_size);
    }
    // "if their reads and page 0's have all failed, the open fails with
    // 58030": nothing was seen damaged. A page 0 that was read and is not
    // intact is damage seen.
    if *page0 == Block::Unreadable && replicas.iter().all(|b| *b == Block::Unreadable) {
        return Err(OpenDecision::AllUnreadable);
    }
    let copies = [
        (Place::Replica(0), copy_in(&replicas[0])),
        (Place::Replica(1), copy_in(&replicas[1])),
    ];
    let mut intact = copies.iter().filter_map(intact_copy);
    // "if neither holds an intact copy, the open fails with XX001".
    let Some((place, first)) = intact.next() else {
        return Err(OpenDecision::Corrupt(OpenCorrupt::NoIdentity));
    };
    let second = intact.next().map(|(_, id)| id);
    // "if the intact replica copies carry one creation_uuid and one of them
    // is of a later format version, the open fails with 55000".
    if second.is_none_or(|id| id.creation_uuid == first.creation_uuid) {
        refuse_later(copies.iter())?;
    }
    // "if the page sizes of the intact replica copies differ or are not one
    // of §2.1's, the open fails with XX001".
    if second.is_some_and(|id| id.page_size != first.page_size) {
        return Err(OpenDecision::Corrupt(OpenCorrupt::IdentityConflict));
    }
    if !is_page_size(first.page_size) {
        let value = Some(u64::from(first.page_size));
        let field = "page_size";
        return Err(refused(place, BadField { field, value }));
    }
    Ok(first.page_size)
}

/// Page 0's static fields, when page 0 is read and intact.
fn page0_in(page0: &Block<'_>) -> Option<Identity> {
    match page0 {
        Block::Read(bytes) => intact_page0(bytes).ok(),
        Block::Unreadable => None,
    }
}

/// The copy a block holds, when the block is read and the copy intact.
fn copy_in(block: &Block<'_>) -> Option<Held> {
    match block {
        Block::Read(bytes) => intact_meta(bytes).ok(),
        Block::Unreadable => None,
    }
}

/// The place and the static fields of a place that holds an intact copy.
fn intact_copy((place, copy): &(Place, Option<Held>)) -> Option<(Place, Identity)> {
    copy.as_ref().map(|(meta, _)| (*place, meta.identity))
}

/// XX001 for the record at `place`.
fn refused(place: Place, bad: BadField) -> OpenDecision {
    OpenDecision::Corrupt(OpenCorrupt::Refused { place, bad })
}

/// 55000 if `id`, the static fields at `place`, are a later format version's.
#[allow(clippy::result_large_err)] // as `decide`
fn refuse_later_version(place: Place, id: &Identity) -> Result<(), OpenDecision> {
    if id.format_version > FORMAT_VERSION {
        return Err(OpenDecision::LaterFormat {
            place,
            format_version: id.format_version,
        });
    }
    Ok(())
}

/// [`refuse_later_version`] over the intact copies among `copies`.
#[allow(clippy::result_large_err)] // as `decide`
fn refuse_later<'a>(
    copies: impl Iterator<Item = &'a (Place, Option<Held>)>,
) -> Result<(), OpenDecision> {
    for (place, id) in copies.filter_map(intact_copy) {
        refuse_later_version(place, &id)?;
    }
    Ok(())
}

/// The first static field of `id` that is not `of`'s (§2.2 "A valid copy").
/// The `creation_uuid`s are compared by the caller, and the `wal_key`s by their
/// checks, since both records are intact (mutant KEY-CHECK-SKIP, second form).
fn other_static(id: &Identity, of: &Identity) -> Option<BadField> {
    [
        ("format_version", id.format_version, of.format_version),
        ("page_size", id.page_size, of.page_size),
        (
            "checksum_alg",
            u32::from(id.checksum_alg),
            u32::from(of.checksum_alg),
        ),
        ("wal_seg_size", id.wal_seg_size, of.wal_seg_size),
    ]
    .into_iter()
    .find(|(_, is, want)| is != want)
    .map(|(field, is, _)| BadField {
        field,
        value: Some(u64::from(is)),
    })
    .or_else(|| {
        (id.key_check != of.key_check).then_some(BadField {
            field: "key_check",
            value: None,
        })
    })
}

/// Step 2, the file's identity (§2.2 "The file's identity"), once [`locate`]
/// has let page 0 and the replica blocks pass.
#[allow(clippy::result_large_err)] // as `decide`
fn file_identity(page0: &Block<'_>, copies: &Copies) -> Result<Identity, OpenDecision> {
    if let Some(id) = page0_in(page0) {
        return Ok(id);
    }
    // "The identity is then the fields that every intact copy, in any of the
    // four places, shares; if two of them differ in creation_uuid, the open
    // fails with XX001; ... if one of them is of a later format version, the
    // open fails with 55000; else, if two of them differ in [another static
    // field], or the fields they share are not well-formed, ... XX001."
    let conflict = || OpenDecision::Corrupt(OpenCorrupt::IdentityConflict);
    let mut ids = copies.iter().filter_map(intact_copy);
    let (place, first) = ids
        .next()
        .ok_or(OpenDecision::Corrupt(OpenCorrupt::NoIdentity))?;
    let rest: [Option<Identity>; 3] = core::array::from_fn(|_| ids.next().map(|(_, id)| id));
    let mut others = rest.iter().flatten();
    if others
        .clone()
        .any(|id| id.creation_uuid != first.creation_uuid)
    {
        return Err(conflict());
    }
    refuse_later(copies.iter())?;
    if others.any(|id| other_static(id, &first).is_some()) {
        return Err(conflict());
    }
    check_identity(&first).map_err(|bad| refused(place, bad))?;
    Ok(first)
}

/// A place's class against the file's identity (step 3).
enum Class {
    /// Unreadable, not intact, or in an unlocated slot.
    Invalid,
    /// Another file's `creation_uuid`: ignored, whatever its other fields
    /// hold.
    Foreign,
    /// The file's identity in a place of the other parity: never opened.
    Misplaced(Meta),
    /// The file's identity in a place of its own parity, whichever `copy`
    /// byte it carries: "a misdirect within the parity, is still valid".
    Valid(Meta),
}

impl Class {
    /// A valid copy's meta.
    fn valid(&self) -> Option<&Meta> {
        match self {
            Class::Valid(meta) => Some(meta),
            Class::Invalid | Class::Foreign | Class::Misplaced(_) => None,
        }
    }

    /// A misplaced copy's `ckpt_id`.
    fn misplaced_ckpt_id(&self) -> Option<u64> {
        match self {
            Class::Misplaced(meta) => Some(meta.ckpt_id),
            Class::Invalid | Class::Foreign | Class::Valid(_) => None,
        }
    }
}

/// Step 3 for one place of parity `parity` (§2.2 "A valid copy"): its class,
/// or the refusal of an intact copy of the file that the open may not use.
#[allow(clippy::result_large_err)] // as `decide`
fn classify(
    (place, copy): (Place, Option<Held>),
    parity: usize,
    identity: &Identity,
) -> Result<Class, OpenDecision> {
    let Some((meta, copy)) = copy else {
        return Ok(Class::Invalid);
    };
    if meta.identity.creation_uuid != identity.creation_uuid {
        return Ok(Class::Foreign);
    }
    // The file's identity is well-formed, so the static fields need this
    // comparison and no look at their domains.
    if let Some(bad) = other_static(&meta.identity, identity) {
        return Err(refused(place, bad));
    }
    check_meta(&meta, copy).map_err(|bad| refused(place, bad))?;
    if meta_parity(meta.ckpt_id) == parity {
        Ok(Class::Valid(meta))
    } else {
        Ok(Class::Misplaced(meta))
    }
}

/// Step 4: parity `parity`'s candidate from its places' classes, the
/// primary place first (§2.2's table).
fn candidate(parity: u8, [primary, replica]: &[Class; 2]) -> Result<Option<Meta>, OpenCorrupt> {
    let (p, r) = match (primary.valid(), replica.valid()) {
        // "invalid, misplaced or foreign | invalid, misplaced or foreign | none"
        (None, None) => return Ok(None),
        // "valid m | invalid (torn, zeros, unreadable), misplaced or foreign | m",
        // and the same with the places swapped.
        (Some(only), None) | (None, Some(only)) => return Ok(Some(only.clone())),
        (Some(p), Some(r)) => (p, r),
    };
    // "valid m | valid m′, m′ < m | m", either way round.
    if p.ckpt_id != r.ckpt_id {
        let higher = if p.ckpt_id > r.ckpt_id { p } else { r };
        return Ok(Some(higher.clone()));
    }
    // "valid m | valid m, equal but for copy and crc | m".
    if p == r {
        return Ok(Some(p.clone()));
    }
    // The tie rule: "the copy with the newer boot_id, in serial-number
    // order (§12.5), is the candidate, and equal boot_ids fail the open
    // with XX001". Two ids 2^31 apart are each older than the other, so
    // neither is newer and the open fails too (card A-2-0, open point 4).
    let newer = |a: &Meta, b: &Meta| {
        boot_id_older(b.boot_id, a.boot_id) && !boot_id_older(a.boot_id, b.boot_id)
    };
    if newer(p, r) {
        Ok(Some(p.clone()))
    } else if newer(r, p) {
        Ok(Some(r.clone()))
    } else {
        Err(OpenCorrupt::EqualBootIds { parity })
    }
}
