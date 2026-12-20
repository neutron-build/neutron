//! Card A-3c's single-threaded tests of the write-back (Work 14.1): the
//! slot allocator against an independent model and its growth, the LPID
//! allocator against an independent model through the pool, the map's
//! growth, the eviction's steps and errors, §4.1's pins, the touch check,
//! the gate's rules and what a pool built with `Pool::new` refuses.
//!
//! Fixture: `wb_pool::<StdPrimitives>` at `PS`, each test stating `n`, `F`
//! (computed from R-1-memory §4.2's formula at the lowered floor, not asked
//! of the build), fanout, `slot_count` and epoch. Every marker is a distinct
//! byte. The models are written in the tests from S-STORE's sentences as the
//! card restates them; none calls the code it judges.
//!
//! Card A-3c-B (fail-stop, S-STORE §9.2) restructures the cases that went on
//! after an error that now poisons the store, each onto its own fixture, and
//! keeps every assertion: the slot and LPID models gain a poisoned flag, the
//! refused calls are `Invalid` with class `InternalError` and the next call
//! `Stopped(InternalError)`. `SlotAlloc::new` takes the pool's poison mark.
//!
//! Card A-4a-F (S-STORE 7.28 §5.6 "Restart"): the LPID model is rewritten
//! from the run rule (the LPIDs from `next_lpid` on count as free as far as
//! they run unbroken under held MapLeafs) and the restart that pins every
//! MapLeaf its plan needs (`leaves`); `lpid_fresh_run` pins both on a
//! five-MapLeaf fixture, and `lpid_table`'s driver restarts as the arm does.

mod wb_support;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use nucleus_env::File;
use nucleus_store::StoreError;
use nucleus_store::buf::{
    AllocRestart, EvictOutcome, Hold, HookPoint, ImageKey, ImageListInfo, ImageRoot, LpidAlloc,
    LpidStats, MapPinInfo, PageKey, Pin, PinOutcome, Pool, PoolConfig, SlotAlloc, SlotInit,
    SlotStats, SlotUse,
};
use nucleus_store::meta::Ref;
use nucleus_store::page::Kind;
use nucleus_store::poison::{Poison, Sqlstate};
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::s3_touch_leaves;
use wb_support::drive::{
    evict, evict_out, s1_flip, s3_free, s3_make_mapleaf, s3_new_page, s3_touch,
};
use wb_support::fail::{assert_class, assert_stopped};
use wb_support::file::WbFile;
use wb_support::oracle::WbOracle;
use wb_support::{
    H_MIN_TEST, MARK, PS, drive::slot_bytes, f_min, frame_of, min_f, pin, pin_read, wb_pool,
    wb_pool_on,
};

/// A poison mark for a standalone allocator (card A-3c-B, Work 3.1): the
/// pool's own, unmarked.
fn fresh_poison() -> Arc<Poison<StdPrimitives>> {
    Arc::new(Poison::new())
}

/// The class of a poisoning refusal (card A-3c-B, Work 14): every `Invalid`
/// of the write-back is an engine invariant violation.
const INVARIANT: Sqlstate = Sqlstate::InternalError;

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of a MapLeaf.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// Whether `r` is `Err(StoreError::Invalid(_))`.
fn is_invalid<T>(r: &Result<T, StoreError>) -> bool {
    matches!(r, Err(StoreError::Invalid(_)))
}

/// The slot of the page write the log recorded for `(kind, id)`, the last
/// one if several.
fn home_in_log(file: &WbFile, kind: u8, id: u64) -> Option<u64> {
    file.writes()
        .into_iter()
        .rev()
        .find(|w| w.kind == kind && w.id == id)
        .map(|w| w.offset / u64::from(PS))
}

/// Run `body` on every sequence of `alphabet` symbols (each `0..alphabet`)
/// of length 1 to `max_len`.
fn every_sequence(alphabet: u64, max_len: usize, mut body: impl FnMut(&[u8])) {
    let mut digits = vec![0u8; max_len];
    for len in 1..=max_len {
        let total = alphabet.pow(len as u32);
        for index in 0..total {
            let mut rest = index;
            for d in digits.iter_mut().take(len) {
                *d = u8::try_from(rest % alphabet).unwrap_or(u8::MAX);
                rest /= alphabet;
            }
            body(&digits[..len]);
        }
    }
}

/// A test mutex guard, recovered from poison.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

// ---------------------------------------------------------------- the slots

/// The slot alphabet of `slot_table` (card A-3c, Work 14.1): the ten ops the
/// card names, and `ReleaseTwice`, since the card counts eleven ops and
/// 16,104 sequences (`11 + 11² + 11³ + 11⁴`): a release naming one used slot
/// twice, which S5 refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotOp {
    Alloc,
    SupersedeCur,
    SupersedeOld,
    SupersedeFuture,
    SupersedeReserved,
    ReleaseEmpty,
    ReleaseOldestUsed,
    ReleaseReserved,
    ReleaseFree,
    ReleaseTwice,
    Flip,
}

/// The eleven ops.
const SLOT_OPS: [SlotOp; 11] = [
    SlotOp::Alloc,
    SlotOp::SupersedeCur,
    SlotOp::SupersedeOld,
    SlotOp::SupersedeFuture,
    SlotOp::SupersedeReserved,
    SlotOp::ReleaseEmpty,
    SlotOp::ReleaseOldestUsed,
    SlotOp::ReleaseReserved,
    SlotOp::ReleaseFree,
    SlotOp::ReleaseTwice,
    SlotOp::Flip,
];

/// What the model says one op does: what the test drives and what it must
/// answer.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SlotAnswer {
    /// The op's precondition fails: not driven.
    Skipped,
    /// `alloc`: the slot, or an error.
    Alloc(Result<u64, ()>),
    /// `supersede`: the reference to pass, and whether it is refused.
    Supersede {
        slot: u64,
        epoch: u32,
        refused: bool,
    },
    /// `release_step6`: the list to pass, and whether it is refused.
    Release { list: Vec<u64>, refused: bool },
    /// `Flip`: the test's own epoch moves; nothing is driven.
    Flip,
    /// Card A-3c-B: a refusal poisoned the allocator, so the op answers
    /// `Stopped(InternalError)` and changes nothing (§9.2 item 2).
    Stopped,
}

/// The slot model, written from Work 4's S1–S5 text: the free, pending and
/// used sets, `slot_count`, `e` and how many times the file grew.
#[derive(Debug, Clone)]
struct SlotModel {
    free: BTreeSet<u64>,
    pending: BTreeSet<u64>,
    used: BTreeSet<u64>,
    slot_count: u64,
    e: u32,
    growths: u64,
    /// The slots this sequence allocated, in order.
    alloc_order: Vec<u64>,
    /// Card A-3c-B: a refusal was driven, an engine invariant violation that
    /// poisons the allocator (§9.2).
    poisoned: bool,
}

/// The reserved slot of the fixture.
const SLOT5: u64 = 5;

/// The growth in slots at the file's present length (§4.5).
fn growth_slots(slot_count: u64) -> u64 {
    let len = slot_count * u64::from(PS);
    (len / 16).max(1 << 20) / u64::from(PS)
}

impl SlotModel {
    /// `SlotAlloc::new(4096, 8, 5..6, Fresh)`: free {3, 4, 6, 7}, reserved {5}.
    fn fresh() -> SlotModel {
        SlotModel {
            free: BTreeSet::from([3, 4, 6, 7]),
            pending: BTreeSet::new(),
            used: BTreeSet::new(),
            slot_count: 8,
            e: 1,
            growths: 0,
            alloc_order: Vec::new(),
            poisoned: false,
        }
    }

    /// The last slot this sequence allocated that is not free, for a
    /// `Supersede*` op.
    fn supersede_target(&self) -> Option<u64> {
        self.alloc_order
            .iter()
            .rev()
            .copied()
            .find(|s| !self.free.contains(s))
    }

    /// S4 on a valid page slot: freed iff `epoch == e`; `old.epoch > e` is
    /// refused; a slot already free is refused.
    fn supersede(&mut self, slot: u64, epoch: u32) -> bool {
        if self.free.contains(&slot) {
            self.poisoned = true;
            return true;
        }
        match epoch.cmp(&self.e) {
            std::cmp::Ordering::Equal => {
                self.pending.remove(&slot);
                self.used.remove(&slot);
                self.free.insert(slot);
                false
            }
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Greater => {
                self.poisoned = true;
                true
            }
        }
    }

    /// S5: pending to free, then `list` exactly pending; refused for a fixed,
    /// reserved, past-end, free or repeated slot, changing nothing.
    fn release(&mut self, list: &[u64]) -> bool {
        let mut seen = BTreeSet::new();
        for &s in list {
            if s < 3
                || s == SLOT5
                || s >= self.slot_count
                || self.free.contains(&s)
                || !seen.insert(s)
            {
                self.poisoned = true;
                return true;
            }
        }
        let old = self.pending.clone();
        self.pending.clear();
        for s in old {
            self.free.insert(s);
        }
        for &s in list {
            self.used.remove(&s);
            self.pending.insert(s);
        }
        false
    }

    /// Apply `op` and say what the test drives.
    fn apply(&mut self, op: SlotOp) -> SlotAnswer {
        // Card A-3c-B: once poisoned, every op but `Flip` answers `Stopped`.
        if self.poisoned && !matches!(op, SlotOp::Flip) {
            return SlotAnswer::Stopped;
        }
        match op {
            SlotOp::Alloc => {
                let slot = match self.free.iter().next().copied() {
                    Some(s) => s,
                    None => {
                        let grow = growth_slots(self.slot_count);
                        for s in self.slot_count..self.slot_count + grow {
                            self.free.insert(s);
                        }
                        self.slot_count += grow;
                        self.growths += 1;
                        *self.free.iter().next().unwrap_or(&0)
                    }
                };
                self.free.remove(&slot);
                self.used.insert(slot);
                self.alloc_order.push(slot);
                SlotAnswer::Alloc(Ok(slot))
            }
            SlotOp::SupersedeCur | SlotOp::SupersedeOld | SlotOp::SupersedeFuture => {
                let Some(slot) = self.supersede_target() else {
                    return SlotAnswer::Skipped;
                };
                let epoch = match op {
                    SlotOp::SupersedeCur => Some(self.e),
                    SlotOp::SupersedeOld => self.e.checked_sub(1),
                    _ => self.e.checked_add(1),
                };
                let Some(epoch) = epoch else {
                    return SlotAnswer::Skipped;
                };
                let refused = self.supersede(slot, epoch);
                SlotAnswer::Supersede {
                    slot,
                    epoch,
                    refused,
                }
            }
            SlotOp::SupersedeReserved => {
                // Card A-3c-B: a refused supersede poisons the allocator.
                self.poisoned = true;
                SlotAnswer::Supersede {
                    slot: SLOT5,
                    epoch: self.e,
                    refused: true,
                }
            }
            SlotOp::ReleaseEmpty => {
                self.release(&[]);
                SlotAnswer::Release {
                    list: Vec::new(),
                    refused: false,
                }
            }
            SlotOp::ReleaseOldestUsed | SlotOp::ReleaseTwice => {
                let Some(s) = self.used.iter().next().copied() else {
                    return SlotAnswer::Skipped;
                };
                let list = if op == SlotOp::ReleaseOldestUsed {
                    vec![s]
                } else {
                    vec![s, s]
                };
                let refused = self.release(&list);
                SlotAnswer::Release { list, refused }
            }
            SlotOp::ReleaseReserved => {
                let refused = self.release(&[SLOT5]);
                SlotAnswer::Release {
                    list: vec![SLOT5],
                    refused,
                }
            }
            SlotOp::ReleaseFree => {
                let Some(s) = self.free.iter().next().copied() else {
                    return SlotAnswer::Skipped;
                };
                let refused = self.release(&[s]);
                SlotAnswer::Release {
                    list: vec![s],
                    refused,
                }
            }
            SlotOp::Flip => {
                self.e += 1;
                SlotAnswer::Flip
            }
        }
    }

    /// What slot `s` is.
    fn use_of(&self, s: u64) -> SlotUse {
        if s < 3 {
            SlotUse::Fixed
        } else if s == SLOT5 {
            SlotUse::Reserved
        } else if s >= self.slot_count {
            SlotUse::PastEnd
        } else if self.free.contains(&s) {
            SlotUse::Free
        } else if self.pending.contains(&s) {
            SlotUse::Pending
        } else {
            SlotUse::Used
        }
    }
}

/// Compare the allocator with the model: every state the card names, and
/// `stats()` destructured with no `..` (a field added to `SlotStats` fails
/// to compile here until the comparison names it).
fn check_slots(alloc: &SlotAlloc<StdPrimitives>, model: &SlotModel) -> Result<(), StoreError> {
    for s in (0..12u64).chain([8, 263, 264]) {
        assert_eq!(alloc.state(s)?, model.use_of(s), "state({s})");
    }
    let SlotStats {
        slot_count,
        free,
        pending,
        growths,
    } = alloc.stats()?;
    assert_eq!(slot_count, model.slot_count, "slot_count");
    assert_eq!(free, model.free.len() as u64, "free");
    assert_eq!(pending, model.pending.len() as u64, "pending");
    assert_eq!(growths, model.growths, "growths");
    Ok(())
}

/// `slot_table` (exhaustive, against an independent model; card A-3c, Work
/// 14.1). `SlotAlloc::new(4096, 8, 5..6, SlotInit::Fresh)` over a `WbFile`
/// of 8 slots: free {3, 4, 6, 7}, reserved {5}. Every sequence of length 1
/// to 4 over the 11 ops, each on a fresh allocator. Mutants
/// WB-SLOT-NOT-LOWEST, WB-SUPERSEDE-NEVER, WB-PENDING-NEVER-FREED,
/// WB-GROW-ONE-SLOT.
#[test]
fn slot_table() {
    let mut sequences = 0usize;
    // One file for every allocator: nothing is written, only its length is
    // read.
    let file = Arc::new(WbFile::new().unwrap());
    file.set_len(8 * u64::from(PS)).unwrap();
    every_sequence(11, 4, |seq| {
        sequences += 1;
        let alloc = SlotAlloc::<StdPrimitives>::new(
            PS,
            8,
            SLOT5..SLOT5 + 1,
            SlotInit::Fresh,
            fresh_poison(),
        )
        .unwrap();
        let mut model = SlotModel::fresh();
        let mut e = 1u32;
        for &digit in seq {
            let op = SLOT_OPS.get(usize::from(digit)).copied().unwrap();
            match model.apply(op) {
                SlotAnswer::Skipped => {}
                SlotAnswer::Alloc(want) => {
                    let got = alloc.alloc(&*file).map_err(|_| ());
                    assert_eq!(got, want, "alloc in {seq:?}");
                }
                SlotAnswer::Supersede {
                    slot,
                    epoch,
                    refused,
                } => {
                    let got = is_invalid(&alloc.supersede(
                        Ref {
                            slot,
                            epoch,
                            crc: 0,
                        },
                        e,
                    ));
                    assert_eq!(got, refused, "supersede {slot} at {epoch} in {seq:?}");
                }
                SlotAnswer::Release { list, refused } => {
                    let got = is_invalid(&alloc.release_step6(&list));
                    assert_eq!(got, refused, "release {list:?} in {seq:?}");
                }
                SlotAnswer::Flip => e += 1,
                SlotAnswer::Stopped => {
                    // Card A-3c-B: the op is driven and answers
                    // `Stopped(InternalError)`; `check_slots` then sees
                    // nothing changed.
                    let got: Result<(), StoreError> = match op {
                        SlotOp::Alloc => alloc.alloc(&*file).map(|_| ()),
                        SlotOp::SupersedeCur
                        | SlotOp::SupersedeOld
                        | SlotOp::SupersedeFuture
                        | SlotOp::SupersedeReserved => alloc.supersede(Ref::NULL, e),
                        SlotOp::ReleaseEmpty
                        | SlotOp::ReleaseOldestUsed
                        | SlotOp::ReleaseReserved
                        | SlotOp::ReleaseFree
                        | SlotOp::ReleaseTwice => alloc.release_step6(&[]),
                        SlotOp::Flip => Ok(()),
                    };
                    assert_stopped(&format!("{op:?} in {seq:?}"), &got, INVARIANT).unwrap();
                }
            }
            check_slots(&alloc, &model).unwrap();
        }
    });
    assert_eq!(sequences, 11 + 11 * 11 + 11 * 11 * 11 + 11 * 11 * 11 * 11);
}

/// A drained allocator of a growth case, with its file and its mark.
struct Drained {
    /// The file of `slot_count` slots.
    file: Arc<WbFile>,
    /// The allocator, no slot of it free.
    alloc: SlotAlloc<StdPrimitives>,
    /// Its mark.
    poison: Arc<Poison<StdPrimitives>>,
}

/// The drained allocator of a growth case: every free slot taken, on a file
/// of `slot_count` slots, with its mark.
fn drained(page_size: u32, slot_count: u64, reserved: Range<u64>) -> Result<Drained, StoreError> {
    let file = Arc::new(WbFile::new().map_err(StoreError::Env)?);
    file.set_len(slot_count * u64::from(page_size))
        .map_err(StoreError::Env)?;
    let poison = fresh_poison();
    let alloc = SlotAlloc::<StdPrimitives>::new(
        page_size,
        slot_count,
        reserved,
        SlotInit::Fresh,
        Arc::clone(&poison),
    )?;
    let free = alloc.stats()?.free;
    for _ in 0..free {
        let slot = alloc.alloc(&*file)?;
        assert!(slot >= 3, "a page slot");
    }
    assert_eq!(alloc.stats()?.free, 0);
    Ok(Drained {
        file,
        alloc,
        poison,
    })
}

/// One growth case of `slot_growth`, the failed extension (card A-3c-B, Work
/// 14: its own allocator, since the failure is fail-stop, §4.5): drain every
/// free slot and fail the extension once; nothing changes, the error is
/// 58030, the allocator is poisoned with class `IoError`, and with the fault
/// cleared the next `alloc` is `Stopped(IoError)`.
fn failed_growth_case(
    page_size: u32,
    slot_count: u64,
    reserved: Range<u64>,
) -> Result<(), StoreError> {
    let Drained {
        file,
        alloc,
        poison,
    } = drained(page_size, slot_count, reserved)?;
    let before = alloc.stats()?;
    assert_eq!(before.free, 0);
    let len_before = file.len().map_err(StoreError::Env)?;
    file.fail_set_len(true);
    let failed = alloc.alloc(&*file);
    assert!(matches!(&failed, Err(StoreError::Env(_))));
    assert_class("a failed extension", &failed, Sqlstate::IoError).map_err(StoreError::Invalid)?;
    assert_eq!(poison.class(), Some(Sqlstate::IoError));
    assert_eq!(alloc.stats()?, before);
    assert_eq!(file.len().map_err(StoreError::Env)?, len_before);
    file.fail_set_len(false);
    let next = alloc.alloc(&*file);
    assert_stopped("alloc after the failed extension", &next, Sqlstate::IoError)
        .map_err(StoreError::Invalid)?;
    assert_eq!(alloc.stats()?, before);
    assert_eq!(file.len().map_err(StoreError::Env)?, len_before);
    Ok(())
}

/// One growth case of `slot_growth`, the growth itself: drain every free
/// slot, then grow by `want` slots.
fn growth_case(
    page_size: u32,
    slot_count: u64,
    reserved: Range<u64>,
    want: u64,
) -> Result<(), StoreError> {
    let Drained { file, alloc, .. } = drained(page_size, slot_count, reserved)?;
    assert_eq!(alloc.alloc(&*file)?, slot_count, "the old slot_count");
    let after = alloc.stats()?;
    assert_eq!(
        after,
        SlotStats {
            slot_count: slot_count + want,
            free: want - 1,
            pending: 0,
            growths: 1,
        }
    );
    assert_eq!(
        file.len().map_err(StoreError::Env)?,
        (slot_count + want) * u64::from(page_size)
    );
    assert_eq!(alloc.state(slot_count)?, SlotUse::Used);
    if page_size == PS {
        assert_eq!(alloc.state(256)?, SlotUse::Reserved);
        assert_eq!(alloc.state(257)?, SlotUse::Reserved);
    }
    Ok(())
}

/// `slot_growth` (card A-3c, Work 14.1; S-STORE §4.5: `max(1 MiB, file_len /
/// 16)` rounded down to whole slots). At 4 KiB, `slot_count` 258 grows by
/// 256 slots, 4,100 by 256 (`16,793,600 / 16` bytes is 256.25 slots) and
/// 8,192 by 512; at 64 KiB, `slot_count` 17 grows by 16. A failed extension
/// changes nothing, and (card A-3c-B) stops the allocator. Mutant
/// WB-GROW-ONE-SLOT.
#[test]
fn slot_growth() {
    let cases = [
        (PS, 258u64, 256u64..258, 256u64),
        (PS, 4100, 256..258, 256),
        (PS, 8192, 256..258, 512),
        (65536, 17, 16..17, 16),
    ];
    for (page_size, slot_count, reserved, want) in cases {
        failed_growth_case(page_size, slot_count, reserved.clone()).unwrap();
        growth_case(page_size, slot_count, reserved, want).unwrap();
    }
}

/// `slot_given_init` (card A-3c, Work 14.1): `SlotInit::Given` refuses slot
/// 0, 1, 2, a reserved slot, one at `slot_count`, a duplicate and a slot in
/// both lists; a valid one gives the states listed. Mutant
/// REPLICA-SLOT-FREE's `Given` half.
#[test]
fn slot_given_init() {
    let bad = |free: Vec<u64>, pending: Vec<u64>| {
        let poison = fresh_poison();
        let r = SlotAlloc::<StdPrimitives>::new(
            PS,
            600,
            256..258,
            SlotInit::Given { free, pending },
            Arc::clone(&poison),
        );
        assert!(is_invalid(&r));
        // Card A-3c-B (Work 3.7): a constructor marks nothing.
        assert_eq!(poison.class(), None, "a refused construction marks nothing");
    };
    bad(vec![0], vec![]);
    bad(vec![1], vec![]);
    bad(vec![2], vec![]);
    bad(vec![256], vec![]);
    bad(vec![257], vec![]);
    bad(vec![600], vec![]);
    bad(vec![3, 3], vec![]);
    bad(vec![], vec![4, 4]);
    bad(vec![7], vec![7]);
    let alloc = SlotAlloc::<StdPrimitives>::new(
        PS,
        600,
        256..258,
        SlotInit::Given {
            free: vec![258, 3],
            pending: vec![4],
        },
        fresh_poison(),
    )
    .unwrap();
    for (s, want) in [
        (0, SlotUse::Fixed),
        (2, SlotUse::Fixed),
        (3, SlotUse::Free),
        (4, SlotUse::Pending),
        (5, SlotUse::Used),
        (256, SlotUse::Reserved),
        (257, SlotUse::Reserved),
        (258, SlotUse::Free),
        (259, SlotUse::Used),
        (599, SlotUse::Used),
        (600, SlotUse::PastEnd),
    ] {
        assert_eq!(alloc.state(s).unwrap(), want, "state({s})");
    }
    assert_eq!(
        alloc.stats().unwrap(),
        SlotStats {
            slot_count: 600,
            free: 2,
            pending: 1,
            growths: 0,
        }
    );
}

// ----------------------------------------------------------------- the LPIDs

/// The LPID alphabet of `lpid_table` (card A-3c, Work 14.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LpOp {
    /// `alloc_lpids(1, &[])`.
    A1,
    /// `alloc_lpids(1, &held)`.
    A1Held,
    /// `alloc_lpids(2, &[])`.
    A2,
    /// `alloc_lpids(2, &held)`.
    A2Held,
    /// `release_lpid(x)`.
    Release(u64),
    /// Evict MapLeaf `i`.
    Cold(u64),
    /// Pin MapLeaf `i` and drop the pin.
    Warm(u64),
    /// Make MapLeaf 3 by the restart path.
    Make3,
}

/// The 19 ops.
const LP_OPS: [LpOp; 19] = [
    LpOp::A1,
    LpOp::A1Held,
    LpOp::A2,
    LpOp::A2Held,
    LpOp::Release(1),
    LpOp::Release(2),
    LpOp::Release(3),
    LpOp::Release(4),
    LpOp::Release(5),
    LpOp::Release(6),
    LpOp::Cold(0),
    LpOp::Cold(1),
    LpOp::Cold(2),
    LpOp::Cold(3),
    LpOp::Warm(0),
    LpOp::Warm(1),
    LpOp::Warm(2),
    LpOp::Warm(3),
    LpOp::Make3,
];

/// The fanout of `lpid_table`.
const LF: u64 = 2;

/// What the model says an allocation answers. Card A-4a-F (S-STORE 7.28
/// §5.6 "Restart"): a restart names `leaves`, every MapLeaf the retry's plan
/// needs that the caller, less `emptied`, does not hold, and `leaf`, the one
/// the event reports.
#[derive(Debug, Clone, PartialEq, Eq)]
enum LpAnswer {
    Taken {
        lpids: Vec<u64>,
        pinned: Vec<u64>,
    },
    Restart {
        leaf: u64,
        leaves: Vec<u64>,
        emptied: Vec<u64>,
    },
}

/// What one op does: whether it is driven, and what the test does.
#[derive(Debug, Clone, PartialEq, Eq)]
enum LpStep {
    /// Not driven.
    Skipped,
    /// An allocation under `held`, answering `answer`.
    Alloc { held: Vec<u64>, answer: LpAnswer },
    /// `release_lpid(x)`.
    Release(u64),
    /// Evict MapLeaf `i`.
    Cold(u64),
    /// Pin MapLeaf `i`.
    Warm(u64),
    /// Make MapLeaf 3.
    Make3,
    /// `release_lpid(x)` of an LPID at or past `next_lpid`, or already free:
    /// refused, `Invalid` (card A-3c-B).
    ReleaseRefused(u64),
    /// Card A-3c-B: the pool is poisoned; the op answers
    /// `Stopped(InternalError)` and changes nothing.
    Stopped,
}

/// The LPID model, written from §4.2 and §5.6 as Work 5's L1–L3 restate them.
#[derive(Debug, Clone)]
struct LpModel {
    next: u64,
    free: BTreeSet<u64>,
    made: BTreeSet<u64>,
    resident: BTreeSet<u64>,
    held: BTreeSet<u64>,
    /// Card A-3c-B: a refused release was driven, an engine invariant
    /// violation that poisons the pool (§9.2).
    poisoned: bool,
}

impl LpModel {
    /// The fixture: MapLeafs 0, 1 and 2 made and resident, LPIDs 1..5
    /// allocated, `next_lpid` 6, MapLeaf 3 not made.
    fn fresh() -> LpModel {
        LpModel {
            next: 6,
            free: BTreeSet::new(),
            made: BTreeSet::from([0, 1, 2]),
            resident: BTreeSet::from([0, 1, 2]),
            held: BTreeSet::new(),
            poisoned: false,
        }
    }

    /// The lowest free LPID from `from` on under no held MapLeaf.
    fn first_outside_held(&self, held: &BTreeSet<u64>, from: u64) -> Option<u64> {
        self.free
            .range(from..)
            .copied()
            .find(|x| !held.contains(&(x / LF)))
    }

    /// L1–L3, from S-STORE 7.28 §5.6 as card A-4a-F's Work 1 restates them.
    fn alloc(&mut self, n: usize, use_held: bool) -> LpAnswer {
        let held: BTreeSet<u64> = if use_held {
            self.held.clone()
        } else {
            BTreeSet::new()
        };
        // The run: the LPIDs from `next_lpid` on, as far as they lie unbroken
        // under held MapLeafs, from `next_lpid` across each held MapLeaf that
        // follows. `run_end` is the first LPID past it.
        let mut run_end = self.next;
        while held.contains(&(run_end / LF)) {
            run_end = (run_end / LF + 1) * LF;
        }
        let mut cands = Vec::new();
        let mut emptied = Vec::new();
        for &i in &held {
            let mut any = false;
            // Below `next_lpid`: the free LPIDs under the MapLeaf.
            for x in self
                .free
                .range((i * LF).max(1)..((i + 1) * LF).min(self.next))
            {
                cands.push(*x);
                any = true;
            }
            // From `next_lpid` on: the run's LPIDs under it.
            for x in (i * LF).max(self.next)..((i + 1) * LF).min(run_end) {
                cands.push(x);
                any = true;
            }
            if !any {
                // Neither a free LPID below `next_lpid` nor an LPID of the
                // run.
                emptied.push(i);
            }
        }
        cands.sort_unstable();
        if cands.len() >= n {
            let lpids: Vec<u64> = cands.into_iter().take(n).collect();
            self.commit(&lpids);
            return LpAnswer::Taken {
                lpids,
                pinned: Vec::new(),
            };
        }
        // L2: a held MapLeaf is emptied, so the retry holds `held` less
        // `emptied`, and the plan is made for that set.
        let mut retry_held = held;
        for i in &emptied {
            retry_held.remove(i);
        }
        // L3: every held candidate, then the lowest free LPIDs under MapLeafs
        // the retry will not hold, then from the run's end, or from
        // `next_lpid` when the run is empty. `pinned` names each LPID's
        // MapLeaf the first time it is needed.
        let mut lpids = cands;
        let mut pinned = Vec::new();
        let mut cursor = 1;
        while lpids.len() < n {
            match self.first_outside_held(&retry_held, cursor) {
                Some(x) => {
                    lpids.push(x);
                    cursor = x + 1;
                    if !pinned.contains(&(x / LF)) {
                        pinned.push(x / LF);
                    }
                }
                None => break,
            }
        }
        let mut x = if run_end > self.next {
            run_end
        } else {
            self.next
        };
        while lpids.len() < n {
            lpids.push(x);
            if !pinned.contains(&(x / LF)) {
                pinned.push(x / LF);
            }
            x += 1;
        }
        if !emptied.is_empty() {
            // L2: nothing is taken, and the restart pins every MapLeaf of the
            // plan.
            return LpAnswer::Restart {
                leaf: pinned[0],
                leaves: pinned,
                emptied,
            };
        }
        // L3's residency pins, in the order first needed: at the first
        // MapLeaf that is not resident the pins go back and nothing is taken,
        // and the restart names every MapLeaf of the plan, the resident ones
        // among them.
        for &l in &pinned {
            if !self.resident.contains(&l) {
                return LpAnswer::Restart {
                    leaf: l,
                    leaves: pinned,
                    emptied: Vec::new(),
                };
            }
        }
        self.commit(&lpids);
        LpAnswer::Taken { lpids, pinned }
    }

    fn commit(&mut self, lpids: &[u64]) {
        let old_next = self.next;
        for &x in lpids {
            if x < old_next {
                self.free.remove(&x);
            }
        }
        // `next_lpid` passes every LPID taken at or past it, wherever it
        // stands in the list.
        for &x in lpids {
            self.next = self.next.max(x + 1);
        }
    }

    /// Apply `op`.
    fn apply(&mut self, op: LpOp) -> LpStep {
        // Card A-3c-B: once poisoned, every op answers `Stopped`, but the
        // eviction of a MapLeaf that is not resident, which the driver
        // learns from the table without acquiring: that op is not driven.
        if self.poisoned {
            return match op {
                LpOp::Cold(i) if !self.resident.contains(&i) => LpStep::Skipped,
                _ => LpStep::Stopped,
            };
        }
        match op {
            LpOp::A1 | LpOp::A1Held | LpOp::A2 | LpOp::A2Held => {
                let (n, use_held) = match op {
                    LpOp::A1 => (1, false),
                    LpOp::A1Held => (1, true),
                    LpOp::A2 => (2, false),
                    _ => (2, true),
                };
                LpStep::Alloc {
                    held: if use_held {
                        self.held.iter().copied().collect()
                    } else {
                        Vec::new()
                    },
                    answer: self.alloc(n, use_held),
                }
            }
            LpOp::Release(x) => {
                if x >= self.next || self.free.contains(&x) {
                    // Card A-3c-B: driven, where the model used to skip it:
                    // the pool refuses it, and the refusal poisons.
                    self.poisoned = true;
                    return LpStep::ReleaseRefused(x);
                }
                self.free.insert(x);
                LpStep::Release(x)
            }
            LpOp::Cold(i) => {
                if !self.resident.contains(&i) || self.held.contains(&i) {
                    return LpStep::Skipped;
                }
                self.resident.remove(&i);
                LpStep::Cold(i)
            }
            LpOp::Warm(i) => {
                if !self.made.contains(&i) || self.resident.contains(&i) || self.held.contains(&i) {
                    return LpStep::Skipped;
                }
                self.resident.insert(i);
                LpStep::Warm(i)
            }
            LpOp::Make3 => {
                if self.made.contains(&3) {
                    return LpStep::Skipped;
                }
                self.made.insert(3);
                self.resident.insert(3);
                LpStep::Make3
            }
        }
    }

    /// The fixture's state after a restart for `leaves` with `emptied`
    /// (S-STORE 7.28 §5.6 "Restart"): the pin of each `emptied` MapLeaf is
    /// dropped, then each made MapLeaf of `leaves` is pinned and, if cold,
    /// loaded.
    fn restart(&mut self, leaves: &[u64], emptied: &[u64]) {
        for i in emptied {
            self.held.remove(i);
        }
        for &leaf in leaves {
            if self.made.contains(&leaf) {
                self.held.insert(leaf);
                self.resident.insert(leaf);
            }
        }
    }
}

/// Compare the pool with the model: the outcome, `lpid_stats()` destructured,
/// `lpid_is_free(x)` for `x` in 1..=10 and `frame_of(MapLeaf(i))` for `i` in
/// 0..=4.
fn check_lpids(pool: &Pool<WbFile, StdPrimitives>, model: &LpModel) -> Result<(), StoreError> {
    assert_eq!(
        pool.lpid_stats()?,
        LpidStats {
            next_lpid: model.next,
            free: model.free.len() as u64,
        }
    );
    for x in 1..=10 {
        assert_eq!(
            pool.lpid_is_free(x)?,
            model.free.contains(&x),
            "LPID {x} free"
        );
    }
    for i in 0..=4 {
        assert_eq!(
            pool.frame_of(mapleaf(i))?.is_some(),
            model.resident.contains(&i),
            "MapLeaf {i} resident"
        );
    }
    Ok(())
}

/// `lpid_table` (exhaustive, through a pool; card A-3c, Work 14.1). `n` 1,
/// `F` 18, fanout 2, `slot_count` 600, epoch 1. Every sequence of length 1
/// to 3 over the 19 ops, each on a fresh fixture. Mutants
/// ALLOC-RETRY-LOWEST, WB-LPID-SPLIT-HOLD, WB-LPID-EMPTIED-TAKES.
#[test]
fn lpid_table() {
    assert_eq!(min_f(1), 18);
    let mut sequences = 0usize;
    let file = Arc::new(WbFile::new().unwrap());
    file.set_len(600 * u64::from(PS)).unwrap();
    every_sequence(19, 3, |seq| {
        sequences += 1;
        let pool = wb_pool_on(Arc::clone(&file), 18, LF, 600, 1, H_MIN_TEST).unwrap();
        for i in 0..=2 {
            s3_make_mapleaf(&pool, i).unwrap();
        }
        {
            let g = pool.gate_shared().unwrap();
            for _ in 0..5 {
                match pool.alloc_lpids(1, &[], &g).unwrap() {
                    LpidAlloc::Taken { .. } => {}
                    LpidAlloc::Restart(r) => {
                        panic!("the fixture's allocation restarted at {}", r.leaf)
                    }
                }
            }
        }
        let mut model = LpModel::fresh();
        let mut held: Vec<Pin<'_, WbFile, StdPrimitives>> = Vec::new();
        check_lpids(&pool, &model).unwrap();
        for &digit in seq {
            let op = LP_OPS.get(usize::from(digit)).copied().unwrap();
            let step = model.apply(op);
            match step {
                LpStep::Skipped => {}
                LpStep::Alloc {
                    held: want_held,
                    answer,
                } => {
                    let g = pool.gate_shared().unwrap();
                    let (n, _use_held) = match op {
                        LpOp::A1 | LpOp::A1Held => (1, ()),
                        _ => (2, ()),
                    };
                    let got = pool.alloc_lpids(n, &want_held, &g).unwrap();
                    let got = match &got {
                        LpidAlloc::Taken { lpids, pins } => LpAnswer::Taken {
                            lpids: lpids.clone(),
                            pinned: pins
                                .iter()
                                .map(|p| match p.key() {
                                    PageKey::MapLeaf(i) => i,
                                    other => panic!("a pin on {other:?}"),
                                })
                                .collect(),
                        },
                        LpidAlloc::Restart(AllocRestart {
                            leaf,
                            leaves,
                            emptied,
                        }) => LpAnswer::Restart {
                            leaf: *leaf,
                            leaves: leaves.clone(),
                            emptied: emptied.clone(),
                        },
                    };
                    assert_eq!(got, answer, "alloc in {seq:?}");
                    match got {
                        LpAnswer::Taken { .. } => {}
                        LpAnswer::Restart {
                            leaves, emptied, ..
                        } => {
                            // The pins of `emptied` go; each MapLeaf of
                            // `leaves` is pinned by `pin_page` and kept, the
                            // made ones, as §5.6's restart does (S-STORE
                            // 7.28: one restart pins every MapLeaf the retry
                            // needs).
                            let mut kept = Vec::new();
                            for p in held {
                                match p.key() {
                                    PageKey::MapLeaf(i) if emptied.contains(&i) => drop(p),
                                    _ => kept.push(p),
                                }
                            }
                            held = kept;
                            for &m in &leaves {
                                if let Ok(PinOutcome::Pinned(p)) =
                                    pool.pin_page(mapleaf(m), &Hold::nothing())
                                {
                                    held.push(p);
                                }
                            }
                            model.restart(&leaves, &emptied);
                        }
                    }
                    drop(g);
                }
                LpStep::Release(x) => pool.release_lpid(x).unwrap(),
                LpStep::ReleaseRefused(x) => {
                    // Card A-3c-B: `Invalid`, class `InternalError`; the
                    // next op is `Stopped`.
                    let got = pool.release_lpid(x);
                    assert!(is_invalid(&got), "{seq:?}");
                    assert_eq!(pool.poison().class(), Some(INVARIANT), "{seq:?}");
                }
                LpStep::Stopped => {
                    let got: Result<(), StoreError> = match op {
                        LpOp::A1 | LpOp::A1Held | LpOp::A2 | LpOp::A2Held => {
                            match pool.gate_shared() {
                                Ok(g) => pool.alloc_lpids(1, &[], &g).map(|_| ()),
                                Err(e) => Err(e),
                            }
                        }
                        LpOp::Release(x) => pool.release_lpid(x),
                        LpOp::Cold(i) => match pool.frame_of(mapleaf(i)) {
                            Ok(Some(f)) => pool.evict_frame(f, &Hold::nothing()).map(|_| ()),
                            Ok(None) => Ok(()),
                            Err(e) => Err(e),
                        },
                        LpOp::Warm(i) => pool.pin_page(mapleaf(i), &Hold::nothing()).map(|_| ()),
                        LpOp::Make3 => s3_make_mapleaf(&pool, 3),
                    };
                    assert_stopped(&format!("{op:?} in {seq:?}"), &got, INVARIANT).unwrap();
                }
                LpStep::Cold(i) => {
                    evict_out(&pool, mapleaf(i)).unwrap();
                }
                LpStep::Warm(i) => {
                    let p = pin(&pool, mapleaf(i), &Hold::nothing()).unwrap();
                    drop(p);
                }
                LpStep::Make3 => s3_make_mapleaf(&pool, 3).unwrap(),
            }
            check_lpids(&pool, &model).unwrap();
        }
    });
    assert_eq!(sequences, 19 + 19 * 19 + 19 * 19 * 19);
}

/// `lpid_table`'s fixture, for the scripted cases of `lpid_held_scripts`:
/// `n` 1, `F` 18, fanout 2, `slot_count` 600, epoch 1; MapLeafs 0, 1 and 2
/// made and resident, LPIDs 1..=5 allocated with no page, `next_lpid` 6.
fn lp_fixture() -> Result<(Arc<WbFile>, Pool<WbFile, StdPrimitives>), StoreError> {
    let (file, pool) =
        wb_pool::<StdPrimitives>(18, LF, 600, 1, H_MIN_TEST).map_err(StoreError::Invalid)?;
    for i in 0..=2 {
        s3_make_mapleaf(&pool, i)?;
    }
    {
        let g = pool.gate_shared()?;
        for _ in 0..5 {
            match pool.alloc_lpids(1, &[], &g)? {
                LpidAlloc::Taken { .. } => {}
                LpidAlloc::Restart(r) => {
                    return Err(StoreError::Invalid(format!(
                        "the fixture's allocation restarted at {}",
                        r.leaf
                    )));
                }
            }
        }
    }
    Ok((file, pool))
}

/// One allocation of `n` LPIDs under `held` in a gated operation of its own,
/// as an `LpAnswer`: the LPIDs and the MapLeafs newly pinned (whose pins are
/// then dropped), or the restart.
fn lp_alloc(
    pool: &Pool<WbFile, StdPrimitives>,
    n: usize,
    held: &[u64],
) -> Result<LpAnswer, StoreError> {
    let g = pool.gate_shared()?;
    let answer = match pool.alloc_lpids(n, held, &g)? {
        LpidAlloc::Taken { lpids, pins } => {
            let mut pinned = Vec::new();
            for p in &pins {
                match p.key() {
                    PageKey::MapLeaf(i) => pinned.push(i),
                    other => return Err(StoreError::Invalid(format!("a pin on {other:?}"))),
                }
            }
            LpAnswer::Taken { lpids, pinned }
        }
        LpidAlloc::Restart(AllocRestart {
            leaf,
            leaves,
            emptied,
        }) => LpAnswer::Restart {
            leaf,
            leaves,
            emptied,
        },
    };
    drop(g);
    Ok(answer)
}

/// `lpid_held_scripts` (card A-3c, Work 14.1, beside `lpid_table`, whose
/// sequences of length 1 to 3 never allocate with a held MapLeaf, since a
/// held MapLeaf needs a restart at a made one first). L1, L2 and L3 with
/// held MapLeafs, scripted on `lpid_table`'s fixture (fanout 2: MapLeaf `i`
/// maps LPIDs `2i` and `2i + 1`), each answer worked out in the test from
/// S-STORE §4.2 and §5.6 "Restart" as Work 5 restates them. Mutants
/// ALLOC-RETRY-LOWEST (a), WB-LPID-EMPTIED-TAKES (b), (c), (d); the two
/// defects the implementer's review found, an LPID handed out twice in one
/// call (e) and `next_lpid` left below an LPID taken from it (f); the
/// bound `1 ≤ n ≤ 64` (g); and the LPID bitmap's growth by adoption, which
/// keeps its bits (h). Card A-4a appends verdict A-3c's A-3c-F6 (380b0b3e),
/// each answer worked out from L1–L3 as above: (i) SW-L02, `next_lpid` at
/// a held MapLeaf's last LPID, where L3 would hand `next_lpid` out twice;
/// (j) SW-L07, exactly `n` held candidates beside an emptied held MapLeaf,
/// which L1 must take where the mutant restarts; (k) SW-B02, a free LPID
/// under a later MapLeaf in the bitmap's first word, which must not count
/// as the emptied held MapLeaf's candidate.
#[test]
fn lpid_held_scripts() {
    let taken = |lpids: &[u64], pinned: &[u64]| LpAnswer::Taken {
        lpids: lpids.to_vec(),
        pinned: pinned.to_vec(),
    };
    let restart = |leaf: u64, leaves: &[u64], emptied: &[u64]| LpAnswer::Restart {
        leaf,
        leaves: leaves.to_vec(),
        emptied: emptied.to_vec(),
    };
    let stats = |next_lpid: u64, free: u64| LpidStats { next_lpid, free };

    // (a) L1: LPIDs 1 (MapLeaf 0) and 5 (MapLeaf 2) free, MapLeaf 2 held.
    // The retry takes 5, the lowest free LPID under a MapLeaf it holds, not
    // 1, the lowest overall, and pins nothing new.
    {
        let (_file, pool) = lp_fixture().unwrap();
        pool.release_lpid(1).unwrap();
        pool.release_lpid(5).unwrap();
        let _held = pin(&pool, mapleaf(2), &Hold::nothing()).unwrap();
        assert_eq!(lp_alloc(&pool, 1, &[2]).unwrap(), taken(&[5], &[]), "(a)");
        assert_eq!(pool.lpid_stats().unwrap(), stats(6, 1), "(a)");
        assert!(pool.lpid_is_free(1).unwrap(), "(a)");
    }
    // (b) L2: LPID 1 free, MapLeaf 2 held and left with no free LPID.
    // Nothing is taken; the restart names MapLeaf 0, LPID 1's, and drops 2.
    {
        let (_file, pool) = lp_fixture().unwrap();
        pool.release_lpid(1).unwrap();
        let _held = pin(&pool, mapleaf(2), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 1, &[2]).unwrap(),
            restart(0, &[0], &[2]),
            "(b)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(6, 1), "(b)");
        assert!(pool.lpid_is_free(1).unwrap(), "(b)");
    }
    // (c) L2 beside L1: MapLeafs 0 (LPID 1 free) and 2 (none free) held, two
    // LPIDs asked. One candidate is too few and 2 is emptied, so nothing is
    // taken; past the held MapLeafs, L3 would take `next_lpid` 6, under
    // MapLeaf 3.
    {
        let (_file, pool) = lp_fixture().unwrap();
        pool.release_lpid(1).unwrap();
        let _h0 = pin(&pool, mapleaf(0), &Hold::nothing()).unwrap();
        let _h2 = pin(&pool, mapleaf(2), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 2, &[0, 2]).unwrap(),
            restart(3, &[3], &[2]),
            "(c)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(6, 1), "(c)");
    }
    // (d) L2 with `next_lpid` under a held MapLeaf: MapLeaf 3 made and held
    // (it covers `next_lpid` 6, so LPIDs 6 and 7 count as free), MapLeaf 2
    // held and emptied, three asked. The restart names the MapLeaf of the
    // first LPID past 7, MapLeaf 4, never 3, which the caller holds.
    {
        let (_file, pool) = lp_fixture().unwrap();
        s3_make_mapleaf(&pool, 3).unwrap();
        let _h2 = pin(&pool, mapleaf(2), &Hold::nothing()).unwrap();
        let _h3 = pin(&pool, mapleaf(3), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 3, &[2, 3]).unwrap(),
            restart(4, &[4], &[2]),
            "(d)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(6, 0), "(d)");
    }
    // (e) L3 past L1's candidates from `next_lpid`: MapLeafs 3 and 4 made, 3
    // held, four asked. L1 counts 6 and 7; L3 adds 8 and 9, under MapLeaf 4,
    // which it pins. Each LPID once, and `next_lpid` becomes 10.
    {
        let (_file, pool) = lp_fixture().unwrap();
        s3_make_mapleaf(&pool, 3).unwrap();
        s3_make_mapleaf(&pool, 4).unwrap();
        let _h3 = pin(&pool, mapleaf(3), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 4, &[3]).unwrap(),
            taken(&[6, 7, 8, 9], &[4]),
            "(e)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(10, 0), "(e)");
    }
    // (f) `next_lpid` passes every LPID taken from it: MapLeaf 3 made and
    // held, LPID 1 free, three asked. L1's 6 and 7, then LPID 1 under MapLeaf
    // 0, which L3 pins; `next_lpid` becomes 8 although 1 comes last. The
    // next allocation then needs LPID 8, under MapLeaf 4, never made.
    {
        let (_file, pool) = lp_fixture().unwrap();
        s3_make_mapleaf(&pool, 3).unwrap();
        pool.release_lpid(1).unwrap();
        let _h3 = pin(&pool, mapleaf(3), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 3, &[3]).unwrap(),
            taken(&[6, 7, 1], &[0]),
            "(f)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(8, 0), "(f)");
        assert!(!pool.lpid_is_free(1).unwrap(), "(f)");
        assert_eq!(
            lp_alloc(&pool, 1, &[]).unwrap(),
            restart(4, &[4], &[]),
            "(f)"
        );
    }
    // (h) The LPID bitmap grows for a released LPID past its length and
    // keeps every bit it had: LPID 2 released (the bitmap now covers 1..6),
    // MapLeaf 3 made and held, two LPIDs taken from `next_lpid` (6 and 7),
    // then 7 released, past the bitmap's length: 2 and 7 are free.
    {
        let (_file, pool) = lp_fixture().unwrap();
        pool.release_lpid(2).unwrap();
        s3_make_mapleaf(&pool, 3).unwrap();
        let _h3 = pin(&pool, mapleaf(3), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 2, &[3]).unwrap(),
            taken(&[6, 7], &[]),
            "(h)"
        );
        pool.release_lpid(7).unwrap();
        assert_eq!(pool.lpid_stats().unwrap(), stats(8, 2), "(h)");
        assert!(pool.lpid_is_free(2).unwrap(), "(h)");
        assert!(pool.lpid_is_free(7).unwrap(), "(h)");
        assert!(!pool.lpid_is_free(6).unwrap(), "(h)");
    }
    // (g) One call takes 1 to 64 LPIDs (Work 5): 0 and 65 are `Invalid`; 64
    // is answered (here a restart at MapLeaf 3, which is not made), and
    // nothing is taken. Card A-3c-B (Work 14): each refusal poisons the pool
    // with XX000 and a later `gate_try_shared` is `Stopped`, so the three
    // calls run on three fresh fixtures.
    for n in [0usize, 65] {
        let (_file, pool) = lp_fixture().unwrap();
        let g = pool.gate_shared().unwrap();
        let refused = pool.alloc_lpids(n, &[], &g);
        assert!(is_invalid(&refused), "(g) {n}");
        assert_eq!(
            refused.as_ref().err().map(|e| e.sqlstate()),
            Some(INVARIANT)
        );
        assert_eq!(pool.poison().class(), Some(INVARIANT), "(g) {n}");
        drop(g);
        let later = pool.gate_try_shared().map(|_| ());
        assert_stopped(
            "gate_try_shared after the refused allocation",
            &later,
            INVARIANT,
        )
        .unwrap();
        assert_eq!(pool.lpid_stats().unwrap(), stats(6, 0), "(g) {n}");
    }
    {
        let (_file, pool) = lp_fixture().unwrap();
        assert_eq!(
            lp_alloc(&pool, 64, &[]).unwrap(),
            restart(3, &(3..=34).collect::<Vec<u64>>(), &[]),
            "(g) 64"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(6, 0), "(g)");
    }
    // (i) SW-L02 (card A-4a; A-3c-F6): MapLeafs 3 and 4 made, `next_lpid` 6
    // at the held MapLeaf 3's first LPID, with 7 its last. One asked: L1
    // counts 6 and 7 as free under the held MapLeaf, and takes 6, pinning
    // nothing new. Three asked: 7 is the one candidate left, so L3 adds the
    // LPIDs from `next_lpid` on past it, 8 and 9 under MapLeaf 4, which it
    // pins. `fresh_start` past L1's candidate at `next_lpid` is what keeps
    // 7 from being handed out twice; `next_lpid` passes every LPID taken.
    {
        let (_file, pool) = lp_fixture().unwrap();
        s3_make_mapleaf(&pool, 3).unwrap();
        s3_make_mapleaf(&pool, 4).unwrap();
        let _h3 = pin(&pool, mapleaf(3), &Hold::nothing()).unwrap();
        assert_eq!(pool.lpid_stats().unwrap(), stats(6, 0), "(i): the fixture");
        assert_eq!(lp_alloc(&pool, 1, &[3]).unwrap(), taken(&[6], &[]), "(i)");
        assert_eq!(pool.lpid_stats().unwrap(), stats(7, 0), "(i): 6 taken");
        assert_eq!(
            lp_alloc(&pool, 3, &[3]).unwrap(),
            taken(&[7, 8, 9], &[4]),
            "(i): 7 once"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(10, 0), "(i)");
        for x in [6u64, 7, 8, 9] {
            assert!(!pool.lpid_is_free(x).unwrap(), "(i): LPID {x} taken");
        }
    }
    // (j) SW-L07 (card A-4a; A-3c-F6): LPID 1 free under MapLeaf 0, which
    // is held, beside MapLeaf 2, held and left with no free LPID. One asked
    // and one candidate: L1 takes 1 and pins nothing new; the emptied
    // MapLeaf 2 restarts only when the candidates are fewer than `n`.
    {
        let (_file, pool) = lp_fixture().unwrap();
        pool.release_lpid(1).unwrap();
        let _h0 = pin(&pool, mapleaf(0), &Hold::nothing()).unwrap();
        let _h2 = pin(&pool, mapleaf(2), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 1, &[0, 2]).unwrap(),
            taken(&[1], &[]),
            "(j)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(6, 0), "(j)");
        assert!(!pool.lpid_is_free(1).unwrap(), "(j): LPID 1 taken");
        assert_eq!(pool.poison().class(), None, "(j)");
    }
    // (k) SW-B02 (card A-4a; A-3c-F6): LPID 5 free, under MapLeaf 2, in the
    // bitmap's first word with the LPIDs of MapLeaf 1 (2 and 3, both
    // taken), which is held. MapLeaf 1 has no candidate: nothing is taken
    // under a MapLeaf the caller does not hold, and the restart names the
    // MapLeaf of the lowest free LPID, 2, and drops 1. LPID 5 stays free.
    {
        let (_file, pool) = lp_fixture().unwrap();
        pool.release_lpid(5).unwrap();
        let _h1 = pin(&pool, mapleaf(1), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 1, &[1]).unwrap(),
            restart(2, &[2], &[1]),
            "(k)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(6, 1), "(k)");
        assert!(pool.lpid_is_free(5).unwrap(), "(k): LPID 5 still free");
        assert!(
            !pool.lpid_is_free(2).unwrap() && !pool.lpid_is_free(3).unwrap(),
            "(k)"
        );
        assert_eq!(pool.poison().class(), None, "(k)");
    }
}

/// The fixture of `lpid_fresh_run` (card A-4a-F) on `file`: `n` 1, `F` 18,
/// fanout 2, `slot_count` 600, epoch 1. MapLeafs 0..=4 made by S3, then six
/// single LPIDs, 1..=6, each taken alone with no held MapLeaf, which leaves
/// `next_lpid` 7, MapLeaf 3's last LPID, and no LPID free.
fn run_fixture(file: Arc<WbFile>) -> Result<Pool<WbFile, StdPrimitives>, StoreError> {
    let pool = wb_pool_on(file, 18, LF, 600, 1, H_MIN_TEST).map_err(StoreError::Invalid)?;
    for i in 0..=4 {
        s3_make_mapleaf(&pool, i)?;
    }
    let g = pool.gate_shared()?;
    for k in 1..=6u64 {
        match pool.alloc_lpids(1, &[], &g)? {
            LpidAlloc::Taken { lpids, .. } if lpids == [k] => {}
            LpidAlloc::Taken { lpids, .. } => {
                return Err(StoreError::Invalid(format!(
                    "the fixture's allocation for {k} took {lpids:?}"
                )));
            }
            LpidAlloc::Restart(r) => {
                return Err(StoreError::Invalid(format!(
                    "the fixture's allocation restarted at {}",
                    r.leaf
                )));
            }
        }
    }
    drop(g);
    Ok(pool)
}

/// `lpid_fresh_run` (card A-4a-F; A-4a-E-B-F2's rules, A-4a-C-F1; S-STORE 7.28
/// §5.6 "Restart": "the LPIDs from `next_lpid` on count as free as far as
/// they run unbroken under MapLeafs it holds pinned, from `next_lpid` across
/// each pinned MapLeaf that follows"; "A pinned MapLeaf is left with no free
/// LPID only when it has neither a free LPID below `next_lpid` nor an LPID of
/// that run"; "The restart pins every MapLeaf under which its retry will take
/// an LPID and whose pin it does not hold, resident or not"). `n` 1, `F` 18,
/// fanout 2 (MapLeaf `i` maps LPIDs `2i` and `2i + 1`), `slot_count` 600,
/// epoch 1, on [`run_fixture`]: `next_lpid` 7, MapLeaf 3's last LPID, and no
/// LPID free; each case on a fresh fixture. To hold `i` is to keep a pin on
/// `MapLeaf(i)`, taken with `pin_page`, across the call and to pass `i` in
/// `held`. Each case asserts the answer exactly, then `lpid_stats()`.
/// - (a) The run crosses a MapLeaf: hold 3 and 4, ask two. Taken `[7, 8]`
///   with no new pin; `next_lpid` 9.
/// - (b) The run stops at a MapLeaf that is not held: hold 4 only, ask two.
///   The run is empty and MapLeaf 4 has no candidate, so it is emptied:
///   nothing is taken, and the restart names MapLeafs 3 and 4, dropping 4
///   (which it pins again at once).
/// - (c) A resident MapLeaf past the run is pinned under the lock: hold 3,
///   with MapLeaf 4 resident and not held. Taken `[7, 8]`, pinning MapLeaf 4.
/// - (d) A cold MapLeaf past the run: hold 3, MapLeaf 4 evicted. The restart
///   names MapLeaf 4 alone, the MapLeaf whose pin failed.
/// - (e) A resident MapLeaf the plan needed is named too: hold nothing,
///   MapLeaf 4 evicted and MapLeaf 3 resident. The pin taken under the lock
///   is given back, and the restart names MapLeafs 3 and 4: the resident 3,
///   which the first pin took, and the cold 4, at which the second failed.
///   MapLeaf 3 stays resident, with no pin left on it.
///
/// Mutants FRESH-ONE-LEAF ((a): a `Restart` where `Taken` is expected),
/// FRESH-SKIPS ((b): `Taken [8, 9]`, which leaves LPID 7 neither free nor
/// allocated), L2-REPLAN-OFF ((b): `leaves [3]`), RESTART-PINS-COLD-ONLY
/// ((e): `leaves [4]`).
#[test]
fn lpid_fresh_run() {
    let taken = |lpids: &[u64], pinned: &[u64]| LpAnswer::Taken {
        lpids: lpids.to_vec(),
        pinned: pinned.to_vec(),
    };
    let restart = |leaf: u64, leaves: &[u64], emptied: &[u64]| LpAnswer::Restart {
        leaf,
        leaves: leaves.to_vec(),
        emptied: emptied.to_vec(),
    };
    let stats = |next_lpid: u64, free: u64| LpidStats { next_lpid, free };
    let file = Arc::new(WbFile::new().unwrap());
    file.set_len(600 * u64::from(PS)).unwrap();

    // (a) The run crosses MapLeaf 3 into MapLeaf 4: both held, the LPIDs 7
    // and 8 count as free, and the two lowest are taken with no new pin.
    {
        let pool = run_fixture(Arc::clone(&file)).unwrap();
        assert_eq!(pool.lpid_stats().unwrap(), stats(7, 0), "(a): the fixture");
        let _h3 = pin(&pool, mapleaf(3), &Hold::nothing()).unwrap();
        let _h4 = pin(&pool, mapleaf(4), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 2, &[3, 4]).unwrap(),
            taken(&[7, 8], &[]),
            "(a)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(9, 0), "(a)");
    }
    // (b) The run is empty, since MapLeaf 3 is not held, so MapLeaf 4, held,
    // has no candidate and is emptied. The replan takes 7 under MapLeaf 3
    // before 8 under MapLeaf 4, and the restart names both.
    {
        let pool = run_fixture(Arc::clone(&file)).unwrap();
        let _h4 = pin(&pool, mapleaf(4), &Hold::nothing()).unwrap();
        assert_eq!(
            lp_alloc(&pool, 2, &[4]).unwrap(),
            restart(3, &[3, 4], &[4]),
            "(b)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(7, 0), "(b)");
    }
    // (c) MapLeaf 4 is resident and not held: the plan's LPID 8 lies under
    // it, so L3 pins it under the lock, and the allocation is taken.
    {
        let pool = run_fixture(Arc::clone(&file)).unwrap();
        let _h3 = pin(&pool, mapleaf(3), &Hold::nothing()).unwrap();
        assert!(
            pool.frame_of(mapleaf(4)).unwrap().is_some(),
            "(c): MapLeaf 4 resident"
        );
        assert_eq!(
            lp_alloc(&pool, 2, &[3]).unwrap(),
            taken(&[7, 8], &[4]),
            "(c)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(9, 0), "(c)");
    }
    // (d) MapLeaf 4 evicted: its pin fails, the pin on nothing else was
    // taken, and the restart names MapLeaf 4 alone.
    {
        let pool = run_fixture(Arc::clone(&file)).unwrap();
        let _h3 = pin(&pool, mapleaf(3), &Hold::nothing()).unwrap();
        evict_out(&pool, mapleaf(4)).unwrap();
        assert!(
            pool.frame_of(mapleaf(4)).unwrap().is_none(),
            "(d): MapLeaf 4 evicted"
        );
        assert_eq!(
            lp_alloc(&pool, 2, &[3]).unwrap(),
            restart(4, &[4], &[]),
            "(d)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(7, 0), "(d)");
    }
    // (e) Nothing held, MapLeaf 4 evicted and MapLeaf 3 resident: the plan
    // is [7, 8] under MapLeafs 3 and 4. The pin on 3 is taken under the lock
    // and given back at 4's failure, and the restart names both, 3 first.
    {
        let pool = run_fixture(Arc::clone(&file)).unwrap();
        evict_out(&pool, mapleaf(4)).unwrap();
        assert!(
            pool.frame_of(mapleaf(3)).unwrap().is_some(),
            "(e): MapLeaf 3 resident"
        );
        assert!(
            pool.frame_of(mapleaf(4)).unwrap().is_none(),
            "(e): MapLeaf 4 evicted"
        );
        assert_eq!(
            lp_alloc(&pool, 2, &[]).unwrap(),
            restart(4, &[3, 4], &[]),
            "(e)"
        );
        assert_eq!(pool.lpid_stats().unwrap(), stats(7, 0), "(e)");
        assert!(
            pool.frame_of(mapleaf(3)).unwrap().is_some(),
            "(e): MapLeaf 3 stays resident"
        );
        let frame = frame_of(&pool, mapleaf(3)).unwrap();
        assert_eq!(
            pool.frame_info(frame).unwrap().pins,
            0,
            "(e): the pin taken under the lock was given back"
        );
        drop(pin(&pool, mapleaf(3), &Hold::nothing()).unwrap());
        assert_eq!(pool.poison().class(), None, "(e)");
    }
}

/// `leaf_past_cover_unmapped` (card A-4a; verdict A-3c's SW-C06, A-3c-F6:
/// `leaf_parent` takes `i == cover` as covered). `n` 1, `F` 18, fanout 2,
/// `slot_count` 600, epoch 1. MapLeaf 0 made by `s3_new_page` and written
/// (its LPID page evicted, then `MapLeaf(0)`, so that it has a home): the
/// fresh map's root is one level-1 MapInner covering MapLeafs 0 and 1. A
/// pin of MapLeaf 2, one past the root's cover, is `Unmapped`, and nothing
/// is marked: the map does not cover it, and no path through slot 0 loads
/// MapLeaf 0's home under MapLeaf 2's name. The mutant descends through
/// slot 0 and loads MapLeaf 0's home: `Corrupt` from the id check.
#[test]
fn leaf_past_cover_unmapped() {
    assert_eq!(min_f(1), 18);
    let (file, pool) = wb_pool::<StdPrimitives>(18, 2, 600, 1, H_MIN_TEST).unwrap();
    let (x, p) = s3_new_page(&pool, 0xD1).unwrap();
    assert_eq!(x, 1);
    drop(p);
    evict_out(&pool, lpid(x)).unwrap();
    evict_out(&pool, mapleaf(0)).unwrap();
    // MapLeaf 0 has a home: its parent's ref names the slot it was written to.
    let home = pool.latch_leaf_parent(0).unwrap().leaf_ref();
    assert_ne!(home.slot, 0, "MapLeaf 0 has a home");
    assert_eq!(home.epoch, 1);
    assert_eq!(
        home_in_log(&file, 6, 0),
        Some(home.slot),
        "the parent's ref names MapLeaf 0's home"
    );
    assert_eq!(
        pool.map_shape().unwrap(),
        nucleus_store::buf::MapShape {
            root_level: 1,
            inners: 1
        }
    );
    assert_eq!(pool.leaf_parent_id(0).unwrap(), Some(0));
    assert_eq!(pool.leaf_parent_id(1).unwrap(), Some(0));

    // The pins past the cover: MapLeaf 2, and LPID 5, which lies under it.
    for key in [mapleaf(2), lpid(5)] {
        let ctx = format!("{key:?}");
        let (free_before, reads_before) = (pool.stats().unwrap().free, file.reads().len());
        let got = pool.pin_page(key, &Hold::nothing());
        assert!(
            matches!(&got, Ok(PinOutcome::Unmapped)),
            "{ctx}: expected Unmapped, got {got:?}"
        );
        assert_eq!(pool.poison().class(), None, "{ctx}: nothing is marked");
        assert_eq!(pool.frame_of(key).unwrap(), None, "{ctx}: no frame is left");
        assert_eq!(
            pool.stats().unwrap().free,
            free_before,
            "{ctx}: the free list"
        );
        assert_eq!(file.reads().len(), reads_before, "{ctx}: no slot is read");
    }

    // The diagnostic says the same: the map does not cover MapLeaf 2.
    assert_eq!(
        pool.leaf_parent_id(2).unwrap(),
        None,
        "MapLeaf 2 is not covered"
    );

    // Once the map is grown for MapLeaf 2, its pin finds the page.
    s3_make_mapleaf(&pool, 2).unwrap();
    assert_eq!(pool.map_shape().unwrap().root_level, 2);
    // The level-1 MapInner of leaves 2 and 3: index 1.
    assert_eq!(pool.leaf_parent_id(2).unwrap(), Some(1));
    assert!(matches!(
        pool.pin_page(mapleaf(2), &Hold::nothing()).unwrap(),
        PinOutcome::Pinned(_)
    ));
    assert_eq!(pool.poison().class(), None);
}

/// `release_step6_pending_refused` (card A-3c, Work 4, S5; the implementer's
/// review): a slot that is already pending is not made pending again. Image
/// `k−1` never references a slot pending since the previous step 6 (one
/// image `k−2` referenced and `k−1` does not), and taking it would leave it
/// both free, by the old generation's move, and pending, so that `alloc`
/// could hand out a slot an image may still read. `Invalid`, changing
/// nothing. Card A-3c-B (Work 14): the refusal poisons (class
/// `InternalError`, and a later release is `Stopped`), so the accepted
/// release runs on another fresh allocator.
#[test]
fn release_step6_pending_refused() {
    // An allocator with slot 3 free and slot 4 pending.
    let fresh = || {
        SlotAlloc::<StdPrimitives>::new(
            PS,
            600,
            256..258,
            SlotInit::Given {
                free: vec![3],
                pending: vec![4],
            },
            fresh_poison(),
        )
        .unwrap()
    };
    // The refused release, on its own allocator.
    let alloc = fresh();
    let before = alloc.stats().unwrap();
    assert!(is_invalid(&alloc.release_step6(&[5, 4])));
    assert_eq!(alloc.stats().unwrap(), before);
    assert_eq!(alloc.state(4).unwrap(), SlotUse::Pending);
    assert_eq!(alloc.state(5).unwrap(), SlotUse::Used);
    assert_eq!(
        alloc.supersede(Ref::NULL, 1).unwrap_err().sqlstate(),
        INVARIANT
    );
    assert_stopped(
        "release_step6(&[5]) after the refusal",
        &alloc.release_step6(&[5]),
        INVARIANT,
    )
    .unwrap();
    assert_eq!(alloc.stats().unwrap(), before);
    // The next release frees slot 4 once: free, and no longer pending.
    let alloc = fresh();
    alloc.release_step6(&[5]).unwrap();
    assert_eq!(alloc.state(4).unwrap(), SlotUse::Free);
    assert_eq!(alloc.state(5).unwrap(), SlotUse::Pending);
    assert_eq!(
        alloc.stats().unwrap(),
        SlotStats {
            slot_count: 600,
            free: 2,
            pending: 1,
            growths: 0,
        }
    );
}

// ------------------------------------------------------------------ the map

/// `cmap_growth` (card A-3c, Work 14.1; S-STORE §4.1 "Growth"): fanout 2; the
/// root's level, the node count (the test's own count of distinct
/// positions), each grown leaf's level-1 MapInner and its stable id. Mutant
/// WB-GROW-INDEX-FROM-ROOT.
#[test]
fn cmap_growth() {
    assert_eq!(min_f(1), 18);
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 2, 600, 1, H_MIN_TEST).unwrap();
    assert_eq!(
        pool.map_shape().unwrap(),
        nucleus_store::buf::MapShape {
            root_level: 1,
            inners: 1
        }
    );
    let leaves = [5u64, 0, 13, 2, 40, 7, 63, 64, 1, 100];
    let mut grown: BTreeSet<u64> = BTreeSet::new();
    let mut parents: BTreeMap<u64, Option<u32>> = BTreeMap::new();
    for &x in &leaves {
        for pair in 0..2 {
            let before = pool.map_shape().unwrap();
            {
                let g = pool.gate_shared().unwrap();
                pool.grow_map(x, &g).unwrap();
            }
            grown.insert(x);
            let shape = pool.map_shape().unwrap();
            // The smallest L ≥ 1 with every grown leaf below 2^L.
            let root_level = (1u32..)
                .map(|l| u8::try_from(l).unwrap_or(u8::MAX))
                .find(|l| grown.iter().all(|&v| v < 2u64.pow(u32::from(*l))))
                .unwrap();
            assert_eq!(shape.root_level, root_level, "root level after {x}");
            let mut positions: BTreeSet<(u8, u64)> = BTreeSet::new();
            for l in 1..=root_level {
                positions.insert((l, 0));
            }
            for &v in &grown {
                for l in 1..root_level {
                    positions.insert((l, v >> l));
                }
            }
            assert_eq!(
                u64::from(shape.inners),
                positions.len() as u64,
                "inners after {x}: {positions:?}"
            );
            let id = pool.leaf_parent_id(x).unwrap();
            match parents.get(&x) {
                None => {
                    parents.insert(x, id);
                }
                Some(prev) => assert_eq!(&id, prev, "leaf {x}'s parent moved"),
            }
            if pair == 1 {
                // The second call of the pair changes nothing.
                assert_eq!(shape, before, "the second grow_map({x}) changed the map");
            }
        }
    }
    for (&x, id) in &parents {
        let g = pool.gate_shared().unwrap();
        let _ = g;
        let lp = pool.latch_leaf_parent(x).unwrap();
        assert_eq!((lp.level(), lp.index()), (1, x >> 1), "leaf {x}'s parent");
        drop(lp);
        assert_eq!(pool.leaf_parent_id(x).unwrap(), *id);
    }
}

/// `entry_roundtrip` (card A-3c, Work 14.1): eleven pages written and their
/// MapLeafs, every frame gone, each page loaded again through its entry; the
/// first pin under a MapLeaf reads the MapLeaf's home before the page's.
/// (Card A-3c-C, Work 10: card A-3c's twelve pages and four MapLeafs filled
/// 16 of the pool's 18 frames; its 3 last frames are now the epoch-copy
/// reserve's, 15 are ordinary, and the highest page went. LPIDs 1, 4 and 8,
/// the first under their MapLeafs, keep their roles.)
#[test]
fn entry_roundtrip() {
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    for x in 1..=11u64 {
        let (_x, p) = s3_new_page(&pool, x as u8).unwrap();
        drop(p);
    }
    for x in 1..=11u64 {
        evict_out(&pool, lpid(x)).unwrap();
    }
    for i in 0..=2u64 {
        evict_out(&pool, mapleaf(i)).unwrap();
    }
    for x in 1..=11u64 {
        assert_eq!(pool.frame_of(lpid(x)).unwrap(), None);
    }
    for i in 0..=2u64 {
        assert_eq!(pool.frame_of(mapleaf(i)).unwrap(), None);
    }
    for x in 1..=11u64 {
        let reads_before = file.reads().len();
        let m = pin_read(&pool, lpid(x)).unwrap();
        assert_eq!(m, x as u8, "LPID {x}'s marker");
        // MapLeaf i maps LPIDs [i·4, (i+1)·4); LPID 0 is null, so the first
        // page under MapLeaf 0 is LPID 1.
        if x == 1 || x % 4 == 0 {
            // The first pin under MapLeaf x / 4: two reads, the MapLeaf's
            // home, then the page's.
            let reads = file.reads();
            let mine: Vec<u64> = reads.iter().skip(reads_before).map(|r| r.0).collect();
            assert_eq!(mine.len(), 2, "reads for LPID {x}");
            let mleaf = home_in_log(&file, 6, x / 4).unwrap();
            let page = home_in_log(&file, 3, x).unwrap();
            assert_eq!(mine, vec![mleaf * u64::from(PS), page * u64::from(PS)]);
        }
        assert_eq!(
            pool.entry_of(x).unwrap().slot,
            home_in_log(&file, 3, x).unwrap(),
            "LPID {x}'s entry"
        );
    }
}

// ------------------------------------------------------------- the eviction

/// One record of a dirty eviction's steps, taken by the recording hook of
/// `evict_steps` at `EvictWrite` and `EvictEntrySet`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Step {
    point: HookPoint,
    entry: Ref,
    frame: Option<nucleus_store::buf::FrameId>,
    page: MapPinInfo,
    mapleaf: MapPinInfo,
    prev: Option<SlotUse>,
    writes: u64,
}

/// The recording hook of `evict_steps` for `Lpid(1)`: at `EvictWrite` and
/// `EvictEntrySet` it records the entry, the frame, §4.1's pins of the page
/// and of its MapLeaf, the use of the previous home and the write count.
/// Each call takes nothing the firing thread holds: it holds `x`'s latch and
/// the gate, not MapLeaf 0's latch.
fn step_hook(
    pool: &'static Pool<WbFile, StdPrimitives>,
    records: Arc<Mutex<Vec<Step>>>,
    prev: Arc<Mutex<Option<u64>>>,
) -> nucleus_store::buf::Hook {
    Arc::new(move |point, key, frame| {
        if !matches!(point, HookPoint::EvictWrite | HookPoint::EvictEntrySet) || key != lpid(1) {
            return;
        }
        let entry = pool.entry_of(1).unwrap_or(Ref::NULL);
        let held = pool.frame_of(lpid(1)).unwrap_or(None);
        let page = pool.map_pin_info(frame).unwrap_or(MapPinInfo {
            dirty_pins: 0,
            holds_dirty_pin: false,
        });
        let mapleaf = pool
            .frame_of(mapleaf(0))
            .ok()
            .flatten()
            .and_then(|f0| pool.map_pin_info(f0).ok())
            .unwrap_or(MapPinInfo {
                dirty_pins: 0,
                holds_dirty_pin: false,
            });
        let prev_use = lock(&prev).and_then(|h| pool.slot_use(h).ok());
        let writes = pool.wb_writes().unwrap_or(u64::MAX);
        lock(&records).push(Step {
            point,
            entry,
            frame: held,
            page,
            mapleaf,
            prev: prev_use,
            writes,
        });
    })
}

/// The two records of one dirty eviction of `Lpid(1)` in `evict_steps`.
fn two_steps(records: &Mutex<Vec<Step>>) -> (Step, Step) {
    let got = lock(records);
    assert_eq!(
        got.len(),
        2,
        "one EvictWrite and one EvictEntrySet: {got:?}"
    );
    let (first, second) = (got[0].clone(), got[1].clone());
    assert_eq!(first.point, HookPoint::EvictWrite);
    assert_eq!(second.point, HookPoint::EvictEntrySet);
    (first, second)
}

/// `evict_steps` (a recording hook, no pause; card A-3c, Work 14.1). `n` 1,
/// `F` 18, fanout 4. Page `x` = LPID 1 under MapLeaf 0. Round 1 (never
/// written), round 2 (the first home superseded at `e`), round 3 (after a
/// flip, the home of the previous epoch stays), and the error case of a
/// failed write. Mutants WB-SUPERSEDE-NEVER, WB-ENTRY-BEFORE-WRITE.
#[test]
fn evict_steps() {
    assert_eq!(min_f(1), 18);
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let pool: &'static Pool<WbFile, StdPrimitives> = Box::leak(Box::new(pool));
    let records = Arc::new(Mutex::new(Vec::new()));
    let prev = Arc::new(Mutex::new(None));
    pool.set_hook(Some(step_hook(
        pool,
        Arc::clone(&records),
        Arc::clone(&prev),
    )));

    // Round 1: never written.
    let (x, p) = s3_new_page(pool, 0xA1).unwrap();
    assert_eq!(x, 1);
    let fx = p.frame();
    drop(p);
    evict_out(pool, lpid(1)).unwrap();
    let (first, second) = two_steps(&records);
    assert_eq!(first.entry, Ref::NULL);
    assert_eq!(first.frame, Some(fx));
    assert_eq!(
        first.page,
        MapPinInfo {
            dirty_pins: 0,
            holds_dirty_pin: true
        }
    );
    assert_eq!(
        first.mapleaf,
        MapPinInfo {
            dirty_pins: 1,
            holds_dirty_pin: false
        }
    );
    assert_eq!((first.prev, first.writes), (None, 0));
    let h1 = home_in_log(&file, 3, 1).unwrap();
    assert_eq!((second.entry.slot, second.entry.epoch), (h1, 1));
    assert_eq!(second.frame, Some(fx));
    assert_eq!(
        (second.page.holds_dirty_pin, second.mapleaf.dirty_pins),
        (false, 0)
    );
    assert_eq!((second.prev, second.writes), (None, 1));
    assert_eq!(pool.frame_of(lpid(1)).unwrap(), None);

    // Round 2: written at h1, touched, evicted again: h1 is freed at once.
    lock(&records).clear();
    *lock(&prev) = Some(h1);
    {
        let p = pin(pool, lpid(1), &Hold::nothing()).unwrap();
        s3_touch(pool, &p, 0xA2).unwrap();
    }
    evict_out(pool, lpid(1)).unwrap();
    let (first, second) = two_steps(&records);
    assert_eq!((first.entry.slot, first.entry.epoch), (h1, 1));
    assert_eq!(first.prev, Some(SlotUse::Used));
    assert_eq!(first.writes, 1);
    let h2 = second.entry.slot;
    assert_ne!(h2, h1);
    assert_eq!(second.entry.epoch, 1);
    assert_eq!(second.prev, Some(SlotUse::Free), "h1's epoch is e");
    assert_eq!(second.writes, 2);
    assert_eq!(pool.slot_use(h1).unwrap(), SlotUse::Free);

    // Round 3: MapLeaf 0 written, a flip, then x again: h2 keeps epoch 1.
    lock(&records).clear();
    *lock(&prev) = Some(h2);
    evict_out(pool, mapleaf(0)).unwrap();
    assert_eq!(s1_flip(pool).unwrap(), 2);
    // Card A-3c-C-C, Work 8: x's eviction sets its entry in MapLeaf 0, clean
    // at content epoch `e − 1`; since card A-7a that entry set goes through
    // `Pool::write_guard`, which copies the MapLeaf where §5.6 says so. The
    // pre-touch stays, so that the copy is made before the eviction under
    // test.
    s3_touch_leaves(pool, &[0]).unwrap();
    {
        let p = pin(pool, lpid(1), &Hold::nothing()).unwrap();
        s3_touch(pool, &p, 0xA3).unwrap();
    }
    evict_out(pool, lpid(1)).unwrap();
    let (_, second) = two_steps(&records);
    assert_eq!(second.entry.epoch, 2);
    assert_eq!(second.prev, Some(SlotUse::Used), "epoch 1 < 2");
    // Three writes of x and one of MapLeaf 0.
    assert_eq!(second.writes, 4);
    assert_eq!(pool.slot_use(h2).unwrap(), SlotUse::Used);
    assert_eq!(pin_read(pool, lpid(1)).unwrap(), 0xA3);

    // The error case, on a fresh fixture: the write fails at the slot the
    // oracle predicts; nothing else changes. Card A-3c-B (Work 14): a dirty
    // eviction's write error is fail-stop (§4.5), class `IoError`, so the
    // eviction is not retried on this pool: with the fault cleared it answers
    // `Stopped(IoError)`, and `entry_of`, which pins, is not called after the
    // failure.
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let oracle = wb_support::oracle::WbOracle::new(PS, 600, 1);
    let (x, p) = s3_new_page(&pool, 0xB1).unwrap();
    assert_eq!(x, 1);
    let fx = p.frame();
    let entry_before = pool.entry_of(1).unwrap();
    assert_eq!(entry_before, Ref::NULL);
    drop(p);
    let at = oracle.predict_alloc() * u64::from(PS);
    assert_eq!(at, 3 * u64::from(PS));
    file.fail_write_at(Some(at));
    let failed = evict(&pool, lpid(1));
    assert!(matches!(&failed, Err(StoreError::Env(_))));
    assert_class(
        "a dirty eviction's failed write",
        &failed,
        Sqlstate::IoError,
    )
    .unwrap();
    assert_eq!(pool.poison().class(), Some(Sqlstate::IoError));
    assert_eq!(pool.frame_of(lpid(1)).unwrap(), Some(fx));
    assert_eq!(
        pool.map_pin_info(fx).unwrap(),
        MapPinInfo {
            dirty_pins: 0,
            holds_dirty_pin: true
        }
    );
    assert_eq!(pool.wb_writes().unwrap(), 0);
    assert!(file.writes().is_empty());
    file.fail_write_at(None);
    let again = evict(&pool, lpid(1));
    assert_stopped("evict after the failed write", &again, Sqlstate::IoError).unwrap();
    assert_eq!(pool.frame_of(lpid(1)).unwrap(), Some(fx));
    assert!(file.writes().is_empty());
}

/// The body of `mapleaf_two_step` and its variant (card A-3c, Work 14.1):
/// MapLeaf 0 with page `x` written, dirty and unpinned; a recording hook at
/// `EvictEntrySet` for `MapLeaf(0)`; with `keep_pin`, the hook also takes a
/// `pin_resident` on the MapLeaf and keeps it. Mutants
/// WB-MAPLEAF-UNPINNED-GAP, MAP-DROP-BEFORE-REF.
fn two_step_body(keep_pin: bool) -> Result<(), StoreError> {
    let (file, pool) =
        wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).map_err(StoreError::Invalid)?;
    let pool: &'static Pool<WbFile, StdPrimitives> = Box::leak(Box::new(pool));
    let (x, p) = s3_new_page(pool, 0xC1)?;
    assert_eq!(x, 1);
    drop(p);
    evict_out(pool, lpid(x))?;
    let f_m = frame_of(pool, mapleaf(0))?;
    type Record = (
        Option<nucleus_store::buf::FrameId>,
        Option<nucleus_store::buf::FrameId>,
        Ref,
    );
    let records = Arc::new(Mutex::new(Vec::<Record>::new()));
    let kept: Arc<Mutex<Option<Pin<'static, WbFile, StdPrimitives>>>> = Arc::new(Mutex::new(None));
    {
        let records = Arc::clone(&records);
        let kept = Arc::clone(&kept);
        pool.set_hook(Some(Arc::new(move |point, key, _| {
            if point != HookPoint::EvictEntrySet || key != mapleaf(0) {
                return;
            }
            // A granted guard is dropped at once.
            let try_victim = match pool.try_victim(f_m) {
                Ok(Some(v)) => {
                    let f = v.frame();
                    drop(v);
                    Some(f)
                }
                _ => None,
            };
            let frame = pool.frame_of(mapleaf(0)).unwrap_or(None);
            let home = pool
                .latch_leaf_parent(0)
                .map(|lp| lp.leaf_ref())
                .unwrap_or(Ref::NULL);
            lock(&records).push((try_victim, frame, home));
            if keep_pin && let Ok(Some(p)) = pool.pin_resident(mapleaf(0)) {
                *lock(&kept) = Some(p);
            }
        })));
    }
    let out = evict(pool, mapleaf(0))?;
    let home = home_in_log(&file, 6, 0)
        .ok_or_else(|| StoreError::Invalid("MapLeaf 0 was not written".to_string()))?;
    let got = lock(&records).clone();
    assert_eq!(got.len(), 1, "one EvictEntrySet for MapLeaf 0: {got:?}");
    assert_eq!(
        (got[0].0, got[0].1),
        (None, Some(f_m)),
        "try_victim, frame_of"
    );
    assert_eq!(
        (got[0].2.slot, got[0].2.epoch),
        (home, 1),
        "the parent's ref"
    );
    if keep_pin {
        assert!(matches!(out, EvictOutcome::Kept), "{out:?}");
        let reads_before = file.reads().len();
        let p = lock(&kept).take();
        assert!(p.is_some(), "the hook kept a pin");
        drop(p);
        let frame = frame_of(pool, mapleaf(0))?;
        let info = pool.frame_info(frame)?;
        assert_eq!(
            (info.state, info.pins),
            (nucleus_store::buf::FrameState::Resident, 0)
        );
        assert_eq!(file.reads().len(), reads_before, "no read in between");
        // Clean: it leaves with no write.
        let writes = file.writes().len();
        evict_out(pool, mapleaf(0))?;
        assert_eq!(file.writes().len(), writes);
    } else {
        assert!(matches!(out, EvictOutcome::Obtained(_)), "{out:?}");
    }
    assert_eq!(pool.frame_of(mapleaf(0))?, None);
    // MapLeaf 0 from its home, then x from its entry.
    let reads_before = file.reads().len();
    assert_eq!(pin_read(pool, lpid(1))?, 0xC1);
    let x_home = home_in_log(&file, 3, 1)
        .ok_or_else(|| StoreError::Invalid("x was not written".to_string()))?;
    let mine: Vec<u64> = file
        .reads()
        .iter()
        .skip(reads_before)
        .map(|r| r.0)
        .collect();
    assert_eq!(mine, vec![home * u64::from(PS), x_home * u64::from(PS)]);
    Ok(())
}

/// `mapleaf_two_step` (card A-3c, Work 14.1; S-STORE §4.1's two-step write).
#[test]
fn mapleaf_two_step() {
    assert_eq!(min_f(1), 18);
    two_step_body(false).unwrap();
    two_step_body(true).unwrap();
}

/// `mapleaf_pinned_under_latch` (card A-3c, Work 7's E6; S-STORE §4.1's
/// two-step write: "keeping the frame pinned and in the page table; it then
/// releases the page's latch"; verdict A-3c, A-3c-F6's SW-E13). MapLeaf 0
/// with page `x` written, dirty and unpinned, evicted with a recording hook
/// at the first `TableLocking` after its `EvictWrite`: E6's pin of the
/// frame, the table hold after the write (a MapLeaf ends no §4.1 pin at its
/// `mark_written`). There the victim's latch is still held, so
/// `try_victim(f_M)` is `None`. With the latch released before the pin, the
/// clean, unpinned, unlatched frame is a victim there: another evictor could
/// take it while its parent's ref still names the old home, and E6 would
/// pin a frame that is no longer the MapLeaf's.
#[test]
fn mapleaf_pinned_under_latch() {
    assert_eq!(min_f(1), 18);
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let pool: &'static Pool<WbFile, StdPrimitives> = Box::leak(Box::new(pool));
    let (x, p) = s3_new_page(pool, 0xC5).unwrap();
    assert_eq!(x, 1);
    drop(p);
    evict_out(pool, lpid(x)).unwrap();
    let f_m = frame_of(pool, mapleaf(0)).unwrap();
    // `None`: not yet armed; `Some(false)`: armed by MapLeaf 0's
    // `EvictWrite`; `Some(true)`: the first `TableLocking` since was taken.
    let armed = Arc::new(Mutex::new(None::<bool>));
    let records = Arc::new(Mutex::new(Vec::<Option<nucleus_store::buf::FrameId>>::new()));
    {
        let armed = Arc::clone(&armed);
        let records = Arc::clone(&records);
        pool.set_hook(Some(Arc::new(move |point, key, _| {
            if point == HookPoint::EvictWrite && key == mapleaf(0) {
                *lock(&armed) = Some(false);
                return;
            }
            if point != HookPoint::TableLocking {
                return;
            }
            {
                let mut a = lock(&armed);
                if *a != Some(false) {
                    return;
                }
                // Disarmed before `try_victim`, whose own table hold fires
                // this point again.
                *a = Some(true);
            }
            // A granted guard is dropped at once.
            let got = match pool.try_victim(f_m) {
                Ok(Some(v)) => {
                    let f = v.frame();
                    drop(v);
                    Some(f)
                }
                _ => None,
            };
            lock(&records).push(got);
        })));
    }
    let out = evict(pool, mapleaf(0)).unwrap();
    pool.set_hook(None);
    assert_eq!(*lock(&armed), Some(true), "the hook was reached");
    assert_eq!(
        lock(&records).clone(),
        vec![None],
        "try_victim at E6's pin: the latch is still held"
    );
    assert!(matches!(out, EvictOutcome::Obtained(_)), "{out:?}");
    assert_eq!(pool.frame_of(mapleaf(0)).unwrap(), None);
    assert_eq!(pin_read(pool, lpid(1)).unwrap(), 0xC5);
}

/// `mappin_residency` (card A-3c, Work 14.1; S-STORE §4.1 "Residency"): a
/// MapLeaf stays pinned while any page it maps is dirty. Mutant
/// WB-MAPPIN-NOT-TAKEN.
#[test]
fn mappin_residency() {
    assert_eq!(min_f(1), 18);
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let (x, p) = s3_new_page(&pool, 0x51).unwrap();
    drop(p);
    let f0 = frame_of(&pool, mapleaf(0)).unwrap();
    assert!(matches!(
        pool.evict_frame(f0, &Hold::nothing()).unwrap(),
        EvictOutcome::NotVictim
    ));
    assert_eq!(pool.map_pin_info(f0).unwrap().dirty_pins, 1);
    assert!(matches!(
        evict(&pool, lpid(x)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    assert_eq!(pool.map_pin_info(f0).unwrap().dirty_pins, 0);
    assert!(matches!(
        evict(&pool, mapleaf(0)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    // Two dirty pages under one MapLeaf.
    let (y, p) = s3_new_page(&pool, 0x52).unwrap();
    drop(p);
    let (z, p) = s3_new_page(&pool, 0x53).unwrap();
    drop(p);
    let f0 = frame_of(&pool, mapleaf(0)).unwrap();
    assert_eq!(pool.map_pin_info(f0).unwrap().dirty_pins, 2);
    evict_out(&pool, lpid(y)).unwrap();
    assert_eq!(pool.map_pin_info(f0).unwrap().dirty_pins, 1);
    assert!(matches!(
        pool.evict_frame(f0, &Hold::nothing()).unwrap(),
        EvictOutcome::NotVictim
    ));
    evict_out(&pool, lpid(z)).unwrap();
    assert_eq!(pool.map_pin_info(f0).unwrap().dirty_pins, 0);
    assert!(matches!(
        evict(&pool, mapleaf(0)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
}

/// `dirty_needs_resident_mapleaf`'s fixture (card A-3c, Work 6.2): page `x` =
/// LPID 1 written and clean again, MapLeaf 0 evicted.
fn cold_mapleaf_fixture() -> Result<
    (
        Pool<WbFile, StdPrimitives>,
        u64,
        nucleus_store::buf::FrameId,
    ),
    StoreError,
> {
    let (_file, pool) =
        wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).map_err(StoreError::Invalid)?;
    let (x, p) = s3_new_page(&pool, 0x11)?;
    assert_eq!(x, 1);
    drop(p);
    evict_out(&pool, lpid(x))?;
    // x again, clean; MapLeaf 0 evicted.
    let p = pin(&pool, lpid(x), &Hold::nothing())?;
    let fx = p.frame();
    drop(p);
    evict_out(&pool, mapleaf(0))?;
    assert_eq!(pool.frame_of(mapleaf(0))?, None);
    Ok((pool, x, fx))
}

/// `dirty_needs_resident_mapleaf` (card A-3c, Work 6.2): a clean page whose
/// MapLeaf is not resident is not dirtied, and a creation under a cold
/// MapLeaf changes nothing. Mutant WB-DIRTY-COLD-IGNORED. Card A-3c-B (Work
/// 14): each refusal is a poisoning XX000, so the two cases run on two fresh
/// fixtures, each followed by a `pin_page` that answers `Stopped`.
#[test]
fn dirty_needs_resident_mapleaf() {
    assert_eq!(min_f(1), 18);
    // The `mark_dirty` case.
    {
        let (pool, x, fx) = cold_mapleaf_fixture().unwrap();
        let p = pin(&pool, lpid(x), &Hold::nothing()).unwrap();
        {
            let mut g = p.latch_exclusive().unwrap();
            assert!(!g.is_dirty());
            let refused = g.mark_dirty(1);
            assert!(is_invalid(&refused));
            assert_eq!(
                refused.as_ref().err().map(|e| e.sqlstate()),
                Some(INVARIANT)
            );
            assert!(!g.is_dirty(), "the page stays clean");
        }
        drop(p);
        assert_eq!(
            pool.map_pin_info(fx).unwrap(),
            MapPinInfo {
                dirty_pins: 0,
                holds_dirty_pin: false
            }
        );
        assert_eq!(pool.poison().class(), Some(INVARIANT));
        let later = pool.pin_page(lpid(x), &Hold::nothing()).map(|_| ());
        assert_stopped("pin_page after the refused mark_dirty", &later, INVARIANT).unwrap();
    }
    // LPID 9 lies under MapLeaf 2, which was never made.
    {
        let (pool, x, _fx) = cold_mapleaf_fixture().unwrap();
        assert_eq!(x, 1);
        let free_before = pool.stats().unwrap().free;
        let res = pool.reserve().unwrap();
        let refused = pool.create(res, lpid(9), Kind::Leaf, 1);
        assert!(is_invalid(&refused));
        assert_eq!(
            refused.as_ref().err().map(|e| e.sqlstate()),
            Some(INVARIANT)
        );
        assert_eq!(pool.stats().unwrap().free, free_before);
        assert_eq!(pool.frame_of(lpid(9)).unwrap(), None);
        assert_eq!(pool.poison().class(), Some(INVARIANT));
        let later = pool.pin_page(lpid(9), &Hold::nothing()).map(|_| ());
        assert_stopped("pin_page after the refused create", &later, INVARIANT).unwrap();
    }
}

/// `touch_check_table`'s fixture (card A-3c, Work 6.4): `n` 1, `F` 18, fanout
/// 4, `slot_count` 600, epoch 1. LPIDs 1..5: x = 1 under MapLeaf 0, y = 5
/// under MapLeaf 1. Every page written, so both MapLeafs are dirty at
/// content epoch 1; LPIDs 2, 3 and 4 freed before the flip, so that (c)'s
/// page lies under MapLeaf 0; then MapLeaf 0 written, which leaves MapLeaf 1
/// dirty; then the flip, which answers the new epoch. Card A-3c-B (Work
/// 14): one fixture per case, since the refused case poisons the pool.
fn touch_fixture() -> Result<(Pool<WbFile, StdPrimitives>, u64, u64), StoreError> {
    assert_eq!(min_f(1), 18);
    let (_file, pool) =
        wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).map_err(StoreError::Invalid)?;
    let mut pages = Vec::new();
    for m in 0x21..=0x25u8 {
        let (v, p) = s3_new_page(&pool, m)?;
        pages.push(v);
        drop(p);
    }
    assert_eq!(pages, vec![1, 2, 3, 4, 5]);
    for &v in &pages {
        evict_out(&pool, lpid(v))?;
    }
    for v in [2u64, 3, 4] {
        s3_free(&pool, v, 4)?;
    }
    evict_out(&pool, mapleaf(0))?;
    assert_eq!(s1_flip(&pool)?, 2);
    Ok((pool, 1, 5))
}

/// `touch_check_table` (card A-3c, Work 6.4; its refusals replaced at card
/// A-7a by what §5.6 makes the same calls do), each case after `s1_flip`,
/// on its own fixture:
/// (a) a clean MapLeaf at the old epoch, whose content the map phase has not
/// taken: the eviction under it goes on, and the entry set's `write_guard`
/// copies the MapLeaf first (card A-3c-C-C, Work 3 and Work 8: §5.6 copies a
/// MapLeaf "whether or not its frame is dirty", which ended S1's A-3c
/// clause); (a′) after `s3_touch_leaves(&[0])` made the copy, the eviction
/// goes on and the store's `write_guard` makes no second copy (card A-7a,
/// Notes Q3); (b) a dirty one is copied too, and the eviction goes on; (c)
/// once mutated, it goes on with no copy. Where the touch check refused the
/// eviction and poisoned the pool (XX000), the same call now succeeds and
/// the store stays unmarked. (a′) then (c) run on one fixture.
///
/// Mutant WRITE-GUARD-SKIP-MAP (`set_entry_locked`'s call replaced by the
/// mark alone, the Base's line, which copies nothing: (a) and (b) fail at
/// `reserve_find`); through `write_guard`'s W2: TAKEN-NEVER,
/// TOUCH-CHECK-DIRTY-ONLY, COPY-SKIPPED; WG-NO-MARK ((a), (b)).
#[test]
fn touch_check_table() {
    // (b) y touched under the dirty MapLeaf 1: the eviction goes on, and
    // its entry set copied MapLeaf 1's content epoch 1 first (the copy the
    // touch check used to refuse for); MapLeaf 1 is then dirty at content
    // epoch 2, and y's entry names the home the eviction wrote.
    {
        let (pool, _x, y) = touch_fixture().unwrap();
        {
            let p = pin(&pool, lpid(y), &Hold::nothing()).unwrap();
            s3_touch(&pool, &p, 0x23).unwrap();
            let g = p.latch_shared().unwrap();
            assert!(g.is_dirty(), "y is dirty once touched");
            assert_eq!(g.content_epoch(), 2);
        }
        let entry_before = pool.entry_of(y).unwrap();
        assert_ne!(entry_before.slot, 0);
        assert!(
            matches!(evict(&pool, lpid(y)).unwrap(), EvictOutcome::Obtained(_)),
            "the eviction under the dirty MapLeaf goes on"
        );
        assert_eq!(pool.poison().class(), None, "the store is unmarked");
        let i = pool
            .reserve_find(ImageKey::map(0, 1))
            .unwrap()
            .expect("(b): MapLeaf 1's epoch copy, which the eviction made");
        assert_eq!(
            pool.reserve_slot(i).unwrap(),
            nucleus_store::buf::ReserveSlotInfo::Copy {
                key: ImageKey::map(0, 1),
                content_epoch: 1,
                seq: 0,
            },
            "(b): the copy of a dirty MapLeaf at content epoch 1"
        );
        {
            let p = pin(&pool, mapleaf(1), &Hold::nothing()).unwrap();
            let g = p.latch_exclusive().unwrap();
            assert!(g.is_dirty(), "(b): MapLeaf 1 is dirty");
            assert_eq!(g.content_epoch(), 2, "(b): at content epoch 2");
        }
        assert_eq!(
            pool.frame_of(lpid(y)).unwrap(),
            None,
            "(b): y's frame left the table"
        );
        let home = pool.entry_of(y).unwrap();
        assert_ne!(home.slot, entry_before.slot, "(b): a new home");
        assert_eq!(home.epoch, 2, "(b): the epoch the eviction wrote at");
        assert_eq!(
            pin_read(&pool, lpid(y)).unwrap(),
            0x23,
            "(b): y reads back through its new home"
        );
        assert_eq!(pool.poison().class(), None, "(b): the store is unmarked");
    }
    // (a) x touched under MapLeaf 0, clean at content epoch 1: the eviction
    // goes on, and its entry set copied MapLeaf 0 first, its frame clean
    // (§5.6: "whether or not its frame is dirty"); MapLeaf 0 is then dirty
    // at content epoch 2.
    {
        let (pool, x, _y) = touch_fixture().unwrap();
        {
            let p = pin(&pool, lpid(x), &Hold::nothing()).unwrap();
            s3_touch(&pool, &p, 0x24).unwrap();
        }
        assert!(
            matches!(evict(&pool, lpid(x)).unwrap(), EvictOutcome::Obtained(_)),
            "the eviction under the clean MapLeaf goes on"
        );
        assert_eq!(pool.poison().class(), None, "(a): the store is unmarked");
        let i = pool
            .reserve_find(ImageKey::map(0, 0))
            .unwrap()
            .expect("(a): MapLeaf 0's epoch copy, which the eviction made");
        assert_eq!(
            pool.reserve_slot(i).unwrap(),
            nucleus_store::buf::ReserveSlotInfo::Copy {
                key: ImageKey::map(0, 0),
                content_epoch: 1,
                seq: 0,
            },
            "(a): the copy of a clean MapLeaf at content epoch 1"
        );
        {
            let p = pin(&pool, mapleaf(0), &Hold::nothing()).unwrap();
            let g = p.latch_exclusive().unwrap();
            assert!(g.is_dirty(), "(a): MapLeaf 0 is dirty");
            assert_eq!(g.content_epoch(), 2, "(a): at content epoch 2");
        }
        assert_eq!(
            pool.frame_of(lpid(x)).unwrap(),
            None,
            "(a): x's frame left the table"
        );
        assert_eq!(pin_read(&pool, lpid(x)).unwrap(), 0x24, "(a): x reads back");
        assert_eq!(pool.poison().class(), None, "(a): the store is unmarked");
    }
    // (a′) MapLeaf 0 pre-touched after the flip, its copy made: x touched and
    // evicted under it goes on, the store's `write_guard` on the pre-touched
    // MapLeaf 0 makes no second copy, and MapLeaf 0 is then dirty at content
    // epoch 2. Then (c) z under MapLeaf 0 (the freed LPID 2, the lowest
    // free): touched and evicted.
    {
        let (pool, x, _y) = touch_fixture().unwrap();
        s3_touch_leaves(&pool, &[0]).unwrap();
        let copies = pool.reserve_info().unwrap().copies;
        assert_eq!(copies, 1, "(a′): the pre-touch made MapLeaf 0's copy");
        {
            let p = pin(&pool, lpid(x), &Hold::nothing()).unwrap();
            s3_touch(&pool, &p, 0x24).unwrap();
        }
        assert!(matches!(
            evict(&pool, lpid(x)).unwrap(),
            EvictOutcome::Obtained(_)
        ));
        assert_eq!(
            pool.reserve_info().unwrap().copies,
            copies,
            "(a′): the store's write_guard on the pre-touched MapLeaf 0 made no second copy"
        );
        {
            let p = pin(&pool, mapleaf(0), &Hold::nothing()).unwrap();
            let g = p.latch_exclusive().unwrap();
            assert!(g.is_dirty(), "MapLeaf 0 is dirty");
            assert_eq!(g.content_epoch(), 2, "at content epoch 2");
        }
        let (z, p) = s3_new_page(&pool, 0x26).unwrap();
        assert_eq!(z, 2);
        drop(p);
        {
            let p = pin(&pool, lpid(z), &Hold::nothing()).unwrap();
            s3_touch(&pool, &p, 0x26).unwrap();
        }
        assert!(matches!(
            evict(&pool, lpid(z)).unwrap(),
            EvictOutcome::Obtained(_)
        ));
        assert_eq!(pin_read(&pool, lpid(z)).unwrap(), 0x26);
        assert_eq!(pool.poison().class(), None);
    }
}

/// `map_mutation_after_flip` (card A-3c, Work 3.5, 3.7 and 6.4, against
/// S-STORE 7.23 §5.6 "When it copies": "It never copies a MapInner"; the
/// implementer's review, ESCALATE 3). `n` 1, `F` 18, fanout 4, `slot_count`
/// 600. After an S1 flip a MapInner's ref and children are set with no
/// touch check, though every MapInner made before the flip is dirty at
/// content epoch 1. (a) MapLeaf 0, mutated in the new epoch, is evicted by
/// §4.1's two steps through its parent MapInner (1, 0): `Obtained`, the
/// parent's ref names the new home at epoch 2, and page `x` reloads with
/// its last marker through it. (b) The map grows under the root (2, 0),
/// made before the flip: MapLeaf 9's MapInner (1, 2) is made. A touch check
/// on a MapInner refuses both, (a) after `mark_written`, which left the
/// MapLeaf clean with its parent's ref on the old home.
#[test]
fn map_mutation_after_flip() {
    assert_eq!(min_f(1), 18);
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let (x, p) = s3_new_page(&pool, 0x31).unwrap();
    assert_eq!(x, 1);
    drop(p);
    // MapLeaf 5 needs level 2: the root (2, 0) is made in epoch 1.
    s3_make_mapleaf(&pool, 5).unwrap();
    assert_eq!(pool.map_shape().unwrap().root_level, 2);
    evict_out(&pool, lpid(x)).unwrap();
    evict_out(&pool, mapleaf(0)).unwrap();
    assert_eq!(s1_flip(&pool).unwrap(), 2);
    // Card A-3c-C-C, Work 8: x's entry is set in MapLeaf 0, which §5.6
    // copies at content epoch `e − 1` "whether or not its frame is dirty
    // and whatever slot it was loaded from", unless the map phase has taken
    // it; the pre-touch makes the copy, and MapLeaf 0 is then dirty at
    // content epoch 2.
    s3_touch_leaves(&pool, &[0]).unwrap();
    {
        let p = pin(&pool, lpid(x), &Hold::nothing()).unwrap();
        s3_touch(&pool, &p, 0x32).unwrap();
    }
    assert!(matches!(
        evict(&pool, lpid(x)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    // (a)
    assert!(
        matches!(evict(&pool, mapleaf(0)).unwrap(), EvictOutcome::Obtained(_)),
        "a MapLeaf eviction after the flip"
    );
    assert_eq!(pool.frame_of(mapleaf(0)).unwrap(), None);
    let leaf_ref = pool.latch_leaf_parent(0).unwrap().leaf_ref();
    assert_eq!(leaf_ref.epoch, 2, "the parent's ref names the new home");
    assert_eq!(pin_read(&pool, lpid(x)).unwrap(), 0x32);
    // (b)
    s3_make_mapleaf(&pool, 9).unwrap();
    assert_eq!(pool.leaf_parent_id(9).unwrap(), Some(2));
}

/// `evict_prev_epoch` (card A-3c-C-B, Work 9.9 (a); rewritten, as Work 5a
/// replaces card A-3c's E2 pass-over by §5.2's previous-epoch write:
/// "Dirty victims from the previous epoch"): a dirty page from before the
/// flip is written to a fresh slot at its content epoch `k = e − 1`, its
/// record is appended to the image-record list before the victim's latch is
/// released (the hook at `VictimWritten` sees the register hold the frame and
/// no record yet, and the victim's latch taken), and its entry is then set at
/// `e`, its old home kept. `n` 1, `F` 18, fanout 4, `slot_count` 600. Mutants
/// PREV-EPOCH-NO-RECORD (no record), PREV-EPOCH-NOT-REGISTERED (`in_flight`
/// 0 at the hook), PREV-EPOCH-RECORD-EPOCH-E (the record's epoch is 2).
#[test]
fn evict_prev_epoch() {
    assert_eq!(min_f(1), 18);
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let pool: &'static Pool<WbFile, StdPrimitives> = Box::leak(Box::new(pool));
    let (x, p) = s3_new_page(pool, 0x31).unwrap();
    assert_eq!(x, 1);
    drop(p);
    // The page, then its MapLeaf: each clean, home entry epoch 1.
    evict_out(pool, lpid(x)).unwrap();
    evict_out(pool, mapleaf(0)).unwrap();
    {
        let p = pin(pool, lpid(x), &Hold::nothing()).unwrap();
        s3_touch(pool, &p, 0x32).unwrap();
    }
    let f_x = frame_of(pool, lpid(x)).unwrap();
    let old = pool.entry_of(x).unwrap();
    assert_eq!(old.epoch, 1, "the old home's entry carries epoch 1");
    assert_eq!(s1_flip(pool).unwrap(), 2);
    // Card A-3c-C-C, Work 8: the victim's entry set mutates MapLeaf 0 at
    // content epoch `e − 1`, which needs the epoch copy until the map phase
    // has taken it (§5.6). The copy is no page write, so the oracle, built
    // from the write log below, is unchanged.
    s3_touch_leaves(pool, &[0]).unwrap();
    // The slot the next write takes, as the oracle names it from the writes
    // the fixture made.
    let mut oracle = WbOracle::new(PS, 600, 1);
    for w in file.writes() {
        oracle.wrote(w.kind, w.id, w.offset / u64::from(PS), w.epoch);
    }
    let want = oracle.predict_alloc();
    // The recording hook: what the list and the victim's latch are at
    // `VictimWritten`.
    type Seen = Option<(ImageListInfo, bool)>;
    let seen: Arc<Mutex<Seen>> = Arc::new(Mutex::new(None));
    {
        let seen = Arc::clone(&seen);
        pool.set_hook(Some(Arc::new(move |point, key, _frame| {
            if point == HookPoint::VictimWritten && key == lpid(x) {
                let info = pool.image_list_info().unwrap();
                // `None` while another hold of the same latch stands: the
                // victim is no victim.
                let taken = pool.try_victim(f_x).unwrap().is_some();
                *lock(&seen) = Some((info, taken));
            }
        })));
    }
    let writes_before = file.writes().len();
    assert!(matches!(
        evict(pool, lpid(x)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    // One new write, header epoch 1, at the slot the oracle named.
    let writes = file.writes();
    assert_eq!(
        writes.len(),
        writes_before + 1,
        "the write log's new writes"
    );
    let w = writes.last().unwrap();
    assert_eq!(w.epoch, 1, "the written header's epoch");
    assert_eq!(w.id, x, "the written header's id");
    assert_eq!(w.offset / u64::from(PS), want, "the written slot");
    // The hook saw the register hold the frame, no record, the latch taken.
    let (at_hook, taken) = lock(&seen).expect("VictimWritten fired");
    assert_eq!((at_hook.in_flight, at_hook.records), (1, 0));
    assert!(
        !taken,
        "try_victim took the victim at VictimWritten: its latch is not held"
    );
    assert_eq!(at_hook.image, Some(1));
    // The record, the entry and the register afterwards.
    let record = pool.image_record(ImageKey::Lpid(x)).unwrap();
    let record = record.expect("the page's record is listed");
    assert_eq!((record.slot, record.epoch), (want, 1));
    let bytes = slot_bytes(&file, want).unwrap();
    nucleus_store::page::verify(&bytes, &record, x).expect("the slot's bytes match the record");
    assert_eq!(
        bytes.get(MARK).copied(),
        Some(0x32),
        "the slot holds the page's last marker"
    );
    assert_eq!(pool.entry_of(x).unwrap(), record);
    assert_eq!(pool.image_list_info().unwrap().in_flight, 0);
    assert_eq!(pool.image_list_info().unwrap().records, 1);
    // The old home is kept (its epoch 1 is below `e`), the new one used.
    assert_eq!(pool.slot_use(old.slot).unwrap(), SlotUse::Used);
    assert_ne!(old.slot, want);
    assert_eq!(pin_read(pool, lpid(x)).unwrap(), 0x32);
    assert_eq!(pool.poison().class(), None);
}

/// `pin_hook_kinds` (card A-3c, Work 6.5): §4.1's pins fire `DirtyPinned` and
/// `DirtyUnpinned`, never `Pinned` or `Unpinned`, and an eviction fires no
/// `Pinned`; L3's residency pins, an operation's own, fire `Pinned` and
/// `Unpinned`; a revived freed page's §4.1 pin fires `DirtyPinned` once.
/// Mutants WB-DIRTYPIN-HOOKED, WB-EVICT-PIN-HOOKED; L3's pins taken quiet,
/// and `DirtyPinned` fired twice at a revival (both found in review).
#[test]
fn pin_hook_kinds() {
    assert_eq!(min_f(1), 18);
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let pool: &'static Pool<WbFile, StdPrimitives> = Box::leak(Box::new(pool));
    type Counters = HashMap<PageKey, [u64; 4]>;
    let counts: Arc<Mutex<Counters>> = Arc::new(Mutex::new(HashMap::new()));
    {
        let counts = Arc::clone(&counts);
        pool.set_hook(Some(Arc::new(move |point, key, _| {
            let at = match point {
                HookPoint::Pinned => 0,
                HookPoint::Unpinned => 1,
                HookPoint::DirtyPinned => 2,
                HookPoint::DirtyUnpinned => 3,
                _ => return,
            };
            lock(&counts).entry(key).or_default()[at] += 1;
        })));
    }
    // `exempt` is the one key whose pin the test holds at this step.
    let check = |step: &str, x_dirty: bool, exempt: Option<PageKey>| {
        let counts = lock(&counts).clone();
        for (key, c) in &counts {
            assert_eq!(
                c[0] - c[1],
                u64::from(exempt == Some(*key)),
                "{step}: live operation pins on {key:?}"
            );
        }
        let leaf0 = counts.get(&mapleaf(0)).copied().unwrap_or([0; 4]);
        assert_eq!(
            leaf0[2] - leaf0[3],
            u64::from(x_dirty),
            "{step}: live §4.1 pins on MapLeaf 0"
        );
        for (key, c) in &counts {
            if *key != mapleaf(0) {
                assert_eq!((c[2], c[3]), (0, 0), "{step}: no §4.1 pin on {key:?}");
            }
        }
    };
    let (x, p) = s3_new_page(pool, 0x41).unwrap();
    assert_eq!(x, 1);
    drop(p);
    check("after s3_new_page's pin is dropped", true, None);
    let evictions_pinned: usize;
    {
        let before = lock(&counts).values().map(|c| c[0]).sum::<u64>();
        evict_out(pool, lpid(x)).unwrap();
        evict_out(pool, mapleaf(0)).unwrap();
        let after = lock(&counts).values().map(|c| c[0]).sum::<u64>();
        evictions_pinned = usize::try_from(after - before).unwrap_or(usize::MAX);
    }
    assert_eq!(evictions_pinned, 0, "an eviction fired Pinned");
    check("after both evictions", false, None);
    let p = pin(pool, lpid(x), &Hold::nothing()).unwrap();
    assert_eq!(pin_read(pool, lpid(x)).unwrap(), 0x41);
    check("while pin_page(x)'s pin is held", false, Some(lpid(x)));
    drop(p);
    check("after the pin is dropped", false, None);

    // L3's residency pins are an operation's own (Work 6.5): an allocation
    // L3 serves under MapLeaf 0, which it pins, fires `Pinned` for it once,
    // and the pin's drop `Unpinned`.
    {
        let before = lock(&counts).get(&mapleaf(0)).copied().unwrap_or([0; 4]);
        let g = pool.gate_shared().unwrap();
        let (lpids, pins) = match pool.alloc_lpids(1, &[], &g).unwrap() {
            LpidAlloc::Taken { lpids, pins } => (lpids, pins),
            LpidAlloc::Restart(r) => panic!("the allocation restarted at {}", r.leaf),
        };
        assert_eq!(lpids, vec![2]);
        assert_eq!(
            pins.iter().map(|p| p.key()).collect::<Vec<_>>(),
            vec![mapleaf(0)]
        );
        let during = lock(&counts).get(&mapleaf(0)).copied().unwrap_or([0; 4]);
        assert_eq!(during[0] - before[0], 1, "L3's pin fired Pinned once");
        check(
            "while L3's pin on MapLeaf 0 is held",
            false,
            Some(mapleaf(0)),
        );
        drop(pins);
        drop(g);
        check("after L3's pin is dropped", false, None);
    }

    // A creation that revives a freed page's frame (`create`'s freed
    // branch) takes §4.1's pin once and fires `DirtyPinned` once.
    s3_free(pool, x, 4).unwrap();
    check("after s3_free(x)", false, None);
    let (y, p) = s3_new_page(pool, 0x42).unwrap();
    assert_eq!(y, x, "the lowest free LPID is x again");
    check("while the revived page's pin is held", true, Some(lpid(x)));
    drop(p);
    check("after the revived page's pin is dropped", true, None);
}

/// `s1_records_root` (card A-3c, Work 14.1): S1 records the root and its
/// level and advances the epoch; at `u32::MAX` the epoch refuses to move.
/// Mutants WB-EPOCH-NOT-ADVANCED, WB-ROOT-NOT-RECORDED.
#[test]
fn s1_records_root() {
    assert_eq!(min_f(1), 18);
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 2, 600, 1, H_MIN_TEST).unwrap();
    {
        let g = pool.gate_shared().unwrap();
        pool.grow_map(5, &g).unwrap();
    }
    assert_eq!(pool.map_shape().unwrap().root_level, 3);
    assert_eq!(s1_flip(&pool).unwrap(), 2);
    assert_eq!(
        pool.image_root().unwrap(),
        Some(ImageRoot { image: 1, level: 3 })
    );
    assert_eq!(s1_flip(&pool).unwrap(), 3);
    assert_eq!(
        pool.image_root().unwrap(),
        Some(ImageRoot { image: 2, level: 3 })
    );
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 2, 600, u32::MAX, H_MIN_TEST).unwrap();
    let mut flip = pool.gate_exclusive().unwrap();
    assert!(is_invalid(&flip.advance_epoch()));
    assert_eq!(pool.epoch().unwrap(), u32::MAX);
    // Card A-3c-B (Work 14): the refusal is XX000 and poisons; `epoch`,
    // not checked, still reads `u32::MAX`, and a later acquisition is
    // `Stopped`.
    assert_eq!(pool.poison().class(), Some(INVARIANT));
    assert_eq!(pool.epoch().unwrap(), u32::MAX);
    let later = pool.gate_try_shared().map(|_| ());
    assert_stopped(
        "gate_try_shared after the refused advance_epoch",
        &later,
        INVARIANT,
    )
    .unwrap();
    drop(flip);
}

/// `gate_try_table` (card A-3c, Work 14.1; G1, G2): shared holds are
/// compatible, an exclusive hold is granted at once when nobody holds the
/// gate, and refuses every try while it lives.
#[test]
fn gate_try_table() {
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let exclusive_waits = Arc::new(Mutex::new(0usize));
    {
        let exclusive_waits = Arc::clone(&exclusive_waits);
        pool.set_hook(Some(Arc::new(move |point, _, _| {
            if point == HookPoint::GateExclusiveWaiting {
                *lock(&exclusive_waits) += 1;
            }
        })));
    }
    let a = pool.gate_try_shared().unwrap();
    let b = pool.gate_try_shared().unwrap();
    assert!(a.is_some() && b.is_some(), "shared holds are compatible");
    drop((a, b));
    let flip = pool.gate_exclusive().unwrap();
    assert_eq!(*lock(&exclusive_waits), 0, "granted at once");
    assert!(pool.gate_try_shared().unwrap().is_none());
    drop(flip);
    assert!(pool.gate_try_shared().unwrap().is_some());
}

/// One write-back call on a fresh pool built with `Pool::new` (card A-3c-B,
/// Work 14): `Invalid` of class `InternalError`, which poisons the pool, and
/// a later `gate_try_shared` is `Stopped`.
fn refused_on_fresh(
    what: &str,
    call: impl FnOnce(
        &Pool<WbFile, StdPrimitives>,
        &nucleus_store::buf::GateHold<'_, WbFile, StdPrimitives>,
    ) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let file = Arc::new(WbFile::new().map_err(StoreError::Env)?);
    let pool = Pool::new_below_minimum_for_tests(
        Arc::clone(&file),
        PoolConfig {
            frames: 3,
            page_size: PS,
            callers: 2,
        },
    )?;
    let g = pool.gate_try_shared()?.ok_or_else(|| {
        StoreError::Invalid("a pool built with `Pool::new` has a gate".to_string())
    })?;
    let got = call(&pool, &g);
    assert!(is_invalid(&got), "{what}");
    assert_eq!(
        got.as_ref().err().map(|e| e.sqlstate()),
        Some(INVARIANT),
        "{what}"
    );
    assert_eq!(pool.poison().class(), Some(INVARIANT), "{what}");
    drop(g);
    assert_stopped(
        &format!("gate_try_shared after the refused {what}"),
        &pool.gate_try_shared().map(|_| ()),
        INVARIANT,
    )
    .map_err(StoreError::Invalid)?;
    Ok(())
}

/// `writeback_absent` (card A-3c, Notes OP-8): a pool built with `Pool::new`
/// refuses every write-back call, creates pages without §4.1's pin, and has
/// a gate. Card A-3c-B (Work 14): each write-back call on its own fresh pool,
/// since the refusal, `Invalid`, poisons with class `InternalError` and a
/// later `gate_try_shared` is `Stopped`; the creation and the gate's hold run
/// on a fresh unpoisoned pool, as before.
#[test]
fn writeback_absent() {
    // A pool built with `Pool::new`.
    let fresh = || {
        let file = Arc::new(WbFile::new().unwrap());
        Pool::new_below_minimum_for_tests(
            Arc::clone(&file),
            PoolConfig {
                frames: 3,
                page_size: PS,
                callers: 2,
            },
        )
        .unwrap()
    };
    // It has a gate.
    {
        let pool = fresh();
        let g = pool.gate_try_shared().unwrap();
        assert!(g.is_some());
    }
    refused_on_fresh("pin_page", |pool, _g| {
        pool.pin_page(lpid(1), &Hold::nothing()).map(|_| ())
    })
    .unwrap();
    refused_on_fresh("alloc_lpids", |pool, g| {
        pool.alloc_lpids(1, &[], g).map(|_| ())
    })
    .unwrap();
    refused_on_fresh("grow_map", |pool, g| pool.grow_map(0, g)).unwrap();
    refused_on_fresh("latch_leaf_parent", |pool, _g| {
        pool.latch_leaf_parent(0).map(|_| ())
    })
    .unwrap();
    refused_on_fresh("set_entry", |pool, g| {
        pool.set_entry(1, Ref::NULL, g).map(|_| ())
    })
    .unwrap();
    refused_on_fresh("supersede", |pool, g| pool.supersede(Ref::NULL, g)).unwrap();
    refused_on_fresh("release_step6", |pool, _g| pool.release_step6(&[])).unwrap();
    refused_on_fresh("release_lpid", |pool, _g| pool.release_lpid(1)).unwrap();
    // A page is created without §4.1's pin on a fresh pool.
    let pool = fresh();
    let res = pool.reserve().unwrap();
    let made = pool.create(res, lpid(2), Kind::Leaf, 1).unwrap();
    let nucleus_store::buf::CreateOutcome::Created(c) = made else {
        panic!("Lpid(2) is new");
    };
    assert_eq!(
        pool.map_pin_info(c.frame()).unwrap(),
        MapPinInfo {
            dirty_pins: 0,
            holds_dirty_pin: false
        }
    );
    assert!(c.is_dirty());
    // The dirty frame is not written: the eviction is refused, here the
    // pool's first refusal (card A-3c-B): XX000, which poisons.
    let fx = c.frame();
    drop(c);
    let refused = pool.evict_frame(fx, &Hold::nothing());
    assert!(is_invalid(&refused));
    assert_eq!(
        refused.as_ref().err().map(|e| e.sqlstate()),
        Some(INVARIANT)
    );
    assert_eq!(pool.poison().class(), Some(INVARIANT));
}

/// `freed_frame_not_written` (card A-3c, Work 14.1; S-STORE §4.2 "Freeing":
/// "no eviction (§5.2) and no step 2 … ever writes it"). Mutant
/// WB-EVICT-FREED-WRITTEN.
#[test]
fn freed_frame_not_written() {
    assert_eq!(min_f(1), 18);
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let (x, p) = s3_new_page(&pool, 0x71).unwrap();
    drop(p);
    evict_out(&pool, lpid(x)).unwrap();
    {
        let p = pin(&pool, lpid(x), &Hold::nothing()).unwrap();
        s3_touch(&pool, &p, 0x72).unwrap();
    }
    s3_free(&pool, x, 4).unwrap();
    let writes = file.writes().len();
    let f = frame_of(&pool, lpid(x)).unwrap();
    assert!(matches!(
        pool.evict_frame(f, &Hold::nothing()).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    assert_eq!(file.writes().len(), writes);
    assert!(pool.entry_of(x).unwrap().is_null());
    assert!(pool.lpid_is_free(x).unwrap());
}

/// `callers_bounded_by_latch_capacity` (per verdict A-3b 569a6fb2, follow-up
/// A-3b-F6): a pool whose callers reach the frame latches' waiter capacity
/// plus one is refused with `Invalid`, before any allocation.
#[test]
fn callers_bounded_by_latch_capacity() {
    let callers = 65_536u32;
    let frames = f_min(callers, nucleus_store::buf::H_MIN);
    let file = Arc::new(WbFile::new().unwrap());
    let r = Pool::new(
        Arc::clone(&file),
        PoolConfig {
            frames,
            page_size: PS,
            callers,
        },
    );
    assert!(
        is_invalid(&r),
        "65,536 callers are above the capacity of 65,535"
    );
}
