//! §5.6's allocation arm (A1–A5), the restart's MapLeaf step and `create`
//! (S-STORE §5.6 "Restart", §4.1 "Growth", §4.2, §5.4 "What a pin finds" and
//! "The load", §6.3, §6.8 "CreateTree"; card A-4a-B, Work 6).
//!
//! Invariants owned here:
//! - **A1, one allocation, one mutation** (§5.6: "An operation that allocates
//!   several LPIDs ... takes them in one hold of the free-set lock, and only if
//!   every one's MapLeaf is resident, so its allocations are one mutation and
//!   its restart stays legal until they are taken"). `create` asks for one
//!   LPID under the gate with the indexes of the held MapLeafs; A-3c's
//!   allocator applies §5.6's order in one hold of the lock (its L1–L3).
//!   Test `create_makes_empty_leaf_root`.
//! - **A2, the pins the operation keeps** (§5.4's third term: "the MapLeafs
//!   one gated operation pins for the LPIDs it allocates or frees, at most one
//!   per LPID"; §5.6 "Restart": "A restarted allocation keeps the MapLeaf pins
//!   its restart took"): the allocation's new pins and the held pins under
//!   which an LPID was taken stay with the operation until its end; every
//!   other held pin is dropped. A-3c's allocator pins, of the LPIDs'
//!   MapLeafs, only those the operation does not already hold (its L3), so
//!   at this card, which asks for one LPID, a `create` that restarted keeps
//!   its restart's pin and one that did not keeps the allocation's own.
//!   Test `create_keeps_the_mapleaf_pins_from_taken` (card A-4a-B's rework).
//! - **A3, nothing taken, so the restart is legal** (§5.6: "An LPID allocation
//!   takes its LPID under the free-set lock only if that LPID's MapLeaf is
//!   resident ... Otherwise it restarts, which is legal only before the first
//!   mutation"). Tests `create_makes_empty_leaf_root`,
//!   `restart_drops_emptied_mapleaf`.
//! - **A4, the restart's MapLeaf step** (§5.6 "Restart", S-STORE 7.28: "The
//!   restart pins every MapLeaf under which its retry will take an LPID and
//!   whose pin it does not hold, resident or not, one at a time, each in a
//!   gated operation of its own, with no other latch held, before it
//!   re-acquires the gate for the retry; it creates and pins each such MapLeaf
//!   that does not exist yet as follows. It obtains the MapLeaf's frame first,
//!   holding no latch ... Only then ... does it latch exclusively the MapInner
//!   that holds the MapLeaf's ref, and it creates the MapLeaf in that frame
//!   only if no frame for the MapLeaf is in the page table and the ref is
//!   still null ... Otherwise another restart created it first ... this
//!   restart releases the unused frame and pins the MapLeaf ... releasing the
//!   MapInner's latch first if pinning must load the MapLeaf or wait for
//!   another thread's load of it (§5.3, §5.4)"), as
//!   `wb_support::drive::s3_mapleaf_pin` stood in for. A restart for an
//!   allocation runs this step once for each MapLeaf of
//!   `AllocRestart::leaves` (card A-4a-F). Tests `restart_finds_mapleaf_made`,
//!   `create_grows_map`; mutants MAPLEAF-CREATE-AGAIN (S-STORE's
//!   MAPLEAF-CREATE-UNCONDITIONAL in this form), A4-NO-GROWTH.
//! - **A4 in place** (§5.6 "Restart": an allocation made after the
//!   operation's first mutation "pins it **in place**, under its own
//!   operation's gate hold and with no latch held but its leaf's ... it reads
//!   a MapLeaf that is not resident, and makes one that does not exist yet by
//!   the restart's steps above, in their order ... It takes no gate of its
//!   own"; card A-5-B): [`pin_mapleaf_in_place`], for a chain's build, runs
//!   A4 under the gate it is given, with [`Hold::mutated`] at its frame
//!   requests. Nothing else of A4 differs. Tests `chain_build_makes_mapleafs`,
//!   `t_chain_build_shape`, `chain_waits_for_a_frame`,
//!   `chain_two_builds_one_mapleaf`; mutants OWN-GATE,
//!   MAPLEAF-CREATE-UNCONDITIONAL.
//! - **A5, the bound** (§5.6, S-STORE 7.28: "with no concurrent allocation
//!   and no change to its path, an allocation restarts at most once in all,
//!   however many MapLeafs its LPIDs lie under, since its one restart pins
//!   them all; each further restart is charged to LPIDs another operation took
//!   or to a change another operation made to its path"). The arm holds no
//!   bound of its own; tests count restarts. Test `create_restart_bound`.
//! - **`create`'s creation** (§5.4 "The load": "A creation of a page ... that
//!   finds a frame for its page in the page table makes no second one. If the
//!   page is being loaded, the creation waits for that load to end and looks
//!   again, holding no map latch ... A frame that holds an allocated LPID's
//!   page live is damage (XX001, §9.2)"; §6.8: CreateTree "allocates a root
//!   leaf"; §6.3: the root LPID is fixed at creation). `Exists` is `Corrupt`
//!   raised inside the operation, so it poisons; `Loading` waits with
//!   [`Pool::wait_settled`] holding no latch. Tests `create_exists_is_damage`,
//!   `create_waits_for_load_unlatched` (card evidence for
//!   CREATE-WAIT-UNDER-MAPLEAF); mutants CREATE-EXISTS-ACCEPTED,
//!   CREATE-WAIT-UNDER-MAPLEAF.
//! - **The arm's errors poison** (§9.2: an error "inside ... a gated
//!   operation" poisons "whether or not the operation has mutated a page
//!   yet", and a restart is part of its operation though it holds no gate
//!   meanwhile): every error of A4, a gated operation of its own, ends it
//!   through [`Pool::fail_stop`] with what it holds. Test
//!   `create_restart_meets_poison`.

use nucleus_env::File;

use super::op::{Op, Progress};
use super::{Events, fire};
use crate::buf::{
    CreateOutcome, CreatedPage, FrameReservation, GateHold, Hold, LeafParent, LpidAlloc, PageKey,
    Pin, PinOutcome, Pool,
};
use crate::page::{self, Kind, PageKind};
use crate::store::StoreError;
use crate::sync::Primitives;

/// How many pages `create` reserves and allocates: the root leaf (§6.8
/// "allocates a root leaf"), in the one LPID its one allocation takes.
const NEW_PAGES: usize = 1;

/// The error of a caller's bug: an engine invariant violation (XX000).
fn internal(what: &str) -> StoreError {
    StoreError::Internal(what.to_string())
}

/// A4, the restart's MapLeaf step (card A-4a-B, Work 6; S-STORE §5.6
/// "Restart"): make MapLeaf `leaf` resident and answer a pin on it, in a
/// gated operation of its own that holds no other latch. Every error poisons
/// the store with what the step holds still held, as a restart's does.
pub(super) fn pin_mapleaf<'o, H: File, P: Primitives>(
    pool: &'o Pool<H, P>,
    leaf: u64,
) -> Result<Pin<'o, H, P>, StoreError> {
    let mut step = MapLeafStep::new(pool, None);
    match step.run(leaf) {
        Ok(pin) => Ok(pin),
        Err(e) => Err(pool.fail_stop(e, step)),
    }
}

/// [`pin_mapleaf`] in place (S-STORE §5.6 "Restart"; card A-5-B): for a gated
/// operation past its first mutation, whose gate is `gate` and which holds no
/// latch but its leaf's (§6.7 "Building"). The same steps in the same order
/// read a MapLeaf that is not resident and make one that does not exist yet,
/// with two differences: the step takes no gate of its own, which would wait
/// behind a flip that waits for the operation's, and its frame requests never
/// ask it to restart. An error marks the store here, before the step's own
/// latches go; the operation's leaf and gate are its caller's, which ends
/// with the error.
pub(super) fn pin_mapleaf_in_place<'o, H: File, P: Primitives>(
    pool: &'o Pool<H, P>,
    leaf: u64,
    gate: &GateHold<'o, H, P>,
) -> Result<Pin<'o, H, P>, StoreError> {
    let mut step = MapLeafStep::new(pool, Some(gate));
    match step.run(leaf) {
        Ok(pin) => Ok(pin),
        Err(e) => Err(pool.fail_stop(e, step)),
    }
}

/// What A4 holds, in release order (card A-4a-B, Work 6; `under` is the
/// caller's and is not released): the MapLeaf it made
/// (its exclusive latch, then its pin), the MapInner's latch, the frame it
/// reserved, and the gate of its own.
struct MapLeafStep<'g, 'o, H: File, P: Primitives> {
    /// The pool.
    pool: &'o Pool<H, P>,
    /// The MapLeaf the step made, born under its creator's latch.
    created: Option<CreatedPage<'o, H, P>>,
    /// The MapInner that holds the MapLeaf's ref, latched (§5.6 "Restart").
    parent: Option<LeafParent<'o, H, P>>,
    /// The frame obtained first, holding no latch (§5.6 "Restart").
    reserved: Option<FrameReservation<'o, H, P>>,
    /// The step's own gate; `None` in place.
    gate: Option<GateHold<'o, H, P>>,
    /// The gate of the operation the step runs inside, past its first
    /// mutation; the step then takes and releases none.
    under: Option<&'g GateHold<'o, H, P>>,
}

impl<'g, 'o, H: File, P: Primitives> MapLeafStep<'g, 'o, H, P> {
    /// A step that holds nothing.
    fn new(pool: &'o Pool<H, P>, under: Option<&'g GateHold<'o, H, P>>) -> Self {
        MapLeafStep {
            pool,
            created: None,
            parent: None,
            reserved: None,
            gate: None,
            under,
        }
    }

    /// The step's gate: an engine invariant violation if it holds none.
    fn gate(&self) -> Result<&GateHold<'o, H, P>, StoreError> {
        self.under
            .or(self.gate.as_ref())
            .ok_or_else(|| internal("the restart's MapLeaf step holds no gate (S-STORE §5.6)"))
    }

    /// What the step's frame acquisitions hold: past a first mutation they
    /// never restart (S-STORE §5.6).
    fn hold(&self) -> Result<Hold<'_, 'o, H, P>, StoreError> {
        Ok(match self.under {
            Some(gate) => Hold::mutated(gate),
            None => Hold::gated(self.gate()?),
        })
    }

    /// A4 on MapLeaf `leaf`. Every fallible call is made with what the step
    /// holds already in `self`, so an error finds it there for `fail_stop`.
    fn run(&mut self, leaf: u64) -> Result<Pin<'o, H, P>, StoreError> {
        let pool = self.pool;
        let key = PageKey::MapLeaf(leaf);
        // A gated operation of its own, holding no other latch, or in place
        // under its caller's gate and leaf latch: the gate, then
        // the frame, holding no latch, since obtaining one may evict (§5.2).
        if self.under.is_none() {
            self.gate = Some(pool.gate_shared()?);
        }
        let res = pool.reserve_with(&self.hold()?)?;
        self.reserved = Some(res);
        // Any missing level or MapInner above the MapLeaf, in this same
        // operation (§4.1 "Growth").
        pool.grow_map(leaf, self.gate()?)?;
        // Only then the MapInner that holds the MapLeaf's ref, exclusively.
        let parent = pool.latch_leaf_parent(leaf)?;
        self.parent = Some(parent);

        // The page table first, as a pin does (§5.4 "What a pin finds"): a
        // MapLeaf another restart made has no home until its first write, so
        // its ref alone cannot tell it from one never made.
        if let Some(pin) = pool.pin_resident(key)? {
            self.release_latches();
            self.gate = None;
            return Ok(pin);
        }
        // Not resident: being loaded, made by nobody, or made and gone.
        let absent = pool.frame_of(key)?.is_none();
        let unmade = self
            .parent
            .as_ref()
            .is_some_and(|parent| parent.leaf_ref().is_null());
        if absent && unmade {
            // Created only if no frame for it is in the table and the ref is
            // still null, under the MapInner's latch.
            let res = self
                .reserved
                .take()
                .ok_or_else(|| internal("the restart's MapLeaf step reserved no frame"))?;
            let epoch = self.gate()?.epoch();
            match pool.create(res, key, Kind::MapLeaf, epoch)? {
                CreateOutcome::Created(c) => self.created = Some(c),
                // Another restart made it first (A-3a's OBL-6): its pin.
                CreateOutcome::Exists(pin, res) => {
                    self.reserved = Some(res);
                    self.release_all();
                    return Ok(pin);
                }
                // Another thread loads it: the latch goes before the wait for
                // that load.
                CreateOutcome::Loading(res) => self.reserved = Some(res),
            }
        }
        let made = self.created.take().map(CreatedPage::release);
        let pin = match made {
            Some(pin) => pin,
            None => {
                // "Releasing the MapInner's latch first if pinning must load
                // the MapLeaf or wait for another thread's load of it"
                // (§5.3, §5.4): the frame goes back with the latch.
                self.release_latches();
                match pool.pin_page(key, &self.hold()?)? {
                    PinOutcome::Pinned(p) => p,
                    PinOutcome::Unmapped => {
                        return Err(internal(
                            "a MapLeaf the restart's step made or found is unmapped (S-STORE \
                             §4.1)",
                        ));
                    }
                }
            }
        };
        self.release_all();
        Ok(pin)
    }

    /// Release what a load or a wait must not be held under (§5.3, §5.4): the
    /// made page's latch, then the MapInner's, then the frame. The gate stays.
    fn release_latches(&mut self) {
        self.created = None;
        self.parent = None;
        self.reserved = None;
    }

    /// Release everything the step holds, its gate last.
    fn release_all(&mut self) {
        self.release_latches();
        self.gate = None;
    }
}

/// [`BTree::create`](super::BTree::create)'s operation (card A-4a-B, Work 6;
/// S-STORE §6.8 "CreateTree", page half; §6.3 I-ROOT-STABLE): the entry check,
/// then the attempts until one makes the root leaf. Answers the root's LPID.
pub(super) fn create_root<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    events: Events<'_>,
) -> Result<u64, StoreError> {
    // The entry check, before anything (the fail-stop table).
    pool.poison().check()?;
    let op = Op::new(pool, NEW_PAGES);
    op.run(events, |op, events| attempt(op, events))?
        .fixed(pool)
}

/// One attempt of `create` (card A-4a-B, Work 6): `g = gate_shared()`, fire
/// `GateAcquired`; a frame from `try_reserve_with(&Hold::gated(&g))` unless one
/// is reserved already, `None` or `Err(Restart(_))` being a restart for a
/// frame; fire `BeforeAlloc { lpids: 1 }`; A1–A3 for one LPID `x`; on `Taken`,
/// fire `FirstMutation` and `Allocated`; then `create` the root leaf in the
/// reserved frame, `Loading` being a wait with no latch and `Exists` damage.
/// Answers the root's LPID, or `Retry`.
fn attempt<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
) -> Result<Progress, StoreError> {
    let pool = op.pool;
    // The gate before the first latch, never twice (§5.6 "Acquisition").
    op.take_gate()?;
    fire!(events, GateAcquired);

    // The page's frame (§5.4's second term), before the first mutation and
    // under the gate: the form that never waits (§5.3: "with no evictable
    // frame it releases its latches and restarts"). A frame a restart reserved
    // is kept.
    if op.reserved.is_empty() {
        let taken = match pool.try_reserve_with(&Hold::gated(op.gate()?)) {
            Ok(Some(res)) => Some(res),
            Ok(None) | Err(StoreError::Restart(_)) => None,
            Err(e) => return Err(e),
        };
        match taken {
            Some(res) => op.reserved.push(res),
            None => return op.restart(events, None),
        }
    }

    // A1: the allocation, under the gate, with the indexes of the held
    // MapLeafs. `Taken` is the operation's first mutation (§5.6).
    fire!(
        events,
        BeforeAlloc {
            lpids: u32::try_from(NEW_PAGES).unwrap_or(u32::MAX),
        }
    );
    let held: Vec<u64> = op.held.iter().map(|(leaf, _)| *leaf).collect();
    let (lpids, pins) = match pool.alloc_lpids(NEW_PAGES, &held, op.gate()?) {
        Ok(LpidAlloc::Taken { lpids, pins }) => (lpids, pins),
        // A3: nothing was taken, so the restart is legal; the restart hands A4
        // the whole answer, and the cause names only what the event reports.
        Ok(LpidAlloc::Restart(r)) => return op.restart(events, Some(&r)),
        Err(e) => return Err(e),
    };
    op.mutated = true;
    fire!(events, FirstMutation);
    // A2: the new pins, and the held pins under which an LPID was taken, stay
    // with the operation; the other held pins are dropped (§5.4's third term).
    let fanout = pool.cmap()?.fanout();
    op.held
        .retain(|(leaf, _)| lpids.iter().any(|x| x / fanout == *leaf));
    op.alloc_pins.extend(pins);
    fire!(
        events,
        Allocated {
            lpids: lpids.clone(),
        }
    );

    let Some(x) = lpids.first().copied() else {
        return Err(internal(
            "the LPID allocator answered Taken with no LPID (S-STORE §4.2)",
        ));
    };
    let key = PageKey::Lpid(x);
    // The creation (§5.4 "The load"): a frame that holds the page being
    // loaded makes the creation wait for that load, holding no map latch and
    // no latch of the tree's, then look again with the same reservation.
    loop {
        let Some(res) = op.reserved.pop() else {
            return Err(internal(
                "create holds no reserved frame for its page (S-STORE §5.4)",
            ));
        };
        let epoch = op.gate()?.epoch();
        match pool.create(res, key, Kind::Leaf, epoch)? {
            CreateOutcome::Created(c) => {
                op.created = Some(c);
                break;
            }
            CreateOutcome::Exists(pin, res) => {
                // The LPID bitmap called a live LPID free: damage (§5.4 "The
                // load", §9.2). Raised through `fail_stop` by `run`, with the
                // pin and the frame still held.
                op.alloc_pins.push(pin);
                op.reserved.push(res);
                return Err(StoreError::Corrupt(format!(
                    "a frame holds LPID {x}'s page live where the allocator called the LPID \
                     free (S-STORE §5.4, §9.2)"
                )));
            }
            CreateOutcome::Loading(res) => {
                op.reserved.push(res);
                pool.wait_settled(key)?;
            }
        }
    }
    // The page is born dirty at the gate's epoch (A-3c's C2), with §4.1's pin
    // from the MapLeaf A1 pinned; it gets an empty leaf's body.
    let Some(created) = op.created.as_mut() else {
        return Err(internal("create made no page (S-STORE §6.8)"));
    };
    page::init_body(created, PageKind::Leaf)?;
    Ok(Progress::Done(x))
}
