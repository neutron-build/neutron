//! Dirty eviction (card A-3c, Work 7; S-STORE §5.2, §4.1, §4.4, §5.4 "What
//! a pin finds", I-PIN-CURRENT, I-NO-INPLACE): a dirty victim is written to a
//! fresh slot, its entry, or for a MapLeaf its MapInner ref, is set before
//! its frame leaves the page table, under the gate, its old home is
//! superseded by §4.4's rule, and §4.1's pin ends.
//!
//! Invariants owned here, each step quoting S-STORE:
//! - **E0, the victim.** "The evictor takes victims with `try_latch` and
//!   never blocks on a victim" (§5.2): a frame that is not an unpinned
//!   `Resident` page is `NotVictim`; a clean one, a freed page's included
//!   (§4.2: "no eviction ... ever writes it"), leaves with no write.
//! - **E1, the gate.** "This is a gated operation (§5.6), but it never blocks
//!   on the gate: an eviction made inside a gated operation runs under that
//!   operation's hold; any other eviction ... only *tries* to take the gate
//!   shared" (§5.2). A failed try is `FlipPending`: the victim is released
//!   and nothing is written.
//! - **E2′, the epoch** (card A-3c-C-B, Work 5a, which replaces A-3c's E2
//!   pass-over; §5.2 "Dirty victims from the previous epoch": "If the
//!   victim's content epoch is `k < e` during checkpoint `k` (after the
//!   flip, before step 2 has written that page), the write's record is also
//!   appended to the image-record list (§13 step 2) before the victim's
//!   latch is released, and the page counts as written for image `k`"). With
//!   `ce` the victim's content epoch and `e` the hold's: `ce == e` is
//!   A-3c's path, unchanged; `ce == e − 1` with the list open for image
//!   `e − 1` is the **previous-epoch write**: the victim's frame is entered
//!   in the list's register first (an `InFlight` guard, so step 2's data
//!   phase passes the frame over and every path leaves the register), E3
//!   writes the header at `ce` and E4 the page, then, after `EvictWritten`
//!   and the fault seam, [`HookPoint::VictimWritten`] fires, the record
//!   `append`s under the victim's latch and [`HookPoint::ImageAppended`]
//!   fires, and E5 or E6 follows exactly as A-3c's (the entry or ref set at
//!   `e`, `mark_written`, `supersede(old, e)`, whose old home has epoch
//!   `≤ ce < e` and so is kept, as image `k` may reference it); `ce == e − 1`
//!   with no list open for `e − 1` is `Internal`, a dirty frame from before
//!   the last flip that no list can take, which a correct build never reaches
//!   (card A-3c-C-B, Notes SF-C12); `ce < e − 1` is A-3c's path, an ordinary
//!   dirty eviction with no record (a MapLeaf whose content an earlier map
//!   phase took, or a page of an image a stand-in flip abandoned). Card
//!   A-3c-C-C, Work 4 (§13 step 2: "A map page whose epoch-`k` content it
//!   has taken counts as written for image `k`"): a MapLeaf victim at `ce == e − 1`
//!   that the map phase took ([`super::imagelist::ImageList::taken`], read
//!   under the victim's latch) is A-3c's path too, with no record, whatever
//!   the list; any other previous-epoch MapLeaf appends its record
//!   **pending** ([`ImageList::append_pending`], S-OMICRON-F1), since E6
//!   sets its ref only once the victim's latch is released. Tests
//!   `evict_prev_epoch`, `prev_epoch_mapleaf`, `prev_epoch_record_under_latch`,
//!   `prev_epoch_older`, `taken_rules` (card A-3c-C-C); mutants
//!   PREV-EPOCH-NO-RECORD, PREV-EPOCH-NOT-REGISTERED,
//!   PREV-EPOCH-RECORD-AFTER-RELEASE, PREV-EPOCH-RECORD-EPOCH-E,
//!   PREV-EPOCH-OLDER-RECORDED (card A-3c-C-B), E2-TAKEN-RECORDED.
//!   Card A-3c's WB-PREV-EPOCH-EVICTED, the pass-over's mutant, retires with
//!   the pass-over: `evict_prev_epoch` now asserts the write.
//! - **E3, the seal.** "A page's writer, a dirty eviction (§5.2) ..., sets
//!   `epoch` to the content epoch of the bytes it writes before it seals the
//!   page" (§3.1). The victim's header is the engine's own (§9.2: "a page
//!   that a dirty eviction has sealed" is an engine invariant to check).
//! - **E4, the slot and the write.** "Every page write (eviction or
//!   checkpoint) goes to a fresh slot" (§4.4): the slot `alloc` returned,
//!   never another (I-NO-INPLACE). A failed write leaves the victim dirty and
//!   in the table, the slot allocated and referenced by nothing; a crash
//!   reclaims it.
//! - **E5, an LPID victim.** "Its map entry is updated in memory to
//!   `(new slot, content epoch, crc)` before its frame leaves the page
//!   table" (§5.2): entry, clean, superseded home, `EvictEntrySet`, then
//!   removal; a pin that arrived meanwhile keeps it (`Kept`).
//! - **E6, a MapLeaf victim.** §4.1's two-step write: "Under the page's latch
//!   the writer writes the bytes, keeping the frame pinned and in the page
//!   table; it then releases the page's latch, latches the parent
//!   exclusively and sets the ref. An eviction drops the frame only after
//!   that, and only if no one has dirtied or pinned it meanwhile." Nothing
//!   between `mark_written` and the ref's update can refuse on a correct
//!   build: E2′ lets only a MapLeaf of content epoch `e` or `e − 1` with the
//!   list open, or one the map phase took, reach E6, and the parent's update
//!   runs no touch check (a MapInner is never copied, §5.6 "When it copies").
//!   Card A-3c-C-C, Work 5 (§4.4's last paragraph; S-OMICRON-F1; ruling E2):
//!   once the victim guard is dropped and before the MapInner's latch is
//!   taken, [`HookPoint::MapLeafRefSetting`] fires, and
//!   [`CurrentMap::set_mapleaf_ref`] returns the superseded ref with whether
//!   the list still names it, read in the same hold that sets the ref and
//!   clears the pending mark; [`SlotAlloc::supersede_mapleaf`] then frees
//!   that home iff its epoch is `e` or no list names it, since no image
//!   names one; a home that holds the MapLeaf's content for the image being
//!   built is kept there for the map phase instead (card A-7b-F1,
//!   [`super::cmap::InnerBody::kept`]). What can still fail there is engine damage (a missing
//!   MapInner path, a poisoned mutex), which card A-3c-B makes fail-stop, so
//!   the half-written state is never used. Tests `mapleaf_home_freed`,
//!   `listed_home_kept`, `pending_home_kept` (card A-3c-C-C); mutants
//!   S4-MAPLEAF-NEVER, S4-MAPLEAF-IGNORES-LIST.
//! - **E8, holds.** "Under a victim's latch takes only map latches" (§5.3):
//!   the victim's MapLeaf's latch or, the victim's released, its MapInner's
//!   mutex; the slot mutex; the page table. No tree latch, no free-set lock,
//!   no wait for a frame.
//! - **The eviction's pins fire nothing** (Work 6.5): E5's and E6's pins are
//!   taken by crate-private twins of `pin_resident` and `pin_frame`, since
//!   neither is an operation's own pin in §5.4's count.
//! - **A write that cleans a victim and leaves it in the table counts as an
//!   unheld event** (card A-3c, Work 8.3; A-3b-0's A6′): `Kept` after a
//!   write bumps the generation and wakes the acquisitions waiting for an
//!   unpin.
//! - **The fail-stop protocol around E0–E9** (card A-3c-B; S-STORE §9.2: "a
//!   dirty eviction" is a gated operation, and §4.5: "A failed extension or
//!   a failed page write is fail-stop"). Every error of the eviction is
//!   raised with [`Context::Operation`] before the victim's latch or the gate
//!   is released, so E4's write error and the growth's `set_len` error mark
//!   (XX001, 58030, 53100, 53200 and XX000 alike) whether or not a page was
//!   mutated, and E4's state rule stays. E4 checks the mark again
//!   immediately before `write_at` (§9.2 item 5: "every writer checks the
//!   mark immediately before it writes"), after [`HookPoint::EvictWrite`]
//!   fires, and returns [`StoreError::Stopped`] on one: a write already past
//!   that check completes. After the write, [`HookPoint::EvictWritten`] fires
//!   with the latch and the gate still held, and a test's one-shot fault
//!   ([`FaultPoint::EvictWritten`]) can raise there, as the eviction's own
//!   checks would. A call made with [`Hold::nothing`] that fails broadcasts
//!   before it returns (Work 3.5), since its thread then holds nothing; one
//!   made under a caller's hold leaves that to the caller's `fail_stop`.
//!   Tests `t_poison_before_unlatch_invariant`, `t_poison_before_unlatch_panic`,
//!   `t_poison_before_unlatch`, `poison_stops_eviction_write`,
//!   `evict_error_poisons`; mutants POISON-AFTER-UNLATCH, INVARIANT-NOT-POISON,
//!   PANIC-UNPOISONED, EVICT-WRITE-ERR-UNMARKED, PRE-WRITE-CHECK-MISSING,
//!   HOLD-NOTHING-NO-BROADCAST.
//!
//! Tests `evict_steps`, `mapleaf_two_step`, `mappin_residency`,
//! `entry_roundtrip`, `row_i_no_inplace`, `t_pin_load_race_h`,
//! `evict_holds_gate`, `freed_frame_not_written`; mutants INPLACE-EVICT,
//! EVICT-UNLINK-BEFORE-ENTRY, WB-ENTRY-BEFORE-WRITE,
//! WB-MAPLEAF-UNPINNED-GAP, WB-EVICT-FREED-WRITTEN, MAP-DROP-BEFORE-REF,
//! WB-NO-GATE, WB-GATE-BLOCKING.

use nucleus_env::File;

use super::fault::FaultPoint;
use super::frame::{FrameId, FrameReservation, Pin, Removal, VictimGuard};
use super::gate::GateHold;
use super::imagelist::{ImageKey, InFlight};
use super::key::PageKey;
use super::pool::{HookPoint, Pool};
use super::sync::{Primitives, StdPrimitives};
use super::wb::Hold;
use crate::meta::Ref;
use crate::page;
use crate::poison::Context;
use crate::store::StoreError;

/// What [`Pool::evict_frame`] did (card A-3c, Work 7).
#[must_use]
pub enum EvictOutcome<'p, H: File, P: Primitives = StdPrimitives> {
    /// The frame left the page table and is `Reserved` for the caller:
    /// written if it was dirty.
    Obtained(FrameReservation<'p, H, P>),
    /// The frame stays in the page table: a pin arrived meanwhile (clean
    /// after a write).
    Kept,
    /// The frame is pinned, latched, or not `Resident`.
    NotVictim,
    /// The victim is dirty and a flip holds the gate or waits for it: the
    /// caller restarts (S-STORE §5.2).
    FlipPending,
}

impl<H: File, P: Primitives> core::fmt::Debug for EvictOutcome<'_, H, P> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            EvictOutcome::Obtained(r) => f.debug_tuple("Obtained").field(r).finish(),
            EvictOutcome::Kept => f.write_str("Kept"),
            EvictOutcome::NotVictim => f.write_str("NotVictim"),
            EvictOutcome::FlipPending => f.write_str("FlipPending"),
        }
    }
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// Evict frame `f` (card A-3c, Work 7): the one entry, which A-3b's
    /// clock calls per candidate (Work 8) and a test calls directly. A clean
    /// victim leaves with no write; a dirty one is written to a fresh slot
    /// under the gate, the caller's hold or a try that never blocks, its
    /// entry or ref is set before its frame leaves the table, and §4.1's pin
    /// ends. It never blocks on a victim.
    ///
    /// Card A-3c-B, Work 3.5: the thin wrapper over
    /// [`Pool::evict_frame_inner`], which broadcasts for a call made with
    /// [`Hold::nothing`] that fails on a marked store; Work 5: the mark is
    /// checked before anything is looked at.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] for a dirty frame of a pool built with
    /// [`Pool::new`], or where E3's checks or the touch check of an LPID
    /// victim's MapLeaf fail (before anything is changed but the slot);
    /// [`StoreError::Internal`] for a previous-epoch victim with no
    /// image-record list open for its image (E2′), or where the list refuses
    /// its record; [`StoreError::Env`] if the write fails (the victim then
    /// stays dirty and in the table); [`StoreError::OutOfMemory`] if the slot
    /// allocator cannot grow; [`StoreError::Poisoned`] if a mutex was
    /// poisoned; each raised as a gated operation's (card A-3c-B);
    /// [`StoreError::Stopped`] once a failure was marked, before the victim
    /// is looked for or before the page is written.
    pub fn evict_frame(
        &self,
        f: FrameId,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<EvictOutcome<'_, H, P>, StoreError> {
        let out = self.evict_frame_inner(f, hold);
        self.after_nothing(hold, out)
    }

    /// [`Pool::evict_frame`]'s body (card A-3c-B, Work 3.5's inner function).
    fn evict_frame_inner(
        &self,
        f: FrameId,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<EvictOutcome<'_, H, P>, StoreError> {
        // Work 5: before.
        self.poison.check()?;
        let Some(v) = self.try_victim(f)? else {
            return Ok(EvictOutcome::NotVictim);
        };
        self.evict_victim(v, hold)
    }

    /// E1–E9 on a guard `try_victim` granted (Work 7), which A-3b's clock
    /// holds for a dirty candidate (Work 8.2). The gate hold, the caller's
    /// or the try's, lasts until the frame is obtained or kept (E9).
    ///
    /// Card A-3c-B, Work 4: a dirty eviction is a gated operation whatever
    /// its caller holds (§5.6 lists "every dirty eviction"), so every error
    /// is raised with [`Context::Operation`], before the victim's latch and
    /// the gate are released.
    pub(crate) fn evict_victim<'p>(
        &'p self,
        mut v: VictimGuard<'p, H, P>,
        hold: &Hold<'_, '_, H, P>,
    ) -> Result<EvictOutcome<'p, H, P>, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        // E0: a clean victim, a freed page's included, is dropped with no
        // write. This is A-3b's clean path, reached here from a direct call.
        if !v.is_dirty() {
            return Ok(match v.remove_from_table()? {
                Removal::Removed(res) => EvictOutcome::Obtained(res),
                Removal::Kept => EvictOutcome::Kept,
            });
        }
        if self.wb().is_none() {
            // A pool built with `Pool::new` writes nothing (Notes OP-8); its
            // clock passes a dirty frame over before it comes here. Raised
            // with the victim's latch held; the latch is released as the
            // error returns.
            let e = raise(StoreError::Invalid(
                "dirty eviction: the pool was not built with write-back (card A-3c)".into(),
            ));
            drop(v);
            return Err(e);
        }
        let f = v.frame();
        let key = v.key();

        // E1: the gate. Under the caller's hold if it has one; else a try
        // that never blocks.
        let tried;
        let gate: &GateHold<'_, H, P> = match hold.gate {
            Some(g) => g,
            None => {
                tried = self.gate_try_shared()?;
                match &tried {
                    Some(h) => h,
                    None => return Ok(EvictOutcome::FlipPending),
                }
            }
        };
        let e = gate.epoch();

        // E2′ (card A-3c-C-B, Work 5a): a victim whose content epoch is the
        // image's, `k = e − 1`, is written for image `k`: its record goes to
        // the image-record list, which must be open for `k`. Its frame is
        // entered in the list's register first, and the guard leaves it on
        // every path. A victim of a lower content epoch is written with no
        // record (§5.2, card S-OMICRON), as one of the current epoch is.
        // Card A-3c-C-C, Work 4 (§13 step 2: "A map page whose epoch-`k`
        // content it has taken counts as written for image `k`"): a MapLeaf
        // the map phase took is A-3c's path too, with no record, whatever
        // the list: its epoch-`k` content is at the slot the map phase wrote
        // or named, which image `k` holds through its image ref, never
        // through the home this write gives it. The take is read under the
        // victim's latch, which a take from a frame needs, and a take from a
        // slot needs the MapLeaf out of the table.
        let ce = v.content_epoch();
        let previous = e.checked_sub(1) == Some(ce);
        let flight = if previous {
            let list = &self.writeback()?.list;
            let taken = match key {
                PageKey::MapLeaf(i) => list.taken(&self.poison, i, ce)?,
                PageKey::Lpid(_) => false,
            };
            if taken {
                None
            } else {
                let open_for_k = list.info(&self.poison).map_err(raise)?.image == Some(ce);
                if !open_for_k {
                    return Err(raise(StoreError::Internal(format!(
                        "a dirty victim for {key:?} has content epoch {ce}, below the current epoch \
                         {e} and at the last flip's image, whose image-record list is not open \
                         (S-STORE §5.2, §13 step 2)"
                    ))));
                }
                Some(InFlight::register(list, &self.poison, f)?)
            }
        } else {
            None
        };

        // E3: the seal. The bytes are the engine's own.
        let id = key.header_id().map_err(raise)?;
        let h = page::read_header(&v).map_err(|err| {
            raise(StoreError::Invalid(format!(
                "a dirty victim's header does not decode, which the engine made (S-STORE §9.2): {err}"
            )))
        })?;
        if !key.admits(h.kind) || h.id != id {
            let e = raise(StoreError::Invalid(format!(
                "a dirty victim for {key:?} carries kind {:?} and id {:#x}, which its key does not admit (S-STORE §9.2)",
                h.kind, h.id
            )));
            drop(v);
            return Err(e);
        }
        page::write_header(&mut v, h.kind, h.id, ce).map_err(raise)?;
        let crc = page::seal(&mut v).map_err(raise)?;

        // E4: the slot and the write. An error returns it with the victim
        // still dirty and in the table; the slot stays allocated, referenced
        // by nothing, and a crash reclaims it. The slot allocator raises its
        // own errors (a failed `set_len` among them, §4.5: fail-stop).
        let s = self.own(self.slots())?.alloc(self.file().as_ref())?;
        self.fire(HookPoint::EvictWrite, key, f);
        // Card A-3c-B, Work 5 (§9.2 item 5): the writer checks the mark again
        // immediately before it writes. On a mark nothing new is raised: the
        // guard and the gate hold drop as the error returns, and the slot
        // stays allocated and unwritten, as on the write's error.
        self.poison.check()?;
        let ps = u64::from(self.page_size());
        let off = self.own(
            s.checked_mul(ps)
                .ok_or_else(|| StoreError::Invalid("a page write's offset passed u64".into())),
        )?;
        self.file()
            .write_at(off, &v)
            .map_err(|e| raise(StoreError::Env(e)))?;
        self.count_wb_write()?;
        let home = Ref {
            slot: s,
            epoch: ce,
            crc,
        };

        // Card A-3c-B, Work 11: the hook fires once the write succeeded,
        // with the victim's latch and the gate held, before the entry set or
        // `mark_written`; then the eviction's fault seam (Work 10) can raise
        // there, through the same path as the eviction's own checks.
        self.fire_wb(HookPoint::EvictWritten, key, f);
        if self.take_fault(FaultPoint::EvictWritten, key) {
            return Err(raise(StoreError::Internal(
                "injected after the victim's write (t_poison_before_unlatch)".into(),
            )));
        }
        if let Some(flight) = flight {
            // The previous-epoch write's record (§5.2; card A-3c-C-B, Work
            // 5a), appended under the victim's latch, after the write: the
            // page counts as written for image `k`. Then the register is
            // left, before the entry or ref is set. Card A-3c-C-C, Work 4
            // (S-OMICRON-F1; S-STORE 7.26 §13 step 2): a MapLeaf's is
            // pending, since E6 sets its ref only after the victim's latch
            // is released; until then the slot is a home whose ref its write
            // has yet to set, which the map phase frees no copy of.
            let ikey = match key {
                PageKey::Lpid(x) => ImageKey::Lpid(x),
                PageKey::MapLeaf(i) => ImageKey::map(0, i),
            };
            self.fire_wb(HookPoint::VictimWritten, key, f);
            match key {
                PageKey::MapLeaf(_) => {
                    self.writeback()?
                        .list
                        .append_pending(&self.poison, ikey, home)?
                }
                PageKey::Lpid(_) => self.writeback()?.list.append(&self.poison, ikey, home)?,
            }
            self.fire_wb(HookPoint::ImageAppended, key, f);
            drop(flight);
        }

        match key {
            // E5: an LPID victim. The entry, then clean.
            PageKey::Lpid(x) => {
                let old = self.set_entry_locked(x, home, e)?;
                v.mark_written(home)?;
                self.fire(HookPoint::EvictOldHome, key, f);
                self.own(self.slots())?.supersede(old, e)?;
                self.fire(HookPoint::EvictEntrySet, key, f);
                Ok(match v.remove_from_table()? {
                    Removal::Removed(res) => EvictOutcome::Obtained(res),
                    Removal::Kept => {
                        self.cleaned_victim_left()?;
                        EvictOutcome::Kept
                    }
                })
            }
            // E6: a MapLeaf victim, by §4.1's two-step write. Card A-3c-C-C,
            // Work 5 (S-OMICRON-F1; ruling E2): once the victim guard is
            // dropped (the frame's latch released, its pin kept, its
            // register entry left) and before the MapInner's latch is taken,
            // `MapLeafRefSetting` fires: the one point where a test can hold
            // a write in §4.1's two-step window, where the map phase may
            // take the MapLeaf from its frame, rewrite it and pass the
            // pending record over.
            PageKey::MapLeaf(i) => {
                v.mark_written(home)?;
                let p = self.pin_frame_internal(f, key)?;
                drop(v);
                self.fire_wb(HookPoint::MapLeafRefSetting, key, f);
                let parked = |point: HookPoint, at: PageKey| self.map_seam(point, at);
                let latching = || self.fire_wb(HookPoint::MapLeafRefLatching, key, f);
                let wb = self.writeback()?;
                // The ref is set, and in the same hold of the MapInner's
                // latch the list says whether it still names the superseded
                // home and the pending mark is cleared (Work 5).
                let (old, listed) =
                    wb.cmap
                        .set_mapleaf_ref(i, home, &parked, &latching, &wb.list, &self.poison)?;
                self.fire(HookPoint::EvictOldHome, key, f);
                self.own(self.slots())?.supersede_mapleaf(old, e, listed)?;
                self.fire(HookPoint::EvictEntrySet, key, f);
                drop(p);
                let Some(again) = self.try_victim(f)? else {
                    return Ok(EvictOutcome::Kept);
                };
                Ok(match again.remove_from_table()? {
                    Removal::Removed(res) => EvictOutcome::Obtained(res),
                    Removal::Kept => {
                        self.cleaned_victim_left()?;
                        EvictOutcome::Kept
                    }
                })
            }
        }
        // E9: a gate hold E1 took is released here, with `tried`.
    }

    /// A write that cleaned a victim and left it in the table (a `Kept` after
    /// E5 or E6) counts as an unheld event, as U1–U4 do (card A-3c, Work
    /// 8.3): under the table mutex, bump the generation and wake the
    /// acquisitions waiting for an unpin.
    fn cleaned_victim_left(&self) -> Result<(), StoreError> {
        let mut t = self.own(self.lock_table())?;
        self.became_unheld(&mut t);
        Ok(())
    }

    /// Work 6.5: E5's pin of the victim's MapLeaf, a crate-private twin of
    /// [`Pool::pin_resident`]. It pins a frame the victim's §4.1 pin already
    /// holds and takes no frame, so it is not an operation's pin and fires
    /// no `Pinned`. Card A-3c-B, Work 5: the mark is checked before and after
    /// the count.
    pub(crate) fn pin_resident_internal(
        &self,
        key: PageKey,
    ) -> Result<Option<Pin<'_, H, P>>, StoreError> {
        self.poison.check()?;
        self.own(key.header_id())?;
        let mut t = self.own(self.lock_table())?;
        let Some(f) = self.own(t.lookup(key))? else {
            return Ok(None);
        };
        if t.meta(f).map_err(|e| self.raise_own(e))?.state != super::frame::FrameState::Resident {
            return Ok(None);
        }
        let seen = self.raise_count(&mut t, f)?;
        drop(t);
        Ok(Some(Pin::quiet(self, f, key, seen)))
    }

    /// Work 6.5: E6's pin on the MapLeaf victim, a crate-private twin of
    /// A-3a's `VictimGuard::pin_frame`: that frame is the one the acquisition
    /// is obtaining, not an extra one, so it fires no `Pinned`. Called with
    /// the frame's exclusive latch held. Card A-3c-B, Work 5: the mark is
    /// checked before and after the count.
    pub(crate) fn pin_frame_internal(
        &self,
        f: FrameId,
        key: PageKey,
    ) -> Result<Pin<'_, H, P>, StoreError> {
        self.poison.check()?;
        let mut t = self.own(self.lock_table())?;
        let seen = self.raise_count(&mut t, f)?;
        drop(t);
        Ok(Pin::quiet(self, f, key, seen))
    }
}
