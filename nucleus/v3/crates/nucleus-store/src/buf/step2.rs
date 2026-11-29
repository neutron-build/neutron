//! Step 2's data phase (card A-3c-C-B, Work 6; S-STORE §13 step 2, its data
//! phase; §5.3 "Why latching cannot deadlock"; §4.4; §9.2): the phase of the
//! checkpoint that writes every page's epoch-`k` content that is not already
//! at a slot the image map will reference, and lists each write in the
//! image-record list, so that the map phase (card A-3c-C-C) builds image
//! `k`'s map from it. The map phase, the image refs and S2's read-back are
//! A-3c-C-C's.
//!
//! Invariants owned here, each rule quoting S-STORE §13 step 2:
//! - **D1, the frames, first** ("every page other than a map page whose
//!   epoch-`k` content is not already at a slot the image map references: the
//!   dirty frames with content epoch `≤ k`, and the epoch copies (§5.6).
//!   Pages that eviction already wrote during epoch `k`, or wrote after the
//!   flip as epoch-`k` content (§5.2), are adopted as they are"): for each
//!   ordinary frame that is `Resident` with an LPID, the phase latches it,
//!   blocking and holding only its pin, and decides under the latch: a dirty
//!   page, not freed, whose content epoch is `≤ k` and whose page the list
//!   does not yet record is written and adopted; any other is left. The
//!   frames come before the copies so that every copy of a page with content
//!   epoch `≤ k` exists before D2 starts: after the flip a page reaches that
//!   state only before D1 passes it, and D1 latches a frame a first touch
//!   holds and waits for it. Tests `data_phase_writes_and_adopts`,
//!   `data_phase_skips_listed`; mutants DATA-PHASE-NO-ADOPT,
//!   DATA-PHASE-PICKS-CLEAN.
//! - **The adoption** ("when a written frame was not mutated in epoch `k+1`
//!   and its page was not already written for image `k` (the image-record
//!   list holds no earlier record for it), its new slot also becomes its
//!   current home. The data phase decides both under the frame's latch, and
//!   it does not write a page whose epoch-`k` content the list already
//!   records: adopting such a write anyway would treat the earlier write's
//!   slot as current-only and reusable (§4.4) while image `k`'s map still
//!   names it"): a written frame is not mutated in epoch `k+1` (its content
//!   epoch is `≤ k`) and not already written (no record), so each written
//!   frame is adopted: its entry is set at `e`, which "latches the MapLeaf
//!   only after a written frame's latch" (§5.3), the frame is marked written,
//!   which ends its §4.1 pin, and the old home is superseded at `e`, which
//!   keeps a home of epoch `≤ k`. A frame whose write is in flight (a
//!   previous-epoch victim's, §5.2) is passed over: its evictor records it.
//!   Tests `data_phase_writes_and_adopts`, `data_phase_skips_listed`.
//! - **D2, the copies** ("... and the epoch copies (§5.6)"): each reserve
//!   frame is latched, blocking and holding no other latch, so the phase
//!   waits for a claim or an install that holds it; a copy of an LPID page
//!   with content epoch `≤ k` is written and listed, and its frame goes back
//!   to the reserve. "A copy is never adopted (its page was mutated in epoch
//!   `k+1`)." A map page's copy is the map phase's (A-3c-C-C). Tests
//!   `data_phase_copies`; mutants DATA-PHASE-ADOPTS-COPY,
//!   DATA-PHASE-SKIPS-COPIES, DATA-PHASE-WRITES-MAP-COPY.
//! - **Every write of epoch-`k` content appends its record before the frame's
//!   latch is released** (§13 step 2's first paragraph), and every writer
//!   checks the mark immediately before it writes (§9.2 item 5).
//! - **The checkpointer holds nothing** when the phase runs, and takes "a
//!   current MapLeaf's latch only after a written frame's latch" (§5.3), so
//!   it is on no cycle.
//! - **Fail-stop** (card A-3c-B; S-STORE §9.2: "a checkpoint step" poisons):
//!   D0 checks the mark; every error is raised with [`Context::Operation`]
//!   before the latch or pin it occurs under is released; a call that fails
//!   broadcasts before it returns, since its thread then holds nothing.
//!
//! Tests `data_phase_writes_and_adopts`, `data_phase_copies`,
//! `data_phase_skips_listed`.

use nucleus_env::File;

use super::frame::{FrameId, FrameState};
use super::imagelist::ImageKey;
use super::key::PageKey;
use super::pool::{HookPoint, Pool};
use super::sync::Primitives;
use super::wb::{Hold, NO_KEY};
use crate::meta::Ref;
use crate::page;
use crate::poison::Context;
use crate::store::StoreError;

/// What [`Pool::step2_data`] did (card A-3c-C-B, Work 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataPhase {
    /// The dirty frames D1 wrote.
    pub written: u64,
    /// The written frames D1 adopted, whose new slot became their home.
    pub adopted: u64,
    /// The epoch copies D2 wrote.
    pub copies_written: u64,
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// Step 2's data phase (card A-3c-C-B, Work 6; S-STORE §13 step 2): run
    /// by the checkpointer holding nothing, after a flip opened the
    /// image-record list for image `k = epoch − 1`. D1 writes and adopts the
    /// dirty frames of content epoch `≤ k` whose page the list does not
    /// record; D2 writes the epoch copies of LPID pages. Each write appends
    /// its record before the written frame's latch is released. The module
    /// doc states the two steps' rules.
    ///
    /// Card A-3c-B, Work 3.5: the thin wrapper over
    /// [`Pool::step2_data_inner`]; a call that fails on a marked store
    /// broadcasts before it returns, since its thread then holds nothing.
    ///
    /// # Errors
    ///
    /// [`StoreError::Internal`] unless the image-record list is open for
    /// `k`, or where a header check fails (engine invariant violations);
    /// [`StoreError::Invalid`] on a pool built with [`Pool::new`], raised;
    /// [`StoreError::Env`] (58030) if a write fails, raised as a checkpoint
    /// step's; [`StoreError::OutOfMemory`] if the slot allocator cannot grow;
    /// [`StoreError::Poisoned`] if a mutex or a latch was poisoned;
    /// [`StoreError::Stopped`] once a failure was marked.
    pub fn step2_data(&self) -> Result<DataPhase, StoreError> {
        let out = self.step2_data_inner();
        self.after_nothing(&Hold::nothing(), out)
    }

    /// [`Pool::step2_data`]'s body (card A-3c-B, Work 3.5's inner function):
    /// D0, then D1 over the ordinary frames `[0, N)`, then D2 over the
    /// reserve's. Every error is raised with [`Context::Operation`], a
    /// checkpoint step's (§9.2).
    fn step2_data_inner(&self) -> Result<DataPhase, StoreError> {
        let raise = |e: StoreError| self.raise(e, Context::Operation);
        // D0.
        self.poison.check()?;
        let e = self.epoch().map_err(raise)?;
        let k = e.checked_sub(1).ok_or_else(|| {
            raise(StoreError::Internal(
                "the epoch is 0, where §1 starts it at 1".into(),
            ))
        })?;
        let open_for = self.image_list_info().map_err(raise)?.image;
        if open_for != Some(k) {
            return Err(raise(StoreError::Internal(format!(
                "step 2's data phase run while the image-record list is open for {open_for:?}, \
                 not for image {k} (S-STORE §13 step 0 item 2 opens it)"
            ))));
        }
        let mut out = DataPhase {
            written: 0,
            adopted: 0,
            copies_written: 0,
        };
        // D1, the frames: the first, so that every copy exists before D2.
        let reserve = self.reserve_frames();
        for f in (0..reserve.start).map(FrameId) {
            self.step2_frame(f, k, e, &mut out)?;
        }
        // D2, the epoch copies.
        for index in 0..reserve.end.saturating_sub(reserve.start) {
            self.step2_copy(index, k, &mut out)?;
        }
        Ok(out)
    }

    /// D1 on one ordinary frame `f` (card A-3c-C-B, Work 6): a frame that is
    /// not `Resident` with an LPID is passed; the chosen one is pinned, and a
    /// frame whose write is in flight is passed with its pin released; then
    /// the frame is latched, blocking and holding only its pin, and both
    /// decisions are made under the latch.
    fn step2_frame(
        &self,
        f: FrameId,
        k: u32,
        e: u32,
        out: &mut DataPhase,
    ) -> Result<(), StoreError> {
        let raise = |er: StoreError| self.raise(er, Context::Operation);
        let info = self.frame_info(f).map_err(raise)?;
        if info.state != FrameState::Resident {
            return Ok(());
        }
        let Some(key @ PageKey::Lpid(_)) = info.key else {
            return Ok(());
        };
        // Holding nothing.
        self.fire_wb(HookPoint::Step2Picked, key, f);
        let Some(p) = self.pin_frame(f).map_err(raise)? else {
            return Ok(());
        };
        let PageKey::Lpid(_) = p.key() else {
            return Ok(());
        };
        // A previous-epoch victim's write in flight (§5.2): its evictor
        // records the page.
        if self
            .writeback()
            .map_err(raise)?
            .list
            .in_flight(&self.poison, f)?
        {
            return Ok(());
        }
        // "It waits on a latched frame holding no latch" (§5.3): the pin is
        // the only thing held.
        let mut g = p.latch_exclusive().map_err(raise)?;
        let PageKey::Lpid(x) = g.key() else {
            return Ok(());
        };
        let ce = g.content_epoch();
        let listed = self
            .writeback()
            .map_err(raise)?
            .list
            .get(&self.poison, ImageKey::Lpid(x))?;
        if !(g.is_dirty() && !g.is_freed() && ce <= k && listed.is_none()) {
            // Clean, freed, mutated in epoch `k+1`, or already written for
            // image `k`: left as it is.
            return Ok(());
        }
        // The write: the header, as E3 (the bytes are the engine's own), a
        // fresh slot (§4.4), and the record before the latch is released.
        let h = page::read_header(&g).map_err(|err| {
            raise(StoreError::Invalid(format!(
                "the header of a frame step 2 writes, {key:?}, does not decode, which the engine \
                 made (S-STORE §9.2): {err}"
            )))
        })?;
        if !key.admits(h.kind) || h.id != x {
            return Err(raise(StoreError::Invalid(format!(
                "a frame step 2 writes for {key:?} carries kind {:?} and id {:#x}, which its key \
                 does not admit (S-STORE §9.2)",
                h.kind, h.id
            ))));
        }
        page::write_header(&mut g, h.kind, h.id, ce).map_err(raise)?;
        let crc = page::seal(&mut g).map_err(raise)?;
        let s = self.own(self.slots())?.alloc(self.file().as_ref())?;
        self.fire_wb(HookPoint::Step2Write, key, f);
        // Card A-3c-B, Work 5 (§9.2 item 5): the writer checks the mark again
        // immediately before it writes.
        self.poison.check()?;
        let ps = u64::from(self.page_size());
        let off = self.own(
            s.checked_mul(ps)
                .ok_or_else(|| StoreError::Invalid("a page write's offset passed u64".into())),
        )?;
        self.file()
            .write_at(off, &g)
            .map_err(|er| raise(StoreError::Env(er)))?;
        let home = Ref {
            slot: s,
            epoch: ce,
            crc,
        };
        self.writeback()
            .map_err(raise)?
            .list
            .append(&self.poison, ImageKey::Lpid(x), home)?;
        self.fire_wb(HookPoint::ImageAppended, key, f);
        out.written = out.written.saturating_add(1);
        // The adoption: the frame's content epoch is `≤ k`, so it was not
        // mutated in epoch `k+1`, and no earlier record names its page.
        self.fire_wb(HookPoint::Adopting, key, f);
        // The MapLeaf's latch is taken only now, after the written frame's
        // (§5.3); the touch check applies.
        let old = self.set_entry_locked(x, home, e)?;
        // Ends the page's §4.1 pin.
        g.mark_written(home)?;
        // S4: the old home's epoch is `≤ ce < e`, so it is kept.
        self.own(self.slots())?.supersede(old, e)?;
        out.adopted = out.adopted.saturating_add(1);
        drop(g);
        drop(p);
        Ok(())
    }

    /// D2 on one reserve frame, the reserve's index `index` (card A-3c-C-B,
    /// Work 6): its latch is taken, blocking and holding no other latch, so
    /// the phase waits for a claim or an install that holds it. A copy of an
    /// LPID page with content epoch `≤ k` is written, listed, and its frame
    /// goes back to the reserve, never adopted. A map page's copy, `Free`,
    /// `Claiming`, `Taken` or `Detached` is let go: it is the map phase's
    /// (A-3c-C-C) or another thread's.
    fn step2_copy(&self, index: u32, k: u32, out: &mut DataPhase) -> Result<(), StoreError> {
        let raise = |er: StoreError| self.raise(er, Context::Operation);
        let f = self.reserve_id(index);
        // A blocking request reports its queueing (card A-3c-B, Work 9), so a
        // test sees step 2 wait on a reserve frame.
        let mut held = self.own(self.latch(f))?.exclusive(self, || {
            self.fire_wb(HookPoint::LatchQueued, NO_KEY, f);
        })?;
        self.fire_wb(HookPoint::ReserveLatched, NO_KEY, f);
        let copy = self.reserve_lpid_copy(index)?;
        let Some((x, ce)) = copy.filter(|(_, ce)| *ce <= k) else {
            self.reserve_unlatch(index, held)?;
            return Ok(());
        };
        let key = PageKey::Lpid(x);
        // The write, as D1's: the copy's latch is held throughout.
        let h = page::read_header(&held.bytes).map_err(|err| {
            raise(StoreError::Invalid(format!(
                "the header of the epoch copy of {key:?} does not decode, which the engine made \
                 (S-STORE §9.2): {err}"
            )))
        })?;
        if !key.admits(h.kind) || h.id != x {
            return Err(raise(StoreError::Invalid(format!(
                "the epoch copy of {key:?} carries kind {:?} and id {:#x}, which its key does not \
                 admit (S-STORE §9.2)",
                h.kind, h.id
            ))));
        }
        page::write_header(&mut held.bytes, h.kind, h.id, ce).map_err(raise)?;
        let crc = page::seal(&mut held.bytes).map_err(raise)?;
        let s = self.own(self.slots())?.alloc(self.file().as_ref())?;
        self.fire_wb(HookPoint::Step2CopyWrite, key, f);
        // Card A-3c-B, Work 5 (§9.2 item 5).
        self.poison.check()?;
        let ps = u64::from(self.page_size());
        let off = self.own(
            s.checked_mul(ps)
                .ok_or_else(|| StoreError::Invalid("a page write's offset passed u64".into())),
        )?;
        self.file()
            .write_at(off, &held.bytes)
            .map_err(|er| raise(StoreError::Env(er)))?;
        self.writeback().map_err(raise)?.list.append(
            &self.poison,
            ImageKey::Lpid(x),
            Ref {
                slot: s,
                epoch: ce,
                crc,
            },
        )?;
        self.fire_wb(HookPoint::ImageAppended, key, f);
        // The frame goes back: `Detached` under the mutex while the latch is
        // still held, the latch, then `Free` (§5.6 "Reserve").
        self.reserve_detach(index)?;
        self.reserve_unlatch(index, held)?;
        self.reserve_free(index)?;
        out.copies_written = out.copies_written.saturating_add(1);
        Ok(())
    }
}
