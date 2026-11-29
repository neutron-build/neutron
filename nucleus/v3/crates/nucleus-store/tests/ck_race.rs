//! Card A-3c-C-B's races on OS threads (Work 9.3 and 9.4; S-STORE §5.6
//! "Reserve": a claim "re-checks under it that the frame is still the epoch
//! copy it chose, and moves to the next-oldest copy if not, since its
//! candidate may be stale: another claim may have reused the frame", and the
//! draw's re-check of a frame another draw took): a claim whose candidate
//! another claim reused, and a draw whose candidate another draw took.
//!
//! Each test: one fixture (`wb_support::ckpt::ckpt_fixture`: `n` 3, `F` 46 at
//! the lowered floor, computed from R-1-memory §4.2's formula; fanout 4;
//! `slot_count` 600; epoch 1), `std::thread::scope`, A-3a's `Pauser` installed
//! with `set_hook`, so every pause names what each party holds there. The
//! controller records what it sees, releases every paused thread, joins, and
//! only then asserts; while a thread is paused it calls the pool only in ways
//! that cannot block on what that thread holds. When an event other than the
//! expected one comes, it records it, releases all and joins. No test waits on
//! time.
//!
//! Mutants: CLAIM-NO-RECHECK (`claim_stale_candidate`), DRAW-NO-RECHECK
//! (`reserve_draw_stale`).

mod buf_support;
mod wb_support;

use std::thread;

use buf_support::{Event, Pauser, spawn};
use nucleus_store::buf::{FrameId, HookPoint, ImageKey, PageKey, ReserveInfo, ReserveSlotInfo};
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::{ckpt_fixture, first_touch};
use wb_support::drive::slot_bytes;
use wb_support::{MARK, said};

/// The key with no page: what a draw's hook fires with.
const NO_KEY: PageKey = PageKey::Lpid(0);

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// Whether `e` is `Arrived(point, key, _)`.
fn arrived(e: &Event, point: HookPoint, key: PageKey) -> bool {
    matches!(e, Event::Arrived(p, k, _) if *p == point && *k == key)
}

/// The frame of an `Arrived` event.
fn frame_of(e: &Event) -> FrameId {
    match e {
        Event::Arrived(_, _, f) => *f,
        _ => FrameId(u32::MAX),
    }
}

/// A joined thread's answer: a panic of its own is an error of the test.
fn joined<T>(r: Result<T, Box<dyn std::any::Any + Send>>) -> Result<T, String> {
    r.map_err(|_| "a thread panicked".to_string())
}

/// `claim_stale_candidate` (card A-3c-C-B, Work 9.3; S-STORE §5.6 "Reserve":
/// "A claim that wins a copy's latch re-checks under it that the frame is
/// still the epoch copy it chose, and moves to the next-oldest copy if not,
/// since its candidate may be stale: another claim may have reused the
/// frame"): with the reserve full of copies of pages 1..5, T2's first touch of
/// page 7 is paused at `ClaimCandidate`, holding page 7's latch, its
/// candidate page 1's copy in frame `N`. T1's first touch of page 6 then
/// claims page 1's copy and installs page 6's in frame `N`. Released, T2's
/// `try_exclusive` wins frame `N`, its re-check finds page 6's copy, and it
/// claims page 2's. Mutant CLAIM-NO-RECHECK (T2 takes page 6's copy as page
/// 1's: K8's header check or the list's duplicate refusal is `Internal`,
/// which poisons).
#[test]
fn claim_stale_candidate() {
    claim_stale_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `claim_stale_candidate`'s controller.
fn claim_stale_case() -> Result<(), String> {
    // 9.2's fixture, with page 7 dirty at the flip as page 6 is: each of
    // their first touches needs the copy (S-STORE §5.6 "When it copies").
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5, 6, 7], &[], false)?;
    let n = pool.reserve_frames().start;
    if n != 41 {
        return Err(format!("N is {n}, not 41 at F 46 and R 5"));
    }
    let f_n = FrameId(n);
    // Copies of pages 1..5: the reserve is full, page 1's the oldest, in
    // frame `N`.
    for x in 1..=5u64 {
        let marker = u8::try_from(0xA0 + x).map_err(|_| "no marker byte")?;
        first_touch(&pool, lpid(x), marker).map_err(said)?;
    }
    let full = ReserveInfo {
        frames: 5,
        free: 0,
        copies: 5,
        taken: 0,
        detached: 0,
    };
    if pool.reserve_info().map_err(said)? != full {
        return Err("the reserve is not five copies".to_string());
    }
    let pz = Pauser::new();
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(HookPoint::ClaimCandidate, lpid(1));
    let (first, r_t1, r_t2) = thread::scope(|s| -> Result<_, String> {
        // T2: its first touch of page 7 claims the oldest copy, page 1's.
        let t2 = spawn(s, &pz, "T2", || {
            first_touch(&pool, lpid(7), 0xA7).map_err(said)
        });
        let first = pz.next_event();
        let mut r_t1 = None;
        if arrived(&first, HookPoint::ClaimCandidate, lpid(1)) {
            // T2 holds page 7's latch, paused before its try on frame `N`.
            // T1's first touch of page 6 runs to its end: it claims page 1's
            // copy, whose latch is free, and installs page 6's in frame `N`.
            let t1 = spawn(s, &pz, "T1", || {
                first_touch(&pool, lpid(6), 0xA6).map_err(said)
            });
            r_t1 = Some(t1.join());
            pz.release(HookPoint::ClaimCandidate, lpid(1));
        } else {
            pz.release_all();
        }
        let r_t2 = t2.join();
        Ok((first, r_t1, r_t2))
    })?;
    // T2 arrived at its candidate, frame `N`.
    assert!(
        arrived(&first, HookPoint::ClaimCandidate, lpid(1)),
        "{first:?}"
    );
    assert_eq!(frame_of(&first), f_n, "the candidate is frame N");
    joined(r_t1.ok_or("T1 did not run")?)?.map_err(|e| format!("T1's first touch: {e:?}"))?;
    joined(r_t2)?.map_err(|e| format!("T2's first touch: {e:?}"))?;
    // Both claimed copies reached the list, each with its epoch-1 content.
    let r1 = pool
        .image_record(ImageKey::Lpid(1))
        .map_err(said)?
        .ok_or("page 1's copy is not recorded")?;
    let r2 = pool
        .image_record(ImageKey::Lpid(2))
        .map_err(said)?
        .ok_or("page 2's copy is not recorded")?;
    for (r, marker, page) in [(r1, 0x81u8, 1u64), (r2, 0x82, 2)] {
        assert_eq!(r.epoch, 1, "page {page}'s record");
        let bytes = slot_bytes(&file, r.slot)?;
        assert_eq!(bytes.get(MARK).copied(), Some(marker), "page {page}");
    }
    // Frame `N` holds page 6's copy, the next frame page 7's.
    assert_eq!(
        pool.reserve_slot(0).map_err(said)?,
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(6),
            content_epoch: 1,
            seq: 5
        }
    );
    assert_eq!(
        pool.reserve_slot(1).map_err(said)?,
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(7),
            content_epoch: 1,
            seq: 6
        }
    );
    assert_eq!(pool.reserve_info().map_err(said)?, full);
    assert_eq!(pool.image_list_info().map_err(said)?.records, 2);
    assert_eq!(pool.poison().class(), None);
    Ok(())
}

/// `reserve_draw_stale` (card A-3c-C-B, Work 9.4; S-STORE §5.6 "Reserve": the
/// draw's re-check, DR3, of a frame another draw took between the look and
/// the latch): T2's first touch of page 2 is paused at `DrawCandidate`,
/// holding page 2's latch, its candidate frame `N`, `Free`. T1's first touch
/// of page 1 then draws frame `N` and installs page 1's copy. Released, T2's
/// re-check finds a copy and it draws frame `N + 1`. Mutant DRAW-NO-RECHECK
/// (T2 takes frame `N` and installs over page 1's copy, which is lost).
#[test]
fn reserve_draw_stale() {
    draw_stale_case().unwrap_or_else(|e| panic!("{e}"));
}

/// `reserve_draw_stale`'s controller.
fn draw_stale_case() -> Result<(), String> {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2], &[], false)?;
    let n = pool.reserve_frames().start;
    if n != 41 {
        return Err(format!("N is {n}, not 41 at F 46 and R 5"));
    }
    let f_n = FrameId(n);
    let pz = Pauser::new();
    pool.set_hook(Some(pz.hook()));
    pz.pause_at(HookPoint::DrawCandidate, NO_KEY);
    let (first, r_t1, r_t2) = thread::scope(|s| -> Result<_, String> {
        // T2: its first touch of page 2 draws the lowest free frame.
        let t2 = spawn(s, &pz, "T2", || {
            first_touch(&pool, lpid(2), 0xB2).map_err(said)
        });
        let first = pz.next_event();
        let mut r_t1 = None;
        if arrived(&first, HookPoint::DrawCandidate, NO_KEY) {
            // T2 holds page 2's latch, paused before its try on frame `N`.
            // T1's first touch of page 1 runs to its end: it draws frame
            // `N`, whose latch is free, and installs page 1's copy.
            let t1 = spawn(s, &pz, "T1", || {
                first_touch(&pool, lpid(1), 0xB1).map_err(said)
            });
            r_t1 = Some(t1.join());
            pz.release(HookPoint::DrawCandidate, NO_KEY);
        } else {
            pz.release_all();
        }
        let r_t2 = t2.join();
        Ok((first, r_t1, r_t2))
    })?;
    // T2 arrived at its candidate, frame `N`.
    assert!(
        arrived(&first, HookPoint::DrawCandidate, NO_KEY),
        "{first:?}"
    );
    assert_eq!(frame_of(&first), f_n, "the candidate is frame N");
    joined(r_t1.ok_or("T1 did not run")?)?.map_err(|e| format!("T1's first touch: {e:?}"))?;
    joined(r_t2)?.map_err(|e| format!("T2's first touch: {e:?}"))?;
    // Page 1's copy is in frame `N`, page 2's in the next.
    assert_eq!(
        pool.reserve_slot(0).map_err(said)?,
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(1),
            content_epoch: 1,
            seq: 0
        }
    );
    assert_eq!(
        pool.reserve_slot(1).map_err(said)?,
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(2),
            content_epoch: 1,
            seq: 1
        }
    );
    assert_eq!(
        pool.reserve_info().map_err(said)?,
        ReserveInfo {
            frames: 5,
            free: 3,
            copies: 2,
            taken: 0,
            detached: 0
        }
    );
    // Each copy holds its page's epoch-1 marker: claimed in order, each is
    // written to a slot that carries it.
    for (page, marker, index) in [(1u64, 0x81u8, 0u32), (2, 0x82, 1)] {
        let frame = pool
            .reserve_claim()
            .map_err(said)?
            .ok_or("a copy left to claim")?;
        assert_eq!(frame.index(), index, "page {page}'s copy's frame");
        frame.release_unused();
        let r = pool
            .image_record(ImageKey::Lpid(page))
            .map_err(said)?
            .ok_or("the copy is not recorded")?;
        assert_eq!(r.epoch, 1);
        let bytes = slot_bytes(&file, r.slot)?;
        assert_eq!(bytes.get(MARK).copied(), Some(marker), "page {page}");
    }
    assert_eq!(pool.poison().class(), None);
    Ok(())
}
