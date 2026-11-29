//! Card A-3c-C's single-threaded tests (Work 11.1, 11.2, 11.3, 11.5 and
//! 11.6): the epoch-copy reserve's frames set apart (BUF-RESERVE-APART), the
//! image-record list's rules (keyed apart, one record per page, at most `F`,
//! closed by `close`), the flip that opens it and refuses over records, the
//! bound `IMAGE_RECORD_BYTES` states, and the list's storage reserved at
//! open.
//!
//! Fixtures are A-3c's (`wb_support`: `PS` 4096, `wb_pool`, `min_f`,
//! `H_MIN_TEST`, the S3 driver `s1_flip`, `WbOracle`). Every number the
//! tests state is computed from R-1-memory, not asked of the build. A
//! refusal of the list is XX000 and poisons the store (S-STORE §9.2), so each
//! refusal runs on a fresh fixture. Nothing here reads a clock.
//!
//! Mutants: RESERVE-NOT-EXCLUDED, RESERVE-AT-FRONT-UNREPORTED
//! (`reserve_split`); LIST-DUPLICATE-ALLOWED, LIST-OVERFLOW-ALLOWED,
//! FLIP-NO-LIST, MAP-KEY-AS-LPID (`image_list_rules`);
//! ADVANCE-EPOCH-OVER-RECORDS (`flip_refuses_open_list`);
//! RECORD-BYTES-STALE (`image_record_bytes_bound`); LIST-ALLOC-LAZY
//! (`list_reserved_at_open`).
//!
//! Card A-3c-C-B's single-threaded tests (Work 9.1, 9.2, 9.5–9.9): the
//! reserve's draw, claim, install and release against an independent model
//! over every sequence of five ops (`reserve_table`), the claim's record
//! appended under its latch (`claim_record_under_latch`), step 2's data phase
//! (`data_phase_writes_and_adopts`, `data_phase_copies`,
//! `data_phase_skips_listed`), the copy predicate (`copy_predicate_table`)
//! and §5.2's previous-epoch write (`prev_epoch_mapleaf`,
//! `prev_epoch_record_under_latch`, `prev_epoch_older`; and
//! `evict_prev_epoch`, rewritten, in `wb_unit.rs`). Fixtures: `wb_support`'s
//! `ckpt_fixture` (card A-3c-C-B, Work 8). The claim's, the data phase's and
//! the previous-epoch write's tests also read back, frame by frame, the hooks
//! each step fired (card A-3c-C-B, Work 7's table, in Work 3.2's, 5a's and
//! 6's order), and `reserve_table` ends by Work 4's clause for a pool built
//! with `Pool::new`.
//!
//! Mutants (card A-3c-C-B): DRAW-TAKES-COPY, CLAIM-NOT-OLDEST,
//! INSTALL-OVER-COPY (`reserve_table`); CLAIM-RECORD-AFTER-RELEASE,
//! CLAIM-NOT-REGISTERED, CLAIM-UNLINK-BEFORE-RECORD
//! (`claim_record_under_latch`); DATA-PHASE-NO-ADOPT, DATA-PHASE-PICKS-CLEAN
//! (`data_phase_writes_and_adopts`); DATA-PHASE-ADOPTS-COPY,
//! DATA-PHASE-SKIPS-COPIES, DATA-PHASE-WRITES-MAP-COPY (`data_phase_copies`);
//! COPY-PREDICATE-CLEAN-LPID (`copy_predicate_table`); PREV-EPOCH-NO-RECORD
//! (`evict_prev_epoch`, `prev_epoch_mapleaf`); PREV-EPOCH-RECORD-AFTER-RELEASE
//! (`prev_epoch_record_under_latch`); PREV-EPOCH-OLDER-RECORDED
//! (`prev_epoch_older`).

mod wb_support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use nucleus_env::File;
use nucleus_store::StoreError;
use nucleus_store::buf::{
    DataPhase, EvictOutcome, FrameId, FrameState, H_MIN, Hold, HookPoint, IMAGE_RECORD_BYTES,
    ImageKey, ImageListInfo, MapPinInfo, PageKey, Pool, PoolConfig, PoolStats, Record,
    ReserveFrame, ReserveInfo, ReserveSlotInfo, SlotUse,
};
use nucleus_store::latch::Holders;
use nucleus_store::meta::Ref;
use nucleus_store::page::Kind;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::ckpt::{ckpt_fixture, first_touch, pin_and_drop};
use wb_support::drive::{
    epoch_written_at, evict, evict_out, s1_flip, s3_new_page, s3_touch, slot_bytes,
};
use wb_support::fail::{assert_class, class_of, is_stopped};
use wb_support::file::WbFile;
use wb_support::oracle::WbOracle;
use wb_support::{H_MIN_TEST, MARK, PS, f_min, frame_of, min_f, pin, said, wb_pool, wb_pool_on};

/// The key of an LPID.
fn lpid(x: u64) -> nucleus_store::buf::PageKey {
    nucleus_store::buf::PageKey::Lpid(x)
}

/// The key of a MapLeaf.
fn mapleaf(i: u64) -> nucleus_store::buf::PageKey {
    nucleus_store::buf::PageKey::MapLeaf(i)
}

/// A home a probe lists: `(slot, 1, slot)`, distinct per slot.
fn home(slot: u64) -> Ref {
    Ref {
        slot,
        epoch: 1,
        crc: u32::try_from(slot).unwrap_or(u32::MAX),
    }
}

/// A write-back pool of `frames` frames at the lowered floor, fanout 4,
/// `slot_count` 600, epoch 1.
fn pool(frames: u32) -> Result<Pool<WbFile, StdPrimitives>, String> {
    let (_file, pool) = wb_pool::<StdPrimitives>(frames, 4, 600, 1, H_MIN_TEST)?;
    Ok(pool)
}

/// Fail unless `r` is a refusal of the image-record list: `Err(Internal)`,
/// class XX000, with the store marked (`what` names the call).
fn refused_internal<T: std::fmt::Debug>(
    what: &str,
    r: &Result<T, StoreError>,
    pool: &Pool<WbFile, StdPrimitives>,
) -> Result<(), String> {
    if !matches!(r, Err(StoreError::Internal(_))) {
        return Err(format!("{what} answered {r:?}, not Internal"));
    }
    assert_class(what, r, Sqlstate::InternalError)?;
    if pool.poison().class() != Some(Sqlstate::InternalError) {
        return Err(format!("{what}: the store is not marked XX000"));
    }
    Ok(())
}

/// `R_EPOCH` of a pool of `frames` frames for `n` callers at height floor
/// `h_min` (R-1-memory §4.3): `R_EPOCH_min + ⌊(F − F_min) / 32⌋`, with
/// `R_EPOCH_min = n + s + 1`, `s = 1` and `n_s = 0`, and `F_min` from
/// R-1-memory §4.2. Computed here, not asked of the build.
fn r_epoch(n: u32, frames: u32, h_min: u32) -> u32 {
    let floor = u64::from(f_min(n, h_min));
    let slope = (u64::from(frames) - floor) / 32;
    u32::try_from(u64::from(n) + 2 + slope).unwrap_or(u32::MAX)
}

/// `reserve_split` (card A-3c-C, Work 11.1; BUF-RESERVE-APART; S-STORE §5.6
/// "Reserve"; R-1-memory §4.3): a write-back pool's last `R_EPOCH` frames
/// are `Reserved` from construction, on no free list, in no page table and
/// under no clock, and stay so while the pool is used; a pool built with
/// `Pool::new` sets none apart. Mutants RESERVE-NOT-EXCLUDED (every frame
/// free: `stats()` and `frame_info` fail it) and
/// RESERVE-AT-FRONT-UNREPORTED (`reserve_frames()` answers `0..R`).
#[test]
fn reserve_split() {
    // Below the build's minimum `R = R_EPOCH_min = n + 2`: 3, 4 and 5 at the
    // fixtures' `F` = 18, 32 and 46, so `N` = 15, 28 and 41.
    for (n, want_r, want_n) in [(1u32, 3u32, 15u32), (2, 4, 28), (3, 5, 41)] {
        let f = min_f(n);
        let r = n + 2;
        assert_eq!(
            (r, r_epoch(n, f, H_MIN_TEST), f - r),
            (want_r, want_r, want_n),
            "n {n}"
        );
        let pool = pool(f).unwrap();
        assert_eq!(pool.reserve_frames(), want_n..f, "n {n}");
        // The whole tuple, destructured with no `..`.
        let PoolStats {
            frames,
            free,
            reserved,
            loading,
            resident,
            orphan,
            reads: _,
            buckets: _,
            evictions: _,
            clock_hand: _,
            unpin_waiters: _,
        } = pool.stats().unwrap();
        assert_eq!(
            (frames, free, reserved, loading, resident, orphan),
            (f, want_n, want_r, 0, 0, 0),
            "n {n}"
        );
        for fr in want_n..f {
            let info = pool.frame_info(FrameId(fr)).unwrap();
            assert_eq!(
                (info.state, info.key, info.pins),
                (FrameState::Reserved, None, 0),
                "n {n}, frame {fr}"
            );
            assert!(
                pool.pin_frame(FrameId(fr)).unwrap().is_none(),
                "n {n}, frame {fr}"
            );
            assert!(
                pool.try_victim(FrameId(fr)).unwrap().is_none(),
                "n {n}, frame {fr}"
            );
        }
        // `F` pages, each dropped where it stood: the evictions among them
        // are ordinary frames' alone.
        for i in 0..f {
            let (x, p) =
                wb_support::drive::s3_new_page(&pool, u8::try_from(i + 1).unwrap_or(u8::MAX))
                    .unwrap();
            assert_eq!(x, u64::from(i) + 1, "n {n}, page {i}");
            drop(p);
        }
        for i in 0..f {
            if let Some(fr) = pool.frame_of(lpid(u64::from(i) + 1)).unwrap() {
                assert!(
                    fr.0 < want_n,
                    "n {n}: LPID {} is in reserve frame {fr:?}",
                    i + 1
                );
            }
        }
        for i in 0..=u64::from(f / 4 + 1) {
            if let Some(fr) = pool.frame_of(mapleaf(i)).unwrap() {
                assert!(
                    fr.0 < want_n,
                    "n {n}: MapLeaf {i} is in reserve frame {fr:?}",
                );
            }
        }
        for fr in want_n..f {
            let info = pool.frame_info(FrameId(fr)).unwrap();
            assert_eq!(
                (info.state, info.key, info.pins),
                (FrameState::Reserved, None, 0),
                "n {n}, frame {fr} after use"
            );
        }
        let st = pool.stats().unwrap();
        assert_eq!((st.frames, st.reserved), (f, want_r), "n {n}, after use");
        // The `i`th reserve frame is `N + i`; one past the reserve is
        // refused (last: the refusal marks the store).
        for i in 0..want_r {
            assert_eq!(pool.reserve_frame(i).unwrap(), FrameId(want_n + i), "n {n}");
        }
        let refused = pool.reserve_frame(want_r);
        assert!(
            matches!(&refused, Err(StoreError::Invalid(_))),
            "n {n}: {refused:?}"
        );
    }
    // At the build's minimum (`n` 3 at `H_min` 5, `F` 94) `R_EPOCH` is
    // `R_EPOCH_min`, 5: the reserve is `89..94`.
    let f = f_min(3, H_MIN);
    assert_eq!(f, 94);
    assert_eq!(r_epoch(3, f, H_MIN), 5);
    let pool = pool_at(f, H_MIN).unwrap();
    assert_eq!(pool.reserve_frames(), 89..94);
    let st = pool.stats().unwrap();
    assert_eq!((st.free, st.reserved), (89, 5));
    // A pool built with `Pool::new` sets no frame apart, at its minimum...
    let file = std::sync::Arc::new(WbFile::new().unwrap());
    let plain = Pool::new(
        std::sync::Arc::clone(&file),
        PoolConfig {
            frames: f_min(1, H_MIN),
            page_size: PS,
            callers: 1,
        },
    )
    .unwrap();
    let f = plain.frames();
    assert_eq!(plain.reserve_frames(), f..f);
    assert_eq!(plain.stats().unwrap().reserved, 0);
    // ... and its test twin (3 frames, 2 callers): `3..3`.
    let twin = Pool::new_below_minimum_for_tests(
        file,
        PoolConfig {
            frames: 3,
            page_size: PS,
            callers: 2,
        },
    )
    .unwrap();
    assert_eq!(twin.reserve_frames(), 3..3);
}

/// A write-back pool of `frames` frames for the callers whose `F_min` at
/// height floor `h_min` it is: through `Pool::with_writeback` when the
/// build's own minimum allows it, else its twin for tests.
fn pool_at(frames: u32, h_min: u32) -> Result<Pool<WbFile, StdPrimitives>, String> {
    let (_file, pool) = wb_pool::<StdPrimitives>(frames, 4, 600, 1, h_min)?;
    Ok(pool)
}

/// `image_list_rules` (card A-3c-C, Work 11.2; §13 step 0 item 2, §13 step
/// 2, §5.7): the list is closed until a flip opens it; an LPID's record and
/// a map page's are keyed apart and each answers its own home; a second
/// record for a page is refused; `F` records are held and the `F + 1`th is
/// refused; `close` empties the list and a later flip opens it again. Each
/// refusal is `Internal`, class `InternalError`, and marks the store, so
/// each runs on a fresh fixture. Mutants LIST-DUPLICATE-ALLOWED,
/// LIST-OVERFLOW-ALLOWED, FLIP-NO-LIST (the list is `None` after a flip),
/// MAP-KEY-AS-LPID (the map key is the LPID's: refused as a second record).
#[test]
fn image_list_rules() {
    let f = min_f(1);
    assert_eq!(f, 18);
    // Before any flip the list is open for no image.
    {
        let pool = pool(f).unwrap();
        assert_eq!(
            pool.image_list_info().unwrap(),
            ImageListInfo {
                image: None,
                records: 0,
                in_flight: 0
            }
        );
        let probe = pool.image_list_probe().unwrap();
        let refused = probe.append(ImageKey::Lpid(5), home(3));
        refused_internal("an append before any flip", &refused, &pool).unwrap();
    }
    // After a flip: open for image 1; two keyed-apart records, each with its
    // own home.
    {
        let pool = pool(f).unwrap();
        assert_eq!(s1_flip(&pool).unwrap(), 2);
        assert_eq!(
            pool.image_list_info().unwrap(),
            ImageListInfo {
                image: Some(1),
                records: 0,
                in_flight: 0
            }
        );
        let probe = pool.image_list_probe().unwrap();
        probe.append(ImageKey::Lpid(5), home(3)).unwrap();
        probe.append(ImageKey::map(0, 5), home(4)).unwrap();
        assert_eq!(pool.image_record(ImageKey::Lpid(5)).unwrap(), Some(home(3)));
        assert_eq!(
            pool.image_record(ImageKey::map(0, 5)).unwrap(),
            Some(home(4))
        );
        assert_eq!(pool.image_record(ImageKey::Lpid(6)).unwrap(), None);
        assert_eq!(pool.image_record(ImageKey::map(1, 5)).unwrap(), None);
        assert_eq!(
            pool.image_list_info().unwrap(),
            ImageListInfo {
                image: Some(1),
                records: 2,
                in_flight: 0
            }
        );
        // A second record for a page the list already holds.
        let refused = probe.append(ImageKey::Lpid(5), home(7));
        refused_internal("a second record for Lpid(5)", &refused, &pool).unwrap();
    }
    // `F` distinct records, then the `F + 1`th.
    {
        let pool = pool(f).unwrap();
        assert_eq!(s1_flip(&pool).unwrap(), 2);
        let probe = pool.image_list_probe().unwrap();
        for i in 0..u64::from(f) {
            let key = if i % 2 == 0 {
                ImageKey::Lpid(i + 1)
            } else {
                ImageKey::map(0, i + 1)
            };
            probe.append(key, home(3 + i)).unwrap();
        }
        assert_eq!(
            pool.image_list_info().unwrap(),
            ImageListInfo {
                image: Some(1),
                records: f,
                in_flight: 0
            }
        );
        for i in 0..u64::from(f) {
            let key = if i % 2 == 0 {
                ImageKey::Lpid(i + 1)
            } else {
                ImageKey::map(0, i + 1)
            };
            assert_eq!(
                pool.image_record(key).unwrap(),
                Some(home(3 + i)),
                "record {i}"
            );
        }
        let refused = probe.append(ImageKey::Lpid(100), home(90));
        refused_internal("the F + 1th record", &refused, &pool).unwrap();
        // The refusal is the bound's own: nothing was appended, and the list
        // still holds `F` records (a report, which a marked store answers).
        assert_eq!(
            pool.image_list_info().unwrap().records,
            f,
            "after the F + 1th"
        );
    }
    // `close` empties the list; a second flip re-opens it for image 2.
    {
        let pool = pool(f).unwrap();
        assert_eq!(s1_flip(&pool).unwrap(), 2);
        let probe = pool.image_list_probe().unwrap();
        probe.append(ImageKey::Lpid(5), home(3)).unwrap();
        probe.close().unwrap();
        assert_eq!(pool.image_record(ImageKey::Lpid(5)).unwrap(), None);
        assert_eq!(
            pool.image_list_info().unwrap(),
            ImageListInfo {
                image: None,
                records: 0,
                in_flight: 0
            }
        );
        assert_eq!(s1_flip(&pool).unwrap(), 3);
        assert_eq!(
            pool.image_list_info().unwrap(),
            ImageListInfo {
                image: Some(2),
                records: 0,
                in_flight: 0
            }
        );
    }
}

/// `flip_refuses_open_list` (card A-3c-C, Work 11.3; §13 step 0 item 2; §13:
/// "At most one checkpoint runs at a time"): a flip over a list that holds
/// records is refused, XX000, and the epoch does not move; two flips with
/// nothing listed between both succeed. Mutant ADVANCE-EPOCH-OVER-RECORDS.
#[test]
fn flip_refuses_open_list() {
    let f = min_f(1);
    let (file, pool) = wb_pool::<StdPrimitives>(f, 4, 600, 1, H_MIN_TEST).unwrap();
    // A home the oracle names: no page is written, the probe only lists.
    let oracle = WbOracle::new(PS, 600, 1);
    let r = Ref {
        slot: oracle.predict_alloc(),
        epoch: 1,
        crc: 0x1234_5678,
    };
    assert_eq!(s1_flip(&pool).unwrap(), 2);
    pool.image_list_probe()
        .unwrap()
        .append(ImageKey::Lpid(1), r)
        .unwrap();
    assert!(file.writes().is_empty(), "the probe wrote no page");
    let refused = s1_flip(&pool);
    refused_internal("a flip over a listed record", &refused, &pool).unwrap();
    assert_eq!(pool.epoch().unwrap(), 2, "the epoch did not move");
    // A second fixture: nothing listed between two flips.
    let (_file, pool) = wb_pool::<StdPrimitives>(f, 4, 600, 1, H_MIN_TEST).unwrap();
    assert_eq!(s1_flip(&pool).unwrap(), 2);
    assert_eq!(s1_flip(&pool).unwrap(), 3);
    assert_eq!(pool.image_list_info().unwrap().image, Some(2));
}

/// `image_record_bytes_bound` (card A-3c-C, Work 11.5; R-1-memory §4.1,
/// §12): `IMAGE_RECORD_BYTES` is an upper bound, on every target, of one
/// record and its share of the list's index (a link and a bucket head).
/// Mutant RECORD-BYTES-STALE (24 bytes).
#[test]
fn image_record_bytes_bound() {
    assert!(
        core::mem::size_of::<Record>() + 2 * core::mem::size_of::<Option<u32>>()
            <= usize::try_from(IMAGE_RECORD_BYTES).unwrap(),
        "Record is {} bytes, the index share {}",
        core::mem::size_of::<Record>(),
        2 * core::mem::size_of::<Option<u32>>()
    );
}

/// `list_reserved_at_open` (card A-3c-C, Work 11.6; §5.7: "reserved at open
/// (R-1), so a checkpoint allocates none of it"; §15's allocation variant of
/// `t_step2_waits_for_claimed_copy`): with the allocation seam's flag set
/// after open, a flip and three appends succeed, so the list allocated
/// nothing after open. Mutant LIST-ALLOC-LAZY (53200 at the first append).
#[test]
fn list_reserved_at_open() {
    let f = min_f(1);
    let (_file, pool) = wb_pool::<StdPrimitives>(f, 4, 600, 1, H_MIN_TEST).unwrap();
    pool.set_fail_alloc_after_open(true).unwrap();
    assert_eq!(s1_flip(&pool).unwrap(), 2);
    let probe = pool.image_list_probe().unwrap();
    probe.append(ImageKey::Lpid(1), home(3)).unwrap();
    probe.append(ImageKey::Lpid(2), home(4)).unwrap();
    probe.append(ImageKey::map(0, 1), home(5)).unwrap();
    assert_eq!(pool.image_list_info().unwrap().records, 3);
}

/// `image_key_hash` (card A-3c-C, Work 4.1): the key's hash and order as the
/// card states them, computed here from its text.
#[test]
fn image_key_hash() {
    /// The card's hash, written from its text: `(0x5bd1_e995, x)` for an
    /// LPID, `(level + 1, index)` for a map key; `v ^ t.rotate_left(32)`
    /// through MurmurHash3's 64-bit finaliser.
    fn want(key: &ImageKey) -> u64 {
        let (t, v) = match *key {
            ImageKey::Lpid(x) => (0x5bd1_e995u64, x),
            ImageKey::Map { level, index } => (u64::from(level) + 1, index),
        };
        let mut h = v ^ t.rotate_left(32);
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^= h >> 33;
        h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        h ^= h >> 33;
        h
    }
    for key in [
        ImageKey::Lpid(0),
        ImageKey::Lpid(5),
        ImageKey::Lpid(u64::MAX),
        ImageKey::map(0, 5),
        ImageKey::map(1, 5),
        ImageKey::map(255, 1 << 55),
    ] {
        assert_eq!(key.hash64(), want(&key), "{key:?}");
    }
    // The derived order puts every `Lpid` before every `Map`, whatever
    // their numbers, and the two never compare equal.
    for (a, b) in [
        (ImageKey::Lpid(u64::MAX), ImageKey::map(0, 0)),
        (ImageKey::Lpid(5), ImageKey::map(0, 5)),
    ] {
        assert!(a < b, "{a:?} < {b:?}");
        assert_ne!(a, b);
        assert_ne!(a.hash64(), b.hash64(), "{a:?} and {b:?} hash apart");
    }
    assert_eq!(ImageKey::map(0, 5), ImageKey::Map { level: 0, index: 5 });
    assert!(ImageKey::map(0, 5) < ImageKey::map(1, 0));
}

/// `image_list_seams` (card A-3c-C, Work 4.3 and 4.4): the register's two
/// refusals, its count, and what `close` does to it; and the three calls
/// that need write-back refuse a pool built with `Pool::new` with
/// `Invalid`, XX000. Each refusal runs on a fresh fixture, since it marks.
#[test]
fn image_list_seams() {
    let f = min_f(1);
    // `n` 1: the register has `threads + 1` = 2 entries.
    {
        let pool = pool(f).unwrap();
        assert_eq!(s1_flip(&pool).unwrap(), 2);
        let probe = pool.image_list_probe().unwrap();
        probe.register(FrameId(3)).unwrap();
        assert_eq!(pool.image_list_info().unwrap().in_flight, 1);
        probe.register(FrameId(4)).unwrap();
        assert_eq!(pool.image_list_info().unwrap().in_flight, 2);
        let refused = probe.register(FrameId(5));
        refused_internal(
            "a registration past the register's entries",
            &refused,
            &pool,
        )
        .unwrap();
    }
    // A deregistration of a frame not registered.
    {
        let pool = pool(f).unwrap();
        let probe = pool.image_list_probe().unwrap();
        let refused = probe.deregister(FrameId(3));
        refused_internal("a deregistration of an unregistered frame", &refused, &pool).unwrap();
    }
    // In and out, in again; then a frame that is not in.
    {
        let pool = pool(f).unwrap();
        assert_eq!(s1_flip(&pool).unwrap(), 2);
        let probe = pool.image_list_probe().unwrap();
        probe.register(FrameId(3)).unwrap();
        probe.deregister(FrameId(3)).unwrap();
        assert_eq!(pool.image_list_info().unwrap().in_flight, 0);
        probe.register(FrameId(3)).unwrap();
        probe.append(ImageKey::Lpid(1), home(3)).unwrap();
        assert_eq!(
            pool.image_list_info().unwrap(),
            ImageListInfo {
                image: Some(1),
                records: 1,
                in_flight: 1
            }
        );
        let refused = probe.deregister(FrameId(4));
        refused_internal(
            "a deregistration of a frame not in the register",
            &refused,
            &pool,
        )
        .unwrap();
    }
    // `close` empties the register with the records.
    {
        let pool = pool(f).unwrap();
        assert_eq!(s1_flip(&pool).unwrap(), 2);
        let probe = pool.image_list_probe().unwrap();
        probe.register(FrameId(3)).unwrap();
        probe.register(FrameId(4)).unwrap();
        probe.append(ImageKey::Lpid(1), home(3)).unwrap();
        probe.close().unwrap();
        assert_eq!(
            pool.image_list_info().unwrap(),
            ImageListInfo {
                image: None,
                records: 0,
                in_flight: 0
            }
        );
    }
    // A pool built with `Pool::new`: no list, so each call refuses.
    let fresh = || {
        Pool::new_below_minimum_for_tests(
            std::sync::Arc::new(WbFile::new().unwrap()),
            PoolConfig {
                frames: 3,
                page_size: PS,
                callers: 2,
            },
        )
        .unwrap()
    };
    let pool = fresh();
    let refused = pool.image_record(ImageKey::Lpid(1)).map(|_| ());
    assert!(
        matches!(&refused, Err(StoreError::Invalid(_))),
        "{refused:?}"
    );
    assert_eq!(class_of::<()>(&refused), Some(Sqlstate::InternalError));
    let pool = fresh();
    let refused = pool.image_list_info().map(|_| ());
    assert!(
        matches!(&refused, Err(StoreError::Invalid(_))),
        "{refused:?}"
    );
    let pool = fresh();
    let refused = pool.image_list_probe().map(|_| ());
    assert!(
        matches!(&refused, Err(StoreError::Invalid(_))),
        "{refused:?}"
    );
    let pool = fresh();
    let refused = pool.set_fail_alloc_after_open(true);
    assert!(
        matches!(&refused, Err(StoreError::Invalid(_))),
        "{refused:?}"
    );
}

// ------------------------------------------------------ card A-3c-C-B

/// A test mutex guard, recovered from poison.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The hooks that fired, frame by frame and in order, while a test ran the
/// store (card A-3c-C-B, Work 7's table): installed after the fixture, read
/// back once the run ended. Each frame's points are the order Work 6 and
/// Work 3.2 state for it. Report only; nothing waits.
#[derive(Clone)]
struct Trace {
    seen: Arc<Mutex<Vec<(FrameId, HookPoint)>>>,
}

impl Trace {
    /// Install the recording hook on `pool`.
    fn on(pool: &Pool<WbFile, StdPrimitives>) -> Trace {
        let seen = Arc::new(Mutex::new(Vec::new()));
        {
            let seen = Arc::clone(&seen);
            pool.set_hook(Some(Arc::new(move |point, _key, frame| {
                lock(&seen).push((frame, point));
            })));
        }
        Trace { seen }
    }

    /// The points that fired for `f`, in order.
    fn of(&self, f: FrameId) -> Vec<HookPoint> {
        lock(&self.seen)
            .iter()
            .filter(|(at, _)| *at == f)
            .map(|(_, point)| *point)
            .collect()
    }
}

/// Run `body` on every sequence of `alphabet` symbols (each `0..alphabet`) of
/// length 1 to `max_len`.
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

/// The alphabet of `reserve_table` (card A-3c-C-B, Work 9.1): `Draw`,
/// `Claim`, `Install(t)` for `t` in 1..=3, and `Release`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    /// [`Pool::reserve_draw`].
    Draw,
    /// [`Pool::reserve_claim`].
    Claim,
    /// Install a copy of `Lpid(t)` into the newest held frame.
    Install(u64),
    /// Release the newest held frame.
    Release,
}

impl Op {
    /// The op of a digit: 0 draw, 1 claim, 2–4 install of pages 1–3, 5
    /// release.
    fn of(digit: u8) -> Op {
        match digit {
            0 => Op::Draw,
            1 => Op::Claim,
            2 => Op::Install(1),
            3 => Op::Install(2),
            4 => Op::Install(3),
            _ => Op::Release,
        }
    }
}

/// One slot of `reserve_table`'s model (card A-3c-C-B, Work 9.1): `Free`,
/// `Copy(key, seq)` or `Taken`; and the state a claim whose record the list
/// refuses leaves, which is K6's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MS {
    /// On no page's account.
    Free,
    /// A page's copy, by the page's LPID and the install's sequence number.
    Copy(u64, u64),
    /// Drawn or claimed, held.
    Taken,
    /// A copy a claim took and whose record the list refused.
    Claiming(u64, u64),
}

/// `reserve_table`'s model, written from S-STORE §5.6 "Reserve" as Work 3
/// restates it and from nothing in `reserve.rs`: a draw takes the lowest
/// `Free` index; a claim takes the `Copy` with the least `seq`, writes it to
/// the slot the oracle names and lists its record at epoch 1; an install
/// makes the newest held frame the key's copy with the next `seq`, and is
/// refused if the key has a copy; a claim of a key the list already records
/// is refused; after a refusal every later op is stopped; a release frees.
#[derive(Debug, Clone)]
struct Model {
    slots: Vec<MS>,
    next_seq: u64,
    /// The held frames, the newest last.
    held: Vec<usize>,
    /// The listed records: the page's LPID to its slot.
    records: BTreeMap<u64, u64>,
    stopped: bool,
}

impl Model {
    /// A fresh reserve of `frames` frames.
    fn new(frames: u32) -> Model {
        Model {
            slots: vec![MS::Free; frames as usize],
            next_seq: 0,
            held: Vec::new(),
            records: BTreeMap::new(),
            stopped: false,
        }
    }

    /// The counters, as [`ReserveInfo`] reports them.
    fn info(&self) -> (u32, u32, u32, u32, u32) {
        let mut free = 0;
        let mut copies = 0;
        let mut taken = 0;
        for s in &self.slots {
            match s {
                MS::Free => free += 1,
                MS::Copy(..) => copies += 1,
                MS::Taken | MS::Claiming(..) => taken += 1,
            }
        }
        (self.slots.len() as u32, free, copies, taken, 0)
    }

    /// Slot `i`, as [`Pool::reserve_slot`] reports it.
    fn slot(&self, i: u32) -> ReserveSlotInfo {
        match self.slots[i as usize] {
            MS::Free => ReserveSlotInfo::Free,
            MS::Copy(key, seq) => ReserveSlotInfo::Copy {
                key: ImageKey::Lpid(key),
                content_epoch: 1,
                seq,
            },
            MS::Taken => ReserveSlotInfo::Taken,
            MS::Claiming(key, seq) => ReserveSlotInfo::Claiming {
                key: ImageKey::Lpid(key),
                content_epoch: 1,
                seq,
            },
        }
    }

    /// The lowest `Free` index.
    fn lowest_free(&self) -> Option<usize> {
        self.slots.iter().position(|s| *s == MS::Free)
    }

    /// A draw: the lowest `Free` index, which becomes held, or `None`.
    fn draw(&mut self) -> Option<usize> {
        let i = self.lowest_free()?;
        self.slots[i] = MS::Taken;
        self.held.push(i);
        Some(i)
    }

    /// The `Copy` with the least `seq`: its slot, key and `seq`.
    fn oldest(&self) -> Option<(usize, u64, u64)> {
        self.slots
            .iter()
            .enumerate()
            .fold(None, |best, (i, s)| match s {
                MS::Copy(key, seq) => match best {
                    Some((_, _, b)) if b <= *seq => best,
                    _ => Some((i, *key, *seq)),
                },
                _ => best,
            })
    }

    /// A claim: `Ok(None)` with no copy to take; `Ok(Some(slot))` when it
    /// took one and listed its record at the slot the oracle names; `Err`
    /// where the list refuses a second record for the key, after which every
    /// later op is stopped and the slot is left as K6 made it.
    fn claim(&mut self, oracle: &mut WbOracle) -> Result<Option<usize>, &'static str> {
        let Some((i, key, seq)) = self.oldest() else {
            return Ok(None);
        };
        if self.records.contains_key(&key) {
            self.slots[i] = MS::Claiming(key, seq);
            self.stopped = true;
            return Err("the list already records the key");
        }
        let slot = oracle.predict_alloc();
        oracle.wrote(Kind::Leaf as u8, key, slot, 1);
        self.records.insert(key, slot);
        self.slots[i] = MS::Taken;
        self.held.push(i);
        Ok(Some(i))
    }

    /// An install into the newest held frame: `Ok(false)` when none is held
    /// (the op is skipped), `Ok(true)` when the copy is installed with the
    /// next `seq`, `Err` when the key has a copy, which is refused and stops
    /// the sequence, the frame going back to the reserve as a dropped one
    /// does.
    fn install(&mut self, t: u64) -> Result<bool, &'static str> {
        let Some(i) = self.held.pop() else {
            return Ok(false);
        };
        if self
            .slots
            .iter()
            .any(|s| matches!(s, MS::Copy(k, _) | MS::Claiming(k, _) if *k == t))
        {
            self.slots[i] = MS::Free;
            self.stopped = true;
            return Err("the key has a copy");
        }
        self.slots[i] = MS::Copy(t, self.next_seq);
        self.next_seq += 1;
        Ok(true)
    }

    /// A release of the newest held frame: whether one was held.
    fn release(&mut self) -> bool {
        let Some(i) = self.held.pop() else {
            return false;
        };
        self.slots[i] = MS::Free;
        true
    }
}

/// What `reserve_table` compares after every op (card A-3c-C-B, Work 9.1):
/// the reserve's counters, each slot, and the three pages' records.
fn check_table(
    pool: &Pool<WbFile, StdPrimitives>,
    file: &WbFile,
    model: &Model,
    what: &str,
) -> Result<(), String> {
    // The whole struct, destructured with no `..`.
    let ReserveInfo {
        frames,
        free,
        copies,
        taken,
        detached,
    } = pool.reserve_info().map_err(said)?;
    let want = model.info();
    if (frames, free, copies, taken, detached) != want {
        return Err(format!(
            "{what}: reserve_info is ({frames}, {free}, {copies}, {taken}, {detached}), not {want:?}"
        ));
    }
    for i in 0..model.slots.len() {
        let got = pool.reserve_slot(i as u32).map_err(said)?;
        let want = model.slot(i as u32);
        if got != want {
            return Err(format!(
                "{what}: reserve_slot({i}) is {got:?}, not {want:?}"
            ));
        }
    }
    for t in 1..=3u64 {
        let got = pool.image_record(ImageKey::Lpid(t)).map_err(said)?;
        match (got, model.records.get(&t).copied()) {
            (None, None) => {}
            (Some(r), Some(slot)) => {
                if (r.slot, r.epoch) != (slot, 1) {
                    return Err(format!(
                        "{what}: the record of Lpid({t}) names slot {} at epoch {}, not slot \
                         {slot} at epoch 1",
                        r.slot, r.epoch
                    ));
                }
                let bytes = slot_bytes(file, slot)?;
                nucleus_store::page::verify(&bytes, &r, t).map_err(said)?;
            }
            (got, want) => {
                return Err(format!(
                    "{what}: the record of Lpid({t}) is {got:?}, not {want:?}"
                ));
            }
        }
    }
    Ok(())
}

/// One sequence of `reserve_table` on a fresh fixture (card A-3c-C-B, Work
/// 9.1): `n` 1, `F` 18 (`R` 3), fanout 4, `slot_count` 600; pages 1..6 dirty
/// at the flip. Each op runs on the pool and on the model, an op with no
/// held frame where it needs one is skipped by both, and after every op the
/// reserve and the list are compared with the model.
fn reserve_table_sequence(file: &Arc<WbFile>, ops: &[u8]) -> Result<(), String> {
    // Below the minimum `R = R_EPOCH_min = n + s + 1` is 3 at `n` 1, `s` 1,
    // so `N` is 15.
    const R: u32 = 3;
    const N: u32 = 15;
    let pool = wb_pool_on::<StdPrimitives>(Arc::clone(file), 18, 4, 600, 1, H_MIN_TEST)?;
    for x in 1..=6u64 {
        let marker = u8::try_from(0x10 + x).map_err(|_| "no marker byte")?;
        let (_, p) = s3_new_page(&pool, marker).map_err(said)?;
        drop(p);
    }
    if s1_flip(&pool).map_err(said)? != 2 {
        return Err("the fixture's flip gave another epoch than 2".to_string());
    }
    let fresh = ReserveInfo {
        frames: R,
        free: R,
        copies: 0,
        taken: 0,
        detached: 0,
    };
    if pool.reserve_frames() != (N..18) || pool.reserve_info().map_err(said)? != fresh {
        return Err("the fixture's reserve is not three free frames at 15..18".to_string());
    }
    // The hook log: which frames a draw tried.
    let tried: Arc<Mutex<Vec<FrameId>>> = Arc::new(Mutex::new(Vec::new()));
    {
        let tried = Arc::clone(&tried);
        pool.set_hook(Some(Arc::new(move |point, _key, frame| {
            if point == HookPoint::DrawCandidate {
                lock(&tried).push(frame);
            }
        })));
    }
    let mut model = Model::new(R);
    let mut oracle = WbOracle::new(PS, 600, 1);
    let mut held: Vec<ReserveFrame<'_, WbFile, StdPrimitives>> = Vec::new();
    for (at, &digit) in ops.iter().enumerate() {
        let what = format!("sequence {ops:?}, op {at}");
        let tried_before = lock(&tried).len();
        match Op::of(digit) {
            Op::Draw => {
                // A stopped model changes no more.
                let free = if model.stopped {
                    None
                } else {
                    model.lowest_free()
                };
                let want = if model.stopped { None } else { model.draw() };
                let got = pool.reserve_draw();
                match (model.stopped, got) {
                    (true, got) => {
                        if !is_stopped(&got, Sqlstate::InternalError) {
                            return Err(format!(
                                "{what}: a draw after the refusal answered {got:?}, not Stopped"
                            ));
                        }
                    }
                    (false, Ok(None)) => {
                        if want.is_some() {
                            return Err(format!(
                                "{what}: the draw found nothing where the model has frame {free:?}"
                            ));
                        }
                    }
                    (false, Ok(Some(frame))) => {
                        if Some(frame.index()) != want.map(|i| i as u32) {
                            return Err(format!(
                                "{what}: the draw took frame {}, not {want:?}",
                                frame.index()
                            ));
                        }
                        held.push(frame);
                    }
                    (false, Err(e)) => {
                        return Err(format!("{what}: the draw answered {e:?}"));
                    }
                }
                // DR2: a `Free` frame chosen, before its try. The draw tried
                // the lowest free one, and no other.
                let want_tried: Vec<FrameId> =
                    free.map(|i| FrameId(N + i as u32)).into_iter().collect();
                let got_tried: Vec<FrameId> =
                    lock(&tried).iter().skip(tried_before).copied().collect();
                if model.stopped {
                    if !got_tried.is_empty() {
                        return Err(format!(
                            "{what}: a draw after the refusal tried {got_tried:?}"
                        ));
                    }
                } else if got_tried != want_tried {
                    return Err(format!(
                        "{what}: the draw tried {got_tried:?}, not {want_tried:?}"
                    ));
                }
            }
            Op::Claim => {
                let got = pool.reserve_claim();
                if model.stopped {
                    if !is_stopped(&got, Sqlstate::InternalError) {
                        return Err(format!(
                            "{what}: a claim after the refusal answered {got:?}, not Stopped"
                        ));
                    }
                } else {
                    let want = model.claim(&mut oracle);
                    match (want, got) {
                        (Ok(None), Ok(None)) => {}
                        (Ok(Some(i)), Ok(Some(frame))) => {
                            if usize::try_from(frame.index()).ok() != Some(i) {
                                return Err(format!(
                                    "{what}: the claim took frame {}, not {i}",
                                    frame.index()
                                ));
                            }
                            held.push(frame);
                        }
                        (Err(_), Err(StoreError::Internal(_))) => {
                            if pool.poison().class() != Some(Sqlstate::InternalError) {
                                return Err(format!("{what}: the refusal did not mark the store"));
                            }
                        }
                        (want, got) => {
                            return Err(format!(
                                "{what}: the claim answered {got:?}, where the model says {want:?}"
                            ));
                        }
                    }
                }
            }
            Op::Install(t) => {
                let frame = held.pop();
                if model.stopped {
                    if frame.is_some() {
                        return Err(format!("{what}: a frame is held after the refusal"));
                    }
                    continue;
                }
                let Some(mut frame) = frame else {
                    if model.held.is_empty() {
                        continue;
                    }
                    return Err(format!(
                        "{what}: no frame is held where the model holds one"
                    ));
                };
                // The newest held frame, with page `t`'s bytes, read under its
                // shared latch.
                {
                    let p = pin(&pool, PageKey::Lpid(t), &Hold::nothing()).map_err(said)?;
                    let g = p.latch_shared().map_err(said)?;
                    frame.bytes_mut().copy_from_slice(&g);
                }
                let got = frame.install(ImageKey::Lpid(t), 1);
                match (model.install(t), got) {
                    (Ok(true), Ok(())) => {}
                    (Ok(false), got) => {
                        return Err(format!(
                            "{what}: an install with no held frame on the model's side answered \
                             {got:?}"
                        ));
                    }
                    (Err(_), Err(StoreError::Internal(_))) => {
                        if pool.poison().class() != Some(Sqlstate::InternalError) {
                            return Err(format!("{what}: the refusal did not mark the store"));
                        }
                    }
                    (want, got) => {
                        return Err(format!(
                            "{what}: the install answered {got:?}, where the model says {want:?}"
                        ));
                    }
                }
            }
            Op::Release => {
                let frame = held.pop();
                if model.stopped {
                    if frame.is_some() {
                        return Err(format!("{what}: a frame is held after the refusal"));
                    }
                    continue;
                }
                match (frame, model.release()) {
                    (None, false) => {}
                    (Some(frame), true) => frame.release_unused(),
                    (frame, released) => {
                        return Err(format!(
                            "{what}: a frame is held on one side only (pool {}, model {released})",
                            frame.is_some()
                        ));
                    }
                }
            }
        }
        check_table(&pool, file, &model, &what)?;
    }
    Ok(())
}

/// `reserve_table` (card A-3c-C-B, Work 9.1; S-STORE §5.6 "Reserve"; R-1-memory
/// §4.3): the reserve's draw, claim, install and release against an
/// independent model, over every sequence of 1 to 5 ops of the six-op
/// alphabet (9,330 sequences), each on a fresh fixture, and after every op
/// the counters, each slot and the pages' records compared with the model,
/// each field-complete. The model is written from §5.6's sentences as Work 3
/// restates them: a draw takes the lowest `Free` frame and tries no other; a
/// claim takes the copy with the least `seq` and lists its record at the
/// slot the oracle names; an install is refused for a key that has a copy;
/// after a refusal every later op is `Stopped`. The first copy's `seq` is 0,
/// the reserve counting installs from zero. Mutants DRAW-TAKES-COPY (a draw
/// tries a copy's frame), CLAIM-NOT-OLDEST, INSTALL-OVER-COPY. Last, Work
/// 4's clause: on a pool built with `Pool::new` `reserve_info` is all zeros
/// and marks nothing, and `reserve_slot`, `reserve_find`, the two
/// acquisitions, `reserve_acquire` and `step2_data` are `Invalid`.
#[test]
fn reserve_table() {
    assert_eq!(min_f(1), 18);
    // Below the minimum `R = R_EPOCH_min = n + s + 1` is `n + 2` at `n` 1.
    assert_eq!(r_epoch(1, min_f(1), H_MIN_TEST), 3);
    let file = Arc::new(WbFile::new().unwrap());
    file.set_len(600 * u64::from(PS)).unwrap();
    let mut sequences = 0usize;
    every_sequence(6, 5, |ops| {
        sequences += 1;
        reserve_table_sequence(&file, ops).unwrap_or_else(|e| panic!("{e}"));
    });
    assert_eq!(sequences, 6 + 36 + 216 + 1296 + 7776);
    // Work 4's clause: a pool built with `Pool::new` has no reserve, so
    // `reserve_info` answers all zeros and marks nothing (a report), and
    // every other call of the reserve, and the data phase, refuses with
    // `Invalid`, XX000, raised. Each refusal runs on a fresh pool, since it
    // marks.
    let fresh = || {
        Pool::new_below_minimum_for_tests(
            Arc::new(WbFile::new().unwrap()),
            PoolConfig {
                frames: 3,
                page_size: PS,
                callers: 2,
            },
        )
        .unwrap()
    };
    let plain = fresh();
    assert_eq!(
        plain.reserve_info().unwrap(),
        ReserveInfo {
            frames: 0,
            free: 0,
            copies: 0,
            taken: 0,
            detached: 0
        }
    );
    assert_eq!(plain.poison().class(), None, "a report marks nothing");
    drop(plain);
    let refused = |what: &str, r: Result<(), StoreError>| {
        assert!(matches!(&r, Err(StoreError::Invalid(_))), "{what}: {r:?}");
        assert_eq!(class_of::<()>(&r), Some(Sqlstate::InternalError), "{what}");
    };
    refused("reserve_slot", fresh().reserve_slot(0).map(|_| ()));
    refused(
        "reserve_find",
        fresh().reserve_find(ImageKey::Lpid(1)).map(|_| ()),
    );
    refused("reserve_draw", fresh().reserve_draw().map(|_| ()));
    refused("reserve_claim", fresh().reserve_claim().map(|_| ()));
    refused("reserve_acquire", fresh().reserve_acquire().map(|_| ()));
    refused("step2_data", fresh().step2_data().map(|_| ()));
    // In a write-back pool every frame of the reserve has a slot to report,
    // `Free` before any use, and one past the reserve is refused as
    // `reserve_frame` refuses it (J1): the last refusal, since it marks.
    let file = Arc::new(WbFile::new().unwrap());
    file.set_len(600 * u64::from(PS)).unwrap();
    let pool = wb_pool_on::<StdPrimitives>(Arc::clone(&file), 18, 4, 600, 1, H_MIN_TEST).unwrap();
    let r = r_epoch(1, min_f(1), H_MIN_TEST);
    for i in 0..r {
        assert_eq!(
            pool.reserve_slot(i).unwrap(),
            ReserveSlotInfo::Free,
            "slot {i}"
        );
    }
    refused(
        "reserve_slot one past the reserve",
        pool.reserve_slot(r).map(|_| ()),
    );
}

/// What the hook of `claim_record_under_latch` records at one point (card
/// A-3c-C-B, Work 9.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClaimProbe {
    /// `image_record(Lpid(1))`.
    record: Option<Ref>,
    /// The register's count.
    in_flight: u32,
    /// `reserve_find(Lpid(1))`.
    found: Option<u32>,
    /// Who holds frame `N`'s latch.
    holders: Holders,
    /// `reserve_slot(0)`; read at `ClaimWritten` only.
    slot0: Option<ReserveSlotInfo>,
}

/// What the hook of `claim_record_under_latch` holds (card A-3c-C-B, Work
/// 9.2): the probe at each point, and whether frame `N`'s latch was released
/// between them.
struct Probes {
    /// `[ClaimWritten, ClaimRecorded]`.
    at: [Option<ClaimProbe>; 2],
    /// Whether `ReserveUnlatched` fired for frame `N` after `ClaimWritten`
    /// and before `ClaimRecorded`.
    unlatched: bool,
    /// Every point that fired for frame `N`, in order (Work 7's table, in
    /// K3–K11's order).
    trace: Vec<HookPoint>,
}

impl Probes {
    /// Nothing recorded.
    fn new() -> Probes {
        Probes {
            at: [None, None],
            unlatched: false,
            trace: Vec::new(),
        }
    }
}

/// `claim_record_under_latch` (card A-3c-C-B, Work 9.2; S-STORE §5.6
/// "Reserve": "The claim writes the copy to a fresh slot and appends its
/// record to the image-record list (§13 step 2) before it releases the copy's
/// latch. Until that record is in the list, the claimed copy stays findable as
/// its page's epoch copy, latched by the claim"; R-1-memory §4.3): the
/// reserve full of copies of pages 1..5, a first touch of page 6 claims page
/// 1's copy. At `ClaimWritten` no record is listed, the register holds the
/// frame, the latch is held and the copy is still findable at frame `N`, as
/// `Claiming`; at `ClaimRecorded` the record is listed and the copy is no
/// longer findable. The record names the slot the oracle named, whose bytes
/// carry page 1's epoch-1 marker, written at epoch 1. Mutants
/// CLAIM-RECORD-AFTER-RELEASE, CLAIM-NOT-REGISTERED,
/// CLAIM-UNLINK-BEFORE-RECORD.
#[test]
fn claim_record_under_latch() {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5, 6], &[], false).unwrap();
    let pool: &'static Pool<WbFile, StdPrimitives> = Box::leak(Box::new(pool));
    let n = pool.reserve_frames().start;
    assert_eq!(n, 41, "N = F − R is 46 − 5 at n 3");
    let f_n = FrameId(n);
    for x in 1..=5u64 {
        first_touch(pool, lpid(x), u8::try_from(0xA0 + x).unwrap()).unwrap();
    }
    // The reserve is full; page 1's copy is the oldest, in frame `N`.
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: 5,
            free: 0,
            copies: 5,
            taken: 0,
            detached: 0
        }
    );
    assert_eq!(pool.reserve_find(ImageKey::Lpid(1)).unwrap(), Some(0));
    assert_eq!(
        pool.reserve_slot(0).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(1),
            content_epoch: 1,
            seq: 0
        }
    );
    assert_eq!(pool.image_list_info().unwrap().records, 0);
    // The slot the claim's write takes, as the oracle names it from the
    // writes the fixture made.
    let mut oracle = WbOracle::new(PS, 600, 1);
    for w in file.writes() {
        oracle.wrote(w.kind, w.id, w.offset / u64::from(PS), w.epoch);
    }
    let want = oracle.predict_alloc();
    let seen: Arc<Mutex<Probes>> = Arc::new(Mutex::new(Probes::new()));
    {
        let seen = Arc::clone(&seen);
        pool.set_hook(Some(Arc::new(move |point, _key, frame| {
            if frame != f_n {
                return;
            }
            lock(&seen).trace.push(point);
            // Hooks fire holding no pool mutex, so each report can be read.
            let at = match point {
                HookPoint::ClaimWritten => 0,
                HookPoint::ClaimRecorded => 1,
                _ => usize::MAX,
            };
            let probe = (at < 2).then(|| ClaimProbe {
                record: pool.image_record(ImageKey::Lpid(1)).unwrap(),
                in_flight: pool.image_list_info().unwrap().in_flight,
                found: pool.reserve_find(ImageKey::Lpid(1)).unwrap(),
                holders: pool.latch_info(f_n).unwrap().holders,
                slot0: (at == 0).then(|| pool.reserve_slot(0).unwrap()),
            });
            let mut probes = lock(&seen);
            if let Some(probe) = probe {
                // The release count starts at `ClaimWritten`.
                if at == 0 {
                    probes.unlatched = false;
                }
                probes.at[at] = Some(probe);
            } else if point == HookPoint::ReserveUnlatched
                && probes.at[0].is_some()
                && probes.at[1].is_none()
            {
                // A release of the claimed frame's latch between the two
                // points.
                probes.unlatched = true;
            }
        })));
    }
    let writes_before = file.writes().len();
    first_touch(pool, lpid(6), 0xA6).unwrap();
    let probes = lock(&seen);
    let written: ClaimProbe = probes.at[0].expect("ClaimWritten fired for frame N");
    let recorded: ClaimProbe = probes.at[1].expect("ClaimRecorded fired for frame N");
    let unlatched = probes.unlatched;
    let trace = probes.trace.clone();
    drop(probes);
    // Work 7's table in K's order: the candidate, the latch, the re-check's
    // point, the write, the written copy, the record, then the caller's
    // install letting the frame go.
    assert_eq!(
        trace,
        vec![
            HookPoint::ClaimCandidate,
            HookPoint::ReserveLatched,
            HookPoint::ClaimLatched,
            HookPoint::ClaimWrite,
            HookPoint::ClaimWritten,
            HookPoint::ImageAppended,
            HookPoint::ClaimRecorded,
            HookPoint::ReserveUnlatched,
        ]
    );
    // At `ClaimWritten`: no record yet, the register holds the frame, the
    // latch held, and the copy findable at frame `N` as `Claiming` (R-1's
    // probe).
    assert_eq!(written.record, None);
    assert_eq!(written.in_flight, 1);
    assert_eq!(written.holders, Holders::Exclusive);
    assert_eq!(written.found, Some(0));
    assert_eq!(
        written.slot0,
        Some(ReserveSlotInfo::Claiming {
            key: ImageKey::Lpid(1),
            content_epoch: 1,
            seq: 0
        })
    );
    // At `ClaimRecorded`: the record is in the list, the copy is no longer
    // findable, and the claim still holds the claimed frame's latch, which
    // was not released between the two points.
    let record = recorded
        .record
        .expect("the record is listed at ClaimRecorded");
    assert_eq!((record.slot, record.epoch), (want, 1));
    assert_eq!(recorded.found, None);
    assert_eq!(recorded.in_flight, 0);
    assert_eq!(
        recorded.holders,
        Holders::Exclusive,
        "the claimed frame's latch at ClaimRecorded"
    );
    assert!(
        !unlatched,
        "the claimed frame's latch was released between ClaimWritten and ClaimRecorded"
    );
    // The record's slot carries page 1's epoch-1 marker, written at epoch 1.
    let bytes = slot_bytes(&file, record.slot).unwrap();
    assert_eq!(bytes.get(MARK).copied(), Some(0x81));
    nucleus_store::page::verify(&bytes, &record, 1).unwrap();
    assert_eq!(epoch_written_at(&file, record.slot), Some(1));
    let writes = file.writes();
    assert_eq!(writes.len(), writes_before + 1, "the claim's one write");
    let last = writes.last().unwrap();
    assert_eq!(
        (last.epoch, last.offset / u64::from(PS)),
        (1, want),
        "header epoch 1 at the slot the oracle named"
    );
    // Page 6's copy is in frame `N`, the rest where they were.
    assert_eq!(pool.image_record(ImageKey::Lpid(1)).unwrap(), Some(record));
    assert_eq!(pool.reserve_find(ImageKey::Lpid(6)).unwrap(), Some(0));
    assert_eq!(
        pool.reserve_slot(0).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(6),
            content_epoch: 1,
            seq: 5
        }
    );
    assert_eq!(
        pool.reserve_slot(1).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(2),
            content_epoch: 1,
            seq: 1
        }
    );
    assert_eq!(
        pool.image_list_info().unwrap(),
        ImageListInfo {
            image: Some(1),
            records: 1,
            in_flight: 0
        }
    );
    assert_eq!(pool.poison().class(), None);
}

/// `data_phase_writes_and_adopts` (card A-3c-C-B, Work 9.5; S-STORE §13 step
/// 2: "every page other than a map page whose epoch-`k` content is not
/// already at a slot the image map references: the dirty frames with content
/// epoch `≤ k`" and "when a written frame was not mutated in epoch `k+1` and
/// its page was not already written for image `k` ..., its new slot also
/// becomes its current home"): three dirty pages of content epoch 1 are
/// written, listed and adopted; a clean resident page is left alone. Mutants
/// DATA-PHASE-NO-ADOPT, DATA-PHASE-PICKS-CLEAN (`written` 4).
#[test]
fn data_phase_writes_and_adopts() {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 5, 9], &[], false).unwrap();
    // Page 2: resident and clean, in content epoch 1.
    pin_and_drop(&pool, 2).unwrap();
    {
        let p = pin(&pool, lpid(2), &Hold::nothing()).unwrap();
        let g = p.latch_shared().unwrap();
        assert!(!g.is_dirty());
        assert_eq!(g.content_epoch(), 1);
    }
    let old: Vec<(u64, Ref)> = [1u64, 5, 9]
        .iter()
        .map(|x| (*x, pool.entry_of(*x).unwrap()))
        .collect();
    let trace = Trace::on(&pool);
    let phase = pool.step2_data().unwrap();
    assert_eq!(
        phase,
        DataPhase {
            written: 3,
            adopted: 3,
            copies_written: 0
        }
    );
    assert_eq!(pool.image_record(ImageKey::Lpid(2)).unwrap(), None);
    // Work 6's order on a frame, with Work 7's table, read back from the
    // hooks: picked holding nothing, pinned, latched, written, listed
    // (`ImageAppended` after the append) and only then adopted, the pin and
    // the latch held through both; then let go. A clean one is picked,
    // pinned, latched and let go.
    let steps = [
        HookPoint::Step2Picked,
        HookPoint::Pinned,
        HookPoint::LatchTaking,
        HookPoint::Step2Write,
        HookPoint::ImageAppended,
        HookPoint::Adopting,
        HookPoint::Unpinned,
    ];
    for x in [1u64, 5, 9] {
        assert_eq!(
            trace.of(frame_of(&pool, lpid(x)).unwrap()),
            steps,
            "page {x}'s frame"
        );
    }
    assert_eq!(
        trace.of(frame_of(&pool, lpid(2)).unwrap()),
        [
            HookPoint::Step2Picked,
            HookPoint::Pinned,
            HookPoint::LatchTaking,
            HookPoint::Unpinned
        ],
        "page 2's frame: clean"
    );
    for (x, old) in old {
        let r = pool
            .image_record(ImageKey::Lpid(x))
            .unwrap()
            .expect("the page is listed");
        // A fresh slot, at the content epoch.
        assert_eq!((r.epoch, r.slot != old.slot), (1, true), "page {x}");
        // Adopted: the entry is the record.
        assert_eq!(pool.entry_of(x).unwrap(), r, "page {x}'s entry");
        // The slot holds the page's `0x80 + x` marker, with header epoch 1.
        let bytes = slot_bytes(&file, r.slot).unwrap();
        assert_eq!(
            bytes.get(MARK).copied(),
            u8::try_from(0x80 + x).ok(),
            "page {x}'s marker"
        );
        assert_eq!(epoch_written_at(&file, r.slot), Some(1));
        nucleus_store::page::verify(&bytes, &r, x).unwrap();
        assert_eq!(pool.slot_use(r.slot).unwrap(), SlotUse::Used);
        // The frame is clean, in content epoch 1, and holds no §4.1 pin.
        let f = frame_of(&pool, lpid(x)).unwrap();
        {
            let p = pin(&pool, lpid(x), &Hold::nothing()).unwrap();
            let g = p.latch_shared().unwrap();
            assert!(!g.is_dirty(), "page {x} is clean");
            assert_eq!(g.content_epoch(), 1);
            assert_eq!(p.frame(), f);
        }
        assert_eq!(
            pool.map_pin_info(f).unwrap(),
            MapPinInfo {
                dirty_pins: 0,
                holds_dirty_pin: false
            },
            "page {x}'s frame"
        );
        let leaf = frame_of(&pool, mapleaf(x / 4)).unwrap();
        assert_eq!(
            pool.map_pin_info(leaf).unwrap(),
            MapPinInfo {
                dirty_pins: 0,
                holds_dirty_pin: false
            },
            "page {x}'s MapLeaf"
        );
        // The old home is kept: its epoch 1 is below `e` (S4).
        assert_eq!(
            pool.slot_use(old.slot).unwrap(),
            SlotUse::Used,
            "page {x}'s old home"
        );
    }
    assert_eq!(
        pool.image_list_info().unwrap(),
        ImageListInfo {
            image: Some(1),
            records: 3,
            in_flight: 0
        }
    );
    assert_eq!(pool.poison().class(), None);
}

/// `data_phase_copies` (card A-3c-C-B, Work 9.6; S-STORE §13 step 2: "the
/// dirty frames with content epoch `≤ k`, and the epoch copies (§5.6)"):
/// after first touches of pages 1 and 2 and of MapLeaf 2, the data phase
/// writes page 3 and the two pages' epoch copies, never adopting a copy, and
/// leaves the map page's copy to the map phase. Mutants
/// DATA-PHASE-ADOPTS-COPY, DATA-PHASE-SKIPS-COPIES,
/// DATA-PHASE-WRITES-MAP-COPY.
#[test]
fn data_phase_copies() {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3], &[2], false).unwrap();
    first_touch(&pool, lpid(1), 0xA1).unwrap();
    first_touch(&pool, lpid(2), 0xA2).unwrap();
    first_touch(&pool, mapleaf(2), 0).unwrap();
    let old1 = pool.entry_of(1).unwrap();
    let old2 = pool.entry_of(2).unwrap();
    assert_eq!((old1.epoch, old2.epoch), (1, 1));
    let trace = Trace::on(&pool);
    let phase = pool.step2_data().unwrap();
    assert_eq!(
        phase,
        DataPhase {
            written: 1,
            adopted: 1,
            copies_written: 2
        }
    );
    for (x, marker, old) in [(1u64, 0x81u8, old1), (2, 0x82, old2)] {
        let r = pool
            .image_record(ImageKey::Lpid(x))
            .unwrap()
            .expect("the copy is listed");
        assert_eq!(r.epoch, 1, "page {x}'s record");
        // The copy's slot holds the page's epoch-1 marker.
        let bytes = slot_bytes(&file, r.slot).unwrap();
        assert_eq!(bytes.get(MARK).copied(), Some(marker), "page {x}");
        nucleus_store::page::verify(&bytes, &r, x).unwrap();
        // Never adopted: the entry is the page's old home.
        assert_eq!(pool.entry_of(x).unwrap(), old, "page {x}'s entry");
        assert_eq!(pool.slot_use(r.slot).unwrap(), SlotUse::Used);
    }
    // The copies' frames went back to the reserve; the last two were never
    // drawn.
    assert_eq!(pool.reserve_slot(0).unwrap(), ReserveSlotInfo::Free);
    assert_eq!(pool.reserve_slot(1).unwrap(), ReserveSlotInfo::Free);
    assert_eq!(pool.reserve_slot(3).unwrap(), ReserveSlotInfo::Free);
    assert_eq!(pool.reserve_slot(4).unwrap(), ReserveSlotInfo::Free);
    // MapLeaf 2's copy is the map phase's.
    assert_eq!(
        pool.reserve_slot(2).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::map(0, 2),
            content_epoch: 1,
            seq: 2
        }
    );
    assert_eq!(pool.image_record(ImageKey::map(0, 2)).unwrap(), None);
    // Page 3: written and adopted.
    let r3 = pool
        .image_record(ImageKey::Lpid(3))
        .unwrap()
        .expect("page 3 is listed");
    assert_eq!(pool.entry_of(3).unwrap(), r3);
    // Work 7's table, frame by frame. D1: page 3, dirty at content epoch
    // `k`, is picked, written, listed and adopted; pages 1 and 2, mutated in
    // epoch `k+1` by their first touches, are picked and left. D2: a copy's
    // frame is latched, written, listed and given back; the map copy's frame
    // is latched and let go, as a free one is.
    let d1 = [
        HookPoint::Step2Picked,
        HookPoint::Pinned,
        HookPoint::LatchTaking,
        HookPoint::Step2Write,
        HookPoint::ImageAppended,
        HookPoint::Adopting,
        HookPoint::Unpinned,
    ];
    assert_eq!(
        trace.of(frame_of(&pool, lpid(3)).unwrap()),
        d1,
        "page 3's frame"
    );
    let passed = [
        HookPoint::Step2Picked,
        HookPoint::Pinned,
        HookPoint::LatchTaking,
        HookPoint::Unpinned,
    ];
    for x in [1u64, 2] {
        assert_eq!(
            trace.of(frame_of(&pool, lpid(x)).unwrap()),
            passed,
            "page {x}'s frame"
        );
    }
    let n = pool.reserve_frames().start;
    let d2 = [
        HookPoint::ReserveLatched,
        HookPoint::Step2CopyWrite,
        HookPoint::ImageAppended,
        HookPoint::ReserveUnlatched,
    ];
    for index in 0u32..2 {
        assert_eq!(
            trace.of(FrameId(n + index)),
            d2,
            "the copy in reserve frame {index}"
        );
    }
    let let_go = [HookPoint::ReserveLatched, HookPoint::ReserveUnlatched];
    for index in 2u32..5 {
        assert_eq!(
            trace.of(FrameId(n + index)),
            let_go,
            "reserve frame {index}"
        );
    }
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: 5,
            free: 4,
            copies: 1,
            taken: 0,
            detached: 0
        }
    );
    assert_eq!(
        pool.image_list_info().unwrap(),
        ImageListInfo {
            image: Some(1),
            records: 3,
            in_flight: 0
        }
    );
    assert_eq!(pool.poison().class(), None);
}

/// `data_phase_skips_listed` (card A-3c-C-B, Work 9.7; S-STORE §13 step 2:
/// "it does not write a page whose epoch-`k` content the list already
/// records"; §5.2): a page a previous-epoch eviction wrote is listed once,
/// and the data phase, finding it reloaded and clean, writes nothing.
#[test]
fn data_phase_skips_listed() {
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[8], &[], false).unwrap();
    assert!(matches!(
        evict(&pool, lpid(8)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    let listed = pool
        .image_record(ImageKey::Lpid(8))
        .unwrap()
        .expect("the previous-epoch write's record");
    assert_eq!(listed.epoch, 1);
    assert_eq!(pool.image_list_info().unwrap().records, 1);
    // Reloaded: clean, in content epoch 1.
    pin_and_drop(&pool, 8).unwrap();
    {
        let p = pin(&pool, lpid(8), &Hold::nothing()).unwrap();
        let g = p.latch_shared().unwrap();
        assert!(!g.is_dirty());
        assert_eq!(g.content_epoch(), 1);
    }
    let phase = pool.step2_data().unwrap();
    assert_eq!(
        phase,
        DataPhase {
            written: 0,
            adopted: 0,
            copies_written: 0
        }
    );
    assert_eq!(pool.image_list_info().unwrap().records, 1);
    assert_eq!(pool.image_record(ImageKey::Lpid(8)).unwrap(), Some(listed));
    assert_eq!(pool.poison().class(), None);
}

/// `copy_predicate_table` (card A-3c-C-B, Work 9.8; S-STORE §5.6 "When it
/// copies": "It copies only if the frame's content epoch `< e`, **and** that
/// content is not yet at a slot the image map references (the page is dirty
/// with respect to image `k`)"; §15 S1's A-3c clause): after the flip,
/// `needs_epoch_copy` answers by the page's dirtiness at content epoch 1,
/// for an LPID page and for a MapLeaf alike, and `false` at the current
/// epoch. Mutant COPY-PREDICATE-CLEAN-LPID (the clean page's row).
#[test]
fn copy_predicate_table() {
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1], &[2], false).unwrap();
    assert_eq!(pool.epoch().unwrap(), 2);
    let needs = |key: PageKey| -> bool {
        let p = pin(&pool, key, &Hold::nothing()).unwrap();
        let g = p.latch_exclusive().unwrap();
        pool.needs_epoch_copy(&g).unwrap()
    };
    assert!(needs(lpid(1)), "page 1: dirty, content epoch 1");
    assert!(!needs(lpid(3)), "page 3: clean, content epoch 1");
    assert!(
        needs(mapleaf(2)),
        "MapLeaf 2: dirty at the flip, content epoch 1"
    );
    assert!(
        !needs(mapleaf(0)),
        "MapLeaf 0: clean, content epoch 1 (S1's A-3c clause; A-3c-C-C turns this row to true)"
    );
    first_touch(&pool, lpid(1), 0xA1).unwrap();
    assert!(
        !needs(lpid(1)),
        "page 1 after its first touch: content epoch 2"
    );
}

/// What [`prev_epoch_fixture`] answers: the file, the pool and `x`'s frame.
type PrevFixture = (Arc<WbFile>, Pool<WbFile, StdPrimitives>, FrameId);

/// The fixture of `prev_epoch_record_under_latch` and `prev_epoch_older`
/// (card A-3c-C-B, Work 9.9), as `evict_prev_epoch`'s in `wb_unit.rs`: `n` 1,
/// `F` 18, fanout 4, `slot_count` 600, epoch 1. Page `x` = LPID 1 made and
/// evicted, MapLeaf 0 evicted, then `x` pinned and touched in epoch 1 (dirty
/// at content epoch 1; MapLeaf 0 resident and clean); then `flips` stand-in
/// flips. Each flip opens the next image, so after two the list is open for
/// image 2 and `x`'s content epoch 1 is below `k = 2`.
fn prev_epoch_fixture(flips: u32) -> Result<PrevFixture, String> {
    assert_eq!(min_f(1), 18);
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST)?;
    let (x, p) = s3_new_page(&pool, 0x31).map_err(said)?;
    if x != 1 {
        return Err(format!("page x is LPID {x}, not 1"));
    }
    drop(p);
    evict_out(&pool, lpid(x)).map_err(said)?;
    evict_out(&pool, mapleaf(0)).map_err(said)?;
    {
        let p = pin(&pool, lpid(x), &Hold::nothing()).map_err(said)?;
        s3_touch(&pool, &p, 0x32).map_err(said)?;
    }
    for _ in 0..flips {
        s1_flip(&pool).map_err(said)?;
    }
    let f_x = frame_of(&pool, lpid(x)).map_err(said)?;
    Ok((file, pool, f_x))
}

/// `prev_epoch_mapleaf` (card A-3c-C-B, Work 9.9 (b); S-STORE §5.2 "Dirty
/// victims from the previous epoch", §4.1's two-step write): `n` 1, `F` 18,
/// fanout 4, `slot_count` 600. Page 1 is made and evicted in epoch 1, which
/// leaves MapLeaf 0 dirty at content epoch 1 and unpinned; after the flip the
/// MapLeaf is evicted by the previous-epoch write: its record is keyed by its
/// map position, keyed apart from LPIDs, names its new home at epoch 1, and
/// that is the ref its parent holds. Mutant PREV-EPOCH-NO-RECORD.
#[test]
fn prev_epoch_mapleaf() {
    assert_eq!(min_f(1), 18);
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let (x, p) = s3_new_page(&pool, 0x31).unwrap();
    assert_eq!(x, 1);
    drop(p);
    evict_out(&pool, lpid(x)).unwrap();
    assert_eq!(s1_flip(&pool).unwrap(), 2);
    // MapLeaf 0: dirty, unpinned, content epoch 1.
    let f_m = frame_of(&pool, mapleaf(0)).unwrap();
    assert_eq!(pool.frame_info(f_m).unwrap().pins, 0);
    {
        let p = pin(&pool, mapleaf(0), &Hold::nothing()).unwrap();
        let g = p.latch_shared().unwrap();
        assert!(g.is_dirty());
        assert_eq!(g.content_epoch(), 1);
    }
    assert!(matches!(
        evict(&pool, mapleaf(0)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    assert_eq!(pool.frame_of(mapleaf(0)).unwrap(), None);
    let r = pool
        .image_record(ImageKey::map(0, 0))
        .unwrap()
        .expect("the MapLeaf's record");
    assert_eq!(r.epoch, 1);
    assert_eq!(pool.latch_leaf_parent(0).unwrap().leaf_ref(), r);
    // Keyed apart: no LPID's record.
    assert_eq!(pool.image_record(ImageKey::Lpid(0)).unwrap(), None);
    assert_eq!(pool.image_list_info().unwrap().records, 1);
    assert_eq!(pool.image_list_info().unwrap().in_flight, 0);
    assert_eq!(pool.poison().class(), None);
}

/// `prev_epoch_record_under_latch` (card A-3c-C-B, Work 9.9 (c); S-STORE
/// §5.2: "the write's record is also appended to the image-record list (§13
/// step 2) before the victim's latch is released"): at `VictimWritten` the
/// record is not yet listed; at `ImageAppended`, Work 7's point after the
/// append, it is; at `EvictEntrySet`, which the victim's latch still guards,
/// it still is. Mutant PREV-EPOCH-RECORD-AFTER-RELEASE.
#[test]
fn prev_epoch_record_under_latch() {
    let (_file, pool, _f_x) = prev_epoch_fixture(1).unwrap();
    let pool: &'static Pool<WbFile, StdPrimitives> = Box::leak(Box::new(pool));
    let listed: Arc<Mutex<Vec<(HookPoint, bool)>>> = Arc::new(Mutex::new(Vec::new()));
    {
        let listed = Arc::clone(&listed);
        pool.set_hook(Some(Arc::new(move |point, key, _frame| {
            if matches!(
                point,
                HookPoint::VictimWritten | HookPoint::ImageAppended | HookPoint::EvictEntrySet
            ) && key == lpid(1)
            {
                let set = pool.image_record(ImageKey::Lpid(1)).unwrap().is_some();
                lock(&listed).push((point, set));
            }
        })));
    }
    assert!(matches!(
        evict(pool, lpid(1)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    let listed = lock(&listed).clone();
    assert_eq!(
        listed,
        vec![
            (HookPoint::VictimWritten, false),
            (HookPoint::ImageAppended, true),
            (HookPoint::EvictEntrySet, true)
        ]
    );
    assert_eq!(pool.poison().class(), None);
}

/// `prev_epoch_older` (card A-3c-C-B, Work 9.9 (d); S-STORE §5.2: "A dirty
/// victim whose content epoch is below `k` is written with no record"): a
/// page dirty at content epoch 1 after two flips (`e` 3) is evicted as an
/// ordinary dirty victim, with no record and its entry at its content epoch.
/// Mutant PREV-EPOCH-OLDER-RECORDED.
#[test]
fn prev_epoch_older() {
    let (_file, pool, _f_x) = prev_epoch_fixture(2).unwrap();
    assert_eq!(pool.epoch().unwrap(), 3);
    assert!(matches!(
        evict(&pool, lpid(1)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    assert_eq!(
        pool.image_list_info().unwrap(),
        ImageListInfo {
            image: Some(2),
            records: 0,
            in_flight: 0
        }
    );
    let entry = pool.entry_of(1).unwrap();
    assert_ne!(entry.slot, 0, "the page has a home");
    assert_eq!(entry.epoch, 1, "its new entry's epoch is the content epoch");
    assert_eq!(pool.frame_of(lpid(1)).unwrap(), None);
    assert_eq!(pool.poison().class(), None);
}
