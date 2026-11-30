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
//!
//! The rework's single-threaded tests (card A-3c-C-B, verdict REWORK:
//! A-3c-C-B-F1 and A-3c-C-B-F2). F1, the gaps the gate's sweep found in the
//! reserve's index and list and in the data phase:
//! `reserve_index_chain`, `reserve_index_claim_removes_tail` and
//! `reserve_index_data_phase_removes_head` (five keys in one bucket of the
//! index: each found, a miss past a full chain, a second copy refused for
//! each, the chain's tail removed by a claim and its head by the data
//! phase); `data_phase_unlinks_middle_copy` (D2 unlinks a copy that is not
//! the oldest, and a claim after the data phase finds no copy);
//! `data_phase_rewrites_lagged_header`, `claim_rewrites_lagged_header` and
//! `data_phase_rewrites_lagged_copy_header` (a page whose header epoch lags
//! its content epoch: D1, K8 and D2 write the header at the content epoch);
//! `data_phase_first_and_last_frame` (D1 passes frame 0 and frame `N − 1`).
//! F2, three orders inside one latch hold that no hook separates, each read
//! at a hook or after a refusal in one thread:
//! `claim_register_held_through_append` and
//! `prev_epoch_register_held_through_append` (a frame stays in the list's
//! register until its record is appended) and
//! `claim_refused_copy_stays_findable` (K10 makes a claimed copy unfindable
//! only once its record is appended). The gate's model-checker probes of
//! these orders catch their mutants in some executions of an exploration
//! only, which is not a kill the harness counts; these tests read the same
//! orders where one thread sees them.
//!
//! Mutants (the rework; the gate's sweep ids): SR01, SR05
//! (`reserve_index_chain`); SR62 (`reserve_index_claim_removes_tail`); SR24
//! (`reserve_index_data_phase_removes_head`); SR08, SR23
//! (`data_phase_unlinks_middle_copy`); SS21, SR57, SS37 (the header-lag
//! tests, in the order above); SS04, SS03 (`data_phase_first_and_last_frame`);
//! OWN1 and OWN2 (the register's two tests); OWN3
//! (`claim_refused_copy_stays_findable`).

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
use wb_support::ckpt::{
    ckpt_fixture, ckpt_fixture_full, first_touch, pin_and_drop, s3_touch_leaves,
};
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
            HookPoint::ClaimAppended,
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
    // Card A-3c-C-C, Work 8: the adoptions set entries in MapLeafs 0, 1 and
    // 2, which the touch check refuses at content epoch `e − 1` until the
    // map phase has taken them (§5.6), so each is pre-touched first: three
    // copies, none claimed.
    s3_touch_leaves(&pool, &[0, 1, 2]).unwrap();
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
    // Card A-3c-C-C, Work 8: page 3's adoption sets an entry in MapLeaf 0,
    // which the touch check refuses at content epoch `e − 1` until the map
    // phase has taken it (§5.6); pre-touched last, its copy is the newest.
    s3_touch_leaves(&pool, &[0]).unwrap();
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
    // The copies' frames went back to the reserve; the last one was never
    // drawn, and the one before it holds MapLeaf 0's pre-touch's copy.
    assert_eq!(pool.reserve_slot(0).unwrap(), ReserveSlotInfo::Free);
    assert_eq!(pool.reserve_slot(1).unwrap(), ReserveSlotInfo::Free);
    assert_eq!(
        pool.reserve_slot(3).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::map(0, 0),
            content_epoch: 1,
            seq: 3
        }
    );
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
    // Two copies are the map phase's: MapLeaf 2's and MapLeaf 0's.
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: 5,
            free: 3,
            copies: 2,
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
    // Card A-3c-C-C, Work 8: the eviction's entry set mutates MapLeaf 2,
    // which maps LPID 8, at content epoch `e − 1`, which needs the epoch
    // copy until the map phase has taken it (§5.6).
    s3_touch_leaves(&pool, &[2]).unwrap();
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

/// `copy_predicate_table` (card A-3c-C-B, Work 9.8, converted at card
/// A-3c-C-C, Work 8; S-STORE §5.6 "When it copies": "It copies only if the
/// frame's content epoch `< e`, **and** that content is not yet at a slot the
/// image map references (the page is dirty with respect to image `k`)", and
/// its MapLeaf sentence: "A MapLeaf whose content epoch is `e − 1` is copied
/// at its first mutation in epoch `e`, whether or not its frame is dirty"):
/// after the flip, `needs_epoch_copy` answers by the page's dirtiness at
/// content epoch 1 for an LPID page, `true` for a MapLeaf at content epoch 1
/// dirty or clean, and `false` at the current epoch. Mutant
/// COPY-PREDICATE-CLEAN-LPID (the clean page's row).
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
    // Card A-3c-C-C, Work 3 and Work 8: §5.6 copies a MapLeaf "whether or
    // not its frame is dirty", so this row is `true`.
    assert!(
        needs(mapleaf(0)),
        "MapLeaf 0: clean, content epoch 1, and the map phase has not taken it"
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
    if flips == 1 {
        // Card A-3c-C-C, Work 8: the victim's entry set mutates MapLeaf 0 at
        // content epoch `e − 1`, which needs the epoch copy until the map
        // phase has taken it (§5.6). After two flips the MapLeaf is at `e − 2`.
        s3_touch_leaves(&pool, &[0]).map_err(said)?;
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

// ------------------------------------------- card A-3c-C-B, the rework

/// The bucket `key` hashes to in the index of a reserve of `r` frames (card
/// A-3c-C-B, Work 1; S-STORE §5.6 "Reserve"): the low bits of
/// [`ImageKey::hash64`] under the mask of the index's `next_power_of_two(2r)`
/// heads. Computed here from the card's text, not asked of the build.
fn bucket_of(key: ImageKey, r: u32) -> u64 {
    let heads = u64::from(r)
        .checked_mul(2)
        .and_then(|twice| twice.checked_next_power_of_two())
        .unwrap_or(u64::MAX);
    key.hash64() & heads.wrapping_sub(1)
}

/// The marker of page `x` as `ckpt_fixture` makes it for a dirty page (card
/// A-3c-C-B, Work 8): `0x80 + x % 0x40`, as a byte.
fn dirty_marker(x: u64) -> u8 {
    u8::try_from(0x80 + x % 0x40).unwrap_or(u8::MAX)
}

/// Copy page `x`'s bytes, read under their shared latch, into `frame` and
/// install the frame as the page's epoch copy at `content_epoch` (card
/// A-3c-C-B's rework): the install `reserve_table` makes, on a frame the
/// caller chose.
fn install_page_copy(
    pool: &Pool<WbFile, StdPrimitives>,
    mut frame: ReserveFrame<'_, WbFile, StdPrimitives>,
    x: u64,
    content_epoch: u32,
) -> Result<(), StoreError> {
    {
        let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
        let g = p.latch_shared()?;
        frame.bytes_mut().copy_from_slice(&g);
    }
    frame.install(ImageKey::Lpid(x), content_epoch)
}

/// Check the record `r` of `Lpid(x)` (card A-3c-C-B's rework): listed at
/// `epoch`; its slot's bytes carry `marker` at `MARK` and a header at
/// `epoch`; the write log names `epoch` for the slot; and the read-back's
/// `page::verify` passes. `what` names the record in an error.
fn check_record(
    file: &WbFile,
    r: Ref,
    x: u64,
    epoch: u32,
    marker: u8,
    what: &str,
) -> Result<(), String> {
    if r.epoch != epoch {
        return Err(format!(
            "{what}: the record's epoch is {}, not {epoch}",
            r.epoch
        ));
    }
    let bytes = slot_bytes(file, r.slot)?;
    if bytes.get(MARK).copied() != Some(marker) {
        return Err(format!(
            "{what}: the slot holds marker {:?}, not {marker:#x}",
            bytes.get(MARK)
        ));
    }
    let h = nucleus_store::page::read_header(&bytes).map_err(said)?;
    if h.epoch != epoch {
        return Err(format!(
            "{what}: the slot's header epoch is {}, not {epoch}",
            h.epoch
        ));
    }
    if epoch_written_at(file, r.slot) != Some(epoch) {
        return Err(format!(
            "{what}: the write log names epoch {:?} for the slot, not {epoch}",
            epoch_written_at(file, r.slot)
        ));
    }
    nucleus_store::page::verify(&bytes, &r, x).map_err(said)?;
    Ok(())
}

/// `reserve_index_chain` (card A-3c-C-B's rework; verdict A-3c-C-B-F1 (a);
/// S-STORE §5.6 "Reserve": the index holds a key once, "a page has one epoch
/// copy"): in a reserve of 5 frames the index has 16 buckets, and LPIDs 6,
/// 8, 10, 11 and 30 hash to one of them, bucket 6. Their five copies fill
/// the reserve, so the bucket's chain holds every slot. Each key is found at
/// its own slot, and LPID 62, of the same bucket with no copy, is not
/// found: the lookup walks all five links and stops at the chain's end
/// (mutant SR01, whose walk stops one link short and calls the chain
/// broken). Then, on a fresh fixture for each of four of the keys, a second
/// copy of it is refused, `Internal`, whether the key is at the chain's
/// head, at its middle links or at its tail (mutant SR05: an insert that
/// loses the older head finds the newest key alone).
#[test]
fn reserve_index_chain() {
    const R: u32 = 5;
    const KEYS: [u64; 5] = [6, 8, 10, 11, 30];
    const MISSING: u64 = 62;
    assert_eq!(min_f(3), 46);
    assert_eq!(r_epoch(3, min_f(3), H_MIN_TEST), R);
    // The five keys share a bucket, the missing key shares it, and no other
    // page of the fixture is in it.
    let bucket = bucket_of(ImageKey::Lpid(KEYS[0]), R);
    for k in KEYS {
        assert_eq!(bucket_of(ImageKey::Lpid(k), R), bucket, "Lpid({k})");
    }
    assert_eq!(bucket_of(ImageKey::Lpid(MISSING), R), bucket);
    for x in (1..=31u64).filter(|x| !KEYS.contains(x)) {
        assert_ne!(bucket_of(ImageKey::Lpid(x), R), bucket, "Lpid({x})");
    }
    {
        let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &KEYS, &[], false).unwrap();
        assert_eq!(pool.reserve_frames(), 41..46);
        for (i, &x) in KEYS.iter().enumerate() {
            first_touch(&pool, lpid(x), dirty_marker(x)).unwrap();
            assert_eq!(
                pool.reserve_slot(i as u32).unwrap(),
                ReserveSlotInfo::Copy {
                    key: ImageKey::Lpid(x),
                    content_epoch: 1,
                    seq: i as u64
                },
                "Lpid({x})'s copy"
            );
        }
        assert_eq!(
            pool.reserve_info().unwrap(),
            ReserveInfo {
                frames: R,
                free: 0,
                copies: R,
                taken: 0,
                detached: 0
            }
        );
        for (i, &x) in KEYS.iter().enumerate() {
            assert_eq!(
                pool.reserve_find(ImageKey::Lpid(x)).unwrap(),
                Some(i as u32),
                "Lpid({x})"
            );
        }
        assert_eq!(
            pool.reserve_find(ImageKey::Lpid(MISSING)).unwrap(),
            None,
            "a key of the bucket with no copy"
        );
        assert_eq!(pool.poison().class(), None);
    }
    // A second copy refused for each key: each refusal marks, so each runs
    // on a fresh fixture.
    for refused in [6u64, 8, 10, 11] {
        let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[6, 8, 10, 11], &[], false).unwrap();
        for x in [6u64, 8, 10, 11] {
            first_touch(&pool, lpid(x), dirty_marker(x)).unwrap();
        }
        let frame = pool
            .reserve_draw()
            .unwrap()
            .expect("the fifth frame is free");
        assert_eq!(frame.index(), 4, "Lpid({refused})");
        let got = install_page_copy(&pool, frame, refused, 1);
        refused_internal(
            &format!("an install of a second copy of Lpid({refused})"),
            &got,
            &pool,
        )
        .unwrap();
        assert_eq!(
            pool.reserve_slot(4).unwrap(),
            ReserveSlotInfo::Free,
            "Lpid({refused}): the refused frame went back"
        );
    }
}

/// `reserve_index_claim_removes_tail` (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F1 (a); S-STORE §5.6 "Reserve", K10: the claimed copy's "index
/// entry removed"): four keys of one bucket of the index, LPIDs 6, 8, 10
/// and 11 in bucket 6, each copied; the oldest copy, LPID 6's, is the last
/// link of the bucket's chain. A claim takes it, and its entry leaves the
/// chain from the tail: the other three are each still found, and the
/// claimed key is not. The claimed frame is then installed with a copy of a
/// fifth key of the bucket, LPID 30, and a lookup of the claimed key and of
/// a key with no copy walks the chain to its end (mutant SR62: the entry
/// K10 leaves makes the reused slot's link a cycle, which the lookup calls
/// broken).
#[test]
fn reserve_index_claim_removes_tail() {
    const R: u32 = 5;
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[6, 8, 10, 11, 30], &[], false).unwrap();
    let found = |x: u64| pool.reserve_find(ImageKey::Lpid(x)).unwrap();
    for (i, &x) in [6u64, 8, 10, 11].iter().enumerate() {
        first_touch(&pool, lpid(x), dirty_marker(x)).unwrap();
        assert_eq!(
            pool.reserve_slot(i as u32).unwrap(),
            ReserveSlotInfo::Copy {
                key: ImageKey::Lpid(x),
                content_epoch: 1,
                seq: i as u64
            },
            "Lpid({x})'s copy"
        );
    }
    // Bucket 6's chain, head first: 3 (LPID 11), 2 (10), 1 (8), 0 (6).
    assert_eq!(
        [found(6), found(8), found(10), found(11)],
        [Some(0), Some(1), Some(2), Some(3)]
    );
    // The claim takes the oldest copy, LPID 6's, the chain's tail.
    let frame = pool
        .reserve_claim()
        .unwrap()
        .expect("four copies are held and none is claimed");
    assert_eq!(frame.index(), 0, "the oldest copy is in frame N");
    let r6 = pool
        .image_record(ImageKey::Lpid(6))
        .unwrap()
        .expect("the claim's record is listed");
    check_record(
        &file,
        r6,
        6,
        1,
        dirty_marker(6),
        "the claim's record of Lpid(6)",
    )
    .unwrap();
    assert_eq!(pool.reserve_slot(0).unwrap(), ReserveSlotInfo::Taken);
    // Its entry left the chain from the tail: the rest are each still found.
    assert_eq!(
        [found(6), found(8), found(10), found(11)],
        [None, Some(1), Some(2), Some(3)]
    );
    // The claimed frame becomes the copy of a fifth key of the bucket: the
    // chain's head now.
    install_page_copy(&pool, frame, 30, 1).unwrap();
    assert_eq!(
        pool.reserve_slot(0).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(30),
            content_epoch: 1,
            seq: 4
        }
    );
    // Bucket 6's chain: 0 (LPID 30), 3 (11), 2 (10), 1 (8).
    assert_eq!(
        [found(30), found(11), found(10), found(8)],
        [Some(0), Some(3), Some(2), Some(1)]
    );
    // The claimed key, and a key of the bucket with no copy, are not found:
    // each lookup walks the chain to its end.
    assert_eq!(found(6), None, "the claimed key");
    assert_eq!(found(62), None, "a key of the bucket with no copy");
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: R,
            free: 1,
            copies: 4,
            taken: 0,
            detached: 0
        }
    );
    assert_eq!(pool.poison().class(), None);
}

/// `reserve_index_data_phase_removes_head` (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F1 (a); S-STORE §5.6 "Reserve"; §13 step 2's D2): three keys of
/// one bucket of the index, LPIDs 6, 8 and 10 in bucket 6, copied so that
/// the newest, LPID 10's, holds the lowest reserve index: it is the head of
/// the bucket's chain, and the data phase, which passes the reserve's
/// frames in index order, detaches it first. Every copy is written and
/// listed, every slot is `Free`, and no key is found. The freed frames are
/// then drawn for copies of two more keys of the bucket, LPIDs 11 and 30,
/// and each is found while the three written ones, and a key with no copy,
/// are not (mutant SR24: D2 leaves each copy's entry in the index, and the
/// stale head makes the reused slot's link a cycle).
#[test]
fn reserve_index_data_phase_removes_head() {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[6, 8, 10], &[], false).unwrap();
    let found = |x: u64| pool.reserve_find(ImageKey::Lpid(x)).unwrap();
    // Frame N (index 0) is held while LPID 6 and LPID 8 are copied, and let
    // go before LPID 10: its copy, the newest, takes index 0.
    let held = pool.reserve_draw().unwrap().expect("the reserve is free");
    assert_eq!(held.index(), 0);
    first_touch(&pool, lpid(6), dirty_marker(6)).unwrap();
    first_touch(&pool, lpid(8), dirty_marker(8)).unwrap();
    held.release_unused();
    first_touch(&pool, lpid(10), dirty_marker(10)).unwrap();
    for (i, x, seq) in [(0u32, 10u64, 2u64), (1, 6, 0), (2, 8, 1)] {
        assert_eq!(
            pool.reserve_slot(i).unwrap(),
            ReserveSlotInfo::Copy {
                key: ImageKey::Lpid(x),
                content_epoch: 1,
                seq
            },
            "reserve frame {i}"
        );
    }
    // Bucket 6's chain, head first: 0 (LPID 10), 1 (6), 2 (8).
    assert_eq!([found(10), found(6), found(8)], [Some(0), Some(1), Some(2)]);
    // The data phase: D2 passes index 0 first, the chain's head. The pages
    // were mutated by their first touches, so D1 writes none.
    let phase = pool.step2_data().unwrap();
    assert_eq!(
        phase,
        DataPhase {
            written: 0,
            adopted: 0,
            copies_written: 3
        }
    );
    for (x, slot) in [(6u64, 1u32), (8, 2), (10, 0)] {
        let r = pool
            .image_record(ImageKey::Lpid(x))
            .unwrap()
            .expect("the copy is listed");
        check_record(&file, r, x, 1, dirty_marker(x), "the copy's record").unwrap();
        assert_eq!(found(x), None, "Lpid({x}) after the data phase");
        assert_eq!(
            pool.reserve_slot(slot).unwrap(),
            ReserveSlotInfo::Free,
            "reserve frame {slot}"
        );
    }
    // The freed frames are drawn again, in index order, for copies of two
    // more keys of the bucket.
    let f0 = pool.reserve_draw().unwrap().expect("every frame is free");
    assert_eq!(f0.index(), 0);
    install_page_copy(&pool, f0, 11, 1).unwrap();
    let f1 = pool.reserve_draw().unwrap().expect("four frames are free");
    assert_eq!(f1.index(), 1);
    install_page_copy(&pool, f1, 30, 1).unwrap();
    // Bucket 6's chain: 1 (LPID 30), 0 (11).
    assert_eq!([found(11), found(30)], [Some(0), Some(1)]);
    assert_eq!(
        [found(6), found(8), found(10), found(62)],
        [None, None, None, None]
    );
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: 5,
            free: 3,
            copies: 2,
            taken: 0,
            detached: 0
        }
    );
    assert_eq!(pool.poison().class(), None);
}

/// `data_phase_unlinks_middle_copy` (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F1 (b); S-STORE §5.6 "Reserve": the copies form a list in
/// install order, and "dirty-evicts the oldest epoch copy it can claim"):
/// pages 1, 2 and 3 are copied so that page 1's copy, the oldest, holds
/// reserve index 2, page 2's index 0 and page 3's, the newest, index 1. The
/// data phase passes the frames in index order, so the first copy it
/// unlinks is neither the oldest nor the newest. All three are written and
/// listed, and a claim after the data phase, before the map phase (card
/// A-3c-C-C's rework, RW-2: the map phase's own unlink would hide a broken
/// list), takes the one copy left, MapLeaf 1's pre-touch's, and meets no
/// other: no link is left to a freed frame (mutant SR08: the middle copy's
/// `older` link unset, so its unlink moves `oldest` past the oldest and the
/// last unlink leaves it on a freed frame; mutant SR23: D2 does not unlink,
/// and the claim meets a freed frame in the list. Each is `Err`, the table
/// broken). The claim's record is then MapLeaf 1's source for the map phase,
/// which releases its slot.
#[test]
fn data_phase_unlinks_middle_copy() {
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4], &[], false).unwrap();
    // Indices 0 and 1 are held while page 1 is copied, and let go in turn
    // before pages 2 and 3 are.
    let h0 = pool.reserve_draw().unwrap().expect("the reserve is free");
    assert_eq!(h0.index(), 0);
    let h1 = pool.reserve_draw().unwrap().expect("four frames are free");
    assert_eq!(h1.index(), 1);
    first_touch(&pool, lpid(1), 0xA1).unwrap();
    h0.release_unused();
    first_touch(&pool, lpid(2), 0xA2).unwrap();
    h1.release_unused();
    first_touch(&pool, lpid(3), 0xA3).unwrap();
    // Card A-3c-C-C, Work 8: page 4's adoption sets an entry in MapLeaf 1,
    // which maps LPID 4, and the touch check refuses at content epoch `e − 1`
    // until the map phase has taken it (§5.6); pre-touched last, its copy is
    // in index 3.
    s3_touch_leaves(&pool, &[1]).unwrap();
    // The copies' list, oldest first: index 2 (page 1), 0 (page 2), 1
    // (page 3).
    for (i, x, seq) in [(2u32, 1u64, 0u64), (0, 2, 1), (1, 3, 2)] {
        assert_eq!(
            pool.reserve_slot(i).unwrap(),
            ReserveSlotInfo::Copy {
                key: ImageKey::Lpid(x),
                content_epoch: 1,
                seq
            },
            "reserve frame {i}"
        );
    }
    // D1 writes page 4, left dirty at content epoch 1; pages 1, 2 and 3 were
    // mutated by their first touches. D2 passes index 0 first: page 2's
    // copy, between the oldest and the newest.
    let phase = pool.step2_data().unwrap();
    assert_eq!(
        phase,
        DataPhase {
            written: 1,
            adopted: 1,
            copies_written: 3
        }
    );
    for (x, marker) in [(1u64, 0x81u8), (2, 0x82), (3, 0x83)] {
        let r = pool
            .image_record(ImageKey::Lpid(x))
            .unwrap()
            .expect("the copy is listed");
        check_record(&file, r, x, 1, marker, "the copy's record").unwrap();
        // A copy is never adopted.
        assert_ne!(pool.entry_of(x).unwrap().slot, r.slot, "page {x}'s entry");
    }
    let r4 = pool
        .image_record(ImageKey::Lpid(4))
        .unwrap()
        .expect("page 4 is listed");
    assert_eq!(pool.entry_of(4).unwrap(), r4, "page 4 is adopted");
    assert_eq!(pool.image_list_info().unwrap().records, 4);
    // Card A-3c-C-C, Work 8, restored by its rework (verdict A-3c-C-C, RW-2):
    // the copies' list is checked after the data phase and before the map
    // phase, as card A-3c-C-B's test read it. The data phase wrote the three
    // pages' copies and gave their frames back, and one copy is left,
    // MapLeaf 1's pre-touch's, the newest, at index 3. The claim after the
    // data phase must take it and meet no other: with the middle copy's
    // `older` link unset, D2's unlinks leave `oldest` on a freed frame and
    // the claim errs there (mutant SR08); with D2 not unlinking, the claim
    // meets a freed frame in the list (mutant SR23). Each is `Err`, the
    // table broken. (After the map phase the claim could not tell: the map
    // phase's own unlink of this newest copy resets `oldest` and `newest`,
    // and finds the list D2 left broken empty.)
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
    for i in 0..3u32 {
        assert_eq!(
            pool.reserve_slot(i).unwrap(),
            ReserveSlotInfo::Free,
            "reserve frame {i}"
        );
    }
    let claimed = pool
        .reserve_claim()
        .expect("the copies' list is whole after the data phase")
        .expect("MapLeaf 1's copy is in the copies' list");
    assert_eq!(
        claimed.index(),
        3,
        "the claim took a copy other than MapLeaf 1's"
    );
    assert_eq!(
        pool.reserve_slot(3).unwrap(),
        ReserveSlotInfo::Taken,
        "the claimed frame, still held by the claim"
    );
    claimed.release_unused();
    // The claim wrote MapLeaf 1's copy and listed it: a record at content
    // epoch 1 whose slot holds MapLeaf 1's page. No copy is left, and none is
    // met.
    let rc = pool
        .image_record(ImageKey::map(0, 1))
        .unwrap()
        .expect("the claim of MapLeaf 1's copy is listed");
    assert_eq!(rc.epoch, 1, "the claim's record");
    {
        let bytes = slot_bytes(&file, rc.slot).unwrap();
        let id = nucleus_store::map::position_id(nucleus_store::map::Radix::Map, 0, 1).unwrap();
        nucleus_store::page::verify(&bytes, &rc, id).unwrap();
    }
    assert_eq!(pool.image_list_info().unwrap().records, 5);
    assert!(
        pool.reserve_claim().unwrap().is_none(),
        "a copy is left in the list after the data phase"
    );
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: 5,
            free: 5,
            copies: 0,
            taken: 0,
            detached: 0
        }
    );
    // The map phase: MapLeaf 1's frame is at epoch 2 and its copy is gone,
    // so its source is the claim's record; once its page is written, the
    // record's slot, which is neither the MapLeaf's current home nor
    // pending, is released (M5).
    pool.step2_map().unwrap();
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: 5,
            free: 5,
            copies: 0,
            taken: 0,
            detached: 0
        }
    );
    assert!(
        pool.reserve_claim().unwrap().is_none(),
        "a copy is left in the list after the data phase"
    );
    assert!(
        released_by_map(&pool, &file, rc.slot, 1).unwrap(),
        "the map phase did not release the claim's record slot"
    );
    assert_eq!(pool.poison().class(), None);
}

/// Whether the map phase released `slot`, which the list recorded for
/// MapLeaf `i` and the map phase rewrote (card A-3c-C-C, Work 6's M5): after
/// the checkpoint the slot is `Free`, or a write of the map phase later than
/// its write of MapLeaf `i`'s page landed on it, since `alloc` takes the
/// lowest free slot (§4.5) and only a released slot can be taken there.
fn released_by_map(
    pool: &Pool<WbFile, StdPrimitives>,
    file: &WbFile,
    slot: u64,
    i: u64,
) -> Result<bool, String> {
    if pool.slot_use(slot).map_err(said)? == SlotUse::Free {
        return Ok(true);
    }
    let writes = file.writes();
    let at = writes
        .iter()
        .rposition(|w| w.kind == 6 && w.id == i)
        .ok_or_else(|| format!("MapLeaf {i}'s page was never written"))?;
    Ok(writes[at + 1..]
        .iter()
        .any(|w| w.offset / u64::from(PS) == slot))
}

/// The fixture of the header-lag tests (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F1 (c); OP-B1): page 7 written at epoch 1 by the fixture's
/// evictions and reloaded clean; after the first flip (image 1, which no
/// checkpoint completes) it is touched, so its content epoch is 2 while its
/// header still says 1; a second flip then opens image 2 (`e` 3, `k` 2),
/// whose map needs the page's epoch-2 content. `dirty` names the pages the
/// fixture leaves dirty at content epoch 1; page 7 is not among them. The
/// file and the pool.
fn lag_fixture(dirty: &[u64]) -> Result<(Arc<WbFile>, Pool<WbFile, StdPrimitives>), String> {
    const LAG: u64 = 7;
    if dirty.contains(&LAG) {
        return Err("page 7 is the lagging page, clean at the fixture's flip".to_string());
    }
    let (file, pool) = ckpt_fixture::<StdPrimitives>(31, dirty, &[], false)?;
    {
        let p = pin(&pool, lpid(LAG), &Hold::nothing()).map_err(said)?;
        let g = p.latch_shared().map_err(said)?;
        let h = nucleus_store::page::read_header(&g).map_err(said)?;
        if g.is_dirty() || g.content_epoch() != 1 || h.epoch != 1 {
            return Err(format!(
                "page 7 is dirty {} at content epoch {} with header epoch {}, not clean at \
                 content epoch 1 with header epoch 1",
                g.is_dirty(),
                g.content_epoch(),
                h.epoch
            ));
        }
    }
    {
        let p = pin(&pool, lpid(LAG), &Hold::nothing()).map_err(said)?;
        s3_touch(&pool, &p, 0x77).map_err(said)?;
    }
    let e = s1_flip(&pool).map_err(said)?;
    if e != 3 {
        return Err(format!("the second flip gave epoch {e}, not 3"));
    }
    {
        let p = pin(&pool, lpid(LAG), &Hold::nothing()).map_err(said)?;
        let g = p.latch_shared().map_err(said)?;
        let h = nucleus_store::page::read_header(&g).map_err(said)?;
        if !g.is_dirty() || g.content_epoch() != 2 || h.epoch != 1 {
            return Err(format!(
                "page 7 is dirty {} at content epoch {} with header epoch {}, not dirty at \
                 content epoch 2 with header epoch 1, the lag",
                g.is_dirty(),
                g.content_epoch(),
                h.epoch
            ));
        }
    }
    let list = pool.image_list_info().map_err(said)?;
    if list.image != Some(2) || list.records != 0 {
        return Err(format!(
            "the list is {list:?}, not open and empty for image 2"
        ));
    }
    Ok((file, pool))
}

/// `data_phase_rewrites_lagged_header` (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F1 (c); OP-B1; S-STORE §13 step 2: the record's epoch is the
/// content epoch, and the read-back's `page::verify` refuses a slot whose
/// header epoch differs from its record's): page 7 is dirty at content
/// epoch 2 with a header at epoch 1 when the data phase writes it for image
/// 2. D1 writes the header at the content epoch, so the slot passes
/// `page::verify` (mutant SS21: the header keeps the bytes' epoch 1).
#[test]
fn data_phase_rewrites_lagged_header() {
    let (file, pool) = lag_fixture(&[]).unwrap();
    assert_eq!(pool.epoch().unwrap(), 3);
    let phase = pool.step2_data().unwrap();
    assert_eq!(
        phase,
        DataPhase {
            written: 1,
            adopted: 1,
            copies_written: 0
        }
    );
    let r = pool
        .image_record(ImageKey::Lpid(7))
        .unwrap()
        .expect("page 7 is listed");
    check_record(&file, r, 7, 2, 0x77, "page 7's record").unwrap();
    assert_eq!(pool.entry_of(7).unwrap(), r, "page 7 is adopted");
    assert_eq!(
        pool.image_list_info().unwrap(),
        ImageListInfo {
            image: Some(2),
            records: 1,
            in_flight: 0
        }
    );
    assert_eq!(pool.poison().class(), None);
}

/// `claim_rewrites_lagged_header` (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F1 (c); OP-B1; S-STORE §5.6 "Reserve", K8: the header is
/// written "as E3", at the copy's content epoch): page 7's first touch
/// after the second flip copies it at content epoch 2, and the copy's bytes
/// carry the lagging header, at epoch 1. The reserve then fills with copies
/// of pages 1 to 4, dirty at content epoch 1, and page 5's first touch,
/// which finds nothing to draw, claims the oldest copy, page 7's. The claim
/// writes the header at the copy's content epoch, so the slot passes
/// `page::verify` (mutant SR57: the header keeps the bytes' epoch 1).
#[test]
fn claim_rewrites_lagged_header() {
    let (file, pool) = lag_fixture(&[1, 2, 3, 4, 5]).unwrap();
    first_touch(&pool, lpid(7), 0x78).unwrap();
    assert_eq!(
        pool.reserve_slot(0).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(7),
            content_epoch: 2,
            seq: 0
        },
        "page 7's copy, the oldest"
    );
    for x in [1u64, 2, 3, 4] {
        first_touch(&pool, lpid(x), dirty_marker(x)).unwrap();
    }
    assert_eq!(
        pool.reserve_find(ImageKey::Lpid(7)).unwrap(),
        Some(0),
        "page 7's copy is still in the reserve"
    );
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
    // Page 5's first touch: the draw finds nothing, and the claim takes the
    // oldest copy, page 7's.
    first_touch(&pool, lpid(5), dirty_marker(5)).unwrap();
    let r = pool
        .image_record(ImageKey::Lpid(7))
        .unwrap()
        .expect("the claim's record is listed");
    // The slot carries the epoch-2 content, page 7's marker 0x77 from its
    // touch at epoch 2, under a header at epoch 2.
    check_record(&file, r, 7, 2, 0x77, "the claim's record of page 7").unwrap();
    assert_eq!(
        pool.reserve_slot(0).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(5),
            content_epoch: 1,
            seq: 5
        },
        "page 5's copy, installed in the claimed frame"
    );
    assert_eq!(pool.image_list_info().unwrap().records, 1);
    assert_eq!(pool.poison().class(), None);
}

/// `data_phase_rewrites_lagged_copy_header` (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F1 (c); OP-B1; S-STORE §13 step 2's D2: a copy is written at
/// its content epoch): page 7's first touch after the second flip copies it
/// at content epoch 2, with the lagging header. The data phase writes pages
/// 1 to 4 and page 7's copy, whose header D2 writes at the copy's content
/// epoch, so the slot passes `page::verify` (mutant SS37: the header keeps
/// the bytes' epoch 1).
#[test]
fn data_phase_rewrites_lagged_copy_header() {
    let (file, pool) = lag_fixture(&[1, 2, 3, 4]).unwrap();
    let old = pool.entry_of(7).unwrap();
    assert_eq!(old.epoch, 1);
    first_touch(&pool, lpid(7), 0x78).unwrap();
    let phase = pool.step2_data().unwrap();
    assert_eq!(
        phase,
        DataPhase {
            written: 4,
            adopted: 4,
            copies_written: 1
        }
    );
    let r = pool
        .image_record(ImageKey::Lpid(7))
        .unwrap()
        .expect("page 7's copy is listed");
    // The copy carries the epoch-2 content under a header at epoch 2, and
    // is never adopted.
    check_record(&file, r, 7, 2, 0x77, "the copy's record of page 7").unwrap();
    assert_eq!(pool.entry_of(7).unwrap(), old, "page 7's entry");
    assert_eq!(pool.reserve_slot(0).unwrap(), ReserveSlotInfo::Free);
    assert_eq!(
        pool.image_list_info().unwrap(),
        ImageListInfo {
            image: Some(2),
            records: 5,
            in_flight: 0
        }
    );
    assert_eq!(pool.poison().class(), None);
}

/// `data_phase_first_and_last_frame` (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F1 (d); S-STORE §13 step 2: "the dirty frames with content
/// epoch `≤ k`", every one): D1 passes every ordinary frame, the first and
/// the last. In the checkpoint fixture the sixth dirty page, LPID 6, sits in
/// frame 0 (mutant SS04: D1 passes frames `1..N` and writes five); in
/// [`ckpt_fixture_full`] 32 pages made and never evicted take every ordinary
/// frame, and LPID 32, dirty since its creation at content epoch 1, sits in
/// frame `N − 1` (mutant SS03: D1 passes frames `0..N − 1` and writes 31).
/// That fixture pre-touches its nine MapLeafs, which leaves four records of
/// map pages in the list; the data phase adds 32.
#[test]
fn data_phase_first_and_last_frame() {
    // Frame 0.
    {
        let (file, pool) =
            ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5, 6], &[], false).unwrap();
        let n = pool.reserve_frames().start;
        assert_eq!(n, 41, "N = F − R is 46 − 5 at n 3");
        // Card A-3c-C-C, Work 8: the adoptions set entries in MapLeafs 0 and
        // 1, pre-touched first (§5.6); the pages' frames do not move.
        s3_touch_leaves(&pool, &[0, 1]).unwrap();
        assert_eq!(
            frame_of(&pool, lpid(6)).unwrap(),
            FrameId(0),
            "the fixture puts Lpid(6) in frame 0"
        );
        for x in 1..=5u64 {
            assert!(frame_of(&pool, lpid(x)).unwrap().0 > 0, "Lpid({x})");
        }
        let phase = pool.step2_data().unwrap();
        assert_eq!(
            phase,
            DataPhase {
                written: 6,
                adopted: 6,
                copies_written: 0
            }
        );
        for x in 1..=6u64 {
            let r = pool
                .image_record(ImageKey::Lpid(x))
                .unwrap()
                .expect("the page is listed");
            check_record(&file, r, x, 1, dirty_marker(x), "the record").unwrap();
            assert_eq!(pool.entry_of(x).unwrap(), r, "page {x} is adopted");
        }
        assert_eq!(
            pool.image_list_info().unwrap(),
            ImageListInfo {
                image: Some(1),
                records: 6,
                in_flight: 0
            }
        );
        assert_eq!(pool.poison().class(), None);
    }
    // Frame N − 1.
    let (file, pool) = ckpt_fixture_full::<StdPrimitives>().unwrap();
    let n = pool.reserve_frames().start;
    assert_eq!(n, 41, "N = F − R is 46 − 5 at n 3");
    assert_eq!(
        frame_of(&pool, lpid(32)).unwrap(),
        FrameId(n - 1),
        "the fixture puts Lpid(32) in frame N − 1"
    );
    assert_eq!(
        frame_of(&pool, lpid(1)).unwrap(),
        FrameId(1),
        "the first page made is in frame 1"
    );
    assert_eq!(
        pool.frame_info(FrameId(n - 1)).unwrap().state,
        FrameState::Resident,
        "frame N − 1 holds a page"
    );
    let phase = pool.step2_data().unwrap();
    assert_eq!(
        phase,
        DataPhase {
            written: 32,
            adopted: 32,
            copies_written: 0
        }
    );
    for x in [1u64, 2, 31, 32] {
        let r = pool
            .image_record(ImageKey::Lpid(x))
            .unwrap()
            .expect("the page is listed");
        // A page made by the fixture carries the marker `0x10 + x % 0x30`.
        let marker = u8::try_from(0x10 + x % 0x30).unwrap();
        check_record(&file, r, x, 1, marker, "the record").unwrap();
        assert_eq!(pool.entry_of(x).unwrap(), r, "page {x} is adopted");
    }
    assert_eq!(
        pool.image_list_info().unwrap(),
        ImageListInfo {
            image: Some(1),
            records: 36,
            in_flight: 0
        }
    );
    assert_eq!(pool.poison().class(), None);
}

/// What the hook of `claim_register_held_through_append` records at one
/// point (card A-3c-C-B's rework): whether page 1 has a record, the
/// register's count, the frame the index holds for page 1, and what reserve
/// frame 0 holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RegisterProbe {
    /// `image_record(Lpid(1))` is set.
    listed: bool,
    /// The register's count.
    in_flight: u32,
    /// `reserve_find(Lpid(1))`.
    found: Option<u32>,
    /// `reserve_slot(0)`.
    slot0: ReserveSlotInfo,
}

/// `claim_register_held_through_append` (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F2, the gate's OWN1; S-STORE §5.6 "Reserve", K7 and K10: the
/// frame is registered before the write and "the register is left" only
/// after the record is appended; R-1-memory §4.3: the register A-3c-C-C's
/// drain waits on): the reserve full of copies of pages 1 to 5, a first
/// touch of page 6 claims page 1's copy. At `ClaimWritten` no record is
/// listed and the register holds the frame; at `ImageAppended`, after the
/// append, the record is listed and the register still holds the frame,
/// which leaves it only by `ClaimRecorded` (mutant OWN1: the claim drops
/// its guard after the write, before the append, so the register is empty
/// at `ImageAppended` while a concurrent drain could pass). Card A-3c-C-C,
/// Work 10b (verdict A-3c-C-B NIT-1): the pool is owned by the test behind
/// an `Arc` the hook shares, and the hook is removed before the test ends, so
/// the pool drops with it instead of being leaked.
#[test]
fn claim_register_held_through_append() {
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2, 3, 4, 5, 6], &[], false).unwrap();
    let pool: Arc<Pool<WbFile, StdPrimitives>> = Arc::new(pool);
    let f_n = FrameId(pool.reserve_frames().start);
    for x in 1..=5u64 {
        first_touch(&pool, lpid(x), u8::try_from(0xA0 + x).unwrap()).unwrap();
    }
    assert_eq!(pool.reserve_find(ImageKey::Lpid(1)).unwrap(), Some(0));
    let seen: Arc<Mutex<Vec<(HookPoint, RegisterProbe)>>> = Arc::new(Mutex::new(Vec::new()));
    {
        let seen = Arc::clone(&seen);
        let hook_pool = Arc::clone(&pool);
        pool.set_hook(Some(Arc::new(move |point, _key, frame| {
            // Hooks fire holding no pool mutex, so each report can be read.
            if frame == f_n
                && matches!(
                    point,
                    HookPoint::ClaimWritten | HookPoint::ImageAppended | HookPoint::ClaimRecorded
                )
            {
                let probe = RegisterProbe {
                    listed: hook_pool.image_record(ImageKey::Lpid(1)).unwrap().is_some(),
                    in_flight: hook_pool.image_list_info().unwrap().in_flight,
                    found: hook_pool.reserve_find(ImageKey::Lpid(1)).unwrap(),
                    slot0: hook_pool.reserve_slot(0).unwrap(),
                };
                lock(&seen).push((point, probe));
            }
        })));
    }
    first_touch(&pool, lpid(6), 0xA6).unwrap();
    // The hook is removed: it held the pool's own `Arc`.
    pool.set_hook(None);
    let seen = lock(&seen).clone();
    let points: Vec<HookPoint> = seen.iter().map(|(point, _)| *point).collect();
    assert_eq!(
        points,
        vec![
            HookPoint::ClaimWritten,
            HookPoint::ImageAppended,
            HookPoint::ClaimRecorded
        ]
    );
    let claiming = ReserveSlotInfo::Claiming {
        key: ImageKey::Lpid(1),
        content_epoch: 1,
        seq: 0,
    };
    // At `ClaimWritten`: nothing listed, the register holds the frame, and
    // the copy still findable.
    assert_eq!(
        seen[0].1,
        RegisterProbe {
            listed: false,
            in_flight: 1,
            found: Some(0),
            slot0: claiming
        }
    );
    // At `ImageAppended`: the record is in the list and the copy is no
    // longer findable, and the register still holds the frame.
    assert_eq!(
        seen[1].1,
        RegisterProbe {
            listed: true,
            in_flight: 1,
            found: None,
            slot0: ReserveSlotInfo::Taken
        }
    );
    // At `ClaimRecorded`: the register is left.
    assert_eq!(
        seen[2].1,
        RegisterProbe {
            listed: true,
            in_flight: 0,
            found: None,
            slot0: ReserveSlotInfo::Taken
        }
    );
    assert_eq!(pool.poison().class(), None);
}

/// `prev_epoch_register_held_through_append` (card A-3c-C-B's rework;
/// verdict A-3c-C-B-F2, the gate's OWN2; S-STORE §5.2: "the write's record
/// is also appended to the image-record list (§13 step 2) before the
/// victim's latch is released"; Work 5a: the victim's frame is registered
/// before E3 and the guard is dropped after `ImageAppended`): page 1 dirty
/// at content epoch 1 after the flip is evicted by the previous-epoch
/// write. At `VictimWritten` no record is listed and the register holds the
/// frame; at `ImageAppended`, after the append, the record is listed and
/// the register still holds the frame, which it has left by `EvictEntrySet`
/// (mutant OWN2: the write drops its guard after `VictimWritten`, before
/// the append). Card A-3c-C-C, Work 10b (verdict A-3c-C-B NIT-1): the pool
/// is owned by the test behind an `Arc` the hook shares, and the hook is
/// removed before the test ends, so the pool drops with it instead of being
/// leaked.
#[test]
fn prev_epoch_register_held_through_append() {
    let (_file, pool, _f_x) = prev_epoch_fixture(1).unwrap();
    let pool: Arc<Pool<WbFile, StdPrimitives>> = Arc::new(pool);
    let seen: Arc<Mutex<Vec<(HookPoint, bool, u32)>>> = Arc::new(Mutex::new(Vec::new()));
    {
        let seen = Arc::clone(&seen);
        let hook_pool = Arc::clone(&pool);
        pool.set_hook(Some(Arc::new(move |point, key, _frame| {
            // Hooks fire holding no pool mutex, so each report can be read.
            if key == lpid(1)
                && matches!(
                    point,
                    HookPoint::VictimWritten | HookPoint::ImageAppended | HookPoint::EvictEntrySet
                )
            {
                let listed = hook_pool.image_record(ImageKey::Lpid(1)).unwrap().is_some();
                let in_flight = hook_pool.image_list_info().unwrap().in_flight;
                lock(&seen).push((point, listed, in_flight));
            }
        })));
    }
    assert!(matches!(
        evict(&pool, lpid(1)).unwrap(),
        EvictOutcome::Obtained(_)
    ));
    // The hook is removed: it held the pool's own `Arc`.
    pool.set_hook(None);
    let seen = lock(&seen).clone();
    assert_eq!(
        seen,
        vec![
            (HookPoint::VictimWritten, false, 1),
            (HookPoint::ImageAppended, true, 1),
            (HookPoint::EvictEntrySet, true, 0)
        ]
    );
    assert_eq!(pool.image_list_info().unwrap().in_flight, 0);
    assert_eq!(pool.poison().class(), None);
}

/// `claim_refused_copy_stays_findable` (card A-3c-C-B's rework; verdict
/// A-3c-C-B-F2, the gate's OWN3; S-STORE §5.6 "Reserve": "the claim appends
/// the record before it makes the copy unfindable, so that at every instant
/// the page's epoch-`k` content is in a copy that a lookup finds or in a
/// record"): the reserve holds page 1's copy and the list already records
/// page 1, so the claim's append is refused, `Internal`, which marks the
/// store. The claimed copy stays `Claiming` and findable at its frame: K10
/// removes the index entry only after an append that succeeded (mutant
/// OWN3: the entry is removed before the append, so the refused claim
/// leaves the page's epoch-`k` content neither a findable copy nor this
/// claim's record). The three diagnostics are reports, which a marked store
/// answers.
#[test]
fn claim_refused_copy_stays_findable() {
    let (_file, pool) = ckpt_fixture::<StdPrimitives>(31, &[1, 2], &[], false).unwrap();
    first_touch(&pool, lpid(1), 0x81).unwrap();
    assert_eq!(
        pool.reserve_slot(0).unwrap(),
        ReserveSlotInfo::Copy {
            key: ImageKey::Lpid(1),
            content_epoch: 1,
            seq: 0
        }
    );
    assert_eq!(pool.reserve_find(ImageKey::Lpid(1)).unwrap(), Some(0));
    // The list records page 1: the claim's own append will be refused.
    pool.image_list_probe()
        .unwrap()
        .append(ImageKey::Lpid(1), home(3))
        .unwrap();
    assert_eq!(pool.image_list_info().unwrap().records, 1);
    let got = pool.reserve_claim().map(|_| ());
    refused_internal("a claim of a copy whose page the list records", &got, &pool).unwrap();
    // K6 made the copy `Claiming`; the refused append left it in the index.
    assert_eq!(
        pool.reserve_slot(0).unwrap(),
        ReserveSlotInfo::Claiming {
            key: ImageKey::Lpid(1),
            content_epoch: 1,
            seq: 0
        },
        "the refused claim's copy"
    );
    assert_eq!(
        pool.reserve_find(ImageKey::Lpid(1)).unwrap(),
        Some(0),
        "the refused claim's copy is still findable"
    );
    assert_eq!(
        pool.reserve_info().unwrap(),
        ReserveInfo {
            frames: 5,
            free: 4,
            copies: 0,
            taken: 1,
            detached: 0
        }
    );
    // The list's own record stands, and the register was left.
    assert_eq!(pool.image_record(ImageKey::Lpid(1)).unwrap(), Some(home(3)));
    assert_eq!(
        pool.image_list_info().unwrap(),
        ImageListInfo {
            image: Some(1),
            records: 1,
            in_flight: 0
        }
    );
}
