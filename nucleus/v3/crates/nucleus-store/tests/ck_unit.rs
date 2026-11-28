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

mod wb_support;

use nucleus_store::StoreError;
use nucleus_store::buf::{
    FrameId, FrameState, H_MIN, IMAGE_RECORD_BYTES, ImageKey, ImageListInfo, Pool, PoolConfig,
    PoolStats, Record,
};
use nucleus_store::meta::Ref;
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::drive::s1_flip;
use wb_support::fail::{assert_class, class_of};
use wb_support::file::WbFile;
use wb_support::oracle::WbOracle;
use wb_support::{H_MIN_TEST, PS, f_min, min_f, wb_pool};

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
