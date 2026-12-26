//! Card A-3c-B's single-threaded tests of fail-stop (Work 15.1; S-STORE
//! §9.2 and its error table): the class of every `StoreError`, the context
//! rule of `raise`, the first class winning, the checks at every
//! acquisition, constructors marking nothing, the order of `fail_stop`, an
//! eviction's errors poisoning, and the refusals no test drove.
//!
//! Fixtures are A-3c's (`wb_support`: `PS` 4096, `MARK` 100, `wb_pool`,
//! `H_MIN_TEST`, the S3 drivers, `WbFile` with its fault switches and write
//! log). Every marker is a distinct byte. Outside `#[test]` functions the
//! helpers return `Result` and never unwrap; nothing reads a clock.
//!
//! Mutants: INVARIANT-AS-CORRUPT (`sqlstate_table`),
//! RAISE-READ-XX001-POISONS, RAISE-GATED-XX001-UNMARKED (`raise_contexts`),
//! MARK-OVERWRITES (`poison_first_class_wins`), NO-CHECK in six forms
//! (`poison_checks_every_acquisition`), POISON-AFTER-UNLATCH,
//! BROADCAST-BEFORE-RELEASE (`fail_stop_order`), OTHER-CLASS-UNMAPPED
//! (`fail_stop_maps_other_classes`), EVICT-WRITE-ERR-UNMARKED,
//! GROWTH-ERR-UNMARKED (`evict_error_poisons`), REFUSAL-ACCEPTED in four
//! forms (`refusals_poison`).
//!
//! Card A-3c-C-E adds (Work 8; verdict A-3c-B's follow-up A-3c-B-F2 item 3;
//! the sweep's R019, R021, R022, X014 and R224): the context rule where
//! `raise_contexts` does not reach, a gated pin's load failing at P7, at the
//! short read or with P8's read error (`raise_contexts_load`; mutants
//! GATED-LOAD-UNMARKED and CLIENT-LOAD-MARKS), and a gated reservation that
//! ends in `PoolStarved` (`gated_pool_starved_marks`; mutants
//! STARVED-UNMARKED and STARVED-UNRAISED).

mod wb_support;

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;

use nucleus_env::{EnvError, File};
use nucleus_store::StoreError;
use nucleus_store::buf::{
    CreateOutcome, FrameId, Hold, LpidAlloc, PageKey, Pool, PoolConfig, SlotAlloc, SlotInit,
    SlotStats,
};
use nucleus_store::meta::Ref;
use nucleus_store::page::Kind;
use nucleus_store::poison::{Context, ENGINE_INVARIANT, Poison, Sqlstate};
use nucleus_store::sync::StdPrimitives;
use wb_support::drive::{evict, evict_out, s3_free, s3_new_page};
use wb_support::fail::{assert_class, assert_stopped, class_of, is_stopped};
use wb_support::file::WbFile;
use wb_support::{H_MIN_TEST, PS, min_f, pin, wb_pool};

use nucleus_store::poison::Sqlstate as S;

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// An error as text.
fn said<E: std::fmt::Debug>(e: E) -> String {
    format!("{e:?}")
}

/// The injected I/O error of a failed `write_at`.
fn env_io() -> EnvError {
    EnvError::Io {
        op: "write_at",
        path: "data".into(),
        kind: ErrorKind::Other,
        detail: "injected".into(),
    }
}

/// The `NoSpace` error of a failed `set_len`.
fn env_no_space() -> EnvError {
    EnvError::NoSpace {
        op: "set_len",
        path: "data".into(),
    }
}

/// A-3c's fixture of one caller on a file whose slots are all used at
/// construction (`SlotInit::Given` with no free slot): the first dirty
/// eviction must grow the file.
fn fixture_no_free_slot() -> Result<(Arc<WbFile>, Pool<WbFile, StdPrimitives>), String> {
    assert_eq!(min_f(1), 18);
    let file = Arc::new(WbFile::new().map_err(said)?);
    file.set_len(600 * u64::from(PS)).map_err(said)?;
    let cfg = PoolConfig {
        frames: 18,
        page_size: PS,
        callers: 1,
    };
    let wb = nucleus_store::buf::WriteBackConfig {
        epoch: 1,
        slot_count: 600,
        slots: SlotInit::Given {
            free: Vec::new(),
            pending: Vec::new(),
        },
        next_lpid: 1,
        free_lpids: Vec::new(),
        fanout: 4,
    };
    let pool = Pool::<WbFile, StdPrimitives>::with_writeback_below_minimum_for_tests(
        Arc::clone(&file),
        cfg,
        wb,
    )
    .map_err(said)?;
    Ok((file, pool))
}

/// S-STORE's error table and Work 2.2's list, written in the test: every
/// `StoreError` variant once (a new variant fails to compile in the match
/// below until it is listed), its code, and the two predicates for all eight
/// classes.
#[test]
fn sqlstate_table() {
    use StoreError::*;
    let table: Vec<(StoreError, &'static str)> = vec![
        (Io(std::io::Error::other("x")), "58030"),
        (Corrupt("x".into()), "XX001"),
        (ValueTooLarge(5000), "54000"),
        (KeyTooLarge(5000), "54000"),
        (OutOfRange(nucleus_store::PageId(9)), "XX000"),
        (PoolStarved, "53200"),
        (Invalid("x".into()), "XX000"),
        (Poisoned("x".into()), "XX000"),
        (Env(env_no_space()), "53100"),
        (Env(env_io()), "58030"),
        (OutOfMemory("x".into()), "53200"),
        (
            BelowMinimum {
                frames: 1,
                minimum: 34,
            },
            "53200",
        ),
        (HeightBound { depth: 6, bound: 5 }, "53200"),
        (Restart(nucleus_store::buf::Restart::FlipPending), "XX000"),
        (Internal("x".into()), "XX000"),
        (Parameter("x".into()), "22023"),
        (NoStore("x".into()), "58030"),
        (
            LaterFormat {
                place: nucleus_store::open::Place::Page0,
                format_version: 2,
            },
            "55000",
        ),
        (LastImage(9), "54000"),
        (NotBuilt("x".into()), "0A000"),
        (Stopped(S::InternalError), "XX000"),
        (Stopped(S::DataCorrupted), "XX001"),
        (Stopped(S::IoError), "58030"),
        (Stopped(S::DiskFull), "53100"),
        (Stopped(S::OutOfMemory), "53200"),
    ];
    for (e, code) in &table {
        assert_eq!(e.sqlstate().code(), *code, "{e:?}");
    }
    // The match with no wildcard over the variant.
    for (e, _) in &table {
        let listed = match e {
            Io(_)
            | Corrupt(_)
            | ValueTooLarge(_)
            | KeyTooLarge(_)
            | OutOfRange(_)
            | PoolStarved
            | Invalid(_)
            | Poisoned(_)
            | Env(_)
            | OutOfMemory(_)
            | BelowMinimum { .. }
            | HeightBound { .. }
            | Restart(_)
            | Internal(_)
            | Parameter(_)
            | NoStore(_)
            | LaterFormat { .. }
            | LastImage(_)
            | NotBuilt(_)
            | Stopped(_) => true,
        };
        assert!(listed);
    }
    let classes: [(Sqlstate, &'static str, bool, bool); 10] = [
        (S::InternalError, "XX000", true, true),
        (S::DataCorrupted, "XX001", false, true),
        (S::IoError, "58030", false, true),
        (S::DiskFull, "53100", false, true),
        (S::OutOfMemory, "53200", false, true),
        (S::ProgramLimitExceeded, "54000", false, false),
        (S::ObjectNotInPrerequisiteState, "55000", false, false),
        (S::ObjectInUse, "55006", false, false),
        (S::InvalidParameterValue, "22023", false, false),
        (S::FeatureNotSupported, "0A000", false, false),
    ];
    for (class, code, anywhere, in_operation) in classes {
        assert_eq!(class.code(), code, "{class:?}");
        assert_eq!(class.poisons_in_any_context(), anywhere, "{class:?}");
        assert_eq!(class.poisons_in_operation(), in_operation, "{class:?}");
    }
    // The constant of every engine invariant violation and panic is XX000.
    assert_eq!(ENGINE_INVARIANT.code(), "XX000");
    assert!(ENGINE_INVARIANT.poisons_in_any_context());
}

/// S-STORE §9.2's context rule, on an independent table in the test: an
/// error of each class raised in each `Context` on a fresh `Poison` comes
/// back unchanged and marks or does not as the table says; then through the
/// pool, a client's read of a corrupt page poisons nothing and the same read
/// inside a gated operation poisons with XX001.
#[test]
fn raise_contexts() {
    type Mk = fn() -> StoreError;
    // (the error, what a client read marks, what an operation marks)
    let table: Vec<(Mk, Option<Sqlstate>, Option<Sqlstate>)> = vec![
        (
            || StoreError::Corrupt("x".into()),
            None,
            Some(S::DataCorrupted),
        ),
        (|| StoreError::Env(env_io()), None, Some(S::IoError)),
        (|| StoreError::Env(env_no_space()), None, Some(S::DiskFull)),
        (
            || StoreError::OutOfMemory("x".into()),
            None,
            Some(S::OutOfMemory),
        ),
        (|| StoreError::PoolStarved, None, Some(S::OutOfMemory)),
        (
            || StoreError::Invalid("x".into()),
            Some(S::InternalError),
            Some(S::InternalError),
        ),
        (
            || StoreError::Poisoned("x".into()),
            Some(S::InternalError),
            Some(S::InternalError),
        ),
        (
            || StoreError::Internal("x".into()),
            Some(S::InternalError),
            Some(S::InternalError),
        ),
        (|| StoreError::KeyTooLarge(5000), None, None),
        (
            || StoreError::Restart(nucleus_store::buf::Restart::FlipPending),
            None,
            None,
        ),
        (|| StoreError::Stopped(S::IoError), None, None),
    ];
    for (mk, read, operation) in table {
        for (ctx, want) in [(Context::ClientRead, read), (Context::Operation, operation)] {
            let poison = Poison::<StdPrimitives>::new();
            let raised = poison.raise(mk(), ctx);
            assert_eq!(said(&raised), said(mk()), "raised unchanged in {ctx:?}");
            assert_eq!(poison.class(), want, "{raised:?} in {ctx:?}");
            match want {
                Some(class) => {
                    let check = poison.check();
                    assert!(is_stopped(&check, class), "{check:?}");
                    assert!(!poison.mark(S::InternalError), "a second mark is refused");
                    assert_eq!(poison.class(), Some(class));
                }
                None => assert_eq!(poison.check().map_err(said), Ok(())),
            }
        }
    }

    // Through the pool: a client read of a corrupt page never poisons.
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    for m in [0xA1u8, 0xA2] {
        let (x, p) = s3_new_page(&pool, m).unwrap();
        assert_eq!(x, u64::from(m - 0xA0));
        drop(p);
    }
    // `L` is LPID 1, written to a home; its home's byte 200 is damaged.
    evict_out(&pool, lpid(1)).unwrap();
    let home = pool.entry_of(1).unwrap().slot;
    file.poke(home * u64::from(PS) + 200, &[0xFF]).unwrap();
    let refused = pool.pin_page(lpid(1), &Hold::nothing());
    assert!(
        matches!(&refused, Err(StoreError::Corrupt(_))),
        "{refused:?}"
    );
    assert_eq!(
        pool.poison().class(),
        None,
        "a client read's XX001 marks nothing"
    );
    assert_eq!(pool.poison().class(), None);
    let again = pool.pin_page(lpid(2), &Hold::nothing());
    assert!(again.is_ok(), "a good page still pins: {again:?}");
    drop(again);
    // The same pin inside a gated operation poisons with XX001.
    let g = pool.gate_try_shared().unwrap().unwrap();
    let gated = pool.pin_page(lpid(1), &Hold::gated(&g));
    assert!(matches!(&gated, Err(StoreError::Corrupt(_))), "{gated:?}");
    assert_eq!(class_of(&gated), Some(S::DataCorrupted));
    assert_eq!(pool.poison().class(), Some(S::DataCorrupted));
    drop(g);
    let later = pool.gate_try_shared().map(|_| ());
    assert!(is_stopped(&later, S::DataCorrupted), "{later:?}");
}

/// FS-ONE-MARK: the first class wins, on a `Poison` and through the pool.
#[test]
fn poison_first_class_wins() {
    let poison = Poison::<StdPrimitives>::new();
    assert!(poison.mark(S::DataCorrupted));
    assert!(!poison.mark(S::InternalError));
    assert_eq!(poison.class(), Some(S::DataCorrupted));
    assert!(!poison.mark(ENGINE_INVARIANT));
    assert_eq!(poison.class(), Some(S::DataCorrupted));

    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let e = pool.fail_stop(StoreError::Corrupt("first".into()), ());
    assert!(matches!(e, StoreError::Corrupt(_)), "{e:?}");
    assert_eq!(pool.poison().class(), Some(S::DataCorrupted));
    let e = pool.raise(StoreError::Invalid("later".into()), Context::Operation);
    assert!(matches!(e, StoreError::Invalid(_)), "{e:?}");
    assert_eq!(pool.poison().class(), Some(S::DataCorrupted));
    for later in [
        pool.reserve().map(|_| ()),
        pool.gate_try_shared().map(|_| ()),
        pool.pin_page(lpid(9), &Hold::nothing()).map(|_| ()),
    ] {
        assert!(is_stopped(&later, S::DataCorrupted), "{later:?}");
    }
}

/// What `poison_checks_every_acquisition` records before the mark: the
/// diagnostics that must not change.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Diag {
    stats: nucleus_store::buf::PoolStats,
    slots: SlotStats,
    lpids: nucleus_store::buf::LpidStats,
    shape: nucleus_store::buf::MapShape,
    own: SlotStats,
    map_pins: BTreeMap<u64, nucleus_store::buf::MapPinInfo>,
}

/// The record (every struct destructured with no `..`, so a field added
/// later fails to compile here until it is compared).
fn diagnose(
    pool: &Pool<WbFile, StdPrimitives>,
    own: &SlotAlloc<StdPrimitives>,
) -> Result<Diag, String> {
    let stats = pool.stats().map_err(said)?;
    let slots = pool.slot_stats().map_err(said)?;
    let lpids = pool.lpid_stats().map_err(said)?;
    let shape = pool.map_shape().map_err(said)?;
    let own_stats = own.stats().map_err(said)?;
    // Destructure with no `..`: each field is compared.
    let nucleus_store::buf::PoolStats {
        frames: _,
        free: _,
        reserved: _,
        loading: _,
        resident: _,
        orphan: _,
        reads: _,
        buckets: _,
        evictions: _,
        clock_hand: _,
        unpin_waiters: _,
    } = stats;
    let SlotStats {
        slot_count: _,
        free: _,
        pending: _,
        growths: _,
    } = slots;
    let SlotStats {
        slot_count: _,
        free: _,
        pending: _,
        growths: _,
    } = own_stats;
    let nucleus_store::buf::LpidStats {
        next_lpid: _,
        free: _,
    } = lpids;
    let nucleus_store::buf::MapShape {
        root_level: _,
        inners: _,
    } = shape;
    let mut map_pins = BTreeMap::new();
    for i in 0..pool.frames() {
        map_pins.insert(u64::from(i), pool.map_pin_info(FrameId(i)).map_err(said)?);
    }
    Ok(Diag {
        stats,
        slots,
        lpids,
        shape,
        own: own_stats,
        map_pins,
    })
}

/// Whether a call answered `Stopped(S::DataCorrupted)` or, on the twin, `Ok`
/// (`Some` where the call answers an option and the twin's argument makes it
/// succeed).
fn judge<T>(poisoned: bool, what: &str, r: Result<T, StoreError>) -> Result<(), String> {
    if poisoned {
        assert_stopped(what, &r, S::DataCorrupted)
    } else {
        r.map(|_| ())
            .map_err(|e| format!("{what} failed on the unpoisoned twin: {e}"))
    }
}

/// Work 5: every acquisition entry point checks the mark before and after.
/// Two twins of one fixture, one poisoned before the calls: on the sound
/// twin every call succeeds, so a `Stopped` on the poisoned twin is the
/// check's and not its argument's; afterwards the recorded diagnostics are
/// unchanged, and every diagnostic of Work 5's "not checked" list answers.
#[test]
fn poison_checks_every_acquisition() {
    probe_acquisitions(false).unwrap();
    probe_acquisitions(true).unwrap();
}

/// The body of [`poison_checks_every_acquisition`] for one twin.
fn probe_acquisitions(poisoned: bool) -> Result<(), String> {
    assert_eq!(min_f(1), 18);
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST)?;
    for m in [0xB1u8, 0xB2, 0xB3, 0xB4] {
        let (x, p) = s3_new_page(&pool, m).map_err(said)?;
        assert_eq!(x, u64::from(m - 0xB0));
        drop(p);
    }
    // Page 1 is evicted, so its load needs the file.
    evict_out(&pool, lpid(1)).map_err(said)?;
    let f3 = pool
        .frame_of(lpid(3))
        .map_err(said)?
        .ok_or("LPID 3 has no frame")?;
    let f4 = pool
        .frame_of(lpid(4))
        .map_err(said)?
        .ok_or("LPID 4 has no frame")?;
    let held_gate = pool.gate_shared().map_err(said)?;
    let held_pin = pin(&pool, lpid(2), &Hold::nothing()).map_err(said)?;
    let held_res = pool.reserve().map_err(said)?;
    let held_victim = pool
        .try_victim(f4)
        .map_err(said)?
        .ok_or("LPID 4's frame is no victim")?;
    // MapLeaf 1 (LPIDs 4..=7), pinned before the mark, as an allocation's
    // restart keeps it: an allocation that names it as held takes the
    // lowest free LPID under it and pins nothing of its own (S-STORE §5.6
    // "Restart", L1), so only the allocation's own checks can refuse it
    // (mutant ALLOC-LPIDS-NO-CHECK).
    let held_leaf = pool
        .pin_resident(PageKey::MapLeaf(1))
        .map_err(said)?
        .ok_or("MapLeaf 1 is not resident")?;
    let own = SlotAlloc::<StdPrimitives>::new(
        PS,
        600,
        256..258,
        SlotInit::Fresh,
        Arc::clone(pool.poison()),
    )
    .map_err(said)?;
    if poisoned {
        // The controller poisons: S3's stand-in.
        let e = pool.fail_stop(StoreError::Corrupt("S3: stand-in failure".into()), ());
        assert!(matches!(e, StoreError::Corrupt(_)), "{e:?}");
    }
    let before = diagnose(&pool, &own)?;

    // A `CurrentRef` that answers no reference: `pin` on a key no frame
    // holds answers `Unmapped` on the sound twin.
    struct NoMap;
    impl nucleus_store::buf::CurrentRef<WbFile> for NoMap {
        fn current_ref(&self, _pool: &Pool<WbFile>, _key: PageKey) -> Result<Ref, StoreError> {
            Ok(Ref::NULL)
        }
    }
    let no_map = NoMap;
    judge(poisoned, "pin", pool.pin(lpid(3), &no_map).map(|_| ()))?;
    judge(
        poisoned,
        "pin_with",
        pool.pin_with(lpid(3), &no_map, &Hold::nothing())
            .map(|_| ()),
    )?;
    judge(
        poisoned,
        "pin_page",
        pool.pin_page(lpid(3), &Hold::nothing()).map(|_| ()),
    )?;
    judge(
        poisoned,
        "pin_resident",
        pool.pin_resident(lpid(3)).map(|_| ()),
    )?;
    judge(poisoned, "pin_frame", pool.pin_frame(f3).map(|_| ()))?;
    judge(
        poisoned,
        "VictimGuard::pin_frame",
        held_victim.pin_frame().map(|_| ()),
    )?;
    judge(poisoned, "reserve", pool.reserve().map(|_| ()))?;
    judge(
        poisoned,
        "reserve_with",
        pool.reserve_with(&Hold::nothing()).map(|_| ()),
    )?;
    judge(poisoned, "try_reserve", pool.try_reserve().map(|_| ()))?;
    judge(
        poisoned,
        "try_reserve_with",
        pool.try_reserve_with(&Hold::nothing()).map(|_| ()),
    )?;
    judge(poisoned, "wait_settled", pool.wait_settled(lpid(3)))?;
    judge(poisoned, "try_victim", pool.try_victim(f3).map(|_| ()))?;
    judge(
        poisoned,
        "Pin::latch_shared",
        held_pin.latch_shared().map(|_| ()),
    )?;
    judge(
        poisoned,
        "Pin::latch_exclusive",
        held_pin.latch_exclusive().map(|_| ()),
    )?;
    judge(
        poisoned,
        "Pin::try_latch_shared",
        held_pin.try_latch_shared().map(|_| ()),
    )?;
    judge(
        poisoned,
        "Pin::try_latch_exclusive",
        held_pin.try_latch_exclusive().map(|_| ()),
    )?;
    judge(poisoned, "gate_shared", pool.gate_shared().map(|_| ()))?;
    judge(
        poisoned,
        "gate_try_shared",
        pool.gate_try_shared().map(|_| ()),
    )?;
    // A flip's hold needs no shared hold to be held: on the sound twin the
    // held gate is let go for it and taken again.
    let held_gate = if poisoned {
        judge(
            poisoned,
            "gate_exclusive",
            pool.gate_exclusive().map(|_| ()),
        )?;
        held_gate
    } else {
        drop(held_gate);
        judge(
            poisoned,
            "gate_exclusive",
            pool.gate_exclusive().map(|_| ()),
        )?;
        pool.gate_shared().map_err(said)?
    };
    judge(poisoned, "wait_for_flip", pool.wait_for_flip())?;
    judge(
        poisoned,
        "alloc_lpids",
        pool.alloc_lpids(1, &[], &held_gate).map(|_| ()),
    )?;
    // Under the held MapLeaf: on the sound twin it is `Taken` with no pin.
    let under_held = pool.alloc_lpids(1, &[1], &held_gate);
    if !poisoned {
        match &under_held {
            Ok(LpidAlloc::Taken { lpids, pins }) if lpids.len() == 1 && pins.is_empty() => {}
            Ok(LpidAlloc::Taken { lpids, pins }) => {
                return Err(format!(
                    "alloc_lpids under the held MapLeaf took {lpids:?} with {} new pins, where \
                     one LPID and no pin are expected",
                    pins.len()
                ));
            }
            Ok(LpidAlloc::Restart(r)) => {
                return Err(format!(
                    "alloc_lpids under the held MapLeaf restarted for {r:?} on the sound twin"
                ));
            }
            Err(e) => return Err(format!("alloc_lpids under the held MapLeaf failed: {e}")),
        }
    }
    judge(
        poisoned,
        "alloc_lpids under a held MapLeaf",
        under_held.map(|_| ()),
    )?;
    judge(poisoned, "release_lpid", pool.release_lpid(1))?;
    judge(poisoned, "grow_map", pool.grow_map(0, &held_gate))?;
    judge(
        poisoned,
        "latch_leaf_parent",
        pool.latch_leaf_parent(0).map(|_| ()),
    )?;
    judge(
        poisoned,
        "set_entry",
        pool.set_entry(1, Ref::NULL, &held_gate).map(|_| ()),
    )?;
    judge(poisoned, "supersede", pool.supersede(Ref::NULL, &held_gate))?;
    judge(poisoned, "release_step6", pool.release_step6(&[]))?;
    judge(
        poisoned,
        "evict_frame",
        pool.evict_frame(f3, &Hold::nothing()).map(|_| ()),
    )?;
    judge(poisoned, "entry_of", pool.entry_of(1).map(|_| ()))?;
    judge(poisoned, "SlotAlloc::alloc", own.alloc(&*file).map(|_| ()))?;
    judge(
        poisoned,
        "SlotAlloc::supersede",
        own.supersede(Ref::NULL, 1),
    )?;
    judge(poisoned, "SlotAlloc::release_step6", own.release_step6(&[]))?;
    if poisoned {
        // The calls were all refused: nothing changed.
        assert_eq!(diagnose(&pool, &own)?, before, "nothing changed");
    }

    // `create` with the held reservation: on the poisoned twin the
    // reservation returns to the free list by its drop, which is the only
    // change; then `into_exclusive` on the held pin.
    let made = pool.create(held_res, lpid(3), Kind::Leaf, 1);
    if poisoned {
        match made.as_ref() {
            Err(StoreError::Stopped(c)) if *c == S::DataCorrupted => {}
            other => {
                return Err(format!(
                    "create answered {other:?}, where Stopped(DataCorrupted) was expected"
                ));
            }
        }
    } else if let Err(e) = &made {
        return Err(format!("create failed on the sound twin: {e}"));
    } else if matches!(made, Ok(CreateOutcome::Loading(_))) {
        return Err("create on the sound twin found a load".to_string());
    }
    drop(made);
    if poisoned {
        let after = diagnose(&pool, &own)?;
        let mut want = before.clone();
        want.stats.free += 1;
        want.stats.reserved -= 1;
        assert_eq!(after, want, "only the reservation went back");
    }
    // The held pin is spent by `into_exclusive`, on both twins.
    let got = held_pin.into_exclusive().map(|_| ());
    judge(poisoned, "Pin::into_exclusive", got)?;

    // Every "not checked" diagnostic answers without error.
    let cfg = PoolConfig {
        frames: 18,
        page_size: PS,
        callers: 1,
    };
    let answers = || -> Result<(), String> {
        let _ = pool.sizing();
        let _ = pool.footprint();
        Pool::<WbFile>::bytes_for(cfg).map_err(said)?;
        pool.frame_info(f3).map_err(said)?;
        pool.frame_of(lpid(3)).map_err(said)?;
        let _ = pool.bucket_of(lpid(3));
        pool.latch_info(f3).map_err(said)?;
        pool.map_pin_info(f3).map_err(said)?;
        pool.slot_use(3).map_err(said)?;
        pool.slot_stats().map_err(said)?;
        pool.lpid_stats().map_err(said)?;
        pool.lpid_is_free(1).map_err(said)?;
        pool.map_shape().map_err(said)?;
        pool.leaf_parent_id(0).map_err(said)?;
        pool.wb_writes().map_err(said)?;
        pool.epoch().map_err(said)?;
        pool.image_root().map_err(said)?;
        let _ = pool.broadcast_count();
        let _ = pool.poison().class();
        own.state(3).map_err(said)?;
        own.stats().map_err(said)?;
        let _ = pool.table_free();
        Ok(())
    };
    // The report takes every frame's latch shared (`footprint`), so the
    // victim guard is released first: it holds one frame's latch.
    drop(held_victim);
    answers()?;
    drop(held_leaf);
    drop(held_gate);
    Ok(())
}

/// Work 3.7: a constructor marks nothing.
#[test]
fn poison_constructors_unmarked() {
    // `Pool::new` with `frames` 0.
    let file = Arc::new(WbFile::new().unwrap());
    let refused = Pool::<WbFile>::new(
        Arc::clone(&file),
        PoolConfig {
            frames: 0,
            page_size: PS,
            callers: 1,
        },
    );
    assert!(
        matches!(&refused, Err(StoreError::Invalid(_))),
        "{refused:?}"
    );
    // `with_writeback` with epoch 0: its mark is made before its parts and
    // is not observable, so the refusal is checked and the file is left as
    // it was.
    file.set_len(600 * u64::from(PS)).unwrap();
    let refused = Pool::<WbFile, StdPrimitives>::with_writeback(
        Arc::clone(&file),
        PoolConfig {
            frames: min_f(1),
            page_size: PS,
            callers: 1,
        },
        nucleus_store::buf::WriteBackConfig {
            epoch: 0,
            slot_count: 600,
            slots: SlotInit::Fresh,
            next_lpid: 1,
            free_lpids: Vec::new(),
            fanout: 4,
        },
    );
    assert!(
        matches!(&refused, Err(StoreError::Invalid(_))),
        "{refused:?}"
    );
    // `SlotAlloc::new` with a refused `Given`: the passed mark is unmarked.
    let poison = Arc::new(Poison::<StdPrimitives>::new());
    let refused = SlotAlloc::<StdPrimitives>::new(
        PS,
        600,
        256..258,
        SlotInit::Given {
            free: vec![2],
            pending: vec![],
        },
        Arc::clone(&poison),
    );
    assert!(
        matches!(&refused, Err(StoreError::Invalid(_))),
        "{refused:?}"
    );
    assert_eq!(poison.class(), None, "a refused construction marks nothing");
    // A refused pool's mark cannot be read through the pool (no pool is
    // returned), so the standalone allocator's is the witness; a fresh
    // allocator's is unmarked too.
    let made =
        SlotAlloc::<StdPrimitives>::new(PS, 600, 256..258, SlotInit::Fresh, Arc::clone(&poison))
            .unwrap();
    assert_eq!(poison.class(), None);
    assert_eq!(made.stats().unwrap().free, 595);
}

/// Work 3.3's F1–F4 (card A-3c-B; `fail_stop_order`): a hook records the
/// sequence of `PoisonBroadcast`, `Unpinned` and a test value's drop.
#[test]
fn fail_stop_order() {
    assert_eq!(min_f(1), 18);
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let (x, p) = s3_new_page(&pool, 0xC1).unwrap();
    assert_eq!(x, 1);
    drop(p);
    let (y, p) = s3_new_page(&pool, 0xC2).unwrap();
    assert_eq!(y, 2);
    let f2 = p.frame();
    // The latch and the pin as one value; the gate.
    let held_page = p.into_exclusive().unwrap();
    let gate = pool.gate_try_shared().unwrap().unwrap();
    let log: Arc<StdMutex<Vec<String>>> = Arc::default();
    pool.set_hook(Some(Arc::new({
        let log = Arc::clone(&log);
        move |point, key, _frame| {
            if point == nucleus_store::buf::HookPoint::PoisonBroadcast {
                lock(&log).push("PoisonBroadcast".to_string());
            }
            if point == nucleus_store::buf::HookPoint::Unpinned {
                lock(&log).push(format!("Unpinned {key:?}"));
            }
        }
    })));
    let recorder = Recorder {
        pool: &pool,
        frame: f2,
        log: Arc::clone(&log),
    };
    let held = (held_page, gate, recorder);
    let e = pool.fail_stop(StoreError::Corrupt("S3".into()), held);
    assert!(matches!(e, StoreError::Corrupt(_)), "{e:?}");
    assert_eq!(pool.poison().class(), Some(S::DataCorrupted));
    let got = lock(&log).clone();
    assert_eq!(
        got,
        vec![
            "Unpinned Lpid(2)".to_string(),
            "recorder: class Some(DataCorrupted), broadcasts 0, latch Free".to_string(),
            "PoisonBroadcast".to_string(),
        ],
        "{got:?}"
    );
    assert_eq!(pool.broadcast_count(), 1);
}

/// A test value whose `Drop` records what the pool looks like when it runs
/// (card A-3c-B, Work 15.1): the mark's class, the broadcast count, and
/// whether the page's latch is free, by `latch_info` (a report, which the
/// mark does not refuse; a latch request itself would be `Stopped`).
struct Recorder<'a> {
    pool: &'a Pool<WbFile, StdPrimitives>,
    frame: FrameId,
    log: Arc<StdMutex<Vec<String>>>,
}

impl Drop for Recorder<'_> {
    fn drop(&mut self) {
        // The latch's holders, by the report that never checks the mark:
        // `Exclusive` if the page's latch is still held, `Free` once the
        // `HeldPage` dropped it.
        let holders = match self.pool.latch_info(self.frame) {
            Ok(info) => format!("{:?}", info.holders),
            Err(e) => format!("unreadable: {e}"),
        };
        lock(&self.log).push(format!(
            "recorder: class {:?}, broadcasts {}, latch {holders}",
            self.pool.poison().class(),
            self.pool.broadcast_count()
        ));
    }
}

/// A test mutex guard, recovering from poison.
fn lock<T>(m: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    match m.lock() {
        Ok(held) => held,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Work 3.3's F1 (§9.2 "No logical failures"): an error of another class
/// inside a gated operation is an engine invariant violation.
#[test]
fn fail_stop_maps_other_classes() {
    let (_file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    let e = pool.fail_stop(StoreError::KeyTooLarge(5000), ());
    assert!(
        matches!(&e, StoreError::Internal(m) if m.contains("54000 inside a gated operation")),
        "{e:?}"
    );
    assert_eq!(class_of::<()>(&Err(e)), Some(S::InternalError));
    assert_eq!(pool.poison().class(), Some(S::InternalError));
}

/// A-3c's obligation (§9.2 "a dirty eviction", §4.5): a dirty eviction's
/// errors are fail-stop. Mutants EVICT-WRITE-ERR-UNMARKED,
/// GROWTH-ERR-UNMARKED.
#[test]
fn evict_error_poisons() {
    // A dirty page `x`, the write failing at the slot the oracle predicts.
    {
        let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
        let oracle = wb_support::oracle::WbOracle::new(PS, 600, 1);
        let (x, p) = s3_new_page(&pool, 0xD1).unwrap();
        let fx = p.frame();
        drop(p);
        let at = oracle.predict_alloc() * u64::from(PS);
        file.fail_write_at(Some(at));
        let before = pool.broadcast_count();
        let failed = evict(&pool, lpid(x));
        assert!(matches!(&failed, Err(StoreError::Env(_))), "{failed:?}");
        assert_class("a dirty eviction's failed write", &failed, S::IoError).unwrap();
        assert_eq!(pool.poison().class(), Some(S::IoError));
        assert_eq!(
            pool.broadcast_count(),
            before + 1,
            "the wrapper broadcast before it returned (Work 3.5)"
        );
        assert_eq!(pool.frame_of(lpid(x)).unwrap(), Some(fx));
        assert!(file.writes().is_empty());
        let later = pool.pin_page(lpid(x), &Hold::nothing()).map(|_| ());
        assert!(is_stopped(&later, S::IoError), "{later:?}");
    }
    // No free slot and a failing `set_len`: the eviction's `alloc` fails.
    {
        let (file, pool) = fixture_no_free_slot().unwrap();
        let (x, p) = s3_new_page(&pool, 0xD2).unwrap();
        assert_eq!(x, 1);
        let fx = p.frame();
        drop(p);
        file.fail_set_len(true);
        let failed = evict(&pool, lpid(x));
        assert!(matches!(&failed, Err(StoreError::Env(_))), "{failed:?}");
        assert_class("a growth's failed set_len", &failed, S::IoError).unwrap();
        assert_eq!(pool.poison().class(), Some(S::IoError));
        assert!(file.writes().is_empty(), "the write log is unchanged");
        assert_eq!(pool.frame_of(lpid(x)).unwrap(), Some(fx));
        let later = pool.pin_page(lpid(x), &Hold::nothing()).map(|_| ());
        assert!(is_stopped(&later, S::IoError), "{later:?}");
    }
}

/// Verdict A-3c's NIT: four refusals of impossible inputs that no test
/// drove, each now a poisoning XX000. Mutant REFUSAL-ACCEPTED, four forms.
#[test]
fn refusals_poison() {
    assert_eq!(min_f(1), 18);
    let fresh = || wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).unwrap();
    // (i) `supersede` of a free slot under `gate_shared()`.
    {
        let (_file, pool) = fresh();
        let g = pool.gate_shared().unwrap();
        let refused = pool.supersede(
            Ref {
                slot: 3,
                epoch: 1,
                crc: 0,
            },
            &g,
        );
        refused_xx000("supersede of a free slot", &pool, &refused).unwrap();
    }
    // (ii) `release_step6` of `slot_count`.
    {
        let (_file, pool) = fresh();
        let refused = pool.release_step6(&[600]);
        refused_xx000("release_step6 of slot_count", &pool, &refused).unwrap();
    }
    // (iii) `release_lpid` of `next_lpid`.
    {
        let (_file, pool) = fresh();
        let next = pool.lpid_stats().unwrap().next_lpid;
        let refused = pool.release_lpid(next);
        refused_xx000("release_lpid of next_lpid", &pool, &refused).unwrap();
    }
    // (iv) `release_lpid` of an LPID that is free.
    {
        let (_file, pool) = fresh();
        let (x, p) = s3_new_page(&pool, 0xE1).unwrap();
        assert_eq!(x, 1);
        drop(p);
        s3_free(&pool, 1, 4).unwrap();
        assert!(pool.lpid_is_free(1).unwrap());
        let refused = pool.release_lpid(1);
        refused_xx000("release_lpid of a free LPID", &pool, &refused).unwrap();
    }
}

/// A refusal is `Invalid` (XX000), leaves `slot_stats()` and `lpid_stats()`
/// as a fresh pool's (destructured with no `..`), poisons with class
/// `S::InternalError`, and a later `gate_try_shared()` answers `Stopped`.
fn refused_xx000(
    what: &str,
    pool: &Pool<WbFile, StdPrimitives>,
    refused: &Result<(), StoreError>,
) -> Result<(), String> {
    if !matches!(refused, Err(StoreError::Invalid(_))) {
        return Err(format!("{what}: {refused:?}"));
    }
    let want_slots = SlotStats {
        slot_count: 600,
        free: 595,
        pending: 0,
        growths: 0,
    };
    let freed = what.contains("free LPID");
    let want_lpids = nucleus_store::buf::LpidStats {
        next_lpid: if freed { 2 } else { 1 },
        free: u64::from(freed),
    };
    let slots = pool.slot_stats().map_err(said)?;
    let lpids = pool.lpid_stats().map_err(said)?;
    if slots != want_slots {
        return Err(format!(
            "{what}: slot_stats is {slots:?}, not {want_slots:?}"
        ));
    }
    if lpids != want_lpids {
        return Err(format!(
            "{what}: lpid_stats is {lpids:?}, not {want_lpids:?}"
        ));
    }
    assert_class(what, refused, S::InternalError)?;
    if pool.poison().class() != Some(S::InternalError) {
        return Err(format!("{what}: the pool is not poisoned with XX000"));
    }
    let later = pool.gate_try_shared().map(|_| ());
    assert_stopped(
        &format!("{what}: gate_try_shared after"),
        &later,
        S::InternalError,
    )
}

/// The marker of page `L` in `raise_contexts_load`.
const M_L: u8 = 0x41;

/// What damages page `L`'s load in [`raise_contexts_load`] (card A-3c-C-E,
/// Work 8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Damage {
    /// P7: the reference names a slot that is never a page home (`Pool::load`'s
    /// `home_offset` refusal): no read, XX001.
    NoHome,
    /// P8: the read returns half a page: XX001.
    ShortRead,
    /// P8: the read fails: 58030.
    ReadError,
}

/// Who pins the damaged page in [`raise_contexts_load`]: a gated operation
/// (`Hold::gated` of `gate_try_shared`) or a client read (`Hold::nothing`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Who {
    /// A gated operation.
    Gated,
    /// A client read.
    Client,
}

/// One case of [`raise_contexts_load`] (card A-3c-C-E, Work 8) on a fresh
/// fixture: page `L` (LPID 1) made, written and evicted, then damaged; the
/// pin's class and what the store is marked with. `Err` when the pin
/// succeeded, which no damage lets it.
fn load_case(damage: Damage, who: Who) -> Result<(Sqlstate, Option<Sqlstate>), String> {
    let (file, pool) = wb_pool::<StdPrimitives>(18, 4, 600, 1, H_MIN_TEST).map_err(said)?;
    let (x, p) = s3_new_page(&pool, M_L).map_err(said)?;
    if x != 1 {
        return Err(format!("page L got LPID {x}"));
    }
    drop(p);
    // `L` is written to its home and leaves the page table: a pin of it
    // loads it.
    evict_out(&pool, lpid(1)).map_err(said)?;
    let home = pool.entry_of(1).map_err(said)?.slot;
    match damage {
        Damage::NoHome => {
            // A reference to a reserved slot (§2.4: at 4 KiB, 256), set as
            // `buf_pin.rs`'s case (f) sets one with its own map: `set_entry`
            // under a gate hold, in the fixture's epoch.
            let g = pool
                .gate_try_shared()
                .map_err(said)?
                .ok_or("the gate is held in a fresh fixture")?;
            pool.set_entry(
                1,
                Ref {
                    slot: 256,
                    epoch: 1,
                    crc: 0,
                },
                &g,
            )
            .map_err(said)?;
            drop(g);
        }
        Damage::ShortRead => file.short_read_at(Some(home * u64::from(PS))),
        Damage::ReadError => file.fail_read_at(Some(home * u64::from(PS))),
    }
    let refused = match who {
        Who::Gated => {
            let g = pool
                .gate_try_shared()
                .map_err(said)?
                .ok_or("the gate is held in a fresh fixture")?;
            let refused = pool.pin_page(lpid(1), &Hold::gated(&g)).map(|_| ());
            drop(g);
            refused
        }
        Who::Client => pool.pin_page(lpid(1), &Hold::nothing()).map(|_| ()),
    };
    let class = class_of(&refused).ok_or_else(|| format!("the pin succeeded: {refused:?}"))?;
    Ok((class, pool.poison().class()))
}

/// A-3c-B-F2 item 3 (card A-3c-C-E, Work 8; S-STORE §9.2 "Physical failures
/// poison the store": "a gated operation" and "Client reads never poison on
/// damage they meet in what the device returned"; the sweep's R019, R021,
/// R022): a pin whose load fails at P7, at the short read or with P8's read
/// error marks the store inside a gated operation and marks nothing in a
/// client read. Mutants GATED-LOAD-UNMARKED and CLIENT-LOAD-MARKS.
#[test]
fn raise_contexts_load() {
    load_contexts().unwrap_or_else(|e| panic!("{e}"));
}

/// The body of [`raise_contexts_load`]: six fresh fixtures.
fn load_contexts() -> Result<(), String> {
    for (damage, want) in [
        (Damage::NoHome, S::DataCorrupted),
        (Damage::ShortRead, S::DataCorrupted),
        (Damage::ReadError, S::IoError),
    ] {
        // Gated: the error keeps its class, and the store is marked with it.
        let (class, marked) = load_case(damage, Who::Gated)?;
        if class != want || marked != Some(want) {
            return Err(format!(
                "a gated pin of a page damaged by {damage:?} answered class {class:?} and marked \
                 {marked:?}, where {want:?} and {want:?} were expected"
            ));
        }
        // A client read: the same error, and nothing marked.
        let (class, marked) = load_case(damage, Who::Client)?;
        if class != want || marked.is_some() {
            return Err(format!(
                "a client read's pin of a page damaged by {damage:?} answered class {class:?} \
                 and marked {marked:?}, where {want:?} and nothing were expected"
            ));
        }
    }
    Ok(())
}

/// A-3c-B-F2 item 3 (card A-3c-C-E, Work 8; S-STORE §9.2: a 53200 "poisons
/// the store when it is raised inside ... a gated operation"; the sweep's
/// X014 and R224): a reservation that ends in `PoolStarved` marks 53200 under
/// a gated hold and marks nothing holding nothing. The pool is one built
/// with `Pool::new_below_minimum_for_tests` (3 frames, no write-back) whose
/// every frame holds a dirty, unpinned page, as `buf_evict.rs`'s
/// `pool_starved_all_dirty`. Mutants STARVED-UNMARKED and STARVED-UNRAISED.
#[test]
fn gated_pool_starved_marks() {
    starved_contexts().unwrap_or_else(|e| panic!("{e}"));
}

/// The body of [`gated_pool_starved_marks`]: one fresh pool per hold.
fn starved_contexts() -> Result<(), String> {
    for (gated, want_mark) in [(true, Some(S::OutOfMemory)), (false, None)] {
        let file = Arc::new(WbFile::new().map_err(said)?);
        file.set_len(600 * u64::from(PS)).map_err(said)?;
        let pool = Pool::<WbFile, StdPrimitives>::new_below_minimum_for_tests(
            Arc::clone(&file),
            PoolConfig {
                frames: 3,
                page_size: PS,
                callers: 1,
            },
        )
        .map_err(said)?;
        for n in 1..=3u64 {
            let made = match pool.create(pool.reserve().map_err(said)?, lpid(n), Kind::Leaf, 1) {
                Ok(CreateOutcome::Created(c)) => c.release(),
                Ok(other) => return Err(format!("create answered {other:?}")),
                Err(e) => return Err(said(e)),
            };
            drop(made);
        }
        if pool.stats().map_err(said)?.free != 0 {
            return Err("a frame is free after three pages were made".to_string());
        }
        let starved = if gated {
            let g = pool
                .gate_try_shared()
                .map_err(said)?
                .ok_or("the gate is held on a fresh pool")?;
            let starved = pool.reserve_with(&Hold::gated(&g)).map(|_| ());
            drop(g);
            starved
        } else {
            pool.reserve_with(&Hold::nothing()).map(|_| ())
        };
        let class = class_of(&starved).ok_or("the reservation succeeded")?;
        let marked = pool.poison().class();
        if class != S::OutOfMemory || marked != want_mark {
            return Err(format!(
                "a reservation holding the gate {gated} answered class {class:?} and marked \
                 {marked:?}, where OutOfMemory and {want_mark:?} were expected"
            ));
        }
    }
    Ok(())
}
