//! The account (docs/R-1-memory.md M1, M3) and the errors' parts.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use nucleus_exec::ExecError;
use nucleus_exec::memory::{Account, Capped, Reservation};

#[test]
fn a_refused_charge_changes_nothing_at_any_level() {
    let statement = Capped::new(100, None);
    let above: Arc<dyn Account> = Arc::clone(&statement) as _;
    let operator = Capped::new(80, Some(above));
    let of: Arc<dyn Account> = Arc::clone(&operator) as _;
    let mut held = Reservation::new(&of);
    held.grow(60).unwrap();
    assert_eq!(held.grow(30), Err(ExecError::OutOfMemory { wanted: 30 }));
    assert_eq!(
        (held.bytes(), operator.used(), statement.used()),
        (60, 60, 60)
    );
    statement.charge(35).unwrap();
    // The operator has room, the statement has not.
    assert_eq!(held.grow(10), Err(ExecError::OutOfMemory { wanted: 10 }));
    assert_eq!(
        (held.bytes(), operator.used(), statement.used()),
        (60, 60, 95)
    );
    held.shrink(20);
    held.grow(10).unwrap();
    assert_eq!(
        (held.bytes(), operator.used(), statement.used()),
        (50, 50, 85)
    );
    assert_eq!(operator.peak(), 60);
    drop(held);
    assert_eq!((operator.used(), statement.used()), (0, 35));
}

#[test]
fn a_cap_is_reached_to_the_last_byte_and_no_sum_wraps() {
    for cap in [0, 1, 100, usize::MAX] {
        let capped = Capped::new(cap, None);
        let of: Arc<dyn Account> = Arc::clone(&capped) as _;
        let mut held = Reservation::new(&of);
        held.grow(cap).unwrap();
        assert_eq!((capped.used(), capped.peak()), (cap, cap));
        for more in [1, cap.max(1), usize::MAX] {
            let refused = Err(ExecError::OutOfMemory { wanted: more });
            assert_eq!(held.grow(more), refused, "{cap} {more}");
        }
        assert_eq!((held.bytes(), capped.used()), (cap, cap));
        drop(held);
        assert_eq!(capped.used(), 0);
    }
}

#[test]
fn no_more_is_given_back_than_was_taken() {
    let capped = Capped::new(100, None);
    let of: Arc<dyn Account> = Arc::clone(&capped) as _;
    let (mut one, mut other) = (Reservation::new(&of), Reservation::new(&of));
    one.grow(30).unwrap();
    other.grow(50).unwrap();
    one.shrink(45);
    assert_eq!((one.bytes(), capped.used()), (0, 50));
    drop(one);
    drop(other);
    assert_eq!(capped.used(), 0);
}

/// Threads that take and give back in turn: no cap is passed at any level, and what is left
/// at the end is nothing.
#[test]
fn threads_share_an_account_and_never_pass_its_cap() {
    let statement = Capped::new(1000, None);
    let above: Arc<dyn Account> = Arc::clone(&statement) as _;
    let operator = Capped::new(800, Some(above));
    let work = |seed: usize| {
        let of: Arc<dyn Account> = Arc::clone(&operator) as _;
        let mut held = Reservation::new(&of);
        let (mut state, mut refused) = (seed, 0);
        for _ in 0..20_000 {
            state = state.wrapping_mul(6_364_136_223).wrapping_add(1) % 1_000_003;
            if state % 3 == 0 {
                held.shrink(state % 400);
            } else {
                refused += usize::from(held.grow(state % 300).is_err());
            }
            assert!(statement.used() <= 1000);
        }
        refused
    };
    let refused: usize = std::thread::scope(|scope| {
        let threads: Vec<_> = (1..5).map(|seed| scope.spawn(move || work(seed))).collect();
        threads.into_iter().map(|done| done.join().unwrap()).sum()
    });
    assert!(refused > 1000, "{refused}");
    assert!((700..=800).contains(&operator.peak()));
    assert!((700..=1000).contains(&statement.peak()));
    assert_eq!((operator.used(), statement.used()), (0, 0));
}

#[test]
fn an_error_has_the_words_of_postgres() {
    let parts = |error: ExecError| {
        let parts = error.parts();
        (
            parts.sqlstate.into_owned(),
            parts.message.into_owned(),
            parts.detail,
        )
    };
    let row = |code: &str, message: &str, detail: Option<&str>| {
        (
            code.to_owned(),
            message.to_owned(),
            detail.map(str::to_owned),
        )
    };
    let detail = Some("Failed on request of size 7.");
    assert_eq!(
        parts(ExecError::OutOfMemory { wanted: 7 }),
        row("53200", "out of memory", detail)
    );
    let canceled = "canceling statement due to user request";
    assert_eq!(parts(ExecError::Canceled), row("57014", canceled, None));
    let data = ExecError::data("22012", "division by zero");
    assert_eq!(data.to_string(), "division by zero");
    assert_eq!(parts(data), row("22012", "division by zero", None));
    let staged = ExecError::NotSupported("ANY and ALL".into());
    assert_eq!(
        parts(staged),
        row("0A000", "not supported yet: ANY and ALL", None)
    );
    assert_eq!(parts(ExecError::Internal("x")).0, "XX000");
}
