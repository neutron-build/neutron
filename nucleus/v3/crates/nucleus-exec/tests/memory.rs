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
