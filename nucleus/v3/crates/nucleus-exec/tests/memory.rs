//! The account (docs/R-1-memory.md M1, M3) and the errors' parts.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::borrow::Cow;
use std::sync::Arc;

use nucleus_exec::context::Cause;
use nucleus_exec::memory::{Account, Capped, List, Reservation};
use nucleus_exec::{BATCH_ROWS, Context, ExecError, Kind, Vector};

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
            parts.detail.map(Cow::into_owned),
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
    for (cause, code, message) in [
        (
            Cause::Request,
            "57014",
            "canceling statement due to user request",
        ),
        (
            Cause::StatementTimeout,
            "57014",
            "canceling statement due to statement timeout",
        ),
        (
            Cause::IdleInTransaction,
            "25P03",
            "terminating connection due to idle-in-transaction timeout",
        ),
        (
            Cause::TransactionTimeout,
            "25P04",
            "terminating connection due to transaction timeout",
        ),
    ] {
        assert_eq!(parts(ExecError::Canceled(cause)), row(code, message, None));
    }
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

fn account(cap: usize) -> (Arc<Capped>, Arc<dyn Account>) {
    let capped = Capped::new(cap, None);
    (Arc::clone(&capped), capped)
}

#[test]
fn an_error_that_quotes_a_value_holds_its_charge() {
    let long = "é".repeat(500_000);
    let (capped, of) = account(1_500_000);
    let make = || ExecError::quoting("22P02", format_args!("no \"{long}\""), &of);
    let error = make();
    assert_eq!(capped.used(), 1_000_005);
    assert_eq!(error.parts().message, format!("no \"{long}\""));
    assert_eq!(error.to_string().len(), 1_000_005);
    // A clone is the same text, and pays nothing.
    let again = error.clone();
    assert_eq!((again == error, capped.used()), (true, 1_000_005));
    // One that does not fit is 53200 for the bytes of it, and nothing stays of it.
    let wanted = 1_000_005;
    assert_eq!(make(), ExecError::OutOfMemory { wanted });
    let refused = error.detail(format_args!("{long}"), &of);
    // The error is shared already: it stays as it was given.
    assert_eq!(refused, again);
    drop((refused, again));
    assert_eq!(capped.used(), 0);
    // Not one that the compiler would put into the text.
    let one = std::hint::black_box(1);
    let error = ExecError::data("22023", "a literal")
        .detail(format_args!("of {one}"), &of)
        .hint(format_args!("a literal too"), &of);
    let parts = error.parts();
    assert_eq!(
        (parts.sqlstate, parts.message, parts.detail, parts.hint),
        (
            "22023".into(),
            "a literal".into(),
            Some("of 1".into()),
            Some("a literal too".into())
        )
    );
    assert_eq!(capped.used(), 4);
    let wanted = 1_000_000;
    let (_, small) = account(3);
    assert_eq!(
        ExecError::data("22023", "a literal").hint(format_args!("{long}"), &small),
        ExecError::OutOfMemory { wanted }
    );
    drop(error);
    assert_eq!(capped.used(), 0);
}

#[test]
fn a_list_is_charged_for_the_room_it_has() {
    let (capped, of) = account(1000);
    let mut list = List::new(&of);
    assert_eq!((list.pop(), capped.used()), (None, 0));
    // 8 bytes each: doubled while the old buffer is there too, then only as many as it must.
    let mut given = 0;
    while list.push(given).is_ok() {
        given += 1;
        let used = capped.used();
        assert!((list.len() * 8..=list.len() * 16).contains(&used));
        assert_eq!(used, list.charged());
    }
    // From 64 to 65 both buffers would be 1,032 bytes.
    assert_eq!((given, list.len()), (64_u64, 64));
    assert!(list.iter().copied().eq(0..64));
    assert_eq!(list.room(1), Err(ExecError::OutOfMemory { wanted: 520 }));
    let used = capped.used();
    list.truncate(1);
    assert_eq!((&list[..], capped.used()), (&[0][..], used));
    list.room(63).unwrap();
    list[0] = 7;
    assert_eq!((list.pop(), capped.used()), (Some(7), used));
    drop(list);
    assert_eq!(capped.used(), 0);
    let mut some = List::of([1_u16, 2, 3], &of).unwrap();
    assert_eq!((&some[..], capped.used()), (&[1, 2, 3][..], 6));
    some.retain(|item| *item != 2);
    assert_eq!((&some[..], capped.used()), (&[1, 3][..], 6));
    assert!(List::of([0_u8; 995], &of).is_err());
    assert_eq!(capped.used(), 6);
    // Shared, it pays for what it is shared by, until the last holder is gone.
    let one = some.share().unwrap();
    let other = Arc::clone(&one);
    let whole = 6 + size_of::<List<u16>>() + 2 * size_of::<usize>();
    assert_eq!((one.charged(), capped.used()), (whole, whole));
    drop(one);
    assert_eq!((&other[..], capped.used()), (&[1, 3][..], whole));
    drop(other);
    assert_eq!(capped.used(), 0);
}

/// The account grants it and the machine has it not: 53200 with nothing kept, and no abort.
#[test]
fn what_the_allocator_refuses_is_out_of_memory() {
    let (capped, of) = account(usize::MAX);
    let refused = |error: ExecError| {
        assert_eq!(error.parts().sqlstate, "53200");
        capped.used()
    };
    // More than an allocation may have, and more than any machine has.
    let sizes = [usize::MAX / 2, usize::MAX / 4, usize::MAX / 32];
    for bytes in sizes {
        let error = Vector::new(Kind::Uuid, bytes / 16, &of).unwrap_err();
        assert_eq!(refused(error), 0);
        let mut one = Vector::new(Kind::Bytes, 1, &of).unwrap();
        one.set_null(0, true).unwrap();
        one.set_bytes(0, b"kept").unwrap();
        let before = capped.used();
        assert_eq!(refused(one.extend(bytes / 8).unwrap_err()), before);
        assert_eq!((one.len(), one.get_bytes(0).unwrap()), (1, &b"kept"[..]));
        let mut list: List<u64> = List::new(&of);
        assert_eq!(refused(list.room(bytes / 8).unwrap_err()), before);
    }
}

/// A context that was given nothing has PG 17's settings, and refuses what it cannot know.
#[test]
fn a_context_that_was_given_nothing() {
    let cx = Context::new(Capped::new(1 << 10, None));
    assert_eq!((cx.batch_rows, cx.parameters.len()), (BATCH_ROWS, 0));
    assert_eq!((cx.settings.extra_float_digits, cx.times), (1, None));
    let mut bytes = [7; 3];
    for asked in [cx.host.now().map(|_| ()), cx.host.random(&mut bytes)] {
        assert_eq!(asked.unwrap_err().parts().sqlstate, "XX000");
    }
    assert_eq!((bytes, cx.interrupted()), ([7; 3], Ok(())));
}
