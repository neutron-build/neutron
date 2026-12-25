//! What a statement's run has from outside: its memory, its cancel, its batch size, its
//! parameters, the session's settings, its times and the machine's clock and random bytes.
//!
//! Invariant owned: **nothing else comes from outside.** No clock, thread, environment or
//! random number is read in this crate; what a function needs of them is a field here or
//! asked of the [`Host`].

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use crate::BATCH_ROWS;
use crate::error::ExecError;
use crate::memory::{Account, List};
use crate::vector::Vector;

/// Why a statement is stopped (docs/C-T0-txn-protocol.md §6.3), the weaker first: of two that came
/// before anybody looked, the stronger is told. PG 17 tells of a statement's timeout before a
/// request, and one that ends the session must not be lost behind one that does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Cause {
    /// A cancel request.
    Request,
    /// `statement_timeout`.
    StatementTimeout,
    /// `idle_in_transaction_session_timeout`. It ends the session.
    IdleInTransaction,
    /// `transaction_timeout`. It ends the session.
    TransactionTimeout,
}

impl Cause {
    const ALL: [Cause; 4] = [
        Cause::Request,
        Cause::StatementTimeout,
        Cause::IdleInTransaction,
        Cause::TransactionTimeout,
    ];

    /// Whether the session is at its end with the statement: PG 17 raises it as FATAL.
    pub fn ends_session(self) -> bool {
        self >= Cause::IdleInTransaction
    }
}

/// The flag by which anybody stops a statement, from any thread, and why. It is one
/// statement's: the next has a new one.
///
/// A statement's error tells the cause that was there when it was looked at. A stronger one may
/// come after that, or after the last row, so the session asks for [`Interrupt::cause`] once
/// more when it puts the flag away: one that ends the session is not lost with the statement.
#[derive(Debug, Default)]
pub struct Interrupt(AtomicU8);

impl Interrupt {
    /// Stop the statement.
    pub fn set(&self, cause: Cause) {
        // 0 is none.
        self.0.fetch_max(cause as u8 + 1, Ordering::Relaxed);
    }

    /// Why it is to stop, if it is.
    pub fn cause(&self) -> Option<Cause> {
        let at = usize::from(self.0.load(Ordering::Relaxed));
        at.checked_sub(1).and_then(|at| Cause::ALL.get(at)).copied()
    }
}

/// The order and the separators of dates in a text: the first half of `DateStyle`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DateStyle {
    /// `ISO`.
    #[default]
    Iso,
    /// `SQL`.
    Sql,
    /// `Postgres`.
    Postgres,
    /// `German`.
    German,
}

/// How a date whose fields could be either is read: the second half of `DateStyle`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DateOrder {
    /// `MDY`.
    #[default]
    Mdy,
    /// `DMY`.
    Dmy,
    /// `YMD`.
    Ymd,
}

/// `IntervalStyle`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IntervalStyle {
    /// `postgres`.
    #[default]
    Postgres,
    /// `postgres_verbose`.
    PostgresVerbose,
    /// `sql_standard`.
    SqlStandard,
    /// `iso_8601`.
    Iso8601,
}

/// `bytea_output`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ByteaOutput {
    /// `hex`.
    #[default]
    Hex,
    /// `escape`.
    Escape,
}

/// The session's settings that change a function's answer, PG 17's defaults at first. The
/// time zone comes with its family, card C-4b-F4; it is no word or two, so the settings are
/// borrowed or cloned and never copied unseen.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Settings {
    /// `DateStyle`, how dates are written.
    pub date_style: DateStyle,
    /// `DateStyle`, how they are read.
    pub date_order: DateOrder,
    /// `IntervalStyle`.
    pub interval_style: IntervalStyle,
    /// `extra_float_digits`.
    pub extra_float_digits: i32,
    /// `bytea_output`.
    pub bytea_output: ByteaOutput,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            date_style: DateStyle::default(),
            date_order: DateOrder::default(),
            interval_style: IntervalStyle::default(),
            extra_float_digits: 1,
            bytea_output: ByteaOutput::default(),
        }
    }
}

/// The two times that stand still while a statement runs, as timestamptz cells: microseconds
/// since 2000-01-01 00:00 UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Times {
    /// `now()` and `transaction_timestamp()`.
    pub transaction: i64,
    /// `statement_timestamp()`.
    pub statement: i64,
}

/// What only the machine has. The session gives it; a test gives one it can foretell.
pub trait Host: std::fmt::Debug + Send + Sync {
    /// The time now, as [`Times`] counts it: `clock_timestamp()`.
    fn now(&self) -> Result<i64, ExecError>;
    /// Fill `bytes` with random ones that nobody can foretell: `gen_random_uuid()`, `random()`.
    fn random(&self, bytes: &mut [u8]) -> Result<(), ExecError>;
}

/// The host of a context that was given none.
#[derive(Debug)]
struct NoHost;

impl Host for NoHost {
    fn now(&self) -> Result<i64, ExecError> {
        Err(ExecError::Internal("a statement that was given no clock"))
    }

    fn random(&self, _: &mut [u8]) -> Result<(), ExecError> {
        Err(ExecError::Internal(
            "a statement that was given no random bytes",
        ))
    }
}

/// What a statement's run has from outside.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Context {
    /// The statement's memory account.
    pub account: Arc<dyn Account>,
    /// Set by whoever cancels the statement.
    pub interrupt: Arc<Interrupt>,
    /// The most rows of a batch, from 1: [`BATCH_ROWS`], or 1 for a plan that calls a
    /// volatile function.
    pub batch_rows: usize,
    /// The parameters' values, a constant vector each.
    pub parameters: Arc<List<Arc<Vector>>>,
    /// The session's settings.
    pub settings: Settings,
    /// The statement's times, when it was given them.
    pub times: Option<Times>,
    /// The machine's clock and random bytes.
    pub host: Arc<dyn Host>,
}

impl Context {
    /// A context of this account, and PG 17's defaults for the rest: no parameter, no times
    /// and no host.
    pub fn new(account: Arc<dyn Account>) -> Context {
        Context {
            parameters: Arc::new(List::new(&account)),
            account,
            interrupt: Arc::default(),
            batch_rows: BATCH_ROWS,
            settings: Settings::default(),
            times: None,
            host: Arc::new(NoHost),
        }
    }

    /// The error of the cause when the statement is to stop. While it is not, this is one load
    /// and one comparison: cheap enough to be asked before every call of a kernel, and in every
    /// loop that a batch of small values does not bound.
    #[inline]
    pub fn interrupted(&self) -> Result<(), ExecError> {
        if self.interrupt.0.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        self.stopped()
    }

    #[cold]
    fn stopped(&self) -> Result<(), ExecError> {
        self.interrupt
            .cause()
            .map_or(Ok(()), |cause| Err(ExecError::Canceled(cause)))
    }
}
