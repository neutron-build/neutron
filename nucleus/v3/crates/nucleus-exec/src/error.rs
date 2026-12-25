//! `ExecError`: the one error enum of this crate (PLAN-v3 §6.1).
//!
//! Invariant owned: **the error surface**. Whatever the executor refuses is one of
//! these, and each gives its SQLSTATE, message, DETAIL and HINT by [`ExecError::parts`];
//! the session maps them to the wire. A kernel's own errors, whose texts are PG 17's, are
//! [`ExecError::Data`], so that a function family adds none here.
//!
//! A text that quotes a value is as long as the value. So it is made in one buffer that was
//! charged first ([`ExecError::quoting`]), and the error holds the charge as long as it lives;
//! one that the account refuses is 53200 in its place. A clone shares both. A text that is a
//! literal ([`ExecError::data`]) needs neither, and there is no third way to make one.

use std::borrow::Cow;
use std::fmt::{self, Write};
use std::sync::Arc;

use crate::context::Cause;
use crate::memory::{Account, Reservation};

/// The SQLSTATE, message, DETAIL and HINT of one error, as a client reads them, borrowed
/// from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parts<'a> {
    /// The five-character SQLSTATE.
    pub sqlstate: Cow<'static, str>,
    /// The message.
    pub message: Cow<'a, str>,
    /// The DETAIL, when there is one.
    pub detail: Option<Cow<'a, str>>,
    /// The HINT, when there is one.
    pub hint: Option<Cow<'a, str>>,
}

/// A text of an error.
#[derive(Debug)]
enum Text {
    Literal(&'static str),
    Made { text: String, _memory: Reservation },
}

impl Text {
    fn new(text: fmt::Arguments<'_>, account: &Arc<dyn Account>) -> Result<Text, ExecError> {
        if let Some(literal) = text.as_str() {
            return Ok(Text::Literal(literal));
        }
        // Measured first: grown piece by piece it would be moved, and held twice.
        let mut length = Length(0);
        let _ = length.write_fmt(text);
        let mut memory = Reservation::new(account);
        memory.grow(length.0)?;
        let mut made = String::new();
        let full = |_| ExecError::OutOfMemory { wanted: length.0 };
        made.try_reserve_exact(length.0).map_err(full)?;
        let _ = made.write_fmt(text);
        Ok(Text::Made {
            text: made,
            _memory: memory,
        })
    }

    fn borrow(&self) -> Cow<'_, str> {
        Cow::Borrowed(self.as_str())
    }

    fn as_str(&self) -> &str {
        match self {
            Text::Literal(text) => text,
            Text::Made { text, .. } => text,
        }
    }
}

impl PartialEq for Text {
    fn eq(&self, other: &Text) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for Text {}

/// Counts the bytes of a text.
struct Length(usize);

impl Write for Length {
    fn write_str(&mut self, piece: &str) -> fmt::Result {
        self.0 = self.0.saturating_add(piece.len());
        Ok(())
    }
}

/// PG 17's SQLSTATE and message for a statement that was stopped.
fn canceled(cause: &Cause) -> (&'static str, &'static str) {
    match cause {
        Cause::Request => ("57014", "canceling statement due to user request"),
        Cause::StatementTimeout => ("57014", "canceling statement due to statement timeout"),
        Cause::IdleInTransaction => (
            "25P03",
            "terminating connection due to idle-in-transaction timeout",
        ),
        Cause::TransactionTimeout => ("25P04", "terminating connection due to transaction timeout"),
    }
}

/// A value's own error: what [`ExecError::Data`] shares.
#[derive(Debug, PartialEq, Eq)]
pub struct Raised {
    sqlstate: &'static str,
    message: Text,
    detail: Option<Text>,
    hint: Option<Text>,
}

impl fmt::Display for Raised {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message.as_str())
    }
}

/// Everything the executor can refuse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ExecError {
    /// A value's own error, raised by a function or by the storage behind the scan seam.
    #[error("{0}")]
    Data(Arc<Raised>),
    /// 53200: a charge the account refused (docs/R-1-memory.md §2.4 M3, §6.6).
    #[error("out of memory")]
    OutOfMemory {
        /// The bytes asked for.
        wanted: usize,
    },
    /// 57014 or a session timeout's own: the statement was stopped, and why
    /// (docs/C-T0-txn-protocol.md §6.3).
    #[error("{}", canceled(.0).1)]
    Canceled(Cause),
    /// 0A000: a form the executor does not run yet, by a name of this crate's or a number.
    #[error("not supported yet: {0}")]
    NotSupported(String),
    /// XX000: a broken invariant of the plan or of this crate, never the data's fault.
    #[error("internal error: {0}")]
    Internal(&'static str),
}

impl ExecError {
    fn raised(sqlstate: &'static str, message: Text) -> ExecError {
        ExecError::Data(Arc::new(Raised {
            sqlstate,
            message,
            detail: None,
            hint: None,
        }))
    }

    /// A value's error with a SQLSTATE and a message that is a literal.
    pub fn data(sqlstate: &'static str, message: &'static str) -> ExecError {
        ExecError::raised(sqlstate, Text::Literal(message))
    }

    /// A value's error whose message holds something of the value, charged to `account`:
    /// `quoting("22P02", format_args!("invalid …: \"{text}\""), account)`. It is
    /// [`ExecError::OutOfMemory`] when the account does not grant the message.
    pub fn quoting(
        sqlstate: &'static str,
        message: fmt::Arguments<'_>,
        account: &Arc<dyn Account>,
    ) -> ExecError {
        match Text::new(message, account) {
            Ok(message) => ExecError::raised(sqlstate, message),
            Err(refused) => refused,
        }
    }

    /// The same value's error with a DETAIL, charged as its message is.
    #[must_use]
    pub fn detail(self, detail: fmt::Arguments<'_>, account: &Arc<dyn Account>) -> ExecError {
        self.with(detail, account, |raised| &mut raised.detail)
    }

    /// The same value's error with a HINT, charged as its message is.
    #[must_use]
    pub fn hint(self, hint: fmt::Arguments<'_>, account: &Arc<dyn Account>) -> ExecError {
        self.with(hint, account, |raised| &mut raised.hint)
    }

    fn with(
        mut self,
        text: fmt::Arguments<'_>,
        account: &Arc<dyn Account>,
        place: impl Fn(&mut Raised) -> &mut Option<Text>,
    ) -> ExecError {
        // One that is shared already has been given to somebody: it stays as it is.
        if let ExecError::Data(raised) = &mut self
            && let Some(raised) = Arc::get_mut(raised)
        {
            match Text::new(text, account) {
                Ok(text) => *place(raised) = Some(text),
                Err(refused) => return refused,
            }
        }
        self
    }

    /// The error as a client reads it. Nothing of a value is copied.
    pub fn parts(&self) -> Parts<'_> {
        let (sqlstate, detail) = match self {
            ExecError::Data(raised) => {
                return Parts {
                    sqlstate: Cow::Borrowed(raised.sqlstate),
                    message: raised.message.borrow(),
                    detail: raised.detail.as_ref().map(Text::borrow),
                    hint: raised.hint.as_ref().map(Text::borrow),
                };
            }
            ExecError::OutOfMemory { wanted } => (
                "53200",
                Some(Cow::Owned(format!("Failed on request of size {wanted}."))),
            ),
            ExecError::Canceled(cause) => (canceled(cause).0, None),
            ExecError::NotSupported(_) => ("0A000", None),
            ExecError::Internal(_) => ("XX000", None),
        };
        Parts {
            sqlstate: Cow::Borrowed(sqlstate),
            message: Cow::Owned(self.to_string()),
            detail,
            hint: None,
        }
    }
}
