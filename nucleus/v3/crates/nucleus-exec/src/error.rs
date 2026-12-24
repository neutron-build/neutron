//! `ExecError`: the one error enum of this crate (PLAN-v3 §6.1).
//!
//! Invariant owned: **the error surface**. Whatever the executor refuses is one of
//! these, and each gives its SQLSTATE, message, DETAIL and HINT by [`ExecError::parts`];
//! the session maps them to the wire. A kernel's own errors, whose texts are PG 17's, are
//! [`ExecError::Data`], so that a function family adds none here.

use std::borrow::Cow;

/// The SQLSTATE, message, DETAIL and HINT of one error, as a client reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parts {
    /// The five-character SQLSTATE.
    pub sqlstate: Cow<'static, str>,
    /// The message.
    pub message: Cow<'static, str>,
    /// The DETAIL, when there is one.
    pub detail: Option<String>,
    /// The HINT, when there is one.
    pub hint: Option<String>,
}

/// Everything the executor can refuse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExecError {
    /// A value's own error, raised by a function or by the storage behind the scan seam.
    #[error("{}", .0.message)]
    Data(Box<Parts>),
    /// 53200: a charge the account refused (docs/R-1-memory.md §2.4 M3, §6.6).
    #[error("out of memory")]
    OutOfMemory {
        /// The bytes asked for.
        wanted: usize,
    },
    /// 57014: the statement was cancelled.
    #[error("canceling statement due to user request")]
    Canceled,
    /// 0A000: a form the executor does not run yet.
    #[error("not supported yet: {0}")]
    NotSupported(String),
    /// XX000: a broken invariant of the plan or of this crate, never the data's fault.
    #[error("internal error: {0}")]
    Internal(&'static str),
}

impl ExecError {
    /// A value's error with a SQLSTATE and a message, and no DETAIL or HINT.
    pub fn data(sqlstate: &'static str, message: impl Into<Cow<'static, str>>) -> ExecError {
        ExecError::Data(Box::new(Parts {
            sqlstate: Cow::Borrowed(sqlstate),
            message: message.into(),
            detail: None,
            hint: None,
        }))
    }

    /// The error as a client reads it.
    pub fn parts(&self) -> Parts {
        let (sqlstate, detail) = match self {
            ExecError::Data(parts) => return (**parts).clone(),
            ExecError::OutOfMemory { wanted } => (
                "53200",
                Some(format!("Failed on request of size {wanted}.")),
            ),
            ExecError::Canceled => ("57014", None),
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
