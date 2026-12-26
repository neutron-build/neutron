//! [`CodecError`]: the one error of this crate.

/// What an encoder or a decoder refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CodecError {
    /// Bytes that no encoder here wrote.
    #[error("{0}")]
    Corrupt(&'static str),
    /// The caller's mistake, not the client's: a value of another type than its column, a
    /// definition that DDL has not checked.
    #[error("{0}")]
    Invalid(&'static str),
    /// A NULL for the column of this number, which is NOT NULL. The caller knows its name.
    #[error("null value in column {0} violates not-null constraint")]
    NotNull(u16),
    /// More bytes than one row or one value may have.
    #[error("row is too big: size {size}, maximum size {most}")]
    TooLong {
        /// What it would take.
        size: usize,
        /// What there may be.
        most: usize,
    },
    /// Column 1601.
    #[error("tables can have at most 1600 columns")]
    TooManyColumns,
}

impl CodecError {
    /// Its SQLSTATE.
    pub fn sqlstate(self) -> &'static str {
        match self {
            CodecError::Corrupt(_) => "XX001",
            CodecError::Invalid(_) => "XX000",
            CodecError::NotNull(_) => "23502",
            CodecError::TooLong { .. } => "54000",
            CodecError::TooManyColumns => "54011",
        }
    }
}

/// This crate's results.
pub(crate) type Result<T> = std::result::Result<T, CodecError>;
