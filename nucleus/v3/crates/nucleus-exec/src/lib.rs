//! `nucleus-exec` — the executor of Nucleus v3 (PLAN-v3 §3.1, §3.6).
//!
//! Invariant owned: **PG 17's answers and errors, whatever the batch size.** A plan gives
//! the rows and the error that PG 17's row-at-a-time executor gives, in its order, however
//! many rows go through it at a time.
//!
//! It holds no thread, clock, file or network: what it needs of them comes through traits
//! and values that the caller gives, so it builds for wasm32 as it stands.
#![forbid(unsafe_code)]

pub mod error;
pub mod memory;

pub mod batch;
pub mod context;
pub mod vector;

mod decimal;

pub mod aggregates;
pub mod functions;
pub mod types;

pub mod eval;
pub mod program;

pub mod keys;
pub mod rows;
pub mod table;

pub mod ops;
pub mod pipeline;
pub mod scan;

pub use batch::{BATCH_ROWS, Batch, MAX_ROWS};
pub use context::Context;
pub use error::{ExecError, Parts};
pub use types::Type;
pub use vector::{Form, Kind, Vector};
