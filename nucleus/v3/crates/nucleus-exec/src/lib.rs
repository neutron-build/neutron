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

// vectors and batches: card C-4-0b

// functions: card C-4-0c

// programs: card C-4-0d

// pipelines: card C-4-0e

pub use error::{ExecError, Parts};
