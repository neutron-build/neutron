//! The open of a store and its recovery (S-STORE §14), a file for each part:
//!
//! - [`open`]: the read-write open, steps 1 to 8 in one function (card A-7d-E);
//! - [`header`]: step 1 and the retire write (card A-7d-B2);
//! - [`scan`]: pass 1, steps 3 to 3b (card A-7d-C);
//! - [`look`]: the look behind the valid end, in step 3a (card A-7d-W2);
//! - `replay`: pass 2, step 4 (card A-7d-E);
//! - [`truncate`]: step 5 and where the writer starts (card A-7d-C).

pub mod header;
pub mod look;
pub mod open;
mod replay;
pub mod scan;
pub mod truncate;
