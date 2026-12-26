//! The open of a store and its recovery (S-STORE §14), a file for each part:
//!
//! - [`scan`]: pass 1, steps 3 to 3b (card A-7d-C);
//! - [`truncate`]: step 5 and where the writer starts (card A-7d-C).

pub mod scan;
pub mod truncate;
