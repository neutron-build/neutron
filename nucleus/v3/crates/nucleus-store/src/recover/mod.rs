//! The open of a store and its recovery (S-STORE §14), a file for each part:
//!
//! - [`header`]: step 1 and the retire write (card A-7d-B2);
//! - [`scan`]: pass 1, steps 3 to 3b (card A-7d-C);
//! - [`truncate`]: step 5 and where the writer starts (card A-7d-C).

pub mod header;
pub mod scan;
pub mod truncate;
