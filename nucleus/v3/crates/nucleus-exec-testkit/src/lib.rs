//! What the tests of `nucleus-exec` and of `nucleus-sql` share. No product crate depends on
//! it but as a dev-dependency.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod kernels;
pub mod proof;
pub mod table;
pub mod values;
