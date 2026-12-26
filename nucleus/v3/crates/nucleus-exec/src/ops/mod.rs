//! The operators, one file each, by the cards of plan row C-4. A card puts its `pub mod` in the
//! place of its own line below and no other, so that cards that run side by side merge.

pub mod filter;
pub mod project;
pub mod values;

// hash_join: card C-4c

// merge_join, nested_loop: card C-4d

// aggregate: card C-4e

// sort: card C-4f

pub mod limit;
// window, modify: card C-4g
