//! The body of an Overflow page (S-STORE §6.7; card A-5), as byte functions:
//! nothing here touches a frame, a latch or the pool. `btree`'s `chain`
//! module walks a chain with them.
//!
//! After the 24-byte page header (§3.1), little-endian:
//!
//! ```text
//! next   u64   the LPID of the chain's next page; 0 on its last page
//! index  u32   the page's place in its chain, from 0
//! used   u32   the payload bytes the page holds
//! owner  u64   the LPID of the chain's first page
//! check  u32   the CRC32C of the chain's `len` bytes
//! data         page_size − 52 bytes: `used` bytes of the value, then zeros
//! ```
//!
//! The entry that names the chain holds a [`Reference`] to it (§7.3).
//!
//! Invariants owned here:
//! - **O1, the shape follows from the length.** Every page but the last is
//!   full, so a chain's `len`, which its entry holds (§7.3), gives the page
//!   count ([`pages`]) and each page's `used`. [`read`] refuses a page whose
//!   `index`, `used` or `next` is not what `len` and the position say. It
//!   takes no size, offset or count from the page: each is computed from
//!   `len` and the position, and the page's fields are only compared.
//! - **O2, damage is XX001, never a panic** (§3.1 "A decoder never panics:
//!   every malformed byte sequence is XX001"), a length no chain has included.
//!   What [`write()`] refuses is its caller's mistake, `Invalid` (XX000; §9.2
//!   "Engine invariant violations").
//! - **O3, the tail is zero**: [`write()`] clears the bytes past `used`, so what
//!   the frame held before never reaches the file. [`read`] serves no byte
//!   of the tail and does not look at it.
//! - **O4, a page says whose it is** (§6.7 "Whose page it is", I-CHAIN-OWNER;
//!   card A-5-OWNER): [`write()`] puts the reference's first LPID and check into
//!   every page, the first included, and [`read`] compares both with the
//!   reference of the entry it was asked for, never with another page. It does
//!   not sum the bytes: that needs the whole chain, and is `chain`'s.
//!
//! Tests `overflow_page_bodies`, `overflow_page_refusals`
//! (`tests/btree_chain.rs`), `t_chain_owner` (`tests/chain_owner.rs`); mutants
//! INDEX-UNCHECKED, USED-UNCHECKED, LAST-UNCHECKED, TAIL-KEPT,
//! PAGES-TRUNCATED, LENGTH-ZERO, OWNER-NOT-WRITTEN, OWNER-UNCHECKED,
//! VALUE-CHECK-NOT-WRITTEN, VALUE-CHECK-UNCHECKED.

use crate::codec;
use crate::crc::crc32c;
use crate::page::PAGE_HEADER;
use crate::store::StoreError;

/// Where the body's `next` field is (§6.7).
const NEXT_AT: usize = PAGE_HEADER;
/// Where the body's `index` field is (§6.7).
const INDEX_AT: usize = PAGE_HEADER + 8;
/// Where the body's `used` field is (§6.7).
const USED_AT: usize = PAGE_HEADER + 12;
/// Where the body's `owner` field is (§6.7).
const OWNER_AT: usize = PAGE_HEADER + 16;
/// Where the body's `value_check` field is (§6.7).
const CHECK_AT: usize = PAGE_HEADER + 24;
/// Where an Overflow page's payload starts (S-STORE §6.7): after the page
/// header (§3.1) and the body's five fields.
pub const PAYLOAD_AT: usize = PAGE_HEADER + 28;

/// The bytes of a [`Reference`] (S-STORE §6.7, §7.3).
pub const REFERENCE: usize = 20;

/// A chain as the entry that names it says it is (S-STORE §6.7, §7.3): `len
/// u64, first LPID u64, value_check u32`, little-endian, the end of the body
/// of tags 4, 5 and 8. As decoded it is a claim: every page is compared with
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reference {
    /// The bytes the chain holds: [`pages`] refuses a length no chain has, 0
    /// among them.
    pub len: u64,
    /// The LPID of the chain's first page, which every page has as its
    /// `owner`; 0 before the chain is built.
    pub first: u64,
    /// The CRC32C of the chain's `len` bytes, which every page has as its
    /// `value_check`.
    pub check: u32,
}

impl Reference {
    /// The reference to a chain of `data` that is still to be built: its
    /// length and its check, and no first page.
    ///
    /// # Errors
    /// [`StoreError::Invalid`] for data past a `u64`.
    pub fn to_build(data: &[u8]) -> Result<Reference, StoreError> {
        let len = u64::try_from(data.len())
            .map_err(|_| StoreError::Invalid("overflow chain: a length past u64".into()))?;
        Ok(Reference {
            len,
            first: 0,
            check: crc32c(0, data),
        })
    }

    /// The reference at the end of `body`, a chain-bearing entry value's body
    /// (§7.3).
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] (XX001) for a body shorter than a reference.
    pub fn at_end(body: &[u8]) -> Result<Reference, StoreError> {
        let at = body
            .len()
            .checked_sub(REFERENCE)
            .ok_or_else(|| corrupt("an entry value shorter than a reference"))?;
        Ok(Reference {
            len: codec::get_u64(body, at)?,
            first: codec::get_u64(body, at.saturating_add(8))?,
            check: codec::get_u32(body, at.saturating_add(16))?,
        })
    }

    /// The reference's bytes (§7.3).
    pub fn to_bytes(self) -> [u8; REFERENCE] {
        let mut out = [0; REFERENCE];
        let fields = self
            .len
            .to_le_bytes()
            .into_iter()
            .chain(self.first.to_le_bytes())
            .chain(self.check.to_le_bytes());
        for (to, from) in out.iter_mut().zip(fields) {
            *to = from;
        }
        out
    }
}

/// The payload bytes an Overflow page of `page_size` bytes has room for
/// (S-STORE §6.7): `page_size − 52`, and 0 for a size below that.
pub fn payload(page_size: usize) -> usize {
    page_size.saturating_sub(PAYLOAD_AT)
}

/// An XX001 of this module (O2).
fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("overflow chain: {what} (S-STORE §6.7)"))
}

/// The number of pages of a chain that holds `len` bytes (S-STORE §6.7),
/// `⌈len / payload(page_size)⌉`. `len` comes from an entry (§7.3), so it is
/// checked and never used to size an allocation.
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) for a length of 0, since an empty value is
/// inline, and for one that needs more pages than an `index` can number.
pub fn pages(len: u64, page_size: usize) -> Result<u32, StoreError> {
    let refused = || corrupt(&format!("no chain holds {len} bytes"));
    let room = u64::try_from(payload(page_size)).map_err(|_| refused())?;
    if len == 0 || room == 0 {
        return Err(refused());
    }
    u32::try_from(len.div_ceil(room)).map_err(|_| refused())
}

/// O1: the bytes page `index` of a chain of `len` bytes holds, the payload
/// for every page but the last. `Corrupt` past the chain's last page.
fn used_at(len: u64, index: u32, page_size: usize) -> Result<usize, StoreError> {
    let room = payload(page_size);
    let past = || {
        corrupt(&format!(
            "page {index} is past the end of a chain of {len} bytes"
        ))
    };
    let wide = u64::try_from(room).map_err(|_| past())?;
    let left = u64::from(index)
        .checked_mul(wide)
        .and_then(|before| len.checked_sub(before))
        .filter(|left| *left > 0)
        .ok_or_else(past)?;
    // More than a `usize` holds is more than a page holds.
    Ok(usize::try_from(left).map_or(room, |left| left.min(room)))
}

/// Whether `next` is what page `index` of a chain of `n` pages may name
/// (O1): 0 on the last page, and only there.
fn next_fits(n: u32, index: u32, next: u64) -> bool {
    let last = index.checked_add(1) == Some(n);
    last == (next == 0)
}

/// Write the body of page `index` of the chain that holds `data` and that
/// `chain` refers to, naming `next` as the chain's next page (S-STORE §6.7). The page header is left
/// as it is: the pool's creation writes it (§3.1). Every byte of the body is
/// written, the bytes past the payload with zeros (O3).
///
/// # Errors
/// [`StoreError::Invalid`], each a caller's mistake, the page then being
/// unchanged: no data, more than a chain holds, a page past the data's last,
/// a `next` of 0 before the last page or another on it, a reference of another
/// length or with no first page, or a buffer with no room for a payload. That
/// `chain.check` is the data's is not checked again.
pub fn write(
    page: &mut [u8],
    chain: Reference,
    data: &[u8],
    index: u32,
    next: u64,
) -> Result<(), StoreError> {
    let invalid = |what: &str| StoreError::Invalid(format!("overflow page {index}: {what}"));
    let size = page.len();
    let len = u64::try_from(data.len()).map_err(|_| invalid("a length past u64"))?;
    let n = pages(len, size).map_err(|_| invalid("no chain holds its data"))?;
    let used = used_at(len, index, size).map_err(|_| invalid("it is past the data"))?;
    if chain.len != len || chain.first == 0 {
        return Err(invalid("the reference is not to a chain of its data"));
    }
    if !next_fits(n, index, next) {
        return Err(invalid("only the last page names no next page"));
    }
    let used_field = u32::try_from(used).map_err(|_| invalid("a payload past u32"))?;
    let bytes = usize::try_from(index)
        .ok()
        .and_then(|i| i.checked_mul(payload(size)))
        .and_then(|from| data.get(from..from.checked_add(used)?))
        .ok_or_else(|| invalid("it is past the data"))?;
    codec::put_u64(page, NEXT_AT, next)?;
    codec::put_u32(page, INDEX_AT, index)?;
    codec::put_u32(page, USED_AT, used_field)?;
    codec::put_u64(page, OWNER_AT, chain.first)?;
    codec::put_u32(page, CHECK_AT, chain.check)?;
    let (head, tail) = page
        .get_mut(PAYLOAD_AT..)
        .and_then(|body| body.split_at_mut_checked(used))
        .ok_or_else(|| invalid("the page has no room for its payload"))?;
    head.copy_from_slice(bytes);
    tail.fill(0);
    Ok(())
}

/// Read the body of page `index` of the chain that `chain`, an entry's
/// reference, names (S-STORE §6.7): the LPID of its next page, 0 on the last, and its payload. The page's
/// kind and id are the caller's to check (§3.1).
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) for a length no chain has, a page past
/// the chain's end, an `index`, a `used` or a `next` other than the length
/// and `index` say (O1), and an `owner` or a `value_check` other than the
/// reference's (O4).
pub fn read(page: &[u8], chain: Reference, index: u32) -> Result<(u64, &[u8]), StoreError> {
    let size = page.len();
    let n = pages(chain.len, size)?;
    let due = used_at(chain.len, index, size)?;
    let next = codec::get_u64(page, NEXT_AT)?;
    let at = codec::get_u32(page, INDEX_AT)?;
    let used = codec::get_u32(page, USED_AT)?;
    let owner = codec::get_u64(page, OWNER_AT)?;
    let check = codec::get_u32(page, CHECK_AT)?;
    if at != index {
        return Err(corrupt(&format!(
            "a page says it is page {at} where page {index} was due"
        )));
    }
    if usize::try_from(used).ok() != Some(due) {
        return Err(corrupt(&format!(
            "page {index} says it holds {used} bytes where {due} were due"
        )));
    }
    if !next_fits(n, index, next) {
        return Err(corrupt(&format!(
            "page {index} of {n} names LPID {next} as its next page"
        )));
    }
    if owner != chain.first {
        return Err(corrupt(&format!(
            "page {index} says its chain begins at LPID {owner} (owner) where its entry says {}",
            chain.first
        )));
    }
    if check != chain.check {
        return Err(corrupt(&format!(
            "page {index} says its value's CRC32C is {check:#010x} (value_check) where its entry \
             says {:#010x}",
            chain.check
        )));
    }
    let bytes = page
        .get(PAYLOAD_AT..)
        .and_then(|body| body.get(..due))
        .ok_or_else(|| corrupt("a page shorter than its payload"))?;
    Ok((next, bytes))
}
