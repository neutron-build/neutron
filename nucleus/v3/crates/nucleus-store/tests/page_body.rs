//! `page_body.rs` (card SCALE-1): a Leaf or Inner page's header is parsed
//! once for each look at the page ([`page::Body`]), and nothing that a search
//! refused before is accepted now.
//!
//! - `body_answers_as_the_probe_by_probe_reader`: every reader of the slotted
//!   body against this file's own model, which parses the header again at
//!   every slot as `page::slot` did before the card, on pages with every
//!   header and slot byte and every cell's length fields damaged. The answers
//!   are compared whole, the errors' texts included.

use nucleus_store::StoreError;
use nucleus_store::page::{self, HEADER, PageKind, SLOT};
use nucleus_store::store::PageId;

// ---------------------------------------------------------------------------
// The model: the header parsed again at every probe
// ---------------------------------------------------------------------------

type R<T> = Result<T, StoreError>;

fn bad(m: &str) -> StoreError {
    StoreError::Corrupt(m.to_owned())
}

/// `N` bytes at `at`, or the refusal `what`.
fn le<const N: usize>(b: &[u8], at: usize, what: &str) -> R<[u8; N]> {
    b.get(at..at + N)
        .and_then(|s| <[u8; N]>::try_from(s).ok())
        .ok_or_else(|| bad(what))
}

fn m_slot(buf: &[u8], i: usize) -> R<(usize, usize)> {
    let h = page::header(buf)?;
    if i >= h.nslots {
        return Err(bad("slot index out of range"));
    }
    let u16_oob = "u16 read out of bounds";
    let off = u16::from_le_bytes(le(buf, HEADER + SLOT * i, u16_oob)?) as usize;
    let len = u16::from_le_bytes(le(buf, HEADER + SLOT * i + 2, u16_oob)?) as usize;
    if off < h.free_end || off + len > buf.len() {
        return Err(bad("cell outside the cell area"));
    }
    Ok((off, len))
}

fn m_leaf_cell(buf: &[u8], i: usize) -> R<(&[u8], &[u8])> {
    let (off, len) = m_slot(buf, i)?;
    let cell = &buf[off..off + len];
    let klen = u16::from_le_bytes(le(cell, 0, "u16 read out of bounds")?) as usize;
    let vlen = u32::from_le_bytes(le(cell, 2, "u32 read out of bounds")?) as usize;
    if 6 + klen + vlen != len {
        return Err(bad("leaf cell length mismatch"));
    }
    Ok((&cell[6..6 + klen], &cell[6 + klen..]))
}

fn m_inner_cell(buf: &[u8], i: usize) -> R<(PageId, &[u8])> {
    let (off, len) = m_slot(buf, i)?;
    let cell = &buf[off..off + len];
    let klen = u16::from_le_bytes(le(cell, 0, "u16 read out of bounds")?) as usize;
    let child = u64::from_le_bytes(le(cell, 2, "u64 read out of bounds")?);
    if 10 + klen != len {
        return Err(bad("inner cell length mismatch"));
    }
    Ok((PageId(child), &cell[10..]))
}

/// The first slot for which `before` is false, by the merged code's halving.
fn m_search(n: usize, mut before: impl FnMut(usize) -> R<bool>) -> R<usize> {
    let (mut lo, mut hi) = (0, n);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if before(mid)? { lo = mid + 1 } else { hi = mid }
    }
    Ok(lo)
}

fn of_kind(buf: &[u8], kind: PageKind, what: &str) -> R<page::Header> {
    let h = page::header(buf)?;
    if h.kind == kind {
        Ok(h)
    } else {
        Err(bad(what))
    }
}

fn m_leaf_find(buf: &[u8], key: &[u8]) -> R<Result<usize, usize>> {
    let h = of_kind(buf, PageKind::Leaf, "leaf_find on an inner page")?;
    let at = m_search(h.nslots, |i| Ok(m_leaf_cell(buf, i)?.0 < key))?;
    let hit = at < h.nslots && m_leaf_cell(buf, at)?.0 == key;
    Ok(if hit { Ok(at) } else { Err(at) })
}

fn m_inner_route(buf: &[u8], key: &[u8]) -> R<(usize, PageId)> {
    let h = of_kind(buf, PageKind::Inner, "inner_route on a leaf")?;
    let at = m_search(h.nslots, |i| Ok(m_inner_cell(buf, i)?.1 <= key))?;
    let child = if at < h.nslots {
        m_inner_cell(buf, at)?.0
    } else {
        h.right_child
    };
    Ok((at, child))
}

fn m_position(buf: &[u8], sep: &[u8]) -> R<Result<usize, usize>> {
    let h = of_kind(buf, PageKind::Inner, "inner_cell_position on a leaf")?;
    let at = m_search(h.nslots, |i| Ok(m_inner_cell(buf, i)?.1 < sep))?;
    let hit = at < h.nslots && m_inner_cell(buf, at)?.1 == sep;
    Ok(if hit { Ok(at) } else { Err(at) })
}

fn m_child_index(buf: &[u8], child: PageId) -> R<Option<usize>> {
    let h = of_kind(buf, PageKind::Inner, "inner_child_index on a leaf")?;
    for i in 0..h.nslots {
        if m_inner_cell(buf, i)?.0 == child {
            return Ok(Some(i));
        }
    }
    Ok(None)
}

fn m_hole_bytes(buf: &[u8]) -> R<usize> {
    let h = page::header(buf)?;
    let mut live = 0;
    for i in 0..h.nslots {
        live += m_slot(buf, i)?.1;
    }
    (buf.len() - h.free_end)
        .checked_sub(live)
        .ok_or_else(|| bad("live cells exceed the cell area"))
}

/// Compare every reader on `buf`; answers how many of them refused it.
fn compare(buf: &[u8], probes: &[Vec<u8>], what: &str) -> usize {
    fn same<T: std::fmt::Debug>(got: R<T>, want: R<T>, what: &str, f: &str) -> usize {
        let refused = usize::from(want.is_err());
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "{what}: {f}");
        refused
    }
    let mut refused = 0;
    let n = page::header(buf).map_or(3, |h| h.nslots.min(8));
    for i in 0..=n {
        refused += same(page::slot(buf, i), m_slot(buf, i), what, "slot");
        refused += same(
            page::leaf_cell(buf, i),
            m_leaf_cell(buf, i),
            what,
            "leaf_cell",
        );
        refused += same(
            page::inner_cell(buf, i),
            m_inner_cell(buf, i),
            what,
            "inner_cell",
        );
    }
    for k in probes {
        refused += same(
            page::leaf_find(buf, k),
            m_leaf_find(buf, k),
            what,
            "leaf_find",
        );
        refused += same(
            page::inner_route(buf, k),
            m_inner_route(buf, k),
            what,
            "inner_route",
        );
        refused += same(
            page::inner_cell_position(buf, k),
            m_position(buf, k),
            what,
            "position",
        );
    }
    for c in [50, 54, 99] {
        let c = PageId(c);
        refused += same(
            page::inner_child_index(buf, c),
            m_child_index(buf, c),
            what,
            "child",
        );
    }
    refused + same(page::hole_bytes(buf), m_hole_bytes(buf), what, "hole_bytes")
}

/// A leaf (`Leaf`) or inner page of seven cells, keys `[2i, 7]`.
fn seven(ps: usize, kind: PageKind) -> R<Vec<u8>> {
    let mut p = vec![0u8; ps];
    page::init(&mut p, kind)?;
    for i in 0..7u8 {
        let k = [2 * i, 7];
        let took = match kind {
            PageKind::Leaf => page::leaf_insert(&mut p, i.into(), &k, &[i; 5])?,
            PageKind::Inner => page::inner_insert(&mut p, i.into(), PageId(50 + u64::from(i)), &k)?,
        };
        assert!(took);
    }
    if kind == PageKind::Inner {
        page::set_right_child(&mut p, PageId(99))?;
    }
    Ok(p)
}

#[test]
fn body_answers_as_the_probe_by_probe_reader() {
    let probes: Vec<Vec<u8>> = (0..=14u8).map(|b| vec![b, 7]).chain([vec![]]).collect();
    let mut refused = 0usize;
    for ps in [4096usize, 65536] {
        for kind in [PageKind::Leaf, PageKind::Inner] {
            let clean = seven(ps, kind).expect("the page");
            compare(&clean, &probes, "clean");
            // Every byte of the header and the slot array, and every cell's
            // length fields, each with these changes.
            let mut at: Vec<usize> = (0..HEADER + SLOT * 7).collect();
            for i in 0..7 {
                let (off, _) = page::slot(&clean, i).expect("a slot");
                at.extend(off..off + 6);
            }
            for &a in &at {
                for x in [0x01u8, 0x04, 0x10, 0x80, 0xFF] {
                    let mut p = clean.clone();
                    p[a] ^= x;
                    refused += compare(&p, &probes, &format!("{ps} {kind:?} byte {a} ^ {x:#x}"));
                }
            }
        }
    }
    // The damage reaches the checks: without refusals the comparison would
    // say nothing.
    assert!(refused > 50_000, "only {refused} refusals");
}
