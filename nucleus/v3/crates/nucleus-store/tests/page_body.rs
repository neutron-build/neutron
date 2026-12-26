//! `page_body.rs` (card SCALE-1): a Leaf or Inner page's header is parsed
//! once for each look at the page ([`page::Body`]), and nothing that a search
//! refused before is accepted now.
//!
//! - `body_answers_as_the_probe_by_probe_reader`: every reader of the slotted
//!   body against this file's own model, which parses the header again at
//!   every slot as `page::slot` did before the card, on pages with every
//!   header and slot byte and every cell's length fields damaged. The answers
//!   are compared whole, the errors' texts included.
//! - `header_damage_is_seen_at_the_next_latch`: the header, a slot and a cell
//!   of the root, an inner page and the leaf damaged between two reads.
//! - `writers_name_the_damaged_page_they_route_through`: a slot of the root
//!   and of an inner page damaged before an insert and a delete. Mutant
//!   WRITER-ROUTE-UNNAMED.
//! - `header_damage_while_unlatched_is_seen`: the root damaged while a reader
//!   that has released it loads a cold leaf; the restart parses it again.
//! - `one_parse_for_each_page_visit`: the count.
//! - `seek_ends_under_no_bound`: the bound of one descent does not reach the
//!   next one, whether the next is a re-descent or a cold page's restart.

mod btree_support;
mod buf_support;

use btree_support::{
    FANOUT, PS, Shape, TS, TreeFile, build, ek, evict_out, invalid, leaf, over, pin, store,
    value_of,
};
use buf_support::{Event, Pauser, spawn};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, EntryPair};
use nucleus_store::buf::{Hold, HookPoint, PageKey, Pool};
use nucleus_store::page::{self, Body, HEADER, PageKind, SLOT};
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

// ---------------------------------------------------------------------------
// The tree: a page is parsed again whenever its latch was released
// ---------------------------------------------------------------------------

fn leaf_of(a: u64, b: u64) -> R<Shape> {
    leaf(&(a..=b).map(|u| (u, TS)).collect::<Vec<_>>())
}

/// Height 3: a root over two inner pages, each over two leaves of five; the
/// user keys are `1..=20`. `last` replaces the last leaf.
fn tree3(last: Option<Shape>) -> R<Shape> {
    let last = match last {
        Some(s) => s,
        None => leaf_of(16, 20)?,
    };
    over(vec![
        over(vec![leaf_of(1, 5)?, leaf_of(6, 10)?])?,
        over(vec![leaf_of(11, 15)?, last])?,
    ])
}

/// Change `x`'s bytes under its exclusive latch: the test's own damage, or
/// its own change. Answers what `f` answers.
fn rewrite<T>(pool: &Pool<TreeFile>, x: u64, f: impl FnOnce(&mut [u8]) -> T) -> R<T> {
    let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
    let mut g = p.latch_exclusive()?;
    let answer = f(&mut g);
    drop(g);
    drop(p);
    Ok(answer)
}

/// The pages from the root to the leaf of `key`, by the pages' own cells.
fn path_to(pool: &Pool<TreeFile>, root: u64, key: &[u8]) -> R<Vec<u64>> {
    let mut path = vec![root];
    loop {
        let x = *path.last().ok_or_else(|| invalid("no page"))?;
        let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
        let g = p.latch_shared()?;
        let body = Body::parse(&g)?;
        if body.header().kind == PageKind::Leaf {
            return Ok(path);
        }
        path.push(body.inner_route(key)?.1.0);
    }
}

#[test]
fn header_damage_is_seen_at_the_next_latch() {
    for ps in PS {
        let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
        let root = build(&pool, &tree3(None).expect("the shape")).expect("the tree");
        let tree = BTree::at(&pool, root);
        let key = ek(3, TS);
        let path = path_to(&pool, root, &key).expect("the path");
        assert_eq!(path.len(), 3);
        for &x in &path {
            // `nslots`' high byte, `free_start`, `free_end`, the kind; slot
            // 0's offset and length; and cell 0's `klen`, by its offset.
            for what in [
                "nslots",
                "free_start",
                "free_end",
                "kind",
                "off",
                "len",
                "klen",
            ] {
                let mut kept = Vec::new();
                rewrite(&pool, x, |g| {
                    kept = g.to_vec();
                    let (off, _) = page::slot(g, 0).expect("slot 0");
                    match what {
                        "nslots" => g[25] = 0xFF,
                        "free_start" => g[28..32].fill(0xFF),
                        "free_end" => g[32..36].fill(0xFF),
                        "kind" => g[4] = 6,
                        "off" => g[HEADER..HEADER + 2].fill(0),
                        "len" => g[HEADER + 2..HEADER + 4].fill(0xFF),
                        _ => g[off + 1] = 0xFF,
                    }
                })
                .expect("the damage");
                // Key 1 is the tree's first entry, so its search probes slot
                // 0 of every page of the path: the two inner pages have one
                // cell each, and the halving of the leaf's five is 2, 1, 0.
                let first = ek(1, TS);
                for got in [
                    tree.get(&first).map(|_| ()),
                    tree.seek_ge(&first).map(|_| ()),
                ] {
                    let err = got.expect_err("damage a read passed over");
                    assert!(
                        matches!(&err, StoreError::Corrupt(m) if m.contains(&format!("Lpid({x})"))),
                        "{ps}, page {x}, {what}: {err:?}"
                    );
                }
                rewrite(&pool, x, |g| g.copy_from_slice(&kept)).expect("the repair");
                assert_eq!(
                    tree.get(&key).expect("a repaired page reads"),
                    Some(value_of(3).expect("the value"))
                );
            }
        }
        assert_eq!(pool.poison().class(), None);
    }
}

/// An insert and a delete that meet a damaged slot while they route name the
/// page (SCALE-1-F1 (b)): the root and the inner page under it, their headers
/// sound. The error marks the store, so each case has its own.
#[test]
fn writers_name_the_damaged_page_they_route_through() {
    for ps in PS {
        for depth in [0, 1] {
            for insert in [true, false] {
                let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
                let root = build(&pool, &tree3(None).expect("the shape")).expect("the tree");
                let tree = BTree::at(&pool, root);
                // Key 1's search probes slot 0 of every page of its path.
                let key = ek(1, TS);
                let x = path_to(&pool, root, &key).expect("the path")[depth];
                rewrite(&pool, x, |g| g[HEADER..HEADER + 2].fill(0)).expect("the damage");
                let err = if insert {
                    let value = value_of(1).expect("the value");
                    tree.insert(&key, &value, 0).map(|_| ())
                } else {
                    tree.delete(&key).map(|_| ())
                }
                .expect_err("damage a writer passed over");
                let want = format!("page Lpid({x}): ");
                assert!(
                    matches!(&err, StoreError::Corrupt(m)
                        if m.contains(&want) && m.contains("cell outside the cell area")),
                    "{ps}, page {x}, insert {insert}: {err:?}"
                );
            }
        }
    }
}

#[test]
fn header_damage_while_unlatched_is_seen() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let root = build(&pool, &tree3(None).expect("the shape")).expect("the tree");
    let key = ek(3, TS);
    let path = path_to(&pool, root, &key).expect("the path");
    let cold = PageKey::Lpid(path[2]);
    evict_out(&pool, cold).expect("the leaf evicted");
    let pauser = Pauser::new();
    pool.set_hook(Some(pauser.hook()));
    pauser.pause_at(HookPoint::LoadPublished, cold);
    let (event, damaged, got) = std::thread::scope(|s| {
        let t1 = spawn(s, &pauser, "T1", || BTree::at(&pool, root).get(&key));
        let event = pauser.next_event();
        // T1 holds no latch while it loads (§5.3): the root can be changed.
        let damaged = rewrite(&pool, root, |g| g[32..36].fill(0xFF));
        pauser.release_all();
        (event, damaged, t1.join())
    });
    assert!(
        matches!(event, Event::Arrived(HookPoint::LoadPublished, at, _) if at == cold),
        "{event:?}"
    );
    damaged.expect("the damage");
    let err = got
        .expect("T1 did not panic")
        .expect_err("the restart read the root under a header parsed before it let go");
    assert!(
        matches!(&err, StoreError::Corrupt(m) if m.contains("free space out of order")),
        "{err:?}"
    );
}

#[test]
fn one_parse_for_each_page_visit() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let root = build(&pool, &tree3(None).expect("the shape")).expect("the tree");
    let tree = BTree::at(&pool, root);
    let count = |f: &dyn Fn()| {
        let before = page::header_parses();
        f();
        page::header_parses() - before
    };
    for u in 1..=20 {
        let n = count(&|| assert!(tree.get(&ek(u, TS)).expect("get").is_some()));
        assert_eq!(n, 3, "get of key {u}: a tree of three levels");
        let n = count(&|| assert!(tree.seek_ge(&ek(u, TS)).expect("seek").is_some()));
        assert_eq!(n, 3, "seek of key {u}");
    }
    // Past the last entry of leaves 1 and 2: a second descent, from the bound.
    for u in [5, 10] {
        let past = btree_support::upper_of(u);
        let n = count(&|| {
            let hit = tree.seek_ge(&past).expect("seek").expect("the next leaf's");
            assert_eq!(hit.0, ek(u + 1, TS));
        });
        assert_eq!(n, 6, "seek past key {u}: two descents of three levels");
    }
    let mut leaf = seven(4096, PageKind::Leaf).expect("a leaf");
    assert_eq!(count(&|| drop(page::leaf_find(&leaf, &[4, 7]))), 1);
    assert_eq!(count(&|| drop(page::hole_bytes(&leaf))), 1);
    let before = page::header_parses();
    page::compact(&mut leaf).expect("compact");
    assert_eq!(page::header_parses() - before, 1, "compact");
}

/// The last leaf holds no entry, so a seek past the leaf before it descends
/// twice, the second time under no bound: it ends there.
#[test]
fn seek_ends_under_no_bound() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let last = Shape::leaf(Vec::new());
    let shape = Shape::inner(
        vec![(
            Shape::inner(
                vec![(leaf_of(1, 5).expect("a leaf"), ek(6, TS))],
                leaf_of(6, 10).expect("a leaf"),
            ),
            ek(11, TS),
        )],
        Shape::inner(vec![(leaf_of(11, 15).expect("a leaf"), ek(16, TS))], last),
    );
    let root = build(&pool, &shape).expect("the tree");
    let tree = BTree::at(&pool, root);
    let past = btree_support::upper_of(15);
    // A bound that outlives its descent would send the seek round for ever:
    // the hook ends it. Two descents of three pages pin six.
    let pins = std::sync::atomic::AtomicU32::new(0);
    pool.set_hook(Some(std::sync::Arc::new(move |point, _, _| {
        if point == HookPoint::Pinned {
            let n = pins.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            assert!(n < 6, "a third descent: the bound outlived its own");
        }
    })));
    let before = page::header_parses();
    assert_eq!(tree.seek_ge(&past).expect("seek"), None);
    assert_eq!(page::header_parses() - before, 6, "two descents");
    pool.set_hook(None);
    // The bound is the deepest separator of the path, not the first.
    let hit = tree
        .seek_ge(&btree_support::upper_of(5))
        .expect("seek")
        .expect("key 6");
    assert_eq!(hit.0, ek(6, TS));
    let hit = tree
        .seek_ge(&btree_support::upper_of(10))
        .expect("seek")
        .expect("key 11");
    assert_eq!(hit.0, ek(11, TS));
    // A cold page's restart starts under no bound too: the seek parses the
    // root before it, and the root and the leaf after it.
    let (hit, parses) = seek_over_a_restart().expect("the restart");
    assert_eq!(hit, None);
    assert_eq!(parses, 3, "the restart kept the bound before it");
}

/// The part of `seek_ends_under_no_bound` for a restart inside one descent:
/// what the seek answered, and how many headers it parsed. The descent goes
/// through the cell of a cold leaf, whose separator is its bound. While it
/// loads the leaf, holding nothing, the leaf becomes the root's right-most
/// child, as a merge with an empty right neighbour makes it. The restart is
/// under no bound, so the seek ends with it: a bound kept from before the
/// restart would cost one more descent.
fn seek_over_a_restart() -> R<(Option<EntryPair>, u64)> {
    let (_file, pool) = store(4096, 34, FANOUT, 1)?;
    let shape = Shape::inner(
        vec![(leaf_of(1, 5)?, ek(6, TS)), (leaf_of(6, 10)?, ek(11, TS))],
        Shape::leaf(Vec::new()),
    );
    let root = build(&pool, &shape)?;
    let past = btree_support::upper_of(10);
    let leaf = PageId(
        *path_to(&pool, root, &past)?
            .last()
            .ok_or_else(|| invalid("no leaf"))?,
    );
    let cold = PageKey::Lpid(leaf.0);
    evict_out(&pool, cold)?;
    let pauser = Pauser::new();
    pool.set_hook(Some(pauser.hook()));
    pauser.pause_at(HookPoint::LoadPublished, cold);
    let (event, changed, got) = std::thread::scope(|s| {
        let t1 = spawn(s, &pauser, "T1", || {
            let before = page::header_parses();
            let hit = BTree::at(&pool, root).seek_ge(&past);
            (hit, page::header_parses() - before)
        });
        let event = pauser.next_event();
        let changed = rewrite(&pool, root, |g| {
            if page::inner_cell(g, 1)?.0 != leaf {
                return Err(invalid("the seek did not go through cell 1"));
            }
            page::inner_remove(g, 1)?;
            page::set_right_child(g, leaf)
        });
        pauser.release_all();
        (event, changed, t1.join())
    });
    changed??;
    if !matches!(event, Event::Arrived(HookPoint::LoadPublished, at, _) if at == cold) {
        return Err(invalid(&format!("T1 did not load the leaf: {event:?}")));
    }
    let (hit, parses) = got.map_err(|_| invalid("T1 panicked"))?;
    Ok((hit?, parses))
}
