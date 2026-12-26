//! Overflow chains (S-STORE §6.7; card A-5): the page body, the read without
//! the leaf's latch, and the tree's check and pages over chains. Nothing
//! builds a chain yet (card A-5-B), so the tests write them by hand, through
//! the pool: a damaged page here is intact on the device and wrong, since a
//! torn one is the pool's to refuse (§3.3).

mod btree_support;
mod btree_wb_support;
mod wb_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use btree_support::{Cell, FANOUT, Shape, ek};
use btree_wb_support::{
    PS, build, evict_everything, evict_out, free_lpid, fresh_page, invalid, leak_check, pages_of,
    pin, rewrite, store_at_floor,
};
use nucleus_store::StoreError;
use nucleus_store::btree::BTree;
use nucleus_store::buf::{Hold, HookPoint, PageKey, Pool};
use nucleus_store::entry::{self, Tag};
use nucleus_store::meta::PAGE_SIZES;
use nucleus_store::overflow::{self, Reference};
use nucleus_store::page::{self, Kind, PAGE_HEADER};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::WbFile;

/// The pool of every tree test here.
type WbPool = Pool<WbFile, StdPrimitives>;

/// A page to damage: its LPID, the offset, and the bytes to put there.
type Poke = (u64, usize, Vec<u8>);

/// A row of `chain_damage_reads`: its name, the entry's value, and the page
/// to damage, if the damage is not in the value.
type Row = (&'static str, Vec<u8>, Option<Poke>);

/// Where a body's fields are (S-STORE §6.7), by number:
/// the tests' own reading of the layout.
const NEXT: usize = 24;
const INDEX: usize = 32;
const USED: usize = 36;
const OWNER: usize = 40;
const CHECK: usize = 48;
const DATA: usize = 52;

/// The payload of a page of the tree tests' stores, `PS − 52`.
const ROOM: u64 = 4044;

/// A pool at the floor of one caller and height 3, with room to spare.
fn store() -> Result<(Arc<WbFile>, WbPool), StoreError> {
    store_at_floor(34, FANOUT, 1, 3)
}

/// `n` bytes that differ from page to page and from seed to seed.
fn bytes(n: usize, seed: u8) -> Vec<u8> {
    (0u32..)
        .take(n)
        .map(|i| i.wrapping_mul(2_654_435_761).to_be_bytes()[0] ^ seed)
        .collect()
}

/// `len` as the `u64` an entry holds.
fn wide(len: usize) -> Result<u64, StoreError> {
    u64::try_from(len).map_err(|_| invalid("a length past u64"))
}

/// The entry value of a chain-bearing tag (§7.3) that names a chain of `data` at
/// `first`: tag 8's 21-byte provisional header first, its bytes none of them 0,
/// then the length, `first` and the check.
fn named(tag: Tag, data: &[u8], first: u64) -> Result<Vec<u8>, StoreError> {
    named_by(tag, refer(data, first)?)
}

/// The reference to a chain of `data` at `first`.
fn refer(data: &[u8], first: u64) -> Result<Reference, StoreError> {
    let built = Reference::to_build(data)?;
    Ok(Reference { first, ..built })
}

/// As [`named`], by the reference.
fn named_by(tag: Tag, chain: Reference) -> Result<Vec<u8>, StoreError> {
    let mut body = match tag {
        Tag::ProvChain => vec![0x11; 21],
        _ => Vec::new(),
    };
    body.extend_from_slice(&chain.to_bytes());
    entry::encode_value(tag, &body)
}

/// Write `data` as a chain over fresh pages, and answer their LPIDs.
fn plant(pool: &WbPool, data: &[u8]) -> Result<Vec<u64>, StoreError> {
    let n = overflow::pages(wide(data.len())?, PS as usize)?;
    let lpids = (0..n)
        .map(|_| fresh_page(pool))
        .collect::<Result<Vec<u64>, StoreError>>()?;
    for (i, x) in (0u32..).zip(&lpids) {
        let next = lpids.get(i as usize + 1).copied().unwrap_or(0);
        let epoch = pool.epoch()?;
        rewrite(pool, *x, |p| {
            page::write_header(p, Kind::Overflow, *x, epoch)?;
            overflow::write(p, refer(data, lpids[0])?, data, i, next)
        })?;
    }
    Ok(lpids)
}

/// A one-leaf tree that holds `values` at the user keys 1, 2, ..., each at
/// ts 9; its root's LPID.
fn leaf_of(pool: &WbPool, values: &[Vec<u8>]) -> Result<u64, StoreError> {
    let cells = (1u64..)
        .zip(values)
        .map(|(u, v)| Cell {
            key: ek(u, 9),
            value: v.clone(),
        })
        .collect();
    build(pool, &Shape::leaf(cells))
}

/// Overwrite `with.len()` bytes of page `x` at `at`, past every check.
fn poke(pool: &WbPool, (x, at, with): &Poke) -> Result<(), StoreError> {
    rewrite(pool, *x, |p| {
        p.get_mut(*at..*at + with.len())
            .ok_or_else(|| invalid("a poke past the page"))?
            .copy_from_slice(with);
        Ok(())
    })
}

/// Give page `to` the body of page `from`, `to`'s header kept.
fn copy_body(pool: &WbPool, from: u64, to: u64) -> Result<(), StoreError> {
    let p = pin(pool, PageKey::Lpid(from), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let body = g
        .get(PAGE_HEADER..)
        .ok_or_else(|| invalid("a page with no body"))?
        .to_vec();
    drop(g);
    drop(p);
    poke(pool, &(to, PAGE_HEADER, body))
}

/// The store of `chain_damage_reads`: a chain of three pages at LPIDs 1, 2
/// and 3, holding `len` bytes, LPID 4 freed, 5 another tree's empty leaf,
/// and 6 the leaf whose one entry is `value`.
fn chain_of_three(len: u64, value: &[u8]) -> Result<(Arc<WbFile>, WbPool), StoreError> {
    let (file, pool) = store()?;
    let len = usize::try_from(len).map_err(|_| invalid("a length past usize"))?;
    let mut made = plant(&pool, &bytes(len, 1))?;
    made.push(fresh_page(&pool)?);
    made.push(fresh_page(&pool)?);
    made.push(leaf_of(&pool, &[value.to_vec()])?);
    if made != [1, 2, 3, 4, 5, 6] {
        return Err(invalid(&format!("the fixture's LPIDs are {made:?}")));
    }
    free_lpid(&pool, 4, FANOUT)?;
    Ok((file, pool))
}

/// Free LPID `x` on the reader's own thread the first time LPID `at` is
/// pinned, before the reader latches it: what a reader whose snapshot is not
/// registered can meet (§6.7). The answer says whether the free was made.
fn free_at_pin(pool: &Arc<WbPool>, at: u64, x: u64) -> Arc<AtomicBool> {
    let armed = AtomicBool::new(true);
    let freed = Arc::new(AtomicBool::new(false));
    let (hook_pool, done) = (Arc::clone(pool), Arc::clone(&freed));
    pool.set_hook(Some(Arc::new(move |point, key, _frame| {
        // Disarmed first: the free pins pages itself.
        if point == HookPoint::Pinned
            && key == PageKey::Lpid(at)
            && armed.swap(false, Ordering::SeqCst)
        {
            let made = free_lpid(&hook_pool, x, FANOUT).is_ok();
            done.store(made, Ordering::SeqCst);
        }
    })));
    freed
}

/// Judge one damage: `read_chain` and `pages` answer XX001, `check` fails,
/// and the store is not poisoned (§6.7; §9.2 "Client reads never poison").
fn judge(pool: &WbPool, root: u64, value: &[u8], what: &str) -> Result<(), String> {
    let tree = BTree::at(pool, root);
    match tree.read_chain(value) {
        Err(StoreError::Corrupt(_)) => {}
        other => {
            let other = other.map(|d| d.len());
            return Err(format!("{what}: read_chain answered {other:?}"));
        }
    }
    match tree.pages() {
        Err(StoreError::Corrupt(_)) => {}
        other => return Err(format!("{what}: pages answered {other:?}")),
    }
    if let Ok(stats) = tree.check() {
        return Err(format!("{what}: check answered {stats:?}"));
    }
    match pool.poison().class() {
        None => Ok(()),
        Some(class) => Err(format!("{what}: the reads poisoned the store, {class:?}")),
    }
}

/// O1 and O3 of `overflow`: at every page size and on both sides of a page
/// boundary, the page count, each field's bytes, the zero tail, the header
/// untouched, and the data back.
#[test]
fn overflow_page_bodies() {
    for ps in PAGE_SIZES.map(|ps| ps as usize) {
        let room = overflow::payload(ps);
        assert_eq!(room, ps - DATA);
        for (len, n) in [
            (1, 1u32),
            (room - 1, 1),
            (room, 1),
            (room + 1, 2),
            (3 * room, 3),
            (3 * room + 1, 4),
        ] {
            let at = format!("{len} bytes in pages of {ps}");
            let data = bytes(len, 7);
            assert_eq!(overflow::pages(len as u64, ps).unwrap(), n, "{at}");
            let mut back = Vec::new();
            for i in 0..n {
                let last = i + 1 == n;
                let next = if last { 0 } else { 0x0102_0304_0506_0708 };
                let used = if last {
                    len - room * (n as usize - 1)
                } else {
                    room
                };
                let mut p = vec![0xEE; ps];
                let chain = refer(&data, 0x1112_1314_1516_1718).unwrap();
                overflow::write(&mut p, chain, &data, i, next).unwrap();
                assert_eq!(p[..NEXT], [0xEE; NEXT], "{at}: the header is the pool's");
                assert_eq!(p[NEXT..INDEX], next.to_le_bytes(), "{at}: next");
                assert_eq!(p[INDEX..USED], i.to_le_bytes(), "{at}: index");
                assert_eq!(p[USED..OWNER], (used as u32).to_le_bytes(), "{at}: used");
                assert_eq!(p[OWNER..CHECK], chain.first.to_le_bytes(), "{at}: owner");
                assert_eq!(p[CHECK..DATA], chain.check.to_le_bytes(), "{at}: check");
                assert!(p[DATA + used..].iter().all(|b| *b == 0), "{at}: the tail");
                let (named, part) = overflow::read(&p, chain, i).unwrap();
                assert_eq!(named, next, "{at}");
                back.extend_from_slice(part);
            }
            assert!(back == data, "{at}: the data back");
        }
    }
}

/// What a length or a page may not say (`Corrupt`), and what a caller may
/// not ask `write` for (`Invalid`), with the arithmetic at its ends.
#[test]
fn overflow_page_refusals() {
    let corrupt = |r: Result<(), StoreError>, what: &str| {
        assert!(matches!(r, Err(StoreError::Corrupt(_))), "{what}: {r:?}");
    };
    let room = overflow::payload(PS as usize);
    let data = bytes(room + 5, 1);
    let whole = refer(&data, 7).unwrap();
    let read = |p: &[u8], len, i| overflow::read(p, Reference { len, ..whole }, i).map(|_| ());
    let ours = |p: &mut [u8]| {
        p[OWNER..CHECK].copy_from_slice(&whole.first.to_le_bytes());
        p[CHECK..DATA].copy_from_slice(&whole.check.to_le_bytes());
    };
    for ps in PAGE_SIZES.map(|ps| ps as usize) {
        let pages = |len| overflow::pages(len, ps).map(|_| ());
        let room = overflow::payload(ps);
        corrupt(pages(0), "no bytes");
        corrupt(pages(u64::MAX), "the longest length");
        let most = u64::from(u32::MAX) * room as u64;
        assert_eq!(overflow::pages(most, ps).unwrap(), u32::MAX);
        corrupt(pages(most + 1), "one page more than a u32 counts");
        // The last page of the longest chain, and what lies past it.
        let mut p = vec![0; ps];
        p[INDEX..USED].copy_from_slice(&(u32::MAX - 1).to_le_bytes());
        p[USED..OWNER].copy_from_slice(&(room as u32).to_le_bytes());
        ours(&mut p);
        read(&p, most, u32::MAX - 1).unwrap();
        corrupt(read(&p, most, u32::MAX), "past the longest chain");
        corrupt(read(&p, most + 1, u32::MAX - 1), "a longer chain");
        // One page past a chain whose last page is full: nothing is due.
        let mut p = vec![0; ps];
        p[NEXT..INDEX].copy_from_slice(&9u64.to_le_bytes());
        p[INDEX..USED].copy_from_slice(&2u32.to_le_bytes());
        ours(&mut p);
        corrupt(read(&p, 2 * room as u64, 2), "one page past a full end");
    }

    let ps = PS as usize;
    let len = data.len() as u64;
    let mut p = vec![0; ps];
    overflow::write(&mut p, whole, &data, 0, 9).unwrap();
    read(&p, len, 0).unwrap();
    corrupt(read(&p, len, 1), "another index");
    corrupt(read(&p, len, 2), "past the chain");
    corrupt(read(&p, room as u64, 0), "a last page that names a next");
    corrupt(read(&p, 5, 0), "a shorter length");
    corrupt(read(&p[..100], len, 0), "a short page");
    corrupt(read(&p[..DATA], len, 0), "a page with no payload");
    corrupt(read(&[], len, 0), "no page");
    for used in [0, room as u32 - 1, room as u32 + 1, u32::MAX] {
        let mut q = p.clone();
        q[USED..OWNER].copy_from_slice(&used.to_le_bytes());
        corrupt(read(&q, len, 0), "another byte count");
    }
    let mut q = p.clone();
    q[NEXT..INDEX].fill(0);
    corrupt(read(&q, len, 0), "a page that ends early");
    for at in OWNER..DATA {
        let mut q = p.clone();
        q[at] ^= 1;
        corrupt(read(&q, len, 0), "another chain's owner or check");
    }

    let before = p.clone();
    for (data, index, next, what) in [
        (&data[..], 0, 0, "no next before the last page"),
        (&data[..], 1, 9, "a next on the last page"),
        (&data[..], 2, 0, "a page past the data"),
        (&data[..], u32::MAX, 0, "the last index"),
        (&[][..], 0, 0, "no data"),
    ] {
        let chain = refer(data, 7).unwrap();
        let r = overflow::write(&mut p, chain, data, index, next);
        assert!(matches!(r, Err(StoreError::Invalid(_))), "{what}: {r:?}");
        assert!(p == before, "{what}: the page is unchanged");
    }
    for (len, first, what) in [(len - 1, 7, "another length"), (len, 0, "no first page")] {
        let other = Reference {
            len,
            first,
            ..whole
        };
        let r = overflow::write(&mut p, other, &data, 0, 9);
        assert!(matches!(r, Err(StoreError::Invalid(_))), "{what}: {r:?}");
        assert!(p == before, "{what}: the page is unchanged");
    }
    let r = overflow::write(&mut p[..DATA], whole, &data, 0, 9);
    assert!(matches!(r, Err(StoreError::Invalid(_))), "no room: {r:?}");
}

/// Chains of 1, 2 and 300 pages, one under each chain-bearing tag, and an
/// inline entry in one leaf, hot and then from the device: the data, and
/// `check`, `pages` and the leak check, which count each page once.
#[test]
fn chain_read_and_check() {
    let (_file, pool) = store().unwrap();
    let room = ROOM as usize;
    let chains = [
        (Tag::Chain, bytes(room, 1)),
        (Tag::ChainKeyChanged, bytes(room + 1, 2)),
        (Tag::ProvChain, bytes(299 * room + 1, 3)),
    ];
    let mut all = Vec::new();
    let mut values = Vec::new();
    for (tag, data) in &chains {
        let lpids = plant(&pool, data).unwrap();
        values.push(named(*tag, data, lpids[0]).unwrap());
        all.extend(lpids);
    }
    assert_eq!(all.len(), 303);
    let inline = entry::encode_value(Tag::Live, b"inline").unwrap();
    values.push(inline.clone());
    let root = leaf_of(&pool, &values).unwrap();
    all.push(root);
    let tree = BTree::at(&pool, root);
    for cold in [false, true] {
        for (u, (tag, data)) in (1u64..).zip(&chains) {
            if cold {
                evict_everything(&pool).unwrap();
            }
            let raw = tree.get(&ek(u, 9)).unwrap().unwrap();
            assert!(tree.read_chain(&raw).unwrap() == *data, "{tag:?}, {cold}");
        }
        if cold {
            evict_everything(&pool).unwrap();
        }
        let stats = tree.check().unwrap();
        assert_eq!((stats.pages, stats.height), (1, 1), "the tree's pages only");
        assert!(stats.fill_factor > 0.0 && stats.fill_factor < 1.0);
        assert_eq!(pages_of(&pool, root).unwrap(), all, "cold: {cold}");
        leak_check(&pool, &[root]).unwrap();
    }
    assert_eq!(pool.poison().class(), None);
    // A value that names no chain is the caller's mistake, XX000, which
    // poisons wherever it is raised (§9.2 "Engine invariant violations").
    let told = pool.broadcast_count();
    let e = tree.read_chain(&inline).unwrap_err();
    assert!(matches!(e, StoreError::Invalid(_)), "{e:?}");
    assert!(pool.broadcast_count() > told, "§9.2 item 4: the mark wakes");
    assert_eq!(pool.poison().class(), Some(Sqlstate::InternalError));
    let e = tree.read_chain(&values[0]).unwrap_err();
    assert!(matches!(e, StoreError::Stopped(_)), "{e:?}");
}

/// C2 and C3 of `chain.rs`: each damage of a chain or of its entry is XX001
/// from `read_chain` and from `pages`, hot and cold, and poisons nothing.
#[test]
fn chain_damage_reads() {
    let lpid = |x: u64| x.to_le_bytes().to_vec();
    let word = |x: u32| x.to_le_bytes().to_vec();
    let len = 2 * ROOM + 100;
    let own = refer(&bytes(len as usize, 1), 1).unwrap();
    let chain = |len, first| named_by(Tag::Chain, Reference { len, first, ..own }).unwrap();
    let whole = chain(len, 1);
    let page = |name, x, at, with| (name, whole.clone(), Some((x, at, with)));
    let rows: Vec<Row> = vec![
        page("page 2 names nothing", 2, NEXT, lpid(0)),
        page("page 2 names page 1", 2, NEXT, lpid(1)),
        page("page 2 names itself", 2, NEXT, lpid(2)),
        page("page 2 names its leaf", 2, NEXT, lpid(6)),
        page("page 2 names an unmapped LPID", 2, NEXT, lpid(99)),
        page(
            "page 2 names a page past every map",
            2,
            NEXT,
            lpid(u64::MAX),
        ),
        page(
            "page 2 names the first LPID past every map",
            2,
            NEXT,
            lpid(254 << 56),
        ),
        page("page 2 names a freed page", 2, NEXT, lpid(4)),
        page("page 2 names another tree's leaf", 2, NEXT, lpid(5)),
        page("the last page names page 1", 3, NEXT, lpid(1)),
        page("another index", 2, INDEX, word(2)),
        page("one byte fewer used", 2, USED, word(4043)),
        page("u32::MAX bytes used", 3, USED, word(u32::MAX)),
        page("another owner", 1, OWNER, lpid(2)),
        page("another check", 3, CHECK, word(own.check ^ 1)),
        (
            "another check in the entry",
            named_by(
                Tag::Chain,
                Reference {
                    check: own.check ^ 1,
                    ..own
                },
            )
            .unwrap(),
            None,
        ),
        ("a length one byte short", chain(len - 1, 1), None),
        ("a length one byte long", chain(len + 1, 1), None),
        ("a length one page short", chain(2 * ROOM, 1), None),
        ("a length of 0", chain(0, 1), None),
        ("a length of u64::MAX", chain(u64::MAX, 1), None),
        ("a length of 2^40", chain(1 << 40, 1), None),
        ("a first LPID of 0", chain(len, 0), None),
        ("a first LPID past every map", chain(len, u64::MAX), None),
        ("a first LPID of page 2", chain(len, 2), None),
    ];
    assert_eq!(rows.len(), 25);
    for (name, value, damage) in rows {
        let (_file, pool) = chain_of_three(len, &value).unwrap();
        if let Some(damage) = &damage {
            poke(&pool, damage).unwrap();
        }
        judge(&pool, 6, &value, &format!("{name}, hot")).unwrap();
        evict_everything(&pool).unwrap();
        judge(&pool, 6, &value, &format!("{name}, cold")).unwrap();
    }

    // Another tree's leaf whose body reads as the chain's second page: only
    // its kind is wrong.
    let (_file, pool) = chain_of_three(len, &whole).unwrap();
    copy_body(&pool, 2, 5).unwrap();
    poke(&pool, &(1, NEXT, lpid(5))).unwrap();
    judge(&pool, 6, &whole, "another kind").unwrap();

    // A resident page whose header names another LPID (§3.1): only its id is
    // wrong, and no load checked it.
    let (_file, pool) = chain_of_three(len, &whole).unwrap();
    poke(&pool, &(2, 8, lpid(3))).unwrap();
    judge(&pool, 6, &whole, "another id").unwrap();

    // Page 2 freed while the walk is between its pages (its pin finds it
    // unmapped), and between its pin and its latch (the page is whole, and
    // only its freed mark says so).
    for at in [1, 2] {
        let (_file, pool) = chain_of_three(len, &whole).unwrap();
        let pool = Arc::new(pool);
        let freed = free_at_pin(&pool, at, 2);
        let e = BTree::at(&pool, 6).read_chain(&whole).unwrap_err();
        pool.set_hook(None);
        assert!(freed.load(Ordering::SeqCst), "freed at the pin of {at}");
        assert!(matches!(e, StoreError::Corrupt(_)), "{at}: {e:?}");
        judge(&pool, 6, &whole, "a page freed under the reader").unwrap();
    }

    // Two entries that name one chain: each reads, and the check refuses.
    let (_file, pool) = store().unwrap();
    let data = bytes(5000, 1);
    let lpids = plant(&pool, &data).unwrap();
    let value = named(Tag::Chain, &data, lpids[0]).unwrap();
    let root = leaf_of(&pool, &[value.clone(), value.clone()]).unwrap();
    let tree = BTree::at(&pool, root);
    for u in [1, 2] {
        let raw = tree.get(&ek(u, 9)).unwrap().unwrap();
        assert!(tree.read_chain(&raw).unwrap() == data);
    }
    assert!(matches!(tree.pages(), Err(StoreError::Corrupt(_))));
    assert!(tree.check().is_err());
    assert_eq!(pool.poison().class(), None);
}

/// C1 of `chain.rs`: at each page's pin, hot and cold, a read holds nothing
/// of the page before it, which can leave the pool there; and `check`, at
/// the first chain page's pin, holds nothing of the leaf.
#[test]
fn chain_walks_hold_one_page() {
    let (_file, pool) = store().unwrap();
    let pool = Arc::new(pool);
    let data = bytes(9 * ROOM as usize + 5, 1);
    let lpids = plant(&pool, &data).unwrap();
    let value = named(Tag::Chain, &data, lpids[0]).unwrap();
    let root = leaf_of(&pool, std::slice::from_ref(&value)).unwrap();
    // Evicts what the walk had before each chain page it pins.
    let watch = |before: Vec<u64>| {
        let gone = Arc::new(AtomicUsize::new(0));
        let (hook_pool, sum, lpids) = (Arc::clone(&pool), Arc::clone(&gone), lpids.clone());
        pool.set_hook(Some(Arc::new(move |point, key, _frame| {
            let at = lpids.iter().position(|x| key == PageKey::Lpid(*x));
            if let (HookPoint::Pinned, Some(i)) = (point, at)
                && let Some(x) = before.get(i)
                && *x != 0
                && evict_out(&hook_pool, PageKey::Lpid(*x)).is_ok()
            {
                sum.fetch_add(1, Ordering::SeqCst);
            }
        })));
        gone
    };
    let tree = BTree::at(&pool, root);
    for cold in [false, true] {
        if cold {
            evict_everything(&pool).unwrap();
        }
        let mut before = vec![0];
        before.extend(&lpids[..9]);
        let gone = watch(before);
        assert!(tree.read_chain(&value).unwrap() == data);
        pool.set_hook(None);
        assert_eq!(gone.load(Ordering::SeqCst), 9, "cold: {cold}");
    }
    let gone = watch(vec![root]);
    tree.pages().unwrap();
    pool.set_hook(None);
    assert_eq!(gone.load(Ordering::SeqCst), 1, "the leaf");
}
