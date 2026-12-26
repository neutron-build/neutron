//! `insert` and the split on `btree` (card A-4a-C, Work 6; S-STORE §6.4, §9.1,
//! §10.3, A-2-F3): every insertion order of six maximum cells at every page
//! size; the split's boundaries at the byte, at every page size; the shortest
//! separator and the group-boundary preference; the sizes and validity a
//! write checks; the re-insert of an existing key; the epoch a mutation
//! takes; the split's creation waiting for a load holding no map latch; and, from
//! card A-4a-C's rework, the release order of a restart and the mark before
//! a damaged child's release; a leaf that does not decode at the prune's
//! decision; a cell naming LPID 0 and an unmapped cold child, the writer's
//! damage branches; and, directly on a page, `leaf_split_at` at every point
//! and `compact`'s one byte of overlap.
//!
//! Each store is at fanout 4. `split_waits_for_load_unlatched` runs on a
//! 128-frame store for three callers (`2 × F_min(2)`, `F_min(2)` = 64), where
//! two threads run and the controller calls in; its controller records what
//! it sees, releases every paused thread, joins, and only then asserts. No
//! test waits on time.
//!
//! The oracles here are the tests' own: §6.4's separator ("the shortest byte
//! string `s` with `last(left) < s ≤ first(right)`") is checked by asking
//! that of `s` and of each of its proper prefixes, and Work 5.1's split point
//! is computed from the rule's words (the byte-balanced point, and a group
//! boundary in the preference window), over the cells' costs as the page
//! layout gives them (§3.1: a slot, the cell's `klen`/`vlen` header, the key
//! and the value). None calls `plan.rs` or `prune::marks`.
//!
//! Mutants: SPLIT-OFF-BY-ONE, SPLIT-IGNORES-GROUPS (`split_orders_exhaustive`,
//! the second with `split_prefers_group_boundary`), SEP-NOT-SHORTEST
//! (`split_separator_shortest`, `split_orders_exhaustive`), RESERVE-OVER,
//! ROOT-RESERVE-ONE and PRUNE-NOT-APPLIED (`split_boundaries_every_page_size`),
//! G4-TREE-KMAX-PLUS1 (`tree_size_checks_every_page_size`), DUP-OVERWRITES,
//! INSERT-ERR-NO-POISON and POISON-AFTER-RELEASE (`insert_existing_key`),
//! VALIDATE-OFF (`insert_validates_entries`), MUTATE-OLD-EPOCH
//! (`mutation_takes_current_epoch`), CREATE-WAIT-UNDER-MAPLEAF
//! (`split_waits_for_load_unlatched`); and, from card A-4a-C's rework,
//! RESTART-GATE-BEFORE-PATH (`restart_releases_its_latches_before_its_gate`),
//! W4-SAFE-ON-A-LOCAL (`insert_marks_before_releasing_a_damaged_child`),
//! PLAN-NEW-CELL-LAST (`split_boundaries_every_page_size`); for A-4a-F1:
//! SP10 and SP11 (`insert_refuses_a_leaf_that_does_not_decode`), SG30 and
//! SG31 (`leaf_split_at_every_point`), SG68
//! (`compact_refuses_one_byte_of_overlap`); the gate's sweep on the writer's
//! damage branches, W4-LPID0-ACCEPTED (`insert_refuses_a_cell_naming_lpid_zero`)
//! and COLD-UNMAPPED-NOT-DAMAGE (`insert_refuses_an_unmapped_cold_child`).

mod btree_support;
mod buf_support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use btree_support::{
    FANOUT, PS, Steer, TreeFile, build, build_inner_over, ek, evict_all, invalid, leaf, leak_check,
    live, over, pin, probe, rewrite, said, store, walk,
};
use buf_support::{Event, Pauser, spawn};
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Inserted, RestartCause, TreeEvent, TreeHook};
use nucleus_store::buf::{Hold, HookPoint, PageKey, PinOutcome, Pool};
use nucleus_store::entry;
use nucleus_store::page::{self, PageKind};
use nucleus_store::poison::Sqlstate;

/// Lock a test mutex, recovering from poison: a panicking test thread must
/// not turn a record into a second panic.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of the MapLeaf at index `i`.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// The slots a [`small_store`] has for pages, past its reserved ones.
const SMALL_SPARE: u64 = 24;

/// `U`, the usable bytes of a page (§3.1's slotted body under the 44-byte
/// headers), as the fixture computes it.
fn usable(ps: u32) -> usize {
    usize::try_from(ps).unwrap_or(0) - 44
}

/// `Q`, the cost of one maximum cell, a quarter of `U` (§3.2: four of them
/// fill a page).
fn quarter(ps: u32) -> usize {
    usable(ps) / 4
}

/// The cost of a leaf cell: a 4-byte slot, the 6-byte `klen`/`vlen` header,
/// the key and the value (§3.1's layout).
fn cell_cost(key: &[u8], value: &[u8]) -> usize {
    4 + 6 + key.len() + value.len()
}

/// The cost of an inner cell: a 4-byte slot, the 10-byte `klen`/child header
/// and the separator.
fn inner_cost(sep: &[u8]) -> usize {
    4 + 10 + sep.len()
}

/// A fixture's leaf cell: an entry key and its entry value, as the fixtures
/// hand them to `build` and to `insert`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Cell {
    /// The entry key.
    key: Vec<u8>,
    /// The entry value.
    value: Vec<u8>,
}

impl Cell {
    /// The cell as `btree_support::build` takes it.
    fn shape(&self) -> btree_support::Cell {
        btree_support::Cell {
            key: self.key.clone(),
            value: self.value.clone(),
        }
    }
}

/// A leaf shape of `cells`, in the order given (the fixture sorted them).
fn leaf_shape(cells: &[Cell]) -> btree_support::Shape {
    btree_support::Shape::leaf(cells.iter().map(Cell::shape).collect())
}

/// A cell of the entry `(user_key, ts)` whose live value fills it to `cost`
/// bytes: `cost − 10` split between the key the entry layout gives and the
/// value (the tag byte, then `0x5A` bytes). `Err` when no such cell exists
/// (the value would have no tag byte).
fn cell_of_cost(user_key: &[u8], ts: u64, cost: usize) -> Result<Cell, StoreError> {
    let key = entry::entry_key(user_key, ts);
    let vlen = cost
        .checked_sub(10)
        .and_then(|c| c.checked_sub(key.len()))
        .ok_or_else(|| invalid("a cell's cost is below its key's"))?;
    if vlen == 0 {
        return Err(invalid("a cell's value would have no tag byte"));
    }
    let value = live(&vec![0x5A; vlen - 1])?;
    Ok(Cell { key, value })
}

/// A user key of `len` bytes, each `byte`: no zero bytes, so its entry key is
/// `len + 10` bytes.
fn user_key(byte: u8, len: usize) -> Vec<u8> {
    vec![byte; len]
}

/// A user key of `len` bytes: `byte`, then `len − 2` bytes of `fill`, then
/// `last`.
fn user_key_ending(byte: u8, fill: u8, last: u8, len: usize) -> Vec<u8> {
    let mut k = vec![fill; len];
    if let Some(first) = k.first_mut() {
        *first = byte;
    }
    if let Some(l) = k.last_mut() {
        *l = last;
    }
    k
}

/// The test's oracle for §6.4's separator of `a < b` and a candidate `s`: `s`
/// separates (`a < s ≤ b`) and no proper prefix of `s` does.
fn separates(a: &[u8], s: &[u8], b: &[u8]) -> bool {
    fn between(a: &[u8], s: &[u8], b: &[u8]) -> bool {
        a < s && s <= b
    }
    between(a, s, b) && (0..s.len()).all(|l| !between(a, &s[..l], b))
}

/// The test's oracle for the shortest separator of `a < b` (§6.4): the bytes
/// the two share, then `b`'s next byte.
fn shortest(a: &[u8], b: &[u8]) -> Vec<u8> {
    let shared = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    b.get(..shared + 1)
        .map(|s| s.to_vec())
        .unwrap_or_else(|| b.to_vec())
}

/// The test's oracle for "the same group" (§7.2): two entry keys of one user
/// key are equal but for their last 8 bytes, the ts suffixes.
fn same_group(a: &[u8], b: &[u8]) -> bool {
    a.len() >= 10 && b.len() >= 10 && a.get(..a.len() - 8) == b.get(..b.len() - 8)
}

/// The test's oracle for Work 5.1's split point over `cells` (in key order)
/// at a page of `ps` bytes: the byte-balanced point (least `|left − right|`
/// of the costs, ties to the left), unless a group boundary lies in the
/// preference window (the left share of the cost in the middle third, and
/// each half with room for one more maximum cell), in which case the boundary
/// nearest the byte midpoint, ties to the left. Answers how many cells stay
/// on the left.
fn split_point(cells: &[Cell], ps: u32) -> usize {
    let n = cells.len();
    let costs: Vec<usize> = cells.iter().map(|c| cell_cost(&c.key, &c.value)).collect();
    let total: usize = costs.iter().sum();
    let left = |m: usize| -> usize { costs.iter().take(m).sum() };
    let (mut balanced, mut best) = (1, usize::MAX);
    for m in 1..n {
        let diff = left(m).abs_diff(total - left(m));
        if diff < best {
            best = diff;
            balanced = m;
        }
    }
    let (lo, hi) = (total.div_ceil(3), 2 * total / 3);
    let (u, q) = (usable(ps), quarter(ps));
    let (mut chosen, mut nearest) = (balanced, usize::MAX);
    for m in 1..n {
        let (Some(before), Some(after)) = (cells.get(m - 1), cells.get(m)) else {
            continue;
        };
        let (l, r) = (left(m), total - left(m));
        let in_window = lo <= l && l <= hi && l + q <= u && r + q <= u;
        if in_window && !same_group(&before.key, &after.key) {
            let diff = (2 * l).abs_diff(total);
            if diff < nearest {
                nearest = diff;
                chosen = m;
            }
        }
    }
    chosen
}

/// The test's oracle for card A-2's inner split point over `costs`: the index
/// `s` in `1..=n − 2` minimising `|left − right|` with `left = sum(..s)` and
/// `right = sum(s + 1..)`, the first on a tie.
fn inner_point(costs: &[usize]) -> usize {
    let n = costs.len();
    let total: usize = costs.iter().sum();
    let (mut best, mut best_diff) = (1, usize::MAX);
    let mut prefix = 0usize;
    for (i, c) in costs.iter().enumerate() {
        if (1..n.saturating_sub(1)).contains(&i) {
            let right = total - prefix - c;
            let diff = prefix.abs_diff(right);
            if diff < best_diff {
                best_diff = diff;
                best = i;
            }
        }
        prefix += c;
    }
    best
}

/// A leaf page's cells as a test reads them: each an entry key and its value.
type LeafCells = Vec<(Vec<u8>, Vec<u8>)>;

/// An inner page as a test reads it: its `(child, separator)` cells, its
/// right-most child and its free bytes.
type InnerCells = (Vec<(u64, Vec<u8>)>, u64, usize);

/// What a `GateReleased` hook recorded: whether the operation had mutated,
/// and whether a probe found the page free.
type GateProbes = Vec<(bool, Result<bool, String>)>;

/// A leaf page's cells, read through the pool under a shared latch.
fn leaf_cells(pool: &Pool<TreeFile>, x: u64) -> Result<LeafCells, StoreError> {
    let p = pin(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let h = page::header(&g)?;
    let mut cells = Vec::with_capacity(h.nslots);
    for i in 0..h.nslots {
        let (k, v) = page::leaf_cell(&g, i)?;
        cells.push((k.to_vec(), v.to_vec()));
    }
    Ok(cells)
}

/// An inner page's cells `(child, separator)` and its right-most child, read
/// through the pool under a shared latch; with its free bytes.
fn inner_cells(pool: &Pool<TreeFile>, x: u64) -> Result<InnerCells, StoreError> {
    let p = pin(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let h = page::header(&g)?;
    let mut cells = Vec::with_capacity(h.nslots);
    for i in 0..h.nslots {
        let (c, s) = page::inner_cell(&g, i)?;
        cells.push((c.0, s.to_vec()));
    }
    Ok((cells, page::right_child(&g)?.0, page::free_bytes(&g)?))
}

/// A leaf page's free bytes, read through the pool.
fn leaf_free(pool: &Pool<TreeFile>, x: u64) -> Result<usize, StoreError> {
    let p = pin(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    page::free_bytes(&g)
}

/// A user key of `len` bytes numbered `n` among a leaf's `0x01` keys:
/// `0x01` thrice, then `n`, then `0x01`s to the length. Such keys order by
/// `n` whatever their lengths, so a short new cell lands between long
/// fillers by its number (card A-4a-C's rework, R3).
fn numbered_key(n: u8, len: usize) -> Vec<u8> {
    let mut key = vec![0x01; len];
    if let Some(at) = key.get_mut(3) {
        *at = n;
    }
    key
}

/// `count` cells whose entry keys are `K_MAX` bytes (a user key of `K_MAX −
/// 10` bytes [`numbered_key`] `1 + its index` among the leaf's `0x01` keys,
/// the index `skip` being the new cell's, which no filler takes) and whose
/// costs sum to `total`, as evenly as the bytes allow: they sort below every
/// key starting with a larger byte.
fn filler_cells(count: usize, total: usize, ps: u32, skip: usize) -> Result<Vec<Cell>, StoreError> {
    let k_len = page::k_max(usize::try_from(ps).unwrap_or(0)).saturating_sub(10);
    let (q, r) = (total / count, total % count);
    let mut cells = Vec::with_capacity(count);
    let (mut made, mut at) = (0usize, 0usize);
    while made < count {
        if at != skip {
            let cost = q + usize::from(made < r);
            let n = u8::try_from(1 + at).map_err(|_| invalid("too many filler cells"))?;
            cells.push(cell_of_cost(&numbered_key(n, k_len), 5, cost)?);
            made += 1;
        }
        at += 1;
    }
    Ok(cells)
}

/// How many filler cells of at most `Q` bytes leave a leaf of `ps` bytes
/// with exactly `free` bytes free past cells of cost `used`.
fn leaf_fillers(ps: u32, free: usize, used: usize) -> Result<usize, StoreError> {
    let fill = usable(ps)
        .checked_sub(free)
        .and_then(|f| f.checked_sub(used))
        .ok_or_else(|| invalid("the fixture's cells do not leave that much free"))?;
    Ok(if fill == 0 {
        0
    } else {
        1 + (fill - 1) / quarter(ps)
    })
}

/// A leaf root holding `cells` and exactly `free` bytes free: filler cells
/// ([`filler_cells`]) are built to what the others leave, none when that is
/// nothing; `skip` is the index, among the leaf's `0x01` keys, of the new
/// cell the fixture inserts after, whose number a filler so leaves free.
/// Answers the root's LPID and every cell it holds, in key order.
fn leaf_root_with_free(
    pool: &Pool<TreeFile>,
    ps: u32,
    free: usize,
    cells: &[Cell],
    skip: usize,
) -> Result<(u64, Vec<Cell>), StoreError> {
    let used: usize = cells.iter().map(|c| cell_cost(&c.key, &c.value)).sum();
    let count = leaf_fillers(ps, free, used)?;
    let mut all = if count == 0 {
        Vec::new()
    } else {
        filler_cells(
            count,
            usable(ps)
                .checked_sub(free)
                .and_then(|f| f.checked_sub(used))
                .ok_or_else(|| invalid("the fixture's cells do not leave that much free"))?,
            ps,
            skip,
        )?
    };
    all.extend_from_slice(cells);
    all.sort_by(|a, b| a.key.cmp(&b.key));
    let root = build(pool, &leaf_shape(&all))?;
    let got = leaf_free(pool, root)?;
    if got != free {
        return Err(invalid(&format!(
            "the fixture's leaf root has {got} bytes free, not {free}"
        )));
    }
    Ok((root, all))
}

/// The new cell a fixture inserts: the largest key of its leaf, a user key of
/// `0xFF` bytes, at the cost given.
fn new_cell(klen_user: usize, cost: usize) -> Result<Cell, StoreError> {
    cell_of_cost(&user_key(0xFF, klen_user), 7, cost)
}

/// Every insertion order of `n` items, lexicographic (Heap's algorithm would
/// do; this is the plain recursion).
fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut out = Vec::new();
    for (i, item) in items.iter().enumerate() {
        let mut rest = items.to_vec();
        rest.remove(i);
        for mut order in orders(&rest) {
            order.insert(0, item.clone());
            out.push(order);
        }
    }
    out
}

/// A store whose file is as short as it can be: [`store`] over a file of
/// [`small_slots`] slots, so that a test which makes thousands of stores does
/// not pay for 600.
fn small_store(ps: u32, frames: u32) -> Result<(Arc<TreeFile>, Pool<TreeFile>), StoreError> {
    let slots = small_slots(ps)?;
    let file = Arc::new(TreeFile::new().map_err(nucleus_store::StoreError::Env)?);
    file.set_len(slots * u64::from(ps))
        .map_err(nucleus_store::StoreError::Env)?;
    let pool = Pool::with_writeback(
        Arc::clone(&file),
        nucleus_store::buf::PoolConfig {
            frames,
            page_size: ps,
            callers: 1,
        },
        nucleus_store::buf::WriteBackConfig::fresh(ps, FANOUT, slots),
    )?;
    Ok((file, pool))
}

/// How many slots a [`small_store`]'s file has at `ps`: past the replica
/// region's reserved slots (§2.4), which a page's home never is, plus
/// `SMALL_SPARE` for the pages these trees write.
fn small_slots(ps: u32) -> Result<u64, StoreError> {
    Ok(nucleus_store::meta::reserved_slots(ps)?.end + SMALL_SPARE)
}

/// On a fresh store and tree at `ps`, every one of the 720 orders of six
/// maximum cells (two user keys of `K_MAX − 10` bytes differing in their last
/// byte, three versions each at ts 30, 20 and 10) ends in a tree of height 2
/// whose root LPID is the one `create` returned, whose separator is the
/// shortest one by the test's oracle, and whose split point is the one Work
/// 5.1's rule gives by the test's oracle (card A-4a-C, Work 6; §6.4). At
/// every page size.
#[test]
fn split_orders_exhaustive() {
    for &ps in PS.iter() {
        let k_len = page::k_max(usize::try_from(ps).unwrap_or(0)) - 10;
        let q = quarter(ps);
        let mut entries: Vec<Cell> = Vec::with_capacity(6);
        for key in [user_key(0x41, k_len), user_key(0x42, k_len)] {
            for ts in [30u64, 20, 10] {
                entries.push(cell_of_cost(&key, ts, q).expect("a maximum cell"));
            }
        }
        let mut sorted = entries.clone();
        sorted.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(orders(&entries).len(), 720, "the orders of six entries");
        for order in orders(&entries) {
            let (_file, pool) = small_store(ps, 34).expect("a fresh store");
            let tree = BTree::create(&pool).expect("a tree");
            let original = tree.root();
            let mut at_split: Vec<Cell> = Vec::with_capacity(5);
            for (i, cell) in order.iter().enumerate() {
                let out = tree.insert(&cell.key, &cell.value, 0);
                assert!(
                    matches!(out, Ok(Inserted::New)),
                    "insert {i} at {ps}: {:?}",
                    out.map_err(said)
                );
                if i < 5 {
                    at_split.push(cell.clone());
                }
            }
            at_split.sort_by(|a, b| a.key.cmp(&b.key));
            let last = order.last().cloned().expect("six entries");
            let stats = tree.check().expect("the tree checks");
            assert_eq!(stats.height, 2, "height after six, at {ps}");
            assert_eq!(stats.pages, 3, "two leaves and the root, at {ps}");
            assert_eq!(tree.root(), original, "the root LPID is unchanged");
            assert_eq!(
                walk(&tree, 16).expect("the walk"),
                sorted
                    .iter()
                    .map(|c| (c.key.clone(), c.value.clone()))
                    .collect::<Vec<_>>(),
                "the six entries in order, at {ps}"
            );
            // The separator and the split point, by the test's oracles.
            let (cells, right_child, _free) = inner_cells(&pool, original).expect("the root");
            assert_eq!(cells.len(), 1, "a root over two leaves, at {ps}");
            let (left_child, s) = cells.first().cloned().expect("the root's cell");
            let left = leaf_cells(&pool, left_child).expect("the left leaf");
            let right = leaf_cells(&pool, right_child).expect("the right leaf");
            let (last_left, first_right) = (
                left.last()
                    .map(|(k, _)| k.clone())
                    .expect("a non-empty left"),
                right
                    .first()
                    .map(|(k, _)| k.clone())
                    .expect("a non-empty right"),
            );
            assert!(
                separates(&last_left, &s, &first_right),
                "the separator {s:?} at {ps}: {last_left:?} < s ≤ {first_right:?}"
            );
            assert_eq!(
                s,
                shortest(&last_left, &first_right),
                "the shortest, at {ps}"
            );
            let m = split_point(&at_split, ps);
            let last_goes_left = last.key < s;
            assert_eq!(
                (left.len(), right.len()),
                (
                    m + usize::from(last_goes_left),
                    at_split.len() - m + usize::from(!last_goes_left)
                ),
                "the split point at {ps}, order {:?}",
                order
                    .iter()
                    .map(|c| c.key.last().copied())
                    .collect::<Vec<_>>()
            );
            leak_check(&pool, &[tree]).expect("no leak");
        }
    }
}

/// The four maximum cells a fixture's target leaf holds at `ps`: user keys of
/// `K_MAX − 10` bytes, `0xFF` then `0x01`s, the last byte 1 to 4, at ts 5,
/// each of cost `Q`.
fn target_cells(ps: u32) -> Result<Vec<Cell>, StoreError> {
    let k_len = page::k_max(usize::try_from(ps).unwrap_or(0)) - 10;
    (1..=4u8)
        .map(|i| {
            let key = user_key_ending(0xFF, 0x01, i, k_len);
            cell_of_cost(&key, 5, quarter(ps))
        })
        .collect()
}

/// The cell a fixture inserts after [`target_cells`]: the next key, at ts 7,
/// of cost `Q`.
fn target_new_cell(ps: u32) -> Result<Cell, StoreError> {
    let k_len = page::k_max(usize::try_from(ps).unwrap_or(0)) - 10;
    cell_of_cost(&user_key_ending(0xFF, 0x01, 5, k_len), 7, quarter(ps))
}

/// Where a fixture's new cell lands among the cells of its leaf (card
/// A-4a-C, Work 6: "the new cell at the first, middle and last position of
/// its leaf").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Position {
    /// Before every cell the leaf holds.
    First,
    /// Between the cells the leaf holds: after half of them.
    Middle,
    /// After every cell the leaf holds.
    Last,
}

/// The three positions, in order.
const POSITIONS: [Position; 3] = [Position::First, Position::Middle, Position::Last];

impl Position {
    /// The new cell's index, in key order, among the `n` cells the leaf
    /// holds and itself.
    fn at(self, n: usize) -> usize {
        match self {
            Position::First => 0,
            Position::Middle => n / 2,
            Position::Last => n,
        }
    }

    /// The new cell a leaf-root fixture inserts, of cost `cost` and a user
    /// key of `k_len_user` bytes (card A-4a-C's rework, R3): among the leaf's
    /// `0x01` keys it is numbered `1 + at`, with `at` its index among them,
    /// the number a filler left free; at the last position it is the largest
    /// key of all instead, `0xFF` bytes. Answers the cell and the index its
    /// number left free among the `0x01` keys, which is none's at the last
    /// position.
    fn new_cell_in_leaf_root(
        self,
        at: usize,
        k_len_user: usize,
        cost: usize,
    ) -> Result<(Cell, usize), StoreError> {
        match self {
            Position::Last => Ok((new_cell(k_len_user, cost)?, usize::MAX)),
            _ => {
                let n = u8::try_from(1 + at).map_err(|_| invalid("a filler's number"))?;
                Ok((cell_of_cost(&numbered_key(n, k_len_user), 7, cost)?, at))
            }
        }
    }

    /// Its name, for a fixture's messages.
    fn named(self) -> &'static str {
        match self {
            Position::First => "first",
            Position::Middle => "middle",
            Position::Last => "last",
        }
    }
}

/// A target leaf's four maximum cells and the new cell, which lands at
/// `position` among the five (card A-4a-C, Work 6; the rework's R3): user
/// keys of `K_MAX − 10` bytes, `0xFF`, then `0x01`s ending in `0x02`s, a
/// key's rank being its count of `0x02` bytes. Keys order by rank, and the
/// shortest separator of two neighbours is the `0x01`s they share and one
/// `0x02` byte more, so it is the shorter the higher the *right* key's rank:
/// the oracle's separator depends on which cell is the right side of the
/// split, then on the new cell's position. The four cells are ranks 1, 3, 5
/// and 7; the new cell is rank 0, 4 or 9. Answers the four, in key order,
/// and the new one.
fn target(ps: u32, position: Position) -> Result<(Vec<Cell>, Cell), StoreError> {
    let k_len = page::k_max(usize::try_from(ps).unwrap_or(0)) - 10;
    let ranked = |rank: usize| -> Result<Vec<u8>, StoreError> {
        if rank >= k_len {
            return Err(invalid("a rank past the key's length"));
        }
        let mut key = vec![0xFF];
        key.extend(vec![0x01; k_len - 1 - rank]);
        key.extend(vec![0x02; rank]);
        Ok(key)
    };
    let mut held: Vec<Cell> = [1usize, 3, 5, 7]
        .iter()
        .map(|&r| cell_of_cost(&ranked(r)?, 5, quarter(ps)))
        .collect::<Result<_, _>>()?;
    held.sort_by(|a, b| a.key.cmp(&b.key));
    let rank = match position {
        Position::First => 0,
        Position::Middle => 4,
        Position::Last => 9,
    };
    let new = cell_of_cost(&ranked(rank)?, 7, quarter(ps))?;
    let mut at_split = held.clone();
    at_split.push(new.clone());
    at_split.sort_by(|a, b| a.key.cmp(&b.key));
    assert_eq!(
        at_split.iter().position(|c| c.key == new.key),
        Some(position.at(held.len())),
        "the new cell at the {} position",
        position.named()
    );
    Ok((held, new))
}

/// The fixture's claim (the rework's R3): among the cells the leaf holds and
/// the new one, in key order, the new one is at `position`'s index.
fn lands_at(held: &[Cell], new: &Cell, position: Position, family: &str, ps: u32) {
    let mut sorted = held.to_vec();
    sorted.push(new.clone());
    sorted.sort_by(|a, b| a.key.cmp(&b.key));
    assert_eq!(
        sorted.iter().position(|c| c.key == new.key),
        Some(position.at(held.len())),
        "{family} the new cell's position, {}, at {ps}",
        position.named()
    );
}

/// An empty leaf.
fn empty_leaf(pool: &Pool<TreeFile>) -> Result<u64, StoreError> {
    build(pool, &leaf_shape(&[]))
}

/// An inner page over two empty leaves, its one cell's separator `sep`: the
/// smallest child a height-3 fixture can put under its root.
fn small_inner(pool: &Pool<TreeFile>, sep: Vec<u8>) -> Result<u64, StoreError> {
    let a = empty_leaf(pool)?;
    let b = empty_leaf(pool)?;
    build_inner_over(pool, &[(a, sep)], b)
}

/// A fixture separator: `base + i`, then zeros to `len` bytes. With one
/// `base` per level of the tree the pages' separators order as the tree
/// needs: a parent's fillers sit below its child's fillers.
fn sep_at(base: u8, i: usize, len: usize) -> Vec<u8> {
    let mut sep = vec![0x00; len];
    if let Some(first) = sep.first_mut() {
        *first = base + u8::try_from(i).unwrap_or(0);
    }
    sep
}

/// How many filler children an inner page needs to leave exactly `free`
/// bytes free at `ps`: each separator at most `K_MAX` bytes.
fn fillers_for(ps: u32, free: usize) -> usize {
    let need = usable(ps).saturating_sub(free);
    let per = page::k_max(usize::try_from(ps).unwrap_or(0)) + 14;
    need.div_ceil(per)
}

/// How long each of an inner page's `n` separators must be so that the page
/// has exactly `free` bytes free at `ps`: as even as the bytes allow, and
/// none past `K_MAX`.
fn separator_lengths(ps: u32, free: usize, n: usize) -> Result<Vec<usize>, StoreError> {
    let seps = usable(ps)
        .checked_sub(free)
        .and_then(|u| u.checked_sub(14 * n))
        .ok_or_else(|| invalid("the fixture's inner page cannot leave that much free"))?;
    if n == 0 || seps < n || seps > n * page::k_max(usize::try_from(ps).unwrap_or(0)) {
        return Err(invalid(&format!(
            "the fixture's inner page needs {seps} separator bytes over {n} cells"
        )));
    }
    let (q, r) = (seps / n, seps % n);
    Ok((0..n).map(|i| q + usize::from(i < r)).collect())
}

/// An inner page over `children` (counted by the caller as [`fillers_for`]
/// says) and `right`, its separators [`sep_at`] of `base` then `i`, sized so
/// that the page has exactly `free` bytes free: every separator below
/// `0xFF`, where the target leaf's keys start. Answers the page's LPID, and
/// its free bytes as the pool reads them.
fn inner_with_free(
    pool: &Pool<TreeFile>,
    ps: u32,
    children: &[u64],
    right: u64,
    free: usize,
    base: u8,
) -> Result<(u64, usize), StoreError> {
    let n = children.len();
    let lens = separator_lengths(ps, free, n)?;
    let mut cells: Vec<(u64, Vec<u8>)> = Vec::with_capacity(n);
    for (i, child) in children.iter().enumerate() {
        let len = *lens.get(i).ok_or_else(|| invalid("a separator length"))?;
        cells.push((*child, sep_at(base, i, len)));
    }
    let page = build_inner_over(pool, &cells, right)?;
    let (_, _, got) = inner_cells(pool, page)?;
    if got != free {
        return Err(invalid(&format!(
            "the fixture's inner page has {got} bytes free, not {free}"
        )));
    }
    Ok((page, got))
}

/// The last event of one kind a `Steer` logged: an insert fires `PlanReady`
/// once per attempt, and the plan is the same on each.
fn last_of_kind(steer: &Steer, kind: &str) -> Option<TreeEvent> {
    let all = events_of_kind(steer, kind);
    let last = all.last()?.clone();
    assert!(
        all.iter().all(|e| *e == last),
        "the {kind} events differ across attempts: {all:?}"
    );
    Some(last)
}

/// The events of one kind a `Steer` logged.
fn events_of_kind(steer: &Steer, kind: &str) -> Vec<TreeEvent> {
    steer
        .log()
        .into_iter()
        .filter(|e| {
            matches!(
                (kind, e),
                ("plan", TreeEvent::PlanReady { .. })
                    | ("root", TreeEvent::RootSplit { .. })
                    | ("first", TreeEvent::FirstMutation)
            )
        })
        .collect()
}

/// The split's boundaries at the byte (card A-4a-C, Work 6; §6.4
/// "Atomicity", §5.4's reservation term, §6.3; §10.3), at every page size,
/// with fixtures built by hand and the new cell at the first, the middle
/// and the last position of its leaf ([`Position`]; the rework's R3: every
/// family runs at all three, its free spaces computed for the cell's
/// position). **(A)** A leaf root with `C − 1`, `C` and `C + 1` bytes free
/// for a new cell of cost `C = Q`: `C` and `C + 1` insert in place with no
/// `PlanReady`; `C − 1` splits the root (two LPIDs, `PlanReady { new_pages:
/// 2, root_split: true, .. }`). **(B)** A leaf root holding prunable
/// versions of cost `G` (`w` covering them) and `F0` bytes free: `C ≤ F0 +
/// G` prunes and inserts with nothing allocated, `C = F0 + G + 1` splits,
/// and in both cases no pruned version remains. **(C)** Height 2, a full
/// target leaf, and a root whose free space is the cost of the separator
/// the split makes, minus 1, exactly, and plus 1: the root absorbs (height
/// 2, one LPID) or splits (height 3, three LPIDs). **(D)** Height 3: a
/// non-root parent one byte short of the separator's cost under a root with
/// room (two LPIDs, height 3), and the same with the root also one byte
/// short (four LPIDs, height 4). In every case `walk` equals the oracle,
/// `check` and `leak_check` pass, and the root LPID is unchanged.
///
/// How a position is made: the leaf's cells and the new one are numbered in
/// key order, the new one taking index 0, half or `n` of the `n` the leaf
/// holds. In (A) and (B) the fillers' keys are numbered ([`numbered_key`])
/// and the new cell takes the number a filler left free, in a key of its own
/// length (at the last position it is the largest key instead, of `0xFF`
/// bytes). In (C) and (D) the five cells are ranked ([`target`]). (C)'s and (D)'s separator is the test's oracle over the
/// cells with the new one at its position, and the three positions give
/// three lengths: the right side of the split is the leaf's second cell at
/// the first position, the new cell at the middle and the leaf's third at
/// the last, of ranks 3, 4 and 5.
///
/// Mutants RESERVE-OVER, ROOT-RESERVE-ONE ((A)), PRUNE-NOT-APPLIED ((B)),
/// PLAN-NEW-CELL-LAST ((A) to (D) at the first and middle positions, where
/// the plan may not put the new cell last; the rework's R3).
#[test]
fn split_boundaries_every_page_size() {
    for &ps in PS.iter() {
        let q = quarter(ps);
        let k_len = page::k_max(usize::try_from(ps).unwrap_or(0)) - 10;

        // (A) a leaf root with C − 1, C and C + 1 bytes free for a cell of
        // Q, the new cell first, middle and last.
        for position in POSITIONS {
            let named = position.named();
            for free in [q - 1, q, q + 1] {
                let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
                let steer = Steer::new();
                let at = position.at(leaf_fillers(ps, free, 0).expect("the fillers' count"));
                let (new, skip) = position
                    .new_cell_in_leaf_root(at, k_len, q)
                    .expect("the new cell");
                let (root, held) =
                    leaf_root_with_free(&pool, ps, free, &[], skip).expect("the leaf root");
                lands_at(&held, &new, position, "(A)", ps);
                let before = pool.lpid_stats().expect("stats").next_lpid;
                let tree = BTree::at(&pool, root).with_hook(steer.hook());
                let out = tree.insert(&new.key, &new.value, 0);
                assert!(
                    matches!(out, Ok(Inserted::New)),
                    "(A) {named} free {free} at {ps}: {:?}",
                    out.map_err(said)
                );
                let stats = tree.check().expect("(A) the tree checks");
                let plans = last_of_kind(&steer, "plan");
                let roots = events_of_kind(&steer, "root");
                let after = pool.lpid_stats().expect("stats").next_lpid;
                if free >= q {
                    assert_eq!(stats.height, 1, "(A) in place, {named}, at {ps}");
                    assert!(
                        plans.is_none() && roots.is_empty(),
                        "(A) no plan, {named}, at {ps}"
                    );
                    assert_eq!(after, before, "(A) nothing allocated, {named}, at {ps}");
                } else {
                    assert_eq!(stats.height, 2, "(A) the root splits, {named}, at {ps}");
                    assert_eq!(
                        plans,
                        Some(TreeEvent::PlanReady {
                            new_pages: 2,
                            root_split: true,
                            height: 1
                        }),
                        "(A) the plan, {named}, at {ps}"
                    );
                    assert_eq!(
                        roots,
                        vec![TreeEvent::RootSplit { height_after: 2 }],
                        "(A) the root split, {named}, at {ps}"
                    );
                    assert_eq!(after, before + 2, "(A) two LPIDs, {named}, at {ps}");
                }
                assert_eq!(tree.root(), root, "(A) the root LPID, {named}, at {ps}");
                let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = held
                    .iter()
                    .map(|c| (c.key.clone(), c.value.clone()))
                    .collect();
                oracle.insert(new.key.clone(), new.value.clone());
                let got: BTreeMap<Vec<u8>, Vec<u8>> =
                    walk(&tree, 64).expect("(A) the walk").into_iter().collect();
                assert_eq!(got, oracle, "(A) the walk, {named}, at {ps}");
                leak_check(&pool, &[tree]).expect("(A) no leak");
            }
        }

        // (B) a leaf root with prunable versions and F0 bytes free, the new
        // cell first, middle and last.
        let f0 = 100usize;
        let xk = user_key(0x02, 8);
        let mut kept: Vec<Cell> = Vec::new();
        let mut pruned: Vec<Cell> = Vec::new();
        for ts in [30u64, 20, 10] {
            let c = cell_of_cost(&xk, ts, 39).expect("a version of X");
            if ts == 30 {
                kept.push(c);
            } else {
                pruned.push(c);
            }
        }
        let g: usize = pruned.iter().map(|c| cell_cost(&c.key, &c.value)).sum();
        for position in POSITIONS {
            let named = position.named();
            for cost in [f0 + g, f0 + g + 1] {
                let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
                let steer = Steer::new();
                let mut cells: Vec<Cell> = kept.clone();
                cells.extend(pruned.iter().cloned());
                let used: usize = cells.iter().map(|c| cell_cost(&c.key, &c.value)).sum();
                let fillers = leaf_fillers(ps, f0, used).expect("the fillers' count");
                let at = position.at(fillers + cells.len());
                if position != Position::Last {
                    assert!(
                        at < fillers,
                        "(B) {named} at {ps}: the new cell lands among the fillers, at {at} of {fillers}"
                    );
                }
                let (new, skip) = position
                    .new_cell_in_leaf_root(at, 20, cost)
                    .expect("the new cell");
                let (root, held) =
                    leaf_root_with_free(&pool, ps, f0, &cells, skip).expect("the leaf root");
                lands_at(&held, &new, position, "(B)", ps);
                let before = pool.lpid_stats().expect("stats").next_lpid;
                let tree = BTree::at(&pool, root).with_hook(steer.hook());
                let out = tree.insert(&new.key, &new.value, 30);
                assert!(
                    matches!(out, Ok(Inserted::New)),
                    "(B) {named} cost {cost} at {ps}: {:?}",
                    out.map_err(said)
                );
                let stats = tree.check().expect("(B) the tree checks");
                let after = pool.lpid_stats().expect("stats").next_lpid;
                let got: BTreeMap<Vec<u8>, Vec<u8>> =
                    walk(&tree, 64).expect("(B) the walk").into_iter().collect();
                // Every cell the root held but the two pruned versions, and
                // the new one.
                let pruned_keys: Vec<&Vec<u8>> = pruned.iter().map(|c| &c.key).collect();
                let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = held
                    .iter()
                    .filter(|c| !pruned_keys.contains(&&c.key))
                    .map(|c| (c.key.clone(), c.value.clone()))
                    .collect();
                oracle.insert(new.key.clone(), new.value.clone());
                assert_eq!(
                    got, oracle,
                    "(B) the walk, {named}, at {ps}: no pruned version remains"
                );
                assert_eq!(tree.root(), root, "(B) the root LPID, {named}, at {ps}");
                if cost <= f0 + g {
                    assert_eq!(
                        stats.height, 1,
                        "(B) pruned and inserted in place, {named}, at {ps}"
                    );
                    assert_eq!(after, before, "(B) nothing allocated, {named}, at {ps}");
                } else {
                    assert_eq!(stats.height, 2, "(B) the root splits, {named}, at {ps}");
                    assert_eq!(after, before + 2, "(B) two LPIDs, {named}, at {ps}");
                }
                leak_check(&pool, &[tree]).expect("(B) no leak");
            }
        }

        // (C) height 2 and (D) height 3, the new cell first, middle and
        // last: the separator and its cost by the test's oracles, over the
        // target's cells with the new one at its position.
        for position in POSITIONS {
            let named = position.named();
            let (held, new) = target(ps, position).expect("the target's cells and the new cell");
            let mut at_split = held.clone();
            at_split.push(new.clone());
            at_split.sort_by(|a, b| a.key.cmp(&b.key));
            let m = split_point(&at_split, ps);
            let s = shortest(
                &at_split.get(m - 1).expect("left's last").key,
                &at_split.get(m).expect("right's first").key,
            );
            // The split is at two cells, and the separator's right side is
            // the leaf's second cell, the new cell or the leaf's third.
            assert_eq!(m, 2, "(C) the split point, {named}, at {ps}");
            let right_side = match position {
                Position::First => held.get(1),
                Position::Middle => Some(&new),
                Position::Last => held.get(2),
            }
            .expect("the separator's right side");
            assert_eq!(
                at_split.get(m).map(|c| &c.key),
                Some(&right_side.key),
                "(C) the separator's right side, {named}, at {ps}"
            );
            let right_rank = match position {
                Position::First => 3usize,
                Position::Middle => 4,
                Position::Last => 5,
            };
            assert_eq!(
                s.len(),
                k_len - right_rank + 1,
                "(C) the separator's length, {named}, at {ps}"
            );
            let cost_s = inner_cost(&s);

            // (C) a full target leaf under a root with cost_s − 1, cost_s
            // and cost_s + 1 bytes free.
            for free in [cost_s - 1, cost_s, cost_s + 1] {
                let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
                let steer = Steer::new();
                let t = build(&pool, &leaf_shape(&held)).expect("the target leaf");
                let children: Vec<u64> = (0..fillers_for(ps, free))
                    .map(|_| empty_leaf(&pool))
                    .collect::<Result<_, _>>()
                    .expect("the root's fillers");
                let (p, got) =
                    inner_with_free(&pool, ps, &children, t, free, 0x11).expect("the root");
                assert_eq!(got, free);
                let before = pool.lpid_stats().expect("stats").next_lpid;
                let tree = BTree::at(&pool, p).with_hook(steer.hook());
                let out = tree.insert(&new.key, &new.value, 0);
                assert!(
                    matches!(out, Ok(Inserted::New)),
                    "(C) {named} free {free} at {ps}: {:?}",
                    out.map_err(said)
                );
                let stats = tree.check().expect("(C) the tree checks");
                let plans = last_of_kind(&steer, "plan");
                let roots = events_of_kind(&steer, "root");
                let after = pool.lpid_stats().expect("stats").next_lpid;
                let got: BTreeMap<Vec<u8>, Vec<u8>> =
                    walk(&tree, 64).expect("(C) the walk").into_iter().collect();
                let oracle: BTreeMap<Vec<u8>, Vec<u8>> = at_split
                    .iter()
                    .map(|c| (c.key.clone(), c.value.clone()))
                    .collect();
                assert_eq!(got, oracle, "(C) the walk, {named}, at {ps}");
                assert_eq!(tree.root(), p, "(C) the root LPID, {named}, at {ps}");
                if free >= cost_s {
                    assert_eq!(stats.height, 2, "(C) the root absorbs, {named}, at {ps}");
                    assert_eq!(after, before + 1, "(C) one LPID, {named}, at {ps}");
                    assert_eq!(
                        plans,
                        Some(TreeEvent::PlanReady {
                            new_pages: 1,
                            root_split: false,
                            height: 2
                        }),
                        "(C) the plan, {named}, at {ps}"
                    );
                    assert!(roots.is_empty(), "(C) no root split, {named}, at {ps}");
                } else {
                    assert_eq!(stats.height, 3, "(C) the root splits, {named}, at {ps}");
                    assert_eq!(after, before + 3, "(C) three LPIDs, {named}, at {ps}");
                    assert_eq!(
                        plans,
                        Some(TreeEvent::PlanReady {
                            new_pages: 3,
                            root_split: true,
                            height: 2
                        }),
                        "(C) the plan, {named}, at {ps}"
                    );
                    assert_eq!(
                        roots,
                        vec![TreeEvent::RootSplit { height_after: 3 }],
                        "(C) the root split, {named}, at {ps}"
                    );
                }
                leak_check(&pool, &[tree]).expect("(C) no leak");
            }

            // (D) height 3: the parent one byte short, under a root with
            // room, and under a root also one byte short.
            let n_p = fillers_for(ps, cost_s - 1);
            for root_short in [false, true] {
                let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
                let steer = Steer::new();
                let t = build(&pool, &leaf_shape(&held)).expect("the target leaf");
                let children: Vec<u64> = (0..n_p)
                    .map(|_| empty_leaf(&pool))
                    .collect::<Result<_, _>>()
                    .expect("the parent's fillers");
                let (p, _) =
                    inner_with_free(&pool, ps, &children, t, cost_s - 1, 0x11).expect("the parent");
                // The separator that moves up when the parent splits, by the
                // test's oracles: its cells, then the target's, split at card
                // A-2's balance.
                let (p_cells, _, _) = inner_cells(&pool, p).expect("the parent's cells");
                let mut list: Vec<(u64, Vec<u8>)> = p_cells.clone();
                list.push((t, s.clone()));
                let up: Vec<u8> = {
                    let costs: Vec<usize> = list.iter().map(|(_, sep)| inner_cost(sep)).collect();
                    list.get(inner_point(&costs))
                        .map(|(_, sep)| sep.clone())
                        .expect("the up separator")
                };
                let cost_up = inner_cost(&up);
                let r = if root_short {
                    // The root's fillers: each an inner page over two empty
                    // leaves, its own separator inside the bounds the root's
                    // separators give it (`sep_at(0x01, i − 1, ..)` up to
                    // `sep_at(0x01, i, ..)`), and every root separator below
                    // the parent's fillers (0x11 on), so below `up`.
                    let n_r = fillers_for(ps, cost_up - 1);
                    let lens =
                        separator_lengths(ps, cost_up - 1, n_r).expect("the root's separators");
                    let mut x: Vec<u64> = Vec::with_capacity(n_r);
                    for i in 0..n_r {
                        let own = if i == 0 {
                            vec![0x00, 0x01]
                        } else {
                            let mut own = sep_at(0x01, i - 1, *lens.get(i - 1).expect("a length"));
                            if let Some(last) = own.last_mut() {
                                *last = 0x01;
                            }
                            own
                        };
                        x.push(small_inner(&pool, own).expect("a filler of the root"));
                    }
                    inner_with_free(&pool, ps, &x, p, cost_up - 1, 0x01)
                        .expect("the root")
                        .0
                } else {
                    let x = small_inner(&pool, vec![0x01]).expect("a child of the root");
                    // The child's bound sits above the separator its own page
                    // holds ([0x01]) and below the parent's fillers (0x11 on).
                    build_inner_over(&pool, &[(x, vec![0x02])], p).expect("the root")
                };
                let before = pool.lpid_stats().expect("stats").next_lpid;
                let tree = BTree::at(&pool, r).with_hook(steer.hook());
                let out = tree.insert(&new.key, &new.value, 0);
                assert!(
                    matches!(out, Ok(Inserted::New)),
                    "(D) {named} root short {root_short} at {ps}: {:?}",
                    out.map_err(said)
                );
                let stats = tree.check().expect("(D) the tree checks");
                let plans = last_of_kind(&steer, "plan");
                let roots = events_of_kind(&steer, "root");
                let after = pool.lpid_stats().expect("stats").next_lpid;
                let got: BTreeMap<Vec<u8>, Vec<u8>> =
                    walk(&tree, 64).expect("(D) the walk").into_iter().collect();
                let oracle: BTreeMap<Vec<u8>, Vec<u8>> = at_split
                    .iter()
                    .map(|c| (c.key.clone(), c.value.clone()))
                    .collect();
                assert_eq!(got, oracle, "(D) the walk, {named}, at {ps}");
                assert_eq!(tree.root(), r, "(D) the root LPID, {named}, at {ps}");
                if root_short {
                    assert_eq!(stats.height, 4, "(D) the root splits, {named}, at {ps}");
                    assert_eq!(after, before + 4, "(D) four LPIDs, {named}, at {ps}");
                    assert_eq!(
                        plans,
                        Some(TreeEvent::PlanReady {
                            new_pages: 4,
                            root_split: true,
                            height: 3
                        }),
                        "(D) the plan, {named}, at {ps}"
                    );
                    assert_eq!(
                        roots,
                        vec![TreeEvent::RootSplit { height_after: 4 }],
                        "(D) the root split, {named}, at {ps}"
                    );
                } else {
                    assert_eq!(stats.height, 3, "(D) the root absorbs, {named}, at {ps}");
                    assert_eq!(after, before + 2, "(D) two LPIDs, {named}, at {ps}");
                    assert_eq!(
                        plans,
                        Some(TreeEvent::PlanReady {
                            new_pages: 2,
                            root_split: false,
                            height: 3
                        }),
                        "(D) the plan, {named}, at {ps}"
                    );
                    assert!(roots.is_empty(), "(D) no root split, {named}, at {ps}");
                }
                leak_check(&pool, &[tree]).expect("(D) no leak");
            }
        }
    }
}

/// A leaf root built to hold exactly `cells` at 4096 bytes, on a fresh
/// 34-frame store: the fixture of the directed split tests, which size their
/// cells to fill the leaf themselves. Answers the root's LPID.
fn directed_root(pool: &Pool<TreeFile>, cells: &[Cell]) -> Result<u64, StoreError> {
    let used: usize = cells.iter().map(|c| cell_cost(&c.key, &c.value)).sum();
    let free = usable(4096)
        .checked_sub(used)
        .ok_or_else(|| invalid("the cells overfill the leaf"))?;
    leaf_root_with_free(pool, 4096, free, cells, usize::MAX).map(|(root, _)| root)
}

/// What a root split left: the separator in the root and the two leaves'
/// cells.
struct SplitShape {
    /// The root's separator.
    sep: Vec<u8>,
    /// The left leaf's cells.
    left: LeafCells,
    /// The right leaf's cells.
    right: LeafCells,
}

/// Read a root split's shape through the pool.
fn split_shape(pool: &Pool<TreeFile>, root: u64) -> Result<SplitShape, StoreError> {
    let (cells, right_child, _) = inner_cells(pool, root)?;
    let (left_child, sep) = cells
        .first()
        .cloned()
        .ok_or_else(|| invalid("the root has one cell"))?;
    Ok(SplitShape {
        sep,
        left: leaf_cells(pool, left_child)?,
        right: leaf_cells(pool, right_child)?,
    })
}

/// The shortest separator (card A-4a-C, Work 6; §6.4 "the shortest byte string
/// `s` with `last(left) < s ≤ first(right)`", which "may include ts bytes";
/// P-SEPARATOR), on directed leaves where it is one byte, part of a ts suffix
/// or the whole right key. The split lands where the rule says and the
/// separator is the shortest by the test's oracle. Mutant SEP-NOT-SHORTEST.
#[test]
fn split_separator_shortest() {
    // One byte: the groups' user keys differ in their first byte.
    let (a, b) = (user_key(0x61, 323), user_key(0x62, 323));
    let one_byte: Vec<Cell> = vec![
        cell_of_cost(&a, 5, 1000).expect("a cell"),
        cell_of_cost(&a, 6, 500).expect("a cell"),
        cell_of_cost(&b, 5, 1000).expect("a cell"),
        cell_of_cost(&b, 6, 1000).expect("a cell"),
    ];
    // Part of a ts suffix: within a group the larger ts comes first (§7.2),
    // so `k/400, k/300, k/257, k/6` is the order and the new `k/5` is last;
    // the byte-balanced point, 3, falls between `k/257` (`!257` ends
    // `FE FE`) and `k/6` (`!6` ends `FF F9`), whose suffixes differ in their
    // seventh byte.
    let k = user_key(0x41, 323);
    let x = user_key(0x42, 323);
    let suffix: Vec<Cell> = vec![
        cell_of_cost(&k, 400, 600).expect("a cell"),
        cell_of_cost(&k, 300, 600).expect("a cell"),
        cell_of_cost(&k, 257, 1000).expect("a cell"),
        cell_of_cost(&k, 6, quarter(4096)).expect("a cell"),
    ];
    // The whole right key: the byte-balanced point, 3, falls between `k/6`
    // and `k/5`, whose suffixes differ in their last byte only; the new cell
    // is another group's, the largest.
    let whole: Vec<Cell> = vec![
        cell_of_cost(&k, 300, 600).expect("a cell"),
        cell_of_cost(&k, 257, 600).expect("a cell"),
        cell_of_cost(&k, 6, quarter(4096)).expect("a cell"),
        cell_of_cost(&k, 5, quarter(4096)).expect("a cell"),
    ];
    let cases: Vec<(&str, Vec<Cell>, Cell, Vec<u8>)> = vec![
        (
            "one byte",
            one_byte,
            cell_of_cost(&b, 7, 600).expect("the new cell"),
            vec![0x62],
        ),
        (
            "part of a ts suffix",
            suffix,
            cell_of_cost(&k, 5, 1000).expect("the new cell"),
            entry::entry_key(&k, 6)
                .get(..332)
                .expect("a prefix")
                .to_vec(),
        ),
        (
            "the whole right key",
            whole,
            cell_of_cost(&x, 5, 1000).expect("the new cell"),
            entry::entry_key(&k, 5),
        ),
    ];
    for (named, cells, new, want) in cases {
        let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
        let old_cost: usize = cells.iter().map(|c| cell_cost(&c.key, &c.value)).sum();
        assert!(
            usable(4096) - old_cost < cell_cost(&new.key, &new.value),
            "{named}: the new cell must not fit"
        );
        let root = directed_root(&pool, &cells).expect("the leaf root");
        let tree = BTree::at(&pool, root);
        let out = tree.insert(&new.key, &new.value, 0);
        assert!(
            matches!(out, Ok(Inserted::New)),
            "{named}: {:?}",
            out.map_err(said)
        );
        let shape = split_shape(&pool, root).expect("the split's shape");
        let mut sorted = cells.clone();
        sorted.push(new.clone());
        sorted.sort_by(|a, b| a.key.cmp(&b.key));
        let m = split_point(&sorted, 4096);
        assert_eq!(shape.left.len(), m, "{named}: the split point");
        assert_eq!(
            (
                shape.left.first().map(|(k, _)| k.clone()),
                shape.right.last().map(|(k, _)| k.clone())
            ),
            (
                sorted.first().map(|c| c.key.clone()),
                sorted.last().map(|c| c.key.clone())
            ),
            "{named}: every cell on one side"
        );
        assert_eq!(
            shape.sep,
            want,
            "{named}: the separator; got {:?} want {:?}",
            shape.sep.get(shape.sep.len().saturating_sub(9)..),
            want.get(want.len().saturating_sub(9)..)
        );
        let (last_left, first_right) = (
            shape
                .left
                .last()
                .map(|(k, _)| k.clone())
                .expect("a non-empty left"),
            shape
                .right
                .first()
                .map(|(k, _)| k.clone())
                .expect("a non-empty right"),
        );
        assert!(
            separates(&last_left, &shape.sep, &first_right),
            "{named}: the oracle"
        );
        assert_eq!(
            shape.sep,
            shortest(&last_left, &first_right),
            "{named}: the shortest"
        );
        tree.check().expect("the tree checks");
        leak_check(&pool, &[tree]).expect("no leak");
    }
    // The "ts suffix" case's separator includes ts bytes, and only ts bytes
    // past the user key: 323 + 2 bytes of escaped key and terminator, then 7
    // of the 8 suffix bytes (`!257` and `!6` differ in their seventh), and
    // it is not the whole key; the "whole right key" case's is.
    let k = user_key(0x41, 323);
    let s = entry::entry_key(&k, 6)
        .get(..332)
        .expect("a prefix")
        .to_vec();
    assert_eq!(s.len(), 323 + 2 + 7);
    assert_ne!(
        entry::entry_key(&k, 257).get(..332),
        entry::entry_key(&k, 6).get(..332)
    );
    assert_eq!(
        entry::entry_key(&k, 257).get(..331),
        entry::entry_key(&k, 6).get(..331)
    );
    assert_ne!(s, entry::entry_key(&k, 6));
    assert_eq!(
        entry::entry_key(&k, 6).get(..332),
        entry::entry_key(&k, 5).get(..332)
    );
}

/// The split-point preference (card A-4a-C, Work 6; §6.4 "Split-point
/// preference": a leaf split "should prefer a group boundary within the
/// middle third of the page"; Work 5.1's window and open point OP-C1): a
/// boundary inside the preference window is taken over the byte-balanced
/// point; one outside it is not; and one in the middle third that would leave
/// a half without room for a maximum cell is not. Mutant SPLIT-IGNORES-GROUPS.
#[test]
fn split_prefers_group_boundary() {
    let (a, b, c) = (user_key(0x41, 323), vec![0x42], user_key(0x43, 324));
    // Total 4130: the boundary at 2 has 2000 on its left, in the window; the
    // byte-balanced point is 3 (2050 against 2080).
    let inside: Vec<Cell> = vec![
        cell_of_cost(&a, 5, 1000).expect("a cell"),
        cell_of_cost(&a, 6, 1000).expect("a cell"),
        // Within B the larger ts comes first (§7.2), so the 50-byte cell
        // takes ts 7 to lead its group.
        cell_of_cost(&b, 7, 50).expect("a cell"),
        cell_of_cost(&b, 6, 690).expect("a cell"),
        cell_of_cost(&b, 5, 690).expect("a cell"),
    ];
    let outside: Vec<Cell> = vec![
        cell_of_cost(&a, 5, quarter(4096)).expect("a cell"),
        cell_of_cost(&a, 6, quarter(4096)).expect("a cell"),
        cell_of_cost(&a, 7, quarter(4096)).expect("a cell"),
        cell_of_cost(&b, 5, 300).expect("a cell"),
    ];
    let no_room: Vec<Cell> = vec![
        cell_of_cost(&a, 5, 912).expect("a cell"),
        cell_of_cost(&a, 6, 912).expect("a cell"),
        cell_of_cost(&b, 5, 740).expect("a cell"),
        cell_of_cost(&b, 6, 740).expect("a cell"),
        cell_of_cost(&b, 7, 740).expect("a cell"),
    ];
    let cases: Vec<(&str, Vec<Cell>, Cell, usize, usize)> = vec![
        // The boundary at 2 is in the window; the byte-balanced point is 3.
        (
            "inside",
            inside,
            cell_of_cost(&c, 5, 700).expect("the new cell"),
            2,
            3,
        ),
        // The boundary at 3 is past the middle third; the byte-balanced
        // point, 2, splits group A.
        (
            "outside",
            outside,
            cell_of_cost(&c, 5, 800).expect("the new cell"),
            2,
            3,
        ),
        // The boundary at 2 is in the middle third but its right half would
        // have no room for a maximum cell; the byte-balanced point, 3, is
        // taken.
        (
            "no room",
            no_room,
            cell_of_cost(&c, 5, quarter(4096)).expect("the new cell"),
            3,
            2,
        ),
    ];
    for (named, cells, new, want, other) in cases {
        let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
        let old_cost: usize = cells.iter().map(|c| cell_cost(&c.key, &c.value)).sum();
        assert!(
            usable(4096) - old_cost < cell_cost(&new.key, &new.value),
            "{named}: the new cell must not fit"
        );
        let root = directed_root(&pool, &cells).expect("the leaf root");
        let tree = BTree::at(&pool, root);
        let out = tree.insert(&new.key, &new.value, 0);
        assert!(
            matches!(out, Ok(Inserted::New)),
            "{named}: {:?}",
            out.map_err(said)
        );
        let shape = split_shape(&pool, root).expect("the split's shape");
        let mut sorted = cells.clone();
        sorted.push(new.clone());
        sorted.sort_by(|p, q| p.key.cmp(&q.key));
        let m = split_point(&sorted, 4096);
        assert_ne!(want, other, "{named}: the fixture distinguishes the rules");
        assert_eq!(m, want, "{named}: the oracle's point");
        assert_eq!(
            shape.left.len(),
            want,
            "{named}: the split point the build took"
        );
        let at = |i: usize| sorted.get(i).map(|cell| cell.key.as_slice());
        if named == "inside" {
            // The build split at the group boundary, not one cell into B.
            assert!(
                !same_group(at(1).expect("A2"), at(2).expect("B1")),
                "{named}: a boundary"
            );
        }
        let (last_left, first_right) = (
            shape
                .left
                .last()
                .map(|(k, _)| k.clone())
                .expect("a non-empty left"),
            shape
                .right
                .first()
                .map(|(k, _)| k.clone())
                .expect("a non-empty right"),
        );
        assert!(
            separates(&last_left, &shape.sep, &first_right),
            "{named}: the oracle"
        );
        tree.check().expect("the tree checks");
        leak_check(&pool, &[tree]).expect("no leak");
    }
}

/// The tree's size checks (A-2-F3; card A-4a-C, Work 6; §3.2, §7.2, §7.3),
/// at every page size at the encoded-entry bounds: `insert` takes an entry
/// key of exactly `K_MAX` bytes (a user key of `K_MAX − 10` non-zero bytes)
/// with a value of exactly `V_INLINE` bytes, and refuses, each on a fresh
/// store, an entry key of `K_MAX + 1` bytes and a value of `V_INLINE + 1`
/// bytes with `Invalid` naming the check, before the gate: no `GateAcquired`
/// and no `FirstMutation` fire, and the store is poisoned with XX000. Mutant
/// G4-TREE-KMAX-PLUS1.
#[test]
fn tree_size_checks_every_page_size() {
    for &ps in PS.iter() {
        let (k_max, v_inline) = (page::k_max(ps as usize), page::v_inline(ps as usize));
        // At the bounds: taken.
        {
            let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
            let tree = BTree::create(&pool).expect("a tree");
            let key = entry::entry_key(&user_key(0x41, k_max - 10), 5);
            let value = live(&vec![0x42; v_inline - 1]).expect("a value");
            assert_eq!(
                (key.len(), value.len()),
                (k_max, v_inline),
                "the bounds at {ps}"
            );
            let out = tree.insert(&key, &value, 0);
            assert!(
                matches!(out, Ok(Inserted::New)),
                "at the bounds at {ps}: {:?}",
                out.map_err(said)
            );
            assert_eq!(
                tree.get(&key).expect("the entry at {ps}"),
                Some(value),
                "the entry at {ps}"
            );
            // One byte past `V_INLINE`: taken, its data in a chain (§6.7).
            let key = entry::entry_key(&user_key(0x41, 8), 5);
            let data = vec![0x42; v_inline];
            let out = tree.insert(&key, &live(&data).expect("a value"), 0);
            assert!(matches!(out, Ok(Inserted::New)), "past V_INLINE at {ps}");
            let raw = tree.get(&key).expect("a read").expect("the entry");
            assert_eq!(raw.len(), 21, "tag 4, len, first LPID, check at {ps}");
            assert_eq!(tree.read_chain(&raw).expect("the chain"), data, "at {ps}");
            tree.check().expect("the tree checks");
            leak_check(&pool, &[tree]).expect("no leak");
        }
        let cases: Vec<(&str, Vec<u8>, Vec<u8>, &str)> = vec![(
            "the key",
            entry::entry_key(&user_key(0x41, k_max - 9), 5),
            live(&[0x42]).expect("a value"),
            "K_MAX",
        )];
        for (named, key, value, said_check) in cases {
            let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a fresh store");
            let steer = Steer::new();
            let tree = BTree::create_with_hook(&pool, steer.hook()).expect("a tree");
            let before = steer.log().len();
            let out = tree.insert(&key, &value, 0);
            let err = out.expect_err(named);
            let text = said(&err);
            assert!(
                matches!(err, StoreError::Invalid(_)),
                "{named} at {ps}: {text}"
            );
            assert!(text.contains(said_check), "{named} at {ps}: {text}");
            let later = steer.log()[before..].to_vec();
            assert!(
                later
                    .iter()
                    .all(|e| !matches!(e, TreeEvent::GateAcquired | TreeEvent::FirstMutation)),
                "{named} at {ps}: the gate was taken or a mutation fired: {later:?}"
            );
            assert_eq!(
                pool.poison().class(),
                Some(Sqlstate::InternalError),
                "{named} at {ps}: poisoned"
            );
        }
    }
}

/// Every refusal of `validate_entry` through `insert` (card A-4a-C, Work 6;
/// §7.1, §7.3; the write side's check): each returns `Invalid`, fires no
/// `FirstMutation`, and poisons the store, on a fresh store each. Mutant
/// VALIDATE-OFF.
#[test]
fn insert_validates_entries() {
    let k = user_key(0x41, 8);
    let cases: Vec<(&str, Vec<u8>, Vec<u8>)> = vec![
        (
            "a key past its terminator",
            vec![0x41, 0x00, 0x00, 0x01],
            live(&[1]).expect("a value"),
        ),
        (
            "a key with a lone zero",
            {
                let mut key = entry::entry_key(&[0x41, 0x00], 5);
                key.truncate(key.len() - 1);
                key
            },
            live(&[1]).expect("a value"),
        ),
        (
            "ts 0",
            entry::entry_key(&k, 0),
            live(&[1]).expect("a value"),
        ),
        ("an empty value", entry::entry_key(&k, 5), Vec::new()),
        ("a reserved tag", entry::entry_key(&k, 5), vec![9]),
        (
            "a tombstone with a body",
            entry::entry_key(&k, 5),
            vec![1, 1],
        ),
        (
            "a chain of the wrong length",
            entry::entry_key(&k, 5),
            vec![4; 15],
        ),
        (
            "an ordinary tag at the provisional suffix",
            entry::entry_key(&k, u64::MAX),
            live(&[1]).expect("a value"),
        ),
        (
            "a provisional tag at a commit ts",
            entry::entry_key(&k, 5),
            {
                let mut v = vec![6];
                v.extend([0u8; 21]);
                v
            },
        ),
        (
            "a provisional tombstone of the wrong length",
            entry::entry_key(&k, u64::MAX),
            vec![7; 20],
        ),
        ("a chain", entry::entry_key(&k, 5), vec![4; 17]),
        (
            "a chain with key_changed",
            entry::entry_key(&k, 5),
            vec![5; 17],
        ),
        (
            "a provisional chain",
            entry::entry_key(&k, u64::MAX),
            vec![8; 38],
        ),
    ];
    for (named, key, value) in cases {
        assert!(
            entry::validate_entry(&key, &value).is_err(),
            "{named}: the fixture is one validate_entry refuses"
        );
        let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a fresh store");
        let steer = Steer::new();
        let tree = BTree::create_with_hook(&pool, steer.hook()).expect("a tree");
        let before = steer.log().len();
        let out = tree.insert(&key, &value, 0);
        let err = out.expect_err(named);
        assert!(
            matches!(err, StoreError::Invalid(_)),
            "{named}: {}",
            said(&err)
        );
        let later = steer.log()[before..].to_vec();
        assert!(
            !later.iter().any(|e| matches!(e, TreeEvent::FirstMutation)),
            "{named}: a mutation fired: {later:?}"
        );
        assert_eq!(
            pool.poison().class(),
            Some(Sqlstate::InternalError),
            "{named}: poisoned"
        );
    }
}

/// Re-inserting an entry (card A-4a-C, Work 6; §9.1 I-ENTRY-UNIQUE; §9.2 item
/// 1): with its value it returns `Identical`, changes nothing and fires no
/// `FirstMutation`; with another value it returns `Corrupt` and the store is
/// poisoned, the mark made before the insert's first release: on a tree whose
/// root is a leaf, a pool hook records the poison's class at the first
/// `Unpinned` after the root's `Pinned`. Mutants DUP-OVERWRITES,
/// INSERT-ERR-NO-POISON, POISON-AFTER-RELEASE.
#[test]
fn insert_existing_key() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let steer = Steer::new();
    let tree = BTree::create_with_hook(&pool, steer.hook()).expect("a tree");
    let root = tree.root();
    let key = ek(7, 5);
    let value = live(&[1, 2, 3]).expect("a value");
    let other = live(&[9]).expect("another value");
    assert!(matches!(tree.insert(&key, &value, 0), Ok(Inserted::New)));
    let before = steer.log().len();
    assert!(
        matches!(tree.insert(&key, &value, 0), Ok(Inserted::Identical)),
        "an identical re-insert"
    );
    let later = steer.log()[before..].to_vec();
    assert!(
        !later.iter().any(|e| matches!(e, TreeEvent::FirstMutation)),
        "the re-insert fired a FirstMutation: {later:?}"
    );
    assert_eq!(
        tree.get(&key).expect("the entry"),
        Some(value.clone()),
        "the entry is as it was"
    );
    assert_eq!(
        tree.pages().expect("the pages"),
        vec![root],
        "the root is a leaf"
    );
    // The pool's hook records, at the first `Unpinned` after the root's
    // `Pinned`, the mark's class.
    let seen_pinned = Arc::new(AtomicBool::new(false));
    let record: Arc<Mutex<Option<Option<Sqlstate>>>> = Arc::new(Mutex::new(None));
    let poison: Arc<nucleus_store::poison::Poison> = Arc::clone(pool.poison());
    let seen = Arc::clone(&seen_pinned);
    let rec = Arc::clone(&record);
    pool.set_hook(Some(Arc::new(move |point, at, _frame| {
        if point == HookPoint::Pinned && at == lpid(root) {
            seen.store(true, Ordering::SeqCst);
        } else if point == HookPoint::Unpinned && seen.load(Ordering::SeqCst) {
            let mut record = lock(&rec);
            if record.is_none() {
                *record = Some(poison.class());
            }
        }
    })));
    let before = pool.broadcast_count();
    let err = tree.insert(&key, &other, 0).expect_err("a different value");
    assert!(matches!(err, StoreError::Corrupt(_)), "{err:?}");
    assert_eq!(
        *lock(&record),
        Some(Some(Sqlstate::DataCorrupted)),
        "the mark did not precede the first release"
    );
    assert!(
        pool.broadcast_count() > before,
        "the poison did not broadcast"
    );
    assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
    // Every later call returns it.
    let later = tree.get(&key).expect_err("get on a stopped store");
    assert!(
        matches!(later, StoreError::Stopped(Sqlstate::DataCorrupted)),
        "{later:?}"
    );
    let again = tree
        .insert(&key, &value, 0)
        .expect_err("insert on a stopped store");
    assert!(
        matches!(again, StoreError::Stopped(Sqlstate::DataCorrupted)),
        "{again:?}"
    );
}

/// A restart releases its latches before its gate (card A-4a-C's rework, R1;
/// S-STORE §5.6 "Acquisition": an operation "releases it after its last
/// latch"; `TreeEvent::GateReleased`: "The thread holds the gate and no
/// latch"): a leaf root with four maximum cells and three pads, so that
/// `next_lpid` 5 lies under MapLeaf 1; `evict_all`, then the root reloaded,
/// which leaves its own MapLeaf resident and MapLeaf 1 cold. The insert of a
/// fifth maximum cell splits the root, and its allocation restarts for
/// MapLeaf 1. A tree hook pins the root, holding nothing, at every
/// `GateReleased` and `probe`s it. Pass: one restart, `NeedMapLeaf(1)`, not
/// mutated; two probes, at the restart and at the end, and the root is free
/// at both: the path's latch went before the gate. The hook can name no gate
/// hold, so its pin says it holds nothing; the root is resident then, so the
/// pin takes neither path the gate's presence selects. Mutant
/// RESTART-GATE-BEFORE-PATH.
#[test]
fn restart_releases_its_latches_before_its_gate() {
    let pool = Arc::new(store(4096, 34, FANOUT, 1).expect("a store").1);
    let first = BTree::create(&pool).expect("a tree");
    let root = first.root();
    for cell in target_cells(4096).expect("the root's cells") {
        assert!(
            matches!(first.insert(&cell.key, &cell.value, 0), Ok(Inserted::New)),
            "a maximum cell into the root"
        );
    }
    assert_eq!(first.check().expect("checks").height, 1);
    // Three pads at LPIDs 2, 3 and 4: the last lies under MapLeaf 1, which
    // its allocation's restart made, and `next_lpid` 5 lies there too.
    for _ in 0..3 {
        drop(BTree::create(&pool).expect("a pad"));
    }
    let next = pool.lpid_stats().expect("stats").next_lpid;
    assert_eq!((next, next / FANOUT), (5, 1));
    evict_all(&pool).expect("everything evicted");
    drop(pin(&pool, lpid(root), &Hold::nothing()).expect("the root reloaded"));
    assert!(
        pool.frame_of(mapleaf(0)).expect("frame_of").is_some(),
        "the root's MapLeaf is resident"
    );
    assert!(
        pool.frame_of(mapleaf(1)).expect("frame_of").is_none(),
        "MapLeaf 1 is cold"
    );
    let steer = Steer::new();
    steer.restart_budget(4);
    let probes: Arc<Mutex<GateProbes>> = Arc::new(Mutex::new(Vec::new()));
    let inner = steer.hook();
    let rec = Arc::clone(&probes);
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        Arc::new(move |event: &TreeEvent| {
            if let TreeEvent::GateReleased { mutated } = event {
                let probed = pin(&pool, lpid(root), &Hold::nothing()).and_then(|p| probe(&p));
                lock(&rec).push((*mutated, probed.map_err(|e| format!("{e:?}"))));
            }
            inner(event);
        })
    };
    let tree = BTree::at(&pool, root).with_hook(hook);
    let new = target_new_cell(4096).expect("the new cell");
    let out = tree.insert(&new.key, &new.value, 0);
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert_eq!(
        lock(&probes).clone(),
        vec![(false, Ok(true)), (true, Ok(true))],
        "at a GateReleased the root is latched: the gate went before the path"
    );
    let causes: Vec<RestartCause> = steer
        .log()
        .into_iter()
        .filter_map(|e| match e {
            TreeEvent::Restart {
                cause,
                mutated: false,
            } => Some(cause),
            _ => None,
        })
        .collect();
    assert_eq!(
        causes,
        vec![RestartCause::NeedMapLeaf(1)],
        "one restart, for the allocation's MapLeaf"
    );
    assert!(!pool.poison().class().is_some(), "the store was poisoned");
    assert_eq!(tree.root(), root, "the root LPID is unchanged");
    assert_eq!(tree.check().expect("checks").height, 2);
    // The pads are allocated and unreachable: counted as such.
    let mut trees: Vec<BTree<'_, TreeFile>> = vec![tree];
    trees.extend([2u64, 3, 4].iter().map(|x| BTree::at(&pool, *x)));
    leak_check(&pool, &trees).expect("no leak");
}

/// The mark precedes the release of a child its header refuses (card
/// A-4a-C's rework, R2; §9.2 item 1: "The failing operation makes [the mark]
/// before it releases its first latch, the gate or a pin"; §6.2's safety
/// test, which reads the child's header): a root over leaves `a` and `b`;
/// `b`'s B+tree header carries a non-zero reserved field (bytes 26..28),
/// which `page::header` refuses, written through `rewrite`. An insert that
/// routes to `b` fails W4's safety test. A pool hook records the poison's
/// class at `b`'s first `Unpinned` after its `Pinned`. Pass: `Corrupt`; the
/// record is `Some(DataCorrupted)`: `b` stayed latched and pinned in the
/// operation's context until `fail_stop` had marked the store; the poison
/// broadcast; no `FirstMutation` fired; every later call answers `Stopped`.
/// Mutant W4-SAFE-ON-A-LOCAL.
#[test]
fn insert_marks_before_releasing_a_damaged_child() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let shape = over(vec![
        leaf(&[(1, 5)]).expect("leaf a"),
        leaf(&[(3, 5)]).expect("leaf b"),
    ])
    .expect("the root's shape");
    let root = build(&pool, &shape).expect("the tree");
    let (_, b, _) = inner_cells(&pool, root).expect("the root's cells");
    assert_eq!(
        leaf_cells(&pool, b).expect("b's cells").len(),
        1,
        "the root's right-most child is b"
    );
    rewrite(&pool, b, |g| {
        g.get_mut(26..28)
            .ok_or_else(|| invalid("the page's bytes 26..28"))?
            .copy_from_slice(&[0x01, 0x00]);
        Ok(())
    })
    .expect("b's header damaged");
    {
        let p = pin(&pool, lpid(b), &Hold::nothing()).expect("b pinned");
        let g = p.latch_shared().expect("b latched");
        assert!(
            page::header(&g).is_err(),
            "the damage is one page::header refuses"
        );
    }
    let steer = Steer::new();
    let seen_pinned = Arc::new(AtomicBool::new(false));
    let record: Arc<Mutex<Option<Option<Sqlstate>>>> = Arc::new(Mutex::new(None));
    let poison: Arc<nucleus_store::poison::Poison> = Arc::clone(pool.poison());
    let seen = Arc::clone(&seen_pinned);
    let rec = Arc::clone(&record);
    pool.set_hook(Some(Arc::new(move |point, at, _frame| {
        if point == HookPoint::Pinned && at == lpid(b) {
            seen.store(true, Ordering::SeqCst);
        } else if point == HookPoint::Unpinned && at == lpid(b) && seen.load(Ordering::SeqCst) {
            let mut record = lock(&rec);
            if record.is_none() {
                *record = Some(poison.class());
            }
        }
    })));
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let before = pool.broadcast_count();
    let err = tree
        .insert(&ek(4, 5), &live(&[1]).expect("a value"), 0)
        .expect_err("an insert that routes to b");
    assert!(matches!(err, StoreError::Corrupt(_)), "{err:?}");
    assert_eq!(
        *lock(&record),
        Some(Some(Sqlstate::DataCorrupted)),
        "the mark did not precede the child's release"
    );
    assert!(
        pool.broadcast_count() > before,
        "the poison did not broadcast"
    );
    assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
    let log = steer.log();
    assert!(
        !log.iter().any(|e| matches!(e, TreeEvent::FirstMutation)),
        "the failed insert mutated: {log:?}"
    );
    let later = tree.get(&ek(1, 5)).expect_err("get on a stopped store");
    assert!(
        matches!(later, StoreError::Stopped(Sqlstate::DataCorrupted)),
        "{later:?}"
    );
}

/// A mutation takes the gate's epoch (card A-4a-C, Work 6; L10; §5.6, §3.1):
/// a tree with three entries at epoch 1; S1's flip makes `e = 2`; an insert
/// that fits its leaf; the leaf's frame then has content epoch 2, read through
/// a shared latch on a pin the test takes after the insert. Nothing is
/// evicted after the flip (Limit 4). Mutant MUTATE-OLD-EPOCH.
#[test]
fn mutation_takes_current_epoch() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let tree = BTree::create(&pool).expect("a tree");
    for u in 1..=3u64 {
        let value = live(&[u8::try_from(u).unwrap_or(0)]).expect("a value");
        assert!(matches!(
            tree.insert(&ek(u, 5), &value, 0),
            Ok(Inserted::New)
        ));
    }
    let root = tree.root();
    {
        let p = pin(&pool, lpid(root), &Hold::nothing()).expect("the root pinned");
        let g = p.latch_shared().expect("the root latched");
        assert_eq!(g.content_epoch(), 1, "dirty at epoch 1");
        assert!(g.is_dirty());
    }
    assert_eq!(btree_support::s1_flip(&pool).expect("S1's flip"), 2);
    let value = live(&[4]).expect("a value");
    assert!(
        matches!(tree.insert(&ek(4, 5), &value, 0), Ok(Inserted::New)),
        "an insert that fits"
    );
    let p = pin(&pool, lpid(root), &Hold::nothing()).expect("the root pinned");
    let g = p.latch_shared().expect("the root latched");
    assert_eq!(g.content_epoch(), 2, "the mutation took the gate's epoch");
    assert!(g.is_dirty());
    drop(g);
    drop(p);
    assert_eq!(
        pool.stats().expect("stats").resident,
        2,
        "nothing was evicted after the flip"
    );
    tree.check().expect("the tree checks");
    leak_check(&pool, &[tree]).expect("no leak");
}

/// A split's creation waits for a load holding no map latch (card A-4a-C,
/// Work 6; card evidence for CREATE-WAIT-UNDER-MAPLEAF with a split's
/// creation; S-STORE §5.4 "The load": "the creation waits for that load to
/// end and looks again, holding no map latch"; §15.1's case (l), judged at
/// A-4a-E). A height-1 tree whose leaf root is full, so the next insert
/// splits it; the LPID `K` the split will take has its MapLeaf resident; T1,
/// a test-only pin (S3), runs `pin_page(Lpid(K), &Hold::nothing())`, paused at
/// `LoadPublished`; T3 runs the insert, whose L8 (1) finds `K` `Loading` and
/// waits; at T3's `LoadWaiting` report for `K` the controller pins
/// `MapLeaf(K / 4)`, records its `probe`, poisons the store if the probe was
/// `false` (so every wait ends and the test fails on its record), and
/// releases T1. Pass: the probe is `true`; T1's pin is `Unmapped`; the insert
/// returns `New`; one frame holds `K`, with T3's page.
#[test]
fn split_waits_for_load_unlatched() {
    // Three callers: T1, T3 and the controller.
    let (_file, pool) = store(4096, 128, FANOUT, 3).expect("a store");
    let first = BTree::create(&pool).expect("a tree");
    let root = first.root();
    // Fill the root: four maximum cells, so the fifth splits it.
    for i in 1..=4u8 {
        let cell = cell_of_cost(
            &user_key_ending(0x01, 0x01, i, page::k_max(4096) - 10),
            5,
            quarter(4096),
        )
        .expect("a maximum cell");
        assert!(matches!(
            first.insert(&cell.key, &cell.value, 0),
            Ok(Inserted::New)
        ));
    }
    assert_eq!(first.check().expect("checks").height, 1);
    let k = pool.lpid_stats().expect("stats").next_lpid;
    assert!(
        pool.frame_of(mapleaf(k / FANOUT))
            .expect("frame_of")
            .is_some(),
        "K's MapLeaf is resident"
    );
    let new = target_new_cell(4096).expect("the new cell");
    let pauser = Pauser::new();
    pool.set_hook(Some(pauser.hook()));
    pauser.pause_at(HookPoint::LoadPublished, lpid(k));
    pauser.report(HookPoint::LoadWaiting, lpid(k));
    let tree = first;
    let (arrived, seen, probed, t1_out, t3_out) = thread::scope(|s| {
        // T1, a test-only pin (S3), loads `K`, of which no page is mapped,
        // and is paused once its frame is published.
        let t1 = spawn(s, &pauser, "T1", || {
            pool.pin_page(lpid(k), &Hold::nothing())
                .map(|outcome| matches!(outcome, PinOutcome::Unmapped))
        });
        let arrived = pauser.next_event();
        // Then T3 runs the insert, which allocates K and K + 1.
        let t3 = spawn(s, &pauser, "T3", || tree.insert(&new.key, &new.value, 0));
        // T3's `LoadWaiting` for K: T1 is the loader and fires none.
        let seen = pauser.next_event();
        let probed: Option<Result<bool, String>> = match &seen {
            Event::Seen(point, at, _) if *point == HookPoint::LoadWaiting && *at == lpid(k) => {
                let out = pin(&pool, mapleaf(k / FANOUT), &Hold::nothing())
                    .and_then(|p| btree_support::probe(&p));
                Some(out.map_err(|e| format!("{e:?}")))
            }
            _ => None,
        };
        if probed == Some(Ok(false)) {
            // The creation holds the MapLeaf's latch while it waits: T1's
            // load needs that latch, so end every wait (§9.2) and let the
            // test fail on its record.
            let _ = pool.fail_stop(
                StoreError::Corrupt("S3: a stand-in gated operation".into()),
                (),
            );
        }
        pauser.release_all();
        let t1_out = t1.join();
        let t3_out = t3.join();
        (arrived, seen, probed, t1_out, t3_out)
    });
    assert!(
        matches!(arrived, Event::Arrived(point, at, _) if point == HookPoint::LoadPublished && at == lpid(k)),
        "T1 did not pause at K's LoadPublished: {arrived:?}"
    );
    assert!(
        matches!(seen, Event::Seen(point, at, _) if point == HookPoint::LoadWaiting && at == lpid(k)),
        "T3 did not report LoadWaiting for K: {seen:?}"
    );
    assert_eq!(
        probed,
        Some(Ok(true)),
        "the creation holds the MapLeaf's latch while it waits for the load"
    );
    assert!(
        t1_out.expect("T1 did not panic").expect("T1's pin"),
        "T1's pin is not Unmapped"
    );
    let out = t3_out.expect("T3 did not panic");
    assert!(
        matches!(out, Ok(Inserted::New)),
        "the insert: {:?}",
        out.map_err(said)
    );
    assert_eq!(tree.root(), root, "the root LPID is unchanged");
    assert_eq!(tree.check().expect("checks").height, 2);
    // One frame holds K, with T3's leaf page.
    let f = btree_support::frame_of(&pool, lpid(k)).expect("K's frame");
    let p = pin(&pool, lpid(k), &Hold::nothing()).expect("K pinned");
    assert_eq!(p.frame(), f);
    let g = p.latch_exclusive().expect("K latched");
    let header = page::read_header(&g).expect("K's header");
    drop(g);
    drop(p);
    assert_eq!(
        (header.kind, header.id),
        (page::Kind::Leaf, k),
        "the frame holds T3's leaf page"
    );
    let got: BTreeMap<Vec<u8>, Vec<u8>> = walk(&tree, 16).expect("the walk").into_iter().collect();
    assert_eq!(got.len(), 5);
    leak_check(&pool, &[tree]).expect("no leak");
}

/// A leaf that does not decode is damage at the prune's decision (card
/// A-4a-C's rework, for A-4a-F1 (a); L3, where `prune::marks` decodes every
/// cell of the leaf; §9.2: "another check that damaged data from the device
/// can fail"): a leaf root holding one cell whose entry key does not decode,
/// then one whose value does not (a reserved tag), beside prunable versions
/// and with `F0` bytes free, so that an insert of a cell of `F0 + G` bytes
/// reaches L3 and would prune and fit. Pass: `Corrupt`, the store poisoned
/// with XX001, no `FirstMutation` and nothing allocated. Mutants SP10 (the
/// key's decode passes through) and SP11 (the value's), under which the
/// insert prunes, fits and answers `New`.
#[test]
fn insert_refuses_a_leaf_that_does_not_decode() {
    let (f0, xk) = (100usize, user_key(0x02, 8));
    let cases: Vec<(&str, Cell)> = vec![
        (
            "a key past its terminator",
            Cell {
                key: vec![0x41, 0x00, 0x00, 0x01],
                value: live(&[1]).expect("a value"),
            },
        ),
        (
            "a value of a reserved tag",
            Cell {
                key: entry::entry_key(&[0x41], 5),
                value: vec![9],
            },
        ),
    ];
    for (named, damaged) in cases {
        assert!(
            entry::validate_entry(&damaged.key, &damaged.value).is_err(),
            "{named}: the fixture's cell is one the entry layout refuses"
        );
        let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
        let steer = Steer::new();
        let mut cells: Vec<Cell> = vec![damaged];
        let mut pruned = 0usize;
        for ts in [30u64, 20, 10] {
            let c = cell_of_cost(&xk, ts, 39).expect("a version of X");
            if ts != 30 {
                pruned += cell_cost(&c.key, &c.value);
            }
            cells.push(c);
        }
        let (root, _held) =
            leaf_root_with_free(&pool, 4096, f0, &cells, usize::MAX).expect("the leaf root");
        assert_eq!(leaf_free(&pool, root).expect("free"), f0);
        let before = pool.lpid_stats().expect("stats").next_lpid;
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        // The new cell does not fit, and fits once the two versions are gone.
        let new = new_cell(20, f0 + pruned).expect("the new cell");
        let err = tree
            .insert(&new.key, &new.value, 30)
            .expect_err(&format!("{named}: the leaf does not decode"));
        assert!(matches!(err, StoreError::Corrupt(_)), "{named}: {err:?}");
        assert_eq!(
            pool.poison().class(),
            Some(Sqlstate::DataCorrupted),
            "{named}: poisoned"
        );
        let log = steer.log();
        assert!(
            !log.iter().any(|e| matches!(e, TreeEvent::FirstMutation)),
            "{named}: the failed insert mutated: {log:?}"
        );
        assert_eq!(
            pool.lpid_stats().expect("stats").next_lpid,
            before,
            "{named}: nothing allocated"
        );
    }
}

/// The cells of a leaf page in a buffer of its own, each an entry key and
/// its value, in slot order.
fn buf_cells(buf: &[u8]) -> Result<LeafCells, StoreError> {
    let h = page::header(buf)?;
    let mut cells = Vec::with_capacity(h.nslots);
    for i in 0..h.nslots {
        let (k, v) = page::leaf_cell(buf, i)?;
        cells.push((k.to_vec(), v.to_vec()));
    }
    Ok(cells)
}

/// `page::leaf_split_at` at every point of a leaf (card A-4a-C's rework, for
/// A-4a-F1 (b); S-STORE §6.4's separator; a direct page test, placed here
/// because this card's Touch has no `tests/page_format.rs`, and unreachable
/// through the tree: a split runs only once the cells and the new one pass
/// `U`, and each costs at most `Q`, so no point the plan chooses is 1 or
/// `n − 1`): a 4096-byte leaf with four cells of different costs, each of
/// the five cells in turn the pending one, is split at every `m` from 0 to
/// `n`. Pass: `m` in `1..n` answers the shortest separator, by the test's
/// oracle, and each page holds exactly its cells; `m = 0` and `m = n` are
/// refused with `Invalid`, nothing written. Mutants SG30 (`m = n − 1`
/// refused) and SG31 (`m = 1` refused).
#[test]
fn leaf_split_at_every_point() -> Result<(), StoreError> {
    let ps = 4096usize;
    let mut cells: Vec<Cell> = Vec::new();
    for (i, vlen) in [300usize, 400, 500, 600, 200].into_iter().enumerate() {
        let byte = u8::try_from(i).map_err(|_| invalid("a key's first byte"))?;
        let key = entry::entry_key(&user_key(0x41 + byte, 8), 5);
        cells.push(Cell {
            key,
            value: live(&vec![0x5A; vlen])?,
        });
    }
    for pending_at in 0..cells.len() {
        let mut held = cells.clone();
        let pending = held.remove(pending_at);
        for m in 0..=held.len() {
            let mut left = vec![0u8; ps];
            page::init(&mut left, PageKind::Leaf)?;
            for c in &held {
                let pos = match page::leaf_find(&left, &c.key)? {
                    Ok(_) => return Err(invalid("a duplicate key in the fixture")),
                    Err(p) => p,
                };
                if !page::leaf_insert(&mut left, pos, &c.key, &c.value)? {
                    return Err(invalid("the fixture's leaf does not fit its page"));
                }
            }
            let mut all = held.clone();
            let pos = match page::leaf_find(&left, &pending.key)? {
                Ok(_) => return Err(invalid("the pending cell is already there")),
                Err(p) => p,
            };
            all.insert(pos, pending.clone());
            let mut right = vec![0u8; ps];
            let (before_left, before_right) = (left.clone(), right.clone());
            let out = page::leaf_split_at(&mut left, &mut right, (&pending.key, &pending.value), m);
            let n = all.len();
            if m == 0 || m == n {
                assert!(
                    matches!(out, Err(StoreError::Invalid(_))),
                    "the pending cell at {pending_at}, m = {m} of {n}: {out:?}"
                );
                assert_eq!(left, before_left, "m = {m}: the left page was written");
                assert_eq!(right, before_right, "m = {m}: the right page was written");
                continue;
            }
            let sep = out.map_err(|e| invalid(&format!("m = {m} of {n}: {e:?}")))?;
            let (last_left, first_right) = (
                all.get(m - 1)
                    .ok_or_else(|| invalid("left's last"))?
                    .key
                    .clone(),
                all.get(m)
                    .ok_or_else(|| invalid("right's first"))?
                    .key
                    .clone(),
            );
            assert!(
                separates(&last_left, &sep, &first_right),
                "m = {m}: the oracle"
            );
            assert_eq!(
                sep,
                shortest(&last_left, &first_right),
                "m = {m}: the shortest"
            );
            let pairs = |from: usize, to: usize| -> LeafCells {
                all[from..to]
                    .iter()
                    .map(|c| (c.key.clone(), c.value.clone()))
                    .collect()
            };
            assert_eq!(buf_cells(&left)?, pairs(0, m), "m = {m}: the left page");
            assert_eq!(buf_cells(&right)?, pairs(m, n), "m = {m}: the right page");
            page::header(&left)?;
            page::header(&right)?;
        }
    }
    Ok(())
}

/// `page::compact` refuses one byte of overlap (card A-4a-C's rework, for
/// A-4a-F1 (d); a direct page test, as `leaf_split_at_every_point` is): a
/// leaf page written by hand whose two cells lie inside the cell area, the
/// second within the first, and whose lengths sum to the area's 100 bytes
/// plus one. Pass: `Corrupt`, and the page byte-for-byte unchanged. With
/// the second cell one byte shorter, so that the sum is the area exactly,
/// the page compacts: the refusal sits on the one byte. Mutant SG68 (one
/// byte of overlap admitted).
#[test]
fn compact_refuses_one_byte_of_overlap() -> Result<(), StoreError> {
    let ps = 4096usize;
    // (the second cell's length, whether `compact` admits the page).
    for (len, admits) in [(11usize, false), (10, true)] {
        let mut buf = vec![0u8; ps];
        page::init(&mut buf, PageKind::Leaf).expect("a page");
        let field = |buf: &mut [u8], at: usize, bytes: &[u8]| {
            buf.get_mut(at..at + bytes.len())
                .expect("the page's field")
                .copy_from_slice(bytes);
        };
        // The B+tree header (§3.1's layout, little-endian): `nslots` 2 at
        // 24, `free_start` 44 + 2 × 4 at 28, `free_end` `ps − 100` at 32.
        field(&mut buf, 24, &2u16.to_le_bytes());
        field(
            &mut buf,
            28,
            &((page::HEADER + 2 * page::SLOT) as u32).to_le_bytes(),
        );
        field(&mut buf, 32, &((ps - 100) as u32).to_le_bytes());
        // The slots, from 44: the first cell is the cell area's first 90
        // bytes; the second lies inside it: `len` bytes from 11 before the
        // page's end.
        field(&mut buf, 44, &((ps - 90) as u16).to_le_bytes());
        field(&mut buf, 46, &90u16.to_le_bytes());
        field(&mut buf, 48, &((ps - 11) as u16).to_le_bytes());
        field(
            &mut buf,
            50,
            &(u16::try_from(len).unwrap_or(0)).to_le_bytes(),
        );
        // Both cells are inside the cell area, as `page::slot` requires.
        assert_eq!(
            page::slot(&buf, 0)?,
            (ps - 90, 90),
            "len {len}: the first cell"
        );
        assert_eq!(
            page::slot(&buf, 1)?,
            (ps - 11, len),
            "len {len}: the second cell"
        );
        let before = buf.clone();
        let out = page::compact(&mut buf);
        if admits {
            assert!(
                out.is_ok(),
                "len {len}: a page whose cells fill the area compacts: {out:?}"
            );
            assert_eq!(
                page::header(&buf)
                    .expect("the compacted page's header")
                    .free_end,
                ps - 100,
                "len {len}: the compacted page's cell area"
            );
        } else {
            assert!(
                matches!(out, Err(StoreError::Corrupt(_))),
                "len {len}: one byte of overlap: {out:?}"
            );
            assert_eq!(buf, before, "len {len}: a refused page is not written");
        }
    }
    Ok(())
}

/// The writer refuses a cell that names LPID 0, marking before its first
/// release (card A-4a-C's rework, the optional A-4a-C-F2 (d); §1: LPID 0 is
/// null; §9.2: the failing operation "makes [the mark] before it releases its
/// first latch, the gate or a pin"; W4, on a guard the context holds since
/// R2): a root whose cell names LPID 0. An insert routing to that cell
/// answers `Corrupt`. A pool hook records the poison's class at the root's
/// first `Unpinned` after its `Pinned`: `Some(DataCorrupted)`. Mutant (the
/// gate's sweep): W4-LPID0-ACCEPTED (G31), under which the descent goes on
/// to pin LPID 0 and the pool's own `Invalid` ends the insert, XX000.
#[test]
fn insert_refuses_a_cell_naming_lpid_zero() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let b = build(
        &pool,
        &leaf_shape(&[Cell {
            key: ek(3, 5),
            value: live(&[3]).expect("a value"),
        }]),
    )
    .expect("leaf b");
    let root = build_inner_over(&pool, &[(0, ek(3, 5))], b).expect("the root");
    let steer = Steer::new();
    let seen_pinned = Arc::new(AtomicBool::new(false));
    let record: Arc<Mutex<Option<Option<Sqlstate>>>> = Arc::new(Mutex::new(None));
    let poison: Arc<nucleus_store::poison::Poison> = Arc::clone(pool.poison());
    let seen = Arc::clone(&seen_pinned);
    let rec = Arc::clone(&record);
    pool.set_hook(Some(Arc::new(move |point, at, _frame| {
        if point == HookPoint::Pinned && at == lpid(root) {
            seen.store(true, Ordering::SeqCst);
        } else if point == HookPoint::Unpinned && at == lpid(root) && seen.load(Ordering::SeqCst) {
            let mut record = lock(&rec);
            if record.is_none() {
                *record = Some(poison.class());
            }
        }
    })));
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let err = tree
        .insert(&ek(2, 5), &live(&[2]).expect("a value"), 0)
        .expect_err("an insert that routes to LPID 0");
    assert!(matches!(err, StoreError::Corrupt(_)), "{err:?}");
    assert_eq!(
        *lock(&record),
        Some(Some(Sqlstate::DataCorrupted)),
        "the mark did not precede the root's release"
    );
    assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
    assert!(
        !steer
            .log()
            .iter()
            .any(|e| matches!(e, TreeEvent::FirstMutation)),
        "the failed insert mutated"
    );
    let later = tree.get(&ek(3, 5)).expect_err("get on a stopped store");
    assert!(
        matches!(later, StoreError::Stopped(Sqlstate::DataCorrupted)),
        "{later:?}"
    );
}

/// The writer refuses a cold child that no map entry holds (card A-4a-C's
/// rework, the optional A-4a-C-F2 (d); §5.4 "What a pin finds": "a pin that
/// finds a referenced LPID unmapped has found damage (XX001, §9.2)";
/// §5.6 "Restart"): a root whose cell names an LPID that was never
/// allocated. W4 finds the child not resident and restarts for it, as for
/// any cold page; the restart's pin, made holding nothing, finds it
/// unmapped. Pass: one restart, `ColdPage`, not mutated; `Corrupt`; the
/// store poisoned with XX001. Mutant (the gate's sweep):
/// COLD-UNMAPPED-NOT-DAMAGE (G30), which answers XX000.
#[test]
fn insert_refuses_an_unmapped_cold_child() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).expect("a store");
    let unmapped = 50u64;
    let b = build(
        &pool,
        &leaf_shape(&[Cell {
            key: ek(3, 5),
            value: live(&[3]).expect("a value"),
        }]),
    )
    .expect("leaf b");
    let root = build_inner_over(&pool, &[(unmapped, ek(3, 5))], b).expect("the root");
    assert!(
        pool.frame_of(lpid(unmapped)).expect("frame_of").is_none(),
        "the named LPID is not resident"
    );
    let steer = Steer::new();
    steer.restart_budget(4);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let err = tree
        .insert(&ek(2, 5), &live(&[2]).expect("a value"), 0)
        .expect_err("an insert that routes to an unmapped LPID");
    assert!(matches!(err, StoreError::Corrupt(_)), "{err:?}");
    let restarts: Vec<(RestartCause, bool)> = steer
        .log()
        .into_iter()
        .filter_map(|e| match e {
            TreeEvent::Restart { cause, mutated } => Some((cause, mutated)),
            _ => None,
        })
        .collect();
    assert_eq!(
        restarts,
        vec![(RestartCause::ColdPage(lpid(unmapped)), false)],
        "one restart, for the child the root names"
    );
    assert_eq!(pool.poison().class(), Some(Sqlstate::DataCorrupted));
    let later = tree.get(&ek(3, 5)).expect_err("get on a stopped store");
    assert!(
        matches!(later, StoreError::Stopped(Sqlstate::DataCorrupted)),
        "{later:?}"
    );
}
