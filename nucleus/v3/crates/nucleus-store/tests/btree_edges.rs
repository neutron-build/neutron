//! The split's edges on `btree` (card A-4a-E, Work 3; A-4a-C-F3's remainder
//! (b), (c) and (d); card A-4a-C's Work 5.1; S-STORE §6.4's "Split-point
//! preference" and "Atomicity", §6.2's cascade): the split point at each of
//! Work 5.1's pinned edges, a cascade through two non-root levels, and a
//! parent with a hole that absorbs only through `inner_rebuild`.
//!
//! Each test runs at every page size of `meta::PAGE_SIZES` where its case's
//! constraints have a solution, found by the test's own solver, and asserts
//! that 4096 has one for every case. `split_point_edges`'s solver walks the
//! cells' value lengths; the other two walk their separators' lengths. Each
//! store is at fanout 4, with `w` 0, and its fixtures are made by `build`,
//! `Shape::inner` with explicit separators, and `rewrite`. A `Steer` logs the
//! tree's events with a restart budget of 6. No thread runs.
//!
//! The oracles are the tests' own: the split point is computed from the
//! rule's words over the cells' costs as the page layout gives them (§3.1: a
//! slot, the cell's `klen`/`vlen` header, the key and the value), the window
//! from `page::usable` and `page::max_leaf_cost`, §6.4's separator ("the
//! shortest byte string `s` with `last(left) < s ≤ first(right)`") from the
//! two keys, and card A-2's balance over an inner page's cells. None calls
//! `plan.rs` or `prune::marks`.
//!
//! Mutants (the A-4a-C gate's sweep): G12 LEAF-POINT-BALANCED-LE, G13
//! GROUP-NEAREST-LE, G14 WINDOW-LO-OPEN, G15 WINDOW-HI-OPEN, G16
//! WINDOW-ROOM-LEFT-OFF, G18 THIRD-LO-FLOOR and G19 THIRD-HI-CEIL
//! (`split_point_edges`, each at the case that names it); the A-4a-E gate's
//! OWN6 WINDOW-FIRST-NOT-NEAREST (`split_point_edges`, NEAREST; card
//! A-4a-E-F1); G59 TAKEN-NOT-ADVANCED and G60 CASCADE-PROPAGATES-LEAF-SEP
//! (`split_cascades_two_nonroot_levels`); G01 RAW-FREE-ABSORB
//! (`split_absorbs_into_a_parent_with_a_hole`).

mod btree_support;

use btree_support::{
    FANOUT, Shape, Steer, TreeFile, build, build_inner_over, invalid, leak_check, pin, said, store,
    walk,
};
use nucleus_store::PageId;
use nucleus_store::StoreError;
use nucleus_store::btree::{BTree, Inserted, TreeEvent};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::entry;
use nucleus_store::meta;
use nucleus_store::page;

/// The key of an LPID.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// A fixture's leaf cell: an entry key and its entry value.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Cell {
    /// The entry key.
    key: Vec<u8>,
    /// The entry value.
    value: Vec<u8>,
}

/// The cell as `btree_support::build` takes it.
fn shape_cell(c: &Cell) -> btree_support::Cell {
    btree_support::Cell {
        key: c.key.clone(),
        value: c.value.clone(),
    }
}

/// A fixture's `(child, separator)` cell of an inner page.
type InnerCell = (u64, Vec<u8>);

/// The cells of a leaf as a test reads them, each an entry key and its value.
type LeafCells = Vec<(Vec<u8>, Vec<u8>)>;

/// The cost of a leaf cell: a 4-byte slot, the 6-byte `klen`/`vlen` header,
/// the key and the value (§3.1's layout).
fn cell_cost(c: &Cell) -> usize {
    4 + 6 + c.key.len() + c.value.len()
}

/// The cost of an inner cell: a 4-byte slot, the 10-byte `klen`/child header
/// and the separator.
fn inner_cost(sep: &[u8]) -> usize {
    4 + 10 + sep.len()
}

/// A page's numbers, as §3.1 and §3.2 give them and not asked of the plan:
/// the page size, `U`, the cost `Q` of one maximum leaf cell, `K_MAX` and
/// `V_INLINE`.
struct Numbers {
    /// The page size.
    ps: u32,
    /// `U`, the usable bytes (§1).
    u: usize,
    /// The cost of one maximum leaf cell, its slot included.
    q: usize,
    /// `K_MAX`, the largest entry key.
    k_max: usize,
    /// `V_INLINE`, the largest entry value.
    v_inline: usize,
}

/// A page size as a byte count.
fn size(ps: u32) -> usize {
    usize::try_from(ps).unwrap_or(0)
}

/// The numbers of a page of `ps` bytes.
fn numbers(ps: u32) -> Numbers {
    let size = size(ps);
    Numbers {
        ps,
        u: page::usable(size),
        q: page::max_leaf_cost(size),
        k_max: page::k_max(size),
        v_inline: page::v_inline(size),
    }
}

/// A user key of `len` bytes, each `byte`: no zero bytes, so its entry key
/// is `len + 10` bytes (§7.2).
fn user_key(byte: u8, len: usize) -> Vec<u8> {
    vec![byte; len]
}

/// A cell of the entry `(user_key, ts)` whose live value fills it to `cost`
/// bytes: `cost − 10` split between the key the entry layout gives and the
/// value (the tag byte, then `0x5A` bytes).
fn cell_of_cost(user_key: &[u8], ts: u64, cost: usize) -> Result<Cell, StoreError> {
    let key = entry::entry_key(user_key, ts);
    let vlen = cost
        .checked_sub(10)
        .and_then(|c| c.checked_sub(key.len()))
        .ok_or_else(|| invalid("a cell's cost is below its key's"))?;
    if vlen == 0 {
        return Err(invalid("a cell's value would have no tag byte"));
    }
    let value = btree_support::live(&vec![0x5A; vlen - 1])?;
    Ok(Cell { key, value })
}

/// The test's oracle for §6.4's separator of `a < b`: the bytes the two
/// share, then `b`'s next byte.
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

/// The test's oracle for card A-2's inner split point over `costs`: the
/// index `s` in `1..=n − 2` minimising `|left − right|` with `left =
/// sum(..s)` and `right = sum(s + 1..)`, the first on a tie; the separator
/// that moves up is `cells[s]`'s.
fn inner_point(costs: &[usize]) -> Option<usize> {
    let n = costs.len();
    if n < 3 {
        return None;
    }
    let total: usize = costs.iter().sum();
    let mut best = 1usize;
    let mut best_diff = usize::MAX;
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
    Some(best)
}

/// The test's oracle for Work 5.1's split point (card A-4a-C, Work 5, step 1;
/// §6.4 "Split-point preference": a leaf split "should prefer a group
/// boundary within the middle third of the page"; P-SPLIT; open point OP-C1),
/// over a leaf's cells with the new one in key order at a page of `ps` bytes:
/// the byte-balanced point (least `|left − right|` of the costs, ties to the
/// left), unless a group boundary lies in the preference window, in which
/// case the boundary nearest the byte midpoint, ties to the left. The window
/// holds the split points whose left share of the total cost `T` lies in
/// `[⌈T/3⌉, ⌊2T/3⌋]` and that leave each half room for one more maximum
/// leaf cell. Each tie rule is read twice, to its left and to its right, so
/// that a case can state which side decides it.
#[derive(Debug)]
struct Oracle {
    /// `T`: the cost of every cell, the new one included.
    total: usize,
    /// `left(m)`, the cost of the first `m` cells, for each `m`.
    left: Vec<usize>,
    /// `⌈T/3⌉` and `⌊2T/3⌋`: the window's bounds on the left share.
    third_lo: usize,
    third_hi: usize,
    /// The byte-balanced point, ties to the left.
    balanced: usize,
    /// The byte-balanced point with ties to the right.
    balanced_right: usize,
    /// Every group boundary, and those of them in the window, each with its
    /// distance `|2·left − T|` from the byte midpoint.
    bounds: Vec<usize>,
    in_window: Vec<(usize, usize)>,
    /// The split point: the in-window boundary nearest the byte midpoint,
    /// ties to the left, else the byte-balanced point.
    chosen: usize,
    /// The split point with ties to the right.
    chosen_right: usize,
}

/// Read the oracle over `cells`, the leaf's cells with the new one in key
/// order.
fn oracle(cells: &[Cell], ps: u32) -> Result<Oracle, StoreError> {
    let n = cells.len();
    if n < 2 {
        return Err(invalid("a leaf split needs two cells or more"));
    }
    let u = page::usable(size(ps));
    let room = page::max_leaf_cost(size(ps));
    let mut left: Vec<usize> = Vec::with_capacity(n + 1);
    left.push(0);
    for c in cells {
        let prefix = left.last().copied().ok_or_else(|| invalid("no prefix"))?;
        left.push(prefix + cell_cost(c));
    }
    let at = |m: usize| {
        left.get(m)
            .copied()
            .ok_or_else(|| invalid("a point past the cells"))
    };
    let total = at(n)?;
    let diff = |m: usize| -> Result<usize, StoreError> { Ok(at(m)?.abs_diff(total - at(m)?)) };
    let dist =
        |m: usize| -> Result<usize, StoreError> { Ok(at(m)?.saturating_mul(2).abs_diff(total)) };
    let mut balanced = 1usize;
    let mut best = usize::MAX;
    for m in 1..n {
        let d = diff(m)?;
        if d < best {
            best = d;
            balanced = m;
        }
    }
    let mut balanced_right = balanced;
    for m in 1..n {
        if diff(m)? == best {
            balanced_right = m;
        }
    }
    let third_lo = total.div_ceil(3);
    let third_hi = total.saturating_mul(2) / 3;
    let mut bounds: Vec<usize> = Vec::new();
    let mut in_window: Vec<(usize, usize)> = Vec::new();
    for m in 1..n {
        let before = cells.get(m - 1).ok_or_else(|| invalid("a cell"))?;
        let after = cells.get(m).ok_or_else(|| invalid("a cell"))?;
        if same_group(&before.key, &after.key) {
            continue;
        }
        bounds.push(m);
        let l = at(m)?;
        let r = total - l;
        if third_lo <= l
            && l <= third_hi
            && l.saturating_add(room) <= u
            && r.saturating_add(room) <= u
        {
            in_window.push((m, dist(m)?));
        }
    }
    let pick = |tight: bool| -> Result<usize, StoreError> {
        let mut chosen = balanced;
        let mut nearest = usize::MAX;
        for &(m, d) in &in_window {
            if (d < nearest) || (tight && d == nearest) {
                nearest = d;
                chosen = m;
            }
        }
        Ok(chosen)
    };
    let chosen = pick(false)?;
    let chosen_right = pick(true)?;
    Ok(Oracle {
        total,
        left,
        third_lo,
        third_hi,
        balanced,
        balanced_right,
        bounds,
        in_window,
        chosen,
        chosen_right,
    })
}

impl Oracle {
    /// The left share at point `m`: the cost of the first `m` cells.
    fn left_at(&self, m: usize) -> Result<usize, StoreError> {
        self.left
            .get(m)
            .copied()
            .ok_or_else(|| invalid("a point past the cells"))
    }

    /// The one group boundary of a leaf with exactly two groups.
    fn only_bound(&self) -> Result<usize, StoreError> {
        match self.bounds.as_slice() {
            [b] => Ok(*b),
            _ => Err(invalid("the leaf has not exactly one group boundary")),
        }
    }
}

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
/// through the pool under a shared latch.
fn inner_cells(pool: &Pool<TreeFile>, x: u64) -> Result<(Vec<InnerCell>, u64), StoreError> {
    let p = pin(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let h = page::header(&g)?;
    let mut cells = Vec::with_capacity(h.nslots);
    for i in 0..h.nslots {
        let (c, s) = page::inner_cell(&g, i)?;
        cells.push((c.0, s.to_vec()));
    }
    Ok((cells, page::right_child(&g)?.0))
}

/// An inner page's free bytes, read through the pool.
fn inner_free(pool: &Pool<TreeFile>, x: u64) -> Result<usize, StoreError> {
    let p = pin(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    page::free_bytes(&g)
}

/// A leaf root built to hold exactly `cells`, which fill it past what the
/// new cell costs: `build` refuses cells that do not fit, and the test
/// asserts the free space before the insert.
fn leaf_root(pool: &Pool<TreeFile>, cells: &[Cell]) -> Result<u64, StoreError> {
    build(pool, &Shape::leaf(cells.iter().map(shape_cell).collect()))
}

/// The cells of a leaf root and its new cell as `(key, value)` pairs, the
/// walk's oracle.
fn pairs(cells: &[Cell]) -> LeafCells {
    cells
        .iter()
        .map(|c| (c.key.clone(), c.value.clone()))
        .collect()
}

/// The events of one kind a `Steer` logged.
fn plans(steer: &Steer) -> Vec<TreeEvent> {
    steer
        .log()
        .into_iter()
        .filter(|e| matches!(e, TreeEvent::PlanReady { .. }))
        .collect()
}

/// The plan of an insert, which fires `PlanReady` once per attempt: every
/// one must be the same (a restart is made before the plan's reservation, and
/// nothing it plans by has changed), and the last is answered.
fn one_plan(steer: &Steer) -> Option<TreeEvent> {
    let all = plans(steer);
    let last = all.last()?.clone();
    assert!(
        all.iter().all(|e| *e == last),
        "the PlanReady events differ across attempts: {all:?}"
    );
    Some(last)
}

/// The `Allocated` events a `Steer` logged.
fn allocations(steer: &Steer) -> Vec<TreeEvent> {
    steer
        .log()
        .into_iter()
        .filter(|e| matches!(e, TreeEvent::Allocated { .. }))
        .collect()
}

/// The restarts a `Steer` logged, each with its flag.
fn restarts(steer: &Steer) -> Vec<TreeEvent> {
    steer
        .log()
        .into_iter()
        .filter(|e| matches!(e, TreeEvent::Restart { .. }))
        .collect()
}

/// An empty leaf.
fn empty_leaf(pool: &Pool<TreeFile>) -> Result<u64, StoreError> {
    build(pool, &Shape::leaf(Vec::new()))
}

/// An inner page over two empty leaves, its one cell's separator `own`: the
/// smallest child a fixture can put at a depth above the leaves.
fn small_inner(pool: &Pool<TreeFile>, own: Vec<u8>) -> Result<u64, StoreError> {
    let a = empty_leaf(pool)?;
    let b = empty_leaf(pool)?;
    build_inner_over(pool, &[(a, own)], b)
}

/// One of Work 5.1's pinned edges (A-4a-C-F3 (b)): the side each rule's tie,
/// bound or room term decides; `Nearest` (card A-4a-E-F1) pins which of two
/// boundaries in the window the rule takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Edge {
    /// The byte-balanced point's tie to the left (G12): one group, two
    /// adjacent points tied for the least difference.
    BalTie,
    /// The boundary's tie to the left (G13): two boundaries in the window
    /// equidistant from `T/2`.
    GroupTie,
    /// The window's lower bound closed (G14): one boundary whose left share
    /// is exactly `⌈T/3⌉`, with room both sides.
    WinLo,
    /// The window's upper bound closed (G15): one boundary at exactly
    /// `⌊2T/3⌋`, with room.
    WinHi,
    /// `⌈T/3⌉` rounded up (G18): `T mod 3 ≠ 0`, one boundary at `⌊T/3⌋`,
    /// outside the window though it has room both sides.
    ThirdLo,
    /// `⌊2T/3⌋` rounded down (G19): `2T mod 3 ≠ 0`, one boundary at
    /// `⌈2T/3⌉`, outside the window though it has room both sides.
    ThirdHi,
    /// The left half's room (G16): one boundary in the middle third whose
    /// left share `l` has `l + max_leaf_cost > U`, the right half with room.
    LeftRoom,
    /// The boundary nearest the byte midpoint (the A-4a-E gate's OWN6): two
    /// boundaries in the window at different distances from `T/2`, the
    /// farther one first, and the byte-balanced point at neither.
    Nearest,
}

/// The eight edges, in order.
const EDGES: [Edge; 8] = [
    Edge::BalTie,
    Edge::GroupTie,
    Edge::WinLo,
    Edge::WinHi,
    Edge::ThirdLo,
    Edge::ThirdHi,
    Edge::LeftRoom,
    Edge::Nearest,
];

impl Edge {
    /// Its name, for a fixture's messages.
    fn named(self) -> &'static str {
        match self {
            Edge::BalTie => "BAL-TIE",
            Edge::GroupTie => "GROUP-TIE",
            Edge::WinLo => "WIN-LO",
            Edge::WinHi => "WIN-HI",
            Edge::ThirdLo => "THIRD-LO",
            Edge::ThirdHi => "THIRD-HI",
            Edge::LeftRoom => "LEFT-ROOM",
            Edge::Nearest => "NEAREST",
        }
    }

    /// Whether the oracle's reading of `cells` is this case: the rule this
    /// case pins decides the point, the byte-balanced point differs from the
    /// boundary under test, and the reading the mutant's rule gives is
    /// another point.
    fn holds(self, o: &Oracle, n: &Numbers) -> Result<bool, StoreError> {
        Ok(match self {
            Edge::BalTie => {
                o.in_window.is_empty()
                    && o.balanced_right == o.balanced + 1
                    && o.chosen == o.balanced
            }
            Edge::GroupTie => match o.in_window.as_slice() {
                [(first, d_first), (second, d_second)] => {
                    d_first == d_second
                        && o.chosen == *first
                        && o.chosen_right == *second
                        && o.balanced != *first
                }
                _ => false,
            },
            Edge::Nearest => match o.in_window.as_slice() {
                [(far, d_far), (near, d_near)] => {
                    d_far > d_near
                        && o.chosen == *near
                        && o.chosen_right == *near
                        && o.balanced != *far
                        && o.balanced != *near
                }
                _ => false,
            },
            Edge::WinLo | Edge::WinHi | Edge::ThirdLo | Edge::ThirdHi | Edge::LeftRoom => {
                let b = o.only_bound()?;
                let l = o.left_at(b)?;
                let r = o.total - l;
                let room_both = l.saturating_add(n.q) <= n.u && r.saturating_add(n.q) <= n.u;
                match self {
                    Edge::WinLo => {
                        o.in_window.len() == 1
                            && l == o.third_lo
                            && o.chosen == b
                            && o.balanced != b
                    }
                    Edge::WinHi => {
                        o.in_window.len() == 1
                            && l == o.third_hi
                            && o.chosen == b
                            && o.balanced != b
                    }
                    Edge::ThirdLo => {
                        !o.total.is_multiple_of(3)
                            && l == o.total / 3
                            && o.in_window.is_empty()
                            && room_both
                            && o.chosen == o.balanced
                            && o.balanced != b
                    }
                    Edge::ThirdHi => {
                        !o.total.saturating_mul(2).is_multiple_of(3)
                            && l == o.total.saturating_mul(2).div_ceil(3)
                            && o.in_window.is_empty()
                            && room_both
                            && o.chosen == o.balanced
                            && o.balanced != b
                    }
                    Edge::LeftRoom => {
                        o.third_lo <= l
                            && l <= o.third_hi
                            && l.saturating_add(n.q) > n.u
                            && r.saturating_add(n.q) <= n.u
                            && o.in_window.is_empty()
                            && o.chosen == o.balanced
                            && o.balanced != b
                    }
                    Edge::BalTie | Edge::GroupTie | Edge::Nearest => false,
                }
            }
        })
    }
}

/// Whether a leaf root holding every cell of `cells` but the last is full for
/// the last: the root's cells cost at most `U`, and with the new one more.
fn leaf_splits(cells: &[Cell], n: &Numbers) -> bool {
    let Some((new, held)) = cells.split_last() else {
        return false;
    };
    let used: usize = held.iter().map(cell_cost).sum();
    used <= n.u && used + cell_cost(new) > n.u
}

/// The cells of the costs `costs` over the groups `groups`, in key order:
/// each group one user key, whose length is the shortest its cells admit (a
/// cell's value is its cost less 20 and the key), the groups' keys ascending
/// by their first byte, and a group's cells at descending `ts`, so ascending
/// keys (§7.2). `None` where one group's cells admit no common key.
fn realize(costs: &[usize], groups: &[usize], n: &Numbers) -> Option<Vec<Cell>> {
    let count = groups.iter().copied().max()?;
    let mut keys: Vec<Vec<u8>> = Vec::new();
    for g in 0..=count {
        let of_group: Vec<usize> = costs
            .iter()
            .zip(groups)
            .filter(|(_, group)| **group == g)
            .map(|(c, _)| *c)
            .collect();
        let most = of_group.iter().copied().max()?;
        let least = of_group.iter().copied().min()?;
        let lo = most.saturating_sub(20 + n.v_inline).max(1);
        let hi = least.saturating_sub(21).min(n.k_max - 10);
        if lo > hi {
            return None;
        }
        keys.push(user_key(u8::try_from(0x41 + g).ok()?, lo));
    }
    let mut seen = vec![0usize; keys.len()];
    let mut cells = Vec::with_capacity(costs.len());
    for (c, g) in costs.iter().zip(groups) {
        let key = keys.get(*g)?;
        let j = seen.get_mut(*g)?;
        let ts = 100 - *j;
        *j += 1;
        cells.push(cell_of_cost(key, u64::try_from(ts).ok()?, *c).ok()?);
    }
    Some(cells)
}

/// Whether a leaf root holding every cell of `cells` but the last is full for
/// the last, as the oracle's predicate `edge` reads it.
fn solved(cells: &[Cell], edge: Edge, n: &Numbers) -> bool {
    if !leaf_splits(cells, n) {
        return false;
    }
    match oracle(cells, n.ps) {
        Ok(o) => edge.holds(&o, n).unwrap_or(false),
        Err(_) => false,
    }
}

/// The cells of BAL-TIE at `ps`: five versions of one user key, of costs
/// `Q, Q, c, Q, Q`, the last the new cell; the solver walks `c`, the middle
/// cell's value length, upward from the least a `K_MAX`-byte key admits.
fn solve_bal_tie(n: &Numbers) -> Option<Vec<Cell>> {
    let groups = [0usize; 5];
    for c in (n.k_max + 11)..=(n.q) {
        let costs = [n.q, n.q, c, n.q, n.q];
        let Some(cells) = realize(&costs, &groups, n) else {
            continue;
        };
        if solved(&cells, Edge::BalTie, n) {
            return Some(cells);
        }
    }
    None
}

/// The cells of GROUP-TIE at `ps`: two versions of each of three user keys,
/// of costs `Q, Q, d, d, Q, Q`, the last the new cell; the solver walks `d`
/// upward from the least a `K_MAX`-byte key admits to `Q / 2`, the room
/// of the window's halves.
fn solve_group_tie(n: &Numbers) -> Option<Vec<Cell>> {
    let groups = [0, 0, 1, 1, 2, 2];
    for d in (n.k_max + 11)..=(n.q / 2) {
        let costs = [n.q, n.q, d, d, n.q, n.q];
        let Some(cells) = realize(&costs, &groups, n) else {
            continue;
        };
        if solved(&cells, Edge::GroupTie, n) {
            return Some(cells);
        }
    }
    None
}

/// The cells of WIN-LO, WIN-HI, THIRD-LO and THIRD-HI at `ps`: three versions
/// of user key A, each of cost `x`; then two of B, each of cost `y`, and the
/// new one, of B, of cost `z`. With `w = 2y + z` the total is `3x + w`, and
/// each case's sentence makes `w` a function of `x`: the solver walks `x`
/// upward over the range the case's sentence leaves it, `w` over that range,
/// and `z` downward from the largest value that keeps `y` a cell of B's key.
fn solve_two_groups(n: &Numbers, edge: Edge) -> Option<Vec<Cell>> {
    let (x_lo, x_hi) = match edge {
        Edge::WinLo | Edge::ThirdLo => (4 * n.q / 9, n.q / 2 + 2),
        Edge::WinHi | Edge::ThirdHi => (8 * n.q / 9, n.q),
        Edge::BalTie | Edge::GroupTie | Edge::LeftRoom | Edge::Nearest => return None,
    };
    let groups = [0, 0, 0, 1, 1, 1];
    for x in x_lo.max(21)..=x_hi {
        let ws: Vec<usize> = match edge {
            // `⌈(3x + w)/3⌉ = 3x`: `6x − 2 ≤ w ≤ 6x`.
            Edge::WinLo => ((6 * x).saturating_sub(2)..=6 * x).collect(),
            // `⌊2(3x + w)/3⌋ = 3x`: `9x ≤ 2T < 9x + 3`, so `T` in two values.
            Edge::WinHi => {
                let t_lo = (9 * x).div_ceil(2);
                let t_hi = (9 * x + 2) / 2;
                (t_lo - 3 * x..=t_hi - 3 * x).collect()
            }
            // `⌊T/3⌋ = 3x` and `T mod 3 ≠ 0`: `w` is `6x + 1` or `6x + 2`.
            Edge::ThirdLo => vec![6 * x + 1, 6 * x + 2],
            // `⌈2T/3⌉ = 3x` and `2T mod 3 ≠ 0`: `2T` is `9x − 1` or `9x − 2`.
            Edge::ThirdHi => vec![(3 * x - 1) / 2, (3 * x - 2) / 2],
            Edge::BalTie | Edge::GroupTie | Edge::LeftRoom | Edge::Nearest => Vec::new(),
        };
        for w in ws {
            // `y` and `z` share B's key, so their values differ by at most
            // `V_INLINE − 1` either way, and each is a cell: with
            // `w = 2y + z` that bounds `z` below and above.
            let (w_i, v, q) = (
                isize::try_from(w).ok()?,
                isize::try_from(n.v_inline).ok()?,
                isize::try_from(n.q).ok()?,
            );
            // `⌈(w − 2V + 2) / 3⌉`, or nothing where that is not positive.
            let num = w_i - 2 * v + 2;
            let lo = if num > 0 { (num + 2) / 3 } else { 0 }
                .max(21)
                .max(w_i - 2 * q);
            let hi = ((w_i + 2 * v - 2) / 3).min(q).min(w_i - 42);
            if lo > hi {
                continue;
            }
            let (z_lo, z_hi) = (usize::try_from(lo).ok()?, usize::try_from(hi).ok()?);
            for z in (z_lo..=z_hi).rev() {
                if z % 2 != w % 2 {
                    continue;
                }
                let y = (w - z) / 2;
                if !(21..=n.q).contains(&y) {
                    continue;
                }
                let costs = [x, x, x, y, y, z];
                let Some(cells) = realize(&costs, &groups, n) else {
                    continue;
                };
                if solved(&cells, edge, n) {
                    return Some(cells);
                }
            }
        }
    }
    None
}

/// The cells of LEFT-ROOM at `ps`: four versions of user key A and two of B,
/// all of one cost `a`, the last the new cell; `a` runs from past three
/// quarters of `Q`, which makes `4a > 3Q` and so the boundary's left share
/// too large for the left half's room, to four fifths of `Q`, which keeps
/// the leaf root within `U`.
fn solve_left_room(n: &Numbers) -> Option<Vec<Cell>> {
    let groups = [0, 0, 0, 0, 1, 1];
    for a in (3 * n.q / 4 + 1)..=(4 * n.q / 5 + 1) {
        let costs = [a; 6];
        let Some(cells) = realize(&costs, &groups, n) else {
            continue;
        };
        if solved(&cells, Edge::LeftRoom, n) {
            return Some(cells);
        }
    }
    None
}

/// The cells of NEAREST at `ps`: two versions of each of user keys A and B,
/// one of C, and the new one, of D at cost `Q`; with the cells' costs `p, Q,
/// b, b', c, Q`, the left shares `p + Q` (A's boundary), `p + Q + b` (inside
/// B) and `p + Q + b + b'` (B's boundary). The solver walks the total `T`
/// upward from `U + 1`: A's boundary takes the least left share the window
/// admits, and at least `Q + 21`, so that `p` is a cell; the byte midpoint
/// `T / 2` is inside B; and B's boundary takes the least share past the
/// midpoint that leaves `c` at most `Q`, so that it is nearer the midpoint
/// than A's. `Edge::Nearest`'s predicate judges the cells the key lengths
/// admit (card A-4a-E-F1).
fn solve_nearest(n: &Numbers) -> Option<Vec<Cell>> {
    for t in (n.u + 1)..=(n.u + n.q) {
        let Some(cells) = nearest_cells(t, n) else {
            continue;
        };
        if solved(&cells, Edge::Nearest, n) {
            return Some(cells);
        }
    }
    None
}

/// NEAREST's cells at the total `t` (card A-4a-E-F1): `None` where a share
/// below names no cell.
fn nearest_cells(t: usize, n: &Numbers) -> Option<Vec<Cell>> {
    let l2 = t.saturating_sub(n.u - n.q).max(t.div_ceil(3)).max(n.q + 21);
    let half = t / 2;
    let l4 = (half + 21).max(t.saturating_sub(2 * n.q));
    realize(
        &[
            l2.checked_sub(n.q)?,
            n.q,
            half.checked_sub(l2)?,
            l4.checked_sub(half)?,
            t.checked_sub(l4 + n.q)?,
            n.q,
        ],
        &[0, 0, 1, 1, 2, 3],
        n,
    )
}

/// The cells that make `edge` at `ps`, or `None` where its constraints have
/// no solution.
fn solve_edge(edge: Edge, n: &Numbers) -> Option<Vec<Cell>> {
    match edge {
        Edge::BalTie => solve_bal_tie(n),
        Edge::GroupTie => solve_group_tie(n),
        Edge::WinLo | Edge::WinHi | Edge::ThirdLo | Edge::ThirdHi => solve_two_groups(n, edge),
        Edge::LeftRoom => solve_left_room(n),
        Edge::Nearest => solve_nearest(n),
    }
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
    let (cells, right_child) = inner_cells(pool, root)?;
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

/// Work 5.1's split point at each of its pinned edges (card A-4a-E; A-4a-C-F3
/// (b); §6.4 "Split-point preference": a leaf split "should prefer a group
/// boundary within the middle third of the page"; Work 5.1's window and open
/// point OP-C1): a leaf root holding cells that, with the new cell, cost
/// `T > U` (`page::usable`), so the insert splits it. The test's oracle
/// computes the byte-balanced point (least `|left − right|`, ties to the
/// left), the window `[⌈T/3⌉, ⌊2T/3⌋]` with each half's room for one more
/// maximum leaf cell (`page::max_leaf_cost`), and the split point (the
/// in-window group boundary nearest `T/2`, ties to the left; else the
/// byte-balanced point). Eight cases, each asserted by the solver before the
/// insert, each with the byte-balanced point different from the boundary
/// under test: (a) BAL-TIE, one group, two adjacent points tied for the least
/// difference; (b) GROUP-TIE, two boundaries in the window equidistant from
/// `T/2`; (c) WIN-LO, one boundary whose left share is exactly `⌈T/3⌉`, with
/// room both sides; (d) WIN-HI, one boundary at exactly `⌊2T/3⌋`, with room;
/// (e) THIRD-LO, `T mod 3 ≠ 0`, one boundary at `⌊T/3⌋`; (f) THIRD-HI,
/// `2T mod 3 ≠ 0`, one boundary at `⌈2T/3⌉`; (g) LEFT-ROOM, one boundary in
/// the middle third whose left share `l` has `l + max_leaf_cost > U`; (h)
/// NEAREST (card A-4a-E-F1), two boundaries in the window at different
/// distances from `T/2`, the farther one first, so that the nearest is the
/// one taken. Each runs at every page size where its solver finds cells.
///
/// Pass, each case at each size: the left page (the root's first child) holds
/// exactly the oracle's first `m` cells and the right page the rest; the
/// separator is the oracle's shortest; `PlanReady { new_pages: 2,
/// root_split: true, height: 1 }`; `walk` equals the oracle; `check()`; the
/// root LPID unchanged; `leak_check`. Mutants G12 LEAF-POINT-BALANCED-LE (a),
/// G13 GROUP-NEAREST-LE (b), G14 WINDOW-LO-OPEN (c), G15 WINDOW-HI-OPEN (d),
/// G18 THIRD-LO-FLOOR (e), G19 THIRD-HI-CEIL (f), G16 WINDOW-ROOM-LEFT-OFF
/// (g), and the A-4a-E gate's OWN6 WINDOW-FIRST-NOT-NEAREST (h).
#[test]
fn split_point_edges() {
    for edge in EDGES {
        let mut sizes: Vec<u32> = Vec::new();
        for &ps in meta::PAGE_SIZES.iter() {
            let n = numbers(ps);
            let Some(cells) = solve_edge(edge, &n) else {
                continue;
            };
            sizes.push(ps);
            let named = edge.named();
            let o = oracle(&cells, ps).expect("the oracle");
            assert!(
                edge.holds(&o, &n).expect("the case's predicate"),
                "{named} at {ps}: the solver's cells are not the case"
            );
            let new = cells.last().expect("the new cell");
            let m = o.chosen;
            assert!(
                m >= 1 && m < cells.len(),
                "{named} at {ps}: the split point {m}"
            );
            let (_file, pool) = store(ps, 128, FANOUT, 1).expect("a store");
            let held = &cells[..cells.len() - 1];
            let root = leaf_root(&pool, held).expect("the leaf root");
            let free = {
                let p = pin(&pool, lpid(root), &Hold::nothing()).expect("the root pinned");
                let g = p.latch_shared().expect("the root latched");
                page::free_bytes(&g).expect("free bytes")
            };
            assert!(
                free < cell_cost(new),
                "{named} at {ps}: the leaf root has {free} bytes free, under the new cell's {}",
                cell_cost(new)
            );
            assert!(
                o.total > n.u,
                "{named} at {ps}: T {} is over U {}",
                o.total,
                n.u
            );
            let before = pool.lpid_stats().expect("stats").next_lpid;
            let steer = Steer::new();
            steer.restart_budget(6);
            let tree = BTree::at(&pool, root).with_hook(steer.hook());
            let out = tree.insert(&new.key, &new.value, 0);
            assert!(
                matches!(out, Ok(Inserted::New)),
                "{named} at {ps}: the insert: {:?}",
                out.map_err(said)
            );
            let shape = split_shape(&pool, root).expect("the split's shape");
            let want_left = pairs(&cells[..m]);
            let want_right = pairs(&cells[m..]);
            assert_eq!(
                shape.left, want_left,
                "{named} at {ps}: the left page holds the oracle's first {m} cells"
            );
            assert_eq!(
                shape.right, want_right,
                "{named} at {ps}: the right page holds the rest"
            );
            let last_left = cells.get(m - 1).expect("left's last").key.clone();
            let first_right = cells.get(m).expect("right's first").key.clone();
            assert_eq!(
                shape.sep,
                shortest(&last_left, &first_right),
                "{named} at {ps}: the separator is the shortest"
            );
            assert_eq!(
                plans(&steer),
                vec![TreeEvent::PlanReady {
                    new_pages: 2,
                    root_split: true,
                    height: 1
                }],
                "{named} at {ps}: the plan"
            );
            assert_eq!(
                allocations(&steer).len(),
                1,
                "{named} at {ps}: one allocation"
            );
            assert_eq!(
                walk(&tree, 16).expect("the walk"),
                pairs(&cells),
                "{named} at {ps}: the walk equals the oracle"
            );
            let stats = tree.check().expect("the tree checks");
            assert_eq!(stats.height, 2, "{named} at {ps}: the height");
            assert_eq!(stats.pages, 3, "{named} at {ps}: two leaves and the root");
            assert_eq!(
                tree.root(),
                root,
                "{named} at {ps}: the root LPID is unchanged"
            );
            assert_eq!(
                pool.lpid_stats().expect("stats").next_lpid,
                before + 2,
                "{named} at {ps}: two LPIDs taken"
            );
            assert!(
                restarts(&steer).is_empty(),
                "{named} at {ps}: the insert restarted: {:?}",
                restarts(&steer)
            );
            leak_check(&pool, &[tree]).expect("no leak");
        }
        assert!(
            sizes.contains(&4096),
            "{}: no solution at 4096",
            edge.named()
        );
        eprintln!("split_point_edges {}: ran at {:?}", edge.named(), sizes);
    }
}

/// A maximum cell at `n` of the user key `Pfx ‖ i ‖ 0x01 …`, `Pfx` being `p`
/// bytes of `0xFF`: a user key of `K_MAX − 10` bytes, so a cost of `Q`. Two
/// such keys of `i < j` share `Pfx` and differ at byte `p`, so the shortest
/// separator of the lower and the upper is `Pfx ‖ j`, `p + 1` bytes.
fn numbered_max_cell(n: &Numbers, p: usize, i: u8, ts: u64) -> Result<Cell, StoreError> {
    let k_len = n.k_max - 10;
    let fill = k_len
        .checked_sub(p + 1)
        .ok_or_else(|| invalid("the prefix is past the user key's length"))?;
    let mut user = vec![0xFF; p];
    user.push(i);
    user.extend(vec![0x01; fill]);
    cell_of_cost(&user, ts, n.q)
}

/// A maximum cell at `n` of the user key of rank `rank`: `0xFF`, then
/// `K_MAX − 11 − rank` bytes of `0x01`, then `rank` of `0x02`; a user key of
/// `K_MAX − 10` bytes, so a cost of `Q`. Such keys order by rank, and the
/// shortest separator of rank `r` and rank `r + 1` is `K_MAX − 10 − r` bytes,
/// all of them starting with `0xFF`.
fn ranked_max_cell(n: &Numbers, rank: usize, ts: u64) -> Result<Cell, StoreError> {
    let k_len = n.k_max - 10;
    let ones = k_len
        .checked_sub(1 + rank)
        .ok_or_else(|| invalid("a rank past the user key's length"))?;
    let mut user = vec![0xFF];
    user.extend(vec![0x01; ones]);
    user.extend(vec![0x02; rank]);
    cell_of_cost(&user, ts, n.q)
}

/// One of P's separators in the cascade fixture: `0x10 + j`, then zeros to
/// `len` bytes, so that they ascend and each lies below the target leaf's
/// keys, which start with `0xFF`.
fn sep_p(j: usize, len: usize) -> Result<Vec<u8>, StoreError> {
    let mut sep = vec![0u8; len];
    let first = sep
        .first_mut()
        .ok_or_else(|| invalid("a separator of one byte or more"))?;
    *first = u8::try_from(0x10 + j).map_err(|_| invalid("too many of P's separators"))?;
    Ok(sep)
}

/// One of G's separators in the cascade fixture: `0x01 + j`, then zeros to
/// `len` bytes, below every one of P's.
fn sep_g(j: usize, len: usize) -> Result<Vec<u8>, StoreError> {
    let mut sep = vec![0u8; len];
    let first = sep
        .first_mut()
        .ok_or_else(|| invalid("a separator of one byte or more"))?;
    *first = u8::try_from(0x01 + j).map_err(|_| invalid("too many of G's separators"))?;
    Ok(sep)
}

/// The separator of the inner page that is G's `j`-th filler child: strictly
/// inside the bounds G's separators give that child, above the previous
/// cell's separator, or for the first child above the root's, and below its
/// own cell's.
fn own_g(j: usize) -> Vec<u8> {
    if j == 0 {
        vec![0x00, 0x02]
    } else {
        vec![u8::try_from(j).unwrap_or(0), 0x01]
    }
}

/// The cascade fixture's numbers at a page size: the solver's answer.
struct Cascade {
    /// `ℓ1`: the length of the separator `s1` that L's split makes.
    l1: usize,
    /// `ℓ2`: the length of each of P's separators, its middle one included.
    l2: usize,
    /// How many cells P holds over its filler children.
    n_p: usize,
    /// The length of each of G's separators, one per filler child of G.
    g_lens: Vec<usize>,
}

/// Solve the cascade fixture at `n`: P's free space is `inner_cell_cost(ℓ1)
/// − 1`, and its cells cost `n_p (14 + ℓ2)` and L's `14 + ℓ1`, so `n_p (14 +
/// ℓ2) = U − 13 − ℓ1`. The solver walks `ℓ1` upward from four bytes, the
/// least that leaves L's four cells and the new one a rank each, and, for
/// each, `ℓ2` downward from `K_MAX` (the shorter, the more fillers) to a
/// divisor of `U − 13 − ℓ1` with a quotient of 2 to 15, P's separators being
/// numbered in their first byte; then G's separators over as few fillers as
/// keep each at most `K_MAX` bytes.
fn solve_cascade(n: &Numbers) -> Option<Cascade> {
    for l1 in 4..=(n.k_max - 11) {
        let big = n.u.checked_sub(13 + l1)?;
        for l2 in ((l1 + 2)..=n.k_max).rev() {
            if big % (14 + l2) != 0 {
                continue;
            }
            let n_p = big / (14 + l2);
            if !(2..=15).contains(&n_p) {
                continue;
            }
            let g_lens = g_fillers(n, l2)?;
            return Some(Cascade {
                l1,
                l2,
                n_p,
                g_lens,
            });
        }
    }
    None
}

/// The lengths of G's separators: G's free space is `inner_cell_cost(ℓ2) −
/// 1`, so its cells cost `U − 13 − ℓ2`; over `n_g` fillers the lengths are as
/// even as the bytes allow, from the fewest fillers (two, so that G's split
/// keeps a cell on each side once P's is added) that keep each at most
/// `K_MAX`.
fn g_fillers(n: &Numbers, l2: usize) -> Option<Vec<usize>> {
    for n_g in 2..=200 {
        let total = n.u.checked_sub(13 + l2 + 14 * n_g)?;
        let (q, r) = (total / n_g, total % n_g);
        if q < 1 {
            return None;
        }
        let lens: Vec<usize> = (0..n_g).map(|i| q + usize::from(i < r)).collect();
        if *lens.last()? <= n.k_max {
            return Some(lens);
        }
    }
    None
}

/// A cascade through two non-root levels (card A-4a-E; A-4a-C-F3 (c); §6.4's
/// cascade: each retained ancestor takes its child's separator change, and a
/// page that does not fit splits and its middle separator goes up): a
/// height-4 tree. Its leaf `L` is full with no prunable version (four maximum
/// cells of four user keys and the new one, `w` 0), the right-most child of
/// `P` (depth 3), whose separators are all of one length `ℓ2`, under `G`
/// (depth 2), under a root `R` with room. `L`'s split separator `s1` has
/// length `ℓ1 ≤ ℓ2 − 2`, the test's oracle for the shortest separator; `P`'s
/// free space is `inner_cell_cost(ℓ1) − 1`, so it splits, and its middle
/// separator, whichever A-2's balance picks, has length `ℓ2`; `G`'s free
/// space is `inner_cell_cost(ℓ2) − 1 ≥ inner_cell_cost(ℓ1)`, so `G` splits
/// for `P`'s separator but would absorb `L`'s. The solver's numbers are read
/// back from the built pages before the insert.
///
/// Pass: `New`; `PlanReady { new_pages: 3, root_split: false, height: 4 }`;
/// `Allocated` names three LPIDs, each a page `pages()` reaches once (the
/// walk refuses a page reached twice); height 4; the root LPID unchanged;
/// the root's cells are the oracle's, `(G, up_G)` added; `walk` equals the
/// oracle; `check()`; `leak_check`. Mutant G59 TAKEN-NOT-ADVANCED (the
/// execution's page index stays at P's, so `G`'s right half overwrites it and
/// one page is reached twice) and G60 CASCADE-PROPAGATES-LEAF-SEP (a drift
/// `Internal` on a valid insert: the plan, carrying `s1` up, lets `G` absorb,
/// and the execution's list with `up_P` does not fit).
#[test]
fn split_cascades_two_nonroot_levels() {
    let mut sizes: Vec<u32> = Vec::new();
    for &ps in meta::PAGE_SIZES.iter() {
        let n = numbers(ps);
        let Some(c) = solve_cascade(&n) else {
            continue;
        };
        sizes.push(ps);
        // L's cells are ranks `rho − 2` to `rho + 1` and the new one rank
        // `rho + 2`, `rho = K_MAX − 9 − ℓ1`, so that the separator of L's
        // second and third cells, ranks `rho − 1` and `rho`, is `ℓ1` bytes.
        let rho = n.k_max - 9 - c.l1;
        let held: Vec<Cell> = [rho - 2, rho - 1, rho, rho + 1]
            .into_iter()
            .map(|rank| ranked_max_cell(&n, rank, 5))
            .collect::<Result<_, _>>()
            .expect("L's cells");
        let new = ranked_max_cell(&n, rho + 2, 7).expect("the new cell");
        let mut all = held.clone();
        all.push(new.clone());
        // The oracle: L splits after its second cell, and the shortest
        // separator of the halves' keys is ℓ1 bytes.
        let o = oracle(&all, ps).expect("the oracle");
        assert_eq!(o.chosen, 2, "at {ps}: L's split point");
        let s1 = shortest(&held[1].key, &held[2].key);
        assert_eq!(s1.len(), c.l1, "at {ps}: the length of s1");
        assert!(c.l1 <= c.l2 - 2, "at {ps}: ℓ1 {} ≤ ℓ2 − 2 {}", c.l1, c.l2);

        let (_file, pool) = store(ps, 128, FANOUT, 1).expect("a store");
        let l = leaf_root(&pool, &held).expect("L");
        let mut p_cells: Vec<InnerCell> = Vec::new();
        for j in 0..c.n_p {
            let f = empty_leaf(&pool).expect("a filler of P");
            p_cells.push((f, sep_p(j, c.l2).expect("a separator of P")));
        }
        let p = build_inner_over(&pool, &p_cells, l).expect("P");
        let mut g_cells: Vec<InnerCell> = Vec::new();
        for (j, &len) in c.g_lens.iter().enumerate() {
            let f = small_inner(&pool, own_g(j)).expect("a filler of G");
            g_cells.push((f, sep_g(j, len).expect("a separator of G")));
        }
        let g = build_inner_over(&pool, &g_cells, p).expect("G");
        // R's filler: a depth-2 page over two depth-3 pages, its separators
        // below the root's [0x00, 0x01] and ordered under it.
        let x0 = small_inner(&pool, vec![0x00, 0x00, 0x00, 0x01]).expect("a child of R's filler");
        let x1 = small_inner(&pool, vec![0x00, 0x00, 0x00, 0x03]).expect("a child of R's filler");
        let f_r =
            build_inner_over(&pool, &[(x0, vec![0x00, 0x00, 0x00, 0x02])], x1).expect("R's filler");
        let s_r = vec![0x00, 0x01];
        let r = build_inner_over(&pool, &[(f_r, s_r.clone())], g).expect("R");
        let tree = BTree::at(&pool, r);
        assert_eq!(
            tree.check().expect("the fixture checks").height,
            4,
            "at {ps}: the fixture's height"
        );
        let pages_before = tree.pages().expect("the fixture's pages").len();
        assert_eq!(
            inner_free(&pool, p).expect("P's free space"),
            inner_cost(&s1) - 1,
            "at {ps}: P is one byte short of L's separator"
        );
        let g_free = inner_free(&pool, g).expect("G's free space");
        assert_eq!(
            g_free,
            inner_cost(&vec![0u8; c.l2]) - 1,
            "at {ps}: G is one byte short of P's"
        );
        assert!(
            g_free >= inner_cost(&s1),
            "at {ps}: G would absorb L's separator"
        );
        let (p_seps, p_right) = inner_cells(&pool, p).expect("P's cells");
        assert!(
            p_seps.iter().all(|(_, s)| s.len() == c.l2),
            "at {ps}: P's separators are all ℓ2 bytes"
        );
        assert_eq!(p_right, l, "at {ps}: L is P's right-most child");
        assert_eq!(p_seps.len(), c.n_p);
        let (g_seps, g_right) = inner_cells(&pool, g).expect("G's cells");
        assert_eq!(
            g_seps.iter().map(|(_, s)| s.len()).collect::<Vec<_>>(),
            c.g_lens,
            "at {ps}: G's separators' lengths"
        );
        assert_eq!(g_right, p, "at {ps}: P is G's right-most child");
        // The oracle up the cascade: P's cells with (L, s1) cost more than
        // U, and the middle separator A-2's balance picks is one of P's;
        // G's cells with (P, up_P) cost more than U; the root's cells with
        // (G, up_G) fit.
        let mut p_list = p_seps.clone();
        p_list.push((l, s1.clone()));
        let p_costs: Vec<usize> = p_list.iter().map(|(_, s)| inner_cost(s)).collect();
        assert!(p_costs.iter().sum::<usize>() > n.u, "at {ps}: P splits");
        let up_p = p_list
            .get(inner_point(&p_costs).expect("P's middle separator"))
            .expect("P's middle cell")
            .1
            .clone();
        assert_eq!(
            up_p.len(),
            c.l2,
            "at {ps}: P's middle separator is one of P's"
        );
        let mut g_list = g_seps.clone();
        g_list.push((p, up_p.clone()));
        let g_costs: Vec<usize> = g_list.iter().map(|(_, s)| inner_cost(s)).collect();
        assert!(
            g_costs.iter().sum::<usize>() > n.u,
            "at {ps}: G splits for P's separator"
        );
        let up_g = g_list
            .get(inner_point(&g_costs).expect("G's middle separator"))
            .expect("G's middle cell")
            .1
            .clone();
        let r_cost = inner_cost(&s_r) + inner_cost(&up_g);
        assert!(r_cost <= n.u, "at {ps}: the root absorbs G's separator");

        let before = pool.lpid_stats().expect("stats").next_lpid;
        let steer = Steer::new();
        steer.restart_budget(6);
        let out = BTree::at(&pool, r)
            .with_hook(steer.hook())
            .insert(&new.key, &new.value, 0);
        assert!(
            matches!(out, Ok(Inserted::New)),
            "at {ps}: the insert: {:?}",
            out.map_err(said)
        );
        assert_eq!(
            one_plan(&steer),
            Some(TreeEvent::PlanReady {
                new_pages: 3,
                root_split: false,
                height: 4
            }),
            "at {ps}: the plan"
        );
        let lpids = match allocations(&steer).as_slice() {
            [TreeEvent::Allocated { lpids }] => lpids.clone(),
            other => panic!("at {ps}: the allocations: {other:?}"),
        };
        assert_eq!(lpids.len(), 3, "at {ps}: three LPIDs, in the order taken");
        // The walk refuses a page it reaches twice, so each is reached once.
        let pages = tree.pages().expect("the pages, each reached once");
        assert_eq!(
            pages.len(),
            pages_before + 3,
            "at {ps}: three pages joined the tree"
        );
        for x in &lpids {
            assert!(pages.contains(x), "at {ps}: LPID {x} is reached");
        }
        assert_eq!(
            pool.lpid_stats().expect("stats").next_lpid,
            before + 3,
            "at {ps}: three LPIDs taken"
        );
        assert_eq!(
            tree.check().expect("the tree checks").height,
            4,
            "at {ps}: the height"
        );
        assert_eq!(tree.root(), r, "at {ps}: the root LPID is unchanged");
        // The structure the oracle gives: the root took (G, up_G) and names
        // G's right page; G's right page ends with (P, up_P) and names P's
        // right page; P's right page ends with (L, s1) and names L's.
        let (l0, l1, l2) = match lpids.as_slice() {
            [l0, l1, l2] => (*l0, *l1, *l2),
            _ => panic!("at {ps}: three LPIDs"),
        };
        assert_eq!(
            inner_cells(&pool, r).expect("the root's cells"),
            (vec![(f_r, s_r.clone()), (g, up_g.clone())], l2),
            "at {ps}: the root absorbed (G, up_G)"
        );
        // G's and P's right pages end with the cell the oracle gives, over
        // the right page below; L's halves hold the oracle's cells.
        let (g_right_cells, g_right) = inner_cells(&pool, l2).expect("G's right page");
        assert_eq!(g_right_cells.last(), Some(&(p, up_p.clone())));
        assert_eq!(g_right, l1, "at {ps}: G's right page names P's right page");
        let (p_right_cells, p_right) = inner_cells(&pool, l1).expect("P's right page");
        assert_eq!(p_right_cells.last(), Some(&(l, s1.clone())));
        assert_eq!(p_right, l0, "at {ps}: P's right page names the new leaf");
        assert_eq!(leaf_cells(&pool, l).expect("L"), pairs(&all[..2]));
        assert_eq!(
            leaf_cells(&pool, l0).expect("L's right page"),
            pairs(&all[2..])
        );
        assert_eq!(
            walk(&tree, 16).expect("the walk"),
            pairs(&all),
            "at {ps}: the walk equals the oracle"
        );
        assert!(
            !pool.poison().class().is_some(),
            "at {ps}: the store was poisoned"
        );
        leak_check(&pool, &[tree]).expect("no leak");
    }
    assert!(
        sizes.contains(&4096),
        "split_cascades_two_nonroot_levels: no solution at 4096"
    );
    eprintln!("split_cascades_two_nonroot_levels: ran at {sizes:?}");
}

/// One of the rewritten root's separators in the hole fixture: `0x00`, then
/// `j + 1`, then zeros to `len` bytes, so that they ascend and each lies
/// below every key of the target leaf, whose first byte is at least `0x01`
/// whatever separator length a run gives it.
fn sep_h(j: usize, len: usize) -> Result<Vec<u8>, StoreError> {
    let mut sep = vec![0u8; len];
    let second = sep
        .get_mut(1)
        .ok_or_else(|| invalid("a separator of two bytes or more"))?;
    *second = u8::try_from(j + 1).map_err(|_| invalid("too many of R's separators"))?;
    Ok(sep)
}

/// The hole fixture's numbers at a page size: the solver's answer.
struct Hole {
    /// How many cells R holds over its empty-leaf fillers.
    n: usize,
    /// `F`: R's contiguous free bytes once rewritten.
    f: usize,
    /// `H`: R's hole, the removed cell's bytes.
    h: usize,
    /// The length of each of R's separators but the rewritten one's.
    l: usize,
    /// The separator lengths of the three runs: the cost `C` of the target
    /// leaf's separator at `F + 1`, at `F + H`, and at `F + H + 1`.
    a_low: usize,
    a_high: usize,
    a_over: usize,
}

/// Solve the hole fixture at `n`. R holds `n` cells of one length `l` over
/// `n` empty leaves and, as its right-most child, the target leaf. The
/// rewrite removes one cell and inserts a two-byte separator in its place:
/// the free bytes are then `U − n (14 + l) − 12` (the slot array is as it
/// was, and the new cell 16 bytes), which must leave the hole, 10 + l bytes,
/// in place; and the hole
/// must let a separator fit that the contiguous free bytes alone refuse but
/// one more byte would not, with the longest separator a `K_MAX`-byte key
/// can lose: `F + H − 13 ≤ K_MAX − 10`. The solver walks `n` from 3 (a
/// rewritten cell with a neighbour each side) and `F` from 14, the least that
/// leaves `C = F + 1` a separator of one byte, over the divisors of
/// `U − 12 − F`.
fn solve_hole(n: &Numbers) -> Option<Hole> {
    for count in 3..=14 {
        for f in 14..n.u {
            let Some(rest) = n.u.checked_sub(12 + f) else {
                break;
            };
            if rest % count != 0 {
                continue;
            }
            let Some(l) = (rest / count).checked_sub(14) else {
                continue;
            };
            if l < 1 || l > n.k_max {
                continue;
            }
            let h = 10 + l;
            let a_over = f + h - 13;
            if a_over <= n.k_max - 10 {
                return Some(Hole {
                    n: count,
                    f,
                    h,
                    l,
                    a_low: f - 13,
                    a_high: f + h - 14,
                    a_over,
                });
            }
        }
    }
    None
}

/// The hole fixture at `n` for a target leaf whose split makes a separator
/// of `a` bytes, on a fresh store: a height-2 tree whose root `R` holds
/// `h.n` empty leaves under separators of `h.l` bytes and the full target
/// leaf `L`, of four maximum cells and the new one, as its right-most child;
/// then `R` is rewritten by `page::inner_remove` of its second cell and
/// `page::inner_insert` of the same child under a shorter separator, the
/// shortest one between the neighbours' separators by the test's oracle,
/// which leaves the old cell's bytes as a hole. Answers `R`, the five cells
/// with the new one last, `F` and `H` as the pool reads them.
fn hole_fixture(
    pool: &Pool<TreeFile>,
    n: &Numbers,
    h: &Hole,
    a: usize,
) -> Result<(u64, Vec<Cell>, usize, usize), StoreError> {
    let held: Vec<Cell> = (1..=4u8)
        .map(|i| numbered_max_cell(n, a - 1, i, 5))
        .collect::<Result<_, _>>()?;
    let new = numbered_max_cell(n, a - 1, 5, 7)?;
    let mut all = held.clone();
    all.push(new.clone());
    let o = oracle(&all, n.ps)?;
    if o.chosen != 2 {
        return Err(invalid(
            "the target leaf does not split after its second cell",
        ));
    }
    let l = leaf_root(pool, &held)?;
    let mut cells: Vec<InnerCell> = Vec::new();
    for j in 0..h.n {
        let f = empty_leaf(pool)?;
        cells.push((f, sep_h(j, h.l)?));
    }
    let r = build_inner_over(pool, &cells, l)?;
    let (before, right) = inner_cells(pool, r)?;
    if right != l {
        return Err(invalid("L is not R's right-most child"));
    }
    let child = before
        .get(1)
        .map(|(c, _)| *c)
        .ok_or_else(|| invalid("R's second cell"))?;
    let s_prime = {
        let (first, last) = (
            before.first().ok_or_else(|| invalid("R's first cell"))?,
            before.get(2).ok_or_else(|| invalid("R's third cell"))?,
        );
        shortest(&first.1, &last.1)
    };
    btree_support::rewrite(pool, r, |g| {
        page::inner_remove(g, 1)?;
        if !page::inner_insert(g, 1, PageId(child), &s_prime)? {
            return Err(invalid(
                "the shorter separator does not fit the hole's slot",
            ));
        }
        Ok(())
    })?;
    let f = inner_free(pool, r)?;
    let hole = {
        let p = pin(pool, lpid(r), &Hold::nothing())?;
        let g = p.latch_shared()?;
        page::hole_bytes(&g)?
    };
    Ok((r, all, f, hole))
}

/// A parent with a hole absorbs only through `inner_rebuild` (card A-4a-E;
/// A-4a-C-F3 (d); §6.4 "Atomicity" and its cascade: a page absorbs when the
/// list fits, the page rebuilt compact): the fixture of [`hole_fixture`],
/// whose root `R` carries `F = page::free_bytes` and a hole `H =
/// page::hole_bytes` (both read back and asserted), and whose full target
/// leaf's split makes a separator `s` of the cost `C = page::inner_cell_cost(len(s))`.
/// Three runs, each on a fresh store: with `C = F + 1` and with `C = F + H`,
/// so `F < C ≤ F + H`, the root absorbs; the control, with `C = F + H + 1`,
/// makes it split. Each runs at every page size where the solver finds a
/// fixture.
///
/// Pass, the first two: `PlanReady { new_pages: 1, root_split: false, height:
/// 2 }`; height 2; one LPID; `walk`, `check()`, `leak_check`. The control:
/// `PlanReady { new_pages: 3, root_split: true, height: 2 }`; height 3; three
/// LPIDs. Mutant G01 RAW-FREE-ABSORB (the root splits, three LPIDs, height
/// 3, where the hole let it absorb).
#[test]
fn split_absorbs_into_a_parent_with_a_hole() {
    let mut sizes: Vec<u32> = Vec::new();
    for &ps in meta::PAGE_SIZES.iter() {
        let n = numbers(ps);
        let Some(h) = solve_hole(&n) else {
            continue;
        };
        sizes.push(ps);
        let runs: [(&str, usize, bool); 3] = [
            ("C = F + 1", h.a_low, true),
            ("C = F + H", h.a_high, true),
            ("C = F + H + 1, the control", h.a_over, false),
        ];
        for (named, a, absorbs) in runs {
            let (_file, pool) = store(ps, 34, FANOUT, 1).expect("a store");
            let (r, all, f, hole) = hole_fixture(&pool, &n, &h, a).expect("the fixture");
            assert_eq!(
                (f, hole),
                (h.f, h.h),
                "at {ps}, {named}: F and H as the solver gave them"
            );
            let new = all.last().expect("the new cell").clone();
            // The oracle: the target splits after its second cell; the
            // separator is the shortest one of the halves' keys.
            let o = oracle(&all, ps).expect("the oracle");
            assert_eq!(o.chosen, 2, "at {ps}, {named}: the target's split point");
            let s = shortest(&all[1].key, &all[2].key);
            assert_eq!(s.len(), a, "at {ps}, {named}: the separator's length");
            let c = inner_cost(&s);
            if absorbs {
                assert!(
                    f < c && c <= f + hole,
                    "at {ps}, {named}: F {f} < C {c} ≤ F + H {}",
                    f + hole
                );
            } else {
                assert_eq!(c, f + hole + 1, "at {ps}, {named}: the control's C");
            }
            let tree = BTree::at(&pool, r);
            if let Err(e) = tree.check() {
                panic!("at {ps}, {named}: the fixture checks: {e}");
            }
            let pages_before = tree.pages().expect("the fixture's pages").len();
            let before = pool.lpid_stats().expect("stats").next_lpid;
            let steer = Steer::new();
            steer.restart_budget(6);
            let out = BTree::at(&pool, r)
                .with_hook(steer.hook())
                .insert(&new.key, &new.value, 0);
            assert!(
                matches!(out, Ok(Inserted::New)),
                "at {ps}, {named}: the insert: {:?}",
                out.map_err(said)
            );
            let taken = if absorbs { 1 } else { 3 };
            assert_eq!(
                one_plan(&steer),
                Some(TreeEvent::PlanReady {
                    new_pages: taken as u32,
                    root_split: !absorbs,
                    height: 2
                }),
                "at {ps}, {named}: the plan"
            );
            let lpids = match allocations(&steer).as_slice() {
                [TreeEvent::Allocated { lpids }] => lpids.clone(),
                other => panic!("at {ps}, {named}: the allocations: {other:?}"),
            };
            assert_eq!(lpids.len(), taken, "at {ps}, {named}: the LPIDs taken");
            assert_eq!(
                pool.lpid_stats().expect("stats").next_lpid,
                before + taken as u64,
                "at {ps}, {named}: next_lpid"
            );
            let height = if absorbs { 2 } else { 3 };
            assert_eq!(
                tree.check().expect("the tree checks").height,
                height,
                "at {ps}, {named}: the height"
            );
            assert_eq!(
                tree.pages().expect("the pages").len(),
                pages_before + taken,
                "at {ps}, {named}: the pages that joined the tree"
            );
            assert_eq!(
                tree.root(),
                r,
                "at {ps}, {named}: the root LPID is unchanged"
            );
            assert_eq!(
                walk(&tree, 16).expect("the walk"),
                pairs(&all),
                "at {ps}, {named}: the walk equals the oracle"
            );
            assert!(
                !pool.poison().class().is_some(),
                "at {ps}, {named}: the store was poisoned"
            );
            leak_check(&pool, &[tree]).expect("no leak");
        }
    }
    assert!(
        sizes.contains(&4096),
        "split_absorbs_into_a_parent_with_a_hole: no solution at 4096"
    );
    eprintln!("split_absorbs_into_a_parent_with_a_hole: ran at {sizes:?}");
}
