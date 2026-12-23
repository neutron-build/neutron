//! Card A-4b's tests of `delete`, the pack step, the LPID free and the root
//! collapse (Work 1–3, 5–8 and 10; S-STORE §15.1's rows I-TREE, I-ROOT-STABLE,
//! I-PACK and I-LPID-EXACT at A-4b): `page::leaf_rebuild`'s fit;
//! `HeldPage::mark_freed`; the pack step's three outcomes and its
//! parent-overflow skip, against an oracle written here from §6.5 over
//! `page::usable` and never from `pack.rs`; the free's copies, order and
//! operation; the delete's size check, coupling and cold-neighbour restart;
//! the root collapse; and I-LPID-EXACT on S2 after each pack.
//!
//! Two stores, both at 4096 bytes with fanout 4, so `U` is 4052, the pack
//! budget 3444 and `U/4` 1013; a leaf cell costs `10 + klen + vlen` and an
//! inner cell `14 + seplen`. The pack table, the coupling and the cold
//! neighbour run on `btree_support::store_at_floor(4096, 34, FANOUT, 1, 3)`
//! over `TreeFile`; everything that reads the file back (S1's flip,
//! `s1_checkpoint`, S2's `s2_tree_pages`) on `btree_wb_support::store_at_floor`
//! over `WbFile`, 34 frames and one caller, or 70 frames and three callers for
//! the one threaded test. A fresh store per case, so that every case starts
//! at LPID 1: `build` allocates children first, left to right, then the page
//! above them. Every wait is on an event a hook or a thread sends, and every
//! bound is a count. Nothing reads a clock.
//!
//! Mutants: PACK-DROP-LAST, PACK-OVERFILL, PACK-SEP-STALE
//! (`row_i_pack_leaf`); PACK-OVERFILL, MERGE-INNER-NO-SEP (`row_i_pack_inner`);
//! SKIP-APPLIED (`pack_skip_changes_nothing`); FREE-LEAVES-DIRTY
//! (`freed_held_page_is_clean`, `free_order_events`); FREE-SKIPS-WRITE-GUARD
//! (`free_after_flip_copies_the_page`); FREE-BEFORE-UNMAP, FREE-LEAVES-DIRTY,
//! FREED-FRAME-WRITTEN (`free_order_events`); DELETE-SIZE-CHECK-OFF
//! (`delete_size_checks_every_page_size`); DELETE-SAFE-LAX,
//! DELETE-PACK-LEFT-FIRST, DELETE-NO-PACK
//! (`delete_coupling_keeps_the_parent_it_needs`); COLD-NEIGHBOUR-PIN-DROPPED
//! (`delete_restarts_on_cold_neighbour`); ROOT-MOVES (its collapse form),
//! COLLAPSE-KEEPS-CHILD (`row_i_root_stable_collapse`); LEAK-ON-PACK,
//! FREED-FRAME-WRITTEN, MERGE-KEEPS-LEFT-SEP, DELETE-NO-PACK
//! (`row_i_lpid_exact_s2`); FREE-OUTSIDE-OP (`t_free_in_the_pack_s_operation`);
//! DELETE-RESTART-AFTER-MUTATION (`t_delete_pins_freed_mapleaf_first`);
//! G1-REDIST-R-NO-COPY and G2-REMOVE-NO-COPY
//! (`plain_delete_and_redistribute_after_flip_copy`, card A-4b-F1);
//! G4-INNER-FIT-INDEX (`row_i_pack_inner_unequal_separators`);
//! G6-DUE-LE (`delete_is_due_below_the_quarter_not_at_it`); G7-SAFE-LE
//! (`delete_keeps_the_parent_below_the_quarter_not_at_it`);
//! S1-REDIST-L-NO-COPY, REDIST-L-COPY-AFTER-CHANGE
//! (`left_case_redistribute_after_flip_copy`, card A-4b-B-F2);
//! O6-LEAF-MERGE-LT, O7-LEAF-FIT-GE (`row_i_pack_leaf_at_the_budget`),
//! O5-FIT-GE, O8-INNER-MERGE-LT (`row_i_pack_inner_at_the_budget`),
//! G8-NO-SECOND-PIN (`delete_left_case_keeps_the_leaf_pinned`; card
//! A-4b-C).

mod btree_support;
mod btree_wb_support;
mod wb_support;

use std::cell::Cell as ThreadCell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;

use btree_support::{
    Cell, FANOUT, PS, Shape, Steer, TreeFile, build as build_tree, ek, evict_all, evicted, invalid,
    leak_check, live, pin as pin_tree, pins_on, said, store, store_at_floor as store_tree_at_floor,
    walk,
};
use btree_wb_support::{
    Cells, Ctl, Msg, Seen, Tag, build as build_wb, cell_of_cost, cells_in, cells_of,
    evict_everything, evict_out, geometry, leak_check as leak_check_wb, pages_of, pin as pin_wb,
    s2_tree_pages, spawn as spawn_wb, store_at_floor as store_wb_at_floor,
};
use nucleus_store::PageId;
use nucleus_store::StoreError;
use nucleus_store::btree::{
    BTree, Deleted, Inserted, PackOutcome, RestartCause, TreeEvent, TreeHook,
};
use nucleus_store::buf::{FrameState, Hold, Hook, HookPoint, PageKey, Pool};
use nucleus_store::entry;
use nucleus_store::page::{self, Kind, PageKind};
use nucleus_store::poison::Sqlstate;
use nucleus_store::sync::StdPrimitives;
use wb_support::WbFile;
use wb_support::ckpt::s1_checkpoint;
use wb_support::drive::s1_flip;

/// `U`, the usable bytes of the fixtures' 4096-byte pages (§1).
const U: usize = 4096 - 44;

/// The key of LPID `x`.
fn lpid(x: u64) -> PageKey {
    PageKey::Lpid(x)
}

/// The key of MapLeaf `i`.
fn mapleaf(i: u64) -> PageKey {
    PageKey::MapLeaf(i)
}

/// Lock a test mutex, recovering from poison.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A counter as one byte.
fn byte(j: usize) -> Result<u8, StoreError> {
    u8::try_from(j).map_err(|_| invalid("a fixture's index past 255"))
}

/// The fixture's cell of user key `user` at ts 5, of `cost` bytes.
fn cell(user: &[u8], cost: usize) -> Result<Cell, StoreError> {
    cell_of_cost(user, 5, cost)
}

/// The entry key of a cell of user key `side‖j` at ts 5.
fn side_key(side: u8, j: usize) -> Result<Vec<u8>, StoreError> {
    Ok(cell(&[side, byte(j)?], 100)?.key)
}

/// A leaf of `n` cells of `cost` bytes, user keys `side‖j` for `j < n`.
fn side_leaf(side: u8, n: usize, cost: usize) -> Result<Shape, StoreError> {
    let mut cells = Vec::with_capacity(n);
    for j in 0..n {
        cells.push(cell(&[side, byte(j)?], cost)?);
    }
    Ok(Shape::leaf(cells))
}

/// The cells of page `x` of a `TreeFile` pool, read under a shared latch.
fn tree_cells(pool: &Pool<TreeFile>, x: u64) -> Result<Cells, StoreError> {
    let p = pin_tree(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let out = cells_in(&g);
    drop(g);
    drop(p);
    out
}

/// A leaf's `(key, value)` cells, in order.
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// What the coupling test's hook saw: a `PackReady` if one fired, and the
/// root's pins.
type Coupled = Vec<(Option<TreeEvent>, u64)>;

/// A row of `row_i_lpid_exact_s2`: the key, the pack events, the cells of L1
/// and L3 after, the LPIDs freed so far, and whether all is evicted after.
type Row = (Vec<u8>, Vec<TreeEvent>, (usize, usize), Vec<u64>, bool);

/// A leaf's cells; a failure naming an Inner page where a leaf was looked for.
fn leaf_of(cells: &Cells, what: &str) -> Result<Pairs, StoreError> {
    match cells {
        Cells::Leaf(list) => Ok(list.clone()),
        Cells::Inner(..) => Err(invalid(&format!("{what} is an Inner page"))),
    }
}

/// The bytes of page `x` of a `TreeFile` pool, read under a shared latch.
fn tree_bytes(pool: &Pool<TreeFile>, x: u64) -> Result<Vec<u8>, StoreError> {
    let p = pin_tree(pool, lpid(x), &Hold::nothing())?;
    let g = p.latch_shared()?;
    let out = g.to_vec();
    drop(g);
    drop(p);
    Ok(out)
}

/// A `TreeFile` pool: 34 frames at the height floor 3 for one caller, fanout 4.
fn tree_store() -> Result<Pool<TreeFile>, StoreError> {
    Ok(store_tree_at_floor(4096, 34, FANOUT, 1, 3)?.1)
}

/// A `WbFile` pool of the same shape, with its file.
fn wb_store() -> Result<(Arc<WbFile>, Pool<WbFile, StdPrimitives>), StoreError> {
    store_wb_at_floor(34, FANOUT, 1, 3)
}

/// §6.5's shortest separator, written here from its sentence ("the shortest
/// byte string `s` with `last(left) < s ≤ first(right)`") and taken from
/// neither `page` nor `pack`: `b`'s prefix one byte past the common prefix.
fn own_shortest(a: &[u8], b: &[u8]) -> Vec<u8> {
    let common = a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count();
    b.iter().take(common + 1).copied().collect()
}

/// `out` is `Removed`.
fn is_removed(out: Result<Deleted, StoreError>, what: &str) {
    assert!(matches!(out, Ok(Deleted::Removed)), "{what}: {}", said(out));
}

/// `out` is `Absent`.
fn is_absent(out: Result<Deleted, StoreError>, what: &str) {
    assert!(matches!(out, Ok(Deleted::Absent)), "{what}: {}", said(out));
}

/// `out` answers `want`.
fn answers(out: Result<Option<Vec<u8>>, StoreError>, want: Option<Vec<u8>>, what: &str) {
    assert!(
        matches!(out, Ok(ref got) if *got == want),
        "{what}: {}",
        said(out)
    );
}

/// The entries of a `TreeFile` pool's tree, in key order.
fn entries(tree: &BTree<'_, TreeFile>) -> Result<Pairs, StoreError> {
    walk(tree, 16_384)
}

/// The pack events of a log: `PackReady`, `Freed` and `RootCollapsed`, in order.
fn pack_events(log: &[TreeEvent]) -> Vec<TreeEvent> {
    log.iter()
        .filter(|e| {
            matches!(
                e,
                TreeEvent::PackReady { .. }
                    | TreeEvent::Freed { .. }
                    | TreeEvent::RootCollapsed { .. }
            )
        })
        .cloned()
        .collect()
}

/// The mapped LPIDs of a `WbFile` pool, by `entry_of`.
fn mapped(pool: &Pool<WbFile, StdPrimitives>) -> Result<BTreeSet<u64>, StoreError> {
    let next = pool.lpid_stats()?.next_lpid;
    let mut out = BTreeSet::new();
    for x in 1..next {
        if !pool.entry_of(x)?.is_null() {
            out.insert(x);
        }
    }
    Ok(out)
}

/// The LPIDs whose page is dirty in the pool and has no home yet (an entry
/// of slot 0: a page allocated and not yet written, §4.1).
fn homeless_dirty(pool: &Pool<WbFile, StdPrimitives>) -> Result<BTreeSet<u64>, StoreError> {
    let next = pool.lpid_stats()?.next_lpid;
    let mut out = BTreeSet::new();
    for x in 1..next {
        if !pool.entry_of(x)?.is_null() {
            continue;
        }
        let Some(f) = pool.frame_of(lpid(x))? else {
            continue;
        };
        let info = pool.frame_info(f)?;
        if info.state != FrameState::Resident || info.freed {
            continue;
        }
        let Some(pin) = pool.pin_frame(f)? else {
            continue;
        };
        if let Some(g) = pin.try_latch_shared()?
            && g.is_dirty()
        {
            out.insert(x);
        }
    }
    Ok(out)
}

/// Pin page `x` holding nothing and drop the pin: its load leaves it resident.
fn reload(pool: &Pool<WbFile, StdPrimitives>, key: PageKey) -> Result<(), StoreError> {
    drop(pin_wb(pool, key, &Hold::nothing())?);
    Ok(())
}

/// `page::leaf_rebuild` fits or refuses (card A-4b, Work 1; §6.5 "Merge":
/// "move all of `R`'s cells into `L`"): a leaf of 30 cells of cost 100 is
/// rebuilt from 40 such cells (`Ok(true)`, those cells, the `id` and `epoch`
/// as before); from 41 it is refused with the page byte-identical, since the
/// fit is against `usable`, 4052, not the pack budget (40 × 100 = 4000 ≤
/// 4052 < 4100); a list with one key twice is `Corrupt`, the page
/// byte-identical; and an Inner page rebuilt from two cells is a Leaf of
/// them, under its own header.
#[test]
fn leaf_rebuild_fits_or_refuses() {
    let cells = |n: usize| -> Result<Pairs, StoreError> {
        (0..n)
            .map(|j| Ok((side_key(0x01, j)?, cell(&[0x01, byte(j)?], 100)?.value)))
            .collect()
    };
    let mut buf = vec![0u8; 4096];
    page::init(&mut buf, PageKind::Leaf).unwrap();
    page::write_header(&mut buf, Kind::Leaf, 7, 3).unwrap();
    for (key, value) in cells(30).unwrap() {
        let pos = page::leaf_find(&buf, &key)
            .unwrap()
            .expect_err("a fresh key");
        assert!(page::leaf_insert(&mut buf, pos, &key, &value).unwrap());
    }
    assert_eq!(
        (
            page::read_header(&buf).unwrap().id,
            page::read_header(&buf).unwrap().epoch
        ),
        (7, 3),
        "the leaf's identity before"
    );
    // 40 cells fit: 4000 ≤ 4052.
    let forty = cells(40).unwrap();
    assert!(page::leaf_rebuild(&mut buf, &forty).unwrap());
    let read: Vec<(Vec<u8>, Vec<u8>)> = (0..40)
        .map(|i| page::leaf_cell(&buf, i).map(|(k, v)| (k.to_vec(), v.to_vec())))
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(read, forty, "the 40 cells");
    let after = page::read_header(&buf).unwrap();
    assert_eq!((after.id, after.epoch, after.kind), (7, 3, Kind::Leaf));
    // 41 do not: 4100 > 4052. Refused, byte-identical.
    let snapshot = buf.clone();
    assert!(!page::leaf_rebuild(&mut buf, &cells(41).unwrap()).unwrap());
    assert_eq!(buf, snapshot, "a refused rebuild writes nothing");
    // One key twice: `Corrupt`, byte-identical.
    let mut twice = cells(40).unwrap();
    twice[39] = twice[38].clone();
    assert!(
        matches!(
            page::leaf_rebuild(&mut buf, &twice),
            Err(StoreError::Corrupt(_))
        ),
        "a list with one key twice is refused"
    );
    assert_eq!(buf, snapshot, "a refused rebuild writes nothing");
    // An Inner page rebuilt from two cells is a Leaf of them.
    let mut inner = vec![0u8; 4096];
    page::init(&mut inner, PageKind::Inner).unwrap();
    assert!(
        page::inner_rebuild(
            &mut inner,
            &[(PageId(1), vec![0x10]), (PageId(2), vec![0x20])],
            PageId(3)
        )
        .unwrap()
    );
    assert_eq!(page::kind(&inner).unwrap(), PageKind::Inner);
    let two = cells(2).unwrap();
    assert!(page::leaf_rebuild(&mut inner, &two).unwrap());
    assert_eq!(page::kind(&inner).unwrap(), PageKind::Leaf);
    let read: Vec<(Vec<u8>, Vec<u8>)> = (0..2)
        .map(|i| page::leaf_cell(&inner, i).map(|(k, v)| (k.to_vec(), v.to_vec())))
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(read, two, "the Inner page is a Leaf of the two cells");
}

/// A page held by a `HeldPage`, marked dirty, then freed, is clean, and its
/// frame leaves the pool unwritten (card A-4b, Work 2; §4.2 "Freeing": "The
/// free sets the entry to slot 0 and leaves the page's frame **freed** and
/// not dirty"; "no eviction ... ever writes it"). Mutant FREE-LEAVES-DIRTY
/// (`HeldPage::mark_freed` answers `Ok(())` without delegating).
#[test]
fn freed_held_page_is_clean() {
    let (file, pool) = wb_store().unwrap();
    let x = BTree::create(&pool).unwrap().root();
    assert_eq!(x, 1, "a fresh store's first page");
    let e = pool.epoch().unwrap();
    let p = pool
        .pin_resident(lpid(x))
        .unwrap()
        .expect("the new page is resident");
    let mut g = p.into_exclusive().unwrap();
    g.mark_dirty(e).unwrap();
    g.mark_freed().unwrap();
    assert!(!g.is_dirty(), "freed, so clean (§4.2)");
    drop(g);
    let writes = file.writes().len();
    evict_out(&pool, lpid(x)).expect("a freed page's frame is evicted, unwritten");
    assert_eq!(
        file.writes().len(),
        writes,
        "no write for a freed page's frame"
    );
}

/// §15.1's row I-PACK at A-4b, the leaf table (card A-4b, Work 5; S-STORE
/// §6.5: "If `used(L) + used(R) ≤ F_PACK·U` ... move all of `R`'s cells into
/// `L`"; "the **longest prefix** that keeps `used(L) ≤ F_PACK·U`"; "Replace
/// the separator in `P` with a new shortest separator"; "Otherwise, do
/// nothing"). For every `nL` in 0..=40 and `nR` in 1..=20 (820 cases), on a
/// fresh store each: a root over `L` (`0x01‖j`) and `R` (`0x02‖j`),
/// separator `[0x02]`; `pack_for_tests([0x01], 2)`. The oracle is §6.5 over
/// `page::usable`: merge iff `nL + nR ≤ 34`, since 34 × 100 = 3400 ≤ 3444 <
/// 3500; else `Redistributed { moved: 34 − nL }` for `nL ≤ 33`; else `Full`.
/// Pass: the outcome; a merge leaves the root a Leaf of all cells under its
/// own LPID and `pages()` `[root]`; a redistribute leaves the two lists and
/// this test's own shortest separator in `P`; `Full` leaves every page
/// byte-identical, with no `FirstMutation` and `GateReleased { mutated:
/// false }`; always the same multiset of entries, `check()` `Ok` and
/// `leak_check`. Mutants PACK-DROP-LAST, PACK-OVERFILL, PACK-SEP-STALE.
#[test]
fn row_i_pack_leaf() {
    let (cost, budget) = (100usize, page::usable(4096) * 85 / 100);
    assert_eq!(budget, 3444, "F_PACK·U at 4096 bytes");
    let full_at = budget / cost;
    assert_eq!(
        full_at, 34,
        "34 cells of cost 100 fit the budget, 35 do not"
    );
    let mut cases = 0usize;
    for n_l in 0..=40usize {
        for n_r in 1..=20usize {
            let pool = tree_store().unwrap();
            let l = build_tree(&pool, &side_leaf(0x01, n_l, cost).unwrap()).unwrap();
            let r = build_tree(&pool, &side_leaf(0x02, n_r, cost).unwrap()).unwrap();
            let root = btree_support::build_inner_over(&pool, &[(l, vec![0x02])], r).unwrap();
            assert_eq!((l, r, root), (1, 2, 3), "a fresh store: LPIDs 1, 2, then 3");
            let l_cells = leaf_of(&tree_cells(&pool, l).unwrap(), "L").unwrap();
            let r_cells = leaf_of(&tree_cells(&pool, r).unwrap(), "R").unwrap();
            let before: BTreeMap<u64, Vec<u8>> = [l, r, root]
                .into_iter()
                .map(|x| Ok((x, tree_bytes(&pool, x)?)))
                .collect::<Result<_, StoreError>>()
                .unwrap();
            let case = format!("(nL, nR) = ({n_l}, {n_r})");
            let steer = Steer::new();
            let tree = BTree::at(&pool, root).with_hook(steer.hook());
            let out = tree.pack_for_tests(&[0x01], 2).unwrap();
            let want = if n_l + n_r <= full_at {
                PackOutcome::Merged
            } else if n_l < full_at {
                PackOutcome::Redistributed {
                    moved: full_at - n_l,
                }
            } else {
                PackOutcome::Full
            };
            assert_eq!(out, want, "{case}");
            let mut all = l_cells.clone();
            all.extend(r_cells.iter().cloned());
            match want {
                PackOutcome::Merged => {
                    assert_eq!(tree.pages().unwrap(), vec![root], "{case}: the root alone");
                    assert_eq!(
                        leaf_of(&tree_cells(&pool, root).unwrap(), "the root").unwrap(),
                        all,
                        "{case}: the root is a Leaf of all the cells"
                    );
                    assert_eq!(tree.check().unwrap().height, 1, "{case}");
                }
                PackOutcome::Redistributed { moved } => {
                    let mut l_want = l_cells.clone();
                    l_want.extend(r_cells[..moved].iter().cloned());
                    let r_want = r_cells[moved..].to_vec();
                    assert_eq!(
                        leaf_of(&tree_cells(&pool, l).unwrap(), "L").unwrap(),
                        l_want,
                        "{case}: L after the redistribute"
                    );
                    assert_eq!(
                        leaf_of(&tree_cells(&pool, r).unwrap(), "R").unwrap(),
                        r_want,
                        "{case}: R after the redistribute"
                    );
                    let (last_l, first_r) = (&l_want[l_want.len() - 1].0, &r_want[0].0);
                    assert_eq!(
                        tree_cells(&pool, root).unwrap(),
                        Cells::Inner(vec![(l, own_shortest(last_l, first_r))], r),
                        "{case}: P's separator is the shortest one"
                    );
                }
                PackOutcome::Full | PackOutcome::Skipped => {
                    for x in [l, r, root] {
                        assert_eq!(
                            tree_bytes(&pool, x).unwrap(),
                            *before.get(&x).unwrap(),
                            "{case}: page {x} byte-identical"
                        );
                    }
                    let log = steer.log();
                    assert!(
                        !log.iter().any(|e| matches!(e, TreeEvent::FirstMutation)),
                        "{case}: no mutation"
                    );
                    assert_eq!(
                        log.iter()
                            .filter(|e| matches!(e, TreeEvent::GateReleased { mutated: true }))
                            .count(),
                        0,
                        "{case}: {log:?}"
                    );
                    assert!(
                        log.iter()
                            .any(|e| matches!(e, TreeEvent::GateReleased { mutated: false })),
                        "{case}: {log:?}"
                    );
                }
            }
            all.sort();
            assert_eq!(
                entries(&tree).unwrap(),
                all,
                "{case}: the same multiset of entries"
            );
            tree.check().unwrap();
            leak_check(&pool, std::slice::from_ref(&tree)).unwrap();
            cases += 1;
        }
    }
    assert_eq!(cases, 820, "every (nL, nR) of the table");
}

/// The separator before leaf `j` of the inner fixtures: `o(j)`, then `0x01`
/// to 16 bytes, `o(j)` the two bytes `1 + j / 200`, `1 + j % 200`.
fn sep_before(j: usize) -> Result<Vec<u8>, StoreError> {
    let mut s = vec![0x01; 16];
    s[0] = 1 + byte(j)? / 200;
    s[1] = 1 + byte(j)? % 200;
    Ok(s)
}

/// The user key of leaf `j`'s cell of the inner fixtures: `o(j)‖0x02`.
fn leaf_user(j: usize) -> Result<Vec<u8>, StoreError> {
    Ok(vec![1 + byte(j)? / 200, 1 + byte(j)? % 200, 0x02])
}

/// §15.1's row I-PACK at A-4b, inner pages (card A-4b, Work 5; S-STORE §6.5
/// "Inner pages (a rotation through `P`)": "The cell that enters `L` is `P`'s
/// separator between `L` and `R` ... It comes down with `R`'s first child
/// pointer"; "`R`'s `k`-th separator rises into `P` in its place"; a merge
/// "plus the cell of the separator between them, which is pulled down into
/// `L` first"). A root over inner pages `L` (`nL` cells) and `R` (`nR`), by
/// `Shape::inner`: leaf `j` (0-based over the whole tree) holds one small
/// cell whose user key is `o(j)‖0x02`, and the separator before it is
/// `o(j)` filled with `0x01` to 16 bytes: a cell of cost 30.
/// `pack_for_tests(leaf 0's key, 2)`. The oracle over `page::usable`: merge
/// iff `nL + nR ≤ 113` (30 × 114 = 3420 ≤ 3444); else `Redistributed { moved:
/// min(114 − nL, nR) }` for `nL ≤ 113`; else `Full`; and the cell lists of
/// §6.5. So (113, 1) is `Redistributed { moved: 1 }` and leaves `R` with one
/// child. Pass: the outcome; the cell lists; after a merge the root took
/// `L`'s cells and the height is 2; always every leaf's key reads, `check()`,
/// `leak_check`. Mutants PACK-OVERFILL, MERGE-INNER-NO-SEP.
#[test]
fn row_i_pack_inner() -> Result<(), StoreError> {
    let cost = 30usize;
    let budget = page::usable(4096) * 85 / 100;
    let merged_at = (budget - cost) / cost;
    assert_eq!(
        merged_at, 113,
        "(3444 − 30) / 30 cells with the pulled-down separator"
    );
    let leaf = |j: usize| -> Result<Shape, StoreError> {
        Ok(Shape::leaf(vec![cell(&leaf_user(j)?, cost)?]))
    };
    let mut cases = 0usize;
    for n_l in [0usize, 1, 50, 112, 113, 114, 115] {
        for n_r in [1usize, 2, 50] {
            let pool = tree_store().unwrap();
            let leaves = n_l + n_r + 2;
            // L's cells separate leaves 0..=nL; R's, leaves nL + 1..=nL + nR + 1.
            let mut l_cells = Vec::new();
            for j in 1..=n_l {
                l_cells.push((leaf(j - 1)?, sep_before(j)?));
            }
            let l_shape = Shape::inner(l_cells, leaf(n_l)?);
            let mut r_cells = Vec::new();
            for j in n_l + 2..=n_l + n_r + 1 {
                r_cells.push((leaf(j - 1)?, sep_before(j)?));
            }
            let r_shape = Shape::inner(r_cells, leaf(n_l + n_r + 1)?);
            let root = build_tree(
                &pool,
                &Shape::inner(vec![(l_shape, sep_before(n_l + 1)?)], r_shape),
            )
            .unwrap();
            let Cells::Inner(p_cells, p_right) = tree_cells(&pool, root).unwrap() else {
                panic!("the root is an Inner page");
            };
            assert_eq!(p_cells.len(), 1, "the root over L and R");
            let (l, r) = (p_cells[0].0, p_right);
            let (Cells::Inner(l_cells, l_right), Cells::Inner(r_cells, r_right)) =
                (tree_cells(&pool, l).unwrap(), tree_cells(&pool, r).unwrap())
            else {
                panic!("L and R are Inner pages");
            };
            assert_eq!((l_cells.len(), r_cells.len()), (n_l, n_r));
            let case = format!("(nL, nR) = ({n_l}, {n_r})");
            let tree = BTree::at(&pool, root);
            let out = tree
                .pack_for_tests(&cell(&leaf_user(0)?, cost).unwrap().key, 2)
                .unwrap();
            let want = if n_l + n_r <= merged_at {
                PackOutcome::Merged
            } else if n_l <= merged_at {
                PackOutcome::Redistributed {
                    moved: (budget / cost - n_l).min(n_r),
                }
            } else {
                PackOutcome::Full
            };
            assert_eq!(out, want, "{case}");
            let sep_p = p_cells[0].1.clone();
            match want {
                PackOutcome::Merged => {
                    let mut merged = l_cells.clone();
                    merged.push((l_right, sep_p));
                    merged.extend(r_cells.iter().cloned());
                    assert_eq!(
                        tree_cells(&pool, root).unwrap(),
                        Cells::Inner(merged, r_right),
                        "{case}: the root took L's cells and R's right child"
                    );
                    assert_eq!(
                        tree.check().unwrap().height,
                        2,
                        "{case}: the height after the collapse"
                    );
                    let pages = tree.pages().unwrap();
                    assert!(
                        !pages.contains(&l) && !pages.contains(&r),
                        "{case}: L and R are freed"
                    );
                }
                PackOutcome::Redistributed { moved: k } => {
                    let mut l_want = l_cells.clone();
                    l_want.push((l_right, sep_p));
                    l_want.extend(r_cells[..k - 1].iter().cloned());
                    let riser = r_cells[k - 1].clone();
                    let r_want = r_cells[k..].to_vec();
                    assert_eq!(
                        tree_cells(&pool, l).unwrap(),
                        Cells::Inner(l_want, riser.0),
                        "{case}: L after the redistribute"
                    );
                    assert_eq!(
                        tree_cells(&pool, r).unwrap(),
                        Cells::Inner(r_want, r_right),
                        "{case}: R after the redistribute"
                    );
                    assert_eq!(
                        tree_cells(&pool, root).unwrap(),
                        Cells::Inner(vec![(l, riser.1)], r),
                        "{case}: R's k-th separator rose into P"
                    );
                    if n_l == 113 && n_r == 1 {
                        let Cells::Inner(left, right) = tree_cells(&pool, r).unwrap() else {
                            panic!("R is an Inner page");
                        };
                        assert!(left.is_empty(), "{case}: R keeps one child and no cell");
                        assert_eq!(right, r_right);
                    }
                }
                PackOutcome::Full | PackOutcome::Skipped => {
                    assert_eq!(
                        tree_cells(&pool, root).unwrap(),
                        Cells::Inner(p_cells, p_right),
                        "{case}"
                    );
                    assert_eq!(
                        tree_cells(&pool, l).unwrap(),
                        Cells::Inner(l_cells, l_right),
                        "{case}"
                    );
                    assert_eq!(
                        tree_cells(&pool, r).unwrap(),
                        Cells::Inner(r_cells, r_right),
                        "{case}"
                    );
                }
            }
            for j in 0..leaves {
                let c = cell(&leaf_user(j)?, cost)?;
                answers(
                    tree.get(&c.key),
                    Some(c.value),
                    &format!("{case}: leaf {j}'s key reads"),
                );
            }
            tree.check().unwrap();
            leak_check(&pool, std::slice::from_ref(&tree)).unwrap();
            cases += 1;
        }
    }
    assert_eq!(cases, 21, "every (nL, nR) of the table");
    Ok(())
}

/// R's user key `j` of the skip fixture: `0x02`, 299 × `0x01`, `j`, 301 bytes.
fn long_key(j: usize) -> Result<Vec<u8>, StoreError> {
    let mut k = vec![0x02];
    k.extend(vec![0x01; 299]);
    k.push(byte(j)? + 1);
    Ok(k)
}

/// The eleven filler separators of the skip fixture's `P`: `[3 + f]` filled
/// with `0x01`, ten of 326 bytes and one of the rest of `sum`.
fn fillers(sum: usize) -> Vec<Vec<u8>> {
    let last = sum - 10 * 326;
    assert!((2..=326).contains(&last), "a length of at most 326: {last}");
    let mut out = Vec::new();
    for f in 0..11usize {
        let len = if f < 10 { 326 } else { last };
        let mut s = vec![0x01; len];
        s[0] = u8::try_from(3 + f).unwrap_or_default();
        out.push(s);
    }
    out
}

/// `P` of the skip fixture over `l`, `r` and eleven more children: the
/// separators `[0x02]`, then the fillers of `sum`.
fn skip_root(l: Shape, r: Shape, mut eleven: Vec<Shape>, sum: usize) -> Result<Shape, StoreError> {
    let fillers = fillers(sum);
    assert_eq!(eleven.len(), 11, "eleven children after R");
    let mut children = vec![(l, vec![0x02]), (r, fillers[0].clone())];
    for sep in fillers.iter().skip(1) {
        let child = eleven.pop().ok_or_else(|| invalid("eleven children"))?;
        children.push((child, sep.clone()));
    }
    let right = eleven
        .pop()
        .ok_or_else(|| invalid("the right-most child"))?;
    Ok(Shape::inner(children, right))
}

/// §6.5's "Parent-overflow skip" (card A-4b, Work 5; S-STORE §6.5: "A
/// redistribute whose new separator is longer than the old one by more than
/// `P`'s free space is **skipped** instead, and nothing changes. A pack step
/// never splits"). Leaf form: a root `P` of 13 children: `L` (10 cells of
/// cost 100), `R` (10 cells of cost 322, user keys `0x02`, 299 × `0x01`,
/// `j`), and eleven empty leaves; the separators are `[0x02]`, then for `f`
/// in 0..11 `[3 + f]` filled with `0x01` to a length of at most 326, the
/// eleven lengths summing to 3584. `P` then has 299 bytes free, and the test
/// asserts it. The plan takes `k` = 7 (1000 + 7 × 322 = 3254; 8 would be
/// 3576) and a separator of 301 bytes, 300 more than `[0x02]`: `Skipped`;
/// `P`, `L`, `R` byte-identical, no `FirstMutation`, `GateReleased { mutated:
/// false }`. With the eleven lengths summing to 3583, 300 bytes are free and
/// the outcome is `Redistributed { moved: 7 }`: the boundary. The inner
/// form, height 3: `L` an inner page of one child, `R` one of 12 cells with
/// separators `0x02`, 299 × `0x01`, `j`, eleven one-child inner pages, every
/// leaf empty, the same `P` separators; `pack_for_tests([0x01], 2)`: 299 free
/// is `Skipped`, 300 is `Redistributed { moved: 11 }` (15 + 10 × 315 = 3165;
/// 12 would be 3480). Mutant SKIP-APPLIED.
#[test]
fn pack_skip_changes_nothing() -> Result<(), StoreError> {
    for (sum, want) in [
        (3584usize, PackOutcome::Skipped),
        (3583, PackOutcome::Redistributed { moved: 7 }),
    ] {
        // The leaf form.
        let pool = tree_store().unwrap();
        let mut r_cells = Vec::new();
        for j in 0..10usize {
            r_cells.push(cell(&long_key(j)?, 322)?);
        }
        let l = side_leaf(0x01, 10, 100)?;
        let r = Shape::leaf(r_cells);
        let eleven: Vec<Shape> = (0..11).map(|_| Shape::leaf(vec![])).collect();
        let root = build_tree(&pool, &skip_root(l, r, eleven, sum)?).unwrap();
        let Cells::Inner(p_cells, _) = tree_cells(&pool, root).unwrap() else {
            panic!("P is an Inner page");
        };
        assert_eq!(p_cells.len(), 12, "P has 13 children");
        let (l, r) = (p_cells[0].0, p_cells[1].0);
        let free = U - 14 * 12 - 1 - sum;
        assert_eq!(
            page::free_bytes(&tree_bytes(&pool, root).unwrap()).unwrap(),
            free,
            "P's free bytes"
        );
        assert_eq!(
            free,
            299 + (3584 - sum),
            "299 free at 3584, 300 at 3583: the boundary"
        );
        let before: BTreeMap<u64, Vec<u8>> = [l, r, root]
            .into_iter()
            .map(|x| Ok((x, tree_bytes(&pool, x)?)))
            .collect::<Result<_, StoreError>>()
            .unwrap();
        let steer = Steer::new();
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let out = tree.pack_for_tests(&[0x01], 2).unwrap();
        assert_eq!(out, want, "the leaf form, the separators summing to {sum}");
        match want {
            PackOutcome::Skipped => {
                for x in [l, r, root] {
                    assert_eq!(tree_bytes(&pool, x).unwrap(), *before.get(&x).unwrap());
                }
                let log = steer.log();
                assert!(!log.iter().any(|e| matches!(e, TreeEvent::FirstMutation)));
                assert!(
                    log.iter()
                        .any(|e| matches!(e, TreeEvent::GateReleased { mutated: false }))
                );
            }
            PackOutcome::Redistributed { moved } => {
                let sep = own_shortest(
                    &cell(&long_key(6)?, 322)?.key,
                    &cell(&long_key(7)?, 322)?.key,
                );
                assert_eq!(
                    sep.len(),
                    301,
                    "a separator of 301 bytes, 300 more than [0x02]"
                );
                let Cells::Inner(p_after, _) = tree_cells(&pool, root).unwrap() else {
                    panic!("P is an Inner page");
                };
                assert_eq!(p_after[0].1, sep, "P's first separator is the new one");
                assert_eq!(
                    leaf_of(&tree_cells(&pool, l).unwrap(), "L").unwrap().len(),
                    10 + moved
                );
                assert_eq!(
                    leaf_of(&tree_cells(&pool, r).unwrap(), "R").unwrap().len(),
                    10 - moved
                );
            }
            _ => unreachable!("the two boundary cases"),
        }
        tree.check().unwrap();
        leak_check(&pool, std::slice::from_ref(&tree)).unwrap();
    }
    // The inner form, height 3.
    for (sum, want) in [
        (3584usize, PackOutcome::Skipped),
        (3583, PackOutcome::Redistributed { moved: 11 }),
    ] {
        let pool = tree_store().unwrap();
        let empty = || Shape::leaf(vec![]);
        let one_child = || Shape::inner(vec![], empty());
        let l = one_child();
        let mut r_list = Vec::new();
        for j in 0..12usize {
            r_list.push((empty(), long_key(j)?));
        }
        let r = Shape::inner(r_list, empty());
        let eleven: Vec<Shape> = (0..11).map(|_| one_child()).collect();
        let root = build_tree(&pool, &skip_root(l, r, eleven, sum)?).unwrap();
        let Cells::Inner(p_cells, _) = tree_cells(&pool, root).unwrap() else {
            panic!("P is an Inner page");
        };
        let (l, r) = (p_cells[0].0, p_cells[1].0);
        let free = U - 14 * 12 - 1 - sum;
        assert_eq!(
            page::free_bytes(&tree_bytes(&pool, root).unwrap()).unwrap(),
            free
        );
        let Cells::Inner(r_cells, r_right) = tree_cells(&pool, r).unwrap() else {
            panic!("R is an Inner page");
        };
        assert_eq!(r_cells.len(), 12, "R's twelve cells");
        let before: BTreeMap<u64, Vec<u8>> = [l, r, root]
            .into_iter()
            .map(|x| Ok((x, tree_bytes(&pool, x)?)))
            .collect::<Result<_, StoreError>>()
            .unwrap();
        let steer = Steer::new();
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        let out = tree.pack_for_tests(&[0x01], 2).unwrap();
        assert_eq!(out, want, "the inner form, the separators summing to {sum}");
        match want {
            PackOutcome::Skipped => {
                for x in [l, r, root] {
                    assert_eq!(tree_bytes(&pool, x).unwrap(), *before.get(&x).unwrap());
                }
                let log = steer.log();
                assert!(!log.iter().any(|e| matches!(e, TreeEvent::FirstMutation)));
                assert!(
                    log.iter()
                        .any(|e| matches!(e, TreeEvent::GateReleased { mutated: false }))
                );
            }
            PackOutcome::Redistributed { moved } => {
                // §6.5: L gains P's separator with R's first k − 1 cells, its
                // right child is R's k-th child; R loses its first k cells.
                let Cells::Inner(l_after, l_right) = tree_cells(&pool, l).unwrap() else {
                    panic!("L is an Inner page");
                };
                let Cells::Inner(r_after, r_right_after) = tree_cells(&pool, r).unwrap() else {
                    panic!("R is an Inner page");
                };
                let mut l_want = vec![(0, vec![0x02])];
                l_want.extend(r_cells[..moved - 1].iter().cloned());
                assert_eq!(l_after.len(), moved, "L's cells after");
                assert_eq!(l_after[1..], l_want[1..], "L's cells are R's first k − 1");
                assert_eq!(l_after[0].1, vec![0x02], "the pulled-down separator");
                assert_eq!(
                    l_right,
                    r_cells[moved - 1].0,
                    "L's right child is R's k-th child"
                );
                assert_eq!(r_after, r_cells[moved..].to_vec(), "R's cells after");
                assert_eq!(r_right_after, r_right, "R's right child stays");
                let Cells::Inner(p_after, _) = tree_cells(&pool, root).unwrap() else {
                    panic!("P is an Inner page");
                };
                assert_eq!(
                    p_after[0].1,
                    long_key(moved - 1)?,
                    "R's k-th separator rose into P"
                );
            }
            _ => unreachable!("the two boundary cases"),
        }
        tree.check().unwrap();
        leak_check(&pool, std::slice::from_ref(&tree)).unwrap();
    }
    Ok(())
}

/// A root over `n` leaves of 10 cells of cost 100 on a `WbFile` pool, user
/// keys `side‖j` for `side` in 1..=n, each separator `[side + 1]`: the leaves
/// are LPIDs 1..=n and the root n + 1. The root's LPID.
fn wb_leaves(pool: &Pool<WbFile, StdPrimitives>, n: u8) -> Result<u64, StoreError> {
    let mut children = Vec::new();
    for side in 1..n {
        children.push((side_leaf(side, 10, 100)?, vec![side + 1]));
    }
    let shape = Shape::inner(children, side_leaf(n, 10, 100)?);
    build_wb(pool, &shape)
}

/// A page's cells, read through the pool.
fn wb_cells(pool: &Pool<WbFile, StdPrimitives>, x: u64) -> Result<Cells, StoreError> {
    cells_of(pool, x)
}

/// A leaf's cell count, read through the pool.
fn wb_count(pool: &Pool<WbFile, StdPrimitives>, x: u64) -> Result<usize, StoreError> {
    Ok(leaf_of(&cells_of(pool, x)?, "a leaf")?.len())
}

thread_local! {
    /// Whether the pool hook of `free_order_events` is running on this
    /// thread: its reads take the free-set lock and the page table again.
    static IN_HOOK: ThreadCell<bool> = const { ThreadCell::new(false) };
}

/// What the pool hook of `free_order_events` read at a firing.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Read {
    /// At `FreesetLocking`: whether LPID 2's entry is null and its frame freed.
    Locking(Result<bool, String>, Result<bool, String>),
    /// At `FreesetUnlocked`: whether LPID 2 is free.
    Unlocked(Result<bool, String>),
}

/// The free's copies through `write_guard` after a flip (card A-4b, Work 6;
/// §4.2 "Freeing": "Freeing an LPID is a mutation of the page and of its map
/// entry, both through `write_guard`, so image `k` keeps the page's
/// epoch-`k` content if the free happens in epoch `k+1`"). On a `WbFile`
/// pool, (a) a root over three leaves of 10 (LPIDs 1, 2, 3; root 4), all
/// dirty in epoch 1, their cells recorded; S1's flip makes epoch 2; `delete`
/// of leaf 1's first key: `Merged`, page 2 freed. Then `s1_checkpoint` and
/// `s2_tree_pages`: image 1 maps exactly {1, 2, 3, 4}, and each page's cells
/// are the recorded ones, the freed page 2's included; in memory the tree
/// holds the 29 entries and `leak_check` holds. (b) A root over two leaves
/// of 10 (root 3): the delete merges and collapses; image 1 maps {1, 2, 3}
/// with the recorded cells. The reserve holds 3 frames and each case makes
/// four copies (three pages and MapLeaf 0), so the last is made by a claim,
/// the path card A-7a built. No second flip. Mutant FREE-SKIPS-WRITE-GUARD
/// (`free::lpid` skips F1: image 1 lacks page 2).
#[test]
fn free_after_flip_copies_the_page() -> Result<(), StoreError> {
    for (leaves, collapse) in [(3u8, false), (2, true)] {
        let (file, pool) = wb_store().unwrap();
        let root = wb_leaves(&pool, leaves).unwrap();
        assert_eq!(root, u64::from(leaves) + 1, "the root is allocated last");
        let mut recorded = BTreeMap::new();
        for x in 1..=root {
            let p = pin_wb(&pool, lpid(x), &Hold::nothing()).unwrap();
            let g = p.latch_shared().unwrap();
            assert!(
                g.is_dirty() && g.content_epoch() == 1,
                "page {x} is dirty in epoch 1"
            );
            drop(g);
            drop(p);
            recorded.insert(x, wb_cells(&pool, x).unwrap());
        }
        assert_eq!(s1_flip(&pool).unwrap(), 2, "S1's flip");
        let steer = Steer::new();
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        is_removed(
            tree.delete(&side_key(0x01, 0).unwrap()),
            "the merging delete",
        );
        let mut want = vec![
            TreeEvent::PackReady {
                parent: root,
                left: 1,
                right: 2,
                outcome: PackOutcome::Merged,
            },
            TreeEvent::Freed { lpid: 2 },
        ];
        if collapse {
            want.push(TreeEvent::Freed { lpid: 1 });
            want.push(TreeEvent::RootCollapsed { child: 1 });
        }
        assert_eq!(pack_events(&steer.log()), want, "leaves {leaves}");
        let image = s1_checkpoint(&pool).unwrap();
        let pages: BTreeMap<u64, Vec<u8>> =
            s2_tree_pages(&file, image, &geometry(FANOUT).unwrap()).unwrap();
        assert_eq!(
            pages.keys().copied().collect::<Vec<_>>(),
            (1..=root).collect::<Vec<_>>(),
            "image 1 maps every page, the freed one included"
        );
        for (x, bytes) in &pages {
            assert_eq!(
                cells_in(bytes).unwrap(),
                *recorded.get(x).unwrap(),
                "image 1's page {x} holds its cells of epoch 1"
            );
        }
        let held: usize = pages_of(&pool, root)
            .unwrap()
            .into_iter()
            .map(|x| match wb_cells(&pool, x) {
                Ok(Cells::Leaf(list)) => list.len(),
                Ok(Cells::Inner(..)) => 0,
                Err(e) => panic!("page {x}: {e:?}"),
            })
            .sum();
        assert_eq!(held, usize::from(leaves) * 10 - 1, "the entries in memory");
        leak_check_wb(&pool, &[root]).unwrap();
        assert_eq!(pool.poison().class(), None, "the store is unmarked");
    }
    Ok(())
}

/// The free's order (card A-4b, Work 6; A-3a's OBL-5: "a freed page is
/// marked by `mark_freed` in the free's gated operation, after its entry is
/// set to unmapped and before its LPID becomes allocatable again"; §4.2: the
/// frame is left "freed and not dirty"). A merging `delete` on a `WbFile`
/// pool (a root over three leaves of 10; page 2 is the merged-away one); the
/// pool hook, guarded against its own re-entry (`lpid_is_free` takes the
/// same lock), records at each `FreesetLocking` whether `entry_of(2)` is
/// null and `frame_info(f).freed`, and at each `FreesetUnlocked`
/// `lpid_is_free(2)`. Pass: the record before the first "free" answer is
/// (null, freed). Mutants FREE-BEFORE-UNMAP (F5 before F2: the entry is
/// still mapped at the release's lock), FREE-LEAVES-DIRTY and
/// FREED-FRAME-WRITTEN (the frame is not freed when the bit is set).
#[test]
fn free_order_events() -> Result<(), StoreError> {
    let (_file, pool) = wb_store().unwrap();
    let pool = Arc::new(pool);
    let root = wb_leaves(&pool, 3).unwrap();
    let record: Arc<Mutex<Vec<Read>>> = Arc::new(Mutex::new(Vec::new()));
    let hook: Hook = {
        let pool = Arc::clone(&pool);
        let record = Arc::clone(&record);
        Arc::new(move |point, _key, _frame| {
            if IN_HOOK.with(|c| c.replace(true)) {
                return;
            }
            let read = match point {
                HookPoint::FreesetLocking => Some(Read::Locking(
                    pool.entry_of(2).map(|r| r.is_null()).map_err(said),
                    pool.frame_of(lpid(2))
                        .map_err(said)
                        .and_then(|f| f.ok_or_else(|| invalid("no frame holds page 2").to_string()))
                        .and_then(|f| pool.frame_info(f).map_err(said))
                        .map(|i| i.freed),
                )),
                HookPoint::FreesetUnlocked => {
                    Some(Read::Unlocked(pool.lpid_is_free(2).map_err(said)))
                }
                _ => None,
            };
            if let Some(read) = read {
                lock(&record).push(read);
            }
            IN_HOOK.with(|c| c.set(false));
        })
    };
    pool.set_hook(Some(hook));
    let tree = BTree::at(&pool, root);
    is_removed(
        tree.delete(&side_key(0x01, 0).unwrap()),
        "the merging delete",
    );
    pool.set_hook(None);
    let record = Arc::try_unwrap(record)
        .expect("the hook is gone")
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner);
    let freed_at = record
        .iter()
        .position(|r| matches!(r, Read::Unlocked(Ok(true))))
        .expect("LPID 2 was freed");
    assert!(
        !record[..freed_at].is_empty(),
        "a lock was taken before the release: {record:?}"
    );
    assert!(
        record[..freed_at]
            .iter()
            .any(|r| matches!(r, Read::Locking(..))),
        "a lock was taken before the release: {record:?}"
    );
    for read in &record[..freed_at] {
        match read {
            Read::Locking(nulled, freed) => assert_eq!(
                (nulled, freed),
                (&Ok(true), &Ok(true)),
                "before the free answer, the entry is null and the frame freed: {record:?}"
            ),
            // A round of the release that sets no bit yet (the bitmap's
            // growth): the LPID is not free.
            Read::Unlocked(is_free) => assert_eq!(is_free, &Ok(false), "{record:?}"),
        }
    }
    Ok(())
}

/// The tree's size check for `delete` (card A-4b, Work 7; A-2-F3; §3.2):
/// at every size of `btree_support::PS`, on an empty root leaf, a key of
/// exactly `K_MAX` bytes is `Absent` and nothing is poisoned; one byte more
/// is `Err(Invalid)` naming `K_MAX`, the class XX000, with no `GateAcquired`
/// fired: refused before the gate, through `fail_stop`. Mutant
/// DELETE-SIZE-CHECK-OFF.
#[test]
fn delete_size_checks_every_page_size() {
    for &ps in PS.iter() {
        let k_max = page::k_max(ps as usize);
        let (_file, pool) = store(ps, 34, FANOUT, 1).unwrap();
        let steer = Steer::new();
        let tree = BTree::create_with_hook(&pool, steer.hook()).unwrap();
        let at = entry::entry_key(&vec![0x41; k_max - 10], 5);
        assert_eq!(at.len(), k_max, "a key of exactly K_MAX bytes at {ps}");
        is_absent(tree.delete(&at), "at the bound, {ps} bytes");
        assert_eq!(pool.poison().class(), None, "nothing poisoned at {ps}");
        let over = entry::entry_key(&vec![0x41; k_max - 9], 5);
        assert_eq!(over.len(), k_max + 1);
        let before = steer.log().len();
        let err = tree.delete(&over).expect_err("a key past K_MAX is refused");
        assert!(
            matches!(&err, StoreError::Invalid(what) if what.contains("K_MAX")),
            "{err:?}"
        );
        assert_eq!(err.sqlstate(), Sqlstate::InternalError, "the class XX000");
        assert_eq!(pool.poison().class(), Some(Sqlstate::InternalError));
        assert!(
            !steer.log()[before..]
                .iter()
                .any(|e| matches!(e, TreeEvent::GateAcquired)),
            "no gate was taken at {ps}"
        );
    }
}

/// `delete` removes, and an absent key is nothing (card A-4b, Work 7; §9.1:
/// leaves hold entries with strictly ascending keys; §5.6: the gate is held
/// "from its first page mutation to its last"): a root leaf of three
/// entries; the middle one: `Removed`, `get` is `None`, one `FirstMutation`,
/// `GateReleased { mutated: true }`; again: `Absent`, no `FirstMutation`,
/// `mutated: false`; then the other two: the empty root leaf passes
/// `check()`.
#[test]
fn delete_removes_and_absent_is_nothing() {
    let (_file, pool) = store(4096, 34, FANOUT, 1).unwrap();
    let steer = Steer::new();
    let tree = BTree::create_with_hook(&pool, steer.hook()).unwrap();
    for u in 1..=3u64 {
        let value = live(&[u8::try_from(u).unwrap()]).unwrap();
        assert!(
            matches!(tree.insert(&ek(u, 5), &value, 0), Ok(Inserted::New)),
            "insert {u}"
        );
    }
    let count =
        |log: &[TreeEvent], event: fn(&TreeEvent) -> bool| log.iter().filter(|e| event(e)).count();
    let before = steer.log().len();
    is_removed(tree.delete(&ek(2, 5)), "");
    assert_eq!(tree.get(&ek(2, 5)).unwrap(), None, "the entry is gone");
    let log = steer.log()[before..].to_vec();
    assert_eq!(
        count(&log, |e| matches!(e, TreeEvent::FirstMutation)),
        1,
        "{log:?}"
    );
    assert_eq!(
        count(&log, |e| matches!(
            e,
            TreeEvent::GateReleased { mutated: true }
        )),
        1,
        "{log:?}"
    );
    assert!(!log.iter().any(|e| matches!(e, TreeEvent::Restart { .. })));
    let before = steer.log().len();
    is_absent(tree.delete(&ek(2, 5)), "the key is gone");
    let log = steer.log()[before..].to_vec();
    assert_eq!(
        count(&log, |e| matches!(e, TreeEvent::FirstMutation)),
        0,
        "{log:?}"
    );
    assert_eq!(
        count(&log, |e| matches!(
            e,
            TreeEvent::GateReleased { mutated: false }
        )),
        1,
        "{log:?}"
    );
    for u in [1u64, 3] {
        is_removed(tree.delete(&ek(u, 5)), "delete {u}");
        assert_eq!(tree.get(&ek(u, 5)).unwrap(), None);
    }
    let stats = tree.check().expect("the empty root leaf passes check");
    assert_eq!((stats.height, stats.pages), (1, 1));
    assert_eq!(pool.poison().class(), None, "nothing poisoned");
}

/// The delete's coupling (card A-4b, Work 7 and 4; §6.5 "Who calls pack": a
/// delete "may pack the affected leaf with its right neighbour, or its left
/// neighbour if it is the rightmost child, when `used < U/4`, while it still
/// holds the parent"; §6.2; A-0-F4: the structure): a root over `A` (21
/// cells of cost 100), `B` (20), `C` (10), `D` (30); the tree hook records
/// `pins_on(root)` at each `FirstMutation` and every `PackReady`. A delete
/// of `A`'s first key: root pins 0, no pack. Of `B`'s first: 1, no pack. Of
/// `C`'s first: 1, `PackReady { parent: root, left: C, right: D, outcome:
/// Redistributed { moved: 25 } }`, `C` 34 cells and `D` 5 (the right
/// neighbour, though a left one exists). Of `D`'s last key (its first keys
/// are in `C` now): 1, `PackReady { left: C, right: D, outcome: Full }`,
/// `D` 4 cells: the left neighbour of a right-most leaf. Mutants
/// DELETE-SAFE-LAX (at `B`, root pins 0), DELETE-PACK-LEFT-FIRST (at `C`:
/// `(B, C)` `Merged`), DELETE-NO-PACK (no `PackReady`).
#[test]
fn delete_coupling_keeps_the_parent_it_needs() {
    let pool = Arc::new(store(4096, 34, FANOUT, 1).unwrap().1);
    let root = build_tree(
        &pool,
        &Shape::inner(
            vec![
                (side_leaf(0x01, 21, 100).unwrap(), vec![0x02]),
                (side_leaf(0x02, 20, 100).unwrap(), vec![0x03]),
                (side_leaf(0x03, 10, 100).unwrap(), vec![0x04]),
            ],
            side_leaf(0x04, 30, 100).unwrap(),
        ),
    )
    .unwrap();
    assert_eq!(root, 5, "A, B, C, D, then the root");
    let (a, b, c, d) = (1u64, 2, 3, 4);
    let seen: Arc<Mutex<Coupled>> = Arc::new(Mutex::new(Vec::new()));
    let hook: TreeHook = {
        let pool = Arc::clone(&pool);
        let seen = Arc::clone(&seen);
        Arc::new(move |event: &TreeEvent| match event {
            TreeEvent::FirstMutation => {
                lock(&seen).push((None, pins_on(&pool, lpid(root)).unwrap()));
            }
            TreeEvent::PackReady { .. } => {
                lock(&seen).push((Some(event.clone()), pins_on(&pool, lpid(root)).unwrap()));
            }
            _ => {}
        })
    };
    let tree = BTree::at(&pool, root).with_hook(hook);
    let count = |x: u64| {
        leaf_of(&tree_cells(&pool, x).unwrap(), "a leaf")
            .unwrap()
            .len()
    };
    let take = || std::mem::take(&mut *lock(&seen));
    let ready = |outcome| TreeEvent::PackReady {
        parent: root,
        left: c,
        right: d,
        outcome,
    };
    is_removed(tree.delete(&side_key(0x01, 0).unwrap()), "");
    assert_eq!(
        take(),
        vec![(None, 0)],
        "at A the root is released: no pack"
    );
    assert_eq!(count(a), 20);
    is_removed(tree.delete(&side_key(0x02, 0).unwrap()), "");
    assert_eq!(take(), vec![(None, 1)], "at B the root is kept: no pack");
    assert_eq!(count(b), 19);
    is_removed(tree.delete(&side_key(0x03, 0).unwrap()), "");
    assert_eq!(
        take(),
        vec![
            (Some(ready(PackOutcome::Redistributed { moved: 25 })), 1),
            (None, 1)
        ],
        "at C the pack is with D, the right neighbour"
    );
    assert_eq!((count(c), count(d)), (34, 5));
    is_removed(tree.delete(&side_key(0x04, 29).unwrap()), "");
    assert_eq!(
        take(),
        vec![(Some(ready(PackOutcome::Full)), 1), (None, 1)],
        "at D the pack is with C, its left neighbour"
    );
    assert_eq!(count(d), 4);
    tree.check().unwrap();
    leak_check(&pool, std::slice::from_ref(&tree)).unwrap();
}

/// A cold neighbour restarts, and its cold pin lasts until the path holds it
/// (card A-4b, Work 7; §5.3: "An operation that needs a non-resident page
/// releases its latches, pins the page (loading it), and restarts from the
/// root"; §5.4's path term: the cold pin lasts "until the retry's descent
/// reaches or passes it"): a root over three leaves of 10 (1, 2, 3; root 4).
/// Two cases, each on a fresh store: a delete in leaf 1 (right neighbour 2)
/// and one in leaf 3 (left neighbour 2). `evict_all`, then the root, the
/// leaf and MapLeafs 0 and 1 reloaded, page 2 cold. Pass: exactly one
/// `Restart { cause: ColdPage(Lpid(2)), mutated: false }`, `Removed`,
/// `check()`, `leak_check`; and a pool hook reading `frame_info(f).pins` at
/// the first `Unpinned` of page 2 after `RestartPinned` sees 1, since the
/// cold pin goes only once the path holds the page. Under mutant
/// COLD-NEIGHBOUR-PIN-DROPPED (the restart's depth is the leaf's) it sees 0.
#[test]
fn delete_restarts_on_cold_neighbour() -> Result<(), StoreError> {
    for (side, leaf) in [(0x01u8, 1u64), (0x03, 3)] {
        let pool = Arc::new(store(4096, 34, FANOUT, 1).unwrap().1);
        let root = build_tree(
            &pool,
            &Shape::inner(
                vec![
                    (side_leaf(0x01, 10, 100).unwrap(), vec![0x02]),
                    (side_leaf(0x02, 10, 100).unwrap(), vec![0x03]),
                ],
                side_leaf(0x03, 10, 100).unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(root, 4, "the leaves 1, 2, 3, then the root");
        evict_all(&pool).unwrap();
        for key in [lpid(root), lpid(leaf), mapleaf(0), mapleaf(1)] {
            drop(pin_tree(&pool, key, &Hold::nothing()).unwrap());
        }
        assert!(pool.frame_of(lpid(2)).unwrap().is_none(), "page 2 is cold");
        let after_restart = Arc::new(AtomicBool::new(false));
        let pins: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let hook: Hook = {
            let pool = Arc::clone(&pool);
            let pins = Arc::clone(&pins);
            let after_restart = Arc::clone(&after_restart);
            Arc::new(move |point, key, frame| {
                if point == HookPoint::Unpinned
                    && key == lpid(2)
                    && after_restart.load(Ordering::SeqCst)
                {
                    lock(&pins).push(pool.frame_info(frame).unwrap().pins);
                }
            })
        };
        pool.set_hook(Some(hook));
        let steer = Steer::new();
        steer.restart_budget(4);
        let inner = steer.hook();
        let flag = Arc::clone(&after_restart);
        let tree_hook: TreeHook = Arc::new(move |event: &TreeEvent| {
            if matches!(event, TreeEvent::RestartPinned) {
                flag.store(true, Ordering::SeqCst);
            }
            inner(event);
        });
        let tree = BTree::at(&pool, root).with_hook(tree_hook);
        is_removed(
            tree.delete(&side_key(side, 0).unwrap()),
            "the delete in leaf {leaf}",
        );
        let pins = lock(&pins).clone();
        assert_eq!(
            pins.first(),
            Some(&1),
            "leaf {leaf}: at page 2's first Unpinned after RestartPinned the path holds it: {pins:?}"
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
            vec![RestartCause::ColdPage(lpid(2))],
            "leaf {leaf}: one restart, for the cold neighbour"
        );
        assert_eq!(steer.restarts(), 1, "leaf {leaf}");
        tree.check().unwrap();
        leak_check(&pool, std::slice::from_ref(&tree)).unwrap();
    }
    Ok(())
}

/// §15.1's row I-ROOT-STABLE at A-4b, root collapses (card A-4b, Work 8;
/// S-STORE §6.3: "when the root is an inner page with one child, copy the
/// child's content into the root and free the child"; "A tree's root LPID is
/// fixed when the tree is created and never changes"): a root over `L` (10
/// cells) and `R` (8); `delete` of a key of `L`: `Merged`, `RootCollapsed {
/// child: L }`; `root()` as before; the root page is a Leaf of the 17
/// remaining entries, each read by `get`; `height` 1; both LPIDs freed,
/// `leak_check`. Mutants ROOT-MOVES (its collapse form: the root's LPID is
/// freed and the child kept), COLLAPSE-KEEPS-CHILD (the child copied and
/// nothing freed).
#[test]
fn row_i_root_stable_collapse() -> Result<(), StoreError> {
    let (_file, pool) = store(4096, 34, FANOUT, 1).unwrap();
    let l = build_tree(&pool, &side_leaf(0x01, 10, 100).unwrap()).unwrap();
    let r = build_tree(&pool, &side_leaf(0x02, 8, 100).unwrap()).unwrap();
    let root = btree_support::build_inner_over(&pool, &[(l, vec![0x02])], r).unwrap();
    assert_eq!((l, r, root), (1, 2, 3));
    let mut all = leaf_of(&tree_cells(&pool, l).unwrap(), "L").unwrap();
    all.extend(leaf_of(&tree_cells(&pool, r).unwrap(), "R").unwrap());
    let gone = side_key(0x01, 0).unwrap();
    let want: Vec<(Vec<u8>, Vec<u8>)> = all.iter().filter(|(k, _)| *k != gone).cloned().collect();
    assert_eq!(want.len(), 17);
    let steer = Steer::new();
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    is_removed(tree.delete(&gone), "");
    assert_eq!(
        pack_events(&steer.log()),
        vec![
            TreeEvent::PackReady {
                parent: root,
                left: l,
                right: r,
                outcome: PackOutcome::Merged,
            },
            TreeEvent::Freed { lpid: r },
            TreeEvent::Freed { lpid: l },
            TreeEvent::RootCollapsed { child: l },
        ],
        "the merge, the two frees, then the collapse"
    );
    assert_eq!(tree.root(), root, "the root LPID as before");
    assert_eq!(
        leaf_of(&tree_cells(&pool, root).unwrap(), "the root").unwrap(),
        want,
        "the root page is a Leaf of the 17 remaining entries"
    );
    for (key, value) in &want {
        answers(tree.get(key), Some(value.clone()), "read by get");
    }
    let stats = tree.check().unwrap();
    assert_eq!((stats.height, stats.pages), (1, 1), "height 1");
    assert_eq!(tree.pages().unwrap(), vec![root]);
    assert!(pool.lpid_is_free(l).unwrap(), "L is freed");
    assert!(pool.lpid_is_free(r).unwrap(), "R is freed");
    assert!(!pool.lpid_is_free(root).unwrap(), "the root is not freed");
    leak_check(&pool, std::slice::from_ref(&tree)).unwrap();
    Ok(())
}

/// §15.1's row I-LPID-EXACT at A-4b, S2 (card A-4b, Work 10; §15: "mapped
/// LPIDs = reachable pages; no leak on pack"; §4.2 "Freeing": "no eviction
/// ... ever writes [a freed frame], since that write would map the freed LPID
/// again"). `store_at_floor(34, FANOUT, 1, 3)`; a root (4) over `L1` (10
/// cells of cost 100), `L2` (10), `L3` (26). Twelve deletes, each `Removed`:
///
/// | Delete | The pack | Cells after |
/// |---|---|---|
/// | 1: `L1`'s 1st key | `(1, 2)` `Merged`, `Freed { 2 }` | 19, 26 |
/// | 2–9: `L1`'s 2nd to 9th | none | 11, 26 |
/// | 10: `L1`'s 10th | `(1, 3)` `Redistributed { moved: 24 }` | 34, 2 |
/// | 11: the tree's last key | `(1, 3)` `Full` | 34, 1 |
/// | 12: the tree's last key | `(1, 3)` `Merged`, `Freed { 3 }`, `Freed { 1 }`, `RootCollapsed { child: 1 }` | the root, a leaf of 34 |
///
/// After each delete: its `PackReady`, `Freed` and `RootCollapsed` events
/// are the row's, in order; `check()`; `leak_check`; the mapped LPIDs
/// (`entry_of(x)` non-null for `x < next_lpid`) together with the dirty
/// pages that have no home yet are exactly `pages_of(root)`. After deletes
/// 1, 10 and 12: `evict_everything`, during which no `EvictWrite` names a
/// freed LPID, and then the mapped LPIDs alone equal `pages_of(root)`. At
/// the end `s1_flip`, `s1_checkpoint`, `s2_tree_pages`: the image's mapped
/// set is `pages_of(root)` and its cells are the tree's. Mutants
/// LEAK-ON-PACK, FREED-FRAME-WRITTEN (its eviction half), MERGE-KEEPS-LEFT-SEP
/// (delete 1's `check()`: `L` now holds keys at or above `sepP`),
/// DELETE-NO-PACK.
#[test]
fn row_i_lpid_exact_s2() -> Result<(), StoreError> {
    let (file, pool) = wb_store().unwrap();
    let pool = Arc::new(pool);
    let root = build_wb(
        &pool,
        &Shape::inner(
            vec![
                (side_leaf(0x01, 10, 100).unwrap(), vec![0x02]),
                (side_leaf(0x02, 10, 100).unwrap(), vec![0x03]),
            ],
            side_leaf(0x03, 26, 100).unwrap(),
        ),
    )
    .unwrap();
    assert_eq!(root, 4, "L1, L2, L3, then the root");
    let (l1, l3) = (1u64, 3);
    let evict_writes: Arc<Mutex<Vec<PageKey>>> = Arc::new(Mutex::new(Vec::new()));
    let hook: Hook = {
        let writes = Arc::clone(&evict_writes);
        Arc::new(move |point, key, _frame| {
            if point == HookPoint::EvictWrite {
                lock(&writes).push(key);
            }
        })
    };
    pool.set_hook(Some(hook));
    let steer = Steer::new();
    steer.restart_budget(64);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let ready = |right: u64, outcome| TreeEvent::PackReady {
        parent: root,
        left: l1,
        right,
        outcome,
    };
    let freed = |x: u64| TreeEvent::Freed { lpid: x };
    // Each row: the key, the pack events, the cells of L1 and L3 after, the
    // LPIDs freed so far, and whether everything is evicted afterwards.
    let mut rows: Vec<Row> = Vec::new();
    rows.push((
        side_key(0x01, 0).unwrap(),
        vec![ready(2, PackOutcome::Merged), freed(2)],
        (19, 26),
        vec![2],
        true,
    ));
    for j in 1..=9usize {
        rows.push((
            side_key(0x01, j).unwrap(),
            vec![],
            (19 - j, 26),
            vec![2],
            j == 9,
        ));
    }
    rows.last_mut().unwrap().1 = vec![ready(l3, PackOutcome::Redistributed { moved: 24 })];
    rows.last_mut().unwrap().2 = (34, 2);
    rows.push((
        side_key(0x03, 25).unwrap(),
        vec![ready(l3, PackOutcome::Full)],
        (34, 1),
        vec![2],
        false,
    ));
    rows.push((
        side_key(0x03, 24).unwrap(),
        vec![
            ready(l3, PackOutcome::Merged),
            freed(l3),
            freed(l1),
            TreeEvent::RootCollapsed { child: l1 },
        ],
        (34, 0),
        vec![1, 2, 3],
        true,
    ));
    assert_eq!(rows.len(), 12, "twelve deletes");
    let reach = |pool: &Pool<WbFile, StdPrimitives>| -> Result<BTreeSet<u64>, StoreError> {
        Ok(pages_of(pool, root)?.into_iter().collect())
    };
    for (n, (key, events, after, freed_so_far, evict)) in rows.into_iter().enumerate() {
        let before = steer.log().len();
        let writes_before = lock(&evict_writes).len();
        is_removed(tree.delete(&key), &format!("delete {}", n + 1));
        assert_eq!(
            pack_events(&steer.log()[before..]),
            events,
            "delete {}",
            n + 1
        );
        tree.check().expect("the tree checks");
        leak_check_wb(&pool, &[root]).expect("no leak");
        let mut live = mapped(&pool).unwrap();
        live.extend(homeless_dirty(&pool).unwrap());
        assert_eq!(
            live,
            reach(&pool).unwrap(),
            "delete {}: the mapped LPIDs and the homeless dirty pages are the tree's",
            n + 1
        );
        if n + 1 == 12 {
            assert_eq!(wb_count(&pool, root).unwrap(), 34, "the root, a leaf of 34");
            assert_eq!(tree.pages().unwrap(), vec![root]);
        } else {
            assert_eq!(
                (wb_count(&pool, l1).unwrap(), wb_count(&pool, l3).unwrap()),
                after,
                "delete {}",
                n + 1
            );
        }
        if evict {
            evict_everything(&pool).unwrap();
            let wrote = lock(&evict_writes).clone()[writes_before..].to_vec();
            assert!(
                wrote
                    .iter()
                    .all(|key| !freed_so_far.iter().any(|x| *key == lpid(*x))),
                "delete {}: an eviction wrote a freed page: {wrote:?}",
                n + 1
            );
            assert!(
                !wrote.is_empty(),
                "delete {}: pages were dirty to write",
                n + 1
            );
            assert_eq!(
                mapped(&pool).unwrap(),
                reach(&pool).unwrap(),
                "delete {}: the mapped LPIDs alone, after the eviction",
                n + 1
            );
        }
    }
    pool.set_hook(None);
    assert_eq!(s1_flip(&pool).unwrap(), 2, "S1's flip");
    let image = s1_checkpoint(&pool).unwrap();
    let pages: BTreeMap<u64, Vec<u8>> =
        s2_tree_pages(&file, image, &geometry(FANOUT).unwrap()).unwrap();
    assert_eq!(
        pages.keys().copied().collect::<Vec<_>>(),
        pages_of(&pool, root).unwrap(),
        "the image's mapped set is the tree's"
    );
    for (x, bytes) in &pages {
        assert_eq!(
            cells_in(bytes).unwrap(),
            wb_cells(&pool, *x).unwrap(),
            "the image's page {x} holds the tree's cells"
        );
    }
    assert_eq!(pages.len(), 1, "the root alone");
    Ok(())
}

/// I-LINK-ATOMIC: an LPID is "unmapped in the same gated operation that
/// removes its last, after removing it" (card A-4b, Work 10; §5.6; §15).
/// `store_at_floor(70, FANOUT, 3, 3)`, the controller `Ctl`; a root over
/// three leaves of 10, everything evicted, then every page and MapLeafs 0
/// and 1 reloaded clean. Thread D makes one merging delete; thread F,
/// started at D's first `GateReleased`, runs `s1_flip`; record, release,
/// join, then assert. First the log (`Ctl::log`): D's tree events are
/// exactly one `GateAcquired`, one `Freed { lpid: 2 }` before the one
/// `GateReleased { mutated: true }`, and no `Restart`. Under the mutant
/// there are two `GateAcquired` and the `Freed` follows the first
/// `GateReleased`, whichever thread wins the gate. Then `s1_checkpoint`:
/// image 1 maps exactly `pages_of(root)`. Mutant FREE-OUTSIDE-OP (a merged
/// page is freed by a second gated operation after the pack's).
#[test]
fn t_free_in_the_pack_s_operation() -> Result<(), StoreError> {
    let (file, pool) = store_wb_at_floor::<StdPrimitives>(70, FANOUT, 3, 3).unwrap();
    let pool = Arc::new(pool);
    let root = wb_leaves(&pool, 3).unwrap();
    assert_eq!(root, 4);
    evict_everything(&pool).unwrap();
    for x in 1..=root {
        reload(&pool, lpid(x)).unwrap();
    }
    for m in 0..=1 {
        reload(&pool, mapleaf(m)).unwrap();
    }
    let ctl = Ctl::new(btree_wb_support::tag).unwrap();
    ctl.pause_when("D released", |msg| {
        matches!(
            msg,
            Msg::Tree {
                event: TreeEvent::GateReleased { .. },
                ..
            }
        )
    })
    .unwrap();
    let tree = BTree::at(&pool, root).with_hook(ctl.tree_hook());
    let key = side_key(0x01, 0).unwrap();
    let (d_out, f_out, arrived) = thread::scope(|s| {
        let d = spawn_wb(s, &ctl, Tag::A, || tree.delete(&key));
        // D's first `GateReleased`: it holds the gate and no latch.
        let seen = ctl.next_event().unwrap();
        let arrived = matches!(&seen, Seen::Arrived("D released", _));
        let f = spawn_wb(s, &ctl, Tag::Flip, || s1_flip(&pool));
        ctl.release("D released").unwrap();
        let (mut d_done, mut f_done) = (false, false);
        while !(d_done && f_done) {
            match ctl.next_event().unwrap() {
                Seen::Done(Tag::A) => d_done = true,
                Seen::Done(Tag::Flip) => f_done = true,
                Seen::Disconnected => break,
                _ => {}
            }
        }
        ctl.release_all().unwrap();
        (d.join().unwrap(), f.join().unwrap(), arrived)
    });
    assert!(arrived, "D paused at its first GateReleased");
    is_removed(d_out, "D's delete");
    assert_eq!(f_out.map_err(said), Ok(2), "F's flip made epoch 2");
    let log = ctl.log().unwrap();
    let events: Vec<TreeEvent> = log.iter().filter_map(|m| m.tree().cloned()).collect();
    assert_eq!(
        events,
        vec![
            TreeEvent::GateAcquired,
            TreeEvent::PackReady {
                parent: root,
                left: 1,
                right: 2,
                outcome: PackOutcome::Merged,
            },
            TreeEvent::FirstMutation,
            TreeEvent::Freed { lpid: 2 },
            TreeEvent::GateReleased { mutated: true },
        ],
        "the free is in the pack's operation: one gate, the Freed before its release, no Restart"
    );
    let image = s1_checkpoint(&pool).unwrap();
    let pages = s2_tree_pages(&file, image, &geometry(FANOUT).unwrap()).unwrap();
    assert_eq!(
        pages.keys().copied().collect::<BTreeSet<u64>>(),
        pages_of(&pool, root).unwrap().into_iter().collect(),
        "image 1 maps exactly the tree's pages"
    );
    Ok(())
}

/// §5.6 "Restart": "whatever it would otherwise read under an inner page's
/// exclusive latch (§5.3), such as the MapLeaf of an LPID it frees, it pins
/// before that mutation" (card A-4b, Work 10). `store_at_floor(34, FANOUT,
/// 1, 3)`; a root (9) over eight leaves of 10 (1 to 8): at fanout 4 leaf 3
/// lies under MapLeaf 0, leaf 4 under MapLeaf 1, the root under MapLeaf 2.
/// Everything evicted; the root, leaves 3 and 4 and MapLeafs 0 and 2
/// reloaded, MapLeaf 1 evicted again. A delete in leaf 3 (merging leaf 4):
/// exactly one `Restart { cause: ColdMapLeaf(1), mutated: false }`,
/// `Removed`, page 4 freed, `leak_check`. Mutant
/// DELETE-RESTART-AFTER-MUTATION (the MapLeaf of the page to be freed is
/// pinned after the first mutation: the free's `write_guard` finds it cold,
/// `Internal`, and poisons the store).
#[test]
fn t_delete_pins_freed_mapleaf_first() -> Result<(), StoreError> {
    let (_file, pool) = wb_store().unwrap();
    let root = wb_leaves(&pool, 8).unwrap();
    assert_eq!(root, 9, "eight leaves, then the root");
    evict_everything(&pool).unwrap();
    for key in [lpid(root), lpid(3), lpid(4), mapleaf(0), mapleaf(2)] {
        reload(&pool, key).unwrap();
    }
    evict_out(&pool, mapleaf(1)).expect("MapLeaf 1 is evicted again");
    assert!(
        pool.frame_of(mapleaf(1)).unwrap().is_none(),
        "MapLeaf 1 is cold"
    );
    let steer = Steer::new();
    steer.restart_budget(8);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    is_removed(
        tree.delete(&side_key(0x03, 0).unwrap()),
        "the delete in leaf 3 merges leaf 4",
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
        vec![RestartCause::ColdMapLeaf(1)],
        "one restart, for the freed page's MapLeaf"
    );
    assert!(
        steer
            .log()
            .iter()
            .any(|e| matches!(e, TreeEvent::Freed { lpid: 4 })),
        "page 4 is freed"
    );
    assert!(pool.lpid_is_free(4).unwrap(), "LPID 4 is free");
    tree.check().unwrap();
    leak_check_wb(&pool, &[root]).unwrap();
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
    Ok(())
}

// ---------------------------------------------- card A-4b-F1's helpers and tests

/// `side_leaf(side, n, 100)`'s `n` cells and one more of `cost` bytes, of
/// user key `side‖n`, the leaf's largest key: a leaf whose `used` is
/// `100·n + cost` (S-STORE §1: "the bytes of p's live cells plus its slot
/// array"), so that a fixture sets `used` to the byte. A cell of `cost`
/// bytes is exact whatever its key's length ([`cell`]).
fn side_leaf_plus(side: u8, n: usize, cost: usize) -> Result<Shape, StoreError> {
    let mut cells = Vec::with_capacity(n + 1);
    for j in 0..n {
        cells.push(cell(&[side, byte(j)?], 100)?);
    }
    cells.push(cell(&[side, byte(n)?], cost)?);
    Ok(Shape::leaf(cells))
}

/// `used(p)`, written here from S-STORE §1's sentence ("the bytes of p's
/// live cells plus its slot array") over `page`'s readers and never from
/// `pack.rs`: the file's `U` less the page's free bytes and less its hole
/// bytes, the form of `pack::used`.
fn own_used(bytes: &[u8]) -> Result<usize, StoreError> {
    Ok(U.saturating_sub(page::free_bytes(bytes)?)
        .saturating_sub(page::hole_bytes(bytes)?))
}

/// S-STORE §6.5's fit for an inner redistribute ("Inner pages (a rotation
/// through `P`)": "Moving `k` children brings down `P`'s separator and
/// `R`'s first `k − 1` separators ... The fits test is on `P`'s
/// separator"), written here from that sentence and taken from neither
/// `page` nor `pack`: the largest `k` with `used_l`, `P`'s separator of
/// `sep_p_len` bytes and `R`'s first `k − 1` separators, of `lens` bytes,
/// within `budget`, an inner cell costing `14 + seplen`. So every `k` up to
/// `lens.len()` when each fits.
fn own_inner_k(used_l: usize, sep_p_len: usize, lens: &[usize], budget: usize) -> usize {
    let mut acc = used_l + 14 + sep_p_len;
    let mut k = 0usize;
    while k < lens.len() {
        if k >= 1 {
            acc += 14 + lens[k - 1];
        }
        if acc > budget {
            break;
        }
        k += 1;
    }
    k
}

/// A plain delete and a redistribute after a flip keep image 1's epoch-1
/// content of every page they change (card A-4b-F1, verdict A-4b's
/// follow-up A-4b-F1; S-STORE §5.6: "`write_guard(frame)` is the only way
/// to mutate a page"; "It copies only if the frame's content epoch `< e`
/// ... In that case it first copies the bytes into an epoch-copy frame";
/// §13: "Pages created or mutated only after the flip are not part of the
/// image"). On a `WbFile` pool, two cases, each on a fresh store, a root
/// (3) over two leaves: (a) 20 and 20 cells of cost 100, where the delete
/// of `L`'s first key makes no `PackReady`; (b) 10 and 30, where it makes
/// `PackReady { parent: 3, left: 1, right: 2, outcome: Redistributed {
/// moved: 25 } }` and changes `L`, `R` and `P`. Every page is dirty in
/// epoch 1 when its cells are recorded; S1's flip makes epoch 2; the
/// delete changes its pages in epoch 2, each through `write_guard`. After
/// it, `s1_checkpoint` and `s2_tree_pages`: image 1 maps exactly {1, 2, 3}
/// and each page holds its recorded cells of epoch 1; `leak_check` holds.
/// Mutants G1-REDIST-R-NO-COPY (a redistribute's `R` marked dirty without
/// `write_guard`: case (b) maps `[1, 3]`) and G2-REMOVE-NO-COPY (a delete
/// with no pack marks its leaf dirty without `write_guard`: case (a) maps
/// `[2, 3]`).
#[test]
fn plain_delete_and_redistribute_after_flip_copy() {
    for (n_a, n_b, want) in [
        (20usize, 20usize, None),
        (10, 30, Some(PackOutcome::Redistributed { moved: 25 })),
    ] {
        let (file, pool) = wb_store().unwrap();
        let shape = Shape::inner(
            vec![(side_leaf(0x01, n_a, 100).unwrap(), vec![0x02])],
            side_leaf(0x02, n_b, 100).unwrap(),
        );
        let root = build_wb(&pool, &shape).unwrap();
        assert_eq!(root, 3);
        let mut recorded = BTreeMap::new();
        for x in 1..=root {
            let p = pin_wb(&pool, lpid(x), &Hold::nothing()).unwrap();
            let g = p.latch_shared().unwrap();
            assert!(
                g.is_dirty() && g.content_epoch() == 1,
                "({n_a}, {n_b}): page {x} is dirty in epoch 1"
            );
            drop(g);
            drop(p);
            recorded.insert(x, wb_cells(&pool, x).unwrap());
        }
        assert_eq!(s1_flip(&pool).unwrap(), 2, "S1's flip");
        let steer = Steer::new();
        let tree = BTree::at(&pool, root).with_hook(steer.hook());
        is_removed(tree.delete(&side_key(0x01, 0).unwrap()), "the delete");
        let packs: Vec<_> = pack_events(&steer.log());
        match want {
            None => assert!(packs.is_empty(), "no pack: {packs:?}"),
            Some(o) => assert_eq!(
                packs,
                vec![TreeEvent::PackReady {
                    parent: root,
                    left: 1,
                    right: 2,
                    outcome: o
                }]
            ),
        }
        let image = s1_checkpoint(&pool).unwrap();
        let pages: BTreeMap<u64, Vec<u8>> =
            s2_tree_pages(&file, image, &geometry(FANOUT).unwrap()).unwrap();
        assert_eq!(
            pages.keys().copied().collect::<Vec<_>>(),
            vec![1, 2, 3],
            "({n_a}, {n_b})"
        );
        for (x, bytes) in &pages {
            assert_eq!(
                cells_in(bytes).unwrap(),
                *recorded.get(x).unwrap(),
                "({n_a}, {n_b}): image 1's page {x} holds its cells of epoch 1"
            );
        }
        leak_check_wb(&pool, &[root]).unwrap();
    }
}

/// S-STORE §6.5's inner rotation with `R`'s separators of unequal lengths
/// (card A-4b-F1, verdict A-4b's follow-up A-4b-F2 (a); "Inner pages (a
/// rotation through `P`)": "Moving `k` children brings down `P`'s separator
/// and `R`'s first `k − 1` separators, together with `R`'s first `k` child
/// pointers. `R`'s `k`-th separator rises into `P` in its place. The fits
/// test is on `P`'s separator"; §15.1's row I-PACK at A-4b).
/// `row_i_pack_inner`'s form on a `TreeFile` pool: a root over inner pages
/// `L` (104 cells of cost 30, `used` 3120) and `R` (12 cells), the leaves as
/// that test makes them, `P`'s separator 16 bytes; and `R`'s separator `i`
/// is `o(106 + i)` filled with `0x01` to the length the row names, one of
/// 300 bytes among sixteen: row A, 300 then eleven of 16; row B, 16, 300,
/// then ten of 16. `pack_for_tests(leaf 0's key, 2)`. The fit is written
/// here (`own_inner_k`): the sums start at 3150 = 3120 + 14 + 16; in A the
/// second child would bring down the 300-byte separator (3464 > 3444), so
/// `k` is 1; in B the second brings a 16-byte one (3180) and the third
/// would bring the 300-byte one (3494 > 3444), so `k` is 2. Pass: the
/// outcome; §6.5's cell lists, the 300-byte separator risen into `P`; `L`
/// within the budget, 3150 in A and 3180 in B; every leaf's key reads,
/// `check()`, `leak_check`. Mutant G4-INNER-FIT-INDEX (the fit adds `R`'s
/// separator `k`, not `k − 1`: A answers `moved: 10` and B `moved: 1`).
#[test]
fn row_i_pack_inner_unequal_separators() -> Result<(), StoreError> {
    let cost = 30usize;
    let budget = page::usable(4096) * 85 / 100;
    assert_eq!(budget, 3444, "F_PACK·U at 4096 bytes");
    let leaf = |j: usize| -> Result<Shape, StoreError> {
        Ok(Shape::leaf(vec![cell(&leaf_user(j)?, cost)?]))
    };
    for (name, lens, want, l_after) in [
        (
            "A",
            vec![300usize, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16],
            1usize,
            3150usize,
        ),
        (
            "B",
            vec![16, 300, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16],
            2,
            3180,
        ),
    ] {
        let pool = tree_store()?;
        let (n_l, n_r) = (104usize, 12usize);
        let leaves = n_l + n_r + 2;
        // L's cells separate leaves 0..=nL; the root's separator, leaf nL + 1.
        let mut l_list = Vec::new();
        for j in 1..=n_l {
            l_list.push((leaf(j - 1)?, sep_before(j)?));
        }
        let l_shape = Shape::inner(l_list, leaf(n_l)?);
        // R's cell i separates leaves nL + 1 + i and nL + 2 + i: the
        // separator before the latter, `o(nL + 2 + i)`, of `lens[i]` bytes.
        let sep = |i: usize| -> Result<Vec<u8>, StoreError> {
            let m = n_l + 2 + i;
            let mut s = vec![0x01; lens[i]];
            s[0] = 1 + byte(m)? / 200;
            s[1] = 1 + byte(m)? % 200;
            Ok(s)
        };
        let mut r_list = Vec::new();
        for i in 0..n_r {
            r_list.push((leaf(n_l + 1 + i)?, sep(i)?));
        }
        let r_shape = Shape::inner(r_list, leaf(n_l + n_r + 1)?);
        let root = build_tree(
            &pool,
            &Shape::inner(vec![(l_shape, sep_before(n_l + 1)?)], r_shape),
        )?;
        let Cells::Inner(p_cells, p_right) = tree_cells(&pool, root)? else {
            panic!("the root is an Inner page");
        };
        assert_eq!(p_cells.len(), 1, "row {name}: the root over L and R");
        let (l, r) = (p_cells[0].0, p_right);
        let (Cells::Inner(l_cells, l_right), Cells::Inner(r_cells, r_right)) =
            (tree_cells(&pool, l)?, tree_cells(&pool, r)?)
        else {
            panic!("L and R are Inner pages");
        };
        assert_eq!(
            (l_cells.len(), r_cells.len()),
            (n_l, n_r),
            "row {name}: L's and R's cells before"
        );
        assert_eq!(
            r_cells.iter().map(|(_, s)| s.len()).collect::<Vec<_>>(),
            lens,
            "row {name}: R's separators, as built"
        );
        let case = format!("row {name}");
        let used_l = own_used(&tree_bytes(&pool, l)?)?;
        assert_eq!(used_l, 3120, "{case}: L before, 104 × 30");
        let sep_p = p_cells[0].1.clone();
        assert_eq!(sep_p.len(), 16, "{case}: P's separator");
        assert_eq!(
            own_inner_k(used_l, sep_p.len(), &lens, budget),
            want,
            "{case}: §6.5's fit, written here"
        );
        let tree = BTree::at(&pool, root);
        let out = tree.pack_for_tests(&cell(&leaf_user(0)?, cost)?.key, 2)?;
        assert_eq!(out, PackOutcome::Redistributed { moved: want }, "{case}");
        let riser = r_cells[want - 1].clone();
        let mut l_want = l_cells.clone();
        l_want.push((l_right, sep_p));
        l_want.extend(r_cells[..want - 1].iter().cloned());
        assert_eq!(
            tree_cells(&pool, l)?,
            Cells::Inner(l_want, riser.0),
            "{case}: L after the redistribute"
        );
        assert_eq!(
            tree_cells(&pool, r)?,
            Cells::Inner(r_cells[want..].to_vec(), r_right),
            "{case}: R after the redistribute"
        );
        assert_eq!(
            riser.1.len(),
            300,
            "{case}: the riser is the long separator"
        );
        assert_eq!(
            tree_cells(&pool, root)?,
            Cells::Inner(vec![(l, riser.1)], r),
            "{case}: R's k-th separator rose into P"
        );
        assert_eq!(
            own_used(&tree_bytes(&pool, l)?)?,
            l_after,
            "{case}: L after is within the budget"
        );
        for j in 0..leaves {
            let c = cell(&leaf_user(j)?, cost)?;
            answers(
                tree.get(&c.key),
                Some(c.value),
                &format!("{case}: leaf {j}'s key reads after the pack"),
            );
        }
        tree.check().unwrap();
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    Ok(())
}

/// A delete packs a leaf below `U/4`, not at it (card A-4b-F1, verdict
/// A-4b's follow-up A-4b-F2 (b); S-STORE §6.5 "Who calls pack": a delete
/// "may pack the affected leaf with its right neighbour ... when `used <
/// U/4`, while it still holds the parent"). On a `TreeFile` pool, two rows,
/// each on a fresh store: a root (3) over `L` (`side_leaf_plus(0x01, 10,
/// tail)`: 10 cells of cost 100 and one of `tail` bytes) and `R`
/// (`side_leaf(0x02, 10, 100)`); the tree hook records the root's pins at
/// each `FirstMutation` and `PackReady`; the key is `L`'s first cell, of
/// 100 bytes. Every `used` is read here from the page's own bytes
/// (`own_used`), never from `pack.rs`. With `tail` 113, `L` before is 1113
/// and the copy with the removal made is 1013, exactly `U/4`: no pack is
/// due. The record is `[(None, 1)]` (the parent held, since 1113 − 1013 =
/// 100 is under `U/4`); `pages()` is `[1, 2, 3]`; page 1 is a Leaf of the
/// 10 other cells; `(height, pages)` is `(2, 3)`. With `tail` 112, the copy
/// is 1012, one byte under: `PackReady { parent: 3, left: 1, right: 2,
/// outcome: Merged }` at root pins 1, then the removal at 1; `pages()` is
/// `[3]`, since 1012 + 1000 = 2012 merges and the root is left one child;
/// the root is a Leaf of the 20 cells; `(height, pages)` is `(1, 1)`.
/// Always `check()` and `leak_check`. Mutant G6-DUE-LE (D5's `due` at `used
/// ≤ U/4`: the 113 row reads the 112 column).
#[test]
fn delete_is_due_below_the_quarter_not_at_it() -> Result<(), StoreError> {
    let (quarter, max_cost) = (page::usable(4096) / 4, page::max_leaf_cost(4096));
    assert_eq!((quarter, max_cost), (1013, 1013), "U/4 and Q at 4096 bytes");
    let ready = |outcome| TreeEvent::PackReady {
        parent: 3,
        left: 1,
        right: 2,
        outcome,
    };
    for (tail, due, l_before, copy_used, headroom) in [
        (113usize, false, 1113usize, 1013usize, 100usize),
        (112, true, 1112, 1012, 99),
    ] {
        let pool = Arc::new(tree_store()?);
        let root = build_tree(
            &pool,
            &Shape::inner(
                vec![(side_leaf_plus(0x01, 10, tail)?, vec![0x02])],
                side_leaf(0x02, 10, 100)?,
            ),
        )?;
        assert_eq!(root, 3, "tail {tail}: L, R, then the root");
        let (l, r) = (1u64, 2);
        let key = side_key(0x01, 0)?;
        let l_cells = leaf_of(&tree_cells(&pool, l)?, "L")?;
        let r_cells = leaf_of(&tree_cells(&pool, r)?, "R")?;
        assert_eq!(
            (l_cells.len(), r_cells.len()),
            (11, 10),
            "tail {tail}: L's and R's cells before"
        );
        assert_eq!(l_cells[0].0, key, "tail {tail}: the key is L's first cell");
        assert_eq!(
            own_used(&tree_bytes(&pool, l)?)?,
            l_before,
            "tail {tail}: L before"
        );
        // D4 on a copy, as `delete` makes it: the removal, then `used`.
        let mut copy = tree_bytes(&pool, l)?;
        let Ok(pos) = page::leaf_find(&copy, &key)? else {
            panic!("tail {tail}: the key is not in L");
        };
        page::leaf_remove(&mut copy, pos)?;
        assert_eq!(
            own_used(&copy)?,
            copy_used,
            "tail {tail}: L's copy with the removal made"
        );
        assert_eq!(
            (max_cost, l_before - max_cost),
            (1013, headroom),
            "tail {tail}: Q, and L before less it"
        );
        let seen: Arc<Mutex<Coupled>> = Arc::new(Mutex::new(Vec::new()));
        let hook: TreeHook = {
            let pool = Arc::clone(&pool);
            let seen = Arc::clone(&seen);
            Arc::new(move |event: &TreeEvent| match event {
                TreeEvent::FirstMutation => {
                    lock(&seen).push((None, pins_on(&pool, lpid(root)).unwrap()));
                }
                TreeEvent::PackReady { .. } => {
                    lock(&seen).push((Some(event.clone()), pins_on(&pool, lpid(root)).unwrap()));
                }
                _ => {}
            })
        };
        let tree = BTree::at(&pool, root).with_hook(hook);
        let take = || std::mem::take(&mut *lock(&seen));
        is_removed(tree.delete(&key), &format!("tail {tail}: the delete"));
        let mut l_after = l_cells[1..].to_vec();
        if due {
            assert_eq!(
                take(),
                vec![(Some(ready(PackOutcome::Merged)), 1), (None, 1)],
                "tail {tail}: the pack with R, then the removal, the parent held"
            );
            assert_eq!(
                tree.pages()?,
                vec![root],
                "tail {tail}: the merge and the collapse leave the root alone"
            );
            l_after.extend(r_cells.iter().cloned());
            assert_eq!(
                tree_cells(&pool, root)?,
                Cells::Leaf(l_after),
                "tail {tail}: the root is a Leaf of the 20 cells"
            );
            let stats = tree.check().unwrap();
            assert_eq!(
                (stats.height, stats.pages),
                (1, 1),
                "tail {tail}: the root, a leaf"
            );
        } else {
            assert_eq!(
                take(),
                vec![(None, 1)],
                "tail {tail}: no pack; the parent held"
            );
            assert_eq!(
                tree.pages()?,
                vec![l, r, root],
                "tail {tail}: the three pages"
            );
            assert_eq!(
                tree_cells(&pool, l)?,
                Cells::Leaf(l_after),
                "tail {tail}: page 1 is a Leaf of the 10 other cells"
            );
            let stats = tree.check().unwrap();
            assert_eq!(
                (stats.height, stats.pages),
                (2, 3),
                "tail {tail}: the root over two leaves"
            );
        }
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    Ok(())
}

/// A delete keeps the leaf's parent only while one more delete can leave
/// the leaf under `U/4`, so at `used − Q` exactly `U/4` the parent goes
/// (card A-4b-F1, verdict A-4b's follow-up A-4b-F2 (c); S-STORE §6.5 "Who
/// calls pack": "... when `used < U/4`, while it still holds the parent";
/// `Safe::Delete`'s doc, `src/btree/write.rs`: "a leaf with `used −
/// max_leaf_cost ≥ U/4` cannot fall under `U/4`"; card A-4b's SF-3, the
/// delete's rule). The same store, hook and key as
/// `delete_is_due_below_the_quarter_not_at_it`, with `L` =
/// `side_leaf_plus(0x01, 20, tail)`: 20 cells of cost 100 and one of `tail`
/// bytes. Two rows: with `tail` 26, `L` before is 2026 and 2026 − 1013 =
/// 1013, exactly `U/4` and not under it, so `descend` releases the parent:
/// the record is `[(None, 0)]`; with `tail` 25, 1012 is under it, so the
/// parent stays: `[(None, 1)]`. After each delete `L` is at 1926 and 1925,
/// neither under `U/4`, so no pack was due in either row: `pages()` is
/// `[1, 2, 3]` and page 1 is a Leaf of the 20 other cells; `check()` and
/// `leak_check`. Mutant G7-SAFE-LE (`keeps_parent` at `used − Q ≤ U/4`:
/// the 26 row reads `[(None, 1)]`).
#[test]
fn delete_keeps_the_parent_below_the_quarter_not_at_it() -> Result<(), StoreError> {
    let (quarter, max_cost) = (page::usable(4096) / 4, page::max_leaf_cost(4096));
    assert_eq!((max_cost, quarter), (1013, 1013), "Q and U/4 at 4096 bytes");
    for (tail, kept, l_before, headroom, l_after) in [
        (26usize, false, 2026usize, 1013usize, 1926usize),
        (25, true, 2025, 1012, 1925),
    ] {
        let pool = Arc::new(tree_store()?);
        let root = build_tree(
            &pool,
            &Shape::inner(
                vec![(side_leaf_plus(0x01, 20, tail)?, vec![0x02])],
                side_leaf(0x02, 10, 100)?,
            ),
        )?;
        assert_eq!(root, 3, "tail {tail}: L, R, then the root");
        let (l, r) = (1u64, 2);
        let key = side_key(0x01, 0)?;
        let l_cells = leaf_of(&tree_cells(&pool, l)?, "L")?;
        assert_eq!(l_cells.len(), 21, "tail {tail}: L's 21 cells before");
        assert_eq!(l_cells[0].0, key, "tail {tail}: the key is L's first cell");
        assert_eq!(
            own_used(&tree_bytes(&pool, l)?)?,
            l_before,
            "tail {tail}: L before"
        );
        assert_eq!(
            l_before - max_cost,
            headroom,
            "tail {tail}: L before, less Q"
        );
        let seen: Arc<Mutex<Coupled>> = Arc::new(Mutex::new(Vec::new()));
        let hook: TreeHook = {
            let pool = Arc::clone(&pool);
            let seen = Arc::clone(&seen);
            Arc::new(move |event: &TreeEvent| match event {
                TreeEvent::FirstMutation => {
                    lock(&seen).push((None, pins_on(&pool, lpid(root)).unwrap()));
                }
                TreeEvent::PackReady { .. } => {
                    lock(&seen).push((Some(event.clone()), pins_on(&pool, lpid(root)).unwrap()));
                }
                _ => {}
            })
        };
        let tree = BTree::at(&pool, root).with_hook(hook);
        let take = || std::mem::take(&mut *lock(&seen));
        is_removed(tree.delete(&key), &format!("tail {tail}: the delete"));
        if kept {
            assert_eq!(take(), vec![(None, 1)], "tail {tail}: the parent is kept");
        } else {
            assert_eq!(
                take(),
                vec![(None, 0)],
                "tail {tail}: the parent is released: L before less Q is not under U/4"
            );
        }
        assert_eq!(
            own_used(&tree_bytes(&pool, l)?)?,
            l_after,
            "tail {tail}: L after, not under U/4"
        );
        assert_eq!(
            tree.pages()?,
            vec![l, r, root],
            "tail {tail}: the three pages"
        );
        assert_eq!(
            tree_cells(&pool, l)?,
            Cells::Leaf(l_cells[1..].to_vec()),
            "tail {tail}: page 1 is a Leaf of the 20 other cells"
        );
        tree.check().unwrap();
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    Ok(())
}

// ---------------------------------------------- card A-4b-B-F2's test (QUEUE row A-4b-F1-F1)

/// A delete's left case after a flip keeps image 1's epoch-1 content of the
/// left neighbour a redistribute fills (card A-4b-B-F2, QUEUE row
/// A-4b-F1-F1, verdict A-4b-F1's follow-up and its GAP-1; S-STORE §5.6:
/// "`write_guard(frame)` is the only way to mutate a page"; "It copies only if
/// the frame's content epoch `< e` ... In that case it first copies the bytes
/// into an epoch-copy frame"; §6.5 "Who calls pack": a delete "may pack the
/// affected leaf with its right neighbour, or its left neighbour if it is the
/// rightmost child, when `used < U/4`"; §13: "Pages created or mutated only
/// after the flip are not part of the image"). In the right case of
/// `plain_delete_and_redistribute_after_flip_copy` the removal's own `mutate`
/// has already copied `L` when `apply` reaches its `mutate_at(…, sides.l)`.
/// Here the affected leaf is the root's right child, so the pack is with its
/// left neighbour `L`, the removal runs on the right child, and `L`'s first
/// mutation of the new epoch is `apply`'s. On a `WbFile` pool: a root (3)
/// over `L` (1), a leaf of 30 cells of cost 100, and `R` (2), a leaf of 10,
/// every page dirty in epoch 1 when its cells are recorded; S1's flip makes
/// epoch 2; the delete of `R`'s first key answers `Removed` with one
/// `PackReady` `{ parent: 3, left: 1, right: 2, outcome: Redistributed {
/// moved: 4 } }`: `R`'s copy is 900, under `U/4` = 1013, so a pack is due;
/// 3000 + 900 is past the budget 3444; 3000 + 4 × 100 is 3400, within it,
/// and 3500 is not. `L` then holds 34 cells and `R` 5. After `s1_checkpoint`
/// and `s2_tree_pages`: image 1 maps exactly {1, 2, 3} and each page holds
/// its recorded cells of epoch 1; `leak_check` holds. Mutants
/// S1-REDIST-L-NO-COPY (in `apply`, `L`'s `mutate_at` becomes `mark_dirty`:
/// `L` is dirty in epoch 2 with no copy, so image 1 maps `[2, 3]`) and
/// REDIST-L-COPY-AFTER-CHANGE (`L` is rebuilt before its `mutate_at`: every
/// page is mapped, and image 1's page 1 holds 34 cells against the 30 of
/// epoch 1).
#[test]
fn left_case_redistribute_after_flip_copy() {
    let (file, pool) = wb_store().unwrap();
    let shape = Shape::inner(
        vec![(side_leaf(0x01, 30, 100).unwrap(), vec![0x02])],
        side_leaf(0x02, 10, 100).unwrap(),
    );
    let root = build_wb(&pool, &shape).unwrap();
    assert_eq!(root, 3);
    let mut recorded = BTreeMap::new();
    for x in 1..=root {
        let p = pin_wb(&pool, lpid(x), &Hold::nothing()).unwrap();
        let g = p.latch_shared().unwrap();
        assert!(
            g.is_dirty() && g.content_epoch() == 1,
            "page {x} is dirty in epoch 1"
        );
        drop(g);
        drop(p);
        recorded.insert(x, wb_cells(&pool, x).unwrap());
    }
    assert_eq!(s1_flip(&pool).unwrap(), 2, "S1's flip");
    let steer = Steer::new();
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    is_removed(
        tree.delete(&side_key(0x02, 0).unwrap()),
        "the delete in the right-most leaf",
    );
    let packs: Vec<_> = pack_events(&steer.log());
    assert_eq!(
        packs,
        vec![TreeEvent::PackReady {
            parent: root,
            left: 1,
            right: 2,
            outcome: PackOutcome::Redistributed { moved: 4 }
        }],
        "the pack with the left neighbour"
    );
    assert_eq!(
        (wb_count(&pool, 1).unwrap(), wb_count(&pool, 2).unwrap()),
        (34, 5),
        "four cells moved from R to L, and the one removed"
    );
    let image = s1_checkpoint(&pool).unwrap();
    let pages: BTreeMap<u64, Vec<u8>> =
        s2_tree_pages(&file, image, &geometry(FANOUT).unwrap()).unwrap();
    assert_eq!(
        pages.keys().copied().collect::<Vec<_>>(),
        vec![1, 2, 3],
        "the left case"
    );
    for (x, bytes) in &pages {
        assert_eq!(
            cells_in(bytes).unwrap(),
            *recorded.get(x).unwrap(),
            "the left case: image 1's page {x} holds its cells of epoch 1"
        );
    }
    leak_check_wb(&pool, &[root]).unwrap();
}

// ---------------------------------------------- card A-4b-C's tests

/// The leaf pack at the budget's own edge (card A-4b-C, verdict A-4b-F1's
/// follow-up A-4b-F1-F2; S-STORE §6.5: "If `used(L) + used(R) ≤ F_PACK·U`"
/// a merge, else "the **longest prefix** that keeps `used(L) ≤ F_PACK·U`").
/// On a `TreeFile` pool, a fresh store per row: a root (3) over `L`, `n_l`
/// cells of cost 100 and one of `tail`, and `R`, `n_r` cells of cost 100;
/// `pack_for_tests` at `L`. The budget, 3444, is read from `page::usable`.
/// With `tail` 44 a sum lands on the budget: 24 cells and 10 are 3444 and
/// merge; 24 and 11 move 10 and leave `L` at 3444; 33 and 2 move 1. With
/// `tail` 45 each sum is one byte over and the outcome is the next one:
/// 9 moved, 9 moved, and `Full`. Mutants O6-LEAF-MERGE-LT (the merge test
/// at `<`: 24 and 10 are refused, `Internal`), O7-LEAF-FIT-GE (the fit at
/// `>=`: 24 and 11 move 9).
#[test]
fn row_i_pack_leaf_at_the_budget() -> Result<(), StoreError> {
    let budget = page::usable(4096) * 85 / 100;
    assert_eq!(budget, 3444, "F_PACK·U at 4096 bytes");
    let moved = |moved: usize| PackOutcome::Redistributed { moved };
    for (n_l, tail, n_r, want, l_after) in [
        (24usize, 44usize, 10usize, PackOutcome::Merged, budget),
        (24, 45, 10, moved(9), 3345),
        (24, 44, 11, moved(10), budget),
        (24, 45, 11, moved(9), 3345),
        (33, 44, 2, moved(1), budget),
        (33, 45, 2, PackOutcome::Full, 3345),
    ] {
        let case = format!("{n_l} cells and one of {tail} beside {n_r}");
        let pool = tree_store()?;
        let root = build_tree(
            &pool,
            &Shape::inner(
                vec![(side_leaf_plus(0x01, n_l, tail)?, vec![0x02])],
                side_leaf(0x02, n_r, 100)?,
            ),
        )?;
        assert_eq!(root, 3, "{case}: L, R, then the root");
        assert_eq!(
            own_used(&tree_bytes(&pool, 1)?)?,
            n_l * 100 + tail,
            "{case}: L before"
        );
        let mut all = leaf_of(&tree_cells(&pool, 1)?, "L")?;
        all.extend(leaf_of(&tree_cells(&pool, 2)?, "R")?);
        let tree = BTree::at(&pool, root);
        let out = tree.pack_for_tests(&side_key(0x01, 0)?, 2)?;
        assert_eq!(out, want, "{case}");
        // A merge under a root of two children collapses into the root.
        let at = if want == PackOutcome::Merged { root } else { 1 };
        assert_eq!(own_used(&tree_bytes(&pool, at)?)?, l_after, "{case}: after");
        assert_eq!(entries(&tree)?, all, "{case}: every entry, in order");
        tree.check().map_err(|e| invalid(&e))?;
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    Ok(())
}

/// The inner pack at the budget's own edge (card A-4b-C, verdict A-4b-F1's
/// follow-up A-4b-F1-F2; S-STORE §6.5 "Inner pages (a rotation through
/// `P`)": "The fits test is on `P`'s separator"). The tree of
/// `row_i_pack_inner_unequal_separators`: a root over inner pages `L` (`n_l`
/// separators of 16 bytes, each cell 30) and `R`, leaves of one cell, `P`'s
/// separator 16 bytes; `R`'s first separator is `first` bytes and its other
/// `n_r − 1` are 16. (a) The fit: `n_l` 104, so the sums start at 3150; with
/// `first` 280 the second child brings `L` to 3444 exactly and `k` is 2;
/// with 281 it is 1. (b) The merge: `n_l` 100, `n_r` 13, so `L`, `P`'s
/// separator and `R` are 3000 + 30 + (14 + `first`) + 360; with `first` 40
/// that is 3444 and the pages merge, and the root takes the merged page's
/// cells; with 41 it is one over and `R` keeps its last child alone. Mutants
/// O5-FIT-GE (the fit at `>=`: (a)'s 280 moves 1), O8-INNER-MERGE-LT (the
/// merge test at `<`: (b)'s 40 redistributes).
#[test]
fn row_i_pack_inner_at_the_budget() -> Result<(), StoreError> {
    let cost = 30usize;
    let budget = page::usable(4096) * 85 / 100;
    assert_eq!(budget, 3444, "F_PACK·U at 4096 bytes");
    let leaf = |j: usize| -> Result<Shape, StoreError> {
        Ok(Shape::leaf(vec![cell(&leaf_user(j)?, cost)?]))
    };
    let moved = |moved: usize| PackOutcome::Redistributed { moved };
    for (n_l, n_r, first, want, l_after) in [
        (104usize, 12usize, 280usize, moved(2), budget),
        (104, 12, 281, moved(1), 3150),
        (100, 13, 40, PackOutcome::Merged, budget),
        (100, 13, 41, moved(13), 3415),
    ] {
        let case = format!("{n_l} beside {n_r}, the first {first} bytes");
        let pool = tree_store()?;
        let mut l_list = Vec::new();
        for j in 1..=n_l {
            l_list.push((leaf(j - 1)?, sep_before(j)?));
        }
        let mut r_list = Vec::new();
        for i in 0..n_r {
            let mut s = sep_before(n_l + 2 + i)?;
            if i == 0 {
                s.resize(first, 0x01);
            }
            r_list.push((leaf(n_l + 1 + i)?, s));
        }
        let lens: Vec<usize> = r_list.iter().map(|(_, s)| s.len()).collect();
        let root = build_tree(
            &pool,
            &Shape::inner(
                vec![(Shape::inner(l_list, leaf(n_l)?), sep_before(n_l + 1)?)],
                Shape::inner(r_list, leaf(n_l + n_r + 1)?),
            ),
        )?;
        let Cells::Inner(p_cells, r) = tree_cells(&pool, root)? else {
            return Err(invalid("the root is a Leaf"));
        };
        let l = p_cells[0].0;
        let (used_l, used_r) = (
            own_used(&tree_bytes(&pool, l)?)?,
            own_used(&tree_bytes(&pool, r)?)?,
        );
        assert_eq!(
            (used_l, used_r, p_cells[0].1.len()),
            (n_l * 30, 14 + first + (n_r - 1) * 30, 16),
            "{case}: L, R and P's separator before"
        );
        if let PackOutcome::Redistributed { moved } = want {
            assert!(used_l + 30 + used_r > budget, "{case}: no merge");
            assert_eq!(own_inner_k(used_l, 16, &lens, budget), moved, "{case}");
        }
        let tree = BTree::at(&pool, root);
        let before = entries(&tree)?;
        assert_eq!(before.len(), n_l + n_r + 2, "{case}: one entry a leaf");
        let out = tree.pack_for_tests(&cell(&leaf_user(0)?, cost)?.key, 2)?;
        assert_eq!(out, want, "{case}");
        let at = if want == PackOutcome::Merged { root } else { l };
        assert_eq!(own_used(&tree_bytes(&pool, at)?)?, l_after, "{case}: after");
        assert_eq!(entries(&tree)?, before, "{case}: every entry, in order");
        tree.check().map_err(|e| invalid(&e))?;
        leak_check(&pool, std::slice::from_ref(&tree))?;
    }
    Ok(())
}

/// The left case holds the leaf by a second pin while its latch is released
/// (card A-4b-C, verdict A-4b's follow-up A-4b-F3; S-STORE §6.5: "its left
/// neighbour if it is the rightmost child"; I-LATCH: left before right, so
/// the leaf is released and latched again after its neighbour). On a
/// `TreeFile` pool, a root (3) over two leaves of 10; a delete in leaf 2,
/// the right-most. A pool hook at leaf 2's first `Unpinned`, which is the
/// release, reads the leaf's pins and tries to evict it. Pass: one pin and
/// no eviction, `Removed`, no restart, `check()`, `leak_check`. Mutant
/// G8-NO-SECOND-PIN (the second pin is taken only after the neighbour's
/// latch: the leaf has no pin there and the hook evicts it).
#[test]
fn delete_left_case_keeps_the_leaf_pinned() -> Result<(), StoreError> {
    let pool = Arc::new(tree_store()?);
    let root = build_tree(
        &pool,
        &Shape::inner(
            vec![(side_leaf(0x01, 10, 100)?, vec![0x02])],
            side_leaf(0x02, 10, 100)?,
        ),
    )?;
    assert_eq!(root, 3, "the leaves 1 and 2, then the root");
    let steer = Steer::new();
    steer.restart_budget(4);
    let tree = BTree::at(&pool, root).with_hook(steer.hook());
    let fired = Arc::new(AtomicBool::new(false));
    let seen: Arc<Mutex<Vec<(u64, bool)>>> = Arc::new(Mutex::new(Vec::new()));
    let hook: Hook = {
        let pool = Arc::clone(&pool);
        let seen = Arc::clone(&seen);
        Arc::new(move |point, key, frame| {
            if point == HookPoint::Unpinned && key == lpid(2) && !fired.swap(true, Ordering::SeqCst)
            {
                let pins = pool.frame_info(frame).map_or(u64::MAX, |i| i.pins);
                // An error counts as evicted: the assertion then fails.
                let gone = evicted(&pool, lpid(2)).unwrap_or(true);
                lock(&seen).push((pins, gone));
            }
        })
    };
    pool.set_hook(Some(hook));
    let out = tree.delete(&side_key(0x02, 0)?);
    pool.set_hook(None);
    assert_eq!(
        *lock(&seen),
        vec![(1, false)],
        "at the leaf's release its second pin holds it"
    );
    is_removed(out, "the delete in the right-most leaf");
    assert_eq!(steer.restarts(), 0, "no restart");
    assert_eq!(tree.pages()?, vec![root], "the leaves merged into the root");
    tree.check().map_err(|e| invalid(&e))?;
    leak_check(&pool, std::slice::from_ref(&tree))?;
    assert_eq!(pool.poison().class(), None, "the store is unmarked");
    Ok(())
}
