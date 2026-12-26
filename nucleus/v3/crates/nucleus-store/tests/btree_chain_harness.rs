//! Overflow chains under the interleaving harness (S-STORE §6.7, §15; card
//! A-5-B). Neither search ends within the harness's cap when it is run
//! exhaustively, so both are sampled, at the pool floor.

mod btree_support;
mod btree_wb_support;
use nucleus_store_testkit as harness;
mod wb_support;

use std::collections::BTreeMap;
use std::sync::Arc;

use btree_support::{ek, f_min};
use btree_wb_support::{
    evict_everything, geometry, leak_check, pages_of, pin, s2_tree_pages, said, store_at_floor,
};
use harness::{Bounds, Explore, FLOOR_EXECUTIONS, Harness, Shuttle, check};
use nucleus_store::btree::{BTree, Over, Put};
use nucleus_store::buf::{Hold, PageKey, Pool};
use nucleus_store::entry::{self, Tag};
use nucleus_store::page;
use wb_support::WbFile;
use wb_support::ckpt::s1_checkpoint;
use wb_support::drive::s1_flip;

const ROOM: usize = 4056;

fn value(n: usize, seed: u8) -> Result<Vec<u8>, String> {
    let data: Vec<u8> = (0..n).map(|i| (i % 251) as u8 ^ seed).collect();
    entry::encode_value(Tag::Live, &data).map_err(said)
}

fn holds<H: Harness>(tree: &BTree<'_, WbFile, H>, key: &[u8], v: &[u8]) -> Result<(), String> {
    let raw = tree.get(key).map_err(said)?.ok_or("the entry is absent")?;
    let data = tree.read_chain(&raw).map_err(said)?;
    if data != v[1..] {
        return Err("the chain's data differ".into());
    }
    Ok(())
}

type Pages = BTreeMap<u64, Vec<u8>>;

fn raw<H: Harness>(pool: &Pool<WbFile, H>, roots: &[u64]) -> Result<Pages, String> {
    let mut out = BTreeMap::new();
    for root in roots {
        for x in pages_of(pool, *root).map_err(said)? {
            let p = pin(pool, PageKey::Lpid(x), &Hold::nothing()).map_err(said)?;
            let g = p.latch_shared().map_err(said)?;
            out.insert(x, g[page::PAGE_HEADER..].to_vec());
        }
    }
    Ok(out)
}

fn image<H: Harness>(file: &WbFile, pool: &Pool<WbFile, H>, fanout: u64) -> Result<Pages, String> {
    let root = s1_checkpoint(pool).map_err(said)?;
    Ok(s2_tree_pages(file, root, &geometry(fanout).map_err(said)?)?
        .into_iter()
        .map(|(x, b)| (x, b[page::PAGE_HEADER..].to_vec()))
        .collect())
}

/// Two builds that need the same MapLeaf, which nobody has made.
fn two_builds<H: Harness>() -> Result<(), String> {
    let (file, pool) = store_at_floor::<H>(f_min(2, 3), 2, 2, 3).map_err(said)?;
    let pool = Arc::new(pool);
    let roots = [
        BTree::create(&pool).map_err(said)?.root(),
        BTree::create(&pool).map_err(said)?.root(),
    ];
    let mut tasks = Vec::new();
    for (i, root) in roots.into_iter().enumerate() {
        let pool = Arc::clone(&pool);
        tasks.push(H::spawn(move || {
            let v = value(2 * ROOM, i as u8)?;
            BTree::at(&pool, root)
                .insert(&ek(1, 9), &v, 0)
                .map_err(said)
        }));
    }
    for t in tasks {
        H::join(t)??;
    }
    for (i, root) in roots.into_iter().enumerate() {
        holds(
            &BTree::at(&pool, root),
            &ek(1, 9),
            &value(2 * ROOM, i as u8)?,
        )?;
    }
    leak_check(&pool, &roots).map_err(said)?;
    let was = raw(&pool, &roots)?;
    s1_flip(&pool).map_err(said)?;
    if image(&file, &pool, 2)? != was {
        return Err("image 1 differs from the pool at the flip".into());
    }
    Ok(())
}

/// A build in a tree that holds a chain, all of it cold, against a flip and
/// a read of the entry it inserts: the read finds no entry or the whole
/// chain, and image 1 is the tree before the insert or after it.
fn build_and_flip<H: Harness>() -> Result<(), String> {
    let (file, pool) = store_at_floor::<H>(f_min(2, 3), 2, 2, 3).map_err(said)?;
    let pool = Arc::new(pool);
    let root = BTree::create(&pool).map_err(said)?.root();
    let tree = BTree::at(&pool, root);
    tree.insert(&ek(1, 9), &value(ROOM, 1)?, 0).map_err(said)?;
    let before = raw(&pool, &[root])?;
    evict_everything(&pool).map_err(said)?;
    let other = Arc::clone(&pool);
    let new = value(3 * ROOM, 2)?;
    let due = new.clone();
    let flip = H::spawn(move || {
        s1_flip(&other).map_err(said)?;
        let tree = BTree::at(&other, root);
        match tree.get(&ek(2, 9)).map_err(said)? {
            Some(raw) if tree.read_chain(&raw).map_err(said)? != due[1..] => {
                Err("the read met half a chain".to_string())
            }
            _ => Ok(()),
        }
    });
    tree.insert(&ek(2, 9), &new, 0).map_err(said)?;
    H::join(flip)??;
    holds(&tree, &ek(2, 9), &new)?;
    leak_check(&pool, &[root]).map_err(said)?;
    let after = raw(&pool, &[root])?;
    let img = image(&file, &pool, 2)?;
    if img != before && img != after {
        return Err("image 1 is neither the tree before nor after the insert".into());
    }
    Ok(())
}

/// A replace, its old chain cold, against a flip: image 1 is the tree before
/// it or after it.
fn replace_and_flip<H: Harness>() -> Result<(), String> {
    let (file, pool) = store_at_floor::<H>(f_min(2, 3), 2, 2, 3).map_err(said)?;
    let pool = Arc::new(pool);
    let root = BTree::create(&pool).map_err(said)?.root();
    let tree = BTree::at(&pool, root);
    tree.insert(&ek(1, 9), &value(2 * ROOM, 1)?, 0)
        .map_err(said)?;
    let before = raw(&pool, &[root])?;
    evict_everything(&pool).map_err(said)?;
    let other = Arc::clone(&pool);
    let flip = H::spawn(move || s1_flip(&other).map_err(said));
    let new = value(3 * ROOM, 2)?;
    if tree.put(&ek(1, 9), &new, 0, Over::Any).map_err(said)? != Put::Replaced {
        return Err("not replaced".into());
    }
    H::join(flip)??;
    holds(&tree, &ek(1, 9), &new)?;
    leak_check(&pool, &[root]).map_err(said)?;
    let after = raw(&pool, &[root])?;
    let img = image(&file, &pool, 2)?;
    if img != before && img != after {
        return Err("image 1 is neither the tree before nor after the replace".into());
    }
    Ok(())
}

/// A reader of one entry's chain against a replace of another entry of the
/// same leaf, which frees and reuses LPIDs.
fn read_and_replace<H: Harness>() -> Result<(), String> {
    let (_file, pool) = store_at_floor::<H>(f_min(2, 3), 2, 2, 3).map_err(said)?;
    let pool = Arc::new(pool);
    let root = BTree::create(&pool).map_err(said)?.root();
    let tree = BTree::at(&pool, root);
    let (a, b, c) = (
        value(2 * ROOM, 1)?,
        value(2 * ROOM, 2)?,
        value(2 * ROOM, 3)?,
    );
    tree.insert(&ek(1, 9), &a, 0).map_err(said)?;
    tree.insert(&ek(2, 9), &b, 0).map_err(said)?;
    evict_everything(&pool).map_err(said)?;
    let (other, want) = (Arc::clone(&pool), a.clone());
    let reader = H::spawn(move || holds(&BTree::at(&other, root), &ek(1, 9), &want));
    tree.put(&ek(2, 9), &c, 0, Over::Any).map_err(said)?;
    H::join(reader)??;
    holds(&tree, &ek(2, 9), &c)?;
    leak_check(&pool, &[root]).map_err(said)
}

/// Sampled at the floor: see the card's "Searches".
fn bounds() -> Bounds {
    Bounds {
        explore: Explore::Pct {
            seed: 0x0A50_0001,
            depth: 3,
            executions: FLOOR_EXECUTIONS,
        },
        max_steps: 400_000,
    }
}

#[test]
fn chain_two_builds_one_mapleaf() {
    let r = check(bounds(), two_builds::<Shuttle>).map_err(|f| f.to_string());
    r.unwrap();
}

#[test]
fn chain_build_against_flip() {
    let r = check(bounds(), build_and_flip::<Shuttle>).map_err(|f| f.to_string());
    r.unwrap();
}

#[test]
fn chain_replace_against_flip() {
    let r = check(bounds(), replace_and_flip::<Shuttle>).map_err(|f| f.to_string());
    r.unwrap();
}

#[test]
fn chain_read_against_replace() {
    let r = check(bounds(), read_and_replace::<Shuttle>).map_err(|f| f.to_string());
    r.unwrap();
}
