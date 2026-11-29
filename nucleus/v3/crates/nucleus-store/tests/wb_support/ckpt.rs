//! Card A-3c-C-B's checkpoint support (Work 8): S3's first touch, as
//! `write_guard`'s will be where the page needs the epoch copy (S-STORE §15
//! S3, §5.6 "When it copies" and "Reserve"), and the checkpoint fixture its
//! tests start from (§13 step 2). Each driver is doc-commented with the card
//! it stands for. Nothing here is store code: a driver calls the pool the way
//! its card says that caller will.
//!
//! Every wait is on an event a hook or a thread sends; every bound is a
//! count. Nothing reads a clock. Outside `#[test]` functions the helpers
//! return `Result` and never unwrap.

use std::sync::Arc;

use nucleus_store::StoreError;
use nucleus_store::buf::{Hold, ImageKey, PageKey, Pin, Pool};
use nucleus_store::sync::Primitives;

use super::drive::{evict_out, s1_flip, s3_new_page, s3_touch};
use super::file::WbFile;
use super::{H_MIN_TEST, MARK, pin, said, wb_pool};

/// An `Invalid` error with `what`: the form a driver's own refusals take.
fn invalid(what: &str) -> StoreError {
    StoreError::Invalid(what.to_string())
}

/// S3, a first touch (card A-3c-C-B, Work 8; S-STORE §15 S3's first case,
/// "`write_guard`'s first touch, copy and install, which call the reserve's
/// draw and claim"; §5.6 "When it copies"), as `write_guard`'s will be where
/// the copy is needed: `g = pin.latch_exclusive()`; if
/// `pool.needs_epoch_copy(&g)`, a reserve frame is acquired holding `g`
/// ("The copy's install is under the latch of the page it preserves", and "a
/// writer that holds a MapLeaf's latch in `write_guard` can claim a copy"),
/// `g`'s bytes are copied into it and it is installed as the epoch copy of
/// the page's key at `g`'s content epoch, `ImageKey::Lpid(x)` or
/// `ImageKey::map(0, i)`; then `g.mark_dirty(pool.epoch())` and, for an LPID
/// page, `marker` at `MARK`, the new epoch's mutation. Where no copy is
/// needed this is [`super::drive::s3_touch`].
pub fn s3_first_touch<P: Primitives>(
    pool: &Pool<WbFile, P>,
    p: &Pin<'_, WbFile, P>,
    marker: u8,
) -> Result<(), StoreError> {
    let mut g = p.latch_exclusive()?;
    if pool.needs_epoch_copy(&g)? {
        let key = match g.key() {
            PageKey::Lpid(x) => ImageKey::Lpid(x),
            PageKey::MapLeaf(i) => ImageKey::map(0, i),
        };
        let mut rf = pool.reserve_acquire()?;
        rf.bytes_mut().copy_from_slice(&g);
        rf.install(key, g.content_epoch())?;
    }
    let e = pool.epoch()?;
    g.mark_dirty(e)?;
    if let PageKey::Lpid(_) = p.key() {
        *g.get_mut(MARK)
            .ok_or_else(|| invalid("a page shorter than the marker's byte"))? = marker;
    }
    Ok(())
}

/// The marker of page `x` as the fixture makes it (card A-3c-C-B, Work 8):
/// `0x10 + x % 0x30`, distinct for every `x` below 49.
fn made_marker(x: u64) -> Result<u8, String> {
    u8::try_from(0x10 + x % 0x30).map_err(|_| format!("page {x} has no marker byte"))
}

/// The checkpoint fixture (card A-3c-C-B, Work 8; S-STORE §13 step 2, §5.2,
/// §5.6): `n` 3, `F` 46 (`R` 5, `N` 41), fanout 4, `slot_count` 600 and
/// epoch 1, in which LPIDs `1..=lpids` are made by `s3_new_page` (marker
/// `0x10 + x % 0x30`), every pin dropped; every page is evicted, then every
/// MapLeaf (each clean, its home entry at epoch 1). For each `x` in
/// `dirty_pages`: pin `Lpid(x)`, touch it with [`s3_touch`] at the marker
/// `0x80` plus `x % 0x40`, and drop the pin (dirty at the flip, content
/// epoch 1; its MapLeaf resident and clean). For each MapLeaf `i` in
/// `dirty_mapleafs`: pin `Lpid(4i + 1)` (LPID 1 for MapLeaf 0), touch it at
/// the marker `0x40` plus `i`, drop, evict it (its entry set leaves MapLeaf
/// `i` dirty, unpinned, content epoch 1). With `fail_alloc`, the call
/// `set_fail_alloc_after_open(true)` comes right after the pool is built.
/// Then `s1_flip` (image 1; `e` = 2; the list open). The pool and its file.
/// With `lpids` 31 the map is MapLeafs 0..7 under a root at level 2.
pub fn ckpt_fixture<P: Primitives>(
    lpids: u64,
    dirty_pages: &[u64],
    dirty_mapleafs: &[u64],
    fail_alloc: bool,
) -> Result<(Arc<WbFile>, Pool<WbFile, P>), String> {
    assert_eq!(super::min_f(3), 46);
    let (file, pool) = wb_pool::<P>(46, 4, 600, 1, H_MIN_TEST)?;
    if fail_alloc {
        pool.set_fail_alloc_after_open(true).map_err(said)?;
    }
    let mut made = Vec::new();
    for x in 1..=lpids {
        let (x, p) = s3_new_page(&pool, made_marker(x)?).map_err(said)?;
        made.push(x);
        drop(p);
    }
    for &x in &made {
        evict_out(&pool, PageKey::Lpid(x)).map_err(said)?;
    }
    // LPIDs `1..=lpids` lie under MapLeafs `0..=(lpids − 1) / 4`.
    for i in 0..=lpids.saturating_sub(1) / 4 {
        evict_out(&pool, PageKey::MapLeaf(i)).map_err(said)?;
    }
    for &x in dirty_pages {
        let p = pin(&pool, PageKey::Lpid(x), &Hold::nothing()).map_err(said)?;
        let marker = u8::try_from(0x80 + x % 0x40).map_err(|_| format!("page {x}"))?;
        s3_touch(&pool, &p, marker).map_err(said)?;
        drop(p);
    }
    for &i in dirty_mapleafs {
        let x = 4 * i + 1;
        let p = pin(&pool, PageKey::Lpid(x), &Hold::nothing()).map_err(said)?;
        let marker = u8::try_from(0x40 + i).map_err(|_| format!("MapLeaf {i}"))?;
        s3_touch(&pool, &p, marker).map_err(said)?;
        drop(p);
        evict_out(&pool, PageKey::Lpid(x)).map_err(said)?;
    }
    let e = s1_flip(&pool).map_err(said)?;
    if e != 2 {
        return Err(format!("the fixture's flip gave epoch {e}, not 2"));
    }
    Ok((file, pool))
}

/// Pin `Lpid(x)` holding nothing and drop the pin (card A-3c-C-B, Work 9.5):
/// a page evicted is reloaded, clean.
pub fn pin_and_drop<P: Primitives>(pool: &Pool<WbFile, P>, x: u64) -> Result<(), StoreError> {
    let p = pin(pool, PageKey::Lpid(x), &Hold::nothing())?;
    drop(p);
    Ok(())
}

/// Pin `key` and give `s3_first_touch` its first touch with `marker` (card
/// A-3c-C-B, Work 9.2, 9.6 and 9.8): the pin is dropped afterwards.
pub fn first_touch<P: Primitives>(
    pool: &Pool<WbFile, P>,
    key: PageKey,
    marker: u8,
) -> Result<(), StoreError> {
    let p = pin(pool, key, &Hold::nothing())?;
    s3_first_touch(pool, &p, marker)?;
    drop(p);
    Ok(())
}
