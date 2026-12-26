//! A pool from the image a file is opened at (card A-7d-A; S-STORE §14 step 2):
//! "Load the map root, at `map_level` (§4.1), and the free set of image `k`".
//!
//! Invariants owned here, each rule quoting S-STORE:
//! - **What is free** (I-TWO-GEN; §4.4): "Every slot not referenced by image
//!   `k` is free, including the slots eviction wrote after meta `k`, except
//!   those the previous image references: they stay protected until the first
//!   step 6 after the open, and those of them image `k` does not reference are
//!   the open's pending list" ([`split`]).
//! - **An unread previous image is protected whole**: if meta `k−1`'s free set
//!   fails its read, by an integrity failure or a read error, "the open protects
//!   every slot below the unread bound that image `k` does not reference
//!   instead", and says so ([`Previous::Unread`]). Any other failure of
//!   that read, an allocation's, is no evidence about the file and fails the
//!   open.
//! - **The previous free set is read whatever became of image `k`** ("even when a
//!   read of image `k` has already failed in it"), so that the caller knows
//!   whether it has an image to fall back to ([`NotOpened::previous`]).
//! - **The length is the metas'** (§4.5): "the larger `slot_count` of the opened
//!   and the previous one, never ... the file's own length". Of an unread
//!   previous image it is the unread bound: "meta `k−1`'s `slot_count` or, if
//!   that is less, the number of whole slots that the file holds". A slot past
//!   the file's end holds nothing to protect, and a count that the file does
//!   not bear out must not size a bitmap.
//! - **Every MapInner is resident** (§4.1), and each ref in one is the current
//!   and the image ref of what it names ("the open sets every one from the image
//!   it opens"). A MapLeaf is read when it is first pinned.
//! - **A map ref names a slot in use**: a map page's slot that is no page's home,
//!   lies past the image or is free in the image's own free set is detected
//!   damage, XX001, since a write into it would destroy the image. What the
//!   MapLeafs name is not looked at, which would read every one.
//! - **The last image is `2^32 − 2`** (§2.2, §13 step 0): no flip closes a later
//!   epoch, so a meta above it is damage, XX001.
//! - **The epoch is `k + 1`** (§1), so every home from the image is known by its
//!   ref's epoch (§4.4), and `gc_w_used` starts at the meta's `gc_w` (§10.5).
//! - **Nothing is written, and nothing marks**: a pool that was not built has no
//!   poison mark (card A-3c-B, Work 3.7).
//!
//! Tests in `tests/open_image.rs`.

use core::ops::Range;

use nucleus_env::File;

use super::bitmap::{Bitmap, below};
use super::cmap::CurrentMap;
use super::freeimage::FreeImage;
use super::pool::{Pool, PoolConfig};
use super::sizing::PoolSizing;
use super::slots::is_page_slot;
use super::sync::{Arc, Primitives};
use super::wb::{self, Parts};
use crate::freeset::{self, FreeSetImage};
use crate::map::{self, MapGeometry, Radix};
use crate::meta::{self, Meta, Ref};
use crate::page;
use crate::poison::Poison;
use crate::store::StoreError;

/// What the open knows of the image before the one it opened (§14 step 2).
#[derive(Debug)]
pub enum Previous {
    /// There is no valid previous meta.
    None,
    /// Its free set was read: the image is protected, and a fall-back has it
    /// (§14 step 4a item 1).
    Read,
    /// Its free set failed this read. Its slots are protected all the same, and
    /// there is no previous image to fall back to.
    Unread(StoreError),
}

/// A pool at the epoch after the image it was opened from.
#[derive(Debug)]
pub struct Opened<H: File, P: Primitives> {
    /// The pool.
    pub pool: Pool<H, P>,
    /// The image before.
    pub previous: Previous,
}

/// Why no pool was made.
#[derive(Debug)]
pub struct NotOpened {
    /// XX001 or 58030 is image `k`'s failure (§14 step 4a); any other class is
    /// the caller's configuration or this process's memory.
    pub error: StoreError,
    /// The image before.
    pub previous: Previous,
}

/// The free set `m` names.
fn free_set<H: File>(file: &H, geom: &MapGeometry, m: &Meta) -> Result<FreeSetImage, StoreError> {
    freeset::read_free_set(
        file,
        m.identity.page_size,
        geom,
        m.free_root,
        m.slot_count,
        m.next_lpid,
    )
}

/// The previous image's slots, as [`split`] needs them.
enum Before<'a> {
    /// No previous image.
    None,
    /// Its bitmap of free slots.
    Free(&'a Bitmap),
    /// Unread: every slot below this count may be one of its.
    Below(u64),
}

/// The free and the pending slots of a file of `count` slots whose opened
/// image's bitmap is `now` (the module doc's first rule). `now` marks no fixed
/// and no reserved slot free, so neither answer does.
fn split(now: &Bitmap, before: &Before<'_>, count: u64) -> Result<(Bitmap, Bitmap), StoreError> {
    let mut free = Bitmap::with_len(count)?;
    let mut pending = Bitmap::with_len(count)?;
    for w in 0..count.div_ceil(u64::from(u64::BITS)) {
        let unnamed = (now.word(w) | !below(w, now.len())) & below(w, count);
        let kept = match before {
            Before::None => 0,
            Before::Free(was) => !was.word(w) & below(w, was.len()),
            Before::Below(n) => below(w, *n),
        };
        free.set_word(w, unnamed & !kept)?;
        pending.set_word(w, unnamed & kept)?;
    }
    Ok((free, pending))
}

/// Read the map page at `(level, index)` of the image through `r` into `page`,
/// with §3.3's checks and its body's.
fn read_map_page<H: File>(
    file: &H,
    geom: &MapGeometry,
    page: &mut [u8],
    r: Ref,
    level: u8,
    index: u64,
) -> Result<(), StoreError> {
    let bad = |what: &str| {
        StoreError::Corrupt(format!(
            "the map's page {index} at level {level}, slot {}: {what}",
            r.slot
        ))
    };
    let len = u64::try_from(page.len()).map_err(|_| bad("a page size past u64"))?;
    let off = r
        .slot
        .checked_mul(len)
        .ok_or_else(|| bad("its slot has no offset"))?;
    let n = file.read_at(off, page).map_err(StoreError::Env)?;
    if n < page.len() {
        return Err(bad("it runs past the file"));
    }
    page::verify(page, &r, map::position_id(Radix::Map, level, index)?)?;
    map::check_map_page(page, geom, level, index)
}

/// Image `k`'s state in memory: its free set, then its MapInners.
fn load<H: File, P: Primitives>(
    file: &H,
    geom: MapGeometry,
    newest: &Meta,
    reserved: &Range<u64>,
    poison: &Arc<Poison<P>>,
) -> Result<(FreeSetImage, CurrentMap<P>), StoreError> {
    let set = free_set(file, &geom, newest)?;
    let mut page = Vec::new();
    let len = usize::try_from(newest.identity.page_size)
        .map_err(|_| StoreError::Invalid("a page size past usize".into()))?;
    page.try_reserve_exact(len)
        .map_err(|e| StoreError::OutOfMemory(format!("a map page's buffer: {e}")))?;
    page.resize(len, 0);
    // The page at `(level, index)` is named by `r`.
    let named = |r: Ref, level: u8, index: Option<u64>| {
        if !is_page_slot(r.slot, reserved) || r.slot >= set.slot_count() || set.slot_free(r.slot) {
            let index = index.map_or_else(|| "past u64".into(), |i| i.to_string());
            return Err(StoreError::Corrupt(format!(
                "the map's page {index} at level {level}: image {} names slot {}, which it does not use",
                newest.ckpt_id, r.slot
            )));
        }
        Ok(())
    };
    named(newest.map_root, newest.map_level, Some(0))?;
    let map = CurrentMap::opened(
        geom,
        Arc::clone(poison),
        newest.map_root,
        newest.map_level,
        |r, level, index, refs| {
            read_map_page(file, &geom, &mut page, r, level, index)?;
            for (c, to) in (0..geom.fanout()).zip(refs.iter_mut()) {
                *to = map::map_ref(&page, &geom, c)?;
                if !to.is_null() {
                    let child = index
                        .checked_mul(geom.fanout())
                        .and_then(|i| i.checked_add(c));
                    named(*to, level.saturating_sub(1), child)?;
                }
            }
            Ok(())
        },
    )?;
    Ok((set, map))
}

impl<H: File, P: Primitives> Pool<H, P> {
    /// The pool of a file opened at image `newest` (§14 step 2), `previous` being
    /// the meta before it if that is valid. `fanout` is the map's, the file's own
    /// ([`super::WriteBackConfig::fanout`]).
    ///
    /// # Errors
    /// [`NotOpened`]: image `k`'s failure, XX001 or 58030; else as
    /// [`Pool::with_writeback`]. [`StoreError::Invalid`] if `cfg`'s page size is
    /// not the file's or `previous` is not the meta one before `newest`;
    /// [`StoreError::Corrupt`] if `newest` is past the last image, `2^32 − 2`.
    pub fn open_image(
        file: Arc<H>,
        cfg: PoolConfig,
        fanout: u64,
        newest: &Meta,
        previous: Option<&Meta>,
    ) -> Result<Opened<H, P>, Box<NotOpened>> {
        let mut before = Previous::None;
        match Self::open_image_inner(file, cfg, fanout, newest, previous, &mut before) {
            Ok(pool) => Ok(Opened {
                pool,
                previous: before,
            }),
            Err(error) => Err(Box::new(NotOpened {
                error,
                previous: before,
            })),
        }
    }

    /// [`Pool::open_image`]'s body; `out` is what became of the image before.
    fn open_image_inner(
        file: Arc<H>,
        cfg: PoolConfig,
        fanout: u64,
        newest: &Meta,
        previous: Option<&Meta>,
        out: &mut Previous,
    ) -> Result<Pool<H, P>, StoreError> {
        let invalid = |what: &str| StoreError::Invalid(format!("the pool of an image: {what}"));
        let follows = |m: &Meta| m.ckpt_id.checked_add(1) == Some(newest.ckpt_id);
        if cfg.page_size != newest.identity.page_size
            || previous.is_some_and(|m| !follows(m) || m.identity != newest.identity)
        {
            return Err(invalid("the metas are not two of one file's"));
        }
        let epoch = u32::try_from(newest.ckpt_id)
            .ok()
            .and_then(|k| k.checked_add(1))
            .ok_or_else(|| {
                StoreError::Corrupt(format!(
                    "a meta of image {}, past the last that a checkpoint can write",
                    newest.ckpt_id
                ))
            })?;
        let len = usize::try_from(cfg.page_size).map_err(|_| invalid("a page size past usize"))?;
        let geom = MapGeometry::with_fanout(len, fanout)?;
        // The configuration is refused before the file is read.
        let sums = wb::sums(&cfg, PoolSizing::compute)?;
        let reserved = meta::reserved_slots(cfg.page_size)?;
        let poison = Arc::new(Poison::new());

        // The image first, but its failure waits for the previous free set.
        let image = load(&*file, geom, newest, &reserved, &poison);
        let was = match previous.map(|m| free_set(&*file, &geom, m)) {
            None => None,
            Some(Ok(set)) => {
                *out = Previous::Read;
                Some(set)
            }
            Some(Err(e @ (StoreError::Corrupt(_) | StoreError::Env(_)))) => {
                *out = Previous::Unread(e);
                None
            }
            Some(Err(e)) => return Err(e),
        };
        let (set, cmap) = image?;

        let mut count = newest.slot_count;
        let before = match (&was, previous) {
            (Some(set), _) => {
                count = count.max(set.slot_count());
                Before::Free(set.slot_bits())
            }
            (None, None) => Before::None,
            (None, Some(m)) => {
                let have = file.len().map_err(StoreError::Env)?;
                let have = have.checked_div(u64::from(cfg.page_size)).unwrap_or(0);
                let below = m.slot_count.min(have);
                count = count.max(below);
                Before::Below(below)
            }
        };
        let slots = split(set.slot_bits(), &before, count)?;
        let image = FreeImage::of(&set, count)?;
        let parts = Parts {
            slot_count: count,
            slots,
            next_lpid: set.next_lpid(),
            free_lpids: set.into_lpid_bits(),
            image,
            cmap,
        };
        let pool = Self::from_parts(file, sums, epoch, parts, poison)?;
        pool.gate_lock()?.gc_w = newest.gc_w;
        Ok(pool)
    }
}
