//! The header half of an open (card A-7d-B2; S-STORE §14 step 1): the lock, the
//! five header places, the choice of the meta; and, before a read-write open's
//! first other write, the fence and a new store's name.
//!
//! # How an open uses it
//!
//! [`open_read_only`] and [`open_read_write`] lock the file and choose the meta.
//! Neither writes, and an open that is refused, here or in a later step that only
//! reads (§14 steps 2 to 3b), leaves every file as it was. A read-write open then
//! calls [`ReadWrite::begin_writes`] "immediately before its first other write of
//! any kind"; the [`Fenced`] that it returns is the proof that it may write, and
//! holds the retire write of a fall-back (§14 step 4a).
//!
//! # Invariants this module owns
//!
//! - **I-ONE-OWNER, the open's side** (§14.1 "The lock"): "Every open ... takes
//!   this lock as its first act on the page file, before it reads or writes a byte
//!   of it and before it reads, lists or changes anything in `wal/`". It is taken
//!   on the handle that [`Header::file`] shares with the pool, and lasts as long
//!   as that handle. Mutants LOCK-AFTER-READ, LOCK-HANDLE-DROPPED.
//! - **A refused open writes nothing** (§2.2, §14.2): every refusal comes before
//!   the fence, that of the last image (54000) and a read error in the look at
//!   segment 0 included. Mutants FENCE-BEFORE-REFUSAL, LAST-IMAGE-OPENS.
//! - **I-META-COPIES, the fence** (§14 step 1): a meta place that this open could
//!   not read is zero on the device before anything else is written, so that no
//!   later open selects what it held. Mutant FENCE-SKIP.
//! - **I-OPEN-TRUST, the metas** (§14): the copies of the meta that the open
//!   recovers from are written again, and synced before anything else is written;
//!   and a place that reads as zeros is zeroed as an unreadable one is. Mutants
//!   META-NOT-REWRITTEN, FENCE-ONE-SYNC, FENCE-ZEROS-TRUSTED,
//!   FENCE-COPIES-UNSYNCED.
//! - **I-CREATE-WHOLE, the open's side** (§2.3, §14 step 1): an open that selected
//!   meta 0 and finds segment 0 whole and all zero makes the page file's name
//!   again, under the creation lock, after the fence. No other open touches the
//!   name. Mutants NAME-NOT-REMADE, NAME-ONLY-SYNCED, NAME-REMADE-USED,
//!   NAME-REMADE-UNLOCKED, NAME-REMADE-BEFORE-FENCE.
//!
//! What the rule selects is `open`'s, a pure function of the five blocks.
//!
//! Tests in `tests/header.rs`.

use std::fmt;
use std::sync::Arc;

use nucleus_env::{Env, EnvError, File, OpenMode};

use crate::ckpt::{PAGE_FILE, creation_lock, unfinished_name};
use crate::meta::{
    self, Identity, LAST_CKPT_ID, Meta, PAGE0_LEN, REPLICA_BLOCK_LEN, REPLICA_OFFSETS, intact_meta,
};
use crate::open::{Block, HeaderBlocks, OpenDecision, Selection, locate_page_size, select_meta};
use crate::store::StoreError;
use crate::wal::segment::{WalDir, segment_path};

/// The bytes of a header place that hold its record: §2.1's 4096 of page 0, and
/// the block that step 4 of a checkpoint writes in each of the four meta places.
const PLACE_LEN: usize = REPLICA_BLOCK_LEN;
const _: () = assert!(PAGE0_LEN == PLACE_LEN);

/// How much of segment 0 the look for a record reads at once.
const LOOK_LEN: usize = 64 * 1024;

/// A page file that this open has locked, and the metas it chose.
#[derive(Debug)]
pub struct Header<F: File> {
    /// The locked handle. The pool reads and writes through it, and a fall-back's
    /// second pool too: the lock goes with its last use (§14.1).
    pub file: Arc<F>,
    /// The file's identity, the newest meta and the previous one.
    pub selection: Selection,
    /// The boot id of every intact meta copy of this file that was read, in whatever
    /// place it lies: a `Close` of an older boot than one of them does not count
    /// (S-STORE §12.2 "When it counts"). A list, since serial order has no largest.
    pub boots: Vec<u32>,
}

/// A read-write open that has written nothing yet.
#[derive(Debug)]
pub struct ReadWrite<F: File> {
    /// The locked file and its metas.
    pub header: Header<F>,
    places: [MetaPlace; 4],
}

/// A read-write open whose fence is done: it may write.
#[derive(Debug)]
pub struct Fenced<F: File> {
    /// The locked file and its metas.
    pub header: Header<F>,
    places: [MetaPlace; 4],
}

/// One of the four meta places (§2.2, §2.4), with what this open read there.
#[derive(Debug)]
struct MetaPlace {
    at: u64,
    parity: usize,
    found: Found,
}

/// What the read of a header place gave.
enum Found {
    /// The bytes; those past the file's end are zero.
    Bytes(Box<[u8; PLACE_LEN]>),
    /// The read failed: "A place whose read fails holds an invalid copy" (§2.2).
    Failed(EnvError),
}

/// No byte of the place: a header record holds the file's `wal_key` (I-WAL-KEY).
impl fmt::Debug for Found {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Found::Bytes(_) => f.write_str("Bytes"),
            Found::Failed(e) => f.debug_tuple("Failed").field(e).finish(),
        }
    }
}

impl Found {
    fn block(&self) -> Block<'_> {
        match self {
            Found::Bytes(bytes) => Block::Read(&bytes[..]),
            Found::Failed(_) => Block::Unreadable,
        }
    }

    /// The intact copy that was read, whatever its fields hold.
    fn copy(&self) -> Option<Meta> {
        match self {
            Found::Bytes(bytes) => intact_meta(&bytes[..]).ok().map(|(meta, _)| meta),
            Found::Failed(_) => None,
        }
    }
}

/// Open the page file for reading only (§14.1): under a shared lock, so that no
/// read-write open and no creation runs beside it. Nothing is written.
///
/// # Errors
/// As [`open_read_write`], but the last image opens.
pub fn open_read_only<E: Env>(env: &E) -> Result<Header<E::File>, StoreError> {
    let file = page_file(env, OpenMode::Read)?;
    file.lock_shared()?;
    Ok(choose(Arc::new(file))?.0)
}

/// Open the page file for reading and writing (§14 step 1): under the exclusive
/// lock. Nothing is written before [`ReadWrite::begin_writes`].
///
/// # Errors
/// [`StoreError::NoStore`] (58030) if there is no page file; `Locked` (55006) if
/// another open or a creation holds it; [`StoreError::LaterFormat`] (55000) and
/// [`StoreError::Corrupt`] (XX001) as §2.2's open rule says; a read's own error
/// (58030) if the rule saw read errors and no damage;
/// [`StoreError::LastImage`] (54000) if no checkpoint can follow the newest image.
pub fn open_read_write<E: Env>(env: &E) -> Result<ReadWrite<E::File>, StoreError> {
    let file = page_file(env, OpenMode::ReadWrite)?;
    file.lock_exclusive()?;
    let (header, places) = choose(Arc::new(file))?;
    if header.selection.newest.ckpt_id >= LAST_CKPT_ID {
        return Err(StoreError::LastImage(header.selection.newest.ckpt_id));
    }
    Ok(ReadWrite { header, places })
}

/// The page file's handle, not locked and not read. Without the file, the error
/// names the unfinished ones (§2.3 "What an open does without the name").
fn page_file<E: Env>(env: &E, mode: OpenMode) -> Result<E::File, StoreError> {
    match env.open(PAGE_FILE, mode) {
        Err(EnvError::NotFound { .. }) => Err(StoreError::NoStore(no_store(env))),
        opened => Ok(opened?),
    }
}

/// What the error of a missing page file says.
fn no_store<E: Env>(env: &E) -> String {
    let names = match env.list_dir("") {
        Ok(names) => names,
        Err(e) => return format!("no file {PAGE_FILE}; its directory cannot be listed: {e}"),
    };
    let unfinished: Vec<_> = names.into_iter().filter(|n| is_unfinished(n)).collect();
    if unfinished.is_empty() {
        return format!("no file {PAGE_FILE}");
    }
    format!(
        "no file {PAGE_FILE}, but {}: left by creations that did not end, without a \
         committed transaction. While no creation and no open runs in this directory, \
         each may be removed with the directory wal-<id> of its id",
        unfinished.join(", ")
    )
}

/// Whether `name` is the page file's unfinished name for some id (§2.3).
fn is_unfinished(name: &str) -> bool {
    name.strip_prefix(PAGE_FILE)
        .and_then(|n| n.strip_prefix('.'))
        .and_then(|n| n.strip_suffix(".new"))
        .is_some_and(|id| {
            id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

/// Read the header places of the locked `file` and apply §2.2's open rule.
fn choose<F: File>(file: Arc<F>) -> Result<(Header<F>, [MetaPlace; 4]), StoreError> {
    let read = |at: u64| {
        let mut bytes = Box::new([0; PLACE_LEN]);
        match file.read_at(at, &mut bytes[..]) {
            Ok(_) => Found::Bytes(bytes),
            Err(e) => Found::Failed(e),
        }
    };
    let page0 = read(0);
    let replicas = REPLICA_OFFSETS.map(read);
    let [replica0, replica1] = &replicas;
    let blocks = [replica0.block(), replica1.block()];
    let page_size = locate_page_size(&page0.block(), &blocks).map(u64::from);
    let slots = page_size.map(|ps| [read(ps), read(2 * ps)]);
    let decision = select_meta(&HeaderBlocks {
        page0: page0.block(),
        replicas: blocks,
        slots: slots.as_ref().map(|[one, two]| [one.block(), two.block()]),
    });
    let selection = match decision {
        OpenDecision::Open(selection) => selection,
        OpenDecision::LaterFormat {
            place,
            format_version,
        } => {
            return Err(StoreError::LaterFormat {
                place,
                format_version,
            });
        }
        OpenDecision::Corrupt(why) => return Err(StoreError::Corrupt(why.to_string())),
        OpenDecision::AllUnreadable => {
            let all = [page0]
                .into_iter()
                .chain(replicas)
                .chain(slots.into_iter().flatten());
            let first = all.into_iter().find_map(|found| match found {
                Found::Failed(e) => Some(e),
                Found::Bytes(_) => None,
            });
            return Err(first.map_or_else(|| broken("no read failed".into()), StoreError::Env));
        }
    };
    let (Some(ps), Some([slot1, slot2])) = (page_size, slots) else {
        return Err(broken("a meta was chosen before its slot was found".into()));
    };
    let [replica0, replica1] = replicas;
    let [at0, at1] = REPLICA_OFFSETS;
    let place = |at, parity, found| MetaPlace { at, parity, found };
    let places = [
        place(ps, 0, slot1),
        place(at0, 0, replica0),
        place(2 * ps, 1, slot2),
        place(at1, 1, replica1),
    ];
    let of_file = |m: &Meta| m.identity.creation_uuid == selection.identity.creation_uuid;
    let copies = places.iter().filter_map(|p| p.found.copy());
    let boots = copies.filter(of_file).map(|m| m.boot_id).collect();
    let header = Header {
        file,
        selection,
        boots,
    };
    Ok((header, places))
}

impl<F: File> ReadWrite<F> {
    /// The meta places that this open could not read, by offset, with the error of
    /// each. [`ReadWrite::begin_writes`] zeroes them, and what they held is gone: a
    /// newer meta, perhaps.
    pub fn unread(&self) -> Vec<(u64, EnvError)> {
        let failed = |p: &MetaPlace| match &p.found {
            Found::Failed(e) => Some((p.at, e.clone())),
            Found::Bytes(_) => None,
        };
        self.places.iter().filter_map(failed).collect()
    }

    /// What a read-write open does "immediately before its first other write"
    /// (§14 step 1), when it recovers from `from`, the newest meta or, in a
    /// fall-back from an image that failed before any write, the previous one: the
    /// fence, and the name of a store in which nothing was ever committed.
    ///
    /// # Errors
    /// The first failure, after which the open has failed and writes nothing more.
    /// A read error in segment 0 comes before the first write.
    pub fn begin_writes<E: Env<File = F>>(
        self,
        env: &E,
        from: &Meta,
    ) -> Result<Fenced<F>, StoreError> {
        let ReadWrite { header, places } = self;
        let Selection {
            identity,
            newest,
            previous,
        } = &header.selection;
        if from != newest && previous.as_ref() != Some(from) {
            return Err(broken(format!("{from:?} was not chosen")));
        }
        let unproven = newest.ckpt_id == 0 && segment_0_is_blank(env, identity)?;
        fence(&*header.file, &places, from)?;
        if unproven {
            make_name_again(env, identity)?;
        }
        Ok(Fenced { header, places })
    }
}

/// The fence (§14 step 1): `from`'s copies again, each as it was read, and a sync;
/// then zeros where a read failed or gave zeros, and another sync.
///
/// `from` may be on no device: an earlier life ended before its sync, or the sync
/// failed. The device then holds the meta before it, whose own image before is the
/// one that this open counts as free. So `from` is made durable before anything
/// else is written (I-FREE-SAFE, I-TWO-GEN; mutant FENCE-COPIES-UNSYNCED).
fn fence<F: File>(file: &F, places: &[MetaPlace; 4], from: &Meta) -> Result<(), StoreError> {
    for place in places.iter().filter(|p| holds(p, from)) {
        if let Found::Bytes(bytes) = &place.found {
            file.write_at(place.at, &bytes[..])?;
        }
    }
    let blank = |p: &&MetaPlace| match &p.found {
        Found::Bytes(bytes) => is_zero(&bytes[..]),
        Found::Failed(_) => true,
    };
    file.sync_all()?;
    if places.iter().any(|p| blank(&p)) {
        zero(file, places.iter().filter(blank))?;
    }
    Ok(())
}

/// Whether `place` holds a valid copy of `meta` (§2.2 "A valid copy").
fn holds(place: &MetaPlace, meta: &Meta) -> bool {
    place.parity == meta::meta_parity(meta.ckpt_id) && place.found.copy().as_ref() == Some(meta)
}

/// Zeros over `places`, and their sync.
fn zero<'a, F: File>(
    file: &F,
    places: impl Iterator<Item = &'a MetaPlace>,
) -> Result<(), StoreError> {
    for place in places {
        file.write_at(place.at, &[0; PLACE_LEN])?;
    }
    Ok(file.sync_all()?)
}

/// Whether segment 0 is whole and holds no byte of a record (§14 step 1). A
/// segment that is missing or short is no new store's, and pass 1 judges it.
fn segment_0_is_blank<E: Env>(env: &E, identity: &Identity) -> Result<bool, StoreError> {
    let segment = match env.open(&segment_path(WalDir::of(identity), 0), OpenMode::Read) {
        Err(EnvError::NotFound { .. }) => return Ok(false),
        opened => opened?,
    };
    let len = u64::from(identity.wal_seg_size);
    let mut bytes = vec![0; LOOK_LEN];
    let mut at = 0;
    while at < len {
        let n = segment.read_at(at, &mut bytes)?;
        let read = bytes.get(..n).unwrap_or(&bytes);
        if read.is_empty() || !is_zero(read) {
            return Ok(false);
        }
        at += u64::try_from(n).map_err(|_| broken("a read past u64".into()))?;
    }
    Ok(true)
}

/// The page file's name, made again (§14 step 1): a sync proves an entry only if
/// it was made after the last sync that failed, so the file is renamed away and
/// back, under the lock that keeps every other sync of the directory out.
fn make_name_again<E: Env>(env: &E, identity: &Identity) -> Result<(), StoreError> {
    let creation = creation_lock(env)?;
    let unfinished = unfinished_name(identity);
    env.rename(PAGE_FILE, &unfinished)?;
    env.rename(&unfinished, PAGE_FILE)?;
    env.sync_dir("")?;
    drop(creation);
    Ok(())
}

impl<F: File> Fenced<F> {
    /// The retire write (§14 step 4a "Retiring meta `k`"), before a read-write
    /// fall-back writes anything from the previous meta: the newest meta's
    /// misplaced copies go first, then both places of its own parity. No later open
    /// selects it, over slots that this open is about to reuse.
    ///
    /// # Errors
    /// The first failure, after which the open has failed and writes nothing more.
    pub fn retire_newest(&self) -> Result<(), StoreError> {
        let Selection {
            identity,
            newest,
            previous,
        } = &self.header.selection;
        if previous.is_none() {
            return Err(broken("the only meta is not retired".into()));
        }
        let own = meta::meta_parity(newest.ckpt_id);
        let is_newest = |m: &Meta| {
            m.ckpt_id == newest.ckpt_id && m.identity.creation_uuid == identity.creation_uuid
        };
        let misplaced =
            |p: &&MetaPlace| p.parity != own && p.found.copy().is_some_and(|m| is_newest(&m));
        let file = &*self.header.file;
        zero(file, self.places.iter().filter(misplaced))?;
        zero(file, self.places.iter().filter(|p| p.parity == own))
    }
}

fn is_zero(bytes: &[u8]) -> bool {
    bytes.iter().all(|b| *b == 0)
}

/// An engine invariant violation.
fn broken(what: String) -> StoreError {
    StoreError::Internal(format!("the open: {what}"))
}
