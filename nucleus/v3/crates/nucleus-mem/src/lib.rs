//! `nucleus-mem`: the memory accounts of a store instance (docs/R-1-memory.md §2.3, §2.4).
//!
//! Invariants owned:
//! - **M1, charge first**: what is held with a [`Reservation`] was granted before the
//!   allocation. A [`List`] keeps to it by itself.
//! - **M3, no wait**: a charge is granted or refused at once, and a refusal changes nothing;
//!   the caller spills, takes less or fails with 53200. A buffer that the allocator refuses
//!   though the account granted it is a refusal too, never an abort.
//! - What was charged is credited when its reservation drops, on every path.
//!
//! **Who pays.** A buffer's charge lives in the thing that holds the buffer, so whoever drops
//! the last handle pays back.
//!
//! R-1-A's ledger implements [`Account`] for the store, a session and a transaction.
//! [`Capped`] is a node below another one with a cap of its own.
//!
//! The code comes from `nucleus-exec`'s `memory.rs` (card C-4-0a). The executor keeps its own
//! until a card of its lane takes this crate: its accounts answer with the executor's error, and
//! its test kit brings other errors than memory's in through them.
#![forbid(unsafe_code)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// 53200: a charge that an account did not grant, or a buffer that the allocator did not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("out of memory: a request of {wanted} bytes was refused")]
pub struct Refused {
    /// The bytes asked for.
    pub wanted: usize,
}

/// An account of the memory budget. It is shared by reference count and safe to share, so
/// that nothing here assumes one thread or several (PLAN-v3 N10).
pub trait Account: std::fmt::Debug + Send + Sync {
    /// Grant `bytes` more, or refuse at once and change nothing.
    fn charge(&self, bytes: usize) -> Result<(), Refused>;
    /// Give `bytes` back.
    fn credit(&self, bytes: usize);
}

/// An account with a cap of its own, charged to the account above it as well
/// (docs/R-1-memory.md §2.3 "Accounts nest").
#[derive(Debug)]
pub struct Capped {
    cap: usize,
    used: AtomicUsize,
    peak: AtomicUsize,
    above: Option<Arc<dyn Account>>,
}

impl Capped {
    /// An account of at most `cap` bytes, below `above` when there is one.
    pub fn new(cap: usize, above: Option<Arc<dyn Account>>) -> Arc<Capped> {
        Arc::new(Capped {
            cap,
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            above,
        })
    }

    /// The bytes charged now.
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    /// The most bytes that were charged at once.
    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }
}

impl Account for Capped {
    fn charge(&self, bytes: usize) -> Result<(), Refused> {
        let full = Refused { wanted: bytes };
        let grant = |used: usize| used.checked_add(bytes).filter(|sum| *sum <= self.cap);
        let before = self
            .used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, grant)
            .map_err(|_| full)?;
        if let Some(above) = &self.above
            && let Err(refused) = above.charge(bytes)
        {
            self.used.fetch_sub(bytes, Ordering::Relaxed);
            return Err(refused);
        }
        self.peak.fetch_max(before + bytes, Ordering::Relaxed);
        Ok(())
    }

    fn credit(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::Relaxed);
        if let Some(above) = &self.above {
            above.credit(bytes);
        }
    }
}

/// Room for `len` items, twice what there was when the account has that. The new buffer is
/// charged while the old one is still held, as both may exist during the move. On a refusal
/// nothing has changed.
#[inline]
fn room<T>(items: &mut Vec<T>, len: usize, memory: &mut Reservation) -> Result<(), Refused> {
    if len <= items.capacity() {
        return Ok(());
    }
    more_room(items, len, memory)
}

#[cold]
fn more_room<T>(items: &mut Vec<T>, len: usize, memory: &mut Reservation) -> Result<(), Refused> {
    let old = items.capacity();
    let bytes = |capacity: usize| capacity.saturating_mul(size_of::<T>());
    let twice = len.max(old.saturating_mul(2));
    if take(items, twice, bytes(twice), memory).is_err() {
        take(items, len, bytes(len), memory)?;
    }
    memory.shrink(bytes(old));
    Ok(())
}

/// Charge `bytes` and make room for `len` items in all, or do neither.
fn take<T>(
    items: &mut Vec<T>,
    len: usize,
    bytes: usize,
    memory: &mut Reservation,
) -> Result<(), Refused> {
    memory.grow(bytes)?;
    items
        .try_reserve_exact(len.saturating_sub(items.len()))
        .map_err(|_| {
            memory.shrink(bytes);
            Refused { wanted: bytes }
        })
}

/// A list whose buffer is charged before it is made.
#[derive(Debug)]
pub struct List<T> {
    items: Vec<T>,
    memory: Reservation,
}

impl<T> List<T> {
    /// An empty list, which has no buffer yet.
    pub fn new(account: &Arc<dyn Account>) -> List<T> {
        List {
            items: Vec::new(),
            memory: Reservation::new(account),
        }
    }

    /// Room for `more` items, so that the next `more` calls of [`List::push`] are granted.
    pub fn room(&mut self, more: usize) -> Result<(), Refused> {
        let len = self.items.len().saturating_add(more);
        room(&mut self.items, len, &mut self.memory)
    }

    /// Add an item. When it is refused the list is as it was, and the item is gone.
    #[inline]
    pub fn push(&mut self, item: T) -> Result<(), Refused> {
        self.room(1)?;
        self.items.push(item);
        Ok(())
    }

    /// Drop what lies behind the first `len`. The buffer stays, and its charge.
    pub fn truncate(&mut self, len: usize) {
        self.items.truncate(len);
    }

    /// The bytes it has charged.
    pub fn charged(&self) -> usize {
        self.memory.bytes()
    }
}

impl<T> std::ops::Deref for List<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.items
    }
}

impl<T> std::ops::DerefMut for List<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        &mut self.items
    }
}

/// Bytes granted by an account, credited when this drops.
#[derive(Debug)]
pub struct Reservation {
    account: Arc<dyn Account>,
    bytes: usize,
}

impl Reservation {
    /// A reservation of nothing yet.
    pub fn new(account: &Arc<dyn Account>) -> Reservation {
        Reservation {
            account: Arc::clone(account),
            bytes: 0,
        }
    }

    /// Charge `more` bytes on top. On a refusal the reservation is as it was.
    pub fn grow(&mut self, more: usize) -> Result<(), Refused> {
        self.account.charge(more)?;
        self.bytes += more;
        Ok(())
    }

    /// Give `less` bytes back, all of them when it holds fewer.
    pub fn shrink(&mut self, less: usize) {
        let less = less.min(self.bytes);
        self.bytes -= less;
        self.account.credit(less);
    }

    /// The bytes held.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// The account it is charged to.
    pub fn account(&self) -> &Arc<dyn Account> {
        &self.account
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.account.credit(self.bytes);
    }
}
