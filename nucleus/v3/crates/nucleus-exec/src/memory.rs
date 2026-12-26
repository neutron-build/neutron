//! The memory account an allocation is charged to before it is made
//! (docs/R-1-memory.md §2.3, §2.4, §6.4).
//!
//! Invariants owned:
//! - **M1, charge first**: every buffer of this crate whose size depends on the data or the
//!   plan is held with a [`Reservation`] that was granted before the allocation.
//! - **M3, no wait**: a charge is granted or refused at once. A refusal changes nothing;
//!   the caller spills, takes fewer rows or fails with 53200. A buffer that the allocator
//!   refuses though the account granted it is a refusal too, never an abort.
//! - What was charged is credited when its reservation drops, on every path.
//!
//! **Who pays.** A buffer's charge lives in the thing that holds the buffer (a
//! [`crate::Vector`], a [`List`], an error's text), so whoever drops the last handle pays
//! back, and a handle that is passed on stays charged where it was made. Hence one rule for
//! an operator:
//! - what it **gives on** is charged to the statement's account, `Context::account`;
//! - what it **keeps** from one call to the next is charged to its own account (`op_mem`),
//!   which it does by copying the rows into vectors of that account ([`crate::Vector::append`]).
//!   A batch that it was given and holds on to is charged to somebody else: its own cap would
//!   never be reached, and it would never spill.
//!
//! Whoever makes the plan makes that account, a [`Capped`] of `op_mem` below the statement's,
//! one for each operator that keeps rows, and gives it to the operator's constructor. It lives
//! as long as the operator: a [`crate::pipeline::Operator::reset`] keeps it, with the charges of
//! the buffers that stay. A cap that is reached is a refusal like any other, which the operator
//! answers by spilling when it can.
//!
//! **Not charged**, and bounded without looking at the data:
//! - objects of a fixed size, of which a plan has so many for each of its nodes: an operator, a
//!   pipeline, an evaluator, an account, an `Arc`'s or a `Box`'s own words;
//! - an error's own struct and a text that is a literal of this crate;
//! - by an operator to its own account, the one batch of each input that it has in hand, which
//!   stays charged to the statement: one it was given until the last `more` for it, one it
//!   pulled until it asks for the next. **It drops that one first** (`self.hand = None`, then
//!   `self.hand = self.other.next(cx)?`): the statement never pays for two, and a filter on
//!   that side gives its input's columns on, so it seems to keep what its puller holds.
//!
//! R-1's ledger implements [`Account`] for a statement. [`Capped`] is the node below it
//! that an operator with a budget of its own (`op_mem`) uses.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::error::ExecError;

/// An account of the memory budget. It is shared by reference count and safe to share, so
/// that nothing here assumes one thread or several (PLAN-v3 N10).
pub trait Account: std::fmt::Debug + Send + Sync {
    /// Grant `bytes` more, or refuse at once and change nothing.
    fn charge(&self, bytes: usize) -> Result<(), ExecError>;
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
    fn charge(&self, bytes: usize) -> Result<(), ExecError> {
        let full = ExecError::OutOfMemory { wanted: bytes };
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
pub(crate) fn room<T>(
    items: &mut Vec<T>,
    len: usize,
    memory: &mut Reservation,
) -> Result<(), ExecError> {
    if len <= items.capacity() {
        return Ok(());
    }
    more_room(items, len, memory)
}

#[cold]
fn more_room<T>(items: &mut Vec<T>, len: usize, memory: &mut Reservation) -> Result<(), ExecError> {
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
) -> Result<(), ExecError> {
    memory.grow(bytes)?;
    items
        .try_reserve_exact(len.saturating_sub(items.len()))
        .map_err(|_| {
            memory.shrink(bytes);
            ExecError::OutOfMemory { wanted: bytes }
        })
}

/// `len` times `value`, charged first, with `own` bytes for what holds them.
pub(crate) fn filled<T: Copy>(
    value: T,
    len: usize,
    own: usize,
    memory: &mut Reservation,
) -> Result<Vec<T>, ExecError> {
    let mut items = Vec::new();
    let bytes = len.saturating_mul(size_of::<T>()).saturating_add(own);
    take(&mut items, len, bytes, memory)?;
    items.resize(len, value);
    Ok(items)
}

/// A list whose buffer is charged before it is made: what an operator, a program or a batch
/// keeps a number of things in that depends on the data or the plan.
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

    /// A list of these items and no room for more.
    pub fn of<I>(items: I, account: &Arc<dyn Account>) -> Result<List<T>, ExecError>
    where
        I: IntoIterator<Item = T, IntoIter: ExactSizeIterator>,
    {
        let mut list = List::new(account);
        list.extend(items)?;
        Ok(list)
    }

    /// Room for `more` items, so that the next `more` calls of [`List::push`] are granted.
    pub fn room(&mut self, more: usize) -> Result<(), ExecError> {
        let len = self.items.len().saturating_add(more);
        room(&mut self.items, len, &mut self.memory)
    }

    /// Whether the next [`List::push`] is granted without a charge.
    pub fn has_room(&self) -> bool {
        self.items.len() < self.items.capacity()
    }

    /// Add an item. When it is refused the list is as it was, and the item is gone.
    #[inline]
    pub fn push(&mut self, item: T) -> Result<(), ExecError> {
        self.room(1)?;
        self.items.push(item);
        Ok(())
    }

    /// Add these items. When it is refused the list is as it was.
    pub fn extend<I>(&mut self, items: I) -> Result<(), ExecError>
    where
        I: IntoIterator<Item = T, IntoIter: ExactSizeIterator>,
    {
        let items = items.into_iter();
        let len = items.len();
        self.room(len)?;
        self.items.extend(items.take(len));
        Ok(())
    }

    /// Take the last item off.
    pub fn pop(&mut self) -> Option<T> {
        self.items.pop()
    }

    /// Drop the items that `keep` is false for. The buffer stays, and its charge.
    pub fn retain(&mut self, keep: impl FnMut(&T) -> bool) {
        self.items.retain(keep);
    }

    /// Drop what lies behind the first `len`. The buffer stays, and its charge.
    pub fn truncate(&mut self, len: usize) {
        self.items.truncate(len);
    }

    /// The list for many holders, of whom none can change it; what they share it by is
    /// charged too.
    pub fn share(mut self) -> Result<Arc<List<T>>, ExecError> {
        let counts = 2 * size_of::<usize>();
        self.memory.grow(size_of::<List<T>>() + counts)?;
        Ok(Arc::new(self))
    }

    /// Who is charged.
    pub(crate) fn account(&self) -> &Arc<dyn Account> {
        &self.memory.account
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
    pub fn grow(&mut self, more: usize) -> Result<(), ExecError> {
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
