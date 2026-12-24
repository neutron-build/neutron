//! The memory account an allocation is charged to before it is made
//! (docs/R-1-memory.md §2.3, §2.4, §6.4).
//!
//! Invariants owned:
//! - **M1, charge first**: every buffer of this crate whose size depends on the data or the
//!   plan is held with a [`Reservation`] that was granted before the allocation.
//! - **M3, no wait**: a charge is granted or refused at once. A refusal changes nothing;
//!   the caller spills, takes fewer rows or fails with 53200.
//! - What was charged is credited when its reservation drops, on every path.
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
