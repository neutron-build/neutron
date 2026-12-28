//! The newest probe (card B-1c-E): the newest committed version of one key, in one seek
//! (docs/S-STORE.md §8.2, I-NEWEST).
//!
//! A write asks for it once it holds the key's lock, and the lock is released only after the
//! holder's commit is visible (C-COMMIT-ORDER), so no apply to the key is in flight and the
//! answer is the newest committed version (docs/C-T0-txn-protocol.md §5.1 "The checks run after
//! the lock"; S-STORE §8.2 "Precondition"). Card B-1c-C's rules, the RR check and the unique
//! check, are its callers; this module is only the probe.
//!
//! One descent to `seek_newest(k)`, the head of the key's group, and one look at the entry it
//! lands on (S-STORE §7.2, §8.2):
//!
//! - an entry that does not start with `prefix(k)` is another key's: [`Newest::None`];
//! - the tag says live or tombstone, and the key's suffix says at which ts (I-NEWEST; mutants
//!   NEWEST-SKIPS-TOMB, UNIQUE-TOMB-LIVE, NEWEST-NO-PREFIX-CHECK). The value is not read, and a
//!   chain neither: what a live value is, a later read decides;
//! - a provisional entry at the head (§7.3 tags 6–8) is XX001 for now (card B-1c-E, E-3): no
//!   card writes one before B-1d, and none survives a boot, so one here is a state this build
//!   cannot be in; silence would hide it. B-1d gives it the head-first rule of §8.
//!
//! **How an error is told** (card B-1c-E, E-2; S-STORE §9.2 "Client reads never poison"). The
//! probe mutates nothing, so its XX001 is returned to its caller and the store goes on; it is
//! [`TxnError::Read`], with the class of what failed. A stopped store tells
//! [`TxnError::Stopped`]: every call into it returns the poison's error (§9.2 item 2), and a
//! read that met it was refused before it read a byte. The error comes first and the look at
//! the mark after it (mutants READ-AS-STOPPED, STOPPED-AS-READ). The probe never makes the
//! mark itself (mutant CLIENT-READ-POISONS): an engine invariant violation that a read raises
//! is marked by the store, wherever it is raised (§9.2), and is then told as any stopped
//! store's error. A tree that is not there is a read's XX001 too, as a write into one is the
//! apply's (S-STORE §9.1).

use nucleus_env::Env;
use nucleus_store::StoreError;
use nucleus_store::btree::{EntryPair, LiveTree, Rooted};
use nucleus_store::entry::{decode_key, decode_value, prefix, seek_newest};
use nucleus_store::sync::Primitives;

use crate::commit::Txns;
use crate::{TreeId, TxnError};

/// The newest committed version of a key, as [`Txns::newest`] answers it (S-STORE §8.2). Its
/// liveness is all the rules of §5.1 need: a tombstone is not live (C-T0 §5.1 "a tombstone is
/// not live", `engine.rs:465`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Newest {
    /// The key has no entry: it was never written, or GC took its tombstone, which has nothing
    /// older (S-STORE §8.2 "GC cannot change the answer": for both rules that tombstone and no
    /// entry give the same answer).
    None,
    /// A live value, committed at `ts` (tags 0, 2, 4 and 5 of §7.3).
    Live {
        /// The commit's ts.
        ts: u64,
    },
    /// A tombstone: the key was deleted at `ts` (tags 1 and 3 of §7.3).
    Tombstone {
        /// The commit's ts.
        ts: u64,
    },
}

impl Newest {
    /// The ts of the newest version, or `None` when the key has none.
    pub fn ts(self) -> Option<u64> {
        match self {
            Newest::None => None,
            Newest::Live { ts } | Newest::Tombstone { ts } => Some(ts),
        }
    }

    /// Whether the newest version is a live value.
    pub fn is_live(self) -> bool {
        matches!(self, Newest::Live { .. })
    }
}

/// A tree that is not there: an XX001 of whoever reads it (S-STORE §6.8, §9.1).
pub(crate) fn not_there(tree: TreeId) -> StoreError {
    StoreError::Corrupt(format!("tree {tree} is not there (S-STORE §6.8)"))
}

/// A provisional entry at the head of a group in a build that writes none (card B-1c-E, E-3).
pub(crate) fn provisional(tree: TreeId, key: &[u8]) -> StoreError {
    StoreError::Corrupt(format!(
        "tree {tree}: a provisional entry is at the head of the group of the key {key:02x?}, \
         and no card of this build writes one (S-STORE §7.3, §8.2)"
    ))
}

impl<E, P> Txns<E, P>
where
    E: Env + Send + Sync + 'static,
    E::File: Send + Sync,
    P: Primitives,
{
    /// The newest committed version of `key` in `tree` (S-STORE §8.2, I-NEWEST). The caller
    /// holds the key's lock, so no apply to it is in flight (§8.2 "Precondition"; C-T0 §5.1).
    /// One seek at `seek_newest(key)`, the head of the key's group; an entry of another key
    /// there means the key has none. The value is not read, and a chain neither.
    ///
    /// # Errors
    ///
    /// [`TxnError::Read`] (XX001): the key's leaf fails a check of what the device returned
    /// (S-STORE §3.3), the entry does not decode (§7.2), a provisional entry is at the head
    /// (card B-1c-E, E-3), or the tree is not there; the store goes on (§9.2 "Client reads
    /// never poison"). Another class, as 58030, when the read itself failed. The probe marks
    /// nothing: an engine invariant violation is marked by the store, and is then told as
    /// below.
    ///
    /// [`TxnError::Stopped`]: the store has stopped, and every call returns the poison's error
    /// (§9.2 item 2).
    pub fn newest(&self, tree: TreeId, key: &[u8]) -> Result<Newest, TxnError> {
        let head = seek_newest(key);
        let found = self.seek(tree, &head).map_err(|e| self.read_failed(e))?;
        let Some((entry_key, value)) = found else {
            return Ok(Newest::None);
        };
        // Another key's entry: the group of `key` is empty, or lies wholly behind a key that
        // sorts after it (I-ENC-ORDER: the group of `key` ends where `upper(key)` does).
        if !entry_key.starts_with(&prefix(key)) {
            return Ok(Newest::None);
        }
        let (_, ts) = decode_key(&entry_key).map_err(|e| self.read_failed(e))?;
        let view = decode_value(&value).map_err(|e| self.read_failed(e))?;
        if view.is_provisional() {
            return Err(self.read_failed(provisional(tree, key)));
        }
        Ok(if view.is_tombstone() {
            Newest::Tombstone { ts }
        } else {
            Newest::Live { ts }
        })
    }

    /// The first entry of `tree` at or after `from`, with its value: one descent (S-STORE
    /// §6.6). `None` at the end of the tree. The store's own call looks at the mark first, and
    /// a tree that is `dropping` or absent answers `Gone`, as it does to a write. Card B-1c-C's
    /// reads ([`crate::ops`]) go through it too.
    pub(crate) fn seek(&self, tree: TreeId, from: &[u8]) -> Result<Option<EntryPair>, StoreError> {
        let found = self
            .store()
            .directory
            .tree(tree)?
            .ok_or_else(|| not_there(tree))?;
        let live = LiveTree::new(&self.store().pool, &found);
        match live.seek_ge(from)? {
            Rooted::Live(found) => Ok(found),
            Rooted::Gone => Err(not_there(tree)),
        }
    }

    /// How a read's error is told (card B-1c-E, E-2): the error comes first, then the look at
    /// the mark. The store has stopped: every call into it answers the poison's error, and the
    /// read tells that, whatever its own error was (S-STORE §9.2 item 2). The store goes on: a
    /// client read's failure marks nothing (§9.2 "Client reads never poison", and an engine
    /// invariant violation was marked by the store as it was raised), and the read tells the
    /// error's own class. The probe makes no mark.
    pub(crate) fn read_failed(&self, e: StoreError) -> TxnError {
        match self.store().pool.poison().class() {
            Some(class) => TxnError::Stopped(class),
            None => TxnError::Read {
                class: e.sqlstate(),
                detail: e.to_string(),
            },
        }
    }
}
