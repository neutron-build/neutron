//! The table of row locks (card B-1b-A): for each key of a tree, who holds it, in which of the
//! four modes, and the seq at which each mode and the data flag was first held. C-T0 §2.2 "Lock
//! table", §5.1 "Undo-acquire", §5.5 step 3 and §6.1 "Modes, conflicts, release" are its text.
//!
//! Card B-1b-B puts the runs of an escalation beside a tree's keys, B-2a the relation and advisory
//! locks, B-2c the look for data holders, and B-1c-C the operations' own rules.

use std::collections::BTreeMap;
use std::sync::Arc;

use nucleus_env::Env;
use nucleus_mem::{Account, List, Refused, Reservation};
use nucleus_store::sync::{Mutex, Primitives};

use crate::wait::{Acquire, Blocker, Owner, Session, Waits};
use crate::write_set::{Change, Exclusive};
use crate::{Seq, TreeId, TxnError};

#[cfg(test)]
mod tests;

/// A row-lock mode: PostgreSQL's four, weakest first (C-T0 §6.1 "Row-lock modes"). A mode's
/// number is its bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum RowMode {
    /// `FOR KEY SHARE`: what a foreign key takes on the row it refers to.
    KeyShare = 1,
    /// `FOR SHARE`.
    Share = 2,
    /// `FOR NO KEY UPDATE`: a write that changes no key column.
    NoKeyUpdate = 4,
    /// `FOR UPDATE`: a delete, or a write that changes a key column.
    Update = 8,
}

impl From<Exclusive> for RowMode {
    fn from(mode: Exclusive) -> RowMode {
        match mode {
            Exclusive::NoKeyUpdate => RowMode::NoKeyUpdate,
            Exclusive::Update => RowMode::Update,
        }
    }
}

impl RowMode {
    /// The mode that a change of the write set asks for (C-T0 §6.1 "The requested mode of each
    /// operation"): a write that changes no key column takes NO KEY UPDATE, any other write and a
    /// delete take UPDATE, and a lock takes its own.
    pub fn of(change: &Change<'_>) -> RowMode {
        match change {
            Change::Write { key_changed, .. } => {
                if *key_changed {
                    RowMode::Update
                } else {
                    RowMode::NoKeyUpdate
                }
            }
            Change::Delete { .. } => RowMode::Update,
            Change::Lock(mode) => (*mode).into(),
        }
    }

    /// The modes it conflicts with, one bit each (C-T0 §6.1 "The conflicts are symmetric"): KEY
    /// SHARE with UPDATE; SHARE with NO KEY UPDATE and UPDATE; NO KEY UPDATE with SHARE, NO KEY
    /// UPDATE and UPDATE; UPDATE with all four. A transaction's own modes never conflict with
    /// each other, so whoever asks leaves its own entry out.
    pub fn against(self) -> u8 {
        match self {
            RowMode::KeyShare => RowMode::Update as u8,
            RowMode::Share => RowMode::NoKeyUpdate as u8 | RowMode::Update as u8,
            RowMode::NoKeyUpdate => {
                RowMode::Share as u8 | RowMode::NoKeyUpdate as u8 | RowMode::Update as u8
            }
            RowMode::Update => {
                RowMode::KeyShare as u8
                    | RowMode::Share as u8
                    | RowMode::NoKeyUpdate as u8
                    | RowMode::Update as u8
            }
        }
    }

    /// Its bit: the number it is.
    const fn bit(self) -> u8 {
        self as u8
    }
}

/// What one owner holds on one key: the seq at which each of the four modes, and the data flag,
/// was first held (C-T0 §5.5; card B-1b-A, L-4). 0 is not held.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Holds {
    first: [Seq; 4],
    data: Seq,
}

impl Holds {
    /// A bit for each mode held.
    fn modes(self) -> u8 {
        let [key_share, share, no_key_update, update] = self.first;
        u8::from(key_share != 0)
            | u8::from(share != 0) << 1
            | u8::from(no_key_update != 0) << 2
            | u8::from(update != 0) << 3
    }

    /// The seq at which `mode` was first held, to change.
    fn first_mut(&mut self, mode: RowMode) -> &mut Seq {
        match mode {
            RowMode::KeyShare => &mut self.first[0],
            RowMode::Share => &mut self.first[1],
            RowMode::NoKeyUpdate => &mut self.first[2],
            RowMode::Update => &mut self.first[3],
        }
    }

    /// The rule of a seq that may come again (C-T0 §5.5 "A mode taken again keeps its first seq,
    /// or gets the new one if that is lower"; card B-1b-A, L-5): kept if it is held, at the lower
    /// of the two. A BEFORE trigger's command runs at a later seq than the operation that goes on
    /// after it, so a later one may come first.
    fn least(held: Seq, seq: Seq) -> Seq {
        if held == 0 { seq } else { held.min(seq) }
    }

    /// With `mode` taken at `seq`, by [`Holds::least`].
    fn with(self, mode: RowMode, seq: Seq) -> Holds {
        let mut holds = self;
        let first = holds.first_mut(mode);
        *first = Holds::least(*first, seq);
        holds
    }

    /// Whether the data flag is set: the owner's top layer on the key has data (C-T0 §2.2).
    fn has_data(self) -> bool {
        self.data != 0
    }
}

/// One owner's entry on a key.
struct Entry<P: Primitives> {
    owner: Arc<Owner<P>>,
    holds: Holds,
}

impl<P: Primitives> Entry<P> {
    /// Whether its owner has ended, by the one read that decides it (C-T0 §2.2 "Ended owners are
    /// free"): an ended owner's entry conflicts with nothing.
    fn ended(&self) -> bool {
        self.owner.blocker().is_none()
    }
}

/// Who holds a key: one owner, or many, which is two or more.
enum Holders<P: Primitives> {
    One(Entry<P>),
    Many(Vec<Entry<P>>),
}

impl<P: Primitives> Holders<P> {
    /// Every entry, in order.
    fn entries(&self) -> impl Iterator<Item = &Entry<P>> {
        let (one, many): (Option<&Entry<P>>, &[Entry<P>]) = match self {
            Holders::One(only) => (Some(only), &[]),
            Holders::Many(many) => (None, many),
        };
        one.into_iter().chain(many)
    }

    /// `owner`'s entry, if it holds the key.
    fn mine(&self, owner: &Arc<Owner<P>>) -> Option<&Entry<P>> {
        self.entries()
            .find(|entry| Arc::ptr_eq(&entry.owner, owner))
    }

    /// [`Holders::mine`], to change.
    fn mine_mut(&mut self, owner: &Arc<Owner<P>>) -> Option<&mut Entry<P>> {
        match self {
            Holders::One(only) => {
                if Arc::ptr_eq(&only.owner, owner) {
                    Some(only)
                } else {
                    None
                }
            }
            Holders::Many(many) => many
                .iter_mut()
                .find(|entry| Arc::ptr_eq(&entry.owner, owner)),
        }
    }

    /// Every entry but `owner`'s, in order.
    fn others<'a>(&'a self, owner: &'a Arc<Owner<P>>) -> impl Iterator<Item = &'a Entry<P>> + 'a {
        self.entries()
            .filter(move |entry| !Arc::ptr_eq(&entry.owner, owner))
    }

    /// `owner`'s entry on a key where it has none: the ended entries give way, and those that
    /// stay keep their order around the new one (C-T0 §2.2 "an acquirer replaces it"). The
    /// caller has looked, so no live entry conflicts with it.
    fn replace(old: Option<Holders<P>>, owner: Arc<Owner<P>>, holds: Holds) -> Holders<P> {
        let mut stays = match old {
            None => Vec::new(),
            Some(Holders::One(only)) if only.ended() => Vec::new(),
            Some(Holders::One(only)) => vec![only],
            Some(Holders::Many(many)) => many,
        };
        stays.retain(|entry| !entry.ended());
        if stays.is_empty() {
            return Holders::One(Entry { owner, holds });
        }
        stays.push(Entry { owner, holds });
        Holders::Many(stays)
    }

    /// Take `owner`'s entry out, if it is there: `true` if it is `owner`'s.
    ///
    /// A `Many` keeps its shape: with one entry left it is a `One`, and a list with more room
    /// than it needs gives it back. A `One` is the key's last holder, so the caller, who holds
    /// the key's map, takes the key out instead; nothing is changed here for it.
    fn remove(&mut self, owner: &Arc<Owner<P>>) -> bool {
        match self {
            Holders::One(only) => Arc::ptr_eq(&only.owner, owner),
            Holders::Many(many) => {
                let before = many.len();
                many.retain(|entry| !Arc::ptr_eq(&entry.owner, owner));
                if many.len() == before {
                    return false;
                }
                self.settle();
                true
            }
        }
    }

    /// A `Many` with one entry left is a `One`, and a list with more room than twice its length
    /// and two gives it back.
    fn settle(&mut self) {
        let Holders::Many(many) = self else {
            return;
        };
        if many.len() == 1 {
            if let Some(only) = many.pop() {
                *self = Holders::One(only);
            }
            return;
        }
        if many.capacity() > 2 * many.len() + 2 {
            many.shrink_to_fit();
        }
    }
}

/// One tree's table: the key's holders by key.
type Keys<P> = BTreeMap<Arc<[u8]>, Holders<P>>;

/// One tree's table: one partition for now, behind [`Tree::partition`], so that B-7 can split it
/// with no change for any caller (C-T0 §2.2 "Concurrency"; card B-1b-A, L-1).
struct Tree<P: Primitives> {
    id: TreeId,
    keys: Mutex<P, Keys<P>>,
}

impl<P: Primitives> Tree<P> {
    /// What an entry pays for, charged to `lock_mem` as if it were alone on its key (C-T0 §6.1
    /// "Memory"; card B-1b-A, L-7): three times a map item, since a node of the map is at least 5
    /// of 11 full, and 32 for the key's `Arc` and the allocator.
    const ENTRY: usize = 3 * size_of::<(Arc<[u8]>, Holders<P>)>() + 32;

    /// The one place a partition's mutex is taken. It is a leaf (C-T0 §2.6 "Short internal
    /// mutexes"): held alone, never with a shard's, and nothing is charged, stopped, asked or
    /// woken under it.
    fn partition<'a, E: Env>(
        &'a self,
        waits: &'a Waits<E, P>,
    ) -> Result<crate::wait::Held<'a, E, P, Keys<P>>, TxnError> {
        waits.hold(&self.keys)
    }
}

/// A state this module did not make, found under a mutex (C-T0 §2.2: a handle never misses;
/// S-STORE §9.2). The mutex is let go first, then the store stops.
struct Broken;

/// Change the key's holders under the partition's mutex of `tree`. `change` runs with the mutex
/// held and nothing else; whatever it answers is returned once the mutex is let go, and a
/// [`Broken`] then stops the store (XX000).
fn under<E: Env, P: Primitives, T>(
    waits: &Waits<E, P>,
    tree: &Tree<P>,
    key: &[u8],
    change: impl FnOnce(&mut Keys<P>, &[u8]) -> Result<T, Broken>,
) -> Result<T, TxnError> {
    let mut keys = tree.partition(waits)?;
    let done = change(&mut keys, key);
    drop(keys);
    done.map_err(|_| waits.stop())
}

/// Take `owner`'s entry out of the key, if it is there: by the owner's pointer, never by the key
/// alone, since after an end another transaction may have replaced the entry (C-T0 §3.3 "Purge").
/// `true` if one went.
fn take_mine<P: Primitives>(keys: &mut Keys<P>, key: &[u8], owner: &Arc<Owner<P>>) -> bool {
    match keys.get_mut(key) {
        None => false,
        Some(Holders::One(only)) if Arc::ptr_eq(&only.owner, owner) => {
            keys.remove(key);
            true
        }
        Some(holders) => holders.remove(owner),
    }
}

/// The trees that have a table, by id.
type Directory<P> = BTreeMap<TreeId, Arc<Tree<P>>>;

/// The store's row locks: the directory of the trees that have a table, in shards (C-T0 §2.2
/// "Concurrency"; card B-1b-A, L-2). A shard's mutex is taken once for each transaction and tree
/// at the start and once at the end, so no global mutex is on the paths.
pub struct RowLocks<E: Env, P: Primitives> {
    waits: Arc<Waits<E, P>>,
    trees: Box<[Mutex<P, Directory<P>>]>,
}

impl<E: Env, P: Primitives> RowLocks<E, P> {
    /// The directory's shards: a tree's is the remainder of its id.
    const SHARDS: u64 = 64;

    /// The directory of a store whose waits are `waits`. It is made where the store is opened,
    /// before any thread has a transaction.
    pub fn new(waits: Arc<Waits<E, P>>) -> Arc<Self> {
        let shards = (0..Self::SHARDS)
            .map(|_| Mutex::new(BTreeMap::new()))
            .collect();
        Arc::new(RowLocks {
            waits,
            trees: shards,
        })
    }

    /// The shard of `tree`'s directory, held. A leaf, as a partition's mutex is (C-T0 §2.6):
    /// never held with one of them, and nothing is charged or woken under it.
    fn shard(&self, tree: TreeId) -> Result<crate::wait::Held<'_, E, P, Directory<P>>, TxnError> {
        let shard = self
            .trees
            .get((tree % Self::SHARDS) as usize)
            .ok_or_else(|| self.waits.stop())?;
        self.waits.hold(shard)
    }

    /// For tests: the tree of `tree`'s partition, as the directory holds it.
    #[cfg(test)]
    fn partition_of(&self, tree: TreeId) -> Option<Arc<Tree<P>>> {
        let shard = self
            .trees
            .get((tree % Self::SHARDS) as usize)?
            .lock()
            .unwrap();
        shard.get(&tree).cloned()
    }

    /// For tests: the trees of the directory, ascending.
    #[cfg(test)]
    fn directory(&self) -> Vec<TreeId> {
        let mut all = Vec::new();
        for shard in &self.trees {
            all.extend(shard.lock().unwrap().keys().copied());
        }
        all.sort_unstable();
        all
    }

    /// For tests: what `owner` holds on `key` of `tree`, if it has an entry there.
    #[cfg(test)]
    fn held(&self, tree: TreeId, key: &[u8], owner: &Arc<Owner<P>>) -> Option<Holds> {
        let shard = self
            .trees
            .get((tree % Self::SHARDS) as usize)?
            .lock()
            .unwrap();
        let tree = shard.get(&tree)?.keys.lock().unwrap();
        tree.get(key)
            .and_then(|holders| holders.mine(owner))
            .map(|e| e.holds)
    }

    /// For tests: the whole table as a plain list of (tree, key, the owner's pointer as a
    /// `usize`, what it holds), by tree and key. An entry of an owner that has ended is in it
    /// until the owner's purge.
    #[cfg(test)]
    fn plain(&self) -> Vec<(TreeId, Arc<[u8]>, usize, Holds)> {
        let mut all = Vec::new();
        for shard in &self.trees {
            for tree in shard.lock().unwrap().values() {
                for (key, holders) in &*tree.keys.lock().unwrap() {
                    for entry in holders.entries() {
                        all.push((
                            tree.id,
                            Arc::clone(key),
                            Arc::as_ptr(&entry.owner) as usize,
                            entry.holds,
                        ));
                    }
                }
            }
        }
        all.sort_by(|a, b| (a.0, &*a.1).cmp(&(b.0, &*b.1)));
        all
    }
}

/// What a tree's table in a transaction's list pays for (C-T0 §6.1 "Memory").
const TREE: usize = 512;

/// One key that the transaction locked: what its purge, and a `ROLLBACK TO`, visit (C-T0 §5.5,
/// §3.3 "Purge").
struct Held {
    key: Arc<[u8]>,
    /// The tree's place in `TxnLocks::trees`.
    tree: u32,
}

/// What a transaction asks of a key.
#[derive(Debug, Clone, Copy)]
pub struct Want<'a> {
    /// The tree of the key.
    pub tree: TreeId,
    /// The key, as stored.
    pub key: &'a [u8],
    /// The mode asked for.
    pub mode: RowMode,
    /// The command that asks. It is the seq at which the mode is first held (C-T0 §5.5): a
    /// command's number, so not 0, which says "not held".
    pub seq: Seq,
    /// The operation writes the key, so its data flag may be set after the acquire.
    pub writes: bool,
}

/// How an acquire answers live holders that are in the way (C-T0 §6.3 "NOWAIT, SKIP LOCKED").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Otherwise {
    /// Wait for the holders, as [`Session::wait_for`] does: until one ends or lets go, the
    /// acquire is cancelled, its `lock_timeout` passes or its search finds a cycle (C-T0 §6.3
    /// "The wait"). Then the acquire looks again.
    Wait,
    /// NOWAIT: [`TxnError::LockNotAvailable`], at once.
    NoWait,
    /// SKIP LOCKED: the row is skipped.
    SkipLocked,
}

/// What an acquire ended with.
#[derive(Debug)]
pub enum Got {
    /// The lock is held. Drop the [`Taken`] to keep it.
    Held(Taken),
    /// SKIP LOCKED skipped the row: the transaction holds nothing new on it.
    Skipped,
}

/// What an acquire did. Drop it to keep the lock.
#[derive(Debug)]
pub struct Taken {
    /// What the transaction held on the key before; `None` if it had no entry there.
    before: Option<Holds>,
}

/// What one look at a key found.
enum Look {
    /// The lock is held.
    Held(Taken),
    /// More live holders are in the way than the blockers' list has room for: how many. A new
    /// look follows once the room is made, outside any mutex.
    More(usize),
    /// Live holders are in the way; one of them has data on the key.
    Busy(bool),
    /// The price was refused and the lock was free: nothing changed (53200).
    Refused(Refused),
}

/// The row locks of one transaction. Only its session's thread uses it.
pub struct TxnLocks<E: Env, P: Primitives> {
    table: Arc<RowLocks<E, P>>,
    owner: Arc<Owner<P>>,
    /// The trees it has used, each once.
    trees: List<Arc<Tree<P>>>,
    /// The keys it locked, in the order of their acquisitions.
    held: List<Held>,
    /// Those its last look found in the way, with the words it read under the mutex: what
    /// `wait_for` is given. Empty outside an acquire's wait (they hold `Arc`s of other owners).
    blockers: List<Blocker<P>>,
    /// What is charged but for the lists' buffers.
    memory: Reservation,
    /// For tests: how often a look of this transaction ended in [`Look::More`].
    #[cfg(test)]
    more: usize,
}

impl<E: Env, P: Primitives> TxnLocks<E, P> {
    /// After [`Session::begin`]. `account` is the transaction's `lock_mem`: the entries, the
    /// trees and the lists' buffers are charged to it (C-T0 §6.1 "Memory").
    pub fn new(
        table: &Arc<RowLocks<E, P>>,
        owner: &Arc<Owner<P>>,
        account: &Arc<dyn Account>,
    ) -> Self {
        TxnLocks {
            table: Arc::clone(table),
            owner: Arc::clone(owner),
            trees: List::new(account),
            held: List::new(account),
            blockers: List::new(account),
            memory: Reservation::new(account),
            #[cfg(test)]
            more: 0,
        }
    }

    /// The place of `tree` in this transaction's list, or from the directory if it is not there
    /// yet: room in the list, the tree's charge, and then under the shard's mutex the directory's
    /// entry or a new one, whose `Arc` is cloned and pushed there. The clone is made under that
    /// mutex, so a purge that counts the `Arc`s under it sees nobody it does not know of (card
    /// B-1b-A, L-3).
    fn tree_of(&mut self, waits: &Waits<E, P>, tree: TreeId) -> Result<u32, TxnError> {
        if let Some(place) = self.trees.iter().position(|mine| mine.id == tree) {
            return Ok(place as u32);
        }
        // Before the mutex (card B-1b-A, L-6): an account may take a mutex of its own.
        self.trees.room(1)?;
        self.memory.grow(TREE)?;
        let mut shard = self.table.shard(tree)?;
        let found = match shard.get_mut(&tree) {
            Some(found) => Arc::clone(found),
            None => {
                let made = Arc::new(Tree {
                    id: tree,
                    keys: Mutex::new(BTreeMap::new()),
                });
                shard.insert(tree, Arc::clone(&made));
                made
            }
        };
        // The room is made, so the push cannot be refused.
        let pushed = self.trees.push(found);
        drop(shard);
        pushed.map_err(|_| waits.stop())?;
        Ok((self.trees.len() - 1) as u32)
    }

    /// Give back a price that was not used (card B-1b-A, rule 5), if it was charged at all.
    fn give_back(&mut self, paid: Result<(), Refused>, price: usize) {
        if paid.is_ok() {
            self.memory.shrink(price);
        }
    }

    /// On a key where the transaction has its entry: the mode is taken again at `want.seq`, and
    /// the key is noted for a `ROLLBACK TO` if the entry changed, or if the operation writes and
    /// the data flag is off, since that flag may be set after the acquire.
    fn strengthen(
        keys: &mut Keys<P>,
        owner: &Arc<Owner<P>>,
        held: &mut List<Held>,
        key: &Arc<[u8]>,
        place: u32,
        want: &Want<'_>,
    ) -> Result<Taken, Broken> {
        let Some(entry) = keys.get_mut(key).and_then(|h| h.mine_mut(owner)) else {
            return Err(Broken);
        };
        let before = entry.holds;
        entry.holds = before.with(want.mode, want.seq);
        if entry.holds != before || (want.writes && !before.has_data()) {
            // The room is made, so the push cannot be refused.
            held.push(Held {
                key: Arc::clone(key),
                tree: place,
            })
            .map_err(|_| Broken)?;
        }
        Ok(Taken {
            before: Some(before),
        })
    }

    /// One look at a key, under its partition's mutex. The tree is in the transaction's list,
    /// room is made for a [`Held`], and the entry's price is charged or refused (`paid`): the
    /// answer is kept, since an own entry needs no price. The live holders in the way go into
    /// the blockers, as many as `room` of them. After any mutex that was let go the caller makes
    /// a whole new look (card B-1b-A, rule 1).
    fn look(
        &mut self,
        place: u32,
        want: &Want<'_>,
        paid: Result<(), Refused>,
        room: usize,
    ) -> Result<Look, TxnError> {
        let waits = Arc::clone(&self.table.waits);
        let Some(tree) = self.trees.get(place as usize) else {
            return Err(waits.stop());
        };
        under(&waits, tree, want.key, |keys, key| {
            // My entry: by the owner's pointer (rule 3).
            let own = keys.get_key_value(key).and_then(|(shared, holders)| {
                let modes = holders.mine(&self.owner)?.holds.modes();
                Some((Arc::clone(shared), modes))
            });
            // A mode my entry covers already is granted without a look at others (C-T0 §6.1: a
            // transaction's own modes never conflict with each other), as numbers: a stronger
            // mode covers a weaker. So it is granted whatever the store's state (card B-1b-A,
            // L-11).
            if own
                .as_ref()
                .is_some_and(|(_, modes)| *modes >= want.mode.bit())
            {
                let (key, _) = own.ok_or(Broken)?;
                return Self::strengthen(keys, &self.owner, &mut self.held, &key, place, want)
                    .map(Look::Held);
            }
            // Others: only the live ones, and each read once where its entry stands (C-T0 §2.2
            // "Ended owners are free", §6.3 "WAIT-NO-GEN-RECHECK"). The word that says whether
            // its owner lives is the blocker's own, so `wait_for` re-checks the very word that
            // made the entry count. A `Committed` owner that has not ended is live.
            let (mut n, mut data) = (0usize, false);
            for entry in keys
                .get(key)
                .into_iter()
                .flat_map(|holders| holders.others(&self.owner))
            {
                if entry.holds.modes() & want.mode.against() == 0 {
                    continue;
                }
                if let Some(blocker) = entry.owner.blocker() {
                    n += 1;
                    data |= entry.holds.has_data();
                    if n <= room {
                        // Within the room the list has paid for, so the push cannot be refused.
                        self.blockers.push(blocker).map_err(|_| Broken)?;
                    }
                }
            }
            if n > room {
                return Ok(Look::More(n));
            }
            if n > 0 {
                return Ok(Look::Busy(data));
            }
            // Free. An entry of my own takes the mode; a new one pays, and the ended entries on
            // the key give way to it.
            let Some((key, _)) = own else {
                if let Err(refused) = paid {
                    return Ok(Look::Refused(refused));
                }
                let (key, old) = keys.remove_entry(key).map_or_else(
                    || (Arc::from(key), None),
                    |(key, holders)| (key, Some(holders)),
                );
                let holders = Holders::replace(
                    old,
                    Arc::clone(&self.owner),
                    Holds::default().with(want.mode, want.seq),
                );
                keys.insert(Arc::clone(&key), holders);
                // The room is made, so the push cannot be refused.
                self.held
                    .push(Held {
                        key: Arc::clone(&key),
                        tree: place,
                    })
                    .map_err(|_| Broken)?;
                return Ok(Look::Held(Taken { before: None }));
            };
            Self::strengthen(keys, &self.owner, &mut self.held, &key, place, want).map(Look::Held)
        })
    }

    /// Take `want`'s lock on its key (C-T0 §5.1 "The loop", step 1; §6.1). An entry whose owner
    /// has ended conflicts with nothing and is replaced. A mode the transaction's entry covers
    /// already is granted at once, as is a free lock, with no look at the poison mark or the
    /// cancel flag (card B-1b-A, L-11).
    ///
    /// `busy(data)` is called for each look that finds live holders in the way, with no mutex
    /// held: `data` says that one of them has data on the key. A key-existence operation passes
    /// one that answers 23505 there and then (C-T0 §5.1); its error ends the acquire. Others pass
    /// `|_| Ok(())`. It runs before NOWAIT and SKIP LOCKED are looked at, and again after each
    /// wake.
    ///
    /// # Errors
    ///
    /// [`TxnError::LockNotAvailable`] with NOWAIT; what `busy` answered; what
    /// [`Session::wait_for`] answers, in its order: the poison's error, 40P01, the cancel's
    /// error, 55P03; 53200 when the account refused the tree, a new entry's price or the room
    /// for the blockers. Each with no entry of this transaction on the key that it did not have
    /// before, the blockers empty, and every price that was not used given back.
    pub fn acquire(
        &mut self,
        session: &mut Session<E, P>,
        want: Want<'_>,
        otherwise: Otherwise,
        acquire: &mut Acquire,
        mut busy: impl FnMut(bool) -> Result<(), TxnError>,
    ) -> Result<Got, TxnError> {
        // The locks are those of the session's transaction.
        if !Arc::ptr_eq(&self.owner, session.owner()) {
            return Err(self.table.waits.stop());
        }
        // Every way out leaves the blockers empty: they hold `Arc`s of other owners.
        let found = self.seek(session, &want, otherwise, acquire, &mut busy);
        self.blockers.truncate(0);
        found
    }

    /// [`TxnLocks::acquire`]'s loop: a look, and what answers it.
    fn seek(
        &mut self,
        session: &mut Session<E, P>,
        want: &Want<'_>,
        otherwise: Otherwise,
        acquire: &mut Acquire,
        busy: &mut dyn FnMut(bool) -> Result<(), TxnError>,
    ) -> Result<Got, TxnError> {
        // Room and the price before any mutex (card B-1b-A, L-6): an account may take a mutex
        // of its own.
        let waits = Arc::clone(&self.table.waits);
        loop {
            let place = self.tree_of(&waits, want.tree)?;
            self.held.room(1)?;
            // An entry's price, as if it were alone on its key (L-7). Charged before the look
            // and kept until it ends: a strengthening needs none, so it succeeds though the
            // price is refused.
            let price = Tree::<P>::ENTRY + want.key.len();
            let paid = self.memory.grow(price);
            // The blockers' room is what their list has paid for. No charge is made under a
            // partition's mutex, so a look that finds more live holders than there is room for
            // ends in `More`, and the room is made out here.
            self.blockers.truncate(0);
            let room = self.blockers.charged() / size_of::<Blocker<P>>();
            let found = self.look(place, want, paid, room)?;
            match found {
                Look::Held(taken) => {
                    // Rule 5: the price goes back unless an entry was added.
                    if taken.before.is_some() {
                        self.give_back(paid, price);
                    }
                    return Ok(Got::Held(taken));
                }
                Look::More(n) => {
                    // Rule 1: nothing seen under a mutex counts once it is let go. The holders
                    // may have changed, so a whole new look follows, with room for twice as many
                    // blockers as were found.
                    self.give_back(paid, price);
                    self.blockers.truncate(0);
                    self.blockers.room(2 * n)?;
                    #[cfg(test)]
                    {
                        self.more += 1;
                    }
                }
                Look::Busy(data) => {
                    self.give_back(paid, price);
                    // With no mutex held: before NOWAIT and SKIP LOCKED are looked at.
                    busy(data)?;
                    match otherwise {
                        Otherwise::NoWait => return Err(TxnError::LockNotAvailable),
                        Otherwise::SkipLocked => return Ok(Got::Skipped),
                        Otherwise::Wait => {}
                    }
                    // Each blocker's word was read under the mutex where its entry stands, and
                    // whoever changes an entry does so under that mutex and bumps only after it
                    // (card B-1b-A, rule 2). So `wait_for` finds either a changed word, or it
                    // puts an edge in whose removal that bump's walk sees. Its `Ok` says "look
                    // again", not that the lock is free.
                    session.wait_for(acquire, &self.blockers)?;
                }
                Look::Refused(refused) => return Err(refused.into()),
            }
        }
    }

    /// After [`Session::end`]: the entries come out of the keys, the trees out of the directory,
    /// and everything goes back to the account, but for the lists' buffers, which go with this
    /// [`TxnLocks`]. Each key is one short hold of its partition's mutex, and nobody waits for
    /// it: the purge runs after the wake (C-T0 §3.3 "Purge"; card B-1b-A, L-10).
    ///
    /// # Errors
    ///
    /// The poison's error, which also marks the store: while its owner lives, a transaction's
    /// entries stay, since taking them out would leave its writes without a lock (card B-1b-A,
    /// L-12).
    pub fn purge(&mut self) -> Result<(), TxnError> {
        let waits = Arc::clone(&self.table.waits);
        if !self.owner.has_ended() {
            return Err(waits.stop());
        }
        for held in &*self.held {
            let Some(tree) = self.trees.get(held.tree as usize) else {
                return Err(waits.stop());
            };
            let took = under(&waits, tree, &held.key, |keys, key| {
                Ok(take_mine(keys, key, &self.owner))
            })?;
            if took {
                self.memory.shrink(Tree::<P>::ENTRY + held.key.len());
            }
        }
        self.held.truncate(0);
        // Each tree leaves this list under its shard's mutex (card B-1b-A, rule 4): two
        // transactions that leave together would otherwise each count the other, and the tree
        // would stay in the directory for ever. Under the mutex the count is 2 when only the
        // directory and this clone are left.
        while !self.trees.is_empty() {
            let last = self.trees.len() - 1;
            let Some(mine) = self.trees.get(last) else {
                return Err(waits.stop());
            };
            let clone = Arc::clone(mine);
            let mut shard = self.table.shard(clone.id)?;
            self.trees.truncate(last);
            if Arc::strong_count(&clone) == 2 {
                shard.remove(&clone.id);
            }
            drop(shard);
        }
        self.memory.shrink(self.memory.bytes());
        Ok(())
    }

    /// For tests: what is charged but for the lists' buffers.
    #[cfg(test)]
    fn account(&self) -> usize {
        self.memory.bytes()
    }

    /// For tests: how often a look of this transaction ended in [`Look::More`].
    #[cfg(test)]
    fn mores(&self) -> usize {
        self.more
    }
}

impl<E: Env, P: Primitives> Drop for TxnLocks<E, P> {
    fn drop(&mut self) {
        if self.owner.has_ended() {
            // The error is the poison's, and then nobody waits any more.
            let _ = self.purge();
        } else if !self.held.is_empty() {
            // Dropped with its entries while its owner lives: a caller's mistake that would
            // leave its writes without a lock, as a lost `Ticket` does (card B-1c-A, C-6). The
            // store stops (card B-1b-A, L-12).
            let _ = self.table.waits.stop();
        }
    }
}
