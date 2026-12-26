//! An LPID that bytes from the device name (S-STORE §3.1, §5.3 "A child that
//! damage names", §5.4; card A-5-D): a tree's root, a child of an inner page,
//! a page of an overflow chain. A page can pass its checksum and still name a
//! wrong one. Such an LPID becomes a [`PageKey`] in [`key`] and nowhere else,
//! before any call of the pool's. The pool cannot ask in its place: it does
//! not know whether an LPID came from the device, where a bad one is damage,
//! or from the allocator, where it is an engine fault.
//!
//! Invariants owned here:
//! - **N1, what is damage** (§9.2: "any check that damage could make a
//!   correct engine fail is XX001"): LPID 0, which is null (§1), and an LPID
//!   past every map position (§3.1). The pool would answer `Invalid` for
//!   either, XX000, which marks the store even from a client's read. Every
//!   refusal of this file is XX001, and the caller's context decides whether
//!   it marks: a read's does not, a gated operation's does. Tests
//!   `t_damaged_child`, `a_root_that_names_no_tree`; mutants
//!   CHILD-NAME-UNCHECKED, NULL-UNCHECKED, G14-FIRST-UNMAPPABLE.
//! - **N2, no recursive latch** (§5.3): a page the caller holds latched is
//!   refused, since a wait for it would be a wait for this thread. Held means
//!   held now: by a reader the one parent, by a gated operation every page of
//!   its path. A page the descent has released is not compared: another thread
//!   may have freed it since, and its LPID may rightly be that of a page
//!   further down. Test `t_damaged_child`; mutants CHILD-HELD-UNCHECKED,
//!   HELD-LAST-ONLY, READ-PARENT-NOT-HELD.
//! - **N3, only a tree page is waited for** (§5.3): once a named page is
//!   pinned and before its latch is asked for, [`look`] refuses one that is
//!   freed or of a kind other than Leaf and Inner, by what the pin was handed
//!   ([`Pin::seen`]). Which of the two it says is no evidence, since a root
//!   changes between them in place (§6.3): the page's own header decides,
//!   under the latch. Tests `t_damaged_child`,
//!   `a_refused_look_marks_before_it_releases`,
//!   `a_pin_that_waited_sees_the_kind`; mutants CHILD-LOOK-AFTER-LATCH,
//!   GM-LOOK-MARKS-LATE, GM-LEFT-POP-BEFORE-LOOK, GM-WAITER-SEES-NOTHING.
//! - **N4, a freed page is not served** (§4.2; §5.4 "What a pin finds"): a
//!   pin finds a freed page while its frame is resident, and a page can be
//!   freed between the look and the latch, so whoever has latched a named
//!   page asks [`live`]. In a sound tree no child is freed while its parent
//!   is latched. Test `t_damaged_child_freed_after_the_look`; mutant
//!   CHILD-FREED-SERVED.
//! - **N5, an unmapped child is damage only under its parent** (§5.3: "Pins
//!   guarantee residency, not identity, so validation re-reads the parent under
//!   its latch"; card A-7b-N-COLD): a restart pins a cold page holding nothing,
//!   and by then a merge may have freed it. So [`Cold::pin`] answers that it
//!   was unmapped, and only the next descent judges ([`Cold::judge`]): damage
//!   is a parent that still names the page, latched, over an entry that is
//!   null. A page that has the LPID again, of whatever kind or tree, is met
//!   only through a parent that names it, and is looked at there (N3, N4).
//!   What the restart keeps is the one pin of §5.4's path term, the page's or
//!   its MapLeaf's. It ends: a descent that meets the same name over a null
//!   entry stops, so each further restart for this cause is owed to a free by
//!   another operation since the last look. A root is judged by its name
//!   instead (§6.8). Tests in `tests/cold_child.rs` and
//!   `tests/cold_race.rs`; mutants COLD-UNMAPPED-FATAL, COLD-UNMAPPED-SPIN,
//!   COLD-JUDGE-BY-PIN, COLD-JUDGE-UNLATCHED, COLD-KEPT-FOR-ANOTHER.
//!
//! A root is asked N1 alone: one that is freed or of another kind is a name
//! to be read again (§6.8 "Root names").
//! The first page of an entry's chain is asked N1 and N2 by an operation that
//! holds the entry's path (`chain::of_held`). A walk asks N1 alone: it holds
//! no page of the chain when it goes to the next, and checks that page under
//! its latch. One that holds the entry's leaf looks at the kind first, by a
//! rule of its own: the page must be an Overflow page (`chain.rs`, C5).
//!
//! Left open (§5.3 "Left open"):
//! - A wrong name that leads back to a page the descent has released is
//!   followed, and the height bound ends that descent (§5.4). One that leads
//!   to another tree page is followed too; `check` finds it.
//! - Two operations can still wait for each other without end: where a page
//!   names one above it that the descent has released, where two pages of one
//!   level name each other, and where two parents name the same two siblings
//!   in opposite order.

use nucleus_env::File;

use crate::buf::{Hold, PageKey, Pin, PinOutcome, Pool};
use crate::map;
use crate::page::Kind;
use crate::store::StoreError;
use crate::sync::Primitives;

/// The key of the page `x` that `by` names, for a caller that holds the
/// pages `held` latched (N1, N2).
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) under N1 and N2, unmarked: the caller's
/// context decides (§9.2).
pub(super) fn key<H: File, P: Primitives>(
    pool: &Pool<H, P>,
    x: u64,
    mut held: impl Iterator<Item = PageKey>,
    by: impl FnOnce() -> String,
) -> Result<PageKey, StoreError> {
    let key = PageKey::Lpid(x);
    let why = if x == 0 {
        "is null (S-STORE §1)"
    } else if !map::has_position(x, pool.cmap()?.fanout()) {
        "lies past every map position (S-STORE §3.1)"
    } else if held.any(|h| h == key) {
        "is a page the operation holds latched (S-STORE §5.3 \"No recursive latch\")"
    } else {
        return Ok(key);
    };
    Err(refused(key, &by(), why))
}

/// N3, for a page that `by` named: `pin` is on it and no latch request has
/// been made.
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) unless it is a tree page, unmarked.
pub(super) fn look<H: File, P: Primitives>(
    pin: &Pin<'_, H, P>,
    by: impl FnOnce() -> String,
) -> Result<(), StoreError> {
    match pin.seen().kind {
        Some(Kind::Leaf | Kind::Inner) => Ok(()),
        Some(kind) => Err(refused(
            pin.key(),
            &by(),
            &format!("is of kind {kind:?} (S-STORE §5.3)"),
        )),
        None => live(true, pin.key(), by),
    }
}

/// N4, for the page `key` that `by` named, once the caller has latched it.
///
/// # Errors
/// [`StoreError::Corrupt`] (XX001) if it is freed, unmarked.
pub(super) fn live(
    freed: bool,
    key: PageKey,
    by: impl FnOnce() -> String,
) -> Result<(), StoreError> {
    if freed {
        return Err(refused(
            key,
            &by(),
            "is freed, so unmapped (S-STORE §4.2, §5.4)",
        ));
    }
    Ok(())
}

/// What a restart keeps of the page it found cold, for its next descent
/// (S-STORE §5.4's path term: one pin). Whoever asks for a cold page holds
/// nothing, so meanwhile another operation may merge the page away and free it,
/// and its LPID may go to any page, of this tree too (N5).
pub(super) enum Cold<'p, H: File, P: Primitives> {
    /// The page was mapped, and this is its pin. It keeps the page resident and
    /// says nothing of what the page is: the parent names it again, or not.
    Page(Pin<'p, H, P>),
    /// The LPID was unmapped: no evidence yet. The pin is its MapLeaf's, so that
    /// [`Cold::judge`] can read the entry with no load.
    Unmapped {
        /// The page.
        key: PageKey,
        /// The pin of the MapLeaf that holds its entry.
        leaf: Pin<'p, H, P>,
    },
}

impl<'p, H: File, P: Primitives> Cold<'p, H, P> {
    /// Pin the page `key`, which a page below the root or the root of a tree
    /// named, for a caller that holds no latch and no gate, and no cold pin.
    ///
    /// # Errors
    /// What the pins give, and [`StoreError::Corrupt`] (XX001), unmarked, for a
    /// page whose MapLeaf was never made: a MapLeaf that was made stays, so no
    /// page ever had this LPID.
    pub(super) fn pin(pool: &'p Pool<H, P>, key: PageKey) -> Result<Self, StoreError> {
        if let PinOutcome::Pinned(page) = pool.pin_page(key, &Hold::nothing())? {
            return Ok(Cold::Page(page));
        }
        let PageKey::Lpid(x) = key else {
            return Err(unmapped(key));
        };
        let leaf = PageKey::MapLeaf(x / pool.cmap()?.fanout());
        match pool.pin_page(leaf, &Hold::nothing())? {
            PinOutcome::Pinned(leaf) => Ok(Cold::Unmapped { key, leaf }),
            PinOutcome::Unmapped => Err(unmapped(key)),
        }
    }

    /// The page the restart was for.
    pub(super) fn key(&self) -> PageKey {
        match self {
            Cold::Page(pin) => pin.key(),
            Cold::Unmapped { key, .. } => *key,
        }
    }

    /// The page `key` is named again, by a parent the caller holds latched, and
    /// is again not resident. If a pin has found it unmapped and its entry is
    /// null now, it is damage: while the parent is latched and names it, no
    /// operation frees it, and a page leaves its frame only once its entry is
    /// set (§5.4 "What a pin finds").
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] (XX001) for that, unmarked, and what reading the
    /// entry gives.
    pub(super) fn judge(&self, pool: &Pool<H, P>, key: PageKey) -> Result<(), StoreError> {
        match self {
            Cold::Unmapped { key: was, leaf } if *was == key => {
                let PageKey::Lpid(x) = key else {
                    return Ok(());
                };
                if pool.entry_in(leaf, x)?.is_null() {
                    return Err(unmapped(key));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// The damage: `key`, which the tree names, is unmapped.
pub(super) fn unmapped(key: PageKey) -> StoreError {
    StoreError::Corrupt(format!(
        "the tree names {key:?}, which is unmapped: a referenced LPID that is unmapped is damage \
         (S-STORE §5.4, §9.2)"
    ))
}

/// The refusal, out of the path a sound name takes.
#[cold]
fn refused(key: PageKey, by: &str, why: &str) -> StoreError {
    let named = match key {
        PageKey::Lpid(x) => format!("LPID {x}"),
        PageKey::MapLeaf(_) => format!("{key:?}"),
    };
    StoreError::Corrupt(format!("{by} names {named}, which {why}"))
}
