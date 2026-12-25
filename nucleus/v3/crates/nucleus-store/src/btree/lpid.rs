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

use crate::buf::{PageKey, Pin, Pool};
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

/// The refusal, out of the path a sound name takes.
#[cold]
fn refused(key: PageKey, by: &str, why: &str) -> StoreError {
    let named = match key {
        PageKey::Lpid(x) => format!("LPID {x}"),
        PageKey::MapLeaf(_) => format!("{key:?}"),
    };
    StoreError::Corrupt(format!("{by} names {named}, which {why}"))
}
