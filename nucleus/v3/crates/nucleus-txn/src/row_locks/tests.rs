//! The tests of card B-1b-A: the four modes and their conflicts, what each change asks for,
//! and, as the card's steps add them, the table, the acquire with its waits and ways out, the
//! undo, the rollback to a savepoint, the purge, and the plain model of all of it. They share
//! the harness helpers of `wait`'s tests.
#![allow(clippy::indexing_slicing)]

use crate::row_locks::RowMode;
use crate::write_set::{Change, Exclusive};

const KS: RowMode = RowMode::KeyShare;
const S: RowMode = RowMode::Share;
const NKU: RowMode = RowMode::NoKeyUpdate;
const U: RowMode = RowMode::Update;

/// The four, weakest first.
const MODES: [RowMode; 4] = [KS, S, NKU, U];

/// C-T0 §6.1's table of conflicts, as the pairs (requested, held) that conflict. KEY SHARE
/// conflicts with UPDATE only; SHARE with NO KEY UPDATE and UPDATE; NO KEY UPDATE with SHARE, NO
/// KEY UPDATE and UPDATE; UPDATE with all (mutant KEYSHARE-VS-NOKEY: an FK check would block a
/// parent's non-key update).
const CONFLICTS: [(RowMode, RowMode); 10] = [
    (KS, U),
    (S, NKU),
    (S, U),
    (NKU, S),
    (NKU, NKU),
    (NKU, U),
    (U, KS),
    (U, S),
    (U, NKU),
    (U, U),
];

fn conflicts(asked: RowMode, held: RowMode) -> bool {
    asked.against() & (held as u8) != 0
}

/// The conflicts of the four row modes are PostgreSQL's, over the 16 pairs, and symmetric
/// (C-T0 §6.1 "Row-lock modes").
#[test]
fn the_four_row_modes_conflict_as_postgresql_s() {
    for asked in MODES {
        let mut want = 0;
        for held in MODES {
            if CONFLICTS.contains(&(asked, held)) {
                want |= held as u8;
            }
        }
        assert_eq!(asked.against(), want, "{asked:?}");
    }
    for asked in MODES {
        for held in MODES {
            assert_eq!(
                conflicts(asked, held),
                CONFLICTS.contains(&(asked, held)),
                "{asked:?} against {held:?}"
            );
            assert_eq!(
                conflicts(asked, held),
                conflicts(held, asked),
                "{asked:?} and {held:?}"
            );
        }
    }
    // Weakest first, and a mode's number is its bit.
    assert!(KS < S && S < NKU && NKU < U);
    assert_eq!(
        MODES.map(|mode| mode as u8),
        [1, 2, 4, 8],
        "a mode's number is its bit"
    );
    // The masks the card names.
    assert_eq!(
        [KS.against(), S.against(), NKU.against(), U.against()],
        [8, 12, 14, 15]
    );
}

/// Each change asks for the mode C-T0 §6.1 names, and that mode against each held mode is the
/// table's answer (mutant KEY-UPDATE-AS-NOKEY: a key-changing UPDATE that requests NO KEY
/// UPDATE passes a held KEY SHARE).
#[test]
fn each_change_asks_for_its_mode() {
    let changes: [(&str, Change<'_>, RowMode); 6] = [
        (
            "a write that changes no key column",
            Change::Write {
                value: b"v",
                key_changed: false,
            },
            NKU,
        ),
        (
            "a write that changes a key column",
            Change::Write {
                value: b"v",
                key_changed: true,
            },
            U,
        ),
        ("a delete", Change::Delete { moved: false }, U),
        (
            "an update that moves the row",
            Change::Delete { moved: true },
            U,
        ),
        (
            "FOR NO KEY UPDATE",
            Change::Lock(Exclusive::NoKeyUpdate),
            NKU,
        ),
        ("FOR UPDATE", Change::Lock(Exclusive::Update), U),
    ];
    for (what, change, mode) in changes {
        assert_eq!(RowMode::of(&change), mode, "{what}");
        for held in MODES {
            assert_eq!(
                conflicts(RowMode::of(&change), held),
                CONFLICTS.contains(&(mode, held)),
                "{what} against {held:?}"
            );
        }
    }
    assert_eq!(RowMode::from(Exclusive::NoKeyUpdate), NKU);
    assert_eq!(RowMode::from(Exclusive::Update), U);
}
