//! The tests of card B-2b-B (C-T0 §6.3 "Queueing", "Deadlock", "The wait"): the modes, the
//! object and its room, the walk, the search, and the wait of a queued request. They are in the
//! crate since some of them stand inside its sections through test hooks, and they share the
//! helpers of [`super::tests`].
#![allow(clippy::indexing_slicing)]

use super::queue::{Lock, Mode, Modes, Object};

/// PostgreSQL 17's conflicts of the eight relation modes, weakest first: AS, RS, RE, SUE, S,
/// SRE, E, AE (C-T0 §6.1 "Relation locks"). For each, a bit for each mode it conflicts with.
static RELATION: Modes = Modes([0x80, 0xC0, 0xF0, 0xF8, 0xEC, 0xFC, 0xFE, 0xFF]);
/// Advisory locks (C-T0 §6.1 "Advisory locks"): shared is 0 and exclusive 1, and exclusive
/// conflicts with both.
static ADVISORY: Modes = Modes([2, 3, 0, 0, 0, 0, 0, 0]);

const AS: u8 = 0;
const RS: u8 = 1;
const RE: u8 = 2;
const SUE: u8 = 3;
const S: u8 = 4;
const SRE: u8 = 5;
const E: u8 = 6;
const AE: u8 = 7;

/// The mode number `n`.
fn mode(n: u8) -> Mode {
    Mode::new(n).unwrap()
}

/// A mode's name.
fn name(mode: Mode) -> &'static str {
    ["AS", "RS", "RE", "SUE", "S", "SRE", "E", "AE"][mode.index()]
}

/// The two tables of conflicts are PostgreSQL's, and symmetric: that `a` conflicts with `b`
/// says that `b` conflicts with `a`. Eight modes, and no more.
#[test]
fn the_mode_tables_are_postgresql_s() {
    for modes in [&RELATION, &ADVISORY] {
        for a in 0..8u8 {
            for b in 0..8u8 {
                let (a, b) = (mode(a), mode(b));
                assert_eq!(
                    modes.conflicts(a) & b.bit() != 0,
                    modes.conflicts(b) & a.bit() != 0,
                    "{} and {}",
                    name(a),
                    name(b)
                );
            }
        }
    }
    // The relation modes, from the pairs C-T0 §6.1 names.
    let pairs = [
        (AS, AE),
        (RS, E),
        (RS, AE),
        (RE, S),
        (RE, SRE),
        (RE, E),
        (RE, AE),
        (SUE, SUE),
        (SUE, S),
        (SUE, SRE),
        (SUE, E),
        (SUE, AE),
        (S, SRE),
        (S, E),
        (S, AE),
        (SRE, SRE),
        (SRE, E),
        (SRE, AE),
        (E, E),
        (E, AE),
        (AE, AE),
    ];
    let mut want = [0u8; 8];
    for &(a, b) in &pairs {
        want[a as usize] |= mode(b).bit();
        want[b as usize] |= mode(a).bit();
    }
    assert_eq!(RELATION.0, want);
    for a in 0..8u8 {
        for b in 0..8u8 {
            assert_eq!(
                RELATION.conflicts(mode(a)) & mode(b).bit() != 0,
                pairs.contains(&(a, b)) || pairs.contains(&(b, a)),
                "{} and {}",
                name(mode(a)),
                name(mode(b))
            );
        }
    }
    assert_eq!(ADVISORY.0, [2, 3, 0, 0, 0, 0, 0, 0]);
    for n in 0..8u8 {
        assert_eq!(Mode::new(n), Some(mode(n)));
    }
    for n in 8..=255u8 {
        assert_eq!(Mode::new(n), None);
    }
}

/// An object counts its holders by mode, and a transaction's own locks do not stand in its
/// way (C-T0 §6.1 "a txn's own modes never conflict with each other").
#[test]
fn an_object_counts_its_holders_by_mode() {
    let mut object = Object::new(&RELATION);
    assert!(object.is_empty());
    assert!(object.queue().is_empty());
    assert_eq!(object.held_by_others(0), 0);
    assert_eq!(object.conflicts(mode(AE)), 0xFF);
    assert_eq!(object.conflicts(mode(AS)), 0x80);
    // T1 holds AS and S; T2 holds S.
    for (slot, held) in [(1, AS), (1, S), (2, S)] {
        object.make_room();
        object.add(Lock::held(slot, mode(held)));
    }
    assert_eq!(object.own(1), mode(AS).bit() | mode(S).bit());
    assert_eq!(object.own(2), mode(S).bit());
    assert_eq!(object.own(3), 0);
    // Held by others: a lock of the transaction's own is left aside, and nobody else's is:
    // for T1 only T2's S, and for T2 T1's S as well as its AS.
    assert_eq!(object.held_by_others(object.own(1)), mode(S).bit());
    assert_eq!(
        object.held_by_others(object.own(2)),
        mode(AS).bit() | mode(S).bit()
    );
    assert_eq!(object.held_by_others(0), mode(AS).bit() | mode(S).bit());
    assert_eq!(object.held_modes(), mode(AS).bit() | mode(S).bit());
    // What is asked before a place.
    for (at, slot, asked) in [(0, 3, RE), (1, 4, S)] {
        object.make_room();
        object.push_request(at, Lock::request(slot, mode(asked), 0));
    }
    assert_eq!(object.asked_before(0), 0);
    assert_eq!(object.asked_before(1), mode(RE).bit());
    assert_eq!(object.asked_before(2), mode(RE).bit() | mode(S).bit());
    assert_eq!(object.queue().len(), 2);
    assert_eq!(
        (object.queue()[0].slot(), object.queue()[0].mode()),
        (3, mode(RE))
    );
    assert_eq!(
        (object.queue()[1].slot(), object.queue()[1].mode()),
        (4, mode(S))
    );
    assert_eq!(object.queue()[1].own(), 0);
    // A release of some modes, and then of the rest.
    object.drop_holds(1, mode(S).bit());
    assert_eq!(object.own(1), mode(AS).bit());
    object.drop_holds(1, 0xFF);
    assert_eq!(object.own(1), 0);
    assert_eq!(object.held_by_others(0), mode(S).bit());
    object.drop_holds(2, 0xFF);
    assert!(!object.is_empty(), "two requests still wait");
    assert_eq!(object.pull_request(1).map(|q| q.slot()), Some(4));
    assert_eq!(object.pull_request(0).map(|q| q.slot()), Some(3));
    assert!(object.is_empty());
    assert!(object.pull_request(0).is_none());
}

/// What a record pays for is room for it (C-T0 §6.1 "Memory"): for 1, 2, 5 and 1,000 records
/// in one object, joined and granted, the object and the capacities of both its lists together
/// cost at most that many times [`Object::RECORD_BYTES`]. A `Vec` grows by doubling and starts
/// at four.
#[test]
fn a_record_pays_for_its_room() {
    println!(
        "sizes: Lock {} bytes, Object {} bytes; a record pays {} bytes",
        size_of::<Lock>(),
        size_of::<Object>(),
        Object::RECORD_BYTES
    );
    assert_eq!(
        Object::RECORD_BYTES,
        size_of::<Object>() + 8 * size_of::<Lock>()
    );
    for records in [1, 2, 5, 1_000] {
        let mut object = Object::new(&RELATION);
        // Each request joins at the end, as a request without a lock of its own does, and is
        // granted in turn, as the walk grants: the front first, into room that is there.
        for n in 0..records {
            let own = object.own(n as u32);
            object.make_room();
            object.push_request(object.queue().len(), Lock::request(n as u32, mode(AE), own));
        }
        while let Some(front) = object.pull_request(0) {
            object.add(Lock::held(front.slot(), front.mode()));
        }
        assert_eq!(object.holders.len(), records);
        let bytes = size_of::<Object>()
            + object.holders.capacity() * size_of::<Lock>()
            + object.queue.capacity() * size_of::<Lock>();
        let paid = records * Object::RECORD_BYTES;
        println!("{records} records, joined and granted: {bytes} bytes of {paid} paid");
        assert!(
            bytes <= paid,
            "{records} records: {bytes} bytes of {paid} paid"
        );
    }
}
