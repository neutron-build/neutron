//! The tests of card B-2b-B (C-T0 §6.3 "Queueing", "Deadlock", "The wait"): the modes, the
//! object and its room, the walk, the search, and the wait of a queued request. They are in the
//! crate since some of them stand inside its sections through test hooks, and they share the
//! helpers of [`super::tests`]. Card B-2b-C adds what the gate of B-2b-B found missing: a
//! leaver's walk for every reason, the two stages of a join and of a release against a
//! release, the slab's places, the room before a walk, the searcher's own locks for each
//! reached request, a mode taken twice and a release while a panic unwinds.
#![allow(clippy::indexing_slicing)]

use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use nucleus_env::{Env, MemEnv};
use nucleus_mem::List;
use nucleus_store::buf::{Joiner, Waiters};
use nucleus_store::poison::ENGINE_INVARIANT;
use nucleus_store::sync::{Primitives, StdPrimitives, yield_now};
use nucleus_store_testkit::{Bounds, Harness, Shuttle};
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

use super::graph::{Edge, Graph};
use super::queue::{Answer, Hook, Joined, Lock, Look, Mode, Modes, Object, Table};
use super::tests::{
    AFTER, EVERY, Fewer, NEVER, NOW, PCT, Released, Said, acquire, expect, in_time, memory, model,
    ms, run, sessions, step, text, until_ended, waits,
};
use super::{Acquire, Cancel, Session, Waits};
use crate::TxnError;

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
        "sizes: Lock {} bytes, Object {} bytes, a graph node {} bytes; a record pays {} bytes",
        size_of::<Lock>(),
        size_of::<Object>(),
        Graph::NODE_BYTES,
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
/// The plain edges of everybody: those `wait_for` stored, and those each queued request stands
/// for, to each holder and to each earlier request whose mode conflicts with its own, its own
/// session's aside (C-T0 §6.3 "One record for each request").
fn plain(graph: &Graph, stored: &BTreeSet<(u32, u32)>, places: usize) -> BTreeSet<(u32, u32)> {
    let mut edges = stored.clone();
    for place in 0..places as u32 {
        let object = graph.object(place).unwrap();
        for (at, request) in object.queue().iter().enumerate() {
            let conflicts = object.conflicts(request.mode());
            for other in object.holders.iter().chain(&object.queue[..at]) {
                if other.slot() != request.slot() && conflicts & other.mode().bit() != 0 {
                    edges.insert((request.slot(), other.slot()));
                }
            }
        }
    }
    edges
}

/// Whether `start` waits for itself in `edges`: a plain search.
fn cycle(edges: &BTreeSet<(u32, u32)>, start: u32) -> bool {
    let (mut seen, mut todo) = (BTreeSet::new(), vec![start]);
    while let Some(at) = todo.pop() {
        for (_, to) in edges.range((at, 0)..=(at, u32::MAX)) {
            if *to == start {
                return true;
            }
            if seen.insert(*to) {
                todo.push(*to);
            }
        }
    }
    false
}
/// The walk of the object at `place` against: grant the first that can go, again and again,
/// the way PostgreSQL's `ProcLockWakeup` does (C-T0 §6.3 "The releaser grants"); one visit
/// for each request at most; and the holders as they were, and those granted.
fn check_walk(graph: &mut Graph, place: u32) -> Result<(), String> {
    let object = graph.object(place).map_err(|_| "no object at that place")?;
    let mut holders: Vec<(u32, Mode)> = object
        .holders
        .iter()
        .map(|h| (h.slot(), h.mode()))
        .collect();
    let mut left: Vec<(u32, Mode)> = object
        .queue()
        .iter()
        .map(|q| (q.slot(), q.mode()))
        .collect();
    let len = left.len();
    let mut want = BTreeSet::new();
    while let Some(i) = (0..left.len()).find(|&i| {
        let (slot, mode) = left[i];
        let ok = |&(other, held): &(u32, Mode)| {
            other == slot || object.conflicts(mode) & held.bit() == 0
        };
        holders.iter().chain(&left[..i]).all(ok)
    }) {
        let granted = left.remove(i);
        want.insert(granted.0);
        holders.push(granted);
    }
    graph.reset_count();
    let mut got = BTreeSet::new();
    graph
        .walk(place, &mut |slot| {
            got.insert(slot);
        })
        .map_err(|_| "the walk broke")?;
    if got != want {
        return Err(format!("the walk granted {got:?}, not {want:?}"));
    }
    if graph.visits() > len as u64 {
        return Err(format!("{} visits of {len} requests", graph.visits()));
    }
    let object = graph.object(place).map_err(|_| "no object at that place")?;
    let mut after: Vec<(u32, Mode)> = object
        .holders
        .iter()
        .map(|h| (h.slot(), h.mode()))
        .collect();
    let key = |&(slot, mode): &(u32, Mode)| (slot, mode.index());
    after.sort_by_key(key);
    holders.sort_by_key(key);
    if after != holders {
        return Err(format!("the holders are {after:?}, not {holders:?}"));
    }
    Ok(())
}

/// The steps of the model's `round` (`model-B-2b-B/queue.rs`): random holds, joins, leaves,
/// releases and `wait_for` edges, on `objects` objects and `n` sessions, on the graph. After
/// each step every search answers as a plain search over all the edges written out, within the
/// bound of C-T0 §6.3 "Deadlock": eight steps for each holder and each request it can reach,
/// and one for each node and each stored edge; a walk grants what granting the first that can
/// go, again and again, grants, and visits each request once at most; and every node knows its
/// request's place.
fn round(
    n: usize,
    objects: usize,
    holds: &[(u32, u32, u8)],
    steps: &[(u32, u8, u8, Vec<u8>)],
) -> Result<(), TestCaseError> {
    let memory = memory(1 << 20);
    let mut graph = Graph::new(n);
    for _ in 0..objects {
        let place = graph.place().unwrap();
        graph.put(place, Box::new(Object::new(&RELATION))).unwrap();
    }
    for &(o, s, m) in holds {
        let (place, slot, mode) = (
            (o as usize % objects) as u32,
            (s as usize % n) as u32,
            mode(m % 8),
        );
        let mut object = graph.take(place).unwrap();
        let own = object.own(slot);
        if own & mode.bit() == 0 && object.conflicts(mode) & object.held_by_others(own) == 0 {
            object.make_room();
            object.add(Lock::held(slot, mode));
        }
        graph.put(place, object).unwrap();
    }
    // The edges `wait_for` stored, plain; and who holds a list of them, empty or not.
    let (mut stored, mut lists) = (BTreeSet::new(), BTreeSet::new());
    for &(draw, what, m, ref tos) in steps {
        let (slot, what, mode) = ((draw as usize % n) as u32, what % 5, mode(m % 8));
        // Half the time, an object the session holds a lock on, if it holds one. A session
        // that asks where it holds is the shape in which the searcher's own locks can hide a
        // cycle from its search (C-T0 §6.3 "Deadlock", MARK-HIDES-START).
        let place = match (
            draw >> 31,
            (0..objects as u32).find(|o| graph.object(*o).unwrap().holds(slot)),
        ) {
            (1, Some(held)) => held,
            _ => (draw as usize / n % objects) as u32,
        };
        // The session waits if it has a request, or a list of `wait_for` edges.
        let waiting = graph.request(slot).unwrap().is_some() || lists.contains(&slot);
        match what {
            // `wait_for`: one edge, or two.
            0 if !waiting => {
                let mut edges = List::new(&memory);
                let tos: BTreeSet<u32> = tos
                    .iter()
                    .map(|&to| (to as usize % n) as u32)
                    .filter(|&to| to != slot)
                    .collect();
                edges.room(tos.len()).unwrap();
                for to in tos {
                    edges.push(Edge::to(to)).unwrap();
                    stored.insert((slot, to));
                }
                graph.insert(slot, edges).unwrap();
                lists.insert(slot);
            }
            // The wait is over: a request leaves, and its leaving walks; or the edges go.
            1 if waiting => {
                if let Some(request) = graph.request(slot).unwrap() {
                    graph.leave(slot).unwrap();
                    let checked = check_walk(&mut graph, request.object);
                    prop_assert!(checked.is_ok(), "the walk after a leave: {:?}", checked);
                } else {
                    prop_assert!(graph.remove(slot).unwrap().is_some());
                    stored.retain(|(from, _)| *from != slot);
                    lists.remove(&slot);
                }
            }
            // A release of all the session holds on an object.
            2 if !waiting => {
                let mut object = graph.take(place).unwrap();
                object.drop_holds(slot, 0xFF);
                graph.put(place, object).unwrap();
                let checked = check_walk(&mut graph, place);
                prop_assert!(checked.is_ok(), "the walk after a release: {:?}", checked);
            }
            // A hold, or a request by the tests' rule: PostgreSQL's place, without its early 40P01.
            3 if !waiting => {
                let (own, hold, at) = {
                    let object = graph.object(place).unwrap();
                    let own = object.own(slot);
                    let at = object
                        .queue()
                        .iter()
                        .position(|q| object.conflicts(q.mode()) & own != 0)
                        .unwrap_or(object.queue().len());
                    let waits_for = object.conflicts(mode)
                        & (object.held_by_others(own) | object.asked_before(at))
                        != 0;
                    let early = object
                        .queue()
                        .get(at)
                        .is_some_and(|q| object.conflicts(mode) & q.own() != 0);
                    // A transaction holds a mode once: it asks for none it holds.
                    (
                        own,
                        !waits_for && own & mode.bit() == 0,
                        (!early && own & mode.bit() == 0).then_some(at),
                    )
                };
                if hold {
                    let mut object = graph.take(place).unwrap();
                    object.make_room();
                    object.add(Lock::held(slot, mode));
                    graph.put(place, object).unwrap();
                } else if let Some(at) = at {
                    graph
                        .join(place, at, Lock::request(slot, mode, own))
                        .unwrap();
                }
            }
            _ => {}
        }
        // Every node knows its request's place, and each request says what its session holds.
        for slot in 0..n as u32 {
            if let Some(request) = graph.request(slot).unwrap() {
                let object = graph.object(request.object).unwrap();
                let at = object.queue().get(request.place as usize).unwrap();
                prop_assert_eq!((at.slot(), at.mode()), (slot, request.mode));
                prop_assert_eq!(at.own(), object.own(slot));
            }
        }
        // Every search answers as a plain one, within the bound of C-T0 §6.3 "Deadlock": eight
        // steps for each holder and each request it can reach, and one for each node and each
        // stored edge.
        let edges = plain(&graph, &stored, objects);
        let size: usize = (0..objects as u32)
            .map(|place| {
                let object = graph.object(place).unwrap();
                object.holders.len() + object.queue().len()
            })
            .sum();
        let bound = 8 * size + n + stored.len();
        for start in 0..n as u32 {
            graph.reset_count();
            let got = graph.on_cycle(start).unwrap();
            let took = graph.steps();
            prop_assert_eq!(got, cycle(&edges, start), "slot {}", start);
            prop_assert!(
                took <= bound as u64,
                "slot {}: {} steps of {}",
                start,
                took,
                bound
            );
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 8_000,
        rng_seed: RngSeed::Fixed(0xB2B2_0001),
        ..ProptestConfig::default()
    })]

    /// The queue, the walk and the search against a plain set of edges, as the model's `round`
    /// does (`model-B-2b-B/queue.rs`): random holds, joins, leaves, releases and `wait_for`
    /// edges, on up to three objects and two to eight sessions. After each step every search
    /// answers as a plain search over all the edges written out; a walk grants what granting
    /// the first that can go, again and again, grants, and visits each request once at most;
    /// and every node knows its request's place. 8,000 rounds of a fixed seed (the model met
    /// the shape that hides a cycle about once in a thousand of its own rounds, without the
    /// bias toward it that this generator has).
    #[test]
    fn the_queue_is_a_set_of_edges(
        n in 2u32..=8,
        kinds in 1u32..=3,
        holds in prop::collection::vec((any::<u32>(), any::<u32>(), any::<u8>()), 0..48),
        steps in prop::collection::vec(
            (any::<u32>(), any::<u8>(), any::<u8>(), prop::collection::vec(any::<u8>(), 0..2)),
            24,
        ),
    ) {
        let (n, objects) = (n as usize, kinds.min(n) as usize);
        round(n, objects, &holds, &steps)?;
    }
}
/// C-T0 §6.3's `t_row_herd_count` (§12 O8): a report, with no bound. 1,000 sessions with an
/// edge to one owner, all past `deadlock_timeout`; the owner ends, one wins, and the other 999
/// insert an edge to the winner and search: first while it runs, then while it stands at the
/// end of a queue of 1,000. Prints the steps a search took in both. On `Graph` directly.
#[test]
fn t_row_herd_count() {
    const N: u32 = 1_000;
    const OWNER: u32 = N;
    const WINNER: u32 = 0;
    let memory = memory(1 << 24);
    let mut graph = Graph::new(N as usize + 1);
    let edge = |graph: &mut Graph, from: u32, to: u32| {
        let mut edges = List::new(&memory);
        edges.room(1).unwrap();
        edges.push(Edge::to(to)).unwrap();
        graph.insert(from, edges).unwrap();
    };
    let report = |graph: &mut Graph, what: &str| {
        graph.reset_count();
        for s in 0..N {
            assert!(
                !graph.on_cycle(s).unwrap(),
                "{what}: a waiter of a live owner found a cycle"
            );
        }
        let steps = graph.steps();
        println!(
            "t_row_herd_count, {what}: {N} searches took {steps} steps, {} a search",
            steps / u64::from(N)
        );
    };
    // 1,000 waiters on one owner.
    for s in 0..N {
        edge(&mut graph, s, OWNER);
    }
    report(&mut graph, "past `deadlock_timeout` on the owner");
    // The owner ends: nobody waits on it, and one of them wins.
    graph.unblock(OWNER, |_| {}).unwrap();
    for s in 0..N {
        graph.remove(s).unwrap();
    }
    for s in 1..N {
        edge(&mut graph, s, WINNER);
    }
    report(&mut graph, "on the winner while it runs");
    // The winner waits at the end of a queue of 1,000: one holder of AE, the 999 requests for
    // AS, and its own for AS, which waits for the holder and not for them. A search from a
    // waiter comes to the winner's request and looks at every place before it.
    let mut object = Box::new(Object::new(&RELATION));
    object.make_room();
    object.add(Lock::held(OWNER, mode(AE)));
    let place = graph.place().unwrap();
    graph.put(place, object).unwrap();
    for s in 1..N {
        graph
            .join(place, (s - 1) as usize, Lock::request(s, mode(AS), 0))
            .unwrap();
    }
    graph
        .join(place, (N - 1) as usize, Lock::request(WINNER, mode(AS), 0))
        .unwrap();
    assert_eq!(graph.object(place).unwrap().queue().len(), N as usize);
    report(&mut graph, "at the end of a queue of 1,000");
}
/// The tests' rule (C-T0 §6.3 "Queueing", PostgreSQL 17's): a request of a transaction that
/// holds a lock on the object goes before the first request that conflicts with a mode it
/// holds, and at the end if there is none; it is held at once if its mode conflicts with
/// nothing held by others and nothing asked for before that place. B-2a adds the early 40P01.
fn postgres(mode: Mode, object: &Object, own: u8) -> Answer {
    let at = object
        .queue()
        .iter()
        .position(|q| object.conflicts(q.mode()) & own != 0)
        .unwrap_or(object.queue().len());
    if object.conflicts(mode) & (object.held_by_others(own) | object.asked_before(at)) == 0 {
        Answer::Hold
    } else {
        Answer::Join(at)
    }
}

/// The request is in the queue.
fn asks(what: &str, joined: Result<Joined, TxnError>) -> Said {
    if joined.map_err(text)? == Joined::Waits {
        Ok(())
    } else {
        Err(format!("{what}: it holds the lock"))
    }
}

/// Take a lock through `acquire`, with the tests' rule and without a time limit.
fn take<E: Env, P: Primitives>(
    session: &mut Session<E, P>,
    table: &Table<u8, P>,
    key: u8,
    asked: u8,
) -> Result<(), TxnError> {
    session.acquire(
        table,
        key,
        mode(asked),
        &mut acquire(None, NEVER),
        |object, own| postgres(mode(asked), object, own),
    )
}

/// Ask for a lock through `join`, with the tests' rule: held, or in the queue.
fn ask<E: Env, P: Primitives>(
    session: &mut Session<E, P>,
    table: &Table<u8, P>,
    key: u8,
    asked: u8,
) -> Result<Joined, TxnError> {
    session.join(table, key, mode(asked), |object, own| {
        postgres(mode(asked), object, own)
    })
}

/// (Slot, mode): a holder or a request, as the tests compare them.
type Pairs = Vec<(u32, Mode)>;

/// The holders and the queue of the one object that has a queue. The slab's places are looked
/// at in turn under the graph's mutex.
fn holders_and_queue(waits: &Waits<MemEnv, StdPrimitives>, slots: u32) -> Option<(Pairs, Pairs)> {
    let pairs = |locks: &[Lock]| locks.iter().map(|l| (l.slot(), l.mode())).collect();
    waits
        .on_graph(|g| {
            for place in 0..slots {
                if let Ok(object) = g.object(place) {
                    return Ok(Some((pairs(&object.holders), pairs(object.queue()))));
                }
            }
            Ok(None)
        })
        .unwrap()
}

/// A transaction asks for a mode it holds, and then for one that conflicts with it: it is
/// alone, and the second ask adds no record (B-2b-B-F2; the gate's test).
#[test]
fn a_mode_twice() {
    let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 1, 1);
    let [mut a] = sessions(&waits);
    let r: Table<u8, StdPrimitives> = Table::new(&RELATION);
    take(&mut a, &r, b'r', RE).unwrap();
    take(&mut a, &r, b'r', RE).unwrap();
    let got = ask(&mut a, &r, b'r', S);
    let look = a.look(&r, b'r', None, &mut Some(NOW));
    assert_eq!(got, Ok(Joined::Holds), "and the search says {look:?}");
}

/// The same while two others wait for the object, so that it has a queue and the ask goes to
/// stage B of the join: held already, with the rule not asked, and the holders and the queue
/// as they were. One release then lets the mode go.
#[test]
fn a_mode_twice_with_a_queue() {
    let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 3, 1);
    let [mut a, mut b, mut c] = sessions(&waits);
    let r: Table<u8, StdPrimitives> = Table::new(&RELATION);
    take(&mut a, &r, b'r', RE).unwrap();
    asks("T2 queues for S", ask(&mut b, &r, b'r', S)).unwrap();
    asks("T3 queues for E", ask(&mut c, &r, b'r', E)).unwrap();
    let before = Some((
        vec![(a.slot, mode(RE))],
        vec![(b.slot, mode(S)), (c.slot, mode(E))],
    ));
    assert_eq!(holders_and_queue(&waits, 3), before);
    // The rule counts how often it is asked.
    let times = Cell::new(0);
    let rule = |object: &Object, own: u8| {
        times.set(times.get() + 1);
        postgres(mode(RE), object, own)
    };
    assert_eq!(a.join(&r, b'r', mode(RE), rule), Ok(Joined::Holds));
    assert_eq!(times.get(), 0, "the rule was asked");
    take(&mut a, &r, b'r', RE).unwrap();
    assert_eq!(holders_and_queue(&waits, 3), before, "a record was added");
    // One release lets RE go: T2's S, which waited for it, is granted, and T3's E waits for S.
    a.release(&r, b'r', mode(RE).bit()).unwrap();
    assert_eq!(
        holders_and_queue(&waits, 3),
        Some((vec![(b.slot, mode(S))], vec![(c.slot, mode(E))]))
    );
    assert_eq!(waits.pool.poison().class(), None);
}

/// A session goes while a panic from somewhere else unwinds, as a transaction's `Drop` will
/// let go of its locks (B-2b-B-F1). With `queued`, another session's request waits for the
/// lock, so the release's stage B runs: the section of both mutexes, the walk and the signals.
/// Without, stage A alone does. The store is not stopped, and the waiter holds the lock.
fn unwinding_release(queued: bool) {
    let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 2, 2);
    let [mut h, mut w] = sessions(&waits);
    let r: Arc<Table<u8, StdPrimitives>> = Arc::new(Table::new(&RELATION));
    take(&mut h, &r, b'r', AE).unwrap();
    if queued {
        ask(&mut w, &r, b'r', AE).unwrap();
    }
    struct Txn(
        Session<MemEnv, StdPrimitives>,
        Arc<Table<u8, StdPrimitives>>,
    );
    impl Drop for Txn {
        fn drop(&mut self) {
            let _ = self.0.release(&self.1, b'r', 0xFF);
        }
    }
    let txn = Txn(h, Arc::clone(&r));
    assert!(
        std::thread::spawn(move || {
            let _txn = txn;
            panic!("somebody else's");
        })
        .join()
        .is_err()
    );
    assert_eq!(waits.pool.poison().class(), None, "the store was stopped");
    let (holds, asks) = state(&r, &waits, b'r', w.slot);
    assert_eq!((holds, asks), (queued, false));
}

/// The gate's test (B-2b-B-F1): `release` on an object with a queue, called while the thread
/// unwinds from a panic, neither aborts the process nor stops the store, and grants the one
/// who waits.
#[test]
fn release_while_unwinding() {
    unwinding_release(true);
}

/// The same for an object without a queue, where no section of both mutexes is entered.
#[test]
fn release_while_unwinding_without_a_queue() {
    unwinding_release(false);
}

/// Whether `slot` holds a lock on `key`, and whether it asks for one.
fn state<K: Ord + Copy + Send, E: Env, P: Primitives>(
    table: &Table<K, P>,
    waits: &Waits<E, P>,
    key: K,
    slot: u32,
) -> (bool, bool) {
    table.state(&waits.graph, key, slot).unwrap()
}

/// What a session does once its wait answered, as B-2a will at commit and at abort: its locks
/// go, and its transaction ends.
fn finish<E: Env, P: Primitives, K: Ord + Copy + Send>(
    session: &mut Session<E, P>,
    locks: &[(&Table<K, P>, K, u8)],
) -> Said {
    for (table, key, mode) in locks {
        session.release(table, *key, *mode).map_err(text)?;
    }
    session.end().map_err(text)
}

/// How many searches ran.
fn searches<E: Env, P: Primitives>(waits: &Waits<E, P>) -> Result<u64, String> {
    waits.on_graph(|g| Ok(g.searches())).map_err(text)
}

/// C-T0 §6.3's `t_queue_rule`, B-2b's part: the edges of the queues in the search (a), the
/// walk at a leave (b), and the walk to the end of the queue (c).
#[test]
fn t_queue_rule_edges() {
    run(
        "t_queue_rule_edges (a), a cycle through a queue edge",
        PCT,
        rule_edges_a::<Shuttle>,
    );
    run(
        "t_queue_rule_edges (b), the leave grants",
        PCT,
        rule_edges_b::<Shuttle>,
    );
    run(
        "t_queue_rule_edges (c), the walk goes to the end",
        PCT,
        rule_edges_c::<Shuttle>,
    );
}

/// (a) `T1` holds AS on `r`, `T2` waits for AE, `T3` holds advisory `a` and queues behind `T2`
/// for AS, and `T1` then waits for `a`: all with `deadlock_timeout` 0. Exactly one 40P01, and
/// the others go on once that one has ended.
fn rule_edges_a<P: Primitives>() -> Said {
    let (_env, [mut t1, mut t2, mut t3]) = model::<P, 3>(1);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let advisory: Arc<Table<u8, P>> = Arc::new(Table::new(&ADVISORY));
    let mut acq = acquire(None, NEVER);
    expect(
        "T1 holds AS on r",
        t1.acquire(&relation, b'r', mode(AS), &mut acq, |o, own| {
            postgres(mode(AS), o, own)
        }),
        Ok(()),
    )?;
    asks(
        "T2 queues for AE",
        t2.join(&relation, b'r', mode(AE), |o, own| {
            postgres(mode(AE), o, own)
        }),
    )?;
    expect(
        "T3 holds a",
        t3.acquire(&advisory, b'a', mode(1), &mut acq, |o, own| {
            postgres(mode(1), o, own)
        }),
        Ok(()),
    )?;
    asks(
        "T3 queues behind T2 for AS",
        t3.join(&relation, b'r', mode(AS), |o, own| {
            postgres(mode(AS), o, own)
        }),
    )?;
    // Each session ends its transaction as its wait answers, as B-2a will: its locks go first.
    let (for_2, for_3) = (
        Arc::clone(&relation),
        (Arc::clone(&relation), Arc::clone(&advisory)),
    );
    let (for_1, on) = (Arc::clone(&relation), Arc::clone(t3.owner()));
    let second = Shuttle::spawn(move || {
        let r = t2.wait_queued(&for_2, b'r', &mut acquire(None, NOW));
        let done = finish(&mut t2, &[(&for_2, b'r', mode(AE).bit())]);
        (r, done, t2)
    });
    let third = Shuttle::spawn(move || {
        let (relation, advisory) = for_3;
        let r = t3.wait_queued(&relation, b'r', &mut acquire(None, NOW));
        let done = finish(
            &mut t3,
            &[
                (&relation, b'r', mode(AS).bit()),
                (&advisory, b'a', mode(1).bit()),
            ],
        );
        (r, done, t3)
    });
    let first = Shuttle::spawn(move || {
        let r = until_ended(&mut t1, acquire(None, NOW), &on);
        let done = finish(&mut t1, &[(&for_1, b'r', mode(AS).bit())]);
        (r, done, t1)
    });
    let mut victims = 0;
    for waiter in [
        Shuttle::join(first)?,
        Shuttle::join(second)?,
        Shuttle::join(third)?,
    ] {
        let (r, done, _session) = waiter;
        done?;
        match r {
            Ok(()) => {}
            Err(TxnError::Deadlock) => victims += 1,
            r => return Err(format!("a member: {r:?}")),
        }
    }
    if victims == 1 {
        Ok(())
    } else {
        Err(format!("{victims} members got 40P01"))
    }
}

/// (b) `T1` holds AS, `T2` waits for AE with a `lock_timeout`, `T3` for AS behind it: after the
/// timeout `T3` holds (mutant QUEUE-LEAVE-NO-WAKE).
fn rule_edges_b<P: Primitives>() -> Said {
    let (env, [mut t1, mut t2, mut t3]) = model::<P, 3>(2);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    expect(
        "T1 holds AS",
        t1.acquire(&relation, b'r', mode(AS), &mut acq, |o, own| {
            postgres(mode(AS), o, own)
        }),
        Ok(()),
    )?;
    asks(
        "T2 queues for AE",
        t2.join(&relation, b'r', mode(AE), |o, own| {
            postgres(mode(AE), o, own)
        }),
    )?;
    asks(
        "T3 queues for AS behind T2",
        t3.join(&relation, b'r', mode(AS), |o, own| {
            postgres(mode(AS), o, own)
        }),
    )?;
    let (clock, for_2) = (Arc::clone(&env), Arc::clone(&relation));
    let second = Shuttle::spawn(move || {
        let r = t2.wait_queued(&for_2, b'r', &mut acquire(Some(ms(100)), NEVER));
        (r, clock.now(), t2)
    });
    step(&env, 1, ms(100))?;
    let (r, at, _t2) = Shuttle::join(second)?;
    expect("T2", r, Err(TxnError::LockTimeout))?;
    if at != ms(100) {
        return Err(format!("T2 left at {at:?}"));
    }
    let (holds, asks) = state(&relation, &t1.waits, b'r', t3.slot);
    if !holds || asks {
        return Err(format!(
            "after the timeout T3 holds {holds} and asks {asks}"
        ));
    }
    expect(
        "T3's wait",
        t3.wait_queued(&relation, b'r', &mut acquire(None, NEVER)),
        Ok(()),
    )
}

/// (c) `T9` holds RE; `T10` AE, `T11` S and `T12` AS wait in this order. `T10`'s `lock_timeout`
/// passes: `T12` holds, and `T11` does not (mutant WALK-STOPS-AT-REFUSED).
fn rule_edges_c<P: Primitives>() -> Said {
    let (env, [mut t9, mut t10, mut t11, mut t12]) = model::<P, 4>(4);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    expect(
        "T9 holds RE",
        t9.acquire(&relation, b'r', mode(RE), &mut acq, |o, own| {
            postgres(mode(RE), o, own)
        }),
        Ok(()),
    )?;
    for (asked, waiter) in [(AE, &mut t10), (S, &mut t11), (AS, &mut t12)] {
        asks(
            "a request",
            waiter.join(&relation, b'r', mode(asked), |o, own| {
                postgres(mode(asked), o, own)
            }),
        )?;
    }
    let (clock, for_10) = (Arc::clone(&env), Arc::clone(&relation));
    let tenth = Shuttle::spawn(move || {
        let r = t10.wait_queued(&for_10, b'r', &mut acquire(Some(ms(100)), NEVER));
        (r, clock.now(), t10)
    });
    step(&env, 1, ms(100))?;
    let (r, at, _t10) = Shuttle::join(tenth)?;
    expect("T10", r, Err(TxnError::LockTimeout))?;
    if at != ms(100) {
        return Err(format!("T10 left at {at:?}"));
    }
    let (holds, wants) = state(&relation, &t9.waits, b'r', t12.slot);
    if !holds || wants {
        return Err(format!(
            "after the timeout T12 holds {holds} and asks {wants}"
        ));
    }
    let (holds, wants) = state(&relation, &t9.waits, b'r', t11.slot);
    if holds || !wants {
        return Err(format!(
            "after the timeout T11 holds {holds} and asks {wants}"
        ));
    }
    expect(
        "T12's wait",
        t12.wait_queued(&relation, b'r', &mut acquire(None, NEVER)),
        Ok(()),
    )?;
    expect(
        "T9 releases RE",
        t9.release(&relation, b'r', mode(RE).bit()),
        Ok(()),
    )?;
    expect(
        "T11's wait",
        t11.wait_queued(&relation, b'r', &mut acquire(None, NEVER)),
        Ok(()),
    )
}

/// C-T0 §6.3's `t_queue_marks`: the search with its marks. The spec's case, where only the test
/// of each reached request against the searcher's own locks finds the cycle (mutant
/// MARK-HIDES-START); and S-2a-4-F3's case, where that test alone does not, and the loops must
/// return when they meet the searcher (mutant START-PASSED-OVER).
#[test]
fn t_queue_marks() {
    run(
        "t_queue_marks, the spec's case",
        PCT,
        marks_of_the_spec::<Shuttle>,
    );
    run(
        "t_queue_marks, S-2a-4-F3's case",
        PCT,
        marks_of_s_2a_4::<Shuttle>,
    );
}

/// The spec's case: `T0` holds AE on `r2`, `T1` and `T2` hold S on `r`; `T0` asks RE on `r`
/// and `T1` AE on `r2`, both with a long `deadlock_timeout`, and then `T2`, with 0, RE on `r`,
/// which goes before `T0`'s. `T2` waits for `T1`, `T1` for `T0` and `T0` for `T2`'s S: `T2` gets
/// 40P01 with no step of the clock.
fn marks_of_the_spec<P: Primitives>() -> Said {
    let (env, [mut t0, mut t1, mut t2]) = model::<P, 3>(3);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    expect(
        "T0 holds AE on r2",
        t0.acquire(&relation, b'2', mode(AE), &mut acq, |o, own| {
            postgres(mode(AE), o, own)
        }),
        Ok(()),
    )?;
    for holder in [&mut t1, &mut t2] {
        expect(
            "a holder of S on r",
            holder.acquire(&relation, b'r', mode(S), &mut acq, |o, own| {
                postgres(mode(S), o, own)
            }),
            Ok(()),
        )?;
    }
    let long = || acquire(None, ms(10_000));
    asks(
        "T0 queues for RE on r",
        t0.join(&relation, b'r', mode(RE), |o, own| {
            postgres(mode(RE), o, own)
        }),
    )?;
    let for_0 = Arc::clone(&relation);
    let zeroth = Shuttle::spawn(move || (t0.wait_queued(&for_0, b'r', &mut long()), t0));
    asks(
        "T1 queues for AE on r2",
        t1.join(&relation, b'2', mode(AE), |o, own| {
            postgres(mode(AE), o, own)
        }),
    )?;
    let for_1 = Arc::clone(&relation);
    let first = Shuttle::spawn(move || (t1.wait_queued(&for_1, b'2', &mut long()), t1));
    // Then T2, whose request goes before T0's, since it holds S, which RE conflicts with.
    asks(
        "T2 queues for RE on r",
        t2.join(&relation, b'r', mode(RE), |o, own| {
            postgres(mode(RE), o, own)
        }),
    )?;
    let (clock, for_2) = (Arc::clone(&env), Arc::clone(&relation));
    let second = Shuttle::spawn(move || {
        let r = t2.wait_queued(&for_2, b'r', &mut acquire(None, NOW));
        (r, clock.now(), t2)
    });
    let (r, at, t2) = Shuttle::join(second)?;
    expect("T2", r, Err(TxnError::Deadlock))?;
    if at != Duration::ZERO {
        return Err(format!(
            "T2 got its 40P01 at {at:?}, after a step of the clock"
        ));
    }
    // The other two wait for each other still: the poison ends them.
    let waits = Arc::clone(&t2.waits);
    drop(t2);
    waits.pool.poison().mark(ENGINE_INVARIANT);
    waits.pool.broadcast();
    let stopped = Err(TxnError::Stopped(ENGINE_INVARIANT));
    for waiter in [Shuttle::join(zeroth)?, Shuttle::join(first)?] {
        expect("one who waits on", waiter.0, stopped.clone())?;
    }
    Ok(())
}

/// S-2a-4-F3's case, on one object `r`: `T1` holds RE and `T2` SUE.
fn marks_of_s_2a_4<P: Primitives>() -> Said {
    let (env, [mut t1, mut t2, mut t3]) = model::<P, 3>(3);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    for (holder, held) in [(&mut t1, RE), (&mut t2, SUE)] {
        expect(
            "a holder",
            holder.acquire(&relation, b'r', mode(held), &mut acq, |o, own| {
                postgres(mode(held), o, own)
            }),
            Ok(()),
        )?;
    }
    let (waits, slots) = (Arc::clone(&t1.waits), [t1.slot, t3.slot]);
    // 1. T3 asks SUE, which conflicts with T2's: the queue is T3.
    asks(
        "T3 queues",
        t3.join(&relation, b'r', mode(SUE), |o, own| {
            postgres(mode(SUE), o, own)
        }),
    )?;
    let for_3 = Arc::clone(&relation);
    let third = Shuttle::spawn(move || {
        // Its search is long in coming, and does not matter here.
        let r = t3.wait_queued(&for_3, b'r', &mut acquire(None, ms(10_000)));
        (r, t3)
    });
    // 2. T1 asks S. No request conflicts with its RE, so it goes to the end: T3, T1. Its search
    //    falls due now, and finds nothing, since T2 runs.
    asks(
        "T1 queues at the end",
        t1.join(&relation, b'r', mode(S), |o, own| postgres(mode(S), o, own)),
    )?;
    let for_1 = Arc::clone(&relation);
    let first = Shuttle::spawn(move || (t1.wait_queued(&for_1, b'r', &mut acquire(None, NOW)), t1));
    while searches(&waits)? < 1 {
        yield_now::<P>();
    }
    // 3. T2 asks S, with `deadlock_timeout` 100 ms. T3's SUE conflicts with its SUE, so it goes
    //    first: T2, T3, T1. (No early 40P01: T3 holds nothing.)
    asks(
        "T2 queues first",
        t2.join(&relation, b'r', mode(S), |o, own| postgres(mode(S), o, own)),
    )?;
    let (clock, for_2) = (Arc::clone(&env), Arc::clone(&relation));
    let second = Shuttle::spawn(move || {
        // 4. T1 and T2 wait for each other, and T1 will not search again.
        let r = t2.wait_queued(&for_2, b'r', &mut acquire(None, ms(100)));
        (r, clock.now(), t2)
    });
    // Two waits have a deadline now, T3's and T2's: the step goes to the earlier one.
    step(&env, 2, ms(100))?;
    let (r, at, mut t2) = Shuttle::join(second)?;
    expect("T2", r, Err(TxnError::Deadlock))?;
    if at != ms(100) {
        return Err(format!("T2 got its 40P01 at {at:?}, not after 100 ms"));
    }
    // T1 and T3 still wait.
    for asks in slots {
        if !state(&relation, &waits, b'r', asks).1 {
            return Err("one of T1 and T3 does not wait any more".into());
        }
    }
    // 5. T2 releases SUE: T3 is granted, and T1 is not, since its S conflicts with SUE.
    t2.release(&relation, b'r', mode(SUE).bit()).map_err(text)?;
    let (r, mut t3) = Shuttle::join(third)?;
    expect("T3", r, Ok(()))?;
    let (holds, wants) = state(&relation, &waits, b'r', t3.slot);
    if !holds || wants || !state(&relation, &waits, b'r', slots[0]).1 {
        return Err(format!(
            "after T2's release T3 holds {holds} and asks {wants}"
        ));
    }
    // T3 releases: T1 is granted.
    t3.release(&relation, b'r', mode(SUE).bit()).map_err(text)?;
    let (r, _t1) = Shuttle::join(first)?;
    expect("T1", r, Ok(()))
}

/// One session, in a transaction.
fn one(waits: &Arc<Waits<MemEnv, StdPrimitives>>) -> Session<MemEnv, StdPrimitives> {
    let mut session = waits.session().unwrap();
    session.begin().unwrap();
    session
}

/// Whether `slot`'s woken flag stands.
fn flagged<E: Env, P: Primitives>(waits: &Waits<E, P>, slot: u32) -> bool {
    let (place, flag) = waits.place(slot).unwrap();
    *place.woken.lock().unwrap().get(flag).unwrap()
}

/// `t_queue_cost`'s round for a pattern of modes: 1,000 requests behind one holder of AE, on
/// the clock of `MemEnv`, which stands still, with one thread. Answers the worst search, the
/// worst walk, and the searches there were.
fn cost_of(of: &[Mode]) -> Result<(u64, u64, u64, u64), String> {
    const N: u32 = 1_000;
    let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), N + 1, 1);
    let mut all: Vec<Session<MemEnv, StdPrimitives>> = (0..=N).map(|_| one(&waits)).collect();
    let (holder, rest) = all.split_last_mut().ok_or("no session")?;
    let relation = Table::<u8, StdPrimitives>::new(&RELATION);
    let mut acq = acquire(None, NEVER);
    holder
        .acquire(&relation, b'r', mode(AE), &mut acq, |o, own| {
            postgres(mode(AE), o, own)
        })
        .map_err(text)?;
    for (n, session) in rest.iter_mut().enumerate() {
        let asked = of[n % of.len()];
        asks(
            "a request",
            session.join(&relation, b'r', asked, |o, own| postgres(asked, o, own)),
        )
        .map_err(|e| format!("{e} (slot {}, asks {})", session.slot, name(asked)))?;
    }
    // Every search is due at once, and every request looks twice, as a woken one does: one
    // search for each, and none the second time.
    let now = waits.env.now();
    let mut worst = 0;
    for session in rest.iter_mut() {
        let mut search_at = Some(now);
        waits
            .on_graph(|g| {
                g.reset_count();
                Ok(())
            })
            .map_err(text)?;
        for _ in 0..2 {
            let looked = session
                .look(&relation, b'r', None, &mut search_at)
                .map_err(|e| format!("the look of slot {}: {e}", session.slot))?;
            if looked != Look::Sleeps {
                return Err(format!(
                    "the look of slot {} answered {looked:?}, and not Sleeps",
                    session.slot
                ));
            }
        }
        let took = waits.on_graph(|g| Ok(g.steps())).map_err(text)?;
        worst = worst.max(took);
    }
    let searched = searches(&waits)?;
    // Then the holders end in turn until the queue is empty: each release grants the front
    // request, visits each request at most once, and wakes that one alone.
    waits
        .on_graph(|g| {
            g.reset_count();
            Ok(())
        })
        .map_err(text)?;
    let (mut visits, mut signals) = (0, 0);
    holder
        .release(&relation, b'r', mode(AE).bit())
        .map_err(|e| format!("the holder's release: {e}"))?;
    let slots: Vec<u32> = rest.iter().map(|s| s.slot).collect();
    let len = rest.len();
    for (n, session) in rest.iter_mut().enumerate() {
        // The walk's visits since the release: read, and counted from zero again.
        let took = waits
            .on_graph(|g| {
                let took = g.visits();
                g.reset_count();
                Ok(took)
            })
            .map_err(text)?;
        visits = visits.max(took);
        let woken: Vec<u32> = slots
            .iter()
            .copied()
            .filter(|slot| flagged(&waits, *slot))
            .collect();
        if woken != [session.slot] {
            return Err(format!(
                "after a release, {woken:?} are woken, not {:?}",
                [session.slot]
            ));
        }
        waits.set_woken(session.slot, false).map_err(text)?;
        signals += 1;
        if n + 1 < len {
            session
                .release(&relation, b'r', of[n % of.len()].bit())
                .map_err(|e| format!("the release of slot {}: {e}", session.slot))?;
        }
    }
    // The queue is empty: nobody asks, and the last one granted holds.
    if slots
        .iter()
        .any(|slot| state(&relation, &waits, b'r', *slot).1)
    {
        return Err("requests are left in the queue".into());
    }
    if !state(&relation, &waits, b'r', slots[len - 1]).0 {
        return Err("the last request granted does not hold".into());
    }
    Ok((worst, visits, searched, signals))
}

/// C-T0 §6.3's `t_queue_cost`, by a count and never by time: 1,000 requests behind one holder,
/// all for AE and again for RE and S in turn, every one past `deadlock_timeout`; then each
/// holder ends in turn until the queue is empty. A release visits each request at most once and
/// wakes only those it grants; each acquire searches once; and a search takes at most eight
/// steps for each holder and request, and one for each session ("What a search costs"). The
/// model's worst: 2,002 and 3,000 of 9,009; without marks 502,501.
#[test]
fn t_queue_cost() {
    const N: u64 = 1_000;
    let bound = 8 * (N + 1) + N + 1;
    for of in [[mode(AE)].as_slice(), [mode(RE), mode(S)].as_slice()] {
        let (worst, visits, searched, signals) = cost_of(of).unwrap_or_else(|e| panic!("{e}"));
        let pattern: Vec<&str> = of.iter().map(|m| name(*m)).collect();
        println!(
            "t_queue_cost, {pattern:?}: the worst search took {worst} steps of {bound}; the worst walk {visits} visits; {searched} searches for {N} requests; {signals} signals for {N} grants"
        );
        assert!(worst <= bound, "a search took {worst} steps of {bound}");
        assert_eq!(searched, N, "one search for each request");
        assert_eq!(signals, N, "one signal for each grant");
        assert!(visits <= N, "a release visited {visits} requests");
    }
}
/// An acquire whose `lock_timeout` has passed already: [`Acquire::new`] keeps no zero, and a
/// zero is what has passed.
fn passed() -> Acquire {
    Acquire {
        lock_timeout: Some(Duration::ZERO),
        deadlock_timeout: NEVER,
        memory: memory(1 << 20),
        first_wait: None,
    }
}

/// How many of `slot`'s looks found its request still waiting, and nothing else: a wake that
/// changed nothing.
fn slept<E: Env, P: Primitives>(waits: &Waits<E, P>, slot: u32) -> Result<u32, String> {
    waits.on_graph(|g| g.slept(slot)).map_err(text)
}

/// The four forms of `t_queue_grant_race`: what stands at the holder's release, while `R1`'s
/// look is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Race {
    /// `R1`'s `lock_timeout` has passed already.
    TimedOut,
    /// `R1`'s search falls due at once.
    SearchDue,
    /// `R1`'s cancel flag is set before the release.
    CancelledBefore,
    /// `R1`'s cancel flag is set after the release.
    CancelledAfter,
}
use Race::{CancelledAfter, CancelledBefore, SearchDue, TimedOut};

/// C-T0 §6.3's `t_queue_grant_race`, on a filled queue: one holder of AE, `R1` behind it for
/// AE and `R2` behind `R1`. `R1` waits in its own thread while the main thread releases. Once
/// `R1`'s wait has answered, the main thread releases `R1`'s lock for it if it holds one, and
/// waits as `R2`: the race is between `R1`'s look and the release, and what follows the look
/// is one thread's work, so that the every-schedule form ends. `R1` holds the lock when its
/// wait ends if and only if it got `Ok`, or was cancelled after the grant; then it releases if
/// it holds, and `R2` gets `Ok`. The atomics count, in plain `std` (the harness's model
/// threads share one), the schedules in which the walk granted `R1`, those in which it did
/// not, and those in which `R1` looked before the release and found nothing.
fn grant_race<P: Primitives>(
    form: Race,
    granted: &Arc<AtomicUsize>,
    left: &Arc<AtomicUsize>,
    looked: &Arc<AtomicUsize>,
) -> Said {
    let (_env, [mut holder, mut r1, mut r2]) = model::<P, 3>(1);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    let of = |o: &Object, own: u8| postgres(mode(AE), o, own);
    expect(
        "the holder",
        holder.acquire(&relation, b'r', mode(AE), &mut acq, of),
        Ok(()),
    )?;
    for asked in [&mut r1, &mut r2] {
        asks("a request", asked.join(&relation, b'r', mode(AE), of))?;
    }
    let mut first = match form {
        TimedOut => passed(),
        SearchDue => acquire(None, NOW),
        _ => acquire(None, NEVER),
    };
    let cancel = matches!(form, CancelledBefore | CancelledAfter).then(|| r1.canceller());
    let for_1 = Arc::clone(&relation);
    // R1's thread does one thing: its wait. (A read of the object's state in it would be a
    // take of a mutex more for the every-schedule search to interleave.)
    let one =
        Shuttle::spawn(move || Ok::<_, String>((r1.wait_queued(&for_1, b'r', &mut first), r1)));
    if let Some(cancel) = cancel.clone().filter(|_| form == CancelledBefore) {
        cancel.cancel(Cancel::Request).map_err(text)?;
    }
    expect(
        "the release",
        holder.release(&relation, b'r', mode(AE).bit()),
        Ok(()),
    )?;
    if let Some(cancel) = cancel.filter(|_| form == CancelledAfter) {
        cancel.cancel(Cancel::Request).map_err(text)?;
    }
    let (r, mut r1) = Shuttle::join(one)??;
    let (slot, waits) = (r1.slot, Arc::clone(&r1.waits));
    // What the object says of R1 now, and whether its look found nothing. R1 had no earlier
    // look, so one look that found no answer is the look before the release.
    let holds = state(&relation, &waits, b'r', slot).0;
    if slept(&waits, slot)? > 0 {
        looked.fetch_add(1, Ordering::SeqCst);
    }
    match (&r, holds) {
        (Ok(()), true) => {}
        (Err(TxnError::Canceled(_)), _) => {}
        (Err(TxnError::LockTimeout), false) if form == TimedOut => {}
        _ => return Err(format!("R1 got {r:?}, and holds {holds}")),
    }
    if holds {
        granted.fetch_add(1, Ordering::SeqCst);
    } else {
        left.fetch_add(1, Ordering::SeqCst);
    }
    if form == CancelledAfter && !holds {
        return Err(format!(
            "cancelled after the grant, R1 got {r:?} and does not hold the lock"
        ));
    }
    if form != TimedOut && r == Err(TxnError::LockTimeout) {
        return Err(format!("R1 got {r:?}"));
    }
    // It releases if it holds, and R2 gets Ok.
    if holds {
        r1.release(&relation, b'r', mode(AE).bit()).map_err(text)?;
    }
    expect(
        "R2",
        r2.wait_queued(&relation, b'r', &mut acquire(None, NEVER)),
        Ok(()),
    )
}

/// Three counts of schedules, in plain atomics.
fn counts() -> (Arc<AtomicUsize>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    )
}

fn more_than_zero(count: &AtomicUsize, what: &str) {
    let count = count.load(Ordering::SeqCst);
    assert!(count > 0, "in no schedule was a request {what}");
}

fn say(form: Race, granted: &AtomicUsize, left: &AtomicUsize, looked: &AtomicUsize) {
    println!(
        "t_queue_grant_race, {form:?}: granted in {}, left without the lock in {}, looked before the release and found nothing in {} schedules",
        granted.load(Ordering::SeqCst),
        left.load(Ordering::SeqCst),
        looked.load(Ordering::SeqCst)
    );
}

fn race_forms<P: Primitives>(bounds: Bounds) {
    for form in [TimedOut, SearchDue, CancelledBefore, CancelledAfter] {
        let (granted, left, looked) = counts();
        let (g, l, k) = (Arc::clone(&granted), Arc::clone(&left), Arc::clone(&looked));
        run(
            &format!("t_queue_grant_race, {form:?}"),
            bounds,
            move || grant_race::<P>(form, &g, &l, &k),
        );
        say(form, &granted, &left, &looked);
        // In the two forms where the release and R1's leaving race, both outcomes must have
        // come: a form in which one never comes has not reached its case.
        if matches!(form, TimedOut | CancelledBefore) {
            more_than_zero(&granted, "granted at the release");
            more_than_zero(&left, "left without the lock");
        }
        // And R1 must have looked before the release, with its search due, and found nothing.
        if form == SearchDue {
            more_than_zero(&looked, "woken without a grant");
        }
    }
}

/// C-T0 §6.3's `t_queue_grant_race` (sampled at PCT, depth 3, 1,000 schedules, a fixed seed).
#[test]
fn t_queue_grant_race() {
    race_forms::<Shuttle>(PCT);
}

/// The every-schedule form of `t_queue_grant_race` (ruled 12-26): the four forms on `Fewer`
/// with `EVERY`; it passes only if the search ended.
#[test]
#[ignore = "every schedule"]
fn t_queue_grant_race_every_schedule() {
    race_forms::<Fewer>(EVERY);
}

/// C-T0 §6.3's late signal (mutant QUEUE-LATE-SIGNAL): as the first form, and `R1`, once it
/// got `Ok`, releases and queues at once for a second object that the main thread's other
/// session holds and releases last. The signal of the first grant may arrive in `R1`'s second
/// wait: it ends that wait under no schedule. When the second wait returns `Ok`, `R1` is among
/// the second object's holders. The atomic counts, in plain `std`, the schedules in which the
/// second wait was woken without a grant. (Sampled: the suite runs this whole case.)
fn late_signal<P: Primitives>(woken: &Arc<AtomicUsize>) -> Said {
    let (env, [mut holder, mut r1, mut r2, mut other]) = model::<P, 4>(1);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    let of = |o: &Object, own: u8| postgres(mode(AE), o, own);
    expect(
        "the holder",
        holder.acquire(&relation, b'r', mode(AE), &mut acq, of),
        Ok(()),
    )?;
    for asked in [&mut r1, &mut r2] {
        asks("a request", asked.join(&relation, b'r', mode(AE), of))?;
    }
    expect(
        "the other holder",
        other.acquire(&relation, b's', mode(AE), &mut acq, of),
        Ok(()),
    )?;
    let for_1 = Arc::clone(&relation);
    // R1's thread: the first wait, the release, the second request, the second wait. (A read
    // in it of the object's state or of the look counter would be a take of a mutex more for
    // a search to interleave: the main thread makes them once R1 is back.)
    let one = Shuttle::spawn(move || {
        // As the first form: R1's `lock_timeout` has passed, so its look is due at once.
        let mut first = passed();
        match r1.wait_queued(&for_1, b'r', &mut first) {
            Ok(()) => r1.release(&for_1, b'r', mode(AE).bit()).map_err(text)?,
            Err(TxnError::LockTimeout) => {}
            r => return Err(format!("R1's first wait: {r:?}")),
        }
        // It queues at once for the second object.
        asks("R1 queues for s", r1.join(&for_1, b's', mode(AE), of))?;
        let waited = r1.wait_queued(&for_1, b's', &mut acquire(None, NEVER));
        Ok::<_, String>((waited, r1))
    });
    expect(
        "the release",
        holder.release(&relation, b'r', mode(AE).bit()),
        Ok(()),
    )?;
    expect(
        "R2",
        r2.wait_queued(&relation, b'r', &mut acquire(None, NEVER)),
        Ok(()),
    )?;
    // R1 is parked in its second wait, so its request is in the queue of `s`: the clock says
    // so, since that wait is the one with a deadline now. No thread spins.
    env.await_waiting(1)?;
    // The signal of R1's grant may have reached it already: that is the race.
    expect(
        "the last release",
        other.release(&relation, b's', mode(AE).bit()),
        Ok(()),
    )?;
    let (waited, r1) = Shuttle::join(one)??;
    let (slot, waits) = (r1.slot, Arc::clone(&r1.waits));
    // R1 had no look that found nothing before its second wait (its first wait ended at its
    // first look), so each one it had was in the second wait: a wake without a grant.
    if slept(&waits, slot)? > 0 {
        woken.fetch_add(1, Ordering::SeqCst);
    }
    expect("R1's second wait", waited, Ok(()))?;
    let (holds, wants) = state(&relation, &waits, b's', slot);
    if !holds || wants {
        return Err(format!(
            "R1's second wait ended with it holding {holds} and asking {wants}"
        ));
    }
    Ok(())
}

/// The every-schedule form of the late signal is two searches, each of one race. In one
/// search the whole case is a product of two races' schedules, and did not end in 23 minutes
/// on one test machine (nor in 21 without the second request, nor in 18 with `R1` keeping
/// the first object, nor in 18 with the second wait on a thread of its own, nor in 18 with
/// `R1` begun by a hook at the release's signal). Each race alone is the grant race's size.
/// That leaves out the second request `R2` and the main thread's wait as `R2`, and that the
/// flag the first race leaves was left in the same execution as the second wait: the second
/// search sets it as the first leaves it. What stays, under every schedule, is the race
/// itself: the signal may come after `R1` cleared its woken flag for the first wait, and a
/// woken flag then wakes `R1`'s second wait, which must sleep on until it is granted.
///
/// The first race: `R1`'s first wait against the release's walk and signal. `R1`'s thread
/// does that wait only, as in `t_queue_grant_race`. The atomic counts, in plain `std`, the
/// schedules in which the signal came after `R1` cleared its flag: the late signal.
fn first_wait<P: Primitives>(late: &Arc<AtomicUsize>) -> Said {
    let (_env, [mut holder, mut r1]) = model::<P, 2>(1);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    let of = |o: &Object, own: u8| postgres(mode(AE), o, own);
    expect(
        "the holder",
        holder.acquire(&relation, b'r', mode(AE), &mut acq, of),
        Ok(()),
    )?;
    asks("R1 queues for r", r1.join(&relation, b'r', mode(AE), of))?;
    let for_1 = Arc::clone(&relation);
    let one = Shuttle::spawn(move || {
        let waited = r1.wait_queued(&for_1, b'r', &mut passed());
        Ok::<_, String>((waited, r1))
    });
    expect(
        "the release",
        holder.release(&relation, b'r', mode(AE).bit()),
        Ok(()),
    )?;
    let (waited, r1) = Shuttle::join(one)??;
    match waited {
        Ok(()) | Err(TxnError::LockTimeout) => {}
        r => return Err(format!("R1's first wait: {r:?}")),
    }
    // R1 cleared its flag for the first wait before the release's signal came, and nothing
    // has cleared it since: the signal is late, and will wake R1's next wait.
    if flagged(&r1.waits, r1.slot) {
        late.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

/// The second race: `R1`'s second wait, woken by the late signal, against the last release.
/// `R1` asks for the second object, its woken flag stands as the first race leaves it, and
/// its second wait runs on a thread of its own.
fn second_wait<P: Primitives>() -> Said {
    let (env, [mut r1, mut other]) = model::<P, 2>(1);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    let of = |o: &Object, own: u8| postgres(mode(AE), o, own);
    expect(
        "the other holder",
        other.acquire(&relation, b's', mode(AE), &mut acq, of),
        Ok(()),
    )?;
    asks("R1 queues for s", r1.join(&relation, b's', mode(AE), of))?;
    let (waits, slot) = (Arc::clone(&r1.waits), r1.slot);
    // The late signal, as the first race leaves it.
    waits.set_woken(slot, true).map_err(text)?;
    let for_1 = Arc::clone(&relation);
    let two = Shuttle::spawn(move || {
        let waited = r1.wait_queued(&for_1, b's', &mut acquire(None, NEVER));
        Ok::<_, String>(waited)
    });
    // R1 is parked, so its request is in the queue of `s`: the clock says so, since that
    // wait is the one with a deadline now. No thread spins.
    env.await_waiting(1)?;
    expect(
        "the release",
        other.release(&relation, b's', mode(AE).bit()),
        Ok(()),
    )?;
    let waited = Shuttle::join(two)??;
    // The wake by the late signal found no grant, and the wait slept on.
    if slept(&waits, slot)? == 0 {
        return Err("the late signal did not wake the second wait".into());
    }
    expect("R1's second wait", waited, Ok(()))?;
    let (holds, wants) = state(&relation, &waits, b's', slot);
    if !holds || wants {
        return Err(format!(
            "R1's second wait ended with it holding {holds} and asking {wants}"
        ));
    }
    Ok(())
}

fn late_signal_forms<P: Primitives>(bounds: Bounds, every: bool) {
    let woken = Arc::new(AtomicUsize::new(0));
    if every {
        let for_run = Arc::clone(&woken);
        run(
            "t_queue_late_signal, the signal against the first wait",
            bounds,
            move || first_wait::<P>(&for_run),
        );
        more_than_zero(
            &woken,
            "signalled after clearing the flag for the first wait",
        );
        run(
            "t_queue_late_signal, the second wait that the late signal wakes",
            bounds,
            second_wait::<P>,
        );
        println!(
            "t_queue_late_signal, every schedule (two searches): the signal came late in {} schedules; the second wait, woken by it, slept on until its grant in every one of its schedules",
            woken.load(Ordering::SeqCst)
        );
        return;
    }
    let for_run = Arc::clone(&woken);
    run("t_queue_late_signal", bounds, move || {
        late_signal::<P>(&for_run)
    });
    more_than_zero(&woken, "woken without a grant in its second wait");
    println!(
        "t_queue_late_signal: the second wait was woken without a grant in {} of 1,000 schedules",
        woken.load(Ordering::SeqCst)
    );
}

#[test]
fn t_queue_late_signal() {
    late_signal_forms::<Shuttle>(PCT, false);
}

/// The every-schedule form of `t_queue_late_signal` (ruled 12-26): `Fewer` with `EVERY`, in
/// two searches.
#[test]
#[ignore = "every schedule"]
fn t_queue_late_signal_every_schedule() {
    late_signal_forms::<Fewer>(EVERY, true);
}

/// One request parked and one joining while the test marks and broadcasts: both get the mark's
/// error (C-T0 §6.3 "A poisoned store"; mutant QUEUE-POISON-LOOK).
fn poisoned_queues<P: Primitives>() -> Said {
    let (_env, [mut holder, mut r1, mut r2]) = model::<P, 3>(1);
    let relation: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    expect(
        "the holder",
        holder.acquire(&relation, b'r', mode(AE), &mut acq, |o, own| {
            postgres(mode(AE), o, own)
        }),
        Ok(()),
    )?;
    asks(
        "a request",
        r1.join(&relation, b'r', mode(AE), |o, own| {
            postgres(mode(AE), o, own)
        }),
    )?;
    let (for_1, for_2) = (Arc::clone(&relation), Arc::clone(&relation));
    let parked =
        Shuttle::spawn(move || (r1.wait_queued(&for_1, b'r', &mut acquire(None, NEVER)), r1));
    let joining = Shuttle::spawn(move || {
        (
            r2.acquire(
                &for_2,
                b'r',
                mode(AE),
                &mut acquire(None, NEVER),
                |o, own| postgres(mode(AE), o, own),
            ),
            r2,
        )
    });
    holder.waits.pool.poison().mark(ENGINE_INVARIANT);
    holder.waits.pool.broadcast();
    let stopped = Err(TxnError::Stopped(ENGINE_INVARIANT));
    expect("the parked one", Shuttle::join(parked)?.0, stopped.clone())?;
    expect("the joining one", Shuttle::join(joining)?.0, stopped)
}

/// C-T0 §6.3 "A poisoned store" and "Who grants if the releaser dies": the mark and the
/// broadcast end a parked request and a joining one; a panic between the walk and its signals,
/// where a test hook stands, gives the granted request and the one behind it XX000; and a panic
/// inside `both` makes the mark and lets both mutexes go before it broadcasts.
#[test]
fn t_queue_poison() {
    run(
        "t_queue_poison, the mark and the broadcast",
        PCT,
        poisoned_queues::<Shuttle>,
    );
    a_panic_after_the_walk();
    a_panic_inside_both();
}

/// On real threads and within a time limit: a test's hook panics between the walk and its
/// signals. The granted request and the one behind it both get XX000, the granted one by the
/// broadcast alone, since nobody signalled it (mutant SIGNAL-PANIC-UNMARKED).
fn a_panic_after_the_walk() {
    in_time(
        "t_queue_poison, a panic between the walk and its signals",
        || {
            let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 3, 3);
            let [mut holder, mut r1, mut r2] = sessions(&waits);
            let relation: Arc<Table<u8, StdPrimitives>> = Arc::new(Table::new(&RELATION));
            let mut acq = acquire(None, NEVER);
            holder
                .acquire(&relation, b'r', mode(AE), &mut acq, |o, own| {
                    postgres(mode(AE), o, own)
                })
                .unwrap();
            for asked in [&mut r1, &mut r2] {
                asked
                    .join(&relation, b'r', mode(AE), |o, own| {
                        postgres(mode(AE), o, own)
                    })
                    .unwrap();
            }
            let (for_1, for_2) = (Arc::clone(&relation), Arc::clone(&relation));
            let one = std::thread::spawn(move || {
                (r1.wait_queued(&for_1, b'r', &mut acquire(None, NOW)), r1)
            });
            let two = std::thread::spawn(move || {
                (r2.wait_queued(&for_2, b'r', &mut acquire(None, NOW)), r2)
            });
            // Until both sleep. Were they slower than this, the answer would be the same.
            std::thread::sleep(ms(300));
            waits.set_hook(
                Hook::BeforeSignal,
                Box::new(|| panic!("the test's own, between the walk and its signals")),
            );
            let for_h = Arc::clone(&relation);
            let died = std::thread::spawn(move || holder.release(&for_h, b'r', mode(AE).bit()));
            assert!(died.join().is_err());
            assert_eq!(waits.pool.poison().class(), Some(ENGINE_INVARIANT));
            let stopped = Err(TxnError::Stopped(ENGINE_INVARIANT));
            assert_eq!(one.join().unwrap().0, stopped, "the granted request");
            assert_eq!(two.join().unwrap().0, stopped, "the one behind it");
        },
    );
}

/// A test's own `Waiters` in the broadcast: what it saw when it was woken.
struct Probe(
    Arc<Waits<MemEnv, StdPrimitives>>,
    Arc<Table<u8, StdPrimitives>>,
    std::sync::Mutex<Vec<(bool, bool, bool)>>,
);

impl Waiters for Probe {
    fn wake(&self) {
        // Marked already, and both mutexes let go: a poisoned one is refused at once, and a
        // held one blocks.
        let marked = self.0.pool.poison().class().is_some();
        let graph = !matches!(self.0.graph.try_lock(), Ok(None));
        let table = self.1.is_free();
        self.2.lock().unwrap().push((marked, graph, table));
    }
}

/// The same with a panic inside `both`, where a test hook stands: the probe, in the free place
/// `Joiner::Wal`, is woken by the broadcast and sees the mark made and both mutexes free
/// (mutant BOTH-BROADCASTS-HELD).
fn a_panic_inside_both() {
    let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 2, 2);
    let [mut holder, mut asked] = sessions(&waits);
    let relation: Arc<Table<u8, StdPrimitives>> = Arc::new(Table::new(&RELATION));
    let mut acq = acquire(None, NEVER);
    holder
        .acquire(&relation, b'r', mode(AE), &mut acq, |o, own| {
            postgres(mode(AE), o, own)
        })
        .unwrap();
    asked
        .join(&relation, b'r', mode(AE), |o, own| {
            postgres(mode(AE), o, own)
        })
        .unwrap();
    let probe = Arc::new(Probe(
        Arc::clone(&waits),
        Arc::clone(&relation),
        std::sync::Mutex::new(Vec::new()),
    ));
    waits
        .pool
        .join_broadcast(Joiner::Wal, Arc::clone(&probe) as Arc<dyn Waiters>)
        .unwrap();
    waits.set_hook(
        Hook::InBoth,
        Box::new(|| panic!("the test's own, inside both")),
    );
    let died = std::thread::spawn(move || holder.release(&relation, b'r', mode(AE).bit()));
    assert!(died.join().is_err());
    // Two broadcasts: the section's own guards, then the pair that stands around the section
    // and its signals. Each must see the mark made and both mutexes free.
    let seen = probe.2.lock().unwrap();
    assert!(
        !seen.is_empty() && seen.iter().all(|seen| *seen == (true, true, true)),
        "the probe saw {seen:?}"
    );
}

/// Why a request left its queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Why {
    /// Its `lock_timeout` passed.
    Time,
    /// Its search found a cycle.
    Cycle,
    /// Its session was cancelled.
    Cancelled,
}
use Why::{Cancelled, Cycle, Time};

/// T1 holds AS, T2 asks AE and leaves for `why`, T3 asks AS behind it and goes to sleep at the
/// same time. T2 does nothing after it left. T3 must be woken: the walk after a leave grants,
/// whatever the reason of leaving was (mutant LEAVE-WALKS-ON-TIMEOUT-ONLY).
fn a_leaver<P: Primitives>(why: Why) -> Said {
    let (env, [mut t1, mut t2, mut t3]) = model::<P, 3>(3);
    let r: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    take(&mut t1, &r, b'r', AS).map_err(text)?;
    asks("T2", ask(&mut t2, &r, b'r', AE))?;
    asks("T3", ask(&mut t3, &r, b'r', AS))?;
    let on_2 = Arc::clone(t2.owner());
    let first = (why == Cycle)
        .then(|| Shuttle::spawn(move || (until_ended(&mut t1, acquire(None, NEVER), &on_2), t1)));
    if why == Cancelled {
        t2.canceller().cancel(Cancel::Request).map_err(text)?;
    }
    let r2 = Arc::clone(&r);
    let second = Shuttle::spawn(move || {
        let mut a = match why {
            Time => passed(),
            Cycle => acquire(None, ms(100)),
            Cancelled => acquire(None, NEVER),
        };
        (t2.wait_queued(&r2, b'r', &mut a), t2)
    });
    let r3 = Arc::clone(&r);
    let third = Shuttle::spawn(move || (t3.wait_queued(&r3, b'r', &mut acquire(None, NEVER)), t3));
    if why == Cycle {
        step(&env, 3, ms(100))?;
    }
    let (got, mut t2) = Shuttle::join(second)?;
    let want = match why {
        Time => TxnError::LockTimeout,
        Cycle => TxnError::Deadlock,
        Cancelled => TxnError::Canceled(Cancel::Request),
    };
    expect("T2", got, Err(want))?;
    expect("T3", Shuttle::join(third)?.0, Ok(()))?;
    t2.end().map_err(text)?;
    if let Some(first) = first {
        expect("T1", Shuttle::join(first)?.0, Ok(()))?;
    }
    Ok(())
}

/// A request leaves by its `lock_timeout`: the one behind it is granted by the walk.
#[test]
fn leave_time() {
    run("leave_time", PCT, || a_leaver::<Shuttle>(Time));
}

/// The same by 40P01.
#[test]
fn leave_cycle() {
    run("leave_cycle", PCT, || a_leaver::<Shuttle>(Cycle));
}

/// The same by a cancel.
#[test]
fn leave_cancel() {
    run("leave_cancel", PCT, || a_leaver::<Shuttle>(Cancelled));
}

/// The every-schedule form of `leave_time`, on `Fewer`: 1,581,862 schedules.
#[test]
#[ignore = "every schedule"]
fn leave_every_schedule() {
    run("leave_every_schedule", EVERY, || a_leaver::<Fewer>(Time));
}

/// A join against the release of the one lock in its way: the join's stage B asks the rule
/// again on the object as it is, free or held (mutant JOIN-NO-SECOND-LOOK). Only the
/// every-schedule form reaches the case, a release between the join's two stages; the sampled
/// form does not in 1,000 schedules.
fn join_races_a_release<P: Primitives>() -> Said {
    let (_env, [mut h, mut w]) = model::<P, 2>(2);
    let r: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    take(&mut h, &r, b'r', AE).map_err(text)?;
    let r2 = Arc::clone(&r);
    let waiter = Shuttle::spawn(move || (take(&mut w, &r2, b'r', AE), w));
    h.release(&r, b'r', mode(AE).bit()).map_err(text)?;
    let (got, mut w) = Shuttle::join(waiter)?;
    expect("the joining one", got, Ok(()))?;
    if state(&r, &w.waits, b'r', w.slot) != (true, false) {
        return Err("it does not hold".into());
    }
    w.release(&r, b'r', mode(AE).bit()).map_err(text)
}

/// The sampled form.
#[test]
fn join_races_release() {
    run("join_races_release", PCT, join_races_a_release::<Shuttle>);
}

/// The every-schedule form, in the suite since the sampled one does not reach its case:
/// 31,208 schedules, about a second.
#[test]
fn join_races_release_every_schedule() {
    run(
        "join_races_release_every_schedule",
        EVERY,
        join_races_a_release::<Fewer>,
    );
}

/// The only request leaves, so the object goes home, while its holder releases: the release's
/// stage B looks at the object as it is, back in the table, and lets the lock go (mutant
/// RELEASE-NO-SECOND-LOOK).
fn home_races_a_release<P: Primitives>() -> Said {
    let (_env, [mut h, mut w]) = model::<P, 2>(2);
    let r: Arc<Table<u8, P>> = Arc::new(Table::new(&RELATION));
    take(&mut h, &r, b'r', AE).map_err(text)?;
    asks("W", ask(&mut w, &r, b'r', AE))?;
    let r2 = Arc::clone(&r);
    let waiter = Shuttle::spawn(move || (w.wait_queued(&r2, b'r', &mut passed()), w));
    h.release(&r, b'r', mode(AE).bit()).map_err(text)?;
    let (got, mut w) = Shuttle::join(waiter)?;
    let holds = state(&r, &w.waits, b'r', w.slot).0;
    if holds != got.is_ok() {
        return Err(format!("{got:?} and holds {holds}"));
    }
    if holds {
        w.release(&r, b'r', mode(AE).bit()).map_err(text)?;
    }
    if ask(&mut w, &r, b'r', AE).map_err(text)? != Joined::Holds {
        return Err("the lock is not free".into());
    }
    Ok(())
}

/// The sampled form.
#[test]
fn home_races_release() {
    run("home_races_release", PCT, home_races_a_release::<Shuttle>);
}

/// The every-schedule form, in the suite: 20,724 schedules, about a second.
#[test]
fn home_races_release_every_schedule() {
    run(
        "home_races_release_every_schedule",
        EVERY,
        home_races_a_release::<Fewer>,
    );
}

/// Many objects have a queue one after the other: each gives its place of the slab back, and
/// an object whose queue is empty goes home (mutants PLACE-KEPT and OBJECT-STAYS-IN-SLAB).
#[test]
fn slab_is_given_back() {
    let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 3, 1);
    let [mut a, mut b, mut c] = sessions(&waits);
    let r: Table<u8, StdPrimitives> = Table::new(&RELATION);
    for key in 0..20 {
        take(&mut c, &r, key, AS).unwrap();
        take(&mut a, &r, key, AS).unwrap();
        assert_eq!(ask(&mut b, &r, key, AE), Ok(Joined::Waits), "{key}");
        assert_eq!(
            b.look(&r, key, Some(NOW), &mut None),
            Ok(Look::Left(TxnError::LockTimeout))
        );
        a.release(&r, key, 0xFF).unwrap();
        // c's AS stays held: the object lives, in the table.
    }
    assert_eq!(waits.pool.poison().class(), None);
}

/// The walk moves records and allocates nothing: the holders' room is there before it, after
/// every join (mutant ROOM-FOR-ONE).
#[test]
fn walk_has_its_room() {
    let mut graph = Graph::new(40);
    let place = graph.place().unwrap();
    let mut object = Box::new(Object::new(&RELATION));
    object.make_room();
    object.add(Lock::held(0, mode(AE)));
    graph.put(place, object).unwrap();
    for n in 1..40u32 {
        let mut o = graph.take(place).unwrap();
        o.make_room();
        graph.put(place, o).unwrap();
        let at = graph.requests(place).unwrap();
        graph
            .join(place, at, Lock::request(n, mode(AS), 0))
            .unwrap();
        let o = graph.object(place).unwrap();
        assert!(
            o.holders.capacity() >= o.holders.len() + o.queue().len(),
            "{n}"
        );
    }
    let mut o = graph.take(place).unwrap();
    o.drop_holds(0, 0xFF);
    let room = o.holders.capacity();
    graph.put(place, o).unwrap();
    graph.walk(place, &mut |_| {}).unwrap();
    let o = graph.object(place).unwrap();
    assert_eq!((o.holders.len(), o.holders.capacity()), (39, room));
}

/// A panic between a leaver's walk and its signals stops the store too: the pair of guards
/// around the wait covers them (mutant WAIT-PAIR-OUT).
#[test]
fn leaver_panics_before_its_signal() {
    in_time("leaver_panics_before_its_signal", || {
        let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), 3, 3);
        let [mut t1, mut t2, mut t3] = sessions(&waits);
        let r: Arc<Table<u8, StdPrimitives>> = Arc::new(Table::new(&RELATION));
        take(&mut t1, &r, b'r', AS).unwrap();
        ask(&mut t2, &r, b'r', AE).unwrap();
        ask(&mut t3, &r, b'r', AS).unwrap();
        let r3 = Arc::clone(&r);
        let third =
            std::thread::spawn(move || t3.wait_queued(&r3, b'r', &mut acquire(None, NEVER)));
        std::thread::sleep(ms(200));
        waits.set_hook(
            Hook::BeforeSignal,
            Box::new(|| panic!("the test's own, before the signals")),
        );
        let r2 = Arc::clone(&r);
        assert!(
            std::thread::spawn(move || t2.wait_queued(&r2, b'r', &mut passed()))
                .join()
                .is_err()
        );
        assert_eq!(waits.pool.poison().class(), Some(ENGINE_INVARIANT));
        assert_eq!(
            third.join().unwrap(),
            Err(TxnError::Stopped(ENGINE_INVARIANT))
        );
    });
}

/// The searcher holds RE and asks S. The first request the search reaches (SUE) does not wait
/// for it, the second (S) does, and it does not wait for the searcher's request:
/// 0 -> 1 (queue) -> 2 (holder) -> 3 (stored edge) -> 0 (holder) (mutant MINE-ONCE).
#[test]
fn mine_for_each_request() {
    let memory = memory(1 << 20);
    let mut graph = Graph::new(4);
    let place = graph.place().unwrap();
    let mut o = Box::new(Object::new(&RELATION));
    for (slot, m) in [(0, RE), (2, SUE)] {
        o.make_room();
        o.add(Lock::held(slot, mode(m)));
    }
    for _ in 0..3 {
        o.make_room();
        o.queue.reserve(3);
    }
    graph.put(place, o).unwrap();
    graph
        .join(place, 0, Lock::request(1, mode(SUE), 0))
        .unwrap();
    graph
        .join(place, 1, Lock::request(0, mode(S), mode(RE).bit()))
        .unwrap();
    graph.join(place, 2, Lock::request(3, mode(S), 0)).unwrap();
    let mut edges = List::new(&memory);
    edges.room(1).unwrap();
    edges.push(Edge::to(3)).unwrap();
    graph.insert(2, edges).unwrap();
    assert!(cycle(&plain(&graph, &BTreeSet::from([(2, 3)]), 1), 0));
    assert!(graph.on_cycle(0).unwrap());
}

/// A queued request whose search finds a cycle and whose cancel flag is set, both due at one
/// look: 40P01, since the look searches before it looks at the cancel (C-T0 §6.3 "The wait";
/// mutant CANCEL-BEFORE-SEARCH). T1 holds AE on `r`, T2 holds AE on `s` and queues for AE on
/// `r`, and T1 waits for T2 through `wait_for`: T2 waits for T1, and T1 for T2. T2 is
/// cancelled before its look, and its search is due at it.
fn a_cycle_and_a_cancel() -> Said {
    let (env, [mut t1, mut t2]) = model::<Shuttle, 2>(2);
    let r: Arc<Table<u8, Shuttle>> = Arc::new(Table::new(&RELATION));
    take(&mut t1, &r, b'r', AE).map_err(text)?;
    take(&mut t2, &r, b's', AE).map_err(text)?;
    asks("T2 queues for r", ask(&mut t2, &r, b'r', AE))?;
    let on = Arc::clone(t2.owner());
    let first = Shuttle::spawn(move || (until_ended(&mut t1, acquire(None, NEVER), &on), t1));
    // T1 is parked, so its edge is in: the clock says so, and no thread spins.
    env.await_waiting(1)?;
    t2.canceller().cancel(Cancel::Request).map_err(text)?;
    let mut search_at = Some(NOW);
    let looked = t2.look(&r, b'r', None, &mut search_at);
    if looked != Ok(Look::Left(TxnError::Deadlock)) {
        return Err(format!("T2's look: {looked:?}"));
    }
    // T2's request is out; its transaction ends, and T1 goes on.
    t2.end().map_err(text)?;
    let (got, _t1) = Shuttle::join(first)?;
    expect("T1", got, Ok(()))
}

/// Both due at one look: the found cycle gives 40P01, and the cancel comes second.
#[test]
fn a_cycle_comes_before_the_cancel() {
    run("a cycle and a cancel", PCT, a_cycle_and_a_cancel);
}

/// What a release of [`Released`] saw: the type its mutex held, as `type_name` names it;
/// whether its thread was unwinding; and whether the store was marked.
type Seen = Arc<std::sync::Mutex<Vec<(&'static str, bool, bool)>>>;

/// A panic inside `both`: the mark is made before the graph's mutex and the table's are let
/// go, by the order of `Both`'s fields (mutant BOTH-MARKS-LAST). [`Released`]'s hook looks at
/// the mark at each release of the panicking thread itself. (The first mutex that thread lets
/// go is the test hooks' own, which `fire` holds while the hook panics: not one of `Both`'s.)
#[test]
fn both_marks_before_it_lets_go() {
    in_time("both_marks_before_it_lets_go", || {
        let waits: Arc<Waits<MemEnv, Released>> = waits(Arc::new(MemEnv::new(7)), 2, 2);
        let [mut holder, mut asked] = sessions(&waits);
        let relation: Arc<Table<u8, Released>> = Arc::new(Table::new(&RELATION));
        take(&mut holder, &relation, b'r', AE).unwrap();
        ask(&mut asked, &relation, b'r', AE).unwrap();
        let seen: Seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (dies, looks) = (Arc::clone(&waits), Arc::clone(&seen));
        waits.set_hook(
            Hook::InBoth,
            Box::new(|| panic!("the test's own, inside both")),
        );
        let died = std::thread::spawn(move || {
            let pool = Arc::clone(&dies.pool);
            AFTER.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move |held: &'static str| {
                    let marked = pool.poison().class().is_some();
                    looks
                        .lock()
                        .unwrap()
                        .push((held, std::thread::panicking(), marked));
                }));
            });
            holder.release(&relation, b'r', mode(AE).bit())
        });
        assert!(died.join().is_err());
        let seen = seen.lock().unwrap();
        // Whether the mark stood at the first release, while unwinding, of a mutex holding
        // `held`: the graph's, and the table's (the one BTreeMap the module guards).
        let marked_at = |is: fn(&'static str) -> bool| {
            seen.iter()
                .copied()
                .find(|(held, unwinding, _)| *unwinding && is(held))
                .map(|(_, _, marked)| marked)
        };
        let graph = marked_at(|held| held == std::any::type_name::<Graph>());
        let table = marked_at(|held| held.contains("BTreeMap<"));
        assert_eq!(
            (graph, table),
            (Some(true), Some(true)),
            "a mutex was let go before the mark: {seen:?}"
        );
    });
}

/// The gate wants the number: how long one search of `t_queue_cost`'s queues takes, since a
/// queued request's search holds its table's mutex while it runs (C-T0 §6.3 "Deadlock": "so a
/// queued request takes its table's mutex before the graph's for its search"). The last
/// request's search, which reaches every other: the best and the median of 100, in
/// nanoseconds, under the graph's mutex as the wait holds both. A test build counts the
/// search's steps beside, so a build without the count is a little faster. Run with
/// `CARGO_PROFILE_TEST_OPT_LEVEL=3`. It prints and asserts nothing.
#[test]
#[ignore = "prints a time; asserts nothing"]
fn search_holds_the_mutex() {
    const N: u32 = 1_000;
    for of in [[mode(AE)].as_slice(), [mode(RE), mode(S)].as_slice()] {
        let waits: Arc<Waits<MemEnv, StdPrimitives>> = waits(Arc::new(MemEnv::new(7)), N + 1, 1);
        let mut all: Vec<Session<MemEnv, StdPrimitives>> = (0..=N).map(|_| one(&waits)).collect();
        let (holder, rest) = all.split_last_mut().unwrap();
        let relation = Table::<u8, StdPrimitives>::new(&RELATION);
        let mut acq = acquire(None, NEVER);
        holder
            .acquire(&relation, b'r', mode(AE), &mut acq, |o, own| {
                postgres(mode(AE), o, own)
            })
            .unwrap();
        for (n, session) in rest.iter_mut().enumerate() {
            let asked = of[n % of.len()];
            session
                .join(&relation, b'r', asked, |o, own| postgres(asked, o, own))
                .unwrap();
        }
        let last = rest.last().unwrap().slot;
        let mut took: Vec<(bool, u128)> = (0..100)
            .map(|_| {
                waits
                    .on_graph(|g| {
                        let begun = Instant::now();
                        let found = g.on_cycle(last)?;
                        Ok((found, begun.elapsed().as_nanos()))
                    })
                    .unwrap()
            })
            .collect();
        took.sort_by_key(|(_, ns)| *ns);
        let pattern: Vec<&str> = of.iter().map(|m| name(*m)).collect();
        println!(
            "one search of the last of 1,000 requests, {pattern:?}: best {} ns, median {} ns (100 searches; {} found a cycle)",
            took[0].1,
            took[50].1,
            took.iter().filter(|(found, _)| *found).count()
        );
    }
}
