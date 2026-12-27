//! The tests of card B-2b-B (C-T0 §6.3 "Queueing", "Deadlock", "The wait"): the modes, the
//! object and its room, the walk, the search, and the wait of a queued request. They are in the
//! crate since some of them stand inside its sections through test hooks, and they share the
//! helpers of [`super::tests`].
#![allow(clippy::indexing_slicing)]

use std::collections::BTreeSet;

use nucleus_mem::List;
use proptest::prelude::*;

use super::graph::{Edge, Graph};
use super::queue::{Lock, Mode, Modes, Object};
use super::tests::memory;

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
        let place = (draw as usize / n % objects) as u32;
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
    #![proptest_config(ProptestConfig::with_cases(2_000))]

    /// The queue, the walk and the search against a plain set of edges, as the model's `round`
    /// does (`model-B-2b-B/queue.rs`): random holds, joins, leaves, releases and `wait_for`
    /// edges, on up to three objects and two to eight sessions. After each step every search
    /// answers as a plain search over all the edges written out; a walk grants what granting
    /// the first that can go, again and again, grants, and visits each request once at most;
    /// and every node knows its request's place.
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
