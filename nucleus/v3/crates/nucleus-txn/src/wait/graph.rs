//! The wait-for graph (C-T0 §6.3): who waits for whom, one node for each session.
//!
//! An edge lies in the list of the one who waits and is linked into the list of the one it
//! waits for. So taking edges in and out allocates nothing and costs one step an edge, and
//! neither does a search allocate. The caller holds the graph's mutex around every call.
//!
//! Card B-2b-B adds the queues (C-T0 §6.3 "Queueing"). An object that has a queue lies in a
//! slab here, in one place for each session (Q-2): a session waits once at a time, so there
//! are never more of them. A node's request names its object, its mode and its place, and
//! every change of a queue numbers the places behind it again (Q-5).

use nucleus_mem::List;

use super::queue::{Lock, Object, Request};

/// A node: a session's number, which its transaction has for as long as it lives.
pub(super) type Slot = u32;

const NONE: u32 = u32::MAX;

/// Where an edge lies: the node that waits, and the edge's place in its list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct At {
    node: Slot,
    edge: u32,
}
const NOWHERE: At = At {
    node: NONE,
    edge: NONE,
};

/// "This node waits for `to`".
#[derive(Debug)]
pub(super) struct Edge {
    /// `NONE` once `to` has unblocked its waiters.
    to: Slot,
    /// The neighbours in `to`'s list of who waits for it.
    before: At,
    behind: At,
}

impl Edge {
    pub(super) fn to(to: Slot) -> Edge {
        Edge {
            to,
            before: NOWHERE,
            behind: NOWHERE,
        }
    }
}

#[derive(Debug)]
struct Node {
    /// Whom it waits for: `Some` from [`Graph::insert`] to [`Graph::remove`].
    edges: Option<List<Edge>>,
    /// The first edge that leads here.
    waiters: At,
    /// The last search that came here, and the next node that search has to look at.
    seen: u64,
    next: Slot,
    /// Its request in a queue (card B-2b-B): `Some` from [`Graph::join`] until a walk grants
    /// it or it leaves. `None` is the grant.
    request: Option<Request>,
}

/// What tests count (never by time): the visits of a walk.
#[cfg(test)]
#[derive(Debug, Default)]
pub(super) struct Count {
    visits: u64,
}

/// The graph is not as its calls leave it, or a caller asked for what cannot be: a node or an
/// edge that is not there, a session that waits twice at once, or one that waits for itself.
#[derive(Debug)]
pub(super) struct Broken;

#[derive(Debug)]
pub(super) struct Graph {
    nodes: Vec<Node>,
    searches: u64,
    /// The slab (Q-1, Q-2): for each place, the object that has a queue and stands there.
    queued: Vec<Option<Box<Object>>>,
    /// The places of the slab that no object has, in full from the start, so that taking one
    /// allocates nothing.
    free: Vec<u32>,
    #[cfg(test)]
    count: Count,
}

impl Graph {
    pub(super) fn new(nodes: usize) -> Graph {
        let node = || Node {
            edges: None,
            waiters: NOWHERE,
            seen: 0,
            next: NONE,
            request: None,
        };
        Graph {
            nodes: std::iter::repeat_with(node).take(nodes).collect(),
            searches: 0,
            // A session waits once at a time, so no more objects than that ever have a queue.
            queued: (0..nodes).map(|_| None).collect(),
            free: (0..nodes as u32).rev().collect(),
            #[cfg(test)]
            count: Count::default(),
        }
    }

    fn node(&mut self, slot: Slot) -> Result<&mut Node, Broken> {
        self.nodes.get_mut(slot as usize).ok_or(Broken)
    }

    fn edge(&mut self, at: At) -> Result<&mut Edge, Broken> {
        self.node(at.node)?
            .edges
            .as_mut()
            .and_then(|e| e.get_mut(at.edge as usize))
            .ok_or(Broken)
    }

    /// `slot` waits for whom `edges` name.
    pub(super) fn insert(&mut self, slot: Slot, edges: List<Edge>) -> Result<(), Broken> {
        let targets = edges.len();
        let node = self.node(slot)?;
        if node.edges.is_some() {
            return Err(Broken);
        }
        node.edges = Some(edges);
        for n in 0..targets {
            let at = At {
                node: slot,
                edge: n as u32,
            };
            let to = self.edge(at)?.to;
            if to == slot {
                return Err(Broken);
            }
            let first = std::mem::replace(&mut self.node(to)?.waiters, at);
            if first != NOWHERE {
                self.edge(first)?.before = at;
            }
            self.edge(at)?.behind = first;
        }
        Ok(())
    }

    /// Take the edge out of the list of the one it leads to.
    fn unlink(&mut self, at: At) -> Result<(), Broken> {
        let edge = self.edge(at)?;
        let (to, before, behind) = (edge.to, edge.before, edge.behind);
        if to == NONE {
            return Ok(());
        }
        edge.to = NONE;
        if before == NOWHERE {
            self.node(to)?.waiters = behind;
        } else {
            self.edge(before)?.behind = behind;
        }
        if behind != NOWHERE {
            self.edge(behind)?.before = before;
        }
        Ok(())
    }

    /// `slot` waits no more. Its list comes back, so that the caller can free it once it has let
    /// go of the graph's mutex.
    pub(super) fn remove(&mut self, slot: Slot) -> Result<Option<List<Edge>>, Broken> {
        let edges = self.node(slot)?.edges.as_ref().map_or(0, |e| e.len());
        for n in 0..edges {
            self.unlink(At {
                node: slot,
                edge: n as u32,
            })?;
        }
        Ok(self.node(slot)?.edges.take())
    }

    /// Take out every edge that leads to `slot`, and tell `woken` who had one.
    pub(super) fn unblock(
        &mut self,
        slot: Slot,
        mut woken: impl FnMut(Slot),
    ) -> Result<(), Broken> {
        loop {
            let first = self.node(slot)?.waiters;
            if first == NOWHERE {
                return Ok(());
            }
            self.unlink(first)?;
            woken(first.node);
        }
    }

    /// Whether `slot` waits for itself through others (C-T0 §6.3 "Deadlock"). It visits each
    /// node once.
    pub(super) fn on_cycle(&mut self, slot: Slot) -> Result<bool, Broken> {
        self.searches += 1;
        let search = self.searches;
        let mut todo = slot;
        self.node(slot)?.next = NONE;
        while todo != NONE {
            let node = todo;
            todo = self.node(node)?.next;
            let edges = self.node(node)?.edges.as_ref().map_or(0, |e| e.len());
            for n in 0..edges {
                let to = self
                    .edge(At {
                        node,
                        edge: n as u32,
                    })?
                    .to;
                if to == slot {
                    return Ok(true);
                }
                if to == NONE {
                    continue;
                }
                let target = self.node(to)?;
                if target.seen != search {
                    target.seen = search;
                    target.next = todo;
                    todo = to;
                }
            }
        }
        Ok(false)
    }

    /// How many searches there were: for tests.
    #[cfg(test)]
    pub(super) fn searches(&self) -> u64 {
        self.searches
    }

    /// For tests: the visits of the walks since the last [`Graph::reset_count`]. A walk visits
    /// each request once at most.
    #[cfg(test)]
    pub(super) fn visits(&self) -> u64 {
        self.count.visits
    }

    /// For tests: count visits from zero again.
    #[cfg(test)]
    pub(super) fn reset_count(&mut self) {
        self.count.visits = 0;
    }

    /// For tests: the size of a node, for the memory figures a RESULT states.
    #[cfg(test)]
    pub(super) const NODE_BYTES: usize = size_of::<Node>();

    /// How many edges lead to `slot`: for tests.
    #[cfg(test)]
    pub(super) fn waiters(&mut self, slot: Slot) -> usize {
        let (mut n, mut at) = (0, self.node(slot).unwrap().waiters);
        while at != NOWHERE {
            n += 1;
            at = self.edge(at).unwrap().behind;
        }
        n
    }
}

/// The slab, and the queues of the objects in it (card B-2b-B). Until step 6's table calls
/// them, only tests do.
#[cfg_attr(not(test), expect(dead_code, reason = "step 6 calls it"))]
impl Graph {
    /// A free place of the slab, for an object that is about to have a queue. Broken if every
    /// session has one: more objects with a queue than sessions cannot be.
    pub(super) fn place(&mut self) -> Result<u32, Broken> {
        self.free.pop().ok_or(Broken)
    }

    /// The object at `place`, to read.
    pub(super) fn object(&self, place: u32) -> Result<&Object, Broken> {
        self.queued
            .get(place as usize)
            .ok_or(Broken)?
            .as_deref()
            .ok_or(Broken)
    }

    /// Take the object at `place` out of the slab, to change it or to move it: [`Graph::put`]
    /// puts it back.
    pub(super) fn take(&mut self, place: u32) -> Result<Box<Object>, Broken> {
        self.queued
            .get_mut(place as usize)
            .ok_or(Broken)?
            .take()
            .ok_or(Broken)
    }

    /// Put an object into a place that is free.
    pub(super) fn put(&mut self, place: u32, object: Box<Object>) -> Result<(), Broken> {
        let there = self.queued.get_mut(place as usize).ok_or(Broken)?;
        if there.is_some() {
            return Err(Broken);
        }
        *there = Some(object);
        Ok(())
    }

    /// The request `slot` has in a queue, if any.
    pub(super) fn request(&mut self, slot: Slot) -> Result<Option<Request>, Broken> {
        Ok(self.node(slot)?.request)
    }

    /// A request joins the queue of the object at `place`, at `at`, and the places from `at`
    /// on are numbered again. The room is made already; nothing here allocates.
    pub(super) fn join(&mut self, place: u32, at: usize, lock: Lock) -> Result<(), Broken> {
        let mut object = self.take(place)?;
        let done = self.queue_request(place, &mut object, at, lock);
        self.put(place, object)?;
        done
    }

    /// The request into the queue, which has room: nothing here allocates.
    fn queue_request(
        &mut self,
        place: u32,
        object: &mut Object,
        at: usize,
        lock: Lock,
    ) -> Result<(), Broken> {
        if at > object.queue().len() {
            return Err(Broken);
        }
        object.push_request(at, lock);
        self.number(place, object, at)
    }

    /// `slot`'s request leaves its queue, and the places behind it are numbered again. The
    /// caller walks the queue after it.
    pub(super) fn leave(&mut self, slot: Slot) -> Result<(), Broken> {
        let request = self.node(slot)?.request.take().ok_or(Broken)?;
        let mut object = self.take(request.object)?;
        let done = self.take_out(&request, slot, &mut object);
        self.put(request.object, object)?;
        done
    }

    fn take_out(
        &mut self,
        request: &Request,
        slot: Slot,
        object: &mut Object,
    ) -> Result<(), Broken> {
        let gone = object.pull_request(request.place as usize).ok_or(Broken)?;
        if gone.slot() != slot {
            return Err(Broken);
        }
        self.number(request.object, object, request.place as usize)
    }

    /// Number the places of the object's requests from `from` on in their nodes (Q-5).
    fn number(&mut self, place: u32, object: &Object, from: usize) -> Result<(), Broken> {
        for (at, lock) in object.queue().iter().enumerate().skip(from) {
            self.node(lock.slot())?.request = Some(Request {
                object: place,
                mode: lock.mode(),
                place: at as u32,
            });
        }
        Ok(())
    }

    /// Walk the queue of the object at `place` once, front to back (C-T0 §6.3 "The releaser
    /// grants"), and name each request the walk grants. A request whose mode conflicts with
    /// nothing held by others and nothing asked for by those before it becomes a holder; the
    /// others keep their order, numbered again. The walk never stops at a refused request
    /// (Q-7). It allocates nothing, waits for nothing, and has no error but `Broken`.
    pub(super) fn walk(
        &mut self,
        place: u32,
        granted: &mut impl FnMut(Slot),
    ) -> Result<(), Broken> {
        let mut object = self.take(place)?;
        // Modes asked for by the requests passed and refused.
        let mut waiting = 0u8;
        let mut at = 0u32;
        let mut broken = false;
        // The queue is walked outside the object: the object changes as the walk goes on.
        let mut queue = std::mem::take(&mut object.queue);
        queue.retain(|request| {
            #[cfg(test)]
            {
                self.count.visits += 1;
            }
            let conflicts = object.conflicts(request.mode());
            let refused = conflicts & (object.held_by_others(request.own()) | waiting) != 0;
            let Some(node) = self.nodes.get_mut(request.slot() as usize) else {
                broken = true;
                return true;
            };
            if refused {
                waiting |= request.mode().bit();
                node.request = Some(Request {
                    object: place,
                    mode: request.mode(),
                    place: at,
                });
                at += 1;
                return true;
            }
            // The grant: from here on the request is a holder, whatever its session has seen.
            node.request = None;
            object.add(Lock::held(request.slot(), request.mode()));
            granted(request.slot());
            false
        });
        object.queue = queue;
        self.put(place, object)?;
        if broken { Err(Broken) } else { Ok(()) }
    }
}
