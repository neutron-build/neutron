//! The wait-for graph (C-T0 §6.3): who waits for whom, one node for each session.
//!
//! An edge lies in the list of the one who waits and is linked into the list of the one it
//! waits for. So taking edges in and out allocates nothing and costs one step an edge, and
//! neither does a search allocate. The caller holds the graph's mutex around every call.

use nucleus_mem::List;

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
}

/// The graph is not as its calls leave it, or a caller asked for what cannot be: a node or an
/// edge that is not there, a session that waits twice at once, or one that waits for itself.
#[derive(Debug)]
pub(super) struct Broken;

#[derive(Debug)]
pub(super) struct Graph {
    nodes: Vec<Node>,
    searches: u64,
}

impl Graph {
    pub(super) fn new(nodes: usize) -> Graph {
        let node = || Node {
            edges: None,
            waiters: NOWHERE,
            seen: 0,
            next: NONE,
        };
        Graph {
            nodes: std::iter::repeat_with(node).take(nodes).collect(),
            searches: 0,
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
