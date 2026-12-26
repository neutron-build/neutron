//! DropTree (S-STORE §6.8; cards A-7b-C and A-7b-D): the mark, the walk that
//! frees the tree's pages, and its last step. Every page is freed once, by the
//! operation that takes away its only reference.
//!
//! Invariants owned here:
//! - **The mark is one directory change** (§6.8 step 1): the entry's state, the
//!   root table's state and, before both, `gc_w_used` raised to the drop's `w`
//!   (§10.5 "Drops"), so an image that holds the mark has a `gc_w` of `w` or
//!   more. An entry that is `dropping` or absent changes nothing. Tests
//!   `t_drop_restart_floor`, `a_drop_again_changes_nothing`; mutants
//!   DROP-NO-GCW, DROP-GCW-AT-WALK, DROP-GCW-AGAIN, MARK-TABLE-ONLY.
//! - **A step frees at most one path** (§6.8 step 2): it goes down the tree's
//!   left edge from the root, latching each page before it lets the one above
//!   go, and keeps the lowest page with two children or more. That page loses
//!   its first child, and the pages below it, each the only child of the one
//!   above, are freed. Whoever had named the root before the mark is ahead of
//!   the walk on that way and is waited for, latch by latch; whoever comes later
//!   finds the entry `dropping`. Tests `t_drop_model`, `t_drop_race`; mutants
//!   DROP-UNLINK-SPLIT, DROP-EMPTY-PARENT-KEPT, DROP-WRONG-CELL,
//!   DROP-UNLINK-MAPLEAF-UNPINNED.
//! - **The last step is one operation** (§6.8 step 3; I-LINK-ATOMIC): the
//!   directory entry, the root-table entry, then the root and what is below it,
//!   top-down, all latched and their MapLeafs pinned before the first mutation.
//!   The root table loses the entry under the root's exclusive latch and before
//!   the root is freed, on which "Root names" rests. No directory page is
//!   packed. Tests `t_drop_model`, `t_drop_images`, `t_root_name_reuse`; mutants
//!   DROP-ENTRY-SPLIT, ROOT-UNPUBLISH-LATE, DROP-FREE-BEFORE-REMOVE,
//!   DROP-LAST-MAPLEAF-UNPINNED.
//! - **One walk per tree** (§6.8): the claim is a bit of the entry in the root
//!   table, given back when the [`DropWalk`] goes. Test `one_walk_per_tree`;
//!   mutants DROP-SECOND-WALK, DROP-CLAIM-KEPT.
//! - **A tree too tall is skipped** (§9.2 "A tree too tall for a background
//!   step"): [`Walked::Skipped`] names the tree, `H` and the depth, and nothing
//!   is changed or marked. Test `t_height_bound_background`; mutants
//!   HEIGHT-SKIP-POISONS, HEIGHT-SKIP-ANY-OP, HEIGHT-SKIP-SILENT,
//!   HEIGHT-SKIP-STICKY.
//!
//! - **Chains first, one for each step** (§6.8 step 2 "Chains first"; card
//!   A-7b-D): a step whose leaf has an entry that names an overflow chain lets go
//!   of every page but that leaf, takes the first such entry out and frees its
//!   chain, in one gated operation, as a delete does
//!   ([`delete::remove_with_chain`]). The leaf goes only when no entry of it names
//!   a chain, so a step holds the flip for one chain or for one path. Tests
//!   `t_drop_model`, `a_drop_of_long_values`; mutants DROP-CHAIN-LEAKED,
//!   DROP-CHAIN-FIRST-ONLY, DROP-LEAF-CHAINS, DROP-CHAIN-SPLIT,
//!   DROP-CHAIN-UNDER-P, DROP-CHAIN-MAPLEAF-UNPINNED.
//! - **A chain page is proved before it is freed** (§6.7 "Format"; `chain.rs`
//!   F-C): one that is not the page its place in the chain says ends the step with
//!   XX001 and the mark, so no image shows anything of that step. A page of
//!   another chain is refused by its `owner` or its `value_check` (§6.7 "Whose
//!   page it is"; card A-5-OWNER), but for what §6.7 leaves open: an entry that
//!   names a chain of the same bytes, or holds another entry's whole reference,
//!   has that chain freed, and the other entry's own read or free meets it as
//!   damage. Tests `a_damaged_chain_marks`, `t_chain_owner`.
//!
//! The caller drops a tree only when no registered snapshot can read it (§10.5
//! "Drops"). That is what keeps a chain under a reader that has left its leaf
//! (§6.7 "Reading without the leaf latch"); the store cannot check it. A reader
//! without that promise meets the freed page as XX001, and marks nothing. Tests
//! `long_values`, `long_values_cold`.
//!
//! What a crash leaves: an image holds the entry `live`, or `dropping` over a
//! tree that is whole but for the pages already freed and the entries already
//! gone with their chains, or no entry and no page of the tree. A walk needs
//! nothing else, so one begun after an open goes on where the image stands (§14
//! step 6).

use nucleus_env::File;

use super::chain::ChainRef;
use super::dir::Directory;
use super::op::{Op, Progress, internal};
use super::roots::{Root, Rooted, Tree, TreeState};
use super::write::{self, Safe, damaged};
use super::{Events, chain, delete, fire, free, pack};
use crate::buf::Pool;
use crate::page::{self, Body, PageKind};
use crate::store::StoreError;
use crate::sync::{Primitives, StdPrimitives};

/// What [`Directory::drop_tree`] found and did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dropped {
    /// The tree was `live`; it is `dropping` now, and its walk may begin.
    Marked,
    /// The tree was `dropping` already; nothing changed.
    Dropping,
    /// The directory holds no such tree; nothing changed.
    Absent,
}

/// What one [`DropWalk::step`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Walked {
    /// It freed some pages, a leaf's path or one value's chain; the tree has more.
    Step,
    /// The tree is gone, its directory entry too. The caller gives back the
    /// [`super::ROOT_ENTRY_BYTES`] it had charged for the entry.
    Done,
    /// The tree is deeper than this open's height bound (§5.4), and nothing
    /// changed (§9.2). The tree stays `dropping`: the job reports the skip and
    /// lets the walk go, and a later one tries again.
    Skipped {
        /// The tree's id.
        tree: u64,
        /// The depth the step would have reached.
        depth: u32,
        /// The height bound.
        bound: u32,
    },
}

/// What an attempt at an unlink step ends with.
enum Unlinked {
    /// A child of the page it kept is freed, and what was below that child; or an
    /// entry of the leaf is gone, and its chain.
    Part,
    /// Every page of the tree has at most one child: the last step is due.
    Last,
    /// The descent met the height bound.
    TooTall {
        /// The depth it would have reached.
        depth: u32,
        /// The bound.
        bound: u32,
    },
}

/// The one walk of a `dropping` tree (S-STORE §6.8 "One walk per tree"). It
/// holds the claim and between its steps nothing else; dropping it gives the
/// claim back, and another walk goes on where it stopped.
pub struct DropWalk<'d, P: Primitives = StdPrimitives> {
    /// The directory whose entry the last step removes.
    dir: &'d Directory<P>,
    /// The tree's entry in the root table, which carries the claim.
    tree: Tree<P>,
}

impl<P: Primitives> Drop for DropWalk<'_, P> {
    fn drop(&mut self) {
        self.tree.unclaim();
    }
}

impl<P: Primitives> Directory<P> {
    /// DropTree's mark (S-STORE §6.8 step 1): tree `id` becomes `dropping`, in
    /// its directory entry and in the root table, and `gc_w_used` is at least
    /// `w`, in one gated operation. From then on every operation on the tree
    /// answers [`Rooted::Gone`], and [`Directory::walk`] frees its pages. A
    /// replayed DropTree is this call alone (§14 step 4).
    ///
    /// `w` is the logged op's, or the published watermark for a drop that is in
    /// no record (§10.5 "Drops"): at most the apply frontier, or the next flip
    /// fails (§13 step 4).
    ///
    /// # Errors
    ///
    /// As [`Directory::create_tree`].
    pub fn drop_tree<H: File>(
        &self,
        pool: &Pool<H, P>,
        id: u64,
        w: u64,
    ) -> Result<Dropped, StoreError> {
        pool.poison().check()?;
        Op::new(pool, 0)
            .run(self.events(), |op, events| self.mark(op, events, id, w))?
            .fixed(pool)
    }

    /// The walk of tree `id`, or `None` if the tree is not `dropping` or another
    /// walk of it runs (S-STORE §6.8 "One walk per tree"). After an open,
    /// [`Directory::trees`] says which trees are `dropping` (§14 step 6).
    ///
    /// # Errors
    ///
    /// As [`Directory::tree`].
    pub fn walk(&self, id: u64) -> Result<Option<DropWalk<'_, P>>, StoreError> {
        let tree = self.table().tree(id)?.filter(Tree::claim);
        Ok(tree.map(|tree| DropWalk { dir: self, tree }))
    }

    /// One attempt at the mark.
    fn mark<'o, H: File>(
        &self,
        op: &mut Op<'o, H, P>,
        events: Events<'_>,
        id: u64,
        w: u64,
    ) -> Result<Progress<Dropped>, StoreError> {
        op.take_gate()?;
        fire!(events, GateAcquired);
        let e = op.gate()?.epoch();
        if let Some(end) = self.leaf_of(op, events, id)?.ends() {
            return Ok(end);
        }
        let Some((slot, name)) = self.entry(op, id)? else {
            return Ok(Progress::Done(Dropped::Absent));
        };
        if name.state == TreeState::Dropping {
            return Ok(Progress::Done(Dropped::Dropping));
        }
        if !write::pin_mapleafs(op, events, &[0])? {
            return Ok(Progress::Retry);
        }
        // Before the mutation, as a GC mutation at `w` (§10.5 I-GCW).
        op.gate()?.raise_gc_w(w)?;
        let Op { mutated, path, .. } = op;
        let leaf = path
            .first_mut()
            .ok_or_else(|| internal("the mark holds no directory leaf"))?;
        let named = leaf.page.key();
        write::mutate(mutated, events, &mut leaf.page, e)?;
        // The state is the value's last byte (§6.8).
        page::leaf_patch_tail(&mut leaf.page, slot, &[TreeState::Dropping as u8])
            .map_err(|err| damaged(named, err))?;
        self.table().set(id, Some(TreeState::Dropping))?;
        Ok(Progress::Done(Dropped::Marked))
    }

    /// The descent to the directory leaf of `id`, which alone stays latched: a
    /// change of state and a removal change no other directory page (§6.5).
    fn leaf_of<'o, H: File>(
        &self,
        op: &mut Op<'o, H, P>,
        events: Events<'_>,
        id: u64,
    ) -> Result<Progress<()>, StoreError> {
        let (root, h_max) = (Root::Fixed(self.root()), op.pool.height_bound());
        let key = id.to_be_bytes();
        write::descend(op, events, root, &key, Some(Safe::Alone), u32::MAX, h_max)
    }

    /// The last step (S-STORE §6.8 step 3): the directory leaf, then what is
    /// left of the tree, a root and a page below each page but the last.
    fn finish<'o, H: File>(
        &self,
        op: &mut Op<'o, H, P>,
        events: Events<'_>,
        tree: &'o Tree<P>,
    ) -> Result<Progress<Unlinked>, StoreError> {
        op.take_gate()?;
        fire!(events, GateAcquired);
        let e = op.gate()?.epoch();
        let h_max = op.pool.height_bound();
        let id = tree.id();
        if let Some(end) = self.leaf_of(op, events, id)?.ends() {
            return Ok(end);
        }
        let (slot, name) = match self.entry(op, id)? {
            Some((slot, name)) if name.state == TreeState::Dropping => (slot, name),
            other => {
                return Err(internal(&format!(
                    "the walk of tree {id} finds the entry {other:?}"
                )));
            }
        };

        // Depths go on from the directory's, so that a cold page's pin outlives
        // the retry's descent of the directory (`Op::passed`).
        let above = write::top(op)?.depth;
        // The entry cannot change while its leaf is latched, so the root needs no
        // second look at it.
        let mut x = name.root;
        op.root = Some((Root::Dropping(tree), x));
        for level in 1u32.. {
            if level > h_max {
                return Err(StoreError::HeightBound {
                    depth: level,
                    bound: h_max,
                });
            }
            let depth = above.saturating_add(level);
            let by = "the drop's last step, on the way down";
            if let Some(end) = pack::latch_after(op, events, x, depth, depth, by)?.ends() {
                return Ok(end);
            }
            let held = write::top(op)?;
            let named = held.page.key();
            let h = page::header(&held.page).map_err(|err| damaged(named, err))?;
            if h.kind == PageKind::Leaf {
                break;
            }
            // Nobody but the walk changes the tree once a step of it has been
            // at its leaf, and that step found no page with two children.
            if h.nslots > 0 {
                return Err(internal("a dropping tree grew under its walk"));
            }
            x = h.right_child.0;
        }
        if chained(op)?.is_some() {
            return Err(internal("a dropping tree got a chain under its walk"));
        }
        let all: Vec<usize> = (0..op.path.len()).collect();
        if !write::pin_mapleafs(op, events, &all)? {
            return Ok(Progress::Retry);
        }

        delete::remove(op, events, e, 0, slot)?;
        // Under the root's exclusive latch and before the root is freed (§6.8
        // "Root names").
        self.table().set(id, None)?;
        for at in 1..op.path.len() {
            free::lpid(op, events, e, at)?;
        }
        Ok(Progress::Done(Unlinked::Last))
    }
}

impl<P: Primitives> DropWalk<'_, P> {
    /// The tree's id.
    pub fn id(&self) -> u64 {
        self.tree.id()
    }

    /// Free the tree's next pages (S-STORE §6.8 steps 2 and 3), the chain of one
    /// value or a leaf with what it leaves empty: one gated operation that changes
    /// something, before the last of them one more that changes nothing. After
    /// [`Walked::Done`] a further call answers `Done`.
    ///
    /// # Errors
    ///
    /// The first error of the operation, after [`Pool::fail_stop`] marked the
    /// store with it (§9.2), a freed or missing page of the tree, or a damaged
    /// chain, among them (XX001); [`StoreError::Stopped`] once a failure was marked.
    pub fn step<H: File>(&mut self, pool: &Pool<H, P>) -> Result<Walked, StoreError> {
        pool.poison().check()?;
        if self.tree.name().is_none() {
            return Ok(Walked::Done);
        }
        let (dir, tree) = (self.dir, &self.tree);
        let first = self.run(pool, |op, events| unlink(op, events, tree))?;
        let ended = match first {
            Unlinked::Last => self.run(pool, |op, events| dir.finish(op, events, tree))?,
            other => other,
        };
        let id = tree.id();
        Ok(match ended {
            Unlinked::Part => Walked::Step,
            Unlinked::Last => Walked::Done,
            Unlinked::TooTall { depth, bound } => Walked::Skipped {
                tree: id,
                depth,
                bound,
            },
        })
    }

    /// Run one operation of the walk. A descent past the height bound changed
    /// nothing and marks nothing (§9.2).
    fn run<'o, H: File>(
        &'o self,
        pool: &'o Pool<H, P>,
        attempt: impl FnMut(&mut Op<'o, H, P>, Events<'_>) -> Result<Progress<Unlinked>, StoreError>,
    ) -> Result<Unlinked, StoreError> {
        let tall = |e: &StoreError| matches!(e, StoreError::HeightBound { .. });
        match Op::new(pool, 0).run_skipping(self.dir.events(), attempt, tall) {
            Ok(Rooted::Live(done)) => Ok(done),
            Ok(Rooted::Gone) => Err(pool.raise_own(internal("a claimed tree is not `dropping`"))),
            Err(StoreError::HeightBound { depth, bound }) => Ok(Unlinked::TooTall { depth, bound }),
            Err(e) => Err(e),
        }
    }
}

/// One attempt at an unlink step (S-STORE §6.8 step 2).
fn unlink<'o, H: File, P: Primitives>(
    op: &mut Op<'o, H, P>,
    events: Events<'_>,
    tree: &'o Tree<P>,
) -> Result<Progress<Unlinked>, StoreError> {
    op.take_gate()?;
    fire!(events, GateAcquired);
    let e = op.gate()?.epoch();
    let h_max = op.pool.height_bound();
    // No separator is empty, so the empty key leads to each page's first child.
    let root = Root::Dropping(tree);
    if let Some(end) =
        write::descend(op, events, root, &[], Some(Safe::Unlink), u32::MAX, h_max)?.ends()
    {
        return Ok(end);
    }
    if let Some((slot, chain)) = chained(op)? {
        let gone = delete::remove_with_chain(op, events, e, slot, chain)?;
        return Ok(gone.ends().unwrap_or(Progress::Done(Unlinked::Part)));
    }
    {
        let mut path = op.path.iter();
        let parent = path
            .next()
            .ok_or_else(|| internal("the walk's path holds no page"))?;
        let Some(child) = path.next() else {
            return Ok(Progress::Done(Unlinked::Last));
        };
        let named = parent.page.key();
        let body = Body::parse(&parent.page).map_err(|err| damaged(named, err))?;
        if body.header().nslots == 0 {
            return Ok(Progress::Done(Unlinked::Last));
        }
        let (first, _) = body.inner_cell(0).map_err(|err| damaged(named, err))?;
        if first.0 != child.lpid {
            return Err(damaged(
                named,
                StoreError::Corrupt("the empty key does not lead to the first child".into()),
            ));
        }
    }
    let all: Vec<usize> = (0..op.path.len()).collect();
    if !write::pin_mapleafs(op, events, &all)? {
        return Ok(Progress::Retry);
    }

    {
        let Op { mutated, path, .. } = op;
        let parent = path
            .first_mut()
            .ok_or_else(|| internal("the walk's path holds no page"))?;
        let named = parent.page.key();
        write::mutate(mutated, events, &mut parent.page, e)?;
        page::inner_remove(&mut parent.page, 0).map_err(|err| damaged(named, err))?;
    }
    for at in 1..op.path.len() {
        free::lpid(op, events, e, at)?;
    }
    Ok(Progress::Done(Unlinked::Part))
}

/// The first entry that names a chain in the leaf at the path's end: its slot and
/// the chain, which names no page of the path.
fn chained<H: File, P: Primitives>(
    op: &Op<'_, H, P>,
) -> Result<Option<(usize, ChainRef)>, StoreError> {
    let leaf = write::top(op)?;
    let named = leaf.page.key();
    let body = Body::parse(&leaf.page).map_err(|err| damaged(named, err))?;
    for i in 0..body.header().nslots {
        let (_, value) = body.leaf_cell(i).map_err(|err| damaged(named, err))?;
        if let Some(chain) = chain::of_held(op, named, value)? {
            return Ok(Some((i, chain)));
        }
    }
    Ok(None)
}
