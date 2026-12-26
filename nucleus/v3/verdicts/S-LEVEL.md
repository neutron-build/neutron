Card: S-LEVEL
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch, but it gated S-OMEGA-7 and wrote S-OMEGA-7-F1 to F3, which this card closes
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: 3c22cec6a9cd33f06ac06d5df5ea04556c7039f3
Mutants: n/a (words only; the 17 new mutants are judged by argument, those of the rings also by a small model; none was run in the store's code)
Followups: S-LEVEL-F1, S-LEVEL-F2, S-LEVEL-F3, S-LEVEL-F4

The official check ran on 229f0335a16278ad3ad75e26ed6aa7248357d641; 3c22cec6 is that commit plus this verdict file only. The header (Gate-tier, Commit) was corrected on 2026-12-26; the judgement is unchanged.

## Verdict in brief

The level, the tree number and the order of siblings by LPID are right, and I found no path on which a sound store gets a false XX001. Two of the new test forms cannot do what they say, the rule for a sibling that is latched again leaves out three things, and the freeze review misses one field: a page of an overflow chain should carry the tree number too. The four bytes are free there today and cannot protect old pages later. That one needs a decision before the format is frozen. F1 to F3 are FIX-NOW because card A-5-LEVEL, or the freeze, builds on them; F4 is PRE-RELEASE.

## 1. "No ring"

Checked against `btree/write.rs`, `delete.rs`, `sweep.rs`, `pack.rs`, `droptree.rs` and `buf/pool.rs`, by reading:

| Who holds something and waits | For what | Result |
|---|---|---|
| Descents, shared or exclusive | a child, one level down | falls |
| Delete's pack, sweep step, `finish`, junction walk | a sibling | same level, higher LPID once A-5-LEVEL builds §6.5; never more than two at one level |
| Root collapse | nothing more: root and only child are held | no wait |
| A split, a root split, CreateTree | the frame of a page it makes | see below |
| Drop's last step | directory leaf, then the root, then down | 128 or more, then at most 127 |
| Checkpoint step 2 | a frame, holding no latch | no edge |
| Eviction, prune | `try_latch` only | no edge |
| MapLeaf loads (W6) | map pages, which rank last | no edge |

**One wait is not in the text.** A split holds its path down to the leaf and makes pages of higher levels. If a freed page's frame is still in the pool, `Pool::create` waits for that frame's latch. This is upward, so "whoever holds a tree page … waits for one of a lower level" is not literally true. It closes no ring: whoever gets the latch of a freed page finds the freed mark and lets go without waiting for anything. F4 has the sentence.

**The race that stays open** is stated in full: a free and a new page under the LPID, or a root of another tree that splits. The wrong wait can also pass through more than two operations, which changes nothing.

## 2. Release and latch again

In a sound tree the claim holds: the step held the page exclusively and holds its parent exclusively, so no one else can hold it or queue for it, a victim's prune finds it pinned, and step 2 changes no entry. The pin keeps the frame resident, and says nothing about what the page is afterwards.

Under damage the rule is not complete:

- §6.5 names the freed mark and the level for the second look, and not the tree number. A page that was freed and made again as a leaf of another tree would be packed into this one.
- The second look must read the pin word afresh. The kept pin's own answer (`Pin::seen`) is from before the release.
- "Whatever the step decides from its bytes it reads after that" cannot hold word for word: that the page is under `U/4` is why the neighbour is sought at all. And `delete.rs` finds the key again after the second latch, but does not repeat its test that the entry is the one asked for (`was`) or that it names no chain. If the key is gone it answers XX000, where §9.2 wants XX001, since damage can cause it.

F3.

## 3. Level: a false XX001 on a sound store?

I found none.

- *Pins that saw an old level.* Every descent pins the child anew under its parent's latch and looks at that pin's answer. The pin that a cold restart keeps is never asked. No parent names a root, so a root's change in place meets no look; a directory change looks at a root only for 128 or more, which no tree's root ever has.
- *Images.* An image is cut at the flip, which no split or collapse straddles, so root and children agree in it. A fall-back to the older meta drops every frame first.
- *Replay* redoes operations through the same code; no page image is replayed.
- *Reused LPIDs.* Level and tree number are written before a parent names the page. A stale root name may land on it, and §6.8 now says that no difference counts before the entry was read again.
- *Prune, checkpoint, eviction* copy the bytes as they are. A sweep never starts on a `dropping` tree, and the drop walk changes no level.

The 128 limit with 53200 before the first mutation is right, also for a forged root: the split is refused because there is no level left, whoever is to blame. The test for it does not work (section 5).

## 4. The tree number

Every operation that gets a page by name has the id: `Op::root`, the read's `Root`, the WAL op (which `recover/replay.rs` drops today; the card says so), the directory entry. Checking in the descent comes before the first mutation, and in the drop walk before any entry, chain or page goes. Ids come from one counter that ascends by one (C-T6-rehost §6), so equal low halves need 2^32 ids in between; the check then sees less and refuses nothing sound. I found nothing planned that moves a page between trees.

One case of a wrong name in the *same* tree is not listed: a directory entry that names an inner page or a leaf of its own tree. A root may have any level, so it passes level and number, and part of the tree is silently missing. F4.

## 5. Tests, mutants, counts

`check.py` confirms the counts: 223 rows, 513 mutants, 59 invariants, 81 named tests, 17 new mutants. CHILD-HELD-UNCHECKED's new case is sound: one LPID under two neighbouring cells has the right level and tree, and only the comparison with the held pages refuses it before a recursive request. DROP-TREE-LATE is caught by "the step changed no page", not by the error, as the row says.

**`t_damaged_ring` (i) does not deadlock as written.** The page X names the page *above its parent*. I ran every schedule of a model of exclusive coupling (`~/.cache/nv3-review/gate-S-LEVEL/ring.py`):

| Form | Without the level |
|---|---|
| (i) two descents that release as they go | no deadlock |
| (i) the second keeps its path, as a sweep step does | deadlock |
| (i) three descents that release as they go | deadlock |
| X names its parent, two descents | deadlock |
| (ii) | deadlock |
| (iii) by place / by LPID | deadlock / none |

So LEVEL-UNCHECKED could survive (i). In (i) and (ii) the descents must also be exclusive: two shared holders do not block each other.

**`t_page_level`'s root at level 127 cannot be reached.** To split, an insert must first arrive at a leaf of level 0. In a small tree with a root forged to 127, the look, or the decoder at a leaf of another level, answers XX001 long before. The test needs a real path of 128 pages, every one full, and a pool whose `H` is at least 129, else `H` refuses first.

F2 covers both.

## 6. The freeze review

I agree with the table but for one line, "Overflow pages, references: Nothing".

**An overflow page should carry the tree number at bytes 20..24, like a tree page.** §6.7's open case (1) is an entry whose chain was freed too early, where a chain with the same bytes now starts at the same LPID. Its worst form is easy to reach: a TRUNCATE and a new load of the same data, or a table rewrite, puts the same values in a new tree while the old tree is being dropped. The old tree's walk then frees the new table's chains in silence. With the number the walk refuses. The same goes for a whole reference that came from another tree, case (2). What stays is the same tree. It costs no byte, since the field is there and zero, and one comparison a page. The two objections do not hold: every operation knows its tree, as this card has just shown, and no chain changes its tree, since a conversion stays in one. It also tells a report which tree an unreached chain was part of. It can be added later only for new pages, and an old page's 0 would have to be accepted for ever.

I found nothing else that a page lacks. A later body has kinds 10 and up, a later value form has tags 9 to 255, `format_version` is in page 0 and in every meta, and 20 to 24 in map and free-set pages have no use.

## What ran

- The card's Acceptance lines but the last, in the worktree: all pass. `check.py`: OK. My model: above.
- fresh-gate.sh run on a test machine by vm-gate, on `229f0335` over `66e8156e`: GATE EXIT=0, every STEP 0 (enforcement-tests skipped: no change to scripts or tools), vm-rc=0.
- UNMEASURED: every statement on cost. Nothing of this format is built yet; what I say of code is by reading. A-5-OWNER (`57308045`) was looked at only for its chain code and page header, and is not judged here.

## Follow-ups

**S-LEVEL-F1 (FIX-NOW, a decision on the format, before the freeze).** Let an Overflow page carry `tree u32` at 20..24 as a Leaf or Inner page does. §3.1 "The tree of a page": "in a Leaf, Inner or Overflow page", and in every other kind zero; the chain's build writes it. §6.7 *Compared*: everything that takes a chain page also compares this number with the id of the tree it works on, under the latch and before it serves, follows or frees. §6.7 *What stays open*: (1), (2) and (6) are then left within one tree only, or two whose ids share a low half. `t_chain_owner` gets a form in which an entry of tree X names a chain of tree Y with the same bytes, once by a first LPID and once by a whole reference: a read and a free by a drop of X give XX001, and no page of Y's chain is freed. One mutant: CHAIN-TREE-UNCHECKED. If the answer is no, the freeze review should say why.

**S-LEVEL-F2 (FIX-NOW, words of §15, before A-5-LEVEL).** `t_damaged_ring` (i): replace "one descent is below that page while another comes from the root" by "one descent is below that page while another, which keeps its whole path (a sweep step), comes from the root; in a second form the page names its own parent and both descents release as they go", and say that the descents of (i) and (ii) latch exclusively. I-LEVEL: replace "A root forged to level 127, its children to match, that must split" by "A path of 128 full pages made by hand, from a root at level 127 to a leaf at 0, in a pool whose `H` is above 128, whose root must split".

**S-LEVEL-F3 (FIX-NOW, words of §6.5 "Two siblings", before A-5-LEVEL).** The second look compares the freed mark, the level and, under the latch, the tree number; before the latch it reads the pin word anew and not what the kept pin returned. Replace "whatever the step decides from its bytes it reads after that" by "whatever the step changes, it decides again from the bytes it finds then: for a delete, that the entry is there, is the one asked for and names no chain. An entry that is gone, or is another, is XX001, since only damage lets anybody in". RELATCH-UNCHECKED gets a second form: the tree number is not compared.

**S-LEVEL-F4 (PRE-RELEASE, words).** §5.3 "No ring": add "A split or a creation also waits, holding its path, for the latch of a freed page's frame in which it makes its page (§5.4 "The load"), at any level; whoever holds that latch finds the page freed and waits for nothing." §3.1 *What stays open*: add "Nor is an entry refused that names a page of its own tree other than the root, since a root may have any level: the keys outside that page's part are then missing. amcheck finds the pages that nothing reaches."

## For A-5-LEVEL's author

- `Pool::create` sets the frame's kind when it claims the frame, before the page is made. It needs the level at the same place, and the tree number for the page.
- Second form of `t_damaged_child`'s race: a split gives its lowest LPID to the leaf, so freeing one leaf makes that LPID a leaf again. Free another leaf with a lower LPID too, so that the inner page gets the one the read waits for.
- Where the right sibling is latched first, `Sides` and the path must still say which page is left and which is right.
