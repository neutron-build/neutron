Card: A-7b-D
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session abb07f09-5b64-40d4-b465-93a7d25f0503 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: c2244edd3bea52c2f19ac719792f5d49922ad989
Mutants: on a test machine at opt-level 1, with green controls before and after. The card's 15: all caught by drop_tree, and where the card names drop_race, drop_crash or btree_chain_write, there too. The gate's own 11: 7 caught by the card's tests; G-TAGS-5-8-SKIPPED and G-TAG-8-SKIPPED only by the gate's (F1); G-HELD-UNCHECKED and G-COLD-PIN-KEPT by none, and by reading they change no outcome of a drop (section 5)
Followups: A-7b-D-F1, A-7b-D-F2, A-7b-D-F3

## Verdict in brief
I found no history in which a drop loses a chain page, frees one twice, frees another value's page in a sound store, or leaves an image that is not whole. Three follow-ups, all PRE-RELEASE: the card's tests drop only long values of tag 4; the open case of a page of another chain can be narrowed cheaply while the format is open, which is a decision; and the gate is held for the whole chain, in a delete as in a drop. The judge of my tests reads the pages' bytes by itself, with tags 4, 5 and 8. For images it also uses the card's `judge::trees`, in my copy extended to tags 5 and 8.

## 1. No page lost, freed twice or freed under a reader
- **Random histories**, one thread, the least pool among the sizes: puts, replaces, deletes, sweeps, drops and walk steps of several trees, between checkpoints and inside them. 3,856 sessions, 13,494 cuts, 26,463 drops, 292,238 steps, 253,604 chains freed: 0 wrong. Each step is judged alone: it frees the first entry's chain whole and nothing else, or a leaf's path with no chain, and changes no other tree.
- **Interleavings** (PCT, 3,000 executions with everything in frames and 3,000 cold at the least pool): two drops at once, a writer that replaces, deletes and sweeps in a third tree, a reader that pauses between an entry and its chain, and a flip asked for after a given number of freed pages, so also in the middle of a chain. 0 wrong; 651 and 1,198 images fell among the chains of a drop.
- **Real threads**, 600 runs with the real checkpointer: two drops, a writer, a reader: 18,159 steps, 2,849 images read: 0 wrong.
- **A reader of the dropped tree itself** has only its registration. The caller must keep the mark back until it is gone (§10.5 "Drops"); the card's `long_values` runs that. Nothing in the store checks it.
- **A pack** beside a chain: a delete with a chain never packs, and a sweep refuses to mark such an entry (§10.4 step 3). The packs in my runs come from inline entries of the same leaves.

## 2. Crashes and failing calls
- Each cut above was judged by the image an open selects and the one before it: exactly what the store held at that flip, no mapped page that nothing reaches, the free set exact. Sessions then went on from a part of the cuts, up to three deep, and walked every `dropping` tree to Done.
- **Every call of a walk** at the least pool, a `dropping` tree with long values: all 77 failed in turn, the reads too. The step gave 58030, the next step and the next checkpoint were refused, and from each of three crash states (231 in all) a new session found both images whole and walked to Done: 0 wrong. This one ran on the laptop.
- **Calls of whole histories**, 1,272 failing points over six stores: 0 wrong.
- An image holds what SPEC-WORDS W3 says: an entry with its whole chain, or neither.

## 3. Damage
2,202 cases: `next`, `index`, `used`, kind and id of each chain page, and the entry's length and first LPID, set to every LPID of a small store, to free ones, to values past the map and to the limits; tags 4, 5 and 8, in frames and read back from the file. A model written from §6.7 foretold for each case which pages go and whether it ends well. The store did exactly that in all: XX001 and the mark, with only pages freed that agree with the entry; its own leaf, its path and the directory never. No hang and no panic.

72 of the 2,202 are the open case: the walk ends well and frees pages of another chain. In 54 a `next` leads into it, in 18 the entry's own reference.

**Is it only that, and should it be closed?** It is only that. A client cannot cause it: a write that brings a value of tag 4, 5 or 8 is refused, LPIDs come from the allocator alone, and a torn, stale or misplaced page fails its reference's CRC, epoch or id. It takes an engine fault, or a hand that edits the file and its checksums. But then it is silent: the step succeeds, another row's value is gone from the next image, and it is noticed only at that row's next read; if the LPIDs were taken again by a chain of the same shape, that read gives wrong bytes. Deletes and replaces have had the same gap since A-5. I recommend an `owner u64` in each Overflow page, the LPID of its chain's first page, written by the build and compared by `overflow::read`: 8 bytes of 4,056 (0.2 %, half of that at 8 KiB), no read more, no new state, and the entry already holds the value. It closes every wrong `next`, the 54. It does not close an entry that names another chain's *first* page, the 18: that needs something of the entry in the page, such as a hash of its user key, which survives the conversion of a tag 8 but which `read_chain(value)` is not given today. Nor does it touch §5.3's latch race. It changes the format, so it is cheap now and dear after the first release. My advice is the first-LPID form, before the format is frozen.

## 4. How long the gate is held
Median of a release build on a test machine, the file in memory, so without any wait for a disk:

| value, 4 KiB pages | drop, resident | delete, resident | drop, cold | delete, cold |
|---|---|---|---|---|
| 1 MiB | 0.23 ms | 0.22 ms | 2.3 ms | 2.3 ms |
| 4 MiB | 0.95 ms | 0.89 ms | 9.5 ms | 9.5 ms |
| 16 MiB | 3.9 ms | 3.7 ms | 38 ms | 40 ms |
| 64 MiB | 16 ms | 15 ms | 155 ms | 175 ms |

At 8 KiB pages it is about half when resident and nearly the same when cold. The hold is linear, and a drop costs what a delete does: it is the same function. **The bound:** the store has none of its own (2^32 − 1 pages). The WAL's largest record, `wal_seg_size / 4`, is 16 MiB at the default; the row layer's `ROW_LIMIT` is 1 MiB, but no code of this crate knows it. On a real disk a cold chain of 1 MiB is 259 reads, one after the other, under the gate: that is UNMEASURED, and it is what F3 is about.

## 5. Shared code and old tests
- `pack.rs` changed in a comment only. In `delete.rs` the steps of a delete with a chain moved into `remove_with_chain` in the same order: ancestors go, the MapLeaf is pinned, the entry goes, then the chain. `btree_chain_write` is green and catches a changed order.
- `ckpt_support/judge.rs` and `drop_support` ask more than before, except for F1. `a_chain_stops_the_walk` went with the behaviour it tested.
- **A-7b-C-F1 is closed:** `a_drop_under_a_tall_directory` catches DROP-DIR-PATH-KEPT (G-ALONE-KEEPS-PATH) and DROP-COLD-DEPTH (G-COLD-DEPTH).
- G-HELD-UNCHECKED: without the look at the path, a chain that names its own leaf still ends in XX001 and the mark, one step later. G-COLD-PIN-KEPT: in a drop nobody else changes the tree, so the retry has already used the cold pin. The line is older than this card, and no test of a delete asks for it either.

## 6. Pins and memory
At the least pool with a chain longer than the pool, the card's test counts every pin: one page and one MapLeaf beside the leaf. DROP-CHAIN-UNDER-P, G-DIRTY-PINS-KEPT and G-RETRY-AS-STEP fail it. My cold runs at the least pool never ran out of frames. A step allocates nothing that grows with the chain.

## For the gate, as the card asks
Ruling 1: the order is the same. Ruling 5: section 3; no page of the leaf's path or of the directory was ever freed. Ruling 4, by reading: a step answers that the last is due while it holds every page of the tree from the root down, so no writer is below it. One that waits does so at the root, and after it has the latch it looks at the name again and answers `Gone`. So the last step's two XX000 ("grew", "got a chain") cannot come from a race. The card's races run it; my tests did not aim at it.

## Not measured
The hold on a real disk. A run on wasm32. Miri and sanitizers. Page sizes above 8 KiB. More than five threads. The older cards' mutants on this commit. A replayed `DropTree` (A-7d-G).

## Follow-ups
**A-7b-D-F1** PRE-RELEASE (tests). Every long value that the card's tests drop has tag 4, and both judges (`drop_support::chain`, `judge::trees`) follow tag 4 only. A walk that skips the chains of tags 5 and 8, and so leaks them, passes drop_tree, drop_race, drop_crash and btree_chain_write. The code is right today. Change: both judges take tags 4, 5 and 8, whose reference is the last 16 bytes of the value, and `lengthen` makes all three. `gate_d_own.rs` (`~/.cache/nv3-review/gate-A-7b-D/own/`) has it.

**A-7b-D-F2** PRE-RELEASE (format; decide before it is frozen). `owner u64` in the Overflow page, as section 3 recommends, with S-STORE §6.7's format and §5.3's open case in the same card.

**A-7b-D-F3** PRE-RELEASE (latency). The gate is held for a whole chain, by drops, deletes and replaces alike, with a cold chain's reads inside. Measure it on a real disk with cold chains of `ROW_LIMIT` and of the largest WAL record. If it is too long, the smallest cut is to read the chain's pages before the gate is taken; a free in several steps is S-STORE §19 item 6 and touches the format, so decide it together with F2. The store should also refuse, or state, a value past the largest record.
