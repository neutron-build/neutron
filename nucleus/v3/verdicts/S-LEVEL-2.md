Card: S-LEVEL-2
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session 9f384425-df5e-434d-bb2e-427396d6b7b4 (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor any commit of the branch, but it gated S-LEVEL and wrote S-LEVEL-F1 to F4, which this card closes
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: d2218bd13b2d61b49930a4eaf6aeb20dfa2ee950
Mutants: n/a (words only; the two new mutants and the new forms are judged by argument, the rings also by the author's model, which was run; none was run in the store's code)
Followups: S-LEVEL-2-F1

## Verdict in brief

S-LEVEL-F1 to F4 are closed in the sense I gave them. The author's three differences are right. I found no false XX001 that the spec's rules would give on a sound store. One new mutant form can survive the fixture as worded: F1, FIX-NOW since A-5-LEVEL builds that test. The draft of the code card misses four places that would erase the tree number at every write of a page (section 6).

## 1. The three differences

- **The prune frees no chain.** Right. §10.3 says so for every call site, an eviction included: it deletes only entries of tags 0 to 3 and dead 6 and 7. It is no caller of a chain's free.
- **One exclusive descent beside a reader is enough.** Right, and my verdict asked for too much. A shared holder blocks an exclusive request and the other way round. The author's model, which I ran, covers both modes: with X naming G, a deadlock only if the other descent keeps its path; with X naming its parent, and in (ii), with any one of the two exclusive.
- **LEVEL-LIMIT-UNCHECKED.** Right. No other mutant of the list touches the limit, and without one nothing showed that the test could not reach it.

## 2. The tree of a chain page

**Who takes a chain.** Checked against `57308045`: the compare, the free and the build run inside a gated operation whose root is in `Op::root`; the delete, the sweep's "Chains first" and the drop share `remove_with_chain`; amcheck walks one tree; a read has its handle. I found no other caller. In each, the number is compared in the check of the latched page, so before that page is freed. A free that meets the wrong tree at a later page has freed only pages that passed, and the mark keeps them out of every image.

**A false XX001 in a sound store:** none by the rules.
- A split, a pack and a conversion move a reference within one tree.
- A replay builds the chain anew under the id of its op.
- A fall-back takes entries and chains from one image.
- An LPID used again gets its page's number when the page is made, before an entry names it.
- An Overflow page may rightly carry 0, for an id that is a multiple of 2^32, and the text does not let the decoder refuse it.

**CHAIN-TREE-UNCHECKED and the TRUNCATE case** fit. The fixture makes Y's root before X's chain is freed, so the root does not take the lowest LPID, and it asserts that the two chains agree in all but the number. Each further form has an operation that nothing else refuses: the compare would answer "equal", amcheck of X alone meets the chain once, and the free after the fact is seen from the frees.

## 3. The repaired tests

- **Rings.** Both forms of (i), and (ii), deadlock without the level check in the model. In (i) the sweep step or the delete meets no damage of its own and can finish, as the text says.
- **The limit.** A path of 128 full pages can be built: let the path always take the first child, so each level's separators lie below those of the level above. The plan's height is then 129, within an `H` of 130, so only the level refuses, with 53200 before an LPID is taken. One page shorter, the root goes from 126 to 127 and the insert succeeds.

## 4. The page latched again

§6.5 is complete for what the format can tell. The fresh look, the number, and the entry decided again cover a page freed, made again at another level or in another tree, and changed in its entries. What stays is a page made again as another leaf of the same tree; a delete finds its entry missing there, and a sweep step falls under §3.1's "wrong child of the right level". The one decision taken before the release is that the page was under `U/4`, and the text says why nothing rests on it.

**The second form of RELATCH-UNCHECKED can survive.** It leaves out only the tree number. The held delete then latches the leaf of the other tree, looks for its entry, does not find it, and answers XX001 with the mark, exactly as the right code does. The row says nothing of what that leaf holds. The held sweep step may hide it too: if the foreign leaf's keys do not sort with its sibling's, the rebuild refuses them with XX001. F1.

## 5. Counts and what ran

- `check.py`: OK, 224 rows, 515 mutants, 59 invariants, 81 named tests.
- The card's Acceptance lines but the last, in the worktree: all pass. The author's `ring.py`: as the card's table says.
- fresh-gate.sh run on a test machine by vm-gate, on `d2218bd1` over `3c22cec6`: GATE EXIT=0, every STEP 0 (enforcement-tests skipped: no change to scripts or tools), vm-rc=0. This is the second run: the first lost its machine after 112 of 176 test binaries (exit 97, no result), with no failure up to there.
- UNMEASURED: every cost. What I say of code is by reading.

## Follow-up

**S-LEVEL-2-F1 (FIX-NOW, words of §15 I-LATCH, before A-5-LEVEL's tests).** *Held forms of (iii)*: behind "a pack frees it and a split in another tree makes a leaf of its LPID" add "that holds the delete's entry with the same key and value, and only keys that sort with those of the page's neighbour and fit one page with them, so that nothing but the tree number tells it apart". At the end of the row, "its second form at the leaf of another tree" then holds: the delete removes the other tree's entry, and the sweep step packs the other tree's leaf.

## 6. Remarks on the draft of card A-5-LEVEL (`bce991e3`), no part of the verdict

1. **Four writes of a page would erase the number.** `page::write_header` puts 0 into bytes 20..24, and these call it on a finished page just before it is sealed, to set the epoch: `buf/evict.rs:324`, `buf/step2.rs:557` and `:635`, `buf/reserve.rs:1022`. If it keeps its signature and its zero, every evicted or checkpointed page comes back with number 0, and a sound store answers XX001. They need a function that sets the epoch alone. The three files are missing from *Touch only*, and the four calls from *What to watch for*. A mutant of the author's own belongs here: one of these writes the number as 0. The test must read pages back through an eviction, step 2, an epoch copy's write by step 2, and a claim's write.
2. `examples/latch_cost.rs:108` calls `Pool::create`, whose arguments ruling 5 changes, and is not in *Touch only* either: `clippy --all-targets` fails without it.
3. The fresh look before the second latch must go through `Op::look`, or raise as it does: the kept pin is a local then, and the mark has to come before it is dropped (§9.2 item 1).
4. `chain::reach` looks at the kind that the pin returned. That stays right, since it pins anew for every page; only the sibling's kept pin needs the fresh look.
5. `finish`'s two XX000: I agree that both should be XX001. A wrong child in the same tree can cause them.
