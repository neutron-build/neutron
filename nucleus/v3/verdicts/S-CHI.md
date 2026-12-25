Card: S-CHI
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: claude-code session bc0f3bca-e517-4227-942f-656781c3ea1d (T3 Code review sub-agent, Opus 5.6) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the text
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: 22ea280103455af4bd6978bb63c1eb60499a017e
Mutants: in the gate's own model, not in code: COPY-CLEAN-MAPLEAF -> a record of a page clean at the flip | KEPT-HOME-FREED -> image names an old page | KEPT-HOME-UNREAD -> kept home of a MapLeaf that is not rewritten | KEPT-HOME-LOST -> lost slot | KEPT-NOT-CLEARED -> kept home is free | KEEPS-LISTED -> double free | KEEPS-AFTER-TAKE -> a kept home outlives the checkpoint | KEPT-UNDER-NEWER, copy half -> wrong image; record half -> no wrong state, the map phase never ends (section 2) | SLOT-NO-RECHECK, TAKEN-BEFORE-READ, RECHECK-IGNORES-RECORD, RECHECK-RECORD-FIRST, TAKEN-ENDS-EARLY -> wrong image or a late copy. The gate's own: KEEPS-LIST-CLOSED, KEEPS-ANY-EPOCH, KEEPS-DECIDED-LATE (the choice in a later hold of the latch), KEPT-NO-RECHECK (no re-check when the base is a kept home) -> all caught
Followups: S-CHI-F1, S-CHI-F2, S-CHI-F3

## Verdict in brief

The rules are sound and card A-7b-F1 can build them. I found no way into the image-record list for a page that was clean at the flip, and no second record for one that was dirty. In every state my model reached, image `k` had the content of its flip and no slot was lost or freed twice. The faults I found are in words and in one test's fixture; none can lose data.

## Gate run

`fresh-gate.sh` of scaffold f86dfc0ddad05f0aadc8e3c142731773ee3b1314, extracted by a shallow `--no-local` clone. `fresh-gate: commit 22ea280103455af4bd6978bb63c1eb60499a017e`, `fresh-gate: base f86dfc0ddad05f0aadc8e3c142731773ee3b1314`, `fresh-gate: checks passed (5308 files hashed in 3.83 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`, `run-tests: 123 of 123 ok in 1583 s`. Every step EXIT=0; `enforcement-tests SKIPPED (no scripts/ or tools/ change)`. Stderr held one line, `sh: 0: getcwd() failed: No such file or directory`. Literal last line: `GATE EXIT=0`.
A first run was killed by a reboot of the host at about 10:47 and printed no `GATE EXIT`; it is no result.

## 1. The bound

It holds, by the text and in the model, which stops at an append for a page clean at the flip and at a second record.
- A record needs a write of epoch-`k` content. That comes from a frame that is dirty at content epoch `k`, or from an epoch copy. No page becomes dirty at epoch `k` after the flip, since `write_guard` sets the epoch to `k+1`.
- A copy is made only of such a frame, and leaves it at `k+1`. A frame's own write leaves it clean at `k`, and its next change makes no copy. So one page gives one of the two, once. A page freed and made again has content of epoch `k+1`.
- The data phase's change of a MapLeaf (it sets a current home) goes through `write_guard` and falls under the same rule. The setting of the current homes comes after the take and makes no copy.
- The pages dirty at the flip had one ordinary frame each at one instant, and the reserve is part of `F`, so there are fewer than `F`.

## 2. Kept homes

**The model** (`~/.cache/nv3-review/gate-S-CHI/model/m4.cpp`; the enumerations used its predecessor `m2.cpp`, with the same rules), written from the text: two or three MapLeafs, two writers, an evictor and the checkpointer; loads, first changes, draws and claims from a reserve of one or two frames, both halves of the two-step write, each look, read, re-check and take of the map phase as steps of their own, adoption in the data phase and after it, step 6, two checkpoints. A freed slot's content is destroyed at once, so a read of a reused slot shows. After every step it checks the durable image and the one before it (so a crash or a failed step at any point), the current map, and at rest every slot against those that are named.
- *Every order:* all 21 pairs of six start states (opened and cold; clean; clean and cold; dirty with a home of epoch `k`; dirty with the home from the open; made and never written), with two writer actions, two dirty evictions and one adoption: each enumeration complete, up to 4.3 million states, no fault. With three and three: three more complete (a MapLeaf made late among them), and two cut by their time limit at 8.2 and 4.7 million states, no fault.
- *At random:* five runs of 40 s, four with three MapLeafs and one with three checkpoints, 693,505 whole runs, no fault.
- *It reaches what matters:* homes kept, the kept home as the base, kept homes freed though a copy or a record was the source, a stale kept home chosen and refused by the re-check, a record beside a kept home, writes that replace a home after the take.
- *It can fail:* the card's mutants and four of my own are each caught (header).
- *My own faults on the way:* a wrong start state gave one false alarm, and masks that were too small stopped several random runs. Both were corrected and those cases run again.

**By reading.**
- *A failure of a checkpoint step* poisons the store (§9.2). Kept homes die with the memory; their slots were allocated after meta `k−1`, no image names them, and the open finds them free.
- *Growth, and a MapLeaf made after the flip:* its refs carry epoch `k+1`, so nothing is kept, and the map phase need not reach it.
- *An image page that is not rewritten:* a kept home has epoch `k`, so its MapLeaf has epoch-`k` content and is always rewritten. The model asserts it.

**The words against the prototype.** The order of the sources, the four conditions, the one hold and the release agree. They differ in one place. §4.4 makes a second kept home XX000. The prototype refuses it only if the place holds a ref of the same epoch, and writes over one of an earlier epoch without a word, which loses its slot (S-CHI-F2).

**KEPT-UNDER-NEWER's record half** gives no wrong image: the re-check finds the record every time and the map phase goes round for ever. The row in §15 names three ways in which the mutants fail, and this is a fourth. The card's `looks_bounded` catches it.

## 3. The three rules together

Each slot has exactly one that frees it.

| Slot | Freed by |
|---|---|
| a MapLeaf's home from the open (epoch at most the opened id) | step 6; never kept, since `k` is above that id |
| a home the list names | the map phase, unless it is current or pending; then the write that replaces it later |
| a kept home | the map phase |
| any other eviction home of a MapLeaf | the write that replaces it |
| a home in doubt | the settling, or step 6 if an image names it or it is pending |

Homes in doubt are those of pages other than map pages, so they never meet kept homes. §4.4 says so where it defines them, and "page" and "MapLeaf" are used apart in each new sentence. The model covers the first four rows; the fifth rests on verdict A-7b-E's judge and on reading.

## 4. The other words

- **A-7b-E-F1:** right, and agrees with the verdict and with the order in `evict.rs` (the record, the entry, the supersede).
- **Null roots:** the reading is right. The free set always has a root FreeSetInner, the directory a stable root, and that root's LPID is mapped, so the map has a root in every image, image 0 and one with every tree dropped included. No product code of this tree calls `encode_meta`, so no build has written a file. `format_version` can stay 1. The rule "any change ... to a domain, is a later format version" now stands beside a change that is none (S-CHI-F3 (e)).
- **The GATE mutants:** each breaks a sentence of "Acquisition", and SCALE-3A's draft reports each caught by `latch_scope`'s tests. The row is right.
- **"One empty MapInner":** the new words are right.
- **I-LINK-ATOMIC:** A-5-E runs the compare variant (QUEUE).

## 5. Section 15 against 15.1

My own checker finds the 11 new mutants each in one invariant's row, defined in bold, and judged for that invariant. Every other oddity it reports is the same on the base. The author's checker exits 1 with these five lines, all acceptable:
- *MAPLEAF-CLEAN-NOT-COPIED lost*, and *moved*: what it did is now the rule. Its place at A-3c could not be kept, since that code keeps no home.
- *KEPT-HOME-UNREAD on A-7b-F1 and A-7f*: the stand-in form and the full one, as for its neighbours.
- *COPY-CLEAN-MAPLEAF and KEPT-HOME-FREED on A-7b-F1 and A-7c*: again with the real flip.

## 6. R-1-memory

Worked again from §5.2, §4.6 and §7.2 with a script of my own, first for draft 4's numbers and then for draft 5's. All agree: `R_file` 300,472 and 14,979,128; pool 48,818,760 and 7,618,457,544; `F` 5,867 and 915,679; `R_EPOCH` 185 and 28,618; `H` 169 and 10,728; `R_MAP` 1,553 and 243,218; `R_file` 105, 293 and 14,628 KiB; `B_min` 3.00, 8.38 and 40.27 MiB. The path is `(L − 1) + 3 = L + 2` pages.

## 7. The rest of S-STORE

No other normative sentence says that a clean MapLeaf is copied or that a page can have two records; what remains is in old Changelog entries. Two sentences still argue from the old rule (S-CHI-F3 (a) and S-CHI-F1).

## 8. Scope and Acceptance

Two files, both in Touch only. The 11 Acceptance lines other than the gate pass on a fresh `--no-local` clone; the twelfth is the fresh gate. Both sha256 are the card's.

## Follow-ups

**S-CHI-F1** (test, then its words; before A-7b-F1 merges). The record variant of `t_step2_waits_for_claimed_copy` has M "dirty at the flip, with a home older than its content" and then takes "M's image ref" as the map phase's choice. That is so only if the home is from before epoch `k`. If it is of epoch `k`, the eviction keeps it and the choice is the kept home. Both cases are wanted: the re-check must also refuse a kept home that is older than a copy still being claimed. A-7b-F1 needs a run of the second case, and the mutant KEPT-NO-RECHECK (the re-check is left out when the base is a kept home) shown red. It gives a wrong image in the model; whether the prototype's tests catch it is not measured. The next spec card names both cases.

**S-CHI-F2** (code; in A-7b-F1, before it merges). `set_mapleaf_ref` must refuse with XX000 whenever the place already holds a kept home, as §4.4 says, and not only one of the same epoch. It must ask whether the ref is null, not compare epochs: a null ref has epoch 0, so at image 0 the prototype's comparison would refuse a first kept home.

**S-CHI-F3** (words; the next spec card that edits S-STORE, before A-7f). (a) §13 step 2 gives as the reason of SLOT-NO-RECHECK a home "that a write had moved and freed meanwhile, and that a reuse may have overwritten". Such a home is now kept; the reason left is the one §15 gives, a base older than a copy or a record. (b) KEEPS-AFTER-TAKE's text says that the next kept home takes the place and the slot is lost; by the rule beside it that is XX000. (c) I-IMAGE-LIST's row should name the map phase that never ends (KEPT-UNDER-NEWER). (d) §4.4's condition should say that a null ref is not kept. (e) §2.2's rule on domains should say why this one needs no later version: no correct build wrote such a record.

## For the implementer of A-7b-F1

- S-CHI-F1 and S-CHI-F2 are yours.
- Skip only the look at the refs when the base is a kept home. The looks for a frame, a copy and a record stay.
- Decide in the hold that sets the ref. In a later hold the map phase can pass between the two.
- Free the kept home whatever the source was; the case is common when M was dirty at the flip.
- Run both halves of KEPT-UNDER-NEWER; the record half shows only as a loop.

## Not run

The model was run on a shared host. One of its mutant runs looped for 20 minutes in a `prio` slot until I stopped it.
Not run: any code of the prototype or its tests; the mutants in code, the GATE mutants among them; a null root in any decoder; the model with LPID pages and homes in doubt; more than two MapLeafs or more than three writes by full enumeration.
