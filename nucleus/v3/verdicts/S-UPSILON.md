Card: S-UPSILON
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate for spec card S-UPSILON. This agent wrote neither the card, its script nor the text.
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: b6a7420920c7960239d48f061a38eccaf399d23e
Mutants: spec card, so none was run. The ten new mutants were judged by reading (point 4)
Followups: S-UPSILON-F1, S-UPSILON-F2, S-UPSILON-F3, S-UPSILON-F4, S-UPSILON-F5, S-UPSILON-F6

## Verdict in brief
**REWORK, for the test text and a few sentences, not for the rules.** I found no history in which an open that follows U1 to U8 returns `Ok` without an acked commit outside U7's residual, and none in which it refuses a sound store for good. T1 to T5's rules stand too.

The cause is F1: `t_damaged_child` asks for an answer that no build which keeps §5.3 can give, and card A-5-D is being built on that row now. The implementer may not change a test, and the one way to satisfy it, comparing pages the descent has released, is what §5.3 forbids because it refuses sound trees. F2 to F5 are small and belong in the same edit. F6 is in the card file, not in the commit.

## Gate run
- **Extract** by the GATE-PROMPT procedure; scaffold id `36b96745e54108a6483b6a17068b4055bd11037f`; no EXTRACT FAILED.
- **Run**, one, in the `gate` slot, `CPUWeight=10000`, 4 jobs, shared host, 04:55 to 06:12 MST:
  `fresh-gate: commit b6a7420920c7960239d48f061a38eccaf399d23e` / `fresh-gate: base 36b96745e54108a6483b6a17068b4055bd11037f` / `fresh-gate: checks passed (5218 files hashed in 5.32 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0`, rc 0. stderr: `sh: 0: getcwd() failed: No such file or directory`.
- The scaffold moved to df137e41 meanwhile; under `nucleus/v3/docs` only C-2-binder.md changed.

## 1. The open after a failed sync
All on paper. "View" is the page cache, "device" what a power cut leaves.
- **One whole meta always opens.** The argument holds at each point I tried: a cut or a second failed sync before the fence, between the copies and step 3, inside the fence before and after its first sync, at the retire write, in step 5, in steps 1 to 5 of the boot checkpoint, and repeated opens that each fail. Only the newest meta is ever in doubt, and nothing is written over the other parity until a sync the open made itself has covered the newest.
- **Transient read failures of meta `k−1`'s places while `k` is in doubt:** image `k−1`'s slots lose their protection then, but the fence's first sync has made `k` durable before any eviction.
- **Torn copies.** A write that failed half way leaves a torn place in the view over an older copy on the device. That copy is of the parity being written, and the meta of the other parity is durable by then.
- **Segments.** One that holds an accepted record, or is the opened meta's start, was made durable in its writer's life. The boot checkpoint's own start segment is made after the removal. The removal never takes a segment that the same open needs.
- **Old names.** A lost recycling rename or a lost removal can bring a file back. Below the start no walk reads it; above, its boot id is older. The two exceptions, a repeated boot id and an older start, are stated.
- **Eviction between the passes:** U6 catches it, for a read-only open too. A shorter second walk gives 58030, and the next open's first walk ends at the hole, past which nobody was acked.
- **Length.** The merged allocator takes its count from its caller. The rule rests on E-DURABLE, a synced write past the end carrying its length; the card's open point 1 says so.
- **New store:** two zero places, two syncs, and meta 0 stays whole until meta 1 is durable.
- **The residual is not stated in full:** F5.

## 2. Agreement with the code and the rest of S-STORE
- **A-6c (3dc9f375)** agrees: `usable` looks for the segment, makes it and syncs `wal/` in one hold of `handles`; `syncable` opens only segments that hold bytes below the valid end, which the removal never takes.
- **Merged code:** `slots.rs`, `segment.rs`, `SweepPos`, `sweep_step` (the position stays on `HeightBound`) and `FrameMeta.freed` are as the text says.
- **Two texts disagree with §14 step 5:** F2.

## 3. S-TAU-F1 to F5
- **F1, F2, F3:** closed.
- **F4:** closed. `SweepPos` holds the position, the cascade and the skips, which is the half of the token S4 is given.
- **F5:** the rule closes it. The list before the latch refuses no sound tree: a child's parent is latched, so the child cannot be freed; "Leaf or Inner" admits a root's change in place; released pages are not compared, so an LPID reused further down is served; neighbours come from a `P` held exclusively; restarts look again. "Left open" claims no more than it should. The A-5-D author's log `rings-two-operations.log` shows rings (ii) and (iii) deadlocking under the harness; I read it and did not run it. Ring (i) was not run.
- **Its test is wrong:** F1 below.

## 4. The ten mutants and the counts
- Each is defined once and sits in its invariant's row and on its owner rows. The author's checker prints `186 rows; 336 mutants; 25 judged only on Phase B cards; 50 invariants; 60 tests` and `OK`. A counter of my own gives 186, 336, 50 and 60 (its first run gave 335, because its pattern refused the `+` in G-WATERMARK+1).
- None is equivalent, and each can fail its test. FENCE-ZEROS-TRUSTED can survive a careless fixture (F4).
- `t_wal_trunc_durable`'s new second run can fail, as U8 says.

## 5. Mechanics
- The script (sha256 `e7a19a5c…f51dd706`) prints `S-UPSILON: 42 edits applied` on the base and gives the committed file byte for byte. sha256: base `ec13a69ae00b50485c25f55301cf66f725722576aeeed21c143bf672e057bd6d`, tip `50d738ec293c0a8b81c9be65cb0c0a3769ac6a763db0fe6ae331e3c64851faf0`, 2140 lines. Numstat `57 30`, one file.
- The card's blocks equal the script's 42 pairs, except edit 1 (F6).
- **Acceptance 1 fails as the card stands:** it prints `0`, rc 1 (F6). Lines 2 to 6 pass, rc 0: `mutants: six, …`, `mutants: four, …`, `numstat: ok`, `diff: the edits exactly`, `scope: ok`.

## Findings, all for the rework
- **S-UPSILON-F1** (precedes A-5-D's gate). Row I-LATCH, `t_damaged_child`: "and, for the gated operations, which hold it, the page's parent", each to answer XX001 with no latch requested of the named page. An insert has released the parent once the damaged page is safe (§6.2), a delete at every inner page. So the parent is latched again and the descent ends at `H`, as §5.3's own "Left open" says.
  - *My run* on merged code (36b96745, height 4, `H` 8, the damaged page at depth 2 and at depth 3): an insert and a delete through the reference answer 53200 and mark; a read answers 53200 and marks nothing; a sweep step through it waits for its own latch, which is the case the new look refuses.
  - *The author's run* on the A-5-D prototype (`t_damaged_child-parent.log`, read): 80 insert and delete cases, all 53200; the sweep steps all XX001.
  - *Beside the reference the clause fails for a sweep step too.* It releases the pages above `P` before it takes `R` (§10.4 step 1), and a delete then holds `P` and the leaf only. When `P` names its own parent as the neighbour, my run gives XX001 for both, but from the pack or the leaf decoder, after the parent was latched. The hook of the row would fire on a correct build.
  - *So the text should say:* the parent is a case only for a sweep step that descends through the reference, which holds its whole path. For an insert and a delete through it, 53200 with the mark. For the parent as a neighbour, XX001 with the hook's clause on the named page lifted, or no case.
- **S-UPSILON-F2** (precedes A-7d). Row I-BOOT-DURABLE says "the rest of the valid end's segment zeroed and synced, every other segment at or above the valid end but the start segment removed", and §12.5 says step 5 "zeroes the valid end's segment in place and removes others whole". When the valid end is a segment's first LSN, that reads as keeping the segment, which is mutant SEG-UNPROVEN-KEPT and loses acked commits. Say: the segment is zeroed only if the valid end lies past its first LSN or it is the opened meta's start segment. §14 step 5's own order, "zero … the segment file that holds it", then "remove every …", deserves the same words.
- **S-UPSILON-F3** (precedes A-7d). `t_sync_fail_restart` (d), second run: with the valid end at the made segment's first LSN, the boot meta starts in that segment. Under SEG-UNPROVEN-KEPT the next open finds its start segment missing and fails with XX001. It does not stop cleanly, as the row says of both runs. The mutant is still caught.
- **S-UPSILON-F4** (precedes A-7d). `t_sync_fail_restart` (b): the eviction must land on a slot of a page that the open does not read (neither step 2 nor pass 2), so that amcheck finds it, or the test must assert which meta opened. Otherwise, under FENCE-ZEROS-TRUSTED, image `k` fails at open, step 4a falls back to meta `k−1` with proof, every commit is there, and the mutant survives.
- **S-UPSILON-F5** (precedes A-7d). The residual names only the loss of both copies of the boot meta. The same hole also fails the proof when the boot meta's image fails at open: the read-write open refuses a store it could have recovered (XX001), and an explicit rollback loses the commits past the hole, with a report. §12.4's *Why* says this of the neighbouring case. Also, "Nobody was acked for them" holds for `synchronous_commit=on` only.
- **S-UPSILON-F6** (the orchestrator, with the rework; no commit). The card in `cards/` has "Status: ready 7.30" and "ready 7.31" in edit 1 and in Acceptance 1, where the author's draft, the script and the document have "draft". The copy into `cards/` changed three lines. Restore them; with "draft" the line matches.
- NIT: an LPID without a map position exists only where `2^56 · fanout` is below 2^64, so `t_damaged_child` needs a test fanout below 256 for that case. The row does not say so.

## What the next cards must know
- **A-5-D:** build the rule as §5.3 has it; do not compare released pages. Take the row's parent clause from the rework.
- **A-7b:** S4 is the merged `sweep_step` over `SweepPos`; the slot count comes from the metas; what a directory change does with an entry naming a directory page it holds is yours.
- **A-7c:** step 3 stays a `sync_all` before step 4 at a boot checkpoint, since the fence rests on it; the look for a segment is inside its turn.
- **A-7d:** the rules can be built on as they stand, with F2's reading of the valid end's segment. The fence comes after steps 1 to 3b and before the first other write, `set_len` included.

## Not run
No mutant, no test of `t_sync_fail_restart` or of an open: none exists. A-6c's branch was read, not built. ENV-SYNCFAIL-1's 80 of 580 is its author's run. In my own test the lines for keys that missed the damaged reference show nothing, and are not cited.
