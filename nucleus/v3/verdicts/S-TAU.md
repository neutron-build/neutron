Card: S-TAU
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate for spec card S-TAU. This agent wrote neither the card, its script nor the text.
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: d610fa70519cd78b7440bb8749977ff583c27246
Mutants: spec card, so none was run. The twelve new mutants were judged by reading: each is defined once, on the row it belongs to (point 5)
Followups: S-TAU-F1, S-TAU-F2, S-TAU-F3, S-TAU-F4, S-TAU-F5

## Verdict in brief
**MERGE-WITH-FOLLOWUPS.** I found no sentence in the 68 edits that is false of the merged code or that lets a build lose data or hang. Five places are incomplete; they are the follow-ups. All of this is by reading: no code was changed or mutated, and A-4c, A-4c-B, A-5 (since merged) and A-6c were read on their branches, not run.

## Gate run
- **Extract** by the GATE-PROMPT procedure; scaffold id `36b96745e54108a6483b6a17068b4055bd11037f`; no EXTRACT FAILED.
- **Run 3, the gate result,** in the `gate` slot, `CPUWeight=10000`, 4 jobs, on a shared host, 03:28 to at most 04:44 MST:
  `fresh-gate: commit d610fa70519cd78b7440bb8749977ff583c27246` / `fresh-gate: base 36b96745e54108a6483b6a17068b4055bd11037f` / `fresh-gate: checks passed (5217 files hashed in 6.37 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0`, shell rc 0. stderr: `sh: 0: getcwd() failed: No such file or directory`.
- **Runs 1 and 2 are no gate results.** The harness's two-hour limit on background commands, slot wait included, killed both. Their extract was of scaffold `b861262cd4e63591549b4ba2aeb9729cc7d20374`. Run 1 died inside the test step, run 2 after `STEP test EXIT=0`. Neither shows a failed test. The target directory was kept between the runs.
- **The scaffold moved** from b861262c to 36b96745 during the gate (A-4b-C, A-4b-C-B, A-5, C-4-0e). Nothing under `nucleus/v3/docs` changed.

## 1. Edit 20 (and 17, 18, 37): a panic that holds nothing
- **Merged code.** `TableGuard` (`src/buf/pool.rs`) and `FreesetGuard` (`src/buf/lpids.rs`) mark before the mutex is released and broadcast after. Under the gate's mutex, a latch's internal mutex and a map cell's mutex I saw no production code that can panic; the hooks there are test-only. So "unless nothing that runs under that mutex can panic" holds for them.
- **A-4c (5b3818bf).** It adds the mark to the latch wait's predicate, withdraws the waiter on it, and its broadcast reaches every latch queue.
- **A-6c (3dc9f375).** `StopOnDrop` stops the writer when a write or a sync panics, and wakes the waiters even if `queue` is poisoned.
- **Unbuilt, as the card says:** the last clause, a panic that leaves a call with no mark made. An example is a panic in the ts source under A-6c's `order`. Row S-TAU-CODE-1 carries it.

## 2. Edits 65 to 68: makings and renames take turns
- **The order of S-SIGMA-F9 is excluded.** C's failed `wal/` sync ends its turn in an error, so A's making is either finished with its own sync before it, or never begun.
- **Who syncs `wal/`.** In nucleus-store: `ensure_segment` and `recycle_below`. By the spec §14 step 5 does too, before the writer exists. I found no third call while the writer lives.
- **No ring found.** A-6c takes the turn (`handles`) with none of `order`, `section` and `queue` held; an appender with a full buffer writes flights before it takes `order`; step 6 holds no gate.
- **Merged `recycle_below` plans every target before its first rename**, so A-7c must rework it, as T17 says.
- **Incomplete (F1).** The text puts the rename's choice of target inside its turn, but not a making's look for its segment. A look made before the turn can miss a segment that a rename then puts there; the making then meets AlreadyExists and a healthy store stops. No data is lost. A-6c looks under `handles`, so it is right already.

## 3. Edits 59, 63, 64: the kind before the latch
- **No tree page passes the look**, except by the race that edit 64 names. I found no holder of an Overflow page that waits for a tree page's latch.
- **It can be built.** `FrameMeta.freed` already mirrors a content flag under the table's lock; the kind is one more field.
- **The fixtures agree** with the kills in card A-5-B.
- **Incomplete (F2).** The open race is worded for a page of another chain. A free whose damaged chain turns back to a page of its own that it has already freed can meet the same free-and-remake.
- **Incomplete (F5).** "One case is left open" is true of damaged chains, which its paragraph speaks of. A damaged *inner page* is another case, older than this card and nowhere in §5.3: verdict A-5 (249d77e4, F2) reproduced an insert and a delete that wait for ever for their own latch, because an inner page names one they hold. The edits neither make that hang nor claim to close it, so it is no REWORK here.

## 4. The sweep, pack, restart, height and tracker edits
- **23 to 28** agree with `src/btree/sweep.rs`: keys are read before the deletion; an empty `L`, an empty `R`; the separator as position; "tree end"; the pages above `P` released before `R`; the junction's leaf.
- **13, 15, 16** agree with `pack.rs` and `delete.rs`.
- **5 and 6.** One hooked round still judges RESTART-KEEPS-EMPTY-MAPLEAF if the second plan's LPIDs lie under `h + 1` MapLeafs of their own. The merged fixture lays them out so; the text no longer asks it (F3).
- **7 and 8.** V keeps `H + 1` levels: one leaf step does not change its height.
- **11.** True of the plan. NIT: when a path change shrinks the plan after a restart, the operation may hold more pins than the LPIDs it then takes, still within `h + 2`.
- **4 and 35** agree with A-4c-B's tracker (9d0bd8ad).
- **31** is what `advance_epoch` does: it refuses before it opens the list.
- **The rest** (creation's `page_size`, §13 step 2's lead-in, §14 step 4a and its table row, the read-error and malformed fixtures, the three fixtures with an earlier batch) I read against the text around them. No contradiction found.
- NIT: §15.1's S4, the stand-in sweep step, is defined with no token, while edit 7 has V's token keep its position on A-7b's S4 row (F4).

## 5. The twelve mutants and the counts
- Each is defined once and sits on the rows the checker expects. The author's checker, which I ran, prints `183 rows; 326 mutants; 25 judged only on Phase B cards; 49 invariants; 58 tests` and `OK`; Acceptance line 2 prints `mutants: twelve, each judged once`. I wrote no second counter.
- PRE-WRITE-CHECK-MISSING agrees with the merged `poison_stops_eviction_write`.
- ACK-AFTER-STOP: A-6c's `wal_writer_errors` asks for a commit at 50 with `durable_end` at 100 after the stop, and wants the error. The mutant returns `Ok` there.
- DURABLE-COUNTS-LATE-BYTES: A-6c's race env makes durable what the file held when the sync started, and the ack is checked against that image. It can show the mutant; I did not run it.

## 6. The findings the card closes
- **Closed by the text,** each compared with its verdict: S-RHO-F1, F2; S-KAPPA-F1 (a) to (d), F2 (a), (c); S-LAMBDA-F1, F2, F3 (a), (b); S-IOTA-F2; S-PI-F1; S-MU-F1 F-4, F-6, F-7; S-SIGMA-F3, F6, F8, F9.
- **Already in the text before this card:** S-IOTA-F3, S-IOTA-F4 (a), (b); S-MU-F1 F-12; what was left of S-ETA-F6.
- **A-4b, A-4b-B, A-7a:** A-4b SF-2, SF-4 to SF-7 and A-4b-B SF-1 to SF-5, SF-8 are closed. A-4b SF-3 is S-SIGMA's; A-4b-B SF-9 is a rule for card authors. A-7a SF-2 is closed on row A-3c of `t_epoch_reserve_two_exhausters`; its SF-1, SF-3 and SF-4 are not findings of the spec.
- **"Sentences judged and left":** I agree with the list. S-LAMBDA's G-1 is a change of rule and belongs to A-7d's author.
- **Not taken, and said so:** S-IOTA-F1, S-XI-F3, S-SIGMA-F10 (card S-UPSILON).

## 7. Mechanics
- The script (sha256 `7843ee5a…a450803`) prints `S-TAU: 68 edits applied` on the base and gives the committed file byte for byte. The card's blocks equal the script's 68 pairs.
- sha256: base `3cc0a1c2d94b751858eebde68aebd5d2a77548372aa200acecb069185a5c58da`, tip `ec13a69ae00b50485c25f55301cf66f725722576aeeed21c143bf672e057bd6d`, 2113 lines. Numstat `69 54`, one file.
- Acceptance 1 to 5, each rc 0: `1`; `mutants: twelve, each judged once`; `numstat: ok`; `diff: the edits exactly`; `scope: ok`.

## Follow-ups
- **S-TAU-F1** (next S-STORE card, before A-7c is cut). §12.4 "The stop": before "A rename chooses its target inside its turn" add: "A making looks for the segment inside its turn, since a rename before it may have put the segment there."
- **S-TAU-F2** (next S-STORE card; before A-5-C is gated). §5.3, after "One case is left open": the race also covers a page of the chain's own that this free has already freed and another thread has made again as a tree page.
- **S-TAU-F3** (next S-STORE card; blocks nothing). §5.4, `t_alloc_restart_progress`'s pool-floor variant: say again that the second plan's LPIDs lie under `h + 1` MapLeafs of their own, which the merged fixture does.
- **S-TAU-F4** (card A-7b, before it is cut). Give §15.1's S4 a resume token, or say on A-7b's row what stands for V's token there.

- **S-TAU-F5** (next S-STORE card, with or before the card for A-5-F2, and before A-7d). §5.3 and §5.4: say what a descent does when an inner page names a page the thread holds, or one above it. By reading, comparing only the pages still held is not enough. Under coupling a descent may already have released the page above; another descent then holds that page and waits for the damaged one, while this one waits for that page. The comparison must cover the whole path, released pages included, or the child's level must be looked at before the latch, as the kind is for a chain.

## What the next cards must know
- **A-5-B:** the kind beside `freed` in `FrameMeta`; the look between the pin and the latch; its Touch only grows by `src/buf/table.rs`, `pool.rs`, `frame.rs`.
- **A-5-C:** the same look in `free`; the look refuses the own leaf too, so LEAF-UNCHECKED survives unless the check or the mutant goes; F2; and verdict A-5's "For A-5-B and A-5-C".
- **A-6c-B:** makings already keep the turn; keep the look, the making and the `wal/` sync in one hold of `handles`.
- **A-7b:** (c)'s sweep over V before and after the raise; F4.
- **A-7c:** renames take the writer's turn, choose the target inside it, and set `failed`; step 1's start segment goes through the same path; WAL-DIR-TURN-SKIPPED; S-TAU-CODE-1 if no earlier card takes it.
- **A-7d:** fixture (e) as reworded; the forged record at or above meta `k`'s `wal_start_lsn`; S-UPSILON and S-IOTA-F1 come first.

## Not run
No mutant and no test of my own. The branches of A-4c, A-4c-B, A-5 and A-6c were read, not built. The cost of the kind look is UNMEASURED. S-UPSILON was not looked at.
