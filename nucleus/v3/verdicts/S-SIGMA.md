Card: S-SIGMA
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the third independent P gate for spec card S-SIGMA, on its rework 2. This agent wrote neither the card, its script nor the text, and is neither of the two earlier gates (verdicts 0af709d3, 76ab1a2a) nor the orchestrator.
Date: 2026-12-23
Gate-exit: GATE EXIT=0
Commit: 1388dfaec443330a922ec790e1027597c113bcfb
Mutants: spec card, adds no mutant, and none was run. Judged by reading: ACK-OVER-HOLE, and a segment's making run again after it failed -> excluded by §12.4's text
Followups: S-SIGMA-F1, S-SIGMA-F3, S-SIGMA-F5, S-SIGMA-F6, S-SIGMA-F8, S-SIGMA-F9, S-SIGMA-F10

## Verdict in brief
**MERGE-WITH-FOLLOWUPS.** Rework 2 closes R1 of verdict 76ab1a2a, and F7. No sentence of the four changed lines is false. One order that loses an acked commit is still not excluded: two segments made at the same time, which share the directory `wal/` (S-SIGMA-F9). The writer on card A-6c's branch excludes it.

**Why F9 is not a REWORK.** R1 was an order in which the bullet let a late thread repeat a making that had failed. F9's order uses no permission of the bullet: the stop is unset until after the ack, and no making is run twice. It is a rule the text does not have, and draft 7.28 did not have it either. The only writer built so far is already stricter. F9 must be ruled in the next S-STORE card (S-TAU), and before card A-7c adds the recycling rename.

**What stands.** What the verdicts 0af709d3 and 76ab1a2a found right. `git diff 76ab1a2a 1388dfae` changes four lines of `docs/S-STORE.md` and nothing else: §6.7 "Format", §12.4 "The stop", and two Changelog clauses. I did not judge the rest again.

## Gate run
- **Extract** by the GATE-PROMPT procedure; scaffold id `caba5b8453a82cc3eb075ae6c18517274d4bf26b`; no EXTRACT FAILED.
- **Run**, once, in the `prio` slot, `CPUWeight=10000`, 4 jobs, target `~/.cache/nv3-target/gate-S-SIGMA-3`, on a shared host:
  `fresh-gate: commit 1388dfaec443330a922ec790e1027597c113bcfb` / `fresh-gate: base caba5b8453a82cc3eb075ae6c18517274d4bf26b` / `fresh-gate: checks passed (5217 files hashed in 6.12 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0`, shell rc 0. stderr: `sh: 0: getcwd() failed: No such file or directory`.
- **Host smoke:** none.

## 1. §12.4 "The stop"
**The changed sentences are true, and close R1.** A segment has one making, "the same one" for every batch in it. If it ended in an error or a panic, a thread that looked before the stop, one that waited, and one that comes before the stop is set all return the error. So no batch of that segment is written, `written_end` cannot pass the segment's first LSN, and no `On` commit in it or behind it is acked.
- **"in that boot"** is right. By §12.5 "Short segments" a later boot's writer makes a segment durable itself unless an accepted record shows it durable, so "never" alone would forbid what §12.5 asks. What it leaves open is older than this card: F10.
- **§9.2.** Item 5 lets a write complete whose thread checked the mark before it was made; the exception only narrows that. "Why the WAL path" speaks of `sync_data`; the bullet extends its reason to `sync_all`. The list of poisoning failures already names a segment's creation, preallocation and directory sync.
- **§12.2 and §12.6.** A hop's `SegmentEnd` lies in the old segment and its record in the new one. If the new one's making fails, the record is not written, and the walk ends at the hop. §12.6's terms are taken at reservation and do not depend on a making.
- **A-6c as built** (tip 3dc9f375). `usable` makes a segment under the `handles` lock and reads `failed` first, so a waiter gets the error. `failed` covers every segment, not only the one that failed, and `syncable` reads it too. This is stricter than the text. An error that is no `Env` error leaves `failed` unset, but `ensure_segment` returns such an error only for its arguments, before any I/O.
- **A making whose thread died.** With unwinding, a panic poisons `handles`, so every later `usable` and `syncable` fails, and `guarded` sets the stop. With aborting panics the process is gone. On wasm32 a trap leaves the lock held, and §9.2 item 6 stops the handle. I found no fourth case.
- **A segment made ahead of its first batch.** A-6c never does this. The text covers it: the rule is about the segment's making, whoever ran it, and §9.2 makes its failure a poison.
- **A walk-accepted segment** that this boot syncs while another thread makes it: this cannot happen in the store, since the boot checkpoint syncs those bytes before any append (§12.4 "After recovery").

**The order that is left** (found by reading, not run). A making ends with a sync of `wal/`, which every segment shares:
1. A looks, makes segment 2, and its `sync_all` returns. A has not synced `wal/` yet.
2. C looks, makes segment 3, and its sync of `wal/` fails. The failure may have lost segment 2's entry as well. C has not set the stop yet.
3. A syncs `wal/`. This succeeds over what C's sync lost, the premise the bullet itself states. A's making has ended without an error.
4. A writes, syncs, reads the frontier with the stop still unset, and acks its `On` commit. Then C sets the stop.
5. A power cut loses segment 2's entry. The walk ends cleanly at the hop, and the acked commit is gone without detection.

Every sentence of the bullet is obeyed: segment 2's making never failed, and segment 3's is not run again. §12.4 allows more than one batch in flight, and nothing says that makings run one at a time. With writers alone, step 2 needs most of a segment in flight, which R-1-memory's 16 MiB `W_buf` allows at `wal_seg_size` 8 MiB. Checkpoint step 6's recycling rename takes C's part with no such need: it syncs `wal/` too (§12.1), and the append position's segment may still be unmade.

## 2. §6.7 "Format": true
- A sound chain never names a page twice, so a page the thread still holds is always damage, and XX001 is right.
- §5.4 lets a compare or a free hold two chain pages, so without the phrase a build that latches the next page before it releases the last could wait for itself. The phrase carries §5.3 "No recursive latch" to that case.
- A chain page already released falls under the sentence before it: its `index`, or its kind once freed, disagrees, so the walk ends in XX001.
- A page that another thread holds is F8, which stays open.

## 3. The Changelog: true
- "a compare or a free refuses a chain that names its entry's own leaf before it latches that page" is what "Format" says.
- "but never makes again a segment whose making failed" is what "The stop" says.

## 4. Mechanics
- Script sha256 `fde2e05b…eae2`, base `0101639d…742b`, tip `3cc0a1c2…58da`: as the card says. On the base it printed `S-SIGMA: 28 edits applied`, and the result is byte-identical (`cmp`) to the tip's file. All 28 Old/New pairs of the card equal the script's `EDITS`.
- Numstat `25 15` for base to tip, `4 4` for the rework.
- Acceptance lines 1 to 5 in the clean worktree: `1`; `1`; `numstat: ok`; `diff: the edits exactly`; `scope: ok`. Line 6 is the fresh gate.
- The scaffold moved from the merge base f2426f78 to caba5b84 in `nucleus-exec`, `nucleus-exec-testkit` and `verdicts/` only, so no spec text moved under the card.

## Follow-ups
**Closed by the text:** S-SIGMA-F2 and S-SIGMA-F4 (rework 1), S-SIGMA-F7 (rework 2).

**Still open, with rows:**
- **S-SIGMA-F1** (card A-7d, or the spec card before it). How replay handles a superseding op on a chain-bearing entry, and that a compare which found a difference is not repeated.
- **S-SIGMA-F3** (S-TAU). Register mutants for the new rules on Phase A rows.
- **S-SIGMA-F5** (next plan card). PLAN §9's row A-6c names A-4c0 and I-WAL-TS-ORDER.
- **S-SIGMA-F6** (S-TAU). `t_ack_prefix`, `t_wal_chain_crash` and `t_ckpt_sync_prefix` need an earlier batch, written and not yet synced, in batch 2's segment.
- **S-SIGMA-F8** (S-TAU, cards A-5-B and A-5-C). A damaged chain that names an inner page above its own leaf can deadlock with a descent, before its kind is read.

**New:**
- **S-SIGMA-F9** (S-TAU; card A-7c obeys it). The order in point 1: a failed sync of `wal/` in one segment's making, or in step 6's recycling rename, can lose the entry of another segment whose own making then ends without an error. Proposed text, after "Such a thread returns the error and writes nothing into that segment.": "Every making, and every recycling rename (§12.1), syncs the one `wal/` directory, so they run one at a time, and once one has failed, none is begun in that boot, of that segment or of another." A-6c's `handles` lock and `failed` already do this for makings. A-7c must bring step 6's renames under the same rule.
- **S-SIGMA-F10** (the next S-STORE card, to rule). Older than this card, and its "in that boot" keeps it: a process whose making failed stops, and the next boot, with no power cut between, finds the segment in the page cache at the valid end. By §12.5 it makes the segment durable itself, but its sync may succeed over what the first process's sync lost, as the bullet's own reason says. It then acks commits there, and a power cut can lose them, though not silently while the boot meta survives: its start segment is then missing (I-WAL-START, XX001). Either the boot removes such a segment, which holds no accepted record, and creates it afresh, or §12.5 states the residual.

NIT: the Changelog's "Chains" clause names only the entry's own leaf, not the chain page still held.
NIT: "Format" says a compare or a free refuses before the latch; a reader that latches the next chain page before it releases the last needs the same care, which §5.3 "No recursive latch" already asks.
