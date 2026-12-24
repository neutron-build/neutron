Card: S-SIGMA
Class: spec
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the second independent P gate for spec card S-SIGMA, on its rework 1. This agent wrote neither the card, its script nor the text, and is not the first gate (verdict 0af709d3) or the orchestrator.
Date: 2026-12-23
Gate-exit: GATE EXIT=0
Commit: e51f7b4ff0b8799fc3e100d82f0a37e1c1b973fe
Mutants: spec card, adds no mutant. One build was run as the counterexample to R1, card A-6c's writer before its implementer's repair (a segment's making that failed is run again) -> a commit acked `On` over a failed `sync_all` at execution 28 of 100,000 (PCT 3); the repaired writer -> none in 200,000. Judged by reading: ACK-OVER-HOLE -> excluded by the new "One sync at a time" | SYNC-TO-THE-POSITION, TWO-SYNCS -> still excluded
Followups: S-SIGMA-F7, S-SIGMA-F8

## Verdict in brief
**REWORK, for one sentence of §12.4 "The stop"** (R1 below, with its text). It allows a late step that can lose an acked commit. It is the first gate's own text, which the author took over; the author's change to it is right. The first gate's R1 and R3, and its F2 and F4, are closed.

**What stands from the first gate** (0af709d3): its points 1 to 6 on D1, the delete's coupling, the page body, the comparison, the replace and the other sentences. `git diff 0af709d3 e51f7b4f` touches six lines of `docs/S-STORE.md` and nothing else: §6.7 "Format" and "Building", §12.4's two bullets, and the Changelog's "Chains" and "The WAL writer". I did not judge the rest again.

## Rework
**R1, §12.4 "The stop": a late thread may make again a segment whose making failed.** The bullet counts "the making of the write's segment" into a write's one step, and lets a thread that looked before the stop finish that step. But the making is not private to one batch, as a write is: two batches that lie in one new segment both need it. So the premise that a making which fails "can be finished by nobody else" is not a fact, and the permission allows the harm:
1. B claims the lower batch of a new segment and looks: no stop.
2. A claims the next batch, looks, makes the segment, and its `sync_all` fails. A has not set the stop yet.
3. B finishes its one step: it makes the segment again. This `sync_all` succeeds, though it may not cover what the first one lost (§9.2 "Why the WAL path"). B writes.
4. B looks, syncs, reads the frontier with the stop still unset, and acks its `On` commit. A power cut that loses the segment's directory entry then ends the walk cleanly at the hop, and the acked commit is gone without detection.

B made every look the bullet asks for. If A sets the stop earlier, nothing is acked, but B has still written into a segment whose length may not be durable. After a power cut a read-write open can then report damage (XX001, §12.5 "Short segments").

This happened: A-6c's prototype did it, and its implementer repaired it (`Handles.failed`; its NOTES, "FAULT 2"). They had not reproduced the ack. I ran both writers under A-4c0's harness on two batches in one new segment, the first `sync_all` failing:

| Writer | Segment made twice | Acked `On` after the failure |
|---|---|---|
| before the repair | execution 3 (PCT 3), 1 (PCT 4) | execution 28 (PCT 3), 130 (PCT 4) |
| as repaired | none in 100,000 at each depth | none in 100,000 at each depth |

The ack shows only once the test's `sync_data` does not yield. PCT demotes a yielding thread below the failing one, so with the yield 200,000 executions showed none.

§9.2 names only a failed `sync_data` as never retried, and §12.5 asks for a segment "`sync_all`'d", which B's is. So the meaning is not settled elsewhere, and this is not a follow-up. Replace "what the step moves acks nobody, and a reservation made after the stop is never written." by:

> what the step moves acks nobody, and a reservation made after the stop is never written. The making of a segment is the exception, since every batch that lies in the segment waits for the same one: a making that ended in an error or a panic is never run again, neither by a thread that looked before the stop nor by one that waited while it ran, and also not before the stop is set, because a second `sync_all` may succeed over what the first one lost (§9.2 "Why the WAL path"). Such a thread returns the error and writes nothing into that segment.

In the Changelog, "and a thread that looked before the stop may finish its one step." becomes "and a thread that looked before the stop may finish its one step, but never makes again a segment whose making failed."

Each old text occurs once in e51f7b4f's file (`rework.py`). Card A-6c's branch already does this: `usable` reads `failed` under the lock that the making holds. The card's hashes and S-TAU's base hash change; the numstat stays `25 15`.

## Gate run
- **Extract** by the GATE-PROMPT procedure; scaffold id `f2426f789a65b7798a7f60ec70bdea971237111d`; no EXTRACT FAILED.
- **Run**, once. A first request waited about 65 minutes for a `cargo` slot, never started and was withdrawn; the second waited in both slots with a run-once lock. `CPUWeight=10000`, 4 jobs, target `~/.cache/nv3-target/gate-S-SIGMA-2`:
  `fresh-gate: commit e51f7b4ff0b8799fc3e100d82f0a37e1c1b973fe` / `fresh-gate: base f2426f789a65b7798a7f60ec70bdea971237111d` / `fresh-gate: checks passed (5217 files hashed in 3.18 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0`, shell rc 0. stderr: `sh: 0: getcwd() failed: No such file or directory`.
- **Host smoke:** none.

## 1. The first gate's R1, "One sync at a time": true
- **Any order of batches.** `written_end` is a contiguous prefix, so every record that ends at or below it is written. After the sync, all of `[durable_end, written_end)` is durable. A commit above it, written or not, needs a later sync, because the sync raises `durable_end` to nothing higher.
- **A chunked transaction:** its `CommitMarker` is the record, and its chunks lie below it.
- **`off` commits.** The sentence says what a sync covers, not what an ack waits for, so it does not touch their ack at `written_end`.
- **An earlier boot's bytes.** `durable_end` starts at the walk's start and `written_end` at the valid end, so the first sync takes in every segment the walk accepted (I-BOOT-DURABLE).

## 2. The first gate's R2, "The stop": true but for R1 above
- **The looks** are A-6c's: `admit`, `write_ready` before each `write_at` with its `usable`, and `sync_ready` before each `sync_data`.
- **A late write** can raise `written_end` only over bytes that were written, and a stopped writer acks nobody.
- **A late sync** cannot follow a failed sync of the same file, since one sync runs at a time and a failed one stays the last.
- **A late making of another segment** leaves what a crash during a making leaves. The walk ends there or before it.
- **"A reservation made after the stop is never written"** holds: a write of it must look after it was reserved.
- **§9.2 item 5** agrees. It lets a write complete whose thread checked the mark before it was made; the bullet says how far that step reaches, and a build that looks again after the making keeps both. For a making that another thread failed, item 5 says nothing, which is why R1 is needed.

## 3. The first gate's R3, F4 and F2: true
- **Lengths and first LPID 0.** As A-5's ruling 2, on a read, a compare and a free alike. `u32::MAX` full pages is the bound, so the largest `index` is 2^32 − 2.
- **The tail** is written as zero and not checked. A non-zero tail is therefore no malformed page in §3.1's sense.
- **The entry's own leaf.** A compare and a free hold it and refuse it before the latch. A reader without the leaf's latch meets a wrong kind, so XX001 holds there too.
- **First LPID 0 until the build sets it.** The cell is placed and set under one hold of the leaf's latch and of the shared gate, a split's new page included. No flip can fall between, and the leaf's epoch-`k` content was copied before the cell went in, so image `k` cannot hold the 0. The leaf is pinned and latched, so nothing evicts it. After an error or a panic the mark comes first, and every later latch acquisition checks it.
- **Another page the thread holds.** A chain cannot name a MapLeaf, which has no LPID. It can name a chain page that the thread still holds, if a build latches the next page before it releases the last one: F7. It can also name a page that another thread holds while that thread waits for this leaf: F8.

## 4. Mechanics
- Script sha256 `1e56bb10…3799`, base `0101639d…742b`, tip `d0032880…904f`: as the card says. On the base it printed `S-SIGMA: 28 edits applied`, and the result is byte-identical (`cmp`) to the tip's file. All 28 Old/New pairs of the card equal the script's `EDITS`.
- Acceptance lines 1 to 5 in the clean worktree: `1`; `1`; `numstat: ok`; `diff: the edits exactly`; `scope: ok`. Line 6 is the fresh gate.
- The rework's own numstat is `6 6`. The Changelog says what the edits do, but for R1's words.

## Follow-ups
- **S-SIGMA-F7** (S-TAU; may ride with the rework). §6.7 "Format" refuses before the latch only a chain that names the entry's leaf. §5.4 lets a compare or a free hold two chain pages, and one that latches the next page while it holds the last would wait for itself where a `next` names that page. §5.3 "No recursive latch" already forbids this, and A-5-B and A-5-C hold one chain page at a time, so the meaning is not in doubt. After "the entry's own leaf" in the last sentence of "Format", add: "or a chain page the thread still holds latched".
- **S-SIGMA-F8** (cards A-5-B and A-5-C, and the next S-STORE card). A-5-B's open point 4 found no cycle for a chain that names a live page of a tree. There is one: the chain names an inner page `P` above its own leaf `L`. A descent holds `P` and waits for `L`; the compare or free holds `L` and latches `P` to read its kind. Both wait for ever, and XX001 is never raised. Such a page has passed §3.3, so it takes an engine fault, not a device's, and this blocks nothing. Found by reading, not run. Rule it: a kind check that needs no blocking latch, or a stated residual in §5.3's "Why latching cannot deadlock".

NIT: the Changelog's "refused before that page is latched" is true of a compare and a free; a reader finds the wrong kind instead.
