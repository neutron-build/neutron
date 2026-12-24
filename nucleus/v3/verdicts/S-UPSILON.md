Card: S-UPSILON
Class: spec
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate for spec card S-UPSILON on its rework 1. This agent wrote neither the card, its script nor the text, and is not the first gate.
Date: 2026-12-24
Gate-exit: GATE EXIT=0
Commit: 9f0c1152098fc155d5a6c71290e98cc9e1692a22
Mutants: CHILD-NAME-UNCHECKED -> gate_mini (XX000, marked), CHILD-HELD-UNCHECKED -> gate_mini (hook), CHILD-LOOK-AFTER-LATCH -> gate_mini (hook), CHILD-FREED-SERVED -> t_damaged_child_freed_after_the_look; all on the A-5-D prototype, in the gate's own test. The six of t_sync_fail_restart were judged by reading: no code exists
Followups: none

## Verdict in brief
**MERGE.** The rework closes S-UPSILON-F1 to F6 and changes no rule. The subject is `git diff 8b2a60ff 9f0c1152`; what the first verdict (`8b2a60ff`) found right and this diff does not touch stands, and was not judged again.

## Gate run
- **Extract** by the GATE-PROMPT procedure; scaffold id `df137e41ec5c9e5c7aae01ea23c547486863f61e`; no EXTRACT FAILED.
- **Run**, one, in the `gate` slot, `CPUWeight=10000`, 4 jobs, shared host, queued 06:59, ended 08:07 MST:
  `fresh-gate: commit 9f0c1152098fc155d5a6c71290e98cc9e1692a22` / `fresh-gate: base df137e41ec5c9e5c7aae01ea23c547486863f61e` / `fresh-gate: checks passed (5219 files hashed in 5.32 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP relbuild EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface-selftest EXIT=0` / `STEP api-surface EXIT=0` / `GATE EXIT=0`. Literal last line: `GATE EXIT=0`, rc 0. stderr: `sh: 0: getcwd() failed: No such file or directory`.
- The scaffold moved to `9c7dcbe12fa0514c57955a5e553552f348ec2ddf` during the run.

## 1. F1: `t_damaged_child` and §5.3 *Held*: closed
- **By reading** `descend`, `delete.rs`, `sweep.rs` and `read.rs`: an insert lets its ancestors go once the latched child is safe; a delete lets the parent of an inner page go always; a sweep step's descent lets nothing go, and then drops what lies above `P` before it takes `R`; a reader holds one page. *Held* says that.
- **My run**, on the A-5-D prototype (A-5 `249d77e4` plus its patch, sha256 `96544bd6…`), height 4, page size 4096, map fanout 4, hot and cold, the damaged page at depths 2 and 3 naming its parent, 192 cases:

| Writer | Page has room | Parent has room | Answer, and the mark |
|---|---|---|---|
| insert | yes | yes | 53200 (24 of 24) |
| insert | yes | no | XX001 (24 of 24) |
| insert | no | yes | XX001 (24 of 24) |
| insert | no | no | XX001 (24 of 24) |
| delete | any | any | 53200 (96 of 96) |

  So the author's claim, made by reading only, holds as the row words it.
- **A correct build can pass the row.** Over all 14 references, the prototype answers XX001 for the null LPID, the least one past the map, a freed resident page, an Overflow page and the page itself, for each of the row's calls; the read marks nothing, the others mark, and the hook never fires. The parent gives 53200 for the read (unmarked), the insert and the delete, and XX001 for the sweep steps and for a delete that packs beside it.
- **Each mutant still fails it:** CHILD-NAME-UNCHECKED gives XX000 and a mark, the read included; CHILD-HELD-UNCHECKED meets the hook at the page itself and at the sweep step's parent; CHILD-LOOK-AFTER-LATCH meets it at the freed and the Overflow page in every call; CHILD-FREED-SERVED fails the race run.

## 2. F2: the truncation: closed
- §14 step 5, §12.5, row I-BOOT-DURABLE, row I-OPEN-TRUST and §14's WAL paragraph now say one thing. A segment that begins below the valid end holds an accepted record or is the start segment, so what is zeroed in place is always one shown durable.
- **Nothing needed is removed or zeroed:** the zeros begin at the valid end; the opened meta's start segment stays even when it begins there; the boot meta's start segment is made after the removal; a newer meta whose start goes was retired or unreadable (§12.5). After a fall-back, "the meta the open recovers from" is meta `k−1`, and its start segment is the one kept.
- **Nothing doubtful is kept:** an exact end or a `SegmentEnd` puts the valid end at the next segment's first LSN, and that file goes. If it is missing, no file holds the valid end, and "if one was" covers the sync.
- `t_wal_exact_segment_end`: under SEG-EXACT-NO-HOP the valid end is the next segment's first LSN, so "removes" is right.
- The four older sentences (START-SEG-SHORT-AS-END, `t_wal_start` (e), SHORT-READ-AS-END, `t_wal_short_read` (a)) are true as "zeroes or removes": the segments they speak of begin above the valid end and are removed. I searched the document for others and found none that disagrees; draft 7.9's Changelog entry records its own time.

## 3. F3 and F4: `t_sync_fail_restart`, by derivation: closed
- **(a)** The boot checkpoint's step 3 makes the rewritten meta `k` durable; the LOST copies of `k+1` leave `k−1`'s in their places, so `k` is selected, and its image was protected. The limit "before checkpoint `k+2`'s step 4" is needed, since that step writes over `k`. Under META-NOT-REWRITTEN the device holds `k−1` and `k−2`: never `k`, whatever follows.
- **(b)** The next open reads zeros, syncs, zeroes and syncs before its first eviction, so meta `k−1` is selected after the cut. Under FENCE-ZEROS-TRUSTED meta `k` is still on the device and is selected. The assertion on the meta kills it on any slot; amcheck does too where the eviction reached the device.
- **(c)** The correct fence makes meta 1 durable before any zero is written. In the named run FENCE-ONE-SYNC leaves zeros in both parities: XX001.
- **(d)** Run 1: the boot meta starts in the segment before the new name, the walk hops to a missing segment, and coverage passes: `Ok` without the commits. Run 2: the boot meta starts in the lost segment: XX001, start segment missing. A correct build removes the segment and makes it again in both.
- **(e)** With the hole past the first LSN the segment stays and its zeros are written again; with no append after, the device shows them. TRUNC-SKIPS-ZEROS leaves the intact record there.
- **(f)** Pass 2 ends before pass 1's end: 58030, having written no more than the fence and evictions, so the next open recovers all. PASS2-END-UNCHECKED returns `Ok` without the acked record.
- The lead-in's bounds, forms (a) to (e) and opens in which no sync fails, are right: (b)'s first open fails by its own sync, and (f) has no failed sync.

## 4. F5: the residual: whole
A walk crosses the hole only from a meta older than the boot meta. That takes the loss or unreadability of both its copies, or a failure of its image at open; an explicit rollback and a read-only salvage are the second case. Both are stated, with the right outcome: loss without detection, or a false refusal. A hole lies at or above the older meta's `wal_ckpt_end`, since step 1 synced what is below. The limit to `synchronous_commit=on` is right.

## 5. Mechanics
- The script (sha256 `57a7176f78e0fcf6ba03d1020bfc3149da5f9e8ed5080e6f3be3d5c9a992223f`) prints `S-UPSILON: 44 edits applied` on the Base's document and gives the committed one byte for byte. sha256: base `ec13a69ae00b50485c25f55301cf66f725722576aeeed21c143bf672e057bd6d`, tip `fb5df6fcaf739a4e3eb57fdddd1a1f5de14935036af378c363fcc5b85f329dc2`, 2140 lines. The card's 44 pairs equal the script's.
- Counts: the author's checker prints `186 rows; 336 mutants; 25 judged only on Phase B cards; 50 invariants; 60 tests` and `OK`; a counter of my own gives 336, 50 and 60, and a line count gives 186 rows.
- Acceptance lines 1 to 6, on a fresh `--no-local` clone: rc 0 each (`1`, `mutants: six, …`, `mutants: four, …`, `numstat: ok` for `58 31`, `diff: the edits exactly`, `scope: ok`). Line 7 is the fresh gate above. F6 is closed: line 1 matches.
- One file changed since the first verdict: `nucleus/v3/docs/S-STORE.md`, `9 9`.

## Findings
None that blocks, and no follow-up.
- NIT: §5.3 "Left open" says that a descent which turns back "ends at the height bound `H`". An insert whose damaged page or parent has no room is refused with XX001 instead, as *Held* implies and the row says.

## What the next cards must know
- **A-5-D:** the row can be built as it stands. In my run a sweep from the tree's start met the damaged reference by descent only on the leftmost path. Elsewhere a cascade's pack had moved the cells first, or the reference was met as a neighbour. The answer was still XX001, but CHILD-HELD-UNCHECKED met the hook in 4 of the 12 parent cases. Assert that count, or start the sweep at the reference. An insert's parent case needs room in both pages.
- **A-7c, A-7d, A-7f:** as in the first verdict (`8b2a60ff`). `t_sync_fail_restart` (b) must assert the meta selected; (c) needs the run that keeps only the zeros; (e) needs the hole past the segment's first LSN.

## Not run
- No form of `t_sync_fail_restart`, nor its six mutants: no open exists. Points 2 to 4 are by reading.
- The prototype's own `t_damaged_child` over its full grid; my test covers one page size and fanout, and lacks the names it adds to the row.
- My first run of the four mutants was void, since cargo reused the unmutated binary; the results above are from the rebuilt runs.
- Acceptance line 7 was started once by mistake in my clone, outside a slot and without cargo on the path. It failed for that reason, and is no result.
