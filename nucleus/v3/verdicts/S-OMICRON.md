Card: S-OMICRON
Class: spec
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-5 (high)
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent CONFIRMING P gate after REWORK 1. This agent wrote neither the card (revision 1 or 2), nor its application (709627a7, 4b1d221c), nor the first verdict (7aad2c9d), and is not the orchestrator.
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: 4b1d221c3f796d484ba3a7870b2e46468d62e8c8
Mutants: spec card, no code to mutate. The eight spec mutants, judged by reasoning on their forms as written and in the gate's exhaustive model (each fails it): EPOCH-K-HOME-CURRENT -> the adoption run caught (silent) | TAKEN-BEFORE-READ, SLOT-NO-RECHECK -> the take variant caught | CLAIM-UNLINK-BEFORE-RECORD -> the claim variant caught (loud) | RECHECK-IGNORES-RECORD -> the record variant caught (silent) | RECHECK-RECORD-FIRST -> the order run caught (silent) | NULL-BASE-UNCHECKED -> the null run caught (loud) | PENDING-HOME-FREED -> the pending-home run caught (home freed, double free). Gate's own planted faults on the applied doc (each committed on a copy of a fresh no-local clone at the tip; Acceptance 1-15, both locales alike): P1 C8's strict comparison made 'not higher' (the tie) -> 6, 14 | P2 C9's 'in this order' made 'in either order' -> 7, 14 | P3 R1 made 'makes the copy unfindable and appends' -> 10, 14 | P4 F1b's MapInner-latch clause dropped -> 14 | P5 the Changelog's C9b sentence reverted -> 5, 14
Followups: none

## Verdict in brief
**MERGE**, on `4b1d221c3f796d484ba3a7870b2e46468d62e8c8`.

**The mechanics are clean:**
- my own parser applies the card's 21 blocks to the scaffold's 7.25 and reproduces the tip's doc byte for byte;
- the reverse gives the base;
- scope is the one doc, plus this verdict file;
- Acceptance 1–15 pass in both locales;
- the fresh gate is green (see Gate run).

**R-1, R-2, R-3 and S-OMICRON-F1 resolve D1, D2 and the F1 bug.** The author's two further rules close real holes; I reproduced both independently:
- the re-check looks for the copy before the record;
- a MapLeaf with no base is re-checked in the hold of its choice.

**Model results:**
- the first gate's model reproduces its 0 of 11;
- the author's model reproduces its 60 of 60;
- my own model, the first gate's adapted to the r2 text with a broader state space, gives 124 of 124 correct with every rule in, and each rule switched off fails.

I found no counterexample: no silent loss, no stale home, no freed current home, no lost record and no leak. Liveness holds. T-8 to T-11 are agreed. The card amendments A1–A7 and B1–B12 with B6b are applied verbatim and are consistent with r2.

## Gate run
- **Scaffold extract** (GATE-PROMPT step 1): the shallow `--no-local` clone of `nucleus/v3-scaffold` printed **6d1731dbad31e5b28a1ca939c7f69e09983c677c**, with no `EXTRACT FAILED` line.
- **Command**, run from `~/Workspace/neutron-v3` per Fast-track:

  `PATH=$HOME/.cargo/bin:$PATH CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-S-OMICRON systemd-run --user --scope --quiet -p CPUWeight=10000 -- bash "$fg/fresh-gate.sh" 4b1d221c3f796d484ba3a7870b2e46468d62e8c8`

  Stdout and stderr went to separate files, `~/.cache/nv3-review/gate2-S-OMICRON/fg1.stdout` and `fg1.stderr`.
- **Lines, verbatim:**
  - `fresh-gate: commit 4b1d221c3f796d484ba3a7870b2e46468d62e8c8`
  - `fresh-gate: base 6d1731dbad31e5b28a1ca939c7f69e09983c677c`
  - `fresh-gate: checks passed (5084 files hashed in 3.62 s)`
  - `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`
  - `STEP clippy EXIT=0`
  - `STEP fmt EXIT=0`
  - `STEP deny EXIT=0`
  - `STEP wasm32 EXIT=0`
  - `STEP core-paths-selftest EXIT=0`
  - `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)`
  - `STEP api-surface EXIT=0`
  - the literal last line: **`GATE EXIT=0`**; stderr empty; process exit 0
- **Known load rows (FAST-TRACK §3):** none failed; green on the first run, so no re-run was needed.
- `$fg` was removed afterwards.

## Mechanics
1. **Own parser** (`~/.cache/nv3-review/gate2-S-OMICRON/mech/apply2.py`, written for this gate and independent of the author's `blocks.py` and of the first gate's `apply.py`):
   - 21 blocks; the card's stated order equals file order;
   - each Old occurs once in the untouched base (sha256 `246ecc38…5195`), in increasing, non-overlapping positions, and once at its turn;
   - with `<date>` = 2026-11-28, the commit's date, the result is sha256 `7c76f89755977f5636720fd48e153d0847cb3f41a15cc6bf5d2043061276ac11`, 2072 lines, `cmp`-equal to the tip's blob;
   - the reverse, last block first, gives the base byte for byte.
2. **Scope.** `git diff nucleus/v3-scaffold...4b1d221c --stat` shows `nucleus/v3/docs/S-STORE.md` and `nucleus/v3/verdicts/S-OMICRON.md`, the first gate's file, which this verdict replaces. The card's Touch only list is the doc, and Acceptance line 15 excludes the verdict.
3. **Card integrity.** `cards/S-OMICRON.local.md` is sha256 `aaa95c9ca5e08f46c13f6aa635e9ccde284c17efc11ccef57501f59e276f0a55`, 419 lines, as briefed.
4. **Acceptance lines 1–15**, extracted from the card and run with `/bin/sh -c` on a fresh `--no-local` clone checked out at the tip (`nucleus/v3-scaffold` as a local branch):
   - **15 of 15 pass in the default locale (en_CA.UTF-8) and 15 of 15 under `LC_ALL=C`**;
   - the checker (line 11) prints `180 rows; 308 mutants; 24 judged only on Phase B cards; 49 invariants; 58 tests` and `OK` in both;
   - line 16 is the gate, above.
5. **Planted faults:** five, all caught, both locales alike (see `Mutants:`).

## R-1, R-2, R-3 and F1 against D1, D2 and the F1 bug

### The models
| Model | r2 as written | Each rule switched off |
|---|---|---|
| First gate, `claim_window.py` (sha256 `2e047cfa…`), re-run unchanged | `unlink_at_append` with the record re-check: lag 5 ok, nolag 6 ok, **0 of 11 wrong**. Its `unlink_first` rows still show silent loss under 7.25's built-only refusal, which C9b replaces. | as in the first verdict |
| Author, `model_r2b.py` (sha256 `41af1bb1…`), re-run | **60 of 60 ok** | R-1: loud 36; R-2: silent 2; list first: silent 2; null base unchecked: loud 2; pending: home freed 2; SLOT-NO-RECHECK: silent 2, loud 30 |
| Mine, `~/.cache/nv3-review/gate2-S-OMICRON/model/claim_window_r2.py` (sha256 `478625e7…`) | **124 of 124 ok**: no silent, loud, freed home, double free, leaked record slot or stuck state | R-1 off: loud 84; R-2 off: silent 6; list first: silent 6; null base unchecked: loud 6; pending off: home freed 2, double free 8; SLOT-NO-RECHECK: loud 228, silent 6; 7.25's home rule: silent 1 |

My model is the first gate's, adapted to r2's text. It carries over the first gate's rule that an eviction at `k+1` does not run during a claim. It adds:
- a claim whose append and whose removal of the copy are two steps;
- C9b's refusal from the take on;
- a re-check of two looks under the MapInner's latch (frame, copy and ref, then record);
- the null base re-checked in the hold of its choice;
- a load that reads the ref under the MapInner's latch;
- a §5.2 previous-epoch write in its two steps, with the pending mark, and E6's `names` rule;
- a second copy cycle (T-5);
- a writer that may restart.

It runs eight scenarios:
- dirty at flip `k` with a lagging home;
- absent;
- resident and clean at `k`;
- dirty at `k−1` with a lagging home;
- absent at `k−1`;
- made in epoch `k` and absent, with no image ref;
- made in epoch `k`, dirty and never written;
- made in epoch `k`, clean and evicted.

Its first run hid terminal states behind an unbounded writer-restart cycle, which I bounded; the table is from the bounded run.

A field-for-field ref re-check switched off loses nothing in this model: every move of a home needs a frame, and the frame, copy and record looks catch it. That clause is kept as written: it is safe and costs nothing (NIT-B).

### Independent attacks
- **Copy before record, under two locks.** Say the copy look, at time `a`, finds no findable copy. Then either:
  - the claim had already unfound it, so its record was appended before `a` and the later list look sees it; or
  - no copy existed at `a`. In that case none can appear before the take:
    - without a frame seen at `k+1`, the re-check found no frame in the table at `a`, and a load must read the ref under the MapInner latch the map phase holds until the take;
    - with one seen, every frame is at `k+1` or above, and §5.6 installs a copy under the page's latch before its first `k+1` mutation, so any copy predates the sighting.

  The list look first fails exactly when the append and the removal land between the two looks (the order run). This is confirmed in both models.
- **The null base.** A MapLeaf made in epoch `k` and evicted then can reach the choice with a home at `k+1`, no image ref and a copy being claimed. With an unchecked take, the claim's append is refused (XX000) where a correct build completes. Under 7.25's built-only refusal it was silent. The in-hold re-check closes it in all three of my null scenarios.
- **Fresh counterexample hunt.** I searched for a silent loss, a stale home, a freed current home, a lost record and a leak. Across T-5's two records, a §5.2 write racing a frame take, a clean resident frame dropped and reloaded around the choice, and evictions at `k+1` around every step, none was found:
  - each re-check failure re-decides;
  - each record the map phase does not use holds the bytes it took;
  - M5 frees a record slot only when it is neither current nor pending;
  - E6 frees an old listed home only after the key is built (A-3c-C-C's `names`).
- **F1's MapInner-latch argument holds.**
  - The pending mark is set in the append under the victim's latch, so the record is never visible unpending before its ref is set.
  - E6 sets the ref and clears the mark in one MapInner hold.
  - M5 decides under the MapInner latch, and does `image_refs`, `mark_built` and its frees in one hold.

  So at every M5 instant the slot is pending or current. E6 and M5 stay disjoint: E6 frees an old listed home only once the key is built, and M5 had it as the current ref then.
- **C9b (refusal from the take on).** In every model run with all rules in, no correct schedule appends after a take, so the stronger refusal stops only faults (T-9).

## Liveness
No new deadlock. The map phase waits on a claimed copy's latch only at its copy lookups, (i) and (iii), holding no latch: §13 says it holds at most one latch at a time and waits on a latched frame holding none. While it waits, the claim:
- takes no map latch and calls no `write_guard` (§5.6 "Reserve");
- writes to a fresh slot, a finite I/O;
- appends under the list's leaf lock (§13: no I/O and no other lock under it);
- removes its index entry;
- never waits on the gate, which its own gated operation already holds shared; step 2 runs after the flip and holds no gate.

So no cycle runs through the reserve, the list, the MapInner latch or the gate. The re-check under the MapInner latch never waits on a copy: a findable copy fails it, and the map phase re-decides from (i), where it waits holding nothing.

Re-decisions are bounded per MapLeaf per checkpoint:
- a frame sighting ends at (ii);
- at most two copies can arise (T-5);
- a home moves at most once before C8 leaves it.

A clean frame loaded and dropped around every re-check could in theory starve the map phase. That pre-dates this card (r1's frame check) and is starvation, not deadlock (NIT-C).

## Open points T-8 to T-11
- **T-8 (R-2 against the choice-side alternative): agreed, R-2.** Both are sound. With R-1, the alternative makes R-2's look redundant and RECHECK-IGNORES-RECORD equivalent. R-2 is what the first verdict required. With the order rule and the null re-check it keeps each mutant falsifiable, and it covers the null base by its own re-check.
- **T-9 (refusal from the take on): agreed**, as above.
- **T-10 (F1's mechanism on the card, the pending mark of B2–B4): agreed.** The spec states the rule ("decides under the MapInner's latch … frees no such home"), and any mechanism meeting it is fine.
- **T-11 (the map phase wins a claimed copy's latch after an error-path give-back): agreed, no text.**
  - The hold is one re-check waiting on nothing, like a claim's re-check.
  - The checkpointer is counted in `threads` for one latched reserve frame. It never holds that latch and a detached frame at once: it returns the detached frame before latching its next source.
  - So §5.6's Bound is unchanged.

## Amendment consistency (A-3c-C-B A1–A7, A-3c-C-C B1–B12 and B6b)
Each New occurs exactly once in its card, and no Old remains, checked by script against `~/.cache/nv3-review/SSTORE-NEXT/amendments-r2.md`. Each amendment matches r2:
- **K6, K10 (A2, A3).** K6 sets `Claiming` and keeps the copy in the index; K10 appends, then removes the index entry. This is R1's order.
- **D2 (A5).** It skips `Claiming`.
- **M4 (i) (B5).** It waits on a `Claiming` copy.
- **The re-check (B6).** In order: frame, `reserve_find`, `MapRecheckLooked`, `get(key)`, then the ref. This is C9's order.
- **The null base (B6b).** It is re-checked in the hold of its choice.
- **The refusal (B2).** It applies to `Map{0,i}` from `taken(i, k)`. This is C9b.
- **The pending mark (B2–B4).** It is set under the victim's latch and cleared in E6's MapInner hold. This is F1b and H3.
- **C8's form (B7).**
- **M5 (B8).** It frees every record slot that is neither current nor pending. This is T-5 and F1.
- **Tests and mutants (B9, B10, A6, A7).** Each card test fails its † mutant as the spec's forms do.

## NITs
- **NIT-A** (card text, A-3c-C-C B5). Say that M4 (i) releases the reserve's mutex before its blocking latch on a `Claiming` copy. K10 needs that mutex while holding the copy's latch. `reserve_find` returning an index implies it, but the text should not leave room for holding it.
- **NIT-B** (spec, no change needed). C9's field-for-field ref clause is implied by the frame, copy and record looks in every schedule I modelled. Keep it as defence in depth.
- **NIT-C** (pre-existing). The map phase's re-decision loop can in principle be starved by a clean frame loaded and dropped around each re-check. It is starvation, not deadlock, and not new.
- **NIT-D** (card text, A-3c-C-C B9 9.13). With the list-first mutant, the test must let Y reach `ClaimRecorded` before it releases C from `MapRecheckLooked`, or the mutant's run is schedule-dependent.

## For the orchestrator
- **S-OMICRON may merge.**
  - SF-C8 to SF-C12, R-1, R-2, S-OMICRON-F1 and A-4a-E's question close.
  - A-3c-C-C may start; its amendments are already applied.
  - A-3c-C-D needs its revision (amendment C) before it is cut.
  - S-PI is cut on this 7.26 (sha `7c76f897…`).
- **Scratch** is in `~/.cache/nv3-review/gate2-S-OMICRON/`: `notes.md`, `mech/`, `model/`, `plants/`, `acceptance.txt` and `fg1.*`.
