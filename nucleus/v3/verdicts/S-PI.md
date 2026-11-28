Card: S-PI
Class: spec
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5 (high)
Gate-session: T3 review sub-agent dispatched from T3 thread 45584af2-e651-490e-862c-3402320cffa3, the independent P gate for spec card S-PI. This agent wrote neither the card nor its application (d7dbb092), and is not the orchestrator.
Date: 2026-11-28
Gate-exit: GATE EXIT=0
Commit: d7dbb092011a17ce1d91efe577edb77966bfd5a2
Mutants: spec card, no code to mutate. The six new spec mutants, judged by reasoning on their forms as written: HEIGHT-SKIP-POISONS -> t_height_bound (c) caught (the read of the short tree after the skip returns the poison's error; the second DropTree fails) | HEIGHT-SKIP-ANY-OP -> (c) caught (V's insert leaves the store serving) | HEIGHT-SKIP-SILENT -> (c) caught (no report names U) | HEIGHT-SKIP-STICKY -> (c) caught through the drop walk only; the sweep's retry is not judged (S-PI-F1) | STEP-WAKES-ONE-OF-TIED -> t_timed_wait tie case caught (A-4c0-T built it: 1000/1000 per its verdict; clock.rs step/time_out read) | SIM-CLOCK-BACKWARD -> t_sim_timed_advance sleep variant caught. Planted doc faults of my own, each committed on the tip in a separate --no-local clone, Acceptance lines 1-12 in en_CA.UTF-8 and LC_ALL=C (same lines in both): Pa V's insert no longer "poisons the store" -> 11 | Pb T6's no-deadlock condition deleted -> 7, 11 | Pc HEIGHT-SKIP-ANY-OP added to the B-6 row -> 8, 9, 11 | Pd "Nothing about a skip is persisted" -> "recorded in the directory entry" -> 11 | Pe P5's "only where the wait ends without it" deleted -> 6, 11 | Pf "only these two background steps skip" -> "every step that has mutated nothing skips" -> 11. All caught.
Followups: S-PI-F1

## Verdict in brief
**MERGE-WITH-FOLLOWUPS**, on `d7dbb092011a17ce1d91efe577edb77966bfd5a2`. The 23 blocks are applied verbatim, the decision is recorded honestly, and every item matches its verdict and the merged code. One spec gap goes to S-PI-F1: (c) never judges the GC sweep's own retry. The rest are NITs.

## Gate run
- **Extract.** The scaffold's `fresh-gate.sh` and `git-env.sh` came through the GATE-PROMPT shallow `--no-local` clone. Scaffold id `3339c669d39ca92596c7527baef32590e4d7f276`; no EXTRACT FAILED.
- **Run 1** (`systemd-run --user --scope --quiet -p CPUWeight=10000 --`, default TMPDIR): `fresh-gate: commit d7dbb092011a17ce1d91efe577edb77966bfd5a2` / `fresh-gate: base 3339c669d39ca92596c7527baef32590e4d7f276` / `fresh-gate: checks passed (5089 files hashed in 1.53 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=101` / `GATE EXIT=1`.
  - The one failure: `e0-btree --test file`, `file_store_reopen_is_equal`, `called Result::unwrap() on an Err value: Io(Os { code: 28, kind: StorageFull, message: "No space left on device" })`.
  - The host's `/tmp` tmpfs was full (20G of 20G), filled by other sessions' files, which I did not touch. That is environmental, not this doc-only card. Every other step exited 0.
- **Run 2** (`TMPDIR` under `~/.cache`): `FRESH-GATE REFUSED`, because the containment probe cannot mount under that TMPDIR ("umount: …/probe/nv3-alt: not mounted"). That came from my TMPDIR choice, not the commit, so it is not a gate result.
- **Run 3** (same prefix, `TMPDIR=/var/tmp/nv3-gate-S-PI`, on the root disk): `fresh-gate: commit d7dbb092011a17ce1d91efe577edb77966bfd5a2` / `fresh-gate: base 3339c669d39ca92596c7527baef32590e4d7f276` / `fresh-gate: checks passed (5089 files hashed in 3.46 s)` / `fresh-gate: 2 file(s) matched through their eol conversion` / `STEP test EXIT=0` / `STEP clippy EXIT=0` / `STEP fmt EXIT=0` / `STEP deny EXIT=0` / `STEP wasm32 EXIT=0` / `STEP core-paths-selftest EXIT=0` / `STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)` / `STEP api-surface EXIT=0`. Literal last line: `GATE EXIT=0`. No FAST-TRACK §3 known load or zombie row appeared in any run.

## 1. Mechanics
- **My own parser** (`~/.cache/nv3-review/gate-S-PI/apply.py`, written fresh, not the author's `blocks.py`) reads 23 blocks from the card (sha256 dd9c92b2…9ef86870, 442 lines). Their order matches "Apply in this order", they are in file order and none overlap. Each Old occurs once in the base and once at its turn. Base `nucleus/v3-scaffold:docs/S-STORE.md` = 7c76f897…ac11, 2072 lines, as the Base line says. Applied with `<date>` = 2026-11-28, it equals the tip's file byte for byte (9a4f9ed5…e2e8, 2086 lines). The reverse, last block first, gives the base byte for byte.
- **Scope.** `git diff nucleus/v3-scaffold...HEAD --stat` changes one file, `nucleus/v3/docs/S-STORE.md` (+32 −18), which is the card's Touch only. The worktree is clean.
- **Acceptance lines 1-12**, run with `/bin/sh -c` in a fresh `--no-local` clone at the tip, all exit 0 in the default locale (en_CA.UTF-8) and under `LC_ALL=C`. Line 9, the checker, prints `183 rows; 314 mutants; 24 judged only on Phase B cards; 49 invariants; 58 tests` and `OK`. Line 13 is the fresh-gate (above). Record: `~/.cache/nv3-review/gate-S-PI/acceptance.txt`.

## 2. Correctness, per item
**R-1-SPEC-F7 (R1, R2, R3, N9, P1a, R4, Q3, S3a, T8).**
- *The owner's words.* The card quotes the owner verbatim (QUEUE head lines of 11-26 14:24 and 11-28 02:2x). I matched all three quotes by substring against QUEUE. The P JUDGEMENT is quoted verbatim from the head line under 11-28 02:2x. The card labels it "the orchestrator's reading, **not the owner's words**", and it gives the judgement's reasons as the spec's own. The spec's added lines name the owner only as "decided on 2026-11-28 under the owner's delegation" (three times), never as a quote.
- *A write or recovery cannot skip.* The exception sits in §9.2's background-job context only. The gated-operation context (an apply insert, an SMO, a directory change) is unchanged, so a write's descent, a root split (§6.4) and recovery's replay of one still poison. N9 says so explicitly, P1a and T8 agree, and HEIGHT-SKIP-ANY-OP's kill (V's insert) holds the line. §14 step 6's walk resumption is a B-6 boot job, not pass 2's replay, so the skip there is a background step, as R2's full form says ("while the store serves").
- *The skip mutates nothing.* §10.4 step 1 re-descends from the root and pins before it latches. Its chain deletes and cascade packs are each reached by a fresh descent. §6.8 step 2's walk steps are each reached by a fresh descent and pin before their first mutation. Within one open a tree's height against `H` cannot change: root splits past `H` are refused, and only the sweep's finish collapses a root, which a skipped sweep never reaches. So a tall tree's background steps all fail at their first descent, before any mutation.
- *Retried, and never freeing what it holds.* A skip frees nothing, persists nothing, and keeps the `dropping` entry and the sweep token. A later walk frees the pages by the ordinary §6.8 path under I-LPID-EXACT and I-LINK-ATOMIC. **I-FREE-SAFE** governs slot reuse across checkpoints, and a skip touches no slot, so the interaction is nil. I-SPACE is stated after a complete sweep (§11), which a skipped tree never has, so nothing claims it.
- *Loud.* Every skip is reported, naming the tree, `H` and the depth, and HEIGHT-SKIP-SILENT judges it on A-7b, B-3 and B-6.
- *Gap.* (c) checks the retry only through the drop walk. Its after-raise steps are a second DropTree of U, and B-6's boot-job walk. B-3's row lists HEIGHT-SKIP-STICKY "with the real sweep", but (c) contains no sweep step after the bound is raised. U is `dropping` by then, and sweeps skip `dropping` trees (§6.8). So a build whose sweep job remembers a skipped tree passes every form → **S-PI-F1**.

**A-3c-B-F1 (P1b, Q2, P3, N9, P5).**
- *E-1 (P1b).* The text carries both refinements from verdict A-3c-B lines 425-426 word for word: the read pins a resident page other than `L`, and T1 returns XX000 before T2 is released. S1's return is left unordered (its line 151).
- *Why the new form kills FLIP-WAITER-UNWOKEN.* An XX000 poisons wherever it is raised (§9.2 engine invariant violations), so a client read can poison where its XX001 could not. The poisoner holds no part of the gate. T2's shared hold keeps the flip from being granted, so no gate release can wake T1, and only the broadcast can. Under the mutant, T1 sleeps while T2 waits for T1's return: a deadlock in every execution. Q2's drop of "S3 for T2's failure" is right, since the poisoner is fault injection.
- *SF-B8, SF-B9 (P3).* These are the verdict's sentences (lines 429-430), with the lock-report half added. That half matches OWN-1's finding that the mutex in `notify_all_under` is load-bearing.
- *SF-B5 (N9).* Matches line 431. It adds no mutant, which is right.
- *§9.2 item 3 (P5).* Narrow, and it matches the merged `BodyCell::take_unchecked` (`src/buf/cmap.rs:184`), whose map-latch wait has no mark. §5.3's order bounds the holder's blocking to later radix ranks.

**S-XI-F1 (T1, T2, T3, Q1).**
- I read the merged code. `tests/harness/clock.rs` `step` sets `now = clock.now.max(earliest)` and times out every due entry, so (a) and (b) hold. `tests/timed_wait.rs` has `WATCHDOG_FLOOR = 60 s` with `max(10 d, floor)` (e), and `t_timed_wait_harness_steps` has B below A's `D` and a never-decreasing clock (d). The text states what was built.
- (c) is new work for A-8a, which is not cut yet.
- **(f) is right.** Verdict S-XI's F-d names PAIR-POS-OUTSIDE: the append-section entry is taken before the I-WAL-TS-ORDER section, and the first hook cannot see it. T6's second hook appends only when step 0 holds no I-WAL-TS-ORDER section, which is exactly that mutant's state, and there the appending task can take both sections. In a correct step 0 the append section is nested inside I-WAL-TS-ORDER, so the hook never appends there and cannot deadlock (a `Commit` needs the section step 0 holds). Either order of the split read is caught.

**S-NU-F1 (Q1, S3b), and the checker.**
- `t_sim_timed_advance` is now full, with no stand-in.
- `t_ckpt_pair_one_point` at A-7c keeps its S3 form, and S3's closed list now names that case. Its full form is the existing B-1c row "full, with B-2a's sequencer", so the row meets S-NU-F1's "names the card that runs the full form".
- **Dropping the `is a test-only caller` exception is safe.** It only tightens line 9. I listed every §15.1 row whose Form starts "full" and names S1-S6: three remain, all "full except …", which the checker still allows explicitly. The phrase "is a test-only caller" now occurs 0 times in normative text (line 8). S-NU's NIT 1, that the exception matched anywhere in the cell, is closed by the removal.

**O1, O2 (rulings E1, E2).**
- O2 matches §13 step 2 as ruling E1 reads it: the second look for the copy comes only after a frame at content epoch `k+1`. O1 makes explicit the latch release that the map phase's drain needs.
- Neither changes a mutant or a count. The checker confirms no mutant moved.

## 3. Open points
- **T-1 (§9.2 item 3): agree, as written.** The exemption is conditioned on a wait that ends without the mark, and matches merged code.
- **T-2 (full form on B-6): agree.** B-6 owns the boot job that resumes walks (§14 step 6). A-7f runs no walk at open.
- **T-3 (STICKY via a test-only raise of `H`): accept.** Note that in production `H` cannot rise within an open, so STICKY is a proxy. The real retry is across a reopen, which only B-6's full form exercises, and no mutant is named there (S-PI-F1 (ii)).
- **T-4 (E-1 reasoned, not built): accept.** FLIP-WAITER-UNWOKEN stays judged at A-3c by `poison_wait_flip` until A-3c-C-E builds the form, as the card routes it.
- **T-5 (report channel): accept.** S-STORE names no channel for any report. The card that builds the skip must name an operator-visible channel that the test reads, so that "loud" is checked by HEIGHT-SKIP-SILENT. A debug counter alone does not meet "loudly reported".

## NITs
- NIT: R2's (c) says "a read of the second tree succeeds after each" right after naming "two trees U and V of `H + 1` levels". Read as V, the read returns 53200 on a correct build, and HEIGHT-SKIP-POISONS' stated kill ("the read after the skip returns the poison's error") cannot tell the two apart. Only (b)'s two-level second tree makes the form consistent. A-7b's card should say "(b)'s two-level second tree, made by CreateTree", and the next S-STORE card can reword it.
- NIT: the card's Dry run says "all 21" Olds; the card has 23 blocks (stale since O1/O2 were added).
- NIT: §6.5 already uses "skip" for a parent-overflow skip, which the sweep token counts and I-SPACE and B-3 read. A height skip must not enter that count. The sweep card should keep the two apart.
- NIT: N9 does not say that a skipped walk gives up §6.8's one-walk claim, though "a later DropTree of it runs its walk again" implies it, and HEIGHT-SKIP-STICKY judges it.
- NIT: N9 keeps the token "for the job's next round" but does not forbid re-trying the tree within a round. §9.2's livelock rationale ("retried forever by its job") is met only if B-3's scheduling re-tries a skipped tree no sooner than its next round.

## Follow-ups
**S-PI-F1 (spec gap in S-STORE §5.4 `t_height_bound` (c) and §15.1; due before B-3's card is cut).** (c) judges the retry of a skipped tree only through the drop walk.
- (i) **The sweep's retry.** B-3's row lists HEIGHT-SKIP-STICKY with the real sweep. But after the bound is raised, (c) runs no sweep step, and U is `dropping`, which sweeps skip. So a sweep job that remembers a skipped tree is never caught. Add to (c): a sweep step over V while the bound is `H` (skipped and reported), then, after the raise, a sweep step over V that proceeds. Name the case STICKY kills at B-3.
- (ii) **The cross-open retry** that N9 states ("Nothing about a skip is persisted") is exercised by B-6's full form, but no mutant is named for it. Name one at B-6, for example HEIGHT-SKIP-PERSISTED: a skip recorded in the entry or the image, or a boot job that passes over a tree skipped before.
