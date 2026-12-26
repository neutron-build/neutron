Card: A-7b-N
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code
Date: 2026-12-26
Gate-exit: GATE EXIT=0
Commit: c13b68c7bcbd8a7d9c07acedf41ef8cf920fb6e0
Mutants: run on f13a8f1a (A-7b-N-COLD's tip): ROOT-NAME-UNVALIDATED-R/-W, ROOT-HEADER-MISMATCH-FATAL-R/-W, ROOT-PIN-UNMAPPED-FATAL-R/-W -> root_names + root_race, ROOT-DECODE-BEFORE-VALIDATE-R/-W, ROOT-PIN-UNMAPPED-SPIN-R/-W, ROOT-DAMAGE-SERVED-R/-W, ROOT-FREED-SERVED, ROOT-ID-SERVED, ROOT-TABLE-GLOBAL-GEN, DROPPING-ADMITTED, NAME-ACROSS-ROUNDS, GONE-AFTER-REMOVE, SEEK-NAME-KEPT, SEEK-CUT-SHORT, SWEEP-GONE-IS-DONE, GONE-IS-CORRUPT -> root_names, NAME-ACROSS-RESTART -> a_root_that_went_meanwhile_is_gone + 2 more (another test then hangs), COLD-CHILD-FATAL-R/-W -> COLD-UNMAPPED-FATAL-R/-W there, caught by root_names + cold_child + cold_race
Followups: A-7b-N-F1

Gated in one session with A-7b-N-COLD, its child. I found no fault in the code. **Merge the two together:** without COLD a cold
restart beside a merge can stop a sound store (older than this card), and this card's race test does not reach its cold window.

## Gate run
fresh-gate.sh run on a test machine by vm-gate, **once for both cards**: commit f13a8f1ad82f084011f7550935726372f7175981
(A-7b-N-COLD's tip, which holds A-7b-N's c13b68c7), base a4a609a0fed309cd401aa75e7ccd935bddf38e81. `run-tests: 146 of 146 ok in
1312 s`; test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: each EXIT=0;
enforcement-tests SKIPPED (no scripts/ or tools/ change); `GATE EXIT=0`, `vm-rc=0`.
The tip c13b68c7 alone was not run by me.

## Acceptance
On c13b68c7: "timing words: none", "scope: ok". On f13a8f1a, in the gate run: root_names 11 passed, root_race 4 passed; clippy, wasm32
and the whole crate green. "named tests: 15 listed": not run as a line; the 11 and the 4 ran.

## Reviewed
- **Gone changes nothing.** `Progress::Gone` is made only in `descend`, before any allocation or mutation, and `finish` then
  releases what the attempt held. The prune's `raise_gc_w` comes after the descent. A tree that goes between two operations of one
  call: a delete whose entry went answers Removed and stops packing; a seek answers Gone and gives no part; a sweep leaves its token.
- **The page is read only after the second look** (ruling 5). In `descend` the root is latched and put on the path, then
  `still`, then `sound`, then the first parse. The reader does the same. The mark comes before the root is freed, and the root is
  freed under its exclusive latch, so an entry that is `live` under the latch names a root that is still the tree's.
- **It ends** (ruling 3): an entry never comes back to `live`, and the same id is never used again, so the loop has one retry.
- **A registered reader of an older snapshot never meets a dropping tree** (ruling 2): I checked the argument against
  C-T6-rehost §7.4 and §7.5. The drop needs `W > S >= D`, and a registered snapshot below D holds W below it. A reader at or
  above D resolves the catalog there and names no retired tree. A parked cursor keeps its registration (S-STORE §6.6). It rests on
  the watermark and on every reader being registered; the store cannot check either (F1).
- **BTree is the same**, but for the added check of the root's freed mark and header id. The events are unchanged.
- **The hole in the race test.** root_race's two cold cases evicted the root before the tracker loaded it again. On this tip the
  cold root is judged by root_names alone, case by case. In COLD the cases reach the window, and they catch
  ROOT-PIN-UNMAPPED-FATAL-R and -W, which they did not before.

## My test, on f13a8f1a (not committed: ~/.cache/nv3-review/gate-A-7b-N/)
Five threads also put, get, sweep and delete in a tree that is dropped under them (4 drops, one a round): the answers are the live
tree's or Gone, always Gone after the first, with no error and no mark. The real cost of the second look is UNMEASURED.

## Not run
The real drop (A-7b-C): the tests use a stand-in for its last step. Case B of S-STORE's test needs it too. Two open points for that
card, both kept by S-STORE §6.8 as written: each walk step descends from the root, and unlinks a child in the operation that frees it.

## Follow-ups
**A-7b-N-F1** (PRE-RELEASE; before the first caller of `read_chain` outside tests). That every reader is registered is **written**:
S-STORE §4.2, §6.6 and §6.7, C-T0 §3.6, and the docs of `read_chain` and `chain.rs` C1. It is **not enforced**: `read_chain` takes
only bytes. A caller without a registration can get XX001 from a sound store or, if a chain of the same length took the LPIDs,
another chain's bytes: a wrong result, silently. Nothing in the product calls it today. When the snapshot registry exists,
`LiveTree`'s reads should take a proof of registration (a borrow of the guard), or a test build should assert it.
