Card: A-7b-B
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-6
Gate-session: T3 Code review sub-agent nv3-S-PSI-gate-1 (Opus 5.6, claude-code session f10c7aa4-9e81-4716-9044-7f79b4cea7cf) launched by T3 thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the code
Date: 2026-12-25
Gate-exit: GATE EXIT=0
Commit: a4a609a0fed309cd401aa75e7ccd935bddf38e81
Mutants: on a4a609a0: SPLIT-FORGETS-CHAIN -> chain_split_keeps_the_left_leaf + t_chain_build_shape + t_replace_free_shape, FIT-FORGETS-CHAIN -> the card's 18 tests (another test then hangs), OPEN-UNCHARGED -> a_refused_charge_installs_nothing + 7 more, CHARGE-AFTER-INSTALL -> a_refused_charge_installs_nothing, FIND-FIRST-SHARD -> open_refuses_damage, DIR-MAPLEAF-LEAF-ONLY -> create_tree_restarts_before_its_allocation, OPEN-DIR-PAGE-ROOT -> open_refuses_damage, G-SPLIT-OLD-LOST -> t_replace_free_shape, G-FIT-OLD-LOST -> chain_after_flip_images + 6 more, G-FIT-SAYS-NEW -> chain_put_and_delete_forms + 3 more, G-SPLIT-SAYS-NEW -> t_replace_free_shape + 1 more, G-SPLIT-ERROR-SETTLES -> UNCAUGHT by the crate, caught by this gate's own test (A-7b-B-F1); on the old tip 4f7da167: CREATE-TREE-SPLIT, CREATE-ROOT-APART, DIR-MAPLEAF-UNPINNED, CREATE-AGAIN-REWRITES, CREATE-REVIVES-DROPPING, NAME-BEFORE-ROOT, NAME-AFTER-RELEASE, NAME-AFTER-GATE, ROOT-NOT-LAST, DIR-HEIGHT-UNCHECKED, TABLE-DIFFERENCE-IGNORED, OPEN-SKIPS-DROPPING, OPEN-ROOT-UNCHECKED, OPEN-DIR-ROOT-UNCHECKED, OPEN-MARKS, KIND-ANY, STATE-ANY, ID-LITTLE-ENDIAN, DIR-WALK-NO-RULES, ROOT-TABLE-UNDERCHARGED, ROOT-ENTRY-UNDERCHARGED, ROOT-SHARDS-MORE, CREATION-ROOT-OTHER, G-EARLY-RELEASE, G-EXISTS-WRONG-ROOT-SERVED -> caught by dir_tree, dir_race, the unit test, ckpt or ckpt_rules; NAME-BEFORE-INIT, G-NAME-BEFORE-ENTRY -> UNCAUGHT (equivalent)
Followups: A-7b-B-F1

I found no fault in the code. The gate began on the old tip 4f7da167 (base 9d6e9dd4) and ended on the replayed tip
a4a609a0 (base b3e468c6). Each result below names the tip it was seen on.
Said openly: `tests/dir_crash.rs`, its reader in `ckpt_support/judge.rs`, and the tests for DIR-MAPLEAF-LEAF-ONLY and
CHARGE-AFTER-INSTALL follow this gate's own findings on the old tip. The author wrote them into the card; I did not edit them.

## Gate run
fresh-gate.sh run on a test machine by vm-gate, commit a4a609a0fed309cd401aa75e7ccd935bddf38e81, base
b3e468c6f844dae33b347e61aaab026e74740635. `run-tests: 142 of 142 ok in 944 s`;
test, clippy, fmt, deny, wasm32, relbuild, core-paths-selftest, api-surface-selftest, api-surface: each EXIT=0;
enforcement-tests SKIPPED (no scripts/ or tools/ change); `GATE EXIT=0`, `vm-rc=0`. One run.

## Acceptance, on a4a609a0
dir_tree 13 passed; dir_race 4 passed; dir_crash 2 passed; "named tests: 21 listed"; "wasm32 build: ok"; "timing words: none";
"scope: ok". The whole crate and gate.sh: judged by the gate run above.

## The replay (range-diff, and `git diff b3e468c6 a4a609a0` read)
- **`insert` is the base's, step by step.** `height_admits`, `reserve`, `allocate`, `create_page` and `place` are the base's
  lines moved into functions, in the same order, with the same events. `gone`, `old` and `done` of A-5-C are kept in both paths.
- **A restart has freed nothing.** The only restarts are the MapLeaf pins, the frames and the LPIDs. All three lie before the
  first mutation. `settle_chains` runs only after `split` or `place` answered Ok, and nothing in or after it restarts.
- **What it lets go before the free.** Everything but the cell's page: the path, the other new pages, the MapLeaf and
  allocation pins, the rest of the reservation. The gate stays held, so an image has the cell's change and the chain's free
  together or neither. This is A-5-C's order, unchanged.
- **CreateTree never reaches it.** It calls `split` and `place` itself, and its value names no chain. That is why
  `settle_chains` stands behind them and not inside.
- **A failing split with a chain in hand, by a test of mine.** The split's new LPID is live in a frame, so the split
  fails after its allocation. Over::Any and Over::Same: the put answers `Corrupt`, no page is freed (no `Freed`, `LeafOnly`
  or `ChainFreed` event), no latch is left on a chain page, the store is marked XX001 and the next checkpoint is refused.
  Control: the same put without the live page answers `Replaced` and frees the four pages.

## Reviewed on the old tip, and unchanged by the replay
- **CreateTree cut at any point.** Entry, directory split and root are made in one hold of the gate; the created page is in
  the context before anything can fail on it. My crash test on 4f7da167: 498 cuts, 44,644 states, 265 trees, 4 checkpoints,
  none wrong; 327 failing calls, none wrong. `dir_crash` on a4a609a0: 460 cuts, 12,181 states, and 327 failing calls, none wrong.
- **Two creations at once, and beside directory splits.** The entry is looked up under the leaf's latch; the name goes into the table
  under the leaf's and the root's latches. The table's lock is a leaf lock.
- **The root table.** 4 KiB fixed and 128 bytes an entry, held by the unit test. An entry is charged, then installed.
- **The directory at open.** Order, shape, damaged and duplicate entries, and a root that is a directory page: each XX001,
  unmarked (S-PSI-F3). Two entries that name one root page are left to amcheck (S-STORE §14 step 2).
- **NAME-BEFORE-INIT is equivalent.** `Pool::create` answers with the page latched, also when a frame is remade, so nobody
  reads the root between the name and its body.
- **ckpt.rs, two lines.** The calls and bytes of a new file hash the same on 9d6e9dd4 and on a4a609a0 (fanout 4; page sizes
  4096, 8192 and 65536). b3e468c6 itself was not run.
- **B-6.** I agree with the ruling: `dir_crash` and `dir_race` together close the image half; the WAL half is A-7d's.
  CREATE-TREE-SPLIT passes `dir_crash` and is caught by `dir_race`.
- **A-7b-B-OPENMEM** (the walk's uncharged set and list) is a row already; I add none for it.

## Not run
- No WAL replay: no open replays CreateTree yet (A-7d). Crash states are images only.
- The 23 card mutants listed under the old tip, and my 44,644-state crash test, were not run again on a4a609a0. The code they
  change differs there only by the points above.
- A split that fails at a later step than its first page's creation, with a chain in hand: by reading only.
- enforcement-tests: SKIPPED by the gate (no scripts/ or tools/ change).

## Follow-ups
**A-7b-B-F1** (PRE-RELEASE; tests only). No committed test holds that a split which fails with an old chain in hand frees
nothing. G-SPLIT-ERROR-SETTLES (the old chain is freed when `split` fails) passes `btree_chain_write`. The store is marked by
then and takes no image, so this is a guard for later changes, not a fault. The test to take over is
`gate_split_fails_with_a_chain_in_hand` in `~/.cache/nv3-review/gate-A-7b-B/t2/nucleus/v3/crates/nucleus-store/tests/gate_chain.rs`.
