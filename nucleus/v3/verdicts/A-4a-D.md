Card: A-4a-D
Class: impl
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 42b91649-1aeb-4f82-a8e2-fe95b9b1ba07 (T3 Code review sub-agent, the confirming P gate for A-4a-D after REWORK c913c3df, tier R; requested by T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent: this agent wrote neither the card, the rebase, the NIT-1 commit, nor any earlier verdict, and is not the orchestrator)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: a813c597f348079711194ae6156ca5e8f35602ef
Mutants: spot-check on a813c597, each on its own fresh `git archive a813c597 nucleus/v3 nucleus/v2 | tar -x -m` extract with a copied pristine target (workspace crates' artifacts removed), named binary only, no fail-fast, extracts deleted: 1 INSERT-ERR-NO-POISON -> fault_sweep_read_error (+ fault_sweep_read_corrupt); 5 COUPLING-EARLY-RELEASE -> smoke_insert_get_range_check; 8 RESERVE-OVER -> no_lpid_leak_small_values (+ the three sweeps' card-W clean run) | rows 2, 3, 4, 6, 7, own O1-O5 and the A-4a-C-F2/F3 survivor sweep carried from the REWORK verdict c913c3df (on 9afb6ce6, whose card content the range-diff shows unchanged) | A-0's UPSERT-REMOVE-FIRST, LOCATE-NO-RESET, DIRTY-LOST, RECYCLE-OFF retired with the seed
Followups: A-4a-D-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS** on `a813c597f348079711194ae6156ca5e8f35602ef` (base `9d937c43`; scaffold `5dda0a2f`).

This is the confirming gate after REWORK `c913c3df` (the 7bbc86a5 verdict commit, rebased), whose only blocker was RW-1, the trial-merge conflict in `lib.rs`'s seed status. The scope is narrow: the rebase, the NIT-1 commit, a trial merge with the current scaffold, mutant rows 1, 5 and 8, and one full fresh gate. The REWORK verdict's review of the card's content (sections 3–8 there) stands, since that content is unchanged.

- **RW-1 is closed.** The branch merges into `5dda0a2f` without conflict.
- **The rebase is faithful.** 6 `=` and 1 `!`. The `!` changes only context lines in the `lib.rs` hunk, and the resolved block is the REWORK verdict's, byte for byte.
- **NIT-1 is closed.** The commit is the one-line braced re-export plus the comment trim. Acceptance line 8 passes.
- **The fresh gate passes:** `GATE EXIT=0`, 104 `test result:` lines, all ok.
- **Rows 1, 5 and 8 are caught** at the same tests and lines as before.
- **One follow-up, A-4a-D-F1**, is restated unchanged.

## 1. The gate run

- **The extract.** I took the scaffold's `fresh-gate.sh` and `git-env.sh` from a shallow `--no-local` clone of `nucleus/v3-scaffold`, with replace objects and grafts off. The scaffold id was `5dda0a2f64c776653dd1aa1da0cf00a3a824a8e4`. Neither file failed to extract, and `$fg` was removed afterwards.
- **The command.** It ran on the full tip id under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-4a-D`. Host load was about 13–16 on 16 CPUs, and the three mutant runs ran beside it.
- **The output.** stdout without the test lines; stderr was empty:

```
fresh-gate: commit a813c597f348079711194ae6156ca5e8f35602ef
fresh-gate: base 5dda0a2f64c776653dd1aa1da0cf00a3a824a8e4
fresh-gate: checks passed (5152 files hashed in 2.09 s)
fresh-gate: 2 file(s) matched through their eol conversion
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
STEP api-surface EXIT=0
GATE EXIT=0
```

- **The tests.** 104 `test result:` lines, all ok: 1199 passed, 0 failed, 1 ignored. The wrapper's exit status was 0.
- **No re-run.** No known load row, zombie row or SIGTERM appeared.
- **The 60-second notices.** Among this card's tests, they name only `big_insert_delete_scan`, which has no bound under Limit 7. The rest name other cards' tests.
- **Acceptance lines.**
  - The `test` step covers lines 1–6, and the `wasm32` step covers line 7.
  - I ran lines 8 and 9 on a fresh `--no-local` clone checked out at `a813c597`, with `nucleus/v3-scaffold` set to `5dda0a2f`. Both exit 0.
  - Line 9's merge-base is `9d937c43`, and its name list has 13 entries, all permitted.
  - Line 10 is the `gate.sh` run above.

## 2. The rebase (`git range-diff b40c8fc9..7bbc86a5 9d937c43..c913c3df`)

- **The commits.** 6 are `=`: `a454f0e1`, `55cc8f38`, `ebc3d826`, `9fde85d8`, `fb3fd26d`, and the old verdict commit `c913c3df`. One is `!`: `675ce6af`, the retirement.
- **The `!` commit.** Its one changed hunk is in `src/lib.rs`. Every changed line in that hunk is a context line of the card's patch: outer `-`/`+` with an inner space. The scaffold side's "no step 2's map phase (§13): A-3c-C-C, …; no `write_guard` (§5.6): A-7a;" became "`write_guard` (§5.6): A-7a;". No `+` or `-` line of the card's changed.
- **The resolved block.** At the tip, `lib.rs`'s lines 97–103 read exactly as section 2 of the REWORK verdict prints them, from "no current page map" to "A-4c's tracker checks;".
- **The net change.** `git diff 7bbc86a5 a813c597 -- crates/nucleus-store/src/lib.rs` has three parts:
  - the scaffold's A-3c-C-C bullet text, line 44, from the scaffold side;
  - the conflict resolution;
  - NIT-1.

  The other files that differ from 7bbc86a5 all belong to the scaffold's A-3c-C-C and C-2d work (`buf/*` other than `mod.rs`'s Work 1 sentence, `ck_*`, `wb_*`, `fs_race`). `git diff 9d937c43 a813c597 -- buf/mod.rs` is exactly Work 1's one sentence.

## 3. NIT-1 (`a813c597`)

- **The diff.** It touches one file, `lib.rs`: +2 −6.
  - The three `pub use btree::X;` lines become `pub use btree::{BTree, Inserted, TreeStats};`, which is Work 1's form verbatim.
  - The provenance comment drops its last two sentences, which described the old line-8 pattern.
- **Nothing else changed.** Acceptance line 8, as fixed, passes on the fresh clone (section 1). The `api-surface` step passes.

## 4. The trial merge with `5dda0a2f`

I made a `--no-local` clone, checked out `a813c597`, and ran `git merge --no-ff 5dda0a2f`. The merge is clean: "Merge made by the 'ort' strategy", with nothing unmerged. The scaffold's side since `9d937c43` is C-2d: 13 files, all under `crates/nucleus-sql/` plus `verdicts/C-2d.md`. None of them is in `nucleus-store`. The scratch clone was not pushed.

## 5. Mutants (rows 1, 5, 8)

Each mutant ran on its own fresh `git archive a813c597 nucleus/v3 nucleus/v2 | tar -x -m` extract. Each had a copied pristine target (the runner's `debug/` with the workspace crates' artifacts and `incremental/` removed). Each ran only its binary, with `--no-fail-fast`, all three at once. Each edit's old text occurred exactly once. The extracts and the pristine copy are deleted, and the worktree's `git status` is clean.

| row | edit | binary | result | failing test, line |
|---|---|---|---|---|
| 1 INSERT-ERR-NO-POISON | `op.rs` `Op::run`'s error arm returns `Err(e)` without `fail_stop` | faults | caught | `fault_sweep_read_error` (faults.rs:598, "a failed read_at number 1, in op 133: after op 133 the store is Some(None) where the mark IoError was due"); also `fault_sweep_read_corrupt` (faults.rs:608) |
| 5 COUPLING-EARLY-RELEASE | `write.rs` W4: `let safe = true \|\| …` | smoke | caught | `smoke_insert_get_range_check` (smoke.rs:105, `Internal("T-COUPLING: a split reached a page with no retained parent (S-STORE §6.2)")`) |
| 8 RESERVE-OVER | `write.rs`: `alloc_lpids(plan.new_pages + 1, …)` | faults | caught | `no_lpid_leak_small_values` (faults.rs:721); also the three sweeps, whose card-W clean run fails `leak_check` first ("a leak: the allocated LPIDs are [1, …, 30] and the pages reached are [1, 2, 3, 5, …, 29]") |

All three match the REWORK verdict's rows at the same lines.

## 6. Host smoke

The card has no `## Host smoke` section, so there is nothing to run. The rebase adds no code. Nothing in the diff calls `systemd-run` or reaches a bus socket.

## 7. NITs

The REWORK verdict's NIT-1 is closed by `a813c597`. Its NIT-2 to NIT-7 stand as written there, and none is a defect. No new NIT.

## Follow-ups

**A-4a-D-F1** (doc only; for the next card that edits these files, or a doc card, such as A-4a-E or a doc sweep; P or S). This is restated from the REWORK verdict and re-checked at `a813c597`. Stale references to the retired seed sit in files this card's Touch only or Limits kept out of reach, so they are not this card's defect. Each is now false:
- `src/btree/mod.rs:5–7`: "The seed's `tree` and `pool` stay until card A-4a-D retires them and re-exports this module's handle at the crate root." `src/btree/` is out of Touch (Limit 5).
- `src/lib.rs:30`, in the `buf` (card A-3a) bullet: "No tree uses it yet." Limit 3 confines `lib.rs` to Work 1's edits, and Work 1 does not list this sentence.
- `src/page.rs:109–111` and `:564–565`: the seed's pages written with `id`, `epoch` and `crc` 0 and never sealed, citing `lib.rs`'s "Seed status" clause, which this card deleted. `page.rs` is out of Touch.
- `Cargo.toml:43–54`: the self dev-dependency's comment says it exists "so `tests/model.rs` sees `insert_early_release`", and discusses a `[[test]] model`. Both are gone, and the hook's user is now `tests/btree_model.rs`. `Cargo.toml` is out of Touch.
