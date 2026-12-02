Card: A-4a-E-F1
Class: impl
Card-gate: P
Verdict: MERGE
Gate-tier: S (OWNER DECISION 2026-12-01: tests only, no src/ file in Touch)
Gate-model: zai-coding-plan/glm-5.4
Gate-session: a fresh GLM 5.4 max session (T3 Code review sub-agent, clientRequestId nv3-A-4a-E-F1-gate-1; this agent wrote neither the card nor any commit of the branch, and is not the orchestrator)
Date: 2026-12-01
Gate-exit: GATE EXIT=0
Commit: 95930e683a7a75ada57073f12469af22413bed71
Mutants: each on its own fresh `git archive 95930e68 nucleus/v3 nucleus/v2 | tar -x -m` extract with a copied pristine target (nucleus-store's artifacts deleted), applied by count-asserted replacement, only `-p nucleus-store --test btree_edges` (never --workspace), CARGO_BUILD_JOBS=4, two at a time, the named test `--exact` then the binary whole once, every extract deleted: 1 OWN6 WINDOW-FIRST-NOT-NEAREST (the card's row 1, plan.rs:172) -> split_point_edges at NEAREST, FAIL 20 of 20, "NEAREST at 4096: the left page holds the oracle's first 4 cells", the binary whole 2 passed; 1 failed; 1c CONTROL -> Acceptance lines 2-3 verbatim, 20 of 20, the binary whole 3 passed; 2 G13 GROUP-NEAREST-LE (the card's row 2) -> split_point_edges at GROUP-TIE, FAIL 5 of 5, as before this card, the binary whole 1 passed; 2 failed; MIDPOINT-BY-CELL (the card's suggested own) -> split_point_edges at NEAREST, FAIL 5 of 5, row 1's text, the binary whole 2 passed; 1 failed; OWN-INVERTED-DISTANCE (mine) -> split_point_edges at NEAREST, FAIL 5 of 5, row 1's text, the binary whole 2 passed; 1 failed; OWN-BALANCED-BUILD (mine, a build at the byte-balanced point) -> the binary whole dies at GROUP-TIE before NEAREST (5 of 5), and with NEAREST run first NEAREST alone kills it (3 of 3 and whole, "left" 3 cells where the oracle's are 4); OWN-LAST-IN-WINDOW (mine) -> SURVIVES NEAREST alone (NEAREST passes at all five sizes, 3 of 3, run first), killed by the binary at GROUP-TIE (5 of 5): outside NEAREST's claim; OWN-NEAREST-IGNORES-WINDOW (mine) -> SURVIVES NEAREST alone (3 of 3, run first), killed by the binary at THIRD-LO (5 of 5): outside NEAREST's claim; probe CONTROL (EDGES reordered alone) -> passes
Followups: none

## Verdict in brief

**MERGE** on `95930e683a7a75ada57073f12469af22413bed71` (its parent and base
`67f2bd95f30daaaab9b641cc1fda061570036cf7` = `nucleus/v3-scaffold`, the merge of card/v3-A-4a-G).
A tests-only card: one file, `nucleus/v3/crates/nucleus-store/tests/btree_edges.rs`, +75/-12,
one commit. `GATE EXIT=0`. No defect. Six `NIT:` lines, none on the committed file, no QUEUE row,
no re-gate. Gated at tier R depth under the owner's decision of 2026-12-01 (QUEUE head line 20: a
card whose Touch holds no file under `src/` takes a GLM gate), as the brief
`~/.cache/nv3-review/gates-2026-12-01/BRIEF.md` fixes. Evidence: `~/.cache/nv3-review/gate-A-4a-E-F1/`.

What the card does, and what I checked it against: verdict A-4a-E's follow-up A-4a-E-F1 ("To close
it": a case NEAREST in `split_point_edges` with two in-window boundaries at different distances from
`T/2`, the farther one first, the byte-balanced point different from both, asserted by the test's
own oracle at every page size where the solver finds one, 4096 included, and killing OWN6). Items
1-4 and 6 are closed by this commit; item 5 ("and name it in `plan.rs`'s doc") is a `src/` edit
outside a tests-only card and is ruled a NIT below (NIT 4), not a follow-up row.

## 1. Gate run (GATE-PROMPT step 1)

The scaffold's `fresh-gate.sh` and `git-env.sh`, extracted through the shallow `--no-local` clone
with hooks off, replace objects and grafts off (`01-extract-fresh-gate.sh`, `01-extract.out`,
`02-fg-extract-record.txt`). Printed scaffold id `67f2bd95f30daaaab9b641cc1fda061570036cf7`, no
`EXTRACT FAILED`; `fresh-gate.sh` sha256 `40a5b232…`, `git-env.sh` `8a784782…`, and each extract's
`hash-object --no-filters` equals the scaffold's blob id (`f4914679…`, `d620474d…`). Never the
card's copy, never the main checkout's working file, never the worker's worktree.

Run 2, plainly (no `systemd-run`, as the brief forbids it to this gate) from `~/Workspace/neutron-v3`
(`03-run-fresh-gate.sh`; stdout `03-fresh-gate.out`, stderr `03-fresh-gate.err`):
`PATH=$HOME/.cargo/bin:$PATH CARGO_BUILD_JOBS=8 CARGO_TARGET_DIR=$HOME/.cache/nv3-target/gate-A-4a-E-F1
bash "$fg/fresh-gate.sh" 95930e683a7a75ada57073f12469af22413bed71`. The `fresh-gate:` lines, verbatim:

```
fresh-gate: commit 95930e683a7a75ada57073f12469af22413bed71
fresh-gate: base 67f2bd95f30daaaab9b641cc1fda061570036cf7
fresh-gate: checks passed (5180 files hashed in 2.85 s)
fresh-gate: 2 file(s) matched through their eol conversion
```

```
STEP test EXIT=0
STEP clippy EXIT=0
STEP fmt EXIT=0
advisories ok, bans ok, licenses ok, sources ok
STEP deny EXIT=0
STEP wasm32 EXIT=0
STEP core-paths-selftest EXIT=0
STEP enforcement-tests SKIPPED (no scripts/ or tools/ change)
api-surface: self-test: 235 case(s), 0 failed
STEP api-surface-selftest EXIT=0
api-surface: dependencies and targets of 1 standard-tier crate(s) checked
api-surface: 29 file(s) clean
STEP api-surface EXIT=0
```

The literal last line: **`GATE EXIT=0`**; the script's own exit status 0; no `FRESH-GATE REFUSED`.
The test step (`cargo test -q --workspace`): 112 `test result:` lines, every one `ok`: 1307 passed,
0 failed, 1 ignored; 46 tests printed the harness's "has been running for over 60 seconds" notice
and none failed (`03-fresh-gate.summary.txt`). `cargo test -q` names no binary, so no one line can
be called `btree_edges`' from this output; Acceptance lines 2 and 3 below cover it. **Known load or
zombie rows (FAST-TRACK §3): none.** The enforcement step was skipped (no `scripts/` or `tools/`
change), no test failed, and neither known flaky test (`undo_order`, `sim_halted_off_task`) failed,
so nothing was re-run. The gate's stdout: sha256 `8e24dd5b…`, 862 lines; stderr 0 bytes
(`03-fresh-gate.out`, `03-fresh-gate.err`, `03-fresh-gate.exit.txt`: `SCRIPT EXIT=0`).
Wall time: start 16:30:00 MST, end 17:13:23 MST: **43 min 23 s** (2603 s); load average 15.98 at
the start, 8.6 to 46 during (two other gates' workspace tests and other jobs ran beside it). The
extract `$fg` was removed after the run (`02-fg-extract-record.txt`; copies of the two extracted
scripts, hash-identical, in `tools/`).

Run 1 (`03-run1-killed/`), started 15:27:46 MST with the same extract and the same command, was
killed at 16:27:46 by my own tool's 3600 s background timeout (a SIGTERM to my driver; the script's
trap then ended the gate's container, and its checkout is gone). It is not a gate result and printed
no `GATE EXIT=` line; nothing of it is cited as one. Its stdout, kept whole, shows the same
commit and base lines and `checks passed (5180 files hashed in 10.33 s)`, then the test step under a
host load of 20 to 108 (three gates' `cargo test --workspace` ran beside other jobs): 98
`test result:` lines, every one `ok.`, no failure, when it was cut. Run 2 is the gate result. The scaffold ref and the two extracted
scripts' sha256 were the same at both launches.

## 2. Scope (step 2)

`git diff nucleus/v3-scaffold...HEAD --stat`: one file, `tests/btree_edges.rs`, +75/-12
(`04-scope.txt`). Every changed file is in the card's Touch only (that file and this verdict file).
Nothing under `src/`, `docs/`, `scripts/`, `tools/`, `cards/`, `verdicts/` or `tests/btree_support/`.
One commit beyond the scaffold; the worktree clean before this verdict was written.

**Nothing of the worker's in-worktree mutant is in the commit** (`14-leak-check.txt`): `plan.rs`'s
blob is `af1aeb78efef2f915326b558983f0512159f3714` at the base, the tip, the index and the working
file; the `src/` tree id `5a3aa018a6e73346dc4cdd9b5348ccdaf6b2cc05` at base and tip; the tip's
`plan.rs:172` is `if diff < nearest {`; `nearest == usize::MAX` is in no blob under nucleus-store
at the tip; `git diff --name-only 67f2bd95..95930e68` names only the test file, and the `src/` diff
is 0 bytes.

## 3. Correctness (step 3)

- **Limit 2, mechanically** (`07-limit2-check.py`, `.out`, ALL OK; my own script, independent of the
  pre-gate's). The card's 21 Work 1 fenced blocks are parsed from the card file, never retyped. Each
  Old block occurs once in the Base and is gone from the tip; each New or inserted block is absent
  from the Base and occurs once in the tip. The Base with the eight Old->New replacements and the five
  insertions, at the card's stated anchors (after 449, after 473, before 497, after 726, after 735),
  IS the tip byte for byte (sha256 `48c1cce99dfe3fb2…` on both sides, 1599 lines).
  `split_point_edges`' body, everything after it (the other two tests and their helpers), `oracle`,
  `leaf_splits`, `realize`, `solved` and the helpers are byte for byte the Base's; of the solvers only
  `solve_two_groups`'s two catch-alls change (each gains `| Edge::Nearest`) and `solve_edge` gains its
  arm. `#[test]` count 3 -> 3, the same three names; no added `allow(`, `unsafe`, `unwrap`,
  `expect`, `panic!`, TODO, thread, timing word or environment read; the new helpers return `Option`.
- **The case's numbers, by an independent model** (`11-nearest-model.py`, `.out`) from `page.rs` and
  the test's own oracle, never `plan.rs`: at 4096 (`U` 4052, `Q` 1013) the solver's first `T` is
  4095; costs 352, 1013, 682, 22, 1013, 1013; left shares 0, 352, 1365, 2047, 2069, 3082, 4095;
  window [1365, 2730]; in-window boundaries (2, 1365) and (4, 43); byte-balanced point 3
  (difference 1). The rule takes 4; OWN6 takes 2; a build at the byte-balanced point takes 3. The
  first `T` is `U + 43` at all five sizes (`U = 4Q` at each), so NEAREST has cells at [4096, 8192,
  16384, 32768, 65536], and the control's `--nocapture` run prints that line. The card's numbers are
  right.
- **Six cells where verdict A-4a-E's leaf has five: confirmed from the verdict's numbers.** Its leaf
  (costs 1000, 500, 600, 1000, 1000 at 4096, `T` 4100) has in-window boundaries (2, 1100) and
  (3, 100), the farther first, so OWN6 would fail a test written on it; but its byte-balanced point
  is 3, the nearest boundary's own point, and "To close it" asks for the byte-balanced point to
  differ from both. No five-cell leaf can: every cell costs at most `Q` and `T > U = 4Q > 3Q`, so
  point 1 (left share at most `Q < T/3`) and point 4 (at least `T − Q > 2T/3`) are never in the
  window; two in-window boundaries are points 2 and 3, and their `|2L − T|` is at most `T/3 < T − 2Q`,
  below point 1's and point 4's, so the byte-balanced point is one of them (200 000 random five-cell
  leaves: 1618 with two in-window boundaries, 0 counter-examples). Six cells let point 3 lie inside B.
- **A sweep over every changed function.** `Edge::Nearest`, `EDGES` (eight), `named()` as Work 1 says.
  `Edge::holds`'s arm: exactly two in-window boundaries; the first (`far`: the oracle's `in_window`
  is pushed in key order) farther from `T/2` than the second; `chosen` and `chosen_right` both the
  second (no tie to rule on); `balanced` neither. "The farther one first" is what makes OWN6 (the
  first) differ from the rule; the inner match's new arm is unreachable (the outer arm returns
  first). `solve_nearest` walks `T` from `U + 1` to `U + Q` (five cells at most `U`, the new one at
  most `Q`) and answers the first `T` whose cells realize and pass the predicate. `nearest_cells`:
  `l2 = max(T − (U − Q), ⌈T/3⌉, Q + 21)` puts A's boundary at the window's least admissible share
  with room both sides, `half = T/2` inside B, `l4 = max(half + 21, T − 2Q)` puts B's boundary at the
  least share past the midpoint with `c` at most `Q`; point 5 is at `T − Q > 2T/3`, outside. Exactly
  two in-window boundaries by construction; their distances and the byte-balanced point are judged
  by the predicate before the insert. Every `checked_sub` yields `None` and the next `T` is tried.
  The test's body is the Base's: `m = o.chosen` (4) and the left page must hold exactly the first
  four cells (the kill), then separator, plan, allocation, walk, height, pages, root, LPIDs,
  restarts, `leak_check`; `sizes.contains(&4096)` is asserted per case.
- **Docs on every new item, each true**: the module doc's Mutants paragraph, `Edge`'s doc, the
  variant's, `solve_nearest`'s, `nearest_cells`'s, the test doc's eight cases and its Mutants sentence.
- **The spec**: S-STORE draft 7.28 (sha256 `0101639d…`, the card's; one blob `8b382d9a…` at base and
  tip) §6.4, line 421: "A leaf split **should** prefer a group boundary within the middle third of
  the page", and line 420 the separator sentence. Which of several such boundaries is taken is the
  engine's own rule (`plan.rs:7-16`, `:117`, `:163-177`: "the boundary nearest the byte midpoint,
  ties to the left"), which the card's bindings place exactly (`08-bindings.txt`: 172 is
  `if diff < nearest {`, 171 the distance, 170 the window test, 165 `(balanced, usize::MAX)`). No
  spec sentence is in question; nothing under `src/` changes.
- **PLAN §6.1** (`cards/PLAN-v3.local.md` 579-592): no `unsafe`; no non-test `unwrap`/`expect`/
  `panic` (none added anywhere); docs on the new items; no TODO; `cargo fmt` and clippy `-D warnings`
  are the gate's `STEP fmt` and `STEP clippy` on this commit.
- **The Acceptance lines, re-run** (`13-acceptance.sh`, `13-acceptance.txt`; each VERBATIM from the
  card file through `/bin/sh -c` (dash) from the root of a scratch `--no-local` clone of the tip with
  the scaffold ref beside it, a copy of the pristine target, `CARGO_BUILD_JOBS=4`; never the worker's
  worktree):
  - line 2: rc 0; prints `test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;
    finished in 19.43s`.
  - line 3: rc 0; **20 of 20**, each `test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 2
    filtered out; finished in …s`, 21.97 s (run 1) to 48.78 s (run 10) under a host load of 13 to
    21, and the line `split_point_edges: 20 of 20 runs passed, each under timeout 300`.
  - line 4: rc 0; prints `ok: NEAREST is the eighth edge, with the byte-balanced point at neither
    boundary; timing words: none`.
  - line 5: rc 0; prints `scope: ok` (merge-base `67f2bd95…`, status empty, the diff names only the
    test file).
  - Line 1 (`cargo test -q -p nucleus-store`) was not run on its own: the gate's `STEP test` is
    `cargo test -q --workspace` on this commit, a superset. Line 6 (`bash scripts/gate.sh`) is the
    gate's own run above.
  - Interim Acceptance rule (TOOL-LISTLINE-1-F2): line 2 greps the exact count (`3 passed`), line 3
    checks each run's rc and its exact `1 passed` line, lines 4 and 5 print a line on success. No
    weak line.
- **A first pass of my driver was wrong, not the card** (`13-acceptance.pass1-driver-bugs/`): its
  clone was `--depth 1`, so the tip was a parentless shallow commit and line 5's `git merge-base`
  printed nothing (rc 1), and its `--nocapture` run started from the clone's root (no `Cargo.toml`).
  Lines 2-4 passed there too; pass 2 re-ran lines 2-5 as recorded above.

## 4. Mutation evidence (step 4)

Form as the `Mutants:` line says (`tools/mut.py`, `tools/run_mutant.sh`, `tools/mutants.sh`;
`mut/<row>.{apply,diff,build,runs.log,whole,summary,verdict}`; `mut/00-mutant-table.txt`). Each
extract's `plan.rs` and `btree_edges.rs` hashed to the tip's blobs before the edit; the pristine
target's binary hash was the same before and after the pass; every extract and target copy deleted.

| Row | Edit on the extract | `split_point_edges` `--exact` | Binary whole | Standing |
|---|---|---|---|---|
| 1 OWN6 WINDOW-FIRST-NOT-NEAREST (the card's row 1) | `plan.rs:172` `if diff < nearest {` -> `if nearest == usize::MAX {` | **FAIL 20 of 20** at NEAREST: "NEAREST at 4096: the left page holds the oracle's first 4 cells" (`left` 2 cells, A's; `right` 4, the oracle's A's and B's); the seven cases before it ran at all five sizes every time | `2 passed; 1 failed` (`split_point_edges`) | **killed**, as the card's "Done when" (20 of 20) |
| 1c CONTROL | none | lines 2-3 verbatim, **20 of 20**; `--nocapture` prints `NEAREST: ran at [4096, 8192, 16384, 32768, 65536]` | `3 passed` | passes |
| 2 G13 GROUP-NEAREST-LE (the card's row 2) | `:172` -> `if diff <= nearest {` | **FAIL 5 of 5** at GROUP-TIE: "GROUP-TIE at 4096: the left page holds the oracle's first 2 cells" (the tie taken right: `left` 4, `right` 2); NEAREST not reached, as before this card | `1 passed; 2 failed` (`split_point_edges`; `split_cascades_two_nonroot_levels`, "at 4096: the plan") | **killed**, as the card says |
| MIDPOINT-BY-CELL (the card's suggested own) | `:171` -> `let diff = m.abs_diff(n / 2);` | **FAIL 5 of 5** at NEAREST, row 1's text (by cell 2 and 4 tie about the middle cell 3, the first wins: the engine took 2) | `2 passed; 1 failed` | **killed** |
| OWN-INVERTED-DISTANCE (mine: the farthest in-window boundary) | `:171` -> `let diff = total - left(m).saturating_mul(2).abs_diff(total);` | **FAIL 5 of 5** at NEAREST, row 1's text (the engine took 2) | `2 passed; 1 failed` | **killed** |
| OWN-BALANCED-BUILD (mine: no boundary is ever taken, a build at the byte-balanced point) | `:172` -> `if diff > nearest {` | the binary as it is **FAILs 5 of 5** at GROUP-TIE (before NEAREST: `left` 3, `right` 2) | `2 passed; 1 failed` | **killed** by the binary; and see the probe |
| probe: OWN-BALANCED-BUILD with `Edge::Nearest` first in `EDGES` (a scratch test-side edit on the extract) | the same + the reorder | **FAIL 3 of 3** at NEAREST, 0.03-0.04 s: row 1's text (`left` 3 cells, the byte-balanced point; `right` 4) | `2 passed; 1 failed` (at NEAREST) | **NEAREST alone kills it**: the card's claim that the case tells the rule from a build at the byte-balanced point holds |
| OWN-LAST-IN-WINDOW (mine: `if true {`) | `:172` -> `if true {` | the binary as it is FAIL 5 of 5 at GROUP-TIE (`left` 4, `right` 2) | `1 passed; 2 failed` | **killed** by the binary; see the probe |
| probe: OWN-LAST-IN-WINDOW, Nearest first | the same + the reorder | NEAREST **passes at all five sizes** (3 of 3: `NEAREST: ran at [4096, …]` then GROUP-TIE fails) | `1 passed; 2 failed` (GROUP-TIE, the cascade test) | **survivor of NEAREST alone, outside its claim**: with the farther boundary first, the nearest is also the last in-window one, so NEAREST cannot tell "nearest" from "last"; GROUP-TIE (the tie taken right, the later boundary) owns it and kills it |
| OWN-NEAREST-IGNORES-WINDOW (mine: the window test dropped from the choice) | `:170` -> `if !entry::same_group(&before.0, &after.0) {` | the binary as it is FAIL 5 of 5 at THIRD-LO ("THIRD-LO at 4096: the left page holds the oracle's first 4 cells": the out-of-window boundary taken, `left` 3) | `2 passed; 1 failed` | **killed** by the binary; see the probe |
| probe: OWN-NEAREST-IGNORES-WINDOW, Nearest first | the same + the reorder | NEAREST **passes at all five sizes** (3 of 3), then BAL-TIE, GROUP-TIE, WIN-LO, WIN-HI pass and THIRD-LO fails | `2 passed; 1 failed` (THIRD-LO) | **survivor of NEAREST alone, outside its claim**: both of NEAREST's boundaries are in the window, so the window term cannot decide anything on its leaf; the window's bounds are WIN-LO, WIN-HI, THIRD-LO and THIRD-HI's, and THIRD-LO kills it |
| probe: CONTROL (the reorder alone) | `Edge::Nearest` first in `EDGES` | **PASS** 2 of 2 | `3 passed` | the reorder changes nothing |

Kills: every mutant that makes the engine take point 2 (OWN6, MIDPOINT-BY-CELL, the farthest) or
point 3 (the byte-balanced build) on NEAREST's leaf fails NEAREST with the card's text. Survivors of
NEAREST alone: two, each a wrong rule that picks the same point 4 on this leaf (the last in-window
boundary; the nearest boundary without the window), each killed by the binary at an earlier case,
each outside the case as verdict A-4a-E specifies it ("the farther one first"). Neither is a defect
of the test. The brief's "OS-thread rows 10 times --exact" and "harness rows" do not apply: the test
has no thread and no clock, and no row can hang.

## 5. Findings (step 6)

**DEFECT: none.** The commit is the card's Work 1 byte for byte; scope is clean; `GATE EXIT=0` with
no known load or zombie row; the case runs at all five page sizes with 4096 asserted; it kills OWN6
in 20 of 20 runs with the card's text; the control passes 20 of 20; the rule it pins is the engine's
own (`plan.rs:163-177`) and no spec sentence is in question.

`NIT:` lines (wording and style; no QUEUE row, no re-gate, FAST-TRACK §2; none on the committed file):

- NIT-1: card, Mutants row 1 (`cards/A-4a-E-F1.local.md:305`; the author's PRECHECK and the worker's
  RESULT repeat it): "(its `left:` is A's and B's four cells: the first boundary's left page)" has
  the panic's two fields swapped. The assertion is `assert_eq!(shape.left, want_left, …)` (tip
  909-912): `left:` is the engine's left page and `right:` the oracle's. Under OWN6 my 20 runs print
  `left:` 2 cells (A's two) and `right:` 4 cells (A's and B's). The kill text, which is what the card
  says must appear, is exact.
- NIT-2: card, Work 0 (c) (`:47`): the §6.4 phrase is quoted without markdown's `**should**`, where
  the card's own lines 6 and 34 carry the markers, so a literal grep of (c)'s words finds nothing
  (the bytes are `**should** prefer`, `docs/S-STORE.md:421`). Read as passing: (c) names no command,
  and the sha256 pins the very bytes. Not a question for Opus: the sentence's words are there.
- NIT-3: card, Notes "Why six cells" (`:335`): "point 4's ... so over `U − Q`" does not by itself put
  point 4 past `⌊2T/3⌋` (with `T` near `U + Q` that bound reaches `10Q/3`, over `U − Q = 3Q`); the
  step that closes it is `l4 ≥ T − Q > ⌊2T/3⌋`, true since `T > 3Q`. The conclusion is right.
- NIT-4: `src/btree/plan.rs:15-16` (outside this card, which is tests only; Limit 4 and the Notes say
  so): the module doc names `split_prefers_group_boundary` and `split_orders_exhaustive` as the tests
  of the leaf-point invariant; `split_point_edges` (NEAREST) now pins the nearest choice and should
  be named there. This is verdict A-4a-E's "To close it" item 5. **Ruling: a NIT, not a follow-up
  row of this card.** FAST-TRACK §2 and §6: a follow-up (`<ID>-F<n>`) is for a defect or a spec gap,
  and a defect is "a wrong or unsafe engine behaviour, a test that does not test what it claims, or a
  spec gap a later card must close". This is none: no behaviour is wrong, no test misclaims, no spec
  sentence is missing (PLAN §6.1 asks a module header to state the invariants it owns and cite the
  spec §, which `plan.rs:7-16` does; its test list is incomplete, not false: both tests exist and do
  test the invariant). §6 names the carrier: "The next card that touches that file applies it". For
  the orchestrator: no drafted card touches `plan.rs` (A-4b's draft Touch omits it and its Do-not
  names it), so the carrier is this line until a card edits the file, or Opus's batch audit under the
  owner's decision makes it a row with its ruling.
- NIT-5: the worker's RESULT, judgment call 2, says OWN6 stayed in its worktree's `plan.rs` "~30 s";
  its own attempt log gives about 80 s (applied 05:14:21; the hand restore's `cmp` verified by
  05:15:43; `15-worker-timeline.txt`), and the commit at 05:17:56 added only the test file. Nothing
  of the mutant is in the commit (section 2). A note on the report's accuracy. The worker also ran
  its mutants in its worktree rather than on extracts; the card's Mutants section addresses the gate,
  and section 4 is the evidence.
- NIT-6: card, "For the gate", "What the case does not pin" (`:331`): it names the tie and the exact
  midpoint; it could also name that NEAREST alone does not tell "nearest" from "last in-window" (its
  farther-first leaf makes them one boundary), which GROUP-TIE owns. For the batch audit that re-runs
  a mutant or two: `if true {` at `plan.rs:172` passes NEAREST run first and dies at GROUP-TIE.

An observation for the merge pass, not a finding against the card: the scaffold's
`scripts/enforce-lib.sh` (`check_merge`) takes `Gate-tier` as `P|S` exactly and refuses an S verdict
on a card whose `Gate:` is P; this file carries the header the brief fixes (`Gate-tier: S (OWNER
DECISION 2026-12-01: …)` on a card with `Gate: P`), so `merge-card.sh` as it stands at
`67f2bd95` will refuse it until the owner's decision is written into the tooling or the card, as
the QUEUE head line says is due on Dec 4.

## Follow-ups

None. A-4a-E-F1's six "To close it" items: 1-4 and 6 are closed by this commit; item 5 is NIT-4.

## Evidence

`~/.cache/nv3-review/gate-A-4a-E-F1/`: `00-tip-start.txt`; `01-extract-*`, `02-fg-*` (the extract);
`03-fresh-gate.{out,err,uptime.txt,exit.txt}` (the gate run); `04-scope.txt`;
`05-card-diff.full.diff`, `06-btree_edges.{base,tip}.rs`; `07-limit2-check.{py,out}`;
`08-bindings*.txt`, `08-*.base.*`; `09-verdict-A-4a-E.base.md`; `10-pristine-*`;
`11-nearest-model.{py,out}`; `12-mutants-check.txt`; `13-acceptance.{sh,txt}`, `13-line*.txt`,
`13-control-nocapture.txt`, `13-acceptance.pass1-driver-bugs/`; `14-leak-check.{sh,txt}`;
`15-worker-timeline.txt`; `16-review-notes.md`; `mut/`, `tools/`.
