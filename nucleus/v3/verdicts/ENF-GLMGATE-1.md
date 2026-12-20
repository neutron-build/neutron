Card: ENF-GLMGATE-1
Class: core
Card-gate: P
Verdict: MERGE-WITH-FOLLOWUPS
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: nv3-ENF-GLMGATE-1-gate-1 (T3 Code review sub-agent of T3 thread 45584af2-e651-490e-862c-3402320cffa3; independent P gate, risk tier R; it wrote neither the card nor any commit of the branch)
Date: 2026-12-19
Gate-exit: GATE EXIT=0
Commit: 9da3271b635c464234d5e93d2487273b0399da90
Mutants: 56, each planted by this gate's own planter in its own fresh `git archive 9da3271b nucleus/v3 nucleus/v2 | tar -x -m` extract, whole suite per mutant, private /run/user tmpfs, six lanes; PRISTINE 1064 ok. All 25 of the card's caught with exactly the rows it names (GG-1..GG-18, Z-1..Z-7; GG-12 by the count, 45 for 46; Z-3 also aborts the suite). Sweep, 27: 19 caught, 8 not (S-01, S-02, S-03, S-04, S-11, S-14, S-15, and S-20, which changes no decision). Own, 4: O-1, O-2, O-4 caught, O-3 not. The table is below; every shape a survivor admits is refused by the commit under this verdict.
Followups: ENF-GLMGATE-1-F1

## Verdict in brief

**MERGE-WITH-FOLLOWUPS.** The committed rule does what the card and OWNER DECISION 2026-12-01 item (1) say. **Nothing refused before now passes, other than a tier-S verdict that cites the decision, on a `Gate: P` card, whose every changed path (its own verdict file excepted) is under `nucleus/v3/crates/<crate>/tests/`.** No defect was found in the code. Nine mutants of this gate's survive: seven sweep mutants and O-3 show shapes no row pins, and one (S-20) changes only an extra refusal line. They are one follow-up, not a rework: all 25 named mutants are caught, and the code refuses each of those shapes today.

**The three committed verdicts merge as they are:** A-4a-E-F1 `83b04a7e`, A-4a-G-F1 `3f8e9160`, A-4c0-T-F1 `c6622445`. None needs a re-verdict commit.

## Fresh gate

- Scaffold `f4130fce802360a08391e7186d4db46b25332802`, also the branch's base. `fresh-gate.sh` and `git-env.sh` extracted through the shallow `--no-local` clone; no EXTRACT FAILED line.
- Under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, `CARGO_BUILD_JOBS=4`, 17:27:32 to 17:50:36 MST. No mutant lane ran beside it; light git probes did.
- `fresh-gate: commit 9da3271b635c464234d5e93d2487273b0399da90`; `fresh-gate: base f4130fce802360a08391e7186d4db46b25332802`; `fresh-gate: checks passed (5181 files hashed in 1.59 s)`; `fresh-gate: 2 file(s) matched through their eol conversion`.
- `STEP` test, clippy, fmt, deny, wasm32, core-paths-selftest, enforcement-tests, api-surface-selftest, api-surface: each `EXIT=0`. `gate: enforcement-tests runs: the change touches the tooling: …` names the card's four files. Literal last line `GATE EXIT=0`.
- Cargo: 1308 passed, 0 failed, 1 ignored. `test-enforcement: all passed`; 46 numbered `GLM gate` rows and 8 premises `ok`; no FAIL line in the log, so no known load row and no re-run.
- stderr held one line, `sh: 0: getcwd() failed: No such file or directory`; no step failed.

## Scope and Acceptance

- The diff is exactly the four Touch-only files. `test-enforcement.sh` is +167 and 0 removed, byte for byte the card's Appendix A. `is_core`, `chain_carry`, both frozen lists, `vfield`, `_changed_names` and the Commit and tip rules are untouched.
- Acceptance 1 on a fresh extract: rc 0, 1064 ok, 46 + 8. Line 2: rc 0. Line 3: rc 0, three `merged` lines, `audit: ok (203 commits)`. Line 4 is the fresh gate.
- shellcheck: no new kind of finding in the three scripts; three existing notes (SC2317, SC1091, SC2031) count higher because of the added rows.
- No `## Host smoke` section; not an experiment card.

## Ways around the rule (base against tip, real git objects, `probe/grid.sh`)

3,990 cases, each asked of the scaffold's `check_merge` and the branch's, against an oracle written by hand for each path: **104 newly accepted, all cited tests-only; 0 newly refused; 0 unexpected.** Outside a P gate with a tier-S value the two outputs are byte-identical (2,094 cases).

| Attempt | Result, merge and audit |
|---|---|
| a `src/` file edited, deleted, mode-changed, or turned into a symlink into `tests/` | refused |
| a `src/` file renamed into `tests/`, and a test renamed into `src/` | refused: `--no-renames` lists both paths |
| `tests` itself replaced by a symlink, a file or a gitlink; a crate replaced by a symlink | refused |
| look-alikes: `crates/a/src/tests/`, `crates/a/b/tests/`, `crates/tests/a.rs`, `Tests/`, `testsx/`, `tests.rs`, `bench/*/tests/`, `spikes/*/tests/`, `nucleus/v2/…/tests/`, a root `crates/`, names holding a newline | refused |
| `Cargo.toml` (alone or beside a test), `build.rs`, `benches/`, `examples/`, a crate's `.gitattributes`, `CORE_PATHS`, `scripts/`, `docs/`, `.gitmodules`, another card's verdict, the verdict README | refused |
| Touch only lists a `src/` file, a glob like `crates/*/tests/*.rs`, or nothing; the card's own Gate is S | refused in merge mode; the audit has no card (row 15 pins that limit) |
| Touch only names other test files than the diff | accepted: neither script has ever compared the two lists, for P verdicts either; the runner and the gate's scope step do |
| 23 spellings of Gate-tier by 11 of Card-gate | only `S (…decision…)` with `P` or `P (…)` is new |

Inside `tests/` a deletion, a mode change, a symlink, a gitlink and a file name of any kind are accepted. That is the decision's own scope ("no file under src/"). No `src/` file, manifest or `build.rs` of the v3 crates includes a file from `tests/`, so none of these reaches production code. A deleted test is the one a batch audit should look for.

`touch_entries` gives the same list as `run_card.py`'s own expressions on all 281 card files. On four odd shapes (CRLF, a doubled heading, a no-break space, a fenced heading) they differ, each time towards refusal.

## End to end

- Through the branch's scripts in a throwaway clone: the three verdicts merge (rc 0); the pass holds 3 merges and changes exactly `tests/btree_edges.rs`, `tests/ck_map.rs`, `tests/timed_wait.rs` and adds the three verdict files; `audit: ok (203 commits)`. The branch's audit of the scaffold alone: `audit: ok (200 commits)`.
- Control: the scaffold's own `merge-card.sh` refuses each with the three lines the card quotes, and its audit refuses the pass.
- Rehearsal of the real pass, with this verdict's text as a stand-in commit and a copy of the QUEUE holding the follow-up row: the pass's own scripts merge ENF-GLMGATE-1 first, then the three (rc 0 each), and the pass's audit prints `audit: ok (204 commits)`. Without the follow-up row ENF-GLMGATE-1 is refused, and so are the three. `QUEUE.local.md` has no final newline, so a row appended blindly is glued to its last line and is not seen.

## The five rulings

Sound, each checked against the code and the decision's WHY.

- **Q1** (the remark stands; one shape, one place): right, and narrower than the draft. It is why no P verdict and no S card reads differently.
- **Q2** (the allowlist): stricter than the decision's "no file under src/". That errs towards a P gate: a manifest or `build.rs` can change what ships.
- **Q3** (nothing on the model): right. `Gate-model` is text, as `Gate-tier: P` already is; the README's trust limit says so.
- **Q4** (Card-gate's remark is read only beside a tier S that carries one) and **Q5** (the rows): right.
- The three open points (the literal date, no lift for an S card, the `CORE_PATHS` header left for a later card) are each answered in the Revision section.

## Mutants

| Mutant | Rows that failed |
|---|---|
| GG-1 | p2, p4, p5, p6, p7, 7, 8, 9, 10, 11, 12, 13, 14, 23, 24, 25, 26, 28, 41, 42, 43 |
| GG-2 | p2, p5, p6, p7, 12, 13, 23, 24, 25, 26, 28, 43 |
| GG-3 | 18, 19, 20, 38 |
| GG-4 | 20 |
| GG-5 | 21 |
| GG-6 | p4, p5, p6, p7, p8, 7, 14, 16, 17, 28 |
| GG-7 | p5, 28 |
| GG-8 | 7, 8, 9, 10, 11, 12, 13, 23, 24, 25, 26, 41, 42, 43 |
| GG-9 | 7, 8, 10, 11, 25, 26 |
| GG-10 | 1, 2, 3, 4, 5, 6, 27, 32, 33, 39, 40 |
| GG-11 | 32, 33 |
| GG-12 | none; 45 numbered rows, not 46 (Acceptance 1's count) |
| GG-13 | 35 |
| GG-14 | 21, 34, 35, 44 |
| GG-15 | 44, 46 |
| GG-16 | 12, 13, 23, 24, 41, 42, 43 |
| GG-17 | p1, 39, 40 |
| GG-18 | 34, 46 |
| Z-1 | 38 |
| Z-2 | 37 |
| Z-3 | `S card, S verdict, spikes only: merges` and five other S-card rows; the suite aborts |
| Z-4 | p2, p4, 7, 8, 9, 10, 11, 14, 41, 42 |
| Z-5 | p7 |
| Z-6 | p8 |
| Z-7 | p2 |
| S-01-no-anchor | **UNCAUGHT** |
| S-02-crate-any-depth | **UNCAUGHT** |
| S-03-any-v3-dir | **UNCAUGHT** |
| S-04-no-section-end | **UNCAUGHT** |
| S-05-keep-backticks | p3 |
| S-06-first-entry-only | p4, 7, 14 |
| S-07-own-not-exempt | p3, 1, 2, 3, 5, 6 |
| S-08-empty-list-ok | p8, 16 |
| S-09-any-entry-enough | p4, p5, p6, p7, 7, 14, 28 |
| S-10-glob-uncut | p5, 28 |
| S-11-cut-star-only | **UNCAUGHT** |
| S-12-missing-card-ok | p8, 17 |
| S-13-card-arg-unread | 1, 2, 3, 4, 5, 6, 27, 32, 33, 39, 40 |
| S-14-tier-tail | **UNCAUGHT** |
| S-15-gate-tail | **UNCAUGHT** |
| S-16-uncited-silent | 18, 19, 20, 38; 2 older rows |
| S-17-elif-dropped | 21, 22 |
| S-18-touch-in-audit | 2, 6, 15, 33, 40 |
| S-19-touch-err-dropped | 7, 14, 16, 17, 28 |
| S-20-glm-kept | **UNCAUGHT** (same decision) |
| S-21-pathrule-on-glm | 7, 23, 25 |
| S-22-lift-any-path | 8, 10, 11, 26 |
| S-23-no-lift | 1, 2, 3, 4, 5, 6, 15, 27, 32, 33 |
| S-24-core-rule-off-for-S | 7, 8, 10, 11, 25, 26, 36, 37; 7 older rows |
| S-25-renames-followed | 43; 3 older rows |
| S-26-touch-refusal-dropped | 7, 14, 16, 17, 28 |
| S-27-queue-as-card | 1, 2, 3, 4, 5, 6, 27, 32, 33, 39, 40 |
| O-1-pathrule-merge-only | 8, 9, 11, 13, 24, 26, 42 |
| O-2-one-test-file-enough | 12, 13, 43 |
| O-3-audit-cites-anything | **UNCAUGHT** |
| O-4-tier-promoted | 7, 8, 10, 11, 25, 26, 45 |

One known load row (`runner e2e: Z: K's SIGTERM shape …`) also failed in S-25's lane; it is not counted.

**The survivors.** `probe/survivors.sh` asks each shape of the commit and of the mutant: the commit refuses all of them.

- **O-3**: the audit accepting a tier-S verdict that cites nothing. Rows 18 to 20 and 38 test the citation in merge mode only. The most useful gap to close, since the audit is what catches a hand-made merge.
- **S-01, S-02, S-03**: `tests_path` without its anchor, with a crate segment of any depth (`crates/a/src/tests/x.rs`), or for any v3 directory (`bench/n/tests/a.rs`). Premise 2 names `src/`, `bench/` and `spikes/`, and its table tries one path of each, none with a `tests/` inside. I read its claim as that table, as Work 4 states it, so this is a gap beside the row and not a false row.
- **S-04**: an empty Touch only followed by test bullets in a later section. **S-11**: a `?` glob before `tests/`. Both are merge mode only, and the path rule still judges the change.
- **S-14, S-15**: text after the remark's closing parenthesis; `Card-gate: P | S (x)` beside a cited tier S.
- **S-20**: `glm=0` dropped. The refusal stands; only an extra CORE line is lost. No row needed.

A later edit that opened one of these would touch `scripts/`, so it would run the suite and take a P gate. That is why this is not a blocker.

## NITs

- NIT: `touch_entries`' comment says the runner and it "never disagree"; on the four odd shapes above they do, safely.
- NIT: the README's "whose Touch only holds no file under `src/` (tests only)" is wider than the rule two sentences later (`crates/<crate>/tests/` alone). The later sentence governs.
- NIT: the citation is a substring, so `S (not under OWNER DECISION 2026-12-01)` cites it. It is a trace, as the comment says.

## The implementer's evidence

- Its whole-suite table holds GG-1 to GG-12 only. GG-13 to GG-18 and Z-1 to Z-7 have mini-suite runs, where Z-3 is UNCAUGHT because its row is outside that suite. A scratch directory named for GG-13 shows the run was cut there. This gate ran all 25 on the whole suite.
- Its other claims that this gate re-ran (Acceptance 1 to 3, the control, the grid's conclusion) hold.

## Follow-ups

- **ENF-GLMGATE-1-F1** (Gate P, `scripts/test-enforcement.sh` only, additions only; not blocking): rows for the shapes above. (a) Audit mode refuses a bare `S`, and a remark citing nothing, on a tests-only range of a P card (`cmg GL8a`, `cmg GL8b`; kills O-3). (b) `tp_no` also takes `crates/a/src/tests/x.rs`, `bench/n/tests/a.rs`, `spikes/e/tests/a.rs` and `spikes/nucleus/v3/crates/x/tests/a` (S-01 to S-03). (c) `tt_none` takes an empty Touch only followed by test bullets under `## Read` (S-04), and `tt` a `nucleus-?` glob (S-11). (d) `S (<cited>) tail`, and `Card-gate: P | S (x)` beside a cited tier S, are refused (S-14, S-15). Its mutants are those eight, whole suite.
