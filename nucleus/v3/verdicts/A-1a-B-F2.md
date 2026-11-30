Card: A-1a-B-F2
Class: core
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session e84db698-5844-4065-b93e-47aad96961e9 (T3 Code review sub-agent of the orchestrator in T3 thread 45584af2; seventh independent P gate, round 7, narrow confirming gate under the owner's ruling "Fix 5, then accept"; this agent wrote neither the card nor its commits)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: fb53eecf424f11e30ab042e49987df4a8bb6dd51
Mutants: BASELINE self-test 235/0 + xtask unit 48/0; X144 -> B6-UNBOUND-VARIABLE-BEHIND-PADDING-RULE, B6-CONTROL-BOUND-IN-SECOND-RULE, B6-CONTROL-MACRO-RULES-AT-END-OF-FILE + rule_m_exempts_only_a_rule_s_metavariable_and_a_nested_call; X134 -> B6-UNBOUND-VARIABLE-IN-RULE, B6-UNBOUND-VARIABLE-BEHIND-PADDING-RULE + rule_m_exempts_only_a_rule_s_metavariable_and_a_nested_call; G1-SLICE-INTO-TRANSCRIBER (own) -> B6-UNBOUND-VARIABLE-IN-RULE, B6-UNBOUND-VARIABLE-BEHIND-PADDING-RULE + rule_m_exempts_only_a_rule_s_metavariable_and_a_nested_call; G2-NAME-INDEX-OFF-BY-ONE (own) -> B6-CONTROL-METAVARIABLE-OWN-NAME, B6-CONTROL-BOUND-IN-SECOND-RULE + 3 unit tests
Followups: none

## Scope of this gate

On 2026-11-30 the owner ruled "Fix 5, then accept". This gate checks only two things: that the single finding of the sixth gate's verdict (7241c629, on 91347e52) is fixed, and that nothing regressed. That finding was `rule_bindings` slicing `t[rules_start.min(m)..m_end]` while it indexed per rule. It did not hunt for new bypass shapes, and it saw none in passing.

## Fresh gate

The scaffold's `fresh-gate.sh` was extracted through the shallow `--no-local` clone. The scaffold id printed was 3fe2366f40448157869521b813a49c4bac548f53. It ran under `systemd-run --user --scope -p CPUWeight=10000`.

    fresh-gate: commit fb53eecf424f11e30ab042e49987df4a8bb6dd51
    fresh-gate: base 3fe2366f40448157869521b813a49c4bac548f53
    fresh-gate: checks passed (5092 files hashed in 1.63 s)
    fresh-gate: 2 file(s) matched through their eol conversion
    STEP test EXIT=0 / clippy 0 / fmt 0 / deny 0 / wasm32 0 / core-paths-selftest 0
    gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/scripts/check-api-surface.sh nucleus/v3/scripts/gate.sh nucleus/v3/scripts/test-enforcement.sh
    STEP enforcement-tests EXIT=0
    STEP api-surface-selftest EXIT=0
    STEP api-surface EXIT=0
    GATE EXIT=0

stderr was empty, and the wrapper exited with 0. There were no load or zombie rows, and nothing was re-run.

Host smoke: the card has no `## Host smoke` section, so it does not apply.

## Findings

1. **The fix is right.** Between 91347e52 and fb53eecf, the code change in `xtask/src/api_surface.rs` is the one line `t[rules_start.min(m)..m_end]` -> `t[m..m_end]`, plus its comment. The slice now starts at `m`, so the filters' `t[k + m + 1]` indexes the same tokens the enumerate walks. `k + m + 1 <= m_end` holds, so there is no out-of-bounds read. `rules_start` is still used, since `m` starts there. The other changes are tests only: a P5 case in the rule-M unit table, a set-per-rule assertion over a four-rule macro and over an end-of-file macro, one bound-in-second-rule control, and three self-test fixtures.
2. **The sixth gate's probes on the tip** (its `cases-r6`, real lint + `cargo check`, each CHECK=0):
   - P1, P2 and P5 at padding 4, 5 and 6 are refused, each at `lib.rs:2: macro call! is given root_page`.
   - P3 is clean.
   - P4 is clean with no panic. Its lint output is the two normal lines.
3. **No regression in the probes.** Every earlier round's probe was replayed on the tip: cases-new, r2, r3, r4 and r5, including fixtures H1–H5, M7 and M8. All 85 cases give the same lint status as the sixth gate's replay-all record, and H1–H5, M7 and M8 are still refused.
4. **No regression in costs.** `cost.sh --faithful` was run with 91347e52 and fb53eecf on the same scaffold, cd3bdfa6. The two give identical counts:
   - 4331 for the plain fixture, and 1239 for the faithful run (1204 J3, 19 short form, 3 handed, 13 rule M);
   - 408 and 248 under `nucleus_store::tree`.
   - Timings stay under a second each.
5. **46 against 53 comes from the scaffold, not the lint.** `nucleus-sql` alone was run under each lint, on two merges: one with 5dda0a2f (before A-4a-D) and one with 3fe2366f.
   - With `tree::BTree` listed on 5dda0a2f, both lints give 53.
   - With `btree::BTree` or `tree::BTree` listed on 3fe2366f, both lints give 46.
   - The lints agree with each other on each scaffold, so only the scaffold moves the count.
6. **The trial merge is clean.** `git merge-tree --write-tree 3fe2366f fb53eecf` gives ed9962b2, as the card states. On that tree, `test-enforcement.sh` passed 1009 rows with 0 FAIL ("all passed", rc=0).
   - This card's GS29, GS30 and AS1 rows are ok.
   - All 26 of TOOL-LISTLINE-1's added row templates are ok. Its `$c` scan row expands to 10 rows, all ok.
7. **The card's fix-5 text matches the code.** Judgment call 29 and the scope paragraph say "fb53eecf slices the rule's own matcher, `t[m..m_end]`". X144's definition and named catchers match what this gate observed, case for case.
8. **Scope.** The changed files are the seven Touch-only paths plus this verdict. None of the card's Acceptance lines captures `cargo test` stdout, so the interim TOOL-LISTLINE-1-F2 rule is not engaged.

NIT: Notes judgment call 29 still calls 5dda0a2f "the scaffold as it stands at the delivery". At delivery the scaffold was 3fe2366f, which the Notes paragraph on costs states correctly. This is wording only.

NIT, about the gate's own probe and not the card: N14-rename-in-group (`use crate::{call as cc};` without `#[macro_export]`) does not compile (E0432), even though the sixth gate's record says CHECK=0. The lint refuses it either way.

Every mutant was run on a fresh `git archive | tar -x -m` extract, with a copied pristine target, and all extracts were deleted afterwards. The worktree was not touched, apart from this file.
