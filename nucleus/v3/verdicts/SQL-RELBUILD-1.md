Card: SQL-RELBUILD-1
Class: core
Card-gate: P
Verdict: MERGE
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: nv3-SQL-RELBUILD-1-gate-1 (Claude Code session 5aa7542f-62ab-412a-bab3-469805008a1a, parent thread 45584af2-e651-490e-862c-3402320cffa3; it wrote neither the card nor the commit)
Date: 2026-12-20
Gate-exit: GATE EXIT=0
Commit: 9c01ad787e10e33ec418ef4a285621ea067eaf9d
Mutants: 1 CAUSE-RESTORED -> Acceptance line 3, 2 ATTRIBUTE-ON-THE-VICTIM -> Acceptance line 3, 3 ATTRIBUTE-AS-HINT -> Acceptance line 3, 4 OPT-LEVEL-OVERRIDE -> Acceptance line 3, O1 DOC-LINE-REMOVED -> Acceptance line 7
Followups: none

## Summary
One attribute, `#[inline(never)]` on `Expr::for_each`, and ten doc lines. With
it the crate builds in release at opt-level 3 under `ulimit -v 10485760` and
`timeout 300`; without it the same build runs LLVM out of memory. No defect.

One claim in the card's research is wrong and is corrected below (finding 1):
the crate holds a third recursive visitor cycle, which this attribute does not
cover. It builds today and it built in every probe here.

## The runner did not pass this card
Only line 6 of Acceptance passed under the runner. Lines 1 to 5 failed in every
attempt because the orchestrator deleted the card's cargo target directory just
after the launch, so the sandbox's builds had a read-only path. Line 7 failed
because its `git diff` paths were relative to `nucleus/v3` and matched nothing.
The implementer then hit its usage limit. **The runs below are the evidence for
lines 1 to 5 and 7; there is no passing runner run behind this verdict.**

## Gate run
- `fresh-gate.sh` from a `--no-local` shallow clone of scaffold
  `4c073d4285a84eb8e2dc93a56dba73d436aa338e`, CPUWeight 10000,
  `CARGO_BUILD_JOBS=4`: `checks passed (5188 files hashed in 1.59 s)`, every
  STEP `EXIT=0`, `enforcement-tests SKIPPED (no scripts/ or tools/ change)`,
  1310 tests passed, 0 failed, 1 ignored, last line `GATE EXIT=0`, rc 0.
- **Scope: ok.** One commit on the scaffold tip; `git diff --numstat` is
  `11 0` on `src/statement.rs` and no other file. The text is the card's New
  block.

## Acceptance (a fresh `--no-local` clone, its own target directory)
| Line | Exit | Last line |
|---|---|---|
| 1 | 0 | `ok: the crate builds` |
| 2 | 0 | `ok: 11 test binaries, every test passed` |
| 3 | 0 | `ok: nucleus-sql builds in release at opt-level 3 under ulimit -v 10485760 and timeout 300` |
| 4 | 0 | `ok: lint and format` |
| 5 | 0 | `api-surface: 29 file(s) clean` |
| 6 | 0 | `ok: Expr::for_each is never inlined, and its doc says why` |
| 7 | 0 | `ok: scope, and the diff is eleven added lines and none removed` |

**The line 7 correction is sound.** `:/` anchors a path at the repository's
root whatever the current directory. With the old relative paths the line fails
on this commit (the diff is empty, so the count is 0, not 11): a false red,
never a false green. With the correction it still fails when a doc line is
removed (O1). Its counts do not see a blank line added or removed; `--numstat`
above does, and it agrees.

**Release suite**, under the cap: rc 0, 14 passed, 0 failed, `t_priv_record`
and `t_priv_check` among them.

## Mutants
Each on a fresh extract with its own target directory, at most two builds at
once, every build under the cap; line 3 passes on the pristine tree before and
after.

| Mutant | Result |
|---|---|
| 1 CAUSE-RESTORED | caught: `rustc-LLVM ERROR: out of memory`, `FAIL … (rc=101)` |
| 2 ATTRIBUTE-ON-THE-VICTIM | caught: the same |
| 3 ATTRIBUTE-AS-HINT | caught: the same |
| 4 OPT-LEVEL-OVERRIDE | caught by the read of the build: it finishes, `FAIL … (rc=0)` |
| 5 control, fat LTO and one codegen unit | passes with the fix; out of memory in the library with the cause restored |
| O1 DOC-LINE-REMOVED (this gate's) | caught by line 7 |

This gate's probes of the claim, which are not mutants of the fix (each must
only be read for whether it builds):

| Probe | Builds |
|---|---|
| P1: C-2c's loop inside a loop, written over the third cycle (finding 1), fix kept | yes |
| P2: P1 with `#[inline(never)]` on `for_each_node` | yes |
| P3: the same loop in `priv.rs`'s `for_each_query`, fix kept | yes |
| P4: P3 without the attribute and without C-2c's inner loop | yes |
| P5: no attribute, C-2c's inner loop deleted | yes |

P5 confirms the trigger: that one inner loop. A wider probe, the library with
LLVM's inline threshold at 525 or its hot-call-site frequency at 1, proves
nothing: P5, its intended positive control, builds under both.

## Findings
1. **Not every visitor cycle of the crate passes through `Expr::for_each`.** In
   `src/priv.rs`, `for_each_with_subqueries` calls `for_each_node`, whose
   closure calls `for_each_with_subqueries` again; `for_each_node` is a private
   walk of its own, written for the `'a` lifetime. The report's "closes both
   cycles of the crate" missed it. Not a defect of this commit: the base has
   it, it builds, and P1 does not make it fail. It is not proved safe either.
   The capped gate step (QUEUE row SQL-RELBUILD-2) is what would catch it, and
   P2's attribute is the remedy to try. The doc comment makes no claim about
   it: it speaks of the walk it stands on.
2. **The `priv.rs` cycle that is covered was never shown to fail.** P4 builds
   without the attribute. The cover there is a precaution, as the card's T-4
   says.
3. The two cycles the doc names do pass through `Expr::for_each`:
   `BoundQuery::for_each_expr` and `visit_with_subqueries` in `statement.rs`,
   `visit_query` and `visit_subqueries` in `priv.rs`. The crate's other
   recursions are direct or collect first (`query_equalities`,
   `comparison_columns`, `push_set_roots`, `visit_parenthesized`,
   `collect_body_roots`, the type-name functions): none recurses through a
   closure it creates.
4. The record's walks are the base's: no statement of code changed.

NIT: the doc's "the cycle cannot be inlined into anything" means the whole
cycle; its other members may still be inlined up to this call.

Not verified here: the LLVM pass log, the remarks (thresholds 250 and 525) and
the memory figures. They are the report's; this gate saw the failure, its
message and its trigger.

## The proposed gate step (REPORT.md section 7), as the start of SQL-RELBUILD-2
**Sound as a starting text, not as it stands.** Run here under `gate.sh`'s
`set -uo pipefail` and `step`: `STEP relbuild EXIT=0` on this commit,
`STEP relbuild EXIT=1` with the cause restored. Corrections:
1. **It breaks the enforcement suite.** `test-enforcement.sh` runs the real
   `gate.sh` over a fake `cargo` that prints nothing and exits 0. Against that
   fake the step prints `relbuild: FAIL (rc=0)` and `GATE EXIT=1` (run here),
   so every row that expects a green gate goes red. The card must hold
   `scripts/test-enforcement.sh`: the fake answers the release build with the
   two lines the step reads.
2. `gs_skipped` there lists every step by name: add `relbuild`, and a row in
   which the release build fails and the gate is red.
3. `gate.sh` sets `pipefail` and the step reads `printf … | grep -q`. A `grep`
   that leaves early can turn a match into a failure. It did not happen in
   2,500 tries here, but a here-string (`grep -q … <<<"$out"`) cannot do it.
4. Name a timeout: `rc=124` is a loaded host or a slow build, not the memory
   defect, and the message should say which. 300 s is ten times the cold time.
5. The comment should name the third cycle (finding 1) as what the step guards.
