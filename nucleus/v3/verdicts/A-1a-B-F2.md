Card: A-1a-B-F2
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session 31205325-1281-4c78-9f44-30863878a868 (T3 Code review sub-agent of the orchestrator in T3 thread 45584af2; sixth independent P gate, round 6, narrow confirming gate under the owner's ruling "Fix 5, then accept"; this agent wrote neither the card nor its commits)
Date: 2026-11-30
Gate-exit: GATE EXIT=0
Commit: 91347e52e74dc3e65f5c867efee49db1e4c4385f
Mutants: BASELINE self-test 232/0 + xtask unit 48/0; X134 -> B6-UNBOUND-VARIABLE-IN-RULE + rule_m_exempts_only_a_rule_s_metavariable_and_a_nested_call; X139 -> B6-HEAD-GENERIC-PARAM-ATTRIBUTE, B6-HEAD-GENERIC-PARAM-ATTRIBUTE-IN-IMPL + generic_parameter_names_are_never_proven; X140 -> B6-HEAD-GENERIC-PARAM-ITEM-BY-MACRO, B6-HEAD-GENERIC-PARAM-TRAIT-BY-MACRO, B6-HEAD-GENERIC-PARAM-TRAIT-BY-MACRO-UNDECLARED + generic_parameter_names_are_never_proven; X141 -> the same three cases + generic_parameter_names_are_never_proven; X142 -> B6-HEAD-GENERIC-PARAM-BRACKETED-DEFAULT, B6-HEAD-GENERIC-PARAM-BRACKETED-DEFAULT-UNDECLARED + generic_parameter_names_are_never_proven; X143 -> B6-NESTED-CALL-NAME-GIVEN, B6-NESTED-CALL-NAME-LISTED-ROOT, B6-NAME-THEN-BANG-IN-MACRO, B6-NAME-THEN-BANG-LISTED-ROOT + rule_m_exempts_only_a_rule_s_metavariable_and_a_nested_call
Followups: none

## Scope of this gate

On 2026-11-30 the owner ruled "Fix 5, then accept". This gate checks only two things: that the round-5 verdict's (d5727bab) five prescribed fixes are made correctly, and that nothing regressed. It does not hunt for new shapes. The single REWORK finding below is in the implementation of prescribed fix 5 itself, so it is in scope.

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh` came from GATE-PROMPT step 1's shallow `--no-local` clone: scaffold id 5dda0a2f64c776653dd1aa1da0cf00a3a824a8e4, with no `EXTRACT FAILED` line. `$fg` was removed afterwards.
- It ran once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-1a-B-F2`. stdout and stderr went to `~/.cache/nv3-review/gate-A-1a-B-F2-c6/gate.out` and `gate.err`. stderr was empty, and no re-run was needed.
- Lines, verbatim:
  - `fresh-gate: commit 91347e52e74dc3e65f5c867efee49db1e4c4385f`, `fresh-gate: base 5dda0a2f64c776653dd1aa1da0cf00a3a824a8e4`, `fresh-gate: checks passed (5092 files hashed in 4.24 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`, `STEP enforcement-tests EXIT=0`
  - `api-surface: self-test: 232 case(s), 0 failed`, `STEP api-surface-selftest EXIT=0`, `api-surface: no files in scope`, `STEP api-surface EXIT=0`
  - The literal last line is `GATE EXIT=0`.
- Host smoke: the card has no `## Host smoke` section. Nothing in the diff calls `systemd-run` or talks to a bus socket.

## Scope and base

- `git diff nucleus/v3-scaffold...91347e52` touches the 7 Touch-only files and `verdicts/A-1a-B-F2.md`, and nothing else.
- `git merge-tree --write-tree 5dda0a2f 91347e52` exits 0, with tree a7eeb13c: the trial merge is clean.
- Since round 5 (d0e2211e..91347e52), the change touches `xtask/src/api_surface.rs`, `scripts/check-api-surface.sh` and the verdict file only.

## Confirm 1: the five fixes

1. **Skip `#[…]` at an entry: made as prescribed.** `generic_params` skips a `#[…]` group (and `#![…]`) at the start of an entry, then takes the name. H1 and H5 are refused.
2. **Open the list after `<item keyword> $name` and set `by_macro`: made as prescribed.** `before(2) == '$'` gives `(keyword_at(3), true)`, and `by_macro` is set when the list opens. H2 and H4b are refused.
3. **Count `<`/`>` outside brackets only: made as prescribed.** `close_of_list`, and the entry loop's own count, track `(`, `[` and `{` depth and count angles only at depth 0. H3b is refused.
4. **Drop the `!` exemption: made as prescribed.** The `nested_call` exemption is gone. M7 is refused.
5. **Exempt `$name` only where the rule's matcher binds it: made wrong.** See finding 1. M8 itself is refused, but the same route through a macro's second or later rule passes clean.

All seven round-5 fixtures (H1, H2, H3b, H4b, H5, M7, M8) are refused (lint exit 1) and compile (`cargo check` exit 0). The control C2 is clean. H3, H4 and M9 stay refused.

## Finding (defect: REWORK)

1. **`rule_bindings` computes the wrong bound set for every rule but the first of a `macro_rules!`.** Prescribed fix 5 is therefore not met. At `xtask/src/api_surface.rs:1620`:
   ```
   let bound: HashSet<String> = t[rules_start.min(m)..m_end]
       .iter().enumerate()
       .filter(|(k, x)| x.tok.is_punct('$') && … t[k + m + 1] …)
   ```
   - `rules_start.min(m)` is always `rules_start`, so the slice starts at the first rule. But `k` is an offset into that slice, and the code reads it as an offset from `m`: `t[k + m + 1]`.
   - For the first rule, `m == rules_start`, and the result is right. For each later rule, the set holds the names `m - rules_start` tokens past each `$` from the macro's start, not the names its matcher binds.
   - The unit test `rule_bindings` checks only two single-rule macros, so it misses this. Probes, on a fresh `git archive 91347e52` extract with the real lint (`gate-A-1a-B-F2-c6/probes/cases-r6/`, `probes/work/*/lint.out`):
     - **P5-pad5: the prescribed M8 route is open again** (CHECK=0, `api-surface: 1 file(s) clean`, allowlist `nucleus_store::BTree` and `::new` only):
       ```
       macro_rules! call { ($x:expr, $d:tt $m:ident) => { $x.$m() } }
       macro_rules! outer { (a b c d e) => { () }; ($e:expr) => { call!($e, $root_page) } }
       pub fn k() -> u64 { let t = nucleus_store::BTree::new(); outer!(t) }
       ```
       The first rule's length (14 tokens) puts the `$` of `$e` at the `root_page` of the transcriber, so `root_page` reads as bound. This is M8 with a padding rule in front. It is the very shape fix 5 was prescribed to close, not a new class. With 4 or 6 padding identifiers it is refused (pad4, pad6), which shows the misindexing and not a rule.
     - **P3: a false positive, and a regression.** In `macro_rules! outer { () => { () }; ($root_page:ident) => { ignore!($root_page) } }`, the matcher of the second rule binds `root_page`, but `ignore!` is refused as "given `root_page`" (lint exit 1, CHECK=0). The card text says this form is exempt. Before fix 5, any `$name` in a rule was exempt (`own_name = in_rule[j] && prev == '$'`), so this code passed at d0e2211e.
     - **P4: a non-test panic on a valid crate.** A two-rule macro near the end of a file (`macro_rules! z { (aaaaa … hhhhh) => { ignore!(a) }; ($q:ident) => { ignore!($q) } }` as the last item) makes the lint exit 101 with `panicked at xtask/src/api_surface.rs:1625:33`: `t[k + m + 1]` runs past the tokens. That is a non-test panic (GATE-PROMPT step 3), and it is reachable from ordinary standard-tier code.
   - **Root cause confirmed.** On a scratch extract with the one change `t[rules_start.min(m)..m_end]` → `t[m..m_end]`, P1, P2 and P5 (pads 4, 5 and 6) are refused, and P3 and P4 are clean (`gate-A-1a-B-F2-c6/rootcause/`). That extract is deleted.
   - **Remedy:** slice `t[m..m_end]`, the matcher of the rule itself. Pin P5-pad5 (refused), P3 (clean) and P4 (clean, no panic) in the self-test. Add a multi-rule macro, with a binding in a later rule, to the `rule_bindings` unit test. Add a mutant that restores the `rules_start` slice.

## Confirm 2: no regression

- **Earlier probes.** On fresh fixtures against the real lint of the tip, I replayed the round-2, round-3 (cross-crate N1–N3 with `zz-a`, and the z-* variants), round-4 and round-5 probes: 86 runs in `probes/replay-all.txt`. All 84 refusal probes are refused (exit 1). The controls C1 and C2 are clean. Every probe compiles (CHECK=0) except those noted in earlier rounds, which compile here with a fixture target dir of their own. The P3 false positive above is the only regression found.
- **Costs** (`cost/cost.out`, `meas/meas-5dda.out`, `meas/meas-9d93.out`). All are unchanged:
  - the cost file, as the crate it comes from: 1,239 (1,204 method form, 19 short form, 3 handed to a macro, 13 rule M) and 248. As the plain fixture: 4,331 and 408. `faithful-91347e52-{roots,module}.txt` are byte-identical to round 5's `faithful-d0e2211e-*`;
  - `nucleus-wire`: 31 and 238;
  - `nucleus-sql`: 53 and 410 on merge(91347e52, 9d937c43), and 53 and 411 on merge(91347e52, 5dda0a2f), from one scaffold line;
  - the scaffold with no entry: 29 files clean. There is no false positive on the scaffold.
  - The measured code has no multi-rule crate macro that forwards a withheld-named metavariable, so the costs do not see finding 1.

## Confirm 3: the card

- The card's sha256 is c97c1149…. Diffed against `A-1a-B-F2.card.pre-r6.md`.
- The adversary model in Mutation evidence, "The limit, by the owner's ruling", and judgment call 29 state the ruling faithfully, with its wording quoted: "Fix 5, then accept", decided 2026-11-30. The lint is best-effort against careless or naive code, and a deliberately obfuscated token shape is the reviewer's job. Every shape the model calls a defect in rounds 2–5 is closed, and a later shape is a follow-up, not REWORK.
- The card text matches the code for fixes 1–4, which includes the `close_of_list` argument about const defaults. For fix 5 it does not. The card says "`$name` is exempt only where the enclosing rule's matcher binds that name (`rule_bindings`: the `$name`s of each rule's matcher)", and the code does that for the first rule only (finding 1).
- The mutant list was rebuilt as X134–X143. Each has a single AP and a single list of cases.

## Confirm 4: mutants

Each mutant ran on a fresh `git archive 91347e52 | tar -x -m` extract (with `nucleus/v2`), on a copy of a pristine target with xtask's artifacts deleted, through the real self-test and `cargo test -p xtask`. The baseline is 232/0 and 48/0. The extracts and the copied target are deleted. Runner and outputs: `gate-A-1a-B-F2-c6/mut/`.

| Mutant | Self-test failures | Unit | Result |
|---|---|---|---|
| X134 M-DOLLAR-EXEMPTS-IN-ANY-RULE | B6-UNBOUND-VARIABLE-IN-RULE | rule_m_exempts_only_… | caught |
| X139 PARAM-ATTRIBUTE-NOT-SKIPPED | -ATTRIBUTE, -ATTRIBUTE-IN-IMPL | generic_parameter_names_are_never_proven | caught |
| X140 MACRO-NAMED-ITEM-LIST-UNOPENED | -ITEM-BY-MACRO, -TRAIT-BY-MACRO, -TRAIT-BY-MACRO-UNDECLARED | same | caught |
| X141 MACRO-NAMED-LIST-FLAG-OFF | the same three | same | caught |
| X142 LIST-CLOSE-COUNTED-IN-BRACKETS | -BRACKETED-DEFAULT, -BRACKETED-DEFAULT-UNDECLARED | same | caught |
| X143 M-BANG-EXEMPTS-ANY-NAME | NESTED-CALL-NAME-GIVEN, -LISTED-ROOT, NAME-THEN-BANG-IN-MACRO, -LISTED-ROOT | rule_m_exempts_only_… | caught |

Each mutant fails exactly the cases the card lists. None is UNCAUGHT. No card mutant covers finding 1: X134 removes the bindings check whole, so a wrong bound set is not pinned.

## Notes

- No new bypass shapes were hunted. P1–P5 were written only to test the fix-5 code against its own specification, and the trigger was a code-read of the index arithmetic.
- Scratch is in `~/.cache/nv3-review/gate-A-1a-B-F2-c6/`: `gate.*`, `probes/` (replay, `cases-r6/`), `rootcause/probes/`, `mut/`, `cost/` and `meas/`.
