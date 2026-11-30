Card: A-1a-B-F2
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session c4e28d38-2c41-4696-9ed0-4b1f97ba4bbb (T3 Code review sub-agent of the orchestrator in T3 thread 45584af2; fifth independent P gate, round 5; this agent wrote neither the card nor its commits)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: d0e2211e5804c4a34bc631ca0428bef46c18857e
Mutants: BASELINE self-test 221/0 + xtask unit 48/0; X129 -> 13 self-test cases (B6-HEAD-GENERIC-PARAM-*) + generic_parameter_names_are_never_proven; X133 -> B6-CONTROL-STATIC-LIFETIME + generic_parameter_names_are_never_proven; X134 -> B6-DOLLAR-THEN-NAME-IN-MACRO + rule_m_exempts_only_a_rule_s_metavariable_and_a_nested_call; X135 -> B6-NAME-THEN-BANG-IN-MACRO, B6-NAME-THEN-BANG-LISTED-ROOT + rule_m_exempts_only_a_rule_s_metavariable_and_a_nested_call; X136 -> B6-HEAD-GENERIC-PARAM-IMPL-ONLY + generic_parameter_names_are_never_proven; own: MY1-STATIC-SKIP-ALL -> generic_parameter_names_are_never_proven; MY2-ONLY-FIRST-PARAM -> generic_parameter_names_are_never_proven
Followups: none

## Gate run

- The scaffold's `fresh-gate.sh` and `git-env.sh` came from GATE-PROMPT step 1's shallow `--no-local` clone: scaffold id 9d937c43da9a357febd91cf38df2387f80fc11a5, with no `EXTRACT FAILED` line.
- It ran once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-1a-B-F2`. stdout and stderr went to `~/.cache/nv3-review/gate-A-1a-B-F2-c5/fg.out` and `fg.err`. `$fg` was removed afterwards.
- stderr was empty. There was no `FAIL` line and no known load row, so no re-run was needed.
- Lines, verbatim:
  - `fresh-gate: commit d0e2211e5804c4a34bc631ca0428bef46c18857e`, `fresh-gate: base 9d937c43da9a357febd91cf38df2387f80fc11a5`, `fresh-gate: checks passed (5092 files hashed in 3.22 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
  - `gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/scripts/check-api-surface.sh nucleus/v3/scripts/gate.sh nucleus/v3/scripts/test-enforcement.sh`, then `STEP enforcement-tests EXIT=0`
  - `api-surface: self-test: 221 case(s), 0 failed`, `STEP api-surface-selftest EXIT=0`, `api-surface: no files in scope`, `STEP api-surface EXIT=0`
  - The literal last line is `GATE EXIT=0`.
- Host smoke: the card has no `## Host smoke` section. Nothing in the diff calls `systemd-run` or talks to a bus socket.

## Scope and base

- `git diff nucleus/v3-scaffold...d0e2211e --name-only` lists the 7 Touch-only files and `verdicts/A-1a-B-F2.md`, and nothing else.
- `git merge-tree --write-tree 9d937c43 d0e2211e` exits 0, with tree ca3f2ec1.
- The card (sha256 64f9d9a4…) was diffed against `A-1a-B-F2.card.pre-r5.md` (261 diff lines). Two of its statements misstate the code; see findings 1 and 2.

## Confirm 1: earlier probes

- I replayed round 2's 33 probes, round 3's 24 (the cross-crate N1–N3 with their `zz-a` helper) and round 4's 19, on fresh fixtures against the real lint of a `git archive d0e2211e` extract (`probes/replay-summary.txt`, `probes/replay-cross.txt`).
- Every refusal probe is refused, exit 1. G1, G2, G3b, G7, G8, G9, M3 and M4 compile (`cargo check` 0) and are refused. The control C1 is clean.
- N14, N7c and M6 do not compile (check=101), as in earlier rounds.

## Findings (defects: REWORK)

Each route below meets all of these conditions (`probes/r5-summary.txt`, fixtures in `probes/cases-r5/`):
- `cargo check --workspace` exits 0, with no warning from `zz-std`;
- the lint prints `api-surface: 1 file(s) clean`, exit 0;
- the allowlist holds only `nucleus_store::BTree`, plus `::new` where the probe constructs one;
- it needs no dependency, no core-crate change and no other allowlist entry.

The card's own adversary model (Mutation evidence, "The adversary model") says that "a route that needs none is a defect and is closed". So none of them is excused.

1. **Rule H: the reader of generic parameters misses three forms of a list it claims to read.** `generic_params` takes the first token of each entry as the name. It opens a list only after `impl`, `for`, `fn`, or an item keyword followed by a name.
   - **An attribute on a parameter.** `#` is the entry's first token, so the name after `#[…]` is never read. Attributes on generic parameters are stable.
     - H1: `fn g<#[cfg(all())] std: IntoIterator<Item = nucleus_store::BTree>>() -> usize { std::Item::CAP }`
     - H5: the same at impl level, `impl<#[cfg(all())] alloc: IntoIterator<Item = BTree>> W<alloc> { … alloc::Item::CAP }`
   - **An item whose name is a macro variable.** In `fn $n<`, the token two places before `<` is `$`, not `fn`, so the list is not opened. `names_by_macro` looks only at `type $` and `as $`, so `by_macro` stays off.
     - H2: `macro_rules! mk { ($n:ident) => { fn $n<std: IntoIterator<Item = BTree>>() -> usize { std::Item::CAP } } } mk!(g);`
     - H4b: the same with `trait $n<Vec: …>` and `pub struct Item;` (G8's form).
     - The same holds for `struct $n<`, `enum $n<`, `union $n<` and `type $n<`.
   - **A `>` inside a brace group closes the list early.** `skip_angles` counts `<` and `>` inside `{…}`, so the list ends at the `>` of a const default `{ 1 > 2 }`, and the parameters after it are never read.
     - H3b: `pub struct Item; pub trait Tr<const N: bool = { 1 > 2 }, Vec: IntoIterator<Item = BTree> = Option<BTree>> { fn c() -> usize { Vec::Item::CAP } } impl Tr for u8 {}`
   - The card says "every binder of the type namespace is read" (Goal and judgment call 28). That holds for the kinds of binder but not for their syntax.
   - Remedy, by construction:
     - skip every `#[…]` group at the start of an entry before taking the name;
     - open a list after `<item keyword> $ name` too, and set `by_macro` there, since the item's parameters are then written in a rule;
     - find the list's close with `<` and `>` counted only outside `(…)`, `[…]` and `{…}`.
     - Pin H1, H2, H3b, H4b and H5.

2. **Rule M: both of round 4's prescribed exemptions are still unsound.** A crate macro's matcher sees its argument tokens unexpanded, so a "nested call" and a "metavariable" are only tokens to it.
   - **The `!` exemption with a delimiter.** M7: `macro_rules! call { ($x:expr, $m:ident !()) => { $x.$m() } }` with `call!(t, root_page!())`. `root_page` is exempt as a nested call's name. No crate macro named `root_page` exists, so "rule M judges that invocation itself" judges nothing. The outer rule matches `root_page ! ()` and builds `t.root_page()`.
   - **The `$` exemption in a transcriber.** M8: `macro_rules! outer { ($e:expr) => { call!($e, $root_page) } }` with `call`'s rule `($x:expr, $d:tt $m:ident) => { $x.$m() }`. `root_page` is not bound in `outer`'s matcher, so rustc transcribes `$root_page` as the two tokens `$` `root_page`. `call` then matches them as `$d` and `$m`. Here "an invocation written there hands a variable on, which the invocation's own scan judges" is false: no invocation of `outer` gives the name, so nothing judges it.
   - Remedy, by construction: the `!` exemption cannot be sound for a crate macro whose rules can match an identifier followed by `!` (any `tt` or literal `!` matcher), so drop it. A withheld name is then refused in a crate macro's invocation even as a nested call's name. In a transcriber, exempt `$name` only when `name` is a metavariable bound in that rule's matcher. Pin M7 and M8. The cost of dropping the `!` exemption is not measured here. It touches only a nested macro whose name is also a withheld item's.

## Confirm 2: the binder list

- The card lists the kinds of binder as items, `use`/`extern crate`, generic parameters (fn, impl, struct, enum, union, trait, type alias, associated type, `for<…>` as a nightly arm) and associated types. Against the Rust reference that is complete in kind: function pointers take no generic parameters, `for<…>` binds lifetimes only on stable, and a lifetime is no type-namespace name.
- Each kind is pinned by a self-test case (`B6-HEAD-GENERIC-PARAM-{STD,FOREIGN-NAME,CORE,PRELUDE,DECLARED,IN-IMPL,IMPL-ONLY,TRAIT,STRUCT,ENUM,UNION,TYPE,GAT,BY-MACRO}`) and by the unit `generic_parameter_names_are_never_proven`. X129 alone fails 13 of those cases.
- The reader of each binder is incomplete, as finding 1 shows: an attribute on a parameter, and an item named by a macro variable.

## Confirm 4: the adversary model

- The model is written down coherently in Mutation evidence: good-faith but careless standard-tier code, with dependencies, allowlist entries and core source as reviewed acts. A route that needs none of those is a defect.
- The disclosed shapes (a) to (c) are honest. Each needs a dependency, a core re-export with a module entry, or another reviewed act, as round 4 found.
- Findings 1 and 2 need none of those, so the model does not excuse them.

## Confirm 5: costs, measured on this tip

- **The cost file** (sha256 d573e790…), with a copy of round 4's `cost/cost.sh` (only `W` changed):
  - as the crate it comes from: 1,239 (1,204 method form, 19 short form, 3 handed to a macro, 13 rule M) and 248 (243, 0, 3, 2);
  - `faithful-d0e2211e-{roots,module}.txt` are byte-identical to round 4's `faithful-fd8ed788-*.txt`, so these are the same lines;
  - as the plain fixture: 4,331 and 408, and the script's whole output is identical to round 4's.
- **The scaffold, `nucleus-wire` and `nucleus-sql`**, with the implementer's `measure.sh` on merge(d0e2211e, 9d937c43) = tree ca3f2ec1, the scratch path changed:
  - the scaffold with no entry: 29 files clean;
  - `nucleus-wire`: 31 refusals with `tree::BTree` listed and 238 with `nucleus_store`, all of them the method form;
  - `nucleus-sql`: 53 refusals (51 method form, 2 rule H) and 410 (406, 4).
  - These match the card.
- **The `'static` fix.** I ran xtask on all 335 files of the real v2 crate, with the faithful metadata, at fd8ed788 and at d0e2211e:
  - under the root entries, 23,365 lines; under `nucleus_store::tree`, 4,453 lines;
  - both outputs are byte-identical between the two commits.
  - With X133 planted (the fix off), the root run gives 34,242 lines, so the fix is what keeps the output identical.

## Confirm 6: mutants

Each mutant ran on a fresh `git archive d0e2211e | tar -x -m` extract (with `nucleus/v2`), on a copy of one pristine target with xtask's artifacts deleted, through the real self-test and `cargo test -p xtask`. The baseline is self-test 221/0 and unit 48/0. The extracts are deleted.

| Mutant | Self-test | Unit | Result |
|---|---|---|---|
| X129 GENERIC-PARAMS-UNREAD | 13 failed (B6-HEAD-GENERIC-PARAM-*) | `generic_parameter_names_are_never_proven` | caught |
| X133 STATIC-LIFETIME-READ | B6-CONTROL-STATIC-LIFETIME | same | caught |
| X134 M-DOLLAR-EXEMPTS-ANYWHERE | B6-DOLLAR-THEN-NAME-IN-MACRO | `rule_m_exempts_only_…` | caught |
| X135 M-BANG-EXEMPTS-ANY-NAME | B6-NAME-THEN-BANG-IN-MACRO, B6-NAME-THEN-BANG-LISTED-ROOT | `rule_m_exempts_only_…` | caught |
| X136 IMPL-PARAMS-UNREAD | B6-HEAD-GENERIC-PARAM-IMPL-ONLY | `generic_parameter_names_are_never_proven` | caught |
| own MY1 STATIC-SKIP-ALL (`static` never read as a keyword) | 0 failed | `generic_parameter_names_are_never_proven` | caught (unit only) |
| own MY2 ONLY-FIRST-PARAM (a `,` never starts a new entry) | 0 failed | `generic_parameter_names_are_never_proven` | caught (unit only) |

Each card mutant fails exactly the cases the card lists. No mutant is UNCAUGHT. Nothing in the self-test covers findings 1 and 2.

## Closure judgement

- The two rules are not closed. Round 4's closure argument holds for the *kinds* of binder. It does not hold for the reader, which does not parse each binder's syntax completely. And both of rule M's exemptions rest on a premise rustc does not keep: that a crate macro sees a nested call or a `$name` as anything but tokens.
- Each remaining hole has a short fix by construction (the remedies above), and the fail-closed form costs little. An attribute on a generic parameter, a macro-named generic item and a brace group in a parameter list are rare. The `!` exemption's loss is unmeasured but narrow.
- Every round since the second has found new compiling shapes in a syntactic reader. So I do not claim that no further shape exists after these fixes. The kinds are finite, but the syntax a reader must cover is wide, and each exemption is a place to look.
- **This is for the owner** (as the orchestrator said it would be): either accept the five narrow fixes plus one more confirming round, or accept that a token-level lint is best-effort against careless code and record that as the limit.

## Notes

- Refused, but only because `Item` was undeclared: H3 and H4. Their declared forms, H3b and H4b, are finding 1. M9 is refused. The control C2 is clean.
- Scratch is in `~/.cache/nv3-review/gate-A-1a-B-F2-c5/`:
  - `probes/` holds the replay, `cases-r5/`, `r5-summary.txt` and the driver;
  - `mut/` holds the runner and the outputs;
  - `cost/` and `meas/` hold the cost runs and the whole-crate runs;
  - `fg.*` is the fresh-gate output.
