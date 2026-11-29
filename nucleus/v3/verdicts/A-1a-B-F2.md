Card: A-1a-B-F2
Class: core
Card-gate: P
Verdict: REWORK
Gate-tier: P
Gate-model: claude-opus-5-5
Gate-session: claude-code session b3a3b23c-939e-42e6-8306-a274a4b888c7 (T3 Code review sub-agent of the orchestrator in T3 thread 45584af2; second independent P gate, confirming the REWORK of 729cff5d; this agent wrote neither the card nor its commits)
Date: 2026-11-29
Gate-exit: GATE EXIT=0
Commit: 61d7a51253ecfc1144432cafc1a207e40f2cece7
Mutants: BASELINE self-test 107/0 + xtask unit green; X50 -> B6-SELF-SHORT, B6-SELF-QUALIFIED, B6-SELF-IMPL-TRAIT-RETURN, B6-SELF-TO-MACRO + 3 unit; X54 -> B6-RECEIVER-OTHER-FILE, B6-RECEIVER-FAR-FILE + the_method_form_applies_to_all_standard_tier_code; X57 -> B7-PROC-MACRO + a_proc_macro_or_build_script_target_is_refused; own: MY5-BARE-INCLUDE-CODE-ONLY -> B2-INCLUDE-MACRO-ARGUMENT + include_and_path_cannot_be_reached_under_another_name; MY6-HANDS-ON-OFF (= card X82) -> a_listed_type_is_not_handed_to_a_macro_and_self_is_followed_into_one (self-test UNCAUGHT); MY7-SOURCE-PATH-IGNORED -> UNCAUGHT (equivalent: fails closed, see Notes); MY8-STEP-LOOKAHEAD -> B6-ITEM-NAME-TO-MACRO-ARGUMENT, B6-METHOD-NAME-TO-MACRO + an_items_name_is_not_passed_to_a_macro_that_steps_into_it
Followups: none

## Gate run

- Scaffold `fresh-gate.sh` and `git-env.sh` came from GATE-PROMPT step 1's shallow `--no-local` clone. Scaffold id cd3bdfa68ce32e2654ec52dba5986373bfa49a09, no `EXTRACT FAILED`.
- Run once, under `systemd-run --user --scope --quiet -p CPUWeight=10000 --`, with `CARGO_TARGET_DIR=~/.cache/nv3-target/gate-A-1a-B-F2`. stdout and stderr were captured to files. stderr was empty, the exit was 0, and no re-run was needed.
- Lines, verbatim:
  - `fresh-gate: commit 61d7a51253ecfc1144432cafc1a207e40f2cece7`, `fresh-gate: base cd3bdfa68ce32e2654ec52dba5986373bfa49a09`, `fresh-gate: checks passed (5092 files hashed in 1.57 s)`, `fresh-gate: 2 file(s) matched through their eol conversion`
  - `STEP test EXIT=0`, `STEP clippy EXIT=0`, `STEP fmt EXIT=0`, `STEP deny EXIT=0`, `STEP wasm32 EXIT=0`, `STEP core-paths-selftest EXIT=0`
  - `gate: enforcement-tests runs: the change touches the tooling: nucleus/v3/scripts/check-api-surface.sh nucleus/v3/scripts/gate.sh nucleus/v3/scripts/test-enforcement.sh`, then `STEP enforcement-tests EXIT=0`. There is no `FAIL` line in the output. GS29, GS30 and the AS row ("under a cargo that runs nothing the self-test fails; it never passes vacuously") print `ok`.
  - `api-surface: self-test: 107 case(s), 0 failed`, `STEP api-surface-selftest EXIT=0`, `api-surface: no files in scope`, `STEP api-surface EXIT=0`
  - Literal last line `GATE EXIT=0`.
- No known load row appeared. `$fg` was removed afterwards.
- Host smoke: the card has no `## Host smoke` section, so there was nothing to run. Nothing in the diff calls `systemd-run` or talks to a bus socket.

## The previous verdict's five items (729cff5d, on 81283d4a): closed

The previous gate's probes were replayed on fresh fixtures through the real `lint` of 61d7a512 and its real xtask, using the self-test's own `fx`/`std`/`file`/`allow` helpers, which were sourced from the tip's script. For each probe the base lint (0894bebc) prints clean, exit 0, the new lint refuses it, exit 1, and `cargo check --workspace` exits 0:
- P1 `use std::include as inc;`: refused, "`include` is used as a bare identifier …".
- P2 `m!(include)` for `$i!(…)`: refused, "a macro call whose name is a macro variable …" and the bare-`include` line.
- P3 `#[$a = "hidden.txt"]`: refused, "an attribute whose name is a macro variable …".
- P4 and P4b, `Self::open`, `<Self>::CAP` in `impl Ext for nucleus_store::BTree`: refused, "`Self::open` is `nucleus_store::BTree::open` …" and "`Self::CAP` …".
- P5, a module entry `nucleus_store::tree`: refused, "`BTree::open` is `nucleus_store::tree::BTree::open` …" and the method line.
- P6 and P6b, `use … as T` in a macro body: refused, the short form under `T`.
- P7, `a::mk().root_page()` in a file that never names the type: refused by the method form, "… on every receiver, in all standard-tier code …".
- P8, the proc-macro crate under `crates/`: refused, "target `zz_pm` (proc-macro): a proc-macro crate or a build script is not allowed …".
- P12 and P12b, `type $n = nucleus_store::BTree;` in a rule: refused, "a `type` item whose name is a macro variable …".
- Item 4, the hygiene check: it is now a `case` pattern, and X59/X59b exercise it.
- Item 5: MY1, MY3 and MY4 have self-test cases (`B1-RAW-SEGMENT`, `B2-INCLUDE-BRACKET`/`-BRACE`, `B2-PATH-STEM-MISSING`), and the NITs are addressed in the docs.

The implementer's nine further routes are refused by named self-test cases, and the baseline self-test ran 107/0 here: `B2-PATH-VALUE-VARIABLE(-CFG)`, `B2-VARIABLE-ATTRIBUTE-NAME-AND-VALUE`, `B2-RAW-INCLUDE`, `B6-NAME-TO-MACRO`, `B6-SELF-IN-MACRO`, `B6-SELF-IN-NESTED-MACROS`, `B6-ITEM-NAME-TO-MACRO(-ARGUMENT)`, `B6-SELF-ITEM-NAME-TO-MACRO` and `B6-METHOD-NAME-TO-MACRO`. My own `Self $c $f` with `j!(::, CAP)` (Q2) is refused by the hands-on rule. A macro defined by a macro (Q8) is refused. `Id::<nucleus_store::BTree>::open` (Q4) is refused, and so is a projection through an associated-type equality bound (Q5).

## The card's amendment (J3): faithful

I diffed `~/.cache/nv3-review/A-1a-B-F2.card.pre-j3.md` against the card (sha256 75850324…). Every statement of the method form now reads "on every receiver, in all standard-tier code": Work 1e, Work 7, judgement call 3, X54 and the X36/X37 note. That is ruling J3 as the previous verdict wrote it, with the collision accepted and listing the item as the remedy. The code matches it: P7 is refused, and X54 (the per-file scope put back) is caught. The script header (line 37 and line 1092), the allowlist header and xtask's module doc say the same thing. The Base note's claim of a clean trial merge is true: `git merge-tree --write-tree nucleus/v3-scaffold 61d7a512` exits 0. No commit between 0894bebc and cd3bdfa6 touches `scripts/`, `xtask/`, `api-allowlist.txt`, `CORE_PATHS` or `Cargo.toml`.

## Findings (defects: REWORK)

Each probe below prints `api-surface: dependencies and targets of 1 standard-tier crate(s) checked` and `api-surface: 1 file(s) clean`, exit 0, and `cargo check --workspace` exits 0. None needs a dependency or a core-crate change, so none is covered by the card's disclosed limits. The card states that each route is closed, with the type "followed under every name a crate gives it" (Work 1e, Work 7, the allowlist header). These probes show that it is not.

1. **B6 through a type-level identity, with no macro at all.** The allowlist holds `nucleus_store::BTree`.
   - Q4b: `pub type Id<A> = A;` with `<Id<nucleus_store::BTree>>::CAP`. Q11 is the same through `use nucleus_store::BTree;` and `<Id<BTree>>::CAP`. The alias's right side never names the type, so `Aliases` does not bind `Id`. The listed name sits inside generic arguments, which are exempt as "ordinary use (`Vec<BTree>`)". The `>::CAP` that follows is never tied back to the type.
   - Q3: `pub trait Same { type Me; } impl<A> Same for A { type Me = A; }` with `<<nucleus_store::BTree as Same>::Me>::open(7)` and `…::CAP`. The path rule reads `nucleus_store::BTree` whole, and `as` after it stops every B6 form.

   One fail-closed remedy: a withheld name after `>::` is refused whatever stands inside the brackets, as the method form is after a dot. `<X>::new` is rare beside `X::new`, so the collision cost is small. Add self-test cases for Q3, Q4b and Q11.

2. **A crate macro renamed by `use` is treated as a toolchain macro.** `call_reaches` and the withheld-name-argument rule look a macro up by its invoked name only. With no `macro_rules!` of that name in the crate, the macro is free.
   - Q6: `macro_rules! go { () => { Self::CAP } } use go as gg;`, then `gg!()` inside `impl Ext for nucleus_store::BTree`.
   - Q7: `macro_rules! call { ($x:expr, $m:ident) => { $x.$m() } } use call as cc;`, then `cc!(t, root_page)`.
   - Q12: the same through a module, `mod m { … pub(crate) use call as cc; }` and `m::cc!(t, root_page)`.

   Work 1e says `format!` and `assert!` are free because "a macro of the toolchain has no rules in the crate". A renamed crate macro has none under its new name either. Remedy: follow `use … as` for macro names, or refuse a `use` that renames a crate-local `macro_rules!`. Add a self-test case for each.

3. **The step from a variable misses a step whose `.` is itself a macro variable.** Q1: `macro_rules! join { ($a:expr, $d:tt, $b:ident) => { $a $d $b () } }` and `macro_rules! call { ($x:expr, $m:ident) => { join!($x, ., $m) } }`, then `call!(t, root_page)`. `steps_from_a_variable` needs a literal `.` or `::` before the `$`. Here `$d` carries the `.`, so `root_page` passes as an argument, and `t.root_page()` is what compiles. Remedy, fail-closed: a withheld name given as a bare argument to any crate-local macro is refused, whatever its rules look like. Toolchain macros stay free.

## No false positives

- The scaffold cd3bdfa6, with the card's 7 files overlaid, prints `api-surface: no files in scope`, exit 0.
- Card C-1a's `nucleus-wire` (958b4414), copied into that tree, prints `dependencies and targets of 1 standard-tier crate(s) checked` and `14 file(s) clean`, exit 0.
- A control crate passes clean and compiles. It calls `assert!`, `assert_eq!`, `debug_assert!`, `vec!`, `println!` and `format!` with variables named `open`, `root_page` and `CAP`, plus `core::mem::size_of::<nucleus_store::BTree>()`.
- **The J3 cost figure is not reproducible as stated.** Judgement call 3 gives "an ordinary 30,000-line file met 24,213 refusals" under crate-root entries, and 30 with `nucleus_store::tree`. It does not name the file, and the implementer's scratch keeps neither the file nor the run. I took the first 30,000 lines of the real v2 `nucleus/src/executor/*.rs` as one standard-tier file, with the scaffold's real core crates:
  - `nucleus_store` and `nucleus_env` (crate-root entries): 1,228 violations (1,206 of them the method form), in 1.3 s;
  - `nucleus_store::tree`: 248 (245 the method form), in 0.4 s.

  The direction holds: a root entry is costly, and the type-plus-items shape is the one that works. But the magnitudes depend on the file, and "30" understates what a module entry costs on real code by about 8×. This is the accepted cost of the ruling, not a defect. The card should name its file, or give these numbers.

## Notes

- **NIT, a mislabelled mutant and a self-test gap.** The card files X82 HANDS-ON-IGNORED under "the rework's precision … none lets a refusal through". It removes a refusal: Q2's only violation line is the hands-on message. With X82 planted, the self-test is 107/0 (MY6). Only the unit test catches it. It needs a self-test case such as `j!(::, CAP)`.
- **NIT, an uncaught but equivalent mutant.** MY7 makes `dep_path` ignore a `path+file://` source, and nothing catches it. Under `--no-deps`, cargo gives a path dependency's `path` member, so the fallback does not run. If it ever did, the dependency would hit "neither a path nor a registry source" and be refused, failing closed.
- NIT: the Notes' judgement calls are numbered …13, 17, 14, 15, 16. The "The rebase" note still names only 17f5ee92 and d44fdff1, while the Base note names cd3bdfa6.
- Scope: the diff against the scaffold touches only the 7 Touch-only files and this verdict. gate.sh is +6/−0, test-enforcement.sh +26/−2, and the allowlist changes comments only. There is no `unsafe`, `unwrap`, `expect` or `panic!` outside `mod tests`.
- What is sound: the five required items and the nine routes are closed, the self-test is a real gate step, and nothing the base refused is now allowed. The REWORK is for the six compiling routes in findings 1–3, which the card claims closed. Whatever shape the next rework takes, the fail-closed shapes suggested there (`>::` + withheld name; a withheld name as an argument to any crate macro; renamed crate macros) close classes, not instances.
- Gate scratch is in `~/.cache/nv3-review/gate-A-1a-B-F2-c2/`: the probe cases and driver in `probes/`, the mutant runner and its outputs in `mut/` (the extracts are deleted), the fresh-gate output in `fg1.*`, and the cost run's fixture in `fp/`.
